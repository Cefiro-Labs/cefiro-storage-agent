package commandstream

import (
	"context"
	"log/slog"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"
	agenterrors "github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/errors"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metrics"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/services/streamutil"
	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// buildMinimalService creates a Service with enough wiring to test lifecycle
// behaviour without a real gRPC connection. client is nil — the service
// constructor tolerates it and Start() will fail at CreateStream() (which is
// fine for the lifecycle tests that only care about context state, not stream
// health).
func buildMinimalService(t *testing.T) *Service {
	t.Helper()
	logger := slog.Default()
	eh := agenterrors.NewErrorHandler(logger)
	mc, err := metrics.NewCollector(prometheus.NewRegistry())
	require.NoError(t, err)
	cfg := &config.Config{}

	return NewService(logger, nil, eh, mc, cfg, ServiceResources{}, func(string) {})
}

// Start derives the service context from the caller's: cancelling the parent
// (the run context, on SIGTERM) ends every goroutine Start launched, with no
// Stop. A Start that used context.Background() would leave them all running.
func TestService_StartCreatesContextDerivedFromParent(t *testing.T) {
	svc, _ := testCommandStreamService(t)
	parent, cancelParent := context.WithCancel(context.Background())
	defer cancelParent()
	require.NoError(t, svc.Start(parent))
	t.Cleanup(func() { _ = svc.StopContext(context.Background()) })
	require.True(t, svc.IsRunning())

	cancelParent()

	// Wait only closes admission and waits for the admitted goroutines; it
	// cancels nothing, so only the parent's cancellation can end them.
	drained := make(chan struct{})
	go func() { _ = svc.wg.Wait(context.Background()); close(drained) }()
	select {
	case <-drained:
	case <-time.After(5 * time.Second):
		t.Fatal("the goroutines Start launched kept running after the parent context was cancelled")
	}
}

// TestService_DoubleStartReturnsError verifies that calling Start() on an
// already-running service returns an error rather than silently creating a
// second goroutine set.
func TestService_DoubleStartReturnsError(t *testing.T) {
	svc := buildMinimalService(t)
	svc.running = true // simulate already started

	err := svc.Start(context.Background())
	assert.Error(t, err, "Start() on an already-running service must return an error")
}

// The connection monitor's restart decision reaches the reconnector's verdict
// through this accessor; without it an identity conflict is invisible outside
// the package and the losing pod reboots every rebootDelay forever.
func TestService_LastDownErrExposesIdentityConflict(t *testing.T) {
	svc := buildMinimalService(t)
	require.Nil(t, svc.LastDownErr())

	conflict := status.Error(codes.AlreadyExists, "agent identity already claimed")
	svc.streamManager.reconnector.NoteDown(conflict)
	require.True(t, streamutil.IsIdentityConflict(svc.LastDownErr()))
}

// Every component reads the run context through the one holder the service
// owns, so none keeps a copy: Start sets a fresh context there before it
// launches any goroutine, also when its first open failed and the reconnector
// retries it, and Stop cancels it for all of them.
func TestComponentsShareTheRunContextHolder(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		stream := &bidirectionalCommandStream{recvCh: make(chan *v1.Command, 1)}
		svc := testCommandStreamServiceOn(t, &refusingOpens{refusals: []error{status.Error(codes.Unavailable, "API unavailable")}, stream: stream})
		for name, run := range map[string]*runContext{
			"stream manager":     svc.streamManager.run,
			"heartbeat manager":  svc.heartbeatManager.run,
			"command processor":  svc.commandProcessor.run,
			"command dispatcher": svc.commandDispatcher.run,
		} {
			require.Same(t, svc.run, run, "the %s holds its own run context", name)
		}
		require.Nil(t, svc.run.get().Done(), "before Start the run context never ends")

		require.NoError(t, svc.Start(t.Context()))
		current := svc.run.get()
		require.NotNil(t, current.Done(), "Start sets the run context")
		require.NoError(t, current.Err())

		require.NoError(t, svc.StopContext(context.Background()))
		require.ErrorIs(t, current.Err(), context.Canceled, "Stop cancels the run context every component reads")
	})
}
