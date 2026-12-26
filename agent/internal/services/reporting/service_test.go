package reporting

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/cephcontract"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"
	agenterrors "github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/errors"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metrics"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metrics/metricstest"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/services/streamutil"
	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/discover/core"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/discover/discoverers/eventbased"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// testReportingConfig is the configuration testReportingService builds from.
func testReportingConfig() *config.Config {
	return &config.Config{
		Discovery: config.DiscoveryConfig{
			ChangeBufferSize: 10,
			FullScanInterval: time.Minute,
			EventSendTimeout: time.Second,
		},
	}
}

func testReportingService(t *testing.T) *Service {
	t.Helper()
	return testReportingServiceOver(t, nil)
}

// testReportingServiceOver is testReportingService over client, whose stream
// openStream sets before each opening. A nil client leaves it without one.
func testReportingServiceOver(t *testing.T, client *mockAgentCommandClient) *Service {
	t.Helper()
	eh := agenterrors.NewErrorHandler(slog.Default())
	mc, err := metrics.NewCollector(prometheus.NewRegistry())
	require.NoError(t, err)
	var commands v1.AgentCommandClient
	dependencies := ServiceDependencies{Metrics: mc}
	if client != nil {
		commands = client
	}
	return NewService(
		slog.New(slog.NewTextHandler(io.Discard, nil)),
		nil,
		commands,
		context.Background(),
		testReportingConfig(),
		eh,
		dependencies,
	)
}

// openStream installs stream on svc the way production does: client, which
// svc was built over, serves it to svc's own stream manager's Open.
func openStream(t *testing.T, svc *Service, client *mockAgentCommandClient, stream v1.AgentCommand_ReportChangesClient) {
	t.Helper()
	client.stream = stream
	if _, err := svc.streamManager.Open(context.Background()); err != nil {
		t.Fatalf("open the test stream: %v", err)
	}
}

func TestService_StopWithoutStartIsIdempotent(t *testing.T) {
	svc := testReportingService(t)
	require.NoError(t, svc.StopContext(context.Background()))
	require.NoError(t, svc.StopContext(context.Background()))
	assert.False(t, svc.IsRunning())
}

// startSendWorker must RETIRE the previous worker, not just signal it: a worker
// still alive competes with its replacement for <-changesQueue and can dequeue a
// ChangeSet only to drop it on its cancelled context, never requeueing it.
func TestService_StartSendWorker_RetiresPreviousWorker(t *testing.T) {
	client := &mockAgentCommandClient{}
	svc := testReportingServiceOver(t, client)
	openStream(t, svc, client, &mockReportChangesStream{})

	svc.startSendWorker()
	svc.sendWorkerMu.Lock()
	prevDone := svc.sendWorkerDone
	svc.sendWorkerMu.Unlock()
	require.NotNil(t, prevDone)

	svc.startSendWorker()
	select {
	case <-prevDone:
	default:
		t.Fatal("startSendWorker returned while the previous send worker was still running")
	}

	// One worker drains the queue now: a set is sent exactly once.
	stream := client.stream.(*mockReportChangesStream)
	require.NoError(t, svc.queueProcessor.EnqueueChangeSet(svc.ctx, setWithScanType("event"), 0))
	require.Eventually(t, func() bool { return len(stream.sentSets()) >= 1 }, 2*time.Second, 10*time.Millisecond)
	svc.stopSendWorker()
	require.Len(t, stream.sentSets(), 1)
}

func TestService_ReportRadosChange_BuildError(t *testing.T) {
	svc := testReportingService(t)
	svc.running = true
	drops := metricstest.Default(t).Watch("cefiro_storage_agent_data_dropped_total")
	before := len(svc.queueProcessor.changesQueue)
	svc.ReportRadosChange(cephcontract.CephResourceChange{
		Resource:   "totally_unknown",
		Namespace:  "rook-ceph",
		ChangeType: "updated",
	})
	assert.Equal(t, before, len(svc.queueProcessor.changesQueue))
	assert.EqualValues(t, 1, drops.Added("subsystem", "reporting", "reason", "rados_unconvertible"), "a refused change is counted")
}

func TestService_ReportRadosChange_NilChangeSet(t *testing.T) {
	svc := testReportingService(t)
	svc.running = true
	before := len(svc.queueProcessor.changesQueue)
	svc.ReportRadosChange(cephcontract.CephResourceChange{
		Resource:   "mds_metadata",
		Namespace:  "rook-ceph",
		Payload:    json.RawMessage(`[]`),
		ChangeType: "updated",
	})
	assert.Equal(t, before, len(svc.queueProcessor.changesQueue))
}

// A stream error records the stream down where the connection monitor reads
// it (DownSince) and hands it to the reconnector, which reopens it.
func TestService_HandleStreamErrorRecordsTheStreamDownAndReopensIt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		svc := testReportingServiceWithClient(t, &mockAgentCommandClient{stream: &mockReportChangesStream{}})
		dropped := time.Now()
		svc.handleStreamError(io.EOF)
		require.Equal(t, dropped, svc.DownSince(), "the monitor's next check finds the stream down")
		// The initial spread and the settle delay, on the fake clock.
		time.Sleep(streamutil.DefaultInitialSpread + svc.runtime.settleDelay)
		synctest.Wait()
		require.False(t, svc.reconnector.IsReconnecting())
		require.True(t, svc.streamManager.Connected())
		svc.cancel()
		synctest.Wait()
	})
}

func TestNewService_DefaultBufferAndTimeouts(t *testing.T) {
	logger := slog.Default()
	eh := agenterrors.NewErrorHandler(logger)
	cfg := &config.Config{
		Discovery: config.DiscoveryConfig{ChangeBufferSize: 0},
	}
	svc := NewService(logger, &listenerStubRM{}, nil, context.Background(), cfg, eh, ServiceDependencies{})
	require.NotNil(t, svc.streamManager)
	require.NotNil(t, svc.reconnector)
	require.Positive(t, cfg.Discovery.WithDefaults().ChangeBufferSize)
	require.Equal(t, cfg.Discovery.WithDefaults().ChangeBufferSize, cap(svc.queueProcessor.changesQueue), "a zero buffer size takes the default")
}

type convertFunc func(*core.ChangeSet) (*v1.ChangeSet, error)

func (f convertFunc) ConvertToProtoChangeSet(cs *core.ChangeSet) (*v1.ChangeSet, error) {
	return f(cs)
}

// runListener waits for its consumer before test cleanup.
func runListener(t *testing.T, ctx context.Context, d *eventbased.EventBasedCephDiscoverer,
	logger *slog.Logger, eh *agenterrors.ErrorHandler, qp *QueueProcessor, converters ...changeSetConverter) {
	t.Helper()
	done := make(chan struct{})
	var converter changeSetConverter = NewConverters(logger)
	if len(converters) > 0 {
		converter = converters[0]
	}
	go func() {
		defer close(done)
		NewListeners(logger, eh).ListenAndReportChanges(ctx, d, converter, qp)
	}()
	t.Cleanup(func() {
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Error("ListenAndReportChanges did not exit after the context was cancelled")
		}
	})
}

// Both stream-error callbacks a Start registers reach the reconnector: the
// stream is recorded down with the error it failed with (what the connection
// monitor reads) and the recovery reopens it.
func TestService_StreamErrorCallbacksReachTheReconnector(t *testing.T) {
	for name, fail := range map[string]func(*Service, error){
		"send worker":     func(s *Service, err error) { s.queueProcessor.onStreamError(err) },
		"response reader": func(s *Service, err error) { s.responseHandler.onStreamError(err) },
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				stream := &mockReportChangesStream{recvCh: make(chan *v1.ChangeResponse)}
				svc := testReportingServiceWithClient(t, &mockAgentCommandClient{stream: stream})
				require.NoError(t, svc.Start())
				fail(svc, io.EOF)
				require.ErrorIs(t, svc.LastDownErr(), io.EOF)
				require.False(t, svc.DownSince().IsZero())
				time.Sleep(streamutil.DefaultInitialSpread + svc.runtime.settleDelay)
				synctest.Wait()
				require.False(t, svc.reconnector.IsReconnecting(), "the recovery reopened the stream")
				require.NoError(t, svc.StopContext(context.Background()))
			})
		})
	}
}
