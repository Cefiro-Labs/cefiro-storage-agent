package main

import (
	"context"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/services/commandstream"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/services/reporting"
	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// droppingAPI is memoryCommandAPI whose command stream the test can drop and
// whose report stream never opens.
type droppingAPI struct {
	*memoryCommandAPI
	mu      sync.Mutex
	drop    chan struct{}
	reports atomic.Int32
}

type droppingStream struct {
	v1.AgentCommand_CommandStreamClient
	drop <-chan struct{}
}

func (api *droppingAPI) CommandStream(ctx context.Context, opts ...grpc.CallOption) (v1.AgentCommand_CommandStreamClient, error) {
	stream, err := api.memoryCommandAPI.CommandStream(ctx, opts...)
	api.mu.Lock()
	defer api.mu.Unlock()
	return droppingStream{stream, api.drop}, err
}

func (s droppingStream) Recv() (*v1.Command, error) {
	type received struct {
		command *v1.Command
		err     error
	}
	done := make(chan received, 1)
	go func() {
		command, err := s.AgentCommand_CommandStreamClient.Recv()
		done <- received{command, err}
	}()
	select {
	case r := <-done:
		return r.command, r.err
	case <-s.drop:
		return nil, status.Error(codes.Unavailable, "API gone")
	}
}

func (api *droppingAPI) ReportChanges(context.Context, ...grpc.CallOption) (v1.AgentCommand_ReportChangesClient, error) {
	api.reports.Add(1)
	return nil, status.Error(codes.Internal, "report stream refused")
}

// Spec: agent-connection.md, criterion 100. Through the hooks the agent
// installs, a command stream accepted again after a loss makes the report
// stream try at once instead of waiting out its backoff.
func TestCommandStreamRestoredWakesTheReportStream(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := minimalTestConfig()
		cfg.PodNamespace = "cefiro-storage-agent"
		api := &droppingAPI{memoryCommandAPI: newMemoryCommandAPI(), drop: make(chan struct{})}
		ctx, cancel := context.WithCancel(context.Background())
		commands := commandstream.NewService(testLogger(), api, testErrorHandler(t), testMetricsCollector(t), cfg,
			commandstream.ServiceResources{ResourceManager: newFakeResourceManagerForCeph(t)}, func(string) {})
		reports := reporting.NewService(testLogger(), newFakeResourceManagerForCeph(t), api, ctx, cfg, testErrorHandler(t),
			reporting.ServiceDependencies{Metrics: testMetricsCollector(t)})
		a := &Agent{config: cfg, logger: testLogger(), commandStreamService: commands, eventReportingService: reports}
		a.wireCommandStreamCallbacks()
		require.NoError(t, commands.Start(ctx))
		require.NoError(t, reports.Start())
		defer func() {
			cancel()
			_ = commands.StopContext(context.Background())
			_ = reports.StopContext(context.Background())
		}()

		time.Sleep(20 * time.Minute) // the report stream's waits have grown to minutes
		// Three losses: a report attempt could fall in one window by chance.
		for range 3 {
			before := api.reports.Load()
			api.mu.Lock()
			close(api.drop)
			api.drop = make(chan struct{})
			api.mu.Unlock()
			time.Sleep(2 * time.Second) // the command stream reopens
			api.commands <- &v1.Command{Id: "server-ping", Payload: &v1.Command_PingRequest{PingRequest: &v1.PingRequest{}}}
			time.Sleep(3 * time.Second)
			require.Greater(t, api.reports.Load(), before)
			time.Sleep(10 * time.Minute)
		}
	})
}

// Spec: ceph-connection-and-collection criteria 13 and 31. The report stream
// service asks the agent's own collector. Both hooks are optional, so a
// dropped or miswired line would silently do nothing.
func TestReportStreamAsksTheAgentsCollectorForItsResync(t *testing.T) {
	a := newTestAgent(t)
	service := reflect.ValueOf(a.eventReportingService).Elem()
	for field, method := range map[string]func(){
		"radosNudge":  a.cephAutoCollector.CollectNow,
		"radosResync": a.cephAutoCollector.ForceFullRescan,
	} {
		require.Equal(t, reflect.ValueOf(method).Pointer(), service.FieldByName(field).Pointer(), field)
	}
}
