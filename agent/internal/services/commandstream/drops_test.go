package commandstream

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metrics"
	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
)

// requireCounted runs drop and requires it to add exactly one to the drop
// counter's subsystem/reason series.
func requireCounted(t *testing.T, subsystem, reason string, drop func()) {
	t.Helper()
	counter := metrics.DropCounter(subsystem, reason)
	before := testutil.ToFloat64(counter)
	drop()
	require.Eventually(t, func() bool { return testutil.ToFloat64(counter) == before+1 }, 5*time.Second, time.Millisecond, "%s/%s", subsystem, reason)
	require.Equal(t, before+1, testutil.ToFloat64(counter), "%s/%s counted more than once", subsystem, reason)
}

// commandDrops reads every series of cefiro_storage_agent_data_dropped_total of the
// command subsystem, by reason, from the registry the agent exports. Gather's
// error is ignored: it still returns every family it could read, this one
// included.
func commandDrops(t *testing.T) map[string]float64 {
	t.Helper()
	families, _ := prometheus.DefaultGatherer.Gather()
	drops := map[string]float64{}
	for _, family := range families {
		if family.GetName() != "cefiro_storage_agent_data_dropped_total" {
			continue
		}
		for _, m := range family.GetMetric() {
			labels := map[string]string{}
			for _, label := range m.GetLabel() {
				labels[label.GetName()] = label.GetValue()
			}
			if labels["subsystem"] == metrics.DropCommand {
				drops[labels["reason"]] += m.GetCounter().GetValue()
			}
		}
	}
	return drops
}

// commandDropDelta snapshots the command drop series. The function it returns
// gives each reason's increase since then, leaving out reasons that did not
// move, so a test sees a drop counted under the wrong reason, or not at all.
func commandDropDelta(t *testing.T) func() map[string]float64 {
	t.Helper()
	before := commandDrops(t)
	return func() map[string]float64 {
		t.Helper()
		delta := map[string]float64{}
		for reason, value := range commandDrops(t) {
			if moved := value - before[reason]; moved != 0 {
				delta[reason] = moved
			}
		}
		return delta
	}
}

// Spec: docs/specs/agent-metrics.md criterion 5 (command drop sites).
func TestCommandDropsAreCounted(t *testing.T) {
	t.Run("result_queue_saturated", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			cp := NewCommandProcessor(discardLogger(), nil, withoutPolicyGate(NewCommandDispatcher(discardLogger(), nil, nil, nil, newRunContext(context.Background()))), newRunContext(context.Background()), commandQueues{})
			cp.commandChan, cp.resultChan = nil, make(chan outgoingResult)
			start := time.Now()
			requireCounted(t, metrics.DropCommand, "result_queue_saturated", func() {
				require.ErrorContains(t, cp.sendCommandResult(receivedCommand{}, &v1.CommandResult{CommandId: "lost"}), "saturated")
			})
			require.Equal(t, resultEnqueueTimeout, time.Since(start), "the result waited its full admission bound")
		})
	})
	t.Run("pong_queue_full", func(t *testing.T) {
		sm := testStreamManager(t, nil)
		for i := 0; i < cap(sm.controlResults); i++ {
			sm.controlResults <- outgoingResult{result: &v1.CommandResult{}}
		}
		sm.reconnector.Launch = func(func()) bool { return false }
		ping := &v1.Command{Id: "server-ping", Payload: &v1.Command_PingRequest{PingRequest: &v1.PingRequest{}}}
		requireCounted(t, metrics.DropCommand, "pong_queue_full", func() {
			require.True(t, sm.routeReceivedCommand(t.Context(), currentGeneration(sm), ping))
		})
	})
	t.Run("no_channel", func(t *testing.T) {
		sm := testStreamManager(t, nil)
		cmd := &v1.Command{Id: "orphan"} // no command channel attached yet
		requireCounted(t, metrics.DropCommand, "no_channel", func() {
			require.True(t, sm.routeReceivedCommand(t.Context(), currentGeneration(sm), cmd))
		})
	})
	// The delivery lane's reasons are asserted on its own paths:
	// stopping by TestStopCountsWaitingDeliveries, delivery_failed by
	// TestOversizedResultReplacedNotRetried and TestSendResults_NilStreamContinues.
}

// Spec: docs/specs/agent-metrics.md criterion 5 (telemetry drop sites).
func TestTelemetryDropsAreCounted(t *testing.T) {
	t.Run("queue_full", func(t *testing.T) {
		svc, _ := testCommandStreamService(t)
		for i := 0; i < cap(svc.queues.telemetry); i++ {
			require.NoError(t, svc.SendTelemetry(&v1.CommandResult{CommandId: "fill"}))
		}
		requireCounted(t, metrics.DropTelemetry, "queue_full", func() {
			require.NoError(t, svc.SendTelemetry(&v1.CommandResult{CommandId: "newest"}))
		})
	})
	t.Run("send_failed", func(t *testing.T) {
		sm := testStreamManager(t, nil) // no stream: every send fails
		ch := make(chan *v1.CommandResult, 1)
		sm.lanes.telemetry = ch
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan struct{})
		go func() { defer close(done); sm.lanes.sendTelemetry(ctx) }()
		t.Cleanup(func() { cancel(); <-done })
		requireCounted(t, metrics.DropTelemetry, "send_failed", func() {
			ch <- &v1.CommandResult{CommandId: "metrics"}
		})
	})
}

// Spec: docs/specs/agent-commands.md criterion 23 (the producers waiting for the result queue hold at most a
// byte budget; the rest are dropped at once, counted as result_queue_saturated).
func TestWaitingResultsStayWithinByteBudget(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cp := NewCommandProcessor(discardLogger(), nil, nil, newRunContext(ctx), commandQueues{})
	cp.resultChan = make(chan outgoingResult) // nothing consumes: every producer waits
	big := func(id string) *v1.CommandResult {
		return &v1.CommandResult{CommandId: id, Payload: &v1.CommandResult_ErrorResponse{
			ErrorResponse: &v1.ErrorResponse{Error: strings.Repeat("x", 15<<20)}}}
	}
	const producers = 8
	counter := metrics.DropCounter(metrics.DropCommand, "result_queue_saturated")
	before := testutil.ToFloat64(counter)
	var wg sync.WaitGroup
	var refused atomic.Int32
	for i := range producers {
		wg.Go(func() {
			if err := cp.sendCommandResult(receivedCommand{}, big(fmt.Sprint("c", i))); err != nil && strings.Contains(err.Error(), "saturated") {
				refused.Add(1)
			}
		})
	}
	require.Eventually(t, func() bool { return testutil.ToFloat64(counter) == before+producers-4 }, 5*time.Second, time.Millisecond,
		"the results beyond the byte budget lose their output without waiting")
	cp.waitingMu.Lock()
	retained := cp.waitingBytes
	cp.waitingMu.Unlock()
	require.LessOrEqual(t, retained, int64(maxWaitingResultBytes+(producers-4)*ledgerResultLimit), "waiting producers retain the budget and the short answers")
	cancel()
	wg.Wait()
	cp.waitingMu.Lock()
	require.Zero(t, cp.waitingBytes, "the budget is returned when the waiting ends")
	cp.waitingMu.Unlock()
	require.Zero(t, refused.Load(), "no answer is lost for size")
}

// Criterion 23: with the budget spent, a mutation still answers its outcome and
// a read answers that the agent is busy; past the reserve an answer is lost.
func TestAMutationsOutcomeOutlivesASpentResultBudget(t *testing.T) {
	cp := NewCommandProcessor(discardLogger(), nil, nil, newRunContext(t.Context()), commandQueues{results: make(chan outgoingResult, 4)})
	cp.waitingBytes = maxWaitingResultBytes
	mutation := &v1.Command{Id: "purge", ResultDeliveryId: "delivery-1", Payload: &v1.Command_CephAdminCommandRequest{CephAdminCommandRequest: &v1.CephAdminCommandRequest{Namespace: "rook", Operation: "osd_purge"}}}
	require.NoError(t, cp.sendCommandResult(receivedCommand{cmd: mutation}, &v1.CommandResult{CommandId: "purge", Payload: &v1.CommandResult_CephAdminCommandResponse{
		CephAdminCommandResponse: &v1.CephAdminCommandResponse{Status: "purged osd.3", JsonOutput: strings.Repeat("x", 1<<20)}}}))
	sent := (<-cp.resultChan)
	require.Equal(t, "purged osd.3", sent.result.GetCephAdminCommandResponse().GetStatus())
	require.Empty(t, sent.result.GetCephAdminCommandResponse().GetJsonOutput())
	require.Equal(t, "delivery-1", sent.result.GetResultDeliveryId())
	require.False(t, sent.result.GetMutationNotStarted())
	sent.releaseBudget()
	require.EqualValues(t, maxWaitingResultBytes, cp.waitingBytes)

	read := &v1.Command{Id: "list", Payload: &v1.Command_ListResourcesRequest{ListResourcesRequest: &v1.ListResourcesRequest{}}}
	require.False(t, commandNeedsDedup(read))
	require.NoError(t, cp.sendCommandResult(receivedCommand{cmd: read}, &v1.CommandResult{CommandId: "list", Payload: &v1.CommandResult_ErrorResponse{
		ErrorResponse: &v1.ErrorResponse{Error: strings.Repeat("x", 1<<20)}}}))
	sent = <-cp.resultChan
	require.Equal(t, "list", sent.result.GetCommandId())
	require.Contains(t, sent.result.GetErrorResponse().GetError(), "agent busy")

	// A short answer is delivered whole: the capabilities of a busy agent must
	// not read as those of an older one.
	probe := &v1.Command{Id: "probe", Payload: &v1.Command_CapabilitiesRequest{CapabilitiesRequest: &v1.CapabilitiesRequest{}}}
	require.NoError(t, cp.sendCommandResult(receivedCommand{cmd: probe}, &v1.CommandResult{CommandId: "probe", Payload: &v1.CommandResult_CapabilitiesResponse{
		CapabilitiesResponse: &v1.CapabilitiesResponse{Capabilities: []string{v1.CapabilityObjectStorage}}}}))
	sent = <-cp.resultChan
	require.Equal(t, []string{v1.CapabilityObjectStorage}, sent.result.GetCapabilitiesResponse().GetCapabilities())

	cp.waitingBytes = maxWaitingResultBytes + reservedResultBytes
	require.ErrorContains(t, cp.sendCommandResult(receivedCommand{cmd: mutation}, &v1.CommandResult{CommandId: "purge"}), "saturated")
}

func TestBufferedResultsShareTheProducerBudgetUntilAdmissionOrStop(t *testing.T) {
	svc, _ := testCommandStreamService(t)
	cp := svc.commandProcessor
	payload := strings.Repeat("a", 8<<20)
	put := func(id string) error {
		return cp.sendCommandResult(receivedCommand{cmd: &v1.Command{Id: id}}, &v1.CommandResult{
			CommandId: id, Payload: &v1.CommandResult_ErrorResponse{ErrorResponse: &v1.ErrorResponse{Error: payload}},
		})
	}
	for i := range 7 {
		require.NoError(t, put(fmt.Sprint(i)))
	}
	require.Less(t, cp.waitingBytes, int64(maxWaitingResultBytes))
	require.NoError(t, put("over"))
	require.Less(t, cp.waitingBytes, int64(maxWaitingResultBytes), "the byte limit applies with channel slots still free: only a short answer is queued")
	lane := deliveryLane{}
	lane.admit(<-svc.queues.results)
	require.Positive(t, lane.retainedBytes)
	require.NoError(t, put("next"), "admitted results leave the input budget")
	svc.dropQueuedResults()
	require.Zero(t, cp.waitingBytes, "shutdown releases buffered results never taken by a lane")
}
