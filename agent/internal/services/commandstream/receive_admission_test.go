package commandstream

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metrics"
	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// bufferedCommandStream holds commands the transport already received. Recv
// returns them in order (once release closes, when set), then fails with err,
// or waits for ctx when err is nil. It records when each Recv was called.
type bufferedCommandStream struct {
	v1.AgentCommand_CommandStreamClient
	ctx     context.Context
	release chan struct{}
	entered chan struct{} // closed by the first Recv, when set
	err     error

	mu      sync.Mutex
	pending []*v1.Command
	calls   []time.Time
	once    sync.Once
}

func (s *bufferedCommandStream) Recv() (*v1.Command, error) {
	s.mu.Lock()
	s.calls = append(s.calls, time.Now())
	s.mu.Unlock()
	if s.entered != nil {
		s.once.Do(func() { close(s.entered) })
	}
	if s.release != nil {
		<-s.release
	}
	s.mu.Lock()
	if len(s.pending) > 0 {
		command := s.pending[0]
		s.pending = s.pending[1:]
		s.mu.Unlock()
		return command, nil
	}
	s.mu.Unlock()
	if s.err != nil {
		return nil, s.err
	}
	<-s.ctx.Done()
	return nil, status.Error(codes.Canceled, "stream closed")
}

func (s *bufferedCommandStream) recvCalls() []time.Time {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]time.Time(nil), s.calls...)
}

// admissionMutation is a generic delete with a result delivery and budget.
func admissionMutation(id string, budget time.Duration) *v1.Command {
	command := fuzzCommand(0, "Pod", "pod", "ns", "", "", "", false, false)
	command.Id = id
	command.ResultDeliveryId = "delivery-" + id
	command.ResultRetryBudgetMillis = budget.Milliseconds()
	return command
}

func admissionRead(id string) *v1.Command {
	return &v1.Command{Id: id, ResultDeliveryId: "delivery-" + id, ResultRetryBudgetMillis: time.Minute.Milliseconds(),
		Payload: &v1.Command_CapabilitiesRequest{CapabilitiesRequest: &v1.CapabilitiesRequest{}}}
}

// currentGeneration is the generation installed on sm now, as a reader that
// still owns it holds it.
func currentGeneration(sm *StreamManager) receivedOn {
	_, generation := sm.mgr.Snapshot()
	return receivedOn{ctx: context.Background(), generation: generation, release: func() {}}
}

func drainControlResults(sm *StreamManager) map[string]*v1.CommandResult {
	results := map[string]*v1.CommandResult{}
	for {
		select {
		case out := <-sm.controlResults:
			results[out.result.ResultDeliveryId] = out.result
		default:
			return results
		}
	}
}

// With the processor full, the reader answers each command at once and goes
// back to Recv. It used to wait up to 30s per command for a slot, while every
// command behind it sat unread in the transport with its budget not started
// (agent-commands criterion 16).
func TestSaturatedProcessorRejectsAtOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		sm := testStreamManager(t, nil)
		sm.run.set(ctx)
		sm.commands = NewCommandProcessor(discardLogger(), nil, withoutPolicyGate(NewCommandDispatcher(discardLogger(), nil, nil, nil, newRunContext(ctx))), newRunContext(ctx), commandQueues{})
		sm.commandChan = make(chan receivedCommand) // the processor takes nothing
		var commands []*v1.Command
		for _, id := range []string{"m1", "m2", "m3", "m4"} {
			commands = append(commands, admissionMutation(id, time.Minute))
		}
		stream := &bufferedCommandStream{ctx: ctx, pending: commands}
		installStream(t, sm, stream)
		_, generation := sm.mgr.Snapshot()
		start := time.Now()

		go sm.receiveGeneration(ctx, stream, generation, func() {})
		synctest.Wait()

		calls := stream.recvCalls()
		require.Len(t, calls, len(commands)+1, "the reader went back to Recv after every command")
		for _, at := range calls {
			require.Equal(t, start, at, "the reader never waits for the processor")
		}
		results := drainControlResults(sm)
		require.Len(t, results, len(commands))
		for _, command := range commands {
			result := results[command.ResultDeliveryId]
			require.NotNil(t, result, command.Id)
			require.Equal(t, command.Id, result.CommandId)
			require.Contains(t, result.GetErrorResponse().GetError(), "agent busy")
			require.True(t, result.MutationNotStarted, "nothing holds %s, so nothing ran", command.Id)
		}
	})
}

// A saturation rejection claims mutation_not_started only for a mutation whose
// command ID is not in flight: not in the ledger, not queued, not held by the
// processor loop or running. A duplicate delivered while the first delivery is
// still queued says nothing about that one (agent-commands criterion 16).
func TestSaturationRejectionClaimsNotStartedOnlyWhenIDNotInFlight(t *testing.T) {
	ctx := t.Context()
	sm := testStreamManager(t, nil)
	sm.run.set(ctx)
	cp, _ := spyProcessor(ctx, &effectSpy{})
	sm.commands = cp
	queue := make(chan receivedCommand, 1)
	sm.commandChan = queue
	reject := func(command *v1.Command) *v1.CommandResult {
		t.Helper()
		require.True(t, sm.routeReceivedCommand(ctx, currentGeneration(sm), command))
		result := drainControlResults(sm)[command.ResultDeliveryId]
		require.NotNil(t, result, "%s was answered at once", command.Id)
		require.Equal(t, command.Id, result.CommandId)
		require.Contains(t, result.GetErrorResponse().GetError(), "agent busy")
		return result
	}

	first := admissionMutation("dup", time.Minute)
	require.True(t, sm.routeReceivedCommand(ctx, currentGeneration(sm), first))
	require.Len(t, queue, 1, "the first delivery waits in the queue")
	duplicate := admissionMutation("dup", time.Minute)
	duplicate.ResultDeliveryId = "delivery-dup-2"
	require.False(t, reject(duplicate).MutationNotStarted, "the first delivery of this ID is still queued")

	require.True(t, reject(admissionMutation("fresh", time.Minute)).MutationNotStarted, "nothing holds this ID")
	require.False(t, reject(admissionRead("read")).MutationNotStarted, "a read never claims it")

	cp.noteQueued("held") // taken off the queue, waiting for a slot or running, not yet in the ledger
	require.False(t, reject(admissionMutation("held", time.Minute)).MutationNotStarted, "held by the processor")
	cp.noteFinished("held")
	require.True(t, reject(admissionMutation("held", time.Minute)).MutationNotStarted, "released and never ledgered")

	completed := admissionMutation("completed", time.Minute)
	hash, err := commandPayloadHash(completed)
	require.NoError(t, err)
	record, _, execute := cp.ledger.reserve(cp.run.get(), completed.Id, hash, func() {})
	require.True(t, execute)
	close(record.done)
	require.False(t, reject(completed).MutationNotStarted, "an ID in the ledger may already have run")
}

// The processor releases a queued ID once its processing ended; a mutation's ID
// then stays in flight through its ledger entry.
func TestProcessorReleasesQueuedIDsWhenDone(t *testing.T) {
	ctx := t.Context()
	cp, results := spyProcessor(ctx, &effectSpy{})
	queue := make(chan receivedCommand, 2)
	cp.commandChan, cp.resultChan = queue, results
	sm := testStreamManager(t, nil)
	sm.run.set(ctx)
	sm.commands = cp
	sm.commandChan = queue
	read, mutation := admissionRead("read"), admissionMutation("mutation", time.Minute)
	require.True(t, sm.routeReceivedCommand(ctx, currentGeneration(sm), read))
	require.True(t, sm.routeReceivedCommand(ctx, currentGeneration(sm), mutation))
	require.True(t, cp.commandInFlight("read"))
	require.True(t, cp.commandInFlight("mutation"))

	cp.Start()
	require.Eventually(t, func() bool { return len(results) == 2 }, 5*time.Second, time.Millisecond)
	require.Eventually(t, func() bool { return !cp.commandInFlight("read") }, 5*time.Second, time.Millisecond, "a finished read is no longer held")
	require.True(t, cp.commandInFlight("mutation"), "a ledgered mutation stays in flight through its ledger entry")
}

// The local result deadline starts when the command arrives. A mutation that
// arrived behind a command the full processor could not take keeps the budget
// it arrived with: it used to be stamped only after that command's 30s wait,
// so it could start after the API had recorded it unknown.
func TestDeadlineStampIsNotDelayedBySaturation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		sm := testStreamManager(t, nil)
		sm.run.set(ctx)
		sm.commandChan = make(chan receivedCommand)
		arrived := time.Now()
		ahead := admissionRead("ahead")
		mutation := admissionMutation("late-delete", 10*time.Second) // the API waits 10s
		stream := &bufferedCommandStream{ctx: ctx, pending: []*v1.Command{ahead, mutation}}
		installStream(t, sm, stream)
		_, generation := sm.mgr.Snapshot()

		go sm.receiveGeneration(ctx, stream, generation, func() {})
		synctest.Wait()
		results := drainControlResults(sm)
		require.Len(t, results, 2, "both commands are answered on arrival")
		answer := results[mutation.ResultDeliveryId]
		require.NotNil(t, answer)
		require.Equal(t, arrived.Add(10*time.Second).UnixMilli(), answer.ResultDeadlineUnixMilli,
			"the local deadline starts on arrival, not after the command ahead of it")
	})
}

// A stream generation can be retired (a reconnect, the watchdog, a wedged
// send) while the transport still holds commands the API sent on it: Recv
// returns them before the error. Each is routed like any other; none counts
// as acceptance or liveness of the retired generation, and nothing it does
// reaches the reconnector: not its final error, and not an answer the full
// control lane cannot hold, which is logged and counted while the reader keeps
// draining (agent-commands criterion 22).
func TestRetiredGenerationStillRoutesBufferedCommands(t *testing.T) {
	for _, saturated := range []bool{false, true} {
		name := "processor takes them"
		if saturated {
			name = "processor and control lane full"
		}
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				sm := testStreamManager(t, nil)
				sm.run.set(ctx)
				work := make(chan receivedCommand, 4)
				if saturated {
					work = make(chan receivedCommand) // the processor takes nothing
					for range cap(sm.controlResults) {
						sm.controlResults <- outgoingResult{result: &v1.CommandResult{}}
					}
				}
				sm.commandChan = work
				var accepted, launched atomic.Int32
				sm.streamAccepted = func() { accepted.Add(1) }
				sm.reconnector.Launch = func(func()) bool { launched.Add(1); return false }
				conflict := status.Error(codes.AlreadyExists, "identity in use by another instance")
				sm.reconnector.NoteDown(conflict)

				x, y := admissionRead("x"), admissionMutation("y", time.Minute)
				retired := &bufferedCommandStream{ctx: ctx, release: make(chan struct{}), entered: make(chan struct{}),
					pending: []*v1.Command{x, y}, err: status.Error(codes.Canceled, "context canceled")}
				installStream(t, sm, retired)
				_, generation := sm.mgr.Snapshot()
				readerCtx, retire := context.WithCancel(ctx)
				done := make(chan struct{})
				go func() { sm.receiveGeneration(readerCtx, retired, generation, retire); close(done) }()
				<-retired.entered

				// A replacement is installed and its reader retires this one, as
				// startReceiver does; then the transport hands over what it buffered.
				replacement := installStream(t, sm, &bidirectionalCommandStream{recvCh: make(chan *v1.Command)})
				retire()
				saturatedAnswers := metrics.DropCounter(metrics.DropCommand, "result_queue_saturated")
				before := testutil.ToFloat64(saturatedAnswers)
				close(retired.release)
				<-done
				synctest.Wait()

				require.Len(t, retired.recvCalls(), 3, "the reader drained every buffered command and the final error")
				if saturated {
					require.Equal(t, before+2, testutil.ToFloat64(saturatedAnswers), "each lost answer is counted")
				} else {
					require.Len(t, work, 2, "every command Recv returned reaches the processor")
					require.Equal(t, "x", (<-work).cmd.Id)
					require.Equal(t, "y", (<-work).cmd.Id)
				}
				require.Zero(t, accepted.Load(), "a retired generation's commands are not acceptance")
				sm.serverMessageMu.RLock()
				noLiveness := sm.lastServerMessage.IsZero()
				sm.serverMessageMu.RUnlock()
				require.True(t, noLiveness, "nor liveness")
				require.Zero(t, launched.Load(), "nothing it does starts a reconnect")
				require.Equal(t, conflict, sm.reconnector.LastDownErr(), "nor overwrites the down reason")
				installed, _ := sm.mgr.Snapshot()
				require.Same(t, replacement, installed)
			})
		})
	}
}

// When the current generation's saturation answer cannot be queued, that
// generation is retired once, and its reader keeps draining the commands
// buffered behind it as a retired generation's: each answer the full lane
// refuses is logged and counted, and none retires anything again
// (agent-commands criteria 16 and 22).
func TestFailedAnswerRetiresTheCurrentGenerationOnceAndKeepsDraining(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		sm := testStreamManager(t, nil)
		sm.run.set(ctx)
		sm.commandChan = make(chan receivedCommand) // the processor takes nothing
		for range cap(sm.controlResults) {
			sm.controlResults <- outgoingResult{result: &v1.CommandResult{}}
		}
		var launched atomic.Int32
		sm.reconnector.Launch = func(func()) bool { launched.Add(1); return false }

		stream := &bufferedCommandStream{ctx: ctx, pending: []*v1.Command{admissionRead("a"), admissionMutation("b", time.Minute), admissionRead("c")},
			err: status.Error(codes.Canceled, "context canceled")}
		installStream(t, sm, stream)
		_, generation := sm.mgr.Snapshot()
		readerCtx, release := context.WithCancel(ctx)
		saturatedAnswers := metrics.DropCounter(metrics.DropCommand, "result_queue_saturated")
		before := testutil.ToFloat64(saturatedAnswers)

		sm.receiveGeneration(readerCtx, stream, generation, release)
		synctest.Wait()

		require.Len(t, stream.recvCalls(), 4, "the commands behind the failed answer were drained")
		require.Equal(t, before+3, testutil.ToFloat64(saturatedAnswers), "every lost answer is counted")
		require.EqualValues(t, 1, launched.Load(), "the generation is retired exactly once")
		require.Equal(t, codes.ResourceExhausted, status.Code(sm.reconnector.LastDownErr()))
	})
}

// A shutdown notification that a retired generation's Recv still returns asks
// the agent to leave a stream it has already replaced. It is acknowledged and
// schedules no restart, even when the replacement was accepted before the
// notification was read: a restart taken then would only be cancelled by a
// later acceptance (agent-commands criteria 17 and 22).
func TestRetiredGenerationShutdownNotificationSchedulesNoRestart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		svc, _ := testCommandStreamService(t)
		restarts := make(chan string, 1)
		svc.commandDispatcher.shutdown.restart = func(reason string) { restarts <- reason }
		sm := svc.streamManager
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		notice := &v1.Command{Id: "shutdown", Payload: &v1.Command_ShutdownNotification{
			ShutdownNotification: &v1.ShutdownNotification{Reason: "api_shutdown", GracePeriodSeconds: 30}}}
		retired := &bufferedCommandStream{ctx: ctx, pending: []*v1.Command{notice}, err: status.Error(codes.Canceled, "context canceled")}
		installStream(t, sm, retired)
		_, generation := sm.mgr.Snapshot()
		installStream(t, sm, &bidirectionalCommandStream{recvCh: make(chan *v1.Command)})
		sm.notifyCommandStreamAccepted(ctx) // the replacement was accepted first
		readerCtx, release := context.WithCancel(ctx)

		sm.receiveGeneration(readerCtx, retired, generation, release)
		time.Sleep(31 * time.Second)
		synctest.Wait()

		require.Empty(t, restarts, "a retired generation's shutdown notification restarted a healthy agent")
		require.Len(t, sm.controlResults, 1, "the notification is acknowledged")
		ack := (<-sm.controlResults).result
		require.Equal(t, "shutdown", ack.CommandId)
		require.NotNil(t, ack.GetShutdownAcknowledgment())
	})
}

// A command received while the service stops cannot run or be answered; it is
// logged and counted, never dropped silently. So is an answer the stopping
// service can no longer queue.
func TestReceivedCommandAtStopIsCounted(t *testing.T) {
	sm := testStreamManager(t, nil)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	sm.run.set(ctx)
	sm.commandChan = make(chan receivedCommand, 1)
	requireCounted(t, metrics.DropCommand, "stopping", func() {
		require.False(t, sm.routeReceivedCommand(ctx, currentGeneration(sm), admissionMutation("late", time.Minute)), "the reader stops")
	})
	requireCounted(t, metrics.DropCommand, "stopping", func() {
		require.False(t, sm.queueControlResult(ctx, currentGeneration(sm), outgoingResult{result: &v1.CommandResult{CommandId: "late-answer"}}))
	})
	require.Empty(t, sm.controlResults)
}

// Saturation answers leave the reader at once, so a burst queues many in an
// instant. The control lane holds one for every command the API may have
// pending (100 by default): a burst never fills it, and a full control lane
// would retire the stream.
func TestSaturationBurstDoesNotRetireTheStream(t *testing.T) {
	sm := testStreamManager(t, nil)
	var recovery atomic.Bool
	sm.reconnector.Launch = func(func()) bool { recovery.Store(true); return false }
	sm.commandChan = make(chan receivedCommand) // the processor takes nothing
	for i := range 100 {
		require.True(t, sm.routeReceivedCommand(t.Context(), currentGeneration(sm), admissionRead(fmt.Sprint("burst-", i))))
	}
	require.False(t, recovery.Load(), "a burst of saturation answers retired the stream")
	require.Len(t, sm.controlResults, 100)
}
