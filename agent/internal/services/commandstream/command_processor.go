package commandstream

import (
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metrics"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/chanutil"
	agenterrors "github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/errors"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/handlers"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/utils/background"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/agentwire"
	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/commandpolicy"
)

// CommandProcessor handles processing commands from the command channel
type CommandProcessor struct {
	metrics      *metrics.Collector
	logger       *slog.Logger
	errorHandler *agenterrors.ErrorHandler
	dispatcher   *CommandDispatcher
	run          *runContext // the service's run context (Service.Start sets it)

	// Queues, fixed at construction (commandQueues).
	commandChan chan receivedCommand
	resultChan  chan outgoingResult

	// wg counts the processor loop and the per-command goroutines so
	// Service.StopContext can wait for in-flight commands (bounded). nil outside a
	// Service.
	wg *background.Group
	// ledger runs each mutation once per command ID.
	ledger commandLedger

	// held counts, by command ID, the commands the stream reader queued for
	// this processor that have not finished: waiting in the queue, held by the
	// loop for a slot, or running. With the ledger it is what commandInFlight
	// answers.
	heldMu sync.Mutex
	held   map[string]int

	// waitingBytes covers producers and buffered results until the lane takes
	// ownership or the service drops them during shutdown, under waitingMu.
	waitingMu    sync.Mutex
	waitingBytes int64
}

// NewCommandProcessor creates a new command processor
func NewCommandProcessor(
	logger *slog.Logger,
	errorHandler *agenterrors.ErrorHandler,
	dispatcher *CommandDispatcher,
	run *runContext,
	queues commandQueues,
) *CommandProcessor {
	return &CommandProcessor{
		logger:       logger.With("component", "command_processor"),
		errorHandler: errorHandler,
		dispatcher:   dispatcher,
		run:          run,
		commandChan:  queues.commands,
		resultChan:   queues.results,
	}
}

// resultEnqueueTimeout bounds how long a finished command waits for a place
// in the result queue before its result is dropped and counted.
const resultEnqueueTimeout = 30 * time.Second

// maxWaitingResultBytes bounds what producers and the result queue
// retain together: these results are held in memory beside the delivery
// lanes' own budget. One result is always admitted, so a lone result is never
// refused for size (fitTransport keeps it below 16 MiB).
const maxWaitingResultBytes = 64 << 20

// reservedResultBytes is the room past maxWaitingResultBytes that only short
// answers use (up to ledgerResultLimit, as saturatedResult's are), so a budget
// spent by large reads never loses the outcome of a mutation, nor turns the
// answer of a small read, such as the capabilities, into a refusal. The queue
// behind it holds a few hundred of them at most.
const reservedResultBytes = 8 << 20

// admitWaiting reserves size bytes of the waiting budget; false when other
// waiting results already hold too much of limit.
func (cp *CommandProcessor) admitWaiting(size, limit int64) bool {
	cp.waitingMu.Lock()
	defer cp.waitingMu.Unlock()
	if cp.waitingBytes > 0 && cp.waitingBytes+size > limit {
		return false
	}
	cp.waitingBytes += size
	return true
}

func (cp *CommandProcessor) releaseWaiting(size int64) {
	cp.waitingMu.Lock()
	cp.waitingBytes -= size
	cp.waitingMu.Unlock()
}

// saturatedResult is what a command answers when the waiting results leave no
// room for its own: a mutation keeps its outcome in the bounded form the ledger
// keeps (compactLedgerResult), and a read, which changed nothing and can be
// repeated, answers that the agent is busy instead of leaving the API to wait
// out its deadline.
func saturatedResult(cmd *v1.Command, result *v1.CommandResult) *v1.CommandResult {
	if commandNeedsDedup(cmd) {
		return compactLedgerResult(result)
	}
	return handlers.ErrorResult(result.GetCommandId(), fmt.Sprintf(agentwire.AgentBusyPrefix+"results already waiting to be sent hold %d MiB; try again", maxWaitingResultBytes>>20))
}

// deliverySize is the wire size of result with this delivery's metadata.
func deliverySize(received receivedCommand, result *v1.CommandResult, resultSize int) int64 {
	return int64(resultSize + deliveryMetadataSize(received.cmd.GetResultDeliveryId(), received.cmd.GetResultDeadlineUnixMilli()) -
		deliveryMetadataSize(result.GetResultDeliveryId(), result.GetResultDeadlineUnixMilli()))
}

// sendCommandResult transfers a completed result to the delivery lane. Reserve
// its wire size before cloning it with this attempt's delivery metadata.
func (cp *CommandProcessor) sendCommandResult(received receivedCommand, result *v1.CommandResult) error {
	if cp.resultChan == nil {
		return fmt.Errorf("result channel not available")
	}
	result, resultSize := fitTransport(result)
	size := deliverySize(received, result, resultSize)
	limit := int64(maxWaitingResultBytes)
	if size <= ledgerResultLimit {
		limit += reservedResultBytes
	}
	if !cp.admitWaiting(size, limit) {
		metrics.CountDrop(metrics.DropCommand, "result_queue_saturated")
		cp.logger.Warn("Results already waiting leave no room for this one; answering without its output", "command_id", received.cmd.GetId(), "result_bytes", size)
		result = saturatedResult(received.cmd, result)
		size = deliverySize(received, result, proto.Size(result))
		if !cp.admitWaiting(size, maxWaitingResultBytes+reservedResultBytes) {
			return fmt.Errorf("result channel saturated, dropping result: results already waiting hold %d MiB", (maxWaitingResultBytes+reservedResultBytes)>>20)
		}
	}
	out := withResultDelivery(received, result)
	out.releaseBudget = func() { cp.releaseWaiting(size) }

	// Block (bounded) instead of dropping on a full channel: an immediate drop
	// makes the server time the command out.
	err := chanutil.SendWithin(cp.run.get(), cp.resultChan, out, resultEnqueueTimeout)
	if err != nil {
		out.releaseBudget()
	}
	switch {
	case err == nil:
		cp.logger.Debug("Result sent to channel", "command_id", out.result.GetCommandId())
		return nil
	case errors.Is(err, chanutil.ErrTimeout):
		metrics.CountDrop(metrics.DropCommand, "result_queue_saturated")
		return fmt.Errorf("result channel saturated, dropping result after %s", resultEnqueueTimeout)
	default:
		// The agent is stopping: the delivery lanes take nothing more.
		metrics.CountDrop(metrics.DropCommand, "stopping")
		return fmt.Errorf("agent stopping; result dropped before delivery")
	}
}

// dropStopping logs and counts a received command the stopping processor
// will not start. It gets no answer: the API records it unknown when its wait
// ends (docs/specs/agent-mutation-lifecycle.md, criterion 48).
func (cp *CommandProcessor) dropStopping(cmd *v1.Command) {
	cp.logger.Warn("Agent stopping; queued command dropped without running", "command_id", cmd.GetId(), "payload_type", commandpolicy.PayloadType(cmd))
	metrics.CountDrop(metrics.DropCommand, "stopping")
}

// dropQueued drops every command left in the processor queue. Only the
// stopping processor loop, and the service once every reader and processor
// goroutine has returned, call it.
func (cp *CommandProcessor) dropQueued() {
	for {
		select {
		case received := <-cp.commandChan:
			cp.noteFinished(received.cmd.GetId())
			cp.dropStopping(received.cmd)
		default:
			return
		}
	}
}

// maxConcurrentCommands caps how many commands execute at once. Live reads
// (daemon-fleet pod lists, workloads, node lookups) arrive in bursts from
// parallel UI fetches; serial processing made every burst queue behind the
// slowest read and stalled unrelated pages. The API allows up to 100 pending
// commands per agent, so the agent must drain them concurrently.
// ponytail: fixed cap; make configurable if a small cluster ever needs less.
const maxConcurrentCommands = 8

// Start begins processing commands from the command channel
func (cp *CommandProcessor) Start() {
	// The run context this Start was given: the loop ends with it.
	ctx := cp.run.get()
	commandChan := cp.commandChan

	goTracked(cp.wg, func() {
		defer func() {
			if r := recover(); r != nil {
				cp.errorHandler.HandlePanic(ctx, r, "command_processor", "processor_panic")
			}
		}()

		cp.logger.Info("Started command processor")

		// Commands run concurrently (bounded) — responses are correlated by
		// command id on the API side, so completion order doesn't matter.
		sem := make(chan struct{}, maxConcurrentCommands)
		for {
			select {
			case <-ctx.Done():
				cp.logger.Info("Command processor cancelled")
				cp.dropQueued()
				return
			case received, ok := <-commandChan:
				if !ok {
					cp.logger.Info("Command channel closed, stopping processor")
					return
				}

				select {
				case sem <- struct{}{}:
				case <-ctx.Done():
					cp.noteFinished(received.cmd.GetId())
					cp.dropStopping(received.cmd)
					cp.logger.Info("Command processor cancelled")
					cp.dropQueued()
					return
				}
				//nolint:contextcheck // each command runs under the service run context, which is also this loop's ctx
				if !goTracked(cp.wg, func() {
					var once sync.Once
					release := func() { once.Do(func() { <-sem }) }
					defer release()
					defer cp.noteFinished(received.cmd.GetId())
					cp.processCommandReleasing(received, release)
				}) {
					<-sem
					cp.noteFinished(received.cmd.GetId())
					cp.dropStopping(received.cmd)
				}
			}
		}
	})
}

// processReceived processes a single command by dispatching it to the appropriate handler.
// Recovery is per-command (not just at the goroutine level) so that one panicking command
// is logged and skipped without killing the processor loop — otherwise a single malformed
// command would silently disable all future command execution for this agent.
func (cp *CommandProcessor) processReceived(received receivedCommand) {
	cp.processCommandReleasing(received, func() {})
}

// processCommandReleasing runs a received command, then calls release before
// waiting for result-queue admission: a result waiting up to resultEnqueueTimeout
// must not hold the processor slot the next command needs.
func (cp *CommandProcessor) processCommandReleasing(received receivedCommand, release func()) {
	cmd := received.cmd
	if cmd == nil {
		return
	}
	defer func() {
		if r := recover(); r != nil {
			// The error names the command; HandlePanic logs it once with the stack.
			cp.errorHandler.HandlePanic(cp.run.get(), fmt.Errorf("panic processing command %s: %v", cmd.Id, r), "command_processor", "command_panic")
		}
	}()

	cp.logger.Info("Processing command", "command_id", cmd.Id, "payload_type", commandpolicy.PayloadType(cmd))

	if cp.run.get().Err() != nil {
		cp.dropStopping(cmd)
		return
	}
	started := time.Now()
	result := cp.runCommand(received, release)
	cp.recordCommand(cmd, result, time.Since(started))
	release()
	if result != nil {
		if err := cp.sendCommandResult(received, result); err != nil {
			cp.logger.Error("Failed to send command result", "command_id", cmd.Id, "error", err)
		}
	}
}

// recordCommand counts one processed command and its duration, labelled by
// payload type and outcome (both closed vocabularies). Pings are liveness
// traffic, not commands: the stream reader answers them
// (routeReceivedCommand), so none reaches the processor or is counted.
func (cp *CommandProcessor) recordCommand(cmd *v1.Command, result *v1.CommandResult, elapsed time.Duration) {
	if cp.metrics == nil {
		return
	}
	cp.metrics.RecordCommand(context.WithoutCancel(cp.run.get()), commandpolicy.PayloadType(cmd), commandOutcome(result), elapsed)
}

// commandOutcome is the metric outcome of a command result: not_started when
// the result proves nothing ran, timeout when the handler was abandoned at its
// bound or the result deadline passed before the start, error for any other
// failure, ok otherwise.
func commandOutcome(result *v1.CommandResult) string {
	switch {
	case result == nil:
		return "error"
	case result.MutationNotStarted:
		return "not_started"
	case strings.HasPrefix(result.GetErrorResponse().GetError(), abandonedResultPrefix),
		result.GetErrorResponse().GetError() == resultDeadlinePassedMessage:
		return "timeout"
	case commandResultFailed(result):
		return "error"
	default:
		return "ok"
	}
}

// runCommand returns the result to send for a received command, or nil when
// there is none. It calls release early for a duplicate that only waits for the
// first delivery: a wait runs nothing, so it must not hold a processor slot.
func (cp *CommandProcessor) runCommand(received receivedCommand, release func()) *v1.CommandResult {
	cmd := received.cmd
	if resultDeadlinePassed(received, time.Now()) {
		// The API stopped waiting, so nothing may start now. A read's result
		// would reach nobody, and running it would only hold a processor slot.
		// A ledgered command is recorded as unknown by the API: nothing ran for
		// this delivery, but mutation_not_started stays false, because the API
		// ignores it after a failed wait and without a ledger lookup an earlier
		// delivery (before a restart) cannot be ruled out. No ledger entry is
		// written: the API never dispatches this ID again.
		return handlers.ErrorResult(cmd.Id, resultDeadlinePassedMessage)
	}
	dispatch := func() *v1.CommandResult { return cp.dispatcher.dispatchReceived(received) }
	if !commandNeedsDedup(cmd) {
		return dispatch()
	}
	return cp.ledger.run(cp.run.get(), cmd, release, dispatch)
}

// resultDeadlinePassedMessage answers a command that reached its start after
// the local result deadline (before the ledger or after the policy fence).
const resultDeadlinePassedMessage = "result deadline passed before the command started; the API no longer waits, so the command was not executed by this delivery"

// resultDeadlinePassed reports whether a command's local result deadline is
// over. Only a deadline set by localResultDeadline on receipt (a delivery ID
// and a retry budget) is trusted; the API's absolute timestamp uses another
// clock. Either clock ends it, so nothing starts once the API may have stopped
// waiting: the monotonic reading, which a step of the node's clock does not
// move, and the wall-clock copy, which still counts a suspend the monotonic
// clock did not. A command built without a receipt has only the wall-clock
// copy.
func resultDeadlinePassed(received receivedCommand, now time.Time) bool {
	cmd := received.cmd
	if cmd.ResultDeliveryId == "" || cmd.ResultRetryBudgetMillis <= 0 || cmd.ResultDeadlineUnixMilli <= 0 {
		return false
	}
	if !received.deadline.IsZero() && !now.Before(received.deadline) {
		return true
	}
	return !now.Before(time.UnixMilli(cmd.ResultDeadlineUnixMilli))
}

// noteQueued records that the stream reader is handing a command with this ID
// to the processor queue; noteFinished undoes it when the queue refused it or
// once its processing ended.
func (cp *CommandProcessor) noteQueued(id string) {
	cp.heldMu.Lock()
	defer cp.heldMu.Unlock()
	if cp.held == nil {
		cp.held = make(map[string]int)
	}
	cp.held[id]++
}

func (cp *CommandProcessor) noteFinished(id string) {
	cp.heldMu.Lock()
	defer cp.heldMu.Unlock()
	if cp.held[id] <= 1 {
		delete(cp.held, id)
		return
	}
	cp.held[id]--
}

// commandInFlight reports whether a delivery of this command ID is queued,
// held for a slot or running, or has a ledger entry (running or completed).
// The queue is read first: a command that reserved its ID leaves the queue only
// after its ledger entry exists, so it cannot slip between the two reads.
func (cp *CommandProcessor) commandInFlight(id string) bool {
	cp.heldMu.Lock()
	held := cp.held[id] > 0
	cp.heldMu.Unlock()
	if held {
		return true
	}
	return cp.ledger.has(id)
}

func deliveryMetadataSize(id string, deadline int64) int {
	return proto.Size(&v1.CommandResult{ResultDeliveryId: id, ResultDeadlineUnixMilli: deadline})
}

// Attach current delivery metadata only to the outgoing copy. Ledger outcomes
// and mutation fingerprints must remain reusable across delivery attempts. The
// local result deadline travels beside the copy to the delivery lane.
func withResultDelivery(received receivedCommand, result *v1.CommandResult) outgoingResult {
	if result == nil {
		return outgoingResult{}
	}
	result = proto.Clone(result).(*v1.CommandResult)
	result.ResultDeliveryId = received.cmd.GetResultDeliveryId()
	result.ResultDeadlineUnixMilli = received.cmd.GetResultDeadlineUnixMilli()
	return outgoingResult{result: result, deadline: received.deadline}
}

// commandNeedsDedup is true for every command with an effect. Reads, including
// read-only Ceph operations and mount plan/status, skip the ledger: running one
// twice changes nothing, and ledgering them only cost an fsync and memory.
// Unknown payloads are not Read, so they stay in the ledger.
func commandNeedsDedup(cmd *v1.Command) bool {
	return commandpolicy.Classify(cmd) != commandpolicy.Read
}
