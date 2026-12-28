package commandstream

import (
	"context"
	"errors"
	"fmt"
	"time"

	agenterrors "github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/errors"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metrics"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/services/streamutil"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/agentwire"
	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/commandpolicy"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// receivedOn is the stream generation a received command arrived on, as its
// reader holds it. Only while that generation is current may a command's
// handling hand it to the reconnector: a retired reader reaching it would
// overwrite the down reason (hiding an identity conflict), invalidate a
// replacement that is activating, or close a healthy one.
type receivedOn struct {
	ctx        context.Context // the reader's; release cancels it
	generation uint64
	release    func()
}

// isCurrent reports whether the generation is still installed and its reader
// still owns it.
func (sm *StreamManager) isCurrent(from receivedOn) bool {
	return sm.generationLive(from.ctx, from.generation)
}

// generationLive is the one rule for "this reader still owns the installed
// stream": its context is live and its generation is the installed one.
func (sm *StreamManager) generationLive(ctx context.Context, generation uint64) bool {
	return ctx.Err() == nil && sm.mgr.IsCurrentGeneration(generation)
}

// retireReceived hands the generation to the reconnector, as a receive error
// does, when it is still the current one, and reports whether it did. It
// releases the reader first, so the reader drains whatever it still receives
// as a retired generation's.
func (sm *StreamManager) retireReceived(from receivedOn, err error) bool {
	if !sm.isCurrent(from) {
		return false
	}
	from.release()
	sm.handleReceiveError(from.ctx, false, err)
	return true
}

// receiveGeneration reads one stream generation. Every message Recv returns is
// routed, even after the generation was retired: the transport hands over the
// commands the API already sent on it before it reports the end, and dropping
// them would leave each one unanswered until the API's wait ran out. Only the
// current generation's messages count as acceptance and liveness, and only its
// failure is handed to the reconnector.
func (sm *StreamManager) receiveGeneration(ctx context.Context, stream v1.AgentCommand_CommandStreamClient, generation uint64, release func()) {
	defer release()
	defer sm.recoverReceivePanic(ctx, generation, release)
	from := receivedOn{ctx: ctx, generation: generation, release: release}

	if ctx.Err() != nil {
		return
	}
	if stream == nil {
		// Treat "no stream" as a disconnect rather than exiting quietly: two
		// racing reconnect rounds could otherwise leave a running Service with
		// no reader at all, with no callback, no Trigger and no metric. The
		// Trigger is guarded and idempotent, so reporting it is always safe.
		sm.logger.Warn("Stream is nil; treating as a disconnect and handing off to the reconnector")
		release()
		sm.handleReceiveError(ctx, true, streamutil.ErrNoStream)
		return
	}

	sm.logger.Info("Started receiving commands from API")

	acceptedGeneration := false
	for {
		sm.logger.Debug("Waiting for command from stream...")

		// Observe acceptance without allowing a late response to erase a newer failure.
		accepted := sm.reconnector.AcceptanceObserver()
		cmd, err := stream.Recv()
		if sm.mgr.Ending() {
			// The ordered shutdown half-closed the stream (StreamManager.End):
			// read on until the API ends it, starting nothing new, but leave no
			// command it sent meanwhile unanswered or uncounted.
			if err != nil {
				sm.logger.Info("Command stream ended for shutdown")
				return
			}
			sm.refuseAfterHalfClose(cmd)
			continue
		}
		current := sm.generationLive(ctx, generation)
		if err != nil {
			if !current {
				sm.logger.Info("Retired command stream generation drained", "generation", generation)
				return
			}
			release()
			sm.reportCommandReceiveError(ctx, err)
			return
		}
		if cmd != nil && current {
			accepted()
			sm.noteServerMessage(generation)
			if !acceptedGeneration {
				acceptedGeneration = true
				sm.notifyCommandStreamAccepted(ctx)
			}
		}
		// Route under the service context: retiring this reader must not
		// abandon a command it already holds.
		//nolint:contextcheck // the reader's context ends when it is retired; the command it holds is routed under the service's
		if !sm.routeReceivedCommand(sm.run.get(), from, cmd) {
			return
		}
	}
}

func (sm *StreamManager) reportCommandReceiveError(ctx context.Context, err error) {
	expected := streamutil.IsExpectedDisconnect(err)
	switch {
	case agentwire.IsRenewalRequired(err):
		sm.logger.Info("Command stream renewal requested by the API, reopening", "error", err)
	case expected:
		sm.logger.Warn("Command stream closed/unavailable, attempting reconnect", "error", err, "code", status.Code(err).String())
	default:
		sm.errorHandler.HandleError(ctx, err, agenterrors.SeverityHigh, agenterrors.ErrorTypeNetwork, "stream_manager", "receive_command")
	}
	sm.handleReceiveError(ctx, expected, err)
}

// routeReceivedCommand answers a ping, hands a shutdown notification to its
// handler (or acknowledges it, when it came on a retired generation) and
// queues any other command for the processor, without waiting:
// the local result deadline starts on receipt, so a command must never sit
// unread behind a full queue. A command is never dropped silently. ctx is the
// service context: once it ends, a received command can neither run nor be
// answered, so it is logged and counted and the reader stops. from is the
// generation the command arrived on.
func (sm *StreamManager) routeReceivedCommand(ctx context.Context, from receivedOn, command *v1.Command) bool {
	if command == nil {
		sm.logger.Warn("Ignoring nil command from stream")
		return true
	}
	received := localResultDeadline(command)
	command = received.cmd
	sm.logger.Info("Received command from API", "command_id", command.Id, "payload_type", commandpolicy.PayloadType(command))
	if ping := command.GetPingRequest(); ping != nil {
		// Pings are liveness, not commands: cefiro_storage_agent_command_duration_seconds excludes them.
		return sm.queuePong(ctx, withResultDelivery(received, &v1.CommandResult{CommandId: command.Id, Payload: &v1.CommandResult_PongResponse{PongResponse: &v1.PongResponse{Timestamp: time.Now().Unix(), ValidationId: ping.ValidationId}}}))
	}
	if ctx.Err() != nil {
		sm.dropStoppingCommand(command)
		return false
	}
	if command.GetShutdownNotification() != nil && !sm.isCurrent(from) {
		// It asks the agent to leave a stream it has already replaced. The
		// handler would schedule a restart that only a later acceptance
		// cancels, so a replacement accepted before this reader got here
		// would see a healthy agent restart. Acknowledge it here instead.
		sm.logger.Info("Shutdown notification from a retired command stream generation; acknowledged without a restart", "command_id", command.Id)
		return sm.queueControlResult(ctx, from, withResultDelivery(received, &v1.CommandResult{CommandId: command.Id, Payload: &v1.CommandResult_ShutdownAcknowledgment{ShutdownAcknowledgment: &v1.ShutdownAcknowledgment{
			Status:  "acknowledged",
			Message: "Shutdown notification arrived on a command stream the agent already replaced; no restart",
		}}}))
	}
	if command.GetShutdownNotification() != nil && sm.controlHandler != nil {
		// The handler reserves the ledger, dispatches and waits for
		// result admission. Run it off the reader so Recv, and with it the
		// watchdog and heartbeat liveness, never waits on that work. Shutdown
		// is idempotent and rare, so one tracked goroutine per notification is
		// enough; a stopping service does not admit it.
		handler := sm.controlHandler
		if !goTracked(sm.wg, func() { handler(received) }) {
			sm.dropStoppingCommand(command)
		}
		return true
	}
	if sm.commandChan == nil {
		sm.logger.Warn("Command channel is nil, dropping command", "command_id", command.Id)
		metrics.CountDrop(metrics.DropCommand, "no_channel")
		return true
	}
	return sm.enqueueReceivedCommand(ctx, from, sm.commandChan, received)
}

// dropStoppingCommand logs and counts a received command the stopping service
// can no longer run or answer.
func (sm *StreamManager) dropStoppingCommand(command *v1.Command) {
	sm.logger.Warn("Service stopping; received command dropped", "command_id", command.Id, "payload_type", commandpolicy.PayloadType(command))
	metrics.CountDrop(metrics.DropCommand, "stopping")
}

// enqueueReceivedCommand hands command to the processor queue, or rejects it at
// once when the queue is full.
func (sm *StreamManager) enqueueReceivedCommand(ctx context.Context, from receivedOn, commandChannel chan<- receivedCommand, received receivedCommand) bool {
	command := received.cmd
	if sm.commands != nil {
		sm.commands.noteQueued(command.Id)
	}
	select {
	case commandChannel <- received:
		sm.logger.Info("Command queued for processing", "command_id", command.Id)
		return true
	default:
	}
	if sm.commands != nil {
		sm.commands.noteFinished(command.Id)
	}
	return sm.rejectSaturatedCommand(ctx, from, received)
}

// rejectSaturatedCommand answers a command the full processor queue refused.
// Nothing ran for this delivery, but the answer claims mutation_not_started
// only for a ledgered command whose ID is not in flight (in the ledger, the
// queue or a running handler): a duplicate delivery says nothing about the one
// still queued or running.
func (sm *StreamManager) rejectSaturatedCommand(ctx context.Context, from receivedOn, received receivedCommand) bool {
	command := received.cmd
	notStarted := sm.claimsNotStarted(command)
	sm.logger.Error("Command processor saturated; rejecting command", "command_id", command.Id, "mutation_not_started", notStarted)
	result := &v1.CommandResult{
		CommandId:          command.Id,
		MutationNotStarted: notStarted,
		Payload:            &v1.CommandResult_ErrorResponse{ErrorResponse: &v1.ErrorResponse{Error: agentwire.AgentBusyPrefix + "command processor saturated; this delivery was rejected without running"}},
	}
	return sm.queueControlResult(ctx, from, withResultDelivery(received, result))
}

// claimsNotStarted reports whether an answer refusing this delivery may claim
// mutation_not_started: only for a ledgered command whose ID is not in flight
// (in the ledger, the queue or a running handler). A duplicate delivery says
// nothing about the one still queued or running, and a read claims nothing.
func (sm *StreamManager) claimsNotStarted(command *v1.Command) bool {
	return command.Id != "" && commandNeedsDedup(command) && sm.commands != nil && !sm.commands.commandInFlight(command.Id)
}

// queuePong admits a pong best-effort. The server's ping only refreshes
// liveness, which Recv already did; losing one pong costs nothing a reconnect
// would fix, while retiring the stream would churn it. A full queue drops the
// pong and counts it.
func (sm *StreamManager) queuePong(ctx context.Context, pong outgoingResult) bool {
	if ctx.Err() != nil {
		return false
	}
	select {
	case sm.controlResults <- pong:
	default:
		sm.logger.Warn("Control reply queue full; dropping pong", "command_id", pong.result.CommandId)
		metrics.CountDrop(metrics.DropCommand, "pong_queue_full")
	}
	return true
}

// queueControlResult admits a control reply for a command that arrived on
// from. Recv must never wait for result retries or queue space: control replies
// have reserved admission and workers. Exhaustion is explicit, never a blocked
// reader or a silent drop: the lost reply is logged with its command ID and
// counted, and the current generation is retired, since its replies are not
// getting out. A retired generation is left to its replacement: reaching the
// reconnector from it would overwrite the down reason or close the healthy
// replacement. Either way the reader keeps draining what its Recv returns.
func (sm *StreamManager) queueControlResult(ctx context.Context, from receivedOn, reply outgoingResult) bool {
	result := reply.result
	if ctx.Err() != nil {
		sm.logger.Warn("Service stopping; control reply dropped", "command_id", result.CommandId)
		metrics.CountDrop(metrics.DropCommand, "stopping")
		return false
	}
	select {
	case sm.controlResults <- reply:
		return true
	default:
	}
	// Local: the agent's own queue is full, not the API's slots.
	err := agenterrors.LocalFailure(status.Error(codes.ResourceExhausted, "command control reply queue full"))
	metrics.CountDrop(metrics.DropCommand, "result_queue_saturated")
	if sm.retireReceived(from, err) {
		sm.logger.Error("Cannot admit control reply; command stream retired", "command_id", result.CommandId, "error", err)
		return true
	}
	sm.logger.Error("Cannot admit control reply for a command from a retired stream generation; reply dropped", "command_id", result.CommandId, "error", err)
	return true
}

// refuseAfterHalfClose deals with a command the API sent after the ordered
// shutdown half-closed the stream, without running it: a command is never
// dropped silently (agent-commands criterion 22). End holds the stream's send
// turn until the stream is closed, so only a command with a delivery ID can be
// answered: its error goes through the control lane, over
// SubmitCommandResult, flagged mutation_not_started as a saturation answer is
// (claimsNotStarted). The API's waiter then gets an answer instead of an
// unknown outcome, and stops holding the identity lease until its deadline
// (agent-connection criterion 12). A command without a delivery ID is logged
// and counted as stopping. A ping needs no answer: the API ends the stream.
func (sm *StreamManager) refuseAfterHalfClose(command *v1.Command) {
	if command == nil || command.GetPingRequest() != nil {
		return
	}
	if command.ResultDeliveryId == "" || sm.run.get().Err() != nil {
		sm.dropStoppingCommand(command)
		return
	}
	notStarted := sm.claimsNotStarted(command)
	sm.logger.Warn("Command received after the shutdown half-closed the command stream; answered without running", "command_id", command.Id, "payload_type", commandpolicy.PayloadType(command), "mutation_not_started", notStarted)
	result := &v1.CommandResult{
		CommandId:          command.Id,
		MutationNotStarted: notStarted,
		Payload:            &v1.CommandResult_ErrorResponse{ErrorResponse: &v1.ErrorResponse{Error: "agent shutting down: the command arrived after the agent ended its command stream and was not run"}},
	}
	select {
	case sm.controlResults <- withResultDelivery(localResultDeadline(command), result):
	default:
		// The stream is ending: nothing is retired, the reply is only counted.
		sm.logger.Error("Cannot admit the answer to a command received after the half-close; reply dropped", "command_id", command.Id)
		metrics.CountDrop(metrics.DropCommand, "result_queue_saturated")
	}
}

// handleReceiveError hands recovery to the single, guarded reconnector.
// expected indicates the disconnect was an ordinary teardown, so it is logged at
// WARN rather than ERROR to avoid alarming noise on routine reconnects.
func (sm *StreamManager) handleReceiveError(ctx context.Context, expected bool, err error) {
	// The reconnector cannot see this error any other way: CreateStream (its
	// Reestablish) returns nil even when the server is about to reject the
	// stream, because the rejection is delivered here, on Recv. Reporting it
	// makes the identity-conflict branch reachable and paces the retry.
	sm.reconnector.NoteDown(err)

	triggered := sm.triggerReconnect(ctx)

	if !triggered {
		sm.logger.Debug("Reconnection already in progress, receive goroutine exiting")
		return
	}

	switch {
	case agentwire.IsRenewalRequired(err):
		sm.logger.Info("Reopening the command stream for its planned renewal")
	case expected:
		sm.logger.Warn("Stream disconnected - attempting immediate reconnection")
	default:
		sm.logger.Error("Stream receive error occurred - attempting immediate reconnection before auto-restart")
	}
}

// retryFirstOpen hands a failed first open to the reconnector, which retries
// it like any reopen: the service runs without a stream until a round
// succeeds, and that round starts the stream's work and reader (OnUp). The
// down reason feeds the reconnector's pacing (an identity conflict waits its
// lease hint) and the connection monitor's restart decision; the reconnector
// records the stream down, which the monitor reads at its next check.
func (sm *StreamManager) retryFirstOpen(ctx context.Context, err error) {
	sm.reconnector.NoteDown(err)
	if sm.triggerReconnect(ctx) {
		sm.logger.Warn("Command stream did not open; its reconnector retries it", "error", err)
	}
}

// NotifySendFailure reports that the SEND side of the stream is wedged and hands
// recovery to the same guarded reconnector the receive side uses. Nothing else
// can: liveness is derived purely from Recv (the server's fixed 30s ping keeps
// refreshing it), so a stream whose Send blocks forever — the API stopped
// reading, the HTTP/2 flow-control window closed, and the first stuck Send holds
// the send turn until its stream context is cancelled — looked perfectly healthy
// while the agent was permanently mute. The Trigger's onDown closes the stream,
// which cancels that context and releases the send turn.
//
// Deliberately does NOT NoteDown: a send-side symptom ("timeout waiting for send
// turn") is not the reason the stream went down, and overwriting the receive
// side's verdict would hide an identity conflict from both the churn pacing and
// the connection monitor's restart decision.
//
// A retired generation's failure (streamutil.IsSuperseded) is ignored: tearing
// down its replacement would only churn the stream. Any other failure counts,
// classified or not: Manager.Send turns a panic in stream.Send into an error
// streamutil does not classify, and a stream whose sends keep failing that way
// would stay installed and mute while the server's pings keep its liveness
// fresh. A send that found no stream is not a wedge either. While a recovery
// loop runs it already owns the stream, and a Trigger there would still bump
// the reconnector's revision: the loop's next successful open would be
// discarded and reopened after a cooldown. Once a replacement is installed, a
// no-stream failure is stale. Only when neither holds (the loop panicked) is
// the heartbeat the one path back, so it still triggers.
func (sm *StreamManager) NotifySendFailure(err error) {
	if sm.run.get().Err() != nil || streamutil.IsSuperseded(err) {
		return
	}
	if sm.reconnector.IsReconnecting() {
		sm.logger.Debug("Reconnection already in progress, ignoring send-side failure", "error", err)
		return
	}
	if errors.Is(err, streamutil.ErrNoStream) && sm.mgr.Connected() {
		sm.logger.Debug("Send found no stream before the replacement was installed; ignoring", "error", err)
		return
	}
	sm.logger.Error("Send side of the command stream is wedged; forcing reconnection", "error", err)
	if !sm.triggerReconnect(sm.run.get()) {
		sm.logger.Debug("Reconnection already in progress, ignoring send-side failure")
	}
}

// triggerReconnect starts the single guarded recovery loop, tearing down the
// dead stream first; the reconnector records the stream down (DownSince),
// which the connection monitor reads at its next check. Returns false when a
// loop was already in flight.
//
// ctx is the caller's, for the log line only: the recovery loop outlives the
// reader or the open that reported the failure, so its lifetime is the service
// run context.
func (sm *StreamManager) triggerReconnect(ctx context.Context) bool {
	if sm.mgr.Ending() {
		return false // the ordered shutdown ends the stream; nothing reopens it
	}
	sm.logger.DebugContext(ctx, "Starting the stream recovery loop")
	//nolint:contextcheck // the loop outlives its caller; it runs under the service run context
	return sm.reconnector.Trigger(sm.run.get(), func() {
		// Close the current stream before attempting to re-establish it.
		sm.CloseStream()
	})
}

func (sm *StreamManager) notifyCommandStreamAccepted(ctx context.Context) {
	if sm.streamAccepted != nil {
		sm.streamAccepted()
	}
	sm.notifyRestored()
	if sm.metrics != nil {
		sm.metrics.RecordConnectionAttempt(ctx, "command_stream", "grpc", "success")
	}
}

// notifyRestored runs restored when this acceptance ends a loss, once per down
// period, so a stream that keeps dropping calls it once. The first stream and a
// planned renewal that reopens in time begin no period.
func (sm *StreamManager) notifyRestored() {
	if sm.restored == nil || sm.reconnector == nil {
		return
	}
	if down := sm.reconnector.DownPeriod(); !down.IsZero() && sm.restoredFor.Swap(down.UnixNano()) != down.UnixNano() {
		sm.restored()
	}
}

// recoverReceivePanic records a panic on the reader. When the reader still owns
// the current generation it then hands the stream to the reconnector, as a
// receive error does: returning quietly left the stream installed and writable
// with nobody reading it, heartbeats kept succeeding, and nothing noticed until
// the connection monitor restarted the pod. A retired reader's panic touches
// neither its replacement nor the reconnector: a NoteDown would invalidate a
// replacement that is still activating. Deferred after release, so it runs
// first and ctx still says whether this reader was retired.
func (sm *StreamManager) recoverReceivePanic(ctx context.Context, generation uint64, release func()) {
	r := recover()
	if r == nil {
		return
	}
	panicErr := fmt.Errorf("receive commands panic: %v", r)
	sm.errorHandler.HandlePanic(ctx, r, "stream_manager", "receive_panic")
	if !sm.generationLive(ctx, generation) {
		return
	}
	release()
	sm.handleReceiveError(ctx, false, panicErr)
}
