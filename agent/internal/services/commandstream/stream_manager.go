package commandstream

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	agenterrors "github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/errors"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metrics"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/retry"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/services/streamutil"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/utils/background"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/agentwire"
	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"

	"google.golang.org/grpc"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// resultSendTimeout bounds each Send on the command stream so a wedged
// connection surfaces an error to the sender (heartbeats, delivery lanes,
// telemetry) instead of blocking it until gRPC keepalive notices (~75s). It is
// also the delivery deadline of a result without a delivery ID.
const resultSendTimeout = 30 * time.Second

// StreamManager handles the gRPC bidirectional stream lifecycle. The stream
// mechanics (authenticated open, serialized timeout-bounded send, close,
// guarded reconnect loop) live in streamutil, shared with the ReportChanges
// side; this type owns what is CommandStream-specific: the command queue to
// the processor, the control-reply queue and the stream reader, heartbeat
// liveness tracking, and the initial handshake sends. It is the result lanes'
// port (send, submit); the lanes (resultLanes) deliver results, control
// replies and telemetry.
type StreamManager struct {
	// extraCapabilities, when set, names the namespace-dependent capabilities the
	// stream header carries beside the fixed ones.
	extraCapabilities func() []string
	controlHandler    func(receivedCommand) // installed before Start; never queued behind work
	// streamAccepted, installed before Start, runs once per accepted stream
	// generation (it cancels a pending shutdown restart, shutdownRestart).
	streamAccepted func()
	// restored, installed before Start, runs when a stream that was lost is
	// accepted again, once per down period (restoredFor is that period).
	restored    func()
	restoredFor atomic.Int64
	// streamWork, installed before Start, starts the service's work once its
	// first stream is up (Service.startStreamWork); OnUp runs it, for a first
	// open the reconnector retried. Nil for a manager built outside a Service.
	streamWork func()
	// commands, installed before Start, is the processor's bookkeeping of the
	// command IDs it holds. Nil (a manager built outside a Service) means the
	// reader cannot tell whether an ID is in flight, so a saturation rejection
	// never claims mutation_not_started.
	commands processorCommands
	logger   *slog.Logger
	// client opens every stream and submits results; the agent builds it once,
	// on its one API connection, before the manager. The connection
	// authenticates every call (saas.Dial).
	client       v1.AgentCommandClient
	errorHandler *agenterrors.ErrorHandler
	metrics      *metrics.Collector
	// run is the service's run context (Service.Start sets it).
	run *runContext

	// Shared stream mechanics (open/send/close) and the guarded reconnect loop.
	mgr         *streamutil.Manager[v1.CommandResult, v1.Command]
	reconnector *streamutil.Reconnector

	// commandChan carries received commands to the processor (commandQueues).
	// controlResults is the reader's queue of control replies; a full one
	// retires the stream (queueControlResult).
	commandChan    chan receivedCommand
	controlResults chan outgoingResult
	// lanes deliver the results, the control replies and telemetry.
	lanes *resultLanes

	// Liveness: the last message of any kind the server sent on the installed
	// generation (a ping, a command), not a reply to our heartbeat
	lastServerMessage           time.Time
	lastServerMessageGeneration uint64
	serverMessageMu             sync.RWMutex
	heartbeatInterval           time.Duration

	// Agent version info reported to API at every stream open. versionMu
	// guards it: the agent refreshes the Kubernetes version at runtime.
	versionMu    sync.Mutex
	agentVersion string
	k8sVersion   string
	// cephLibRelease is the Ceph release this binary's librados comes from
	// (build-time sealed, see main.CephLibRelease). Reported in the status
	// metadata so the API can gate CephX rotations / Ceph upgrades that this
	// agent's client library could not survive. Empty = not reported.
	cephLibRelease string

	// wg counts this manager's long-lived goroutines so Service.StopContext can wait
	// for them (bounded). nil when the manager is built outside a Service.
	wg *background.Group

	// Reader ownership is tied to an installed stream generation. Retiring an
	// old reader cannot clear the replacement's admission flag.
	receiverMu         sync.Mutex
	receiverActive     bool
	receiverGeneration uint64
	receiverCancel     context.CancelFunc
}

// processorCommands is the command processor's bookkeeping the stream reader
// needs to queue a command and to answer one the full queue refused.
type processorCommands interface {
	noteQueued(id string)
	noteFinished(id string)
	commandInFlight(id string) bool
}

// NewStreamManager creates a new stream manager
func NewStreamManager(
	logger *slog.Logger,
	client v1.AgentCommandClient,
	errorHandler *agenterrors.ErrorHandler,
	metrics *metrics.Collector,
	run *runContext,
	heartbeatInterval time.Duration,
	queues commandQueues,
) *StreamManager {
	sm := &StreamManager{
		commandChan:       queues.commands,
		controlResults:    make(chan outgoingResult, DefaultControlResultBuffer),
		logger:            logger.With("component", "stream_manager"),
		client:            client,
		errorHandler:      errorHandler,
		metrics:           metrics,
		run:               run,
		heartbeatInterval: heartbeatInterval,
	}

	sm.lanes = &resultLanes{port: sm, logger: sm.logger, errorHandler: errorHandler,
		results: queues.results, control: sm.controlResults, telemetry: queues.telemetry}

	sm.mgr = streamutil.NewManager(
		func(ctx context.Context) (grpc.BidiStreamingClient[v1.CommandResult, v1.Command], error) {
			return sm.client.CommandStream(commandStreamContext(ctx, sm.streamCapabilities()...))
		},
		resultSendTimeout,
	)

	sm.reconnector = &streamutil.Reconnector{
		Launch: func(fn func()) bool { return goTracked(sm.wg, fn) },
		Logger: sm.logger,
		Name:   "stream_reconnection",
		// Faster recovery than the report stream: a round is 16 attempts, waits
		// from 500ms ×1.8 to at most 2 minutes, each spread by full jitter. An
		// unreachable API is retried within retry.OutageCap.
		Policy: retry.Policy{
			Backoff:   retry.Backoff{Initial: 500 * time.Millisecond, Max: 2 * time.Minute, Multiplier: 1.8},
			Attempts:  16,
			OutageMax: retry.OutageCap,
			Metrics:   metrics,
		},
		Cooldown:      10 * time.Second,
		OutageCeiling: retry.OutageCap,
		// CreateStream returns nil even when the server rejects the stream inside
		// its handler — that verdict lands on receiveGeneration's first Recv. Without
		// this, the reject/reopen cycle carries no delay at all.
		MinStableUp: 30 * time.Second,
		Reestablish: func(ctx context.Context) error {
			if err := sm.createStream(ctx); err != nil {
				return fmt.Errorf("failed to create stream: %w", err)
			}
			return nil
		},
		OnUp: func() {
			// Opening is not acceptance; the current reader publishes Up on
			// its first server response.
			if sm.streamWork != nil {
				sm.streamWork()
			}
			sm.startReceiver()
		},
		OnRoundFailed: func() {
			if sm.metrics != nil {
				sm.metrics.RecordConnectionAttempt(sm.run.get(), "command_stream", "grpc", "failed")
			}
		},
		OnPanic: func(rec any) {
			sm.errorHandler.HandlePanic(sm.run.get(), rec, "stream_manager", "reconnection_panic")
		},
	}

	return sm
}

// SetVersionInfo sets the agent version, Kubernetes version and Ceph client
// library release to report to the API.
func (sm *StreamManager) SetVersionInfo(agentVersion, k8sVersion, cephLibRelease string) {
	sm.versionMu.Lock()
	sm.agentVersion = agentVersion
	sm.k8sVersion = k8sVersion
	sm.cephLibRelease = cephLibRelease
	sm.versionMu.Unlock()
	sm.logger.Debug("Agent version info set", "agent_version", agentVersion, "k8s_version", k8sVersion, "ceph_lib_release", cephLibRelease)
}

// commandStreamContext advertises, when the agent opens CommandStream, the
// command capabilities the API must see on that stream before it sends their
// payloads: an older agent reconnecting opens a stream without them.
func commandStreamContext(ctx context.Context, extra ...string) context.Context {
	caps := append(slices.Clone(capabilitiesInHeader), extra...)
	return agentwire.WithCommandCapabilities(ctx, caps...)
}

// streamCapabilities are the capabilities beyond the fixed ones that depend on
// the agent's namespace and configuration (object-storage-v4, rgw-admin-ops-v1).
func (sm *StreamManager) streamCapabilities() []string {
	if sm.extraCapabilities == nil {
		return nil
	}
	return sm.extraCapabilities()
}

// createStream establishes a new authenticated stream with the API and sends
// its opening exchange: the initial heartbeat, then the agent status.
func (sm *StreamManager) createStream(ctx context.Context) error {
	sm.logger.Info("Creating new command stream")

	stream, err := sm.mgr.Open(ctx)
	if err != nil {
		sm.reportOpenFailure(ctx, err, "establish_stream")
		return fmt.Errorf("failed to establish command stream: %w", err)
	}

	// Do NOT refresh lastServerMessage here. Opening a stream proves nothing
	// about the server (grpc-go's Open is not blocking and the server may reject
	// it inside the handler), and this function is the reconnector's Reestablish:
	// a churn loop would refresh liveness on every attempt, keeping IsHealthy()
	// true forever so FailureCount never accrues and the ordered reboot never
	// fires. Liveness comes from real server traffic only (see stream_receive.go);
	// the server's fixed 30s ping restores the mark well inside the 90s ceiling.

	// mgr.Send serializes against the drainer / heartbeat / saturation-error
	// senders on the same stream.
	initialHeartbeat := &v1.CommandResult{
		CommandId: "initial",
		Payload: &v1.CommandResult_Heartbeat{
			Heartbeat: &v1.Heartbeat{
				Timestamp: time.Now().Unix(),
			},
		},
	}
	if err := sm.send(ctx, initialHeartbeat); err != nil {
		err = sm.openingVerdict(ctx, stream, err)
		sm.CloseStream()
		sm.reportOpenFailure(ctx, err, "send_initial_heartbeat")
		return fmt.Errorf("failed to send initial heartbeat: %w", err)
	}

	sm.sendAgentStatus(ctx)
	sm.logger.Info("Command stream created successfully with initial heartbeat")
	return nil
}

// openingVerdict replaces a send error that is an EOF by the server's own
// verdict on the opening: Send returns EOF for a rejection, and Recv owns the
// actual status. It waits for that verdict at most resultSendTimeout.
func (sm *StreamManager) openingVerdict(ctx context.Context, stream v1.AgentCommand_CommandStreamClient, err error) error {
	if !errors.Is(err, io.EOF) {
		return err
	}
	done := make(chan error, 1)
	if !goTracked(sm.wg, func() { _, verdict := stream.Recv(); done <- verdict }) {
		return err
	}
	timer := time.NewTimer(resultSendTimeout)
	defer timer.Stop()
	select {
	case verdict := <-done:
		if verdict != nil {
			return verdict
		}
		return err
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return context.DeadlineExceeded
	}
}

// sendAgentStatus sends the agent status (version info) after the initial
// heartbeat. The Ceph client library release rides the metadata Struct rather
// than its own field, so an agent and an API on different builds keep
// interoperating on the same protobuf; an API that doesn't read it simply
// ignores the key. A failed send is reported but does not fail the open.
func (sm *StreamManager) sendAgentStatus(ctx context.Context) {
	sm.versionMu.Lock()
	agentVersion, k8sVersion, cephLibRelease := sm.agentVersion, sm.k8sVersion, sm.cephLibRelease
	sm.versionMu.Unlock()
	var statusMetadata *structpb.Struct
	if cephLibRelease != "" {
		if md, err := structpb.NewStruct(map[string]any{"ceph_lib_release": cephLibRelease}); err == nil {
			statusMetadata = md
		} else {
			sm.logger.Warn("Could not build agent status metadata", "error", err)
		}
	}
	agentStatus := &v1.CommandResult{
		CommandId: "status",
		Payload: &v1.CommandResult_AgentStatus{
			AgentStatus: &v1.AgentStatus{
				AgentVersion: agentVersion,
				K8SVersion:   k8sVersion,
				Metadata:     statusMetadata,
				Timestamp:    timestamppb.Now(),
			},
		},
	}
	if err := sm.send(ctx, agentStatus); err != nil {
		sm.errorHandler.HandleError(ctx, err, agenterrors.SeverityMedium, agenterrors.ErrorTypeNetwork, "stream_manager", "send_agent_status")
		return
	}
	sm.logger.Info("Initial agent status sent",
		"agent_version", agentVersion,
		"k8s_version", k8sVersion,
		"ceph_lib_release", cephLibRelease)
}

// reportOpenFailure classifies a failed open as SendResult and the result lane
// do. createStream is the reconnector's Reestablish: during an outage it runs up
// to 16 times a round, and the reconnector already logs a warning and counts a
// retry per failed attempt. An expected disconnect (Unavailable, EOF) is a WARN
// line; only an unexpected failure (an identity conflict, Unauthenticated, an
// internal error) goes to the high-severity handler and its stack trace.
func (sm *StreamManager) reportOpenFailure(ctx context.Context, err error, operation string) {
	if streamutil.IsExpectedDisconnect(err) {
		sm.logger.Warn("Command stream open failed on an expected disconnect; the reconnector retries", "operation", operation, "error", err, "code", status.Code(err).String())
		return
	}
	sm.errorHandler.HandleError(ctx, err, agenterrors.SeverityHigh, agenterrors.ErrorTypeNetwork, "stream_manager", operation)
}

// CloseStream gracefully closes the current stream by cancelling its per-stream
// context (safe even with a Send in flight — see streamutil.Manager). Cannot
// fail: cancelling is unconditional and idempotent.
func (sm *StreamManager) CloseStream() {
	sm.logger.Info("Closing command stream gracefully")
	sm.mgr.Close()
}

// EndStream ends the stream for the ordered shutdown with a half-close the API
// answers (streamutil.Manager.End). The stream is not reopened afterwards.
func (sm *StreamManager) EndStream(ctx context.Context) {
	sm.logger.Info("Ending command stream for shutdown")
	sm.mgr.End(ctx)
}

// SendResult sends a heartbeat (its only caller, the heartbeat manager)
// directly on the stream. Command results go through the result lane instead.
func (sm *StreamManager) SendResult(result *v1.CommandResult) error {
	if err := sm.send(sm.run.get(), result); err != nil {
		// Don't escalate an ordinary disconnect to the high-severity (stack-trace)
		// handler; the caller still gets the error and reconnection recovers.
		if !streamutil.IsExpectedDisconnect(err) {
			sm.errorHandler.HandleError(sm.run.get(), err, agenterrors.SeverityHigh, agenterrors.ErrorTypeNetwork, "stream_manager", "send_result")
		}
		return fmt.Errorf("failed to send result: %w", err)
	}
	return nil
}

// send counts transport attempts independently of command processing.
func (sm *StreamManager) send(ctx context.Context, result *v1.CommandResult) error {
	err := sm.mgr.Send(ctx, result)
	if err != nil && sm.metrics != nil {
		sm.metrics.RecordSendFailure(ctx)
	}
	return err
}

// noteServerMessage records the time of the last server message
func (sm *StreamManager) noteServerMessage(generation uint64) {
	sm.serverMessageMu.Lock()
	sm.lastServerMessage = time.Now()
	sm.lastServerMessageGeneration = generation
	sm.serverMessageMu.Unlock()
}

// Renewing reports whether the stream is reopening after a planned renewal of
// its authorization, within the reconnector's grace (agent-connection
// criterion 91). False for a manager built outside a Service.
func (sm *StreamManager) Renewing() bool {
	return sm.reconnector != nil && sm.reconnector.Renewing()
}

// IsStreamHealthy checks if the CommandStream is currently healthy and active
func (sm *StreamManager) IsStreamHealthy() bool {
	stream, generation := sm.mgr.Snapshot()
	if stream == nil {
		sm.logger.Debug("Stream health check: stream is nil")
		return false
	}

	// Check if we've received a server message recently
	sm.serverMessageMu.RLock()
	lastResponse := sm.lastServerMessage
	lastGeneration := sm.lastServerMessageGeneration
	sm.serverMessageMu.RUnlock()
	if lastResponse.IsZero() || lastGeneration != generation {
		return false // Opening/buffering sends is not proof the peer accepted us.
	}

	maxAge := sm.receiveProgressLimit()

	isHealthy := time.Since(lastResponse) < maxAge
	if !isHealthy {
		sm.logger.Debug("Stream health check: heartbeat too old",
			"last_response", lastResponse,
			"max_age", maxAge,
			"time_since", time.Since(lastResponse))
	}

	return isHealthy
}

// StartReceiving starts the goroutine that receives commands from the stream
func (sm *StreamManager) StartReceiving() {
	sm.startReceiver()
}

// startReceiver admits at most one reader for each installed generation.
// A retired reader may still be leaving Recv, but cannot follow the replacement
// or clear the new reader's ownership.
func (sm *StreamManager) startReceiver() {
	stream, generation := sm.mgr.Snapshot()
	ctx, cancel := context.WithCancel(sm.run.get())
	sm.receiverMu.Lock()
	if !sm.generationLive(ctx, generation) {
		sm.receiverMu.Unlock()
		cancel()
		return
	}
	if sm.receiverActive && sm.receiverGeneration == generation {
		sm.receiverMu.Unlock()
		cancel()
		return
	}
	if sm.receiverCancel != nil {
		sm.receiverCancel()
	}
	sm.receiverActive = true
	sm.receiverGeneration = generation
	sm.receiverCancel = cancel
	sm.receiverMu.Unlock()
	release := sync.OnceFunc(func() {
		cancel()
		sm.receiverMu.Lock()
		defer sm.receiverMu.Unlock()
		if sm.receiverGeneration == generation {
			sm.receiverActive = false
			sm.receiverCancel = nil
		}
	})
	if !goTracked(sm.wg, func() { sm.watchReceiveProgress(ctx, generation) }) {
		release()
		return
	}
	if !goTracked(sm.wg, func() { sm.receiveGeneration(ctx, stream, generation, release) }) {
		release()
	}
}

// StartSending starts the result lanes under the run context. Every command
// result goes through a delivery lane, with a delivery ID (over
// SubmitCommandResult) or without one (a shutdown acknowledgment, or any
// result for an API that sends no delivery ID, over the stream): four attempts
// at a time for the processor's results, two reserved for control replies. A
// lane replaces a result the API cannot receive, counts every result it gives
// up on and never holds the others behind a slow one; a panic in an attempt is
// recovered as that attempt's error. Telemetry never waits for either lane.
func (sm *StreamManager) StartSending() {
	sm.lanes.start(sm.run.get(), sm.wg)
}
