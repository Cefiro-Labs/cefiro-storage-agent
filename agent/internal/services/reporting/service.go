// Package reporting provides a modular event-driven reporting service for the Cefiro Storage agent.
// This file contains the main Service struct that coordinates all sub-components.
package reporting

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/cephcontract"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/discover/discoverers/eventbased"
	agenterrors "github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/errors"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kube"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/logging"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metrics"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/retry"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/services/streamutil"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/utils/background"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/agentwire"
	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"

	"google.golang.org/grpc"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// Service is the main coordinator for event-driven reporting functionality.
// It integrates multiple specialized components to handle resource discovery,
// change tracking, stream management, and communication with the API server.
type Service struct {
	logger       *slog.Logger
	runtime      reportingRuntime
	discoverer   *eventbased.EventBasedCephDiscoverer
	ctx          context.Context
	cancel       context.CancelFunc
	errorHandler *agenterrors.ErrorHandler
	metrics      *metrics.Collector

	// Component coordination. Stream mechanics (authenticated open, serialized
	// timeout-bounded send, close) live in the shared streamutil.Manager, same
	// machinery as the CommandStream side.
	streamManager   *streamutil.Manager[v1.ChangeSet, v1.ChangeResponse]
	queueProcessor  *QueueProcessor
	responseHandler *ResponseHandler
	converters      *Converters
	listeners       *Listeners

	// fatal, when set, learns that the service cannot report any more: its
	// discoverer failed to start, or panicked starting (ErrStartPanic).
	fatal func(error)

	// Service state. started is set by the one Start; running once the stream
	// was first up (firstUp), when the service reports. Both guarded by
	// runningMu.
	running bool
	started bool
	// everRan is set the first time the service runs (markRunning) and never
	// cleared: a RADOS change dropped before it is re-sent by the resync that
	// follows the first up, one dropped after the service ran is not.
	everRan      atomic.Bool
	runningMu    sync.RWMutex
	firstUpOnce  sync.Once
	shutdownOnce sync.Once
	stopDone     chan struct{}
	stopErr      error
	// workers counts the service's goroutines and the synchronous producers
	// it admits (Start, ReportRadosChange); shutdown closes it, then waits.
	workers background.Group

	// Guarded reconnect loop, shared machinery with the CommandStream side.
	reconnector *streamutil.Reconnector

	// radosResync asks the agent-owned Ceph auto-collector for a full re-emit
	// (ServiceDependencies). Called after a stream reconnect: RADOS events
	// emitted before the disconnect may have been dropped, and the collector's
	// digest cache would otherwise keep the API stale until the next periodic
	// full scan window.
	radosResync func()
	// pgConfirm tells the Ceph auto-collector whether the API of the stream
	// just negotiated takes PG inventory confirmations (see ServiceDependencies).
	pgConfirm func(bool)
	// catchUp schedules the rescan a policy_rejected receipt calls for (catchup.go).
	catchUp *policyCatchUp
	// lastDropResync is when a dropped RADOS change last requested a resync
	// (Unix nanoseconds), for radosResyncMinInterval.
	lastDropResync atomic.Int64
	// radosNudge asks the collector to collect now; lastRadosNudge is when
	// it last did (Unix nanoseconds).
	radosNudge     func()
	lastRadosNudge atomic.Int64

	// SendWorker lifecycle. Unlike HandleResponses (bound to a specific stream and
	// therefore self-exiting when that stream closes), SendWorker is bound to the
	// StreamManager and transparently follows whatever stream is current — so it
	// does NOT exit on a reconnect it didn't itself trigger (e.g. one initiated by
	// the Recv side or token renewal). reconnectContext respawns the worker every time,
	// so without cancelling the previous one those reconnects would leak a worker,
	// leaving duplicate goroutines draining the same queue onto the same stream.
	// startSendWorkerContext cancels the prior worker — and waits for it — before
	// launching a new one (see stopSendWorkerLocked).
	sendWorkerCancel context.CancelFunc
	sendWorkerDone   chan struct{}
	sendWorkerMu     sync.Mutex
	// Each reader has a cancellable generation independent of the Start attempt.
	// Retiring a stream cancels its callbacks before closing the transport.
	responseMu         sync.Mutex
	responseCancel     context.CancelFunc
	responseGeneration uint64
	responseActive     bool

	// runCancel ends the goroutines Start launched (response handler, send
	// worker, K8s listener) and the reconnects they trigger, without touching
	// s.ctx; set by Start under runningMu. The run's context itself is never
	// stored: startRun hands it to each goroutine and to the reconnect
	// callbacks it registers.
	runCancel context.CancelFunc

	// The live Ceph RADOS stack (manager + collector + auto-collector + checker)
	// is owned by the agent (cmd/server) and shared with this service via
	// ReportRadosChange. Do NOT construct Ceph components here: a second live
	// stack used to run in parallel (duplicate K8s watches, duplicate RADOS
	// connection pools, and post-admin re-scan nudges landing on the wrong
	// collector).

}

type ServiceDependencies struct {
	Metrics *metrics.Collector
	// RadosResync asks the agent's Ceph auto-collector for a full re-emit:
	// the service owns no Ceph stack (see the radosResync field).
	RadosResync func()
	// RadosNudge asks the auto-collector to collect every namespace now,
	// after a stream reopens that was lost.
	RadosNudge func()
	// PGConfirm is told, with every negotiation, whether the API advertised
	// pginventory.ConfirmCapability: the collector sends no PG inventory
	// confirmation to an API that did not, and stops again when a reconnect
	// lands on one (an older API fails the part and its whole batch).
	PGConfirm func(bool)
	// Fatal, when set, is told that the service cannot report any more: its
	// discoverer, which is single-use, failed to start or panicked starting.
	// The agent exits (run_failed) so a fresh process reports again.
	Fatal func(error)
}

// reportSendTimeout bounds each Send on the ReportChanges stream (one
// report-v2 fragment of at most 1 MiB, or one set under the message limit),
// the wait for the send turn included, so a wedged send surfaces as a stream
// error and a reconnection instead of blocking the send worker forever. It is
// its own bound, not discovery.event_send_timeout: that knob is the change
// buffer's patience for one watch event, and its 5 s default per fragment
// failed every large transfer on an uplink slower than about 200 KB/s.
const reportSendTimeout = 30 * time.Second

// NewService creates a new modular reporting service instance
func NewService(
	logger *slog.Logger,
	resourceManager kube.ResourceObserver,
	client v1.AgentCommandClient,
	parentCtx context.Context,
	cfg *config.Config,
	errorHandler *agenterrors.ErrorHandler,
	dependencies ServiceDependencies,
) *Service {
	metricsCollector := dependencies.Metrics
	// Create discoverer for K8s resource events
	discoverer := eventbased.NewEventBasedCephDiscoverer(resourceManager, logger, cfg.Discovery)

	ctx, cancel := context.WithCancel(parentCtx)

	serviceLogger := logging.Component(logger, "event_driven_reporting")

	// Create sub-components
	queueProcessor := NewQueueProcessor(cfg.Discovery.WithDefaults().ChangeBufferSize, serviceLogger, errorHandler, metricsCollector)
	queueProcessor.maxBytes = cfg.API.GRPC.MaxChangeSetBytes
	// The connection authenticates every stream it opens (saas.Dial).
	streamManager := streamutil.NewManager(
		func(ctx context.Context) (grpc.BidiStreamingClient[v1.ChangeSet, v1.ChangeResponse], error) {
			return client.ReportChanges(reportStreamContext(ctx))
		},
		reportSendTimeout,
	)
	responseHandler := NewResponseHandler(serviceLogger, errorHandler)
	responseHandler.onResponse = queueProcessor.handleResponse
	responseHandler.streamEnding = streamManager.Ending
	converters := NewConverters(serviceLogger)
	converters.rawJSONOnly = queueProcessor.rawJSONOnly.Load
	listeners := NewListeners(serviceLogger, errorHandler)

	s := &Service{
		runtime:      defaultReportingRuntime(),
		logger:       serviceLogger,
		discoverer:   discoverer,
		ctx:          ctx,
		cancel:       cancel,
		errorHandler: errorHandler,
		metrics:      metricsCollector,

		// Component references
		streamManager:   streamManager,
		queueProcessor:  queueProcessor,
		responseHandler: responseHandler,
		converters:      converters,
		listeners:       listeners,

		running:     false,
		radosResync: dependencies.RadosResync,
		radosNudge:  dependencies.RadosNudge,
		pgConfirm:   dependencies.PGConfirm,
		catchUp:     newPolicyCatchUp(),
		fatal:       dependencies.Fatal,
	}

	responseHandler.onResponse = func(r *v1.ChangeResponse) {
		queueProcessor.handleResponse(r)
		if r.Status == agentwire.StatusPolicyRejected && s.catchUp != nil {
			s.catchUpAfterPolicyRejection()
		}
	}

	s.reconnector = &streamutil.Reconnector{
		Launch: s.workers.Go,
		Logger: serviceLogger,
		Name:   "report_changes_reconnection",
		// A round is 11 attempts, waits from 1s doubling to at most 5 minutes,
		// each spread by full jitter (docs/specs/agent-connection.md, Backoff).
		// An unreachable API is retried within retry.OutageCap. The cooldown
		// keeps its doubling: it is the only brake while the API accepts
		// streams and cannot persist their reports.
		Policy: retry.Policy{
			Backoff:   retry.Backoff{Initial: time.Second, Max: 5 * time.Minute, Multiplier: 2},
			Attempts:  11,
			OutageMax: retry.OutageCap,
			Metrics:   metricsCollector,
		},
		Cooldown: time.Minute,
		// Even accepted streams can fail immediately after negotiation. Repeated
		// short activations retain backoff across successful stream openings.
		MinStableUp: 30 * time.Second,
		Reestablish: func(ctx context.Context) error {
			if err := s.reconnectContext(ctx); err != nil {
				return fmt.Errorf("failed to reconnect stream: %w", err)
			}
			return nil
		},
		OnUp: func() {
			s.logger.Info("ReportChanges stream reconnected successfully")
			if s.metrics != nil {
				s.metrics.RecordConnectionAttempt(s.ctx, "report_changes", "grpc", "success")
			}
			// When Start's first open failed, this round's stream is the
			// first one up: the service runs from now on.
			_ = s.firstUp()
		},
		OnRoundFailed: func() {
			if s.metrics != nil {
				s.metrics.RecordConnectionAttempt(s.ctx, "report_changes", "grpc", "failed")
			}
		},
	}

	return s
}

// Start starts the reporting service. It makes the report stream's first
// open (open and negotiate) and returns once it did, so the API sees it after
// the command stream the agent started first. It never fails for a remote
// reason: a first open that failed is the reconnector's to retry, like any
// reopen. The first time the stream is up, by this open or by a reconnector
// round, the service runs (firstUp): it reports, and the discoverer starts,
// once, in the background, so its initial full scan (up to
// discovery.full_scan_timeout) holds neither Start nor the agent's session.
// Start fails only when the service is stopping or was started before, or
// when it panicked (ErrStartPanic). runningMu is held only to change state,
// never across the network, so IsRunning callers (NotifyResourcePatched,
// TriggerFullScan, ReportRadosChange) are not blocked by a start in progress.
func (s *Service) Start() (err error) {
	// Shutdown waits for an admitted Start, and a stopping service admits none.
	if !s.workers.Admit() {
		return fmt.Errorf("reporting service is stopping")
	}
	defer s.workers.Done()
	if err := s.beginStart(); err != nil {
		return err
	}

	// A recovered startup panic is still a failed start. Retire the run's
	// workers before returning; a caller must never receive nil for partial startup.
	defer func() {
		if recovered := recover(); recovered != nil {
			s.errorHandler.HandlePanic(s.ctx, recovered, "reporting", "start")
			err = s.recoverStartPanic(recovered)
		}
	}()

	s.logger.Info("Starting event-driven reporting service")
	runCtx := s.startRun()

	// Open the stream for sending changes (BEFORE starting the discoverer).
	stream, err := s.openNegotiatedStream(runCtx)
	if err != nil {
		s.errorHandler.HandleError(s.ctx, fmt.Errorf("error creating changes stream: %w", err), agenterrors.SeverityHigh, agenterrors.ErrorTypeNetwork, "reporting", "createStream")
		// The reconnector retries it; its first successful round runs the
		// service (OnUp).
		s.handleStreamErrorContext(runCtx, err)
		return nil
	}

	// Authentication is bound to each opening. The API ends authorization at
	// token expiry or its session cap; reconnect picks up the current token.
	// openNegotiatedStream has already received the report-v2 capabilities,
	// so queued reports cannot race negotiation.
	s.startResponseHandler(runCtx, stream)
	s.startSendWorkerContext(runCtx)

	// Ceph RADOS events arrive via ReportRadosChange, pushed by the agent-owned
	// Ceph stack (cmd/server) — this service starts no Ceph components.
	if err := s.firstUp(); err != nil {
		return err
	}

	// Same reason reconnectContext does this: the Ceph auto-collector records a
	// resource's digest when it enqueues, not when the API acks it, so everything
	// it emitted before this service ran (ReportRadosChange drops those) stays
	// suppressed until its own ~10-minute full scan. The production callback
	// just flips an atomic flag.
	if s.radosResync != nil {
		s.radosResync()
	}
	return nil
}

// beginStart admits the one Start: a second one is refused, even after the
// first returned (its reconnector owns the stream).
func (s *Service) beginStart() error {
	s.runningMu.Lock()
	defer s.runningMu.Unlock()
	if s.started {
		return fmt.Errorf("service is already started")
	}
	s.started = true
	return nil
}

// firstUp runs the service the first time its stream is up, once: it marks
// it running, so it reports, and starts the discoverer in the background. A
// later call does nothing. It fails when the service is stopping.
func (s *Service) firstUp() error {
	err := errAlreadyUp
	s.firstUpOnce.Do(func() {
		if err = s.markRunning(); err == nil {
			s.startDiscovery()
		}
	})
	if errors.Is(err, errAlreadyUp) {
		return nil
	}
	return err
}

// errAlreadyUp tells firstUp that an earlier call ran the service.
var errAlreadyUp = errors.New("already up")

// startDiscovery starts the discoverer in the background, once the stream it
// reports over is up: its initial full scan can last up to
// discovery.full_scan_timeout. A start that fails or panics while the service
// runs is fatal (Fatal): the discoverer is single-use, and nothing else would
// ever report the cluster.
func (s *Service) startDiscovery() {
	discoverer := s.discoverer
	s.workers.Go(func() {
		defer func() {
			if recovered := recover(); recovered != nil {
				s.errorHandler.HandlePanic(s.ctx, recovered, "reporting", "start_discovery")
				discoverer.Stop()
				s.reportFatal(fmt.Errorf("%w: %v", ErrStartPanic, recovered))
			}
		}()
		if err := discoverer.Start(s.ctx); err != nil && s.ctx.Err() == nil {
			err = fmt.Errorf("error starting event-based discoverer: %w", err)
			s.errorHandler.HandleError(s.ctx, err, agenterrors.SeverityHigh, agenterrors.ErrorTypeInternal, "reporting", "startDiscoverer")
			s.reportFatal(err)
		}
	})
}

// reportFatal tells the agent that the service cannot report any more.
func (s *Service) reportFatal(err error) {
	if s.fatal != nil {
		s.fatal(err)
	}
}

// markRunning publishes a running service, unless shutdown began meanwhile:
// shutdown cancels s.ctx before it takes runningMu, so either it sees
// running=true and stops everything, or this sees the cancellation and
// retires the run (outside the lock; shutdown stops the discoverer).
func (s *Service) markRunning() error {
	s.runningMu.Lock()
	err := s.ctx.Err()
	if err == nil {
		s.running = true
		s.everRan.Store(true)
	}
	runCancel := s.runCancel
	s.runningMu.Unlock()
	if err == nil {
		return nil
	}
	s.retireAttempt(runCancel)
	return fmt.Errorf("reporting service is stopping: %w", err)
}

// ErrStartPanic marks a Start, or a discoverer start, that panicked. It is
// terminal: the panic retired the run and stopped the discoverer, which
// cannot be started again, so the service can never report. The agent exits
// (run_failed) instead.
var ErrStartPanic = errors.New("reporting startup panic")

// recoverStartPanic retires the run and returns ErrStartPanic. It leaves
// s.ctx alone: shutdown cancels it.
func (s *Service) recoverStartPanic(recovered any) error {
	s.runningMu.Lock()
	s.running = false
	runCancel := s.runCancel
	s.runningMu.Unlock()
	s.retireAttempt(runCancel)
	if s.discoverer != nil {
		s.discoverer.Stop()
	}
	return fmt.Errorf("%w: %v", ErrStartPanic, recovered)
}

// retireAttempt ends a run: runCancel (the one startRun made, nil before
// any) ends its goroutines and the reconnects they trigger, then retireStream
// retires its stream.
func (s *Service) retireAttempt(runCancel context.CancelFunc) {
	if runCancel != nil {
		runCancel()
	}
	s.retireStream()
}

// retireStream retires the stream's owners in this order, the only one: the
// send worker, the response handler, then the stream. The send worker goes
// first because its context may still be live (a reconnect retires the
// stream inside the run): a live worker would see the closed stream as a
// failed send and report a stream error, or take a set from the queue it
// cannot send (stopSendWorkerLocked). The response handler goes before the
// stream, so its reader's end is never read as a disconnect.
func (s *Service) retireStream() {
	s.stopSendWorker()
	s.stopResponseHandler()
	if s.streamManager != nil {
		s.streamManager.Close()
	}
}

// startRun creates the run's context, registers the stream-error callbacks
// that hand a failure to the reconnector, and starts the K8s listener, which
// forwards the discoverer's changes to the queue for as long as the service
// runs (a reconnect replaces the send worker and the response handler, never
// the listener).
func (s *Service) startRun() context.Context {
	runCtx, runCancel := context.WithCancel(s.ctx)
	s.runningMu.Lock()
	s.runCancel = runCancel
	s.runningMu.Unlock()
	s.responseHandler.SetStreamErrorCallback(func(err error) { s.handleStreamErrorContext(runCtx, err) })
	s.queueProcessor.SetStreamErrorCallback(func(err error) { s.handleStreamErrorContext(runCtx, err) })
	listeners, discoverer := s.listeners, s.discoverer
	converters, queueProcessor := s.converters, s.queueProcessor
	s.workers.Go(func() { listeners.ListenAndReportChanges(runCtx, discoverer, converters, queueProcessor) })
	return runCtx
}

// EndStream ends the report stream for the agent's ordered shutdown, before
// StopContext, with a half-close the API answers: the API gives the identity
// lease up only on that end (streamutil.Manager.End). The stream is not
// reopened.
func (s *Service) EndStream(ctx context.Context) {
	s.logger.Info("Ending ReportChanges stream for shutdown")
	s.streamManager.End(ctx)
}

// StopContext retires this generation and waits for its workers. A timeout
// reports incomplete shutdown; the drain continues, and callers can wait again.
func (s *Service) StopContext(ctx context.Context) error {
	s.shutdownOnce.Do(func() {
		// The drain outlives the caller's wait: detached from its deadline.
		s.beginShutdown(context.WithoutCancel(ctx))
	})
	if err := background.WaitDone(ctx, s.stopDone); err != nil {
		return fmt.Errorf("reporting shutdown incomplete: %w", err)
	}
	return s.stopErr
}

func (s *Service) beginShutdown(ctx context.Context) {
	s.stopDone = make(chan struct{})
	s.workers.Close()
	go s.finishShutdown(ctx)
}

func (s *Service) finishShutdown(ctx context.Context) {
	defer func() {
		if recovered := recover(); recovered != nil {
			s.errorHandler.HandlePanic(ctx, recovered, "reporting", "shutdown")
			s.stopErr = fmt.Errorf("reporting shutdown panic: %v", recovered)
		}
		close(s.stopDone)
	}()
	if s.cancel != nil {
		s.cancel()
	}
	s.runningMu.Lock()
	s.running = false
	runCancel := s.runCancel
	s.runningMu.Unlock()
	s.retireAttempt(runCancel)
	if s.discoverer != nil {
		s.discoverer.Stop()
	}
	_ = s.workers.Wait(ctx) // unbounded (ctx is detached from the caller's deadline): StopContext's caller bounds its own wait
	s.logger.Info("Event-driven reporting service stopped")
}

// IsRunning returns whether the service is currently running
func (s *Service) IsRunning() bool {
	s.runningMu.RLock()
	defer s.runningMu.RUnlock()
	return s.running
}

// TrackedScope exposes the discoverer's last published read and log scope
// inputs, read as one value (see EventBasedCephDiscoverer.TrackedScope);
// empty without a discoverer.
func (s *Service) TrackedScope() eventbased.TrackedScope {
	if s.discoverer == nil {
		return eventbased.TrackedScope{}
	}
	return s.discoverer.TrackedScope()
}

// ReportRadosChange converts a Ceph RADOS collector change and enqueues it for
// reporting. The agent's Ceph change listener (cmd/server) fans the single
// collector's events out here; this service owns no Ceph lifecycle.
func (s *Service) ReportRadosChange(ch cephcontract.CephResourceChange) {
	// Stopping the service waits for this write too, not only for streams.
	if !s.workers.Admit() {
		// Stopped: a change dropped here is counted like one dropped before
		// the service runs (agent-metrics drop-site not_running).
		metrics.CountDrop(metrics.DropReporting, "not_running")
		return
	}
	defer s.workers.Done()

	if !s.IsRunning() {
		if !s.everRan.Load() {
			// Before the first run: the collector emits as soon as the Ceph
			// stack is up, ahead of the API dial. The first up (Start or
			// reconnectContext) calls radosResync, which emits everything
			// again, so nothing is lost and it is no drop: quiet and uncounted.
			s.logger.Debug("RADOS change before the reporting service first ran; the first up re-requests it",
				"resource", ch.Resource, "namespace", ch.Namespace)
			return
		}
		// Never silent: the collector already recorded this resource's digest when
		// it emitted, so a change dropped here is not re-emitted until its own
		// ~10-minute full scan. Start and reconnectContext call radosResync to close
		// that gap; this line is how the gap becomes visible in the logs.
		s.logger.Warn("Dropping RADOS change: reporting service is not running",
			"resource", ch.Resource, "namespace", ch.Namespace)
		metrics.CountDrop(metrics.DropReporting, "not_running")
		return
	}

	cs, err := s.converters.BuildChangeSetFromRadosChange(ch)
	if err != nil {
		// Refused whole, fail-closed (a daemon dump with a missing or invalid
		// identity, rank, quorum or up/in, or a payload that is not JSON). The
		// collector already recorded this resource's digest, so it is not
		// emitted again until its payload changes or its periodic full
		// collection; a resync would only be refused the same way.
		metrics.CountDrop(metrics.DropReporting, "rados_unconvertible")
		s.logger.Warn("Dropping a RADOS change the converter refuses",
			"error", err,
			"resource", ch.Resource,
			"namespace", ch.Namespace)
		return
	}
	if cs == nil {
		// Zero-change payload (e.g. empty mds_metadata) — nothing to report.
		return
	}

	if err := s.queueProcessor.EnqueueObservation(s.ctx, cs, ch.CollectedAt, enqueueTimeout); err != nil {
		s.logger.Error("Error enqueuing RADOS change set", "error", err)
		s.requestResyncAfterDrop()
	}
}

// radosResyncMinInterval bounds the resyncs dropped RADOS changes request:
// while the queue stays full every resync would be dropped the same way. A
// change dropped inside the interval is covered by the resync already
// requested, or else by the collector's next periodic full collection.
const radosResyncMinInterval = 30 * time.Second

func (s *Service) requestResyncAfterDrop() {
	if s.radosResync == nil {
		return
	}
	now := s.queueProcessor.now().UnixNano()
	last := s.lastDropResync.Load()
	if last != 0 && now-last < int64(radosResyncMinInterval) {
		return
	}
	if s.lastDropResync.CompareAndSwap(last, now) {
		s.radosResync()
	}
}

// nudgeRados has the resync a reopen owes collected now rather than at the
// next tick, at most once per radosResyncMinInterval: a stream that keeps
// reopening must not collect from the monitors every time.
func (s *Service) nudgeRados() {
	if s.radosNudge == nil {
		return
	}
	now := s.queueProcessor.now().UnixNano()
	last := s.lastRadosNudge.Load()
	if (last == 0 || now-last >= int64(radosResyncMinInterval)) && s.lastRadosNudge.CompareAndSwap(last, now) {
		s.radosNudge()
	}
}

// WakeReconnect ends the report stream's wait after a failed opening: the API
// just accepted the command stream again (agent-connection criterion 100).
func (s *Service) WakeReconnect() { s.reconnector.Wake() }

// handleStreamError is called when a fatal stream error occurs (EOF, network error, etc.)
// It hands recovery to the guarded reconnector, which retries until the service
// is stopped — NEVER gives up. If recovery stopped without success, nothing else
// would ever retry: the send worker already exited, no new stream errors can
// fire, and CommandStream heartbeats would keep the agent looking online while
// ReportChanges stayed silently dead for the life of the process.
func (s *Service) handleStreamErrorContext(ctx context.Context, err error) {
	if ctx.Err() != nil || (s.streamManager != nil && s.streamManager.Ending()) {
		return
	}
	// Track failures after negotiation as well as synchronous opening failures.
	s.reconnector.NoteDown(err)

	triggered := s.reconnector.Trigger(ctx, func() {
		if agentwire.IsRenewalRequired(err) {
			s.logger.Info("Reopening the stream for its planned renewal")
			return
		}
		s.logger.Warn("Stream error detected, initiating automatic reconnection", "error", err)
	})
	if !triggered {
		s.logger.Debug("Reconnection already in progress, ignoring duplicate stream error", "error", err)
	}
}

// One attempt: the caller owns retry timing. Reconnection must not nest a
// second retry budget inside the stream supervisor's backoff.
func (s *Service) openNegotiatedStream(ctx context.Context) (v1.AgentCommand_ReportChangesClient, error) {
	stream, err := s.streamManager.Open(ctx)
	if err != nil {
		return nil, err
	}
	if err := s.negotiateReport(ctx, stream); err != nil {
		s.streamManager.Close()
		return nil, err
	}
	return stream, nil
}

// reconnectContext performs one attempt owned by the supplied Start generation.
func (s *Service) reconnectContext(attemptCtx context.Context) error {
	if err := attemptCtx.Err(); err != nil {
		return err
	}
	// Retire send/receive owners before opening the replacement.
	s.retireStream()

	// Small delay to allow the server to finish tearing down the old stream.
	// Cancellable: an unconditional Sleep made shutdown wait out the full settle
	// before failing in createStream, widening the window in which this loop can
	// reopen a stream on a service that is stopping.
	select {
	case <-attemptCtx.Done():
		return attemptCtx.Err()
	case <-time.After(s.runtime.settleDelay):
	}

	// Create new stream
	stream, err := s.openNegotiatedStream(attemptCtx)
	if err != nil {
		return fmt.Errorf("failed to create new stream: %w", err)
	}

	// Restart response handler and send worker with new stream. HandleResponses is
	// stream-bound (the old one already exited when its stream closed); SendWorker
	// is StreamManager-bound, so startSendWorkerContext cancels the previous one first to
	// avoid leaking a duplicate worker on Recv-side/token-renewal reconnects.
	s.startResponseHandler(attemptCtx, stream)
	s.startSendWorkerContext(attemptCtx)

	// Kick off an immediate full scan so a fresh complete cycle gets the API
	// back in sync in seconds instead of waiting out the periodic scan
	// interval. Queued pre-disconnect batches are safe upserts that ship as-is
	// on the new stream (if the cycle was poisoned by a send failure, only its
	// completion trailer is dropped — see the queue processor). Same for the
	// RADOS side: the collector's digest cache would otherwise suppress
	// re-emission of dumps dropped around the disconnect. The first stream up
	// needs no extra scan: it starts the discoverer, whose initial scan is
	// one (firstUp).
	if s.IsRunning() {
		s.discoverer.TriggerFullScan()
	}
	if s.radosResync != nil {
		s.radosResync()
	}
	if s.IsRunning() && !s.reconnector.Renewing() {
		s.nudgeRados()
	}

	s.logger.Info("New stream created, response handler and send worker restarted")

	return nil
}

// startResponseHandler gives each stream its own callback lifetime. A canceled
// older Recv cannot reconnect or deliver a delayed ACK into the replacement.
func (s *Service) startResponseHandler(parent context.Context, stream v1.AgentCommand_ReportChangesClient) {
	s.responseMu.Lock()
	if s.responseCancel != nil {
		s.responseCancel()
	}
	ctx, cancel := context.WithCancel(parent)
	s.responseGeneration++
	generation := s.responseGeneration
	s.responseCancel = cancel
	s.responseActive = true
	handler := *s.responseHandler
	// Fence admission AND completion of callbacks against retirement. Checking
	// ctx only before processResponse leaves a callback already in progress free
	// to change capability/receipt state after the replacement has opened.
	// Keep Recv outside this lock: retiring waits for callbacks, never the wire.
	onResponse := handler.onResponse
	handler.onResponse = func(response *v1.ChangeResponse) {
		s.responseMu.Lock()
		defer s.responseMu.Unlock()
		if s.responseGeneration != generation || ctx.Err() != nil {
			return
		}
		if onResponse != nil {
			onResponse(response)
		}
	}
	onStreamError := handler.onStreamError
	handler.onStreamError = func(err error) {
		s.responseMu.Lock()
		defer s.responseMu.Unlock()
		if s.responseGeneration != generation || ctx.Err() != nil {
			return
		}
		if onStreamError != nil {
			onStreamError(err)
		}
	}
	s.responseMu.Unlock()
	release := func() {
		cancel()
		s.responseMu.Lock()
		defer s.responseMu.Unlock()
		if s.responseGeneration == generation {
			s.responseActive = false
			s.responseCancel = nil
		}
	}
	if !s.workers.Go(func() { defer release(); handler.HandleResponses(ctx, stream) }) {
		release()
	}
}

func (s *Service) stopResponseHandler() {
	s.responseMu.Lock()
	defer s.responseMu.Unlock()
	if s.responseCancel != nil {
		s.responseCancel()
		s.responseCancel = nil
	}
	s.responseActive = false
}

// IsTransportHealthy excludes delivery failures (a stalled receipt, an
// oversized resource): rebooting a connected agent cannot repair them, but a
// dead reader must count as down. A stream reopening after a planned renewal
// counts as up for the reconnector's grace (agent-connection criterion 91).
func (s *Service) IsTransportHealthy() bool {
	s.responseMu.Lock()
	active := s.responseActive
	s.responseMu.Unlock()
	if !s.IsRunning() {
		return false
	}
	return (active && s.streamManager != nil && s.streamManager.Connected() && !s.reconnector.IsReconnecting()) || s.reconnector.Renewing()
}

// startSendWorkerContext launches the single SendWorker goroutine, retiring any prior
// one first. SendWorker does not exit on stream close (it follows the
// StreamManager across reconnects), so respawning without this would leave the
// old worker running. The worker runs under a child of s.ctx, so both
// stopSendWorker and service shutdown (s.cancel) stop it.
func (s *Service) startSendWorkerContext(parent context.Context) {
	s.sendWorkerMu.Lock()
	defer s.sendWorkerMu.Unlock()

	s.stopSendWorkerLocked()

	workerCtx, cancel := context.WithCancel(parent)
	done := make(chan struct{})
	s.sendWorkerCancel, s.sendWorkerDone = cancel, done

	queueProcessor, streamManager := s.queueProcessor, s.streamManager
	if !s.workers.Go(func() {
		defer close(done)
		queueProcessor.SendWorker(workerCtx, streamManager)
	}) {
		cancel()
		close(done)
	}
}

// stopSendWorker cancels the current send worker and waits for it to exit.
func (s *Service) stopSendWorker() {
	s.sendWorkerMu.Lock()
	defer s.sendWorkerMu.Unlock()
	s.stopSendWorkerLocked()
}

// stopSendWorkerLocked cancels the current worker and blocks until it is gone.
// The caller must hold sendWorkerMu.
//
// Cancelling alone is NOT enough: the old worker stays alive until its in-flight
// Send returns, and while it lives it competes with the replacement for
// <-changesQueue — the runtime picks at random among ready cases. The dying
// worker can therefore dequeue a ChangeSet, fail to send it on its cancelled
// context and exit through the supersession branch, which neither requeues the
// set nor poisons the cycle: that ChangeSet is simply lost, and for a RADOS set
// the collector's digest cache suppresses it until its own ~10-minute full scan.
// The wait is bounded — cancelling the worker context also aborts the in-flight
// Send, since streamutil.Manager derives the per-send context from it.
func (s *Service) stopSendWorkerLocked() {
	if s.sendWorkerCancel == nil {
		return
	}
	s.sendWorkerCancel()
	<-s.sendWorkerDone
	s.sendWorkerCancel, s.sendWorkerDone = nil, nil
}

// IsHealthy requires the actual stream, not merely a running reconnect loop.
func (s *Service) IsHealthy() bool {
	receiptsHealthy := true
	if s.queueProcessor != nil {
		// Publish the receipt state even while disconnected: that is when
		// operators most need its metrics. Do not short-circuit this behind
		// stream health.
		receiptsHealthy = s.queueProcessor.receiptHealthy()
		receiptsHealthy = receiptsHealthy && !s.queueProcessor.HasOversizedResources()
	}
	return s.IsTransportHealthy() && receiptsHealthy
}

// NotifyResourcePatched delivers the update to this service's discoverer.
func (s *Service) NotifyResourcePatched(gvk schema.GroupVersionKind, obj *unstructured.Unstructured) bool {
	if !s.IsRunning() {
		return false
	}
	return s.discoverer.NotifyResourcePatched(gvk, obj)
}

// TriggerFullScan requests a scan from this service's discoverer.
func (s *Service) TriggerFullScan() bool {
	if !s.IsRunning() {
		return false
	}
	return s.discoverer.TriggerRequestedFullScan()
}

// LastDownErr includes failed initial negotiation as well as established stream failures.
func (s *Service) LastDownErr() error { return s.reconnector.LastDownErr() }

// DownSince returns when the report stream went down and has not been stably
// up since (its reconnector's rule: up for 30 s after a reopen), zero
// otherwise. The connection monitor counts the stream up only when its
// transport is healthy and this is zero.
func (s *Service) DownSince() time.Time { return s.reconnector.DownSince() }
