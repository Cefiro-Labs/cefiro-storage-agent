package commandstream

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/chanutil"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"
	agenterrors "github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/errors"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/handlers"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kube"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metrics"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/scraper"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/utils/background"
	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
)

// Service is the main coordinator for the command stream functionality
type Service struct {
	logger *slog.Logger
	// offerMetrics is the exporter's OfferMetrics, fixed by NewService; nil
	// without an exporter.
	offerMetrics func([]*v1.TimeSeries)

	// Components
	streamManager     *StreamManager
	heartbeatManager  *HeartbeatManager
	commandDispatcher *CommandDispatcher
	commandProcessor  *CommandProcessor

	// Service state
	running   bool
	starting  bool // Start is opening the stream without holding runningMu
	runningMu sync.RWMutex
	stopped   bool // guarded by runningMu; Stop is final, Start then refuses
	// streamWork starts the work that needs a stream once (startStreamWork).
	streamWork sync.Once
	drained    <-chan struct{} // guarded by runningMu; closed once the goroutines drained
	cancel     context.CancelFunc

	// run is the run context every component reads; Start sets it.
	run *runContext

	// wg counts every long-lived goroutine of this service (receive, send,
	// heartbeat, command processing and the dispatch handlers) so
	// StopContext can wait for them instead of returning while work is still in
	// flight. Once StopContext began it admits none: a reconnect already in flight
	// cannot start a receiver after StopContext's wait (background.Group).
	wg background.Group

	// queues are made once, in NewService, and never replaced.
	queues commandQueues
}

// commandQueues connect the stream reader, the processor and the delivery
// lanes. NewService makes them and hands them to each component's
// constructor.
type commandQueues struct {
	// commands carries received commands from the stream reader to the processor.
	commands chan receivedCommand
	// results carries the processor's results to the delivery lanes.
	results chan outgoingResult
	// telemetry carries fire-and-forget telemetry (scraped metrics, nodefs) on
	// its own lane, so a telemetry burst can never delay a command result
	// (head-of-line blocking). Node-fs sends evict the oldest entry and never
	// block; a scrape flush waits for room, bounded by the scraper's flush
	// interval, so it never evicts its own earlier chunks.
	telemetry chan *v1.CommandResult
}

// runContext holds the service's run context. The Service owns one and every
// component reads it through the same pointer, so none keeps a copy: Start
// sets a fresh context before it launches any goroutine, and StopContext cancels it.
// It is not guarded by runningMu: Start holds that lock while the components
// it starts read the context.
type runContext struct {
	current atomic.Pointer[context.Context]
}

// newRunContext returns a holder set to ctx. NewService's holds
// context.Background(), whose Done never closes, until Start.
func newRunContext(ctx context.Context) *runContext {
	r := &runContext{}
	r.set(ctx)
	return r
}

func (r *runContext) get() context.Context { return *r.current.Load() }

func (r *runContext) set(ctx context.Context) { r.current.Store(&ctx) }

// Hooks link the command stream to the rest of the agent. Service.SetHooks
// installs them once, before Start; a nil hook is off.
type Hooks struct {
	// PatchNotifier fast-paths a successful resource patch into the reporting
	// stream. Nil reports nothing.
	PatchNotifier handlers.PatchNotifier
	// FullScanTrigger queues a discovery full scan after an apply or a create,
	// so installs surface without waiting for a watcher match.
	FullScanTrigger func() bool
	// LogScope is what get_logs_request may read. Nil refuses every
	// on-demand log read.
	LogScope handlers.LogScopeSource
	// ReadNamespaces are the namespaces a list of a Pod, ConfigMap or Event,
	// and a reclaim policy lookup, may read (handlers.ReadScope). Nil refuses
	// them all.
	ReadNamespaces func() []string
	// Restart is the restart the command stream asks for on its own, when
	// abandoned handlers leak the management-policy fence. It is not the API's
	// shutdown notification, so it never borrows NewService's shutdown: the
	// exit names its own reason.
	Restart func(reason string)
	// Restored runs when the command stream is accepted again after it was
	// lost (agent-connection criterion 100). It must not block.
	Restored func()
}

// TelemetryExport is the agent's exporter as the command stream uses it: the
// command applies and reads it, and every metrics message handed to the
// telemetry lane is offered to it (docs/specs/telemetry-export.md).
type TelemetryExport interface {
	handlers.TelemetryExporter
	OfferMetrics(series []*v1.TimeSeries)
}

type ServiceResources struct {
	// TelemetryExport is nil in a service built without an exporter: the
	// command is then answered as unavailable and nothing is offered.
	TelemetryExport  TelemetryExport
	MountMaintenance handlers.MountMaintenanceExecutor
	// NodeMaintenance is nil unless the agent's node maintenance is configured:
	// the command is then answered as unavailable and the capability not advertised.
	NodeMaintenance handlers.NodeMaintenanceExecutor
	// MirrorPeering is nil unless mirroring.peering.enabled is on: the command is
	// then answered as unavailable and the capability not advertised.
	MirrorPeering handlers.MirrorPeeringExecutor
	// MirrorFailover is nil unless mirroring.failover.enabled is on: the command
	// is then refused as not configured and the capability is not advertised.
	MirrorFailover  handlers.MirrorFailoverExecutor
	ResourceManager kube.CommandResourceManager
	ScraperManager  scraper.ManagerInterface
	CephAdmin       handlers.CephAdminExecutor
	// CollectNudger, when set, re-collects a Ceph namespace after a successful
	// Rook CR patch: the Ceph connection manager.
	CollectNudger CollectNudger
	// OperatorInstall, when set, adds the negative operator-install capability.
	OperatorInstall OperatorInstallProbe
	// RGWAdmin runs the rgw_ admin operations. The agent advertises
	// rgw-admin-ops-v1 only when it is wired and the configuration turns the
	// operations on (docs/specs/rgw-admin-operations.md, criterion 4).
	RGWAdmin handlers.RGWAdminExecutor
}

// CollectNudger re-collects a Ceph namespace after a successful mutation the
// admin executor did not run, at once and as the change settles; it owns the
// delays and cancels the ones not yet due when the namespace goes or it stops.
// Implemented by ceph.CephConnManager.
type CollectNudger interface {
	RefreshAfterMutation(namespace string)
}

// NewService creates a new command stream service with all components. It is
// the agent's only production constructor, and its dispatcher enforces the
// management policy (NewCommandDispatcher). shutdown is the agent's ordered
// restart: it runs when the API sends a ShutdownNotification (after its grace
// period) and when abandoned handlers block a policy revision. It is
// required; the service never exits the process itself.
func NewService(
	logger *slog.Logger,
	client v1.AgentCommandClient,
	errorHandler *agenterrors.ErrorHandler,
	metrics *metrics.Collector,
	cfg *config.Config,
	resources ServiceResources,
	shutdown func(reason string),
) *Service {
	// Get heartbeat interval from config
	heartbeatInterval := DefaultHeartbeatInterval
	if cfg != nil && cfg.HeartbeatInterval > 0 {
		heartbeatInterval = cfg.HeartbeatInterval
	}

	run := newRunContext(context.Background())
	queues := commandQueues{
		commands:  make(chan receivedCommand, DefaultCommandChannelBuffer),
		results:   make(chan outgoingResult, DefaultResultChannelBuffer),
		telemetry: make(chan *v1.CommandResult, DefaultTelemetryChannelBuffer),
	}
	s := &Service{
		logger: logger.With("component", "commandstream_service"),
		run:    run,
		queues: queues,
	}

	s.streamManager = NewStreamManager(logger, client, errorHandler, metrics, run, heartbeatInterval, queues)
	s.heartbeatManager = NewHeartbeatManager(logger, errorHandler, metrics, run, heartbeatInterval)
	s.commandDispatcher = NewCommandDispatcher(logger, resources.ResourceManager, resources.ScraperManager, resources.CephAdmin, run)
	s.commandDispatcher.mountMaintenance = resources.MountMaintenance
	s.commandDispatcher.nodeMaintenance = resources.NodeMaintenance
	if resources.TelemetryExport != nil {
		s.commandDispatcher.telemetryExport = resources.TelemetryExport
		s.offerMetrics = resources.TelemetryExport.OfferMetrics
	}
	s.commandDispatcher.mirrorPeering = resources.MirrorPeering
	s.commandDispatcher.mirrorFailover = resources.MirrorFailover
	s.commandDispatcher.operatorInstall = resources.OperatorInstall
	s.commandDispatcher.collectNudger = resources.CollectNudger
	s.commandDispatcher.writeScope = agentWriteScope(cfg)
	s.commandDispatcher.rgwAdmin = resources.RGWAdmin
	s.commandDispatcher.rgwAdminEnabled = cfg != nil && cfg.RGWAdminOpsEnabled
	s.streamManager.extraCapabilities = s.commandDispatcher.namespaceCapabilities
	if shutdown == nil {
		s.logger.Error("Command stream service built without a shutdown callback; API shutdown notifications will not restart the agent")
	}
	// The ordered restart an API shutdown notification asks for: the
	// dispatcher schedules it, and a stream the API accepts again cancels it.
	s.commandDispatcher.shutdown.restart = shutdown
	s.commandProcessor = NewCommandProcessor(logger, errorHandler, s.commandDispatcher, run, queues)

	// Share the service's goroutine counter with every component that spawns
	// one, so StopContext's bounded wait covers them all. Same package, so no setters.
	s.streamManager.wg = &s.wg
	s.heartbeatManager.wg = &s.wg
	s.commandProcessor.wg = &s.wg
	s.commandProcessor.metrics = metrics
	s.commandDispatcher.metrics = metrics
	s.commandDispatcher.wg = &s.wg

	s.streamManager.controlHandler = s.commandProcessor.processReceived
	s.streamManager.streamWork = s.startStreamWork
	s.streamManager.commands = s.commandProcessor
	s.streamManager.streamAccepted = s.commandDispatcher.shutdown.noteStreamAccepted

	s.heartbeatManager.SetStreamManager(s.streamManager)

	// Ship scraped metrics on the telemetry lane: same serialized stream sender
	// underneath, but never competing with command results for queue space.
	if resources.ScraperManager != nil {
		resources.ScraperManager.SetResultSender(s.SendScrapedMetrics)
	}

	return s
}

// Start begins the command stream connection and all components.
// parentCtx is propagated into all internal goroutines; cancelling it
// (e.g. via the run-loop context on SIGTERM) stops the service cleanly.
//
// Start makes the stream's first open and returns once it did, so the API
// sees CommandStream before the report stream the agent starts next. It never
// fails for a remote reason: a first open that failed is the reconnector's to
// retry, like any reopen, and the service runs meanwhile. It fails only when
// the service already runs, is starting, or was stopped (before or during the
// open). The service is single-use: never started after StopContext (the agent stops
// it only at process shutdown).
func (s *Service) Start(parentCtx context.Context) error {
	newCtx, err := s.beginStart(parentCtx)
	if err != nil {
		return err
	}

	// Open the stream outside runningMu: it can take up to a minute (token,
	// dial, initial send), and IsRunning/IsHealthy must stay answerable.
	streamErr := s.streamManager.createStream(newCtx)

	s.runningMu.Lock()
	defer s.runningMu.Unlock()
	s.starting = false
	if newCtx.Err() != nil {
		// StopContext ran while the stream was opening.
		s.streamManager.CloseStream()
		return fmt.Errorf("command stream service stopped while starting")
	}

	s.running = true

	// Token refresh does not interrupt work. The server bounds authorization
	// lifetime and every reopen takes the current token from the connection's
	// interceptor (saas.Dial).

	if streamErr != nil {
		// The reconnector's first successful round starts the stream's work
		// and its reader (OnUp).
		s.streamManager.retryFirstOpen(newCtx, streamErr)
	} else {
		//nolint:contextcheck // the stream work and its reader run under the run context beginStart set from parentCtx
		s.startStreamWorkLocked()
		//nolint:contextcheck // same run context
		s.streamManager.StartReceiving()
	}

	s.logger.Info("Command stream service started successfully")
	return nil
}

// startStreamWork is startStreamWorkLocked for the reconnector's first
// successful round, when Start's first open failed (StreamManager.streamWork).
func (s *Service) startStreamWork() {
	s.runningMu.RLock()
	defer s.runningMu.RUnlock()
	s.startStreamWorkLocked()
}

// startStreamWorkLocked starts, once, the work that runs while the service
// has had a stream: the heartbeat, the sending lanes and the command
// processor. Until the first open, nothing drains the telemetry lane
// (kubelet-and-node-telemetry criterion 52). A stopped service starts
// nothing. runningMu must be held.
func (s *Service) startStreamWorkLocked() {
	if !s.running {
		return
	}
	s.streamWork.Do(func() {
		s.heartbeatManager.Start()
		s.streamManager.StartSending()
		s.commandProcessor.Start()
	})
}

// beginStart claims the starting state and sets a fresh run context under
// runningMu. Start opens the stream after releasing it.
func (s *Service) beginStart(parentCtx context.Context) (context.Context, error) {
	s.runningMu.Lock()
	defer s.runningMu.Unlock()

	if s.running {
		return nil, fmt.Errorf("command stream service already running")
	}
	if s.starting {
		return nil, fmt.Errorf("command stream service already starting")
	}
	if s.stopped {
		return nil, errServiceStopped
	}
	s.starting = true

	s.logger.Info("Starting command stream service")

	// Derive the service context from the caller's context so that a parent
	// cancellation (SIGTERM / run-loop shutdown) propagates here.
	newCtx, newCancel := context.WithCancel(parentCtx)
	if s.cancel != nil {
		s.cancel() // release the context of a failed earlier Start
	}
	s.cancel = newCancel
	s.run.set(newCtx)
	return newCtx, nil
}

// errServiceStopped refuses Start after Stop: the service is single-use.
var errServiceStopped = errors.New("command stream service stopped; it cannot be restarted")

// StopContext cancels admission and waits for the goroutines to drain within
// the caller's budget. Idempotent; the service cannot be started again
// afterwards. A later call after a timeout waits for that same drain instead
// of reporting false success.
func (s *Service) StopContext(ctx context.Context) error {
	s.runningMu.Lock()
	s.stopped = true
	if !s.running {
		if s.starting && s.cancel != nil {
			// Abort the stream Start is opening; Start then fails.
			s.cancel()
		}
		drained := s.drained
		s.runningMu.Unlock()
		if drained == nil {
			return nil
		}
		return waitCommandDrain(ctx, drained)
	}
	s.running = false
	drained := make(chan struct{})
	s.drained = drained
	if s.cancel != nil {
		s.cancel()
	}
	s.runningMu.Unlock()

	s.logger.Info("Stopping command stream service")
	s.heartbeatManager.Stop()
	s.streamManager.CloseStream()
	// Producers still own these channels, so cancellation rather than closure
	// stops them. The group rejects new work before acknowledging the drain.
	// Once every reader, processor and lane goroutine has returned, nothing
	// reads the queues again: what the reader queued after the processor
	// left, and the results no lane took, are counted as dropped at stop.
	//nolint:contextcheck // the drain outlives the caller's wait budget by design
	go func() {
		_ = s.wg.Wait(context.Background()) // unbounded: StopContext's caller bounds its own wait
		s.commandProcessor.dropQueued()
		s.dropQueuedResults()
		close(drained)
	}()
	if err := waitCommandDrain(ctx, drained); err != nil {
		return err
	}
	s.logger.Info("Command stream service stopped successfully")
	return nil
}

// dropQueuedResults logs and counts the command results still queued for the
// delivery lanes once they have stopped.
func (s *Service) dropQueuedResults() {
	for {
		select {
		case out := <-s.queues.results:
			if out.releaseBudget != nil {
				out.releaseBudget()
			}
			s.logger.Warn("Agent stopping; queued command result dropped before delivery", "command_id", out.result.GetCommandId())
			metrics.CountDrop(metrics.DropCommand, "stopping")
		default:
			return
		}
	}
}

func waitCommandDrain(ctx context.Context, drained <-chan struct{}) error {
	if err := background.WaitDone(ctx, drained); err != nil {
		return fmt.Errorf("drain command stream: %w", err)
	}
	return nil
}

// goTracked runs fn in a goroutine counted by tg. A nil tg just runs it
// untracked — components built directly (unit tests) have no service to wait
// on them. Once the service is stopping, fn is NOT started: its context is
// already cancelled, so it would exit immediately anyway.
func goTracked(tg *background.Group, fn func()) bool {
	if tg == nil {
		go fn()
		return true
	}
	return tg.Go(fn)
}

// EndStream ends the command stream for the agent's ordered shutdown, before
// Stop, with a half-close the API answers: the API gives the identity lease up
// only on that end (streamutil.Manager.End). The stream is not reopened.
func (s *Service) EndStream(ctx context.Context) {
	s.streamManager.EndStream(ctx)
}

// IsRunning returns whether the service is currently running
func (s *Service) IsRunning() bool {
	s.runningMu.RLock()
	defer s.runningMu.RUnlock()
	return s.running
}

// IsHealthy reports whether the command stream is actually usable right now, not
// merely "started". Unlike IsRunning (which stays true across an internal
// reconnect), this reflects live stream health so the connection monitor can
// detect a stream that is started but not actually connected. A stream
// reopening after a planned renewal is healthy for the reconnector's grace
// (agent-connection criterion 91).
func (s *Service) IsHealthy() bool {
	if !s.IsRunning() {
		return false
	}
	return s.streamManager.IsStreamHealthy() || s.streamManager.Renewing()
}

// LastDownErr returns the error that most recently took the command stream
// down, preserved across reconnect attempts. The connection monitor reads it
// to keep remote failures out of its restart decision: an ALREADY_EXISTS
// rejection (another live instance owns this agent identity) is not something
// a pod restart can fix.
func (s *Service) LastDownErr() error {
	return s.streamManager.reconnector.LastDownErr()
}

// DownSince returns when the command stream went down and has not been
// stably up since (its reconnector's rule: up for 30 s after a reopen), zero
// otherwise. The connection monitor counts the stream up only when it is
// healthy and this is zero.
func (s *Service) DownSince() time.Time {
	return s.streamManager.reconnector.DownSince()
}

// SetVersionInfo sets the agent version, Kubernetes version and Ceph client
// library release to report to the API.
func (s *Service) SetVersionInfo(agentVersion, k8sVersion, cephLibRelease string) {
	s.logger.Debug("Setting version info on command stream service",
		"agent_version", agentVersion, "k8s_version", k8sVersion, "ceph_lib_release", cephLibRelease)
	s.streamManager.SetVersionInfo(agentVersion, k8sVersion, cephLibRelease)
}

// errHooksAfterStart refuses hooks once Start began: its goroutines read them
// without a lock.
var errHooksAfterStart = errors.New("command stream hooks must be set before Start")

// SetHooks installs the hooks. Call it once, before Start: it refuses once a
// Start began, since the goroutines Start launches read the hooks without a
// lock.
func (s *Service) SetHooks(hooks Hooks) error {
	s.runningMu.Lock()
	defer s.runningMu.Unlock()
	if s.running || s.starting || s.stopped {
		return errHooksAfterStart
	}
	s.commandDispatcher.hooks = hooks
	s.streamManager.restored = hooks.Restored
	return nil
}

// SendTelemetry enqueues fire-and-forget telemetry (node-fs) on the telemetry
// lane. Never blocks: on a full channel it evicts the oldest entry and
// enqueues the new one — freshest-data-wins is the right policy for a
// datapoint that stands alone, and its producer must never stall on a
// congested stream. A scrape flush uses SendScrapedMetrics instead.
func (s *Service) SendTelemetry(result *v1.CommandResult) error {
	s.offerToExport(result)
	ch := s.queues.telemetry
	for {
		select {
		case ch <- result:
			return nil
		default:
		}
		// Full: evict one (or lose the race to the drainer, which also frees a
		// slot) and retry.
		select {
		case dropped := <-ch:
			metrics.LogDrop(s.logger, metrics.DropTelemetry, "queue_full", "Telemetry channel full, dropped oldest entry", "dropped_command_id", dropped.GetCommandId())
		default:
		}
	}
}

// offerToExport hands the series of a metrics message to the exporter before
// the message is queued for Cefiro. The offer never blocks and never fails,
// and it does not depend on whether the lane has room
// (docs/specs/telemetry-export.md, criterion 22).
func (s *Service) offerToExport(result *v1.CommandResult) {
	if s.offerMetrics == nil {
		return
	}
	if scraped := result.GetScrapedMetrics(); scraped != nil {
		s.offerMetrics(scraped.GetTimeseries())
	}
}

// SendScrapedMetrics enqueues one message of a scrape flush on the telemetry
// lane. It never evicts: a flush splits a scrape into up to about 400
// messages, more than the lane holds, and evicting the oldest entry would
// drop the flush's own earlier chunks. On a full lane it waits for a free
// slot up to the scraper's flush interval, or until the service stops, and
// then returns an error wrapping scraper.ErrNoRoom, which ends the flush
// (kubelet-and-node-telemetry.md criterion 50).
func (s *Service) SendScrapedMetrics(result *v1.CommandResult) error {
	s.offerToExport(result)
	// Before Start the run context is context.Background(), which never ends.
	switch err := chanutil.SendWithin(s.run.get(), s.queues.telemetry, result, scraper.FlushInterval); {
	case err == nil:
		return nil
	case errors.Is(err, chanutil.ErrTimeout):
		return fmt.Errorf("telemetry queue full for %s: %w", scraper.FlushInterval, scraper.ErrNoRoom)
	default:
		return fmt.Errorf("command stream stopping: %w", scraper.ErrNoRoom)
	}
}
