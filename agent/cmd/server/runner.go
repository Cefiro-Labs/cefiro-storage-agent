package main

import (
	"context"
	stderrors "errors"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/errors"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/handlers"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/retry"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/services/commandstream"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/services/reporting"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/utils/lifecycle"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/resourcepolicy"

	"google.golang.org/grpc"
	"google.golang.org/grpc/connectivity"
	"k8s.io/apimachinery/pkg/labels"
)

// Run starts the component groups, dials the API once and runs the connected
// session until the run ends: ctx ending (a signal), an exit the agent
// requests, or Shutdown. It then returns context.Canceled; it returns earlier
// with the error of a start that failed or of a dial that cannot succeed.
// Run never shuts down: runMain runs the one ordered shutdown after it
// returned, whatever it returned.
func (a *Agent) Run(ctx context.Context) (err error) {
	// A signal ends the run like an exit request: both API streams first.
	defer context.AfterFunc(ctx, a.endRun)()
	if ctx.Err() != nil {
		a.endRun() // at once: AfterFunc runs it in the background
	}
	ctx = a.serviceContext() //nolint:contextcheck // the run's service context is the agent's own lifetime, rooted in context.Background() by design (service_context.go)
	// recover() only returns the panic value when called by the deferred function
	// ITSELF, so the previous `defer func(){ a.errorHandler.RecoverPanic(...) }()`
	// was inert and a panic here killed the process unrecorded.
	//
	// Recovering it is not enough either: Run's result drives runMain, so
	// swallowing a panic and returning the zero value would report a clean
	// "Agent shut down gracefully" and exit 0 for what is a crash. Record it AND
	// surface it as an error, so runMain exits non-zero after the ordered
	// shutdown.
	defer func() {
		if r := recover(); r != nil {
			a.errorHandler.HandlePanic(ctx, r, "agent", "run")
			err = fmt.Errorf("panic in agent run loop: %v", r)
		}
	}()
	if err := ctx.Err(); err != nil {
		// The run ended before it began: a signal, an exit request or Shutdown.
		return err
	}

	// Start the orchestrated components: the Ceph stack, the diagnostics that
	// read it, then the telemetry producers. A failed start stops nothing
	// itself: the ordered shutdown stops what started.
	for _, group := range []*lifecycle.Orchestrator{a.cephStack, a.orchestrator, a.telemetryProducers} {
		if err := group.StartAll(ctx); err != nil {
			return fmt.Errorf("failed to start components: %w", err)
		}
	}

	if err := a.connectAPI(ctx); err != nil {
		return err
	}
	if ctx.Err() == nil {
		a.runConnectedSession(ctx)
	}
	// The agent dials once. From then on gRPC reconnects the transport and
	// each stream reconnects itself, so the session lasts until the run ends:
	// a signal, a requested restart or failure exit, or Shutdown (which
	// cancels the service context first).
	<-ctx.Done()
	if req := a.requestedExit(); req != nil {
		a.logger.Info("Run ended by the agent's exit request; starting the ordered shutdown", "requested_exit_reason", string(req.reason))
	} else {
		a.logger.Info("Run ended by a signal or Shutdown; starting the ordered shutdown")
	}
	return ctx.Err()
}

// connectAPI connects the API connection NewAgent built, until it is Ready
// or ctx ends (both nil), or the failure is permanent (an error wrapping
// errAPIDialPermanent). retry.Do runs the loop on the startup retry's policy
// (reconnectPolicy), so a redial wait is bounded by max_reconnect_delay; each
// attempt waits at most connection_timeout, and each failure is logged and
// recorded once.
func (a *Agent) connectAPI(ctx context.Context) error {
	grpcAddr, tlsEnabled := a.config.API.GRPCAddress(), a.config.API.GRPCUseTLS()
	policy := reconnectPolicy(a.config)
	policy.Retryable = errors.IsTransient
	policy.OnRetry = func(attempt int, err error, wait time.Duration) {
		// HandleError logs it; the context rides in the message.
		a.errorHandler.HandleError(ctx, fmt.Errorf("connect to API platform at %s (attempt %d, recoverable true, retry in %s): %w",
			grpcAddr, attempt, wait, err), errors.SeverityHigh, errors.ErrorTypeNetwork, "agent", "api_connect")
	}
	attempts := 0
	err := retry.Do(ctx, policy, func(ctx context.Context) error {
		attempts++
		a.logger.Info("Attempting to connect to API platform",
			"address", grpcAddr,
			"attempt", attempts,
			"tls_enabled", tlsEnabled,
			"retry_config", map[string]interface{}{
				"initial_delay":      a.config.ReconnectDelay.String(),
				"max_delay":          a.config.MaxReconnectDelay.String(),
				"backoff_multiplier": a.config.RetryBackoffMultiplier,
			})
		connCtx, cancel := context.WithTimeout(ctx, a.config.ConnectionTimeout)
		defer cancel()
		return a.deps().runAPIConnect(a, connCtx)
	})
	if err == nil || ctx.Err() != nil {
		return nil
	}
	// retry.Do returns a failure Retryable refused as is: redialling cannot
	// repair it. Run returns the error; runMain runs the ordered shutdown.
	a.errorHandler.HandleError(ctx, fmt.Errorf("connect to API platform at %s (attempt %d, recoverable false): %w",
		grpcAddr, attempts, err), errors.SeverityCritical, errors.ErrorTypeNetwork, "agent", "api_connect")
	a.logger.Error("Non-recoverable error encountered - shutting down gracefully", "error", err, "shutdown_reason", "non_recoverable_network_error")
	return fmt.Errorf("%w: %w", errAPIDialPermanent, err)
}

// runConnectedSession starts the connected services, which NewAgent built on
// the connection that is now Ready; the transport is supervised until ctx
// ends or a permanent TLS failure requests the failure exit (which cancels
// ctx). The Ceph stack already runs (Run started it before the dial).
//
// The transport supervision starts first, then both streams (startStreams),
// pod-log shipping, and the connection monitor last, once both streams have
// started. A stream's start returns once its first open did: neither waits
// for the other's stream to run nor for the report stream's initial full
// scan, which runs in the background.
func (a *Agent) runConnectedSession(ctx context.Context) {
	a.logger.Info("Connected to API platform successfully; starting event reporting")
	a.superviseTransport() //nolint:contextcheck // the run's service context is the agent's own lifetime, rooted in context.Background() by design (service_context.go)
	a.startStreams()       //nolint:contextcheck // the run's service context is the agent's own lifetime, rooted in context.Background() by design (service_context.go)
	a.startLogTail()       //nolint:contextcheck // the run's service context is the agent's own lifetime, rooted in context.Background() by design (service_context.go)
	a.startConnectionMonitor(ctx)
}

// superviseTransport runs waitForConnectionLoss in the background until the
// service context ends; Shutdown cancels that context and waits for it. Only
// the shutdown closes the connection, after the starts it admitted ended, so
// an admitted start finds it open.
func (a *Agent) superviseTransport() {
	ctx, finish, admitted := a.beginServiceStart()
	if !admitted {
		return
	}
	conn := a.apiClient.Conn()
	go func() {
		defer finish()
		defer a.errorHandler.RecoverPanic(ctx, "agent", "transport_supervision")
		a.deps().waitForConnectionLossFn(a, ctx, conn)
	}()
}

// onConnectionMonitorReboot is the connection monitor's reboot callback: an
// ordered restart, exit 3. It only records the request and cancels the run
// loop, so it never blocks the monitor goroutine Shutdown waits for.
func (a *Agent) onConnectionMonitorReboot(reason string) {
	a.logger.Warn("Connection monitor triggered ordered restart", "reason", reason)
	a.requestOrderedRestart(exitConnectionMonitorReboot, reason)
}

// onAPIShutdownNotification handles the API's ShutdownNotification: an
// ordered restart, exit 3.
func (a *Agent) onAPIShutdownNotification(reason string) {
	a.requestOrderedRestart(exitAPIShutdownNotification, reason)
}

// onHandlerFenceLeaked is the command stream's own restart: abandoned
// Kubernetes handlers hold the management-policy fence and only a restart
// ends them (agent-mutation-lifecycle criterion 29). An ordered restart, exit
// 3, with its own reason: the API did not ask for it.
func (a *Agent) onHandlerFenceLeaked(reason string) {
	a.requestOrderedRestart(exitHandlerFenceLeaked, reason)
}

func (a *Agent) startConnectionMonitor(ctx context.Context) {
	if !a.config.ConnectionMonitor.Enabled {
		a.logger.Info("Connection monitor is disabled in configuration")
		return
	}
	if err := a.deps().connectionMonitorStartFn(a, ctx); err != nil {
		a.logger.Error("Failed to start connection monitor", "error", err)
		return
	}
	a.logger.Info("Connection monitor started successfully")
}

// waitForConnectionLoss supervises the persistent gRPC connection until the
// context is cancelled.
//
// gRPC auto-reconnects a ClientConn through TransientFailure, and both streams
// self-reconnect over it, so transient drops need no intervention. A
// prolonged remote outage is not a reason to discard discovery, reporting
// workers or the persistent transport. Only the agent's own Shutdown closes
// the connection, after cancelling the context.
//
// The exception is a transport that keeps failing on its certificate or TLS
// handshake for longer than the grace period (a rotated CA or client
// certificate, a server that now refuses ours): gRPC retries it forever and
// the agent reads its certificates only at start, so the agent requests the
// failure exit (exit 1) and the restarted pod re-reads the mounted files. The
// classification is the dial's (grpcutil.NotReadyError.Permanent).
func (a *Agent) waitForConnectionLoss(ctx context.Context, conn *grpc.ClientConn) {
	grace := a.config.ConnectionGracePeriod

	ticker := time.NewTicker(a.deps().connectionLossPollInterval)
	defer ticker.Stop()

	var failingSince, lastNotice time.Time
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			state := a.deps().connectionLossGetState(conn)
			switch state {
			case connectivity.Ready:
				if !failingSince.IsZero() {
					a.logger.Info("API connection recovered via gRPC auto-reconnect (no redial needed)",
						"was_failing_for", time.Since(failingSince).String())
					failingSince, lastNotice = time.Time{}, time.Time{}
				}
			// Idle is not proof of recovery. Nudge it while keeping stream
			// supervisors and local discovery alive through remote outages.
			case connectivity.Connecting, connectivity.TransientFailure, connectivity.Idle:
				if failingSince.IsZero() {
					failingSince = time.Now()
					lastNotice = failingSince
					a.logger.Warn("API connection lost; relying on gRPC auto-reconnect and stream self-reconnect",
						"grace_period", grace.String())
				} else if time.Since(lastNotice) >= grace {
					a.logger.Warn("API transport still recovering; keeping local services running", "outage_duration", time.Since(failingSince))
					lastNotice = time.Now()
				}
				if a.permanentTransportFailure(ctx, conn, state, time.Since(failingSince), grace) {
					return
				}
				// Nudge gRPC to (re)connect in case it is sitting idle.
				a.deps().connectionLossNudgeConnect(conn)
			}
		}
	}
}

// permanentTransportFailure requests the failure exit when the transport has
// been failing for longer than grace and its last connection error is a
// certificate or TLS failure redialling cannot repair.
func (a *Agent) permanentTransportFailure(ctx context.Context, conn *grpc.ClientConn, state connectivity.State, failingFor, grace time.Duration) bool {
	if state != connectivity.TransientFailure || failingFor < grace {
		return false
	}
	lastErr, permanent := a.deps().connectionLossLastError(ctx, conn)
	if !permanent {
		return false
	}
	a.logger.Error("API transport keeps failing on its certificate or TLS handshake; exiting so the pod restarts and re-reads its certificates",
		"last_connection_error", lastErr, "outage_duration", failingFor.String(), "grace_period", grace.String())
	a.requestFailureExit(exitAPITLSFailure, lastErr) //nolint:contextcheck // the run's service context is the agent's own lifetime, rooted in context.Background() by design (service_context.go)
	return true
}

// wireCommandStreamCallbacks installs the static, lifetime-stable hooks on the
// command stream service (patch notifier, full-scan trigger, log scope and
// fence-leak restart), once, before its Start. NewAgent runs it once both
// stream services exist, before anything starts. Grouping them in one named
// place keeps the wiring discoverable and makes it hard to silently drop one.
// The connection monitor needs none: its health check reads both services
// (SetServices).
func (a *Agent) wireCommandStreamCallbacks() {
	reportingService := a.eventReportingService
	err := a.commandStreamService.SetHooks(commandstream.Hooks{
		// Fast-path successful resource updates into the reporting stream.
		PatchNotifier: reportingService.NotifyResourcePatched,
		// After an ApplyYaml (operator/driver install), scan immediately instead of
		// waiting for a label-selector watcher to match the new objects.
		FullScanTrigger: reportingService.TriggerFullScan,
		// On-demand pod log reads are bounded to the on-demand log scope, and
		// the reads the namespace decides to the read scope.
		LogScope:       a.onDemandLogScope,
		ReadNamespaces: a.onDemandReadNamespaces,
		// The API shutdown notification is wired at construction (NewAgent passes
		// onAPIShutdownNotification to commandstream.NewService). The restart the
		// command stream asks for on its own goes the same way, under its own exit
		// reason.
		Restart: a.onHandlerFenceLeaked,
		// The API is back: the report stream does not wait out its backoff.
		Restored: reportingService.WakeReconnect,
	})
	if err != nil {
		a.logger.Error("Command stream hooks not installed", "error", err)
	}
}

// startStreams starts the command stream, then the report stream. Each start
// returns once its first open did, so when the command stream's reached the
// API, the API sees it first (agent-connection criterion 54); a first open
// that failed is its stream's reconnector's to retry, like any reopen
// (criterion 53). Neither start fails for a remote reason.
func (a *Agent) startStreams() {
	ctx, finish, admitted := a.beginServiceStart()
	if !admitted {
		return
	}
	defer finish()
	if err := a.commandStreamService.Start(ctx); err != nil {
		// Only a stop that raced the start: the ordered shutdown runs.
		a.logger.Error("Failed to start command stream service", "error", err)
	} else {
		a.logger.Info("Command stream service started")
	}
	if err := a.eventReportingService.Start(); err != nil {
		a.logger.Error("Failed to start event-driven reporting service", "error", err)
		if stderrors.Is(err, reporting.ErrStartPanic) {
			a.onReportingFatal(err)
		}
		return
	}
	a.logger.Info("Event-driven reporting service started")
}

// onReportingFatal requests the run_failed exit when the reporting service
// can no longer report: its start or its discoverer's start panicked, or the
// discoverer failed to start. The discoverer is single-use, so nothing in
// this process can recover it; a fresh one, which Kubernetes starts, can.
func (a *Agent) onReportingFatal(err error) {
	if stderrors.Is(err, reporting.ErrStartPanic) {
		a.logger.Error("Reporting service start panicked; no retry can recover it, exiting so the pod restarts", "error", err)
	} else {
		a.logger.Error("Reporting discovery failed to start; exiting so the pod restarts", "error", err)
	}
	a.requestFailureExit(exitRunFailed, err.Error())
}

// startLogTail starts the pod-log shipping poller NewAgent built (none with
// logs.enabled off), once per process. It is deliberately NOT part of the
// connection monitor's health surface: log shipping is best-effort and
// self-heals (gRPC reconnects its transport, failed ticks retry from the
// kubelet), so it must never gate agent connectivity or trigger reboots.
// The logtail phase stops it before the connections phase closes the API
// connection it ships over.
func (a *Agent) startLogTail() {
	svc := a.logtailService
	if svc == nil {
		return
	}
	ctx, finish, admitted := a.beginServiceStart()
	if !admitted {
		return
	}
	defer finish()
	if err := a.logtailRun.Start(ctx, func(ctx context.Context) error {
		svc.Run(ctx)
		return nil
	}); err != nil {
		a.logger.Warn("logtail not started", "error", err)
	}
}

// scanLogScope is what the last full scan contributes to the pod log scopes
// and the read scope: its tracked (Rook/CSI) namespaces, those only an
// operator makes tracked, with the selectors of its operators' Deployments,
// and the Ceph-backed claims it confirmed, by namespace. All empty before its
// first scan.
type scanLogScope struct {
	rook         []string
	claims       map[string][]string
	operatorOnly map[string][]labels.Selector
}

// logScopes builds the two pod log scopes (docs/specs/agent-log-access.md)
// from the namespaces of live RADOS connections (conn) and the last full
// scan's (scan). ship, the namespaces logtail ships, is conn and the tracked
// namespaces: the conn-manager set alone missed operator-only namespaces
// (after an uninstall/reinstall of the Rook operator, with no CephCluster yet,
// its conns entry is pruned, so the fresh operator's logs were never shipped).
// A Kubernetes system namespace is never shipped. onDemand, the scope of
// get_logs_request, reads the Ceph stack pods of conn and of the tracked
// namespaces that hold Ceph, the pods that mount a confirmed Ceph-backed claim
// (never shipped), and in an operator-only namespace
// (docs/specs/agent-data-scope.md) the operator's pods; the handler refuses
// the system namespaces whatever this returns. The namespace lists are
// sorted, without duplicates.
func logScopes(conn []string, scan scanLogScope) (ship []string, onDemand handlers.LogScope) {
	ship = slices.Concat(conn, scan.rook)
	slices.Sort(ship)
	ship = slices.DeleteFunc(slices.Compact(ship), resourcepolicy.CommandScope{}.ReservedNamespace)
	if len(ship) == 0 {
		// Preserve whether a full scan has published the empty scope.
		ship = slices.Clone(scan.rook[:0])
	}
	ceph := slices.Clone(conn)
	for _, ns := range scan.rook {
		if _, operatorOnly := scan.operatorOnly[ns]; !operatorOnly {
			ceph = append(ceph, ns)
		}
	}
	slices.Sort(ceph)
	onDemand = handlers.LogScope{Ceph: slices.Compact(ceph), Claims: scan.claims}
	for ns, selectors := range scan.operatorOnly {
		if slices.Contains(scan.rook, ns) && !slices.Contains(onDemand.Ceph, ns) {
			if onDemand.OperatorOnly == nil {
				onDemand.OperatorOnly = map[string][]labels.Selector{}
			}
			onDemand.OperatorOnly[ns] = selectors
		}
	}
	return ship, onDemand
}

// readNamespaces is the read scope of the on-demand reads the namespace
// decides (handlers.ReadScope; docs/specs/agent-data-scope.md): the
// connections' namespaces, the tracked ones and those holding a confirmed
// Ceph-backed claim, sorted and without duplicates. The dispatcher refuses the
// reserved namespaces whatever this returns.
func readNamespaces(conn []string, scan scanLogScope) []string {
	out := slices.Concat(conn, scan.rook, slices.Collect(maps.Keys(scan.claims)))
	slices.Sort(out)
	return slices.Compact(out)
}

// logScopeInputs reads what logScopes is built from, at each call: the last
// full scan's namespaces change as discovery runs.
func (a *Agent) logScopeInputs() (conn []string, scan scanLogScope) {
	return a.cephConnMgr.Namespaces(), a.deps().logScanNamespaces(a)
}

// scanLogNamespaces returns what the last full scan contributes to the log
// and read scopes; nothing before its first scan. It reads the published
// scope once, so the tracked namespaces and the operator-only ones come from
// the same scan: read apart, a scan publishing in between could make a
// namespace tracked by the new scope and not operator-only by the old one,
// and open its every Ceph-labelled pod to on-demand log reads.
func (a *Agent) scanLogNamespaces() scanLogScope {
	scope := a.eventReportingService.TrackedScope()
	return scanLogScope{rook: scope.Rook, claims: scope.Claims, operatorOnly: scope.OperatorOnly}
}

// logtailNamespaces returns the namespaces whose pod logs the agent ships.
func (a *Agent) logtailNamespaces() []string {
	ship, _ := logScopes(a.logScopeInputs())
	return ship
}

// onDemandLogScope is the scope of on-demand log reads.
func (a *Agent) onDemandLogScope() handlers.LogScope {
	_, onDemand := logScopes(a.logScopeInputs())
	return onDemand
}

// onDemandReadNamespaces is the read scope of the namespace-scoped
// on-demand reads.
func (a *Agent) onDemandReadNamespaces() []string {
	return readNamespaces(a.logScopeInputs())
}
