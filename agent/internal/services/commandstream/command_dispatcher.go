package commandstream

import (
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/agentwire"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/cephadmin"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/cephx"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/commandpolicy"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/failover"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/mirroring"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/nodemaint"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/resourcepolicy"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/telemetry"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/workloadperf"
	"context"
	"errors"
	"fmt"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
	"log/slog"
	"slices"
	"sync/atomic"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/handlers"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kube"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metrics"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/scraper"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/utils/background"
	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/telemetryexport"
)

// CommandDispatcher routes each command to its handler, bounded by its
// deadline and past the management-policy gate. It keeps the routes and their
// dependencies; the gate, the shutdown restart and the processor's ledger are
// their own types.
type CommandDispatcher struct {
	metrics *metrics.Collector
	// policy is the management-policy gate every command passes before its
	// handler runs (NewCommandDispatcher turns it on).
	policy *policyGate
	// shutdown restarts the agent after an API shutdown notification.
	shutdown *shutdownRestart
	// abandoned counts handlers Dispatch stopped waiting for.
	abandoned        atomic.Int64
	logger           *slog.Logger
	resourceManager  kube.CommandResourceManager
	scraperManager   scraper.ManagerInterface
	cephAdmin        handlers.CephAdminExecutor
	mountMaintenance handlers.MountMaintenanceExecutor
	nodeMaintenance  handlers.NodeMaintenanceExecutor
	// telemetryExport is the exporter telemetry_export_request applies its
	// document to; nil answers the command as unavailable.
	telemetryExport handlers.TelemetryExporter
	// mirrorPeering is nil unless mirroring.peering.enabled configured it.
	mirrorPeering handlers.MirrorPeeringExecutor
	// mirrorFailover is nil unless mirroring.failover.enabled configured it.
	mirrorFailover handlers.MirrorFailoverExecutor
	// rgwAdmin runs the rgw_ operations; rgwAdminEnabled is the configuration's
	// AGENT_RGW_ADMIN_OPS_ENABLED. Both decide the capability.
	rgwAdmin        handlers.RGWAdminExecutor
	rgwAdminEnabled bool
	operatorInstall OperatorInstallProbe
	// collectNudger, when set, re-collects a Ceph namespace after a
	// successful Rook CR patch (dispatchUpdateResource).
	collectNudger CollectNudger
	// writeScope bounds every Kubernetes write payload, whatever the API sent
	// (resourcepolicy.ValidateCommandScope). Its AgentNamespace is the agent's
	// own release namespace.
	writeScope resourcepolicy.CommandScope
	// run is the service run context handlers execute under, so a shutdown
	// actually cancels in-flight handlers (a deadline-less Background ctx let a
	// hung K8s call wedge a processor slot forever).
	run *runContext
	// hooks are fixed before Start (Service.SetHooks); the dispatcher uses
	// PatchNotifier, FullScanTrigger, LogScope (unset refuses every
	// get_logs_request, handlers.HandleGetLogs), ReadNamespaces (unset refuses
	// every namespace-scoped read, handlers.ReadScope) and Restart.
	hooks Hooks
	// logReads counts the get_logs_request reads running (DispatchGetLogs).
	logReads atomic.Int32
	// wg counts in-flight handler goroutines so Service.StopContext can give a running
	// command (e.g. a ceph_admin call on a RADOS connection the orchestrator is
	// about to close) a bounded chance to finish. nil outside a Service.
	wg *background.Group
}

// OperatorInstallProbe reports whether the agent's Kubernetes RBAC definitely
// lacks the operator-install permissions. Unknown must return false.
type OperatorInstallProbe interface {
	OperatorInstallRBACMissing(ctx context.Context) bool
}

// NewCommandDispatcher creates a new command dispatcher. cephAdmin may be nil
// when the agent has no Ceph connectivity; ceph admin commands then return an
// explanatory error rather than panicking. The management-policy gate is on:
// a Kubernetes write without an effective imperative policy, an unclassified
// command and a stale revision are refused before any handler.
func NewCommandDispatcher(
	logger *slog.Logger,
	resourceManager kube.CommandResourceManager,
	scraperManager scraper.ManagerInterface,
	cephAdmin handlers.CephAdminExecutor,
	run *runContext,
) *CommandDispatcher {
	cd := &CommandDispatcher{
		logger:          logger.With("component", "command_dispatcher"),
		resourceManager: resourceManager,
		scraperManager:  scraperManager,
		cephAdmin:       cephAdmin,
		run:             run,
	}
	cd.policy = newPolicyGate(cd.logger, cd.requestRestart)
	cd.shutdown = &shutdownRestart{logger: cd.logger, run: run}
	return cd
}

// requestRestart asks, through the Restart hook, for the restart the
// dispatcher needs on its own: abandoned handlers leaked the policy fence.
func (cd *CommandDispatcher) requestRestart(reason string) {
	if restart := cd.hooks.Restart; restart != nil {
		restart(reason)
	}
}

// commandExecTimeout bounds a single command's handler execution. Deliberately
// larger than kubernetesWriteTimeout (2m) so a Kubernetes write's own deadline
// fires first and produces its own, more specific error result; this is the
// last-resort bound for handlers that ignore ctx (e.g. blocking RADOS calls).
// It must exceed the API's longest wait (agentwire.MaxCommandWait): the API
// gives up first and records an unknown outcome, instead of receiving an
// abandonment error for a write that may still land.
const commandExecTimeout = agentwire.AgentHandlerTimeout

// kubernetesWriteTimeout bounds a Kubernetes write handler (apply, create,
// patch, delete, restart) from its dispatch, the policy-fence wait included,
// so the API gets the write's own answer before its wait ends
// (docs/specs/agent-mutation-lifecycle.md criterion 49).
const kubernetesWriteTimeout = agentwire.AgentKubernetesWriteTimeout

// Dispatch routes a command to the appropriate handler, bounded by
// commandExecTimeout. The command processor runs commands with bounded
// concurrency, so hung handlers (a wedged K8s or RADOS call) would otherwise
// pile up until every slot is blocked. On timeout the handler is
// abandoned (its goroutine exits when the call notices the cancelled ctx, or
// leaks if it never does) and an explicit error result is returned so the API
// gets a definitive outcome instead of silence.
func (cd *CommandDispatcher) Dispatch(cmd *v1.Command) *v1.CommandResult {
	return cd.dispatchReceived(receivedCommand{cmd: cmd})
}

// resultDeadlineKey carries a dispatched command's monotonic local result
// deadline (receivedCommand.deadline) to the start gate after the policy
// fence.
type resultDeadlineKey struct{}

// dispatchReceived is Dispatch for a received command: the start gate after
// the policy fence also reads its monotonic local result deadline.
func (cd *CommandDispatcher) dispatchReceived(received receivedCommand) (result *v1.CommandResult) {
	cmd := received.cmd
	if cmd == nil {
		return handlers.ErrorResult("", "command is required")
	}
	parent := telemetry.CommandContext(cd.run.get(), cmd.GetTraceparent())
	parent, span := otel.Tracer("cefiro.storage.agent.commands").Start(parent, "agent.execute", trace.WithSpanKind(trace.SpanKindServer))
	span.SetAttributes(attribute.String("agent.command.type", commandpolicy.PayloadType(cmd)))
	defer func() {
		if commandResultFailed(result) {
			span.SetStatus(codes.Error, "agent command failed")
		}
		span.End()
	}()
	cd.logger.Debug("Dispatching command", "command_id", cmd.Id, "type", commandpolicy.PayloadType(cmd))

	ctx, cancel := context.WithTimeout(parent, commandExecTimeout)
	defer cancel()
	state := &handlerState{}
	ctx = context.WithValue(ctx, handlerStateKey{}, state)
	ctx = context.WithValue(ctx, resultDeadlineKey{}, received.deadline)

	done := make(chan *v1.CommandResult, 1)
	if !goTracked(cd.wg, func() {
		// The handler runs off the processor goroutine, so its panics must be
		// recovered here — the processor's per-command recover can't see them.
		defer func() {
			if r := recover(); r != nil {
				metrics.CountPanic("command_dispatcher", "handler")
				cd.logger.Error("Panic in command handler", "command_id", cmd.Id, "panic", r)
				done <- handlers.ErrorResult(cmd.Id, fmt.Sprintf("panic in command handler: %v", r))
			}
		}()
		done <- cd.dispatch(ctx, cmd)
	}) {
		return handlers.ErrorResult(cmd.Id, "agent stopping: command handler was not admitted")
	}

	select {
	case result := <-done:
		return result
	case <-ctx.Done():
		// The handler may still be running either way, so it keeps its fence
		// hold and the result never claims the mutation did not start.
		abandonedAt := time.Now()
		state.abandonedAt.Store(&abandonedAt)
		if !errors.Is(ctx.Err(), context.DeadlineExceeded) {
			// The service is stopping (or restarting): this is not a handler
			// that outlived its bound, so it is not counted as abandoned.
			cd.logger.Warn("Agent stopping while a command handler was running; outcome unknown",
				"command_id", cmd.Id, "type", commandpolicy.PayloadType(cmd), "cause", ctx.Err())
			return handlers.ErrorResult(cmd.Id, stoppingResultMessage)
		}
		abandoned := cd.abandoned.Add(1)
		if cd.metrics != nil {
			cd.metrics.RecordCommandHandlerAbandoned(context.Background(), commandpolicy.PayloadType(cmd))
		}
		cd.logger.Error("Command abandoned: handler did not finish before deadline",
			"command_id", cmd.Id, "type", commandpolicy.PayloadType(cmd),
			"timeout", commandExecTimeout.String(), "cause", ctx.Err(), "abandoned_total", abandoned)
		return handlers.ErrorResult(cmd.Id, fmt.Sprintf("%s%s: %v", abandonedResultPrefix, commandExecTimeout, ctx.Err()))
	}
}

// stoppingResultMessage answers a command whose handler was still running when
// the agent stopped. The handler may have written, so the outcome is unknown.
const stoppingResultMessage = "agent stopping before the command handler finished; outcome unknown, verify resource state before retrying"

// abandonedResultPrefix starts the error of a handler abandoned at its bound.
const abandonedResultPrefix = "command abandoned by agent after "

// maintenanceContext bounds a maintenance action by the time its caller still
// waits, deadline (zero when the API sent none), less the time its journal write
// has of its own. The request that starts, finishes or cancels an operation
// reads its status first, which may leave the action less than its own limit
// (docs/specs/node-maintenance.md, criterion 46). A status shares its answer with
// other callers, so one caller's deadline does not end it.
func maintenanceContext(ctx context.Context, deadline time.Time, action string) (context.Context, context.CancelFunc) {
	if deadline.IsZero() || action == nodemaint.ActionStatus {
		return context.WithCancel(ctx)
	}
	return context.WithDeadline(ctx, deadline.Add(-agentwire.AgentMaintenanceCheckpointTimeout))
}

// dispatch routes the command to its handler under the bounded ctx.
func (cd *CommandDispatcher) dispatch(ctx context.Context, cmd *v1.Command) *v1.CommandResult {
	if legacy := resourcepolicy.LegacyPayloadType(cmd); legacy != "" {
		cd.countLegacyWrite(ctx, legacy)
	}
	if _, write := resourcepolicy.KubernetesWrite(cmd); write || cmd.GetRestartResourceRequest() != nil {
		// The budget runs from here, so the policy-fence wait counts.
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, kubernetesWriteTimeout)
		defer cancel()
	}
	release, err := cd.policy.begin(ctx, cmd, handlerStateFrom(ctx))
	if err != nil {
		var refusal policyRefusal
		if errors.As(err, &refusal) {
			// Refused by policy before any handler ran: nothing was written.
			return handlers.MutationRejected(cmd.Id, err.Error())
		}
		return handlers.ErrorResult(cmd.Id, err.Error())
	}
	defer release()
	// The fence may have waited up to policyFenceTimeout. If the API stopped
	// waiting meanwhile it has recorded the command as unknown, so the write
	// must not start now (same answer as before the ledger, criterion 30). A
	// read never waits at the fence, but one dispatched late is refused too.
	received := receivedCommand{cmd: cmd}
	received.deadline, _ = ctx.Value(resultDeadlineKey{}).(time.Time)
	if resultDeadlinePassed(received, time.Now()) {
		return handlers.ErrorResult(cmd.Id, resultDeadlinePassedMessage)
	}
	// The single choke point of the agent write scope: every Kubernetes write
	// payload, legacy or generic, is checked here before its handler runs.
	if err := resourcepolicy.ValidateCommandScope(cmd, cd.writeScope); err != nil {
		cd.logger.Warn("Refused Kubernetes write outside the agent's command scope",
			"command_id", cmd.Id, "type", commandpolicy.PayloadType(cmd), "error", err)
		return handlers.MutationRejected(cmd.Id, err.Error())
	}
	// Legacy and generic writes share one path from here: the same Write,
	// already checked by the same scope, runs the same handler.
	write, isWrite := resourcepolicy.KubernetesWrite(cmd)
	if isWrite {
		if err := resourcepolicy.ValidateEditorWrite(write); err != nil {
			return handlers.MutationRejected(cmd.Id, err.Error())
		}
	}
	if target, monitor := resourcepolicy.MonitorDisruptionTarget(cmd); monitor {
		return handlers.HandleMonitorDisruption(ctx, cmd, target, cd.resourceManager, cd.cephAdmin, cd.logger)
	}
	if isWrite {
		return cd.dispatchWrite(ctx, cmd.Id, write)
	}
	switch payload := cmd.Payload.(type) {
	case *v1.Command_CephxMountMaintenanceRequest:
		ctx, cancel := maintenanceContext(ctx, received.deadline, payload.CephxMountMaintenanceRequest.GetAction())
		defer cancel()
		return handlers.HandleMountMaintenance(ctx, cmd.Id, payload.CephxMountMaintenanceRequest, cd.mountMaintenance)
	case *v1.Command_NodeMaintenanceRequest:
		ctx, cancel := maintenanceContext(ctx, received.deadline, payload.NodeMaintenanceRequest.GetAction())
		defer cancel()
		return handlers.HandleNodeMaintenance(ctx, cmd.Id, payload.NodeMaintenanceRequest, cd.nodeMaintenance)
	case *v1.Command_MirrorPeeringRequest:
		return handlers.HandleMirrorPeering(ctx, cmd.Id, payload.MirrorPeeringRequest, cd.mirrorPeering)
	case *v1.Command_MirrorFailoverRequest:
		return handlers.HandleMirrorFailover(ctx, cmd.Id, payload.MirrorFailoverRequest, cd.mirrorFailover)
	case *v1.Command_VolumeReclaimPolicyRequest:
		return handlers.HandleVolumeReclaimPolicy(ctx, cmd.Id, cd.resourceManager, payload.VolumeReclaimPolicyRequest, cd.readScope())
	case *v1.Command_NamespaceOptionsRequest:
		return handlers.HandleNamespaceOptions(ctx, cmd.Id, cd.resourceManager, payload.NamespaceOptionsRequest)
	case *v1.Command_ListResourcesRequest:
		return handlers.HandleListResources(ctx, cmd.Id, cd.resourceManager, payload.ListResourcesRequest, cd.readScope())
	case *v1.Command_ListResourcePageRequest:
		return cd.dispatchResourcePage(ctx, cmd.Id, payload.ListResourcePageRequest)

	case *v1.Command_RestartResourceRequest:
		return handlers.HandleRestartResource(ctx, cmd.Id, payload.RestartResourceRequest, cd.resourceManager, cd.logger)

	case *v1.Command_GetLogsRequest:
		return cd.DispatchGetLogs(ctx, cmd.Id, payload.GetLogsRequest)

	case *v1.Command_SetScrapeConfigRequest:
		return handlers.HandleSetScrapeConfig(ctx, cmd.Id, cd.scraperManager, payload.SetScrapeConfigRequest)
	case *v1.Command_TelemetryExportRequest:
		return handlers.HandleTelemetryExport(cmd.Id, payload.TelemetryExportRequest, cd.telemetryExport)

	case *v1.Command_CapabilitiesRequest:
		return cd.capabilitiesResult(ctx, cmd.Id)
	case *v1.Command_ShutdownNotification:
		//nolint:contextcheck // the restart it schedules outlives this handler; it runs under the service run context
		return cd.HandleShutdownNotification(cmd.Id, payload.ShutdownNotification)

	case *v1.Command_CephAdminCommandRequest:
		return handlers.HandleAdminCommand(ctx, cmd.Id, payload.CephAdminCommandRequest, cd.cephAdmin, cd.rgwExecutor(), cd.logger)

	default:
		msg := fmt.Sprintf("unsupported command type: %s", commandpolicy.PayloadType(cmd))
		cd.logger.Warn("Unknown command type", "command_id", cmd.Id, "payload_type", commandpolicy.PayloadType(cmd))
		// No handler exists, so nothing ran.
		return handlers.MutationRejected(cmd.Id, msg)
	}
}

// staticCapabilities are the capabilities every agent build answers, in the
// order of the capabilities answer. capabilitiesInHeader is the subset the
// CommandStream's opening header carries too, because the API must see them
// before it sends their payloads; TestStreamHeaderCapabilitiesAreAdvertised
// keeps it a subset.
var staticCapabilities = []string{
	v1.CapabilityMonitorDisruptionGuard,
	v1.CapabilityCreateOnly, v1.CapabilityDeleteIfUID, v1.CapabilityPersistentVolumeDeleteIfUID,
	v1.CapabilityNamespaceOptions, v1.CapabilityVolumeReclaimPolicy, v1.CapabilityGenericWritesV2,
	v1.CapabilityLogsSinceTime, commandpolicy.AdvancedCapability, commandpolicy.AdvancedCapabilityV3,
	v1.CapabilityObjectStorage, v1.CapabilityObjectStorageV2, v1.CapabilityObjectStorageV3,
	// Advertised statically: the write scope admits the partition kinds and refuses the
	// force annotation in every build, and the native reads degrade to an empty view
	// (docs/specs/rados-namespaces-and-subvolume-groups.md, criterion 10).
	v1.CapabilityCephPartitionsV1,
	// Advertised statically: the full scan lists CephRBDMirror and CephFilesystemMirror and the
	// automatic collector runs the ceph_mirroring collection in every build
	// (docs/specs/mirroring.md, criterion 7).
	mirroring.CapabilityObservation,
	// Advertised statically: every build runs the workload performance sampler,
	// which ships each source as disabled when the chart turns it off
	// (docs/specs/workload-performance.md, criterion 10).
	workloadperf.Capability,
	// Advertised statically: every build holds the exporter, which sends
	// nothing until the API applies a document
	// (docs/specs/telemetry-export.md, criterion 18).
	telemetryexport.Capability,
	// Advertised statically: every build admits the retirement finalizer
	// patch in its write scope and runs it behind the live gate
	// (docs/specs/cluster-retirement.md, criterion 15).
	v1.CapabilityClusterRetirement,
	// The cleanup objects of a retirement (the monitors' disaster-protection
	// finalizer, the ceph-csi-operator objects) run behind the same gate
	// (docs/specs/cluster-retirement.md, criterion 25).
	v1.CapabilityClusterRetirementV2,
}

var capabilitiesInHeader = []string{
	v1.CapabilityMonitorDisruptionGuard,
	v1.CapabilityGenericWritesV2, v1.CapabilityObjectStorage, v1.CapabilityObjectStorageV2,
	v1.CapabilityObjectStorageV3, v1.CapabilityCephPartitionsV1, mirroring.CapabilityObservation, commandpolicy.AdvancedCapabilityV3,
	workloadperf.Capability, telemetryexport.Capability,
}

// capabilitiesResult answers a capabilities_request: the static set, then what
// this agent's wiring adds.
func (cd *CommandDispatcher) capabilitiesResult(ctx context.Context, commandID string) *v1.CommandResult {
	capabilities := slices.Clone(staticCapabilities)
	if cd.mountMaintenance != nil {
		capabilities = append(capabilities, cephx.MountMaintenanceLastOperationCapability)
	}
	if cd.nodeMaintenance != nil {
		capabilities = append(capabilities, nodemaint.Capability)
	}
	if cd.operatorInstall != nil && cd.operatorInstall.OperatorInstallRBACMissing(ctx) {
		capabilities = append(capabilities, v1.CapabilityOperatorInstallRBACMissing)
	}
	// The executor binds irreversible operations to expected_fsid and checks
	// their preconditions; without one there is nothing to guard.
	if cd.cephAdmin != nil {
		capabilities = append(capabilities, cephadmin.IrreversibleGuardCapability)
	}
	capabilities = append(capabilities, cd.namespaceCapabilities()...)
	revision, mode := cd.policy.view()
	return &v1.CommandResult{CommandId: commandID, Payload: &v1.CommandResult_CapabilitiesResponse{CapabilitiesResponse: &v1.CapabilitiesResponse{
		Capabilities: capabilities, ManagementMode: mode, PolicyRevision: revision, AgentNamespace: cd.advertisedNamespace()}}}
}

func (cd *CommandDispatcher) dispatchResourcePage(ctx context.Context, commandID string, request *v1.ListResourcesRequest) *v1.CommandResult {
	if request.GetPageSize() <= 0 {
		return handlers.ErrorResult(commandID, "page_size is required for a paginated list")
	}
	return handlers.HandleListResources(ctx, commandID, cd.resourceManager, request, cd.readScope())
}

// readScope bounds the on-demand reads the namespace decides: the namespaces
// the ReadNamespaces hook returns, never a system namespace or the agent's
// own (the write scope's reserved namespaces).
func (cd *CommandDispatcher) readScope() handlers.ReadScope {
	return handlers.ReadScope{Command: cd.writeScope, Namespaces: cd.hooks.ReadNamespaces}
}

// dispatchWrite runs a Kubernetes write, legacy or generic. An editor write
// is checked again against the generic policy (criterion 12) and refused
// before any handler, with mutation_not_started, like every refusal before a
// handler; a feature write (every legacy payload, and the generic payloads
// that replace them) was bounded by the feature inventory in the write scope.
func (cd *CommandDispatcher) dispatchWrite(ctx context.Context, commandID string, w resourcepolicy.Write) *v1.CommandResult {
	switch w.Effect {
	case resourcepolicy.EffectApply:
		if w.Origin == v1.WriteOrigin_WRITE_ORIGIN_EDITOR {
			// The editor applies under its own field manager (criterion 52).
			return cd.dispatchApplyYaml(ctx, commandID, &v1.ApplyYamlRequest{Yaml: w.Manifest}, handlers.HandleEditorApplyYAML)
		}
		return cd.DispatchApplyYaml(ctx, commandID, &v1.ApplyYamlRequest{Yaml: w.Manifest})
	case resourcepolicy.EffectCreate:
		res := handlers.HandleCreateYAML(ctx, commandID, cd.resourceManager, &v1.ApplyYamlRequest{Yaml: w.Manifest})
		if fn := cd.hooks.FullScanTrigger; fn != nil {
			fn()
		}
		return res
	case resourcepolicy.EffectPatch:
		if w.Origin == v1.WriteOrigin_WRITE_ORIGIN_EDITOR {
			// The editor patches under its own field manager (criterion 29).
			return cd.dispatchUpdateResource(ctx, commandID, w.Patch, handlers.HandleEditorUpdateResource)
		}
		// The one finalizer removal the write scope admits outside the
		// recovery kinds never reaches the plain patch handler: it runs behind
		// the live gate that proves its cluster dead
		// (docs/specs/cluster-retirement.md, criterion 14).
		if removal, retirement := resourcepolicy.ParseRetirementFinalizerPatch(w.Patch.GetGroup(), w.Patch.GetKind(), w.Patch.GetName(), w.Patch.GetPatchType(), w.Patch.GetPatchData()); retirement {
			return cd.dispatchRetireFinalizer(ctx, commandID, w.Patch, removal)
		}
		return cd.DispatchUpdateResource(ctx, commandID, w.Patch)
	case resourcepolicy.EffectDelete:
		if w.Guarded {
			req := &v1.GuardedDeleteResourceRequest{Resource: w.Delete, ExpectedUid: w.ExpectedUID, ExpectedResourceVersion: w.ExpectedResourceVersion}
			// A kind only a retirement deletes never reaches the plain delete
			// handler: it is deleted behind the live gate that proves its
			// cluster dead (docs/specs/cluster-retirement.md, criterion 14).
			if resourcepolicy.RetirementGatedDelete(w.Delete.GetGroup(), w.Delete.GetKind()) {
				cd.logger.Warn("Dispatching a retirement delete", "command_id", commandID,
					"kind", w.Delete.GetKind(), "namespace", w.Delete.GetNamespace(), "name", w.Delete.GetName())
				return handlers.HandleRetireDelete(ctx, commandID, cd.resourceManager, req)
			}
			// The handler refuses a missing expected UID as not started.
			return handlers.HandleGuardedDeleteResource(ctx, commandID, cd.resourceManager, req)
		}
		return handlers.HandleDeleteResource(ctx, commandID, cd.resourceManager, w.Delete)
	default:
		// No handler exists, so nothing ran.
		return handlers.MutationRejected(commandID, fmt.Sprintf("unsupported write effect %d", w.Effect))
	}
}

// countLegacyWrite counts a write that arrived as a legacy payload, refused
// or not: the signal for retiring the legacy senders (docs/specs/kubernetes-writes.md,
// "Generic writes v2", phase 2).
func (cd *CommandDispatcher) countLegacyWrite(ctx context.Context, payloadType string) {
	if cd.metrics != nil {
		cd.metrics.RecordCommandLegacyWrite(ctx, payloadType)
	}
}

// dispatchRetireFinalizer runs a retirement finalizer patch behind its live
// gate, then asks for a full scan: the object leaves with its last finalizer.
func (cd *CommandDispatcher) dispatchRetireFinalizer(ctx context.Context, commandID string, req *v1.UpdateResourceRequest, removal resourcepolicy.RetirementFinalizerRemoval) *v1.CommandResult {
	cd.logger.Warn("Dispatching a retirement finalizer removal", "command_id", commandID,
		"kind", req.GetKind(), "namespace", req.GetNamespace(), "name", req.GetName(), "finalizer", removal.Finalizer)
	res := handlers.HandleRetireFinalizer(ctx, commandID, cd.resourceManager, req, removal)
	if errText := res.GetUpdateResourceResponse().GetError(); errText != "" {
		cd.logger.Warn("Retirement finalizer removal did not run", "command_id", commandID, "error", errText)
		return res
	}
	if fn := cd.hooks.FullScanTrigger; fn != nil {
		fn()
	}
	return res
}

// DispatchUpdateResource handles update resource command
func (cd *CommandDispatcher) DispatchUpdateResource(ctx context.Context, commandID string, req *v1.UpdateResourceRequest) *v1.CommandResult {
	return cd.dispatchUpdateResource(ctx, commandID, req, handlers.HandleUpdateResource)
}

// dispatchUpdateResource runs a patch with handle: a feature's
// (HandleUpdateResource) or the generic editor's (HandleEditorUpdateResource).
func (cd *CommandDispatcher) dispatchUpdateResource(ctx context.Context, commandID string, req *v1.UpdateResourceRequest, handle func(context.Context, string, kube.CommandResourceManager, handlers.PatchNotifier, *v1.UpdateResourceRequest) *v1.CommandResult) *v1.CommandResult {
	cd.logger.Info("Dispatching update resource command", "command_id", commandID)
	res := handle(ctx, commandID, cd.resourceManager, cd.hooks.PatchNotifier, req)
	// A successful patch of a Rook CR (pool quota/size/compression, filesystem
	// data pools, cluster ratios...) is reconciled into Ceph asynchronously by
	// the operator; the UI's native view otherwise waits for the periodic ceph
	// collect (30s). The Ceph manager re-collects the namespace with the settle
	// spread of an admin command, owned by the namespace.
	if cd.collectNudger != nil && req.GetGroup() == "ceph.rook.io" && !req.GetDryRun() && req.GetNamespace() != "" &&
		res.GetUpdateResourceResponse().GetError() == "" {
		cd.collectNudger.RefreshAfterMutation(req.GetNamespace())
	}
	return res
}

// maxConcurrentLogReads caps how many get_logs_request reads run at once, of
// the maxConcurrentCommands slots: a few log viewers, each polling a whole
// log, must not hold the slots mutations and live reads need
// (docs/specs/agent-log-access.md, criterion 24).
const maxConcurrentLogReads = 2

// DispatchGetLogs handles on-demand pod log retrieval. Beyond
// maxConcurrentLogReads it answers busy at once, with no Kubernetes call.
func (cd *CommandDispatcher) DispatchGetLogs(ctx context.Context, commandID string, req *v1.GetLogsRequest) *v1.CommandResult {
	if cd.logReads.Add(1) > maxConcurrentLogReads {
		cd.logReads.Add(-1)
		cd.logger.Info("Refused a pod log read: the agent already runs as many as it allows",
			"command_id", commandID, "namespace", req.GetNamespace(), "pod", req.GetPodName(), "limit", maxConcurrentLogReads)
		return handlers.RefuseBusyLogRead(commandID)
	}
	defer cd.logReads.Add(-1)
	cd.logger.Info("Dispatching get logs command", "command_id", commandID, "namespace", req.GetNamespace(), "pod", req.GetPodName())
	return handlers.HandleGetLogs(ctx, commandID, req, cd.resourceManager, cd.hooks.LogScope, cd.logger)
}

// DispatchApplyYaml applies a (possibly multi-document) manifest directly to the
// cluster via server-side apply. This is the helm-free install/upgrade path.
func (cd *CommandDispatcher) DispatchApplyYaml(ctx context.Context, commandID string, req *v1.ApplyYamlRequest) *v1.CommandResult {
	return cd.dispatchApplyYaml(ctx, commandID, req, handlers.HandleApplyYAML)
}

// dispatchApplyYaml runs a manifest apply with handle: a feature's
// (HandleApplyYAML) or the generic editor's (HandleEditorApplyYAML).
func (cd *CommandDispatcher) dispatchApplyYaml(ctx context.Context, commandID string, req *v1.ApplyYamlRequest, handle func(context.Context, string, kube.CommandResourceManager, *v1.ApplyYamlRequest) *v1.CommandResult) *v1.CommandResult {
	cd.logger.Info("Dispatching apply yaml command", "command_id", commandID)
	res := handle(ctx, commandID, cd.resourceManager, req)
	// Even a partial apply changed cluster state; the trigger is coalesced and a
	// scan is cheap, so fire it unconditionally rather than parsing the summary.
	if fn := cd.hooks.FullScanTrigger; fn != nil {
		fn()
	}
	return res
}

// HandleShutdownNotification handles shutdown notification from the API server
func (cd *CommandDispatcher) HandleShutdownNotification(commandID string, req *v1.ShutdownNotification) *v1.CommandResult {
	// A nil inner message would panic on req.Reason. Dispatch's recover turns that
	// into a generic "panic in command handler" result; return the same clean
	// error every sibling handler returns instead.
	if req == nil {
		return handlers.ErrorResult(commandID, "request cannot be nil")
	}

	cd.logger.Info("Received shutdown notification from API server",
		"command_id", commandID,
		"reason", req.Reason,
		"grace_period_seconds", req.GracePeriodSeconds,
		"message", req.Message)

	// Send acknowledgment first
	result := &v1.CommandResult{
		CommandId: commandID,
		Payload: &v1.CommandResult_ShutdownAcknowledgment{
			ShutdownAcknowledgment: &v1.ShutdownAcknowledgment{
				Status:  "acknowledged",
				Message: "Shutdown notification received, initiating graceful shutdown",
			},
		},
	}

	cd.shutdown.schedule(req)
	return result
}

// commandResultFailed reports whether a result is a failure: an ErrorResponse,
// or a payload whose error or error_code field is set. It drives the metric
// outcome, the span status and the ledger's wording;
// TestEveryResultErrorFieldMarksFailure walks the payloads, so a new error
// field must be listed here.
func commandResultFailed(result *v1.CommandResult) bool {
	if result == nil {
		return true
	}
	return result.GetErrorResponse() != nil ||
		result.GetListResourcesResponse().GetError() != "" ||
		result.GetApplyYamlResponse().GetError() != "" ||
		result.GetUpdateResourceResponse().GetError() != "" ||
		result.GetDeleteResourceResponse().GetError() != "" ||
		result.GetRestartResourceResponse().GetError() != "" ||
		result.GetGetLogsResponse().GetError() != "" ||
		result.GetCephxMountMaintenanceResponse().GetError() != "" ||
		result.GetNodeMaintenanceResponse().GetError() != "" ||
		result.GetMirrorPeeringResponse().GetError() != "" ||
		result.GetMirrorFailoverResponse().GetError() != "" ||
		result.GetTelemetryExportResponse().GetError() != "" ||
		result.GetCephAdminCommandResponse().GetError() != "" ||
		result.GetVolumeReclaimPolicyResponse().GetErrorCode() != ""
}

// rgwExecutor is the RGW executor as an interface value that is nil when none
// is wired (a typed nil would pass the handler's check).
func (cd *CommandDispatcher) rgwExecutor() handlers.RGWAdminExecutor {
	if cd.rgwAdmin == nil {
		return nil
	}
	return cd.rgwAdmin
}

// rgwAdminAdvertised: the operations are turned on, the executor is wired and
// the agent knows its namespace, where the admin user lives.
func (cd *CommandDispatcher) rgwAdminAdvertised() bool {
	return cd.rgwAdminEnabled && cd.rgwAdmin != nil && cd.writeScope.AgentNamespace != ""
}

// namespaceCapabilities are the capabilities that depend on the agent knowing
// its namespace. The object-storage waves cover the admin bootstrap (v4),
// multisite (v5), bucket usage (v6) and native bucket operations (v7).
// They also identify the supported grants. Updating a user's grants requires
// guarded-admin-caps-v1 and both Kubernetes preconditions. The RGW executor
// advertises rgw-admin-ops-v1 when enabled (RGW admin operations, criteria 4 and 5).
//
// They also carry the two capabilities of a configured mirroring executor,
// rbd-mirror-peering-v1 (with rbd-mirror-peering-tx-only-v1) and rbd-mirror-failover-v1: the API reads both from the
// stream's header, without asking the agent, so an agent that named them only
// in its capabilities answer was never offered a pairing (lab trial of
// 2026-11-11; docs/specs/mirroring.md, criterion 42, and
// docs/specs/mirroring-failover.md, criterion 37).
func (cd *CommandDispatcher) namespaceCapabilities() []string {
	var caps []string
	if cd.mirrorPeering != nil {
		// The executor's import removes a tx-only peer with no client of the token's site first (mirroring D14).
		caps = append(caps, mirroring.CapabilityPeering, mirroring.CapabilityPeeringTxOnly)
	}
	if cd.mirrorFailover != nil {
		// This build's protect takes the hashed replication class name (docs/specs/mirroring-failover.md, criterion 17).
		caps = append(caps, failover.Capability, failover.CapabilityClassHash)
	}
	if cd.writeScope.AgentNamespace != "" {
		caps = append(caps, v1.CapabilityObjectStorageV4, v1.CapabilityObjectStorageV5, v1.CapabilityObjectStorageV6, v1.CapabilityObjectStorageV7, v1.CapabilityObjectStorageV8, v1.CapabilityGuardedAdminCaps)
	}
	if cd.rgwAdminAdvertised() {
		caps = append(caps, v1.CapabilityRGWAdminOps)
	}
	return caps
}

// advertisedNamespace is the agent's namespace, named whenever the agent advertises
// object-storage-v4 (that is, whenever it knows it), whatever the chart value says:
// the API judges the disable of an admin user created before the value was turned
// off with it (docs/specs/rgw-admin-operations.md, criterion 5; D73).
func (cd *CommandDispatcher) advertisedNamespace() string {
	return cd.writeScope.AgentNamespace
}
