package main

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/auth"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/checker"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/errors"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/export"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/failover"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/handlers"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/health"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/httpserver"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kube"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kubelet"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/logging"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/logtail"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metrics"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/mirroring"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/monitoring"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/mountmaintenance"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/nodefs"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/nodemaintenance"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/saas"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/scraper"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/services/ceph"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/services/ceph/native"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/services/commandstream"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/services/connection"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/services/reporting"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/utils/background"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/utils/lifecycle"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/workloadperf"

	pb "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"

	promconfig "github.com/prometheus/prometheus/config"

	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
)

type Agent struct {
	dependencies    *agentDependencies
	config          *config.Config
	logger          *slog.Logger
	tokenManager    auth.TokenManagerInterface
	resourceManager kube.CommandResourceManager
	// apiClient is the one API connection, and the services below are built
	// on it in NewAgent, before it connects: Run starts them once it is
	// Ready. logtailService is nil with logs.enabled off.
	apiClient             *saas.Client
	logtailService        *logtail.Service
	eventReportingService *reporting.Service
	commandStreamService  *commandstream.Service
	typedClient           kubernetes.Interface
	errorHandler          *errors.ErrorHandler
	metricsCollector      *metrics.Collector
	// orchestrator owns the diagnostics: health, the diagnostic and metrics
	// servers and the small background refreshers, the REST mapper's among
	// them.
	orchestrator *lifecycle.Orchestrator
	// telemetryProducers owns what queues on the command stream's telemetry
	// lane (the scraper, the node-fs collector and the kubelet access they
	// share). It starts after orchestrator and stops before the command
	// stream (docs/specs/agent-lifecycle.md).
	telemetryProducers *lifecycle.Orchestrator
	// cephStack owns the Ceph stack (newCephStack): it starts first, before
	// the API dial, and stops in its own phase, after the command stream and
	// the diagnostics that read it and before the reporting it feeds.
	cephStack *lifecycle.Orchestrator

	// The Ceph connection manager (also the log scope) and the auto-collector
	// (the reporting service's RADOS resync); cephStack runs them.
	cephConnMgr       *ceph.CephConnManager
	cephAutoCollector *ceph.CephAutoCollector

	// Connection monitoring for ordered reboot logic. It reads the stream
	// services through connection's ports, which the assertions below bind
	// to the real services.
	connectionMonitor *connection.ConnectionMonitor

	// readiness is the health service behind /health/ready, with the
	// checkers readinessCheckers declares.
	readiness *health.HealthService

	// logtailRun owns the pod-log shipping goroutine: startLogTail starts it
	// once, the logtail phase stops it.
	logtailRun background.Runner

	// Guards the one ordered shutdown, which only runMain runs, against the
	// service starts and exit requests that race it.
	shutdownMu   sync.Mutex
	shuttingDown bool
	shutdownDone chan struct{}
	shutdownErr  error
	// exitRequest, when set, is the exit the agent asked for itself (a failure
	// exit or an ordered restart); main reports it after the ordered shutdown.
	// Guarded by shutdownMu.
	exitRequest *exitOutcome
	// serviceCtx is the run's lifetime and serviceCancel its one cancel
	// (serviceContext); endRunOnce runs endRun once.
	serviceOnce   sync.Once
	serviceCtx    context.Context
	serviceCancel context.CancelFunc
	endRunOnce    sync.Once
	// starts counts the service starts in flight (beginServiceStart); the
	// shutdown closes its admission and its first phase joins them.
	starts background.Group
}

// requestExit records why the agent ends itself and ends the run (endRun, in
// the background: it waits for the API to answer the streams' half-close),
// so Run returns, runMain runs the ordered shutdown once and exits with the
// outcome's code, and Kubernetes (restartPolicy: Always) restarts the pod.
// Every exit the agent decides goes through it. The first request wins,
// except that a failure replaces a pending restart; later calls only log,
// and the run ends once. A request is logged as requested_exit_reason:
// exit_reason is the one record finish writes, with the reason the process
// exits with (agent-self-termination, invariants).
func (a *Agent) requestExit(o exitOutcome) {
	a.shutdownMu.Lock()
	pending := a.exitRequest
	first := pending == nil || (o.code == exitCodeFailure && pending.code != exitCodeFailure)
	if first {
		a.exitRequest = &o
	}
	a.shutdownMu.Unlock()
	attrs := []any{"requested_exit_reason", string(o.reason), "reason", o.detail}
	if pending != nil {
		// A recorded request is never modified, only replaced.
		attrs = append(attrs, "earlier_requested_exit_reason", string(pending.reason))
	}
	switch {
	case !first:
		a.logger.Warn("Exit request ignored; an earlier request decides the exit", attrs...)
		return
	case o.code == exitCodeFailure:
		a.logger.Error("Agent cannot continue; shutting down so Kubernetes restarts it", attrs...)
	default:
		a.logger.Warn("Agent requested an ordered restart", attrs...)
	}
	go a.endRun()
}

// requestFailureExit ends the process with exit 1 through the ordered
// shutdown, for a condition only a restart can clear (the pod re-reads its
// environment, Secret and mounted certificates).
func (a *Agent) requestFailureExit(reason exitReason, detail string) {
	a.requestExit(exitOutcome{code: exitCodeFailure, reason: reason, detail: detail})
}

// requestOrderedRestart ends the process with exit 3 through the ordered
// shutdown: a restart the agent decided, not a failure.
func (a *Agent) requestOrderedRestart(reason exitReason, detail string) {
	a.requestExit(exitOutcome{code: exitCodeRestart, reason: reason, detail: detail})
}

// requestedExit returns a copy of the recorded exit request, or nil.
func (a *Agent) requestedExit() *exitOutcome {
	a.shutdownMu.Lock()
	defer a.shutdownMu.Unlock()
	if a.exitRequest == nil {
		return nil
	}
	req := *a.exitRequest
	return &req
}

// exitOnSustainedCredentialRejection arms the token manager to end the agent
// once the token endpoint has rejected its credentials for as long as the
// configuration requires. The credentials are read from the environment only
// at startup, so after an out-of-band Secret rotation a restart is the only
// way to pick up the new secret.
func (a *Agent) exitOnSustainedCredentialRejection(tokens auth.TokenManagerInterface) {
	tokens.OnSustainedCredentialRejection(auth.CredentialRejectionExitPolicy{
		MinRejections: a.config.CredentialRejectionExitCount,
		MinDuration:   a.config.CredentialRejectionExitAfter,
	}, func(reason string) { a.requestFailureExit(exitCredentialsRejected, reason) })
}

// kubernetesLossWatcher is implemented by k8s.Reachability.
type kubernetesLossWatcher interface {
	OnSustainedLoss(bound time.Duration, fn func(detail string))
}

// exitOnSustainedKubernetesLoss arms the step-down rule: when every request
// to the Kubernetes API has failed without an answer for
// k8s.unreachable_exit_after, the agent cannot do its job but would keep its
// identity while its API streams live, and a replacement that can reach
// Kubernetes would wait on the identity conflict, which never restarts it.
// The ordered shutdown ends both streams, the API expires the lease, and the
// pod restarts.
func (a *Agent) exitOnSustainedKubernetesLoss(watcher kubernetesLossWatcher) {
	watcher.OnSustainedLoss(a.config.K8s.UnreachableExitAfter, func(detail string) {
		a.requestFailureExit(exitKubernetesUnreachable, detail)
	})
}

// The connection monitor reads the real stream services through these ports
// (SetServices); a renamed or dropped method fails the build here instead of
// silently changing the restart decision (agent-connection criterion 17).
var (
	_ connection.CommandStreamHealth = (*commandstream.Service)(nil)
	_ connection.ReportStreamHealth  = (*reporting.Service)(nil)
)

func NewAgent(cfg *config.Config, logger *slog.Logger, tokenManager auth.TokenManagerInterface, k8sRestConfig *rest.Config, typedClient kubernetes.Interface) (*Agent, error) {
	return newAgentWithDependencies(cfg, logger, tokenManager, k8sRestConfig, typedClient, defaultAgentDependencies())
}

// agentBuild carries what newAgentWithDependencies builds, step by step, from
// the Kubernetes clients to the services on the API connection. Each builder
// fills its own part and returns the first error, so a failed construction
// leaves no connection behind (the API connection is built last that can
// fail).
type agentBuild struct {
	// exporter sends a copy of the shipped metrics and logs to the
	// destinations the API configured.
	exporter     *export.Exporter
	cfg          *config.Config
	logger       *slog.Logger
	tokenManager auth.TokenManagerInterface
	restConfig   *rest.Config
	typedClient  kubernetes.Interface
	deps         *agentDependencies

	metricsCollector *metrics.Collector
	errorHandler     *errors.ErrorHandler

	dynamicClient   *dynamic.DynamicClient
	mapper          *kube.Mapper
	resourceManager *kube.ResourceManager

	scraperManager *scraper.Manager
	kubeletClient  *kubelet.Client

	apiClient          *saas.Client
	agentCommandClient pb.AgentCommandClient
	k8sVersion         string

	healthService *health.HealthService
	cephConnMgr   *ceph.CephConnManager
	cephAdmin     *ceph.AdminExecutor
	cephCollector *ceph.CephStateCollector
	autoCollector *ceph.CephAutoCollector
	orchestrator  *lifecycle.Orchestrator
	telemetry     *lifecycle.Orchestrator
	installProbe  *checker.OperatorInstallProbe
	commandStream *commandstream.Service
	connectionMon *connection.ConnectionMonitor

	agent *Agent
}

func newAgentWithDependencies(cfg *config.Config, logger *slog.Logger, tokenManager auth.TokenManagerInterface, k8sRestConfig *rest.Config, typedClient kubernetes.Interface, deps *agentDependencies) (*Agent, error) {
	b := &agentBuild{cfg: cfg, logger: logger, tokenManager: tokenManager, restConfig: k8sRestConfig, typedClient: typedClient, deps: deps}
	metricsCollector, err := deps.agentNewMetricsCollector()
	if err != nil {
		return nil, fmt.Errorf("failed to create metrics collector: %w", err)
	}
	b.metricsCollector = metricsCollector
	b.errorHandler = errors.NewErrorHandler(logger)

	if err := b.buildKubernetesClients(); err != nil {
		return nil, err
	}
	if err := b.buildScraperAndKubelet(); err != nil {
		return nil, err
	}
	if err := b.buildAPIConnection(); err != nil {
		return nil, err
	}
	b.buildDiagnostics()
	b.buildStreams()
	return b.assemble(), nil
}

// failCreate records a client construction failure and wraps it.
func (b *agentBuild) failCreate(operation, what string, err error) error {
	b.errorHandler.HandleError(context.Background(), err, errors.SeverityCritical, errors.ErrorTypeKubernetes, "agent", operation)
	return fmt.Errorf("failed to create %s: %w", what, err)
}

// buildKubernetesClients builds the dynamic, extension and metadata clients,
// the REST mapper and the resource manager over them.
func (b *agentBuild) buildKubernetesClients() error {
	var err error
	if b.dynamicClient, err = b.deps.agentNewDynamicClient(b.restConfig); err != nil {
		return b.failCreate("create_dynamic_client", "dynamic client", err)
	}
	apiExtClient, err := b.deps.agentNewApiExtClient(b.restConfig)
	if err != nil {
		return b.failCreate("create_apiext_client", "ApiextensionsV1 client", err)
	}
	if b.mapper, err = b.deps.agentNewMapper(b.restConfig, b.logger); err != nil {
		return b.failCreate("create_mapper", "REST mapper", err)
	}
	b.logger.Info("Kubernetes resource mapper initialized.")

	b.resourceManager, err = b.deps.agentNewResourceManager(b.dynamicClient, b.typedClient, apiExtClient, b.mapper.RESTMapping, b.logger.With("component", "resource_manager"))
	if err != nil {
		return b.failCreate("create_resource_manager", "ResourceManager", err)
	}
	b.resourceManager.SetDiscoveryReset(b.mapper.ForceReset)
	b.resourceManager.SetFallbackForget(b.mapper.ForgetFallbacks)
	// Metadata-only listings (the full scan's operator walk) are served as
	// PartialObjectMetadata, so no spec or status crosses the wire for them.
	metadataClient, err := b.deps.agentNewMetadataClient(b.restConfig)
	if err != nil {
		return b.failCreate("create_metadata_client", "metadata client", err)
	}
	b.resourceManager.SetMetadataClient(metadataClient)
	b.logger.Info("Kubernetes resource manager initialized")
	return nil
}

// buildScraperAndKubelet builds the scraper manager and the kubelet access
// (/stats/summary for node-fs, /metrics* for the pushed kubelet scrape jobs).
// direct/auto avoid the nodes/proxy subresource, which also authorizes
// kubelet exec; auto falls back per node so this binary still works under a
// chart that only grants nodes/proxy.
func (b *agentBuild) buildScraperAndKubelet() error {
	cfg, logger := b.cfg, b.logger
	b.scraperManager = scraper.NewManager(logging.Component(logger, "scraper"))
	kubeletClient, err := kubelet.New(b.restConfig, b.typedClient, kubelet.Options{
		Mode:               kubelet.Mode(cfg.K8s.KubeletAccess),
		CAFile:             cfg.K8s.KubeletCAFile,
		InsecureSkipVerify: cfg.K8s.KubeletInsecureSkipVerify,
		// Kubelets see the kubelet reader's short-lived token, never the
		// agent's own (docs/specs/kubelet-and-node-telemetry.md#credentials).
		Token: kubelet.TokenOptions{
			ServiceAccount: cfg.K8s.KubeletServiceAccount,
			Namespace:      cfg.PodNamespace,
			File:           cfg.K8s.KubeletTokenFile,
			UseAgentToken:  cfg.K8s.KubeletUseAgentToken,
		},
	}, logging.Component(logger, "kubelet_access"))
	if err != nil {
		return fmt.Errorf("failed to create kubelet access client: %w", err)
	}
	b.kubeletClient = kubeletClient
	wireKubeletScraper(logger, cfg, kubeletClient, b.scraperManager)
	logger.Info("Kubelet access configured", "mode", string(kubeletClient.Mode()))
	return nil
}

// scrapeConfigTarget is what the kubelet access wiring needs of the scraper
// manager (*scraper.Manager).
type scrapeConfigTarget interface {
	SetConfigTransform(fn func(*promconfig.Config) error)
	Reapply() error
}

// wireKubeletScraper makes the scraper reach kubelets the way the kubelet
// access does: in direct and auto mode the pushed kubelet jobs are rewritten
// through the access client (SetConfigTransform), and a node switching
// between direct and the proxy fallback (auto) re-applies the pushed config.
// In proxy mode the pushed jobs are scraped as pushed.
func wireKubeletScraper(logger *slog.Logger, cfg *config.Config, kubeletClient *kubelet.Client, scrapers scrapeConfigTarget) {
	if kubeletClient.Mode() == kubelet.ModeProxy {
		return
	}
	if cfg.K8s.KubeletInsecureSkipVerify {
		logger.Warn("kubelet serving-certificate verification is DISABLED (AGENT_K8S_KUBELET_INSECURE_SKIP_VERIFY=true); set AGENT_K8S_KUBELET_CA_FILE instead")
		if cfg.K8s.KubeletCAFile != "" {
			logger.Warn("AGENT_K8S_KUBELET_CA_FILE is ignored while AGENT_K8S_KUBELET_INSECURE_SKIP_VERIFY=true")
		}
	}
	scrapers.SetConfigTransform(kubeletClient.RewriteScrapeConfig)
	kubeletClient.OnChange(func() {
		if err := scrapers.Reapply(); err != nil {
			logger.Warn("failed to re-apply scrape config after kubelet access change", "error", err)
		}
	})
}

// buildAPIConnection builds the one API connection, without connecting it
// (grpc.NewClient is lazy), so every service is built on it now and Run only
// connects it. It is built after the last step that can fail, so a failed
// construction leaves no connection behind. TLS is api.tls as LoadConfig read
// it. The connection authenticates every RPC with the token manager's tokens
// and drops a token the API refuses (agent-connection criteria 46 and 64): no
// service handles tokens. It then probes the Kubernetes version.
func (b *agentBuild) buildAPIConnection() error {
	cfg := b.cfg
	apiClient, err := saas.Dial(cfg.API.GRPCAddress(), cfg.API.GRPCUseTLS(), cfg.API.ClientTLS(), b.tokenManager, b.deps.apiDialOptions...)
	if err != nil {
		return fmt.Errorf("failed to build the API connection: %w", err)
	}
	b.apiClient = apiClient
	b.agentCommandClient = b.deps.agentNewCommandClient(apiClient.Conn())

	// Bounded, like the health checker and the preflight checker: the raw
	// Discovery().ServerVersion() ignores context and the in-cluster rest.Config
	// carries no client timeout, so an unresponsive API server hung agent
	// construction here forever — before the run loop, the probes or any log
	// that would explain it. See k8s/version.go. On failure the version stays
	// "" (the API keeps the one it stored) and the refresher retries.
	k8sVersion, err := probeKubernetesVersion(context.Background(), b.typedClient, kubernetesVersionProbeTimeout)
	if err == nil {
		// "k8s_version", not "version": the latter is a logger base attr, so this
		// would emit a duplicate JSON key holding a DIFFERENT value.
		b.logger.Info("Detected Kubernetes version", "k8s_version", k8sVersion)
	} else {
		b.errorHandler.HandleError(context.Background(), err, errors.SeverityMedium, errors.ErrorTypeKubernetes, "agent", "get_server_version")
	}
	b.k8sVersion = k8sVersion
	return nil
}

// buildDiagnostics builds the Ceph stack, the health service, the diagnostic
// and metrics servers and the orchestrators that run them.
func (b *agentBuild) buildDiagnostics() {
	cfg, logger := b.cfg, b.logger
	// Its checkers (readinessCheckers) are registered once the Agent exists.
	b.healthService = health.NewHealthService(logger, b.metricsCollector, AppVersion, cfg.HealthChecks)

	// The Ceph stack; newCephStack groups it once the Agent exists. Built
	// before the diagnostic server, which serves its namespaces and snapshots.
	b.cephConnMgr = ceph.NewCephConnManager(b.resourceManager, logger, ceph.WithCephMetricsCollector(b.metricsCollector))
	// The executor writes the snapshot epochs and the collector reads them:
	// one instance, shared here.
	snapshotEpochs := ceph.NewSnapshotEpochs()
	b.cephAdmin = ceph.NewAdminExecutor(b.cephConnMgr, native.NewCephClientFromInfo, b.cephConnMgr, snapshotEpochs)
	logger.Info("Ceph connection manager initialized")

	// RADOS state collection gets its own budget, independent of the ~10s
	// HealthChecks.Timeout. A full Collect() is ~23 sequential mon commands
	// on the cached connection (a monitor forwards the manager-module ones),
	// plus a connect on the first cycle; 10s made the outer 60s
	// collectNamespace ceiling dead and let one slow mon zero the whole
	// cycle. Its collects are also the agent's Ceph connectivity readings:
	// nothing else dials the monitors.
	b.cephCollector = ceph.NewCephStateCollector(b.cephConnMgr, b.resourceManager, native.NewCephClientFromInfo, snapshotEpochs, logger, ceph.CephCollectionBudget, ceph.WithConnectivityMetrics(b.metricsCollector))

	// Everything the diagnostic server serves is fixed here; it owns its
	// per-client-IP limiter, which runs no goroutine. /system/stats reads the
	// system monitor on request; the runtime's series are the Go collector's
	// go_* families on /metrics.
	diagnosticServer := httpserver.NewDiagnosticServer(logger, httpserver.DiagnosticOptions{
		Address:         cfg.DiagnosticAddress,
		Version:         AppVersion,
		ExposeSensitive: cfg.DiagnosticExposeSensitive,
		Health:          b.healthService,
		System:          monitoring.NewSystemMonitor(),
		CephNamespaces:  b.cephConnMgr,
		CephSnapshots:   b.cephCollector,
	})

	// Lifecycle orchestrators. Each logs its component stops with their
	// duration. The telemetry producers are a group of their own so the
	// shutdown stops them before the command stream they queue on. A loop
	// component runs its loop on a child of the start context; its stop joins
	// the loop, then runs the cleanup.
	b.orchestrator = lifecycle.NewOrchestrator(logger)
	b.telemetry = lifecycle.NewOrchestrator(logger)
	b.orchestrator.Register(lifecycle.NewLoopComponent("health_service", b.healthService.Run, nil))
	b.orchestrator.Register(lifecycle.NewServerComponent("diagnostic_server", diagnosticServer))
	// The scraper's SD/scrape-pool metrics live in its own registry; expose them on
	// /metrics so a scraper that discovers nothing is distinguishable from one that
	// was never configured.
	b.orchestrator.Register(lifecycle.NewServerComponent("metrics_server", httpserver.NewMetricsServer(cfg.MetricsAddress, logger, b.scraperManager.Registry())))
	// The scraper's cleanup releases what Run used, so it runs after Run returned.
	b.telemetry.Register(lifecycle.NewLoopComponent("scraper_manager", func(ctx context.Context) error {
		b.scraperManager.Run(ctx)
		return nil
	}, b.scraperManager.StopContext))
	// auto-mode prober (no-op in direct/proxy): decides direct vs proxy for
	// nodes the node-fs collector has not fetched, for the scrape rewrite.
	b.telemetry.Register(b.kubeletClient)

	// Automatic Ceph state collection.
	b.autoCollector = ceph.NewCephAutoCollector(b.cephConnMgr, b.cephCollector, logger, cfg.CephCollectInterval, cfg.Discovery.ChangeBufferSize)
	// Every namespace owes a complete full scan: until one completes, each
	// collect re-emits its whole state, so a first scan that is partial or
	// loses changes does not wait for the periodic full-scan window.
	b.autoCollector.ForceFullRescan()
	logger.Info("Ceph automatic state collector initialized", "interval", cfg.CephCollectInterval.String())

	// Operator-install RBAC probe (SelfSubjectAccessReviews, cached): reported
	// as a negative capability so the API can refuse an operator install/upgrade
	// up front instead of failing midway on `forbidden`. Probed once at start in
	// the background; capability requests re-check it when stale.
	b.installProbe = checker.NewOperatorInstallProbe(logger, b.typedClient)
	// Warm starts the probe's own bounded refresh (operatorInstallProbeTimeout)
	// and returns; there is nothing of the agent's to stop.
	b.orchestrator.Register(lifecycle.NewFuncComponent("operator_install_rbac_probe", b.installProbe.Warm, func() {}))
}

// buildStreams builds the command stream service, the components that report
// through it and the connection monitor.
// newNodeMaintenance is the node maintenance executor, or nil (an interface
// value that is nil, so the command is unavailable and the capability is not
// advertised) unless the chart enabled it and the agent knows its namespace,
// where the journal lives (docs/specs/node-maintenance.md, criterion 25). Its
// only Ceph access is the one read-only inspection of the Ceph admin executor.
func (b *agentBuild) newNodeMaintenance() handlers.NodeMaintenanceExecutor {
	cfg := b.cfg
	if !cfg.NodeMaintenanceEnabled || cfg.PodNamespace == "" {
		return nil
	}
	return nodemaintenance.New(b.typedClient, b.dynamicClient, b.cephAdmin, nodemaintenance.Config{
		Enabled: true, Namespace: cfg.PodNamespace, PodName: cfg.PodName, Identity: cfg.API.ClientID,
		Logger: logging.Component(b.logger, "node_maintenance"),
	})
}

// newMirrorPeering is the mirroring executor, or nil unless the chart enabled
// mirroring.peering (the Secret rule its writes need) and the Ceph admin
// executor exists (docs/specs/mirroring.md, criterion 42).
func (b *agentBuild) newMirrorPeering() handlers.MirrorPeeringExecutor {
	if !b.cfg.MirrorPeeringEnabled || b.cephAdmin == nil {
		return nil
	}
	return mirroring.New(b.typedClient, b.dynamicClient, b.cephAdmin, mirroring.Config{Logger: logging.Component(b.logger, "mirror_peering")})
}

// newMirrorFailover is the failover executor, or nil unless the chart enabled
// mirroring.failover (the ClusterRole rules its writes need) and the Ceph admin
// executor exists (docs/specs/mirroring-failover.md, criterion 2).
func (b *agentBuild) newMirrorFailover() handlers.MirrorFailoverExecutor {
	if !b.cfg.MirrorFailoverEnabled || b.cephAdmin == nil {
		return nil
	}
	return failover.New(b.typedClient, b.dynamicClient, b.cephAdmin, failover.Config{Logger: logging.Component(b.logger, "mirror_failover"),
		AgentNamespace: b.cfg.PodNamespace, AgentPodName: b.cfg.PodName})
}

func (b *agentBuild) buildStreams() {
	cfg, logger := b.cfg, b.logger
	// Telemetry export (docs/specs/telemetry-export.md): the exporter holds no
	// destination until the API applies a document over the command stream.
	// It is a telemetry component, so it stops with the producers that offer
	// to it, before the connections close.
	b.exporter = export.New(logger)
	b.telemetry.Register(lifecycle.NewLoopComponent("telemetry_export", func(ctx context.Context) error {
		<-ctx.Done()
		return nil
	}, func(ctx context.Context) error {
		b.exporter.Stop(ctx)
		return nil
	}))
	// The command stream starts only after NewAgent returns, so the shutdown
	// notification callback always finds the agent (assemble sets b.agent
	// through the pointer).
	b.commandStream = commandstream.NewService(
		logger,
		b.agentCommandClient,
		b.errorHandler,
		b.metricsCollector,
		cfg,
		commandstream.ServiceResources{ResourceManager: b.resourceManager, ScraperManager: b.scraperManager, CephAdmin: b.cephAdmin, CollectNudger: b.cephConnMgr, OperatorInstall: b.installProbe, RGWAdmin: newRGWAdminExecutor(cfg, logger, b.resourceManager, b.typedClient),
			MountMaintenance: mountmaintenance.New(b.typedClient, b.dynamicClient, b.cephAdmin, mountmaintenance.Config{Enabled: cfg.MountMaintenanceEnabled, Namespace: cfg.PodNamespace, PodName: cfg.PodName, Identity: cfg.API.ClientID, Logger: logging.Component(logger, "mount_maintenance")}),
			NodeMaintenance:  b.newNodeMaintenance(),
			TelemetryExport:  b.exporter,
			MirrorPeering:    b.newMirrorPeering(),
			MirrorFailover:   b.newMirrorFailover(),
		},
		b.onShutdownNotification,
	)
	b.commandStream.SetVersionInfo(AppVersion, b.k8sVersion, CephLibRelease)
	logger.Info("Command stream service initialized", "agent_version", AppVersion, "k8s_version", b.k8sVersion, "ceph_lib_release", CephLibRelease)
	// Each stream open reports the version current at that moment.
	versionRefresher := newKubernetesVersionRefresher(logger, b.typedClient, b.k8sVersion, func(version string) {
		b.commandStream.SetVersionInfo(AppVersion, version, CephLibRelease)
	})
	b.orchestrator.Register(lifecycle.NewLoopComponent("kubernetes_version_refresher", versionRefresher.run, nil))
	// The REST mapper answers without it; the refresh only rediscovers the
	// API every 5 minutes.
	b.orchestrator.Register(lifecycle.NewLoopComponent("mapper_refresh", b.mapper.RefreshPeriodically, nil))

	// Node-fs collector: streams per-node root-fs available/capacity from the kubelet
	// Summary API (statvfs f_bavail — the same basis as Ceph's MON_DISK_LOW) over the
	// command stream. Registered here (after the stream service exists) so it sends on
	// the telemetry lane the scraper shares. Until the stream first connects the lane
	// fills and each new batch evicts the oldest (telemetry/queue_full); after that the
	// lane keeps draining, and a batch sent while the stream reconnects is given up
	// (telemetry/send_failed).
	b.telemetry.Register(nodefs.NewCollector(
		logging.Component(logger, "nodefs_collector"),
		b.typedClient, b.kubeletClient, b.commandStream.SendTelemetry,
	))

	// Workload performance sampler (docs/specs/workload-performance.md): every 30 s
	// it reads the managers' RBD and CephFS perf reports of each Ceph namespace
	// through the collector's connection and ships the busiest consumers on the
	// same telemetry lane. A telemetry producer, so it stops before the command
	// stream; off (workloadPerformance.enabled=false) it sends no Ceph command.
	b.telemetry.Register(workloadperf.New(ceph.NewWorkloadPerfSource(b.cephConnMgr, b.cephCollector), b.commandStream.SendTelemetry,
		workloadperf.Config{Enabled: cfg.CephWorkloadPerfEnabled, Logger: logging.Component(logger, "workload_perf_sampler")}))

	// Initialize ConnectionMonitor for ordered reboot logic
	b.connectionMon = connection.NewConnectionMonitor(logger, cfg.ConnectionMonitor, b.errorHandler, b.metricsCollector)
	logger.Info("Connection monitor initialized")
}

// assemble creates the Agent from the built parts, builds the report stream
// service and pod-log shipping, which need the Agent, and wires everything
// before anything starts.
func (b *agentBuild) assemble() *Agent {
	cfg, logger := b.cfg, b.logger
	agent := &Agent{
		dependencies: b.deps,
		config:       cfg, logger: logger, tokenManager: b.tokenManager, apiClient: b.apiClient,
		resourceManager:      b.resourceManager,
		commandStreamService: b.commandStream, typedClient: b.typedClient, errorHandler: b.errorHandler,
		metricsCollector: b.metricsCollector,
		orchestrator:     b.orchestrator,
		cephConnMgr:      b.cephConnMgr, cephAutoCollector: b.autoCollector,
		telemetryProducers: b.telemetry,
		connectionMonitor:  b.connectionMon,
		readiness:          b.healthService,
	}
	b.agent = agent
	agent.cephStack = newCephStack(logger, b.cephConnMgr, b.autoCollector, agent.runCephChangeListener)

	// The report stream's service, with its discoverer, on the same
	// connection. Its context is the run's: Shutdown cancels it.
	agent.eventReportingService = reporting.NewService(
		logger.WithGroup("event_reporting"),
		b.resourceManager,
		b.agentCommandClient,
		agent.serviceContext(),
		cfg,
		b.errorHandler,
		reporting.ServiceDependencies{
			Metrics: b.metricsCollector,
			// Post-reconnect RADOS resync: the agent owns the single Ceph
			// stack; the service only asks it for a full re-emit when queued
			// events may have been dropped around a disconnect.
			RadosResync: b.autoCollector.ForceFullRescan,
			RadosNudge:  b.autoCollector.CollectNow,
			PGConfirm:   b.autoCollector.AcceptPGConfirmations,
			Fatal:       agent.onReportingFatal,
		},
	)
	// Pod-log shipping, over the same connection.
	if cfg.Logs.Enabled {
		agent.logtailService = logtail.NewService(logger, cfg.Logs, b.typedClient, agent.logtailNamespaces, b.agentCommandClient)
		agent.logtailService.SetExport(b.exporter.OfferLogs)
	}
	// What reads or drives the services, wired before anything starts. The
	// connection monitor's health check is the one writer of its stream
	// states: it reads both services, and nothing pushes state to it.
	b.connectionMon.SetServices(b.commandStream, agent.eventReportingService)
	b.connectionMon.SetRebootCallback(agent.onConnectionMonitorReboot)
	agent.wireCommandStreamCallbacks()

	// Registered last because the stream checker needs the Agent itself.
	for _, checker := range readinessCheckers(agent, b.apiClient, b.tokenManager, b.typedClient,
		scraperHealthChecker{manager: b.scraperManager}, cfg.HealthChecks, cephHealthChecker{checker: b.cephCollector.Connectivity()}) {
		b.healthService.RegisterChecker(checker)
	}
	return agent
}

// onShutdownNotification is the API shutdown notification the command stream
// was built with: an ordered restart through the Agent assemble creates.
func (b *agentBuild) onShutdownNotification(reason string) { b.agent.onAPIShutdownNotification(reason) }

// readinessCheckers is the readiness gate, as agent-connection.md
// (Connected) lists it: the API transport, the token, the Kubernetes API and
// both streams can make the agent NotReady; the scraper, memory, goroutines
// and Ceph connectivity only degrade, which keeps it Ready (OD-P5). A result
// older than three health cycles counts as unhealthy whatever its checker.
func readinessCheckers(agent *Agent, apiClient *saas.Client, tokens auth.TokenStatus, typedClient kubernetes.Interface,
	scraper scraperHealthChecker, hc config.HealthCheckConfig, cephConnectivity cephHealthChecker) []health.HealthChecker {
	return []health.HealthChecker{
		health.NewAPIHealthChecker(apiClient),
		// Readiness reads the cached token and never requests one.
		health.NewTokenManagerHealthChecker(tokens),
		health.NewKubernetesHealthChecker(typedClient),
		streamHealthChecker{agent: agent},
		scraper,
		health.NewMemoryHealthChecker(int64(hc.MemoryWarningThresholdMB), int64(hc.MemoryCriticalThresholdMB)),
		health.NewGoroutineHealthChecker(hc.GoroutineWarningThreshold, hc.GoroutineCriticalThreshold),
		// Degraded-only, so an agent on a cluster without Ceph, or while Ceph
		// is still converging, never gets stuck NotReady.
		cephConnectivity,
	}
}

// streamHealthChecker reports whether the two agent→API gRPC streams are
// actually up.
//
// api_connectivity only reads the ClientConn state, which stays Ready — the
// CommandStream heartbeat keeps it alive — even when ReportChanges is down
// and its reconnector has spaced its retries to 5 minutes. The pod then
// reported 1/1, /health said healthy and the UI showed the agent online while
// not a single resource was being reported. NotReady is expected during startup;
// startup/liveness probes use process health, independently of dependencies.
type streamHealthChecker struct{ agent *Agent }

func (s streamHealthChecker) GetName() string { return "api_streams" }

func (s streamHealthChecker) CheckHealth(_ context.Context) health.ComponentHealth {
	cmdUp := s.agent.commandStreamService.IsHealthy()
	rep := s.agent.eventReportingService
	repUp := rep.IsHealthy()

	h := health.ComponentHealth{
		Details: map[string]interface{}{
			"command_stream":     cmdUp,
			"report_changes":     repUp,
			"report_persistence": rep.ReportState(),
		},
	}
	h.Status, h.Message = streamReadiness(cmdUp, repUp)
	return h
}

// streamReadiness is the stream checker's decision: healthy only with both
// streams healthy (agent-connection criterion 17). With one stream up the
// agent is not ready: a pod reporting 1/1 while ReportChanges is down shows
// an agent online that reports nothing.
func streamReadiness(cmdUp, repUp bool) (health.HealthStatus, string) {
	if cmdUp && repUp {
		return health.HealthStatusHealthy, "Command stream and report-changes stream are healthy"
	}
	return health.HealthStatusUnhealthy, fmt.Sprintf("stream(s) not healthy: command_stream=%t, report_changes=%t", cmdUp, repUp)
}

func (a *Agent) Shutdown(ctx context.Context) (err error) {
	previousErr, shouldRun := a.beginShutdown(ctx)
	if !shouldRun {
		return previousErr
	}
	defer func() { a.finishShutdown(err) }()

	start := time.Now()
	a.logger.Info("Initiating graceful shutdown of all agent components")
	// Same rationale as Run's recover: swallowing the panic and returning the
	// zero value made the graceful path report "Agent shut down gracefully" and
	// exit 0 while everything after the panic point (Ceph stop, stream stop,
	// apiClient.Close, token manager) was skipped. Record it AND surface it.
	defer func() {
		if r := recover(); r != nil {
			a.errorHandler.HandlePanic(ctx, r, "agent", "shutdown")
			err = fmt.Errorf("shutdown panic: %v", r)
		}
	}()

	// Ensure we have a deadline for the entire shutdown sequence
	overallCtx, cancel := a.shutdownContext(ctx)
	defer cancel()

	// End both API streams while their readers still run (a signal or an exit
	// request already did, before cancelling the run). Then cancel the service
	// context, which stops the independent producers and the reboot monitor
	// before the phases drain commands. A run that failed arrives here with
	// the service context still alive.
	a.endAPIStreams(overallCtx)
	a.cancelServices()
	stopErr := a.stopPhases(overallCtx)
	dur := time.Since(start)
	if stopErr != nil {
		a.logger.Error("Shutdown completed with errors", "errors", []error{stopErr}, "duration", dur.String())
		return fmt.Errorf("shutdown errors: %w", stopErr)
	}

	a.logger.Info("Agent shutdown completed successfully", "duration", dur.String())
	return nil
}

func (a *Agent) beginShutdown(ctx context.Context) (error, bool) {
	// runMain is the one caller in production. Only the first caller performs
	// shutdown; a later one waits for its result.
	a.shutdownMu.Lock()
	if !a.shuttingDown {
		a.shuttingDown = true
		a.shutdownDone = make(chan struct{})
		// No service start is admitted from here on.
		a.starts.Close()
		a.shutdownMu.Unlock()
		return nil, true
	}
	done := a.shutdownDone
	a.shutdownMu.Unlock()
	select {
	case <-done:
		a.shutdownMu.Lock()
		result := a.shutdownErr
		a.shutdownMu.Unlock()
		return result, false
	case <-ctx.Done():
		return ctx.Err(), false
	}
}

func (a *Agent) finishShutdown(err error) {
	a.shutdownMu.Lock()
	a.shutdownErr = err
	close(a.shutdownDone)
	a.shutdownMu.Unlock()
}

func (a *Agent) shutdownContext(ctx context.Context) (context.Context, context.CancelFunc) {
	if _, hasDeadline := ctx.Deadline(); hasDeadline {
		return ctx, func() { /* The caller owns contexts that already have a deadline. */ }
	}
	return context.WithTimeout(ctx, a.config.ShutdownTimeout)
}

// apiStreamsEndTimeout bounds how long the ordered shutdown waits for the API
// to answer the half-close of its streams before it resets what is left. On a
// signal or a requested exit it comes before shutdown_timeout starts; with the
// trace flush it stays inside the pod's grace period (shutdown_timeout + 10s).
const apiStreamsEndTimeout = 3 * time.Second

// endAPIStreams ends the command stream, then the report stream, each with a
// half-close the API answers before the next one starts (streamutil
// Manager.End), and before anything cancels them. The API gives this
// process's identity lease up only on that end, once neither stream is
// registered, so the replacement is admitted at once; a reset or a lost
// connection leaves the lease to run out (agent-connection criterion 12). It
// takes at most apiStreamsEndTimeout; a later call waits for the first.
func (a *Agent) endAPIStreams(ctx context.Context) {
	ctx, cancel := context.WithTimeout(ctx, apiStreamsEndTimeout)
	defer cancel()
	if a.commandStreamService != nil {
		a.commandStreamService.EndStream(ctx)
	}
	if a.eventReportingService != nil {
		a.eventReportingService.EndStream(ctx)
	}
}

func (a *Agent) stopPhases(ctx context.Context) error {
	return lifecycle.StopPhases(ctx, a.shutdownPhases()...)
}

// shutdownPhases is the ordered shutdown's phase list, in the order of
// docs/specs/agent-lifecycle.md ("Ordered shutdown"), which gives the reason
// for each edge. Shutdown has already cancelled the service context, so every
// phase only joins work that was cancelled at its start.
func (a *Agent) shutdownPhases() []lifecycle.StopPhase {
	return []lifecycle.StopPhase{
		{Name: "service_start_tasks", Stop: func(ctx context.Context) error {
			if err := a.starts.Wait(ctx); err != nil {
				return fmt.Errorf("service start tasks still draining: %w", err)
			}
			return nil
		}},
		{Name: "logtail", Stop: a.stopLogTail},
		{Name: "connection_monitor", Stop: func(ctx context.Context) error {
			if a.connectionMonitor != nil {
				return a.connectionMonitor.StopContext(ctx)
			}
			return nil
		}},
		{Name: "telemetry_producers", Stop: func(ctx context.Context) error {
			if a.telemetryProducers != nil {
				return a.telemetryProducers.StopAll(ctx)
			}
			return nil
		}},
		{Name: "command_stream", Stop: func(ctx context.Context) error {
			if a.commandStreamService != nil {
				return a.commandStreamService.StopContext(ctx)
			}
			return nil
		}},
		{Name: "diagnostics", Stop: func(ctx context.Context) error {
			if a.orchestrator != nil {
				return a.orchestrator.StopAll(ctx)
			}
			return nil
		}},
		{Name: "ceph", Stop: func(ctx context.Context) error {
			if a.cephStack != nil {
				return a.cephStack.StopAll(ctx)
			}
			return nil
		}},
		{Name: "reporting", Stop: func(ctx context.Context) error {
			if a.eventReportingService != nil {
				return a.eventReportingService.StopContext(ctx)
			}
			return nil
		}},
		{Name: "connections", Stop: a.stopConnections},
	}
}

func (a *Agent) stopConnections(ctx context.Context) error {
	if a.apiClient != nil {
		a.apiClient.Close()
	}
	if a.tokenManager != nil {
		return a.tokenManager.StopContext(ctx)
	}
	return nil
}

// stopLogTail stops the pod-log shipping goroutine and waits for it within
// ctx; past it the goroutine stays owned, and a later stop joins it. Nil when
// it never started.
func (a *Agent) stopLogTail(ctx context.Context) error {
	if a.logtailRun.Running() {
		a.logger.Info("Stopping pod-log shipping")
	}
	return a.logtailRun.Stop(ctx)
}

// cephHealthChecker adapts the Ceph connectivity readings to the health.HealthChecker
// interface for the readiness aggregate. Ceph is a degraded-only signal: it is
// never reported as unhealthy, so readiness is never blocked by the absence of
// Ceph (a cluster may legitimately have none yet) — it only annotates /health.
// It reads only their snapshot (the state collector's *ceph.CephConnectivity
// in production).
type cephHealthChecker struct {
	checker interface {
		Snapshot() ceph.ConnectivitySnapshot
	}
}

func (c cephHealthChecker) GetName() string { return "ceph_connectivity" }

func (c cephHealthChecker) CheckHealth(_ context.Context) health.ComponentHealth {
	snap := c.checker.Snapshot()
	var h health.ComponentHealth
	switch {
	case snap.Monitored == 0:
		h.Status = health.HealthStatusHealthy
		h.Message = "No Ceph namespaces to monitor"
	case snap.Connected > 0:
		h.Status = health.HealthStatusHealthy
		h.Message = fmt.Sprintf("%d/%d Ceph namespace(s) reachable", snap.Connected, snap.Monitored)
	default:
		// Namespaces exist but none are reachable yet. Degraded keeps the pod
		// Ready (readiness passes on healthy OR degraded) while flagging the issue.
		h.Status = health.HealthStatusDegraded
		h.Message = fmt.Sprintf("0/%d Ceph namespace(s) reachable", snap.Monitored)
	}
	h.Details = map[string]interface{}{
		"monitored": snap.Monitored,
		"connected": snap.Connected,
	}
	return h
}
