package eventbased

import (
	"context"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/discover/core"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kube"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/logging"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/agentwire"

	"github.com/prometheus/client_golang/prometheus"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
)

const (
	rookCephAPIGroup      = "ceph.rook.io"
	snapshotAPIGroup      = "snapshot.storage.k8s.io"
	groupSnapshotAPIGroup = "groupsnapshot.storage.k8s.io"
	cephCSIAPIGroup       = "csi.ceph.io"
	objectBucketAPIGroup  = "objectbucket.io"
	objectStorageAPIGroup = "objectstorage.k8s.io"
)

// maxChangeBufferSlots caps the discoverer's change buffer whatever
// discovery.change_buffer_size says: eight full-scan batches already hold
// about 32 MiB of JSON.
const maxChangeBufferSlots = 8

type EventBasedCephDiscoverer struct {
	resourceManager kube.ResourceObserver
	logger          *slog.Logger
	changeChannel   chan *core.ChangeSet
	// scanBytes bounds the encoded bytes of the full-scan sets in
	// changeChannel and in the hands of its consumer, which releases each set
	// (core.ChangeSet.Release) once it no longer keeps it.
	scanBytes *core.ByteBudget
	// scope is what the full scans published for the event scan, the
	// workload watchers, the watch path and logtail (scanScope): written by
	// the full-scan goroutine and, for single claims, by the watch path, read
	// lock-free by the others.
	scope atomic.Pointer[scanScope]
	// claims journals the watch path's claim changes while a scan runs.
	claims claimJournal
	// cephCRStates holds, per Ceph CR UID, the state whose change queues a
	// full scan (observeCephCR). Written by the CR watchers and the scan's
	// listing, so it is guarded by cephCRMu.
	cephCRMu     sync.Mutex
	cephCRStates map[types.UID]cephCRState
	cephCRList   *cephCRListing // active kind of the full-scan goroutine
	// Guards changeChannel against the close in Stop(). External senders
	// (NotifyResourcePatched) run on arbitrary goroutines that wg.Wait() cannot
	// await, so they take changeMu.RLock and skip once changeClosed is set;
	// Stop takes the write lock before closing. The discoverer's own goroutines
	// are awaited via wg instead.
	changeMu     sync.RWMutex
	changeClosed bool
	// running is atomic because NotifyResourcePatched reads it from arbitrary
	// goroutines without holding d.mutex (Start/Stop write it under d.mutex).
	running atomic.Bool
	// stopped marks a discoverer that has been Stop()ped. It is single-use: Stop
	// closes changeChannel and stops the tickers, none of which Start recreates,
	// and the changeChannel consumer (GetChanges) holds the old channel — so a
	// restart would silently never scan. Start rejects it instead.
	stopped           bool
	mutex             sync.Mutex
	wg                sync.WaitGroup
	fullScanTicker    *time.Ticker
	fullScanInterval  time.Duration
	watchInitialDelay time.Duration
	watchMaxDelay     time.Duration
	eventSendTimeout  time.Duration
	// runCtx is the discoverer's run, from Start to Stop: every goroutine it
	// starts ends with it, and a send to the change buffer it cancels counts
	// as dropped while stopping. Start sets it before running, and only a
	// Start that failed sets it again.
	runCtx    context.Context
	runCancel context.CancelFunc
	// unsetQueueDepth retires this discoverer's change channel as the source
	// of cefiro_storage_agent_discover_queue_depth (startPeriodicWorkers).
	unsetQueueDepth func()
	// fullScanTrigger is a buffered (size 1) channel that signals runPeriodicFullScans
	// to execute an immediate scan. Senders use a non-blocking send so that rapid
	// bursts of watch events collapse into a single queued scan.
	fullScanTrigger chan struct{}
	// eventScanMinGap floors the spacing between consecutive full scans
	// (trailing-edge, see runPeriodicFullScans). 0 = defaultEventScanMinGap;
	// tests shorten it.
	eventScanMinGap time.Duration
	// stopTimeout bounds Stop's wait for the discoverer's goroutines.
	// 0 = defaultStopTimeout; tests shorten it.
	stopTimeout   time.Duration
	eventDelivery map[string]map[string]time.Time
	// workloadWatchCancels holds one cancel func per tracked namespace whose
	// Pod/Deployment/DaemonSet watchers are running (ensureWorkloadWatchers).
	workloadWatchMu      sync.Mutex
	workloadWatchCancels map[string]context.CancelFunc
	// fullScanTimeout is the scan's read budget (discovery.full_scan_timeout).
	// Full-scan sends wait until it ends.
	fullScanTimeout time.Duration
	// listingVersions holds the resourceVersion of the latest complete scan
	// listing per collection, so a watcher's first connection can resume from
	// it instead of from "now" (watch_resume.go).
	listingMu       sync.Mutex
	listingVersions map[listingKey]string
}

func NewEventBasedCephDiscoverer(rm kube.ResourceObserver, logger *slog.Logger, cfg config.DiscoveryConfig) *EventBasedCephDiscoverer {
	baseLogger := logging.Component(logger, "event_based_ceph_discoverer")
	core.EnsureMetricsRegistered(prometheus.DefaultRegisterer)

	// The configuration owns the defaults: a loaded section has no 0 left,
	// and one built by hand takes the declared ones.
	cfg = cfg.WithDefaults()
	buf := cfg.ChangeBufferSize
	// The slots bound the number of sets; the bytes that full-scan batches
	// keep in them are bounded by scanBytes (fullScanRetainedBytes). A larger
	// setting still sizes the report queue and the Ceph collector, so it is
	// accepted, and the cap is said once here instead of applying silently.
	if buf > maxChangeBufferSlots {
		baseLogger.Warn("AGENT_DISCOVERY_CHANGE_BUFFER_SIZE is above the discoverer's cap: the discoverer keeps at most 8 change sets, "+
			"the report queue and the Ceph collector use the configured size",
			"configured", buf, "discoverer_slots", maxChangeBufferSlots)
		buf = maxChangeBufferSlots
	}

	return &EventBasedCephDiscoverer{
		resourceManager:   rm,
		logger:            baseLogger,
		changeChannel:     make(chan *core.ChangeSet, buf),
		scanBytes:         core.NewByteBudget(fullScanRetainedBytes),
		fullScanTicker:    nil, // created on Start
		fullScanInterval:  cfg.FullScanInterval,
		watchInitialDelay: cfg.WatchInitialDelay,
		watchMaxDelay:     cfg.WatchMaxDelay,
		eventSendTimeout:  cfg.EventSendTimeout,
		fullScanTimeout:   cfg.FullScanTimeout,
		fullScanTrigger:   make(chan struct{}, 1),
	}
}

func (d *EventBasedCephDiscoverer) Start(ctx context.Context) error {
	d.mutex.Lock()
	defer d.mutex.Unlock()

	if d.running.Load() {
		return fmt.Errorf("discoverer is already running")
	}
	if d.stopped {
		// Single-use contract: Stop() tore down channels/tickers that Start does
		// not recreate, so a restart would panic-send on a closed changeChannel.
		// Fail loudly; callers must build a fresh discoverer (the reporting
		// service already does on reconnect).
		return fmt.Errorf("discoverer has been stopped and is single-use; create a new instance")
	}

	d.logger.Info("Starting event-based discoverer")
	runCtx, runCancel := context.WithCancel(ctx)
	d.runCtx, d.runCancel = runCtx, runCancel
	started := false
	defer func() { d.rollbackFailedStart(started) }()
	d.ensureScanTickers()

	d.logger.Info("Performing initial scan...")
	if err := d.streamingFullScan(runCtx, true); err != nil {
		return fmt.Errorf("error in initial scan: %w", err)
	}

	d.startWatchers(runCtx)
	d.startPeriodicWorkers()
	d.running.Store(true)
	started = true
	d.logger.Info("Event-based discoverer started")
	return nil
}

func (d *EventBasedCephDiscoverer) rollbackFailedStart(started bool) {
	if started {
		return
	}
	d.runCancel()
	if d.fullScanTicker != nil {
		d.fullScanTicker.Stop()
		d.fullScanTicker = nil
	}
	d.wg.Wait()
	d.workloadWatchMu.Lock()
	d.workloadWatchCancels = nil
	d.workloadWatchMu.Unlock()
}

func (d *EventBasedCephDiscoverer) ensureScanTickers() {
	if d.fullScanTicker == nil {
		d.fullScanTicker = time.NewTicker(d.fullScanInterval)
	}
}

func (d *EventBasedCephDiscoverer) startPeriodicWorkers() {
	changes := d.changeChannel
	d.unsetQueueDepth = core.SetQueueDepthSource(func() int { return len(changes) })
	d.wg.Add(2)
	go func() { defer d.wg.Done(); d.runPeriodicFullScans(d.runCtx) }()
	go func() { defer d.wg.Done(); d.runPeriodicEventScan(d.runCtx) }()
}

func (d *EventBasedCephDiscoverer) Stop() {
	d.mutex.Lock()
	defer d.mutex.Unlock()

	if !d.running.Load() {
		return
	}
	// Mark single-use: this discoverer can never be Start()ed again (see Start).
	d.stopped = true

	d.logger.Info("Stopping event-based discoverer")
	if d.runCancel != nil {
		d.runCancel()
	}

	if d.fullScanTicker != nil {
		d.fullScanTicker.Stop()
	}
	if d.unsetQueueDepth != nil {
		d.unsetQueueDepth()
	}

	// Every goroutine, the watchers included, ends with runCtx: a watcher
	// stops its watch on the way out (serveWatch). The wait is bounded, since
	// Stop holds d.mutex and shutdown calls it with no budget of its own.
	joined := d.joinGoroutines()

	// With every in-process sender gone (wg), take the write lock to fence out
	// any in-flight external send (NotifyResourcePatched) before closing. A
	// goroutine that outlived the wait could still send, and a send on a
	// closed channel panics: the channel is then left open (and unread).
	d.changeMu.Lock()
	d.changeClosed = true
	if joined {
		close(d.changeChannel)
	}
	d.changeMu.Unlock()

	d.running.Store(false)
	d.logger.Info("Event-based discoverer stopped")
}

// defaultStopTimeout is how long Stop waits for the discoverer's goroutines.
// Each of them honours the run context (watch calls, sends and page walks), so
// they end in seconds; a bound longer than a Kubernetes request timeout only
// ever fires for a goroutine that ignores it.
const defaultStopTimeout = 30 * time.Second

// joinGoroutines waits for the discoverer's goroutines to end and reports
// whether they all did within the stop timeout; when not, it logs the leak.
func (d *EventBasedCephDiscoverer) joinGoroutines() bool {
	done := make(chan struct{})
	go func() { d.wg.Wait(); close(done) }()
	limit := d.stopTimeout
	if limit <= 0 {
		limit = defaultStopTimeout
	}
	timer := time.NewTimer(limit)
	defer timer.Stop()
	select {
	case <-done:
		return true
	case <-timer.C:
		d.logger.Error("Event-based discoverer goroutines did not end after stop; the change channel is left open", "timeout", limit)
		return false
	}
}

func (d *EventBasedCephDiscoverer) GetChanges() <-chan *core.ChangeSet {
	return d.changeChannel
}

// watchTarget is one static resource watcher, across every namespace: a GVK
// and the optional scoping selectors.
type watchTarget struct {
	gvk           schema.GroupVersionKind
	labelSelector string
	fieldSelector string
}

// watchTargets is every static resource watcher: one per scannedKinds entry,
// then the operator ConfigMap, the ceph-csi-operator CRs and the operator
// Deployments. The per-namespace workload watchers (workloadWatchGVKs) are
// started later, once a scan has published the namespaces.
func watchTargets() []watchTarget {
	resources := make([]watchTarget, 0, len(scannedKinds)+len(csiKinds)+8)
	// Same GVKs as the full scan; each watcher no-ops when its CRD is absent.
	// The group kinds pin v1beta2 (the CRD's storage version, and what the
	// server reports as preferred): reading the deprecated v1beta1 made the
	// apiserver emit a deprecation warning on EVERY scan. On a cluster that
	// only serves v1beta1 the mapper falls back to it (mapper.go RESTMapping
	// retries without a version, which yields the preferred served one).
	// VolumeSnapshotContent is cluster-scoped; watched so snapshotHandle/orphan
	// correlation stays fresh between full scans (no-ops when the CRD is absent).
	for _, gvk := range scannedKinds {
		resources = append(resources, watchTarget{gvk: gvk})
	}
	// PersistentVolume and Namespace are intentionally NOT watched (or
	// full-scanned, see runFullScan): the API never persists them — PV is
	// unregistered in the resource registry and Namespace is a nil-handler
	// skip — and live lookups go through direct agent commands instead.
	// Streaming them cluster-wide was pure noise. Node is watched with the
	// scanned kinds, reduced to its maintenance fields (enrichData).
	//
	// The ConfigMap watch targets exactly the one CM by name (matching the full
	// scan's scanRookConfigMaps). A field selector — not a label selector —
	// because upstream Rook's rook-ceph-operator-config (from `kubectl apply -f
	// operator.yaml`) carries no labels; only Helm/bundle installs match
	// operator=rook,storage-backend=ceph. Selecting by name covers every install
	// method, matches exactly one object, and avoids streaming every ConfigMap in
	// the customer cluster to the SaaS.
	resources = append(resources, watchTarget{gvk: configMapGVK, fieldSelector: operatorConfigSelector})
	// The ceph-csi-operator's CRs (csiKinds), persisted by the full scan as
	// CephConnection/ClientProfile/CSIDriver/CSIOperatorConfig. Watching them
	// makes deletions instant (handleResourceDeletion re-tags Driver/
	// OperatorConfig via storedKind); Add/Modify just trigger a full scan so
	// the scan's enrichment (cluster attribution, driver health) stays the
	// single write path. When the operator isn't installed the watcher's
	// CRDNotFound retry loop polls quietly at the max backoff.
	for _, k := range csiKinds {
		resources = append(resources, watchTarget{gvk: k.gvk})
	}
	resources = append(resources, []watchTarget{
		// The Rook operator Deployment watchers are appended below, one per label
		// variant in the shared rookOperatorSelectors list.
		//
		// Watch the standalone ceph-csi-operator controller-manager Deployment so
		// CSI install/delete is detected immediately. Same as the Rook operator
		// watchers, one per label variant (scanCSIOperators, fullscan.go); a
		// Deployment event emits no row of its own and triggers a full scan,
		// which re-detects both the Rook operator AND the CSI operator.
		{gvk: deploymentGVK, labelSelector: "app.kubernetes.io/name=ceph-csi-operator"},
		{gvk: deploymentGVK, labelSelector: "app.kubernetes.io/part-of=ceph-csi-operator"},
		// Cefiro's own bundle (assets-csi, rendered with fullnameOverride=ceph-csi)
		// labels the controller-manager name=ceph-csi + instance=ceph-csi-operator —
		// neither variant above matches it, so its delete produced no watch DELETED
		// (no tombstone, phantom row until the stale sweep).
		{gvk: deploymentGVK, labelSelector: "app.kubernetes.io/instance=ceph-csi-operator"},
		// NOT control-plane=controller-manager: that generic kubebuilder label
		// matches every operator's manager (cert-manager, etc.), and since any
		// Deployment event triggers a full scan (service_events.go), it caused a
		// full-scan storm on unrelated churn. The full scan detects the CSI operator
		// by name anyway (scanCSIOperators), so an oddly-labeled install is still
		// picked up on the next periodic cycle.
	}...)
	// Watch the Rook operator Deployment so that operator install/delete is
	// detected immediately rather than waiting for the next periodic full scan.
	// K8s label selectors cannot express OR, so one watcher per variant — read
	// from the same list operatorKind (the scan's and the event path's
	// classification) uses, so the paths can never diverge. Events for this
	// kind emit no row of their own and trigger an immediate full scan.
	for _, sel := range rookOperatorSelectors {
		resources = append(resources, watchTarget{gvk: deploymentGVK, labelSelector: sel})
	}
	return resources
}

func (d *EventBasedCephDiscoverer) startWatchers(ctx context.Context) {
	for _, resource := range watchTargets() {
		d.logger.Info("Starting resource watcher", "kind", storedKind(resource.gvk), "labelSelector", resource.labelSelector, "fieldSelector", resource.fieldSelector)
		d.wg.Add(1)
		go d.startResourceWatcher(ctx, resource.gvk, "", resource.labelSelector, resource.fieldSelector)
	}
}

// TriggerFullScan queues an immediate full scan (non-blocking) by sending on
// the fullScanTrigger channel. The channel is buffered (size 1) so that rapid
// bursts of watch events collapse into a single pending scan rather than
// flooding runPeriodicFullScans. The reporting service calls it after a stream
// reconnect, so the API gets a fresh complete cycle right away instead of
// waiting for the periodic interval.
func (d *EventBasedCephDiscoverer) TriggerFullScan() {
	select {
	case d.fullScanTrigger <- struct{}{}:
		d.logger.Debug("Immediate full scan triggered by resource change")
	default:
		// A scan is already queued; nothing more to do.
	}
}

// TriggerRequestedFullScan queues a scan only while this instance is running.
func (d *EventBasedCephDiscoverer) TriggerRequestedFullScan() bool {
	if d == nil || !d.running.Load() {
		return false
	}
	d.TriggerFullScan()
	return true
}

// deletedByUpdate reports whether an update response names an object the
// update itself deleted. The apiserver deletes an object during an update when
// it is marked for deletion, its deletion grace period is absent or 0, and the
// update leaves no finalizer; it still answers with that final body. A Pod in
// its grace period has none of its finalizers left either, yet still exists.
func deletedByUpdate(obj *unstructured.Unstructured) bool {
	if obj.GetDeletionTimestamp() == nil || len(obj.GetFinalizers()) != 0 {
		return false
	}
	grace := obj.GetDeletionGracePeriodSeconds()
	return grace == nil || *grace == 0
}

// NotifyResourcePatched allows external components (e.g., command handlers) to immediately emit
// an update event for a resource that was just modified by the agent.
// It returns true if the change was handled (queued for reporting, a full scan
// queued, or nothing the API persists); false otherwise (e.g., service not running).
func (d *EventBasedCephDiscoverer) NotifyResourcePatched(gvk schema.GroupVersionKind, obj *unstructured.Unstructured) bool {
	if d == nil || !d.running.Load() || obj == nil {
		return false
	}

	// The ceph-csi-operator CRs are stored under re-tagged kinds and enriched
	// by the full scan (cluster attribution, driver health). Mirror the watch
	// path: re-scan instead of echoing "Driver"/"OperatorConfig", which the
	// API registers under no processor.
	if gvk.Group == cephCSIAPIGroup {
		d.TriggerFullScan()
		return true
	}
	// Echo only Kubernetes inventory kinds the API persists. Any other patched
	// kind (PersistentVolume, Namespace, Secret…) would be dropped by the API.
	if spec, ok := agentwire.LookupKind(storedKind(gvk)); !ok || spec.Sources&(agentwire.SourceFullScan|agentwire.SourceWatch) == 0 {
		return true
	}
	// A workload is echoed only when the scan reports it: one of the Rook/Ceph
	// stack in a tracked namespace (docs/specs/agent-data-scope.md). Another
	// team's workload a command wrote is not reported for it.
	if isWorkloadKind(gvk) && (!cephStackWorkload(obj) || !slices.Contains(d.getRookNamespaces(), obj.GetNamespace())) {
		return true
	}
	// A claim or snapshot is echoed only when the scan would report it: one
	// known Ceph-backed (agent-data-scope criterion 8). One whose class is
	// not known yet queues the scan that decides it.
	if scopedClaimKind(gvk.Kind) {
		switch d.claimBacking(gvk.Kind, obj.Object) {
		case backingUndecided:
			d.TriggerFullScan()
			return true
		case backingOther:
			return true
		}
	}
	// The same for mirroring failover's kinds: echoed only when the scan would
	// report the object (the agent creates replications and fences itself).
	if failoverScopedKind(gvk.Kind) {
		switch in, decided := d.getFailoverScope().decide(gvk.Kind, obj.Object); {
		case !decided:
			d.TriggerFullScan()
			return true
		case !in:
			return true
		}
	}
	// The one ConfigMap the scan reports is the operator's: a command that
	// patched another is not echoed (agent-data-scope criterion 9).
	if gvk == configMapGVK && obj.GetName() != operatorConfigName {
		return true
	}
	// A patch that removes the last finalizer of an object already marked for
	// deletion deletes it within the same request, and Kubernetes still
	// answers with the final body. That object is gone. The API upserts a
	// command change unguarded and lets it clear the deletion's tombstone, so
	// echoing it would bring back a ghost row the watch's DELETED had just
	// removed. Queue the reconciling scan instead, as a watch deletion does.
	if deletedByUpdate(obj) {
		d.TriggerFullScan()
		return true
	}

	// Carry the patched object's full data, exactly like processResourceEvent /
	// runFullScan. Emitting an empty-data Updated change here is destructive: the
	// API upsert merges the incoming document over the stored row (resourcemerge),
	// so an empty body collapses the resource's data down to the preserved
	// _cefiro/status subtrees — wiping spec/metadata from the UI until the next
	// full scan, and dropping the very status update this call exists to deliver.
	// Go through the SHARED enrichment, not a hand-rolled copy: enrichData also
	// runs stripDataNoise, and fullscan.go documents why the document must be
	// byte-identical whichever path shipped it — an asymmetric strip makes the
	// scan and this path ping-pong rewrites (and a second WebSocket broadcast)
	// of the same row forever. The object here is the apiserver's PATCH
	// response, which always carries managedFields.
	change := objectChange(gvk.Kind, obj, d.enrichData(obj.Object, nil))
	cs := &core.ChangeSet{Metadata: core.ChangeMetadata{ScanTime: time.Now(), ScanType: agentwire.ScanCommand, TotalChanges: 1}, Updated: []core.ResourceChange{change}}

	// Hold the read lock for the duration of the send so Stop() cannot close the
	// channel underneath us; bail out if it has already been closed.
	d.changeMu.RLock()
	defer d.changeMu.RUnlock()
	if d.changeClosed {
		return false
	}
	// Drop on stop or timeout to avoid blocking the command path, counted like
	// a dropped watch change; a dropped echo queues the reconciling scan, as a
	// dropped watch change does.
	// running was set after runCtx (Start), so runCtx is this run's.
	if !d.sendEvent(d.runCtx, cs, core.ChangeTypeUpdated, "command echo", core.EventSourceCommand) {
		d.TriggerFullScan()
		return false
	}
	return true
}
