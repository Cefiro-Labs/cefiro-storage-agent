package eventbased

import (
	"context"
	"errors"
	"slices"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/chanutil"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/discover/core"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metrics"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/agentwire"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"
)

// storedKind maps a watched GVK to the kind under which the full scan persists
// it: a ceph-csi-operator CR under its csiKinds entry (Driver→CSIDriver,
// OperatorConfig→CSIOperatorConfig); everything else under the GVK kind.
func storedKind(gvk schema.GroupVersionKind) string {
	for _, k := range csiKinds {
		if k.gvk.GroupKind() == gvk.GroupKind() {
			return k.stored
		}
	}
	return gvk.Kind
}

// isCephCRKind reports whether kind is one of the primary Rook CRs whose
// status Rook rewrites as a heartbeat.
func isCephCRKind(kind string) bool {
	switch kind {
	case "CephCluster", "CephBlockPool", "CephFilesystem", "CephObjectStore":
		return true
	}
	return false
}

// cephCRState is the part of a Ceph CR whose change queues a full scan.
type cephCRState struct {
	kind        string
	generation  int64
	phase       string
	terminating bool
}

func crBaseline(kind string, obj *unstructured.Unstructured) cephCRState {
	phase, _, _ := unstructured.NestedString(obj.Object, "status", "phase")
	return cephCRState{kind: kind, generation: obj.GetGeneration(), phase: phase, terminating: obj.GetDeletionTimestamp() != nil}
}

// The full scan stages a complete kind while its watch continues. Watch events
// win even when they delete an object that a later page still contains.
type cephCRListing struct {
	kind    string
	listed  map[types.UID]cephCRState
	touched map[types.UID]bool // under cephCRMu
}

func (d *EventBasedCephDiscoverer) beginCRListing(kind string) *cephCRListing {
	if !isCephCRKind(kind) {
		return nil
	}
	l := &cephCRListing{kind: kind, listed: map[types.UID]cephCRState{}, touched: map[types.UID]bool{}}
	d.cephCRMu.Lock()
	d.cephCRList = l
	d.cephCRMu.Unlock()
	return l
}

func (d *EventBasedCephDiscoverer) finishCRListing(l *cephCRListing, complete bool) {
	if l == nil {
		return
	}
	d.cephCRMu.Lock()
	defer d.cephCRMu.Unlock()
	if d.cephCRList != l {
		return
	}
	d.cephCRList = nil
	if !complete {
		return
	}
	for uid, state := range d.cephCRStates {
		if state.kind == l.kind && !l.touched[uid] {
			delete(d.cephCRStates, uid)
		}
	}
	if d.cephCRStates == nil {
		d.cephCRStates = map[types.UID]cephCRState{}
	}
	for uid, state := range l.listed {
		if !l.touched[uid] {
			d.cephCRStates[uid] = state
		}
	}
}

// observeCephCR records obj's cephCRState under its UID and reports whether it
// differs from the last one recorded, or none was. The full scan's listing
// records too, so a watcher that resumes from that listing does not take the
// CR's first heartbeat for a change. A watch deletion or a completed relist
// removes entries for objects that disappeared.
func (d *EventBasedCephDiscoverer) observeCephCR(kind string, obj *unstructured.Unstructured) bool {
	state := crBaseline(kind, obj)
	d.cephCRMu.Lock()
	defer d.cephCRMu.Unlock()
	if l := d.cephCRList; l != nil && l.kind == kind {
		l.touched[obj.GetUID()] = true
	}
	if d.cephCRStates == nil {
		d.cephCRStates = map[types.UID]cephCRState{}
	}
	prev, seen := d.cephCRStates[obj.GetUID()]
	d.cephCRStates[obj.GetUID()] = state
	return !seen || prev != state
}

func (d *EventBasedCephDiscoverer) forgetCephCR(kind string, obj *unstructured.Unstructured) {
	d.cephCRMu.Lock()
	defer d.cephCRMu.Unlock()
	if l := d.cephCRList; l != nil && l.kind == kind {
		l.touched[obj.GetUID()] = true
	}
	delete(d.cephCRStates, obj.GetUID())
}

// claimClassFields names, for each storage object kind whose watch events
// consult the published storage classes (a bucket claim's through its bucket
// provisioner, bucketClassKind), its class kind and spec field (storageKinds).
var claimClassFields = func() map[string]struct{ classKind, field string } {
	out := map[string]struct{ classKind, field string }{}
	for _, k := range storageKinds {
		if k.classKind != "" {
			out[k.kind] = struct{ classKind, field string }{k.classKind, k.classField}
		}
	}
	return out
}()

// knownNonCephClaim reports whether obj is a PVC or VolumeSnapshot whose class
// the last published scan saw and found not Ceph-backed. Such an object never
// enters the storage allowlist, so its Added and its deletion queue no scan.
// No published classes, a class the scan did not see (created since, or none
// named) and every other kind answer false: when in doubt, scan.
func (d *EventBasedCephDiscoverer) knownNonCephClaim(kind string, obj map[string]interface{}) bool {
	ref, ok := claimClassFields[kind]
	if !ok {
		return false
	}
	class, _, _ := unstructured.NestedString(obj, "spec", ref.field)
	ceph, seen := d.getStorageClasses()[ref.classKind+"/"+class]
	return seen && !ceph
}

// claimBacking decides a scoped kind's object through the published classes.
func (d *EventBasedCephDiscoverer) claimBacking(kind string, obj map[string]interface{}) claimBacking {
	return backingOfClaim(kind, obj, d.getStorageClasses())
}

// upsertPolicy is what an ADDED or MODIFIED event of a watched kind does
// (watch-events spec criterion 8, scan-cycle criterion 24).
type upsertPolicy int

const (
	// emitRow upserts the object's own row: one ScanType "event" change.
	emitRow upsertPolicy = iota
	// scanOnly queues a full scan and emits nothing. The ceph-csi-operator CRs
	// are enriched by the full scan (cluster-namespace attribution for
	// CephConnection/ClientProfile, plugin-readiness health for Driver CRs),
	// which a per-event upsert with plain enrichData would clobber: keep
	// one enrichment path.
	scanOnly
	// scanOnMaterialChange queues a full scan and emits nothing when the CR
	// was added, its spec or phase changed, or it started terminating: that
	// may change the cluster topology, and the scan re-reports the CR. Rook
	// also rewrites these CRs' .status about every 60 s; queueing a scan for
	// each such heartbeat ran a full scan a minute whatever
	// discovery.full_scan_interval said, and nothing a scan derives (the Rook
	// namespaces, the capacity census) reads that status. A heartbeat
	// therefore emits the row, which keeps the CR's status fresh between
	// scans.
	scanOnMaterialChange
	// emitRowScanNewClaim emits the row and, on ADDED, also queues a scan,
	// except for a claim or snapshot recordClaim can allowlist at once. A
	// just-created PVC/VolumeSnapshot is absent from the last scan's storage
	// allowlist (runFullScan rebuilds it per scan), so the ProvisioningFailed /
	// CreateSnapshotError events that whole scope exists to surface do not
	// ship until the next periodic scan — up to five minutes, exactly the
	// window the user spends staring at a Pending PVC. ADDED only: Modified is
	// where the churn is (a provisioner rewrites .status repeatedly) and would
	// put scans back on a treadmill. A claim of a class the last scan saw as
	// not Ceph-backed never enters the allowlist, so it queues none: a CI
	// cluster creating PVCs all day scanned every 20 s.
	emitRowScanNewClaim
	// emitRowScanNewClass emits the row and, on ADDED (and for an edited
	// VolumeSnapshotClass, snapshotClassEdited), also queues a scan. A
	// watch event decides a claim by the classes the last scan published
	// (agent-data-scope criterion 8), so a claim created before its class
	// stays undecided, and unreported, until a scan publishes the class: up
	// to discovery.full_scan_interval without this one (seen on RKE2,
	// 2026-11-03). ADDED only: what decides a claim (provisioner, driver)
	// cannot change on a class, and classes are seldom added.
	emitRowScanNewClass
	// emitRowFailoverScope is the policy of mirroring failover's five kinds
	// (docs/specs/mirroring-failover.md, criterion 1). The row is emitted only
	// when the published failoverScope says the object belongs to the Ceph-CSI RBD
	// driver; an object it cannot decide yet (a class no scan has seen, or no
	// scan published) ships nothing and, on ADDED, queues the scan that decides
	// it. A new class queues a scan too, as the objects that name it may have
	// been undecided.
	emitRowFailoverScope
	// operatorOrWorkload is the Deployment policy. Operator Deployments are
	// exposed as virtual kinds ("RookOperator"/"CSIOperator", operatorKind,
	// resolved by the full scan's scanRookOperators/scanCSIOperators), so
	// their events queue a full scan that re-detects both operators and emit
	// nothing. Any other Deployment is a first-class "Deployment" workload row
	// only in a tracked namespace, where scanWorkloads reports it and a
	// per-namespace workload watcher (ensureWorkloadWatchers) keeps it fresh:
	// it emits its row. The cluster-wide ceph-csi-operator label watchers also
	// report Deployments elsewhere. No scan reports a row for one, so a row
	// would come and go between these events and the stale sweep: it emits
	// none. A scan may still derive state from it (scanCSIDrivers reads a
	// Driver's plugin readiness in the Driver's namespace, which need not be
	// tracked), so it queues one.
	operatorOrWorkload
)

// deletionPolicy is whether a DELETED that reached the change buffer queues a
// full scan (watch-events spec criteria 3 and 4). Every deletion that was
// dropped there queues one, whatever the policy.
type deletionPolicy int

const (
	// deletionScans: any deletion means cluster state has changed, so it
	// queues a full scan that reconciles the state derived from the object at
	// once, rather than at the next periodic interval.
	deletionScans deletionPolicy = iota
	// deletionScansUnlessNonCephClaim skips the scan for a claim of a class
	// the last scan saw as not Ceph-backed: nothing a scan derives includes
	// it.
	deletionScansUnlessNonCephClaim
	// deletionNoScan: Pods churn by design (rollouts, jobs, evictions), and
	// re-listing the world per deleted pod would put scans back on the
	// continuous treadmill the min gap fixed. The pod's owner workload
	// shrinking is itself a watched Deployment/DaemonSet event, so no
	// reconciliation is lost.
	deletionNoScan
)

// watchEventPolicy is what each event type of one watched kind does.
type watchEventPolicy struct {
	upsert   upsertPolicy
	deletion deletionPolicy
}

// watchEventPolicies is the event policy of every watched kind, by API group
// and kind: the static watchers (watchTargets) and the per-namespace workload
// watchers (workloadWatchGVKs). TestWatchEventPolicyTable holds it to both
// lists and each kind's events to the spec's table. A filtered watch's
// DELETED only queues a scan, whatever its kind (processWatchEvent).
var watchEventPolicies = map[schema.GroupKind]watchEventPolicy{
	{Group: rookCephAPIGroup, Kind: "CephCluster"}:                     {scanOnMaterialChange, deletionScans},
	{Group: rookCephAPIGroup, Kind: "CephBlockPool"}:                   {scanOnMaterialChange, deletionScans},
	{Group: rookCephAPIGroup, Kind: "CephFilesystem"}:                  {scanOnMaterialChange, deletionScans},
	{Group: rookCephAPIGroup, Kind: "CephObjectStore"}:                 {scanOnMaterialChange, deletionScans},
	{Group: "storage.k8s.io", Kind: "StorageClass"}:                    {emitRowScanNewClass, deletionScans},
	{Group: snapshotAPIGroup, Kind: "VolumeSnapshotClass"}:             {emitRowScanNewClass, deletionScans},
	{Group: snapshotAPIGroup, Kind: "VolumeSnapshot"}:                  {emitRowScanNewClaim, deletionScansUnlessNonCephClaim},
	{Group: snapshotAPIGroup, Kind: "VolumeSnapshotContent"}:           {emitRow, deletionScans},
	{Group: groupSnapshotAPIGroup, Kind: "VolumeGroupSnapshotClass"}:   {emitRowScanNewClass, deletionScans},
	{Group: groupSnapshotAPIGroup, Kind: "VolumeGroupSnapshot"}:        {emitRowScanNewClaim, deletionScansUnlessNonCephClaim},
	{Group: groupSnapshotAPIGroup, Kind: "VolumeGroupSnapshotContent"}: {emitRow, deletionScans},
	{Group: "", Kind: "PersistentVolumeClaim"}:                         {emitRowScanNewClaim, deletionScansUnlessNonCephClaim},
	{Group: objectBucketAPIGroup, Kind: "ObjectBucketClaim"}:           {emitRowScanNewClaim, deletionScansUnlessNonCephClaim},
	{Group: objectBucketAPIGroup, Kind: "ObjectBucket"}:                {emitRow, deletionScans},
	{Group: rookCephAPIGroup, Kind: "CephObjectStoreUser"}:             {emitRow, deletionScans},
	{Group: rookCephAPIGroup, Kind: "CephBucketTopic"}:                 {emitRow, deletionScans},
	{Group: rookCephAPIGroup, Kind: "CephBucketNotification"}:          {emitRow, deletionScans},
	{Group: rookCephAPIGroup, Kind: "CephObjectRealm"}:                 {emitRow, deletionScans},
	{Group: rookCephAPIGroup, Kind: "CephObjectZoneGroup"}:             {emitRow, deletionScans},
	{Group: rookCephAPIGroup, Kind: "CephObjectZone"}:                  {emitRow, deletionScans},
	{Group: rookCephAPIGroup, Kind: "CephObjectStoreAccount"}:          {emitRow, deletionScans},
	{Group: rookCephAPIGroup, Kind: "CephCOSIDriver"}:                  {emitRow, deletionScans},
	{Group: rookCephAPIGroup, Kind: "CephBlockPoolRadosNamespace"}:     {emitRow, deletionScans},
	{Group: rookCephAPIGroup, Kind: "CephFilesystemSubVolumeGroup"}:    {emitRow, deletionScans},
	{Group: rookCephAPIGroup, Kind: "CephClient"}:                      {emitRow, deletionScans},
	{Group: rookCephAPIGroup, Kind: "CephRBDMirror"}:                   {emitRow, deletionScans},
	{Group: rookCephAPIGroup, Kind: "CephFilesystemMirror"}:            {emitRow, deletionScans},
	{Group: replicationAPIGroup, Kind: volumeReplicationClassKind}:     {emitRowFailoverScope, deletionScans},
	{Group: replicationAPIGroup, Kind: volumeReplicationKind}:          {emitRowFailoverScope, deletionScans},
	{Group: csiAddonsAPIGroup, Kind: networkFenceKind}:                 {emitRowFailoverScope, deletionScans},
	{Group: csiAddonsAPIGroup, Kind: csiAddonsNodeKind}:                {emitRowFailoverScope, deletionScans},
	{Group: cephCSIAPIGroup, Kind: clientProfileMappingKind}:           {emitRowFailoverScope, deletionScans},
	{Group: objectStorageAPIGroup, Kind: "BucketClaim"}:                {emitRow, deletionScans},
	{Group: objectStorageAPIGroup, Kind: "Bucket"}:                     {emitRow, deletionScans},
	{Group: objectStorageAPIGroup, Kind: "BucketAccess"}:               {emitRow, deletionScans},
	{Group: objectStorageAPIGroup, Kind: "BucketClass"}:                {emitRow, deletionScans},
	{Group: objectStorageAPIGroup, Kind: "BucketAccessClass"}:          {emitRow, deletionScans},
	{Group: "", Kind: "ConfigMap"}:                                     {emitRow, deletionScans},
	{Group: cephCSIAPIGroup, Kind: "CephConnection"}:                   {scanOnly, deletionScans},
	{Group: cephCSIAPIGroup, Kind: "ClientProfile"}:                    {scanOnly, deletionScans},
	{Group: cephCSIAPIGroup, Kind: "Driver"}:                           {scanOnly, deletionScans},
	{Group: cephCSIAPIGroup, Kind: "OperatorConfig"}:                   {scanOnly, deletionScans},
	{Group: "apps", Kind: "Deployment"}:                                {operatorOrWorkload, deletionScans},
	{Group: "apps", Kind: "DaemonSet"}:                                 {emitRow, deletionScans},
	{Group: "", Kind: "Pod"}:                                           {emitRow, deletionNoScan},
	// Nothing the scan derives depends on a Node: its deletion ships alone.
	{Group: "", Kind: "Node"}: {emitRow, deletionNoScan},
}

// upsertOutcome applies gvk's upsert policy to one ADDED or MODIFIED event:
// whether it queues a full scan, and whether it emits the object's own row. A
// kind the table does not list emits its row. A Pod, Deployment or DaemonSet
// outside the Rook/Ceph stack does neither: the scan never reports it and
// derives nothing from it (docs/specs/agent-data-scope.md). changed and
// reclassed say how the event altered what decides the object
// (claimJournal.changed): an unchanged claim, snapshot or snapshot class queues
// no scan on MODIFIED.
func (d *EventBasedCephDiscoverer) upsertOutcome(gvk schema.GroupVersionKind, obj *unstructured.Unstructured, eventType watch.EventType, changed, reclassed bool) (scan, emit bool) {
	if isWorkloadKind(gvk) && !cephStackWorkload(obj) {
		return false, false
	}
	switch watchEventPolicies[gvk.GroupKind()].upsert {
	case scanOnly:
		return true, false
	case scanOnMaterialChange:
		// observeCephCR records the state whatever the event type.
		if changed := d.observeCephCR(gvk.Kind, obj); changed || eventType == watch.Added {
			return true, false
		}
		return false, true
	case emitRowScanNewClaim:
		if scopedClaimKind(gvk.Kind) {
			return d.scopedClaimOutcome(gvk, obj, eventType, changed, reclassed)
		}
		return eventType == watch.Added && !d.knownNonCephClaim(gvk.Kind, obj.Object), true
	case emitRowScanNewClass:
		return eventType == watch.Added || gvk.Kind == agentwire.VolumeSnapshotClassKind && changed && d.snapshotClassEdited(obj), true
	case emitRowFailoverScope:
		in, decided := d.getFailoverScope().decide(gvk.Kind, obj.Object)
		switch {
		case in:
			return eventType == watch.Added && gvk.Kind == volumeReplicationClassKind, true
		case !decided:
			return eventType == watch.Added, false
		}
		return false, false
	case operatorOrWorkload:
		if operatorKind(obj) != "" || !slices.Contains(d.getRookNamespaces(), obj.GetNamespace()) {
			return true, false
		}
	}
	return false, true
}

// scopedClaimOutcome is upsertOutcome for a claim, a snapshot or a group snapshot.
func (d *EventBasedCephDiscoverer) scopedClaimOutcome(gvk schema.GroupVersionKind, obj *unstructured.Unstructured, eventType watch.EventType, changed, reclassed bool) (scan, emit bool) {
	// Reported only when the published classes say Ceph-backed
	// (agent-data-scope criterion 8). A class no scan has seen yet
	// queues the scan that decides it on ADDED, and ships nothing.
	// Read before the classes: a scan that publishes in between is still seen.
	scanning := d.claims.running()
	switch d.claimBacking(gvk.Kind, obj.Object) {
	case backingCeph:
		// A running scan may have listed an object the watch does not record
		// before this change; recordClaim clears scan when it journals the change.
		return eventType == watch.Added || changed && scanning, true
	case backingUndecided:
		if eventType == watch.Added {
			// The default class arrives by MODIFIED, which asks if it must.
			return !awaitsDefaultClass(obj), false
		}
		// The class, and a snapshot's content, may arrive by MODIFIED after
		// a running scan listed the object.
		return changed && (scanning || d.boundToUnseenContent(obj) || d.listed(obj)), false
	}
	// A running scan may have listed it under the Ceph class it named.
	return changed && (reclassed && scanning || d.boundToForeignContent(obj) || d.listed(obj)), false
}

// deliveredDeletionScans applies gvk's deletion policy to a DELETED that
// reached the change buffer. A kind the table does not list queues a scan.
func (d *EventBasedCephDiscoverer) deliveredDeletionScans(gvk schema.GroupVersionKind, obj *unstructured.Unstructured) bool {
	switch watchEventPolicies[gvk.GroupKind()].deletion {
	case deletionNoScan:
		return false
	case deletionScansUnlessNonCephClaim:
		// Scoped claims/snapshots only reach here when claimBacking returned
		// backingCeph, which can be via bound content even with a foreign class.
		return scopedClaimKind(gvk.Kind) || !d.knownNonCephClaim(gvk.Kind, obj.Object)
	}
	return true
}

// processResourceEvent handles an ADDED or MODIFIED event of the watch whose
// context is ctx.
func (d *EventBasedCephDiscoverer) processResourceEvent(ctx context.Context, gvk schema.GroupVersionKind, obj *unstructured.Unstructured, eventType watch.EventType) {
	var changed, reclassed bool
	if tracksDecidingFields(gvk.Kind) {
		changed, reclassed = d.claims.changed(obj)
	}
	scan, emit := d.upsertOutcome(gvk, obj, eventType, changed, reclassed)
	if emit && scopedClaimKind(gvk.Kind) {
		// The watch records no group snapshot.
		if gvk.Kind != agentwire.VolumeGroupSnapshotKind && d.recordClaim(obj) {
			scan = false
		} else {
			// It may have got its class or content since the last scan listed it.
			scan = scan || changed && d.unlisted(obj)
		}
	}
	if scan {
		d.TriggerFullScan()
	}
	if !emit {
		return
	}

	// Watchers never deliver Namespace (see startWatchers), so the shared
	// enrichment (which always attaches _cefiro, and reduces a Node to its
	// maintenance fields) is correct here. Always an
	// update: the API upserts ADDED and UPDATED identically
	// (processors.ResourceProcessor.Process).
	change := objectChange(gvk.Kind, obj, d.enrichData(obj.Object, nil))
	changeSet := &core.ChangeSet{
		Metadata: core.ChangeMetadata{ScanTime: time.Now(), ScanType: agentwire.ScanEvent, TotalChanges: 1},
		Updated:  []core.ResourceChange{change},
	}

	// Watches resume from their last resourceVersion instead of re-listing, so
	// a dropped change is no longer repaired by the next reconnect's scan:
	// queue one now (triggers coalesce, spaced by the min gap).
	if !d.sendEvent(ctx, changeSet, change.ChangeType, "change", core.EventSourceWatch) {
		d.TriggerFullScan()
	}
}

// sendTimeout returns the configured event-send timeout
// (discovery.event_send_timeout, validated to 50ms-30s).
func (d *EventBasedCephDiscoverer) sendTimeout() time.Duration {
	return d.eventSendTimeout
}

// sendEvent pushes a single-change ChangeSet onto the change channel within
// the event send timeout, recording the ok/stopping/timeout outcome via the
// event metrics. ctx is its sender's (a watch's, or the discoverer's run for a
// command echo): when it ends first the discoverer or the watch is stopping.
// label distinguishes log lines ("change", "deletion", "command echo");
// source is its cefiro_storage_agent_discover_events_total source. It reports whether
// the set reached the change channel.
func (d *EventBasedCephDiscoverer) sendEvent(ctx context.Context, changeSet *core.ChangeSet, changeType, label, source string) bool {
	startSend := time.Now()
	var result string
	switch err := chanutil.SendWithin(ctx, d.changeChannel, changeSet, d.sendTimeout()); {
	case err == nil:
		result = "ok"
		d.logger.Debug(label + " event sent successfully")
		core.CountDelivered(source, changeSet)
	case errors.Is(err, context.Canceled):
		result = "stopping"
		d.logger.Debug("Stop signal received, discarding " + label + " event")
		core.IncDropped("stopping")
	default:
		result = "timeout"
		metrics.LogDrop(d.logger, metrics.DropDiscover, "timeout", "Failed to send "+label+" event: channel full or timeout")
	}
	core.ObserveEventSend(changeType, result, time.Since(startSend).Seconds())
	return result == "ok"
}

// deriveHelmManaged reports whether a resource was installed by Helm.
// The app.kubernetes.io/managed-by=Helm label is not a reliable signal because
// it is baked into chart templates and survives a plain kubectl apply (e.g.
// Cefiro's native install). Only the meta.helm.sh/release-name annotation,
// which is written by the Helm CLI at install time, is authoritative.
func (d *EventBasedCephDiscoverer) deriveHelmManaged(obj map[string]interface{}) bool {
	annotations, _, _ := unstructured.NestedStringMap(obj, "metadata", "annotations")
	_, hasReleaseName := annotations["meta.helm.sh/release-name"]
	return hasReleaseName
}

// handleResourceDeletion handles a DELETED event of the watch whose context is
// ctx. The deletion of a Pod, Deployment or DaemonSet outside the Rook/Ceph
// stack emits nothing and queues nothing: no row of it was reported, and no
// scan derives anything from it (docs/specs/agent-data-scope.md).
func (d *EventBasedCephDiscoverer) handleResourceDeletion(ctx context.Context, gvk schema.GroupVersionKind, obj *unstructured.Unstructured) {
	if isWorkloadKind(gvk) && !cephStackWorkload(obj) {
		return
	}
	if tracksDecidingFields(gvk.Kind) {
		d.claims.forget(obj)
	}
	// The deletion of a claim or snapshot that is not known Ceph-backed
	// ships nothing (it was never reported); one whose class is unknown
	// queues the scan whose stale sweep removes a row it might have left.
	if scopedClaimKind(gvk.Kind) {
		switch d.claimBacking(gvk.Kind, obj.Object) {
		case backingUndecided:
			d.TriggerFullScan()
			return
		case backingOther:
			return
		}
	}
	// The deletion of an object of mirroring failover's kinds that is not known to
	// belong to the Ceph-CSI RBD driver ships nothing (it was never reported); one
	// the scope cannot decide queues the scan whose stale sweep removes a row it
	// might have left.
	if failoverScopedKind(gvk.Kind) {
		switch in, decided := d.getFailoverScope().decide(gvk.Kind, obj.Object); {
		case !decided:
			d.TriggerFullScan()
			return
		case !in:
			return
		}
	}
	kinds := []string{storedKind(gvk)}
	if isCephCRKind(gvk.Kind) {
		d.forgetCephCR(gvk.Kind, obj)
	}

	// Deployment deletions come from the per-namespace workload watchers (a
	// DELETED from the label-filtered operator watchers only queues a scan,
	// processWatchEvent). An operator Deployment is persisted twice: as its
	// virtual kind (operatorKind, the classification scanRookOperators/
	// scanCSIOperators use) and as a plain "Deployment" workload row
	// (scanWorkloads ships every Deployment of a tracked namespace). Delete
	// both, so neither row waits for the stale sweep. A Deployment that is no
	// operator has only its own "Deployment" row.
	if gvk.Kind == "Deployment" {
		if virtual := operatorKind(obj); virtual != "" {
			kinds = []string{virtual, "Deployment"}
			d.logger.Info("Operator Deployment deleted — emitting deletion",
				"kind", virtual, "name", obj.GetName(), "namespace", obj.GetNamespace())
		}
	}

	deleted := make([]core.ResourceChange, 0, len(kinds))
	for _, kind := range kinds {
		change := core.ResourceChange{
			Identifier: core.ResourceIdentifier{Kind: kind, Name: obj.GetName(), Namespace: obj.GetNamespace()},
			ChangeType: core.ChangeTypeDeleted,
		}
		// The incarnation that was deleted: the API removes only the row of this
		// uid, so a late DELETED cannot take a same-name object recreated and
		// persisted meanwhile (agent-report-persistence).
		if uid := string(obj.GetUID()); uid != "" {
			change.Data = map[string]interface{}{"metadata": map[string]interface{}{"uid": uid}}
		}
		deleted = append(deleted, change)
	}
	changeSet := &core.ChangeSet{
		Metadata: core.ChangeMetadata{ScanTime: time.Now(), ScanType: agentwire.ScanEvent, TotalChanges: len(deleted)},
		Deleted:  deleted,
	}
	settled := false
	switch gvk.Kind {
	case claimKind, agentwire.VolumeSnapshotKind:
		settled = d.forgetClaim(obj)
	case agentwire.VolumeSnapshotContentKind:
		settled = d.settledContentDeletion(obj)
	}
	// A DROPPED deletion always queues a scan: nothing else removes that row
	// before the next periodic scan. A delivered one follows its kind's policy,
	// unless there is nothing left for a scan to settle.
	if !d.sendEvent(ctx, changeSet, core.ChangeTypeDeleted, "deletion", core.EventSourceWatch) || (!settled && d.deliveredDeletionScans(gvk, obj)) {
		d.TriggerFullScan()
	}
}
