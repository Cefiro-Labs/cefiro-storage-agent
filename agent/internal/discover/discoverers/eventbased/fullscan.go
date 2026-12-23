package eventbased

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/discover/core"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kube"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/agentwire"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/failover"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/nodemaint"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/resourcepolicy"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// scanDeadlineSource is the full_scan_source_failures_total source a scan cut
// by its read budget is counted under, once, instead of every source it did
// not finish (criterion 17). A full-scan batch that cannot be sent waits for
// that budget too (emitScanChangeSet), so an emit failure counts here as well.
const scanDeadlineSource = "scan_deadline"

// maxFullScanBatchBytes caps the encoded payload of one full-scan ChangeSet:
// the exact JSON of its changes (core.ResourceChange.Encoded), which is what
// it sends as raw_json. The API rejects gRPC messages above
// GRPC_MAX_RECEIVE_MESSAGE_SIZE (16 MB default); staying well under that
// keeps large clusters deliverable. This is transport chunking of one
// consistent snapshot — NOT change detection.
const maxFullScanBatchBytes = 4 << 20

// fullScanRetainedBytes bounds the full-scan batches that wait between the
// batcher and the reporting queue: those in the change buffer and the one the
// reporting listener holds. A batch waits to enter the buffer until its
// encoded bytes fit (emitScanChangeSet), as it waits for a free slot. Eight slots of
// decoded batches held about 280 MB of maps on a 4,000-pod namespace; this
// holds their JSON instead.
const fullScanRetainedBytes = 32 << 20

// fullScanPageLimit is the page size for the full scan's cluster-wide listings.
// The apiserver only paginates when the client asks: without a Limit it answers
// every list in one response, so a big cluster's whole object set lands in the
// agent's heap at once and ListResources' continue-token paging never runs.
const fullScanPageLimit = 500

// scannedKinds are listed one by one by the full scan, reported under their
// kind, and watched with the same GVK by startWatchers (watchTargets). Every
// kind here, and every kind the other scan sources report, is in agentwire's
// kind catalog (TestEveryProducedKindIsInTheCatalog).
var scannedKinds = []schema.GroupVersionKind{
	{Group: rookCephAPIGroup, Version: "v1", Kind: "CephCluster"},
	{Group: rookCephAPIGroup, Version: "v1", Kind: "CephBlockPool"},
	{Group: rookCephAPIGroup, Version: "v1", Kind: "CephFilesystem"},
	{Group: rookCephAPIGroup, Version: "v1", Kind: "CephObjectStore"},
	{Group: "storage.k8s.io", Version: "v1", Kind: "StorageClass"},
	// External-snapshotter CRDs (snapshot.storage.k8s.io). Absent on clusters
	// without the CSI snapshotter — listPresent skips a kind whose CRD is
	// confirmed absent, so this is a no-op there rather than an error. VolumeSnapshotClass is
	// cluster-scoped; VolumeSnapshot is namespaced (listed cluster-wide, like PVC).
	{Group: snapshotAPIGroup, Version: "v1", Kind: "VolumeSnapshotClass"},
	// VolumeSnapshotContent is cluster-scoped; it carries status.snapshotHandle
	// (correlates to a Ceph csi-snap-<uuid>) and spec.volumeSnapshotRef, which
	// the API joins against the Ceph-side snapshot inventory to flag orphans.
	// It is listed before the snapshots: its driver tells one whose class is
	// gone (backingOfClaim).
	{Group: snapshotAPIGroup, Version: "v1", Kind: "VolumeSnapshotContent"},
	{Group: snapshotAPIGroup, Version: "v1", Kind: "VolumeSnapshot"},
	// Group snapshots (groupsnapshot.storage.k8s.io) — still beta upstream,
	// shipped as v1beta1 and v1beta2. Pin v1beta2: it is the CRD storage
	// version and the server-preferred one, and reading v1beta1 made the
	// apiserver log a deprecation warning on every scan. The mapper falls
	// back to whichever version the cluster serves, so this still reaches
	// v1beta1-only clusters. VolumeGroupSnapshotClass is cluster-scoped,
	// VolumeGroupSnapshot namespaced. Same graceful CRDNotFound skip when
	// the CRDs are absent.
	{Group: groupSnapshotAPIGroup, Version: "v1beta2", Kind: "VolumeGroupSnapshotClass"},
	// Member handles keep native Ceph snapshots associated with their group content.
	{Group: groupSnapshotAPIGroup, Version: "v1beta2", Kind: "VolumeGroupSnapshotContent"},
	{Group: groupSnapshotAPIGroup, Version: "v1beta2", Kind: "VolumeGroupSnapshot"},
	{Group: "", Version: "v1", Kind: "PersistentVolumeClaim"},
	{Group: objectBucketAPIGroup, Version: "v1alpha1", Kind: "ObjectBucketClaim"},
	{Group: objectBucketAPIGroup, Version: "v1alpha1", Kind: "ObjectBucket"},
	// Object storage wave 2a (docs/specs/object-storage.md, criterion 134): the Rook
	// identity, notification and multisite kinds, and the COSI kinds. Bucket,
	// BucketClass and BucketAccessClass are cluster-scoped. A cluster without the
	// CRDs is skipped for the kind once a direct CRD read confirms the absence.
	{Group: rookCephAPIGroup, Version: "v1", Kind: "CephObjectStoreUser"},
	{Group: rookCephAPIGroup, Version: "v1", Kind: "CephBucketTopic"},
	{Group: rookCephAPIGroup, Version: "v1", Kind: "CephBucketNotification"},
	{Group: rookCephAPIGroup, Version: "v1", Kind: "CephObjectRealm"},
	{Group: rookCephAPIGroup, Version: "v1", Kind: "CephObjectZoneGroup"},
	{Group: rookCephAPIGroup, Version: "v1", Kind: "CephObjectZone"},
	{Group: rookCephAPIGroup, Version: "v1", Kind: "CephObjectStoreAccount"},
	{Group: rookCephAPIGroup, Version: "v1", Kind: "CephCOSIDriver"},
	// RADOS namespaces, subvolume groups and CephClients (docs/specs/rados-namespaces-and-subvolume-groups.md,
	// criteria 16 and 17): listed in every namespace, skipped for the kind once a direct CRD read confirms the
	// absence. A CephClient row names its Secret and never reads it (criterion 19).
	{Group: rookCephAPIGroup, Version: "v1", Kind: "CephBlockPoolRadosNamespace"},
	{Group: rookCephAPIGroup, Version: "v1", Kind: "CephFilesystemSubVolumeGroup"},
	{Group: rookCephAPIGroup, Version: "v1", Kind: "CephClient"},
	// The mirror daemons (docs/specs/mirroring.md, criterion 1), listed in every namespace like the kinds above.
	{Group: rookCephAPIGroup, Version: "v1", Kind: "CephRBDMirror"},
	{Group: rookCephAPIGroup, Version: "v1", Kind: "CephFilesystemMirror"},
	// Mirroring failover (docs/specs/mirroring-failover.md, criterion 1): the CSI-Addons
	// replication and fence kinds and the ceph-csi-operator's ClientProfileMapping, reported
	// only when they belong to the Ceph-CSI RBD driver (failoverScope). A class is listed
	// before the objects that name it. A cluster without the CRDs is skipped for the kind
	// once a direct CRD read confirms the absence. The ClientProfileMapping is listed after
	// the Driver CRs (scanSources), which say where the driver lives.
	{Group: replicationAPIGroup, Version: failover.ReplicationVersion, Kind: volumeReplicationClassKind},
	{Group: replicationAPIGroup, Version: failover.ReplicationVersion, Kind: volumeReplicationKind},
	{Group: csiAddonsAPIGroup, Version: failover.CSIAddonsVersion, Kind: networkFenceKind},
	{Group: csiAddonsAPIGroup, Version: failover.CSIAddonsVersion, Kind: csiAddonsNodeKind},
	{Group: cephCSIAPIGroup, Version: failover.ClientProfileMappingVersion, Kind: clientProfileMappingKind},
	{Group: objectStorageAPIGroup, Version: "v1alpha1", Kind: "BucketClaim"},
	{Group: objectStorageAPIGroup, Version: "v1alpha1", Kind: "Bucket"},
	{Group: objectStorageAPIGroup, Version: "v1alpha1", Kind: "BucketAccess"},
	{Group: objectStorageAPIGroup, Version: "v1alpha1", Kind: "BucketClass"},
	{Group: objectStorageAPIGroup, Version: "v1alpha1", Kind: "BucketAccessClass"},
	// Every Node, reduced to its maintenance fields (nodemaint.ReportedNode,
	// enrichData; docs/specs/node-maintenance.md criterion 42 and
	// docs/specs/agent-data-scope.md criterion 34): the API reads the node and
	// mount maintenance markers, the hostname label, the cordon and readiness
	// from these rows. Cluster-scoped, listed last: nothing depends on it.
	{Group: "", Version: "v1", Kind: "Node"},
	// PersistentVolume and Namespace are intentionally NOT scanned (or
	// watched, see startWatchers): the API never persists them — PV is
	// unregistered in the resource registry, Namespace a nil-handler skip —
	// and live lookups go through direct agent commands instead.
}

// ScannedKinds returns the kinds the full scan lists one by one (scannedKinds),
// for test fixtures that must serve every one of them, such as the fake
// dynamic client's list kinds (agent/cmd/server).
func ScannedKinds() []schema.GroupVersionKind { return slices.Clone(scannedKinds) }

// The scan sources that report the ceph-csi-operator CRs (csiKinds), as
// cefiro_storage_agent_discover_full_scan_source_failures_total counts them.
const (
	csiProfilesSource = "csi client profiles"
	csiDriversSource  = "csi drivers"
)

// csiKinds are the ceph-csi-operator CRs (csi.ceph.io/v1, namespaced) the
// full scan reports and startWatchers watches, each with the kind its rows are
// stored under and the scan source that reports it. The connection model
// (CephConnection, ClientProfile) keeps its kinds; the admin-managed Driver and
// OperatorConfig are re-tagged CSIDriver and CSIOperatorConfig, in scans and
// in watch deletions alike (storedKind).
var csiKinds = []csiKind{
	{schema.GroupVersionKind{Group: cephCSIAPIGroup, Version: "v1", Kind: "CephConnection"}, "CephConnection", csiProfilesSource},
	{schema.GroupVersionKind{Group: cephCSIAPIGroup, Version: "v1", Kind: "ClientProfile"}, "ClientProfile", csiProfilesSource},
	{schema.GroupVersionKind{Group: cephCSIAPIGroup, Version: "v1", Kind: "Driver"}, "CSIDriver", csiDriversSource},
	{schema.GroupVersionKind{Group: cephCSIAPIGroup, Version: "v1", Kind: "OperatorConfig"}, "CSIOperatorConfig", csiDriversSource},
}

// csiKind is one ceph-csi-operator CR of csiKinds.
type csiKind struct {
	gvk    schema.GroupVersionKind
	stored string
	source string
}

// fullScanBatcher accumulates full-scan changes and emits a ChangeSet whenever
// the encoded payload would cross maxFullScanBatchBytes. It encodes each change
// as it adds it (core.ResourceChange.Encoded), so neither the batch nor the
// listed page it came from keeps decoded maps. All data batches carry
// IsFinalBatch=false; the caller emits the empty completion signal
// (IsFinalBatch=true) after the last flush, which is what the API keys stale
// cleanup on.
type fullScanBatcher struct {
	emit     func(*core.ChangeSet) error
	scanTime time.Time
	cs       *core.ChangeSet
	bytes    int
	emitted  int // data batches actually emitted this scan (for the trailer's TotalBatches)
	// emitErr is sticky: the first emit failure (the change buffer stayed full
	// until the scan's deadline, or the discoverer is stopping). A source-read
	// failure is a partial scan that still ships what it read; an emit failure
	// means later batches can no longer be delivered, so runFullScan stops and
	// returns it (the scan loop logs it as an errored scan, and the next trigger
	// or tick runs a new one; nothing reconnects; the initial scan treats a
	// scan deadline as partial, see streamingFullScan). Recording it here lets a
	// mid-scan send failure that surfaced through a per-source path be told apart
	// from an ordinary "couldn't list this kind" partial.
	emitErr error
	// maxBytes overrides maxFullScanBatchBytes; tests use a small cap.
	maxBytes int
}

func (b *fullScanBatcher) limit() int {
	if b.maxBytes > 0 {
		return b.maxBytes
	}
	return maxFullScanBatchBytes
}

func (b *fullScanBatcher) add(change core.ResourceChange) error {
	// Once the transport failed, nothing more is buffered or emitted: runFullScan
	// runs no later source, and a send on a broken stream must not be retried
	// behind its back.
	if b.emitErr != nil {
		return b.emitErr
	}
	if b.cs == nil {
		b.cs = &core.ChangeSet{Metadata: core.ChangeMetadata{ScanTime: b.scanTime, ScanType: agentwire.ScanFull}}
	}
	change = change.Encoded()
	b.cs.Updated = append(b.cs.Updated, change)
	b.bytes += changeBytes(change)
	if b.bytes >= b.limit() {
		return b.flush()
	}
	return nil
}

// addObject adds obj's row under kind with data, its enriched document.
func (b *fullScanBatcher) addObject(kind string, obj *unstructured.Unstructured, data map[string]interface{}) error {
	return b.add(objectChange(kind, obj, data))
}

// objectChange is the change every path reports for one listed or watched
// object: its row under kind, its resourceVersion, and data, the document
// enrichData made of it. The API upserts ADDED and UPDATED alike, so it is
// always an update.
func objectChange(kind string, obj *unstructured.Unstructured, data map[string]interface{}) core.ResourceChange {
	return core.ResourceChange{
		Identifier:      core.ResourceIdentifier{Kind: kind, Name: obj.GetName(), Namespace: obj.GetNamespace()},
		ResourceVersion: obj.GetResourceVersion(),
		Data:            data,
		ChangeType:      core.ChangeTypeUpdated,
	}
}

func (b *fullScanBatcher) flush() error {
	if b.emitErr != nil {
		b.cs, b.bytes = nil, 0
		return b.emitErr
	}
	if b.cs == nil || len(b.cs.Updated) == 0 {
		b.cs, b.bytes = nil, 0
		return nil
	}
	b.cs.Metadata.TotalChanges = len(b.cs.Updated)
	cs := b.cs
	b.cs, b.bytes = nil, 0
	if err := b.emit(cs); err != nil {
		b.emitErr = err
		return err
	}
	b.emitted++
	return nil
}

// changeBytes is the size one change adds to its batch: its encoded JSON, or,
// for a change left decoded because it does not encode (the converter skips
// it), its estimate.
func changeBytes(change core.ResourceChange) int {
	if change.RawJSON != nil {
		return len(change.RawJSON)
	}
	return estimateChangeBytes(change)
}

// retainedBytes is what a set keeps while it waits for the reporting queue,
// the weight it holds of fullScanRetainedBytes.
func retainedBytes(cs *core.ChangeSet) int64 {
	var n int64
	for _, changes := range [][]core.ResourceChange{cs.Added, cs.Updated, cs.Deleted} {
		for _, change := range changes {
			n += int64(changeBytes(change))
		}
	}
	return n
}

// estimateChangeBytes approximates the serialized size of one decoded change
// by walking it without serializing it. The batcher measures the JSON it
// encoded; this sizes what stays decoded: a change that does not encode, and
// the sets the batcher does not build (the capacity census). The walk tracks
// JSON size within a few percent, and odd data can only over-count; it is the
// one the paged-list byte budget uses (kube.EstimateJSONBytes).
func estimateChangeBytes(change core.ResourceChange) int {
	return kube.EstimateJSONBytes(change.Data)
}

// enrichData returns a shallow copy of a discovered resource object with the
// agent-injected "_cefiro" annotation block added, and with write-machinery
// noise stripped. _cefiro carries the helm_managed signal and rollup, the keys
// the scan derives for the kind (scan-cycle criterion 29; nil for most kinds).
// The copy avoids mutating the cached/listed object in place. Shared by the
// full-scan paths AND the watch event and patch echo paths
// (processResourceEvent, NotifyResourcePatched) so the persisted document is
// byte-identical regardless of which path shipped it — the API's change
// detection compares stored vs incoming data, so an asymmetric strip would
// make the paths ping-pong rewrites of the same row forever.
func (d *EventBasedCephDiscoverer) enrichData(obj map[string]interface{}, rollup map[string]interface{}) map[string]interface{} {
	// A Node leaves the cluster reduced to its maintenance fields, whichever
	// path ships it (agent-data-scope criterion 34).
	if isCoreNode(obj) {
		obj = nodemaint.ReportedNode(obj)
	}
	data := make(map[string]interface{}, len(obj)+1)
	for k, v := range obj {
		data[k] = v
	}
	cefiro := map[string]interface{}{"helm_managed": d.deriveHelmManaged(obj)}
	maps.Copy(cefiro, rollup)
	data["_cefiro"] = cefiro
	stripDataNoise(data)
	return data
}

// isCoreNode reports whether obj is a core v1 Node: kind Node whose apiVersion
// is "v1", or absent, as an item some listings decode without it. A Node kind
// of another API group is not one.
func isCoreNode(obj map[string]interface{}) bool {
	kind, _ := obj["kind"].(string)
	apiVersion, _ := obj["apiVersion"].(string)
	return kind == "Node" && (apiVersion == "v1" || apiVersion == "")
}

// stripDataNoise removes metadata.managedFields and kubectl's last-applied
// annotation — together 30-70% of a pod's bytes, read by no consumer. The
// metadata (and annotations) maps are copied before mutation because enrichData
// only shallow-copies and the source object may be shared (watch event cache).
func stripDataNoise(data map[string]interface{}) {
	if trimmed, changed := resourcepolicy.WithoutObjectBucketAuthentication(data); changed {
		data["spec"] = trimmed["spec"]
	}
	if trimmed, changed := resourcepolicy.WithoutBucketTopicUserinfo(data); changed {
		data["spec"] = trimmed["spec"]
	}
	if trimmed, changed := resourcepolicy.WithoutMultisiteUserinfo(data); changed {
		data["spec"] = trimmed["spec"]
	}
	meta, ok := data["metadata"].(map[string]interface{})
	if !ok {
		return
	}
	_, hasMF := meta["managedFields"]
	ann, _ := meta["annotations"].(map[string]interface{})
	_, hasLA := ann["kubectl.kubernetes.io/last-applied-configuration"]
	if !hasMF && !hasLA {
		return
	}
	m := make(map[string]interface{}, len(meta))
	for k, v := range meta {
		m[k] = v
	}
	delete(m, "managedFields")
	if hasLA {
		a := make(map[string]interface{}, len(ann))
		for k, v := range ann {
			a[k] = v
		}
		delete(a, "kubectl.kubernetes.io/last-applied-configuration")
		if len(a) == 0 {
			delete(m, "annotations")
		} else {
			m["annotations"] = a
		}
	}
	data["metadata"] = m
}

// scanWorkloads ships the workload read model — the Pods, Deployments and
// DaemonSets of the Rook/Ceph stack (cephStackWorkload) in every tracked
// (Rook/CSI operator) namespace — as first-class full-scan resources. The API
// serves the workloads/daemon-fleet endpoints from these rows instead of a
// live per-request agent round-trip, falling back to the live path for agents
// that predate this scan; the per-namespace workload watchers
// (ensureWorkloadWatchers) keep pods fresh between scans. Another workload
// sharing a tracked namespace is not reported (docs/specs/agent-data-scope.md).
// The operator Deployments are shipped twice on purpose: re-tagged as their
// virtual kinds by the operator scans above, and as plain Deployment rows here
// so the workloads endpoints see them by name like any other workload.
func (d *EventBasedCephDiscoverer) scanWorkloads(ctx context.Context, rec *listingRecorder, batcher *fullScanBatcher, rookNS map[string]struct{}, idx *workloadIndex) error {
	emit := func(kind string, items []unstructured.Unstructured) error {
		for i := range items {
			if !cephStackWorkload(&items[i]) {
				continue
			}
			if err := batcher.addObject(kind, &items[i], d.enrichData(items[i].Object, nil)); err != nil {
				return err
			}
		}
		return nil
	}

	podGVK := schema.GroupVersionKind{Group: "", Version: "v1", Kind: "Pod"}
	for ns := range rookNS {
		// Pods are still listed per namespace: they are the one kind here whose
		// cluster-wide listing would be genuinely expensive, and only the tracked
		// namespaces are ever wanted. They are streamed page by page into the
		// batcher: accumulating one namespace's whole listing ran into the paged-
		// list byte budget at a few thousand Pods, and every scan went partial.
		err := d.forEachResourcePage(ctx, rec, podGVK, kube.ListOptions{Namespace: ns}, func(page *unstructured.UnstructuredList) error {
			return emit("Pod", page.Items)
		})
		if err != nil {
			// A partial snapshot must not emit the completion signal (the stale
			// sweep would delete every live-but-unreported row).
			return fmt.Errorf("error listing Pod in %s: %w", ns, err)
		}

		// Deployments and DaemonSets come from the scan-wide listing the operator
		// scans already paid for.
		deps, err := idx.deploymentsIn(ns)
		if err != nil {
			return fmt.Errorf("error listing Deployment in %s: %w", ns, err)
		}
		if err := emit("Deployment", deps); err != nil {
			return err
		}
		sets, err := idx.daemonSetsIn(ns)
		if err != nil {
			return fmt.Errorf("error listing DaemonSet in %s: %w", ns, err)
		}
		if err := emit("DaemonSet", sets); err != nil {
			return err
		}
	}
	return nil
}

// operatorEvidence is what corroborates an operator candidate the scan found
// (docs/specs/agent-data-scope.md criterion 11): a label, a name, an image or
// a ServiceAccount name is something anyone who may create a Deployment can
// forge, and an operator makes its namespace tracked, so the scan reports it,
// and tracks its namespace, only with evidence a namespace's tenants cannot
// create (admit).
type operatorEvidence struct {
	// clusters are the namespaces holding a CephCluster.
	clusters map[string]struct{}
	// drivers are the namespaces holding a csi.ceph.io Driver CR of any name:
	// where a ClientProfileMapping may leave the cluster (failoverScope).
	drivers map[string]struct{}
	// csiConfigs are the namespaces holding a csi.ceph.io Driver or
	// OperatorConfig CR, and csiKnown says both listings completed.
	csiConfigs map[string]struct{}
	csiKnown   bool
	// undecided are the namespaces of CSI candidates that needed the CRs as
	// their evidence while their listing had not completed: the scan cannot
	// tell whether they are tracked, so each keeps its published membership.
	undecided map[string]struct{}
	// selectors are the label selectors of the admitted operators'
	// Deployments, by namespace: their pods are the operator's.
	selectors map[string][]labels.Selector
}

// driverNamespaces is the namespaces holding a csi.ceph.io Driver, as a set of bools.
func (e *operatorEvidence) driverNamespaces() map[string]bool {
	out := make(map[string]bool, len(e.drivers))
	for ns := range e.drivers {
		out[ns] = true
	}
	return out
}

func newOperatorEvidence() *operatorEvidence {
	return &operatorEvidence{clusters: map[string]struct{}{}, drivers: map[string]struct{}{}, csiConfigs: map[string]struct{}{}, undecided: map[string]struct{}{},
		selectors: map[string][]labels.Selector{}}
}

// admit reports whether an operator candidate of kind is one: its namespace
// holds a CephCluster; or it is a CSI operator whose namespace holds a Driver
// or OperatorConfig CR; or its pod template runs the operator's image under
// the operator's ServiceAccount (operatorSignature) and a ClusterRoleBinding
// binds that ServiceAccount of its namespace (idx.operatorAccountBound). The
// image and the ServiceAccount name only say which account to look for; the
// binding, which takes cluster-level RBAC to create, is the evidence. An
// admitted operator's Deployment selector is kept for its namespace. An error
// is a failed ClusterRoleBinding read, which fails the operator scan.
func (e *operatorEvidence) admit(kind string, obj *unstructured.Unstructured, idx *workloadIndex) (bool, error) {
	ns := obj.GetNamespace()
	_, cluster := e.clusters[ns]
	_, csiConfig := e.csiConfigs[ns]
	admitted := cluster || (kind == "CSIOperator" && csiConfig)
	if !admitted {
		if account := operatorSignature(kind, obj); account != "" {
			bound, err := idx.operatorAccountBound(ns, account)
			if err != nil {
				return false, err
			}
			admitted = bound
		}
	}
	if !admitted && kind == "CSIOperator" && !e.csiKnown {
		e.undecided[ns] = struct{}{}
	}
	if admitted {
		e.selectors[ns] = append(e.selectors[ns], deploymentSelector(obj))
	}
	return admitted, nil
}

// operatorOnly is the admitted operators' selectors of the tracked
// namespaces that hold neither a CephCluster nor a csi.ceph.io Driver or
// OperatorConfig CR: there, only the operator's own pods are the Ceph stack's
// (on-demand log reads).
func (e *operatorEvidence) operatorOnly(tracked map[string]struct{}) map[string][]labels.Selector {
	out := map[string][]labels.Selector{}
	for ns := range tracked {
		_, cluster := e.clusters[ns]
		_, csiConfig := e.csiConfigs[ns]
		if !cluster && !csiConfig && len(e.selectors[ns]) > 0 {
			out[ns] = e.selectors[ns]
		}
	}
	return out
}

// deploymentSelector is a Deployment's pod selector; one that cannot be read
// selects nothing.
func deploymentSelector(obj *unstructured.Unstructured) labels.Selector {
	raw, found, err := unstructured.NestedMap(obj.Object, "spec", "selector")
	if err != nil || !found {
		return labels.Nothing()
	}
	var selector metav1.LabelSelector
	if runtime.DefaultUnstructuredConverter.FromUnstructured(raw, &selector) != nil {
		return labels.Nothing()
	}
	parsed, err := metav1.LabelSelectorAsSelector(&selector)
	if err != nil || parsed.Empty() {
		return labels.Nothing()
	}
	return parsed
}

// scanRookOperators appends the Rook operator Deployments among the scan's
// operator candidates (a Rook operator label variant) that the evidence
// admits to the full-scan ChangeSet. The candidates come from one paged
// metadata walk of one snapshot, which lists each Deployment once, and their
// full objects from their namespaces' listings (workloadIndex.loadOperators).
func (d *EventBasedCephDiscoverer) scanRookOperators(batcher *fullScanBatcher, rookNS map[string]struct{}, idx *workloadIndex, ev *operatorEvidence) error {
	// Matched client-side against the operator candidates of the scan's single
	// streamed Deployment walk (selectors in workload_index.go). A LabelSelector
	// list makes the apiserver walk every Deployment anyway, so four selector
	// reads cost four full walks and buy nothing over one walk plus four
	// in-memory matches. CSI health is no longer folded into the Rook operator
	// row: the standalone ceph-csi-operator is its own CSIOperator resource
	// (scanCSIOperators), which carries its own _cefiro.csi rollup.
	_, err := d.scanOperators(batcher, rookNS, idx, ev, "RookOperator", "error listing rook operator deployments", "error reading rook operator evidence", nil)
	return err
}

// scanOperators appends the operator candidates of one kind that the evidence
// admits to the full-scan ChangeSet and adds their namespaces to nsScope, and
// reports how many it appended. A failed listing means this snapshot may be
// missing a live operator, and a "complete" scan without it would let the
// API's stale-cleanup delete its row: it aborts the scan. rollup, when set,
// gives the extra _cefiro keys of a candidate's namespace.
func (d *EventBasedCephDiscoverer) scanOperators(batcher *fullScanBatcher, nsScope map[string]struct{}, idx *workloadIndex, ev *operatorEvidence, kind, listMsg, evidenceMsg string, rollup func(namespace string) map[string]interface{}) (found int, err error) {
	deployments, err := idx.operatorDeployments()
	if err != nil {
		return 0, fmt.Errorf("%s: %w", listMsg, err)
	}
	for i := range deployments {
		item := &deployments[i]
		// A Deployment that is also a ceph-csi controller-manager is the CSI
		// operator's alone (operatorKind): its deletion names only that row.
		if operatorKind(item) != kind {
			continue
		}
		if admitted, err := ev.admit(kind, item, idx); err != nil {
			return found, fmt.Errorf("%s: %w", evidenceMsg, err)
		} else if !admitted {
			continue
		}
		namespace := item.GetNamespace()
		var extra map[string]interface{}
		if rollup != nil {
			extra = rollup(namespace)
		}
		if err := batcher.addObject(kind, item, d.enrichData(item.Object, extra)); err != nil {
			return found, err
		}
		if namespace != "" {
			nsScope[namespace] = struct{}{}
		}
		found++
	}
	return found, nil
}

// isCSIOperatorName reports whether a Deployment name is the standalone
// Ceph-CSI operator controller-manager. It is anchored on "ceph-csi" so it covers
// the names seen across install methods — "ceph-csi-operator-controller-manager"
// (upstream kubebuilder) and "ceph-csi-controller-manager" (Rook-deployed) — while
// NOT matching a foreign vendor's CSI operator (e.g. "foo-csi-controller-manager"),
// which must never be adopted as a manageable CSIOperator (a patch would target
// the wrong Deployment). The csi provisioner/plugin workloads don't carry
// "ceph-csi" in their names either, so they're excluded too.
func isCSIOperatorName(name string) bool {
	n := strings.ToLower(name)
	return strings.Contains(n, "ceph-csi") && strings.Contains(n, "controller-manager")
}

// scanCSIOperators discovers the standalone ceph-csi-operator controller-manager
// Deployment as a first-class "CSIOperator" resource, INDEPENDENTLY of the Rook
// operator: Cefiro (>=1.20) manages ceph-csi via the separate ceph-csi-operator.
// It lists Deployments cluster-wide and matches by NAME (isCSIOperatorName), NOT
// by label: the operator's labels vary across install methods (Rook-deployed vs
// upstream), so a label selector silently missed real installs. The name alone
// is no evidence: a candidate is reported only when the evidence admits it (its
// namespace's Driver or OperatorConfig CRs, a CephCluster, or a
// ClusterRoleBinding of the ServiceAccount its operator image runs as). The Deployment is re-tagged as the virtual kind
// "CSIOperator" and its CSI fleet health/version is folded into _cefiro.csi.
// Admitted namespaces are added to nsScope so the event scanner covers them.
// Same abort contract as the sibling scans.
func (d *EventBasedCephDiscoverer) scanCSIOperators(batcher *fullScanBatcher, nsScope map[string]struct{}, idx *workloadIndex, ev *operatorEvidence) error {
	// Fold the CSI fleet health (provisioners + node plugins) so the list shows
	// it without a live call. The API derives the operator version from the
	// Deployment's image itself.
	rollup := func(namespace string) map[string]interface{} {
		csi := d.scanCSIHealth(namespace, idx)
		if csi == nil {
			// Write the key even when the fleet could not be read. The API merges
			// _cefiro SHALLOWLY (api/internal/resourcemerge), so an omitted key
			// keeps the previous value forever: the row stayed "Healthy" with a
			// fresh last_reported_at while every nodeplugin was down. "" means
			// "not read" and stays distinct from "None" (read, no drivers) — the
			// same fix scanCSIDrivers already carries.
			csi = map[string]interface{}{"status": ""}
		}
		return map[string]interface{}{"csi": csi}
	}
	found, err := d.scanOperators(batcher, nsScope, idx, ev, "CSIOperator", "error listing deployments for csi operator scan", "error reading csi operator evidence", rollup)
	if err != nil {
		return err
	}
	// Aid field debugging: on a cluster where CSI isn't showing up, the agent log
	// makes it obvious whether the scan ran and what it matched.
	d.logger.Info("CSIOperator scan complete", "deployments_scanned", idx.deploymentsScanned, "csi_operators_found", found)
	return nil
}

// scanCSIHealth summarizes the Ceph-CSI *driver fleet* in the operator's
// namespace into a single status pill. It folds:
//   - provisioner/ctrlplugin Deployments (readyReplicas/replicas)
//   - node-plugin DaemonSets (numberReady/desiredNumberScheduled)
//
// The controller-manager is deliberately NOT counted: its own readiness IS the
// CSIOperator row's status
// (Running/Progressing), so folding it in made a driverless install — where the
// fleet is legitimately empty — report the controller's rollout as a red "Down"
// fleet next to a green "Running" operator, two verdicts on one Deployment.
//
// status is "Healthy" (everything ready), "Degraded" (some ready), "Down"
// (nothing ready) or "None" when the lists were read and there are simply no
// driver workloads — never a false "Down". Returns nil if either workload list
// could not be read, so the state stays genuinely unknown.
//
// "None" and nil must stay distinct all the way to the UI: both used to collapse
// to "" and the list page rendered a bare "—" for either, so "no drivers
// installed" (a normal state right after installing the operator) was
// indistinguishable from "we could not read the cluster". The detail page always
// said "No drivers installed" because it derives from the live driver list.
// ponytail: matches by workload role substring to cover both Rook's built-in
// CSI and ceph-csi-operator naming; refine the match if a distro differs.
func (d *EventBasedCephDiscoverer) scanCSIHealth(namespace string, idx *workloadIndex) map[string]interface{} {
	var workloads [][2]int
	var controller, node bool

	// BOTH listings must be read, exactly like csiWorkloadReadiness: a workload
	// missing from a half-read snapshot is indistinguishable from one that does
	// not exist, so counting only the Deployments would publish "Healthy" for a
	// driver whose nodeplugin DaemonSet is entirely down. Either read failing
	// leaves the state genuinely unknown (nil), never a wrong verdict.
	deps, err := idx.deploymentsIn(namespace)
	if err != nil {
		return nil
	}
	sets, err := idx.daemonSetsIn(namespace)
	if err != nil {
		return nil
	}

	for i := range deps {
		it := &deps[i]
		// Same classification the CSIOperator row is discovered by, so the
		// controller can never also be counted as a driver workload.
		if operatorKind(it) == "CSIOperator" {
			continue
		}
		if !workloadNameHas(it, "provisioner") && !workloadNameHas(it, "ctrlplugin") {
			continue
		}
		if !cephCSIWorkload(it) {
			continue
		}
		controller = true
		workloads = append(workloads, workloadReadiness(it.Object, false))
	}

	for i := range sets {
		it := &sets[i]
		if !workloadNameHas(it, "plugin") || !cephCSIWorkload(it) {
			continue
		}
		node = true
		workloads = append(workloads, workloadReadiness(it.Object, true))
	}

	status := readinessHealth(workloads)
	if len(workloads) > 0 && (!controller || !node) {
		status = ""
	}

	return map[string]interface{}{"status": status}
}

// scanCSIProfiles discovers the ceph-csi-operator connection model
// (csi.ceph.io/v1 CephConnection + ClientProfile) and resolves which
// CephCluster each CR belongs to. The CRs carry no cluster reference — a
// CephConnection only lists monitor addresses — so ownership is derived by
// matching those monitors against each Rook cluster's rook-ceph-mon-endpoints
// ConfigMap; the winning namespace is recorded as _cefiro.cluster_namespace.
// ClientProfiles inherit it through their cephConnectionRef. The API's
// StorageClass queries join through it to attribute csi-operator
// StorageClasses (whose clusterID names a ClientProfile) to the right cluster.
// Same abort contract as the scans above: a list failure means a partial
// snapshot, so return the error without emitting the completion signal.
func (d *EventBasedCephDiscoverer) scanCSIProfiles(ctx context.Context, rec *listingRecorder, batcher *fullScanBatcher) error { // NOSONAR -- profile scan correlates all CSI resources in one snapshot
	// Both kinds are read whole before either is reported: a profile's cluster
	// comes from its connection. An absent kind (ceph-csi-operator not
	// installed) reads as empty. A listing covers its watcher only once its
	// objects are in the batcher (criterion 18), which rec ensures: the scan
	// publishes it only when the source succeeded (scanRun.run).
	listed := map[string][]unstructured.Unstructured{}
	for _, k := range csiKinds {
		if k.source != csiProfilesSource {
			continue
		}
		if err := d.listPresent(ctx, rec, k.gvk, kube.ListOptions{}, func(page *unstructured.UnstructuredList) error {
			listed[k.stored] = append(listed[k.stored], page.Items...)
			return nil
		}); err != nil {
			return err
		}
	}
	connections, profiles := listed["CephConnection"], listed["ClientProfile"]
	if len(connections) == 0 && len(profiles) == 0 {
		return nil
	}
	monHosts, err := d.monHostsByNamespace(ctx)
	if err != nil {
		return err
	}
	emit := func(kind string, item *unstructured.Unstructured, clusterNS string) error {
		// Always written, never omitted — see the _cefiro merge note on the
		// CSIDriver health key: an absent key is preserved by the API's shallow
		// merge, so a resolution that stops matching would keep the stale
		// namespace indefinitely instead of reading as unresolved.
		return batcher.addObject(kind, item, d.enrichData(item.Object, map[string]interface{}{"cluster_namespace": clusterNS}))
	}

	connNS := make(map[string]string) // "namespace/name" → resolved cluster namespace
	for i := range connections {
		conn := &connections[i]
		ns := connectionClusterNamespace(conn.Object, monHosts)
		if ns != "" {
			connNS[conn.GetNamespace()+"/"+conn.GetName()] = ns
		}
		if err := emit("CephConnection", conn, ns); err != nil {
			return err
		}
	}
	for i := range profiles {
		prof := &profiles[i]
		ref, _, _ := unstructured.NestedString(prof.Object, "spec", "cephConnectionRef", "name")
		if err := emit("ClientProfile", prof, connNS[prof.GetNamespace()+"/"+ref]); err != nil {
			return err
		}
	}
	return nil
}

// monHostsByNamespace reads the monitor hosts of each Rook cluster namespace
// from its rook-ceph-mon-endpoints ConfigMap (selected by name: it carries no
// labels), page by page.
func (d *EventBasedCephDiscoverer) monHostsByNamespace(ctx context.Context) (map[string]map[string]struct{}, error) {
	monHosts := make(map[string]map[string]struct{})
	err := d.forEachResourcePage(ctx, nil, configMapGVK, kube.ListOptions{FieldSelector: monEndpointsSelector}, func(page *unstructured.UnstructuredList) error {
		for _, cm := range page.Items {
			endpoints, _, _ := unstructured.NestedString(cm.Object, "data", "data")
			if hosts := monEndpointHosts(endpoints); len(hosts) > 0 {
				monHosts[cm.GetNamespace()] = hosts
			}
		}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("error listing rook-ceph-mon-endpoints configmaps: %w", err)
	}
	return monHosts, nil
}

// connectionClusterNamespace is the Rook cluster namespace whose monitors a
// CephConnection lists, "" when none or more than one cluster's do. Host-only
// matching accommodates msgr1/msgr2 ports, but shared hosts or mixed monitor
// lists cannot prove ownership.
func connectionClusterNamespace(obj map[string]interface{}, monHosts map[string]map[string]struct{}) string {
	mons, _, _ := unstructured.NestedSlice(obj, "spec", "monitors")
	candidate := ""
	for _, m := range mons {
		addr, _ := m.(string)
		h := addrHost(strings.TrimSpace(addr))
		for ns, hosts := range monHosts {
			if _, ok := hosts[h]; !ok {
				continue
			}
			if candidate != "" && candidate != ns {
				return ""
			}
			candidate = ns
		}
	}
	return candidate
}

// isCephDriver reports whether a provisioner/driver string is one of the Ceph
// CSI drivers. Rook installs them as "[<prefix>.]rbd.csi.ceph.com" and
// "[<prefix>.]cephfs.csi.ceph.com", so the suffix is the reliable part.
func isCephDriver(name string) bool {
	return strings.HasSuffix(name, ".csi.ceph.com")
}

// scopedClaimKind reports whether a kind is one of the three that leave the
// cluster only when Ceph-backed (agent-data-scope criterion 8): the
// PersistentVolumeClaims, VolumeSnapshots and VolumeGroupSnapshots.
func scopedClaimKind(kind string) bool {
	switch kind {
	case "PersistentVolumeClaim", "VolumeSnapshot", "VolumeGroupSnapshot":
		return true
	}
	return false
}

// claimBacking is whether a claim or snapshot is Ceph-backed, as far as the
// classes known tell.
type claimBacking int

const (
	// backingUndecided: the class is not among the known ones (created since,
	// deleted, or none named, or no scan published yet) and the object does not
	// record a Ceph driver either. Fail closed: not reported.
	backingUndecided claimBacking = iota
	// backingCeph: its class's provisioner or driver, or the driver recorded for
	// the object itself, is a Ceph CSI driver.
	backingCeph
	// backingOther: its class's driver, or the one recorded for an object that
	// names no class, is known and is not a Ceph CSI one.
	backingOther
)

// provisionerAnnotations are where a claim records its provisioner, in the order
// they are read.
var provisionerAnnotations = []string{agentwire.ProvisionerAnnotation, agentwire.ProvisionerAnnotationBeta}

// backingOfClaim decides a scoped kind's object through the known classes
// ("<class kind>/<name>" -> Ceph-backed), the one predicate of the storage
// allowlist (collectCephStorageObject), and through what the object records of
// its own driver, which outlives a deleted class: its volumes and snapshots go
// on. A snapshot is bound to a content that names its driver (known under
// "<content kind>/<name>"). A claim records its provisioner in an annotation,
// which decides only while its class is not known: a restore from a backup
// copies the annotation of the cluster the claim came from, so a claim of a
// Ceph class may name another driver. For that reason another driver leaves the
// claim of a class not known yet undecided: the class may be a Ceph one created
// just before it, which the next scan lists. An object that names no class and records
// nothing is undecided: a statically provisioned claim is not recognised as
// Ceph-backed.
func backingOfClaim(kind string, obj map[string]interface{}, classes map[string]bool) claimBacking {
	sk, ok := storageKindOf(kind)
	if !ok || sk.classKind == "" {
		return backingUndecided
	}
	if sk.content != "" {
		if content, _, _ := unstructured.NestedString(obj, "status", sk.contentField); content != "" && classes[sk.content+"/"+content] {
			return backingCeph
		}
	}
	class, _, _ := unstructured.NestedString(obj, "spec", sk.classField)
	if class != "" {
		if ceph, seen := classes[sk.classKind+"/"+class]; ceph {
			return backingCeph
		} else if seen {
			return backingOther
		}
	}
	if kind != "PersistentVolumeClaim" {
		return backingUndecided
	}
	for _, annotation := range provisionerAnnotations {
		switch p, _, _ := unstructured.NestedString(obj, "metadata", "annotations", annotation); {
		case isCephDriver(p):
			return backingCeph
		case p != "" && class != "":
			return backingUndecided
		case p != "":
			return backingOther
		}
	}
	return backingUndecided
}

// bucketClassKind is the class kind of the bucket claims in the storage
// allowlist: the StorageClasses already scanned, told apart by whether their
// provisioner is a Rook bucket provisioner instead of a Ceph CSI driver.
const bucketClassKind = "BucketStorageClass"

// scannedClassKind is the scanned kind whose listing yields the classes of a
// class kind: the bucket classes are StorageClasses.
func scannedClassKind(classKind string) string {
	if classKind == bucketClassKind {
		return "StorageClass"
	}
	return classKind
}

// isRookBucketProvisioner reports whether a StorageClass provisioner is a Rook
// bucket provisioner: "ceph.rook.io/bucket", or "<prefix>.ceph.rook.io/bucket"
// when ROOK_OBC_PROVISIONER_NAME_PREFIX or the watch namespace set one.
func isRookBucketProvisioner(name string) bool {
	return name == "ceph.rook.io/bucket" || strings.HasSuffix(name, ".ceph.rook.io/bucket")
}

// collectCephStorageObject records one scanned object into the event allowlist
// when it is backed by Ceph, and remembers every class and every snapshot
// content, and whether it is Ceph-backed, on the way.
// It relies on the scan visiting each class and content kind before the objects
// that name it.
//
// The cluster-scoped *Content bound to a snapshot is recorded under "default":
// that is where Kubernetes files events for objects with no namespace of their
// own, and those events are precisely where a failed snapshot states its
// reason. The PersistentVolume behind a claim is not recorded (OD-B28, see
// storageEventKinds).
func collectCephStorageObject(kind string, obj map[string]interface{}, cephClasses map[string]bool, note func(namespace, name, uid string)) { // NOSONAR -- cohesive protocol/orchestration contract keeps its fail-closed branches aligned.
	name, _, _ := unstructured.NestedString(obj, "metadata", "name")
	namespace, _, _ := unstructured.NestedString(obj, "metadata", "namespace")
	uid, _, _ := unstructured.NestedString(obj, "metadata", "uid")
	if name == "" {
		return
	}
	classKey := func(k, n string) string { return k + "/" + n }

	switch kind {
	case "StorageClass":
		p, _, _ := unstructured.NestedString(obj, "provisioner")
		cephClasses[classKey("StorageClass", name)] = isCephDriver(p)
		cephClasses[classKey(bucketClassKind, name)] = isRookBucketProvisioner(p)
	case "VolumeSnapshotClass":
		drv, _, _ := unstructured.NestedString(obj, "driver")
		cephClasses[classKey("VolumeSnapshotClass", name)] = isCephDriver(drv)
	case "VolumeGroupSnapshotClass":
		drv, _, _ := unstructured.NestedString(obj, "driver")
		cephClasses[classKey("VolumeGroupSnapshotClass", name)] = isCephDriver(drv)
	case "VolumeSnapshotContent", "VolumeGroupSnapshotContent":
		drv, _, _ := unstructured.NestedString(obj, "spec", "driver")
		cephClasses[classKey(kind, name)] = isCephDriver(drv)
	default:
		sk, ok := storageKindOf(kind)
		if !ok || sk.eventsOnly {
			return
		}
		// ponytail: a claim is matched through its class or its recorded
		// provisioner (backingOfClaim). A statically provisioned claim, which has
		// neither, is not recognised as ours
		// and its events are not shipped; resolving those would mean listing
		// PVs, which the API reads live instead. A bucket claim is matched
		// through its class's bucket provisioner (one of another provisioner,
		// or of no class, is not ours). The Rook identity and multisite kinds
		// have no class: the group alone says they are ours, and the events of
		// a user, topic or notification in an application namespace ship,
		// nothing else of the namespace does.
		if sk.classKind != "" && backingOfClaim(kind, obj, cephClasses) != backingCeph {
			return
		}
		note(namespace, kind+"/"+name, uid)
		if sk.content != "" {
			if c, _, _ := unstructured.NestedString(obj, "status", sk.contentField); c != "" {
				note(metav1.NamespaceDefault, sk.content+"/"+c, "")
			}
		}
	}
}

// isManagedCSIDriver reports whether a ceph-csi Driver CR name is one Cefiro
// manages: the rbd and cephfs drivers ("[<prefix>.]rbd.csi.ceph.com" /
// "[<prefix>.]cephfs.csi.ceph.com"). NFS and NVMe-oF drivers are out of scope
// and are not reported at all. Same name rule as the API's csiDriverType.
func isManagedCSIDriver(name string) bool {
	return strings.Contains(name, "rbd") || strings.Contains(name, "cephfs")
}

// scanCSIDrivers discovers the ceph-csi-operator's admin-managed CRs — the
// Driver CRs (rbd and cephfs only, see isManagedCSIDriver) and the
// OperatorConfig CR (driver defaults) — and emits them as the first-class kinds
// "CSIDriver"/"CSIOperatorConfig". Both are csi.ceph.io/v1, namespaced, and
// co-located with the CSI operator; the API attributes them to a CSIOperator by
// namespace+agent. This makes CSI driver detection independent of the Rook
// operator instead of a live per-operator read. Same abort contract as the
// sibling scans: a list failure means a partial snapshot, so return the error
// without emitting the completion signal (a missing CRD is not a failure — the
// operator isn't installed).
func (d *EventBasedCephDiscoverer) scanCSIDrivers(ctx context.Context, rec *listingRecorder, batcher *fullScanBatcher, idx *workloadIndex, ev *operatorEvidence) error { // NOSONAR -- driver scan assembles the complete correlated health record
	// Per-namespace plugin workload readiness, fetched lazily (one Deployment +
	// one DaemonSet list per namespace with drivers) to derive each driver's
	// health — the Driver CRD's status is an empty object (the operator never
	// writes a phase), so plugin readiness is the only real health signal.
	readinessByNS := map[string]map[string][2]int{}
	// An absent kind (ceph-csi-operator not installed) reports nothing.
	for _, k := range csiKinds {
		if k.source != csiDriversSource {
			continue
		}
		err := d.listPresent(ctx, rec, k.gvk, kube.ListOptions{}, func(page *unstructured.UnstructuredList) error {
			for i := range page.Items {
				if err := d.reportCSIConfig(k, &page.Items[i], readinessByNS, batcher, idx, ev); err != nil {
					return err
				}
			}
			return nil
		})
		if err != nil {
			return err
		}
	}
	ev.csiKnown = true
	return nil
}

// reportCSIConfig records one Driver or OperatorConfig as evidence that its
// namespace runs ceph-csi and reports it, a Driver only when Cefiro manages
// it and with its health rolled up from its plugin workloads.
func (d *EventBasedCephDiscoverer) reportCSIConfig(k csiKind, item *unstructured.Unstructured, readinessByNS map[string]map[string][2]int, batcher *fullScanBatcher, idx *workloadIndex, ev *operatorEvidence) error {
	// Any Driver or OperatorConfig, reported or not, is evidence
	// that its namespace runs ceph-csi (operatorEvidence).
	ev.csiConfigs[item.GetNamespace()] = struct{}{}
	if k.gvk.Kind == "Driver" {
		ev.drivers[item.GetNamespace()] = struct{}{}
	}
	var rollup map[string]interface{}
	if k.gvk.Kind == "Driver" {
		if !isManagedCSIDriver(item.GetName()) {
			return nil
		}
		ns := item.GetNamespace()
		readiness, ok := readinessByNS[ns]
		if !ok {
			var err error
			if readiness, err = d.csiWorkloadReadiness(ns, idx); err != nil {
				return err
			}
			readinessByNS[ns] = readiness
		}
		// Write the key even when empty. The API merges _cefiro shallowly
		// (jsonb `existing || incoming`), so an OMITTED key keeps whatever
		// value was last reported — forever. That froze a driver at
		// "Healthy" after its plugin workloads disappeared, and both the UI
		// and the alert evaluator read the frozen value off a row whose
		// last_reported_at is perfectly fresh. Consumers already treat ""
		// as unknown.
		rollup = map[string]interface{}{"health": csiDriverHealth(readiness, item.GetName())}
	}
	return batcher.addObject(k.stored, item, d.enrichData(item.Object, rollup))
}

// csiWorkloadReadiness lists the Deployments and DaemonSets in a namespace and
// returns each workload's (ready, desired) counts keyed by name. Feeds the
// per-driver health rollup.
//
// Both lists must be read for the result to mean anything: a workload missing
// from the map is indistinguishable from a workload that does not exist, so a
// half-read map rolls a driver whose nodeplugin DaemonSet is entirely down up as
// "Healthy". A failed list therefore aborts the scan rather than downgrading the
// snapshot, per the contract on scanCSIDrivers above.
func (d *EventBasedCephDiscoverer) csiWorkloadReadiness(namespace string, idx *workloadIndex) (map[string][2]int, error) {
	out := map[string][2]int{}
	deps, err := idx.deploymentsIn(namespace)
	if err != nil {
		return nil, fmt.Errorf("error listing Deployments in %s: %w", namespace, err)
	}
	for i := range deps {
		it := &deps[i]
		if strings.HasSuffix(it.GetName(), "-ctrlplugin") {
			out[it.GetName()] = workloadReadiness(it.Object, false)
		}
	}
	sets, err := idx.daemonSetsIn(namespace)
	if err != nil {
		return nil, fmt.Errorf("error listing DaemonSets in %s: %w", namespace, err)
	}
	for i := range sets {
		it := &sets[i]
		if strings.HasSuffix(it.GetName(), "-nodeplugin") {
			out[it.GetName()] = workloadReadiness(it.Object, true)
		}
	}
	return out, nil
}

// csiDriverHealth rolls one driver's plugin workloads — the
// "<driver>-ctrlplugin" Deployment and "<driver>-nodeplugin" DaemonSet — into
// Healthy / Degraded / Down (same verdicts as the operator-level scanCSIHealth).
// "" when either workload is missing (the operator hasn't reconciled the Driver
// CR). The readiness map must be complete for the rollup to mean anything, which
// is why csiWorkloadReadiness fails rather than returning a partial one.
func csiDriverHealth(readiness map[string][2]int, driverName string) string {
	workloads := make([][2]int, 0, 2)
	for _, suffix := range []string{"-ctrlplugin", "-nodeplugin"} {
		rt, ok := readiness[driverName+suffix]
		if !ok {
			return ""
		}
		workloads = append(workloads, rt)
	}
	return readinessHealth(workloads)
}

// monEndpointHosts parses a rook-ceph-mon-endpoints payload
// ("a=10.0.0.1:6789,b=10.0.0.2:6789") into the set of monitor hosts. The rule
// is the retirement's too (resourcepolicy.MonEndpointHosts).
func monEndpointHosts(endpoints string) map[string]struct{} {
	return resourcepolicy.MonEndpointHosts(endpoints)
}

// addrHost strips the port from a monitor address, tolerating bare hosts and
// IPv6 brackets (resourcepolicy.AddrHost).
func addrHost(addr string) string {
	return resourcepolicy.AddrHost(addr)
}

// scanRookConfigMaps discovers the rook-ceph-operator-config ConfigMap and
// appends it to the full-scan ChangeSet.
func (d *EventBasedCephDiscoverer) scanRookConfigMaps(ctx context.Context, rec *listingRecorder, batcher *fullScanBatcher) error {
	// Select the operator ConfigMap by name, not by label: upstream Rook's
	// rook-ceph-operator-config (installed via `kubectl apply -f operator.yaml`)
	// has no labels, so operator=rook,storage-backend=ceph misses it on the most
	// common "monitor an existing cluster" path. metadata.name matches exactly one
	// CM across every install method and needs no name-skip filtering below.
	return d.listPresent(ctx, rec, configMapGVK, kube.ListOptions{FieldSelector: operatorConfigSelector}, func(page *unstructured.UnstructuredList) error {
		for i := range page.Items {
			// Enrich like every other kind (and like this object's own watch-event
			// path): the API merge preserves an absent _cefiro subtree, so a
			// helm_managed value set once by an event could never be corrected by
			// full scans if we sent the ConfigMap bare.
			if err := batcher.addObject("ConfigMap", &page.Items[i], d.enrichData(page.Items[i].Object, nil)); err != nil {
				return err
			}
		}
		return nil
	})
}

// listPresent pages through gvk's listing in scope, recording it in rec
// (forEachResourcePage),
// wrapping a failure with the kind. A kind cached discovery does not know
// (CRDNotFoundError) is read as not installed, nil with nothing consumed, only
// when kube.ConfirmAbsent confirms it; otherwise the listing fails. Discovery
// can briefly omit a whole CRD group during an HA apiserver restart; read as
// an absence, the scan would still emit its trailer and the API would sweep
// every live row of that kind. kube.ConfirmAbsent makes the call, the same one
// the capacity census makes: a built-in kind (kube.IsBuiltinGroup: no dot, or
// one of Kubernetes' own groups such as storage.k8s.io) is never absent, and a
// CRD kind is absent only when the resource reader confirms its CRD is gone.
// Every kube.ResourceObserver carries that check, so a reader without it
// cannot get here.
func (d *EventBasedCephDiscoverer) listPresent(ctx context.Context, rec *listingRecorder, gvk schema.GroupVersionKind, scope kube.ListOptions, consume func(*unstructured.UnstructuredList) error) error {
	err := d.forEachResourcePage(ctx, rec, gvk, scope, consume)
	var crdErr *kube.CRDNotFoundError
	switch {
	case err == nil:
		return nil
	case !errors.As(err, &crdErr):
		return fmt.Errorf("error listing %s: %w", gvk.Kind, err)
	}
	if cerr := kube.ConfirmAbsent(ctx, d.resourceManager, gvk); cerr != nil {
		return fmt.Errorf("%s unknown to discovery but not confirmed absent: %w", gvk.Kind, cerr)
	}
	rec.noteAbsent(gvk.GroupKind())
	d.logger.Info("CRD not installed on this cluster, skipping kind", "kind", gvk.Kind)
	return nil
}

// forEachResourcePage streams one listing of gvk through bounded pages, in
// scope: its namespace ("" is every namespace), its label and field selectors,
// and MetadataOnly for a walk that needs only the items' metadata. Each page
// has 30 s. A walk that completes is recorded in rec (nil
// records nothing) under that scope with the first page's resourceVersion (the
// snapshot every continue page belongs to), so a watch of the same collection
// can start from it (watch_resume.go). A missing page or a continue token the walk already
// followed fails it (kube.ForEachPage), and with it the scan source. A
// failure after consumed pages suppresses the scan trailer at the caller.
func (d *EventBasedCephDiscoverer) forEachResourcePage(ctx context.Context, rec *listingRecorder, gvk schema.GroupVersionKind, scope kube.ListOptions, consume func(*unstructured.UnstructuredList) error) error {
	opts := kube.ListOptions{Namespace: scope.Namespace, LabelSelector: scope.LabelSelector, FieldSelector: scope.FieldSelector, MetadataOnly: scope.MetadataOnly, Limit: fullScanPageLimit, SinglePage: true}
	first, pages := "", 0
	err := kube.ForEachPage(ctx, metav1.ListOptions{}, func(ctx context.Context, page metav1.ListOptions) (*unstructured.UnstructuredList, error) {
		opts.Continue = page.Continue
		pageCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
		defer cancel()
		return d.resourceManager.ListResources(pageCtx, gvk, opts)
	}, func(page *unstructured.UnstructuredList) error {
		if pages == 0 {
			first = page.GetResourceVersion()
		}
		pages++
		return consume(page)
	})
	if kube.IsPagingRefusal(err) {
		return fmt.Errorf("listing %s: %w", gvk, err)
	}
	if err != nil {
		return err
	}
	rec.note(gvk, opts, first)
	return nil
}
