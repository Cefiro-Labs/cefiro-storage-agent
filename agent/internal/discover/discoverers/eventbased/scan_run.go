package eventbased

import (
	"context"
	"errors"
	"fmt"

	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/discover/core"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kube"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/agentwire"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// scanSource is one source of the full scan: a scanned kind's listing, or a
// scan that derives rows (the operators, the CSI CRs, the workloads).
type scanSource struct {
	// name labels its failures in
	// cefiro_storage_agent_discover_full_scan_source_failures_total.
	name string
	// gatesNamespaces says the source feeds the Rook namespace set, so it
	// gates its publication: its failure keeps the published set instead of
	// narrowing it (criterion 28).
	gatesNamespaces bool
	// reportsIndex says the source reports objects of the workload index's
	// listings: those cover their watches only when every such source
	// succeeded (criterion 18).
	reportsIndex bool
	// scan runs the source, recording its completed listings in rec.
	scan func(ctx context.Context, rec *listingRecorder) error
}

// scanSources are the scan's sources in the order it runs them. Three orders
// matter. Every class kind is listed before the object kinds that name it
// (scannedKinds), so one pass classifies the storage objects. The CephCluster
// listing and the ceph-csi-operator's Driver and OperatorConfig CRs run before
// the operator scans: they are the evidence that admits an operator
// (operatorEvidence). The workloads run last: they read the Rook namespace
// set, which is complete only once the CephCluster listing and both operator
// scans have fed it.
func (r *scanRun) scanSources() []scanSource {
	d, batcher, idx, ev := r.d, r.batcher, r.idx, r.evidence
	sources := make([]scanSource, 0, len(scannedKinds)+6)
	for _, gvk := range scannedKinds {
		if gvk.Kind == clientProfileMappingKind {
			continue // after the Driver CRs, below
		}
		if gvk.Kind == networkFenceKind {
			// The fence classes classify the fences: read first, never reported.
			sources = append(sources, scanSource{name: networkFenceClassKind, scan: func(ctx context.Context, _ *listingRecorder) error {
				return r.classifyKind(ctx, networkFenceClassGVK)
			}})
		}
		// The CephClusters' namespaces are part of the Rook namespace set.
		gates := gvk.Kind == "CephCluster"
		sources = append(sources, scanSource{name: gvk.Kind, gatesNamespaces: gates, scan: func(ctx context.Context, rec *listingRecorder) error {
			return r.listKind(ctx, rec, gvk, gates)
		}})
	}
	return append(sources,
		// The ceph-csi-operator's admin-managed CRs (Driver + OperatorConfig),
		// persisted as first-class resources so CSI driver detection/listing is
		// independent of the Rook operator. Their namespaces are evidence for a
		// CSI operator there; when they cannot be read, a CSI operator that
		// needs them leaves the namespace set undecided (finish).
		scanSource{name: csiDriversSource, scan: func(ctx context.Context, rec *listingRecorder) error {
			return d.scanCSIDrivers(ctx, rec, batcher, idx, ev)
		}},
		// The ClientProfileMappings, where a csi.ceph.io Driver says the driver
		// lives (failoverScope).
		scanSource{name: clientProfileMappingKind, scan: func(ctx context.Context, rec *listingRecorder) error {
			r.failoverSeen.driverNamespaces = ev.driverNamespaces()
			return r.listKind(ctx, rec, mappingGVK, false)
		}},
		scanSource{name: "rook operators", gatesNamespaces: true, reportsIndex: true, scan: func(context.Context, *listingRecorder) error {
			return d.scanRookOperators(batcher, r.rookNS, idx, ev)
		}},
		// The standalone ceph-csi-operator is discovered independently of the
		// Rook operator (Cefiro >=1.20 deploys ceph-csi separately). Its
		// namespaces join the set so the event scanner scopes to them too.
		scanSource{name: "csi operators", gatesNamespaces: true, reportsIndex: true, scan: func(context.Context, *listingRecorder) error {
			return d.scanCSIOperators(batcher, r.rookNS, idx, ev)
		}},
		scanSource{name: "rook configmaps", scan: func(ctx context.Context, rec *listingRecorder) error {
			return d.scanRookConfigMaps(ctx, rec, batcher)
		}},
		scanSource{name: csiProfilesSource, scan: func(ctx context.Context, rec *listingRecorder) error {
			return d.scanCSIProfiles(ctx, rec, batcher)
		}},
		// Workload read model (Pods/Deployments/DaemonSets in the tracked
		// namespaces).
		scanSource{name: "workloads", reportsIndex: true, scan: func(ctx context.Context, rec *listingRecorder) error {
			return d.scanWorkloads(ctx, rec, batcher, r.rookNS, idx)
		}},
	)
}

// scanRun is one full scan's state: the batcher its sources add to, the
// workload index they share, what they collect for the published scope, and
// what failed. runFullScan builds one per scan; nothing of it outlives the
// scan but what it publishes.
//
// A failure listing/scanning ONE resource source must never take down the
// whole agent (a hard error here aborts discovery → the reporting service
// fails to start → the connection monitor reboots the pod, i.e. a crash
// loop). Instead every source is best-effort: log the failure, remember the
// scan was partial, and keep going with what we CAN discover. The partial
// data we did gather is still emitted (upserts are additive and safe). The
// one thing a partial scan must NOT do is emit the completion signal
// (IsFinalBatch=true): the API keys stale-cleanup on it and would delete
// live-but-unlisted rows. So on any partial we suppress the trailer and retry
// next cycle — data-safe AND no crash.
//
// A CONFIRMED CRDNotFound is NOT a partial: the kind cannot exist on this
// cluster, so there are no rows to miss. Discovery's word alone is not
// enough (see listPresent): unconfirmed, it fails the source. Forbidden IS a
// partial: the objects are alive and only our RBAC changed, so letting the
// trailer through would have the API delete every row of that kind (see
// listKind).
type scanRun struct {
	// Full cluster-wide collections for which every item was emitted.
	collectionMembership map[string][]byte
	d                    *EventBasedCephDiscoverer
	// ctx bounds every read: the scan's budget, or the discoverer's stop.
	ctx     context.Context
	batcher *fullScanBatcher
	// idx holds one Deployment walk and the per-namespace Deployment and
	// DaemonSet listings for the whole scan; the operator scans, the CSI
	// rollups and the workload read model all read from it instead of
	// re-listing (see workload_index.go).
	idx *workloadIndex

	// listings are the listings this scan publishes for watch resumption.
	// Each source records into its own recorder, merged here only when it
	// succeeds (run). idxListings are the workload index's, read by several
	// sources, so they get their own recorder (publish).
	listings, idxListings *listingRecorder

	// rookNS is the namespaces where Rook actually lives (the CephClusters'
	// and both admitted operators'), recorded so the periodic event scan can
	// scope itself to them instead of scraping every namespace's events off
	// the customer cluster.
	rookNS map[string]struct{}
	// evidence is what admits an operator candidate, and the selectors of the
	// admitted ones (operatorEvidence).
	evidence *operatorEvidence
	// storage is the storage objects Cefiro manages, as namespace -> set of
	// "<kind>/<name>". These live in tenant application namespaces, not
	// Rook's; the event scan covers them so a PVC or snapshot stuck in Pending
	// carries the controller's reason instead of an empty timeline.
	//
	// It is an ALLOWLIST OF NAMES, not just a namespace set, and it holds only
	// CEPH-BACKED objects. A tenant namespace routinely mixes provisioners — a
	// Rook PVC next to a local-path or vendor-CSI one — and those other teams'
	// event messages embed their pod names, node names, host paths and driver
	// errors. Shipping a whole namespace's storage events to the SaaS because
	// one PVC in it happens to be ours is not ours to do.
	storage map[string]map[string]string
	// classes is every storage class and snapshot content, Ceph-backed (true)
	// or not, collected as the scan walks them: "<kind>/<name>" -> Ceph-backed.
	// scannedKinds lists every one before the objects that reference it, so one
	// pass suffices.
	classes map[string]bool
	// failoverSeen is what this scan saw of mirroring failover's scope: the
	// replication and fence classes, and the Driver namespaces.
	failoverSeen failoverScope
	// listed is the scanned kinds whose listing completed (or whose CRD is
	// confirmed absent). The storage classes are published per class kind
	// from it, so a failed class listing keeps them (publishStorageScope).
	listed map[string]bool
	// cutSources is the sources the cut skipped or stopped (cut): they did
	// not fail on their own, so the storage allowlist keeps what was
	// published for their kinds (publishStorageScope).
	cutSources map[string]bool

	// incomplete makes the scan partial: a source failed or did not run.
	incomplete bool
	// nsIncomplete is the completeness of the ROOK NAMESPACE SET, tracked
	// separately from the scan's: a source that feeds it failed.
	// Gating its publication on the whole scan meant one unrelated
	// permanently-failing source (e.g. groupsnapshot.storage.k8s.io returning
	// 403 because the ClusterRole was never re-applied) left the event
	// scanner (scanEvents returns early on an empty set), the per-namespace
	// workload watchers and logtail with NO namespaces for the process
	// lifetime, on an agent that still reports "online". The guard the gate
	// exists for — a failed source must never NARROW the published set — is
	// preserved: it just keys on the sources that actually feed the set.
	nsIncomplete bool
	// indexIncomplete says a source that reports the workload index's
	// objects failed or did not run.
	indexIncomplete bool
	// sharedFailureCounted says the failure of a read the operator scans
	// share (workloadIndex.sharedReadFailed) was counted, under the first
	// source that read it.
	sharedFailureCounted bool
	// cut is set once the scan cannot go on: its read budget ended or the
	// discoverer is stopping (ctx), or a batch could not be emitted, which
	// only happens once one of those did. Every later source would then fail
	// at once for that reason and not its own, so none runs, and the cut is
	// counted once (criterion 17) instead of as a failure of each source left.
	cut bool
}

// runFullScan lists every tracked resource kind and emits the full snapshot as
// one or more size-bounded ChangeSets followed by an empty completion signal.
// It reads within ctx, whose deadline is the scan's read budget
// (streamingFullScan sets it). It reports partial when a source could not be
// read: it emitted what it read and no completion signal. An error means a
// set could not be emitted.
func (d *EventBasedCephDiscoverer) runFullScan(ctx context.Context, emit func(*core.ChangeSet) error) (partial bool, err error) {
	scanStart := time.Now()
	d.claims.begin()
	defer d.claims.end()
	if err := d.reportCapacityClusters(ctx, emit); err != nil {
		return false, err
	}
	idxListings := newListingRecorder()
	r := &scanRun{
		d:            d,
		ctx:          ctx,
		batcher:      &fullScanBatcher{emit: emit, scanTime: scanStart},
		idx:          newWorkloadIndex(ctx, d, idxListings),
		listings:     newListingRecorder(),
		idxListings:  idxListings,
		rookNS:       make(map[string]struct{}),
		evidence:     newOperatorEvidence(),
		storage:      make(map[string]map[string]string),
		classes:      make(map[string]bool),
		failoverSeen: newFailoverScope(),
		listed:       make(map[string]bool),
		cutSources:   make(map[string]bool),
	}
	for _, src := range r.scanSources() {
		r.run(src)
	}
	return r.finish(emit, scanStart)
}

// run runs one source unless the scan was cut. A failure makes the scan
// partial; for a source that feeds the Rook namespace set it also keeps the
// published set, which would otherwise be narrowed. The source records its
// listings into its own recorder, merged into the scan's only when it
// succeeds: a listing whose objects never reached the batcher covers no watch
// (criterion 18).
func (r *scanRun) run(src scanSource) {
	var err error
	if !r.isCut(src.name) {
		rec := newListingRecorder()
		if err = src.scan(r.ctx, rec); err == nil {
			r.listings.merge(rec)
			return
		}
	}
	r.incomplete = true
	r.nsIncomplete = r.nsIncomplete || src.gatesNamespaces
	r.indexIncomplete = r.indexIncomplete || src.reportsIndex
	if err == nil || r.isCut(src.name) {
		// Skipped by the cut, or stopped by it: not a failure of its own.
		r.cutSources[src.name] = true
		return
	}
	// The two operator scans read one Deployment walk and one
	// ClusterRoleBinding read: the failure of either is counted once, under
	// the first of them. The bindings are read only after the walk
	// succeeded, so one scan fails at most one of them.
	if r.idx.sharedReadFailed(err) {
		if r.sharedFailureCounted {
			return
		}
		r.sharedFailureCounted = true
	}
	r.d.logger.Error("full scan: source failed, continuing with a partial scan", "source", src.name, "error", err)
	// Counted per source so a permanently failing source, which suppresses
	// every trailer, is visible without reading agent logs.
	core.IncFullScanSourceFailure(src.name)
}

// isCut reports whether the scan was cut (scanRun.cut), finding out from the
// batcher and ctx. The first time it finds the cause it logs it and, unless
// the discoverer is stopping, counts it once as scan_deadline.
func (r *scanRun) isCut(source string) bool {
	if r.cut {
		return true
	}
	cause := r.batcher.emitErr
	if cause == nil {
		cause = r.ctx.Err()
	}
	if cause == nil {
		return false
	}
	r.cut = true
	if errors.Is(cause, context.Canceled) {
		r.d.logger.Info("full scan: discoverer stopping, skipping the remaining sources", "source", source)
		return true
	}
	r.d.logger.Error("full scan cut short (read budget ended or a batch could not be sent), skipping the remaining sources", "source", source, "budget", r.d.scanBudget(), "error", cause)
	core.IncFullScanSourceFailure(scanDeadlineSource)
	return true
}

// listKind lists one scanned kind into the batcher, collecting on the way the
// Ceph CR baselines, the storage allowlist and classes, and, for a kind that
// gates it (gatesNamespaces), the Rook namespace set.
func (r *scanRun) listKind(ctx context.Context, rec *listingRecorder, gvk schema.GroupVersionKind, gatesNamespaces bool) error {
	kind := gvk.Kind
	baselines := r.d.beginCRListing(kind)
	allReported := true
	membership := []byte{}
	var snapshotVersion string
	var continuing bool
	err := r.d.listPresent(ctx, rec, gvk, kube.ListOptions{}, func(page *unstructured.UnstructuredList) error {
		if continuing {
			if snapshotVersion == "" || page.GetResourceVersion() != snapshotVersion {
				allReported = false
			}
		} else if page.GetContinue() != "" {
			continuing = true
			snapshotVersion = page.GetResourceVersion()
		}
		if page.GetAPIVersion() != gvk.GroupVersion().String() || page.GetKind() != gvk.Kind+"List" {
			allReported = false
		}
		for i := range page.Items {
			resource := &page.Items[i]
			if resource.GroupVersionKind() != gvk || resource.GetName() == "" {
				allReported = false
			}
			if allReported {
				membership = agentwire.AddCollectionName(membership, resource.GetNamespace(), resource.GetName())
			}

			// A claim or snapshot that is not Ceph-backed is neither
			// reported nor allowlisted (agent-data-scope criterion 8): this
			// scan listed every class and content before it, so an object of
			// a class it did not see that records no Ceph driver of its own
			// fails closed.
			if scopedClaimKind(kind) && backingOfClaim(kind, resource.Object, r.classes) != backingCeph {
				allReported = false
				continue
			}
			// An object of mirroring failover's kinds leaves the cluster only when
			// it belongs to the Ceph-CSI RBD driver (criterion 1): a class is
			// noted before the objects that name it, which this scan listed.
			if failoverScopedKind(kind) && !r.inFailoverScope(kind, resource.Object) {
				allReported = false
				continue
			}
			if err := r.batcher.addObject(kind, resource, r.d.enrichData(resource.Object, nil)); err != nil {
				return err
			}
			if gatesNamespaces && resource.GetNamespace() != "" {
				r.rookNS[resource.GetNamespace()] = struct{}{}
				r.evidence.clusters[resource.GetNamespace()] = struct{}{}
			}
			if baselines != nil {
				baselines.listed[resource.GetUID()] = crBaseline(kind, resource)
			}
			collectCephStorageObject(kind, resource.Object, r.classes, r.noteStorageObject)
		}
		return nil
	})
	r.d.finishCRListing(baselines, err == nil)
	// A missing RBAC grant on ONE optional kind must not abort the whole
	// full scan (which would take down the agent's entire discovery +
	// reporting). It fails the kind's source like any listing error, so the
	// scan goes on PARTIAL and the failure is counted under the kind: unlike
	// a missing CRD, the objects still exist, we just cannot see them, and a
	// "complete" scan without them makes the API's stale-cleanup delete
	// every live row of that kind the moment someone revokes the grant.
	if apierrors.IsForbidden(err) {
		return fmt.Errorf("agent lacks RBAC (grant get/list/watch): %w", err)
	}
	if err != nil {
		return err
	}
	if allReported {
		if r.collectionMembership == nil {
			r.collectionMembership = map[string][]byte{}
		}
		r.collectionMembership[gvk.GroupVersion().String()+"/"+gvk.Kind] = membership
	}
	r.listed[kind] = true
	if kind == "StorageClass" {
		// The bucket classes are told from the same listing.
		r.listed[bucketClassKind] = true
	}
	return nil
}

// inFailoverScope decides one object of mirroring failover's kinds from what
// this scan has listed so far; a class it did not see fails closed.
func (r *scanRun) inFailoverScope(kind string, obj map[string]interface{}) bool {
	r.failoverSeen.noteClass(kind, obj)
	s := r.failoverSeen
	s.published = true
	in, _ := s.decide(kind, obj)
	return in
}

// classifyKind lists a class kind whose objects are not reported, only noted,
// so the objects that name them can be decided.
func (r *scanRun) classifyKind(ctx context.Context, gvk schema.GroupVersionKind) error {
	err := r.d.listPresent(ctx, nil, gvk, kube.ListOptions{}, func(page *unstructured.UnstructuredList) error {
		for i := range page.Items {
			r.failoverSeen.noteClass(gvk.Kind, page.Items[i].Object)
		}
		return nil
	})
	if apierrors.IsForbidden(err) {
		return fmt.Errorf("agent lacks RBAC (grant get/list/watch): %w", err)
	}
	if err != nil {
		return err
	}
	r.listed[gvk.Kind] = true
	return nil
}

// noteStorageObject adds one object to the storage allowlist, with its UID
// (empty when the scan does not know it).
func (r *scanRun) noteStorageObject(namespace, name, uid string) {
	if namespace == "" || name == "" {
		return
	}
	if r.storage[namespace] == nil {
		r.storage[namespace] = make(map[string]string)
	}
	r.storage[namespace][name] = uid
}

// finish publishes what the scan may publish and ends it: the trailer when
// every source succeeded, partial otherwise, or the emit error.
func (r *scanRun) finish(emit func(*core.ChangeSet) error, scanStart time.Time) (partial bool, err error) {
	d := r.d
	// The workload index's listings (the cluster-wide Deployment walk, and
	// the per-namespace Deployment and DaemonSet listings) are read by several
	// sources. They cover their watches only when every source that reports
	// their objects succeeded: the operator scans and the workloads.
	if !r.indexIncomplete {
		r.listings.merge(r.idxListings)
	}

	// The storage allowlist and classes depend only on what this scan's
	// listings read, not on the trailer or the transport: publish them every
	// scan (scan-cycle criterion 25), keeping for the kinds the cut skipped or
	// stopped what was published (agent-data-scope criterion 7).
	d.publishStorageScope(r.storage, r.classes, r.listed, r.cutSources)
	d.publishFailoverScope(r.failoverSeen, r.listed, r.evidence.csiKnown)

	if err := r.batcher.flush(); err != nil {
		return false, err
	}

	// An emit failure is NOT an ordinary partial: return it (even if it surfaced
	// mid-scan through a per-source path and was recorded as "incomplete"), so the
	// scan is counted as errored and no trailer follows batches that never left.
	// Source-read failures never set emitErr, so they fall through to the
	// partial-scan handling below.
	if r.batcher.emitErr != nil {
		return false, r.batcher.emitErr
	}

	// Every batch is now in the change buffer, so each listing that completed is
	// a point a watch can resume from without a gap (watch_resume.go).
	d.publishListings(r.listings)

	// The Rook namespace scope is published on its own completeness (nsIncomplete),
	// NOT the scan's: an unrelated partial source must not starve the event
	// scanner, the workload watchers and logtail forever. Ordering relative to the
	// trailer is irrelevant — nothing downstream of it reads these. The
	// namespace of a CSI operator whose evidence could not be read keeps its
	// published membership: never narrowed by the failure, never added
	// without evidence.
	if !r.nsIncomplete {
		d.publishTrackedNamespaces(r.rookNS, r.evidence.operatorOnly(r.rookNS), r.evidence.undecided)
	}

	// Partial scan: emit what we gathered (already flushed) but NOT the completion
	// signal, so the API applies the upserts yet never runs stale-cleanup on an
	// incomplete picture. Return nil so the agent keeps running and the next
	// periodic full scan retries — a transient failure self-heals, never crashes.
	if r.incomplete {
		d.logger.Warn("full scan incomplete: some sources could not be listed; suppressing completion signal (no stale cleanup) and retrying next cycle")
		return true, nil
	}

	// Always emit a final empty batch to signal scan completion. TotalBatches
	// declares how many ChangeSets this cycle comprises — the data batches plus
	// this trailer — so the API can honor stale-cleanup only after receiving them
	// all. An empty cluster emits zero data batches, so TotalBatches=1 (just the
	// trailer): the API then cleans up correctly instead of skipping forever.
	// ScanTime is the scan's start, the same stamp as its data batches, so the
	// API binds the trailer to this scan's batches and no other.
	// KindAvailability rides the trailer only: the kinds this complete scan
	// confirmed absent (object-storage criterion 317). Present and empty says
	// the agent reports and nothing is missing.
	absent := make([]core.GroupKind, 0)
	for _, gk := range r.listings.confirmedAbsent() {
		absent = append(absent, core.GroupKind{Group: gk.Group, Kind: gk.Kind})
	}

	return false, emit(&core.ChangeSet{Metadata: core.ChangeMetadata{ScanTime: scanStart, ScanType: agentwire.ScanFull, TotalChanges: 0, IsFinalBatch: true, TotalBatches: r.batcher.emitted + 1, KindAvailability: &core.KindAvailability{ConfirmedAbsent: absent, CollectionMembership: r.collectionMembership}}})
}
