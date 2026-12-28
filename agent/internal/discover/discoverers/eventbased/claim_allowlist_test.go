package eventbased

import (
	"context"
	"maps"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/discover/core"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kube"

	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"
)

// The watch keeps claims in the storage allowlist itself (scan-cycle criterion
// 24, agent-data-scope criterion 7).

var claimGVK = schema.GroupVersionKind{Version: "v1", Kind: claimKind}

func watchedClaim(namespace, name, uid, class string) *unstructured.Unstructured {
	obj := &unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": "v1", "kind": claimKind,
		"metadata": map[string]interface{}{"name": name, "namespace": namespace, "resourceVersion": "1"},
		"spec":     map[string]interface{}{"storageClassName": class},
	}}
	obj.SetUID(types.UID(uid))
	return obj
}

// claimRM serves a Ceph and a foreign class and runs during, once, when the
// scan lists kind "Driver": after the claims' listing, before the publication.
type claimRM struct {
	*fakeObserver
	once   sync.Once
	during func()
}

func (r *claimRM) ListResources(ctx context.Context, gvk schema.GroupVersionKind, opts kube.ListOptions) (*unstructured.UnstructuredList, error) {
	if gvk.Kind == "Driver" && r.during != nil {
		r.once.Do(r.during)
	}
	return r.fakeObserver.ListResources(ctx, gvk, opts)
}

func newClaimRM(claims ...*unstructured.Unstructured) *claimRM {
	foreign := storageObject("StorageClass", "", "local", map[string]interface{}{"provisioner": "rancher.io/local-path"})
	rm := &claimRM{fakeObserver: &fakeObserver{}}
	rm.set("StorageClass", cephStorageClass("ceph-rbd"), foreign)
	items := make([]unstructured.Unstructured, 0, len(claims))
	for _, c := range claims {
		items = append(items, *c)
	}
	rm.set(claimKind, items...)
	return rm
}

func claimDiscoverer(t *testing.T, rm *claimRM) *EventBasedCephDiscoverer {
	t.Helper()
	d := newDeletionTestDiscoverer(t)
	d.resourceManager = rm
	return d
}

func discardScan(t *testing.T, d *EventBasedCephDiscoverer) {
	t.Helper()
	scanOnce(t, context.Background(), d, func(*core.ChangeSet) error { return nil })
}

// deliver hands one claim event to d and returns whether it queued a scan.
func deliver(t *testing.T, d *EventBasedCephDiscoverer, ev watch.EventType, obj *unstructured.Unstructured) bool {
	t.Helper()
	d.processWatchEvent(context.Background(), d.logger, claimGVK, watch.Event{Type: ev, Object: obj}, false)
	require.Len(t, drainChanges(d), 1, "the row or the deletion still ships")
	return queuedScans(d) == 1
}

func allowed(d *EventBasedCephDiscoverer, namespace string) map[string]string {
	return d.getStorageNamespaces()[namespace]
}

func TestCephClaimAddAndDeleteUpdateTheAllowlistWithoutAScan(t *testing.T) {
	d := claimDiscoverer(t, newClaimRM(watchedClaim("app", "old", "u-old", "ceph-rbd")))
	discardScan(t, d)
	before := d.getStorageNamespaces()
	frozen := map[string]map[string]string{}
	for ns, names := range before {
		frozen[ns] = maps.Clone(names)
	}

	claim := watchedClaim("app", "new", "u-new", "ceph-rbd")
	require.False(t, deliver(t, d, watch.Added, claim), "an ADDED of a Ceph claim queues no scan")
	require.False(t, deliver(t, d, watch.Added, claim), "a replayed ADDED neither")
	require.Equal(t, map[string]string{claimKind + "/old": "u-old", claimKind + "/new": "u-new"}, allowed(d, "app"))

	first := watchedClaim("fresh", "data", "u-first", "ceph-rbd")
	require.False(t, deliver(t, d, watch.Added, first), "the first claim of a namespace")
	require.Equal(t, map[string]string{claimKind + "/data": "u-first"}, allowed(d, "fresh"))
	require.Equal(t, []string{"data"}, d.TrackedScope().Claims["fresh"], "the log scope follows at once")

	require.False(t, deliver(t, d, watch.Deleted, first), "a DELETED of a Ceph claim queues no scan")
	require.NotContains(t, d.getStorageNamespaces(), "fresh", "an emptied namespace leaves the scope")
	require.Equal(t, frozen, before, "a published allowlist is never mutated")
}

func TestLateClaimDeletionKeepsTheRecreatedClaim(t *testing.T) {
	d := claimDiscoverer(t, newClaimRM(watchedClaim("app", "data", "u-1", "ceph-rbd")))
	discardScan(t, d)

	require.False(t, deliver(t, d, watch.Added, watchedClaim("app", "data", "u-2", "ceph-rbd")))
	require.False(t, deliver(t, d, watch.Deleted, watchedClaim("app", "data", "u-1", "ceph-rbd")))
	require.Equal(t, map[string]string{claimKind + "/data": "u-2"}, allowed(d, "app"))
}

// A scan's listing may predate a change made while it runs: the publication
// keeps the change.
func TestClaimChangesDuringAScanSurviveItsPublication(t *testing.T) {
	old := watchedClaim("app", "old", "u-old", "ceph-rbd")
	rm := newClaimRM(old)
	d := claimDiscoverer(t, rm)
	discardScan(t, d)

	rm.once = sync.Once{}
	rm.during = func() {
		require.False(t, deliver(t, d, watch.Added, watchedClaim("app", "late", "u-late", "ceph-rbd")))
		require.False(t, deliver(t, d, watch.Deleted, old))
	}
	discardScan(t, d)
	require.Equal(t, map[string]string{claimKind + "/late": "u-late"}, allowed(d, "app"))

	// The journal ended with that scan: the next one publishes its listing.
	rm.during = nil
	discardScan(t, d)
	require.Equal(t, map[string]string{claimKind + "/old": "u-old"}, allowed(d, "app"))
}

// The first scan has published nothing: a claim change still queues a scan,
// and still survives the publication of the running one.
func TestClaimChangesDuringTheFirstScanQueueAScanAndSurvive(t *testing.T) {
	rm := newClaimRM()
	d := claimDiscoverer(t, rm)
	d.setStorageClasses(map[string]bool{"StorageClass/ceph-rbd": true})
	rm.during = func() {
		require.True(t, deliver(t, d, watch.Added, watchedClaim("app", "data", "u-1", "ceph-rbd")))
	}
	discardScan(t, d)
	require.Equal(t, map[string]string{claimKind + "/data": "u-1"}, allowed(d, "app"))
}

func TestReplayedClaimOfAClassTheScanFoundForeignIsDropped(t *testing.T) {
	rm := newClaimRM()
	d := claimDiscoverer(t, rm)
	discardScan(t, d)
	// The class was recreated with another provisioner since it was published.
	rm.set("StorageClass", storageObject("StorageClass", "", "ceph-rbd", map[string]interface{}{"provisioner": "rancher.io/local-path"}))
	rm.during = func() { deliver(t, d, watch.Added, watchedClaim("app", "data", "u-1", "ceph-rbd")) }
	discardScan(t, d)
	require.Empty(t, allowed(d, "app"))
}

// The scan listed a claim that the published allowlist never held, and the
// claim is deleted before that scan publishes.
func TestAClaimDeletedDuringTheScanThatFoundItIsNotPublished(t *testing.T) {
	claim := watchedClaim("app", "data", "u-1", "ceph-rbd")
	rm := newClaimRM(claim)
	d := claimDiscoverer(t, rm)
	d.publishStorageScope(map[string]map[string]string{}, map[string]bool{"StorageClass/ceph-rbd": true}, everyKindListed(), nil)
	rm.during = func() { require.False(t, deliver(t, d, watch.Deleted, claim)) }
	discardScan(t, d)
	require.Empty(t, allowed(d, "app"))
}

// The scan's listing misses a published claim that the watch sees meanwhile.
func TestAClaimSeenDuringTheScanThatMissedItIsKept(t *testing.T) {
	claim := watchedClaim("app", "data", "u-1", "ceph-rbd")
	rm := newClaimRM(claim)
	d := claimDiscoverer(t, rm)
	discardScan(t, d)
	rm.set(claimKind)
	rm.during = func() { require.False(t, deliver(t, d, watch.Modified, claim)) }
	discardScan(t, d)
	require.Equal(t, map[string]string{claimKind + "/data": "u-1"}, allowed(d, "app"))
}

// As in a scan, the provisioner a claim records decides once its class is gone.
func TestReplayedClaimOfADeletedClassIsKeptByItsProvisioner(t *testing.T) {
	rm := newClaimRM()
	d := claimDiscoverer(t, rm)
	discardScan(t, d)
	rm.set("StorageClass")
	claim := watchedClaim("app", "data", "u-1", "ceph-rbd")
	claim.SetAnnotations(map[string]string{provisionerAnnotations[0]: "rook-ceph.rbd.csi.ceph.com"})
	rm.during = func() { deliver(t, d, watch.Added, claim) }
	discardScan(t, d)
	require.Equal(t, map[string]string{claimKind + "/data": "u-1"}, allowed(d, "app"))
}

func TestReplayedClaimOfADeletedClassIsDropped(t *testing.T) {
	rm := newClaimRM()
	d := claimDiscoverer(t, rm)
	discardScan(t, d)
	// The class was deleted since it was published.
	rm.set("StorageClass")
	rm.during = func() { deliver(t, d, watch.Added, watchedClaim("app", "data", "u-1", "ceph-rbd")) }
	discardScan(t, d)
	require.Empty(t, allowed(d, "app"))
}

// The scan listed the claim by its provisioner, which is removed before it
// publishes with the class gone: only the next scan can drop it.
func TestReplayThatLeavesOutAListedClaimQueuesTheNextScan(t *testing.T) {
	claim := watchedClaim("app", "data", "u-1", "ceph-rbd")
	claim.SetAnnotations(map[string]string{provisionerAnnotations[0]: "rook-ceph.rbd.csi.ceph.com"})
	bare := watchedClaim("app", "data", "u-1", "ceph-rbd")
	rm := newClaimRM(claim)
	d := claimDiscoverer(t, rm)
	discardScan(t, d)

	rm.set("StorageClass")
	rm.during = func() { require.False(t, deliver(t, d, watch.Modified, bare)) }
	discardScan(t, d)
	require.Equal(t, 1, queuedScans(d))

	rm.set(claimKind, *bare)
	discardScan(t, d)
	require.Empty(t, allowed(d, "app"))
}

func TestRecordClaimRechecksClassUnderClaimsLock(t *testing.T) {
	d := claimDiscoverer(t, newClaimRM())
	discardScan(t, d)
	// Simulate publishStorageScope flipping ceph-rbd to foreign while a watch
	// event is about to enter changeClaim.
	d.publishStorageScope(map[string]map[string]string{}, map[string]bool{"StorageClass/ceph-rbd": false}, map[string]bool{"StorageClass": true}, nil)
	require.False(t, d.recordClaim(watchedClaim("app", "foreign", "u-1", "ceph-rbd")))
	require.Empty(t, allowed(d, "app"))
}

func TestModifiedClaimDoesNotGrowJournalOrMutateScope(t *testing.T) {
	claim := watchedClaim("app", "steady", "u-1", "ceph-rbd")
	d := claimDiscoverer(t, newClaimRM(claim))
	discardScan(t, d)
	before := d.scope.Load()
	d.claims.begin()
	for range 10 {
		require.False(t, deliver(t, d, watch.Modified, claim))
	}
	require.Len(t, d.claims.changes, 1, "a repeated MODIFIED is journaled once")
	require.Same(t, before, d.scope.Load(), "no-op MODIFIED events do not allocate a new scanScope")
	d.claims.end()

	// Empty namespace/name are rejected defensively.
	require.False(t, d.recordClaim(watchedClaim("", "bad", "u-bad", "ceph-rbd")))
	require.False(t, d.forgetClaim(watchedClaim("", "bad", "u-bad", "ceph-rbd")))
}

// Only the published classes spare the scan: an annotation alone may be
// another cluster's, and a class no scan saw is undecided.
func TestClaimWhoseClassIsNotPublishedAsCephStillScans(t *testing.T) {
	d := claimDiscoverer(t, newClaimRM())
	discardScan(t, d)

	restored := watchedClaim("app", "restored", "u-1", "made-just-now")
	restored.SetAnnotations(map[string]string{"volume.kubernetes.io/storage-provisioner": "rook-ceph.rbd.csi.ceph.com"})
	require.True(t, deliver(t, d, watch.Added, restored))
	require.Empty(t, allowed(d, "app"), "the scan decides it")

	d.processResourceEvent(context.Background(), claimGVK, watchedClaim("app", "new", "u-2", "made-just-now"), watch.Added)
	require.Equal(t, 1, queuedScans(d), "an undecided claim queues its scan")
}

// The annotation decides an addition by a scan only. Its deletion removes the
// entry that scan published, so it queues none.
func TestDeletedClaimOfAnUnpublishedClassLeavesWithoutAScan(t *testing.T) {
	restored := watchedClaim("app", "restored", "u-1", "made-just-now")
	restored.SetAnnotations(map[string]string{"volume.kubernetes.io/storage-provisioner": "rook-ceph.rbd.csi.ceph.com"})
	d := claimDiscoverer(t, newClaimRM(restored))
	discardScan(t, d)
	require.Equal(t, map[string]string{claimKind + "/restored": "u-1"}, allowed(d, "app"))

	require.False(t, deliver(t, d, watch.Deleted, restored))
	require.Empty(t, allowed(d, "app"))
}

// A scan that was cut, failed to emit or panicked leaves no journal behind,
// so a later publication cannot replay stale changes.
func TestClaimJournalEndsWithTheScan(t *testing.T) {
	for name, fail := range map[string]func(){
		"emit error": nil,
		"panic":      func() { panic("boom") },
	} {
		t.Run(name, func(t *testing.T) {
			rm := newClaimRM()
			d := claimDiscoverer(t, rm)
			rm.during = fail
			run := func() (panicked bool) {
				defer func() { panicked = recover() != nil }()
				_, _ = d.runFullScan(context.Background(), func(*core.ChangeSet) error { return context.DeadlineExceeded })
				return false
			}
			require.Equal(t, fail != nil, run())
			require.False(t, d.claims.scanning)
			require.Empty(t, d.claims.changes)
		})
	}
}

// Claim churn leaves the scan loop idle: only the scheduled scans run.
func TestClaimChurnKeepsTheScheduledScansOnly(t *testing.T) {
	rm := newClaimRM()
	d := claimDiscoverer(t, rm)
	discardScan(t, d)
	listed := rm.listCount(claimKind)
	d.fullScanTicker = time.NewTicker(time.Hour)
	defer d.fullScanTicker.Stop()
	d.eventScanMinGap = time.Millisecond
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() { defer close(done); d.runPeriodicFullScans(ctx) }()
	for i := range 20 {
		claim := watchedClaim("app", "c"+strconv.Itoa(i), "u"+strconv.Itoa(i), "ceph-rbd")
		deliver(t, d, watch.Added, claim)
		deliver(t, d, watch.Deleted, claim)
	}
	// Time for a scan that must not come: nothing signals its absence.
	time.Sleep(50 * time.Millisecond)
	cancel()
	<-done
	require.Equal(t, listed, rm.listCount(claimKind))
}

// Kubernetes records the provisioner by MODIFIED on every claim it provisions.
// Another provisioner's claims queue no scan, also while one runs.
func TestForeignClaimChurnDuringScansQueuesNoScan(t *testing.T) {
	rm := newClaimRM()
	d := claimDiscoverer(t, rm)
	discardScan(t, d)
	for i := range 10 {
		claim := watchedClaim("ci", "c"+strconv.Itoa(i), "u"+strconv.Itoa(i), "local")
		provisioned := claim.DeepCopy()
		provisioned.SetAnnotations(map[string]string{provisionerAnnotations[0]: "rancher.io/local-path"})
		rm.once = sync.Once{}
		rm.during = func() {
			d.processWatchEvent(context.Background(), d.logger, claimGVK, watch.Event{Type: watch.Added, Object: claim}, false)
			d.processWatchEvent(context.Background(), d.logger, claimGVK, watch.Event{Type: watch.Modified, Object: provisioned}, false)
		}
		discardScan(t, d)
		require.Zero(t, queuedScans(d), "claim %d", i)
	}
}
