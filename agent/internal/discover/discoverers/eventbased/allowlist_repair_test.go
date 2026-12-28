package eventbased

import (
	"context"
	"errors"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/agentwire"

	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"
)

// What the watch leaves to a scan that claim and snapshot churn would not queue
// by itself: a failed listing, a class or content that arrives late and an edit
// (scan-cycle criteria 24 and 25, watch-events criterion 11).

var errUnavailable = errors.New("the apiserver is unavailable")

// scansUntilQuiet runs a scan, then every scan that one queued, at most limit
// times, and returns how many were queued. during runs inside each of them,
// after the claims and snapshots are listed.
func scansUntilQuiet(t *testing.T, d *EventBasedCephDiscoverer, limit int, during func()) (queued int) {
	t.Helper()
	rm := d.resourceManager
	if during != nil {
		base := rm.(*fakeObserver)
		d.resourceManager = &beforeListRM{fakeObserver: base, before: func(kind string) {
			if kind == "Driver" {
				during()
			}
		}}
		defer func() { d.resourceManager = rm }()
	}
	for range limit {
		discardScan(t, d)
		n := queuedScans(d)
		if n == 0 {
			break
		}
		queued += n
	}
	return queued
}

// runScans runs d's scan loop, spacing queued scans by gap, until the test ends.
func runScans(t *testing.T, d *EventBasedCephDiscoverer, interval, gap time.Duration) {
	t.Helper()
	d.fullScanTicker = time.NewTicker(interval)
	d.eventScanMinGap = gap
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() { defer close(done); d.runPeriodicFullScans(ctx) }()
	t.Cleanup(func() {
		cancel()
		<-done
		d.fullScanTicker.Stop()
	})
}

func TestFailedListingQueuesOneMoreScan(t *testing.T) {
	for _, failing := range []string{claimKind, "StorageClass", agentwire.VolumeSnapshotKind, agentwire.VolumeSnapshotClassKind} {
		t.Run(failing, func(t *testing.T) {
			snapshot := worldSnapshot{namespace: "app", name: "s", uid: "u-s", class: "ceph"}.object()
			d := snapshotDiscoverer(t, map[string][]unstructured.Unstructured{agentwire.VolumeSnapshotKind: {*snapshot}})
			rm := d.resourceManager.(*fakeObserver)
			rm.set("StorageClass", cephStorageClass("ceph-rbd"))
			rm.set(claimKind, *watchedClaim("app", "data", "u-c", "ceph-rbd"))
			scansUntilQuiet(t, d, 3, nil)
			full := d.getStorageNamespaces()
			require.Len(t, full["app"], 2)

			rm.listErr = map[string]error{failing: errUnavailable}
			discardScan(t, d)
			require.NotEqual(t, full, d.getStorageNamespaces(), "the failure narrows the allowlist")
			require.Equal(t, 1, queuedScans(d), "churn would queue none")

			rm.listErr = nil
			require.Zero(t, scansUntilQuiet(t, d, 3, nil))
			require.Equal(t, full, d.getStorageNamespaces())
		})
	}
}

func TestRepeatedListingFailureQueuesNoFurtherScan(t *testing.T) {
	rm := newClaimRM()
	d := claimDiscoverer(t, rm)
	discardScan(t, d)
	rm.listErr = map[string]error{claimKind: errUnavailable}
	queued := 0
	for i := range 5 {
		// The watch records a claim between scans, which the next one drops again.
		deliver(t, d, watch.Added, watchedClaim("app", "c"+strconv.Itoa(i), "u"+strconv.Itoa(i), "ceph-rbd"))
		discardScan(t, d)
		require.Empty(t, allowed(d, "app"))
		queued += queuedScans(d)
	}
	require.Equal(t, 1, queued)

	rm.listErr = nil
	discardScan(t, d)
	require.Zero(t, queuedScans(d))
	rm.listErr = map[string]error{claimKind: errUnavailable}
	discardScan(t, d)
	require.Equal(t, 1, queuedScans(d), "a new failure after a success")

	// A listing the scan's cut skipped did not fail.
	listed := everyKindListed()
	delete(listed, agentwire.VolumeSnapshotKind)
	d.publishStorageScope(map[string]map[string]string{}, nil, listed, map[string]bool{agentwire.VolumeSnapshotKind: true})
	require.Zero(t, queuedScans(d))
}

// The scan a failure queues waits for the gap like any other, and a listing
// that stays broken leaves only the scheduled scans.
func TestListingFailureDoesNotLoopTheScans(t *testing.T) {
	for name, tc := range map[string]struct {
		gap   time.Duration
		scans int
	}{
		"inside the gap": {time.Hour, 1},
		"after the gap":  {time.Millisecond, 2},
	} {
		t.Run(name, func(t *testing.T) {
			rm := newClaimRM()
			rm.listErr = map[string]error{claimKind: errUnavailable}
			d := claimDiscoverer(t, rm)
			runScans(t, d, time.Hour, tc.gap)
			d.TriggerFullScan()
			require.Eventually(t, func() bool { return rm.listCount(claimKind) == tc.scans }, 5*time.Second, time.Millisecond)
			// Time for a scan that must not come: nothing signals its absence.
			time.Sleep(50 * time.Millisecond)
			require.Equal(t, tc.scans, rm.listCount(claimKind))
		})
	}
}

// claimedSnapshot is a snapshot of a claim, as the snapshot controller first
// sees it: class empty until it names the default one.
func claimedSnapshot(class string) *unstructured.Unstructured {
	obj := worldSnapshot{namespace: "app", name: "s", uid: "u", class: class}.object()
	_ = unstructured.SetNestedField(obj.Object, "data", "spec", "source", "persistentVolumeClaimName")
	return obj
}

func TestSnapshotOfTheDefaultClassQueuesNoScan(t *testing.T) {
	d := snapshotDiscoverer(t, map[string][]unstructured.Unstructured{})
	require.False(t, watched(d, watch.Added, claimedSnapshot("")))
	require.Empty(t, d.getStorageNamespaces())
	require.False(t, watched(d, watch.Modified, claimedSnapshot("ceph")))
	require.Equal(t, map[string]string{"VolumeSnapshot/s": "u"}, d.getStorageNamespaces()["app"])

	// Snapshots that keep coming while scans run do not chain them.
	next := claimedSnapshot("")
	next.SetName("next")
	next.SetUID("w")
	d.claims.begin()
	require.False(t, watched(d, watch.Added, next))
	d.claims.end()

	// A static snapshot gets no default class: its content decides it.
	static := worldSnapshot{namespace: "app", name: "static", uid: "v", source: "c"}.object()
	_ = unstructured.SetNestedField(static.Object, "c", "spec", "source", "volumeSnapshotContentName")
	require.True(t, watched(d, watch.Added, static))
}

func TestDefaultClassThatNeverArrivesWaitsForTheScheduledScan(t *testing.T) {
	d := snapshotDiscoverer(t, map[string][]unstructured.Unstructured{})
	require.False(t, watched(d, watch.Added, claimedSnapshot("")))
	// The class is named, and the watch never delivers it.
	d.resourceManager.(*fakeObserver).set(agentwire.VolumeSnapshotKind, *claimedSnapshot("ceph"))
	runScans(t, d, 10*time.Millisecond, time.Hour)
	require.Eventually(t, func() bool { return d.getStorageNamespaces()["app"]["VolumeSnapshot/s"] == "u" }, 5*time.Second, time.Millisecond)
}

// A claim with no class waits, an admin creates a default Ceph class, and the
// scan that class queued lists the claim before it gets the class.
func TestClaimThatGetsItsClassDuringTheScanQueuesTheNextOne(t *testing.T) {
	for name, annotations := range map[string]map[string]string{
		"class only":           nil,
		"with its provisioner": {provisionerAnnotations[0]: rbdDriver},
	} {
		t.Run(name, func(t *testing.T) {
			waiting := watchedClaim("app", "data", "u-1", "")
			rm := newClaimRM(waiting)
			d := claimDiscoverer(t, rm)
			discardScan(t, d)
			d.processWatchEvent(context.Background(), d.logger, claimGVK, watch.Event{Type: watch.Added, Object: waiting}, false)
			require.Equal(t, 1, queuedScans(d))

			rm.set("StorageClass", cephStorageClass("fast"))
			bound := watchedClaim("app", "data", "u-1", "fast")
			bound.SetAnnotations(annotations)
			rm.once = sync.Once{}
			rm.during = func() {
				d.processWatchEvent(context.Background(), d.logger, claimGVK, watch.Event{Type: watch.Modified, Object: bound}, false)
				require.Equal(t, 1, queuedScans(d))
				rm.set(claimKind, *bound)
			}
			discardScan(t, d)
			require.Empty(t, allowed(d, "app"), "the scan listed it without a class")
			discardScan(t, d)
			require.Equal(t, map[string]string{claimKind + "/data": "u-1"}, allowed(d, "app"))
		})
	}
}

func TestSnapshotEditedToAForeignClassQueuesAScan(t *testing.T) {
	d := snapshotDiscoverer(t, map[string][]unstructured.Unstructured{})
	require.False(t, watched(d, watch.Added, claimedSnapshot("ceph")))
	require.True(t, watched(d, watch.Modified, claimedSnapshot("other")), "the allowlist holds it")
	require.False(t, watched(d, watch.Modified, claimedSnapshot("other")), "a rewrite of the same")
	d.resourceManager.(*fakeObserver).set(agentwire.VolumeSnapshotKind, *claimedSnapshot("other"))
	require.Zero(t, scansUntilQuiet(t, d, 3, nil))
	require.Empty(t, d.getStorageNamespaces())
}

// A pre-provisioned content's driver decides its snapshot before the class does.
func TestStaticSnapshotBoundToAnUnseenContentQueuesAScan(t *testing.T) {
	d := snapshotDiscoverer(t, map[string][]unstructured.Unstructured{})
	snapshot := func(bound string) *unstructured.Unstructured {
		obj := worldSnapshot{namespace: "app", name: "s", uid: "u", class: "other", bound: bound}.object()
		_ = unstructured.SetNestedField(obj.Object, "c", "spec", "source", "volumeSnapshotContentName")
		return obj
	}
	require.False(t, watched(d, watch.Added, snapshot("")), "a class known not to be Ceph's")
	require.True(t, watched(d, watch.Modified, snapshot("c")))
	require.False(t, watched(d, watch.Modified, snapshot("c")), "a rewrite of the same")
}

// An object a controller rewrites many times a second asks once for what each
// rewrite repeats, however many scans those rewrites fall into.
func TestRewritesQueueNoScanWithoutEnd(t *testing.T) {
	annotated := watchedClaim("app", "data", "u-1", "gone")
	annotated.SetAnnotations(map[string]string{provisionerAnnotations[0]: rbdDriver})
	for name, tc := range map[string]struct {
		obj     *unstructured.Unstructured
		failing string
	}{
		"claim of a class not published":    {obj: watchedClaim("app", "data", "u-1", "made-just-now")},
		"claim the listing fails to read":   {obj: annotated, failing: claimKind},
		"snapshot of a class not published": {obj: claimedSnapshot("new")},
		"snapshot bound to a lost content": {
			obj: worldSnapshot{namespace: "app", name: "s", uid: "u", class: "new", bound: "gone"}.object(),
		},
		"snapshot class": {obj: snapshotClass("ceph", rbdDriver)},
	} {
		t.Run(name, func(t *testing.T) {
			d := snapshotDiscoverer(t, map[string][]unstructured.Unstructured{})
			if tc.failing != "" {
				d.resourceManager.(*fakeObserver).listErr = map[string]error{tc.failing: errUnavailable}
				scansUntilQuiet(t, d, 3, nil)
			}
			gvk := snapshotGVK(tc.obj.GetKind())
			if tc.obj.GetKind() == claimKind {
				gvk = claimGVK
			}
			rewrite := func() {
				for range 20 {
					d.processWatchEvent(context.Background(), d.logger, gvk, watch.Event{Type: watch.Modified, Object: tc.obj}, false)
					drainChanges(d)
				}
			}
			require.LessOrEqual(t, scansUntilQuiet(t, d, 10, rewrite), 1)
		})
	}
}

// A pending snapshot is edited to another driver's class while a retry runs:
// the allowlist that would hold it is the one the retry has yet to publish.
func TestSnapshotReclassedDuringAScanQueuesTheNextOne(t *testing.T) {
	d := snapshotDiscoverer(t, map[string][]unstructured.Unstructured{})
	require.False(t, watched(d, watch.Added, claimedSnapshot("ceph")))
	d.publishStorageScope(map[string]map[string]string{}, map[string]bool{"VolumeSnapshotClass/ceph": true,
		"VolumeSnapshotClass/other": false}, everyKindListed(), nil)
	d.claims.begin()
	defer d.claims.end()
	require.True(t, watched(d, watch.Modified, claimedSnapshot("other")))
}

// A deleted object's state is forgotten: its name starts over.
func TestDeletedObjectsAreForgotten(t *testing.T) {
	d := snapshotDiscoverer(t, map[string][]unstructured.Unstructured{})
	watched(d, watch.Added, claimedSnapshot("ceph"))
	require.Len(t, d.claims.seen, 1)
	watched(d, watch.Deleted, claimedSnapshot("ceph"))
	require.Empty(t, d.claims.seen)
}

// The watch records no group snapshot, so one the allowlist lacks, or may, asks
// for a scan.
func TestGroupSnapshotTheAllowlistLacksQueuesAScan(t *testing.T) {
	d := snapshotDiscoverer(t, map[string][]unstructured.Unstructured{})
	rm := d.resourceManager.(*fakeObserver)
	class := func(name, driver string) unstructured.Unstructured {
		return storageObject("VolumeGroupSnapshotClass", "", name, map[string]interface{}{"driver": driver})
	}
	rm.set("VolumeGroupSnapshotClass", class("gceph", rbdDriver), class("gother", otherDriver))
	discardScan(t, d)

	group := func(name, class, bound string) *unstructured.Unstructured {
		obj := storageObject("VolumeGroupSnapshot", "app", name, map[string]interface{}{"spec": map[string]interface{}{}})
		obj.SetUID(types.UID("u-" + name))
		if class != "" {
			_ = unstructured.SetNestedField(obj.Object, class, "spec", "volumeGroupSnapshotClassName")
		}
		if bound != "" {
			_ = unstructured.SetNestedField(obj.Object, bound, "status", "boundVolumeGroupSnapshotContentName")
		}
		return &obj
	}
	gvk := schema.GroupVersionKind{Group: groupSnapshotAPIGroup, Version: "v1beta2", Kind: "VolumeGroupSnapshot"}
	event := func(ev watch.EventType, obj *unstructured.Unstructured) bool {
		d.processWatchEvent(context.Background(), d.logger, gvk, watch.Event{Type: ev, Object: obj}, false)
		drainChanges(d)
		return queuedScans(d) == 1
	}

	require.True(t, event(watch.Added, group("g", "", "")))
	bound := group("g", "gceph", "gc")
	require.True(t, event(watch.Modified, bound), "Ceph's now, and not in the allowlist")
	require.False(t, event(watch.Modified, bound), "a rewrite of the same")
	require.True(t, event(watch.Modified, group("lost", "gone", "c")), "bound to a content no scan saw")
	static := group("static", "gother", "c")
	_ = unstructured.SetNestedField(static.Object, "c", "spec", "source", "volumeGroupSnapshotContentName")
	require.True(t, event(watch.Modified, static), "its content's driver decides it")

	rm.set("VolumeGroupSnapshot", *bound)
	discardScan(t, d)
	require.Equal(t, map[string]map[string]string{
		"app":     {"VolumeGroupSnapshot/g": "u-g"},
		"default": {"VolumeGroupSnapshotContent/gc": ""},
	}, d.getStorageNamespaces())

	require.True(t, event(watch.Modified, group("g", "gother", "gc")), "in the allowlist, and no longer Ceph's")
	d.claims.begin()
	require.True(t, event(watch.Modified, bound), "Ceph's again after the running scan listed it")
	d.claims.end()

	content := storageObject("VolumeGroupSnapshotContent", "", "c", map[string]interface{}{"spec": map[string]interface{}{"driver": rbdDriver}})
	rm.set("VolumeGroupSnapshotContent", content)
	rm.set("VolumeGroupSnapshot", *static)
	discardScan(t, d)
	require.Contains(t, d.getStorageNamespaces()["app"], "VolumeGroupSnapshot/static")
	require.True(t, event(watch.Deleted, static), "its class is foreign, its content was Ceph's")
}

// A watch from now missed deletions and edits: what its kind last said is void.
func TestWatchFromNowForgetsItsKind(t *testing.T) {
	d := snapshotDiscoverer(t, map[string][]unstructured.Unstructured{})
	rm := d.resourceManager.(*fakeObserver)
	watched(d, watch.Added, claimedSnapshot("other"))
	watched(d, watch.Added, snapshotClass("ceph", rbdDriver))
	serve := func(resumeFrom string) {
		w := watch.NewFake()
		w.Stop()
		d.serveWatch(context.Background(), d.logger, snapshotGVK(agentwire.VolumeSnapshotKind), w, &resumeFrom, false)
	}
	serve("7")
	require.Len(t, d.claims.seen, 2, "a resumed watch missed nothing")
	serve("")
	require.Len(t, d.claims.seen, 1, "the classes have their own watch")
	require.Equal(t, 1, queuedScans(d))

	// The class was edited in the gap and is edited back after the scan.
	rm.set(agentwire.VolumeSnapshotKind, *claimedSnapshot("ceph"))
	discardScan(t, d)
	require.True(t, watched(d, watch.Modified, claimedSnapshot("other")))
}

// An annotation-backed PVC whose provisioner flips off before a scan lists it
// and back on while that scan still runs cannot be journaled by recordClaim;
// the MODIFIED must still queue a follow-up scan. Likewise, an unclassed
// annotation-backed PVC that flips to a foreign class while a scan runs must
// queue a scan so the running scan cannot leave it in the allowlist.
func TestUnrecordedClaimChangesDuringScanQueueFollowUpScan(t *testing.T) {
	d := snapshotDiscoverer(t, map[string][]unstructured.Unstructured{})
	d.publishStorageScope(
		map[string]map[string]string{"app": {"PersistentVolumeClaim/data": "u-pvc"}},
		map[string]bool{"StorageClass/other": false},
		everyKindListed(), nil,
	)
	pvc := func(class, provisioner string) *unstructured.Unstructured {
		obj := storageObject(claimKind, "app", "data", map[string]interface{}{"spec": map[string]interface{}{}})
		obj.SetUID("u-pvc")
		if class != "" {
			_ = unstructured.SetNestedField(obj.Object, class, "spec", "storageClassName")
		}
		if provisioner != "" {
			obj.SetAnnotations(map[string]string{provisionerAnnotations[0]: provisioner})
		}
		return &obj
	}
	send := func(ev watch.EventType, obj *unstructured.Unstructured) bool {
		d.processWatchEvent(context.Background(), d.logger, claimGVK, watch.Event{Type: ev, Object: obj}, false)
		drainChanges(d)
		return queuedScans(d) == 1
	}

	require.True(t, send(watch.Modified, pvc("gone", "")), "lost annotation while listed")
	d.claims.begin()
	require.True(t, send(watch.Modified, pvc("gone", rbdDriver)), "restored annotation during running scan")
	d.claims.end()

	// Unclassed annotation-backed PVC added before a scan, then switched to foreign class mid-scan.
	d.publishStorageScope(map[string]map[string]string{}, map[string]bool{"StorageClass/other": false}, everyKindListed(), nil)
	require.True(t, send(watch.Added, pvc("", rbdDriver)))
	d.claims.begin()
	require.True(t, send(watch.Modified, pvc("other", rbdDriver)), "unclassed annotated PVC turned foreign during scan")
	d.claims.end()
}
