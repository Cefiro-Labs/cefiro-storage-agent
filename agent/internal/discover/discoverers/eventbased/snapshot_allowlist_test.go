package eventbased

import (
	"context"
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kube"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/agentwire"

	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"
)

// The watch keeps Ceph snapshots in the storage allowlist itself
// (watch-events criterion 11).

type worldClaim struct {
	namespace, name, uid, class string
	// provisioner is the annotation the PV controller writes.
	provisioner string
}

func (c worldClaim) object() *unstructured.Unstructured {
	obj := watchedClaim(c.namespace, c.name, c.uid, c.class)
	if c.provisioner != "" {
		obj.SetAnnotations(map[string]string{provisionerAnnotations[0]: c.provisioner})
	}
	return obj
}

type worldSnapshot struct {
	namespace, name, uid, class string
	// source is the pre-provisioned content a static snapshot names.
	source, bound string
}

func (s worldSnapshot) object() *unstructured.Unstructured {
	spec := map[string]interface{}{}
	if s.class != "" {
		spec["volumeSnapshotClassName"] = s.class
	}
	if s.source != "" {
		spec["source"] = map[string]interface{}{"volumeSnapshotContentName": s.source}
	} else {
		spec["source"] = map[string]interface{}{"persistentVolumeClaimName": "data"}
	}
	obj := storageObject(agentwire.VolumeSnapshotKind, s.namespace, s.name, map[string]interface{}{"apiVersion": "snapshot.storage.k8s.io/v1", "spec": spec})
	if s.bound != "" {
		obj.Object["status"] = map[string]interface{}{"boundVolumeSnapshotContentName": s.bound}
	}
	obj.SetUID(types.UID(s.uid))
	return &obj
}

type worldContent struct {
	name, driver, class, refNamespace, refName, refUID string
	dynamic                                            bool
}

func (c worldContent) object() *unstructured.Unstructured {
	source := map[string]interface{}{"snapshotHandle": "h-" + c.name}
	if c.dynamic {
		source = map[string]interface{}{"volumeHandle": "v-" + c.name}
	}
	spec := map[string]interface{}{"driver": c.driver, "source": source,
		"volumeSnapshotRef": map[string]interface{}{"namespace": c.refNamespace, "name": c.refName, "uid": c.refUID}}
	if c.class != "" {
		spec["volumeSnapshotClassName"] = c.class
	}
	obj := storageObject(agentwire.VolumeSnapshotContentKind, "", c.name, map[string]interface{}{"apiVersion": "snapshot.storage.k8s.io/v1", "spec": spec})
	obj.SetUID(types.UID("uid-" + c.name))
	return &obj
}

func snapshotClass(name, driver string) *unstructured.Unstructured {
	obj := storageObject(agentwire.VolumeSnapshotClassKind, "", name, map[string]interface{}{"apiVersion": "snapshot.storage.k8s.io/v1", "driver": driver})
	return &obj
}

func snapshotGVK(kind string) schema.GroupVersionKind {
	return schema.GroupVersionKind{Group: snapshotAPIGroup, Version: "v1", Kind: kind}
}

// beforeListRM calls before ahead of each listing, which is where events
// reach a discoverer in the middle of a scan.
type beforeListRM struct {
	*fakeObserver
	before func(kind string)
}

func (r *beforeListRM) ListResources(ctx context.Context, gvk schema.GroupVersionKind, opts kube.ListOptions) (*unstructured.UnstructuredList, error) {
	if r.before != nil {
		r.before(gvk.Kind)
	}
	return r.fakeObserver.ListResources(ctx, gvk, opts)
}

// flakyKinds are the listings the differential test fails.
var flakyKinds = []string{claimKind, "StorageClass", agentwire.VolumeSnapshotKind, agentwire.VolumeSnapshotClassKind, agentwire.VolumeSnapshotContentKind}

func storageClass(name, provisioner string) *unstructured.Unstructured {
	obj := storageObject("StorageClass", "", name, map[string]interface{}{"provisioner": provisioner})
	return &obj
}

// snapshotWorld is a cluster of claims and snapshots and the discoverer that
// watches it. Each kind's watch delivers in order and late.
type snapshotWorld struct {
	t         *testing.T
	rng       *rand.Rand
	rm        *beforeListRM
	d         *EventBasedCephDiscoverer
	classes   map[string]string
	snapshots map[string]worldSnapshot
	contents  map[string]worldContent
	queues    map[string][]watch.Event
	pending   bool
	uids      int

	claims         map[string]worldClaim
	storageClasses map[string]string
	// newest is the storage class created last, the default one when several are.
	newest string
	// failed is the listing the last scan failed: one scan repairs one failure.
	failed string
}

func newSnapshotWorld(t *testing.T, seed uint64) *snapshotWorld {
	rm := &beforeListRM{fakeObserver: &fakeObserver{}}
	w := &snapshotWorld{t: t, rng: rand.New(rand.NewPCG(seed, 7)), rm: rm, d: newDeletionTestDiscoverer(t),
		classes:   map[string]string{"ceph": rbdDriver, "ceph2": rbdDriver, "other": otherDriver},
		snapshots: map[string]worldSnapshot{}, contents: map[string]worldContent{}, queues: map[string][]watch.Event{},
		claims: map[string]worldClaim{}, storageClasses: map[string]string{"rbd": rbdDriver, "rbd2": rbdDriver, "local": otherDriver}}
	w.d.resourceManager = rm
	w.list()
	discardScan(t, w.d)
	return w
}

// list serves the cluster as it is now.
func (w *snapshotWorld) list() {
	var classes, snapshots, contents, claims, storageClasses []unstructured.Unstructured
	for _, name := range slices.Sorted(maps.Keys(w.storageClasses)) {
		storageClasses = append(storageClasses, *storageClass(name, w.storageClasses[name]))
	}
	for _, key := range slices.Sorted(maps.Keys(w.claims)) {
		claims = append(claims, *w.claims[key].object())
	}
	for _, name := range slices.Sorted(maps.Keys(w.classes)) {
		classes = append(classes, *snapshotClass(name, w.classes[name]))
	}
	for _, key := range slices.Sorted(maps.Keys(w.snapshots)) {
		snapshots = append(snapshots, *w.snapshots[key].object())
	}
	for _, name := range slices.Sorted(maps.Keys(w.contents)) {
		contents = append(contents, *w.contents[name].object())
	}
	w.rm.set(agentwire.VolumeSnapshotClassKind, classes...)
	w.rm.set(agentwire.VolumeSnapshotKind, snapshots...)
	w.rm.set(agentwire.VolumeSnapshotContentKind, contents...)
	w.rm.set("StorageClass", storageClasses...)
	w.rm.set(claimKind, claims...)
}

func (w *snapshotWorld) event(ev watch.EventType, obj *unstructured.Unstructured) {
	w.queues[obj.GetKind()] = append(w.queues[obj.GetKind()], watch.Event{Type: ev, Object: obj})
	w.list()
}

func (w *snapshotWorld) pick(keys []string) (string, bool) {
	if len(keys) == 0 {
		return "", false
	}
	slices.Sort(keys)
	return keys[w.rng.IntN(len(keys))], true
}

func (w *snapshotWorld) snapshot() (string, bool) {
	return w.pick(slices.Collect(maps.Keys(w.snapshots)))
}
func (w *snapshotWorld) content() (string, bool) {
	return w.pick(slices.Collect(maps.Keys(w.contents)))
}

func (w *snapshotWorld) boundElsewhere(content, key string) bool {
	for k, s := range w.snapshots {
		if k != key && s.bound == content {
			return true
		}
	}
	return false
}

// bind does what the snapshot controller does with an unbound snapshot.
func (w *snapshotWorld) bind(key string) {
	s, ok := w.snapshots[key]
	if !ok || s.bound != "" {
		return
	}
	if s.source != "" {
		c, ok := w.contents[s.source]
		if !ok || w.boundElsewhere(s.source, key) {
			return
		}
		c.refNamespace, c.refName, c.refUID = s.namespace, s.name, s.uid
		w.contents[c.name] = c
		w.event(watch.Modified, c.object())
		s.bound = c.name
	} else {
		if s.class == "" {
			// The default class, whichever class is the default one now.
			name, ok := w.pick(slices.Collect(maps.Keys(w.classes)))
			if !ok {
				return
			}
			s.class = name
			w.snapshots[key] = s
			w.event(watch.Modified, s.object())
			return
		}
		driver, ok := w.classes[s.class]
		if !ok {
			return
		}
		c := worldContent{name: "snapcontent-" + s.uid, driver: driver, class: s.class, dynamic: true, refNamespace: s.namespace, refName: s.name, refUID: s.uid}
		w.contents[c.name] = c
		w.event(watch.Added, c.object())
		s.bound = c.name
	}
	w.snapshots[key] = s
	w.event(watch.Modified, s.object())
}

// mutateClaim changes one claim or storage class. A provisioner is immutable,
// so a storage class changes by deletion and recreation.
func (w *snapshotWorld) mutateClaim() {
	claim, found := w.pick(slices.Collect(maps.Keys(w.claims)))
	c := w.claims[claim]
	switch n := w.rng.IntN(100); {
	case n < 30:
		w.uids++
		c = worldClaim{namespace: "app" + strconv.Itoa(w.rng.IntN(2)), name: "c" + strconv.Itoa(w.rng.IntN(4)), uid: fmt.Sprint("u", w.uids),
			class: []string{"rbd", "rbd", "rbd2", "local", "", "missing"}[w.rng.IntN(6)]}
		key := c.namespace + "/" + c.name
		if _, taken := w.claims[key]; !taken {
			w.claims[key] = c
			w.event(watch.Added, c.object())
		}
	case n < 45:
		w.defaultClaims()
	case n < 60: // the PV controller records the provisioner
		if provisioner, ok := w.storageClasses[c.class]; found && ok && c.provisioner == "" {
			c.provisioner = provisioner
			w.claims[claim] = c
			w.event(watch.Modified, c.object())
		}
	case n < 65:
		if found {
			w.event(watch.Modified, c.object())
		}
	case n < 70:
		w.editProvisioner()
	case n < 85:
		if found {
			delete(w.claims, claim)
			w.event(watch.Deleted, c.object())
		}
	default:
		name := []string{"rbd", "rbd2", "local", "missing"}[w.rng.IntN(4)]
		if provisioner, ok := w.storageClasses[name]; ok {
			delete(w.storageClasses, name)
			w.event(watch.Deleted, storageClass(name, provisioner))
		} else {
			w.storageClasses[name], w.newest = []string{rbdDriver, rbdDriver, otherDriver}[w.rng.IntN(3)], name
			w.event(watch.Added, storageClass(name, w.storageClasses[name]))
		}
	}
}

// editProvisioner removes or rewrites what a claim says of its provisioner, as
// a user or a restore does.
func (w *snapshotWorld) editProvisioner() {
	if key, ok := w.pick(slices.Collect(maps.Keys(w.claims))); ok {
		c := w.claims[key]
		c.provisioner = []string{"", rbdDriver, otherDriver}[w.rng.IntN(3)]
		w.claims[key] = c
		w.event(watch.Modified, c.object())
	}
}

// defaultClaims sets the default class on the claims that wait for one, as the
// PV controller does.
func (w *snapshotWorld) defaultClaims() {
	if _, ok := w.storageClasses[w.newest]; !ok {
		return
	}
	for _, key := range slices.Sorted(maps.Keys(w.claims)) {
		if c := w.claims[key]; c.class == "" {
			c.class = w.newest
			// The watch may deliver the class together with the provisioner.
			if w.rng.IntN(2) == 0 {
				c.provisioner = w.storageClasses[w.newest]
			}
			w.claims[key] = c
			w.event(watch.Modified, c.object())
		}
	}
}

// editPendingSnapshot changes the class of a snapshot not bound yet.
func (w *snapshotWorld) editPendingSnapshot() {
	if key, ok := w.snapshot(); ok {
		if s := w.snapshots[key]; s.bound == "" && s.source == "" && s.class != "" {
			s.class = []string{"ceph", "ceph2", "other", "missing"}[w.rng.IntN(4)]
			w.snapshots[key] = s
			w.event(watch.Modified, s.object())
		}
	}
}

// mutate changes one thing in the cluster.
func (w *snapshotWorld) mutate() {
	switch n := w.rng.IntN(150); {
	case n >= 110:
		w.mutateClaim()
	case n >= 100:
		w.editPendingSnapshot()
	case n < 22: // create, reusing names so one comes back with another UID
		w.uids++
		s := worldSnapshot{namespace: "app" + strconv.Itoa(w.rng.IntN(2)), name: "s" + strconv.Itoa(w.rng.IntN(4)), uid: fmt.Sprint("u", w.uids),
			class: []string{"ceph", "ceph", "ceph", "ceph2", "other", "", "missing"}[w.rng.IntN(7)]}
		if name, ok := w.content(); ok && w.rng.IntN(5) == 0 {
			s.source = name
			s.class = []string{"", "ceph", "other"}[w.rng.IntN(3)]
		}
		key := s.namespace + "/" + s.name
		if _, taken := w.snapshots[key]; !taken {
			w.snapshots[key] = s
			w.event(watch.Added, s.object())
		}
	case n < 42:
		if key, ok := w.snapshot(); ok {
			w.bind(key)
		}
	case n < 50: // a status update
		if key, ok := w.snapshot(); ok {
			w.event(watch.Modified, w.snapshots[key].object())
		}
		if name, ok := w.content(); ok {
			w.event(watch.Modified, w.contents[name].object())
		}
	case n < 68: // delete a snapshot, its content staying or going later
		if key, ok := w.snapshot(); ok {
			s := w.snapshots[key]
			delete(w.snapshots, key)
			w.event(watch.Deleted, s.object())
		}
	case n < 82: // delete a content, whether or not its snapshot is gone
		if name, ok := w.content(); ok {
			c := w.contents[name]
			delete(w.contents, name)
			w.event(watch.Deleted, c.object())
		}
	case n < 87: // a pre-provisioned content, unbound
		w.uids++
		c := worldContent{name: "static" + strconv.Itoa(w.rng.IntN(3)), driver: []string{rbdDriver, rbdDriver, otherDriver}[w.rng.IntN(3)],
			class: []string{"", "ceph"}[w.rng.IntN(2)], refNamespace: "app0", refName: "s0"}
		// Recreating a name a snapshot is still bound to is not modelled.
		if _, taken := w.contents[c.name]; !taken && !w.boundElsewhere(c.name, "") {
			w.contents[c.name] = c
			w.event(watch.Added, c.object())
		}
	case n < 92: // delete or create a class
		name := []string{"ceph", "ceph2", "other", "missing"}[w.rng.IntN(4)]
		if driver, ok := w.classes[name]; ok {
			delete(w.classes, name)
			w.event(watch.Deleted, snapshotClass(name, driver))
		} else {
			w.classes[name] = []string{rbdDriver, rbdDriver, otherDriver}[w.rng.IntN(3)]
			w.event(watch.Added, snapshotClass(name, w.classes[name]))
		}
	default: // edit a class's driver
		name := []string{"ceph", "ceph2", "other"}[w.rng.IntN(3)]
		if driver, ok := w.classes[name]; ok {
			if driver == rbdDriver {
				w.classes[name] = otherDriver
			} else {
				w.classes[name] = rbdDriver
			}
			w.event(watch.Modified, snapshotClass(name, w.classes[name]))
		}
	}
}

// deliverOne hands the discoverer the next event of one watch, if any waits.
func (w *snapshotWorld) deliverOne() bool {
	kind, ok := w.pick(slices.Collect(maps.Keys(w.queues)))
	if ok {
		w.deliver(kind)
	}
	return ok
}

// deliver hands over the next event of kind's watch.
func (w *snapshotWorld) deliver(kind string) {
	ev := w.queues[kind][0]
	if w.queues[kind] = w.queues[kind][1:]; len(w.queues[kind]) == 0 {
		delete(w.queues, kind)
	}
	gvk := snapshotGVK(kind)
	switch kind {
	case claimKind:
		gvk = claimGVK
	case "StorageClass":
		gvk = schema.GroupVersionKind{Group: "storage.k8s.io", Version: "v1", Kind: kind}
	}
	w.d.processWatchEvent(context.Background(), w.d.logger, gvk, ev, false)
	drainChanges(w.d)
	w.pending = queuedScans(w.d) > 0 || w.pending
}

// scan runs one full scan. With interleave, the cluster changes and events
// arrive between its listings, and one listing may fail.
func (w *snapshotWorld) scan(interleave bool) {
	w.pending = false
	w.rm.listErr = nil
	failed := ""
	if kind := flakyKinds[w.rng.IntN(len(flakyKinds))]; interleave && w.rng.IntN(4) == 0 && kind != w.failed {
		failed = kind
		w.rm.listErr = map[string]error{kind: errUnavailable}
	}
	w.failed = failed
	if interleave {
		at := []string{"StorageClass", claimKind, agentwire.VolumeSnapshotClassKind, agentwire.VolumeSnapshotContentKind,
			agentwire.VolumeSnapshotKind, "Driver"}[w.rng.IntN(6)]
		w.rm.before = func(kind string) {
			if kind != at {
				return
			}
			w.rm.before = nil
			// After the claims are listed, the waiting ones get their class, or
			// one its provisioner edited, and the event arrives at once.
			if kind == "Driver" && w.rng.IntN(2) == 0 {
				if w.rng.IntN(2) == 0 {
					w.defaultClaims()
				} else {
					w.editProvisioner()
				}
				for len(w.queues[claimKind]) > 0 {
					w.deliver(claimKind)
				}
			}
			for range w.rng.IntN(8) {
				if w.rng.IntN(2) == 0 {
					w.mutate()
				} else {
					w.deliverOne()
				}
			}
		}
	}
	discardScan(w.t, w.d)
	w.rm.before, w.rm.listErr = nil, nil
	w.pending = queuedScans(w.d) > 0 || w.pending
}

// settle delivers every event and runs every queued scan, then compares the
// allowlist with the one a fresh discoverer's scan publishes.
func (w *snapshotWorld) settle(step int) {
	for scans := 0; ; scans++ {
		for w.deliverOne() {
		}
		if !w.pending {
			break
		}
		require.Less(w.t, scans, 5, "step %d: the queued scans never end", step)
		w.scan(false)
	}
	fresh := newDeletionTestDiscoverer(w.t)
	fresh.resourceManager = w.rm
	discardScan(w.t, fresh)
	require.Equal(w.t, fresh.getStorageNamespaces(), w.d.getStorageNamespaces(), "step %d\nclasses %v\nsnapshots %+v\ncontents %+v\nstorage classes %v\nclaims %+v",
		step, w.classes, w.snapshots, w.contents, w.storageClasses, w.claims)
}

// Whatever the watch updates by itself, the allowlist ends as a full scan
// would publish it (watch-events criterion 11).
func TestSnapshotWatchAllowlistMatchesAFullScan(t *testing.T) {
	for seed := range uint64(400) {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			w := newSnapshotWorld(t, seed)
			for step := range 250 {
				switch n := w.rng.IntN(20); {
				case n < 8:
					w.mutate()
				case n < 17:
					w.deliverOne()
				case w.pending:
					w.scan(true)
				}
				if w.rng.IntN(15) == 0 {
					w.settle(step)
				}
			}
			w.settle(250)
		})
	}
}

// snapshotDiscoverer has scanned a cluster with a Ceph and a foreign class.
func snapshotDiscoverer(t *testing.T, items map[string][]unstructured.Unstructured) *EventBasedCephDiscoverer {
	t.Helper()
	rm := &fakeObserver{items: items}
	rm.set(agentwire.VolumeSnapshotClassKind, *snapshotClass("ceph", rbdDriver), *snapshotClass("other", otherDriver))
	d := newDeletionTestDiscoverer(t)
	d.resourceManager = rm
	discardScan(t, d)
	return d
}

// watched delivers one event and reports whether it queued a scan.
func watched(d *EventBasedCephDiscoverer, ev watch.EventType, obj *unstructured.Unstructured) bool {
	d.processWatchEvent(context.Background(), d.logger, snapshotGVK(obj.GetKind()), watch.Event{Type: ev, Object: obj}, false)
	drainChanges(d)
	return queuedScans(d) == 1
}

// A policy's create and prune cycle: the bind arrives on MODIFIED, and the
// content goes before or after its snapshot.
func TestSnapshotChurnQueuesNoScan(t *testing.T) {
	d := snapshotDiscoverer(t, map[string][]unstructured.Unstructured{})
	for i, contentFirst := range []bool{false, true} {
		s := worldSnapshot{namespace: "app", name: "s", uid: fmt.Sprint("u", i), class: "ceph"}
		c := worldContent{name: "snapcontent-" + s.uid, driver: rbdDriver, class: "ceph", dynamic: true, refNamespace: "app", refName: "s", refUID: s.uid}
		require.False(t, watched(d, watch.Added, s.object()))
		require.Equal(t, map[string]string{"VolumeSnapshot/s": s.uid}, d.getStorageNamespaces()["app"])
		require.False(t, watched(d, watch.Added, c.object()))
		s.bound = c.name
		require.False(t, watched(d, watch.Modified, s.object()))
		require.Equal(t, map[string]string{"VolumeSnapshotContent/" + c.name: ""}, d.getStorageNamespaces()["default"], "as a scan files it")

		if contentFirst {
			require.False(t, watched(d, watch.Deleted, c.object()))
			require.NotEmpty(t, d.getStorageNamespaces()["default"], "a scan files it while its snapshot names it")
			require.False(t, watched(d, watch.Deleted, s.object()))
		} else {
			require.False(t, watched(d, watch.Deleted, s.object()))
			require.False(t, watched(d, watch.Deleted, c.object()))
		}
		require.Empty(t, d.getStorageNamespaces())
	}
}

func TestSnapshotEventsTheScanStillDecides(t *testing.T) {
	d := snapshotDiscoverer(t, map[string][]unstructured.Unstructured{})
	snapshot := func(class, bound string) *unstructured.Unstructured {
		return worldSnapshot{namespace: "app", name: "s", uid: "u", class: class, bound: bound}.object()
	}
	content := worldContent{name: "snapcontent-u", driver: rbdDriver, class: "ceph", dynamic: true, refNamespace: "app", refName: "s", refUID: "u"}
	for name, change := range map[string]func(*worldContent){
		"pre-provisioned":    func(c *worldContent) { c.name, c.dynamic = "static", false },
		"made for another":   func(c *worldContent) { c.refUID = "v" },
		"unbound":            func(c *worldContent) { c.refUID = "" },
		"unbound prefix":     func(c *worldContent) { c.name, c.refUID = "snapcontent-", "" },
		"not Ceph's":         func(c *worldContent) { c.driver = otherDriver },
		"class not named":    func(c *worldContent) { c.class = "" },
		"class not known":    func(c *worldContent) { c.class = "new" },
		"class of no driver": func(c *worldContent) { c.class = "other" },
	} {
		c := content
		change(&c)
		require.True(t, watched(d, watch.Deleted, c.object()), "content %s", name)
	}
	d.claims.begin()
	require.True(t, watched(d, watch.Deleted, content.object()), "a running scan may have read the class gone")
	require.True(t, watched(d, watch.Modified, snapshotClass("ceph", rbdDriver)), "and may publish an older driver")
	d.claims.end()

	require.True(t, watched(d, watch.Added, snapshot("new", "")), "class not published")
	require.False(t, watched(d, watch.Added, snapshot("", "")), "the default class arrives by MODIFIED")
	require.True(t, watched(d, watch.Modified, snapshot("new", "c")), "bound to a content no scan saw")
	require.True(t, watched(d, watch.Deleted, snapshot("new", "c")))
	noUID := snapshot("ceph", "")
	noUID.SetUID("")
	require.True(t, watched(d, watch.Added, noUID))
	require.True(t, watched(d, watch.Deleted, noUID))
	// A snapshot without a UID that receives its class via MODIFIED must still queue a scan.
	noUIDDefault := snapshot("", "")
	noUIDDefault.SetUID("")
	require.False(t, watched(d, watch.Added, noUIDDefault))
	require.True(t, watched(d, watch.Modified, noUID))
	require.False(t, watched(d, watch.Modified, snapshotClass("ceph", rbdDriver)), "the published driver")
	require.True(t, watched(d, watch.Modified, snapshotClass("ceph", otherDriver)), "an edited driver")

	// A snapshot whose class is gone or foreign is Ceph's by its content alone.
	d.publishStorageScope(map[string]map[string]string{}, map[string]bool{
		"VolumeSnapshotClass/other": false,
		"VolumeSnapshotContent/c":   true,
	}, everyKindListed(), nil)
	require.True(t, watched(d, watch.Modified, snapshot("gone", "c")), "the allowlist lacks it")
	require.True(t, watched(d, watch.Added, snapshot("gone", "c")))
	require.True(t, watched(d, watch.Deleted, snapshot("gone", "c")))
	require.True(t, watched(d, watch.Deleted, snapshot("other", "c")), "foreign class, Ceph content")
	foreignNoUID := snapshot("other", "c")
	foreignNoUID.SetUID("")
	require.True(t, watched(d, watch.Deleted, foreignNoUID), "foreign class, Ceph content, no UID")
}

// What the watch ignores or cannot decide while a scan runs, which that scan
// may publish otherwise, queues the next one.
func TestSnapshotEventsDuringAScanQueueTheNextOne(t *testing.T) {
	d := snapshotDiscoverer(t, map[string][]unstructured.Unstructured{})
	rm := d.resourceManager.(*fakeObserver)
	s := worldSnapshot{namespace: "app", name: "s", uid: "u"}
	d.claims.begin()
	require.True(t, watched(d, watch.Modified, s.object()), "its default class may arrive with this")
	d.claims.end()
	require.False(t, watched(d, watch.Modified, s.object()))

	// The next scan finds the foreign class turned Ceph's: its events were ignored.
	rm.set(agentwire.VolumeSnapshotClassKind, *snapshotClass("ceph", rbdDriver), *snapshotClass("other", rbdDriver))
	discardScan(t, d)
	require.Equal(t, 1, queuedScans(d))
	discardScan(t, d)
	require.Zero(t, queuedScans(d))
}

// A snapshot recorded by the class published before a scan that finds the class
// gone is left to the next scan, which reads the content bound to it.
func TestSnapshotOfAClassGoneDuringTheScanQueuesTheNextOne(t *testing.T) {
	static := worldContent{name: "static", driver: rbdDriver, class: "ceph"}.object()
	d := snapshotDiscoverer(t, map[string][]unstructured.Unstructured{agentwire.VolumeSnapshotContentKind: {*static}})
	rm := d.resourceManager.(*fakeObserver)
	rm.set(agentwire.VolumeSnapshotClassKind, *snapshotClass("other", otherDriver))
	s := worldSnapshot{namespace: "app", name: "s", uid: "u", class: "ceph"}
	delivered := false
	d.resourceManager = &beforeListRM{fakeObserver: rm, before: func(kind string) {
		if kind != "Driver" || delivered {
			return
		}
		delivered = true
		require.False(t, watched(d, watch.Added, s.object()))
		s.bound = "static"
		require.False(t, watched(d, watch.Modified, s.object()))
		rm.set(agentwire.VolumeSnapshotKind, *s.object())
	}}
	discardScan(t, d)
	require.True(t, delivered)
	require.Equal(t, 1, queuedScans(d))
	discardScan(t, d)
	require.Equal(t, map[string]map[string]string{"app": {"VolumeSnapshot/s": "u"}, "default": {"VolumeSnapshotContent/static": ""}},
		d.getStorageNamespaces())
}

// Snapshot churn leaves the scan loop idle: only the scheduled scans run.
func TestSnapshotChurnKeepsTheScheduledScansOnly(t *testing.T) {
	d := snapshotDiscoverer(t, map[string][]unstructured.Unstructured{})
	rm := d.resourceManager.(*fakeObserver)
	listed := rm.listCount(agentwire.VolumeSnapshotKind)
	d.fullScanTicker = time.NewTicker(time.Hour)
	defer d.fullScanTicker.Stop()
	d.eventScanMinGap = time.Millisecond
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() { defer close(done); d.runPeriodicFullScans(ctx) }()
	for i := range 20 {
		s := worldSnapshot{namespace: "app", name: fmt.Sprint("s", i), uid: fmt.Sprint("u", i), class: "ceph", bound: fmt.Sprint("c", i)}.object()
		for _, ev := range []watch.EventType{watch.Added, watch.Deleted} {
			d.processWatchEvent(context.Background(), d.logger, snapshotGVK(s.GetKind()), watch.Event{Type: ev, Object: s}, false)
		}
		drainChanges(d)
	}
	// Time for a scan that must not come: nothing signals its absence.
	time.Sleep(50 * time.Millisecond)
	cancel()
	<-done
	require.Equal(t, listed, rm.listCount(agentwire.VolumeSnapshotKind))
}
