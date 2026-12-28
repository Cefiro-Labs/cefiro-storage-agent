package eventbased

import (
	"maps"
	"slices"
	"strings"
	"sync"

	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/agentwire"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// The watch keeps claims and volume snapshots in the storage allowlist itself
// ("claim" below covers both, and the content a snapshot is bound to).
const claimKind = "PersistentVolumeClaim"

// claimChange is one change a watch made to the allowlist.
type claimChange struct {
	// classKey is "<class kind>/<class>", the class that decides the entry.
	kind, namespace, name, uid, classKey string
	deleted                              bool
	// annotated says that the claim itself records a Ceph provisioner.
	annotated bool
}

// changes reports whether apply would alter objects. A deletion removes the
// entry of its own UID only: a late one leaves a recreated claim alone.
func (c claimChange) changes(objects map[string]map[string]string) bool {
	uid, ok := objects[c.namespace][c.kind+"/"+c.name]
	if c.deleted {
		return ok && uid == c.uid
	}
	return !ok || uid != c.uid
}

// apply makes the change in place, in maps the caller owns.
func (c claimChange) apply(objects map[string]map[string]string) {
	if !c.changes(objects) {
		return
	}
	names, key := objects[c.namespace], c.kind+"/"+c.name
	if c.deleted {
		delete(names, key)
		if len(names) == 0 {
			delete(objects, c.namespace)
		}
		return
	}
	if names == nil {
		names = map[string]string{}
		objects[c.namespace] = names
	}
	names[key] = c.uid
}

// claimJournal holds the changes made while a full scan runs. The scan's
// listing may predate them, so its publication replays them in order. mu also
// covers the publication, so no change falls between the two.
type claimJournal struct {
	mu       sync.Mutex
	scanning bool
	changes  []claimChange
	// last is the newest change of each claim name: repeating it adds nothing.
	last map[string]claimChange

	// The two below outlive a scan.
	// seen is what the last event of each claim, snapshot and snapshot class
	// said of what decides it, by kind, namespace and name.
	seen map[string]decidingFields
	// failed is the kinds whose listing failed and has not succeeded since.
	failed map[string]bool
}

// changed records what obj's event says of what decides it and reports whether
// its last event said otherwise. A scan that starts after an event reads at
// least that state, so a rewrite that changes none of it asks for no scan.
// reclassed says that the object named another class before, or that a Ceph
// provisioner is in what changed. Another provisioner's annotation, which
// Kubernetes writes on every claim it provisions, does not count.
func (j *claimJournal) changed(obj *unstructured.Unstructured) (changed, reclassed bool) {
	key, now := seenKey(obj), decidingFieldsOf(obj)
	j.mu.Lock()
	defer j.mu.Unlock()
	prev, ok := j.seen[key]
	if ok && prev == now {
		return false, false
	}
	if j.seen == nil {
		j.seen = map[string]decidingFields{}
	}
	j.seen[key] = now
	provisioners := []string{prev.annotated, prev.annotatedBeta, now.annotated, now.annotatedBeta}
	return true, ok && prev.uid == now.uid && (prev.class != "" && prev.class != now.class || slices.ContainsFunc(provisioners, isCephDriver))
}

func tracksDecidingFields(kind string) bool {
	return scopedClaimKind(kind) || kind == agentwire.VolumeSnapshotClassKind
}

// forget drops what changed recorded of a deleted object.
func (j *claimJournal) forget(obj *unstructured.Unstructured) {
	j.mu.Lock()
	defer j.mu.Unlock()
	delete(j.seen, seenKey(obj))
}

// forgetKind drops what changed recorded of a kind: a watch that opens from
// now delivers no deletion or edit made before it.
func (j *claimJournal) forgetKind(kind string) {
	j.mu.Lock()
	defer j.mu.Unlock()
	maps.DeleteFunc(j.seen, func(key string, _ decidingFields) bool { return strings.HasPrefix(key, kind+"/") })
}

func seenKey(obj *unstructured.Unstructured) string {
	return obj.GetKind() + "/" + obj.GetNamespace() + "/" + obj.GetName()
}

// decidingFields is what a scan and the watch decide an object's allowlist
// entry by: its incarnation, class, bound content, a class's driver and the
// recorded provisioners.
type decidingFields struct {
	uid, class, content, driver, annotated, annotatedBeta string
}

func decidingFieldsOf(obj *unstructured.Unstructured) decidingFields {
	sk, _ := storageKindOf(obj.GetKind())
	class, _, _ := unstructured.NestedString(obj.Object, "spec", sk.classField)
	content, _, _ := unstructured.NestedString(obj.Object, "status", sk.contentField)
	driver, _, _ := unstructured.NestedString(obj.Object, "driver")
	annotations := obj.GetAnnotations()
	return decidingFields{uid: string(obj.GetUID()), class: class, content: content, driver: driver,
		annotated: annotations[provisionerAnnotations[0]], annotatedBeta: annotations[provisionerAnnotations[1]]}
}

// failedAnew reports whether a listing the allowlist is built from failed for
// the first time since it last succeeded. Claim and snapshot churn queue no
// scan that would repair it, so one more is queued, and no second while it
// keeps failing. A listing the scan's cut skipped is neither. The caller holds
// j.mu.
func (j *claimJournal) failedAnew(listed, cut map[string]bool) (anew bool) {
	for _, src := range storageAllowlistSources {
		for _, kind := range []string{src.kind, scannedClassKind(src.classKind), src.content} {
			switch {
			case listed[kind]:
				delete(j.failed, kind)
			case kind != "" && !cut[kind] && !j.failed[kind]:
				if j.failed == nil {
					j.failed = map[string]bool{}
				}
				j.failed[kind], anew = true, true
			}
		}
	}
	return anew
}

// add keeps c for the running scan, whatever the published allowlist holds:
// the listing that scan publishes may differ from it.
func (j *claimJournal) add(c claimChange) {
	key := c.namespace + "/" + c.kind + "/" + c.name
	if prev, ok := j.last[key]; !j.scanning || ok && prev == c {
		return
	}
	if j.last == nil {
		j.last = map[string]claimChange{}
	}
	j.last[key] = c
	j.changes = append(j.changes, c)
}

func (j *claimJournal) running() bool {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.scanning
}

func (j *claimJournal) begin() {
	j.mu.Lock()
	defer j.mu.Unlock()
	j.scanning, j.changes, j.last = true, nil, nil
}

// end drops what a scan that never published left behind.
func (j *claimJournal) end() {
	j.mu.Lock()
	defer j.mu.Unlock()
	j.scanning, j.changes, j.last = false, nil, nil
}

// replay applies the journal to a scan's allowlist and empties it. It adds a
// claim by the rule of the scan (backingOfClaim) over the classes about to be
// published: its class is Ceph's, or is gone and the claim records a Ceph
// provisioner. It reports whether only another scan can decide what it left
// out: a snapshot, which its content may make Ceph's, or an entry the listing
// holds. The caller holds j.mu.
func (j *claimJournal) replay(objects map[string]map[string]string, classes map[string]bool) (undecided bool) {
	for _, c := range j.changes {
		if ceph, seen := classes[c.classKey]; !c.deleted && !ceph && (seen || !c.annotated) {
			undecided = undecided || c.kind == agentwire.VolumeSnapshotKind || !c.changes(objects)
			continue
		}
		c.apply(objects)
	}
	j.scanning, j.changes, j.last = false, nil, nil
	return undecided
}

// changeClaims applies the changes of one object to the published allowlist,
// without mutating the published maps, and journals them for a running scan.
// It re-checks the published storageClasses under claims.mu so an addition
// cannot race with publishStorageScope flipping or deleting the class. A change
// that alters nothing published allocates no new scope, but a running scan
// still gets it. It reports false when there is nothing to change, when no scan
// has published an allowlist yet or when the class of an addition is not
// published as Ceph's.
func (d *EventBasedCephDiscoverer) changeClaims(changes []claimChange) bool {
	d.claims.mu.Lock()
	defer d.claims.mu.Unlock()
	cur := d.currentScope()
	if len(changes) == 0 || !changes[0].deleted && !cur.storageClasses[changes[0].classKey] {
		return false
	}
	for _, c := range changes {
		d.claims.add(c)
	}
	if cur.storageObjects == nil {
		return false
	}
	if !anyChange(cur.storageObjects, changes) {
		return true
	}
	d.updateScope(func(s *scanScope) {
		if s.storageObjects == nil {
			return
		}
		next := maps.Clone(s.storageObjects)
		for _, c := range changes {
			if names, ok := next[c.namespace]; ok {
				next[c.namespace] = maps.Clone(names)
			}
			c.apply(next)
		}
		s.storageObjects = next
	})
	return true
}

func anyChange(objects map[string]map[string]string, changes []claimChange) bool {
	return slices.ContainsFunc(changes, func(c claimChange) bool { return c.changes(objects) })
}

// claimChanges is what a claim or snapshot adds to or takes from the
// allowlist: itself and, as a scan files it, the content bound to it, under
// "default" with no UID. It is empty without a namespace, name and UID.
func claimChanges(obj *unstructured.Unstructured, deleted bool) []claimChange {
	kind, namespace, name, uid := obj.GetKind(), obj.GetNamespace(), obj.GetName(), string(obj.GetUID())
	if namespace == "" || name == "" || uid == "" {
		return nil
	}
	sk, _ := storageKindOf(kind)
	class, _, _ := unstructured.NestedString(obj.Object, "spec", sk.classField)
	c := claimChange{kind: kind, namespace: namespace, name: name, uid: uid, classKey: sk.classKind + "/" + class, deleted: deleted,
		annotated: !deleted && backingOfClaim(kind, obj.Object, nil) == backingCeph}
	changes := []claimChange{c}
	if sk.content != "" {
		if content, _, _ := unstructured.NestedString(obj.Object, "status", sk.contentField); content != "" {
			changes = append(changes, claimChange{kind: sk.content, namespace: metav1.NamespaceDefault, name: content, classKey: c.classKey, deleted: deleted})
		}
	}
	return changes
}

// recordClaim puts a claim or snapshot in the allowlist, so its Events ship
// without a scan. It reports false, leaving the scan to decide, unless the
// published classes say its class is Ceph's: an annotation alone may be another
// cluster's (backingOfClaim).
func (d *EventBasedCephDiscoverer) recordClaim(obj *unstructured.Unstructured) bool {
	return d.changeClaims(claimChanges(obj, false))
}

// forgetClaim takes a deleted claim or snapshot out of the allowlist. It
// reports false when a scan has to do it, or to decide a snapshot whose class
// does not: one known Ceph-backed by its content alone.
func (d *EventBasedCephDiscoverer) forgetClaim(obj *unstructured.Unstructured) bool {
	changes := claimChanges(obj, true)
	return len(changes) > 0 && d.changeClaims(changes) && (obj.GetKind() == claimKind || d.getStorageClasses()[changes[0].classKey])
}

// unlisted reports whether the published allowlist lacks a claim or snapshot
// the watch could not record, or the content bound to it.
func (d *EventBasedCephDiscoverer) unlisted(obj *unstructured.Unstructured) bool {
	objects := d.getStorageNamespaces()
	changes := claimChanges(obj, false)
	return objects != nil && (len(changes) == 0 || anyChange(objects, changes))
}

// boundToUnseenContent reports whether obj is a snapshot or group snapshot
// bound to a content no scan has published: that content may be what makes it
// Ceph's.
func (d *EventBasedCephDiscoverer) boundToUnseenContent(obj *unstructured.Unstructured) bool {
	sk, _ := storageKindOf(obj.GetKind())
	content, _, _ := unstructured.NestedString(obj.Object, "status", sk.contentField)
	_, seen := d.getStorageClasses()[sk.content+"/"+content]
	return content != "" && !seen
}

// boundToForeignContent reports whether obj, a snapshot or group snapshot of a
// class known not to be Ceph's, is bound to the pre-provisioned content it
// names, which no scan has published: its driver decides the snapshot before
// the class does (backingOfClaim). A content the controller makes has the
// driver of the class.
func (d *EventBasedCephDiscoverer) boundToForeignContent(obj *unstructured.Unstructured) bool {
	snapContent, _, _ := unstructured.NestedString(obj.Object, "spec", "source", "volumeSnapshotContentName")
	groupContent, _, _ := unstructured.NestedString(obj.Object, "spec", "source", "volumeGroupSnapshotContentName")
	return (snapContent != "" || groupContent != "") && d.boundToUnseenContent(obj)
}

// listed reports whether the published allowlist holds obj itself. An entry
// that an edit no longer makes Ceph's leaves by a scan.
func (d *EventBasedCephDiscoverer) listed(obj *unstructured.Unstructured) bool {
	uid := d.getStorageNamespaces()[obj.GetNamespace()][obj.GetKind()+"/"+obj.GetName()]
	return uid != "" && uid == string(obj.GetUID())
}

// awaitsDefaultClass reports whether obj is a VolumeSnapshot of a claim that
// names no class yet. A scan has nothing to decide it by: the snapshot
// controller names the default class, when there is one, by MODIFIED.
func awaitsDefaultClass(obj *unstructured.Unstructured) bool {
	class, _, _ := unstructured.NestedString(obj.Object, "spec", "volumeSnapshotClassName")
	claim, _, _ := unstructured.NestedString(obj.Object, "spec", "source", "persistentVolumeClaimName")
	content, _, _ := unstructured.NestedString(obj.Object, "status", "boundVolumeSnapshotContentName")
	return obj.GetKind() == agentwire.VolumeSnapshotKind && class == "" && claim != "" && content == ""
}

// snapshotClassEdited reports whether a modified VolumeSnapshotClass makes the
// published one wrong, or may: a running scan can still publish an older driver.
// The watch decides snapshots by the published classes.
func (d *EventBasedCephDiscoverer) snapshotClassEdited(obj *unstructured.Unstructured) bool {
	if d.claims.running() {
		return true
	}
	driver, _, _ := unstructured.NestedString(obj.Object, "driver")
	ceph, seen := d.getStorageClasses()[agentwire.VolumeSnapshotClassKind+"/"+obj.GetName()]
	return seen && ceph != isCephDriver(driver)
}

// settledContentDeletion reports whether a snapshot content's deletion leaves a
// scan nothing to decide. The controller names the content it makes for a
// snapshot "snapcontent-<snapshot UID>": that snapshot names the content's
// class, so a Ceph class keeps it Ceph's without the content. Any other content
// may be all that makes its snapshot Ceph's. A running scan may have read the
// class gone already.
func (d *EventBasedCephDiscoverer) settledContentDeletion(obj *unstructured.Unstructured) bool {
	spec := func(path ...string) string {
		v, _, _ := unstructured.NestedString(obj.Object, append([]string{"spec"}, path...)...)
		return v
	}
	// running first: a scan that published in between left current classes.
	uid := spec("volumeSnapshotRef", "uid")
	return isCephDriver(spec("driver")) && uid != "" && obj.GetName() == "snapcontent-"+uid &&
		!d.claims.running() && d.getStorageClasses()[agentwire.VolumeSnapshotClassKind+"/"+spec("volumeSnapshotClassName")]
}
