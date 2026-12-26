package eventbased

import (
	"maps"
	"sync"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// claimKind is the one claim kind the watch keeps in the storage allowlist
// itself. A snapshot also names a content filed under "default", and the
// deletion of a content queues a scan anyway, so snapshots keep scanning.
const claimKind = "PersistentVolumeClaim"

// claimChange is one change a watch made to the allowlist's claims.
type claimChange struct {
	namespace, name, uid, class string
	deleted                     bool
	// annotated says that the claim itself records a Ceph provisioner.
	annotated bool
}

// changes reports whether apply would alter objects. A deletion removes the
// entry of its own UID only: a late one leaves a recreated claim alone.
func (c claimChange) changes(objects map[string]map[string]string) bool {
	uid, ok := objects[c.namespace][claimKind+"/"+c.name]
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
	names, key := objects[c.namespace], claimKind+"/"+c.name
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
}

// add keeps c for the running scan, whatever the published allowlist holds:
// the listing that scan publishes may differ from it.
func (j *claimJournal) add(c claimChange) {
	key := c.namespace + "/" + c.name
	if prev, ok := j.last[key]; !j.scanning || ok && prev == c {
		return
	}
	if j.last == nil {
		j.last = map[string]claimChange{}
	}
	j.last[key] = c
	j.changes = append(j.changes, c)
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
// provisioner. The caller holds j.mu.
func (j *claimJournal) replay(objects map[string]map[string]string, classes map[string]bool) {
	for _, c := range j.changes {
		if ceph, seen := classes["StorageClass/"+c.class]; !c.deleted && !ceph && (seen || !c.annotated) {
			continue
		}
		c.apply(objects)
	}
	j.scanning, j.changes, j.last = false, nil, nil
}

// changeClaim applies c to the published allowlist, without mutating the
// published maps, and journals it for a running scan. It re-checks the
// published storageClasses under claims.mu so an addition cannot race with
// publishStorageScope flipping or deleting the class. A change that alters
// nothing published allocates no new scope, but a running scan still gets it.
// It reports false when no scan has published an allowlist yet or the class is
// no longer published as Ceph's.
func (d *EventBasedCephDiscoverer) changeClaim(c claimChange) bool {
	d.claims.mu.Lock()
	defer d.claims.mu.Unlock()
	cur := d.currentScope()
	if !c.deleted && !cur.storageClasses["StorageClass/"+c.class] {
		return false
	}
	d.claims.add(c)
	if cur.storageObjects == nil {
		return false
	}
	if !c.changes(cur.storageObjects) {
		return true
	}
	d.updateScope(func(s *scanScope) {
		if s.storageObjects == nil || !c.changes(s.storageObjects) {
			return
		}
		next := maps.Clone(s.storageObjects)
		if names, ok := next[c.namespace]; ok {
			next[c.namespace] = maps.Clone(names)
		}
		c.apply(next)
		s.storageObjects = next
	})
	return true
}

// recordClaim puts a claim in the allowlist, so its Events ship without a
// scan. It reports false, leaving the scan to decide, unless the published
// classes say the claim's class is Ceph's: an annotation alone may be another
// cluster's (backingOfClaim).
func (d *EventBasedCephDiscoverer) recordClaim(obj *unstructured.Unstructured) bool {
	class, _, _ := unstructured.NestedString(obj.Object, "spec", "storageClassName")
	namespace, name, uid := obj.GetNamespace(), obj.GetName(), string(obj.GetUID())
	if namespace == "" || name == "" || uid == "" {
		return false
	}
	return d.changeClaim(claimChange{namespace: namespace, name: name, uid: uid, class: class,
		annotated: backingOfClaim(claimKind, obj.Object, nil) == backingCeph})
}

// forgetClaim takes a deleted claim out of the allowlist. It reports false
// when a scan has to do it.
func (d *EventBasedCephDiscoverer) forgetClaim(obj *unstructured.Unstructured) bool {
	namespace, name, uid := obj.GetNamespace(), obj.GetName(), string(obj.GetUID())
	return namespace != "" && name != "" && uid != "" && d.changeClaim(claimChange{namespace: namespace, name: name, uid: uid, deleted: true})
}
