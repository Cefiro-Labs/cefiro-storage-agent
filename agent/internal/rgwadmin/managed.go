package rgwadmin

import (
	"context"
	"slices"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	api "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/rgwadmin"
)

// checkNotManaged refuses, before any mutating request, a user that Rook or
// Cefiro manages (criterion 22): by name (the claim prefix, Rook's own admin and
// dashboard users, the -cefiro-admin suffix), by a CephObjectStoreUser of this
// store, or by an ObjectBucket of this store that names it as its user. A live
// list that cannot be read fails closed.
func (e *Executor) checkNotManaged(ctx context.Context, t target, uid string) error {
	if api.ManagedByName(uid) != api.ManagerNone {
		return refuse(api.CodeManagedUser, true)
	}
	users, err := e.kube.List(ctx, gvkStoreUser, "", "")
	if err != nil {
		return refuse(api.CodeManagedUnchecked, true)
	}
	for i := range users {
		if userCRNames(&users[i], t, uid) {
			return refuse(api.CodeManagedUser, true)
		}
	}
	buckets, err := e.kube.List(ctx, gvkObjectBkt, "", "")
	if err != nil {
		return refuse(api.CodeManagedUnchecked, true)
	}
	for i := range buckets {
		if bucketOwnedBy(&buckets[i], t, uid) {
			return refuse(api.CodeManagedUser, true)
		}
	}
	return nil
}

// userCRNames: a CephObjectStoreUser called uid whose store is this one and
// whose cluster namespace (its own, when unset) is the store's.
func userCRNames(cr *unstructured.Unstructured, t target, uid string) bool {
	if cr.GetName() != uid {
		return false
	}
	store, _, _ := unstructured.NestedString(cr.Object, "spec", "store")
	cluster, _, _ := unstructured.NestedString(cr.Object, "spec", "clusterNamespace")
	if cluster == "" {
		cluster = cr.GetNamespace()
	}
	return (store == t.store || slices.Contains(t.peers, store)) && cluster == t.namespace
}

// bucketOwnedBy: an ObjectBucket of this store whose additionalState names uid
// as the Ceph user (the generated one, or a bucketOwner's).
func bucketOwnedBy(ob *unstructured.Unstructured, t target, uid string) bool {
	state, _, _ := unstructured.NestedStringMap(ob.Object, "spec", "additionalState")
	return state["cephUser"] == uid && (state["objectStoreName"] == t.store || slices.Contains(t.peers, state["objectStoreName"])) && state["objectStoreNamespace"] == t.namespace
}
