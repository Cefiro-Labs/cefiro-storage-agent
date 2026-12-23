package rgwadmin

import (
	"net/http"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	api "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/rgwadmin"
)

// my-store and "clients" are in one zone, so the gateway of my-store serves the bucket of a claim of "clients".
func TestSharedZonePurgeOfAClaimsBucketIsBlocked(t *testing.T) {
	e := newEnv(t)
	st := e.kube.objects["CephObjectStore"][0]
	_ = unstructured.SetNestedField(st.Object, "zone-a", "spec", "zone", "name")
	other := *st.DeepCopy()
	other.SetName("clients")
	other.SetUID("uid-clients")
	e.kube.objects["CephObjectStore"] = append(e.kube.objects["CephObjectStore"], other)
	e.addBucket("data-1234", "app-user", 900, 4<<30)
	e.rgw.add(&fakeUser{ID: "app-user"})
	e.kube.objects["ObjectBucket"] = []unstructured.Unstructured{claimOf("data-1234", "clients", "app-user")}
	res, err := e.run(api.OpBucketRemove, "bucket", "data-1234", "purge_objects", "true")
	t.Logf("before=%+v err=%v", res.Before, err)
	for _, r := range e.rgw.writes() {
		t.Logf("gateway got %s %s %v", r.Method, r.Path, r.Query)
		if r.Method == http.MethodDelete {
			t.Errorf("the purge of a claim's bucket reached the gateway")
		}
	}
}

// A CephObjectStoreUser of "clients" is a user of the same zone, so the gateway of my-store holds it too.
func TestSharedZoneRookUserIsProtected(t *testing.T) {
	for _, op := range []string{api.OpKeyRemove, api.OpUserModify, api.OpUserRemove} {
		e := newEnv(t)
		st := e.kube.objects["CephObjectStore"][0]
		_ = unstructured.SetNestedField(st.Object, "zone-a", "spec", "zone", "name")
		other := *st.DeepCopy()
		other.SetName("clients")
		other.SetUID("uid-clients")
		e.kube.objects["CephObjectStore"] = append(e.kube.objects["CephObjectStore"], other)
		e.kube.objects["CephObjectStoreUser"] = append(e.kube.objects["CephObjectStoreUser"], storeUserCR("rook-ceph", "alice", "clients", ""))
		var kv []string
		for k, v := range argsFor(op, "alice") {
			if k != api.ArgStore && k != api.ArgStoreUID {
				kv = append(kv, k, v)
			}
		}
		_, err := e.run(op, kv...)
		if err == nil || len(e.rgw.writes()) != 0 {
			t.Errorf("%s err=%v writes=%d", op, err, len(e.rgw.writes()))
		}
	}
}

// A bucket whose claim user owns it, with no claim left: nobody manages it on a standalone store (a Retain claim that
// went), and in a zone the claim may live in another cluster.
func TestRetainedClaimBucketIsManagedOnlyInAZone(t *testing.T) {
	for _, zoned := range []bool{false, true} {
		e := newEnv(t)
		if zoned {
			_ = unstructured.SetNestedField(e.kube.objects["CephObjectStore"][0].Object, "zone-a", "spec", "zone", "name")
		}
		e.addBucket("data-1234", "obc-apps-data", 900, 4<<30)
		e.rgw.add(&fakeUser{ID: "obc-apps-data"})
		_, err := e.run(api.OpBucketRemove, "bucket", "data-1234", "purge_objects", "true")
		if refused := err != nil && len(e.rgw.writes()) == 0; refused != zoned {
			t.Errorf("zoned=%v: err=%v writes=%d", zoned, err, len(e.rgw.writes()))
		}
	}
}
