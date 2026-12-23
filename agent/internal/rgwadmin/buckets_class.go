package rgwadmin

import (
	"context"
	"strings"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	api "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/rgwadmin"
)

// bucketClass says who owns a bucket's lifecycle (docs/specs/object-buckets.md, Bucket classes).
type bucketClass string

const (
	classClaim        bucketClass = "claim"
	classCOSI         bucketClass = "cosi"
	classRookInternal bucketClass = "rook_internal"
	classCefiro       bucketClass = "cefiro"
	classNative       bucketClass = "native"
)

const (
	// rookCheckerPrefix starts the name of Rook's health checker bucket.
	rookCheckerPrefix = "rook-ceph-bucket-checker"
	// rookCOSIDriverName is the name of the Ceph COSI driver Rook deploys (CephCOSIDriver); the driver prefixes it
	// with the namespace it runs in ("rook-ceph.ceph.objectstorage.k8s.io"), so a driver name is Rook's when it is
	// this name or ends with it after a dot.
	rookCOSIDriverName = "ceph.objectstorage.k8s.io"
)

// classOfBucket judges the rows of the table in order from live lists: an ObjectBucket of this store that names
// the bucket, a COSI Bucket of a Rook driver that names it, on a store of a zone a claim user as the owner (the
// claim may live in another cluster of the zone), Rook's own names and users, Cefiro's admin user, and
// native otherwise. A list that cannot be read is managed_unchecked, not started.
func (s *session) classOfBucket(ctx context.Context, name, owner string) (bucketClass, error) {
	lctx, cancel := context.WithTimeout(ctx, s.bounds.call)
	defer cancel()
	claims, err := s.e.kube.List(lctx, gvkObjectBkt, "", "")
	if err != nil {
		return "", refuse(api.CodeManagedUnchecked, true)
	}
	cosi, err := s.e.kube.List(lctx, gvkCOSIBucket, "", "")
	if err != nil {
		return "", refuse(api.CodeManagedUnchecked, true)
	}
	for i := range claims {
		if claimNamesBucket(&claims[i], s.t, name) {
			return classClaim, nil
		}
	}
	for i := range cosi {
		if cosiNamesBucket(&cosi[i], name) {
			return classCOSI, nil
		}
	}
	switch {
	case s.t.zoned && api.ManagedByName(owner) == api.ManagerClaimOwner:
		return classClaim, nil
	case strings.HasPrefix(name, rookCheckerPrefix), owner == api.RookAdminUser, owner == api.RookDashboardUser:
		return classRookInternal, nil
	case strings.HasSuffix(owner, api.AdminUserSuffix):
		return classCefiro, nil
	}
	return classNative, nil
}

// claimNamesBucket: an ObjectBucket of this store whose endpoint is the bucket. The store is the one
// spec.additionalState names (both keys) or, without both, the Service of spec.endpoint.bucketHost: Rook before
// v1.11 wrote no additionalState, and the API's store dependents count those buckets the same way.
func claimNamesBucket(ob *unstructured.Unstructured, t target, name string) bool {
	for _, store := range t.peers {
		if claimNamesBucket(ob, target{namespace: t.namespace, store: store}, name) {
			return true
		}
	}
	state, _, _ := unstructured.NestedStringMap(ob.Object, "spec", "additionalState")
	if state["objectStoreName"] != "" && state["objectStoreNamespace"] != "" {
		if state["objectStoreName"] != t.store || state["objectStoreNamespace"] != t.namespace {
			return false
		}
	} else {
		host, _, _ := unstructured.NestedString(ob.Object, "spec", "endpoint", "bucketHost")
		host = strings.TrimSuffix(host, ".")
		if svc := t.host(); host != svc && !strings.HasPrefix(host, svc+".") {
			return false
		}
	}
	bucket, _, _ := unstructured.NestedString(ob.Object, "spec", "endpoint", "bucketName")
	return bucket == name
}

// cosiNamesBucket: a COSI Bucket of a Rook driver whose status names the bucket, whatever its store.
func cosiNamesBucket(b *unstructured.Unstructured, name string) bool {
	id, _, _ := unstructured.NestedString(b.Object, "status", "bucketID")
	if id != name {
		return false
	}
	driver, _, _ := unstructured.NestedString(b.Object, "spec", "driverName")
	return driver == rookCOSIDriverName || strings.HasSuffix(driver, "."+rookCOSIDriverName)
}

// refusedFor reports whether a class refuses the write op: quota, owner and removal need a native bucket, a rate
// limit is refused only on Rook's and Cefiro's own buckets.
func (c bucketClass) refusedFor(op string) bool {
	switch c {
	case classNative:
		return false
	case classClaim, classCOSI:
		return api.IsNativeOnly(op)
	}
	return true
}
