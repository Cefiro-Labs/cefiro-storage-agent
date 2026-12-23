package rgwadmin

import (
	"context"
	"fmt"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	api "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/rgwadmin"
)

// target is what a live CephObjectStore tells the executor about where to dial.
type target struct {
	store     string
	peers     []string // the other stores of its zone in the namespace
	zoned     bool     // spec.zone names a zone, which other stores and clusters may serve
	namespace string
	port      int64
	dnsName   string // spec.hosting.advertiseEndpoint.dnsName: an extra name the certificate may carry
}

// host is the store's own Service name (criterion 13).
func (t target) host() string {
	return fmt.Sprintf("rook-ceph-rgw-%s.%s.svc", t.store, t.namespace)
}

// url is the base URL of the Admin Ops API: always HTTPS, always the Service.
func (t target) url() string { return fmt.Sprintf("https://%s:%d", t.host(), t.port) }

// tlsNames are the names a certificate may be valid for, in the order tried.
func (t target) tlsNames() []string {
	names := []string{t.host(), t.host() + ".cluster.local"}
	if t.dnsName != "" {
		names = append(names, t.dnsName)
	}
	return names
}

// resolveStore reads the live store and binds it to the reviewed one: the UID
// must match, an external store is unsupported, and the store must serve HTTPS
// and have reported its secure endpoint (criteria 11 and 13).
func (e *Executor) resolveStore(ctx context.Context, namespace string, args map[string]string, mutation bool) (target, error) {
	store := args[api.ArgStore]
	items, err := e.kube.List(ctx, gvkStore, namespace, "metadata.name="+store)
	if err != nil {
		return target{}, refuse(api.CodeStoreNotFound, mutation)
	}
	var live *unstructured.Unstructured
	for i := range items {
		if items[i].GetName() == store && items[i].GetNamespace() == namespace {
			live = &items[i]
		}
	}
	if live == nil {
		return target{}, refuse(api.CodeStoreNotFound, mutation)
	}
	if string(live.GetUID()) != args[api.ArgStoreUID] {
		return target{}, refuse(api.CodeStoreChanged, mutation)
	}
	if endpoints, _, _ := unstructured.NestedSlice(live.Object, "spec", "gateway", "externalRgwEndpoints"); len(endpoints) > 0 {
		return target{}, refuse(api.CodeStoreUnsupported, mutation)
	}
	port, _, _ := unstructured.NestedFieldNoCopy(live.Object, "spec", "gateway", "securePort")
	securePort := asInt64(port)
	if securePort <= 0 || securePort > 65535 {
		return target{}, refuse(api.CodeNoTLS, mutation)
	}
	if endpoint, _, _ := unstructured.NestedString(live.Object, "status", "info", "secureEndpoint"); endpoint == "" {
		return target{}, refuse(api.CodeNoEndpoint, mutation)
	}
	dns, _, _ := unstructured.NestedString(live.Object, "spec", "hosting", "advertiseEndpoint", "dnsName")
	t := target{store: store, namespace: namespace, port: securePort, dnsName: dns}
	zone, _, err := unstructured.NestedString(live.Object, "spec", "zone", "name")
	if mutation && err != nil {
		return target{}, refuse(api.CodeManagedUnchecked, true)
	}
	t.zoned = zone != ""
	if mutation && t.zoned {
		stores, err := e.kube.List(ctx, gvkStore, namespace, "")
		if err != nil {
			return target{}, refuse(api.CodeManagedUnchecked, true)
		}
		for i := range stores {
			other := &stores[i]
			if other.GetNamespace() != namespace || other.GetName() == store {
				continue
			}
			z, _, err := unstructured.NestedString(other.Object, "spec", "zone", "name")
			if err != nil {
				return target{}, refuse(api.CodeManagedUnchecked, true)
			}
			if z == zone {
				t.peers = append(t.peers, other.GetName())
			}
		}
	}
	return t, nil
}

func asInt64(v any) int64 {
	switch n := v.(type) {
	case int64:
		return n
	case int:
		return int64(n)
	case float64:
		return int64(n)
	case int32:
		return int64(n)
	}
	return 0
}
