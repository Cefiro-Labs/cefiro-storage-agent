package resourcepolicy

import (
	"errors"
	"testing"

	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// Independent security review: real Kubernetes DefaultRESTMapper with controlled
// discovery records. There is no Kubernetes server or resource mutation here.
func TestIndependentDeleteReviewMappingAndVersions(t *testing.T) {
	versions := []schema.GroupVersion{{Version: "v1"}, {Group: "apiextensions.k8s.io", Version: "v1"}, {Group: "ceph.rook.io", Version: "v1"}}
	mapper := meta.NewDefaultRESTMapper(versions)
	for _, target := range []schema.GroupVersionKind{{Version: "v1", Kind: "Namespace"}, {Group: "apiextensions.k8s.io", Version: "v1", Kind: "CustomResourceDefinition"}, {Group: "ceph.rook.io", Version: "v1", Kind: "CephCluster"}, {Version: "v1", Kind: "ConfigMap"}} {
		mapper.Add(target, meta.RESTScopeRoot)
	}
	for _, target := range []schema.GroupKind{{Kind: "Namespace"}, {Group: "apiextensions.k8s.io", Kind: "CustomResourceDefinition"}, {Group: "ceph.rook.io", Kind: "CephCluster"}} {
		if !errors.Is(ValidateGenericDeletion(target.Group, target.Kind), ErrManagedMutation) {
			t.Fatalf("admitted %s", target)
		}
	}
	for _, target := range []schema.GroupKind{
		{Kind: "ns"}, {Kind: "namespaces"}, {Kind: "namespace"}, {Kind: "Namespace "},
		{Group: "core", Kind: "Namespace"}, {Group: "v1", Kind: "Namespace"},
		{Kind: "CustomResourceDefinition"}, {Group: "apiextensions.k8s.io", Kind: "crd"},
		{Group: "apiextensions.k8s.io/v1", Kind: "CustomResourceDefinition"},
		{Group: "apiextensions.k8s.io", Kind: "customresourcedefinitions"},
		{Kind: "CephCluster"}, {Group: "ceph.rook.io", Kind: "cephcluster"},
	} {
		// Mirror exact-version then preferred-version fallback used by kube.Mapper.
		if _, err := mapper.RESTMapping(target, "v1"); err == nil {
			t.Fatalf("variant mapped unexpectedly: %s", target)
		}
		if _, err := mapper.RESTMapping(target); err == nil {
			t.Fatalf("variant mapped through fallback: %s", target)
		}
	}
	if err := ValidateGenericDeletion("", "ConfigMap"); err != nil {
		t.Fatal(err)
	}
	if _, err := mapper.RESTMapping(schema.GroupKind{Kind: "ConfigMap"}, "v1"); err != nil {
		t.Fatal(err)
	}
}

func TestIndependentDeleteReviewFinalizerVariants(t *testing.T) {
	for _, patch := range []struct{ typ, body string }{
		{"json", `[{"op":"replace","path":"/metadata/finalizers/0","value":"x"}]`},
		{"json", `[{"op":"move","from":"/metadata/finalizers","path":"/spec/x"}]`},
		{"json", `[{"op":"replace","path":"","value":{}}]`},
		{"merge", `{"metadata":{"final\u0069zers":null}}`},
		{"strategic", `{"metadata":{"$deleteFromPrimitiveList/finalizers":["customresourcecleanup.apiextensions.k8s.io"]}}`},
	} {
		if !errors.Is(ValidateGenericPatch("apiextensions.k8s.io", "CustomResourceDefinition", patch.typ, patch.body), ErrManagedMutation) {
			t.Fatalf("finalizer patch admitted: %s", patch.body)
		}
	}
	if err := ValidateGenericPatch("apiextensions.k8s.io", "CustomResourceDefinition", "merge", `{"metadata":{"labels":{"review":"true"}}}`); err != nil {
		t.Fatal(err)
	}
}
