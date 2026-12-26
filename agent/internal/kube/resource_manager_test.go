package kube

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	apiextensionsfake "k8s.io/apiextensions-apiserver/pkg/client/clientset/clientset/fake"
	k8serrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/dynamic/fake"
	kubefake "k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/kubernetes/scheme"
	k8stesting "k8s.io/client-go/testing"
)

// newTestResourceManager now accepts a mapping function for the tests.
func newTestResourceManager(t *testing.T, mapperFunc RESTMappingFunc, initialObjects ...runtime.Object) (*ResourceManager, *fake.FakeDynamicClient) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	dynamicClient := fake.NewSimpleDynamicClient(scheme.Scheme, initialObjects...)
	installApplyFixture(dynamicClient)
	typedClient := kubefake.NewSimpleClientset()
	apiExtClient := apiextensionsfake.NewSimpleClientset().ApiextensionsV1()

	if mapperFunc == nil {
		// Provides a basic default mock if none is specified.
		mapperFunc = func(gvk schema.GroupVersionKind) (*meta.RESTMapping, error) {
			if gvk.Kind == "Pod" {
				return &meta.RESTMapping{
					Resource: schema.GroupVersionResource{Version: "v1", Resource: "pods"},
					Scope:    meta.RESTScopeNamespace,
				}, nil
			}
			if gvk.Kind == "ConfigMap" {
				return &meta.RESTMapping{
					Resource: schema.GroupVersionResource{Version: "v1", Resource: "configmaps"},
					Scope:    meta.RESTScopeNamespace,
				}, nil
			}
			return nil, errors.New("gvk not found in mock mapper")
		}
	}

	rm, err := NewResourceManager(dynamicClient, typedClient, apiExtClient, mapperFunc, logger)
	require.NoError(t, err)

	return rm, dynamicClient
}

func TestResourceManager_ListResources(t *testing.T) {
	pod1 := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "v1",
			"kind":       "Pod",
			"metadata": map[string]interface{}{
				"name":      "pod-1",
				"namespace": "ns-a",
				"labels":    map[string]interface{}{"app": "app-1"},
			},
		},
	}
	pod2 := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "v1",
			"kind":       "Pod",
			"metadata": map[string]interface{}{
				"name":      "pod-2",
				"namespace": "ns-b",
				"labels":    map[string]interface{}{"app": "app-2"},
			},
		},
	}
	podGVK := schema.GroupVersionKind{Version: "v1", Kind: "Pod"}

	rm, _ := newTestResourceManager(t, nil, pod1, pod2)

	t.Run("should list all resources when no namespace is specified", func(t *testing.T) {
		list, err := rm.ListResources(context.Background(), podGVK, ListOptions{})
		require.NoError(t, err)
		assert.Len(t, list.Items, 2)
	})

	t.Run("should filter by namespace", func(t *testing.T) {
		list, err := rm.ListResources(context.Background(), podGVK, ListOptions{Namespace: "ns-a"})
		require.NoError(t, err)
		require.Len(t, list.Items, 1)
		assert.Equal(t, "pod-1", list.Items[0].GetName())
	})

	t.Run("should filter by label selector", func(t *testing.T) {
		opts := ListOptions{LabelSelector: "app=app-2"}
		list, err := rm.ListResources(context.Background(), podGVK, opts)
		require.NoError(t, err)
		require.Len(t, list.Items, 1)
		assert.Equal(t, "pod-2", list.Items[0].GetName())
	})
}

// bundleMapper maps the few kinds used by the ApplyManifest tests.
func bundleMapper(gvk schema.GroupVersionKind) (*meta.RESTMapping, error) {
	switch gvk.Kind {
	case "Namespace":
		return &meta.RESTMapping{Resource: schema.GroupVersionResource{Version: "v1", Resource: "namespaces"}, Scope: meta.RESTScopeRoot}, nil
	case "ConfigMap":
		return &meta.RESTMapping{Resource: schema.GroupVersionResource{Version: "v1", Resource: "configmaps"}, Scope: meta.RESTScopeNamespace}, nil
	case "ServiceAccount":
		return &meta.RESTMapping{Resource: schema.GroupVersionResource{Version: "v1", Resource: "serviceaccounts"}, Scope: meta.RESTScopeNamespace}, nil
	}
	return nil, errors.New("no match for kind " + gvk.Kind)
}

func TestResourceManager_ApplyManifest_DefaultsNamespaceAndApplies(t *testing.T) {
	rm, dynamicClient := newTestResourceManager(t, bundleMapper)

	// The ServiceAccount omits metadata.namespace (the `helm template` gotcha);
	// it must be defaulted to the bundle's namespace and not rejected.
	manifest := `
apiVersion: v1
kind: Namespace
metadata:
  name: rook-ceph
---
apiVersion: v1
kind: ServiceAccount
metadata:
  name: ceph-csi
---
apiVersion: v1
kind: ConfigMap
metadata:
  name: cm
  namespace: rook-ceph
data:
  k: v
`
	results, err := rm.ApplyManifest(context.Background(), []byte(manifest))
	require.NoError(t, err)
	require.Len(t, results, 3)
	for _, r := range results {
		assert.Empty(t, r.Error, "doc %s/%s should apply", r.Kind, r.Name)
	}

	// The namespace-less ServiceAccount landed in the bundle namespace.
	saGVR := schema.GroupVersionResource{Version: "v1", Resource: "serviceaccounts"}
	got, err := dynamicClient.Resource(saGVR).Namespace("rook-ceph").Get(context.Background(), "ceph-csi", metav1.GetOptions{})
	require.NoError(t, err)
	assert.Equal(t, "rook-ceph", got.GetNamespace())
}

// A namespaced document without metadata.namespace lands in the bundle's
// namespace only when the bundle declares exactly one Namespace; with none or
// several it is refused before any request, and a cluster-scoped document
// never gets one.
func TestResourceManager_ApplyManifest_NamespaceDefaultingNeedsExactlyOneNamespace(t *testing.T) {
	const serviceAccount = `
apiVersion: v1
kind: ServiceAccount
metadata:
  name: ceph-csi
`
	namespace := func(name string) string {
		return "apiVersion: v1\nkind: Namespace\nmetadata:\n  name: " + name + "\n---\n"
	}
	for name, manifest := range map[string]string{
		"no Namespace in the bundle":   serviceAccount,
		"two Namespaces in the bundle": namespace("one") + namespace("two") + serviceAccount,
	} {
		t.Run(name, func(t *testing.T) {
			rm, client := newTestResourceManager(t, bundleMapper)
			results, err := rm.ApplyManifest(context.Background(), []byte(manifest))
			require.Error(t, err)
			assert.Contains(t, err.Error(), "namespace is required")
			assert.Empty(t, results)
			for _, action := range client.Actions() {
				patch, ok := action.(k8stesting.PatchActionImpl)
				require.True(t, ok, "only dry-run patches of the other documents may be sent")
				assert.NotEmpty(t, patch.GetPatchOptions().DryRun, "nothing is written")
				assert.NotEqual(t, "serviceaccounts", action.GetResource().Resource, "the namespace-less document is refused before any request")
			}
		})
	}

	t.Run("one Namespace", func(t *testing.T) {
		rm, client := newTestResourceManager(t, bundleMapper)
		results, err := rm.ApplyManifest(context.Background(), []byte(namespace("rook-ceph")+serviceAccount))
		require.NoError(t, err)
		require.Len(t, results, 2)
		got, err := client.Resource(schema.GroupVersionResource{Version: "v1", Resource: "namespaces"}).Get(context.Background(), "rook-ceph", metav1.GetOptions{})
		require.NoError(t, err)
		assert.Empty(t, got.GetNamespace(), "a cluster-scoped document is never given a namespace")
	})
}

func TestResourceManager_ApplyManifest_PreflightAbortsApply(t *testing.T) {
	rm, dynamicClient := newTestResourceManager(t, bundleMapper)

	// "Widget" has no mapping and no CRD in the bundle: pre-flight must fail and
	// the valid ConfigMap before it must NOT be applied.
	manifest := `
apiVersion: v1
kind: ConfigMap
metadata:
  name: cm
  namespace: rook-ceph
---
apiVersion: example.com/v1
kind: Widget
metadata:
  name: w
  namespace: rook-ceph
`
	results, err := rm.ApplyManifest(context.Background(), []byte(manifest))
	// Pre-flight fails on the unknown kind, so the real apply phase never runs:
	// no per-object results are returned, only the aborting error. (The fake
	// dynamic client does not honour server-side DryRun, so we cannot assert on
	// persistence here — the real apiserver guarantees no writes during dry-run.)
	require.Error(t, err)
	assert.Nil(t, results)
	assert.Contains(t, err.Error(), "nothing was applied")
	assert.Contains(t, err.Error(), "Widget")
	_ = dynamicClient
}

func TestResourceManager_ListResources_GenericListError(t *testing.T) {
	rm, dynamicClient := newTestResourceManager(t, nil)
	dynamicClient.PrependReactor("list", "pods", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("list denied")
	})
	_, err := rm.ListResources(context.Background(), schema.GroupVersionKind{Version: "v1", Kind: "Pod"}, ListOptions{Namespace: "ns"})
	require.Error(t, err)
	assert.False(t, errors.As(err, new(*CRDNotFoundError)), "a failed list is not a missing kind")
	assert.False(t, errors.As(err, new(*KindNotInstalledError)))
}

func TestResourceManager_ApplyManifest_PreflightDecodeErrors(t *testing.T) {
	rm, _ := newTestResourceManager(t, bundleMapper)
	manifest := `
::: not yaml :::
---
apiVersion: v1
kind: ConfigMap
metadata:
  name: cm
  namespace: rook-ceph
`
	_, err := rm.ApplyManifest(context.Background(), []byte(manifest))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "pre-flight validation failed")
}

func TestResourceManager_WatchResources_GenericWatchError(t *testing.T) {
	rm, dynamicClient := newTestResourceManager(t, nil)
	dynamicClient.PrependWatchReactor("pods", func(k8stesting.Action) (bool, watch.Interface, error) {
		return true, nil, errors.New("watch denied")
	})
	_, err := rm.WatchResources(context.Background(), schema.GroupVersionKind{Version: "v1", Kind: "Pod"}, ListOptions{Namespace: "ns"})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "error starting watch")
}

func TestResourceManager_ApplyManifest_PreflightTruncatesShownErrors(t *testing.T) {
	rm, _ := newTestResourceManager(t, bundleMapper)
	var manifest string
	for i := 0; i < 6; i++ {
		manifest += fmt.Sprintf(`
---
apiVersion: example.com/v1
kind: Widget%d
metadata:
  name: w%d
  namespace: rook-ceph
`, i, i)
	}
	_, err := rm.ApplyManifest(context.Background(), []byte(manifest))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "pre-flight validation failed for 6 document(s)")
	assert.NotContains(t, err.Error(), "Widget5")
}

// The mapper never learns Widget: the apply waits out crdEstablishTimeout
// for discovery to serve it (on synctest's clock), then records the Widget's
// own error.
func TestResourceManager_ApplyManifest_ApplyPhaseRecordsPerObjectError(t *testing.T) {
	synctest.Test(t, testApplyPhaseRecordsPerObjectError)
}

func testApplyPhaseRecordsPerObjectError(t *testing.T) {
	rm, _ := newTestResourceManager(t, applyBundleMapper)
	manifest := `
apiVersion: v1
kind: Namespace
metadata:
  name: rook-ceph
---
apiVersion: apiextensions.k8s.io/v1
kind: CustomResourceDefinition
metadata:
  name: widgets.example.com
spec:
  group: example.com
  names:
    kind: Widget
    plural: widgets
  scope: Namespaced
  versions:
  - name: v1
    served: true
    storage: true
    schema:
      openAPIV3Schema:
        type: object
---
apiVersion: v1
kind: ConfigMap
metadata:
  name: cm1
  namespace: rook-ceph
---
apiVersion: example.com/v1
kind: Widget
metadata:
  name: w1
  namespace: rook-ceph
`
	results, err := rm.ApplyManifest(context.Background(), []byte(manifest))
	require.NoError(t, err)
	require.Len(t, results, 4)
	assert.Equal(t, "applied", results[0].Operation)
	assert.Equal(t, "applied", results[1].Operation)
	assert.Equal(t, "applied", results[2].Operation)
	assert.Contains(t, results[3].Error, "apply:")
	assert.Empty(t, results[3].Operation)
}

func TestResourceManager_dryRunObject_NotFoundBundleNamespace(t *testing.T) {
	rm, dynamicClient := newTestResourceManager(t, bundleMapper)
	dynamicClient.PrependReactor("patch", "configmaps", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, k8serrors.NewNotFound(schema.GroupResource{Resource: "namespaces"}, "rook-ceph")
	})
	obj := &unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": "v1", "kind": "ConfigMap",
		"metadata": map[string]interface{}{"name": "cm", "namespace": "rook-ceph"},
	}}
	obj.GetObjectKind().SetGroupVersionKind(schema.GroupVersionKind{Version: "v1", Kind: "ConfigMap"})
	err := rm.dryRunObject(context.Background(), obj, map[string]bool{"rook-ceph": true}, nil, featureApply)
	require.NoError(t, err)
}

// A CR whose CRD ships in the same bundle is an unknown kind at pre-flight time,
// so applyDefaultNamespace could not classify it and left metadata.namespace
// empty. The apply then failed with "namespace is required to address namespaced
// X" — AFTER the Namespace and every CRD had been applied, i.e. the half-applied
// bundle the pre-flight exists to prevent. The defaulting must re-run once the
// CRDs are established and the mapper can classify the kind.
func TestResourceManager_ApplyManifest_DefaultsNamespaceForKindsLearnedAfterCRDApply(t *testing.T) {
	var crdApplied atomic.Bool
	mapper := func(gvk schema.GroupVersionKind) (*meta.RESTMapping, error) {
		if gvk.Kind == "Widget" {
			if !crdApplied.Load() {
				return nil, &meta.NoKindMatchError{GroupKind: gvk.GroupKind(), SearchedVersions: []string{gvk.Version}}
			}
			return &meta.RESTMapping{
				Resource: schema.GroupVersionResource{Group: "example.com", Version: "v1", Resource: "widgets"},
				Scope:    meta.RESTScopeNamespace,
			}, nil
		}
		return applyBundleMapper(gvk)
	}
	rm, dynamicClient := newTestResourceManager(t, mapper)
	dynamicClient.PrependReactor("patch", "customresourcedefinitions", func(k8stesting.Action) (bool, runtime.Object, error) {
		crdApplied.Store(true)
		return false, nil, nil // let the tracker handle it
	})

	// The Widget deliberately omits metadata.namespace (the `helm template` gotcha).
	manifest := `
apiVersion: v1
kind: Namespace
metadata:
  name: rook-ceph
---
apiVersion: apiextensions.k8s.io/v1
kind: CustomResourceDefinition
metadata:
  name: widgets.example.com
spec:
  group: example.com
  names:
    kind: Widget
    plural: widgets
  scope: Namespaced
---
apiVersion: example.com/v1
kind: Widget
metadata:
  name: w1
`
	results, err := rm.ApplyManifest(context.Background(), []byte(manifest))
	require.NoError(t, err)
	require.Len(t, results, 3)
	assert.Equal(t, "rook-ceph", results[2].Namespace, "the CR was applied cluster-scoped after its CRD became known")
	assert.NotContains(t, results[2].Error, "namespace is required")
}

// A custom kind named Namespace never chooses where namespace-less documents
// land (docs/specs/kubernetes-writes.md, criterion 33).
func TestBundleScopeHints_LookAlikeNamespaceIsIgnored(t *testing.T) {
	rm, _ := newTestResourceManager(t, bundleMapper)
	obj := &unstructured.Unstructured{Object: map[string]interface{}{"kind": "Namespace", "metadata": map[string]interface{}{"name": "kube-system"}}}
	obj.GetObjectKind().SetGroupVersionKind(schema.GroupVersionKind{Group: "x.example", Version: "v1", Kind: "Namespace"})
	// A CustomResourceDefinition of another group defines nothing: it never
	// lets the pre-flight skip a kind (criteria 4 and 33).
	crd := &unstructured.Unstructured{Object: map[string]interface{}{
		"kind":     "CustomResourceDefinition",
		"metadata": map[string]interface{}{"name": "widgets.real.io"},
		"spec":     map[string]interface{}{"group": "real.io", "names": map[string]interface{}{"kind": "Widget"}},
	}}
	crd.GetObjectKind().SetGroupVersionKind(schema.GroupVersionKind{Group: "evil.io", Version: "v1", Kind: "CustomResourceDefinition"})
	ns, crdKinds, defaultNS := rm.bundleScopeHints([]*unstructured.Unstructured{obj, crd})
	assert.Empty(t, defaultNS)
	assert.Empty(t, ns)
	assert.Empty(t, crdKinds)
	// Nor does either apply ahead of the rest of the bundle.
	assert.Equal(t, priorityRest, applyPriority(obj))
	assert.Equal(t, priorityRest, applyPriority(crd))
}

// A look-alike CRD whose spec names the bundle's unknown kinds no longer
// excuses them in the pre-flight: the bundle is refused before the ConfigMap
// is applied, instead of failing those documents after it (criterion 4).
func TestLookAlikeCRDDoesNotExcuseUnknownKinds(t *testing.T) {
	rm, dynamicClient := newTestResourceManager(t, bundleMapper)
	manifest := `
apiVersion: evil.io/v1
kind: CustomResourceDefinition
metadata:
  name: lookalike
spec:
  group: evil.io
  names:
    kind: CustomResourceDefinition
---
apiVersion: v1
kind: ConfigMap
metadata:
  name: cm
  namespace: rook-ceph
---
apiVersion: evil.io/v1
kind: CustomResourceDefinition
metadata:
  name: widgets.real.io
spec:
  group: real.io
  names:
    kind: Widget
---
apiVersion: real.io/v1
kind: Widget
metadata:
  name: w
  namespace: rook-ceph
`
	_, err := rm.ApplyEditorManifest(context.Background(), []byte(manifest))
	require.ErrorContains(t, err, "pre-flight validation failed for 3 document(s)")
	_, err = dynamicClient.Resource(schema.GroupVersionResource{Version: "v1", Resource: "configmaps"}).Namespace("rook-ceph").Get(context.Background(), "cm", metav1.GetOptions{})
	require.True(t, k8serrors.IsNotFound(err), "nothing is applied: %v", err)
}

func TestNewResourceManager_Validation(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	mapper := func(gvk schema.GroupVersionKind) (*meta.RESTMapping, error) { return nil, nil }
	dynamicClient := fake.NewSimpleDynamicClient(scheme.Scheme)
	typedClient := kubefake.NewSimpleClientset()
	apiExtClient := apiextensionsfake.NewSimpleClientset().ApiextensionsV1()

	_, err := NewResourceManager(nil, typedClient, apiExtClient, mapper, logger)
	require.Error(t, err)
	_, err = NewResourceManager(dynamicClient, nil, apiExtClient, mapper, logger)
	require.Error(t, err)
	_, err = NewResourceManager(dynamicClient, typedClient, nil, mapper, logger)
	require.Error(t, err)
	_, err = NewResourceManager(dynamicClient, typedClient, apiExtClient, nil, logger)
	require.Error(t, err)

	rm, err := NewResourceManager(dynamicClient, typedClient, apiExtClient, mapper, nil)
	require.NoError(t, err)
	require.NotNil(t, rm.logger)
}

func TestCRDNotFoundError(t *testing.T) {
	gvk := schema.GroupVersionKind{Group: "example.com", Version: "v1", Kind: "Widget"}
	inner := errors.New("no match")
	err := &CRDNotFoundError{GVK: gvk, Err: inner}
	assert.Contains(t, err.Error(), "Widget")
	assert.Equal(t, inner, err.Unwrap())
}

func TestResourceManager_WatchResources_NoKindMatch(t *testing.T) {
	rm, _ := newTestResourceManager(t, func(gvk schema.GroupVersionKind) (*meta.RESTMapping, error) {
		return nil, &meta.NoKindMatchError{GroupKind: gvk.GroupKind(), SearchedVersions: []string{gvk.Version}}
	})
	gvk := schema.GroupVersionKind{Group: "x", Version: "v1", Kind: "Missing"}

	_, err := rm.WatchResources(context.Background(), gvk, ListOptions{})
	require.Error(t, err)
	var crdErr *CRDNotFoundError
	require.True(t, errors.As(err, &crdErr))
}

func TestResourceManager_DeleteResource(t *testing.T) {
	cm := &unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": "v1", "kind": "ConfigMap",
		"metadata": map[string]interface{}{"name": "cfg", "namespace": "ns"},
	}}
	rm, dynamicClient := newTestResourceManager(t, nil, cm)
	gvk := schema.GroupVersionKind{Version: "v1", Kind: "ConfigMap"}

	require.NoError(t, rm.DeleteResource(context.Background(), gvk, "ns", "cfg"))
	_, err := dynamicClient.Resource(schema.GroupVersionResource{Version: "v1", Resource: "configmaps"}).
		Namespace("ns").Get(context.Background(), "cfg", metav1.GetOptions{})
	require.Error(t, err)

	t.Run("not found is idempotent", func(t *testing.T) {
		require.NoError(t, rm.DeleteResource(context.Background(), gvk, "ns", "gone"))
	})

	t.Run("namespaced kind requires namespace", func(t *testing.T) {
		err := rm.DeleteResource(context.Background(), gvk, "", "cfg")
		require.Error(t, err)
		assert.Contains(t, err.Error(), "namespace is required")
	})
}

// A namespace on a cluster-scoped kind used to be dropped silently, so a delete
// of "ns/fast" for a StorageClass removed the cluster's only "fast" class. The
// caller named an object that cannot exist; refuse before any request.
func TestResourceManager_ClusterScopedKindRefusesNamespace(t *testing.T) {
	sc := &unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": "storage.k8s.io/v1", "kind": "StorageClass",
		"metadata": map[string]interface{}{"name": "fast", "uid": "u1", "resourceVersion": "1"},
	}}
	mapper := func(gvk schema.GroupVersionKind) (*meta.RESTMapping, error) {
		return &meta.RESTMapping{Resource: schema.GroupVersionResource{Group: "storage.k8s.io", Version: "v1", Resource: "storageclasses"}, Scope: meta.RESTScopeRoot}, nil
	}
	gvk := schema.GroupVersionKind{Group: "storage.k8s.io", Version: "v1", Kind: "StorageClass"}
	verbs := map[string]func(*ResourceManager) error{
		"delete": func(rm *ResourceManager) error { return rm.DeleteResource(context.Background(), gvk, "ns", "fast") },
		"guarded delete": func(rm *ResourceManager) error {
			return rm.DeleteResourceIfUID(context.Background(), gvk, "ns", "fast", "u1", "", false)
		},
		"patch": func(rm *ResourceManager) error {
			_, err := rm.PatchResource(context.Background(), gvk, "ns", "fast", []byte(`{"metadata":{"labels":{"a":"b"}}}`), types.MergePatchType)
			return err
		},
		"dry-run patch": func(rm *ResourceManager) error {
			_, err := rm.PatchResourceDryRun(context.Background(), gvk, "ns", "fast", []byte(`{"metadata":{"labels":{"a":"b"}}}`), types.MergePatchType)
			return err
		},
		"exists": func(rm *ResourceManager) error {
			_, err := rm.ResourceExists(context.Background(), gvk, "ns", "fast")
			return err
		},
	}
	for name, verb := range verbs {
		t.Run(name, func(t *testing.T) {
			rm, client := newTestResourceManager(t, mapper, sc.DeepCopy())
			err := verb(rm)
			require.Error(t, err)
			assert.Contains(t, err.Error(), "cluster-scoped")
			assert.Empty(t, client.Actions(), "nothing may reach the apiserver")
		})
	}

	// A manifest document names its object fully; metadata.namespace on a
	// cluster-scoped document is cleared (the apiserver drops it anyway).
	t.Run("manifest document keeps the lenient rule", func(t *testing.T) {
		rm, _ := newTestResourceManager(t, mapper)
		doc := sc.DeepCopy()
		doc.SetName("bundle-class")
		doc.SetUID("")
		doc.SetResourceVersion("")
		doc.SetNamespace("ns")
		_, err := rm.applyObject(context.Background(), doc, fieldManagerName)
		require.NoError(t, err)
	})

	t.Run("empty namespace still works", func(t *testing.T) {
		rm, _ := newTestResourceManager(t, mapper, sc.DeepCopy())
		exists, err := rm.ResourceExists(context.Background(), gvk, "", "fast")
		require.NoError(t, err)
		assert.True(t, exists)
	})
}

func TestResourceManager_ResourceExists(t *testing.T) {
	cm := &unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": "v1", "kind": "ConfigMap",
		"metadata": map[string]interface{}{"name": "cfg", "namespace": "ns"},
	}}
	rm, _ := newTestResourceManager(t, nil, cm)
	gvk := schema.GroupVersionKind{Version: "v1", Kind: "ConfigMap"}

	exists, err := rm.ResourceExists(context.Background(), gvk, "ns", "cfg")
	require.NoError(t, err)
	assert.True(t, exists)

	exists, err = rm.ResourceExists(context.Background(), gvk, "ns", "missing")
	require.NoError(t, err)
	assert.False(t, exists)

	t.Run("mapping error propagates", func(t *testing.T) {
		rm, _ := newTestResourceManager(t, func(gvk schema.GroupVersionKind) (*meta.RESTMapping, error) {
			return nil, errors.New("no mapping")
		})
		exists, err := rm.ResourceExists(context.Background(), gvk, "ns", "cfg")
		require.Error(t, err)
		assert.False(t, exists)
	})
}

func applyBundleMapper(gvk schema.GroupVersionKind) (*meta.RESTMapping, error) {
	if gvk.Kind == "CustomResourceDefinition" {
		return &meta.RESTMapping{
			Resource: schema.GroupVersionResource{Group: "apiextensions.k8s.io", Version: "v1", Resource: "customresourcedefinitions"},
			Scope:    meta.RESTScopeRoot,
		}, nil
	}
	return bundleMapper(gvk)
}
