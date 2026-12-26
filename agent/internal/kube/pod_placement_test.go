package kube

import (
	"io"
	"log/slog"
	"net/http"
	"testing"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/k8s/k8stest"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apiextensionsfake "k8s.io/apiextensions-apiserver/pkg/client/clientset/clientset/fake"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/runtime/serializer/protobuf"
	"k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/kubernetes/scheme"
)

func placementManager(t *testing.T, handler http.HandlerFunc) *ResourceManager {
	t.Helper()
	rm, err := NewResourceManager(
		fake.NewSimpleDynamicClient(scheme.Scheme), k8stest.NewClientset(t, handler),
		apiextensionsfake.NewSimpleClientset().ApiextensionsV1(),
		func(schema.GroupVersionKind) (*meta.RESTMapping, error) {
			return &meta.RESTMapping{Resource: schema.GroupVersionResource{Version: "v1", Resource: "pods"}, Scope: meta.RESTScopeNamespace}, nil
		},
		slog.New(slog.NewTextHandler(io.Discard, nil)))
	require.NoError(t, err)
	return rm
}

// Spec: capacity-census criterion 11. A PlacementOnly listing asks for
// protobuf, passes the paging through and keeps of each pod only what places it.
func TestPlacementListingKeepsOnlyWhatPlacesAPod(t *testing.T) {
	deleting := metav1.NewTime(time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC))
	pods := &corev1.PodList{
		ListMeta: metav1.ListMeta{ResourceVersion: "77", Continue: "next"},
		Items: []corev1.Pod{
			{
				ObjectMeta: metav1.ObjectMeta{Name: "osd-0", Namespace: "rook-ceph", UID: "u", Labels: map[string]string{"ceph-osd-id": "0"}, Annotations: map[string]string{"a": "b"}},
				Spec:       corev1.PodSpec{NodeName: "node-a", Containers: []corev1.Container{{Name: "osd", Image: "ceph"}}},
				Status:     corev1.PodStatus{Phase: corev1.PodRunning, HostIP: "10.0.0.1"},
			},
			{ObjectMeta: metav1.ObjectMeta{Name: "osd-1", Namespace: "rook-ceph", DeletionTimestamp: &deleting}},
		},
	}
	rm := placementManager(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Contains(t, r.Header.Get("Accept"), runtime.ContentTypeProtobuf)
		assert.Equal(t, "/api/v1/namespaces/rook-ceph/pods", r.URL.Path)
		assert.Equal(t, "app=rook-ceph-osd", r.URL.Query().Get("labelSelector"))
		assert.Equal(t, "500", r.URL.Query().Get("limit"))
		assert.Equal(t, "here", r.URL.Query().Get("continue"))
		w.Header().Set("Content-Type", runtime.ContentTypeProtobuf)
		encoder := scheme.Codecs.EncoderForVersion(protobuf.NewSerializer(scheme.Scheme, scheme.Scheme), corev1.SchemeGroupVersion)
		assert.NoError(t, encoder.Encode(pods, w))
	})

	list, err := rm.ListResources(t.Context(), corePodGVK, ListOptions{Namespace: "rook-ceph", LabelSelector: "app=rook-ceph-osd", Limit: 500, Continue: "here", SinglePage: true, PlacementOnly: true})
	require.NoError(t, err)
	assert.Equal(t, "77", list.GetResourceVersion())
	assert.Equal(t, "next", list.GetContinue())
	require.Len(t, list.Items, 2)
	assert.Equal(t, map[string]interface{}{
		"apiVersion": "v1", "kind": "Pod",
		"metadata": map[string]interface{}{"name": "osd-0", "namespace": "rook-ceph", "labels": map[string]interface{}{"ceph-osd-id": "0"}},
		"spec":     map[string]interface{}{"nodeName": "node-a"},
		"status":   map[string]interface{}{"phase": "Running"},
	}, list.Items[0].Object)
	assert.True(t, deleting.Equal(list.Items[1].GetDeletionTimestamp()))
	_, scheduled, _ := unstructured.NestedString(list.Items[1].Object, "spec", "nodeName")
	assert.False(t, scheduled)
}

func TestPlacementListingKeepsTheTypedError(t *testing.T) {
	rm := placementManager(t, func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusForbidden)
	})
	_, err := rm.ListResources(t.Context(), corePodGVK, ListOptions{Namespace: "rook-ceph", SinglePage: true, PlacementOnly: true})
	require.Error(t, err)
	assert.True(t, apierrors.IsForbidden(err), "%v", err)
}

func TestPlacementListingPagesAndRejectsMetadataOnlyConflict(t *testing.T) {
	calls := 0
	rm := placementManager(t, func(w http.ResponseWriter, r *http.Request) {
		calls++
		w.Header().Set("Content-Type", runtime.ContentTypeProtobuf)
		encoder := scheme.Codecs.EncoderForVersion(protobuf.NewSerializer(scheme.Scheme, scheme.Scheme), corev1.SchemeGroupVersion)
		if calls == 1 {
			assert.Empty(t, r.URL.Query().Get("continue"))
			assert.NoError(t, encoder.Encode(&corev1.PodList{
				ListMeta: metav1.ListMeta{ResourceVersion: "88", Continue: "page-2"},
				Items:    []corev1.Pod{{ObjectMeta: metav1.ObjectMeta{Name: "osd-0", Namespace: "rook-ceph"}, Spec: corev1.PodSpec{NodeName: "node-a"}}},
			}, w))
			return
		}
		assert.Equal(t, "page-2", r.URL.Query().Get("continue"))
		assert.Empty(t, r.URL.Query().Get("resourceVersion"))
		assert.NoError(t, encoder.Encode(&corev1.PodList{
			ListMeta: metav1.ListMeta{ResourceVersion: "88"},
			Items:    []corev1.Pod{{ObjectMeta: metav1.ObjectMeta{Name: "osd-1", Namespace: "rook-ceph"}, Spec: corev1.PodSpec{NodeName: "node-b"}}},
		}, w))
	})
	_, err := rm.ListResources(t.Context(), corePodGVK, ListOptions{Namespace: "rook-ceph", PlacementOnly: true, MetadataOnly: true})
	require.Error(t, err)
	assert.Zero(t, calls)

	list, err := rm.ListResources(t.Context(), corePodGVK, ListOptions{Namespace: "rook-ceph", Limit: 1, PlacementOnly: true})
	require.NoError(t, err)
	assert.Equal(t, 2, calls)
	require.Len(t, list.Items, 2)
	assert.Equal(t, "osd-0", list.Items[0].GetName())
	assert.Equal(t, "osd-1", list.Items[1].GetName())
}
