package capacity

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kube"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apiextensionsfake "k8s.io/apiextensions-apiserver/pkg/client/clientset/clientset/fake"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic/fake"
	kubefake "k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/kubernetes/scheme"
)

// Spec: capacity-census criteria 6 and 11. The census built from the projected
// pod listing is the one built from the whole pods, for every placement rule:
// live, pending, unscheduled, deleting, finished and failed pods, two nodes,
// bad OSD id labels and the osd metadata fallback.
func TestProjectedPodsPlaceEveryOSDLikeWholePods(t *testing.T) {
	gone := metav1.NewTime(time.Now())
	type pod struct {
		name, id, node string
		phase          corev1.PodPhase
		deletion       *metav1.Time
	}
	table := []pod{
		{name: "running", id: "0", node: "a", phase: corev1.PodRunning},
		{name: "pending", id: "1", node: "a", phase: corev1.PodPending},
		{name: "no-phase", id: "2", node: "b"},
		{name: "unscheduled", id: "3", phase: corev1.PodPending},
		{name: "deleting", id: "4", node: "a", phase: corev1.PodRunning, deletion: &gone},
		{name: "succeeded", id: "5", node: "a", phase: corev1.PodSucceeded},
		{name: "failed", id: "6", node: "a", phase: corev1.PodFailed},
		{name: "twice-a", id: "7", node: "a", phase: corev1.PodRunning},
		{name: "twice-b", id: "7", node: "b", phase: corev1.PodRunning},
		{name: "bad-label", id: "x", node: "a", phase: corev1.PodRunning},
		{name: "unknown", id: "8", node: "b", phase: corev1.PodUnknown},
	}
	var objects []runtime.Object
	var whole []unstructured.Unstructured
	for _, p := range table {
		typed := &corev1.Pod{
			TypeMeta:   metav1.TypeMeta{APIVersion: "v1", Kind: "Pod"},
			ObjectMeta: metav1.ObjectMeta{Name: p.name, Namespace: "rook-ceph", DeletionTimestamp: p.deletion, Labels: map[string]string{"app": "rook-ceph-osd", "ceph-osd-id": p.id}},
			Spec:       corev1.PodSpec{NodeName: p.node},
			Status:     corev1.PodStatus{Phase: p.phase},
		}
		objects = append(objects, typed)
		u, err := runtime.DefaultUnstructuredConverter.ToUnstructured(typed)
		require.NoError(t, err)
		whole = append(whole, unstructured.Unstructured{Object: u})
	}
	rm, err := kube.NewResourceManager(
		fake.NewSimpleDynamicClient(scheme.Scheme), kubefake.NewSimpleClientset(objects...),
		apiextensionsfake.NewSimpleClientset().ApiextensionsV1(),
		func(schema.GroupVersionKind) (*meta.RESTMapping, error) {
			return &meta.RESTMapping{Resource: schema.GroupVersionResource{Version: "v1", Resource: "pods"}, Scope: meta.RESTScopeNamespace}, nil
		},
		slog.New(slog.NewTextHandler(io.Discard, nil)))
	require.NoError(t, err)

	census := func(projected bool) []byte {
		reader := capacityLister(func(ctx context.Context, gvk schema.GroupVersionKind, o kube.ListOptions) (*unstructured.UnstructuredList, error) {
			list := &unstructured.UnstructuredList{}
			switch gvk.Kind {
			case "Namespace":
				list.Items = []unstructured.Unstructured{capacityObject("kube-system", "installation")}
			case "CephCluster":
				cluster := capacityObject("ceph", "cluster")
				cluster.SetNamespace("rook-ceph")
				list.Items = []unstructured.Unstructured{cluster}
			case "Pod":
				require.True(t, o.PlacementOnly, "the census asks for the projection")
				if projected {
					return rm.ListResources(ctx, gvk, o)
				}
				list.Items = whole
			}
			return list, nil
		})
		dump := json.RawMessage(`{"fsid":"fsid","osds":[{"osd":0},{"osd":1},{"osd":2},{"osd":3},{"osd":4},{"osd":5},{"osd":6},{"osd":7},{"osd":8},{"osd":9}]}`)
		metadata := json.RawMessage(`[{"id":3,"hostname":"b"},{"id":4,"hostname":"b"},{"id":7,"hostname":"a"},{"id":9,"hostname":"a"}]`)
		c, err := Storage(t.Context(), reader, "rook-ceph", dump, metadata, time.Unix(0, 0), map[string]string{"a": "uid-a", "b": "uid-b"})
		require.NoError(t, err)
		b, err := json.Marshal(c)
		require.NoError(t, err)
		return b
	}
	require.JSONEq(t, string(census(false)), string(census(true)))
	require.Contains(t, string(census(true)), `"uid-b"`)
}
