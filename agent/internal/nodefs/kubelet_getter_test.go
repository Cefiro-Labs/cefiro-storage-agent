package nodefs

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sync"
	"testing"

	pb "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
)

// getterFunc adapts a function to KubeletGetter.
type getterFunc func(ctx context.Context, node *corev1.Node, path string) ([]byte, error)

func (f getterFunc) Get(ctx context.Context, node *corev1.Node, path string) ([]byte, error) {
	return f(ctx, node, path)
}

// summaries is a KubeletGetter that answers each listed node's
// /stats/summary with fetch(node name), so tests drive the production path.
func summaries(t testing.TB, fetch func(ctx context.Context, node string) ([]byte, error)) KubeletGetter {
	return getterFunc(func(ctx context.Context, node *corev1.Node, path string) ([]byte, error) {
		if node == nil || path != "/stats/summary" {
			t.Errorf("kubelet read of %q for node %v, want /stats/summary of a listed node", path, node)
			return nil, errors.New("unexpected kubelet read")
		}
		return fetch(ctx, node.Name)
	})
}

type recordingGetter struct {
	mu    sync.Mutex
	nodes []*corev1.Node
	paths []string
}

func (g *recordingGetter) Get(_ context.Context, node *corev1.Node, path string) ([]byte, error) {
	g.mu.Lock()
	g.nodes = append(g.nodes, node)
	g.paths = append(g.paths, path)
	g.mu.Unlock()
	return []byte(`{"node":{"fs":{"availableBytes":5,"capacityBytes":10}}}`), nil
}

// With a KubeletGetter the collector hands it the listed node object (so the
// kubelet address comes from status.addresses without an extra Get) instead
// of issuing the nodes/proxy request itself.
func TestCollectorUsesKubeletGetterWithListedNode(t *testing.T) {
	node := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "n1"},
		Status:     corev1.NodeStatus{Addresses: []corev1.NodeAddress{{Type: corev1.NodeInternalIP, Address: "10.0.0.1"}}},
	}
	g := &recordingGetter{}
	var sent int
	c := NewCollector(slog.New(slog.NewTextHandler(io.Discard, nil)), fake.NewSimpleClientset(node), g,
		func(*pb.CommandResult) error { sent++; return nil })
	c.collectOnce(context.Background())
	if sent != 1 {
		t.Fatalf("sent = %d", sent)
	}
	if len(g.nodes) != 1 || g.paths[0] != "/stats/summary" {
		t.Fatalf("getter calls = %d paths=%v", len(g.nodes), g.paths)
	}
	if got := g.nodes[0].Status.Addresses; len(got) != 1 || got[0].Address != "10.0.0.1" {
		t.Fatalf("getter got node without its addresses: %+v", g.nodes[0])
	}
}

// Kubelet spec criterion 17 and Limits: node-fs series go out in messages of
// at most 500 series, split in order.
func TestNodeSeriesShipInMessagesOfMaxSeries(t *testing.T) {
	const specSeriesPerMessage = 500
	var nodes []runtime.Object
	for i := range 251 { // two series each: 502
		nodes = append(nodes, &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("n%03d", i)}})
	}
	var sizes []int
	c := NewCollector(nil, fake.NewSimpleClientset(nodes...), &recordingGetter{}, func(r *pb.CommandResult) error {
		sizes = append(sizes, len(r.GetScrapedMetrics().GetTimeseries()))
		return nil
	})
	c.collectOnce(context.Background())
	if len(sizes) != 2 || sizes[0] != specSeriesPerMessage || sizes[1] != 2 {
		t.Fatalf("messages of %v series, want [%d 2]", sizes, specSeriesPerMessage)
	}
}
