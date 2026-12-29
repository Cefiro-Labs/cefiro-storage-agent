package nodefs

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	pb "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
)

func TestCollectOnce_HungKubeletsDoNotBlackoutHealthyNodes(t *testing.T) {
	const total = 48
	objects := make([]runtime.Object, total)
	for i := range objects {
		objects[i] = &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("node-%02d", i)}}
	}
	payload := []byte(`{"node":{"fs":{"availableBytes":400,"capacityBytes":1000}}}`)
	client := fake.NewSimpleClientset(objects...)

	var inFlight, maxInFlight atomic.Int32
	var mu sync.Mutex
	var emittedNodes []string

	c := NewCollector(slog.New(slog.NewTextHandler(io.Discard, nil)), client, funcKubeletGetter(func(ctx context.Context, node *corev1.Node, _ string) ([]byte, error) {
		cur := inFlight.Add(1)
		for {
			prev := maxInFlight.Load()
			if cur <= prev || maxInFlight.CompareAndSwap(prev, cur) {
				break
			}
		}
		defer inFlight.Add(-1)

		if node.Name == "node-00" || node.Name == "node-01" || node.Name == "node-02" {
			select {
			case <-time.After(120 * time.Millisecond):
				return nil, context.DeadlineExceeded
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		select {
		case <-time.After(5 * time.Millisecond):
			return payload, nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}), func(res *pb.CommandResult) error {
		mu.Lock()
		defer mu.Unlock()
		for _, ts := range res.GetScrapedMetrics().GetTimeseries() {
			var metric, name string
			for _, l := range ts.GetLabels() {
				if l.GetName() == "__name__" {
					metric = l.GetValue()
				}
				if l.GetName() == "cefiro_name" {
					name = l.GetValue()
				}
			}
			if metric == availMetric {
				emittedNodes = append(emittedNodes, name)
			}
		}
		return nil
	})

	c.collectOnce(context.Background())

	require.Len(t, emittedNodes, total-3, "all 45 healthy nodes must be collected despite 3 hung kubelets")
	for i := 3; i < total; i++ {
		require.Equal(t, fmt.Sprintf("node-%02d", i), emittedNodes[i-3], "emitted series must preserve deterministic ring order")
	}
	require.GreaterOrEqual(t, int(maxInFlight.Load()), 4)
	require.LessOrEqual(t, int(maxInFlight.Load()), collectWorkers)
}

func TestCollectOnce_WorkerPanicIsRecovered(t *testing.T) {
	objects := []runtime.Object{
		&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-00"}},
		&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-01"}},
		&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-02"}},
		&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-03"}},
	}
	payload := []byte(`{"node":{"fs":{"availableBytes":400,"capacityBytes":1000}}}`)
	client := fake.NewSimpleClientset(objects...)

	var logs bytes.Buffer
	var mu sync.Mutex
	var emitted []string
	c := NewCollector(slog.New(slog.NewTextHandler(&logs, nil)), client, funcKubeletGetter(func(_ context.Context, node *corev1.Node, _ string) ([]byte, error) {
		if node.Name == "node-00" {
			panic("simulated kubelet panic")
		}
		return payload, nil
	}), func(res *pb.CommandResult) error {
		mu.Lock()
		defer mu.Unlock()
		for _, ts := range res.GetScrapedMetrics().GetTimeseries() {
			var metric, name string
			for _, l := range ts.GetLabels() {
				if l.GetName() == "__name__" {
					metric = l.GetValue()
				}
				if l.GetName() == "cefiro_name" {
					name = l.GetValue()
				}
			}
			if metric == availMetric {
				emitted = append(emitted, name)
			}
		}
		return nil
	})

	c.collectOnce(context.Background())

	require.Equal(t, []string{"node-01", "node-02", "node-03"}, emitted)
	require.Contains(t, logs.String(), "Panic recovered")
}
