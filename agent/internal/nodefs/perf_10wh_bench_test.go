package nodefs

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"

	pb "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
)

type funcKubeletGetter func(ctx context.Context, node *corev1.Node, path string) ([]byte, error)

func (f funcKubeletGetter) Get(ctx context.Context, node *corev1.Node, path string) ([]byte, error) {
	return f(ctx, node, path)
}

func Benchmark10WH_CollectOnce200Nodes20msRTT(b *testing.B) {
	objects := make([]runtime.Object, 200)
	for i := range objects {
		objects[i] = &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("node-%03d", i)}}
	}
	payload := []byte(`{"node":{"fs":{"availableBytes":50000000000,"capacityBytes":100000000000}}}`)
	client := fake.NewSimpleClientset(objects...)
	b.ResetTimer()
	for range b.N {
		var seriesCount atomic.Int64
		c := NewCollector(slog.New(slog.NewTextHandler(io.Discard, nil)), client, funcKubeletGetter(func(ctx context.Context, _ *corev1.Node, _ string) ([]byte, error) {
			select {
			case <-time.After(20 * time.Millisecond):
				return payload, nil
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}), func(res *pb.CommandResult) error {
			if m := res.GetScrapedMetrics(); m != nil {
				seriesCount.Add(int64(len(m.Timeseries)))
			}
			return nil
		})
		c.collectOnce(context.Background())
		b.ReportMetric(float64(seriesCount.Load()/2), "nodes_collected")
	}
}

func Benchmark10WH_CollectOnce200Nodes3HungKubelets(b *testing.B) {
	objects := make([]runtime.Object, 200)
	for i := range objects {
		objects[i] = &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("node-%03d", i)}}
	}
	payload := []byte(`{"node":{"fs":{"availableBytes":50000000000,"capacityBytes":100000000000}}}`)
	client := fake.NewSimpleClientset(objects...)
	b.ResetTimer()
	for range b.N {
		var seriesCount atomic.Int64
		// Scale 45s budget / 15s hung kubelet by 10x -> 3.0s budget / 1.5s hung kubelet so benchmark finishes quickly.
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		c := NewCollector(slog.New(slog.NewTextHandler(io.Discard, nil)), client, funcKubeletGetter(func(ctx context.Context, node *corev1.Node, _ string) ([]byte, error) {
			if node.Name == "node-000" || node.Name == "node-001" || node.Name == "node-002" {
				select {
				case <-time.After(1500 * time.Millisecond):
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
			if m := res.GetScrapedMetrics(); m != nil {
				seriesCount.Add(int64(len(m.Timeseries)))
			}
			return nil
		})
		c.collectOnce(ctx)
		cancel()
		b.ReportMetric(float64(seriesCount.Load()/2), "healthy_nodes_collected")
	}
}
