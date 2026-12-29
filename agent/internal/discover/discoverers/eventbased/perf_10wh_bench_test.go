package eventbased

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kube"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

type delayedEventRM struct {
	*fakeObserver
	delay time.Duration
}

func (r *delayedEventRM) ListResources(ctx context.Context, gvk schema.GroupVersionKind, opts kube.ListOptions) (*unstructured.UnstructuredList, error) {
	select {
	case <-time.After(r.delay):
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	return r.fakeObserver.ListResources(ctx, gvk, opts)
}

func Benchmark10WH_ScanEvents151Namespaces20msRTT(b *testing.B) {
	byNS := make(map[string][]string, 151)
	byNS["rook-ceph"] = []string{"Pod:mon-a", "Pod:osd-0"}
	storage := make(map[string]map[string]string, 150)
	for i := range 150 {
		ns := fmt.Sprintf("tenant-%03d", i)
		byNS[ns] = []string{"PersistentVolumeClaim:data"}
		storage[ns] = allow("PersistentVolumeClaim/data")
	}
	rm := &delayedEventRM{fakeObserver: scopedEventRM(byNS, false), delay: 20 * time.Millisecond}
	b.ResetTimer()
	for range b.N {
		b.StopTimer()
		d := NewEventBasedCephDiscoverer(rm, slog.New(slog.NewTextHandler(io.Discard, nil)),
			config.DiscoveryConfig{ChangeBufferSize: 64})
		d.setRookNamespaces(map[string]struct{}{"rook-ceph": {}})
		d.setStorageNamespaces(storage)
		b.StartTimer()
		d.scanEvents(context.Background())
		b.StopTimer()
		drain(d)
		b.StartTimer()
	}
}
