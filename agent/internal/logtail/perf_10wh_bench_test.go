package logtail

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"
	pb "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
)

func Benchmark10WH_RedactRoutineCephKeyLogs20k(b *testing.B) {
	lines := make([]string, 20000)
	for i := range lines {
		lines[i] = fmt.Sprintf("2026-10-03T10:00:%02dZ osd.%d pg_epoch: %d osd_op_tp omap_setkeys key=osd_pool_default_size_%d min_size=2", i%60, i%2000, 1200+i, i)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		for _, line := range lines {
			_ = RedactCredentials(line)
		}
	}
}

func Benchmark10WH_ReadSinceReaderPool300(b *testing.B) {
	raw := "2026-07-08T10:00:01Z osd.0 pg_epoch: 1203 key=osd_pool_default_size\n" +
		"2026-07-08T10:00:02Z osd.0 pg_epoch: 1204 active+clean\n"
	s := &Service{
		openLogs: func(context.Context, string, string, *corev1.PodLogOptions) (io.ReadCloser, error) {
			return io.NopCloser(strings.NewReader(raw)), nil
		},
	}
	wm := watermark{ts: time.Date(2026, 7, 8, 9, 0, 0, 0, time.UTC)}
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		for i := range 300 {
			_, _, _, _, err := s.readSince(context.Background(), "rook-ceph", fmt.Sprintf("rook-ceph-osd-%d", i), "osd", wm, 64*1024)
			if err != nil {
				b.Fatal(err)
			}
		}
	}
}

func Benchmark10WH_CollectLogSources300Containers50msRTT(b *testing.B) {
	sources := make([]logSource, 300)
	for i := range sources {
		pod := fmt.Sprintf("rook-ceph-osd-%03d", i)
		sources[i] = logSource{
			key:       "rook-ceph/" + pod + "/osd",
			namespace: "rook-ceph",
			pod:       pod,
			container: "osd",
			since:     time.Now().Add(-time.Minute),
		}
	}
	b.ResetTimer()
	for range b.N {
		b.StopTimer()
		s := NewService(slog.New(slog.NewTextHandler(io.Discard, nil)),
			config.LogsConfig{PollInterval: 30 * time.Second, MaxBatchBytes: 1536 * 1024, StartupLookback: time.Minute},
			fake.NewSimpleClientset(), func() []string { return []string{"rook-ceph"} }, &fakeAgentCommandClient{})
		s.readLogs = func(ctx context.Context, ns, pod, container string, wm watermark, _ int) ([]*pb.LogEntry, watermark, int, time.Time, error) {
			select {
			case <-time.After(50 * time.Millisecond):
			case <-ctx.Done():
				return nil, wm, 0, time.Time{}, ctx.Err()
			}
			now := time.Now()
			return []*pb.LogEntry{{Namespace: ns, Pod: pod, Container: container, TimestampNanos: now.UnixNano(), Line: "ok"}},
				watermark{ts: now, lineAtTS: 1}, 64, time.Time{}, nil
		}
		b.StartTimer()
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		entries, _, _ := s.collectLogSources(ctx, sources, s.cfg.MaxBatchBytes)
		cancel()
		b.ReportMetric(float64(len(entries)), "containers_collected")
		s.pods.stop()
	}
}

func Benchmark10WH_CollectLogSources300With1HungPod(b *testing.B) {
	sources := make([]logSource, 300)
	for i := range sources {
		pod := fmt.Sprintf("rook-ceph-osd-%03d", i)
		sources[i] = logSource{
			key:       "rook-ceph/" + pod + "/osd",
			namespace: "rook-ceph",
			pod:       pod,
			container: "osd",
			since:     time.Now().Add(-time.Minute),
		}
	}
	b.ResetTimer()
	for range b.N {
		b.StopTimer()
		s := NewService(slog.New(slog.NewTextHandler(io.Discard, nil)),
			config.LogsConfig{PollInterval: 4 * time.Second, MaxBatchBytes: 1536 * 1024, StartupLookback: time.Minute},
			fake.NewSimpleClientset(), func() []string { return []string{"rook-ceph"} }, &fakeAgentCommandClient{})
		var collected atomic.Int64
		s.readLogs = func(ctx context.Context, ns, pod, container string, wm watermark, _ int) ([]*pb.LogEntry, watermark, int, time.Time, error) {
			if pod == "rook-ceph-osd-000" {
				<-ctx.Done()
				return nil, wm, 0, time.Time{}, ctx.Err()
			}
			select {
			case <-time.After(5 * time.Millisecond):
			case <-ctx.Done():
				return nil, wm, 0, time.Time{}, ctx.Err()
			}
			collected.Add(1)
			now := time.Now()
			return []*pb.LogEntry{{Namespace: ns, Pod: pod, Container: container, TimestampNanos: now.UnixNano(), Line: "ok"}},
				watermark{ts: now, lineAtTS: 1}, 64, time.Time{}, nil
		}
		b.StartTimer()
		ctx, cancel := context.WithTimeout(context.Background(), s.budgets.collection)
		entries, _, _ := s.collectLogSources(ctx, sources, s.cfg.MaxBatchBytes)
		cancel()
		b.ReportMetric(float64(len(entries)), "healthy_collected")
		s.pods.stop()
	}
}

// Keep unused import check satisfied if needed.
var _ = metav1.Now
