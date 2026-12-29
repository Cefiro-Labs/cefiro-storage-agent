package logtail

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"
	pb "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/stretchr/testify/require"
	"k8s.io/client-go/kubernetes/fake"
)

func TestCollectLogSources_HungPodDoesNotBlackoutHealthyContainers(t *testing.T) {
	const total = 48
	sources := make([]logSource, total)
	for i := range sources {
		pod := fmt.Sprintf("rook-ceph-osd-%02d", i)
		sources[i] = logSource{
			key:       "rook-ceph/" + pod + "/osd",
			namespace: "rook-ceph",
			pod:       pod,
			container: "osd",
			since:     time.Now().Add(-time.Minute),
		}
	}
	s := NewService(slog.New(slog.NewTextHandler(io.Discard, nil)),
		config.LogsConfig{PollInterval: 600 * time.Millisecond, MaxBatchBytes: 1536 * 1024, StartupLookback: time.Minute},
		fake.NewSimpleClientset(), func() []string { return []string{"rook-ceph"} }, &fakeAgentCommandClient{})
	t.Cleanup(s.pods.stop)

	var inFlight, maxInFlight atomic.Int32
	s.readLogs = func(ctx context.Context, ns, pod, container string, wm watermark, _ int) ([]*pb.LogEntry, watermark, int, time.Time, error) {
		cur := inFlight.Add(1)
		for {
			prev := maxInFlight.Load()
			if cur <= prev || maxInFlight.CompareAndSwap(prev, cur) {
				break
			}
		}
		defer inFlight.Add(-1)

		if pod == "rook-ceph-osd-00" {
			<-ctx.Done()
			return nil, wm, 0, time.Time{}, ctx.Err()
		}
		select {
		case <-time.After(10 * time.Millisecond):
		case <-ctx.Done():
			return nil, wm, 0, time.Time{}, ctx.Err()
		}
		now := time.Now()
		return []*pb.LogEntry{{Namespace: ns, Pod: pod, Container: container, TimestampNanos: now.UnixNano(), Line: "ok"}},
			watermark{ts: now, lineAtTS: 1}, 64, time.Time{}, nil
	}

	ctx, cancel := context.WithTimeout(context.Background(), s.budgets.collection)
	defer cancel()
	entries, pending, _ := s.collectLogSources(ctx, sources, s.cfg.MaxBatchBytes)
	require.Len(t, entries, total-1, "all 47 healthy containers must be collected despite 1 hung pod")
	require.Len(t, pending, total-1)
	require.GreaterOrEqual(t, int(maxInFlight.Load()), 4, "reads must run concurrently")
	require.LessOrEqual(t, int(maxInFlight.Load()), logPollWorkers, "concurrency must stay bounded")
}

func TestCollectLogSources_SingleContainerNotCappedAtPerContainerTimeout(t *testing.T) {
	s := NewService(slog.New(slog.NewTextHandler(io.Discard, nil)),
		config.LogsConfig{PollInterval: 20 * time.Second, MaxBatchBytes: 1536 * 1024, StartupLookback: time.Minute},
		fake.NewSimpleClientset(), func() []string { return []string{"rook-ceph"} }, &fakeAgentCommandClient{})
	t.Cleanup(s.pods.stop)

	require.Greater(t, s.budgets.collection, s.perContainerTimeout())
	wantDeadline := time.Now().Add(s.budgets.collection)
	var gotDeadline time.Time
	s.readLogs = func(ctx context.Context, ns, pod, container string, wm watermark, _ int) ([]*pb.LogEntry, watermark, int, time.Time, error) {
		var ok bool
		gotDeadline, ok = ctx.Deadline()
		require.True(t, ok)
		return nil, wm, 0, time.Time{}, nil
	}

	ctx, cancel := context.WithDeadline(context.Background(), wantDeadline)
	defer cancel()
	src := logSource{key: "rook-ceph/mon-a/mon", namespace: "rook-ceph", pod: "mon-a", container: "mon", since: time.Now().Add(-time.Minute)}
	s.collectLogSources(ctx, []logSource{src}, s.cfg.MaxBatchBytes)
	require.Equal(t, wantDeadline, gotDeadline, "single due container must keep full collection deadline instead of 5s cap")
}

func TestCollectLogSources_BudgetCutCountsEarlierNonTimeoutFailure(t *testing.T) {
	var logs bytes.Buffer
	s := NewService(slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug})),
		config.LogsConfig{PollInterval: 600 * time.Millisecond, MaxBatchBytes: 1536 * 1024, StartupLookback: time.Minute},
		fake.NewSimpleClientset(), func() []string { return []string{"rook-ceph"} }, &fakeAgentCommandClient{})
	t.Cleanup(s.pods.stop)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	firstDone := make(chan struct{})
	s.readLogs = func(readCtx context.Context, ns, pod, container string, wm watermark, _ int) ([]*pb.LogEntry, watermark, int, time.Time, error) {
		if pod == "pod-0" {
			defer close(firstDone)
			return nil, wm, 0, time.Time{}, errors.New("pod initializing")
		}
		<-firstDone
		// Give pod-0 a brief moment to record finishedReads before cancelling the tick budget.
		time.Sleep(10 * time.Millisecond)
		cancel()
		<-readCtx.Done()
		return nil, wm, 0, time.Time{}, readCtx.Err()
	}

	sources := []logSource{
		{key: "rook-ceph/pod-0/osd", namespace: "rook-ceph", pod: "pod-0", container: "osd", since: time.Now().Add(-time.Minute)},
		{key: "rook-ceph/pod-1/osd", namespace: "rook-ceph", pod: "pod-1", container: "osd", since: time.Now().Add(-time.Minute)},
	}
	s.collectLogSources(ctx, sources, s.cfg.MaxBatchBytes)
	out := logs.String()
	require.Contains(t, out, "level=DEBUG", "budget cut after an earlier failed read should log at Debug")
	require.Contains(t, out, "reason=collection_budget")
}

func TestCollectLogSources_WorkerPanicIsRecovered(t *testing.T) {
	var logs bytes.Buffer
	s := NewService(slog.New(slog.NewTextHandler(&logs, nil)),
		config.LogsConfig{PollInterval: 600 * time.Millisecond, MaxBatchBytes: 1536 * 1024, StartupLookback: time.Minute},
		fake.NewSimpleClientset(), func() []string { return []string{"rook-ceph"} }, &fakeAgentCommandClient{})
	t.Cleanup(s.pods.stop)

	s.readLogs = func(_ context.Context, ns, pod, container string, wm watermark, _ int) ([]*pb.LogEntry, watermark, int, time.Time, error) {
		if pod == "pod-0" {
			panic("simulated reader panic")
		}
		now := time.Now()
		return []*pb.LogEntry{{Namespace: ns, Pod: pod, Container: container, TimestampNanos: now.UnixNano(), Line: "ok"}},
			watermark{ts: now, lineAtTS: 1}, 64, time.Time{}, nil
	}

	sources := []logSource{
		{key: "rook-ceph/pod-0/osd", namespace: "rook-ceph", pod: "pod-0", container: "osd", since: time.Now().Add(-time.Minute)},
		{key: "rook-ceph/pod-1/osd", namespace: "rook-ceph", pod: "pod-1", container: "osd", since: time.Now().Add(-time.Minute)},
		{key: "rook-ceph/pod-2/osd", namespace: "rook-ceph", pod: "pod-2", container: "osd", since: time.Now().Add(-time.Minute)},
	}
	entries, _, _ := s.collectLogSources(context.Background(), sources, s.cfg.MaxBatchBytes)
	require.Len(t, entries, 2, "healthy workers must finish remaining containers after one worker panics")
	require.Contains(t, logs.String(), "Panic recovered")
}
