package eventbased

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kube"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

type parallelEventRM struct {
	*fakeObserver
	failNS      map[string]bool
	inFlight    atomic.Int32
	maxInFlight atomic.Int32
}

func (r *parallelEventRM) ListResources(ctx context.Context, gvk schema.GroupVersionKind, opts kube.ListOptions) (*unstructured.UnstructuredList, error) {
	cur := r.inFlight.Add(1)
	for {
		prev := r.maxInFlight.Load()
		if cur <= prev || r.maxInFlight.CompareAndSwap(prev, cur) {
			break
		}
	}
	defer r.inFlight.Add(-1)

	// Hold each request until all runnable scan workers have started in the synctest bubble.
	time.Sleep(10 * time.Millisecond)
	if r.failNS[opts.Namespace] {
		return nil, errors.New("apiserver timeout")
	}
	return r.fakeObserver.ListResources(ctx, gvk, opts)
}

func TestScanEvents_ParallelNamespacesPartialFailureAndBoundedBatches(t *testing.T) {
	synctest.Test(t, testScanEvents_ParallelNamespacesPartialFailureAndBoundedBatches)
}

func testScanEvents_ParallelNamespacesPartialFailureAndBoundedBatches(t *testing.T) {
	byNS := map[string][]string{"rook-ceph": {"Pod:mon-a"}}
	storage := map[string]map[string]string{}
	failNS := map[string]bool{"tenant-005": true, "tenant-017": true, "tenant-031": true}
	for i := range 39 {
		ns := fmt.Sprintf("tenant-%03d", i)
		byNS[ns] = []string{"PersistentVolumeClaim:pvc-1"}
		storage[ns] = allow("PersistentVolumeClaim/pvc-1")
	}

	rm := &parallelEventRM{fakeObserver: scopedEventRM(byNS, false), failNS: failNS}
	d := NewEventBasedCephDiscoverer(rm, slog.New(slog.NewTextHandler(io.Discard, nil)),
		config.DiscoveryConfig{ChangeBufferSize: 32})
	d.setRookNamespaces(map[string]struct{}{"rook-ceph": {}})
	d.setStorageNamespaces(storage)
	// Seed prior history for a failing namespace to confirm it is preserved.
	prior := time.Date(2026, 7, 1, 0, 0, 0, 0, time.UTC)
	d.eventDelivery = map[string]map[string]time.Time{
		"tenant-005": {"existing-key": prior},
	}

	d.scanEvents(context.Background())

	sets := drain(d)
	got := involved(sets)
	require.True(t, got["rook-ceph/Pod/mon-a"])
	for i := range 39 {
		ns := fmt.Sprintf("tenant-%03d", i)
		if failNS[ns] {
			require.False(t, got[ns+"/PersistentVolumeClaim/pvc-1"])
		} else {
			require.True(t, got[ns+"/PersistentVolumeClaim/pvc-1"], "missing healthy namespace %s", ns)
		}
	}
	require.Equal(t, prior, d.eventDelivery["tenant-005"]["existing-key"], "failed namespace must keep previous delivery history")
	require.GreaterOrEqual(t, int(rm.maxInFlight.Load()), 4)
	require.LessOrEqual(t, int(rm.maxInFlight.Load()), eventScanWorkers)
}

type panicEventRM struct {
	*fakeObserver
	panicNS string
}

func (r *panicEventRM) ListResources(ctx context.Context, gvk schema.GroupVersionKind, opts kube.ListOptions) (*unstructured.UnstructuredList, error) {
	if opts.Namespace == r.panicNS {
		panic("simulated list panic")
	}
	return r.fakeObserver.ListResources(ctx, gvk, opts)
}

func TestScanEvents_WorkerPanicIsRecovered(t *testing.T) {
	byNS := map[string][]string{
		"rook-ceph": {"Pod:mon-a"},
		"tenant-1":  {"PersistentVolumeClaim:pvc-1"},
		"tenant-2":  {"PersistentVolumeClaim:pvc-2"},
		"tenant-3":  {"PersistentVolumeClaim:pvc-3"},
	}
	storage := map[string]map[string]string{
		"tenant-1": allow("PersistentVolumeClaim/pvc-1"),
		"tenant-2": allow("PersistentVolumeClaim/pvc-2"),
		"tenant-3": allow("PersistentVolumeClaim/pvc-3"),
	}
	var logs bytes.Buffer
	rm := &panicEventRM{fakeObserver: scopedEventRM(byNS, false), panicNS: "tenant-1"}
	d := NewEventBasedCephDiscoverer(rm, slog.New(slog.NewTextHandler(&logs, nil)),
		config.DiscoveryConfig{ChangeBufferSize: 16})
	d.setRookNamespaces(map[string]struct{}{"rook-ceph": {}})
	d.setStorageNamespaces(storage)

	d.scanEvents(context.Background())

	got := involved(drain(d))
	require.True(t, got["rook-ceph/Pod/mon-a"])
	require.True(t, got["tenant-2/PersistentVolumeClaim/pvc-2"])
	require.True(t, got["tenant-3/PersistentVolumeClaim/pvc-3"])
	require.Contains(t, logs.String(), "Panic recovered")
}

type cancelEventRM struct {
	*fakeObserver
}

func (r *cancelEventRM) ListResources(ctx context.Context, _ schema.GroupVersionKind, _ kube.ListOptions) (*unstructured.UnstructuredList, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

func TestScanEvents_CancelledContextDoesNotLogWarn(t *testing.T) {
	var logs bytes.Buffer
	rm := &cancelEventRM{fakeObserver: scopedEventRM(map[string][]string{"rook-ceph": {"Pod:mon-a"}}, false)}
	d := NewEventBasedCephDiscoverer(rm, slog.New(slog.NewTextHandler(&logs, nil)),
		config.DiscoveryConfig{ChangeBufferSize: 8})
	d.setRookNamespaces(map[string]struct{}{"rook-ceph": {}})

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	d.scanEvents(ctx)
	require.NotContains(t, logs.String(), "failed to list kubernetes events")
}
