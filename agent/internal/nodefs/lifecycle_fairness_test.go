package nodefs

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	pb "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
)

func TestNodeRingResumesAfterBudgetExpires(t *testing.T) {
	t.Parallel()
	total := collectWorkers * 2
	objects := make([]runtime.Object, 0, total)
	wantOrder := make([]string, 0, total)
	for i := range total {
		name := fmt.Sprintf("n-%02d", i)
		wantOrder = append(wantOrder, name)
		objects = append(objects, &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name}})
	}
	var mu sync.Mutex
	seen := map[string]int{}
	var cancel context.CancelFunc
	var gate chan struct{}
	var started atomic.Int32
	c := NewCollector(nil, fake.NewSimpleClientset(objects...), summaries(t, func(ctx context.Context, name string) ([]byte, error) {
		mu.Lock()
		seen[name]++
		mu.Unlock()
		// Hold all collectWorkers slots so exactly one concurrent wave runs
		// before the budget expires; the next cycle must resume past that wave.
		if int(started.Add(1)) == collectWorkers {
			cancel()
			close(gate)
		}
		<-gate
		return nil, ctx.Err()
	}), func(*pb.CommandResult) error { return nil })
	for i := 0; i < 4; i++ {
		started.Store(0)
		gate = make(chan struct{})
		var ctx context.Context
		ctx, cancel = context.WithCancel(context.Background())
		c.collectOnce(ctx)
		cancel()
	}
	for _, name := range wantOrder {
		require.Equal(t, 2, seen[name], "node %s should be visited twice across 4 half-ring cycles", name)
	}
}

// Kubelet spec criterion 17 (Node filesystem stats): one cycle is bounded by
// 45 seconds. A kubelet read that never returns on its own ends at the
// cycle's deadline, the nodes after it wait for the next cycle, and the ring
// resumes after the attempted prefix that used the budget up.
func TestCollectCycleIsBounded(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const specCycleBudget = 45 * time.Second
		objects := make([]runtime.Object, 0, collectWorkers+1)
		for i := range collectWorkers + 1 {
			objects = append(objects, &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("n-%02d", i)}})
		}
		client := fake.NewSimpleClientset(objects...)
		release := make(chan struct{})
		var mu sync.Mutex
		var attempted []string
		c := NewCollector(nil, client, summaries(t, func(ctx context.Context, name string) ([]byte, error) {
			mu.Lock()
			attempted = append(attempted, name)
			mu.Unlock()
			select {
			case <-ctx.Done(): // a kubelet read bounded only by the cycle
				return nil, ctx.Err()
			case <-release:
				return nil, errors.New("released by the test")
			}
		}), func(*pb.CommandResult) error { return nil })
		done := make(chan struct{})
		start := time.Now()
		go func() { c.collectOnce(context.Background()); close(done) }()
		select {
		case <-done:
		case <-time.After(10 * time.Minute):
			close(release)
			<-done
			t.Fatalf("a cycle whose kubelet read never returns ran for 10 minutes, want %v", specCycleBudget)
		}
		if elapsed := time.Since(start); elapsed != specCycleBudget {
			t.Fatalf("a cycle whose kubelet read never returns took %v, want its %v budget", elapsed, specCycleBudget)
		}
		require.Len(t, attempted, collectWorkers, "the node after the expired budget waits for the next cycle")
		require.NotContains(t, attempted, fmt.Sprintf("n-%02d", collectWorkers))
		require.Equal(t, fmt.Sprintf("n-%02d", collectWorkers-1), c.lastNode, "the next cycle resumes after the prefix that used the budget up")
	})
}

func TestNodeCollectorStopDeadlinePreventsOverlappingStart(t *testing.T) {
	client := fake.NewSimpleClientset(&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node"}})
	entered, release := make(chan struct{}), make(chan struct{})
	var releaseOnce sync.Once
	t.Cleanup(func() { releaseOnce.Do(func() { close(release) }) })
	var calls atomic.Int32
	c := NewCollector(nil, client, summaries(t, func(context.Context, string) ([]byte, error) {
		if calls.Add(1) == 1 {
			close(entered)
		}
		<-release // Model a dependency that cannot interrupt an active request.
		return nil, errors.New("done")
	}), func(*pb.CommandResult) error { return nil })
	require.Equal(t, "nodefs_collector", c.Name())
	require.NoError(t, c.Start(context.Background()))
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("fetch not started")
	}
	var starts sync.WaitGroup
	for i := 0; i < 8; i++ {
		starts.Add(1)
		go func() {
			defer starts.Done()
			if err := c.Start(context.Background()); err != nil {
				t.Error(err)
			}
		}()
	}
	starts.Wait()
	require.EqualValues(t, 1, calls.Load())
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	require.ErrorIs(t, c.Stop(ctx), context.DeadlineExceeded)
	require.Error(t, c.Start(context.Background()))
	releaseOnce.Do(func() { close(release) })
	require.NoError(t, c.Stop(context.Background()))
	require.NoError(t, c.Start(context.Background()))
	require.NoError(t, c.Stop(context.Background()))
	require.NoError(t, c.Stop(context.Background()))
}

func TestNodeRingHandlesRemovedCursorNode(t *testing.T) {
	t.Parallel()
	// Place collectWorkers nodes after removed cursor "b" plus "a" before it:
	// the ring must start at "c00" and leave "a" untouched when budget expires.
	objects := []runtime.Object{&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "a"}}}
	for i := range collectWorkers {
		objects = append(objects, &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("c%02d", i)}})
	}
	client := fake.NewSimpleClientset(objects...)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	gate := make(chan struct{})
	var started atomic.Int32
	c := NewCollector(nil, client, summaries(t, func(_ context.Context, name string) ([]byte, error) {
		if name == "a" {
			t.Errorf("cursor wrapped to %q instead of resuming after removed node b", name)
		}
		if int(started.Add(1)) == collectWorkers {
			cancel()
			close(gate)
		}
		<-gate
		return nil, context.Canceled
	}), func(*pb.CommandResult) error { return nil })
	c.lastNode = "b" // the previously visited node disappeared between lists
	c.collectOnce(ctx)
}
