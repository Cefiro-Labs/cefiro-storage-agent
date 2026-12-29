package logtail

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	pb "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	k8stest "k8s.io/client-go/testing"
)

type activeContextClient struct {
	pb.AgentCommandClient
	calls int
	err   error
	t     *testing.T
}

func (c *activeContextClient) ShipLogs(ctx context.Context, _ *pb.LogBatch, _ ...grpc.CallOption) (*pb.ShipLogsAck, error) {
	require.NoError(c.t, ctx.Err(), "collection deadline must not expire the shipping context")
	_, bounded := ctx.Deadline()
	require.True(c.t, bounded)
	c.calls++
	return &pb.ShipLogsAck{}, c.err
}

func TestCollectionDeadlinePreservesShippingAndACK(t *testing.T) {
	for _, failACK := range []bool{false, true} {
		t.Run(map[bool]string{false: "ack", true: "failed_ack"}[failACK], func(t *testing.T) {
			runCollectionDeadlineCase(t, failACK)
		})
	}
}

func runCollectionDeadlineCase(t *testing.T, failACK bool) {
	pod := cephPod()
	pod.Spec.Containers = []corev1.Container{{Name: "a-healthy"}, {Name: "b-stalled"}, {Name: "c-stalled"}}
	s := newTestService(t, fake.NewSimpleClientset(pod), &fakeAgentCommandClient{})
	var expireCollection context.CancelFunc
	s.withTimeout = func(parent context.Context, budget time.Duration) (context.Context, context.CancelFunc) {
		ctx, cancel := context.WithCancel(parent)
		if budget == s.budgets.collection {
			expireCollection = cancel
		}
		return ctx, cancel
	}
	c := &activeContextClient{t: t}
	if failACK {
		c.err = errors.New("no persistence ACK")
	}
	s.client = c
	initial := watermark{ts: time.Now().Add(-time.Minute)}
	key := pod.Namespace + "/" + pod.Name + "/a-healthy"
	setWatermark(s, key, initial)
	s.readLogs = func(ctx context.Context, ns, pod, container string, wm watermark, _ int) ([]*pb.LogEntry, watermark, int, time.Time, error) {
		if container != "a-healthy" {
			expireCollection()
			<-ctx.Done()
			return nil, wm, 0, time.Time{}, ctx.Err()
		}
		return []*pb.LogEntry{{Line: "healthy"}}, watermark{ts: wm.ts.Add(time.Second)}, 100, time.Time{}, nil
	}
	for range 3 {
		s.tick(context.Background())
	}
	require.GreaterOrEqual(t, c.calls, 2)
	if failACK {
		require.Equal(t, initial, committed(s, key))
		return
	}
	require.Equal(t, initial.ts.Add(time.Duration(c.calls)*time.Second), committed(s, key).ts)
}

// Spec: docs/specs/agent-log-access.md criteria 9 and 26. A namespace whose
// pod LIST could not finish inside a fixed per-namespace budget (2.5 s at the
// default interval) was never listed, so it shipped nothing, every tick. Now
// the first tick waits for the caches of the namespaces new to the set at most
// its discovery budget, then reads those that synced; a later tick does not
// wait for the one still syncing, which is neither read nor pruned, and its
// failing list warns once a minute. Once its cache syncs, the next tick reads
// it and prunes its vanished containers.
func TestUnsyncedNamespaceIsSkippedWithoutPruningAndReadOnceSynced(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		healthy, slow := cephPod(), cephPod()
		healthy.Namespace, slow.Namespace = "b-healthy", "a-slow"
		kube := fake.NewSimpleClientset(healthy, slow)
		var failing atomic.Bool
		failing.Store(true)
		kube.PrependReactor("list", "pods", func(action k8stest.Action) (bool, runtime.Object, error) {
			if action.GetNamespace() == "a-slow" && failing.Load() {
				return true, nil, apierrors.NewTimeoutError("the list did not finish", 1)
			}
			return false, nil, nil
		})
		logger, rec := recordingLogger()
		s := newTestService(t, kube, &fakeAgentCommandClient{})
		s.pods.logger = logger
		c := &activeContextClient{t: t}
		s.client = c
		s.namespaces = func() []string { return []string{"b-healthy", "a-slow"} }
		old := watermark{ts: time.Now().Add(-time.Minute)}
		setWatermark(s, "a-slow/old/mon", old)
		now := time.Now()
		s.clock = func() time.Time { return now }
		var readMu sync.Mutex
		var read []string
		s.readLogs = func(ctx context.Context, ns, pod, container string, wm watermark, _ int) ([]*pb.LogEntry, watermark, int, time.Time, error) {
			require.NoError(t, ctx.Err())
			readMu.Lock()
			read = append(read, ns)
			readMu.Unlock()
			return []*pb.LogEntry{{Line: ns}}, watermark{ts: wm.ts.Add(time.Second)}, 100, time.Time{}, nil
		}
		tick := func() time.Duration {
			now = now.Add(10 * time.Minute) // past any read back-off
			start := time.Now()
			s.tick(context.Background())
			return time.Since(start)
		}

		assert.Equal(t, s.budgets.discovery, tick(), "the first tick waits for the new caches at most its discovery budget")
		assert.Equal(t, []string{"b-healthy"}, read, "the synced namespace is read; the unsynced one is not")
		require.Equal(t, 1, c.calls)
		require.Equal(t, old, committed(s, "a-slow/old/mon"), "an unsynced namespace prunes nothing")

		read = nil
		assert.Zero(t, tick(), "a later tick waits for no cache that joined before it")
		assert.Equal(t, []string{"b-healthy"}, read)
		require.Equal(t, 2, c.calls)
		require.Equal(t, old, committed(s, "a-slow/old/mon"))
		warnings := rec.warnings("pod list or watch failed")
		require.Len(t, warnings, 1, "a failing list warns once a minute; the informer retries it")
		assert.Contains(t, warnings[0], "namespace=a-slow")
		assert.NotEmpty(t, rec.records("DEBUG", "pod list or watch failed"), "the retries within the minute log at Debug")

		failing.Store(false)
		time.Sleep(time.Minute) // the informer retries the list after its back-off
		read = nil
		assert.Zero(t, tick())
		assert.ElementsMatch(t, []string{"a-slow", "b-healthy"}, read, "the namespace is read once its cache synced")
		_, kept := watermarkOf(s, "a-slow/old/mon")
		assert.False(t, kept, "once listed, the namespace prunes its vanished containers")
	})
}
