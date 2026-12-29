package logtail

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"strings"
	"sync"
	"testing"
	"time"

	pb "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
)

// A failed ship leaves the container without a watermark, so the next tick
// computes its first-read start again. It used to be time.Now()-lookback each
// time: the window slid forward and lines older than the latest tick's window
// were never shipped once the API came back.
func TestFirstReadWindowDoesNotSlideAcrossFailedShips(t *testing.T) {
	client := &fakeAgentCommandClient{shipErr: errors.New("api down")}
	pod := cephPod()
	old := metav1.NewTime(time.Now().Add(-24 * time.Hour))
	pod.Status.StartTime = &old
	s := newTestService(t, fake.NewSimpleClientset(pod), client)
	now := time.Now()
	s.clock = func() time.Time { return now }
	s.startedAt = now
	var starts []time.Time
	s.readLogs = func(_ context.Context, _, _, _ string, wm watermark, _ int) ([]*pb.LogEntry, watermark, int, time.Time, error) {
		starts = append(starts, wm.ts)
		return []*pb.LogEntry{{Line: "x"}}, watermark{ts: wm.ts.Add(time.Second), lineAtTS: 1}, 1, time.Time{}, nil
	}
	first := now
	for range 3 {
		s.tick(context.Background())
		now = now.Add(2 * time.Minute)
	}
	require.Len(t, starts, 3)
	for _, start := range starts {
		assert.Equal(t, first.Add(-s.cfg.StartupLookback), start, "the first-read window moved with the clock")
	}
}

func statusPod(name string, init, regular []corev1.ContainerStatus) *corev1.Pod {
	pod := cephPod()
	pod.Name = name
	pod.Spec.InitContainers = []corev1.Container{{Name: "init"}}
	pod.Spec.Containers = []corev1.Container{{Name: "main"}, {Name: "exited"}}
	pod.Status.InitContainerStatuses = init
	pod.Status.ContainerStatuses = regular
	return pod
}

func terminated(name, id string) corev1.ContainerStatus {
	return corev1.ContainerStatus{Name: name, ContainerID: id, State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ContainerID: id}}}
}

func running(name, id string) corev1.ContainerStatus {
	return corev1.ContainerStatus{Name: name, ContainerID: id, State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}}
}

// An init container of a running pod, and a container that exited, have a
// finite log: once a successful read returns nothing for that container
// instance they are skipped, until a restart gives them a new container ID. A
// failed read (here the init container's first) does not end them.
func TestFinishedContainersAreReadUntilDrainedThenSkipped(t *testing.T) {
	pod := statusPod("rook-ceph-osd-0",
		[]corev1.ContainerStatus{terminated("init", "containerd://init-1")},
		[]corev1.ContainerStatus{running("main", "containerd://main-1"), terminated("exited", "containerd://exited-1")})
	kube := fake.NewSimpleClientset(pod)
	s := newTestService(t, kube, &fakeAgentCommandClient{})
	s.cfg.PollInterval = 10 * time.Second
	now := time.Now()
	s.clock = func() time.Time { return now }
	var mu sync.Mutex
	reads := map[string]int{}
	shipped := map[string]bool{}
	failed := map[string]bool{}
	s.readLogs = func(_ context.Context, ns, pod, container string, wm watermark, _ int) ([]*pb.LogEntry, watermark, int, time.Time, error) {
		key := ns + "/" + pod + "/" + container
		mu.Lock()
		defer mu.Unlock()
		reads[container]++
		if container == "init" && !failed[key] {
			failed[key] = true
			return nil, wm, 0, time.Time{}, context.DeadlineExceeded // the tick's collection budget ran out
		}
		if container == "main" || !shipped[key] {
			shipped[key] = true
			return []*pb.LogEntry{{Line: container}}, watermark{ts: now, lineAtTS: 1}, 10, time.Time{}, nil
		}
		return nil, wm, 0, time.Time{}, nil
	}
	for range 6 {
		s.tick(context.Background())
		now = now.Add(time.Minute)
	}
	assert.Equal(t, 3, reads["init"], "read once failing, once with lines, once empty, then skipped")
	assert.Equal(t, 2, reads["exited"], "read once with lines, once empty, then skipped")
	assert.Equal(t, 6, reads["main"], "a running container keeps being read")

	// The init container restarts: a new instance is read again.
	pod.Status.InitContainerStatuses = []corev1.ContainerStatus{terminated("init", "containerd://init-2")}
	_, err := kube.CoreV1().Pods(pod.Namespace).UpdateStatus(context.Background(), pod, metav1.UpdateOptions{})
	require.NoError(t, err)
	awaitCached(t, s, pod.Namespace, pod.Name, func(p *corev1.Pod) bool {
		return p.Status.InitContainerStatuses[0].ContainerID == "containerd://init-2"
	})
	delete(shipped, pod.Namespace+"/"+pod.Name+"/init")
	for range 3 {
		s.tick(context.Background())
		now = now.Add(time.Minute)
	}
	assert.Equal(t, 5, reads["init"])
	assert.Equal(t, 2, reads["exited"])
}

// A quiet container, or one whose reads fail, is read less often: the delay
// doubles from one poll interval to 5 minutes, and a read with lines resets
// it.
func TestEmptyReadsBackOffPerContainer(t *testing.T) {
	t.Run("empty", func(t *testing.T) { testReadsBackOff(t, nil) })
	t.Run("failing", func(t *testing.T) { testReadsBackOff(t, errors.New("kubelet unavailable")) })
}

func testReadsBackOff(t *testing.T, readErr error) {
	s := newTestService(t, newLogtailKube(nil), &fakeAgentCommandClient{})
	s.cfg.PollInterval = 10 * time.Second
	start := time.Now()
	now := start
	s.clock = func() time.Time { return now }
	var at []time.Duration
	busy := false
	s.readLogs = func(_ context.Context, _, _, _ string, wm watermark, _ int) ([]*pb.LogEntry, watermark, int, time.Time, error) {
		at = append(at, now.Sub(start))
		if busy {
			return []*pb.LogEntry{{Line: "x"}}, watermark{ts: now, lineAtTS: 1}, 1, time.Time{}, nil
		}
		return nil, wm, 0, time.Time{}, readErr
	}
	for range 92 { // 910 s of 10 s ticks
		s.tick(context.Background())
		now = now.Add(10 * time.Second)
	}
	var gaps []time.Duration
	for i := 1; i < len(at); i++ {
		gaps = append(gaps, at[i]-at[i-1])
	}
	sec := time.Second
	assert.Equal(t, []time.Duration{10 * sec, 20 * sec, 40 * sec, 80 * sec, 160 * sec, 300 * sec, 300 * sec}, gaps)

	busy = true
	reads := len(at)
	for range 32 { // up to the next scheduled read, then every tick
		s.tick(context.Background())
		now = now.Add(10 * time.Second)
	}
	require.Greater(t, len(at), reads+1)
	last := at[len(at)-1] - at[len(at)-2]
	assert.Equal(t, 10*sec, last, "a read with lines resets the back-off")
}

// Collection in a tick ends before the next tick is due: a 30 s budget on a
// 10 s interval meant the poller never idled on a big cluster.
func TestCollectionBudgetFitsPollInterval(t *testing.T) {
	for _, tc := range []struct{ interval, want time.Duration }{
		{0, 10 * time.Second},
		{10 * time.Second, 10 * time.Second},
		{2 * time.Minute, 30 * time.Second},
	} {
		s := NewService(slog.New(slog.NewTextHandler(io.Discard, nil)), config.LogsConfig{PollInterval: tc.interval},
			fake.NewSimpleClientset(), func() []string { return nil }, nil)
		assert.Equal(t, tc.want, s.budgets.collection, tc.interval)
		assert.Less(t, s.budgets.discovery, s.budgets.collection, tc.interval)
	}
}

// Spec: docs/specs/agent-log-access.md criterion 9. A tick's reads run under
// the collection deadline its own poll interval gives: 10 s at the default
// interval, 30 s at most for a longer one. The budgets alone are not enough;
// a tick that ignored them and took a fixed 30 s would still pass
// TestCollectionBudgetFitsPollInterval.
func TestTickCollectionDeadlineFollowsPollInterval(t *testing.T) {
	for _, tc := range []struct {
		interval, atMost, over time.Duration
	}{
		{0, 10 * time.Second, 9 * time.Second},
		{10 * time.Second, 10 * time.Second, 9 * time.Second},
		{2 * time.Minute, 30 * time.Second, 29 * time.Second},
	} {
		s := NewService(slog.New(slog.NewTextHandler(io.Discard, nil)), config.LogsConfig{PollInterval: tc.interval, StartupLookback: time.Minute},
			fake.NewSimpleClientset(cephPod()), func() []string { return []string{"rook-ceph"} },
			&fakeAgentCommandClient{})
		t.Cleanup(s.pods.stop)
		var deadlines []time.Duration
		s.readLogs = func(ctx context.Context, _, _, _ string, wm watermark, _ int) ([]*pb.LogEntry, watermark, int, time.Time, error) {
			deadline, ok := ctx.Deadline()
			require.True(t, ok, "a read must run under the collection deadline")
			deadlines = append(deadlines, time.Until(deadline))
			return nil, wm, 0, time.Time{}, nil
		}
		s.tick(context.Background())
		require.Len(t, deadlines, 1, tc.interval)
		assert.LessOrEqual(t, deadlines[0], tc.atMost, tc.interval)
		assert.Greater(t, deadlines[0], tc.over, tc.interval)
	}
}

// shipRecorder accepts or fails each ShipLogs call as told and records the
// timestamps of the accepted entries.
type shipRecorder struct {
	fakeAgentCommandClient
	fail     bool
	accepted map[int64]bool
}

func (c *shipRecorder) ShipLogs(_ context.Context, in *pb.LogBatch, _ ...grpc.CallOption) (*pb.ShipLogsAck, error) {
	if c.fail {
		return nil, errors.New("api unavailable")
	}
	for _, e := range in.Entries {
		c.accepted[e.TimestampNanos] = true
	}
	return &pb.ShipLogsAck{}, nil
}

// Spec: docs/specs/agent-log-access.md criterion 7 and the silent-loss
// invariant. For random sequences of read outcomes (up to 1-3 lines from the
// watermark, nothing once the log is read, a failure) and ship outcomes
// (accepted, failed), a terminated container is skipped only once every line
// of its finite log was accepted, and ticks without failures always drain it.
func TestFinishedContainerIsSkippedOnlyAfterEveryLineShipped(t *testing.T) {
	rng := rand.New(rand.NewPCG(7, 30))
	for run := range 500 {
		pod := cephPod()
		old := metav1.NewTime(time.Now().Add(-24 * time.Hour))
		pod.Status.StartTime = &old
		pod.Status.ContainerStatuses = []corev1.ContainerStatus{terminated("mon", "containerd://mon-1")}
		client := &shipRecorder{accepted: map[int64]bool{}}
		s := newTestService(t, fake.NewSimpleClientset(pod), &fakeAgentCommandClient{})
		s.client = client
		s.cfg.PollInterval = 10 * time.Second
		now := time.Now()
		s.clock = func() time.Time { return now }
		s.startedAt = now
		lines := make([]time.Time, 1+rng.IntN(8)) // after the first-read start, now minus the lookback
		for i := range lines {
			lines[i] = now.Add(-30*time.Second + time.Duration(i)*time.Millisecond)
		}
		var readFails, read bool
		perRead := 1
		s.readLogs = func(_ context.Context, _, _, _ string, wm watermark, _ int) ([]*pb.LogEntry, watermark, int, time.Time, error) {
			read = true
			if readFails {
				return nil, wm, 0, time.Time{}, errors.New("kubelet timeout")
			}
			var out []*pb.LogEntry
			next := wm
			for _, ts := range lines {
				if ts.After(wm.ts) && len(out) < perRead {
					out = append(out, &pb.LogEntry{TimestampNanos: ts.UnixNano(), Line: "l"})
					next = watermark{ts: ts, lineAtTS: 1}
				}
			}
			return out, next, len(out), time.Time{}, nil
		}
		var trace []string
		step := func(failRead, failShip bool, k int) {
			readFails, client.fail, perRead, read = failRead, failShip, k, false
			s.tick(context.Background())
			now = now.Add(6 * time.Minute) // past any read back-off
			trace = append(trace, fmt.Sprintf("read(fail=%v, max=%d) ship(fail=%v): read=%v, shipped %d/%d",
				failRead, k, failShip, read, len(client.accepted), len(lines)))
			if !read && len(client.accepted) < len(lines) {
				t.Fatalf("run %d: terminated container skipped with %d of %d lines shipped:\n%s",
					run, len(client.accepted), len(lines), strings.Join(trace, "\n"))
			}
		}
		for range 12 {
			step(rng.IntN(3) == 0, rng.IntN(3) == 0, 1+rng.IntN(3))
		}
		for range 2*len(lines) + 2 {
			step(false, false, 1+rng.IntN(3))
		}
		if len(client.accepted) != len(lines) || read {
			t.Fatalf("run %d: not drained after ticks without failures (read=%v, shipped %d/%d):\n%s",
				run, read, len(client.accepted), len(lines), strings.Join(trace, "\n"))
		}
	}
}
