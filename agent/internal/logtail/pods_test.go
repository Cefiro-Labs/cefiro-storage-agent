package logtail

import (
	"context"
	"sync"
	"testing"
	"time"

	pb "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/kubernetes/fake"
	k8stest "k8s.io/client-go/testing"
	"k8s.io/client-go/tools/cache"
)

// podLists counts the pod LIST calls kube received.
func podLists(kube *fake.Clientset) int {
	n := 0
	for _, a := range kube.Actions() {
		if a.GetVerb() == "list" && a.GetResource().Resource == "pods" {
			n++
		}
	}
	return n
}

// eventually polls cond every 10 ms for up to 5 seconds, on the test's
// goroutine.
func eventually(t *testing.T, cond func() bool, msg string) {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); !cond(); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal(msg)
		}
	}
}

// awaitCached waits until the pod cache of ns holds a version of pod name for
// which ok holds: a watch event reaches the cache asynchronously.
func awaitCached(t *testing.T, s *Service, ns, name string, ok func(*corev1.Pod) bool) {
	t.Helper()
	eventually(t, func() bool {
		pc := s.pods.caches[ns]
		if pc == nil {
			return false
		}
		obj, found, err := pc.informer.GetStore().GetByKey(ns + "/" + name)
		pod, isPod := obj.(*corev1.Pod)
		return err == nil && found && isPod && ok(pod)
	}, "the pod cache never saw the change")
}

// Spec: docs/specs/agent-log-access.md criterion 26. Every tick used to LIST
// every pod of every tracked namespace, several MB a tick on a cluster with a
// thousand OSDs. Once a namespace's pod cache has synced a tick makes no LIST
// call, and a pod created afterwards reaches the cache through its watch.
func TestTickMakesNoListAfterSync(t *testing.T) {
	kube := fake.NewSimpleClientset(cephPod())
	s := newTestService(t, kube, &fakeAgentCommandClient{})
	now := time.Now()
	s.clock = func() time.Time { return now }
	var readMu sync.Mutex
	read := map[string]int{}
	s.readLogs = func(_ context.Context, _, pod, _ string, wm watermark, _ int) ([]*pb.LogEntry, watermark, int, time.Time, error) {
		readMu.Lock()
		read[pod]++
		readMu.Unlock()
		return nil, wm, 0, time.Time{}, nil
	}
	tick := func() {
		now = now.Add(10 * time.Minute) // past any read back-off
		s.tick(context.Background())
	}

	tick()
	require.Equal(t, 1, read["rook-ceph-mon-a"], "the first tick reads the namespace it synced")
	kube.ClearActions()
	for range 3 {
		tick()
	}
	assert.Equal(t, 4, read["rook-ceph-mon-a"], "every tick reads the cached pod")
	assert.Zero(t, podLists(kube), "a tick listed pods after the namespace's cache synced")

	added := cephPod()
	added.Name = "rook-ceph-mon-b"
	_, err := kube.CoreV1().Pods("rook-ceph").Create(context.Background(), added, metav1.CreateOptions{})
	require.NoError(t, err)
	eventually(t, func() bool { tick(); return read["rook-ceph-mon-b"] > 0 }, "a pod created after the sync was never read")
	assert.Zero(t, podLists(kube), "the new pod came from a LIST, not the cache's watch")
}

// Spec: docs/specs/agent-log-access.md criterion 26. The caches follow the
// tracked set, like the discoverer's workload watchers: a namespace that
// joins starts one, one that leaves a known set stops its own, an unknown
// set changes nothing, a namespace that comes back gets a new
// cache, and Run stops every cache before it returns.
func TestTrackedNamespaceSetStartsAndStopsInformers(t *testing.T) {
	kube := fake.NewSimpleClientset()
	var mu sync.Mutex
	watches := map[string][]*watch.RaceFreeFakeWatcher{}
	kube.PrependWatchReactor("pods", func(action k8stest.Action) (bool, watch.Interface, error) {
		w := watch.NewRaceFreeFake()
		mu.Lock()
		defer mu.Unlock()
		watches[action.GetNamespace()] = append(watches[action.GetNamespace()], w)
		return true, w, nil
	})
	opened := func(ns string) []*watch.RaceFreeFakeWatcher {
		mu.Lock()
		defer mu.Unlock()
		return append([]*watch.RaceFreeFakeWatcher(nil), watches[ns]...)
	}
	set := []string{"a"}
	s := newTestService(t, kube, &fakeAgentCommandClient{})
	s.namespaces = func() []string { return set }

	s.tick(context.Background())
	eventually(t, func() bool { return len(opened("a")) == 1 }, "a namespace that joined the set got no pod watch")

	set = []string{"a", "b"}
	s.tick(context.Background())
	eventually(t, func() bool { return len(opened("b")) == 1 }, "a second namespace got no pod watch")
	require.Len(t, opened("a"), 1, "a namespace still in the set keeps its cache")

	set = []string{"b"}
	s.tick(context.Background())
	assert.True(t, opened("a")[0].IsStopped(), "a namespace that left the set kept its cache")
	assert.False(t, opened("b")[0].IsStopped())

	set = nil
	s.tick(context.Background())
	assert.False(t, opened("b")[0].IsStopped(), "an empty set (not known yet) stopped a cache")

	set = []string{}
	s.tick(context.Background())
	assert.True(t, opened("b")[0].IsStopped(), "the last namespace has left the published scope")

	set = []string{"a", "b"}
	s.tick(context.Background())
	eventually(t, func() bool { return len(opened("a")) == 2 && len(opened("b")) == 2 }, "both returning namespaces should get a new cache")

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		s.Run(ctx)
	}()
	cancel()
	<-done
	for _, ns := range []string{"a", "b"} {
		for _, w := range opened(ns) {
			assert.True(t, w.IsStopped(), "Run returned with the pod cache of %s still running", ns)
		}
	}
}

// The cache keeps only what discovery reads, not the whole pod.
func TestPodForLogsKeepsWhatDiscoveryReads(t *testing.T) {
	start := metav1.NewTime(time.Now().Add(-time.Hour))
	ran := metav1.NewTime(time.Now().Add(-time.Minute))
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "rook-ceph-osd-0", Namespace: "rook-ceph", ResourceVersion: "7",
			Labels: map[string]string{"rook_cluster": "rook-ceph"}, Annotations: map[string]string{"big": "x"}},
		Spec: corev1.PodSpec{
			InitContainers: []corev1.Container{{Name: "activate", Image: "ceph", Args: []string{"--x"}}},
			Containers:     []corev1.Container{{Name: "osd", Image: "ceph", Env: []corev1.EnvVar{{Name: "A", Value: "b"}}}},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning, StartTime: &start, Message: "m",
			InitContainerStatuses: []corev1.ContainerStatus{{Name: "activate", ContainerID: "containerd://1", Image: "ceph",
				State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{StartedAt: start, FinishedAt: ran, Reason: "Completed"}}}},
			ContainerStatuses: []corev1.ContainerStatus{{Name: "osd", ContainerID: "containerd://2", RestartCount: 2, Ready: true,
				State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: ran}}}},
		},
	}
	want := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "rook-ceph-osd-0", Namespace: "rook-ceph", ResourceVersion: "7",
			Labels: map[string]string{"rook_cluster": "rook-ceph"}},
		Spec: corev1.PodSpec{InitContainers: []corev1.Container{{Name: "activate"}}, Containers: []corev1.Container{{Name: "osd"}}},
		Status: corev1.PodStatus{Phase: corev1.PodRunning, StartTime: &start,
			InitContainerStatuses: []corev1.ContainerStatus{{Name: "activate", ContainerID: "containerd://1",
				State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{StartedAt: start, FinishedAt: ran}}}},
			ContainerStatuses: []corev1.ContainerStatus{{Name: "osd", ContainerID: "containerd://2", RestartCount: 2,
				State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: ran}}}},
		},
	}
	kept, err := podForLogs(pod.DeepCopy())
	require.NoError(t, err)
	assert.Equal(t, want, kept)

	s := newTestService(t, fake.NewSimpleClientset(pod), &fakeAgentCommandClient{})
	s.readLogs = func(_ context.Context, _, _, _ string, wm watermark, _ int) ([]*pb.LogEntry, watermark, int, time.Time, error) {
		return nil, wm, 0, time.Time{}, nil
	}
	s.tick(context.Background())
	cached, found, err := s.pods.caches["rook-ceph"].informer.GetStore().GetByKey("rook-ceph/rook-ceph-osd-0")
	require.NoError(t, err)
	require.True(t, found)
	assert.Equal(t, want, cached, "the informer cache holds the whole pod")

	tombstone := cache.DeletedFinalStateUnknown{Key: "rook-ceph/rook-ceph-osd-0", Obj: pod}
	same, err := podForLogs(tombstone)
	require.NoError(t, err)
	assert.Equal(t, tombstone, same, "anything but a pod passes through")
}
