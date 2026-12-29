package logtail

import (
	pb "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
)

func TestIsCephPod(t *testing.T) {
	pod := func(name string, labels map[string]string) *corev1.Pod {
		return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name, Labels: labels}}
	}
	cases := []struct {
		name string
		pod  *corev1.Pod
		want bool
	}{
		// Group A — Ceph daemons carry rook_cluster.
		{"mon", pod("rook-ceph-mon-a-xxx", map[string]string{"rook_cluster": "rook-ceph", "app": "rook-ceph-mon"}), true},
		{"osd", pod("rook-ceph-osd-2-xxx", map[string]string{"rook_cluster": "rook-ceph"}), true},
		{"osd-prepare", pod("rook-ceph-osd-prepare-node1-xxx", map[string]string{"rook_cluster": "rook-ceph"}), true},
		{"crashcollector", pod("rook-ceph-crashcollector-node1-xxx", map[string]string{"rook_cluster": "rook-ceph"}), true},
		{"exporter", pod("rook-ceph-exporter-node1-xxx", map[string]string{"rook_cluster": "rook-ceph"}), true},
		// Group B — operator (no rook_cluster).
		{"operator classic", pod("rook-ceph-operator-xxx", map[string]string{"app": "rook-ceph-operator"}), true},
		{"operator part-of", pod("rook-ceph-operator-xxx", map[string]string{"app.kubernetes.io/part-of": "rook-ceph-operator"}), true},
		// Group C — CSI drivers (no rook_cluster).
		{"csi rbd", pod("csi-rbdplugin-xxx", map[string]string{"app": "csi-rbdplugin"}), true},
		{"csi cephfs provisioner", pod("csi-cephfsplugin-provisioner-xxx", map[string]string{"app": "csi-cephfsplugin-provisioner"}), true},
		{"csi part-of", pod("csi-nfsplugin-xxx", map[string]string{"app.kubernetes.io/part-of": "ceph-csi"}), true},
		{"csi name fallback", pod("some-csi-rbdplugin-xxx", nil), true},
		// Standalone ceph-csi-operator driver pods: app=<driver-id>-… only.
		{"csi-operator ctrlplugin", pod("cephfs.csi.ceph.com-ctrlplugin-6567bbd8bd-qlsph", map[string]string{"app": "cephfs.csi.ceph.com-ctrlplugin", "pod-template-hash": "6567bbd8bd"}), true},
		{"csi-operator nodeplugin", pod("nvmeof.csi.ceph.com-nodeplugin-m8bnx", map[string]string{"app": "nvmeof.csi.ceph.com-nodeplugin"}), true},
		// Non-Ceph pods sharing the namespace must be skipped.
		{"unrelated app", pod("my-app-xxx", map[string]string{"app": "my-app"}), false},
		{"no labels no match", pod("random-pod", nil), false},
		{"prometheus", pod("prometheus-0", map[string]string{"app": "prometheus"}), false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, isCephPod(tc.pod))
		})
	}
}

func ts(s string) time.Time {
	t, err := time.Parse(time.RFC3339Nano, s)
	if err != nil {
		panic(err)
	}
	return t
}

func TestReadSinceRecords(t *testing.T) {
	read := func(raw string, wm watermark) ([]*pb.LogEntry, watermark, int) {
		t.Helper()

		openLogs := func(context.Context, string, string, *corev1.PodLogOptions) (io.ReadCloser, error) {
			return io.NopCloser(strings.NewReader(raw)), nil
		}
		entries, next, used, _, err := (&Service{openLogs: openLogs}).readSince(context.Background(), "ns", "pod", "c", wm, 1<<20)
		require.NoError(t, err)
		return entries, next, used
	}
	raw := "2026-07-08T10:00:00.000000001Z line-a\n" +
		"2026-07-08T10:00:00.000000001Z line-b\n" + // same nanosecond as line-a
		"2026-07-08T10:00:01.000000000Z line-c\n"

	t.Run("fresh watermark takes everything", func(t *testing.T) {
		entries, wm, used := read(raw, watermark{ts: ts("2026-07-08T09:59:00Z")})
		require.Len(t, entries, 3)
		assert.Equal(t, "line-a", entries[0].Line)
		assert.Equal(t, ts("2026-07-08T10:00:01Z"), wm.ts)
		assert.Equal(t, 1, wm.lineAtTS)
		assert.Positive(t, used)
	})

	t.Run("watermark mid-nanosecond skips only already-shipped equal-ts lines", func(t *testing.T) {
		// Previous tick shipped line-a only (lineAtTS=1 at its timestamp).
		wm := watermark{ts: ts("2026-07-08T10:00:00.000000001Z"), lineAtTS: 1}
		entries, newWM, _ := read(raw, wm)
		require.Len(t, entries, 2)
		assert.Equal(t, "line-b", entries[0].Line)
		assert.Equal(t, "line-c", entries[1].Line)
		assert.Equal(t, 1, newWM.lineAtTS)
	})

	t.Run("re-read of fully shipped window yields nothing", func(t *testing.T) {
		_, wm, _ := read(raw, watermark{ts: ts("2026-07-08T09:00:00Z")})
		entries, again, _ := read(raw, wm)
		assert.Empty(t, entries)
		assert.Equal(t, wm, again)
	})

	t.Run("oversized line ships truncated and scanning continues past it", func(t *testing.T) {
		big := strings.Repeat("x", maxLineBytes+100)
		raw := "2026-07-08T10:00:00Z " + big + "\n" +
			"2026-07-08T10:00:01Z after\n"
		entries, wm, _ := read(raw, watermark{ts: ts("2026-07-08T09:00:00Z")})
		require.Len(t, entries, 2)
		assert.LessOrEqual(t, len(entries[0].Line), maxLineBytes)
		assert.Equal(t, "after", entries[1].Line)
		assert.Equal(t, ts("2026-07-08T10:00:01Z"), wm.ts)
	})

	t.Run("blank lines are not shipped but advance the watermark", func(t *testing.T) {
		blank := "2026-07-08T10:00:00Z first\n" +
			"2026-07-08T10:00:01Z \n" + // blank message (only the kubelet timestamp)
			"2026-07-08T10:00:02Z   \n" + // whitespace-only message
			"2026-07-08T10:00:03Z last\n"
		entries, wm, _ := read(blank, watermark{ts: ts("2026-07-08T09:00:00Z")})
		require.Len(t, entries, 2)
		assert.Equal(t, "first", entries[0].Line)
		assert.Equal(t, "last", entries[1].Line)
		// Watermark covers the blanks so they are never re-consumed.
		assert.Equal(t, ts("2026-07-08T10:00:03Z"), wm.ts)
		again, _, _ := read(blank, wm)
		assert.Empty(t, again)
	})

	t.Run("garbage lines are skipped, invalid utf8 sanitized", func(t *testing.T) {
		bad := "not-a-timestamp\n2026-07-08T10:00:02Z bad\xffutf8\n"
		entries, _, _ := read(bad, watermark{ts: ts("2026-07-08T09:00:00Z")})
		require.Len(t, entries, 1)
		assert.Equal(t, "bad\uFFFDutf8", entries[0].Line)
	})
}

func TestService_tick_CephPodPaths(t *testing.T) {
	var mu sync.Mutex
	read := map[string]bool{}
	readLogs := func(_ context.Context, _ string, pod string, _ string, _ watermark, _ int) ([]*pb.LogEntry, watermark, int, time.Time, error) {
		mu.Lock()
		read[pod] = true
		mu.Unlock()
		return nil, watermark{}, 0, time.Time{}, nil
	}

	pods := []runtime.Object{
		&corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "rook-ceph-mon-a", Namespace: "rook-ceph", Labels: map[string]string{"rook_cluster": "c"}},
			Status:     corev1.PodStatus{Phase: corev1.PodRunning},
			Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "mon"}}},
		},
		&corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "csi-rbdplugin", Namespace: "rook-ceph", Labels: map[string]string{"app.kubernetes.io/part-of": "ceph-csi"}},
			Status:     corev1.PodStatus{Phase: corev1.PodRunning},
			Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "csi"}}},
		},
		&corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "other", Namespace: "rook-ceph", Labels: map[string]string{"app": "nginx"}},
			Status:     corev1.PodStatus{Phase: corev1.PodRunning},
			Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "x"}}},
		},
	}
	s := NewService(slog.New(slog.NewTextHandler(io.Discard, nil)), config.LogsConfig{},
		fake.NewSimpleClientset(pods...),
		func() []string { return []string{"rook-ceph"} },
		nil)
	t.Cleanup(s.pods.stop)
	s.readLogs = readLogs
	s.tick(context.Background())
	mu.Lock()
	defer mu.Unlock()
	if !read["rook-ceph-mon-a"] || !read["csi-rbdplugin"] {
		t.Fatalf("Ceph and ceph-csi pods must be read, got %v", read)
	}
	if read["other"] {
		t.Fatalf("an application pod in a Rook namespace must not be read, got %v", read)
	}
}

// The default seams read through readSince and the Kubernetes pod log stream.
func TestDefaultReadsUseThePodLogStream(t *testing.T) {
	kube := fake.NewSimpleClientset()
	s := NewService(slog.New(slog.NewTextHandler(io.Discard, nil)), config.LogsConfig{},
		kube, func() []string { return nil }, nil)
	_, _, _, _, err := s.readLogs(context.Background(), "ns", "pod", "c", watermark{}, 10)
	require.NoError(t, err)
	var logReads int
	for _, a := range kube.Actions() {
		if a.GetVerb() == "get" && a.GetResource().Resource == "pods" && a.GetSubresource() == "log" && a.GetNamespace() == "ns" {
			logReads++
		}
	}
	require.Equal(t, 1, logReads, "one pod log stream opened: %v", kube.Actions())
}

// Pending is only "no logs" while no init container has started. A pod stuck in
// Init:CrashLoopBackOff is Pending with init statuses — its init container logs
// are the whole point of the Logging tab, so they must be read.
func TestService_tick_PendingPods(t *testing.T) {
	newPod := func(name string, initStatuses []corev1.ContainerStatus) *corev1.Pod {
		return &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "rook-ceph", Labels: map[string]string{"rook_cluster": "c"}},
			Status:     corev1.PodStatus{Phase: corev1.PodPending, InitContainerStatuses: initStatuses},
			Spec: corev1.PodSpec{
				InitContainers: []corev1.Container{{Name: "activate"}},
				Containers:     []corev1.Container{{Name: "mon"}},
			},
		}
	}
	scheduling := newPod("rook-ceph-mon-a", nil)
	crashing := newPod("rook-ceph-osd-0", []corev1.ContainerStatus{{Name: "activate"}})

	var mu sync.Mutex
	var read []string
	readLogs := func(_ context.Context, ns, pod, container string, wm watermark, _ int) ([]*pb.LogEntry, watermark, int, time.Time, error) {
		mu.Lock()
		read = append(read, ns+"/"+pod+"/"+container)
		mu.Unlock()
		return nil, wm, 0, time.Time{}, nil
	}

	s := NewService(slog.New(slog.NewTextHandler(io.Discard, nil)), config.LogsConfig{},
		fake.NewSimpleClientset(scheduling, crashing), func() []string { return []string{"rook-ceph"} },
		nil)
	t.Cleanup(s.pods.stop)
	s.readLogs = readLogs
	s.tick(context.Background())

	assert.ElementsMatch(t, []string{
		"rook-ceph/rook-ceph-osd-0/activate", // init container of the stuck pod
		"rook-ceph/rook-ceph-osd-0/mon",
	}, read, "only the Pending pod with started init containers is read, init containers included")
}

func TestService_tick_BudgetExhausted(t *testing.T) {

	var calls atomic.Int32
	readLogs := func(context.Context, string, string, string, watermark, int) ([]*pb.LogEntry, watermark, int, time.Time, error) {
		calls.Add(1)
		// Consume the whole budget without producing entries (no ship path).
		return nil, watermark{ts: time.Now()}, 100, time.Time{}, nil
	}
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "rook-ceph-mon-a", Namespace: "rook-ceph", Labels: map[string]string{"rook_cluster": "c"}},
		Status:     corev1.PodStatus{Phase: corev1.PodRunning},
		Spec: corev1.PodSpec{Containers: []corev1.Container{
			{Name: "mon"}, {Name: "sidecar"},
		}},
	}
	s := NewService(slog.New(slog.NewTextHandler(io.Discard, nil)), config.LogsConfig{MaxBatchBytes: 50},
		fake.NewSimpleClientset(pod), func() []string { return []string{"rook-ceph"} },
		nil)
	t.Cleanup(s.pods.stop)
	s.readLogs = readLogs
	s.tick(context.Background())
	if calls.Load() != 1 {
		t.Fatalf("expected budget gate to skip second container, calls=%d", calls.Load())
	}
}

// Spec: docs/specs/agent-log-access.md criterion 21 (a failed read commits
// nothing). A log read that fails, opening the stream or midway through it,
// returns no lines and leaves the watermark where it was.
func TestReadSince_StreamOpenError(t *testing.T) {
	s := NewService(slog.New(slog.NewTextHandler(io.Discard, nil)), config.LogsConfig{},
		fake.NewSimpleClientset(), func() []string { return nil }, nil)
	s.openLogs = func(context.Context, string, string, *corev1.PodLogOptions) (io.ReadCloser, error) {
		return nil, errors.New("stream open failed")
	}
	wm := watermark{ts: time.Now()}
	entries, got, used, _, err := s.readSince(context.Background(), "ns", "pod", "c", wm, 100)
	require.ErrorContains(t, err, "stream open failed")
	assert.Nil(t, entries)
	assert.Zero(t, used)
	assert.Equal(t, wm, got)
}

func TestReadSince_ReadAllError(t *testing.T) {
	wm := watermark{ts: time.Now().Add(-time.Hour)}
	line := wm.ts.Add(time.Second).UTC().Format(time.RFC3339Nano) + " a line read before the stream broke\n"
	s := NewService(slog.New(slog.NewTextHandler(io.Discard, nil)), config.LogsConfig{},
		fake.NewSimpleClientset(), func() []string { return nil }, nil)
	s.openLogs = func(context.Context, string, string, *corev1.PodLogOptions) (io.ReadCloser, error) {
		return io.NopCloser(io.MultiReader(strings.NewReader(line), &errReadCloser{err: errors.New("read failed")})), nil
	}
	entries, got, used, _, err := s.readSince(context.Background(), "ns", "pod", "c", wm, 100)
	require.ErrorContains(t, err, "read failed")
	assert.Nil(t, entries, "the lines read before the failure are not returned")
	assert.Zero(t, used)
	assert.Equal(t, wm, got)
}

type errReadCloser struct{ err error }

func (e errReadCloser) Read([]byte) (int, error) { return 0, e.err }

func (e errReadCloser) Close() error { return nil }
