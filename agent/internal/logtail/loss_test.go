package logtail

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metrics"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/agentwire"
	pb "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
)

// freshDropLogHours counts the bubbles withFreshDropLog started in this
// process.
var freshDropLogHours atomic.Int64

// withFreshDropLog runs f in a synctest bubble whose clock is past the real
// time and an hour past every earlier such bubble, so metrics.CountDrop, whose
// once-a-minute log is process-wide, asks f's first drop of each reason to be
// logged whatever earlier tests counted, also on a repeated run in the same
// process (go test -count=N).
func withFreshDropLog(t *testing.T, f func(t *testing.T)) {
	realNow := time.Now()
	ahead := time.Duration(freshDropLogHours.Add(1)) * time.Hour
	synctest.Test(t, func(t *testing.T) {
		time.Sleep(time.Until(realNow) + ahead)
		f(t)
	})
}

// logRecorder keeps the records of a text slog handler.
type logRecorder struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (r *logRecorder) Write(p []byte) (int, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.buf.Write(p)
}

// records returns the records of level (DEBUG, INFO, WARN) whose message
// contains msg.
func (r *logRecorder) records(level, msg string) []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []string
	for _, line := range strings.Split(r.buf.String(), "\n") {
		if strings.Contains(line, "level="+level+" ") && strings.Contains(line, msg) {
			out = append(out, line)
		}
	}
	return out
}

// warnings returns the Warn records whose message contains msg.
func (r *logRecorder) warnings(msg string) []string {
	return r.records("WARN", msg)
}

func recordingLogger() (*slog.Logger, *logRecorder) {
	rec := &logRecorder{}
	return slog.New(slog.NewTextHandler(rec, &slog.HandlerOptions{Level: slog.LevelDebug})), rec
}

// kubeletFile is the current log file of one container as the kubelet serves
// it: pods/log without follow returns only this file, from SinceTime on.
type kubeletFile struct {
	mu    sync.Mutex
	lines []time.Time
}

func (f *kubeletFile) set(lines []time.Time) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.lines = lines
}

func (f *kubeletFile) open(_ context.Context, _, _ string, opts *corev1.PodLogOptions) (io.ReadCloser, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out strings.Builder
	for _, ts := range f.lines {
		if opts.SinceTime == nil || !ts.Before(opts.SinceTime.Time) {
			// 57 bytes of text: an entry consumes 100 bytes of budget.
			fmt.Fprintf(&out, "%s %-57s\n", ts.Format(time.RFC3339Nano), "line-"+ts.Format("05.000"))
		}
	}
	return io.NopCloser(strings.NewReader(out.String())), nil
}

// lossShipClient records the shipped timestamps and fails, or refuses the
// batch as the subscription would, when told to.
type lossShipClient struct {
	fakeAgentCommandClient
	mu           sync.Mutex
	fail, reject bool
	shipped      []time.Time
}

func (c *lossShipClient) ShipLogs(_ context.Context, in *pb.LogBatch, _ ...grpc.CallOption) (*pb.ShipLogsAck, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.fail {
		return nil, errors.New("api unavailable")
	}
	if c.reject {
		return nil, agentwire.CapacityPolicyRejectedError()
	}
	for _, e := range in.Entries {
		c.shipped = append(c.shipped, time.Unix(0, e.TimestampNanos).UTC())
	}
	return &pb.ShipLogsAck{}, nil
}

// lossService reads one running mon container that predates the agent, four
// 100-byte lines per tick (a 450-byte budget leaves the fifth unread).
func lossService(t *testing.T, logger *slog.Logger, file *kubeletFile, client *lossShipClient, now time.Time) *Service {
	pod := cephPod()
	old := metav1.NewTime(now.Add(-24 * time.Hour))
	pod.Status.StartTime = &old
	s := newTestService(t, fake.NewSimpleClientset(pod), &fakeAgentCommandClient{})
	s.logger = logger
	s.client = client
	s.cfg.MaxBatchBytes = 450
	s.clock = func() time.Time { return now }
	s.startedAt = now
	s.openLogs = file.open
	return s
}

// linesFrom returns the timestamps of lines first..last (1-based), one second
// apart and after the first-read start (now minus the 1-minute lookback).
func linesFrom(now time.Time, first, last int) []time.Time {
	var out []time.Time
	for i := first; i <= last; i++ {
		out = append(out, now.Add(-50*time.Second+time.Duration(i)*time.Second).UTC())
	}
	return out
}

const monKey = "rook-ceph/rook-ceph-mon-a/mon"

// undeclaredLogtailDrops is the series an undeclared logtail reason maps to; a
// declared reason never moves it.
func undeclaredLogtailDrops() float64 {
	return testutil.ToFloat64(metrics.DropCounter(metrics.DropLogtail, "undeclared reason"))
}

// Spec: docs/specs/agent-log-access.md criterion 19 and the loss invariant;
// docs/specs/agent-metrics.md Drop sites (logtail, rotated_unread). Lines
// known to be in the log after the watermark and not yet shipped (the first
// line a read the budget stopped left unread, also when the lines it took met
// the budget exactly, or the first line of a batch whose ship failed) that a
// later read no longer returns, because the kubelet rotated the file past
// them, are counted once and warned. A read that resumes at them, or a
// rotation while caught up, counts nothing; watermarks and ACKs are unchanged.
func TestRotationPastWatermarkIsCounted(t *testing.T) {
	counter := metrics.DropCounter(metrics.DropLogtail, "rotated_unread")
	other := undeclaredLogtailDrops()
	t.Cleanup(func() { assert.Equal(t, other, undeclaredLogtailDrops(), "rotated_unread is a declared reason") })

	t.Run("budget left lines unread, then the file rotated past them", func(t *testing.T) {
		withFreshDropLog(t, func(t *testing.T) {
			logger, rec := recordingLogger()
			now := time.Now()
			file := &kubeletFile{lines: linesFrom(now, 1, 10)}
			client := &lossShipClient{}
			s := lossService(t, logger, file, client, now)
			before := testutil.ToFloat64(counter)

			s.tick(context.Background())
			require.Equal(t, linesFrom(now, 1, 4), client.shipped, "the budget takes four lines; the fifth is left unread")
			file.set(linesFrom(now, 8, 10)) // lines 5-7 rotated away unread
			s.tick(context.Background())
			assert.Equal(t, before+1, testutil.ToFloat64(counter))
			assert.Equal(t, append(linesFrom(now, 1, 4), linesFrom(now, 8, 10)...), client.shipped, "reading resumes at the new file")
			warnings := rec.warnings("rotated")
			require.Len(t, warnings, 1)
			assert.Contains(t, warnings[0], monKey)
			assert.Contains(t, warnings[0], "gap=3s", "from the first unread line (5) to the first line read (8)")

			s.tick(context.Background())
			assert.Equal(t, before+1, testutil.ToFloat64(counter), "counted once")

			// A second loss inside the minute counts and logs at Debug.
			file.set(linesFrom(now, 8, 20))
			s.tick(context.Background()) // lines 11-14; 15 left unread
			file.set(linesFrom(now, 18, 20))
			s.tick(context.Background())
			assert.Equal(t, before+2, testutil.ToFloat64(counter))
			assert.Len(t, rec.warnings("rotated"), 1, "one warning a minute")
			debug := rec.records("DEBUG", "rotated")
			require.Len(t, debug, 1, "the rest at Debug")
			assert.Contains(t, debug[0], monKey)
			assert.Contains(t, debug[0], "gap=3s", "from the first unread line (15) to the first line read (18)")
		})
	})

	t.Run("a read that met the budget exactly, then the file rotated past the next line", func(t *testing.T) {
		now := time.Now()
		file := &kubeletFile{lines: linesFrom(now, 1, 10)}
		client := &lossShipClient{}
		s := lossService(t, slog.New(slog.DiscardHandler), file, client, now)
		s.cfg.MaxBatchBytes = 400 // four 100-byte lines fill it exactly
		before := testutil.ToFloat64(counter)

		s.tick(context.Background())
		require.Equal(t, linesFrom(now, 1, 4), client.shipped)
		file.set(linesFrom(now, 8, 10)) // lines 5-7 rotated away unread
		s.tick(context.Background())
		assert.Equal(t, before+1, testutil.ToFloat64(counter))
		assert.Equal(t, append(linesFrom(now, 1, 4), linesFrom(now, 8, 10)...), client.shipped)
	})

	t.Run("a read that met the budget exactly, no rotation", func(t *testing.T) {
		now := time.Now()
		file := &kubeletFile{lines: linesFrom(now, 1, 10)}
		client := &lossShipClient{}
		s := lossService(t, slog.New(slog.DiscardHandler), file, client, now)
		s.cfg.MaxBatchBytes = 400
		before := testutil.ToFloat64(counter)
		for range 4 {
			s.tick(context.Background())
		}
		assert.Equal(t, before, testutil.ToFloat64(counter))
		assert.Equal(t, linesFrom(now, 1, 10), client.shipped)
	})

	t.Run("a read that met the budget exactly marks the next line a read would ship", func(t *testing.T) {
		now := time.Now()
		lines := linesFrom(now, 1, 6)
		var head strings.Builder
		for _, ts := range lines[:4] {
			fmt.Fprintf(&head, "%s %-57s\n", ts.Format(time.RFC3339Nano), "line")
		}
		// A blank line, a line without a timestamp and one older than the
		// last line read ship nothing.
		skipped := fmt.Sprintf("%s \nno timestamp\n%s late\n", lines[4].Format(time.RFC3339Nano), lines[0].Format(time.RFC3339Nano))
		later := fmt.Sprintf("%s line-6\n", lines[5].Format(time.RFC3339Nano))
		for name, tc := range map[string]struct {
			log  string
			want time.Time
		}{
			"a later line":                    {head.String() + skipped + later, lines[5]},
			"the end of the log":              {head.String(), time.Time{}},
			"only lines that ship nothing on": {head.String() + skipped, time.Time{}},
		} {
			t.Run(name, func(t *testing.T) {
				s := lossService(t, slog.New(slog.DiscardHandler), &kubeletFile{}, &lossShipClient{}, now)
				s.openLogs = func(context.Context, string, string, *corev1.PodLogOptions) (io.ReadCloser, error) {
					return io.NopCloser(strings.NewReader(tc.log)), nil
				}
				entries, _, used, unread, err := s.readSince(context.Background(), "rook-ceph", "rook-ceph-mon-a", "mon", watermark{ts: now.Add(-time.Minute)}, 400)
				require.NoError(t, err)
				require.Len(t, entries, 4)
				require.Equal(t, 400, used, "four lines meet the budget exactly")
				assert.True(t, tc.want.Equal(unread), "unread %v, want %v", unread, tc.want)
			})
		}
	})

	t.Run("a failed ship, then the file rotated past its batch", func(t *testing.T) {
		now := time.Now()
		file := &kubeletFile{lines: linesFrom(now, 1, 10)}
		client := &lossShipClient{fail: true}
		s := lossService(t, slog.New(slog.DiscardHandler), file, client, now)
		before := testutil.ToFloat64(counter)

		s.tick(context.Background())
		assert.Empty(t, client.shipped)
		file.set(linesFrom(now, 3, 10)) // lines 1-2 rotated away unshipped
		client.fail = false
		s.tick(context.Background())
		assert.Equal(t, before+1, testutil.ToFloat64(counter))
		assert.Equal(t, linesFrom(now, 3, 6), client.shipped)
	})

	t.Run("the file rotated with nothing left to read", func(t *testing.T) {
		now := time.Now()
		file := &kubeletFile{lines: linesFrom(now, 1, 10)}
		client := &lossShipClient{}
		s := lossService(t, slog.New(slog.DiscardHandler), file, client, now)
		before := testutil.ToFloat64(counter)

		s.tick(context.Background())
		file.set(nil)
		s.tick(context.Background())
		assert.Equal(t, before+1, testutil.ToFloat64(counter))
		file.set(linesFrom(now, 11, 12))
		s.tick(context.Background())
		assert.Equal(t, before+1, testutil.ToFloat64(counter), "new lines after the loss count nothing")
		assert.Equal(t, append(linesFrom(now, 1, 4), linesFrom(now, 11, 12)...), client.shipped)
	})

	t.Run("no rotation: reading resumes at the unread line", func(t *testing.T) {
		now := time.Now()
		file := &kubeletFile{lines: linesFrom(now, 1, 10)}
		client := &lossShipClient{}
		s := lossService(t, slog.New(slog.DiscardHandler), file, client, now)
		before := testutil.ToFloat64(counter)
		for range 4 {
			s.tick(context.Background())
		}
		assert.Equal(t, before, testutil.ToFloat64(counter))
		assert.Equal(t, linesFrom(now, 1, 10), client.shipped)
	})

	t.Run("a failed ship, no rotation", func(t *testing.T) {
		now := time.Now()
		file := &kubeletFile{lines: linesFrom(now, 1, 10)}
		client := &lossShipClient{fail: true}
		s := lossService(t, slog.New(slog.DiscardHandler), file, client, now)
		before := testutil.ToFloat64(counter)
		s.tick(context.Background())
		client.fail = false
		for range 3 {
			s.tick(context.Background())
		}
		assert.Equal(t, before, testutil.ToFloat64(counter))
		assert.Equal(t, linesFrom(now, 1, 10), client.shipped)
	})

	t.Run("a capacity rejection, then the file rotated past the lines left for the budget", func(t *testing.T) {
		// While the subscription excludes logs those lines would be refused
		// too: losing them to rotation during the pause is not rotated_unread.
		now := time.Now()
		file := &kubeletFile{lines: linesFrom(now, 1, 10)}
		client := &lossShipClient{reject: true}
		s := lossService(t, slog.New(slog.DiscardHandler), file, client, now)
		before := testutil.ToFloat64(counter)

		s.tick(context.Background()) // lines 1-4 refused; 5 left unread
		require.True(t, s.pausedUntil.After(time.Now()), "a rejection pauses shipping")
		file.set(linesFrom(now, 8, 10))
		s.pausedUntil = time.Time{} // the pause ends
		client.reject = false
		s.tick(context.Background())
		assert.Equal(t, before, testutil.ToFloat64(counter))
		assert.Equal(t, linesFrom(now, 8, 10), client.shipped)
	})

	t.Run("rotation while caught up", func(t *testing.T) {
		now := time.Now()
		file := &kubeletFile{lines: linesFrom(now, 1, 3)}
		client := &lossShipClient{}
		s := lossService(t, slog.New(slog.DiscardHandler), file, client, now)
		before := testutil.ToFloat64(counter)
		s.tick(context.Background())
		file.set(linesFrom(now, 4, 6)) // the old file ended at the watermark
		s.tick(context.Background())
		assert.Equal(t, before, testutil.ToFloat64(counter))
		assert.Equal(t, linesFrom(now, 1, 6), client.shipped)
	})
}

// Spec: docs/specs/agent-log-access.md criterion 6; docs/specs/agent-metrics.md
// criterion 7 and Drop sites (logtail, outage_gap). A container of a pod older
// than logtail, first seen more than the startup lookback after logtail
// started, is still read from first sight minus the lookback; the lines it
// wrote between logtail's start (or its own first run, when later) and that
// point (or its finish, when earlier) are never read, so it counts once and
// the warning gives the gap. The first such read start is logged once at Info.
// First sight within the lookback, a pod started after logtail, one with no
// start time, and a container that first ran at or after its read start, never
// ran, or finished by the time logtail started (a completed init container,
// restarted or not) count nothing; a restarted container, whose earlier runs
// the status does not date, counts from logtail's start.
func TestOutageGapIsCounted(t *testing.T) {
	counter := metrics.DropCounter(metrics.DropLogtail, "outage_gap")
	other := undeclaredLogtailDrops()
	t.Cleanup(func() { assert.Equal(t, other, undeclaredLogtailDrops(), "outage_gap is a declared reason") })
	started := time.Now().Add(-time.Hour)
	podStartedAt := func(ts *time.Time, statuses ...corev1.ContainerStatus) *corev1.Pod {
		pod := cephPod()
		if ts != nil {
			start := metav1.NewTime(*ts)
			pod.Status.StartTime = &start
		}
		pod.Status.ContainerStatuses = statuses
		return pod
	}
	ranFrom := func(at time.Time, restarts int32) corev1.ContainerStatus {
		return corev1.ContainerStatus{Name: "mon", ContainerID: "containerd://mon-1", RestartCount: restarts,
			State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.NewTime(at)}}}
	}
	finished := func(name string, from, to time.Time, restarts int32) corev1.ContainerStatus {
		return corev1.ContainerStatus{Name: name, ContainerID: "containerd://" + name + "-1", RestartCount: restarts,
			State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{Reason: "Completed",
				StartedAt: metav1.NewTime(from), FinishedAt: metav1.NewTime(to)}}}
	}
	// withInit adds an init container that completed at done to pod.
	withInit := func(pod *corev1.Pod, done time.Time) *corev1.Pod {
		pod.Spec.InitContainers = []corev1.Container{{Name: "chown-container-data-dir"}}
		pod.Status.InitContainerStatuses = []corev1.ContainerStatus{finished("chown-container-data-dir", done.Add(-time.Minute), done, 0)}
		return pod
	}
	run := func(t *testing.T, logger *slog.Logger, pod *corev1.Pod, firstSight time.Time) []time.Time {
		t.Helper()
		s := newTestService(t, fake.NewSimpleClientset(pod), &fakeAgentCommandClient{})
		s.logger = logger
		s.startedAt = started
		now := firstSight
		s.clock = func() time.Time { return now }
		var sinceMu sync.Mutex
		var since []time.Time
		s.openLogs = func(_ context.Context, _, _ string, opts *corev1.PodLogOptions) (io.ReadCloser, error) {
			sinceMu.Lock()
			since = append(since, opts.SinceTime.Time)
			sinceMu.Unlock()
			return io.NopCloser(strings.NewReader("")), nil
		}
		s.tick(context.Background())
		now = now.Add(time.Hour)
		s.tick(context.Background())
		return since
	}
	day, later := started.Add(-24*time.Hour), started.Add(time.Minute)
	pastLookback := started.Add(7 * time.Minute) // read start: logtail's start plus 6 minutes

	t.Run("first sight past the lookback", func(t *testing.T) {
		withFreshDropLog(t, func(t *testing.T) {
			logger, rec := recordingLogger()
			pod := podStartedAt(&day)
			pod.Spec.Containers = []corev1.Container{{Name: "mon"}, {Name: "log-collector"}}
			before := testutil.ToFloat64(counter)
			since := run(t, logger, pod, pastLookback)
			assert.Equal(t, before+2, testutil.ToFloat64(counter), "counted once per container, at first sight")
			require.NotEmpty(t, since)
			for _, s := range since {
				assert.Equal(t, started.Add(6*time.Minute).Truncate(time.Second).UTC(), s.UTC(), "the read start is unchanged: first sight minus the lookback")
			}
			warnings := rec.warnings("outage")
			require.Len(t, warnings, 1, "one warning a minute")
			assert.Contains(t, warnings[0], monKey)
			assert.Contains(t, warnings[0], "gap=6m0s")
			debug := rec.records("DEBUG", "outage")
			require.Len(t, debug, 1, "the rest at Debug")
			assert.Contains(t, debug[0], "rook-ceph/rook-ceph-mon-a/log-collector")
			assert.Contains(t, debug[0], "gap=6m0s")
			infos := rec.records("INFO", "startup lookback")
			require.Len(t, infos, 1, "the read start of containers older than logtail is logged once")
			assert.Contains(t, infos[0], "read_from=")
		})
	})

	t.Run("container first ran after logtail started", func(t *testing.T) {
		withFreshDropLog(t, func(t *testing.T) {
			logger, rec := recordingLogger()
			before := testutil.ToFloat64(counter)
			run(t, logger, podStartedAt(&day, ranFrom(started.Add(2*time.Minute), 0)), pastLookback)
			assert.Equal(t, before+1, testutil.ToFloat64(counter))
			warnings := rec.warnings("outage")
			require.Len(t, warnings, 1)
			assert.Contains(t, warnings[0], "gap=4m0s", "from the container's first run, not logtail's start")
		})
	})

	t.Run("an init container completed before logtail started", func(t *testing.T) {
		withFreshDropLog(t, func(t *testing.T) {
			logger, rec := recordingLogger()
			before := testutil.ToFloat64(counter)
			run(t, logger, withInit(podStartedAt(&day, ranFrom(day, 0)), day.Add(time.Minute)), pastLookback)
			assert.Equal(t, before+1, testutil.ToFloat64(counter), "only the running container lost lines")
			warnings := rec.warnings("outage")
			require.Len(t, warnings, 1)
			assert.Contains(t, warnings[0], monKey, "the warning names the container that lost lines")
			assert.Contains(t, warnings[0], "gap=6m0s")
			assert.Empty(t, rec.records("DEBUG", "outage"))
		})
	})

	t.Run("container finished inside the window", func(t *testing.T) {
		withFreshDropLog(t, func(t *testing.T) {
			logger, rec := recordingLogger()
			before := testutil.ToFloat64(counter)
			run(t, logger, podStartedAt(&day, finished("mon", day, started.Add(2*time.Minute), 0)), pastLookback)
			assert.Equal(t, before+1, testutil.ToFloat64(counter))
			warnings := rec.warnings("outage")
			require.Len(t, warnings, 1)
			assert.Contains(t, warnings[0], "gap=2m0s", "up to the container's finish, not the read start")
		})
	})

	completedPod := withInit(podStartedAt(&day, finished("mon", day, started.Add(-time.Minute), 0)), day.Add(time.Minute))
	completedPod.Status.Phase = corev1.PodSucceeded
	for name, tc := range map[string]struct {
		pod        *corev1.Pod
		firstSight time.Time
		counted    float64
	}{
		"every container completed before logtail started": {completedPod, pastLookback, 0},
		"restarted container finished before logtail started": {
			podStartedAt(&day, finished("mon", day, started.Add(-time.Second), 3)), pastLookback, 0},
		"container finished as logtail started": {
			podStartedAt(&day, finished("mon", day, started, 0)), pastLookback, 0},
		"first sight within the lookback": {podStartedAt(&day), started.Add(30 * time.Second), 0},
		"pod started after logtail":       {podStartedAt(&later), started.Add(time.Hour), 0},
		"pod without a start time":        {podStartedAt(nil), started.Add(time.Hour), 0},
		"container first ran after its read start": {
			podStartedAt(&day, ranFrom(pastLookback.Add(-10*time.Second), 0)), pastLookback, 0},
		"container never ran": {
			podStartedAt(&day, corev1.ContainerStatus{Name: "mon", State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "ContainerCreating"}}}),
			pastLookback, 0},
		"restarted container": {podStartedAt(&day, ranFrom(pastLookback.Add(-10*time.Second), 1)), pastLookback, 1},
	} {
		t.Run(name, func(t *testing.T) {
			before := testutil.ToFloat64(counter)
			run(t, slog.New(slog.DiscardHandler), tc.pod, tc.firstSight)
			assert.Equal(t, before+tc.counted, testutil.ToFloat64(counter))
		})
	}
}
