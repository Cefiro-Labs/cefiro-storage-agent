package logtail

import (
	"context"
	"errors"
	"fmt"
	"strings"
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
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/kubernetes/fake"
)

// Spec: docs/specs/agent-metrics.md criterion 7 and Drop sites (logtail,
// capacity_policy_rejected); docs/specs/agent-log-access.md criterion 21.
// While the subscription excludes logs every batch is rejected: each one
// counts, the warning comes at most once a minute, and logtail pauses for a
// minute instead of reading and shipping a full budget every tick. The
// rejected batch still advances its watermarks.
func TestShipCapacityRejectionWarnsOncePerMinuteAndPauses(t *testing.T) {
	withFreshDropLog(t, func(t *testing.T) {
		counter := metrics.DropCounter(metrics.DropLogtail, "capacity_policy_rejected")
		logger, rec := recordingLogger()
		client := &fakeAgentCommandClient{shipErr: agentwire.CapacityPolicyRejectedError()}
		s := newTestService(t, fake.NewSimpleClientset(cephPod()), client)
		s.logger = logger
		s.cfg.PollInterval = 10 * time.Second
		reads := 0
		s.readLogs = func(_ context.Context, ns, pod, container string, _ watermark, _ int) ([]*pb.LogEntry, watermark, int, time.Time, error) {
			reads++
			now := time.Now()
			return []*pb.LogEntry{{Namespace: ns, Pod: pod, Container: container, TimestampNanos: now.UnixNano(), Line: "x"}},
				watermark{ts: now, lineAtTS: 1}, 1, time.Time{}, nil
		}
		before := testutil.ToFloat64(counter)

		for range 18 { // three minutes of 10 s ticks
			s.tick(context.Background())
			time.Sleep(10 * time.Second)
		}
		assert.Equal(t, 3, client.shipN, "one rejected batch a minute, not one per tick")
		assert.Equal(t, 3, reads, "a paused tick reads nothing")
		assert.Equal(t, before+3, testutil.ToFloat64(counter))
		assert.Len(t, rec.warnings("subscription excludes"), 3, "one warning a minute")
		_, advanced := watermarkOf(s, monKey)
		assert.True(t, advanced, "a rejected batch is a terminal disposition: its watermark advances")

		// Rejections inside one minute: every batch counts, one warning, the
		// rest at Debug.
		for range 3 {
			require.NoError(t, s.ship(context.Background(), []*pb.LogEntry{{Line: "x"}}))
		}
		assert.Equal(t, before+6, testutil.ToFloat64(counter))
		assert.Len(t, rec.warnings("subscription excludes"), 4)
		debug := rec.records("DEBUG", "subscription excludes")
		require.Len(t, debug, 2)
		assert.Contains(t, debug[0], "entries=1")
	})
}

// Spec: docs/specs/agent-log-access.md criterion 20. A read the API server
// refuses (403: a trimmed ClusterRole, rbac.create=false) is logged at Warn,
// naming the namespace and the reason, at most once a minute per namespace
// and reason; another failure warns the same way under its own reason, and a
// pod that is gone or a container not started yet stays at Debug. A read the
// tick's collection budget cut short after earlier reads of the tick stays at
// Debug; the tick's first read cut by it warns as a timeout.
func TestReadForbiddenLogsWarn(t *testing.T) {
	t.Run("collection budget", func(t *testing.T) {
		testReadCutByCollectionBudget(t)
	})

	logger, rec := recordingLogger()
	first := cephPod()
	first.Spec.Containers = []corev1.Container{{Name: "mon"}, {Name: "log-collector"}, {Name: "gone"}, {Name: "waiting"}, {Name: "kubelet-down"}}
	second := cephPod()
	second.Namespace, second.Name = "rook-ceph-b", "rook-ceph-mon-b"
	s := newTestService(t, fake.NewSimpleClientset(first, second), &fakeAgentCommandClient{})
	s.logger = logger
	s.namespaces = func() []string { return []string{"rook-ceph", "rook-ceph-b"} }
	now := time.Now()
	s.clock = func() time.Time { return now }
	forbidden := apierrors.NewForbidden(schema.GroupResource{Resource: "pods/log"}, "rook-ceph-mon-a", errors.New(`User "system:serviceaccount:cefiro-storage-agent:cefiro-storage-agent" cannot get resource "pods/log"`))
	failures := map[string]error{
		"mon":           forbidden,
		"log-collector": forbidden,
		"gone":          apierrors.NewNotFound(schema.GroupResource{Resource: "pods"}, "rook-ceph-mon-a"),
		"waiting":       apierrors.NewBadRequest(`container "waiting" in pod "rook-ceph-mon-a" is waiting to start: PodInitializing`),
		"kubelet-down":  apierrors.NewServiceUnavailable("the kubelet is not answering"),
	}
	s.readLogs = func(_ context.Context, ns, pod, container string, wm watermark, _ int) ([]*pb.LogEntry, watermark, int, time.Time, error) {
		return nil, wm, 0, time.Time{}, failures[container]
	}
	warned := func(namespace, reason string) int {
		n := 0
		for _, line := range rec.warnings("pod log read failed") {
			if strings.Contains(line, "namespace="+namespace+" ") && strings.Contains(line, "reason="+reason+" ") {
				n++
			}
		}
		return n
	}

	s.tick(context.Background())
	assert.Equal(t, 1, warned("rook-ceph", "forbidden"), "two refused containers, one warning for the namespace")
	assert.Equal(t, 1, warned("rook-ceph-b", "forbidden"))
	assert.Equal(t, 1, warned("rook-ceph", "server_error"))
	assert.Len(t, rec.warnings("pod log read failed"), 3, "a gone pod or a container not started yet stays at Debug")

	// The test's one-hour poll interval keeps every failing container due.
	now = now.Add(30 * time.Second)
	s.tick(context.Background())
	assert.Len(t, rec.warnings("pod log read failed"), 3, "at most once a minute")

	now = now.Add(31 * time.Second)
	s.tick(context.Background())
	assert.Equal(t, 2, warned("rook-ceph", "forbidden"), "warned again once a minute passed")
	assert.Equal(t, 2, warned("rook-ceph-b", "forbidden"))
	assert.Equal(t, 2, warned("rook-ceph", "server_error"))
}

// testReadCutByCollectionBudget reads a pod whose slow wave takes most of the
// tick's collection budget before its lines come back, and whose "b-cut"
// container's read then runs into the budget: that read is routine. A pod with
// only "b-cut" has its first read cut by the budget: a slow read, warned as a
// timeout.
func testReadCutByCollectionBudget(t *testing.T) {
	afterWave := make([]string, 0, logPollWorkers+1)
	for i := range logPollWorkers {
		afterWave = append(afterWave, fmt.Sprintf("a-slow-%02d", i))
	}
	afterWave = append(afterWave, "b-cut")
	for name, tc := range map[string]struct {
		containers []string
		warned     int
	}{
		"after an earlier read": {afterWave, 0},
		"the tick's first read": {[]string{"b-cut"}, 1},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				logger, rec := recordingLogger()
				pod := cephPod()
				pod.Spec.Containers = nil
				for _, c := range tc.containers {
					pod.Spec.Containers = append(pod.Spec.Containers, corev1.Container{Name: c})
				}
				s := newTestService(t, fake.NewSimpleClientset(pod), &fakeAgentCommandClient{})
				s.logger = logger
				var reads atomic.Int32
				s.readLogs = func(ctx context.Context, _, _, container string, wm watermark, _ int) ([]*pb.LogEntry, watermark, int, time.Time, error) {
					reads.Add(1)
					if strings.HasPrefix(container, "a-slow-") {
						// Complete just before the collection deadline so b-cut
						// starts after an earlier read and gets cut by the
						// collection budget rather than its per-container bound.
						time.Sleep(s.budgets.collection - time.Second)
						return nil, wm, 0, time.Time{}, nil
					}
					<-ctx.Done()
					return nil, wm, 0, time.Time{}, ctx.Err()
				}
				s.tick(context.Background())
				require.EqualValues(t, len(tc.containers), reads.Load(), "every container was read")
				warnings := rec.records("WARN", "pod log read failed")
				require.Len(t, warnings, tc.warned)
				if tc.warned > 0 {
					assert.Contains(t, warnings[0], "reason=timeout")
				} else {
					assert.Len(t, rec.records("DEBUG", "read failed"), 1)
				}
			})
		})
	}
}
