package ceph

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metrics"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
)

// gatedStatusClient counts the collects that reached Ceph (one `status` read
// each) and, with release set, holds the first one until release is closed.
type gatedStatusClient struct {
	*mockCephClient
	collects atomic.Int32
	entered  chan struct{}
	release  chan struct{}
}

func (c *gatedStatusClient) MonCommand(ctx context.Context, args []byte) ([]byte, string, error) {
	var req map[string]any
	if json.Unmarshal(args, &req) == nil && req["prefix"] == "status" {
		if c.collects.Add(1) == 1 && c.release != nil {
			c.entered <- struct{}{}
			select {
			case <-c.release:
			case <-ctx.Done():
				return nil, "", ctx.Err()
			}
		}
	}
	return c.mockCephClient.MonCommand(ctx, args)
}

// nudgeLoop is a manager with usable material for one namespace, a collector
// on client, and an automatic collector whose run loop consumes the manager's
// nudges once started. Meant for a synctest bubble.
type nudgeLoop struct {
	mgr    *CephConnManager
	auto   *CephAutoCollector
	cancel context.CancelFunc
	ran    chan struct{}
}

func newNudgeLoop(t *testing.T, ns string, client *gatedStatusClient) *nudgeLoop {
	t.Helper()
	deps := newTestDependencies()
	info := readyConnInfo(ns)
	client.mockCephClient = newMockCephClient(info).withDefaultCollectResponses()
	deps.clientFactory = func(CephConnInfo) CephClient { return client }
	mgr := mgrWithConnInfoDeps(deps, info)
	mgr.logger = quietLogger()
	collector := collectorFor(mgr, quietLogger(), time.Minute)
	t.Cleanup(func() { _ = collector.CloseConnections(context.Background()) })
	return &nudgeLoop{mgr: mgr, auto: NewCephAutoCollector(mgr, collector, quietLogger(), time.Hour, 4096)}
}

// coalescedNudges counts the nudges m coalesced from now on, by its Debug
// line: the update_coalesced counter is process-wide, and a manager another
// test left behind can add to it at any time.
func coalescedNudges(m *CephConnManager) func() int {
	var logs safeBuffer
	m.logger = slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	return func() int { return strings.Count(logs.String(), "nudge coalesced") }
}

// safeBuffer is a bytes.Buffer that loggers on several goroutines can share.
type safeBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *safeBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *safeBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func (l *nudgeLoop) start() {
	ctx, cancel := context.WithCancel(context.Background())
	l.cancel, l.ran = cancel, make(chan struct{})
	l.auto.updates = l.mgr.Updates()
	go func() {
		defer close(l.ran)
		l.auto.run(ctx)
	}()
}

func (l *nudgeLoop) stop() {
	l.cancel()
	<-l.ran
}

// Criterion 14 (ceph-connection-and-collection): nudges coalesce per
// namespace. However many nudges a namespace gets before the collector takes
// it, it is collected once, and every nudge for a namespace already pending is
// counted as coalesced.
func TestNotifyCoalescesPerNamespace(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const ns = "rook-ceph"
		client := &gatedStatusClient{}
		loop := newNudgeLoop(t, ns, client)
		coalesced := coalescedNudges(loop.mgr)
		counter := metrics.DropCounter(metrics.DropCeph, "update_coalesced")
		before := testutil.ToFloat64(counter)
		for range 100 {
			loop.mgr.notifyUpdate(ns)
		}
		require.Equal(t, 99, coalesced(), "each nudge for a pending namespace is coalesced")
		require.GreaterOrEqual(t, testutil.ToFloat64(counter), before+99, "and counted")
		loop.start()
		defer loop.stop()
		synctest.Wait()
		require.EqualValues(t, 1, client.collects.Load(), "100 nudges, one collect")
	})
}

// Criterion 14: a nudge that arrives while its namespace is being collected
// makes it pending again, so exactly one more collect follows, however many
// such nudges there were; a nudge after that is a new one. Nudges for other
// namespaces are not coalesced into it.
func TestNudgeDuringCollectRunsOnceMore(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const ns = "rook-ceph"
		client := &gatedStatusClient{entered: make(chan struct{}, 1), release: make(chan struct{})}
		loop := newNudgeLoop(t, ns, client)
		loop.start()
		defer loop.stop()
		loop.mgr.notifyUpdate(ns)
		<-client.entered
		for range 5 {
			loop.mgr.notifyUpdate(ns)
		}
		loop.mgr.notifyUpdate("other")
		close(client.release)
		synctest.Wait()
		require.EqualValues(t, 2, client.collects.Load(), "the nudges during the collect add exactly one more")
		loop.mgr.notifyUpdate(ns)
		synctest.Wait()
		require.EqualValues(t, 3, client.collects.Load(), "a nudge after the collects is a new one")
	})
}

// Criterion 3: the Pod watch, which only nudges, starts from the current
// state instead of replaying every daemon Pod on each (re)connect; the Secret
// and ConfigMap watches replay, since the replay seeds the connection
// material, and so does the CephCluster watch, whose replay is the presence.
func TestPodWatchStartsFromNow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rm := newPresenceRM()
		rm.live["rook-ceph"] = map[string]bool{"uid-1": true}
		mgr := newTestConnManager(newTestDependencies(), rm, quietLogger())
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		require.NoError(t, mgr.Start(ctx))
		defer func() { require.NoError(t, mgr.Stop(context.Background())) }()
		synctest.Wait()

		rm.mu.Lock()
		watches := slices.Clone(rm.watches)
		rm.mu.Unlock()
		fromNow := map[string]bool{}
		for _, w := range watches {
			fromNow[w.kind] = w.opts.StartFromNow
		}
		require.Equal(t, map[string]bool{"CephCluster": false, "Secret": false, "ConfigMap": false, "Pod": true}, fromNow)
	})
}

// Spec: ceph-connection-and-collection criterion 31. CollectNow nudges each
// collectable namespace.
func TestCollectNowNudgesEveryCollectableNamespace(t *testing.T) {
	mgr := mgrWithConnInfoDeps(newTestDependencies(), readyConnInfo("a"))
	b := readyConnInfo("b")
	mgr.mu.Lock()
	mgr.conns[b.Namespace] = &b
	mgr.mu.Unlock()
	auto := NewCephAutoCollector(mgr, collectorFor(mgr, quietLogger(), time.Minute), quietLogger(), time.Hour, 1)
	auto.CollectNow()
	require.ElementsMatch(t, []string{"a", "b"}, mgr.takeUpdates())
}
