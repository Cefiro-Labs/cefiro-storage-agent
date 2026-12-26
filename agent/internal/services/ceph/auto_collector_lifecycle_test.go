package ceph

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestCephAutoCollector_LifecycleAndCollect(t *testing.T) {
	deps := newTestDependencies()

	info := readyConnInfo("rook-ceph")
	mock := newMockCephClient(info).withDefaultCollectResponses()
	mock.monByPrefix["status"] = []byte(`{"health":"HEALTH_OK"}`)
	deps.clientFactory = func(ci CephConnInfo) CephClient { return mock }

	mgr := mgrWithConnInfoDeps(deps, info)
	collector := collectorFor(mgr, slog.New(slog.NewTextHandler(io.Discard, nil)), time.Minute)
	ac := NewCephAutoCollector(mgr, collector, nil, 30*time.Second, 8)
	ac.ForceFullRescan()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := ac.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if ac.Changes() == nil {
		t.Fatal("Changes channel nil")
	}

	// Trigger via namespace update.
	mgr.notifyUpdate("rook-ceph")

	select {
	case change := <-ac.Changes():
		if change.Namespace != "rook-ceph" {
			t.Fatalf("namespace: %q", change.Namespace)
		}
		if change.ChangeType != "UPDATED" {
			t.Fatalf("change type: %q", change.ChangeType)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timeout waiting for resource change")
	}

	if err := ac.Stop(context.Background()); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	if err := ac.Stop(context.Background()); err != nil {
		t.Fatalf("second Stop: %v", err)
	}
}

func TestCephAutoCollector_CollectNamespace_FullScan(t *testing.T) {
	deps := newTestDependencies()

	info := readyConnInfo("rook-ceph")
	mock := newMockCephClient(info).withDefaultCollectResponses()
	deps.clientFactory = func(ci CephConnInfo) CephClient { return mock }

	mgr := mgrWithConnInfoDeps(deps, info)
	stateCol := collectorFor(mgr, nil, time.Minute)
	ac := NewCephAutoCollector(mgr, stateCol, nil, time.Minute, 32)
	ac.fullScanInterval = time.Millisecond

	if !ac.collectNamespace(context.Background(), "rook-ceph") {
		t.Fatal("expected full scan to complete")
	}
	if ac.namespaces["rook-ceph"].lastFullScan.IsZero() {
		t.Fatal("a completed full scan must stamp the namespace's full-scan window")
	}
}

func TestCephAutoCollector_PruneStaleNamespaces(t *testing.T) {
	ac := NewCephAutoCollector(nil, nil, nil, time.Minute, 8)
	gone := ac.state("gone")
	gone.digests["osd_dump"] = "abc"
	gone.lastFullScan = time.Now()
	ac.state("live").digests["osd_dump"] = "def"

	ac.pruneStaleNamespaces(context.Background(), []string{"live"})
	if _, ok := ac.namespaces["gone"]; ok {
		t.Fatal("stale namespace state not pruned")
	}
	if _, ok := ac.namespaces["live"]; !ok {
		t.Fatal("live namespace should remain")
	}
}

// Criterion 15 (ceph-connection-and-collection): a forced resync is owed per namespace.
// A sibling that cannot complete (mons unreachable) keeps owing its own, and
// no longer drags the healthy namespace into a full scan on every tick (a
// collector-wide flag re-emitted every resource and PG part every 30 s).
func TestForcedResyncIsPerNamespace(t *testing.T) {
	deps := newTestDependencies()
	okInfo := readyConnInfo("rook-ceph")
	badInfo := readyConnInfo("rook-b")
	okMock := newMockCephClient(okInfo).withDefaultCollectResponses()
	badMock := newMockCephClient(badInfo).withDefaultCollectResponses()
	badMock.connectErr = errors.New("mon unreachable")
	deps.clientFactory = func(ci CephConnInfo) CephClient {
		if ci.Namespace == "rook-b" {
			return badMock
		}
		return okMock
	}
	mgr := mgrWithConnInfoDeps(deps, okInfo)
	second := badInfo
	mgr.mu.Lock()
	mgr.conns["rook-b"] = &second
	mgr.mu.Unlock()
	ctx := context.Background()
	stateCol := collectorFor(mgr, quietLogger(), time.Minute)
	defer stateCol.CloseConnections(ctx)
	ac := NewCephAutoCollector(mgr, stateCol, quietLogger(), time.Minute, 512)
	ac.ForceFullRescan()

	ac.collectAll(ctx)
	first := drainChanges(ac)
	require.NotEmpty(t, first)
	require.NotZero(t, ac.state("rook-ceph").lastFullScan, "the healthy namespace completes its full scan")
	require.False(t, ac.resyncOwed("rook-ceph"))
	require.True(t, ac.resyncOwed("rook-b"), "one namespace completing must not settle the resync its sibling owes")

	ac.collectAll(ctx)
	for _, ch := range drainChanges(ac) {
		require.Equal(t, "rook-ceph", ch.Namespace)
		require.Equal(t, "incremental", ch.ScanType, "%s: a failing sibling must not force the healthy namespace into another full scan", ch.Resource)
	}
	require.True(t, ac.resyncOwed("rook-b"))

	// Once the sibling recovers, a nudge-driven collect honours its pending resync.
	badMock.connectErr = nil
	require.True(t, ac.collectNamespace(ctx, "rook-b"))
	require.False(t, ac.resyncOwed("rook-b"))
	require.NotEmpty(t, drainChanges(ac))
	require.NotZero(t, ac.state("rook-b").lastFullScan)

	// A later ForceFullRescan is owed by every namespace again.
	ac.ForceFullRescan()
	require.True(t, ac.resyncOwed("rook-ceph"))
	require.True(t, ac.resyncOwed("rook-b"))
}

// Criterion 15 (ceph-connection-and-collection): the forced resync stays owed per
// namespace until a full scan of that namespace queued every change it built.
// A namespace whose changes the full buffer dropped keeps owing it (and full
// scans again next collect); a sibling whose required read failed but whose
// changes all queued settles its own and is not dragged into another.
func TestForcedResyncStaysPendingPerNamespace(t *testing.T) {
	deps := newTestDependencies()
	dropInfo := readyConnInfo("rook-a")
	partialInfo := readyConnInfo("rook-b")
	partialMock := newMockCephClient(partialInfo).withDefaultCollectResponses()
	partialMock.monErrByPrefix["df"] = errors.New("(13) Permission denied")
	deps.clientFactory = func(ci CephConnInfo) CephClient {
		if ci.Namespace == "rook-b" {
			return partialMock
		}
		return newMockCephClient(ci).withDefaultCollectResponses()
	}
	mgr := mgrWithConnInfoDeps(deps, dropInfo)
	mgr.mu.Lock()
	mgr.conns["rook-b"] = &partialInfo
	mgr.mu.Unlock()
	ctx := context.Background()
	stateCol := collectorFor(mgr, quietLogger(), time.Minute)
	defer stateCol.CloseConnections(ctx)
	ac := NewCephAutoCollector(mgr, stateCol, quietLogger(), time.Minute, 512)
	ac.changeSendTimeout = 10 * time.Millisecond
	ac.ForceFullRescan()

	for range cap(ac.changes) {
		ac.changes <- CephResourceChange{}
	}
	require.False(t, ac.collectNamespace(ctx, "rook-a"), "a full buffer dropped its changes")
	drainChanges(ac)
	require.True(t, ac.resyncOwed("rook-a"))
	require.Zero(t, ac.state("rook-a").lastFullScan)

	require.True(t, ac.collectNamespace(ctx, "rook-b"), "a partial scan whose changes all queued ships")
	drainChanges(ac)
	require.False(t, ac.resyncOwed("rook-b"))
	require.True(t, ac.resyncOwed("rook-a"), "a sibling settling its resync does not settle this one")

	require.True(t, ac.collectNamespace(ctx, "rook-a"), "the namespace that dropped full-scans again")
	require.NotEmpty(t, drainChanges(ac))
	require.NotZero(t, ac.state("rook-a").lastFullScan)
	require.False(t, ac.resyncOwed("rook-a"))
	require.False(t, ac.collectNamespace(ctx, "rook-b"))
	require.Empty(t, drainChanges(ac), "the partial namespace is not dragged into another full scan")
}

// Criterion 15 (ceph-connection-and-collection): a namespace that hosts a CephCluster but
// lacks mon hosts, a user or a key is skipped by the periodic collect, so it
// neither fails a cycle nor logs a collection error every interval (a nudged
// collect of it still fails, criterion 5). Readiness and logtail still see it
// through Namespaces().
func TestCollectableNamespacesNeedCompleteMaterial(t *testing.T) {
	var logs bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logs, &slog.HandlerOptions{Level: slog.LevelWarn}))
	deps := newTestDependencies()
	deps.clientFactory = func(ci CephConnInfo) CephClient { return newMockCephClient(ci).withDefaultCollectResponses() }
	ready := readyConnInfo("ready")
	nameOnly := CephConnInfo{Namespace: "name-only", ClusterName: "rook-ceph"}
	noCreds := readyConnInfo("no-creds")
	noCreds.Username, noCreds.SecretKey = "", ""
	noKey := readyConnInfo("no-key")
	noKey.SecretKey = ""
	noHosts := readyConnInfo("no-hosts")
	noHosts.MonHosts = nil
	mgr := mgrWithConnInfoDeps(deps, ready)
	mgr.mu.Lock()
	for _, info := range []CephConnInfo{nameOnly, noCreds, noKey, noHosts} {
		mgr.conns[info.Namespace] = &info
	}
	mgr.mu.Unlock()

	require.ElementsMatch(t, []string{"ready", "name-only", "no-creds", "no-key", "no-hosts"}, mgr.Namespaces())
	require.Equal(t, []string{"ready"}, mgr.CollectableNamespaces())

	ctx := context.Background()
	stateCol := collectorFor(mgr, logger, time.Minute)
	defer stateCol.CloseConnections(ctx)
	ac := NewCephAutoCollector(mgr, stateCol, logger, time.Minute, 512)
	stopDrain := drainAutoCollectorChanges(ac)
	defer stopDrain()
	ac.ForceFullRescan()
	ac.collectAll(ctx)
	require.NotContains(t, logs.String(), "no Ceph connection material", "an incomplete namespace is skipped, not collected and failed")
	require.False(t, ac.resyncOwed("ready"))
}

// No namespaces yet (the manager has not resolved any connection material):
// the reconnect-adjacent tick must not eat the intent for a namespace that
// appears later.
func TestCephAutoCollector_CollectAll_ForceFullSurvivesEmptyNamespaceList(t *testing.T) {
	deps := newTestDependencies()

	mgr := newTestConnManager(deps, nil, nil)
	ac := NewCephAutoCollector(mgr, collectorFor(mgr, nil, time.Minute), nil, time.Minute, 8)
	ac.ForceFullRescan()

	ac.collectAll(context.Background())
	if !ac.resyncOwed("rook-ceph") {
		t.Fatal("a namespace that appears later still owes the forced resync")
	}
}

func TestCephAutoCollector_SkipsEmptyPayload(t *testing.T) {
	deps := newTestDependencies()

	info := readyConnInfo("rook-ceph")
	mock := newMockCephClient(info).withDefaultCollectResponses()
	mock.monByPrefix["pg dump_stuck"] = nil
	deps.clientFactory = func(ci CephConnInfo) CephClient { return mock }

	mgr := mgrWithConnInfoDeps(deps, info)
	stateCol := collectorFor(mgr, nil, time.Minute)
	ac := NewCephAutoCollector(mgr, stateCol, nil, time.Minute, 64)

	ac.collectNamespace(context.Background(), "rook-ceph")

	// A resource with nothing to publish is neither emitted nor digested; the
	// others of the same collect are.
	emitted := map[string]bool{}
	for _, change := range drainChanges(ac) {
		emitted[change.Resource] = true
	}
	require.NotEmpty(t, emitted, "the collect published its other resources")
	require.False(t, emitted["pg_dump_stuck"], "an empty payload is not a change")
	require.NotContains(t, ac.namespaces["rook-ceph"].digests, "pg_dump_stuck")
}
