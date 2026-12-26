package ceph

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/cephcontract"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metrics"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/agentwire"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/pginventory"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func quietLogger() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

// resyncOwed reports whether ns has not yet completed the full scan owed to
// the latest ForceFullRescan.
func (ac *CephAutoCollector) resyncOwed(ns string) bool {
	var resynced uint64
	if st := ac.namespaces[ns]; st != nil {
		resynced = st.resyncedEpoch
	}
	return resynced < ac.forceEpoch.Load()
}

func drainChanges(ac *CephAutoCollector) []CephResourceChange {
	var out []CephResourceChange
	for {
		select {
		case ch := <-ac.changes:
			out = append(out, ch)
		default:
			return out
		}
	}
}

// Criterion 16 (ceph-connection-and-collection): a buffer with room takes every change,
// even when the context the send would wait on has already ended. Before, the
// send raced an already-closed Done channel and dropped changes at random.
func TestEmitResourceChanges_ExpiredCollectCtxStillQueuesWhenBufferHasRoom(t *testing.T) {
	ac := NewCephAutoCollector(nil, nil, quietLogger(), time.Minute, 64)
	expired, cancel := context.WithCancel(context.Background())
	cancel()
	changes := make([]CephResourceChange, 40)
	for i := range changes {
		changes[i] = CephResourceChange{Namespace: "rook-ceph", Resource: fmt.Sprintf("r%d", i), Digest: "d"}
	}
	digests := map[string]string{}
	dropped, pgDropped := ac.emitResourceChanges(expired, "rook-ceph", changes, digests, "full_ceph")
	require.False(t, dropped)
	require.False(t, pgDropped)
	require.Len(t, drainChanges(ac), len(changes))
	require.Len(t, digests, len(changes))

	// A full buffer still waits only a bounded time.
	full := NewCephAutoCollector(nil, nil, quietLogger(), time.Minute, 1)
	full.changeSendTimeout = 10 * time.Millisecond
	dropped, _ = full.emitResourceChanges(context.Background(), "rook-ceph", changes[:2], map[string]string{}, "incremental")
	require.True(t, dropped)
	// And a full buffer does not wait at all once the collector is stopping.
	full.changeSendTimeout = time.Hour
	start := time.Now()
	dropped, _ = full.emitResourceChanges(expired, "rook-ceph", changes[:1], map[string]string{}, "incremental")
	require.True(t, dropped)
	require.Less(t, time.Since(start), time.Second)
}

// loggedFullScanPartial reads, and then clears, what the collector logged
// about the last full scan it completed: whether it was partial.
func loggedFullScanPartial(t *testing.T, log *bytes.Buffer) bool {
	t.Helper()
	var partial *bool
	for _, line := range bytes.Split(log.Bytes(), []byte("\n")) {
		var record struct {
			Msg     string `json:"msg"`
			Partial *bool  `json:"partial"`
		}
		if json.Unmarshal(line, &record) == nil && record.Msg == "completed full ceph scan" {
			partial = record.Partial
		}
	}
	log.Reset()
	require.NotNil(t, partial, "no full scan was logged")
	return *partial
}

// Criterion 15 (ceph-connection-and-collection): a full scan in which a required read
// failed is partial: what was read is emitted, the failed read is not, and the
// scan is logged as partial. An optional read failing does not make it
// partial. Nothing on the wire tells the two apart: no change carries a batch
// marker, and both settle the namespace's forced resync once queued.
func TestFullScanWithFailedRequiredReadIsPartial(t *testing.T) {
	const ns = "rook-ceph"
	collector, manager, _, _, current := newConnCacheHarness(t, ns)
	_, err := collector.Collect(context.Background(), ns)
	require.NoError(t, err)
	(*current).monErrByPrefix["health"] = assert.AnError

	var log bytes.Buffer
	auto := NewCephAutoCollector(manager, collector, slog.New(slog.NewJSONHandler(&log, nil)), time.Minute, 200)
	auto.ForceFullRescan()
	auto.collectAll(context.Background())
	partial := drainChanges(auto)
	require.NotEmpty(t, partial, "the reads that succeeded are still reported")
	for _, ch := range partial {
		require.NotEqual(t, "health_detail", ch.Resource)
	}
	require.True(t, loggedFullScanPartial(t, &log))
	require.False(t, auto.resyncOwed(ns))

	delete((*current).monErrByPrefix, "health")
	auto.ForceFullRescan()
	auto.collectAll(context.Background())
	require.NotEmpty(t, drainChanges(auto))
	require.False(t, loggedFullScanPartial(t, &log))
	require.False(t, auto.resyncOwed(ns))
	require.NotZero(t, auto.state(ns).lastFullScan)

	// An optional read failing never makes the scan partial.
	(*current).monErrByPrefix["balancer status"] = assert.AnError
	auto.ForceFullRescan()
	auto.collectAll(context.Background())
	require.NotEmpty(t, drainChanges(auto))
	require.False(t, loggedFullScanPartial(t, &log))
}

// Criterion 15 (ceph-connection-and-collection): a required read that keeps failing (an
// EACCES `df` for a restricted cephx user, a manager-proxied read with no
// manager) makes every full scan partial, but a partial scan whose changes
// were all queued spends the namespace's full-scan window and settles its
// forced resync. It spent neither, so every 30 s collect re-sent every
// resource and PG part as a full refresh for as long as the read failed.
func TestFullScanWindowSpentDespiteRequiredReadFailure(t *testing.T) {
	const ns = "rook-ceph"
	collector, manager, _, _, current := newConnCacheHarness(t, ns)
	_, err := collector.Collect(context.Background(), ns)
	require.NoError(t, err)
	(*current).monErrByPrefix["df"] = errors.New("(13) Permission denied")

	auto := NewCephAutoCollector(manager, collector, quietLogger(), time.Minute, 200)
	auto.ForceFullRescan()
	auto.collectNamespace(context.Background(), ns)
	partial := drainChanges(auto)
	require.NotEmpty(t, partial)
	for _, ch := range partial {
		require.NotEqual(t, "df_detail", ch.Resource)
	}
	require.NotZero(t, auto.state(ns).lastFullScan, "a partial scan whose changes all queued spends the window")
	require.False(t, auto.resyncOwed(ns), "and settles the forced resync")

	for range 3 {
		auto.collectNamespace(context.Background(), ns)
		require.Empty(t, drainChanges(auto), "a read that keeps failing does not make the next collects re-send everything")
	}

	delete((*current).monErrByPrefix, "df")
	auto.collectNamespace(context.Background(), ns)
	recovered := drainChanges(auto)
	require.Len(t, recovered, 1, "only the recovered read goes out")
	require.Equal(t, "df_detail", recovered[0].Resource)
	require.Equal(t, "incremental", recovered[0].ScanType)
}

// Criterion 16 (ceph-connection-and-collection): a full scan that cannot read a
// resource forgets its digest, and so does any collect that cannot queue a
// resource's change, so the next collect that reads it sends it, unchanged and
// between full scans included: the retry is per resource. Before, an unchanged
// resource waited for the next full scan, past the API's 15-minute freshness
// for the RADOS health sources. A read that fails between full scans missed no
// refresh and forgets nothing: forgetting it made a read that fails every
// other collect resend its unchanged resource on every success.
func TestFailedReadIsReemittedOnNextSuccess(t *testing.T) {
	const ns = "rook-ceph"
	collector, manager, _, _, current := newConnCacheHarness(t, ns)
	_, err := collector.Collect(context.Background(), ns)
	require.NoError(t, err)
	auto := NewCephAutoCollector(manager, collector, quietLogger(), time.Minute, 200)
	auto.collectNamespace(context.Background(), ns)
	first := drainChanges(auto)
	require.NotZero(t, auto.state(ns).lastFullScan)
	failReads := func() {
		(*current).monErrByPrefix["health"] = assert.AnError          // required
		(*current).monErrByPrefix["balancer status"] = assert.AnError // optional
	}
	answerReads := func() {
		delete((*current).monErrByPrefix, "health")
		delete((*current).monErrByPrefix, "balancer status")
	}

	// Between full scans: the reads fail, then answer as before.
	failReads()
	auto.collectNamespace(context.Background(), ns)
	require.Empty(t, drainChanges(auto))
	answerReads()
	auto.collectNamespace(context.Background(), ns)
	require.Empty(t, drainChanges(auto), "a read that failed between full scans missed no refresh: nothing is resent")

	// A full scan in which they fail ships without them and forgets them.
	auto.state(ns).lastFullScan = time.Now().Add(-auto.fullScanInterval)
	failReads()
	auto.collectNamespace(context.Background(), ns)
	for _, ch := range drainChanges(auto) {
		require.NotContains(t, []string{"health_detail", "balancer_status"}, ch.Resource)
	}
	require.False(t, auto.fullScanDue(auto.state(ns)), "the full scan spent its window")
	answerReads()
	auto.collectNamespace(context.Background(), ns)
	var resent []string
	for _, ch := range drainChanges(auto) {
		require.Equal(t, "incremental", ch.ScanType)
		resent = append(resent, ch.Resource)
	}
	require.ElementsMatch(t, []string{"health_detail", "balancer_status"}, resent,
		"each refresh the full scan missed goes out once read again, unchanged; nothing else is re-sent")
	auto.collectNamespace(context.Background(), ns)
	require.Empty(t, drainChanges(auto))

	// A change the full buffer could not take is sent by the next collect,
	// even when the content went back to the one queued before it.
	auto.changeSendTimeout = 10 * time.Millisecond
	for range cap(auto.changes) {
		auto.changes <- CephResourceChange{}
	}
	queued := first[slices.IndexFunc(first, func(ch CephResourceChange) bool { return ch.Resource == "health_detail" })]
	before := (*current).monByPrefix["health"]
	(*current).monByPrefix["health"] = []byte(`{"status":"HEALTH_WARN"}`)
	auto.collectNamespace(context.Background(), ns)
	drainChanges(auto)
	(*current).monByPrefix["health"] = before
	auto.collectNamespace(context.Background(), ns)
	retried := drainChanges(auto)
	require.Len(t, retried, 1, "the dropped change forgot the digest of the change queued before it")
	require.Equal(t, "health_detail", retried[0].Resource)
	require.Equal(t, queued.Digest, retried[0].Digest, "the content queued before the dropped change")
}

// Criterion 22 (ceph-connection-and-collection): a full scan re-emits every resource it
// read, an unchanged one tagged "_refresh"; an incremental collect emits only
// the resources whose digest changed. Every change is UPDATED: a first
// sighting and a change look the same, as they do to the API's processors.
func TestFullScanReemitsUnchangedResources(t *testing.T) {
	const ns = "rook-ceph"
	collector, manager, _, _, current := newConnCacheHarness(t, ns)
	_, err := collector.Collect(context.Background(), ns)
	require.NoError(t, err)
	auto := NewCephAutoCollector(manager, collector, quietLogger(), time.Minute, 200)
	resources := func(changes []CephResourceChange) []string {
		names := make([]string, 0, len(changes))
		for _, ch := range changes {
			require.Equal(t, "UPDATED", ch.ChangeType, ch.Resource)
			names = append(names, ch.Resource)
		}
		return names
	}

	auto.collectNamespace(context.Background(), ns)
	first := drainChanges(auto)
	require.NotEmpty(t, first)
	for _, ch := range first {
		require.Equal(t, "full_ceph", ch.ScanType, "%s: a first sighting is no refresh", ch.Resource)
	}
	all := resources(first)

	(*current).monByPrefix["health"] = []byte(`{"status":"HEALTH_WARN"}`)
	auto.collectNamespace(context.Background(), ns)
	changed := drainChanges(auto)
	require.Equal(t, []string{"health_detail"}, resources(changed), "an incremental collect sends only what changed")
	require.Equal(t, "incremental", changed[0].ScanType)
	auto.collectNamespace(context.Background(), ns)
	require.Empty(t, drainChanges(auto))

	auto.ForceFullRescan()
	auto.collectNamespace(context.Background(), ns)
	full := drainChanges(auto)
	require.ElementsMatch(t, all, resources(full), "a full scan re-emits every resource it read")
	for _, ch := range full {
		require.Equal(t, "full_ceph_refresh", ch.ScanType, "%s is unchanged since it was last queued", ch.Resource)
	}
}

// Criterion 16 (ceph-connection-and-collection): a full scan that could not read the PG
// inventory forgets the last publication, so the next collect that reads the
// map sends it, unchanged and incremental included, instead of the next full
// scan. Between full scans an unread inventory is kept: no refresh was due,
// and forgetting it made a `pg dump` that fails every other collect resend
// the whole generation, every part, on each success that followed.
func TestUnreadPGInventoryIsForgottenOnlyByAFullScan(t *testing.T) {
	const ns = "rook-ceph"
	collector, manager, _, _, current := newConnCacheHarness(t, ns)
	_, err := collector.Collect(context.Background(), ns)
	require.NoError(t, err)
	(*current).monByPrefix["status"] = []byte(`{"fsid":"` + uuid.NewString() + `"}`)
	(*current).monByPrefix["pg dump"] = []byte(`[{"pgid":"1.0","state":"active+clean","acting":[0,1,2],"up":[0,1,2]}]`)
	auto := NewCephAutoCollector(manager, collector, quietLogger(), time.Minute, 200)
	pgParts := func() []CephResourceChange {
		t.Helper()
		auto.collectNamespace(context.Background(), ns)
		var parts []CephResourceChange
		for _, ch := range drainChanges(auto) {
			if ch.Resource == cephcontract.PGInventoryResource {
				parts = append(parts, ch)
			}
		}
		return parts
	}
	require.Len(t, pgParts(), 1, "the first full scan publishes the inventory")
	require.Empty(t, pgParts())

	(*current).monErrByPrefix["pg dump"] = assert.AnError
	require.Empty(t, pgParts())
	delete((*current).monErrByPrefix, "pg dump")
	require.Empty(t, pgParts(), "an unchanged map read again after a failure between full scans is not resent")

	auto.state(ns).lastFullScan = time.Now().Add(-auto.fullScanInterval)
	(*current).monErrByPrefix["pg dump"] = assert.AnError
	require.Empty(t, pgParts())
	require.False(t, auto.fullScanDue(auto.state(ns)), "the full scan spent its window")
	delete((*current).monErrByPrefix, "pg dump")
	resent := pgParts()
	require.Len(t, resent, 1, "the refresh the full scan missed goes out once the map is read again")
	require.Equal(t, "incremental", resent[0].ScanType)
	require.Empty(t, pgParts())
}

func pgSnapshot(t *testing.T, fsid string, states ...string) CephStateSnapshot {
	t.Helper()
	rows := make([]map[string]any, 0, len(states))
	for i, state := range states {
		rows = append(rows, map[string]any{"pgid": fmt.Sprintf("1.%x", i), "state": state, "acting": []int{0, 1, 2}, "up": []int{0, 1, 2}})
	}
	raw, err := json.Marshal(rows)
	require.NoError(t, err)
	status, _ := json.Marshal(map[string]string{"fsid": fsid})
	return CephStateSnapshot{ClusterStatus: status, PGInventory: raw, CollectedAt: time.Now()}
}

// Criterion 17 (ceph-connection-and-collection): an unchanged PG inventory resent by a
// full scan is tagged "_refresh"; a change only in scrubbing, deep, snaptrim or
// snaptrim_wait tokens is republished at most every pgScrubRepublishInterval;
// any other change is published at once.
func TestPGInventoryRefreshAndScrubChurn(t *testing.T) {
	const ns = "rook-ceph"
	fsid := uuid.NewString()
	ac := NewCephAutoCollector(nil, nil, quietLogger(), time.Minute, 10)
	publish := func(snap CephStateSnapshot, full bool, scanType string) []CephResourceChange {
		t.Helper()
		changes, next := ac.appendPGChanges(ns, snap, nil, full, scanType)
		if next != nil {
			ac.state(ns).pg = next
		}
		for _, ch := range changes {
			require.Equal(t, cephcontract.PGInventoryResource, ch.Resource)
		}
		return changes
	}

	clean := pgSnapshot(t, fsid, "active+clean", "active+clean")
	got := publish(clean, false, "incremental")
	require.Len(t, got, 1)
	require.Equal(t, "incremental", got[0].ScanType)

	require.Empty(t, publish(clean, false, "incremental"), "unchanged: nothing to send")

	got = publish(clean, true, "full_ceph")
	require.Len(t, got, 1)
	require.Equal(t, "full_ceph_refresh", got[0].ScanType, "an unchanged resend must not broadcast resource_changed")

	scrubbing := pgSnapshot(t, fsid, "active+clean+scrubbing+deep", "active+clean")
	require.Empty(t, publish(scrubbing, false, "incremental"), "scrub-only change within the interval is held")
	snaptrim := pgSnapshot(t, fsid, "active+clean", "active+clean+snaptrim_wait")
	require.Empty(t, publish(snaptrim, false, "incremental"))

	ac.state(ns).pg.publishedAt = time.Now().Add(-pgScrubRepublishInterval)
	got = publish(scrubbing, false, "incremental")
	require.Len(t, got, 1, "scrub-only change republished once the interval passed")
	require.Equal(t, "incremental", got[0].ScanType)

	degraded := pgSnapshot(t, fsid, "active+undersized+degraded", "active+clean")
	got = publish(degraded, false, "incremental")
	require.Len(t, got, 1, "a material change is published at once")

	require.NotEqual(t,
		pgMaterialDigest(mustSplit(t, pgSnapshot(t, fsid, "active+clean+snaptrim_error"))),
		pgMaterialDigest(mustSplit(t, pgSnapshot(t, fsid, "active+clean"))),
		"snaptrim_error is damage, not background work")
}

// Criterion 17 (ceph-connection-and-collection): a collect that reads the
// published PG inventory again without publishing it confirms it with a part
// that names the generation and carries no PGs, at most every clockRefresh, so
// the API's clock for the inventory follows the last read.
func TestPGInventoryConfirmsAnUnchangedInventory(t *testing.T) {
	const ns = "rook-ceph"
	fsid := uuid.NewString()
	ac := NewCephAutoCollector(nil, nil, quietLogger(), time.Minute, 10)
	ac.AcceptPGConfirmations(true)
	publish := func(snap CephStateSnapshot, full bool, scanType string) []CephResourceChange {
		t.Helper()
		changes, next := ac.appendPGChanges(ns, snap, nil, full, scanType)
		if next != nil {
			ac.state(ns).pg = next
		}
		return changes
	}
	decode := func(ch CephResourceChange) pginventory.Part {
		t.Helper()
		var part pginventory.Part
		require.NoError(t, json.Unmarshal(ch.Payload, &part))
		return part
	}
	clean := pgSnapshot(t, fsid, "active+clean", "active+clean")
	first := publish(clean, false, "incremental")
	require.Len(t, first, 1)
	generation := decode(first[0]).Generation

	require.Empty(t, publish(clean, false, "incremental"), "read again within clockRefresh: nothing to send")

	ac.state(ns).pg.confirmedAt = time.Now().Add(-2 * clockRefreshInterval)
	got := publish(clean, false, "incremental")
	require.Len(t, got, 1, "unchanged and not confirmed for a while: a confirmation")
	require.Equal(t, "incremental_refresh", got[0].ScanType, "a confirmation must not broadcast resource_changed")
	require.Equal(t, cephcontract.PGInventoryResource, got[0].Resource)
	part := decode(got[0])
	require.True(t, part.Confirm)
	require.Equal(t, generation, part.Generation, "it names the published generation")
	require.Equal(t, fsid, part.FSID)
	require.Empty(t, part.PGs, "it carries no PGs")
	require.NoError(t, part.Validate())
	require.Empty(t, publish(clean, false, "incremental"), "the confirmation spent the window")

	// An API that did not advertise pginventory.ConfirmCapability (an older
	// one, or none negotiated yet) gets none: it would fail the part and its
	// whole batch.
	ac.AcceptPGConfirmations(false)
	ac.state(ns).pg.confirmedAt = time.Now().Add(-2 * clockRefreshInterval)
	require.Empty(t, publish(clean, false, "incremental"), "not negotiated: no confirmation")
	ac.AcceptPGConfirmations(true)

	// A change in background work only, held within the republish interval, is
	// still the same inventory as far as the API's map goes: confirmed.
	scrubbing := pgSnapshot(t, fsid, "active+clean+scrubbing", "active+clean")
	ac.state(ns).pg.confirmedAt = time.Now().Add(-2 * clockRefreshInterval)
	got = publish(scrubbing, false, "incremental")
	require.Len(t, got, 1)
	require.True(t, decode(got[0]).Confirm, "held scrub churn is confirmed, not republished")
	require.Equal(t, generation, decode(got[0]).Generation)

	// A collect that did not read the inventory confirms nothing.
	ac.state(ns).pg.confirmedAt = time.Now().Add(-2 * clockRefreshInterval)
	unread := clean
	unread.PGInventory = nil
	require.Empty(t, publish(unread, false, "incremental"))

	// A material change is a publication, not a confirmation.
	degraded := pgSnapshot(t, fsid, "active+undersized+degraded", "active+clean")
	got = publish(degraded, false, "incremental")
	require.Len(t, got, 1)
	require.False(t, decode(got[0]).Confirm)
	require.NotEqual(t, generation, decode(got[0]).Generation)
}

// Criterion 17 (ceph-connection-and-collection): on an idle cluster, whose
// payloads never change and which has no full scan to wait for, every source
// the OSD lifecycle plan reads (the OSD map, `osd df`, the CRUSH map and the PG
// inventory), and the monitors' status the API judges a stopped cluster by,
// reaches the API at least every clockRefresh plus one collect interval, so the
// plan's 2-minute bound on the oldest of them holds for a whole idle hour. The re-sent payloads are tagged "_refresh": no resource_changed.
func TestIdleClusterKeepsEverySourceClockWithinTheBound(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const ns = "rook-ceph"
		const interval = 30 * time.Second
		collector, manager, _, _, current := newConnCacheHarness(t, ns)
		_, err := collector.Collect(context.Background(), ns)
		require.NoError(t, err)
		fsid := uuid.NewString()
		status, _ := json.Marshal(map[string]string{"fsid": fsid})
		(*current).monByPrefix["status"] = status
		(*current).monByPrefix["pg dump"] = []byte(`[{"pgid":"1.0","state":"active+clean","acting":[0,1,2],"up":[0,1,2]},{"pgid":"1.1","state":"active+clean","acting":[0,1,2],"up":[0,1,2]}]`)

		auto := NewCephAutoCollector(manager, collector, quietLogger(), interval, 1000)
		auto.AcceptPGConfirmations(true)
		sources := []string{"osd_dump", "osd_df", "osd_crush_dump", "cluster_status", cephcontract.PGInventoryResource}
		reached := map[string]time.Time{}
		tick := func(first bool) {
			auto.collectNamespace(context.Background(), ns)
			for _, ch := range drainChanges(auto) {
				if !slices.Contains(sources, ch.Resource) {
					continue
				}
				reached[ch.Resource] = time.Now()
				if !first {
					require.Equal(t, "incremental_refresh", ch.ScanType, "%s: an idle re-send must not broadcast resource_changed", ch.Resource)
				}
			}
		}
		tick(true)
		for _, source := range sources {
			require.Contains(t, reached, source, "the first collect sends %s", source)
		}
		// No full scan inside the hour: only the clock refreshes can keep the
		// sources fresh.
		auto.fullScanInterval = 24 * time.Hour

		bound := clockRefreshInterval + interval
		var oldest time.Duration
		for range 120 {
			time.Sleep(interval)
			// The plan reads the clocks just before this collect: the worst case.
			for _, source := range sources {
				oldest = max(oldest, time.Since(reached[source]))
				require.LessOrEqual(t, time.Since(reached[source]), bound, "%s reached the API too long ago", source)
			}
			tick(false)
		}
		require.Less(t, oldest, 2*time.Minute)
	})
}

func mustSplit(t *testing.T, snap CephStateSnapshot) []pginventory.Part {
	t.Helper()
	var status struct {
		FSID string `json:"fsid"`
	}
	require.NoError(t, json.Unmarshal(snap.ClusterStatus, &status))
	parts, err := splitPGInventory(snap.PGInventory, status.FSID, snap.CollectedAt)
	require.NoError(t, err)
	return parts
}

// Criterion 20 (ceph-connection-and-collection): every cycle emits the snapshot
// resources in one order, parents first. The daemon dumps and the pool
// listing create the rows that pool telemetry, RBD QoS, device health and
// `osd df` merge into; a merge that lands first is a no-op whose recorded
// digest kept the value from being re-sent until the next full scan.
func TestEmitOrderIsParentsFirst(t *testing.T) {
	var snap CephStateSnapshot
	var parents, rest []string
	for _, r := range agentwire.RadosResources() {
		*snap.Field(r.Name) = json.RawMessage(`"` + r.Name + `"`)
		switch {
		case r.Separate:
		case r.Shape == agentwire.RadosDaemonDump || r.Shape == agentwire.RadosPerPool:
			parents = append(parents, r.Name)
		default:
			rest = append(rest, r.Name)
		}
	}
	want := append(slices.Clone(parents), rest...)
	position := func(names []string, name string) int {
		i := slices.Index(names, name)
		require.GreaterOrEqual(t, i, 0, name)
		return i
	}
	for _, edge := range [][2]string{
		{"osd_pools", "rbd_inventory"}, {"osd_pools", "pool_stats"}, {"osd_pools", "pool_autoscale_status"}, {"osd_pools", "df_detail"},
		{"osd_dump", "device_health"}, {"osd_dump", "osd_df"}, {"osd_dump", "osd_metadata"},
	} {
		require.Less(t, position(want, edge[0]), position(want, edge[1]), "%s creates the rows %s merges into", edge[0], edge[1])
	}

	for range 20 {
		ac := NewCephAutoCollector(nil, nil, quietLogger(), time.Minute, 64)
		changes := ac.buildResourceChanges("rook-ceph", snap, cephcontract.SnapshotResources(snap), map[string]string{}, true, "full_ceph")
		dropped, _ := ac.emitResourceChanges(context.Background(), "rook-ceph", changes, map[string]string{}, "full_ceph")
		require.False(t, dropped)
		var got []string
		for _, ch := range drainChanges(ac) {
			got = append(got, ch.Resource)
		}
		require.Equal(t, want, got)
	}
}

// Criterion 21 (ceph-connection-and-collection): the API publishes a PG inventory
// generation only once every part arrived, so after one part cannot be queued
// the rest of that generation is skipped: one drop counted and logged, no
// further send waits, and the next collect resends the generation whole.
func TestPGGenerationStopsAtFirstDroppedPart(t *testing.T) {
	// On synctest's clock the send waits are exact: the one dropped part waits
	// one changeSendTimeout, and every part after it waits none.
	synctest.Test(t, func(t *testing.T) {
		ac := NewCephAutoCollector(nil, nil, quietLogger(), time.Minute, 1)
		ac.changeSendTimeout = 50 * time.Millisecond
		changes := []CephResourceChange{{Namespace: "rook-ceph", Resource: "osd_dump", Digest: "d"}}
		for range 20 {
			changes = append(changes, CephResourceChange{Namespace: "rook-ceph", Resource: cephcontract.PGInventoryResource, Digest: "pg"})
		}
		counter := metrics.DropCounter(metrics.DropCeph, "buffer_full")
		before := testutil.ToFloat64(counter)

		start := time.Now()
		dropped, pgDropped := ac.emitResourceChanges(context.Background(), "rook-ceph", changes, map[string]string{}, "full_ceph")
		elapsed := time.Since(start)

		require.True(t, dropped)
		require.True(t, pgDropped)
		require.Equal(t, before+1, testutil.ToFloat64(counter), "a dropped generation counts one drop")
		require.Equal(t, ac.changeSendTimeout, elapsed, "exactly one send wait: the parts after the dropped one do not wait for buffer room")
		queued := drainChanges(ac)
		require.Len(t, queued, 1)
		require.Equal(t, "osd_dump", queued[0].Resource)
	})
}

// Criterion 17 (ceph-connection-and-collection): a different FSID under the
// same namespace is a different cluster. The next collect republishes the whole
// inventory under the new identity even when the PG map is byte-identical; it
// never confirms the old publication.
func TestPGInventoryRepublishesOnFSIDChange(t *testing.T) {
	const ns = "rook-ceph"
	ac := NewCephAutoCollector(nil, nil, quietLogger(), time.Minute, 10)
	ac.AcceptPGConfirmations(true)
	publish := func(snap CephStateSnapshot) []CephResourceChange {
		t.Helper()
		changes, next := ac.appendPGChanges(ns, snap, nil, false, "incremental")
		if next != nil {
			ac.state(ns).pg = next
		}
		return changes
	}
	oldID, newID := uuid.NewString(), uuid.NewString()
	require.Len(t, publish(pgSnapshot(t, oldID, "active+clean", "active+clean")), 1)

	ac.state(ns).pg.confirmedAt = time.Now().Add(-2 * clockRefreshInterval)
	got := publish(pgSnapshot(t, newID, "active+clean", "active+clean"))
	require.Len(t, got, 1)
	var part pginventory.Part
	require.NoError(t, json.Unmarshal(got[0].Payload, &part))
	require.False(t, part.Confirm, "the old cluster's publication is not confirmed")
	require.Equal(t, newID, part.FSID)
	require.Len(t, part.PGs, 2, "the whole inventory goes out under the new identity")
}
