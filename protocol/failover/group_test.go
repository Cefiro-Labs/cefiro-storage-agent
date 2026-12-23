package failover

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const fsidC = "cccccccc-3333-4333-8333-333333333333"

// Criterion 5: groups come from pulled pools and from Cefiro's labels, a
// replication on the peer belongs to the home's group, a shared prefix is
// skipped, and the list is deduped and sorted.
func TestDiscoverGroups(t *testing.T) {
	a := ClusterIndex{ClusterID: "a", FSID: homeFSID, PulledBy: map[string][]string{"p": {peerFSID, fsidC, "dddddddd-0000-4000-8000-000000000000"}},
		Namespaces: map[string]NamespaceIndex{
			"app": {ClaimPools: []string{"p"}, GroupLabels: []string{"aaaaaaaa-bbbbbbbb"}},
			"db":  {GroupLabels: []string{"aaaaaaaa-cccccccc"}},
			"bad": {GroupLabels: []string{"not-a-label"}},
		}}
	b := ClusterIndex{ClusterID: "b", FSID: peerFSID, Namespaces: map[string]NamespaceIndex{
		"app":   {GroupLabels: []string{"aaaaaaaa-bbbbbbbb"}},
		"other": {GroupLabels: []string{"cccccccc-bbbbbbbb"}},
		// A label of the pair a/c restored on b names neither side as b.
		"restored": {GroupLabels: []string{"aaaaaaaa-cccccccc", "cccccccc-aaaaaaaa"}},
	}}
	c := ClusterIndex{ClusterID: "c", FSID: fsidC}
	got := DiscoverGroups([]ClusterIndex{b, c, a})
	assert.Equal(t, []GroupKey{
		{"a", "app", "b"}, {"a", "app", "c"}, {"a", "db", "c"}, {"c", "other", "b"},
	}, got)

	// A replication on the peer names its home, never a group of its own.
	for _, k := range got {
		assert.NotEqual(t, GroupKey{"b", "app", "a"}, k)
		assert.NotEqual(t, "restored", k.Namespace, "a third cluster's copy of a label makes no group")
	}
	// Two clusters that share a prefix make every label of it ambiguous.
	dup := ClusterIndex{ClusterID: "d", FSID: "aaaaaaaa-9999-4999-8999-999999999999"}
	got = DiscoverGroups([]ClusterIndex{a, b, c, dup})
	for _, k := range got {
		assert.NotEqual(t, "db", k.Namespace, "label of a shared prefix is skipped")
	}
	assert.Empty(t, DiscoverGroups(nil))
}

// Criterion 5: two Ceph clusters served by one agent are in one Kubernetes cluster, so a namespace has nowhere to move:
// no group, by a claim or by a label. With an agent each, the same pair is a group.
func TestDiscoverGroupsSkipsTwoClustersOfOneAgent(t *testing.T) {
	pair := func(homeAgent, peerAgent string) []ClusterIndex {
		return []ClusterIndex{
			{ClusterID: "a", FSID: homeFSID, AgentID: homeAgent, PulledBy: map[string][]string{"p": {peerFSID}},
				Namespaces: map[string]NamespaceIndex{"app": {ClaimPools: []string{"p"}, GroupLabels: []string{"aaaaaaaa-bbbbbbbb"}}}},
			{ClusterID: "b", FSID: peerFSID, AgentID: peerAgent},
		}
	}
	assert.Empty(t, DiscoverGroups(pair("agent-1", "agent-1")))
	assert.Equal(t, []GroupKey{{"a", "app", "b"}}, DiscoverGroups(pair("agent-1", "agent-2")))
}

func coverOf(g Group, claim string) string {
	for _, r := range g.Claims {
		if r.Name == claim {
			return r.Coverage
		}
	}
	return "missing"
}

// Criterion 7: each coverage value, first that holds.
func TestBuildGroupCoverage(t *testing.T) {
	cases := []struct {
		name string
		mut  func(f *Facts)
		want string
	}{
		{"covered", func(f *Facts) {}, CoverageCovered},
		{"coverable", func(f *Facts) { f.Home.Replications = f.Home.Replications[1:] }, CoverageCoverable},
		{"coverable without a valid record", func(f *Facts) { f.repOf(SideHome, "data").Recovery = nil }, CoverageCoverable},
		{"outside cefiro", func(f *Facts) {
			f.Home.Replications = append(f.Home.Replications, ReplicationFacts{Name: "x", DataSource: "data", Labels: map[string]string{"owner": "someone"}})
		}, CoverageOutsideCefiro},
		{"no volume", func(f *Facts) { f.Home.Claims[0].VolumeName = "" }, CoverageNoVolume},
		{"pending claim", func(f *Facts) { f.Home.Claims[0].Phase = "Pending" }, CoverageNoVolume},
		{"not rbd", func(f *Facts) {
			sc := f.Home.StorageClasses["rbd"]
			sc.Provisioner = "rook-ceph.cephfs.csi.ceph.com"
			f.Home.StorageClasses["rbd"] = sc
		}, CoverageNotRBD},
		{"class missing", func(f *Facts) { delete(f.Home.StorageClasses, "rbd") }, CoverageNotRBD},
		{"canonical driver name", func(f *Facts) {
			sc := f.Home.StorageClasses["rbd"]
			sc.Provisioner = "rbd.csi.ceph.com"
			f.Home.StorageClasses["rbd"] = sc
		}, CoverageCovered},
		{"look-alike driver name", func(f *Facts) {
			sc := f.Home.StorageClasses["rbd"]
			sc.Provisioner = "foorbd.csi.ceph.com"
			f.Home.StorageClasses["rbd"] = sc
		}, CoverageNotRBD},
		{"pool without mirroring", func(f *Facts) {
			p := f.Home.Pools["rbdpool"]
			p.Mode = ""
			f.Home.Pools["rbdpool"] = p
		}, CoverageNotMirrored},
		{"pool pulled by nobody", func(f *Facts) {
			p := f.Home.Pools["rbdpool"]
			p.PulledBy = nil
			f.Home.Pools["rbdpool"] = p
		}, CoverageNotMirrored},
		{"pool missing", func(f *Facts) { f.Home.Pools = nil }, CoverageNotMirrored},
		{"other peer", func(f *Facts) {
			p := f.Home.Pools["rbdpool"]
			p.PulledBy = []string{fsidC}
			f.Home.Pools["rbdpool"] = p
		}, CoverageOtherPeer},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := protectedFacts()
			tc.mut(&f)
			g := BuildGroup(testKey(), f)
			claim := "data"
			if tc.name == "coverable" {
				claim = "data"
			}
			assert.Equal(t, tc.want, coverOf(g, claim))
		})
	}
}

// Criterion 8: a row holds the volume, pool and image, both replications and
// the image sides, the last sync and the lag of the non-primary side.
func TestBuildGroupRowFields(t *testing.T) {
	f := protectedFacts()
	g := BuildGroup(testKey(), f)
	require.Len(t, g.Claims, 2)
	row := g.Claims[0]
	assert.Equal(t, "data", row.Name)
	assert.Equal(t, "pvc-data", row.PersistentVolume)
	assert.Equal(t, "rbdpool", row.Pool)
	assert.Equal(t, recFor(0, "data").Image, row.Image)
	assert.Equal(t, SideHome, row.PrimaryOn)
	require.NotNil(t, row.Replication)
	assert.Nil(t, row.Standby)
	require.NotNil(t, row.LastSyncedAt)
	assert.Equal(t, t0.Add(-9*time.Minute), *row.LastSyncedAt, "what the standby holds: the later of the stored replication time and its image report")
	require.NotNil(t, row.LagSeconds)
	assert.Equal(t, int64(30), *row.LagSeconds, "the lag is the standby's report")
	assert.Equal(t, 2, g.Covered)
	assert.Equal(t, 0, g.NotCovered)
	require.NotNil(t, g.OldestSync)
	require.NotNil(t, g.WorstLag)
	assert.Equal(t, int64(31), *g.WorstLag)
	assert.Equal(t, GroupLabel2(), g.Label)

	// Before protect the pool comes from the StorageClass and there is no image.
	f.Home.Replications = nil
	g = BuildGroup(testKey(), f)
	assert.Equal(t, "rbdpool", g.Claims[0].Pool)
	assert.Empty(t, g.Claims[0].Image)
	// Without a replication the last sync comes from the other side's report.
	assert.Nil(t, g.Claims[0].LastSyncedAt)
}

func GroupLabel2() string { return GroupValue(homeFSID, peerFSID) }

// failedOverFacts is the state after a succeeded failover to the peer, the old
// home not reported since.
func failedOverFacts() Facts {
	f := protectedFacts()
	for i, n := range []string{"data", "wal"} {
		rec := recFor(i, n)
		f.Peer.Claims = append(f.Peer.Claims, ClaimFacts{Name: n, UID: "pclaim-" + n, StorageClass: "rbd", VolumeName: rec.PersistentVolume, Phase: "Bound"})
		f.Peer.Replications = append(f.Peer.Replications, ReplicationFacts{Name: n, UID: "prep-" + n, Labels: cefiroLabels(), DataSource: n, Class: LegacyClassName("1h"),
			State: StatePrimary, StatusState: ReplicationStatusPrimary, Conditions: map[string]bool{ReplicationConditionCompleted: true}, Recovery: rec})
	}
	f.Home.Cluster.ObservedAt = nil
	end := t0.Add(-time.Hour)
	f.LastRun = &Run{ID: "run-1", Action: GroupFailover, Outcome: RunSucceeded, Source: SideHome, Target: SidePeer, EndedAt: &end, PromotedAt: &end, Phase: PhaseEnded}
	return f
}

// Criteria 6 and 9: the first state that holds is the group's, with reasons.
func TestGroupStateTable(t *testing.T) {
	cases := []struct {
		name string
		mut  func(f *Facts)
		want string
	}{
		{"protected", func(f *Facts) {}, GroupProtected},
		{"unprotected", func(f *Facts) { f.Home.Replications = nil }, GroupUnprotected},
		{"no claims is unprotected", func(f *Facts) { f.Home.Claims, f.Home.Replications = nil, nil }, GroupUnprotected},
		{"partial", func(f *Facts) { f.Home.Replications = f.Home.Replications[:1] }, GroupPartial},
		{"degraded replication", func(f *Facts) { f.repOf(SideHome, "wal").Conditions[ReplicationConditionDegraded] = true }, GroupDegraded},
		{"degraded standby replication whose copy is not replaying", func(f *Facts) {
			f.Peer.Replications = append(f.Peer.Replications, demotedReplication("data", recFor(0, "data")))
			k := ImageKey("rbdpool", "", recFor(0, "data").Image)
			im := f.Peer.Images[k]
			im.ReplayState = "up+stopped"
			f.Peer.Images[k] = im
		}, GroupDegraded},
		{"demoted standby replication whose copy replays is the normal reading", func(f *Facts) {
			f.Peer.Replications = append(f.Peer.Replications, demotedReplication("data", recFor(0, "data")))
		}, GroupProtected},
		{"degraded pool", func(f *Facts) {
			p := f.Home.Pools["rbdpool"]
			p.Protected = false
			f.Home.Pools["rbdpool"] = p
		}, GroupDegraded},
		{"unknown stale home", func(f *Facts) { f.Home.Cluster.Stale = true }, GroupUnknown},
		{"unknown stale peer", func(f *Facts) { f.Peer.Cluster.Stale = true }, GroupUnknown},
		{"unknown no failover capability", func(f *Facts) { f.Peer.Agent.Capabilities = []string{mirroringCapability} }, GroupUnknown},
		{"unknown no mirroring capability", func(f *Facts) { f.Home.Agent.Capabilities = []string{Capability} }, GroupUnknown},
		{"unknown beats degraded", func(f *Facts) {
			f.Home.Cluster.Stale = true
			f.repOf(SideHome, "wal").Conditions[ReplicationConditionDegraded] = true
		}, GroupUnknown},
		{"split by images", func(f *Facts) {
			k := ImageKey("rbdpool", "", recFor(0, "data").Image)
			im := f.Peer.Images[k]
			im.Primary = true
			f.Peer.Images[k] = im
		}, GroupSplit},
		{"split by statuses", func(f *Facts) {
			f.Peer.Replications = append(f.Peer.Replications, ReplicationFacts{Name: "wal", DataSource: "wal", Labels: cefiroLabels(), State: StateSecondary, StatusState: ReplicationStatusPrimary})
		}, GroupSplit},
		{"split beats unknown", func(f *Facts) {
			f.Home.Cluster.Stale = true
			f.Peer.Replications = append(f.Peer.Replications, ReplicationFacts{Name: "wal", DataSource: "wal", Labels: cefiroLabels(), State: StateSecondary, StatusState: ReplicationStatusPrimary})
		}, GroupSplit},
		{"in progress", func(f *Facts) { f.OpenRun = &Run{Action: GroupRelocate, Phase: PhaseWaiting} }, GroupInProgress},
		{"in progress beats failed over", func(f *Facts) {
			*f = failedOverFacts()
			f.OpenRun = &Run{Action: GroupFailback, Phase: PhaseRunning}
		}, GroupInProgress},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := protectedFacts()
			tc.mut(&f)
			g := BuildGroup(testKey(), f)
			assert.Equal(t, tc.want, g.State)
			assert.NotEmpty(t, g.Reasons)
		})
	}
	// Criterion 9: a stale side flags the group.
	f := protectedFacts()
	f.Peer.Cluster.Stale = true
	assert.True(t, BuildGroup(testKey(), f).Stale)
}

// Criteria 6 and 29: after a failover the peer is active; failed_over holds
// until the old side reports again, then the group is split while its images
// are primary on both.
func TestGroupFailedOverActiveAndSplit(t *testing.T) {
	f := failedOverFacts()
	g := BuildGroup(testKey(), f)
	assert.Equal(t, SidePeer, g.Active, "both primary, the failover's target wins")
	assert.Equal(t, GroupFailedOver, g.State)
	assert.Equal(t, 2, g.Covered)

	f.Home.Cluster.ObservedAt = ptr(t0.Add(-2 * time.Hour)) // before the run ended
	assert.Equal(t, GroupFailedOver, BuildGroup(testKey(), f).State)

	f.Home.Cluster.ObservedAt = ptr(t0) // reported since: both statuses primary
	f.reportedAfterTheRun()
	assert.Equal(t, GroupSplit, BuildGroup(testKey(), f).State)

	// Neither side primary: the home is active.
	f = protectedFacts()
	f.repOf(SideHome, "data").State, f.repOf(SideHome, "wal").State = StateSecondary, StateSecondary
	assert.Equal(t, SideHome, BuildGroup(testKey(), f).Active)
	// Only the peer primary: the peer.
	f = failedOverFacts()
	f.LastRun = nil
	f.repOf(SideHome, "data").State, f.repOf(SideHome, "wal").State = StateSecondary, StateSecondary
	assert.Equal(t, SidePeer, BuildGroup(testKey(), f).Active)
}

// poolOnlyUnmirrored makes the home's pool read unmirrored_images, as another application's images do.
func poolOnlyUnmirrored(f *Facts) {
	p := f.Home.Pools["rbdpool"]
	p.Protected, p.Verdict = false, verdictUnmirroredImages
	f.Home.Pools["rbdpool"] = p
}

// D3 and criteria 6 and 19: a pool holds many applications. The verdict unmirrored_images, caused by another
// namespace's images, does not degrade the group, so relocate stays offered; the group's own images are still
// judged strictly, and every other verdict still degrades.
func TestAnotherApplicationsUnmirroredImagesDoNotDegradeTheGroup(t *testing.T) {
	f := protectedFacts()
	poolOnlyUnmirrored(&f)
	g := BuildGroup(testKey(), f)
	assert.Equal(t, GroupProtected, g.State, "%v", g.Reasons)
	p, _ := planOf(f, GroupRelocate)
	assert.True(t, p.CanRun, "%v", blockerCodes(p))

	key := ImageKey("rbdpool", "", recFor(0, "data").Image)
	for name, mut := range map[string]func(f *Facts){
		"an own image that is not mirrored": func(f *Facts) { f.Home.Images[key] = ImageFacts{Primary: true} },
		"an own image without a copy":       func(f *Facts) { delete(f.Peer.Images, key) },
		"an own copy that lags":             func(f *Facts) { f.Peer.Images[key] = ImageFacts{Mirrored: true, LagSeconds: ptr(int64(3*3600 + 1))} },
	} {
		t.Run(name, func(t *testing.T) {
			f := protectedFacts()
			poolOnlyUnmirrored(&f)
			mut(&f)
			g := BuildGroup(testKey(), f)
			assert.Equal(t, GroupDegraded, g.State, "%v", g.Reasons)
			p, _ := planOf(f, GroupRelocate)
			assert.False(t, p.CanRun)
			assert.Contains(t, blockerCodes(p), BlockNotProtected)
		})
	}
	t.Run("a copy that has not finished its first sync", func(t *testing.T) {
		f := protectedFacts()
		poolOnlyUnmirrored(&f)
		for _, n := range []string{"data", "wal"} {
			f.repOf(SideHome, n).LastSyncTime = nil
		}
		// No timestamp, so no lag in seconds; the mirroring read calls such a copy lagging.
		f.Peer.Images[key] = ImageFacts{Mirrored: true, State: "up+replaying", Lagging: true}
		g := BuildGroup(testKey(), f)
		assert.Equal(t, GroupDegraded, g.State, "%v", g.Reasons)
		assert.Contains(t, g.Reasons[0], "first sync")
		f.Peer.Images[key] = ImageFacts{Mirrored: true, State: "up+replaying"}
		g = BuildGroup(testKey(), f)
		assert.Equal(t, GroupDegraded, g.State, "%v", g.Reasons)
		assert.Contains(t, g.Reasons[0], "first sync")
		p, _ := planOf(f, GroupRelocate)
		assert.Contains(t, blockerCodes(p), BlockNotProtected)

		// The same copy under a journal class has no timestamp either, and that is not a fault by itself.
		for _, s := range []*Side{&f.Home, &f.Peer} {
			c := s.Classes[LegacyClassName("1h")]
			c.Mode, c.Interval = MirroringModeJournal, ""
			s.Classes[LegacyClassName("1h")] = c
		}
		assert.Equal(t, GroupProtected, BuildGroup(testKey(), f).State)
	})
	t.Run("a copy the mirroring read calls lagging, as a journal copy does", func(t *testing.T) {
		f := protectedFacts()
		poolOnlyUnmirrored(&f)
		for _, s := range []*Side{&f.Home, &f.Peer} {
			c := s.Classes[LegacyClassName("1h")]
			c.Mode, c.Interval = MirroringModeJournal, ""
			s.Classes[LegacyClassName("1h")] = c
		}
		f.Peer.Images[key] = ImageFacts{Mirrored: true, State: "up+replaying", Lagging: true} // no seconds in journal mode
		g := BuildGroup(testKey(), f)
		assert.Equal(t, GroupDegraded, g.State, "%v", g.Reasons)
		assert.Contains(t, g.Reasons[0], "behind or missing")
		p, _ := planOf(f, GroupRelocate)
		assert.Contains(t, blockerCodes(p), BlockNotProtected)
	})
	t.Run("a lag within three intervals is fine", func(t *testing.T) {
		f := protectedFacts()
		poolOnlyUnmirrored(&f)
		f.Peer.Images[key] = ImageFacts{Mirrored: true, LagSeconds: ptr(int64(3 * 3600))}
		assert.Equal(t, GroupProtected, BuildGroup(testKey(), f).State)
	})
	for _, verdict := range []string{"lagging", "unhealthy", "daemon_down", "no_peer", ""} {
		t.Run("verdict "+verdict, func(t *testing.T) {
			f := protectedFacts()
			p := f.Home.Pools["rbdpool"]
			p.Protected, p.Verdict = false, verdict
			f.Home.Pools["rbdpool"] = p
			assert.Equal(t, GroupDegraded, BuildGroup(testKey(), f).State)
		})
	}
}

// relocatedFacts is a relocate to the peer that ended 30 s before t0; the old side's report (the home) is older than
// the run and still has its image primary.
func relocatedFacts() Facts {
	f := protectedFacts()
	for i, n := range []string{"data", "wal"} {
		rec := recFor(i, n)
		f.Peer.Claims = append(f.Peer.Claims, ClaimFacts{Name: n, UID: "pclaim-" + n, StorageClass: "rbd", VolumeName: rec.PersistentVolume, Phase: "Bound"})
		rep := f.repOf(SideHome, n)
		rep.State, rep.StatusState = StateSecondary, ReplicationStatusSecondary
		f.Peer.Replications = append(f.Peer.Replications, ReplicationFacts{Name: n, DataSource: n, Labels: cefiroLabels(), State: StatePrimary,
			StatusState: ReplicationStatusPrimary, Recovery: rep.Recovery})
	}
	end := t0.Add(-30 * time.Second)
	f.LastRun = &Run{ID: "run-r", Action: GroupRelocate, Outcome: RunSucceeded, Source: SideHome, Target: SidePeer, EndedAt: &end, Phase: PhaseEnded}
	for _, n := range []string{"data", "wal"} {
		k := ImageKey("rbdpool", "", recFor(map[string]int{"data": 0, "wal": 1}[n], n).Image)
		f.Peer.Images[k] = ImageFacts{Primary: true, Mirrored: true} // the new primary
		// the home's report is older than the run and still says primary
	}
	return f
}

// Criteria 6 and 29: the observations of the images are collected every 2 minutes, so right after a run the old
// side's report still says what the run changed. A split is not read from an observation older than the last
// finished run: the group is unknown, and the failback is not offered, until both sides have reported.
func TestASplitIsNotReadFromObservationsOlderThanTheLastRun(t *testing.T) {
	relocated := relocatedFacts
	f := relocated()
	g := BuildGroup(testKey(), f)
	assert.Equal(t, GroupUnknown, g.State)
	require.NotEmpty(t, g.Reasons)
	assert.Contains(t, g.Reasons[0], "older than the last run")
	p, _ := planOf(f, GroupFailback)
	assert.Contains(t, blockerCodes(p), BlockNotSplit, "no failback while the group is not known to be split")

	// Only one side reported since: still unknown.
	f = relocated()
	f.Peer.Cluster.ObservedAt = ptr(t0)
	assert.Equal(t, GroupUnknown, BuildGroup(testKey(), f).State)

	// Both reported after the run and the image is primary on both: a genuine split.
	f = relocated()
	f.Home.Cluster.ObservedAt, f.Peer.Cluster.ObservedAt = ptr(t0), ptr(t0)
	assert.Equal(t, GroupSplit, BuildGroup(testKey(), f).State)

	// A run that carries no end counts from its last update.
	f = relocated()
	f.LastRun.EndedAt = nil
	f.LastRun.UpdatedAt = t0.Add(-30 * time.Second)
	assert.Equal(t, GroupUnknown, BuildGroup(testKey(), f).State)

	// Without a run there is nothing to be older than.
	f = relocated()
	f.LastRun = nil
	assert.Equal(t, GroupSplit, BuildGroup(testKey(), f).State)
}

// Criteria 6 and 29: a split read from the two replications is held to the same cut-off as one read from the
// images. The replications are rows of their own: after a relocate the old side's can still read Primary while the
// observations of the clusters are already newer than the run. Then the group is unknown, naming the side.
func TestASplitIsNotReadFromReplicationsOlderThanTheLastRun(t *testing.T) {
	staleOldSide := func() Facts {
		f := relocatedFacts()
		f.Home.Cluster.ObservedAt, f.Peer.Cluster.ObservedAt = ptr(t0), ptr(t0) // the clusters reported after the run
		for i, n := range []string{"data", "wal"} {
			k := ImageKey("rbdpool", "", recFor(i, n).Image)
			f.Home.Images[k] = ImageFacts{Mirrored: true, State: "up+replaying"} // the images agree: only the peer is primary
			rep := f.repOf(SideHome, n)
			rep.StatusState = ReplicationStatusPrimary                  // the old side's row still says Primary
			rep.ObservedAt = ptr(t0.Add(-time.Minute))                  // reported before the run ended
			f.repOf(SidePeer, n).ObservedAt = ptr(t0.Add(-time.Second)) // the new side's row is newer
		}
		return f
	}
	f := staleOldSide()
	g := BuildGroup(testKey(), f)
	assert.Equal(t, GroupUnknown, g.State, "%v", g.Reasons)
	require.NotEmpty(t, g.Reasons)
	assert.Contains(t, g.Reasons[0], "The replication of claim data on cluster home-c")
	assert.Contains(t, g.Reasons[0], "before the last run")
	for _, row := range g.Claims {
		assert.NotEqual(t, "both", row.PrimaryOn, "the plan and the state use one predicate")
	}
	p, _ := planOf(f, GroupFailback)
	assert.Contains(t, blockerCodes(p), BlockNotSplit)

	// The old side's replication reported after the run and still reads Primary on both: a genuine split.
	f = staleOldSide()
	for _, n := range []string{"data", "wal"} {
		f.repOf(SideHome, n).ObservedAt = ptr(t0)
	}
	g = BuildGroup(testKey(), f)
	assert.Equal(t, GroupSplit, g.State, "%v", g.Reasons)
	assert.Equal(t, "both", g.Claims[0].PrimaryOn)

	// A replication that was never reported counts as older.
	f = staleOldSide()
	f.repOf(SidePeer, "data").ObservedAt = nil
	assert.Equal(t, GroupUnknown, BuildGroup(testKey(), f).State)

	// Without a run there is nothing to be older than.
	f = staleOldSide()
	f.LastRun = nil
	assert.Equal(t, GroupSplit, BuildGroup(testKey(), f).State)
}

// A disconnected agent advertises nothing: the group says it is not connected, not that it lacks a capability.
func TestADisconnectedAgentIsNamedAsNotConnected(t *testing.T) {
	f := protectedFacts()
	f.Peer.Agent.Connected, f.Peer.Agent.Capabilities = false, nil
	g := BuildGroup(testKey(), f)
	assert.Equal(t, GroupUnknown, g.State)
	require.Len(t, g.Reasons, 1)
	assert.Equal(t, "The agent of cluster peer-c (peer side, agent peer-c) is not connected.", g.Reasons[0])

	f.Peer.Agent.Connected, f.Peer.Agent.Capabilities = true, nil
	g = BuildGroup(testKey(), f)
	require.Len(t, g.Reasons, 2)
	assert.Contains(t, g.Reasons[0], "does not advertise")
}

// Criterion 10: two clusters may both be named rook-ceph with a pool of the same name: the reason says which side.
func TestTheDegradedReasonNamesTheSideWhenBothClustersShareAName(t *testing.T) {
	f := protectedFacts()
	f.Home.Cluster.Name, f.Peer.Cluster.Name = "rook-ceph", "rook-ceph"
	f.Home.Agent.Name, f.Peer.Agent.Name = "lab-1", "lab-2"
	p := f.Home.Pools["rbdpool"]
	p.Protected = false
	f.Home.Pools["rbdpool"] = p
	g := BuildGroup(testKey(), f)
	require.Equal(t, GroupDegraded, g.State)
	assert.Equal(t, []string{"The mirroring verdict of pool rbdpool on cluster rook-ceph (home side, agent lab-1) is not protected."}, g.Reasons)
}
