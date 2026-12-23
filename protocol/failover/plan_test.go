package failover

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Criterion 12: every action is blocked by an open run and by the writing
// agents, each blocker with its own code.
func TestPlanAgentBlockers(t *testing.T) {
	f := protectedFacts()
	p, _ := planOf(f, GroupRelocate)
	assert.True(t, p.CanRun, "%v", blockerCodes(p))

	f.OpenRun = &Run{ID: "r1", Action: GroupRelocate, Phase: PhaseRunning}
	p, _ = planOf(f, GroupRelocate)
	assert.Contains(t, blockerCodes(p), BlockRunOpen)

	cases := []struct {
		name string
		mut  func(f *Facts)
		want string
	}{
		{"disconnected", func(f *Facts) { f.Peer.Agent.Connected = false }, BlockAgentDisconnected},
		{"capability", func(f *Facts) { f.Peer.Agent.Capabilities = nil }, BlockCapabilityMissing},
		{"gitops", func(f *Facts) { f.Home.Agent.ExecutesVolumes = ptr(false) }, BlockGitOps},
		{"policy unreadable", func(f *Facts) { f.Home.Agent.ExecutesVolumes = nil }, BlockPolicyUnreadable},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := protectedFacts()
			tc.mut(&f)
			p, _ := planOf(f, GroupRelocate)
			assert.Contains(t, blockerCodes(p), tc.want)
			assert.False(t, p.CanRun)
			// Unprotect writes only the active (home) side.
			u, _ := planOf(f, GroupUnprotect)
			if tc.name == "gitops" || tc.name == "policy unreadable" {
				assert.Contains(t, blockerCodes(u), tc.want)
			} else {
				assert.NotContains(t, blockerCodes(u), tc.want)
			}
		})
	}
}

// Criterion 3: each missing prerequisite has its own code, on the clusters the
// action needs.
func TestPlanPrerequisites(t *testing.T) {
	cases := []struct {
		name   string
		mut    func(f *Facts)
		action string
		want   string
		absent bool
	}{
		{"sidecar off", func(f *Facts) { f.Peer.Driver.DeployCSIAddons = false }, GroupRelocate, BlockSidecarOff, false},
		{"driver missing", func(f *Facts) { f.Peer.Driver = DriverFacts{} }, GroupRelocate, BlockSidecarOff, false},
		{"csi-addons missing", func(f *Facts) { f.Home.CSIAddonsConnected = false }, GroupRelocate, BlockCSIAddonsMissing, false},
		{"omap off", func(f *Facts) { f.Peer.Driver.GenerateOMapInfo = false }, GroupRelocate, BlockOMapGeneratorOff, false},
		{"protect needs omap", func(f *Facts) {
			f.Home.Replications = nil
			f.Home.Driver.GenerateOMapInfo = false
		}, GroupProtect, BlockOMapGeneratorOff, false},
		{"pool id unknown", func(f *Facts) {
			f.Home.Replications = nil
			p := f.Peer.Pools["rbdpool"]
			p.PoolID = nil
			f.Peer.Pools["rbdpool"] = p
		}, GroupProtect, BlockPoolIDUnknown, false},
		{"failover needs only the target", func(f *Facts) {
			f.Home.Agent.Connected = false
			f.Home.Agent.DisconnectedSince = ptr(t0.Add(-time.Hour))
			f.Home.Driver.DeployCSIAddons = false
		}, GroupFailover, BlockSidecarOff, true},
		{"failover target", func(f *Facts) {
			f.Home.Agent.Connected = false
			f.Home.Agent.DisconnectedSince = ptr(t0.Add(-time.Hour))
			f.Peer.CSIAddonsConnected = false
		}, GroupFailover, BlockCSIAddonsMissing, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := protectedFacts()
			tc.mut(&f)
			p, _ := planOf(f, tc.action)
			if tc.absent {
				assert.NotContains(t, blockerCodes(p), tc.want)
			} else {
				assert.Contains(t, blockerCodes(p), tc.want)
			}
		})
	}
}

func unprotectedFacts() Facts {
	f := protectedFacts()
	f.Home.Replications = nil
	f.Home.Classes, f.Peer.Classes = map[string]ClassFacts{}, map[string]ClassFacts{}
	f.Home.Mappings, f.Peer.Mappings = nil, nil
	return f
}

// Criterion 16: protect is blocked by claims that cannot be covered, by too
// many claims, by pools not in image mode, by a missing reverse pairing, by a
// missing standby class and by an invalid interval.
func TestPlanProtectBlockers(t *testing.T) {
	f := unprotectedFacts()
	p, _ := planOf(f, GroupProtect)
	require.True(t, p.CanRun, "%v", blockerCodes(p))
	assert.Equal(t, []string{"data", "wal"}, p.Claims)
	assert.Equal(t, DefaultInterval, p.Interval)
	assert.Equal(t, ApprovalToken, p.Approval.Kind)
	assert.Len(t, p.Steps, 2)

	cases := []struct {
		name string
		mut  func(f *Facts)
		want string
	}{
		{"unbound claim", func(f *Facts) { f.Home.Claims[1].VolumeName = "" }, BlockClaimNotCoverable},
		{"cephfs claim", func(f *Facts) {
			f.Home.Claims = append(f.Home.Claims, ClaimFacts{Name: "fs", UID: "u", StorageClass: "cephfs", VolumeName: "pv", Phase: "Bound"})
			f.Home.StorageClasses["cephfs"] = StorageClassFacts{Name: "cephfs", Provisioner: "rook-ceph.cephfs.csi.ceph.com"}
		}, BlockClaimNotCoverable},
		{"pool mode", func(f *Facts) {
			p := f.Home.Pools["rbdpool"]
			p.Mode = "pool"
			f.Home.Pools["rbdpool"] = p
		}, BlockPoolModeNotImage},
		{"reverse not pulled", func(f *Facts) {
			p := f.Peer.Pools["rbdpool"]
			p.PulledBy = nil
			f.Peer.Pools["rbdpool"] = p
		}, BlockReverseNotPaired},
		{"reverse pool missing", func(f *Facts) { f.Peer.Pools = nil }, BlockReverseNotPaired},
		{"mirror daemon not ready", func(f *Facts) { f.Peer.RBDMirrorReady = false }, BlockReverseNotPaired},
		{"home daemon not ready", func(f *Facts) { f.Home.RBDMirrorReady = false }, BlockReverseNotPaired},
		{"standby class missing", func(f *Facts) { delete(f.Peer.StorageClasses, "rbd") }, BlockStandbyClassMissing},
		{"nothing to protect", func(f *Facts) { f.Home.Claims = nil }, BlockNoClaims},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := unprotectedFacts()
			tc.mut(&f)
			p, _ := planOf(f, GroupProtect)
			assert.Contains(t, blockerCodes(p), tc.want)
			assert.False(t, p.CanRun)
		})
	}
	t.Run("claim named", func(t *testing.T) {
		f := unprotectedFacts()
		f.Home.Claims[1].VolumeName = ""
		p, _ := planOf(f, GroupProtect)
		var named bool
		for _, b := range p.Blockers {
			if b.Code == BlockClaimNotCoverable && b.Claim == "wal" {
				named = true
			}
		}
		assert.True(t, named)
	})
	t.Run("too many claims", func(t *testing.T) {
		f := unprotectedFacts()
		for i := 0; i < MaxClaims; i++ {
			f.Home.Claims = append(f.Home.Claims, ClaimFacts{Name: "c" + string(rune('a'+i%26)) + string(rune('a'+i/26)), StorageClass: "rbd", VolumeName: "pv", Phase: "Bound"})
		}
		p, _ := planOf(f, GroupProtect)
		assert.Contains(t, blockerCodes(p), BlockTooManyClaims)
	})
	t.Run("invalid interval", func(t *testing.T) {
		f := unprotectedFacts()
		g := BuildGroup(testKey(), f)
		p := BuildPlan(f, g, PlanRequest{Action: GroupProtect, Interval: "7m"})
		assert.Contains(t, blockerCodes(p), BlockInterval)
		p = BuildPlan(f, g, PlanRequest{Action: GroupProtect, Interval: "5m"})
		assert.True(t, p.CanRun)
		assert.Equal(t, "5m", p.Interval)
	})
}

// Criterion 18: unprotect names Cefiro's replications and is refused in the
// states that forbid it.
func TestPlanUnprotect(t *testing.T) {
	f := protectedFacts()
	p, _ := planOf(f, GroupUnprotect)
	require.True(t, p.CanRun, "%v", blockerCodes(p))
	assert.Equal(t, []string{"data", "wal"}, p.Claims)
	assert.Equal(t, ApprovalNamespace, p.Approval.Kind)
	assert.Equal(t, testNS, p.Approval.Expect)
	assert.Contains(t, p.Notes[0], "deletes the peer")
	// A replication without Cefiro's labels is not Cefiro's.
	f.Home.Replications = append(f.Home.Replications, ReplicationFacts{Name: "foreign", UID: "u-foreign", DataSource: "foreign", Labels: map[string]string{"x": "y"}, State: StatePrimary})
	p, _ = planOf(f, GroupUnprotect)
	assert.Equal(t, []string{"data", "wal"}, p.Claims)

	for _, tc := range []struct {
		name string
		f    Facts
	}{{"failed over", failedOverFacts()}} {
		p, _ := planOf(tc.f, GroupUnprotect)
		assert.Contains(t, blockerCodes(p), BlockStateForbids, tc.name)
	}
	f = protectedFacts()
	split := protectedFacts()
	split.Peer.Replications = append(split.Peer.Replications, ReplicationFacts{Name: "wal", DataSource: "wal", Labels: cefiroLabels(), State: StateSecondary, StatusState: ReplicationStatusPrimary})
	p, _ = planOf(split, GroupUnprotect)
	assert.Contains(t, blockerCodes(p), BlockStateForbids)

	none := unprotectedFacts()
	p, _ = planOf(none, GroupUnprotect)
	assert.Contains(t, blockerCodes(p), BlockNoClaims)
}

// Criterion 19: relocate needs a protected group, the pairing, records, the
// standby's classes, and no conflicting standby claim.
func TestPlanRelocateBlockers(t *testing.T) {
	cases := []struct {
		name string
		mut  func(f *Facts)
		want string
	}{
		{"not protected", func(f *Facts) { f.Home.Replications = f.Home.Replications[:1] }, BlockNotProtected},
		{"reverse not paired", func(f *Facts) {
			p := f.Peer.Pools["rbdpool"]
			p.PulledBy = nil
			f.Peer.Pools["rbdpool"] = p
		}, BlockReverseNotPaired},
		{"standby class", func(f *Facts) { delete(f.Peer.StorageClasses, "rbd") }, BlockStandbyClassMissing},
		{"conflicting claim", func(f *Facts) {
			f.Peer.Claims = append(f.Peer.Claims, ClaimFacts{Name: "data", UID: "x", VolumeName: "other-pv", Phase: "Bound"})
		}, BlockStandbyClaim},
		{"unbound standby claim", func(f *Facts) {
			f.Peer.Claims = append(f.Peer.Claims, ClaimFacts{Name: "data", UID: "x"})
		}, BlockStandbyClaim},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := protectedFacts()
			tc.mut(&f)
			p, _ := planOf(f, GroupRelocate)
			assert.Contains(t, blockerCodes(p), tc.want)
			assert.False(t, p.CanRun)
		})
	}
	t.Run("record missing", func(t *testing.T) {
		f := protectedFacts()
		f.repOf(SideHome, "wal").Recovery = nil
		p, _ := planOf(f, GroupRelocate)
		assert.Contains(t, blockerCodes(p), BlockRecoveryMissing)
	})
	t.Run("bound standby claim of the record is fine", func(t *testing.T) {
		f := protectedFacts()
		f.Peer.Claims = append(f.Peer.Claims, ClaimFacts{Name: "data", UID: "x", VolumeName: "pvc-data", Phase: "Bound"})
		p, _ := planOf(f, GroupRelocate)
		assert.True(t, p.CanRun, "%v", blockerCodes(p))
	})
	f := protectedFacts()
	p, _ := planOf(f, GroupRelocate)
	assert.Equal(t, SideHome, p.Source)
	assert.Equal(t, SidePeer, p.Target)
	assert.Len(t, p.Steps, 7)
	assert.Equal(t, ActionConsumers, p.Steps[0].Action)
}

func disconnectedHome(f *Facts, ago time.Duration) {
	f.Home.Agent.Connected = false
	f.Home.Agent.DisconnectedSince = ptr(f.Now.Add(-ago))
}

// Criteria 25 and 26: failover is offered after five minutes, or over a
// relocate stopped at its demotion; a connected agent is told to relocate.
func TestPlanFailoverOffered(t *testing.T) {
	f := protectedFacts()
	p, _ := planOf(f, GroupFailover)
	assert.Contains(t, blockerCodes(p), BlockUseRelocate)

	f = protectedFacts()
	disconnectedHome(&f, 4*time.Minute)
	p, _ = planOf(f, GroupFailover)
	assert.Contains(t, blockerCodes(p), BlockFailoverNotOffered)

	f = protectedFacts()
	disconnectedHome(&f, DisconnectedForFailover)
	p, _ = planOf(f, GroupFailover)
	require.True(t, p.CanRun, "%v", blockerCodes(p))
	assert.NotContains(t, blockerCodes(p), BlockAgentDisconnected, "only the standby's agent counts")
	assert.Equal(t, ApprovalFailover, p.Approval.Kind)
	assert.Equal(t, "home-c", p.Approval.Expect)
	assert.Equal(t, []string{GuardStatement}, p.Approval.Guards)
	assert.Equal(t, "The workloads of namespace app on cluster home-c are stopped, or its site is down", p.Approval.Statement)
	assert.Len(t, p.Steps, 3, "no fence step without a connected agent")

	// Criterion 26: loss windows from the last sync, and the failback note.
	require.Len(t, p.LossWindows, 2)
	assert.Equal(t, int64(540), *p.LossWindows[0].Seconds, "measured from what the standby holds, its image report of 9 minutes ago")
	assert.Equal(t, t0.Add(-9*time.Minute), *p.LossWindows[0].LastSyncedAt)
	assert.Contains(t, p.Notes[3], "failback will discard")

	// A claim never synced has an unknown window.
	f.repOf(SideHome, "wal").LastSyncTime = nil
	f.Peer.Images = map[string]ImageFacts{}
	p, _ = planOf(f, GroupFailover)
	assert.Nil(t, p.LossWindows[1].Seconds)

	// A standby without the claim's class, or with a conflicting claim, blocks.
	f = protectedFacts()
	disconnectedHome(&f, time.Hour)
	delete(f.Peer.StorageClasses, "rbd")
	p, _ = planOf(f, GroupFailover)
	assert.Contains(t, blockerCodes(p), BlockStandbyClassMissing)
	f = protectedFacts()
	disconnectedHome(&f, time.Hour)
	f.repOf(SideHome, "data").Recovery = nil
	p, _ = planOf(f, GroupFailover)
	assert.Contains(t, blockerCodes(p), BlockRecoveryMissing)
}

func stoppedRelocate(code string, step string, status string) *Run {
	r := &Run{ID: "run-open", Action: GroupRelocate, Phase: PhaseStopped, StopCode: code, Source: SideHome, Target: SidePeer, Version: 3,
		Claims: []RunClaim{{Name: "data"}, {Name: "wal"}}}
	r.Steps = stepsFor(GroupRelocate, SideHome, SidePeer, false, false)
	for i := range r.Steps {
		if r.Steps[i].Name == step {
			r.Steps[i].Status = status
			break
		}
		r.Steps[i].Status = StepSucceeded
	}
	return r
}

// Criterion 25: a relocate stopped at its demotion, or failed at the demote
// step, may be superseded, and the failover is offered with a connected agent.
func TestPlanFailoverSupersedesRelocate(t *testing.T) {
	for _, run := range []*Run{
		stoppedRelocate(StopDemotionPending, stepWaitDemotion, StepPending),
		stoppedRelocate(StopStepFailed, stepDemote, StepFailed),
		stoppedRelocate(StopStepRefused, stepDemote, StepRefused),
	} {
		f := protectedFacts()
		f.OpenRun = run
		// The relocate demoted the home's replications.
		f.repOf(SideHome, "data").State, f.repOf(SideHome, "wal").State = StateSecondary, StateSecondary
		p, _ := planOf(f, GroupFailover)
		assert.True(t, p.CanRun, "%v", blockerCodes(p))
		assert.Equal(t, "run-open", p.Supersedes)
		assert.Equal(t, SideHome, p.Source)
		assert.Equal(t, SidePeer, p.Target)
		assert.Equal(t, []string{GuardFence, GuardStatement}, p.Approval.Guards)
		assert.Len(t, p.Steps, 5)
	}
	// A relocate stopped elsewhere is an open run like any other.
	f := protectedFacts()
	f.OpenRun = stoppedRelocate(StopInUse, stepConsumers, StepRefused)
	p, _ := planOf(f, GroupFailover)
	assert.Contains(t, blockerCodes(p), BlockRunOpen)
	assert.Empty(t, p.Supersedes)
	// A running relocate is not superseded.
	f.OpenRun = stoppedRelocate(StopDemotionPending, stepWaitDemotion, StepPending)
	f.OpenRun.Phase = PhaseWaiting
	p, _ = planOf(f, GroupFailover)
	assert.Contains(t, blockerCodes(p), BlockRunOpen)
}

func splitFacts() Facts {
	f := failedOverFacts()
	f.Home.Cluster.ObservedAt = ptr(t0)
	for _, n := range []string{"data", "wal"} {
		rec := recFor(map[string]int{"data": 0, "wal": 1}[n], n)
		k := ImageKey(rec.Pool, rec.RadosNamespace, rec.Image)
		f.Home.Images[k] = ImageFacts{Primary: true}
		f.Peer.Images[k] = ImageFacts{Primary: true}
	}
	// The wal claim is no longer split: its image is not primary on the old side and its replication there is
	// demoted.
	rec := recFor(1, "wal")
	f.Home.Images[ImageKey(rec.Pool, rec.RadosNamespace, rec.Image)] = ImageFacts{}
	f.repOf(SideHome, "wal").StatusState = ReplicationStatusSecondary
	return f
}

// Criterion 29: failback needs a split group, resyncs the claims whose images
// are primary on both sides, and shows the window from the failover's promote.
func TestPlanFailback(t *testing.T) {
	f := protectedFacts()
	p, _ := planOf(f, GroupFailback)
	assert.Contains(t, blockerCodes(p), BlockNotSplit)

	f = splitFacts()
	p, g := planOf(f, GroupFailback)
	require.Equal(t, GroupSplit, g.State)
	assert.True(t, p.CanRun, "%v", blockerCodes(p))
	assert.Equal(t, []string{"data"}, p.Resync)
	assert.Equal(t, SideHome, p.Source, "the old active side")
	assert.Equal(t, SidePeer, p.Target)
	require.Len(t, p.LossWindows, 1)
	assert.Equal(t, int64(3600), *p.LossWindows[0].Seconds)
	assert.Equal(t, ApprovalFailback, p.Approval.Kind)
	assert.Equal(t, "discard", p.Approval.Word)
	assert.Len(t, p.Steps, 5, "no unfence step: the failover made no fence")

	f.LastRun.Fence = &RunFence{Side: SideHome, Name: "cefiro-fence-0123abcd", UID: "fu"}
	p, _ = planOf(f, GroupFailback)
	assert.Len(t, p.Steps, 6)
	assert.Equal(t, ActionUnfence, p.Steps[5].Action)

}

// Criterion 29: the state and the plan use one predicate. Both replications reading Primary make a claim split,
// so the failback lists it even when the old side's image report still says what it said before the failover.
func TestFailbackListsWhatTheGroupCallsSplit(t *testing.T) {
	f := failedOverFacts()
	f.Home.Cluster.ObservedAt = ptr(t0)
	f.reportedAfterTheRun()
	p, g := planOf(f, GroupFailback)
	require.Equal(t, GroupSplit, g.State)
	assert.Equal(t, "both", g.Claims[0].PrimaryOn)
	assert.True(t, p.CanRun, "%v", blockerCodes(p))
	assert.Equal(t, []string{"data", "wal"}, p.Resync)
	for _, w := range p.LossWindows {
		require.NotNil(t, w.Seconds)
	}
}

// Criterion 14: the approval each action asks for, and what CheckApproval
// accepts.
func TestCheckApproval(t *testing.T) {
	f := protectedFacts()
	p, _ := planOf(f, GroupRelocate)
	assert.Empty(t, CheckApproval(p, Approval{Typed: "app"}))
	assert.Empty(t, CheckApproval(p, Approval{Typed: "  app\n"}), "exact after TrimSpace")
	assert.NotEmpty(t, CheckApproval(p, Approval{Typed: "App"}))
	assert.NotEmpty(t, CheckApproval(p, Approval{}))
	p, _ = planOf(f, GroupUnprotect)
	assert.NotEmpty(t, CheckApproval(p, Approval{Typed: "other"}))
	assert.Empty(t, CheckApproval(p, Approval{Typed: "app"}))

	p, _ = planOf(unprotectedFacts(), GroupProtect)
	assert.Empty(t, CheckApproval(p, Approval{}), "the token alone")
	assert.Equal(t, ApprovalToken, p.Approval.Kind)

	f = protectedFacts()
	f.Home.Agent.Connected = true
	g := BuildGroup(testKey(), f)
	fo := BuildPlan(f, g, PlanRequest{Action: GroupFailover}) // blocked, but the approval spec is still shown
	assert.Equal(t, []string{GuardFence, GuardStatement}, fo.Approval.Guards)
	assert.NotEmpty(t, CheckApproval(fo, Approval{Typed: "home-c"}), "no guard")
	assert.Empty(t, CheckApproval(fo, Approval{Typed: "home-c", Guard: GuardFence}))
	assert.NotEmpty(t, CheckApproval(fo, Approval{Typed: "peer-c", Guard: GuardFence}))
	assert.NotEmpty(t, CheckApproval(fo, Approval{Typed: "home-c", Guard: GuardStatement, Statement: "stopped"}))
	assert.Empty(t, CheckApproval(fo, Approval{Typed: "home-c", Guard: GuardStatement, Statement: " " + fo.Approval.Statement + " "}))
	assert.NotEmpty(t, CheckApproval(fo, Approval{Typed: "home-c", Guard: "other"}))
	disconnectedHome(&f, time.Hour)
	fo = BuildPlan(f, BuildGroup(testKey(), f), PlanRequest{Action: GroupFailover})
	assert.NotEmpty(t, CheckApproval(fo, Approval{Typed: "home-c", Guard: GuardFence}), "no fence without a connected agent")

	fb, _ := planOf(splitFacts(), GroupFailback)
	ok := Approval{Typed: "app", Word: "discard", Claims: []string{"data"}}
	assert.Empty(t, CheckApproval(fb, ok))
	bad := ok
	bad.Word = "yes"
	assert.NotEmpty(t, CheckApproval(fb, bad))
	bad = ok
	bad.Claims = nil
	assert.NotEmpty(t, CheckApproval(fb, bad))
	bad.Claims = []string{"data", "data"}
	assert.NotEmpty(t, CheckApproval(fb, bad))
	bad.Claims = []string{"wal"}
	assert.NotEmpty(t, CheckApproval(fb, bad), "a claim whose image is not split")
	// Every split claim must be named: an unnamed one would stay primary on
	// the old active side and keep its fence (criterion 14).
	both := splitFacts()
	walRec := recFor(1, "wal")
	both.Home.Images[ImageKey(walRec.Pool, walRec.RadosNamespace, walRec.Image)] = ImageFacts{Primary: true}
	fb2, _ := planOf(both, GroupFailback)
	require.ElementsMatch(t, []string{"data", "wal"}, fb2.Resync)
	assert.Equal(t, "name every claim the plan resyncs", CheckApproval(fb2, ok))
	all := ok
	all.Claims = []string{"wal", "data"}
	assert.Empty(t, CheckApproval(fb2, all))
	bad = ok
	bad.Typed = "x"
	assert.NotEmpty(t, CheckApproval(fb, bad))
}

// Criterion 13: the review token binds the claims and replications with their
// resource versions, the FSIDs, blockers and the open run.
func TestReviewToken(t *testing.T) {
	base := func() Plan { p, _ := planOf(protectedFacts(), GroupRelocate); return p }
	b := base()
	assert.Equal(t, b.ReviewToken, base().ReviewToken, "deterministic")
	assert.NotEmpty(t, b.ReviewToken)
	muts := map[string]func(f *Facts){
		"replication version": func(f *Facts) { f.Home.Replications[0].ResourceVersion = "6" },
		"replication uid":     func(f *Facts) { f.Home.Replications[0].UID = "new" },
		"recovery record":     func(f *Facts) { f.Home.Replications[0].Recovery.Capacity = "2Gi" },
		"claim version":       func(f *Facts) { f.Home.Claims[0].ResourceVersion = "11" },
		"claim uid":           func(f *Facts) { f.Home.Claims[1].UID = "other" },
		"peer replication": func(f *Facts) {
			f.Peer.Replications = append(f.Peer.Replications, ReplicationFacts{Name: "x", UID: "u", ResourceVersion: "1"})
		},
		"home fsid": func(f *Facts) { f.Home.Cluster.FSID = "dddddddd-1111-4111-8111-111111111111" },
		"blockers":  func(f *Facts) { f.Peer.Agent.Connected = false },
	}
	for name, mut := range muts {
		f := protectedFacts()
		mut(&f)
		g := BuildGroup(testKey(), f)
		p := BuildPlan(f, g, PlanRequest{Action: GroupRelocate})
		assert.NotEqual(t, b.ReviewToken, p.ReviewToken, name)
	}
	other, _ := planOf(protectedFacts(), GroupUnprotect)
	assert.NotEqual(t, b.ReviewToken, other.ReviewToken, "the action")
}

// Criterion 10: the plan names what the run leaves to the operator and has one
// step per step the run makes.
func TestPlanNotesAndSteps(t *testing.T) {
	f := protectedFacts()
	p, _ := planOf(f, GroupRelocate)
	joined := ""
	for _, n := range p.Notes {
		joined += n + "\n"
	}
	assert.Contains(t, joined, "Stop the application")
	assert.Contains(t, joined, "start it on cluster peer-c")
	assert.Contains(t, joined, "bound to images it can no longer write")

	f.OpenRun = stoppedRelocate(StopStepFailed, stepDemote, StepFailed)
	failover, _ := planOf(f, GroupFailover)
	joined = strings.Join(failover.Notes, "\n")
	assert.Contains(t, joined, "prevent it from restarting or being rescheduled")
	assert.Contains(t, joined, "only the consumer addresses observed")
	assert.NotContains(t, joined, "images it can no longer write")

	// One PlanStep per step the run makes.
	for _, tc := range []struct {
		action string
		f      Facts
		guard  string
	}{
		{GroupRelocate, protectedFacts(), ""},
		{GroupUnprotect, protectedFacts(), ""},
		{GroupProtect, unprotectedFacts(), ""},
		{GroupFailback, splitFacts(), ""},
	} {
		p, g := planOf(tc.f, tc.action)
		r, err := NewRun(p, tc.f, g, runIDOfFence, "a", approveFor(p, tc.guard), t0)
		require.NoError(t, err, tc.action)
		require.Len(t, r.Steps, len(p.Steps), tc.action)
		for i, s := range r.Steps {
			assert.Equal(t, s.Side, p.Steps[i].Side)
			assert.Equal(t, s.Action, p.Steps[i].Action)
		}
	}
	fo := protectedFacts()
	fo.Home.Agent.Connected = true
	g := BuildGroup(testKey(), fo)
	pl := BuildPlan(fo, g, PlanRequest{Action: GroupFailover})
	// Fence guard: plan steps match the run's.
	pl.CanRun = true
	pl.Blockers = nil
	r, err := NewRun(pl, fo, g, runIDOfFence, "a", approveFor(pl, GuardFence), t0)
	require.NoError(t, err)
	assert.Len(t, r.Steps, len(pl.Steps))

	unk := BuildPlan(f, BuildGroup(testKey(), f), PlanRequest{Action: "nope"})
	assert.False(t, unk.CanRun)
	assert.Equal(t, BlockUnknownAction, unk.Blockers[0].Code)
}

// Criterion 24 (plan side): resume and abort need a stopped run.
func TestPlanResumeAbort(t *testing.T) {
	f := protectedFacts()
	p, _ := planOf(f, GroupResume)
	assert.Equal(t, []string{BlockNoRun}, blockerCodes(p))
	f.OpenRun = &Run{ID: "r", Phase: PhaseWaiting, Action: GroupRelocate}
	p, _ = planOf(f, GroupAbort)
	assert.Equal(t, []string{BlockRunNotStopped}, blockerCodes(p))
	f.OpenRun = stoppedRelocate(StopDemotionPending, stepWaitDemotion, StepPending)
	p, _ = planOf(f, GroupAbort)
	assert.True(t, p.CanRun, "%v", blockerCodes(p))
	assert.NotEmpty(t, p.ReviewToken)
	p, _ = planOf(f, GroupResume)
	assert.True(t, p.CanRun)
	f.OpenRun.PromoteSent = true
	p, _ = planOf(f, GroupAbort)
	assert.Equal(t, []string{BlockAbortTooLate}, blockerCodes(p))
	// A token bound to the run's version.
	f.OpenRun.PromoteSent = false
	a, _ := planOf(f, GroupAbort)
	f.OpenRun.Version++
	b, _ := planOf(f, GroupAbort)
	assert.NotEqual(t, a.ReviewToken, b.ReviewToken)
}

// Criteria 10 and 14: Rook names a CephCluster rook-ceph in every cluster, so two clusters of a group may share
// a name. The notes and the blockers then say which side and which agent they mean, and the failover approval
// types the cluster and its agent, so a typed name cannot be right for either side.
func TestNotesBlockersAndTheApprovalNameTheSideWhenBothClustersShareAName(t *testing.T) {
	same := func() Facts {
		f := protectedFacts()
		f.Home.Cluster.Name, f.Peer.Cluster.Name = "rook-ceph", "rook-ceph"
		f.Home.Agent.Name, f.Peer.Agent.Name = "lab-1", "lab-2"
		return f
	}
	notes := func(p Plan) string { return strings.Join(p.Notes, "\n") }

	p, _ := planOf(same(), GroupRelocate)
	assert.Contains(t, notes(p), "start it on cluster rook-ceph (peer side, agent lab-2) when the run ends")
	assert.Contains(t, notes(p), "Cluster rook-ceph (home side, agent lab-1) keeps its claims bound")

	f := same()
	disconnectedHome(&f, DisconnectedForFailover)
	p, _ = planOf(f, GroupFailover)
	require.True(t, p.CanRun, "%v", blockerCodes(p))
	assert.Equal(t, "rook-ceph@lab-1", p.Approval.Expect, "the active side's name is not the other side's")
	assert.Equal(t, "The workloads of namespace app on cluster rook-ceph@lab-1 are stopped, or its site is down", p.Approval.Statement)
	assert.NotEmpty(t, CheckApproval(p, Approval{Typed: "rook-ceph", Guard: GuardStatement, Statement: p.Approval.Statement}), "the bare name is no longer enough")
	assert.NotEmpty(t, CheckApproval(p, Approval{Typed: "rook-ceph@lab-2", Guard: GuardStatement, Statement: p.Approval.Statement}), "the other side's name is refused")
	assert.Empty(t, CheckApproval(p, Approval{Typed: "rook-ceph@lab-1", Guard: GuardStatement, Statement: p.Approval.Statement}))
	assert.Contains(t, notes(p), "A failback will discard the copies of cluster rook-ceph (home side, agent lab-1)")

	// Two agents that share a name are told apart by the start of their IDs.
	f = same()
	f.Home.Agent.Name, f.Peer.Agent.Name = "lab", "lab"
	f.Home.Agent.ID, f.Peer.Agent.ID = "aaaaaaaa-1111", "bbbbbbbb-2222"
	disconnectedHome(&f, DisconnectedForFailover)
	p, _ = planOf(f, GroupFailover)
	assert.Equal(t, "rook-ceph@aaaaaaaa", p.Approval.Expect)

	// A blocker names the side that causes it.
	f = same()
	f.Peer.Agent.Connected = false
	p, _ = planOf(f, GroupRelocate)
	var blocked []string
	for _, b := range p.Blockers {
		blocked = append(blocked, b.Message)
	}
	assert.Contains(t, strings.Join(blocked, "\n"), "The agent of cluster rook-ceph (peer side, agent lab-2) is not connected.")

	// With two names the typed text stays the cluster's name.
	f = protectedFacts()
	disconnectedHome(&f, DisconnectedForFailover)
	p, _ = planOf(f, GroupFailover)
	assert.Equal(t, "home-c", p.Approval.Expect)
}

// Criteria 17 and 19: a StorageClass of the right name on the standby that another driver provisions can never
// serve the recovered volume; the agent refuses it, but only after the application is stopped. The plan says so.
func TestPlanBlocksAStandbyClassOfAnotherDriver(t *testing.T) {
	other := func(f *Facts) {
		sc := f.Peer.StorageClasses["rbd"]
		sc.Provisioner = "rbd.csi.ceph.com"
		f.Peer.StorageClasses["rbd"] = sc
	}
	f := protectedFacts()
	other(&f)
	p, _ := planOf(f, GroupRelocate)
	assert.False(t, p.CanRun)
	assert.Contains(t, blockerCodes(p), BlockStandbyDriverMismatch)
	assert.NotContains(t, blockerCodes(p), BlockStandbyClassMissing)
	var msg string
	for _, b := range p.Blockers {
		if b.Code == BlockStandbyDriverMismatch {
			msg = b.Message
			assert.Equal(t, SidePeer, b.Side)
			assert.NotEmpty(t, b.Claim)
		}
	}
	assert.Contains(t, msg, `"rbd.csi.ceph.com"`)
	assert.Contains(t, msg, `"rook-ceph.rbd.csi.ceph.com"`)

	f = protectedFacts()
	other(&f)
	disconnectedHome(&f, time.Hour)
	p, _ = planOf(f, GroupFailover)
	assert.Contains(t, blockerCodes(p), BlockStandbyDriverMismatch)

	// Protect compares the standby's class with the active side's, as there is no record yet.
	f = unprotectedFacts()
	other(&f)
	p, _ = planOf(f, GroupProtect)
	assert.False(t, p.CanRun)
	assert.Contains(t, blockerCodes(p), BlockStandbyDriverMismatch)

	// A missing class stays its own blocker, and equal drivers block nothing.
	f = protectedFacts()
	delete(f.Peer.StorageClasses, "rbd")
	p, _ = planOf(f, GroupRelocate)
	assert.Contains(t, blockerCodes(p), BlockStandbyClassMissing)
	assert.NotContains(t, blockerCodes(p), BlockStandbyDriverMismatch)
	p, _ = planOf(protectedFacts(), GroupRelocate)
	assert.True(t, p.CanRun, "%v", blockerCodes(p))
}

// Criterion 10: Cefiro creates no namespace, so the notes of a relocate and a failover say it must exist on the
// side that takes over.
func TestTheTargetNamespaceNoteSaysCefiroCreatesNone(t *testing.T) {
	p, _ := planOf(protectedFacts(), GroupRelocate)
	assert.Contains(t, strings.Join(p.Notes, "\n"), "Cefiro creates no namespace: namespace app must already exist on cluster peer-c (peer side, agent peer-c), or the run stops at its dry run.")
	f := protectedFacts()
	disconnectedHome(&f, DisconnectedForFailover)
	p, _ = planOf(f, GroupFailover)
	assert.Contains(t, strings.Join(p.Notes, "\n"), "namespace app must already exist on cluster peer-c (peer side, agent peer-c)")
	p, _ = planOf(splitFacts(), GroupFailback)
	assert.NotContains(t, strings.Join(p.Notes, "\n"), "creates no namespace", "a failback recovers no claim")
}

// Criterion 26: a failover is offered only after the active agent was gone for 5 minutes, so the stored
// replication time of the lost side is at least that old. The window is measured from what the standby holds.
func TestTheLossWindowIsMeasuredFromWhatTheStandbyHolds(t *testing.T) {
	f := protectedFacts()
	disconnectedHome(&f, 10*time.Minute)
	key := ImageKey("rbdpool", "", recFor(0, "data").Image)
	im := f.Peer.Images[key]
	im.LastSyncedAt = ptr(t0.Add(-time.Minute))
	f.Peer.Images[key] = im
	p, g := planOf(f, GroupFailover)
	require.True(t, p.CanRun, "%v", blockerCodes(p))
	require.Len(t, p.LossWindows, 2)
	assert.Equal(t, int64(60), *p.LossWindows[0].Seconds)
	assert.Equal(t, t0.Add(-time.Minute), *p.LossWindows[0].LastSyncedAt)
	assert.Equal(t, int64(540), *p.LossWindows[1].Seconds, "the other claim: the standby's report is the later one")
	assert.Equal(t, t0.Add(-time.Minute), *g.Claims[0].LastSyncedAt, "the group row agrees with the plan")

	// A standby copy older than the stored time does not make the window longer than the stored one says.
	im.LastSyncedAt = ptr(t0.Add(-time.Hour))
	f.Peer.Images[key] = im
	p, _ = planOf(f, GroupFailover)
	assert.Equal(t, int64(600), *p.LossWindows[0].Seconds)

	// No report of the standby: the stored time.
	delete(f.Peer.Images, key)
	p, _ = planOf(f, GroupFailover)
	assert.Equal(t, int64(600), *p.LossWindows[0].Seconds)
}

// Criteria 26 and 32 (D8): the stored CephCluster says host networking, where the agent always refuses the fence,
// so the plan offers the statement only and lists no fence step.
func TestNoFenceIsOfferedOnAHostNetworkCluster(t *testing.T) {
	run := func(hostNet bool) Plan {
		f := protectedFacts()
		f.OpenRun = stoppedRelocate(StopDemotionPending, stepWaitDemotion, StepPending)
		f.repOf(SideHome, "data").State, f.repOf(SideHome, "wal").State = StateSecondary, StateSecondary
		f.Home.Cluster.HostNetwork = hostNet
		p, _ := planOf(f, GroupFailover)
		require.True(t, p.CanRun, "%v", blockerCodes(p))
		return p
	}
	p := run(false)
	assert.Equal(t, []string{GuardFence, GuardStatement}, p.Approval.Guards)
	assert.Len(t, p.Steps, 5)

	p = run(true)
	assert.Equal(t, []string{GuardStatement}, p.Approval.Guards)
	assert.Len(t, p.Steps, 3, "no fence and no wait for it")
	for _, s := range p.Steps {
		assert.NotEqual(t, ActionFence, s.Action)
	}
	assert.Contains(t, strings.Join(p.Notes, "\n"), "runs on host networking, so no fence is offered")
	assert.NotEmpty(t, CheckApproval(p, Approval{Typed: p.Approval.Expect, Guard: GuardFence}), "the fence is not a choice of this plan")
}

// Criteria 12 and 24: the namespace's open run with another peer blocks this
// group's runs and shows the group in progress, but this group has no run to
// resume, abort or supersede.
func TestTheRunOfAnotherPeerBlocksButIsNotTheGroups(t *testing.T) {
	f := protectedFacts()
	f.OtherRun = stoppedRelocate(StopDemotionPending, stepWaitDemotion, StepPending)
	f.repOf(SideHome, "data").State, f.repOf(SideHome, "wal").State = StateSecondary, StateSecondary
	for _, action := range RunActions {
		p, _ := planOf(f, action)
		assert.Contains(t, blockerCodes(p), BlockRunOpen, action)
		assert.Empty(t, p.Supersedes, action)
	}
	for _, action := range []string{GroupResume, GroupAbort} {
		p, _ := planOf(f, action)
		assert.Contains(t, blockerCodes(p), BlockNoRun, action)
	}
	_, g := planOf(f, GroupRelocate)
	assert.Equal(t, GroupInProgress, g.State)
	assert.Nil(t, g.OpenRun)
}

func TestProtectRequiresOneReplicationSecretPerSide(t *testing.T) {
	for _, side := range []string{SideHome, SidePeer} {
		for _, field := range []string{"name", "namespace"} {
			t.Run(side+"/"+field, func(t *testing.T) {
				f := unprotectedFacts()
				f.Home.Claims[1].StorageClass = "wal-class"
				for _, site := range []*Side{&f.Home, &f.Peer} {
					sc := site.StorageClasses["rbd"]
					sc.Name = "wal-class"
					site.StorageClasses[sc.Name] = sc
				}
				// Independent credentials per site are supported if every claim on that site uses them.
				for name, sc := range f.Peer.StorageClasses {
					sc.SecretName = "peer-secret"
					f.Peer.StorageClasses[name] = sc
				}
				run, plan, _ := startRun(f, GroupProtect, "")
				require.True(t, plan.CanRun)
				for _, target := range []string{SideHome, SidePeer} {
					_, why := protectInput(run, f, target, target == SideHome)
					require.Empty(t, why)
				}
				sc := f.sp(side).StorageClasses["wal-class"]
				if field == "name" {
					sc.SecretName = "wal-secret"
				} else {
					sc.SecretNamespace = "wal-secrets"
				}
				f.sp(side).StorageClasses["wal-class"] = sc
				plan, _ = planOf(f, GroupProtect)
				require.False(t, plan.CanRun)
				require.Contains(t, plan.Blockers, Blocker{Code: BlockReplicationSecretMismatch, Claim: "wal", Side: side,
					Message: fmt.Sprintf("Claim wal requires a different replication Secret than claim data on %s.", f.label(side))})
				for _, target := range []string{SideHome, SidePeer} {
					_, why := protectInput(run, f, target, target == SideHome)
					assert.Contains(t, why, "Claim wal")
				}
			})
		}
	}
}

func TestFailbackKeepsPromotionAcrossUnrelatedRuns(t *testing.T) {
	f := splitFacts()
	f.LastMove = f.LastRun
	f.LastRun = &Run{Action: GroupProtect, Outcome: RunSucceeded, EndedAt: ptr(t0.Add(-time.Minute))}
	f.reportedAfterTheRun()
	p, g := planOf(f, GroupFailback)
	require.True(t, p.CanRun, "%v", p.Blockers)
	require.Equal(t, SidePeer, g.Active)
	require.Equal(t, SideHome, p.Source)
	p, _ = planOf(f, GroupProtect)
	require.False(t, p.CanRun)
	f.LastMove = nil
	p, _ = planOf(f, GroupFailback)
	require.False(t, p.CanRun)
}

func TestFailoverCanReplaceStoppedRunAfterSiteLoss(t *testing.T) {
	for _, action := range []string{GroupProtect, GroupRelocate} {
		f := protectedFacts()
		if action == GroupProtect {
			f.Home.Replications = f.Home.Replications[:1]
		}
		r, _, _ := startRun(f, action, "")
		w, ff := newWorld(f)
		ff.Home.Agent.Connected = false
		ff.Home.Agent.DisconnectedSince = ptr(ff.Now)
		r, _ = drive(r, w, 400, nil)
		require.Equal(t, PhaseStopped, r.Phase)
		ff.OpenRun = &r
		ff.Now = ff.Now.Add(time.Hour)
		p, _ := planOf(*ff, GroupFailover)
		if action == GroupProtect {
			require.NotContains(t, blockerCodes(p), BlockRunOpen)
			require.Contains(t, blockerCodes(p), "recovery_record_missing")
		} else {
			require.True(t, p.CanRun, "%v", p.Blockers)
		}
		require.Equal(t, SideHome, p.Source)
		require.Equal(t, r.ID, p.Supersedes)
		r.PromoteSent = true
		p, _ = planOf(*ff, GroupFailover)
		require.False(t, p.CanRun)
	}
}
