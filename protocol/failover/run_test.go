package failover

import (
	"encoding/json"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func actions(cmds []Command) []string {
	var out []string
	for _, c := range cmds {
		out = append(out, fmt.Sprintf("%s:%s", c.Side, c.Action))
	}
	return out
}

func newWorld(f Facts) (*world, *Facts) { ff := f; return &world{f: &ff}, &ff }

// Criteria 20, 21 and 23: a relocate reads the consumers, dry-runs the
// recovery, demotes, waits for the demotion read, recovers and promotes
// unforced, and waits for Primary.
func TestRelocateRun(t *testing.T) {
	f := protectedFacts()
	r, _, _ := startRun(f, GroupRelocate, "")
	w, _ := newWorld(f)
	r, sent := drive(r, w, 200, nil)
	assert.Equal(t, PhaseEnded, r.Phase)
	assert.Equal(t, RunSucceeded, r.Outcome)

	var seq []string
	for _, c := range sent {
		if c.Action != ActionImageState {
			seq = append(seq, fmt.Sprintf("%s:%s", c.Side, c.Action))
		}
	}
	assert.Equal(t, []string{"home:consumers", "peer:recover_claims", "home:set_state", "peer:recover_claims", "peer:set_state"}, seq)
	// The dry run, the demotion, the promote.
	assert.True(t, sent[1].Input.DryRun)
	assert.Equal(t, StateSecondary, sent[2].Input.State)
	var promote Command
	var promoteAt, readAt, sourceReadAt, standbyReads int
	for i, c := range sent {
		if c.Action == ActionImageState && c.Side == SideHome {
			assert.Zero(t, standbyReads, "the active side names its demotion before the standby is asked")
			for _, ci := range c.Input.Claims {
				assert.Nil(t, ci.Demotion, "the active side is asked, not told")
			}
			sourceReadAt = i
		}
		if c.Action == ActionImageState && c.Side == SidePeer {
			standbyReads++
			for _, ci := range c.Input.Claims {
				assert.Equal(t, w.demotionOf(ci.Name), ci.Demotion, "the standby is asked for the demotion the active side named")
			}
			readAt = i
		}
		if c.Action == ActionSetState && c.Input.State == StatePrimary {
			promote, promoteAt = c, i
		}
	}
	require.Positive(t, standbyReads, "the demotion read goes to the standby")
	assert.Greater(t, readAt, sourceReadAt, "the standby's read follows the active side's")
	assert.Greater(t, sourceReadAt, 2, "the active side is read after its demotion")
	assert.Greater(t, promoteAt, readAt, "the promote follows the live read")
	for _, ci := range promote.Input.Claims {
		require.NotNil(t, ci.Demotion, "the promote names the demotion its guard proves")
		assert.Equal(t, w.demotionOf(ci.Name), ci.Demotion)
	}
	assert.False(t, promote.Input.Force, "a relocate never forces")
	assert.False(t, promote.Input.Restore)
	require.Len(t, promote.Input.Claims, 2)
	assert.True(t, promote.Input.Claims[0].Create)
	assert.Equal(t, LegacyClassName("1h"), promote.Input.Claims[0].Class)
	assert.NotNil(t, promote.Input.Claims[0].Recovery)
	assert.True(t, r.PromoteSent)
	assert.NotEmpty(t, r.Images[SidePeer])
	assert.NotEmpty(t, r.Images[SideHome])
	for _, c := range sent {
		assert.NoError(t, ValidateInput(c.Action, c.Input), c.Action)
	}
	// The recovery carries the stored claim's spec.
	assert.Equal(t, []string{"ReadWriteOnce"}, sent[1].Input.Claims[0].Spec.AccessModes)
	assert.Equal(t, "rbd", sent[1].Input.Claims[0].Spec.StorageClass)
}

func TestPromotionWaitsForTheRecoveredClaimToBind(t *testing.T) {
	f := protectedFacts()
	r, _, _ := startRun(f, GroupRelocate, "")
	w, facts := newWorld(f)
	hook := func(c Command, _ Run) (*Result, bool) {
		if c.Action != ActionRecoverClaims || c.Input.DryRun {
			return nil, false
		}
		res := w.apply(c, recMap(*facts))
		facts.Peer.Claims[0].Phase = "Pending"
		return res, true
	}
	r, commands := drive(r, w, 160, hook)
	require.Equal(t, StopPromotionPending, r.StopCode, r.Message)
	for _, cmd := range commands {
		require.False(t, cmd.Action == ActionSetState && cmd.Side == SidePeer)
	}
	facts.Peer.Claims[0].Phase = "Bound"
	r, why := Resume(r, facts.Now)
	require.Empty(t, why)
	r, _ = drive(r, w, 160, nil)
	require.Equal(t, RunSucceeded, r.Outcome, r.Message)
}

// Criterion 20: any consumer stops the run in_use before a write, naming it;
// resume reads again.
func TestRelocateConsumersStop(t *testing.T) {
	f := protectedFacts()
	r, _, _ := startRun(f, GroupRelocate, "")
	w, _ := newWorld(f)
	busy := true
	hook := func(cmd Command, r Run) (*Result, bool) {
		if cmd.Action == ActionConsumers && busy {
			return &Result{Protocol: 1, Action: ActionConsumers, Consumers: []Consumer{{Claim: "data", Kind: ConsumerPod, Name: "db-0", Node: "n1"}}}, true
		}
		return nil, false
	}
	r, sent := drive(r, w, 50, hook)
	assert.Equal(t, PhaseStopped, r.Phase)
	assert.Equal(t, StopInUse, r.StopCode)
	assert.Contains(t, r.Message, "db-0")
	require.Len(t, r.Consumers, 1)
	assert.Equal(t, []string{"home:consumers"}, actions(sent), "nothing written")

	busy = false
	r, code := Resume(r, w.f.Now)
	require.Empty(t, code)
	r, sent = drive(r, w, 200, hook)
	assert.Equal(t, RunSucceeded, r.Outcome)
	assert.Equal(t, ActionConsumers, sent[0].Action)
}

// Criteria 21, 22 (domain side) and 24: the promote never goes while the
// demotion read does not show the demotion; the wait expires into
// demotion_pending with the replications' messages; resume waits again; abort
// restores.
func TestRelocateDemotionPendingResumeAbort(t *testing.T) {
	f := protectedFacts()
	f.repOf(SideHome, "data").Message = "waiting for the peer"
	r, _, _ := startRun(f, GroupRelocate, "")
	w, _ := newWorld(f)
	notReceived := func(cmd Command, r Run) (*Result, bool) {
		if cmd.Action == ActionImageState {
			res := w.apply(cmd, recMap(*w.f))
			for i := range res.Images {
				res.Images[i].DemotionReceived = false
			}
			return res, true
		}
		return nil, false
	}
	r, sent := drive(r, w, 400, notReceived)
	assert.Equal(t, StopDemotionPending, r.StopCode)
	assert.Contains(t, r.Message, "data: waiting for the peer")
	assert.False(t, r.PromoteSent)
	for _, c := range sent {
		assert.False(t, c.Action == ActionSetState && c.Input.State == StatePrimary, "no promote")
	}
	stoppedAt := w.f.Now

	// Resume waits again, from a fresh start.
	r2, code := Resume(r, w.f.Now)
	require.Empty(t, code)
	assert.Nil(t, r2.WaitSince)
	assert.Equal(t, PhaseRunning, r2.Phase)
	assert.Equal(t, StepPending, r2.Steps[3].Status)
	assert.Greater(t, w.f.Now.Sub(stoppedAt)+1, time.Duration(0))

	// Abort restores the active side, unforced, with Restore.
	r3, code := Abort(r, w.f.Now)
	require.Empty(t, code)
	assert.Equal(t, PhaseRunning, r3.Phase)
	last := r3.Steps[len(r3.Steps)-1]
	assert.Equal(t, stepRestore, last.Name)
	assert.Equal(t, SideHome, last.Side)
	w.f.repOf(SideHome, "data").State = StateSecondary
	w.f.repOf(SideHome, "wal").State = StateSecondary
	r3, sent = drive(r3, w, 50, nil)
	assert.Equal(t, PhaseEnded, r3.Phase)
	assert.Equal(t, RunAborted, r3.Outcome)
	require.Len(t, sent, 1)
	assert.Equal(t, SideHome, sent[0].Side)
	assert.Equal(t, StatePrimary, sent[0].Input.State)
	assert.True(t, sent[0].Input.Restore)
	assert.False(t, sent[0].Input.Force)
	assert.Equal(t, StatePrimary, w.f.repOf(SideHome, "data").State)
}

// Criterion 24: a promotion wait that expires stops promotion_pending.
func TestPromotionPending(t *testing.T) {
	f := protectedFacts()
	r, _, _ := startRun(f, GroupRelocate, "")
	w, _ := newWorld(f)
	hook := func(cmd Command, r Run) (*Result, bool) {
		if cmd.Action == ActionSetState && cmd.Input.State == StatePrimary {
			res := w.apply(cmd, recMap(*w.f))
			for _, n := range []string{"data", "wal"} {
				w.f.repOf(SidePeer, n).StatusState = ReplicationStatusUnknown
				w.f.repOf(SidePeer, n).Message = "stuck"
			}
			return res, true
		}
		return nil, false
	}
	r, _ = drive(r, w, 400, hook)
	assert.Equal(t, StopPromotionPending, r.StopCode)
	assert.Contains(t, r.Message, "stuck")
	// Abort is too late: the promote was sent.
	_, code := Abort(r, w.f.Now)
	assert.Equal(t, BlockAbortTooLate, code)
}

// Criterion 24: abort rules.
func TestAbortRules(t *testing.T) {
	now := t0
	stopped := func(action string) Run {
		r := Run{Action: action, Phase: PhaseStopped, StopCode: StopStepFailed, Source: SideHome, Target: SidePeer, ID: runIDOfFence,
			Claims: []RunClaim{{Name: "data"}}}
		r.Steps = stepsFor(action, SideHome, SidePeer, false, false)
		return r
	}
	_, code := Abort(Run{Phase: PhaseWaiting}, now)
	assert.Equal(t, BlockRunNotStopped, code)

	r, code := Abort(stopped(GroupFailover), now)
	assert.Empty(t, code)
	assert.Equal(t, PhaseEnded, r.Phase)
	assert.Equal(t, RunAborted, r.Outcome)

	fo := stopped(GroupFailover)
	fo.Fence = &RunFence{Side: SideHome, Name: "f"}
	_, code = Abort(fo, now)
	assert.Equal(t, BlockAbortTooLate, code, "a fence was made")
	fo = stopped(GroupFailover)
	fo.PromoteSent = true
	_, code = Abort(fo, now)
	assert.Equal(t, BlockAbortTooLate, code)
	for _, a := range []string{GroupProtect, GroupUnprotect, GroupFailback} {
		_, code = Abort(stopped(a), now)
		assert.Equal(t, BlockAbortTooLate, code, a)
	}
	rl := stopped(GroupRelocate)
	early, code := Abort(rl, now)
	require.Empty(t, code)
	require.Equal(t, PhaseEnded, early.Phase)
	require.False(t, early.hasStep(stepRestore))
	rl.PromoteSent = true
	_, code = Abort(rl, now)
	assert.Equal(t, BlockAbortTooLate, code)
	rl = stopped(GroupRelocate)
	rl.Steps[0].Status = StepUncertain
	_, code = Abort(rl, now)
	assert.Equal(t, BlockStepUnsettled, code)

	rl = stopped(GroupRelocate)
	rl.Steps[0].Status, rl.Steps[1].Status, rl.Steps[2].Status = StepSucceeded, StepSucceeded, StepFailed
	ab, code := Abort(rl, now)
	assert.Empty(t, code)
	require.Len(t, ab.Steps, 3, "the unfinished steps are dropped and the restore added")
	assert.Equal(t, stepRestore, ab.Steps[2].Name)
	_, code = Abort(ab, now)
	assert.NotEmpty(t, code, "abort does not stack restores")
}

// Criterion 27: a failover that chose the fence fences the old active side,
// waits for Succeeded, recovers, and forces the promote only then.
func TestFailoverWithFence(t *testing.T) {
	f := protectedFacts()
	// Source connected: offer through a stopped relocate that failed to demote.
	f.OpenRun = stoppedRelocate(StopStepFailed, stepDemote, StepFailed)
	p, g := planOf(f, GroupFailover)
	require.True(t, p.CanRun, "%v", blockerCodes(p))
	r, err := NewRun(p, f, g, runIDOfFence, "actor", approveFor(p, GuardFence), t0)
	require.NoError(t, err)
	f.OpenRun = nil
	w, _ := newWorld(f)
	r, sent := drive(r, w, 200, nil)
	assert.Equal(t, RunSucceeded, r.Outcome)
	assert.Equal(t, []string{"home:fence", "peer:recover_claims", "peer:set_state"}, actions(sent))
	assert.True(t, sent[2].Input.Force)
	assert.Equal(t, StatePrimary, sent[2].Input.State)
	require.NotNil(t, r.Fence)
	assert.Equal(t, FenceName(runIDOfFence), r.Fence.Name)
	assert.NotEmpty(t, r.Fence.UID)
	assert.Equal(t, []string{"10.0.0.1/32"}, r.Fence.CIDRs)
	require.NotNil(t, r.PromotedAt)
	assert.Empty(t, r.Statement)
	assert.True(t, r.PromoteSent)

	// The fence refused: the run stops fence_refused, nothing was promoted, and
	// the failover can be aborted.
	f2 := protectedFacts()
	f2.OpenRun = stoppedRelocate(StopStepFailed, stepDemote, StepFailed)
	p, g = planOf(f2, GroupFailover)
	r, err = NewRun(p, f2, g, runIDOfFence, "actor", approveFor(p, GuardFence), t0)
	require.NoError(t, err)
	f2.OpenRun = nil
	w, _ = newWorld(f2)
	refuse := func(cmd Command, r Run) (*Result, bool) {
		if cmd.Action == ActionFence {
			return &Result{Protocol: 1, Action: ActionFence, Code: CodeHostNetwork, Message: "host networking"}, true
		}
		return nil, false
	}
	// The hook answers as not started, through Answered's flag.
	r2, sent := driveRefusal(r, w, refuse)
	assert.Equal(t, StopFenceRefused, r2.StopCode)
	assert.Equal(t, []string{"home:fence"}, actions(sent))
	ab, code := Abort(r2, w.f.Now)
	assert.Empty(t, code)
	assert.Equal(t, RunAborted, ab.Outcome)
}

// driveRefusal drives like drive, answering a hooked send as refused before
// any write.
func driveRefusal(r Run, w *world, hook func(Command, Run) (*Result, bool)) (Run, []Command) {
	var sent []Command
	for pass := 0; pass < 50; pass++ {
		w.f.Now = w.f.Now.Add(20 * time.Second)
		r = Settle(r, *w.f)
		d := Next(r, *w.f)
		r = Apply(r, d, w.f.Now)
		if d.End != "" || d.Stop != "" {
			return r, sent
		}
		if d.Send == nil {
			continue
		}
		r = Sent(r, d.Step, fmt.Sprintf("c%d", pass), w.f.Now)
		sent = append(sent, *d.Send)
		if res, ok := hook(*d.Send, r); ok {
			r = Answered(r, d.Step, res, true, "", w.f.Now)
			continue
		}
		r = Answered(r, d.Step, w.apply(*d.Send, recMap(*w.f)), false, "", w.f.Now)
	}
	return r, sent
}

// Criterion 27: with a disconnected active agent the statement is recorded and
// the promote is forced without a fence.
func TestFailoverWithStatement(t *testing.T) {
	f := protectedFacts()
	disconnectedHome(&f, time.Hour)
	r, _, _ := startRun(f, GroupFailover, GuardStatement)
	assert.Equal(t, "The workloads of namespace app on cluster home-c are stopped, or its site is down", r.Statement)
	assert.Equal(t, GuardStatement, r.Approval.Guard)
	assert.Empty(t, r.Approval.ReviewToken, "the token is not recorded")
	assert.Equal(t, "actor", r.Actor)
	w, _ := newWorld(f)
	r, sent := drive(r, w, 200, nil)
	assert.Equal(t, RunSucceeded, r.Outcome)
	assert.Equal(t, []string{"peer:recover_claims", "peer:set_state"}, actions(sent))
	assert.True(t, sent[1].Input.Force)
	assert.Nil(t, r.Fence)
	for _, c := range sent {
		assert.NotEqual(t, ActionFence, c.Action)
	}
}

// A forced promote never goes without the approval's guard (invariant).
func TestForcedPromoteNeedsGuard(t *testing.T) {
	f := protectedFacts()
	disconnectedHome(&f, time.Hour)
	r, _, _ := startRun(f, GroupFailover, GuardStatement)
	r.Statement = ""
	r.Steps[0].Status = StepSucceeded
	d := Next(r, f)
	assert.Equal(t, StopStepRefused, d.Stop)
	assert.Nil(t, d.Send)

	// A fence guard without a held fence is refused as well.
	f2 := protectedFacts()
	f2.OpenRun = stoppedRelocate(StopStepFailed, stepDemote, StepFailed)
	p, g := planOf(f2, GroupFailover)
	r, err := NewRun(p, f2, g, runIDOfFence, "a", approveFor(p, GuardFence), t0)
	require.NoError(t, err)
	r.Steps[0].Status, r.Steps[1].Status, r.Steps[2].Status = StepSucceeded, StepSucceeded, StepSucceeded
	f2.OpenRun = nil
	d = Next(r, f2)
	assert.Equal(t, StopStepRefused, d.Stop)
}

// Criterion 27: when the approval chose the fence and the source is still connected, a fence that is gone or
// replaced before the forced promote stops the run with nothing promoted; the operator's earlier word is not a
// statement, so a failover needs a new approval.
func TestForcedPromoteStopsWhenTheFenceIsGoneWhileTheSourceIsConnected(t *testing.T) {
	for name, change := range map[string]func(fences []FenceFacts) []FenceFacts{
		"gone":     func([]FenceFacts) []FenceFacts { return nil },
		"replaced": func(fences []FenceFacts) []FenceFacts { fences[0].UID = "someone-elses"; return fences },
		"unfenced": func(fences []FenceFacts) []FenceFacts { fences[0].State = "Unfenced"; return fences },
	} {
		t.Run(name, func(t *testing.T) {
			f := protectedFacts()
			f.OpenRun = stoppedRelocate(StopStepFailed, stepDemote, StepFailed)
			p, g := planOf(f, GroupFailover)
			r, err := NewRun(p, f, g, runIDOfFence, "actor", approveFor(p, GuardFence), t0)
			require.NoError(t, err)
			f.OpenRun = nil
			w, _ := newWorld(f)
			r, sent := drive(r, w, 200, func(cmd Command, _ Run) (*Result, bool) {
				if cmd.Action == ActionRecoverClaims {
					w.f.Home.Fences = change(slices.Clone(w.f.Home.Fences))
				}
				return nil, false
			})
			assert.Equal(t, StopStepRefused, r.StopCode, r.Message)
			assert.Contains(t, r.Message, "needs a new approval")
			assert.Equal(t, []string{"home:fence", "peer:recover_claims"}, actions(sent), "nothing is promoted")
			assert.False(t, r.PromoteSent)
		})
	}
	t.Run("a disconnected source is not read", func(t *testing.T) {
		f := protectedFacts()
		f.OpenRun = stoppedRelocate(StopStepFailed, stepDemote, StepFailed)
		p, g := planOf(f, GroupFailover)
		r, err := NewRun(p, f, g, runIDOfFence, "actor", approveFor(p, GuardFence), t0)
		require.NoError(t, err)
		f.OpenRun = nil
		w, _ := newWorld(f)
		r, sent := drive(r, w, 200, func(cmd Command, _ Run) (*Result, bool) {
			if cmd.Action == ActionRecoverClaims {
				w.f.Home.Fences, w.f.Home.Agent.Connected = nil, false
			}
			return nil, false
		})
		assert.Equal(t, RunSucceeded, r.Outcome, r.Message)
		assert.Equal(t, []string{"home:fence", "peer:recover_claims", "peer:set_state"}, actions(sent))
	})
}

// A legacy answer has no evidence of the direction in which the fence changed.
func TestUnfencingSuccessDoesNotAuthorizeFailoverAfterDisconnect(t *testing.T) {
	f := protectedFacts()
	f.OpenRun = stoppedRelocate(StopStepFailed, stepDemote, StepFailed)
	r, _, _ := startRun(f, GroupFailover, GuardFence)
	f.OpenRun = nil
	w, _ := newWorld(f)
	r, sent := drive(r, w, 400, func(cmd Command, _ Run) (*Result, bool) {
		if cmd.Action != ActionFence {
			return nil, false
		}
		result := w.apply(cmd, recMap(*w.f))
		result.Fence.Confirmed = false // the older agent returned only Succeeded
		w.f.Home.Fences[0].State = "Unfenced"
		w.f.Home.Agent.Connected = false
		return result, true
	})
	require.Equal(t, StopFencePending, r.StopCode, r.Message)
	require.Equal(t, []string{"home:fence"}, actions(sent))
	require.False(t, r.PromoteSent)
}

func TestAReportedReplacementPermanentlyRevokesTheRunsFence(t *testing.T) {
	f := protectedFacts()
	f.OpenRun = stoppedRelocate(StopStepFailed, stepDemote, StepFailed)
	r, _, _ := startRun(f, GroupFailover, GuardFence)
	name := FenceName(r.ID)
	r.Fence = &RunFence{Side: r.Source, Name: name, UID: "original", Confirmed: true, Observed: true}
	wait := r.step(stepWaitFence)
	wait.Status, wait.EndedAt = StepSucceeded, ptr(t0)
	original := FenceFacts{Name: name, UID: "original", Generation: 1, State: FenceStateFenced, Result: "Succeeded", ReportedAt: ptr(t0)}
	replacement := original
	replacement.UID, replacement.ReportedAt = "replacement", ptr(t0.Add(time.Second))
	f.Home.Agent.Connected = false // the replacement was persisted before the agent disconnected
	f.Home.Fences = []FenceFacts{replacement}
	r = Settle(r, f)
	require.True(t, r.Fence.Revoked)
	for _, connected := range []bool{false, true} {
		f.Home.Fences, f.Home.Agent.Connected = []FenceFacts{original}, connected
		r = Settle(r, f)
		require.False(t, waitFenceHolds(r, f))
		require.False(t, fenceHeld(r))
	}
}

// Criterion 27 (audit 2026-11-18 C028, review): the agent's answer brings the fence's Succeeded before the inventory
// has reported it, so a fence the stored facts have never shown is "not observed yet", not "gone": the promote waits,
// up to the wait limit (fence_pending, nothing promoted), and goes once the inventory shows it. A row of its name
// with another UID, or its own fence without Succeeded, stops the run only when it was reported after the run's wait
// for the fence ended. An empty result can arrive late and the worker waits for confirmation.
func TestForcedPromoteWaitsForAFenceTheInventoryHasNotReportedYet(t *testing.T) {
	type pass struct {
		r    Run
		sent []Command
	}
	// run drives a fence failover whose fence the inventory does not show; reveal(i, waitEnded) may change the
	// source's stored fences before pass i.
	run := func(t *testing.T, passes int, reveal func(f *Facts, i int, hidden FenceFacts, waitEnded *time.Time)) pass {
		f := protectedFacts()
		f.OpenRun = stoppedRelocate(StopStepFailed, stepDemote, StepFailed)
		p, g := planOf(f, GroupFailover)
		r, err := NewRun(p, f, g, runIDOfFence, "actor", approveFor(p, GuardFence), t0)
		require.NoError(t, err)
		f.OpenRun = nil
		w, _ := newWorld(f)
		recs := recMap(*w.f)
		var hidden FenceFacts
		var sent []Command
		for i := 0; i < passes; i++ {
			w.f.Now = w.f.Now.Add(20 * time.Second)
			var waitEnded *time.Time
			if st := r.step(stepWaitFence); st != nil {
				waitEnded = st.EndedAt
			}
			if hidden.UID != "" {
				reveal(w.f, i, hidden, waitEnded)
			}
			r = Settle(r, *w.f)
			d := Next(r, *w.f)
			r = Apply(r, d, w.f.Now)
			if d.End != "" || d.Stop != "" {
				break
			}
			if d.Send == nil {
				continue
			}
			r = Sent(r, d.Step, fmt.Sprintf("cmd-%d", i), w.f.Now)
			sent = append(sent, *d.Send)
			res := w.apply(*d.Send, recs)
			if d.Send.Action == ActionFence {
				// The agent answered Succeeded; the inventory has not reported the fence yet.
				hidden, w.f.Home.Fences = w.f.Home.Fences[0], nil
			}
			r = Answered(r, d.Step, res, false, "", w.f.Now)
		}
		return pass{r, sent}
	}

	t.Run("waits, then promotes once the inventory shows it", func(t *testing.T) {
		got := run(t, 200, func(f *Facts, i int, hidden FenceFacts, _ *time.Time) {
			if i == 30 && len(f.Home.Fences) == 0 {
				f.Home.Fences = []FenceFacts{hidden}
			}
		})
		assert.Equal(t, RunSucceeded, got.r.Outcome, got.r.Message)
		assert.Equal(t, []string{"home:fence", "peer:recover_claims", "peer:set_state"}, actions(got.sent))
	})

	t.Run("never shown: fence_pending at the limit, nothing promoted", func(t *testing.T) {
		got := run(t, 400, func(*Facts, int, FenceFacts, *time.Time) {})
		assert.Equal(t, StopFencePending, got.r.StopCode, got.r.Message)
		assert.Equal(t, []string{"home:fence", "peer:recover_claims"}, actions(got.sent))
		assert.False(t, got.r.PromoteSent)
	})

	for name, change := range map[string]func(fe *FenceFacts){
		"another UID":       func(fe *FenceFacts) { fe.UID = "someone-elses" },
		"without Succeeded": func(fe *FenceFacts) { fe.Result = "" },
	} {
		t.Run(name+", reported before the wait ended: waits", func(t *testing.T) {
			got := run(t, 400, func(f *Facts, _ int, hidden FenceFacts, waitEnded *time.Time) {
				if waitEnded == nil {
					return
				}
				fe := hidden
				change(&fe)
				fe.ReportedAt = ptr(waitEnded.Add(-time.Second))
				f.Home.Fences = []FenceFacts{fe}
			})
			assert.Equal(t, StopFencePending, got.r.StopCode, got.r.Message)
			assert.False(t, got.r.PromoteSent)
		})
		t.Run(name+", reported after the wait ended", func(t *testing.T) {
			got := run(t, 400, func(f *Facts, _ int, hidden FenceFacts, waitEnded *time.Time) {
				if waitEnded == nil {
					return
				}
				fe := hidden
				change(&fe)
				fe.ReportedAt = ptr(waitEnded.Add(time.Second))
				f.Home.Fences = []FenceFacts{fe}
			})
			if name == "without Succeeded" {
				assert.Equal(t, StopFencePending, got.r.StopCode, got.r.Message)
			} else {
				assert.Equal(t, StopStepRefused, got.r.StopCode, got.r.Message)
				assert.Contains(t, got.r.Message, "needs a new approval")
			}
			assert.False(t, got.r.PromoteSent)
		})
	}
}

func TestLateIncompleteFenceCanRecoverBeforePromotion(t *testing.T) {
	f := protectedFacts()
	f.OpenRun = stoppedRelocate(StopStepFailed, stepDemote, StepFailed)
	r, _, _ := startRun(f, GroupFailover, GuardFence)
	name := FenceName(r.ID)
	r.Fence = &RunFence{Side: r.Source, Name: name, UID: "original", Confirmed: true}
	wait := r.step(stepWaitFence)
	wait.Status, wait.EndedAt = StepSucceeded, ptr(t0)
	current := FenceFacts{Name: name, UID: "original", State: FenceStateFenced, Generation: 1, ReportedAt: ptr(t0.Add(time.Second))}
	for _, connected := range []bool{true, false} {
		f.Home.Agent.Connected = connected
		f.Home.Fences = []FenceFacts{current}
		r = Settle(r, f)
		gone, soft := fenceObservation(r, f)
		require.True(t, gone && soft, "a pending result cannot yet authorize promotion")
		require.False(t, r.Fence.Revoked)
	}
	current.Result = "Succeeded"
	f.Home.Fences = []FenceFacts{current}
	r = Settle(r, f)
	gone, _ := fenceObservation(r, f)
	require.False(t, gone)
	require.True(t, fenceHeld(r))
}

func splitWithFence() Facts {
	f := splitFacts()
	f.repOf(SideHome, "wal").State = StateSecondary
	f.repOf(SideHome, "wal").StatusState = ReplicationStatusSecondary
	f.LastRun.Fence = &RunFence{Side: SideHome, Name: FenceName(runIDOfFence), UID: "fence-uid", Result: "Succeeded"}
	f.Home.Fences = []FenceFacts{{Name: FenceName(runIDOfFence), UID: "fence-uid", Result: "Succeeded", State: FenceStateFenced}}
	return f
}

// Criteria 30, 31 and 33: a failback reads the consumers on the old active
// side, demotes and resyncs there only the approved claims, and removes the
// failover's fence by UID once the replications are secondary.
func TestFailbackRun(t *testing.T) {
	f := splitWithFence()
	r, p, _ := startRun(f, GroupFailback, "")
	require.Equal(t, []string{"data"}, p.Resync)
	require.Len(t, r.Claims, 1, "only the approved claims")
	assert.True(t, r.Claims[0].Resync)
	require.NotNil(t, r.Fence)
	w, _ := newWorld(f)
	r, sent := drive(r, w, 300, nil)
	assert.Equal(t, RunSucceeded, r.Outcome, r.Message)

	var seq []string
	for _, c := range sent {
		if c.Action == ActionImageState {
			assert.Equal(t, SideHome, c.Side, "the resync wait reads the side that resyncs")
			continue
		}
		seq = append(seq, fmt.Sprintf("%s:%s:%s", c.Side, c.Action, c.Input.State))
		assert.Equal(t, SideHome, c.Side, "a failback writes only the old active side")
		for _, ci := range c.Input.Claims {
			assert.Equal(t, "data", ci.Name)
		}
	}
	assert.Equal(t, []string{"home:consumers:", "home:set_state:secondary", "home:set_state:resync", "home:unfence:"}, seq)
	last := sent[len(sent)-1]
	assert.Equal(t, "fence-uid", last.Input.FenceUID)
	assert.Equal(t, FenceName(runIDOfFence), last.Input.FenceName)
	assert.Empty(t, w.f.Home.Fences)
}

// Criterion 33: unfence waits while a replication of the fenced side is not
// secondary.
func TestUnfenceWaitsForSecondary(t *testing.T) {
	f := splitWithFence()
	r, _, _ := startRun(f, GroupFailback, "")
	for i := range r.Steps[:5] {
		r.Steps[i].Status = StepSucceeded
	}
	f.repOf(SideHome, "wal").StatusState = ReplicationStatusPrimary
	d := Next(r, f)
	assert.Nil(t, d.Send)
	assert.Positive(t, d.Wait)
	f.repOf(SideHome, "wal").StatusState = ReplicationStatusSecondary
	f.repOf(SideHome, "data").StatusState = ReplicationStatusSecondary
	d = Next(r, f)
	require.NotNil(t, d.Send)
	assert.Equal(t, ActionUnfence, d.Send.Action)
	// Without the UID nothing is unfenced.
	r.Fence.UID = ""
	d = Next(r, f)
	assert.Nil(t, d.Send)
	assert.Equal(t, StopStepRefused, d.Stop)
}

// Criterion 31: a resync goes only to the failback's source, only to approved
// claims; a primary side is never a target.
func TestResyncOnlyApproved(t *testing.T) {
	f := splitWithFence()
	r, _, _ := startRun(f, GroupFailback, "")
	for i := range r.Steps[:3] {
		r.Steps[i].Status = StepSucceeded
	}
	d := Next(r, f)
	require.NotNil(t, d.Send)
	assert.Equal(t, SideHome, d.Send.Side)
	assert.Equal(t, StateResync, d.Send.Input.State)
	require.Len(t, d.Send.Input.Claims, 1)
	assert.Equal(t, "data", d.Send.Input.Claims[0].Name)

	// A resync step aimed at the target is refused.
	r.Steps[3].Side = SidePeer
	d = Next(r, f)
	assert.Nil(t, d.Send)
	assert.Equal(t, StopStepRefused, d.Stop)

	// A claim not in the approval is never resynced.
	r.Steps[3].Side = SideHome
	r.Approval.Claims = nil
	d = Next(r, f)
	assert.Nil(t, d.Send)
	// A resync in another action is refused.
	r.Approval.Claims = []string{"data"}
	r.Action = GroupRelocate
	d = Next(r, f)
	assert.Nil(t, d.Send)
}

// Criterion 30: a failback stops in_use before any write.
func TestFailbackInUse(t *testing.T) {
	f := splitWithFence()
	r, _, _ := startRun(f, GroupFailback, "")
	w, _ := newWorld(f)
	hook := func(cmd Command, r Run) (*Result, bool) {
		if cmd.Action == ActionConsumers {
			return &Result{Protocol: 1, Action: ActionConsumers, Consumers: []Consumer{{Claim: "data", Kind: ConsumerClient, Name: "10.1.1.1", Address: "10.1.1.1"}}}, true
		}
		return nil, false
	}
	r, sent := drive(r, w, 20, hook)
	assert.Equal(t, StopInUse, r.StopCode)
	assert.Len(t, sent, 1)
}

// Criteria 16, 17 (domain side) and 18: protect prepares both sides, then
// creates the replications on the active side; unprotect deletes by UID.
func TestProtectAndUnprotectRuns(t *testing.T) {
	f := unprotectedFacts()
	r, _, _ := startRun(f, GroupProtect, "")
	r.Interval = "5m"
	w, _ := newWorld(f)
	r, sent := drive(r, w, 50, nil)
	assert.Equal(t, RunSucceeded, r.Outcome)
	require.Len(t, sent, 2)
	assert.Equal(t, SidePeer, sent[0].Side, "the standby is prepared first, without claims")
	assert.Empty(t, sent[0].Input.Claims)
	assert.Equal(t, SideHome, sent[1].Side)
	require.Len(t, sent[1].Input.Claims, 2)
	for _, c := range sent {
		assert.NoError(t, ValidateInput(c.Action, c.Input))
		assert.Equal(t, ClassName("5m", MirroringModeSnapshot, SecretRef{"rook-ceph", "csi-secret"}, SecretRef{"rook-ceph", "csi-secret"}), c.Input.Class.Name,
			"one class name on both sides")
		assert.Equal(t, "rook-ceph.rbd.csi.ceph.com", c.Input.Class.Provisioner)
		assert.Equal(t, "csi-secret", c.Input.Class.SecretName)
		assert.Equal(t, MappingName(GroupValue(homeFSID, peerFSID)), c.Input.Mapping.Name)
		assert.Equal(t, "rook-ceph", c.Input.Mapping.Namespace)
	}
	assert.Equal(t, [][2]int{{2, 1}}, sent[0].Input.Mapping.PoolIDs, "this side's pool ID first")
	assert.Equal(t, [][2]int{{1, 2}}, sent[1].Input.Mapping.PoolIDs)

	// Unprotect: by UID only.
	f = protectedFacts()
	r, _, _ = startRun(f, GroupUnprotect, "")
	w, _ = newWorld(f)
	r, sent = drive(r, w, 20, nil)
	assert.Equal(t, RunSucceeded, r.Outcome)
	require.Len(t, sent, 1)
	assert.Equal(t, ActionUnprotect, sent[0].Action)
	assert.Equal(t, SideHome, sent[0].Side)
	for _, c := range sent[0].Input.Claims {
		assert.Equal(t, "rep-"+c.Name, c.ReplicationUID)
	}
	assert.Empty(t, w.f.Home.Replications)
}

// Criterion 17: the class name carries a hash of the mirroring mode and of both sides' replication secrets, so two
// groups with the same interval and a different secret or mode never share a class.
func TestClassNameDiscriminatesTheSecretsAndTheMode(t *testing.T) {
	a, b := SecretRef{"rook-ceph", "csi-secret"}, SecretRef{"rook-ceph-2", "csi-secret"}
	name := ClassName("1h", MirroringModeSnapshot, a, b)
	assert.Regexp(t, `^cefiro-rbd-1h-[0-9a-f]{8}$`, name)
	assert.Equal(t, name, ClassName("1h", MirroringModeSnapshot, b, a), "both sides name it alike")
	assert.NotEqual(t, name, ClassName("1h", MirroringModeSnapshot, a, a), "another secret namespace")
	assert.NotEqual(t, name, ClassName("1h", MirroringModeSnapshot, a, SecretRef{"rook-ceph-2", "other"}), "another secret name")
	assert.NotEqual(t, name, ClassName("1h", "journal", a, b), "another mode")
	assert.NotEqual(t, name, ClassName("2h", MirroringModeSnapshot, a, b), "another interval")
	assert.True(t, ValidClassName(name, "1h"))
	assert.True(t, ValidClassName(LegacyClassName("1h"), "1h"), "the legacy name stays valid")
	assert.False(t, ValidClassName(name, "2h"))
	assert.False(t, ValidClassName("cefiro-rbd-1h-xyz", "1h"))
}

// Criterion 17: a group whose replications already name the legacy class cefiro-rbd-<interval> keeps it; a group
// without one gets the hashed name.
func TestProtectKeepsTheLegacyClassOfAGroupProtectedUnderIt(t *testing.T) {
	f := protectedFacts()
	r := Run{Action: GroupProtect, Interval: "1h", Source: SidePeer, Target: SideHome, Claims: []RunClaim{{Name: "data", ClaimUID: "claim-data"}}}
	for _, side := range []string{SideHome, SidePeer} {
		in, why := protectInput(r, f, side, side == SideHome)
		require.Empty(t, why)
		assert.Equal(t, LegacyClassName("1h"), in.Class.Name, side)
		assert.NoError(t, ValidateInput(ActionProtect, in))
	}

	f = unprotectedFacts()
	r.ClassHash = true
	in, why := protectInput(r, f, SideHome, true)
	require.Empty(t, why)
	assert.Equal(t, ClassName("1h", MirroringModeSnapshot, SecretRef{"rook-ceph", "csi-secret"}, SecretRef{"rook-ceph", "csi-secret"}), in.Class.Name)
}

// Criterion 17 (audit 2026-11-18 A010, review): an agent built before the hashed name validates protect's class as
// cefiro-rbd-<interval> and refuses any other, so the hashed name is sent only when both clusters' agents advertise
// rbd-mirror-failover-class-hash-v1; otherwise both sides get the legacy name, as before, and the protect works. The
// decision is taken when the run starts and stored with it, so an agent updated during the run changes nothing, and
// a run stored before the decision existed reads as legacy.
func TestProtectSendsTheHashedNameOnlyWhenBothAgentsTakeIt(t *testing.T) {
	legacyAgentAccepts := func(in Input) bool { return in.Class != nil && in.Class.Name == LegacyClassName(in.Class.Interval) }
	without := func(a *AgentFacts) {
		a.Capabilities = slices.DeleteFunc(slices.Clone(a.Capabilities), func(c string) bool { return c == CapabilityClassHash })
	}
	for name, tc := range map[string]struct{ home, peer bool }{"both": {true, true}, "home only": {true, false}, "peer only": {false, true}, "neither": {false, false}} {
		t.Run(name, func(t *testing.T) {
			f := unprotectedFacts()
			if !tc.home {
				without(&f.Home.Agent)
			}
			if !tc.peer {
				without(&f.Peer.Agent)
			}
			r, _, _ := startRun(f, GroupProtect, "")
			assert.Equal(t, tc.home && tc.peer, r.ClassHash)
			want := LegacyClassName(r.Interval)
			if tc.home && tc.peer {
				want = ClassName(r.Interval, MirroringModeSnapshot, SecretRef{"rook-ceph", "csi-secret"}, SecretRef{"rook-ceph", "csi-secret"})
			}
			w, _ := newWorld(f)
			// The agent of the other side is updated during the run: the stored decision stands.
			r, sent := drive(r, w, 50, func(cmd Command, _ Run) (*Result, bool) {
				w.f.Home.Agent.Capabilities = append(slices.Clone(w.f.Home.Agent.Capabilities), CapabilityClassHash)
				w.f.Peer.Agent.Capabilities = append(slices.Clone(w.f.Peer.Agent.Capabilities), CapabilityClassHash)
				return nil, false
			})
			assert.Equal(t, RunSucceeded, r.Outcome, r.Message)
			require.Len(t, sent, 2)
			for _, c := range sent {
				assert.Equal(t, want, c.Input.Class.Name, "one class name on both sides")
				assert.NoError(t, ValidateInput(c.Action, c.Input))
				if !tc.home || !tc.peer {
					assert.True(t, legacyAgentAccepts(c.Input), "an agent not yet updated takes the protect")
				}
			}
		})
	}

	var stored Run
	require.NoError(t, json.Unmarshal([]byte(`{"interval":"1h","source":"peer","target":"home","claims":[{"name":"data"}],"steps":[]}`), &stored))
	assert.False(t, stored.ClassHash, "a run stored before the decision existed reads as legacy")
}

// Criteria 12 and 27: a step to a disconnected agent or one without the
// capability waits up to the limit, then stops; a GitOps side stops at once.
func TestNextGating(t *testing.T) {
	f := protectedFacts()
	r, _, _ := startRun(f, GroupRelocate, "")
	f.Home.Agent.Connected = false
	d := Next(r, f)
	assert.Nil(t, d.Send)
	assert.Positive(t, d.Wait)
	r = Apply(r, d, f.Now)
	require.NotNil(t, r.WaitSince)
	f.Now = f.Now.Add(WaitLimit)
	d = Next(r, f)
	assert.Equal(t, StopDisconnected, d.Stop)

	f = protectedFacts()
	r, _, _ = startRun(f, GroupRelocate, "")
	f.Home.Agent.Capabilities = nil
	r = Apply(r, Next(r, f), f.Now)
	f.Now = f.Now.Add(WaitLimit + time.Second)
	assert.Equal(t, StopCapability, Next(r, f).Stop)

	f = protectedFacts()
	r, _, _ = startRun(f, GroupRelocate, "")
	r.Steps[0].Status = StepSucceeded // the consumers read is not a mutation
	f.Peer.Agent.ExecutesVolumes = ptr(false)
	assert.Equal(t, StopGitOps, Next(r, f).Stop)
	f.Peer.Agent.ExecutesVolumes = nil
	assert.Equal(t, StopGitOps, Next(r, f).Stop)
	f.Peer.Agent.ExecutesVolumes = ptr(true)
	f.Home.Agent.ExecutesVolumes = ptr(false)
	assert.NotNil(t, Next(r, f).Send, "a read of a GitOps side still goes")
}

// Criterion 34: Answered's mapping of the agent's answer.
func TestAnswered(t *testing.T) {
	f := protectedFacts()
	base, _, _ := startRun(f, GroupRelocate, "")
	sentAt := func(i int) Run { return Sent(base, i, "c1", t0) }
	now := t0.Add(time.Second)

	// Sent records the command and sets PromoteSent for the promote.
	r := sentAt(5)
	assert.True(t, r.PromoteSent)
	assert.Equal(t, StepSent, r.Steps[5].Status)
	assert.Equal(t, "c1", r.Steps[5].CommandID)
	assert.False(t, sentAt(2).PromoteSent)

	// Success.
	r = Answered(sentAt(2), 2, &Result{Protocol: 1, Action: ActionSetState, Claims: []ClaimResult{{Name: "data", Outcome: OutcomePatched, ReplicationUID: "ru"}}}, false, "", now)
	assert.Equal(t, StepSucceeded, r.Steps[2].Status)
	assert.Equal(t, "ru", r.Claims[0].SourceReplicationUID)
	// Transport error, not started: pending, attempts counted, three stop.
	r = Answered(sentAt(2), 2, nil, true, "dial failed", now)
	assert.Equal(t, StepPending, r.Steps[2].Status)
	assert.Equal(t, 1, r.Steps[2].Attempts)
	assert.Empty(t, r.Steps[2].CommandID)
	r.Steps[2].Attempts = 2
	r = Answered(Sent(r, 2, "c2", t0), 2, nil, true, "dial failed", now)
	assert.Equal(t, StepFailed, r.Steps[2].Status)
	assert.Equal(t, PhaseStopped, r.Phase)
	assert.Equal(t, StopStepFailed, r.StopCode)
	// Transport error otherwise: uncertain, no stop.
	r = Answered(sentAt(2), 2, nil, false, "connection reset", now)
	assert.Equal(t, StepUncertain, r.Steps[2].Status)
	assert.NotEqual(t, PhaseStopped, r.Phase)
	// Refusals.
	refuse := func(i int, code string, notStarted bool) Run {
		return Answered(sentAt(i), i, &Result{Protocol: 1, Code: code, Message: "no"}, notStarted, "", now)
	}
	r = refuse(5, CodePeerStillPrimary, true)
	assert.Equal(t, StepRefused, r.Steps[5].Status)
	assert.Equal(t, StopPeerStillPrimary, r.StopCode)
	r = refuse(2, CodeClassMissing, true)
	assert.Equal(t, StopStepRefused, r.StopCode)
	fo := protectedFacts()
	fo.OpenRun = stoppedRelocate(StopStepFailed, stepDemote, StepFailed)
	p, g := planOf(fo, GroupFailover)
	fr, err := NewRun(p, fo, g, runIDOfFence, "a", approveFor(p, GuardFence), t0)
	require.NoError(t, err)
	r = Answered(Sent(fr, 0, "c", t0), 0, &Result{Protocol: 1, Code: CodeNoConsumerNodes}, true, "", now)
	assert.Equal(t, StopFenceRefused, r.StopCode)
	// A failure that may have written.
	r = refuse(2, CodeKubernetesFailure, false)
	assert.Equal(t, StepFailed, r.Steps[2].Status)
	assert.Equal(t, StopStepFailed, r.StopCode)
	// A claim outcome refused or failed names the claims.
	r = Answered(sentAt(4), 4, &Result{Protocol: 1, Claims: []ClaimResult{{Name: "wal", Outcome: OutcomeRefused, Code: CodeClaimConflict, Message: "taken"}}}, false, "", now)
	assert.Equal(t, StepRefused, r.Steps[4].Status)
	assert.Contains(t, r.Message, "wal")
	r = Answered(sentAt(4), 4, &Result{Protocol: 1, Claims: []ClaimResult{{Name: "wal", Outcome: OutcomeFailed, Code: CodeCephFailure}}}, false, "", now)
	assert.Equal(t, StepFailed, r.Steps[4].Status)
	assert.Equal(t, StopStepFailed, r.StopCode)
	// A consumers answer with consumers is in_use and recorded.
	r = Answered(sentAt(0), 0, &Result{Protocol: 1, Consumers: []Consumer{{Claim: "data", Kind: ConsumerPod, Name: "p"}}}, false, "", now)
	assert.Equal(t, StopInUse, r.StopCode)
	assert.Len(t, r.Consumers, 1)
	// A failover's promote records PromotedAt and fence data.
	pf := fr
	r = Answered(Sent(pf, 3, "c", t0), 3, &Result{Protocol: 1}, false, "", now)
	require.NotNil(t, r.PromotedAt)
	assert.Equal(t, now, *r.PromotedAt)
	r = Answered(Sent(fr, 0, "c", t0), 0, &Result{Protocol: 1, Fence: &FenceResult{Name: FenceName(runIDOfFence), UID: "fu", CIDRs: []string{"10.0.0.2/32"}}}, false, "", now)
	require.NotNil(t, r.Fence)
	assert.Equal(t, "fu", r.Fence.UID)
	// Answering does not alter the input run.
	assert.Equal(t, StepPending, base.Steps[2].Status)
}

// Criterion 34: a step left sent or uncertain is settled from the stored
// facts, never sent while it is, and replayed under its ID after five minutes.
func TestSettle(t *testing.T) {
	f := protectedFacts()
	base, _, _ := startRun(f, GroupRelocate, "")
	for i := 0; i < 2; i++ {
		base.Steps[i].Status = StepSucceeded
	}
	// Demote left uncertain, its effect shown in the facts.
	r := Sent(base, 2, "cmd-x", f.Now)
	r = Answered(r, 2, nil, false, "reset", f.Now)
	require.Equal(t, StepUncertain, r.Steps[2].Status)
	d := Next(r, f)
	assert.Nil(t, d.Send, "never sent while uncertain")
	assert.Positive(t, d.Wait)
	sentOnly := Sent(base, 2, "cmd-y", f.Now)
	d = Next(sentOnly, f)
	assert.Nil(t, d.Send, "never sent while sent and unanswered")
	assert.Positive(t, d.Wait)
	later0 := f
	later0.Now = f.Now.Add(WaitLimit)
	assert.Equal(t, StopStepUncertain, Next(sentOnly, later0).Stop)

	shown := f
	hs := make([]ReplicationFacts, len(f.Home.Replications))
	copy(hs, f.Home.Replications)
	for i := range hs {
		hs[i].State = StateSecondary
	}
	shown.Home.Replications = hs
	shown.Now = f.Now.Add(time.Second)
	s := Settle(r, shown)
	assert.Equal(t, StepSucceeded, s.Steps[2].Status)

	// Not shown: it stays for five minutes, then goes back under its ID.
	assert.Equal(t, StepUncertain, Settle(r, f).Steps[2].Status)
	later := f
	later.Now = f.Now.Add(5 * time.Minute)
	s = Settle(r, later)
	assert.Equal(t, StepPending, s.Steps[2].Status)
	assert.Equal(t, "cmd-x", s.Steps[2].CommandID)
	d = Next(s, later)
	require.NotNil(t, d.Send)
	assert.Equal(t, "cmd-x", d.CommandID, "a replay keeps the ID")

	// A read goes back to pending at once.
	rr := Sent(base, 0, "cmd-r", f.Now)
	rr.Steps[0].Status = StepUncertain
	assert.Equal(t, StepPending, Settle(rr, f).Steps[0].Status)
	rw := base
	rw.Steps[0].Status, rw.Steps[1].Status, rw.Steps[2].Status = StepSucceeded, StepSucceeded, StepSucceeded
	rw = Sent(rw, 3, "cmd-w", f.Now)
	assert.Equal(t, StepPending, Settle(rw, f).Steps[3].Status)

	// Effects per step: recover, fence, unfence, unprotect.
	rec := Sent(base, 4, "c", f.Now)
	assert.Equal(t, StepSent, Settle(rec, f).Steps[4].Status)
	pf := shown
	pf.Peer.Claims = []ClaimFacts{{Name: "data", VolumeName: "pvc-data", Phase: "Bound"}, {Name: "wal", VolumeName: "pvc-wal", Phase: "Pending"}}
	assert.Equal(t, StepSent, Settle(rec, pf).Steps[4].Status, "prebinding does not establish recovery")
	pf.Peer.Claims[1].Phase = "Bound"
	assert.Equal(t, StepSucceeded, Settle(rec, pf).Steps[4].Status)
	pf.Peer.Claims = []ClaimFacts{{Name: "data", VolumeName: "pvc-data", Phase: "Bound"}, {Name: "wal", VolumeName: "other", Phase: "Bound"}}
	assert.Equal(t, StepSent, Settle(rec, pf).Steps[4].Status, "a claim bound to another volume is not the effect")

	fo := protectedFacts()
	fo.OpenRun = stoppedRelocate(StopStepFailed, stepDemote, StepFailed)
	p, g := planOf(fo, GroupFailover)
	fr, _ := NewRun(p, fo, g, runIDOfFence, "a", approveFor(p, GuardFence), t0)
	fr = Sent(fr, 0, "c", f.Now)
	ff := protectedFacts()
	assert.Equal(t, StepSent, Settle(fr, ff).Steps[0].Status)
	ff.Home.Fences = []FenceFacts{{Name: FenceName(runIDOfFence), UID: "fu", Result: "Succeeded"}}
	assert.Equal(t, StepSent, Settle(fr, ff).Steps[0].Status, "a fence of the same name without this run's labels is not its effect")
	ff.Home.Fences[0].Labels = CefiroLabels(ff.groupValue())
	ff.Home.Fences[0].Labels[RunLabel] = runIDOfFence
	s = Settle(fr, ff)
	assert.Equal(t, StepSucceeded, s.Steps[0].Status)
	assert.Equal(t, "fu", s.Fence.UID, "the UID is recorded from the facts")

	uf := protectedFacts()
	ur, _, _ := startRun(uf, GroupUnprotect, "")
	ur = Sent(ur, 0, "c", f.Now)
	assert.Equal(t, StepSent, Settle(ur, uf).Steps[0].Status)
	uf.Home.Replications = nil
	assert.Equal(t, StepSucceeded, Settle(ur, uf).Steps[0].Status)
}

// Criterion 24: resume turns the stopped step back to pending and resets its
// attempts and wait.
func TestResume(t *testing.T) {
	f := protectedFacts()
	r, _, _ := startRun(f, GroupRelocate, "")
	_, code := Resume(r, t0)
	assert.Equal(t, BlockRunNotStopped, code)
	r.Steps[0].Status = StepSucceeded
	r.Steps[1].Status, r.Steps[1].Attempts, r.Steps[1].Message = StepRefused, 2, "no"
	r.Steps[1].CommandID = "old"
	r.Phase, r.StopCode, r.WaitSince = PhaseStopped, StopStepRefused, ptr(t0)
	r2, code := Resume(r, t0.Add(time.Minute))
	require.Empty(t, code)
	assert.Equal(t, StepPending, r2.Steps[1].Status)
	assert.Zero(t, r2.Steps[1].Attempts)
	assert.Empty(t, r2.Steps[1].CommandID)
	assert.Nil(t, r2.WaitSince)
	assert.Equal(t, PhaseRunning, r2.Phase)
	assert.Empty(t, r2.StopCode)
	assert.Equal(t, StepRefused, r.Steps[1].Status, "the input is not changed")
}

// Criteria 14 and 15 (domain side): NewRun refuses a blocked plan and a wrong
// approval, and records the approved claims of a failback.
func TestNewRunRefuses(t *testing.T) {
	f := protectedFacts()
	p, g := planOf(f, GroupRelocate)
	_, err := NewRun(p, f, g, "id", "a", Approval{Typed: "wrong"}, t0)
	assert.Error(t, err)
	p.CanRun = false
	_, err = NewRun(p, f, g, "id", "a", Approval{Typed: "app"}, t0)
	assert.Error(t, err)
	p.Action = GroupResume
	_, err = NewRun(p, f, g, "id", "a", Approval{}, t0)
	assert.Error(t, err)

	f = splitWithFence()
	fp, fg := planOf(f, GroupFailback)
	_, err = NewRun(fp, f, fg, "id", "a", Approval{Typed: "app", Word: "discard", Claims: []string{"wal"}}, t0)
	assert.Error(t, err, "a claim the plan does not resync")
	r, err := NewRun(fp, f, fg, "id", "a", approveFor(fp, ""), t0)
	require.NoError(t, err)
	assert.Equal(t, fg.Key, r.Key)
	assert.Equal(t, "cl-home-c", r.Home.ClusterID)
	assert.Equal(t, PhaseRunning, r.Phase)
}

// Criterion 25: superseding a relocate ends it as failed.
func TestSupersede(t *testing.T) {
	r := Supersede(*stoppedRelocate(StopDemotionPending, stepWaitDemotion, StepPending), t0)
	assert.Equal(t, PhaseEnded, r.Phase)
	assert.Equal(t, RunFailed, r.Outcome)
	require.NotNil(t, r.EndedAt)
}

// Criterion 27: the fence wait holds only for the fence the run made. Once its
// UID is recorded, a fence of the run's name with another UID, made or
// replaced by someone else, does not hold it.
func TestWaitFenceHoldsOnlyForTheRunsFenceUID(t *testing.T) {
	f := protectedFacts()
	r := Run{ID: runIDOfFence, Source: SideHome}
	f.Home.Fences = []FenceFacts{{Name: FenceName(runIDOfFence), UID: "other", Generation: 1, State: FenceStateFenced, Result: "Succeeded"}}
	assert.False(t, waitFenceHolds(r, f), "a successful fence needs a recorded identity")

	r.Fence = &RunFence{Side: SideHome, Name: FenceName(runIDOfFence), UID: "fu"}
	assert.False(t, waitFenceHolds(r, f), "a replaced fence does not hold the wait")

	f.Home.Fences = append(f.Home.Fences, FenceFacts{Name: FenceName(runIDOfFence), UID: "fu", Generation: 1, State: FenceStateFenced, Result: "Succeeded"})
	assert.True(t, waitFenceHolds(r, f))
	for _, change := range []func(*FenceFacts){
		func(fe *FenceFacts) { fe.State = "Unfenced" },
		func(fe *FenceFacts) { fe.Generation = 0 },
		func(fe *FenceFacts) { fe.Generation = 2 },
		func(fe *FenceFacts) { fe.Terminating = true },
	} {
		bad := f.Home.Fences[1]
		change(&bad)
		f.Home.Fences = []FenceFacts{f.Home.Fences[0], bad}
		assert.False(t, waitFenceHolds(r, f))
		f.Home.Fences[1] = FenceFacts{Name: FenceName(runIDOfFence), UID: "fu", Generation: 1, State: FenceStateFenced, Result: "Succeeded"}
	}
	r.Fence.Result = "Succeeded" // a legacy agent did not say what operation succeeded
	f.Home.Fences = nil
	assert.False(t, waitFenceHolds(r, f))
	r.Steps = []Step{{Name: stepWaitFence, Status: StepSucceeded}}
	assert.False(t, fenceHeld(r), "a wait saved before the proof was recorded cannot authorize a disconnected promote")
}
