package failover

import (
	"fmt"
	"slices"
	"strings"
	"time"
)

// How a run records what its steps answered: Sent, Answered, Settle, Resume
// and Abort (criteria 20 to 34).

// Sent records that step i is being sent under a command ID, before it is sent.
func Sent(r Run, i int, commandID string, now time.Time) Run {
	r = cloneRun(r)
	if i < 0 || i >= len(r.Steps) {
		return r
	}
	st := &r.Steps[i]
	st.Status, st.CommandID, st.StartedAt, st.EndedAt, st.Message, st.Code = StepSent, commandID, &now, nil, "", ""
	r.Phase, r.UpdatedAt = PhaseRunning, now
	if st.Name == stepPromote {
		r.PromoteSent = true
	}
	if isWait(st.Name) {
		if r.WaitSince == nil {
			r.WaitSince = &now
		}
	} else {
		r.WaitSince = nil
	}
	return r
}

func stopRun(r *Run, code, msg string) {
	r.Phase, r.StopCode, r.Message = PhaseStopped, code, msg
}

// Answered records the agent's answer to step i: its result, whether the
// response proved nothing was started, and the transport error text, if any.
func Answered(r Run, i int, res *Result, notStarted bool, sendErr string, now time.Time) Run {
	r = cloneRun(r)
	if i < 0 || i >= len(r.Steps) {
		return r
	}
	st := &r.Steps[i]
	r.UpdatedAt = now
	read := isWait(st.Name)
	if read {
		st.EndedAt = &now
	}
	if st.Name == stepPromote && res != nil {
		recordPromoted(&r, res)
	}
	switch {
	case sendErr != "" || res == nil:
		answerTransport(&r, st, read, notStarted, sendErr)
	case st.Action == ActionConsumers && len(res.Consumers) > 0:
		r.Consumers = slices.Clone(res.Consumers)
		st.Status, st.Code, st.EndedAt = StepRefused, StopInUse, &now
		st.Message = consumersMessage(res.Consumers)
		stopRun(&r, StopInUse, st.Message)
	case !answerRefusal(&r, st, res, read, notStarted, now):
		answerSuccess(&r, st, res, read, now)
	}
	return r
}

// answerTransport records a send that failed or answered nothing: a read is
// read again; a proven refusal before dispatch is retried up to maxAttempts; any
// other is uncertain until Settle.
func answerTransport(r *Run, st *Step, read, notStarted bool, sendErr string) {
	if sendErr == "" {
		sendErr = "the agent sent no response"
	}
	st.Message = sendErr
	switch {
	case read || st.Action == ActionConsumers:
		st.Status = StepPending
	case notStarted:
		st.Attempts++
		st.CommandID = ""
		if st.Attempts >= maxAttempts {
			st.Status, st.Code = StepFailed, StopStepFailed
			stopRun(r, StopStepFailed, fmt.Sprintf("Step %s could not be started after %d attempts: %s", st.Name, st.Attempts, sendErr))
		} else {
			st.Status = StepPending
		}
	default:
		st.Status = StepUncertain
	}
}

// recordPromoted marks the claims the agent says it set, or found, primary on
// the standby: a promote that failed at a later claim has promoted these, and
// the one sent again leaves them as they are (criterion 24).
func recordPromoted(r *Run, res *Result) {
	for _, c := range res.Claims {
		if c.Outcome != OutcomeCreated && c.Outcome != OutcomePatched && c.Outcome != OutcomeUnchanged {
			continue
		}
		for k := range r.Claims {
			if r.Claims[k].Name == c.Name {
				r.Claims[k].Promoted = true
			}
		}
	}
}

// readFailed says the code of a refused read is a read of Kubernetes or of
// Ceph that failed, not a request the agent will never answer: the agent
// refuses both before any write, as it refuses a request that is wrong.
func readFailed(code string) bool {
	return code == CodeCephFailure || code == CodeKubernetesFailure
}

// answerRefusal records an answer with a code, or with a claim refused or
// failed, and reports whether it did: a refusal stops the run with its own code,
// a failure stops it step_failed, and a read that failed is read again.
func answerRefusal(r *Run, st *Step, res *Result, read, notStarted bool, now time.Time) bool {
	code, msg := res.Code, res.Message
	var refused, failed []string
	for _, c := range res.Claims {
		switch c.Outcome {
		case OutcomeRefused:
			refused = append(refused, c.Name)
		case OutcomeFailed:
			failed = append(failed, c.Name)
		default:
			continue
		}
		if code == "" {
			code, msg = c.Code, c.Message
		}
	}
	if code == "" && len(refused) == 0 && len(failed) == 0 {
		return false
	}
	st.Code = code
	if msg == "" {
		msg = code
	}
	if len(refused)+len(failed) > 0 {
		msg += " Claims: " + strings.Join(append(slices.Clone(refused), failed...), ", ") + "."
	}
	st.Message = msg
	wasRefused := (notStarted && code != "") || (len(refused) > 0 && len(failed) == 0 && res.Code == "")
	switch {
	case leftoverRefused(st, code):
		// The standby's leftovers are the last step and the active side's
		// replications are already gone: a leftover that drifted since the
		// plan (no longer Cefiro's, or another object) stays, the agent has
		// deleted none of that step's, and the run ends with the step's note.
		// Failing here would leave the group half unprotected with a resume
		// that refuses the same way.
		st.Status, st.EndedAt = StepSucceeded, &now
		st.Message = "Left alone, no longer as the plan saw it: " + st.Message
		r.Phase = PhaseRunning
	case read && (!wasRefused || readFailed(code)):
		// A read that failed is read again until the wait expires, whether the
		// agent calls it a failure or a refusal: nothing is written either way.
		st.Status = StepPending
	case wasRefused:
		st.Status, st.EndedAt = StepRefused, &now
		stopRun(r, refusalStop(st, code), st.Message)
	default:
		st.Status, st.EndedAt = StepFailed, &now
		stopRun(r, StopStepFailed, st.Message)
	}
	return true
}

// leftoverRefused says the step that deletes the standby's leftover
// replications was refused for a replication that is not Cefiro's or not the
// recorded one. The agent checks every claim before it deletes any, so the
// refusal means nothing of that step was deleted.
func leftoverRefused(st *Step, code string) bool {
	return st.Name == stepUnprotectSide && (code == CodeNotCefiro || code == CodeUIDMismatch)
}

// refusalStop is the stop code of a refused step.
func refusalStop(st *Step, code string) string {
	switch {
	case code == CodePeerStillPrimary:
		return StopPeerStillPrimary
	case st.Action == ActionFence || code == CodeForbiddenNode || code == CodeHostNetwork || code == CodeNoConsumerNodes:
		return StopFenceRefused
	}
	return StopStepRefused
}

// answerSuccess records a step that succeeded: a read keeps its images and is
// read again, a fence records its UID, and each claim its replication's UID.
func answerSuccess(r *Run, st *Step, res *Result, read bool, now time.Time) {
	st.Status, st.Message, st.Code = StepSucceeded, "", ""
	st.EndedAt = &now
	r.Phase = PhaseRunning
	if read {
		st.Status = StepPending
		side := readSide(*r, st.Name)
		if r.Images == nil {
			r.Images = map[string][]ImageState{}
		}
		if r.ImagesAt == nil {
			r.ImagesAt = map[string]time.Time{}
		}
		r.Images[side], r.ImagesAt[side], r.ImagesLast = slices.Clone(res.Images), now, side
		return
	}
	if st.Action == ActionConsumers {
		r.Consumers = nil
	}
	r.WaitSince = nil
	if st.Name == stepFence {
		r.Fence = &RunFence{Side: st.Side, Name: FenceName(r.ID)}
		if res.Fence != nil {
			r.Fence.UID, r.Fence.CIDRs, r.Fence.Result = res.Fence.UID, slices.Clone(res.Fence.CIDRs), res.Fence.Result
			r.Fence.Confirmed = res.Fence.Confirmed && res.Fence.Result == "Succeeded" && res.Fence.Name == r.Fence.Name && res.Fence.UID != ""
		}
	}
	for _, c := range res.Claims {
		for k := range r.Claims {
			if r.Claims[k].Name != c.Name || c.ReplicationUID == "" {
				continue
			}
			switch st.Name {
			case stepPromote:
				r.Claims[k].TargetReplicationUID = c.ReplicationUID
			case stepDemote, stepResync, stepRestore:
				r.Claims[k].SourceReplicationUID = c.ReplicationUID
			}
		}
	}
	if st.Name == stepPromote && r.Action == GroupFailover {
		r.PromotedAt = &now
	}
}

func consumersMessage(cs []Consumer) string {
	var parts []string
	for _, c := range cs {
		p := fmt.Sprintf("%s %s of claim %s", c.Kind, c.Name, c.Claim)
		if c.Node != "" {
			p += " on node " + c.Node
		}
		parts = append(parts, p)
	}
	return "The claims are in use: " + strings.Join(parts, "; ") + ". Stop the application and resume."
}

// effectShown reports whether the stored facts show the effect of a step.
func effectShown(r *Run, f Facts, st Step) bool {
	label := f.groupValue()
	srcReps, tgtReps := f.side(r.Source).cefiroReps(label), f.side(r.Target).cefiroReps(label)
	switch st.Name {
	case stepPrepareStandby, stepProtect:
		return standbyShown(r, f, st, label, tgtReps)
	case stepUnprotect, stepUnprotectSide:
		return allRunClaims(r, func(rc RunClaim) bool {
			uid := unprotectUID(*r, rc, st.Name == stepUnprotectSide)
			for _, rep := range f.side(st.Side).Replications {
				if uid != "" && rep.UID == uid {
					return false
				}
			}
			return true
		})
	case stepDemote:
		return allRunClaims(r, func(rc RunClaim) bool { rep, ok := srcReps[rc.Name]; return ok && rep.State == StateSecondary })
	case stepPromote:
		return allRunClaims(r, func(rc RunClaim) bool { rep, ok := tgtReps[rc.Name]; return ok && rep.State == StatePrimary })
	case stepRestore:
		return allRunClaims(r, func(rc RunClaim) bool {
			rep, ok := srcReps[rc.Name]
			return ok && rep.State == StatePrimary && st.StartedAt != nil && rep.ObservedAt != nil && rep.ObservedAt.After(*st.StartedAt)
		})
	case stepResync:
		return allRunClaims(r, func(rc RunClaim) bool {
			if !rc.Resync {
				return true
			}
			rep, ok := srcReps[rc.Name]
			return ok && rep.State == StateResync
		})
	case stepRecover:
		return recoveredClaimsBound(r, f)
	case stepFence:
		return fenceShown(r, f)
	case stepUnfence:
		return unfenceShown(r, f, st)
	}
	return false
}

func recoveredClaimsBound(r *Run, f Facts) bool {
	return allRunClaims(r, func(rc RunClaim) bool {
		c, ok := f.side(r.Target).claim(rc.Name)
		return ok && rc.Recovery != nil && c.Phase == "Bound" && c.VolumeName == rc.Recovery.PersistentVolume
	})
}

// allRunClaims is true when fn holds for every claim of the run and the run
// has at least one.
func allRunClaims(r *Run, fn func(rc RunClaim) bool) bool {
	for _, rc := range r.Claims {
		if !fn(rc) {
			return false
		}
	}
	return len(r.Claims) > 0
}

// standbyShown is effectShown for the prepare-standby and protect steps.
func standbyShown(r *Run, f Facts, st Step, label string, tgtReps map[string]ReplicationFacts) bool {
	s := f.side(st.Side)
	in, perr := protectInput(*r, f, st.Side, false)
	if perr != "" {
		return false
	}
	if c, ok := s.Classes[in.Class.Name]; !ok || !c.Cefiro {
		return false
	}
	if !slices.Contains(s.Mappings, MappingName(label)) {
		return false
	}
	if st.Name == stepProtect {
		return allRunClaims(r, func(rc RunClaim) bool { rep, ok := tgtReps[rc.Name]; return ok && rep.State == StatePrimary })
	}
	return true
}

// fenceShown is effectShown for the fence step: it records the fence the
// facts show on the run.
func fenceShown(r *Run, f Facts) bool {
	for _, fe := range f.side(r.Source).Fences {
		if fe.Name == FenceName(r.ID) && fe.UID != "" && fe.Labels[RunLabel] == r.ID && HasCefiroLabels(fe.Labels, f.groupValue()) {
			fc := RunFence{Side: r.Source, Name: fe.Name, UID: fe.UID, CIDRs: slices.Clone(fe.CIDRs), Result: fe.Result, Confirmed: fe.Confirmed(), Observed: true}
			r.Fence = &fc
			return true
		}
	}
	return false
}

// unfenceShown is effectShown for the unfence step.
func unfenceShown(r *Run, f Facts, st Step) bool {
	if r.Fence == nil {
		return false
	}
	for _, fe := range f.side(st.Side).Fences {
		if fe.Name == r.Fence.Name || fe.UID == r.Fence.UID {
			return false
		}
	}
	return true
}

// Settle settles a step left sent or uncertain (an API restart, a lost answer)
// from the stored facts before it may be sent again (criterion 34): true when
// the facts show its effect.
func Settle(r Run, f Facts) Run {
	r = cloneRun(r)
	if r.Fence != nil && r.Fence.UID != "" && r.Fence.Side != "" && !r.Fence.Revoked {
		for _, fe := range f.side(r.Fence.Side).Fences {
			if fe.Name != r.Fence.Name || fe.UID != r.Fence.UID {
				continue
			}
			r.Fence.Observed = true
			switch {
			case fe.Confirmed():
				r.Fence.Confirmed = true
			case fe.changed():
				r.Fence.Confirmed, r.Fence.Revoked = false, true
			}
			break
		}
		// Absence from a disconnected inventory cannot revoke an existing proof.
		// A persisted replacement can revoke the proof after the source disconnects.
		if r.Action == GroupFailover && r.Fence.Side == r.Source {
			if gone, soft := fenceObservation(r, f); gone && !soft {
				r.Fence.Confirmed, r.Fence.Revoked = false, true
			}
		}
	}
	if r.Action == GroupRelocate && r.PromoteSent {
		// What the stored facts show of a promote, claim by claim: one whose
		// answer was lost, or that failed at a later claim.
		treps := f.side(r.Target).cefiroReps(f.groupValue())
		for k := range r.Claims {
			if rep, ok := treps[r.Claims[k].Name]; ok && rep.State == StatePrimary {
				r.Claims[k].Promoted = true
			}
		}
	}
	for i := range r.Steps {
		st := &r.Steps[i]
		if st.Status != StepSent && st.Status != StepUncertain {
			continue
		}
		read := isWait(st.Name) || st.Action == ActionConsumers || st.Name == stepCheckStandby
		if read {
			st.Status = StepPending
			continue
		}
		if effectShown(&r, f, *st) {
			now := f.Now
			st.Status, st.EndedAt, st.Message = StepSucceeded, &now, ""
			if st.Name == stepPromote && r.Action == GroupFailover && r.PromotedAt == nil {
				// The answer was lost: the dispatch time is an upper bound of the
				// discard window, never shorter than the real one.
				at := now
				if st.StartedAt != nil {
					at = *st.StartedAt
				}
				r.PromotedAt = &at
			}
			if r.Phase == PhaseStopped && r.StopCode == StopStepUncertain {
				r.Phase, r.StopCode, r.Message = PhaseRunning, "", ""
			}
			r.WaitSince = nil
			continue
		}
		if st.StartedAt != nil && f.Now.Sub(*st.StartedAt) >= settleReplay {
			st.Status = StepPending
		}
	}
	return r
}

// Resume and Abort act on a stopped run (criterion 24); they answer "" or the
// blocker code that refuses them.
func Resume(r Run, now time.Time) (Run, string) {
	if r.Phase != PhaseStopped {
		return r, BlockRunNotStopped
	}
	r = cloneRun(r)
	reopenDemotionWait(&r)
	if i := firstOpenStep(r); i >= 0 {
		st := &r.Steps[i]
		if st.Status == StepRefused || st.Status == StepFailed || st.Status == StepPending {
			st.Status, st.CommandID = StepPending, ""
		}
		st.Attempts, st.EndedAt, st.Code, st.Message = 0, nil, "", ""
		if st.Name == stepWaitDemotion {
			// The wait reads both sides again: a demotion named before the stop
			// may no longer be the image's last.
			r.Images, r.ImagesAt, r.ImagesLast = nil, nil, ""
		}
	}
	r.Phase, r.StopCode, r.Message, r.WaitSince, r.UpdatedAt = PhaseRunning, "", "", nil, now
	return r, ""
}

// reopenDemotionWait opens the demotion wait of a stopped relocate again when
// the run stopped between that wait and a promote that succeeded: at its
// recovery or at its promote, whatever stopped it. The name of a demotion is
// as old as the read it came from, and while the run was stopped the side
// giving the claims up may have been promoted again outside the run, or
// demoted again, or its agent upgraded to one that names the demotion; a run
// stored before the proof was bound to a name (criterion 22) holds none at
// all. The wait reads both sides again and the promote follows with what they
// show now (criterion 24). A step sent and not settled is left to Settle.
func reopenDemotionWait(r *Run) {
	i := firstOpenStep(*r)
	k := heldDemotionWait(*r, i)
	if k < 0 {
		return
	}
	st := &r.Steps[i]
	if (st.Name != stepRecover && st.Name != stepPromote) || st.Status == StepSent || st.Status == StepUncertain {
		return
	}
	st.Status, st.CommandID, st.Attempts, st.EndedAt, st.Code, st.Message = StepPending, "", 0, nil, "", ""
	reopenWait(r, k)
}

// reopenWait opens a wait that had held again, without the reads it held on.
func reopenWait(r *Run, k int) {
	st := &r.Steps[k]
	st.Status, st.EndedAt, st.CommandID, st.Message, st.Code = StepPending, nil, "", "", ""
	r.Images, r.ImagesAt, r.ImagesLast, r.WaitSince = nil, nil, "", nil
}

// Abort turns a stopped relocate back before its promote (criterion 24).
func Abort(r Run, now time.Time) (Run, string) {
	if r.Phase != PhaseStopped {
		return r, BlockRunNotStopped
	}
	for _, st := range r.Steps {
		if st.Status == StepSent || st.Status == StepUncertain {
			return r, BlockStepUnsettled
		}
	}
	switch {
	case r.Action == GroupRelocate && !r.PromoteSent && !r.hasStep(stepRestore):
		demoted := false
		for _, st := range r.Steps {
			if st.Name == stepDemote && (st.StartedAt != nil || st.Attempts > 0 || st.Status != StepPending) {
				demoted = true
			}
		}
		if !demoted {
			r.Phase, r.Outcome, r.StopCode, r.WaitSince, r.UpdatedAt, r.EndedAt = PhaseEnded, RunAborted, "", nil, now, &now
			r.Message = "Aborted before demotion."
			return r, ""
		}
		r = cloneRun(r)
		keep := 0
		for keep < len(r.Steps) && r.Steps[keep].Status == StepSucceeded {
			keep++
		}
		r.Steps = r.Steps[:keep]
		r.Steps = append(r.Steps, Step{Index: keep, Name: stepRestore, Side: r.Source, Action: ActionSetState, Status: StepPending})
		r.Phase, r.StopCode, r.Message, r.WaitSince, r.UpdatedAt = PhaseRunning, "", "", nil, now
		return r, ""
	case r.Action == GroupFailover && !r.PromoteSent && r.Fence == nil && !r.hasStep(stepRestore):
		r = cloneRun(r)
		r.Phase, r.Outcome, r.StopCode, r.WaitSince, r.UpdatedAt, r.EndedAt = PhaseEnded, RunAborted, "", nil, now, &now
		r.Message = "Aborted before anything reached the standby cluster."
		return r, ""
	}
	return r, BlockAbortTooLate
}
