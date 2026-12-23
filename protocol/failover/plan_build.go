package failover

import (
	"fmt"
	"slices"
	"sort"
	"strings"
	"time"
)

// FailbackWord is the word a failback's approval types.
const FailbackWord = "discard"

func agentBlockers(f Facts, name string) []Blocker {
	s := f.side(name)
	cn := f.label(name)
	var out []Blocker
	if !s.Agent.Connected {
		out = append(out, Blocker{Code: BlockAgentDisconnected, Side: name, Message: fmt.Sprintf("The agent of %s is not connected.", cn)})
	}
	if !hasCapability(s.Agent, Capability) {
		out = append(out, Blocker{Code: BlockCapabilityMissing, Side: name, Message: fmt.Sprintf("The agent of %s does not advertise %s.", cn, Capability)})
	}
	switch {
	case s.Agent.ExecutesVolumes == nil:
		out = append(out, Blocker{Code: BlockPolicyUnreadable, Side: name, Message: fmt.Sprintf("The management policy of the agent of %s could not be read.", cn)})
	case !*s.Agent.ExecutesVolumes:
		out = append(out, Blocker{Code: BlockGitOps, Side: name, Message: fmt.Sprintf("The management policy of %s plans volume changes instead of executing them.", cn)})
	}
	return out
}

func prereqBlockers(f Facts, name string, omap bool) []Blocker {
	s := f.side(name)
	cn := f.label(name)
	var out []Blocker
	if !s.Driver.Found || !s.Driver.DeployCSIAddons {
		out = append(out, Blocker{Code: BlockSidecarOff, Side: name, Message: fmt.Sprintf("The RBD driver of %s does not deploy the CSI-Addons sidecar.", cn)})
	} else if !s.CSIAddonsConnected {
		out = append(out, Blocker{Code: BlockCSIAddonsMissing, Side: name, Message: fmt.Sprintf("No CSI-Addons node of %s is connected: the CRDs or the controller are missing.", cn)})
	}
	if omap && !s.Driver.GenerateOMapInfo {
		out = append(out, Blocker{Code: BlockOMapGeneratorOff, Side: name, Message: fmt.Sprintf("The RBD driver of %s does not generate OMAP info.", cn)})
	}
	return out
}

// claimInfo is what the plan and the run know of one claim moving from src to tgt.
type claimInfo struct {
	name      string
	claim     ClaimFacts
	rec       *RecoveryRecord
	srcRep    *ReplicationFacts
	tgtRep    *ReplicationFacts
	lastSync  *time.Time
	srcClaim  bool
	tgtClaim  ClaimFacts
	tgtClaimK bool
}

func claimInfos(f Facts, src, tgt string, names []string) []claimInfo {
	label := f.groupValue()
	s, t := f.side(src), f.side(tgt)
	sreps, treps := s.cefiroReps(label), t.cefiroReps(label)
	var out []claimInfo
	for _, n := range names {
		ci := claimInfo{name: n}
		ci.claim, ci.srcClaim = s.claim(n)
		ci.tgtClaim, ci.tgtClaimK = t.claim(n)
		if r, ok := sreps[n]; ok {
			ci.srcRep = copyRep(r)
			ci.rec = r.Recovery
		}
		if r, ok := treps[n]; ok {
			ci.tgtRep = copyRep(r)
			if ci.rec == nil {
				ci.rec = r.Recovery
			}
		}
		// What the target holds: the later of the source's stored replication time (it stops moving when the
		// source's agent disconnects) and the target's own image report.
		var stored, held *time.Time
		if ci.srcRep != nil {
			stored = ci.srcRep.LastSyncTime
		}
		if ci.rec != nil {
			if im, ok := imgOf(t, ci.rec); ok {
				held = im.LastSyncedAt
			}
		}
		ci.lastSync = laterOf(stored, held)
		out = append(out, ci)
	}
	return out
}

func claimNames(s Side) []string {
	out := make([]string, 0, len(s.Claims))
	for _, c := range s.Claims {
		out = append(out, c.Name)
	}
	sort.Strings(out)
	return out
}

func secondsSince(t *time.Time, now time.Time) *int64 {
	if t == nil {
		return nil
	}
	s := int64(now.Sub(*t) / time.Second)
	if s < 0 {
		s = 0
	}
	return &s
}

// firstOpenStep is the index of the first step that has not succeeded, or -1.
func firstOpenStep(r Run) int {
	for i, s := range r.Steps {
		if s.Status != StepSucceeded {
			return i
		}
	}
	return -1
}

// otherRunMessage says the namespace's open run is its run with another peer.
const otherRunMessage = "A %s run of this namespace with another cluster has not finished"

// supersedable reports whether an open run is a relocate whose demotion failed
// or expired, which a failover may replace (criterion 25).
func supersedable(f Facts) bool {
	r := f.OpenRun
	if r == nil || r.Phase != PhaseStopped || r.PromoteSent || r.hasStep(stepRestore) || (r.Action != GroupRelocate && r.Action != GroupProtect) {
		return false
	}
	for _, st := range r.Steps {
		if st.Status == StepSent || st.Status == StepUncertain {
			return false
		}
	}
	src := r.Source
	if r.Action == GroupProtect {
		src = r.Target
	}
	agent := f.side(src).Agent
	if !agent.Connected && agent.DisconnectedSince != nil && !agent.DisconnectedSince.After(f.Now.Add(-DisconnectedForFailover)) {
		return true
	}
	if r.Action != GroupRelocate {
		return false
	}
	if r.StopCode == StopDemotionPending {
		return true
	}
	i := firstOpenStep(*r)
	return i >= 0 && r.Steps[i].Name == stepDemote && (r.Steps[i].Status == StepFailed || r.Steps[i].Status == StepRefused)
}

// poolsOfClaims are the distinct pools of the claims on a side (from the
// record or the StorageClass), sorted.
func poolsOfClaims(f Facts, side string, g Group) []string {
	set := map[string]bool{}
	for _, row := range g.Claims {
		if (row.Coverage == CoverageCovered || row.Coverage == CoverageCoverable) && row.Pool != "" {
			set[row.Pool] = true
		}
	}
	_ = side
	out := sortedKeys(set)
	return out
}

func pairedBlockers(f Facts, a, o string, pools []string) []Blocker {
	as, os := f.side(a), f.side(o)
	var out []Blocker
	for _, pool := range pools {
		op, ok := os.Pools[pool]
		var why string
		switch {
		case !ok:
			why = fmt.Sprintf("Pool %s does not exist on %s.", pool, f.label(o))
		case !slices.Contains(op.PulledBy, as.Cluster.FSID):
			why = fmt.Sprintf("Pool %s on %s is not pulled by %s.", pool, f.label(o), f.label(a))
		case !as.RBDMirrorReady:
			why = fmt.Sprintf("%s has no ready CephRBDMirror.", f.labelCap(a))
		case !os.RBDMirrorReady:
			why = fmt.Sprintf("%s has no ready CephRBDMirror.", f.labelCap(o))
		}
		if why != "" {
			out = append(out, Blocker{Code: BlockReverseNotPaired, Side: o, Message: why})
		}
	}
	return out
}

// standbyClassBlockers are the blockers of a claim's StorageClass on the standby: it is missing, or another
// driver than the volume's provisions it (the agent refuses a recovery then, after the application is stopped).
// want is the driver of the claim's volume, "" when it is not known.
func standbyClassBlockers(f Facts, standby, claim, class, want string) []Blocker {
	sc, ok := f.side(standby).StorageClasses[class]
	if !ok {
		return []Blocker{{Code: BlockStandbyClassMissing, Claim: claim, Side: standby,
			Message: fmt.Sprintf("%s has no StorageClass %s for claim %s.", f.labelCap(standby), class, claim)}}
	}
	if want != "" && sc.Provisioner != want {
		return []Blocker{{Code: BlockStandbyDriverMismatch, Claim: claim, Side: standby,
			Message: fmt.Sprintf("The StorageClass %s of %s is provisioned by %q, not by the driver of the volume of claim %s, %q.", class, f.label(standby), sc.Provisioner, claim, want)}}
	}
	return nil
}

func statementFor(ns, cluster string) string {
	return fmt.Sprintf("The workloads of namespace %s on cluster %s are stopped, or its site is down", ns, cluster)
}

// planner carries one plan while its action's blockers are gathered.
type planner struct {
	f           Facts
	g           Group
	req         PlanRequest
	p           *Plan
	a, o        string
	bl          []Blocker
	writing     []string
	superseding bool
	fence       bool
	unfence     bool
	// standbyStep says an unprotect plan has the step that deletes Cefiro's
	// replications left on the standby; notes are what the plan adds to its
	// action's fixed notes.
	standbyStep bool
	notes       []string
}

func (pl *planner) add(b ...Blocker) { pl.bl = append(pl.bl, b...) }

// BuildPlan builds the plan of an action from the group's facts, with its
// blockers, notes, steps, approval and review token (criteria 10, 12 to 14,
// 16, 18, 19, 25, 26, 29). It reads nothing else.
func BuildPlan(f Facts, g Group, req PlanRequest) Plan {
	p := Plan{Action: req.Action}
	switch req.Action {
	case GroupProtect, GroupUnprotect, GroupRelocate, GroupFailover, GroupFailback, GroupResume, GroupAbort:
	default:
		p.Blockers = []Blocker{{Code: BlockUnknownAction, Message: "Unknown action."}}
		return p
	}
	pl := &planner{f: f, g: g, req: req, p: &p, a: g.Active, o: Other(g.Active)}

	// Source and Target.
	switch req.Action {
	case GroupProtect, GroupUnprotect, GroupFailback:
		p.Source, p.Target = pl.o, pl.a
	case GroupRelocate, GroupFailover:
		p.Source, p.Target = pl.a, pl.o
	}
	pl.superseding = req.Action == GroupFailover && supersedable(f)
	if pl.superseding {
		p.Source, p.Target = f.OpenRun.Source, f.OpenRun.Target
		if f.OpenRun.Action == GroupProtect {
			p.Source, p.Target = p.Target, p.Source
		}
		p.Supersedes = f.OpenRun.ID
	}
	if slices.Contains(RunActions, req.Action) && f.OpenRun != nil && !pl.superseding {
		pl.add(Blocker{Code: BlockRunOpen, Message: fmt.Sprintf("A %s run of the group has not finished.", f.OpenRun.Action)})
	}
	if slices.Contains(RunActions, req.Action) && f.OtherRun != nil {
		pl.add(Blocker{Code: BlockRunOpen, Message: fmt.Sprintf(otherRunMessage+".", f.OtherRun.Action)})
	}

	// The steps, approval and notes take the sides the action starts from; a
	// resume or an abort names its run's sides on the plan only.
	src, tgt := p.Source, p.Target
	switch req.Action {
	case GroupProtect:
		pl.protect()
	case GroupUnprotect:
		pl.unprotect()
	case GroupRelocate, GroupFailover:
		pl.move()
	case GroupFailback:
		pl.failback()
	case GroupResume, GroupAbort:
		pl.resumeOrAbort()
	}
	for _, w := range pl.writing {
		pl.add(agentBlockers(f, w)...)
	}
	p.Blockers = pl.bl
	if p.Steps == nil {
		switch req.Action {
		case GroupProtect, GroupUnprotect, GroupRelocate, GroupFailover, GroupFailback:
			for _, s := range stepSpecs(req.Action, src, tgt, pl.fence, pl.unfence) {
				if req.Action == GroupUnprotect && !pl.unprotectHas(s.name) {
					continue
				}
				p.Steps = append(p.Steps, PlanStep{Side: s.side, Action: s.action, Detail: s.detail})
			}
		}
	}
	p.Approval = approvalSpec(req.Action, f, src, g)
	p.Notes = append(planNotes(req.Action, f, src, tgt), pl.notes...)
	p.CanRun = len(p.Blockers) == 0
	p.ReviewToken = reviewToken(f, p)
	return p
}

// One VolumeReplicationClass per side is shared by every claim in a protect command.
func protectSecretBlockers(f Facts, active string, claims []string) []Blocker {
	var blockers []Blocker
	for _, side := range []string{active, Other(active)} {
		var first string
		var reference SecretRef
		for _, name := range claims {
			claim, ok := f.side(active).claim(name)
			if !ok {
				continue
			}
			sc, ok := f.side(side).StorageClasses[claim.StorageClass]
			if !ok {
				continue // Missing claims and classes have their own refusal.
			}
			ref := SecretRef{Namespace: sc.SecretNamespace, Name: sc.SecretName}
			if first == "" {
				first, reference = name, ref
			} else if reference != ref {
				blockers = append(blockers, Blocker{Code: BlockReplicationSecretMismatch, Claim: name, Side: side,
					Message: fmt.Sprintf("Claim %s requires a different replication Secret than claim %s on %s.", name, first, f.label(side))})
			}
		}
	}
	return blockers
}

// protect gathers protect's blockers (criterion 16).
func (pl *planner) protect() {
	f := pl.f
	g := pl.g
	p := pl.p
	a := pl.a
	o := pl.o
	req := pl.req
	add := pl.add
	pl.writing = []string{a, o}
	if g.State == GroupSplit || g.State == GroupFailedOver {
		add(Blocker{Code: BlockNotProtected, Message: "Resolve the failover before protecting more claims."})
	}
	p.Interval = req.Interval
	if p.Interval == "" {
		p.Interval = DefaultInterval
	}
	if !ValidInterval(p.Interval) {
		add(Blocker{Code: BlockInterval, Message: fmt.Sprintf("Interval %q is not one of %s.", p.Interval, strings.Join(Intervals, ", "))})
	}
	for _, side := range []string{a, o} {
		add(prereqBlockers(f, side, true)...)
	}
	coverable := 0
	for _, row := range g.Claims {
		switch row.Coverage {
		case CoverageCoverable:
			coverable++
			p.Claims = append(p.Claims, row.Name)
		case CoverageCovered:
		default:
			add(Blocker{Code: BlockClaimNotCoverable, Claim: row.Name, Side: a, Message: fmt.Sprintf("Claim %s cannot be covered: %s.", row.Name, row.Coverage)})
		}
		if row.Coverage == CoverageCoverable || row.Coverage == CoverageCovered {
			want := f.side(a).StorageClasses[row.StorageClass].Provisioner
			if row.Recovery != nil {
				want = row.Recovery.Driver
			}
			add(standbyClassBlockers(f, o, row.Name, row.StorageClass, want)...)
		}
	}
	add(protectSecretBlockers(f, a, p.Claims)...)
	if len(g.Claims) > MaxClaims {
		add(Blocker{Code: BlockTooManyClaims, Message: fmt.Sprintf("The namespace has %d claims; a group holds at most %d.", len(g.Claims), MaxClaims)})
	}
	if coverable == 0 {
		add(Blocker{Code: BlockNoClaims, Message: "No claim is waiting to be protected."})
	}
	pools := poolsOfClaims(f, a, g)
	for _, pool := range pools {
		for _, side := range []string{a, o} {
			pf, ok := f.side(side).Pools[pool]
			if ok && pf.Mode != "image" {
				add(Blocker{Code: BlockPoolModeNotImage, Side: side, Message: fmt.Sprintf("Pool %s on %s mirrors in mode %q, not image.", pool, f.label(side), pf.Mode)})
			}
			if !ok || pf.PoolID == nil {
				add(Blocker{Code: BlockPoolIDUnknown, Side: side, Message: fmt.Sprintf("Pool %s on %s has no pool ID yet.", pool, f.label(side))})
			}
		}
	}
	add(pairedBlockers(f, a, o, pools)...)
}

// unprotect gathers unprotect's blockers (criterion 18). The active side's
// replications go first; the ones an earlier relocate or failback left on the
// standby go after them, when the standby's agent can be written to. A standby
// that cannot is no new blocker: its leftovers stay and a note says so.
func (pl *planner) unprotect() {
	f := pl.f
	g := pl.g
	p := pl.p
	a, o := pl.a, pl.o
	add := pl.add
	switch g.State {
	case GroupInProgress, GroupFailedOver, GroupSplit:
		add(Blocker{Code: BlockStateForbids, Message: fmt.Sprintf("The group is %s.", g.State)})
	}
	label := f.groupValue()
	reps := f.side(a).cefiroReps(label)
	left := f.side(o).cefiroReps(label)
	if len(reps) == 0 && len(left) == 0 {
		add(Blocker{Code: BlockNoClaims, Message: "The group has no replication of Cefiro's."})
	}
	if len(reps) > 0 {
		pl.writing = []string{a}
	}
	names := sortedKeys(reps)
	if note := standbyClaimsNote(f, o, reps, left); note != "" {
		pl.notes = append(pl.notes, note)
	}
	if len(left) > 0 {
		// With nothing on the active side the standby is all there is to do, so its agent's blockers are the plan's.
		if len(reps) == 0 || len(agentBlockers(f, o)) == 0 {
			pl.standbyStep = true
			pl.writing = append(pl.writing, o)
			names = sortedKeys(mergeKeys(reps, left))
			pl.notes = append(pl.notes, fmt.Sprintf("%s holds Cefiro's replications of %s too, left by an earlier move: they are deleted after the active side's, by UID, so the group does not stay degraded.",
				f.labelCap(o), strings.Join(sortedKeys(left), ", ")))
		} else {
			pl.notes = append(pl.notes, fmt.Sprintf("%s holds Cefiro's replications of %s, left by an earlier move, and its agent cannot be written to now: they stay, and a later unprotect removes them.",
				f.labelCap(o), strings.Join(sortedKeys(left), ", ")))
		}
	}
	p.Claims = names
}

// standbyClaimsNote names the claims and volumes the standby cluster keeps for the group when it is unprotected, "" when
// there are none. They are the ones a recovery created there (the recovered-from annotation) or that are bound to the
// volume a replication's record names: Ceph deletes the image behind each of them once mirroring is off (an earlier
// unprotect may already have), so they point at nothing. Cefiro deletes no claim or volume (criteria 18 and 36): the note
// says so, and that such a claim can form a group of its own until it is removed.
func standbyClaimsNote(f Facts, standby string, reps, left map[string]ReplicationFacts) string {
	var held []string
	for _, c := range f.side(standby).Claims {
		rep, ok := reps[c.Name]
		if !ok {
			rep, ok = left[c.Name]
		}
		if !ok {
			continue
		}
		if c.RecoveredFrom != "" || (rep.Recovery != nil && c.VolumeName != "" && c.VolumeName == rep.Recovery.PersistentVolume) {
			desc := "claim " + c.Name
			if c.VolumeName != "" {
				desc += " (volume " + c.VolumeName + ")"
			}
			held = append(held, desc)
		}
	}
	if len(held) == 0 {
		return ""
	}
	sort.Strings(held)
	return fmt.Sprintf("%s keeps %s, bound to a volume Cefiro recovered there or that the move left there. Ceph deletes the image behind each when mirroring is disabled (an earlier unprotect may already have), so they point at nothing. "+
		"Cefiro deletes no claim or volume: remove them yourself when you no longer need them. Until you do, the namespace can still show as a group of its own, with that cluster as its home.",
		f.labelCap(standby), strings.Join(held, ", "))
}

// unprotectHas says an unprotect plan has a step: the active side's when it
// has replications to delete, the standby's when its leftovers are deleted.
func (pl *planner) unprotectHas(step string) bool {
	if step == stepUnprotectSide {
		return pl.standbyStep
	}
	return len(pl.f.side(pl.a).cefiroReps(pl.f.groupValue())) > 0
}

func mergeKeys(a, b map[string]ReplicationFacts) map[string]ReplicationFacts {
	out := make(map[string]ReplicationFacts, len(a)+len(b))
	for k, v := range b {
		out[k] = v
	}
	for k, v := range a {
		out[k] = v
	}
	return out
}

// move gathers relocate's and failover's blockers, claims and loss windows (criteria 19, 25, 26).
func (pl *planner) move() {
	f := pl.f
	g := pl.g
	p := pl.p
	a := pl.a
	o := pl.o
	req := pl.req
	add := pl.add
	src := pl.p.Source
	tgt := pl.p.Target
	srcFacts := pl.f.side(src)
	if req.Action == GroupRelocate {
		pl.writing = []string{a, o}
		if g.State != GroupProtected {
			add(Blocker{Code: BlockNotProtected, Message: fmt.Sprintf("The group is %s, not protected.", g.State)})
		}
		for _, side := range []string{a, o} {
			add(prereqBlockers(f, side, true)...)
		}
		add(pairedBlockers(f, a, o, poolsOfClaims(f, a, g))...)
	} else {
		pl.writing = []string{tgt}
		add(prereqBlockers(f, tgt, true)...)
		if g.State == GroupSplit {
			pl.notes = append(pl.notes, "The old primary may be frozen at the previous failover. Writes since promotion may be absent from this copy.")
		}
		sa := srcFacts.Agent
		offered := !sa.Connected && sa.DisconnectedSince != nil && !sa.DisconnectedSince.After(f.Now.Add(-DisconnectedForFailover))
		switch {
		case pl.superseding || offered:
		case sa.Connected:
			add(Blocker{Code: BlockUseRelocate, Side: src, Message: fmt.Sprintf("The agent of %s is connected: relocate the group instead.", f.label(src))})
		default:
			add(Blocker{Code: BlockFailoverNotOffered, Side: src, Message: fmt.Sprintf("The agent of %s has not been disconnected for %s.", f.label(src), DisconnectedForFailover)})
		}
		pl.fence = sa.Connected && !srcFacts.Cluster.HostNetwork
	}
	p.Claims = claimNames(srcFacts)
	if len(p.Claims) == 0 {
		add(Blocker{Code: BlockNoClaims, Side: src, Message: "The active cluster has no claim in the namespace."})
	}
	for _, ci := range claimInfos(f, src, tgt, p.Claims) {
		if ci.rec == nil {
			add(Blocker{Code: BlockRecoveryMissing, Claim: ci.name, Side: src, Message: fmt.Sprintf("Claim %s has no recovery record.", ci.name)})
		}
		want := srcFacts.StorageClasses[ci.claim.StorageClass].Provisioner
		if ci.rec != nil {
			want = ci.rec.Driver
		}
		add(standbyClassBlockers(f, tgt, ci.name, ci.claim.StorageClass, want)...)
		if ci.rec != nil && ci.tgtClaimK && ci.tgtClaim.VolumeName != ci.rec.PersistentVolume {
			add(Blocker{Code: BlockStandbyClaim, Claim: ci.name, Side: tgt, Message: fmt.Sprintf("%s holds a claim %s that is not bound to volume %s.", f.labelCap(tgt), ci.name, ci.rec.PersistentVolume)})
		}
		if req.Action == GroupFailover {
			p.LossWindows = append(p.LossWindows, LossWindow{Claim: ci.name, LastSyncedAt: ci.lastSync, Seconds: secondsSince(ci.lastSync, f.Now)})
		}
	}
}

// promotedAt is when the failover promoted the standby. A run stored without it
// (its promote answer was lost and settled from the facts) falls back to the
// promote step's dispatch time, a bound that never shortens the window.
func promotedAt(r *Run) *time.Time {
	if r == nil {
		return nil
	}
	if r.PromotedAt != nil {
		return r.PromotedAt
	}
	for _, st := range r.Steps {
		if st.Name == stepPromote && st.Status == StepSucceeded {
			if st.StartedAt != nil {
				return st.StartedAt
			}
			return st.EndedAt
		}
	}
	return nil
}

// failback gathers failback's blockers, the claims to resync and their discard windows (criterion 29).
func (pl *planner) failback() {
	f := pl.f
	g := pl.g
	p := pl.p
	add := pl.add
	src := pl.p.Source
	pl.writing = []string{src}
	if g.State != GroupSplit {
		add(Blocker{Code: BlockNotSplit, Message: fmt.Sprintf("The group is %s, not split.", g.State)})
	}
	add(prereqBlockers(f, src, false)...)
	lf := lastFailover(f)
	if g.State == GroupSplit && (lf == nil || lf.Source != src || lf.Target != p.Target) {
		add(Blocker{Code: BlockNotSplit, Message: "The previous failover does not establish which cluster can safely be resynced."})
	}
	for _, row := range g.Claims {
		if row.Coverage != CoverageCovered {
			continue
		}
		p.Claims = append(p.Claims, row.Name)
		if row.PrimaryOn == "both" {
			p.Resync = append(p.Resync, row.Name)
			lw := LossWindow{Claim: row.Name}
			if at := promotedAt(lf); at != nil {
				lw.LastSyncedAt = at
				lw.Seconds = secondsSince(at, f.Now)
			}
			p.LossWindows = append(p.LossWindows, lw)
		}
	}
	if len(p.Resync) == 0 {
		add(Blocker{Code: BlockNoClaims, Message: "No claim has an image primary on both clusters."})
	}
	pl.unfence = lf != nil && lf.Fence != nil && lf.Fence.UID != ""
}

// resumeOrAbort gathers resume's and abort's blockers and step (criterion 24).
func (pl *planner) resumeOrAbort() {
	f := pl.f
	p := pl.p
	req := pl.req
	add := pl.add
	r := f.OpenRun
	switch {
	case r == nil:
		add(Blocker{Code: BlockNoRun, Message: "The group has no run."})
	case r.Phase != PhaseStopped:
		add(Blocker{Code: BlockRunNotStopped, Message: fmt.Sprintf("The run is %s, not stopped.", r.Phase)})
	default:
		p.Source, p.Target = r.Source, r.Target
		for _, c := range r.Claims {
			p.Claims = append(p.Claims, c.Name)
		}
		if req.Action == GroupAbort {
			if _, code := Abort(*r, f.Now); code != "" {
				add(Blocker{Code: code, Message: abortMessage(code)})
			} else if r.Action == GroupRelocate {
				pl.writing = []string{r.Source}
				p.Steps = []PlanStep{{Side: r.Source, Action: ActionSetState, Detail: "set the replications of the active cluster back to primary (restore)"}}
			} else {
				p.Steps = []PlanStep{{Detail: "end the run: nothing reached the standby cluster"}}
			}
		} else if i := firstOpenStep(*r); i >= 0 {
			st := r.Steps[i]
			detail := "run step " + st.Name + " again"
			if resumed, _ := Resume(*r, f.Now); firstOpenStep(resumed) != i {
				// A relocate stopped after its demotion wait goes back to it.
				detail = "read the demotion on both clusters again, then " + detail
			}
			p.Steps = []PlanStep{{Side: st.Side, Action: st.Action, Detail: detail}}
			if st.Action != "" && IsMutation(st.Action) {
				pl.writing = []string{st.Side}
			}
		}
	}
}

func abortMessage(code string) string {
	switch code {
	case BlockStepUnsettled:
		return "A step has been sent and not settled yet."
	default:
		return "The run has gone too far to abort."
	}
}

func approvalSpec(action string, f Facts, src string, g Group) ApprovalSpec {
	switch action {
	case GroupRelocate, GroupUnprotect:
		return ApprovalSpec{Kind: ApprovalNamespace, Expect: f.Namespace}
	case GroupFailover:
		s := f.side(src)
		guards := []string{GuardStatement}
		// A cluster on host networking has no fence to offer: the agent would refuse it (D8).
		if s.Agent.Connected && !s.Cluster.HostNetwork {
			guards = []string{GuardFence, GuardStatement}
		}
		// What is typed is the cluster's name, unless both clusters have it: then it names the side by its agent.
		typed := f.typedName(src)
		return ApprovalSpec{Kind: ApprovalFailover, Expect: typed, Guards: guards, Statement: statementFor(f.Namespace, typed)}
	case GroupFailback:
		return ApprovalSpec{Kind: ApprovalFailback, Expect: f.Namespace, Word: FailbackWord}
	}
	return ApprovalSpec{Kind: ApprovalToken}
}

// namespaceNote tells the operator that Cefiro creates no namespace (D4): the run's dry run stops without it.
func namespaceNote(f Facts, tn string) string {
	return fmt.Sprintf("Cefiro creates no namespace: namespace %s must already exist on %s, or the run stops at its dry run.", f.Namespace, tn)
}

func planNotes(action string, f Facts, src, tgt string) []string {
	sn, tn := f.label(src), f.label(tgt)
	snCap := f.labelCap(src)
	switch action {
	case GroupRelocate:
		return []string{
			fmt.Sprintf("Stop the application before you start: the run reads the consumers of the claims live on %s and stops while there are any.", sn),
			fmt.Sprintf("Cefiro never starts the application: start it on %s when the run ends.", tn),
			fmt.Sprintf("%s keeps its claims bound to images it can no longer write.", snCap),
			namespaceNote(f, tn),
		}
	case GroupFailover:
		notes := []string{
			"Writes after each claim's last synced snapshot are lost: the window is shown for each claim.",
			fmt.Sprintf("Cefiro never starts the application: start it on %s when the run ends.", tn),
			fmt.Sprintf("Keep the application stopped on %s and prevent it from restarting or being rescheduled there until failback is complete.", sn),
			fmt.Sprintf("A failback will discard the copies of %s.", sn),
			namespaceNote(f, tn),
		}
		if s := f.side(src); s.Agent.Connected && s.Cluster.HostNetwork {
			notes = append(notes, fmt.Sprintf("%s runs on host networking, so no fence is offered: approve with the statement.", snCap))
		} else if s.Agent.Connected {
			notes = append(notes, "The fence covers only the consumer addresses observed when it is created. A new consumer on another address can still write to the source images.")
		}
		return notes
	case GroupFailback:
		return []string{
			fmt.Sprintf("Stop the application on %s before you start: the run reads the consumers live and stops while there are any.", sn),
			fmt.Sprintf("The resync discards the copies of the approved claims on %s; the window is shown for each claim.", sn),
			fmt.Sprintf("Cefiro never starts the application: %s stays the active side.", tn),
		}
	case GroupUnprotect:
		return []string{"Ceph disables mirroring of each image and deletes the peer cluster's copy.",
			"Cefiro deletes only its own replications, by UID: no claim, volume, class or mapping."}
	case GroupProtect:
		return []string{"Cefiro creates replications with autoResync off and a primary state on the active cluster."}
	case GroupResume:
		return []string{"The stopped step runs again."}
	case GroupAbort:
		return []string{"The run ends as aborted; what it already wrote stays."}
	}
	return nil
}

type tokenClaim struct{ Name, UID, RV string }
type tokenRep struct {
	Name, UID, RV string
	Recovery      *RecoveryRecord
}

func tokenSide(s Side, label string) ([]tokenClaim, []tokenRep) {
	var cs []tokenClaim
	for _, c := range s.Claims {
		cs = append(cs, tokenClaim{c.Name, c.UID, c.ResourceVersion})
	}
	sort.Slice(cs, func(i, j int) bool { return cs[i].Name < cs[j].Name })
	var rs []tokenRep
	for _, r := range s.Replications {
		rs = append(rs, tokenRep{r.Name, r.UID, r.ResourceVersion, r.Recovery})
	}
	sort.Slice(rs, func(i, j int) bool { return rs[i].Name < rs[j].Name })
	return cs, rs
}

// reviewToken binds an action to what the plan was built from (criterion 13).
func reviewToken(f Facts, p Plan) string {
	label := f.groupValue()
	hc, hr := tokenSide(f.Home, label)
	pc, pr := tokenSide(f.Peer, label)
	type blk struct{ Code, Claim, Side string }
	var bs []blk
	for _, b := range p.Blockers {
		bs = append(bs, blk{b.Code, b.Claim, b.Side})
	}
	var openID string
	var openVersion int64
	if f.OpenRun != nil && (p.Action == GroupResume || p.Action == GroupAbort || p.Supersedes != "") {
		openID, openVersion = f.OpenRun.ID, f.OpenRun.Version
	}
	return digest(struct {
		Action, Interval, Source, Target, Supersedes string
		HomeFSID, PeerFSID, Namespace                string
		HomeClaims, PeerClaims                       []tokenClaim
		HomeReps, PeerReps                           []tokenRep
		Blockers                                     []blk
		Notes, Claims, Resync                        []string
		Approval                                     ApprovalSpec
		OpenRunID                                    string
		OpenRunVersion                               int64
	}{p.Action, p.Interval, p.Source, p.Target, p.Supersedes, f.Home.Cluster.FSID, f.Peer.Cluster.FSID, f.Namespace,
		hc, pc, hr, pr, bs, p.Notes, p.Claims, p.Resync, p.Approval, openID, openVersion})
}
