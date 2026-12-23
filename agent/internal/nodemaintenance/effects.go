package nodemaintenance

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/nodemaint"

	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
)

// step runs the one guarded effect group of the operation's phase. A returned
// error is the step's blocker.
func (c *Controller) step(ctx context.Context, j *journal) error {
	if !j.Reviewed && (j.Status.Phase == nodemaint.PhaseCordoning || j.Status.Phase == nodemaint.PhaseDraining) {
		return errors.New("the journal has no approved pod UIDs; cancel and review a new maintenance plan")
	}
	switch j.Status.Phase {
	case nodemaint.PhaseCordoning:
		return c.cordonStep(ctx, j)
	case nodemaint.PhaseDraining:
		return c.drainStep(ctx, j)
	case nodemaint.PhaseSettling:
		return c.settleStep(ctx, j)
	case nodemaint.PhaseRestoring, nodemaint.PhaseCancelling:
		return c.restoreStep(ctx, j)
	case nodemaint.PhaseRecovering:
		return c.recoverStep(ctx, j)
	}
	return nil
}

// overdue: 15 minutes passed without progress (criterion 17).
func (c *Controller) overdue(j *journal) bool {
	return !j.Progress.IsZero() && c.now().Sub(j.Progress) > nodemaint.ProgressLimit
}

func (c *Controller) markProgress(j *journal) { j.Progress = c.now().UTC() }

// cordonStep re-reads the node and cordons it by one guarded patch.
func (c *Controller) cordonStep(ctx context.Context, j *journal) error {
	node := j.Status.Node
	if c.overdue(j) {
		return fmt.Errorf("no progress in %d minutes while cordoning node %s; resume to try again", int(nodemaint.ProgressLimit.Minutes()), node.Name)
	}
	live, err := c.kube.CoreV1().Nodes().Get(ctx, node.Name, metav1.GetOptions{})
	if err != nil {
		return unread(err, fmt.Sprintf("node %s cannot be read: %s", node.Name, serverMessage(err)))
	}
	if string(live.UID) != node.UID {
		return fmt.Errorf("node %s is not the planned node: its UID changed", node.Name)
	}
	marker := live.Annotations[nodemaint.MarkerAnnotation]
	if marker == j.Status.OperationID && live.Spec.Unschedulable {
		// Already applied: recognised by its marker.
		return c.cordoned(ctx, j, live)
	}
	if marker != "" && marker != j.Status.OperationID {
		return fmt.Errorf("node %s is held by node maintenance %s", node.Name, marker)
	}
	if op := live.Annotations[mountMarker]; op != "" {
		return fmt.Errorf("node %s is held by CephX mount maintenance %s", node.Name, op)
	}
	if !nodeReady(live) {
		return fmt.Errorf("node %s is not Ready", node.Name)
	}
	if live.Spec.Unschedulable != node.WasUnschedulable {
		return fmt.Errorf("node %s changed its scheduling since the plan", node.Name)
	}
	if err := c.patchCordon(ctx, j, live, false); err != nil {
		if errors.Is(err, errNodeChanged) {
			j.Status.Message = "Node changed while it was cordoned; reading it again"
			return nil
		}
		return err
	}
	return c.cordoned(ctx, j, live)
}

// cordoned records the boot ID at the cordon (a later change never stops the
// operation) and moves on to draining.
func (c *Controller) cordoned(ctx context.Context, j *journal, live *corev1.Node) error {
	j.Status.Node.BootID = live.Status.NodeInfo.BootID
	j.Status.Node.Ready = nodeReady(live)
	j.Status.Node.Rebooted = false
	j.Status.Phase = nodemaint.PhaseDraining
	j.Status.Message = "Draining the node"
	c.markProgress(j)
	return nil
}

// fence re-reads the node during the effect phases: it must be the planned
// node, still cordoned with this operation's marker.
func (c *Controller) fence(ctx context.Context, j *journal) (*corev1.Node, error) {
	node := j.Status.Node
	live, err := c.kube.CoreV1().Nodes().Get(ctx, node.Name, metav1.GetOptions{})
	if err != nil {
		return nil, unread(err, fmt.Sprintf("node %s cannot be read: %s", node.Name, serverMessage(err)))
	}
	if string(live.UID) != node.UID || live.Annotations[nodemaint.MarkerAnnotation] != j.Status.OperationID || !live.Spec.Unschedulable {
		return nil, fmt.Errorf("node %s lost its maintenance cordon or was replaced; cancel the operation and plan again", node.Name)
	}
	return live, nil
}

// drainStep evicts the next drain group (criteria 14 to 17).
func (c *Controller) drainStep(ctx context.Context, j *journal) error {
	if _, err := c.fence(ctx, j); err != nil {
		return err
	}
	pods, err := c.nodePods(ctx, j.Status.Node.Name)
	if err != nil {
		return err
	}
	live, _ := c.drainPods(pods, j.Namespace)
	remaining, arrived := classifyDrain(j, live)
	terminating := 0
	for _, p := range remaining {
		if p.terminating {
			terminating++
		}
	}
	if len(remaining) < j.LastRemaining {
		c.markProgress(j)
	}
	j.LastRemaining = len(remaining)
	j.Status.Drain = c.drainStatus(j, remaining, terminating, 0)
	if len(arrived) > 0 {
		sort.Strings(arrived)
		return fmt.Errorf("pods arrived after the maintenance plan was approved and are never evicted: %s; remove them or cancel the operation", names(arrived))
	}
	if len(remaining) == 0 {
		j.Status.Phase = nodemaint.PhaseSettling
		j.Status.Message = "Waiting for Ceph to absorb the stop"
		j.Waits = 0
		j.HoldWaitSince = time.Time{}
		c.markProgress(j)
		return nil
	}
	if c.overdue(j) {
		return c.stalled(j, remaining)
	}
	previous := j.Status.Drain.Deferred
	group, candidates := c.drainCandidates(remaining, previous)
	tried, accepted, deferred, err := c.evictBatch(ctx, j, candidates)
	j.Status.Drain = c.drainStatus(j, remaining, terminating, group)
	j.Status.Drain.Deferred = carryDeferrals(previous, deferred, remaining, tried)
	deferred = j.Status.Drain.Deferred
	if err != nil {
		return err
	}
	switch {
	case len(deferred) > 0:
		j.Status.Message = "Waiting for a disruption budget"
	case accepted > 0:
		j.Status.Message = fmt.Sprintf("Evicted %d pod(s) of group %d", accepted, group)
	default:
		j.Status.Message = "Waiting for pods to leave the node"
	}
	return nil
}

// classifyDrain compares live pods with the UIDs stored when the plan was approved.
func classifyDrain(j *journal, live []podInfo) (remaining []podInfo, arrived []string) {
	recorded := make(map[types.UID]bool, len(j.Recorded))
	for _, uid := range j.Recorded {
		recorded[uid] = true
	}
	for _, p := range live {
		switch {
		case recorded[p.uid]:
			remaining = append(remaining, p)
		case !p.terminating:
			what := p.key()
			if p.ctrl != nil {
				what += fmt.Sprintf(" (controller %s %s)", p.ctrl.Kind, p.ctrl.Name)
			} else {
				what += " (no controller)"
			}
			arrived = append(arrived, what)
		}
	}
	return remaining, arrived
}

// drainCandidates is the earliest group still on the node, the only one
// evicted from, and its pods to evict now: not terminating, and the agent's
// own pod only once no other pod of the group is left (criterion 15). The
// pods a budget deferred (deferred, oldest first) go after every pod not yet
// tried in the round, in that order, so blocked pods never keep an admissible
// one from being tried and each gets its turn again.
func (c *Controller) drainCandidates(remaining []podInfo, deferred []nodemaint.Deferral) (int, []podInfo) {
	group := remaining[0].group
	for _, p := range remaining {
		group = min(group, p.group)
	}
	var ordinary, self []podInfo
	for _, p := range remaining {
		switch {
		case p.group != group:
		case c.isSelf(p.ns, p.name):
			self = append(self, p)
		default:
			ordinary = append(ordinary, p)
		}
	}
	pool := ordinary
	if len(ordinary) == 0 {
		pool = self
	}
	held := map[string]bool{}
	for _, d := range deferred {
		held[d.Pod] = true
	}
	byKey := map[string]podInfo{}
	var candidates, retry []podInfo
	for _, p := range pool {
		switch {
		case p.terminating:
		case held[p.key()]:
			byKey[p.key()] = p
		default:
			candidates = append(candidates, p)
		}
	}
	for _, d := range deferred {
		if p, ok := byKey[d.Pod]; ok {
			retry = append(retry, p)
			delete(byKey, d.Pod)
		}
	}
	return group, append(candidates, retry...)
}

// carryDeferrals is the deferrals after a step: those of the round's earlier steps whose pod is still on the node and
// was not tried now (oldest first), then the ones this step produced. A pod tried again that no budget refused this
// time leaves the list.
func carryDeferrals(previous, now []nodemaint.Deferral, remaining, evicted []podInfo) []nodemaint.Deferral {
	tried := map[string]bool{}
	for _, p := range evicted {
		tried[p.key()] = true
	}
	onNode := map[string]bool{}
	for _, p := range remaining {
		onNode[p.key()] = true
	}
	out := []nodemaint.Deferral{}
	for _, d := range previous {
		if onNode[d.Pod] && !tried[d.Pod] {
			out = append(out, d)
		}
	}
	return append(out, now...)
}

// evictBatch sends at most MaxEvictionsPerStep evictions, each with its pod's
// UID as precondition (criterion 14): a 429 defers the pod, a 409 is
// re-observed by the next step, and any other failure stops the step without a
// forced deletion. tried is the candidates it sent one for: with no time left
// for another, the next step goes on with the rest.
func (c *Controller) evictBatch(ctx context.Context, j *journal, candidates []podInfo) (tried []podInfo, accepted int, deferred []nodemaint.Deferral, err error) {
	node := j.Status.Node
	if err := roomForEffect(ctx); err != nil {
		return nil, 0, nil, err
	}
	for _, p := range candidates[:min(len(candidates), nodemaint.MaxEvictionsPerStep)] {
		if roomForEffect(ctx) != nil {
			break
		}
		tried = append(tried, p)
		uid := p.uid
		evictErr := c.kube.PolicyV1().Evictions(p.ns).Evict(ctx, &policyv1.Eviction{
			ObjectMeta:    metav1.ObjectMeta{Name: p.name, Namespace: p.ns},
			DeleteOptions: &metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &uid}},
		})
		switch {
		case evictErr == nil || apierrors.IsNotFound(evictErr):
			accepted++
			c.markProgress(j)
			if !slices.Contains(j.Evicted, uid) {
				j.Evicted = append(j.Evicted, uid)
			}
			if p.group == nodemaint.GroupOSDs && j.OSDStoppedAt == "" {
				j.OSDStoppedAt = c.now().UTC().Format(time.RFC3339)
			}
			c.log.InfoContext(ctx, "Node maintenance evicted pod", "operation_id", j.Status.OperationID, "node", node.Name, "pod", p.key(), "pod_uid", string(uid), "group", p.group, "already_gone", evictErr != nil)
		case apierrors.IsTooManyRequests(evictErr):
			budget := c.budgetOf(ctx, &p)
			deferred = append(deferred, nodemaint.Deferral{Pod: p.key(), Budget: budget})
			c.log.InfoContext(ctx, "Node maintenance eviction deferred by a disruption budget", "operation_id", j.Status.OperationID, "node", node.Name, "pod", p.key(), "budget", budget)
		case apierrors.IsConflict(evictErr):
			c.log.InfoContext(ctx, "Node maintenance eviction refused by its UID precondition; re-observing", "operation_id", j.Status.OperationID, "node", node.Name, "pod", p.key(), "pod_uid", string(uid))
		default:
			c.log.WarnContext(ctx, "Node maintenance eviction not confirmed", "operation_id", j.Status.OperationID, "node", node.Name, "pod", p.key(), "error", evictErr)
			return tried, accepted, deferred, fmt.Errorf("eviction of %s was not confirmed; no forced deletion attempted (the API server answered: %s)", p.key(), serverMessage(evictErr))
		}
	}
	return tried, accepted, deferred, nil
}

func (c *Controller) drainStatus(j *journal, remaining []podInfo, terminating, group int) *nodemaint.Drain {
	d := &nodemaint.Drain{Group: group, Evicted: len(j.Evicted), Remaining: len(remaining), Terminating: terminating, Deferred: []nodemaint.Deferral{}}
	if j.Status.Drain != nil {
		if group == 0 {
			d.Group = j.Status.Drain.Group
		}
		d.Deferred = slices.Clone(j.Status.Drain.Deferred)
	}
	return d
}

// budgetReadTimeout bounds the read of a deferred pod's budgets, which only
// names them, so that it never uses up the step's time.
const budgetReadTimeout = 5 * time.Second

// budgetOf names the disruption budget(s) covering the pod, for a deferral.
func (c *Controller) budgetOf(ctx context.Context, p *podInfo) string {
	ctx, cancel := context.WithTimeout(ctx, budgetReadTimeout)
	defer cancel()
	l, err := c.kube.PolicyV1().PodDisruptionBudgets(p.ns).List(ctx, metav1.ListOptions{})
	if err != nil {
		return ""
	}
	var found []string
	for i := range l.Items {
		b := &l.Items[i]
		if b.Spec.Selector == nil {
			continue
		}
		sel, err := metav1.LabelSelectorAsSelector(b.Spec.Selector)
		if err == nil && sel.Matches(labels.Set(p.pod.Labels)) {
			found = append(found, b.Name)
		}
	}
	sort.Strings(found)
	return strings.Join(found, ", ")
}

// stalled is the blocker of 15 minutes without progress: the pods still on the
// node and, for each held one, its budget or that it is stuck terminating.
func (c *Controller) stalled(j *journal, remaining []podInfo) error {
	budgets := map[string]string{}
	if j.Status.Drain != nil {
		for _, d := range j.Status.Drain.Deferred {
			budgets[d.Pod] = d.Budget
		}
	}
	var held []string
	for _, p := range remaining {
		switch {
		case p.terminating:
			held = append(held, p.key()+" (stuck terminating)")
		default:
			if b, ok := budgets[p.key()]; ok {
				if b == "" {
					b = "a disruption budget"
				}
				held = append(held, fmt.Sprintf("%s (held by budget %s)", p.key(), b))
			} else {
				held = append(held, p.key())
			}
		}
	}
	return fmt.Errorf("no progress in %d minutes; pods still on the node: %s", int(nodemaint.ProgressLimit.Minutes()), names(held))
}

// facts reads Ceph for the recorded daemons.
func (c *Controller) facts(ctx context.Context, j *journal) (*nodemaint.CephFacts, error) {
	return c.readFacts(ctx, j.Namespace, nodemaint.InspectRequest{OSDs: j.OSDs, Mons: j.Mons, PGHealthyRegex: j.PGRegex})
}

// settleStep waits until the node's OSDs are down and no placement group is
// inactive, the waits counted and bounded (criterion 18), and then for Rook's
// hold (D7, criterion 43).
func (c *Controller) settleStep(ctx context.Context, j *journal) error {
	f, err := c.facts(ctx, j)
	if err != nil {
		return err
	}
	var up, missing []string
	states := map[int]nodemaint.OSDState{}
	for _, o := range f.OSDs {
		states[o.ID] = o
	}
	for _, id := range j.OSDs {
		o, ok := states[id]
		switch {
		case !ok:
			missing = append(missing, fmt.Sprintf("osd.%d", id))
		case o.Up:
			up = append(up, fmt.Sprintf("osd.%d", id))
		}
	}
	j.Status.Hold = c.hold(j, f)
	if len(up) == 0 && len(missing) == 0 && f.Inactive == 0 {
		return c.awaitHold(ctx, j, f)
	}
	j.Waits++
	var why []string
	if len(missing) > 0 {
		why = append(why, "OSDs missing from the OSD map: "+strings.Join(missing, ", "))
	}
	if len(up) > 0 {
		why = append(why, "OSDs still up: "+strings.Join(up, ", "))
	}
	if f.Inactive > 0 {
		why = append(why, fmt.Sprintf("%d placement group(s) inactive (%s)", f.Inactive, names(f.InactivePGs)))
	}
	if j.Waits >= nodemaint.SettleObservations {
		return fmt.Errorf("after %d observations Ceph has not settled: %s; resume to wait again, or cancel to bring the node back", j.Waits, strings.Join(why, "; "))
	}
	j.Status.Message = fmt.Sprintf("Waiting for Ceph (%d of %d observations): %s", j.Waits, nodemaint.SettleObservations, strings.Join(why, "; "))
	return nil
}

// awaitHold ends settling once Ceph has absorbed the stop (D7, criterion 43).
// The node is `ready` once Rook's hold is on a CRUSH ancestor of its OSDs, and
// at once when it has no OSD. Otherwise the wait is timed from its first
// observation, never counted toward criterion 18, and bounded by
// nodemaint.HoldWait: at the bound a cluster whose placement groups all match
// the healthy pattern is `ready` without a hold, because Rook holds nothing
// while every placement group is clean, and any other stops with a blocker. A
// CephCluster that no longer lets Rook manage budgets stops the step at once;
// one that cannot be read leaves the wait to its bound. Cefiro sets no flag
// (D2).
func (c *Controller) awaitHold(ctx context.Context, j *journal, f *nodemaint.CephFacts) error {
	domain := j.Status.Hold.FailureDomain
	if len(j.OSDs) == 0 || j.Status.Hold.Present {
		c.ready(j, "The node is ready for maintenance")
		return nil
	}
	if s, err := c.readCluster(ctx, j.Namespace, j.Name, j.Status.ClusterUID); err == nil && !s.manageBudgets {
		return fmt.Errorf(`the CephCluster no longer lets Rook manage disruption budgets, so Rook will not hold noout on %s: turn on the cluster setting "Manage PodDisruptionBudgets" and resume, or cancel to bring the node back`, domain)
	}
	now := c.now().UTC()
	if j.HoldWaitSince.IsZero() || j.HoldWaitSince.After(now) {
		// A start in the future (another agent's clock) would stretch the
		// bound; the wait restarts on this agent's clock instead.
		j.HoldWaitSince = now
	}
	waited := now.Sub(j.HoldWaitSince)
	if waited < nodemaint.HoldWait {
		j.Status.Message = fmt.Sprintf("Waiting for Rook to hold noout on %s (%d of %d s); Rook sets it about 30 seconds after an OSD stops",
			domain, int(waited.Seconds()), int(nodemaint.HoldWait.Seconds()))
		return nil
	}
	if f.Unhealthy == 0 {
		c.ready(j, "The node is ready for maintenance")
		return nil
	}
	osds := make([]string, 0, len(j.OSDs))
	for _, id := range j.OSDs {
		osds = append(osds, fmt.Sprintf("osd.%d", id))
	}
	return fmt.Errorf("no noout from Rook on %s %d minutes after the node's OSDs were seen down, and %d placement group(s) are not healthy: Ceph will mark %s out after its down/out interval (mon_osd_down_out_interval, 10 minutes by default) and copy their data elsewhere. Check that the Rook operator is running and reconciling this cluster; resume to wait again, or cancel to bring the node back",
		domain, int(nodemaint.HoldWait.Minutes()), f.Unhealthy, names(osds))
}

// ready hands the node over: the window opens.
func (c *Controller) ready(j *journal, message string) {
	j.Status.Phase = nodemaint.PhaseReady
	j.Status.ReadyAt = c.now().UTC().Format(time.RFC3339)
	j.Status.Message = message
	j.Waits = 0
}

// hold is Rook's hold as Ceph reports it now.
func (c *Controller) hold(j *journal, f *nodemaint.CephFacts) *nodemaint.Hold {
	h := &nodemaint.Hold{FailureDomain: j.Status.Node.FailureDomain, TimeoutMinutes: j.Timeout}
	if f.HostBucket != "" && len(j.OSDs) > 0 {
		h.FailureDomain = f.HostBucket
	}
	if len(f.HoldBuckets) > 0 {
		h.Present = true
		h.FailureDomain = strings.Join(f.HoldBuckets, ", ")
		from := j.OSDStoppedAt
		if from == "" {
			from = j.Status.ReadyAt
		}
		if t, err := time.Parse(time.RFC3339, from); err == nil {
			h.ReleasesAt = t.Add(time.Duration(j.Timeout) * time.Minute).UTC().Format(time.RFC3339)
		}
	}
	return h
}

// refreshReady fills a status answered in `ready` with what is live: the
// node's readiness and boot ID, whether it restarted, and Rook's hold, with a
// note when it is absent from a node with OSDs (criterion 19). A read that
// fails becomes a note; nothing is written.
func (c *Controller) refreshReady(ctx context.Context, j *journal, st *nodemaint.Status) {
	live, err := c.kube.CoreV1().Nodes().Get(ctx, j.Status.Node.Name, metav1.GetOptions{})
	switch {
	case err != nil:
		st.Notes = append(st.Notes, "The node cannot be read: "+serverMessage(err))
	default:
		st.Node.Ready = nodeReady(live)
		st.Node.Rebooted = live.Status.NodeInfo.BootID != "" && live.Status.NodeInfo.BootID != j.Status.Node.BootID
		if st.Node.Rebooted {
			st.Node.BootID = live.Status.NodeInfo.BootID
		}
	}
	f, err := c.facts(ctx, j)
	if err != nil {
		st.Notes = append(st.Notes, "Rook's hold cannot be read: "+err.Error())
		return
	}
	st.Hold = c.hold(j, f)
	switch {
	case st.Hold.Present || len(j.OSDs) == 0:
		// A node without OSDs has no hold to expect.
	case f.Unhealthy == 0:
		st.Notes = append(st.Notes, fmt.Sprintf("Rook holds no noout on %s: every placement group is healthy without the node's OSDs", st.Hold.FailureDomain))
	default:
		st.Notes = append(st.Notes, fmt.Sprintf("Rook holds no noout on %s: Ceph will mark the node's OSDs out after its down/out interval and start copying their data elsewhere", st.Hold.FailureDomain))
	}
}

// restoreStep restores the node as restoring and cancelling do: only a node
// carrying this operation's marker, with the recorded UID, is patched.
func (c *Controller) restoreStep(ctx context.Context, j *journal) error {
	node := j.Status.Node
	live, err := c.kube.CoreV1().Nodes().Get(ctx, node.Name, metav1.GetOptions{})
	switch {
	case apierrors.IsNotFound(err):
		c.log.InfoContext(ctx, "Node maintenance restore skipped a deleted node", "operation_id", j.Status.OperationID, "node", node.Name)
		return c.restored(ctx, j)
	case err != nil:
		return unread(err, fmt.Sprintf("node %s cannot be read: %s; the node may remain cordoned", node.Name, serverMessage(err)))
	case string(live.UID) != node.UID:
		c.log.WarnContext(ctx, "Node maintenance restore skipped a replaced node", "operation_id", j.Status.OperationID, "node", node.Name, "planned_uid", node.UID, "live_uid", string(live.UID))
		return c.restored(ctx, j)
	case live.Annotations[nodemaint.MarkerAnnotation] != j.Status.OperationID:
		// Not our cordon (or none left): keep whatever the node has.
		noteReboot(j, live)
		return c.restored(ctx, j)
	}
	noteReboot(j, live)
	err = c.patchCordon(ctx, j, live, true)
	if !unanswered(err) {
		j.Waits = 0 // every read answered: a new row of unanswered ones starts
	}
	if err != nil {
		if errors.Is(err, errNodeChanged) {
			j.Status.Message = "Node changed while its scheduling was restored; reading it again"
			return nil
		}
		return err
	}
	return c.restored(ctx, j)
}

// noteReboot records in the journal, once the window is over, that the node
// restarted since the cordon, so restoring, recovering and the finished
// operation keep reporting it (criteria 19 and 36). It only ever sets the
// flag; the boot ID becomes the live one.
func noteReboot(j *journal, live *corev1.Node) {
	if boot := live.Status.NodeInfo.BootID; boot != "" && boot != j.Status.Node.BootID {
		j.Status.Node.Rebooted = true
		j.Status.Node.BootID = boot
	}
}

func (c *Controller) restored(ctx context.Context, j *journal) error {
	c.markProgress(j)
	j.Waits = 0
	if j.Status.Phase == nodemaint.PhaseCancelling {
		j.Status.Phase = nodemaint.PhaseCancelled
		j.Status.Message = "Cancelled: the node's scheduling is restored"
		return nil
	}
	j.Status.Phase = nodemaint.PhaseRecovering
	j.Status.Message = "Waiting for the node and Ceph to recover"
	return nil
}

// recoverStep completes only when the recovery holds (criterion 26); until
// then Missing names what is not back.
func (c *Controller) recoverStep(ctx context.Context, j *journal) error {
	var missing []string
	node := j.Status.Node
	live, err := c.kube.CoreV1().Nodes().Get(ctx, node.Name, metav1.GetOptions{})
	switch {
	case apierrors.IsNotFound(err):
		missing = append(missing, fmt.Sprintf("node %s does not exist", node.Name))
	case err != nil:
		return unread(err, fmt.Sprintf("node %s cannot be read: %s", node.Name, serverMessage(err)))
	case !nodeReady(live):
		missing = append(missing, fmt.Sprintf("node %s is not Ready", node.Name))
	}
	if err == nil {
		noteReboot(j, live)
	}
	f, err := c.facts(ctx, j)
	if err != nil {
		return err
	}
	osds := map[int]nodemaint.OSDState{}
	for _, o := range f.OSDs {
		osds[o.ID] = o
	}
	for _, id := range j.OSDs {
		o, ok := osds[id]
		switch {
		case !ok:
			missing = append(missing, fmt.Sprintf("osd.%d is not in the OSD map", id))
		case !o.Up:
			missing = append(missing, fmt.Sprintf("osd.%d is not up", id))
		case !o.In:
			missing = append(missing, fmt.Sprintf("osd.%d is not in", id))
		}
	}
	for _, m := range j.Mons {
		if slices.Contains(f.MonMap, m) && !slices.Contains(f.Quorum, m) {
			missing = append(missing, fmt.Sprintf("monitor %s is not in quorum", m))
		}
	}
	j.Status.Hold = c.hold(j, f)
	if j.Status.Hold.Present {
		missing = append(missing, fmt.Sprintf("Rook still holds noout on %s", j.Status.Hold.FailureDomain))
	}
	if f.Inactive > 0 || f.Unhealthy > 0 {
		missing = append(missing, fmt.Sprintf("%d placement group(s) are inactive and %d do not match the healthy pattern", f.Inactive, f.Unhealthy))
	}
	if len(missing) == 0 {
		j.Status.Phase = nodemaint.PhaseComplete
		j.Status.Missing = []string{}
		j.Status.Message = "The node and Ceph have recovered"
		return nil
	}
	j.Waits++
	j.Status.Missing = missing
	j.Status.Message = fmt.Sprintf("Waiting for the recovery (observation %d)", j.Waits)
	return nil
}
