package mountmaintenance

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/cephx"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

// nodeLimit bounds a node's disruptive phases without progress.
const nodeLimit = 15 * time.Minute

// nodeLimited reports the phases the node limit stops: those that cordon,
// evict or wait for the release. restoring ends the disruption and always
// runs; waiting_ready only reports the overrun.
func nodeLimited(phase string) bool {
	return phase == "cordoning" || phase == "draining" || phase == "verifying_unmount"
}

func (c *Controller) step(ctx context.Context, j *journal, live *inventory) error {
	pruneEvicted(j.Nodes, live.pods)
	if j.Status.Phase == "preflight" {
		return c.preflightStep(ctx, j)
	}
	for idx := range j.Status.Nodes {
		node := &j.Status.Nodes[idx]
		state := &j.Nodes[idx]
		if node.Phase == "verified" {
			continue
		}
		// started_at is the node's last progress: its start, a phase change
		// or an accepted eviction.
		overdue := !state.StartedAt.IsZero() && c.now().Sub(state.StartedAt) > nodeLimit
		if overdue && nodeLimited(node.Phase) {
			return fmt.Errorf("maintenance on node %s made no progress for over 15 minutes; inspect blockers, then resume or cancel", node.Name)
		}
		phase := node.Phase
		err := c.nodeStep(ctx, j, live, node, state)
		if node.Phase != phase {
			state.StartedAt = c.now()
		} else if overdue && phase == "waiting_ready" {
			node.Message = "Waiting for replacement workloads to become Ready for over 15 minutes; inspect the approved workloads, or cancel"
		}
		return err
	}
	return c.finalVerificationStep(ctx, j, live)
}

func probeEmpty(p MountProbe) bool {
	return p.Protocol == 1 && p.Error == "" && p.Mounts == 0 && p.RBDDevices == 0 && p.NBDDevices == 0 && p.KernelClients == 0 && p.FuseClients == 0
}

func probeUsesCurrentCredentials(p MountProbe, generation int64) bool {
	if p.Protocol != 1 || p.Error != "" || p.CredentialUsers == nil || p.NBDDevices != 0 || p.FuseClients != 0 || p.KernelClients != p.IdentifiedKernelClients {
		return false
	}
	if (p.Mounts > 0 || p.RBDDevices > 0 || p.KernelClients > 0) && len(p.CredentialUsers) == 0 {
		return false
	}
	for _, user := range p.CredentialUsers {
		if user != fmt.Sprintf("csi-rbd-node.%d", generation) && user != fmt.Sprintf("csi-cephfs-node.%d", generation) {
			return false
		}
	}
	return true
}

// workloadsRecovered judges each approved owner against its current desired
// state, not the Ready count recorded at start: every existing pod of the
// owner is Ready, and its Ready pods reach min(approved, desired replicas).
// The owner is read only when its Ready pods fall short of the approved
// count; one that no longer exists, or whose name now belongs to another
// UID, wants none, so a superseded or scaled-down owner recovers once its
// pods are gone. Every evicted pod must also be gone or terminal.
//
// It runs on every waiting_ready and final-verification step and every status
// of a complete journal, so the pods are indexed once per call by approved
// owner instead of scanned once per owner.
func (c *Controller) workloadsRecovered(ctx context.Context, j *journal, pods []podRecord) (bool, error) {
	type tally struct {
		ready   int
		unready bool // a pod of the owner is not Ready
	}
	tallies := make(map[types.UID]tally, len(j.Owners))
	for _, owner := range j.Owners {
		tallies[owner.UID] = tally{}
	}
	for n := range pods {
		p := &pods[n]
		if p.controller == nil || terminalPod(p) {
			continue
		}
		t, approved := tallies[p.controller.UID]
		if !approved {
			continue
		}
		if podReady(p) {
			t.ready++
		} else {
			t.unready = true
		}
		tallies[p.controller.UID] = t
	}
	for _, owner := range j.Owners {
		t := tallies[owner.UID]
		if t.unready {
			return false, nil
		}
		ready := t.ready
		if ready >= owner.Ready {
			continue
		}
		desired, err := c.desiredReplicas(ctx, owner)
		if err != nil {
			return false, err
		}
		if ready < min(owner.Ready, desired) {
			return false, nil
		}
		c.logReducedOwner(ctx, j, owner, ready, desired)
	}
	return evictedWorkloadsTerminated(j.Nodes, pods), nil
}

// desiredReplicas is how many replicas an approved owner wants now: 0 when it
// is gone or its name belongs to another object.
func (c *Controller) desiredReplicas(ctx context.Context, owner ownerState) (int, error) {
	if owner.Kind != "ReplicaSet" && owner.Kind != "StatefulSet" {
		return 0, fmt.Errorf("workload owner %s/%s has an unsupported kind %q; its recovery cannot be verified", owner.Namespace, owner.Name, owner.Kind)
	}
	spec, err := c.readController(ctx, owner.Namespace, owner.Name, owner.Kind)
	switch {
	case apierrors.IsNotFound(err) || (err == nil && spec.uid != owner.UID):
		return 0, nil
	case err != nil:
		return 0, unread(err, fmt.Sprintf("workload owner %s %s/%s cannot be read to verify its recovery", owner.Kind, owner.Namespace, owner.Name))
	case spec.replicas == nil:
		return 1, nil // the API server defaults it to 1
	}
	return int(*spec.replicas), nil
}

// logReducedOwner logs an owner counted as recovered below the Ready count
// approved at start, once per operation, owner and desired count.
func (c *Controller) logReducedOwner(ctx context.Context, j *journal, owner ownerState, ready, desired int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.loggedOperation != j.Status.OperationID || c.loggedOwners == nil {
		c.loggedOperation, c.loggedOwners = j.Status.OperationID, map[types.UID]int{}
	}
	if logged, ok := c.loggedOwners[owner.UID]; ok && logged == desired {
		return
	}
	c.loggedOwners[owner.UID] = desired
	c.log.InfoContext(ctx, "Mount maintenance counts a scaled-down or superseded workload owner as recovered at its current desired replicas", "operation_id", j.Status.OperationID, "owner", owner.Kind+" "+owner.Namespace+"/"+owner.Name, "approved_ready", owner.Ready, "desired", desired, "ready", ready)
}

func (c *Controller) verifyCordon(ctx context.Context, j *journal, n cephx.MountNode) error {
	live, err := c.kube.CoreV1().Nodes().Get(ctx, n.Name, metav1.GetOptions{})
	if err != nil {
		return unread(err, fmt.Sprintf("node %s cannot be read to verify its maintenance fence", n.Name))
	}
	if string(live.UID) != n.UID || live.Status.NodeInfo.BootID != n.BootID || !nodeReady(*live) || !live.Spec.Unschedulable || live.Annotations[ownerAnnotation] != j.Status.OperationID {
		return fmt.Errorf("node %s lost its maintenance fence or boot identity", n.Name)
	}
	return nil
}

func (c *Controller) cordon(ctx context.Context, j *journal, n cephx.MountNode, restore bool) error {
	live, err := c.kube.CoreV1().Nodes().Get(ctx, n.Name, metav1.GetOptions{})
	if err != nil {
		return unread(err, fmt.Sprintf("node %s identity cannot be verified", n.Name))
	}
	if string(live.UID) != n.UID {
		return fmt.Errorf("node %s identity cannot be verified", n.Name)
	}
	owner := live.Annotations[ownerAnnotation]
	if restore && owner == "" {
		if live.Spec.Unschedulable == n.WasUnschedulable {
			return nil
		}
		return fmt.Errorf("node %s scheduling changed without the maintenance marker; manual reconciliation required", n.Name)
	}
	if owner != "" && owner != j.Status.OperationID {
		return fmt.Errorf("node %s is owned by another maintenance operation", n.Name)
	}
	if !restore && owner == j.Status.OperationID && live.Spec.Unschedulable {
		return nil
	}
	if !restore && (live.Status.NodeInfo.BootID != n.BootID || !nodeReady(*live) || live.Spec.Unschedulable != n.WasUnschedulable) {
		return fmt.Errorf("node %s changed since the approved plan", n.Name)
	}
	return c.patchCordon(ctx, j, n, live, restore)
}

func (c *Controller) cancelStep(ctx context.Context, j *journal) error {
	for _, n := range j.Status.Nodes {
		live, err := c.kube.CoreV1().Nodes().Get(ctx, n.Name, metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			continue // the planned node is gone, and our marker with it
		}
		if err != nil {
			return unread(err, fmt.Sprintf("cannot verify node %s during cancellation", n.Name))
		}
		if string(live.UID) != n.UID {
			// Another node object took the name: nothing of ours to restore,
			// and a node whose identity we did not plan is never patched.
			if live.Annotations[ownerAnnotation] == j.Status.OperationID {
				c.log.WarnContext(ctx, "Mount maintenance cancellation skipped a replaced node carrying this operation's marker", "operation_id", j.Status.OperationID, "node", n.Name, "planned_uid", n.UID, "live_uid", string(live.UID))
			}
			continue
		}
		if live.Annotations[ownerAnnotation] == j.Status.OperationID {
			if err := c.cordon(ctx, j, n, true); !errors.Is(err, errNodeChanged) {
				return err
			}
			return nil // nothing was written; the next step reads the node again
		}
	}
	done, err := c.deleteProbe(ctx, j)
	if err != nil || !done {
		return err
	}
	j.ProbeName = ""
	j.ProbeUID = ""
	j.ProbeResult = nil
	j.ProbeDiscard = false
	j.ProbeFailures = 0
	j.Cancelling = false
	j.Status.Phase = "cancelled"
	j.Status.Blockers = []string{}
	j.Status.Verified = false
	return nil
}

func (c *Controller) preflightStep(ctx context.Context, j *journal) error {
	if j.PreflightIndex >= len(j.Status.Nodes) {
		j.Status.Phase = "renewing"
		return nil
	}
	node := j.Status.Nodes[j.PreflightIndex]
	p, err := c.observe(ctx, j, node)
	if err != nil {
		return err
	}
	if p == nil {
		return nil
	}
	if p.NBDDevices > 0 || p.FuseClients > 0 || slices.Contains(p.CredentialUsers, "unsupported-client") {
		return fmt.Errorf("node %s uses a userspace mapping or an unmanaged Ceph identity; verified maintenance currently requires managed kernel RBD/CephFS mounts", node.Name)
	}
	j.PreflightIndex++
	return nil
}

// recoveryWaitLimit bounds the final-verification steps that find workloads
// not recovered: at the API worker's 3 s cadence, at least 15 minutes.
const recoveryWaitLimit = 300

const (
	verifiedNodeMessage      = "Full release and current CSI identity verified; workload readiness restored"
	finalRecoveryWaitMessage = "Waiting for workload readiness before the final placement check"
)

// finalWaitNode is the node the next final check concerns, which shows a
// final-verification wait as waiting_ready does for its node; nil without
// nodes.
func finalWaitNode(j *journal) *cephx.MountNode {
	if len(j.Status.Nodes) == 0 {
		return nil
	}
	return &j.Status.Nodes[min(j.CredentialCheckIndex, len(j.Status.Nodes)-1)]
}

func (c *Controller) finalVerificationStep(ctx context.Context, j *journal, live *inventory) error {
	recovered, err := c.workloadsRecovered(ctx, j, live.pods)
	if err != nil {
		return err
	}
	waiting := finalWaitNode(j)
	if !recovered {
		// A momentary readiness dip waits; every step, the completing one
		// included, still requires recovery before it advances.
		j.RecoveryWaits++
		if j.RecoveryWaits >= recoveryWaitLimit {
			return fmt.Errorf("workload readiness did not recover during final verification within %d checks (at least 15 minutes); inspect the approved workloads, then resume or cancel", recoveryWaitLimit)
		}
		if waiting != nil {
			waiting.Message = finalRecoveryWaitMessage
		}
		return nil
	}
	j.RecoveryWaits = 0
	if waiting != nil && waiting.Message == finalRecoveryWaitMessage {
		waiting.Message = verifiedNodeMessage
	}
	// A workload can move onto an earlier node while a later node drains.
	// Check the final placement too, including kubelet using a cached old Secret.
	if j.CredentialCheckIndex < len(j.Status.Nodes) {
		node := &j.Status.Nodes[j.CredentialCheckIndex]
		p, err := c.observe(ctx, j, *node)
		if err != nil || p == nil {
			return err
		}
		if !probeUsesCurrentCredentials(*p, j.Status.Generation) {
			return fmt.Errorf("node %s has previous or unverified credentials in the final workload placement; cancel and create a fresh maintenance plan", node.Name)
		}
		node.CredentialsVerifiedAt = c.now().UTC().Format(time.RFC3339)
		j.CredentialCheckIndex++
		return nil
	}
	j.Status.Phase = "complete"
	j.Status.Verified = true
	return nil
}

func (c *Controller) nodeStep(ctx context.Context, j *journal, live *inventory, node *cephx.MountNode, state *nodeState) error {
	switch node.Phase {
	case "pending":
		state.StartedAt = c.now()
		node.Phase = "cordoning"
		return nil
	case "cordoning":
		if err := c.cordon(ctx, j, *node, false); err != nil {
			return reobserveNode(err, node)
		}
		node.Phase = "draining"
		return nil
	case "draining":
		return c.drainNode(ctx, j, live, node, state)
	case "verifying_unmount":
		return c.verifyNodeUnmount(ctx, j, live, node)
	case "restoring":
		if err := c.cordon(ctx, j, *node, true); err != nil {
			return reobserveNode(err, node)
		}
		state.Consumers = nil
		node.Phase = "waiting_ready"
		node.Message = "Waiting for replacement workloads to become Ready"
		return nil
	case "waiting_ready":
		return c.verifyNodeRecovery(ctx, j, live, node)
	default:
		return fmt.Errorf("unknown node maintenance phase")
	}
}

// drainNode evicts the first consumer on the node that is neither terminating
// nor deferred by its disruption budget or a replaced pod, one eviction per
// step, so a slow or budgeted consumer does not hold back the others. The
// node stays draining while any consumer is left.
func (c *Controller) drainNode(ctx context.Context, j *journal, live *inventory, node *cephx.MountNode, state *nodeState) error {
	if err := c.verifyCordon(ctx, j, *node); err != nil {
		return err
	}
	consumers := []*podRecord{}
	for n := range live.pods {
		pod := &live.pods[n]
		if pod.nodeName == node.Name && usesClaims(pod, live.claims) && !terminalPod(pod) {
			consumers = append(consumers, pod)
		}
	}
	if state.Consumers == nil {
		// Recorded once the cordon is observed: a consumer that appears later
		// passed the cordon, and so would every replacement of it.
		state.Consumers = []types.UID{}
		for _, pod := range consumers {
			state.Consumers = append(state.Consumers, pod.uid)
		}
	}
	waiting := ""
	for _, pod := range consumers {
		if pod.terminating {
			if waiting == "" {
				waiting = terminationMessage
			}
			continue
		}
		if !slices.Contains(state.Consumers, pod.uid) {
			c.log.WarnContext(ctx, "Mount maintenance found a consumer that returned to the cordoned node; it is not evicted again", "operation_id", j.Status.OperationID, "node", node.Name, "pod", pod.key, "pod_uid", string(pod.uid))
			return fmt.Errorf("workload %s/%s arrived on cordoned node %s after its drain began (its controller sets nodeName, it tolerates node.kubernetes.io/unschedulable, or a scheduler ignored the cordon); it is not evicted again: move it off the node, then resume, or cancel", pod.namespace, pod.name, node.Name)
		}
		evicted, err := c.evictWorkload(ctx, j, node, state, pod)
		if err != nil {
			return err
		}
		if evicted {
			state.StartedAt = c.now() // an accepted eviction is progress
			return nil
		}
		waiting = node.Message
	}
	if waiting != "" {
		node.Message = waiting
		return nil
	}
	node.Phase = "verifying_unmount"
	node.Message = "Checking mounts, mappings and remaining Ceph clients"
	return nil
}

func (c *Controller) verifyNodeUnmount(ctx context.Context, j *journal, live *inventory, node *cephx.MountNode) error {
	if err := c.verifyCordon(ctx, j, *node); err != nil {
		return err
	}
	// Cordon does not stop pods with nodeName or tolerations. A fresh
	// inventory must show no consumers before accepting a zero observation.
	for n := range live.pods {
		if p := &live.pods[n]; p.nodeName == node.Name && usesClaims(p, live.claims) && !terminalPod(p) {
			node.Phase = "draining"
			// A probe taken (or still running) before this consumer left
			// would vouch for a release that has not happened: discard it,
			// so verification waits for a probe started after the drain.
			if j.ProbeName != "" || j.ProbeResult != nil {
				j.ProbeResult = nil
				j.ProbeDiscard = true
				j.ProbeWaits = 0
			}
			return nil
		}
	}
	probe, err := c.observe(ctx, j, *node)
	if err != nil {
		return err
	}
	if probe == nil {
		return nil
	}
	if !probeEmpty(*probe) {
		node.Message = fmt.Sprintf("Waiting for complete release: %d mounts, %d RBD devices, %d NBD devices, %d kernel clients, %d FUSE clients", probe.Mounts, probe.RBDDevices, probe.NBDDevices, probe.KernelClients, probe.FuseClients)
		return nil
	}
	node.UnmountedAt = c.now().UTC().Format(time.RFC3339)
	node.Phase = "restoring"
	return nil
}

func (c *Controller) verifyNodeRecovery(ctx context.Context, j *journal, live *inventory, node *cephx.MountNode) error {
	if recovered, err := c.workloadsRecovered(ctx, j, live.pods); err != nil || !recovered {
		return err
	}
	p, err := c.observe(ctx, j, *node)
	if err != nil || p == nil {
		return err
	}
	if !probeUsesCurrentCredentials(*p, j.Status.Generation) {
		return fmt.Errorf("node %s has an unverified or previous credential identity after remount; cancel and review a fresh maintenance plan", node.Name)
	}
	node.CredentialsVerifiedAt = c.now().UTC().Format(time.RFC3339)
	node.Phase = "verified"
	node.Message = verifiedNodeMessage
	return nil
}

const terminationMessage = "Waiting for workload termination"

// evictWorkload sends one UID-preconditioned eviction and reports whether it
// was accepted (or the pod was already gone). A disruption budget (429) or a
// pod replaced since the inventory (409) defers it: nothing was evicted.
func (c *Controller) evictWorkload(ctx context.Context, j *journal, node *cephx.MountNode, state *nodeState, pod *podRecord) (bool, error) {
	if pod.terminating {
		node.Message = terminationMessage
		return false, nil
	}
	owner := pod.controller
	if owner == nil || !slices.ContainsFunc(j.Owners, func(o ownerState) bool { return o.UID == owner.UID }) {
		return false, fmt.Errorf("workload ownership changed on node %s; review before further evictions", node.Name)
	}
	if err := roomForEffect(ctx, j); err != nil {
		return false, err
	}
	uid := pod.uid
	err := c.kube.PolicyV1().Evictions(pod.namespace).Evict(ctx, &policyv1.Eviction{ObjectMeta: metav1.ObjectMeta{Name: pod.name, Namespace: pod.namespace}, DeleteOptions: &metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &uid}}})
	if apierrors.IsTooManyRequests(err) {
		node.Message = "Waiting for the workload disruption budget"
		c.log.InfoContext(ctx, "Mount maintenance eviction deferred by disruption budget", "operation_id", j.Status.OperationID, "node", node.Name, "pod", pod.key)
		return false, nil
	}
	if apierrors.IsConflict(err) {
		node.Message = "Waiting to observe a workload replaced since the last inventory"
		c.log.InfoContext(ctx, "Mount maintenance eviction refused by its UID precondition; re-observing", "operation_id", j.Status.OperationID, "node", node.Name, "pod", pod.key, "pod_uid", string(uid))
		return false, nil
	}
	if err != nil && !apierrors.IsNotFound(err) {
		c.log.WarnContext(ctx, "Mount maintenance eviction not confirmed", "operation_id", j.Status.OperationID, "node", node.Name, "pod", pod.key, "error", err)
		return false, fmt.Errorf("eviction of %s/%s was not confirmed; no forced deletion attempted%s%s", pod.namespace, pod.name, forbiddenHint(err), serverErrorHint(err))
	}
	c.log.InfoContext(ctx, "Mount maintenance evicted workload", "operation_id", j.Status.OperationID, "node", node.Name, "pod", pod.key, "pod_uid", string(uid), "already_gone", err != nil)
	if !slices.Contains(state.Evicted, uid) {
		state.Evicted = append(state.Evicted, uid)
	}
	node.Message = "Waiting for CSI to release the workload volume"
	return true, nil
}

// forbiddenHint names the usual cause of a 403: the chart's mount maintenance
// RBAC was withdrawn (mountMaintenance.enabled=false) while an operation ran.
func forbiddenHint(err error) string {
	if apierrors.IsForbidden(err) {
		return " (forbidden: restore the agent's mount maintenance RBAC, or reconcile the node and workload manually)"
	}
	return ""
}

// pruneEvicted drops evicted UIDs whose pod is gone from the complete live
// list. evictedWorkloadsTerminated already counts them as terminated and a UID
// never comes back, so only the journal's growth changes.
func pruneEvicted(nodes []nodeState, pods []podRecord) {
	live := make(map[types.UID]bool, len(pods))
	for n := range pods {
		live[pods[n].uid] = true
	}
	for n := range nodes {
		nodes[n].Evicted = slices.DeleteFunc(nodes[n].Evicted, func(uid types.UID) bool { return !live[uid] })
	}
}

// serverErrorHint carries the API server's own message for a 5xx answer, for
// example a pod that more than one disruption budget selects. Status messages
// hold no secrets; it is bounded like a probe error.
func serverErrorHint(err error) string {
	var status apierrors.APIStatus
	if !errors.As(err, &status) || status.Status().Code < 500 || status.Status().Message == "" {
		return ""
	}
	return " (the API server answered: " + truncate(status.Status().Message, 256) + ")"
}

// evictedWorkloadsTerminated reports whether every evicted pod is gone or
// terminal, matching the pods against the set of evicted UIDs in one pass.
func evictedWorkloadsTerminated(nodes []nodeState, pods []podRecord) bool {
	evicted := map[types.UID]bool{}
	for _, state := range nodes {
		for _, uid := range state.Evicted {
			evicted[uid] = true
		}
	}
	if len(evicted) == 0 {
		return true
	}
	for n := range pods {
		if p := &pods[n]; evicted[p.uid] && !terminalPod(p) {
			return false
		}
	}
	return true
}

func (c *Controller) patchCordon(ctx context.Context, j *journal, n cephx.MountNode, live *corev1.Node, restore bool) error {
	if err := roomForEffect(ctx, j); err != nil {
		return err
	}
	annotations := live.Annotations
	if annotations == nil {
		annotations = map[string]string{}
	}
	annotations[ownerAnnotation] = j.Status.OperationID
	unschedulable := true
	if restore {
		delete(annotations, ownerAnnotation)
		unschedulable = n.WasUnschedulable
	}
	patch, _ := json.Marshal([]map[string]any{{"op": "test", "path": "/metadata/uid", "value": n.UID}, {"op": "test", "path": "/metadata/resourceVersion", "value": live.ResourceVersion}, {"op": "add", "path": "/metadata/annotations", "value": annotations}, {"op": "add", "path": "/spec/unschedulable", "value": unschedulable}})
	_, err := c.kube.CoreV1().Nodes().Patch(ctx, n.Name, types.JSONPatchType, patch, metav1.PatchOptions{FieldManager: fieldManager})
	if apierrors.IsInvalid(err) || apierrors.IsConflict(err) {
		// The patch is all-or-nothing: its test refuses it when another writer
		// changed the node after it was read.
		switch changed := c.nodeChangedSince(ctx, n.Name, live.ResourceVersion); {
		case errors.Is(changed, errNodeChanged):
			c.log.InfoContext(ctx, "Mount maintenance node patch refused by a concurrent node update; re-observing", "operation_id", j.Status.OperationID, "node", n.Name, "restore", restore, "error", err)
			return changed
		case unanswered(changed):
			return changed
		}
	}
	if err != nil {
		c.log.WarnContext(ctx, "Mount maintenance node scheduling change not confirmed", "operation_id", j.Status.OperationID, "node", n.Name, "restore", restore, "error", err)
		return fmt.Errorf("node %s scheduling change not confirmed; refresh the status before going on%s", n.Name, forbiddenHint(err))
	}
	// Re-read actual effect: an accepted patch alone does not finish this phase.
	// A read that does not answer is repeated: cordon recognises its own effect.
	observed, err := c.kube.CoreV1().Nodes().Get(ctx, n.Name, metav1.GetOptions{})
	if err != nil {
		return unread(err, fmt.Sprintf("node %s scheduling effect could not be verified", n.Name))
	}
	if observed.UID != live.UID || observed.Spec.Unschedulable != unschedulable || observed.Annotations[ownerAnnotation] != annotations[ownerAnnotation] {
		return fmt.Errorf("node %s scheduling effect could not be verified", n.Name)
	}
	return nil
}

// errNodeChanged is a node patch refused because the node changed after it
// was read: nothing was written.
var errNodeChanged = errors.New("node changed since it was read")

// nodeChangedSince says why a patch of the node read at version was refused:
// errNodeChanged when the node now has another resourceVersion, nil when it has
// the same, and the failure of the read, which proves neither.
func (c *Controller) nodeChangedSince(ctx context.Context, name, version string) error {
	observed, err := c.kube.CoreV1().Nodes().Get(ctx, name, metav1.GetOptions{})
	switch {
	case err != nil:
		return unread(err, fmt.Sprintf("node %s refused its scheduling change and cannot be read again", name))
	case observed.ResourceVersion != version:
		return errNodeChanged
	}
	return nil
}

// reobserveNode turns a node patch refused by a concurrent node update into a
// wait for the next step, which reads the node again; other errors stay.
func reobserveNode(err error, node *cephx.MountNode) error {
	if !errors.Is(err, errNodeChanged) {
		return err
	}
	node.Message = "Node changed while its scheduling was patched; reading it again"
	return nil
}
