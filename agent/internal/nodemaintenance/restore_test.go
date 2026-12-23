package nodemaintenance

import (
	"testing"

	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/nodemaint"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	ktesting "k8s.io/client-go/testing"
)

// Criterion 21.
func TestCancelRestoresOnlyANodeCarryingItsMarker(t *testing.T) {
	t.Run("from draining it restores the cordon", func(t *testing.T) {
		h := newHarness(t)
		st := stepToDraining(h)
		require.True(t, h.node(nodeName).Spec.Unschedulable)
		st, err := h.cancel(st.ResourceVersion)
		require.NoError(t, err)
		require.Equal(t, nodemaint.PhaseCancelling, st.Phase)
		st = h.step(st)
		require.Equal(t, nodemaint.PhaseCancelled, st.Phase)
		require.False(t, h.node(nodeName).Spec.Unschedulable)
		require.Empty(t, h.node(nodeName).Annotations[nodemaint.MarkerAnnotation])
		require.Empty(t, h.node(nodeName).Annotations[nodemaint.SinceAnnotation])
	})
	t.Run("a cordon Cefiro did not set is kept", func(t *testing.T) {
		h := newHarness(t)
		h.updateNode(nodeName, func(n *corev1.Node) { n.Spec.Unschedulable = true })
		stepToDraining(h)
		st, err := h.cancel("")
		require.NoError(t, err)
		st = h.step(st)
		require.Equal(t, nodemaint.PhaseCancelled, st.Phase)
		require.True(t, h.node(nodeName).Spec.Unschedulable)
		require.Empty(t, h.node(nodeName).Annotations[nodemaint.MarkerAnnotation])
	})
	t.Run("a node that lost our marker is not patched", func(t *testing.T) {
		h := newHarness(t)
		stepToDraining(h)
		h.updateNode(nodeName, func(n *corev1.Node) {
			n.Annotations = map[string]string{nodemaint.MarkerAnnotation: "someone-else"}
		})
		st, err := h.cancel("")
		require.NoError(t, err)
		h.k.ClearActions()
		st = h.step(st)
		require.Equal(t, nodemaint.PhaseCancelled, st.Phase)
		require.Empty(t, h.nodePatches())
		require.True(t, h.node(nodeName).Spec.Unschedulable, "someone else's cordon stays")
	})
	t.Run("before the cordon there is nothing to restore", func(t *testing.T) {
		h := newHarness(t)
		st := h.startOp()
		st, err := h.cancel(st.ResourceVersion)
		require.NoError(t, err)
		h.k.ClearActions()
		st = h.step(st)
		require.Equal(t, nodemaint.PhaseCancelled, st.Phase)
		require.Empty(t, h.nodePatches())
	})
	t.Run("a deleted node is skipped", func(t *testing.T) {
		h := newHarness(t)
		stepToDraining(h)
		require.NoError(t, h.k.Tracker().Delete(nodesGVR, "", nodeName))
		st, err := h.cancel("")
		require.NoError(t, err)
		h.k.ClearActions()
		st = h.step(st)
		require.Equal(t, nodemaint.PhaseCancelled, st.Phase)
		require.Empty(t, h.nodePatches())
	})
	t.Run("a node replaced by another UID is never patched", func(t *testing.T) {
		h := newHarness(t)
		stepToDraining(h)
		h.updateNode(nodeName, func(n *corev1.Node) {
			n.UID = "replacement"
			n.Annotations = map[string]string{nodemaint.MarkerAnnotation: opID}
		})
		st, err := h.cancel("")
		require.NoError(t, err)
		h.k.ClearActions()
		st = h.step(st)
		require.Equal(t, nodemaint.PhaseCancelled, st.Phase)
		require.Empty(t, h.nodePatches())
		require.Equal(t, opID, h.node(nodeName).Annotations[nodemaint.MarkerAnnotation], "the replacement is left alone")
	})
	t.Run("a node that may not be read keeps the operation cancelling with a blocker", func(t *testing.T) {
		h := newHarness(t)
		stepToDraining(h)
		st, err := h.cancel("")
		require.NoError(t, err)
		h.k.PrependReactor("get", "nodes", func(ktesting.Action) (bool, runtime.Object, error) {
			return true, nil, apierrors.NewForbidden(schema.GroupResource{Resource: "nodes"}, nodeName, nil)
		})
		st = h.step(st)
		require.Equal(t, nodemaint.PhaseCancelling, st.Phase)
		require.Len(t, st.Blockers, 1)
	})
	t.Run("finish restoring skips a deleted node too", func(t *testing.T) {
		h := newHarness(t)
		st := h.toReady()
		fin, err := h.finish(st)
		require.NoError(t, err)
		require.NoError(t, h.k.Tracker().Delete(nodesGVR, "", nodeName))
		fin = h.step(fin)
		require.Equal(t, nodemaint.PhaseRecovering, fin.Phase)
	})
}

// Criterion 26.
func TestRecoveringCompletesOnlyWhenTheNodeCephAndTheHoldAreBack(t *testing.T) {
	h := newHarness(t)
	st := h.toReady()
	fin, err := h.finish(st)
	require.NoError(t, err)
	st = h.step(fin)
	require.Equal(t, nodemaint.PhaseRecovering, st.Phase)

	check := func(missing string, mutate func(f *nodemaintFacts)) *nodemaint.Status {
		h.t.Helper()
		before := h.insp.facts
		mutate(&h.insp.facts)
		defer func() { h.insp.facts = before }()
		next := h.step(st)
		st = next
		require.Equal(t, nodemaint.PhaseRecovering, next.Phase, missing)
		require.Contains(t, joined(next.Missing), missing)
		require.Empty(t, next.Blockers)
		return next
	}
	// The node's OSD is down (it was stopped by the drain).
	check("osd.0 is not up", func(f *nodemaintFacts) {})
	h.insp.setOSD(0, true, false)
	check("osd.0 is not in", func(f *nodemaintFacts) {})
	h.insp.setOSD(0, true, true)
	check("monitor a is not in quorum", func(f *nodemaintFacts) { f.Quorum = []string{"b", "c"} })
	check("Rook still holds noout on node-a", func(f *nodemaintFacts) { f.HoldBuckets = []string{nodeName} })
	check("Rook still holds noout on rack-2", func(f *nodemaintFacts) { f.HoldBuckets = []string{"rack-2"} })
	check("0 placement group(s) are inactive and 1 do not", func(f *nodemaintFacts) { f.Unhealthy = 1 })
	check("2 placement group(s) are inactive", func(f *nodemaintFacts) { f.Inactive = 2 })
	h.updateNode(nodeName, func(n *corev1.Node) { n.Status.Conditions[0].Status = corev1.ConditionFalse })
	next := h.step(st)
	st = next
	require.Contains(t, joined(next.Missing), "node-a is not Ready")
	h.updateNode(nodeName, func(n *corev1.Node) { n.Status.Conditions[0].Status = corev1.ConditionTrue })

	// A monitor Rook replaced is no longer in the monmap: not missing.
	h.insp.facts.MonMap, h.insp.facts.Quorum = []string{"b", "c", "d"}, []string{"b", "c", "d"}
	st = h.step(st)
	require.Equal(t, nodemaint.PhaseComplete, st.Phase, "missing %v", st.Missing)
	require.Empty(t, st.Missing)
}

// The waits are counted.
func TestRecoveringCountsItsWaitsAndStatusNamesWhatIsMissing(t *testing.T) {
	h := newHarness(t)
	st := h.toReady()
	fin, _ := h.finish(st)
	st = h.step(fin)
	for i := 1; i <= 3; i++ {
		st = h.step(st)
		require.Equal(t, i, h.journalOf().Waits)
		require.NotEmpty(t, st.Missing)
	}
	require.Equal(t, st.Missing, h.plan().Missing, "status reads what the journal holds")
}

// Criteria 13, 19 and 26, for the gap the lab trial of 2026-12-10 left: a node
// rebooted in the window. While it is down a status read shows it not Ready,
// keeps Rook's hold and writes nothing; a finish sent before it is back is
// accepted, its restore converges although the node's object keeps changing,
// and recovering waits for the node and its OSD before it completes.
func TestANodeRebootedInTheWindowIsReportedAndFinishWaitsForItsReturn(t *testing.T) {
	down := func(n *corev1.Node) {
		n.Status.Conditions[0].Status = corev1.ConditionUnknown
		n.Spec.Taints = []corev1.Taint{{Key: corev1.TaintNodeUnreachable, Effect: corev1.TaintEffectNoExecute}}
	}
	back := func(n *corev1.Node) {
		n.Status.Conditions[0].Status = corev1.ConditionTrue
		n.Status.NodeInfo.BootID = "boot-2"
		n.Spec.Taints = nil
	}
	t.Run("the same node object", func(t *testing.T) {
		h := newHarness(t)
		h.toReady()
		h.updateNode(nodeName, down)
		h.k.ClearActions()
		st := h.plan()
		require.Equal(t, nodemaint.PhaseReady, st.Phase)
		require.False(t, st.Node.Ready)
		require.False(t, st.Node.Rebooted, "the boot ID is unchanged until the kubelet is back")
		require.True(t, st.Hold.Present, "Rook's hold stays while the node is down")
		require.Empty(t, h.mutations(), "the window writes nothing")

		// A finish while the node is still down is accepted. The node changes
		// under the first restore patch (its status keeps moving): the refusal
		// is re-observed by the next step.
		fin, err := h.finish(st)
		require.NoError(t, err)
		faults := []byte{12}
		h.patchFault = func() byte {
			if len(faults) == 0 {
				return 0
			}
			f := faults[0]
			faults = faults[1:]
			return f
		}
		st = h.step(fin)
		require.Equal(t, nodemaint.PhaseRestoring, st.Phase)
		require.Empty(t, st.Blockers)
		require.Contains(t, st.Message, "reading it again")
		st = h.step(st)
		require.Equal(t, nodemaint.PhaseRecovering, st.Phase, "%v", st.Blockers)
		require.False(t, h.node(nodeName).Spec.Unschedulable)
		require.Empty(t, h.node(nodeName).Annotations[nodemaint.MarkerAnnotation])

		st = h.step(st)
		missing := joined(st.Missing)
		require.Contains(t, missing, "node node-a is not Ready")
		require.Contains(t, missing, "osd.0 is not up")
		require.Contains(t, missing, "Rook still holds noout on node-a")
		require.Empty(t, st.Blockers)

		// The node is back with a new boot ID; then its OSD starts and Rook
		// lifts the hold.
		h.updateNode(nodeName, back)
		st = h.step(st)
		require.Equal(t, nodemaint.PhaseRecovering, st.Phase)
		require.NotContains(t, joined(st.Missing), "not Ready")
		require.True(t, st.Node.Rebooted, "recovering keeps the reboot for the panel")
		require.Equal(t, "boot-2", st.Node.BootID)
		h.insp.setOSD(0, true, true)
		st = h.step(st)
		require.Equal(t, nodemaint.PhaseComplete, st.Phase, "missing %v", st.Missing)
		require.True(t, st.Node.Rebooted, "the finished operation still says the node rebooted")
		require.Zero(t, h.deletes)
	})
	t.Run("a status read once it is back reports the reboot", func(t *testing.T) {
		h := newHarness(t)
		h.toReady()
		h.updateNode(nodeName, down)
		h.updateNode(nodeName, back)
		st := h.plan()
		require.True(t, st.Node.Ready)
		require.True(t, st.Node.Rebooted)
		require.Equal(t, "boot-2", st.Node.BootID)
	})
	t.Run("the finish answer already reports a reboot of the window", func(t *testing.T) {
		h := newHarness(t)
		st := h.toReady()
		h.updateNode(nodeName, down)
		h.updateNode(nodeName, back)
		fin, err := h.finish(st)
		require.NoError(t, err)
		require.Equal(t, nodemaint.PhaseRestoring, fin.Phase)
		require.True(t, fin.Node.Rebooted)
	})
	t.Run("a node that registered again under a new UID is never patched", func(t *testing.T) {
		h := newHarness(t)
		st := h.toReady()
		require.NoError(t, h.k.Tracker().Delete(nodesGVR, "", nodeName))
		h.addNode(nodeName, "node-uid-2", "boot-2")
		fin, err := h.finish(st)
		require.NoError(t, err)
		h.k.ClearActions()
		st = h.step(fin)
		require.Equal(t, nodemaint.PhaseRecovering, st.Phase)
		require.Empty(t, h.nodePatches(), "the new node object carries no marker of ours")
		h.insp.setOSD(0, true, true)
		st = h.step(st)
		require.Equal(t, nodemaint.PhaseComplete, st.Phase, "missing %v", st.Missing)
	})
}
