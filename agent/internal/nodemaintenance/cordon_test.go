package nodemaintenance

import (
	"encoding/json"
	"testing"

	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/nodemaint"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	ktesting "k8s.io/client-go/testing"
)

func (h *harness) nodePatches() []ktesting.PatchActionImpl {
	var out []ktesting.PatchActionImpl
	for _, a := range h.k.Actions() {
		if p, ok := a.(ktesting.PatchActionImpl); ok && p.GetResource().Resource == "nodes" {
			out = append(out, p)
		}
	}
	return out
}

func decodeOps(t *testing.T, patch []byte) []map[string]any {
	var ops []map[string]any
	require.NoError(t, json.Unmarshal(patch, &ops))
	return ops
}

// Criterion 13: the cordon and the restore are one JSON patch that tests the
// UID and the resource version, names the field manager and touches only
// spec.unschedulable and the two marker annotations, then is observed.
func TestCordonAndRestoreAreGuardedPatchesOfTheMarkerAndSchedulingOnly(t *testing.T) {
	h := newHarness(t)
	h.updateNode(nodeName, func(n *corev1.Node) { n.Annotations = map[string]string{"keep": "me"} })
	st := h.startOp()
	h.k.ClearActions()
	st = h.step(st) // cordoning
	patches := h.nodePatches()
	require.Len(t, patches, 1)
	require.Equal(t, "cefiro-storage-agent", patches[0].PatchOptions.FieldManager)
	ops := decodeOps(t, patches[0].Patch)
	require.Equal(t, map[string]any{"op": "test", "path": "/metadata/uid", "value": "node-uid"}, ops[0])
	require.Equal(t, map[string]any{"op": "test", "path": "/metadata/resourceVersion", "value": "1"}, ops[1])
	var paths []string
	for _, op := range ops[2:] {
		paths = append(paths, op["path"].(string))
	}
	require.ElementsMatch(t, []string{"/metadata/annotations/cefiro.io~1node-maintenance", "/metadata/annotations/cefiro.io~1node-maintenance-since", "/spec/unschedulable"}, paths)
	require.Equal(t, nodemaint.PhaseDraining, st.Phase)
	n := h.node(nodeName)
	require.Equal(t, "me", n.Annotations["keep"])
	require.True(t, n.Spec.Unschedulable)

	st = h.until(st, nodemaint.PhaseReady, 30)
	fin, err := h.finish(st)
	require.NoError(t, err)
	h.k.ClearActions()
	h.step(fin)
	patches = h.nodePatches()
	require.Len(t, patches, 1)
	ops = decodeOps(t, patches[0].Patch)
	require.Equal(t, "test", ops[0]["op"])
	require.Equal(t, "test", ops[1]["op"])
	paths = nil
	for _, op := range ops[2:] {
		paths = append(paths, op["op"].(string)+" "+op["path"].(string))
	}
	require.ElementsMatch(t, []string{"remove /metadata/annotations/cefiro.io~1node-maintenance", "remove /metadata/annotations/cefiro.io~1node-maintenance-since", "add /spec/unschedulable"}, paths)
	n = h.node(nodeName)
	require.Equal(t, map[string]string{"keep": "me"}, n.Annotations)
	require.False(t, n.Spec.Unschedulable)
}

func TestRestoreWritesBackTheSchedulingFoundBeforeTheCordon(t *testing.T) {
	h := newHarness(t)
	h.updateNode(nodeName, func(n *corev1.Node) { n.Spec.Unschedulable = true })
	st := h.toReady()
	require.True(t, st.Node.WasUnschedulable)
	fin, err := h.finish(st)
	require.NoError(t, err)
	h.step(fin)
	require.True(t, h.node(nodeName).Spec.Unschedulable, "the cordon Cefiro found is kept")
	require.Empty(t, h.node(nodeName).Annotations[nodemaint.MarkerAnnotation])
}

func TestCordonRefusedByAChangedNodeIsReobservedByTheNextStep(t *testing.T) {
	for name, refusal := range map[string]error{
		"422": apierrors.NewInvalid(schema.GroupKind{Kind: "Node"}, nodeName, nil),
		"409": apierrors.NewConflict(nodesGVR.GroupResource(), nodeName, nil),
	} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t)
			st := h.startOp()
			refused := false
			h.k.PrependReactor("patch", "nodes", func(ktesting.Action) (bool, runtime.Object, error) {
				if refused {
					return false, nil, nil
				}
				refused = true
				// Another writer changed the node after it was read.
				h.updateNode(nodeName, func(n *corev1.Node) { n.ResourceVersion = "2"; n.Labels = map[string]string{"x": "y"} })
				return true, nil, refusal
			})
			st = h.step(st)
			require.Empty(t, st.Blockers)
			require.Equal(t, nodemaint.PhaseCordoning, st.Phase)
			require.False(t, h.node(nodeName).Spec.Unschedulable)
			st = h.step(st)
			require.Equal(t, nodemaint.PhaseDraining, st.Phase)
			require.True(t, h.node(nodeName).Spec.Unschedulable)
		})
	}
}

func TestAChangedBootIDNeverStopsAMaintenance(t *testing.T) {
	h := newHarness(t)
	st := h.startOp()
	h.updateNode(nodeName, func(n *corev1.Node) { n.Status.NodeInfo.BootID = "boot-2" })
	st = h.until(st, nodemaint.PhaseReady, 40)
	require.Equal(t, nodemaint.PhaseReady, st.Phase, "%v", st.Blockers)
	require.Equal(t, "boot-2", st.Node.BootID, "the boot ID is the one at the cordon")
	require.False(t, st.Node.Rebooted)

	// A reboot in the window is reported, and finishing still restores.
	h.updateNode(nodeName, func(n *corev1.Node) { n.Status.NodeInfo.BootID = "boot-3" })
	st = h.plan()
	require.True(t, st.Node.Rebooted)
	require.Equal(t, "boot-3", st.Node.BootID)
	fin, err := h.finish(st)
	require.NoError(t, err)
	fin = h.step(fin)
	require.Equal(t, nodemaint.PhaseRecovering, fin.Phase)
	require.False(t, h.node(nodeName).Spec.Unschedulable)
}

// The cordon needs the node to be what was planned: Ready, its scheduling
// unchanged, no marker of another operation.
func TestCordonRefusesANodeThatChangedSinceThePlan(t *testing.T) {
	cases := map[string]func(*corev1.Node){
		"not ready":               func(n *corev1.Node) { n.Status.Conditions[0].Status = corev1.ConditionFalse },
		"cordoned by someone":     func(n *corev1.Node) { n.Spec.Unschedulable = true },
		"another marker":          func(n *corev1.Node) { n.Annotations = map[string]string{nodemaint.MarkerAnnotation: "other"} },
		"a mount maintenance":     func(n *corev1.Node) { n.Annotations = map[string]string{mountMarker: "mount"} },
		"replaced by another UID": func(n *corev1.Node) { n.UID = "replaced" },
	}
	for name, change := range cases {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t)
			st := h.startOp()
			h.updateNode(nodeName, change)
			h.k.ClearActions()
			st = h.step(st)
			require.NotEmpty(t, st.Blockers)
			require.Empty(t, h.nodePatches())
			require.Equal(t, nodemaint.PhaseCordoning, st.Phase)
		})
	}
}
