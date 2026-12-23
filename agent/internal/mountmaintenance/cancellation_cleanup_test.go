package mountmaintenance

import (
	"context"
	"errors"
	"testing"

	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/cephx"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	ktesting "k8s.io/client-go/testing"
)

// A planned node that was deleted (or replaced by another object with the same
// name) has nothing of ours to restore. Cancellation must skip it, restore the
// later nodes that still carry the marker, and leave the replacement untouched.
func TestCancellationSkipsDeletedOrReplacedNodes(t *testing.T) {
	c, k, req := fixture(t)
	ctx := context.Background()
	s := start(t, c, req)
	cm, j, err := c.loadJournal(ctx, req)
	require.NoError(t, err)

	// "a-gone" was planned and is now deleted; "b-replaced" was planned with
	// another UID and its name now belongs to a different node object that
	// happens to carry a marker with this operation's ID.
	replacement := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "b-replaced", UID: "replacement-uid", Annotations: map[string]string{ownerAnnotation: s.OperationID}}, Spec: corev1.NodeSpec{Unschedulable: true}}
	_, err = k.CoreV1().Nodes().Create(ctx, replacement, metav1.CreateOptions{})
	require.NoError(t, err)
	planned := j.Status.Nodes[0]
	j.Status.Nodes = []cephx.MountNode{
		{Name: "a-gone", UID: "gone-uid", BootID: "boot", Phase: "verified", Workloads: []string{}},
		{Name: "b-replaced", UID: "original-uid", BootID: "boot", Phase: "verified", Workloads: []string{}},
		planned,
	}
	j.Nodes = []nodeState{{}, {}, {}}
	j.Status.Phase = "renewing"
	require.NoError(t, c.cordon(ctx, j, planned, false))
	j.Cancelling = true
	j.Status.Phase = "cancelling"
	s, err = c.save(ctx, cm, j)
	require.NoError(t, err)

	req.Action = "step"
	for n := 0; n < 6 && s.Phase != "cancelled"; n++ {
		s = advance(t, c, req, s)
		require.Empty(t, s.Blockers)
	}
	require.Equal(t, "cancelled", s.Phase)
	node, err := k.CoreV1().Nodes().Get(ctx, "node", metav1.GetOptions{})
	require.NoError(t, err)
	require.False(t, node.Spec.Unschedulable)
	require.Empty(t, node.Annotations[ownerAnnotation])
	other, err := k.CoreV1().Nodes().Get(ctx, "b-replaced", metav1.GetOptions{})
	require.NoError(t, err)
	require.True(t, other.Spec.Unschedulable, "a node with another identity is never patched")
	require.Equal(t, s.OperationID, other.Annotations[ownerAnnotation])
	for _, action := range k.Actions() {
		if action.GetVerb() == "patch" {
			require.Equal(t, "node", action.(ktesting.PatchAction).GetName())
		}
	}
}

// A transient read failure is not "nothing to restore": cancellation waits.
func TestCancellationStillStopsOnUnverifiableNodes(t *testing.T) {
	c, k, req := fixture(t)
	ctx := context.Background()
	start(t, c, req)
	_, j, err := c.loadJournal(ctx, req)
	require.NoError(t, err)
	require.NoError(t, c.cordon(ctx, j, j.Status.Nodes[0], false))
	k.PrependReactor("get", "nodes", func(ktesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("unavailable")
	})
	require.ErrorContains(t, c.cancelStep(ctx, j), "cannot verify node")
	require.NotEqual(t, "cancelled", j.Status.Phase)
}

// Criterion 47 in a cancellation: a read that does not answer is read again,
// forty in a row leave a blocker, and cancelling again grants new ones.
func TestACancellationReadsAgainWhatDidNotAnswer(t *testing.T) {
	c, k, req := fixture(t)
	versionJournal(k)
	ctx := context.Background()
	s := advanceToNodePhase(t, c, req, start(t, c, req), "cordoning")
	cm, j, err := c.loadJournal(ctx, req)
	require.NoError(t, err)
	j.ReadFailures = readFailureLimit - 1 // those of the maintenance are not the cancellation's
	_, err = c.save(ctx, cm, j)
	require.NoError(t, err)
	cancel := func() {
		t.Helper()
		s, err = c.Execute(ctx, maintenanceRequest("cancel", s.OperationID, ""))
		require.NoError(t, err)
		require.Empty(t, s.Blockers)
	}
	cancel()
	nodeRead := failing(k, "get", "nodes")
	*nodeRead = errors.New("connection reset by peer")
	for i := 1; i < readFailureLimit; i++ {
		s = advance(t, c, req, s)
		require.Empty(t, s.Blockers, "read %d", i)
		require.Equal(t, "cancelling", s.Phase)
	}
	s = advance(t, c, req, s)
	require.Len(t, s.Blockers, 1)
	require.Contains(t, s.Blockers[0], "cannot verify node")
	cancel()
	s = advance(t, c, req, s)
	require.Empty(t, s.Blockers)
	*nodeRead = nil
	s = advance(t, c, req, s)
	require.Equal(t, "cancelled", s.Phase)
	require.Zero(t, storedJournal(t, k).ReadFailures)
}

// Spec: docs/specs/mount-maintenance.md (Node scheduling change). The cordon
// and the restoring uncordon both name the agent as their field manager.
func TestNodeCordonPatchesNameTheFieldManager(t *testing.T) {
	c, k, req := fixture(t)
	ctx := context.Background()
	start(t, c, req)
	_, j, err := c.loadJournal(ctx, req)
	require.NoError(t, err)
	require.NoError(t, c.cordon(ctx, j, j.Status.Nodes[0], false))
	require.NoError(t, c.cordon(ctx, j, j.Status.Nodes[0], true))

	patches := 0
	for _, action := range k.Actions() {
		if action.GetVerb() == "patch" && action.GetResource().Resource == "nodes" {
			patches++
			require.Equal(t, "cefiro-storage-agent", action.(ktesting.PatchActionImpl).PatchOptions.FieldManager)
		}
	}
	require.Equal(t, 2, patches, "one cordon and one restore")
}
