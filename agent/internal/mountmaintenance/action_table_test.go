package mountmaintenance

// Tests for docs/specs/mount-maintenance.md criterion 39: the action dispatch
// table.

import (
	"context"
	"testing"

	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/cephx"
	"github.com/stretchr/testify/require"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic/fake"
	kubefake "k8s.io/client-go/kubernetes/fake"
	ktesting "k8s.io/client-go/testing"
)

// actionPath is what one action did on one journal state: its error, or the
// phase it answered; whether it read the live inventory (it lists the
// PersistentVolumes, which nothing else lists) and whether it wrote the
// journal.
type actionPath struct {
	err        string
	phase      string
	inventory  bool
	write      bool
	notStarted bool
}

// journalState prepares a controller whose journal is in one state of the
// dispatch table and returns its current status (nil without a journal).
type journalState func(*testing.T, *Controller, *kubefake.Clientset, *v1.CephxMountMaintenanceRequest) *cephx.MountMaintenance

var dispatchStates = []struct {
	name  string
	setup journalState
}{
	{"no journal", func(*testing.T, *Controller, *kubefake.Clientset, *v1.CephxMountMaintenanceRequest) *cephx.MountMaintenance {
		return nil
	}},
	{"running", func(t *testing.T, c *Controller, _ *kubefake.Clientset, req *v1.CephxMountMaintenanceRequest) *cephx.MountMaintenance {
		return start(t, c, req)
	}},
	{"complete", func(t *testing.T, c *Controller, _ *kubefake.Clientset, req *v1.CephxMountMaintenanceRequest) *cephx.MountMaintenance {
		start(t, c, req)
		completeJournal(t, c, req)
		s, err := c.Execute(context.Background(), freshRequest(req, "status"))
		require.NoError(t, err)
		require.True(t, s.Verified, "%v", s.Blockers)
		return s
	}},
	{"cancelling", blockedCancellation},
	{"cancelled", func(t *testing.T, c *Controller, _ *kubefake.Clientset, req *v1.CephxMountMaintenanceRequest) *cephx.MountMaintenance {
		s := start(t, c, req)
		s, err := c.Execute(context.Background(), maintenanceRequest("cancel", s.OperationID, s.ResourceVersion))
		require.NoError(t, err)
		for n := 0; n < 4 && s.Phase != "cancelled"; n++ {
			s, err = c.Execute(context.Background(), maintenanceRequest("step", s.OperationID, s.ResourceVersion))
			require.NoError(t, err)
		}
		require.Equal(t, "cancelled", s.Phase)
		return s
	}},
}

// blockedCancellation is a cancellation whose last step was refused the read
// of the node: its blocker is persisted (criterion 22) and the node is still cordoned
// with our marker.
func blockedCancellation(t *testing.T, c *Controller, k *kubefake.Clientset, req *v1.CephxMountMaintenanceRequest) *cephx.MountMaintenance {
	t.Helper()
	s := advanceToNodePhase(t, c, req, start(t, c, req), "draining")
	s, err := c.Execute(context.Background(), maintenanceRequest("cancel", s.OperationID, s.ResourceVersion))
	require.NoError(t, err)
	failing := true
	k.PrependReactor("get", "nodes", func(ktesting.Action) (bool, runtime.Object, error) {
		if failing {
			return true, nil, apierrors.NewForbidden(schema.GroupResource{Resource: "nodes"}, "node", nil)
		}
		return false, nil, nil
	})
	s, err = c.Execute(context.Background(), maintenanceRequest("step", s.OperationID, s.ResourceVersion))
	require.NoError(t, err)
	failing = false
	require.Equal(t, "cancelling", s.Phase)
	require.NotEmpty(t, s.Blockers)
	return s
}

const startFirst = "refresh the maintenance plan and approve its workload interruptions before starting"

// Criterion 39: each action on each journal state takes the path of the
// dispatch table. A cancelling journal answers every action without reading
// the inventory (a cancellation works while Ceph is unreachable, criterion
// 21), and resume there retries the cancellation: it clears the cancellation's
// blocker, which the next step observes again, and the step worker the API
// relaunches continues the cancellation.
func TestActionTable(t *testing.T) {
	want := map[string]map[string]actionPath{
		"no journal": {
			"status": {phase: "ready", inventory: true},
			"start":  {phase: "preflight", inventory: true, write: true},
			"step":   {err: startFirst, inventory: true},
			"resume": {err: startFirst, inventory: true},
			"cancel": {err: "maintenance operation not found"},
		},
		"running": {
			"status": {phase: "preflight", inventory: true},
			"start":  {err: "maintenance operation changed", inventory: true, notStarted: true},
			"step":   {phase: "preflight", inventory: true, write: true},
			"resume": {phase: "preflight", inventory: true, write: true},
			"cancel": {phase: "cancelling", write: true},
		},
		"complete": {
			"status": {phase: "complete", inventory: true},
			"start":  {err: "maintenance operation changed", inventory: true, notStarted: true},
			"step":   {phase: "complete", inventory: true},
			"resume": {phase: "complete", inventory: true, write: true},
			"cancel": {phase: "cancelling", write: true},
		},
		"cancelling": {
			"status": {phase: "cancelling"},
			"start":  {err: "maintenance operation changed", notStarted: true},
			"step":   {phase: "cancelling", write: true},
			"resume": {phase: "cancelling", write: true},
			"cancel": {phase: "cancelling", write: true},
		},
		"cancelled": {
			"status": {phase: "ready", inventory: true},
			"start":  {phase: "preflight", inventory: true, write: true},
			"step":   {err: startFirst, inventory: true},
			"resume": {err: startFirst, inventory: true},
			"cancel": {phase: "cancelled"},
		},
	}
	for _, state := range dispatchStates {
		for _, action := range []string{"status", "start", "step", "resume", "cancel"} {
			t.Run(state.name+"/"+action, func(t *testing.T) {
				c, k, req := fixture(t)
				versionJournal(k)
				ctx := context.Background()
				current := state.setup(t, c, k, req)
				plan, err := c.Execute(ctx, freshRequest(req, "status"))
				require.NoError(t, err)

				r := freshRequest(req, action)
				r.MaintenanceApproved = true
				if current != nil {
					r.OperationId, r.ExpectedResourceVersion = current.OperationID, current.ResourceVersion
				}
				if action == "start" {
					r.OperationId, r.ReviewToken = nextOperation, plan.ReviewToken
				}
				mark := len(k.Actions())
				answer, err := c.Execute(ctx, r)
				got := actionPath{notStarted: cephx.MaintenanceNotStarted(err)}
				if err != nil {
					got.err = err.Error()
				} else {
					got.phase = answer.Phase
				}
				for _, a := range k.Actions()[mark:] {
					got.inventory = got.inventory || (a.GetVerb() == "list" && a.GetResource().Resource == "persistentvolumes")
					got.write = got.write || (a.GetResource().Resource == "configmaps" && (a.GetVerb() == "create" || a.GetVerb() == "update"))
				}
				require.Equal(t, want[state.name][action], got)

				if current != nil && current.Phase == "cancelling" {
					stored := storedJournal(t, k)
					require.True(t, stored.Cancelling, "a cancelling journal stays cancelling")
					switch action {
					case "status":
						require.Equal(t, current.Blockers, answer.Blockers, "status keeps the persisted cancellation blocker")
					case "resume", "cancel":
						require.Empty(t, stored.Status.Blockers, "%s retries the cancellation", action)
						require.Zero(t, stored.ProbeWaits)
					}
				}
			})
		}
	}
}

// Criterion 39 with criteria 19 and 22: resume on a cancelling journal keeps
// resume's guards (a stale version, a missing approval or another operation
// is refused and writes nothing), needs neither Ceph nor the inventory, and
// the steps after it finish the cancellation: the node is restored.
func TestResumeRetriesTheCancellation(t *testing.T) {
	c, k, req := fixture(t)
	versionJournal(k)
	ctx := context.Background()
	cancelling := blockedCancellation(t, c, k, req)
	c.inspector = &testInspector{fail: true}
	resume := func(operation, version string, approved bool) (*cephx.MountMaintenance, error) {
		r := maintenanceRequest("resume", operation, version)
		r.MaintenanceApproved = approved
		return c.Execute(ctx, r)
	}
	data, version := journalData(t, k)
	for _, refused := range []struct {
		name, operation, version, err string
		approved                      bool
	}{
		{"stale version", cancelling.OperationID, "stale", "refresh and approve maintenance before resuming", true},
		{"no approval", cancelling.OperationID, version, "refresh and approve maintenance before resuming", false},
		{"another operation", nextOperation, version, "maintenance operation changed", true},
	} {
		mark := len(k.Actions())
		_, err := resume(refused.operation, refused.version, refused.approved)
		require.ErrorContains(t, err, refused.err, refused.name)
		require.Empty(t, mutations(k, mark), "%s wrote something", refused.name)
		after, afterVersion := journalData(t, k)
		require.Equal(t, data, after, refused.name)
		require.Equal(t, version, afterVersion, refused.name)
	}

	s, err := resume(cancelling.OperationID, version, true)
	require.NoError(t, err, "a cancellation is resumed while Ceph is unreachable")
	require.Equal(t, "cancelling", s.Phase)
	require.Empty(t, s.Blockers)
	for n := 0; n < 4 && s.Phase != "cancelled"; n++ {
		s, err = c.Execute(ctx, maintenanceRequest("step", s.OperationID, s.ResourceVersion))
		require.NoError(t, err)
		require.Empty(t, s.Blockers)
	}
	require.Equal(t, "cancelled", s.Phase)
	node, err := k.CoreV1().Nodes().Get(ctx, "node", metav1.GetOptions{})
	require.NoError(t, err)
	require.False(t, node.Spec.Unschedulable, "the cancellation restored the node")
	require.Empty(t, node.Annotations[ownerAnnotation])
}

// countingInspector counts the Ceph reads of the inventory.
type countingInspector struct {
	CephxInspector
	calls int
}

func (n *countingInspector) InspectCephx(ctx context.Context, namespace string) (string, error) {
	n.calls++
	return n.CephxInspector.InspectCephx(ctx, namespace)
}

// Criterion 39: an action outside the table is refused before the journal,
// the cluster or Ceph is read, whatever the journal holds, and never as a
// start that did not happen.
func TestUnknownActionRefusedBeforeInventory(t *testing.T) {
	for _, state := range dispatchStates[:2] {
		for _, action := range []string{"plan", "approve", "", "Status", "resume "} {
			t.Run(state.name+"/"+action, func(t *testing.T) {
				c, k, req := fixture(t)
				current := state.setup(t, c, k, req)
				native := &countingInspector{CephxInspector: c.inspector}
				c.inspector = native
				d := c.dynamic.(*fake.FakeDynamicClient)
				k.ClearActions()
				d.ClearActions()

				r := freshRequest(req, action)
				r.MaintenanceApproved = true
				if current != nil {
					r.OperationId, r.ExpectedResourceVersion = current.OperationID, current.ResourceVersion
				}
				_, err := c.Execute(context.Background(), r)
				require.ErrorContains(t, err, "unsupported maintenance action")
				require.False(t, cephx.MaintenanceNotStarted(err))
				require.Empty(t, k.Actions(), "the journal or the cluster was read")
				require.Empty(t, d.Actions(), "the CephCluster was read")
				require.Zero(t, native.calls, "Ceph was read")
			})
		}
	}
}
