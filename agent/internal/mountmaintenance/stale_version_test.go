package mountmaintenance

// Tests for docs/specs/mount-maintenance.md criteria 19 and 26.

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"testing"

	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/cephx"
	"github.com/stretchr/testify/require"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	kubefake "k8s.io/client-go/kubernetes/fake"
	ktesting "k8s.io/client-go/testing"
)

// mutations lists the writes the controller sent since mark: journal writes,
// node patches, evictions, pod creates and deletes.
func mutations(k *kubefake.Clientset, mark int) []string {
	var out []string
	for _, a := range k.Actions()[mark:] {
		switch a.GetVerb() {
		case "get", "list", "watch":
			continue
		}
		out = append(out, a.GetVerb()+" "+a.GetResource().Resource+"/"+a.GetSubresource())
	}
	return out
}

// journalData is the stored journal and its resourceVersion.
func journalData(t *testing.T, k *kubefake.Clientset) (string, string) {
	t.Helper()
	cm, err := k.CoreV1().ConfigMaps("agent").Get(context.Background(), journalName, metav1.GetOptions{})
	require.NoError(t, err)
	return cm.Data[journalDataKey], cm.ResourceVersion
}

// Criterion 19: a step built from a stale resource version answers the status
// and changes nothing. Each case starts where the current step has a visible
// effect: a node about to be cordoned, and a cancellation about to restore a
// cordoned node. The stale step writes no journal, patches no node and evicts
// nothing; the same step at the current version patches the node.
func TestStaleStepChangesNothing(t *testing.T) {
	for _, tc := range []struct {
		name  string
		setup func(*testing.T, *Controller, *kubefake.Clientset) (current *cephx.MountMaintenance, stale string)
	}{
		{"cordon", func(t *testing.T, c *Controller, _ *kubefake.Clientset) (*cephx.MountMaintenance, string) {
			req := maintenanceRequest("status", "", "")
			s := advanceToNodePhase(t, c, req, start(t, c, req), "pending")
			stale := s.ResourceVersion
			return advanceToNodePhase(t, c, req, s, "cordoning"), stale
		}},
		{"cancellation restore", func(t *testing.T, c *Controller, k *kubefake.Clientset) (*cephx.MountMaintenance, string) {
			req := maintenanceRequest("status", "", "")
			s := advanceToNodePhase(t, c, req, start(t, c, req), "draining")
			node, err := k.CoreV1().Nodes().Get(context.Background(), "node", metav1.GetOptions{})
			require.NoError(t, err)
			require.True(t, node.Spec.Unschedulable, "the node is cordoned")
			cancelling, err := c.Execute(context.Background(), maintenanceRequest("cancel", s.OperationID, s.ResourceVersion))
			require.NoError(t, err)
			require.Equal(t, "cancelling", cancelling.Phase)
			return cancelling, s.ResourceVersion
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, k, _ := fixture(t)
			versionJournal(k)
			ctx := context.Background()
			current, stale := tc.setup(t, c, k)
			require.NotEqual(t, stale, current.ResourceVersion)
			data, version := journalData(t, k)
			mark := len(k.Actions())

			state, err := c.Execute(ctx, maintenanceRequest("step", current.OperationID, stale))
			require.NoError(t, err, "a stale step answers the status")
			require.Equal(t, current.Phase, state.Phase)
			require.Equal(t, current.Nodes[0].Phase, state.Nodes[0].Phase)
			require.Equal(t, version, state.ResourceVersion)
			require.Empty(t, mutations(k, mark), "a stale step wrote something")
			after, afterVersion := journalData(t, k)
			require.Equal(t, data, after, "a stale step changed the journal")
			require.Equal(t, version, afterVersion)

			mark = len(k.Actions())
			_, err = c.Execute(ctx, maintenanceRequest("step", current.OperationID, version))
			require.NoError(t, err)
			require.Contains(t, mutations(k, mark), "patch nodes/", "the current step patches the node")
		})
	}
}

// Criterion 19: a resume built from a stale resource version is refused and
// changes nothing; at the current version it clears the recorded failure.
func TestStaleResumeChangesNothing(t *testing.T) {
	c, k, _ := fixture(t)
	versionJournal(k)
	ctx := context.Background()
	req := maintenanceRequest("status", "", "")
	s := advanceToNodePhase(t, c, req, start(t, c, req), "cordoning")
	failNodeReads := true
	k.PrependReactor("get", "nodes", func(ktesting.Action) (bool, runtime.Object, error) {
		if failNodeReads {
			return true, nil, apierrors.NewForbidden(schema.GroupResource{Resource: "nodes"}, "node", nil)
		}
		return false, nil, nil
	})
	paused, err := c.Execute(ctx, maintenanceRequest("step", s.OperationID, s.ResourceVersion))
	require.NoError(t, err)
	require.NotEmpty(t, paused.Blockers, "the refused step pauses the run")
	require.NotEmpty(t, storedJournal(t, k).Failure)
	failNodeReads = false
	data, version := journalData(t, k)
	mark := len(k.Actions())

	resume := func(version string) (*cephx.MountMaintenance, error) {
		r := maintenanceRequest("resume", s.OperationID, version)
		r.MaintenanceApproved = true
		return c.Execute(ctx, r)
	}
	_, err = resume(s.ResourceVersion)
	require.ErrorContains(t, err, "refresh and approve maintenance before resuming")
	require.Empty(t, mutations(k, mark), "a stale resume wrote something")
	after, afterVersion := journalData(t, k)
	require.Equal(t, data, after, "a stale resume changed the journal")
	require.Equal(t, version, afterVersion)

	resumed, err := resume(version)
	require.NoError(t, err)
	require.Empty(t, resumed.Blockers)
	require.Empty(t, storedJournal(t, k).Failure, "the current resume clears the failure")
}

// Criterion 26: every event the controller logs carries the operation ID, and
// none carries a secret. Each case triggers events the other tests do not
// read: resume, the cancellation request and its blocked step, a resumed
// cancellation, an eviction
// deferred by a disruption budget (429) or not confirmed (500), and an
// unconfirmed checkpoint.
func TestEveryLoggedEventCarriesOperationID(t *testing.T) {
	const operation = "f14e3b8f-0e6f-40d2-8f8a-78663d74761e"
	evictionAnswers := func(k *kubefake.Clientset, answer error) {
		k.PrependReactor("create", "pods", func(a ktesting.Action) (bool, runtime.Object, error) {
			if a.GetSubresource() == "eviction" {
				return true, nil, answer
			}
			return false, nil, nil
		})
	}
	failNodeReads := func(k *kubefake.Clientset) *bool {
		fail := true
		k.PrependReactor("get", "nodes", func(ktesting.Action) (bool, runtime.Object, error) {
			if fail {
				return true, nil, apierrors.NewForbidden(schema.GroupResource{Resource: "nodes"}, "node", nil)
			}
			return false, nil, nil
		})
		return &fail
	}
	for _, tc := range []struct {
		name     string
		run      func(*testing.T, *Controller, *kubefake.Clientset)
		messages []string
	}{
		{"start", func(t *testing.T, c *Controller, _ *kubefake.Clientset) {
			start(t, c, maintenanceRequest("status", "", ""))
		}, []string{"Mount maintenance started"}},
		{"resume", func(t *testing.T, c *Controller, k *kubefake.Clientset) {
			req := maintenanceRequest("status", "", "")
			s := advanceToNodePhase(t, c, req, start(t, c, req), "cordoning")
			fail := failNodeReads(k)
			s, err := c.Execute(context.Background(), maintenanceRequest("step", s.OperationID, s.ResourceVersion))
			require.NoError(t, err)
			*fail = false
			r := maintenanceRequest("resume", s.OperationID, s.ResourceVersion)
			r.MaintenanceApproved = true
			_, err = c.Execute(context.Background(), r)
			require.NoError(t, err)
		}, []string{"Mount maintenance step refused; operation paused", "Mount maintenance resumed"}},
		{"cancellation", func(t *testing.T, c *Controller, k *kubefake.Clientset) {
			req := maintenanceRequest("status", "", "")
			s := advanceToNodePhase(t, c, req, start(t, c, req), "draining")
			s, err := c.Execute(context.Background(), maintenanceRequest("cancel", s.OperationID, s.ResourceVersion))
			require.NoError(t, err)
			failNodeReads(k)
			_, err = c.Execute(context.Background(), maintenanceRequest("step", s.OperationID, s.ResourceVersion))
			require.NoError(t, err)
		}, []string{"Mount maintenance cancellation requested", "Mount maintenance cancellation blocked; nodes may remain cordoned"}},
		{"cancellation resumed", func(t *testing.T, c *Controller, k *kubefake.Clientset) {
			req := maintenanceRequest("status", "", "")
			s := advanceToNodePhase(t, c, req, start(t, c, req), "draining")
			s, err := c.Execute(context.Background(), maintenanceRequest("cancel", s.OperationID, s.ResourceVersion))
			require.NoError(t, err)
			fail := failNodeReads(k)
			s, err = c.Execute(context.Background(), maintenanceRequest("step", s.OperationID, s.ResourceVersion))
			require.NoError(t, err)
			*fail = false
			r := maintenanceRequest("resume", s.OperationID, s.ResourceVersion)
			r.MaintenanceApproved = true
			_, err = c.Execute(context.Background(), r)
			require.NoError(t, err)
		}, []string{"Mount maintenance cancellation resumed"}},
		{"eviction deferred by a disruption budget", func(t *testing.T, c *Controller, k *kubefake.Clientset) {
			req := maintenanceRequest("status", "", "")
			s := advanceToNodePhase(t, c, req, start(t, c, req), "draining")
			evictionAnswers(k, apierrors.NewTooManyRequests("budget", 1))
			advance(t, c, req, s)
		}, []string{"Mount maintenance eviction deferred by disruption budget"}},
		{"eviction not confirmed", func(t *testing.T, c *Controller, k *kubefake.Clientset) {
			req := maintenanceRequest("status", "", "")
			s := advanceToNodePhase(t, c, req, start(t, c, req), "draining")
			evictionAnswers(k, apierrors.NewInternalError(errors.New("etcd unavailable")))
			advance(t, c, req, s)
		}, []string{"Mount maintenance eviction not confirmed", "Mount maintenance step refused; operation paused"}},
		{"checkpoint not confirmed", func(t *testing.T, c *Controller, k *kubefake.Clientset) {
			req := maintenanceRequest("status", "", "")
			s := start(t, c, req)
			k.PrependReactor("update", "configmaps", func(ktesting.Action) (bool, runtime.Object, error) {
				return true, nil, errors.New("etcd unavailable")
			})
			_, err := c.Execute(context.Background(), maintenanceRequest("step", s.OperationID, s.ResourceVersion))
			require.ErrorContains(t, err, "checkpoint not confirmed")
		}, []string{"Mount maintenance checkpoint not confirmed"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, k, _ := fixture(t)
			versionJournal(k)
			var logs bytes.Buffer
			c.log = slog.New(slog.NewJSONHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
			tc.run(t, c, k)

			logged := map[string]bool{}
			scanner := bufio.NewScanner(&logs)
			for scanner.Scan() {
				var record map[string]any
				require.NoError(t, json.Unmarshal(scanner.Bytes(), &record))
				msg, _ := record["msg"].(string)
				logged[msg] = true
				require.Equal(t, operation, record["operation_id"], "%q is logged without the operation ID", msg)
				require.NotContains(t, scanner.Text(), "secret-never-in-output")
			}
			for _, message := range tc.messages {
				require.True(t, logged[message], "%q was not logged; logged: %v", message, strings.Join(keys(logged), "; "))
			}
		})
	}
}

func keys(m map[string]bool) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	return out
}
