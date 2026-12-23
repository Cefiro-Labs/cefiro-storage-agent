package mountmaintenance

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/cephx"
	"github.com/stretchr/testify/require"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	ktesting "k8s.io/client-go/testing"
)

func TestJournalRejectsIncompleteOrForeignRecoveryState(t *testing.T) {
	for _, mode := range []string{"namespace", "unavailable", "json", "protocol", "operation", "nodes", "identity", "cluster", "resource"} {
		t.Run(mode, func(t *testing.T) {
			c, k, req := fixture(t)
			ctx := context.Background()
			start(t, c, req)
			cm, j, err := c.loadJournal(ctx, req)
			require.NoError(t, err)
			switch mode {
			case "namespace":
				c.config.Namespace = ""
			case "unavailable":
				k.PrependReactor("get", "configmaps", func(ktesting.Action) (bool, runtime.Object, error) { return true, nil, errors.New("unavailable") })
			case "protocol":
				j.Status.Protocol = 2
			case "operation":
				j.Status.OperationID = ""
			case "nodes":
				j.Nodes = nil
			case "identity":
				j.Identity = "other agent"
			case "cluster":
				j.Status.ClusterUID = "other cluster"
			case "resource":
				j.Name = "other"
			}
			data, err := json.Marshal(j)
			require.NoError(t, err)
			cm.Data[journalDataKey] = string(data)
			if mode == "json" {
				cm.Data[journalDataKey] = "{"
			}
			_, err = k.CoreV1().ConfigMaps("agent").Update(ctx, cm, metav1.UpdateOptions{})
			require.NoError(t, err)
			_, _, err = c.loadJournal(ctx, req)
			require.Error(t, err)
		})
	}
}

func TestStartDistinguishesRejectionFromUncertainCheckpoint(t *testing.T) {
	for _, mode := range []string{"invalid identity", "invalid operation", "cancelled context", "checkpoint failure", "oversize"} {
		t.Run(mode, func(t *testing.T) {
			c, k, req := fixture(t)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			plan, err := c.Execute(ctx, req)
			require.NoError(t, err)
			req.Action = "start"
			req.MaintenanceApproved = true
			req.ReviewToken = plan.ReviewToken
			req.OperationId = "f14e3b8f-0e6f-40d2-8f8a-78663d74761e"
			switch mode {
			case "invalid identity":
				req.ClusterUid = ""
			case "invalid operation":
				req.OperationId = "invalid"
			case "cancelled context":
				cancel()
			case "checkpoint failure":
				k.PrependReactor("create", "configmaps", func(ktesting.Action) (bool, runtime.Object, error) { return true, nil, errors.New("response lost") })
			case "oversize":
				c.config.Identity = strings.Repeat("x", 768<<10)
			}
			state, err := c.Execute(ctx, req)
			require.Error(t, err)
			require.Nil(t, state)
			require.Equal(t, mode != "checkpoint failure", cephx.MaintenanceNotStarted(err))
		})
	}
}

func TestCancellationAndResumeRetainOptimisticConcurrency(t *testing.T) {
	for _, mode := range []string{"unknown operation", "stale cancellation step", "changed cancellation step", "cancellation read", "resume approval", "resume blocked", "resume timer"} {
		t.Run(mode, func(t *testing.T) {
			c, _, req := fixture(t)
			ctx := context.Background()
			s := start(t, c, req)
			cm, j, err := c.loadJournal(ctx, req)
			require.NoError(t, err)
			cm.ResourceVersion = "version"
			req.ExpectedResourceVersion = "version"
			if mode == "unknown operation" || mode == "changed cancellation step" {
				req.OperationId = "other"
			}
			var state *cephx.MountMaintenance
			switch mode {
			case "unknown operation":
				state, err = c.requestCancellation(ctx, req, cm, j)
			case "stale cancellation step":
				req.ExpectedResourceVersion = "stale"
				state, err = c.advanceCancellation(ctx, req, cm, j)
			case "changed cancellation step":
				state, err = c.advanceCancellation(ctx, req, cm, j)
			case "cancellation read":
				j.Cancelling = true
				req.Action = "status"
				state, err = c.executeJournal(ctx, req, cm, j, new(bool))
			case "resume approval":
				req.MaintenanceApproved = false
				state, err = c.resumeMaintenance(ctx, req, cm, j)
			case "resume blocked":
				j.Status.Blockers = []string{"offline"}
				state, err = c.resumeMaintenance(ctx, req, cm, j)
			case "resume timer":
				j.Nodes[0].StartedAt = c.now().Add(-time.Hour)
				state, err = c.resumeMaintenance(ctx, req, cm, j)
				require.WithinDuration(t, c.now(), j.Nodes[0].StartedAt, time.Second)
			}
			if mode == "unknown operation" || mode == "changed cancellation step" || mode == "resume approval" {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
				require.Equal(t, s.OperationID, state.OperationID)
			}
		})
	}
}

func TestCancellationFailureStaysRecordedUntilCleanupIsConfirmed(t *testing.T) {
	c, k, req := fixture(t)
	ctx := context.Background()
	start(t, c, req)
	cm, _, err := c.loadJournal(ctx, req)
	require.NoError(t, err)
	req.Action = "cancel"
	req.ExpectedResourceVersion = cm.ResourceVersion
	_, err = c.Execute(ctx, req)
	require.NoError(t, err)
	// The node may not be read (not "deleted": that leaves nothing to restore).
	k.PrependReactor("get", "nodes", func(ktesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewForbidden(schema.GroupResource{Resource: "nodes"}, "node", nil)
	})
	req.Action = "step"
	state, err := c.Execute(ctx, req)
	require.NoError(t, err)
	require.Equal(t, "cancelling", state.Phase)
	require.NotEmpty(t, state.Blockers)
	require.False(t, state.Verified)
	require.Equal(t, "cancelling", storedJournal(t, k).Status.Phase)
	require.NotEmpty(t, storedJournal(t, k).Status.Blockers)
}

func TestStatusAfterInventoryFailureKeepsJournalButRevokesVerification(t *testing.T) {
	c, k, req := fixture(t)
	ctx := context.Background()
	start(t, c, req)
	k.PrependReactor("list", "nodes", func(ktesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewForbidden(schema.GroupResource{Resource: "nodes"}, "", nil)
	})
	req.Action = "status"
	state, err := c.Execute(ctx, req)
	require.NoError(t, err)
	require.NotEmpty(t, state.OperationID)
	require.False(t, state.Verified)
	require.NotEmpty(t, state.Blockers)
	req.Action = "step"
	_, err = c.Execute(ctx, req)
	require.Error(t, err)
}

func TestInvalidMaintenanceRequestsAndMissingCancellationAreRejected(t *testing.T) {
	c, _, req := fixture(t)
	_, err := c.Execute(context.Background(), nil)
	require.Error(t, err)
	req.Action = "cancel"
	_, err = c.Execute(context.Background(), req)
	require.ErrorContains(t, err, "operation not found")
	_, err = c.save(context.Background(), nil, &journal{Status: cephx.MountMaintenance{Nodes: []cephx.MountNode{{Name: strings.Repeat("x", 768<<10)}}}})
	require.ErrorContains(t, err, "journal exceeds")
}

// Mount maintenance spec criterion 37: a fresh plan that stands in for a
// journal of this agent names that journal's operation and phase, so the API
// can settle a reservation whose final answer was lost; a running journal
// answers its own operation, and a start never persists the names.
func TestFreshPlanNamesTheJournalItReplaces(t *testing.T) {
	ctx := context.Background()
	status := func(t *testing.T, c *Controller, req *v1.CephxMountMaintenanceRequest) *cephx.MountMaintenance {
		t.Helper()
		s, err := c.Execute(ctx, freshRequest(req, "status"))
		require.NoError(t, err)
		return s
	}
	t.Run("no journal", func(t *testing.T) {
		c, _, req := fixture(t)
		s := status(t, c, req)
		require.Empty(t, s.OperationID)
		require.Empty(t, s.LastOperationID)
		require.Empty(t, s.LastPhase)
	})
	t.Run("running journal", func(t *testing.T) {
		c, _, req := fixture(t)
		started := start(t, c, req)
		s := status(t, c, req)
		require.Equal(t, started.OperationID, s.OperationID)
		require.Empty(t, s.LastOperationID)
	})
	t.Run("cancelled journal", func(t *testing.T) {
		c, _, req := fixture(t)
		started := start(t, c, req)
		r := freshRequest(req, "cancel")
		r.OperationId = started.OperationID
		cancelling, err := c.Execute(ctx, r)
		require.NoError(t, err)
		require.Equal(t, "cancelled", advance(t, c, r, cancelling).Phase)
		s := status(t, c, req)
		require.Empty(t, s.OperationID)
		require.Equal(t, started.OperationID, s.LastOperationID)
		require.Equal(t, "cancelled", s.LastPhase)
		require.True(t, s.CanStart)

		// A start replaces it without carrying the names into its journal.
		next, err := startFresh(t, c, req, nextOperation)
		require.NoError(t, err)
		require.Empty(t, next.LastOperationID)
		require.Empty(t, next.LastPhase)
		require.NotContains(t, func() string { cm, _, _ := c.loadJournal(ctx, req); return cm.Data[journalDataKey] }(), "last_operation_id")
	})
	t.Run("complete journal of another generation", func(t *testing.T) {
		c, _, req := fixture(t)
		started := start(t, c, req)
		completeJournal(t, c, req)
		require.Equal(t, started.OperationID, status(t, c, req).OperationID, "complete evidence answers its own operation")
		req.Generation = 3
		s := status(t, c, req)
		require.Empty(t, s.OperationID)
		require.Equal(t, started.OperationID, s.LastOperationID)
		require.Equal(t, "complete", s.LastPhase)
	})
	t.Run("complete journal whose nodes changed", func(t *testing.T) {
		c, k, req := fixture(t)
		started := start(t, c, req)
		completeJournal(t, c, req)
		node, err := k.CoreV1().Nodes().Get(ctx, "node", metav1.GetOptions{})
		require.NoError(t, err)
		node.Status.NodeInfo.BootID = "rebooted"
		_, err = k.CoreV1().Nodes().Update(ctx, node, metav1.UpdateOptions{})
		require.NoError(t, err)
		s := status(t, c, req)
		require.Empty(t, s.OperationID)
		require.Equal(t, started.OperationID, s.LastOperationID)
		require.Equal(t, "complete", s.LastPhase)
	})
	t.Run("journal bound to another registration", func(t *testing.T) {
		c, _, req := fixture(t)
		started := start(t, c, req)
		s := status(t, reregistered(c), req)
		require.Empty(t, s.OperationID)
		require.Equal(t, started.OperationID, s.LastOperationID)
		require.Equal(t, "preflight", s.LastPhase, "a replaced journal still running is not terminal")
	})
	// A foreign journal that still holds a node answers a blocked status, not a
	// fresh plan; it names the journal all the same, so its reservation never
	// looks un-journaled while its operation holds a cordoned node.
	for _, binding := range []string{"another registration", "another cluster"} {
		t.Run("journal bound to "+binding+" still holding a node", func(t *testing.T) {
			c, k, req := fixture(t)
			draining := advanceToNodePhase(t, c, req, start(t, c, req), "draining")
			other, r := c, freshRequest(req, "status")
			if binding == "another registration" {
				other = reregistered(c)
			} else {
				r.ClusterUid = "recreated-uid"
			}
			s, err := other.Execute(ctx, r)
			require.NoError(t, err)
			require.Equal(t, "blocked", s.Phase)
			require.Empty(t, s.OperationID)
			require.Equal(t, draining.OperationID, s.LastOperationID)
			stored := storedJournal(t, k).Status.Phase
			require.NotContains(t, []string{"complete", "cancelled"}, stored)
			require.Equal(t, stored, s.LastPhase, "the journal's own non-terminal phase")
		})
	}
}
