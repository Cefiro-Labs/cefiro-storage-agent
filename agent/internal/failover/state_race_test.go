package failover

import (
	"net/http"
	"strconv"
	"testing"

	wire "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/failover"

	"github.com/stretchr/testify/require"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	ktesting "k8s.io/client-go/testing"
)

// raceStatePatch refuses the next n patches of a replication as the API server
// refuses a failed JSON patch test, changing the stored object first when
// change is set.
func raceStatePatch(h *harness, n int, change func(*unstructured.Unstructured)) *int {
	sent := 0
	h.dyn.PrependReactor("patch", "volumereplications", func(a ktesting.Action) (bool, runtime.Object, error) {
		sent++
		if sent > n {
			return false, nil, nil
		}
		if change != nil {
			obj, err := h.dyn.Tracker().Get(replicationGVR, appNS, "data")
			require.NoError(h.t, err)
			live := obj.(*unstructured.Unstructured).DeepCopy()
			live.SetResourceVersion(strconv.Itoa(100 + sent))
			change(live)
			require.NoError(h.t, h.dyn.Tracker().Update(replicationGVR, live, appNS))
		}
		return true, nil, apierrors.NewGenericServerResponse(http.StatusUnprocessableEntity, "", schema.GroupResource{}, "", "testing value /metadata/resourceVersion failed: test failed", 0, false)
	})
	return &sent
}

// Criterion 44: a status written between the read and the patch changes the
// resource version and nothing the step depends on, so the patch is made again
// from a new read.
func TestAStatePatchRacedByAStatusWriteIsMadeAgain(t *testing.T) {
	status := func(o *unstructured.Unstructured) {
		_ = unstructured.SetNestedField(o.Object, "healthy", "status", "message")
	}
	toSecondary := func(h *harness) (bool, wire.Result) {
		resp, res := h.do(request(wire.ActionSetState, wire.Input{State: wire.StateSecondary, Claims: claimOf("repl-uid-data")}))
		return resp.GetError() == "", res
	}
	t.Run("applied on the second attempt", func(t *testing.T) {
		h := stateHarness(t, wire.StatePrimary, mirrored(false, "up+stopped", "x"))
		sent := raceStatePatch(h, 1, status)
		ok, res := toSecondary(h)
		require.True(t, ok, res.Message)
		require.Equal(t, wire.OutcomePatched, res.Claims[0].Outcome)
		require.Equal(t, 2, *sent)
		require.Equal(t, wire.StateSecondary, replicationState(h))
	})
	t.Run("at most three attempts", func(t *testing.T) {
		h := stateHarness(t, wire.StatePrimary, mirrored(false, "up+stopped", "x"))
		sent := raceStatePatch(h, 10, status)
		ok, res := toSecondary(h)
		require.False(t, ok)
		require.Equal(t, wire.CodeKubernetesFailure, res.Code)
		require.Equal(t, statePatchAttempts, *sent)
	})
	t.Run("a refusal of an unchanged replication is final", func(t *testing.T) {
		h := stateHarness(t, wire.StatePrimary, mirrored(false, "up+stopped", "x"))
		sent := raceStatePatch(h, 10, nil)
		ok, _ := toSecondary(h)
		require.False(t, ok)
		require.Equal(t, 1, *sent)
	})
	t.Run("already in the state", func(t *testing.T) {
		h := stateHarness(t, wire.StatePrimary, mirrored(false, "up+stopped", "x"))
		sent := raceStatePatch(h, 1, func(o *unstructured.Unstructured) {
			require.NoError(t, unstructured.SetNestedField(o.Object, wire.StateSecondary, "spec", "replicationState"))
		})
		ok, res := toSecondary(h)
		require.True(t, ok, res.Message)
		require.Equal(t, wire.OutcomeUnchanged, res.Claims[0].Outcome)
		require.Equal(t, 1, *sent)
	})
	t.Run("somebody else's change of the state is not overwritten", func(t *testing.T) {
		h := stateHarness(t, wire.StatePrimary, mirrored(false, "up+stopped", "x"))
		sent := raceStatePatch(h, 1, func(o *unstructured.Unstructured) {
			require.NoError(t, unstructured.SetNestedField(o.Object, wire.StateResync, "spec", "replicationState"))
		})
		ok, res := toSecondary(h)
		require.False(t, ok)
		require.Equal(t, wire.CodeKubernetesFailure, res.Code)
		require.Equal(t, 1, *sent)
		require.Equal(t, wire.StateResync, replicationState(h))
	})
	t.Run("a replication deleted meanwhile is left alone", func(t *testing.T) {
		h := stateHarness(t, wire.StatePrimary, mirrored(false, "up+stopped", "x"))
		sent := raceStatePatch(h, 1, func(o *unstructured.Unstructured) {
			deleted := metav1.Now()
			o.SetDeletionTimestamp(&deleted)
			o.SetFinalizers([]string{"replication.storage.openshift.io"})
		})
		ok, res := toSecondary(h)
		require.False(t, ok)
		require.Equal(t, wire.CodeKubernetesFailure, res.Code)
		require.Equal(t, 1, *sent)
		require.Equal(t, wire.StatePrimary, replicationState(h))
	})
	t.Run("the guards run again", func(t *testing.T) {
		h := stateHarness(t, wire.StatePrimary, mirrored(false, "up+stopped", "x"))
		sent := raceStatePatch(h, 1, func(o *unstructured.Unstructured) { o.SetLabels(nil) })
		resp, res := h.do(request(wire.ActionSetState, wire.Input{State: wire.StateSecondary, Claims: claimOf("repl-uid-data")}))
		require.Equal(t, wire.CodeNotCefiro, res.Code)
		require.False(t, resp.GetNotStarted(), "a patch was sent: not a proven no-write of the request")
		require.Equal(t, wire.OutcomeRefused, res.Claims[0].Outcome)
		require.Equal(t, 1, *sent)
		require.Equal(t, wire.StatePrimary, replicationState(h))
	})
	t.Run("another replication of the name is never written", func(t *testing.T) {
		h := stateHarness(t, wire.StatePrimary, mirrored(false, "up+stopped", "x"))
		sent := raceStatePatch(h, 1, func(o *unstructured.Unstructured) { o.SetUID("replaced") })
		resp, res := h.do(request(wire.ActionSetState, wire.Input{State: wire.StateSecondary, Claims: claimOf("")}))
		require.NotEmpty(t, resp.GetError())
		require.Equal(t, wire.CodeUIDMismatch, res.Code)
		require.Equal(t, 1, *sent)
	})
}
