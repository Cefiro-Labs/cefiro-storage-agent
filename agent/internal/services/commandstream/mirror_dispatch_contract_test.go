package commandstream

import (
	"context"
	"encoding/json"
	"log/slog"
	"testing"

	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/commandpolicy"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/mirroring"

	"github.com/stretchr/testify/require"
)

type mirrorRecorder struct{ requests []*v1.MirrorPeeringRequest }

func (r *mirrorRecorder) Execute(_ context.Context, req *v1.MirrorPeeringRequest) *v1.MirrorPeeringResponse {
	r.requests = append(r.requests, req)
	return &v1.MirrorPeeringResponse{JsonOutput: `{"protocol":1,"action":"prepare"}`, PublicKey: []byte("k")}
}

// docs/specs/mirroring.md, criterion 42 (agent half) and 41: the capability is
// advertised, and the command executed, only when the executor is configured
// (the chart value mirroring.peering.enabled); without one the command is
// answered as unavailable and not started, and reaches nothing.
func TestMirrorPeeringCapabilityAndDispatchRequireAConfiguredExecutor(t *testing.T) {
	d := withoutPolicyGate(NewCommandDispatcher(slog.Default(), nil, nil, nil, newRunContext(context.Background())))
	caps := &v1.Command{Id: "capabilities", Payload: &v1.Command_CapabilitiesRequest{CapabilitiesRequest: &v1.CapabilitiesRequest{}}}
	send := func(req *v1.MirrorPeeringRequest) *v1.MirrorPeeringResponse {
		return d.Dispatch(&v1.Command{Id: "step", Payload: &v1.Command_MirrorPeeringRequest{MirrorPeeringRequest: req}}).GetMirrorPeeringResponse()
	}
	req := &v1.MirrorPeeringRequest{Action: mirroring.ActionPrepare, Namespace: "rook", PairingId: "p"}

	require.NotContains(t, d.Dispatch(caps).GetCapabilitiesResponse().Capabilities, mirroring.CapabilityPeering)
	require.NotContains(t, d.namespaceCapabilities(), mirroring.CapabilityPeering)
	require.NotContains(t, d.namespaceCapabilities(), mirroring.CapabilityPeeringTxOnly)
	unavailable := send(req)
	require.NotNil(t, unavailable)
	require.NotEmpty(t, unavailable.Error)
	require.True(t, unavailable.NotStarted)
	var res mirroring.PeeringResult
	require.NoError(t, json.Unmarshal([]byte(unavailable.JsonOutput), &res))
	require.Equal(t, mirroring.CodeNotConfigured, res.Code)
	require.Empty(t, unavailable.PublicKey)

	executor := &mirrorRecorder{}
	d.mirrorPeering = executor
	require.Contains(t, d.Dispatch(caps).GetCapabilitiesResponse().Capabilities, mirroring.CapabilityPeering)
	// The API reads the capability from the stream's header, never from this answer: the header names it too.
	require.Contains(t, d.namespaceCapabilities(), mirroring.CapabilityPeering)
	require.Contains(t, (&StreamManager{extraCapabilities: d.namespaceCapabilities}).streamCapabilities(), mirroring.CapabilityPeering)
	// Its import clears a tx-only peer first (mirroring D14), which the API reads from the header too.
	require.Contains(t, d.Dispatch(caps).GetCapabilitiesResponse().Capabilities, mirroring.CapabilityPeeringTxOnly)
	require.Contains(t, (&StreamManager{extraCapabilities: d.namespaceCapabilities}).streamCapabilities(), mirroring.CapabilityPeeringTxOnly)
	answered := send(req)
	require.Same(t, req, executor.requests[0])
	require.Empty(t, answered.Error)
	require.Equal(t, []byte("k"), answered.PublicKey)
}

// Criterion 41: prepare and export are reads; import, remove and an unknown or
// empty action are Kubernetes mutations, so the dispatcher gives them the
// mutation lifecycle (ledger, fence, management policy).
func TestMirrorPeeringActionsAreClassifiedByTheDispatcherPolicy(t *testing.T) {
	for _, action := range mirrorActions {
		want := commandpolicy.Kubernetes
		if action == mirroring.ActionPrepare || action == mirroring.ActionExport {
			want = commandpolicy.Read
		}
		require.Equal(t, want, commandpolicy.Classify(mirrorAction(action, 0)), action)
	}
}
