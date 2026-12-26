package commandstream

import (
	"context"
	"encoding/json"
	"log/slog"
	"testing"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/discover/discoverers/eventbased"
	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/commandpolicy"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/failover"

	"github.com/stretchr/testify/require"
)

type failoverRecorder struct{ requests []*v1.MirrorFailoverRequest }

func (r *failoverRecorder) Execute(_ context.Context, req *v1.MirrorFailoverRequest) *v1.MirrorFailoverResponse {
	r.requests = append(r.requests, req)
	return &v1.MirrorFailoverResponse{JsonOutput: `{"protocol":1,"action":"consumers"}`}
}

// docs/specs/mirroring-failover.md, criterion 2 (agent half): the capability
// is advertised, and the command executed, exactly when the executor is
// configured (the chart value mirroring.failover.enabled); without one the
// command is answered as unavailable and not started, and reaches nothing.
func TestMirrorFailoverCapabilityAndDispatchRequireAConfiguredExecutor(t *testing.T) {
	d := withoutPolicyGate(NewCommandDispatcher(slog.Default(), nil, nil, nil, newRunContext(context.Background())))
	caps := &v1.Command{Id: "capabilities", Payload: &v1.Command_CapabilitiesRequest{CapabilitiesRequest: &v1.CapabilitiesRequest{}}}
	send := func(req *v1.MirrorFailoverRequest) *v1.MirrorFailoverResponse {
		return d.Dispatch(&v1.Command{Id: "step", Payload: &v1.Command_MirrorFailoverRequest{MirrorFailoverRequest: req}}).GetMirrorFailoverResponse()
	}
	req := &v1.MirrorFailoverRequest{Action: failover.ActionConsumers, Namespace: "apps", RunId: "run-1"}

	require.NotContains(t, d.Dispatch(caps).GetCapabilitiesResponse().Capabilities, failover.Capability)
	require.NotContains(t, d.namespaceCapabilities(), failover.Capability)
	require.NotContains(t, d.namespaceCapabilities(), failover.CapabilityClassHash)
	unavailable := send(req)
	require.NotNil(t, unavailable)
	require.NotEmpty(t, unavailable.Error)
	require.True(t, unavailable.NotStarted)
	var res failover.Result
	require.NoError(t, json.Unmarshal([]byte(unavailable.JsonOutput), &res))
	require.Equal(t, failover.CodeNotConfigured, res.Code)
	require.Equal(t, "run-1", res.RunID)

	executor := &failoverRecorder{}
	d.mirrorFailover = executor
	require.Contains(t, d.Dispatch(caps).GetCapabilitiesResponse().Capabilities, failover.Capability)
	// The API reads the capability from the stream's header, never from this answer: the header names it too.
	require.Contains(t, (&StreamManager{extraCapabilities: d.namespaceCapabilities}).streamCapabilities(), failover.Capability)
	// This build takes the hashed replication class name (criterion 17): the API sends it only to agents that say so.
	require.Contains(t, d.Dispatch(caps).GetCapabilitiesResponse().Capabilities, failover.CapabilityClassHash)
	require.Contains(t, (&StreamManager{extraCapabilities: d.namespaceCapabilities}).streamCapabilities(), failover.CapabilityClassHash)
	answered := send(req)
	require.Same(t, req, executor.requests[0])
	require.Empty(t, answered.Error)
}

// Criterion 2: the capability is advertised only by an agent whose full scan
// lists the five kinds of criterion 1, which the failover state read by the
// API rests on; the command itself is wired by the executor
// (TestMirrorFailoverCapabilityAndDispatchRequireAConfiguredExecutor).
func TestMirrorFailoverCapabilityRestsOnTheFiveScannedKinds(t *testing.T) {
	scanned := map[string]bool{}
	for _, gvk := range eventbased.ScannedKinds() {
		scanned[gvk.Group+"/"+gvk.Kind] = true
	}
	for _, kind := range []string{
		failover.ReplicationGroup + "/" + failover.VolumeReplicationKind, failover.ReplicationGroup + "/" + failover.VolumeReplicationClassKind,
		failover.CSIAddonsGroup + "/" + failover.NetworkFenceKind, failover.CSIAddonsGroup + "/" + failover.CSIAddonsNodeKind,
		failover.ClientProfileMappingGroup + "/" + failover.ClientProfileMappingKind,
	} {
		require.True(t, scanned[kind], "the full scan must list %s", kind)
	}
	require.NotContains(t, staticCapabilities, failover.Capability, "the capability depends on the chart value, never static")
}

// Criterion 35: consumers and image_state are reads; every other action and an
// unknown or empty one is a Kubernetes mutation, so the dispatcher gives it the
// mutation lifecycle (ledger, fence, management policy).
func TestMirrorFailoverActionsAreClassifiedByTheDispatcherPolicy(t *testing.T) {
	for _, action := range failoverActions {
		want := commandpolicy.Kubernetes
		if action == failover.ActionConsumers || action == failover.ActionImageState {
			want = commandpolicy.Read
		}
		require.Equal(t, want, commandpolicy.Classify(failoverAction(action, 0)), action)
	}
}

// Criterion 35: a mutation in a reserved namespace never reaches the executor.
func TestMirrorFailoverMutationInAReservedNamespaceIsRefusedBeforeTheExecutor(t *testing.T) {
	d := withoutPolicyGate(NewCommandDispatcher(slog.Default(), nil, nil, nil, newRunContext(context.Background())))
	executor := &failoverRecorder{}
	d.mirrorFailover = executor
	cmd := &v1.Command{Id: "step", Payload: &v1.Command_MirrorFailoverRequest{MirrorFailoverRequest: &v1.MirrorFailoverRequest{Action: failover.ActionProtect, Namespace: "kube-system"}}}
	result := d.Dispatch(cmd)
	require.Empty(t, executor.requests)
	require.True(t, commandResultFailed(result))
}
