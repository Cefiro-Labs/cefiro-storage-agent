package commandstream

import (
	"context"
	"log/slog"
	"testing"

	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/nodemaint"

	"github.com/stretchr/testify/require"
)

type nodeStatusExecutor struct {
	request *v1.NodeMaintenanceRequest
}

func (e *nodeStatusExecutor) Execute(_ context.Context, req *v1.NodeMaintenanceRequest) (*nodemaint.Status, error) {
	e.request = req
	return &nodemaint.Status{Protocol: nodemaint.Protocol, Phase: nodemaint.PhaseIdle}, nil
}

// Node maintenance criterion 25: the capability is advertised, and the command
// executed, only when the executor is configured; without one the command is
// answered as unavailable and not started, and reaches nothing.
func TestNodeMaintenanceCapabilityAndDispatchRequireConfiguredExecutor(t *testing.T) {
	d := withoutPolicyGate(NewCommandDispatcher(slog.Default(), nil, nil, nil, newRunContext(context.Background())))
	caps := &v1.Command{Id: "capabilities", Payload: &v1.Command_CapabilitiesRequest{CapabilitiesRequest: &v1.CapabilitiesRequest{}}}
	status := func(req *v1.NodeMaintenanceRequest) *v1.NodeMaintenanceResponse {
		return d.Dispatch(&v1.Command{Id: "status", Payload: &v1.Command_NodeMaintenanceRequest{NodeMaintenanceRequest: req}}).GetNodeMaintenanceResponse()
	}
	req := &v1.NodeMaintenanceRequest{Action: nodemaint.ActionStatus, Namespace: "rook", ClusterName: "ceph", Node: "node-a"}

	require.NotContains(t, d.Dispatch(caps).GetCapabilitiesResponse().Capabilities, nodemaint.Capability)
	unavailable := status(req)
	require.NotNil(t, unavailable)
	require.NotEmpty(t, unavailable.Error)
	require.True(t, unavailable.NotStarted)
	require.Empty(t, unavailable.JsonOutput)

	executor := &nodeStatusExecutor{}
	d.nodeMaintenance = executor
	require.Contains(t, d.Dispatch(caps).GetCapabilitiesResponse().Capabilities, nodemaint.Capability)
	answered := status(req)
	require.Same(t, req, executor.request)
	require.Empty(t, answered.Error)
	require.Contains(t, answered.JsonOutput, `"phase":"idle"`)
}
