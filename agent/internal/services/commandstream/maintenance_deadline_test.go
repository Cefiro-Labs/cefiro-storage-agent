package commandstream

import (
	"context"
	"log/slog"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/agentwire"
	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/cephx"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/nodemaint"

	"github.com/stretchr/testify/require"
)

// deadlineExecutor records the time each action was given.
type deadlineExecutor struct{ given time.Duration }

func (e *deadlineExecutor) record(ctx context.Context) {
	deadline, _ := ctx.Deadline()
	e.given = time.Until(deadline)
}

type nodeDeadline struct{ *deadlineExecutor }

func (e nodeDeadline) Execute(ctx context.Context, _ *v1.NodeMaintenanceRequest) (*nodemaint.Status, error) {
	e.record(ctx)
	return &nodemaint.Status{}, nil
}

type mountDeadline struct{ *deadlineExecutor }

func (e mountDeadline) Execute(ctx context.Context, _ *v1.CephxMountMaintenanceRequest) (*cephx.MountMaintenance, error) {
	e.record(ctx)
	return &cephx.MountMaintenance{}, nil
}

// Node maintenance criterion 46 and mount maintenance criterion 49: an action
// ends, its journal write included, before the request that asked for it stops
// waiting, whatever time that request spent before. A status, whose answer other
// callers share, and a command without a deadline keep the handler's bound.
func TestAMaintenanceActionEndsBeforeItsCallerStopsWaiting(t *testing.T) {
	const left = 20 * time.Second
	for _, tc := range []struct {
		name, action string
		budget       time.Duration
		want         time.Duration
	}{
		{"a start late in its request", "start", left, left - agentwire.AgentMaintenanceCheckpointTimeout},
		{"a cancel late in its request", "cancel", left, left - agentwire.AgentMaintenanceCheckpointTimeout},
		{"a status", "status", left, commandExecTimeout},
		{"no deadline sent", "start", 0, commandExecTimeout},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				executor := &deadlineExecutor{}
				d := withoutPolicyGate(NewCommandDispatcher(slog.Default(), nil, nil, nil, newRunContext(context.Background())))
				d.nodeMaintenance, d.mountMaintenance = nodeDeadline{executor}, mountDeadline{executor}
				for _, cmd := range []*v1.Command{
					{Payload: &v1.Command_NodeMaintenanceRequest{NodeMaintenanceRequest: &v1.NodeMaintenanceRequest{Action: tc.action}}},
					{Payload: &v1.Command_CephxMountMaintenanceRequest{CephxMountMaintenanceRequest: &v1.CephxMountMaintenanceRequest{Action: tc.action}}},
				} {
					cmd.Id, cmd.ResultDeliveryId, cmd.ResultRetryBudgetMillis = "id", "delivery", tc.budget.Milliseconds()
					executor.given = 0
					d.dispatchReceived(localResultDeadline(cmd))
					require.Equal(t, tc.want, executor.given)
				}
			})
		})
	}
}
