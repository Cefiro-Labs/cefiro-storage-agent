package handlers

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"testing"

	pb "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/cephcontract"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type stubCephAdmin struct {
	jsonOutput string
	status     string
	err        error
}

func (s stubCephAdmin) ExecuteBoundAdminCommand(context.Context, string, string, map[string]string, string) (string, string, error) {
	if s.err != nil {
		return s.jsonOutput, s.status, s.err
	}
	if s.jsonOutput != "" || s.status != "" {
		return s.jsonOutput, s.status, nil
	}
	return `{"ok":true}`, "ok", nil
}

// recordingCephAdmin counts the executor calls.
type recordingCephAdmin struct {
	stubCephAdmin
	calls int
}

func (r *recordingCephAdmin) ExecuteBoundAdminCommand(ctx context.Context, namespace, operation string, args map[string]string, fsid string) (string, string, error) {
	r.calls++
	return r.stubCephAdmin.ExecuteBoundAdminCommand(ctx, namespace, operation, args, fsid)
}

// Criterion 8 (docs/specs/ceph-admin-operations.md): a refusal before the
// operation's own Ceph command reports mutation_not_started. That covers the
// handler's own refusals, which never reach the executor, and an executor
// error with not-started evidence. An executor error without that evidence
// and a success do not report it.
func TestHandleCephAdminCommand_ReportsMutationNotStartedBeforeTheCephCommand(t *testing.T) {
	valid := &pb.CephAdminCommandRequest{Namespace: "rook-ceph", Operation: "osd_set_flag", Args: map[string]string{"flag": "noout"}}
	cases := []struct {
		name           string
		req            *pb.CephAdminCommandRequest
		exec           *recordingCephAdmin // nil: the agent has no executor
		wantNotStarted bool
		wantCalls      int
		wantError      string
	}{
		{name: "nil request", exec: &recordingCephAdmin{}, wantNotStarted: true, wantError: "request cannot be nil"},
		{name: "no executor", req: valid, wantNotStarted: true, wantError: "executor not available"},
		{name: "no namespace or operation", req: &pb.CephAdminCommandRequest{}, exec: &recordingCephAdmin{}, wantNotStarted: true, wantError: "namespace and operation are required"},
		{name: "executor refused before the command", req: valid, exec: &recordingCephAdmin{stubCephAdmin: stubCephAdmin{err: cephcontract.NotStarted("operation not allowed: %q", "osd_set_flag")}}, wantNotStarted: true, wantCalls: 1, wantError: "operation not allowed"},
		{name: "executor error without evidence", req: valid, exec: &recordingCephAdmin{stubCephAdmin: stubCephAdmin{err: errors.New("rados: ret=-110, Connection timed out")}}, wantCalls: 1, wantError: "ret=-110"},
		{name: "success", req: valid, exec: &recordingCephAdmin{}, wantCalls: 1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var exec CephAdminExecutor
			if tc.exec != nil {
				exec = tc.exec
			}
			result := HandleAdminCommand(context.Background(), "cmd-1", tc.req, exec, nil, slog.Default())
			assert.Equal(t, "cmd-1", result.GetCommandId())
			assert.Equal(t, tc.wantNotStarted, result.GetMutationNotStarted())
			resp := result.GetCephAdminCommandResponse()
			require.NotNil(t, resp)
			if tc.wantError == "" {
				assert.Empty(t, resp.GetError())
			} else {
				assert.Contains(t, resp.GetError(), tc.wantError)
			}
			if tc.exec != nil {
				assert.Equal(t, tc.wantCalls, tc.exec.calls, "executor calls")
			}
		})
	}
}

func TestHandleCephAdminCommand_Success(t *testing.T) {
	req := &pb.CephAdminCommandRequest{
		Namespace: "rook-ceph",
		Operation: "crash_ls",
	}
	result := HandleAdminCommand(context.Background(), "cmd-4", req, stubCephAdmin{}, nil, slog.Default())
	resp := result.GetCephAdminCommandResponse()
	require.NotNil(t, resp)
	assert.Empty(t, resp.GetError())
	assert.Equal(t, `{"ok":true}`, resp.GetJsonOutput())
	assert.Equal(t, "ok", resp.GetStatus())
}

// Criterion 18 (ceph-admin-operations), end to end with the evidence the
// Ceph executor raises (cephcontract): a mark that a mutating step ran wins
// over not-started evidence in the same error, in either order of wrapping,
// so the handler does not report it as mutation_not_started.
func TestHandleCephAdminCommand_MutationMarkWinsWithTheExecutorsEvidence(t *testing.T) {
	req := &pb.CephAdminCommandRequest{Namespace: "rook-ceph", Operation: "rbd_snap_rm"}
	refusal := func() error { return cephcontract.NotStarted("native operation capacity exhausted") }
	for name, tc := range map[string]struct {
		err        error
		notStarted bool
	}{
		"not started":                         {refusal(), true},
		"wrapped not started":                 {fmt.Errorf("rbd_snap_rm: %w", refusal()), true},
		"not started after a mutation":        {cephcontract.AfterMutation(refusal()), false},
		"wrapped, not started after mutation": {fmt.Errorf("rbd_snap_rm: %w", cephcontract.AfterMutation(refusal())), false},
		"a mutation inside not-started":       {cephcontract.NotStarted("refused: %w", cephcontract.AfterMutation(errors.New("snapshots purged"))), false},
		"after a mutation, no evidence":       {cephcontract.AfterMutation(errors.New("image busy")), false},
	} {
		t.Run(name, func(t *testing.T) {
			result := HandleAdminCommand(context.Background(), "cmd-7", req, stubCephAdmin{err: tc.err}, nil, slog.Default())
			assert.Equal(t, tc.notStarted, result.GetMutationNotStarted())
		})
	}
}

func TestHandleCephAdminCommand_ExecutorError(t *testing.T) {
	exec := stubCephAdmin{
		jsonOutput: `{"errno":13}`,
		status:     "failed",
		err:        errors.New("permission denied"),
	}
	req := &pb.CephAdminCommandRequest{Namespace: "rook-ceph", Operation: "osd_set_flag", Args: map[string]string{"flag": "noout"}}
	result := HandleAdminCommand(context.Background(), "cmd-5", req, exec, nil, slog.Default())
	resp := result.GetCephAdminCommandResponse()
	require.NotNil(t, resp)
	assert.Equal(t, "permission denied", resp.GetError())
	assert.Equal(t, `{"errno":13}`, resp.GetJsonOutput())
	assert.Equal(t, "failed", resp.GetStatus())
}
