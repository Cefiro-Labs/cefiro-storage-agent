package ceph

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/cephcontract"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/cephadmin"

	"github.com/stretchr/testify/require"
)

func TestExecuteAdminCommand_Validation(t *testing.T) {
	deps := newTestDependencies()

	mgr := newTestConnManager(deps, nil, nil)

	_, _, err := adminFor(mgr).ExecuteBoundAdminCommand(context.Background(), "", "osd_set_flag", map[string]string{"flag": "noout"}, "")
	if err == nil || !strings.Contains(err.Error(), "namespace") {
		t.Fatalf("expected namespace error, got %v", err)
	}

	_, _, err = adminFor(mgr).ExecuteBoundAdminCommand(context.Background(), "ns", "not_allowed", nil, "")
	if err == nil || !strings.Contains(err.Error(), "not allowed") {
		t.Fatalf("expected not allowed error, got %v", err)
	}

	_, _, err = adminFor(mgr).ExecuteBoundAdminCommand(context.Background(), "ns", "osd_set_flag", map[string]string{}, "")
	if err == nil || !strings.Contains(err.Error(), "invalid arguments") {
		t.Fatalf("expected invalid args error, got %v", err)
	}

	_, _, err = adminFor(mgr).ExecuteBoundAdminCommand(context.Background(), "ns", "osd_set_flag", map[string]string{"flag": "noout"}, "")
	if err == nil || !strings.Contains(err.Error(), "connection material") {
		t.Fatalf("expected missing connection material error, got %v", err)
	}
}

// Material that is not usable (CephConnInfo.Ready) refuses the operation as
// not started before any client is built: the executor no longer asks the
// client whether its material is complete.
func TestExecuteAdminCommand_IncompleteMaterialIsNotStarted(t *testing.T) {
	deps := newTestDependencies()
	built := 0
	deps.clientFactory = func(ci CephConnInfo) CephClient {
		built++
		return newMockCephClient(ci)
	}
	info := readyConnInfo("rook-ceph")
	info.SecretKey = ""
	mgr := mgrWithConnInfoDeps(deps, info)
	_, _, err := adminFor(mgr).ExecuteBoundAdminCommand(context.Background(), "rook-ceph", "osd_set_flag", map[string]string{"flag": "noout"}, "")
	require.EqualError(t, err, `no Ceph connection material for namespace "rook-ceph"`)
	requireNotStarted(t, err)
	require.Zero(t, built, "incomplete material builds no client")
}

func TestExecuteAdminCommand_PgStateGate(t *testing.T) {
	deps := newTestDependencies()

	info := readyConnInfo("rook-ceph")
	mock := newMockCephClient(info)
	mock.monByPrefix["pg dump"] = []byte(`{"pg_stats":[{"pgid":"1.0","state":"peering"}]}`)
	deps.clientFactory = func(ci CephConnInfo) CephClient { return mock }

	mgr := mgrWithConnInfoDeps(deps, info)
	_, _, err := adminFor(mgr).ExecuteBoundAdminCommand(context.Background(), "rook-ceph", "pg_scrub", map[string]string{"pgid": "1.0"}, "")
	requireNotStarted(t, err)
	if !strings.Contains(err.Error(), "not active") || !strings.Contains(err.Error(), "peering") {
		t.Fatalf("expected a refusal naming the state, got %v", err)
	}
	for _, cmd := range mock.sentCommands() {
		if cmd["prefix"] == "pg scrub" {
			t.Fatalf("the scrub was sent to an inactive PG: %v", cmd)
		}
	}
}

func TestExecuteAdminCommand_RbdQoSSet(t *testing.T) {
	deps := newTestDependencies()

	info := readyConnInfo("rook-ceph")
	mock := newMockCephClient(info)
	deps.clientFactory = func(ci CephConnInfo) CephClient { return mock }

	mgr := mgrWithConnInfoDeps(deps, info)
	// Every allow-listed limit is accepted and echoed with its value.
	if got := len(cephcontract.RBDQoSKeys); got != 6 {
		t.Fatalf("the allow-list holds %d QoS keys, want the six documented", got)
	}
	for _, key := range cephcontract.RBDQoSKeys {
		out, _, err := adminFor(mgr).ExecuteBoundAdminCommand(context.Background(), "rook-ceph", "rbd_qos_set", map[string]string{
			"pool": "rbd",
			"key":  key,
			"val":  "5000",
		}, "")
		if err != nil {
			t.Fatalf("rbd_qos_set %s: %v", key, err)
		}
		if want := fmt.Sprintf(`{"key":%q,"val":"5000"}`, key); out != want {
			t.Fatalf("answer %s, want %s", out, want)
		}
	}

	// Any other key or value is refused before a connection is built.
	mock.mu.Lock()
	mock.connectCtx = nil
	mock.mu.Unlock()
	for _, tc := range []struct{ key, val, want string }{
		{"evil_key", "1", "not permitted"},
		{"", "1", "not permitted"},
		{"qos_iops_limit", "-1", "non-negative integer"},
		{"qos_iops_limit", "1.5", "non-negative integer"},
		{"qos_iops_limit", "abc", "non-negative integer"},
		{"qos_iops_limit", "", "non-negative integer"},
	} {
		_, _, err := adminFor(mgr).ExecuteBoundAdminCommand(context.Background(), "rook-ceph", "rbd_qos_set", map[string]string{"pool": "rbd", "key": tc.key, "val": tc.val}, "")
		requireNotStarted(t, err)
		if !strings.Contains(err.Error(), tc.want) {
			t.Fatalf("key %q val %q: got %v, want %q", tc.key, tc.val, err, tc.want)
		}
	}
	if _, connected := mock.connectDeadline(); connected {
		t.Fatal("a refused request built a connection")
	}
}

func TestRequireHelpers_Extra(t *testing.T) {
	if _, err := requireMgrModule(map[string]string{}); err == nil {
		t.Fatal("requireMgrModule missing")
	}
	if _, err := requireMgrModule(map[string]string{"module": "evil"}); err == nil {
		t.Fatal("requireMgrModule forbidden")
	}
	if mod, err := requireMgrModule(map[string]string{"module": "dashboard"}); err != nil || mod != "dashboard" {
		t.Fatalf("requireMgrModule valid: mod=%q err=%v", mod, err)
	}

	if _, err := requirePoolName(map[string]string{"pool": "bad pool"}); err == nil {
		t.Fatal("requirePoolName invalid chars")
	}
	if pool, err := requirePoolName(map[string]string{"pool": "rbd.pool"}); err != nil || pool != "rbd.pool" {
		t.Fatalf("requirePoolName valid: pool=%q err=%v", pool, err)
	}

	if _, err := requireOSDIDs(map[string]string{"ids": "bad"}); err == nil {
		t.Fatal("requireOSDIDs invalid")
	}
	if _, err := requirePGID(map[string]string{"pgid": "bad"}); err == nil {
		t.Fatal("requirePGID invalid")
	}
}

// Criterion 36 (ceph-admin-operations): the preflight queries answer in their
// body, not their return code. `osd ok-to-stop` answers rc -16 (EBUSY) WITH
// the JSON verdict when the answer is no; mapping that to an error would turn
// "stopping this OSD takes 112 PGs offline", the most useful thing a
// preflight can say, into "the command failed". Only a body that parses as
// JSON is a verdict: no body or a non-JSON one (a dead connection, a mon
// timeout) still errors, or an unreachable cluster would read as a clean
// verdict. Every other operation's non-zero return code is an error whatever
// its body.
func TestVerdictBodiesAtNonZeroRC(t *testing.T) {
	var verdictOps []string
	for op, spec := range adminOps {
		if spec.bodyIsVerdict {
			require.True(t, cephadmin.IsReadOnly(op), "%s: a verdict is a query", op)
			verdictOps = append(verdictOps, op)
		}
	}
	slices.Sort(verdictOps)
	require.Equal(t, []string{"osd_ok_to_stop", "osd_safe_to_destroy"}, verdictOps, "the operations whose body is the answer are pinned")

	const okToStop = `{"ok_to_stop":false,"num_ok_pgs":0,"num_not_ok_pgs":112}`
	const safeToDestroy = `{"safe_to_destroy":[],"active":[4],"missing_stats":[],"stored_pgs":[]}`
	run := func(t *testing.T, op string, args map[string]string, err error, body string) (string, error) {
		t.Helper()
		mock := newMockCephClient(readyConnInfo("rook-ceph"))
		cmd, buildErr := adminOps[op].build(args)
		require.NoError(t, buildErr)
		prefix := cmd["prefix"].(string)
		mock.monErrByPrefix[prefix] = err
		if body != "" {
			mock.monByPrefix[prefix] = []byte(body)
		}
		out, _, execErr := adminFor(managerFor(mock)).ExecuteBoundAdminCommand(context.Background(), "rook-ceph", op, args, "")
		return out, execErr
	}
	ids := map[string]string{"ids": "4"}
	for op, body := range map[string]string{"osd_ok_to_stop": okToStop, "osd_safe_to_destroy": safeToDestroy} {
		t.Run(op, func(t *testing.T) {
			out, err := run(t, op, ids, codedErr{code: -16}, body)
			require.NoError(t, err, "a non-zero return code carrying a JSON verdict is the answer")
			require.Equal(t, body, out)

			_, err = run(t, op, ids, codedErr{code: -16}, "Error EBUSY: unsafe to stop osd(s)")
			require.Error(t, err, "a body that is not JSON is no verdict")
			_, err = run(t, op, ids, errors.New("mon unreachable"), "")
			require.Error(t, err, "a failure without a body is no verdict")
			_, err = run(t, op, ids, codedErr{code: -110}, "")
			require.Error(t, err, "a timeout is no verdict")
		})
	}
	t.Run("any other operation", func(t *testing.T) {
		_, err := run(t, "osd_out", ids, codedErr{code: -16}, `{"ok":false}`)
		require.Error(t, err, "only a preflight query's body is its answer")
		_, err = run(t, "crash_ls", map[string]string{}, codedErr{code: -16}, `{"crashes":[]}`)
		require.Error(t, err, "a read that is not a preflight query keeps its return code")
	})
}
