// Native Ceph administrative commands executed against the RADOS cluster via
// librados mon commands; a monitor forwards those a manager module serves to
// the active manager. Unlike the read-only telemetry path in
// state_collector.go, these operations MUTATE cluster state, so every request
// is validated against a strict allow-list: only known operations with
// validated, well-typed parameters are ever forwarded to Ceph. Free-form
// command strings are never accepted.

package ceph

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/cephcontract"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/cephadmin"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/nodemaint"
)

// ConnInfoSource is where an executor or a collector reads a namespace's
// connection material: the CephConnManager in the agent.
type ConnInfoSource interface {
	GetConnInfo(namespace string) (CephConnInfo, bool)
}

// ClientFactory builds a Ceph client from a namespace's connection material:
// native.NewCephClientFromInfo in the agent. The go-ceph adapter lives in the
// native package, so this package and its tests build without CGO; the
// composition root wires the two together.
type ClientFactory func(CephConnInfo) CephAdminClient

// CollectNudges is the re-collect bus an admin operation uses after it
// changed Ceph: the CephConnManager in the agent.
type CollectNudges interface {
	// NotificationContext is the lifecycle owner of the namespace's delayed
	// re-collects: removing the namespace or stopping the manager ends it.
	NotificationContext(namespace string) context.Context
	// NotifyForContext nudges one re-collect of the namespace, unless the
	// owner ended.
	NotifyForContext(owner context.Context, namespace string)
	// SettleNudges nudges a re-collect at once and after each settle delay.
	SettleNudges(owner context.Context, namespace string)
}

// AdminExecutor runs the allow-listed admin operations (admin_ops.go) against
// the namespace's cluster, on a connection of its own per operation.
type AdminExecutor struct {
	material ConnInfoSource
	factory  ClientFactory
	nudges   CollectNudges
	epochs   *SnapshotEpochs
}

// NewAdminExecutor builds the executor. Every argument is required: an
// executor without a client factory would answer every operation with a
// connection-material error, hiding the wiring bug behind the Secret.
func NewAdminExecutor(material ConnInfoSource, factory ClientFactory, nudges CollectNudges, epochs *SnapshotEpochs) *AdminExecutor {
	if material == nil || factory == nil || nudges == nil || epochs == nil {
		panic("ceph: NewAdminExecutor needs its material, client factory, nudges and snapshot epochs")
	}
	return &AdminExecutor{material: material, factory: factory, nudges: nudges, epochs: epochs}
}

// ExecuteBoundAdminCommand validates the operation against the allow-list, builds
// the corresponding typed Ceph command and runs it against the RADOS connection
// for the given namespace. It returns the raw JSON output and the human-readable
// status line from Ceph. Validation errors are returned before any connection
// is attempted.
//
// An irreversible operation (cephadmin.IsIrreversible) additionally needs the
// FSID of the cluster the user reviewed: immediately before executing, the
// live FSID must equal it (guardIrreversible), and then the operation's
// precondition, if it has one, must hold (adminOp.precondition). Every failure
// before the operation's own Ceph command is sent is a *NotStartedError, so the
// caller can report mutation_not_started.
func (a *AdminExecutor) ExecuteBoundAdminCommand(ctx context.Context, namespace, operation string, args map[string]string, expectedFSID string) (jsonOutput string, status string, err error) {
	if namespace == "" {
		return "", "", cephcontract.NotStarted("namespace is required")
	}
	op, ok := adminOps[operation]
	if !ok {
		return "", "", cephcontract.NotStarted("operation not allowed: %q", operation)
	}

	ctx, finishAdmin := startCephSpan(ctx, "ceph.admin")
	defer func() { finishAdmin(err) }()

	// build validates the args (and, for command ops, produces the command map)
	// before any connection is attempted.
	cmd, err := op.build(args)
	if err != nil {
		return "", "", cephcontract.NotStarted("invalid arguments for %q: %w", operation, err)
	}
	// A read-only operation changes nothing: no re-collect follows it, and a
	// timeout of it is no unknown outcome.
	readOnly := cephadmin.IsReadOnly(operation)
	irreversible := cephadmin.IsIrreversible(operation)
	reviewedFSID, fsidOK := cephadmin.NormalizeFSID(expectedFSID)
	if irreversible && !fsidOK {
		return "", "", cephcontract.NotStarted("refusing %s: the request does not name the Ceph cluster it was reviewed against (expected FSID missing or malformed); nothing was executed", operation)
	}

	notificationCtx := a.nudges.NotificationContext(namespace)
	info, ok := a.material.GetConnInfo(namespace)
	if !ok || !info.Ready() {
		return "", "", cephcontract.NotStarted("no Ceph connection material for namespace %q", namespace)
	}
	client := a.factory(info)
	if client == nil {
		return "", "", cephcontract.NotStarted("no Ceph connection material for namespace %q", namespace)
	}
	// Cap the connect budget: the dispatcher's ctx carries the full ~3-minute
	// command deadline, and the dial waits on it — so without this an admin op
	// against an unreachable mon would block for ~180s. Admin commands
	// themselves are fast, so a 30s bound is ample.
	if connErr := connectAdminClient(ctx, client); connErr != nil {
		return "", "", cephcontract.NotStarted("connecting to Ceph: %w; nothing was executed", connErr)
	}
	defer func() { _ = client.Close(ctx) }()

	// The guard and the precondition run on the same connection, immediately
	// before the operation's own command: nothing is executed unless the
	// cluster and the precondition check out.
	if irreversible {
		if guardErr := guardIrreversible(ctx, client, operation, reviewedFSID); guardErr != nil {
			return "", "", guardErr
		}
	}
	if op.precondition != nil {
		if refusal := op.precondition(ctx, client, operation, cmd); refusal != nil {
			return "", "", refusal
		}
	}

	run := adminRun{namespace: namespace, operation: operation, op: op, cmd: cmd, readOnly: readOnly}
	// Client-level ops (e.g. librbd writes) run directly instead of dispatching a
	// mon command.
	if op.exec != nil {
		out, changed, execErr := a.runNative(ctx, client, run)
		// Every allow-listed op mutates cluster state. The fleet/health views the
		// UI reads are the persisted RADOS snapshot, refreshed only on the periodic
		// ceph scan — so without this a successful action (e.g. an MDS failover)
		// wouldn't surface until the next scan, looking like it did nothing. Nudge
		// the collector to re-scan this namespace now so the change reflects quickly.
		if changed {
			a.nudges.NotifyForContext(notificationCtx, namespace) //nolint:contextcheck // the owner is the namespace's lifecycle context, on purpose not the command's, which ends with the reply
		}
		return out, "", execErr
	}
	out, status, settled, err := a.runMonCommand(ctx, client, run)
	if settled {
		// The mutation succeeded, or may have: re-collect at once and as the
		// change settles. The owner was taken before the command ran, so a namespace torn down and
		// recreated meanwhile gets none of this operation's re-collects.
		a.nudges.SettleNudges(notificationCtx, namespace) //nolint:contextcheck // the owner is the namespace's lifecycle context, on purpose not the command's, which ends with the reply
	}
	return out, status, err
}

// adminRun is one admitted operation: what runNative and runMonCommand need
// beyond the connection.
type adminRun struct {
	namespace, operation string
	op                   adminOp
	cmd                  map[string]any
	readOnly             bool
}

// runNative runs a client-level operation (a librbd or multi-step native
// call). changed reports a mutation that succeeded or may have changed
// something, which owes a re-collect: a multi-step call that failed without
// not-started evidence may have done part of its work.
func (a *AdminExecutor) runNative(ctx context.Context, client CephAdminClient, run adminRun) (out string, changed bool, err error) {
	out, execErr := executeNativeAdmin(ctx, run.op, client, run.cmd)
	if run.op.changesSnapshots && !cephcontract.IsNotStarted(execErr) {
		a.epochs.Changed(run.namespace)
	}
	if execErr != nil {
		return out, !run.readOnly && !cephcontract.IsNotStarted(execErr), mapNativeAdminError(run.operation, run.readOnly, execErr)
	}
	return out, !run.readOnly, nil
}

// runMonCommand sends the operation's single mon or mgr command. settled
// reports a mutation that succeeded, or whose outcome is unknown, which owes a
// re-collect now and as the change settles: the answer to an unknown outcome
// tells the user to check the cluster's state, so that state must be fresh. A
// refusal and a read change nothing.
func (a *AdminExecutor) runMonCommand(ctx context.Context, client CephAdminClient, run adminRun) (out string, status string, settled bool, err error) {
	raw, status, err := executeCephAdminCommand(ctx, client, run.cmd)
	if err != nil {
		// See bodyIsVerdict: a parseable JSON body IS the answer, even at rc != 0.
		if run.op.bodyIsVerdict && json.Valid(raw) {
			return string(raw), status, false, nil
		}
		return string(raw), status, !run.readOnly && outcomeIsUnknown(err), mapCephCommandError(run.operation, run.readOnly, err, status)
	}
	return string(raw), status, !run.readOnly, nil
}

// InspectCephx runs cephx_inspect and nothing else: the health and cephx key
// inventory of the namespace's cluster, as a cephx.Inventory in JSON. It is
// mount maintenance's only Ceph access, so that component can run no other
// operation (docs/specs/ceph-admin-operations.md criterion 4).
func (a *AdminExecutor) InspectCephx(ctx context.Context, namespace string) (string, error) {
	out, _, err := a.ExecuteBoundAdminCommand(ctx, namespace, "cephx_inspect", nil, "")
	return out, err
}

// InspectNodeMaintenance runs node_maintenance_inspect and nothing else: the
// Ceph facts of one node's maintenance, as a nodemaint.CephFacts in JSON. It is
// node maintenance's only Ceph access, so that component can run no other
// operation.
func (a *AdminExecutor) InspectNodeMaintenance(ctx context.Context, namespace string, req nodemaint.InspectRequest) (string, error) {
	raw, err := json.Marshal(req)
	if err != nil {
		return "", cephcontract.NotStarted("encoding the inspection request: %w", err)
	}
	out, _, err := a.ExecuteBoundAdminCommand(ctx, namespace, nodemaint.InspectOperation, map[string]string{"request": string(raw)}, "")
	return out, err
}

func connectAdminClient(ctx context.Context, client CephAdminClient) error {
	connectCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	connectCtx, finish := startCephSpan(connectCtx, "ceph.connect")
	err := client.Connect(connectCtx)
	finish(err)
	return err
}

func executeNativeAdmin(ctx context.Context, operation adminOp, client CephAdminClient, command map[string]any) (string, error) {
	_, finish := startCephSpan(ctx, "ceph.native")
	out, err := operation.exec(ctx, client, command)
	finish(err)
	return out, err
}

// pgActive is the precondition of the PG scrubs and the repair: the monitor
// routes the command to the PG's primary OSD and it blocks until that OSD
// acks, so against a PG that is not active+clean it just hangs until the
// librados mon-op timeout fires (ret=-110). The PG's state is read from the
// mgr-cached pgmap first, and an inactive PG is refused early with a clear
// reason instead of making the user wait for the timeout. A state that cannot
// be read lets the command run: this is a fast fail, not a gate.
func pgActive(ctx context.Context, client CephReader, operation string, cmd map[string]any) error {
	pgid, _ := cmd["pgid"].(string)
	if state := pgInactiveState(ctx, client, pgid); state != "" {
		return cephcontract.NotStarted("PG %s is not active (state %q): %s needs the PG active+clean; its primary OSD cannot service the request while the PG is peering, down, or incomplete — resolve the PG/OSD health first; nothing was executed", pgid, state, operation)
	}
	return nil
}

// executeCephAdminCommand sends an operation's own command, under its own
// span.
func executeCephAdminCommand(ctx context.Context, client CephAdminClient, cmd map[string]any) ([]byte, string, error) {
	_, finish := startCephSpan(ctx, "ceph.command")
	out, status, err := cephAdminCommand(ctx, client, cmd)
	finish(err)
	return out, status, err
}

// pgInactiveState returns the PG's state string when it is known to the cluster
// and NOT active; it returns "" when the PG is active, unknown, or its state
// can't be determined. It reads the mgr-cached pgmap (`pg dump pgs_brief`),
// which responds even when an OSD is down — so the pre-check never inherits the
// same hang it exists to prevent. On any uncertainty it returns "" so the real
// command still runs (the timeout mapping below is the backstop); this stays a
// fast-fail optimisation, not a hard gate that could wrongly block on pgmap
// format drift across Ceph versions.
// ponytail: pulls the whole pgs_brief list; fine for a rare manual action, swap
// to a per-PG query if this ever runs hot on very large clusters.
func pgInactiveState(ctx context.Context, client CephReader, pgid string) string {
	out, _, err := cephCommand(ctx, client, map[string]any{"prefix": "pg dump", "dumpcontents": []string{"pgs_brief"}})
	if err != nil {
		return ""
	}
	type pgBrief struct {
		PGID  string `json:"pgid"`
		State string `json:"state"`
	}
	// Newer Ceph wraps the array in {"pg_stats":[...]}; older emits a bare array.
	var wrapped struct {
		PgStats []pgBrief `json:"pg_stats"`
	}
	var briefs []pgBrief
	if json.Unmarshal(out, &wrapped) == nil && len(wrapped.PgStats) > 0 {
		briefs = wrapped.PgStats
	} else if err := json.Unmarshal(out, &briefs); err != nil {
		return ""
	}
	for _, b := range briefs {
		if b.PGID == pgid {
			tokens := strings.Split(b.State, "+")
			if slices.Contains(tokens, "active") && !slices.Contains(tokens, "stale") {
				return ""
			}
			return b.State
		}
	}
	return ""
}

// mapCephCommandError turns a raw librados mon command failure into a
// user-facing message. A timeout (error code -ETIMEDOUT) means the monitor got
// no reply within the op timeout — almost always the target's primary OSD being
// down/overloaded or the PG/pool not active+clean — so say that instead of
// surfacing the opaque RADOS code.
//
// For a mutating operation a timeout or a cancellation leaves the outcome
// unknown: the monitor may have applied the command and only the reply was
// lost. The message must not invite a blind repeat, so it tells the operator to
// verify the cluster state first. Only read-only queries suggest trying again.
// A command the client never sent (*NotStartedError) is reported as such, and
// so is one Ceph refused before dispatching it (refusedBeforeDispatch). Only
// single mon or mgr commands come here; a native multi-step operation is
// classified by mapNativeAdminError.
func mapCephCommandError(operation string, readOnly bool, err error, status string) error {
	if cephcontract.IsNotStarted(err) {
		return cephcontract.NotStarted("ceph %q was not sent: %w; nothing was executed", operation, err)
	}
	if !readOnly && !isTimeout(err) && errors.Is(err, context.Canceled) {
		return outcomeUnknown(operation, "was cancelled before the Ceph monitor replied", err)
	}
	if isTimeout(err) {
		if readOnly {
			// A read that timed out ran; its cause stays text, as in outcomeUnknown.
			return fmt.Errorf("%s timed out: the Ceph monitor returned no reply within the operation timeout — the target's primary OSD may be down or overloaded, or the PG/pool may not be active+clean. Check OSD/PG health and retry (%v)", operation, err) //nolint:errorlint // see above
		}
		return outcomeUnknown(operation, "timed out: the Ceph monitor returned no reply within the operation timeout (the target's primary OSD may be down or overloaded, or the PG/pool may not be active+clean)", err)
	}
	if refusedBeforeDispatch(err, status) {
		return cephcontract.NotStarted("ceph refused %q before running it: %w (%s); nothing was executed", operation, err, strings.TrimSpace(status))
	}
	if s := strings.TrimSpace(status); s != "" {
		return fmt.Errorf("ceph %q failed: %w (%s)", operation, err, s)
	}
	return fmt.Errorf("ceph %q failed: %w", operation, err)
}

// outcomeIsUnknown reports whether a mutation's single command may have run
// although it failed: it was sent, and what ended it was a timeout or a
// cancellation, not Ceph's answer.
func outcomeIsUnknown(err error) bool {
	return !cephcontract.IsNotStarted(err) && (isTimeout(err) || errors.Is(err, context.Canceled))
}

// refusedBeforeDispatch reads the two refusals Ceph gives a single mon or mgr
// command before running it: the monitor and the manager check the client's
// caps before they dispatch a command (-EACCES "access denied"), and the
// monitor refuses to forward a manager command when its proxy queue is full
// (-EAGAIN "hit limit on proxied mgr commands"). Only the error code, and for
// EAGAIN that status line, decide; any other EAGAIN is a command that ran and
// refused.
func refusedBeforeDispatch(err error, status string) bool {
	code, ok := cephcontract.ErrorCode(err)
	switch {
	case !ok:
		return false
	case code == -cephcontract.ErrnoEACCES:
		return true
	case code == -cephcontract.ErrnoEAGAIN:
		return strings.Contains(status, "hit limit on proxied mgr commands")
	}
	return false
}

// isTimeout reads only the error's code (-ETIMEDOUT, librados' op timeout)
// or a Go deadline. Matching "-110" or "timed out" in the text misread any
// error that merely mentions them (a pool or daemon name, a mon status line).
func isTimeout(err error) bool {
	if errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	return cephcontract.HasErrno(err, cephcontract.ErrnoETIMEDOUT)
}
