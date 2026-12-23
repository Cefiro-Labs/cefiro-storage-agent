package commandstream

import (
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kube"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/scraper"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/agentwire"
	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/cephx"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/nodemaint"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/telemetryexport"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sync"
	"testing"
	"testing/synctest"
	"time"
	"unicode/utf8"

	"github.com/stretchr/testify/require"
	k8serrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"
)

// Properties of docs/specs/agent-mutation-lifecycle.md (agent side).

// The API gives up before the agent abandons a handler, so an abandoned
// handler is reported to the user as an unknown outcome.
func TestHandlerTimeoutExceedsAPIWait(t *testing.T) {
	require.Greater(t, commandExecTimeout, agentwire.MaxCommandWait)
	require.Greater(t, commandExecTimeout, agentwire.DefaultCommandWait)
}

type spyCall struct {
	method string
	// args is the call with its arguments, so two commands can be compared
	// by exactly what they sent.
	args string
	// write is true when the call can change the cluster.
	write bool
	// rejected is true when the spy answered with an explicit Kubernetes
	// rejection of a single-object write, which proves that write had no effect.
	rejected bool
	// compound is true for operations with preparatory writes (force delete).
	compound bool
}

// Outcomes of a spied write beyond success, explicit rejections (1-4) and
// uncertain errors (5-7).
const (
	// outcomeNotStarted: the resource manager refused before sending any
	// write (an unknown kind, a missing namespace, a manifest whose
	// pre-flight sent only dry-run requests). Nothing reached the cluster.
	outcomeNotStarted = 8
	// outcomeUnsupportedMediaType: the apiserver refused the request (415).
	outcomeUnsupportedMediaType = 9
	// outcomeAfterMigration: a manifest's pre-flight failed after migrating
	// the agent's own ownership, a write; a single-object write fails
	// uncertainly.
	outcomeAfterMigration = 10
	spyOutcomes           = 11
)

// effectSpy is the package's one resource-manager and Ceph executor fake. It
// records every call that reaches the cluster or Ceph, with its arguments,
// and the reads a write command makes (lists, existence checks, dry runs).
// Its outcome selects how write calls answer; a write on the object named
// conflict answers a Kubernetes conflict instead. Reads always succeed;
// ResourceExists answers present when set, and the outcome's parity
// otherwise.
type effectSpy struct {
	mu       sync.Mutex
	calls    []spyCall
	outcome  uint8
	conflict string
	patchErr error // when set, the error PatchResource answers with, before the outcome table
	present  func(name string) bool
	enter    chan struct{}
	release  chan struct{}
}

func (s *effectSpy) writeErr(method, name string, compound bool, format string, args ...any) error {
	if s.enter != nil {
		s.enter <- struct{}{}
		<-s.release // Wedged: ignores its context, like a blocking RADOS call.
	}
	gr := schema.GroupResource{Resource: "pods"}
	var err error
	rejected := false
	switch outcome := s.outcome % spyOutcomes; {
	case s.conflict != "" && name == s.conflict:
		err, rejected = k8serrors.NewConflict(gr, name, errors.New("changed")), true
	case outcome == outcomeNotStarted:
		// No request was sent: the call is not a write at all.
		return kube.NotStarted(errors.New("refused before any request"))
	case outcome == outcomeUnsupportedMediaType:
		err, rejected = k8serrors.NewGenericServerResponse(415, "patch", gr, "x", "unsupported media type", 0, false), true
	case outcome == outcomeAfterMigration:
		err = errors.New("pre-flight validation failed after an ownership migration")
	case outcome == 1:
		err, rejected = k8serrors.NewForbidden(gr, "x", errors.New("denied")), true
	case outcome == 2:
		err, rejected = k8serrors.NewConflict(gr, "x", errors.New("changed")), true
	case outcome == 3:
		err, rejected = k8serrors.NewNotFound(gr, "x"), true
	case outcome == 4:
		err, rejected = k8serrors.NewInvalid(schema.GroupKind{Kind: "Pod"}, "x", nil), true
	case outcome == 5:
		err = k8serrors.NewTimeoutError("unknown result", 1)
	case outcome == 6:
		err = errors.New("connection reset after request was sent")
	case outcome == 7:
		err = k8serrors.NewInternalError(errors.New("etcd"))
	}
	s.record(spyCall{method: method, args: fmt.Sprintf(format, args...), write: true, rejected: rejected, compound: compound})
	return err
}

func (s *effectSpy) record(call spyCall) {
	s.mu.Lock()
	s.calls = append(s.calls, call)
	s.mu.Unlock()
}

// read records a read a write command makes.
func (s *effectSpy) read(method, format string, args ...any) {
	s.record(spyCall{method: method, args: fmt.Sprintf(format, args...)})
}

func (s *effectSpy) effect(method string) {
	s.record(spyCall{method: method, args: method, write: true})
}

func (s *effectSpy) snapshot() []spyCall {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]spyCall(nil), s.calls...)
}

// sent is every recorded call with its arguments, in order.
func (s *effectSpy) sent() []string {
	var out []string
	for _, call := range s.snapshot() {
		out = append(out, call.args)
	}
	return out
}

func (s *effectSpy) ListResources(_ context.Context, gvk schema.GroupVersionKind, opts kube.ListOptions) (*unstructured.UnstructuredList, error) {
	s.read("ListResources", "list %v %s continue=%s", gvk, opts.Namespace, opts.Continue)
	return &unstructured.UnstructuredList{}, nil
}
func (s *effectSpy) WatchResources(context.Context, schema.GroupVersionKind, kube.ListOptions) (watch.Interface, error) {
	return watch.NewEmptyWatch(), nil
}
func (s *effectSpy) ApplyManifest(_ context.Context, manifest []byte) ([]kube.AppliedResource, error) {
	return nil, s.writeErr("ApplyManifest", "", true, "apply %q", manifest)
}
func (s *effectSpy) CreateManifest(_ context.Context, manifest []byte) ([]kube.AppliedResource, error) {
	return nil, s.writeErr("CreateManifest", "", true, "create %q", manifest)
}
func (s *effectSpy) ApplyEditorManifest(_ context.Context, manifest []byte) ([]kube.AppliedResource, error) {
	return nil, s.writeErr("ApplyEditorManifest", "", true, "editor apply %q", manifest)
}
func (s *effectSpy) DeleteResource(_ context.Context, gvk schema.GroupVersionKind, namespace, name string) error {
	return s.writeErr("DeleteResource", name, false, "delete %v %s/%s", gvk, namespace, name)
}
func (s *effectSpy) DeleteResourceIfUID(_ context.Context, gvk schema.GroupVersionKind, namespace, name, uid, version string, force bool) error {
	return s.writeErr("DeleteResourceIfUID", name, force, "delete-if-uid %v %s/%s uid=%s rv=%s force=%v", gvk, namespace, name, uid, version, force)
}
func (s *effectSpy) PatchResource(_ context.Context, gvk schema.GroupVersionKind, namespace, name string, data []byte, patchType types.PatchType) (*unstructured.Unstructured, error) {
	if s.patchErr != nil {
		s.record(spyCall{method: "PatchResource", args: fmt.Sprintf("patch %v %s/%s %s %s", gvk, namespace, name, patchType, data), write: true, rejected: true})
		return nil, s.patchErr
	}
	if err := s.writeErr("PatchResource", name, false, "patch %v %s/%s %s %s", gvk, namespace, name, patchType, data); err != nil {
		return nil, err
	}
	return &unstructured.Unstructured{Object: map[string]any{"kind": gvk.Kind, "metadata": map[string]any{"name": name}}}, nil
}
func (s *effectSpy) PatchEditorResource(_ context.Context, gvk schema.GroupVersionKind, namespace, name string, data []byte, patchType types.PatchType, dryRun bool) (*unstructured.Unstructured, error) {
	const format = "editor patch dry-run=%v %v %s/%s %s %s"
	if dryRun {
		s.read("PatchEditorResource", format, dryRun, gvk, namespace, name, patchType, data)
	} else if err := s.writeErr("PatchEditorResource", name, false, format, dryRun, gvk, namespace, name, patchType, data); err != nil {
		return nil, err
	}
	return &unstructured.Unstructured{Object: map[string]any{"kind": gvk.Kind, "metadata": map[string]any{"name": name}}}, nil
}
func (s *effectSpy) PatchResourceDryRun(_ context.Context, gvk schema.GroupVersionKind, namespace, name string, data []byte, patchType types.PatchType) (*unstructured.Unstructured, error) {
	s.read("PatchResourceDryRun", "dry-run patch %v %s/%s %s %s", gvk, namespace, name, patchType, data)
	return &unstructured.Unstructured{Object: map[string]any{"kind": gvk.Kind, "metadata": map[string]any{"name": name}}}, nil
}
func (s *effectSpy) ResourceExists(_ context.Context, gvk schema.GroupVersionKind, namespace, name string) (bool, error) {
	s.read("ResourceExists", "exists %v %s/%s", gvk, namespace, name)
	if s.present != nil {
		return s.present(name), nil
	}
	return s.outcome%2 == 0, nil
}
func (s *effectSpy) GetPodLogs(context.Context, string, string, kube.PodLogOptions) (string, bool, error) {
	return "", false, nil
}

var _ kube.CommandResourceManager = (*effectSpy)(nil)

// Ceph, mount maintenance and scrape configuration have no single-write
// rejection evidence: any call counts as an effect.
func (s *effectSpy) ExecuteBoundAdminCommand(context.Context, string, string, map[string]string, string) (string, string, error) {
	s.effect("ExecuteBoundAdminCommand")
	return "{}", "ok", nil
}

// The RGW executor is one more Ceph-class effect: any call counts.
func (s *effectSpy) RGWExecute(string) (string, string, error) {
	s.effect("RGWAdminExecute")
	return "{}", "", nil
}
func (s *effectSpy) Execute(context.Context, *v1.CephxMountMaintenanceRequest) (*cephx.MountMaintenance, error) {
	s.effect("MountMaintenance")
	return &cephx.MountMaintenance{}, nil
}

// nodeMaintenanceSpy is the node-maintenance executor over the same spy: any
// call counts as an effect.
type nodeMaintenanceSpy struct{ spy *effectSpy }

func (s nodeMaintenanceSpy) Execute(context.Context, *v1.NodeMaintenanceRequest) (*nodemaint.Status, error) {
	s.spy.effect("NodeMaintenance")
	return &nodemaint.Status{}, nil
}

// mirrorPeeringSpy is the mirror-peering executor over the same spy: any call
// counts as an effect.
type mirrorPeeringSpy struct{ spy *effectSpy }

func (s mirrorPeeringSpy) Execute(context.Context, *v1.MirrorPeeringRequest) *v1.MirrorPeeringResponse {
	s.spy.effect("MirrorPeering")
	return &v1.MirrorPeeringResponse{JsonOutput: "{}"}
}

// mirrorFailoverSpy is the mirror-failover executor over the same spy: any call
// counts as an effect.
type mirrorFailoverSpy struct{ spy *effectSpy }

func (s mirrorFailoverSpy) Execute(context.Context, *v1.MirrorFailoverRequest) *v1.MirrorFailoverResponse {
	s.spy.effect("MirrorFailover")
	return &v1.MirrorFailoverResponse{JsonOutput: "{}"}
}

type scrapeSpy struct {
	scraper.ManagerInterface
	spy *effectSpy
}

func (s scrapeSpy) ApplyConfig(context.Context, string) error {
	s.spy.effect("ApplyConfig")
	return nil
}

var _ kube.CommandResourceManager = (*effectSpy)(nil)

// spyDispatcher runs every command against spy without the management-policy
// gate, so a handler's effects are observed directly; a test of the policy
// turns the gate back on (d.policy.require = true).
func spyDispatcher(ctx context.Context, spy *effectSpy) *CommandDispatcher {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	d := withoutPolicyGate(NewCommandDispatcher(logger, spy, scrapeSpy{spy: spy}, spy, newRunContext(ctx)))
	d.mountMaintenance = spy
	d.nodeMaintenance = nodeMaintenanceSpy{spy: spy}
	d.mirrorPeering = mirrorPeeringSpy{spy: spy}
	d.mirrorFailover = mirrorFailoverSpy{spy: spy}
	d.rgwAdmin = spyRGW{spy: spy}
	d.telemetryExport = exportSpy{spy: spy}
	return d
}

// exportSpy is the exporter: applying a document is its one effect.
type exportSpy struct{ spy *effectSpy }

func (s exportSpy) Apply(doc telemetryexport.Document, _ string) (telemetryexport.Status, error) {
	s.spy.effect("TelemetryExportApply")
	return telemetryexport.Status{Protocol: telemetryexport.Capability, Revision: doc.Revision()}, nil
}

func (s exportSpy) Status() telemetryexport.Status {
	return telemetryexport.Status{Protocol: telemetryexport.Capability}
}

func spyProcessor(ctx context.Context, spy *effectSpy) (*CommandProcessor, chan outgoingResult) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	cp := NewCommandProcessor(logger, nil, spyDispatcher(ctx, spy), newRunContext(ctx), commandQueues{})
	results := make(chan outgoingResult, 4)
	cp.commandChan, cp.resultChan = nil, results
	return cp, results
}

func fuzzCommand(selector uint8, kind, name, namespace, group, patchType, patchData string, force, dryRun bool) *v1.Command {
	del := &v1.DeleteResourceRequest{Group: group, ApiVersion: "v1", Kind: kind, Namespace: namespace, Name: name, Force: force}
	upd := &v1.UpdateResourceRequest{Group: group, ApiVersion: "v1", Kind: kind, Namespace: namespace, Name: name, PatchType: patchType, PatchData: patchData, DryRun: dryRun}
	apply := &v1.ApplyYamlRequest{Yaml: patchData}
	cmd := &v1.Command{Id: "fuzz-command"}
	switch selector % 14 {
	case 0:
		cmd.Payload = &v1.Command_GenericDeleteResourceRequest{GenericDeleteResourceRequest: del}
	case 1:
		cmd.Payload = &v1.Command_DeleteResourceRequest{DeleteResourceRequest: del}
	case 2:
		cmd.Payload = &v1.Command_DeleteResourceIfUidRequest{DeleteResourceIfUidRequest: &v1.GuardedDeleteResourceRequest{Resource: del, ExpectedUid: patchType, ExpectedResourceVersion: patchData}}
	case 3:
		cmd.Payload = &v1.Command_GenericUpdateResourceRequest{GenericUpdateResourceRequest: upd}
	case 4:
		cmd.Payload = &v1.Command_UpdateResourceRequest{UpdateResourceRequest: upd}
	case 5:
		cmd.Payload = &v1.Command_RestartResourceRequest{RestartResourceRequest: &v1.RestartResourceRequest{Group: group, ApiVersion: "v1", Kind: kind, Namespace: namespace, Name: name}}
	case 6:
		cmd.Payload = &v1.Command_GenericApplyYamlRequest{GenericApplyYamlRequest: apply}
	case 7:
		cmd.Payload = &v1.Command_ApplyYamlRequest{ApplyYamlRequest: apply}
	case 8:
		cmd.Payload = &v1.Command_CreateYamlRequest{CreateYamlRequest: apply}
	case 9:
		cmd.Payload = &v1.Command_CephAdminCommandRequest{CephAdminCommandRequest: &v1.CephAdminCommandRequest{Namespace: namespace, Operation: name, Args: map[string]string{kind: patchData}}}
	case 10:
		cmd.Payload = &v1.Command_CephxMountMaintenanceRequest{CephxMountMaintenanceRequest: &v1.CephxMountMaintenanceRequest{Action: name}}
	case 11:
		cmd.Payload = &v1.Command_SetScrapeConfigRequest{SetScrapeConfigRequest: &v1.SetScrapeConfigRequest{YamlConfig: patchData}}
	case 12:
		cmd.Payload = &v1.Command_GenericDeleteResourceRequest{}
	default:
		cmd.Payload = &v1.Command_GenericUpdateResourceRequest{}
	}
	return cmd
}

// For every command and every cluster answer: when the agent reports
// mutation_not_started, nothing with an effect ran. The only write allowed is
// a single-object write that Kubernetes explicitly rejected.
func FuzzMutationNotStartedMeansNoEffectiveWrite(f *testing.F) {
	for selector := uint8(0); selector < 14; selector++ {
		for outcome := uint8(0); outcome < spyOutcomes; outcome++ {
			f.Add(selector, outcome, "Pod", "pod", "ns", "", "merge", `{"metadata":{"labels":{"a":"b"}}}`, false, false)
		}
	}
	f.Add(uint8(2), uint8(1), "Pod", "pod", "ns", "", "uid", "7", true, false)
	f.Add(uint8(4), uint8(1), "Pod", "pod", "ns", "", "json", `[]`, false, true)
	f.Add(uint8(5), uint8(2), "Deployment", "api", "ns", "apps", "", "", false, false)
	f.Add(uint8(0), uint8(1), "PersistentVolumeClaim", "data", "ns", "", "", "", true, false)
	f.Add(uint8(9), uint8(0), "flag", "osd_set_flag", "rook", "", "", "noout", false, false)
	f.Fuzz(func(t *testing.T, selector, outcome uint8, kind, name, namespace, group, patchType, patchData string, force, dryRun bool) {
		for _, s := range []string{kind, name, namespace, group, patchType, patchData} {
			if !utf8.ValidString(s) {
				t.Skip("covered by TestLedgerFailuresNeverClaimMutationNotStarted")
			}
		}
		spy := &effectSpy{outcome: outcome}
		cp, results := spyProcessor(context.Background(), spy)
		cmd := fuzzCommand(selector, kind, name, namespace, group, patchType, patchData, force, dryRun)
		cp.processCommand(cmd)
		require.Len(t, results, 1, "every command gets exactly one result")
		result := (<-results).result
		require.Equal(t, cmd.Id, result.CommandId)
		if !result.MutationNotStarted {
			return
		}
		writes := 0
		for _, call := range spy.snapshot() {
			if !call.write {
				continue
			}
			writes++
			require.Falsef(t, call.compound, "%s has preparatory writes but the result claims nothing started", call.method)
			require.Truef(t, call.rejected, "%s may have changed the cluster but the result claims nothing started", call.method)
		}
		require.LessOrEqual(t, writes, 1, "more than one write cannot be proven ineffective")
		if result.GetErrorResponse() != nil {
			// Criterion 50: a flagged ErrorResponse comes only before any
			// write request; a refused write answers in its own response.
			require.Zero(t, writes, "a flagged ErrorResponse after a write call")
		}
	})
}

// A handler still running at the 3m bound is abandoned. It may still be
// running its write, so the abandonment result never claims that the mutation
// did not start (criterion 17).
func TestAbandonedHandlerNeverClaimsMutationNotStarted(t *testing.T) {
	for _, cmd := range []*v1.Command{
		fuzzCommand(0, "Pod", "pod", "ns", "", "", "", false, false),
		fuzzCommand(3, "Pod", "pod", "ns", "", "merge", `{"metadata":{"labels":{"a":"b"}}}`, false, false),
		fuzzCommand(5, "Deployment", "api", "ns", "apps", "", "", false, false),
	} {
		t.Run(fmt.Sprintf("%T", cmd.Payload), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				// The wedged write answers with a Kubernetes rejection once released:
				// evidence that arrives after abandonment must not be reported.
				spy := &effectSpy{outcome: 1, enter: make(chan struct{}), release: make(chan struct{})}
				d := spyDispatcher(context.Background(), spy)
				start := time.Now()
				done := make(chan *v1.CommandResult, 1)
				go func() { done <- d.Dispatch(cmd) }()
				<-spy.enter
				result := <-done
				close(spy.release)
				require.Equal(t, 3*time.Minute, time.Since(start), "abandoned at the 3m handler bound")
				require.Equal(t, cmd.Id, result.CommandId)
				require.Contains(t, result.GetErrorResponse().GetError(), "abandoned")
				require.False(t, result.MutationNotStarted)
			})
		})
	}
}

// Ledger refusals say the outcome needs reconciliation or that this delivery
// did not run; none of them is evidence that the command never ran.
func TestLedgerFailuresNeverClaimMutationNotStarted(t *testing.T) {
	deleteCmd := func(id, name string) *v1.Command {
		return &v1.Command{Id: id, Payload: &v1.Command_GenericDeleteResourceRequest{GenericDeleteResourceRequest: &v1.DeleteResourceRequest{ApiVersion: "v1", Kind: "Pod", Namespace: "ns", Name: name}}}
	}
	for _, tc := range []struct {
		name    string
		prepare func(t *testing.T, cp *CommandProcessor, spy *effectSpy) *v1.Command
		message string
	}{
		{"missing command ID", func(*testing.T, *CommandProcessor, *effectSpy) *v1.Command { return deleteCmd("", "pod") }, "requires a command ID"},
		{"payload cannot be fingerprinted", func(*testing.T, *CommandProcessor, *effectSpy) *v1.Command { return deleteCmd("id", "\xff") }, "cannot be fingerprinted"},
		{"ID reused with a different payload", func(_ *testing.T, cp *CommandProcessor, _ *effectSpy) *v1.Command {
			cp.processCommand(deleteCmd("id", "first"))
			<-cp.resultChan
			return deleteCmd("id", "second")
		}, "different payload"},
		{"ledger capacity exhausted", func(_ *testing.T, cp *CommandProcessor, _ *effectSpy) *v1.Command {
			for i := 0; i < 4096; i++ {
				cp.ledger.reserve(cp.run.get(), fmt.Sprint("pending-", i), [32]byte{}, func() {})
			}
			return deleteCmd("id", "pod")
		}, "capacity exhausted"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			spy := &effectSpy{outcome: 1} // Any write that does run is rejected.
			cp, results := spyProcessor(context.Background(), spy)
			cmd := tc.prepare(t, cp, spy)
			cp.processCommand(cmd)
			require.LessOrEqual(t, len(spy.snapshot()), 1, "at most one (rejected) write ran")
			require.Len(t, results, 1, "the API must get an answer instead of waiting out its timeout")
			result := (<-results).result
			require.Equal(t, cmd.Id, result.CommandId)
			require.Contains(t, result.GetErrorResponse().GetError(), tc.message)
			require.False(t, result.MutationNotStarted)
		})
	}
}

// The policy revision on the agent only moves forward, and a command carrying
// an older revision is refused once a newer one has been seen.
func FuzzPolicyRevisionOnlyMovesForward(f *testing.F) {
	f.Add([]byte{3, 0, 1, 0, 5, 1, 2, 0, 5, 0, 0, 3})
	f.Add([]byte{0, 0, 200, 2, 1, 0})
	f.Add([]byte{7, 1, 7, 0, 6, 0})
	f.Fuzz(func(t *testing.T, steps []byte) {
		modes := []string{"imperative", "gitops", "advanced", "bogus"}
		d := NewCommandDispatcher(slog.New(slog.NewTextHandler(io.Discard, nil)), nil, nil, nil, newRunContext(context.Background()))
		var highest int64
		for i := 0; i+1 < len(steps); i += 2 {
			revision := int64(steps[i]) - 2 // Includes zero and negative revisions.
			mode := modes[int(steps[i+1])%len(modes)]
			var payload v1.Command
			payload.Payload = &v1.Command_PingRequest{PingRequest: &v1.PingRequest{}}
			if steps[i+1]&4 != 0 {
				payload.Payload = &v1.Command_ApplyYamlRequest{ApplyYamlRequest: &v1.ApplyYamlRequest{}}
			}
			payload.PolicyRevision, payload.ManagementMode = revision, mode
			before := d.policy.revision
			release, err := d.policy.begin(t.Context(), &payload, &handlerState{})
			if err == nil {
				release()
			}
			require.GreaterOrEqual(t, d.policy.revision, before, "policy revision moved backwards")
			highest = max(highest, revision)
			require.LessOrEqual(t, d.policy.revision, highest, "policy revision invented")
			if revision > 0 && revision < d.policy.revision {
				require.ErrorContains(t, err, "stale", "an older revision was admitted")
			}
		}
	})
}

// ConfirmKindAbsent: this fake has no CRD read, so it never confirms an absence.
func (s *effectSpy) ConfirmKindAbsent(_ context.Context, gvk schema.GroupVersionKind) error {
	return fmt.Errorf("fake reader cannot confirm %s is absent", gvk.Kind)
}

type spyRGW struct{ spy *effectSpy }

func (r spyRGW) Execute(_ context.Context, _, op string, _ map[string]string) (string, string, error) {
	return r.spy.RGWExecute(op)
}
