package commandstream

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/resourcepolicy"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metrics/metricstest"
)

// Generic writes v2 (docs/specs/kubernetes-writes.md, criteria 44, 47, 48):
// a legacy write and its generic form run the same handler with the same
// Kubernetes calls and the same result.

// writeTableSpy answers the legacy write table: the object named "conflict"
// conflicts, and only "terminating" is still present after a delete.
func writeTableSpy() *effectSpy {
	return &effectSpy{conflict: "conflict", present: func(name string) bool { return name == "terminating" }}
}

func legacyWriteTable() map[string]*v1.Command {
	guarded := func(resource *v1.DeleteResourceRequest, uid, version string) *v1.Command {
		return &v1.Command{Payload: &v1.Command_DeleteResourceIfUidRequest{DeleteResourceIfUidRequest: &v1.GuardedDeleteResourceRequest{Resource: resource, ExpectedUid: uid, ExpectedResourceVersion: version}}}
	}
	patch := func(group, kind, namespace, name, patchType, data string, dryRun bool) *v1.Command {
		return &v1.Command{Payload: &v1.Command_UpdateResourceRequest{UpdateResourceRequest: &v1.UpdateResourceRequest{
			Group: group, ApiVersion: "v1", Kind: kind, Namespace: namespace, Name: name, PatchType: patchType, PatchData: data, DryRun: dryRun}}}
	}
	return map[string]*v1.Command{
		"operator bundle apply": {Payload: &v1.Command_ApplyYamlRequest{ApplyYamlRequest: &v1.ApplyYamlRequest{Yaml: "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: c\n  namespace: rook-ceph\n"}}},
		"pool create":           {Payload: &v1.Command_CreateYamlRequest{CreateYamlRequest: &v1.ApplyYamlRequest{Yaml: "apiVersion: ceph.rook.io/v1\nkind: CephBlockPool\nmetadata:\n  name: p\n  namespace: rook-ceph\n"}}},
		"cluster patch":         patch("ceph.rook.io", "CephCluster", "rook-ceph", "c", "merge", `{"spec":{}}`, false),
		"patch preview":         patch("", "ConfigMap", "rook-ceph", "c", "merge", `{"data":{}}`, true),
		"pv finalizer recovery": patch("", "PersistentVolume", "", "pv", "json", `[{"op":"remove","path":"/metadata/finalizers"}]`, false),
		"patch conflict":        patch("", "PersistentVolumeClaim", "apps", "conflict", "merge", `{}`, false),
		"pv delete":             {Payload: &v1.Command_DeleteResourceRequest{DeleteResourceRequest: &v1.DeleteResourceRequest{ApiVersion: "v1", Kind: "PersistentVolume", Name: "pv"}}},
		"pv delete terminating": {Payload: &v1.Command_DeleteResourceRequest{DeleteResourceRequest: &v1.DeleteResourceRequest{ApiVersion: "v1", Kind: "PersistentVolume", Name: "terminating"}}},
		"guarded pool delete":   guarded(&v1.DeleteResourceRequest{Group: "ceph.rook.io", ApiVersion: "v1", Kind: "CephBlockPool", Namespace: "rook-ceph", Name: "p"}, "uid", ""),
		"guarded replaced":      guarded(&v1.DeleteResourceRequest{ApiVersion: "v1", Kind: "PersistentVolumeClaim", Namespace: "apps", Name: "conflict"}, "uid", ""),
		"forced pod delete":     guarded(&v1.DeleteResourceRequest{ApiVersion: "v1", Kind: "Pod", Namespace: "apps", Name: "p", Force: true}, "uid", "42"),
		"refused: pv forced":    {Payload: &v1.Command_DeleteResourceRequest{DeleteResourceRequest: &v1.DeleteResourceRequest{ApiVersion: "v1", Kind: "PersistentVolume", Name: "pv", Force: true}}},
		"refused: namespace":    guarded(&v1.DeleteResourceRequest{ApiVersion: "v1", Kind: "Namespace", Name: "rook-ceph"}, "uid", ""),
		"refused: secret apply": {Payload: &v1.Command_ApplyYamlRequest{ApplyYamlRequest: &v1.ApplyYamlRequest{Yaml: "apiVersion: v1\nkind: Secret\nmetadata:\n  name: s\n  namespace: apps\n"}}},
		"refused: own ns patch": patch("", "ConfigMap", scopeTestAgentNamespace, "c", "merge", `{}`, false),
	}
}

// The agent handles a legacy write and its generic form identically: same
// Kubernetes calls with the same arguments, same result, same
// mutation_not_started evidence (an older API's payload and a newer one's).
func TestLegacyAndGenericWritesRunIdentically(t *testing.T) {
	for name, legacy := range legacyWriteTable() {
		t.Run(name, func(t *testing.T) {
			legacy.Id = "write"
			generic, ok := resourcepolicy.GenericWireCommand(legacy)
			require.True(t, ok)
			run := func(cmd *v1.Command) (*v1.CommandResult, []string) {
				spy := writeTableSpy()
				d := withoutPolicyGate(NewCommandDispatcher(discardLogger(), spy, nil, nil, newRunContext(context.Background())))
				d.writeScope = resourcepolicy.CommandScope{AgentNamespace: scopeTestAgentNamespace}
				return d.dispatch(context.Background(), cmd), spy.sent()
			}
			legacyResult, legacyCalls := run(legacy)
			genericResult, genericCalls := run(generic)
			require.Equal(t, legacyCalls, genericCalls)
			require.True(t, proto.Equal(legacyResult, genericResult), "legacy %v\ngeneric %v", legacyResult, genericResult)
			if len(name) > 8 && name[:8] == "refused:" {
				require.Empty(t, legacyCalls)
				require.True(t, legacyResult.GetMutationNotStarted())
			} else {
				require.NotEmpty(t, legacyCalls, "an in-scope write reaches Kubernetes")
			}
		})
	}
}

// A guarded delete without a UID has no generic form; the agent still
// refuses the legacy payload as not started, in its handler.
func TestLegacyGuardedDeleteWithoutUIDKeepsItsRefusal(t *testing.T) {
	spy := writeTableSpy()
	d := withoutPolicyGate(NewCommandDispatcher(discardLogger(), spy, nil, nil, newRunContext(context.Background())))
	cmd := &v1.Command{Id: "g", Payload: &v1.Command_DeleteResourceIfUidRequest{DeleteResourceIfUidRequest: &v1.GuardedDeleteResourceRequest{
		Resource: &v1.DeleteResourceRequest{ApiVersion: "v1", Kind: "PersistentVolumeClaim", Namespace: "apps", Name: "c"}}}}
	_, ok := resourcepolicy.GenericWireCommand(cmd)
	require.False(t, ok)
	res := d.dispatch(context.Background(), cmd)
	require.True(t, res.GetMutationNotStarted())
	require.Contains(t, res.GetErrorResponse().GetError(), "expected UID")
	require.Empty(t, spy.snapshot())
}

// Legacy writes are counted by payload type; generic ones are not.
func TestLegacyWritesAreCounted(t *testing.T) {
	collector, g := metricstest.New(t)
	d := withoutPolicyGate(NewCommandDispatcher(discardLogger(), writeTableSpy(), nil, nil, newRunContext(context.Background())))
	d.metrics = collector
	for _, legacy := range legacyWriteTable() {
		legacy.Id = "w"
		d.dispatch(context.Background(), legacy)
		generic, _ := resourcepolicy.GenericWireCommand(legacy)
		d.dispatch(context.Background(), generic)
	}
	counts := map[string]int64{}
	for payload, n := range g.By("cefiro_storage_agent_command_legacy_writes_total", "payload_type") {
		counts[payload] = int64(n)
	}
	require.Equal(t, map[string]int64{
		"apply_yaml_request": 2, "create_yaml_request": 1, "update_resource_request": 5,
		"delete_resource_request": 3, "delete_resource_if_uid_request": 4,
	}, counts)
}

// The ledger fingerprints both forms of a command identically, so an ID
// first delivered as legacy (to an older agent, whose record survives the
// upgrade) and again as generic is the same command, not a reused ID.
func TestLedgerFingerprintIgnoresTheWireForm(t *testing.T) {
	for name, legacy := range legacyWriteTable() {
		legacy.Id, legacy.ManagementMode, legacy.PolicyRevision = "id", "imperative", 3
		generic, _ := resourcepolicy.GenericWireCommand(legacy)
		legacyHash, err := commandPayloadHash(legacy)
		require.NoError(t, err)
		genericHash, err := commandPayloadHash(generic)
		require.NoError(t, err)
		require.Equal(t, legacyHash, genericHash, name)
	}
	// An editor write is a different command from the feature write of the
	// same object.
	editor := &v1.Command{Id: "id", Payload: &v1.Command_GenericDeleteResourceRequest{GenericDeleteResourceRequest: &v1.DeleteResourceRequest{Kind: "Pod", Name: "p"}}}
	feature := &v1.Command{Id: "id", Payload: &v1.Command_GenericDeleteResourceRequest{GenericDeleteResourceRequest: &v1.DeleteResourceRequest{Kind: "Pod", Name: "p", Origin: v1.WriteOrigin_WRITE_ORIGIN_FEATURE}}}
	editorHash, _ := commandPayloadHash(editor)
	featureHash, _ := commandPayloadHash(feature)
	require.NotEqual(t, editorHash, featureHash)
}
