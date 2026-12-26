package commandstream

import (
	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/commandpolicy"
	"context"
	"github.com/stretchr/testify/require"
	"log/slog"
	"maps"
	"testing"
	"testing/synctest"
	"time"
)

func TestGitOpsPolicyRejectsEveryKubernetesPayloadBeforeHandler(t *testing.T) {
	fields := new(v1.Command).ProtoReflect().Descriptor().Oneofs().ByName("payload").Fields()
	for i := 0; i < fields.Len(); i++ {
		f := fields.Get(i)
		name := string(f.Name())
		// Selected by effect, not by a name list, so a new Kubernetes write is
		// covered without anyone remembering to add it here.
		probe := new(v1.Command)
		probe.ProtoReflect().Set(f, probe.ProtoReflect().NewField(f))
		if commandpolicy.Classify(probe) != commandpolicy.Kubernetes {
			continue
		}
		t.Run(name, func(t *testing.T) {
			// No ResourceManager exists: reaching any write handler would panic or give
			// a different validation error, rather than the policy refusal.
			d := NewCommandDispatcher(slog.Default(), nil, nil, nil, newRunContext(context.Background()))
			c := &v1.Command{Id: "blocked", ManagementMode: "gitops", PolicyRevision: 2}
			m := c.ProtoReflect()
			m.Set(f, m.NewField(f))
			result := d.Dispatch(c)
			require.Contains(t, result.GetErrorResponse().GetError(), "GITOPS_EXECUTION_DISABLED")
			require.True(t, result.MutationNotStarted, "refused before any handler: nothing ran")
		})
	}
}
func TestPolicyPreservesNativeCephAndRejectsStaleRevision(t *testing.T) {
	admin := &countingAdmin{}
	d := NewCommandDispatcher(slog.Default(), nil, nil, admin, newRunContext(context.Background()))
	result := d.Dispatch(&v1.Command{Id: "ceph", ManagementMode: "gitops", PolicyRevision: 2, Payload: &v1.Command_CephAdminCommandRequest{CephAdminCommandRequest: &v1.CephAdminCommandRequest{Namespace: "rook-ceph", Operation: "pg_scrub"}}})
	require.Empty(t, result.GetCephAdminCommandResponse().GetError())
	require.NotNil(t, result.GetCephAdminCommandResponse())
	stale := d.Dispatch(&v1.Command{Id: "stale", ManagementMode: "imperative", PolicyRevision: 1, Payload: &v1.Command_ApplyYamlRequest{ApplyYamlRequest: &v1.ApplyYamlRequest{Yaml: "kind: ConfigMap"}}})
	require.Contains(t, stale.GetErrorResponse().GetError(), "stale")
	caps := d.Dispatch(&v1.Command{Id: "caps", ManagementMode: "gitops", PolicyRevision: 2, Payload: &v1.Command_CapabilitiesRequest{CapabilitiesRequest: &v1.CapabilitiesRequest{}}})
	require.Equal(t, "gitops", caps.GetCapabilitiesResponse().GetManagementMode())
	require.EqualValues(t, 2, caps.GetCapabilitiesResponse().GetPolicyRevision())
	// Only management-policy-v2 is advertised: no API from the rollback floor
	// on reads v1 (docs/specs/agent-connection.md, Version window).
	require.Contains(t, caps.GetCapabilitiesResponse().GetCapabilities(), commandpolicy.AdvancedCapability)
	require.NotContains(t, caps.GetCapabilitiesResponse().GetCapabilities(), commandpolicy.Capability)
}

func TestCommandCarriesPolicyWithoutConfirmation(t *testing.T) {
	d := NewCommandDispatcher(slog.Default(), nil, nil, nil, newRunContext(context.Background()))
	// Admission alone exercises the gate without touching a cluster or probing capabilities.
	for i, mode := range []string{"imperative", "gitops", "imperative"} {
		c := &v1.Command{ManagementMode: mode, PolicyRevision: int64(i + 1), Payload: &v1.Command_ApplyYamlRequest{ApplyYamlRequest: &v1.ApplyYamlRequest{}}}
		release, err := d.policy.begin(context.Background(), c, &handlerState{})
		if mode == "gitops" {
			require.ErrorContains(t, err, "GITOPS_EXECUTION_DISABLED")
		} else {
			require.NoError(t, err)
			release()
		}
	}
}

func TestAdvancedPolicyAllowsDifferentTypesAtSameRevision(t *testing.T) {
	gate := newPolicyGate(slog.Default(), nil)
	modes := map[string]string{}
	for _, typ := range commandpolicy.ResourceTypes() {
		modes[typ] = "imperative"
	}
	modes["snapshots"] = "gitops"
	command := func(kind string, revision int64) *v1.Command {
		return &v1.Command{ManagementMode: "advanced", PolicyRevision: revision, ResourceManagementModes: maps.Clone(modes), Payload: &v1.Command_UpdateResourceRequest{UpdateResourceRequest: &v1.UpdateResourceRequest{Kind: kind}}}
	}
	release, err := gate.begin(t.Context(), command("PersistentVolume", 2), &handlerState{})
	require.NoError(t, err)
	release()
	_, err = gate.begin(t.Context(), command("VolumeSnapshot", 2), &handlerState{})
	require.ErrorContains(t, err, "GITOPS_EXECUTION_DISABLED")
	release, err = gate.begin(t.Context(), command("CephBlockPool", 2), &handlerState{})
	require.NoError(t, err)
	release()
	conflicting := command("VolumeSnapshot", 2)
	conflicting.ResourceManagementModes["snapshots"] = "imperative"
	_, err = gate.begin(t.Context(), conflicting, &handlerState{})
	require.ErrorContains(t, err, "conflicting")
	_, err = gate.begin(t.Context(), command("PersistentVolume", 1), &handlerState{})
	require.ErrorContains(t, err, "stale")
	modes["volumes"] = "gitops"
	_, err = gate.begin(t.Context(), command("PersistentVolume", 3), &handlerState{})
	require.ErrorContains(t, err, "GITOPS_EXECUTION_DISABLED")
}

// The dispatcher NewService builds, the agent's only production one, enforces
// the management policy with nothing to configure: an unstamped Kubernetes
// write and an unclassified command are refused before any handler, as not
// started (agent-commands criteria 8 and 9).
func TestNewServiceRefusesUnstampedKubernetesWrite(t *testing.T) {
	svc, _ := testCommandStreamService(t)
	for _, cmd := range []*v1.Command{
		{Id: "unstamped", Payload: &v1.Command_ApplyYamlRequest{ApplyYamlRequest: &v1.ApplyYamlRequest{Yaml: "kind: ConfigMap"}}},
		{Id: "unclassified"},
	} {
		svc.commandProcessor.processCommand(cmd)
		result := (<-svc.queues.results).result
		require.Equal(t, cmd.Id, result.CommandId)
		if cmd.Payload != nil {
			require.Contains(t, result.GetErrorResponse().GetError(), "GITOPS_EXECUTION_DISABLED")
		} else {
			require.Contains(t, result.GetErrorResponse().GetError(), "unclassified")
		}
		require.True(t, result.MutationNotStarted, "refused before any handler: nothing ran")
	}
}

// A newer revision the agent cannot adopt (its modes name a resource type this
// agent does not know) only stops Kubernetes writes. Reads, Ceph operations
// and Internal commands do not depend on the mode and still run; the agent
// keeps its adopted revision, and an older revision is still refused.
func TestUnadoptableRevisionRefusesOnlyKubernetesCommands(t *testing.T) {
	spy := &effectSpy{}
	d := spyDispatcher(context.Background(), spy)
	d.policy.require = true
	require.NotNil(t, d.Dispatch(&v1.Command{Id: "adopt", ManagementMode: "imperative", PolicyRevision: 2,
		Payload: &v1.Command_CapabilitiesRequest{CapabilitiesRequest: &v1.CapabilitiesRequest{}}}).GetCapabilitiesResponse())

	modes := map[string]string{"a_type_from_a_newer_api": "imperative"}
	for _, typ := range commandpolicy.ResourceTypes() {
		modes[typ] = "imperative"
	}
	require.Error(t, commandpolicy.ValidateModes("advanced", modes), "the fixture must be outside the agent's vocabulary")
	newer := func(id string, payload *v1.Command) *v1.Command {
		payload.Id, payload.ManagementMode, payload.PolicyRevision, payload.ResourceManagementModes = id, "advanced", 7, maps.Clone(modes)
		return payload
	}

	caps := d.Dispatch(newer("caps", &v1.Command{Payload: &v1.Command_CapabilitiesRequest{CapabilitiesRequest: &v1.CapabilitiesRequest{}}}))
	require.NotNil(t, caps.GetCapabilitiesResponse(), "a read runs: %v", caps.GetErrorResponse())
	require.EqualValues(t, 2, caps.GetCapabilitiesResponse().GetPolicyRevision(), "the unadoptable revision is not adopted")
	logs := d.Dispatch(newer("logs", &v1.Command{Payload: &v1.Command_ListResourcesRequest{ListResourcesRequest: &v1.ListResourcesRequest{Group: "apps", ApiVersion: "v1", Kind: "Deployment"}}}))
	require.NotContains(t, logs.GetErrorResponse().GetError(), "management policy")
	for _, op := range []string{"crash_ls", "osd_set_flag"} {
		ceph := d.Dispatch(newer("ceph-"+op, &v1.Command{Payload: &v1.Command_CephAdminCommandRequest{CephAdminCommandRequest: &v1.CephAdminCommandRequest{Namespace: "rook-ceph", Operation: op, Args: map[string]string{"flag": "noout"}}}}))
		require.Nil(t, ceph.GetErrorResponse(), "Ceph %s runs", op)
	}
	scrape := d.Dispatch(newer("scrape", &v1.Command{Payload: &v1.Command_SetScrapeConfigRequest{SetScrapeConfigRequest: &v1.SetScrapeConfigRequest{}}}))
	require.Nil(t, scrape.GetErrorResponse(), "an Internal command runs")
	var reached []string
	for _, call := range spy.snapshot() {
		reached = append(reached, call.method)
	}
	require.Equal(t, []string{"ListResources", "ExecuteBoundAdminCommand", "ExecuteBoundAdminCommand", "ApplyConfig"}, reached,
		"the list, both Ceph operations and the scrape configuration reached their executors")

	write := d.Dispatch(newer("write", &v1.Command{Payload: &v1.Command_ApplyYamlRequest{ApplyYamlRequest: &v1.ApplyYamlRequest{Yaml: "kind: ConfigMap"}}}))
	require.Contains(t, write.GetErrorResponse().GetError(), "cannot be adopted")
	require.True(t, write.MutationNotStarted, "refused before any handler: nothing ran")
	require.Len(t, spy.snapshot(), len(reached), "no Kubernetes write was attempted")

	stale := d.Dispatch(&v1.Command{Id: "stale", ManagementMode: "imperative", PolicyRevision: 1,
		Payload: &v1.Command_CephAdminCommandRequest{CephAdminCommandRequest: &v1.CephAdminCommandRequest{Namespace: "rook-ceph", Operation: "crash_ls"}}})
	require.Contains(t, stale.GetErrorResponse().GetError(), "stale", "an older revision is still refused (criterion 22)")
}

// The gate, without a dispatcher: a Kubernetes write under a newer revision
// waits only for the Kubernetes handlers admitted under an older one, and takes
// the fence as soon as the last of them leaves. A read under the new revision
// never waits.
func TestPolicyGateFenceOrdersRevisions(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		gate := newPolicyGate(discardLogger(), nil)
		older := &handlerState{}
		releaseOlder, err := gate.begin(t.Context(), imperativeWrite(1), older)
		require.NoError(t, err)

		newer := &handlerState{}
		admitted := make(chan error, 1)
		var releaseNewer func()
		go func() {
			var err error
			releaseNewer, err = gate.begin(t.Context(), imperativeWrite(2), newer)
			admitted <- err
		}()
		synctest.Wait()
		require.Empty(t, admitted, "the newer write did not wait for the older handler")
		releaseRead, err := gate.begin(t.Context(), imperativeRead(2), &handlerState{})
		require.NoError(t, err, "a read waited at the fence")
		releaseRead()
		revision, mode := gate.view()
		require.EqualValues(t, 2, revision, "the newer revision is adopted on arrival")
		require.Equal(t, "imperative", mode)

		releaseOlder()
		releaseOlder() // idempotent: the fence is left once
		require.NoError(t, <-admitted)
		gate.mu.Lock()
		require.Equal(t, map[*handlerState]struct{}{newer: {}}, gate.holders)
		gate.mu.Unlock()
		require.EqualValues(t, 2, newer.revision)
		releaseNewer()
	})
}

// The gate, without a dispatcher: a write refused at the fence bound asks for
// one restart through onLeak, and only when every handler blocking it was
// abandoned at least five minutes earlier.
func TestPolicyGateLeakRequestsOneRestart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		leaks := make(chan string, 2)
		gate := newPolicyGate(discardLogger(), func(reason string) { leaks <- reason })
		blocking := &handlerState{}
		_, err := gate.begin(t.Context(), imperativeWrite(1), blocking)
		require.NoError(t, err)

		_, err = gate.begin(t.Context(), imperativeWrite(2), &handlerState{})
		require.ErrorContains(t, err, "earlier Kubernetes write")
		synctest.Wait()
		require.Empty(t, leaks, "a handler still running is not a leak")

		abandonedAt := time.Now()
		blocking.abandonedAt.Store(&abandonedAt)
		time.Sleep(4 * time.Minute)
		_, err = gate.begin(t.Context(), imperativeWrite(2), &handlerState{})
		require.ErrorContains(t, err, "earlier Kubernetes write")
		synctest.Wait()
		require.Equal(t, "abandoned command handlers block a management policy revision", <-leaks)

		_, err = gate.begin(t.Context(), imperativeWrite(2), &handlerState{})
		require.ErrorContains(t, err, "earlier Kubernetes write")
		synctest.Wait()
		require.Empty(t, leaks, "the restart is asked for once")
	})
}

// An API that still sends the ten legacy keys (or a twelve-key one) means the
// same policy: the agent adopts the twelve-key form, and a later command with
// the other form is the same revision, not a conflict (criterion 43).
func TestAgentAdoptsATenKeyRevisionAsItsTwelveKeyForm(t *testing.T) {
	gate := newPolicyGate(slog.Default(), nil)
	twelve := map[string]string{}
	for _, typ := range commandpolicy.ResourceTypes() {
		twelve[typ] = "imperative"
	}
	twelve["other_resources"] = "gitops"
	twelve["object_stores"] = "gitops"
	twelve["object_buckets"] = "gitops"
	ten := maps.Clone(twelve)
	delete(ten, "object_stores")
	delete(ten, "object_buckets")
	command := func(kind string, modes map[string]string) *v1.Command {
		return &v1.Command{ManagementMode: "advanced", PolicyRevision: 4, ResourceManagementModes: maps.Clone(modes), Payload: &v1.Command_UpdateResourceRequest{UpdateResourceRequest: &v1.UpdateResourceRequest{Kind: kind}}}
	}
	release, err := gate.begin(t.Context(), command("PersistentVolume", ten), &handlerState{})
	require.NoError(t, err)
	release()
	require.Len(t, gate.resourceModes, 12)
	release, err = gate.begin(t.Context(), command("PersistentVolume", twelve), &handlerState{})
	require.NoError(t, err, "the twelve-key form of the same revision is not a change")
	release()
	_, err = gate.begin(t.Context(), command("CephObjectStore", ten), &handlerState{})
	require.ErrorContains(t, err, "GITOPS_EXECUTION_DISABLED")
	changed := maps.Clone(twelve)
	changed["volumes"] = "gitops"
	_, err = gate.begin(t.Context(), command("PersistentVolume", changed), &handlerState{})
	require.ErrorContains(t, err, "conflicting")
}
