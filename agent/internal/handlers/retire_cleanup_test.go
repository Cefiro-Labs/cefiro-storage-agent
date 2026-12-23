package handlers

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	pb "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/resourcepolicy"

	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
)

// coreObject is a ConfigMap or Secret of a cluster's namespace.
func coreObject(kind, namespace, name, uid string, finalizers ...any) map[string]any {
	return map[string]any{"apiVersion": "v1", "kind": kind, "metadata": map[string]any{"name": name, "namespace": namespace, "uid": uid, "resourceVersion": "41", "finalizers": finalizers}}
}

// monitorCluster is the dead cluster rook-ceph whose CephCluster has been
// Terminating for terminatingFor, with the monitors' ConfigMap and Secret
// carrying Rook's disaster-protection finalizer behind a foreign one.
func monitorCluster(terminatingFor time.Duration) *retireCluster {
	c := deadClusterWithPool()
	if terminatingFor > 0 {
		c.objects["CephCluster"][0]["metadata"].(map[string]any)["deletionTimestamp"] = retireStart.Add(-terminatingFor).Format(time.RFC3339)
	}
	c.objects["ConfigMap"] = []map[string]any{coreObject("ConfigMap", "rook-ceph", "rook-ceph-mon-endpoints", "cm-uid", "example.com/keep", resourcepolicy.RookDisasterProtectionFinalizer)}
	c.objects["Secret"] = []map[string]any{coreObject("Secret", "rook-ceph", "rook-ceph-mon", "secret-uid", "example.com/keep", resourcepolicy.RookDisasterProtectionFinalizer)}
	return c
}

func monitorRelease(kind, name, uid string, index int) (*pb.UpdateResourceRequest, resourcepolicy.RetirementFinalizerRemoval) {
	removal := resourcepolicy.RetirementFinalizerRemoval{UID: uid, Index: index, Finalizer: resourcepolicy.RookDisasterProtectionFinalizer}
	return &pb.UpdateResourceRequest{ApiVersion: "v1", Kind: kind, Namespace: "rook-ceph", Name: name, PatchType: "json", PatchData: resourcepolicy.RetirementFinalizerPatch(removal)}, removal
}

// The release of the monitors' disaster-protection finalizer runs only while
// the namespace's one CephCluster is proven dead and has been Terminating for
// the grace; the object itself is not Terminating (docs/specs/cluster-retirement.md,
// D2 and criterion 23).
func TestRetireReleaseRunsOnlyWhileTheDeadClusterIsTerminating(t *testing.T) {
	freezeRetireClock(t)
	for name, tc := range map[string]struct {
		cluster *retireCluster
		refusal string
	}{
		"a cluster Terminating for a minute": {monitorCluster(time.Minute), ""},
		"a cluster not being deleted":        {monitorCluster(0), "cluster_not_terminating"},
		"a cluster Terminating for 2 s":      {monitorCluster(2 * time.Second), "terminating_too_recently"},
		"a cluster that is gone": {func() *retireCluster {
			c := monitorCluster(time.Minute)
			c.objects["CephCluster"] = nil
			return c
		}(), "namespace_shared"},
		"a second cluster in the namespace": {func() *retireCluster {
			c := monitorCluster(time.Minute)
			c.objects["CephCluster"] = append(c.objects["CephCluster"], deadCephCluster("rook-ceph"))
			return c
		}(), "namespace_shared"},
		"an external cluster": {func() *retireCluster {
			c := monitorCluster(time.Minute)
			c.objects["CephCluster"][0]["spec"] = map[string]any{"external": map[string]any{"enable": true}}
			return c
		}(), "external_cluster"},
		"a cluster Rook still reaches": {func() *retireCluster {
			c := monitorCluster(time.Minute)
			c.objects["CephCluster"][0]["status"] = map[string]any{"ceph": map[string]any{"health": "HEALTH_OK"}}
			return c
		}(), "rook_reaches_ceph"},
		"a monitor Running": {func() *retireCluster {
			c := monitorCluster(time.Minute)
			c.objects["Pod"] = []map[string]any{monPod("rook-ceph", "rook-ceph-mon-a", "Running")}
			return c
		}(), "mon_running"},
	} {
		t.Run(name, func(t *testing.T) {
			for _, object := range []struct{ kind, name, uid string }{{"ConfigMap", "rook-ceph-mon-endpoints", "cm-uid"}, {"Secret", "rook-ceph-mon", "secret-uid"}} {
				req, removal := monitorRelease(object.kind, object.name, object.uid, 1)
				result := HandleRetireFinalizer(context.Background(), "cmd", tc.cluster, req, removal)
				if tc.refusal == "" {
					require.Empty(t, result.GetUpdateResourceResponse().GetError(), object.kind)
					require.False(t, result.GetMutationNotStarted())
					continue
				}
				require.True(t, result.GetMutationNotStarted(), object.kind)
				require.Contains(t, result.GetUpdateResourceResponse().GetError(), tc.refusal, object.kind)
			}
			if tc.refusal != "" {
				require.Empty(t, tc.cluster.patches, "nothing is patched when a proof fails")
			}
		})
	}
}

// The monitors' Secret is read for its metadata alone, and neither it nor the
// ConfigMap answers a byte of its data: the answer to the patch holds the keyring.
func TestRetireReleaseReadsTheSecretsMetadataOnlyAndAnswersNoBody(t *testing.T) {
	freezeRetireClock(t)
	c := monitorCluster(time.Minute)
	req, removal := monitorRelease("Secret", "rook-ceph-mon", "secret-uid", 1)
	result := HandleRetireFinalizer(context.Background(), "cmd", c, req, removal)
	require.Empty(t, result.GetUpdateResourceResponse().GetError())
	require.Contains(t, c.metadataReads, "Secret", "the Secret is read through the metadata-only list")
	require.Empty(t, result.GetUpdateResourceResponse().GetJsonOutput(), "the patched Secret, keyring included, never leaves the agent")
	require.Len(t, c.patches, 1)

	c = monitorCluster(time.Minute)
	req, removal = monitorRelease("ConfigMap", "rook-ceph-mon-endpoints", "cm-uid", 1)
	result = HandleRetireFinalizer(context.Background(), "cmd", c, req, removal)
	require.Empty(t, result.GetUpdateResourceResponse().GetJsonOutput())
}

// Only the disaster-protection finalizer goes: the patch tests the UID, the
// resourceVersion and the finalizer at its index and removes that index; a
// finalizer that moved, an object that was replaced and a missing one refuse.
func TestRetireReleaseRemovesOnlyTheDisasterProtectionFinalizer(t *testing.T) {
	freezeRetireClock(t)
	c := monitorCluster(time.Minute)
	req, removal := monitorRelease("Secret", "rook-ceph-mon", "secret-uid", 1)
	require.Empty(t, HandleRetireFinalizer(context.Background(), "cmd", c, req, removal).GetUpdateResourceResponse().GetError())
	require.Equal(t, []retirePatch{{gvk: schema.GroupVersionKind{Version: "v1", Kind: "Secret"}, namespace: "rook-ceph", name: "rook-ceph-mon", patchType: types.JSONPatchType,
		ops: []map[string]any{
			{"op": "test", "path": "/metadata/uid", "value": "secret-uid"},
			{"op": "test", "path": "/metadata/resourceVersion", "value": "41"},
			{"op": "test", "path": "/metadata/finalizers/1", "value": resourcepolicy.RookDisasterProtectionFinalizer},
			{"op": "remove", "path": "/metadata/finalizers/1"},
		}}}, c.patches)

	for name, change := range map[string]func(*retireCluster, *pb.UpdateResourceRequest, *resourcepolicy.RetirementFinalizerRemoval){
		"the finalizer moved": func(_ *retireCluster, _ *pb.UpdateResourceRequest, r *resourcepolicy.RetirementFinalizerRemoval) {
			r.Index = 0
		},
		"the object was replaced": func(c *retireCluster, _ *pb.UpdateResourceRequest, _ *resourcepolicy.RetirementFinalizerRemoval) {
			c.objects["Secret"][0]["metadata"].(map[string]any)["uid"] = "other"
		},
		"the object is gone": func(c *retireCluster, _ *pb.UpdateResourceRequest, _ *resourcepolicy.RetirementFinalizerRemoval) {
			c.objects["Secret"] = nil
		},
	} {
		t.Run(name, func(t *testing.T) {
			c := monitorCluster(time.Minute)
			req, removal := monitorRelease("Secret", "rook-ceph-mon", "secret-uid", 1)
			change(c, req, &removal)
			req.PatchData = resourcepolicy.RetirementFinalizerPatch(removal)
			result := HandleRetireFinalizer(context.Background(), "cmd", c, req, removal)
			require.True(t, result.GetMutationNotStarted())
			require.NotEmpty(t, result.GetUpdateResourceResponse().GetError())
			require.Empty(t, c.patches)
		})
	}
}

// A bound claim's finalizer patch reaches the claim alone: its ConfigMap and
// Secret, held by the same finalizer, are neither read nor patched (D7).
func TestRetireFinalizerOfABoundClaimTouchesNoCompanion(t *testing.T) {
	freezeRetireClock(t)
	c := deadClusterWithPool()
	claim := retireObject("ObjectBucketClaim", "apps", "bucket", "claim-uid", time.Minute, "objectbucket.io/finalizer")
	claim["apiVersion"] = "objectbucket.io/v1alpha1"
	claim["spec"] = map[string]any{"storageClassName": "buckets", "objectBucketName": "obc-apps-bucket"}
	c.objects["ObjectBucketClaim"] = []map[string]any{claim}
	c.objects["StorageClass"] = []map[string]any{bucketClassObject("buckets", "rook-ceph.ceph.rook.io/bucket", "rook-ceph")}
	c.objects["ConfigMap"] = []map[string]any{coreObject("ConfigMap", "apps", "bucket", "cm-9", "objectbucket.io/finalizer")}
	c.objects["Secret"] = []map[string]any{coreObject("Secret", "apps", "bucket", "sec-9", "objectbucket.io/finalizer")}
	removal := resourcepolicy.RetirementFinalizerRemoval{UID: "claim-uid", Index: 0, Finalizer: "objectbucket.io/finalizer"}
	req := &pb.UpdateResourceRequest{Group: "objectbucket.io", ApiVersion: "v1alpha1", Kind: "ObjectBucketClaim", Namespace: "apps", Name: "bucket",
		PatchType: "json", PatchData: resourcepolicy.RetirementFinalizerPatch(removal)}
	result := HandleRetireFinalizer(context.Background(), "cmd", c, req, removal)
	require.Empty(t, result.GetUpdateResourceResponse().GetError())
	require.Len(t, c.patches, 1)
	require.Equal(t, "ObjectBucketClaim", c.patches[0].gvk.Kind)
	for _, list := range c.lists {
		require.NotContains(t, list, "Secret", "the companions are never read")
		require.NotContains(t, list, "ConfigMap")
	}
}

// csiCluster is the lab shape: the dead cluster rook-ceph-b (Terminating for a
// minute) whose connection and profiles live in the operator's namespace
// rook-ceph, which holds a living cluster.
func csiCluster() *retireCluster {
	dead := deadCephCluster("rook-ceph-b")
	dead["metadata"].(map[string]any)["deletionTimestamp"] = retireStart.Add(-time.Minute).Format(time.RFC3339)
	living := retireObject("CephCluster", "rook-ceph", "rook-ceph", "living-uid", 0, "cephcluster.ceph.rook.io")
	living["status"] = map[string]any{"ceph": map[string]any{"health": "HEALTH_OK"}}
	endpoints := coreObject("ConfigMap", "rook-ceph-b", "rook-ceph-mon-endpoints", "cm-uid")
	endpoints["data"] = map[string]any{"data": "a=10.0.0.1:6789"}
	connection := map[string]any{"apiVersion": "csi.ceph.io/v1", "kind": "CephConnection",
		"metadata": map[string]any{"name": "rook-ceph-b", "namespace": "rook-ceph", "uid": "conn-uid"}, "spec": map[string]any{"monitors": []any{"10.0.0.1:3300"}}}
	profile := map[string]any{"apiVersion": "csi.ceph.io/v1", "kind": "ClientProfile",
		"metadata": map[string]any{"name": "rook-ceph-b", "namespace": "rook-ceph", "uid": "prof-uid"}, "spec": map[string]any{"cephConnectionRef": map[string]any{"name": "rook-ceph-b"}}}
	return &retireCluster{MockResourceManager: &MockResourceManager{}, objects: map[string][]map[string]any{
		"CephCluster":    {living, dead},
		"ConfigMap":      {endpoints},
		"CephConnection": {connection},
		"ClientProfile":  {profile},
	}}
}

// deadOfCSICluster is the CephCluster rook-ceph-b of csiCluster.
func deadOfCSICluster(c *retireCluster) map[string]any { return c.objects["CephCluster"][1] }

func csiDelete(kind, name, uid string) *pb.GuardedDeleteResourceRequest {
	return &pb.GuardedDeleteResourceRequest{ExpectedUid: uid, Resource: &pb.DeleteResourceRequest{Group: "csi.ceph.io", ApiVersion: "v1", Kind: kind, Namespace: "rook-ceph", Name: name}}
}

// A ClientProfile that names no connection is refused for that, whatever the
// API server answers: there is no name to ask it for.
func TestRetireAProfileWithoutAConnectionReadsNone(t *testing.T) {
	freezeRetireClock(t)
	c := csiCluster()
	c.objects["ClientProfile"][0]["spec"] = map[string]any{}
	c.listErr = map[string]error{"CephConnection": errors.New("timeout")}
	result := HandleRetireDelete(context.Background(), "cmd", c, csiDelete("ClientProfile", "rook-ceph-b", "prof-uid"))
	require.True(t, result.GetMutationNotStarted())
	require.Contains(t, result.GetDeleteResourceResponse().GetError(), "names no CephConnection")
	for _, list := range c.lists {
		require.NotContains(t, list, "CephConnection")
	}
	require.Empty(t, c.deletes)
}

// The connection's cluster is proven dead, never the namespace it lives in:
// rook-ceph holds a living cluster, rook-ceph-b is the dead one the connection
// names (D6, criterion 24).
func TestRetireCSIDeleteProvesTheNamedClusterDead(t *testing.T) {
	freezeRetireClock(t)
	for name, tc := range map[string]struct {
		change  func(*retireCluster)
		refusal string
	}{
		"the named cluster dead and Terminating": {func(*retireCluster) {}, ""},
		"the named cluster not being deleted": {func(c *retireCluster) {
			delete(deadOfCSICluster(c)["metadata"].(map[string]any), "deletionTimestamp")
		}, "cluster_not_terminating"},
		"the named cluster alive": {func(c *retireCluster) {
			deadOfCSICluster(c)["status"] = map[string]any{"ceph": map[string]any{"health": "HEALTH_OK"}}
		}, "rook_reaches_ceph"},
		"the namespace shared by two clusters": {func(c *retireCluster) {
			c.objects["CephCluster"] = append(c.objects["CephCluster"], deadCephCluster("rook-ceph-b"))
		}, "namespace_shared"},
		"monitors that are not the cluster's": {func(c *retireCluster) {
			c.objects["CephConnection"][0]["spec"] = map[string]any{"monitors": []any{"10.9.9.9:3300"}}
		}, "connection_unattributed"},
		"a connection not named after a cluster": {func(c *retireCluster) {
			c.objects["CephConnection"][0]["metadata"].(map[string]any)["name"] = "hand-made"
		}, "connection_unattributed"},
		"a ClientProfile Terminating does not hold the connection": {func(c *retireCluster) {
			c.objects["ClientProfile"][0]["metadata"].(map[string]any)["deletionTimestamp"] = retireStart.Format(time.RFC3339)
		}, ""},
	} {
		t.Run(name, func(t *testing.T) {
			c := csiCluster()
			if name != "a ClientProfile Terminating does not hold the connection" {
				c.objects["ClientProfile"] = nil // a profile that still names the connection holds it (criterion 24)
			}
			tc.change(c)
			kind, object := "CephConnection", "rook-ceph-b"
			uid := "conn-uid"
			if name == "a connection not named after a cluster" {
				object = "hand-made"
			}
			result := HandleRetireDelete(context.Background(), "cmd", c, csiDelete(kind, object, uid))
			if tc.refusal == "" {
				require.Empty(t, result.GetDeleteResourceResponse().GetError())
				require.Len(t, c.deletes, 1)
				require.False(t, c.deletes[0].force)
				return
			}
			require.True(t, result.GetMutationNotStarted())
			require.Contains(t, result.GetDeleteResourceResponse().GetError(), tc.refusal)
			require.Empty(t, c.deletes)
		})
	}
}

// A profile a PersistentVolume names as its clusterID, and a connection a
// profile still names, are never deleted (D6, criterion 24).
func TestRetireCSIDeleteRefusesWhatIsStillInUse(t *testing.T) {
	freezeRetireClock(t)
	c := csiCluster()
	c.objects["PersistentVolume"] = []map[string]any{{"apiVersion": "v1", "kind": "PersistentVolume", "metadata": map[string]any{"name": "pv-1"},
		"spec": map[string]any{"csi": map[string]any{"driver": "rook-ceph.rbd.csi.ceph.com", "volumeAttributes": map[string]any{"clusterID": "rook-ceph-b"}}}}}
	result := HandleRetireDelete(context.Background(), "cmd", c, csiDelete("ClientProfile", "rook-ceph-b", "prof-uid"))
	require.True(t, result.GetMutationNotStarted())
	require.Contains(t, result.GetDeleteResourceResponse().GetError(), "profile_in_use")
	require.Empty(t, c.deletes)

	c = csiCluster()
	result = HandleRetireDelete(context.Background(), "cmd", c, csiDelete("CephConnection", "rook-ceph-b", "conn-uid"))
	require.True(t, result.GetMutationNotStarted())
	require.Contains(t, result.GetDeleteResourceResponse().GetError(), "connection_in_use")
	require.Empty(t, c.deletes)

	c = csiCluster()
	result = HandleRetireDelete(context.Background(), "cmd", c, csiDelete("ClientProfile", "rook-ceph-b", "prof-uid"))
	require.Empty(t, result.GetDeleteResourceResponse().GetError(), "no volume names the profile")
	require.Len(t, c.deletes, 1)

	// Another object than the one reviewed is refused before any proof.
	c = csiCluster()
	result = HandleRetireDelete(context.Background(), "cmd", c, csiDelete("ClientProfile", "rook-ceph-b", "other-uid"))
	require.True(t, result.GetMutationNotStarted())
	require.Contains(t, result.GetDeleteResourceResponse().GetError(), "object_replaced")
}

// The one Secret read an agent serves is the existence probe of the monitors'
// Secret: its identity, whether it is being deleted and its finalizers, no data,
// label or annotation (agent-data-scope criterion 35).
func TestListResourcesProbesOnlyTheMonitorSecret(t *testing.T) {
	secret := coreObject("Secret", "rook-ceph", "rook-ceph-mon", "secret-uid", resourcepolicy.RookDisasterProtectionFinalizer)
	secret["data"] = map[string]any{"keyring": "c2VjcmV0"}
	secret["metadata"].(map[string]any)["labels"] = map[string]any{"a": "b"}
	secret["metadata"].(map[string]any)["deletionTimestamp"] = retireStart.Format(time.RFC3339)
	c := &retireCluster{MockResourceManager: &MockResourceManager{}, objects: map[string][]map[string]any{"Secret": {secret}}}
	probe := func(namespace, name string) *pb.ListResourcesResponse {
		return HandleListResources(context.Background(), "cmd", c, &pb.ListResourcesRequest{ApiVersion: "v1", Kind: "Secret", Namespace: namespace, ExactName: name}, readsIn("rook-ceph")).GetListResourcesResponse()
	}
	res := probe("rook-ceph", "rook-ceph-mon")
	require.Empty(t, res.GetError())
	require.Contains(t, c.metadataReads, "Secret", "the apiserver is asked for metadata only")
	var items []map[string]any
	require.NoError(t, json.Unmarshal([]byte(res.GetJsonOutput()), &items))
	require.Len(t, items, 1)
	metadata := items[0]["metadata"].(map[string]any)
	require.Equal(t, "secret-uid", metadata["uid"])
	require.NotNil(t, metadata["deletionTimestamp"])
	require.Equal(t, []any{resourcepolicy.RookDisasterProtectionFinalizer}, metadata["finalizers"])
	require.NotContains(t, items[0], "data")
	require.NotContains(t, metadata, "labels")
	require.False(t, strings.Contains(res.GetJsonOutput(), "c2VjcmV0"))

	for name, args := range map[string][2]string{"another name": {"rook-ceph", "rook-csi-rbd-node"}, "a system namespace": {"kube-system", "rook-ceph-mon"}, "the agent's namespace": {"cefiro-storage-agent", "rook-ceph-mon"}} {
		require.NotEmpty(t, probe(args[0], args[1]).GetError(), name)
	}
	whole := HandleListResources(context.Background(), "cmd", c, &pb.ListResourcesRequest{ApiVersion: "v1", Kind: "Secret", Namespace: "rook-ceph"}, readsIn("rook-ceph")).GetListResourcesResponse()
	require.NotEmpty(t, whole.GetError(), "a list of Secrets is never served")
}
