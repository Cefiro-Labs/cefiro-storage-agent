package commandpolicy

import (
	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/stretchr/testify/require"
	"testing"
)

func advancedModes() map[string]string {
	modes := map[string]string{}
	for _, key := range ResourceTypes() {
		modes[key] = "imperative"
	}
	modes["storage_classes"] = "gitops"
	modes["snapshots"] = "gitops"
	return modes
}

func TestAdvancedPolicyValidatesEveryResourceType(t *testing.T) {
	modes := advancedModes()
	require.NoError(t, ValidateModes("advanced", modes))
	delete(modes, "volumes")
	require.Error(t, ValidateModes("advanced", modes))
	modes["volumes"] = "unknown"
	require.Error(t, ValidateModes("advanced", modes))
	require.Error(t, ValidateModes("imperative", advancedModes()))
}

func TestAdvancedCommandChecksAllManifestTypesAndLists(t *testing.T) {
	cmd := &v1.Command{ManagementMode: "advanced", ResourceManagementModes: advancedModes(), ManagementResourceType: "volumes",
		Payload: &v1.Command_CreateYamlRequest{CreateYamlRequest: &v1.ApplyYamlRequest{Yaml: "apiVersion: v1\nkind: PersistentVolumeClaim\nmetadata:\n  name: claim"}}}
	require.True(t, AllowsCommand(cmd))
	cmd.GetCreateYamlRequest().Yaml = "kind: List\nitems:\n- kind: PersistentVolumeClaim\n- kind: StorageClass"
	require.False(t, AllowsCommand(cmd), "a mixed bundle must not partially execute")
	cmd.GetCreateYamlRequest().Yaml = "kind: List\nitems:\n- kind: List\n  items:\n  - kind: VolumeGroupSnapshot"
	require.False(t, AllowsCommand(cmd))
	cmd.GetCreateYamlRequest().Yaml = "kind: List\nitems: broken"
	require.False(t, AllowsCommand(cmd))
	// Lists nest up to 10 levels; an 11th refuses the change, although every
	// kind it holds is imperative.
	nested := func(levels int) string {
		manifest := `{"kind":"PersistentVolumeClaim"}`
		for i := 0; i < levels; i++ {
			manifest = `{"kind":"List","items":[` + manifest + `]}`
		}
		return manifest
	}
	cmd.GetCreateYamlRequest().Yaml = nested(10)
	require.True(t, AllowsCommand(cmd))
	cmd.GetCreateYamlRequest().Yaml = nested(11)
	require.False(t, AllowsCommand(cmd))
	cmd.ManagementResourceType = "client_invented_type"
	require.False(t, AllowsCommand(cmd))
}

func TestAdvancedAncillaryObjectsFollowServerScope(t *testing.T) {
	cmd := &v1.Command{ManagementMode: "advanced", ResourceManagementModes: advancedModes(), ManagementResourceType: "rook_operators",
		Payload: &v1.Command_UpdateResourceRequest{UpdateResourceRequest: &v1.UpdateResourceRequest{Kind: "Deployment"}}}
	cmd.ResourceManagementModes["other_resources"] = "gitops"
	require.True(t, AllowsCommand(cmd))
	cmd.ManagementResourceType = ""
	require.False(t, AllowsCommand(cmd), "generic commands cannot assume operator ownership")
	cmd.ManagementResourceType = "rook_operators"
	cmd.GetUpdateResourceRequest().Kind = "StorageClass"
	require.False(t, AllowsCommand(cmd), "a scope cannot override an explicitly protected resource kind")
}

func TestSnapshotAndVolumeKindsShareTheirConfiguredTypes(t *testing.T) {
	for _, kind := range []string{"PersistentVolume", "PersistentVolumeClaim", "volumefromsnapshot", "volumesfromgroupsnapshot"} {
		require.Equal(t, "volumes", ResourceType(kind))
	}
	for _, kind := range []string{"VolumeSnapshot", "VolumeSnapshotContent", "VolumeGroupSnapshot", "VolumeGroupSnapshotContent"} {
		require.Equal(t, "snapshots", ResourceType(kind))
	}
	for _, kind := range []string{"VolumeSnapshotClass", "VolumeGroupSnapshotClass"} {
		require.Equal(t, "snapshot_classes", ResourceType(kind))
	}
}

// A RADOS namespace is planned as its block pool and a subvolume group as its
// filesystem, by kind and by wizard; a CephClient stays other_resources
// (docs/specs/rados-namespaces-and-subvolume-groups.md, criterion 85).
func TestPartitionsShareTheirParentsTypes(t *testing.T) {
	for _, kind := range []string{"CephBlockPoolRadosNamespace", "radosnamespace"} {
		require.Equal(t, "block_pools", ResourceType(kind))
	}
	for _, kind := range []string{"CephFilesystemSubVolumeGroup", "subvolumegroup"} {
		require.Equal(t, "filesystems", ResourceType(kind))
	}
	require.Equal(t, "other_resources", ResourceType("CephClient"))
}

// The bundle of a bucket wizard (a StorageClass and an ObjectBucketClaim) is
// judged by the types of both documents: the claim is `object_buckets`, the
// class `storage_classes`, and the bundle runs only when neither is GitOps
// (docs/specs/gitops-management-policy.md, criteria 39 and 41).
func TestBucketBundleIsJudgedByBothResourceTypes(t *testing.T) {
	bundle := "apiVersion: storage.k8s.io/v1\nkind: StorageClass\nmetadata:\n  name: buckets\n---\napiVersion: objectbucket.io/v1alpha1\nkind: ObjectBucketClaim\nmetadata:\n  name: photos\n  namespace: apps\n"
	command := func(modes map[string]string) *v1.Command {
		return &v1.Command{ManagementMode: "advanced", ResourceManagementModes: modes, ManagementResourceType: "object_buckets",
			Payload: &v1.Command_CreateYamlRequest{CreateYamlRequest: &v1.ApplyYamlRequest{Yaml: bundle}}}
	}
	require.Equal(t, "object_buckets", ResourceType("ObjectBucketClaim"))
	require.Equal(t, "storage_classes", ResourceType("StorageClass"))
	imperative := func() map[string]string {
		modes := map[string]string{}
		for _, key := range ResourceTypes() {
			modes[key] = "imperative"
		}
		return modes
	}
	require.True(t, AllowsCommand(command(imperative())), "both types imperative")
	for _, gitops := range []string{"object_buckets", "storage_classes"} {
		modes := imperative()
		modes[gitops] = "gitops"
		require.False(t, AllowsCommand(command(modes)), "%s in GitOps refuses the whole bundle", gitops)
	}
}

// Each of the twenty identifiers of the two object storage rows maps to its
// type; a kind in no row stays other_resources (criterion 40).
func TestResourceTypeClassifiesTheObjectStorageKinds(t *testing.T) {
	stores := []string{"objectstore", "CephObjectStore", "objectstoreuser", "CephObjectStoreUser", "CephObjectRealm", "CephObjectZoneGroup", "CephObjectZone", "CephObjectStoreAccount",
		"buckettopic", "CephBucketTopic", "bucketnotification", "CephBucketNotification"}
	buckets := []string{"objectbucket", "ObjectBucket", "ObjectBucketClaim", "bucket", "BucketClaim", "BucketClass", "BucketAccess", "BucketAccessClass", "CephCOSIDriver"}
	for _, kind := range stores {
		require.Equal(t, "object_stores", ResourceType(kind), kind)
	}
	for _, kind := range buckets {
		require.Equal(t, "object_buckets", ResourceType(kind), kind)
	}
	require.Equal(t, "other_resources", ResourceType("Deployment"))
	require.Equal(t, "other_resources", ResourceType("CephNFS"))
}

func TestObjectStorageKindsAreJudgedByTheirOwnType(t *testing.T) {
	patch := func(kind string, gitops ...string) *v1.Command {
		modes := map[string]string{}
		for _, key := range ResourceTypes() {
			modes[key] = "imperative"
		}
		for _, g := range gitops {
			modes[g] = "gitops"
		}
		return &v1.Command{ManagementMode: "advanced", ResourceManagementModes: modes, ManagementResourceType: ResourceType(kind),
			Payload: &v1.Command_UpdateResourceRequest{UpdateResourceRequest: &v1.UpdateResourceRequest{Kind: kind, Name: "s"}}}
	}
	require.False(t, AllowsCommand(patch("CephObjectStore", "object_stores")))
	require.True(t, AllowsCommand(patch("CephObjectStore", "other_resources", "object_buckets")))
	require.False(t, AllowsCommand(patch("ObjectBucketClaim", "object_buckets")))
	require.True(t, AllowsCommand(patch("ObjectBucketClaim", "other_resources", "object_stores")))
}

func TestValidateModesAcceptsTenOrTwelveKeys(t *testing.T) {
	twelve := advancedModes()
	require.NoError(t, ValidateModes("advanced", twelve))
	ten := advancedModes()
	delete(ten, "object_stores")
	delete(ten, "object_buckets")
	require.NoError(t, ValidateModes("advanced", ten))
	nine := advancedModes()
	delete(nine, "object_stores")
	delete(nine, "object_buckets")
	delete(nine, "volumes")
	require.Error(t, ValidateModes("advanced", nine))
	eleven := advancedModes()
	delete(eleven, "object_buckets")
	require.Error(t, ValidateModes("advanced", eleven))
	swapped := advancedModes()
	delete(swapped, "object_stores")
	delete(swapped, "volumes")
	swapped["ghost_type"] = "imperative"
	swapped["object_buckets"] = "imperative"
	require.Error(t, ValidateModes("advanced", swapped))
	ghost := advancedModes()
	delete(ghost, "object_stores")
	ghost["ghost_type"] = "imperative"
	require.Error(t, ValidateModes("advanced", ghost))
}

func TestNormalizeModesCopiesOtherResources(t *testing.T) {
	ten := advancedModes()
	delete(ten, "object_stores")
	delete(ten, "object_buckets")
	ten["other_resources"] = "gitops"
	n := NormalizeModes(ten)
	require.Len(t, n, 12)
	require.Equal(t, "gitops", n["object_stores"])
	require.Equal(t, "gitops", n["object_buckets"])
	require.Len(t, ten, 10, "the input is not modified")
	twelve := advancedModes()
	twelve["object_stores"] = "gitops"
	require.Equal(t, "gitops", NormalizeModes(twelve)["object_stores"])
	require.Equal(t, "imperative", NormalizeModes(twelve)["object_buckets"])
}

func TestWireModesProjectsTwelveKeysToAnOlderAgent(t *testing.T) {
	modes := advancedModes()
	modes["object_stores"] = "gitops"
	require.Len(t, WireModes(modes, true), 12)
	old := WireModes(modes, false)
	require.Len(t, old, 10)
	require.NotContains(t, old, "object_stores")
	require.NotContains(t, old, "object_buckets")
	ten := WireModes(old, true)
	require.Len(t, ten, 12)
	require.Equal(t, ten["other_resources"], ten["object_stores"])
	require.Len(t, modes, 12, "the input is not modified")
}

func TestAllowsCommandUsesTheNormalizedMap(t *testing.T) {
	ten := advancedModes()
	delete(ten, "object_stores")
	delete(ten, "object_buckets")
	ten["other_resources"] = "imperative"
	cmd := &v1.Command{ManagementMode: "advanced", ResourceManagementModes: ten, ManagementResourceType: "object_stores",
		Payload: &v1.Command_UpdateResourceRequest{UpdateResourceRequest: &v1.UpdateResourceRequest{Kind: "CephObjectStore", Name: "s"}}}
	require.True(t, AllowsCommand(cmd))
	ten["other_resources"] = "gitops"
	require.False(t, AllowsCommand(cmd), "a ten-key map judges object kinds under other_resources")
}

// TestMirrorKindsAndThePairingFollowTheirPoolsAndFilesystems holds the kind half of criterion 35 of
// docs/specs/mirroring.md: CephRBDMirror and the rbdmirror wizard are block_pools and CephFilesystemMirror is
// filesystems. TestMirrorPeeringIsJudgedAsBlockPools holds the pairing half.
func TestMirrorKindsAndThePairingFollowTheirPoolsAndFilesystems(t *testing.T) {
	for _, kind := range []string{"CephRBDMirror", "cephrbdmirror", "rbdmirror", "rbd-mirror"} {
		require.Equal(t, "block_pools", ResourceType(kind), kind)
	}
	for _, kind := range []string{"CephFilesystemMirror", "cephfilesystemmirror"} {
		require.Equal(t, "filesystems", ResourceType(kind), kind)
	}
}

// docs/specs/mirroring.md, criterion 41 and D10: a pairing's import and remove
// are judged as block_pools, so they never run where that type is GitOps.
func TestMirrorPeeringIsJudgedAsBlockPools(t *testing.T) {
	for _, action := range []string{"import", "remove"} {
		cmd := &v1.Command{ManagementMode: "advanced", ResourceManagementModes: advancedModes(),
			Payload: &v1.Command_MirrorPeeringRequest{MirrorPeeringRequest: &v1.MirrorPeeringRequest{Action: action}}}
		types, err := CommandResourceTypes(cmd)
		require.NoError(t, err)
		require.Equal(t, []string{"block_pools"}, types)
		require.True(t, AllowsCommand(cmd), action)
		cmd.ResourceManagementModes["block_pools"] = "gitops"
		require.False(t, AllowsCommand(cmd), action)
	}
}

// docs/specs/mirroring-failover.md, criterion 35: a failover step is judged as
// volumes, so a mutation never runs where volumes are GitOps.
func TestMirrorFailoverIsJudgedAsVolumes(t *testing.T) {
	for _, action := range []string{"protect", "set_state", "recover_claims", "fence", "unfence"} {
		cmd := &v1.Command{ManagementMode: "advanced", ResourceManagementModes: advancedModes(),
			Payload: &v1.Command_MirrorFailoverRequest{MirrorFailoverRequest: &v1.MirrorFailoverRequest{Action: action}}}
		types, err := CommandResourceTypes(cmd)
		require.NoError(t, err)
		require.Equal(t, []string{"volumes"}, types)
		require.True(t, AllowsCommand(cmd), action)
		cmd.ResourceManagementModes["volumes"] = "gitops"
		require.False(t, AllowsCommand(cmd), action)
	}
}
