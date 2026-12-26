package resourcepolicy

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/rgwadmin"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Agent write scope of docs/specs/kubernetes-writes.md (criteria 32–40).

const agentNamespace = "cefiro-storage-agent"

var testScope = CommandScope{AgentNamespace: agentNamespace}

func apply(yaml string) *v1.Command {
	return &v1.Command{Payload: &v1.Command_ApplyYamlRequest{ApplyYamlRequest: &v1.ApplyYamlRequest{Yaml: yaml}}}
}

func create(yaml string) *v1.Command {
	return &v1.Command{Payload: &v1.Command_CreateYamlRequest{CreateYamlRequest: &v1.ApplyYamlRequest{Yaml: yaml}}}
}

func patch(group, kind, namespace, patchType, data string) *v1.Command {
	return &v1.Command{Payload: &v1.Command_UpdateResourceRequest{UpdateResourceRequest: &v1.UpdateResourceRequest{
		Group: group, ApiVersion: "v1", Kind: kind, Namespace: namespace, Name: "x", PatchType: patchType, PatchData: data,
	}}}
}

// patchOf is patch for an object of the given name.
func patchOf(group, kind, namespace, name, patchType, data string) *v1.Command {
	cmd := patch(group, kind, namespace, patchType, data)
	cmd.GetUpdateResourceRequest().Name = name
	return cmd
}

func nameOnlyDelete(group, kind, namespace string, force bool) *v1.Command {
	return &v1.Command{Payload: &v1.Command_DeleteResourceRequest{DeleteResourceRequest: &v1.DeleteResourceRequest{
		Group: group, ApiVersion: "v1", Kind: kind, Namespace: namespace, Name: "x", Force: force,
	}}}
}

func guardedDelete(group, kind, namespace string, force bool) *v1.Command {
	return &v1.Command{Payload: &v1.Command_DeleteResourceIfUidRequest{DeleteResourceIfUidRequest: &v1.GuardedDeleteResourceRequest{
		Resource:    &v1.DeleteResourceRequest{Group: group, ApiVersion: "v1", Kind: kind, Namespace: namespace, Name: "x", Force: force},
		ExpectedUid: "uid",
	}}}
}

func guardedDeleteNamed(group, kind, name string) *v1.Command {
	return &v1.Command{Payload: &v1.Command_DeleteResourceIfUidRequest{DeleteResourceIfUidRequest: &v1.GuardedDeleteResourceRequest{
		Resource:    &v1.DeleteResourceRequest{Group: group, ApiVersion: "v1", Kind: kind, Name: name},
		ExpectedUid: "uid",
	}}}
}

func doc(apiVersion, kind, namespace, extra string) string {
	out := fmt.Sprintf("apiVersion: %s\nkind: %s\nmetadata:\n  name: x\n", apiVersion, kind)
	if namespace != "" {
		out += "  namespace: " + namespace + "\n"
	}
	return out + extra
}

const deploymentSpec = "spec:\n  template:\n    spec:\n      containers:\n      - name: c\n        image: i\n"

// Every payload the current API sends, by sender (the spec's inventory).
func TestCommandScopeAdmitsTheAPIInventory(t *testing.T) {
	for name, cmd := range apiInventory() {
		t.Run(name, func(t *testing.T) {
			if err := ValidateCommandScope(cmd, testScope); err != nil {
				t.Fatalf("refused: %v", err)
			}
		})
	}
}

// apiInventory is every payload the current API sends, by sender, with the
// payload type that sender uses (docs/specs/kubernetes-writes.md): every
// wizard that renders a manifest, the Rook and CSI operator installs included,
// is create-only; only the snapshot-controller install and the operator and
// driver RBAC upgrades still apply.
func apiInventory() map[string]*v1.Command {
	return map[string]*v1.Command{
		"operator install bundle": create(doc("v1", "Namespace", "", "") + "---\n" + doc("v1", "ServiceAccount", "rook-ceph", "") + "---\n" +
			doc("v1", "ConfigMap", "rook-ceph", "") + "---\n" + doc("apps/v1", "Deployment", "rook-ceph", deploymentSpec) + "---\n" +
			doc("apiextensions.k8s.io/v1", "CustomResourceDefinition", "", "") + "---\n" +
			doc("rbac.authorization.k8s.io/v1", "ClusterRole", "", "rules:\n- apiGroups: [\"\"]\n  resources: [pods]\n  verbs: [get, create]\n") + "---\n" +
			doc("rbac.authorization.k8s.io/v1", "ClusterRoleBinding", "", "roleRef: {kind: ClusterRole, name: x}\nsubjects:\n- {kind: ServiceAccount, name: rook-ceph-system, namespace: rook-ceph}\n") + "---\n" +
			doc("rbac.authorization.k8s.io/v1", "Role", "rook-ceph", "rules:\n- apiGroups: [\"\"]\n  resources: [configmaps]\n  verbs: [get]\n") + "---\n" +
			doc("rbac.authorization.k8s.io/v1", "RoleBinding", "rook-ceph", "roleRef: {kind: Role, name: x}\nsubjects:\n- {kind: ServiceAccount, name: s}\n")),
		"operator upgrade (CRDs, accounts, RBAC)": apply(doc("apiextensions.k8s.io/v1", "CustomResourceDefinition", "", "") + "---\n" +
			doc("v1", "ServiceAccount", "rook-ceph", "") + "---\n" +
			doc("rbac.authorization.k8s.io/v1", "ClusterRole", "", "rules:\n- apiGroups: [\"\"]\n  resources: [pods]\n  verbs: [get, create]\n") + "---\n" +
			doc("rbac.authorization.k8s.io/v1", "ClusterRoleBinding", "", "roleRef: {kind: ClusterRole, name: x}\nsubjects:\n- {kind: ServiceAccount, name: rook-ceph-system, namespace: rook-ceph}\n") + "---\n" +
			doc("rbac.authorization.k8s.io/v1", "Role", "rook-ceph", "rules:\n- apiGroups: [\"\"]\n  resources: [configmaps]\n  verbs: [get]\n") + "---\n" +
			doc("rbac.authorization.k8s.io/v1", "RoleBinding", "rook-ceph", "roleRef: {kind: Role, name: x}\nsubjects:\n- {kind: ServiceAccount, name: s}\n")),
		"csi operator bundle": create(doc("csi.ceph.io/v1", "OperatorConfig", "rook-ceph", "") + "---\n" + doc("csi.ceph.io/v1", "Driver", "rook-ceph", "")),
		"csi driver create":   create(doc("csi.ceph.io/v1", "Driver", "rook-ceph", "") + "---\n" + doc("v1", "ServiceAccount", "rook-ceph", "")),
		"driver rbac upgrade": apply(doc("v1", "ServiceAccount", "rook-ceph", "") + "---\n" +
			doc("rbac.authorization.k8s.io/v1", "ClusterRole", "", "rules:\n- apiGroups: [\"\"]\n  resources: [persistentvolumes]\n  verbs: [get, create]\n") + "---\n" +
			doc("rbac.authorization.k8s.io/v1", "ClusterRoleBinding", "", "roleRef: {kind: ClusterRole, name: x}\nsubjects:\n- {kind: ServiceAccount, name: ceph-csi-rbd-ctrlplugin-sa, namespace: rook-ceph}\n") + "---\n" +
			doc("rbac.authorization.k8s.io/v1", "Role", "rook-ceph", "rules:\n- apiGroups: [\"\"]\n  resources: [configmaps]\n  verbs: [get]\n") + "---\n" +
			doc("rbac.authorization.k8s.io/v1", "RoleBinding", "rook-ceph", "roleRef: {kind: Role, name: x}\nsubjects:\n- {kind: ServiceAccount, name: s}\n")),
		"workload runs as its own account": create(doc("v1", "ServiceAccount", "rook-ceph", "") + "---\n" +
			doc("apps/v1", "Deployment", "rook-ceph", "spec:\n  template:\n    spec:\n      serviceAccountName: x\n      serviceAccount: x\n      containers:\n      - name: c\n        image: i\n")),
		"workload runs as default":   create(doc("apps/v1", "Deployment", "rook-ceph", "spec:\n  template:\n    spec:\n      serviceAccountName: default\n      automountServiceAccountToken: false\n      containers:\n      - name: c\n        image: i\n")),
		"snapshot controller":        apply(doc("v1", "Namespace", "", "") + "---\n" + doc("apps/v1", "Deployment", "cefiro-snapshot-system", deploymentSpec)),
		"pool create":                create(doc("ceph.rook.io/v1", "CephBlockPool", "rook-ceph", "")),
		"cluster wizard":             create(doc("ceph.rook.io/v1", "CephCluster", "rook-ceph", "") + "---\n" + doc("ceph.rook.io/v1", "CephBlockPool", "rook-ceph", "")),
		"filesystem wizard":          create(doc("ceph.rook.io/v1", "CephFilesystem", "rook-ceph", "")),
		"object store wizard":        create(doc("ceph.rook.io/v1", "CephObjectStore", "rook-ceph", "")),
		"object bucket wizard":       create(doc("objectbucket.io/v1alpha1", "ObjectBucketClaim", "apps", "")),
		"storage class wizard":       create(doc("storage.k8s.io/v1", "StorageClass", "", "")),
		"volume wizard":              create(doc("v1", "PersistentVolumeClaim", "default", "")),
		"snapshot wizards":           create(doc("snapshot.storage.k8s.io/v1", "VolumeSnapshotClass", "", "") + "---\n" + doc("snapshot.storage.k8s.io/v1", "VolumeSnapshot", "apps", "")),
		"group snapshot wizards":     create(doc("groupsnapshot.storage.k8s.io/v1beta1", "VolumeGroupSnapshotClass", "", "") + "---\n" + doc("groupsnapshot.storage.k8s.io/v1beta1", "VolumeGroupSnapshot", "apps", "")),
		"agent-scoped patch":         patch("ceph.rook.io", "CephCluster", "rook-ceph", "merge", `{"spec":{"cephVersion":{"image":"x"}}}`),
		"pool patch":                 patch("ceph.rook.io", "CephBlockPool", "rook-ceph", "merge", `{"spec":{"replicated":{"size":3}}}`),
		"object store patch":         patch("ceph.rook.io", "CephObjectStore", "rook-ceph", "merge", `{"spec":{"gateway":{"instances":2}}}`),
		"object bucket patch":        patch("objectbucket.io", "ObjectBucketClaim", "apps", "merge", `{"spec":{"additionalConfig":{"maxObjects":"1000"}}}`),
		"data pool append":           patch("ceph.rook.io", "CephFilesystem", "rook-ceph", "json", `[{"op":"test","path":"/spec/dataPools/0/name","value":"a"},{"op":"add","path":"/spec/dataPools/-","value":{}}]`),
		"cleanup arming":             patch("ceph.rook.io", "CephCluster", "rook-ceph", "merge", `{"spec":{"cleanupPolicy":{"confirmation":"yes-really-destroy-data"}}}`),
		"storage class patch":        patch("storage.k8s.io", "StorageClass", "", "merge", `{"allowVolumeExpansion":true}`),
		"pvc resize":                 patch("", "PersistentVolumeClaim", "apps", "merge", `{"spec":{"resources":{"requests":{"storage":"2Gi"}}}}`),
		"group snapshot pre-patch":   patch("", "PersistentVolumeClaim", "apps", "merge", `{"metadata":{"labels":{"g":"v"}}}`),
		"snapshot patches":           patch("snapshot.storage.k8s.io", "VolumeSnapshot", "apps", "merge", `{"metadata":{"labels":{"a":"b"}}}`),
		"operator config":            patch("", "ConfigMap", "rook-ceph", "merge", `{"data":{"ROOK_LOG_LEVEL":"DEBUG"}}`),
		"operator deployment":        patch("apps", "Deployment", "rook-ceph", "strategic", `{"spec":{"replicas":1}}`),
		"csi image set":              patch("", "ConfigMap", "rook-ceph", "merge", `{"data":{"plugin":"image"}}`),
		"csi driver settings":        patch("csi.ceph.io", "Driver", "rook-ceph", "merge", `{"spec":{"logLevel":2}}`),
		"csi operator config":        patch("csi.ceph.io", "OperatorConfig", "rook-ceph", "merge", `{"spec":{"driverSpecDefaults":{}}}`),
		"cluster values and cephx":   patch("ceph.rook.io", "CephCluster", "rook-ceph", "merge", `{"spec":{"security":{}}}`),
		"pv finalizer recovery":      patch("", "PersistentVolume", "", "json", `[{"op":"remove","path":"/metadata/finalizers"}]`),
		"content finalizer recover":  patch("snapshot.storage.k8s.io", "VolumeSnapshotContent", "", "merge", `{"metadata":{"finalizers":null}}`),
		"pv delete":                  nameOnlyDelete("", "PersistentVolume", "", false),
		"pv delete pinned":           guardedDelete("", "PersistentVolume", "", false),
		"operator delete":            guardedDelete("apps", "Deployment", "rook-ceph", false),
		"driver delete":              guardedDelete("csi.ceph.io", "Driver", "rook-ceph", false),
		"operator config delete":     guardedDelete("csi.ceph.io", "OperatorConfig", "rook-ceph", false),
		"orphan csidriver":           guardedDelete("storage.k8s.io", "CSIDriver", "", false),
		"csi rbac cleanup":           guardedDelete("rbac.authorization.k8s.io", "ClusterRoleBinding", "", false),
		"csi account cleanup":        guardedDelete("", "ServiceAccount", "rook-ceph", false),
		"cluster cleanup":            guardedDelete("ceph.rook.io", "CephCluster", "rook-ceph", false),
		"object store delete":        guardedDelete("ceph.rook.io", "CephObjectStore", "rook-ceph", false),
		"object store user wizard":   create(doc("ceph.rook.io/v1", "CephObjectStoreUser", "rook-ceph", "spec:\n  store: s3\n  displayName: app\n")),
		"object store user patch":    patch("ceph.rook.io", "CephObjectStoreUser", "rook-ceph", "merge", `{"spec":{"displayName":"x"}}`),
		"object store user delete":   guardedDelete("ceph.rook.io", "CephObjectStoreUser", "rook-ceph", false),
		"bucket topic wizard":        create(doc("ceph.rook.io/v1", "CephBucketTopic", "rook-ceph", "spec:\n  objectStoreName: s3\n  objectStoreNamespace: rook-ceph\n  endpoint:\n    http:\n      uri: http://h:8080/x\n    kafka:\n      uri: kafka://broker:9092\n      userSecretRef: {name: u, key: k}\n")),
		"bucket topic patch":         patch("ceph.rook.io", "CephBucketTopic", "rook-ceph", "merge", `{"spec":{"endpoint":{"amqp":{"uri":"amqps://broker:5671/"}}}}`),
		"bucket topic json patch":    patch("ceph.rook.io", "CephBucketTopic", "rook-ceph", "json", `[{"op":"replace","path":"/spec/endpoint/http/uri","value":"https://h/x"}]`),
		"bucket topic delete":        guardedDelete("ceph.rook.io", "CephBucketTopic", "rook-ceph", false),
		"bucket notification wizard": create(doc("ceph.rook.io/v1", "CephBucketNotification", "rook-ceph", "spec:\n  topic: t\n  events: [s3:ObjectCreated:*]\n")),
		"bucket notification patch":  patch("ceph.rook.io", "CephBucketNotification", "rook-ceph", "merge", `{"spec":{"events":["s3:ObjectRemoved:*"]}}`),
		"bucket notification delete": guardedDelete("ceph.rook.io", "CephBucketNotification", "rook-ceph", false),
		"mirror daemon wizard":       create(doc("ceph.rook.io/v1", "CephRBDMirror", "rook-ceph", "spec:\n  count: 1\n")),
		"mirror daemon count patch":  patch("ceph.rook.io", "CephRBDMirror", "rook-ceph", "merge", `{"spec":{"count":2}}`),
		"object bucket delete":       guardedDelete("objectbucket.io", "ObjectBucketClaim", "apps", false),
		"pvc delete":                 guardedDelete("", "PersistentVolumeClaim", "apps", false),
		"content delete":             guardedDelete("snapshot.storage.k8s.io", "VolumeSnapshotContent", "", false),
		"group snapshot delete":      guardedDelete("groupsnapshot.storage.k8s.io", "VolumeGroupSnapshotClass", "", false),
		"forced pod delete":          guardedDelete("", "Pod", "rook-ceph", true),
		"restart":                    {Payload: &v1.Command_RestartResourceRequest{RestartResourceRequest: &v1.RestartResourceRequest{Kind: "Deployment", Namespace: "rook-ceph", Name: "rook-ceph-mgr-a"}}},
		"reclaim policy":             {Payload: &v1.Command_VolumeReclaimPolicyRequest{VolumeReclaimPolicyRequest: &v1.VolumeReclaimPolicyRequest{Namespace: "apps", ClaimName: "c"}}},
		"generic apply":              {Payload: &v1.Command_GenericApplyYamlRequest{GenericApplyYamlRequest: &v1.ApplyYamlRequest{Yaml: doc("v1", "Secret", "apps", "")}}},
		"generic delete pod":         {Payload: &v1.Command_GenericDeleteResourceRequest{GenericDeleteResourceRequest: &v1.DeleteResourceRequest{Kind: "Pod", Namespace: "rook-ceph", Name: "x"}}},
		"generic update":             {Payload: &v1.Command_GenericUpdateResourceRequest{GenericUpdateResourceRequest: &v1.UpdateResourceRequest{Kind: "ConfigMap", Namespace: "apps", Name: "x", PatchType: "merge", PatchData: `{"data":{"k":"v"}}`}}},
		"reads":                      {Payload: &v1.Command_ListResourcesRequest{ListResourcesRequest: &v1.ListResourcesRequest{Namespace: "kube-system"}}},
		// The admin operations user and the store's two paths (wave 3a, D61 to D63).
		"admin user create":                                     create(adminUserManifest("my-store", "")),
		"admin user create with zone read":                      create(strings.Replace(adminUserManifest("my-store", ""), "    metadata: read\n", "    metadata: read\n    zone: read\n", 1)),
		"admin user create with zone, buckets and usage read":   create(strings.Replace(adminUserManifest("my-store", ""), "    metadata: read\n", "    metadata: read\n    zone: read\n    buckets: read\n    usage: read\n", 1)),
		"admin user guarded delete":                             guardedDeleteIn("ceph.rook.io", "CephObjectStoreUser", agentNamespace, "my-store-cefiro-admin"),
		"store allow list append":                               patchNamed("CephObjectStore", "my-store", "json", `[{"op":"add","path":"/spec/allowUsersInNamespaces/-","value":"cefiro-storage-agent"}]`),
		"store allow list create":                               patchNamed("CephObjectStore", "my-store", "json", `[{"op":"test","path":"/metadata/resourceVersion","value":"7"},{"op":"add","path":"/spec/allowUsersInNamespaces","value":["cefiro-storage-agent"]}]`),
		"store annotation add":                                  patchNamed("CephObjectStore", "my-store", "json", `[{"op":"add","path":"/metadata/annotations/cefiro.io~1admin-operations-user","value":"cefiro-storage-agent/my-store-cefiro-admin"}]`),
		"store annotations create":                              patchNamed("CephObjectStore", "my-store", "json", `[{"op":"test","path":"/metadata/resourceVersion","value":"7"},{"op":"add","path":"/metadata/annotations","value":{"cefiro.io/admin-operations-user":"cefiro-storage-agent/my-store-cefiro-admin"}}]`),
		"store annotations create after a test that none exist": patchNamed("CephObjectStore", "my-store", "json", `[{"op":"test","path":"/metadata/resourceVersion","value":"7"},{"op":"test","path":"/metadata/annotations","value":null},{"op":"add","path":"/metadata/annotations","value":{"cefiro.io/admin-operations-user":"cefiro-storage-agent/my-store-cefiro-admin"}}]`),
		// Multisite (wave 5, criterion 363): the three kinds and the admin user's zone read patch.
		"realm wizard":                      create(doc("ceph.rook.io/v1", "CephObjectRealm", "rook-ceph", "spec:\n  defaultRealm: true\n")),
		"zone group wizard":                 create(doc("ceph.rook.io/v1", "CephObjectZoneGroup", "rook-ceph", "spec:\n  realm: prod\n")),
		"zone wizard":                       create(doc("ceph.rook.io/v1", "CephObjectZone", "rook-ceph", "spec:\n  zoneGroup: eu\n")),
		"multisite chain":                   create(doc("ceph.rook.io/v1", "CephObjectRealm", "rook-ceph", "") + "---\n" + doc("ceph.rook.io/v1", "CephObjectZoneGroup", "rook-ceph", "") + "---\n" + doc("ceph.rook.io/v1", "CephObjectZone", "rook-ceph", "") + "---\n" + doc("ceph.rook.io/v1", "CephObjectStore", "rook-ceph", "")),
		"realm patch":                       patch("ceph.rook.io", "CephObjectRealm", "rook-ceph", "merge", `{"spec":{"defaultRealm":true}}`),
		"zone patch":                        patch("ceph.rook.io", "CephObjectZone", "rook-ceph", "merge", `{"spec":{"customEndpoints":["https://a"]}}`),
		"realm delete":                      guardedDelete("ceph.rook.io", "CephObjectRealm", "rook-ceph", false),
		"zone group delete":                 guardedDelete("ceph.rook.io", "CephObjectZoneGroup", "rook-ceph", false),
		"zone delete":                       guardedDelete("ceph.rook.io", "CephObjectZone", "rook-ceph", false),
		"admin user zone read":              patchIn("CephObjectStoreUser", agentNamespace, "my-store-cefiro-admin", "merge", rgwadmin.GuardedAdminCapsPatch(rgwadmin.AdminUserCapsPatch, "user-uid", "7")),
		"admin user buckets and usage read": patchIn("CephObjectStoreUser", agentNamespace, "my-store-cefiro-admin", "merge", rgwadmin.GuardedAdminCapsPatch(rgwadmin.AdminUserCapsPatchV6, "user-uid", "7")),
		// object-storage-v7 (docs/specs/object-buckets.md, criteria 25 and 26): the buckets write and ratelimit grants.
		"admin user buckets and ratelimit write": patchIn("CephObjectStoreUser", agentNamespace, "my-store-cefiro-admin", "merge", rgwadmin.GuardedAdminCapsPatch(rgwadmin.AdminUserCapsPatchV7, "user-uid", "7")),
		"admin user create with the v7 caps":     create(strings.Replace(adminUserManifest("my-store", ""), "    metadata: read\n", "    metadata: read\n    zone: read\n    buckets: read, write\n    usage: read\n    ratelimit: read, write\n", 1)),
		"store annotation remove":                patchNamed("CephObjectStore", "my-store", "json", `[{"op":"test","path":"/metadata/annotations/cefiro.io~1admin-operations-user","value":"cefiro-storage-agent/my-store-cefiro-admin"},{"op":"remove","path":"/metadata/annotations/cefiro.io~1admin-operations-user"}]`),
	}
}

func guardedDeleteIn(group, kind, namespace, name string) *v1.Command {
	return &v1.Command{Payload: &v1.Command_DeleteResourceIfUidRequest{DeleteResourceIfUidRequest: &v1.GuardedDeleteResourceRequest{
		Resource:    &v1.DeleteResourceRequest{Group: group, ApiVersion: "v1", Kind: kind, Namespace: namespace, Name: name},
		ExpectedUid: "uid",
	}}}
}

func patchIn(kind, namespace, name, patchType, data string) *v1.Command {
	return &v1.Command{Payload: &v1.Command_UpdateResourceRequest{UpdateResourceRequest: &v1.UpdateResourceRequest{
		Group: "ceph.rook.io", ApiVersion: "v1", Kind: kind, Namespace: namespace, Name: name, PatchType: patchType, PatchData: data,
	}}}
}

func patchNamed(kind, name, patchType, data string) *v1.Command {
	return &v1.Command{Payload: &v1.Command_UpdateResourceRequest{UpdateResourceRequest: &v1.UpdateResourceRequest{
		Group: "ceph.rook.io", ApiVersion: "v1", Kind: kind, Namespace: "rook-ceph", Name: name, PatchType: patchType, PatchData: data,
	}}}
}

// adminUserManifest renders the admin user manifest of store; mutate, when not
// empty, replaces one fragment of it (a refusal case).
func adminUserManifest(store, extraSpec string) string {
	return "apiVersion: ceph.rook.io/v1\nkind: CephObjectStoreUser\nmetadata:\n  name: " + store + "-cefiro-admin\n  namespace: " + agentNamespace +
		"\n  labels:\n    app.kubernetes.io/managed-by: cefiro\n    cefiro.io/admin-operations: \"true\"\nspec:\n  store: " + store +
		"\n  clusterNamespace: rook-ceph\n  displayName: Cefiro admin operations\n  capabilities:\n    users: read, write\n    metadata: read\n" + extraSpec
}

// The mirror daemon's two writes (docs/specs/mirroring.md, criteria 32 and 33;
// mirroring-setup.md, criterion 13): the create of one CephRBDMirror, by the
// rbdmirror wizard and by a setup's daemon steps, and the patch of its count.
// Its delete is the editor's (POST /agents/{id}/resources/delete), so no
// feature delete of the kind is in scope and none of these widens the others.
func TestCommandScopeAdmitsTheMirrorDaemonCreateAndPatchOnly(t *testing.T) {
	daemon := doc("ceph.rook.io/v1", "CephRBDMirror", "rook-ceph", "spec:\n  count: 1\n")
	for name, cmd := range map[string]*v1.Command{
		"wizard and setup create": create(daemon),
		"count patch":             patch("ceph.rook.io", "CephRBDMirror", "rook-ceph", "merge", `{"spec":{"count":2}}`),
		"count json patch":        patch("ceph.rook.io", "CephRBDMirror", "rook-ceph", "json", `[{"op":"replace","path":"/spec/count","value":2}]`),
		"labels patch":            patch("ceph.rook.io", "CephRBDMirror", "rook-ceph", "merge", `{"metadata":{"labels":{"c":"d"}}}`),
	} {
		t.Run("admits "+name, func(t *testing.T) {
			require.NoError(t, ValidateCommandScope(cmd, testScope))
			require.NoError(t, ValidateCommandScope(cmd, CommandScope{}), "the API judges it with an empty scope")
		})
	}
	for name, cmd := range map[string]*v1.Command{
		"forced guarded delete":          guardedDelete("ceph.rook.io", "CephRBDMirror", "rook-ceph", true),
		"guarded delete in the agent ns": guardedDelete("ceph.rook.io", "CephRBDMirror", agentNamespace, false),
		"name-only delete":               nameOnlyDelete("ceph.rook.io", "CephRBDMirror", "rook-ceph", false),
		"finalizer patch":                patch("ceph.rook.io", "CephRBDMirror", "rook-ceph", "merge", `{"metadata":{"finalizers":null}}`),
		"reserved namespace":             create(doc("ceph.rook.io/v1", "CephRBDMirror", agentNamespace, "spec:\n  count: 1\n")),
		"system namespace":               create(doc("ceph.rook.io/v1", "CephRBDMirror", "kube-system", "spec:\n  count: 1\n")),
		"patch in the agent ns":          patch("ceph.rook.io", "CephRBDMirror", agentNamespace, "merge", `{"spec":{"count":2}}`),
		"other group":                    create(doc("example.com/v1", "CephRBDMirror", "rook-ceph", "spec:\n  count: 1\n")),
		"the filesystem daemon":          create(doc("ceph.rook.io/v1", "CephFilesystemMirror", "rook-ceph", "spec: {}\n")),
	} {
		t.Run("refuses "+name, func(t *testing.T) {
			require.ErrorIs(t, ValidateCommandScope(cmd, testScope), ErrOutsideCommandScope)
		})
	}
	// The editor still deletes it, and the kind stays out of the delete
	// routes' kinds: its one guarded delete is the retirement's, which the
	// agent runs behind the live gate that proves the cluster dead
	// (criterion 88).
	assert.False(t, guardedDeleteKinds[groupKind{rookGroup, "CephRBDMirror"}])
	assert.True(t, RetirementGatedDelete(rookGroup, "CephRBDMirror"))
	assert.NoError(t, ValidateCommandScope(guardedDelete("ceph.rook.io", "CephRBDMirror", "rook-ceph", false), testScope))
	assert.NoError(t, ValidateCommandScope(&v1.Command{Payload: &v1.Command_GenericDeleteResourceRequest{GenericDeleteResourceRequest: &v1.DeleteResourceRequest{
		Group: "ceph.rook.io", ApiVersion: "v1", Kind: "CephRBDMirror", Namespace: "rook-ceph", Name: "m"}}}, testScope))
}

// A CephObjectStore that sets no host access, and a patch of its gateway
// instances, are admitted (docs/specs/kubernetes-writes.md, criterion 73).
func TestCommandScopeAdmitsObjectStoreWithoutHostAccess(t *testing.T) {
	for name, cmd := range map[string]*v1.Command{
		"plain store":        create(doc("ceph.rook.io/v1", "CephObjectStore", "rook-ceph", "spec:\n  gateway:\n    port: 80\n    instances: 1\n")),
		"host network false": create(doc("ceph.rook.io/v1", "CephObjectStore", "rook-ceph", "spec:\n  gateway:\n    hostNetwork: false\n")),
		"configmap mount":    create(doc("ceph.rook.io/v1", "CephObjectStore", "rook-ceph", "spec:\n  gateway:\n    additionalVolumeMounts:\n    - subPath: x\n      volumeSource:\n        configMap: {name: c}\n")),
		"preserve pools":     patch("ceph.rook.io", "CephObjectStore", "rook-ceph", "json", `[{"op":"replace","path":"/spec/preservePoolsOnDelete","value":true}]`),
	} {
		t.Run(name, func(t *testing.T) {
			if err := ValidateCommandScope(cmd, testScope); err != nil {
				t.Fatalf("refused: %v", err)
			}
		})
	}
}

func TestCommandScopeRefusals(t *testing.T) {
	for name, cmd := range scopeRefusals() {
		t.Run(name, func(t *testing.T) {
			err := ValidateCommandScope(cmd, testScope)
			if err == nil {
				t.Fatal("admitted")
			}
			if name != "empty manifest" && !errors.Is(err, ErrOutsideCommandScope) {
				t.Fatalf("refusal is not a scope error: %v", err)
			}
		})
	}
}

// scopeRefusals is every write the agent write scope refuses, by reason.
func scopeRefusals() map[string]*v1.Command {
	privileged := func(field string) string {
		return "spec:\n  template:\n    spec:\n" + field
	}
	adminUser := adminUserManifest("my-store", "")
	storeNamed := func(data string) *v1.Command { return patchNamed("CephObjectStore", "my-store", "json", data) }
	return map[string]*v1.Command{
		"admin user other name":                     create(strings.Replace(adminUser, "name: my-store-cefiro-admin", "name: my-user", 1)),
		"admin user other store":                    create(strings.Replace(adminUser, "  store: my-store", "  store: other", 1)),
		"admin user zone write":                     create(strings.Replace(adminUserManifest("my-store", ""), "    metadata: read\n", "    metadata: read\n    zone: write\n", 1)),
		"admin user zone read and buckets write":    create(strings.Replace(adminUserManifest("my-store", ""), "    metadata: read\n", "    metadata: read\n    zone: read\n    buckets: write\n", 1)),
		"admin user buckets read":                   create(strings.Replace(adminUser, "    metadata: read\n", "    metadata: read\n    buckets: read\n", 1)),
		"admin user zone and buckets read":          create(strings.Replace(adminUserManifest("my-store", ""), "    metadata: read\n", "    metadata: read\n    zone: read\n    buckets: read\n", 1)),
		"admin user zone and usage read":            create(strings.Replace(adminUserManifest("my-store", ""), "    metadata: read\n", "    metadata: read\n    zone: read\n    usage: read\n", 1)),
		"admin user buckets and usage read":         create(strings.Replace(adminUser, "    metadata: read\n", "    metadata: read\n    buckets: read\n    usage: read\n", 1)),
		"admin user usage write":                    create(strings.Replace(adminUserManifest("my-store", ""), "    metadata: read\n", "    metadata: read\n    zone: read\n    buckets: read\n    usage: write\n", 1)),
		"admin user quotas":                         create(adminUser + "  quotas:\n    maxBuckets: 1\n"),
		"admin user keys":                           create(adminUser + "  keys:\n  - accessKeyRef: {name: a, key: b}\n"),
		"admin user users star":                     create(strings.Replace(adminUser, "users: read, write", "users: \"*\"", 1)),
		"admin user other display name":             create(strings.Replace(adminUser, "Cefiro admin operations", "x", 1)),
		"admin user no label":                       create(strings.Replace(adminUser, "    cefiro.io/admin-operations: \"true\"\n", "", 1)),
		"admin user second document":                create(adminUser + "---\n" + adminUser),
		"admin user with a configmap":               create(adminUser + "---\n" + doc("v1", "ConfigMap", agentNamespace, "")),
		"admin user applied":                        apply(adminUser),
		"admin user in kube-system":                 create(strings.Replace(adminUser, "namespace: "+agentNamespace, "namespace: kube-system", 1)),
		"admin user patch":                          {Payload: &v1.Command_UpdateResourceRequest{UpdateResourceRequest: &v1.UpdateResourceRequest{Group: "ceph.rook.io", ApiVersion: "v1", Kind: "CephObjectStoreUser", Namespace: agentNamespace, Name: "my-store-cefiro-admin", PatchType: "json", PatchData: `[{"op":"replace","path":"/spec/capabilities/users","value":"*"}]`}}},
		"admin permissions without identity":        patchIn("CephObjectStoreUser", agentNamespace, "my-store-cefiro-admin", "merge", rgwadmin.AdminUserCapsPatchV7),
		"admin zone read, other name":               patchIn("CephObjectStoreUser", agentNamespace, "my-user", "merge", rgwadmin.GuardedAdminCapsPatch(rgwadmin.AdminUserCapsPatch, "user-uid", "7")),
		"admin zone read, json patch":               patchIn("CephObjectStoreUser", agentNamespace, "my-store-cefiro-admin", "json", `[{"op":"add","path":"/spec/capabilities/zone","value":"read"}]`),
		"admin zone write":                          patchIn("CephObjectStoreUser", agentNamespace, "my-store-cefiro-admin", "merge", `{"spec":{"capabilities":{"zone":"*"}}}`),
		"admin zone read and users":                 patchIn("CephObjectStoreUser", agentNamespace, "my-store-cefiro-admin", "merge", `{"spec":{"capabilities":{"zone":"read","users":"*"}}}`),
		"admin zone read twice":                     patchIn("CephObjectStoreUser", agentNamespace, "my-store-cefiro-admin", "merge", `{"spec":{"capabilities":{"zone":"write"},"capabilities":{"zone":"read"}}}`),
		"admin buckets and zone read without usage": patchIn("CephObjectStoreUser", agentNamespace, "my-store-cefiro-admin", "merge", `{"spec":{"capabilities":{"buckets":"read","zone":"read"}}}`),
		"admin usage read alone":                    patchIn("CephObjectStoreUser", agentNamespace, "my-store-cefiro-admin", "merge", `{"spec":{"capabilities":{"usage":"read"}}}`),
		"admin usage write":                         patchIn("CephObjectStoreUser", agentNamespace, "my-store-cefiro-admin", "merge", `{"spec":{"capabilities":{"buckets":"read","usage":"*","zone":"read"}}}`),
		"admin buckets read alone":                  patchIn("CephObjectStoreUser", agentNamespace, "my-store-cefiro-admin", "merge", `{"spec":{"capabilities":{"buckets":"read"}}}`),
		"admin buckets write":                       patchIn("CephObjectStoreUser", agentNamespace, "my-store-cefiro-admin", "merge", `{"spec":{"capabilities":{"buckets":"*","zone":"read"}}}`),
		"admin buckets read and users":              patchIn("CephObjectStoreUser", agentNamespace, "my-store-cefiro-admin", "merge", `{"spec":{"capabilities":{"buckets":"read","users":"*","zone":"read"}}}`),
		"admin buckets read, json patch":            patchIn("CephObjectStoreUser", agentNamespace, "my-store-cefiro-admin", "json", `[{"op":"add","path":"/spec/capabilities/buckets","value":"read"}]`),
		"admin buckets read, other name":            patchIn("CephObjectStoreUser", agentNamespace, "my-user", "merge", rgwadmin.GuardedAdminCapsPatch(rgwadmin.AdminUserCapsPatchV6, "user-uid", "7")),
		// The v7 grants only as a whole, on the admin user of the store, in the agent's namespace.
		"v7 patch, other name":                            patchIn("CephObjectStoreUser", agentNamespace, "my-user", "merge", rgwadmin.GuardedAdminCapsPatch(rgwadmin.AdminUserCapsPatchV7, "user-uid", "7")),
		"v7 patch, bare suffix":                           patchIn("CephObjectStoreUser", agentNamespace, "-cefiro-admin", "merge", rgwadmin.GuardedAdminCapsPatch(rgwadmin.AdminUserCapsPatchV7, "user-uid", "7")),
		"v7 patch on a store":                             patchIn("CephObjectStore", agentNamespace, "my-store-cefiro-admin", "merge", rgwadmin.GuardedAdminCapsPatch(rgwadmin.AdminUserCapsPatchV7, "user-uid", "7")),
		"v7 patch, json patch":                            patchIn("CephObjectStoreUser", agentNamespace, "my-store-cefiro-admin", "json", `[{"op":"add","path":"/spec/capabilities/ratelimit","value":"read, write"}]`),
		"v7 patch, buckets write alone":                   patchIn("CephObjectStoreUser", agentNamespace, "my-store-cefiro-admin", "merge", `{"spec":{"capabilities":{"buckets":"write","ratelimit":"read, write","usage":"read","zone":"read"}}}`),
		"v7 patch, ratelimit read":                        patchIn("CephObjectStoreUser", agentNamespace, "my-store-cefiro-admin", "merge", `{"spec":{"capabilities":{"buckets":"read, write","ratelimit":"read","usage":"read","zone":"read"}}}`),
		"v7 patch, ratelimit star":                        patchIn("CephObjectStoreUser", agentNamespace, "my-store-cefiro-admin", "merge", `{"spec":{"capabilities":{"buckets":"read, write","ratelimit":"*","usage":"read","zone":"read"}}}`),
		"v7 patch, an extra capability":                   patchIn("CephObjectStoreUser", agentNamespace, "my-store-cefiro-admin", "merge", `{"spec":{"capabilities":{"buckets":"read, write","ratelimit":"read, write","usage":"read","users":"*","zone":"read"}}}`),
		"v7 patch, without usage":                         patchIn("CephObjectStoreUser", agentNamespace, "my-store-cefiro-admin", "merge", `{"spec":{"capabilities":{"buckets":"read, write","ratelimit":"read, write","zone":"read"}}}`),
		"v7 patch with a store spec":                      patchIn("CephObjectStoreUser", agentNamespace, "my-store-cefiro-admin", "merge", `{"spec":{"store":"other","capabilities":{"buckets":"read, write","ratelimit":"read, write","usage":"read","zone":"read"}}}`),
		"admin user create, buckets write alone":          create(strings.Replace(adminUserManifest("my-store", ""), "    metadata: read\n", "    metadata: read\n    zone: read\n    buckets: write\n    usage: read\n    ratelimit: read, write\n", 1)),
		"admin user create, ratelimit read":               create(strings.Replace(adminUserManifest("my-store", ""), "    metadata: read\n", "    metadata: read\n    zone: read\n    buckets: read, write\n    usage: read\n    ratelimit: read\n", 1)),
		"admin user create, buckets star":                 create(strings.Replace(adminUserManifest("my-store", ""), "    metadata: read\n", "    metadata: read\n    zone: read\n    buckets: \"*\"\n    usage: read\n    ratelimit: read, write\n", 1)),
		"admin user create with the v7 caps and info":     create(strings.Replace(adminUserManifest("my-store", ""), "    metadata: read\n", "    metadata: read\n    zone: read\n    buckets: read, write\n    usage: read\n    ratelimit: read, write\n    info: read\n", 1)),
		"admin user create with ratelimit alone":          create(strings.Replace(adminUserManifest("my-store", ""), "    metadata: read\n", "    metadata: read\n    ratelimit: read, write\n", 1)),
		"admin user create with the v7 caps, other name":  create(strings.Replace(strings.Replace(adminUserManifest("my-store", ""), "name: my-store-cefiro-admin", "name: my-user", 1), "    metadata: read\n", "    metadata: read\n    zone: read\n    buckets: read, write\n    usage: read\n    ratelimit: read, write\n", 1)),
		"admin buckets read on a store":                   patchIn("CephObjectStore", agentNamespace, "my-store-cefiro-admin", "merge", rgwadmin.GuardedAdminCapsPatch(rgwadmin.AdminUserCapsPatchV6, "user-uid", "7")),
		"admin zone read, bare suffix":                    patchIn("CephObjectStoreUser", agentNamespace, "-cefiro-admin", "merge", rgwadmin.GuardedAdminCapsPatch(rgwadmin.AdminUserCapsPatch, "user-uid", "7")),
		"admin zone read on a store":                      patchIn("CephObjectStore", agentNamespace, "my-store-cefiro-admin", "merge", rgwadmin.GuardedAdminCapsPatch(rgwadmin.AdminUserCapsPatch, "user-uid", "7")),
		"admin user merge patch":                          patch("ceph.rook.io", "CephObjectStoreUser", agentNamespace, "merge", `{"spec":{"capabilities":{"users":"*"}}}`),
		"admin user delete forced":                        guardedDelete("ceph.rook.io", "CephObjectStoreUser", agentNamespace, true),
		"other user delete in agent ns":                   guardedDeleteIn("ceph.rook.io", "CephObjectStoreUser", agentNamespace, "my-user"),
		"other kind delete in agent ns":                   guardedDeleteIn("ceph.rook.io", "CephObjectStore", agentNamespace, "my-store-cefiro-admin"),
		"allow list another namespace":                    storeNamed(`[{"op":"add","path":"/spec/allowUsersInNamespaces/-","value":"other"}]`),
		"allow list star":                                 storeNamed(`[{"op":"add","path":"/spec/allowUsersInNamespaces/-","value":"*"}]`),
		"allow list replaced":                             storeNamed(`[{"op":"replace","path":"/spec/allowUsersInNamespaces","value":["cefiro-storage-agent"]}]`),
		"allow list without test":                         storeNamed(`[{"op":"add","path":"/spec/allowUsersInNamespaces","value":["cefiro-storage-agent"]}]`),
		"allow list removed":                              storeNamed(`[{"op":"remove","path":"/spec/allowUsersInNamespaces/0"}]`),
		"allow list moved":                                storeNamed(`[{"op":"move","from":"/spec/allowUsersInNamespaces","path":"/spec/x"}]`),
		"whole spec replaced":                             storeNamed(`[{"op":"replace","path":"/spec","value":{}}]`),
		"allow list merge patch":                          patchNamed("CephObjectStore", "my-store", "merge", `{"spec":{"allowUsersInNamespaces":["cefiro-storage-agent"]}}`),
		"annotation another value":                        storeNamed(`[{"op":"add","path":"/metadata/annotations/cefiro.io~1admin-operations-user","value":"other/x-cefiro-admin"}]`),
		"annotation of another store":                     storeNamed(`[{"op":"add","path":"/metadata/annotations/cefiro.io~1admin-operations-user","value":"cefiro-storage-agent/other-cefiro-admin"}]`),
		"annotation removal without test":                 storeNamed(`[{"op":"remove","path":"/metadata/annotations/cefiro.io~1admin-operations-user"}]`),
		"annotations object without test":                 storeNamed(`[{"op":"add","path":"/metadata/annotations","value":{"cefiro.io/admin-operations-user":"cefiro-storage-agent/my-store-cefiro-admin"}}]`),
		"annotations object with another":                 storeNamed(`[{"op":"test","path":"/metadata/resourceVersion","value":"7"},{"op":"add","path":"/metadata/annotations","value":{"cefiro.io/admin-operations-user":"cefiro-storage-agent/my-store-cefiro-admin","x":"y"}}]`),
		"annotation replaced":                             storeNamed(`[{"op":"replace","path":"/metadata/annotations/cefiro.io~1admin-operations-user","value":"cefiro-storage-agent/my-store-cefiro-admin"}]`),
		"annotation merge patch":                          patchNamed("CephObjectStore", "my-store", "merge", `{"metadata":{"annotations":{"cefiro.io/admin-operations-user":"cefiro-storage-agent/my-store-cefiro-admin"}}}`),
		"annotations nulled by merge patch":               patchNamed("CephObjectStore", "my-store", "merge", `{"metadata":{"annotations":null}}`),
		"lowercase kind patch":                            patch("apps", "deployment", "rook-ceph", "merge", `{"spec":{"template":{"spec":{"hostNetwork":true}}}}`),
		"lowercase pod apply":                             apply(doc("v1", "pod", "rook-ceph", "")),
		"pod apply":                                       apply(doc("v1", "Pod", "rook-ceph", "")),
		"pod create":                                      create(doc("v1", "Pod", "rook-ceph", "")),
		"pod in a list":                                   apply("apiVersion: v1\nkind: List\nitems:\n- apiVersion: v1\n  kind: Pod\n  metadata: {name: x, namespace: rook-ceph}\n"),
		"generic pod apply":                               {Payload: &v1.Command_GenericApplyYamlRequest{GenericApplyYamlRequest: &v1.ApplyYamlRequest{Yaml: doc("v1", "Pod", "apps", "")}}},
		"kube-system apply":                               apply(doc("v1", "ConfigMap", "kube-system", "")),
		"own namespace apply":                             apply(doc("v1", "ConfigMap", agentNamespace, "")),
		"own namespace object":                            apply("apiVersion: v1\nkind: Namespace\nmetadata:\n  name: " + agentNamespace + "\n"),
		"kube-public namespace":                           create("apiVersion: v1\nkind: Namespace\nmetadata:\n  name: kube-public\n"),
		"secret apply":                                    apply(doc("v1", "Secret", "rook-ceph", "")),
		"daemonset apply":                                 apply(doc("apps/v1", "DaemonSet", "rook-ceph", "")),
		"webhook apply":                                   apply(doc("admissionregistration.k8s.io/v1", "MutatingWebhookConfiguration", "", "")),
		"finalizers in manifest":                          apply("apiVersion: ceph.rook.io/v1\nkind: CephCluster\nmetadata:\n  name: x\n  namespace: rook-ceph\n  finalizers: [a]\n"),
		"hostPath deployment":                             apply(doc("apps/v1", "Deployment", "rook-ceph", privileged("      volumes:\n      - name: root\n        hostPath: {path: /}\n"))),
		"hostPID deployment":                              apply(doc("apps/v1", "Deployment", "rook-ceph", privileged("      hostPID: true\n"))),
		"hostNetwork deployment":                          create(doc("apps/v1", "Deployment", "rook-ceph", privileged("      hostNetwork: true\n"))),
		"privileged deployment":                           apply(doc("apps/v1", "Deployment", "rook-ceph", privileged("      initContainers:\n      - name: c\n        securityContext: {privileged: true}\n"))),
		"capability deployment":                           apply(doc("apps/v1", "Deployment", "rook-ceph", privileged("      containers:\n      - name: c\n        securityContext: {capabilities: {add: [SYS_ADMIN]}}\n"))),
		"generic hostPath":                                {Payload: &v1.Command_GenericApplyYamlRequest{GenericApplyYamlRequest: &v1.ApplyYamlRequest{Yaml: doc("batch/v1", "CronJob", "apps", "spec:\n  jobTemplate:\n    spec:\n      template:\n        spec:\n          volumes:\n          - hostPath: {path: /}\n")}}},
		"cluster-admin binding":                           apply(doc("rbac.authorization.k8s.io/v1", "ClusterRoleBinding", "", "roleRef: {kind: ClusterRole, name: cluster-admin}\nsubjects:\n- {kind: ServiceAccount, name: s, namespace: rook-ceph}\n")),
		"system role binding":                             apply(doc("rbac.authorization.k8s.io/v1", "RoleBinding", "rook-ceph", "roleRef: {kind: ClusterRole, name: \"system:node\"}\n")),
		"namespaceless role bound from another namespace": apply(doc("rbac.authorization.k8s.io/v1", "Role", "", "rules:\n- apiGroups: [\"\"]\n  resources: [configmaps]\n  verbs: [get]\n") + "---\n" + doc("rbac.authorization.k8s.io/v1", "RoleBinding", "other", "roleRef: {apiGroup: rbac.authorization.k8s.io, kind: role, name: x}\nsubjects:\n- {kind: ServiceAccount, name: s, namespace: other}\n")),
		"user binding":                                    apply(doc("rbac.authorization.k8s.io/v1", "ClusterRole", "", "") + "---\n" + doc("rbac.authorization.k8s.io/v1", "ClusterRoleBinding", "", "roleRef: {kind: ClusterRole, name: x}\nsubjects:\n- {kind: User, name: mallory}\n")),
		"agent account binding":                           apply(doc("rbac.authorization.k8s.io/v1", "ClusterRole", "", "") + "---\n" + doc("rbac.authorization.k8s.io/v1", "ClusterRoleBinding", "", "roleRef: {kind: ClusterRole, name: x}\nsubjects:\n- {kind: ServiceAccount, name: cefiro-storage-agent, namespace: "+agentNamespace+"}\n")),
		"binding an existing role":                        apply(doc("rbac.authorization.k8s.io/v1", "ClusterRoleBinding", "", "roleRef: {kind: ClusterRole, name: cefiro-storage-agent-cefiro-storage-agent-operator-install}\nsubjects:\n- {kind: ServiceAccount, name: evil, namespace: evil}\n")),
		"binding a rules-less role":                       apply(doc("rbac.authorization.k8s.io/v1", "ClusterRole", "", "") + "---\n" + doc("rbac.authorization.k8s.io/v1", "ClusterRoleBinding", "", "roleRef: {kind: ClusterRole, name: x}\nsubjects:\n- {kind: ServiceAccount, name: evil, namespace: evil}\n")),
		"binding an empty-rules role":                     apply(doc("rbac.authorization.k8s.io/v1", "Role", "rook-ceph", "rules: []\n") + "---\n" + doc("rbac.authorization.k8s.io/v1", "RoleBinding", "rook-ceph", "roleRef: {kind: Role, name: x}\nsubjects:\n- {kind: ServiceAccount, name: s}\n")),
		"generic rules-less binding":                      {Payload: &v1.Command_GenericApplyYamlRequest{GenericApplyYamlRequest: &v1.ApplyYamlRequest{Yaml: doc("rbac.authorization.k8s.io/v1", "ClusterRole", "", "") + "---\n" + doc("rbac.authorization.k8s.io/v1", "ClusterRoleBinding", "", "roleRef: {kind: ClusterRole, name: x}\nsubjects:\n- {kind: ServiceAccount, name: evil, namespace: evil}\n")}}},
		"role of another namespace":                       apply(doc("rbac.authorization.k8s.io/v1", "Role", "apps", "rules:\n- apiGroups: [\"\"]\n  resources: [configmaps]\n  verbs: [get]\n") + "---\n" + doc("rbac.authorization.k8s.io/v1", "RoleBinding", "rook-ceph", "roleRef: {kind: Role, name: x}\nsubjects:\n- {kind: ServiceAccount, name: s}\n")),
		"borrowed service account":                        apply(doc("apps/v1", "Deployment", "rook-ceph", privileged("      serviceAccountName: rook-ceph-system\n"))),
		"borrowed legacy account":                         create(doc("apps/v1", "Deployment", "rook-ceph", privileged("      serviceAccount: rook-ceph-system\n"))),
		"account of another namespace":                    apply(doc("v1", "ServiceAccount", "other", "") + "---\n" + doc("apps/v1", "Deployment", "rook-ceph", privileged("      serviceAccountName: x\n"))),
		"generic borrowed account":                        {Payload: &v1.Command_GenericApplyYamlRequest{GenericApplyYamlRequest: &v1.ApplyYamlRequest{Yaml: doc("batch/v1", "CronJob", "rook-ceph", "spec:\n  jobTemplate:\n    spec:\n      template:\n        spec:\n          serviceAccountName: rook-ceph-system\n")}}},
		"patch sets service account":                      patch("apps", "Deployment", "rook-ceph", "strategic", `{"spec":{"template":{"spec":{"serviceAccountName":"rook-ceph-system"}}}}`),
		"json patch service account":                      patch("apps", "Deployment", "rook-ceph", "json", `[{"op":"replace","path":"/spec/template/spec/serviceAccount","value":"rook-ceph-system"}]`),
		"patch automount token":                           patch("apps", "Deployment", "rook-ceph", "merge", `{"spec":{"template":{"spec":{"automountServiceAccountToken":true}}}}`),
		"generic patch account":                           {Payload: &v1.Command_GenericUpdateResourceRequest{GenericUpdateResourceRequest: &v1.UpdateResourceRequest{Group: "apps", Kind: "StatefulSet", Namespace: "rook-ceph", Name: "d", PatchType: "merge", PatchData: `{"spec":{"template":{"spec":{"serviceAccountName":"rook-ceph-system"}}}}`}}},
		"generic cluster-admin":                           {Payload: &v1.Command_GenericApplyYamlRequest{GenericApplyYamlRequest: &v1.ApplyYamlRequest{Yaml: doc("rbac.authorization.k8s.io/v1", "ClusterRoleBinding", "", "roleRef: {kind: ClusterRole, name: cluster-admin}\nsubjects:\n- {kind: User, name: attacker}\n")}}},
		"generic rbac patch":                              {Payload: &v1.Command_GenericUpdateResourceRequest{GenericUpdateResourceRequest: &v1.UpdateResourceRequest{Group: "rbac.authorization.k8s.io", Kind: "ClusterRoleBinding", Name: "cluster-admin", PatchType: "json", PatchData: `[{"op":"add","path":"/subjects/-","value":{"kind":"User","name":"a"}}]`}}},
		"look-alike namespace":                            {Payload: &v1.Command_GenericApplyYamlRequest{GenericApplyYamlRequest: &v1.ApplyYamlRequest{Yaml: "apiVersion: x.example/v1\nkind: Namespace\nmetadata:\n  name: kube-system\n"}}},
		"list in reserved namespace":                      {Payload: &v1.Command_GenericApplyYamlRequest{GenericApplyYamlRequest: &v1.ApplyYamlRequest{Yaml: "apiVersion: x.example/v1\nkind: List\nmetadata: {name: a, namespace: kube-system}\nitems: []\n"}}},
		"legacy list":                                     apply("apiVersion: v1\nkind: List\nitems:\n- apiVersion: v1\n  kind: ConfigMap\n  metadata: {name: x, namespace: rook-ceph}\n"),
		"windows host process":                            apply(doc("apps/v1", "Deployment", "rook-ceph", privileged("      securityContext: {windowsOptions: {hostProcess: true}}\n"))),
		"patch adds hostPath":                             patch("apps", "Deployment", "rook-ceph", "strategic", `{"spec":{"template":{"spec":{"volumes":[{"name":"h","hostPath":{"path":"/"}}]}}}}`),
		"patch adds privileged":                           patch("apps", "Deployment", "rook-ceph", "json", `[{"op":"add","path":"/spec/template/spec/containers/0/securityContext/privileged","value":true}]`),
		"generic patch hostPID":                           {Payload: &v1.Command_GenericUpdateResourceRequest{GenericUpdateResourceRequest: &v1.UpdateResourceRequest{Group: "apps", Kind: "DaemonSet", Namespace: "apps", Name: "d", PatchType: "merge", PatchData: `{"spec":{"template":{"spec":{"hostPID":true}}}}`}}},
		"delete system binding":                           guardedDeleteNamed("rbac.authorization.k8s.io", "ClusterRoleBinding", "system:node-proxier"),
		"generic delete cluster-admin":                    {Payload: &v1.Command_GenericDeleteResourceRequest{GenericDeleteResourceRequest: &v1.DeleteResourceRequest{Group: "rbac.authorization.k8s.io", Kind: "ClusterRole", Name: "cluster-admin"}}},
		"wildcard role":                                   apply(doc("rbac.authorization.k8s.io/v1", "ClusterRole", "", "rules:\n- apiGroups: [\"*\"]\n  resources: [pods]\n  verbs: [get]\n")),
		"wildcard verbs":                                  apply(doc("rbac.authorization.k8s.io/v1", "Role", "rook-ceph", "rules:\n- apiGroups: [\"\"]\n  resources: [pods]\n  verbs: [\"*\"]\n")),
		"escalate role":                                   apply(doc("rbac.authorization.k8s.io/v1", "ClusterRole", "", "rules:\n- apiGroups: [rbac.authorization.k8s.io]\n  resources: [clusterroles]\n  verbs: [escalate]\n")),
		"aggregated role":                                 apply(doc("rbac.authorization.k8s.io/v1", "ClusterRole", "", "aggregationRule: {clusterRoleSelectors: [{}]}\n")),
		"empty manifest":                                  apply(""),
		"namespace delete by name":                        nameOnlyDelete("", "Namespace", "", false),
		"crd delete by name":                              nameOnlyDelete("apiextensions.k8s.io", "CustomResourceDefinition", "", false),
		"pvc delete by name":                              nameOnlyDelete("", "PersistentVolumeClaim", "apps", false),
		"pv forced by name":                               nameOnlyDelete("", "PersistentVolume", "", true),
		"pinned pv forced":                                guardedDelete("", "PersistentVolume", "", true),
		"guarded namespace delete":                        guardedDelete("", "Namespace", "", false),
		"guarded crd delete":                              guardedDelete("apiextensions.k8s.io", "CustomResourceDefinition", "", false),
		"guarded forced cluster":                          guardedDelete("ceph.rook.io", "CephCluster", "rook-ceph", true),
		"guarded kube-system pod":                         guardedDelete("", "Pod", "kube-system", true),
		"guarded own namespace":                           guardedDelete("", "ServiceAccount", agentNamespace, false),
		"guarded without resource":                        {Payload: &v1.Command_DeleteResourceIfUidRequest{DeleteResourceIfUidRequest: &v1.GuardedDeleteResourceRequest{ExpectedUid: "uid"}}},
		"finalizer strip configmap":                       patch("", "ConfigMap", "rook-ceph", "merge", `{"metadata":{"finalizers":null}}`),
		"finalizer strip cluster":                         patch("ceph.rook.io", "CephCluster", "rook-ceph", "json", `[{"op":"remove","path":"/metadata/finalizers"}]`),
		"metadata replace pvc":                            patch("", "PersistentVolumeClaim", "apps", "merge", `{"metadata":null}`),
		"node patch":                                      patch("", "Node", "", "merge", `{"spec":{"unschedulable":true}}`),
		"secret patch":                                    patch("", "Secret", "rook-ceph", "merge", `{"data":{}}`),
		"namespace patch":                                 patch("", "Namespace", "", "merge", `{"metadata":{"labels":{}}}`),
		"kube-system configmap":                           patch("", "ConfigMap", "kube-system", "merge", `{"data":{}}`),
		"own namespace configmap":                         patch("", "ConfigMap", agentNamespace, "merge", `{"data":{}}`),
		"generic update own ns":                           {Payload: &v1.Command_GenericUpdateResourceRequest{GenericUpdateResourceRequest: &v1.UpdateResourceRequest{Kind: "ConfigMap", Namespace: agentNamespace, Name: "x"}}},
		"generic update kube ns":                          {Payload: &v1.Command_GenericUpdateResourceRequest{GenericUpdateResourceRequest: &v1.UpdateResourceRequest{Kind: "Namespace", Name: "kube-system"}}},
		"generic delete kube-node":                        {Payload: &v1.Command_GenericDeleteResourceRequest{GenericDeleteResourceRequest: &v1.DeleteResourceRequest{Kind: "Lease", Group: "coordination.k8s.io", Namespace: "kube-node-lease", Name: "x"}}},
		"restart in kube-system":                          {Payload: &v1.Command_RestartResourceRequest{RestartResourceRequest: &v1.RestartResourceRequest{Kind: "Deployment", Namespace: "kube-system", Name: "coredns"}}},
		"editor lowercase namespace kube-system":          {Payload: &v1.Command_GenericUpdateResourceRequest{GenericUpdateResourceRequest: &v1.UpdateResourceRequest{ApiVersion: "v1", Kind: "namespace", Name: "kube-system", PatchType: "merge", PatchData: `{"metadata":{"labels":{"pod-security.kubernetes.io/enforce":"privileged"}}}`}}},
		"editor lowercase namespace agent":                {Payload: &v1.Command_GenericUpdateResourceRequest{GenericUpdateResourceRequest: &v1.UpdateResourceRequest{ApiVersion: "v1", Kind: "namespace", Name: agentNamespace, PatchType: "merge", PatchData: `{"metadata":{"labels":{"pod-security.kubernetes.io/enforce":"privileged"}}}`}}},
		"editor lowercase pod apply":                      {Payload: &v1.Command_GenericApplyYamlRequest{GenericApplyYamlRequest: &v1.ApplyYamlRequest{Yaml: doc("v1", "pod", "apps", "")}}},
		"editor lowercase list apply":                     {Payload: &v1.Command_GenericApplyYamlRequest{GenericApplyYamlRequest: &v1.ApplyYamlRequest{Yaml: "apiVersion: v1\nkind: list\nitems: []\n"}}},
		"editor lowercase cluster-admin binding":          {Payload: &v1.Command_GenericApplyYamlRequest{GenericApplyYamlRequest: &v1.ApplyYamlRequest{Yaml: doc("rbac.authorization.k8s.io/v1", "clusterrolebinding", "", "roleRef: {kind: clusterrole, name: cluster-admin}\nsubjects:\n- {kind: User, name: mallory}\n")}}},
		"lowercase binding of an unknown role":            apply(doc("rbac.authorization.k8s.io/v1", "rolebinding", "rook-ceph", "roleRef: {kind: role, name: x}\nsubjects:\n- {kind: ServiceAccount, name: s}\n")),
		"lowercase namespace default role":                apply("apiVersion: v1\nkind: namespace\nmetadata:\n  name: rook-ceph\n---\n" + doc("rbac.authorization.k8s.io/v1", "role", "", "rules:\n- apiGroups: [\"\"]\n  resources: [configmaps]\n  verbs: [get]\n") + "---\n" + doc("rbac.authorization.k8s.io/v1", "RoleBinding", "other", "roleRef: {kind: Role, name: x}\nsubjects:\n- {kind: ServiceAccount, name: s}\n")),
		"restart the agent":                               {Payload: &v1.Command_RestartResourceRequest{RestartResourceRequest: &v1.RestartResourceRequest{Kind: "Deployment", Namespace: agentNamespace, Name: "cefiro-storage-agent"}}},
		"lowercase object store patch":                    patch("ceph.rook.io", "cephobjectstore", "rook-ceph", "merge", `{"spec":{"gateway":{"instances":2}}}`),
		"object store host network":                       create(doc("ceph.rook.io/v1", "CephObjectStore", "rook-ceph", "spec:\n  gateway:\n    hostNetwork: true\n")),
		"object store hostPath mount":                     apply(doc("ceph.rook.io/v1", "CephObjectStore", "rook-ceph", "spec:\n  gateway:\n    additionalVolumeMounts:\n    - subPath: x\n      volumeSource:\n        hostPath: {path: /}\n")),
		"generic object store network":                    {Payload: &v1.Command_GenericApplyYamlRequest{GenericApplyYamlRequest: &v1.ApplyYamlRequest{Yaml: doc("ceph.rook.io/v1", "CephObjectStore", "rook-ceph", "spec:\n  gateway:\n    hostNetwork: true\n")}}},
		"object store patch host network":                 patch("ceph.rook.io", "CephObjectStore", "rook-ceph", "merge", `{"spec":{"gateway":{"hostNetwork":true}}}`),
		"object store json patch hostPath":                patch("ceph.rook.io", "CephObjectStore", "rook-ceph", "json", `[{"op":"add","path":"/spec/gateway/additionalVolumeMounts/0/volumeSource/hostPath","value":{"path":"/"}}]`),
		"topic http userinfo":                             create(doc("ceph.rook.io/v1", "CephBucketTopic", "rook-ceph", "spec:\n  endpoint:\n    http:\n      uri: http://u:p@h/\n")),
		"topic amqp userinfo":                             create(doc("ceph.rook.io/v1", "CephBucketTopic", "rook-ceph", "spec:\n  endpoint:\n    amqp:\n      uri: amqps://u@h/\n")),
		"topic kafka userinfo":                            apply(doc("ceph.rook.io/v1", "CephBucketTopic", "rook-ceph", "spec:\n  endpoint:\n    kafka:\n      uri: kafka://u:p@broker:9092\n")),
		"topic uri unparsable":                            create(doc("ceph.rook.io/v1", "CephBucketTopic", "rook-ceph", "spec:\n  endpoint:\n    http:\n      uri: \"http://h:bad/\"\n")),
		"generic topic userinfo":                          {Payload: &v1.Command_GenericApplyYamlRequest{GenericApplyYamlRequest: &v1.ApplyYamlRequest{Yaml: doc("ceph.rook.io/v1", "CephBucketTopic", "rook-ceph", "spec:\n  endpoint:\n    http:\n      uri: http://u:p@h/\n")}}},
		"topic merge patch kafka userinfo":                patch("ceph.rook.io", "CephBucketTopic", "rook-ceph", "merge", `{"spec":{"endpoint":{"kafka":{"uri":"kafka://u:p@b:9092"}}}}`),
		"topic merge patch amqp userinfo":                 patch("ceph.rook.io", "CephBucketTopic", "rook-ceph", "merge", `{"spec":{"endpoint":{"amqp":{"uri":"amqp://u:p@h/"}}}}`),
		"topic json replace uri userinfo":                 patch("ceph.rook.io", "CephBucketTopic", "rook-ceph", "json", `[{"op":"replace","path":"/spec/endpoint/http/uri","value":"http://u:p@h/"}]`),
		"topic json replace endpoint userinfo":            patch("ceph.rook.io", "CephBucketTopic", "rook-ceph", "json", `[{"op":"replace","path":"/spec/endpoint","value":{"http":{"uri":"http://u:p@h/"}}}]`),
		"topic json replace document userinfo":            patch("ceph.rook.io", "CephBucketTopic", "rook-ceph", "json", `[{"op":"replace","path":"","value":{"spec":{"endpoint":{"http":{"uri":"http://u:p@h/"}}}}}]`),
		"topic json add spec userinfo":                    patch("ceph.rook.io", "CephBucketTopic", "rook-ceph", "json", `[{"op":"add","path":"/spec","value":{"endpoint":{"amqp":{"uri":"amqp://u:p@h/"}}}}]`),
		"topic json copy into uri":                        patch("ceph.rook.io", "CephBucketTopic", "rook-ceph", "json", `[{"op":"copy","from":"/metadata/name","path":"/spec/endpoint/amqp/uri"}]`),
		"topic json move into endpoint":                   patch("ceph.rook.io", "CephBucketTopic", "rook-ceph", "json", `[{"op":"move","from":"/metadata/annotations","path":"/spec/endpoint/amqp"}]`),
		"topic json move out of endpoint":                 patch("ceph.rook.io", "CephBucketTopic", "rook-ceph", "json", `[{"op":"move","from":"/spec/endpoint/http","path":"/metadata/annotations"}]`),
		"topic lowercase kind patch userinfo":             {Payload: &v1.Command_GenericUpdateResourceRequest{GenericUpdateResourceRequest: &v1.UpdateResourceRequest{Group: "ceph.rook.io", ApiVersion: "v1", Kind: "cephbuckettopic", Namespace: "rook-ceph", Name: "x", PatchType: "merge", PatchData: `{"spec":{"endpoint":{"http":{"uri":"http://u:p@h/"}}}}`}}},
		"topic lowercase kind feature patch":              patch("ceph.rook.io", "cephbuckettopic", "rook-ceph", "merge", `{"spec":{"endpoint":{"http":{"uri":"http://h/"}}}}`),
		"object store json move from hostPath":            patch("ceph.rook.io", "CephObjectStore", "rook-ceph", "json", `[{"op":"move","from":"/spec/gateway/hostNetwork","path":"/spec/gateway/instances"}]`),
	}
}

// Without the agent namespace (the API side), system namespaces stay refused.
func TestCommandScopeWithoutAgentNamespaceStillRefusesSystemNamespaces(t *testing.T) {
	for _, namespace := range []string{"kube-system", "kube-public", "kube-node-lease"} {
		if err := ValidateCommandScope(patch("", "ConfigMap", namespace, "merge", `{"data":{}}`), CommandScope{}); !errors.Is(err, ErrOutsideCommandScope) {
			t.Fatalf("%s admitted: %v", namespace, err)
		}
	}
	if err := ValidateCommandScope(patch("", "ConfigMap", "", "merge", `{"data":{}}`), CommandScope{}); err != nil {
		t.Fatalf("an empty agent namespace must not reserve the empty namespace: %v", err)
	}
}

// For any kind and namespace, in any manifest payload: a Pod or a reserved
// namespace is refused, and every admitted document is a listed kind. A List
// wrapping the document is refused whatever it holds (criterion 58).
func FuzzCommandManifestNeverAdmitsPodsOrReservedNamespaces(f *testing.F) {
	for _, seed := range [][3]string{
		{"v1", "Pod", "rook-ceph"}, {"v1", "ConfigMap", "kube-system"}, {"v1", "ConfigMap", agentNamespace},
		{"apps/v1", "Deployment", "rook-ceph"}, {"ceph.rook.io/v1", "CephObjectStore", "rook-ceph"}, {"v1", "Namespace", ""}, {"rbac.authorization.k8s.io/v1", "ClusterRole", ""},
		{"apiextensions.k8s.io/v1", "CustomResourceDefinition", "kube-node-lease"},
	} {
		f.Add(seed[0], seed[1], seed[2], false)
		f.Add(seed[0], seed[1], seed[2], true)
	}
	f.Fuzz(func(t *testing.T, apiVersion, kind, namespace string, list bool) {
		if strings.ContainsAny(apiVersion+kind+namespace, "\n\r\"'{}[]:#&*!|>%@`,") {
			return
		}
		manifest := doc(apiVersion, kind, namespace, "")
		if list {
			manifest = fmt.Sprintf("apiVersion: v1\nkind: List\nitems:\n- apiVersion: %q\n  kind: %q\n  metadata: {name: x, namespace: %q}\n", apiVersion, kind, namespace)
		}
		group := ""
		if slash := strings.IndexByte(apiVersion, '/'); slash >= 0 {
			group = apiVersion[:slash]
		}
		for _, cmd := range []*v1.Command{apply(manifest), create(manifest)} {
			err := ValidateCommandScope(cmd, testScope)
			if list && (err == nil || !errors.Is(err, ErrListManifest) && !strings.HasPrefix(err.Error(), "invalid manifest")) {
				t.Fatalf("a List was not refused as one: %v", err)
			}
			if err != nil {
				continue
			}
			if group == "" && kind == "Pod" {
				t.Fatalf("admitted a Pod: %q", manifest)
			}
			if testScope.ReservedNamespace(strings.TrimSpace(namespace)) && namespace != "" {
				t.Fatalf("admitted reserved namespace %q", namespace)
			}
			if !commandManifestKinds[groupKind{group, kind}] {
				t.Fatalf("admitted unlisted kind %q/%q", group, kind)
			}
		}
	})
}

// For any kind: a name-only delete is only ever a PersistentVolume, a forced
// delete only a core Pod, and a patch that removes finalizers only one of the
// two recovery kinds or the retirement's exact shape, for any patch type and
// bytes, read as Kubernetes reads them (kubernetesPatchTouchesFinalizers).
func FuzzCommandDeletesAndPatchesStayInScope(f *testing.F) {
	for _, seed := range [][2]string{{"", "PersistentVolume"}, {"", "Namespace"}, {"apiextensions.k8s.io", "CustomResourceDefinition"}, {"", "Pod"}, {"ceph.rook.io", "CephCluster"}, {"snapshot.storage.k8s.io", "VolumeSnapshotContent"}} {
		f.Add(seed[0], seed[1], "rook-ceph", true, uint8(0), `[{"op":"remove","path":"/metadata/finalizers","PATH":"/spec/x"}]`)
		f.Add(seed[0], seed[1], "rook-ceph", false, uint8(1), `{"metadata":{"finalizers":null},"metadata":{}}`)
		f.Add(seed[0], seed[1], "rook-ceph", false, uint8(2), `{"metadata":{"$deleteFromPrimitiveList/finalizers":["protect"]}}`)
	}
	// The monitors' own objects, whose names a retirement's finalizer patch may take (criterion 88).
	for _, kind := range []string{"Secret", "ConfigMap"} {
		f.Add("", kind, "rook-ceph", false, uint8(0), `[{"op":"test","path":"/metadata/uid","value":"u"},{"op":"remove","path":"/metadata/finalizers/0"},{"op":"replace","path":"/data/a","value":"b"}]`)
		f.Add("", kind, "rook-ceph", false, uint8(1), `{"metadata":{"finalizers":null}}`)
	}
	f.Add("", "ConfigMap", "rook-ceph", false, uint8(0), `[{"op":"replace","path":"/data/a","value":"b"}]`)
	f.Add("apps", "Deployment", "rook-ceph", false, uint8(1), `{"spec":{"replicas":2}}`)
	f.Add("ceph.rook.io", "CephObjectStore", "rook-ceph", false, uint8(1), `{"spec":{"gateway":{"hostNetwork":true}}}`)
	f.Add("ceph.rook.io", "CephObjectStore", "rook-ceph", false, uint8(0), `[{"op":"add","path":"/spec/gateway/additionalVolumeMounts/-","value":{"volumeSource":{"hostPath":{"path":"/"}}}}]`)
	f.Fuzz(func(t *testing.T, group, kind, namespace string, force bool, patchType uint8, data string) {
		pt := []string{"json", "merge", "strategic"}[patchType%3]
		// The one other admitted patch that touches finalizers is the
		// retirement's, in its exact shape (criterion 88).
		for _, name := range []string{"x", "rook-ceph-mon", "rook-ceph-mon-endpoints"} {
			_, retirement := ParseRetirementFinalizerPatch(group, kind, name, pt, data)
			if ValidateCommandScope(patchOf(group, kind, namespace, name, pt, data), testScope) == nil && !finalizerRecoveryKinds[groupKind{group, kind}] && !retirement && kubernetesPatchTouchesFinalizers(pt, data) {
				t.Fatalf("%s patch %s admitted on %q/%q %q, which Kubernetes reads as touching the finalizers or metadata", pt, data, group, kind, name)
			}
		}
		if ValidateCommandScope(nameOnlyDelete(group, kind, namespace, force), testScope) == nil && (force || group != "" || kind != "PersistentVolume") {
			t.Fatalf("name-only delete admitted %q/%q force=%v", group, kind, force)
		}
		if ValidateCommandScope(guardedDelete(group, kind, namespace, force), testScope) == nil {
			if force && (group != "" || kind != "Pod") {
				t.Fatalf("forced delete admitted %q/%q", group, kind)
			}
			if group == "" && kind == "Namespace" || group == "apiextensions.k8s.io" {
				t.Fatalf("guarded delete admitted %q/%q", group, kind)
			}
		}
		if group == "ceph.rook.io" && strings.EqualFold(kind, "CephObjectStore") && strings.Contains(data, `"hostNetwork":`) && strings.Contains(data, `{"spec":{"gateway":{"hostNetwork":true}}}`) &&
			ValidateCommandScope(patch(group, kind, namespace, pt, data), testScope) == nil {
			t.Fatalf("object store patch naming hostNetwork admitted: %s", data)
		}
		for _, data := range []string{`{"metadata":{"finalizers":null}}`, `{"metadata":null}`} {
			if ValidateCommandScope(patch(group, kind, namespace, "merge", data), testScope) == nil && !finalizerRecoveryKinds[groupKind{group, kind}] {
				t.Fatalf("finalizer patch admitted on %q/%q", group, kind)
			}
		}
		for _, cmd := range []*v1.Command{nameOnlyDelete(group, kind, namespace, force), guardedDelete(group, kind, namespace, force), patch(group, kind, namespace, "merge", `{"spec":{}}`)} {
			if ValidateCommandScope(cmd, testScope) == nil && testScope.ReservedNamespace(namespace) {
				t.Fatalf("write admitted in reserved namespace %q", namespace)
			}
		}
	})
}

// The agent never applies a List (its resource manager refuses one before any
// request), so nothing dispatches one: the generic apply route refuses a List
// it would dispatch (RefuseListManifest, its 400), the agent's editor policy
// refuses it, and so does the write scope of every manifest payload, legacy
// or generic, feature or editor, with a message that says so
// (docs/specs/kubernetes-writes.md, criterion 58). The generic policy still
// judges a List's items, which a GitOps plan expands
// (TestGenericMutationCannotBypassManagedGuards).
func TestListManifestIsRefusedUpFront(t *testing.T) {
	manifests := map[string]string{
		"benign items":     "apiVersion: v1\nkind: List\nitems:\n- apiVersion: v1\n  kind: ConfigMap\n  metadata: {name: x, namespace: rook-ceph}\n",
		"no items":         "apiVersion: v1\nkind: List\nmetadata: {name: l, namespace: rook-ceph}\nitems: []\n",
		"custom group":     "apiVersion: x.example/v1\nkind: List\nmetadata: {name: l, namespace: rook-ceph}\nitems: []\n",
		"after a document": doc("v1", "ConfigMap", "rook-ceph", "") + "---\napiVersion: v1\nkind: List\nitems: []\n",
	}
	generic := func(yaml string, origin v1.WriteOrigin, createOnly bool) *v1.Command {
		return &v1.Command{Payload: &v1.Command_GenericApplyYamlRequest{GenericApplyYamlRequest: &v1.ApplyYamlRequest{Yaml: yaml, Origin: origin, CreateOnly: createOnly}}}
	}
	for name, manifest := range manifests {
		t.Run(name, func(t *testing.T) {
			if err := RefuseListManifest(manifest); !errors.Is(err, ErrListManifest) {
				t.Fatalf("generic apply route: %v", err)
			}
			for _, effect := range []WriteEffect{EffectApply, EffectCreate} {
				if err := ValidateEditorWrite(Write{Effect: effect, Origin: v1.WriteOrigin_WRITE_ORIGIN_EDITOR, Manifest: manifest}); !errors.Is(err, ErrListManifest) {
					t.Fatalf("editor policy, effect %d: %v", effect, err)
				}
			}
			for payload, cmd := range map[string]*v1.Command{
				"apply":          apply(manifest),
				"create":         create(manifest),
				"editor apply":   generic(manifest, v1.WriteOrigin_WRITE_ORIGIN_EDITOR, false),
				"feature apply":  generic(manifest, v1.WriteOrigin_WRITE_ORIGIN_FEATURE, false),
				"feature create": generic(manifest, v1.WriteOrigin_WRITE_ORIGIN_FEATURE, true),
			} {
				err := ValidateCommandScope(cmd, testScope)
				if !errors.Is(err, ErrListManifest) || !errors.Is(err, ErrOutsideCommandScope) {
					t.Fatalf("%s: write scope: %v", payload, err)
				}
				if !strings.Contains(err.Error(), "kind List is not supported") {
					t.Fatalf("%s: unclear refusal: %v", payload, err)
				}
			}
		})
	}
}

// The cluster's REST mapper resolves a lowercase kind to the resource, so no
// kind-keyed policy may be skipped by spelling alone.
func TestKindPoliciesIgnoreCase(t *testing.T) {
	for _, tc := range [][2]string{
		{"ceph.rook.io", "cephobjectstore"}, {"ceph.rook.io", "cephObjectStore"}, {"ceph.rook.io", "cephcluster"}, {"objectbucket.io", "objectbucketclaim"}, {"objectbucket.io", "OBJECTBUCKETCLAIM"}, {"", "persistentvolume"}, {"", "namespace"}, {"storage.k8s.io", "csidriver"},
		{"snapshot.storage.k8s.io", "volumesnapshotcontent"}, {"groupsnapshot.storage.k8s.io", "volumegroupsnapshotcontent"},
		{"apiextensions.k8s.io", "customresourcedefinition"},
		{"storage.k8s.io", "storageclass"}, {"snapshot.storage.k8s.io", "volumesnapshotclass"},
	} {
		if err := ValidateGenericDeletion(tc[0], tc[1]); err == nil {
			t.Errorf("generic delete of %s admitted", tc[1])
		}
		if !RequiresManagedMutation(tc[0], tc[1]) && tc[1] != "namespace" && tc[1] != "csidriver" && tc[1] != "customresourcedefinition" && tc[1] != "storageclass" && tc[1] != "volumesnapshotclass" {
			t.Errorf("%s does not require a managed mutation", tc[1])
		}
	}
	for _, kind := range []string{"CephObjectStore", "cephobjectstore", "cephObjectStore"} {
		if err := validatePatchHostAccess("ceph.rook.io", kind, `{"spec":{"gateway":{"hostNetwork":true}}}`); err == nil {
			t.Errorf("host network patch of %s admitted", kind)
		}
	}
	for _, kind := range []string{"Deployment", "deployment", "DEPLOYMENT"} {
		if err := validatePatchHostAccess("apps", kind, `{"spec":{"template":{"spec":{"hostNetwork":true}}}}`); err == nil {
			t.Errorf("host network patch of %s admitted", kind)
		}
		if err := validateWorkloadDocument(map[string]any{"spec": map[string]any{"template": map[string]any{"spec": map[string]any{"hostNetwork": true}}}}, "apps", kind, manifestDefinitions{}); err == nil {
			t.Errorf("host network document of %s admitted", kind)
		}
	}
	if err := validatePatchHostAccess("", "pod", `{"spec":{"hostNetwork":true}}`); err == nil {
		t.Error("host network patch of a lowercase pod admitted")
	}
	if err := RefuseListManifest("apiVersion: v1\nkind: list\nitems: []\n"); err == nil {
		t.Error("lowercase List manifest admitted")
	}
}

// docs/specs/object-storage.md criterion 202: the generic editor path of the
// agent judges a topic write by what it carries, in any spelling of the kind.
func TestEditorTopicWritesNeverCarryUserinfo(t *testing.T) {
	editor := v1.WriteOrigin_WRITE_ORIGIN_EDITOR
	for _, kind := range []string{"CephBucketTopic", "cephbuckettopic"} {
		cmd := &v1.Command{Payload: &v1.Command_GenericUpdateResourceRequest{GenericUpdateResourceRequest: &v1.UpdateResourceRequest{
			Group: "ceph.rook.io", ApiVersion: "v1", Kind: kind, Namespace: "rook-ceph", Name: "x", Origin: editor,
			PatchType: "merge", PatchData: `{"spec":{"endpoint":{"http":{"uri":"http://u:p@h/"}}}}`}}}
		if err := ValidateCommandScope(cmd, testScope); !errors.Is(err, ErrOutsideCommandScope) {
			t.Errorf("editor patch of %s: %v", kind, err)
		}
		manifest := doc("ceph.rook.io/v1", kind, "rook-ceph", "spec:\n  endpoint:\n    http:\n      uri: http://u:p@h/\n")
		cmd = &v1.Command{Payload: &v1.Command_GenericApplyYamlRequest{GenericApplyYamlRequest: &v1.ApplyYamlRequest{Yaml: manifest, Origin: editor}}}
		if err := ValidateCommandScope(cmd, testScope); !errors.Is(err, ErrOutsideCommandScope) {
			t.Errorf("editor manifest of %s: %v", kind, err)
		}
	}
}

func TestIdentityKindsRequireManagedMutation(t *testing.T) {
	for _, kind := range []string{"CephObjectRealm", "CephObjectZoneGroup", "CephObjectZone", "CephObjectStoreUser", "CephBucketTopic", "CephBucketNotification", "cephbuckettopic"} {
		if !RequiresManagedMutation("ceph.rook.io", kind) {
			t.Errorf("%s admits a generic mutation", kind)
		}
	}
}
