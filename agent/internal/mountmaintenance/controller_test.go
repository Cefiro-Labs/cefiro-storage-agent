package mountmaintenance

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/cephx"
	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic/fake"
	kubefake "k8s.io/client-go/kubernetes/fake"
	ktesting "k8s.io/client-go/testing"
	"k8s.io/utils/ptr"
)

type testInspector struct{ fail bool }

func (n *testInspector) InspectCephx(context.Context, string) (string, error) {
	if n.fail {
		return "", fmt.Errorf("disconnected")
	}
	i := cephx.Inventory{HealthStatus: "HEALTH_WARN", HealthChecks: []string{"AUTH_INSECURE_CLIENT_KEY_TYPE"}}
	for _, name := range []string{"csi-rbd-node", "csi-rbd-provisioner", "csi-cephfs-node", "csi-cephfs-provisioner"} {
		i.Entities = append(i.Entities, cephx.Entity{Name: "client." + name + ".2", KeyType: "aes256k", PendingKeyType: "none"})
	}
	b, _ := json.Marshal(i)
	return string(b), nil
}

func fixture(t *testing.T) (*Controller, *kubefake.Clientset, *v1.CephxMountMaintenanceRequest) {
	t.Helper()
	owner := metav1.OwnerReference{APIVersion: "apps/v1", Kind: "StatefulSet", Name: "app", UID: "owner", Controller: ptr.To(true)}
	k := kubefake.NewClientset(
		&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node", UID: "node-uid", ResourceVersion: "1"}, Status: corev1.NodeStatus{NodeInfo: corev1.NodeSystemInfo{BootID: "boot", KernelVersion: "7.0.1", OperatingSystem: "linux"}, Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}}}},
		&corev1.PersistentVolume{ObjectMeta: metav1.ObjectMeta{Name: "pv", UID: "pv-uid"}, Spec: corev1.PersistentVolumeSpec{ClaimRef: &corev1.ObjectReference{Namespace: "apps", Name: "data", UID: "claim-uid"}, PersistentVolumeSource: corev1.PersistentVolumeSource{CSI: &corev1.CSIPersistentVolumeSource{Driver: "rook.rbd.csi.ceph.com", VolumeHandle: "volume", VolumeAttributes: map[string]string{"clusterID": "rook"}, NodeStageSecretRef: &corev1.SecretReference{Namespace: "rook", Name: "node-key"}}}}},
		&corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Namespace: "apps", Name: "data", UID: "claim-uid"}, Spec: corev1.PersistentVolumeClaimSpec{VolumeName: "pv"}},
		&corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: "rook", Name: "node-key", UID: "key-uid", ResourceVersion: "key-rv"}, Data: map[string][]byte{"userID": []byte("csi-rbd-node.2"), "userKey": []byte("secret-never-in-output")}},
		// The consumer's controller: recovery is judged against its desired replicas.
		&appsv1.StatefulSet{ObjectMeta: metav1.ObjectMeta{Namespace: "apps", Name: "app", UID: "owner"}, Spec: appsv1.StatefulSetSpec{Replicas: ptr.To(int32(1))}},
		&corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: "apps", Name: "app-0", UID: "old-pod", OwnerReferences: []metav1.OwnerReference{owner}}, Spec: corev1.PodSpec{NodeName: "node", Volumes: []corev1.Volume{{Name: "data", VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "data"}}}}}, Status: corev1.PodStatus{Phase: corev1.PodRunning, Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}}},
		&corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: "rook", Name: "csi"}, Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "csi", Image: "quay.io/cephcsi/cephcsi:v3.17.1"}}}, Status: corev1.PodStatus{ContainerStatuses: []corev1.ContainerStatus{{Name: "csi", Image: "quay.io/cephcsi/cephcsi:v3.17.1", ImageID: "digest", Ready: true, State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}}}}},
	)
	cr := &unstructured.Unstructured{Object: map[string]any{"apiVersion": "ceph.rook.io/v1", "kind": "CephCluster", "metadata": map[string]any{"namespace": "rook", "name": "cluster", "uid": "cluster-uid"}, "spec": map[string]any{"security": map[string]any{"cephx": map[string]any{"csi": map[string]any{"keyGeneration": int64(2), "keepPriorKeyCountMax": int64(1)}}}}, "status": map[string]any{"cephx": map[string]any{"csi": map[string]any{"keyGeneration": int64(2)}}}}}
	d := fake.NewSimpleDynamicClient(runtime.NewScheme(), cr)
	c := New(k, d, &testInspector{}, Config{Enabled: true, Namespace: "agent", PodName: "agent", Identity: "identity"})
	c.observe = func(context.Context, *journal, cephx.MountNode) (*MountProbe, error) {
		return &MountProbe{Protocol: 1, CredentialUsers: []string{}}, nil
	}
	r := &v1.CephxMountMaintenanceRequest{Action: "status", Namespace: "rook", ClusterName: "cluster", ClusterUid: "cluster-uid", Generation: 2}
	return c, k, r
}

func start(t *testing.T, c *Controller, r *v1.CephxMountMaintenanceRequest) *cephx.MountMaintenance {
	t.Helper()
	plan, err := c.Execute(context.Background(), r)
	require.NoError(t, err)
	require.Empty(t, plan.Blockers)
	require.True(t, plan.CanStart)
	r.Action = "start"
	r.MaintenanceApproved = true
	r.OperationId = "f14e3b8f-0e6f-40d2-8f8a-78663d74761e"
	r.ReviewToken = plan.ReviewToken
	s, err := c.Execute(context.Background(), r)
	require.NoError(t, err)
	return s
}

func advance(t *testing.T, c *Controller, r *v1.CephxMountMaintenanceRequest, s *cephx.MountMaintenance) *cephx.MountMaintenance {
	t.Helper()
	r.Action = "step"
	r.ExpectedResourceVersion = s.ResourceVersion
	next, err := c.Execute(context.Background(), r)
	require.NoError(t, err)
	return next
}

func TestMaintenanceRequiresFullReleaseBeforeRestoringAndRetiring(t *testing.T) {
	c, k, r := fixture(t)
	probeBusy := true
	c.observe = func(context.Context, *journal, cephx.MountNode) (*MountProbe, error) {
		n := 0
		if probeBusy {
			n = 1
		}
		return &MountProbe{Protocol: 1, KernelClients: n, CredentialUsers: []string{}}, nil
	}
	s := start(t, c, r)
	k.PrependReactor("create", "pods", func(a ktesting.Action) (bool, runtime.Object, error) {
		if a.GetSubresource() != "eviction" {
			return false, nil, nil
		}
		e := a.(ktesting.CreateAction).GetObject().(*policyv1.Eviction)
		require.Equal(t, types.UID("old-pod"), *e.DeleteOptions.Preconditions.UID)
		return true, nil, k.Tracker().Delete(corev1.SchemeGroupVersion.WithResource("pods"), "apps", "app-0")
	})
	for n := 0; n < 15 && s.Nodes[0].Phase != "verifying_unmount"; n++ {
		s = advance(t, c, r, s)
		require.Empty(t, s.Blockers)
	}
	require.Equal(t, "verifying_unmount", s.Nodes[0].Phase)
	s = advance(t, c, r, s)
	require.False(t, s.Verified)
	require.Empty(t, s.Nodes[0].UnmountedAt)
	node, err := k.CoreV1().Nodes().Get(context.Background(), "node", metav1.GetOptions{})
	require.NoError(t, err)
	require.True(t, node.Spec.Unschedulable)
	probeBusy = false
	s = advance(t, c, r, s)
	require.NotEmpty(t, s.Nodes[0].UnmountedAt)
	s = advance(t, c, r, s)
	require.Equal(t, "waiting_ready", s.Nodes[0].Phase)
	require.False(t, s.Verified)
	// Recreating a pod is insufficient until both full release and readiness.
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "app-0", Namespace: "apps", UID: "new-pod", OwnerReferences: []metav1.OwnerReference{{Kind: "StatefulSet", Name: "app", UID: "owner", Controller: ptr.To(true)}}}, Spec: corev1.PodSpec{NodeName: "node", Volumes: []corev1.Volume{{Name: "data", VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "data"}}}}}, Status: corev1.PodStatus{Phase: corev1.PodRunning, Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}}}
	_, err = k.CoreV1().Pods("apps").Create(context.Background(), pod, metav1.CreateOptions{})
	require.NoError(t, err)
	s = advance(t, c, r, s)
	s = advance(t, c, r, s)
	require.False(t, s.Verified, "the final placement check must be checkpointed before completion")
	s = advance(t, c, r, s)
	require.True(t, s.Verified)
	require.Equal(t, "complete", s.Phase)
	node, err = k.CoreV1().Nodes().Get(context.Background(), "node", metav1.GetOptions{})
	require.NoError(t, err)
	require.False(t, node.Spec.Unschedulable)
	require.Empty(t, node.Annotations[ownerAnnotation])
	for _, action := range k.Actions() {
		require.False(t, action.GetVerb() == "delete" && action.GetResource().Resource == "pods", "workloads must only be evicted")
	}
	data, _ := json.Marshal(s)
	require.NotContains(t, string(data), "secret-never-in-output")
}

func TestDisruptionBudgetBlocksWithoutBypass(t *testing.T) {
	c, k, r := fixture(t)
	s := start(t, c, r)
	k.PrependReactor("create", "pods", func(a ktesting.Action) (bool, runtime.Object, error) {
		if a.GetSubresource() == "eviction" {
			return true, nil, apierrors.NewTooManyRequests("budget", 1)
		}
		return false, nil, nil
	})
	for n := 0; n < 8; n++ {
		s = advance(t, c, r, s)
		require.Empty(t, s.Blockers)
	}
	require.Equal(t, "draining", s.Nodes[0].Phase)
	require.Contains(t, s.Nodes[0].Message, "disruption budget")
	require.False(t, s.Verified)
}

func TestChangedCredentialAndOfflineInspectionNeverVerify(t *testing.T) {
	c, k, r := fixture(t)
	s := start(t, c, r)
	secret, err := k.CoreV1().Secrets("rook").Get(context.Background(), "node-key", metav1.GetOptions{})
	require.NoError(t, err)
	secret.Data["userKey"] = []byte("changed-key-same-user")
	_, err = k.CoreV1().Secrets("rook").Update(context.Background(), secret, metav1.UpdateOptions{})
	require.NoError(t, err)
	s = advance(t, c, r, s)
	require.NotEmpty(t, s.Blockers)
	require.False(t, s.Verified)
	c.inspector.(*testInspector).fail = true
	r.Action = "status"
	s, err = c.Execute(context.Background(), r)
	require.NoError(t, err)
	require.NotEmpty(t, s.Blockers)
	require.False(t, s.Verified)
	// Cancellation remains available while Ceph is unreachable.
	r.Action = "cancel"
	r.ExpectedResourceVersion = s.ResourceVersion
	s, err = c.Execute(context.Background(), r)
	require.NoError(t, err)
	s = advance(t, c, r, s)
	require.Equal(t, "cancelled", s.Phase)
}

func TestCancelPreservesForeignCordonAndIdentity(t *testing.T) {
	c, k, r := fixture(t)
	s := start(t, c, r)
	for n := 0; n < 4; n++ {
		s = advance(t, c, r, s)
	}
	node, err := k.CoreV1().Nodes().Get(context.Background(), "node", metav1.GetOptions{})
	require.NoError(t, err)
	node.Annotations = map[string]string{ownerAnnotation: "foreign"}
	node.Spec.Unschedulable = true
	_, err = k.CoreV1().Nodes().Update(context.Background(), node, metav1.UpdateOptions{})
	require.NoError(t, err)
	r.Action = "cancel"
	r.ExpectedResourceVersion = s.ResourceVersion
	s, err = c.Execute(context.Background(), r)
	require.NoError(t, err)
	s = advance(t, c, r, s)
	require.Equal(t, "cancelled", s.Phase)
	node, err = k.CoreV1().Nodes().Get(context.Background(), "node", metav1.GetOptions{})
	require.NoError(t, err)
	require.True(t, node.Spec.Unschedulable)
	require.Equal(t, "foreign", node.Annotations[ownerAnnotation])
}

func TestRestartKeepsCheckpointAndRequiresSamePhysicalIdentity(t *testing.T) {
	c, k, r := fixture(t)
	s := start(t, c, r)
	restarted := New(k, c.dynamic, c.inspector, c.config)
	r.Action = "status"
	after, err := restarted.Execute(context.Background(), r)
	require.NoError(t, err)
	require.Equal(t, s.OperationID, after.OperationID)
	// Another physical cluster never continues the operation: its status
	// carries no operation, and the operation's steps are refused.
	r.ClusterUid = "replacement"
	other, err := restarted.Execute(context.Background(), r)
	require.NoError(t, err)
	require.Empty(t, other.OperationID)
	require.False(t, other.Verified)
	r.Action = "step"
	r.OperationId = s.OperationID
	r.ExpectedResourceVersion = s.ResourceVersion
	_, err = restarted.Execute(context.Background(), r)
	require.ErrorContains(t, err, "another CephCluster")
}

func TestMountParsingDoesNotPublishOptionsAndRejectsPartialInput(t *testing.T) {
	probe := &MountProbe{}
	n, err := countCephMounts(strings.NewReader("42 1 0:80 / /mnt rw - ceph mon:/ rw,name=client,secret=never-forward\n"), probe)
	require.NoError(t, err)
	require.Equal(t, 1, n)
	raw, err := json.Marshal(probe)
	require.NoError(t, err)
	require.NotContains(t, string(raw), "never-forward", "mount options never reach the report")
	_, err = countCephMounts(strings.NewReader("partial"), &MountProbe{})
	require.Error(t, err)
	_, err = countCephMounts(strings.NewReader("42 1 0:80 / /mnt rw,secret=never-forward - ceph"), &MountProbe{})
	require.Error(t, err)
	require.NotContains(t, err.Error(), "never-forward", "a partial-input error carries no option")
	require.False(t, probeEmpty(MountProbe{}))
	for _, v := range []string{"6.19.0", "unknown"} {
		require.False(t, compatibleKernel(v, false))
	}
	require.True(t, compatibleKernel("7.0.1", false))
	require.False(t, compatibleKernel("7.0.1", true))
	require.True(t, compatibleKernel("7.2.0", true))
}

func TestCompletedEvidenceRequiresNewApprovalAfterNodeReplacement(t *testing.T) {
	c, k, r := fixture(t)
	s := start(t, c, r)
	cm, err := k.CoreV1().ConfigMaps("agent").Get(context.Background(), journalName, metav1.GetOptions{})
	require.NoError(t, err)
	var j journal
	require.NoError(t, json.Unmarshal([]byte(cm.Data["state.json"]), &j))
	j.Status.Phase = "complete"
	j.Status.Verified = true
	j.Status.Nodes[0].Phase = "verified"
	j.Status.Nodes[0].UnmountedAt = "2026-09-14T00:00:00Z"
	j.Status.Nodes[0].CredentialsVerifiedAt = "2026-09-14T00:01:00Z"
	_, err = c.save(context.Background(), cm, &j)
	require.NoError(t, err)
	r.Action = "status"
	intact, err := c.Execute(context.Background(), r)
	require.NoError(t, err)
	require.True(t, intact.ProvesRenewal(r.ClusterUid, r.Generation))
	node, err := k.CoreV1().Nodes().Get(context.Background(), "node", metav1.GetOptions{})
	require.NoError(t, err)
	node.Status.NodeInfo.BootID = "new-boot"
	_, err = k.CoreV1().Nodes().Update(context.Background(), node, metav1.UpdateOptions{})
	require.NoError(t, err)
	fresh, err := c.Execute(context.Background(), r)
	require.NoError(t, err)
	require.True(t, fresh.CanStart)
	require.False(t, fresh.Verified)
	require.Empty(t, fresh.OperationID)
	require.NotEqual(t, s.ReviewToken, fresh.ReviewToken)
}

func TestCSIPlanDistinguishesOperatorFromRunningDriver(t *testing.T) {
	for _, tc := range []struct {
		name, driver string
		canStart     bool
	}{
		{"compatible driver with operator", "quay.io/cephcsi/cephcsi:v3.17.1", true},
		{"mirrored compatible driver with operator", "mirror.local:5000/storage/cephcsi:v3.17.1@sha256:abc", true},
		{"old running driver with operator", "quay.io/cephcsi/cephcsi:v3.17.0", false},
		{"operator without driver", "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, k, r := fixture(t)
			ctx := context.Background()
			operator := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{Namespace: "rook", Name: "ceph-csi-controller-manager"},
				Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "manager", Image: "quay.io/cephcsi/ceph-csi-operator:v1.0.5"}}},
				Status:     corev1.PodStatus{ContainerStatuses: []corev1.ContainerStatus{{Name: "manager", Image: "quay.io/cephcsi/ceph-csi-operator:v1.0.5", ImageID: "operator-digest", Ready: true, State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}}}},
			}
			_, err := k.CoreV1().Pods("rook").Create(ctx, operator, metav1.CreateOptions{})
			require.NoError(t, err)
			if tc.driver == "" {
				require.NoError(t, k.CoreV1().Pods("rook").Delete(ctx, "csi", metav1.DeleteOptions{}))
			} else {
				pod, err := k.CoreV1().Pods("rook").Get(ctx, "csi", metav1.GetOptions{})
				require.NoError(t, err)
				pod.Spec.Containers[0].Image = tc.driver
				pod.Status.ContainerStatuses[0].Image = tc.driver
				_, err = k.CoreV1().Pods("rook").Update(ctx, pod, metav1.UpdateOptions{})
				require.NoError(t, err)
			}
			plan, err := c.Execute(ctx, r)
			require.NoError(t, err)
			require.Equal(t, tc.canStart, plan.CanStart)
			if tc.canStart {
				require.Empty(t, plan.Blockers)
			} else {
				require.Contains(t, strings.Join(plan.Blockers, " "), "Running Ceph-CSI")
			}
		})
	}
}

func TestIntendedCSIUpgradeCannotAuthorizeOldRunningDriver(t *testing.T) {
	c, k, r := fixture(t)
	pod, err := k.CoreV1().Pods("rook").Get(context.Background(), "csi", metav1.GetOptions{})
	require.NoError(t, err)
	pod.Status.ContainerStatuses[0].Image = "quay.io/cephcsi/cephcsi:v3.16.0"
	_, err = k.CoreV1().Pods("rook").Update(context.Background(), pod, metav1.UpdateOptions{})
	require.NoError(t, err)
	plan, err := c.Execute(context.Background(), r)
	require.NoError(t, err)
	require.False(t, plan.CanStart)
	require.Contains(t, strings.Join(plan.Blockers, " "), "Running Ceph-CSI")
}

func TestReadyWorkloadWithCachedOldCredentialCannotCompleteMaintenance(t *testing.T) {
	c, k, r := fixture(t)
	_ = start(t, c, r)
	cm, err := k.CoreV1().ConfigMaps("agent").Get(context.Background(), journalName, metav1.GetOptions{})
	require.NoError(t, err)
	var j journal
	require.NoError(t, json.Unmarshal([]byte(cm.Data["state.json"]), &j))
	j.Status.Phase = "renewing"
	j.Status.Nodes[0].Phase = "waiting_ready"
	j.Status.Nodes[0].UnmountedAt = "2026-09-14T00:00:00Z"
	s, err := c.save(context.Background(), cm, &j)
	require.NoError(t, err)
	c.observe = func(context.Context, *journal, cephx.MountNode) (*MountProbe, error) {
		return &MountProbe{Protocol: 1, RBDDevices: 1, CredentialUsers: []string{"csi-rbd-node.1"}}, nil
	}
	s = advance(t, c, r, s)
	require.False(t, s.Verified)
	require.False(t, s.ProvesRenewal(r.ClusterUid, r.Generation))
	require.Contains(t, strings.Join(s.Blockers, " "), "previous credential identity after remount")
}
