package mountmaintenance

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"testing"

	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/cephx"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	kubefake "k8s.io/client-go/kubernetes/fake"
	ktesting "k8s.io/client-go/testing"
	"k8s.io/utils/ptr"
)

// Contract tests for docs/specs/mount-maintenance.md.

var podsResource = corev1.SchemeGroupVersion.WithResource("pods")

func advanceToNodePhase(t *testing.T, c *Controller, req *v1.CephxMountMaintenanceRequest, s *cephx.MountMaintenance, phase string) *cephx.MountMaintenance {
	t.Helper()
	for n := 0; n < 10 && s.Nodes[0].Phase != phase; n++ {
		s = advance(t, c, req, s)
		require.Empty(t, s.Blockers)
	}
	require.Equal(t, phase, s.Nodes[0].Phase)
	return s
}

func storedJournal(t *testing.T, k *kubefake.Clientset) *journal {
	t.Helper()
	cm, err := k.CoreV1().ConfigMaps("agent").Get(context.Background(), journalName, metav1.GetOptions{})
	require.NoError(t, err)
	var j journal
	require.NoError(t, json.Unmarshal([]byte(cm.Data[journalDataKey]), &j))
	return &j
}

func markTerminating(t *testing.T, k *kubefake.Clientset, namespace, name string) {
	t.Helper()
	obj, err := k.Tracker().Get(podsResource, namespace, name)
	require.NoError(t, err)
	pod := obj.(*corev1.Pod).DeepCopy()
	now := metav1.Now()
	pod.DeletionTimestamp = &now
	require.NoError(t, k.Tracker().Update(podsResource, pod, namespace))
}

// The eviction happens before its checkpoint. When the checkpoint fails, the
// evicted UID is lost, but the next step re-observes the pod: it is not evicted
// again while terminating and the node does not leave draining until it is gone.
func TestCheckpointFailureAfterEvictionConvergesWithoutRepeatingEffects(t *testing.T) {
	c, k, req := fixture(t)
	ctx := context.Background()
	draining := advanceToNodePhase(t, c, req, start(t, c, req), "draining")
	evictions := 0
	k.PrependReactor("create", "pods", func(a ktesting.Action) (bool, runtime.Object, error) {
		if a.GetSubresource() != "eviction" {
			return false, nil, nil
		}
		evictions++
		markTerminating(t, k, "apps", "app-0")
		return true, nil, nil
	})
	checkpointFails := true
	k.PrependReactor("update", "configmaps", func(ktesting.Action) (bool, runtime.Object, error) {
		if checkpointFails {
			return true, nil, errors.New("response lost")
		}
		return false, nil, nil
	})
	req.Action = "step"
	req.ExpectedResourceVersion = draining.ResourceVersion
	_, err := c.Execute(ctx, req)
	require.ErrorContains(t, err, "checkpoint not confirmed")
	require.False(t, cephx.MaintenanceNotStarted(err))
	require.Equal(t, 1, evictions)
	lost := storedJournal(t, k)
	require.Empty(t, lost.Nodes[0].Evicted, "the effect ran before its checkpoint")
	require.Equal(t, "draining", lost.Status.Nodes[0].Phase)

	checkpointFails = false
	next, err := c.Execute(ctx, req)
	require.NoError(t, err)
	require.Equal(t, 1, evictions, "a terminating pod is never evicted again")
	require.Equal(t, "draining", next.Nodes[0].Phase)
	require.Equal(t, "Waiting for workload termination", next.Nodes[0].Message)

	require.NoError(t, k.Tracker().Delete(podsResource, "apps", "app-0"))
	next = advance(t, c, req, next)
	require.Equal(t, "verifying_unmount", next.Nodes[0].Phase)
	require.Equal(t, 1, evictions)
	for _, action := range k.Actions() {
		require.False(t, action.GetVerb() == "delete" && action.GetResource().Resource == "pods", "workloads are only evicted")
	}
}

// Withdrawing the chart's maintenance RBAC mid-operation stops progress, and a
// cancellation that cannot uncordon stays "cancelling" with a persisted,
// logged blocker instead of reporting success. Restoring RBAC lets it finish.
func TestCancellationWithWithdrawnRBACIsReportedAndResumable(t *testing.T) {
	c, k, req := fixture(t)
	ctx := context.Background()
	var logs bytes.Buffer
	c.log = slog.New(slog.NewTextHandler(&logs, nil))
	draining := advanceToNodePhase(t, c, req, start(t, c, req), "draining")
	operation := draining.OperationID

	// helm upgrade --set mountMaintenance.enabled=false: the agent restarts with
	// the feature off and its ClusterRole loses nodes/patch and pods/eviction.
	c.config.Enabled = false
	forbidden := true
	evictions := 0
	k.PrependReactor("patch", "nodes", func(ktesting.Action) (bool, runtime.Object, error) {
		if forbidden {
			return true, nil, apierrors.NewForbidden(schema.GroupResource{Resource: "nodes"}, "node", errors.New("rbac"))
		}
		return false, nil, nil
	})
	k.PrependReactor("create", "pods", func(a ktesting.Action) (bool, runtime.Object, error) {
		if a.GetSubresource() == "eviction" {
			evictions++
		}
		return false, nil, nil
	})
	s := advance(t, c, req, draining)
	require.Contains(t, strings.Join(s.Blockers, " "), "mountMaintenance.enabled")
	require.Zero(t, evictions, "a disabled agent does not keep evicting")

	req.Action = "cancel"
	req.ExpectedResourceVersion = s.ResourceVersion
	s, err := c.Execute(ctx, req)
	require.NoError(t, err)
	require.Equal(t, "cancelling", s.Phase)
	s = advance(t, c, req, s)
	require.Equal(t, "cancelling", s.Phase)
	require.False(t, s.Verified)
	require.Contains(t, strings.Join(s.Blockers, " "), "forbidden")
	require.Contains(t, strings.Join(s.Blockers, " "), "node")
	req.Action = "status"
	persisted, err := c.Execute(ctx, req)
	require.NoError(t, err)
	require.Equal(t, s.Blockers, persisted.Blockers, "the blocker survives in the journal")
	node, err := k.CoreV1().Nodes().Get(ctx, "node", metav1.GetOptions{})
	require.NoError(t, err)
	require.True(t, node.Spec.Unschedulable, "the node stays cordoned, it is not silently released")
	require.Equal(t, operation, node.Annotations[ownerAnnotation])
	require.Contains(t, logs.String(), "cancellation blocked")
	require.Contains(t, logs.String(), "is forbidden")

	// RBAC restored (or an operator uncordons): cancelling again completes.
	forbidden = false
	req.Action = "cancel"
	req.ExpectedResourceVersion = persisted.ResourceVersion
	s, err = c.Execute(ctx, req)
	require.NoError(t, err)
	require.Empty(t, s.Blockers)
	for n := 0; n < 3 && s.Phase != "cancelled"; n++ {
		s = advance(t, c, req, s)
	}
	require.Equal(t, "cancelled", s.Phase)
	node, err = k.CoreV1().Nodes().Get(ctx, "node", metav1.GetOptions{})
	require.NoError(t, err)
	require.False(t, node.Spec.Unschedulable)
	require.Empty(t, node.Annotations[ownerAnnotation])
	require.Zero(t, evictions)
}

func TestTransitionsEvictionsAndRefusalsAreLogged(t *testing.T) {
	c, k, req := fixture(t)
	var logs bytes.Buffer
	c.log = slog.New(slog.NewJSONHandler(&logs, nil))
	k.PrependReactor("create", "pods", func(a ktesting.Action) (bool, runtime.Object, error) {
		if a.GetSubresource() == "eviction" {
			return true, nil, k.Tracker().Delete(podsResource, "apps", "app-0")
		}
		return false, nil, nil
	})
	unmounting := advanceToNodePhase(t, c, req, start(t, c, req), "verifying_unmount")
	k.PrependReactor("get", "nodes", func(ktesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewForbidden(schema.GroupResource{Resource: "nodes"}, "node", nil)
	})
	s := advance(t, c, req, unmounting)
	require.NotEmpty(t, s.Blockers)
	for _, message := range []string{"Mount maintenance started", "Mount maintenance phase changed", "Mount maintenance node phase changed", "Mount maintenance evicted workload", "Mount maintenance step refused"} {
		require.Contains(t, logs.String(), message)
	}
	require.Contains(t, logs.String(), `"pod":"apps/app-0"`)
	require.NotContains(t, logs.String(), "secret-never-in-output")
}

func evictionAnswer(b byte) error {
	gr := schema.GroupResource{Resource: "pods"}
	switch b % 7 {
	case 1:
		return apierrors.NewTooManyRequests("budget", 1)
	case 2:
		return apierrors.NewNotFound(gr, "pod")
	case 3:
		return apierrors.NewConflict(gr, "pod", errors.New("conflict"))
	case 4:
		return apierrors.NewInternalError(errors.New("internal"))
	case 5:
		return apierrors.NewForbidden(gr, "pod", errors.New("rbac"))
	case 6:
		return errors.New("response lost")
	}
	return nil
}

type jsonPatchOp struct {
	Op    string          `json:"op"`
	Path  string          `json:"path"`
	Value json.RawMessage `json:"value"`
}

// Model-based check of the effects the controller may cause, over arbitrary
// API answers (429/404/409/500/403/lost), operator actions (step, resume,
// cancel), a pod of a controller outside the journal, a node taken by another
// operation, and nodes that were already unschedulable before the plan.
//
// flags: bit 0 node already unschedulable, bit 1 foreign-owner pod appears,
// bits 2-4 step at which another operation takes the node (0 = never), bit 5
// evicted pods terminate one step later instead of at once. Each answer byte
// is read by the next call: an eviction uses it modulo 7, a node patch uses
// bits 3-5, a checkpoint fails when bits 6-7 are set, and a paused operation
// picks resume, cancel or status from bits 4-5.
func FuzzMaintenanceEffectsUnderArbitraryAPIAnswers(f *testing.F) {
	f.Add(byte(0), []byte{})
	f.Add(byte(32), []byte{})
	f.Add(byte(1), []byte{})
	f.Add(byte(32), []byte{1, 1, 0, 6, 0, 0, 5, 0, 0})
	f.Add(byte(33), []byte{2, 0, 0, 3, 0, 4, 0, 0, 0, 0, 0})
	f.Add(byte(2), []byte{})
	f.Add(byte(3<<2), []byte{})
	f.Add(byte(2<<2|1), []byte{0, 0, 0, 0, 1, 0, 0})
	f.Add(byte(7<<2|33), []byte{6, 0, 5, 1, 0, 0, 2, 0, 3, 4, 0, 1})
	f.Add(byte(0), []byte{0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 1, 1, 0, 0})
	for _, answer := range []byte{2, 3, 4, 5, 6, 3 << 3, 5 << 3, 6 << 3, 0xc0, 0xc6} {
		f.Add(byte(0), bytes.Repeat([]byte{answer}, 24))
		f.Add(byte(33), bytes.Repeat([]byte{answer}, 24))
	}
	f.Fuzz(func(t *testing.T, flags byte, answers []byte) {
		if len(answers) > 96 {
			answers = answers[:96]
		}
		fuzzMaintenanceEffects(t, flags, answers)
	})
}

func fuzzMaintenanceEffects(t *testing.T, flags byte, answers []byte) {
	c, k, req := fixture(t)
	ctx := context.Background()
	wasUnschedulable := flags&1 != 0
	intruder := flags&2 != 0
	foreignAt := int(flags>>2) & 7
	lagging := flags&32 != 0
	// With no faults the model must reach completion, or it proves nothing.
	happy := flags&^32 == 0 && len(answers) == 0
	next := func() byte {
		if len(answers) == 0 {
			return 0
		}
		b := answers[0]
		answers = answers[1:]
		return b
	}
	if wasUnschedulable {
		node, err := k.CoreV1().Nodes().Get(ctx, "node", metav1.GetOptions{})
		require.NoError(t, err)
		node.Spec.Unschedulable = true
		_, err = k.CoreV1().Nodes().Update(ctx, node, metav1.UpdateOptions{})
		require.NoError(t, err)
	}
	s := start(t, c, req)
	operation := s.OperationID
	journalOwners := map[types.UID]bool{}
	for _, o := range storedJournal(t, k).Owners {
		journalOwners[o.UID] = true
	}
	claim := []corev1.Volume{{Name: "data", VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "data"}}}}
	ready := corev1.PodStatus{Phase: corev1.PodRunning, Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}}
	if intruder {
		pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: "apps", Name: "intruder-0", UID: "intruder-pod", OwnerReferences: []metav1.OwnerReference{{Kind: "StatefulSet", Name: "intruder", UID: "intruder", Controller: ptr.To(true)}}}, Spec: corev1.PodSpec{NodeName: "node", Volumes: claim}, Status: ready}
		require.NoError(t, k.Tracker().Add(pod))
	}

	k.PrependReactor("create", "pods", func(a ktesting.Action) (bool, runtime.Object, error) {
		if a.GetSubresource() != "eviction" {
			return false, nil, nil
		}
		e := a.(ktesting.CreateAction).GetObject().(*policyv1.Eviction)
		obj, err := k.Tracker().Get(podsResource, e.Namespace, e.Name)
		if err != nil {
			return true, nil, err
		}
		pod := obj.(*corev1.Pod)
		if owner := metav1.GetControllerOf(pod); owner == nil || !journalOwners[owner.UID] {
			t.Errorf("evicted %s/%s whose controller is outside the journal", e.Namespace, e.Name)
		}
		if e.DeleteOptions == nil || e.DeleteOptions.Preconditions == nil || e.DeleteOptions.Preconditions.UID == nil || *e.DeleteOptions.Preconditions.UID != pod.UID {
			t.Errorf("eviction of %s/%s without its UID precondition", e.Namespace, e.Name)
		}
		if pod.DeletionTimestamp != nil {
			t.Errorf("evicted terminating pod %s/%s again", e.Namespace, e.Name)
		}
		if err := evictionAnswer(next()); err != nil {
			return true, nil, err
		}
		if lagging {
			terminating := pod.DeepCopy()
			now := metav1.Now()
			terminating.DeletionTimestamp = &now
			return true, nil, k.Tracker().Update(podsResource, terminating, e.Namespace)
		}
		return true, nil, k.Tracker().Delete(podsResource, e.Namespace, e.Name)
	})
	k.PrependReactor("delete", "*", func(a ktesting.Action) (bool, runtime.Object, error) {
		if a.GetResource().Resource == "nodes" || (a.GetResource().Resource == "pods" && a.GetNamespace() != "agent") {
			t.Errorf("deleted %s %s/%s", a.GetResource().Resource, a.GetNamespace(), a.(ktesting.DeleteAction).GetName())
		}
		return false, nil, nil
	})
	k.PrependReactor("patch", "nodes", func(a ktesting.Action) (bool, runtime.Object, error) {
		p := a.(ktesting.PatchAction)
		obj, err := k.Tracker().Get(corev1.SchemeGroupVersion.WithResource("nodes"), "", p.GetName())
		if err == nil {
			if owner := obj.(*corev1.Node).Annotations[ownerAnnotation]; owner != "" && owner != operation {
				t.Errorf("patched node %s owned by operation %s", p.GetName(), owner)
			}
		}
		var ops []jsonPatchOp
		require.NoError(t, json.Unmarshal(p.GetPatch(), &ops))
		var annotations map[string]string
		var unschedulable *bool
		for _, op := range ops {
			switch op.Path {
			case "/metadata/annotations":
				require.NoError(t, json.Unmarshal(op.Value, &annotations))
			case "/spec/unschedulable":
				unschedulable = new(bool)
				require.NoError(t, json.Unmarshal(op.Value, unschedulable))
			}
		}
		if unschedulable == nil {
			t.Errorf("node patch without an explicit scheduling value")
		} else if annotations[ownerAnnotation] == "" && *unschedulable != wasUnschedulable {
			t.Errorf("restore set unschedulable=%v, original was %v", *unschedulable, wasUnschedulable)
		} else if annotations[ownerAnnotation] != "" && (annotations[ownerAnnotation] != operation || !*unschedulable) {
			t.Errorf("cordon wrote marker %q unschedulable=%v", annotations[ownerAnnotation], *unschedulable)
		}
		if err := evictionAnswer(next() >> 3); err != nil {
			return true, nil, err
		}
		return false, nil, nil
	})
	k.PrependReactor("update", "configmaps", func(ktesting.Action) (bool, runtime.Object, error) {
		if next()>>6 == 3 {
			return true, nil, errors.New("checkpoint response lost")
		}
		return false, nil, nil
	})

	refresh := func() *cephx.MountMaintenance {
		req.Action = "status"
		state, err := c.Execute(ctx, req)
		require.NoError(t, err)
		return state
	}
	for n := 1; n <= 48; n++ {
		if n == foreignAt {
			obj, err := k.Tracker().Get(corev1.SchemeGroupVersion.WithResource("nodes"), "", "node")
			require.NoError(t, err)
			node := obj.(*corev1.Node).DeepCopy()
			node.Annotations = map[string]string{ownerAnnotation: "foreign"}
			node.Spec.Unschedulable = true
			require.NoError(t, k.Tracker().Update(corev1.SchemeGroupVersion.WithResource("nodes"), node, ""))
		}
		pods, err := k.CoreV1().Pods("apps").List(ctx, metav1.ListOptions{})
		require.NoError(t, err)
		hasApp := false
		for _, p := range pods.Items {
			if p.DeletionTimestamp != nil {
				require.NoError(t, k.Tracker().Delete(podsResource, "apps", p.Name))
				continue
			}
			hasApp = hasApp || p.Name == "app-0"
		}
		if node, err := k.CoreV1().Nodes().Get(ctx, "node", metav1.GetOptions{}); err == nil && !hasApp && node.Annotations[ownerAnnotation] == "" {
			replacement := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: "apps", Name: "app-0", UID: types.UID("replacement-" + string(rune('a'+n%26))), OwnerReferences: []metav1.OwnerReference{{Kind: "StatefulSet", Name: "app", UID: "owner", Controller: ptr.To(true)}}}, Spec: corev1.PodSpec{NodeName: "node", Volumes: claim}, Status: ready}
			require.NoError(t, k.Tracker().Add(replacement))
		}
		if s.Phase == "complete" || s.Phase == "cancelled" {
			break
		}
		req.OperationId = operation
		req.ExpectedResourceVersion = s.ResourceVersion
		req.MaintenanceApproved = true
		req.Action = "step"
		if len(s.Blockers) > 0 {
			req.Action = []string{"resume", "cancel", "status"}[(next()>>4)%3]
		}
		if state, err := c.Execute(ctx, req); err == nil {
			s = state
		} else {
			s = refresh()
		}
	}

	node, err := k.CoreV1().Nodes().Get(ctx, "node", metav1.GetOptions{})
	require.NoError(t, err)
	if node.Annotations[ownerAnnotation] == operation {
		require.True(t, node.Spec.Unschedulable, "the marker is only held together with the cordon")
	}
	final := storedJournal(t, k)
	if final.Status.Phase == "complete" || final.Status.Phase == "cancelled" {
		require.NotEqual(t, operation, node.Annotations[ownerAnnotation], "a terminal operation holds no cordon")
	}
	if happy {
		require.Equal(t, "complete", final.Status.Phase)
		require.True(t, final.Status.Verified)
	}
	if final.Status.Phase == "complete" {
		require.False(t, intruder && foreignAt == 0, "a foreign-owned consumer cannot be drained")
	}
}

// For arbitrary journal bytes, load either fails or returns a journal that is
// bound to this agent and cluster with consistent node state; a loaded journal
// round-trips through save unchanged.
func FuzzJournalLoadRejectsOrRoundTrips(f *testing.F) {
	valid := journal{Status: cephx.MountMaintenance{Protocol: 1, ClusterUID: "cluster-uid", Generation: 2, OperationID: "operation", Phase: "renewing", Blockers: []string{}, Nodes: []cephx.MountNode{{Name: "node", UID: "node-uid", BootID: "boot", Phase: "draining", Workloads: []string{}}}}, Namespace: "rook", Name: "cluster", Identity: "identity", Nodes: []nodeState{{Evicted: []types.UID{"old-pod"}}}, Owners: []ownerState{{Namespace: "apps", Name: "app", Kind: "StatefulSet", UID: "owner", Ready: 1}}}
	seed := func(mutate func(*journal)) string {
		j := valid
		j.Status.Nodes = append([]cephx.MountNode(nil), valid.Status.Nodes...)
		j.Nodes = append([]nodeState(nil), valid.Nodes...)
		mutate(&j)
		b, _ := json.Marshal(j)
		return string(b)
	}
	f.Add(seed(func(*journal) {}))
	f.Add(seed(func(j *journal) { j.Nodes = nil }))
	f.Add(seed(func(j *journal) { j.Status.Nodes = append(j.Status.Nodes, cephx.MountNode{Name: "extra"}) }))
	f.Add(seed(func(j *journal) { j.Identity = "other agent" }))
	f.Add(seed(func(j *journal) { j.Status.ClusterUID = "replacement" }))
	f.Add(seed(func(j *journal) { j.Namespace = "other" }))
	f.Add(seed(func(j *journal) { j.Name = "other" }))
	f.Add(seed(func(j *journal) { j.Status.Protocol = 2 }))
	f.Add(seed(func(j *journal) { j.Status.OperationID = "" }))
	f.Add(`{"status":{"protocol":1,"operation_id":"x","cluster_uid":"cluster-uid","nodes":[]},"namespace":"rook","name":"cluster","identity":"identity","nodes":[],"nodes_extra":1}`)
	f.Add(`{"status":{"protocol":1.5}}`)
	f.Add("{")
	f.Add("")
	f.Add("null")
	f.Fuzz(func(t *testing.T, data string) {
		c, k, req := fixture(t)
		ctx := context.Background()
		_, err := k.CoreV1().ConfigMaps("agent").Create(ctx, &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: journalName}, Data: map[string]string{journalDataKey: data}}, metav1.CreateOptions{})
		require.NoError(t, err)
		cm, j, err := c.loadJournal(ctx, req)
		if err != nil {
			require.Nil(t, j)
			return
		}
		require.Equal(t, 1, j.Status.Protocol)
		require.NotEmpty(t, j.Status.OperationID)
		require.Len(t, j.Nodes, len(j.Status.Nodes))
		require.Equal(t, c.config.Identity, j.Identity)
		require.Equal(t, req.ClusterUid, j.Status.ClusterUID)
		require.Equal(t, req.Namespace, j.Namespace)
		require.Equal(t, req.ClusterName, j.Name)
		_, err = c.save(ctx, cm, j)
		require.NoError(t, err)
		_, again, err := c.loadJournal(ctx, req)
		require.NoError(t, err)
		first, err := json.Marshal(j)
		require.NoError(t, err)
		second, err := json.Marshal(again)
		require.NoError(t, err)
		require.JSONEq(t, string(first), string(second))
	})
}
