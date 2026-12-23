package mountmaintenance

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/cephx"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	kubefake "k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/rest"
	ktesting "k8s.io/client-go/testing"
)

func helperFixture(t *testing.T) (*Controller, *kubefake.Clientset, *journal, cephx.MountNode) {
	t.Helper()
	c, k, _ := fixture(t)
	self := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "agent", Namespace: "agent"}, Status: corev1.PodStatus{ContainerStatuses: []corev1.ContainerStatus{{Name: "agent", ImageID: "docker-pullable://registry/agent@sha256:" + strings.Repeat("a", 64)}}}}
	_, err := k.CoreV1().Pods("agent").Create(context.Background(), self, metav1.CreateOptions{})
	require.NoError(t, err)
	j := &journal{Status: cephx.MountMaintenance{OperationID: "operation"}}
	return c, k, j, cephx.MountNode{Name: "node", UID: "node-uid", BootID: "boot"}
}

func TestProbeCheckpointsCreationAndWaitsForConfirmedDeletion(t *testing.T) {
	c, k, j, node := helperFixture(t)
	ctx := context.Background()
	result, err := c.probe(ctx, j, node)
	require.NoError(t, err)
	require.Nil(t, result)
	require.NotEmpty(t, j.ProbeName)
	_, err = k.CoreV1().Pods("agent").Get(ctx, j.ProbeName, metav1.GetOptions{})
	require.Error(t, err, "identity must be checkpointed before creation")
	result, err = c.probe(ctx, j, node)
	require.NoError(t, err)
	require.Nil(t, result)
	pod, err := k.CoreV1().Pods("agent").Get(ctx, j.ProbeName, metav1.GetOptions{})
	require.NoError(t, err)
	pod.UID = types.UID("probe-uid")
	_, err = k.CoreV1().Pods("agent").Update(ctx, pod, metav1.UpdateOptions{})
	require.NoError(t, err)
	result, err = c.probe(ctx, j, node)
	require.NoError(t, err)
	require.Nil(t, result)
	require.Equal(t, pod.UID, j.ProbeUID)
	want := &MountProbe{Protocol: 1, Nonce: j.ProbeName, CredentialUsers: []string{}}
	j.ProbeResult = want
	result, err = c.probe(ctx, j, node)
	require.NoError(t, err)
	require.Nil(t, result, "delete response is not proof of disappearance")
	require.Same(t, want, j.ProbeResult)
	result, err = c.probe(ctx, j, node)
	require.NoError(t, err)
	require.Same(t, want, result)
	require.Empty(t, j.ProbeName)
	require.Empty(t, j.ProbeUID)
	require.Nil(t, j.ProbeResult)
	for _, action := range k.Actions() {
		if action.GetVerb() == "delete" && action.GetResource().Resource == "pods" {
			require.Equal(t, pod.UID, *action.(ktesting.DeleteAction).GetDeleteOptions().Preconditions.UID)
		}
	}
}

// Mount maintenance spec criterion 17: a pod that is not provably our probe
// (another UID, label, node, command, args or container set, or another image
// before its UID was recorded) is never trusted, never deleted by the probe
// step and never counted as a failed attempt of ours. Cancellation deletes a
// probe by this operation's label and, once recorded, its UID (as the delete's
// precondition), whatever it runs; one with another label or UID it never
// deletes.
func TestForeignProbeStillFails(t *testing.T) {
	for _, mode := range []string{"uid", "image and uid", "image before the uid was recorded", "command", "args", "node", "label", "containers"} {
		t.Run(mode, func(t *testing.T) {
			c, k, j, node := helperFixture(t)
			ctx := context.Background()
			_, err := c.probe(ctx, j, node)
			require.NoError(t, err)
			_, err = c.probe(ctx, j, node)
			require.NoError(t, err)
			pod, err := k.CoreV1().Pods("agent").Get(ctx, j.ProbeName, metav1.GetOptions{})
			require.NoError(t, err)
			j.ProbeUID = "original"
			pod.UID = "original"
			switch mode {
			case "uid":
				pod.UID = "replacement"
			case "image and uid":
				pod.UID = "replacement"
				pod.Spec.Containers[0].Image = "untrusted:latest"
			case "image before the uid was recorded":
				j.ProbeUID = ""
				pod.Spec.Containers[0].Image = "untrusted:latest"
			case "command":
				pod.Spec.Containers[0].Command = []string{"sh"}
			case "args":
				pod.Spec.Containers[0].Args = []string{"different"}
			case "node":
				pod.Spec.NodeName = "other"
			case "label":
				pod.Labels[helperLabel] = "other"
			case "containers":
				pod.Spec.Containers = nil
			}
			_, err = k.CoreV1().Pods("agent").Update(ctx, pod, metav1.UpdateOptions{})
			require.NoError(t, err)
			k.ClearActions()
			result, err := c.probe(ctx, j, node)
			require.Error(t, err)
			require.Nil(t, result)
			require.Nil(t, j.ProbeResult)
			require.Zero(t, j.ProbeFailures, "a foreign pod is not an attempt of ours")
			for _, action := range k.Actions() {
				require.NotEqual(t, "delete", action.GetVerb(), "a foreign pod is never deleted")
			}

			k.ClearActions()
			err = c.cancelStep(ctx, j)
			var deletes []ktesting.DeleteAction
			for _, action := range k.Actions() {
				if action.GetVerb() == "delete" {
					deletes = append(deletes, action.(ktesting.DeleteAction))
				}
			}
			switch mode {
			case "uid", "image and uid", "label":
				require.ErrorContains(t, err, "probe cleanup refused", "cancellation never deletes a pod with another label or UID")
				require.Empty(t, deletes)
			default:
				require.NoError(t, err)
				require.Len(t, deletes, 1, "cancellation deletes the probe with our label and UID")
				require.Equal(t, j.ProbeName, deletes[0].GetName())
				require.Equal(t, types.UID("original"), *deletes[0].GetDeleteOptions().Preconditions.UID)
			}
		})
	}
}

// A probe that failed or was still unfinished at its probeWaitLimit-th
// observation is deleted (UID precondition, confirmed gone) and replaced by a
// probe with a fresh identity, up to probeAttempts consecutive failures; then
// the failure becomes a blocker.
func TestFailedOrExpiredProbeIsReplacedWithinBoundedRetries(t *testing.T) {
	for _, mode := range []string{"failed", "expired"} {
		t.Run(mode, func(t *testing.T) {
			c, k, j, node := helperFixture(t)
			ctx := context.Background()
			names := map[string]bool{}
			uids := map[types.UID]bool{}
			for attempt := 1; attempt <= probeAttempts; attempt++ {
				_, err := c.probe(ctx, j, node)
				require.NoError(t, err)
				require.False(t, names[j.ProbeName], "a replacement probe needs a fresh identity")
				names[j.ProbeName] = true
				_, err = c.probe(ctx, j, node)
				require.NoError(t, err)
				pod, err := k.CoreV1().Pods("agent").Get(ctx, j.ProbeName, metav1.GetOptions{})
				require.NoError(t, err)
				pod.UID = types.UID(fmt.Sprintf("probe-%d", attempt))
				uids[pod.UID] = true
				if mode == "failed" {
					pod.Status.Phase = corev1.PodFailed
				}
				_, err = k.CoreV1().Pods("agent").Update(ctx, pod, metav1.UpdateOptions{})
				require.NoError(t, err)
				if mode == "expired" {
					// Unfinished at every observation short of the limit.
					for n := 1; n < probeWaitLimit; n++ {
						result, err := c.probe(ctx, j, node)
						require.NoError(t, err)
						require.Nil(t, result)
						require.Equal(t, attempt-1, j.ProbeFailures)
					}
				}
				result, err := c.probe(ctx, j, node)
				require.Nil(t, result)
				if attempt < probeAttempts {
					require.NoError(t, err, "a failed probe is retried, not a blocker")
				} else {
					require.ErrorContains(t, err, fmt.Sprintf("failed %d times", probeAttempts))
					require.ErrorContains(t, err, node.Name)
				}
				_, err = k.CoreV1().Pods("agent").Get(ctx, pod.Name, metav1.GetOptions{})
				require.True(t, apierrors.IsNotFound(err), "the failed probe is deleted")
				require.Equal(t, pod.Name, j.ProbeName, "the identity is kept until the deletion is observed")
				if attempt == probeAttempts {
					j.ProbeFailures = 0 // resume
				}
				result, err = c.probe(ctx, j, node)
				require.NoError(t, err)
				require.Nil(t, result)
				require.Empty(t, j.ProbeName)
				require.Empty(t, j.ProbeUID)
			}
			for _, action := range k.Actions() {
				if action.GetVerb() == "delete" && action.GetResource().Resource == "pods" {
					uid := action.(ktesting.DeleteAction).GetDeleteOptions().Preconditions.UID
					require.NotNil(t, uid)
					require.True(t, uids[*uid])
				}
			}
		})
	}
}

// The last attempt names its failure although the probe's deletion cannot be
// read: the count is not lost, so no fourth probe is created.
func TestTheLastProbeFailureIsReportedWhenItsDeletionCannotBeRead(t *testing.T) {
	c, k, j, node := helperFixture(t)
	ctx := context.Background()
	for range 2 {
		_, err := c.probe(ctx, j, node)
		require.NoError(t, err)
	}
	pod, err := k.CoreV1().Pods("agent").Get(ctx, j.ProbeName, metav1.GetOptions{})
	require.NoError(t, err)
	pod.UID, pod.Status.Phase = "probe-3", corev1.PodFailed
	_, err = k.CoreV1().Pods("agent").Update(ctx, pod, metav1.UpdateOptions{})
	require.NoError(t, err)
	j.ProbeFailures = probeAttempts - 1
	reads, answer := 0, error(apierrors.NewServiceUnavailable("unavailable"))
	k.PrependReactor("get", "pods", func(a ktesting.Action) (bool, runtime.Object, error) {
		if get, ok := a.(ktesting.GetAction); !ok || get.GetName() != pod.Name {
			return false, nil, nil
		}
		reads++
		return reads > 1 && answer != nil, nil, answer // the deletion's own read
	})
	_, err = c.probe(ctx, j, node)
	require.False(t, unanswered(err), "%v", err)
	require.ErrorContains(t, err, fmt.Sprintf("failed %d times", probeAttempts))
	require.True(t, j.ProbeDiscard)

	// Resume deletes that probe before it creates another one.
	answer, j.ProbeFailures = nil, 0
	_, err = c.probe(ctx, j, node)
	require.NoError(t, err)
	require.Equal(t, pod.Name, j.ProbeName)
	_, err = k.CoreV1().Pods("agent").Get(ctx, pod.Name, metav1.GetOptions{})
	require.True(t, apierrors.IsNotFound(err))
}

// A successful probe ends the failure streak of its node.
func TestSuccessfulProbeResetsFailureCountAndResumeRetries(t *testing.T) {
	c, _, j, node := helperFixture(t)
	ctx := context.Background()
	j.ProbeFailures = probeAttempts - 1
	j.ProbeName = "probe"
	j.ProbeResult = &MountProbe{Protocol: 1, CredentialUsers: []string{}}
	result, err := c.probe(ctx, j, node)
	require.NoError(t, err)
	require.NotNil(t, result)
	require.Zero(t, j.ProbeFailures)

	c, _, req := fixture(t)
	start(t, c, req)
	cm, stored, err := c.loadJournal(ctx, req)
	require.NoError(t, err)
	stored.ProbeFailures = probeAttempts
	stored.Failure = "node inspection failed"
	s, err := c.save(ctx, cm, stored)
	require.NoError(t, err)
	req.Action = "resume"
	req.ExpectedResourceVersion = s.ResourceVersion
	_, err = c.Execute(ctx, req)
	require.NoError(t, err)
	_, stored, err = c.loadJournal(ctx, req)
	require.NoError(t, err)
	require.Zero(t, stored.ProbeFailures, "resume grants a fresh set of probe attempts")
}

func TestProbeErrorsPreserveCheckpointAndNeverDeleteForeignPods(t *testing.T) {
	for _, mode := range []string{"get", "create", "self", "digest", "delete", "foreign", "terminating"} {
		t.Run(mode, func(t *testing.T) {
			testProbeErrorsPreserveCheckpointAndNeverDeleteForeignPodsCase(t, mode)
		})
	}
	c, _, _, _ := helperFixture(t)
	done, err := c.deleteProbe(context.Background(), &journal{})
	require.NoError(t, err)
	require.True(t, done)
}

func TestProbeResultRequiresCompleteMatchingSuccessfulEvidence(t *testing.T) {
	for _, field := range []string{"mounts", "rbd_devices", "nbd_devices", "kernel_clients", "fuse_clients", "fips"} {
		for _, prefix := range []string{"omit:", "null:"} {
			t.Run(prefix+field, func(t *testing.T) { testProbeResultRequiresCompleteMatchingSuccessfulEvidenceCase(t, prefix+field) })
		}
	}
	for _, mode := range []string{"valid", "http", "oversize", "json", "protocol", "nonce", "boot", "users", "negative", "error", "failed", "kernel"} {
		t.Run(mode, func(t *testing.T) {
			testProbeResultRequiresCompleteMatchingSuccessfulEvidenceCase(t, mode)
		})
	}
}

func testProbeErrorsPreserveCheckpointAndNeverDeleteForeignPodsCase(t *testing.T, mode string) {
	t.Helper()
	c, k, j, node := helperFixture(t)
	ctx := context.Background()
	_, err := c.probe(ctx, j, node)
	require.NoError(t, err)
	if mode == "delete" || mode == "foreign" || mode == "terminating" {
		_, err = c.probe(ctx, j, node)
		require.NoError(t, err)
		pod, err := k.CoreV1().Pods("agent").Get(ctx, j.ProbeName, metav1.GetOptions{})
		require.NoError(t, err)
		if mode == "foreign" {
			pod.Labels[helperLabel] = "foreign"
		}
		if mode == "terminating" {
			now := metav1.Now()
			pod.DeletionTimestamp = &now
		}
		_, err = k.CoreV1().Pods("agent").Update(ctx, pod, metav1.UpdateOptions{})
		require.NoError(t, err)
		j.ProbeResult = &MountProbe{Protocol: 1}
	}
	if mode == "self" {
		require.NoError(t, k.CoreV1().Pods("agent").Delete(ctx, "agent", metav1.DeleteOptions{}))
	}
	if mode == "digest" {
		self, err := k.CoreV1().Pods("agent").Get(ctx, "agent", metav1.GetOptions{})
		require.NoError(t, err)
		self.Status.ContainerStatuses = nil
		_, err = k.CoreV1().Pods("agent").Update(ctx, self, metav1.UpdateOptions{})
		require.NoError(t, err)
	}
	if mode == "get" || mode == "create" || mode == "delete" {
		k.PrependReactor(mode, "pods", func(ktesting.Action) (bool, runtime.Object, error) { return true, nil, errors.New("unavailable") })
	}
	name := j.ProbeName
	result, err := c.probe(ctx, j, node)
	if mode == "terminating" {
		require.NoError(t, err)
	} else {
		require.Error(t, err)
	}
	require.Nil(t, result)
	require.Equal(t, name, j.ProbeName)
}

func testProbeResultRequiresCompleteMatchingSuccessfulEvidenceCase(t *testing.T, mode string) {
	t.Helper()
	p := MountProbe{Protocol: 1, Nonce: "probe", BootID: "boot", Kernel: "7.0.1", CredentialUsers: []string{}}
	phase := corev1.PodSucceeded
	switch mode {
	case "protocol":
		p.Protocol = 2
	case "nonce":
		p.Nonce = "other"
	case "boot":
		p.BootID = "other"
	case "users":
		p.CredentialUsers = nil
	case "negative":
		p.Mounts = -1
	case "error":
		p.Error = "incomplete"
	case "failed":
		phase = corev1.PodFailed
	case "kernel":
		p.Kernel = "4.1.0"
	}
	data, err := json.Marshal(p)
	require.NoError(t, err)
	if op, field, ok := strings.Cut(mode, ":"); ok {
		var doc map[string]any
		require.NoError(t, json.Unmarshal(data, &doc))
		if op == "omit" {
			delete(doc, field)
		} else {
			doc[field] = nil
		}
		data, err = json.Marshal(doc)
		require.NoError(t, err)
	}
	if mode == "oversize" {
		data = []byte(strings.Repeat("x", 4097))
	}
	if mode == "json" {
		data = []byte("{")
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		require.Equal(t, "/api/v1/namespaces/agent/pods/probe/log", r.URL.Path)
		require.Equal(t, "4097", r.URL.Query().Get("limitBytes"))
		if mode == "http" {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		_, _ = w.Write(data)
	}))
	defer server.Close()
	client, err := kubernetes.NewForConfig(&rest.Config{Host: server.URL})
	require.NoError(t, err)
	c := &Controller{kube: client, config: Config{Namespace: "agent"}}
	j := &journal{ProbeName: "probe"}
	result, err := c.readProbeResult(context.Background(), j, cephx.MountNode{BootID: "boot"}, &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "probe"}, Status: corev1.PodStatus{Phase: phase}})
	require.Nil(t, result)
	if mode == "valid" {
		require.NoError(t, err)
		require.Equal(t, &p, j.ProbeResult)
	} else {
		require.Error(t, err)
		require.Nil(t, j.ProbeResult)
	}
}

// probeObserved runs a fresh probe of j up to its first observation as an
// unfinished pod with uid, as the steps after its creation do.
func probeObserved(t *testing.T, c *Controller, k *kubefake.Clientset, j *journal, node cephx.MountNode, uid types.UID) *corev1.Pod {
	t.Helper()
	ctx := context.Background()
	_, err := c.probe(ctx, j, node) // checkpoint the name
	require.NoError(t, err)
	_, err = c.probe(ctx, j, node) // create
	require.NoError(t, err)
	pod, err := k.CoreV1().Pods("agent").Get(ctx, j.ProbeName, metav1.GetOptions{})
	require.NoError(t, err)
	pod.UID = uid
	pod, err = k.CoreV1().Pods("agent").Update(ctx, pod, metav1.UpdateOptions{})
	require.NoError(t, err)
	result, err := c.probe(ctx, j, node)
	require.NoError(t, err)
	require.Nil(t, result)
	require.Equal(t, uid, j.ProbeUID)
	return pod
}

// Mount maintenance spec criterion 17: a probe of our own whose UID was
// recorded and that vanished before its result was read (a cleanup job,
// the descheduler, preemption) is a failed attempt: it is replaced under a
// fresh identity, bounded by the attempts, never recreated as it was.
func TestVanishedOwnProbeIsRetriedWithinAttempts(t *testing.T) {
	c, k, j, node := helperFixture(t)
	ctx := context.Background()
	names := map[string]bool{}
	for attempt := 1; attempt <= probeAttempts; attempt++ {
		pod := probeObserved(t, c, k, j, node, types.UID(fmt.Sprintf("probe-%d", attempt)))
		require.False(t, names[pod.Name], "each attempt has a fresh identity")
		names[pod.Name] = true
		require.NoError(t, k.Tracker().Delete(podsResource, "agent", pod.Name))
		k.ClearActions()
		result, err := c.probe(ctx, j, node)
		require.Nil(t, result)
		require.Equal(t, attempt, j.ProbeFailures)
		if attempt < probeAttempts {
			require.NoError(t, err, "a vanished probe of our own is a failed attempt, not a blocker")
		} else {
			require.ErrorContains(t, err, fmt.Sprintf("failed %d times", probeAttempts))
			require.ErrorContains(t, err, "disappeared")
		}
		for _, action := range k.Actions() {
			require.NotEqual(t, "create", action.GetVerb(), "a vanished probe is not recreated under its identity")
		}
		_, err = c.probe(ctx, j, node) // observed gone: the identity is cleared
		require.NoError(t, err)
		require.Empty(t, j.ProbeName)
		require.Empty(t, j.ProbeUID)
	}
}

// Mount maintenance spec criterion 17: a probe of our own (our label, the
// recorded UID) built from the previous agent image, because the agent was
// upgraded during the probe, is deleted with its UID precondition and
// replaced by a probe of the running image.
func TestUpgradedImageProbeIsReplaced(t *testing.T) {
	c, k, j, node := helperFixture(t)
	ctx := context.Background()
	old := probeObserved(t, c, k, j, node, "probe-old-image")
	upgraded := "registry/agent@sha256:" + strings.Repeat("b", 64)
	self, err := k.CoreV1().Pods("agent").Get(ctx, "agent", metav1.GetOptions{})
	require.NoError(t, err)
	self.Status.ContainerStatuses[0].ImageID = "docker-pullable://" + upgraded
	_, err = k.CoreV1().Pods("agent").Update(ctx, self, metav1.UpdateOptions{})
	require.NoError(t, err)
	k.ClearActions()
	result, err := c.probe(ctx, j, node)
	require.NoError(t, err, "a probe of our own from the previous image is a failed attempt")
	require.Nil(t, result)
	require.Equal(t, 1, j.ProbeFailures)
	_, err = k.CoreV1().Pods("agent").Get(ctx, old.Name, metav1.GetOptions{})
	require.True(t, apierrors.IsNotFound(err), "the previous image's probe is deleted")
	deletes := 0
	for _, action := range k.Actions() {
		if action.GetVerb() == "delete" && action.GetResource().Resource == "pods" {
			deletes++
			require.Equal(t, old.UID, *action.(ktesting.DeleteAction).GetDeleteOptions().Preconditions.UID)
		}
	}
	require.Equal(t, 1, deletes)
	_, err = c.probe(ctx, j, node) // observed gone: the identity is cleared
	require.NoError(t, err)
	require.Empty(t, j.ProbeName)
	_, err = c.probe(ctx, j, node) // a fresh identity
	require.NoError(t, err)
	require.NotEqual(t, old.Name, j.ProbeName)
	_, err = c.probe(ctx, j, node) // created from the running image
	require.NoError(t, err)
	replacement, err := k.CoreV1().Pods("agent").Get(ctx, j.ProbeName, metav1.GetOptions{})
	require.NoError(t, err)
	require.Equal(t, upgraded, replacement.Spec.Containers[0].Image)
}

// Mount maintenance spec criterion 17: a probe pod the kubelet never confirms
// deleted (its node lost power) stops cancellation with a persisted blocker
// naming the pod, its node and the remedies, after a margin past its grace
// period; cancellation never reports cancelled while the pod exists, and
// finishes once it is gone.
func TestStuckTerminatingProbeBlocksCancellation(t *testing.T) {
	c, k, req := fixture(t)
	ctx := context.Background()
	start(t, c, req)
	cm, j, err := c.loadJournal(ctx, req)
	require.NoError(t, err)
	j.ProbeName = "cefiro-mount-stuck"
	j.ProbeUID = "probe-uid"
	deleted := metav1.Now()
	stuck := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: "agent", Name: j.ProbeName, UID: j.ProbeUID, Labels: map[string]string{helperLabel: j.Status.OperationID}, DeletionTimestamp: &deleted}, Spec: corev1.PodSpec{NodeName: "node"}, Status: corev1.PodStatus{Phase: corev1.PodRunning}}
	require.NoError(t, k.Tracker().Add(stuck))
	s, err := c.save(ctx, cm, j)
	require.NoError(t, err)
	req.Action = "cancel"
	req.ExpectedResourceVersion = s.ResourceVersion
	s, err = c.Execute(ctx, req)
	require.NoError(t, err)
	for steps := 0; steps < 60 && len(s.Blockers) == 0 && s.Phase != "cancelled"; steps++ {
		s = advance(t, c, req, s)
		if steps < 10 {
			require.Empty(t, s.Blockers, "a probe within its grace period is waited for")
		}
	}
	require.Equal(t, "cancelling", s.Phase, "cancellation never finishes while the probe exists")
	blocker := strings.Join(s.Blockers, " ")
	require.Contains(t, blocker, "agent/"+stuck.Name)
	require.Contains(t, blocker, "node node")
	require.Contains(t, blocker, "Node object")
	require.Contains(t, blocker, "--force")
	require.Equal(t, s.Blockers, storedJournal(t, k).Status.Blockers, "the blocker is persisted")

	// The operator force-deletes the pod and cancels again.
	require.NoError(t, k.Tracker().Delete(podsResource, "agent", stuck.Name))
	req.Action = "cancel"
	req.ExpectedResourceVersion = s.ResourceVersion
	s, err = c.Execute(ctx, req)
	require.NoError(t, err)
	s = advance(t, c, req, s)
	require.Equal(t, "cancelled", s.Phase)
}

// Mount maintenance spec criterion 17: an unfinished probe is bounded by the
// steps that observed it, not by the agent clock against the API server's
// creationTimestamp: a skewed agent clock neither expires a fresh probe nor
// keeps a stuck one forever.
func TestProbeExpiryDoesNotCompareHostClocks(t *testing.T) {
	for _, skew := range []time.Duration{3 * time.Minute, -3 * time.Minute} {
		t.Run(skew.String(), func(t *testing.T) {
			c, k, j, node := helperFixture(t)
			ctx := context.Background()
			c.now = func() time.Time { return time.Now().Add(skew) }
			_, err := c.probe(ctx, j, node)
			require.NoError(t, err)
			_, err = c.probe(ctx, j, node)
			require.NoError(t, err)
			pod, err := k.CoreV1().Pods("agent").Get(ctx, j.ProbeName, metav1.GetOptions{})
			require.NoError(t, err)
			pod.UID = "probe"
			pod.CreationTimestamp = metav1.Now() // the API server's clock
			_, err = k.CoreV1().Pods("agent").Update(ctx, pod, metav1.UpdateOptions{})
			require.NoError(t, err)
			observations := 0
			for ; observations < 200 && j.ProbeFailures == 0; observations++ {
				result, err := c.probe(ctx, j, node)
				require.NoError(t, err)
				require.Nil(t, result)
			}
			// At the API worker's 3-second cadence, 40 observations span at
			// least 2 minutes by any clock.
			require.GreaterOrEqual(t, observations, 40, "a fresh probe is not expired by a clock ahead of the API server")
			require.Equal(t, 1, j.ProbeFailures, "a probe that never finishes is still replaced")
		})
	}
}
