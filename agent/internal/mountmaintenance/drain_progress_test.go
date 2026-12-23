package mountmaintenance

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"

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
)

var nodesResource = corev1.SchemeGroupVersion.WithResource("nodes")

// testClock is a controller clock a test moves by hand.
type testClock struct{ now time.Time }

func useClock(c *Controller) *testClock {
	clock := &testClock{now: time.Date(2026, 10, 6, 12, 0, 0, 0, time.UTC)}
	c.now = func() time.Time { return clock.now }
	return clock
}

// evictions lists the eviction requests by pod name.
func evictions(k *kubefake.Clientset) []string {
	names := []string{}
	for _, action := range k.Actions() {
		if action.GetSubresource() == "eviction" {
			names = append(names, action.(ktesting.CreateAction).GetObject().(*policyv1.Eviction).Name)
		}
	}
	return names
}

// addAppConsumers adds Ready consumers of the fixture's StatefulSet on its node
// and raises its replicas to match.
func addAppConsumers(t *testing.T, k *kubefake.Clientset, names ...string) {
	t.Helper()
	for _, name := range names {
		require.NoError(t, k.Tracker().Add(consumerPod(name, types.UID(name+"-uid"), controllerRef("StatefulSet", "app", "owner"), true)))
	}
	setReplicas(t, k, "StatefulSet", "app", int32(1+len(names)))
}

// bumpNode changes the node the way another writer does (the kubelet, the
// attach/detach controller), giving it a new resourceVersion.
func bumpNode(t *testing.T, k *kubefake.Clientset, version string) {
	t.Helper()
	obj, err := k.Tracker().Get(nodesResource, "", "node")
	require.NoError(t, err)
	node := obj.(*corev1.Node).DeepCopy()
	node.ResourceVersion = version
	node.Status.VolumesAttached = append(node.Status.VolumesAttached, corev1.AttachedVolume{Name: corev1.UniqueVolumeName("volume-" + version)})
	require.NoError(t, k.Tracker().Update(nodesResource, node, ""))
}

// patchTestFailed is the API server's answer to a JSON patch whose test
// operation failed: 422 with no field causes.
func patchTestFailed() error {
	return apierrors.NewGenericServerResponse(http.StatusUnprocessableEntity, "", schema.GroupResource{}, "", "testing value /metadata/resourceVersion failed: test failed", 0, false)
}

// Mount maintenance spec criteria 11 and 12: a consumer that is terminating or
// held by its disruption budget does not hold back the others. Each step
// evicts the first consumer that is neither, one eviction per step, and the
// node stays draining until every consumer is gone.
func TestDrainEvictsNextWhileEarlierTerminate(t *testing.T) {
	c, k, req := fixture(t)
	addAppConsumers(t, k, "app-1", "app-2")
	budgetHolds := true
	k.PrependReactor("create", "pods", func(a ktesting.Action) (bool, runtime.Object, error) {
		if a.GetSubresource() != "eviction" {
			return false, nil, nil
		}
		e := a.(ktesting.CreateAction).GetObject().(*policyv1.Eviction)
		switch {
		case e.Name == "app-0":
			markTerminating(t, k, e.Namespace, e.Name) // a long graceful shutdown
			return true, nil, nil
		case e.Name == "app-1" && budgetHolds:
			return true, nil, apierrors.NewTooManyRequests("budget", 1)
		}
		return true, nil, k.Tracker().Delete(podsResource, e.Namespace, e.Name)
	})
	s := advanceToNodePhase(t, c, req, start(t, c, req), "draining")

	s = advance(t, c, req, s)
	require.Equal(t, []string{"app-0"}, evictions(k))
	s = advance(t, c, req, s)
	require.Equal(t, []string{"app-0", "app-1", "app-2"}, evictions(k), "app-0 terminates and app-1 waits for its budget: app-2 is evicted meanwhile")
	require.Equal(t, "draining", s.Nodes[0].Phase)
	require.Empty(t, s.Blockers)

	s = advance(t, c, req, s)
	require.Equal(t, []string{"app-0", "app-1", "app-2", "app-1"}, evictions(k), "a terminating pod is never evicted again")
	require.Equal(t, "draining", s.Nodes[0].Phase, "a terminating consumer keeps the node draining")
	require.Contains(t, s.Nodes[0].Message, "disruption budget")
	require.Empty(t, s.Blockers)

	budgetHolds = false
	require.NoError(t, k.Tracker().Delete(podsResource, "apps", "app-0"))
	s = advance(t, c, req, s)
	require.Equal(t, []string{"app-0", "app-1", "app-2", "app-1", "app-1"}, evictions(k))
	s = advance(t, c, req, s)
	require.Equal(t, "verifying_unmount", s.Nodes[0].Phase)
	require.Empty(t, s.Blockers)
}

// Mount maintenance spec criterion 14: the 15-minute node limit counts from
// the node's last progress (its start, a node phase change, an accepted
// eviction), so a busy node that keeps evicting is not stopped, and the drain
// ending is progress for verifying_unmount.
// TestNodeStepRefusedAfterFifteenMinutes covers a node without progress.
func TestNodeLimitCountsFromLastProgress(t *testing.T) {
	c, k, req := fixture(t)
	clock := useClock(c)
	addAppConsumers(t, k, "app-1")
	evictByDeleting(k)
	s := advanceToNodePhase(t, c, req, start(t, c, req), "draining")
	clock.now = clock.now.Add(14 * time.Minute)
	s = advance(t, c, req, s)
	require.Equal(t, []string{"app-0"}, evictions(k))
	clock.now = clock.now.Add(14 * time.Minute)
	s = advance(t, c, req, s)
	require.Empty(t, s.Blockers, "28 minutes since the node started, 14 since its last eviction")
	require.Equal(t, []string{"app-0", "app-1"}, evictions(k))
	clock.now = clock.now.Add(14 * time.Minute)
	s = advance(t, c, req, s)
	require.Empty(t, s.Blockers)
	require.Equal(t, "verifying_unmount", s.Nodes[0].Phase)
	// 16 minutes since the last eviction, 2 since the drain ended: the phase
	// change is progress, so the probe runs.
	clock.now = clock.now.Add(2 * time.Minute)
	s = advance(t, c, req, s)
	require.Empty(t, s.Blockers)
	require.Equal(t, "restoring", s.Nodes[0].Phase)
}

// Mount maintenance spec criterion 14: a node in cordoning, draining or
// verifying_unmount that made no progress for 15 minutes stops: the step
// fails with an error naming the 15 minutes, before any node patch or
// eviction.
func TestNodeStepRefusedAfterFifteenMinutes(t *testing.T) {
	for _, phase := range []string{"cordoning", "draining", "verifying_unmount"} {
		t.Run("no progress in "+phase, func(t *testing.T) {
			c, k, req := fixture(t)
			clock := useClock(c)
			if phase == "verifying_unmount" {
				evictByDeleting(k)
				// The CSI driver never releases the mount.
				c.observe = func(context.Context, *journal, cephx.MountNode) (*MountProbe, error) {
					return &MountProbe{Protocol: 1, Mounts: 1, CredentialUsers: []string{}}, nil
				}
			} else {
				k.PrependReactor("create", "pods", func(a ktesting.Action) (bool, runtime.Object, error) {
					if a.GetSubresource() == "eviction" {
						return true, nil, apierrors.NewTooManyRequests("budget", 1)
					}
					return false, nil, nil
				})
			}
			s := advanceToNodePhase(t, c, req, start(t, c, req), phase)
			if phase != "cordoning" {
				s = advance(t, c, req, s)
				require.Equal(t, phase, s.Nodes[0].Phase, "a wait is no progress")
			}
			clock.now = clock.now.Add(15*time.Minute + time.Second)
			k.ClearActions()
			s = advance(t, c, req, s)
			require.Equal(t, phase, s.Nodes[0].Phase)
			require.Contains(t, strings.Join(s.Blockers, "\n"), "15 minutes")
			noEffects(t, k)
		})
	}
}

// Mount maintenance spec criterion 14: past the node limit, restoring still
// uncordons a node whose release is proven, and waiting_ready keeps waiting
// with a message instead of a failure.
func TestRestoreRunsAfterNodeLimit(t *testing.T) {
	c, k, req := fixture(t)
	clock := useClock(c)
	evictByDeleting(k)
	s := advanceToNodePhase(t, c, req, start(t, c, req), "restoring")
	clock.now = clock.now.Add(16 * time.Minute)
	s = advance(t, c, req, s)
	require.Empty(t, s.Blockers)
	require.Equal(t, "waiting_ready", s.Nodes[0].Phase)
	node, err := k.CoreV1().Nodes().Get(context.Background(), "node", metav1.GetOptions{})
	require.NoError(t, err)
	require.False(t, node.Spec.Unschedulable, "the node is uncordoned")
	require.Empty(t, node.Annotations[ownerAnnotation])

	// The replacement is slow to start: waiting_ready only says so.
	clock.now = clock.now.Add(16 * time.Minute)
	s = advance(t, c, req, s)
	require.Empty(t, s.Blockers)
	require.Equal(t, "waiting_ready", s.Nodes[0].Phase)
	require.Contains(t, s.Nodes[0].Message, "15 minutes")
	require.NoError(t, k.Tracker().Add(consumerPod("app-0", "new-pod", controllerRef("StatefulSet", "app", "owner"), true)))
	s = advance(t, c, req, s)
	require.Equal(t, "verified", s.Nodes[0].Phase)
	require.Empty(t, s.Blockers)
}

// Mount maintenance spec criteria 12 and 14: an optimistic-concurrency refusal
// wrote nothing. A node patch whose test failed because another writer
// changed the node, or an eviction whose UID precondition no longer matches,
// is re-observed by the next step instead of pausing the run.
func TestOptimisticConflictIsReobservedNotFailure(t *testing.T) {
	refuseNodePatch := func(t *testing.T, k *kubefake.Clientset, changeNode bool, refusal error) *int {
		refused := 0
		k.PrependReactor("patch", "nodes", func(ktesting.Action) (bool, runtime.Object, error) {
			if refused > 0 {
				return false, nil, nil
			}
			refused++
			if changeNode {
				bumpNode(t, k, "2")
			}
			return true, nil, refusal
		})
		return &refused
	}
	for _, refusal := range []struct {
		name string
		err  error
	}{{"test failed (422)", patchTestFailed()}, {"conflict (409)", apierrors.NewConflict(schema.GroupResource{Resource: "nodes"}, "node", errors.New("changed"))}} {
		t.Run("cordon "+refusal.name, func(t *testing.T) {
			c, k, req := fixture(t)
			s := advanceToNodePhase(t, c, req, start(t, c, req), "cordoning")
			refused := refuseNodePatch(t, k, true, refusal.err)
			s = advance(t, c, req, s)
			require.Equal(t, 1, *refused)
			require.Empty(t, s.Blockers, "nothing was written: re-observe, not a failure")
			require.Equal(t, "cordoning", s.Nodes[0].Phase)
			s = advance(t, c, req, s)
			require.Empty(t, s.Blockers)
			require.Equal(t, "draining", s.Nodes[0].Phase)
			node, err := k.CoreV1().Nodes().Get(context.Background(), "node", metav1.GetOptions{})
			require.NoError(t, err)
			require.True(t, node.Spec.Unschedulable)
			require.Equal(t, s.OperationID, node.Annotations[ownerAnnotation])
		})
		t.Run("restore "+refusal.name, func(t *testing.T) {
			c, k, req := fixture(t)
			evictByDeleting(k)
			s := advanceToNodePhase(t, c, req, start(t, c, req), "restoring")
			refused := refuseNodePatch(t, k, true, refusal.err)
			s = advance(t, c, req, s)
			require.Equal(t, 1, *refused)
			require.Empty(t, s.Blockers)
			require.Equal(t, "restoring", s.Nodes[0].Phase)
			s = advance(t, c, req, s)
			require.Empty(t, s.Blockers)
			require.Equal(t, "waiting_ready", s.Nodes[0].Phase)
		})
		t.Run("cancellation restore "+refusal.name, func(t *testing.T) {
			c, k, req := fixture(t)
			ctx := context.Background()
			advanceToNodePhase(t, c, req, start(t, c, req), "draining")
			req.Action = "cancel"
			s, err := c.Execute(ctx, req)
			require.NoError(t, err)
			require.Equal(t, "cancelling", s.Phase)
			refused := refuseNodePatch(t, k, true, refusal.err)
			s = advance(t, c, req, s)
			require.Equal(t, 1, *refused)
			require.Empty(t, s.Blockers, "nothing was written: re-observe, not a failure")
			require.Equal(t, "cancelling", s.Phase)
			node, err := k.CoreV1().Nodes().Get(ctx, "node", metav1.GetOptions{})
			require.NoError(t, err)
			require.True(t, node.Spec.Unschedulable, "the refused restore wrote nothing")
			for n := 0; n < 3 && s.Phase != "cancelled"; n++ {
				s = advance(t, c, req, s)
				require.Empty(t, s.Blockers)
			}
			require.Equal(t, "cancelled", s.Phase)
			node, err = k.CoreV1().Nodes().Get(ctx, "node", metav1.GetOptions{})
			require.NoError(t, err)
			require.False(t, node.Spec.Unschedulable)
			require.Empty(t, node.Annotations[ownerAnnotation])
		})
	}
	t.Run("a refusal of an unchanged node still fails", func(t *testing.T) {
		c, k, req := fixture(t)
		s := advanceToNodePhase(t, c, req, start(t, c, req), "cordoning")
		refuseNodePatch(t, k, false, patchTestFailed())
		s = advance(t, c, req, s)
		require.Contains(t, strings.Join(s.Blockers, "\n"), "scheduling change not confirmed")
	})
	// The refusal wrote nothing: what is missing is only why, so the next step
	// reads the node again (criterion 47). A read the API server refuses leaves
	// the change unconfirmed.
	for name, answer := range map[string]error{
		"does not answer": apierrors.NewServiceUnavailable("unavailable"),
		"is refused":      apierrors.NewForbidden(schema.GroupResource{Resource: "nodes"}, "node", nil),
	} {
		t.Run("a refusal whose next read of the node "+name, func(t *testing.T) {
			c, k, req := fixture(t)
			s := advanceToNodePhase(t, c, req, start(t, c, req), "cordoning")
			refused := refuseNodePatch(t, k, false, patchTestFailed())
			k.PrependReactor("get", "nodes", func(ktesting.Action) (bool, runtime.Object, error) {
				return *refused == 1 && answer != nil, nil, answer
			})
			s = advance(t, c, req, s)
			require.Equal(t, 1, *refused)
			require.Equal(t, "cordoning", s.Nodes[0].Phase)
			if !apierrors.IsServiceUnavailable(answer) {
				require.Contains(t, strings.Join(s.Blockers, "\n"), "scheduling change not confirmed")
				return
			}
			require.Empty(t, s.Blockers)
			require.Equal(t, 1, storedJournal(t, k).ReadFailures)
			answer = nil
			s = advance(t, c, req, s)
			require.Equal(t, "draining", s.Nodes[0].Phase)
		})
	}
	t.Run("eviction UID precondition (409)", func(t *testing.T) {
		c, k, req := fixture(t)
		replaced := false
		k.PrependReactor("create", "pods", func(a ktesting.Action) (bool, runtime.Object, error) {
			if a.GetSubresource() != "eviction" {
				return false, nil, nil
			}
			e := a.(ktesting.CreateAction).GetObject().(*policyv1.Eviction)
			if !replaced {
				replaced = true
				return true, nil, apierrors.NewConflict(schema.GroupResource{Resource: "pods"}, e.Name, errors.New("Precondition failed: UID in precondition: old-pod, UID in object meta: other"))
			}
			return true, nil, k.Tracker().Delete(podsResource, e.Namespace, e.Name)
		})
		s := advanceToNodePhase(t, c, req, start(t, c, req), "draining")
		s = advance(t, c, req, s)
		require.Empty(t, s.Blockers, "nothing was evicted: re-observe, not a failure")
		require.Equal(t, "draining", s.Nodes[0].Phase)
		require.Empty(t, storedJournal(t, k).Nodes[0].Evicted)
		s = advance(t, c, req, s)
		require.Empty(t, s.Blockers)
		require.Equal(t, []string{"app-0", "app-0"}, evictions(k))
		s = advance(t, c, req, s)
		require.Equal(t, "verifying_unmount", s.Nodes[0].Phase)
	})
}

// Mount maintenance spec criterion 12: a consumer that lands back on the
// cordoned node after its drain began (a toleration or a pinned template added
// after the plan, a scheduler that ignores the cordon) is not evicted again,
// which would only churn it: the step fails with a blocker naming it.
func TestReturningConsumerIsNotEvictedAgain(t *testing.T) {
	for _, mode := range []string{"draining", "verifying_unmount"} {
		t.Run(mode, func(t *testing.T) {
			c, k, req := fixture(t)
			returning := 0
			k.PrependReactor("create", "pods", func(a ktesting.Action) (bool, runtime.Object, error) {
				if a.GetSubresource() != "eviction" {
					return false, nil, nil
				}
				e := a.(ktesting.CreateAction).GetObject().(*policyv1.Eviction)
				if err := k.Tracker().Delete(podsResource, e.Namespace, e.Name); err != nil {
					return true, nil, err
				}
				if mode == "draining" {
					// The StatefulSet recreates the pod, and it lands on the
					// cordoned node again.
					returning++
					return true, nil, k.Tracker().Add(consumerPod(e.Name, types.UID("returned-"+string(rune('a'+returning))), controllerRef("StatefulSet", "app", "owner"), false))
				}
				return true, nil, nil
			})
			s := advanceToNodePhase(t, c, req, start(t, c, req), "draining")
			s = advance(t, c, req, s)
			require.Equal(t, []string{"app-0"}, evictions(k))
			if mode == "verifying_unmount" {
				s = advance(t, c, req, s)
				require.Equal(t, "verifying_unmount", s.Nodes[0].Phase)
				require.NoError(t, k.Tracker().Add(consumerPod("app-0", "returned", controllerRef("StatefulSet", "app", "owner"), false)))
				s = advance(t, c, req, s)
				require.Equal(t, "draining", s.Nodes[0].Phase)
			}
			s = advance(t, c, req, s)
			require.Equal(t, []string{"app-0"}, evictions(k), "a returning consumer is not evicted again")
			require.Contains(t, strings.Join(s.Blockers, "\n"), "apps/app-0")
			require.Contains(t, strings.Join(s.Blockers, "\n"), "after its drain began")
			require.Equal(t, "draining", s.Nodes[0].Phase)
		})
	}
	// No consumer was left on the node when its drain began: the record is
	// empty, and an empty record, reloaded from its checkpoint, still makes a
	// later arrival a returning consumer.
	t.Run("no consumer when the drain began", func(t *testing.T) {
		c, k, req := fixture(t)
		s := advanceToNodePhase(t, c, req, start(t, c, req), "draining")
		require.NoError(t, k.Tracker().Delete(podsResource, "apps", "app-0"))
		s = advance(t, c, req, s)
		require.Equal(t, "verifying_unmount", s.Nodes[0].Phase)
		require.NoError(t, k.Tracker().Add(consumerPod("app-0", "returned", controllerRef("StatefulSet", "app", "owner"), false)))
		s = advance(t, c, req, s)
		require.Equal(t, "draining", s.Nodes[0].Phase)
		s = advance(t, c, req, s)
		require.Empty(t, evictions(k), "a consumer of an approved owner that arrived after the drain began is not evicted")
		require.Contains(t, strings.Join(s.Blockers, "\n"), "apps/app-0")
		require.Contains(t, strings.Join(s.Blockers, "\n"), "after its drain began")
		require.Equal(t, "draining", s.Nodes[0].Phase)
	})
}
