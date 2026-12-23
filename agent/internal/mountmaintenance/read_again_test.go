package mountmaintenance

import (
	"context"
	"errors"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/agentwire"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/cephx"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/kubernetes"
	kubefake "k8s.io/client-go/kubernetes/fake"
	corev1client "k8s.io/client-go/kubernetes/typed/core/v1"
	ktesting "k8s.io/client-go/testing"
)

// failing makes the verb on the resource answer *err while it is not nil.
func failing(c interface {
	PrependReactor(verb, resource string, reaction ktesting.ReactionFunc)
}, verb, resource string) *error {
	var answer error
	c.PrependReactor(verb, resource, func(ktesting.Action) (bool, runtime.Object, error) {
		return answer != nil, nil, answer
	})
	return &answer
}

// Criterion 47: a read that does not answer repeats the step, with no effect
// and no blocker; the operation then ends where it would have.
func TestAReadThatDoesNotAnswerIsReadAgain(t *testing.T) {
	for _, phase := range []string{"cordoning", "draining", "verifying_unmount"} {
		t.Run(phase, func(t *testing.T) {
			c, k, req := fixture(t)
			k.PrependReactor("create", "pods", func(a ktesting.Action) (bool, runtime.Object, error) {
				if a.GetSubresource() == "eviction" {
					e := a.(ktesting.CreateAction).GetObject().(*policyv1.Eviction)
					return true, nil, k.Tracker().Delete(podsResource, e.Namespace, e.Name)
				}
				return false, nil, nil
			})
			s := advanceToNodePhase(t, c, req, start(t, c, req), phase)
			nodeRead := failing(k, "get", "nodes")
			*nodeRead = apierrors.NewServiceUnavailable("unavailable")
			k.ClearActions()
			for range 3 {
				s = advance(t, c, req, s)
				require.Empty(t, s.Blockers)
				require.Equal(t, phase, s.Nodes[0].Phase, "the step does not advance on a read that did not answer")
			}
			for _, a := range k.Actions() {
				require.NotEqual(t, "patch", a.GetVerb())
				require.NotEqual(t, "eviction", a.GetSubresource())
			}
			require.Equal(t, 3, storedJournal(t, k).ReadFailures)
			require.Empty(t, storedJournal(t, k).Failure)

			*nodeRead = nil
			s = advance(t, c, req, s)
			require.Zero(t, storedJournal(t, k).ReadFailures, "an answer ends the row")
			if s.Nodes[0].Phase == "draining" {
				s = advance(t, c, req, s) // the first one evicted the consumer
			}
			require.Empty(t, s.Blockers)
			require.NotEqual(t, phase, s.Nodes[0].Phase)
		})
	}
}

// Criterion 47 for the inventory every step starts with: a read of it that does
// not answer has no effect, is counted and read again, and forty in a row
// pause the operation. One the API server refuses stops the step.
func TestAnInventoryThatDoesNotAnswerIsReadAgain(t *testing.T) {
	ceph := func(c *Controller, _ *kubefake.Clientset) *error {
		inspector := &recordingInspector{}
		healthy := c.inspector
		inspector.reply, _ = healthy.InspectCephx(context.Background(), "rook")
		c.inspector = inspector
		return &inspector.err
	}
	list := func(verb, resource string) func(*Controller, *kubefake.Clientset) *error {
		return func(_ *Controller, k *kubefake.Clientset) *error { return failing(k, verb, resource) }
	}
	cluster := func(c *Controller, _ *kubefake.Clientset) *error {
		return failing(c.dynamic.(*fake.FakeDynamicClient), "get", "cephclusters")
	}
	for name, read := range map[string]struct {
		fail    func(*Controller, *kubefake.Clientset) *error
		message string
	}{
		"CephCluster": {cluster, "live CephCluster unavailable"},
		"Ceph":        {ceph, "ceph health and key verification unavailable"},
		"nodes":       {list("list", "nodes"), "complete node inventory unavailable"},
		"volumes":     {list("list", "persistentvolumes"), "complete volume inventory unavailable"},
		"claims":      {list("list", "persistentvolumeclaims"), "complete claim inventory unavailable"},
		"pods":        {list("list", "pods"), "complete workload inventory unavailable"},
		"Secret":      {list("get", "secrets"), "CSI Secret rook/node-key that could not be read"},
	} {
		t.Run(name, func(t *testing.T) {
			c, k, _ := fixture(t)
			versionJournal(k)
			answer := read.fail(c, k)
			req := maintenanceRequest("status", "", "")
			s := advanceToNodePhase(t, c, req, start(t, c, req), "draining")
			*answer = apierrors.NewServiceUnavailable("unavailable")
			mark := len(k.Actions())
			for i := 1; i < readFailureLimit; i++ {
				s = advance(t, c, req, s)
				require.Empty(t, s.Blockers, "read %d", i)
				require.Equal(t, i, storedJournal(t, k).ReadFailures)
			}
			// A status meanwhile says what it cannot read and writes nothing.
			live, err := c.Execute(context.Background(), maintenanceRequest("status", s.OperationID, ""))
			require.NoError(t, err)
			require.Len(t, live.Blockers, 1)
			require.Contains(t, live.Blockers[0], read.message)
			require.Equal(t, readFailureLimit-1, storedJournal(t, k).ReadFailures)

			stale := maintenanceRequest("step", s.OperationID, "stale")
			_, err = c.Execute(context.Background(), stale)
			require.NoError(t, err)
			other := maintenanceRequest("step", nextOperation, s.ResourceVersion)
			_, err = c.Execute(context.Background(), other)
			require.ErrorIs(t, err, errOperationChanged)
			require.Equal(t, readFailureLimit-1, storedJournal(t, k).ReadFailures, "neither step belongs to this version of the operation")

			s = advance(t, c, req, s)
			require.Len(t, s.Blockers, 1)
			require.Contains(t, s.Blockers[0], read.message)
			require.Contains(t, storedJournal(t, k).Failure, read.message)
			for _, a := range mutations(k, mark) {
				require.Contains(t, a, "configmaps", "a step without its inventory changes nothing")
			}
			_, err = c.Execute(context.Background(), maintenanceRequest("step", s.OperationID, s.ResourceVersion))
			if name != "Secret" {
				require.Error(t, err, "a paused operation is not read again")
			}
			require.Contains(t, storedJournal(t, k).Failure, read.message)
			resume := maintenanceRequest("resume", s.OperationID, s.ResourceVersion)
			resume.MaintenanceApproved = true
			_, err = c.Execute(context.Background(), resume)
			require.ErrorContains(t, err, read.message, "a resume that cannot be applied is refused")
			require.Contains(t, storedJournal(t, k).Failure, read.message)
			*answer = nil
			s, err = c.Execute(context.Background(), resume)
			require.NoError(t, err)
			s = advance(t, c, req, s)
			require.Empty(t, s.Blockers)
		})
		t.Run(name+" refused", func(t *testing.T) {
			c, k, req := fixture(t)
			answer := read.fail(c, k)
			s := advanceToNodePhase(t, c, req, start(t, c, req), "draining")
			*answer = apierrors.NewForbidden(schema.GroupResource{Resource: name}, "", nil)
			if name == "Ceph" {
				*answer = cephAnswer{errors.New("the agent's cephx user lacks the capability")}
			}
			next, err := c.Execute(context.Background(), maintenanceRequest("step", s.OperationID, s.ResourceVersion))
			if name == "Secret" {
				require.NoError(t, err)
				require.Contains(t, next.Blockers[0], "that the agent may not read")
			} else {
				require.ErrorContains(t, err, read.message)
			}
			require.Zero(t, storedJournal(t, k).ReadFailures)
		})
	}
}

// A completed operation whose Secret does not answer keeps its evidence, which
// does not count meanwhile: nothing says its credentials changed.
func TestACompletedOperationIsKeptWhileItsSecretDoesNotAnswer(t *testing.T) {
	c, k, req := fixture(t)
	s := start(t, c, req)
	completeJournal(t, c, req)
	answer := failing(k, "get", "secrets")
	*answer = errors.New("timeout")
	status := func() *cephx.MountMaintenance {
		t.Helper()
		got, err := c.Execute(context.Background(), maintenanceRequest("status", s.OperationID, ""))
		require.NoError(t, err)
		require.Equal(t, s.OperationID, got.OperationID)
		require.Equal(t, "complete", got.Phase)
		return got
	}
	got := status()
	require.False(t, got.Verified)
	require.Len(t, got.Blockers, 1)
	require.Contains(t, got.Blockers[0], "could not be read")
	mark := len(k.Actions())
	_, err := c.Execute(context.Background(), maintenanceRequest("step", s.OperationID, got.ResourceVersion))
	require.NoError(t, err)
	require.Empty(t, mutations(k, mark), "a complete operation has no step to repeat")
	*answer = nil
	require.True(t, status().Verified)
}

// A list over its bound was read: reading it again changes nothing. A list
// whose continue token expired was not.
func TestAListOverItsBoundIsNotReadAgain(t *testing.T) {
	require.False(t, unanswered(unread(errInventoryLimit, "too many")))
	require.True(t, unanswered(unread(apierrors.NewResourceExpired("the continue token is too old"), "list")))
}

// A step answers before the API stops waiting for it, whatever read hangs, and
// its journal is written with time of its own.
func TestAReadThatHangsEndsTheStepInTime(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, k, req := fixture(t)
		c.kube = expiringKube{k}
		s := start(t, c, req)
		c.inspector = hangingInspector{}
		began := time.Now()
		s = advance(t, c, req, s)
		require.Equal(t, cephReadTimeout, time.Since(began), "Ceph has only part of the time")
		require.Empty(t, s.Blockers)
		require.Equal(t, 1, storedJournal(t, k).ReadFailures)

		// So is a cancellation's.
		s, err := c.Execute(context.Background(), maintenanceRequest("cancel", s.OperationID, ""))
		require.NoError(t, err)
		k.PrependReactor("get", "nodes", func(ktesting.Action) (bool, runtime.Object, error) {
			time.Sleep(agentwire.AgentMaintenanceActionTimeout + time.Second)
			return true, nil, context.DeadlineExceeded
		})
		s = advance(t, c, req, s)
		require.Empty(t, s.Blockers)
		require.Equal(t, 1, storedJournal(t, k).ReadFailures)

		// A caller that is gone gets no write in its name.
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		gone, release := checkpoint(ctx)
		defer release()
		require.ErrorIs(t, gone.Err(), context.Canceled)
		expired, release := context.WithTimeout(context.Background(), 0)
		defer release()
		left, release := checkpoint(expired)
		defer release()
		deadline, ok := left.Deadline()
		require.True(t, ok)
		require.NoError(t, left.Err())
		require.Equal(t, agentwire.AgentMaintenanceCheckpointTimeout, time.Until(deadline))
		// The time an action has left is the write's too.
		early, release := context.WithTimeout(context.Background(), 20*time.Second)
		defer release()
		all, release := checkpoint(early)
		defer release()
		deadline, _ = all.Deadline()
		require.Equal(t, 20*time.Second, time.Until(deadline))
	})
}

// expiringKube is a client whose ConfigMap reads and updates end with their context, as
// a real one's do: the fake ignores it.
type expiringKube struct{ kubernetes.Interface }

func (k expiringKube) CoreV1() corev1client.CoreV1Interface {
	return expiringCore{k.Interface.CoreV1()}
}

type expiringCore struct{ corev1client.CoreV1Interface }

func (c expiringCore) ConfigMaps(namespace string) corev1client.ConfigMapInterface {
	return expiringConfigMaps{c.CoreV1Interface.ConfigMaps(namespace)}
}

type expiringConfigMaps struct {
	corev1client.ConfigMapInterface
}

func (m expiringConfigMaps) Get(ctx context.Context, name string, opts metav1.GetOptions) (*corev1.ConfigMap, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return m.ConfigMapInterface.Get(ctx, name, opts)
}

func (m expiringConfigMaps) Update(ctx context.Context, cm *corev1.ConfigMap, opts metav1.UpdateOptions) (*corev1.ConfigMap, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return m.ConfigMapInterface.Update(ctx, cm, opts)
}

// hangingInspector answers only when its caller gives up.
type hangingInspector struct{}

func (hangingInspector) InspectCephx(ctx context.Context, _ string) (string, error) {
	<-ctx.Done()
	return "", ctx.Err()
}

func TestReadsThatNeverAnswerPauseTheOperationAndResumeGrantsNewOnes(t *testing.T) {
	c, k, _ := fixture(t)
	versionJournal(k)
	req := maintenanceRequest("status", "", "")
	s := advanceToNodePhase(t, c, req, start(t, c, req), "cordoning")
	nodeRead := failing(k, "get", "nodes")
	*nodeRead = errors.New("connection reset by peer")
	for i := 1; i < readFailureLimit; i++ {
		s = advance(t, c, req, s)
		require.Empty(t, s.Blockers, "read %d", i)
	}
	s = advance(t, c, req, s)
	require.Len(t, s.Blockers, 1)
	require.Contains(t, s.Blockers[0], "identity cannot be verified")
	require.NotEmpty(t, storedJournal(t, k).Failure)

	resume := maintenanceRequest("resume", s.OperationID, s.ResourceVersion)
	resume.MaintenanceApproved = true
	s, err := c.Execute(context.Background(), resume)
	require.NoError(t, err)
	s = advance(t, c, req, s)
	require.Empty(t, s.Blockers, "resume grants a new row")

	// Also when something else paused the operation in the middle of one.
	resume.ExpectedResourceVersion = s.ResourceVersion
	_, err = c.Execute(context.Background(), resume)
	require.NoError(t, err)
	require.Zero(t, storedJournal(t, k).ReadFailures)
}

// cephAnswer is a failure Ceph answered (cephcontract.Answered).
type cephAnswer struct{ error }

func (cephAnswer) CephAnswered() bool { return true }

// Reads that hang take most of a step each: the row ends by its time, with the
// node still cordoned, and not by its forty steps. An API that was away between
// two steps is no long row.
func TestReadsThatHangPauseTheOperationAfterThreeMinutes(t *testing.T) {
	c, k, req := fixture(t)
	versionJournal(k)
	s := advanceToNodePhase(t, c, req, start(t, c, req), "cordoning")
	clock := time.Now()
	c.now = func() time.Time { return clock }
	nodeRead := failing(k, "get", "nodes")
	*nodeRead = context.DeadlineExceeded
	steps := 0
	for ; len(s.Blockers) == 0; steps++ {
		require.Less(t, steps, 10)
		s = advance(t, c, req, s)
		clock = clock.Add(38 * time.Second)
	}
	require.Equal(t, 6, steps, "the first one after 3 minutes")
	require.NotContains(t, s.Nodes[0].Message, "Reading again")

	resume := maintenanceRequest("resume", s.OperationID, s.ResourceVersion)
	resume.MaintenanceApproved = true
	s, err := c.Execute(context.Background(), resume)
	require.NoError(t, err)
	s = advance(t, c, req, s)
	clock = clock.Add(unreadLimit)
	s = advance(t, c, req, s)
	require.Empty(t, s.Blockers)
	s = advance(t, c, req, s)
	require.Len(t, s.Blockers, 1)
}

// A run that reads again says so on the node it is working on, and the node has
// its own message back as soon as a read answers, or something else ends the row.
func TestARunThatReadsAgainSaysSo(t *testing.T) {
	c, k, req := fixture(t)
	versionJournal(k)
	s := advanceToNodePhase(t, c, req, start(t, c, req), "draining")
	own := storedJournal(t, k).Status.Nodes[0].Message
	nodeRead := failing(k, "get", "nodes")
	readsAgain := func() {
		*nodeRead = apierrors.NewServiceUnavailable("unavailable")
		for range 2 {
			s = advance(t, c, req, s)
			require.Contains(t, s.Nodes[0].Message, "Reading again: ")
			require.Equal(t, own, storedJournal(t, k).Unread.Message)
		}
	}
	readsAgain()
	*nodeRead = nil
	s = advance(t, c, req, s)
	require.NotContains(t, s.Nodes[0].Message, "Reading again")
	require.Nil(t, storedJournal(t, k).Unread)

	own = storedJournal(t, k).Status.Nodes[0].Message
	readsAgain()
	s, err := c.Execute(context.Background(), maintenanceRequest("cancel", s.OperationID, ""))
	require.NoError(t, err)
	require.NotContains(t, s.Nodes[0].Message, "Reading again")
	require.Nil(t, storedJournal(t, k).Unread)
}

func TestARefusedReadPausesTheOperationAtOnce(t *testing.T) {
	c, k, req := fixture(t)
	s := advanceToNodePhase(t, c, req, start(t, c, req), "cordoning")
	*failing(k, "get", "nodes") = apierrors.NewForbidden(schema.GroupResource{Resource: "nodes"}, "node", nil)
	s = advance(t, c, req, s)
	require.Len(t, s.Blockers, 1)
	require.Contains(t, s.Blockers[0], "restore the agent's mount maintenance RBAC")
}

// Every read of a step after its inventory tells a missing answer from a bad
// one: the inspection pod's, the agent's own pod's, and a workload owner's.
func TestEveryReadOfAStepTellsAMissingAnswer(t *testing.T) {
	unanswered := func(t *testing.T, err error) {
		t.Helper()
		var read *readError
		require.ErrorAs(t, err, &read)
	}
	t.Run("inspection pod", func(t *testing.T) {
		c, k, j, node := helperFixture(t)
		_, err := c.probe(context.Background(), j, node) // names the probe
		require.NoError(t, err)
		podRead := failing(k, "get", "pods")
		*podRead = errors.New("timeout")
		_, err = c.probe(context.Background(), j, node)
		unanswered(t, err)
		_, err = c.deleteProbe(context.Background(), j)
		unanswered(t, err)
		_, err = c.expectedProbe(context.Background(), j, node, "running agent image identity is unavailable")
		unanswered(t, err)
		require.ErrorContains(t, err, "running agent image identity is unavailable")
	})
	t.Run("workload owner", func(t *testing.T) {
		c, k, _ := fixture(t)
		*failing(k, "get", "statefulsets") = apierrors.NewTimeoutError("timeout", 1)
		_, err := c.desiredReplicas(context.Background(), ownerState{Kind: "StatefulSet", Namespace: "apps", Name: "app", UID: "owner"})
		unanswered(t, err)
	})
	t.Run("cordon effect", func(t *testing.T) {
		c, k, _ := fixture(t)
		j := &journal{Status: cephx.MountMaintenance{OperationID: "operation"}}
		node := cephx.MountNode{Name: "node", UID: "node-uid", BootID: "boot"}
		nodeRead := failing(k, "get", "nodes")
		k.PrependReactor("patch", "nodes", func(ktesting.Action) (bool, runtime.Object, error) {
			*nodeRead = errors.New("timeout") // the patch lands and its check does not answer
			return false, nil, nil
		})
		unanswered(t, c.cordon(context.Background(), j, node, false))
		*nodeRead = nil
		k.ClearActions()
		require.NoError(t, c.cordon(context.Background(), j, node, false), "the next step recognises the cordon it made")
		for _, a := range k.Actions() {
			require.NotEqual(t, "patch", a.GetVerb())
		}
	})
}

// Criterion 48: the kernel shows a mount made with an empty source as an empty
// field, which is a complete line.
func TestAMountWithAnEmptySourceIsACompleteLine(t *testing.T) {
	probe := &MountProbe{}
	n, err := countCephMounts(strings.NewReader("41 1 0:79 / /scratch rw - tmpfs  rw,size=1k\n42 1 0:80 / /mnt rw - ceph mon:/ rw,name=csi-cephfs-node.2\n"), probe)
	require.NoError(t, err)
	require.Equal(t, 1, n)
	require.Equal(t, []string{"csi-cephfs-node.2"}, probe.CredentialUsers)
	for _, line := range []string{"41 1 0:79 / /scratch rw - tmpfs  ", "41 1 0:79 / /scratch rw -  none rw", "41 1 0:79 / /scratch rw - tmpfs none"} {
		_, err := countCephMounts(strings.NewReader(line+"\n"), &MountProbe{})
		require.Error(t, err, "%q", line)
	}
}
