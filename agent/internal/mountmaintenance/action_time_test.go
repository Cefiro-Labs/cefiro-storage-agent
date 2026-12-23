package mountmaintenance

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/agentwire"
	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/cephx"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	kubefake "k8s.io/client-go/kubernetes/fake"
	corev1client "k8s.io/client-go/kubernetes/typed/core/v1"
	ktesting "k8s.io/client-go/testing"
)

// slowGets makes every get of the resource take *d, whatever its context says.
func slowGets(k *kubefake.Clientset, resource string) *time.Duration {
	d := new(time.Duration)
	k.PrependReactor("get", resource, func(ktesting.Action) (bool, runtime.Object, error) {
		time.Sleep(*d) // its callers are in a synctest bubble: no real time passes
		return false, nil, nil
	})
	return d
}

// Criterion 49: a step waits for its turn, and one whose turn does not come in
// time did nothing and says so, so the API's worker sends the next one.
func TestAStepBehindAnActionThatHangsAnswersThePersistedStatus(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, k, req := fixture(t)
		versionJournal(k)
		c.kube = expiringKube{k}
		s := start(t, c, req)
		s = advance(t, c, req, s)
		require.NoError(t, c.gate.Acquire(context.Background(), 1))
		mark := len(k.Actions())
		began := time.Now()
		got := advance(t, c, req, s)
		require.Equal(t, agentwire.AgentMaintenanceActionTimeout, time.Since(began))
		require.Equal(t, s.ResourceVersion, got.ResourceVersion)
		require.Equal(t, s.Phase, got.Phase)
		require.Empty(t, got.Blockers)
		require.Empty(t, mutations(k, mark))

		_, err := c.Execute(context.Background(), maintenanceRequest("step", nextOperation, s.ResourceVersion))
		require.ErrorIs(t, err, errOperationChanged)
		// Any other action was not applied, and says so.
		_, err = c.Execute(context.Background(), maintenanceRequest("cancel", s.OperationID, ""))
		require.ErrorIs(t, err, context.DeadlineExceeded)

		c.gate.Release(1)
		advance(t, c, req, got)
		require.NotEmpty(t, mutations(k, mark), "the next step goes on")
	})
}

// Evidence counts only against a live inventory, which a step that did not get
// its turn has not.
func TestACompletedOperationIsNotVerifiedWithoutItsInventory(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, _, req := fixture(t)
		s := start(t, c, req)
		completeJournal(t, c, req)
		require.NoError(t, c.gate.Acquire(context.Background(), 1))
		got := advance(t, c, req, s)
		require.Equal(t, "complete", got.Phase)
		require.False(t, got.Verified)
	})
}

// Criterion 49: monitors that do not answer keep a cancellation, which needs
// no Ceph, waiting for the running step alone, and for only part of its time;
// and what a cancel read before its write does not take the write's time.
func TestACancelIsAppliedWhileTheMonitorsDoNotAnswer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, k, req := fixture(t)
		c.kube = expiringKube{k}
		s := start(t, c, req)
		c.inspector = hangingInspector{}
		began := time.Now()
		for _, action := range []string{"status", "step", "status"} {
			go func() {
				_, _ = c.Execute(context.Background(), maintenanceRequest(action, s.OperationID, s.ResourceVersion))
			}()
		}
		synctest.Wait()
		got, err := c.Execute(context.Background(), maintenanceRequest("cancel", s.OperationID, ""))
		require.NoError(t, err)
		require.Equal(t, "cancelling", got.Phase)
		require.Equal(t, cephReadTimeout, time.Since(began), "no status takes a turn")

		synctest.Wait() // the statuses end: the fake sleeps with its lock taken
		*slowGets(k, "configmaps") = agentwire.AgentMaintenanceActionTimeout + time.Second
		_, err = c.Execute(context.Background(), maintenanceRequest("cancel", s.OperationID, ""))
		require.NoError(t, err)
	})
}

// Criterion 49: the panels' polls take no step's turn, so on a cluster whose
// inventory takes most of its time a step still makes its change.
func TestOpenPanelsLeaveAStepItsTime(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, k, req := fixture(t)
		versionJournal(k)
		s := advanceToNodePhase(t, c, req, start(t, c, req), "cordoning")
		c.inspector = slowInspector{c.inspector, 19 * time.Second}
		poll := maintenanceRequest("status", s.OperationID, "")
		for range 4 {
			go func() {
				_, _ = c.Execute(context.Background(), poll)
			}()
		}
		synctest.Wait()
		mark := len(k.Actions())
		began := time.Now()
		s = advance(t, c, req, s)
		require.Empty(t, s.Blockers)
		require.Contains(t, mutations(k, mark), "patch nodes/")
		require.Equal(t, 19*time.Second, time.Since(began))
	})
}

// slowPodsKube is a client whose lists of pods take d, or end with their
// context.
type slowPodsKube struct {
	kubernetes.Interface
	d time.Duration
}

func (k slowPodsKube) CoreV1() corev1client.CoreV1Interface {
	return slowPodsCore{k.Interface.CoreV1(), k.d}
}

type slowPodsCore struct {
	corev1client.CoreV1Interface
	d time.Duration
}

func (c slowPodsCore) Pods(namespace string) corev1client.PodInterface {
	return slowPods{c.CoreV1Interface.Pods(namespace), c.d}
}

type slowPods struct {
	corev1client.PodInterface
	d time.Duration
}

func (p slowPods) List(ctx context.Context, opts metav1.ListOptions) (*corev1.PodList, error) {
	select {
	case <-time.After(p.d):
		return p.PodInterface.List(ctx, opts)
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// Criterion 49: an inventory that always leaves less than effectRoom delays a
// change by one step, and never for good.
func TestASlowInventoryDelaysAChangeByOneStep(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, k, req := fixture(t)
		versionJournal(k)
		s := advanceToNodePhase(t, c, req, start(t, c, req), "cordoning")
		c.kube = slowPodsKube{k, 30 * time.Second}
		mark := len(k.Actions())
		s = advance(t, c, req, s)
		require.Empty(t, s.Blockers)
		require.NotContains(t, mutations(k, mark), "patch nodes/")
		require.Contains(t, s.Nodes[0].Message, "Reading again: the step ran out of time")
		s = advance(t, c, req, s)
		require.Empty(t, s.Blockers)
		require.Contains(t, mutations(k, mark), "patch nodes/")
		require.Equal(t, "draining", s.Nodes[0].Phase)
		require.NotContains(t, s.Nodes[0].Message, "Reading again")
	})
}

// Criterion 49: a start reads every consumer controller, far more than a step
// does, and has the longer time its request leaves it.
func TestAStartHasTheTimeItsPlanNeeds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, k, req := fixture(t)
		plan, err := c.Execute(context.Background(), req)
		require.NoError(t, err)
		require.True(t, plan.CanStart)
		c.kube = slowPodsKube{k, 45 * time.Second}
		begin := maintenanceRequest("start", nextOperation, "")
		begin.ReviewToken, begin.MaintenanceApproved = plan.ReviewToken, true
		s, err := c.Execute(context.Background(), begin)
		require.NoError(t, err)
		require.Equal(t, nextOperation, s.OperationID)
	})
}

// Criterion 49: a status whose reads a cancellation overtook answers the
// cancellation, so the panel does not go back to the run.
func TestAStatusOlderThanAnActionAnswersTheJournal(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, k, req := fixture(t)
		versionJournal(k)
		s := start(t, c, req)
		c.inspector = slowInspector{c.inspector, 15 * time.Second}
		answer := make(chan *cephx.MountMaintenance, 1)
		go func() {
			got, _ := c.Execute(context.Background(), maintenanceRequest("status", s.OperationID, ""))
			answer <- got
		}()
		synctest.Wait()
		began := time.Now()
		cancelled, err := c.Execute(context.Background(), maintenanceRequest("cancel", s.OperationID, ""))
		require.NoError(t, err)
		require.Zero(t, time.Since(began))
		got := <-answer
		require.NotNil(t, got)
		require.Equal(t, "cancelling", got.Phase)
		require.Equal(t, cancelled.ResourceVersion, got.ResourceVersion)
	})
}

// A status whose reads took all of its time is the likeliest to be older than an
// action, and still checks: it has time of its own for that.
func TestAStatusOutOfTimeStillAnswersTheJournal(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, k, req := fixture(t)
		versionJournal(k)
		c.kube = expiringKube{k}
		s := start(t, c, req)
		c.kube = slowPodsKube{c.kube, 2 * agentwire.AgentMaintenanceActionTimeout}
		answer := make(chan *cephx.MountMaintenance, 1)
		go func() {
			got, _ := c.Execute(context.Background(), maintenanceRequest("status", s.OperationID, ""))
			answer <- got
		}()
		synctest.Wait()
		cancelled, err := c.Execute(context.Background(), maintenanceRequest("cancel", s.OperationID, ""))
		require.NoError(t, err)
		got := <-answer
		require.NotNil(t, got)
		require.Equal(t, "cancelling", got.Phase)
		require.Equal(t, cancelled.ResourceVersion, got.ResourceVersion)
	})
}

// An answer that cannot be checked against the journal is none.
func TestAStatusThatCannotBeCheckedIsAnError(t *testing.T) {
	c, k, req := fixture(t)
	s := start(t, c, req)
	reads := 0
	k.PrependReactor("get", "configmaps", func(ktesting.Action) (bool, runtime.Object, error) {
		if reads++; reads == 1 {
			return false, nil, nil
		}
		return true, nil, apierrors.NewInternalError(errors.New("etcd"))
	})
	_, err := c.Execute(context.Background(), maintenanceRequest("status", s.OperationID, ""))
	require.Error(t, err)
	require.Equal(t, 2, reads)
}

// Criterion 49: only requests for the same target share an answer.
func TestTheStatusOfAnotherTargetIsItsOwn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, _, req := fixture(t)
		started := start(t, c, req)
		require.NoError(t, c.reads.Acquire(context.Background(), 1)) // both arrive before either is answered
		other := maintenanceRequest("status", "", "")
		other.ClusterUid = "another-cluster"
		var answers [2]*cephx.MountMaintenance
		for i, r := range []*v1.CephxMountMaintenanceRequest{maintenanceRequest("status", "", ""), other} {
			go func() { answers[i], _ = c.Execute(context.Background(), r) }()
			synctest.Wait()
		}
		c.reads.Release(1)
		synctest.Wait()
		require.Equal(t, started.OperationID, answers[0].OperationID)
		require.NotEqual(t, answers[0], answers[1])
	})
}

// slowInspector answers after d.
type slowInspector struct {
	CephxInspector
	d time.Duration
}

func (i slowInspector) InspectCephx(ctx context.Context, namespace string) (string, error) {
	time.Sleep(i.d) // its callers are in a synctest bubble: no real time passes
	return i.CephxInspector.InspectCephx(ctx, namespace)
}

// Criterion 49: a change is not started when its answer may not arrive in
// time; it is a read to repeat, and nothing was changed.
func TestNoChangeStartsWithoutTimeForItsAnswer(t *testing.T) {
	c, k, j, node := helperFixture(t)
	live, err := k.CoreV1().Nodes().Get(context.Background(), "node", metav1.GetOptions{})
	require.NoError(t, err)
	j.Owners = []ownerState{{UID: "owner"}}
	j.ProbeName = probeName(j, node)
	pod := &podRecord{namespace: "apps", name: "app-0", key: "apps/app-0", uid: "old-pod", controller: &metav1.OwnerReference{UID: "owner"}}
	changes := map[string]func(context.Context) error{
		"cordon":  func(ctx context.Context) error { return c.patchCordon(ctx, j, node, live.DeepCopy(), false) },
		"restore": func(ctx context.Context) error { return c.patchCordon(ctx, j, node, live.DeepCopy(), true) },
		"eviction": func(ctx context.Context) error {
			_, err := c.evictWorkload(ctx, j, &cephx.MountNode{Name: "node"}, &nodeState{}, pod)
			return err
		},
		"probe": func(ctx context.Context) error {
			_, err := c.createProbe(ctx, j, node)
			return err
		},
		"probe cleanup": func(ctx context.Context) error {
			_, err := c.deleteProbe(ctx, j)
			return err
		},
	}
	for _, name := range []string{"cordon", "restore", "eviction", "probe", "probe cleanup"} {
		t.Run(name, func(t *testing.T) {
			mark := len(k.Actions())
			ctx, cancel := context.WithTimeout(context.Background(), effectRoom-time.Second)
			defer cancel()
			err := changes[name](ctx)
			require.True(t, unanswered(err))
			require.ErrorContains(t, err, "ran out of time")
			require.Empty(t, mutations(k, mark))
			// With time it is made.
			ctx, cancel = context.WithTimeout(context.Background(), effectRoom+time.Minute)
			defer cancel()
			require.NoError(t, changes[name](ctx))
			require.NotEmpty(t, mutations(k, mark))
			if name == "probe" {
				created, err := k.CoreV1().Pods("agent").Get(ctx, j.ProbeName, metav1.GetOptions{})
				require.NoError(t, err)
				created.UID = types.UID("probe-uid")
				_, err = k.CoreV1().Pods("agent").Update(ctx, created, metav1.UpdateOptions{})
				require.NoError(t, err)
				j.ProbeUID = created.UID
			}
		})
	}
}
