package nodemaintenance

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/agentwire"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/nodemaint"

	"github.com/stretchr/testify/require"
	"golang.org/x/sync/semaphore"
	policyv1 "k8s.io/api/policy/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes"
	policyv1client "k8s.io/client-go/kubernetes/typed/policy/v1"
	ktesting "k8s.io/client-go/testing"
)

// slowGets makes every get of the resource take *d, whatever its context says.
func (h *harness) slowGets(resource string) *time.Duration {
	d := new(time.Duration)
	h.k.PrependReactor("get", resource, func(ktesting.Action) (bool, runtime.Object, error) {
		time.Sleep(*d) // its callers are in a synctest bubble: no real time passes
		return false, nil, nil
	})
	return d
}

// Criterion 46: a step waits for its turn, and one whose turn does not come in
// time did nothing and says so, so the API's worker sends the next one.
func TestAStepBehindAnActionThatHangsAnswersThePersistedStatus(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		h.c.kube = expiringKube{h.k}
		st := stepToDraining(h)
		require.NoError(t, h.c.gate.Acquire(context.Background(), 1))
		h.k.ClearActions()
		began := time.Now()
		got := h.step(st)
		require.Equal(t, agentwire.AgentMaintenanceActionTimeout, time.Since(began))
		require.Equal(t, st.ResourceVersion, got.ResourceVersion)
		require.Equal(t, nodemaint.PhaseDraining, got.Phase)
		require.Empty(t, got.Blockers)
		require.Empty(t, h.mutations())

		other := h.req(nodemaint.ActionStep)
		other.OperationId = "0b0e4e5a-3d9a-4c52-b6d1-0f6c5e0f3a11"
		_, err := h.exec(other)
		require.ErrorIs(t, err, errOperationChanged)
		// Any other action was not applied, and proves it: the API gives back
		// the reservation it took for a Finish.
		_, err = h.cancel("")
		require.True(t, nodemaint.NotStarted(err), "%v", err)

		h.c.gate.Release(1)
		h.step(got)
		require.NotEmpty(t, h.evictedNames(), "the next step goes on")
	})
}

// Criterion 46: no action holds the next step's turn for longer than a step.
func TestEveryActionEndsInTime(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		require.NoError(t, h.c.gate.Acquire(context.Background(), 1))
		require.NoError(t, h.c.reads.Acquire(context.Background(), 1))
		began := time.Now()
		_, err := h.exec(h.req(nodemaint.ActionStatus))
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.Equal(t, agentwire.AgentMaintenanceActionTimeout, time.Since(began))
		// A start, whose plan reads much more, has longer.
		began = time.Now()
		_, err = h.exec(h.req(nodemaint.ActionStart))
		require.True(t, nodemaint.NotStarted(err), "%v", err)
		require.Equal(t, agentwire.AgentMaintenanceStartTimeout, time.Since(began))

		// A cancel whose reads took all of its time is still written.
		h = newHarness(t)
		h.c.kube = expiringKube{h.k}
		stepToDraining(h)
		*h.slowGets("configmaps") = agentwire.AgentMaintenanceActionTimeout + time.Second
		st, err := h.cancel("")
		require.NoError(t, err)
		require.Equal(t, nodemaint.PhaseCancelling, st.Phase)
	})
}

// Criterion 46: the panels' polls share one read of the cluster and take no
// action's turn, so a Finish waits for none of them. Their answer is then the
// journal the Finish wrote, never the older one they began with.
func TestAFinishHasItsTurnWhileTheMonitorsDoNotAnswer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		st := h.toReady()
		h.c.inspector = hangingInspector{}
		began := time.Now()
		answers := make(chan *nodemaint.Status, 3)
		for range 3 {
			go func() {
				got, _ := h.exec(h.req(nodemaint.ActionStatus))
				answers <- got
			}()
		}
		synctest.Wait()
		fin, err := h.finish(st)
		require.NoError(t, err)
		require.Equal(t, nodemaint.PhaseRestoring, fin.Phase)
		require.Zero(t, time.Since(began))
		for range 3 {
			got := <-answers
			require.Equal(t, nodemaint.PhaseRestoring, got.Phase)
			require.Equal(t, fin.ResourceVersion, got.ResourceVersion)
		}
		require.Equal(t, cephReadTimeout, time.Since(began))
	})
}

// Monitors that do not answer leave the open window's status without its hold,
// and say so.
func TestTheWindowIsReportedWhileTheMonitorsDoNotAnswer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		h.toReady()
		h.c.inspector = hangingInspector{}
		got, err := h.exec(h.req(nodemaint.ActionStatus))
		require.NoError(t, err)
		require.Equal(t, nodemaint.PhaseReady, got.Phase)
		require.Contains(t, got.Notes[len(got.Notes)-1], "cannot be read")
	})
}

// slowInspector answers after d, or not at all once its caller gave up.
type slowInspector struct {
	Inspector
	d time.Duration
}

func (i slowInspector) InspectNodeMaintenance(ctx context.Context, namespace string, req nodemaint.InspectRequest) (string, error) {
	select {
	case <-time.After(i.d):
		return i.Inspector.InspectNodeMaintenance(ctx, namespace, req)
	case <-ctx.Done():
		return "", ctx.Err()
	}
}

// Criterion 46: an inspection that takes 20 s, which a busy cluster needs for
// its many queries, plans, settles and completes a maintenance.
func TestASlowCephIsMaintained(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		h.c.inspector = slowInspector{h.c.inspector, 20 * time.Second}
		st := h.toReady()
		require.Equal(t, nodemaint.PhaseReady, st.Phase, "%v", st.Blockers)
		st, err := h.finish(st)
		require.NoError(t, err)
		h.insp.setOSD(0, true, true)
		h.insp.facts.HoldBuckets = nil
		st = h.until(st, nodemaint.PhaseComplete, 5)
		require.Equal(t, nodemaint.PhaseComplete, st.Phase, "%v", st.Missing)
	})
}

// A plan read while a start wrote the journal answers the operation, which
// blocks the plan of another node.
func TestAPlanOlderThanAStartAnswersTheOperation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		h.addNode("node-b", "node-b-uid", "boot-b")
		healthy := h.c.inspector
		h.c.inspector = hangingInspector{}
		answer := make(chan *nodemaint.Status, 1)
		go func() {
			r := h.req(nodemaint.ActionStatus)
			r.Node = "node-b"
			got, _ := h.exec(r)
			answer <- got
		}()
		synctest.Wait() // the poll is reading; its inspector is taken
		h.c.reads = semaphore.NewWeighted(1)
		h.c.inspector = healthy
		h.startOp()
		got := <-answer
		require.Equal(t, opID, got.OperationID)
		require.Contains(t, strings.Join(got.Blockers, "\n"), "only one node is maintained at a time")
	})
}

// A status whose reads took all of its time is the likeliest to be older than an
// action, and still checks: it has time of its own for that. One that cannot be
// checked is no answer.
func TestAStatusOutOfTimeStillAnswersTheJournal(t *testing.T) {
	for _, readable := range []bool{true, false} {
		synctest.Test(t, func(t *testing.T) {
			h := newHarness(t)
			h.c.kube = expiringKube{h.k}
			ready := h.toReady()
			h.c.inspector = overrunningInspector{}
			// In place before the poll starts, which reads the chain of reactors.
			var lost atomic.Bool
			h.k.PrependReactor("get", "configmaps", func(ktesting.Action) (bool, runtime.Object, error) {
				return lost.Load(), nil, apierrors.NewInternalError(errLost)
			})
			type outcome struct {
				st  *nodemaint.Status
				err error
			}
			answer := make(chan outcome, 1)
			go func() {
				st, err := h.exec(h.req(nodemaint.ActionStatus))
				answer <- outcome{st, err}
			}()
			synctest.Wait()
			finished, err := h.finish(ready)
			require.NoError(t, err)
			lost.Store(!readable)
			got := <-answer
			if !readable {
				require.Error(t, got.err)
				return
			}
			require.NoError(t, got.err)
			require.Equal(t, nodemaint.PhaseRestoring, got.st.Phase)
			require.Equal(t, finished.ResourceVersion, got.st.ResourceVersion)
		})
	}
}

// overrunningInspector answers after its caller's whole time.
type overrunningInspector struct{}

func (overrunningInspector) InspectNodeMaintenance(context.Context, string, nodemaint.InspectRequest) (string, error) {
	time.Sleep(2 * agentwire.AgentMaintenanceActionTimeout) // in a synctest bubble: no real time passes
	return "", errLost
}

// Criterion 46: only requests for the same node share an answer.
func TestTheStatusOfAnotherNodeIsItsOwn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		h.toReady()
		require.NoError(t, h.c.reads.Acquire(context.Background(), 1)) // both arrive before either is answered
		var answers [2]*nodemaint.Status
		for i, node := range []string{nodeName, "node-b"} {
			go func() {
				r := h.req(nodemaint.ActionStatus)
				r.Node = node
				answers[i], _ = h.exec(r)
			}()
			synctest.Wait()
		}
		h.c.reads.Release(1)
		synctest.Wait()
		require.Empty(t, answers[0].Blockers)
		require.Contains(t, strings.Join(answers[1].Blockers, "\n"), "only one node is maintained at a time")
	})
}

// Criterion 46: a change is not started when its answer may not arrive in
// time; the next step, with all of its time, makes it.
func TestNoChangeStartsWithoutTimeForItsAnswer(t *testing.T) {
	tooSlow := agentwire.AgentMaintenanceActionTimeout - effectRoom + time.Second
	for phase, begin := range map[string]func(*harness) *nodemaint.Status{
		nodemaint.PhaseCordoning: (*harness).startOp,
		nodemaint.PhaseDraining:  stepToDraining,
		nodemaint.PhaseRestoring: func(h *harness) *nodemaint.Status {
			st, err := h.finish(h.toReady())
			require.NoError(h.t, err)
			return st
		},
		nodemaint.PhaseCancelling: func(h *harness) *nodemaint.Status {
			stepToDraining(h)
			st, err := h.cancel("")
			require.NoError(h.t, err)
			return st
		},
	} {
		t.Run(phase, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h := newHarness(t)
				st := begin(h)
				slow := h.slowGets("nodes")
				*slow = tooSlow
				h.k.ClearActions()
				evicted := len(h.evict)
				for i := 1; i <= 2; i++ {
					st = h.step(st)
					require.Empty(t, st.Blockers)
					require.Equal(t, phase, st.Phase)
					require.Contains(t, st.Message, "ran out of time")
					require.Empty(t, h.nodePatches())
					require.Len(t, h.evict, evicted)
					if phase == nodemaint.PhaseRestoring || phase == nodemaint.PhaseCancelling {
						require.Equal(t, i, h.journalOf().Waits, "bounded like a read")
					}
				}
				*slow = 0
				st = h.step(st)
				require.Empty(t, st.Blockers)
				require.True(t, len(h.nodePatches()) == 1 || len(h.evict) > evicted)
			})
		})
	}
}

// Criterion 46: a batch ends when no time is left for another eviction, and
// the pods it did not reach keep their turn and their deferral.
func TestABatchEndsBeforeItsTimeDoes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newBareHarness(t)
		h.addNode(nodeName, "node-uid", "boot-1")
		for _, name := range []string{"web-0", "web-1", "web-2", "web-3"} {
			h.workload("apps", name)
		}
		h.evictHook = func(evictionRecord) error {
			time.Sleep(13 * time.Second)
			return apierrors.NewTooManyRequests("budget", 0)
		}
		st := h.until(h.startOp(), nodemaint.PhaseDraining, 3)
		st = h.step(st)
		require.Empty(t, st.Blockers)
		require.Len(t, h.evict, 2, "a third would have started with 9 s left")
		require.Len(t, st.Drain.Deferred, 2)
		st = h.step(st)
		require.ElementsMatch(t, []string{"apps/web-0", "apps/web-1", "apps/web-2", "apps/web-3"}, h.evictedNames())
		require.Len(t, st.Drain.Deferred, 4)
		st = h.step(st)
		require.Equal(t, h.evictedNames()[:2], h.evictedNames()[4:], "the oldest deferral goes first")
		require.Len(t, st.Drain.Deferred, 4)
	})
}

// The budget of a deferred pod is only its name for the status: reading it
// never uses up the step's time.
func TestABudgetThatDoesNotAnswerKeepsTheDeferral(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		h.evictHook = func(evictionRecord) error { return apierrors.NewTooManyRequests("budget", 0) }
		st := stepToDraining(h)
		h.c.kube = hangingBudgets{h.k}
		began := time.Now()
		st = h.step(st)
		require.Equal(t, budgetReadTimeout, time.Since(began))
		require.Empty(t, st.Blockers)
		require.Equal(t, []nodemaint.Deferral{{Pod: "apps/web-0"}}, st.Drain.Deferred)
	})
}

// hangingBudgets is a client whose list of disruption budgets answers only
// when its caller gives up.
type hangingBudgets struct{ kubernetes.Interface }

func (k hangingBudgets) PolicyV1() policyv1client.PolicyV1Interface {
	return hangingPolicy{k.Interface.PolicyV1()}
}

type hangingPolicy struct {
	policyv1client.PolicyV1Interface
}

func (p hangingPolicy) PodDisruptionBudgets(namespace string) policyv1client.PodDisruptionBudgetInterface {
	return hangingBudgetList{p.PolicyV1Interface.PodDisruptionBudgets(namespace)}
}

type hangingBudgetList struct {
	policyv1client.PodDisruptionBudgetInterface
}

func (hangingBudgetList) List(ctx context.Context, _ metav1.ListOptions) (*policyv1.PodDisruptionBudgetList, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

// A list the step has no time left for did not answer.
func TestAListWithoutTimeLeftIsReadAgain(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 0)
	defer cancel()
	_, err := listPaged(ctx, "the nodes", 1, func(metav1.ListOptions) ([]int, string, error) {
		t.Fatal("no page is asked for")
		return nil, "", nil
	})
	require.True(t, unanswered(err))
	require.ErrorContains(t, err, "the nodes cannot be listed")
}
