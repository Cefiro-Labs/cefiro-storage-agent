package nodemaintenance

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/agentwire"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/nodemaint"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/kubernetes"
	corev1client "k8s.io/client-go/kubernetes/typed/core/v1"
	ktesting "k8s.io/client-go/testing"
)

// failGets makes every get of the resource answer err while on; the last call
// for a resource decides.
func (h *harness) failGets(resource string, on bool, err error) {
	h.k.PrependReactor("get", resource, func(a ktesting.Action) (bool, runtime.Object, error) {
		if !on {
			obj, getErr := h.k.Tracker().Get(a.GetResource(), a.GetNamespace(), a.(ktesting.GetAction).GetName())
			return true, obj, getErr
		}
		return true, nil, err
	})
}

func stepToSettling(h *harness) *nodemaint.Status {
	st := h.startOp()
	st = h.until(st, nodemaint.PhaseSettling, 40)
	require.Equal(h.t, nodemaint.PhaseSettling, st.Phase, "%v", st.Blockers)
	return st
}

// Criterion 18.
func TestSettlingStopsAtThe40thObservationAndNeverReportsReadyWithAnInactivePG(t *testing.T) {
	t.Run("an OSD still up", func(t *testing.T) {
		h := newHarness(t)
		h.onEvicted = func(p *corev1.Pod) {
			if p.Labels["ceph-osd-id"] != "" {
				h.insp.setOSD(0, true, true) // it keeps running
			}
		}
		st := stepToSettling(h)
		for i := 1; i < nodemaint.SettleObservations; i++ {
			st = h.step(st)
			require.Empty(t, st.Blockers, "observation %d", i)
			require.Equal(t, nodemaint.PhaseSettling, st.Phase)
		}
		st = h.step(st)
		require.Len(t, st.Blockers, 1)
		require.Contains(t, st.Blockers[0], "osd.0")
		require.Equal(t, nodemaint.PhaseSettling, st.Phase)
		// Finish is only for a node that is ready.
		_, err := h.finish(st)
		require.Error(t, err)
		// Cancel brings the node back.
		st, err = h.cancel("")
		require.NoError(t, err)
		require.Equal(t, nodemaint.PhaseCancelling, st.Phase)
	})
	t.Run("a placement group inactive", func(t *testing.T) {
		h := newHarness(t)
		h.insp.facts.Inactive, h.insp.facts.InactivePGs = 0, nil
		st := stepToSettling(h)
		h.insp.facts.Inactive, h.insp.facts.InactivePGs = 2, []string{"1.a", "1.b"}
		for i := 0; i < nodemaint.SettleObservations; i++ {
			require.NotEqual(t, nodemaint.PhaseReady, st.Phase, "never ready while a PG is inactive")
			st = h.step(st)
		}
		require.Len(t, st.Blockers, 1)
		require.Contains(t, st.Blockers[0], "1.a, 1.b")
		require.NotEqual(t, nodemaint.PhaseReady, st.Phase)
	})
	t.Run("settles when the OSDs are down and the PGs active", func(t *testing.T) {
		h := newHarness(t)
		st := stepToSettling(h)
		h.insp.facts.Inactive, h.insp.facts.InactivePGs = 1, []string{"1.a"}
		st = h.step(st)
		require.Equal(t, nodemaint.PhaseSettling, st.Phase)
		h.insp.facts.Inactive, h.insp.facts.InactivePGs = 0, nil
		st = h.step(st)
		require.Equal(t, nodemaint.PhaseReady, st.Phase)
	})
	t.Run("an unreadable Ceph is an observation, never ready and never a panic", func(t *testing.T) {
		for name, fail := range map[string]func(*fakeInspector){
			"an answer that cannot be decoded": func(f *fakeInspector) { f.raw = `{not json` },
			"no answer":                        func(f *fakeInspector) { f.err = errLost },
		} {
			t.Run(name, func(t *testing.T) {
				h := newHarness(t)
				st := stepToSettling(h)
				fail(h.insp)
				for i := 1; i < nodemaint.SettleObservations; i++ {
					st = h.step(st)
					require.Empty(t, st.Blockers, "observation %d", i)
					require.Equal(t, nodemaint.PhaseSettling, st.Phase)
					require.Contains(t, st.Message, "cannot be read")
				}
				st = h.step(st)
				require.Len(t, st.Blockers, 1)
				require.Contains(t, st.Blockers[0], "after 40 observations")
				require.Contains(t, st.Blockers[0], "cannot be read")
				st, err := h.resume(st)
				require.NoError(t, err)
				st = h.step(st)
				require.Empty(t, st.Blockers, "resume waits again")
			})
		}
	})
}

// Criterion 45: one read that does not answer, as when a monitor has just been
// evicted, neither stops the operation nor changes where it ends.
func TestAReadThatDoesNotAnswerIsReadAgain(t *testing.T) {
	t.Run("settling", func(t *testing.T) {
		h := newHarness(t)
		st := stepToSettling(h)
		h.insp.err = errLost
		st = h.step(st)
		require.Empty(t, st.Blockers)
		require.Equal(t, nodemaint.PhaseSettling, st.Phase)
		h.insp.err = nil
		st = h.until(st, nodemaint.PhaseReady, 3)
		require.Equal(t, nodemaint.PhaseReady, st.Phase, "%v", st.Blockers)
	})
	t.Run("recovering", func(t *testing.T) {
		for name, fail := range map[string]func(*harness, bool){
			"Ceph": func(h *harness, on bool) {
				h.insp.err = nil
				if on {
					h.insp.err = errLost
				}
			},
			"the node": func(h *harness, on bool) { h.failGets("nodes", on, apierrors.NewInternalError(errLost)) },
		} {
			t.Run(name, func(t *testing.T) {
				h := newHarness(t)
				st, err := h.finish(h.toReady())
				require.NoError(t, err)
				st = h.until(st, nodemaint.PhaseRecovering, 3)
				require.Equal(t, nodemaint.PhaseRecovering, st.Phase)
				fail(h, true)
				for range nodemaint.SettleObservations + 1 {
					st = h.step(st)
					require.Empty(t, st.Blockers, "recovering has no bound: it only reports")
					require.Equal(t, nodemaint.PhaseRecovering, st.Phase, "never complete on a read that did not answer")
					require.Len(t, st.Missing, 1)
					require.Contains(t, st.Missing[0], "cannot be read")
				}
				fail(h, false)
				h.insp.setOSD(0, true, true)
				h.insp.facts.HoldBuckets = nil
				st = h.step(st)
				require.Equal(t, nodemaint.PhaseComplete, st.Phase, "%v", st.Missing)
			})
		}
	})
	t.Run("draining, until its 15 minutes pass", func(t *testing.T) {
		h := newHarness(t)
		st := stepToDraining(h)
		h.k.ClearActions()
		h.failGets("nodes", true, apierrors.NewInternalError(errLost))
		st = h.step(st)
		require.Empty(t, st.Blockers)
		require.Equal(t, nodemaint.PhaseDraining, st.Phase)
		require.Contains(t, st.Message, "Reading again")
		require.Empty(t, h.nodePatches())
		h.now = h.now.Add(nodemaint.ProgressLimit + time.Second)
		st = h.step(st)
		require.Len(t, st.Blockers, 1)
	})
	t.Run("a refusal is no missing answer", func(t *testing.T) {
		h := newHarness(t)
		st := stepToDraining(h)
		h.failGets("nodes", true, apierrors.NewForbidden(schema.GroupResource{Resource: "nodes"}, nodeName, nil))
		st = h.step(st)
		require.Len(t, st.Blockers, 1)
	})
	// The node to give back: forty reads in a row, then criterion 21's blocker,
	// which resume clears with a row of its own.
	for phase, begin := range map[string]func(*harness) *nodemaint.Status{
		nodemaint.PhaseCancelling: func(h *harness) *nodemaint.Status {
			stepToDraining(h)
			st, err := h.cancel("")
			require.NoError(h.t, err)
			return st
		},
		nodemaint.PhaseRestoring: func(h *harness) *nodemaint.Status {
			st, err := h.finish(h.toReady())
			require.NoError(h.t, err)
			return st
		},
	} {
		t.Run(phase+", forty times in a row", func(t *testing.T) {
			h := newHarness(t)
			st := begin(h)
			require.Equal(t, phase, st.Phase)
			fail := func(on bool) { h.failGets("nodes", on, apierrors.NewInternalError(errLost)) }
			fail(true)
			for i := 1; i < restoreReads; i++ {
				st = h.step(st)
				require.Empty(t, st.Blockers, "read %d", i)
				require.Equal(t, phase, st.Phase)
				require.Contains(t, st.Message, "Reading again")
			}
			st = h.step(st)
			require.Len(t, st.Blockers, 1)
			require.Contains(t, st.Blockers[0], "the node may remain cordoned")
			require.Equal(t, phase, st.Phase)
			again := func() (*nodemaint.Status, error) { return h.resume(st) }
			if phase == nodemaint.PhaseCancelling {
				// The console offers no Resume here: cancelling again does it.
				require.Contains(t, st.Blockers[0], "cancel again")
				again = func() (*nodemaint.Status, error) { return h.cancel("") }
			}
			st, err := again()
			require.NoError(t, err)
			require.Equal(t, phase, st.Phase)
			require.Empty(t, st.Blockers)
			require.Zero(t, h.journalOf().Waits)
			st = h.step(st)
			require.Empty(t, st.Blockers, "a new row")
			fail(false)
			// A read that answers ends the row, although the node is not
			// restored yet: another writer changed it meanwhile.
			h.patchFault = func() byte { return 12 }
			st = h.step(st)
			require.Equal(t, phase, st.Phase)
			require.Zero(t, h.journalOf().Waits)
			h.patchFault = nil
			st = h.step(st)
			require.NotEqual(t, phase, st.Phase)
			require.Empty(t, st.Blockers)
			require.False(t, h.node(nodeName).Spec.Unschedulable)
		})
	}
	// The cordon's own reads: the one that observes its effect, and the one
	// that says why the API server refused it.
	readsFailAfterThePatch := func(h *harness, err error, code byte) *error {
		answer := new(error)
		h.k.PrependReactor("get", "nodes", func(ktesting.Action) (bool, runtime.Object, error) { return *answer != nil, nil, *answer })
		h.patchFault = func() byte { *answer = err; return code }
		return answer
	}
	t.Run("cordoning, after the patch", func(t *testing.T) {
		h := newHarness(t)
		st := h.startOp()
		answer := readsFailAfterThePatch(h, apierrors.NewInternalError(errLost), 0)
		st = h.step(st)
		require.Empty(t, st.Blockers)
		require.Equal(t, nodemaint.PhaseCordoning, st.Phase)
		*answer = nil
		require.True(t, h.node(nodeName).Spec.Unschedulable, "the patch landed")
		st = h.step(st)
		require.Equal(t, nodemaint.PhaseDraining, st.Phase, "recognised by its marker")
		require.Len(t, h.nodePatches(), 1, "never patched twice")
	})
	for name, failure := range map[string]error{
		"no answer": apierrors.NewInternalError(errLost),
		"a refusal": apierrors.NewForbidden(schema.GroupResource{Resource: "nodes"}, nodeName, nil),
	} {
		t.Run("cordoning, after a refused patch: "+name, func(t *testing.T) {
			h := newHarness(t)
			st := h.startOp()
			answer := readsFailAfterThePatch(h, failure, 13)
			st = h.step(st)
			require.Equal(t, nodemaint.PhaseCordoning, st.Phase)
			if apierrors.IsForbidden(failure) {
				require.Len(t, st.Blockers, 1)
				require.Contains(t, st.Blockers[0], "scheduling change not confirmed")
				return
			}
			require.Empty(t, st.Blockers)
			h.patchFault, *answer = nil, nil
			require.False(t, h.node(nodeName).Spec.Unschedulable, "the refused patch wrote nothing")
			st = h.step(st)
			require.Equal(t, nodemaint.PhaseDraining, st.Phase)
		})
	}
	// Reads that hang take most of a step each: the row ends by its time, long
	// before Ceph marks the node's OSDs out, and not by its forty steps.
	for phase, begin := range map[string]func(*harness) *nodemaint.Status{
		nodemaint.PhaseSettling: stepToSettling,
		nodemaint.PhaseCancelling: func(h *harness) *nodemaint.Status {
			stepToDraining(h)
			st, err := h.cancel("")
			require.NoError(h.t, err)
			return st
		},
	} {
		t.Run(phase+", for three minutes", func(t *testing.T) {
			h := newHarness(t)
			st := begin(h)
			h.insp.err = errLost
			h.failGets("nodes", true, apierrors.NewInternalError(errLost))
			steps := 0
			for ; len(st.Blockers) == 0; steps++ {
				require.Less(t, steps, 10)
				st = h.step(st)
				h.now = h.now.Add(28 * time.Second)
			}
			require.Equal(t, 8, steps, "the first one after 3 minutes")
			require.Contains(t, st.Blockers[0], "cannot be read")
			require.Zero(t, h.journalOf().Status.ReadyAt)
			h.insp.err = nil
			h.failGets("nodes", false, nil)
			st, err := h.resume(st)
			require.NoError(t, err)
			require.Zero(t, h.journalOf().Unread)
			st = h.step(st)
			require.Empty(t, st.Blockers)
		})
	}
	t.Run("an agent that was away is no long row", func(t *testing.T) {
		h := newHarness(t)
		st := stepToSettling(h)
		h.insp.err = errLost
		st = h.step(st)
		h.now = h.now.Add(unreadLimit)
		st = h.step(st)
		require.Empty(t, st.Blockers)
		st = h.step(st)
		require.Len(t, st.Blockers, 1)
	})
	t.Run("an answer ends the row", func(t *testing.T) {
		h := newHarness(t)
		st := stepToSettling(h)
		for range 2 * unreadAttempts {
			h.insp.err = errLost
			st = h.step(st)
			require.Empty(t, st.Blockers, "a lost read now and then is no long row")
			h.insp.err = nil
			h.insp.facts.Inactive, h.insp.facts.InactivePGs = 1, []string{"1.a"}
			st = h.step(st)
			require.Equal(t, nodemaint.PhaseSettling, st.Phase)
			require.Empty(t, st.Blockers)
			h.now = h.now.Add(unreadLimit)
		}
	})
	// What Ceph itself answers is no missing answer: an OSD purged in the window
	// never comes back, however often it is asked for.
	for phase, begin := range map[string]func(*harness) *nodemaint.Status{
		nodemaint.PhaseSettling: stepToSettling,
		nodemaint.PhaseRecovering: func(h *harness) *nodemaint.Status {
			st, err := h.finish(h.toReady())
			require.NoError(h.t, err)
			return h.until(st, nodemaint.PhaseRecovering, 3)
		},
	} {
		t.Run(phase+", an answer of Ceph's own", func(t *testing.T) {
			h := newHarness(t)
			st := begin(h)
			h.insp.err = fmt.Errorf("ceph failed: %w", cephAnswer{errors.New("osd.0 is not in the Ceph CRUSH tree")})
			st = h.step(st)
			require.Equal(t, phase, st.Phase)
			require.Len(t, st.Blockers, 1)
			require.Contains(t, st.Blockers[0], "osd.0 is not in the Ceph CRUSH tree")
		})
	}
	t.Run("a list whose continue token expired", func(t *testing.T) {
		require.True(t, unanswered(unread(apierrors.NewResourceExpired("the continue token is too old"), "list")))
	})
}

// A step answers before the API stops waiting for it, whatever read hangs, and
// its journal is written with time of its own.
func TestAReadThatHangsEndsTheStepInTime(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		st := stepToSettling(h)
		h.c.inspector, h.c.kube = hangingInspector{}, expiringKube{h.k}
		began := time.Now()
		st = h.step(st)
		require.Equal(t, cephReadTimeout, time.Since(began), "Ceph has only part of the time")
		require.Empty(t, st.Blockers)
		require.Equal(t, nodemaint.PhaseSettling, st.Phase)
		require.Equal(t, 1, h.journalOf().Waits)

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

// cephAnswer is a failure Ceph answered (cephcontract.Answered).
type cephAnswer struct{ error }

func (cephAnswer) CephAnswered() bool { return true }

// hangingInspector answers only when its caller gives up.
type hangingInspector struct{}

func (hangingInspector) InspectNodeMaintenance(ctx context.Context, _ string, _ nodemaint.InspectRequest) (string, error) {
	<-ctx.Done()
	return "", ctx.Err()
}

func TestSettlingRequiresEveryPlannedOSDInTheMap(t *testing.T) {
	h := newHarness(t)
	st := stepToSettling(h)
	// The other node's OSD is reported, but the OSD from our journal is absent.
	h.insp.facts.OSDs = []nodemaint.OSDState{{ID: 1, Up: true, In: true}}
	for i := 1; i <= nodemaint.SettleObservations; i++ {
		st = h.step(st)
		require.Equal(t, nodemaint.PhaseSettling, st.Phase)
		require.Empty(t, st.ReadyAt)
	}
	require.Len(t, st.Blockers, 1)
	require.Contains(t, st.Blockers[0], "osd.0")
	require.Contains(t, st.Blockers[0], "OSD map")

	h.insp.facts.OSDs = append(h.insp.facts.OSDs, nodemaint.OSDState{ID: 0, Up: false, In: true})
	st, err := h.resume(st)
	require.NoError(t, err)
	st = h.step(st)
	require.Equal(t, nodemaint.PhaseReady, st.Phase)
}

// Criterion 19.
func TestReadyReportsTheNodeItsBootIDAndRooksHold(t *testing.T) {
	h := newHarness(t)
	h.insp.facts.HoldBuckets = []string{nodeName}
	h.now = baseTime
	h.toReady()
	h.now = baseTime.Add(10 * time.Minute)
	st := h.plan()
	require.Equal(t, nodemaint.PhaseReady, st.Phase)
	require.True(t, st.Node.Ready)
	require.Equal(t, "boot-1", st.Node.BootID)
	require.False(t, st.Node.Rebooted)
	require.Equal(t, baseTime.Format(time.RFC3339), st.ReadyAt)
	require.True(t, st.Hold.Present)
	require.Equal(t, nodeName, st.Hold.FailureDomain)
	require.Equal(t, baseTime.Add(30*time.Minute).Format(time.RFC3339), st.Hold.ReleasesAt, "the first OSD stopped now, plus the timeout")

	h.insp.facts.HoldBuckets = []string{"rack-2", "zone-b"}
	st = h.plan()
	require.True(t, st.Hold.Present)
	require.Equal(t, "rack-2, zone-b", st.Hold.FailureDomain)

	// The node restarted in the window.
	h.updateNode(nodeName, func(n *corev1.Node) { n.Status.NodeInfo.BootID = "boot-2" })
	st = h.plan()
	require.True(t, st.Node.Rebooted)
	require.Equal(t, "boot-2", st.Node.BootID)

	// Rook's hold is gone while placement groups are degraded: the operator is
	// told, naming the failure domain, that Ceph will mark the OSDs out.
	h.insp.facts.HoldBuckets = nil
	st = h.plan()
	require.False(t, st.Hold.Present)
	require.Contains(t, st.Notes[len(st.Notes)-1], "Rook holds no noout on node-a")
	require.Contains(t, st.Notes[len(st.Notes)-1], "down/out interval")
	// Without the hold and with every placement group healthy, the note says
	// so instead: there is nothing for Ceph to copy.
	h.insp.facts.Unhealthy = 0
	st = h.plan()
	require.Contains(t, st.Notes[len(st.Notes)-1], "Rook holds no noout on node-a: every placement group is healthy")
	require.NotContains(t, joined(st.Notes), "down/out interval")
	h.insp.facts.Unhealthy = 15

	// Nothing is written while the window is open.
	h.k.ClearActions()
	h.plan()
	require.Empty(t, h.mutations())

	h.updateNode(nodeName, func(n *corev1.Node) { n.Status.Conditions[0].Status = corev1.ConditionFalse })
	require.False(t, h.plan().Node.Ready)
}

// Criterion 43 (D7): settling hands the node over only once Rook's hold is on a
// CRUSH ancestor of its OSDs. The lab trial of 2026-12-10 reported ready 14 s
// before Rook set noout on the host.
func TestSettlingWaitsForRooksHoldBeforeReady(t *testing.T) {
	for name, buckets := range map[string][]string{"on the host": {nodeName}, "on a rack above it": {"rack-2"}} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t)
			h.rookHolds = false
			st := stepToSettling(h)
			// Every OSD of the node is down and no placement group is inactive,
			// but they are degraded and Rook has not held the host yet. Fifty
			// observations, more than criterion 18's forty, raise no blocker.
			for i := 0; i < 50; i++ {
				st = h.step(st)
				require.Empty(t, st.Blockers, "observation %d", i)
				require.Equal(t, nodemaint.PhaseSettling, st.Phase)
				require.Empty(t, st.ReadyAt)
				require.Contains(t, st.Message, "Waiting for Rook to hold noout on node-a")
				require.False(t, st.Hold.Present)
				h.now = h.now.Add(3 * time.Second)
			}
			require.Zero(t, h.journalOf().Waits, "the hold wait is timed, not counted")

			h.insp.facts.HoldBuckets = buckets
			st = h.step(st)
			require.Equal(t, nodemaint.PhaseReady, st.Phase, "%v", st.Blockers)
			require.True(t, st.Hold.Present)
			require.Equal(t, buckets[0], st.Hold.FailureDomain)
			require.Equal(t, baseTime.Add(30*time.Minute).Format(time.RFC3339), st.Hold.ReleasesAt, "Rook's timer runs from the OSD's stop")
		})
	}
}

// Criterion 43: at the bound, placement groups that still need the node's
// OSDs stop the step with a blocker; nothing is forced and no flag is set.
func TestTheHoldWaitStopsAtItsBoundWhenPlacementGroupsNeedTheNode(t *testing.T) {
	h := newHarness(t)
	h.rookHolds = false
	st := stepToSettling(h)
	st = h.step(st)
	h.now = h.now.Add(nodemaint.HoldWait - time.Second)
	st = h.step(st)
	require.Empty(t, st.Blockers)
	require.Contains(t, st.Message, "(179 of 180 s)")

	h.now = h.now.Add(time.Second)
	h.k.ClearActions()
	st = h.step(st)
	require.Equal(t, nodemaint.PhaseSettling, st.Phase)
	require.Len(t, st.Blockers, 1)
	for _, want := range []string{"no noout from Rook on node-a 3 minutes", "15 placement group(s) are not healthy", "mark osd.0 out", "down/out interval", "Rook operator"} {
		require.Contains(t, st.Blockers[0], want)
	}
	for _, a := range h.mutations() {
		require.Equal(t, "configmaps", a.GetResource().Resource, "only the journal is written: %s %s", a.GetVerb(), a.GetResource().Resource)
	}
	_, err := h.finish(st)
	require.Error(t, err, "finish is only for a node that is ready")

	st, err = h.cancel("")
	require.NoError(t, err)
	st = h.step(st)
	require.Equal(t, nodemaint.PhaseCancelled, st.Phase)
	require.False(t, h.node(nodeName).Spec.Unschedulable)
}

// Criterion 43: Resume restarts the wait for the hold; an agent restart keeps it.
func TestResumeRestartsTheHoldWait(t *testing.T) {
	t.Run("resume", func(t *testing.T) {
		h := newHarness(t)
		h.rookHolds = false
		st := stepToSettling(h)
		st = h.step(st)
		h.now = h.now.Add(nodemaint.HoldWait)
		st = h.step(st)
		require.Len(t, st.Blockers, 1)

		st, err := h.resume(st)
		require.NoError(t, err)
		st = h.step(st)
		for i := 0; i < 59; i++ {
			h.now = h.now.Add(3 * time.Second)
			st = h.step(st)
			require.Empty(t, st.Blockers, "%d s after the resume", 3*(i+1))
			require.Equal(t, nodemaint.PhaseSettling, st.Phase)
		}
		h.insp.facts.HoldBuckets = []string{nodeName}
		st = h.step(st)
		require.Equal(t, nodemaint.PhaseReady, st.Phase)
	})
	t.Run("an agent restart keeps the clock", func(t *testing.T) {
		h := newHarness(t)
		h.rookHolds = false
		st := stepToSettling(h)
		st = h.step(st)
		h.now = h.now.Add(2 * time.Minute)
		h.restart()
		st = h.step(st)
		require.Empty(t, st.Blockers)
		require.Contains(t, st.Message, "(120 of 180 s)")
		h.now = h.now.Add(time.Minute)
		st = h.step(st)
		require.Len(t, st.Blockers, 1, "the bound counts from the journal's start, not the restart")
	})
}

// Criterion 43: Rook holds nothing while every placement group is clean, so at
// the bound such a cluster is ready without a hold, and says why.
func TestHealthyPlacementGroupsMakeTheNodeReadyAtTheBoundWithoutAHold(t *testing.T) {
	h := newHarness(t)
	h.rookHolds = false
	st := stepToSettling(h)
	h.insp.facts.Unhealthy = 0
	st = h.step(st)
	h.now = h.now.Add(nodemaint.HoldWait - time.Second)
	st = h.step(st)
	require.Equal(t, nodemaint.PhaseSettling, st.Phase, "healthy placement groups still wait for the bound")

	h.now = h.now.Add(time.Second)
	st = h.step(st)
	require.Equal(t, nodemaint.PhaseReady, st.Phase, "%v", st.Blockers)
	require.False(t, st.Hold.Present)
	require.Equal(t, "The node is ready for maintenance", st.Message, "the note carries the reason once")
	st = h.plan()
	require.Contains(t, joined(st.Notes), "Rook holds no noout on node-a: every placement group is healthy")
}

// Criteria 19 and 43: a node without OSDs has no hold to wait for or to note.
func TestANodeWithoutOSDsIsReadyWithoutAHold(t *testing.T) {
	h := newBareHarness(t)
	h.addNode(nodeName, "node-uid", "boot-1")
	h.workload("apps", "web-0")
	h.rookPod("rook-ceph-mon", "rook-ceph-mon-a-x", map[string]string{"mon": "a"})
	h.rookPod("rook-ceph-mgr", "rook-ceph-mgr-a-x", map[string]string{"mgr": "a"})
	h.insp.facts.Unhealthy = 15
	st := stepToSettling(h)
	st = h.step(st)
	require.Equal(t, nodemaint.PhaseReady, st.Phase, "%v %s", st.Blockers, st.Message)
	require.False(t, st.Hold.Present)
	st = h.plan()
	require.NotContains(t, joined(st.Notes), "noout")
}

// Criterion 43: a CephCluster that stopped letting Rook manage budgets will
// never get the hold, so the step stops at once; with the hold present it is
// ready anyway, and a CephCluster that cannot be read is no blocker before the
// bound.
func TestSettlingStopsWhenRookNoLongerManagesBudgets(t *testing.T) {
	h := newHarness(t)
	h.rookHolds = false
	st := stepToSettling(h)
	h.setCluster([]string{"spec", "disruptionManagement", "managePodBudgets"}, false)
	st = h.step(st)
	require.Equal(t, nodemaint.PhaseSettling, st.Phase)
	require.Len(t, st.Blockers, 1)
	require.Contains(t, st.Blockers[0], "Manage PodDisruptionBudgets")
	require.Contains(t, st.Blockers[0], "node-a")

	h.insp.facts.HoldBuckets = []string{nodeName}
	st, err := h.resume(st)
	require.NoError(t, err)
	st = h.step(st)
	require.Equal(t, nodemaint.PhaseReady, st.Phase, "%v", st.Blockers)

	t.Run("a CephCluster that cannot be read", func(t *testing.T) {
		h := newHarness(t)
		h.rookHolds = false
		st := stepToSettling(h)
		h.setCluster([]string{"metadata", "uid"}, "another-uid")
		st = h.step(st)
		require.Empty(t, st.Blockers)
		h.now = h.now.Add(nodemaint.HoldWait - time.Second)
		st = h.step(st)
		require.Empty(t, st.Blockers)
		h.now = h.now.Add(time.Second)
		st = h.step(st)
		require.Len(t, st.Blockers, 1)
		require.Contains(t, st.Blockers[0], "no noout from Rook")
	})
}
