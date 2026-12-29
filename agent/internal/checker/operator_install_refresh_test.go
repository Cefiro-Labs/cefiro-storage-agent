package checker

import (
	"context"
	"io"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	authorizationv1 "k8s.io/api/authorization/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	authv1 "k8s.io/client-go/kubernetes/typed/authorization/v1"
)

// gatedSSAR answers reviews with allowed; while gate is non-nil every review
// waits for it to close. It implements AuthorizationClient directly rather than
// via fake.Clientset, whose internal RWMutex would serialize concurrent reviews.
type gatedSSAR struct {
	authv1.AuthorizationV1Interface
	mu      sync.Mutex
	allowed bool
	gate    chan struct{}
	calls   atomic.Int32
}

func (g *gatedSSAR) client() AuthorizationClient { return g }

func (g *gatedSSAR) AuthorizationV1() authv1.AuthorizationV1Interface { return g }

func (g *gatedSSAR) SelfSubjectAccessReviews() authv1.SelfSubjectAccessReviewInterface { return g }

func (g *gatedSSAR) Create(_ context.Context, review *authorizationv1.SelfSubjectAccessReview, _ metav1.CreateOptions) (*authorizationv1.SelfSubjectAccessReview, error) {
	g.calls.Add(1)
	g.mu.Lock()
	gate, allowed := g.gate, g.allowed
	g.mu.Unlock()
	if gate != nil {
		<-gate
	}
	review.Status.Allowed = allowed
	return review, nil
}

// A capabilities request must not wait on the access reviews when a cached
// answer exists: a stale answer is served at once while one refresh runs in
// the background, and concurrent callers share that refresh. The probe used to
// hold its mutex across up to 5s of reviews, blocking every caller.
func TestStaleOperatorInstallAnswerIsServedWhileOneRefreshRuns(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ssar := &gatedSSAR{allowed: false}
		probe := NewOperatorInstallProbe(slog.New(slog.NewTextHandler(io.Discard, nil)), ssar.client())
		var clock sync.Mutex
		now := time.Unix(1000, 0)
		probe.now = func() time.Time { clock.Lock(); defer clock.Unlock(); return now }

		probe.Warm(context.Background())
		synctest.Wait() // the warm-up refresh finished
		require.True(t, probe.OperatorInstallRBACMissing(context.Background()))
		first := ssar.calls.Load()

		// The chart was upgraded; the next reviews hang on a slow API server.
		gate := make(chan struct{})
		ssar.mu.Lock()
		ssar.allowed, ssar.gate = true, gate
		ssar.mu.Unlock()
		clock.Lock()
		now = now.Add(operatorInstallProbeTTL + time.Second)
		clock.Unlock()

		answers := make(chan bool, 3)
		for range 3 {
			go func() { answers <- probe.OperatorInstallRBACMissing(context.Background()) }()
		}
		for range 3 {
			select {
			case missing := <-answers:
				require.True(t, missing, "the stale answer is served meanwhile")
			case <-time.After(time.Second):
				close(gate)
				t.Fatal("a caller waited on the access reviews instead of the cached answer")
			}
		}
		synctest.Wait() // the one refresh is parked on the gate
		require.Greater(t, ssar.calls.Load(), first)
		close(gate)
		synctest.Wait() // the refresh finished
		require.False(t, probe.OperatorInstallRBACMissing(context.Background()))
		require.Equal(t, first+int32(len(operatorInstallPermissions)), ssar.calls.Load(), "concurrent callers share one refresh")
	})
}

// Warm starts the startup refresh and returns without waiting for the
// reviews, which can take up to operatorInstallProbeTimeout on a slow API
// server: the agent needs no goroutine of its own to warm the probe. A caller
// that asks meanwhile joins that refresh instead of starting another.
func TestWarmReturnsWithoutWaitingForTheReviews(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		gate := make(chan struct{})
		ssar := &gatedSSAR{allowed: false, gate: gate}
		probe := NewOperatorInstallProbe(slog.New(slog.NewTextHandler(io.Discard, nil)), ssar.client())

		start := time.Now()
		probe.Warm(context.Background())
		require.Zero(t, time.Since(start), "Warm waited for the reviews")
		synctest.Wait()
		require.EqualValues(t, len(operatorInstallPermissions), ssar.calls.Load(), "the refresh started and waits on the concurrent reviews")

		answer := make(chan bool, 1)
		go func() { answer <- probe.OperatorInstallRBACMissing(context.Background()) }()
		synctest.Wait()
		close(gate)
		require.True(t, <-answer, "the caller got the warm-up refresh's answer")
		require.EqualValues(t, len(operatorInstallPermissions), ssar.calls.Load(), "one refresh, shared")
	})
}

// Without any answer yet, a caller waits for the first probe (bounded), as
// before: there is nothing to serve meanwhile.
func TestFirstOperatorInstallAnswerWaitsForTheProbe(t *testing.T) {
	ssar := &gatedSSAR{allowed: false}
	probe := NewOperatorInstallProbe(slog.New(slog.NewTextHandler(io.Discard, nil)), ssar.client())
	require.True(t, probe.OperatorInstallRBACMissing(context.Background()))
	require.Equal(t, int32(len(operatorInstallPermissions)), ssar.calls.Load())
}

// ctxDeniedSAR denies every review, honouring its context like a real client;
// a clientset reactor never sees the caller's context.
type ctxDeniedSAR struct{}

// ctxDeniedAuthz serves ctxDeniedSAR. The other authorization clients belong
// to the nil embedded interface and are never called.
type ctxDeniedAuthz struct {
	authv1.AuthorizationV1Interface
}

func (ctxDeniedAuthz) AuthorizationV1() authv1.AuthorizationV1Interface { return ctxDeniedAuthz{} }

func (ctxDeniedAuthz) SelfSubjectAccessReviews() authv1.SelfSubjectAccessReviewInterface {
	return ctxDeniedSAR{}
}

func (ctxDeniedSAR) Create(ctx context.Context, r *authorizationv1.SelfSubjectAccessReview, _ metav1.CreateOptions) (*authorizationv1.SelfSubjectAccessReview, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	r.Status.Allowed = false
	return r, nil
}

// A caller that gives up (its request was cancelled) gets "unknown" (not
// missing), but the refresh it started still completes for everyone else
// instead of caching an error.
func TestCancelledCallerDoesNotSpoilTheSharedRefresh(t *testing.T) {
	probe := NewOperatorInstallProbe(slog.New(slog.NewTextHandler(io.Discard, nil)), ctxDeniedAuthz{})
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	require.False(t, probe.OperatorInstallRBACMissing(ctx))
	waitForRefresh(probe)
	require.True(t, probe.OperatorInstallRBACMissing(context.Background()))
}
