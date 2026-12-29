package checker

import (
	"context"
	"errors"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	authorizationv1 "k8s.io/api/authorization/v1"
	"k8s.io/client-go/kubernetes/fake"
)

// probeClient answers every review through decide and counts the reviews.
func probeClient(calls *atomic.Int32, decide func(attrs *authorizationv1.ResourceAttributes) (bool, error)) *fake.Clientset {
	return ssarClient(func(review *authorizationv1.SelfSubjectAccessReview) error {
		calls.Add(1)
		allowed, err := decide(review.Spec.ResourceAttributes)
		review.Status.Allowed = allowed
		return err
	})
}

func TestOperatorInstallProbeAllowed(t *testing.T) {
	var calls atomic.Int32
	probe := NewOperatorInstallProbe(slog.Default(), probeClient(&calls, func(*authorizationv1.ResourceAttributes) (bool, error) { return true, nil }))
	require.False(t, probe.OperatorInstallRBACMissing(context.Background()))
	require.EqualValues(t, len(operatorInstallPermissions), calls.Load())
}

func TestOperatorInstallProbeAnyDenialReportsMissing(t *testing.T) {
	for _, perm := range operatorInstallPermissions {
		t.Run(perm.verb+"/"+perm.resource, func(t *testing.T) {
			var calls atomic.Int32
			probe := NewOperatorInstallProbe(slog.Default(), probeClient(&calls, func(a *authorizationv1.ResourceAttributes) (bool, error) {
				return a.Verb != perm.verb || a.Resource != perm.resource || a.Group != perm.group, nil
			}))
			require.True(t, probe.OperatorInstallRBACMissing(context.Background()))
		})
	}
}

func TestOperatorInstallProbeErrorIsUnknownNotDenied(t *testing.T) {
	var calls atomic.Int32
	probe := NewOperatorInstallProbe(slog.Default(), probeClient(&calls, func(*authorizationv1.ResourceAttributes) (bool, error) {
		return false, errors.New("apiserver unreachable")
	}))
	require.False(t, probe.OperatorInstallRBACMissing(context.Background()))
}

func TestOperatorInstallProbeDenialWinsOverPartialErrors(t *testing.T) {
	var calls atomic.Int32
	probe := NewOperatorInstallProbe(slog.Default(), probeClient(&calls, func(a *authorizationv1.ResourceAttributes) (bool, error) {
		if a.Resource == "customresourcedefinitions" {
			return false, nil
		}
		return false, errors.New("transient")
	}))
	require.True(t, probe.OperatorInstallRBACMissing(context.Background()))
}

func TestOperatorInstallProbeCachesAndRechecksWhenStale(t *testing.T) {
	var calls atomic.Int32
	var allowed atomic.Bool
	probe := NewOperatorInstallProbe(slog.Default(), probeClient(&calls, func(*authorizationv1.ResourceAttributes) (bool, error) { return allowed.Load(), nil }))
	now := time.Unix(1000, 0)
	probe.now = func() time.Time { return now }

	probe.Warm(context.Background())
	waitForRefresh(probe)
	first := calls.Load()
	require.True(t, probe.OperatorInstallRBACMissing(context.Background()))
	require.Equal(t, first, calls.Load(), "a fresh answer is served from cache")

	allowed.Store(true) // chart upgraded with rbac.operatorInstall.enabled=true
	now = now.Add(operatorInstallProbeTTL + time.Second)
	require.True(t, probe.OperatorInstallRBACMissing(context.Background()), "the stale answer is served while it is refreshed")
	waitForRefresh(probe)
	require.False(t, probe.OperatorInstallRBACMissing(context.Background()))
	require.Greater(t, calls.Load(), first)
}

// waitForRefresh waits for the refresh in flight, if any.
func waitForRefresh(p *OperatorInstallProbe) {
	p.mu.Lock()
	done := p.refreshing
	p.mu.Unlock()
	if done != nil {
		<-done
	}
}

func TestOperatorInstallProbeRetriesUnknownSooner(t *testing.T) {
	var calls atomic.Int32
	var fail atomic.Bool
	fail.Store(true)
	probe := NewOperatorInstallProbe(slog.Default(), probeClient(&calls, func(*authorizationv1.ResourceAttributes) (bool, error) {
		if fail.Load() {
			return false, errors.New("unreachable")
		}
		return false, nil
	}))
	now := time.Unix(1000, 0)
	probe.now = func() time.Time { return now }
	require.False(t, probe.OperatorInstallRBACMissing(context.Background()))
	fail.Store(false)
	now = now.Add(operatorInstallProbeErrorTTL + time.Second)
	require.False(t, probe.OperatorInstallRBACMissing(context.Background()), "the stale answer is served while it is refreshed")
	waitForRefresh(probe)
	require.True(t, probe.OperatorInstallRBACMissing(context.Background()))
}

func TestOperatorInstallProbeNilSafe(t *testing.T) {
	var probe *OperatorInstallProbe
	require.False(t, probe.OperatorInstallRBACMissing(context.Background()))
	require.False(t, NewOperatorInstallProbe(nil, nil).OperatorInstallRBACMissing(context.Background()))
}
