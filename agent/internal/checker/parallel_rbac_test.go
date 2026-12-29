package checker

import (
	"bytes"
	"context"
	"log/slog"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"
	agenterrors "github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/errors"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kube"
	"github.com/stretchr/testify/require"
	authorizationv1 "k8s.io/api/authorization/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	authv1 "k8s.io/client-go/kubernetes/typed/authorization/v1"
)

type customSSARClient struct {
	authv1.AuthorizationV1Interface
	fn func(ctx context.Context, attrs authorizationv1.ResourceAttributes) (bool, error)
}

func (c *customSSARClient) AuthorizationV1() authv1.AuthorizationV1Interface { return c }
func (c *customSSARClient) SelfSubjectAccessReviews() authv1.SelfSubjectAccessReviewInterface {
	return c
}
func (c *customSSARClient) Create(ctx context.Context, r *authorizationv1.SelfSubjectAccessReview, _ metav1.CreateOptions) (*authorizationv1.SelfSubjectAccessReview, error) {
	ok, err := c.fn(ctx, *r.Spec.ResourceAttributes)
	if err != nil {
		return nil, err
	}
	r.Status.Allowed = ok
	return r, nil
}

func TestCheckRbacPermissions_ParallelDeterministicAndPermanent(t *testing.T) {
	access := []kube.Access{
		{Verb: "list", Resource: "a-opt", Optional: true},
		{Verb: "list", Resource: "b-req"},
		{Verb: "list", Resource: "c-opt", Optional: true},
		{Verb: "list", Resource: "d-req"},
	}

	t.Run("canceled before dispatch", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		c := New(slog.Default(), &fakeK8sClient{}, &fakeTM{}, config.APIConfig{}, access...)
		require.ErrorIs(t, c.checkRbacPermissions(ctx), context.Canceled)
	})

	t.Run("optional denials keep deterministic order", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			var logs bytes.Buffer
			client := &fakeK8sClient{a: &customSSARClient{fn: func(_ context.Context, a authorizationv1.ResourceAttributes) (bool, error) {
				if a.Resource == "a-opt" {
					// Virtual time advances only after the other reviews settle.
					time.Sleep(time.Millisecond)
					return false, nil
				}
				if a.Resource == "c-opt" {
					return false, nil
				}
				return true, nil
			}}}
			c := New(slog.New(slog.NewTextHandler(&logs, nil)), client, &fakeTM{}, config.APIConfig{}, access...)
			require.NoError(t, c.checkRbacPermissions(t.Context()))
			require.Contains(t, logs.String(), "[list a-opt list c-opt]")
		})
	})

	t.Run("required denial is not masked by synthetic cancel", func(t *testing.T) {
		var inFlight, maxInFlight atomic.Int32
		firstStarted := make(chan struct{})
		client := &fakeK8sClient{a: &customSSARClient{fn: func(ctx context.Context, a authorizationv1.ResourceAttributes) (bool, error) {
			cur := inFlight.Add(1)
			for {
				prev := maxInFlight.Load()
				if cur <= prev || maxInFlight.CompareAndSwap(prev, cur) {
					break
				}
			}
			defer inFlight.Add(-1)
			if a.Resource == "b-req" {
				close(firstStarted)
				<-ctx.Done()
				return false, ctx.Err()
			}
			if a.Resource == "d-req" {
				select {
				case <-firstStarted:
				case <-ctx.Done():
					return false, ctx.Err()
				}
				return false, nil
			}
			return true, nil
		}}}
		c := New(slog.New(slog.NewTextHandler(&bytes.Buffer{}, nil)), client, &fakeTM{}, config.APIConfig{}, access...)
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		err := c.checkRbacPermissions(ctx)
		require.Error(t, err)
		var denied *permissionDeniedError
		require.ErrorAs(t, err, &denied)
		require.Equal(t, "d-req", denied.resource)
		require.False(t, agenterrors.IsTransient(err))
		require.GreaterOrEqual(t, int(maxInFlight.Load()), 2)
	})

	t.Run("transient API error stays transient", func(t *testing.T) {
		client := &fakeK8sClient{a: &customSSARClient{fn: func(_ context.Context, a authorizationv1.ResourceAttributes) (bool, error) {
			if a.Resource == "b-req" {
				return false, apierrors.NewServiceUnavailable("apiserver overloaded")
			}
			return true, nil
		}}}
		c := New(slog.New(slog.NewTextHandler(&bytes.Buffer{}, nil)), client, &fakeTM{}, config.APIConfig{}, access...)
		err := c.checkRbacPermissions(context.Background())
		require.Error(t, err)
		require.True(t, agenterrors.IsTransient(err))
	})
}
