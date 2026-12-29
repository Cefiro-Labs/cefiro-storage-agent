package checker

import (
	"context"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"
	authorizationv1 "k8s.io/api/authorization/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	authv1 "k8s.io/client-go/kubernetes/typed/authorization/v1"
)

type delayedSSAR struct {
	delay time.Duration
}

type delayedAuthz struct {
	authv1.AuthorizationV1Interface
	delay time.Duration
}

func (d delayedAuthz) AuthorizationV1() authv1.AuthorizationV1Interface { return d }
func (d delayedAuthz) SelfSubjectAccessReviews() authv1.SelfSubjectAccessReviewInterface {
	return delayedSSAR{delay: d.delay}
}

func (d delayedSSAR) Create(ctx context.Context, r *authorizationv1.SelfSubjectAccessReview, _ metav1.CreateOptions) (*authorizationv1.SelfSubjectAccessReview, error) {
	select {
	case <-time.After(d.delay):
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	r.Status.Allowed = true
	return r, nil
}

func Benchmark10WH_CheckRbacPermissions50msRTT(b *testing.B) {
	access := declaredAccess()
	client := &fakeK8sClient{a: delayedAuthz{delay: 50 * time.Millisecond}}
	c := New(slog.New(slog.NewTextHandler(io.Discard, nil)), client, &fakeTM{}, config.APIConfig{}, access...)
	b.ResetTimer()
	for range b.N {
		if err := c.checkRbacPermissions(context.Background()); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportMetric(float64(len(mergeAccess(access))), "ssar_count")
}

func Benchmark10WH_OperatorInstallReview50msRTT(b *testing.B) {
	probe := NewOperatorInstallProbe(slog.New(slog.NewTextHandler(io.Discard, nil)), delayedAuthz{delay: 50 * time.Millisecond})
	b.ResetTimer()
	for range b.N {
		missing, _, err := probe.review(context.Background())
		if err != nil || missing {
			b.Fatalf("unexpected missing=%v err=%v", missing, err)
		}
	}
}
