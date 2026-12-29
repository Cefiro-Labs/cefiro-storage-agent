package checker

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/k8s/k8stest"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	authorizationv1 "k8s.io/api/authorization/v1"
)

// RunAll runs its checks in order and stops at the first that fails: a
// Kubernetes API that cannot answer, a token that cannot be read or an
// unreachable Cefiro API each fail it before any access is reviewed, and each
// error names the check that failed.
func TestRunAllStopsAtTheFirstFailedCheck(t *testing.T) {
	unreachable := config.APIConfig{Host: "localhost", HTTP: config.HTTPConfig{Port: 1, Scheme: "http"}}
	reachable, cleanup := apiTestServer(t, func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusOK) })
	defer cleanup()
	for _, tc := range []struct {
		name        string
		version     http.HandlerFunc
		token       *fakeTM
		api         config.APIConfig
		allowed     bool
		want        string
		wantCheck   string
		wantReviews bool
	}{
		{"kubernetes api down", failVersion("API server is down"), &fakeTM{token: "t"}, unreachable, true, "API server is down", "checker k8s_server_version", false},
		{"token unreadable", k8stest.ServeVersion("v1.30"), &fakeTM{err: errors.New("invalid credentials")}, unreachable, true, "invalid credentials", "checker get_token", false},
		{"cefiro api unreachable", k8stest.ServeVersion("v1.30"), &fakeTM{token: "t"}, unreachable, true, "api connectivity check failed", "checker api_connectivity", false},
		{"access denied", k8stest.ServeVersion("v1.30"), &fakeTM{token: "t"}, reachable, false, "rbac", "checker rbac_permission", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			disc, versionReads := versionDiscovery(t, tc.version)
			var reviews atomic.Int32
			client := &fakeK8sClient{d: disc, a: ssarClient(func(r *authorizationv1.SelfSubjectAccessReview) error {
				reviews.Add(1)
				r.Status.Allowed = tc.allowed
				return nil
			}).AuthorizationV1()}
			c := New(slog.New(slog.NewTextHandler(io.Discard, nil)), client, tc.token, tc.api, declaredAccess()...)
			err := c.RunAll(t.Context())
			require.ErrorContains(t, err, tc.want)
			require.ErrorContains(t, err, tc.wantCheck)
			assert.EqualValues(t, 1, versionReads.Load())
			if tc.wantReviews {
				assert.NotZero(t, reviews.Load(), "the access reviews ran")
			} else {
				assert.Zero(t, reviews.Load(), "no access is reviewed after an earlier check failed")
			}
		})
	}
}

func TestCheckAPIConnectivity_InvalidRequestURL(t *testing.T) {
	c := New(
		slog.New(slog.NewTextHandler(io.Discard, nil)),
		&fakeK8sClient{},
		&fakeTM{token: "tok"},
		config.APIConfig{
			Host: "bad\nhost",
			HTTP: config.HTTPConfig{Port: 8080, Scheme: "http"},
		},
	)

	err := c.checkAPIConnectivity(context.Background())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "failed to create request")
}

func TestRunAll_Success(t *testing.T) {
	apiCfg, cleanup := apiTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/health" && r.Header.Get("Authorization") == "" {
			w.WriteHeader(http.StatusOK)
			return
		}
		w.WriteHeader(http.StatusUnauthorized)
	}))
	defer cleanup()

	disc, _ := versionDiscovery(t, k8stest.ServeVersion("v1.30"))
	k8sClient := &fakeK8sClient{d: disc, a: ssarClient(allowAll(true)).AuthorizationV1()}
	c := New(slog.New(slog.NewTextHandler(io.Discard, nil)), k8sClient, &fakeTM{token: "ok"}, apiCfg, declaredAccess()...)

	require.NoError(t, c.RunAll(context.Background()))
}

func TestCheckK8sConnectivity_Timeout(t *testing.T) {
	// An API server that accepts the request and never answers: only the
	// check's own 10 second bound ends it, and the error stays a deadline so
	// the startup retry treats it as transient.
	synctest.Test(t, func(t *testing.T) {
		disc, _ := versionDiscovery(t, func(_ http.ResponseWriter, r *http.Request) { <-r.Context().Done() })
		c := New(slog.New(slog.NewTextHandler(io.Discard, nil)), &fakeK8sClient{d: disc}, &fakeTM{}, config.APIConfig{})
		start := time.Now()
		err := c.checkK8sConnectivity(context.Background())
		require.Error(t, err)
		assert.Contains(t, err.Error(), "kubernetes api check failed")
		assert.ErrorIs(t, err, context.DeadlineExceeded)
		assert.Equal(t, 10*time.Second, time.Since(start))
	})
}

func TestCheckAPIConnectivity_CancelledContext(t *testing.T) {
	c := New(
		slog.New(slog.NewTextHandler(io.Discard, nil)),
		&fakeK8sClient{},
		&fakeTM{token: "tok"},
		config.APIConfig{Host: "localhost", HTTP: config.HTTPConfig{Port: 1, Scheme: "http"}},
	)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	err := c.checkAPIConnectivity(ctx)
	require.Error(t, err)
	assert.ErrorIs(t, err, context.Canceled)
}

func apiTestServer(t *testing.T, handler http.HandlerFunc) (config.APIConfig, func()) {
	t.Helper()
	ts := httptest.NewServer(handler)
	host, portStr, err := net.SplitHostPort(ts.Listener.Addr().String())
	require.NoError(t, err)
	port, err := net.LookupPort("tcp", portStr)
	require.NoError(t, err)
	cfg := config.APIConfig{
		Host: host,
		HTTP: config.HTTPConfig{Port: port, Scheme: "http"},
	}
	return cfg, ts.Close
}
