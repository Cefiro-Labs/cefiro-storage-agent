package auth

import (
	agenterrors "github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/errors"
	"context"
	"crypto/tls"
	"fmt"
	"github.com/stretchr/testify/require"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

func TestOAuthFailureClassificationUsesHTTPStatus(t *testing.T) {
	for _, code := range []int{429, 503, 401} {
		t.Run(fmt.Sprint(code), func(t *testing.T) {
			ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(code)
				fmt.Fprint(w, `{"error":"rate_limit_exceeded"}`)
			}))
			defer ts.Close()
			tm := newTestTokenManager(t, ts.URL)
			defer func() { _ = tm.StopContext(context.Background()) }()
			_, err := tm.GetToken(t.Context())
			require.Error(t, err)
			require.Equal(t, code != 401, agenterrors.IsTransient(fmt.Errorf("wrapped: %w", err)))
		})
	}
}

func TestOAuthFailureCooldownSharedBySequentialCallers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var recovered atomic.Bool
		endpoint := &memoryEndpoint{handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if recovered.Load() {
				w.Header().Set("Content-Type", "application/json")
				fmt.Fprint(w, `{"access_token":"replacement-valid-token","expires_in":3600,"token_type":"Bearer"}`)
				return
			}
			w.Header().Set("Retry-After", "120")
			http.Error(w, "unavailable", http.StatusTooManyRequests)
		})}
		tm := newMemoryTokenManager(t, endpoint)
		defer func() { _ = tm.StopContext(context.Background()) }()
		start := time.Now()
		tm.currentToken = "cached-valid-token"
		tm.expiresAt = start.Add(time.Minute)
		tm.renewAt = start.Add(-time.Second)
		// Exercise the renewal flight directly: GetToken now serves valid tokens
		// immediately while this flight proceeds asynchronously.
		_, err := tm.renewDeduped(context.Background())
		require.Error(t, err)
		require.Len(t, endpoint.requests(), 1, "one logical attempt must make exactly one HTTP request")
		for range 3 {
			_, err = tm.GetToken(t.Context())
			require.NoError(t, err)
		}
		synctest.Wait()
		require.Len(t, endpoint.requests(), 1)
		wait := tm.nextAttemptAt.Sub(start)
		require.GreaterOrEqual(t, wait, 120*time.Second, "never before Retry-After")
		require.LessOrEqual(t, wait, 240*time.Second)
		time.Sleep(119 * time.Second)
		_, err = tm.GetToken(t.Context())
		require.Error(t, err)
		require.Len(t, endpoint.requests(), 1)
		time.Sleep(time.Until(tm.nextAttemptAt))
		recovered.Store(true)
		token, err := tm.GetToken(t.Context())
		require.NoError(t, err)
		require.Equal(t, "replacement-valid-token", token)
		require.Len(t, endpoint.requests(), 2)
		require.Zero(t, tm.renewalFailures)
		require.Nil(t, tm.renewalError)
		require.True(t, tm.nextAttemptAt.IsZero())
	})
}

// Spec: agent-connection.md, criterion 101. An endpoint that could not be
// reached, or answered 5xx without a wait, is asked again within 40 s, and the
// outage takes the doubling no further than that.
func TestUnreachableTokenEndpointIsRetriedWithinFortySeconds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var status atomic.Int32
		var retryAfter atomic.Value
		retryAfter.Store("")
		endpoint := &memoryEndpoint{handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if h := retryAfter.Load().(string); h != "" {
				w.Header().Set("Retry-After", h)
			}
			http.Error(w, "no", int(status.Load()))
		})}
		answering := endpoint.handler
		tm := newMemoryTokenManager(t, endpoint)
		defer func() { _ = tm.StopContext(context.Background()) }()
		wait := func(code int, header string) time.Duration {
			status.Store(int32(code))
			if endpoint.handler = answering; code == 0 {
				endpoint.handler = nil // refused
			}
			retryAfter.Store(header)
			time.Sleep(10 * time.Minute) // past any cooldown
			_, err := tm.GetToken(t.Context())
			require.Error(t, err)
			// A stream opening with no token is paced by this same error.
			require.Equal(t, code == 0 || code >= 500, agenterrors.Unreachable(err), "code %d: %v", code, err)
			return time.Until(tm.nextAttemptAt)
		}
		for range 10 {
			require.LessOrEqual(t, wait(0, ""), 40*time.Second)
			require.LessOrEqual(t, wait(503, ""), 40*time.Second)
		}
		// An outage that lasts spreads a fleet over 30 to 40 s.
		require.Greater(t, wait(503, ""), 30*time.Second)
		first := wait(401, "")
		require.Greater(t, first, 40*time.Second)
		require.LessOrEqual(t, first, 80*time.Second, "the outage did not climb the ladder")
		require.GreaterOrEqual(t, wait(503, "120"), 2*time.Minute, "a named wait is kept")
		for range 6 {
			wait(401, "")
		}
		require.Greater(t, wait(401, ""), 3*time.Minute, "a rejected client keeps today's pace")
		require.LessOrEqual(t, wait(503, ""), 40*time.Second)
		require.Greater(t, wait(401, ""), 3*time.Minute, "an outage does not forget the rejections")
	})
}

// Spec: agent-connection.md, criterion 101. A token endpoint that refuses the
// client certificate has decided, so it is not asked again as if unreachable.
// TLS 1.2, where the refusal always arrives as the alert.
func TestRefusedClientCertificateIsNotAnOutage(t *testing.T) {
	server := httptest.NewUnstartedServer(issueTokens(3600))
	server.TLS = &tls.Config{ClientAuth: tls.RequireAnyClientCert, MaxVersion: tls.VersionTLS12}
	server.Config.ErrorLog = log.New(io.Discard, "", 0)
	server.StartTLS()
	defer server.Close()

	tm := newMemoryTokenManager(t, &memoryEndpoint{})
	defer func() { _ = tm.StopContext(context.Background()) }()
	tm.httpClient.Transport = server.Client().Transport
	tm.tokenURL = server.URL

	_, err := tm.GetToken(t.Context())
	require.ErrorContains(t, err, "remote error: tls:")
	require.False(t, agenterrors.Unreachable(err), "%v", err)
}

// Spec: agent-connection.md, criterion 102. A 429 that names a wait is asked
// again after it, spread over half as long again. The first four in a row do not
// climb the doubling; an endpoint that keeps refusing ends up no faster than
// the doubling's ceiling.
func TestThrottledTokenRequestsReturnSpreadAfterRetryAfter(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var retryAfter atomic.Value
		retryAfter.Store("60")
		var issue, down atomic.Bool
		tokens := issueTokens(3600)
		tm := newMemoryTokenManager(t, &memoryEndpoint{handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if issue.Load() {
				tokens.ServeHTTP(w, r)
				return
			}
			if down.Load() {
				http.Error(w, "unavailable", http.StatusServiceUnavailable)
				return
			}
			if h := retryAfter.Load().(string); h != "" {
				w.Header().Set("Retry-After", h)
			}
			http.Error(w, "slow down", http.StatusTooManyRequests)
		})})
		defer func() { _ = tm.StopContext(context.Background()) }()
		refused := func() time.Duration {
			time.Sleep(time.Until(tm.nextAttemptAt))
			_, err := tm.GetToken(t.Context())
			require.Error(t, err)
			return time.Until(tm.nextAttemptAt)
		}
		// An outage between refusals starts the count again.
		for range 4 {
			down.Store(true)
			require.LessOrEqual(t, refused(), 40*time.Second)
			down.Store(false)
			for range 4 {
				require.LessOrEqual(t, refused(), 90*time.Second)
			}
		}
		down.Store(true)
		refused()
		down.Store(false)
		for range 2 {
			for range 4 {
				wait := refused()
				require.Greater(t, wait, time.Minute, "spread after Retry-After")
				require.LessOrEqual(t, wait, 90*time.Second)
			}
			for range 8 {
				refused()
			}
			require.GreaterOrEqual(t, refused(), 225*time.Second, "a lasting refusal climbs to the ceiling")
			// A token starts over.
			time.Sleep(time.Until(tm.nextAttemptAt))
			issue.Store(true)
			_, err := tm.GetToken(t.Context())
			require.NoError(t, err)
			issue.Store(false)
			time.Sleep(2 * time.Hour) // the token expires
		}

		retryAfter.Store("300")
		require.Equal(t, 5*time.Minute, refused(), "never past 5 minutes")

		retryAfter.Store("")
		tm.renewalFailures = 0
		require.LessOrEqual(t, refused(), 5*time.Second, "no Retry-After: the doubling as before")
		require.Greater(t, refused(), 5*time.Second)
	})
}
