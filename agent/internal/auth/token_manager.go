package auth

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/logging"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/utils/background"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/agentwire"

	"golang.org/x/oauth2"
	"golang.org/x/oauth2/clientcredentials"
	"golang.org/x/sync/singleflight"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// TokenManager manages JWT tokens with automatic renewal
type TokenManager struct {
	logger       *slog.Logger
	clientID     string
	clientSecret string
	tokenURL     string
	scopes       []string

	// httpClient enforces the credential endpoint redirect policy and TLS options.
	httpClient *http.Client
	// gRPC connectivity data (for connectivity test)

	// Current token and its expiration
	currentToken    string
	expiresAt       time.Time
	renewAt         time.Time
	nextAttemptAt   time.Time
	renewalError    error
	renewalFailures int
	// throttles counts the 429s that named a wait since the last token or
	// failure to reach the endpoint.
	throttles int
	// rejectionStreak and onSustainedRejection implement
	// OnSustainedCredentialRejection; nil until armed. Guarded by mu.
	rejectionStreak      *credentialRejectionStreak
	onSustainedRejection func(reason string)
	mu                   sync.RWMutex

	// renewalCtx is the manager's lifetime: StopContext cancels it, which
	// ends the renewal loop and cancels the OAuth request in flight. The
	// constructor creates it.
	renewalCtx    context.Context
	renewalCancel context.CancelFunc

	// The loop and the renewals (the singleflight leader and the background
	// waiter) have separate lifetimes. StopContext closes the renewals'
	// admission before it waits, so neither can outlive it; a stop that timed
	// out can be repeated, each wait joins the same drain.
	loop     background.Runner
	renewals background.Group
	// refreshPending admits at most one background waiter.
	refreshPending atomic.Bool

	// Singleflight group to deduplicate concurrent renewals
	renewGroup singleflight.Group
}

// NewTokenManager creates a new token manager with automatic renewal
func NewTokenManager(logger *slog.Logger, apiCfg config.APIConfig) *TokenManager {
	tm := newTokenManager(logger, apiCfg)
	// The context is live: a failed start is impossible before any stop.
	_ = tm.startRenewal()
	return tm
}

// newTokenManager builds the whole manager, its lifetime and HTTP client
// included, without starting its renewal loop: a test can replace the HTTP
// transport first, and one that never starts the loop runs no goroutine.
func newTokenManager(logger *slog.Logger, apiCfg config.APIConfig) *TokenManager {
	baseLogger := logging.Component(logger, "token_manager")
	renewalCtx, renewalCancel := context.WithCancel(context.Background())
	tm := &TokenManager{
		logger:        baseLogger,
		clientID:      apiCfg.ClientID,
		clientSecret:  apiCfg.ClientSecret,
		tokenURL:      apiCfg.HTTPURL(apiCfg.HTTP.TokenPath),
		scopes:        agentwire.AgentScopes(),
		httpClient:    newTokenHTTPClient(),
		renewalCtx:    renewalCtx,
		renewalCancel: renewalCancel,
	}

	// An unverified API (AGENT_API_TLS_INSECURE_SKIP_VERIFY=true) is in the
	// startup warning that lists every insecure setting.
	// The TLS generation the configuration read at startup, shared with the
	// gRPC channel and the pre-flight.
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.TLSClientConfig = apiCfg.ClientTLS()
	tm.httpClient.Transport = transport
	return tm
}

// startRenewal starts automatic renewal in the background. The goroutine
// performs the initial token fetch itself, so construction stays free of
// blocking network I/O; GetToken also renews on demand if a caller needs a
// token before that first fetch completes.
//
// It returns an error, and starts nothing, once the manager is stopped.
func (tm *TokenManager) startRenewal() error {
	return tm.loop.Start(tm.renewalCtx, func(ctx context.Context) error {
		tm.startTokenRenewal(ctx)
		return nil
	})
}

// GetToken returns the current token, renewing it if necessary
func (tm *TokenManager) GetToken(ctx context.Context) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	current, usable, needsRenew := tm.renewalSnapshot()
	if usable {
		if needsRenew {
			tm.refreshInBackground() //nolint:contextcheck // the renewal runs on the manager's context, never a caller's (renewDeduped)
		}
		return current, nil
	}
	return tm.renewDeduped(ctx)
}

// Admit at most one background waiter. Both this waiter and its singleflight
// leader are drained by Stop; caller deadlines never consume a usable token's
// RPC budget while OAuth is slow.
func (tm *TokenManager) refreshInBackground() {
	tm.mu.RLock()
	coolingDown := tm.renewalError != nil && time.Now().Before(tm.nextAttemptAt)
	tm.mu.RUnlock()
	if coolingDown {
		return
	}
	if !tm.refreshPending.CompareAndSwap(false, true) {
		return
	}
	started := tm.renewals.Go(func() {
		defer tm.refreshPending.Store(false)
		_, _ = tm.renewDeduped(context.Background())
	})
	if !started { // stopped
		tm.refreshPending.Store(false)
	}
}

// renewalSnapshot is shared by callers and the singleflight leader: a caller
// delayed before joining a flight must recheck a renewal completed meanwhile.
// renewAt is what renewToken stored (renewalTime); without a stored token it
// is zero and a renewal is due.
func (tm *TokenManager) renewalSnapshot() (token string, usable, needsRenew bool) {
	tm.mu.RLock()
	defer tm.mu.RUnlock()
	now := time.Now()
	usable = tm.usableLocked(now)
	return tm.currentToken, usable, !usable || !now.Before(tm.renewAt)
}

// usableLocked is the one definition of a usable token: of a valid shape and
// not expired. GetToken, the renewal schedule and readiness (CachedToken) all
// use it, so they cannot disagree on what a valid token is. The caller holds
// tm.mu.
func (tm *TokenManager) usableLocked(now time.Time) bool {
	return tm.isValidTokenFormat(tm.currentToken) && now.Before(tm.expiresAt)
}

// RejectToken invalidates only the credential actually rejected by the peer.
// An older stream cannot invalidate a newer token, and an ordinary session
// renewal or an IAM outage must not trigger another OAuth token request.
func (tm *TokenManager) RejectToken(token string, err error) {
	if status.Code(err) != codes.Unauthenticated || agentwire.IsRenewalRequired(err) {
		return
	}
	tm.mu.Lock()
	defer tm.mu.Unlock()
	if token != "" && tm.currentToken == token {
		tm.currentToken = ""
		tm.logger.Info("API rejected cached token; next request will renew it")
	}
}

// renewDeduped funnels every renewal — on-demand (GetToken) and background
// (startTokenRenewal) — through one singleflight group, so a renewal window
// never produces two concurrent /oauth2/token requests and a slower response
// carrying an older token cannot overwrite a newer one.
//
// DoChan, not Do: singleflight is not context-aware, so with Do every follower
// blocked for as long as the LEADER took, ignoring its own deadline — a command
// result submission enters here with a 10s budget and would sit for the
// renewal's 30s on a slow Hydra. The select below lets each caller leave on
// its own ctx. (Readiness never enters here: it reads CachedToken.)
//
// The renewal itself runs detached from any single caller's ctx for the same
// reason in reverse: whichever caller happened to win the race would otherwise
// impose its deadline (or its cancellation) on everyone waiting.
func (tm *TokenManager) renewDeduped(ctx context.Context) (string, error) {
	ch := tm.renewGroup.DoChan("renew", func() (interface{}, error) { //nolint:contextcheck // detached from the first caller on purpose, see above
		if !tm.renewals.Admit() {
			return nil, context.Canceled
		}
		defer tm.renewals.Done()
		if current, _, needed := tm.renewalSnapshot(); !needed {
			return current, nil
		}
		cctx, cancel := context.WithTimeout(tm.renewalCtx, 30*time.Second)
		defer cancel()
		tm.mu.RLock()
		lastErr, next := tm.renewalError, tm.nextAttemptAt
		tm.mu.RUnlock()
		if lastErr != nil && time.Now().Before(next) {
			return nil, lastErr
		}
		token, err := tm.renewToken(cctx)
		tm.recordRenewalOutcome(err)
		return token, err
	})
	select {
	case res := <-ch:
		if res.Err != nil {
			return "", res.Err
		}
		return res.Val.(string), nil
	case <-ctx.Done():
		return "", ctx.Err()
	}
}

// errMalformedAccessToken is a token response whose access token fails
// isValidTokenFormat. It names no token text. It is the token endpoint's
// answer, not a fault of the agent: a restart cannot repair it, so the
// connection monitor counts it as remote (agent-connection.md, Error
// classification).
var errMalformedAccessToken error = remoteAnswer("token endpoint returned a malformed access token (shorter than 10 bytes or containing whitespace)")

// remoteAnswer is an error the agent derives from a peer's answer.
type remoteAnswer string

func (e remoteAnswer) Error() string { return string(e) }

// RemoteFailure marks the error as remote for errors.ExternalConnectionFailure.
func (remoteAnswer) RemoteFailure() bool { return true }

// isValidTokenFormat performs a basic sanity check on a token's shape.
//
// It must accept BOTH token strategies, because the only thing the agent ever
// does with the token is send it as a Bearer credential:
//   - JWT access tokens (3 dot-separated parts), and
//   - Ory Hydra opaque access tokens (e.g. "ory_at_…"), which are the default
//     and have NO dots.
//
// The previous implementation required exactly 3 parts, so an opaque token
// always looked "invalid". That forced GetToken to treat the cached token as
// unusable and renew on EVERY call — hammering Hydra's /oauth2/token endpoint
// until it returned rate_limit_exceeded, which then failed the initial
// ReportChanges stream creation as a non-retryable error and left it
// permanently disconnected (resources stopped updating while the agent still
// looked online via its CommandStream heartbeat). Accept any non-trivial,
// whitespace-free string; the server is the real authority on validity.
func (tm *TokenManager) isValidTokenFormat(token string) bool {
	if len(token) < 10 { // Minimum reasonable token length
		return false
	}
	// Reject obvious garbage (embedded whitespace) but accept both opaque and
	// JWT tokens.
	return !strings.ContainsAny(token, " \t\r\n")
}

// renewToken renews the token using the client credentials flow
func (tm *TokenManager) renewToken(ctx context.Context) (string, error) {
	tm.logger.Debug("Renewing authentication token")

	conf := clientcredentials.Config{
		// The Cefiro proxy supports client_secret_post; keep credentials in one
		// explicitly selected encoding, including secrets with reserved characters.
		AuthStyle:    oauth2.AuthStyleInParams,
		ClientID:     tm.clientID,
		ClientSecret: tm.clientSecret,
		TokenURL:     tm.tokenURL,
		Scopes:       tm.scopes,
	}

	// Honour api.tls.insecure_skip_verify: oauth2 uses the client stored under
	// oauth2.HTTPClient, falling back to http.DefaultClient (which always
	// verifies certificates) when unset.
	ctx = context.WithValue(ctx, oauth2.HTTPClient, tm.httpClient)

	// --- IMPROVEMENT: perform the network call BEFORE locking the mutex ---
	token, err := conf.Token(ctx)
	if err == nil && !tm.isValidTokenFormat(token.AccessToken) {
		// Storing it would clear the cooldown, and every GetToken would then
		// request a new token because the cached one is unusable.
		err = errMalformedAccessToken
	}
	if err != nil {
		err = safeTokenError(err)
		tm.logger.Error("Error renewing token", "url", tm.tokenURL, "error", err)
		return "", fmt.Errorf("error renewing token: %w", err)
	}

	// --- IMPROVEMENT: the mutex only protects writing the token data ---
	tm.mu.Lock()
	defer tm.mu.Unlock()

	tm.currentToken = token.AccessToken
	tm.expiresAt = token.Expiry
	// The client-credentials response normally carries expires_in, but if it ever
	// omits it token.Expiry is the zero time — which would make GetToken treat the
	// token as perpetually expired and re-hit Hydra on every stream (re)connect.
	// Clamp to a sane lifetime so the cache still works.
	if tm.expiresAt.IsZero() {
		tm.expiresAt = time.Now().Add(55 * time.Minute)
	}

	tm.renewAt = renewalTime(time.Now(), tm.expiresAt)

	// The API bounds each stream's authorization lifetime. Reconnecting picks
	// up this token without tearing healthy streams down on every refresh.
	tm.logger.Info("Token renewed",
		"expires_at", tm.expiresAt,
		"expires_in", time.Until(tm.expiresAt))

	return tm.currentToken, nil
}

// startTokenRenewal runs the renewal loop on ctx, the loop runner's context: it
// ends with StopContext.
//
// The loop recovers no panic: every OAuth call runs inside renewGroup.DoChan,
// whose function singleflight runs on its own goroutine and re-panics on a
// fresh one so that nothing can recover it. A StopContext that lands before
// the initial fetch needs no check here either: renewDeduped then returns
// context.Canceled without a request, and the loop ends at its first select.
//
// The loop has no backoff of its own: after a failed renewal it waits out the
// cooldown every caller shares (recordRenewalBackoffLocked), then requests
// once. A retry inside the cooldown would only meet the cached error.
func (tm *TokenManager) startTokenRenewal(ctx context.Context) {
	// Obtain the initial token immediately. Failure is non-fatal: GetToken renews
	// on demand and the loop below retries once the cooldown ends.
	initCtx, initCancel := context.WithTimeout(ctx, 30*time.Second)
	if _, err := tm.renewDeduped(initCtx); err != nil {
		tm.logger.Error("Failed to obtain initial token", "error", err)
	}
	initCancel()

	for {
		timer := time.NewTimer(tm.renewalWait())
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			tm.logger.Info("Stopping automatic token renewal")
			return
		}
		if !tm.renewalDue() {
			continue
		}
		callCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
		_, err := tm.renewDeduped(callCtx)
		cancel()
		if err != nil {
			tm.mu.RLock()
			next := tm.nextAttemptAt
			tm.mu.RUnlock()
			tm.logger.Warn("Token renewal failed; retrying when the renewal cooldown ends", "retry_at", next, "error", err)
		}
	}
}

// renewalDueAt is when the loop renews next: the token's renewal time (now
// when no usable token is cached, as after a rejection) or, after a failed
// renewal, the end of the shared cooldown, whichever is later.
func (tm *TokenManager) renewalDueAt() time.Time {
	tm.mu.RLock()
	defer tm.mu.RUnlock()
	due := tm.renewAt
	if !tm.usableLocked(time.Now()) {
		due = time.Time{}
	}
	if tm.renewalError != nil && tm.nextAttemptAt.After(due) {
		due = tm.nextAttemptAt
	}
	return due
}

func (tm *TokenManager) renewalDue() bool { return !time.Now().Before(tm.renewalDueAt()) }

// renewalWait is how long the loop sleeps before it looks again: until the
// renewal is due, but at most a minute, so a renewal time an on-demand
// renewal moved earlier is kept. A renewal already due waits a minute: the
// attempt the loop just made did not move it (its caller timed out, or a
// renewal it joined is still running), and requesting at once would spin.
func (tm *TokenManager) renewalWait() time.Duration {
	wait := time.Until(tm.renewalDueAt())
	if wait <= 0 {
		return time.Minute
	}
	return min(wait, time.Minute)
}

// StopContext cancels OAuth I/O and waits for both the renewal loop and the
// renewals (the singleflight leader and the background waiter). A caller
// timing out can wait again later and gets the same drain.
func (tm *TokenManager) StopContext(ctx context.Context) error {
	tm.renewals.Close()
	tm.renewalCancel()
	if err := errors.Join(tm.loop.Stop(ctx), tm.renewals.Wait(ctx)); err != nil {
		return fmt.Errorf("drain token manager: %w", err)
	}
	tm.httpClient.CloseIdleConnections()
	return nil
}
