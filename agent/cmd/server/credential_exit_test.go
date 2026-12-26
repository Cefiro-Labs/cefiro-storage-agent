package main

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/auth"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/utils/lifecycle"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
)

// rejectingTokenManager records the exit policy the agent arms and lets the
// test fire it as the token manager would.
type rejectingTokenManager struct {
	fakeTokenManager
	mu     sync.Mutex
	policy auth.CredentialRejectionExitPolicy
	fire   func(reason string)
}

func (m *rejectingTokenManager) OnSustainedCredentialRejection(p auth.CredentialRejectionExitPolicy, fn func(string)) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.policy, m.fire = p, fn
}

func (m *rejectingTokenManager) armed() (auth.CredentialRejectionExitPolicy, func(string)) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.policy, m.fire
}

// Spec criterion 22: a sustained credential rejection ends the process with
// exit 1 through the ordered shutdown (the run ends, Run returns, main exits
// non-zero), with the configured thresholds.
func TestSustainedCredentialRejectionExitsOneThroughOrderedShutdown(t *testing.T) {
	entryDeps := defaultMainDependencies()
	stubMainPipeline(t, entryDeps, nil)
	cfg, err := entryDeps.mainLoadConfig()
	require.NoError(t, err)
	cfg.CredentialRejectionExitCount = 7
	cfg.CredentialRejectionExitAfter = 3 * time.Minute

	tokens := &rejectingTokenManager{}
	entryDeps.mainNewTokenManager = func(*slog.Logger, config.APIConfig) auth.TokenManagerInterface { return tokens }
	var agent *Agent
	entryDeps.mainNewAgent = func(*config.Config, *slog.Logger, auth.TokenManagerInterface, *rest.Config, kubernetes.Interface) (*Agent, error) {
		agent = &Agent{config: cfg, logger: testLogger(), errorHandler: testErrorHandler(t), orchestrator: lifecycle.NewOrchestrator(testLogger())}
		return agent, nil
	}
	entryDeps.mainRunAgent = func(a *Agent, _ context.Context) error {
		policy, fire := tokens.armed()
		require.NotNil(t, fire, "the exit must be armed before the agent runs")
		assert.Equal(t, auth.CredentialRejectionExitPolicy{MinRejections: 7, MinDuration: 3 * time.Minute}, policy)
		fire("credentials rejected")
		fire("credentials rejected again")
		select {
		case <-a.serviceContext().Done():
			return a.serviceContext().Err()
		case <-time.After(5 * time.Second):
			t.Error("the run was not ended")
			return nil
		}
	}
	assert.Equal(t, 1, runMainWithDependencies(entryDeps))
	assert.Equal(t, &exitOutcome{code: exitCodeFailure, reason: exitCredentialsRejected, detail: "credentials rejected"}, agent.requestedExit())
}

// A SIGTERM-style cancellation without a failure exit still exits 0.
func TestRunMainWithoutFailureExitStillExitsZero(t *testing.T) {
	entryDeps := defaultMainDependencies()
	stubMainPipeline(t, entryDeps, context.Canceled)
	tokens := &rejectingTokenManager{}
	entryDeps.mainNewTokenManager = func(*slog.Logger, config.APIConfig) auth.TokenManagerInterface { return tokens }
	assert.Equal(t, 0, runMainWithDependencies(entryDeps))
	_, fire := tokens.armed()
	assert.NotNil(t, fire)
}

// Spec criterion 22, with the token manager main really builds
// (defaultMainDependencies): main arms its exit, so a client the token
// endpoint keeps rejecting ends the run and main exits 1 with
// credentials_rejected. The exit is part of the token manager's contract
// (auth.TokenManagerInterface), not a capability found at run time, so a
// manager or a decorator without it does not compile. The endpoint answers
// only once the run starts, after main armed the exit, so both rejections
// count. The run reads tokens as the streams do; the read after the renewal
// cooldown (under 5s) is the second request.
func TestAgentArmsCredentialRejectionExitWithRealTokenManager(t *testing.T) {
	t.Parallel()
	armed := make(chan struct{})
	var rejections atomic.Int32
	hydra := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-armed:
		case <-r.Context().Done():
			return
		}
		rejections.Add(1)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = fmt.Fprint(w, `{"error":"invalid_client"}`)
	}))
	defer hydra.Close()
	host, port, err := net.SplitHostPort(strings.TrimPrefix(hydra.URL, "http://"))
	require.NoError(t, err)
	portNumber, err := strconv.Atoi(port)
	require.NoError(t, err)

	entryDeps := defaultMainDependencies()
	realTokenManager := entryDeps.mainNewTokenManager
	stubMainPipeline(t, entryDeps, nil)
	entryDeps.mainNewTokenManager = realTokenManager
	cfg, err := entryDeps.mainLoadConfig()
	require.NoError(t, err)
	cfg.API.ClientID, cfg.API.ClientSecret = "agent", "rotated-away"
	cfg.API.Host, cfg.API.HTTP.Port, cfg.API.HTTP.TokenPath = host, portNumber, "/oauth2/token"
	cfg.CredentialRejectionExitCount = 2
	cfg.CredentialRejectionExitAfter = time.Nanosecond

	var agent *Agent
	var tokens auth.TokenManagerInterface
	entryDeps.mainNewAgent = func(_ *config.Config, _ *slog.Logger, tm auth.TokenManagerInterface, _ *rest.Config, _ kubernetes.Interface) (*Agent, error) {
		tokens = tm
		agent = &Agent{config: cfg, logger: testLogger(), errorHandler: testErrorHandler(t), orchestrator: lifecycle.NewOrchestrator(testLogger())}
		return agent, nil
	}
	entryDeps.mainRunAgent = func(a *Agent, ctx context.Context) error {
		close(armed)
		reads := time.NewTicker(50 * time.Millisecond)
		defer reads.Stop()
		giveUp := time.After(30 * time.Second)
		for {
			select {
			case <-a.serviceContext().Done():
				// The exit ends the run (requestFailureExit).
				return a.serviceContext().Err()
			case <-giveUp:
				t.Error("the rejected credentials never ended the run")
				return nil
			case <-reads.C:
				_, _ = tokens.GetToken(ctx)
			}
		}
	}
	assert.Equal(t, 1, runMainWithDependencies(entryDeps))
	exit := agent.requestedExit()
	require.NotNil(t, exit)
	assert.Equal(t, exitCredentialsRejected, exit.reason)
	assert.GreaterOrEqual(t, rejections.Load(), int32(2))
}
