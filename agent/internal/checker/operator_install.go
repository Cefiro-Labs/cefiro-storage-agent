package checker

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/logging"

	authorizationv1 "k8s.io/api/authorization/v1"
	authorizationv1client "k8s.io/client-go/kubernetes/typed/authorization/v1"
)

const (
	// operatorInstallProbeTTL bounds how stale a definite (allowed/denied)
	// answer may be: a chart upgrade that flips rbac.operatorInstall.enabled
	// shows up within this window without restarting the agent.
	operatorInstallProbeTTL = 5 * time.Minute
	// operatorInstallProbeErrorTTL retries an unknown answer sooner; an
	// unreachable API server is not evidence that RBAC is missing.
	operatorInstallProbeErrorTTL = 30 * time.Second
	// operatorInstallProbeTimeout bounds one probe (all reviews) so a
	// capabilities request never waits on a hung API server for long.
	operatorInstallProbeTimeout = 5 * time.Second
)

// operatorInstallPermission is one access the operator-install bundle needs.
type operatorInstallPermission struct{ verb, group, resource string }

// operatorInstallPermissions mirrors the cefiro-storage-agent chart's optional
// operator-install ClusterRole (rbac.operatorInstall.enabled): the Rook and
// ceph-csi bundles create a Namespace, CRDs and cluster RBAC granting
// permissions the agent does not hold itself (escalate + bind).
var operatorInstallPermissions = []operatorInstallPermission{
	{"create", "apiextensions.k8s.io", "customresourcedefinitions"},
	{"create", "", "namespaces"},
	{"bind", "rbac.authorization.k8s.io", "clusterroles"},
	{"escalate", "rbac.authorization.k8s.io", "clusterroles"},
	{"create", "rbac.authorization.k8s.io", "clusterrolebindings"},
	// The base role grants Deployment patch/delete only; creating the operator
	// Deployments belongs to the operator-install role.
	{"create", "apps", "deployments"},
}

// AuthorizationClient is the subset of the Kubernetes client the probe uses.
type AuthorizationClient interface {
	AuthorizationV1() authorizationv1client.AuthorizationV1Interface
}

// OperatorInstallProbe reports, via SelfSubjectAccessReviews, whether the
// agent's ServiceAccount definitely lacks the RBAC to install or upgrade the
// Rook/ceph-csi operator bundles. The answer is cached; errors yield "unknown",
// which callers must treat as "not missing" (backward-compatible default).
//
// The reviews (up to operatorInstallProbeTimeout) never run under the mutex:
// at most one refresh is in flight, a caller with a cached answer gets it at
// once while a stale one is refreshed in the background, and only a caller
// with no answer yet waits for the first probe.
type OperatorInstallProbe struct {
	client AuthorizationClient
	logger *slog.Logger
	now    func() time.Time

	mu        sync.Mutex
	checked   bool
	expiresAt time.Time
	missing   bool
	// refreshing is closed when the in-flight refresh finishes; nil when none.
	refreshing chan struct{}
}

// NewOperatorInstallProbe builds a probe; the agent warms it at startup.
func NewOperatorInstallProbe(logger *slog.Logger, client AuthorizationClient) *OperatorInstallProbe {
	if logger == nil {
		logger = slog.Default()
	}
	return &OperatorInstallProbe{client: client, logger: logging.Component(logger, "operator_install_probe"), now: time.Now}
}

// Warm starts a refresh of the reviews regardless of the cache, unless one is
// already in flight, and returns at once: the agent warms the probe at startup
// so the first capabilities request finds an answer. The refresh is bounded by
// operatorInstallProbeTimeout.
func (p *OperatorInstallProbe) Warm(ctx context.Context) {
	if p == nil || p.client == nil {
		return
	}
	p.mu.Lock()
	p.startRefreshLocked(ctx)
	p.mu.Unlock()
}

// OperatorInstallRBACMissing returns true only when at least one review was
// definitively denied. A stale answer is served while a refresh runs in the
// background; without any answer yet the caller waits for the first probe,
// and gets false ("unknown") if its context ends first.
func (p *OperatorInstallProbe) OperatorInstallRBACMissing(ctx context.Context) bool {
	if p == nil || p.client == nil {
		return false
	}
	p.mu.Lock()
	if p.checked {
		missing := p.missing
		if !p.now().Before(p.expiresAt) {
			p.startRefreshLocked(ctx)
		}
		p.mu.Unlock()
		return missing
	}
	done := p.startRefreshLocked(ctx)
	p.mu.Unlock()
	select {
	case <-done:
	case <-ctx.Done():
	}
	// A caller that gave up gets "unknown" even if the refresh also finished:
	// select picks at random among ready cases, so check ctx explicitly.
	if ctx.Err() != nil {
		return false
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.missing
}

// startRefreshLocked starts a refresh unless one is in flight and returns the
// channel closed when it finishes. p.mu must be held. The refresh outlives
// the caller's cancellation (operatorInstallProbeTimeout bounds it), so one
// caller giving up does not discard the answer the others wait for.
func (p *OperatorInstallProbe) startRefreshLocked(ctx context.Context) chan struct{} {
	if p.refreshing != nil {
		return p.refreshing
	}
	done := make(chan struct{})
	p.refreshing = done
	go func() {
		defer close(done)
		missing, denied, probeErr := p.review(context.WithoutCancel(ctx))
		p.mu.Lock()
		p.refreshing = nil
		p.checked = true
		p.missing = missing
		p.expiresAt = p.now().Add(operatorInstallProbeTTL)
		unknown := probeErr != nil && !missing
		if unknown {
			p.expiresAt = p.now().Add(operatorInstallProbeErrorTTL)
		}
		p.mu.Unlock()
		switch {
		case unknown:
			p.logger.Warn("Operator-install RBAC probe failed; not reporting it as missing", "error", probeErr)
		case missing:
			p.logger.Info("Operator installation from Cefiro is unavailable: agent RBAC lacks the operator-install permissions (rbac.operatorInstall.enabled=false?)", "denied", denied)
		default:
			p.logger.Debug("Operator-install RBAC probe passed")
		}
	}()
	return done
}

// review runs the access reviews concurrently without holding the mutex. One
// definite denial is enough; errors alone mean "unknown", which must not be
// reported as missing.
func (p *OperatorInstallProbe) review(parent context.Context) (missing bool, denied []string, probeErr error) {
	ctx, cancel := context.WithTimeout(parent, operatorInstallProbeTimeout)
	defer cancel()
	type reviewResult struct {
		ok  bool
		err error
	}
	results := make([]reviewResult, len(operatorInstallPermissions))
	var wg sync.WaitGroup
	wg.Add(len(operatorInstallPermissions))
	for i, perm := range operatorInstallPermissions {
		go func(idx int, perm operatorInstallPermission) {
			defer wg.Done()
			ok, _, err := allowed(ctx, p.client, authorizationv1.ResourceAttributes{
				Verb: perm.verb, Group: perm.group, Resource: perm.resource,
			})
			results[idx] = reviewResult{ok: ok, err: err}
		}(i, perm)
	}
	wg.Wait()
	for i, perm := range operatorInstallPermissions {
		r := results[i]
		if r.err != nil {
			probeErr = r.err
			continue
		}
		if !r.ok {
			denied = append(denied, perm.verb+" "+perm.resource)
		}
	}
	return len(denied) > 0, denied, probeErr
}
