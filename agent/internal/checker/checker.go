package checker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net/http"
	neturl "net/url"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"
	agentErrors "github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/errors"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/k8s"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kube"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/logging"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/agentwire"

	authorizationv1 "k8s.io/api/authorization/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// K8sClient is the Kubernetes client the Checker uses: the server version
// (k8s.ServerVersionWithin) and the access reviews (allowed).
type K8sClient interface {
	k8s.DiscoveryProvider
	AuthorizationClient
}

// TokenIssuer is the one token-manager method the Checker needs: pre-flight
// checks that a token is issued and never sends it, so it rejects none.
type TokenIssuer interface {
	GetToken(ctx context.Context) (string, error)
}

// Checker validates that the agent has correct configuration and environment to operate.
type Checker struct {
	logger       *slog.Logger
	k8sClient    K8sClient
	tokenManager TokenIssuer
	apiConfig    config.APIConfig // API configuration
	access       []kube.Access
}

// New accepts the interfaces, the API configuration and the Kubernetes access
// the agent's components declare they read with (eventbased.RequiredAccess,
// ceph.RequiredAccess), which the RBAC check reviews.
func New(logger *slog.Logger, k8sClient K8sClient, tokenManager TokenIssuer, apiConfig config.APIConfig, access ...kube.Access) *Checker {
	baseLogger := logger
	if baseLogger == nil {
		baseLogger = slog.Default()
	}
	baseLogger = logging.Component(baseLogger, "checker")
	return &Checker{
		logger:       baseLogger,
		k8sClient:    k8sClient,
		tokenManager: tokenManager,
		apiConfig:    apiConfig,
		access:       access,
	}
}

// RunAll runs all startup validations in sequence. Its caller logs each
// attempt and its outcome.
func (c *Checker) RunAll(ctx context.Context) error {
	if err := c.checkK8sConnectivity(ctx); err != nil {
		return err
	}
	if err := c.checkAPIConnectivity(ctx); err != nil {
		return err
	}
	return c.checkRbacPermissions(ctx)
}

// checkFailed names the check that failed in front of its error. The error
// keeps its chain: IsTransient classifies it by its cause (a denied review is a
// permissionDeniedError, a Kubernetes or HTTP status by its code), and the
// termination message reads "preflight_failed: checker <check>: ...".
func checkFailed(check string, err error) error {
	return fmt.Errorf("checker %s: %w", check, err)
}

// checkK8sConnectivity validates the connection to the Kubernetes API server.
func (c *Checker) checkK8sConnectivity(ctx context.Context) error {
	c.logger.Debug("Checking Kubernetes API server connectivity...")
	// Bounded so a hung/unreachable API server can't block preflight (and thus
	// startup) forever — see k8s.ServerVersionWithin for why it does not call
	// Discovery().ServerVersion(), which takes no context.
	v, err := k8s.ServerVersionWithin(ctx, c.k8sClient, 10*time.Second)
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) {
			return checkFailed("k8s_server_version", fmt.Errorf("kubernetes api check failed: %w", err))
		}
		return checkFailed("k8s_server_version", fmt.Errorf("kubernetes api check failed: could not get server version: %w", err))
	}
	// "k8s_version": "version" is a logger base attr and would collide.
	c.logger.Info("Kubernetes API check: PASSED", "k8s_version", v.GitVersion)
	return nil
}

// checkAPIConnectivity validates connectivity and authentication with the Cefiro API.
func (c *Checker) checkAPIConnectivity(ctx context.Context) error {
	c.logger.Debug("Checking API connectivity and authentication...")

	select {
	case <-ctx.Done():
		return ctx.Err()
	default:
	}

	// Check that the token is configured
	_, err := c.tokenManager.GetToken(ctx)
	if err != nil {
		return checkFailed("get_token", fmt.Errorf("api token check failed: %w", err))
	}

	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.TLSClientConfig = c.apiConfig.ClientTLS()
	defer transport.CloseIdleConnections()
	client := &http.Client{
		Timeout:       10 * time.Second,
		CheckRedirect: func(_ *http.Request, _ []*http.Request) error { return http.ErrUseLastResponse },
		Transport:     transport,
	}

	url := c.apiConfig.HTTPURL("/health")

	// Create a GET request to the health check endpoint
	req, err := http.NewRequestWithContext(ctx, "GET", url, nil)
	if err != nil {
		return checkFailed("create_request", fmt.Errorf("failed to create request: %w", err))
	}

	// Health is public. Never send credentials to it or follow redirects.
	req.Header.Set("Content-Type", "application/json")

	// Perform the request
	resp, err := client.Do(req)
	if err != nil {
		// The URL goes to the log, not into the error: the classifier's text
		// fallback reads the whole message, and a host name containing "eof"
		// or "timeout" made a certificate failure look like an outage.
		// *url.Error repeats the URL in its message, so classify its cause.
		var urlErr *neturl.Error
		if errors.As(err, &urlErr) {
			err = urlErr.Err
		}
		c.logger.Warn("API connectivity check failed", "url", url, "error", err)
		return checkFailed("api_connectivity", fmt.Errorf("api connectivity check failed: could not connect to the API health endpoint: %w", err))
	}
	defer resp.Body.Close()

	// Check the response code
	if resp.StatusCode == http.StatusUnauthorized {
		return checkFailed("api_connectivity", errors.New("api connectivity check failed: authentication failed: public health endpoint unexpectedly requires authorization"))
	}
	if resp.StatusCode != http.StatusOK {
		now := time.Now()
		return checkFailed("api_connectivity", &agentErrors.HTTPStatusError{StatusCode: resp.StatusCode, RetryAt: now.Add(agentwire.RetryAfter(resp.Header.Get("Retry-After"), now))})
	}

	c.logger.Debug("API connectivity check passed")
	return nil
}

// rbacCheckWorkers bounds concurrent SelfSubjectAccessReview POSTs during
// startup pre-flight so 100+ reviews finish in a handful of round trips
// without saturating the API server.
const rbacCheckWorkers = 20

// checkRbacPermissions reviews the access the agent's components declared
// (New). The components derive it from what they list and watch, so a
// ClusterRole trimmed below what discovery reads fails here instead of
// leaving every full scan partial: a Forbidden list does not fail a scan, it
// only suppresses its trailer and with it the API's stale cleanup. A denied
// required access stops the agent; a denied optional one (snapshots, group
// snapshots, csi.ceph.io) is logged and its scan source fails.
func (c *Checker) checkRbacPermissions(ctx context.Context) error {
	c.logger.Debug("Checking Kubernetes RBAC permissions...")
	access := mergeAccess(c.access)
	if len(access) == 0 {
		// A composition that declares nothing would pass without a review.
		return checkFailed("rbac_permission", errors.New("kubernetes rbac check failed: no Kubernetes access declared to review"))
	}

	results := c.reviewAll(ctx, access)

	// Optional denials, by what they cost ("" is the full scan's kinds).
	optionalDenied := map[string][]string{}
	denials := 0
	var canceledErr error
	for i, p := range access {
		err := results[i]
		if err == nil {
			continue
		}
		if isOptionalDenial(p, err) {
			optionalDenied[p.Degrades] = append(optionalDenied[p.Degrades], accessString(p))
			denials++
			continue
		}
		// Prefer a real denial or API error over a synthetic cancellation
		// triggered when another worker already hit a fatal review error.
		if errors.Is(err, context.Canceled) && !errors.Is(ctx.Err(), context.Canceled) {
			if canceledErr == nil {
				canceledErr = err
			}
			continue
		}
		return checkFailed("rbac_permission", fmt.Errorf("kubernetes rbac check failed: %w", err))
	}
	// Parent cancellation can stop workers before they claim a review.
	// Its untouched result slot is indistinguishable from an allowed review.
	if err := ctx.Err(); err != nil {
		return checkFailed("rbac_permission", fmt.Errorf("kubernetes rbac check failed: %w", err))
	}
	if canceledErr != nil {
		return checkFailed("rbac_permission", fmt.Errorf("kubernetes rbac check failed: %w", canceledErr))
	}

	for _, degrades := range slices.Sorted(maps.Keys(optionalDenied)) {
		cost := degrades
		if cost == "" {
			cost = "the full scan cannot list these kinds, so every scan stays partial and the API never cleans up stale rows until it is granted"
		}
		c.logger.Warn("Kubernetes RBAC check: optional access denied; "+cost, "denied", optionalDenied[degrades])
	}
	c.logger.Info("Kubernetes RBAC check: PASSED", "reviews", len(access), "optional_denied", denials)
	return nil
}

// reviewAll runs the declared access reviews with bounded concurrency and
// returns results aligned with access so callers process errors and warnings
// deterministically.
func (c *Checker) reviewAll(ctx context.Context, access []kube.Access) []error {
	results := make([]error, len(access))
	checkCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	var next atomic.Int64
	workers := min(rbacCheckWorkers, len(access))
	var wg sync.WaitGroup
	wg.Add(workers)
	for range workers {
		go func() {
			defer wg.Done()
			for {
				if checkCtx.Err() != nil {
					return
				}
				i := int(next.Add(1) - 1)
				if i >= len(access) {
					return
				}
				err := c.checkAccess(checkCtx, access[i])
				results[i] = err
				if err != nil && !isOptionalDenial(access[i], err) {
					cancel()
					return
				}
			}
		}()
	}
	wg.Wait()
	return results
}

func isOptionalDenial(p kube.Access, err error) bool {
	if !p.Optional {
		return false
	}
	var denied *permissionDeniedError
	return errors.As(err, &denied)
}

// mergeAccess drops repeated access, keeping the declaration order; access
// that one component requires and another declares optional is required.
func mergeAccess(declared []kube.Access) []kube.Access {
	index := make(map[kube.Access]int, len(declared))
	out := make([]kube.Access, 0, len(declared))
	for _, a := range declared {
		key := a
		key.Optional = false
		if i, seen := index[key]; seen {
			out[i].Optional = out[i].Optional && a.Optional
			continue
		}
		index[key] = len(out)
		out = append(out, a)
	}
	return out
}

func accessString(a kube.Access) string {
	s := a.Verb + " " + a.Resource
	if a.Subresource != "" {
		s += "/" + a.Subresource
	}
	if a.Group != "" {
		s += "." + a.Group
	}
	if a.Name != "" {
		s += "/" + a.Name
	}
	if a.Namespace != "" {
		s += " in " + a.Namespace
	}
	return s
}

// checkAccess reviews one declared access, cluster-wide or in its namespace: nil when allowed, a
// permissionDeniedError when the review answered "denied", another error when
// the review could not be performed.
func (c *Checker) checkAccess(ctx context.Context, p kube.Access) error {
	ok, reason, err := allowed(ctx, c.k8sClient, authorizationv1.ResourceAttributes{
		Verb: p.Verb, Group: p.Group, Resource: p.Resource, Subresource: p.Subresource, Name: p.Name, Namespace: p.Namespace,
	})
	if err != nil {
		return fmt.Errorf("could not perform SelfSubjectAccessReview for %s/%s/%s: %w", p.Group, p.Resource, p.Verb, err)
	}
	if !ok {
		return &permissionDeniedError{verb: p.Verb, group: p.Group, resource: p.Resource, namespace: p.Namespace, reason: reason}
	}
	c.logger.Debug("Permission check successful", "verb", p.Verb, "group", p.Group, "resource", p.Resource)
	return nil
}

// allowed asks the API server, with one SelfSubjectAccessReview, whether the
// agent may do what attrs describe; reason is the authorizer's. An error means
// the review could not be performed: each caller decides what that means (the
// pre-flight classifies it by its cause, the operator-install probe reports
// "unknown").
func allowed(ctx context.Context, client AuthorizationClient, attrs authorizationv1.ResourceAttributes) (ok bool, reason string, err error) {
	review := &authorizationv1.SelfSubjectAccessReview{Spec: authorizationv1.SelfSubjectAccessReviewSpec{ResourceAttributes: &attrs}}
	result, err := client.AuthorizationV1().SelfSubjectAccessReviews().Create(ctx, review, metav1.CreateOptions{})
	if err != nil {
		return false, "", err
	}
	s := result.Status
	if !s.Allowed && !s.Denied && s.EvaluationError != "" {
		return false, "", apierrors.NewServiceUnavailable("Kubernetes could not evaluate the access review")
	}
	return s.Allowed, s.Reason, nil
}

// permissionDeniedError is a SelfSubjectAccessReview that answered "denied".
// It is permanent whatever its reason says: the authorizer's free-text reason
// can mention a timeout or an unavailable webhook, and the classifier's text
// fallback must not read that as an outage. errors.IsTransient honours
// Permanent().
type permissionDeniedError struct {
	verb, group, resource, namespace, reason string
}

func (e *permissionDeniedError) Error() string {
	where := ""
	if e.namespace != "" {
		where = fmt.Sprintf(" in namespace '%s'", e.namespace)
	}
	return fmt.Sprintf("permission denied: missing permission to '%s' resource '%s' in group '%s'%s. Reason: %s", e.verb, e.resource, e.group, where, e.reason)
}

// Permanent marks the denial as not worth retrying.
func (e *permissionDeniedError) Permanent() bool { return true }
