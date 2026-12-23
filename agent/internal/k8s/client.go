package k8s

import (
	"fmt"
	"log/slog"
	"net/http"
	"os"

	"k8s.io/client-go/rest"
)

// Client-side rate limits for EVERY client built from this config. client-go
// defaults to QPS 5 / Burst 10 per REST client, and the agent has exactly one
// dynamic client, so every list, watch, apply, patch and delete shares a single
// 5 req/s bucket — applyConcurrency in kube.ResourceManager does not escape it,
// because the limiter's Wait() blocks each goroutine. Measured: 30 requests took
// 4.0s, i.e. a 59-document Rook bundle (~118 requests fresh, ~354 on re-apply)
// spent ~22s / ~69s purely in the client limiter before any apiserver latency.
const (
	clientQPS   = 50
	clientBurst = 100
)

// GetK8sRestConfig obtains the Kubernetes REST configuration. The agent runs
// in the cluster it monitors, so the in-cluster configuration is the only one.
func GetK8sRestConfig(logger *slog.Logger) (*rest.Config, error) {
	noticeLostConnections()
	return getK8sRestConfig(logger, rest.InClusterConfig)
}

func getK8sRestConfig(logger *slog.Logger, load func() (*rest.Config, error)) (*rest.Config, error) {
	logger.Info("Connecting to Kubernetes using in-cluster config.")
	restCfg, err := load()
	if err != nil {
		return nil, err
	}
	restCfg = rest.CopyConfig(restCfg)
	restCfg.QPS = clientQPS
	restCfg.Burst = clientBurst
	restCfg.Wrap(func(rt http.RoundTripper) http.RoundTripper { return singleAttemptWrites{next: rt} })
	restCfg.Wrap(func(rt http.RoundTripper) http.RoundTripper { return refuseRedirects{next: rt} })
	return restCfg, nil
}

// noticeLostConnections makes every client find out in 20 s, not in the
// Kubernetes libraries' 45 s, that its HTTP/2 connection to the API server is
// gone (a node or a load balancer that disappeared): a ping after 10 s without
// a frame, answered within 10 s. All requests share that connection, and a
// maintenance step has 35 s. The variables are the only way the libraries
// have, and one the operator set stays.
func noticeLostConnections() {
	for _, name := range []string{"HTTP2_READ_IDLE_TIMEOUT_SECONDS", "HTTP2_PING_TIMEOUT_SECONDS"} {
		if os.Getenv(name) == "" {
			_ = os.Setenv(name, "10")
		}
	}
}

// refuseRedirects turns a redirect answer into an error, for every client
// built from the config (typed, dynamic, discovery, and the REST client the
// kubelet proxy route sends with). client-go's http.Client follows up to ten
// redirects, and its bearer round tripper sets the agent's token on every
// request whatever the host: a 3xx from the API server, from an extension
// API server it proxies to, or from a kubelet behind the node proxy would
// hand that token to the host the Location names. The agent's own requests
// never need a redirect. 304 Not Modified is not one and passes.
type refuseRedirects struct{ next http.RoundTripper }

func (t refuseRedirects) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := t.next.RoundTrip(req)
	if err != nil || resp.StatusCode < 300 || resp.StatusCode > 399 || resp.StatusCode == http.StatusNotModified {
		return resp, err
	}
	_ = resp.Body.Close()
	return nil, fmt.Errorf("refused a redirect from the Kubernetes API (HTTP %d): the agent never follows one", resp.StatusCode)
}

// singleAttemptWrites keeps client-go from retrying a write after a server
// error. client-go retries any request whose response is a 5xx or 429 with a
// Retry-After header. A write whose first attempt got a 5xx (for example a 504
// apiserver timeout) may have committed, so a retry could answer NotFound or
// Conflict for the agent's own write, and the handler would report that as an
// explicit rejection (mutation_not_started). Dropping Retry-After from a
// write's 5xx makes that write single-attempt, so its rejection evidence comes
// from the only attempt. A 429 keeps its retry: the apiserver throttles before
// any handler runs. Reads keep every retry.
type singleAttemptWrites struct{ next http.RoundTripper }

func (t singleAttemptWrites) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := t.next.RoundTrip(req)
	if err == nil && resp.StatusCode >= http.StatusInternalServerError && !safeMethod(req.Method) && resp.Header.Get("Retry-After") != "" {
		resp.Header = resp.Header.Clone()
		resp.Header.Del("Retry-After")
	}
	return resp, err
}

func safeMethod(method string) bool {
	return method == http.MethodGet || method == http.MethodHead || method == http.MethodOptions
}
