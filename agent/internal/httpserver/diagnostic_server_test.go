package httpserver

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/cephcontract"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/health"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metrics"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/monitoring"
	"github.com/prometheus/client_golang/prometheus"
)

// Helper functions to create real services with minimal configuration for testing
func createTestMetricsCollector() *metrics.Collector {
	collector, err := metrics.NewCollector(prometheus.NewRegistry())
	if err != nil {
		panic(err)
	}
	return collector
}

func createTestHealthService() *health.HealthService {
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
	collector := createTestMetricsCollector()
	cfg := config.HealthCheckConfig{
		Interval:                   time.Second,
		Timeout:                    5 * time.Second,
		MemoryWarningThresholdMB:   512,
		MemoryCriticalThresholdMB:  1024,
		GoroutineWarningThreshold:  100,
		GoroutineCriticalThreshold: 200,
	}
	return health.NewHealthService(logger, collector, "test-version", cfg)
}

// testOptions gives the server every dependency NewAgent passes: a health
// service (not running), a system monitor and Ceph sources. Tests replace
// what they exercise.
func testOptions() DiagnosticOptions {
	return DiagnosticOptions{
		Address:        ":0",
		Version:        "test-version",
		Health:         createTestHealthService(),
		System:         monitoring.NewSystemMonitor(),
		CephNamespaces: namespaceSourceFunc(func() []string { return []string{"rook-ceph"} }),
		CephSnapshots: snapshotSourceFunc(func(_ context.Context, ns string) (cephcontract.CephStateSnapshot, error) {
			return cephcontract.CephStateSnapshot{Namespace: ns}, nil
		}),
	}
}

func newTestServer(opts DiagnosticOptions) *DiagnosticServer {
	return NewDiagnosticServer(quietLogger(), opts)
}

func TestNewDiagnosticServer(t *testing.T) {
	opts := testOptions()
	opts.Address = ":8080"
	server := newTestServer(opts)

	assert.Equal(t, ":8080", server.server.Addr)
	assert.Equal(t, 15*time.Second, server.server.ReadTimeout)
	assert.Equal(t, 15*time.Second, server.server.WriteTimeout)
	assert.Equal(t, 60*time.Second, server.server.IdleTimeout)
	// The server owns the agent's limiter: 10 per second, burst 20.
	assert.Equal(t, map[string]interface{}{"requests_per_second": 10, "burst_size": 20}, server.rateLimiter.GetStats()["config"])
}

func TestDiagnosticServer_RootHandler(t *testing.T) {
	endpoints := func(expose bool) map[string]interface{} {
		opts := testOptions()
		opts.ExposeSensitive = expose
		w := httptest.NewRecorder()
		newTestServer(opts).rootHandler()(w, httptest.NewRequest("GET", "/", nil))
		require.Equal(t, http.StatusOK, w.Code)
		require.Equal(t, "application/json", w.Header().Get("Content-Type"))
		var response map[string]interface{}
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &response))
		assert.Equal(t, "Cefiro Storage Agent Diagnostic Server", response["message"])
		listed, ok := response["endpoints"].(map[string]interface{})
		require.True(t, ok)
		return listed
	}

	gated := []string{"/health/details", "/ceph/namespaces", "/ceph/{ns}/snapshot"}
	// ExposeSensitive defaults to false, so the gated routes 404. Advertising
	// them here would contradict the real surface and leak the agent's internals
	// on an unauthenticated listener.
	off := endpoints(false)
	for _, open := range []string{"/health", "/metrics", "/system/stats"} {
		assert.Contains(t, off, open)
	}
	for _, route := range gated {
		assert.NotContains(t, off, route, "gated route must not be advertised while disabled")
	}
	// ...and they must appear once enabled, or the page under-reports.
	on := endpoints(true)
	for _, route := range gated {
		assert.Contains(t, on, route)
	}

	w404 := httptest.NewRecorder()
	newTestServer(testOptions()).rootHandler()(w404, httptest.NewRequest("GET", "/nonexistent", nil))
	assert.Equal(t, http.StatusNotFound, w404.Code)
}

func TestDiagnosticServer_HealthEndpoints(t *testing.T) {
	synctest.Test(t, testDiagnosticServerHealthEndpoints)
}

func testDiagnosticServerHealthEndpoints(t *testing.T) {
	serve := func(status health.HealthStatus) *http.ServeMux {
		opts := testOptions()
		startHealthFixture(t, opts.Health, status)
		mux := http.NewServeMux()
		newTestServer(opts).setupRoutes(mux)
		return mux
	}
	get := func(mux *http.ServeMux, path string) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, httptest.NewRequest("GET", path, nil))
		return w
	}

	healthy := serve(health.HealthStatusHealthy)
	w := get(healthy, "/health")
	assert.Equal(t, http.StatusOK, w.Code)
	assert.NotEmpty(t, w.Body.String())
	w = get(healthy, "/health/ready")
	assert.Equal(t, http.StatusOK, w.Code)
	assert.Equal(t, "Ready", w.Body.String())
	w = get(healthy, "/health/live")
	assert.Equal(t, http.StatusOK, w.Code)
	assert.Equal(t, "OK", w.Body.String())

	unhealthy := serve(health.HealthStatusUnhealthy)
	w = get(unhealthy, "/health")
	assert.Equal(t, http.StatusServiceUnavailable, w.Code)
	assert.NotEmpty(t, w.Body.String())
	w = get(unhealthy, "/health/ready")
	assert.Equal(t, http.StatusServiceUnavailable, w.Code)
	assert.Equal(t, "Not Ready", w.Body.String())
}

// /metrics on this port only points at the metrics listener, and names no
// route that is not served.
func TestDiagnosticServer_MetricsHandlers(t *testing.T) {
	w := httptest.NewRecorder()
	newTestServer(testOptions()).metricsHandler()(w, httptest.NewRequest("GET", "/metrics", nil))

	assert.Equal(t, http.StatusOK, w.Code)
	assert.Equal(t, "text/plain", w.Header().Get("Content-Type"))
	assert.Contains(t, w.Body.String(), "metrics listener")
	assert.NotContains(t, w.Body.String(), "/metrics/stats")
}

func TestDiagnosticServer_SystemStatsHandler(t *testing.T) {
	w := httptest.NewRecorder()
	newTestServer(testOptions()).systemStatsHandler()(w, httptest.NewRequest("GET", "/system/stats", nil))

	assert.Equal(t, http.StatusOK, w.Code)
	assert.Equal(t, "application/json", w.Header().Get("Content-Type"))

	var stats map[string]interface{}
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &stats))
	keys := make([]string, 0, len(stats))
	for key := range stats {
		keys = append(keys, key)
	}
	assert.ElementsMatch(t, []string{"timestamp", "goroutines", "memory", "gc"}, keys, "the runtime figures and nothing else")

	goroutines, ok := stats["goroutines"].(float64)
	require.True(t, ok)
	assert.Greater(t, goroutines, float64(0))

	memory, ok := stats["memory"].(map[string]interface{})
	require.True(t, ok)
	assert.Contains(t, memory, "heap_alloc_mb")
}

func TestDiagnosticServer_RateLimitStatsHandler(t *testing.T) {
	server := newTestServer(testOptions())
	server.rateLimiter.Allow("diag:198.51.100.1")

	w := httptest.NewRecorder()
	server.rateLimitStatsHandler()(w, httptest.NewRequest("GET", "/ratelimit/stats", nil))
	assert.Equal(t, http.StatusOK, w.Code)
	assert.Equal(t, "application/json", w.Header().Get("Content-Type"))

	var response map[string]interface{}
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &response))
	assert.Contains(t, response, "timestamp")
	assert.Equal(t, map[string]interface{}{
		"active_limiters": float64(1),
		"config":          map[string]interface{}{"requests_per_second": float64(10), "burst_size": float64(20)},
	}, response["rate_limiter"])
}

// /info is the agent's name and version, nothing else.
func TestDiagnosticServer_InfoHandler(t *testing.T) {
	w := httptest.NewRecorder()
	newTestServer(testOptions()).infoHandler()(w, httptest.NewRequest("GET", "/info", nil))

	assert.Equal(t, http.StatusOK, w.Code)
	assert.Equal(t, "application/json", w.Header().Get("Content-Type"))

	var response map[string]interface{}
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &response))
	assert.Contains(t, response, "timestamp")
	delete(response, "timestamp")
	assert.Equal(t, map[string]interface{}{
		"agent": map[string]interface{}{"name": "Cefiro Storage Agent", "version": "test-version"},
	}, response)
}

func TestDiagnosticServer_RespondJSON(t *testing.T) {
	server := newTestServer(testOptions())

	w := httptest.NewRecorder()
	server.respondJSON(w, map[string]interface{}{"test": "value", "count": 42})
	assert.Equal(t, http.StatusOK, w.Code)
	assert.Equal(t, "application/json", w.Header().Get("Content-Type"))
	var response map[string]interface{}
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &response))
	assert.Equal(t, "value", response["test"])
	assert.Equal(t, float64(42), response["count"])

	// A channel cannot be marshaled.
	w2 := httptest.NewRecorder()
	server.respondJSON(w2, make(chan int))
	assert.Equal(t, http.StatusInternalServerError, w2.Code)
}

func TestDiagnosticServer_CephNamespaces(t *testing.T) {
	opts := testOptions()
	opts.ExposeSensitive = true
	mux := http.NewServeMux()
	newTestServer(opts).setupRoutes(mux)

	w := httptest.NewRecorder()
	mux.ServeHTTP(w, httptest.NewRequest("GET", "/ceph/namespaces", nil))
	assert.Equal(t, http.StatusOK, w.Code)

	var resp map[string]any
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &resp))
	assert.Equal(t, []any{"rook-ceph"}, resp["namespaces"])
	assert.Equal(t, float64(1), resp["count"])
}

func TestDiagnosticServer_CephSnapshot_AnswersTheCollectedSnapshot(t *testing.T) {
	opts := testOptions()
	opts.ExposeSensitive = true
	mux := http.NewServeMux()
	newTestServer(opts).setupRoutes(mux)

	w := httptest.NewRecorder()
	mux.ServeHTTP(w, httptest.NewRequest("GET", "/ceph/rook-ceph/snapshot", nil))
	assert.Equal(t, http.StatusOK, w.Code)
	assert.Equal(t, "application/json", w.Header().Get("Content-Type"))
	var snap cephcontract.CephStateSnapshot
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &snap))
	assert.Equal(t, "rook-ceph", snap.Namespace)
}

func TestDiagnosticServer_CephSnapshot_NoConnInfo_BadGateway(t *testing.T) {
	opts := testOptions()
	opts.ExposeSensitive = true
	opts.CephSnapshots = snapshotSourceFunc(func(context.Context, string) (cephcontract.CephStateSnapshot, error) {
		return cephcontract.CephStateSnapshot{}, fmt.Errorf("connection material unavailable")
	})
	mux := http.NewServeMux()
	newTestServer(opts).setupRoutes(mux)

	w := httptest.NewRecorder()
	mux.ServeHTTP(w, httptest.NewRequest("GET", "/ceph/unknownns/snapshot", nil))
	assert.Equal(t, http.StatusBadGateway, w.Code)
	assert.True(t, strings.Contains(w.Body.String(), "error collecting Ceph state"))
}

// TestDiagnosticServer_SensitiveRoutesGatedByDefault pins the secure default:
// without explicit opt-in, the sensitive routes must 404 before reading
// anything (the server has no auth and listens on the pod IP).
func TestDiagnosticServer_SensitiveRoutesGatedByDefault(t *testing.T) {
	opts := testOptions()
	opts.CephNamespaces = namespaceSourceFunc(func() []string {
		t.Error("gated diagnostic must not read namespaces")
		return nil
	})
	opts.CephSnapshots = snapshotSourceFunc(func(context.Context, string) (cephcontract.CephStateSnapshot, error) {
		t.Error("gated diagnostic must not collect Ceph state")
		return cephcontract.CephStateSnapshot{}, nil
	})
	mux := http.NewServeMux()
	newTestServer(opts).setupRoutes(mux)

	for _, route := range []string{"/health/details", "/ceph/namespaces", "/ceph/testns/snapshot"} {
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, httptest.NewRequest("GET", route, nil))
		assert.Equal(t, http.StatusNotFound, w.Code, "Route %s must be gated by default", route)
	}
}

// Exercise the same health aggregation as production using a deterministic checker.
type fixedHealthChecker struct{ status health.HealthStatus }

func (c fixedHealthChecker) GetName() string { return "fixture" }
func (c fixedHealthChecker) CheckHealth(context.Context) health.ComponentHealth {
	return health.ComponentHealth{Name: c.GetName(), Status: c.status}
}

// startHealthFixture runs inside a synctest bubble: synctest.Wait returns once
// the health loop's first check has run and the loop waits for its ticker.
func startHealthFixture(t *testing.T, svc *health.HealthService, status health.HealthStatus) {
	t.Helper()
	svc.RegisterChecker(fixedHealthChecker{status: status})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- svc.Run(ctx) }()
	t.Cleanup(func() { cancel(); <-done })
	synctest.Wait()
	require.Equal(t, status, svc.GetOverallHealth().Status)
}

type namespaceSourceFunc func() []string

func (f namespaceSourceFunc) Namespaces() []string { return f() }

// The server's own limiter: a client gets its burst of 20, then 429. The fake
// clock stands still, so no token refills.
func TestDiagnosticServer_RateLimited_Exceeded(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		server := newTestServer(testOptions())
		handler := server.rateLimited(server.infoHandler())

		req := httptest.NewRequest("GET", "/info", nil)
		req.RemoteAddr = "198.51.100.9:9999"
		for i := range 20 {
			w := httptest.NewRecorder()
			handler(w, req)
			require.Equal(t, http.StatusOK, w.Code, "request %d of the burst", i)
		}
		w := httptest.NewRecorder()
		handler(w, req)
		assert.Equal(t, http.StatusTooManyRequests, w.Code)
		assert.Contains(t, w.Body.String(), "rate limit exceeded")
	})
}

func TestDiagnosticServer_Start_ListenError(t *testing.T) {
	occupy, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer occupy.Close()

	opts := testOptions()
	opts.Address = occupy.Addr().String()
	err = newTestServer(opts).Start()
	require.Error(t, err)
	assert.Contains(t, err.Error(), "diagnostic server listen")
}

// A Serve failure after a successful bind is logged, not swallowed.
func TestDiagnosticServer_Start_ServeError(t *testing.T) {
	t.Parallel()
	var logs syncBuffer
	server := NewDiagnosticServer(slog.New(slog.NewTextHandler(&logs, nil)), testOptions())
	accepted := make(chan struct{})
	server.listen = func(network, address string) (net.Listener, error) {
		return &acceptFailListener{addr: &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 0}, accepted: accepted}, nil
	}
	require.NoError(t, server.Start())
	select {
	case <-accepted:
	case <-time.After(time.Second):
		t.Fatal("server did not accept from its listener")
	}
	// Accept has failed but Serve may not have returned yet. A Stop in that gap
	// makes Serve report ErrServerClosed instead of the accept error, which is
	// rightly not logged: wait for the line before stopping.
	require.Eventually(t, func() bool { return strings.Contains(logs.String(), "diagnostic server error") },
		5*time.Second, 5*time.Millisecond, "the Serve failure was never logged")
	require.NoError(t, server.Stop(context.Background()))
	assert.Contains(t, logs.String(), "accept failed")
}

// syncBuffer is a log sink the serve goroutine and the test share.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

type acceptFailListener struct {
	addr     net.Addr
	accepted chan struct{}
}

func (a *acceptFailListener) Accept() (net.Conn, error) {
	close(a.accepted)
	return nil, errors.New("accept failed")
}

func (a *acceptFailListener) Close() error { return nil }

func (a *acceptFailListener) Addr() net.Addr { return a.addr }

type snapshotSourceFunc func(context.Context, string) (cephcontract.CephStateSnapshot, error)

func (f snapshotSourceFunc) Collect(ctx context.Context, namespace string) (cephcontract.CephStateSnapshot, error) {
	return f(ctx, namespace)
}
