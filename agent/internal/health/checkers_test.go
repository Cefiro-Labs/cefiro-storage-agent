package health

import (
	"context"
	"errors"
	"net"
	"net/http"
	"path/filepath"
	"runtime"
	rtmetrics "runtime/metrics"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/k8s/k8stest"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/saas"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
)

// Tests for APIHealthChecker

func TestAPIHealthChecker_CheckHealth(t *testing.T) {
	t.Run("should_return_unhealthy_with_nil_client", func(t *testing.T) {
		checker := NewAPIHealthChecker(nil)
		ctx := context.Background()

		health := checker.CheckHealth(ctx)

		assert.Equal(t, "api_connectivity", checker.GetName())
		assert.Equal(t, HealthStatusUnhealthy, health.Status)
		assert.Equal(t, "API client is not initialized", health.Message)
	})

	t.Run("should_return_unhealthy_when_client_not_connected", func(t *testing.T) {
		// A freshly allocated client has no live gRPC connection. Readiness must
		// reflect that the agent is NOT yet usable, rather than reporting healthy
		// just because the object exists.
		client := &saas.Client{}
		checker := NewAPIHealthChecker(client)
		ctx := context.Background()

		health := checker.CheckHealth(ctx)

		assert.Equal(t, "api_connectivity", checker.GetName())
		assert.Equal(t, HealthStatusUnhealthy, health.Status)
		assert.False(t, health.Details["connected"].(bool))
	})
}

// Tests for TokenManagerHealthChecker. The fakes are token statuses
// (token_snapshot_test.go): the checker takes nothing that could request a
// token.

// failingSnapshot has no cached token after an outage: the token endpoint
// did not refuse the client.
type failingSnapshot struct{}

func (failingSnapshot) CachedToken() (string, error) { return "", errors.New("token error") }
func (failingSnapshot) CredentialsRejected() bool    { return false }

func TestTokenManagerHealthChecker_CheckHealth(t *testing.T) {
	t.Run("should_return_unhealthy_with_nil_token_manager", func(t *testing.T) {
		checker := NewTokenManagerHealthChecker(nil)
		ctx := context.Background()

		health := checker.CheckHealth(ctx)

		assert.Equal(t, "token_manager", checker.GetName())
		assert.Equal(t, HealthStatusUnhealthy, health.Status)
		assert.Equal(t, "Token manager is not initialized", health.Message)
	})

	t.Run("should_return_unhealthy_when_no_cached_token", func(t *testing.T) {
		checker := NewTokenManagerHealthChecker(failingSnapshot{})

		health := checker.CheckHealth(context.Background())

		assert.Equal(t, HealthStatusUnhealthy, health.Status)
		assert.Contains(t, health.Message, "Failed to retrieve token")
		assert.Contains(t, health.Details["error"], "token error")
		assert.Equal(t, false, health.Details["credentials_rejected"], "an outage is not a rejected client")
	})

	t.Run("should_return_healthy_with_valid_token", func(t *testing.T) {
		checker := NewTokenManagerHealthChecker(snapshotTokens{})

		health := checker.CheckHealth(context.Background())

		assert.Equal(t, HealthStatusHealthy, health.Status)
		assert.Equal(t, "Token manager is healthy", health.Message)
		assert.True(t, health.Details["has_token"].(bool))
		assert.Equal(t, len("cached-valid-token"), health.Details["token_length"])
	})
}

// Tests for KubernetesHealthChecker

func TestKubernetesHealthChecker_CheckHealth(t *testing.T) {
	t.Run("should_return_unhealthy_with_nil_client", func(t *testing.T) {
		checker := NewKubernetesHealthChecker(nil)
		ctx := context.Background()

		health := checker.CheckHealth(ctx)

		assert.Equal(t, "kubernetes_connectivity", checker.GetName())
		assert.Equal(t, HealthStatusUnhealthy, health.Status)
		assert.Equal(t, "Kubernetes client is not initialized", health.Message)
	})

	t.Run("should_return_healthy_with_responsive_client", func(t *testing.T) {
		checker := NewKubernetesHealthChecker(k8stest.NewClientset(t, k8stest.ServeVersion("v1.31.2")))

		health := checker.CheckHealth(context.Background())

		assert.Equal(t, "kubernetes_connectivity", checker.GetName())
		assert.Equal(t, HealthStatusHealthy, health.Status)
		assert.Equal(t, "v1.31.2", health.Details["server_version"])
	})

	t.Run("should_return_unhealthy_when_server_version_times_out", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			// An API server that accepts the request and never answers: only the
			// request's own deadline ends it.
			checker := NewKubernetesHealthChecker(k8stest.NewClientset(t, func(_ http.ResponseWriter, r *http.Request) {
				<-r.Context().Done()
			}))

			// Short parent deadline so the internal 5s timeout is pre-empted.
			ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
			defer cancel()

			start := time.Now()
			health := checker.CheckHealth(ctx)

			assert.Equal(t, HealthStatusUnhealthy, health.Status)
			assert.Contains(t, health.Message, "timed out")
			// Returned at the deadline, not after the unresponsive API server.
			assert.Equal(t, 50*time.Millisecond, time.Since(start))
		})
	})
}

// The checker bounds the Kubernetes call itself: a parent context without a
// deadline still ends at 5 seconds.
func TestKubernetesHealthChecker_BoundsTheServerVersionCall(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		checker := NewKubernetesHealthChecker(k8stest.NewClientset(t, func(_ http.ResponseWriter, r *http.Request) {
			<-r.Context().Done()
		}))
		start := time.Now()
		health := checker.CheckHealth(context.Background())
		assert.Equal(t, HealthStatusUnhealthy, health.Status)
		assert.Contains(t, health.Message, "timed out")
		assert.Equal(t, 5*time.Second, time.Since(start))
	})
}

// Tests for MemoryHealthChecker

func TestNewMemoryHealthChecker(t *testing.T) {
	t.Run("should_create_memory_health_checker_with_correct_thresholds", func(t *testing.T) {
		warningMB := int64(100)
		criticalMB := int64(200)

		checker := NewMemoryHealthChecker(warningMB, criticalMB)

		assert.NotNil(t, checker)
		assert.Equal(t, "memory_usage", checker.name)
		assert.Equal(t, warningMB*1024*1024, checker.warningThreshold)
		assert.Equal(t, criticalMB*1024*1024, checker.criticalThreshold)
	})
}

// The Go heap figures come from runtime/metrics (no stop-the-world per
// health tick); every metric name exists in this runtime and is read.
func TestMemoryHealthCheckerReadsRuntimeMetrics(t *testing.T) {
	supported := map[string]bool{}
	for _, d := range rtmetrics.All() {
		supported[d.Name] = d.Kind == rtmetrics.KindUint64
	}
	for _, name := range goHeapMetrics {
		assert.True(t, supported[name], "unsupported or non-uint64 runtime metric %s", name)
	}
	runtime.GC()
	heap := readGoHeap()
	assert.Positive(t, heap.allocBytes)
	assert.Positive(t, heap.objects)
	assert.Positive(t, heap.gcCycles)
}

func TestMemoryHealthChecker_CheckHealth(t *testing.T) {
	t.Run("should_return_healthy_with_low_memory_usage", func(t *testing.T) {
		// Create checker with very high thresholds so current usage will be low
		checker := NewMemoryHealthChecker(10000, 20000) // 10GB, 20GB
		ctx := context.Background()

		health := checker.CheckHealth(ctx)

		assert.Equal(t, "memory_usage", checker.GetName())
		assert.Equal(t, HealthStatusHealthy, health.Status)
		assert.Equal(t, "Memory usage is within normal limits", health.Message)
		assert.Contains(t, health.Details, "current_usage_mb")
		assert.Contains(t, health.Details, "warning_threshold_mb")
		assert.Contains(t, health.Details, "critical_threshold_mb")
		assert.Contains(t, health.Details, "heap_objects")
		assert.Contains(t, health.Details, "gc_cycles")
	})

	t.Run("should_return_degraded_with_critical_memory_usage", func(t *testing.T) {
		// Above the critical threshold memory pressure still only degrades.
		checker := NewMemoryHealthChecker(0, 0) // 0MB thresholds
		ctx := context.Background()

		health := checker.CheckHealth(ctx)

		assert.Equal(t, "memory_usage", checker.GetName())
		assert.Equal(t, HealthStatusDegraded, health.Status, "memory pressure never makes the agent unhealthy")
		assert.Equal(t, "Memory usage is critically high", health.Message)
	})
}

// Tests for GoroutineHealthChecker

func TestGoroutineHealthChecker_CheckHealth(t *testing.T) {
	// The live count moves while a test runs, so the checker reads a fixed one.
	at := func(count int) *GoroutineHealthChecker {
		checker := NewGoroutineHealthChecker(100, 200)
		checker.count = func() int { return count }
		return checker
	}
	for _, tc := range []struct {
		count   int
		status  HealthStatus
		message string
	}{
		{100, HealthStatusHealthy, "Goroutine count is within normal limits"},
		{101, HealthStatusDegraded, "Goroutine count is elevated"},
		{200, HealthStatusDegraded, "Goroutine count is elevated"},
		{201, HealthStatusDegraded, "Goroutine count is critically high"},
	} {
		health := at(tc.count).CheckHealth(context.Background())
		assert.Equal(t, tc.status, health.Status, "count %d", tc.count)
		assert.Equal(t, tc.message, health.Message, "count %d", tc.count)
		assert.Equal(t, tc.count, health.Details["current_count"])
		assert.Equal(t, 100, health.Details["warning_threshold"])
		assert.Equal(t, 200, health.Details["critical_threshold"])
	}
	// The default reads the live runtime count.
	live := NewGoroutineHealthChecker(1_000_000, 2_000_000).CheckHealth(context.Background())
	assert.Equal(t, HealthStatusHealthy, live.Status)
	assert.Positive(t, live.Details["current_count"])
}

func TestCgroupMemoryUsage_V1(t *testing.T) {
	t.Parallel()
	paths := fixtureCgroupFiles(t.TempDir())
	requireWrite(t, paths.usageInBytesV1, "8000\n")
	requireWrite(t, paths.memoryStatV1, "total_inactive_file 2000\n")

	assert.Equal(t, int64(6000), cgroupMemoryUsage(paths))
}

func TestCgroupMemoryUsage_V2SubtractsInactiveFile(t *testing.T) {
	t.Parallel()
	paths := fixtureCgroupFiles(t.TempDir())
	requireWrite(t, paths.memoryCurrentV2, "8000\n")
	requireWrite(t, paths.memoryStatV2, "anon 100\ninactive_file 2000\n")
	assert.Equal(t, int64(6000), cgroupMemoryUsage(paths))
}

// Without a cgroup the Go heap decides the status.
func TestMemoryHealthChecker_FallsBackToTheGoHeapWithoutCgroup(t *testing.T) {
	t.Parallel()
	checker := NewMemoryHealthChecker(0, 1_000_000)
	checker.cgroup = fixtureCgroupFiles(t.TempDir())
	health := checker.CheckHealth(context.Background())
	assert.Equal(t, HealthStatusDegraded, health.Status)
	assert.Equal(t, "Memory usage is elevated", health.Message)
	assert.Equal(t, health.Details["current_usage_mb"], health.Details["go_heap_alloc_mb"])
}

func TestMemoryHealthChecker_DegradedFromCgroupUsage(t *testing.T) {
	t.Parallel()
	paths := fixtureCgroupFiles(t.TempDir())
	requireWrite(t, paths.memoryCurrentV2, "1572864\n") // 1.5 MiB
	requireWrite(t, paths.memoryStatV2, "inactive_file 0\n")

	checker := NewMemoryHealthChecker(1, 3) // warn 1MB, critical 3MB
	checker.cgroup = paths
	health := checker.CheckHealth(context.Background())

	assert.Equal(t, HealthStatusDegraded, health.Status)
	assert.Equal(t, "Memory usage is elevated", health.Message)
}

// saasTestTokens is the token source of a test connection; the health check
// issues no RPC.
type saasTestTokens struct{}

func (saasTestTokens) GetToken(context.Context) (string, error) { return "test-token", nil }
func (saasTestTokens) RejectToken(string, error)                {}

func TestAPIHealthChecker_Connected(t *testing.T) {
	lis := bufconn.Listen(1024 * 1024)
	srv := grpc.NewServer()
	go func() { _ = srv.Serve(lis) }()
	defer srv.Stop()

	client, err := saas.Dial("bufnet", false, nil, saasTestTokens{},
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return lis.Dial() }),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	require.NoError(t, err)
	defer client.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	require.NoError(t, client.WaitForReady(ctx))

	checker := NewAPIHealthChecker(client)
	health := checker.CheckHealth(context.Background())

	assert.Equal(t, HealthStatusHealthy, health.Status)
	assert.True(t, health.Details["connected"].(bool))
}

func fixtureCgroupFiles(dir string) cgroupFiles {
	return cgroupFiles{
		memoryCurrentV2: filepath.Join(dir, "memory.current"),
		memoryStatV2:    filepath.Join(dir, "memory.stat"),
		usageInBytesV1:  filepath.Join(dir, "memory.usage_in_bytes"),
		memoryStatV1:    filepath.Join(dir, "memory.stat.v1"),
	}
}

type panicChecker struct{}

func (p *panicChecker) CheckHealth(ctx context.Context) ComponentHealth {
	panic("checker panic")
}

func (p *panicChecker) GetName() string { return "panic-checker" }
