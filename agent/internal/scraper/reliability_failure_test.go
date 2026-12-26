package scraper

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/prometheus/prometheus/discovery"
	"github.com/prometheus/prometheus/discovery/targetgroup"
	"github.com/prometheus/prometheus/scrape"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metrics/metricstest"
)

// Kubelet spec criterion 54. Either loop of a running scraper (Prometheus'
// scrape manager or its service discovery) that stops on its own, by
// returning or by panicking, ends Run and leaves HealthError naming the
// failure, so the owner stops reporting the scraper healthy. A panic is
// recovered (unrecovered, it would crash the agent) and counted once in
// cefiro_storage_agent_panics_total (agent-metrics.md criterion 10); a returned error
// is not counted.
func TestScraperLoopFailureDegradesReadiness(t *testing.T) {
	for _, loop := range []string{"scrape", "discovery"} {
		for _, panics := range []bool{false, true} {
			t.Run(loop+"/"+map[bool]string{false: "error", true: "panic"}[panics], func(t *testing.T) {
				reader := panicReader(t)
				failure := "failed " + loop + " loop"
				fail := func() error {
					if panics {
						panic(failure)
					}
					return errors.New(failure)
				}
				deps := defaultManagerDependencies()
				if loop == "scrape" {
					deps.scrapeManagerRunFn = func(*scrape.Manager, <-chan map[string][]*targetgroup.Group) error { return fail() }
				} else {
					deps.discoveryManagerRunFn = func(*discovery.Manager) error { return fail() }
				}
				manager := newManagerWithDependencies(slog.New(slog.NewTextHandler(io.Discard, nil)), deps)
				t.Cleanup(func() { assert.NoError(t, manager.StopContext(context.Background())) })
				done := make(chan struct{})
				go func() { manager.Run(context.Background()); close(done) }()
				select {
				case <-done:
				case <-time.After(2 * time.Second):
					t.Fatalf("failed %s loop left owner waiting as healthy", loop)
				}
				require.ErrorContains(t, manager.HealthError(), failure)
				want := int64(0)
				if panics {
					want = 1
				}
				assert.Equal(t, want, panicsCounted(t, reader, "scraper", loop))
			})
		}
	}
}

// panicReader watches cefiro_storage_agent_panics_total, the family metrics.CountPanic
// adds to; panicsCounted reads what a test added to one of its series.
func panicReader(t *testing.T) *metricstest.Delta {
	t.Helper()
	return metricstest.Default(t).Watch("cefiro_storage_agent_panics_total")
}

// panicsCounted reads cefiro_storage_agent_panics_total{component,operation}.
func panicsCounted(_ *testing.T, panics *metricstest.Delta, component, operation string) int64 {
	return int64(panics.Added("component", component, "operation", operation))
}

// Kubelet spec criterion 53: a scraper running both loops is healthy with no
// jobs (before its first configuration); one never run, or cancelled, is not.
func TestRunningScraperWithNoTargetsIsNotAFailedScraper(t *testing.T) {
	manager := NewManager(slog.New(slog.NewTextHandler(io.Discard, nil)))
	require.Error(t, manager.HealthError())
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	defer func() { _ = manager.StopContext(context.Background()) }()
	go manager.Run(ctx)
	require.Eventually(t, func() bool { return manager.HealthError() == nil }, 2*time.Second, time.Millisecond)
	cancel()
	require.Error(t, manager.HealthError(), "cancelled owner cannot continue claiming healthy")
}
