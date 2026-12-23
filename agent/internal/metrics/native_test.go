package metrics_test

import (
	"testing"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metrics"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metrics/metricstest"

	"github.com/stretchr/testify/require"
)

// Spec: agent-metrics criterion 24. The slots gauge is what is held when it is
// scraped: nothing is written when a slot is taken or freed, so two calls that
// end at once cannot leave the older count behind.
func TestCephNativeSlotsAreReadAtTheScrape(t *testing.T) {
	const family = "cefiro_storage_agent_ceph_native_slots_in_use"
	slots := make(chan struct{}, 4)
	metrics.ReadCephNativeSlots(metrics.CephNativeSlotConnect, func() int { return len(slots) })
	t.Cleanup(func() { metrics.ReadCephNativeSlots(metrics.CephNativeSlotConnect, func() int { return 0 }) })
	served := metricstest.Default(t)
	for _, want := range []int{0, 1, 2, 1} {
		for len(slots) < want {
			slots <- struct{}{}
		}
		for len(slots) > want {
			<-slots
		}
		held, ok := served.Gauge(family, "kind", metrics.CephNativeSlotConnect)
		require.True(t, ok)
		require.Equal(t, float64(want), held)
	}
}
