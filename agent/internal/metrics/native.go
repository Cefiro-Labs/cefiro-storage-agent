package metrics

import (
	"sync"

	"github.com/prometheus/client_golang/prometheus"
)

// The native Ceph client's limits are process-wide and the client has no
// Collector (cmd/server injects its factory), so its two families are
// package-level, like cefiro_storage_agent_data_dropped_total. They make a wedged
// librados visible before every Ceph operation is refused as not started
// (docs/specs/ceph-admin-operations.md, criterion 19).
var (
	cephNativeOperationSlots = cephNativeSlotsGauge(CephNativeSlotOperation)
	cephNativeConnectSlots   = cephNativeSlotsGauge(CephNativeSlotConnect)
	cephNativeCallsAbandoned = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "cefiro_storage_agent_ceph_native_calls_abandoned_total",
		Help: "Native Ceph calls whose caller stopped waiting (its deadline or a cancellation) while the call went on holding its slot.",
	})
)

// The slot kinds of cefiro_storage_agent_ceph_native_slots_in_use.
const (
	CephNativeSlotOperation = "operation"
	CephNativeSlotConnect   = "connect"
)

func init() {
	prometheus.MustRegister(cephNativeOperationSlots, cephNativeConnectSlots, cephNativeCallsAbandoned)
}

// cephNativeSlotsHeld is how to read the slots held now, by slot kind.
var cephNativeSlotsHeld sync.Map

// cephNativeSlotsGauge is the slots gauge of one kind, read when it is scraped.
// A value written beside each take and release would be written out of order by
// two calls that end at once, and would keep the older one.
func cephNativeSlotsGauge(kind string) prometheus.GaugeFunc {
	return prometheus.NewGaugeFunc(prometheus.GaugeOpts{
		Name:        "cefiro_storage_agent_ceph_native_slots_in_use",
		Help:        "Native Ceph (librados, librbd) calls holding a slot now, by slot kind (operation, connect); a call keeps its slot until librados returns, even after its caller gave up.",
		ConstLabels: prometheus.Labels{"kind": kind},
	}, func() float64 {
		held, ok := cephNativeSlotsHeld.Load(kind)
		if !ok {
			return 0
		}
		return float64(held.(func() int)())
	})
}

// ReadCephNativeSlots makes held the reading of the slots gauge of a kind. It
// runs at every scrape, from any goroutine.
func ReadCephNativeSlots(kind string, held func() int) {
	cephNativeSlotsHeld.Store(kind, held)
}

// CountCephNativeCallAbandoned adds one native call its caller stopped
// waiting for.
func CountCephNativeCallAbandoned() {
	cephNativeCallsAbandoned.Inc()
}
