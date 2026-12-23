package metrics

import "github.com/prometheus/client_golang/prometheus"

// DataDropped, ErrorsTotal and PanicsTotal expose the package-level counter
// vectors so external tests can register them on a private registry.
var (
	DataDropped = dataDropped
	ErrorsTotal = errorsTotal
	PanicsTotal = panicsTotal
)

// CephNativeFamilies exposes the native Ceph slot families so the inventory
// test can register them on a private registry.
func CephNativeFamilies() []prometheus.Collector {
	return []prometheus.Collector{cephNativeOperationSlots, cephNativeConnectSlots, cephNativeCallsAbandoned}
}

// DropReasons exposes the declared drop vocabulary to the inventory test.
var DropReasons = dropReasons

// Family is a registered family as the naming gate saw it.
type Family struct {
	Name     string
	Kind     Kind
	SpecKind string
}

// Families lists what NewCollector registered, so the inventory test can
// compare it with what the registry serves.
func (c *Collector) Families() []Family {
	out := make([]Family, 0, len(c.families))
	for _, f := range c.families {
		out = append(out, Family{Name: f.name, Kind: f.kind, SpecKind: f.specKind})
	}
	return out
}

var _ prometheus.Collector = (*gaugeSet)(nil)
