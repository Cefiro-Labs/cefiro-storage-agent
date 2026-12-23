package metrics_test

import (
	"context"
	"encoding/json"
	"flag"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"sort"
	"strings"
	"sync"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/prometheus/common/model"
	promconfig "github.com/prometheus/prometheus/config"
	_ "github.com/prometheus/prometheus/discovery/kubernetes" // the agent-self job's service discovery
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/model/relabel"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/discover/core"
	agenterrors "github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/errors"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metrics"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/scrapeconfig"
)

var promKinds = map[dto.MetricType]metrics.Kind{
	dto.MetricType_COUNTER:   metrics.KindCounter,
	dto.MetricType_GAUGE:     metrics.KindGauge,
	dto.MetricType_HISTOGRAM: metrics.KindHistogram,
}

var promSpecKinds = map[dto.MetricType]string{
	dto.MetricType_COUNTER:   "counter",
	dto.MetricType_GAUGE:     "gauge",
	dto.MetricType_HISTOGRAM: "histogram",
}

// inventoryFamily is one row of the spec's Inventory as the code builds it:
// the name /metrics serves, its kind, the label keys its series carry, whether
// it is a plain Prometheus collector ("prom") and whether the pushed
// agent-self job keeps it (criterion 9).
type inventoryFamily struct {
	Name      string   `json:"name"`
	Kind      string   `json:"kind"`
	Labels    []string `json:"labels"`
	Prom      bool     `json:"prom"`
	AgentSelf bool     `json:"agent_self"`
}

// agentInventory is testdata/inventory.json: what tests/unit/test_agent_metrics_spec.py
// compares with the Inventory and Drop sites tables of docs/specs/agent-metrics.md
// (the agent's test image holds no docs/).
type agentInventory struct {
	Families  []inventoryFamily `json:"families"`
	DropSites [][2]string       `json:"drop_sites"`
}

// recordEveryCollectorMethod calls each Record* method of c once, with a
// placeholder for every argument, so every instrument they write has a series
// and the series carry the label keys production code gives them. A new
// method is covered without a change here.
func recordEveryCollectorMethod(t *testing.T, c *metrics.Collector) {
	t.Helper()
	ctxType := reflect.TypeFor[context.Context]()
	v := reflect.ValueOf(c)
	for i := range v.NumMethod() {
		method := v.Type().Method(i)
		if !strings.HasPrefix(method.Name, "Record") {
			continue
		}
		fn := v.Method(i)
		args := make([]reflect.Value, fn.Type().NumIn())
		for j := range args {
			in := fn.Type().In(j)
			switch {
			case in == ctxType:
				args[j] = reflect.ValueOf(context.Background())
			case in.Kind() == reflect.String:
				args[j] = reflect.ValueOf("x").Convert(in)
			case in.Kind() == reflect.Bool:
				args[j] = reflect.ValueOf(true)
			case in.Kind() >= reflect.Int && in.Kind() <= reflect.Float64:
				args[j] = reflect.ValueOf(1).Convert(in)
			default:
				t.Fatalf("%s: no placeholder for a %s argument; extend recordEveryCollectorMethod", method.Name, in)
			}
		}
		fn.Call(args)
	}
}

// collectorFamilies builds the collector on a private registry, registers the
// agent-wide counters (errors, panics) on it too, records every family once,
// and returns what the registry serves, keyed by name, with each family's kinds
// as the builder and the agent-wide declarations recorded them.
func collectorFamilies(t *testing.T) (map[string]inventoryFamily, map[string]metrics.Family) {
	t.Helper()
	reg := prometheus.NewRegistry()
	c, handler := newExpositionSubjects(t, reg)
	recordEveryCollectorMethod(t, c)
	ctx := context.Background()
	handler.HandleError(ctx, io.ErrUnexpectedEOF, agenterrors.SeverityMedium, agenterrors.ErrorTypeInternal, "c", "o")
	handler.HandlePanic(ctx, "boom", "c", "o")

	declared := map[string]metrics.Family{}
	for _, f := range c.Families() {
		declared[f.Name] = f
	}
	for _, name := range []string{"cefiro_storage_agent_errors_total", "cefiro_storage_agent_panics_total"} {
		declared[name] = metrics.Family{Name: name, Kind: metrics.KindCounter, SpecKind: "counter"}
	}

	gathered, err := reg.Gather()
	require.NoError(t, err)
	families := map[string]inventoryFamily{}
	for _, f := range gathered {
		families[f.GetName()] = inventoryFamily{Name: f.GetName(), Kind: declared[f.GetName()].SpecKind, Labels: labelKeys(f)}
	}
	return families, declared
}

// labelKeys is every label key the family's series carry.
func labelKeys(f *dto.MetricFamily) []string {
	keys := []string{}
	for _, m := range f.GetMetric() {
		for _, l := range m.GetLabel() {
			if !slices.Contains(keys, l.GetName()) {
				keys = append(keys, l.GetName())
			}
		}
	}
	sort.Strings(keys)
	return keys
}

// promFamilies registers the plain Prometheus collectors (discovery registers
// once per process) on a private registry and gathers them. A vector only
// shows up once it has a child, so each gets one.
var promFamilies = sync.OnceValues(func() ([]*dto.MetricFamily, error) {
	reg := prometheus.NewRegistry()
	core.EnsureMetricsRegistered(reg)
	reg.MustRegister(metrics.DataDropped)
	core.CountDelivered(core.EventSourceWatch, &core.ChangeSet{Updated: []core.ResourceChange{{}}})
	core.ObserveEventSend("added", "ok", 0)
	core.ObserveFullScan("ok", 0)
	core.IncFullScanSourceFailure("inventory")
	core.AddWatcher(0)
	metrics.DropCounter(metrics.DropScraper, "telemetry_queue_full").Add(0)
	reg.MustRegister(metrics.CephNativeFamilies()...)
	return reg.Gather()
})

// agentSelfKeeps reports whether the agent-self job the API pushes
// (scrapeconfig.DefaultYAML) keeps a series of the named family.
func agentSelfKeeps(t *testing.T) func(name string) bool {
	t.Helper()
	cfg, err := promconfig.Load(scrapeconfig.DefaultYAML, slog.New(slog.DiscardHandler))
	require.NoError(t, err)
	var job *promconfig.ScrapeConfig
	for _, sc := range cfg.ScrapeConfigs {
		if sc.JobName == "agent-self" {
			job = sc
		}
	}
	require.NotNil(t, job, "the pushed configuration has no agent-self job")
	return func(name string) bool {
		return relabel.ProcessBuilder(labels.NewBuilder(labels.FromStrings(model.MetricNameLabel, name)), job.MetricRelabelConfigs...)
	}
}

// buildAgentInventory returns every family the agent owns, as the golden
// records it, and each family's kind for the naming check.
func buildAgentInventory(t *testing.T) (agentInventory, map[string]metrics.Kind) {
	t.Helper()
	families, declared := collectorFamilies(t)
	for name := range declared {
		_, served := families[name]
		assert.True(t, served, "family %s has no series on /metrics under its name: no Record* method writes it", name)
	}
	kinds := map[string]metrics.Kind{}
	for name := range families {
		family, created := declared[name]
		assert.True(t, created, "/metrics serves %s, which no family is declared under", name)
		kinds[name] = family.Kind
	}

	gathered, err := promFamilies()
	require.NoError(t, err)
	for _, f := range gathered {
		families[f.GetName()] = inventoryFamily{Name: f.GetName(), Kind: promSpecKinds[f.GetType()], Labels: labelKeys(f), Prom: true}
		kinds[f.GetName()] = promKinds[f.GetType()]
	}

	keeps := agentSelfKeeps(t)
	var inv agentInventory
	for _, f := range families {
		f.AgentSelf = keeps(f.Name)
		inv.Families = append(inv.Families, f)
	}
	sort.Slice(inv.Families, func(i, j int) bool { return inv.Families[i].Name < inv.Families[j].Name })
	for subsystem, reasons := range metrics.DropReasons {
		for _, reason := range reasons {
			inv.DropSites = append(inv.DropSites, [2]string{subsystem, reason})
		}
	}
	sort.Slice(inv.DropSites, func(i, j int) bool {
		a, b := inv.DropSites[i], inv.DropSites[j]
		return a[0] < b[0] || a[0] == b[0] && a[1] < b[1]
	})
	return inv, kinds
}

// Spec: docs/specs/agent-metrics.md criterion 1.
func TestEveryAgentMetricFollowsTheConvention(t *testing.T) {
	_, kinds := buildAgentInventory(t)
	for name, kind := range kinds {
		assert.NoError(t, metrics.ValidateName(name, kind))
	}
}

// Spec: docs/specs/agent-metrics.md criterion 1.
func TestValidateNameRejectsOffConventionNames(t *testing.T) {
	for _, tc := range []struct {
		name string
		kind metrics.Kind
	}{
		{"agent_commands_total", metrics.KindCounter},                           // old prefix
		{"cefiro_discover_events_total", metrics.KindCounter},                   // no agent segment
		{"cefiro_storage_agent_widgets_total", metrics.KindCounter},             // unknown subsystem
		{"cefiro_storage_agent_command_processed", metrics.KindCounter},         // counter without _total
		{"cefiro_storage_agent_reporting_queue_depth_total", metrics.KindGauge}, // gauge with _total
		{"cefiro_storage_agent_command_duration_ms", metrics.KindHistogram},     // histogram not in seconds
		{"cefiro_storage_agent_Command_total", metrics.KindCounter},             // uppercase
		{"cefiro_storage_agent_command__total", metrics.KindCounter},            // double underscore
		{"cefiro_storage_agent_errors_total", metrics.KindGauge},                // agent-wide family, wrong kind
	} {
		assert.Error(t, metrics.ValidateName(tc.name, tc.kind), tc.name)
	}
	assert.NoError(t, metrics.ValidateName("cefiro_storage_agent_command_handlers_abandoned_total", metrics.KindCounter))
}

// encodeInventory writes one family or drop site per line, so a change to
// the golden reads as a one-line diff.
func encodeInventory(t *testing.T, inv agentInventory) []byte {
	t.Helper()
	var b strings.Builder
	line := func(v any, last bool) {
		raw, err := json.Marshal(v)
		require.NoError(t, err)
		b.WriteString("    ")
		b.Write(raw)
		if !last {
			b.WriteString(",")
		}
		b.WriteString("\n")
	}
	b.WriteString("{\n  \"families\": [\n")
	for i, f := range inv.Families {
		line(f, i == len(inv.Families)-1)
	}
	b.WriteString("  ],\n  \"drop_sites\": [\n")
	for i, d := range inv.DropSites {
		line(d, i == len(inv.DropSites)-1)
	}
	b.WriteString("  ]\n}\n")
	return []byte(b.String())
}

var updateInventory = flag.Bool("update-inventory", false, "rewrite testdata/inventory.json from the code")

// Spec: docs/specs/agent-metrics.md criteria 2, 6 and 9. The families the
// agent registers (name, kind, label keys, whether agent-self keeps them) and
// the drop vocabulary, as testdata/inventory.json records them. A change to
// either fails here until the golden is rewritten (go test -run
// TestAgentMetricInventoryGolden -update-inventory), and the rewritten golden
// fails tests/unit/test_agent_metrics_spec.py until the spec's Inventory and
// Drop sites tables say the same.
func TestAgentMetricInventoryGolden(t *testing.T) {
	got, _ := buildAgentInventory(t)
	path := filepath.Join("testdata", "inventory.json")
	if *updateInventory {
		require.NoError(t, os.MkdirAll("testdata", 0o755))
		require.NoError(t, os.WriteFile(path, encodeInventory(t, got), 0o644))
	}
	raw, err := os.ReadFile(path)
	require.NoError(t, err)
	var want agentInventory
	require.NoError(t, json.Unmarshal(raw, &want))
	assert.Equal(t, want, got, "rewrite testdata/inventory.json with -update-inventory and update docs/specs/agent-metrics.md to match")
}
