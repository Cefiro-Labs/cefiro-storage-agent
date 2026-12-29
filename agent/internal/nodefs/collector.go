// Package nodefs collects per-node root-filesystem available/capacity bytes from the
// kubelet Summary API and streams them as metrics over the command stream, so the
// Monitoring "Node disk available" panel can show the same available % Ceph uses for
// MON_DISK_LOW. It is the panel's only source: the API's scrape configuration no longer
// reads cadvisor, whose container_fs_* series only expose f_bfree (over-reading by the
// filesystem's reserved blocks, ~5% on ext4); the kubelet summary's
// node.fs.availableBytes is statvfs f_bavail — exactly Ceph's basis. (PVC-backed mon
// stores already match Ceph via kubelet_volume_stats_available_bytes.)
package nodefs

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metricbatch"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/utils/background"
	pb "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
)

const (
	availMetric    = "cefiro_node_fs_avail_bytes"
	capacityMetric = "cefiro_node_fs_capacity_bytes"

	// collectInterval is how often the collector reads every node.
	collectInterval = 30 * time.Second
	// cycleBudget bounds one collection, whatever the kubelet reads do.
	cycleBudget = 45 * time.Second
	// collectWorkers bounds concurrent per-node kubelet summary reads,
	// matching kubelet.Client's probeWorkers.
	collectWorkers = 16
	// summaryPath is the kubelet Summary API the collector reads.
	summaryPath = "/stats/summary"
)

// KubeletGetter fetches a kubelet endpoint for a node (kubelet.Client: direct
// HTTPS to the kubelet, API-server proxy, or auto with per-node fallback).
type KubeletGetter interface {
	Get(ctx context.Context, node *corev1.Node, path string) ([]byte, error)
}

// Collector polls the kubelet Summary API for every node and streams the node root-fs
// bytes as ScrapedMetrics. cefiro_cluster_id / cefiro_tenant_id are stamped by the
// API from the authenticated stream, so the series only carry cefiro_type/cefiro_name.
type Collector struct {
	logger *slog.Logger
	client kubernetes.Interface
	// kubelet is the summary source; Start refuses to run without one.
	kubelet KubeletGetter
	send    func(*pb.CommandResult) error

	// runner admits one collection owner at a time.
	runner background.Runner
	// Only the collection owner reads/writes its cursor.
	lastNode string
}

// NewCollector builds a Collector that lists nodes with client and reads each
// listed node's summary through kubelet (kubelet.Client: the kubelet's own
// HTTPS endpoint, authorized as nodes/stats, or the API-server proxy, per the
// configured access mode, with its size cap and per-attempt deadline). send
// is the command stream's telemetry sender (commandstream.Service.SendTelemetry):
// it queues on the telemetry lane the scraper shares and never fails or waits;
// on a full lane it evicts the oldest message and counts it
// (telemetry/queue_full).
func NewCollector(logger *slog.Logger, client kubernetes.Interface, kubelet KubeletGetter, send func(*pb.CommandResult) error) *Collector {
	if logger == nil {
		logger = slog.Default()
	}
	return &Collector{logger: logger, client: client, kubelet: kubelet, send: send}
}

// Name is the component registry identity.
func (c *Collector) Name() string { return "nodefs_collector" }

// Start admits one collection owner; Start while it runs is a no-op. A
// previous timed-out Stop must finish before another owner can read or advance
// the same node cursor.
func (c *Collector) Start(ctx context.Context) error {
	if c.kubelet == nil {
		return errNoKubelet
	}
	err := c.runner.Start(ctx, func(ctx context.Context) error { c.run(ctx); return nil })
	if errors.Is(err, background.ErrAlreadyRunning) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("node-fs collector: %w", err)
	}
	return nil
}

// Stop cancels the owner and waits only within the caller's budget. A blocked
// dependency may finish later; that run stays owned until it returns.
func (c *Collector) Stop(ctx context.Context) error {
	if err := c.runner.Stop(ctx); err != nil {
		return fmt.Errorf("stop node-fs collector: %w", err)
	}
	return nil
}

// run collects at once, then every interval. A collection that panics is
// recovered and counted, and the next one runs (background.Every).
func (c *Collector) run(ctx context.Context) {
	background.Every(ctx, collectInterval, true, c.logger, "nodefs", "collect", c.collectOnce)
}

// collectOnce lists nodes, fetches each kubelet summary, and streams one batch.
// A sorted ring resumes after the last attempted node. A slow or failed
// prefix cannot consume every collection budget and starve the remaining nodes.
func (c *Collector) collectOnce(ctx context.Context) {
	ctx, cancel := context.WithTimeout(ctx, cycleBudget)
	defer cancel()
	// ResourceVersion "0": served from the apiserver's watch cache. A
	// slightly stale node list only delays a new node by one cycle, and it
	// spares etcd a quorum read of every Node object every 30 s.
	nodes, err := c.client.CoreV1().Nodes().List(ctx, metav1.ListOptions{ResourceVersion: "0"})
	if err != nil {
		// Warn, not Debug: the deployed log level is INFO, so a missing RBAC or a
		// down apiserver would otherwise leave the "Node disk available" panel
		// permanently empty with nothing distinguishing it from "no data".
		c.logger.Warn("node list failed; skipping node-fs collection", "error", err)
		return
	}
	ts := time.Now().UnixMilli()
	var batch []*pb.TimeSeries
	// The listed node objects go to the getter, so it resolves each kubelet
	// address without a Get of its own.
	ring := make([]*corev1.Node, 0, len(nodes.Items))
	for i := range nodes.Items {
		ring = append(ring, &nodes.Items[i])
	}
	slices.SortStableFunc(ring, func(a, b *corev1.Node) int { return strings.Compare(a.Name, b.Name) })
	ring = slices.CompactFunc(ring, func(a, b *corev1.Node) bool { return a.Name == b.Name })
	if len(ring) == 0 {
		return
	}
	start := sort.Search(len(ring), func(i int) bool { return ring[i].Name > c.lastNode })
	results := c.fetchRing(ctx, ring, start, ts)
	for i := range results {
		if !results[i].attempted {
			continue
		}
		c.lastNode = ring[(start+i)%len(ring)].Name
		batch = append(batch, results[i].series...)
	}
	if len(batch) == 0 {
		if len(nodes.Items) > 0 {
			// Every node failed (kubelet RBAC/403/unreachable/timeout, or unparsable
			// summary). Silence here reads exactly like "the cluster has no disk
			// data", so say it at a level the deployment actually prints.
			c.logger.Warn("node-fs collection produced no series", "nodes", len(nodes.Items))
		}
		return
	}
	if err := metricbatch.Send(batch, metricbatch.MaxSeries, c.send); err != nil {
		// Defensive only, so not a drop site: the telemetry sender never fails
		// (a full lane evicts its oldest message; a lane drained while no
		// stream is installed gives the batch up as telemetry/send_failed),
		// and a three-label series always fits a message.
		c.logger.Debug("failed to stream node-fs metrics", "error", err, "series", len(batch))
	}
}

type nodeFetchResult struct {
	attempted bool
	series    []*pb.TimeSeries
}

func (c *Collector) fetchRing(ctx context.Context, ring []*corev1.Node, start int, ts int64) []nodeFetchResult {
	results := make([]nodeFetchResult, len(ring))
	workers := min(collectWorkers, len(ring))
	var next atomic.Int64
	var wg sync.WaitGroup
	wg.Add(workers)
	for range workers {
		go func() {
			defer wg.Done()
			background.Recover(c.logger, "nodefs", "collect", func() {
				for {
					if ctx.Err() != nil {
						return
					}
					i := int(next.Add(1) - 1)
					if i >= len(ring) {
						return
					}
					node := ring[(start+i)%len(ring)]
					results[i].attempted = true
					raw, err := c.kubelet.Get(ctx, node, summaryPath)
					if err != nil {
						c.logger.Debug("kubelet summary fetch failed", "node", node.Name, "error", err)
						continue
					}
					series, err := buildSeries(node.Name, raw, ts)
					if err != nil {
						c.logger.Debug("kubelet summary parse failed", "node", node.Name, "error", err)
						continue
					}
					results[i].series = series
				}
			})
		}()
	}
	wg.Wait()
	return results
}

// errNoKubelet is returned when the collector has no KubeletGetter. There is no
// fallback: the old built-in nodes/proxy request read the body without a size
// cap, through a subresource that also authorizes kubelet exec/attach.
var errNoKubelet = errors.New("node-fs collector has no kubelet getter")

// kubeletSummary is the minimal subset we read: the node's root filesystem stats.
// availableBytes is statvfs f_bavail (excludes reserved blocks) — Ceph's mon_data_avail
// basis; capacityBytes is f_blocks. avail/capacity = the % Ceph reports as "N% avail".
type kubeletSummary struct {
	Node struct {
		Fs struct {
			AvailableBytes *uint64 `json:"availableBytes"`
			CapacityBytes  *uint64 `json:"capacityBytes"`
		} `json:"fs"`
	} `json:"node"`
}

// buildSeries parses a kubelet summary payload into avail+capacity TimeSeries for a
// node. Returns (nil, nil) when the node reports no usable fs stats.
func buildSeries(node string, raw []byte, tsMillis int64) ([]*pb.TimeSeries, error) {
	var s kubeletSummary
	if err := json.Unmarshal(raw, &s); err != nil {
		return nil, err
	}
	fs := s.Node.Fs
	if fs.AvailableBytes == nil || fs.CapacityBytes == nil || *fs.CapacityBytes == 0 {
		return nil, nil
	}
	mk := func(name string, v float64) *pb.TimeSeries {
		return &pb.TimeSeries{
			Labels: []*pb.Label{
				{Name: "__name__", Value: name},
				{Name: "cefiro_type", Value: "node"},
				{Name: "cefiro_name", Value: node},
			},
			Samples: []*pb.Sample{{Value: v, Timestamp: tsMillis}},
		}
	}
	return []*pb.TimeSeries{
		mk(availMetric, float64(*fs.AvailableBytes)),
		mk(capacityMetric, float64(*fs.CapacityBytes)),
	}, nil
}
