package ceph

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"golang.org/x/sync/semaphore"
	"log/slog"
	"maps"
	"sync"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/capacity"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kube"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/logging"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metrics"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/agentwire"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/capacitywire"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/cephadmin"
)

// Note: CephStateSnapshot and CephResourceChange are defined in state_types.go

// CephCollectionBudget bounds a single full RADOS Collect(): ~23 sequential
// mon commands on the cached per-namespace connection. It is deliberately
// independent of HealthChecks.Timeout (the health checks' ~10s budget) — a
// slow or degraded mon must not zero the entire collection cycle. Each
// command also carries the constant 30 s librados/Go op bound. Keep it
// at/under the outer collectNamespace ceiling (collectNamespaceBudget).
//
// When the budget runs out on a live caller, the reads it cut short are
// failed reads like any other: every read that completed is still returned,
// each unread required resource is in MissingRequired, and the full scan is
// partial (no final batch, no unread body published, each unread resource
// sent once read again). With
// no manager, the mgr-proxied reads wait out their op timeout and exhaust
// the budget on every cycle; discarding the cycle then blanked the
// monitor-only health exactly while the cluster was degraded. Only a caller
// that went away (shutdown, the diagnostic endpoint's shorter deadline)
// discards the cycle.
const (
	CephCollectionBudget  = 60 * time.Second
	collectingResourceLog = "collecting ceph resource"
	collectedResourceLog  = "collected ceph resource"
)

// CephStateCollector runs commands against Ceph to obtain detailed state.
type CephStateCollector struct {
	material CollectorMaterial
	// nodeLister reads the Kubernetes placement the capacity census needs;
	// nil skips the census.
	nodeLister NodeLister
	factory    ClientFactory
	// epochs is the admin executor's snapshot-removal counter, shared with it.
	epochs  *SnapshotEpochs
	logger  *slog.Logger
	timeout time.Duration
	// snapshotBudget bounds one round of the snapshot walk
	// (SnapshotInventoryBudget), separately from timeout.
	snapshotBudget time.Duration
	// snapshotInterval is the snapshot walk cadence (SnapshotInventoryInterval).
	snapshotInterval time.Duration
	// inventories keeps, per namespace, the last complete snapshot inventory
	// and the walk's progress. Guarded by inventoryMu.
	inventoryMu sync.Mutex
	inventories map[string]*snapshotInventoryState
	// mirrors keeps, per namespace, the last ceph_mirroring observation
	// (rbd_mirroring.go).
	mirrors mirrorObservations

	// conns caches one CONNECTED client per namespace across Collect cycles.
	// A fresh librados connect costs mon authentication + map fetches on every
	// cycle; reusing the connection removes that from the steady state. The
	// cache self-heals: an entry is dropped (and the client closed, behind its
	// own inflight drain guard) when the connection material changes, when
	// a Collect aborts, or when every command in a cycle failed — a live-looking
	// handle whose mons moved away. Guarded by connMu. Diagnostic HTTP reads
	// can Collect concurrently with the automatic collector and its shutdown.
	// Every active collection/dial/release holds one admission share. Shutdown
	// takes all shares; independent namespaces never exclude each other.
	dialGate       *semaphore.Weighted
	connMu         sync.Mutex
	conns          map[string]*cachedCephConn
	namespaceGates map[string]*namespaceConnGate
	closed         bool // connMu; closed before shutdown waits for admission

	// connectivity holds each namespace's last connectivity reading, which
	// every collect records (criterion 12 of ceph-connection-and-collection).
	connectivity *CephConnectivity
}

// CollectorMaterial is what a collector reads of the connection manager: the
// material of a namespace and the list of monitored namespaces.
type CollectorMaterial interface {
	ConnInfoSource
	Namespaces() []string
}

// NodeLister is the Kubernetes read port of the capacity census.
type NodeLister interface {
	capacity.Reader
}

// CephStateCollectorOption configures a collector at construction.
type CephStateCollectorOption func(*CephStateCollector)

// WithConnectivityMetrics records the collects' connectivity readings in mc
// (cefiro_storage_agent_ceph_connectivity_*).
func WithConnectivityMetrics(mc *metrics.Collector) CephStateCollectorOption {
	return func(c *CephStateCollector) { c.connectivity.mc = mc }
}

// cachedCephConn is a connected client plus the connection material it was
// built from: material that is no longer the same (CephConnInfo.SameMaterial),
// a credential or endpoint rotation, forces a redial.
type cachedCephConn struct {
	client CephReader
	info   CephConnInfo
}

type stateCollectionCommands struct {
	ctx    context.Context
	client CephReader
	ok     int
	failed int
	// rtt is the round trip of the cycle's first command that answered: the
	// connectivity latency a successful reading observes.
	rtt time.Duration
}

func marshalCephArgs(logger *slog.Logger, prefix string, extra map[string]any) []byte {
	args := map[string]any{"prefix": prefix, "format": "json"}
	for key, value := range extra {
		args[key] = value
	}
	payload, err := json.Marshal(args)
	if err != nil {
		logger.Warn("failed to marshal JSON args", "error", err)
	}
	return payload
}

func (commands *stateCollectionCommands) mon(args []byte) ([]byte, string, error) {
	if err := commands.ctx.Err(); err != nil {
		return nil, "", err
	}
	start := time.Now()
	out, status, err := commands.client.MonCommand(commands.ctx, args)
	if err == nil && commands.ok == 0 {
		commands.rtt = time.Since(start)
	}
	commands.record(err)
	return out, status, err
}

func (commands *stateCollectionCommands) record(err error) {
	if err != nil {
		commands.failed++
		return
	}
	commands.ok++
}

// collectRead runs one read into dst. A failed read always leaves dst nil (an
// error's payload is never published); it reports false so the caller can
// record a required read as missing.
func (c *CephStateCollector) collectRead(namespace string, dst *json.RawMessage, resource, commandName string, nonFatal bool, run func() ([]byte, string, error)) bool {
	c.logger.Debug(collectingResourceLog, "namespace", namespace, "resource", resource)
	out, _, err := run()
	if err != nil {
		qualifier := ""
		if nonFatal {
			qualifier = " (non-fatal)"
		}
		c.logger.Warn("failed reading '"+commandName+"'"+qualifier, "namespace", namespace, "error", err)
		*dst = nil
		return false
	}
	*dst = json.RawMessage(out)
	c.logger.Debug(collectedResourceLog, "namespace", namespace, "resource", resource, "bytes", len(out))
	return true
}

// NewCephStateCollector builds the collector from the connection material it
// reads, the Kubernetes lister of the capacity census (nil skips the census),
// the client factory that dials a namespace, and the snapshot epochs it shares
// with the admin executor.
func NewCephStateCollector(material CollectorMaterial, nodes NodeLister, factory ClientFactory, epochs *SnapshotEpochs, logger *slog.Logger, timeout time.Duration, opts ...CephStateCollectorOption) *CephStateCollector {
	if material == nil || factory == nil || epochs == nil {
		panic("ceph: NewCephStateCollector needs its material, client factory and snapshot epochs")
	}
	baseLogger := logger
	if baseLogger == nil {
		baseLogger = slog.Default()
	}
	baseLogger = logging.Component(baseLogger, "ceph_state_collector")
	if timeout <= 0 {
		timeout = 15 * time.Second
	}
	c := &CephStateCollector{dialGate: semaphore.NewWeighted(connectionAdmissionWeight), material: material, nodeLister: nodes, factory: factory, epochs: epochs, logger: baseLogger, timeout: timeout, snapshotBudget: SnapshotInventoryBudget, snapshotInterval: SnapshotInventoryInterval, inventories: make(map[string]*snapshotInventoryState), conns: make(map[string]*cachedCephConn), connectivity: newCephConnectivity(material)}
	for _, opt := range opts {
		opt(c)
	}
	return c
}

// Connectivity is the connectivity reading of every monitored namespace, as
// its collects found it; the agent's readiness reads its Snapshot.
func (c *CephStateCollector) Connectivity() *CephConnectivity { return c.connectivity }

// Collect obtains the state snapshot for the given namespace.
func (c *CephStateCollector) Collect(ctx context.Context, namespace string) (CephStateSnapshot, error) {
	return c.collect(ctx, namespace, nil)
}

// capacityNodes shares one Node listing between the namespaces of a
// collection cycle (collectAll), instead of listing every Node of the cluster
// once per namespace. Only a successful listing is kept: a namespace whose
// budget expired must not deny the next one its census. Used by the single
// collector goroutine only.
type capacityNodes struct {
	uids map[string]string
}

func (n *capacityNodes) get(ctx context.Context, rm kube.ResourceLister) (map[string]string, error) {
	if n == nil {
		return capacity.NodeUIDs(ctx, rm)
	}
	if n.uids == nil {
		uids, err := capacity.NodeUIDs(ctx, rm)
		if err != nil {
			return nil, err
		}
		n.uids = uids
	}
	return n.uids, nil
}

func (c *CephStateCollector) collect(ctx context.Context, namespace string, nodes *capacityNodes) (snap CephStateSnapshot, err error) {
	ctx, finish := startCephSpan(ctx, "ceph.discovery.collect")
	defer func() { finish(err) }()
	snap.Namespace = namespace
	snap.CollectedAt = time.Now()

	// Per-operation timeout (c.timeout — production passes CephCollectionBudget)
	opCtx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()

	// Reuse the cached per-namespace connection (dialing fresh only on the first
	// cycle or after invalidation) instead of a librados connect+close per
	// Collect. Invalidation below keeps a sick handle from being reused.
	connectCtx, finishConnection := startCephSpan(opCtx, "ceph.discovery.connection")
	lease, err := c.acquireConn(connectCtx, namespace)
	finishConnection(err)
	if err != nil {
		c.connectivity.recordDial(ctx, namespace, err)
		return snap, err
	}
	defer lease.release()
	client := discoveryTraceClient{CephReader: lease.entry.client}

	// cmdOK/cmdFail drive the end-of-cycle invalidation decision: a cycle where
	// EVERY command failed is indistinguishable from a dead connection (mons
	// moved, cluster torn down behind us) — the handle looks live but nothing
	// answers. Partial failures keep the connection: those are Ceph-side issues
	// a redial would not fix.
	commands := &stateCollectionCommands{ctx: opCtx, client: client}

	// Sequential reads of agentwire's RADOS resource table, in table order.
	// Every one goes to a monitor, which forwards those a manager module serves
	// (r.Mgr) to the active manager. Each writes one snapshot field and is
	// guarded by the per-collect deadline (commands short-circuit once opCtx is
	// done). Any failed read leaves its field nil; a failed required read also
	// lands in snap.MissingRequired, which makes a full scan partial: no final
	// batch (see collectNamespace). The bespoke reads below need validation,
	// fallbacks or librbd and stay inline.
	for _, r := range agentwire.RadosResources() {
		if r.Read != agentwire.RadosCommand {
			continue
		}
		args := marshalCephArgs(c.logger, r.Prefix, r.Args)
		run := func() ([]byte, string, error) { return commands.mon(args) }
		if !c.collectRead(namespace, snap.Field(r.Name), r.Name, r.Command, r.Optional, run) && !r.Optional {
			snap.MissingRequired = append(snap.MissingRequired, r.Name)
		}
	}

	poolsOK := c.readPools(commands, namespace, &snap)
	c.readOSDDf(commands, namespace, &snap)

	// A caller that went away discards the cycle. The collect's own budget
	// running out is not a reason to: the reads it cut short already failed
	// (required ones are in MissingRequired), so what was read is returned and
	// the optional reads that need the budget are skipped.
	if ctx.Err() != nil {
		return snap, c.abortCollect(ctx)
	}
	// The cycle's connectivity reading: the namespace is reachable once a
	// command answered on its connection. The agent dials no other.
	reading := connectivityFailure
	if commands.ok > 0 {
		reading = connectivitySuccess
	}
	c.connectivity.record(ctx, namespace, reading, commands.rtt)
	budgetExpired := opCtx.Err() != nil
	if budgetExpired {
		c.logger.Warn("Ceph collect budget expired; returning the reads that completed",
			"namespace", namespace, "budget", c.timeout, "missing", snap.MissingRequired)
	}

	if !budgetExpired {
		snap.MONs = withQuorumLeader(snap.MONs, func() ([]byte, error) {
			raw, _, err := commands.mon(marshalCephArgs(c.logger, "quorum_status", nil))
			return raw, err
		})
		c.collectRBD(opCtx, client, namespace, &snap, poolsOK)
	}

	// Every command failed on a connection that claimed to be live: treat the
	// handle as dead so the next cycle redials instead of failing identically
	// forever (per-command errors alone never returned an error from Collect,
	// so nothing else would ever trigger the redial).
	if commands.failed > 0 && commands.ok == 0 {
		c.logger.Warn("all Ceph commands failed this cycle; dropping cached connection",
			"namespace", namespace, "failed", commands.failed)
		closeErr := c.dropConn(opCtx, namespace, lease.entry)
		// A dead connection is not a completed observation. In particular, do
		// not let the auto-collector consume its forced reconnect resync.
		return snap, errors.Join(fmt.Errorf("all %d Ceph state commands failed", commands.failed), closeErr)
	}

	if ctx.Err() != nil {
		return snap, c.abortCollect(ctx)
	}
	// A separate complete placement census, skipped once the budget is spent.
	if c.nodeLister != nil && !budgetExpired {
		snap.CapacityInventory = c.collectCensus(opCtx, commands, namespace, snap, nodes)
	}

	// snapshot inventory — CSI RBD images + CephFS subvolume snapshots the API
	// correlates against VolumeSnapshot CRs. The walk runs in the automatic
	// collector's own loop, never in a collect; every collect reports the last
	// complete inventory.
	var identity struct {
		FSID string `json:"fsid"`
	}
	if json.Unmarshal(snap.ClusterStatus, &identity) == nil {
		if fsid, ok := cephadmin.NormalizeFSID(identity.FSID); ok {
			snap.SnapshotInventory, snap.FSSubvolumeGroups = c.snapshotInventoryFor(namespace, fsid)
			snap.CephMirroring = c.reportedMirroring(namespace, fsid)
		}
	}
	return snap, nil
}

// The optional quorum status names the elected monitor. Use it only when its
// FSID, monmap epoch and voting ranks still describe the collected mon dump.
func withQuorumLeader(dump json.RawMessage, read func() ([]byte, error)) json.RawMessage {
	type monMapIdentity struct {
		FSID  string `json:"fsid"`
		Epoch int64  `json:"epoch"`
	}
	var current struct {
		monMapIdentity
		Quorum []*int32 `json:"quorum"`
	}
	if json.Unmarshal(dump, &current) != nil || current.FSID == "" || current.Epoch <= 0 {
		return dump
	}
	currentVotes := quorumVotes(current.Quorum)
	if len(currentVotes) == 0 {
		return dump
	}
	raw, err := read()
	var status struct {
		MonMap monMapIdentity `json:"monmap"`
		Quorum []*int32       `json:"quorum"`
		Leader string         `json:"quorum_leader_name"`
	}
	if err != nil || json.Unmarshal(raw, &status) != nil || status.MonMap != current.monMapIdentity || status.Leader == "" {
		return dump
	}
	if !maps.Equal(currentVotes, quorumVotes(status.Quorum)) {
		return dump
	}
	var fields map[string]json.RawMessage
	if json.Unmarshal(dump, &fields) != nil || fields == nil {
		return dump
	}
	name, _ := json.Marshal(status.Leader)
	fields["quorum_leader_name"] = name
	combined, err := json.Marshal(fields)
	if err != nil {
		return dump
	}
	return combined
}

// A vote has a nonnegative rank and occurs exactly once. A null entry or a
// repeated rank invalidates the whole observation, including rank zero.
func quorumVotes(ranks []*int32) map[int32]bool {
	votes := make(map[int32]bool, len(ranks))
	for _, rank := range ranks {
		if rank == nil || *rank < 0 || votes[*rank] {
			return nil
		}
		votes[*rank] = true
	}
	return votes
}

// readPools reads `osd pool ls detail`. Snapshot discovery derives its walk
// from this complete pool list: failed, malformed and names-only responses are
// unknown, never an empty inventory. It reports whether the list is usable;
// otherwise osd_pools is a missing required resource.
func (c *CephStateCollector) readPools(commands *stateCollectionCommands, namespace string, snap *CephStateSnapshot) bool {
	poolRead := radosResource("osd_pools")
	out, _, poolErr := commands.mon(marshalCephArgs(c.logger, poolRead.Prefix, poolRead.Args))
	switch {
	case poolErr != nil:
		c.logger.Warn("failed reading 'osd pool ls detail'", "namespace", namespace, "error", poolErr)
	case validPoolDetail(out):
		snap.Pools = json.RawMessage(out)
		return true
	default:
		c.logger.Warn("invalid pool detail response; retaining last reported pools", "namespace", namespace)
	}
	snap.MissingRequired = append(snap.MissingRequired, "osd_pools")
	return false
}

// readOSDDf reads `osd df tree` — bespoke: per-OSD utilization + host
// buckets. It falls back to flat `osd df` when the Ceph version rejects
// output_method=tree (loses only the per-host grouping the UI uses).
func (c *CephStateCollector) readOSDDf(commands *stateCollectionCommands, namespace string, snap *CephStateSnapshot) {
	c.logger.Debug(collectingResourceLog, "namespace", namespace, "resource", "osd_df")
	osdDfRead := radosResource("osd_df")
	osdDf, _, err := commands.mon(marshalCephArgs(c.logger, osdDfRead.Prefix, osdDfRead.Args))
	if err != nil || len(osdDf) == 0 {
		c.logger.Warn("'osd df tree' failed, falling back to flat 'osd df'", "namespace", namespace, "error", err)
		osdDf, _, err = commands.mon(marshalCephArgs(c.logger, osdDfRead.Prefix, nil))
	}
	snap.OsdDf = json.RawMessage(osdDf)
	if err != nil {
		snap.OsdDf = nil
		snap.MissingRequired = append(snap.MissingRequired, "osd_df")
		c.logger.Warn("failed reading 'osd df'", "namespace", namespace, "error", err)
		return
	}
	c.logger.Debug(collectedResourceLog, "namespace", namespace, "resource", "osd_df", "bytes", len(osdDf))
}

// collectCensus builds the placement census of the OSDs the snapshot holds.
// It is withheld, and counted as unavailable, when it cannot be built or
// verified, and when the cluster FSID or its set of OSDs changed while
// Kubernetes placement was being read (docs/specs/capacity-census.md,
// criterion 8).
func (c *CephStateCollector) collectCensus(ctx context.Context, commands *stateCollectionCommands, namespace string, snap CephStateSnapshot, nodes *capacityNodes) json.RawMessage {
	nodeUIDs, censusErr := nodes.get(ctx, c.nodeLister)
	var census capacitywire.Storage
	if censusErr == nil {
		census, censusErr = capacity.Storage(ctx, c.nodeLister, namespace, snap.OSDs, snap.OsdMetadata, snap.CollectedAt, nodeUIDs)
	}
	if censusErr != nil {
		metrics.CountDrop(metrics.DropCeph, "census_unavailable")
		c.logger.Warn("Storage capacity census unavailable", "namespace", namespace, "error", censusErr)
		return nil
	}
	unchanged, readErr := c.censusOSDsUnchanged(commands, snap.OSDs)
	switch {
	case readErr != nil:
		metrics.CountDrop(metrics.DropCeph, "census_unavailable")
		c.logger.Warn("Storage capacity census withheld: the OSD map could not be read again to verify it", "namespace", namespace, "error", readErr)
	case !unchanged:
		metrics.CountDrop(metrics.DropCeph, "census_osd_set_changed")
		c.logger.Warn("Storage capacity census withheld: the cluster FSID or its set of OSDs changed while placement was read; the next collect retries", "namespace", namespace)
	default:
		raw, _ := json.Marshal(census)
		return raw
	}
	return nil
}

// collectRBD reads the librbd-backed resources, best-effort and non-fatal.
// The rbd inventory is each RBD pool's QoS limits from librbd pool metadata
// (only pools with the `rbd` application); the rbd namespaces are every RBD
// pool's RADOS namespaces (the default one included) with librbd's stats of
// each, and a pool or namespace that cannot be read is reported incomplete,
// never as empty.
func (c *CephStateCollector) collectRBD(ctx context.Context, client CephReader, namespace string, snap *CephStateSnapshot, poolsOK bool) {
	c.logger.Debug(collectingResourceLog, "namespace", namespace, "resource", "rbd_inventory")
	if invJSON := c.collectRBDInventory(ctx, client, snap.Pools); invJSON != nil {
		snap.RBDInventory = invJSON
		c.logger.Debug(collectedResourceLog, "namespace", namespace, "resource", "rbd_inventory", "bytes", len(invJSON))
	}
	if !poolsOK {
		return
	}
	c.logger.Debug(collectingResourceLog, "namespace", namespace, "resource", "rbd_namespaces")
	if nsJSON := c.collectRBDNamespaces(ctx, client, snap.Pools); nsJSON != nil {
		snap.RBDNamespaces = nsJSON
		c.logger.Debug(collectedResourceLog, "namespace", namespace, "resource", "rbd_namespaces", "bytes", len(nsJSON))
	}
}

// radosResource is a resource of agentwire's table the collector reads with
// bespoke code. The names are constants of this file, covered by every
// collect test, so a miss is a programming error.
func radosResource(name string) agentwire.RadosResource {
	r, ok := agentwire.LookupRadosResource(name)
	if !ok {
		panic("ceph: no RADOS resource " + name)
	}
	return r
}

// abortCollect ends a collect whose caller went away or whose caller's
// shorter deadline expired (the diagnostic snapshot, shutdown). The cached
// connection is shared with the automatic collector and that says nothing
// about it, so it is kept; the abandoned commands are still fenced by the
// client's in-flight drain.
func (c *CephStateCollector) abortCollect(ctx context.Context) error {
	return fmt.Errorf("ceph state collection aborted: %w", ctx.Err())
}

// censusOSDsUnchanged reports whether the OSDs the census was built from
// (dump, the collect's `osd dump`) are still the cluster's once Kubernetes
// placement has been read. `osd stat` carries the current OSD map epoch in a
// few bytes, and the same epoch is the same map, so a stable map costs no
// second `osd dump` (several MB at 1000 OSDs). Only when the epoch moved
// (backfill pg_temp, balancer upmaps and autoscaler steps move it every few
// seconds), or the reply carries none, is the dump read again to compare what
// the census depends on (sameOSDIdentities). A failed read is an error, never
// a verification.
func (c *CephStateCollector) censusOSDsUnchanged(commands *stateCollectionCommands, dump json.RawMessage) (bool, error) {
	stat, _, err := commands.mon(marshalCephArgs(c.logger, "osd stat", nil))
	if err != nil {
		return false, err
	}
	if before, ok := osdMapEpoch(dump); ok {
		if after, ok := osdStatEpoch(stat); ok && after == before {
			return true, nil
		}
	}
	verify, _, err := commands.mon(marshalCephArgs(c.logger, radosResource("osd_dump").Prefix, nil))
	if err != nil {
		return false, err
	}
	return sameOSDIdentities(dump, verify), nil
}

// osdMapEpoch is the epoch of an `osd dump` payload.
func osdMapEpoch(dump json.RawMessage) (uint64, bool) {
	var d struct {
		Epoch uint64 `json:"epoch"`
	}
	if json.Unmarshal(dump, &d) != nil || d.Epoch == 0 {
		return 0, false
	}
	return d.Epoch, true
}

// osdStatEpoch is the epoch of an `osd stat` reply: top-level since Octopus,
// under "osdmap" before it.
func osdStatEpoch(stat []byte) (uint64, bool) {
	var s struct {
		Epoch  uint64 `json:"epoch"`
		OSDMap struct {
			Epoch uint64 `json:"epoch"`
		} `json:"osdmap"`
	}
	if json.Unmarshal(stat, &s) != nil {
		return 0, false
	}
	if s.Epoch == 0 {
		s.Epoch = s.OSDMap.Epoch
	}
	return s.Epoch, s.Epoch > 0
}

// sameOSDIdentities reports whether two `osd dump` payloads hold the same
// FSID and the same OSDs, each (id, uuid) pair: what the capacity census is
// built from. Not the epoch, which backfill (pg_temp), the balancer (upmap)
// and the autoscaler (pgp_num) move every few seconds without changing them.
func sameOSDIdentities(before, after json.RawMessage) bool {
	type identities struct {
		FSID string `json:"fsid"`
		OSDs *[]struct {
			ID   *int   `json:"osd"`
			UUID string `json:"uuid"`
		} `json:"osds"`
	}
	parse := func(raw json.RawMessage) (string, map[int]string, bool) {
		var d identities
		if json.Unmarshal(raw, &d) != nil || d.FSID == "" || d.OSDs == nil {
			return "", nil, false
		}
		osds := make(map[int]string, len(*d.OSDs))
		for _, o := range *d.OSDs {
			if o.ID == nil {
				return "", nil, false
			}
			if _, dup := osds[*o.ID]; dup {
				return "", nil, false
			}
			osds[*o.ID] = o.UUID
		}
		return d.FSID, osds, true
	}
	fsidBefore, osdsBefore, ok := parse(before)
	if !ok {
		return false
	}
	fsidAfter, osdsAfter, ok := parse(after)
	return ok && fsidBefore == fsidAfter && maps.Equal(osdsBefore, osdsAfter)
}

// rbdPoolNames extracts the names of pools with the `rbd` application from an
// `osd pool ls detail` payload, so only block pools are inventoried.
func rbdPoolNames(poolsRaw json.RawMessage) []string {
	if len(poolsRaw) == 0 {
		return nil
	}
	var pools []map[string]any
	if err := json.Unmarshal(poolsRaw, &pools); err != nil {
		return nil
	}
	var names []string
	for _, p := range pools {
		name, _ := p["pool_name"].(string)
		if name == "" {
			continue
		}
		app, ok := p["application_metadata"].(map[string]any)
		if !ok {
			continue
		}
		if _, isRbd := app["rbd"]; isRbd {
			names = append(names, name)
		}
	}
	return names
}

// collectRBDInventory inventories every RBD pool found in poolsRaw, returning a
// JSON array of RBDPoolInventory (or nil when there is nothing to report).
func (c *CephStateCollector) collectRBDInventory(ctx context.Context, client CephReader, poolsRaw json.RawMessage) json.RawMessage {
	names := rbdPoolNames(poolsRaw)
	if len(names) == 0 {
		return nil
	}
	invs := make([]*RBDPoolInventory, 0, len(names))
	for _, name := range names {
		// Honor the collect deadline between pools: each RBDPoolInventory call
		// is bounded only by the per-op RADOS timeout (~30s), so on a wedged
		// cluster with N rbd pools this loop would otherwise run 30s×N past the
		// collect budget — stalling the single collector goroutine and, with
		// it, the Ceph teardown of an agent shutdown.
		if ctx.Err() != nil {
			c.logger.Warn("rbd inventory aborted: collect deadline reached", "pools_done", len(invs), "pools_total", len(names))
			break
		}
		inv, err := client.RBDPoolInventory(ctx, name)
		if err != nil {
			c.logger.Warn("rbd inventory failed (non-fatal)", "pool", name, "error", err)
			continue
		}
		invs = append(invs, inv)
	}
	if len(invs) == 0 {
		return nil
	}
	var b []byte
	var err error
	b, err = json.Marshal(invs)
	if err != nil {
		c.logger.Warn("failed to marshal rbd inventory", "error", err)
		return nil
	}
	return json.RawMessage(b)
}

// validPoolDetail accepts an actual array with an identity for every pool.
// null, names-only arrays and malformed members cannot authorize absence.
func validPoolDetail(raw []byte) bool {
	raw = bytes.TrimSpace(raw)
	if len(raw) == 0 || raw[0] != '[' {
		return false
	}
	var pools []map[string]json.RawMessage
	if json.Unmarshal(raw, &pools) != nil {
		return false
	}
	seen := make(map[string]bool, len(pools))
	for _, pool := range pools {
		var name string
		if json.Unmarshal(pool["pool_name"], &name) != nil || name == "" || seen[name] {
			return false
		}
		apps := bytes.TrimSpace(pool["application_metadata"])
		if len(apps) == 0 || apps[0] != '{' {
			return false
		}
		seen[name] = true
	}
	return true
}
