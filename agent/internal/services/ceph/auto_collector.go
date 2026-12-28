package ceph

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/cephcontract"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/logging"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metrics"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/utils/background"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/agentwire"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/pginventory"
)

// --- Automatic, continuous collection ---

// collectNamespaceBudget bounds one namespace's collect-and-emit cycle. It is the
// outer ceiling for CephCollectionBudget (the inner RADOS reads, 60s), with one
// op timeout of margin so an expired read budget still returns what it read
// instead of the outer deadline discarding the cycle. The snapshot walk is not
// part of it: it runs in its own loop (walkSnapshotsLoop).
const collectNamespaceBudget = CephCollectionBudget + cephcontract.RadosCommandTimeout

// CephAutoCollector runs periodic state collection across all detected namespaces.
type CephAutoCollector struct {
	mgr       *CephConnManager
	collector *CephStateCollector
	logger    *slog.Logger
	interval  time.Duration
	// mu guards lifecycle state. The collector is single-use: Start runs it
	// once, and the run ends after the loops and the connection cleanup
	// finish, with the cleanup's error. A Stop whose context expires first
	// returns early; a repeated Stop joins the same run and gets its result.
	mu      sync.Mutex
	started bool
	stopped bool // set by Stop; a later Start returns errStopped
	// shutdownCtx is the first Stop's context, which bounds the connection
	// cleanup; nil until Stop.
	shutdownCtx context.Context
	runner      background.Runner
	updates     <-chan struct{}
	// per-resource change notification
	changes           chan CephResourceChange
	changeSendTimeout time.Duration
	// forceEpoch counts ForceFullRescan calls (a reporting reconnect or a
	// dropped RADOS change, when emitted events may have been lost). Every
	// namespace owes a full scan until it completes one that started at the
	// current epoch. Each namespace settles its own debt: a collector-wide flag
	// kept every healthy namespace full-scanning on every tick while one
	// sibling could not complete.
	forceEpoch atomic.Uint64
	// fullScanInterval is the longest a namespace's periodic collects let
	// pass between its full scans (fullScanDue).
	fullScanInterval time.Duration
	// namespaces is the per-namespace bookkeeping. Only the run goroutine
	// touches it.
	namespaces map[string]*nsState
	// pgScrubRepublish is the minimum gap between republishing a PG inventory
	// whose only change is background scrub/snaptrim work.
	pgScrubRepublish time.Duration
	// clockRefresh is the minimum gap between two sends of a resource whose
	// payload a collect reads unchanged only to move the API's clock for it:
	// the clock-only confirmation of a published PG inventory (confirmPG) and
	// the re-send of an unchanged clockResources payload.
	clockRefresh time.Duration
	// pgConfirmOK is set while the API the report stream is connected to
	// advertised pginventory.ConfirmCapability. Until then (and again after a
	// reconnect to an API that does not) no confirmation part is sent: an API
	// that does not know it fails the part and marks its batch failed.
	pgConfirmOK atomic.Bool
	// walkWake asks the snapshot walk loop for a round now, after a collect
	// nudge (capacity 1: a pending wake covers any number).
	walkWake chan struct{}
}

// nsState is one namespace's collection bookkeeping, in one entry rather
// than parallel maps so pruning a namespace cannot leave part of it behind.
type nsState struct {
	// digests maps a resource to the digest of its last queued change.
	digests map[string]string
	// lastFullScan is when the namespace's last full scan shipped, every
	// change it built queued, partial or not (zero: none yet, so the first
	// collect is a full scan). It is per namespace: a collector-wide stamp
	// gave only the first namespace of each window a full scan, and
	// incremental scans skip unchanged resources, so the API's freshness
	// guards marked healthy daemons elsewhere stale.
	lastFullScan time.Time
	// pg is the last PG inventory that fully queued (nil: none).
	pg *pgPublication
	// clockSent is when each of clockResources last queued for the namespace.
	clockSent map[string]time.Time
	// resyncedEpoch is the forceEpoch read at the start of the namespace's
	// last full scan that shipped.
	resyncedEpoch uint64
}

// state returns ns's bookkeeping, creating it on first use.
func (ac *CephAutoCollector) state(ns string) *nsState {
	st := ac.namespaces[ns]
	if st == nil {
		st = &nsState{digests: make(map[string]string)}
		ac.namespaces[ns] = st
	}
	return st
}

// pgScrubRepublishInterval rate-limits PG inventories that differ only in
// scrubbing, deep or snaptrim tokens. Scrubs start and finish constantly on a
// healthy cluster; without it every collect re-shipped the whole PG map.
const pgScrubRepublishInterval = 5 * time.Minute

// clockRefreshInterval is how often a collect that reads a resource again,
// unchanged, tells the API so: a PG inventory by a part with no PGs (confirmPG),
// each of clockResources by its unchanged payload. A source's clock on the API
// is then never older than this plus one collect interval (75 s at the default
// 30 s), inside the 2-minute bound the OSD lifecycle plan puts on every clock
// it reads. The gap is not the collect interval, so a collect that comes a
// few milliseconds early is not skipped, which would double the age.
const clockRefreshInterval = 45 * time.Second

// clockResources are the resources whose API-side clock (status._rados_reported_at)
// the API reads as a sign of life. The OSD map, `osd df` and the CRUSH map gate a
// plan that must read all of them within 2 minutes (the OSD lifecycle plan); the
// monitors' status (cluster_status, the API's cluster_dump) is the clock a
// cluster that stopped reporting is judged by, 3 minutes after it last moved for
// an agent that confirms its clocks (ceph-inventory-reads criterion 44). On an
// idle cluster their payloads do not change, and an unchanged payload is
// otherwise sent only by the 10-minute full scan, so each is re-sent, tagged
// "_refresh", every clockRefresh. `ceph status` usually changes at every collect
// (its counters move), but the 3-minute bound must not rest on that.
var clockResources = map[string]bool{"osd_dump": true, "osd_df": true, "osd_crush_dump": true, "cluster_status": true}

// pgPublication is what the last fully queued PG inventory looked like.
type pgPublication struct {
	rawDigest      string // exact pgs_brief bytes
	materialDigest string // rows with background-work tokens removed
	publishedAt    time.Time
	generation     string    // the id of the generation the API holds from this publication
	fsid           string    // the Ceph identity it was published under
	confirmedAt    time.Time // the last publication or clock-only confirmation
}

// NewCephAutoCollector builds the collector. interval (ceph_collect_interval)
// and changeBufferSize (discovery.change_buffer_size) are validated settings:
// the configuration resolves a 0 to its declared default, so both are positive.
func NewCephAutoCollector(mgr *CephConnManager, collector *CephStateCollector, logger *slog.Logger, interval time.Duration, changeBufferSize int) *CephAutoCollector {
	if logger == nil {
		logger = slog.Default()
	}
	baseLogger := logging.Component(logger, "ceph_auto_collector")
	return &CephAutoCollector{
		mgr:               mgr,
		collector:         collector,
		logger:            baseLogger,
		interval:          interval,
		changes:           make(chan CephResourceChange, changeBufferSize),
		changeSendTimeout: 2 * time.Second,
		fullScanInterval:  10 * time.Minute, // Full scan every 10 minutes
		namespaces:        make(map[string]*nsState),
		pgScrubRepublish:  pgScrubRepublishInterval,
		clockRefresh:      clockRefreshInterval,
		walkWake:          make(chan struct{}, 1),
	}
}

// AcceptPGConfirmations records whether the API the report stream is now
// connected to advertised pginventory.ConfirmCapability. The reporting service
// calls it with every negotiation, false included, before it sends anything on
// the stream.
func (ac *CephAutoCollector) AcceptPGConfirmations(ok bool) { ac.pgConfirmOK.Store(ok) }

// ForceFullRescan makes every namespace owe a full scan that re-emits its
// complete state regardless of digests, until it completes one (see
// forceEpoch). Called after a reporting-stream reconnect: events emitted
// before the disconnect may have been dropped, and without this the digest
// cache would keep the API stale until the next periodic full scan window.
func (ac *CephAutoCollector) ForceFullRescan() { ac.forceEpoch.Add(1) }

// CollectNow nudges every collectable namespace, so a resync it owes is not
// left for the next tick. Nudges still pending coalesce.
func (ac *CephAutoCollector) CollectNow() {
	for _, ns := range ac.mgr.CollectableNamespaces() {
		ac.mgr.notifyUpdate(ns)
	}
}

// Changes returns a channel to consume resource events when they change relative to the last per-namespace digest.
func (ac *CephAutoCollector) Changes() <-chan CephResourceChange { return ac.changes }

// Name is the collector's name as a component of the agent's Ceph group.
func (ac *CephAutoCollector) Name() string { return "ceph_auto_collector" }

// Start starts the collector once. A repeated Start while it runs is a no-op;
// a Start after Stop, or after the run ended with its context, returns
// errStopped.
func (ac *CephAutoCollector) Start(ctx context.Context) error {
	ac.mu.Lock()
	defer ac.mu.Unlock()
	if ac.stopped || ac.started {
		if !ac.stopped && ac.runner.Running() {
			return nil
		}
		return errStopped
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	ac.updates = ac.mgr.Updates()
	if err := ac.runner.Start(ctx, ac.runOnce); err != nil {
		return err
	}
	ac.started = true
	return nil
}

// runOnce is the collector's run: the collection and snapshot walk loops
// until ctx ends, then the connection cleanup, whose error it returns.
func (ac *CephAutoCollector) runOnce(ctx context.Context) error {
	// The snapshot walk has its own loop, so a walk that takes minutes on a
	// large cluster never holds up collection. It ends with ctx, before the
	// connections it uses are closed.
	walked := make(chan struct{})
	go func() {
		defer close(walked)
		ac.walkSnapshotsLoop(ctx)
	}()
	observed := make(chan struct{})
	go func() {
		defer close(observed)
		ac.observeMirroringLoop(ctx)
	}()
	ac.run(ctx)
	<-walked
	<-observed
	ac.mu.Lock()
	closeCtx := ac.shutdownCtx //nolint:contextcheck // the stop's own budget (StopContext) bounds the close, not the run's ended context
	ac.mu.Unlock()
	if closeCtx == nil {
		var cancelClose context.CancelFunc
		closeCtx, cancelClose = context.WithTimeout(context.WithoutCancel(ctx), cephcontract.RadosCommandTimeout+5*time.Second)
		defer cancelClose()
	}
	err := ac.collector.CloseConnections(closeCtx)
	// A cancelled admission left the cache untouched: finish the cleanup
	// without the deadline, so the run ends only once its connections are
	// closed.
	if err != nil && closeCtx.Err() != nil {
		err = errors.Join(err, ac.collector.CloseConnections(context.WithoutCancel(closeCtx)))
	}
	return err
}

// Stop cancels the collector and waits, within ctx, for its loop and its
// connection cleanup. It returns the cleanup's error; a Stop before Start
// returns nil.
func (ac *CephAutoCollector) Stop(ctx context.Context) error {
	ac.mu.Lock()
	ac.stopped = true
	if ac.shutdownCtx == nil {
		ac.shutdownCtx = ctx
	}
	ac.mu.Unlock()
	if err := ac.runner.Stop(ctx); err != nil {
		return fmt.Errorf("stop Ceph collector: %w", err)
	}
	return nil
}

func (ac *CephAutoCollector) run(ctx context.Context) {
	ticker := time.NewTicker(ac.interval)
	defer ticker.Stop()
	ac.logger.Debug("starting periodic collection", "interval", ac.interval)
	for {
		select {
		case <-ctx.Done():
			return
		case <-ac.updates:
			// Each namespace nudged since the last take is collected once,
			// however many nudges it had.
			for _, ns := range ac.mgr.takeUpdates() {
				if ctx.Err() != nil {
					return
				}
				background.Recover(ac.logger, "ceph", "collect", func() { ac.collectNamespace(ctx, ns) })
				ac.wakeSnapshotWalk()
			}
		case <-ticker.C:
			background.Recover(ac.logger, "ceph", "collect", func() { ac.collectAll(ctx) })
		}
	}
}

// walkSnapshotsLoop runs the snapshot inventory walk off the collection
// goroutine: at start, every collect interval, after a collect nudge and after
// a snapshot removal, each collectable namespace whose walk is due gets one
// round (CephStateCollector.walkSnapshots). A round that publishes a new
// inventory nudges a collect of its namespace, which ships it.
func (ac *CephAutoCollector) walkSnapshotsLoop(ctx context.Context) {
	ticker := time.NewTicker(ac.interval)
	defer ticker.Stop()
	removals := ac.collector.epochs.Requests()
	for {
		for _, ns := range ac.mgr.CollectableNamespaces() {
			if ctx.Err() != nil {
				return
			}
			background.Recover(ac.logger, "ceph", "snapshot_walk", func() {
				if ac.collector.walkSnapshots(ctx, ns) {
					ac.mgr.notifyUpdate(ns)
				}
			})
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		case <-ac.walkWake:
		case <-removals:
		}
	}
}

// mirroringPoll is how often the mirroring loop looks for a namespace whose
// observation is due (mirroring.Cadence).
const mirroringPoll = 15 * time.Second

// observeMirroringLoop takes the mirroring observation of every collectable
// namespace on its own cadence, off the collection goroutine. An observation
// it stored nudges a collect of its namespace, which ships it.
func (ac *CephAutoCollector) observeMirroringLoop(ctx context.Context) {
	background.Every(ctx, mirroringPoll, true, ac.logger, "ceph", "mirroring", func(ctx context.Context) {
		for _, ns := range ac.mgr.CollectableNamespaces() {
			if ctx.Err() != nil {
				return
			}
			if ac.collector.observeMirroring(ctx, ns) {
				ac.mgr.notifyUpdate(ns)
			}
		}
	})
}

// wakeSnapshotWalk asks the walk loop for a round without waiting for it.
func (ac *CephAutoCollector) wakeSnapshotWalk() {
	select {
	case ac.walkWake <- struct{}{}:
	default:
	}
}

// collectNamespace collects and emits one namespace's state. It returns true
// only when a full scan shipped: Collect succeeded and every change it built
// was queued, which is also what settles the namespace's owed forced resync.
// A required read that failed does not keep it from shipping: that resource
// is retried on its own (forgetUnread). A nudge-driven collect honours a
// pending resync like a periodic one.
func (ac *CephAutoCollector) collectNamespace(parentCtx context.Context, ns string) bool {
	return ac.collectNamespaceWith(parentCtx, ns, nil)
}

// collectNamespaceWith is collectNamespace with a Node listing shared across
// a cycle's namespaces; nil lists them for this namespace alone.
func (ac *CephAutoCollector) collectNamespaceWith(parentCtx context.Context, ns string, nodes *capacityNodes) bool {
	ctx, cancel := context.WithTimeout(parentCtx, collectNamespaceBudget)
	defer cancel()

	// Read before collecting: a ForceFullRescan that lands during this cycle
	// may cover changes this scan already missed, so it stays owed.
	epoch := ac.forceEpoch.Load()
	snap, err := ac.collector.collect(ctx, ns, nodes)
	if err != nil {
		ac.logger.Warn("error collecting ceph state", "namespace", ns, "error", err)
		return false
	}

	// Determine if we need a full scan (per namespace). lastFullScan and
	// resyncedEpoch are recorded AFTER the emission loop below, and only if
	// nothing was dropped.
	st := ac.state(ns)
	needFullScan := st.resyncedEpoch < epoch || ac.fullScanDue(st)
	scanType := "incremental"
	if needFullScan {
		scanType = "full_ceph"
		ac.logger.Info("starting full ceph scan", "namespace", ns, "interval", ac.fullScanInterval)
	}
	digestsNS := st.digests

	// A full scan whose required reads did not all succeed is partial: the
	// resources it did read are still emitted, and once its changes are
	// queued it spends the window and settles the forced resync, like a
	// complete one. The reads that failed are retried one by one
	// (forgetUnread). Holding the window made every collect re-send every
	// resource and PG part for as long as one read kept failing. Nothing on
	// the wire marks a scan complete: the API cleans RADOS rows by its own
	// sweep, never on a collector signal.
	partial := len(snap.MissingRequired) > 0
	if needFullScan && partial {
		ac.logger.Warn("full ceph scan is partial: required reads failed; each is sent once read again",
			"namespace", ns, "missing", snap.MissingRequired)
	}

	resources := cephcontract.SnapshotResources(snap)
	if needFullScan {
		forgetUnread(st, snap, resources)
	}
	changesToEmit := ac.buildResourceChanges(ns, snap, resources, digestsNS, needFullScan, scanType)
	changesToEmit, pgNext := ac.appendPGChanges(ns, snap, changesToEmit, needFullScan, scanType)
	// The send waits on parentCtx, not the namespace budget: an expired budget
	// must not drop changes the buffer has room for (see queueChange).
	dropped, pgDropped := ac.emitResourceChanges(parentCtx, ns, changesToEmit, digestsNS, scanType)
	if pgNext != nil && !pgDropped {
		st.pg = pgNext
	}
	ac.finishNamespaceScan(ns, needFullScan, dropped, partial, len(changesToEmit))
	shipped := needFullScan && !dropped
	if shipped {
		st.resyncedEpoch = epoch
	}
	return shipped
}

// fullScanDue reports whether st's periodic full scan is due: from the first
// collect after which the next periodic one would come more than
// fullScanInterval after the last full scan shipped. Checking the window alone
// let the tick that came just short of it wait a whole interval more: at a
// 5-minute collect interval full scans came 15 minutes apart, at or past the
// API's 15-minute freshness for the RADOS health sources and the capacity
// census, which an unchanged census only gets from a full scan. At an
// interval as long as the window, every collect is a full scan.
func (ac *CephAutoCollector) fullScanDue(st *nsState) bool {
	// Subtract, not add: time.Since of the zero stamp saturates at the
	// largest Duration, and adding the interval to it would wrap negative.
	return time.Since(st.lastFullScan) > ac.fullScanInterval-ac.interval
}

// forgetUnread runs in a full scan. It drops the digest of every resource the
// scan has nothing to publish for (its read failed, was skipped, or returned
// nothing), and the PG publication when `pg dump` was not read, so each goes
// out on the next collect that reads it, whatever its content and full scan
// or not. The scan spends its window without that refresh, and the API's copy
// may be older than its 15-minute freshness by then (the RADOS health
// sources, the capacity census); waiting for the next full scan would leave
// it stale for up to another window. A read that fails between full scans
// missed no refresh and forgets nothing: forgetting it made a read that fails
// every other collect (a `pg dump` that times out) resend its unchanged
// resource, the whole PG generation included, on every success.
func forgetUnread(st *nsState, snap CephStateSnapshot, resources []cephcontract.SnapshotResource) {
	for _, r := range resources {
		if len(r.Payload) == 0 {
			delete(st.digests, r.Name)
		}
	}
	if len(snap.PGInventory) == 0 {
		st.pg = nil
	}
}

// buildResourceChanges builds, in table order (parents first), a change for
// every resource whose digest differs from the one last queued (none: never
// sent, or forgotten), and on a full scan for every other resource too,
// tagged "_refresh". Every change is UPDATED: the API's processors treat a
// first sighting and a change alike. No DELETED detection: the resource table
// is a fixed literal, so a key can never disappear from it; stale rows on the
// API side are reclaimed by its own cleanup sweep.
func (ac *CephAutoCollector) buildResourceChanges(ns string, snap CephStateSnapshot, resources []cephcontract.SnapshotResource, digests map[string]string, fullScan bool, scanType string) []CephResourceChange {
	var changes []CephResourceChange
	st := ac.state(ns)
	for _, resource := range resources {
		res, payload := resource.Name, resource.Payload
		d := resourceDigest(res, payload)
		if d == "" {
			// Avoid emitting events with an empty payload
			ac.logger.Debug("skipping empty payload", "namespace", ns, "resource", res)
			continue
		}
		changeScanType := scanType
		switch {
		case digests[res] != d:
			ac.logger.Debug("detected ceph resource change", "namespace", ns, "resource", res)
		case fullScan:
			// The "_refresh" suffix lets the API keep its freshness bump
			// (last_reported_at) without broadcasting resource_changed;
			// otherwise every 10-minute full scan fires a ~30-kind
			// notification on a completely idle cluster and every open tab
			// refetches everything.
			changeScanType = scanType + "_refresh"
			ac.logger.Debug("reporting unchanged ceph resource in full scan", "namespace", ns, "resource", res)
		case clockResources[res] && time.Since(st.clockSent[res]) >= ac.clockRefresh:
			// Unchanged, but the API's clock for it is due: re-send it as a
			// refresh (no resource_changed broadcast), see clockResources.
			changeScanType = scanType + "_refresh"
		default:
			continue
		}
		changes = append(changes, CephResourceChange{
			Namespace:   ns,
			CollectedAt: snap.CollectedAt,
			Resource:    res,
			Payload:     payload,
			Digest:      d,
			ChangeType:  agentwire.ChangeUpdated,
			ScanType:    changeScanType,
			MessageID:   uuid.New().String(),
		})
	}
	return changes
}

// appendPGChanges appends the PG inventory parts when they are due, and
// returns the publication to record once every part queued (nil when nothing
// was appended). A complete PG map is split before protobuf encoding; a
// dropped part leaves the previous publication, so the next cycle retries it
// whole. Due means: the material state changed (any token other than
// scrubbing, deep, snaptrim or snaptrim_wait, or a PG's identity, up or acting
// set); or only background work changed and pgScrubRepublish has passed since
// the last publication; or a full scan. A full scan re-sending an unchanged
// inventory is tagged "_refresh", so the API refreshes it without
// broadcasting resource_changed. A collect that reads the published inventory
// again without publishing it (unchanged, or changed in background work only
// within the republish interval) confirms it with a clock-only part at most
// every clockRefresh (confirmPG), so the API's clock for the inventory follows the
// last read and not the last change.
func (ac *CephAutoCollector) appendPGChanges(ns string, snap CephStateSnapshot, changes []CephResourceChange, fullScan bool, scanType string) ([]CephResourceChange, *pgPublication) {
	rawDigest := computeDigest(snap.PGInventory)
	if rawDigest == "" {
		return changes, nil
	}
	var status struct {
		FSID string `json:"fsid"`
	}
	_ = json.Unmarshal(snap.ClusterStatus, &status)
	st := ac.state(ns)
	prev, published := pgPublication{}, st.pg != nil
	if published {
		prev = *st.pg
		if prev.fsid != status.FSID {
			// A different cluster answers under this namespace: the previous
			// publication belongs to another identity and cannot be confirmed.
			prev, published = pgPublication{}, false
		}
	}
	if !fullScan && published && prev.rawDigest == rawDigest {
		return ac.confirmPG(ns, snap, changes, prev, scanType)
	}
	parts, splitErr := splitPGInventory(snap.PGInventory, status.FSID, snap.CollectedAt)
	if splitErr != nil {
		ac.logger.Warn("invalid PG inventory; retaining previous observation", "namespace", ns, "error", splitErr)
		return changes, nil
	}
	now := time.Now()
	next := &pgPublication{rawDigest: rawDigest, materialDigest: pgMaterialDigest(parts), publishedAt: now, generation: parts[0].Generation, fsid: status.FSID, confirmedAt: now}
	material := !published || prev.materialDigest != next.materialDigest
	backgroundOnly := !material && prev.rawDigest != rawDigest
	changeScanType := scanType
	switch {
	case material:
	case backgroundOnly && (fullScan || now.Sub(prev.publishedAt) >= ac.pgScrubRepublish):
	case fullScan:
		changeScanType = scanType + "_refresh"
	default:
		return ac.confirmPG(ns, snap, changes, prev, scanType)
	}
	pgParts := make([]CephResourceChange, 0, len(parts))
	for _, part := range parts {
		payload, marshalErr := json.Marshal(part)
		if marshalErr != nil {
			ac.logger.Warn("invalid PG inventory part; retaining previous observation", "namespace", ns, "error", marshalErr)
			return changes, nil
		}
		pgParts = append(pgParts, CephResourceChange{Namespace: ns, CollectedAt: snap.CollectedAt, Resource: cephcontract.PGInventoryResource, Payload: payload, Digest: rawDigest, ChangeType: agentwire.ChangeUpdated, ScanType: changeScanType, MessageID: uuid.NewString()})
	}
	return append(changes, pgParts...), next
}

// confirmPG appends, when clockRefresh has passed since the publication was last
// sent or confirmed, a part that names the published generation and carries no
// PGs: this collect read the inventory again and it still stands. The API moves
// that generation's clock to the read without rewriting its rows or
// broadcasting resource_changed (the scan type is "_refresh"). Without it an
// idle cluster's inventory clock moved only with the 10-minute full scan, and
// the OSD lifecycle plan called it stale for most of every 10 minutes. It
// returns the publication to record once the part queued (nil when nothing was
// appended). A confirmation the API cannot match to its active generation does
// nothing there; the next full scan resends the whole inventory. Nothing is
// confirmed until the API has advertised it understands one (pgConfirmOK).
func (ac *CephAutoCollector) confirmPG(ns string, snap CephStateSnapshot, changes []CephResourceChange, prev pgPublication, scanType string) ([]CephResourceChange, *pgPublication) {
	now := time.Now()
	if prev.generation == "" || !ac.pgConfirmOK.Load() || now.Sub(prev.confirmedAt) < ac.clockRefresh {
		return changes, nil
	}
	at := snap.CollectedAt
	if at.IsZero() {
		at = now
	}
	payload, err := json.Marshal(pginventory.Part{Generation: prev.generation, FSID: prev.fsid, CollectedAt: at, Confirm: true})
	if err != nil {
		return changes, nil
	}
	next := prev
	next.confirmedAt = now
	return append(changes, CephResourceChange{Namespace: ns, CollectedAt: at, Resource: cephcontract.PGInventoryResource, Payload: payload, Digest: computeDigest(payload), ChangeType: agentwire.ChangeUpdated, ScanType: scanType + "_refresh", MessageID: uuid.NewString()}), &next
}

// pgBackgroundTokens are PG state tokens for routine background work. They
// never change a PG's urgency tier (ceph-health-signals) and flip constantly.
// snaptrim_error is damage, not background work, and is kept.
var pgBackgroundTokens = map[string]bool{"scrubbing": true, "deep": true, "snaptrim": true, "snaptrim_wait": true}

// pgMaterialDigest hashes every PG with its background-work tokens removed.
func pgMaterialDigest(parts []pginventory.Part) string {
	h := sha256.New()
	for _, part := range parts {
		for _, pg := range part.PGs {
			tokens := strings.Split(pg.State, "+")
			kept := tokens[:0]
			for _, token := range tokens {
				if !pgBackgroundTokens[token] {
					kept = append(kept, token)
				}
			}
			row, _ := json.Marshal(pginventory.PG{ID: pg.ID, State: strings.Join(kept, "+"), Acting: pg.Acting, Up: pg.Up, Primary: pg.Primary})
			h.Write(row)
			h.Write([]byte{'\n'})
		}
	}
	return hex.EncodeToString(h.Sum(nil))
}

func (ac *CephAutoCollector) emitResourceChanges(ctx context.Context, ns string, changes []CephResourceChange, digests map[string]string, scanType string) (bool, bool) {
	// Emit all changes. dropped tracks whether any change failed to queue: a false return means
	// every change was queued, and only then does a full scan spend the
	// namespace's window and settle its forced resync. Reporting success after
	// a full buffer swallowed the post-reconnect resync and left the API stale
	// until the 10-minute periodic scan. A dropped change also forgets its
	// resource's digest, so the next collect sends it whatever its content.
	dropped := false
	pgDropped := false
	for _, change := range changes {
		if pgDropped && change.Resource == cephcontract.PGInventoryResource {
			// The API publishes a PG generation only once every part arrived,
			// so the parts after a dropped one could never publish: each would
			// still wait up to the send timeout on this single collector
			// goroutine and take a queue slot and an API write for nothing.
			// The drop was counted and logged once, at the first part.
			continue
		}
		if ac.queueChange(ctx, change) {
			// Record the digest only once the change is actually queued. Writing it
			// at build time (before this send) meant a dropped send left the digest
			// stuck, suppressing the resource until the next 10-min full scan.
			if change.Resource != cephcontract.PGInventoryResource {
				digests[change.Resource] = change.Digest
			}
			if clockResources[change.Resource] {
				st := ac.state(ns)
				if st.clockSent == nil {
					st.clockSent = make(map[string]time.Time)
				}
				st.clockSent[change.Resource] = time.Now()
			}
			// Debug, not Info: ~23 lines per 30s collect was rotating the
			// container log in seconds.
			ac.logger.Debug("emitted ceph resource change",
				"namespace", ns,
				"resource", change.Resource,
				"change_type", change.ChangeType,
				"scan_type", scanType)
			continue
		}
		dropped = true
		metrics.CountDrop(metrics.DropCeph, "buffer_full")
		if change.Resource == cephcontract.PGInventoryResource {
			// The generation is not recorded as published (the caller keeps
			// the previous one), so the next collect resends it whole.
			pgDropped = true
			ac.logger.Warn("dropping the rest of this PG inventory generation due to full buffer; the next collect resends it whole",
				"namespace", ns)
			continue
		}
		delete(digests, change.Resource)
		ac.logger.Warn("dropping ceph resource change due to full buffer",
			"namespace", ns,
			"resource", change.Resource,
			"change_type", change.ChangeType)
	}
	return dropped, pgDropped
}

// queueChange queues one change. A buffer with room always takes it, whatever
// the state of ctx: a select between a ready send and an already-closed
// ctx.Done() picks at random, which dropped changes while the buffer was
// empty. Only a full buffer waits, for at most
// changeSendTimeout and never past ctx (the collector's lifetime).
func (ac *CephAutoCollector) queueChange(ctx context.Context, change CephResourceChange) bool {
	select {
	case ac.changes <- change:
		return true
	default:
	}
	if ctx.Err() != nil {
		return false
	}
	timer := time.NewTimer(ac.changeSendTimeout)
	defer timer.Stop()
	select {
	case ac.changes <- change:
		return true
	case <-timer.C:
		return false
	case <-ctx.Done():
		return false
	}
}

func (ac *CephAutoCollector) finishNamespaceScan(ns string, fullScan, dropped, partial bool, totalChanges int) {
	// Log full scan completion
	if fullScan {
		// Spend the namespace's full-scan window only once the scan actually
		// shipped. Stamping it before the emission loop meant a batch swallowed
		// by a full buffer still consumed the 10-minute window, so the real gap
		// became ~20 minutes — past the API's 15-minute orphanRADOSGrace, which
		// retracts resources it has not heard about. A partial scan ships: what
		// it could not read is retried per resource (forgetUnread).
		if !dropped {
			ac.state(ns).lastFullScan = time.Now()
		}
		ac.logger.Info("completed full ceph scan",
			"namespace", ns,
			"total_changes", totalChanges,
			"complete", !dropped && !partial,
			"partial", partial)
	}
}

func (ac *CephAutoCollector) collectAll(parentCtx context.Context) {
	monitored := ac.mgr.Namespaces()
	ac.pruneStaleNamespaces(parentCtx, monitored)
	// Once the pass is over, the namespaces no longer monitored lose their
	// connectivity readings and series, also when a removal raced a collect
	// whose reading landed after it.
	connectivity := ac.collector.connectivity
	defer func() { connectivity.retain(ac.mgr.Namespaces()) }()
	// One Node listing for the whole cycle, not one per namespace.
	nodes := &capacityNodes{}
	// Only namespaces whose connection material is complete: one still
	// missing its Secret or endpoints cannot be collected, so it is skipped,
	// not counted as a failed collect, and reads not_ready. Each collected
	// namespace settles its own owed resync (forceEpoch); one that fails
	// keeps owing it without making its siblings full-scan again.
	collectable := ac.mgr.CollectableNamespaces()
	for _, ns := range monitored {
		if !slices.Contains(collectable, ns) {
			connectivity.record(parentCtx, ns, connectivityNotReady, 0)
		}
	}
	for _, ns := range collectable {
		ac.collectNamespaceWith(parentCtx, ns, nodes)
	}
}

// pruneStaleNamespaces drops per-namespace bookkeeping for namespaces the conn
// manager no longer reports (their CephCluster was deleted, so the executor would
// fail anyway). Runs on the same goroutine as collectNamespace/run, so the map
// needs no locking.
func (ac *CephAutoCollector) pruneStaleNamespaces(ctx context.Context, active []string) {
	live := make(map[string]struct{}, len(active))
	for _, ns := range active {
		live[ns] = struct{}{}
	}
	for ns := range ac.namespaces {
		if _, ok := live[ns]; !ok {
			// The active list is a snapshot. Re-check after namespace admission so
			// a reappearing cluster retains its connection and digest state.
			released, err := ac.collector.ReleaseNamespace(ctx, ns)
			if err != nil {
				ac.logger.Warn("failed closing stale namespace connection", "namespace", ns, "error", err)
			}
			if !released {
				continue
			}
			delete(ac.namespaces, ns)
		}
	}
}
