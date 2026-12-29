package eventbased

import (
	"container/heap"
	"context"
	"errors"
	"maps"
	"regexp"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime/schema"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/chanutil"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/discover/core"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kube"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metrics"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/utils/background"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/agentwire"
)

// eventGVK is the core/v1 Event type.
var eventGVK = schema.GroupVersionKind{Group: "", Version: "v1", Kind: "Event"}

// eventScanLimit bounds how many events one scan REPORTS per namespace, keeping
// the report (and the API-side processing) bounded on event-busy clusters. It is
// applied after the allowlist filter to the events ranked least recently
// delivered, then oldest, first — so truncation defers the newest events to the
// next cycle instead of losing them. The scan still reads every page of the
// namespace's events (which is what makes filter-then-cap correct), but keeps
// only the eventScanLimit best ranked while it pages, never the whole listing.
const eventScanLimit = 500

// eventBatchSize bounds a single emitted event ChangeSet. The reporting queue
// DROPS any ChangeSet over 15MB outright (maxChangeSetBytes) rather than
// splitting it, and this scan's scope grows with the customer's namespace count
// — one unsplit set would eventually take every event down with it, including
// the Rook ones that used to arrive. Flushing at namespace boundaries caps a set
// at eventBatchSize + one namespace's eventScanLimit.
const eventBatchSize = 500

// runPeriodicEventScan periodically lists Kubernetes events and forwards them to
// the API as KubernetesEvent changes (an append-only operator timeline). It runs
// on its own cadence, decoupled from resource full-scans, so event volume never
// blocks resource discovery. It ticks at the full-scan interval, which Start
// has made positive (ensureScanTickers).
//
// It scans at once, and a scan that panics is recovered and counted; the next
// one runs. It ends with ctx, which Stop cancels.
func (d *EventBasedCephDiscoverer) runPeriodicEventScan(ctx context.Context) {
	background.Every(ctx, d.fullScanInterval, true, d.logger, "discover", "event_scan", d.scanEvents)
}

// scanScope is what the full scans published, as one immutable value. Each
// part has its own publication rule, so a scan replaces only the parts it
// may: the Rook namespace set when the sources that feed it succeeded
// (scan-cycle criterion 28), the storage allowlist and classes on every scan
// (publishStorageScope, criterion 25). Every part is nil until a scan
// published it.
type scanScope struct {
	// rookNamespaces is where the last scan saw a CephCluster or an admitted
	// operator. The periodic event scan reads it to scope its Event listing
	// instead of scraping every namespace on the customer cluster; it also
	// scopes the workload watchers and logtail.
	rookNamespaces []string
	// operatorOnly is the tracked namespaces that hold neither a CephCluster
	// nor a ceph-csi Driver or OperatorConfig CR, each with the selectors of
	// its admitted operators' Deployments: there, on-demand log reads read
	// only the operator's pods. Published with rookNamespaces.
	operatorOnly map[string][]labels.Selector
	// storageObjects is namespace -> "<kind>/<name>" for the CEPH-BACKED
	// PVCs / snapshots the scans saw (and those the watch recorded since,
	// claim_allowlist.go), plus their cluster-scoped contents under
	// "default". It is an allowlist, not just a scope: only these objects'
	// events may leave a tenant namespace. Only the event scan and the
	// on-demand log scope read it — the workload watchers must stay scoped to
	// rookNamespaces alone. Each entry holds the UID of the object the scan
	// listed (metadata.uid), empty when the scan cannot know it (the contents
	// bound to a snapshot): an Event of another incarnation of the name
	// carries another UID (isStorageEvent).
	storageObjects map[string]map[string]string
	// storageClasses is "<class kind>/<name>" -> Ceph-backed, for every
	// storage class the scans saw; the watch path reads it so a claim of a
	// known non-Ceph class queues no scan (knownNonCephClaim).
	storageClasses map[string]bool
	// failover is what decides the objects of mirroring failover's five kinds
	// (failoverScope); the watch path reads it.
	failover failoverScope
}

// currentScope returns the published scope; its zero value before any scan.
func (d *EventBasedCephDiscoverer) currentScope() scanScope {
	if s := d.scope.Load(); s != nil {
		return *s
	}
	return scanScope{}
}

// updateScope publishes a copy of the scope with change applied to it. The
// published value is never mutated, so readers need no lock.
func (d *EventBasedCephDiscoverer) updateScope(change func(*scanScope)) {
	for {
		prev := d.scope.Load()
		next := scanScope{}
		if prev != nil {
			next = *prev
		}
		change(&next)
		if d.scope.CompareAndSwap(prev, &next) {
			return
		}
	}
}

// publishTrackedNamespaces publishes the namespaces a full scan saw Rook in,
// and which of them only an operator makes tracked (operatorOnly). A namespace
// the scan could not decide (undecided) keeps its published membership, and
// its operator-only selectors with it.
func (d *EventBasedCephDiscoverer) publishTrackedNamespaces(set map[string]struct{}, operatorOnly map[string][]labels.Selector, undecided map[string]struct{}) {
	d.updateScope(func(s *scanScope) {
		nss := make([]string, 0, len(set))
		for ns := range set {
			nss = append(nss, ns)
		}
		only := maps.Clone(operatorOnly)
		for ns := range undecided {
			if _, decided := set[ns]; decided || !slices.Contains(s.rookNamespaces, ns) {
				continue
			}
			nss = append(nss, ns)
			if selectors, ok := s.operatorOnly[ns]; ok {
				if only == nil {
					only = map[string][]labels.Selector{}
				}
				only[ns] = selectors
			}
		}
		s.rookNamespaces, s.operatorOnly = nss, only
	})
}

// getRookNamespaces returns the published Rook namespaces, or nil if no scan
// has published them yet.
func (d *EventBasedCephDiscoverer) getRookNamespaces() []string {
	return d.currentScope().rookNamespaces
}

// getStorageNamespaces returns the published Ceph-backed storage object
// allowlist, or nil if no scan has published one yet.
func (d *EventBasedCephDiscoverer) getStorageNamespaces() map[string]map[string]string {
	return d.currentScope().storageObjects
}

// getStorageClasses returns the published storage classes, or nil if no scan
// has published them yet.
func (d *EventBasedCephDiscoverer) getStorageClasses() map[string]bool {
	return d.currentScope().storageClasses
}

// storageKind is everything written per kind of the storage objects Cefiro
// ships Events of, in one place: storageKinds. Adding a kind is one row; the
// allowlist, the Events' kind and API group, and the watch path's class check
// are all read from it.
type storageKind struct {
	kind  string
	group string // API group of the kind ("" = core), the group an Event must give
	// classKind is the class kind that decides whether an object is
	// Ceph-backed, classField the spec field naming it. Empty for the Rook
	// identity and multisite kinds (criteria 136 and 338 of object-storage.md),
	// which are Ceph-backed by their group alone.
	classKind, classField string
	// content is the cluster-scoped kind bound to the object, contentField the
	// status field naming it; recorded under "default" (collectCephStorageObject).
	content, contentField string
	// eventsOnly marks a kind whose Events ship (cluster-scoped contents, filed
	// under "default") but whose objects feed no allowlist by themselves.
	eventsOnly bool
}

// storageKinds is every kind whose Events may leave a tenant namespace.
// PersistentVolume is not one (OD-B28): a PV's reclaim failures matter once it
// is Released, when its claim, the only thing that names it here, is already gone.
var storageKinds = []storageKind{
	{kind: "PersistentVolumeClaim", classKind: "StorageClass", classField: "storageClassName"},
	{kind: "ObjectBucketClaim", group: objectBucketAPIGroup, classKind: bucketClassKind, classField: "storageClassName"},
	{kind: "CephObjectStoreUser", group: rookCephAPIGroup},
	{kind: "CephBucketTopic", group: rookCephAPIGroup},
	{kind: "CephBucketNotification", group: rookCephAPIGroup},
	{kind: "CephObjectRealm", group: rookCephAPIGroup},
	{kind: "CephObjectZoneGroup", group: rookCephAPIGroup},
	{kind: "CephObjectZone", group: rookCephAPIGroup},
	{kind: "VolumeSnapshot", group: snapshotAPIGroup, classKind: "VolumeSnapshotClass", classField: "volumeSnapshotClassName",
		content: "VolumeSnapshotContent", contentField: "boundVolumeSnapshotContentName"},
	{kind: "VolumeGroupSnapshot", group: groupSnapshotAPIGroup, classKind: "VolumeGroupSnapshotClass", classField: "volumeGroupSnapshotClassName",
		content: "VolumeGroupSnapshotContent", contentField: "boundVolumeGroupSnapshotContentName"},
	{kind: "VolumeSnapshotContent", group: snapshotAPIGroup, eventsOnly: true},
	{kind: "VolumeGroupSnapshotContent", group: groupSnapshotAPIGroup, eventsOnly: true},
}

// storageKindOf is the row of kind in storageKinds.
func storageKindOf(kind string) (storageKind, bool) {
	for _, k := range storageKinds {
		if k.kind == kind {
			return k, true
		}
	}
	return storageKind{}, false
}

// storageAllowlistSources are the kinds whose objects the storage allowlist
// names, each with the class kind it is classified through and the kind of
// the cluster-scoped content bound to it, recorded under "default"
// (collectCephStorageObject).
var storageAllowlistSources = func() (out []struct{ kind, classKind, content string }) {
	for _, k := range storageKinds {
		if !k.eventsOnly {
			out = append(out, struct{ kind, classKind, content string }{k.kind, k.classKind, k.content})
		}
	}
	return out
}()

// publishStorageScope publishes one scan's storage allowlist (objects), with
// the claim changes made while it ran, and storage classes, on every scan that
// ran its sources, partial or not (scan-cycle criterion 25). The allowlist is what this scan confirmed: the
// objects it listed and classified as Ceph-backed through the classes it
// listed (docs/specs/agent-data-scope.md, criterion 7). A listing that failed
// on its own narrows it to what the scan read before the failure, so a
// permanently failing kind ships none of its objects' events. A listing the
// scan's cut skipped or stopped (cut: a batch could not be sent, the read
// budget ended, the discoverer stopped) failed for none of those reasons: its
// kind keeps the entries published for it, with the bound contents
// (keepCutStorageObjects). The classes are published per class kind: one
// whose listing did not complete (listed) keeps the classes published for
// it, since they only decide a claim's watch event (claimBacking). The snapshot
// contents, which decide a snapshot whose class is gone, go the same way.
func (d *EventBasedCephDiscoverer) publishStorageScope(objects map[string]map[string]string, classes map[string]bool, listed, cut map[string]bool) {
	d.claims.mu.Lock()
	defer d.claims.mu.Unlock()
	// Only this publication and changeClaim write the allowlist, both under
	// claims.mu.
	cur := d.currentScope()
	nextClasses := nextStorageClasses(cur.storageClasses, classes, listed)
	objects = keepCutStorageObjects(objects, cur.storageObjects, cut)
	undecided := d.claims.replay(objects, nextClasses)
	retry := d.claims.failedAnew(listed, cut)
	d.updateScope(func(s *scanScope) {
		s.storageObjects = objects
		s.storageClasses = nextClasses
	})
	if undecided || retry {
		d.TriggerFullScan()
		return
	}
	for key, ceph := range nextClasses {
		if was, seen := cur.storageClasses[key]; ceph && seen && !was {
			// Events of this class were ignored while the scan ran.
			d.TriggerFullScan()
			break
		}
	}
}

// keepCutStorageObjects adds to one scan's allowlist (objects, which it owns)
// the published entries (prev) of each allowlist source whose listing the cut
// skipped or stopped, and of the contents bound to its objects.
func keepCutStorageObjects(objects, prev map[string]map[string]string, cut map[string]bool) map[string]map[string]string {
	kept := map[string]bool{}
	for _, src := range storageAllowlistSources {
		if cut[src.kind] {
			kept[src.kind] = true
			if src.content != "" {
				kept[src.content] = true
			}
		}
	}
	if len(kept) == 0 {
		return objects
	}
	for namespace, names := range prev {
		for name, uid := range names {
			if kind, _, _ := strings.Cut(name, "/"); kind != "" && kept[kind] {
				if objects[namespace] == nil {
					objects[namespace] = make(map[string]string)
				}
				// The pass's own read is newer than the published entry: a claim
				// recreated under the same name keeps its new UID.
				if _, read := objects[namespace][name]; !read {
					objects[namespace][name] = uid
				}
			}
		}
	}
	return objects
}

// nextStorageClasses is the storage classes publishStorageScope publishes,
// from the published ones (prev) and one scan's.
func nextStorageClasses(prev, classes map[string]bool, listed map[string]bool) map[string]bool {
	next := make(map[string]bool)
	for _, src := range storageAllowlistSources {
		for _, decider := range []string{src.classKind, src.content} {
			from := classes
			if !listed[decider] {
				from = prev
			}
			for key, ceph := range from {
				if kind, _, _ := strings.Cut(key, "/"); kind == decider {
					next[key] = ceph
				}
			}
		}
	}
	return next
}

// TrackedScope is what the last full scans published for the agent's read
// and log scopes (docs/specs/agent-data-scope.md), taken from ONE published
// scanScope, so its parts always agree: a namespace is never tracked by a
// newer scan and still operator-only by an older one, or the reverse.
type TrackedScope struct {
	// Rook is the tracked namespaces: the CephClusters' and the admitted
	// operators' (operator and CephCluster namespaces alike). logtail ships
	// them, so component logs ship even when no CephCluster (and thus no
	// RADOS connection) exists, e.g. a freshly installed operator.
	Rook []string
	// OperatorOnly is the tracked namespaces only an operator makes tracked,
	// each with the label selectors of its operator Deployments: on-demand
	// log reads there read only the pods those select.
	OperatorOnly map[string][]labels.Selector
	// Claims is the Ceph-backed PersistentVolumeClaims the last scan
	// confirmed (publishStorageScope), by namespace, names sorted. The
	// on-demand log scope reads the pods that mount one, so a volume's
	// consumers can be read from its page, and its namespaces join the
	// on-demand read scope. Entries for cluster-scoped kinds (recorded
	// against "default") do not count.
	Claims map[string][]string
}

// TrackedScope returns the published scope the read and log scopes are
// built from, read once; every part is empty before a scan published it.
func (d *EventBasedCephDiscoverer) TrackedScope() TrackedScope {
	s := d.currentScope()
	return TrackedScope{Rook: s.rookNamespaces, OperatorOnly: s.operatorOnly, Claims: storageClaims(s.storageObjects)}
}

// storageClaims is the claims of a storage allowlist, by namespace, names
// sorted (TrackedScope.Claims).
func storageClaims(objects map[string]map[string]string) map[string][]string {
	var res map[string][]string
	for ns, names := range objects {
		for name := range names {
			if claim, ok := strings.CutPrefix(name, "PersistentVolumeClaim/"); ok {
				if res == nil {
					res = map[string][]string{}
				}
				res[ns] = append(res[ns], claim)
			}
		}
	}
	for ns := range res {
		slices.Sort(res[ns])
	}
	return res
}

// storageEventKinds are the involvedObject kinds whose events are Cefiro's
// business inside a tenant namespace (storageKinds). VolumeSnapshotContent is
// cluster-scoped, so its events (where csi-snapshotter reports
// CreateSnapshotError) are recorded against the "default" namespace rather than
// the snapshot's.
var storageEventKinds = func() map[string]struct{} {
	out := make(map[string]struct{}, len(storageKinds))
	for _, k := range storageKinds {
		out[k.kind] = struct{}{}
	}
	return out
}()

// storageEventGroup is the API group the involvedObject of a storage Event of
// this kind must carry: empty for the core PersistentVolumeClaim.
func storageEventGroup(kind string) string {
	k, _ := storageKindOf(kind)
	return k.group
}

// isStorageEvent reports whether an Event targets one of OUR storage objects:
// the kind and the name must match, and so must the object's identity. The
// name allowlist is what keeps another team's PVCs in a shared namespace off
// the SaaS; the kind check is what stops an unrelated Pod that happens to
// share a name with one of ours from riding along on it.
//
// Identity, in two parts. An Event whose involvedObject.uid is set and differs
// from the UID the allowlist holds for the name is about another object that
// reuses it (a Ceph-backed claim deleted and recreated on a foreign class
// before the next scan published): it does not ship. An Event with no UID, or
// an entry the scan could not give one, keeps the kind-and-name rule. The API
// group is checked when the Event gives its apiVersion; one without it
// is accepted only for the core PersistentVolumeClaim (which has no other
// group) or when its UID equals the entry's, since a missing apiVersion is
// otherwise how a same-kind object of a foreign group would pass.
func isStorageEvent(obj map[string]interface{}, allowed map[string]string) bool {
	kind, _, _ := unstructured.NestedString(obj, "involvedObject", "kind")
	if _, ok := storageEventKinds[kind]; !ok {
		return false
	}
	name, _, _ := unstructured.NestedString(obj, "involvedObject", "name")
	known, ok := allowed[kind+"/"+name]
	if !ok {
		return false
	}
	uid, _, _ := unstructured.NestedString(obj, "involvedObject", "uid")
	if uid != "" && known != "" && uid != known {
		return false
	}
	expected := storageEventGroup(kind)
	apiVersion, _, _ := unstructured.NestedString(obj, "involvedObject", "apiVersion")
	if apiVersion == "" {
		return expected == "" || (uid != "" && uid == known)
	}
	return schema.FromAPIVersionAndKind(apiVersion, kind).Group == expected
}

// eventTimestamp extracts an event's effective time: series.lastObservedTime
// (a repeating events.k8s.io event, whose lastTimestamp is null), then
// lastTimestamp, falling back to eventTime (events.k8s.io style, the first
// occurrence) then metadata.creationTimestamp.
// Zero when none parses — such events are always (re-)shipped.
func eventTimestamp(obj map[string]interface{}) time.Time {
	for _, path := range [][]string{{"series", "lastObservedTime"}, {"lastTimestamp"}, {"eventTime"}, {"metadata", "creationTimestamp"}} {
		if s, ok, _ := unstructured.NestedString(obj, path...); ok && s != "" {
			if t, err := time.Parse(time.RFC3339, s); err == nil {
				return t
			}
		}
	}
	return time.Time{}
}

// eventScanWorkers bounds concurrent per-namespace Event listings during one
// scanEvents cycle so clusters with 100+ tenant namespaces finish within a few
// apiserver round trips instead of N serial RTTs.
const eventScanWorkers = 16

// eventNamespaceTask is one namespace's read-only input to a scan worker.
type eventNamespaceTask struct {
	namespace string
	allowed   map[string]string
	previous  map[string]time.Time
}

// namespaceEventScan is the result of paging and ranking one namespace's
// events without touching shared discoverer state.
type namespaceEventScan struct {
	namespace string
	listed    int
	matched   int
	retained  map[string]time.Time
	sorted    []rankedEvent
	err       error
}

// scanEvents replays retained Kubernetes events, prioritizing the least recently
// delivered ones. Enqueuing locally is not a persistence ACK. Repeated delivery
// lets later scans recover downstream drops while the API upserts by identity.
// Scope is restricted to Rook and the recorded Ceph-backed storage objects.
func (d *EventBasedCephDiscoverer) scanEvents(ctx context.Context) {
	rookNS := d.getRookNamespaces()
	if len(rookNS) == 0 {
		// No full scan has recorded a Rook namespace yet (or the cluster has no
		// CephCluster/operator). Nothing operationally relevant to report, and a
		// cluster-wide scrape would ship every namespace's events to the SaaS —
		// so skip until a full scan populates the scope. The history of the
		// previous scope goes with it: it is only this goroutine's to keep.
		clear(d.eventDelivery)
		return
	}

	// Scope: every Rook namespace (all events — pod/daemon lifecycle IS the
	// operator timeline) plus every tenant namespace holding a PVC or snapshot,
	// where only those objects' own events ship. Without the tenant namespaces a
	// PVC/snapshot stuck in Pending had no reason anywhere in Cefiro: the
	// provisioner's ProvisioningFailed lands in the app's namespace, not Rook's.
	// A Rook namespace ships everything (nil allowlist); a tenant namespace ships
	// only the Ceph-backed objects the published allowlist records there.
	storage := d.getStorageNamespaces()
	scope := make(map[string]map[string]string, len(rookNS)+len(storage))
	for ns, allowed := range storage {
		scope[ns] = allowed
	}
	for _, ns := range rookNS {
		scope[ns] = nil // nil = unfiltered, and it overrides any tenant entry
	}
	// Events about CLUSTER-scoped objects are filed in "default" (the recorder
	// substitutes it for the empty reference namespace), so VolumeSnapshotContent
	// — where the CSI snapshotter reports why a snapshot never became ready —
	// lands there regardless of where its snapshot lives. The full scan records
	// those companion names under "default" for exactly this, which is why the
	// loop above already covers it; with nothing of ours recorded there,
	// "default" is simply not scanned.

	tasks := make([]eventNamespaceTask, 0, len(scope))
	for ns, allowed := range scope {
		tasks = append(tasks, eventNamespaceTask{
			namespace: ns,
			allowed:   allowed,
			previous:  d.eventDelivery[ns],
		})
	}
	slices.SortFunc(tasks, func(a, b eventNamespaceTask) int { return strings.Compare(a.namespace, b.namespace) })

	batch := newEventBatch()
	if !d.scanEventNamespaces(ctx, tasks, batch) {
		return
	}
	d.flushEventChanges(ctx, batch)

	// Only this scan goroutine owns delivery history. Bound it to current scope.
	for ns := range d.eventDelivery {
		if _, ok := scope[ns]; !ok {
			delete(d.eventDelivery, ns)
		}
	}
}

type eventScanPool struct {
	d       *EventBasedCephDiscoverer
	parent  context.Context
	scanCtx context.Context
	cancel  context.CancelFunc
	tasks   []eventNamespaceTask
	batch   *eventBatch
	next    atomic.Int64
	mu      sync.Mutex
	stopped bool
}

func (d *EventBasedCephDiscoverer) scanEventNamespaces(ctx context.Context, tasks []eventNamespaceTask, batch *eventBatch) bool {
	scanCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	pool := &eventScanPool{d: d, parent: ctx, scanCtx: scanCtx, cancel: cancel, tasks: tasks, batch: batch}
	workers := min(eventScanWorkers, len(tasks))
	var wg sync.WaitGroup
	wg.Add(workers)
	for range workers {
		go func() {
			defer wg.Done()
			background.Recover(d.logger, "discover", "event_scan", pool.runWorker)
		}()
	}
	wg.Wait()
	return !pool.stopped
}

func (p *eventScanPool) runWorker() {
	for {
		if p.scanCtx.Err() != nil {
			return
		}
		i := int(p.next.Add(1) - 1)
		if i >= len(p.tasks) {
			return
		}
		res := p.d.collectNamespaceEvents(p.scanCtx, p.tasks[i])
		if res.err != nil {
			if p.scanCtx.Err() != nil && errors.Is(res.err, context.Canceled) {
				return
			}
			p.d.logger.Warn("failed to list kubernetes events", "namespace", res.namespace, "error", res.err)
			continue
		}
		if !p.merge(res) {
			return
		}
	}
}

func (p *eventScanPool) merge(res namespaceEventScan) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.stopped {
		return false
	}
	if !p.d.applyNamespaceEvents(p.parent, res, p.batch) {
		p.stopped = true
		p.cancel()
		return false
	}
	return true
}

func (d *EventBasedCephDiscoverer) collectNamespaceEvents(ctx context.Context, task eventNamespaceTask) namespaceEventScan {
	res := namespaceEventScan{
		namespace: task.namespace,
		retained:  map[string]time.Time{},
	}
	kept := &rankedEvents{}
	res.err = d.forEachResourcePage(ctx, nil, eventGVK, kube.ListOptions{Namespace: task.namespace}, func(page *unstructured.UnstructuredList) error {
		for i := range page.Items {
			res.listed++
			obj := page.Items[i]
			if task.allowed != nil && !isStorageEvent(obj.Object, task.allowed) {
				continue
			}
			key := eventDeliveryKey(obj)
			res.retained[key] = task.previous[key]
			kept.offer(rankedEvent{obj: obj, key: key, delivered: task.previous[key], at: eventTimestamp(obj.Object), seq: res.matched}, eventScanLimit)
			res.matched++
		}
		return nil
	})
	if res.err == nil && res.listed > 0 {
		res.sorted = kept.sorted()
	}
	return res
}

func (d *EventBasedCephDiscoverer) applyNamespaceEvents(ctx context.Context, res namespaceEventScan, batch *eventBatch) bool {
	if res.listed == 0 {
		// A successful, empty list: every retained event expired. A failed list
		// keeps the previous history instead.
		delete(d.eventDelivery, res.namespace)
		return true
	}
	if d.eventDelivery == nil {
		d.eventDelivery = make(map[string]map[string]time.Time)
	}
	d.eventDelivery[res.namespace] = res.retained
	if res.matched > eventScanLimit {
		d.logger.Warn("kubernetes event list hit the scan cap; the most recently delivered events, then the newest, wait for a later cycle",
			"namespace", res.namespace, "cap", eventScanLimit, "deferred", res.matched-eventScanLimit)
	}
	for _, event := range res.sorted {
		batch.pending = append(batch.pending, pendingDeliveryStamp{retained: res.retained, key: event.key})
		batch.changes = append(batch.changes, EventResourceChange(event.obj))
	}
	return len(batch.changes) < eventBatchSize || d.flushEventChanges(ctx, batch)
}

// eventBatch is the event ChangeSet being assembled, with the delivery stamps
// its events earn once the batch reaches the change channel. A stamp applied at
// enqueue time marked an event delivered even when its send then failed, so the
// next scan ranked it behind every event that really shipped.
type eventBatch struct {
	changes []core.ResourceChange
	pending []pendingDeliveryStamp
}

type pendingDeliveryStamp struct {
	retained map[string]time.Time
	key      string
}

func newEventBatch() *eventBatch {
	return &eventBatch{changes: make([]core.ResourceChange, 0, eventBatchSize)}
}

// rankedEvent is one listed event and its rank in the scan: least recently
// delivered first, then oldest, then in listing order. key is its delivery
// key, computed once while the scan pages.
type rankedEvent struct {
	obj       unstructured.Unstructured
	key       string
	delivered time.Time
	at        time.Time
	seq       int
}

func (e rankedEvent) before(o rankedEvent) bool {
	if !e.delivered.Equal(o.delivered) {
		return e.delivered.Before(o.delivered)
	}
	if !e.at.Equal(o.at) {
		return e.at.Before(o.at)
	}
	return e.seq < o.seq
}

// rankedEvents keeps the best ranked events offered to it, at most a limit,
// as a heap whose root is the worst it keeps.
type rankedEvents []rankedEvent

func (h rankedEvents) Len() int           { return len(h) }
func (h rankedEvents) Less(i, j int) bool { return h[j].before(h[i]) }
func (h rankedEvents) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *rankedEvents) Push(x any)        { *h = append(*h, x.(rankedEvent)) }
func (h *rankedEvents) Pop() any {
	old := *h
	last := old[len(old)-1]
	*h = old[:len(old)-1]
	return last
}

// offer keeps e if fewer than limit events are kept or e ranks before the
// worst of them, which it then drops.
func (h *rankedEvents) offer(e rankedEvent, limit int) {
	switch {
	case h.Len() < limit:
		heap.Push(h, e)
	case e.before((*h)[0]):
		(*h)[0] = e
		heap.Fix(h, 0)
	}
}

// sorted returns the kept events best ranked first.
func (h *rankedEvents) sorted() []rankedEvent {
	out := append([]rankedEvent(nil), (*h)...)
	sort.Slice(out, func(i, j int) bool { return out[i].before(out[j]) })
	return out
}

// EventResourceChange is the wire form of one Kubernetes Event. Exported, with
// EventChangeSet, so tests exercise the real producer.
// Its data drops managedFields and kubectl's last-applied annotation like every
// other shipped object (stripDataNoise copies before it mutates).
func EventResourceChange(obj unstructured.Unstructured) core.ResourceChange {
	data := maps.Clone(obj.Object)
	stripDataNoise(data)
	stripTopicEventUserinfo(data)
	return core.ResourceChange{
		Identifier:      core.ResourceIdentifier{Kind: agentwire.KubernetesEventKind, Name: obj.GetName(), Namespace: obj.GetNamespace()},
		ResourceVersion: obj.GetResourceVersion(),
		Data:            data,
		ChangeType:      core.ChangeTypeAdded,
	}
}

// EventChangeSet batches Event changes the way discovery emits them.
func EventChangeSet(changes []core.ResourceChange) *core.ChangeSet {
	return &core.ChangeSet{
		Metadata: core.ChangeMetadata{ScanTime: time.Now(), ScanType: agentwire.ScanEvent, TotalChanges: len(changes)},
		Added:    changes,
	}
}

// flushEventChanges sends the batch and, only when the change channel accepted
// it, stamps its events delivered. Either way the batch is emptied.
func (d *EventBasedCephDiscoverer) flushEventChanges(ctx context.Context, batch *eventBatch) bool {
	if len(batch.changes) == 0 {
		return true
	}
	changeSet := EventChangeSet(batch.changes)
	pending := batch.pending
	batch.changes = make([]core.ResourceChange, 0, eventBatchSize)
	batch.pending = nil
	err := chanutil.SendWithin(ctx, d.changeChannel, changeSet, d.sendTimeout())
	switch {
	case err == nil:
		d.logger.Debug("emitted kubernetes events", "count", changeSet.Metadata.TotalChanges)
		core.CountDelivered(core.EventSourceEvents, changeSet)
		now := time.Now()
		for _, p := range pending {
			p.retained[p.key] = now
		}
		return true
	case errors.Is(err, chanutil.ErrTimeout):
		metrics.LogDrop(d.logger, metrics.DropDiscover, "events_timeout", "failed to emit kubernetes events: channel full or timeout")
		return false
	default: // the context ended or the discoverer stopped
		// Nothing is lost: its events are not stamped delivered, so the next
		// scan (of this discoverer or its replacement) sends them again.
		d.logger.Debug("discarding kubernetes events: the discoverer is stopping", "count", changeSet.Metadata.TotalChanges)
		core.IncDropped("stopping")
		return false
	}
}

func eventDeliveryKey(obj unstructured.Unstructured) string {
	return string(obj.GetUID()) + "/" + obj.GetName() + "/" + obj.GetResourceVersion()
}

// eventURIUserinfo matches the "user:password@" of a scheme://user:password@host
// token in free text.
var eventURIUserinfo = regexp.MustCompile(`([A-Za-z][A-Za-z0-9+.-]*://)[^\s/@]*@`)

// stripTopicEventUserinfo removes the userinfo of any URI a CephBucketTopic
// Event's message or note carries, as criterion 135 removes it from the topic's
// own endpoint URIs: the text is the controller's, so an error that echoes the
// endpoint it was given (a wrapped url.Error, say) would otherwise ship the
// credential. The scheme, host, port and path stay. data is the shallow copy
// EventResourceChange owns, so replacing its top-level strings leaves the
// listed object as it was.
func stripTopicEventUserinfo(data map[string]interface{}) {
	// A realm's pull endpoint may carry userinfo too, and its controller echoes it in an error.
	if kind, _, _ := unstructured.NestedString(data, "involvedObject", "kind"); kind != "CephBucketTopic" && kind != "CephObjectRealm" {
		return
	}
	for _, field := range []string{"message", "note"} {
		if text, ok := data[field].(string); ok && strings.Contains(text, "@") {
			data[field] = eventURIUserinfo.ReplaceAllString(text, "$1")
		}
	}
}
