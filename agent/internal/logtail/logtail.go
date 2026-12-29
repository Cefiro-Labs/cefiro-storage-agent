// Package logtail continuously ships Ceph-namespace pod logs to the API.
//
// Design (mirrors the metrics pipeline's trust model, not its transport):
//   - Poll, don't stream: each tick reads container logs via the Kubernetes
//     API with SinceTime + Timestamps and a per-container watermark. The node
//     (kubelet log retention) is the buffer — no WAL, no local queue.
//   - Pods come from an informer cache per tracked namespace (pods.go), not a
//     LIST per tick: once a namespace's cache synced, a tick costs the API
//     server nothing but the log reads.
//   - Ack-gated watermarks: one unary ShipLogs call per tick; watermarks only
//     advance after the API confirms the write. A failed tick re-reads the
//     same window from the kubelet — at-least-once, and a loss is counted.
//   - Tenant is resolved server-side by the API from the agent's identity;
//     the agent never sees or sends tenant ids.
//
// ponytail ceilings (deliberate): durability is bounded by kubelet log
// rotation. The API serves only a container's current log file, so lines
// rotated out before they ship are lost: during an API outage longer than
// node retention, a shipping pause, a read back-off, or while a container
// writes faster than its share of the budget (same ceiling as
// promtail/vector). Lines known to be unshipped that a later read no longer
// returns are counted (rotated_unread); lines written after a read reached the
// end of the log and rotated out before the next read are not, since no read
// saw them. The pre-restart tail of a restarted container is not fetched
// (would need a Previous=true read on restartCount change). Watermarks are
// in-memory: an agent restart re-ships up to StartupLookback of duplicates and
// reads containers older than itself from first sight minus StartupLookback,
// so lines its predecessor had not shipped before that are lost uncounted (the
// agent cannot know when the predecessor stopped; resume points from the API
// need their own spec; the first such read start is logged at Info). A first
// read that starts after logtail started is counted (outage_gap). A pod that
// is gone takes its watermarks and known unshipped lines with it, uncounted.
// Lines longer than maxLineBytes ship truncated (the tail is dropped, not
// deferred).
package logtail

import (
	"bufio"
	"context"
	"errors"
	"io"
	"log/slog"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/agentwire"
	pb "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metrics"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/cephstack"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/logging"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/utils/background"
)

// maxLineBytes caps a single shipped log line. Anything longer is truncated:
// unbounded lines otherwise wedge the pipeline twice over — a line past the
// scanner limit once stopped reads with zero progress forever, and
// a line past the backend's max line size poisons every batch it rides in.
const maxLineBytes = 64 * 1024

// logPollWorkers bounds concurrent container log reads within one tick so a
// large cluster finishes within a few RTTs and a single hung pod cannot stall
// the remaining containers.
const logPollWorkers = 16

// logReaderPool reuses 64 KiB bufio.Readers across readSince calls instead of
// allocating a fresh 64 KiB buffer per container per tick.
var logReaderPool = sync.Pool{
	New: func() any {
		return bufio.NewReaderSize(nil, maxLineBytes)
	},
}

// watermark marks the last shipped position in one container's log stream.
// lineAtTS counts lines already shipped with timestamp exactly ts, so two
// lines in the same nanosecond can't be lost or duplicated across ticks.
type watermark struct {
	ts       time.Time
	lineAtTS int
}

type collectionBudgets struct {
	collection, discovery time.Duration
}

type Service struct {
	// export, when set, is offered every batch the reader advances past.
	export      func([]*pb.LogEntry)
	budgets     collectionBudgets
	withTimeout func(context.Context, time.Duration) (context.Context, context.CancelFunc)
	// pods serves the pods of the tracked namespaces from their informer
	// caches.
	pods *podCaches
	// I/O seams of this instance: readSince and the Kubernetes log stream
	// outside tests.
	readLogs func(ctx context.Context, ns, pod, container string, wm watermark, budget int) ([]*pb.LogEntry, watermark, int, time.Time, error)
	openLogs func(ctx context.Context, ns, pod string, opts *corev1.PodLogOptions) (io.ReadCloser, error)
	logger   *slog.Logger
	// cfg holds the effective PollInterval, MaxBatchBytes and StartupLookback:
	// NewService applies the configuration's defaults (LogsConfig.WithDefaults).
	cfg        config.LogsConfig
	namespaces func() []string
	// client ships over the agent's one API connection: the agent dials once.
	// The connection authenticates every call (saas.Dial). Once that
	// connection is closed, ShipLogs fails (codes.Canceled) through the
	// ordinary ship-failure path.
	client pb.AgentCommandClient

	// startedAt bounds the first-read backfill: pods that started after it are
	// new to this agent (an install), so their logs are read from pod start.
	startedAt time.Time

	// The state below is confined to Run's goroutine (Run and its ticks):
	// nothing else reads or writes it, so it takes no lock.

	// sources holds each container's read state and committed watermark,
	// keyed "ns/pod/container".
	sources map[string]*sourceState

	// lastSource is the last attempted namespace/pod/container key. A stable
	// sorted ring makes every source progress even when one consumes a full tick.
	lastSource string

	// absentSince records when a namespace holding watermarks left the
	// namespace set.
	absentSince map[string]time.Time
	// clock is time.Now outside tests.
	clock func() time.Time

	// pausedUntil implements the backoff states: Unimplemented (old API, long
	// pause), and ResourceExhausted (ingest cap) or a subscription that
	// excludes logs (short pause).
	pausedUntil time.Time

	// readWarned is when each namespace and read-failure reason last warned.
	readWarned map[[2]string]time.Time

	// readStartLogged records that the first read start of a container older
	// than logtail was logged.
	readStartLogged bool
}

// sourceState is one container's read scheduling and committed position.
type sourceState struct {
	// wm is the position the API last acknowledged; shipped reports that one
	// was committed. Until then reads start at anchor.
	wm      watermark
	shipped bool
	// anchor is where a container never shipped is read from, fixed when it is
	// first seen: recomputing it per tick slid the window forward while ships
	// failed, and lines before the latest window were never shipped.
	anchor time.Time
	// containerID is the instance last seen; a new one resets the back-off.
	containerID string
	// drainedID is the terminated instance whose log a successful read found
	// at its end.
	drainedID string
	// emptyReads counts consecutive reads that returned nothing or failed;
	// nextReadAt is when the container is due again.
	emptyReads int
	nextReadAt time.Time
	// unread is the timestamp of the earliest line known to be in the log
	// after the committed watermark and not shipped: the first line a read
	// the budget stopped left unread, or the first line of a batch whose ship
	// failed. Zero when none is known.
	unread time.Time
}

// maxReadBackoff caps the delay between reads of a quiet container.
const maxReadBackoff = 5 * time.Minute

// budgetsFor bounds collection by the poll interval (at most 30 s), so a tick
// ends before the next one is due; discovery, which waits for the pod caches
// of namespaces new to the set, fits inside it.
func budgetsFor(interval time.Duration) collectionBudgets {
	collection := min(interval, 30*time.Second)
	return collectionBudgets{collection, min(collection/2, 10*time.Second)}
}

// NewService builds the log shipper. client is the AgentCommand client over
// the agent's API connection; kube watches pods and opens their log streams.
// The configuration owns the defaults of cfg: a loaded section has no 0
// left, and one built by hand takes the declared ones, so the poll interval,
// the batch budget and the startup lookback are positive.
func NewService(logger *slog.Logger, cfg config.LogsConfig, kube kubernetes.Interface, namespaces func() []string, client pb.AgentCommandClient) *Service {
	cfg = cfg.WithDefaults()
	logger = logging.Component(logger, "logtail")
	s := &Service{
		withTimeout: context.WithTimeout,
		budgets:     budgetsFor(cfg.PollInterval),
		pods:        newPodCaches(kube, logger),
		openLogs: func(ctx context.Context, ns, pod string, opts *corev1.PodLogOptions) (io.ReadCloser, error) {
			return kube.CoreV1().Pods(ns).GetLogs(pod, opts).Stream(ctx)
		},
		logger:     logger,
		cfg:        cfg,
		namespaces: namespaces,
		client:     client,
		startedAt:  time.Now(),
		sources:    make(map[string]*sourceState),
	}
	s.readLogs = s.readSince
	return s
}

// SetExport gives logtail the exporter's OfferLogs: every batch the reader
// advances past is handed to it. Call it before Run; the offer must not block.
func (s *Service) SetExport(offer func([]*pb.LogEntry)) { s.export = offer }

func (s *Service) now() time.Time {
	if s.clock != nil {
		return s.clock()
	}
	return time.Now()
}

// Run polls until ctx is cancelled, and stops the pod caches before it
// returns. Call as a goroutine.
func (s *Service) Run(ctx context.Context) {
	s.logger.Info("Log tailing started", "poll_interval", s.cfg.PollInterval, "max_batch_bytes", s.cfg.MaxBatchBytes)
	defer s.pods.stop()
	// A tick that panics is recovered and counted instead of ending the agent.
	background.Every(ctx, s.cfg.PollInterval, false, s.logger, "logtail", "tick", s.tick)
	s.logger.Info("Log tailing stopped")
}

type logSource struct {
	key, namespace, pod, container string
	since                          time.Time
	// containerID identifies the container instance; terminated reports that
	// it exited, so its log is finite.
	containerID string
	terminated  bool
}

func (s *Service) tick(ctx context.Context) {
	// Collection expiration must not cancel shipping already collected entries.
	// ship gives the original caller context its own bounded RPC deadline.
	collectionCtx, cancelCollection := s.withTimeout(ctx, s.budgets.collection)
	defer cancelCollection()
	if s.now().Before(s.pausedUntil) {
		return
	}

	sources, scan := s.discoverLogSources(collectionCtx)
	slices.SortFunc(sources, func(a, b logSource) int { return strings.Compare(a.key, b.key) })
	entries, pending, advanced := s.collectLogSources(collectionCtx, sources, s.cfg.MaxBatchBytes)
	cancelCollection()
	s.finishLogTick(ctx, entries, pending, advanced, scan)
}

// pendingSource is one container's part of the tick's batch: the watermark
// its ACK commits and the timestamp of its first line.
type pendingSource struct {
	next  watermark
	first time.Time
}

// perContainerTimeout bounds one container log read below the tick's
// collection budget so a hung pod times out promptly without starving the
// rest of the tick.
func (s *Service) perContainerTimeout() time.Duration {
	if s.budgets.collection > 0 {
		return min(5*time.Second, s.budgets.collection/2)
	}
	return 5 * time.Second
}

// logBudgetPool coordinates the tick's byte budget across concurrent workers
// without allowing combined in-flight reads to exceed the tick's budget.
type logBudgetPool struct {
	mu        sync.Mutex
	cond      *sync.Cond
	remaining int64
	inFlight  int
	minClaim  int64
	maxClaim  int64
	nextIdx   int
	total     int
}

func newLogBudgetPool(budget, minClaim, workers, total int) *logBudgetPool {
	bp := &logBudgetPool{
		remaining: int64(budget),
		minClaim:  int64(minClaim),
		maxClaim:  int64(max(minClaim, budget/max(workers, 1))),
		total:     total,
	}
	bp.cond = sync.NewCond(&bp.mu)
	return bp
}

func (bp *logBudgetPool) wakeAll() {
	bp.mu.Lock()
	bp.cond.Broadcast()
	bp.mu.Unlock()
}

func (bp *logBudgetPool) claim(ctx context.Context) (idx, claim int, ok bool) {
	bp.mu.Lock()
	defer bp.mu.Unlock()
	for bp.nextIdx < bp.total && bp.remaining < bp.minClaim && bp.inFlight > 0 && ctx.Err() == nil {
		bp.cond.Wait()
	}
	if ctx.Err() != nil || bp.nextIdx >= bp.total || bp.remaining < bp.minClaim {
		return 0, 0, false
	}
	idx = bp.nextIdx
	bp.nextIdx++
	c := min(bp.remaining, bp.maxClaim)
	bp.remaining -= c
	bp.inFlight++
	return idx, int(c), true
}

func (bp *logBudgetPool) release(claim, used int) {
	bp.mu.Lock()
	bp.remaining += int64(claim - used)
	bp.inFlight--
	bp.cond.Broadcast()
	bp.mu.Unlock()
}

type sourceReadResult struct {
	started   bool
	entries   []*pb.LogEntry
	nextWM    watermark
	unread    time.Time
	err       error
	budgetCut bool
}

func (s *Service) collectLogSources(ctx context.Context, sources []logSource, budget int) ([]*pb.LogEntry, map[string]pendingSource, map[string]watermark) {
	var entries []*pb.LogEntry
	pending := make(map[string]pendingSource)
	advanced := make(map[string]watermark)
	minBudget := s.minReadBudget()
	if len(sources) == 0 || budget < minBudget || ctx.Err() != nil {
		return entries, pending, advanced
	}

	start := sort.Search(len(sources), func(i int) bool { return sources[i].key > s.lastSource })
	due := make([]logSource, 0, len(sources))
	wms := make([]watermark, 0, len(sources))
	for i := range sources {
		src := sources[(start+i)%len(sources)]
		if !s.dueForRead(src) {
			continue
		}
		due = append(due, src)
		wms = append(wms, s.sourceWatermark(src))
	}
	if len(due) == 0 {
		return entries, pending, advanced
	}

	results := s.pollLogSources(ctx, due, wms, budget, minBudget)
	for i, src := range due {
		res := results[i]
		if !res.started {
			continue
		}
		s.lastSource = src.key
		if res.err != nil {
			s.logReadFailure(src, res.err, res.budgetCut)
			s.recordFailedRead(src)
			continue
		}
		wm := wms[i]
		s.recordRead(src, len(res.entries) > 0 || res.nextWM != wm)
		s.checkUnread(src, res.entries, res.unread)
		if len(res.entries) > 0 {
			entries = append(entries, res.entries...)
			pending[src.key] = pendingSource{next: res.nextWM, first: entryTime(res.entries[0])}
		} else if res.nextWM != wm {
			advanced[src.key] = res.nextWM
		}
	}
	return entries, pending, advanced
}

func (s *Service) pollLogSources(ctx context.Context, due []logSource, wms []watermark, budget, minBudget int) []sourceReadResult {
	workers := min(logPollWorkers, len(due))
	bp := newLogBudgetPool(budget, minBudget, workers, len(due))
	stopWake := context.AfterFunc(ctx, bp.wakeAll)
	defer stopWake()

	results := make([]sourceReadResult, len(due))
	var finishedReads atomic.Int64
	perTimeout := s.perContainerTimeout()

	var wg sync.WaitGroup
	wg.Add(workers)
	for range workers {
		go func() {
			defer wg.Done()
			background.Recover(s.logger, "logtail", "poll", func() {
				for {
					idx, claim, ok := bp.claim(ctx)
					if !ok {
						return
					}
					s.pollOneSource(ctx, due, wms, idx, claim, perTimeout, bp, &finishedReads, results)
				}
			})
		}()
	}
	wg.Wait()
	return results
}

func (s *Service) pollOneSource(ctx context.Context, due []logSource, wms []watermark, idx, claim int, perTimeout time.Duration, bp *logBudgetPool, finishedReads *atomic.Int64, results []sourceReadResult) {
	released := false
	defer func() {
		if !released {
			bp.release(claim, 0)
		}
	}()
	src := due[idx]
	readCtx := ctx
	var cancel context.CancelFunc
	if len(due) > 1 {
		readCtx, cancel = context.WithTimeout(ctx, perTimeout)
		defer cancel()
	}
	newEntries, newWM, used, unread, err := s.readLogs(readCtx, src.namespace, src.pod, src.container, wms[idx], claim)
	released = true
	bp.release(claim, used)
	budgetCut := err != nil && ctx.Err() != nil && finishedReads.Load() > 0
	if err == nil || ctx.Err() == nil {
		finishedReads.Add(1)
	}
	results[idx] = sourceReadResult{
		started:   true,
		entries:   newEntries,
		nextWM:    newWM,
		unread:    unread,
		err:       err,
		budgetCut: budgetCut,
	}
}

// state returns the state of a container, creating it.
func (s *Service) state(key string) *sourceState {
	st, ok := s.sources[key]
	if !ok {
		st = &sourceState{}
		s.sources[key] = st
	}
	return st
}

// dueForRead skips a terminated container already read to the end and a
// container in read back-off. A new container instance starts afresh.
func (s *Service) dueForRead(src logSource) bool {
	st := s.state(src.key)
	if st.containerID != src.containerID {
		st.containerID, st.emptyReads, st.nextReadAt = src.containerID, 0, time.Time{}
	}
	if src.terminated && src.containerID != "" && st.drainedID == src.containerID {
		return false
	}
	return !s.now().Before(st.nextReadAt)
}

// recordRead schedules the next read after a successful one: a read that
// produced something resets the back-off; an empty one backs off. An empty
// read of a terminated container means its log is drained.
func (s *Service) recordRead(src logSource, progressed bool) {
	st := s.state(src.key)
	if progressed {
		st.emptyReads, st.nextReadAt = 0, time.Time{}
		return
	}
	if src.terminated && src.containerID != "" {
		st.drainedID = src.containerID
	}
	s.backOff(st)
}

// readFailureWarnInterval bounds how often one namespace warns about one
// kind of read failure.
const readFailureWarnInterval = time.Minute

// readFailureReason classifies a failed read. Routine is a pod that is gone,
// a container not started yet or a stopping agent: nothing the operator has
// to fix.
func readFailureReason(err error) (reason string, routine bool) {
	switch {
	case apierrors.IsNotFound(err):
		return "not_found", true
	case apierrors.IsBadRequest(err): // "container … is waiting to start"
		return "bad_request", true
	case errors.Is(err, context.Canceled):
		return "canceled", true
	case apierrors.IsForbidden(err):
		return "forbidden", false
	case apierrors.IsUnauthorized(err):
		return "unauthorized", false
	case apierrors.IsTooManyRequests(err):
		return "throttled", false
	case errors.Is(err, context.DeadlineExceeded), apierrors.IsTimeout(err), apierrors.IsServerTimeout(err):
		return "timeout", false
	case apierrors.IsInternalError(err), apierrors.IsServiceUnavailable(err), apierrors.IsUnexpectedServerError(err):
		return "server_error", false
	}
	return "other", false
}

// logReadFailure logs a failed read at Warn at most once a minute per
// namespace and reason, so a 403 (the agent may not read pods/log there, and
// nothing ships from that namespace) or a failing kubelet shows at the default
// level without one line per container and tick; the rest, and routine
// failures, go to Debug. budgetCut is a read the tick's collection budget cut
// short after earlier reads of the tick spent part of it: routine, a later
// tick reads the container again. The tick's first read cut by the budget
// took it all, a slow read, and warns as a timeout.
func (s *Service) logReadFailure(src logSource, err error, budgetCut bool) {
	reason, routine := readFailureReason(err)
	if budgetCut {
		reason, routine = "collection_budget", true
	}
	if !routine && s.warnReadFailureNow(src.namespace, reason) {
		s.logger.Warn("logtail: pod log read failed; logs of the namespace's failing containers are not shipped until a read succeeds",
			"namespace", src.namespace, "reason", reason, "container", src.key, "error", err)
		return
	}
	s.logger.Debug("logtail: read failed", "container", src.key, "reason", reason, "error", err)
}

// warnReadFailureNow reports whether a read failure of namespace and reason
// may warn now, and records it when it may. Entries older than the interval
// are dropped, so departed namespaces do not accumulate.
func (s *Service) warnReadFailureNow(namespace, reason string) bool {
	now := s.now()
	key := [2]string{namespace, reason}
	if last, ok := s.readWarned[key]; ok && now.Sub(last) < readFailureWarnInterval {
		return false
	}
	for k, last := range s.readWarned {
		if now.Sub(last) >= readFailureWarnInterval {
			delete(s.readWarned, k)
		}
	}
	if s.readWarned == nil {
		s.readWarned = make(map[[2]string]time.Time)
	}
	s.readWarned[key] = now
	return true
}

// entryTime is the kubelet timestamp of a shipped line.
func entryTime(entry *pb.LogEntry) time.Time {
	return time.Unix(0, entry.TimestampNanos)
}

// checkUnread runs after a successful read. When a line was known to be
// unshipped and the read no longer returns it (its first line is later, or it
// returns nothing), the kubelet rotated the log, or the container restarted,
// before that line was read: the lines from it on are lost, counted once and
// warned at most once a minute. The read's own unread record then becomes the
// known line; finishLogTick moves it back to the batch's first line when the
// ship fails.
func (s *Service) checkUnread(src logSource, entries []*pb.LogEntry, unread time.Time) {
	st := s.state(src.key)
	known := st.unread
	st.unread = unread
	if known.IsZero() {
		return
	}
	if len(entries) > 0 && !entryTime(entries[0]).After(known) {
		return
	}
	args := []any{"container", src.key, "lost_from", known}
	if len(entries) > 0 {
		resumed := entryTime(entries[0])
		args = append(args, "resumed_at", resumed, "gap", resumed.Sub(known))
	}
	metrics.LogDrop(s.logger, metrics.DropLogtail, "rotated_unread", "logtail: log rotated before these lines were shipped; they are lost", args...)
}

// keepUnread records, after a failed ship, the first line of each container's
// part of the batch as its earliest unshipped line.
func (s *Service) keepUnread(pending map[string]pendingSource) {
	for key, p := range pending {
		s.state(key).unread = p.first
	}
}

// forgetUnread drops every container's earliest known unshipped line after a
// batch the subscription excludes: until it includes logs again those lines
// would be refused too, so a rotation during the pause loses nothing that
// would have been stored and is not counted as rotated_unread.
func (s *Service) forgetUnread() {
	for _, st := range s.sources {
		st.unread = time.Time{}
	}
}

// recordFailedRead backs a container off after a failed read. A failure says
// nothing about what is left of the log, so it never marks a terminated
// container drained: its next read resumes at the watermark.
func (s *Service) recordFailedRead(src logSource) {
	s.backOff(s.state(src.key))
}

// backOff doubles a container's read delay from one poll interval to
// maxReadBackoff. Half an interval of slack keeps the due tick from being
// missed.
func (s *Service) backOff(st *sourceState) {
	st.emptyReads++
	interval := s.cfg.PollInterval
	delay := maxReadBackoff
	if st.emptyReads < 16 {
		delay = min(interval<<(st.emptyReads-1), maxReadBackoff)
	}
	st.nextReadAt = s.now().Add(delay - interval/2)
}

// sourceWatermark is where a container's next read starts: its committed
// watermark, or its first-read anchor before anything was committed.
func (s *Service) sourceWatermark(source logSource) watermark {
	if st, ok := s.sources[source.key]; ok && st.shipped {
		return st.wm
	}
	return watermark{ts: source.since}
}

func (s *Service) finishLogTick(ctx context.Context, entries []*pb.LogEntry, pending map[string]pendingSource, advanced map[string]watermark, scan tickScan) {
	if len(entries) > 0 {
		if err := s.ship(ctx, entries); err != nil {
			s.handleShipError(err, len(entries))
			s.keepUnread(pending)
			s.commitWatermarks(advanced)
			// Pods that left must not accumulate while shipping keeps failing:
			// the prune only touches sources the listing no longer returns.
			s.pruneWatermarks(scan)
			return
		}
		// The reader advances past these entries here and nowhere else, so
		// this is where each is offered to the exporter, once
		// (docs/specs/telemetry-export.md, criterion 26).
		if s.export != nil {
			s.export(entries)
		}
		for key, p := range pending {
			advanced[key] = p.next
		}
	}
	s.commitWatermarks(advanced)
	s.pruneWatermarks(scan)
}

// departedNamespaceTTL is how long a namespace may be missing from the set
// before its watermarks are dropped. The set is rebuilt from the connection
// and the last full scan, so a namespace can be missing for a while and come
// back; dropping it early would re-ship its StartupLookback window. Never
// pruning it leaked one watermark per container of every departed namespace.
const departedNamespaceTTL = time.Hour

// pruneWatermarks forgets the containers of a listed namespace that the
// listing no longer returns, and those of namespaces gone from the set for
// departedNamespaceTTL.
func (s *Service) pruneWatermarks(scan tickScan) {
	s.pruneDeparted(scan.known)
	if len(scan.listed) == 0 {
		return
	}
	for key := range s.sources {
		namespace, _, _ := strings.Cut(key, "/")
		if scan.listed[namespace] && !scan.seen[key] {
			delete(s.sources, key)
		}
	}
}

// pruneDeparted drops the watermarks of namespaces absent from known, the
// tick's namespace set, for departedNamespaceTTL. A nil set is unknown.
func (s *Service) pruneDeparted(known map[string]bool) {
	if known == nil {
		return
	}
	now := s.now()
	if s.absentSince == nil {
		s.absentSince = make(map[string]time.Time)
	}
	absent := make(map[string]bool)
	for key := range s.sources {
		namespace, _, _ := strings.Cut(key, "/")
		if !known[namespace] {
			absent[namespace] = true
		}
	}
	for namespace := range s.absentSince {
		if !absent[namespace] {
			delete(s.absentSince, namespace)
		}
	}
	for namespace := range absent {
		if _, ok := s.absentSince[namespace]; !ok {
			s.absentSince[namespace] = now
		}
	}
	for key := range s.sources {
		namespace, _, _ := strings.Cut(key, "/")
		if since, ok := s.absentSince[namespace]; ok && now.Sub(since) >= departedNamespaceTTL {
			delete(s.sources, key)
		}
	}
	for namespace, since := range s.absentSince {
		if now.Sub(since) >= departedNamespaceTTL {
			delete(s.absentSince, namespace)
		}
	}
}

// tickScan is what a tick learned about its namespaces: the namespace set
// (known), the namespaces whose pods it listed (their caches had synced) and
// the containers it saw.
type tickScan struct {
	known, listed, seen map[string]bool
}

// discoverLogSources reads the containers of the tracked namespaces from their
// pod caches, after starting the caches of namespaces new to the set (waiting
// for them at most the discovery budget) and stopping those of namespaces that
// left it. A namespace whose cache has not synced is not listed.
func (s *Service) discoverLogSources(collectionCtx context.Context) ([]logSource, tickScan) {
	namespaces := slices.Clone(s.namespaces())
	slices.Sort(namespaces)
	namespaces = slices.Compact(namespaces)
	var known map[string]bool
	if namespaces != nil {
		known = make(map[string]bool, len(namespaces))
		for _, ns := range namespaces {
			known[ns] = true
		}
	}
	discoveryCtx, cancel := s.withTimeout(collectionCtx, s.budgets.discovery)
	s.pods.track(discoveryCtx, namespaces)
	cancel()
	var sources []logSource
	listed := make(map[string]bool)
	seen := make(map[string]bool)
	for _, ns := range namespaces {
		pods, synced := s.pods.pods(ns)
		if !synced {
			continue
		}
		listed[ns] = true
		sources = append(sources, s.sourcesForPods(ns, pods, seen)...)
	}
	return sources, tickScan{known: known, listed: listed, seen: seen}
}

func (s *Service) sourcesForPods(namespace string, pods []*corev1.Pod, seen map[string]bool) []logSource {
	var sources []logSource
	for _, pod := range pods {
		if pod.Status.Phase == corev1.PodPending && len(pod.Status.InitContainerStatuses) == 0 {
			continue
		}
		if !isCephPod(pod) {
			continue
		}
		statuses := containerStatuses(pod)
		for _, container := range slices.Concat(pod.Spec.InitContainers, pod.Spec.Containers) {
			key := namespace + "/" + pod.Name + "/" + container.Name
			if seen[key] {
				continue
			}
			seen[key] = true
			st := statuses[container.Name]
			sources = append(sources, logSource{key: key, namespace: namespace, pod: pod.Name, container: container.Name,
				since: s.anchor(key, pod, st), containerID: st.ContainerID, terminated: st.State.Terminated != nil})
		}
	}
	return sources
}

// containerStatuses indexes a pod's init and regular container statuses.
func containerStatuses(pod *corev1.Pod) map[string]corev1.ContainerStatus {
	statuses := make(map[string]corev1.ContainerStatus, len(pod.Status.InitContainerStatuses)+len(pod.Status.ContainerStatuses))
	for _, st := range slices.Concat(pod.Status.InitContainerStatuses, pod.Status.ContainerStatuses) {
		statuses[st.Name] = st
	}
	return statuses
}

// anchor returns the first-read start of a container, fixed when first seen.
// The first such start of a container older than logtail is logged once at
// Info: lines a previous agent left unshipped before it are lost, uncounted
// (the agent cannot know when its predecessor stopped).
func (s *Service) anchor(key string, pod *corev1.Pod, status corev1.ContainerStatus) time.Time {
	st := s.state(key)
	first := st.anchor.IsZero()
	if first {
		st.anchor = s.firstReadSince(pod)
	}
	anchor := st.anchor
	if first && !s.readStartLogged && !startedAfter(pod, s.startedAt) {
		s.readStartLogged = true
		s.logger.Info("logtail: containers that started before this agent are read from first sight minus the startup lookback; lines a previous agent left unshipped before that are lost, uncounted",
			"container", key, "read_from", anchor)
	}
	if first {
		s.countOutageGap(key, pod, status, anchor)
	}
	return anchor
}

// startedAfter reports whether the pod started after t.
func startedAfter(pod *corev1.Pod, t time.Time) bool {
	start := pod.Status.StartTime
	return start != nil && start.After(t)
}

// containerFirstRun is when a container first ran, from its status: known only
// when the status dates every run (no restart). A container that never ran
// reports the zero time.
func containerFirstRun(st corev1.ContainerStatus) (time.Time, bool) {
	if st.Name == "" || st.RestartCount > 0 {
		return time.Time{}, false
	}
	switch {
	case st.State.Running != nil:
		return st.State.Running.StartedAt.Time, !st.State.Running.StartedAt.IsZero()
	case st.State.Terminated != nil:
		return st.State.Terminated.StartedAt.Time, !st.State.Terminated.StartedAt.IsZero()
	}
	return time.Time{}, true
}

// containerFinished is when a terminated container's last run ended; false
// while it runs or waits, or when the status does not say.
func containerFinished(st corev1.ContainerStatus) (time.Time, bool) {
	if t := st.State.Terminated; t != nil && !t.FinishedAt.IsZero() {
		return t.FinishedAt.Time, true
	}
	return time.Time{}, false
}

// countOutageGap counts a container of a pod older than logtail whose first
// read starts after logtail started: it was first seen more than
// StartupLookback later (its namespace became known late, or came back after
// its state was pruned), so lines it wrote since logtail started, before that
// read start, are never read. The gap runs from logtail's start, or from the
// container's first run when later, to the read start, or to the container's
// finish when earlier; it is an upper bound for a namespace that came back. A
// container that first ran at or after its read start, never ran, or finished
// by the gap's start (a completed init container) lost nothing.
func (s *Service) countOutageGap(key string, pod *corev1.Pod, status corev1.ContainerStatus, anchor time.Time) {
	if pod.Status.StartTime == nil || startedAfter(pod, s.startedAt) {
		return
	}
	from := s.startedAt
	if ran, known := containerFirstRun(status); known {
		if ran.IsZero() || !ran.Before(anchor) {
			return
		}
		if ran.After(from) {
			from = ran
		}
	}
	end := anchor
	if done, ok := containerFinished(status); ok && done.Before(end) {
		end = done
	}
	if !end.After(from) {
		return
	}
	args := []any{"container", key, "logtail_started", s.startedAt, "read_from", anchor, "gap", end.Sub(from)}
	metrics.LogDrop(s.logger, metrics.DropLogtail, "outage_gap", "logtail: container first read from after logtail started; earlier lines are not shipped (outage gap)", args...)
}

func (s *Service) commitWatermarks(wms map[string]watermark) {
	for k, wm := range wms {
		st := s.state(k)
		st.wm, st.shipped = wm, true
	}
}

// firstReadSince picks where to start reading a container never seen before.
//
// A pod that started after logtail did is new to this agent — an operator
// install, a driver rollout, a rescheduled daemon — so its log is read from pod
// start and the install ships whole. It has to be: logtail only learns a
// namespace once a full scan reports it (up to discovery.full_scan_interval
// later), so a freshly installed operator's boot lines are already minutes old
// by the time we first look, and StartupLookback alone silently dropped them.
// The backfill is bounded by the pod's own age, so nothing re-ships in bulk.
//
// Pods older than logtail keep the StartupLookback window before the moment
// the container is first seen: on an agent restart they'd otherwise re-ship
// their entire retained log. The caller fixes the result (anchor), so failed
// ticks never slide it.
func (s *Service) firstReadSince(pod *corev1.Pod) time.Time {
	if startedAfter(pod, s.startedAt) {
		return pod.Status.StartTime.Time
	}
	return s.now().Add(-s.cfg.StartupLookback)
}

// isCephPod reports whether a pod belongs to the Rook/Ceph stack, so logtail
// ships only relevant component logs, not every pod that happens to share the
// Ceph namespace. Discovery reports workloads by the same predicate
// (cephstack.Workload).
func isCephPod(pod *corev1.Pod) bool {
	return cephstack.Workload(pod.Name, pod.Labels)
}

// minReadBudget reserves room for an ordinary line. Reads consume complete
// records, allowing one oversized record to progress even with a small budget.
// Avoid spending a tick on a near-empty remainder; the cursor resumes next tick.
func (s *Service) minReadBudget() int {
	return min(s.cfg.MaxBatchBytes, maxLineBytes)
}

// readSince reads one container's log since the watermark and returns the new
// entries, the advanced watermark, the byte budget consumed and the timestamp
// of the first line left unread when the budget stopped the read: the record
// that did not fit, or the next one a read would ship after a record that met
// the budget exactly (zero when the read reached the end of the log). SinceTime
// has second granularity, so it re-reads a sub-second overlap that the
// (timestamp, lineAtTS) watermark dedups exactly.
func (s *Service) readSince(ctx context.Context, ns, pod, container string, wm watermark, budget int) ([]*pb.LogEntry, watermark, int, time.Time, error) {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	since := metav1.NewTime(wm.ts.Truncate(time.Second))
	// LimitBytes includes the already-acknowledged sub-second prefix. Applying
	// the output budget there can replay that prefix forever. Stream through it
	// with bounded memory and apply the budget only to new records.
	opts := &corev1.PodLogOptions{Container: container, Timestamps: true, SinceTime: &since}
	stream, err := s.openLogs(ctx, ns, pod, opts)
	if err != nil {
		return nil, wm, 0, time.Time{}, err
	}
	defer stream.Close()
	reader := logReaderPool.Get().(*bufio.Reader)
	reader.Reset(stream)
	defer func() {
		reader.Reset(nil)
		logReaderPool.Put(reader)
	}()
	var entries []*pb.LogEntry
	var unread time.Time
	next := wm
	used, atWM := 0, 0
	for {
		line, cut, readErr := readBoundedLogLine(reader)
		err = readErr
		if cut {
			// The tail past the cut is dropped; a credential cut short at
			// the end would be too short for its pattern, so drop it first.
			line = []byte(redactCutTail(string(line)))
		}
		if err != nil && !errors.Is(err, io.EOF) {
			return nil, wm, 0, time.Time{}, err
		}
		state := logLineState{wm: wm, next: next, atWM: atWM, used: used, budget: budget, entryCount: len(entries), namespace: ns, pod: pod, container: container}
		entry, updated, updatedAtWM, consumed, stop := processLogLine(line, state)
		switch {
		case stop && updated == next:
			// The record did not fit: the first one left unread.
			unread, _, _ = parseRecord(line)
		case stop && err == nil:
			// The record met the budget: the next one is left unread.
			unread = nextShippedTime(reader, updated)
		}
		next, atWM = updated, updatedAtWM
		if entry != nil {
			entries = append(entries, entry)
		}
		used += consumed
		if stop {
			break
		}
		if errors.Is(err, io.EOF) {
			break
		}
		if err := ctx.Err(); err != nil {
			return nil, wm, 0, time.Time{}, err
		}
	}
	return entries, next, used, unread, nil
}

// nextShippedTime returns the timestamp of the next record a read resuming at
// next would ship, skipping what ships nothing (a blank line, a record without
// a timestamp, one before next); zero at the end of the log or on an error.
func nextShippedTime(reader *bufio.Reader, next watermark) time.Time {
	for {
		line, _, err := readBoundedLogLine(reader)
		if ts, text, ok := parseRecord(line); ok && !ts.Before(next.ts) && strings.TrimSpace(text) != "" {
			return ts
		}
		if err != nil {
			return time.Time{}
		}
	}
}

// readBoundedLogLine reads one record, keeping at most maxLineBytes; cut
// reports that the record was longer.
func readBoundedLogLine(reader *bufio.Reader) ([]byte, bool, error) {
	var line []byte
	cut := false
	for {
		part, err := reader.ReadSlice('\n')
		if keep := min(len(part), maxLineBytes-len(line)); keep < len(part) {
			cut = true
			line = append(line, part[:keep]...)
		} else {
			line = append(line, part...)
		}
		if !errors.Is(err, bufio.ErrBufferFull) {
			return line, cut, err
		}
	}
}

type logLineState struct {
	wm, next                  watermark
	atWM, used, budget        int
	entryCount                int
	namespace, pod, container string
}

// parseRecord splits a kubelet record into its timestamp and text; ok is
// false for a record without a parseable timestamp.
func parseRecord(line []byte) (time.Time, string, bool) {
	tsText, text, ok := strings.Cut(string(line), " ")
	ts, err := time.Parse(time.RFC3339Nano, tsText)
	return ts, text, ok && err == nil
}

func processLogLine(line []byte, state logLineState) (*pb.LogEntry, watermark, int, int, bool) {
	wm, next := state.wm, state.next
	atWM, used, budget, entryCount := state.atWM, state.used, state.budget, state.entryCount
	ts, text, ok := parseRecord(line)
	if !ok || ts.Before(wm.ts) {
		return nil, next, atWM, 0, false
	}
	if ts.Equal(wm.ts) {
		atWM++
		if atWM <= wm.lineAtTS {
			return nil, next, atWM, 0, false
		}
	}
	entry, consumed := logEntry(ts, text, state.namespace, state.pod, state.container)
	if used+consumed > budget && entryCount > 0 {
		return nil, next, atWM, 0, true
	}
	if ts.Equal(next.ts) {
		next.lineAtTS++
	} else {
		next = watermark{ts: ts, lineAtTS: 1}
	}
	return entry, next, atWM, consumed, used+consumed >= budget
}

// logEntry converts a complete, timestamp-parsed record. Blank lines still
// advance the reader's watermark, but must not create backend placeholders.
func logEntry(ts time.Time, text, ns, pod, container string) (*pb.LogEntry, int) {
	text = strings.TrimSuffix(strings.TrimSuffix(text, "\n"), "\r")
	if strings.TrimSpace(text) == "" {
		return nil, 0
	}
	// Redact before truncating, so the cut cannot leave a credential too
	// short for its pattern but long enough to matter. Replace invalid bytes
	// before the cut as well: each becomes the 3-byte U+FFFD, so replacing
	// them after it shipped lines of up to twice the bound. The cut steps
	// back to a character boundary.
	text = strings.ToValidUTF8(RedactCredentials(text), "\uFFFD")
	if len(text) > maxLineBytes {
		cut := maxLineBytes
		for cut > 0 && !utf8.RuneStart(text[cut]) {
			cut--
		}
		text = text[:cut]
	}
	return &pb.LogEntry{Namespace: ns, Pod: pod, Container: container,
		TimestampNanos: ts.UnixNano(), Line: text}, len(text) + len(pod) + len(container) + len(ns) + 16
}

func (s *Service) ship(ctx context.Context, entries []*pb.LogEntry) error {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	// The connection adds the bearer token, and drops it if the API refuses
	// it; the call adds the capacity protocol it speaks.
	callCtx := metadata.AppendToOutgoingContext(ctx, agentwire.CapacityProtocolHeader, agentwire.CapacityProtocolV1)
	_, err := s.client.ShipLogs(callCtx, &pb.LogBatch{Entries: entries})
	if agentwire.IsCapacityPolicyRejected(err) {
		// The next batch would be rejected too: pause like the ingest cap
		// instead of reading and shipping a full budget every tick.
		s.pausedUntil = s.now().Add(time.Minute)
		s.forgetUnread()
		metrics.LogDrop(s.logger, metrics.DropLogtail, "capacity_policy_rejected", "logtail: subscription excludes this batch; payload not persisted, pausing", "entries", len(entries), "pause", "1m")
		return nil // negotiated terminal disposition; advance watermark without claiming storage
	}
	return err
}

func (s *Service) handleShipError(err error, n int) {
	switch status.Code(err) {
	case codes.Unimplemented:
		// API predates ShipLogs; don't hammer it.
		s.pausedUntil = s.now().Add(10 * time.Minute)
		s.logger.Warn("logtail: API does not implement ShipLogs, pausing", "pause", "10m")
	case codes.ResourceExhausted:
		s.pausedUntil = s.now().Add(time.Minute)
		s.logger.Warn("logtail: per-agent ingest cap hit, pausing", "pause", "1m", "entries", n)
	default:
		s.logger.Warn("logtail: ship failed, will retry next tick", "entries", n, "error", err)
	}
}
