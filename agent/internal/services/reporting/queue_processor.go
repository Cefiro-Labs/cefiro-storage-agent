package reporting

import (
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/agentwire"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/changewire"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/resourcewire"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/chanutil"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"
	agenterrors "github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/errors"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metrics"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/services/streamutil"
	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
)

// queueByteBudget bounds the bytes waiting in the in-memory queue: the
// largest transfer, so any set changewire can send fits. It holds from
// startup, whatever the stream does (docs/specs/agent-kinds-and-outbox.md,
// criterion 31).
const queueByteBudget = changewire.MaxTransferBytes

// QueueProcessor handles the queue of changesets to be sent
type QueueProcessor struct {
	// awaitingSince is when the persistence receipt now awaited was asked for,
	// read by time.Now() with its monotonic reading, so a wall-clock step on
	// the node never makes a receipt look stalled or fresh; nil while none is
	// awaited. Its Unix value is only for the diagnostic and the metric.
	awaitingSince atomic.Pointer[time.Time]
	// rawJSONOnly follows the last negotiation answer: the API takes every
	// resource from raw_json alone (resourcewire.RawJSONOnlyCapability), so
	// the converters omit the legacy Struct.
	rawJSONOnly atomic.Bool
	lastAck     atomic.Int64
	receiptMu   sync.Mutex
	receipts    map[string]*pendingReceipt
	// clock is time.Now outside tests.
	clock func() time.Time

	maxBytes      int // immutable once workers start
	changesQueue  chan *v1.ChangeSet
	logger        *slog.Logger
	errorHandler  *agenterrors.ErrorHandler
	metrics       *metrics.Collector
	onStreamError StreamErrorCallback

	// poisoned marks K8s scan cycles as broken, per scan (ScanTime), after one
	// of their data changesets was dropped or shipped incomplete (send failure,
	// stream error, full queue, unconvertible resources). SendWorker discards
	// a broken scan's completion signal — and only that: if the trailer reached
	// the API after its data batches were lost, the API's stale-cleanup sweep
	// would delete every resource that was in them. The cycle's remaining data
	// batches still ship, because they can only upsert. Another scan's trailer
	// neither consumes nor clears it. Survives worker restarts across
	// reconnects (the queue can still hold the orphaned tail of the broken cycle).
	poisoned    cyclePoison
	queuedBytes atomic.Int64
	oversized   sync.Map
	// collected maps a RADOS set queued in memory (*v1.ChangeSet) to the
	// instant its data was collected, as time.Now() read it on the agent,
	// monotonic reading included. The send turns it into the set's
	// observation_age_millis (stampObservationAge). An entry lives while its
	// set is in the queue: the send worker or a failed enqueue removes it.
	collected sync.Map
}

// isScanCompletionSignal reports whether cs is the empty IsFinalBatch trailer
// the K8s discoverer emits after a full scan — the API's trigger for
// stale-resource cleanup (see api/internal/grpcserver/report_changes.go).
func isScanCompletionSignal(cs *v1.ChangeSet) bool {
	return cs.Metadata != nil && cs.Metadata.IsFinalBatch &&
		cs.Metadata.TotalChanges == 0 &&
		len(cs.Added) == 0 && len(cs.Updated) == 0 && len(cs.Deleted) == 0
}

// ChangeSetSender delivers one ChangeSet on the live stream; satisfied by the
// shared streamutil.Manager, which serializes sends and bounds them with the
// wedged-send timeout.
type ChangeSetSender interface {
	Send(ctx context.Context, cs *v1.ChangeSet) error
}

// markCycleBroken poisons the current scan cycle after a changeset was dropped.
// Only a K8s full-scan data batch (ScanType=="full") belongs to a cleanup
// cycle worth poisoning: its lost batches would let the trailing completion
// signal trigger stale-cleanup over missing data. Event/command sets
// (ScanType "event"/"command") and RADOS sets (ScanType "rados:*") carry no
// cleanup trailer, so dropping one must NOT poison — otherwise the poison lands
// on the next full scan and eats its data + trailer. Dropping the completion
// signal itself is also safe (the API simply skips cleanup for that cycle).
func (qp *QueueProcessor) markCycleBroken(cs *v1.ChangeSet) {
	if cs == nil || cs.Metadata == nil || cs.Metadata.ScanType != agentwire.ScanFull || isScanCompletionSignal(cs) {
		return
	}
	if qp.poisoned.mark(cs.Metadata) {
		qp.logger.Error("Data changeset dropped mid-cycle; discarding this scan's completion signal so it cannot trigger stale-cleanup over missing data", "scan_time", cs.Metadata.GetScanTime().AsTime())
	}
}

// NewQueueProcessor creates a new queue processor
func NewQueueProcessor(
	bufferSize int,
	logger *slog.Logger,
	errorHandler *agenterrors.ErrorHandler,
	metricsCollector *metrics.Collector,
) *QueueProcessor {
	return &QueueProcessor{
		changesQueue: make(chan *v1.ChangeSet, bufferSize),
		logger:       logger,
		errorHandler: errorHandler,
		metrics:      metricsCollector,
	}
}

// SetStreamErrorCallback sets the callback to be invoked on fatal stream errors
func (qp *QueueProcessor) SetStreamErrorCallback(callback StreamErrorCallback) {
	qp.onStreamError = callback
}

// enqueueTimeout bounds how long a producer (the K8s listener for event and
// command sets, the Ceph auto-collector) blocks when the queue is full.
// Without it a prolonged API outage — SendWorker not draining — would block
// the producer goroutine indefinitely. On timeout the set is dropped: a watch
// event or write echo queues a full scan, a Kubernetes Events batch is lost,
// and a RADOS set asks the collector for a resync. The full scan's own sets
// (batches, trailer, capacity census) wait without it (see
// reportingQueueTimeout).
const enqueueTimeout = 5 * time.Second

// EnqueueChangeSet adds a changeset to the queue with backpressure handling
func (qp *QueueProcessor) EnqueueChangeSet(ctx context.Context, changeSet *v1.ChangeSet, timeout time.Duration) error {
	return qp.enqueue(ctx, changeSet, time.Time{}, timeout)
}

// EnqueueObservation queues a RADOS set with the instant its data was
// collected (time.Now() at the collection, monotonic reading included), so
// that the set leaves with the time since then (docs/specs/
// agent-kinds-and-outbox.md, criterion 42).
func (qp *QueueProcessor) EnqueueObservation(ctx context.Context, changeSet *v1.ChangeSet, collectedAt time.Time, timeout time.Duration) error {
	return qp.enqueue(ctx, changeSet, collectedAt, timeout)
}

func (qp *QueueProcessor) enqueue(ctx context.Context, changeSet *v1.ChangeSet, collectedAt time.Time, timeout time.Duration) error {
	if changeSet == nil {
		return fmt.Errorf("cannot enqueue nil changeset")
	}

	size := int64(proto.Size(changeSet))
	qp.recordOversizedResources(changeSet, size)

	if err := qp.reserveQueueBytes(changeSet, size); err != nil {
		return err
	}
	// Before the set enters the queue: the send worker may take it at once.
	if !collectedAt.IsZero() {
		qp.collected.Store(changeSet, collectedAt)
	}
	if err := qp.enqueueReservedChangeSet(ctx, changeSet, size, timeout); err != nil {
		qp.collected.Delete(changeSet)
		return err
	}
	return nil
}

// recordOversizedResources marks each resource of a set larger than the
// largest transfer, which changewire refuses to send, and clears the mark when
// a set of that resource fits again; health degrades while any is marked.
func (qp *QueueProcessor) recordOversizedResources(changeSet *v1.ChangeSet, size int64) {
	for _, group := range [][]*v1.ResourceChange{changeSet.Added, changeSet.Updated} {
		for _, change := range group {
			if change == nil || change.Identifier == nil {
				continue
			}
			key := change.Identifier.Namespace + "/" + change.Identifier.Kind
			if size > changewire.MaxTransferBytes {
				qp.oversized.Store(key, true)
			} else {
				qp.oversized.Delete(key)
			}
		}
	}
}

func (qp *QueueProcessor) reserveQueueBytes(changeSet *v1.ChangeSet, size int64) error {
	for {
		used := qp.queuedBytes.Load()
		if used+size > queueByteBudget {
			qp.markCycleBroken(changeSet)
			metrics.CountDrop(metrics.DropReporting, "queue_byte_limit")
			return fmt.Errorf("report queue byte budget exceeded: %d bytes queued, %d requested", used, size)
		}
		if qp.queuedBytes.CompareAndSwap(used, used+size) {
			return nil
		}
	}
}

func (qp *QueueProcessor) enqueueReservedChangeSet(ctx context.Context, changeSet *v1.ChangeSet, size int64, timeout time.Duration) error {
	enqueued := false
	defer func() {
		if !enqueued {
			qp.queuedBytes.Add(-size)
		}
	}()
	err := chanutil.SendWithin(ctx, qp.changesQueue, changeSet, timeout)
	if err == nil {
		enqueued = true
		depth := len(qp.changesQueue)
		qp.logger.Debug("ChangeSet enqueued successfully",
			"added", len(changeSet.Added),
			"updated", len(changeSet.Updated),
			"deleted", len(changeSet.Deleted),
			"queue_depth", depth)
		if qp.metrics != nil {
			qp.metrics.RecordChangeQueueLength(ctx, int64(depth))
		}
		return nil
	}
	if errors.Is(err, chanutil.ErrTimeout) {
		// Reported as the deadline it is, like a context timeout.
		err = context.DeadlineExceeded
	}
	qp.logger.Warn("Failed to enqueue ChangeSet: queue full or timeout",
		"error", err,
		"queue_capacity", cap(qp.changesQueue),
		"queue_depth", len(qp.changesQueue))
	metrics.CountDrop(metrics.DropReporting, "queue_full")
	// A dropped completion signal clears no poison. Poison is keyed by
	// ScanTime, so its own scan's leftover entry cannot swallow a later
	// scan's trailer; clearing older entries here would let a poisoned
	// scan's trailer still in the queue reach the API.
	// A batch lost to backpressure breaks the cycle the same way a failed
	// send does: its completion signal must not reach the API.
	qp.markCycleBroken(changeSet)
	return fmt.Errorf("failed to enqueue changeset: %w", err)
}

// maxInFlightReports bounds the sliding window of ChangeSets awaiting
// persistence receipts on ReportChanges. Frames still go onto the wire
// strictly in FIFO order via changewire.Send, and full-scan IsFinalBatch
// trailers drain all prior in-flight receipts as a barrier before settling
// cycle poison and sending.
const maxInFlightReports = 16

type reportPipeline struct {
	qp       *QueueProcessor
	cancel   context.CancelFunc
	slots    chan struct{}
	wg       sync.WaitGroup
	mu       sync.Mutex
	inFlight map[string]*v1.ChangeSet
	errOnce  sync.Once
	failed   atomic.Bool
}

func newReportPipeline(qp *QueueProcessor, parent context.Context) (*reportPipeline, context.Context) {
	pipeCtx, cancel := context.WithCancel(parent)
	return &reportPipeline{
		qp:       qp,
		cancel:   cancel,
		slots:    make(chan struct{}, maxInFlightReports),
		inFlight: make(map[string]*v1.ChangeSet, maxInFlightReports),
	}, pipeCtx
}

func (p *reportPipeline) close() {
	p.cancel()
	p.wg.Wait()
}

func (p *reportPipeline) acquireSlot(ctx, pipeCtx context.Context) bool {
	if ctx.Err() != nil || pipeCtx.Err() != nil || p.failed.Load() {
		return false
	}
	select {
	case p.slots <- struct{}{}:
		if ctx.Err() != nil || pipeCtx.Err() != nil || p.failed.Load() {
			<-p.slots
			return false
		}
		return true
	case <-pipeCtx.Done():
		return false
	}
}

func (p *reportPipeline) releaseSlot() { <-p.slots }

// drain waits for every in-flight receipt to settle before allowing a
// full-scan completion trailer to evaluate cycle poison or reach the wire.
func (p *reportPipeline) drain(ctx, pipeCtx context.Context) bool {
	p.wg.Wait()
	return ctx.Err() == nil && pipeCtx.Err() == nil && !p.failed.Load()
}

func (p *reportPipeline) poisonInFlight() {
	p.mu.Lock()
	sets := make([]*v1.ChangeSet, 0, len(p.inFlight))
	for _, cs := range p.inFlight {
		sets = append(sets, cs)
	}
	p.mu.Unlock()
	for _, cs := range sets {
		p.qp.markCycleBroken(cs)
	}
}

func (p *reportPipeline) handleError(ctx context.Context, changeSet *v1.ChangeSet, err error) bool {
	if ctx.Err() != nil {
		p.failed.Store(true)
		p.cancel()
		p.qp.handleChangeSetSendError(ctx, changeSet, err)
		return false
	}
	if p.failed.Load() {
		p.recordAbortedInFlight(changeSet, err)
		return false
	}
	if !streamutil.IsStreamError(err) {
		return p.qp.handleChangeSetSendError(ctx, changeSet, err)
	}
	// Poison unconditionally before errOnce so concurrent stream errors on
	// another (e.g. non-full) batch can never leave this full-scan batch's
	// ScanTime unpoisoned.
	p.qp.markCycleBroken(changeSet)
	primary := false
	p.errOnce.Do(func() {
		primary = true
		p.failed.Store(true)
		p.poisonInFlight()
		p.cancel()
		p.qp.handleChangeSetSendError(ctx, changeSet, err)
	})
	if !primary {
		p.recordAbortedInFlight(changeSet, err)
	}
	return false
}

func (p *reportPipeline) recordAbortedInFlight(changeSet *v1.ChangeSet, err error) {
	p.qp.markCycleBroken(changeSet)
	metrics.CountDrop(metrics.DropReporting, "send_failed")
	if carriesKubernetesEvents(changeSet) {
		p.qp.logger.Warn("In-flight Kubernetes Events batch dropped after stream error",
			"error", err, "events", len(changeSet.Added)+len(changeSet.Updated))
	} else {
		p.qp.logger.Debug("In-flight changeset aborted after stream error", "error", err)
	}
}

// SendWorker continuously drains the queue and pipelines changesets through
// the stream up to maxInFlightReports while keeping wire sends serialized and
// treating full-scan trailers as strict receipt barriers.
func (qp *QueueProcessor) SendWorker(ctx context.Context, sender ChangeSetSender) {
	// A panic outside the handling of one set (the loop itself) ends the
	// worker like one inside it (see dispatchRecovering): reported and replaced.
	defer func() {
		if recovered := recover(); recovered != nil {
			qp.errorHandler.HandlePanic(ctx, recovered, "reporting", "sendWorker")
			qp.replaceWorker(ctx, recovered)
		}
	}()

	qp.logger.Info("Starting send worker goroutine")
	pipe, pipeCtx := newReportPipeline(qp, ctx)
	defer pipe.close()

	for {
		if !pipe.acquireSlot(ctx, pipeCtx) {
			qp.logger.Info("Send worker stopping due to context cancellation")
			return
		}
		// Prioritize cancellation before reading changesQueue so an already
		// cancelled pipeline does not dequeue and drop an unrelated batch.
		select {
		case <-pipeCtx.Done():
			pipe.releaseSlot()
			qp.logger.Info("Send worker stopping due to context cancellation")
			return
		default:
		}
		select {
		case <-pipeCtx.Done():
			pipe.releaseSlot()
			qp.logger.Info("Send worker stopping due to context cancellation")
			return
		case changeSet := <-qp.changesQueue:
			size := proto.Size(changeSet)
			qp.queuedBytes.Add(-int64(size))
			if !pipe.dispatchRecovering(ctx, pipeCtx, changeSet, sender, size) {
				return
			}
		}
	}
}

// dispatchRecovering handles one set (caller holds one pipeline slot, which
// dispatchRecovering takes ownership of) and turns a panic while doing so into
// the failure of that set: logged, counted, cycle-poisoned, and reported as a
// stream error so the reconnector replaces this worker.
func (p *reportPipeline) dispatchRecovering(ctx, pipeCtx context.Context, changeSet *v1.ChangeSet, sender ChangeSetSender, size int) (keepRunning bool) {
	slotHeld := true
	release := func() {
		if slotHeld {
			slotHeld = false
			p.releaseSlot()
		}
	}
	defer func() {
		recovered := recover()
		if recovered == nil {
			return
		}
		release()
		keepRunning = false
		p.failed.Store(true)
		p.qp.errorHandler.HandlePanic(ctx, recovered, "reporting", "sendWorker")
		p.qp.markCycleBroken(changeSet)
		p.poisonInFlight()
		p.close()
		p.errOnce.Do(func() {
			p.qp.replaceWorker(ctx, recovered)
		})
	}()
	return p.dispatch(ctx, pipeCtx, changeSet, sender, size, &slotHeld)
}

func (p *reportPipeline) dispatch(ctx, pipeCtx context.Context, changeSet *v1.ChangeSet, sender ChangeSetSender, size int, slotHeld *bool) bool {
	qp := p.qp
	// Waiters retain the whole report until its receipt. Keep the sum of
	// pipelined wire payloads within one queue budget and send larger sets
	// alone, through the same barrier as a full-scan trailer.
	if size > queueByteBudget/maxInFlightReports || (isScanCompletionSignal(changeSet) && changeSet.Metadata.ScanType == agentwire.ScanFull) {
		// Release our slot and drain every prior in-flight receipt as a
		// barrier so any failed/rejected batch settles its cycle poison before
		// processQueuedChangeSet decides whether to drop or send the trailer.
		*slotHeld = false
		p.releaseSlot()
		if !p.drain(ctx, pipeCtx) {
			qp.collected.Delete(changeSet)
			qp.markCycleBroken(changeSet)
			return false
		}
		return qp.processQueuedChangeSet(ctx, changeSet, sender)
	}

	// Taken first, so the entry goes with the set whatever happens to it.
	collectedAt, observed := qp.collected.LoadAndDelete(changeSet)
	qp.logger.Debug("Processing changeset from queue", "added", len(changeSet.Added), "updated", len(changeSet.Updated), "deleted", len(changeSet.Deleted))
	if !qp.rawJSONOnly.Load() {
		qp.restoreStructs(changeSet)
	}
	if observed {
		qp.stampObservationAge(changeSet, collectedAt.(time.Time))
	}

	id, receipt := qp.registerReceipt(changeSet)
	p.mu.Lock()
	p.inFlight[id] = changeSet
	p.mu.Unlock()

	callCtx, cancel := context.WithTimeout(pipeCtx, changewire.TransferTimeout+30*time.Second)
	handedOff := false
	defer func() {
		if handedOff {
			return
		}
		cancel()
		qp.unregisterReceipt(id, receipt)
		p.mu.Lock()
		delete(p.inFlight, id)
		p.mu.Unlock()
	}()

	if err := changewire.Send(callCtx, changeSet, qp.messageLimit(), sender.Send); err != nil {
		*slotHeld = false
		p.releaseSlot()
		return p.handleError(ctx, changeSet, err)
	}

	// Ownership of the receipt, inFlight entry, cancel, and slot transfers to
	// the receipt waiter goroutine.
	handedOff = true
	*slotHeld = false
	p.wg.Add(1)
	go p.awaitReceipt(ctx, callCtx, cancel, id, receipt, changeSet)
	return true
}

func (p *reportPipeline) awaitReceipt(ctx, callCtx context.Context, cancel context.CancelFunc, id string, receipt *pendingReceipt, changeSet *v1.ChangeSet) {
	defer p.wg.Done()
	defer cancel()
	defer p.releaseSlot()
	defer func() {
		recovered := recover()
		if recovered == nil {
			return
		}
		p.qp.errorHandler.HandlePanic(ctx, recovered, "reporting", "sendWorker")
		p.qp.markCycleBroken(changeSet)
		p.poisonInFlight()
		p.mu.Lock()
		delete(p.inFlight, id)
		p.mu.Unlock()
		p.failed.Store(true)
		p.cancel()
		p.errOnce.Do(func() {
			p.qp.replaceWorker(ctx, recovered)
		})
	}()

	err := p.qp.waitReceipt(callCtx, id, receipt)
	if err != nil {
		// Keep id in p.inFlight until handleError completes so concurrent
		// stream-error poisoning always observes this batch.
		p.handleError(ctx, changeSet, err)
		p.mu.Lock()
		delete(p.inFlight, id)
		p.mu.Unlock()
		return
	}
	p.mu.Lock()
	delete(p.inFlight, id)
	p.mu.Unlock()
	if p.qp.metrics != nil {
		p.qp.metrics.RecordChangeQueueLength(ctx, int64(len(p.qp.changesQueue)))
	}
	p.qp.logger.Debug("Changeset sent successfully from queue")
}

// replaceWorker reports a send-worker panic as a stream error, so the
// reconnector replaces the worker and its reconnect queues a full scan. A
// superseded worker (ctx ended) reports nothing: its replacement is already
// coming.
func (qp *QueueProcessor) replaceWorker(ctx context.Context, recovered any) {
	if ctx.Err() != nil || qp.onStreamError == nil {
		return
	}
	qp.onStreamError(fmt.Errorf("send worker panic: %v", recovered))
}

func (qp *QueueProcessor) processQueuedChangeSet(ctx context.Context, changeSet *v1.ChangeSet, sender ChangeSetSender) bool {
	// Taken first, so the entry goes with the set whatever happens to it.
	collectedAt, observed := qp.collected.LoadAndDelete(changeSet)
	if isScanCompletionSignal(changeSet) && changeSet.Metadata.ScanType == agentwire.ScanFull && qp.poisoned.settle(changeSet.Metadata) {
		qp.logger.Warn("Dropping the broken scan cycle's completion signal so the API cannot run stale-cleanup over missing data; resuming with the next cycle")
		metrics.CountDrop(metrics.DropReporting, "cycle_poisoned")
		return true
	}
	qp.logger.Debug("Processing changeset from queue", "added", len(changeSet.Added), "updated", len(changeSet.Updated), "deleted", len(changeSet.Deleted))
	if !qp.rawJSONOnly.Load() {
		qp.restoreStructs(changeSet)
	}
	if observed {
		qp.stampObservationAge(changeSet, collectedAt.(time.Time))
	}
	if err := qp.sendWithReceipt(ctx, changeSet, sender); err != nil {
		return qp.handleChangeSetSendError(ctx, changeSet, err)
	}
	if qp.metrics != nil {
		qp.metrics.RecordChangeQueueLength(ctx, int64(len(qp.changesQueue)))
	}
	qp.logger.Debug("Changeset sent successfully from queue")
	return true
}

// stampObservationAge sets the time from the collection to now, the send, on
// a RADOS set queued in memory. Both instants are read on this process's
// monotonic clock, so the node's wall clock (ScanTime) never enters it: the
// API stores its receipt minus the age, which no offset of this node's clock
// reaches.
func (qp *QueueProcessor) stampObservationAge(changeSet *v1.ChangeSet, collectedAt time.Time) {
	if changeSet.Metadata == nil {
		return
	}
	age := max(qp.now().Sub(collectedAt), 0)
	changeSet.Metadata.ObservationAgeMillis = proto.Uint64(uint64(age / time.Millisecond))
}

// restoreStructs gives back the legacy Struct to resources converted while a
// previous API negotiated raw_json only (still queued), now
// that the stream's API did not: an API rolled back, or another replica of an
// older version.
func (qp *QueueProcessor) restoreStructs(changeSet *v1.ChangeSet) {
	for _, group := range [][]*v1.ResourceChange{changeSet.Added, changeSet.Updated, changeSet.Deleted} {
		for _, change := range group {
			if err := resourcewire.RestoreStruct(change); err != nil {
				qp.logger.Warn("Cannot restore the legacy Struct of a resource; sending raw_json only", "kind", change.GetIdentifier().GetKind(), "error", err)
			}
		}
	}
}

func (qp *QueueProcessor) handleChangeSetSendError(ctx context.Context, changeSet *v1.ChangeSet, err error) bool {
	if ctx.Err() != nil {
		// Superseded by a reconnect, which replaces this worker. The set it
		// held is dropped without poisoning its cycle (the API counts a scan's
		// batches per stream, so that trailer authorizes no cleanup) and the
		// reconnection queues a full scan and a RADOS resync, which send its
		// Kubernetes and Ceph state again: logged at Debug. No scan sends a
		// Kubernetes Events batch again, so losing one warns.
		metrics.CountDrop(metrics.DropReporting, "superseded")
		if carriesKubernetesEvents(changeSet) {
			qp.logger.Warn("Send worker superseded by reconnect; dropping the Kubernetes Events batch it held", "error", err, "events", len(changeSet.Added)+len(changeSet.Updated))
		} else {
			qp.logger.Debug("Send worker superseded by reconnect; dropping the set it held, which the reconnection sends again", "error", err)
		}
		return false
	}
	qp.logger.Error("Failed to send changeset from queue", "error", err, "added", len(changeSet.Added), "updated", len(changeSet.Updated), "deleted", len(changeSet.Deleted))
	metrics.CountDrop(metrics.DropReporting, "send_failed")
	qp.markCycleBroken(changeSet)
	if !streamutil.IsStreamError(err) {
		return true
	}
	qp.logger.Warn("Stream-level error detected, triggering reconnection", "error_type", "stream_error", "error", err)
	if qp.onStreamError != nil {
		qp.onStreamError(err)
	}
	return false
}

// carriesKubernetesEvents reports whether a set holds Kubernetes Events,
// which no full scan or resync sends again.
func carriesKubernetesEvents(changeSet *v1.ChangeSet) bool {
	for _, group := range [][]*v1.ResourceChange{changeSet.Added, changeSet.Updated, changeSet.Deleted} {
		for _, change := range group {
			if change.GetIdentifier().GetKind() == agentwire.KubernetesEventKind {
				return true
			}
		}
	}
	return false
}

func (qp *QueueProcessor) HasOversizedResources() bool {
	bad := false
	qp.oversized.Range(func(_, _ interface{}) bool { bad = true; return false })
	return bad
}

func (qp *QueueProcessor) now() time.Time {
	if qp.clock != nil {
		return qp.clock()
	}
	return time.Now()
}

// messageLimit is the message limit (api.grpc.max_changeset_bytes): every
// frame on the ReportChanges stream, a set that fits whole or one fragment of
// a larger one, stays under the API's gRPC receive limit
// (GRPC_MAX_RECEIVE_MESSAGE_SIZE, 16MB default) with headroom for framing. A
// larger set, such as a big RADOS dump (pg_stat, osd_df, df_detail) that is a
// single unsplittable blob, travels in fragments the API reassembles into the
// whole set (changewire), so a prune-on-reconcile processor never sees part of
// a dump. The service sets the validated value; a processor built without one
// (tests) uses the declared default.
func (qp *QueueProcessor) messageLimit() int {
	if qp.maxBytes > 0 {
		return qp.maxBytes
	}
	return config.DefaultMaxChangeSetBytes
}
