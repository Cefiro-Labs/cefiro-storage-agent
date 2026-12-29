package export

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metrics"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/utils/background"
	pb "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/telemetryexport"
)

// The backoff of a failed request (D8).
const (
	backoffStart = time.Second
	backoffMax   = 30 * time.Second
)

// Exporter holds the destinations of the document the API last sent and runs one sender for each.
type Exporter struct {
	logger  *slog.Logger
	now     func() time.Time
	control func(string, string, syscall.RawConn) error
	// backoffStart and maxBatchAge are the retry bounds; tests shorten the first and reach the second by moving now.
	backoffStart time.Duration
	maxBatchAge  time.Duration
	// flushEvery replaces every destination's flush interval when set; tests shorten it.
	flushEvery time.Duration

	mu       sync.Mutex // serializes Apply, Status and Stop
	revision string
	workers  []*worker
	// agent is the agent's name in Cefiro, the value of the cefiro_agent label (D16): the last one an apply gave.
	agent   string
	stopped bool
	// offered is what OfferMetrics and OfferLogs read, without taking mu.
	offered atomic.Pointer[offer]
}

// offer is what a batch is offered to: the destinations' workers and the agent's name, swapped together by Apply.
type offer struct {
	workers []*worker
	agent   string
}

// New builds an exporter with no destination: it offers to nobody until a document is applied.
func New(logger *slog.Logger) *Exporter {
	if logger == nil {
		logger = slog.Default()
	}
	return &Exporter{logger: logger.With("component", "telemetry_export"), now: time.Now, control: guardedControl,
		backoffStart: backoffStart, maxBatchAge: telemetryexport.MaxBatchAge}
}

// Apply replaces the destinations with the document's (criterion 20). The document and the agent's name are
// validated first: either failing changes nothing. A destination whose configuration did not change keeps its
// sender, queue and counters; one that is absent or changed is stopped and its queue discarded. The document is kept
// in memory only.
//
// agent is the agent's name in Cefiro, stamped as cefiro_agent on every item offered from now on (D16, criterion
// 41). An empty one keeps the name the exporter had: a name never changes, so an apply without one comes from an API
// that predates it (a rolling upgrade), not from an agent that lost its name. The name is no part of a destination's
// fingerprint, so naming the agent restarts no sender.
func (e *Exporter) Apply(doc telemetryexport.Document, agent string) (telemetryexport.Status, error) {
	if err := doc.Validate(); err != nil {
		return telemetryexport.Status{}, err
	}
	if err := telemetryexport.ValidateAgentName(agent); err != nil {
		return telemetryexport.Status{}, err
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.stopped {
		return e.statusLocked(), nil
	}
	current := map[string]*worker{}
	for _, w := range e.workers {
		current[w.fingerprint] = w
	}
	next := make([]*worker, 0, len(doc.Destinations))
	for _, d := range doc.Destinations {
		d.Normalize()
		print := fingerprint(d)
		if w, ok := current[print]; ok {
			next = append(next, w)
			delete(current, print)
			continue
		}
		w := newWorker(e, d, print)
		go w.run()
		next = append(next, w)
	}
	for _, w := range current {
		w.stop()
	}
	if agent != "" {
		e.agent = agent
	}
	e.workers, e.revision = next, doc.Revision()
	e.offered.Store(&offer{workers: next, agent: e.agent})
	e.logger.Info("Telemetry export destinations applied", "destinations", len(next))
	return e.statusLocked(), nil
}

// fingerprint tells one destination's configuration from another's; it is compared, never logged or returned.
func fingerprint(d telemetryexport.Destination) string {
	raw, _ := json.Marshal(d)
	return string(raw)
}

// Status is the revision the exporter runs and each destination's state (criterion 34).
func (e *Exporter) Status() telemetryexport.Status {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.statusLocked()
}

func (e *Exporter) statusLocked() telemetryexport.Status {
	out := telemetryexport.Status{Protocol: telemetryexport.Capability, Revision: e.revision, Destinations: make([]telemetryexport.DestinationStatus, 0, len(e.workers))}
	for _, w := range e.workers {
		out.Destinations = append(out.Destinations, w.status())
	}
	return out
}

// OfferMetrics hands a batch of series to every metrics destination. It never blocks and never fails: a series a
// destination's filter refuses is skipped, one its queue has no room for pushes the oldest out (criterion 22).
func (e *Exporter) OfferMetrics(series []*pb.TimeSeries) {
	o := e.offered.Load()
	if o == nil || len(series) == 0 {
		return
	}
	for _, w := range o.workers {
		if w.d.Signal != telemetryexport.SignalMetrics {
			continue
		}
		items := make([]item, 0, len(series))
		for _, ts := range series {
			if it, ok := seriesItem(w.d, o.agent, ts); ok {
				items = append(items, it)
			}
		}
		w.enqueue(items)
	}
}

// OfferLogs hands a batch of log entries to every logs destination, as OfferMetrics does with series.
func (e *Exporter) OfferLogs(entries []*pb.LogEntry) {
	o := e.offered.Load()
	if o == nil || len(entries) == 0 {
		return
	}
	for _, w := range o.workers {
		if w.d.Signal != telemetryexport.SignalLogs {
			continue
		}
		items := make([]item, 0, len(entries))
		for _, entry := range entries {
			if it, ok := entryItem(w.d, o.agent, entry); ok {
				items = append(items, it)
			}
		}
		w.enqueue(items)
	}
}

// Stop stops every sender and waits for them until ctx ends (criterion 35). What is queued is discarded and not
// counted as a drop. After Stop nothing is offered or applied.
func (e *Exporter) Stop(ctx context.Context) {
	e.mu.Lock()
	e.stopped = true
	workers := e.workers
	e.workers = nil
	e.offered.Store(&offer{})
	e.mu.Unlock()
	for _, w := range workers {
		w.stop()
	}
	for _, w := range workers {
		select {
		case <-w.done:
		case <-ctx.Done():
			return
		}
	}
}

// worker is one destination: its queue and its sender.
type worker struct {
	e           *Exporter
	d           telemetryexport.Destination
	fingerprint string
	client      *http.Client
	cancel      context.CancelFunc
	ctx         context.Context
	wake        chan struct{} // cap 1: the queue reached a batch
	done        chan struct{}

	mu          sync.Mutex
	queue       itemRing
	queuedBytes int
	queuedUnits int
	offered     bool
	sent        int64
	dropped     int64
	lastSuccess time.Time
	lastError   time.Time
	lastClass   string
	failing     bool
}

func newWorker(e *Exporter, d telemetryexport.Destination, print string) *worker {
	ctx, cancel := context.WithCancel(context.Background())
	return &worker{e: e, d: d, fingerprint: print, client: newClient(d, e.control), ctx: ctx, cancel: cancel,
		wake: make(chan struct{}, 1), done: make(chan struct{})}
}

func (w *worker) stop() { w.cancel() }

// OTLP collectors acknowledge data points; the other metric destinations acknowledge series.
func (w *worker) units(it item) int {
	if w.d.Kind == telemetryexport.KindOTLP && w.d.Signal == telemetryexport.SignalMetrics {
		return len(it.samples)
	}
	return 1
}

// itemRing is a bounded circular ring buffer for queued export items. It grows
// geometrically up to telemetryexport.QueueItems and wraps in place without
// reallocating or shifting during prolonged destination outages, zero-clearing
// popped slots so referenced slices and strings remain collectible by the GC.
type itemRing struct {
	buf   []item
	head  int
	count int
}

func (r *itemRing) len() int { return r.count }

func (r *itemRing) grow(need int) {
	if need > telemetryexport.QueueItems {
		need = telemetryexport.QueueItems
	}
	if need <= len(r.buf) {
		return
	}
	newCap := len(r.buf) * 2
	if newCap < 64 {
		newCap = 64
	}
	for newCap < need {
		newCap *= 2
	}
	if newCap > telemetryexport.QueueItems {
		newCap = telemetryexport.QueueItems
	}
	next := make([]item, newCap)
	if r.count > 0 {
		first := min(r.count, len(r.buf)-r.head)
		copy(next, r.buf[r.head:r.head+first])
		copy(next[first:], r.buf[:r.count-first])
	}
	r.buf = next
	r.head = 0
}

func (r *itemRing) push(it item) {
	if r.count == len(r.buf) {
		r.grow(r.count + 1)
	}
	r.buf[(r.head+r.count)%len(r.buf)] = it
	r.count++
}

func (r *itemRing) pop() item {
	it := r.buf[r.head]
	r.buf[r.head] = item{}
	r.head++
	if r.head == len(r.buf) {
		r.head = 0
	}
	r.count--
	if r.count == 0 {
		r.head = 0
	}
	return it
}

func (r *itemRing) take(maxN int) []item {
	n := min(r.count, maxN)
	if n == 0 {
		return nil
	}
	batch := make([]item, n)
	first := min(n, len(r.buf)-r.head)
	copy(batch, r.buf[r.head:r.head+first])
	clear(r.buf[r.head : r.head+first])
	if second := n - first; second > 0 {
		copy(batch[first:], r.buf[:second])
		clear(r.buf[:second])
	}
	r.head = (r.head + n) % len(r.buf)
	r.count -= n
	if r.count == 0 {
		r.head = 0
		if len(r.buf) > 64 {
			r.buf = nil
		}
	}
	return batch
}

// enqueue appends items and, over the queue's bounds, drops the oldest (criterion 32). It holds the lock only for
// the append.
func (w *worker) enqueue(items []item) {
	if len(items) == 0 || w.ctx.Err() != nil {
		return
	}
	dropped := 0
	w.mu.Lock()
	w.offered = true
	w.queue.grow(w.queue.count + len(items))
	for _, it := range items {
		if w.queue.count == telemetryexport.QueueItems {
			old := w.queue.pop()
			dropped += w.units(old)
			w.queuedBytes -= old.size
		}
		w.queue.push(it)
		w.queuedBytes += it.size
		w.queuedUnits += w.units(it)
		for w.queuedBytes > telemetryexport.QueueBytes && w.queue.count > 1 {
			old := w.queue.pop()
			dropped += w.units(old)
			w.queuedBytes -= old.size
		}
	}
	w.queuedUnits -= dropped
	w.dropped += int64(dropped)
	full := w.queue.count >= w.d.Delivery.MaxItems
	w.mu.Unlock()
	if dropped > 0 {
		w.countDrops(telemetryexport.DropQueueFull, dropped, "Telemetry export queue full, dropped its oldest items")
	}
	if full {
		select {
		case w.wake <- struct{}{}:
		default:
		}
	}
}

func (w *worker) countDrops(reason string, n int, msg string) {
	metrics.DropCounter(metrics.DropExport, reason).Add(float64(n - 1))
	metrics.LogDrop(w.e.logger, metrics.DropExport, reason, msg, "destination", w.d.Name, "items", n)
}

// take removes the next batch from the queue: at most the destination's items per request.
func (w *worker) take() []item {
	w.mu.Lock()
	defer w.mu.Unlock()
	batch := w.queue.take(w.d.Delivery.MaxItems)
	for _, it := range batch {
		w.queuedBytes -= it.size
		w.queuedUnits -= w.units(it)
	}
	return batch
}

// run sends a batch when the queue holds a request's worth or the flush interval has passed (criterion 31), until
// the worker is stopped.
func (w *worker) run() {
	defer close(w.done)
	defer w.client.CloseIdleConnections()
	interval := time.Duration(w.d.Delivery.FlushSeconds) * time.Second
	if w.e.flushEvery > 0 {
		interval = w.e.flushEvery
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-w.ctx.Done():
			return
		case <-ticker.C:
		case <-w.wake:
		}
		// A panic in one round (an encoder, a transport) is logged and counted; the sender keeps its cadence.
		stopped := false
		background.Recover(w.e.logger, "telemetry_export", "deliver", func() { stopped = !w.drain() })
		if stopped {
			return
		}
	}
}

// drain delivers batches while the queue holds a request's worth, and at least one. It answers false when the
// worker was stopped meanwhile.
func (w *worker) drain() bool {
	for {
		batch := w.take()
		if batch == nil {
			return true
		}
		if !w.deliver(batch) {
			return false
		}
		if w.queued() < w.d.Delivery.MaxItems {
			return true
		}
	}
}

func (w *worker) queued() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.queue.len()
}

// deliver sends one batch until it is accepted, refused for good or too old (criterion 32). It answers false when
// the worker was stopped meanwhile.
func (w *worker) deliver(batch []item) bool {
	units := 0
	for _, it := range batch {
		units += w.units(it)
	}
	req, err := encode(w.d, batch)
	if err != nil {
		w.failed(telemetryexport.ErrorConnection)
		w.drop(telemetryexport.DropRejected, units, "Telemetry export batch could not be encoded, dropped")
		return true
	}
	first := w.e.now()
	wait := w.e.backoffStart
	for {
		status, header, rejected, err := w.post(req, units, max(w.e.maxBatchAge-w.e.now().Sub(first), time.Millisecond))
		switch {
		case status >= 200 && status < 300:
			if err != nil && w.ctx.Err() != nil {
				return false // stopped while reading the acknowledgement: stopping is no drop (criterion 35)
			}
			if err != nil {
				w.failed(telemetryexport.ErrorInvalidAck)
				w.drop(telemetryexport.DropRejected, units, "Telemetry export received an invalid acknowledgement")
			} else {
				w.acknowledged(units-rejected, rejected)
			}
			return true
		case w.ctx.Err() != nil:
			return false
		case err == nil && !retryable(w.d.Kind, status):
			w.failed(telemetryexport.ErrorHTTPPrefix + strconv.Itoa(status))
			w.drop(telemetryexport.DropRejected, units, "Telemetry export batch refused by the destination, dropped")
			return true
		case err == nil:
			w.failed(telemetryexport.ErrorHTTPPrefix + strconv.Itoa(status))
		default:
			w.failed(errorClass(err))
		}
		remaining := w.e.maxBatchAge - w.e.now().Sub(first)
		pause := wait
		if after := retryAfter(header, w.e.now()); after > pause {
			pause = after
		}
		// A wait that would end after the batch's last moment is not slept: the batch is already lost, and the
		// next batch gets the turn now instead of a request that leaves with a batch past its age (criterion 32).
		if remaining <= 0 || pause >= remaining {
			w.drop(telemetryexport.DropUnavailable, units, "Telemetry export destination kept failing, dropped a batch")
			return true
		}
		wait = min(2*wait, backoffMax)
		select {
		case <-w.ctx.Done():
			return false
		case <-time.After(pause):
		}
	}
}

// post sends one request with the destination's authentication, then its extra headers (criterion 31).
// OTLP success replies carry counts. No response text is logged, stored or returned to the API.
func (w *worker) post(r request, units int, budget time.Duration) (int, http.Header, int, error) {
	ctx, cancel := context.WithTimeout(w.ctx, budget)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, w.d.Endpoint, bytes.NewReader(r.body))
	if err != nil {
		return 0, nil, 0, err
	}
	for name, value := range r.headers {
		req.Header.Set(name, value)
	}
	req.Header.Set("User-Agent", "cefiro-storage-agent")
	switch w.d.Auth.Kind {
	case telemetryexport.AuthBasic:
		req.SetBasicAuth(w.d.Auth.Username, w.d.Auth.Secret)
	case telemetryexport.AuthBearer:
		req.Header.Set("Authorization", "Bearer "+w.d.Auth.Secret)
	case telemetryexport.AuthHeader:
		req.Header.Set(w.d.Auth.Header, w.d.Auth.Secret)
	}
	for name, value := range w.d.Headers {
		req.Header.Set(name, value)
	}
	resp, err := w.client.Do(req)
	if err != nil {
		return 0, nil, 0, err
	}
	defer resp.Body.Close()
	if w.d.Kind == telemetryexport.KindOTLP && resp.StatusCode >= 200 && resp.StatusCode < 300 {
		rejected, err := otlpRejected(resp.Body, w.d.Signal, units)
		return resp.StatusCode, resp.Header, rejected, err
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10))
	return resp.StatusCode, resp.Header, 0, nil
}

func otlpRejected(body io.Reader, signal string, sent int) (int, error) {
	const maxAckBytes = 64 << 10
	raw, err := io.ReadAll(io.LimitReader(body, maxAckBytes+1))
	if err != nil || len(raw) > maxAckBytes {
		return 0, errors.New("unreadable OTLP acknowledgement")
	}
	// A success without a body (a 204, or a proxy or backend that sends none) carries no partialSuccess: the
	// whole batch was accepted. Counting it as refused would report an accepted batch as lost.
	if len(bytes.TrimSpace(raw)) == 0 {
		return 0, nil
	}
	var ack *struct {
		PartialSuccess struct {
			DataPoints json.Number `json:"rejectedDataPoints"`
			Logs       json.Number `json:"rejectedLogRecords"`
		} `json:"partialSuccess"`
	}
	if json.Unmarshal(raw, &ack) != nil || ack == nil {
		return 0, errors.New("invalid OTLP acknowledgement")
	}
	count := ack.PartialSuccess.Logs
	if signal == telemetryexport.SignalMetrics {
		count = ack.PartialSuccess.DataPoints
	}
	if count == "" {
		return 0, nil
	}
	n, err := count.Int64()
	if err != nil || n < 0 || n > int64(sent) {
		return 0, errors.New("invalid OTLP rejection count")
	}
	return int(n), nil
}

func (w *worker) acknowledged(accepted, rejected int) {
	w.mu.Lock()
	now := w.e.now()
	w.sent += int64(accepted)
	if accepted > 0 {
		w.lastSuccess = now
	}
	w.failing = rejected > 0
	if rejected > 0 {
		w.lastError, w.lastClass = now, telemetryexport.ErrorPartial
		w.dropped += int64(rejected)
	}
	w.mu.Unlock()
	if rejected > 0 {
		w.countDrops(telemetryexport.DropRejected, rejected, "Telemetry export destination rejected items from a batch")
	}
}

func (w *worker) failed(class string) {
	w.mu.Lock()
	w.lastError, w.lastClass, w.failing = w.e.now(), class, true
	w.mu.Unlock()
}

func (w *worker) drop(reason string, n int, msg string) {
	w.mu.Lock()
	w.dropped += int64(n)
	w.mu.Unlock()
	w.countDrops(reason, n, msg)
}

// status is the destination's state since it was applied: idle until something is offered, then delivering or
// failing by its last request (criterion 34).
func (w *worker) status() telemetryexport.DestinationStatus {
	w.mu.Lock()
	defer w.mu.Unlock()
	out := telemetryexport.DestinationStatus{ID: w.d.ID, State: telemetryexport.StateIdle, LastError: w.lastClass,
		Sent: w.sent, Dropped: w.dropped, Queued: int64(w.queuedUnits)}
	switch {
	case w.failing:
		out.State = telemetryexport.StateFailing
	case !w.lastSuccess.IsZero():
		out.State = telemetryexport.StateDelivering
	}
	if !w.lastSuccess.IsZero() {
		t := w.lastSuccess.UTC()
		out.LastSuccessAt = &t
	}
	if !w.lastError.IsZero() {
		t := w.lastError.UTC()
		out.LastErrorAt = &t
	}
	return out
}
