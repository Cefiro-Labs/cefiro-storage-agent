package export

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	pb "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/telemetryexport"

	"github.com/stretchr/testify/require"
)

func logsTo(id, endpoint string, change func(*telemetryexport.Destination)) telemetryexport.Destination {
	return destination(id, telemetryexport.KindHTTPJSON, telemetryexport.SignalLogs, endpoint, change)
}

func entries(n int, line string) []*pb.LogEntry {
	out := make([]*pb.LogEntry, n)
	for i := range out {
		out[i] = entry("rook-ceph", "rook-ceph-mon-a", "mon", line, int64(i+1))
	}
	return out
}

func lineCount(body []byte) int { return bytes.Count(body, []byte("\n")) }

// TestRequestsCarryAuthenticationHeadersAndBatches: a request has the destination's authentication, then its extra
// headers, is gzipped when asked, holds at most the configured items, and leaves when that many are queued or the
// flush interval has passed (docs/specs/telemetry-export.md, criterion 31).
func TestRequestsCarryAuthenticationHeadersAndBatches(t *testing.T) {
	for name, tc := range map[string]struct {
		auth telemetryexport.Auth
		want func(t *testing.T, h http.Header)
	}{
		"none": {telemetryexport.Auth{Kind: telemetryexport.AuthNone}, func(t *testing.T, h http.Header) { require.Empty(t, h.Get("Authorization")) }},
		"basic": {telemetryexport.Auth{Kind: telemetryexport.AuthBasic, Username: "tenant-7", Secret: "pass"}, func(t *testing.T, h http.Header) {
			require.Equal(t, "Basic "+base64.StdEncoding.EncodeToString([]byte("tenant-7:pass")), h.Get("Authorization"))
		}},
		"bearer": {telemetryexport.Auth{Kind: telemetryexport.AuthBearer, Secret: "glc_token"}, func(t *testing.T, h http.Header) {
			require.Equal(t, "Bearer glc_token", h.Get("Authorization"))
		}},
		"header": {telemetryexport.Auth{Kind: telemetryexport.AuthHeader, Header: "X-API-Key", Secret: "key-123"}, func(t *testing.T, h http.Header) {
			require.Equal(t, "key-123", h.Get("X-API-Key"))
			require.Empty(t, h.Get("Authorization"))
		}},
	} {
		t.Run(name, func(t *testing.T) {
			b := newBackend(t, nil)
			e := testExporter(t, nil)
			apply(t, e, logsTo("d", b.URL, func(d *telemetryexport.Destination) {
				d.Auth = tc.auth
				d.Headers = map[string]string{"X-Scope-OrgID": "tenant-1"}
				d.Format.Compression = telemetryexport.CompressionGzip
			}))
			e.OfferLogs(entries(3, "line"))
			got := b.waitFor(t, 1)[0]
			tc.want(t, got.header)
			require.Equal(t, "tenant-1", got.header.Get("X-Scope-OrgID"))
			require.Equal(t, "gzip", got.header.Get("Content-Encoding"))
			require.Equal(t, "application/x-ndjson", got.header.Get("Content-Type"))
			require.Equal(t, 3, lineCount(gunzip(t, got.body)), "sent after the flush interval, below a full batch")
		})
	}

	// A full batch leaves without waiting for the interval, and no request exceeds the configured items.
	b := newBackend(t, nil)
	e := testExporter(t, nil)
	e.flushEvery = time.Hour
	apply(t, e, logsTo("d", b.URL, func(d *telemetryexport.Destination) { d.Delivery.MaxItems = 100 }))
	e.OfferLogs(entries(99, "line"))
	require.Never(t, func() bool { return len(b.got()) > 0 }, 50*time.Millisecond, 5*time.Millisecond, "below a batch, nothing leaves before the interval")
	e.OfferLogs(entries(151, "line"))
	got := b.waitFor(t, 2)
	require.Equal(t, 100, lineCount(got[0].body))
	require.Equal(t, 100, lineCount(got[1].body))
	require.Never(t, func() bool { return len(b.got()) > 2 }, 50*time.Millisecond, 5*time.Millisecond, "the remaining 50 wait for the interval")
	require.EqualValues(t, 200, stateOf(t, e, "d").Sent)
	require.EqualValues(t, 50, stateOf(t, e, "d").Queued)
}

// TestOfferingNeverWaitsOnADestination: with a destination that never answers, offering returns at once, the queue
// stays within its bound by dropping its oldest items, and the drops are counted as queue_full (criteria 22 and 32).
func TestOfferingNeverWaitsOnADestination(t *testing.T) {
	release := make(chan struct{})
	var once sync.Once
	hung := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { <-release }))
	t.Cleanup(func() { once.Do(func() { close(release) }); hung.Close() })
	e := testExporter(t, nil)
	apply(t, e, logsTo("d", hung.URL, func(d *telemetryexport.Destination) { d.Delivery.MaxItems = 100 }),
		destination("m", telemetryexport.KindRemoteWrite, telemetryexport.SignalMetrics, hung.URL, nil))
	before := dropped(telemetryexport.DropQueueFull)

	const offered = telemetryexport.QueueItems + 5000
	start := time.Now()
	for i := 0; i < offered/1000; i++ {
		e.OfferLogs(entries(1000, "a line of ordinary length from a Ceph daemon"))
	}
	batch := make([]*pb.TimeSeries, 500)
	for i := range batch {
		batch[i] = series("ceph_osd_up", map[string]string{"job": "ceph-mgr"}, 1, int64(i))
	}
	e.OfferMetrics(batch)
	require.Less(t, time.Since(start), 3*time.Second, "offering does not wait for the destination")

	s := stateOf(t, e, "d")
	require.LessOrEqual(t, s.Queued, int64(telemetryexport.QueueItems))
	// Every offered entry is queued, in the one request in flight, or dropped.
	require.Contains(t, []int64{offered, offered - 100}, s.Queued+s.Dropped, "queued %d, dropped %d", s.Queued, s.Dropped)
	require.GreaterOrEqual(t, s.Dropped, int64(4900))
	require.InDelta(t, float64(s.Dropped), dropped(telemetryexport.DropQueueFull)-before, 0.5)
	require.EqualValues(t, 0, s.Sent)

	// The oldest go first: what is left is the newest.
	var w *worker
	for _, candidate := range e.offered.Load().workers {
		if candidate.d.ID == "d" {
			w = candidate
		}
	}
	w.mu.Lock()
	newest := ringAt(&w.queue, w.queue.len()-1).nanos
	oldest := ringAt(&w.queue, 0).nanos
	w.mu.Unlock()
	require.EqualValues(t, 1000, newest)
	require.Greater(t, oldest, int64(0))

	// Byte bound: a few huge items cannot hold more than the queue's bytes.
	apply(t, e, logsTo("big", hung.URL, nil))
	huge := strings.Repeat("x", 1<<20)
	for i := 0; i < 40; i++ {
		e.OfferLogs([]*pb.LogEntry{entry("rook-ceph", "p", "c", huge, int64(i))})
	}
	big := stateOf(t, e, "big")
	require.LessOrEqual(t, big.Queued, int64(16))
	require.Positive(t, big.Dropped)
}

// TestFailedBatchesAreRetriedOrDropped: a 4xx other than 408 and 429 drops the batch at once as backend_rejected;
// a network error, 408, 429 or 5xx is retried with backoff until it succeeds, and dropped as backend_unavailable
// once the batch is too old (criterion 32).
func TestFailedBatchesAreRetriedOrDropped(t *testing.T) {
	t.Run("rejected", func(t *testing.T) {
		for _, status := range []int{http.StatusBadRequest, http.StatusUnauthorized, http.StatusNotFound, http.StatusUnprocessableEntity} {
			b := newBackend(t, func(_ int, w http.ResponseWriter) { w.WriteHeader(status) })
			e := testExporter(t, nil)
			apply(t, e, logsTo("d", b.URL, nil))
			before := dropped(telemetryexport.DropRejected)
			e.OfferLogs(entries(4, "line"))
			require.Eventually(t, func() bool { return stateOf(t, e, "d").Dropped == 4 }, 5*time.Second, 5*time.Millisecond)
			require.Never(t, func() bool { return len(b.got()) > 1 }, 40*time.Millisecond, 5*time.Millisecond, "%d is not retried", status)
			require.Eventually(t, func() bool { return dropped(telemetryexport.DropRejected)-before == 4 }, 5*time.Second, 5*time.Millisecond)
			s := stateOf(t, e, "d")
			require.Equal(t, telemetryexport.StateFailing, s.State)
			require.Equal(t, "http_"+strconv.Itoa(status), s.LastError)
		}
	})
	t.Run("retried until accepted", func(t *testing.T) {
		for _, status := range []int{http.StatusRequestTimeout, http.StatusTooManyRequests, http.StatusInternalServerError, http.StatusServiceUnavailable} {
			b := newBackend(t, func(n int, w http.ResponseWriter) {
				if n <= 2 {
					w.WriteHeader(status)
				}
			})
			e := testExporter(t, nil)
			apply(t, e, logsTo("d", b.URL, nil))
			e.OfferLogs(entries(4, "line"))
			got := b.waitFor(t, 3)
			require.Equal(t, got[0].body, got[2].body, "the same batch is sent again")
			require.Eventually(t, func() bool { return stateOf(t, e, "d").Sent == 4 }, 5*time.Second, 5*time.Millisecond)
			s := stateOf(t, e, "d")
			require.Zero(t, s.Dropped, "%d", status)
			require.Equal(t, telemetryexport.StateDelivering, s.State)
			require.NotNil(t, s.LastErrorAt)
		}
	})
	t.Run("dropped when too old", func(t *testing.T) {
		// The batch is too old at the third answer, on the test's clock: every request has the whole age as its
		// deadline, so the class before the drop is the destination's answer on a busy machine too.
		clock := newTestClock()
		b := newBackend(t, func(n int, w http.ResponseWriter) {
			if n == 3 {
				clock.advance(telemetryexport.MaxBatchAge)
			}
			w.WriteHeader(http.StatusServiceUnavailable)
		})
		e := testExporter(t, nil)
		e.now = clock.now
		apply(t, e, logsTo("d", b.URL, nil))
		before := dropped(telemetryexport.DropUnavailable)
		e.OfferLogs(entries(4, "line"))
		require.Eventually(t, func() bool { return stateOf(t, e, "d").Dropped == 4 }, 5*time.Second, 5*time.Millisecond)
		require.Greater(t, len(b.got()), 1, "it was retried before it was dropped")
		// drop() records the state, then counts the metric: wait for the counter too.
		require.Eventually(t, func() bool { return dropped(telemetryexport.DropUnavailable)-before == 4 }, 5*time.Second, 5*time.Millisecond)
		require.Equal(t, "http_503", stateOf(t, e, "d").LastError)
	})
	t.Run("a wait that outlasts the batch age drops it without a second request", func(t *testing.T) {
		// On the test's clock, half a second of the batch's age is left when the destination asks for a whole one.
		clock := newTestClock()
		b := newBackend(t, func(n int, w http.ResponseWriter) {
			if n == 1 {
				clock.advance(telemetryexport.MaxBatchAge - time.Second/2)
				w.Header().Set("Retry-After", "1")
				w.WriteHeader(http.StatusServiceUnavailable)
			}
		})
		e := testExporter(t, nil)
		e.now = clock.now
		apply(t, e, logsTo("d", b.URL, nil))
		before := dropped(telemetryexport.DropUnavailable)
		e.OfferLogs(entries(4, "line"))
		require.Eventually(t, func() bool { return stateOf(t, e, "d").Dropped == 4 }, 5*time.Second, 5*time.Millisecond)
		require.Len(t, b.got(), 1, "no request leaves once the batch is too old")
		require.Zero(t, stateOf(t, e, "d").Sent)
		require.Eventually(t, func() bool { return dropped(telemetryexport.DropUnavailable)-before == 4 }, 5*time.Second, 5*time.Millisecond)
	})
	t.Run("a network error is retried", func(t *testing.T) {
		b := newBackend(t, nil)
		url := b.URL
		b.Close()
		e := testExporter(t, nil)
		// As above: the batch is too old at the third dial, and no dial is left with a deadline shorter than it takes.
		clock := newTestClock()
		e.now = clock.now
		var dials atomic.Int32
		e.control = func(string, string, syscall.RawConn) error {
			if dials.Add(1) == 3 {
				clock.advance(telemetryexport.MaxBatchAge)
			}
			return nil
		}
		apply(t, e, logsTo("d", url, nil))
		before := dropped(telemetryexport.DropUnavailable)
		e.OfferLogs(entries(2, "line"))
		require.Eventually(t, func() bool { return stateOf(t, e, "d").Dropped == 2 }, 5*time.Second, 5*time.Millisecond)
		require.Eventually(t, func() bool { return dropped(telemetryexport.DropUnavailable)-before == 2 }, 5*time.Second, 5*time.Millisecond)
		require.Equal(t, telemetryexport.ErrorConnection, stateOf(t, e, "d").LastError)
	})
	t.Run("retry-after is honoured up to a minute", func(t *testing.T) {
		now := time.Date(2026, 10, 21, 7, 28, 0, 0, time.UTC)
		require.Equal(t, 7*time.Second, retryAfter(http.Header{"Retry-After": {"7"}}, now))
		require.Equal(t, maxRetryAfter, retryAfter(http.Header{"Retry-After": {"3600"}}, now))
		require.Equal(t, 12*time.Second, retryAfter(http.Header{"Retry-After": {now.Add(12 * time.Second).Format(http.TimeFormat)}}, now))
		for _, v := range []string{"", "soon", "-3", "0", now.Add(-time.Hour).Format(http.TimeFormat)} {
			require.Zero(t, retryAfter(http.Header{"Retry-After": {v}}, now), v)
		}
		for _, status := range []int{408, 429, 500, 503} {
			require.True(t, retryable(telemetryexport.KindHTTPJSON, status))
		}
		for _, status := range []int{400, 401, 404, 302} {
			require.False(t, retryable(telemetryexport.KindHTTPJSON, status))
		}
	})
}

// TestRedirectsAreNotFollowedAndRefusedAddressesNotDialed: a redirect is an answer, never a second request with
// the credential; and the exporter with its own dial guard connects to no loopback address (criterion 33).
func TestRedirectsAreNotFollowedAndRefusedAddressesNotDialed(t *testing.T) {
	elsewhere := newBackend(t, nil)
	b := newBackend(t, func(_ int, w http.ResponseWriter) {
		w.Header().Set("Location", elsewhere.URL)
		w.WriteHeader(http.StatusTemporaryRedirect)
	})
	e := testExporter(t, nil)
	apply(t, e, logsTo("d", b.URL, func(d *telemetryexport.Destination) {
		d.Auth = telemetryexport.Auth{Kind: telemetryexport.AuthBearer, Secret: "glc_token"}
	}))
	e.OfferLogs(entries(2, "line"))
	require.Eventually(t, func() bool { return stateOf(t, e, "d").Dropped == 2 }, 5*time.Second, 5*time.Millisecond)
	require.Empty(t, elsewhere.got(), "the redirect is not followed")
	require.Equal(t, "http_307", stateOf(t, e, "d").LastError)

	// The production guard: the test server is on loopback, so nothing reaches it. The batch ages on a clock the
	// test holds, which stands still until the guard has refused the third dial and then passes the whole age at
	// once. So every attempt has the whole age as its deadline: none is left with less than a dial takes, which
	// on a busy machine ended as timeout before the dial reached the guard.
	guarded := newBackend(t, nil)
	g := testExporter(t, nil)
	clock := newTestClock()
	g.now = clock.now
	var refused atomic.Int32
	g.control = func(network, address string, c syscall.RawConn) error {
		err := guardedControl(network, address, c)
		if errors.Is(err, errTargetRefused) && refused.Add(1) == 3 {
			clock.advance(telemetryexport.MaxBatchAge)
		}
		return err
	}
	apply(t, g, logsTo("d", guarded.URL, nil))
	g.OfferLogs(entries(2, "line"))
	require.Eventually(t, func() bool { return stateOf(t, g, "d").Dropped == 2 }, 5*time.Second, 5*time.Millisecond)
	require.Empty(t, guarded.got())
	require.Equal(t, telemetryexport.ErrorTarget, stateOf(t, g, "d").LastError)

	for _, address := range []string{"127.0.0.1:80", "[::1]:443", "169.254.169.254:80", "0.0.0.0:80", "224.0.0.1:80", "[fe80::1]:80", "not-an-address"} {
		require.ErrorIs(t, guardedControl("tcp", address, nil), errTargetRefused, address)
	}
	for _, address := range []string{"10.96.0.10:3100", "192.168.1.20:9009", "34.120.1.1:443", "[2001:db8::1]:443"} {
		require.NoError(t, guardedControl("tcp", address, nil), address)
	}
}

// TestStateFollowsTheLastRequest: idle until something is offered, delivering after a success, failing after a
// failure, with the times, the error's class and the counters (criterion 34).
func TestStateFollowsTheLastRequest(t *testing.T) {
	var fail atomic.Bool
	b := newBackend(t, func(_ int, w http.ResponseWriter) {
		if fail.Load() {
			w.WriteHeader(http.StatusUnauthorized)
		}
	})
	e := testExporter(t, nil)
	apply(t, e, logsTo("d", b.URL, nil), destination("m", telemetryexport.KindRemoteWrite, telemetryexport.SignalMetrics, b.URL, nil))

	s := stateOf(t, e, "d")
	require.Equal(t, telemetryexport.DestinationStatus{ID: "d", State: telemetryexport.StateIdle}, s)
	require.Equal(t, telemetryexport.Capability, e.Status().Protocol)

	e.OfferLogs(entries(3, "line"))
	require.Eventually(t, func() bool { return stateOf(t, e, "d").State == telemetryexport.StateDelivering }, 5*time.Second, 5*time.Millisecond)
	s = stateOf(t, e, "d")
	require.EqualValues(t, 3, s.Sent)
	require.NotNil(t, s.LastSuccessAt)
	require.Nil(t, s.LastErrorAt)
	require.Empty(t, s.LastError)
	require.Equal(t, telemetryexport.StateIdle, stateOf(t, e, "m").State, "logs are not offered to a metrics destination")

	fail.Store(true)
	e.OfferLogs(entries(2, "line"))
	require.Eventually(t, func() bool { return stateOf(t, e, "d").State == telemetryexport.StateFailing }, 5*time.Second, 5*time.Millisecond)
	s = stateOf(t, e, "d")
	require.Equal(t, "http_401", s.LastError)
	require.NotNil(t, s.LastErrorAt)
	require.EqualValues(t, 3, s.Sent)
	require.EqualValues(t, 2, s.Dropped)

	e.OfferMetrics([]*pb.TimeSeries{series("up", nil, 1, 1)})
	require.Eventually(t, func() bool { return stateOf(t, e, "m").State == telemetryexport.StateFailing }, 5*time.Second, 5*time.Millisecond)

	// The destination recovers: it delivers again and keeps saying when and how it last failed.
	fail.Store(false)
	e.OfferLogs(entries(1, "line"))
	require.Eventually(t, func() bool { return stateOf(t, e, "d").State == telemetryexport.StateDelivering }, 5*time.Second, 5*time.Millisecond)
	s = stateOf(t, e, "d")
	require.EqualValues(t, 4, s.Sent)
	require.Equal(t, "http_401", s.LastError)
	require.NotNil(t, s.LastErrorAt)
	require.NotNil(t, s.LastSuccessAt)
}

// TestApplyReplacesTheWholeSet: an invalid document changes nothing; a destination absent from the new document
// stops; one whose configuration did not change keeps its counters; the revision is the document's (criterion 20).
func TestApplyReplacesTheWholeSet(t *testing.T) {
	e := testExporter(t, nil)
	e.control = guardedControl
	require.Empty(t, e.Status().Revision, "an agent that was sent nothing runs no revision")
	a := destination("a", telemetryexport.KindLoki, telemetryexport.SignalLogs, "https://loki.example.invalid/push", nil)
	b := destination("b", telemetryexport.KindRemoteWrite, telemetryexport.SignalMetrics, "https://mimir.example.invalid/push", nil)
	doc := telemetryexport.NewDocument([]telemetryexport.Destination{a, b})
	status, err := e.Apply(doc, "")
	require.NoError(t, err)
	require.Equal(t, doc.Revision(), status.Revision)
	require.Len(t, status.Destinations, 2)

	workerA := e.offered.Load().workers[0]
	workerA.mu.Lock()
	workerA.sent = 42
	workerA.mu.Unlock()

	bad := b
	bad.Endpoint = "http://127.0.0.1:9090/push"
	_, err = e.Apply(telemetryexport.NewDocument([]telemetryexport.Destination{a, bad}), "")
	require.Error(t, err)
	require.NotContains(t, err.Error(), "127.0.0.1", "a refusal names the field, not the value")
	_, err = e.Apply(telemetryexport.Document{Protocol: "telemetry-export-v9"}, "")
	require.Error(t, err)
	require.Equal(t, doc.Revision(), e.Status().Revision, "a refused document changes nothing")
	require.Len(t, e.Status().Destinations, 2)

	changed := b
	changed.Labels.Add = map[string]string{"cluster": "prod"}
	next := telemetryexport.NewDocument([]telemetryexport.Destination{a, changed})
	status, err = e.Apply(next, "")
	require.NoError(t, err)
	require.Equal(t, next.Revision(), status.Revision)
	require.EqualValues(t, 42, stateOf(t, e, "a").Sent, "an unchanged destination keeps its counters")
	require.Same(t, workerA, e.offered.Load().workers[0])

	status, err = e.Apply(telemetryexport.NewDocument(nil), "")
	require.NoError(t, err)
	require.Empty(t, status.Destinations)
	select {
	case <-workerA.done:
	case <-time.After(2 * time.Second):
		t.Fatal("a destination absent from the document did not stop")
	}
	e.OfferLogs(entries(3, "line")) // nobody to offer to
}

// TestStopEndsEverySenderWithinTheBudget: with a destination that never answers and a full queue, Stop returns
// within its budget, what was queued is not counted as a drop, and nothing is offered afterwards (criterion 35).
func TestStopEndsEverySenderWithinTheBudget(t *testing.T) {
	release := make(chan struct{})
	var requests atomic.Int32
	hung := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { requests.Add(1); <-release }))
	t.Cleanup(func() { close(release); hung.Close() })
	e := testExporter(t, nil)
	apply(t, e, logsTo("d", hung.URL, nil))
	e.OfferLogs(entries(500, "line"))
	require.Eventually(t, func() bool { return requests.Load() > 0 }, 5*time.Second, 5*time.Millisecond, "a request is in flight")
	before := dropped(telemetryexport.DropQueueFull) + dropped(telemetryexport.DropRejected) + dropped(telemetryexport.DropUnavailable)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	start := time.Now()
	e.Stop(ctx)
	require.Less(t, time.Since(start), time.Second)
	require.NoError(t, ctx.Err(), "every sender returned before the budget ended")
	require.Equal(t, before, dropped(telemetryexport.DropQueueFull)+dropped(telemetryexport.DropRejected)+dropped(telemetryexport.DropUnavailable))
	require.Empty(t, e.Status().Destinations)

	e.OfferLogs(entries(3, "line"))
	status, err := e.Apply(telemetryexport.NewDocument([]telemetryexport.Destination{destination("x", telemetryexport.KindLoki, telemetryexport.SignalLogs, "https://l.example.invalid/push", nil)}), "")
	require.NoError(t, err)
	require.Empty(t, status.Destinations, "a stopped exporter starts nothing")
}

// TestNoSecretReachesALogOrAState: while requests fail, neither the log nor the state holds the secret, a header
// value, the CA bundle or the destination's response body (criterion 5).
func TestNoSecretReachesALogOrAState(t *testing.T) {
	const secret, headerValue, responseBody = "glc_SECRET-token-9f2", "tenant-header-VALUE", "upstream said: invalid token glc_SECRET-token-9f2"
	b := newBackend(t, func(n int, w http.ResponseWriter) {
		if n == 1 {
			w.WriteHeader(http.StatusServiceUnavailable)
		} else {
			w.WriteHeader(http.StatusUnauthorized)
		}
		_, _ = w.Write([]byte(responseBody))
	})
	var logs syncBuffer
	e := testExporter(t, &logs)
	apply(t, e, logsTo("d", b.URL, func(d *telemetryexport.Destination) {
		d.Auth = telemetryexport.Auth{Kind: telemetryexport.AuthBearer, Secret: secret}
		d.Headers = map[string]string{"X-Scope-OrgID": headerValue}
	}), logsTo("basic", b.URL, func(d *telemetryexport.Destination) {
		d.Auth = telemetryexport.Auth{Kind: telemetryexport.AuthBasic, Username: "u", Secret: secret}
	}))
	e.OfferLogs(entries(3, "line"))
	require.Eventually(t, func() bool {
		return stateOf(t, e, "d").Dropped == 3 && stateOf(t, e, "basic").Dropped == 3
	}, 5*time.Second, 5*time.Millisecond)

	state, err := json.Marshal(e.Status())
	require.NoError(t, err)
	require.Contains(t, logs.String(), "refused by the destination", "the failure is logged")
	for _, text := range []string{logs.String(), string(state)} {
		for _, forbidden := range []string{secret, headerValue, "upstream said", base64.StdEncoding.EncodeToString([]byte("u:" + secret))} {
			require.NotContains(t, text, forbidden)
		}
	}
}

// syncBuffer is a log sink the senders and the test share.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func TestOTLPDeliveryAccountsForTheAcknowledgement(t *testing.T) {
	for _, tc := range []struct {
		name, signal, body string
		sent, dropped      int64
		status             int
	}{
		{"partial logs", telemetryexport.SignalLogs, `{"partialSuccess":{"rejectedLogRecords":"2","errorMessage":"PRIVATE"}}`, 1, 2, 0},
		{"partial data points", telemetryexport.SignalMetrics, `{"partialSuccess":{"rejectedDataPoints":1}}`, 2, 1, 0},
		{"warning", telemetryexport.SignalLogs, `{"partialSuccess":{"errorMessage":"PRIVATE"}}`, 3, 0, 0},
		{"all rejected", telemetryexport.SignalLogs, `{"partialSuccess":{"rejectedLogRecords":"3"}}`, 0, 3, 0},
		{"malformed", telemetryexport.SignalLogs, `{"partialSuccess":`, 0, 3, 0},
		{"invalid count", telemetryexport.SignalMetrics, `{"partialSuccess":{"rejectedDataPoints":"4"}}`, 0, 3, 0},
		{"oversized", telemetryexport.SignalLogs, strings.Repeat(" ", 65537) + "{}", 0, 3, 0},
		{"no body", telemetryexport.SignalLogs, "", 3, 0, 0},
		{"no content", telemetryexport.SignalMetrics, "", 3, 0, http.StatusNoContent},
		{"blank body", telemetryexport.SignalLogs, " \n", 3, 0, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := newBackend(t, func(_ int, w http.ResponseWriter) {
				if tc.status != 0 {
					w.WriteHeader(tc.status)
				}
				_, _ = w.Write([]byte(tc.body))
			})
			e := testExporter(t, nil)
			apply(t, e, destination("d", telemetryexport.KindOTLP, tc.signal, b.URL, nil))
			if tc.signal == telemetryexport.SignalLogs {
				e.OfferLogs(entries(3, "line"))
			} else {
				ts := series("sample", nil, 1, 1)
				ts.Samples = append(ts.Samples, &pb.Sample{Value: 2, Timestamp: 2}, &pb.Sample{Value: 3, Timestamp: 3})
				e.OfferMetrics([]*pb.TimeSeries{ts})
			}
			require.Eventually(t, func() bool { s := stateOf(t, e, "d"); return s.Sent+s.Dropped > 0 }, 3*time.Second, time.Millisecond)
			s := stateOf(t, e, "d")
			require.Equal(t, tc.sent, s.Sent)
			require.Equal(t, tc.dropped, s.Dropped)
			require.NotContains(t, s.LastError, "PRIVATE")
			require.Len(t, b.got(), 1)
		})
	}
}

func TestOTLPRetriesOnlyTransientHTTPStatuses(t *testing.T) {
	for _, status := range []int{400, 408, 429, 500, 501, 502, 503, 504} {
		t.Run(strconv.Itoa(status), func(t *testing.T) {
			b := newBackend(t, func(n int, w http.ResponseWriter) {
				if n == 1 {
					w.WriteHeader(status)
					return
				}
				_, _ = w.Write([]byte("{}"))
			})
			e := testExporter(t, nil)
			apply(t, e, destination("d", telemetryexport.KindOTLP, telemetryexport.SignalLogs, b.URL, nil))
			e.OfferLogs(entries(1, "message"))
			require.Eventually(t, func() bool { s := stateOf(t, e, "d"); return s.Sent+s.Dropped == 1 }, 3*time.Second, time.Millisecond)
			retry := status == 429 || status == 502 || status == 503 || status == 504
			require.Equal(t, retry, stateOf(t, e, "d").Sent == 1)
			if retry {
				require.Len(t, b.got(), 2)
			} else {
				require.Len(t, b.got(), 1)
			}
		})
	}
}

// TestAnApplyWithoutANameKeepsTheNameItHad: a first apply without a name stamps nothing; an apply that names the
// agent stamps every item offered after it, items already queued keep their labels, and a later apply without a name
// (an API that predates it) or with an invalid one keeps the name. Naming the agent restarts no sender: the worker,
// its queue and its counters stay (docs/specs/telemetry-export.md, D16, criterion 41).
func TestAnApplyWithoutANameKeepsTheNameItHad(t *testing.T) {
	e := testExporter(t, nil)
	e.control = guardedControl
	e.flushEvery = time.Hour // nothing leaves: the queue is what is read
	doc := telemetryexport.NewDocument([]telemetryexport.Destination{destination("a", telemetryexport.KindLoki, telemetryexport.SignalLogs, "https://loki.example.invalid/push", nil)})
	agentLabels := func(t *testing.T) []string {
		t.Helper()
		w := e.offered.Load().workers[0]
		w.mu.Lock()
		defer w.mu.Unlock()
		var out []string
		for i := range w.queue.len() {
			out = append(out, ringAt(&w.queue, i).label(telemetryexport.AgentLabel))
		}
		return out
	}

	_, err := e.Apply(doc, "")
	require.NoError(t, err)
	worker := e.offered.Load().workers[0]
	worker.mu.Lock()
	worker.sent = 7
	worker.mu.Unlock()
	e.OfferLogs(entries(1, "before any name"))

	_, err = e.Apply(doc, "prod-east")
	require.NoError(t, err)
	e.OfferLogs(entries(1, "named"))
	_, err = e.Apply(doc, "")
	require.NoError(t, err)
	e.OfferLogs(entries(1, "an older API's apply"))
	_, err = e.Apply(doc, "Prod_East")
	require.Error(t, err, "an invalid name refuses the apply")
	e.OfferLogs(entries(1, "after a refused name"))

	require.Equal(t, []string{"", "prod-east", "prod-east", "prod-east"}, agentLabels(t))
	require.Same(t, worker, e.offered.Load().workers[0], "naming the agent restarts no sender")
	s := stateOf(t, e, "a")
	require.EqualValues(t, 7, s.Sent)
	require.EqualValues(t, 4, s.Queued)
	require.Equal(t, doc.Revision(), e.Status().Revision, "the name is no part of the revision")
}

// httpJSONReceiver is a generic HTTP JSON input, read as Vector's http_server source or Fluent Bit's http input
// reads one: it takes a POST, inflates gzip, frames newline-delimited JSON or one array by the Content-Type, and
// decodes each record as an object of strings. Whatever breaks that contract is a violation; a request it answers
// with a status outside 2xx keeps nothing.
type httpJSONReceiver struct {
	*httptest.Server
	mu         sync.Mutex
	headers    []http.Header
	records    []map[string]string
	violations []string
	// statuses are the answers of the requests in turn; 200 with a body once they run out.
	statuses []int
}

func newHTTPJSONReceiver(t *testing.T, statuses ...int) *httpJSONReceiver {
	t.Helper()
	rc := &httpJSONReceiver{statuses: statuses}
	rc.Server = httptest.NewServer(http.HandlerFunc(rc.serve))
	t.Cleanup(rc.Close)
	return rc
}

func (rc *httpJSONReceiver) serve(w http.ResponseWriter, r *http.Request) {
	rc.mu.Lock()
	defer rc.mu.Unlock()
	violate := func(format string, args ...any) { rc.violations = append(rc.violations, fmt.Sprintf(format, args...)) }
	if r.Method != http.MethodPost {
		violate("method %s, want POST", r.Method)
	}
	var body io.Reader = r.Body
	if r.Header.Get("Content-Encoding") == "gzip" {
		zr, err := gzip.NewReader(r.Body)
		if err != nil {
			violate("Content-Encoding gzip, but the body is not gzip: %v", err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		body = zr
	}
	raw, err := io.ReadAll(body)
	if err != nil {
		violate("unreadable body: %v", err)
	}
	var records []map[string]string
	switch contentType := r.Header.Get("Content-Type"); contentType {
	case "application/x-ndjson":
		if !bytes.HasSuffix(raw, []byte("\n")) {
			violate("the NDJSON body does not end with a newline")
		}
		for _, line := range bytes.Split(bytes.TrimSuffix(raw, []byte("\n")), []byte("\n")) {
			var record map[string]string
			if len(line) == 0 {
				violate("a blank line in the NDJSON body")
			} else if err := json.Unmarshal(line, &record); err != nil || record == nil {
				violate("an NDJSON line is not one object of strings: %v", err)
			}
			records = append(records, record)
		}
	case "application/json":
		if err := json.Unmarshal(raw, &records); err != nil {
			violate("the body is not one array of objects of strings: %v", err)
		}
	default:
		violate("Content-Type %q", contentType)
	}
	rc.headers = append(rc.headers, r.Header.Clone())
	status := http.StatusOK
	if n := len(rc.headers); n <= len(rc.statuses) {
		status = rc.statuses[n-1]
	}
	if status >= 200 && status < 300 {
		rc.records = append(rc.records, records...)
	}
	w.WriteHeader(status)
	if status == http.StatusOK {
		_, _ = w.Write([]byte(`{"accepted":true}`))
	}
}

func (rc *httpJSONReceiver) got() ([]map[string]string, []http.Header, []string) {
	rc.mu.Lock()
	defer rc.mu.Unlock()
	return append([]map[string]string(nil), rc.records...), append([]http.Header(nil), rc.headers...), append([]string(nil), rc.violations...)
}

// TestHTTPJSONReachesAReceiverAsOneRecordPerEntry: the real sender delivers an http_json destination to a receiver
// that reads it as a generic HTTP JSON input does. NDJSON (gzip, a bearer token and an extra header) and the array
// (uncompressed) arrive framed as their Content-Type says, one record per entry in queue order across batches, each
// an object of strings: the timestamp parses as RFC 3339 to the entry's nanoseconds (a whole second included), the
// message is the line byte for byte, and the source, the agent's label and an added label are fields, an added
// label named message or timestamp giving way to the entry's. 200 with a body, 202 and 204 count the batch as sent;
// 413 and 400 drop it as backend_rejected (docs/specs/telemetry-export.md, criterion 30).
func TestHTTPJSONReachesAReceiverAsOneRecordPerEntry(t *testing.T) {
	lines := []string{"plain", "quotes \"q\" and a backslash \\ and a tab\there", "an embedded\nnewline and a\rcarriage return",
		"non-ASCII: ñandú 界 😀", `<script>&amp;</script>`}
	const n = 250
	start := time.Date(2026, 12, 10, 21, 12, 49, 0, time.UTC).UnixNano()
	offered := make([]*pb.LogEntry, n)
	for i := range offered {
		nanos := start + int64(i)*int64(time.Second) // even entries fall on a whole second
		if i%2 == 1 {
			nanos += 123456789
		}
		offered[i] = entry("rook-ceph", fmt.Sprintf("rook-ceph-osd-%d", i), "osd", fmt.Sprintf("%d %s", i, lines[i%len(lines)]), nanos)
	}
	for name, tc := range map[string]struct{ payload, compression, contentType string }{
		"ndjson, gzip":        {telemetryexport.PayloadNDJSON, telemetryexport.CompressionGzip, "application/x-ndjson"},
		"array, uncompressed": {telemetryexport.PayloadArray, telemetryexport.CompressionNone, "application/json"},
	} {
		t.Run(name, func(t *testing.T) {
			rc := newHTTPJSONReceiver(t)
			e := testExporter(t, nil)
			_, err := e.Apply(telemetryexport.NewDocument(nil), "prod-east")
			require.NoError(t, err)
			apply(t, e, logsTo("h", rc.URL, func(d *telemetryexport.Destination) {
				d.Format.Payload, d.Format.Compression = tc.payload, tc.compression
				d.Delivery.MaxItems = 100
				d.Auth = telemetryexport.Auth{Kind: telemetryexport.AuthBearer, Secret: "siem-token"}
				d.Headers = map[string]string{"X-Source": "cefiro"}
				d.Labels.Add = map[string]string{"env": "lab", "message": "a label", "timestamp": "a label"}
			}))
			e.OfferLogs(offered)
			// The receiver records the last batch before the sender processes its response.
			require.Eventually(t, func() bool {
				s := stateOf(t, e, "h")
				return s.Sent+s.Dropped == n
			}, 5*time.Second, 5*time.Millisecond)
			records, headers, violations := rc.got()
			require.Empty(t, violations)
			require.Len(t, records, n, "one record per entry")
			require.Len(t, headers, 3, "batches of max_items: 100, 100 and 50")
			for _, h := range headers {
				require.Equal(t, tc.contentType, h.Get("Content-Type"))
				require.Equal(t, "Bearer siem-token", h.Get("Authorization"))
				require.Equal(t, "cefiro", h.Get("X-Source"))
				require.Equal(t, map[bool]string{true: "gzip", false: ""}[tc.compression == telemetryexport.CompressionGzip], h.Get("Content-Encoding"))
			}
			for i, record := range records {
				want := offered[i]
				ts, err := time.Parse(time.RFC3339Nano, record["timestamp"])
				require.NoError(t, err, record["timestamp"])
				require.Equal(t, want.GetTimestampNanos(), ts.UnixNano(), "record %d: the entry's nanoseconds", i)
				require.Equal(t, map[string]string{"timestamp": record["timestamp"], "message": want.GetLine(), "namespace": "rook-ceph",
					"pod": want.GetPod(), "container": "osd", telemetryexport.AgentLabel: "prod-east", "env": "lab"}, record, "record %d, in queue order", i)
			}
			s := stateOf(t, e, "h")
			require.Equal(t, telemetryexport.StateDelivering, s.State)
			require.EqualValues(t, n, s.Sent)
		})
	}

	for _, tc := range []struct {
		status int
		sent   bool
	}{{http.StatusOK, true}, {http.StatusAccepted, true}, {http.StatusNoContent, true}, {http.StatusRequestEntityTooLarge, false}, {http.StatusBadRequest, false}} {
		t.Run("answer "+strconv.Itoa(tc.status), func(t *testing.T) {
			rc := newHTTPJSONReceiver(t, tc.status)
			e := testExporter(t, nil)
			apply(t, e, logsTo("h", rc.URL, nil))
			before := dropped(telemetryexport.DropRejected)
			e.OfferLogs(entries(3, "line"))
			require.Eventually(t, func() bool { s := stateOf(t, e, "h"); return s.Sent+s.Dropped == 3 }, 5*time.Second, 5*time.Millisecond)
			s := stateOf(t, e, "h")
			_, headers, violations := rc.got()
			require.Empty(t, violations)
			require.Len(t, headers, 1, "never retried")
			if tc.sent {
				require.Equal(t, telemetryexport.StateDelivering, s.State)
				require.EqualValues(t, 3, s.Sent)
				return
			}
			require.Equal(t, telemetryexport.StateFailing, s.State)
			require.Equal(t, "http_"+strconv.Itoa(tc.status), s.LastError)
			require.EqualValues(t, 3, s.Dropped)
			require.InDelta(t, 3, dropped(telemetryexport.DropRejected)-before, 0.5)
		})
	}
}
