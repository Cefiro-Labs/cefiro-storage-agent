package reporting

import (
	agenterrors "github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/errors"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metrics"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metrics/metricstest"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/services/streamutil"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/agentwire"
	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/changewire"
	"context"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"testing"
	"testing/synctest"
	"time"
)

type receiptSender func(context.Context, *v1.ChangeSet) error

func (f receiptSender) Send(ctx context.Context, cs *v1.ChangeSet) error { return f(ctx, cs) }

// replyWith answers every set it sends with a correlated receipt.
func replyWith(qp *QueueProcessor, status, message string) receiptSender {
	return func(_ context.Context, cs *v1.ChangeSet) error {
		go qp.handleResponse(&v1.ChangeResponse{Status: status, MessageId: cs.GetMetadata().GetMessageId(), Message: message})
		return nil
	}
}

// The agent advertises that it understands "rejected" on every stream, and
// keeps the capabilities it already offered.
func TestReportStreamAdvertisesRejection(t *testing.T) {
	md, ok := metadata.FromOutgoingContext(reportStreamContext(context.Background()))
	require.True(t, ok)
	require.Equal(t, []string{"1"}, md.Get("x-cefiro-report-rejection"))
	require.Equal(t, []string{"2"}, md.Get("x-cefiro-report-protocol"))
	require.Equal(t, []string{"1"}, md.Get("x-cefiro-capacity-protocol"))
}

// Spec: agent-kinds-and-outbox criterion 7. Events and RADOS reports, durable
// kinds in the catalog, wait in the bounded in-memory queue like every other
// report and are sent once from it: the agent keeps no other copy.
func TestDurableKindsShipThroughTheMemoryQueue(t *testing.T) {
	qp := testQueueProcessor(4)
	sets := []*v1.ChangeSet{
		{Metadata: &v1.ChangeMetadata{MessageId: "events", ScanType: "event"}, Added: []*v1.ResourceChange{{Identifier: &v1.ResourceIdentifier{Kind: agentwire.KubernetesEventKind, Name: "osd-0.1"}}}},
		{Metadata: &v1.ChangeMetadata{MessageId: "rados", ScanType: "rados:full"}, Updated: []*v1.ResourceChange{{Identifier: &v1.ResourceIdentifier{Kind: "ceph_osd_dump", Name: "rook-ceph"}}}},
	}
	var queued int64
	for _, cs := range sets {
		for _, change := range append(cs.Added, cs.Updated...) {
			require.True(t, agentwire.IsDurableKind(change.GetIdentifier().GetKind()), "fixture kinds are durable-class")
		}
		require.NoError(t, qp.EnqueueChangeSet(context.Background(), cs, time.Second))
		queued += int64(proto.Size(cs))
	}
	require.Len(t, qp.changesQueue, len(sets))
	require.Equal(t, queued, qp.queuedBytes.Load(), "durable kinds count against the queue budget")
	sent := map[string]int{}
	sender := receiptSender(func(_ context.Context, cs *v1.ChangeSet) error {
		sent[cs.GetMetadata().GetMessageId()]++
		return replyWith(qp, "ack", "")(context.Background(), cs)
	})
	for len(qp.changesQueue) > 0 {
		cs := <-qp.changesQueue
		qp.queuedBytes.Add(-int64(proto.Size(cs)))
		require.True(t, qp.processQueuedChangeSet(context.Background(), cs, sender))
	}
	require.Equal(t, map[string]int{"events": 1, "rados": 1}, sent)
	require.Zero(t, qp.queuedBytes.Load())
}

// Spec: agent-kinds-and-outbox criterion 26. Only the receipt correlated by
// message ID completes a send, and only an "ack" proves persistence.
func TestCorrelatedACKMustMatchPersistedMessage(t *testing.T) {
	qp := testQueueProcessor(4)
	cs := &v1.ChangeSet{Metadata: &v1.ChangeMetadata{MessageId: "original", ScanType: "rados:full"}}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sent := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- qp.sendWithReceipt(ctx, cs, receiptSender(func(context.Context, *v1.ChangeSet) error { close(sent); return nil }))
	}()
	<-sent
	qp.handleResponse(&v1.ChangeResponse{Status: "ack", MessageId: "other"})
	select {
	case <-done:
		t.Fatal("wrong ACK completed the send")
	case <-time.After(50 * time.Millisecond):
	}
	require.Zero(t, qp.lastAck.Load(), "an uncorrelated ACK proves nothing")
	qp.handleResponse(&v1.ChangeResponse{Status: "ack", MessageId: "original"})
	require.NoError(t, <-done)
	require.NotZero(t, qp.lastAck.Load())
}

// Spec: agent-kinds-and-outbox criterion 26. A policy refusal (the
// subscription excludes the report) completes its own send and nothing else:
// the report is not sent again and not counted as dropped, the stream stays
// open, and the refusal stored nothing, so it is not the persistence ACK that
// refreshes last_persisted_ack.
func TestPolicyRejectedIsNotAPersistenceAck(t *testing.T) {
	mc, err := metrics.NewCollector(prometheus.NewRegistry())
	require.NoError(t, err)
	qp := testQueueProcessor(4)
	qp.metrics = mc
	sent := map[string]int{}
	sender := receiptSender(func(_ context.Context, cs *v1.ChangeSet) error {
		id := cs.GetMetadata().GetMessageId()
		sent[id]++
		if id != "refused" {
			return replyWith(qp, agentwire.StatusAck, "")(context.Background(), cs)
		}
		qp.handleResponse(&v1.ChangeResponse{Status: agentwire.StatusPolicyRejected, MessageId: "unrelated"})
		return replyWith(qp, agentwire.StatusPolicyRejected, "subscription excludes the report")(context.Background(), cs)
	})
	dropped := metrics.DropCounter(metrics.DropReporting, "send_failed")
	before := testutil.ToFloat64(dropped)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	for _, id := range []string{"refused", "next"} {
		require.NoError(t, qp.EnqueueChangeSet(ctx, &v1.ChangeSet{Metadata: &v1.ChangeMetadata{MessageId: id, ScanType: "rados:full"}}, time.Second))
	}
	process := func() {
		t.Helper()
		cs := <-qp.changesQueue
		qp.queuedBytes.Add(-int64(proto.Size(cs)))
		require.True(t, qp.processQueuedChangeSet(ctx, cs, sender), "a policy refusal keeps the stream")
	}
	process()
	require.Zero(t, qp.lastAck.Load(), "a policy refusal stored nothing")
	process()
	require.Equal(t, map[string]int{"refused": 1, "next": 1}, sent, "the refused report is not sent again")
	require.Equal(t, before, testutil.ToFloat64(dropped), "a policy refusal is not a dropped report")
	require.NotZero(t, qp.lastAck.Load(), "the report behind it was acknowledged")
}

// Spec: agent-kinds-and-outbox criterion 22. A report the API answers
// "rejected" can never be persisted: it is dropped and counted, the stream
// stays open, it is never sent again, and the reports behind it are sent.
func TestRejectedReportIsDroppedNotRetried(t *testing.T) {
	mc, err := metrics.NewCollector(prometheus.NewRegistry())
	require.NoError(t, err)
	qp := testQueueProcessor(4)
	qp.metrics = mc
	sent := map[string]int{}
	sender := receiptSender(func(_ context.Context, cs *v1.ChangeSet) error {
		id := cs.GetMetadata().GetMessageId()
		sent[id]++
		reply := "ack"
		if id == "refused" {
			reply = "rejected"
		}
		return replyWith(qp, reply, "invalid exact resource JSON")(context.Background(), cs)
	})
	dropped := metrics.DropCounter(metrics.DropReporting, "send_failed")
	before := testutil.ToFloat64(dropped)
	for _, id := range []string{"refused", "next"} {
		require.NoError(t, qp.EnqueueChangeSet(context.Background(), &v1.ChangeSet{Metadata: &v1.ChangeMetadata{MessageId: id, ScanType: "rados:full"}}, time.Second))
	}
	for len(qp.changesQueue) > 0 {
		cs := <-qp.changesQueue
		qp.queuedBytes.Add(-int64(proto.Size(cs)))
		require.True(t, qp.processQueuedChangeSet(context.Background(), cs, sender), "a rejection keeps the stream")
	}
	require.Equal(t, map[string]int{"refused": 1, "next": 1}, sent, "the rejected report is not sent again")
	require.Equal(t, before+1, testutil.ToFloat64(dropped))
	require.NotZero(t, qp.lastAck.Load(), "the report behind it was acknowledged")
}

// A send whose receipt never arrives fails, and a receipt awaited for longer
// than 30 seconds degrades reporting health.
func TestUnacknowledgedReportDegradesHealth(t *testing.T) {
	qp := testQueueProcessor(4)
	cs := &v1.ChangeSet{Metadata: &v1.ChangeMetadata{MessageId: "pending", ScanType: "rados:full"}}
	ctx, cancel := context.WithCancel(context.Background())
	err := qp.sendWithReceipt(ctx, cs, receiptSender(func(context.Context, *v1.ChangeSet) error { cancel(); return nil }))
	require.Error(t, err)
	require.True(t, qp.receiptHealthy(), "nothing is awaited once the send gave up")
	stalled := time.Now().Add(-time.Minute)
	qp.awaitingSince.Store(&stalled)
	require.False(t, qp.receiptHealthy())
}

// Spec: agent-connection.md, Error classification. A persistence receipt
// that does not arrive within the transfer timeout plus 30 seconds fails the
// send as a stream error, which retires the stream with it as the down reason.
// It is a remote failure: it waits on the API's persistence, which an agent
// restart cannot speed up, so the connection monitor never restarts for it.
func TestMissingReceiptIsARemoteStreamFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		qp := testQueueProcessor(4)
		cs := &v1.ChangeSet{Metadata: &v1.ChangeMetadata{MessageId: "unanswered", ScanType: "rados:full"}}
		started := time.Now()
		err := qp.sendWithReceipt(t.Context(), cs, receiptSender(func(context.Context, *v1.ChangeSet) error { return nil }))
		require.Equal(t, changewire.TransferTimeout+30*time.Second, time.Since(started))
		require.Equal(t, codes.Unavailable, status.Code(err))
		require.True(t, streamutil.IsStreamError(err), "the stream is retired with this down reason")
		require.True(t, agenterrors.ExternalConnectionFailure(err), "the monitor never restarts for a missing receipt")
		require.False(t, agenterrors.IsLocalFailure(err))
	})
}

// The receipt state is published even while the service is disconnected:
// that is when operators most need it.
func TestDisconnectedHealthStillPublishesReceiptState(t *testing.T) {
	collector, g := metricstest.New(t)
	qp := testQueueProcessor(4)
	qp.metrics = collector
	since := time.Now().Add(-time.Minute)
	qp.awaitingSince.Store(&since)
	s := &Service{queueProcessor: qp}
	require.False(t, s.IsHealthy())
	value, ok := g.Gauge("cefiro_storage_agent_reporting_state", "state", "pending_since_unix_seconds")
	require.True(t, ok, "disconnected service did not expose the awaited receipt")
	require.EqualValues(t, since.Unix(), value)
}

func TestSendWithReceipt_PanicDoesNotLeakReceipt(t *testing.T) {
	qp := testQueueProcessor(4)
	cs := &v1.ChangeSet{Metadata: &v1.ChangeMetadata{MessageId: "panic-send", ScanType: "rados:full"}}
	require.Panics(t, func() {
		_ = qp.sendWithReceipt(context.Background(), cs, receiptSender(func(context.Context, *v1.ChangeSet) error {
			panic("boom in send")
		}))
	})
	require.True(t, qp.receiptHealthy(), "panicking sendWithReceipt must unregister its receipt")
	require.Nil(t, qp.awaitingSince.Load())
	qp.receiptMu.Lock()
	defer qp.receiptMu.Unlock()
	require.Empty(t, qp.receipts)
}

func TestHandleResponse_UpdatesLastAckBeforePublishingState(t *testing.T) {
	collector, g := metricstest.New(t)
	qp := testQueueProcessor(4)
	qp.metrics = collector
	cs := &v1.ChangeSet{Metadata: &v1.ChangeMetadata{MessageId: "ack-order", ScanType: "rados:full"}}
	id, _ := qp.registerReceipt(cs)

	qp.handleResponse(&v1.ChangeResponse{Status: agentwire.StatusAck, MessageId: id})

	ackMetric, ok := g.Gauge("cefiro_storage_agent_reporting_state", "state", "last_ack_unix_seconds")
	require.True(t, ok)
	require.Greater(t, ackMetric, float64(0), "last_ack_unix_seconds must be updated before RecordReportState runs")
	require.Nil(t, qp.awaitingSince.Load())
}

func TestPipelinedReceiptsNewerACKCannotHideAStalledReport(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		qp := testQueueProcessor(maxInFlightReports)
		old, pending := qp.registerReceipt(&v1.ChangeSet{})
		time.Sleep(receiptStallLimit + time.Second)
		newer, _ := qp.registerReceipt(&v1.ChangeSet{})
		qp.handleResponse(&v1.ChangeResponse{Status: agentwire.StatusAck, MessageId: newer})
		require.False(t, qp.receiptHealthy())
		require.Equal(t, pending.started, *qp.awaitingSince.Load())
		qp.handleResponse(&v1.ChangeResponse{Status: agentwire.StatusAck, MessageId: old})
		require.True(t, qp.receiptHealthy())
	})
}
