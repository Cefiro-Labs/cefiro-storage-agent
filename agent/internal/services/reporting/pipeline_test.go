package reporting

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	agenterrors "github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/errors"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metrics"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/agentwire"
	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func fullBatch(scanTime time.Time, seq int) *v1.ChangeSet {
	return &v1.ChangeSet{
		Metadata: &v1.ChangeMetadata{
			MessageId:   fmt.Sprintf("b-%d", seq),
			ScanType:    agentwire.ScanFull,
			ScanTime:    timestamppb.New(scanTime),
			SequenceNum: int32(seq),
		},
		Updated: []*v1.ResourceChange{{
			Identifier: &v1.ResourceIdentifier{Kind: "Pod", Namespace: "rook-ceph", Name: fmt.Sprintf("osd-%d", seq)},
			RawJson:    []byte(`{"kind":"Pod"}`),
		}},
	}
}

func fullTrailer(scanTime time.Time, totalBatches int) *v1.ChangeSet {
	return &v1.ChangeSet{
		Metadata: &v1.ChangeMetadata{
			MessageId:    "trailer",
			ScanType:     agentwire.ScanFull,
			ScanTime:     timestamppb.New(scanTime),
			IsFinalBatch: true,
			SequenceNum:  int32(totalBatches),
			TotalBatches: int32(totalBatches),
		},
	}
}

func TestSendWorker_PipelinedReceiptsAndFinalBatchBarrier(t *testing.T) {
	synctest.Test(t, testSendWorker_PipelinedReceiptsAndFinalBatchBarrier)
}

func testSendWorker_PipelinedReceiptsAndFinalBatchBarrier(t *testing.T) {
	const batches = 40
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	qp := NewQueueProcessor(batches+2, logger, agenterrors.NewErrorHandler(logger), nil)
	qp.rawJSONOnly.Store(true)
	scanTime := time.Now()
	for i := 1; i <= batches; i++ {
		require.NoError(t, qp.EnqueueChangeSet(context.Background(), fullBatch(scanTime, i), time.Second))
	}
	require.NoError(t, qp.EnqueueChangeSet(context.Background(), fullTrailer(scanTime, batches+1), time.Second))

	var (
		inFlight, maxInFlight atomic.Int32
		ackedCount            atomic.Int32
		ackedAtTrailerSend    atomic.Int32
		mu                    sync.Mutex
		sendOrder             []string
		ackWG                 sync.WaitGroup
	)
	trailerAcked := make(chan struct{})

	sender := receiptSender(func(_ context.Context, cs *v1.ChangeSet) error {
		id := cs.GetMetadata().GetMessageId()
		mu.Lock()
		sendOrder = append(sendOrder, id)
		mu.Unlock()
		if id == "trailer" {
			ackedAtTrailerSend.Store(ackedCount.Load())
		}
		cur := inFlight.Add(1)
		for {
			prev := maxInFlight.Load()
			if cur <= prev || maxInFlight.CompareAndSwap(prev, cur) {
				break
			}
		}
		ackWG.Add(1)
		time.AfterFunc(15*time.Millisecond, func() {
			defer ackWG.Done()
			inFlight.Add(-1)
			if id != "trailer" {
				ackedCount.Add(1)
			}
			qp.handleResponse(&v1.ChangeResponse{Status: agentwire.StatusAck, MessageId: id})
			if id == "trailer" {
				close(trailerAcked)
			}
		})
		return nil
	})

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		qp.SendWorker(ctx, sender)
	}()

	select {
	case <-trailerAcked:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for pipelined scan trailer")
	}
	cancel()
	<-done
	ackWG.Wait()

	require.GreaterOrEqual(t, int(maxInFlight.Load()), 8, "batches must pipeline concurrently")
	require.LessOrEqual(t, int(maxInFlight.Load()), maxInFlightReports, "in-flight receipts must stay bounded")
	require.EqualValues(t, batches, ackedAtTrailerSend.Load(), "IsFinalBatch trailer must wait for all prior receipts before sending")
	require.Len(t, sendOrder, batches+1)
	require.Equal(t, "trailer", sendOrder[batches])
	require.Nil(t, qp.awaitingSince.Load(), "awaitingSince must clear once all receipts settle")
}

func TestSendWorker_MidScanRejectionPoisonsBeforeTrailer(t *testing.T) {
	synctest.Test(t, testSendWorker_MidScanRejectionPoisonsBeforeTrailer)
}

func testSendWorker_MidScanRejectionPoisonsBeforeTrailer(t *testing.T) {
	const batches = 20
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	qp := NewQueueProcessor(batches+2, logger, agenterrors.NewErrorHandler(logger), nil)
	qp.rawJSONOnly.Store(true)
	scanTime := time.Now()
	for i := 1; i <= batches; i++ {
		require.NoError(t, qp.EnqueueChangeSet(context.Background(), fullBatch(scanTime, i), time.Second))
	}
	require.NoError(t, qp.EnqueueChangeSet(context.Background(), fullTrailer(scanTime, batches+1), time.Second))

	var trailerSent atomic.Bool
	var ackWG sync.WaitGroup
	sender := receiptSender(func(_ context.Context, cs *v1.ChangeSet) error {
		id := cs.GetMetadata().GetMessageId()
		if id == "trailer" {
			trailerSent.Store(true)
		}
		ackWG.Add(1)
		time.AfterFunc(10*time.Millisecond, func() {
			defer ackWG.Done()
			st := agentwire.StatusAck
			if id == "b-12" {
				st = agentwire.StatusRejected
			}
			qp.handleResponse(&v1.ChangeResponse{Status: st, MessageId: id, Message: "bad row"})
		})
		return nil
	})

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		qp.SendWorker(ctx, sender)
	}()

	require.Eventually(t, func() bool {
		return len(qp.changesQueue) == 0 && qp.awaitingSince.Load() == nil && !qp.poisoned.Load()
	}, 3*time.Second, 10*time.Millisecond, "trailer should consume and settle the poison")
	cancel()
	<-done
	ackWG.Wait()
	require.False(t, trailerSent.Load(), "rejected data batch must poison the scan before trailer barrier sends")
}

func TestSendWorker_MidScanStreamDropPoisonsCycleAndExitsFast(t *testing.T) {
	synctest.Test(t, testSendWorker_MidScanStreamDropPoisonsCycleAndExitsFast)
}

func testSendWorker_MidScanStreamDropPoisonsCycleAndExitsFast(t *testing.T) {
	const batches = 50
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	qp := NewQueueProcessor(batches+2, logger, agenterrors.NewErrorHandler(logger), nil)
	qp.rawJSONOnly.Store(true)
	scanTime := time.Now()
	for i := 1; i <= batches; i++ {
		require.NoError(t, qp.EnqueueChangeSet(context.Background(), fullBatch(scanTime, i), time.Second))
	}
	require.NoError(t, qp.EnqueueChangeSet(context.Background(), fullTrailer(scanTime, batches+1), time.Second))

	var streamErrCount atomic.Int32
	qp.SetStreamErrorCallback(func(error) { streamErrCount.Add(1) })

	var sent atomic.Int32
	var ackWG sync.WaitGroup
	sender := receiptSender(func(_ context.Context, cs *v1.ChangeSet) error {
		n := sent.Add(1)
		if n >= 25 {
			return status.Error(codes.Unavailable, "stream dropped mid-scan")
		}
		id := cs.GetMetadata().GetMessageId()
		ackWG.Add(1)
		time.AfterFunc(10*time.Millisecond, func() {
			defer ackWG.Done()
			qp.handleResponse(&v1.ChangeResponse{Status: agentwire.StatusAck, MessageId: id})
		})
		return nil
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})
	start := time.Now()
	go func() {
		defer close(done)
		qp.SendWorker(ctx, sender)
	}()

	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("SendWorker did not exit promptly after mid-scan drop")
	}
	ackWG.Wait()
	require.Less(t, time.Since(start), 2*time.Second)
	require.EqualValues(t, 1, streamErrCount.Load(), "stream error callback must fire once")
	require.True(t, qp.poisoned.Load(), "mid-scan drop must poison the scan cycle")

	// Replacement worker drains the remaining batches and must discard the poisoned trailer.
	var trailerSent atomic.Bool
	replacement := receiptSender(func(_ context.Context, cs *v1.ChangeSet) error {
		if isScanCompletionSignal(cs) {
			trailerSent.Store(true)
		}
		return replyWith(qp, agentwire.StatusAck, "")(context.Background(), cs)
	})
	repCtx, repCancel := context.WithCancel(context.Background())
	repDone := make(chan struct{})
	go func() {
		defer close(repDone)
		qp.SendWorker(repCtx, replacement)
	}()
	require.Eventually(t, func() bool {
		return len(qp.changesQueue) == 0 && qp.awaitingSince.Load() == nil
	}, 3*time.Second, 10*time.Millisecond)
	repCancel()
	<-repDone
	require.False(t, trailerSent.Load(), "replacement worker must drop the poisoned scan's trailer")
}

func TestSendWorker_DispatchPanicDoesNotLeakReceipt(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	qp := NewQueueProcessor(4, logger, agenterrors.NewErrorHandler(logger), nil)
	qp.rawJSONOnly.Store(true)
	var streamErrs atomic.Int32
	qp.SetStreamErrorCallback(func(error) { streamErrs.Add(1) })

	scanTime := time.Now()
	require.NoError(t, qp.EnqueueChangeSet(context.Background(), fullBatch(scanTime, 1), time.Second))

	sender := receiptSender(func(context.Context, *v1.ChangeSet) error {
		panic("boom during dispatch send")
	})

	done := make(chan struct{})
	go func() {
		defer close(done)
		qp.SendWorker(context.Background(), sender)
	}()

	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("SendWorker did not exit after dispatch panic")
	}

	require.EqualValues(t, 1, streamErrs.Load())
	require.True(t, qp.receiptHealthy(), "panicking dispatch must not leak receipt or degrade health")
	require.Nil(t, qp.awaitingSince.Load())
	qp.receiptMu.Lock()
	defer qp.receiptMu.Unlock()
	require.Empty(t, qp.receipts)
}

func TestReportPipeline_ConcurrentNonFullAndFullScanErrorsPoisonFullScan(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	qp := NewQueueProcessor(4, logger, agenterrors.NewErrorHandler(logger), nil)
	qp.rawJSONOnly.Store(true)
	var streamErrs atomic.Int32
	qp.SetStreamErrorCallback(func(error) { streamErrs.Add(1) })

	scanTime := time.Now()
	nonFull := &v1.ChangeSet{
		Metadata: &v1.ChangeMetadata{MessageId: "evt-1", ScanType: "event"},
		Added: []*v1.ResourceChange{{
			Identifier: &v1.ResourceIdentifier{Kind: agentwire.KubernetesEventKind, Name: "e1"},
		}},
	}
	full := fullBatch(scanTime, 1)

	ctx := context.Background()
	pipe, _ := newReportPipeline(qp, ctx)
	defer pipe.close()
	pipe.mu.Lock()
	pipe.inFlight["evt-1"] = nonFull
	pipe.mu.Unlock()

	streamErr := status.Error(codes.Unavailable, "stream broken")
	// Even if the non-full batch wins errOnce first and B is not yet in inFlight
	// (or already removed), B calling handleError must still poison its ScanTime.
	pipe.handleError(ctx, nonFull, streamErr)
	require.False(t, qp.poisoned.Load(), "non-full batch alone does not poison a full scan")

	pipe.handleError(ctx, full, streamErr)
	require.True(t, qp.poisoned.Load(), "full-scan batch must still poison its ScanTime even after non-full won errOnce")
	require.EqualValues(t, 1, streamErrs.Load(), "stream error callback fires once")
}

type panicOnMsgHandler struct {
	slog.Handler
	target string
}

func (h panicOnMsgHandler) Handle(ctx context.Context, r slog.Record) error {
	if r.Message == h.target {
		panic("simulated awaitReceipt panic")
	}
	return h.Handler.Handle(ctx, r)
}

func TestReportPipeline_AwaitReceiptPanicIsRecovered(t *testing.T) {
	var logs bytes.Buffer
	base := slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug})
	panicLogger := slog.New(panicOnMsgHandler{Handler: base, target: "Changeset sent successfully from queue"})
	errLogger := slog.New(base)
	mc, err := metrics.NewCollector(prometheus.NewRegistry())
	require.NoError(t, err)
	qp := NewQueueProcessor(4, panicLogger, agenterrors.NewErrorHandler(errLogger), mc)
	qp.rawJSONOnly.Store(true)

	var streamErrs atomic.Int32
	qp.SetStreamErrorCallback(func(error) { streamErrs.Add(1) })

	scanTime := time.Now()
	cs := fullBatch(scanTime, 1)
	sibling := fullBatch(scanTime, 2)

	ctx := context.Background()
	pipe, pipeCtx := newReportPipeline(qp, ctx)
	require.True(t, pipe.acquireSlot(ctx, pipeCtx))
	id, receipt := qp.registerReceipt(cs)
	pipe.mu.Lock()
	pipe.inFlight[id] = cs
	pipe.inFlight["sibling"] = sibling
	pipe.mu.Unlock()

	callCtx, cancel := context.WithCancel(pipeCtx)
	pipe.wg.Add(1)
	go pipe.awaitReceipt(ctx, callCtx, cancel, id, receipt, cs)

	qp.handleResponse(&v1.ChangeResponse{Status: agentwire.StatusAck, MessageId: id})
	pipe.wg.Wait()

	require.True(t, pipe.failed.Load())
	require.Error(t, pipeCtx.Err(), "panic in awaitReceipt must cancel pipeline context")
	require.True(t, qp.poisoned.Load(), "panic in awaitReceipt must poison the scan cycle")
	require.EqualValues(t, 1, streamErrs.Load(), "panic in awaitReceipt must request worker replacement")
	require.True(t, qp.receiptHealthy())
	require.Contains(t, logs.String(), "Panic recovered")
}

func TestSendWorker_AbortedEventsBatchCountedAndCancelledPipelinePreservesQueuedNextScan(t *testing.T) {
	var logs bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logs, nil))
	mc, err := metrics.NewCollector(prometheus.NewRegistry())
	require.NoError(t, err)
	qp := NewQueueProcessor(8, logger, agenterrors.NewErrorHandler(logger), mc)
	qp.rawJSONOnly.Store(true)

	dropped := metrics.DropCounter(metrics.DropReporting, "send_failed")
	beforeDrops := testutil.ToFloat64(dropped)

	// Enqueue an events batch, a failing batch, and a newer full-scan batch T2.
	eventsCS := &v1.ChangeSet{
		Metadata: &v1.ChangeMetadata{MessageId: "evt-aborted", ScanType: "event"},
		Added: []*v1.ResourceChange{{
			Identifier: &v1.ResourceIdentifier{Kind: agentwire.KubernetesEventKind, Name: "ev-1"},
		}},
	}
	t1 := time.Now()
	t2 := t1.Add(time.Minute)
	failCS := fullBatch(t1, 1)
	nextScanCS := fullBatch(t2, 1)

	require.NoError(t, qp.EnqueueChangeSet(context.Background(), eventsCS, time.Second))
	require.NoError(t, qp.EnqueueChangeSet(context.Background(), failCS, time.Second))

	eventsSent := make(chan struct{})
	failReturned := make(chan struct{})
	sender := receiptSender(func(_ context.Context, cs *v1.ChangeSet) error {
		switch cs.GetMetadata().GetMessageId() {
		case "evt-aborted":
			close(eventsSent)
			return nil
		case "b-1":
			<-eventsSent
			// Enqueue newer scan T2 right as T1 fails so we verify SendWorker does
			// not dequeue T2 after pipe.ctx is cancelled.
			require.NoError(t, qp.EnqueueChangeSet(context.Background(), nextScanCS, time.Second))
			close(failReturned)
			return status.Error(codes.Unavailable, "stream dropped")
		default:
			t.Errorf("unexpected send of %s after stream error", cs.GetMetadata().GetMessageId())
			return nil
		}
	})

	done := make(chan struct{})
	go func() {
		defer close(done)
		qp.SendWorker(context.Background(), sender)
	}()

	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("SendWorker did not exit after stream error")
	}
	<-failReturned

	require.Equal(t, beforeDrops+2, testutil.ToFloat64(dropped), "both primary failed batch and aborted in-flight events batch must count as send_failed")
	require.Contains(t, logs.String(), "In-flight Kubernetes Events batch dropped after stream error")
	require.Len(t, qp.changesQueue, 1, "newer scan T2 must remain queued for the replacement worker")
	remaining := <-qp.changesQueue
	require.Equal(t, nextScanCS.Metadata.ScanTime.AsTime(), remaining.Metadata.ScanTime.AsTime())
}
