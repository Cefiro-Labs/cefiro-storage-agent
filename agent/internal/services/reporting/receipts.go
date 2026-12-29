package reporting

import (
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/agentwire"
	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/changewire"
	"context"
	"errors"
	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"time"
)

// reportStreamContext opens ReportChanges asking for report-v2 and announcing
// what this agent understands: the capacity gate's policy_rejected receipts
// and the rejected receipt of a report the API can never persist
// (agentwire.StatusRejected: nothing was persisted, so retrying it cannot
// succeed).
func reportStreamContext(ctx context.Context) context.Context {
	return metadata.AppendToOutgoingContext(ctx,
		agentwire.ReportProtocolHeader, agentwire.ReportProtocolV2,
		agentwire.CapacityProtocolHeader, agentwire.CapacityProtocolV1,
		agentwire.ReportRejectionHeader, agentwire.ReportRejectionV1)
}

// errReportRejected wraps the API's reason for a rejected receipt.
var errReportRejected = errors.New("report rejected by the API as permanently invalid")

type rejectedError struct{ reason string }

func (e *rejectedError) Error() string { return errReportRejected.Error() + ": " + e.reason }
func (e *rejectedError) Unwrap() error { return errReportRejected }

type pendingReceipt struct {
	done     chan struct{}
	started  time.Time
	rejected string
}

// applyNegotiation records the API's answer to a stream's opening: v2 when it
// negotiated report-v2, rawOnly when it also took raw_json-only resources.
// Each answer replaces the last: an API rolled back to a version without the
// capability gets the Struct again, and so does every answer the agent
// refuses. A report-v2 answer clears every oversized mark.
func (qp *QueueProcessor) applyNegotiation(v2, rawOnly bool) {
	if v2 {
		qp.oversized.Clear()
	}
	qp.rawJSONOnly.Store(v2 && rawOnly)
}

// handleResponse completes the send awaiting the receipt the API answered:
// receipts are all the response reader takes (acceptReportProtocol takes the
// negotiation).
func (qp *QueueProcessor) handleResponse(r *v1.ChangeResponse) {
	if (r.Status != agentwire.StatusAck && r.Status != agentwire.StatusPolicyRejected && r.Status != agentwire.StatusRejected) || r.MessageId == "" {
		return
	}
	qp.receiptMu.Lock()
	defer qp.receiptMu.Unlock()
	receipt := qp.receipts[r.MessageId]
	if receipt == nil {
		return
	}
	delete(qp.receipts, r.MessageId)
	if r.Status == agentwire.StatusRejected {
		// Nothing was persisted, and resending cannot succeed: the send worker
		// drops the report.
		receipt.rejected = r.Message
		if receipt.rejected == "" {
			receipt.rejected = "no reason given"
		}
		qp.updateAwaitingSinceLocked()
		close(receipt.done)
		return
	}
	// Only a persistence ACK proves the API is storing reports: a policy
	// refusal stored nothing, so it must not refresh the last ACK.
	now := time.Now()
	if r.Status == agentwire.StatusAck {
		qp.lastAck.Store(now.UnixNano())
	}
	qp.updateAwaitingSinceLocked()
	close(receipt.done)
}

// Track the oldest outstanding receipt even if newer reports have been
// acknowledged. Caller holds receiptMu.
func (qp *QueueProcessor) updateAwaitingSinceLocked() {
	var oldest time.Time
	for _, r := range qp.receipts {
		if oldest.IsZero() || r.started.Before(oldest) {
			oldest = r.started
		}
	}
	if oldest.IsZero() {
		qp.awaitingSince.Store(nil)
	} else {
		qp.awaitingSince.Store(&oldest)
	}
	qp.receiptHealthy()
}

func (qp *QueueProcessor) registerReceipt(cs *v1.ChangeSet) (string, *pendingReceipt) {
	if cs.Metadata == nil {
		cs.Metadata = &v1.ChangeMetadata{}
	}
	if cs.Metadata.MessageId == "" {
		cs.Metadata.MessageId = uuid.NewString()
	}
	id := cs.Metadata.MessageId
	receipt := &pendingReceipt{done: make(chan struct{}), started: time.Now()}
	qp.receiptMu.Lock()
	if qp.receipts == nil {
		qp.receipts = make(map[string]*pendingReceipt)
	}
	qp.receipts[id] = receipt
	qp.updateAwaitingSinceLocked()
	qp.receiptMu.Unlock()
	return id, receipt
}

func (qp *QueueProcessor) unregisterReceipt(id string, receipt *pendingReceipt) {
	qp.receiptMu.Lock()
	if qp.receipts[id] == receipt {
		delete(qp.receipts, id)
		qp.updateAwaitingSinceLocked()
	}
	qp.receiptMu.Unlock()
}

func (qp *QueueProcessor) waitReceipt(callCtx context.Context, id string, receipt *pendingReceipt) error {
	defer qp.unregisterReceipt(id, receipt)
	select {
	case <-receipt.done:
		if receipt.rejected != "" {
			return &rejectedError{reason: receipt.rejected}
		}
		return nil
	case <-callCtx.Done():
		return status.Errorf(codes.Unavailable, "report persistence receipt not received: %v", callCtx.Err())
	}
}

func (qp *QueueProcessor) sendWithReceipt(ctx context.Context, cs *v1.ChangeSet, sender ChangeSetSender) error {
	id, receipt := qp.registerReceipt(cs)
	defer qp.unregisterReceipt(id, receipt)
	callCtx, cancel := context.WithTimeout(ctx, changewire.TransferTimeout+30*time.Second)
	defer cancel()
	if err := changewire.Send(callCtx, cs, qp.messageLimit(), sender.Send); err != nil {
		return err
	}
	return qp.waitReceipt(callCtx, id, receipt)
}

// receiptStallLimit is how long a persistence receipt may be awaited before
// reporting health degrades.
const receiptStallLimit = 30 * time.Second

// receiptHealthy reports whether no persistence receipt has been awaited for
// longer than receiptStallLimit, and publishes the report state metrics.
func (qp *QueueProcessor) receiptHealthy() bool {
	started := qp.awaitingSince.Load()
	if qp.metrics != nil {
		qp.metrics.RecordReportState(qp.lastAck.Load()/int64(time.Second), unixSeconds(started))
	}
	// Monotonic: a wall-clock step neither raises nor hides a stall.
	return started == nil || time.Since(*started) < receiptStallLimit
}

// unixSeconds is the wall-clock reading of an awaited receipt's start, 0 when
// none is awaited.
func unixSeconds(t *time.Time) int64 {
	if t == nil {
		return 0
	}
	return t.Unix()
}

// ReportState is the report_persistence diagnostic of the api_streams check.
func (s *Service) ReportState() map[string]interface{} {
	qp := s.queueProcessor
	if qp == nil {
		return nil
	}
	return map[string]interface{}{
		"last_persisted_ack_unix": qp.lastAck.Load() / int64(time.Second),
		"awaiting_since_unix":     unixSeconds(qp.awaitingSince.Load()),
	}
}
