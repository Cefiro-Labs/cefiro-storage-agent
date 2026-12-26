package reporting

import (
	"context"
	"io"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"

	agenterrors "github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/errors"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metrics/metricstest"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/services/streamutil"

	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// runSendWorker runs qp's send worker on sm, and hands the API's answers on
// sm's stream to qp as the service's response handler does.
func runSendWorker(t *testing.T, qp *QueueProcessor, sm *streamutil.Manager[v1.ChangeSet, v1.ChangeResponse]) (context.Context, context.CancelFunc) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(sm.Close) // ends the reader below
	if stream, _ := sm.Snapshot(); stream != nil {
		go func() {
			for {
				response, err := stream.Recv()
				if err != nil {
					return
				}
				qp.handleResponse(response)
			}
		}()
	}
	go qp.SendWorker(ctx, sm)
	return ctx, cancel
}

func TestSendWorker_SendsChangeSet(t *testing.T) {
	qp := testQueueProcessor(4)
	stream := &mockReportChangesStream{}
	sm := openedStreamMgr(t, stream, time.Second)

	ctx, cancel := runSendWorker(t, qp, sm)
	defer cancel()

	require.NoError(t, qp.EnqueueChangeSet(ctx, dataBatch(), 0))
	require.Eventually(t, func() bool { return len(stream.sentSets()) == 1 }, 2*time.Second, 10*time.Millisecond)
}

func TestSendWorker_StreamErrorTriggersCallback(t *testing.T) {
	qp := testQueueProcessor(4)
	var called atomic.Bool
	qp.SetStreamErrorCallback(func(error) { called.Store(true) })

	stream := &mockReportChangesStream{sendErr: status.Error(codes.Unavailable, "down"), failsLeft: -1}
	sm := openedStreamMgr(t, stream, time.Second)

	ctx, cancel := runSendWorker(t, qp, sm)
	defer cancel()

	require.NoError(t, qp.EnqueueChangeSet(ctx, dataBatch(), 0))
	require.Eventually(t, func() bool { return called.Load() }, 2*time.Second, 10*time.Millisecond)
}

func TestSendWorker_NonStreamErrorContinues(t *testing.T) {
	qp := testQueueProcessor(4)
	stream := &mockReportChangesStream{
		sendErr:   status.Error(codes.ResourceExhausted, "too big"),
		failsLeft: 1,
	}
	sm := openedStreamMgr(t, stream, time.Second)

	ctx, cancel := runSendWorker(t, qp, sm)
	defer cancel()

	require.NoError(t, qp.EnqueueChangeSet(ctx, setWithScanType("event"), 0))
	require.NoError(t, qp.EnqueueChangeSet(ctx, setWithScanType("event"), 0))

	require.Eventually(t, func() bool { return len(stream.sentSets()) == 1 }, 2*time.Second, 10*time.Millisecond)
}

func TestSendWorker_SupersededDuringBlockedSendExitsQuietly(t *testing.T) {
	logger := slog.Default()
	eh := agenterrors.NewErrorHandler(logger)
	qp := NewQueueProcessor(4, logger, eh, nil)

	sendStarted := make(chan struct{})
	stream := &sendBlockStream{
		block:   make(chan struct{}),
		started: sendStarted,
	}
	// Release the fake Send so its goroutine does not outlive the test.
	t.Cleanup(func() { close(stream.block) })
	sm := openedStreamMgr(t, stream, 2*time.Second)

	parent, parentCancel := context.WithCancel(context.Background())
	defer parentCancel()
	workerCtx, workerCancel := context.WithCancel(parent)

	done := make(chan struct{})
	go func() {
		qp.SendWorker(workerCtx, sm)
		close(done)
	}()

	require.NoError(t, qp.EnqueueChangeSet(parent, dataBatch(), 0))
	select {
	case <-sendStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("send did not start")
	}
	workerCancel()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("superseded worker did not exit after blocked send")
	}
	assert.False(t, qp.poisoned.Load())
}

type sendBlockStream struct {
	mockReportChangesStream
	block   chan struct{}
	started chan struct{}
}

func (s *sendBlockStream) Send(cs *v1.ChangeSet) error {
	if s.started != nil {
		close(s.started)
		s.started = nil
	}
	<-s.block
	return s.mockReportChangesStream.Send(cs)
}

// Spec: agent-kinds-and-outbox criterion 31. A set over the message limit is
// sent in fragments, never dropped for its size: its scan is not poisoned, the
// API reassembles the very set, and its receipt lets the next set go.
func TestSendWorker_LargeSetIsFragmentedNotDropped(t *testing.T) {
	qp := testQueueProcessor(2)
	qp.maxBytes = 4 << 10
	stream := &mockReportChangesStream{}
	sm := openedStreamMgr(t, stream, time.Second)

	ctx, cancel := runSendWorker(t, qp, sm)
	defer cancel()

	large := largeFullScanSet(16 << 10)
	large.Metadata.MessageId = "large"
	require.Greater(t, proto.Size(large), qp.messageLimit())
	require.NoError(t, qp.EnqueueChangeSet(ctx, proto.Clone(large).(*v1.ChangeSet), 0))
	require.NoError(t, qp.EnqueueChangeSet(ctx, setWithScanType("event"), 0))

	reassembled := func() []*v1.ChangeSet {
		var peer reportPeer
		var reports []*v1.ChangeSet
		for _, frame := range stream.sentSets() {
			if report := peer.completed(frame); report != nil {
				reports = append(reports, report)
			}
		}
		return reports
	}
	require.Eventually(t, func() bool { return len(reassembled()) == 2 }, 2*time.Second, 10*time.Millisecond)
	reports := reassembled()
	require.Greater(t, len(stream.sentSets()), 2, "the large set went in fragments")
	for _, frame := range stream.sentSets() {
		require.LessOrEqual(t, proto.Size(frame), qp.messageLimit())
	}
	require.True(t, proto.Equal(large, reports[0]), "the API gets the whole set back")
	require.False(t, qp.poisoned.Load(), "a fragmented set does not break its scan")
}

func TestEnqueueChangeSet_NilRejected(t *testing.T) {
	qp := testQueueProcessor(1)
	err := qp.EnqueueChangeSet(context.Background(), nil, 0)
	require.Error(t, err)
}

func TestSendWorker_ContextCancelledExits(t *testing.T) {
	qp := testQueueProcessor(1)
	sm := testStreamMgr(nil, time.Second)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		qp.SendWorker(ctx, sm)
		close(done)
	}()
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("worker did not exit on context cancellation")
	}
}

func TestSendWorker_StreamEOFPoisonCycle(t *testing.T) {
	qp := testQueueProcessor(2)
	stream := &mockReportChangesStream{sendErr: io.EOF, failsLeft: -1}
	sm := openedStreamMgr(t, stream, time.Second)

	ctx, cancel := runSendWorker(t, qp, sm)
	defer cancel()

	require.NoError(t, qp.EnqueueChangeSet(ctx, dataBatch(), 0))
	require.Eventually(t, func() bool { return qp.poisoned.Load() }, 2*time.Second, 10*time.Millisecond)
}

// A send publishes the depth the queue has behind it (cefiro_storage_agent_reporting_queue_depth).
func TestSend_PublishesTheQueueDepthBehindIt(t *testing.T) {
	collector, g := metricstest.New(t)
	qp := testQueueProcessor(4)
	qp.metrics = collector
	qp.changesQueue <- setWithScanType("event") // waiting behind the one sent
	sender := &sentRecorder{}
	require.True(t, qp.processQueuedChangeSet(context.Background(), setWithScanType("event"), acked(qp, sender)))
	require.Len(t, sender.sent, 1)
	depth, ok := g.Gauge("cefiro_storage_agent_reporting_queue_depth")
	require.True(t, ok, "the depth was published")
	require.EqualValues(t, 1, depth)
}
