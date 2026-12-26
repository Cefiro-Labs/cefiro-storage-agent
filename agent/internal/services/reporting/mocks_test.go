package reporting

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/services/streamutil"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/agentwire"
	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/changewire"

	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
)

// testStreamMgr builds the shared stream manager the reporting service uses,
// wired to a mock client. sendTimeout 0 disables the wedged-send bound.
func testStreamMgr(client v1.AgentCommandClient, sendTimeout time.Duration) *streamutil.Manager[v1.ChangeSet, v1.ChangeResponse] {
	if client == nil {
		client = &mockAgentCommandClient{}
	}
	return streamutil.NewManager(
		func(ctx context.Context) (grpc.BidiStreamingClient[v1.ChangeSet, v1.ChangeResponse], error) {
			return client.ReportChanges(ctx)
		},
		sendTimeout,
	)
}

// openedStreamMgr builds a stream manager over a client serving stream and
// opens it, the one way production installs a stream.
func openedStreamMgr(t *testing.T, stream v1.AgentCommand_ReportChangesClient, sendTimeout time.Duration) *streamutil.Manager[v1.ChangeSet, v1.ChangeResponse] {
	t.Helper()
	sm := testStreamMgr(&mockAgentCommandClient{stream: stream}, sendTimeout)
	if _, err := sm.Open(context.Background()); err != nil {
		t.Fatalf("open the test stream: %v", err)
	}
	return sm
}

type mockAgentCommandClient struct {
	v1.AgentCommandClient
	stream    v1.AgentCommand_ReportChangesClient
	streamErr error
}

func (m *mockAgentCommandClient) ReportChanges(ctx context.Context, _ ...grpc.CallOption) (v1.AgentCommand_ReportChangesClient, error) {
	if m.streamErr != nil {
		return nil, m.streamErr
	}
	if stream, ok := m.stream.(*mockReportChangesStream); ok {
		return newContextReportStream(ctx, stream), nil
	}
	return m.stream, nil
}

type mockReportChangesStream struct {
	v1.AgentCommand_ReportChangesClient

	sendErr   error
	failsLeft int // -1 = always fail when sendErr is set; N>0 = fail N times then succeed
	recvCh    chan *v1.ChangeResponse
	recvErr   error

	sentMu sync.Mutex
	sent   []*v1.ChangeSet
}

func (m *mockReportChangesStream) Send(cs *v1.ChangeSet) error {
	if m.sendErr != nil {
		if m.failsLeft < 0 {
			return m.sendErr
		}
		if m.failsLeft > 0 {
			m.failsLeft--
			return m.sendErr
		}
	}
	m.sentMu.Lock()
	m.sent = append(m.sent, cs)
	m.sentMu.Unlock()
	return nil
}

func (m *mockReportChangesStream) Recv() (*v1.ChangeResponse, error) {
	if m.recvErr != nil {
		return nil, m.recvErr
	}
	if m.recvCh == nil {
		return nil, context.Canceled
	}
	resp, ok := <-m.recvCh
	if !ok {
		return nil, context.Canceled
	}
	return resp, nil
}

func (m *mockReportChangesStream) sentSets() []*v1.ChangeSet {
	m.sentMu.Lock()
	defer m.sentMu.Unlock()
	out := make([]*v1.ChangeSet, len(m.sent))
	copy(out, m.sent)
	return out
}

// contextReportStream is a report-v2 API as the agent meets it: it answers
// the opening with the report-v2 capabilities, before anything the agent
// sends, and each report the agent sends (a whole set, or the last fragment
// of a transfer) with its persistence receipt. Product-send faults of the
// underlying fixture apply to every frame. Recv unblocks when the opening
// context is canceled, as a grpc-go stream's does. Each opening gets its own
// wrapper even when a fixture reuses the same underlying message queue.
type contextReportStream struct {
	*mockReportChangesStream
	ctx     context.Context
	answers chan *v1.ChangeResponse
	peer    reportPeer
}

func newContextReportStream(ctx context.Context, stream *mockReportChangesStream) *contextReportStream {
	s := &contextReportStream{mockReportChangesStream: stream, ctx: ctx, answers: make(chan *v1.ChangeResponse, 64)}
	s.answers <- &v1.ChangeResponse{Status: "capabilities", Capabilities: []string{changewire.Capability}}
	return s
}

func (s *contextReportStream) Context() context.Context { return s.ctx }
func (s *contextReportStream) Send(frame *v1.ChangeSet) error {
	if err := s.mockReportChangesStream.Send(frame); err != nil {
		return err
	}
	if report := s.peer.completed(frame); report != nil {
		select {
		case s.answers <- receiptFor(report):
		case <-s.ctx.Done():
		}
	}
	return nil
}
func (s *contextReportStream) Recv() (*v1.ChangeResponse, error) {
	if s.recvErr != nil {
		return nil, s.recvErr
	}
	select {
	case <-s.ctx.Done():
		return nil, s.ctx.Err()
	case response := <-s.answers:
		return response, nil
	case response, ok := <-s.recvCh:
		if !ok {
			return nil, context.Canceled
		}
		return response, nil
	}
}

// reportPeer is the part of a report-v2 API a fixture needs: it reassembles
// fragments in memory and names the report each frame completes.
type reportPeer struct {
	mu        sync.Mutex
	transfers map[string][]byte
}

// completed returns the report frame completes: frame itself when it is a
// whole set, the reassembled set on a transfer's last fragment, and nil for
// any other fragment.
func (p *reportPeer) completed(frame *v1.ChangeSet) *v1.ChangeSet {
	fragment := frame.GetFragment()
	if fragment == nil {
		return frame
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.transfers == nil {
		p.transfers = map[string][]byte{}
	}
	raw := append(p.transfers[fragment.TransferId], fragment.Payload...)
	if fragment.Index+1 < fragment.Count {
		p.transfers[fragment.TransferId] = raw
		return nil
	}
	delete(p.transfers, fragment.TransferId)
	report := &v1.ChangeSet{}
	if err := proto.Unmarshal(raw, report); err != nil {
		return nil
	}
	return report
}

// receiptFor is the API's persistence receipt for report.
func receiptFor(report *v1.ChangeSet) *v1.ChangeResponse {
	return &v1.ChangeResponse{Status: agentwire.StatusAck, MessageId: report.GetMetadata().GetMessageId()}
}

// acked is the API's half of report-v2 for a test that drives the queue
// processor without a stream: each report sender accepts is answered with its
// persistence receipt, as the API answers one it stored.
func acked(qp *QueueProcessor, sender ChangeSetSender) ChangeSetSender {
	peer := &reportPeer{}
	return receiptSender(func(ctx context.Context, frame *v1.ChangeSet) error {
		if err := sender.Send(ctx, frame); err != nil {
			return err
		}
		if report := peer.completed(frame); report != nil {
			qp.handleResponse(receiptFor(report))
		}
		return nil
	})
}

// Fixture adapter; production supplies an explicit generation context.
func (s *Service) reconnect() error { return s.reconnectContext(s.ctx) }

// Fixture adapter; production supplies an explicit generation context.
func (s *Service) startSendWorker() { s.startSendWorkerContext(s.ctx) }

func (s *Service) handleStreamError(err error) { s.handleStreamErrorContext(s.ctx, err) }

// recoverInline runs one recovery loop of svc's reconnector through Trigger,
// the production entry, on the calling goroutine.
func recoverInline(svc *Service) bool {
	svc.reconnector.Launch = func(fn func()) bool { fn(); return true }
	return svc.reconnector.Trigger(svc.ctx, nil)
}
