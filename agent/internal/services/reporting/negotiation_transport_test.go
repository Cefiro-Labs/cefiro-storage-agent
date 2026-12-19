package reporting

import (
	"context"
	"net"
	"strings"
	"testing"
	"time"

	agenterrors "github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/errors"
	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/changewire"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

type negotiationServer struct {
	v1.UnimplementedAgentCommandServer
	opened   chan struct{}
	release  chan struct{}
	received chan *v1.ChangeSet
	legacy   bool
}

// ReportChanges answers the opening once released, before reading anything:
// with the report-v2 capabilities, as every supported API does right after the
// lease, or (legacy) with the acknowledgement an API older than the agent
// supports gave a frame. It then acknowledges every report it reassembles.
func (s *negotiationServer) ReportChanges(stream v1.AgentCommand_ReportChangesServer) error {
	select {
	case s.opened <- struct{}{}:
	case <-stream.Context().Done():
		return stream.Context().Err()
	}
	select {
	case <-s.release:
	case <-stream.Context().Done():
		return stream.Context().Err()
	}
	response := &v1.ChangeResponse{Status: "capabilities", Capabilities: []string{changewire.Capability}}
	if s.legacy {
		response = &v1.ChangeResponse{Status: "ack", MessageId: "legacy"}
	}
	if err := stream.Send(response); err != nil {
		return err
	}
	var assembler changewire.Assembler
	defer assembler.Close()
	for {
		frame, err := stream.Recv()
		if err != nil {
			return err
		}
		cs, err := assembler.Accept(frame)
		if err != nil {
			return err
		}
		if cs == nil {
			continue
		}
		select {
		case s.received <- cs:
		case <-stream.Context().Done():
			return stream.Context().Err()
		}
		if err := stream.Send(&v1.ChangeResponse{Status: "ack", MessageId: cs.GetMetadata().GetMessageId()}); err != nil {
			return err
		}
	}
}

func negotiationFixture(t *testing.T, legacy bool) (*Service, *negotiationServer) {
	t.Helper()
	server := &negotiationServer{opened: make(chan struct{}, 4), release: make(chan struct{}), received: make(chan *v1.ChangeSet, 16), legacy: legacy}
	listener := bufconn.Listen(1 << 20)
	g := grpc.NewServer()
	v1.RegisterAgentCommandServer(g, server)
	go func() { _ = g.Serve(listener) }()
	conn, err := grpc.NewClient("passthrough:///negotiation", grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return listener.Dial() }))
	require.NoError(t, err)
	t.Cleanup(func() { conn.Close(); g.Stop(); listener.Close() })
	svc := testReportingServiceWithClient(t, nil)
	svc.streamManager = testStreamMgr(v1.NewAgentCommandClient(conn), time.Second)
	svc.runtime.handshakeTimeout = 100 * time.Millisecond
	t.Cleanup(func() { _ = svc.StopContext(context.Background()) })
	return svc, server
}

// The agent sends nothing before the capabilities: a report queued while the
// API is slow to answer the opening waits, and is the first frame the API
// gets once it answers.
func TestDelayedCapabilitiesPreserveQueuedLargeReport(t *testing.T) {
	svc, server := negotiationFixture(t, false)
	svc.runtime.handshakeTimeout = 2 * time.Second
	svc.queueProcessor.maxBytes = 1024
	cs := &v1.ChangeSet{Metadata: &v1.ChangeMetadata{MessageId: "large-report", ScanType: "full"}, Added: []*v1.ResourceChange{{Identifier: &v1.ResourceIdentifier{Name: strings.Repeat("x", 4096)}}}}
	require.NoError(t, svc.queueProcessor.EnqueueChangeSet(context.Background(), cs, 0))
	started := make(chan error, 1)
	go func() { started <- svc.Start() }()
	select {
	case <-server.opened:
	case <-time.After(time.Second):
		t.Fatal("stream not opened")
	}
	select {
	case err := <-started:
		t.Fatalf("started before capabilities: %v", err)
	case <-time.After(30 * time.Millisecond):
	}
	require.Len(t, svc.queueProcessor.changesQueue, 1)
	close(server.release)
	require.NoError(t, <-started)
	select {
	case received := <-server.received:
		require.Equal(t, cs.Added[0].Identifier.Name, received.Added[0].Identifier.Name, "the queued report is the first frame, no probe before it")
		require.Equal(t, cs.Metadata.MessageId, received.Metadata.MessageId)
	case <-time.After(time.Second):
		t.Fatal("large queued report lost during negotiation")
	}
	require.False(t, svc.queueProcessor.poisoned.Load())
}

// Spec: agent-kinds-and-outbox criterion 31. The queue byte budget is the
// largest transfer from startup: no opening, failed or refused, and no
// negotiation answer changes it.
func TestQueueBudgetSurvivesReconnect(t *testing.T) {
	client := &mockAgentCommandClient{streamErr: status.Error(codes.Unavailable, "API down")}
	svc := testReportingServiceWithClient(t, client)
	qp := svc.queueProcessor
	require.EqualValues(t, changewire.MaxTransferBytes, queueByteBudget)
	// Above the 32 MiB a v1 stream allowed, before any negotiation.
	qp.queuedBytes.Store(32 << 20)
	require.NoError(t, qp.EnqueueChangeSet(context.Background(), dataBatch(), time.Second))
	for i := 0; i < 3; i++ {
		_, err := svc.openNegotiatedStream(context.Background())
		require.Error(t, err)
	}
	require.Error(t, svc.acceptReportProtocol(&v1.ChangeResponse{Status: "capabilities"}))
	require.Error(t, svc.acceptReportProtocol(&v1.ChangeResponse{Status: "ack", MessageId: "legacy"}))
	require.NoError(t, qp.EnqueueChangeSet(context.Background(), dataBatch(), time.Second), "refused answers keep the budget")
	qp.queuedBytes.Store(queueByteBudget)
	require.ErrorContains(t, qp.EnqueueChangeSet(context.Background(), dataBatch(), time.Second), "byte budget")
}

// A Start waiting on the network does not hold the state lock: IsRunning
// (and through it NotifyResourcePatched, TriggerFullScan and
// ReportRadosChange) answers at once, and a second Start is refused instead
// of queueing behind the first.
func TestReportingStartDoesNotHoldStateLock(t *testing.T) {
	svc, server := negotiationFixture(t, false)
	svc.runtime.handshakeTimeout = 10 * time.Second
	started := make(chan error, 1)
	go func() { started <- svc.Start() }()
	select {
	case <-server.opened:
	case <-time.After(2 * time.Second):
		t.Fatal("stream not opened")
	}
	answered := make(chan bool, 1)
	go func() { answered <- svc.IsRunning() }()
	select {
	case running := <-answered:
		require.False(t, running, "a start in progress is not running")
	case <-time.After(2 * time.Second):
		t.Fatal("IsRunning blocked behind Start")
	}
	require.False(t, svc.TriggerFullScan())
	require.ErrorContains(t, svc.Start(), "already started")
	close(server.release)
	require.NoError(t, <-started)
	require.True(t, svc.IsRunning())
}

// Spec: agent-kinds-and-outbox criterion 43. An API that does not answer the
// opening fails it after the handshake timeout. agent-connection.md, Error
// classification: that silence is the down reason, and a remote one, like the
// command stream's acceptance timeout: the opening waits on the API's own
// work, so a slow API never makes the connection monitor restart the agent.
// Criterion 53: the failed first open is the reconnector's to retry, never
// Start's error.
func TestSilentReportPeerDoesNotBecomeReady(t *testing.T) {
	svc, server := negotiationFixture(t, false)
	require.NoError(t, svc.Start())
	<-server.opened
	require.False(t, svc.IsHealthy())
	require.False(t, svc.IsRunning(), "a stream that never came up runs nothing")
	downErr := svc.LastDownErr()
	require.Equal(t, codes.DeadlineExceeded, status.Code(downErr))
	require.True(t, agenterrors.ExternalConnectionFailure(downErr), "the monitor never restarts for an unanswered opening")
	require.False(t, agenterrors.IsLocalFailure(downErr))
	select {
	case <-server.opened:
	case <-time.After(5 * time.Second):
		t.Fatal("the reconnector did not open the stream again")
	}
}

// Spec: agent-kinds-and-outbox criterion 43. A legacy acknowledgement as the
// answer to the opening is a protocol error, never a delivery: the stream is
// closed, health degrades, and the queued report is neither sent nor dropped
// nor counted as persisted. The reconnection path refuses it the same way.
func TestLegacyAckIsAProtocolErrorNotADelivery(t *testing.T) {
	svc, server := negotiationFixture(t, true)
	svc.runtime.handshakeTimeout = 10 * time.Second // The server answers at once; a loaded runner may not.
	close(server.release)
	qp := svc.queueProcessor
	require.NoError(t, qp.EnqueueChangeSet(context.Background(), dataBatch(), 0))

	require.NoError(t, svc.Start(), "a remote failure is the reconnector's, never Start's")
	downErr := svc.LastDownErr()
	require.ErrorContains(t, downErr, "instead of report-v2 capabilities")
	require.Equal(t, codes.FailedPrecondition, status.Code(downErr))
	require.False(t, svc.IsHealthy(), "health degrades")
	require.False(t, svc.IsTransportHealthy())
	require.Zero(t, qp.lastAck.Load(), "the acknowledgement is not a persistence receipt")

	// The first opening, then the reconnector's.
	for range 2 {
		select {
		case <-server.opened:
		case <-time.After(5 * time.Second):
			t.Fatal("the reconnector did not open the stream again")
		}
	}
	require.ErrorContains(t, svc.LastDownErr(), "instead of report-v2 capabilities")
	require.False(t, svc.IsRunning())
	require.Len(t, qp.changesQueue, 1, "the queued report was neither sent nor dropped")
	require.False(t, qp.poisoned.Load())
	select {
	case cs := <-server.received:
		t.Fatalf("the agent sent %v on a stream it refused", cs.GetMetadata())
	default:
	}
}
