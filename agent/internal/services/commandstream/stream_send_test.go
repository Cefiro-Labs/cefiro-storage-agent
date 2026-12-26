package commandstream

import (
	"context"
	"fmt"
	"io"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metrics"
	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kube"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/scraper"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/utils/background"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"
)

// sendRecorderStream is a minimal CommandStream fake: Send returns err (when
// set) or records the result. The embedded interface is nil — only Send is
// exercised by the delivery and telemetry lanes.
type sendRecorderStream struct {
	v1.AgentCommand_CommandStreamClient
	err    error
	called chan struct{}
	sent   chan *v1.CommandResult
}

func (s *sendRecorderStream) Send(r *v1.CommandResult) error {
	if s.called != nil {
		s.called <- struct{}{}
	}
	if s.err != nil {
		return s.err
	}
	s.sent <- r
	return nil
}

// startLanes starts sm's delivery and telemetry lanes under ctx; the returned
// stop cancels ctx and waits for them.
func startLanes(sm *StreamManager, ctx context.Context) (stop func()) {
	ctx, cancel := context.WithCancel(ctx)
	sm.run.set(ctx)
	sm.wg = &background.Group{}
	sm.StartSending()
	return func() { cancel(); _ = sm.wg.Wait(context.Background()) }
}

// A result without a delivery ID goes over the stream through the delivery
// lane. A send that races a reconnect is retried on the replacement stream, so
// the common case (a second-scale reconnect) still delivers the outcome, and
// the lane keeps taking results.
func TestResultWithoutDeliveryIDSurvivesStreamError(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sm := testStreamManager(t, nil)
		resultChan := make(chan outgoingResult, 4)
		sm.commandChan, sm.lanes.results = make(chan receivedCommand, 1), resultChan
		failing := &sendRecorderStream{
			err:    status.Error(codes.Unavailable, "conn blip"),
			called: make(chan struct{}, 1),
		}
		installStream(t, sm, failing)
		drops := commandDropDelta(t)
		defer startLanes(sm, t.Context())()

		// First result hits the failing stream.
		resultChan <- outgoingResult{result: &v1.CommandResult{CommandId: "lost-during-flap"}}
		<-failing.called

		// Reconnection swaps in a healthy stream.
		healthy := &sendRecorderStream{sent: make(chan *v1.CommandResult, 2)}
		installStream(t, sm, healthy)
		resultChan <- outgoingResult{result: &v1.CommandResult{CommandId: "after-reconnect"}}

		// The flapped result is retried after its backoff (fake time).
		time.Sleep(5 * time.Second)
		synctest.Wait()
		require.Len(t, healthy.sent, 2)
		got := []string{(<-healthy.sent).CommandId, (<-healthy.sent).CommandId}
		require.ElementsMatch(t, []string{"lost-during-flap", "after-reconnect"}, got)
		require.Empty(t, drops())
	})
}

// panickingReceiptClient panics on SubmitCommandResult for one command ID and
// answers every other with a receipt.
type panickingReceiptClient struct {
	receiptClient
	panicsOn string
}

func (c *panickingReceiptClient) SubmitCommandResult(ctx context.Context, r *v1.CommandResult, opts ...grpc.CallOption) (*v1.CommandResultReceipt, error) {
	if r.CommandId == c.panicsOn {
		panic("boom inside a delivery attempt")
	}
	return c.receiptClient.SubmitCommandResult(ctx, r, opts...)
}

// Nothing restarts a delivery lane, so a panic in an attempt must not end it:
// the attempt recovers it as its error and the lane keeps delivering.
func TestDeliveryAttemptPanicDoesNotStopTheLane(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client := &panickingReceiptClient{panicsOn: "panics"}
		sm := testStreamManager(t, client)
		resultChan := make(chan outgoingResult, 2)
		sm.commandChan, sm.lanes.results = make(chan receivedCommand), resultChan
		defer startLanes(sm, t.Context())()

		deadline := time.Now().Add(time.Minute).UnixMilli()
		resultChan <- outgoingResult{result: &v1.CommandResult{CommandId: "panics", ResultDeliveryId: "panics", ResultDeadlineUnixMilli: deadline}}
		resultChan <- outgoingResult{result: &v1.CommandResult{CommandId: "after-panic", ResultDeliveryId: "after-panic", ResultDeadlineUnixMilli: deadline}}
		synctest.Wait()
		require.True(t, attempted(&client.receiptClient, "after-panic"), "the lane stopped after a panic in an attempt")
	})
}

// A result without a delivery ID (every shutdown acknowledgment, and every
// result for an API that sends no delivery ID) used to be sent inline, outside
// the delivery lane: a send it gave up on was neither retried past a
// disconnect nor counted. The lane counts it in
// cefiro_storage_agent_data_dropped_total (agent-commands criterion 12).
func TestResultWithoutDeliveryIDCountedOnGiveUp(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
	}{
		{"a disconnect that outlasts the retries", status.Error(codes.Unavailable, "reconnecting")},
		{"a failure that is not a disconnect", status.Error(codes.Internal, "send failed")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				sm := testStreamManager(t, nil)
				installStream(t, sm, &sendRecorderStream{err: tc.err})
				results := make(chan outgoingResult, 1)
				sm.lanes.results = results
				gaveUp := metrics.DropCounter(metrics.DropCommand, "delivery_failed")
				before := testutil.ToFloat64(gaveUp)
				defer startLanes(sm, t.Context())()

				results <- outgoingResult{result: &v1.CommandResult{CommandId: "shutdown-ack", Payload: &v1.CommandResult_ShutdownAcknowledgment{ShutdownAcknowledgment: &v1.ShutdownAcknowledgment{Status: "acknowledged"}}}}
				time.Sleep(time.Minute) // Past the 30s delivery deadline of a result without a delivery ID.
				synctest.Wait()
				require.Equal(t, before+1, testutil.ToFloat64(gaveUp), "the give-up was not counted")
			})
		})
	}
}

// A result without a delivery ID that the API cannot receive is replaced by
// an error result before it is sent, like any other (agent-commands criterion
// 15). A shutdown acknowledgment stands for every such result; it used to be
// sent as is and end the stream at the API's receive limit.
func TestOversizedShutdownAckIsReplaced(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sm := testStreamManager(t, nil)
		stream := &sendRecorderStream{sent: make(chan *v1.CommandResult, 1)}
		installStream(t, sm, stream)
		results := make(chan outgoingResult, 1)
		sm.lanes.results = results
		defer startLanes(sm, t.Context())()

		results <- outgoingResult{result: &v1.CommandResult{CommandId: "shutdown", Payload: &v1.CommandResult_ShutdownAcknowledgment{ShutdownAcknowledgment: &v1.ShutdownAcknowledgment{
			Status: "acknowledged", Message: strings.Repeat("x", 17<<20)}}}}
		synctest.Wait()
		require.Len(t, stream.sent, 1)
		sent := <-stream.sent
		require.Equal(t, "shutdown", sent.CommandId)
		require.Empty(t, sent.ResultDeliveryId)
		require.Contains(t, sent.GetErrorResponse().GetError(), "exceeds transport limit")
		require.Less(t, proto.Size(sent), 1<<10)
	})
}

// wedgedSendStream is a CommandStream whose Send blocks until release closes.
type wedgedSendStream struct {
	v1.AgentCommand_CommandStreamClient
	release chan struct{}
}

func (s *wedgedSendStream) Send(*v1.CommandResult) error {
	<-s.release
	return nil
}

// A result without a delivery ID wedged on the stream does not hold back a
// result whose receipt path is healthy: the inline send used to block the
// single result consumer for up to 30s per attempt.
func TestSlowLegacySendDoesNotBlockDeliveryIDResults(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client := &receiptClient{}
		sm := testStreamManager(t, client)
		wedged := &wedgedSendStream{release: make(chan struct{})}
		installStream(t, sm, wedged)
		results := make(chan outgoingResult, 2)
		sm.lanes.results = results
		stop := startLanes(sm, t.Context())
		defer func() { close(wedged.release); stop() }()

		results <- outgoingResult{result: &v1.CommandResult{CommandId: "legacy"}}
		results <- outgoingResult{result: &v1.CommandResult{CommandId: "receipt", ResultDeliveryId: "receipt", ResultDeadlineUnixMilli: time.Now().Add(time.Minute).UnixMilli()}}
		time.Sleep(time.Second)
		synctest.Wait()
		require.True(t, attempted(client, "receipt"), "a result with a healthy receipt path waited behind a wedged stream send")
	})
}

func TestSendResults_NilResultSkipped(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sm := testStreamManager(t, nil)
		resultChan := make(chan outgoingResult, 2)
		sm.commandChan, sm.lanes.results = make(chan receivedCommand), resultChan
		stream := &sendRecorderStream{sent: make(chan *v1.CommandResult, 1)}
		installStream(t, sm, stream)
		defer startLanes(sm, t.Context())()

		resultChan <- outgoingResult{}
		resultChan <- outgoingResult{result: &v1.CommandResult{CommandId: "ok"}}
		synctest.Wait()
		require.Len(t, stream.sent, 1, "expected the non-nil result to be sent")
		assert.Equal(t, "ok", (<-stream.sent).CommandId)
	})
}

// With no stream installed, a result without a delivery ID is retried like
// any disconnect, then given up and counted; the lane does not stop.
func TestSendResults_NilStreamContinues(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sm := testStreamManager(t, nil)
		resultChan := make(chan outgoingResult, 1)
		sm.commandChan, sm.lanes.results = make(chan receivedCommand), resultChan
		drops := commandDropDelta(t)
		defer startLanes(sm, t.Context())()

		resultChan <- outgoingResult{result: &v1.CommandResult{CommandId: "dropped"}}
		time.Sleep(time.Minute)
		synctest.Wait()
		require.Equal(t, map[string]float64{"delivery_failed": 1}, drops())
	})
}

// TestSendResults_TelemetryLane: telemetry entries are drained from their own
// channel and sent; on a send failure they are dropped (no resend across the
// reconnect — fresh data supersedes them), unlike command results.
func TestSendResults_TelemetryLane(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sm := testStreamManager(t, nil)
		sm.commandChan, sm.lanes.results = make(chan receivedCommand), make(chan outgoingResult, 1)
		telemetryChan := make(chan *v1.CommandResult, 4)
		sm.lanes.telemetry = telemetryChan

		failing := &sendRecorderStream{
			err:    status.Error(codes.Unavailable, "conn blip"),
			called: make(chan struct{}, 1),
		}
		installStream(t, sm, failing)
		defer startLanes(sm, t.Context())()

		telemetryChan <- &v1.CommandResult{CommandId: "telemetry-during-flap"}
		select {
		case <-failing.called:
		case <-time.After(2 * time.Second):
			t.Fatal("worker never attempted the telemetry send")
		}

		healthy := &sendRecorderStream{sent: make(chan *v1.CommandResult, 2)}
		installStream(t, sm, healthy)
		telemetryChan <- &v1.CommandResult{CommandId: "telemetry-after-reconnect"}

		select {
		case r := <-healthy.sent:
			// Only the fresh entry arrives: the flapped one was dropped, not re-sent.
			assert.Equal(t, "telemetry-after-reconnect", r.CommandId)
		case <-time.After(2 * time.Second):
			t.Fatal("telemetry was not delivered on the healthy stream")
		}
		// Fake time: well past the ~1s resend cadence a command result would use.
		time.Sleep(1500 * time.Millisecond)
		synctest.Wait()
		select {
		case r := <-healthy.sent:
			t.Fatalf("dropped telemetry was unexpectedly re-sent: %s", r.CommandId)
		default:
		}
	})
}

// A stream send that fails for another reason than a disconnect, or panics, is
// not retried: the lane gives the result up and counts it.
func TestSendResults_NonExpectedErrorAndPanic(t *testing.T) {
	for name, stream := range map[string]v1.AgentCommand_CommandStreamClient{
		"error": &sendRecorderStream{err: status.Error(codes.Internal, "fatal")},
		"panic": panicSendStream{},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				sm := testStreamManager(t, nil)
				resultChan := make(chan outgoingResult, 1)
				sm.commandChan, sm.lanes.results = make(chan receivedCommand), resultChan
				installStream(t, sm, stream)
				drops := commandDropDelta(t)
				defer startLanes(sm, t.Context())()

				resultChan <- outgoingResult{result: &v1.CommandResult{CommandId: name}}
				synctest.Wait()
				require.Equal(t, map[string]float64{"delivery_failed": 1}, drops())
			})
		})
	}
}

type panicResourceManager struct{}

func (panicResourceManager) ListResources(context.Context, schema.GroupVersionKind, kube.ListOptions) (*unstructured.UnstructuredList, error) {
	panic("list panic")
}

func (panicResourceManager) ApplyManifest(context.Context, []byte) ([]kube.AppliedResource, error) {
	return nil, nil
}

func (panicResourceManager) ApplyEditorManifest(context.Context, []byte) ([]kube.AppliedResource, error) {
	return nil, nil
}

func (panicResourceManager) CreateManifest(context.Context, []byte) ([]kube.AppliedResource, error) {
	return nil, nil
}

func (panicResourceManager) DeleteResource(context.Context, schema.GroupVersionKind, string, string) error {
	return nil
}

func (panicResourceManager) DeleteResourceIfUID(context.Context, schema.GroupVersionKind, string, string, string, string, bool) error {
	return nil
}

func (panicResourceManager) ResourceExists(context.Context, schema.GroupVersionKind, string, string) (bool, error) {
	return false, nil
}

func (panicResourceManager) PatchResourceDryRun(context.Context, schema.GroupVersionKind, string, string, []byte, types.PatchType) (*unstructured.Unstructured, error) {
	return nil, nil
}

func (panicResourceManager) PatchEditorResource(context.Context, schema.GroupVersionKind, string, string, []byte, types.PatchType, bool) (*unstructured.Unstructured, error) {
	return nil, nil
}

func (panicResourceManager) GetPodLogs(context.Context, string, string, kube.PodLogOptions) (string, bool, error) {
	return "", false, nil
}

func (panicResourceManager) PatchResource(context.Context, schema.GroupVersionKind, string, string, []byte, types.PatchType) (*unstructured.Unstructured, error) {
	return nil, nil
}

func (panicResourceManager) WatchResources(context.Context, schema.GroupVersionKind, kube.ListOptions) (watch.Interface, error) {
	return nil, nil
}

type stubScraperManager struct {
	sender func(*v1.CommandResult) error
}

func (s *stubScraperManager) ApplyConfig(context.Context, string) error { return nil }

func (s *stubScraperManager) Run(context.Context) {}

func (s *stubScraperManager) Stop() {}

func (s *stubScraperManager) SetResultSender(fn func(*v1.CommandResult) error) { s.sender = fn }

type panicRecvStream struct {
	v1.AgentCommand_CommandStreamClient
}

func (panicRecvStream) Recv() (*v1.Command, error) {
	panic("recv panic")
}

type panicSendStream struct {
	v1.AgentCommand_CommandStreamClient
}

func (panicSendStream) Send(*v1.CommandResult) error {
	panic("send panic")
}

type agentStatusFailStream struct {
	bidirectionalCommandStream
}

func (s *agentStatusFailStream) Send(r *v1.CommandResult) error {
	if r.GetCommandId() == "status" {
		return io.EOF
	}
	return s.bidirectionalCommandStream.Send(r)
}

// Ensure stubScraperManager satisfies the interface at compile time.
var _ scraper.ManagerInterface = (*stubScraperManager)(nil)

// ConfirmKindAbsent: this fake has no CRD read, so it never confirms an absence.
func (panicResourceManager) ConfirmKindAbsent(_ context.Context, gvk schema.GroupVersionKind) error {
	return fmt.Errorf("fake reader cannot confirm %s is absent", gvk.Kind)
}
