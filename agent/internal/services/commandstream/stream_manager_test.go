package commandstream

import (
	"context"
	"io"
	"log/slog"
	"testing"
	"testing/synctest"
	"time"

	agenterrors "github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/errors"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metrics"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metrics/metricstest"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/retry"
	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func testStreamManager(t *testing.T, client v1.AgentCommandClient) *StreamManager {
	t.Helper()
	logger := slog.Default()
	eh := agenterrors.NewErrorHandler(logger)
	mc, err := metrics.NewCollector(prometheus.NewRegistry())
	require.NoError(t, err)
	return NewStreamManager(logger, &switchClient{current: client}, eh, mc, newRunContext(context.Background()), 5*time.Second, commandQueues{})
}

func TestStreamManager_CreateStream_Success(t *testing.T) {
	stream := &bidirectionalCommandStream{}
	client := &mockAgentCommandClient{stream: stream}
	sm := testStreamManager(t, client)
	sm.SetVersionInfo("1.2.3", "1.28", "20.2.4")

	err := sm.createStream(sm.run.get())
	require.NoError(t, err)

	sent := stream.sentResults()
	require.Len(t, sent, 2)
	assert.Equal(t, "initial", sent[0].CommandId)
	require.NotNil(t, sent[0].GetHeartbeat())
	assert.Equal(t, "status", sent[1].CommandId)
	agentStatus := sent[1].GetAgentStatus()
	require.NotNil(t, agentStatus)
	assert.Equal(t, "1.2.3", agentStatus.GetAgentVersion())
	assert.Equal(t, "1.28", agentStatus.GetK8SVersion())
	assert.Equal(t, "20.2.4", agentStatus.GetMetadata().GetFields()["ceph_lib_release"].GetStringValue(), "the Ceph library release rides the metadata")
	assert.False(t, sm.IsStreamHealthy(), "opening and buffering sends does not prove acceptance")
}

func TestStreamManager_CreateStream_StreamOpenError(t *testing.T) {
	client := &mockAgentCommandClient{streamErr: status.Error(codes.Unavailable, "down")}
	sm := testStreamManager(t, client)
	err := sm.createStream(sm.run.get())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "establish command stream")
	installed, _ := sm.mgr.Snapshot()
	assert.Nil(t, installed)
}

func TestStreamManager_CreateStream_InitialHeartbeatSendError(t *testing.T) {
	stream := &bidirectionalCommandStream{sendErr: io.EOF, failsLeft: -1}
	client := &mockAgentCommandClient{stream: stream}
	sm := testStreamManager(t, client)
	err := sm.createStream(sm.run.get())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "initial heartbeat")
	installed, _ := sm.mgr.Snapshot()
	assert.Nil(t, installed, "a failed initial heartbeat closes the stream")
	assert.Empty(t, stream.sentResults(), "no agent status follows a failed initial heartbeat")
}

func TestStreamManager_SendResult(t *testing.T) {
	stream := &bidirectionalCommandStream{}
	client := &mockAgentCommandClient{stream: stream}
	sm := testStreamManager(t, client)
	require.NoError(t, sm.createStream(sm.run.get()))

	result := &v1.CommandResult{CommandId: "r1"}
	require.NoError(t, sm.SendResult(result))
	assert.Equal(t, []string{"initial", "status", "r1"}, commandIDs(stream.sentResults()))
}

func TestStreamManager_SendResult_NilStream(t *testing.T) {
	sm := testStreamManager(t, nil)
	err := sm.SendResult(&v1.CommandResult{CommandId: "x"})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "not available")
}

func TestStreamManager_SendResult_ExpectedDisconnect(t *testing.T) {
	stream := &bidirectionalCommandStream{}
	client := &mockAgentCommandClient{stream: stream}
	sm := testStreamManager(t, client)
	require.NoError(t, sm.createStream(sm.run.get()))
	stream.sendErr = status.Error(codes.Unavailable, "blip")
	stream.failsLeft = -1
	collector, g := metricstest.New(t)
	sm.metrics = collector
	errs := metricstest.Default(t).Watch("cefiro_storage_agent_errors_total")

	err := sm.SendResult(&v1.CommandResult{CommandId: "r2"})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "failed to send result")
	assert.EqualValues(t, 1, g.Counter("cefiro_storage_agent_connection_send_failures_total"))
	assert.Zero(t, errs.Added("component", "stream_manager", "operation", "send_result"), "an ordinary disconnect is not an error series")
}

func TestStreamManager_CloseStream(t *testing.T) {
	stream := &bidirectionalCommandStream{}
	client := &mockAgentCommandClient{stream: stream}
	sm := testStreamManager(t, client)
	require.NoError(t, sm.createStream(sm.run.get()))
	sm.CloseStream()
	assert.False(t, sm.IsStreamHealthy())
}

// A stream is healthy only while the last server message of its generation is
// younger than the progress limit, max(90 s, 3 x heartbeat_interval).
func TestStreamManager_IsStreamHealthy_StaleHeartbeat(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sm := testStreamManager(t, &mockAgentCommandClient{stream: &bidirectionalCommandStream{}})
		defer sm.CloseStream()
		require.NoError(t, sm.createStream(sm.run.get()))
		_, generation := sm.mgr.Snapshot()
		sm.noteServerMessage(generation)
		limit := sm.receiveProgressLimit()
		require.Equal(t, 90*time.Second, limit)

		time.Sleep(limit - time.Second)
		require.True(t, sm.IsStreamHealthy(), "just under the limit")
		time.Sleep(time.Second)
		require.False(t, sm.IsStreamHealthy(), "at the limit")
		sm.noteServerMessage(generation)
		require.True(t, sm.IsStreamHealthy(), "a server message makes it healthy again")
	})
}

func commandIDs(results []*v1.CommandResult) []string {
	ids := make([]string, len(results))
	for i, r := range results {
		ids[i] = r.CommandId
	}
	return ids
}

// Spec: agent-connection.md, Backoff (stream self-reconnect) and criterion
// 57. The command stream's reconnector is the table's row: rounds of 16
// attempts from 500 ms × 1.8 to at most 2 minutes with full jitter, a
// 10-second cooldown, at most 30 s after a failure to reach the API, 30 s
// before an open counts as stable, the default spread; each send is bounded by 30 s (criterion 50).
func TestCommandStreamReconnectPolicyIsTheBackoffRow(t *testing.T) {
	r := testStreamManager(t, nil).reconnector
	require.Equal(t, retry.Backoff{Initial: 500 * time.Millisecond, Max: 2 * time.Minute, Multiplier: 1.8}, r.Policy.Backoff)
	require.Equal(t, 16, r.Policy.Attempts)
	require.Nil(t, r.Policy.Jitter, "full jitter")
	require.Equal(t, 10*time.Second, r.Cooldown)
	require.Equal(t, 30*time.Second, r.Policy.OutageMax)
	require.Equal(t, 30*time.Second, r.OutageCeiling)
	require.Equal(t, 30*time.Second, r.MinStableUp)
	require.Zero(t, r.InitialSpread, "the default [0, 1s) spread")
	require.Equal(t, 30*time.Second, resultSendTimeout)
}

func TestStreamHealthRequiresResponseFromCurrentGeneration(t *testing.T) {
	sm := testStreamManager(t, &mockAgentCommandClient{stream: &bidirectionalCommandStream{}})
	defer sm.CloseStream()
	require.NoError(t, sm.createStream(sm.run.get()))
	_, first := sm.mgr.Snapshot()
	sm.noteServerMessage(first)
	require.True(t, sm.IsStreamHealthy())

	require.NoError(t, sm.createStream(sm.run.get()))
	_, second := sm.mgr.Snapshot()
	require.NotEqual(t, first, second)
	require.False(t, sm.IsStreamHealthy())
	sm.noteServerMessage(first)
	require.False(t, sm.IsStreamHealthy(), "late old response cannot authenticate a replacement")
	sm.noteServerMessage(second)
	require.True(t, sm.IsStreamHealthy())
}

func TestStreamManager_CreateStream_AgentStatusSendError(t *testing.T) {
	stream := &agentStatusFailStream{}
	client := &mockAgentCommandClient{stream: stream}
	sm := testStreamManager(t, client)
	errs := metricstest.Default(t).Watch("cefiro_storage_agent_errors_total")
	require.NoError(t, sm.createStream(sm.run.get()), "a failed agent status does not fail the open")
	installed, _ := sm.mgr.Snapshot()
	assert.NotNil(t, installed, "the stream stays installed")
	assert.EqualValues(t, 1, errs.Added("component", "stream_manager", "operation", "send_agent_status"), "the failure is reported")
}

func TestStreamManager_SendResult_NonExpectedDisconnect(t *testing.T) {
	stream := &bidirectionalCommandStream{}
	client := &mockAgentCommandClient{stream: stream}
	sm := testStreamManager(t, client)
	require.NoError(t, sm.createStream(sm.run.get()))
	stream.sendErr = status.Error(codes.Internal, "fatal")
	stream.failsLeft = -1
	collector, g := metricstest.New(t)
	sm.metrics = collector
	errs := metricstest.Default(t).Watch("cefiro_storage_agent_errors_total")
	err := sm.SendResult(&v1.CommandResult{CommandId: "x"})
	require.Error(t, err)
	assert.EqualValues(t, 1, g.Counter("cefiro_storage_agent_connection_send_failures_total"))
	assert.EqualValues(t, 1, errs.Added("component", "stream_manager", "operation", "send_result", "severity", "high", "type", "network"))
}
