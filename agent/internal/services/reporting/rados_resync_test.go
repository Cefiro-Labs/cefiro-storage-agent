package reporting

import (
	"context"
	"testing"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/cephcontract"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/agentwire"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func clusterStatusChange() cephcontract.CephResourceChange {
	return cephcontract.CephResourceChange{Resource: "cluster_status", Namespace: "rook", Payload: []byte(`{"health":"HEALTH_OK"}`), ChangeType: "UPDATED"}
}

// Spec: agent-kinds-and-outbox criterion 27. A RADOS change that could not be
// queued asks the collector for a fresh collection, but not more than once per
// interval: when the queue stays full, every resync would fail the same way.
func TestRadosResyncAfterDroppedChangesIsRateLimited(t *testing.T) {
	svc := testReportingService(t)
	svc.running = true
	defer func() { svc.running = false; _ = svc.StopContext(context.Background()) }()
	qp := svc.queueProcessor
	now := time.Now()
	qp.clock = func() time.Time { return now }
	qp.queuedBytes.Store(int64(queueByteBudget))
	resyncs := 0
	svc.radosResync = func() { resyncs++ }
	for i := 0; i < 5; i++ {
		svc.ReportRadosChange(clusterStatusChange())
	}
	require.Equal(t, 1, resyncs)
	now = now.Add(radosResyncMinInterval)
	svc.ReportRadosChange(clusterStatusChange())
	require.Equal(t, 2, resyncs)
}

// Spec: ceph-connection-and-collection criterion 31. A stream reopened after a
// loss has the Ceph state collected at once, at most once per interval; a
// planned renewal collects nothing early.
func TestOnlyAReopenAfterALossCollectsAtOnce(t *testing.T) {
	svc := testReportingServiceWithClient(t, &mockAgentCommandClient{stream: &mockReportChangesStream{}})
	svc.running = true
	defer func() { svc.running = false; _ = svc.StopContext(context.Background()) }()
	now := time.Now()
	svc.queueProcessor.clock = func() time.Time { return now }
	nudges := 0
	svc.radosNudge = func() { nudges++ }

	svc.reconnector.NoteDown(agentwire.RenewalRequired())
	require.NoError(t, svc.reconnect())
	require.Zero(t, nudges, "a planned renewal")

	svc.reconnector.NoteDown(status.Error(codes.Unavailable, "API gone"))
	require.NoError(t, svc.reconnect())
	require.NoError(t, svc.reconnect())
	require.Equal(t, 1, nudges, "once per interval")
	now = now.Add(radosResyncMinInterval)
	require.NoError(t, svc.reconnect())
	require.Equal(t, 2, nudges)
}
