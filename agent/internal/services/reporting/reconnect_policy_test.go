package reporting

import (
	"testing"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/retry"

	"github.com/stretchr/testify/require"
)

// Spec: agent-connection.md, Backoff (stream self-reconnect) and criterion
// 57. The report stream's reconnector is the table's row: rounds of 11
// attempts from 1 s doubling to at most 5 minutes with full jitter, at most
// 30 s after a failure to reach the API, a 1-minute cooldown that is never
// capped, 30 s before an open counts as stable, the default
// spread; each send is bounded by 30 s (criterion 50).
func TestReportStreamReconnectPolicyIsTheBackoffRow(t *testing.T) {
	r := testReportingService(t).reconnector
	require.Equal(t, retry.Backoff{Initial: time.Second, Max: 5 * time.Minute, Multiplier: 2}, r.Policy.Backoff)
	require.Equal(t, 11, r.Policy.Attempts)
	require.Nil(t, r.Policy.Jitter, "full jitter")
	require.Equal(t, time.Minute, r.Cooldown)
	require.Equal(t, 30*time.Second, r.Policy.OutageMax)
	require.Zero(t, r.OutageCeiling)
	require.Equal(t, 30*time.Second, r.MinStableUp)
	require.Zero(t, r.InitialSpread, "the default [0, 1s) spread")
	require.Equal(t, 30*time.Second, reportSendTimeout)
}
