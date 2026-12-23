package native

import (
	"testing"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/cephcontract"

	"github.com/stretchr/testify/require"
)

func readyConnInfo(ns string) CephConnInfo {
	return CephConnInfo{
		Namespace:   ns,
		ClusterName: "rook-ceph",
		MonHosts:    []string{"10.0.0.1:6789"},
		Username:    "client.admin",
		SecretKey:   "AQABCD==",
	}
}

func requireNotStarted(t *testing.T, err error) {
	t.Helper()
	require.Error(t, err)
	require.True(t, cephcontract.IsNotStarted(err), "want a not-started refusal, got %v", err)
}

// awaitIdleNativeSlots waits until no earlier native call holds an operation
// slot. A call frees its slot just after it hands over its result, so a test
// that counts slots could start with the one of the test before it.
func awaitIdleNativeSlots(t *testing.T) {
	t.Helper()
	require.Eventually(t, func() bool { return len(nativeOperationSlots) == 0 }, 5*time.Second, time.Millisecond,
		"an earlier test left a native operation slot taken")
}
