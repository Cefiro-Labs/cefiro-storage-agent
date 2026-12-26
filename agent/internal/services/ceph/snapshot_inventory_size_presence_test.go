package ceph

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"
)

// decodeInventoryRows returns the published rows as generic maps so a test can
// tell an absent/null size_bytes (unknown — the UI renders "—") from an
// observed 0 (the UI renders "0 B").
func decodeInventoryRows(t *testing.T, raw json.RawMessage) []map[string]any {
	t.Helper()
	require.NotNil(t, raw, "a complete read must publish the inventory")
	var payload struct {
		Snapshots []map[string]any `json:"snapshots"`
	}
	require.NoError(t, json.Unmarshal(raw, &payload))
	return payload.Snapshots
}

// The CephFS walk never reads a snapshot's size (it only lists names), so the
// row must publish size_bytes as unknown. Publishing 0 makes the API's *int64
// non-nil and the native inventory table render every CephFS snapshot as "0 B".
func TestCephFSSnapshotSizeIsUnknownNotZero(t *testing.T) {
	client := newMockCephClient(readyConnInfo("ns")).withDefaultCollectResponses()
	client.monByPrefix["fs volume ls"] = []byte(`[{"name":"fs"}]`)
	client.monByPrefix["fs subvolume ls"] = []byte(`[{"name":"csi-vol-a"}]`)
	client.monByPrefix["fs subvolume snapshot ls"] = []byte(`[{"name":"csi-snap-11111111-2222-3333-4444-555555555555"}]`)

	rows := decodeInventoryRows(t, snapTestCollector().collectSnapshotInventory(context.Background(), client, json.RawMessage(`[]`)))
	require.Len(t, rows, 1)
	require.Equal(t, "cephfs", rows[0]["backend"])
	require.Nil(t, rows[0]["size_bytes"], "CephFS snapshot size was never read; it must not be published as an observed 0")
}
