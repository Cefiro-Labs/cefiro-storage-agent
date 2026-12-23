package ceph

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/cephx"

	"github.com/stretchr/testify/require"
)

// Criterion 4: InspectCephx, mount maintenance's only Ceph access, runs
// cephx_inspect on the namespace's connection and nothing else: its key and
// health queries, the inventory as its answer, and no re-collect.
func TestInspectCephxRunsOnlyTheKeyInventory(t *testing.T) {
	mock := newMockCephClient(readyConnInfo("rook-ceph"))
	mock.monByPrefix["auth dump-keys"] = []byte(`{"data":{"secrets":[{"entity":{"type_str":"client","id":"csi-rbd-node.2"},"auth":{"key":{"type_str":"aes256k"},"pending_key":{"type_str":"none"}}}]}}`)
	mock.monByPrefix["health"] = []byte(`{"status":"HEALTH_OK","checks":{},"mutes":[]}`)
	mgr := managerFor(mock)
	out, err := adminFor(mgr).InspectCephx(context.Background(), "rook-ceph")
	require.NoError(t, err)
	var inventory cephx.Inventory
	require.NoError(t, json.Unmarshal([]byte(out), &inventory))
	require.Equal(t, "HEALTH_OK", inventory.HealthStatus)
	require.Equal(t, []cephx.Entity{{Name: "client.csi-rbd-node.2", KeyType: "aes256k", PendingKeyType: "none"}}, inventory.Entities)
	var prefixes []string
	for _, cmd := range mock.sentCommands() {
		prefixes = append(prefixes, cmd["prefix"].(string))
	}
	require.Equal(t, []string{"auth dump-keys", "health"}, prefixes)
	require.Empty(t, mgr.takeUpdates(), "a read nudges no re-collect")

	_, err = adminFor(managerFor(mock)).InspectCephx(context.Background(), "")
	requireNotStarted(t, err)
}

func TestCephxInspectNativeProjection(t *testing.T) {
	info := readyConnInfo("rook-ceph")
	client := newMockCephClient(info)
	client.monByPrefix["auth dump-keys"] = []byte(`{"data":{"secrets":[{"entity":{"type_str":"client","id":"admin"},"auth":{"key":{"type_str":"aes256k"},"pending_key":{"type_str":"none"},"caps":["never-forward"]}}]}}`)
	client.monByPrefix["health"] = []byte(`{"checks":{},"mutes":[]}`)
	result, err := inspectCephxKeys(context.Background(), client, nil)
	require.NoError(t, err)
	require.Contains(t, result, "client.admin")
	require.NotContains(t, result, "never-forward")
	client.monErr = errors.New("sensitive native error")
	result, err = inspectCephxKeys(context.Background(), client, nil)
	require.Error(t, err)
	require.Empty(t, result)
	require.NotContains(t, err.Error(), "sensitive")
}

// The reason for a failed query comes from the error code alone: only ENOENT
// and EINVAL mean the release lacks the command; a permission refusal or a
// timeout says so. The native text never reaches the message.
func TestCephxInspectDistinguishesFailuresByCode(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		want string
	}{
		{"unknown command", codedErr{code: -22}, "does not support it"},
		{"missing", codedErr{code: -2}, "does not support it"},
		{"permission", codedErr{code: -13}, "lacks the capability"},
		{"not permitted", codedErr{code: -1}, "lacks the capability"},
		{"mon timeout", codedErr{code: -110}, "timed out"},
		{"deadline", context.DeadlineExceeded, "timed out"},
		{"caller cancelled", context.Canceled, "was cancelled"},
		{"other code", codedErr{code: -5}, "failed (code -5)"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := newMockCephClient(readyConnInfo("rook-ceph"))
			client.monErrByPrefix["auth dump-keys"] = tc.err
			_, err := inspectCephxKeys(context.Background(), client, nil)
			require.ErrorContains(t, err, tc.want)
			require.NotContains(t, err.Error(), "rados: ret")
			// Only a refusal is an answer no repetition changes: the maintenance
			// controllers read everything else again.
			require.Equal(t, tc.want == "lacks the capability", cephAnswered(err))
			if tc.want != "does not support it" {
				require.NotContains(t, err.Error(), "does not support")
			}
			if tc.want == "was cancelled" {
				// A caller that went away is not a monitor timeout.
				require.NotContains(t, err.Error(), "timed out")
			}
		})
	}
}

// cephAnswered is how the maintenance controllers, which import no Ceph
// package, recognise an answer of Ceph's own.
func cephAnswered(err error) bool {
	var answered interface{ CephAnswered() bool }
	return errors.As(err, &answered) && answered.CephAnswered()
}
