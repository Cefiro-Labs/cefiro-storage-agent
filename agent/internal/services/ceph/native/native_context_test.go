package native

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metrics/metricstest"

	"github.com/ceph/go-ceph/rados"
	"github.com/ceph/go-ceph/rbd"
	"github.com/stretchr/testify/require"
)

func TestNativeQoSReadDistinguishesMissingMetadataFromFailure(t *testing.T) {
	for _, tc := range []struct {
		name    string
		readErr error
		wantErr bool
	}{
		{"missing", rbd.ErrNotFound, false},
		{"permission", errors.New("permission denied"), true},
		{"io", errors.New("input/output error"), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ops := newNativeCephOps()
			ops.openPool = func(*rados.Conn, string) (*rados.IOContext, error) { return nil, nil }
			ops.destroyIOContext = func(*rados.IOContext) {}
			ops.getPoolMetadata = func(_ *rados.IOContext, key string) (string, error) {
				if key == "conf_rbd_qos_iops_limit" {
					return "1000", nil
				}
				return "", tc.readErr
			}
			inv, err := ops.rbdPoolInventory(context.Background(), nil, "pool")
			if tc.wantErr {
				require.ErrorIs(t, err, tc.readErr)
				require.Nil(t, inv, "a partial pool must not be published as unlimited")
			} else {
				require.NoError(t, err)
				require.Equal(t, map[string]string{"qos_iops_limit": "1000"}, inv.QoS)
			}
		})
	}
}

// In the bubble, synctest.Wait returns once the released native call has given
// its slot back, so no polling budget can expire under a slow scheduler.
func TestNativeCancellationRetainsCapacityUntilCallFinishes(t *testing.T) {
	awaitIdleNativeSlots(t) // outside the bubble, where the earlier calls run
	synctest.Test(t, testNativeCancellationRetainsCapacityUntilCallFinishes)
}

func testNativeCancellationRetainsCapacityUntilCallFinishes(t *testing.T) {
	ops := newNativeCephOps()
	started, releaseNative := make(chan struct{}), make(chan struct{})
	ops.monCommand = func(*rados.Conn, []byte) ([]byte, string, error) {
		close(started)
		<-releaseNative
		return nil, "", nil
	}
	c := connectedClient(t, ops)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	result := make(chan error, 1)
	before := len(nativeOperationSlots)
	served := metricstest.Default(t)
	abandoned := served.Watch("cefiro_storage_agent_ceph_native_calls_abandoned_total")
	go func() { _, _, err := c.MonCommand(ctx, []byte(`{"prefix":"status"}`)); result <- err }()
	<-started
	inUse, _ := served.Gauge("cefiro_storage_agent_ceph_native_slots_in_use", "kind", "operation")
	require.Equal(t, float64(before+1), inUse, "the running call's slot is published")
	cancel()
	require.ErrorIs(t, <-result, context.Canceled)
	require.Equal(t, before+1, len(nativeOperationSlots), "caller cancellation must not free native capacity")
	require.Equal(t, 1.0, abandoned.Added(), "the abandoned call is counted")
	inUse, _ = served.Gauge("cefiro_storage_agent_ceph_native_slots_in_use", "kind", "operation")
	require.Equal(t, float64(before+1), inUse, "an abandoned call still holds its slot")
	require.ErrorIs(t, c.Close(ctx), context.Canceled, "Close must not block the cancelled caller")
	require.Equal(t, before+1, len(nativeOperationSlots), "Close must keep an active native call fenced")
	close(releaseNative)
	synctest.Wait()
	require.Equal(t, before, len(nativeOperationSlots), "the finished native call frees its slot")
	inUse, _ = served.Gauge("cefiro_storage_agent_ceph_native_slots_in_use", "kind", "operation")
	require.Equal(t, float64(before), inUse, "the freed slot is published")
}

func TestNativeExpiredContextDoesNotDispatch(t *testing.T) {
	ops := newNativeCephOps()
	var calls atomic.Int32
	ops.monCommand = func(*rados.Conn, []byte) ([]byte, string, error) { calls.Add(1); return nil, "", nil }
	c := connectedClient(t, ops)
	defer c.Close(context.Background())
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, _, err := c.MonCommand(ctx, []byte(`{"prefix":"osd set"}`))
	require.ErrorIs(t, err, context.Canceled)
	require.Zero(t, calls.Load())
}
