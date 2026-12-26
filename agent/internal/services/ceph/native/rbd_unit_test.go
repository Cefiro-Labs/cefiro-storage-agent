package native

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/ceph/go-ceph/rados"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type fakeIOCtx struct {
	destroyed bool
	meta      map[string]string
	metaErr   error
	trash     []rbdTrashEntry
	trashErr  error
	removed   []string
}

func TestRbdPoolInventory(t *testing.T) {
	ops := newNativeCephOps()

	fake := &fakeIOCtx{meta: map[string]string{"conf_rbd_qos_iops_limit": " 1000 "}}
	swapRbdHooks(ops, fake, nil)

	inv, err := ops.rbdPoolInventory(context.Background(), &rados.Conn{}, "rbd")
	require.NoError(t, err)
	assert.Equal(t, "rbd", inv.Pool)
	assert.Equal(t, "1000", inv.QoS["qos_iops_limit"])
	assert.True(t, fake.destroyed)
}

// A pool operation that fails reports the error and still releases the pool's
// IOContext when it opened one.
func TestRbdPoolOperationErrorsReleaseTheIOContext(t *testing.T) {
	ctx, conn := context.Background(), &rados.Conn{}
	openFails := func(ops *nativeCephOps) *fakeIOCtx {
		ops.openPool = func(*rados.Conn, string) (*rados.IOContext, error) { return nil, errors.New("open failed") }
		return &fakeIOCtx{}
	}
	metaFails := func(ops *nativeCephOps) *fakeIOCtx {
		fake := &fakeIOCtx{metaErr: errors.New("meta failed")}
		swapRbdHooks(ops, fake, nil)
		return fake
	}
	listFails := func(ops *nativeCephOps) *fakeIOCtx {
		fake := &fakeIOCtx{}
		swapRbdHooks(ops, fake, errors.New("list failed"))
		return fake
	}
	inventory := func(ops *nativeCephOps) error { _, err := ops.rbdPoolInventory(ctx, conn, "rbd"); return err }
	qosSet := func(ops *nativeCephOps) error { return ops.rbdQoSSet(ctx, conn, "rbd", "qos_iops_limit", "1") }
	purge := func(ops *nativeCephOps) error { _, err := ops.rbdTrashPurge(ctx, conn, "rbd", ""); return err }
	for _, tc := range []struct {
		name   string
		setup  func(*nativeCephOps) *fakeIOCtx
		run    func(*nativeCephOps) error
		opened bool
	}{
		{"inventory, pool does not open", openFails, inventory, false},
		{"qos set, pool does not open", openFails, qosSet, false},
		{"trash purge, pool does not open", openFails, purge, false},
		{"inventory, metadata read fails", metaFails, inventory, true},
		{"qos set, metadata write fails", metaFails, qosSet, true},
		{"trash purge, listing fails", listFails, purge, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ops := newNativeCephOps()
			fake := tc.setup(ops)
			require.Error(t, tc.run(ops))
			assert.Equal(t, tc.opened, fake.destroyed, "the IOContext is released exactly when it was opened")
		})
	}
}

func TestRbdQoSSet(t *testing.T) {
	ops := newNativeCephOps()

	fake := &fakeIOCtx{meta: make(map[string]string)}
	swapRbdHooks(ops, fake, nil)

	require.NoError(t, ops.rbdQoSSet(context.Background(), &rados.Conn{}, "rbd", "qos_iops_limit", "500"))
	assert.Equal(t, "500", fake.meta["conf_rbd_qos_iops_limit"])
}

func TestRbdTrashPurge(t *testing.T) {
	ops := newNativeCephOps()

	past := time.Now().Add(-time.Hour)
	future := time.Now().Add(time.Hour)
	fake := &fakeIOCtx{trash: []rbdTrashEntry{
		{ID: "expired", DefermentEnd: past},
		{ID: "protected", DefermentEnd: future},
	}}
	swapRbdHooks(ops, fake, nil)

	result, err := ops.rbdTrashPurge(context.Background(), &rados.Conn{}, "rbd", "")
	require.NoError(t, err)
	assert.Equal(t, 1, result.Purged)
	assert.Equal(t, []string{"expired"}, fake.removed)
}

func swapRbdHooks(ops *nativeCephOps, fake *fakeIOCtx, trashListErr error) {
	dummy := &rados.IOContext{}
	ops.openPool = func(*rados.Conn, string) (*rados.IOContext, error) { return dummy, nil }
	ops.destroyIOContext = func(*rados.IOContext) { fake.destroyed = true }
	ops.getPoolMetadata = func(_ *rados.IOContext, key string) (string, error) {
		if fake.metaErr != nil {
			return "", fake.metaErr
		}
		return fake.meta[key], nil
	}
	ops.setPoolMetadata = func(_ *rados.IOContext, key, val string) error {
		if fake.metaErr != nil {
			return fake.metaErr
		}
		fake.meta[key] = val
		return nil
	}
	ops.getTrashList = func(*rados.IOContext) ([]rbdTrashEntry, error) {
		if trashListErr != nil {
			return nil, trashListErr
		}
		return fake.trash, fake.trashErr
	}
	ops.trashRemove = func(_ *rados.IOContext, id string, _ bool) error {
		fake.removed = append(fake.removed, id)
		return nil
	}
}
