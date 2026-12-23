package native

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/ceph/go-ceph/rados"
	"github.com/stretchr/testify/require"
)

// The budget tests fill the process-wide slot channels: they, and every test
// that dials or runs native calls, must not run in parallel with each other.
func TestNativeOperationBudgetRejectsExcessAndRecoversAfterRelease(t *testing.T) {
	awaitIdleNativeSlots(t)
	c := connectedClient(t)
	defer c.Close(context.Background())
	releases := []func(){}
	defer func() {
		for _, release := range releases {
			release()
		}
	}()
	for n := 0; n < cap(nativeOperationSlots); n++ {
		conn, release, err := c.acquire()
		require.NoError(t, err)
		require.NotNil(t, conn)
		releases = append(releases, release)
	}
	conn, release, err := c.acquire()
	require.ErrorContains(t, err, "capacity exhausted")
	require.Nil(t, conn)
	require.Nil(t, release)
	releases[0]()
	releases = releases[1:]
	_, release, err = c.acquire()
	require.NoError(t, err)
	releases = append(releases, release)
}

func TestConcurrentConnectPublishesOneHandleAndCannotReopenClosedClient(t *testing.T) {
	for _, closeDuringDial := range []bool{false, true} {
		t.Run(map[bool]string{false: "competing connects", true: "closed during dial"}[closeDuringDial], func(t *testing.T) {
			entered := make(chan struct{}, 2)
			release := make(chan struct{})
			ops := newNativeCephOps()
			ops.dial = func(*rados.Conn) error { entered <- struct{}{}; <-release; return nil }
			c := newNativeTestClient(readyConnInfo("rook-ceph"), ops)
			done := make(chan error, 2)
			go func() { done <- c.Connect(context.Background()) }()
			<-entered
			if closeDuringDial {
				// Close starts its drain before the pending connection returns.
				closed := make(chan error, 1)
				go func() { closed <- c.Close(context.Background()) }()
				require.Eventually(t, func() bool { c.connMu.RLock(); defer c.connMu.RUnlock(); return c.closeDone != nil }, time.Second, time.Millisecond)
				close(release)
				require.ErrorContains(t, <-done, "closed during connect")
				require.NoError(t, <-closed)
				require.ErrorContains(t, c.Connect(context.Background()), "closed")
			} else {
				go func() { done <- c.Connect(context.Background()) }()
				<-entered
				close(release)
				require.NoError(t, <-done)
				require.NoError(t, <-done)
				c.connMu.RLock()
				require.NotNil(t, c.conn)
				c.connMu.RUnlock()
				require.NoError(t, c.Close(context.Background()))
			}
		})
	}
}

func TestNativeConnectBudgetRejectsExcessWithoutDialing(t *testing.T) {
	entered := make(chan struct{}, cap(nativeConnectSlots))
	release := make(chan struct{})
	var once sync.Once
	defer once.Do(func() { close(release) })
	clients := make([]*cephRadosClient, 0, cap(nativeConnectSlots))
	done := make(chan error, cap(nativeConnectSlots))
	for n := 0; n < cap(nativeConnectSlots); n++ {
		ops := newNativeCephOps()
		ops.dial = func(*rados.Conn) error { entered <- struct{}{}; <-release; return nil }
		c := newNativeTestClient(readyConnInfo("rook-ceph"), ops)
		clients = append(clients, c)
		go func() { done <- c.Connect(context.Background()) }()
		<-entered
	}
	extraOps := newNativeCephOps()
	extraOps.dial = func(*rados.Conn) error { t.Error("excess connection reached native dial"); return nil }
	extra := newNativeTestClient(readyConnInfo("rook-ceph"), extraOps)
	require.ErrorContains(t, extra.Connect(context.Background()), "connection capacity exhausted")
	once.Do(func() { close(release) })
	for range clients {
		require.NoError(t, <-done)
	}
	for _, c := range clients {
		require.NoError(t, c.Close(context.Background()))
	}
	require.NoError(t, extra.Close(context.Background()))
}

// Criterion 19: the native client refuses before any CGO call when its
// operation or connection slots are exhausted, or the context already ended.
func TestNativeAdmissionRefusalsAreNotStarted(t *testing.T) {
	ops := newNativeCephOps()
	ops.openPool = func(*rados.Conn, string) (*rados.IOContext, error) {
		t.Error("a refused admission must not reach librbd")
		return nil, nil
	}
	c := connectedClient(t, ops)
	defer c.Close(context.Background())

	fill := func(slots chan struct{}) func() {
		for i := 0; i < cap(slots); i++ {
			slots <- struct{}{}
		}
		return func() {
			for i := 0; i < cap(slots); i++ {
				<-slots
			}
		}
	}
	drain := fill(nativeOperationSlots)
	_, _, monErr := c.MonCommand(context.Background(), []byte(`{"prefix":"osd out"}`))
	qosErr := c.RBDQoSSet(context.Background(), "rbd", "qos_iops_limit", "1")
	drain()
	requireNotStarted(t, monErr)
	requireNotStarted(t, qosErr)

	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	requireNotStarted(t, c.RBDQoSSet(cancelled, "rbd", "qos_iops_limit", "1"))

	ops.dial = func(*rados.Conn) error { t.Error("a refused admission must not dial"); return nil }
	fresh := NewCephClientFromInfo(readyConnInfo("rook-ceph")).(*cephRadosClient)
	fresh.native = ops
	drain = fill(nativeConnectSlots)
	connErr := fresh.Connect(context.Background())
	drain()
	requireNotStarted(t, connErr)
	_ = fresh.Close(context.Background())
}
