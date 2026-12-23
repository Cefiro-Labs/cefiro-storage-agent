package native

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/cephcontract"

	"github.com/ceph/go-ceph/rados"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// managerStatus is the status text the fake manager answers with.
const managerStatus = "osd.2 does not exist"

// managerOps records, per librados handle, the configuration it was given and
// the commands it carried; the manager's answer waits for reply.
type managerOps struct {
	*nativeCephOps
	mu      sync.Mutex
	config  map[*rados.Conn]map[string]string
	mon     []*rados.Conn
	mgr     []*rados.Conn
	mgrArgs [][][]byte
	started chan struct{}
	reply   chan []byte
}

func newManagerOps() *managerOps {
	m := &managerOps{nativeCephOps: newNativeCephOps(), config: map[*rados.Conn]map[string]string{},
		started: make(chan struct{}, 8), reply: make(chan []byte, 8)}
	m.dial = dialOK
	m.setConfig = func(conn *rados.Conn, key, val string) error {
		m.mu.Lock()
		defer m.mu.Unlock()
		if m.config[conn] == nil {
			m.config[conn] = map[string]string{}
		}
		m.config[conn][key] = val
		return nil
	}
	m.monCommand = func(conn *rados.Conn, _ []byte) ([]byte, string, error) {
		m.mu.Lock()
		m.mon = append(m.mon, conn)
		m.mu.Unlock()
		return []byte(`{}`), "", nil
	}
	m.mgrCommand = func(conn *rados.Conn, args [][]byte) ([]byte, string, error) {
		m.mu.Lock()
		m.mgr = append(m.mgr, conn)
		m.mgrArgs = append(m.mgrArgs, args)
		m.mu.Unlock()
		m.started <- struct{}{}
		return <-m.reply, managerStatus, nil
	}
	return m
}

func (m *managerOps) handles() (mon, mgr []*rados.Conn) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]*rados.Conn(nil), m.mon...), append([]*rados.Conn(nil), m.mgr...)
}

func (m *managerOps) configOf(conn *rados.Conn) map[string]string {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := map[string]string{}
	for k, v := range m.config[conn] {
		out[k] = v
	}
	return out
}

// Criterion 30 of ceph-admin-operations and criterion 21 of
// workload-performance: the manager read's handle has no mon op timeout, so
// librados' mgr_command returns only with the reply. A caller that stops
// waiting leaves the native call running, and Close shuts no handle down until
// that call has returned.
func TestManagerReadNeverReturnsBeforeItsReply(t *testing.T) {
	ops := newManagerOps()
	ops.opTimeout = 20 * time.Millisecond
	ops.closeDrainTimeout = 20 * time.Millisecond
	c := newNativeTestClient(readyConnInfo("rook-ceph"), ops.nativeCephOps)
	require.NoError(t, c.Connect(context.Background()))
	_, _, err := c.MonCommand(context.Background(), []byte(`{"prefix":"status"}`))
	require.NoError(t, err)

	// The manager does not answer: the caller gets its timeout, not a result.
	_, err = c.RBDPerfImageStats(context.Background(), "write_ops")
	require.ErrorIs(t, err, context.DeadlineExceeded)
	<-ops.started

	mon, mgr := ops.handles()
	require.Len(t, mon, 1)
	require.Len(t, mgr, 1)
	require.NotSame(t, mon[0], mgr[0], "the manager read has a handle of its own")
	assert.Equal(t, "30", ops.configOf(mon[0])["rados_mon_op_timeout"], "every other command keeps its timeout")
	assert.Equal(t, "0", ops.configOf(mgr[0])["rados_mon_op_timeout"], "mgr_command must not return before the reply")
	for _, key := range []string{"mon_host", "key", "auth_cluster_required", "auth_service_required", "auth_client_required"} {
		assert.Equal(t, ops.configOf(mon[0])[key], ops.configOf(mgr[0])[key], "the manager handle holds the connection's %s", key)
	}

	// The native call is still inside librados: Close does not finish.
	err = c.Close(context.Background())
	require.ErrorIs(t, err, context.DeadlineExceeded, "Close must wait for the manager read before any Shutdown")
	select {
	case <-c.closeDone:
		t.Fatal("the handles were shut down under a manager read that had not returned")
	default:
	}

	// The manager answers: the call returns and only then Close completes.
	ops.reply <- []byte(`{}`)
	ops.closeDrainTimeout = 5 * time.Second
	require.NoError(t, c.Close(context.Background()))
	c.managerMu.Lock()
	defer c.managerMu.Unlock()
	assert.Nil(t, c.managerConn, "Close shut the manager handle down")
}

// Criterion 21: the manager handle sends only `rbd perf image stats`, one
// command at a time. A read asked while another is unanswered is refused as
// not started, without being sent; once the first returns the handle is used
// again, never the connection's.
func TestManagerReadIsOneAtATimeAndOnItsOwnHandle(t *testing.T) {
	ops := newManagerOps()
	ops.opTimeout = 5 * time.Second
	c := newNativeTestClient(readyConnInfo("rook-ceph"), ops.nativeCephOps)

	_, err := c.RBDPerfImageStats(context.Background(), "write_ops")
	requireNotStarted(t, err)
	require.ErrorIs(t, err, rados.ErrNotConnected, "no manager read before the connection exists")

	require.NoError(t, c.Connect(context.Background()))
	defer func() { _ = c.Close(context.Background()) }()

	first := make(chan error, 1)
	go func() {
		_, err := c.RBDPerfImageStats(context.Background(), "write_ops")
		first <- err
	}()
	<-ops.started

	_, err = c.RBDPerfImageStats(context.Background(), "read_ops")
	requireNotStarted(t, err)
	require.ErrorIs(t, err, errManagerReadBusy)
	_, mgr := ops.handles()
	require.Len(t, mgr, 1, "the refused read was not sent")

	ops.reply <- []byte(`{"first":true}`)
	require.NoError(t, <-first)

	ops.reply <- []byte(`{"second":true}`)
	out, err := c.RBDPerfImageStats(context.Background(), "read_bytes")
	require.NoError(t, err)
	require.JSONEq(t, `{"second":true}`, string(out))

	mon, mgr := ops.handles()
	require.Empty(t, mon, "a manager read sends nothing through a monitor")
	require.Len(t, mgr, 2)
	require.Same(t, mgr[0], mgr[1], "one handle, opened once")

	ops.mu.Lock()
	defer ops.mu.Unlock()
	for i, sortBy := range []string{"write_ops", "read_bytes"} {
		require.Len(t, ops.mgrArgs[i], 1)
		var cmd map[string]string
		require.NoError(t, json.Unmarshal(ops.mgrArgs[i][0], &cmd))
		require.Equal(t, map[string]string{"prefix": "rbd perf image stats", "sort_by": sortBy, "format": "json"}, cmd)
	}
}

// A manager handle that cannot be opened is reported and leaves nothing
// behind: the next read tries again.
func TestManagerReadReportsAHandleItCannotOpen(t *testing.T) {
	ops := newManagerOps()
	dials := 0
	ops.dial = func(*rados.Conn) error {
		dials++
		if dials == 2 {
			return errors.New("no route to the monitors")
		}
		return nil
	}
	c := newNativeTestClient(readyConnInfo("rook-ceph"), ops.nativeCephOps)
	require.NoError(t, c.Connect(context.Background()))
	defer func() { _ = c.Close(context.Background()) }()

	_, err := c.RBDPerfImageStats(context.Background(), "write_ops")
	require.ErrorContains(t, err, "no route to the monitors")
	require.False(t, cephcontract.IsNotStarted(err))

	ops.reply <- []byte(`{}`)
	_, err = c.RBDPerfImageStats(context.Background(), "write_ops")
	require.NoError(t, err)
	require.Equal(t, 3, dials)
}

// Criterion 30 of ceph-admin-operations: ManagerCommand carries `osd destroy`
// and `osd purge`, which a monitor answers with EINVAL on Ceph 20.2.5, on the
// manager handle and never through a monitor. Any other prefix is refused as
// not started without being sent: it is not a general mgr_command path.
func TestManagerCommandCarriesOnlyTheManagerOnlyPrefixes(t *testing.T) {
	ops := newManagerOps()
	ops.opTimeout = 5 * time.Second
	c := newNativeTestClient(readyConnInfo("rook-ceph"), ops.nativeCephOps)
	require.NoError(t, c.Connect(context.Background()))
	defer func() { _ = c.Close(context.Background()) }()

	for _, args := range []string{`{"prefix":"osd out","ids":["2"]}`, `{"prefix":"rbd perf image stats"}`, `{"prefix":"config set"}`, `not json`} {
		_, _, err := c.ManagerCommand(context.Background(), []byte(args))
		requireNotStarted(t, err)
	}
	_, mgr := ops.handles()
	require.Empty(t, mgr, "a refused prefix is never sent")

	for _, prefix := range []string{"osd purge", "osd destroy"} {
		ops.reply <- []byte(`{}`)
		args := []byte(`{"prefix":"` + prefix + `","id":2,"format":"json"}`)
		out, status, err := c.ManagerCommand(context.Background(), args)
		require.NoError(t, err)
		require.JSONEq(t, `{}`, string(out))
		require.Equal(t, managerStatus, status, "the manager's status text reaches the caller")
	}
	mon, mgr := ops.handles()
	require.Empty(t, mon, "a manager-only command never goes to a monitor")
	require.Len(t, mgr, 2)
	require.Same(t, mgr[0], mgr[1], "the manager read's handle")
	ops.mu.Lock()
	defer ops.mu.Unlock()
	var first map[string]any
	require.NoError(t, json.Unmarshal(ops.mgrArgs[0][0], &first))
	require.Equal(t, "osd purge", first["prefix"])
}

// A manager command shares the one-at-a-time rule with the manager read: while
// a read is unanswered, a purge is refused as not started, never queued.
func TestManagerCommandIsRefusedWhileTheManagerReadIsUnanswered(t *testing.T) {
	ops := newManagerOps()
	ops.opTimeout = 5 * time.Second
	c := newNativeTestClient(readyConnInfo("rook-ceph"), ops.nativeCephOps)
	require.NoError(t, c.Connect(context.Background()))
	defer func() { _ = c.Close(context.Background()) }()

	first := make(chan error, 1)
	go func() {
		_, err := c.RBDPerfImageStats(context.Background(), "write_ops")
		first <- err
	}()
	<-ops.started
	_, _, err := c.ManagerCommand(context.Background(), []byte(`{"prefix":"osd purge","id":2}`))
	requireNotStarted(t, err)
	require.ErrorIs(t, err, errManagerReadBusy)
	ops.reply <- []byte(`{}`)
	require.NoError(t, <-first)
}

// The admin path builds a client per operation, so the per-client busy flag
// bounds nothing across operations: a manager command holds a process-wide
// operation slot from admission until the native call returns, and is refused
// as not started, without being sent, when none is free. The read keeps its
// own contract (no slot).
func TestManagerCommandIsRefusedNotStartedWhenTheProcessSlotsAreExhausted(t *testing.T) {
	ops := newManagerOps()
	ops.opTimeout = 5 * time.Second
	c := newNativeTestClient(readyConnInfo("rook-ceph"), ops.nativeCephOps)
	require.NoError(t, c.Connect(context.Background()))
	defer func() { _ = c.Close(context.Background()) }()

	awaitIdleNativeSlots(t)
	before := len(nativeOperationSlots)
	held := 0
	for len(nativeOperationSlots) < cap(nativeOperationSlots) {
		nativeOperationSlots <- struct{}{}
		held++
	}
	release := func() {
		for ; held > 0; held-- {
			<-nativeOperationSlots
		}
	}
	defer release()

	_, _, err := c.ManagerCommand(context.Background(), []byte(`{"prefix":"osd purge","id":2}`))
	requireNotStarted(t, err)
	require.ErrorContains(t, err, "capacity exhausted")
	_, mgr := ops.handles()
	require.Empty(t, mgr, "a refused command is never sent, nor is its handle opened")
	require.False(t, c.managerBusy.Load(), "the refusal frees the client's handle")

	release()
	ops.reply <- []byte(`{}`)
	_, _, err = c.ManagerCommand(context.Background(), []byte(`{"prefix":"osd purge","id":2}`))
	require.NoError(t, err)
	require.Eventually(t, func() bool { return len(nativeOperationSlots) == before }, 5*time.Second, time.Millisecond,
		"a returned command frees its slot")
}

// A caller that stops waiting leaves the native mgr_command running, and its
// slot stays taken until the native call returns, so a retry on a fresh client
// cannot multiply abandoned calls beyond the process-wide cap.
func TestAnAbandonedManagerCommandKeepsItsSlotUntilTheNativeCallReturns(t *testing.T) {
	ops := newManagerOps()
	ops.opTimeout = 20 * time.Millisecond
	c := newNativeTestClient(readyConnInfo("rook-ceph"), ops.nativeCephOps)
	require.NoError(t, c.Connect(context.Background()))
	defer func() {
		ops.closeDrainTimeout = 5 * time.Second
		_ = c.Close(context.Background())
	}()
	awaitIdleNativeSlots(t)
	before := len(nativeOperationSlots)

	_, _, err := c.ManagerCommand(context.Background(), []byte(`{"prefix":"osd purge","id":2}`))
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.False(t, cephcontract.IsNotStarted(err), "the command may have reached the manager")
	<-ops.started
	require.Equal(t, before+1, len(nativeOperationSlots), "the abandoned call still holds its slot")

	ops.reply <- []byte(`{}`)
	require.Eventually(t, func() bool { return len(nativeOperationSlots) == before }, 5*time.Second, time.Millisecond,
		"the slot is freed when the native call returns")
}

// A manager handle that cannot be opened sent nothing: for a manager command
// that is not started, even when the dial's own error is a timeout. A caller
// whose context ends while the handle is still being opened carries no such
// evidence, because the call may still be sent once the handle is open.
func TestManagerCommandNotStartedOnlyWhenTheHandleCannotBeOpened(t *testing.T) {
	t.Run("dial fails", func(t *testing.T) {
		ops := newManagerOps()
		ops.opTimeout = 5 * time.Second
		var dials atomic.Int32
		ops.dial = func(*rados.Conn) error {
			if dials.Add(1) == 2 {
				return errors.New("no route to the monitors")
			}
			return nil
		}
		c := newNativeTestClient(readyConnInfo("rook-ceph"), ops.nativeCephOps)
		require.NoError(t, c.Connect(context.Background()))
		defer func() { _ = c.Close(context.Background()) }()
		awaitIdleNativeSlots(t)
		before := len(nativeOperationSlots)

		_, _, err := c.ManagerCommand(context.Background(), []byte(`{"prefix":"osd purge","id":2}`))
		requireNotStarted(t, err)
		require.ErrorContains(t, err, "no route to the monitors")
		_, mgr := ops.handles()
		require.Empty(t, mgr, "nothing reached the manager")
		require.Eventually(t, func() bool { return len(nativeOperationSlots) == before }, 5*time.Second, time.Millisecond)
	})
	t.Run("the caller stops waiting during the dial", func(t *testing.T) {
		ops := newManagerOps()
		ops.opTimeout = 5 * time.Second
		var dials atomic.Int32
		dialing, releaseDial := make(chan struct{}), make(chan struct{})
		ops.dial = func(*rados.Conn) error {
			if dials.Add(1) == 2 {
				close(dialing)
				<-releaseDial
			}
			return nil
		}
		c := newNativeTestClient(readyConnInfo("rook-ceph"), ops.nativeCephOps)
		require.NoError(t, c.Connect(context.Background()))
		defer func() { _ = c.Close(context.Background()) }()

		ctx, cancel := context.WithCancel(context.Background())
		result := make(chan error, 1)
		go func() {
			_, _, err := c.ManagerCommand(ctx, []byte(`{"prefix":"osd purge","id":2}`))
			result <- err
		}()
		<-dialing
		cancel()
		err := <-result
		require.ErrorIs(t, err, context.Canceled)
		require.False(t, cephcontract.IsNotStarted(err), "the goroutine may still send the command")

		// It does: once the handle is open the command is sent.
		close(releaseDial)
		<-ops.started
		ops.reply <- []byte(`{}`)
	})
}
