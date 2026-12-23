package native

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/cephcontract"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metrics"

	"github.com/ceph/go-ceph/rados"
)

// rbdPerfPrefix is the manager read `rbd perf image iostat` sends. Besides it
// the manager handle carries only cephcontract.ManagerCommandPrefixes.
const rbdPerfPrefix = "rbd perf image stats"

// managerMonOpTimeoutSecs is rados_mon_op_timeout of the manager handle: none.
// librados' mgr_command waits for the reply at most that long and then returns
// with the command still queued in MgrClient, holding pointers into the frame
// it left; a late reply, or the resend to a new active manager, writes through
// them. Without a timeout the call returns only with the reply, so nothing it
// points to is ever released under it (workload-performance D18, criterion 30
// of ceph-admin-operations).
const managerMonOpTimeoutSecs = 0

// errManagerReadBusy refuses a manager command while the previous one has not
// returned: a cluster without an active manager costs one blocked native
// call, not one per sample.
var errManagerReadBusy = errors.New("the previous manager command has not returned")

// RBDPerfImageStats reads one sorted `rbd perf image stats` report from the
// active manager. A monitor refuses to forward it (rbd_support authorizes per
// pool against the session, and a forwarded command carries the monitor's), so
// it goes through librados mgr_command on a handle of its own.
func (c *cephRadosClient) RBDPerfImageStats(ctx context.Context, sortBy string) ([]byte, error) {
	args, err := json.Marshal(map[string]string{"prefix": rbdPerfPrefix, "sort_by": sortBy, "format": "json"})
	if err != nil {
		return nil, cephcontract.NotStarted("%w", err)
	}
	// A read, not a mutation: its refusals carry no not-started evidence the
	// collector would act on, and the cached client of one connection is
	// already bounded by managerBusy to one native call (no operation slot).
	out, _, err := c.managerCommand(ctx, args, false)
	return out, err
}

// ManagerCommand sends one of cephcontract.ManagerCommandPrefixes (`osd
// destroy`, `osd purge`) to the active manager on the manager handle. Any
// other prefix is refused as not started: there is no general mgr_command
// path (criterion 30 of ceph-admin-operations).
//
// The admin path builds a client per operation, so the per-client busy flag
// bounds nothing across operations: the command holds a process-wide native
// operation slot from admission until the native call returns, and is refused
// as not started when none is free.
func (c *cephRadosClient) ManagerCommand(ctx context.Context, args []byte) ([]byte, string, error) {
	var req struct {
		Prefix string `json:"prefix"`
	}
	if err := json.Unmarshal(args, &req); err != nil {
		return nil, "", cephcontract.NotStarted("decoding the manager command: %w", err)
	}
	if !cephcontract.ManagerCommandPrefixes[req.Prefix] {
		return nil, "", cephcontract.NotStarted("%q is not a manager-only command; nothing was executed", req.Prefix)
	}
	return c.managerCommand(ctx, args, true)
}

// managerCommand runs one command on the manager handle, opened at the first
// use with the connection's material and no mon op timeout.
//
// The caller waits at most the op timeout or its own context. The native call
// it stops waiting for goes on until the manager answers; until then every
// further manager command on this client is refused as not started, and Close
// waits for it before either handle is shut down. A caller that stopped
// waiting cannot tell whether the command ran: that error carries no
// not-started evidence.
//
// mutation is set for ManagerCommand. It takes a process-wide operation slot
// (nativeOperationSlots) held by the goroutine that runs the native call,
// like every other native call, so reconnecting cannot multiply abandoned
// mgr_commands; and a handle that cannot be opened is not started, because
// nothing was handed to librados. The dial of that handle runs inside the
// slot and is bounded by client_mount_timeout, so it takes no connect slot.
func (c *cephRadosClient) managerCommand(ctx context.Context, args []byte, mutation bool) ([]byte, string, error) {
	ctx, cancel := context.WithTimeout(ctx, c.native.opTimeout)
	defer cancel()
	if err := ctx.Err(); err != nil {
		return nil, "", cephcontract.NotStarted("%w", err)
	}
	// Admission under the lock Close clears conn with, as acquire does: a
	// command that races Close is either refused here or waited for by its
	// drain.
	c.connMu.RLock()
	if c.conn == nil {
		c.connMu.RUnlock()
		return nil, "", cephcontract.NotStarted("%w", rados.ErrNotConnected)
	}
	if !c.managerBusy.CompareAndSwap(false, true) {
		c.connMu.RUnlock()
		return nil, "", cephcontract.NotStarted("%w", errManagerReadBusy)
	}
	releaseSlot := func() {}
	if mutation {
		select {
		case nativeOperationSlots <- struct{}{}:
			releaseSlot = func() { <-nativeOperationSlots }
		default:
			c.managerBusy.Store(false)
			c.connMu.RUnlock()
			return nil, "", cephcontract.NotStarted("native Ceph operation capacity exhausted")
		}
	}
	c.inflight.Add(1)
	c.connMu.RUnlock()

	type result struct {
		out    []byte
		status string
		err    error
	}
	done := make(chan result, 1)
	go func() {
		// The slot is freed with inflight, when the native call has returned,
		// whether or not the caller still waits.
		defer func() {
			c.inflight.Done()
			releaseSlot()
		}()
		var r result
		conn, err := c.managerHandle(ctx)
		switch {
		case err == nil:
			r.out, r.status, r.err = c.native.mgrCommand(conn, [][]byte{args})
		case mutation:
			// Nothing reached librados. A caller whose context ended while
			// this dialed already returned without evidence: the goroutine
			// had not failed yet, and it may still have sent the command.
			r.err = cephcontract.NotStarted("opening the manager handle: %w", err)
		default:
			r.err = err
		}
		// Free the handle before the caller sees the result, so the command
		// it sends next is not refused as busy.
		c.managerBusy.Store(false)
		done <- r
	}()
	select {
	case r := <-done:
		return r.out, r.status, r.err
	case <-ctx.Done():
		// The native call goes on until the manager answers.
		metrics.CountCephNativeCallAbandoned()
		return nil, "", ctx.Err()
	}
}

// managerHandle returns the manager read's handle, opening it the first time.
// Only the one read in flight calls it. The dial is bounded by the mount
// timeout, as the main connection's is.
func (c *cephRadosClient) managerHandle(ctx context.Context) (*rados.Conn, error) {
	c.managerMu.Lock()
	defer c.managerMu.Unlock()
	if c.managerConn != nil {
		return c.managerConn, nil
	}
	conn, err := c.newRadosConnection()
	if err != nil {
		return nil, err
	}
	if err := c.configureRadosConnection(ctx, conn, managerMonOpTimeoutSecs); err != nil {
		conn.Shutdown()
		return nil, err
	}
	if err := c.native.dial(conn); err != nil {
		conn.Shutdown()
		return nil, err
	}
	c.managerConn = conn
	return conn, nil
}

// shutdownManagerHandle runs in Close's owner after inflight drained, so no
// manager read is inside librados.
func (c *cephRadosClient) shutdownManagerHandle() {
	c.managerMu.Lock()
	conn := c.managerConn
	c.managerConn = nil
	c.managerMu.Unlock()
	if conn != nil {
		conn.Shutdown()
	}
}
