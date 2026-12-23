// Ceph client implementation backed by go-ceph/rados. Always enabled.

package native

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/cephcontract"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/logging"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metrics"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/agentwire"

	"github.com/ceph/go-ceph/rados"
)

// defaultRadosOpTimeoutSecs bounds librados connect and command time when the
// caller's context carries no deadline. Without it librados can block a CGO
// call forever on a network partition, hanging discovery with no way to cancel.
const defaultRadosOpTimeoutSecs = int(cephcontract.RadosCommandTimeout / time.Second)

// cephRadosClient is a CephAdminClient implementation using go-ceph/rados.
// It holds the connection material and an open connection when Connect() is called.
//
// connMu guards conn against a data race between Connect (which publishes it) and
// Close (which clears it) versus the command methods that read it. inflight tracks
// command goroutines still inside a CGO call: Close waits for it to drain before
// Shutdown, because Shutdown while a command is live on the same handle is a
// use-after-free in librados. The Add always happens under connMu (with conn != nil
// checked), so Close never misses an op that raced the clear.
type cephRadosClient struct {
	native *nativeCephOps
	info   CephConnInfo
	logger *slog.Logger

	connMu    sync.RWMutex
	conn      *rados.Conn
	inflight  sync.WaitGroup
	closeDone chan struct{}

	// The manager handle (manager_read.go): opened at the first manager read or
	// command, shut down by Close after inflight drains.
	managerMu   sync.Mutex
	managerConn *rados.Conn
	managerBusy atomic.Bool
}

// Connect builds and establishes a rados connection using MonHosts, Username and SecretKey.
// Incomplete material (CephConnInfo.Ready) is refused as not started, before a
// librados handle exists: librados would otherwise dial from ambient defaults
// (DNS SRV, keyring paths) a cluster nobody configured.
// The context deadline (at most 30s) bounds only the librados mount; the mon
// and OSD op timeouts are the constant defaultRadosOpTimeoutSecs, because the
// state collector caches this handle across cycles and a deadline captured at
// dial time would bind every later command to it. Cancellation returns
// promptly even though the underlying CGO call cannot be interrupted — it
// finishes in the background within those timeouts.
func (c *cephRadosClient) Connect(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if !c.info.Ready() {
		return cephcontract.NotStarted("incomplete Ceph connection material")
	}
	c.connMu.Lock()
	if c.closeDone != nil {
		c.connMu.Unlock()
		return fmt.Errorf("rados client is closed")
	}
	alreadyConnected := c.conn != nil
	if !alreadyConnected {
		c.inflight.Add(1)
	}
	c.connMu.Unlock()
	if !alreadyConnected {
		defer c.inflight.Done()
	}
	if alreadyConnected {
		return nil
	}

	conn, err := c.newRadosConnection()
	if err != nil {
		return err
	}
	if err := c.configureRadosConnection(ctx, conn, defaultRadosOpTimeoutSecs); err != nil {
		conn.Shutdown()
		return err
	}
	return c.dialAndPublish(ctx, conn)
}

// newRadosConnection creates the librados handle for the full entity name
// Rook stores ("client.admin"), which rados_create2 takes as is. The cluster
// name is the CephCluster's, known before any credentials arrive; "ceph" is
// librados' own default.
func (c *cephRadosClient) newRadosConnection() (*rados.Conn, error) {
	cluster := c.info.ClusterName
	if cluster == "" {
		cluster = "ceph"
	}
	c.logger.Debug("creating rados connection", "cluster", cluster, "user", c.info.Username)
	return c.native.newConnWithClusterAndUser(cluster, c.info.Username)
}

// configureRadosConnection sets the connection material and the librados
// timeouts. monOpSeconds is defaultRadosOpTimeoutSecs for the connection every
// command uses, and 0 (no timeout) only for the manager read's handle.
func (c *cephRadosClient) configureRadosConnection(ctx context.Context, conn *rados.Conn, monOpSeconds int) error {
	c.logger.Debug("setting mon_host for rados connection", "count", len(c.info.MonHosts))
	if err := c.native.setConfig(conn, "mon_host", strings.Join(c.info.MonHosts, ",")); err != nil {
		return err
	}
	if err := c.native.setConfig(conn, "key", c.info.SecretKey); err != nil {
		return err
	}
	for _, key := range []string{"auth_cluster_required", "auth_service_required", "auth_client_required"} {
		if err := c.native.setConfig(conn, key, "cephx"); err != nil {
			return fmt.Errorf("failed to set %s: %w", key, err)
		}
	}
	timeouts := []struct {
		key     string
		seconds int
	}{
		{"client_mount_timeout", radosMountTimeoutSeconds(ctx)},
		{"rados_mon_op_timeout", monOpSeconds},
		{"rados_osd_op_timeout", defaultRadosOpTimeoutSecs},
	}
	for _, t := range timeouts {
		if err := c.native.setConfig(conn, t.key, fmt.Sprintf("%d", t.seconds)); err != nil {
			return fmt.Errorf("failed to set %s: %w", t.key, err)
		}
	}
	c.logger.Debug("configured librados timeouts", "mount_seconds", timeouts[0].seconds, "mon_op_seconds", monOpSeconds, "osd_op_seconds", defaultRadosOpTimeoutSecs)
	return nil
}

// radosMountTimeoutSeconds bounds the dial by the caller's deadline, never
// beyond the default op timeout.
func radosMountTimeoutSeconds(ctx context.Context) int {
	deadline, ok := ctx.Deadline()
	if !ok {
		return defaultRadosOpTimeoutSecs
	}
	return min(defaultRadosOpTimeoutSecs, max(1, int(time.Until(deadline).Seconds())))
}

func (c *cephRadosClient) dialAndPublish(ctx context.Context, conn *rados.Conn) error {

	// conn.Connect() is a CGO call that cannot be interrupted; run it on a
	// goroutine so the caller's context cancellation returns promptly. On
	// cancellation the goroutine keeps running until librados' own timeout
	// (bounded above) fires, then cleans the connection up itself.
	c.logger.Debug("connecting to Ceph cluster (librados)")
	select {
	case nativeConnectSlots <- struct{}{}:
	default:
		conn.Shutdown()
		return cephcontract.NotStarted("native Ceph connection capacity exhausted")
	}
	connectDone := make(chan error, 1)
	go func() {
		defer func() { <-nativeConnectSlots }()
		connectDone <- c.native.dial(conn)
	}()
	select {
	case err := <-connectDone:
		if err != nil {
			conn.Shutdown()
			return err
		}
	case <-ctx.Done():
		c.inflight.Add(1) // transfer cleanup ownership before Connect releases admission
		go func() {
			defer c.inflight.Done()
			// Shutdown must run whether or not the late Connect succeeded: a
			// failed connect (the common case against an unreachable cluster)
			// still holds the librados handle's CGO memory and messenger
			// threads. Skipping it leaked one handle per timed-out
			// check/collection until OOM.
			<-connectDone
			conn.Shutdown()
		}()
		return fmt.Errorf("rados connect cancelled: %w", ctx.Err())
	}
	c.logger.Debug("rados connection established")

	// Re-check under the write lock: the whole dial above ran unlocked, so a
	// concurrent Connect may have published its own handle meanwhile. Publishing
	// over it would leak a librados handle (CGO memory + messenger threads) that
	// nobody can Shutdown, so the loser shuts its own handle down instead.
	c.connMu.Lock()
	if c.closeDone != nil {
		c.connMu.Unlock()
		conn.Shutdown()
		return fmt.Errorf("rados client closed during connect")
	}
	if c.conn != nil {
		c.connMu.Unlock()
		c.logger.Debug("another Connect won the race; discarding this rados handle")
		conn.Shutdown()
		return nil
	}
	c.conn = conn
	c.connMu.Unlock()
	return nil
}

func (c *cephRadosClient) Close(ctx context.Context) error {
	c.connMu.Lock()
	done := c.closeDone
	if done == nil {
		conn := c.conn
		c.conn = nil
		done = make(chan struct{})
		c.closeDone = done
		// One owner retains the handle until all admitted native work AND physical
		// Shutdown finish. Every Close observes that same completion, including
		// calls after a previous caller's deadline expired.
		go func() {
			c.inflight.Wait()
			if conn != nil {
				conn.Shutdown()
			}
			c.shutdownManagerHandle()
			close(done)
		}()
	}
	c.connMu.Unlock()
	select {
	case <-done:
		return nil
	default:
	}
	timer := time.NewTimer(c.native.closeDrainTimeout)
	defer timer.Stop()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("rados close incomplete: %w", ctx.Err())
	case <-timer.C:
		return fmt.Errorf("rados close drain timeout: %w", context.DeadlineExceeded)
	}
}

// acquire snapshots the live connection and registers an in-flight command so
// Close waits for the CGO call to finish before Shutdown. The Add happens under
// the same lock Close uses to clear conn (with conn != nil checked here), so a
// command that races the clear is never missed by Close's drain. release must be
// deferred in the command goroutine and run only when the CGO call returns.
// Fleet-process limit is held until the native call returns, including after
// caller timeout. Reconnecting cannot reset it and launch more abandoned CGO.
var nativeOperationSlots = make(chan struct{}, 16)
var nativeConnectSlots = make(chan struct{}, 8)

func init() {
	metrics.ReadCephNativeSlots(metrics.CephNativeSlotOperation, func() int { return len(nativeOperationSlots) })
	metrics.ReadCephNativeSlots(metrics.CephNativeSlotConnect, func() int { return len(nativeConnectSlots) })
}

func (c *cephRadosClient) acquire() (*rados.Conn, func(), error) {
	c.connMu.RLock()
	defer c.connMu.RUnlock()
	if c.conn == nil {
		return nil, nil, rados.ErrNotConnected
	}
	select {
	case nativeOperationSlots <- struct{}{}:
	default:
		return nil, nil, fmt.Errorf("native Ceph operation capacity exhausted")
	}
	c.inflight.Add(1)
	return c.conn, func() {
		c.inflight.Done()
		<-nativeOperationSlots
	}, nil
}

// runRados runs fn (a librbd/rados CGO call) on a goroutine and races it
// against the caller context and radosCmdTimeout, so a wedged daemon cannot block the caller
// indefinitely. The in-flight slot is held until fn actually returns, not when
// we abandon it. Results travel through the channel — never through captured
// variables — so the timeout path has no data race with the abandoned
// goroutine's late writes; it returns zero values instead.
func runRados[T any](ctx context.Context, c *cephRadosClient, fn func(context.Context, *rados.Conn) (T, error)) (T, error) {
	return runRadosWithin(ctx, c, c.native.opTimeout, fn)
}

// maxNativeMutationTimeout bounds a native mutation whose command carries a
// deadline: never longer than the dispatcher lets any handler run.
const maxNativeMutationTimeout = agentwire.AgentHandlerTimeout

// runRadosMutation runs a native mutation (a multi-step librbd sweep or
// removal) under the command's own deadline instead of the per-read
// opTimeout: cutting a sweep at 30s while the command still has minutes left
// would only turn a slow success into an unknown outcome. Without a deadline
// the opTimeout still applies; each librbd call stays bounded by librados'
// own op timeouts either way.
func runRadosMutation[T any](ctx context.Context, c *cephRadosClient, fn func(context.Context, *rados.Conn) (T, error)) (T, error) {
	timeout := c.native.opTimeout
	if _, ok := ctx.Deadline(); ok {
		timeout = maxNativeMutationTimeout
	}
	return runRadosWithin(ctx, c, timeout, fn)
}

func runRadosWithin[T any](ctx context.Context, c *cephRadosClient, timeout time.Duration, fn func(context.Context, *rados.Conn) (T, error)) (T, error) {
	var zero T
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	// Failures before fn is handed to librados provably sent nothing.
	if err := ctx.Err(); err != nil {
		return zero, cephcontract.NotStarted("%w", err)
	}
	conn, release, err := c.acquire()
	if err != nil {
		return zero, cephcontract.NotStarted("%w", err)
	}
	type result struct {
		val T
		err error
	}
	done := make(chan result, 1)
	go func() {
		defer release()
		if err := ctx.Err(); err != nil {
			done <- result{err: err}
			return
		}
		val, err := fn(ctx, conn)
		done <- result{val, err}
	}()
	select {
	case r := <-done:
		return r.val, r.err
	case <-ctx.Done():
		// The call goes on holding its slot until librados returns.
		metrics.CountCephNativeCallAbandoned()
		return zero, ctx.Err()
	}
}

func (c *cephRadosClient) runMutation(ctx context.Context, fn func(context.Context, *rados.Conn) error) error {
	_, err := runRadosMutation(ctx, c, func(ctx context.Context, conn *rados.Conn) (struct{}, error) {
		return struct{}{}, fn(ctx, conn)
	})
	return err
}

// radosCmdTimeout is the Go-side ceiling on a single mon command. librados'
// rados_mon_op_timeout bounds it as well, and MonClient then drops the timed-out
// command, so a late reply has nothing to write to. This ceiling is the backstop
// that keeps a wedged CGO call from blocking the single collector goroutine and
// agent shutdown (Stop → wg.Wait).
//
// There is deliberately no mgr command path on this connection: librados'
// mgr_command also returns at rados_mon_op_timeout, but leaves the command
// queued in MgrClient with pointers to its caller's stack, which a late reply
// (or the resend to a new active manager) writes through. Commands a manager
// module serves go to a monitor, which forwards them with its own heap-owned
// context. The one read a monitor cannot forward has a handle of its own
// without that timeout (manager_read.go).
const radosCmdTimeout = cephcontract.RadosCommandTimeout

// runCmd runs a mon command CGO call under the same timeout+drain guard as
// runRados, adapting its (buf, status, err) return.
// The caller context may end its wait earlier; the native drain remains fenced.
func (c *cephRadosClient) runCmd(ctx context.Context, fn func(*rados.Conn) ([]byte, string, error)) ([]byte, string, error) {
	type cmdOut struct {
		buf    []byte
		status string
	}
	out, err := runRados(ctx, c, func(ctx context.Context, conn *rados.Conn) (cmdOut, error) {
		buf, status, e := fn(conn)
		return cmdOut{buf, status}, e
	})
	return out.buf, out.status, err
}

// MonCommand forwards a JSON command to a monitor via go-ceph. The monitor
// forwards a manager module's command to the active manager.
func (c *cephRadosClient) MonCommand(ctx context.Context, args []byte) ([]byte, string, error) {
	return c.runCmd(ctx, func(conn *rados.Conn) ([]byte, string, error) {
		return c.native.monCommand(conn, args)
	})
}

// RBDPoolInventory opens the pool's IoContext (via the live rados connection)
// and reads its pool-level RBD QoS limits. Bounded by the same op-timeout/CGO
// concurrency limits as mon commands.
func (c *cephRadosClient) RBDPoolInventory(ctx context.Context, poolName string) (*RBDPoolInventory, error) {
	return runRados(ctx, c, func(ctx context.Context, conn *rados.Conn) (*RBDPoolInventory, error) {
		return c.native.rbdPoolInventory(ctx, conn, poolName)
	})
}

// RBDNamespaces lists the pool's RBD namespaces via librbd, the default
// namespace "" first, in one bounded native call.
func (c *cephRadosClient) RBDNamespaces(ctx context.Context, poolName string) ([]string, error) {
	return runRados(ctx, c, func(ctx context.Context, conn *rados.Conn) ([]string, error) {
		return c.native.rbdNamespaces(ctx, conn, poolName)
	})
}

// RBDNamespaceStats reads one namespace's librbd pool stats, in its own
// bounded native call.
func (c *cephRadosClient) RBDNamespaceStats(ctx context.Context, poolName, namespace string) (RBDNamespaceStats, error) {
	return runRados(ctx, c, func(ctx context.Context, conn *rados.Conn) (RBDNamespaceStats, error) {
		return c.native.rbdNamespaceStats(ctx, conn, poolName, namespace)
	})
}

// RBDSnapshotImages lists the pool namespace's CSI snapshot images via
// librbd, sorted, in one bounded native call. Each image is then read on its
// own (RBDSnapshotImage), so the walk is bounded per image and the caller's
// ctx bounds the whole unit.
func (c *cephRadosClient) RBDSnapshotImages(ctx context.Context, poolName, namespace string) ([]string, error) {
	return runRados(ctx, c, func(ctx context.Context, conn *rados.Conn) ([]string, error) {
		return withPoolNamespace(ctx, c.native, conn, poolName, namespace, func(_ context.Context, ioctx *rados.IOContext) ([]string, error) {
			return c.native.snapshotImageNames(ioctx)
		})
	})
}

// RBDSnapshotImage reads one CSI snapshot image via librbd, in its own bounded
// native call (its own op timeout and CGO slot, the pool opened in the
// namespace for it only).
func (c *cephRadosClient) RBDSnapshotImage(ctx context.Context, poolName, namespace, image string) (RBDSnapEntry, error) {
	return runRados(ctx, c, func(ctx context.Context, conn *rados.Conn) (RBDSnapEntry, error) {
		return withPoolNamespace(ctx, c.native, conn, poolName, namespace, func(ctx context.Context, ioctx *rados.IOContext) (RBDSnapEntry, error) {
			return c.native.snapshotImageEntry(ctx, ioctx, image)
		})
	})
}

// RBDTrashPurge permanently removes expired, user-trashed images in the pool
// namespace via librbd. Bounded by the command deadline and the CGO
// concurrency limits.
func (c *cephRadosClient) RBDTrashPurge(ctx context.Context, poolName, namespace string) (RBDTrashPurgeResult, error) {
	return runRadosMutation(ctx, c, func(ctx context.Context, conn *rados.Conn) (RBDTrashPurgeResult, error) {
		return c.native.rbdTrashPurge(ctx, conn, poolName, namespace)
	})
}

// RBDSnapshotRemove deletes one CSI RBD snapshot of a pool namespace via
// librbd. Bounded by the command deadline and the CGO concurrency limits.
func (c *cephRadosClient) RBDSnapshotRemove(ctx context.Context, poolName, namespace, name, kind, source string) error {
	return c.runMutation(ctx, func(ctx context.Context, conn *rados.Conn) error {
		return c.native.rbdSnapshotRemove(ctx, conn, poolName, namespace, name, kind, source)
	})
}

// RBDQoSSet sets a pool-level RBD QoS limit via librbd pool metadata.
func (c *cephRadosClient) RBDQoSSet(ctx context.Context, poolName, key, val string) error {
	return c.runMutation(ctx, func(ctx context.Context, conn *rados.Conn) error {
		return c.native.rbdQoSSet(ctx, conn, poolName, key, val)
	})
}

// NewCephClientFromInfo creates a go-ceph backed client. The logger is set here
// rather than lazily inside Connect: Close reads it concurrently, and a lazy
// write raced that read.
func NewCephClientFromInfo(info CephConnInfo) CephAdminClient {
	return &cephRadosClient{native: newNativeCephOps(), info: info, logger: logging.Component(slog.Default(), "ceph_rados_client")}
}
