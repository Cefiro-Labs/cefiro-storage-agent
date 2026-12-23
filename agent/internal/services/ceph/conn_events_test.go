package ceph

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/cephcontract"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kube"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/cephadmin"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/watch"
)

func TestRunSecretEvents_UpdatesCredentials(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		mgr := newTestConnManager(newTestDependencies(), nil, slog.New(slog.NewTextHandler(io.Discard, nil)))
		// Connection material is only cached for a namespace known to host a
		// CephCluster (see updateConnInfo), so record its presence first.
		mgr.addCephClusterPresence("rook-ceph", "uid-1")
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		w := newFakeWatcher(ctx)
		go mgr.runSecretEvents(ctx, "rook-ceph", w)

		secret := &unstructured.Unstructured{Object: map[string]interface{}{
			"metadata": map[string]interface{}{
				"name":      "rook-ceph-mon",
				"namespace": "rook-ceph",
			},
			"data": map[string]interface{}{
				"ceph-username": b64("client.admin"),
				"ceph-secret":   b64("AQABCD=="),
			},
		}}
		w.Send(watch.Event{Type: watch.Added, Object: secret})
		synctest.Wait()

		info, ok := mgr.GetConnInfo("rook-ceph")
		require.True(t, ok, "the secret event must cache connection material")
		assert.Equal(t, "client.admin", info.Username)
		assert.Equal(t, "AQABCD==", info.SecretKey)
	})
}

func TestRunSecretEvents_ParseError(t *testing.T) {
	deps := newTestDependencies()

	mc, reader := newReaderCollector(t)
	mgr := newTestConnManager(deps, nil, slog.New(slog.NewTextHandler(io.Discard, nil)), WithCephMetricsCollector(mc))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	w := newFakeWatcher(ctx)
	done := make(chan struct{})
	go func() {
		mgr.runSecretEvents(ctx, "rook-ceph", w)
		close(done)
	}()

	secret := &unstructured.Unstructured{Object: map[string]interface{}{
		"metadata": map[string]interface{}{
			"name":      "rook-ceph-mon",
			"namespace": "rook-ceph",
		},
		"data": map[string]interface{}{
			"ceph-username": b64(""),
			"ceph-secret":   b64("key"),
		},
	}}
	w.Send(watch.Event{Type: watch.Modified, Object: secret})
	w.Stop()
	<-done

	require.Equal(t, map[string]int64{"secret/parse_failed": 1}, readCephManagerMetrics(t, reader).parseErrors)
}

func TestRunConfigMapEvents_UpdatesMonHosts(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		mgr := newTestConnManager(newTestDependencies(), nil, slog.New(slog.NewTextHandler(io.Discard, nil)))
		mgr.addCephClusterPresence("rook-ceph", "uid-1")
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		w := newFakeWatcher(ctx)
		go mgr.runConfigMapEvents(ctx, "rook-ceph", w)

		cm := &unstructured.Unstructured{Object: map[string]interface{}{
			"metadata": map[string]interface{}{
				"name":      "rook-ceph-mon-endpoints",
				"namespace": "rook-ceph",
			},
			"data": map[string]interface{}{
				"data": "10.0.0.1:6789",
			},
		}}
		w.Send(watch.Event{Type: watch.Added, Object: cm})
		synctest.Wait()

		info, ok := mgr.GetConnInfo("rook-ceph")
		require.True(t, ok, "the configmap event must cache mon hosts")
		assert.Equal(t, []string{"10.0.0.1:6789"}, info.MonHosts)
	})
}

// TestEventLoops_ReturnOnWatchError verifies all three namespace event loops
// exit on a watch.Error event (payload is *metav1.Status, which the
// unstructured handling would silently skip) so runNamespaceWatchers can
// reconnect instead of sitting on a dead watch forever.
func TestEventLoops_ReturnOnWatchError(t *testing.T) {
	deps := newTestDependencies()

	mgr := newTestConnManager(deps, nil, slog.New(slog.NewTextHandler(io.Discard, nil)))
	mgr.runCtx = context.Background()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	errEvent := watch.Event{Type: watch.Error, Object: &metav1.Status{Reason: metav1.StatusReasonExpired}}

	loops := map[string]func(w watch.Interface){
		"secret":    func(w watch.Interface) { mgr.runSecretEvents(ctx, "rook-ceph", w) },
		"configmap": func(w watch.Interface) { mgr.runConfigMapEvents(ctx, "rook-ceph", w) },
		"pod":       func(w watch.Interface) { mgr.runPodEvents(ctx, "rook-ceph", w) },
	}
	for name, loop := range loops {
		w := newFakeWatcher(ctx)
		done := make(chan struct{})
		go func() { loop(w); close(done) }()
		w.Send(errEvent)
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Fatalf("%s event loop did not return on watch.Error", name)
		}
	}
}

func TestRunPodEvents_NudgesCollector(t *testing.T) {
	deps := newTestDependencies()

	mgr := newTestConnManager(deps, nil, slog.New(slog.NewTextHandler(io.Discard, nil)))
	mgr.runCtx = context.Background()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	w := newFakeWatcher(ctx)
	pod := &unstructured.Unstructured{}
	pod.SetNamespace("rook-ceph")
	pod.SetName("osd-0")

	done := make(chan struct{})
	go func() {
		mgr.runPodEvents(ctx, "rook-ceph", w)
		close(done)
	}()

	w.Send(watch.Event{Type: watch.Modified, Object: pod})
	if !waitFor(func() bool {
		mgr.mu.Lock()
		defer mgr.mu.Unlock()
		return mgr.podNudges["rook-ceph"] != nil
	}) {
		t.Fatal("pod event was not processed before cancellation")
	}
	cancel()

	deadline := time.After(2 * time.Second)
	select {
	case <-done:
	case <-deadline:
		t.Fatal("runPodEvents did not exit after watcher closed")
	}

	mgr.mu.Lock()
	defer mgr.mu.Unlock()
	if mgr.podNudges["rook-ceph"] == nil {
		t.Fatal("expected debounce timer after pod event")
	}
}

func TestRunConfigMapEvents_SkipsAndEmptyHosts(t *testing.T) {
	deps := newTestDependencies()

	mc, reader := newReaderCollector(t)
	mgr := newTestConnManager(deps, nil, slog.New(slog.NewTextHandler(io.Discard, nil)), WithCephMetricsCollector(mc))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	w := newFakeWatcher(ctx)
	done := make(chan struct{})
	go func() {
		mgr.runConfigMapEvents(ctx, "rook-ceph", w)
		close(done)
	}()

	w.Send(watch.Event{Type: watch.Added, Object: &unstructured.Unstructured{}})
	w.Send(watch.Event{Type: watch.Added, Object: &unstructured.Unstructured{Object: map[string]interface{}{
		"metadata": map[string]interface{}{"name": "other-cm", "namespace": "rook-ceph"},
	}}})
	w.Send(watch.Event{Type: watch.Added, Object: &unstructured.Unstructured{Object: map[string]interface{}{
		"metadata": map[string]interface{}{"name": "rook-ceph-mon-endpoints", "namespace": "other-ns"},
	}}})
	w.Send(watch.Event{Type: watch.Added, Object: &unstructured.Unstructured{Object: map[string]interface{}{
		"metadata": map[string]interface{}{"name": "rook-ceph-mon-endpoints", "namespace": "rook-ceph"},
		"data":     map[string]interface{}{"data": ""},
	}}})
	w.Stop()
	<-done
	assert.Equal(t, map[string]int64{"configmap/empty_mon_endpoints": 1}, readCephManagerMetrics(t, reader).parseErrors,
		"only the endpoints ConfigMap of the namespace is read, and its empty list is a parse error")
}

// Criterion 37 (ceph-admin-operations): a successful mutation re-collects its
// namespace at once. A single mon or mgr command also re-collects after each
// settle delay (an MDS or MGR failover promotes its standby over seconds); a
// native operation only at once. A mutation whose outcome is unknown re-collects
// as a successful one does; a read (the preflight verdicts and the native
// cephx_inspect included), a refusal of Ceph or of the agent re-collects
// nothing, then or later.
func TestSuccessfulMutationReCollectsAtSettleDelays(t *testing.T) {
	settle := []time.Duration{3 * time.Second, 10 * time.Second, 30 * time.Second}
	require.Equal(t, settle, newTestDependencies().notifyDelays)
	const ns = "rook-ceph"
	cluster := func() *mockCephClient {
		mock := safeCluster()
		mock.monByPrefix["auth dump-keys"] = []byte(`{"data":{"secrets":[{"entity":{"type_str":"client","id":"admin"},"auth":{"key":{"type_str":"aes256k"},"pending_key":{"type_str":"none"}}}]}}`)
		mock.monByPrefix["health"] = []byte(`{"status":"HEALTH_OK","checks":{},"mutes":[]}`)
		// What node_maintenance_inspect reads beyond the guard's queries.
		mock.monByPrefix["osd dump"] = []byte(`{"osds":[{"osd":3,"up":1,"in":1}],"crush_node_flags":{}}`)
		mock.monByPrefix["osd tree"] = []byte(`{"nodes":[{"id":-3,"name":"node-a","type":"host","children":[3]},{"id":3,"name":"osd.3","type":"osd"}]}`)
		mock.monByPrefix["pg dump"] = []byte(`{"pg_stats":[{"pgid":"1.0","state":"active+clean"}]}`)
		mock.monByPrefix["mgr dump"] = []byte(`{"active_name":"a","standbys":[]}`)
		return mock
	}
	// execute runs op in a synctest bubble on a fresh manager and returns the
	// nudges at once and the ones after, by the time each arrived.
	type nudges struct {
		atOnce int
		later  []time.Duration
	}
	execute := func(t *testing.T, mock *mockCephClient, op string, args map[string]string, wantErr bool) nudges {
		t.Helper()
		var got nudges
		synctest.Test(t, func(t *testing.T) {
			mgr := managerFor(mock)
			defer func() { require.NoError(t, mgr.Stop(context.Background())) }()
			// nudged takes the namespaces nudged so far: ns once, or none.
			nudged := func() int {
				names := mgr.takeUpdates()
				for _, name := range names {
					require.Equal(t, ns, name)
				}
				return len(names)
			}
			_, _, err := adminFor(mgr).ExecuteBoundAdminCommand(context.Background(), ns, op, args, testFSID)
			if wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
			synctest.Wait()
			got.atOnce = nudged()
			start := time.Now()
			for _, delay := range settle {
				// Nothing early: each delayed nudge lands exactly at its delay.
				time.Sleep(delay - time.Since(start) - time.Nanosecond)
				synctest.Wait()
				require.Zero(t, nudged(), "%s: a nudge before %s", op, delay)
				time.Sleep(time.Nanosecond)
				synctest.Wait()
				for range nudged() {
					got.later = append(got.later, time.Since(start))
				}
			}
			time.Sleep(time.Hour)
			synctest.Wait()
			require.Zero(t, nudged(), "%s: a nudge after the last settle delay", op)
		})
		return got
	}

	t.Run("a mon or mgr command at once and after each settle delay", func(t *testing.T) {
		for _, op := range []string{"osd_set_flag", "mds_fail", "balancer_on"} {
			got := execute(t, cluster(), op, validAdminArgs[op], false)
			require.Equal(t, nudges{atOnce: 1, later: settle}, got, op)
		}
	})
	t.Run("a native mutation only at once", func(t *testing.T) {
		var native []string
		for op, spec := range adminOps {
			if spec.exec != nil && !cephadmin.IsReadOnly(op) {
				native = append(native, op)
			}
		}
		require.NotEmpty(t, native)
		for _, op := range native {
			got := execute(t, cluster(), op, validAdminArgs[op], false)
			require.Equal(t, nudges{atOnce: 1}, got, op)
		}
	})
	t.Run("a read never", func(t *testing.T) {
		for _, op := range radosOps {
			if !cephadmin.IsReadOnly(op) {
				continue
			}
			got := execute(t, cluster(), op, validAdminArgs[op], false)
			require.Equal(t, nudges{}, got, op)
		}
		verdict := cluster()
		verdict.monByPrefix["osd ok-to-stop"] = []byte(`{"ok_to_stop":false}`)
		verdict.monErrByPrefix["osd ok-to-stop"] = codedErr{code: -16}
		require.Equal(t, nudges{}, execute(t, verdict, "osd_ok_to_stop", validAdminArgs["osd_ok_to_stop"], false), "a preflight verdict at rc -16")
	})
	settled, once := nudges{atOnce: 1, later: settle}, nudges{atOnce: 1}
	t.Run("what may have changed something, and never a refusal", func(t *testing.T) {
		for name, tc := range map[string]struct {
			op     string
			args   map[string]string
			inject func(*mockCephClient)
			want   nudges
		}{
			"timed out":        {"osd_set_flag", validAdminArgs["osd_set_flag"], func(m *mockCephClient) { m.monErrByPrefix["osd set"] = codedErr{code: -110} }, settled},
			"cancelled":        {"osd_set_flag", validAdminArgs["osd_set_flag"], func(m *mockCephClient) { m.monErrByPrefix["osd set"] = context.Canceled }, settled},
			"native uncertain": {"rbd_snap_rm", validAdminArgs["rbd_snap_rm"], func(m *mockCephClient) { m.snapRmErr = context.DeadlineExceeded }, once},
			"native failure":   {"rbd_qos_set", validAdminArgs["rbd_qos_set"], func(m *mockCephClient) { m.qosErr = codedErr{code: -22} }, once},
			"not sent": {"osd_set_flag", validAdminArgs["osd_set_flag"], func(m *mockCephClient) {
				m.monErrByPrefix["osd set"] = cephcontract.NotStarted("%w", context.DeadlineExceeded)
			}, nudges{}},
			"refused by Ceph":         {"osd_set_flag", validAdminArgs["osd_set_flag"], func(m *mockCephClient) { m.monErrByPrefix["osd set"] = codedErr{code: -22} }, nudges{}},
			"refused before dispatch": {"osd_set_flag", validAdminArgs["osd_set_flag"], func(m *mockCephClient) { m.monErrByPrefix["osd set"] = codedErr{code: -13} }, nudges{}},
			"invalid arguments":       {"osd_set_flag", map[string]string{"flag": "full"}, func(*mockCephClient) {}, nudges{}},
			"native not started":      {"rbd_trash_purge", validAdminArgs["rbd_trash_purge"], func(m *mockCephClient) { m.trashErr = cephcontract.NotStarted("%w", context.DeadlineExceeded) }, nudges{}},
			"guard refusal":           {"osd_purge", map[string]string{"id": "4"}, func(*mockCephClient) {}, nudges{}},
		} {
			mock := cluster()
			tc.inject(mock)
			require.Equal(t, tc.want, execute(t, mock, tc.op, tc.args, true), name)
		}
	})
	t.Run("a read that timed out never", func(t *testing.T) {
		mock := cluster()
		mock.monErrByPrefix["osd ok-to-stop"] = codedErr{code: -110}
		require.Equal(t, nudges{}, execute(t, mock, "osd_ok_to_stop", validAdminArgs["osd_ok_to_stop"], true))
	})
}

// Criterion 14 (ceph-connection-and-collection) and criterion 37
// (ceph-admin-operations): a mutation made outside the admin executor, a Rook
// CR patch, re-collects its namespace through the manager
// (RefreshAfterMutation) with an admin mon or mgr command's spread: at once
// and 3, 10 and 30 s later. The delayed re-collects belong to the namespace,
// or to the manager: tearing the namespace down or stopping the manager
// cancels the ones not yet due.
func TestSettleNudgesAtDelaysAndStopOnShutdown(t *testing.T) {
	const ns = "rook-ceph"
	// refresh calls RefreshAfterMutation in a synctest bubble, runs stop 5 s
	// later when set, and returns when each re-collect of ns arrived.
	refresh := func(t *testing.T, stop func(*CephConnManager)) []time.Duration {
		var got []time.Duration
		synctest.Test(t, func(t *testing.T) {
			mgr := newTestConnManager(newTestDependencies(), nil, quietLogger())
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			nsCtx, nsCancel := context.WithCancel(ctx)
			mgr.mu.Lock()
			mgr.runCtx = ctx
			mgr.nsWatchers[ns] = &nsWatch{ctx: nsCtx, cancel: nsCancel}
			mgr.mu.Unlock()
			start := time.Now()
			taken := func() {
				synctest.Wait()
				for _, name := range mgr.takeUpdates() {
					require.Equal(t, ns, name)
					got = append(got, time.Since(start))
				}
			}
			mgr.RefreshAfterMutation(ns)
			taken()
			for second := 1; second <= 60; second++ {
				time.Sleep(time.Second)
				taken()
				if second == 5 && stop != nil {
					stop(mgr)
				}
			}
			require.NoError(t, mgr.Stop(context.Background()))
		})
		return got
	}
	t.Run("at once and 3, 10 and 30 s later", func(t *testing.T) {
		require.Equal(t, []time.Duration{0, 3 * time.Second, 10 * time.Second, 30 * time.Second}, refresh(t, nil))
	})
	t.Run("stopping the manager cancels the ones not yet due", func(t *testing.T) {
		require.Equal(t, []time.Duration{0, 3 * time.Second}, refresh(t, func(m *CephConnManager) {
			require.NoError(t, m.Stop(context.Background()))
		}))
	})
	t.Run("tearing the namespace down cancels the ones not yet due", func(t *testing.T) {
		require.Equal(t, []time.Duration{0, 3 * time.Second}, refresh(t, func(m *CephConnManager) {
			m.stopNamespaceWatchers(ns)
		}))
	})
}

// Rook builds rook-ceph-mon-endpoints by ranging over a Go map, so every
// rewrite can list the same mons in another order. mon_host order means nothing
// to librados: a reorder must neither notify a collect nor drop the cached
// connection.
func TestMonEndpointReorderIsNotNewMaterial(t *testing.T) {
	c, mgr, connects, closes, _ := newConnCacheHarness(t, "rook-ceph")
	mgr.addCephClusterPresence("rook-ceph", "uid-1")
	ctx := context.Background()
	endpoints := func(data string) []string {
		return parseMonEndpoints(&unstructured.Unstructured{Object: map[string]interface{}{
			"metadata": map[string]interface{}{"name": "rook-ceph-mon-endpoints", "namespace": "rook-ceph"},
			"data":     map[string]interface{}{"data": data},
		}})
	}

	mgr.updateMonHosts(ctx, "rook-ceph", endpoints("a=10.0.0.1:6789,b=10.0.0.2:6789,c=10.0.0.3:6789"))
	mgr.takeUpdates()
	_, err := c.Collect(ctx, "rook-ceph")
	require.NoError(t, err)
	require.EqualValues(t, 1, connects.Load())

	mgr.updateMonHosts(ctx, "rook-ceph", endpoints("c=10.0.0.3:6789,a=10.0.0.1:6789,b=10.0.0.2:6789"))
	require.Empty(t, mgr.takeUpdates(), "a reordered endpoint list is not new material")

	_, err = c.Collect(ctx, "rook-ceph")
	require.NoError(t, err)
	assert.EqualValues(t, 1, connects.Load(), "a reorder must not redial")
	assert.EqualValues(t, 0, closes.Load(), "a reorder must not close the cached connection")
	require.NoError(t, c.CloseConnections(ctx))
}

// gapRM answers the by-name list of the mon Secret and endpoints ConfigMap
// with whatever the test sets, and fails it when failList is set.
type gapRM struct {
	*fakeRM
	failList        bool
	results         map[string]*unstructured.Unstructured
	listed          map[string]bool
	opened          map[string]string
	deleteAfterList bool
}

func (g *gapRM) ListResources(ctx context.Context, gvk schema.GroupVersionKind, o kube.ListOptions) (*unstructured.UnstructuredList, error) {
	if gvk.Group == "" && (gvk.Kind == "Secret" || gvk.Kind == "ConfigMap") {
		g.mu.Lock()
		defer g.mu.Unlock()
		g.listed[gvk.Kind] = true
		if g.failList {
			return nil, errors.New("apiserver unavailable")
		}
		list := &unstructured.UnstructuredList{}
		list.SetResourceVersion("100")
		if obj := g.results[gvk.Kind]; obj != nil {
			list.Items = append(list.Items, *obj)
		}
		return list, nil
	}
	return g.fakeRM.ListResources(ctx, gvk, o)
}

func (g *gapRM) WatchResources(ctx context.Context, gvk schema.GroupVersionKind, o kube.ListOptions) (watch.Interface, error) {
	g.mu.Lock()
	g.opened[gvk.Kind] = o.ResourceVersion
	g.mu.Unlock()
	w, err := g.fakeRM.WatchResources(ctx, gvk, o)
	// A deletion at revision 101 is replayed only from list revision 100.
	if err == nil && g.deleteAfterList && gvk.Kind == "Secret" && o.ResourceVersion == "100" {
		w.(*fakeWatcher).Send(watch.Event{Type: watch.Deleted, Object: g.results["Secret"]})
	}
	return w, err
}

// Criterion 1 (ceph-connection-and-collection): the mon Secret or endpoints
// ConfigMap deleted while no watch session was open leaves no DELETED event to
// replay, so each session opening reconciles them by name: a confirmed absence
// clears the material, a failed read changes nothing.
func TestMonMaterialDeletedDuringWatchGapIsCleared(t *testing.T) {
	for name, tc := range map[string]struct {
		failList bool
		ready    bool
		rotated  bool
		deleted  bool
	}{
		"confirmed absence clears the material":         {ready: false},
		"a failed read keeps the material":              {failList: true, ready: true},
		"rotated material applied at the list revision": {ready: true, rotated: true},
		"deletion between list and watch is replayed":   {rotated: true, deleted: true},
	} {
		t.Run(name, func(t *testing.T) {
			rm := &gapRM{fakeRM: newFakeRM(), failList: tc.failList, listed: map[string]bool{}, opened: map[string]string{}}
			if tc.rotated {
				rm.deleteAfterList = tc.deleted
				rm.results = map[string]*unstructured.Unstructured{
					"Secret": monSecretObject("rook-ceph"), "ConfigMap": monEndpointsObject("rook-ceph", "10.0.1.3:6789"),
				}
			}
			mgr := newTestConnManager(newTestDependencies(), rm, slog.New(slog.NewTextHandler(io.Discard, nil)))
			mgr.addCephClusterPresence("rook-ceph", "uid-1")
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			mgr.updateCreds(ctx, "rook-ceph", "client.admin", "AQABCD==")
			mgr.updateMonHosts(ctx, "rook-ceph", []string{"10.0.0.1:6789"})
			info, _ := mgr.GetConnInfo("rook-ceph")
			require.True(t, info.Ready())

			mgr.wg.Add(1)
			go mgr.runNamespaceWatchers(ctx, "rook-ceph")
			require.True(t, waitFor(func() bool {
				rm.mu.Lock()
				defer rm.mu.Unlock()
				if tc.failList {
					return rm.listed["Secret"] && rm.listed["ConfigMap"]
				}
				return rm.opened["Secret"] == "100" && rm.opened["ConfigMap"] == "100"
			}))
			if tc.deleted {
				require.Eventually(t, func() bool {
					info, _ := mgr.GetConnInfo("rook-ceph")
					return !info.Ready()
				}, time.Second, time.Millisecond)
			}
			info, _ = mgr.GetConnInfo("rook-ceph")
			require.Equal(t, tc.ready, info.Ready())
			if tc.rotated {
				require.Contains(t, info.MonHosts, "10.0.1.3:6789")
			}
			cancel()
			mgr.wg.Wait()
		})
	}
}
