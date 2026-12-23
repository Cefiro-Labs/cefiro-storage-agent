package ceph

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/cephcontract"
)

func TestMirrorSessionsKeepSimilarCustomerUsersAsConsumers(t *testing.T) {
	for _, name := range []string{"client.rbd-mirror-peer", "client.rbd-mirror.a"} {
		kind, ok := mirrorEntity(name)
		require.True(t, ok, name)
		require.Equal(t, cephcontract.DaemonKindRBDMirror, kind)
	}
	for _, name := range []string{"client.rbd-mirror", "client.rbd-mirror.", "client.rbd-mirror-backup", "client.rbd-mirror-peer.archive", "mgr."} {
		_, ok := mirrorEntity(name)
		require.False(t, ok, name)
	}
}

// failoverMock is a Ceph client that also reads image mirror state and, when
// sessions is set, answers a monitor's session list by monitor name.
type failoverMock struct {
	*mockCephClient
	sessions map[string][]byte
	told     []string
}

func (f *failoverMock) MonTell(_ context.Context, mon string, args []byte) ([]byte, string, error) {
	f.told = append(f.told, mon+" "+string(args))
	out, ok := f.sessions[mon]
	if !ok {
		return nil, "", errors.New("mon " + mon + " does not answer")
	}
	return out, "", nil
}

func (f *failoverMock) RBDImageMirrorInfo(_ context.Context, pool, _, image string) (cephcontract.MirrorImageInfo, error) {
	return cephcontract.MirrorImageInfo{Exists: pool == "p" && image == "i", Mirrored: true, LocalState: "up+stopped"}, nil
}
func (f *failoverMock) RBDImageWatchers(context.Context, string, string, string) ([]cephcontract.ImageWatcher, error) {
	return []cephcontract.ImageWatcher{{Addr: "10.0.0.1:0/1"}}, nil
}

// The failover executor's session reads the live FSID and the image calls on
// one connection and closes it (mirroring-failover criteria 20 and 22).
func TestMirrorFailoverSessionReadsTheLiveFSIDAndTheImage(t *testing.T) {
	mock := newMockCephClient(readyConnInfo("rook-ceph"))
	mock.monByPrefix["fsid"] = fsidReply(testFSID)
	deps := newTestDependencies()
	deps.clientFactory = func(CephConnInfo) CephClient { return &failoverMock{mockCephClient: mock} }
	mgr := mgrWithConnInfoDeps(deps, readyConnInfo("rook-ceph"))

	session, err := adminFor(mgr).OpenMirrorFailover(context.Background(), "rook-ceph")
	require.NoError(t, err)
	fsid, err := session.FSID(context.Background())
	require.NoError(t, err)
	require.Equal(t, testFSID, fsid)
	info, err := session.ImageInfo(context.Background(), "p", "", "i")
	require.NoError(t, err)
	require.True(t, info.Exists)
	watchers, err := session.Watchers(context.Background(), "p", "", "i")
	require.NoError(t, err)
	require.Len(t, watchers, 1)
	require.NoError(t, session.Close(context.Background()))
}

func TestMirrorFailoverSessionRefusesAsNotStartedWhenItCannotBeOpened(t *testing.T) {
	mgr := managerFor(newMockCephClient(readyConnInfo("rook-ceph")))
	for _, ns := range []string{"rook-ceph", "unknown", ""} {
		_, err := adminFor(mgr).OpenMirrorFailover(context.Background(), ns)
		requireNotStarted(t, err)
	}
}

// noTellMock reads image mirror state but cannot ask a monitor by name.
type noTellMock struct{ *mockCephClient }

func (noTellMock) RBDImageMirrorInfo(context.Context, string, string, string) (cephcontract.MirrorImageInfo, error) {
	return cephcontract.MirrorImageInfo{}, nil
}
func (noTellMock) RBDImageWatchers(context.Context, string, string, string) ([]cephcontract.ImageWatcher, error) {
	return nil, nil
}

const serviceDump = `{"epoch":3,"services":{
  "rbd-mirror":{"daemons":{"summary":"","4147":{"start_epoch":2,"gid":4147,"addr":"10.0.0.5:0/3300123456","metadata":{"id":"a","instance_id":"4147"}}}},
  "rgw":{"daemons":{"summary":"","9":{"gid":9,"addr":"10.0.0.7:0/1"}}}}}`

// serviceStatus is what `service status` answers: the rbd-mirror daemon reports
// its pools as one JSON text (tools/rbd_mirror/ServiceDaemon.cc), each with the
// global id of the connection its replayer opens images with.
const serviceStatus = `{"rbd-mirror":{"4147":{"status_stamp":"2026-12-22T09:00:00.000000+0000","last_beacon":"2026-12-22T09:00:01.000000+0000","status":{
  "json":"{\"1\":{\"name\":\"rbd\",\"callouts\":{},\"image_assigned_count\":2,\"instance_id\":\"4325\",\"leader\":true,\"namespaces\":{}}}"}}}}`

const mgrDump = `{"active_name":"a","active_clients":[{"name":"rbd_support","addrvec":[{"type":"v2","addr":"10.0.0.6:0","nonce":777}]}],"standbys":[]}`

// Criterion 20: the daemons that hold images open are read from Ceph. The
// service map gives the rbd-mirror daemons by global id and address, the
// manager map the manager's clients, and the monitors' sessions the daemon of
// a peer cluster, which is in no map of this one, by its cephx user.
func TestMirrorFailoverSessionReadsTheDaemonsFromCeph(t *testing.T) {
	mock := newMockCephClient(readyConnInfo("rook-ceph"))
	mock.monByPrefix["service dump"] = []byte(serviceDump)
	mock.monByPrefix["mgr dump"] = []byte(mgrDump)
	mock.monByPrefix["service status"] = []byte(serviceStatus)
	mock.monByPrefix["quorum_status"] = []byte(`{"quorum_names":["a","b","c"]}`)
	failover := &failoverMock{mockCephClient: mock, sessions: map[string][]byte{
		"a": []byte(`[{"entity_name":"client.admin","global_id":1,"addrs":{"addrvec":[{"type":"v2","addr":"10.0.0.9:0","nonce":9}]}},
		              {"entity_name":"client.rbd-mirror-peer","global_id":88,"addrs":{"addrvec":[{"type":"v2","addr":"192.168.100.211:0","nonce":4242},{"type":"v1","addr":"192.168.100.211:0","nonce":4242}]}}]`),
		"b": []byte(`[{"entity_name":"client.csi-rbd-node","global_id":5,"addrs":{"addrvec":[{"type":"v2","addr":"10.0.0.9:0","nonce":10}]}},
		              {"entity_name":"mgr.a","global_id":6,"addrs":{"addrvec":[{"type":"v2","addr":"10.0.0.6:0","nonce":55}]}}]`),
		// mon c does not answer: the read goes on.
	}}
	deps := newTestDependencies()
	deps.clientFactory = func(CephConnInfo) CephClient { return failover }
	session, err := adminFor(mgrWithConnInfoDeps(deps, readyConnInfo("rook-ceph"))).OpenMirrorFailover(context.Background(), "rook-ceph")
	require.NoError(t, err)

	got, err := session.Daemons(context.Background())
	require.NoError(t, err)
	require.Equal(t, []cephcontract.DaemonClient{
		{Kind: cephcontract.DaemonKindRBDMirror, GlobalID: 4147, Addrs: []string{"10.0.0.5:0/3300123456"}},
		{Kind: cephcontract.DaemonKindMgr, Addrs: []string{"10.0.0.6:0/777"}},
		{Kind: cephcontract.DaemonKindRBDMirror, GlobalID: 4325},
		{Kind: cephcontract.DaemonKindRBDMirror, GlobalID: 88, Addrs: []string{"192.168.100.211:0/4242", "192.168.100.211:0/4242"}},
		{Kind: cephcontract.DaemonKindMgr, GlobalID: 6, Addrs: []string{"10.0.0.6:0/55"}},
	}, got)
	require.Len(t, failover.told, 3, "every monitor in quorum is asked")
	require.Contains(t, failover.told[0], `"prefix":"sessions"`, "a session list is a read")
}

// Criterion 20: a client that cannot ask a monitor, or a cluster whose monitors
// do not answer, leaves the peer's daemon untold, not the read failed; a service
// map or manager map that cannot be read fails it.
func TestMirrorFailoverSessionDaemonsDegradeOnlyOnTheMonitorSessions(t *testing.T) {
	open := func(c CephClient) cephcontract.MirrorFailoverSession {
		deps := newTestDependencies()
		deps.clientFactory = func(CephConnInfo) CephClient { return c }
		session, err := adminFor(mgrWithConnInfoDeps(deps, readyConnInfo("rook-ceph"))).OpenMirrorFailover(context.Background(), "rook-ceph")
		require.NoError(t, err)
		return session
	}
	cluster := func() *mockCephClient {
		mock := newMockCephClient(readyConnInfo("rook-ceph"))
		mock.monByPrefix["service dump"] = []byte(serviceDump)
		mock.monByPrefix["mgr dump"] = []byte(mgrDump)
		mock.monByPrefix["quorum_status"] = []byte(`{"quorum_names":["a"]}`)
		return mock
	}
	t.Run("monitors that do not answer", func(t *testing.T) {
		got, err := open(&failoverMock{mockCephClient: cluster()}).Daemons(context.Background())
		require.NoError(t, err)
		require.Len(t, got, 2, "the service map's and the manager's clients, and no monitor to ask")
	})
	t.Run("a client that cannot ask a monitor", func(t *testing.T) {
		got, err := open(&noTellMock{cluster()}).Daemons(context.Background())
		require.NoError(t, err)
		require.Len(t, got, 2)
	})
	t.Run("daemons whose status cannot be read", func(t *testing.T) {
		mock := cluster()
		mock.monErrByPrefix["service status"] = errors.New("timed out")
		got, err := open(&failoverMock{mockCephClient: mock}).Daemons(context.Background())
		require.NoError(t, err)
		require.Len(t, got, 2, "the replayers stay consumers unless a monitor names them")
	})
	t.Run("an unreadable service map", func(t *testing.T) {
		mock := cluster()
		mock.monErrByPrefix["service dump"] = errors.New("no manager")
		_, err := open(&failoverMock{mockCephClient: mock}).Daemons(context.Background())
		require.ErrorContains(t, err, "service map")
	})
	t.Run("an unreadable manager map", func(t *testing.T) {
		mock := cluster()
		mock.monByPrefix["mgr dump"] = []byte(`not json`)
		_, err := open(&failoverMock{mockCephClient: mock}).Daemons(context.Background())
		require.ErrorContains(t, err, "manager map")
	})
}

// Criterion 20: a pool's replayer holds its own connection, so the instance id
// each pool reports in the daemon's status is a daemon's global id too; a local
// watcher of the active image that is a replayer is no consumer even when the
// monitors' sessions cannot be read. An id that is neither a string nor a
// number, a pool that is no object and a daemon that reports nothing tell
// nothing, and take nothing from the others.
func TestThePoolReplayersAreReadFromTheDaemonsStatus(t *testing.T) {
	raw := []byte(`{"rgw":{"9":{"status":{"json":"{\"1\":{\"instance_id\":\"9999\"}}"}}},
	  "rbd-mirror":{
	    "4147":{"status":{"json":"{\"1\":{\"name\":\"rbd\",\"instance_id\":\"4400\"},\"2\":{\"name\":\"other\",\"instance_id\":4325},\"3\":{\"name\":\"bad\",\"instance_id\":\"x\"},\"4\":{\"name\":\"none\"},\"5\":7}"}},
	    "4148":{"status":{}},
	    "4149":{"status":{"json":"not json"}}}}`)
	require.Equal(t, []cephcontract.DaemonClient{
		{Kind: cephcontract.DaemonKindRBDMirror, GlobalID: 4325},
		{Kind: cephcontract.DaemonKindRBDMirror, GlobalID: 4400},
	}, poolReplayers(raw))
	require.Empty(t, poolReplayers([]byte(`{"mds":{}}`)))
	require.Empty(t, poolReplayers([]byte(`[]`)))
}
