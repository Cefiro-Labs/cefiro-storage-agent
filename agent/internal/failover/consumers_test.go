package failover

import (
	"testing"

	wire "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/failover"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/cephcontract"
)

func daemonPod(name, app, ip string) *corev1.Pod {
	return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: cephNS, Labels: map[string]string{"app": app}},
		Status: corev1.PodStatus{Phase: corev1.PodRunning, PodIP: ip}}
}

// Criterion 20: the consumers are the live Pods that mount a claim of the group
// and the clients that have a claim's image open, except Ceph's own: the
// rbd-mirror daemon and the manager, told by what Ceph says they are. Nothing is
// written.
func TestConsumersAreThePodsAndTheClientsExceptTheDaemons(t *testing.T) {
	done := pod("job", appNS, "n2", "data")
	done.Status.Phase = corev1.PodFailed
	h := newHarness(t, []runtime.Object{
		boundClaim("data", "pvc-data"), rbdVolume("pvc-data", "data", uuid1),
		pod("web", appNS, "n1", "data", "other"), pod("unrelated", appNS, "n1", "scratch"), done,
	})
	h.session.daemons = []cephcontract.DaemonClient{
		{Kind: cephcontract.DaemonKindRBDMirror, GlobalID: 4147, Addrs: []string{"10.0.0.5:0/111"}},
		{Kind: cephcontract.DaemonKindMgr, Addrs: []string{"v2:10.0.0.6:0/222"}},
	}
	h.session.watchers[imageKey("replicapool", "", imageName(uuid1))] = []cephcontract.ImageWatcher{
		{Addr: "10.0.0.5:0/111", ID: 4147}, {Addr: "10.0.0.6:0/222", ID: 31}, {Addr: "10.0.0.9:0/333", ID: 32},
	}
	resp, res := h.do(request(wire.ActionConsumers, wire.Input{Claims: []wire.ClaimInput{{Name: "data"}}}))
	h.requireOK(resp, res)
	require.Equal(t, []wire.Consumer{
		{Claim: "data", Kind: wire.ConsumerPod, Name: "web", Node: "n1"},
		{Claim: "data", Kind: wire.ConsumerClient, Name: "10.0.0.9", Address: "10.0.0.9:0/333"},
	}, res.Consumers)
	require.Empty(t, h.writes())
}

// Criterion 20: the rbd-mirror daemon of the peer cluster watches the primary
// image in snapshot mode from outside this cluster. It is in no pod list here;
// Ceph names it by its global id, or by its address with the port and the nonce
// of its process, and it is never a consumer (lab trial of 2026-11-14: the
// relocate stopped in_use on it with the application gone).
func TestThePeersMirrorDaemonIsNoConsumer(t *testing.T) {
	watchers := []cephcontract.ImageWatcher{{Addr: "192.168.100.211:0/4242", ID: 88}}
	for _, tc := range []struct {
		name   string
		daemon cephcontract.DaemonClient
		want   int
	}{
		{"named by its global id", cephcontract.DaemonClient{Kind: cephcontract.DaemonKindRBDMirror, GlobalID: 88}, 0},
		{"named by its full address", cephcontract.DaemonClient{Kind: cephcontract.DaemonKindRBDMirror, Addrs: []string{"192.168.100.211:0/4242"}}, 0},
		{"another process on its host is still a consumer", cephcontract.DaemonClient{Kind: cephcontract.DaemonKindRBDMirror, Addrs: []string{"192.168.100.211:0/9"}}, 1},
		{"another port of its host is still a consumer", cephcontract.DaemonClient{Kind: cephcontract.DaemonKindRBDMirror, Addrs: []string{"192.168.100.211:6800/4242"}}, 1},
		{"not told at all", cephcontract.DaemonClient{}, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t, []runtime.Object{boundClaim("data", "pvc-data"), rbdVolume("pvc-data", "data", uuid1)})
			h.session.daemons = []cephcontract.DaemonClient{tc.daemon}
			h.session.watchers[imageKey("replicapool", "", imageName(uuid1))] = watchers
			resp, res := h.do(request(wire.ActionConsumers, wire.Input{Claims: []wire.ClaimInput{{Name: "data"}}}))
			h.requireOK(resp, res)
			require.Len(t, res.Consumers, tc.want)
		})
	}
}

// Criterion 20 and 30: on a cluster on host networking a node's rbd-mirror
// daemon, its manager and a volume still mapped there share the node's IP. The
// mapping is a consumer, whether a Pod still mounts it or not; the daemon is
// not. A Pod on the pod network is a consumer by its mount, as always (lab
// trial of 2026-11-14: the failback demote went out while the node still had
// the image staged, and ceph-csi refused it).
func TestAMappingOnAHostNetworkNodeIsAConsumerAndTheDaemonOfItsIPIsNot(t *testing.T) {
	hostNet := func(p *corev1.Pod) *corev1.Pod { return hostNetworked(p, "n2", "10.0.0.12") }
	h := newHarness(t, []runtime.Object{
		boundClaim("data", "pvc-data"), rbdVolume("pvc-data", "data", uuid1),
		hostNet(daemonPod("mirror", "rook-ceph-rbd-mirror", "")), hostNet(daemonPod("mgr", "rook-ceph-mgr", "")),
	})
	h.session.daemons = []cephcontract.DaemonClient{
		{Kind: cephcontract.DaemonKindRBDMirror, GlobalID: 4147, Addrs: []string{"10.0.0.12:0/111"}},
		{Kind: cephcontract.DaemonKindMgr, Addrs: []string{"10.0.0.12:0/222"}},
	}
	h.session.watchers[imageKey("replicapool", "", imageName(uuid1))] = []cephcontract.ImageWatcher{
		{Addr: "10.0.0.12:0/111", ID: 4147}, {Addr: "10.0.0.12:0/222", ID: 31},
		{Addr: "10.0.0.12:0/98765", ID: 77}, // the node's krbd client: no pod mounts the claim any more
	}
	resp, res := h.do(request(wire.ActionConsumers, wire.Input{Claims: []wire.ClaimInput{{Name: "data"}}}))
	h.requireOK(resp, res)
	require.Equal(t, []wire.Consumer{{Claim: "data", Kind: wire.ConsumerClient, Name: "10.0.0.12", Address: "10.0.0.12:0/98765"}}, res.Consumers)
}

// Criterion 20: a Pod on the pod network is a consumer by its mount, and its
// client address, when Ceph shows one, beside it.
func TestAPodOnThePodNetworkIsAConsumer(t *testing.T) {
	h := newHarness(t, []runtime.Object{boundClaim("data", "pvc-data"), rbdVolume("pvc-data", "data", uuid1), pod("web", appNS, "n1", "data")})
	h.session.daemons = []cephcontract.DaemonClient{{Kind: cephcontract.DaemonKindRBDMirror, GlobalID: 4147, Addrs: []string{"10.244.1.8:0/111"}}}
	h.session.watchers[imageKey("replicapool", "", imageName(uuid1))] = []cephcontract.ImageWatcher{{Addr: "10.244.9.0:0/55", ID: 12}}
	resp, res := h.do(request(wire.ActionConsumers, wire.Input{Claims: []wire.ClaimInput{{Name: "data"}}}))
	h.requireOK(resp, res)
	require.Equal(t, []wire.Consumer{
		{Claim: "data", Kind: wire.ConsumerPod, Name: "web", Node: "n1"},
		{Claim: "data", Kind: wire.ConsumerClient, Name: "10.244.9.0", Address: "10.244.9.0:0/55"},
	}, res.Consumers)
}

// Criterion 20: Ceph's own clients that cannot be read are a refusal, not an
// empty list of daemons that would make each of them a consumer or hide one.
func TestConsumersRefuseWhenCephsOwnClientsCannotBeRead(t *testing.T) {
	h := newHarness(t, []runtime.Object{boundClaim("data", "pvc-data"), rbdVolume("pvc-data", "data", uuid1)})
	h.session.daemonsErr = errBoom
	resp, res := h.do(request(wire.ActionConsumers, wire.Input{Claims: []wire.ClaimInput{{Name: "data"}}}))
	h.requireRefused(resp, res, wire.CodeCephFailure)
}

func TestWatcherAddressesAreComparedWithTheirPortAndNonce(t *testing.T) {
	same := [][2]string{
		{"10.0.0.5:0/99", "v2:10.0.0.5:0/99"},
		{"10.0.0.5:0/99", "any:10.0.0.5:0/99"},
		{"[fd00::1]:0/9", "v1:[fd00:0:0::1]:0/9"},
	}
	for _, p := range same {
		require.Equal(t, cephcontract.AddrKey(p[0]), cephcontract.AddrKey(p[1]), p)
	}
	require.NotEqual(t, cephcontract.AddrKey("10.0.0.5:0/99"), cephcontract.AddrKey("10.0.0.5:0/98"))
	require.NotEqual(t, cephcontract.AddrKey("10.0.0.5:0/99"), cephcontract.AddrKey("10.0.0.5:6800/99"))
	require.NotEqual(t, cephcontract.AddrKey("10.0.0.5:0/99"), cephcontract.AddrKey("10.0.0.6:0/99"))
}

func TestWatcherAddressesAreReducedToTheirIP(t *testing.T) {
	require.Equal(t, "10.1.2.3", hostOf("10.1.2.3:0/123"))
	require.Equal(t, "fd00::1", hostOf("[fd00::1]:0/9"))
	require.Equal(t, "10.1.2.3", hostOf("10.1.2.3"))
}

// Criterion 20: the answer is bounded.
func TestConsumersAreBounded(t *testing.T) {
	objs := []runtime.Object{boundClaim("data", "pvc-data"), rbdVolume("pvc-data", "data", uuid1)}
	for i := 0; i < wire.MaxConsumers+5; i++ {
		objs = append(objs, pod("p"+string(rune('a'+i%26))+string(rune('a'+i/26)), appNS, "n1", "data"))
	}
	h := newHarness(t, objs)
	resp, res := h.do(request(wire.ActionConsumers, wire.Input{Claims: []wire.ClaimInput{{Name: "data"}}}))
	h.requireOK(resp, res)
	require.Len(t, res.Consumers, wire.MaxConsumers)
}

// Criterion 22: in journal mode, where an image has no mirror snapshot, the
// demotion is received only for a non-primary mirrored image whose local
// status says the remote was demoted.
func TestImageStateReadsTheImageLive(t *testing.T) {
	h := newHarness(t, nil)
	key := imageKey("replicapool", "", imageName(uuid1))
	claims := []wire.ClaimInput{{Name: "data", Recovery: recordFor("data", uuid1)}}
	for _, tc := range []struct {
		name string
		info cephcontract.MirrorImageInfo
		want bool
	}{
		{"stopped after the demotion", mirrored(false, "up+stopped", "remote image demoted"), true},
		{"unknown after the demotion", mirrored(false, "up+unknown", "remote image demoted"), true},
		{"replaying", mirrored(false, "up+replaying", "replaying"), false},
		{"stopped for another reason", mirrored(false, "up+stopped", "local image is primary"), false},
		{"still primary", mirrored(true, "up+stopped", "remote image demoted"), false},
		{"down", mirrored(false, "down+unknown", "remote image demoted"), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h.session.images[key] = tc.info
			resp, res := h.do(request(wire.ActionImageState, wire.Input{Claims: claims}))
			h.requireOK(resp, res)
			require.Len(t, res.Images, 1)
			require.Equal(t, tc.want, res.Images[0].DemotionReceived)
			require.Equal(t, tc.info.Primary, res.Images[0].Primary)
			require.Equal(t, "replicapool", res.Images[0].Pool)
			require.Equal(t, wire.MirrorModeJournal, res.Images[0].MirrorMode)
			require.Equal(t, ownMirrorUUID, res.Images[0].MirrorUUID)
			require.Nil(t, res.Images[0].MirrorSnapshot)
		})
	}
	t.Run("missing image", func(t *testing.T) {
		delete(h.session.images, key)
		_, res := h.do(request(wire.ActionImageState, wire.Input{Claims: claims}))
		require.False(t, res.Images[0].Exists)
		require.False(t, res.Images[0].DemotionReceived)
	})
	require.Empty(t, h.writes())
}

// Criterion 22: in snapshot mode the proof is the image's newest mirror
// snapshot and the demotion the request names: a non-primary snapshot in state
// demoted, fully copied, that is the copy of the named one, whatever the
// status says by then. rbd-mirror shows "remote image demoted" for seconds
// only (the lab relocates of 2026-11-14 stalled on it), so in snapshot mode the
// status never counts, and neither does a copied demotion that is not the
// named one: an earlier demotion the peer has since overtaken (a relocate
// aborted and restored, then a second relocate before the peer's next mirror
// snapshot arrived), or a third site's. The status is the proof in journal
// mode alone, and "remote image is not primary" never.
func TestTheDemotionIsProvenByTheCopyOfTheNamedDemotion(t *testing.T) {
	h := newHarness(t, nil)
	key := imageKey("replicapool", "", imageName(uuid1))
	demoted, nonPrimary := cephcontract.MirrorSnapshotNonPrimaryDemoted, cephcontract.MirrorSnapshotNonPrimary
	saysDemoted := mirrored(false, "up+unknown", "remote image demoted")
	unread := snapshotMode(saysDemoted)
	unread.MirrorSnapshotError = "rbd: snap list: ret=-110"
	journalUnread := saysDemoted
	journalUnread.MirrorSnapshotError = "rbd: snap list: ret=-110"
	journalWithSnapshot := withSnapshot(saysDemoted, demoted, true)
	journalWithSnapshot.Mode = cephcontract.MirrorModeJournal
	peerSaysPrimary := saysDemoted
	peerSaysPrimary.Peers = []cephcontract.MirrorPeerStatus{{MirrorUUID: peerMirrorUUID, State: "up+stopped", Description: "local image is primary"}}
	noMode := withSnapshot(saysDemoted, demoted, true)
	noMode.Mode = ""
	for _, tc := range []struct {
		name  string
		info  cephcontract.MirrorImageInfo
		named *wire.DemotionRef
		want  bool
	}{
		{"the named demotion copied, inside the window", withSnapshot(saysDemoted, demoted, true), named(), true},
		{"the named demotion copied, the status moved on", demotedCopy(), named(), true},
		{"the named demotion copied, both images non-primary", withSnapshot(mirrored(false, "up+unknown", "status not found"), demoted, true), named(), true},
		{"the named demotion copied, no status at all", withSnapshot(mirrored(false, "", ""), demoted, true), named(), true},
		{"the named demotion copied, the daemon is down", withSnapshot(mirrored(false, "down+stopped", "stopped"), demoted, true), named(), true},
		{"the named demotion copied, a stale replaying status", withSnapshot(mirrored(false, "up+replaying", "replaying"), demoted, true), named(), true},

		{"the copy of an earlier demotion the peer has overtaken", copyOf(saysDemoted, peerMirrorUUID, peerDemotionID-1), named(), false},
		{"the copy of a later snapshot than the one named", copyOf(saysDemoted, peerMirrorUUID, peerDemotionID+1), named(), false},
		{"the copied demotion of a third site", copyOf(saysDemoted, "0c0c0c0c-3333-4333-8333-333333333333", peerDemotionID), named(), false},
		{"a copied demotion that names no pool", copyOf(saysDemoted, "", peerDemotionID), named(), false},
		{"a copied demotion and no demotion named", withSnapshot(saysDemoted, demoted, true), nil, false},

		{"newest is a primary snapshot", withSnapshot(saysDemoted, cephcontract.MirrorSnapshotPrimary, true), named(), false},
		{"newest is this side's own demotion", withSnapshot(mirrored(false, "up+unknown", "remote image is not primary"), cephcontract.MirrorSnapshotPrimaryDemoted, true), named(), false},
		{"newest is non-primary, not demoted", withSnapshot(mirrored(false, "up+replaying", "replaying"), nonPrimary, true), named(), false},
		{"newest is non-primary, not demoted, whatever the status says", withSnapshot(saysDemoted, nonPrimary, true), named(), false},
		{"the demotion is still being copied", withSnapshot(mirrored(false, "up+replaying", "replaying"), demoted, false), named(), false},
		{"the demotion is not copied, whatever the status says", withSnapshot(mirrored(false, "up+stopped", "remote image demoted"), demoted, false), named(), false},
		{"a state this build does not know", withSnapshot(saysDemoted, cephcontract.MirrorSnapshotUnknown, true), named(), false},
		{"the image is primary", withSnapshot(mirrored(true, "up+stopped", "local image is primary"), demoted, true), named(), false},
		{"the image is not mirrored", withSnapshot(cephcontract.MirrorImageInfo{Exists: true}, demoted, true), named(), false},
		{"the image is gone", withSnapshot(cephcontract.MirrorImageInfo{}, demoted, true), named(), false},

		{"snapshot mode, no mirror snapshot yet, the status says demoted", snapshotMode(saysDemoted), named(), false},
		{"snapshot mode, the snapshot read failed, the status says demoted", unread, named(), false},
		{"a mode the read does not name", noMode, named(), false},

		{"journal mode, the status says demoted", saysDemoted, nil, true},
		{"journal mode, the status moved on", mirrored(false, "up+unknown", "remote image is not primary"), nil, false},
		{"journal mode, both images non-primary", mirrored(false, "up+unknown", "status not found"), nil, false},
		{"journal mode, the snapshot read failed, the status says demoted", journalUnread, nil, false},
		{"journal mode, a mirror snapshot that should not be there", journalWithSnapshot, named(), false},
		{"journal mode, the peer's status says primary", peerSaysPrimary, nil, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h.session.images[key] = tc.info
			claims := []wire.ClaimInput{{Name: "data", Recovery: recordFor("data", uuid1), Demotion: tc.named}}
			resp, res := h.do(request(wire.ActionImageState, wire.Input{Claims: claims}))
			h.requireOK(resp, res)
			require.Len(t, res.Images, 1)
			im := res.Images[0]
			require.Equal(t, tc.want, im.DemotionReceived)
			require.Equal(t, tc.want, demotionReceived(tc.info, tc.named), "the guard and the read share the one proof")
			require.Equal(t, tc.info.LocalDescription, im.LocalDescription)
			require.Equal(t, tc.info.Mode, im.MirrorMode)
			if tc.info.NewestMirrorSnapshot != nil && tc.info.Mirrored && !tc.info.Primary && im.MirrorMode == wire.MirrorModeSnapshot {
				require.NotNil(t, im.MirrorSnapshot, "the read carries the snapshot, so the run can check the copy for itself")
				require.Equal(t, tc.want, im.MirrorSnapshot.CopyOf(tc.named))
			}
			if tc.want || !tc.info.Exists || !tc.info.Mirrored || tc.info.Primary {
				require.Empty(t, im.DemotionDetail)
			} else {
				require.NotEmpty(t, im.DemotionDetail, "a copy that proves nothing says what the read showed")
			}
		})
	}
	t.Run("a name without a snapshot or a pool is no request", func(t *testing.T) {
		h.session.images[key] = withSnapshot(saysDemoted, demoted, true)
		for _, bad := range []*wire.DemotionRef{{MirrorUUID: peerMirrorUUID}, {SnapID: peerDemotionID}} {
			resp, res := h.do(request(wire.ActionImageState, wire.Input{Claims: []wire.ClaimInput{{Name: "data", Recovery: recordFor("data", uuid1), Demotion: bad}}}))
			h.requireRefused(resp, res, wire.CodeInvalidRequest)
			require.False(t, demotionReceived(h.session.images[key], bad))
		}
	})
	require.Empty(t, h.writes())
}

// Criterion 21: the side that gave the image up names its demotion: the read
// carries its pool's mirror UUID and its newest mirror snapshot, its own
// demotion, and never the placeholder librbd keeps on a primary snapshot.
func TestImageStateNamesTheSidesOwnDemotion(t *testing.T) {
	h := newHarness(t, nil)
	h.session.images[imageKey("replicapool", "", imageName(uuid1))] = withSnapshot(mirrored(false, "up+unknown", "remote image is not primary"), cephcontract.MirrorSnapshotPrimaryDemoted, true)
	resp, res := h.do(request(wire.ActionImageState, wire.Input{Claims: []wire.ClaimInput{{Name: "data", Recovery: recordFor("data", uuid1)}}}))
	h.requireOK(resp, res)
	im := res.Images[0]
	require.Equal(t, &wire.MirrorSnapshotState{ID: 42, State: wire.MirrorSnapshotPrimaryDemoted, Complete: true}, im.MirrorSnapshot)
	ref, ok := im.OwnDemotion()
	require.True(t, ok)
	require.Equal(t, wire.DemotionRef{MirrorUUID: ownMirrorUUID, SnapID: 42}, ref)
	require.False(t, im.DemotionReceived)

	// A copy carries what its snapshot is the copy of.
	h.session.images[imageKey("replicapool", "", imageName(uuid1))] = demotedCopy()
	_, res = h.do(request(wire.ActionImageState, wire.Input{Claims: []wire.ClaimInput{{Name: "data", Recovery: recordFor("data", uuid1), Demotion: named()}}}))
	require.Equal(t, &wire.MirrorSnapshotState{ID: 42, State: wire.MirrorSnapshotNonPrimaryDemoted, Complete: true, PrimaryMirrorUUID: peerMirrorUUID, PrimarySnapID: peerDemotionID}, res.Images[0].MirrorSnapshot)
	_, ok = res.Images[0].OwnDemotion()
	require.False(t, ok, "a copy names no demotion of its own")
}

func TestImageStateWithoutARecordReadsTheVolume(t *testing.T) {
	h := newHarness(t, []runtime.Object{boundClaim("data", "pvc-data"), rbdVolume("pvc-data", "data", uuid1)})
	h.session.images[imageKey("replicapool", "", imageName(uuid1))] = mirrored(true, "up+stopped", "local image is primary")
	resp, res := h.do(request(wire.ActionImageState, wire.Input{Claims: []wire.ClaimInput{{Name: "data"}}}))
	h.requireOK(resp, res)
	require.True(t, res.Images[0].Primary)
	require.Equal(t, imageName(uuid1), res.Images[0].Image)
}

// Audit 2026-11-19 A02: a claim that carries the UID the API saw is read against the live claim. A claim that was
// recreated, gone, or whose volume names no image is refused, never skipped: its clients would go unlisted.
func TestConsumersRefuseAClaimThatIsNotTheOneTheRequestNames(t *testing.T) {
	noImage := rbdVolume("pvc-data", "data", uuid1)
	delete(noImage.Spec.CSI.VolumeAttributes, "imageName")
	cases := []struct {
		name   string
		objs   []runtime.Object
		claims []wire.ClaimInput
		code   string
	}{
		{"recreated claim", []runtime.Object{boundClaim("data", "pvc-data"), rbdVolume("pvc-data", "data", uuid1)},
			[]wire.ClaimInput{{Name: "data", ClaimUID: "old"}}, wire.CodeUIDMismatch},
		{"claim gone", nil, []wire.ClaimInput{{Name: "data", ClaimUID: "claim-uid-data"}}, wire.CodeUIDMismatch},
		{"volume without an image", []runtime.Object{boundClaim("data", "pvc-data"), noImage},
			[]wire.ClaimInput{{Name: "data", ClaimUID: "claim-uid-data"}}, wire.CodeClaimConflict},
		{"mixed group, one claim replaced", []runtime.Object{boundClaim("data", "pvc-data"), rbdVolume("pvc-data", "data", uuid1),
			boundClaim("logs", "pvc-logs"), rbdVolume("pvc-logs", "logs", uuid1)},
			[]wire.ClaimInput{{Name: "data", ClaimUID: "claim-uid-data"}, {Name: "logs", ClaimUID: "old"}}, wire.CodeUIDMismatch},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t, tc.objs)
			resp, res := h.do(request(wire.ActionConsumers, wire.Input{Claims: tc.claims}))
			h.requireRefused(resp, res, tc.code)
		})
	}
	t.Run("the live claim with its UID is read", func(t *testing.T) {
		h := newHarness(t, []runtime.Object{boundClaim("data", "pvc-data"), rbdVolume("pvc-data", "data", uuid1)})
		resp, res := h.do(request(wire.ActionConsumers, wire.Input{Claims: []wire.ClaimInput{{Name: "data", ClaimUID: "claim-uid-data"}}}))
		h.requireOK(resp, res)
	})
}
