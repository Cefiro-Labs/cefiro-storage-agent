package mirroring

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"time"

	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/mirroring"

	"github.com/stretchr/testify/require"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	kubefake "k8s.io/client-go/kubernetes/fake"
	ktesting "k8s.io/client-go/testing"

	corev1 "k8s.io/api/core/v1"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/cephcontract"
)

const (
	srcFSID   = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"
	dstFSID   = "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb"
	otherFSID = "cccccccc-cccc-4ccc-8ccc-cccccccccccc"
	pairing   = "4f6c2d7e-8a31-4d0b-9c55-0a7d3a1e2b10"
	ns        = "rook-ceph"
	poolName  = "replicapool"
	poolUID   = "pool-uid-1"
)

// fakeToken is a bootstrap token of a cluster, as Ceph encodes it.
func fakeToken(fsid string) []byte {
	raw, _ := json.Marshal(map[string]string{"fsid": fsid, "client_id": "rbd-mirror-peer", "key": "AQBsecretkeyAAAA==", "mon_host": "10.0.0.1:6789"})
	return []byte(base64.StdEncoding.EncodeToString(raw))
}

// fakeSession is one Ceph connection.
type fakeSession struct {
	mu          sync.Mutex
	fsid        string
	enabled     bool
	poolMissing bool
	token       []byte
	tokenErr    error
	peers       []cephcontract.MirrorPeer
	peersErr    error
	removeErr   error
	onRemove    func()
	tokensMade  int
	removed     []string
	closed      int
}

func (s *fakeSession) FSID(context.Context) (string, error) { return s.fsid, nil }
func (s *fakeSession) PoolMirroring(context.Context, string) (bool, error) {
	if s.poolMissing {
		return false, cephErrno(-2)
	}
	return s.enabled, nil
}
func (s *fakeSession) BootstrapToken(context.Context, string) ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.tokensMade++
	return append([]byte(nil), s.token...), s.tokenErr
}
func (s *fakeSession) SiteName(context.Context) (string, error) { return s.fsid, nil }
func (s *fakeSession) Peers(context.Context, string) ([]cephcontract.MirrorPeer, error) {
	return s.peers, s.peersErr
}
func (s *fakeSession) RemovePeer(_ context.Context, _ string, uuid string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.onRemove != nil {
		s.onRemove()
	}
	if s.removeErr != nil {
		return s.removeErr
	}
	s.removed = append(s.removed, uuid)
	return nil
}
func (s *fakeSession) Close(context.Context) error { s.closed++; return nil }

type cephErrno int

func (e cephErrno) Error() string  { return "ceph error" }
func (e cephErrno) ErrorCode() int { return int(e) }

type fakeCeph struct {
	session *fakeSession
	openErr error
	opens   int
}

func (f *fakeCeph) OpenMirrorPeering(context.Context, string) (cephcontract.MirrorPeeringSession, error) {
	f.opens++
	if f.openErr != nil {
		return nil, f.openErr
	}
	return f.session, nil
}

// harness is an executor over fake Kubernetes clients and a fake cluster.
type harness struct {
	t       *testing.T
	exec    *Executor
	kube    *kubefake.Clientset
	dyn     *dynamicfake.FakeDynamicClient
	ceph    *fakeCeph
	session *fakeSession
	now     time.Time
	secrets int
}

func newPool(mods ...func(map[string]any)) *unstructured.Unstructured {
	obj := map[string]any{
		"apiVersion": poolAPIVersion, "kind": poolKind,
		"metadata": map[string]any{"name": poolName, "namespace": ns, "uid": poolUID, "resourceVersion": "7",
			"annotations": map[string]any{"keep": "me"}},
		"spec": map[string]any{
			"failureDomain": "host",
			"mirroring":     map[string]any{"enabled": true, "mode": "image"},
		},
	}
	for _, m := range mods {
		m(obj)
	}
	return &unstructured.Unstructured{Object: obj}
}

func newHarness(t *testing.T, fsid string, pool *unstructured.Unstructured, kubeObjs ...runtime.Object) *harness {
	t.Helper()
	h := &harness{t: t, now: time.Date(2026, 11, 6, 12, 0, 0, 0, time.UTC)}
	h.session = &fakeSession{fsid: fsid, enabled: true, token: fakeToken(fsid)}
	h.ceph = &fakeCeph{session: h.session}
	h.kube = kubefake.NewSimpleClientset(kubeObjs...)
	// The API server gives every Secret a UID.
	h.kube.PrependReactor("create", "secrets", func(a ktesting.Action) (bool, runtime.Object, error) {
		h.secrets++
		a.(ktesting.CreateAction).GetObject().(*corev1.Secret).UID = types.UID("secret-uid-" + string(rune('0'+h.secrets)))
		return false, nil, nil
	})
	var objs []runtime.Object
	if pool != nil {
		objs = append(objs, pool)
	}
	h.dyn = dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
		map[schema.GroupVersionResource]string{poolGVR: "CephBlockPoolList"}, objs...)
	h.exec = New(h.kube, h.dyn, h.ceph, Config{Now: func() time.Time { return h.now }})
	return h
}

func (h *harness) pool() *unstructured.Unstructured {
	h.t.Helper()
	obj, err := h.dyn.Resource(poolGVR).Namespace(ns).Get(context.Background(), poolName, metav1.GetOptions{})
	require.NoError(h.t, err)
	return obj
}

func (h *harness) secret(name string) *corev1.Secret {
	h.t.Helper()
	s, err := h.kube.CoreV1().Secrets(ns).Get(context.Background(), name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil
	}
	require.NoError(h.t, err)
	return s
}

// actions of a verb on a resource, over both clients.
func (h *harness) writes() []string {
	var out []string
	for _, a := range append(h.kube.Actions(), h.dyn.Actions()...) {
		switch a.GetVerb() {
		case "create", "update", "patch", "delete", "delete-collection":
			out = append(out, a.GetVerb()+" "+a.GetResource().Resource)
		}
	}
	return out
}

func (h *harness) deletes() []ktesting.DeleteAction {
	var out []ktesting.DeleteAction
	for _, a := range h.kube.Actions() {
		if d, ok := a.(ktesting.DeleteAction); ok {
			out = append(out, d)
		}
	}
	return out
}

func result(t *testing.T, resp *v1.MirrorPeeringResponse) mirroring.PeeringResult {
	t.Helper()
	var r mirroring.PeeringResult
	require.NoError(t, json.Unmarshal([]byte(resp.GetJsonOutput()), &r))
	return r
}

// prepared runs prepare and returns the pairing's public half.
func (h *harness) prepared() []byte {
	h.t.Helper()
	resp := h.exec.Execute(context.Background(), &v1.MirrorPeeringRequest{Action: mirroring.ActionPrepare, Namespace: ns, PairingId: pairing})
	require.Empty(h.t, resp.GetError())
	require.Len(h.t, resp.GetPublicKey(), 32)
	return resp.GetPublicKey()
}

func binding() mirroring.Binding {
	return mirroring.Binding{PairingID: pairing, SourceFSID: srcFSID, DestinationFSID: dstFSID, Pool: poolName}
}

func (h *harness) importRequest(sealed []byte) *v1.MirrorPeeringRequest {
	return &v1.MirrorPeeringRequest{Action: mirroring.ActionImport, Namespace: ns, ClusterName: "c", Pool: poolName, PairingId: pairing,
		ExpectedFsid: dstFSID, SourceFsid: srcFSID, DestinationFsid: dstFSID, PoolUid: poolUID, SealedToken: sealed}
}

// sealedFor seals a token of the source to the pairing's public half.
func sealedFor(t *testing.T, pub []byte, token []byte) []byte {
	t.Helper()
	sealed, err := mirroring.Seal(pub, binding(), token)
	require.NoError(t, err)
	return sealed
}

func (h *harness) importOK() (mirroring.PeeringResult, *v1.MirrorPeeringResponse) {
	h.t.Helper()
	pub := h.prepared()
	resp := h.exec.Execute(context.Background(), h.importRequest(sealedFor(h.t, pub, fakeToken(srcFSID))))
	return result(h.t, resp), resp
}

var errTimeout = errors.New("connection reset")

// pendingPairings is how many keys are held (tests).
func (e *Executor) pendingPairings() int {
	e.keysMu.Lock()
	defer e.keysMu.Unlock()
	return len(e.keys)
}
