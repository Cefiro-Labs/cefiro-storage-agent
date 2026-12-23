package mirroring

import (
	"context"
	"net/http"
	"strconv"
	"testing"
	"unicode/utf8"

	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/mirroring"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/cephcontract"

	"github.com/stretchr/testify/require"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/kubernetes"
	corev1client "k8s.io/client-go/kubernetes/typed/core/v1"
	ktesting "k8s.io/client-go/testing"
)

// racePoolPatch refuses the next n patches of the pool as the API server
// refuses a failed JSON patch test, after another writer changed the pool.
func racePoolPatch(h *harness, n int, change func(*unstructured.Unstructured)) *int {
	sent := 0
	h.dyn.PrependReactor("patch", "cephblockpools", func(ktesting.Action) (bool, runtime.Object, error) {
		sent++
		if sent > n {
			return false, nil, nil
		}
		obj, err := h.dyn.Tracker().Get(poolGVR, ns, poolName)
		require.NoError(h.t, err)
		live := obj.(*unstructured.Unstructured).DeepCopy()
		live.SetResourceVersion(strconv.Itoa(100 + sent))
		change(live)
		require.NoError(h.t, h.dyn.Tracker().Update(poolGVR, live, ns))
		return true, nil, apierrors.NewGenericServerResponse(http.StatusUnprocessableEntity, "", schema.GroupResource{}, "", "testing value /metadata/resourceVersion failed: test failed", 0, false)
	})
	return &sent
}

func statusWrite(o *unstructured.Unstructured) {
	_ = unstructured.SetNestedField(o.Object, "Ready", "status", "phase")
}

// Criterion 51: Rook writes the pool's status about once a minute, which
// changes its resource version and nothing the pairing depends on.
func TestAPoolPatchRacedByAStatusWriteIsMadeAgain(t *testing.T) {
	t.Run("import", func(t *testing.T) {
		h := newHarness(t, dstFSID, newPool())
		sent := racePoolPatch(h, 1, statusWrite)
		res, resp := h.importOK()
		require.Empty(t, resp.GetError())
		require.True(t, res.Applied)
		require.Equal(t, 2, *sent)
		require.Empty(t, h.deletes(), "the Secret stays")
		names, _, err := nestedStrings(h.pool(), "spec", "mirroring", "peers", "secretNames")
		require.NoError(t, err)
		require.Equal(t, []string{peerSecretName()}, names)
	})
	t.Run("import, at most three attempts", func(t *testing.T) {
		h := newHarness(t, dstFSID, newPool())
		sent := racePoolPatch(h, 10, statusWrite)
		res, resp := h.importOK()
		require.NotEmpty(t, resp.GetError())
		require.False(t, res.Applied)
		require.Equal(t, poolPatchAttempts, *sent)
		require.Nil(t, h.secret(peerSecretName()), "a refused patch deletes the Secret")
	})
	t.Run("import, mirroring turned off meanwhile", func(t *testing.T) {
		h := newHarness(t, dstFSID, newPool())
		sent := racePoolPatch(h, 1, func(o *unstructured.Unstructured) {
			require.NoError(t, unstructured.SetNestedField(o.Object, false, "spec", "mirroring", "enabled"))
		})
		res, resp := h.importOK()
		require.Contains(t, resp.GetError(), "mirroring was turned off")
		require.False(t, res.Applied)
		require.Equal(t, 1, *sent)
		require.Nil(t, h.secret(peerSecretName()))
	})
	t.Run("import, another pool of the name meanwhile", func(t *testing.T) {
		h := newHarness(t, dstFSID, newPool())
		sent := racePoolPatch(h, 1, func(o *unstructured.Unstructured) { o.SetUID("another-pool") })
		res, resp := h.importOK()
		require.NotEmpty(t, resp.GetError())
		require.False(t, res.Applied)
		require.Equal(t, 1, *sent, "the patch was for the pool the pairing read")
		require.Nil(t, h.secret(peerSecretName()))
	})
	t.Run("import, the pool's deletion asked for meanwhile", func(t *testing.T) {
		h := newHarness(t, dstFSID, newPool())
		sent := racePoolPatch(h, 1, func(o *unstructured.Unstructured) {
			asked := metav1.Now()
			o.SetDeletionTimestamp(&asked)
		})
		res, resp := h.importOK()
		require.NotEmpty(t, resp.GetError())
		require.False(t, res.Applied)
		require.Equal(t, 1, *sent, "no peer is added to a pool that is going")
		require.Nil(t, h.secret(peerSecretName()))
	})
}

// endedKube sends no Secret delete on a context that ended, as the API client
// does and the fake one does not.
type endedKube struct{ kubernetes.Interface }

func (k endedKube) CoreV1() corev1client.CoreV1Interface { return endedCore{k.Interface.CoreV1()} }

type endedCore struct{ corev1client.CoreV1Interface }

func (c endedCore) Secrets(namespace string) corev1client.SecretInterface {
	return endedSecrets{c.CoreV1Interface.Secrets(namespace)}
}

type endedSecrets struct{ corev1client.SecretInterface }

func (s endedSecrets) Delete(ctx context.Context, name string, opts metav1.DeleteOptions) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return s.SecretInterface.Delete(ctx, name, opts)
}

// The unpairing's patches are made again the same way, and never for a pool whose
// record of the pairing changed meanwhile.
func TestAnUnpairingRacedByAStatusWriteFinishes(t *testing.T) {
	h := pairedHarness(t)
	sent := racePoolPatch(h, 1, statusWrite)
	resp := h.exec.Execute(context.Background(), removeRequest())
	require.Empty(t, resp.GetError())
	require.Equal(t, 3, *sent, "the name's patch twice, the annotation's once")
	require.NotContains(t, h.pool().GetAnnotations(), mirroring.PeerAnnotation(srcFSID))

	h = pairedHarness(t)
	sent = racePoolPatch(h, 1, func(o *unstructured.Unstructured) {
		annotations := o.GetAnnotations()
		annotations[mirroring.PeerAnnotation(srcFSID)] = mirroring.AnnotationValue(peerSecretName(), "another-uid")
		o.SetAnnotations(annotations)
	})
	resp = h.exec.Execute(context.Background(), removeRequest())
	require.Contains(t, resp.GetError(), "annotation for this source changed")
	require.Equal(t, 1, *sent)
	require.Empty(t, h.deletes())
}

// Criterion 25: what stopped the import may be the command's own deadline, and
// the Secret it created goes all the same.
func TestTheSecretIsDeletedWhenTheCommandsTimeIsWhatRanOut(t *testing.T) {
	h := newHarness(t, dstFSID, newPool())
	h.exec.kube = endedKube{h.kube}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	h.session.peers = []cephcontract.MirrorPeer{{UUID: "tx", SiteName: srcFSID, Direction: "tx-only"}}
	h.session.removeErr = context.DeadlineExceeded
	h.session.onRemove = cancel
	resp := h.exec.Execute(ctx, h.importRequest(sealedFor(t, h.prepared(), fakeToken(srcFSID))))
	require.NotEmpty(t, resp.GetError())
	require.Error(t, ctx.Err())
	require.Empty(t, result(t, resp).LeftSecret)
	require.Nil(t, h.secret(peerSecretName()))
}

// A protobuf string must be valid UTF-8, or the answer cannot be sent.
func TestTruncateNeverSplitsACharacter(t *testing.T) {
	for n := range 8 {
		got := truncate("a\u00f1\u20ac\U0001F600z", n)
		require.True(t, utf8.ValidString(got), "%d: %q", n, got)
		require.LessOrEqual(t, len(got), n)
	}
	require.Equal(t, "ab", truncate("ab", 2))
}
