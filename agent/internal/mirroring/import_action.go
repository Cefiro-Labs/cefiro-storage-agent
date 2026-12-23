package mirroring

import (
	"context"
	"errors"
	"slices"
	"time"

	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/mirroring"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/cephcontract"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// importToken opens the sealed token, creates the peer Secret and declares it
// on the destination pool (criteria 24 and 25). A tx-only peer with no client
// of the source's site goes right before the pool patch (D14): Ceph keeps such
// a peer tx-only when Rook imports onto it, and the pool would never pull.
func (e *Executor) importToken(ctx context.Context, req *v1.MirrorPeeringRequest) *v1.MirrorPeeringResponse {
	action, id, pool, ns := mirroring.ActionImport, req.GetPairingId(), req.GetPool(), req.GetNamespace()
	if !validPairingID(id) {
		return refuse(action, id, mirroring.CodeInvalidRequest, "pairing_id must be a lower-case UUID")
	}
	// The key is forgotten whatever follows (criterion 24): it is taken before
	// anything else is checked.
	key, ok := e.takeKey(id)
	if !ok {
		return refuse(action, id, mirroring.CodePairingExpired, "The pairing expired or this agent restarted; start the pairing again")
	}
	if msg := commonRefusal(req); msg != "" {
		return refuse(action, id, mirroring.CodeInvalidRequest, msg)
	}
	switch {
	case req.GetExpectedFsid() != req.GetDestinationFsid():
		return refuse(action, id, mirroring.CodeInvalidRequest, "import runs on the destination: expected_fsid must be destination_fsid")
	case req.GetDestinationFsid() == req.GetSourceFsid():
		return refuse(action, id, mirroring.CodeSameCluster, "The source and the destination are the same cluster")
	case req.GetPoolUid() == "":
		return refuse(action, id, mirroring.CodeInvalidRequest, "pool_uid is required")
	case len(req.GetSealedToken()) == 0:
		return refuse(action, id, mirroring.CodeInvalidRequest, "sealed_token is required")
	}
	e.writes.Lock()
	defer e.writes.Unlock()

	session, refusal := e.checkLiveFSID(ctx, req)
	if refusal != nil {
		return refusal
	}
	defer func() { _ = session.Close(ctx) }()

	token, err := key.Open(mirroring.Binding{PairingID: id, SourceFSID: req.GetSourceFsid(), DestinationFSID: req.GetDestinationFsid(), Pool: pool}, req.GetSealedToken())
	if err != nil {
		return refuse(action, id, mirroring.CodeSealInvalid, "The sealed token does not open under this pairing")
	}
	defer wipe(token)
	fsid, err := mirroring.TokenFSID(token)
	switch {
	case err != nil || fsid != req.GetSourceFsid():
		return refuse(action, id, mirroring.CodeTokenFSID, "The token is not the source cluster's")
	case fsid == req.GetDestinationFsid():
		return refuse(action, id, mirroring.CodeSameCluster, "The token is this cluster's own")
	}

	p, refusal := e.livePool(ctx, req)
	if refusal != nil {
		return refusal
	}
	name := mirroring.SecretName(req.GetSourceFsid(), pool)
	if slices.Contains(p.SecretNames, name) {
		return refuse(action, id, mirroring.CodeInvalidRequest, "The pool already references this peer Secret")
	}
	stale, err := txOnlyPeers(ctx, session, p.CephName, req.GetSourceFsid())
	if err != nil {
		return refuse(action, id, mirroring.CodeNotConfigured, "Cannot read the pool's Ceph peers; nothing was changed")
	}

	res := mirroring.PeeringResult{Action: action, PairingID: id, SecretName: name}
	created, err := e.kube.CoreV1().Secrets(ns).Create(ctx, peerSecret(ns, name, p, req, token), metav1.CreateOptions{FieldManager: fieldManager})
	if err != nil {
		// The agent never reads a Secret (its Role grants create and delete
		// only): one of this name that the pool does not declare is left to
		// the operator, named, and nothing is written (criterion 25).
		if apierrors.IsAlreadyExists(err) {
			return refuse(action, id, mirroring.CodeSecretExists, "A Secret named "+name+" already exists in "+ns+" and the pool does not declare it; delete it, then pair again")
		}
		if refusedByServer(err) {
			return refuse(action, id, mirroring.CodeInvalidRequest, "The peer Secret was refused: "+reason(err))
		}
		// It may exist: the next import of this pool and source names it.
		return failed(res, "The outcome of creating the peer Secret is unknown")
	}
	res.SecretUID = string(created.UID)
	removed, err := removePeers(ctx, session, p.CephName, stale)
	if len(removed) > 0 {
		// The removal is a Ceph write that leaves no other trace (criterion 24): name it, also when a later one failed.
		e.log.Info("mirror peering: removed tx-only peer", "pairing_id", id, "pool", p.CephName, "peers", removed)
	}
	if err != nil {
		return e.undoSecret(ctx, ns, res, "A peer of the source that does not pull (tx-only) could not be removed, so the pool was not patched")
	}

	err = e.patchLivePool(ctx, ns, p, func(p poolState) ([]byte, error) {
		switch {
		case !p.MirroringEnabled:
			return nil, errors.New("mirroring was turned off on the pool")
		case slices.Contains(p.SecretNames, name):
			return nil, errors.New("the pool now references a Secret of this name")
		}
		return addPeerPatch(p, name, req.GetSourceFsid(), res.SecretUID)
	})
	switch {
	case err == nil:
		res.Applied = true
		e.log.Info("mirror peering: imported", "pairing_id", id, "secret", name)
		return outcome(res, "", false)
	case notApplied(err):
		return e.undoSecret(ctx, ns, res, "The pool patch was refused: "+reason(err))
	}
	// The patch may have been applied: the Secret stays, and the stored pool's
	// annotation settles it (criterion 28).
	return failed(res, "The outcome of patching the pool is unknown")
}

// txOnlyPeers are the UUIDs of the pool's tx-only peers with no client whose
// site is the source's (D14): the registration the source's rbd-mirror made
// while it pulled from this pool, which an import would leave tx-only. A peer
// that pulls, a peer with a client and a peer of another site are never
// listed. A pool Ceph does not know has none.
func txOnlyPeers(ctx context.Context, session cephcontract.MirrorPeeringSession, pool, sourceFSID string) ([]string, error) {
	peers, err := session.Peers(ctx, pool)
	if cephcontract.IsNotFound(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var out []string
	for _, peer := range peers {
		if peer.SiteName == sourceFSID && peer.Direction == peerTxOnly && peer.ClientName == "" {
			out = append(out, peer.UUID)
		}
	}
	return out, nil
}

// removePeers removes the peers of the pool by UUID and answers the ones it
// removed, a failure's earlier ones included; one already gone is success and
// is not listed.
func removePeers(ctx context.Context, session cephcontract.MirrorPeeringSession, pool string, uuids []string) (removed []string, err error) {
	for _, uuid := range uuids {
		err := session.RemovePeer(ctx, pool, uuid)
		switch {
		case err == nil:
			removed = append(removed, uuid)
		case !cephcontract.IsNotFound(err):
			return removed, err
		}
	}
	return removed, nil
}

// undoTimeout bounds the delete of undoSecret.
const undoTimeout = 10 * time.Second

// undoSecret deletes the Secret this import created after its pool patch was
// refused (criterion 25): not applied, or uncertain when the delete fails.
// The command's own deadline may be what stopped the import, so the delete
// has its own: a Secret left behind refuses the next pairing.
func (e *Executor) undoSecret(ctx context.Context, ns string, res mirroring.PeeringResult, message string) *v1.MirrorPeeringResponse {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), undoTimeout)
	defer cancel()
	if err := e.deleteSecretByUID(ctx, ns, res.SecretName, res.SecretUID); err != nil {
		res.LeftSecret = res.SecretName
		return failed(res, message+"; the peer Secret could not be deleted")
	}
	res.SecretName, res.SecretUID = "", ""
	return failed(res, message)
}

// livePool reads the destination pool and checks its UID and mirroring.
func (e *Executor) livePool(ctx context.Context, req *v1.MirrorPeeringRequest) (poolState, *v1.MirrorPeeringResponse) {
	action, id := req.GetAction(), req.GetPairingId()
	p, err := e.getPool(ctx, req.GetNamespace(), req.GetPool())
	switch {
	case apierrors.IsNotFound(err):
		return p, refuse(action, id, mirroring.CodePoolNotFound, "The pool does not exist on the destination cluster")
	case err != nil:
		return p, refuse(action, id, mirroring.CodePoolNotFound, "Cannot read the destination pool")
	case p.UID != req.GetPoolUid():
		return p, refuse(action, id, mirroring.CodePoolUIDMismatch, "The destination pool is not the one that was reviewed")
	case action == mirroring.ActionImport && !p.MirroringEnabled:
		return p, refuse(action, id, mirroring.CodeMirroringDisabled, "Mirroring is not enabled on the destination pool")
	}
	return p, nil
}

// reason is an API server's refusal in a few words, never the request body.
func reason(err error) string {
	var stopped *unpatchedError
	if errors.As(err, &stopped) {
		return stopped.why
	}
	var status apierrors.APIStatus
	if errors.As(err, &status) {
		return string(status.Status().Reason)
	}
	return "error"
}
