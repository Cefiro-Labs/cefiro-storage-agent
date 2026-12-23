package mirroring

import (
	"context"
	"errors"

	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/mirroring"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/cephcontract"
)

const (
	peerClientName = "client.rbd-mirror-peer"
	// peerTxOnly is the direction of the peer Ceph's rbd-mirror registers on a
	// pool it pulls from and that lists no peer of its site: it has no client
	// name (D14).
	peerTxOnly = mirroring.DirectionTxOnly
)

// remove takes a pairing off the destination (criterion 30): the Secret's
// name out of the pool's spec (so Rook stops declaring the peer), the Secret by
// the UID Cefiro's annotation recorded, the Ceph peer, and Cefiro's annotation
// last, so a remove that stops half way is sent again and resumes. A peer or a
// Secret already gone is success; no other Secret and no other peer is touched,
// and no image is.
func (e *Executor) remove(ctx context.Context, req *v1.MirrorPeeringRequest) *v1.MirrorPeeringResponse {
	action, id, pool, ns := mirroring.ActionRemove, req.GetPairingId(), req.GetPool(), req.GetNamespace()
	if msg := commonRefusal(req); msg != "" {
		return refuse(action, id, mirroring.CodeInvalidRequest, msg)
	}
	switch {
	case req.GetExpectedFsid() == req.GetSourceFsid():
		return refuse(action, id, mirroring.CodeSameCluster, "The source and the destination are the same cluster")
	case req.GetPoolUid() == "" || (req.GetSecretUid() == "" && !req.GetRemoveReversePeer()):
		return refuse(action, id, mirroring.CodeInvalidRequest, "pool_uid and secret_uid are required")
	case req.GetSecretUid() == "":
		return e.clearRegistration(ctx, req)
	}
	e.writes.Lock()
	defer e.writes.Unlock()

	session, refusal := e.checkLiveFSID(ctx, req)
	if refusal != nil {
		return refusal
	}
	defer func() { _ = session.Close(ctx) }()
	p, refusal := e.livePool(ctx, req)
	if refusal != nil {
		return refusal
	}
	name := mirroring.SecretName(req.GetSourceFsid(), pool)
	// Only what Cefiro paired is removed (criteria 29 and 30): the pool's own
	// annotation must record this Secret and this UID.
	recorded, ok := p.Annotations[mirroring.PeerAnnotation(req.GetSourceFsid())]
	if !ok {
		return refuse(action, id, mirroring.CodeSecretMismatch, "The pool has no Cefiro pairing with this source")
	}
	recordedName, recordedUID, err := mirroring.ParseAnnotationValue(recorded)
	if err != nil || recordedName != name || recordedUID != req.GetSecretUid() {
		return refuse(action, id, mirroring.CodeSecretMismatch, "The pool's annotation does not record the Secret the request names")
	}

	res := mirroring.PeeringResult{Action: action, PairingID: id, SecretName: name, SecretUID: req.GetSecretUid()}
	// 1. Rook stops declaring the peer.
	changed := errors.New("the pool's Cefiro annotation for this source changed")
	if response := e.patchOrFail(ctx, ns, p, res, func(p poolState) ([]byte, error) {
		if p.Annotations[mirroring.PeerAnnotation(req.GetSourceFsid())] != recorded {
			return nil, changed
		}
		return removeSecretNamePatch(p, name)
	}); response != nil {
		return response
	}
	res.Applied = true // the pool no longer declares the peer
	// 2. The Secret Cefiro created, by the UID the annotation recorded.
	if err := e.deleteSecretByUID(ctx, ns, name, req.GetSecretUid()); err != nil {
		res.LeftSecret = name
		return failed(res, "The pool no longer declares the peer, but its Secret could not be deleted; send the unpairing again")
	}
	// 3. Ceph's peer.
	removed, err := removeCephPeer(ctx, session, p.CephName, req.GetSourceFsid(), req.GetRemoveReversePeer())
	if err != nil {
		return failed(res, "The pool no longer declares the peer, but Ceph's peer could not be removed; send the unpairing again")
	}
	res.PeerRemoved = removed
	// 4. Cefiro's record goes last, so every earlier stop can be resumed.
	p, refusal = e.livePool(ctx, req)
	if refusal != nil {
		return failed(res, "The peer is removed, but the pool could not be read again to drop Cefiro's annotation; send the unpairing again")
	}
	if response := e.patchOrFail(ctx, ns, p, res, func(p poolState) ([]byte, error) {
		if now, ok := p.Annotations[mirroring.PeerAnnotation(req.GetSourceFsid())]; ok && now != recorded {
			return nil, changed
		}
		return removeAnnotationPatch(p, req.GetSourceFsid())
	}); response != nil {
		return response
	}
	e.log.Info("mirror peering: removed", "pairing_id", id, "secret", name)
	return outcome(res, "", false)
}

// patchOrFail sends one of remove's pool patches; nil when it was applied or
// there was nothing to change.
func (e *Executor) patchOrFail(ctx context.Context, ns string, p poolState, res mirroring.PeeringResult, build func(poolState) ([]byte, error)) *v1.MirrorPeeringResponse {
	err := e.patchLivePool(ctx, ns, p, build)
	switch {
	case err == nil:
		return nil
	case notApplied(err):
		return outcome(res, "The pool patch was refused: "+reason(err), !res.PeerRemoved && res.LeftSecret == "")
	default:
		return failed(res, "The outcome of patching the pool is unknown; send the unpairing again")
	}
}

// removeCephPeer removes the peer sites of the pool named after the source that
// this cluster reads from with the rbd-mirror client. With withReverse, which
// the API sets on every unpair since D14 (an older API set it only when no
// pairing of the source reading from this cluster was recorded), it also
// removes the source's tx-only peer: the registration the source's rbd-mirror
// makes while it pulls from this pool, which it makes again within one refresh
// if it still does, and which left behind blocks the pool's deletion. Only a
// tx-only peer with no client goes: that is the registration. Without
// withReverse, a tx-only peer stays. A peer of another site, and a peer of the
// source's that someone made with another client (tx-only included), always
// stay. A pool or a peer already gone is success.
func removeCephPeer(ctx context.Context, session cephcontract.MirrorPeeringSession, pool, sourceFSID string, withReverse bool) (bool, error) {
	peers, err := session.Peers(ctx, pool)
	if cephcontract.IsNotFound(err) {
		return true, nil
	}
	if err != nil {
		return false, err
	}
	for _, peer := range peers {
		ours := peer.ClientName == peerClientName
		registration := withReverse && peer.Direction == peerTxOnly && peer.ClientName == ""
		if peer.SiteName != sourceFSID || (!ours && !registration) {
			continue
		}
		if err := session.RemovePeer(ctx, pool, peer.UUID); err != nil && !cephcontract.IsNotFound(err) {
			return false, err
		}
	}
	return true, nil
}

// clearRegistration removes the tx-only registration a pool lists for a source that no longer pulls from it, and
// nothing else: the request is a remove with no secret_uid and remove_reverse_peer set (docs/specs/mirroring.md,
// criterion 49). It is the pool unpaired first of two pools that pulled from each other, whose other side's rbd-mirror
// registered the peer after the unpair and which the later unpair never reaches. It refuses a pool that records a
// Cefiro pairing with the source (that one is unpaired, not cleared), and removes only a tx-only peer with no client
// of the source's site. An agent that predates it refuses the request as invalid, which changes nothing.
func (e *Executor) clearRegistration(ctx context.Context, req *v1.MirrorPeeringRequest) *v1.MirrorPeeringResponse {
	action, id := mirroring.ActionRemove, req.GetPairingId()
	e.writes.Lock()
	defer e.writes.Unlock()
	session, refusal := e.checkLiveFSID(ctx, req)
	if refusal != nil {
		return refusal
	}
	defer func() { _ = session.Close(ctx) }()
	p, refusal := e.livePool(ctx, req)
	if refusal != nil {
		return refusal
	}
	if _, recorded := p.Annotations[mirroring.PeerAnnotation(req.GetSourceFsid())]; recorded {
		return refuse(action, id, mirroring.CodeSecretMismatch, "The pool records a Cefiro pairing with this source; unpair it instead of clearing a registration")
	}
	stale, err := txOnlyPeers(ctx, session, p.CephName, req.GetSourceFsid())
	if err != nil {
		return failed(mirroring.PeeringResult{Action: action, PairingID: id}, "The pool's peers could not be read; send the request again")
	}
	if _, err := removePeers(ctx, session, p.CephName, stale); err != nil {
		return failed(mirroring.PeeringResult{Action: action, PairingID: id}, "Ceph's tx-only peer could not be removed; send the request again")
	}
	e.log.Info("mirror peering: tx-only registration cleared", "pairing_id", id)
	return outcome(mirroring.PeeringResult{Action: action, PairingID: id, PeerRemoved: true}, "", false)
}
