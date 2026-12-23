package mirroring

import (
	"context"
	"encoding/json"
	"log/slog"
	"strings"
	"sync"
	"time"

	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/mirroring"

	"github.com/google/uuid"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/cephcontract"
)

// Ceph opens the connection of one peering action to the namespace's cluster:
// the Ceph admin executor in the agent.
type Ceph interface {
	OpenMirrorPeering(ctx context.Context, namespace string) (cephcontract.MirrorPeeringSession, error)
}

// Config is the executor's configuration.
type Config struct {
	// Logger receives one line per step with the pairing ID, never a token, a
	// seal, a key or a Secret's data. Nil discards.
	Logger *slog.Logger
	// Now and NewKey are the clock and the key generator; nil is time.Now and
	// mirroring.NewRecipientKey.
	Now    func() time.Time
	NewKey func() (*mirroring.RecipientKey, error)
}

// Executor runs mirror_peering_request actions. The private halves of the
// pairings' keys live only in its memory.
type Executor struct {
	kube    kubernetes.Interface
	dynamic dynamic.Interface
	ceph    Ceph
	log     *slog.Logger
	now     func() time.Time
	newKey  func() (*mirroring.RecipientKey, error)

	keysMu sync.Mutex
	keys   map[string]pendingKey

	// writes serializes import and remove: one Kubernetes mutation at a time.
	writes sync.Mutex
}

type pendingKey struct {
	key     *mirroring.RecipientKey
	expires time.Time
}

// New returns an executor.
func New(kube kubernetes.Interface, dyn dynamic.Interface, ceph Ceph, config Config) *Executor {
	e := &Executor{kube: kube, dynamic: dyn, ceph: ceph, log: config.Logger, now: config.Now, newKey: config.NewKey, keys: map[string]pendingKey{}}
	if e.log == nil {
		e.log = slog.New(slog.DiscardHandler)
	}
	if e.now == nil {
		e.now = time.Now
	}
	if e.newKey == nil {
		e.newKey = mirroring.NewRecipientKey
	}
	return e
}

// Execute answers one request. It never returns an error: every refusal and
// failure is in the response (Error, NotStarted and the result's Code). The
// result never holds a token, a sealed token or a key; those travel only in
// the response's bytes fields.
func (e *Executor) Execute(ctx context.Context, req *v1.MirrorPeeringRequest) *v1.MirrorPeeringResponse {
	switch req.GetAction() {
	case mirroring.ActionPrepare:
		return e.prepare(req)
	case mirroring.ActionExport:
		return e.export(ctx, req)
	case mirroring.ActionImport:
		return e.importToken(ctx, req)
	case mirroring.ActionRemove:
		return e.remove(ctx, req)
	}
	return refuse(req.GetAction(), req.GetPairingId(), mirroring.CodeInvalidRequest, "unknown mirror peering action")
}

// outcome builds a response from a result, with its Error text.
func outcome(res mirroring.PeeringResult, errText string, notStarted bool) *v1.MirrorPeeringResponse {
	res.Protocol = mirroring.Protocol
	data, err := jsonMarshal(res)
	resp := &v1.MirrorPeeringResponse{Error: errText, NotStarted: notStarted}
	if err != nil {
		resp.Error = "Cannot encode the peering result"
		resp.NotStarted = false
		return resp
	}
	resp.JsonOutput = data
	return resp
}

// refuse is a refusal before any write: a code, a message, not_started.
func refuse(action, pairingID, code, message string) *v1.MirrorPeeringResponse {
	return outcome(mirroring.PeeringResult{Action: action, PairingID: pairingID, Code: code, Message: message}, message, true)
}

// failed is a failure that may have changed something.
func failed(res mirroring.PeeringResult, message string) *v1.MirrorPeeringResponse {
	res.Message = message
	return outcome(res, message, false)
}

func validPairingID(id string) bool {
	_, err := uuid.Parse(id)
	return err == nil && strings.ToLower(id) == id
}

// badRequest returns the refusal of a request that lacks a field every action
// needs, or "" when it has them.
func commonRefusal(req *v1.MirrorPeeringRequest) string {
	switch {
	case req.GetNamespace() == "":
		return "namespace is required"
	case req.GetPool() == "":
		return "pool is required"
	case !validPairingID(req.GetPairingId()) && req.GetAction() != mirroring.ActionRemove:
		return "pairing_id must be a lower-case UUID"
	case !mirroring.ValidFSID(req.GetExpectedFsid()):
		return "expected_fsid must be a Ceph FSID"
	case !mirroring.ValidFSID(req.GetSourceFsid()):
		return "source_fsid must be a Ceph FSID"
	}
	return ""
}

// checkLiveFSID opens the session and refuses unless the live FSID is the
// expected one. The session is the caller's to close.
func (e *Executor) checkLiveFSID(ctx context.Context, req *v1.MirrorPeeringRequest) (cephcontract.MirrorPeeringSession, *v1.MirrorPeeringResponse) {
	action, id := req.GetAction(), req.GetPairingId()
	session, err := e.ceph.OpenMirrorPeering(ctx, req.GetNamespace())
	if err != nil {
		return nil, refuse(action, id, mirroring.CodeNotConfigured, "Cannot reach the cluster's Ceph: "+truncate(err.Error(), 200))
	}
	live, err := session.FSID(ctx)
	if err != nil {
		_ = session.Close(ctx)
		return nil, refuse(action, id, mirroring.CodeFSIDMismatch, "Cannot read the cluster's live FSID; nothing was changed")
	}
	if live != req.GetExpectedFsid() {
		_ = session.Close(ctx)
		return nil, refuse(action, id, mirroring.CodeFSIDMismatch, "The connected Ceph cluster is not the one the request names; nothing was changed")
	}
	return session, nil
}

// truncate bounds s to n bytes without splitting a character: a protobuf
// string must be valid UTF-8, or the whole answer cannot be sent.
func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return strings.ToValidUTF8(s[:n], "")
}

func wipe(b []byte) {
	for i := range b {
		b[i] = 0
	}
}

func jsonMarshal(v any) (string, error) {
	data, err := json.Marshal(v)
	return string(data), err
}
