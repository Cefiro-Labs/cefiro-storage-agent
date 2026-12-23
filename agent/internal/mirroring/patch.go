package mirroring

import (
	"encoding/json"
	"slices"
	"strconv"
	"strings"

	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/mirroring"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// poolState is what the executor reads of a CephBlockPool: enough to build a
// patch that changes nothing else.
type poolState struct {
	Name, UID, ResourceVersion string
	// CephName is the pool's name in Ceph: spec.name when set, else the name.
	CephName         string
	MirroringEnabled bool
	HasMirroring     bool
	HasPeers         bool
	HasSecretNames   bool
	SecretNames      []string
	HasAnnotations   bool
	Annotations      map[string]string
	// Deleting is a pool whose deletion was asked for.
	Deleting bool
}

func readPool(obj *unstructured.Unstructured) poolState {
	p := poolState{Name: obj.GetName(), UID: string(obj.GetUID()), ResourceVersion: obj.GetResourceVersion(), CephName: obj.GetName()}
	if n, ok, _ := unstructured.NestedString(obj.Object, "spec", "name"); ok && n != "" {
		p.CephName = n
	}
	_, p.HasMirroring, _ = unstructured.NestedMap(obj.Object, "spec", "mirroring")
	p.MirroringEnabled, _, _ = unstructured.NestedBool(obj.Object, "spec", "mirroring", "enabled")
	_, p.HasPeers, _ = unstructured.NestedMap(obj.Object, "spec", "mirroring", "peers")
	p.SecretNames, p.HasSecretNames, _ = unstructured.NestedStringSlice(obj.Object, "spec", "mirroring", "peers", "secretNames")
	p.Annotations = obj.GetAnnotations()
	p.HasAnnotations = p.Annotations != nil
	p.Deleting = obj.GetDeletionTimestamp() != nil
	return p
}

type patchOp struct {
	Op    string `json:"op"`
	Path  string `json:"path"`
	Value any    `json:"value,omitempty"`
}

// The only places a pairing's patch may write (invariant: a pool patch of a
// pairing changes only spec.mirroring.peers.secretNames and Cefiro's annotation).
const (
	secretNamesPath = "/spec/mirroring/peers/secretNames"
	annotationsPath = "/metadata/annotations"
)

// pointer escapes one JSON Pointer segment (RFC 6901).
func pointer(segment string) string {
	return strings.ReplaceAll(strings.ReplaceAll(segment, "~", "~0"), "/", "~1")
}

func guardOps(p poolState) []patchOp {
	return []patchOp{
		{Op: "test", Path: "/metadata/uid", Value: p.UID},
		{Op: "test", Path: "/metadata/resourceVersion", Value: p.ResourceVersion},
	}
}

// addPeerPatch adds the Secret's name to spec.mirroring.peers.secretNames
// (creating the path when absent) and sets Cefiro's annotation for the source,
// after testing the pool's UID and resource version (criterion 24).
func addPeerPatch(p poolState, secretName, sourceFSID, secretUID string) ([]byte, error) {
	ops := guardOps(p)
	switch {
	case !p.HasMirroring:
		ops = append(ops, patchOp{Op: "add", Path: "/spec/mirroring", Value: map[string]any{"peers": map[string]any{"secretNames": []string{secretName}}}})
	case !p.HasPeers:
		ops = append(ops, patchOp{Op: "add", Path: "/spec/mirroring/peers", Value: map[string]any{"secretNames": []string{secretName}}})
	case !p.HasSecretNames:
		ops = append(ops, patchOp{Op: "add", Path: secretNamesPath, Value: []string{secretName}})
	case !slices.Contains(p.SecretNames, secretName):
		ops = append(ops, patchOp{Op: "add", Path: secretNamesPath + "/-", Value: secretName})
	}
	key, value := mirroring.PeerAnnotation(sourceFSID), mirroring.AnnotationValue(secretName, secretUID)
	if p.HasAnnotations {
		ops = append(ops, patchOp{Op: "add", Path: annotationsPath + "/" + pointer(key), Value: value})
	} else {
		ops = append(ops, patchOp{Op: "add", Path: annotationsPath, Value: map[string]string{key: value}})
	}
	return json.Marshal(ops)
}

// removeSecretNamePatch removes only the Secret's name from secretNames: remove
// keeps Cefiro's annotation until everything else is gone, so a remove that
// stops half way can be sent again (criterion 30).
func removeSecretNamePatch(p poolState, secretName string) ([]byte, error) {
	return removeOps(p, secretName, "")
}

// removeAnnotationPatch removes only Cefiro's annotation for the source. Each
// remove patch is nil when the pool has nothing of it to remove.
func removeAnnotationPatch(p poolState, sourceFSID string) ([]byte, error) {
	return removeOps(p, "", sourceFSID)
}

func removeOps(p poolState, secretName, sourceFSID string) ([]byte, error) {
	var changes []patchOp
	for i := len(p.SecretNames) - 1; i >= 0 && secretName != ""; i-- {
		if p.SecretNames[i] == secretName {
			changes = append(changes, patchOp{Op: "remove", Path: secretNamesPath + "/" + strconv.Itoa(i)})
		}
	}
	if _, ok := p.Annotations[mirroring.PeerAnnotation(sourceFSID)]; ok && sourceFSID != "" {
		changes = append(changes, patchOp{Op: "remove", Path: annotationsPath + "/" + pointer(mirroring.PeerAnnotation(sourceFSID))})
	}
	if len(changes) == 0 {
		return nil, nil
	}
	return json.Marshal(append(guardOps(p), changes...))
}
