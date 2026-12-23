package failover

import (
	"context"
	"encoding/json"
	"reflect"

	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	wire "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/failover"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
)

// stateStep is what set_state does to one claim's replication.
type stateStep struct {
	claim wire.ClaimInput
	// live is the replication read before any write; nil when it is created.
	live      *unstructured.Unstructured
	recovery  string
	unchanged bool
}

// setState answers the set_state action. Every claim is read and every guard
// of criteria 22 and 31 runs before the first write; a write is a create, or a
// JSON patch that tests the replication's UID and resource version and
// replaces spec.replicationState alone (criterion 36), made again when the
// replication's status changed since it was read (criterion 44).
func (r *run) setState(ctx context.Context) *v1.MirrorFailoverResponse {
	results := make([]wire.ClaimResult, 0, len(r.in.Claims))
	for _, c := range r.in.Claims {
		results = append(results, wire.ClaimResult{Name: c.Name})
	}
	steps := make([]stateStep, 0, len(r.in.Claims))
	for _, c := range r.in.Claims {
		step, p := r.planState(ctx, c)
		if p != nil {
			p.claim = c.Name
			return r.refuseProblem(p, results)
		}
		steps = append(steps, step)
	}
	res := wire.Result{Claims: results}
	for i, s := range steps {
		if s.unchanged {
			res.Claims[i].Outcome, res.Claims[i].ReplicationUID = wire.OutcomeUnchanged, string(s.live.GetUID())
			continue
		}
		if s.live == nil {
			obj := replicationObject(r.ns, s.claim.Name, r.group, s.claim.Class, r.in.State, s.recovery)
			created, err := r.resource(replicationGVR, r.ns).Create(ctx, obj, metav1.CreateOptions{FieldManager: fieldManager})
			if err != nil {
				return r.writeFailed(res, i, "create the replication of", err)
			}
			res.Claims[i].Outcome, res.Claims[i].ReplicationUID = wire.OutcomeCreated, string(created.GetUID())
			continue
		}
		outcome, p, err := r.patchState(ctx, s)
		switch {
		case p != nil:
			res.Claims[i].Outcome, res.Claims[i].Code, res.Claims[i].Message = wire.OutcomeRefused, p.code, p.message
			return r.failed(res, p.code, p.message)
		case err != nil:
			return r.writeFailed(res, i, "patch the replication of", err)
		}
		res.Claims[i].Outcome, res.Claims[i].ReplicationUID = outcome, string(s.live.GetUID())
	}
	return r.ok(res)
}

// statePatchAttempts is how many times a state patch is sent when Kubernetes
// refuses it because the replication changed after it was read: its controller
// writes its status, and up to 100 claims are read before the first write.
const statePatchAttempts = 3

// patchState replaces the replication's state. A patch refused as a conflict
// or as a failed test (a 409 or a 422) while the replication has another
// resource version than the patch tested, and the same spec, is made again from
// a new read of the same replication that passes every guard again,
// statePatchAttempts times in all. A replication that no longer passes them is
// the problem returned, and one already in the state is unchanged. Any other
// change of its spec, and its deletion, is somebody's decision, a resync they
// asked for say, which this step did not read: the refusal stands. A patch whose
// outcome is unknown is never sent again.
func (r *run) patchState(ctx context.Context, s stateStep) (string, *problem, error) {
	for attempt := 1; ; attempt++ {
		patch, _ := json.Marshal([]map[string]any{
			{"op": "test", "path": "/metadata/uid", "value": string(s.live.GetUID())},
			{"op": "test", "path": "/metadata/resourceVersion", "value": s.live.GetResourceVersion()},
			{"op": "replace", "path": "/spec/replicationState", "value": r.in.State},
		})
		_, err := r.resource(replicationGVR, r.ns).Patch(ctx, s.claim.Name, types.JSONPatchType, patch, metav1.PatchOptions{FieldManager: fieldManager})
		if err == nil {
			return wire.OutcomePatched, nil, nil
		}
		if attempt >= statePatchAttempts || (!apierrors.IsConflict(err) && !apierrors.IsInvalid(err)) {
			return "", nil, err
		}
		now, p := r.planState(ctx, s.claim)
		switch {
		case p != nil:
			return "", p, nil
		case now.live == nil || now.live.GetUID() != s.live.GetUID():
			return "", refusal(wire.CodeUIDMismatch, "the replication of "+s.claim.Name+" is not the one this step read"), nil
		case now.unchanged:
			return wire.OutcomeUnchanged, nil, nil
		case now.live.GetResourceVersion() == s.live.GetResourceVersion():
			return "", nil, err // the refusal was not a race
		case now.live.GetDeletionTimestamp() != nil || !reflect.DeepEqual(now.live.Object["spec"], s.live.Object["spec"]):
			return "", nil, err // nor was it a status write
		}
		s = now
	}
}

func (r *run) writeFailed(res wire.Result, i int, what string, err error) *v1.MirrorFailoverResponse {
	name := r.in.Claims[i].Name
	res.Claims[i].Outcome, res.Claims[i].Code, res.Claims[i].Message = wire.OutcomeFailed, wire.CodeKubernetesFailure, truncate(err.Error(), reasonLimit)
	return r.failed(res, wire.CodeKubernetesFailure, "Cannot "+what+" "+name+": "+truncate(err.Error(), reasonLimit))
}

// planState reads one claim's replication and runs the guards of its target
// state.
func (r *run) planState(ctx context.Context, c wire.ClaimInput) (stateStep, *problem) {
	live, err := r.get(ctx, replicationGVR, r.ns, c.Name)
	if err != nil {
		return stateStep{}, kubeProblem(err)
	}
	step := stateStep{claim: c, live: live}
	if live == nil {
		if !c.Create {
			return step, refusal(wire.CodeInvalidRequest, "the replication of "+c.Name+" does not exist")
		}
		if c.Recovery == nil || !wire.ValidName(c.Class) {
			return step, refusal(wire.CodeInvalidRequest, "creating the replication of "+c.Name+" needs its recovery record and class")
		}
		encoded, err := c.Recovery.Encode()
		if err != nil {
			return step, refusal(wire.CodeInvalidRequest, err.Error())
		}
		step.recovery = encoded
	} else {
		if !hasCefiroLabels(live, r.group) {
			return step, refusal(wire.CodeNotCefiro, "the replication of "+c.Name+" is not Cefiro's")
		}
		if c.ReplicationUID != "" && string(live.GetUID()) != c.ReplicationUID {
			return step, refusal(wire.CodeUIDMismatch, "the replication of "+c.Name+" is not the one the request names")
		}
		if state, _, _ := unstructured.NestedString(live.Object, "spec", "replicationState"); state == r.in.State {
			step.unchanged = true
			return step, nil
		}
	}
	return step, r.guardState(ctx, c)
}

// guardState is the image check of a state change: a promote that is not
// forced needs the demotion the claim names received (criterion 22); a restore is
// refused when the peer's image is primary; a resync is refused when the local
// image is primary (criterion 31).
func (r *run) guardState(ctx context.Context, c wire.ClaimInput) *problem {
	in := r.in
	needsImage := (in.State == wire.StatePrimary && !in.Force) || in.State == wire.StateResync
	if !needsImage {
		return nil
	}
	ref, ok, err := r.localImage(ctx, c)
	if err != nil {
		return kubeProblem(err)
	}
	if !ok {
		return refusal(wire.CodeInvalidRequest, "claim "+c.Name+" has no recovery record and no volume that names an image")
	}
	info, err := r.sess.ImageInfo(ctx, ref.pool, ref.namespace, ref.image)
	if err != nil {
		return refusal(wire.CodeCephFailure, "Cannot read the image of "+c.Name+": "+truncate(err.Error(), reasonLimit))
	}
	switch {
	case in.State == wire.StateResync:
		if info.Primary {
			return refusal(wire.CodeImagePrimary, "the image of "+c.Name+" is primary here; a resync would discard it")
		}
	case in.Restore:
		if peerPrimary(info) {
			return refusal(wire.CodeImagePrimary, "the peer's image of "+c.Name+" is primary; it cannot be restored here")
		}
	case !demotionReceived(info, c.Demotion):
		return refusal(wire.CodePeerStillPrimary, "the image of "+c.Name+" is not non-primary with the peer's demotion received: "+demotionShown(info, c.Demotion))
	}
	return nil
}
