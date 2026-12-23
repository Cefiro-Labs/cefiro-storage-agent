package nodemaintenance

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/nodemaint"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

// fieldManager names the agent on its Node patches, like every other patch the
// agent sends.
const fieldManager = "cefiro-storage-agent"

const (
	mirrorAnnotation    = "kubernetes.io/config.mirror"
	mountMarker         = "cefiro.io/cephx-mount-maintenance"
	mountJournalName    = "cefiro-cephx-mount-maintenance"
	mountJournalKey     = "state.json"
	maxNodes            = 5000
	maxStatusMessageLen = 256
)

// listPaged reads a list in pages of nodemaint.ListPageSize and in full. A
// list that fails, or that passes max items, is an error: never a partial one.
func listPaged[T any](ctx context.Context, what string, max int, get func(metav1.ListOptions) ([]T, string, error)) ([]T, error) {
	var out []T
	opts := metav1.ListOptions{Limit: nodemaint.ListPageSize}
	seen := map[string]bool{}
	for {
		if err := ctx.Err(); err != nil {
			return nil, unread(err, fmt.Sprintf("%s cannot be listed: %s", what, err))
		}
		items, next, err := get(opts)
		if err != nil {
			return nil, unread(err, fmt.Sprintf("%s cannot be listed: %s", what, truncate(err.Error(), maxStatusMessageLen)))
		}
		out = append(out, items...)
		if len(out) > max {
			return nil, fmt.Errorf("%s pass the bound of %d", what, max)
		}
		if next == "" {
			return out, nil
		}
		if seen[next] {
			return nil, fmt.Errorf("%s cannot be listed: the list does not end", what)
		}
		seen[next] = true
		opts.Continue = next
	}
}

// nodePods lists the node's pods by field selector, in full. The selector is
// applied again to what came back.
func (c *Controller) nodePods(ctx context.Context, node string) ([]corev1.Pod, error) {
	return listPaged(ctx, "the node's pods", nodemaint.MaxNodePods, func(o metav1.ListOptions) ([]corev1.Pod, string, error) {
		o.FieldSelector = "spec.nodeName=" + node
		l, err := c.kube.CoreV1().Pods(metav1.NamespaceAll).List(ctx, o)
		if err != nil {
			return nil, "", err
		}
		var items []corev1.Pod
		for _, p := range l.Items {
			if p.Spec.NodeName == node {
				items = append(items, p)
			}
		}
		return items, l.Continue, nil
	})
}

func nodeReady(n *corev1.Node) bool {
	for _, s := range n.Status.Conditions {
		if s.Type == corev1.NodeReady {
			return s.Status == corev1.ConditionTrue
		}
	}
	return false
}

func terminalPod(p *corev1.Pod) bool {
	return p.Status.Phase == corev1.PodSucceeded || p.Status.Phase == corev1.PodFailed
}

func controllerOf(p *corev1.Pod) *metav1.OwnerReference {
	for i := range p.OwnerReferences {
		if o := &p.OwnerReferences[i]; o.Controller != nil && *o.Controller {
			return o
		}
	}
	return nil
}

func daemonSetPod(p *corev1.Pod) bool {
	o := controllerOf(p)
	return o != nil && o.Kind == "DaemonSet"
}

func staticPod(p *corev1.Pod) bool { return p.Annotations[mirrorAnnotation] != "" }

// toleratesUnschedulable: the pod tolerates the cordon's
// node.kubernetes.io/unschedulable:NoSchedule taint.
func toleratesUnschedulable(p *corev1.Pod) bool {
	for _, t := range p.Spec.Tolerations {
		if (t.Effect != "" && t.Effect != corev1.TaintEffectNoSchedule) || (t.Key != "" && t.Key != corev1.TaintNodeUnschedulable) {
			continue
		}
		if t.Operator == corev1.TolerationOpExists || ((t.Operator == "" || t.Operator == corev1.TolerationOpEqual) && t.Value == "") {
			return true
		}
	}
	return false
}

// serverMessage is the API server's own message of an error, at most 256
// characters. Status messages hold no secrets.
func serverMessage(err error) string {
	var status apierrors.APIStatus
	if errors.As(err, &status) && status.Status().Message != "" {
		return truncate(status.Status().Message, maxStatusMessageLen)
	}
	return truncate(err.Error(), maxStatusMessageLen)
}

// errNodeChanged is a node patch refused because the node changed after it
// was read: nothing was written.
var errNodeChanged = errors.New("node changed since it was read")

func escapePointer(s string) string {
	return strings.ReplaceAll(strings.ReplaceAll(s, "~", "~0"), "/", "~1")
}

// patchCordon sets (or, restoring, undoes) the cordon of the operation's node
// with one JSON patch that tests the node's UID and resourceVersion, then
// reads the node again to observe the effect. It touches only
// spec.unschedulable and the two marker annotations.
func (c *Controller) patchCordon(ctx context.Context, j *journal, live *corev1.Node, restore bool) error {
	if err := roomForEffect(ctx); err != nil {
		return err
	}
	node := j.Status.Node
	ops := []map[string]any{
		{"op": "test", "path": "/metadata/uid", "value": node.UID},
		{"op": "test", "path": "/metadata/resourceVersion", "value": live.ResourceVersion},
	}
	unschedulable := true
	if restore {
		unschedulable = node.WasUnschedulable
		for _, key := range []string{nodemaint.MarkerAnnotation, nodemaint.SinceAnnotation} {
			if _, ok := live.Annotations[key]; ok {
				ops = append(ops, map[string]any{"op": "remove", "path": "/metadata/annotations/" + escapePointer(key)})
			}
		}
	} else {
		since := c.now().UTC().Format("2006-01-02T15:04:05Z07:00")
		if live.Annotations == nil {
			ops = append(ops, map[string]any{"op": "add", "path": "/metadata/annotations", "value": map[string]string{nodemaint.MarkerAnnotation: j.Status.OperationID, nodemaint.SinceAnnotation: since}})
		} else {
			ops = append(ops,
				map[string]any{"op": "add", "path": "/metadata/annotations/" + escapePointer(nodemaint.MarkerAnnotation), "value": j.Status.OperationID},
				map[string]any{"op": "add", "path": "/metadata/annotations/" + escapePointer(nodemaint.SinceAnnotation), "value": since})
		}
	}
	ops = append(ops, map[string]any{"op": "add", "path": "/spec/unschedulable", "value": unschedulable})
	patch, _ := json.Marshal(ops)
	_, err := c.kube.CoreV1().Nodes().Patch(ctx, node.Name, types.JSONPatchType, patch, metav1.PatchOptions{FieldManager: fieldManager})
	if apierrors.IsInvalid(err) || apierrors.IsConflict(err) {
		switch changed := c.nodeChangedSince(ctx, node.Name, live.ResourceVersion); {
		case errors.Is(changed, errNodeChanged):
			c.log.InfoContext(ctx, "Node maintenance node patch refused by a concurrent node update; re-observing", "operation_id", j.Status.OperationID, "node", node.Name, "restore", restore, "error", err)
			return changed
		case unanswered(changed):
			return changed // the refused patch wrote nothing
		}
	}
	if err != nil {
		c.log.WarnContext(ctx, "Node maintenance node scheduling change not confirmed", "operation_id", j.Status.OperationID, "node", node.Name, "restore", restore, "error", err)
		forbidden := ""
		if apierrors.IsForbidden(err) {
			forbidden = " (forbidden: restore the agent's node maintenance RBAC, or reconcile the node by hand)"
		}
		return fmt.Errorf("node %s scheduling change not confirmed (%s)%s; refresh the status before going on", node.Name, serverMessage(err), forbidden)
	}
	// A read that does not answer is repeated: the next step recognises the
	// cordon, or its restore, by the marker.
	observed, err := c.kube.CoreV1().Nodes().Get(ctx, node.Name, metav1.GetOptions{})
	if err != nil {
		return unread(err, fmt.Sprintf("node %s scheduling effect could not be verified: %s", node.Name, serverMessage(err)))
	}
	if observed.UID != live.UID || observed.Spec.Unschedulable != unschedulable || (observed.Annotations[nodemaint.MarkerAnnotation] == j.Status.OperationID) == restore {
		return fmt.Errorf("node %s scheduling effect could not be verified", node.Name)
	}
	return nil
}

// nodeChangedSince says why a patch of the node read at version was refused:
// errNodeChanged when the node now has another resourceVersion, nil when it has
// the same, and the failure of the read, which proves neither.
func (c *Controller) nodeChangedSince(ctx context.Context, name, version string) error {
	observed, err := c.kube.CoreV1().Nodes().Get(ctx, name, metav1.GetOptions{})
	switch {
	case err != nil:
		return unread(err, fmt.Sprintf("node %s refused its scheduling change and cannot be read again: %s", name, serverMessage(err)))
	case observed.ResourceVersion != version:
		return errNodeChanged
	}
	return nil
}
