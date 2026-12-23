package nodemaintenance

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/nodemaint"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
)

var clusterGVR = schema.GroupVersionResource{Group: "ceph.rook.io", Version: "v1", Resource: "cephclusters"}

// plan is the live answer for a node without an operation, with what a start
// records in its journal.
type plan struct {
	status   nodemaint.Status
	approved []types.UID
	osds     []int
	mons     []string
	pgRegex  string
	timeout  int
}

// clusterSettings are what the plan reads of the CephCluster.
type clusterSettings struct {
	manageBudgets bool
	phase         string
	timeout       int
	regex         string
	// The monitors' failover: Rook's timeout, whether its health check is
	// disabled, and whether several monitors may share a node.
	monTimeout       time.Duration
	monFailoverOff   bool
	monsMayShareNode bool
	// monsPlaced is whether the cluster confines monitors by node affinity or
	// selector (spec.placement.mon or .all), which the note does not evaluate.
	monsPlaced bool
}

// defaultMonFailoverTimeout is Rook's default for
// spec.healthCheck.daemonHealth.mon.timeout.
const defaultMonFailoverTimeout = 10 * time.Minute

// ctrlRef names a pod's controller.
type ctrlRef struct{ Kind, Name, UID string }

// podInfo is a drainable pod of the node.
type podInfo struct {
	uid         types.UID
	ns, name    string
	group       int
	terminating bool
	emptyDir    bool
	ctrl        *ctrlRef
	pod         *corev1.Pod
}

func (p *podInfo) key() string { return p.ns + "/" + p.name }

func intAt(o map[string]any, fields ...string) (int, bool) {
	v, found, err := unstructured.NestedFieldNoCopy(o, fields...)
	if err != nil || !found {
		return 0, false
	}
	switch n := v.(type) {
	case int64:
		return int(n), true
	case int:
		return n, true
	case float64:
		return int(n), true
	}
	return 0, false
}

// readCluster reads the CephCluster namespace/name. Its UID must be uid when
// one is given: the request's for a plan, the journal's for a step.
func (c *Controller) readCluster(ctx context.Context, namespace, name, uid string) (*clusterSettings, error) {
	obj, err := c.dynamic.Resource(clusterGVR).Namespace(namespace).Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return nil, fmt.Errorf("CephCluster %s/%s cannot be read: %s", namespace, name, serverMessage(err))
	}
	if uid != "" && string(obj.GetUID()) != uid {
		return nil, fmt.Errorf("CephCluster %s/%s is not the cluster the request names", namespace, name)
	}
	s := &clusterSettings{timeout: nodemaint.DefaultOSDMaintenanceTimeoutMinutes, regex: nodemaint.DefaultPGHealthyRegex, monTimeout: defaultMonFailoverTimeout}
	// Rook's field has no default: absent is false, and Rook then manages no
	// budget and holds no noout (criterion 5).
	s.manageBudgets, _, _ = unstructured.NestedBool(obj.Object, "spec", "disruptionManagement", "managePodBudgets")
	if n, ok := intAt(obj.Object, "spec", "disruptionManagement", "osdMaintenanceTimeout"); ok && n > 0 {
		s.timeout = n
	}
	if v, found, _ := unstructured.NestedString(obj.Object, "spec", "disruptionManagement", "pgHealthyRegex"); found && v != "" {
		s.regex = v
	}
	s.phase, _, _ = unstructured.NestedString(obj.Object, "status", "phase")
	if v, found, _ := unstructured.NestedString(obj.Object, "spec", "healthCheck", "daemonHealth", "mon", "timeout"); found {
		if d, err := time.ParseDuration(v); err == nil && d > 0 {
			s.monTimeout = d
		}
	}
	s.monFailoverOff, _, _ = unstructured.NestedBool(obj.Object, "spec", "healthCheck", "daemonHealth", "mon", "disabled")
	s.monsMayShareNode, _, _ = unstructured.NestedBool(obj.Object, "spec", "mon", "allowMultiplePerNode")
	for _, key := range []string{"mon", "all"} {
		if m, ok, _ := unstructured.NestedMap(obj.Object, "spec", "placement", key); ok {
			if _, has := m["nodeAffinity"]; has {
				s.monsPlaced = true
			}
		}
	}
	return s, nil
}

// groupOf is the drain group of a pod (docs/specs/node-maintenance.md#drain-groups).
func groupOf(p *corev1.Pod, clusterNamespace string) int {
	app := p.Labels["app"]
	if p.Namespace != clusterNamespace || !strings.HasPrefix(app, "rook-ceph-") || app == "rook-ceph-operator" {
		return nodemaint.GroupWorkloads
	}
	switch app {
	case "rook-ceph-mgr":
		return nodemaint.GroupManagers
	case "rook-ceph-osd":
		return nodemaint.GroupOSDs
	case "rook-ceph-mon":
		return nodemaint.GroupMonitors
	}
	return nodemaint.GroupServices
}

func newPodInfo(p *corev1.Pod, clusterNamespace string) podInfo {
	info := podInfo{uid: p.UID, ns: p.Namespace, name: p.Name, group: groupOf(p, clusterNamespace), terminating: p.DeletionTimestamp != nil, pod: p}
	if o := controllerOf(p); o != nil {
		info.ctrl = &ctrlRef{Kind: o.Kind, Name: o.Name, UID: string(o.UID)}
	}
	for _, v := range p.Spec.Volumes {
		if v.EmptyDir != nil {
			info.emptyDir = true
		}
	}
	return info
}

func (c *Controller) isSelf(ns, name string) bool {
	return c.config.PodName != "" && ns == c.config.Namespace && name == c.config.PodName
}

// drainPods splits the node's pods into the ones a drain handles (every
// non-terminal pod no DaemonSet or mirror pod covers, terminating ones
// included, sorted by namespace and name) and the ones that stay.
func (c *Controller) drainPods(pods []corev1.Pod, clusterNamespace string) (drain []podInfo, staying []nodemaint.PodRef) {
	for i := range pods {
		p := &pods[i]
		switch {
		case terminalPod(p):
		case daemonSetPod(p):
			staying = append(staying, nodemaint.PodRef{Namespace: p.Namespace, Name: p.Name, Reason: "DaemonSet pod"})
		case staticPod(p):
			staying = append(staying, nodemaint.PodRef{Namespace: p.Namespace, Name: p.Name, Reason: "static pod"})
		default:
			drain = append(drain, newPodInfo(p, clusterNamespace))
		}
	}
	sort.Slice(drain, func(a, b int) bool { return drain[a].key() < drain[b].key() })
	sort.Slice(staying, func(a, b int) bool {
		return staying[a].Namespace+"/"+staying[a].Name < staying[b].Namespace+"/"+staying[b].Name
	})
	return drain, staying
}

func label(p *corev1.Pod, keys ...string) string {
	for _, k := range keys {
		if v := p.Labels[k]; v != "" {
			return v
		}
	}
	return ""
}

// daemonOf names the Ceph daemon a pod of the cluster runs.
func daemonOf(p *corev1.Pod) (typ, id string) {
	switch p.Labels["app"] {
	case "rook-ceph-osd":
		return "osd", p.Labels["ceph-osd-id"]
	case "rook-ceph-mon":
		return "mon", p.Labels["mon"]
	case "rook-ceph-mgr":
		return "mgr", label(p, "mgr", "ceph_daemon_id")
	case "rook-ceph-mds":
		return "mds", p.Labels["ceph_daemon_id"]
	case "rook-ceph-rgw":
		return "rgw", label(p, "rgw", "rook_object_store")
	}
	return "", ""
}

// plan computes the live plan of req.Node: blockers, notes, daemons, groups,
// the staying pods, Rook's hold and the review token. Reads only.
func (c *Controller) plan(ctx context.Context, req *v1.NodeMaintenanceRequest) (*plan, error) {
	settings, err := c.readCluster(ctx, req.Namespace, req.ClusterName, req.ClusterUid)
	if err != nil {
		return nil, err
	}
	node, err := c.kube.CoreV1().Nodes().Get(ctx, req.Node, metav1.GetOptions{})
	if err != nil {
		return nil, fmt.Errorf("node %s cannot be read: %s", req.Node, serverMessage(err))
	}
	pods, err := c.nodePods(ctx, node.Name)
	if err != nil {
		return nil, err
	}
	drain, staying := c.drainPods(pods, req.Namespace)

	p := &plan{pgRegex: settings.regex, timeout: settings.timeout}
	var blockers, notes []string
	st := &p.status
	st.Protocol = nodemaint.Protocol
	st.ClusterUID = req.ClusterUid
	st.Node = &nodemaint.NodeState{Name: node.Name, UID: string(node.UID), BootID: node.Status.NodeInfo.BootID, Ready: nodeReady(node), WasUnschedulable: node.Spec.Unschedulable}

	// Criteria 5 and 6.
	if !settings.manageBudgets {
		blockers = append(blockers, `Rook does not manage disruption budgets for this cluster: enable the cluster setting "Manage PodDisruptionBudgets" first`)
	}
	if settings.phase != "Ready" {
		blockers = append(blockers, fmt.Sprintf("The CephCluster is not Ready (phase %q); wait until Rook finishes applying its change", settings.phase))
	}
	if !st.Node.Ready {
		blockers = append(blockers, fmt.Sprintf("Node %s is not Ready: its pods cannot stop gracefully, and a failed node is out of scope", node.Name))
	}
	if node.Spec.Unschedulable {
		notes = append(notes, fmt.Sprintf("Node %s is already cordoned; Cefiro will restore that cordon when the maintenance ends", node.Name))
	}
	nodes, nodesErr := c.listNodes(ctx)
	blockers = append(blockers, c.exclusions(ctx, nodes, nodesErr)...)

	// Pods: criteria 8, 9 and 10 (emptyDir).
	podBlockers, err := c.podBlockers(ctx, drain)
	if err != nil {
		return nil, err
	}
	blockers = append(blockers, podBlockers...)
	emptyDir := 0
	for _, d := range drain {
		p.approved = append(p.approved, d.uid)
		if d.emptyDir && !d.terminating {
			emptyDir++
		}
	}
	if emptyDir > 0 {
		notes = append(notes, fmt.Sprintf("%d pod(s) use emptyDir volumes: their scratch data is lost when they are evicted", emptyDir))
	}

	// Ceph: criteria 2, 3, 4 and 10.
	daemonBlockers, daemonNotes := c.cephPlan(ctx, req, p, settings, pods)
	blockers = append(blockers, daemonBlockers...)
	notes = append(notes, daemonNotes...)
	if len(p.mons) > 0 {
		notes = append(notes, c.monitorNote(ctx, req, settings, monitorPlacement{node: node, nodes: nodes, nodesErr: nodesErr, nodePods: pods}, p.mons))
	}

	st.Groups = podGroups(drain)
	st.Staying = staying
	st.Hold = &nodemaint.Hold{FailureDomain: st.Node.FailureDomain, TimeoutMinutes: settings.timeout}
	st.Blockers, st.Notes = blockers, notes
	st.CanStart = len(blockers) == 0
	st.Phase = nodemaint.PhaseBlocked
	if st.CanStart {
		st.Phase = nodemaint.PhaseStartable
	}
	st.ReviewToken = reviewToken(st, drain)
	st.Normalize()
	return p, nil
}

// listNodes lists every node of the cluster, in full.
func (c *Controller) listNodes(ctx context.Context) ([]corev1.Node, error) {
	return listPaged(ctx, "the nodes", maxNodes, func(o metav1.ListOptions) ([]corev1.Node, string, error) {
		l, err := c.kube.CoreV1().Nodes().List(ctx, o)
		if err != nil {
			return nil, "", err
		}
		return l.Items, l.Continue, nil
	})
}

// exclusions are the blockers of criterion 7: another node maintenance's
// marker, the mount maintenance marker or a running mount maintenance journal.
// nodes is every node, or nodesErr why they could not be listed.
func (c *Controller) exclusions(ctx context.Context, nodes []corev1.Node, nodesErr error) []string {
	var out []string
	if nodesErr != nil {
		return []string{"Other maintenance markers cannot be verified: " + nodesErr.Error()}
	}
	for _, n := range nodes {
		if op := n.Annotations[nodemaint.MarkerAnnotation]; op != "" {
			out = append(out, fmt.Sprintf("Node %s is held by node maintenance %s; only one node is maintained at a time", n.Name, op))
		}
		if op := n.Annotations[mountMarker]; op != "" {
			out = append(out, fmt.Sprintf("Node %s is held by CephX mount maintenance %s; finish or cancel it first", n.Name, op))
		}
	}
	cm, err := c.kube.CoreV1().ConfigMaps(c.config.Namespace).Get(ctx, mountJournalName, metav1.GetOptions{})
	switch {
	case apierrors.IsNotFound(err):
	case err != nil:
		out = append(out, "The CephX mount maintenance journal cannot be read, so a running mount maintenance cannot be ruled out")
	default:
		var j struct {
			Status struct {
				OperationID string `json:"operation_id"`
				Phase       string `json:"phase"`
			} `json:"status"`
		}
		if json.Unmarshal([]byte(cm.Data[mountJournalKey]), &j) != nil || j.Status.Phase == "" {
			out = append(out, "The CephX mount maintenance journal is unreadable, so a running mount maintenance cannot be ruled out")
		} else if j.Status.Phase != "complete" && j.Status.Phase != "cancelled" {
			out = append(out, fmt.Sprintf("CephX mount maintenance %s is running (phase %s); finish or cancel it first", j.Status.OperationID, j.Status.Phase))
		}
	}
	sort.Strings(out)
	return out
}

// podBlockers are the blockers of criteria 8 and 9 for the pods the drain
// evicts. A list that fails fails the plan (criterion 12).
func (c *Controller) podBlockers(ctx context.Context, drain []podInfo) ([]string, error) {
	var noController, pinned, tolerating, budgets, uncovered []string
	pinnedSeen := map[string]bool{}
	pdbs, err := c.budgets(ctx)
	if err != nil {
		return nil, err
	}
	checked := map[string]string{}
	for i := range drain {
		d := &drain[i]
		if d.terminating {
			continue
		}
		switch d.ctrl {
		case nil:
			noController = append(noController, d.key())
		default:
			ck := d.ctrl.Kind + "/" + d.ns + "/" + d.ctrl.Name
			why, seen := checked[ck]
			if !seen {
				why = c.pinnedReason(ctx, d)
				checked[ck] = why
			}
			if why != "" && !pinnedSeen[ck] {
				pinnedSeen[ck] = true
				pinned = append(pinned, fmt.Sprintf("%s %s/%s (%s)", d.ctrl.Kind, d.ns, d.ctrl.Name, why))
			}
		}
		if toleratesUnschedulable(d.pod) {
			tolerating = append(tolerating, d.key())
		}
		if issue := budgetIssue(d, pdbs); issue != "" {
			budgets = append(budgets, issue)
		}
		if d.group == nodemaint.GroupOSDs && !clusterHasOSDBudgets(d.ns, drain, pdbs) {
			uncovered = append(uncovered, d.key())
		}
	}
	var out []string
	if len(noController) > 0 {
		out = append(out, fmt.Sprintf("Pods with no controller cannot be recreated after an eviction: %s", names(noController)))
	}
	if len(pinned) > 0 {
		out = append(out, fmt.Sprintf("Controllers that cannot move their pods off the node: %s", names(pinned)))
	}
	if len(tolerating) > 0 {
		out = append(out, fmt.Sprintf("Pods that tolerate the cordon would come back to the cordoned node: %s", names(tolerating)))
	}
	if len(budgets) > 0 {
		out = append(out, fmt.Sprintf("Disruption budgets block the eviction of: %s", names(budgets)))
	}
	if len(uncovered) > 0 {
		out = append(out, fmt.Sprintf("No disruption budget covers the OSD pods %s: Rook has not made its OSD budgets for this cluster (it does once the cluster declares a pool, a filesystem or an object store), so it would not hold noout while the node is down", names(uncovered)))
	}
	return out, nil
}

// clusterHasOSDBudgets reports whether Rook has made OSD budgets in the
// namespace (criterion 44): a budget named rook-ceph-osd or rook-ceph-osd-*
// (Rook's drain mode deletes the default one and makes one per other failure
// domain, so none selects the drained node's own pods), or any budget that
// selects an OSD pod of the drain (an empty selector, which selects every pod,
// does not count). It is a per-cluster check: only a cluster
// where Rook never made them is blocked.
func clusterHasOSDBudgets(ns string, drain []podInfo, pdbs []pdbRecord) bool {
	for _, b := range pdbs {
		if b.ns != ns {
			continue
		}
		if b.name == "rook-ceph-osd" || strings.HasPrefix(b.name, "rook-ceph-osd-") {
			return true
		}
		// An empty selector selects every pod of the namespace: a catch-all budget
		// is not Rook's, and does not say Rook made its OSD budgets.
		if b.selector == nil || b.selector.Empty() {
			continue
		}
		for i := range drain {
			d := &drain[i]
			if d.group == nodemaint.GroupOSDs && d.ns == ns && b.selector.Matches(labels.Set(d.pod.Labels)) {
				return true
			}
		}
	}
	return false
}

// pinnedReason is why the pod's controller keeps it on this node ("" when it
// does not, or when the controller is not one that is read). A controller that
// cannot be read keeps the pod, as far as the plan can tell.
func (c *Controller) pinnedReason(ctx context.Context, d *podInfo) string {
	var template *corev1.PodSpec
	var err error
	switch d.ctrl.Kind {
	case "ReplicaSet":
		o, e := c.kube.AppsV1().ReplicaSets(d.ns).Get(ctx, d.ctrl.Name, metav1.GetOptions{})
		if err = e; e == nil {
			template = &o.Spec.Template.Spec
		}
	case "StatefulSet":
		o, e := c.kube.AppsV1().StatefulSets(d.ns).Get(ctx, d.ctrl.Name, metav1.GetOptions{})
		if err = e; e == nil {
			template = &o.Spec.Template.Spec
		}
	case "Deployment":
		o, e := c.kube.AppsV1().Deployments(d.ns).Get(ctx, d.ctrl.Name, metav1.GetOptions{})
		if err = e; e == nil {
			template = &o.Spec.Template.Spec
		}
	case "Job":
		o, e := c.kube.BatchV1().Jobs(d.ns).Get(ctx, d.ctrl.Name, metav1.GetOptions{})
		if err = e; e == nil {
			template = &o.Spec.Template.Spec
		}
	case "ReplicationController":
		o, e := c.kube.CoreV1().ReplicationControllers(d.ns).Get(ctx, d.ctrl.Name, metav1.GetOptions{})
		if err = e; e == nil && o.Spec.Template != nil {
			template = &o.Spec.Template.Spec
		}
	default:
		return ""
	}
	if err != nil {
		return "its controller cannot be read: " + serverMessage(err)
	}
	if template != nil && template.NodeName != "" {
		return "its template pins spec.nodeName " + template.NodeName
	}
	return ""
}

// budgets lists every disruption budget, in full.
func (c *Controller) budgets(ctx context.Context) ([]pdbRecord, error) {
	list, err := listPaged(ctx, "the disruption budgets", nodemaint.MaxBudgets, func(o metav1.ListOptions) ([]pdbItem, string, error) {
		l, err := c.kube.PolicyV1().PodDisruptionBudgets(metav1.NamespaceAll).List(ctx, o)
		if err != nil {
			return nil, "", err
		}
		out := make([]pdbItem, 0, len(l.Items))
		for i := range l.Items {
			b := &l.Items[i]
			out = append(out, pdbItem{b.Namespace, b.Name, b.Spec.Selector, b.Generation, b.Status.ObservedGeneration, int(b.Status.DisruptionsAllowed)})
		}
		return out, l.Continue, nil
	})
	if err != nil {
		return nil, err
	}
	out := make([]pdbRecord, 0, len(list))
	for _, b := range list {
		r := pdbRecord{ns: b.ns, name: b.name, allowed: b.allowed}
		if b.generation > b.observed {
			r.problem = "its status is stale"
		}
		if b.selector != nil {
			sel, err := metav1.LabelSelectorAsSelector(b.selector)
			if err != nil {
				r.problem = "its selector is invalid"
			} else {
				r.selector = sel
			}
		}
		out = append(out, r)
	}
	return out, nil
}

type pdbItem struct {
	ns, name             string
	selector             *metav1.LabelSelector
	generation, observed int64
	allowed              int
}

// budgetIssue is why the budgets covering the pod keep it from being evicted.
func budgetIssue(d *podInfo, pdbs []pdbRecord) string {
	var covering []string
	var problems []string
	for _, b := range pdbs {
		if b.ns != d.ns {
			continue
		}
		if b.selector == nil {
			if b.problem != "" {
				problems = append(problems, b.name+": "+b.problem)
			}
			continue
		}
		if !b.selector.Matches(labels.Set(d.pod.Labels)) {
			continue
		}
		covering = append(covering, b.name)
		switch {
		case b.problem != "":
			problems = append(problems, b.name+": "+b.problem)
		case b.allowed < 1:
			problems = append(problems, b.name+": allows no disruption")
		}
	}
	sort.Strings(covering)
	switch {
	case len(covering) > 1:
		return fmt.Sprintf("%s (selected by more than one budget: %s)", d.key(), strings.Join(covering, ", "))
	case len(problems) > 0:
		return fmt.Sprintf("%s (budget %s)", d.key(), strings.Join(problems, "; "))
	}
	return ""
}

func podGroups(drain []podInfo) []nodemaint.PodGroup {
	type key struct {
		group int
		ns    string
	}
	counts := map[key]*nodemaint.NamespacePods{}
	for _, d := range drain {
		k := key{d.group, d.ns}
		if counts[k] == nil {
			counts[k] = &nodemaint.NamespacePods{Namespace: d.ns}
		}
		counts[k].Pods++
		if d.emptyDir {
			counts[k].EmptyDir++
		}
	}
	var groups []nodemaint.PodGroup
	for g := nodemaint.GroupWorkloads; g <= nodemaint.GroupMonitors; g++ {
		var spaces []nodemaint.NamespacePods
		for k, v := range counts {
			if k.group == g {
				spaces = append(spaces, *v)
			}
		}
		if len(spaces) == 0 {
			continue
		}
		sort.Slice(spaces, func(a, b int) bool { return spaces[a].Namespace < spaces[b].Namespace })
		groups = append(groups, nodemaint.PodGroup{Group: g, Namespaces: spaces})
	}
	return groups
}

// reviewToken binds the node's UID, the pods and their controllers, the
// blockers and the notes (criterion 11).
func reviewToken(st *nodemaint.Status, drain []podInfo) string {
	type podBinding struct {
		UID        string
		Namespace  string
		Name       string
		Group      int
		Controller *ctrlRef
	}
	binding := struct {
		Node     string
		Pods     []podBinding
		Blockers []string
		Notes    []string
	}{Node: st.Node.UID, Blockers: st.Blockers, Notes: st.Notes}
	for _, d := range drain {
		binding.Pods = append(binding.Pods, podBinding{string(d.uid), d.ns, d.name, d.group, d.ctrl})
	}
	b, _ := json.Marshal(binding)
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

// cephReadTimeout bounds one inspection of Ceph: a new connection and eight
// queries or more, one after another, which a busy cluster may take many
// seconds to answer. Monitors that do not answer take only part of a step's
// time: a Cancel, which needs no Ceph, waits for its turn meanwhile.
const cephReadTimeout = 25 * time.Second

// readFacts runs the inspection and decodes its answer. A failure is a
// readError unless Ceph answered it: asking again gets the same then.
func (c *Controller) readFacts(ctx context.Context, namespace string, req nodemaint.InspectRequest) (*nodemaint.CephFacts, error) {
	if c.inspector == nil {
		return nil, errors.New("the Ceph cluster cannot be read: no Ceph connection is configured")
	}
	ctx, cancel := context.WithTimeout(ctx, cephReadTimeout)
	defer cancel()
	raw, err := c.inspector.InspectNodeMaintenance(ctx, namespace, req)
	if err != nil {
		failure := fmt.Errorf("the Ceph cluster cannot be read: %s", truncate(err.Error(), maxStatusMessageLen))
		var answered interface{ CephAnswered() bool }
		if errors.As(err, &answered) && answered.CephAnswered() {
			return nil, failure
		}
		return nil, &readError{failure}
	}
	var facts nodemaint.CephFacts
	if err := json.Unmarshal([]byte(raw), &facts); err != nil {
		return nil, &readError{errors.New("the Ceph cluster cannot be read: its answer cannot be decoded")}
	}
	return &facts, nil
}

// cephPlan reads Ceph for the node's daemons and turns it into daemons,
// blockers and notes (criteria 2, 3, 4 and 10).
func (c *Controller) cephPlan(ctx context.Context, req *v1.NodeMaintenanceRequest, p *plan, settings *clusterSettings, pods []corev1.Pod) (blockers, notes []string) {
	st := &p.status
	inspect, mgrIDs, unlabeled := nodeDaemons(req, st, pods)
	inspect.PGHealthyRegex = settings.regex
	p.osds, p.mons = inspect.OSDs, inspect.Mons
	st.Node.FailureDomain = st.Node.Name

	facts, err := c.readFacts(ctx, req.Namespace, inspect)
	if err != nil {
		return append(unlabeled, err.Error()), nil
	}
	if facts.HostBucket != "" {
		st.Node.FailureDomain = facts.HostBucket
	}
	blockers = append(blockers, unlabeled...)
	blockers = append(blockers, osdBlockers(st, inspect, facts)...)
	blockers = append(blockers, monBlockers(st, inspect, facts)...)
	lost, healthNotes := lossBlockers(inspect, facts)
	blockers = append(blockers, lost...)
	notes = append(notes, healthNotes...)
	notes = append(notes, mdsNotes(st, inspect, facts)...)
	notes = append(notes, c.gatewayNotes(ctx, req, pods)...)
	notes = append(notes, mgrNotes(st, mgrIDs, facts)...)
	return blockers, notes
}

// nodeDaemons lists the Ceph daemons of the cluster's namespace on the node,
// sorted, and the IDs the inspection asks Ceph about.
func nodeDaemons(req *v1.NodeMaintenanceRequest, st *nodemaint.Status, pods []corev1.Pod) (nodemaint.InspectRequest, map[string]bool, []string) {
	var blockers []string
	var inspect nodemaint.InspectRequest
	mgrIDs := map[string]bool{}
	for i := range pods {
		pod := &pods[i]
		if pod.Namespace != req.Namespace || terminalPod(pod) {
			continue
		}
		typ, id := daemonOf(pod)
		if typ == "" {
			continue
		}
		switch typ {
		case "osd":
			n, err := strconv.Atoi(id)
			if err != nil {
				// An OSD Ceph cannot be asked about must not be drained unchecked.
				blockers = append(blockers, fmt.Sprintf("OSD pod %s has no numeric ceph-osd-id label, so Ceph cannot be asked whether it can stop", pod.Name))
				continue
			}
			inspect.OSDs = append(inspect.OSDs, n)
		case "mon":
			inspect.Mons = append(inspect.Mons, id)
		case "mds":
			inspect.MDS = append(inspect.MDS, id)
		case "mgr":
			mgrIDs[id] = true
		}
		st.Daemons = append(st.Daemons, nodemaint.Daemon{Type: typ, ID: id, Pod: pod.Name, Verdict: nodemaint.VerdictOK})
	}
	sort.Slice(st.Daemons, func(a, b int) bool {
		x, y := st.Daemons[a], st.Daemons[b]
		if x.Type != y.Type {
			return x.Type < y.Type
		}
		return x.ID < y.ID
	})
	slices.Sort(inspect.OSDs)
	slices.Sort(inspect.Mons)
	slices.Sort(inspect.MDS)
	return inspect, mgrIDs, blockers
}

// setVerdict records Ceph's verdict on the node's daemons of a type that match.
func setVerdict(st *nodemaint.Status, typ, reason, verdict string, match func(d nodemaint.Daemon) bool) {
	for i := range st.Daemons {
		if st.Daemons[i].Type == typ && match(st.Daemons[i]) {
			st.Daemons[i].Verdict, st.Daemons[i].Reason = verdict, reason
		}
	}
}

func anyDaemon(nodemaint.Daemon) bool { return true }

// osdBlockers is criterion 2: the node's OSDs stop only when Ceph says every
// PG stays active.
func osdBlockers(st *nodemaint.Status, inspect nodemaint.InspectRequest, facts *nodemaint.CephFacts) []string {
	if len(inspect.OSDs) == 0 {
		return nil
	}
	v := facts.OSDOkToStop
	if v == nil {
		setVerdict(st, "osd", "no answer from Ceph", nodemaint.VerdictBlocks, anyDaemon)
		return []string{"Ceph gave no answer to whether the node's OSDs can stop"}
	}
	if v.OK {
		return nil
	}
	msg := "Ceph says the node's OSDs cannot all stop"
	if len(v.BadPGs) > 0 {
		msg += ": placement groups that would become inactive: " + strings.Join(limit(v.BadPGs, nodemaint.MaxListed), ", ")
		if more := v.More + max(0, len(v.BadPGs)-nodemaint.MaxListed); more > 0 {
			msg += fmt.Sprintf(" and %d more", more)
		}
	} else if v.Detail != "" {
		msg += ": " + truncate(v.Detail, maxStatusMessageLen)
	}
	setVerdict(st, "osd", "stopping them would make placement groups inactive", nodemaint.VerdictBlocks, anyDaemon)
	return []string{msg}
}

// monBlockers is criterion 3: the monitors left in quorum stay a majority.
func monBlockers(st *nodemaint.Status, inspect nodemaint.InspectRequest, facts *nodemaint.CephFacts) []string {
	if len(inspect.Mons) == 0 {
		return nil
	}
	v := facts.MonOkToStop
	if v == nil {
		setVerdict(st, "mon", "no answer from Ceph", nodemaint.VerdictBlocks, anyDaemon)
		return []string{"Ceph gave no answer to whether the node's monitors can stop"}
	}
	if v.OK {
		return nil
	}
	setVerdict(st, "mon", fmt.Sprintf("only %d would remain in quorum", v.Remaining), nodemaint.VerdictBlocks, anyDaemon)
	return []string{fmt.Sprintf("Stopping the node's monitors would leave %d of %d monitors in quorum, short of a majority", v.Remaining, len(facts.MonMap))}
}

// lossBlockers is criterion 4: an OSD down or out elsewhere, an inactive PG
// or HEALTH_ERR block; a HEALTH_WARN cluster lists its checks as notes.
func lossBlockers(inspect nodemaint.InspectRequest, facts *nodemaint.CephFacts) (blockers, notes []string) {
	onNode := map[int]bool{}
	for _, id := range inspect.OSDs {
		onNode[id] = true
	}
	var unwell []string
	for _, o := range facts.OSDs {
		if !onNode[o.ID] && (!o.Up || !o.In) {
			unwell = append(unwell, fmt.Sprintf("osd.%d", o.ID))
		}
	}
	if len(unwell) > 0 {
		blockers = append(blockers, fmt.Sprintf("OSDs elsewhere are down or out (%s): stopping this node would add to a loss Ceph has not recovered from", names(unwell)))
	}
	if facts.Inactive > 0 {
		blockers = append(blockers, fmt.Sprintf("%d placement group(s) are already inactive (%s)", facts.Inactive, names(facts.InactivePGs)))
	}
	switch facts.Health {
	case "HEALTH_ERR":
		blockers = append(blockers, "Ceph is HEALTH_ERR: stopping this node would add to a loss Ceph has not recovered from")
	case "HEALTH_WARN":
		for _, check := range facts.Checks {
			notes = append(notes, "Ceph health check "+check)
		}
		if len(facts.Checks) == 0 {
			notes = append(notes, "Ceph is HEALTH_WARN")
		}
	}
	return blockers, notes
}

// mdsNotes is the MDS half of criterion 10: an MDS with no standby to take
// over is a note.
func mdsNotes(st *nodemaint.Status, inspect nodemaint.InspectRequest, facts *nodemaint.CephFacts) []string {
	var notes []string
	for _, id := range inspect.MDS {
		if v, ok := facts.MDSOkToStop[id]; !ok || !v.OK {
			notes = append(notes, fmt.Sprintf("MDS %s cannot stop without losing its file system's service: no standby takes over", id))
			setVerdict(st, "mds", "no standby to take over", nodemaint.VerdictNote, func(d nodemaint.Daemon) bool { return d.ID == id })
		}
	}
	return notes
}

// mgrNotes is the manager half of criterion 10: the active manager with no
// standby up is a note.
func mgrNotes(st *nodemaint.Status, mgrIDs map[string]bool, facts *nodemaint.CephFacts) []string {
	var notes []string
	for id := range mgrIDs {
		if id == facts.MgrActive && facts.MgrStandbys == 0 {
			notes = append(notes, fmt.Sprintf("The active manager %s has no standby up: the dashboard and orchestrator are unavailable while it is down", id))
			setVerdict(st, "mgr", "active manager with no standby", nodemaint.VerdictNote, func(d nodemaint.Daemon) bool { return d.ID == id })
		}
	}
	return notes
}

func limit(s []string, n int) []string {
	if len(s) > n {
		return s[:n]
	}
	return s
}

// gatewayNotes names each object store whose only running gateway is on the
// node.
func (c *Controller) gatewayNotes(ctx context.Context, req *v1.NodeMaintenanceRequest, nodePods []corev1.Pod) []string {
	onNode := map[string]bool{}
	for i := range nodePods {
		p := &nodePods[i]
		if p.Namespace == req.Namespace && p.Labels["app"] == "rook-ceph-rgw" && !terminalPod(p) {
			onNode[label(p, "rook_object_store", "rgw")] = true
		}
	}
	if len(onNode) == 0 {
		return nil
	}
	gateways, err := listPaged(ctx, "the object gateways", nodemaint.MaxNodePods, func(o metav1.ListOptions) ([]corev1.Pod, string, error) {
		o.LabelSelector = "app=rook-ceph-rgw"
		l, err := c.kube.CoreV1().Pods(req.Namespace).List(ctx, o)
		if err != nil {
			return nil, "", err
		}
		return l.Items, l.Continue, nil
	})
	if err != nil {
		return []string{"The object gateways cannot be listed, so the object stores that depend on this node are unknown"}
	}
	elsewhere := map[string]bool{}
	for i := range gateways {
		g := &gateways[i]
		if g.Labels["app"] == "rook-ceph-rgw" && g.Spec.NodeName != req.Node && g.Status.Phase == corev1.PodRunning && g.DeletionTimestamp == nil {
			elsewhere[label(g, "rook_object_store", "rgw")] = true
		}
	}
	var out []string
	for store := range onNode {
		if !elsewhere[store] {
			out = append(out, fmt.Sprintf("Object store %s has no other running gateway: it is unavailable while this node is down", store))
		}
	}
	sort.Strings(out)
	return out
}

// pdbRecord is a disruption budget as the plan reads it.
type pdbRecord struct {
	ns, name string
	selector labels.Selector
	allowed  int
	problem  string
}
