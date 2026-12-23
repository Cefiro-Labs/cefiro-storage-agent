package mountmaintenance

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kube"
	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/cephx"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/nodemaint"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
)

var clusterGVR = schema.GroupVersionResource{Group: "ceph.rook.io", Version: "v1", Resource: "cephclusters"}

type inventory struct {
	status      cephx.MountMaintenance
	fingerprint string
	// pods are every listed pod, as records, sorted by namespace/name.
	pods   []podRecord
	claims map[string]bool
	owners []ownerState
	// boundClaims indexes the claims listed once per inventory by
	// namespace/name; secrets caches each referenced Secret read, error
	// included, so volumes sharing a credential cost one GET.
	boundClaims map[string]claimRecord
	secrets     map[string]secretRead
	// unread is the first read that did not answer behind a blocker: a plan
	// shows the blocker, and a step reads again (criterion 47).
	unread error
	// identities and credentials are what the fingerprint covers, kept to
	// compute it in a journal's own format.
	identities  []nodeIdentity
	credentials []credential
}

// block records a plan blocker; a plan with any is not startable.
func (i *inventory) block(message string) {
	i.status.Blockers = append(i.status.Blockers, message)
}

// fingerprintVersion is the format of the fingerprint this agent writes.
// Changing what enters it (nodeIdentity, credential, their JSON or order)
// needs a new format, kept next to the old ones in fingerprintAt, so the
// journals written before keep their meaning; TestFingerprintFormatOneIsPinned
// fails otherwise.
const fingerprintVersion = 1

// fingerprintAt is the inventory's fingerprint in format version (0 is a
// journal written before formats were recorded, format 1), or false when this
// agent does not know that format.
func (i *inventory) fingerprintAt(version int) (string, bool) {
	switch version {
	case 0, 1:
		return fingerprint([]any{i.status.ClusterUID, i.status.Generation, i.identities, i.credentials}), true
	}
	return "", false
}

// credential identifies what CSI stages a volume with: the Secret object and a
// digest of its data. Metadata-only updates (labels, resourceVersion) do not
// change it.
type credential struct{ Namespace, Name, UID, Data, User string }
type volumeIdentity struct {
	Name, UID, Claim, ClaimUID, Handle, Driver string
	Credentials                                []credential
}
type nodeIdentity struct{ Name, UID, Boot, Kernel string }

// inventory reads the live cluster. starting is a plan a start may write;
// operation is the journal's own operation, whose node marker is accepted ("" for
// a new plan, which accepts none).
func (c *Controller) inventory(ctx context.Context, req *v1.CephxMountMaintenanceRequest, starting bool, operation string) (*inventory, error) {
	i := &inventory{status: cephx.MountMaintenance{Protocol: 1, ClusterUID: req.ClusterUid, Generation: req.Generation, Phase: "ready", Blockers: []string{}, Nodes: []cephx.MountNode{}}, claims: map[string]bool{}}
	if !c.config.Enabled {
		i.block("Enable mountMaintenance.enabled in the agent Helm release to authorize host inspection and node maintenance")
	}
	if err := c.inspectCluster(ctx, req, i); err != nil {
		return nil, err
	}
	identities, err := c.inventoryNodes(ctx, i, operation)
	if err != nil {
		return nil, err
	}
	volumes, err := c.inventoryVolumes(ctx, req, i)
	if err != nil {
		return nil, err
	}
	if err := c.inventoryWorkloads(ctx, req, i, starting); err != nil {
		return nil, err
	}
	if starting && c.config.Enabled {
		c.inspectDisruptionBudgets(ctx, i)
		c.inspectReturningConsumers(ctx, req, i)
	}
	slices.SortFunc(i.owners, func(a, b ownerState) int { return strings.Compare(string(a.UID), string(b.UID)) })
	if i.status.VolumeCount > 0 {
		if message := csiBlocker(i.pods); message != "" {
			i.block(message)
		}
	}
	// The fingerprint binds a running or completed operation to what can make
	// its evidence incomplete: every node identity (a node outside the plan may
	// be a re-registered host still holding mounts staged with a previous key)
	// and the distinct credentials referenced by managed volumes. Individual
	// volumes are left out: each step's live inventory blocks on any volume
	// without a current credential, so another valid volume cannot introduce a
	// previous-key mount. The review token still binds every approved volume.
	i.identities, i.credentials = identities, distinctCredentials(volumes)
	i.fingerprint, _ = i.fingerprintAt(fingerprintVersion)
	i.status.ReviewToken = fingerprint([]any{i.fingerprint, volumes, i.status.Nodes, i.owners})
	if starting {
		c.inspectJournalBudget(req, i)
	}
	i.status.CanStart = len(i.status.Blockers) == 0
	if !i.status.CanStart {
		i.status.Phase = "blocked"
	}
	return i, nil
}

func distinctCredentials(volumes []volumeIdentity) []credential {
	out := []credential{}
	for _, v := range volumes {
		for _, c := range v.Credentials {
			if !slices.Contains(out, c) {
				out = append(out, c)
			}
		}
	}
	slices.SortFunc(out, func(a, b credential) int {
		return strings.Compare(a.Namespace+"/"+a.Name+"/"+a.UID+"/"+a.Data, b.Namespace+"/"+b.Name+"/"+b.UID+"/"+b.Data)
	})
	return out
}

// inventoryPageSize is the page every inventory list asks for, client-go's
// and kubectl's default chunk size. Each action lists every pod, claim and
// volume afresh; at the spec's bounds pages of 200 took about 125 sequential
// round trips per action.
const inventoryPageSize = 500

// boundedList reads a complete list page by page (kube.ForEachPage). get
// projects each page to what the inventory keeps, so one page of full objects
// is held at a time. A list longer than limit, a failed page or a repeated
// continue token fails it: a partial list is never an inventory.
func boundedList[T any](ctx context.Context, limit int, get func(metav1.ListOptions) ([]T, string, error)) ([]T, error) {
	var out []T
	err := kube.ForEachPage(ctx, metav1.ListOptions{Limit: inventoryPageSize}, func(_ context.Context, o metav1.ListOptions) (*listPage[T], error) {
		items, next, err := get(o)
		if err != nil {
			return nil, err
		}
		return &listPage[T]{items: items, next: next}, nil
	}, func(page *listPage[T]) error {
		out = append(out, page.items...)
		if len(out) > limit {
			return errInventoryLimit
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// errInventoryLimit is a list longer than its bound: it was read, and reading
// it again changes nothing.
var errInventoryLimit = errors.New("inventory limit exceeded")

// listPage is one projected page of a boundedList.
type listPage[T any] struct {
	items []T
	next  string
}

func (p *listPage[T]) GetContinue() string { return p.next }

// podRecord is what maintenance keeps of a listed pod. Each page is
// projected as it arrives: the inventory holds up to 10,000 pods, and full
// objects (spec, status, managedFields) cost hundreds of MB at that bound.
type podRecord struct {
	namespace, name, nodeName string
	key                       string // namespace/name
	uid                       types.UID
	phase                     corev1.PodPhase
	terminating               bool // deletionTimestamp is set
	readyCondition            bool // the pod's Ready condition is True
	controller                *metav1.OwnerReference
	// claims are the namespace/name keys of the claims the pod mounts, a
	// generic ephemeral volume's claim being named "<pod>-<volume>".
	claims                 []string
	labels                 map[string]string
	mirror                 bool // kubernetes.io/config.mirror is set
	toleratesUnschedulable bool
	// cephCSI holds, for each container of the cephcsi image repository, the
	// image its Ready, running status reports, or "" (runningImage).
	cephCSI []string
}

func newPodRecord(p *corev1.Pod) podRecord {
	r := podRecord{
		namespace: p.Namespace, name: p.Name, nodeName: p.Spec.NodeName, key: p.Namespace + "/" + p.Name,
		uid: p.UID, phase: p.Status.Phase, terminating: p.DeletionTimestamp != nil,
		controller: metav1.GetControllerOf(p), labels: p.Labels,
		mirror: p.Annotations["kubernetes.io/config.mirror"] != "", toleratesUnschedulable: toleratesUnschedulable(p),
	}
	for _, s := range p.Status.Conditions {
		if s.Type == corev1.PodReady {
			r.readyCondition = s.Status == corev1.ConditionTrue
			break
		}
	}
	for _, v := range p.Spec.Volumes {
		if v.PersistentVolumeClaim != nil {
			r.claims = append(r.claims, p.Namespace+"/"+v.PersistentVolumeClaim.ClaimName)
		}
		if v.Ephemeral != nil {
			r.claims = append(r.claims, p.Namespace+"/"+p.Name+"-"+v.Name)
		}
	}
	for _, container := range p.Spec.Containers {
		// Match the image repository, not the registry organization: the
		// cephcsi organization also publishes the independently versioned operator.
		image, _, _ := strings.Cut(container.Image, "@")
		repository := image[strings.LastIndex(image, "/")+1:]
		repository, _, _ = strings.Cut(repository, ":")
		if repository == "cephcsi" {
			r.cephCSI = append(r.cephCSI, runningImage(p, container.Name))
		}
	}
	return r
}

// podRecords projects a listed page.
func podRecords(pods []corev1.Pod) []podRecord {
	out := make([]podRecord, len(pods))
	for n := range pods {
		out[n] = newPodRecord(&pods[n])
	}
	return out
}

// claimRecord is what maintenance keeps of a listed claim.
type claimRecord struct {
	key        string // namespace/name
	uid        types.UID
	volumeName string
}

func terminalPod(p *podRecord) bool {
	return p.phase == corev1.PodSucceeded || p.phase == corev1.PodFailed
}
func podReady(p *podRecord) bool {
	return !p.terminating && p.readyCondition
}
func nodeReady(n corev1.Node) bool {
	for _, s := range n.Status.Conditions {
		if s.Type == corev1.NodeReady {
			return s.Status == corev1.ConditionTrue
		}
	}
	return false
}

// usesClaims reports whether a pod mounts one of claims, directly or through
// a generic ephemeral volume, whose claim Kubernetes names "<pod>-<volume>".
func usesClaims(p *podRecord, claims map[string]bool) bool {
	for _, claim := range p.claims {
		if claims[claim] {
			return true
		}
	}
	return false
}

const incompatibleCSI = "Running Ceph-CSI containers must report a compatible version (3.17.1+) before maintenance"

// csiBlocker says why the running Ceph-CSI containers are not verified as
// 3.17.1+, or returns "" when they are. The version comes only from the
// running image's tag: an image without one (a digest-only pin, or an image
// ID) is never taken as compatible.
func csiBlocker(pods []podRecord) string {
	found := false
	for n := range pods {
		p := &pods[n]
		if terminalPod(p) {
			continue
		}
		for _, running := range p.cephCSI {
			found = true
			if running != "" && imageTag(running) == "" {
				return "Ceph-CSI image " + running + " reports no version tag; maintenance cannot verify CSI 3.17.1+"
			}
			if !compatibleCSIImage(running) {
				return incompatibleCSI
			}
		}
	}
	if !found {
		return incompatibleCSI
	}
	return ""
}

// runningImage is the image a Ready, running container reports, or "".
func runningImage(p *corev1.Pod, name string) string {
	running := ""
	for _, status := range p.Status.ContainerStatuses {
		if status.Name == name && status.Ready && status.State.Running != nil && status.ImageID != "" {
			running = status.Image
		}
	}
	return running
}

// imageTag is the tag of an image reference, or "" when it has none: a
// digest-only reference, a registry port with no tag, or an image ID.
func imageTag(ref string) string {
	if strings.HasPrefix(ref, "sha256:") {
		return ""
	}
	name, _, _ := strings.Cut(ref, "@")
	name = name[strings.LastIndex(name, "/")+1:]
	_, tag, _ := strings.Cut(name, ":")
	return tag
}

// csiVersionTag is a whole semver tag: core, optional prerelease, optional build metadata.
var csiVersionTag = regexp.MustCompile(`^v?(\d+)\.(\d+)\.(\d+)(?:-([0-9A-Za-z.-]+))?(?:\+[0-9A-Za-z.-]+)?$`)

func compatibleCSIImage(running string) bool {
	tag := imageTag(running)
	if tag == "" {
		return false
	}
	m := csiVersionTag.FindStringSubmatch(tag)
	if m == nil {
		return false
	}
	major, _ := strconv.Atoi(m[1])
	minor, _ := strconv.Atoi(m[2])
	patch, _ := strconv.Atoi(m[3])
	if major < 3 || major == 3 && (minor < 17 || minor == 17 && patch < 1) {
		return false
	}
	// A prerelease of the minimum precedes it.
	if m[4] != "" && major == 3 && minor == 17 && patch == 1 {
		return false
	}
	return true
}

// cephReadTimeout bounds the inventory's one Ceph read: a new connection and
// two queries, which a busy cluster may take many seconds to answer.
const cephReadTimeout = 20 * time.Second

func (c *Controller) inspectCluster(ctx context.Context, req *v1.CephxMountMaintenanceRequest, i *inventory) error {
	cluster, err := c.dynamic.Resource(clusterGVR).Namespace(req.Namespace).Get(ctx, req.ClusterName, metav1.GetOptions{})
	if err != nil {
		return unread(err, "live CephCluster unavailable")
	}
	generation, _, _ := unstructured.NestedInt64(cluster.Object, "status", "cephx", "csi", "keyGeneration")
	requested, _, _ := unstructured.NestedInt64(cluster.Object, "spec", "security", "cephx", "csi", "keyGeneration")
	keep, _, _ := unstructured.NestedInt64(cluster.Object, "spec", "security", "cephx", "csi", "keepPriorKeyCountMax")
	if string(cluster.GetUID()) != req.ClusterUid || generation != req.Generation || requested != generation || keep < 1 {
		i.block("CSI rotation must be complete with previous keys retained and the same physical cluster identity")
	}
	if c.inspector == nil {
		return fmt.Errorf("ceph health verification unavailable")
	}
	// Monitors that do not answer take only part of the action's time: a
	// cancellation, which needs no Ceph, waits for its turn meanwhile.
	inspectCtx, cancel := context.WithTimeout(ctx, cephReadTimeout)
	defer cancel()
	raw, err := c.inspector.InspectCephx(inspectCtx, req.Namespace)
	if err != nil {
		const unavailable = "ceph health and key verification unavailable"
		var answered interface{ CephAnswered() bool }
		if errors.As(err, &answered) && answered.CephAnswered() {
			return errors.New(unavailable)
		}
		return &readError{message: unavailable, cause: err}
	}
	inspectCSIKeys(raw, req.Generation, i)
	return nil
}

func inspectCSIKeys(raw string, generation int64, i *inventory) {
	var keys cephx.Inventory
	if json.Unmarshal([]byte(raw), &keys) != nil || (keys.HealthStatus != "HEALTH_OK" && keys.HealthStatus != "HEALTH_WARN") {
		i.block("Ceph health status is unavailable; upgrade the connected agent")
	}
	for _, code := range keys.HealthChecks {
		// A warning Ceph reports muted is out of its overall status: the
		// operator accepted it. HEALTH_ERR fails the status check above.
		if slices.Contains(keys.MutedHealthChecks, code) {
			continue
		}
		if code != "AUTH_INSECURE_CLIENT_KEY_TYPE" && code != "AUTH_INSECURE_KEYS_ALLOWED" && code != "AUTH_INSECURE_KEYS_CREATABLE" {
			i.block("Resolve Ceph health check " + code + " before node maintenance")
		}
	}
	if !currentCSIIdentities(keys, generation) {
		i.block("Current CSI identities must all use AES256K without pending keys")
	}
}

func currentCSIIdentities(keys cephx.Inventory, generation int64) bool {
	for _, name := range []string{"csi-rbd-node", "csi-rbd-provisioner", "csi-cephfs-node", "csi-cephfs-provisioner"} {
		found := 0
		for _, entity := range keys.Entities {
			if entity.Name == fmt.Sprintf("client.%s.%d", name, generation) && entity.KeyType == "aes256k" && entity.PendingKeyType == "none" {
				found++
			}
		}
		if found != 1 {
			return false
		}
	}
	return true
}

func (c *Controller) inventoryNodes(ctx context.Context, i *inventory, operation string) ([]nodeIdentity, error) {
	nodes, err := c.listNodes(ctx)
	const unavailable = "complete node inventory unavailable (maximum 256 nodes)"
	if err != nil {
		return nil, unread(err, unavailable)
	}
	if len(nodes) == 0 {
		return nil, errors.New(unavailable)
	}
	slices.SortFunc(nodes, func(a, b corev1.Node) int { return strings.Compare(a.Name, b.Name) })
	identities := []nodeIdentity{}
	for _, node := range nodes {
		identities = append(identities, inventoryNode(i, node, operation))
	}
	return identities, nil
}

func inventoryNode(i *inventory, node corev1.Node, operation string) nodeIdentity {
	// cordon refuses another operation's node only when the run reaches it,
	// after evicting the earlier nodes' workloads: block before any of that.
	if marker := node.Annotations[ownerAnnotation]; marker != "" && marker != operation {
		i.block("Node " + node.Name + " carries the " + ownerAnnotation + " marker of maintenance operation " + marker +
			": once that operation no longer runs, remove the annotation and restore the node's scheduling by hand (kubectl uncordon " + node.Name + " if that operation cordoned it), then refresh the plan")
	}
	// One maintenance per agent (docs/specs/node-maintenance.md, D5): a node
	// under node maintenance blocks the plan and every step, before any cordon.
	if operation := node.Annotations[nodemaint.MarkerAnnotation]; operation != "" {
		i.block("Node " + node.Name + " carries the " + nodemaint.MarkerAnnotation + " marker of node maintenance operation " + operation +
			": mount maintenance and node maintenance exclude each other, so finish or cancel that node maintenance first, then refresh the plan")
	}
	if !nodeReady(node) {
		i.block("Node " + node.Name + " is not Ready")
	}
	if node.Status.NodeInfo.OperatingSystem != "linux" || !compatibleKernel(node.Status.NodeInfo.KernelVersion, false) {
		i.block("Node " + node.Name + " requires a Linux kernel supporting AES256K (7.0+)")
	}
	if node.UID == "" || node.Status.NodeInfo.BootID == "" {
		i.block("Node " + node.Name + " has no verified boot identity")
	}
	i.status.Nodes = append(i.status.Nodes, cephx.MountNode{Name: node.Name, UID: string(node.UID), BootID: node.Status.NodeInfo.BootID, Phase: "pending", Workloads: []string{}, WasUnschedulable: node.Spec.Unschedulable})
	return nodeIdentity{node.Name, string(node.UID), node.Status.NodeInfo.BootID, node.Status.NodeInfo.KernelVersion}
}

func (c *Controller) inventoryVolumes(ctx context.Context, req *v1.CephxMountMaintenanceRequest, i *inventory) ([]volumeIdentity, error) {
	pvs, err := boundedList(ctx, 5000, func(o metav1.ListOptions) ([]corev1.PersistentVolume, string, error) {
		l, e := c.kube.CoreV1().PersistentVolumes().List(ctx, o)
		if e != nil {
			return nil, "", e
		}
		return l.Items, l.Continue, nil
	})
	if err != nil {
		return nil, unread(err, "complete volume inventory unavailable (maximum 5000 volumes)")
	}
	slices.SortFunc(pvs, func(a, b corev1.PersistentVolume) int { return strings.Compare(a.Name, b.Name) })
	if slices.ContainsFunc(pvs, cephCSIVolume) {
		if err := c.listClaims(ctx, i); err != nil {
			return nil, err
		}
	}
	volumes := []volumeIdentity{}
	for _, pv := range pvs {
		if volume := c.inventoryVolume(ctx, req, i, pv); volume != nil {
			volumes = append(volumes, *volume)
		}
	}
	i.status.VolumeCount = len(volumes)
	return volumes, nil
}

func (c *Controller) inventoryVolume(ctx context.Context, req *v1.CephxMountMaintenanceRequest, i *inventory, pv corev1.PersistentVolume) *volumeIdentity {
	if pv.Status.Phase == corev1.VolumeReleased || pv.Status.Phase == corev1.VolumeAvailable {
		// No pod can consume it; the probes still count any staging it left.
		return nil
	}
	if pv.Spec.CephFS != nil || pv.Spec.RBD != nil {
		i.block("Legacy in-tree Ceph volume " + pv.Name + " is outside verified CSI maintenance")
		return nil
	}
	if !cephCSIVolume(pv) {
		return nil
	}
	cs := pv.Spec.CSI
	if cs.VolumeAttributes["clusterID"] != req.Namespace {
		i.block(cephVolumeLabel + pv.Name + " uses another or an unknown cluster profile; shared-node maintenance requires an explicit plan")
		return nil
	}
	if cs.VolumeAttributes["staticVolume"] == "true" {
		i.block("Static Ceph volume " + pv.Name + " requires independent credential verification")
		return nil
	}
	if pv.Spec.ClaimRef == nil || pv.Spec.ClaimRef.UID == "" {
		i.block(cephVolumeLabel + pv.Name + " has no bound claim identity")
		return nil
	}
	claim, claimUID, ok := i.verifiedVolumeClaim(pv)
	if !ok {
		return nil
	}
	i.claims[claim] = true
	v := volumeIdentity{Name: pv.Name, UID: string(pv.UID), Claim: claim, ClaimUID: claimUID, Handle: cs.VolumeHandle, Driver: cs.Driver, Credentials: []credential{}}
	c.inspectVolumeCredentials(ctx, req, i, pv, &v)
	return &v
}

// cephCSIVolume reports a PV staged by a Ceph CSI driver, whose claim binding
// the inventory verifies.
func cephCSIVolume(pv corev1.PersistentVolume) bool {
	cs := pv.Spec.CSI
	return cs != nil && (strings.HasSuffix(cs.Driver, "rbd.csi.ceph.com") || strings.HasSuffix(cs.Driver, "cephfs.csi.ceph.com"))
}

// listClaims lists every claim once (bounded like the other inventories)
// and indexes it by namespace/name.
func (c *Controller) listClaims(ctx context.Context, i *inventory) error {
	claims, err := boundedList(ctx, 10000, func(o metav1.ListOptions) ([]claimRecord, string, error) {
		l, e := c.kube.CoreV1().PersistentVolumeClaims("").List(ctx, o)
		if e != nil {
			return nil, "", e
		}
		records := make([]claimRecord, len(l.Items))
		for n := range l.Items {
			claim := &l.Items[n]
			records[n] = claimRecord{key: claim.Namespace + "/" + claim.Name, uid: claim.UID, volumeName: claim.Spec.VolumeName}
		}
		return records, l.Continue, nil
	})
	if err != nil {
		return unread(err, "complete claim inventory unavailable (maximum 10000 claims)")
	}
	i.boundClaims = make(map[string]claimRecord, len(claims))
	for _, claim := range claims {
		i.boundClaims[claim.key] = claim
	}
	return nil
}

// verifiedVolumeClaim is the namespace/name and UID of the claim a volume is
// bound to, when the listed claim names the volume back with the UID the
// volume recorded; otherwise the volume blocks the plan.
func (i *inventory) verifiedVolumeClaim(pv corev1.PersistentVolume) (string, string, bool) {
	claim := pv.Spec.ClaimRef.Namespace + "/" + pv.Spec.ClaimRef.Name
	actual, ok := i.boundClaims[claim]
	if !ok || actual.uid != pv.Spec.ClaimRef.UID || actual.volumeName != pv.Name {
		i.block(cephVolumeLabel + pv.Name + " has an unverified claim binding")
		return "", "", false
	}
	return claim, string(actual.uid), true
}

func (c *Controller) inspectVolumeCredentials(ctx context.Context, req *v1.CephxMountMaintenanceRequest, i *inventory, pv corev1.PersistentVolume, v *volumeIdentity) {
	cs := pv.Spec.CSI
	expected := fmt.Sprintf("csi-rbd-node.%d", req.Generation)
	if strings.HasSuffix(cs.Driver, "cephfs.csi.ceph.com") {
		expected = fmt.Sprintf("csi-cephfs-node.%d", req.Generation)
	}
	if cs.NodeStageSecretRef == nil {
		i.block(cephVolumeLabel + pv.Name + " has no CSI staging credential reference")
	}
	for _, ref := range []*corev1.SecretReference{cs.NodeStageSecretRef, cs.NodePublishSecretRef} {
		if ref == nil {
			continue
		}
		secret, e := c.inventorySecret(ctx, i, ref)
		if apierrors.IsForbidden(e) {
			// The chart grants Secret reads by name; a StorageClass may name
			// its own CSI Secret.
			i.block(cephVolumeLabel + pv.Name + " references CSI Secret " + ref.Namespace + "/" + ref.Name +
				" that the agent may not read: add " + ref.Name + " to rbac.extraSecretNames in the agent Helm release (or set rbac.readAllSecrets=true)")
			continue
		}
		if e != nil {
			if read := unread(e, cephVolumeLabel+pv.Name+" references CSI Secret "+ref.Namespace+"/"+ref.Name+" that could not be read"); unanswered(read) {
				i.block(read.Error())
				i.unread = cmp.Or(i.unread, read)
				continue
			}
		}
		if e != nil || string(secret.Data["userID"]) != expected || len(secret.Data["userKey"]) == 0 {
			i.block(cephVolumeLabel + pv.Name + " does not reference the current CSI node identity")
			continue
		}
		v.Credentials = append(v.Credentials, credential{ref.Namespace, ref.Name, string(secret.UID), fingerprint(secret.Data), expected})
	}
}

// inventorySecret reads a referenced Secret once per inventory. A failed read
// is remembered too, so every volume referencing it blocks with the same error.
func (c *Controller) inventorySecret(ctx context.Context, i *inventory, ref *corev1.SecretReference) (*corev1.Secret, error) {
	key := ref.Namespace + "/" + ref.Name
	if read, ok := i.secrets[key]; ok {
		return read.secret, read.err
	}
	if i.secrets == nil {
		i.secrets = map[string]secretRead{}
	}
	secret, err := c.kube.CoreV1().Secrets(ref.Namespace).Get(ctx, ref.Name, metav1.GetOptions{})
	i.secrets[key] = secretRead{secret: secret, err: err}
	return secret, err
}

// secretRead is one Secret read of an inventory.
type secretRead struct {
	secret *corev1.Secret
	err    error
}

func (c *Controller) inventoryWorkloads(ctx context.Context, req *v1.CephxMountMaintenanceRequest, i *inventory, starting bool) error {
	var err error
	i.pods, err = boundedList(ctx, 10000, func(o metav1.ListOptions) ([]podRecord, string, error) {
		l, e := c.kube.CoreV1().Pods("").List(ctx, o)
		if e != nil {
			return nil, "", e
		}
		return podRecords(l.Items), l.Continue, nil
	})
	if err != nil {
		return unread(err, "complete workload inventory unavailable (maximum 10000 pods)")
	}
	slices.SortFunc(i.pods, func(a, b podRecord) int { return strings.Compare(a.key, b.key) })
	ownerMap := map[types.UID]ownerState{}
	for n := range i.pods {
		c.inventoryWorkload(req, i, starting, ownerMap, &i.pods[n])
	}
	for _, o := range ownerMap {
		i.owners = append(i.owners, o)
	}
	return nil
}

func (c *Controller) inventoryWorkload(req *v1.CephxMountMaintenanceRequest, i *inventory, starting bool, ownerMap map[types.UID]ownerState, pod *podRecord) {
	if !usesClaims(pod, i.claims) || terminalPod(pod) {
		return
	}
	c.inventoryWorkloadOwner(req, i, ownerMap, pod)
	if starting && (pod.nodeName == "" || !podReady(pod)) {
		i.block("Workload " + pod.key + " must be scheduled and Ready before starting")
	}
	for n := range i.status.Nodes {
		if i.status.Nodes[n].Name == pod.nodeName {
			i.status.Nodes[n].Workloads = append(i.status.Nodes[n].Workloads, pod.key)
		}
	}
}

// maintainedOwner is the controller of a consumer the workflow drains: a
// ReplicaSet or StatefulSet outside the storage and agent namespaces, or nil.
func (c *Controller) maintainedOwner(req *v1.CephxMountMaintenanceRequest, pod *podRecord) *metav1.OwnerReference {
	owner := pod.controller
	if pod.namespace == req.Namespace || pod.namespace == c.config.Namespace || pod.mirror || owner == nil || (owner.Kind != "ReplicaSet" && owner.Kind != "StatefulSet") {
		return nil
	}
	return owner
}

func (c *Controller) inventoryWorkloadOwner(req *v1.CephxMountMaintenanceRequest, i *inventory, ownerMap map[types.UID]ownerState, pod *podRecord) {
	owner := c.maintainedOwner(req, pod)
	if owner == nil {
		i.block("Workload " + pod.key + " needs a separate maintenance plan (storage/agent pod or unsupported controller)")
	} else {
		o := ownerMap[owner.UID]
		o.Namespace = pod.namespace
		o.Name = owner.Name
		o.Kind = owner.Kind
		o.UID = owner.UID
		if podReady(pod) {
			o.Ready++
		}
		ownerMap[owner.UID] = o
	}
}

// controllerCheckReuse is how long status reuses a controller read that
// added no blocker (criterion 36).
const controllerCheckReuse = time.Minute

// inspectReturningConsumers blocks a plan whose consumer a cordon cannot keep
// off its node: one that tolerates the unschedulable taint, or whose
// controller sets spec.nodeName in its pod template. Every eviction would
// only bring the replacement back. Each controller is read once per
// inventory. status, which the panel polls, reuses for
// controllerCheckReuse a read that added no blocker (the controller is gone,
// replaced, or its template sets no nodeName); a read that blocks is repeated,
// so a fixed template shows at once, and start reads every controller, so a
// template pinned since the last read still refuses it.
func (c *Controller) inspectReturningConsumers(ctx context.Context, req *v1.CephxMountMaintenanceRequest, i *inventory) {
	read := map[types.UID]bool{}
	now := c.now()
	// Reads younger than controllerCheckReuse stay, those of owners this
	// inventory does not list (another CephCluster's) included.
	checked := map[types.UID]time.Time{}
	c.mu.Lock()
	for uid, at := range c.controllersChecked {
		if now.Sub(at) < controllerCheckReuse {
			checked[uid] = at
		}
	}
	c.mu.Unlock()
	defer func() {
		c.mu.Lock()
		c.controllersChecked = checked
		c.mu.Unlock()
	}()
	for n := range i.pods {
		pod := &i.pods[n]
		if !usesClaims(pod, i.claims) || terminalPod(pod) {
			continue
		}
		owner := c.maintainedOwner(req, pod)
		if owner == nil {
			continue // already blocked as needing a separate plan
		}
		if pod.toleratesUnschedulable {
			i.block("Workload " + pod.key + " tolerates the " + corev1.TaintNodeUnschedulable + " taint: a cordon cannot keep its replacement off the node, so it needs a separate maintenance plan")
		}
		if read[owner.UID] {
			continue
		}
		read[owner.UID] = true
		if _, ok := checked[owner.UID]; ok && req.Action != "start" {
			continue
		}
		delete(checked, owner.UID)
		name := owner.Kind + " " + pod.namespace + "/" + owner.Name
		spec, err := c.readController(ctx, pod.namespace, owner.Name, owner.Kind)
		switch {
		case apierrors.IsNotFound(err) || (err == nil && spec.uid != owner.UID):
			// No controller, no replacement.
			checked[owner.UID] = now
		case err != nil:
			i.block("Workload controller " + name + " cannot be read to verify that a cordon keeps its replacements off the node")
		case spec.nodeName != "":
			i.block("Workload controller " + name + " sets spec.nodeName in its pod template: its replacements bypass the cordon and return to the node, so it needs a separate maintenance plan")
		default:
			checked[owner.UID] = now
		}
	}
}

// toleratesUnschedulable reports whether a pod tolerates the taint the
// scheduler applies to a cordoned node (node.kubernetes.io/unschedulable,
// NoSchedule, no value), with the rules of Toleration.ToleratesTaint.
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

// controllerSpec is what maintenance reads of a consumer's controller.
type controllerSpec struct {
	uid      types.UID
	replicas *int32
	nodeName string // spec.template.spec.nodeName
}

// readController reads a ReplicaSet or StatefulSet with the base role's get.
func (c *Controller) readController(ctx context.Context, namespace, name, kind string) (controllerSpec, error) {
	switch kind {
	case "ReplicaSet":
		set, err := c.kube.AppsV1().ReplicaSets(namespace).Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			return controllerSpec{}, err
		}
		return controllerSpec{uid: set.UID, replicas: set.Spec.Replicas, nodeName: set.Spec.Template.Spec.NodeName}, nil
	case "StatefulSet":
		set, err := c.kube.AppsV1().StatefulSets(namespace).Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			return controllerSpec{}, err
		}
		return controllerSpec{uid: set.UID, replicas: set.Spec.Replicas, nodeName: set.Spec.Template.Spec.NodeName}, nil
	}
	return controllerSpec{}, fmt.Errorf("unsupported workload controller kind %q", kind)
}

func (c *Controller) inspectDisruptionBudgets(ctx context.Context, i *inventory) {
	budgets, e := boundedList(ctx, 5000, func(o metav1.ListOptions) ([]policyv1.PodDisruptionBudget, string, error) {
		l, e := c.kube.PolicyV1().PodDisruptionBudgets("").List(ctx, o)
		if e != nil {
			return nil, "", e
		}
		return l.Items, l.Continue, nil
	})
	if e != nil {
		i.block("Workload disruption budgets cannot be verified before maintenance")
		return
	}
	// The consumers, per namespace, in inventory order: each budget is matched
	// against its namespace's consumers only, not against every pod.
	consumers := map[string][]*podRecord{}
	for n := range i.pods {
		if pod := &i.pods[n]; usesClaims(pod, i.claims) && !terminalPod(pod) {
			consumers[pod.namespace] = append(consumers[pod.namespace], pod)
		}
	}
	selecting := map[string][]string{}
	for _, budget := range budgets {
		inspectDisruptionBudget(i, budget, consumers[budget.Namespace], selecting)
	}
	// The Eviction API refuses a pod that more than one budget selects. Only a
	// consumer is ever selected.
	for n := range i.pods {
		pod := &i.pods[n]
		if !usesClaims(pod, i.claims) || terminalPod(pod) {
			continue
		}
		names := selecting[pod.key]
		if len(names) > 1 {
			slices.Sort(names)
			i.block("Pod " + pod.key + " is selected by more than one PodDisruptionBudget (" + strings.Join(names, ", ") + "); Kubernetes cannot evict it")
		}
	}
}

// inspectDisruptionBudget blocks once on a budget that allows no eviction of
// a consumer, and records in selecting every consumer the budget selects.
// consumers are the consumers in the budget's namespace.
func inspectDisruptionBudget(i *inventory, budget policyv1.PodDisruptionBudget, consumers []*podRecord, selecting map[string][]string) {
	selector, err := metav1.LabelSelectorAsSelector(budget.Spec.Selector)
	if err != nil {
		i.block("Invalid disruption budget " + budget.Namespace + "/" + budget.Name)
		return
	}
	blocked := false
	for _, pod := range consumers {
		if !selector.Matches(labels.Set(pod.labels)) {
			continue
		}
		selecting[pod.key] = append(selecting[pod.key], budget.Name)
		if !blocked && (budget.Status.ObservedGeneration < budget.Generation || budget.Status.DisruptionsAllowed < 1) {
			blocked = true
			i.block("Disruption budget " + budget.Namespace + "/" + budget.Name + " does not currently allow workload eviction")
		}
	}
}

const cephVolumeLabel = "Ceph volume "
