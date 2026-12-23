package mountmaintenance

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/cephx"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
)

// probeAttempts bounds consecutive failed or expired probes of one node.
const probeAttempts = 3

// A probe's waits are counted in the journal, one per step that observes the
// probe pod, never measured by comparing the agent's clock with the API
// server's timestamps (they run on different hosts). The API worker waits 3 s
// between steps, so n observations span at least 3n seconds by any clock.
const (
	// probeWaitLimit expires a probe still unfinished at its 40th
	// observation: at least 2 minutes. A running probe is also bounded by
	// its 90 s activeDeadlineSeconds, which the kubelet enforces.
	probeWaitLimit = 40
	// probeTerminatingLimit is how many observations a deleted probe may
	// stay terminating: at least its 5 s grace period plus a minute.
	probeTerminatingLimit = 22
)

// errProbeImageChanged is a probe of our own (our label and the recorded UID)
// that runs another agent image: the agent was upgraded during the probe.
var errProbeImageChanged = errors.New("node inspection pod runs another agent image")

func (c *Controller) probe(ctx context.Context, j *journal, node cephx.MountNode) (*MountProbe, error) {
	if j.ProbeDiscard {
		return c.discardProbe(ctx, j)
	}
	if j.ProbeName == "" {
		j.ProbeSerial++
		j.ProbeName = probeName(j, node)
		j.ProbeWaits = 0
		return nil, nil // checkpoint the deterministic identity before creating
	}
	if j.ProbeResult != nil {
		done, err := c.deleteProbe(ctx, j)
		if err != nil || !done {
			return nil, err
		}
		result := j.ProbeResult
		j.ProbeResult = nil
		j.ProbeName = ""
		j.ProbeUID = ""
		j.ProbeFailures = 0
		return result, nil
	}
	pod, err := c.kube.CoreV1().Pods(c.config.Namespace).Get(ctx, j.ProbeName, metav1.GetOptions{})
	if apierrors.IsNotFound(err) && j.ProbeUID != "" {
		// Our probe, observed with its UID, is gone without a result.
		return c.probeFailed(ctx, j, node, "the inspection pod disappeared before its result was read; check for jobs or controllers deleting pods in the agent namespace, and for preemption")
	}
	if apierrors.IsNotFound(err) {
		return c.createProbe(ctx, j, node)
	}
	if err != nil {
		return nil, unread(err, "node inspection pod is unavailable")
	}
	if err := c.validateProbePod(ctx, j, node, pod); errors.Is(err, errProbeImageChanged) {
		return c.probeFailed(ctx, j, node, "the inspection pod runs another agent image (the agent was upgraded during the probe)")
	} else if err != nil {
		return nil, err
	}
	j.ProbeUID = pod.UID
	if pod.Status.Phase != corev1.PodSucceeded && pod.Status.Phase != corev1.PodFailed {
		j.ProbeWaits++
		if j.ProbeWaits >= probeWaitLimit {
			return c.probeFailed(ctx, j, node, fmt.Sprintf("the inspection pod did not finish within %d checks (at least 2 minutes); check scheduling, image pull and admission", probeWaitLimit))
		}
		return nil, nil
	}
	if pod.Status.Phase == corev1.PodFailed {
		return c.probeFailed(ctx, j, node, c.probeFailureReason(ctx, j, pod))
	}
	return c.readProbeResult(ctx, j, node, pod)
}

// probeFailed replaces a verified probe pod that failed or expired: it is
// deleted with its UID precondition and, once observed gone, a probe with a
// fresh identity follows. After probeAttempts consecutive failures on the node
// the failure is returned as a blocker; resume grants new attempts.
func (c *Controller) probeFailed(ctx context.Context, j *journal, node cephx.MountNode, reason string) (*MountProbe, error) {
	j.ProbeFailures++
	j.ProbeDiscard = true
	j.ProbeWaits = 0
	c.log.WarnContext(ctx, "Mount maintenance node inspection failed; replacing the probe", "operation_id", j.Status.OperationID, "node", node.Name, "probe", j.ProbeName, "attempt", j.ProbeFailures, "reason", reason)
	// A deletion that fails is repeated before another probe is created, by the
	// next step or after a resume (discardProbe), and its failure shows there.
	_, err := c.deleteProbe(ctx, j)
	if j.ProbeFailures >= probeAttempts {
		return nil, fmt.Errorf("node inspection on node %s failed %d times (%s); resolve the cause, then resume or cancel", node.Name, j.ProbeFailures, reason)
	}
	return nil, err
}

// discardProbe finishes replacing a failed probe: its identity is cleared only
// after the pod is observed gone, so the next step creates a new one.
func (c *Controller) discardProbe(ctx context.Context, j *journal) (*MountProbe, error) {
	done, err := c.deleteProbe(ctx, j)
	if err != nil || !done {
		return nil, err
	}
	j.ProbeDiscard = false
	j.ProbeName = ""
	j.ProbeUID = ""
	return nil, nil
}

// probeFailureReason reports the error a failed probe wrote for this nonce, if
// any. The text comes from a node, so it is bounded; it never contains keys.
func (c *Controller) probeFailureReason(ctx context.Context, j *journal, pod *corev1.Pod) string {
	data, err := c.readProbeLog(ctx, pod)
	var p MountProbe
	if err != nil || json.Unmarshal(data, &p) != nil || p.Nonce != j.ProbeName || p.Error == "" {
		return "the inspection pod failed"
	}
	return truncate(p.Error, 256)
}

// probeLogLimit bounds what a probe may write: its one JSON line is far
// smaller, and a longer log is refused, never read truncated.
const probeLogLimit = 4096

// errProbeLogTooLong is a probe log past probeLogLimit: it was read, and
// reading it again changes nothing.
var errProbeLogTooLong = fmt.Errorf("node inspection log exceeds %d bytes", probeLogLimit)

// readProbeLog reads the probe container's log, asking for one byte past
// probeLogLimit so that a longer log is seen and refused.
func (c *Controller) readProbeLog(ctx context.Context, pod *corev1.Pod) ([]byte, error) {
	limit := int64(probeLogLimit + 1)
	data, err := c.kube.CoreV1().Pods(c.config.Namespace).GetLogs(pod.Name, &corev1.PodLogOptions{Container: "probe", LimitBytes: &limit}).DoRaw(ctx)
	if err == nil && len(data) > probeLogLimit {
		err = errProbeLogTooLong
	}
	return data, err
}

// probeName is the deterministic name of the journal's current probe. The
// chart's admission policy only admits probe pods with this prefix, and the
// shape probePod builds (docs/specs/mount-maintenance.md#probe-admission-policy,
// testdata/probe-pod-contract.yaml).
func probeName(j *journal, node cephx.MountNode) string {
	return "cefiro-mount-" + fingerprint([]any{j.Status.OperationID, j.ProbeSerial, node.UID})[:24]
}

func probePod(self *corev1.Pod, j *journal, node cephx.MountNode, namespace string) (*corev1.Pod, error) {
	image := ""
	for _, s := range self.Status.ContainerStatuses {
		if s.Name != "agent" {
			continue
		}
		id := strings.TrimPrefix(s.ImageID, "docker-pullable://")
		if strings.Contains(id, "@sha256:") {
			image = id
		}
	}
	if image == "" {
		return nil, fmt.Errorf("running agent must report its immutable image digest before creating inspection pods")
	}
	// No host PID namespace: host processes are read through the read-only
	// hostPath /proc, a procfs instance of the host PID namespace whatever the
	// reader's namespace. Not privileged: mounting the private debugfs needs
	// CAP_SYS_ADMIN outside the runtime's default AppArmor confinement (on
	// SELinux nodes, the spc_t type a privileged container gets), and reading
	// other processes' ns/mnt links needs CAP_SYS_PTRACE. Every other
	// capability is dropped (mount-maintenance, criterion 45). The AppArmor
	// annotation is the form clusters older than 1.30 read.
	return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: j.ProbeName, Namespace: namespace, Labels: map[string]string{helperLabel: j.Status.OperationID},
		Annotations: map[string]string{"container.apparmor.security.beta.kubernetes.io/probe": "unconfined"}}, Spec: corev1.PodSpec{
		NodeName: node.Name, RestartPolicy: corev1.RestartPolicyNever, ActiveDeadlineSeconds: ptr.To(int64(90)), TerminationGracePeriodSeconds: ptr.To(int64(5)),
		AutomountServiceAccountToken: ptr.To(false), ImagePullSecrets: self.Spec.ImagePullSecrets,
		Tolerations: []corev1.Toleration{{Operator: corev1.TolerationOpExists}},
		Containers: []corev1.Container{{Name: "probe", Image: image, ImagePullPolicy: corev1.PullIfNotPresent, Command: []string{"/usr/local/bin/cefiro-storage-agent"}, Args: []string{"--cephx-mount-probe", j.ProbeName},
			SecurityContext: &corev1.SecurityContext{
				Privileged: ptr.To(false), AllowPrivilegeEscalation: ptr.To(false), RunAsUser: ptr.To(int64(0)), ReadOnlyRootFilesystem: ptr.To(true),
				Capabilities:    &corev1.Capabilities{Drop: []corev1.Capability{"ALL"}, Add: []corev1.Capability{"SYS_ADMIN", "SYS_PTRACE"}},
				AppArmorProfile: &corev1.AppArmorProfile{Type: corev1.AppArmorProfileTypeUnconfined},
				SeccompProfile:  &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault},
				SELinuxOptions:  &corev1.SELinuxOptions{Type: "spc_t"},
			},
			Resources:    corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("10m"), corev1.ResourceMemory: resource.MustParse("32Mi")}, Limits: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("100m"), corev1.ResourceMemory: resource.MustParse("128Mi")}},
			VolumeMounts: []corev1.VolumeMount{{Name: "proc", MountPath: "/host-proc", ReadOnly: true}, {Name: "sys", MountPath: "/host-sys", ReadOnly: true}, {Name: "debug", MountPath: probeDebugFS}},
		}}, Volumes: []corev1.Volume{{Name: "proc", VolumeSource: corev1.VolumeSource{HostPath: &corev1.HostPathVolumeSource{Path: "/proc", Type: ptr.To(corev1.HostPathDirectory)}}}, {Name: "sys", VolumeSource: corev1.VolumeSource{HostPath: &corev1.HostPathVolumeSource{Path: "/sys", Type: ptr.To(corev1.HostPathDirectory)}}}, {Name: "debug", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}}},
	}}, nil
}

func (c *Controller) deleteProbe(ctx context.Context, j *journal) (bool, error) {
	if j.ProbeName == "" {
		return true, nil
	}
	p, err := c.kube.CoreV1().Pods(c.config.Namespace).Get(ctx, j.ProbeName, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return true, nil
	}
	if err != nil {
		return false, unread(err, "probe cleanup cannot be verified")
	}
	if p.Labels[helperLabel] != j.Status.OperationID || (j.ProbeUID != "" && p.UID != j.ProbeUID) {
		return false, fmt.Errorf("probe cleanup refused: pod identity changed")
	}
	if p.DeletionTimestamp != nil {
		// The probe tolerates every taint, so on an unreachable node nothing
		// confirms its deletion: say so instead of waiting silently.
		j.ProbeWaits++
		if j.ProbeWaits >= probeTerminatingLimit {
			return false, fmt.Errorf("node inspection pod %s/%s on node %s is still terminating after %d checks; its kubelet does not confirm the deletion: bring the node back, delete its Node object if it is gone for good, or force-delete the pod (kubectl delete pod --force --grace-period=0 -n %s %s), then resume or cancel again", p.Namespace, p.Name, p.Spec.NodeName, j.ProbeWaits, p.Namespace, p.Name)
		}
		return false, nil
	}
	if err := roomForEffect(ctx, j); err != nil {
		return false, err
	}
	uid := p.UID
	if err := c.kube.CoreV1().Pods(c.config.Namespace).Delete(ctx, p.Name, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &uid}}); err != nil && !apierrors.IsNotFound(err) {
		return false, fmt.Errorf("probe cleanup not confirmed")
	}
	j.ProbeWaits = 0
	return false, nil
}

func (c *Controller) createProbe(ctx context.Context, j *journal, node cephx.MountNode) (*MountProbe, error) {
	if j.ProbeUID != "" {
		return nil, fmt.Errorf("probe disappeared before its result was verified")
	}
	spec, e := c.expectedProbe(ctx, j, node, "cannot determine the running agent image for node inspection")
	if e != nil {
		return nil, e
	}
	if e := roomForEffect(ctx, j); e != nil {
		return nil, e
	}
	pod, e := c.kube.CoreV1().Pods(c.config.Namespace).Create(ctx, spec, metav1.CreateOptions{})
	if e != nil {
		return nil, fmt.Errorf("cannot create node inspection pod; check maintenance RBAC and admission policy")
	}
	j.ProbeUID = pod.UID
	return nil, nil
}

// expectedProbe is the probe pod this agent builds for the journal's current
// probe on node, from its own running pod; selfUnavailable is the error when
// that pod cannot be read.
func (c *Controller) expectedProbe(ctx context.Context, j *journal, node cephx.MountNode, selfUnavailable string) (*corev1.Pod, error) {
	self, err := c.kube.CoreV1().Pods(c.config.Namespace).Get(ctx, c.config.PodName, metav1.GetOptions{})
	if err != nil {
		return nil, unread(err, selfUnavailable)
	}
	return probePod(self, j, node, c.config.Namespace)
}

func (c *Controller) validateProbePod(ctx context.Context, j *journal, node cephx.MountNode, pod *corev1.Pod) error {
	expected, err := c.expectedProbe(ctx, j, node, "running agent image identity is unavailable")
	if err != nil {
		return err
	}
	if pod.Labels[helperLabel] != j.Status.OperationID || pod.Spec.NodeName != node.Name || len(pod.Spec.Containers) != 1 || !slices.Equal(pod.Spec.Containers[0].Command, expected.Spec.Containers[0].Command) || !slices.Equal(pod.Spec.Containers[0].Args, expected.Spec.Containers[0].Args) || (j.ProbeUID != "" && pod.UID != j.ProbeUID) {
		return fmt.Errorf("node inspection pod identity changed")
	}
	if pod.Spec.Containers[0].Image != expected.Spec.Containers[0].Image {
		// Only the recorded UID proves the pod ours; it is then replaced, and
		// never trusted, whatever image it runs.
		if j.ProbeUID != "" {
			return errProbeImageChanged
		}
		return fmt.Errorf("node inspection pod identity changed")
	}
	return nil
}

// readProbeResult records a finished probe's result. Its only caller reaches
// it for a Succeeded pod; it still requires one, so evidence is never read
// from a pod in any other phase.
func (c *Controller) readProbeResult(ctx context.Context, j *journal, node cephx.MountNode, pod *corev1.Pod) (*MountProbe, error) {
	data, err := c.readProbeLog(ctx, pod)
	if err != nil {
		return nil, unread(err, "complete node inspection result unavailable")
	}
	var p MountProbe
	if !completeProbeCounters(data) || json.Unmarshal(data, &p) != nil || p.Protocol != 1 || p.Nonce != j.ProbeName || p.BootID != node.BootID || p.CredentialUsers == nil || p.Mounts < 0 || p.RBDDevices < 0 || p.NBDDevices < 0 || p.KernelClients < 0 || p.FuseClients < 0 || p.IdentifiedKernelClients < 0 || p.IdentifiedKernelClients > p.KernelClients {
		return nil, fmt.Errorf("node inspection result is incomplete or its boot identity changed")
	}
	if p.Error != "" || pod.Status.Phase != corev1.PodSucceeded || !compatibleKernel(p.Kernel, p.FIPS) {
		return nil, fmt.Errorf("node inspection failed; kernel/FIPS compatibility or complete host visibility is unavailable")
	}
	j.ProbeResult = &p
	j.ProbeWaits = 0
	return nil, nil
}

func completeProbeCounters(data []byte) bool {
	var fields map[string]json.RawMessage
	if json.Unmarshal(data, &fields) != nil {
		return false
	}
	for _, key := range []string{"mounts", "rbd_devices", "nbd_devices", "kernel_clients", "fuse_clients", "fips"} {
		if value := fields[key]; value == nil || string(value) == "null" {
			return false
		}
	}
	return true
}
