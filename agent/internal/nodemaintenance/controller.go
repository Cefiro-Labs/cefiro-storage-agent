// Package nodemaintenance maintains one storage node at a time: a live plan,
// a guarded cordon, an ordered drain through the Eviction API, a window the
// operator ends, and the restore and recovery wait
// (docs/specs/node-maintenance.md).
package nodemaintenance

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/agentwire"
	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/nodemaint"

	"github.com/google/uuid"
	"golang.org/x/sync/semaphore"
	"golang.org/x/sync/singleflight"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
)

// Inspector runs the read-only admin operation node_maintenance_inspect for
// a Rook namespace and returns a nodemaint.CephFacts as JSON. It is node
// maintenance's only Ceph access.
type Inspector interface {
	InspectNodeMaintenance(ctx context.Context, namespace string, req nodemaint.InspectRequest) (string, error)
}

// Config is the controller's configuration.
type Config struct {
	Enabled bool
	// Namespace is the agent's own namespace (the journal's); PodName the
	// agent's own pod, evicted last of its group; Identity the agent's OAuth
	// client ID, to which the journal is bound.
	Namespace, PodName, Identity string
	// Logger receives phase changes, evictions and refusals. Nil discards.
	Logger *slog.Logger
}

// Controller executes node_maintenance_request actions, one at a time.
type Controller struct {
	kube      kubernetes.Interface
	dynamic   dynamic.Interface
	inspector Inspector
	config    Config
	gate      *semaphore.Weighted // one action that may write at a time
	reads     *semaphore.Weighted // one status at a time, beside the action
	statuses  singleflight.Group  // the status reads in flight
	log       *slog.Logger
	now       func() time.Time
}

// New returns a controller; a nil logger discards.
func New(kube kubernetes.Interface, dynamic dynamic.Interface, inspector Inspector, config Config) *Controller {
	logger := config.Logger
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	return &Controller{kube: kube, dynamic: dynamic, inspector: inspector, config: config, gate: semaphore.NewWeighted(1), reads: semaphore.NewWeighted(1), log: logger, now: time.Now}
}

var (
	errOperationChanged = errors.New("node maintenance operation changed; refresh its status")
	errStale            = errors.New("node maintenance status is stale; refresh it and try again")
)

// Execute runs one action and answers the status after it. An error that is a
// *nodemaint.Error with NotStarted set preceded any write.
func (c *Controller) Execute(ctx context.Context, req *v1.NodeMaintenanceRequest) (result *nodemaint.Status, err error) {
	wrote := false
	defer func() {
		var typed *nodemaint.Error
		if req != nil && req.Action == nodemaint.ActionStart && err != nil && !wrote && !errors.As(err, &typed) {
			err = &nodemaint.Error{Message: err.Error(), NotStarted: true}
		}
	}()
	if req == nil {
		return nil, errors.New("node maintenance request is required")
	}
	// An unknown action is refused before anything is read, and is never a
	// refusal of a start.
	if !nodemaint.ValidAction(req.Action) {
		return nil, &nodemaint.Error{Message: fmt.Sprintf("unsupported node maintenance action %q", truncate(req.Action, 32))}
	}
	if req.Namespace == "" || req.ClusterName == "" || req.ClusterUid == "" {
		return nil, errors.New("the CephCluster's namespace, name and UID are required")
	}
	if c.config.Namespace == "" {
		return nil, errors.New("agent pod namespace is unavailable; upgrade the agent installation")
	}
	// A read that hangs ends before the API stops waiting for a step, this
	// one's or the next one's, which waits for its turn.
	limit := agentwire.AgentMaintenanceActionTimeout
	if req.Action == nodemaint.ActionStart {
		limit = agentwire.AgentMaintenanceStartTimeout
	}
	ctx, cancel := context.WithTimeout(ctx, limit)
	defer cancel()
	if req.Action != nodemaint.ActionStatus {
		return c.run(ctx, req, &wrote)
	}
	// Every open panel polls the status, and each poll reads the cluster:
	// those that ask for the same at once share one answer.
	shared, err, _ := c.statuses.Do(strings.Join([]string{req.Namespace, req.ClusterName, req.ClusterUid, req.Node}, "/"), func() (any, error) {
		return c.readStatus(ctx, req)
	})
	if err != nil {
		return nil, err
	}
	return shared.(*nodemaint.Status), nil
}

// readStatus answers a status without taking the actions' turn: it writes
// nothing, and a slow read of the cluster must keep no step, Finish or Cancel
// waiting. Statuses take turns among themselves, so several open plans are read
// one after another.
func (c *Controller) readStatus(ctx context.Context, req *v1.NodeMaintenanceRequest) (*nodemaint.Status, error) {
	if err := c.reads.Acquire(ctx, 1); err != nil {
		return nil, err
	}
	defer c.reads.Release(1)
	cm, saved, foreign, err := c.loadJournal(ctx, req)
	if err != nil {
		return nil, err
	}
	// The plan blocks on every node still carrying a foreign operation's
	// marker (loadJournal answers no journal of ours then).
	answer, err := c.status(ctx, req, cm, saved, foreign)
	if err != nil {
		return nil, err
	}
	// An action may have written the journal while the cluster was read. The
	// answer is then the journal's, or this one, older than that action's own,
	// would take the panel back. The check has time of its own (checkpoint): the
	// reads that took all of the status's are when an action is likeliest to
	// have come between, and an answer that cannot be checked is none.
	check, cancel := checkpoint(ctx)
	defer cancel()
	now, moved, _, err := c.loadJournal(check, req)
	switch {
	case err != nil:
		return nil, err
	case now != nil && moved != nil && (cm == nil || now.ResourceVersion != cm.ResourceVersion):
		return moved.running(req, now.ResourceVersion), nil
	}
	return answer, nil
}

// errNoTurn answers an action, not a step, whose turn did not come in time: it
// proves that nothing was written, so the caller may ask again at once.
var errNoTurn = &nodemaint.Error{Message: "the agent was busy with another maintenance action and this one was not applied; try again", NotStarted: true}

// run takes the action's turn and runs it.
func (c *Controller) run(ctx context.Context, req *v1.NodeMaintenanceRequest, wrote *bool) (*nodemaint.Status, error) {
	if err := c.gate.Acquire(ctx, 1); err != nil {
		if req.Action == nodemaint.ActionStep {
			return c.busyStep(ctx, req)
		}
		if errors.Is(err, context.DeadlineExceeded) {
			return nil, errNoTurn
		}
		return nil, err
	}
	defer c.gate.Release(1)

	cm, saved, foreign, err := c.loadJournal(ctx, req)
	if err != nil {
		return nil, err
	}
	// A start's plan blocks on every node still carrying the foreign
	// operation's marker; once none does, the foreign journal holds nothing and
	// the start replaces it.
	if foreign != nil && req.Action != nodemaint.ActionStart {
		return nil, fmt.Errorf("the node maintenance journal %s; its operation is not run from here, refresh the plan", foreign.binding)
	}
	switch req.Action {
	case nodemaint.ActionStart:
		return c.start(ctx, req, cm, saved, wrote)
	case nodemaint.ActionCancel:
		return c.cancel(ctx, req, cm, saved)
	}
	// step, finish and resume belong to the current operation.
	if saved == nil || req.OperationId != saved.Status.OperationID {
		return nil, errOperationChanged
	}
	switch req.Action {
	case nodemaint.ActionStep:
		return c.stepAction(ctx, req, cm, saved)
	case nodemaint.ActionFinish:
		return c.finish(ctx, req, cm, saved)
	}
	return c.resume(ctx, req, cm, saved)
}

// busyStep answers a step whose turn did not come in time with the persisted
// status: it did nothing, and the caller's next step tries again.
func (c *Controller) busyStep(ctx context.Context, req *v1.NodeMaintenanceRequest) (*nodemaint.Status, error) {
	ctx, cancel := checkpoint(ctx)
	defer cancel()
	cm, saved, _, err := c.loadJournal(ctx, req)
	if err != nil {
		return nil, err
	}
	if cm == nil || saved == nil || req.OperationId != saved.Status.OperationID {
		return nil, errOperationChanged
	}
	c.log.InfoContext(ctx, "Node maintenance step waited for another action to end", "operation_id", saved.Status.OperationID, "phase", saved.Status.Phase)
	return saved.answer(cm.ResourceVersion), nil
}

// status answers without an operation running: the idle answer, or the live
// plan of the requested node; with one running, that operation.
func (c *Controller) status(ctx context.Context, req *v1.NodeMaintenanceRequest, cm *corev1.ConfigMap, saved *journal, foreign *foreignJournal) (*nodemaint.Status, error) {
	last := saved
	if foreign != nil {
		last = foreign.journal
	}
	if cm != nil && saved != nil && nodemaint.Running(saved.Status.Phase) {
		answer := saved.running(req, cm.ResourceVersion)
		if saved.Status.Phase == nodemaint.PhaseReady {
			c.refreshReady(ctx, saved, answer)
		}
		return answer, nil
	}
	if req.Node == "" {
		idle := &nodemaint.Status{Protocol: nodemaint.Protocol, ClusterUID: req.ClusterUid, Phase: nodemaint.PhaseIdle}
		if last != nil {
			idle.LastOperationID, idle.LastPhase = last.Status.OperationID, last.Status.Phase
		}
		return idle.Normalize(), nil
	}
	p, err := c.plan(ctx, req)
	if err != nil {
		return nil, err
	}
	if last != nil {
		p.status.LastOperationID, p.status.LastPhase = last.Status.OperationID, last.Status.Phase
	}
	return p.status.Normalize(), nil
}

// running is the journal's status, which blocks the plan of any other node
// while its operation runs.
func (j *journal) running(req *v1.NodeMaintenanceRequest, resourceVersion string) *nodemaint.Status {
	answer := j.answer(resourceVersion)
	if nodemaint.Running(j.Status.Phase) && req.Node != "" && j.Status.Node != nil && req.Node != j.Status.Node.Name {
		answer.Blockers = append(answer.Blockers, fmt.Sprintf("Node maintenance %s is running on node %s; only one node is maintained at a time", j.Status.OperationID, j.Status.Node.Name))
	}
	return answer
}

// start writes the journal of an approved plan; nothing else is written. It is
// refused before any write unless the live plan is startable with the token
// the caller reviewed.
func (c *Controller) start(ctx context.Context, req *v1.NodeMaintenanceRequest, cm *corev1.ConfigMap, saved *journal, wrote *bool) (*nodemaint.Status, error) {
	if saved != nil && nodemaint.Running(saved.Status.Phase) {
		c.log.WarnContext(ctx, "Node maintenance start refused: an operation is running", "operation_id", req.OperationId, "running_operation_id", saved.Status.OperationID)
		return nil, errors.New("node maintenance already started")
	}
	if !req.MaintenanceApproved {
		return nil, errors.New("approve the node maintenance plan before starting")
	}
	if req.Node == "" {
		return nil, errors.New("the node to maintain is required")
	}
	if id, err := uuid.Parse(req.OperationId); err != nil || id == uuid.Nil {
		return nil, errors.New("operation reservation is required")
	}
	p, err := c.plan(ctx, req)
	if err != nil {
		return nil, err
	}
	if !p.status.CanStart || req.ReviewToken == "" || req.ReviewToken != p.status.ReviewToken {
		c.log.WarnContext(ctx, "Node maintenance start refused: refresh the plan", "operation_id", req.OperationId, "node", req.Node, "can_start", p.status.CanStart)
		return nil, errors.New("refresh the node maintenance plan and approve it before starting")
	}
	j := c.newJournal(req, p)
	data, err := c.encode(ctx, j)
	if err != nil {
		return nil, err // before any write
	}
	*wrote = true
	c.log.InfoContext(ctx, "Node maintenance started", "operation_id", j.Status.OperationID, "node", req.Node)
	return c.write(ctx, cm, j, data)
}

func (c *Controller) newJournal(req *v1.NodeMaintenanceRequest, p *plan) *journal {
	now := c.now().UTC()
	st := p.status
	st.Protocol = nodemaint.Protocol
	st.OperationID = req.OperationId
	st.Phase = nodemaint.PhaseCordoning
	st.CanStart = false
	st.ReviewToken = ""
	st.Groups, st.Staying = nil, nil
	st.Blockers, st.Notes = nil, nil
	st.LastOperationID, st.LastPhase = "", ""
	st.StartedAt = now.Format(time.RFC3339)
	st.UpdatedAt = st.StartedAt
	st.Drain = &nodemaint.Drain{}
	st.Message = "Cordoning the node"
	node := *st.Node
	st.Node = &node
	return &journal{
		Status: st, Identity: c.config.Identity, Namespace: req.Namespace, Name: req.ClusterName,
		Reviewed: true, DrainStarted: true, Recorded: p.approved, LastRemaining: len(p.approved),
		Progress: now, OSDs: p.osds, Mons: p.mons, PGRegex: p.pgRegex, Timeout: p.timeout,
	}
}

// stepAction runs one guarded step. A stale version, a blocker, `ready` and a
// terminal phase answer the status with no effect.
func (c *Controller) stepAction(ctx context.Context, req *v1.NodeMaintenanceRequest, cm *corev1.ConfigMap, j *journal) (*nodemaint.Status, error) {
	refuse := func(why string) (*nodemaint.Status, error) {
		c.log.InfoContext(ctx, "Node maintenance step refused", "operation_id", j.Status.OperationID, "phase", j.Status.Phase, "reason", why)
		return j.answer(cm.ResourceVersion), nil
	}
	if req.ExpectedResourceVersion != cm.ResourceVersion {
		return refuse("stale resource version")
	}
	phase := j.Status.Phase
	if phase == nodemaint.PhaseReady || nodemaint.Terminal(phase) {
		return refuse("no step runs in " + phase)
	}
	if len(j.Status.Blockers) != 0 {
		return refuse("blocked")
	}
	if phase == nodemaint.PhaseRestoring && !j.Finished {
		return refuse("restoring follows only a finish")
	}
	before := phase
	if err := c.readAgain(ctx, j, c.step(ctx, j)); err != nil {
		j.Status.Blockers = []string{truncate(err.Error(), 1024)}
		c.log.WarnContext(ctx, "Node maintenance step blocked", "operation_id", j.Status.OperationID, "phase", j.Status.Phase, "reason", err.Error())
	}
	if j.Status.Phase != before {
		c.log.InfoContext(ctx, "Node maintenance phase changed", "operation_id", j.Status.OperationID, "from", before, "to", j.Status.Phase)
	}
	return c.save(ctx, cm, j)
}

// finish ends the window: only a `ready` operation at the current version.
func (c *Controller) finish(ctx context.Context, req *v1.NodeMaintenanceRequest, cm *corev1.ConfigMap, j *journal) (*nodemaint.Status, error) {
	if req.ExpectedResourceVersion != cm.ResourceVersion {
		return nil, errStale
	}
	if j.Status.Phase != nodemaint.PhaseReady {
		c.log.WarnContext(ctx, "Node maintenance finish refused", "operation_id", j.Status.OperationID, "phase", j.Status.Phase)
		return nil, fmt.Errorf("the node is not ready to be finished (phase %s)", j.Status.Phase)
	}
	// A reboot of the window is reported in restoring too: one read, whose
	// failure leaves the flag for restoreStep.
	if live, err := c.kube.CoreV1().Nodes().Get(ctx, j.Status.Node.Name, metav1.GetOptions{}); err == nil {
		noteReboot(j, live)
	}
	j.Finished = true
	j.Progress = c.now().UTC()
	j.Waits = 0
	j.answered()
	j.Status.Phase = nodemaint.PhaseRestoring
	j.Status.Blockers = []string{}
	j.Status.Message = "Restoring the node's scheduling"
	c.log.InfoContext(ctx, "Node maintenance phase changed", "operation_id", j.Status.OperationID, "from", nodemaint.PhaseReady, "to", nodemaint.PhaseRestoring)
	return c.save(ctx, cm, j)
}

// resume clears the blocker and restarts the progress clock, the waits and
// the wait for Rook's hold.
func (c *Controller) resume(ctx context.Context, req *v1.NodeMaintenanceRequest, cm *corev1.ConfigMap, j *journal) (*nodemaint.Status, error) {
	if !req.MaintenanceApproved || req.ExpectedResourceVersion != cm.ResourceVersion {
		return nil, errors.New("refresh and approve node maintenance before resuming")
	}
	if !nodemaint.Running(j.Status.Phase) {
		return nil, fmt.Errorf("the operation is %s; there is nothing to resume", j.Status.Phase)
	}
	j.Status.Blockers = []string{}
	j.Progress = c.now().UTC()
	j.Waits = 0
	j.answered()
	j.HoldWaitSince = time.Time{}
	c.log.InfoContext(ctx, "Node maintenance resumed", "operation_id", j.Status.OperationID, "phase", j.Status.Phase)
	return c.save(ctx, cm, j)
}

// cancel needs only the current operation, never its resource version: it is
// applied or refused, never answered with an unchanged status. From
// recovering the node is already restored and it ends with no effect; while
// cancelling it starts again a cancellation that stopped at a blocker.
func (c *Controller) cancel(ctx context.Context, req *v1.NodeMaintenanceRequest, cm *corev1.ConfigMap, j *journal) (*nodemaint.Status, error) {
	if j == nil || req.OperationId != j.Status.OperationID {
		return nil, errors.New("node maintenance operation not found")
	}
	switch j.Status.Phase {
	case nodemaint.PhaseCancelled:
		return j.answer(cm.ResourceVersion), nil
	case nodemaint.PhaseComplete:
		return nil, errors.New("the operation is complete; there is nothing to cancel")
	}
	before := j.Status.Phase
	j.Status.Blockers = []string{}
	j.Waits = 0
	j.answered()
	j.Progress = c.now().UTC()
	if before == nodemaint.PhaseRecovering {
		j.Status.Phase = nodemaint.PhaseCancelled
		j.Status.Missing = []string{}
		j.Status.Message = "Cancelled after the node was restored"
	} else {
		j.Status.Phase = nodemaint.PhaseCancelling
		j.Status.Message = "Cancelling: restoring the node's scheduling"
	}
	c.log.InfoContext(ctx, "Node maintenance cancellation requested", "operation_id", j.Status.OperationID, "from", before, "to", j.Status.Phase)
	return c.save(ctx, cm, j)
}

// truncate bounds s to n bytes without splitting a character.
func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return strings.ToValidUTF8(s[:n], "")
}

// names lists at most nodemaint.MaxListed names, then how many more.
func names(list []string) string {
	if len(list) <= nodemaint.MaxListed {
		return strings.Join(list, ", ")
	}
	return fmt.Sprintf("%s and %d more", strings.Join(list[:nodemaint.MaxListed], ", "), len(list)-nodemaint.MaxListed)
}
