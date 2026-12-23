package nodemaintenance

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/nodemaint"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

// journal is the persisted operation. Status.Protocol records its format.
// Recorded contains the UIDs approved at start. Reviewed distinguishes an
// approved empty list from a journal created by an older agent. Progress starts the agent's
// 15-minute clock. Waits counts settling or recovering observations; settling's
// wait for Rook's hold is timed by HoldWaitSince instead. Unread counts the
// steps in a row whose read did not answer, and UnreadSince is when the row
// began (criterion 45).
type journal struct {
	Status        nodemaint.Status `json:"status"`
	Identity      string           `json:"identity"`
	Namespace     string           `json:"namespace"`
	Name          string           `json:"name"`
	Progress      time.Time        `json:"progress"`
	LastRemaining int              `json:"last_remaining"`
	Waits         int              `json:"waits,omitempty"`
	Unread        int              `json:"unread,omitempty"`
	UnreadSince   time.Time        `json:"unread_since,omitzero"`
	Finished      bool             `json:"finished,omitempty"`
	Reviewed      bool             `json:"reviewed,omitempty"`
	// Keep older agents from replacing the approved UIDs on rollback.
	DrainStarted bool        `json:"drain_started,omitempty"`
	Recorded     []types.UID `json:"recorded,omitempty"`
	Evicted      []types.UID `json:"evicted,omitempty"`
	OSDs         []int       `json:"osds"`
	Mons         []string    `json:"mons"`
	PGRegex      string      `json:"pg_regex,omitempty"`
	Timeout      int         `json:"timeout_minutes"`
	// OSDStoppedAt is when the first OSD pod of the node was evicted, which
	// Rook's osdMaintenanceTimeout counts from.
	OSDStoppedAt string `json:"osd_stopped_at,omitempty"`
	// HoldWaitSince starts settling's wait for Rook's hold (D7): the first
	// observation with every OSD of the node down and no placement group
	// inactive, by the agent's clock. Entering settling and resume clear it; a
	// restarted agent keeps it. An older agent ignores it.
	HoldWaitSince time.Time `json:"hold_wait_since,omitzero"`
}

// foreignJournal is a well-formed journal bound to another agent registration
// or CephCluster: never adopted.
type foreignJournal struct {
	binding string
	journal *journal
}

// complete holds when the journal can be acted on.
func (j *journal) complete() bool {
	s := &j.Status
	return s.Protocol == nodemaint.Protocol && s.OperationID != "" && nodemaint.HasOperation(s.Phase) && s.Node != nil && s.Node.Name != "" &&
		s.Node.UID != "" && s.ClusterUID != "" && j.Identity != "" && j.Namespace != "" && j.Name != "" && j.Timeout >= 0
}

// loadJournal reads the agent's journal. A journal that is unreadable or
// incomplete is an error; one bound elsewhere comes back as foreign.
func (c *Controller) loadJournal(ctx context.Context, req *v1.NodeMaintenanceRequest) (*corev1.ConfigMap, *journal, *foreignJournal, error) {
	cm, err := c.kube.CoreV1().ConfigMaps(c.config.Namespace).Get(ctx, nodemaint.JournalConfigMap, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil, nil, nil, nil
	}
	if err != nil {
		return nil, nil, nil, errors.New("node maintenance journal unavailable")
	}
	raw := cm.Data[nodemaint.JournalKey]
	saved := &journal{}
	if len(raw) > nodemaint.MaxJournalBytes || json.Unmarshal([]byte(raw), saved) != nil || !saved.complete() {
		return nil, nil, nil, errors.New("node maintenance journal is incomplete; reconcile before proceeding")
	}
	switch {
	case saved.Identity != c.config.Identity:
		return cm, nil, &foreignJournal{binding: "belongs to another agent registration", journal: saved}, nil
	case saved.Status.ClusterUID != req.ClusterUid || saved.Namespace != req.Namespace || saved.Name != req.ClusterName:
		return cm, nil, &foreignJournal{binding: fmt.Sprintf("belongs to another CephCluster (%s/%s, UID %s)", saved.Namespace, saved.Name, saved.Status.ClusterUID), journal: saved}, nil
	}
	return cm, saved, nil, nil
}

// answer is a copy of the journal's status at resourceVersion.
func (j *journal) answer(resourceVersion string) *nodemaint.Status {
	s := j.Status
	s.ResourceVersion = resourceVersion
	s.Blockers = slices.Clone(s.Blockers)
	s.Notes = slices.Clone(s.Notes)
	s.Missing = slices.Clone(s.Missing)
	if s.Node != nil {
		n := *s.Node
		s.Node = &n
	}
	if s.Drain != nil {
		d := *s.Drain
		d.Deferred = slices.Clone(d.Deferred)
		s.Drain = &d
	}
	if s.Hold != nil {
		h := *s.Hold
		s.Hold = &h
	}
	return s.Normalize()
}

// encode refuses a journal over its limit before anything is written.
func (c *Controller) encode(ctx context.Context, j *journal) ([]byte, error) {
	j.Status.UpdatedAt = c.now().UTC().Format(time.RFC3339)
	j.Status.ResourceVersion = ""
	j.Status.LastOperationID, j.Status.LastPhase = "", ""
	data, err := json.Marshal(j)
	if err != nil || len(data) > nodemaint.MaxJournalBytes {
		c.log.WarnContext(ctx, "Node maintenance checkpoint refused: the journal exceeds its limit", "operation_id", j.Status.OperationID, "phase", j.Status.Phase, "bytes", len(data), "limit", nodemaint.MaxJournalBytes)
		return nil, errors.New("node maintenance journal exceeds its limit")
	}
	return data, nil
}

func (c *Controller) save(ctx context.Context, cm *corev1.ConfigMap, j *journal) (*nodemaint.Status, error) {
	data, err := c.encode(ctx, j)
	if err != nil {
		return nil, err
	}
	return c.write(ctx, cm, j, data)
}

// write creates the journal ConfigMap, or updates it at the resource version
// it was read at: a concurrent writer makes it an error. A failure is
// uncertain, never a refusal that proves no write: the next step re-observes
// whatever the step did. It has time of its own (checkpoint).
func (c *Controller) write(ctx context.Context, cm *corev1.ConfigMap, j *journal, data []byte) (*nodemaint.Status, error) {
	ctx, cancel := checkpoint(ctx)
	defer cancel()
	var err error
	if cm == nil {
		cm, err = c.kube.CoreV1().ConfigMaps(c.config.Namespace).Create(ctx, &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Name: nodemaint.JournalConfigMap, Namespace: c.config.Namespace, Labels: map[string]string{"app.kubernetes.io/managed-by": "cefiro-storage-agent"}},
			Data:       map[string]string{nodemaint.JournalKey: string(data)},
		}, metav1.CreateOptions{})
	} else {
		cm = cm.DeepCopy()
		cm.Data = map[string]string{nodemaint.JournalKey: string(data)}
		cm, err = c.kube.CoreV1().ConfigMaps(c.config.Namespace).Update(ctx, cm, metav1.UpdateOptions{})
	}
	if err != nil {
		c.log.WarnContext(ctx, "Node maintenance checkpoint not confirmed", "operation_id", j.Status.OperationID, "phase", j.Status.Phase, "error", err)
		return nil, errors.New("node maintenance checkpoint not confirmed; refresh status before resuming")
	}
	return j.answer(cm.ResourceVersion), nil
}
