package nodemaintenance

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/agentwire"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/nodemaint"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
)

// readError is a step's read, of Kubernetes or of Ceph, that did not answer:
// it says nothing about the node or the cluster, so the step waits and the
// next one reads again (criterion 45).
type readError struct{ error }

func (e *readError) Unwrap() error { return e.error }

// unanswered reports whether err is a read that did not answer.
func unanswered(err error) bool {
	var read *readError
	return errors.As(err, &read)
}

// unread is the failure of a Kubernetes read, described by message: a
// readError when the API server gave no answer (a timeout, a broken
// connection, a server error, or the rest of a list whose continue token
// expired, 410), and an ordinary failure when it refused, since asking again
// gets the same.
func unread(err error, message string) error {
	var status apierrors.APIStatus
	if errors.As(err, &status) {
		switch code := status.Status().Code; {
		case code == http.StatusRequestTimeout, code == http.StatusTooManyRequests, code == http.StatusGone:
		case code >= 400 && code < 500:
			return errors.New(message)
		}
	}
	return &readError{errors.New(message)}
}

// restoreReads is the consecutive steps that cannot read the node to restore
// after which the operation stops with a blocker: at the API worker's 3 s
// cadence, at least 2 minutes.
const restoreReads = nodemaint.SettleObservations

// A row of unanswered reads that hang ends sooner than its forty steps, which
// would take a quarter of an hour: the operator must know that Ceph or the API
// server does not answer long before Ceph marks the node's OSDs out (10 minutes
// by default). It ends after unreadLimit, and never before unreadAttempts: the
// agent's own pod moves off the node, and the time it is away is no long row.
const (
	unreadLimit    = 3 * time.Minute
	unreadAttempts = 3
)

// answered ends the row of steps whose read did not answer.
func (j *journal) answered() { j.Unread, j.UnreadSince = 0, time.Time{} }

// readAgain turns a step's unanswered read into a wait. Any other failure,
// and one past the phase's bound, is returned and stops the step. Each phase
// keeps the bound it has: the progress clock while cordoning and draining
// (criterion 17), the settling observations (criterion 18), none while
// recovering, which only reports. A node that must be uncordoned and is still
// not read at the 40th step in a row is a blocker (criterion 21). Settling and
// uncordoning also stop once the row lasts unreadLimit.
func (c *Controller) readAgain(ctx context.Context, j *journal, err error) error {
	if err == nil || !unanswered(err) {
		j.answered()
		return err
	}
	now := c.now().UTC()
	if j.UnreadSince.IsZero() || j.UnreadSince.After(now) {
		j.UnreadSince = now
	}
	j.Unread++
	tooLong := j.Unread >= unreadAttempts && now.Sub(j.UnreadSince) >= unreadLimit
	reason := err.Error()
	switch j.Status.Phase {
	case nodemaint.PhaseCordoning, nodemaint.PhaseDraining:
		if c.overdue(j) {
			return err
		}
		j.Status.Message = "Reading again: " + reason
	case nodemaint.PhaseSettling:
		j.Waits++
		if j.Waits >= nodemaint.SettleObservations {
			return fmt.Errorf("after %d observations Ceph has not settled: %w; resume to wait again, or cancel to bring the node back", j.Waits, err)
		}
		if tooLong {
			return fmt.Errorf("no answer from Ceph for %d minutes: %w; resume to wait again, or cancel to bring the node back", int(unreadLimit.Minutes()), err)
		}
		j.Status.Message = fmt.Sprintf("Waiting for Ceph (%d of %d observations): %s", j.Waits, nodemaint.SettleObservations, reason)
	case nodemaint.PhaseRestoring, nodemaint.PhaseCancelling:
		j.Waits++
		if j.Waits >= restoreReads || tooLong {
			again := "resume"
			if j.Status.Phase == nodemaint.PhaseCancelling {
				again = "cancel again"
			}
			return fmt.Errorf("%w (%d reads in a row without an answer); %s to read it again", err, j.Waits, again)
		}
		j.Status.Message = "Reading again: " + reason
	case nodemaint.PhaseRecovering:
		j.Waits++
		j.Status.Missing = []string{reason}
		j.Status.Message = fmt.Sprintf("Waiting for the recovery (observation %d)", j.Waits)
	default:
		return err
	}
	c.log.WarnContext(ctx, "Node maintenance read not answered; the next step reads again", "operation_id", j.Status.OperationID, "phase", j.Status.Phase, "reason", reason)
	return nil
}

// effectRoom is the time an action must have left to start a change, so that
// its answer arrives in time: a change cut off halfway stops the operation,
// since nobody knows whether it happened.
const effectRoom = 10 * time.Second

// roomForEffect refuses to start a change with less than effectRoom left. It
// is a read's failure: nothing was changed, and the next step starts with all
// of its time.
func roomForEffect(ctx context.Context) error {
	if deadline, ok := ctx.Deadline(); ok && time.Until(deadline) < effectRoom {
		return &readError{errors.New("the step ran out of time before its change")}
	}
	return nil
}

// checkpoint is the context a journal write has: the time the action has left,
// and at least AgentMaintenanceCheckpointTimeout, since a read may have used
// all of it. An action whose context was cancelled (the agent stops) keeps it,
// so it writes nothing.
func checkpoint(ctx context.Context) (context.Context, context.CancelFunc) {
	if errors.Is(ctx.Err(), context.Canceled) {
		return context.WithCancel(ctx)
	}
	end := time.Now().Add(agentwire.AgentMaintenanceCheckpointTimeout)
	if deadline, ok := ctx.Deadline(); ok && deadline.After(end) {
		end = deadline
	}
	return context.WithDeadline(context.WithoutCancel(ctx), end)
}
