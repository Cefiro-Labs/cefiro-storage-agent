package mountmaintenance

import (
	"context"
	"errors"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/agentwire"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/cephx"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
)

// readFailureLimit is the consecutive steps whose read did not answer after
// which the operation pauses with a blocker: at the API worker's 3 s cadence,
// at least 2 minutes (criterion 47).
const readFailureLimit = 40

// A row of steps whose reads hang ends sooner: forty of them would keep a node
// cordoned, with its workloads evicted, for half an hour. It ends after
// unreadLimit, and never before unreadAttempts, so a gap between two steps (an
// API that restarted) is no long row.
const (
	unreadLimit    = 3 * time.Minute
	unreadAttempts = 3
)

// readError is a step's read, of Kubernetes or of Ceph, that did not answer: a
// timeout, a broken connection or a server error. It says nothing about the
// cluster, so the next step reads again. A step repeated after it converges:
// every effect it may have had is recognised or recorded in the journal.
type readError struct {
	message string
	cause   error
}

func (e *readError) Error() string { return e.message }
func (e *readError) Unwrap() error { return e.cause }

// unread is the failure of a read, described by message: a readError when the
// API server gave no answer (an expired continue token, 410, is the rest of a
// list it no longer has), and an ordinary failure when it did (forbidden, not
// found), since asking again gets the same.
func unread(err error, message string) error {
	var status apierrors.APIStatus
	if errors.As(err, &status) {
		switch code := status.Status().Code; {
		case code == http.StatusRequestTimeout, code == http.StatusTooManyRequests, code == http.StatusGone:
		case code >= 400 && code < 500:
			return errors.New(message + forbiddenHint(err))
		}
	}
	if errors.Is(err, errProbeLogTooLong) || errors.Is(err, errInventoryLimit) {
		return errors.New(message)
	}
	return &readError{message: message, cause: err}
}

// unanswered reports whether err is a read that did not answer.
func unanswered(err error) bool {
	var read *readError
	return errors.As(err, &read)
}

// unreadNote is the message of the node a step is working on while the step's
// reads do not answer: which node, and the message it had.
type unreadNote struct {
	Node    int    `json:"node"`
	Message string `json:"message"`
}

// noteUnread shows reason on the node the operation is working on, so a run
// that reads again does not look like one that advances.
func (j *journal) noteUnread(reason string) {
	n := slices.IndexFunc(j.Status.Nodes, func(node cephx.MountNode) bool { return node.Phase != "verified" })
	switch {
	case j.Status.Phase == "preflight":
		n = j.PreflightIndex
	case n < 0:
		n = j.CredentialCheckIndex
	}
	if n = min(n, len(j.Status.Nodes)-1); n < 0 {
		return
	}
	j.Unread = &unreadNote{Node: n, Message: j.Status.Nodes[n].Message}
	j.Status.Nodes[n].Message = truncate("Reading again: "+reason, 512)
}

// dropUnreadNote gives the node its own message back before anything else
// reads or replaces it.
func (j *journal) dropUnreadNote() {
	if note := j.Unread; note != nil && note.Node >= 0 && note.Node < len(j.Status.Nodes) {
		j.Status.Nodes[note.Node].Message = note.Message
	}
	j.Unread = nil
}

// answered ends the row of steps whose read did not answer.
func (j *journal) answered() {
	j.dropUnreadNote()
	j.ReadFailures, j.UnreadSince = 0, time.Time{}
}

// readAgain counts a step stopped by a read that did not answer, and reports
// whether the operation keeps running: it does below readFailureLimit in a row
// and before unreadLimit. Any other outcome ends the row, and so does the
// pause, so resume grants a new one.
func (c *Controller) readAgain(ctx context.Context, j *journal, err error) bool {
	var read *readError
	if !errors.As(err, &read) {
		j.answered()
		return false
	}
	now := c.now().UTC()
	if j.UnreadSince.IsZero() || j.UnreadSince.After(now) {
		j.UnreadSince = now
	}
	j.ReadFailures++
	if j.ReadFailures >= readFailureLimit || (j.ReadFailures >= unreadAttempts && now.Sub(j.UnreadSince) >= unreadLimit) {
		j.answered()
		return false
	}
	j.noteUnread(read.message)
	c.log.WarnContext(ctx, "Mount maintenance read not answered; the next step reads again", "operation_id", j.Status.OperationID, "phase", j.Status.Phase, "attempt", j.ReadFailures, "reason", read.message, "error", read.cause)
	return true
}

// effectRoom is the time an action must have left to start a change, so that
// its answer arrives in time: a change cut off halfway pauses the operation,
// since nobody knows whether it happened.
const effectRoom = 10 * time.Second

// scarceEffectRoom replaces effectRoom in the step after one that ended with a
// read to repeat: on a cluster whose inventory takes most of a step's time every
// step has as little left as the one before, and waiting for more would never
// end. A change is one request, answered in far less.
const scarceEffectRoom = 3 * time.Second

// roomForEffect refuses to start a change with less than effectRoom left. It
// is a read's failure: nothing was changed, and the next step starts with all
// of its time.
func roomForEffect(ctx context.Context, j *journal) error {
	room := effectRoom
	if j.ReadFailures > 0 {
		room = scarceEffectRoom
	}
	if deadline, ok := ctx.Deadline(); ok && time.Until(deadline) < room {
		return &readError{message: "the step ran out of time before its change", cause: context.DeadlineExceeded}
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

// truncate bounds s to n bytes without splitting a character.
func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return strings.ToValidUTF8(s[:n], "")
}
