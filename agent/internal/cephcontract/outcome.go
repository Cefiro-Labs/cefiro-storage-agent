package cephcontract

import (
	"errors"
	"fmt"
	"time"
)

// RadosCommandTimeout bounds one native Ceph command: librados' own mon/OSD
// op timeouts and the Go-side ceiling the native client races each call
// against.
const RadosCommandTimeout = 30 * time.Second

// NotStartedError reports a refusal that happened before the operation's own
// Ceph command was sent. The command handler turns it into
// CommandResult.mutation_not_started.
type NotStartedError struct{ err error }

func (e *NotStartedError) Error() string { return e.err.Error() }
func (e *NotStartedError) Unwrap() error { return e.err }

// MutationNotStarted marks the error as proof that nothing was executed,
// unless it wraps a mark that a mutating step already ran.
func (e *NotStartedError) MutationNotStarted() bool { return !IsMutationStarted(e.err) }

// NotStarted builds a NotStartedError.
func NotStarted(format string, args ...any) error {
	return &NotStartedError{err: fmt.Errorf(format, args...)}
}

// IsNotStarted reports whether err carries not-started evidence and no mark
// that a mutating step of its operation already ran: once something may have
// changed, the evidence of a later step's refusal proves nothing.
func IsNotStarted(err error) bool {
	if IsMutationStarted(err) {
		return false
	}
	var notStartedErr *NotStartedError
	return errors.As(err, &notStartedErr)
}

// mutationStartedError marks a native error raised after an earlier mutating
// step of the same operation succeeded, so part of the change may be applied.
type mutationStartedError struct{ err error }

func (e *mutationStartedError) Error() string { return e.err.Error() }
func (e *mutationStartedError) Unwrap() error { return e.err }

// MutationNotStarted is false: the command handler reads the outermost
// evidence, and a mark after a mutation wins over a not-started refusal of a
// later step wrapped inside it.
func (e *mutationStartedError) MutationNotStarted() bool { return false }

// AfterMutation marks err as raised after a mutating step succeeded.
func AfterMutation(err error) error {
	if err == nil {
		return nil
	}
	return &mutationStartedError{err: err}
}

// IsMutationStarted reports whether err was raised after a mutating step of
// its operation succeeded.
func IsMutationStarted(err error) bool {
	var started *mutationStartedError
	return errors.As(err, &started)
}

// answeredError is a read Ceph answered with something no repetition changes.
type answeredError struct{ err error }

func (e *answeredError) Error() string { return e.err.Error() }
func (e *answeredError) Unwrap() error { return e.err }

// CephAnswered tells the maintenance controllers, which import no Ceph
// package, that asking again gets the same.
func (e *answeredError) CephAnswered() bool { return true }

// Answered marks err as Ceph's own answer to a read: a refusal, or a fact that
// makes the read impossible. A caller that repeats a read that got no answer
// does not repeat this one.
func Answered(err error) error { return &answeredError{err: err} }

// IsNotFound reports whether err is a Ceph ENOENT. go-ceph's sentinel
// errors only compare against other cephError values (their Is() type-asserts),
// so the reliable check is the ErrorCode() interface every errutil error carries.
func IsNotFound(err error) bool {
	return HasErrno(err, ErrnoENOENT)
}

// ErrorCode returns the negative errno a Ceph error carries. It reads only
// the code, never the message or a reply body.
func ErrorCode(err error) (int, bool) {
	var coded interface{ ErrorCode() int }
	if errors.As(err, &coded) {
		return coded.ErrorCode(), true
	}
	return 0, false
}
