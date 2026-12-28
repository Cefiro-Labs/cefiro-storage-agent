package errors

import (
	"context"
	"errors"
	"io"
	"net"

	"golang.org/x/oauth2"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ExternalConnectionFailure reports whether err came from outside the agent
// process: the API (any gRPC status it or the transport answered, Internal,
// Unknown, Aborted and DataLoss included), the token endpoint or the network.
// A restart cannot repair such a failure, so the connection monitor never
// restarts the agent for it; stream and credential retries handle it. A
// failure the agent derived from a peer's answer says so with a
// RemoteFailure() method (the token endpoint's malformed token). A failure
// the agent detected in itself (LocalFailure) and an error with no remote
// origin (a panic, an unclassified local error) are internal: the
// monitor's restart remains their recovery. The classification is by origin
// (docs/specs/agent-connection.md, Error classification).
func ExternalConnectionFailure(err error) bool {
	if err == nil || IsLocalFailure(err) {
		return false
	}
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	var network net.Error
	var oauth *oauth2.RetrieveError
	var answer interface{ RemoteFailure() bool }
	if errors.As(err, &network) || errors.As(err, &oauth) || errors.As(err, &answer) && answer.RemoteFailure() {
		return true
	}
	_, remote := status.FromError(err)
	return remote
}

// Unreachable reports whether err is a failure to reach the peer rather than
// its decision: gRPC Unavailable or DeadlineExceeded, a deadline, a network
// error, a cut connection or a 5xx of the token endpoint. A TLS alert from the
// peer, such as a refused client certificate, is its decision. The waits after
// a failure to reach are short (agent-connection criterion 99).
func Unreachable(err error) bool {
	var oauth *oauth2.RetrieveError
	if errors.As(err, &oauth) {
		return oauth.Response != nil && oauth.Response.StatusCode >= 500
	}
	switch status.Code(err) {
	case codes.Unavailable, codes.DeadlineExceeded:
		return true
	}
	// crypto/tls reports the peer's alert as this operation.
	var alert *net.OpError
	if errors.As(err, &alert) && alert.Op == "remote error" {
		return false
	}
	var network net.Error
	return errors.As(err, &network) || errors.Is(err, context.DeadlineExceeded) ||
		errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF)
}

// localFailure marks a failure the agent detected in itself.
type localFailure struct{ err error }

func (e localFailure) Error() string { return e.err.Error() }
func (e localFailure) Unwrap() error { return e.err }

// LocalFailure marks err as detected by the agent itself, not answered by a
// peer: its receive watchdog giving up on a command stream the API had
// accepted, a full control-reply queue. A timeout waiting for the API to
// answer an opening or to persist a report is not marked: it waits on the
// API's own work. The gRPC status err may carry still classifies it for
// retries (IsTransient, the stream's reconnect); ExternalConnectionFailure
// counts it as internal, so a stuck agent stays eligible for the connection
// monitor's restart.
func LocalFailure(err error) error {
	if err == nil {
		return nil
	}
	return localFailure{err: err}
}

// IsLocalFailure reports whether err, or an error it wraps, was marked by
// LocalFailure.
func IsLocalFailure(err error) bool {
	var local localFailure
	return errors.As(err, &local)
}
