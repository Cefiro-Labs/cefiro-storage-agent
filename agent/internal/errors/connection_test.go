package errors

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"io"
	"net"
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"
	"golang.org/x/oauth2"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Spec: agent-connection.md, criterion 99. A failure to reach the peer is
// retried soon; anything the peer decided keeps the full backoff.
func TestUnreachableTellsAFailureToReachThePeerFromItsDecision(t *testing.T) {
	answer := func(code int) error {
		return &oauth2.RetrieveError{Response: &http.Response{StatusCode: code}}
	}
	for _, err := range []error{
		status.Error(codes.Unavailable, "refused"),
		status.Error(codes.DeadlineExceeded, "command stream acceptance timed out"),
		context.DeadlineExceeded,
		&net.OpError{Op: "dial", Err: fmt.Errorf("connection refused")},
		&net.DNSError{Err: "no such host"},
		io.EOF,
		io.ErrUnexpectedEOF,
		answer(500),
		answer(503),
		fmt.Errorf("failed to create stream: %w", status.Error(codes.Unavailable, "gateway")),
	} {
		require.True(t, Unreachable(err), "%v", err)
	}
	for _, err := range []error{
		nil,
		status.Error(codes.PermissionDenied, "agent is not registered"),
		status.Error(codes.Unauthenticated, "token rejected"),
		status.Error(codes.AlreadyExists, "identity held"),
		status.Error(codes.Internal, "failed to register channel"),
		context.Canceled,
		x509.UnknownAuthorityError{},
		&net.OpError{Op: "remote error", Err: tls.AlertError(116)}, // certificate required
		answer(401),
		answer(429),
		answer(302),
		fmt.Errorf("malformed access token"),
	} {
		require.False(t, Unreachable(err), "%v", err)
	}
}
