package rgwadmin

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"net"
	"strings"

	"github.com/ceph/go-ceph/rgw/admin"

	api "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/rgwadmin"
)

// gatewayCodes maps go-ceph's exported error reasons to refusal codes (spec
// Refusals, "The gateway's error codes map as follows").
var gatewayCodes = []struct {
	reason error
	code   api.Code
}{
	{admin.ErrNoSuchUser, api.CodeNoSuchUser},
	{admin.ErrNoSuchBucket, api.CodeNoSuchBucket},
	{admin.ErrNoSuchKey, api.CodeNoSuchKey},
	{admin.ErrNoSuchSubUser, api.CodeNoSuchSubuser},
	{admin.ErrUserExists, api.CodeUserExists},
	{admin.ErrEmailExists, api.CodeEmailExists},
	{admin.ErrKeyExists, api.CodeKeyExists},
	{admin.ErrSubuserExists, api.CodeSubuserExists},
	{admin.ErrInvalidArgument, api.CodeInvalidRequest},
	{admin.ErrInvalidAccess, api.CodeInvalidRequest},
	{admin.ErrInvalidCapability, api.CodeInvalidRequest},
	{admin.ErrInvalidKeyType, api.CodeInvalidRequest},
	{admin.ErrInvalidSecretKey, api.CodeInvalidRequest},
	{admin.ErrInvalidAccessKey, api.CodeInvalidRequest},
	{admin.ErrAccessDenied, api.CodeAdminRefused},
	{admin.ErrSignatureDoesNotMatch, api.CodeAdminRefused},
}

// classify turns a go-ceph or transport failure into a refusal. It reads the
// failure's kind (a status error's reason, a certificate error, a deadline),
// never its text, except the first word of a status error for the two reasons
// go-ceph has no constant for. The text is never returned, logged or wrapped:
// go-ceph's decode errors embed the whole response body (criterion 19).
func (g *gatewayClient) classify(err error, op string) *Error {
	mutation := !api.IsReadOnly(op)
	if err == nil {
		return nil
	}
	if isCertificateFailure(err) {
		return &Error{Code: api.CodeTLSUnverified, Mutation: mutation}
	}
	if errors.Is(err, errBodyTooLarge) {
		return &Error{Code: api.CodeInvalidResponse, Mutation: mutation}
	}
	if g.status != 0 {
		return &Error{Code: g.statusCode(err, op), Mutation: mutation}
	}
	if !g.written() {
		return &Error{Code: api.CodeUnreachable, Mutation: mutation}
	}
	if isDeadline(err) {
		return &Error{Code: api.CodeTimeout, Mutation: mutation}
	}
	return &Error{Code: api.CodeGatewayError, Mutation: mutation}
}

func (g *gatewayClient) statusCode(err error, op string) api.Code {
	for _, m := range gatewayCodes {
		if errors.Is(err, m.reason) {
			return m.code
		}
	}
	// BucketNotEmpty belongs to the removal alone, where it is a refusal before anything was removed.
	if op == api.OpBucketRemove && errors.Is(err, admin.ErrBucketNotEmpty) {
		return api.CodeBucketNotEmpty
	}
	if g.status == 409 && op == api.OpUserRemove && statusWord(err) == "BucketAlreadyExists" {
		return api.CodeUserOwnsBuckets
	}
	if statusWord(err) == "InvalidAccessKeyId" {
		return api.CodeAdminRefused
	}
	if g.status < 300 {
		return api.CodeInvalidResponse
	}
	return api.CodeGatewayError
}

// statusWord is the first word of a go-ceph status error, which prints
// "<Code> <RequestID> <HostID>".
func statusWord(err error) string {
	word, _, _ := strings.Cut(err.Error(), " ")
	return word
}

func isDeadline(err error) bool {
	var netErr net.Error
	return errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) ||
		(errors.As(err, &netErr) && netErr.Timeout())
}

func isCertificateFailure(err error) bool {
	var unknown x509.UnknownAuthorityError
	var host x509.HostnameError
	var invalid x509.CertificateInvalidError
	var verify *tls.CertificateVerificationError
	return errors.As(err, &unknown) || errors.As(err, &host) || errors.As(err, &invalid) || errors.As(err, &verify)
}

func isHostnameMismatch(err error) bool {
	var host x509.HostnameError
	return errors.As(err, &host)
}
