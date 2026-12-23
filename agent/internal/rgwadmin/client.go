package rgwadmin

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptrace"
	"os"
	"strings"
	"sync/atomic"
	"time"
)

// Bounds of a gateway call (criteria 15 and 16).
const (
	maxBodyBytes     = 4 << 20
	dialTimeout      = 5 * time.Second
	handshakeTimeout = 5 * time.Second
	headerTimeout    = 10 * time.Second
	callTimeout      = 15 * time.Second
	listBudget       = 30 * time.Second
	// removeTimeout bounds the one request that may purge a bucket's objects, both as the call and as the wait for
	// the response header (docs/specs/object-buckets.md, criterion 12); every other call keeps callTimeout.
	removeTimeout = 60 * time.Second
)

// timeouts are the executor's bounds; tests shorten them.
type timeouts struct{ dial, handshake, header, call, list, multisite, remove time.Duration }

func defaultTimeouts() timeouts {
	return timeouts{dial: dialTimeout, handshake: handshakeTimeout, header: headerTimeout, call: callTimeout, list: listBudget, multisite: multisiteBudget, remove: removeTimeout}
}

// ServiceCAFile is the cluster's service CA, which OpenShift mounts and which
// signs the certificates of Rook's serving-cert annotation.
const ServiceCAFile = "/var/run/secrets/kubernetes.io/serviceaccount/service-ca.crt"

var errBodyTooLarge = errors.New("response body too large")

// LoadRoots builds the trust pool: the operator's PEM bundle and the cluster's
// service CA when the pod has one, never the system roots (R4). The pool is
// never nil, so an empty one fails every handshake instead of falling back to
// the system roots. A bundle file that is set must be readable and non-empty.
func LoadRoots(caFile, serviceCA string) (*x509.CertPool, error) {
	pool := x509.NewCertPool()
	if caFile != "" {
		pem, err := os.ReadFile(caFile)
		if err != nil {
			return nil, errors.New("the RGW admin operations CA file cannot be read")
		}
		if !pool.AppendCertsFromPEM(pem) {
			return nil, errors.New("the RGW admin operations CA file holds no certificate")
		}
	}
	if serviceCA != "" {
		if pem, err := os.ReadFile(serviceCA); err == nil {
			pool.AppendCertsFromPEM(pem)
		}
	}
	return pool, nil
}

// newHTTPClient is the one transport the executor uses: no proxy, no redirect,
// TLS 1.2 or later against the pool, the name the certificate is checked for as
// both SNI and verified name, and a timeout at every stage.
func newHTTPClient(roots *x509.CertPool, serverName string, dial func(context.Context, string, string) (net.Conn, error), t timeouts) *http.Client {
	if dial == nil {
		dial = (&net.Dialer{Timeout: t.dial}).DialContext
	}
	transport := &http.Transport{
		Proxy:                  nil,
		DialContext:            dial,
		TLSClientConfig:        &tls.Config{RootCAs: roots, ServerName: serverName, MinVersion: tls.VersionTLS12},
		TLSHandshakeTimeout:    t.handshake,
		ResponseHeaderTimeout:  t.header,
		MaxResponseHeaderBytes: 64 << 10,
		DisableKeepAlives:      true,
	}
	return &http.Client{
		Transport:     transport,
		Timeout:       t.call,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
}

// gatewayClient is go-ceph's HTTPClient: it notes whether a request was
// written (the line between not started and unknown), keeps the status, bounds
// the body, and keeps the raw body of a user read and of a bucket read, because
// go-ceph's User has no field for the system and admin flags and its Bucket has
// a plain bool for object lock, which cannot tell false from absent.
type gatewayClient struct {
	client *http.Client
	// wrote is this call's own flag, set by the transport's write goroutine,
	// which a cancelled call does not wait for: each call takes a new one, so a
	// late write of the previous call never marks the next.
	wrote      *atomic.Bool
	status     int
	userBody   []byte
	bucketBody []byte
}

func (g *gatewayClient) reset() {
	g.wrote, g.status, g.userBody, g.bucketBody = new(atomic.Bool), 0, nil, nil
}

// written reports whether the call handed any byte of a request to the
// connection.
func (g *gatewayClient) written() bool { return g.wrote != nil && g.wrote.Load() }

func (g *gatewayClient) Do(req *http.Request) (*http.Response, error) {
	if g.wrote == nil {
		g.wrote = new(atomic.Bool)
	}
	wrote := g.wrote
	trace := &httptrace.ClientTrace{
		// WroteHeaders comes before the flush: from there on the gateway may have
		// the request, and WroteRequest may never be seen by a cancelled call.
		WroteHeaders: func() { wrote.Store(true) },
		WroteRequest: func(httptrace.WroteRequestInfo) { wrote.Store(true) },
	}
	resp, err := g.client.Do(req.WithContext(httptrace.WithClientTrace(req.Context(), trace)))
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	g.status = resp.StatusCode
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxBodyBytes+1))
	if err != nil {
		return nil, err
	}
	if len(body) > maxBodyBytes {
		return nil, errBodyTooLarge
	}
	if isUserRead(req) && resp.StatusCode < 300 {
		g.userBody = body
	}
	if isBucketRead(req) && resp.StatusCode < 300 {
		g.bucketBody = body
	}
	resp.Body = io.NopCloser(bytes.NewReader(body))
	return resp, nil
}

func isUserRead(req *http.Request) bool {
	return req.Method == http.MethodGet && strings.HasSuffix(req.URL.Path, "/user") && !req.URL.Query().Has("quota")
}

// isBucketRead is the read of one bucket (GET /admin/bucket without the quota or policy forms).
func isBucketRead(req *http.Request) bool {
	q := req.URL.Query()
	return req.Method == http.MethodGet && strings.HasSuffix(req.URL.Path, "/bucket") && !q.Has("quota") && !q.Has("policy")
}

// objectLock reads object_lock_enabled from the raw body of a bucket read: known is false when the member is absent
// or null (a gateway that does not say), because absence cannot be told from "off".
func objectLock(body []byte) (enabled, known bool) {
	var doc struct {
		Lock *flexBool `json:"object_lock_enabled"`
	}
	if json.Unmarshal(body, &doc) != nil || doc.Lock == nil {
		return false, false
	}
	return bool(*doc.Lock), true
}

// privilegeFlags reads system and admin from the raw body of a user read. A user
// that belongs to an account (account_id set) counts as admin: accounts are not
// addressed, and an account's root user administers that account's IAM.
func privilegeFlags(body []byte) (system, admin, known bool) {
	var doc struct {
		System    *flexBool `json:"system"`
		Admin     *flexBool `json:"admin"`
		AccountID string    `json:"account_id"`
	}
	if json.Unmarshal(body, &doc) != nil || doc.System == nil || doc.Admin == nil {
		return false, false, false
	}
	return bool(*doc.System), bool(*doc.Admin) || doc.AccountID != "", true
}
