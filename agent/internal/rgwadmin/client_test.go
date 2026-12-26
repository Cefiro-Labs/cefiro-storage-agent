package rgwadmin

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	api "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/rgwadmin"
)

const svcHost = "rook-ceph-rgw-my-store.rook-ceph.svc"

// serveWith restarts the double's server with a certificate for names.
func (e *env) serveWith(names ...string) {
	e.server.Close()
	e.server = httptest.NewUnstartedServer(e.rgw)
	e.server.TLS = &tls.Config{Certificates: []tls.Certificate{e.ca.leaf(e.t, names...)}}
	e.server.Config.ErrorLog = quietLog
	e.server.StartTLS()
	e.t.Cleanup(e.server.Close)
}

func withDNSName(name string) envOption {
	return func(e *env, _ *Config) {
		e.kube.objects["CephObjectStore"] = []unstructured.Unstructured{storeObject(testStoreUID, int64(443), "https://x", map[string]any{
			"hosting": map[string]any{"advertiseEndpoint": map[string]any{"dnsName": name, "port": int64(80), "useTls": false}},
		})}
	}
}

// TestRGWEndpointComesFromTheStoreAndNeverDowngrades: criterion 13.
func TestRGWEndpointComesFromTheStoreAndNeverDowngrades(t *testing.T) {
	t.Run("the Service and the secure port, whatever the spec advertises", func(t *testing.T) {
		e := newEnv(t, withDNSName("evil.example.com"))
		e.kube.objects["CephObjectStore"][0].Object["status"] = map[string]any{"info": map[string]any{
			"endpoint": "http://evil.example.com:80", "secureEndpoint": "https://evil.example.com:443"}}
		_, err := e.run(api.OpUserInfo, "uid", "alice")
		require.NoError(t, err)
		require.NotEmpty(t, e.dialed)
		for _, addr := range e.dialed {
			assert.Equal(t, svcHost+":443", addr)
		}
	})
	t.Run("the live securePort is the port", func(t *testing.T) {
		e := newEnv(t)
		e.kube.objects["CephObjectStore"] = []unstructured.Unstructured{storeObject(testStoreUID, int64(8443), "https://x", nil)}
		_, err := e.run(api.OpUserInfo, "uid", "alice")
		require.NoError(t, err)
		assert.Equal(t, svcHost+":8443", e.dialed[0])
	})
	t.Run("a store with no HTTPS is never called over http", func(t *testing.T) {
		e := newEnv(t)
		e.kube.objects["CephObjectStore"] = []unstructured.Unstructured{storeObject(testStoreUID, nil, "", map[string]any{
			"hosting": map[string]any{"advertiseEndpoint": map[string]any{"dnsName": "plain.example.com", "port": int64(80), "useTls": false}}})}
		_, err := e.run(api.OpUserList)
		wantCode(t, err, api.CodeNoTLS)
		assert.Empty(t, e.dialed)
		assert.Empty(t, e.rgw.seen())
	})
	t.Run("the target URL is https", func(t *testing.T) {
		tgt := target{store: "s", namespace: "n", port: 443}
		assert.Equal(t, "https://rook-ceph-rgw-s.n.svc:443", tgt.url())
	})
}

// TestRGWTransportNeverSkipsVerification: criterion 14.
func TestRGWTransportNeverSkipsVerification(t *testing.T) {
	t.Run("a CA the agent does not hold", func(t *testing.T) {
		other := newTestCA(t, "other")
		e := newEnv(t, func(_ *env, c *Config) { c.Roots = other.pool })
		_, err := e.run(api.OpUserInfo, "uid", "alice")
		wantCode(t, err, api.CodeTLSUnverified)
		assert.True(t, err.(*Error).MutationNotStarted())
		assert.Empty(t, e.rgw.seen(), "no request was written")
	})
	t.Run("a system root is not trusted", func(t *testing.T) {
		e := newEnv(t, func(_ *env, c *Config) { c.Roots = nil })
		file := filepath.Join(t.TempDir(), "roots.pem")
		require.NoError(t, os.WriteFile(file, e.ca.pem, 0o600))
		t.Setenv("SSL_CERT_FILE", file)
		_, err := e.run(api.OpUserInfo, "uid", "alice")
		wantCode(t, err, api.CodeTLSUnverified)
		assert.Empty(t, e.rgw.seen())
	})
	t.Run("neither file", func(t *testing.T) {
		e := newEnv(t, func(_ *env, c *Config) { c.Roots = nil })
		for _, op := range []string{api.OpUserList, api.OpUserInfo} {
			_, err := e.run(op, argsKV(op)...)
			wantCode(t, err, api.CodeTLSUnverified)
		}
		assert.Empty(t, e.rgw.seen())
	})
	t.Run("a certificate for another name", func(t *testing.T) {
		e := newEnv(t)
		e.serveWith("other.example.com")
		_, err := e.run(api.OpUserInfo, "uid", "alice")
		wantCode(t, err, api.CodeTLSUnverified)
		assert.Empty(t, e.rgw.seen())
	})
	t.Run("the Service name with cluster.local is accepted", func(t *testing.T) {
		e := newEnv(t)
		e.serveWith(svcHost + ".cluster.local")
		_, err := e.run(api.OpUserInfo, "uid", "alice")
		require.NoError(t, err)
	})
	t.Run("the SNI is the name being verified: the Service's first, the next after a mismatch", func(t *testing.T) {
		e := newEnv(t, withDNSName("s3.example.com"))
		leaf := e.ca.leaf(t, "s3.example.com")
		var mu sync.Mutex
		var seen []string
		e.server.Close()
		e.server = httptest.NewUnstartedServer(e.rgw)
		e.server.TLS = &tls.Config{GetCertificate: func(h *tls.ClientHelloInfo) (*tls.Certificate, error) {
			mu.Lock()
			seen = append(seen, h.ServerName)
			mu.Unlock()
			return &leaf, nil
		}}
		e.server.Config.ErrorLog = quietLog
		e.server.StartTLS()
		t.Cleanup(e.server.Close)
		_, err := e.run(api.OpUserInfo, "uid", "alice")
		require.NoError(t, err)
		mu.Lock()
		defer mu.Unlock()
		assert.Equal(t, []string{svcHost, svcHost + ".cluster.local", "s3.example.com"}, seen)
	})
	t.Run("the advertised DNS name is accepted when the store has it", func(t *testing.T) {
		e := newEnv(t, withDNSName("s3.example.com"))
		e.serveWith("s3.example.com")
		_, err := e.run(api.OpUserInfo, "uid", "alice")
		require.NoError(t, err)
		for _, addr := range e.dialed {
			assert.Equal(t, svcHost+":443", addr, "still the Service")
		}
	})
	t.Run("the advertised DNS name is not accepted when the store has none", func(t *testing.T) {
		e := newEnv(t)
		e.serveWith("s3.example.com")
		_, err := e.run(api.OpUserInfo, "uid", "alice")
		wantCode(t, err, api.CodeTLSUnverified)
	})
	t.Run("TLS older than 1.2 fails before a request", func(t *testing.T) {
		e := newEnv(t)
		e.server.Close()
		e.server = httptest.NewUnstartedServer(e.rgw)
		e.server.TLS = &tls.Config{Certificates: []tls.Certificate{e.ca.leaf(t, svcHost)}, MaxVersion: tls.VersionTLS11}
		e.server.Config.ErrorLog = quietLog
		e.server.StartTLS()
		t.Cleanup(e.server.Close)
		_, err := e.run(api.OpUserInfo, "uid", "alice")
		require.Error(t, err)
		assert.True(t, err.(*Error).MutationNotStarted())
		assert.Empty(t, e.rgw.seen())
	})
	t.Run("the source never sets InsecureSkipVerify", func(t *testing.T) {
		src, err := os.ReadFile("client.go")
		require.NoError(t, err)
		assert.NotContains(t, strings.ReplaceAll(string(src), "InsecureSkipVerify` or", ""), "InsecureSkipVerify:")
		assert.NotContains(t, string(src), "x509.SystemCertPool")
	})
}

func argsKV(op string) []string {
	args := argsFor(op, "alice")
	var kv []string
	for k, v := range args {
		if k != "store" && k != "store_uid" {
			kv = append(kv, k, v)
		}
	}
	return kv
}

func TestLoadRootsRefusesAnUnreadableOrEmptyBundle(t *testing.T) {
	dir := t.TempDir()
	empty := filepath.Join(dir, "empty.pem")
	require.NoError(t, os.WriteFile(empty, nil, 0o600))
	_, err := LoadRoots(filepath.Join(dir, "missing.pem"), "")
	require.Error(t, err)
	_, err = LoadRoots(empty, "")
	require.Error(t, err)

	ca := newTestCA(t, "ca")
	good := filepath.Join(dir, "ca.pem")
	require.NoError(t, os.WriteFile(good, ca.pem, 0o600))
	pool, err := LoadRoots(good, "")
	require.NoError(t, err)
	assert.Len(t, pool.Subjects(), 1) //nolint:staticcheck // counting the pool is the test

	svc := newTestCA(t, "svc")
	svcFile := filepath.Join(dir, "svc.pem")
	require.NoError(t, os.WriteFile(svcFile, svc.pem, 0o600))
	pool, err = LoadRoots(good, svcFile)
	require.NoError(t, err)
	assert.Len(t, pool.Subjects(), 2) //nolint:staticcheck
	pool, err = LoadRoots("", filepath.Join(dir, "absent.pem"))
	require.NoError(t, err)
	assert.Empty(t, pool.Subjects(), "neither file: an empty pool, never nil") //nolint:staticcheck
}

// TestRGWTransportIgnoresProxiesAndRedirects: criterion 15.
func TestRGWTransportIgnoresProxiesAndRedirects(t *testing.T) {
	t.Run("the transport has no proxy function", func(t *testing.T) {
		// http.ProxyFromEnvironment reads the environment once per process, so
		// the environment-based subtest below proves nothing after another test
		// made a request; this one does not depend on it.
		c := newHTTPClient(nil, svcHost, nil, defaultTimeouts())
		assert.Nil(t, c.Transport.(*http.Transport).Proxy)
		req, _ := http.NewRequest(http.MethodGet, "https://elsewhere.invalid", nil)
		assert.ErrorIs(t, c.CheckRedirect(req, nil), http.ErrUseLastResponse)
	})
	t.Run("the environment's proxy is ignored", func(t *testing.T) {
		t.Setenv("HTTPS_PROXY", "http://127.0.0.1:1")
		t.Setenv("HTTP_PROXY", "http://127.0.0.1:1")
		t.Setenv("NO_PROXY", "")
		e := newEnv(t)
		_, err := e.run(api.OpUserInfo, "uid", "alice")
		require.NoError(t, err)
		for _, addr := range e.dialed {
			assert.Equal(t, svcHost+":443", addr, "a proxy would have been dialed")
		}
	})
	t.Run("a redirect is not followed", func(t *testing.T) {
		e := newEnv(t)
		e.rgw.override = func(*http.Request) (int, string) { return http.StatusFound, "" }
		e.server.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			e.rgw.mu.Lock()
			e.rgw.requests = append(e.rgw.requests, recorded{r.Method, r.URL.Path, r.URL.Query()})
			e.rgw.mu.Unlock()
			http.Redirect(w, r, "https://elsewhere.invalid/admin/user", http.StatusFound)
		})
		_, err := e.run(api.OpUserInfo, "uid", "alice")
		wantCode(t, err, api.CodeGatewayError)
		assert.Len(t, e.rgw.seen(), 1, "the redirect target was not requested")
		assert.Len(t, e.dialed, 1)
	})
	t.Run("a body over 4 MiB is not decoded", func(t *testing.T) {
		for _, op := range []string{api.OpUserInfo, api.OpKeyCreate} {
			e := newEnv(t)
			big := `{"user_id":"alice","pad":"` + strings.Repeat("x", 5<<20) + `"}`
			// On a write only the write's answer is the big one; the read before
			// it is answered by the model.
			e.rgw.override = func(r *http.Request) (int, string) {
				if op != api.OpUserInfo && r.Method == http.MethodGet {
					return 0, ""
				}
				return 200, big
			}
			_, err := e.run(op, argsKV(op)...)
			wantCode(t, err, api.CodeInvalidResponse)
			assert.False(t, err.(*Error).MutationNotStarted())
		}
		e := newEnv(t)
		e.rgw.override = func(*http.Request) (int, string) {
			return 200, `{"user_id":"alice","pad":"` + strings.Repeat("x", 5<<20) + `"}`
		}
		_, err := e.run(api.OpKeyCreate, argsKV(api.OpKeyCreate)...)
		wantCode(t, err, api.CodeInvalidResponse)
		assert.True(t, err.(*Error).MutationNotStarted(), "an unreadable guard read changed nothing")
	})
}

// TestRGWTimeoutsLeaveMutationsUncertain: criterion 16.
func TestRGWTimeoutsLeaveMutationsUncertain(t *testing.T) {
	// Only the wait for the gateway's answer is short, and the gateway holds it for far longer. Opening the
	// connection keeps the production bounds: on a busy machine the handshake outlasts a short one, and a call
	// that was never written is unreachable, not a timeout.
	short := &timeouts{dial: 5 * time.Second, handshake: 5 * time.Second, header: 300 * time.Millisecond, call: 15 * time.Second, list: 30 * time.Second}
	hangOn := func(match func(*http.Request) bool) envOption {
		return func(e *env, c *Config) {
			c.Timeouts = short
			e.rgw.onRequest = func(r *http.Request) {
				if match(r) {
					pause(r, time.Minute) // ends when the client gives up
				}
			}
		}
	}
	isWrite := func(r *http.Request) bool { return r.Method != http.MethodGet }

	t.Run("a mutation that timed out after the write is unknown, never a retry", func(t *testing.T) {
		e := newEnv(t, hangOn(isWrite))
		_, err := e.run(api.OpKeyCreate, "uid", "alice")
		wantCode(t, err, api.CodeTimeout)
		assert.False(t, err.(*Error).MutationNotStarted())
		assert.Contains(t, err.Error(), "Outcome unknown")
		assert.NotContains(t, err.Error(), "retry;", "a mutation is never told to retry")
		assert.Len(t, e.rgw.writes(), 1, "the request was written")
	})
	t.Run("a read that fails before a write leaves the write not started", func(t *testing.T) {
		for _, op := range api.Operations {
			if api.IsReadOnly(op) {
				continue
			}
			e := newEnv(t, hangOn(func(r *http.Request) bool { return r.Method == http.MethodGet }))
			_, err := e.run(op, argsKV(op)...)
			wantCode(t, err, api.CodeTimeout)
			assert.True(t, err.(*Error).MutationNotStarted(), op)
			assert.NotContains(t, err.Error(), "Outcome unknown", op)
			assert.Empty(t, e.rgw.writes(), "%s: nothing was written", op)
		}
	})
	t.Run("a read that timed out suggests a retry", func(t *testing.T) {
		e := newEnv(t, hangOn(func(*http.Request) bool { return true }))
		_, err := e.run(api.OpUserInfo, "uid", "alice")
		wantCode(t, err, api.CodeTimeout)
		assert.Contains(t, err.Error(), "retry")
	})
	t.Run("a transport error after the write is unknown", func(t *testing.T) {
		e := newEnv(t)
		e.server.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodGet {
				e.rgw.ServeHTTP(w, r)
				return
			}
			e.rgw.mu.Lock()
			e.rgw.requests = append(e.rgw.requests, recorded{r.Method, r.URL.Path, r.URL.Query()})
			e.rgw.mu.Unlock()
			conn, _, _ := w.(http.Hijacker).Hijack()
			_ = conn.Close()
		})
		_, err := e.run(api.OpKeyCreate, "uid", "alice")
		wantCode(t, err, api.CodeGatewayError)
		assert.False(t, err.(*Error).MutationNotStarted())
	})
	t.Run("a connection that never opens is not started", func(t *testing.T) {
		e := newEnv(t, func(_ *env, c *Config) {
			c.Dial = func(context.Context, string, string) (net.Conn, error) { return nil, errors.New("connection refused") }
		})
		for _, op := range []string{api.OpUserInfo, api.OpKeyCreate} {
			_, err := e.run(op, argsKV(op)...)
			wantCode(t, err, api.CodeUnreachable)
			assert.True(t, err.(*Error).MutationNotStarted())
		}
	})
	t.Run("the production bounds", func(t *testing.T) {
		d := defaultTimeouts()
		assert.Equal(t, 5*time.Second, d.dial)
		assert.Equal(t, 5*time.Second, d.handshake)
		assert.Equal(t, 10*time.Second, d.header)
		assert.Equal(t, 15*time.Second, d.call)
		assert.Equal(t, 30*time.Second, d.list)
	})
}
