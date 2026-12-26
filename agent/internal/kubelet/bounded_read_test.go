package kubelet

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"

	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/rest"
)

// countingTransport counts the response body bytes the client reads.
type countingTransport struct {
	rt   http.RoundTripper
	read *atomic.Int64
}

func (t countingTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	resp, err := t.rt.RoundTrip(r)
	if resp != nil {
		resp.Body = countingBody{resp.Body, t.read}
	}
	return resp, err
}

type countingBody struct {
	io.ReadCloser
	read *atomic.Int64
}

func (b countingBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	b.read.Add(int64(n))
	return n, err
}

// sizedAnswer answers ?status=&size= with that status and that many bytes of
// "e".
func sizedAnswer(w http.ResponseWriter, r *http.Request) {
	status, _ := strconv.Atoi(r.URL.Query().Get("status"))
	size, _ := strconv.Atoi(r.URL.Query().Get("size"))
	w.WriteHeader(status)
	_, _ = io.WriteString(w, strings.Repeat("e", size))
}

// withAnswer makes every request of hc ask the test server for status and
// size, and counts what the client reads of the body.
func withAnswer(hc *http.Client, status, size *atomic.Int64, read *atomic.Int64) {
	next := hc.Transport
	hc.Transport = countingTransport{rt: roundTripperFunc(func(r *http.Request) (*http.Response, error) {
		q := r.URL.Query()
		q.Set("status", strconv.FormatInt(status.Load(), 10))
		q.Set("size", strconv.FormatInt(size.Load(), 10))
		r = r.Clone(r.Context())
		r.URL.RawQuery = q.Encode()
		return next.RoundTrip(r)
	}), read: read}
}

type roundTripperFunc func(*http.Request) (*http.Response, error)

func (f roundTripperFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

// Kubelet spec criteria 30 and 41 and the auto-mode fallback table: the
// direct and the API-server proxy reads share one bounded read. An error
// answer (direct: any status but 200; proxy: any non-2xx) is read at most
// 4 KiB whatever its size and returned as an error naming the status with a
// 200-character snippet; a success body over the cap is an error, one at the
// cap is returned. A direct 401 or 403 falls back to the proxy whatever its
// body size; no other answer does.
func TestBoundedReadSharedByRoutes(t *testing.T) {
	const (
		max       = 16 << 10
		large     = 4 * max // over the cap and over the 4 KiB error read
		errorRead = 4 << 10 // spec: a non-success answer is read at most 4 KiB
		snip      = 200     // spec: the error carries a 200-character snippet
	)
	var status, size, read atomic.Int64

	kubeletSrv := httptest.NewTLSServer(http.HandlerFunc(sizedAnswer))
	t.Cleanup(kubeletSrv.Close)
	ks := &kubeletServer{Server: kubeletSrv}
	direct, err := New(restWithCA(ks.caPEM()), fake.NewSimpleClientset(), Options{Mode: ModeDirect, Token: agentTokenOptIn}, testLogger(io.Discard))
	if err != nil {
		t.Fatal(err)
	}
	direct.maxBodyBytes = max
	withAnswer(direct.direct, &status, &size, &read)
	node := nodeAt("n1", "127.0.0.1", ks.port(t))

	apiserver := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/nodes/n1/proxy/stats/summary" {
			http.NotFound(w, r)
			return
		}
		sizedAnswer(w, r)
	}))
	t.Cleanup(apiserver.Close)
	cs, err := kubernetes.NewForConfig(&rest.Config{Host: apiserver.URL})
	if err != nil {
		t.Fatal(err)
	}
	proxy, err := New(nil, cs, Options{Mode: ModeProxy}, testLogger(io.Discard))
	if err != nil {
		t.Fatal(err)
	}
	proxy.maxBodyBytes = max
	withAnswer(proxy.proxy, &status, &size, &read)

	type outcome struct {
		err      string // "" = the body is returned whole
		fallback bool   // direct only
	}
	for _, tc := range []struct {
		status, size  int
		direct, proxy outcome
	}{
		{200, 100, outcome{}, outcome{}},
		{200, max, outcome{}, outcome{}},
		{200, max + 1, outcome{err: "response exceeds 16384 bytes"}, outcome{err: "response exceeds 16384 bytes"}},
		// Each route keeps its success predicate: direct 200, proxy any 2xx.
		{202, 100, outcome{err: "HTTP 202"}, outcome{}},
		{401, large, outcome{err: "HTTP 401", fallback: true}, outcome{err: "HTTP 401"}},
		{403, large, outcome{err: "HTTP 403", fallback: true}, outcome{err: "HTTP 403"}},
		{403, 100, outcome{err: "HTTP 403", fallback: true}, outcome{err: "HTTP 403"}},
		{404, large, outcome{err: "HTTP 404"}, outcome{err: "HTTP 404"}},
	} {
		for _, route := range []string{"direct", "proxy"} {
			name := route + "/" + strconv.Itoa(tc.status) + "/" + strconv.Itoa(tc.size)
			status.Store(int64(tc.status))
			size.Store(int64(tc.size))
			read.Store(0)
			var body []byte
			var err error
			want := tc.proxy
			fallback := false
			if route == "direct" {
				want = tc.direct
				var derr *directErr
				body, derr = direct.getDirect(context.Background(), node, "/stats/summary")
				err = errOf(derr)
				fallback = derr != nil && derr.fallback
			} else {
				body, err = proxy.getViaProxy(context.Background(), "n1", "/stats/summary")
			}
			if want.err == "" {
				if err != nil || len(body) != tc.size {
					t.Errorf("%s: got %d bytes, err %v; want the whole body", name, len(body), err)
				}
				continue
			}
			if err == nil || !strings.Contains(err.Error(), want.err) {
				t.Errorf("%s: err %.300v, want one naming %q", name, err, want.err)
				continue
			}
			if fallback != want.fallback {
				t.Errorf("%s: fallback %v, want %v", name, fallback, want.fallback)
			}
			if strings.HasPrefix(want.err, "HTTP") {
				if n := read.Load(); n > errorRead {
					t.Errorf("%s: read %d bytes of an error answer, want at most %d", name, n, errorRead)
				}
				shown := strings.Repeat("e", min(tc.size, snip))
				if tc.size > snip {
					shown += "..."
				}
				if !strings.HasSuffix(err.Error(), ": "+shown) {
					t.Errorf("%s: err %.300v, want the %d-character snippet", name, err, snip)
				}
			} else if n := read.Load(); n > max+1 {
				t.Errorf("%s: read %d bytes of an oversized body, want at most %d", name, n, max+1)
			}
		}
	}

	// In auto, a 401 or 403 with an error body over the cap falls back to the
	// proxy.
	auto, err := New(restWithCA(ks.caPEM()), fake.NewSimpleClientset(), Options{Mode: ModeAuto, Token: agentTokenOptIn}, testLogger(io.Discard))
	if err != nil {
		t.Fatal(err)
	}
	auto.maxBodyBytes = max
	withAnswer(auto.direct, &status, &size, &read)
	proxyCalls := stubProxy(auto, summaryJSON, nil)
	status.Store(http.StatusForbidden)
	size.Store(large)
	if body, err := auto.Get(context.Background(), node, "/stats/summary"); err != nil || string(body) != summaryJSON || proxyCalls.Load() != 1 {
		t.Fatalf("auto with a large 403: %s, %v (proxy calls %d)", body, err, proxyCalls.Load())
	}
}
