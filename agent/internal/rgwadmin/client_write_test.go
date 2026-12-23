package rgwadmin

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptrace"
	"sync"
	"testing"

	api "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/rgwadmin"

	"github.com/stretchr/testify/require"
)

type transportFunc func(*http.Request) (*http.Response, error)

func (f transportFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func gatewayRequest(t *testing.T, ctx context.Context) *http.Request {
	t.Helper()
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, "https://rgw.example/admin/user", nil)
	require.NoError(t, err)
	return req
}

// Criterion 16: a cancelled call returns while the transport's write goroutine
// still runs. What it notes afterwards belongs to that call and never to the
// next one, whose request may not have been written.
func TestALateWriteOfACancelledCallNeverMarksTheNextOne(t *testing.T) {
	var late []*httptrace.ClientTrace
	g := &gatewayClient{client: &http.Client{Transport: transportFunc(func(r *http.Request) (*http.Response, error) {
		for _, trace := range late {
			trace.WroteHeaders()
			trace.WroteRequest(httptrace.WroteRequestInfo{})
		}
		late = append(late, httptrace.ContextClientTrace(r.Context()))
		return nil, errors.New("dial tcp: connection refused")
	})}}
	for range 2 {
		g.reset()
		_, err := g.Do(gatewayRequest(t, t.Context()))
		require.Error(t, err)
		require.False(t, g.written())
		require.Equal(t, api.CodeUnreachable, g.classify(err, api.OpKeyCreate).Code)
	}
}

// The write goroutine and the caller of a cancelled call run at once: the race
// detector judges this one. A request whose headers were handed over is never
// "not started".
func TestTheWriteFlagIsSharedSafelyWithTheTransport(t *testing.T) {
	var writers sync.WaitGroup
	defer writers.Wait()
	g := &gatewayClient{client: &http.Client{Transport: transportFunc(func(r *http.Request) (*http.Response, error) {
		trace := httptrace.ContextClientTrace(r.Context())
		trace.WroteHeaders()
		writers.Go(func() { trace.WroteRequest(httptrace.WroteRequestInfo{}) })
		return nil, context.DeadlineExceeded
	})}}
	g.reset()
	_, err := g.Do(gatewayRequest(t, t.Context()))
	require.Error(t, err)
	require.True(t, g.written())
	require.Equal(t, api.CodeTimeout, g.classify(err, api.OpKeyCreate).Code)
}
