package saas

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/grpcutil"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
)

const bufSize = 1024 * 1024

// startTestGrpcServer creates a fake gRPC server on an in-memory buffer listener.
// It does not need to implement any service, only to be listening so the client can connect.
func startTestGrpcServer() (*grpc.Server, *bufconn.Listener) {
	lis := bufconn.Listen(bufSize)
	s := grpc.NewServer()
	go func() {
		// We don't care if it fails, since the test will end soon.
		_ = s.Serve(lis)
	}()
	return s, lis
}

// staticTokens is a token source that hands out one token and drops none.
type staticTokens string

func (s staticTokens) GetToken(context.Context) (string, error) { return string(s), nil }
func (staticTokens) RejectToken(string, error)                  {}

// testTokens authenticates the test connections that issue no RPC of interest.
const testTokens = staticTokens("test-token")

// A connection without a token source is refused: every RPC on it would go
// out unauthenticated (agent-connection criterion 64).
func TestDialRefusesWithoutTokenSource(t *testing.T) {
	client, err := Dial("bufnet", false, nil, nil)
	require.ErrorIs(t, err, errNoTokenSource)
	require.Nil(t, client)
}

// bufDialer dials lis, the in-memory listener of a test server.
func bufDialer(lis *bufconn.Listener) grpc.DialOption {
	return grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return lis.Dial() })
}

func TestSaaSClient(t *testing.T) {

	t.Run("should connect successfully without TLS", func(t *testing.T) {
		grpcServer, lis := startTestGrpcServer()
		defer grpcServer.Stop()

		client, err := Dial("bufnet", false, nil, testTokens, bufDialer(lis), grpc.WithTransportCredentials(insecure.NewCredentials()))
		require.NoError(t, err)
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()

		require.NoError(t, client.WaitForReady(ctx))
		require.NotNil(t, client.Conn())
		client.Close()
		assert.Nil(t, client.Conn(), "Connection should be nil after Close()")
		require.ErrorIs(t, client.WaitForReady(ctx), errClosed)
	})

	t.Run("should fail to connect with an invalid address", func(t *testing.T) {
		client, err := Dial("non-existent-host:9999", false, nil, testTokens)
		require.NoError(t, err, "Dial does not connect")
		defer client.Close()
		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer cancel()

		err = client.WaitForReady(ctx)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "failed to connect to gRPC platform")
	})

	t.Run("Dial does not connect", func(t *testing.T) {
		var dials atomic.Int32
		grpcServer, lis := startTestGrpcServer()
		defer grpcServer.Stop()
		client, err := Dial("bufnet", false, nil, testTokens, grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) {
			dials.Add(1)
			return lis.Dial()
		}))
		require.NoError(t, err)
		defer client.Close()
		require.NotNil(t, client.Conn())
		assert.False(t, client.IsConnected())
		assert.Zero(t, dials.Load(), "Dial connected")
	})

	t.Run("should report connected when link is ready", func(t *testing.T) {
		grpcServer, lis := startTestGrpcServer()
		defer grpcServer.Stop()

		client, err := Dial("bufnet", false, nil, testTokens, bufDialer(lis), grpc.WithTransportCredentials(insecure.NewCredentials()))
		require.NoError(t, err)
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()

		require.NoError(t, client.WaitForReady(ctx))
		assert.True(t, client.IsConnected())
		require.NoError(t, client.WaitForReady(ctx), "a ready connection is ready at once")
		client.Close()
		assert.False(t, client.IsConnected())
	})

	t.Run("should use TLS credentials when requested", func(t *testing.T) {
		// A plaintext server: the dial fails in the TLS handshake, which only
		// TLS credentials attempt, and the failure is permanent.
		grpcServer, lis := startTestGrpcServer()
		defer grpcServer.Stop()
		client, err := Dial("bufnet", true, &tls.Config{MinVersion: tls.VersionTLS12}, testTokens, bufDialer(lis))
		require.NoError(t, err)
		defer client.Close()
		ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		defer cancel()

		err = client.WaitForReady(ctx)
		require.ErrorContains(t, err, "failed to connect to gRPC platform")
		require.ErrorContains(t, err, "tls: first record does not look like a TLS handshake")
		var notReady *grpcutil.NotReadyError
		require.ErrorAs(t, err, &notReady)
		assert.True(t, notReady.Permanent(), "TLS spoken to a plaintext server cannot be repaired by redialling")
	})
}

func TestDial_GrpcNewClientCreationError(t *testing.T) {
	// Invalid credentials exercise the real grpc.NewClient validation without
	// replacing a process-global function.
	_, err := Dial("127.0.0.1:1", false, nil, testTokens, grpc.WithTransportCredentials(nil))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "failed to create gRPC client")
}

// A failed attempt keeps the connection: the next attempt waits on the same
// ClientConn, which the agent builds once, and connects once the API is up.
func TestWaitForReadyRetriesOnTheSameConnection(t *testing.T) {
	lis := bufconn.Listen(bufSize)
	var up atomic.Bool
	client, err := Dial("bufnet", false, nil, testTokens, grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
		if !up.Load() {
			return nil, errors.New("connection refused")
		}
		return lis.DialContext(ctx)
	}))
	require.NoError(t, err)
	defer client.Close()
	first := client.Conn()

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	require.Error(t, client.WaitForReady(ctx))

	grpcServer := grpc.NewServer()
	go func() { _ = grpcServer.Serve(lis) }()
	defer grpcServer.Stop()
	up.Store(true)
	ctx, cancel = context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	require.NoError(t, client.WaitForReady(ctx))
	require.Same(t, first, client.Conn())
}

// A Client asked for TLS without the configuration cmd/server passes
// (api.tls as loaded) refuses before it dials, instead of building a TLS
// configuration of its own.
func TestDialRefusesTLSWithoutConfiguration(t *testing.T) {
	grpcServer, lis := startTestGrpcServer()
	defer grpcServer.Stop()
	var dials atomic.Int32
	client, err := Dial("bufnet", true, nil, testTokens, grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) {
		dials.Add(1)
		return lis.Dial()
	}))
	require.ErrorIs(t, err, errTLSWithoutConfiguration)
	assert.Nil(t, client)
	assert.Zero(t, dials.Load(), "the client dialled without a TLS configuration")
}

// Spec: agent-connection.md, criterion 99. gRPC's own redial backoff, which
// grows to 2 minutes by default, stays within 30 s and its 20 % jitter.
func TestDialCapsTheChannelRedialBackoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var mu sync.Mutex
		var dials []time.Time
		client, err := Dial("passthrough:///api.invalid:443", false, nil, staticTokens("token"),
			grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) {
				mu.Lock()
				defer mu.Unlock()
				dials = append(dials, time.Now())
				return nil, errors.New("connection refused")
			}))
		require.NoError(t, err)
		client.Conn().Connect()
		time.Sleep(10 * time.Minute)
		client.Close()

		mu.Lock()
		defer mu.Unlock()
		require.Greater(t, len(dials), 15)
		for i := 1; i < len(dials); i++ {
			require.LessOrEqual(t, dials[i].Sub(dials[i-1]), 36*time.Second, "attempt %d", i)
		}
	})
}
