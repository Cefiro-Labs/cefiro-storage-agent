package saas

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/grpcutil"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/instance"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/retry"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/agentwire"

	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/encoding/gzip"
	"google.golang.org/grpc/keepalive"
)

// Client is the agent's one gRPC connection to the API. Dial builds it
// without connecting (grpc.NewClient connects lazily), so the agent builds
// every service on it at construction; WaitForReady connects it, and gRPC
// reconnects it for the life of the process. Close ends it.
type Client struct {
	mu   sync.RWMutex
	conn *grpc.ClientConn
}

// errTLSWithoutConfiguration refuses a TLS Dial without the TLS
// configuration: the Client never builds one of its own.
var errTLSWithoutConfiguration = errors.New("TLS requested without a TLS configuration")

// errClosed refuses WaitForReady after Close.
var errClosed = errors.New("saas client closed")

// errNoTokenSource refuses a connection without a token source: every RPC on
// it would go out unauthenticated.
var errNoTokenSource = errors.New("API connection without a token source")

// Dial builds the connection to address. With useTLS it uses tlsConfig, api.tls
// as loaded and validated (config.TLSConfig.Load), as it is,
// insecure_skip_verify included, and refuses without it. Every RPC on the
// connection is authenticated with a token from tokens, which it requires. It
// fails only on a missing token source or TLS configuration, or a target or
// options grpc.NewClient refuses: it does not connect.
func Dial(address string, useTLS bool, tlsConfig *tls.Config, tokens TokenSource, extraOpts ...grpc.DialOption) (*Client, error) {
	if tokens == nil {
		return nil, errNoTokenSource
	}
	authenticate := bearer{tokens: tokens}
	// gRPC's own redial backoff grows to 2 minutes, and no stream opens before
	// the transport is back.
	redial := backoff.DefaultConfig
	redial.MaxDelay = retry.OutageCap
	dialOpts := []grpc.DialOption{
		// MinConnectTimeout is gRPC's default, which ConnectParams replaces.
		grpc.WithConnectParams(grpc.ConnectParams{Backoff: redial, MinConnectTimeout: 20 * time.Second}),
		// Compress outbound stream payloads (full-sync ChangeSets) to save bandwidth.
		grpc.WithDefaultCallOptions(grpc.UseCompressor(gzip.Name)),
		// Never more often than the API's keepalive enforcement allows
		// (agentwire.ServerKeepaliveMinTime): it would close the transport.
		grpc.WithKeepaliveParams(keepalive.ClientParameters{
			Time:                agentwire.AgentKeepaliveTime,
			Timeout:             15 * time.Second,
			PermitWithoutStream: true,
		}),
		// Every AgentCommand RPC carries the process's instance identity and
		// a bearer token of its own, whose rejection drops exactly that token
		// (docs/specs/agent-connection.md, criteria 56, 46 and 64). The agent
		// dials once, so this is the one place that sets them.
		grpc.WithChainUnaryInterceptor(instance.UnaryClientInterceptor, authenticate.unary),
		grpc.WithChainStreamInterceptor(instance.StreamClientInterceptor, authenticate.stream),
	}

	if useTLS {
		if tlsConfig == nil {
			return nil, errTLSWithoutConfiguration
		}
		dialOpts = append(dialOpts, grpc.WithTransportCredentials(credentials.NewTLS(tlsConfig.Clone())))
	} else {
		dialOpts = append(dialOpts, grpc.WithTransportCredentials(insecure.NewCredentials()))
	}

	dialOpts = append(dialOpts, extraOpts...)

	conn, err := grpc.NewClient(grpcutil.DialTarget(address), dialOpts...)
	if err != nil {
		return nil, fmt.Errorf("failed to create gRPC client: %w", err)
	}
	return &Client{conn: conn}, nil
}

// WaitForReady connects the connection and waits, within ctx, until it is
// Ready: one dial attempt of the agent's redial loop. It fails at ctx's end
// when the API is unreachable, naming the channel's last connection error
// (grpcutil.WaitForReady). gRPC's own reconnect backoff is reset first: the
// redial loop has already waited its own, so the attempt connects at once,
// as a fresh connection did.
func (c *Client) WaitForReady(ctx context.Context) error {
	conn := c.Conn()
	if conn == nil {
		return errClosed
	}
	conn.ResetConnectBackoff()
	if err := grpcutil.WaitForReady(ctx, conn); err != nil {
		return fmt.Errorf("failed to connect to gRPC platform: %w", err)
	}
	return nil
}

// Conn returns the connection, or nil once closed.
func (c *Client) Conn() *grpc.ClientConn {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.conn
}

// IsConnected reports whether the underlying gRPC connection currently exists
// and is in the READY state. It is consulted by the readiness health check so
// the pod only reports 1/1 once the link to the API is actually usable — not
// merely because a *Client object was allocated.
func (c *Client) IsConnected() bool {
	c.mu.RLock()
	conn := c.conn
	c.mu.RUnlock()
	if conn == nil {
		return false
	}
	return conn.GetState() == connectivity.Ready
}

// Close closes the connection; the agent's ordered shutdown does, after every
// user of it stopped.
func (c *Client) Close() {
	c.mu.Lock()
	conn := c.conn
	c.conn = nil
	c.mu.Unlock()
	if conn != nil {
		conn.Close()
	}
}
