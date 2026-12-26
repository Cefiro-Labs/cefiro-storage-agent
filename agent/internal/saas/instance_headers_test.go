package saas

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/instance"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/agentwire"
	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/types/known/emptypb"
)

// everyRPC issues every RPC of the AgentCommand service, walked from its
// service descriptor so a new RPC is covered too, in descriptor order, on a
// connection Dial built with tokens. It returns the methods, the metadata the
// API received for each (absent when the call never reached it) and the
// error each call ended with.
func everyRPC(t *testing.T, tokens TokenSource, callCtx context.Context) ([]string, map[string]metadata.MD, map[string]error) {
	t.Helper()
	var mu sync.Mutex
	seen := map[string]metadata.MD{}
	listener := bufconn.Listen(bufSize)
	server := grpc.NewServer(grpc.UnknownServiceHandler(func(_ any, stream grpc.ServerStream) error {
		method, _ := grpc.MethodFromServerStream(stream)
		md, _ := metadata.FromIncomingContext(stream.Context())
		mu.Lock()
		seen[method] = md
		mu.Unlock()
		return status.Error(codes.Unimplemented, "recorded")
	}))
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)

	client, err := Dial("bufnet", false, nil, tokens,
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return listener.Dial() }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	require.NoError(t, client.WaitForReady(ctx))
	defer client.Close()
	conn := client.Conn()

	desc := v1.AgentCommand_ServiceDesc
	var methods []string
	errs := map[string]error{}
	for _, m := range desc.Methods {
		method := "/" + desc.ServiceName + "/" + m.MethodName
		methods = append(methods, method)
		errs[method] = conn.Invoke(callCtx, method, &emptypb.Empty{}, &emptypb.Empty{})
	}
	for _, s := range desc.Streams {
		method := "/" + desc.ServiceName + "/" + s.StreamName
		methods = append(methods, method)
		stream, err := conn.NewStream(callCtx, &grpc.StreamDesc{StreamName: s.StreamName, ServerStreams: s.ServerStreams, ClientStreams: s.ClientStreams}, method)
		if err == nil {
			err = stream.RecvMsg(&emptypb.Empty{})
		}
		errs[method] = err
	}
	require.ElementsMatch(t, []string{
		v1.AgentCommand_CommandStream_FullMethodName, v1.AgentCommand_ReportChanges_FullMethodName,
		v1.AgentCommand_ShipLogs_FullMethodName, v1.AgentCommand_SubmitCommandResult_FullMethodName,
	}, methods, "the AgentCommand service changed: check the new RPC is issued on saas.Client's connection")
	mu.Lock()
	defer mu.Unlock()
	return methods, seen, errs
}

// Spec: agent-connection.md criterion 56. Every RPC of the AgentCommand
// service carries the process's instance ID and name when issued on the
// connection saas.Client dials; the caller's own metadata stays, and an
// instance ID a caller set is replaced by the process's. The API's identity
// lease refuses a stream without a UUID instance ID.
func TestEveryAgentCommandRPCCarriesInstanceID(t *testing.T) {
	callCtx := metadata.AppendToOutgoingContext(t.Context(), "x-cefiro-capacity-protocol", "1", agentwire.InstanceIDHeader, "another-process")
	methods, seen, errs := everyRPC(t, staticTokens("token"), callCtx)

	_, err := uuid.Parse(instance.ID())
	require.NoError(t, err, "the API refuses an instance ID that is not a UUID")
	for _, method := range methods {
		require.Equal(t, codes.Unimplemented, status.Code(errs[method]), method)
		md := seen[method]
		require.Equal(t, []string{instance.ID()}, md.Get(agentwire.InstanceIDHeader), method)
		require.Equal(t, []string{instance.Name()}, md.Get(agentwire.InstanceNameHeader), method)
		require.Equal(t, []string{"1"}, md.Get("x-cefiro-capacity-protocol"), method)
	}
}

// countingTokens hands out a new token at every GetToken, or fails with err.
type countingTokens struct {
	mu     sync.Mutex
	issued []string
	err    error
}

func (c *countingTokens) GetToken(context.Context) (string, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.err != nil {
		return "", c.err
	}
	token := fmt.Sprintf("token-%d", len(c.issued)+1)
	c.issued = append(c.issued, token)
	return token, nil
}

func (*countingTokens) RejectToken(string, error) {}

// Spec: agent-connection.md criterion 64. Every RPC of the AgentCommand
// service, unary or stream, carries as its only authorization the token the
// token manager gave for that call, beside the instance identity (criterion
// 56) and the caller's other metadata, which stay; an authorization the
// caller set is replaced. Without a token the call fails with the token
// error and never reaches the API.
func TestInterceptorAttachesMetadataToEveryRPC(t *testing.T) {
	callCtx := metadata.AppendToOutgoingContext(t.Context(), "authorization", "Bearer caller-token", "x-cefiro-capacity-protocol", "1")
	tokens := &countingTokens{}
	methods, seen, errs := everyRPC(t, tokens, callCtx)

	require.Len(t, tokens.issued, len(methods), "one token per call")
	for i, method := range methods {
		require.Equal(t, codes.Unimplemented, status.Code(errs[method]), method)
		md := seen[method]
		require.Equal(t, []string{"Bearer " + tokens.issued[i]}, md.Get("authorization"), method)
		require.Equal(t, []string{"1"}, md.Get("x-cefiro-capacity-protocol"), method)
	}

	noToken := errors.New("token endpoint unreachable")
	methods, seen, errs = everyRPC(t, &countingTokens{err: noToken}, t.Context())
	for _, method := range methods {
		require.ErrorIs(t, errs[method], noToken, method)
		require.ErrorContains(t, errs[method], "failed to get authentication token", method)
	}
	require.Empty(t, seen, "a call without a token reached the API")
}
