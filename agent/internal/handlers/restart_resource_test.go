package handlers

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"testing"

	pb "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
)

func TestHandleRestartResource_UnsupportedKind(t *testing.T) {
	req := &pb.RestartResourceRequest{Kind: "Pod", Name: "demo"}
	result := HandleRestartResource(context.Background(), "cmd-2", req, nil, slog.Default())
	errResp := result.GetErrorResponse()
	require.NotNil(t, errResp)
	assert.Contains(t, errResp.GetError(), "restart not supported")
}

func TestHandleRestartResource_MissingFields(t *testing.T) {
	result := HandleRestartResource(context.Background(), "cmd-3", &pb.RestartResourceRequest{Kind: "Deployment"}, nil, slog.Default())
	errResp := result.GetErrorResponse()
	require.NotNil(t, errResp)
	assert.Contains(t, errResp.GetError(), "kind and name are required")
}

func TestHandleRestartResource_Success(t *testing.T) {
	mockRM := new(MockResourceManager)
	mockRM.On("PatchResource", mock.Anything, mock.Anything, "ns", "web", mock.Anything, types.StrategicMergePatchType).
		Return(&unstructured.Unstructured{}, nil)

	req := &pb.RestartResourceRequest{
		Group: "apps", ApiVersion: "v1", Kind: "Deployment", Namespace: "ns", Name: "web",
	}
	result := HandleRestartResource(context.Background(), "cmd-4", req, mockRM, slog.Default())
	resp := result.GetRestartResourceResponse()
	require.NotNil(t, resp)
	assert.Contains(t, resp.GetMessage(), "Successfully restarted")
	mockRM.AssertExpectations(t)
}

func TestDistinctRestartCommandsChangeTheTemplate(t *testing.T) {
	rm := new(MockResourceManager)
	rm.On("PatchResource", mock.Anything, mock.Anything, "ns", "web", mock.Anything, types.StrategicMergePatchType).Return(&unstructured.Unstructured{}, nil)
	for _, id := range []string{"first", "second"} {
		r := HandleRestartResource(t.Context(), id, &pb.RestartResourceRequest{Kind: "Deployment", Namespace: "ns", Name: "web"}, rm, slog.Default())
		require.Empty(t, r.GetRestartResourceResponse().GetError())
		var patch map[string]any
		require.NoError(t, json.Unmarshal(rm.Calls[len(rm.Calls)-1].Arguments.Get(4).([]byte), &patch))
		got, found, err := unstructured.NestedString(patch, "spec", "template", "metadata", "annotations", "cefiro.io/restart-operation")
		require.NoError(t, err)
		require.True(t, found)
		require.Equal(t, id, got)
	}
}

func TestHandleRestartResource_PatchFailure(t *testing.T) {
	mockRM := new(MockResourceManager)
	mockRM.On("PatchResource", mock.Anything, mock.Anything, "ns", "web", mock.Anything, types.StrategicMergePatchType).
		Return(nil, errors.New("forbidden"))

	req := &pb.RestartResourceRequest{
		Group: "apps", ApiVersion: "v1", Kind: "StatefulSet", Namespace: "ns", Name: "web",
	}
	result := HandleRestartResource(context.Background(), "cmd-5", req, mockRM, slog.Default())
	resp := result.GetRestartResourceResponse()
	require.NotNil(t, resp)
	assert.Contains(t, resp.GetError(), "failed to restart StatefulSet/web")
	assert.Contains(t, resp.GetError(), "forbidden")
	assert.False(t, result.MutationNotStarted, "an error that is not a Kubernetes rejection proves nothing")
	mockRM.AssertExpectations(t)
}
