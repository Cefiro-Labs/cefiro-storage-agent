package commandstream

import (
	"context"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"testing/synctest"

	agenterrors "github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/errors"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/handlers"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kube"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/agentwire"
	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// blockingLogReader holds every pod log read until release is closed and
// records how many run at once. Its lists answer at once.
type blockingLogReader struct {
	panicResourceManager
	release chan struct{}

	mu                    sync.Mutex
	running, peak, starts int
}

func (r *blockingLogReader) GetPodLogs(ctx context.Context, _, _ string, _ kube.PodLogOptions) (string, bool, error) {
	r.mu.Lock()
	r.running++
	r.starts++
	r.peak = max(r.peak, r.running)
	r.mu.Unlock()
	defer func() {
		r.mu.Lock()
		r.running--
		r.mu.Unlock()
	}()
	select {
	case <-r.release:
		return "line\n", false, nil
	case <-ctx.Done():
		return "", false, ctx.Err()
	}
}

func (r *blockingLogReader) ListResources(_ context.Context, gvk schema.GroupVersionKind, opts kube.ListOptions) (*unstructured.UnstructuredList, error) {
	list := &unstructured.UnstructuredList{}
	if name, ok := strings.CutPrefix(opts.FieldSelector, "metadata.name="); ok && gvk.Kind == "Pod" {
		// Both identity checks observe the same Ceph daemon pod.
		list.Items = append(list.Items, unstructured.Unstructured{Object: map[string]interface{}{"metadata": map[string]interface{}{
			"name": name, "namespace": opts.Namespace, "uid": "test-mon-pod-uid",
			"labels": map[string]interface{}{"rook_cluster": opts.Namespace},
		}}})
	}
	return list, nil
}

func (r *blockingLogReader) counts() (running, peak, starts int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.running, r.peak, r.starts
}

// takeResults returns the results queued so far, by command ID.
func takeResults(results <-chan outgoingResult) map[string]*v1.CommandResult {
	got := map[string]*v1.CommandResult{}
	for {
		select {
		case out := <-results:
			got[out.result.GetCommandId()] = out.result
		default:
			return got
		}
	}
}

// Spec: docs/specs/agent-log-access.md criterion 24. At most two
// get_logs_request reads run at once, of the eight command slots: a third is
// answered busy at once, with no Kubernetes call and no mutation_not_started
// flag, while another command still runs; a read that ends frees its place.
func TestConcurrentGetLogsAreBounded(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		eh := agenterrors.NewErrorHandler(slog.Default())
		reader := &blockingLogReader{release: make(chan struct{})}
		dispatcher := withoutPolicyGate(NewCommandDispatcher(slog.Default(), reader, nil, nil, newRunContext(context.Background())))
		dispatcher.hooks.LogScope = func() handlers.LogScope { return handlers.LogScope{Ceph: []string{"rook-ceph"}} }
		dispatcher.hooks.ReadNamespaces = func() []string { return []string{"rook-ceph"} }
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		cp := NewCommandProcessor(slog.Default(), eh, dispatcher, newRunContext(ctx), commandQueues{})
		commands := make(chan receivedCommand, maxConcurrentCommands)
		results := make(chan outgoingResult, maxConcurrentCommands)
		cp.commandChan, cp.resultChan = commands, results
		cp.Start()

		getLogs := func(id string) receivedCommand {
			return receivedCommand{cmd: &v1.Command{Id: id, Payload: &v1.Command_GetLogsRequest{
				GetLogsRequest: &v1.GetLogsRequest{Namespace: "rook-ceph", PodName: "rook-ceph-mon-a", TailLines: -1}}}}
		}
		for _, id := range []string{"logs-1", "logs-2", "logs-3"} {
			commands <- getLogs(id)
		}
		synctest.Wait()
		running, _, starts := reader.counts()
		require.Equal(t, maxConcurrentLogReads, running, "two reads hold their places")
		require.Equal(t, maxConcurrentLogReads, starts, "the third never reached Kubernetes")
		answered := takeResults(results)
		require.Len(t, answered, 1, "the third read is answered at once")
		for id, busy := range answered {
			assert.True(t, strings.HasPrefix(busy.GetGetLogsResponse().GetError(), agentwire.LogReadBusy), "%s: %v", id, busy)
			assert.Empty(t, busy.GetGetLogsResponse().GetLogs(), id)
			assert.False(t, busy.GetMutationNotStarted(), "a refused read carries no mutation flag")
		}

		// The other command slots stay free while both reads wait.
		commands <- receivedCommand{cmd: &v1.Command{Id: "list-1", Payload: &v1.Command_ListResourcesRequest{
			ListResourcesRequest: &v1.ListResourcesRequest{ApiVersion: "v1", Kind: "Pod", Namespace: "rook-ceph"}}}}
		synctest.Wait()
		listed := takeResults(results)
		require.Contains(t, listed, "list-1")
		assert.Empty(t, listed["list-1"].GetErrorResponse().GetError())
		assert.Empty(t, listed["list-1"].GetListResourcesResponse().GetError())

		close(reader.release)
		synctest.Wait()
		read := takeResults(results)
		require.Len(t, read, maxConcurrentLogReads)
		for id, res := range read {
			assert.Equal(t, "line\n", res.GetGetLogsResponse().GetLogs(), id)
		}

		// A read that ended freed its place.
		commands <- getLogs("logs-4")
		synctest.Wait()
		later := takeResults(results)
		require.Contains(t, later, "logs-4")
		assert.Empty(t, later["logs-4"].GetGetLogsResponse().GetError())
		_, peak, starts := reader.counts()
		assert.Equal(t, maxConcurrentLogReads, peak)
		assert.Equal(t, maxConcurrentLogReads+1, starts)
		cancel()
		synctest.Wait()
	})
}
