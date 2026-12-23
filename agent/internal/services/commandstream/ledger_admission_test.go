package commandstream

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"sync/atomic"
	"testing"
	"testing/synctest"

	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

func TestPendingCommandCapacityNeverEvictsUncertainMutations(t *testing.T) {
	var ledger commandLedger
	for i := 0; i < 4096; i++ {
		record, result, reserved := ledger.reserve(context.Background(), fmt.Sprint(i), [32]byte{}, func() {})
		require.True(t, reserved)
		require.NotNil(t, record)
		require.Nil(t, result)
	}
	record, result, reserved := ledger.reserve(context.Background(), "excess", [32]byte{}, func() {})
	require.False(t, reserved)
	require.Nil(t, record)
	require.Contains(t, result.GetErrorResponse().Error, "capacity exhausted")
	require.Len(t, ledger.entries, 4096)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	record, result, reserved = ledger.reserve(ctx, "0", [32]byte{}, func() {})
	require.False(t, reserved)
	require.Nil(t, record)
	require.Nil(t, result)
	require.Len(t, ledger.entries, 4096)
}

// The ledger runs a mutation once per command ID: a duplicate delivery that
// arrives while the first runs waits for it, one that arrives later gets a copy
// of the kept result, and neither runs it again. A different payload under
// the same ID is refused without running.
func TestCommandLedgerRunsAMutationOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var ledger commandLedger
		var runs atomic.Int32
		release := make(chan struct{})
		exec := func() *v1.CommandResult {
			runs.Add(1)
			<-release
			return &v1.CommandResult{CommandId: "m", Payload: &v1.CommandResult_ApplyYamlResponse{ApplyYamlResponse: &v1.ApplyYamlResponse{JsonOutput: "applied"}}}
		}
		cmd := imperativeWrite(1)
		cmd.Id = "m"
		first, duplicate := make(chan *v1.CommandResult, 1), make(chan *v1.CommandResult, 1)
		go func() { first <- ledger.run(t.Context(), cmd, func() {}, exec) }()
		synctest.Wait()
		go func() { duplicate <- ledger.run(t.Context(), cmd, func() {}, exec) }()
		synctest.Wait()
		require.True(t, ledger.has("m"))
		require.Empty(t, duplicate, "the duplicate did not wait for the running delivery")
		close(release)
		original := <-first
		replay := <-duplicate
		require.True(t, proto.Equal(original, replay))
		require.NotSame(t, original, replay, "a replay is a copy of the kept result")
		require.True(t, proto.Equal(original, ledger.run(t.Context(), cmd, func() {}, exec)))
		require.EqualValues(t, 1, runs.Load())

		changed := imperativeWrite(1)
		changed.Id = "m"
		changed.GetApplyYamlRequest().Yaml = "kind: ConfigMap"
		require.Equal(t, "command ID reused with different payload", ledger.run(t.Context(), changed, func() {}, exec).GetErrorResponse().GetError())
		require.EqualValues(t, 1, runs.Load())
	})
}

func TestMutationWithoutIDCannotReachExecutor(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	executor := &countingAdmin{}
	cp := NewCommandProcessor(logger, nil, withoutPolicyGate(NewCommandDispatcher(logger, nil, nil, executor, newRunContext(context.Background()))), newRunContext(context.Background()), commandQueues{})
	results := make(chan outgoingResult, 1)
	cp.commandChan, cp.resultChan = nil, results
	cp.processCommand(nil)
	cp.processCommand(&v1.Command{Payload: &v1.Command_CephAdminCommandRequest{CephAdminCommandRequest: &v1.CephAdminCommandRequest{Operation: "osd_set_flag", Namespace: "rook"}}})
	require.Zero(t, executor.calls.Load())
	require.Len(t, results, 1)
	require.Contains(t, (<-results).result.GetErrorResponse().Error, "requires a command ID")
}

func TestMountMaintenanceReadsDoNotUseMutationJournal(t *testing.T) {
	// Only status is a read; "plan", never sent, is an unknown action and so
	// an effect.
	for _, action := range []string{"status", "start", "resume", "step", "cancel", "plan"} {
		cmd := &v1.Command{Payload: &v1.Command_CephxMountMaintenanceRequest{CephxMountMaintenanceRequest: &v1.CephxMountMaintenanceRequest{Action: action}}}
		require.Equal(t, action != "status", commandNeedsDedup(cmd), action)
	}
}

// Criterion 15: a full ledger forgets the command that completed first, never
// one of the latest, which the API may still deliver again.
func TestAFullLedgerEvictsTheOldestCompletion(t *testing.T) {
	ledger := &commandLedger{}
	command := func(i int) *v1.Command {
		return &v1.Command{Id: fmt.Sprint(i), Payload: &v1.Command_CephAdminCommandRequest{CephAdminCommandRequest: &v1.CephAdminCommandRequest{Operation: "osd_set_flag"}}}
	}
	run := func(i int) {
		ledger.run(t.Context(), command(i), func() {}, func() *v1.CommandResult { return &v1.CommandResult{CommandId: fmt.Sprint(i)} })
	}
	running, _, reserved := ledger.reserve(t.Context(), "running", [32]byte{}, func() {})
	require.True(t, reserved)
	for i := range ledgerCapacity + 100 {
		run(i)
	}
	require.Len(t, ledger.entries, ledgerCapacity)
	require.Len(t, ledger.completed, ledgerCapacity-1)
	for i := range ledgerCapacity + 100 {
		require.Equal(t, i > 100, ledger.has(fmt.Sprint(i)), "command %d", i)
	}
	require.True(t, ledger.has("running"))
	select {
	case <-running.done:
		t.Fatal("the running entry never completed")
	default:
	}
}

// Criterion 13: a duplicate that waits for the first delivery runs nothing, so
// it holds no processor slot: other commands run meanwhile.
func TestDuplicatesWaitingForTheFirstDeliveryHoldNoSlot(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		held := make(chan struct{})
		executor := &heldAdmin{held: held}
		run := newRunContext(ctx)
		commands, results := make(chan receivedCommand), make(chan outgoingResult, 4*maxConcurrentCommands)
		cp := NewCommandProcessor(discardLogger(), nil, withoutPolicyGate(NewCommandDispatcher(discardLogger(), nil, nil, executor, run)), run, commandQueues{commands: commands, results: results})
		cp.Start()
		command := func(id, flag string) receivedCommand {
			return receivedCommand{cmd: &v1.Command{Id: id, Payload: &v1.Command_CephAdminCommandRequest{CephAdminCommandRequest: &v1.CephAdminCommandRequest{Namespace: "rook", Operation: "osd_set_flag", Args: map[string]string{"flag": flag}}}}}
		}
		for range 2 * maxConcurrentCommands {
			commands <- command("slow", "noout")
		}
		commands <- command("other", "norebalance")
		synctest.Wait()
		require.Equal(t, "other", (<-results).result.GetCommandId(), "the other command ran while the duplicates wait")
		close(held)
		synctest.Wait()
		require.Len(t, results, 2*maxConcurrentCommands, "every delivery of the slow command is answered")
		require.EqualValues(t, 2, executor.calls.Load())
	})
}

// heldAdmin answers a noout command only once held is closed.
type heldAdmin struct {
	countingAdmin
	held chan struct{}
}

func (a *heldAdmin) ExecuteBoundAdminCommand(ctx context.Context, namespace, operation string, args map[string]string, fsid string) (string, string, error) {
	if args["flag"] == "noout" {
		<-a.held
	}
	return a.countingAdmin.ExecuteBoundAdminCommand(ctx, namespace, operation, args, fsid)
}
