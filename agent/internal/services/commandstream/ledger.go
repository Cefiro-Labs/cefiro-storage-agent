package commandstream

import (
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/handlers"
	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/cephadmin"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/resourcepolicy"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"strings"
	"sync"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// commandLedger runs each mutation once per command ID. A duplicate delivery
// never runs it again: it waits for the first and replays a bounded copy of
// its result (compactLedgerResult), and a different payload under the same ID
// is refused. The ledger lives in memory only; across a restart the API's
// reservation blocks a replay.
type commandLedger struct {
	mu      sync.Mutex
	entries map[string]*commandRecord
	// completed are the IDs of the completed entries, oldest completion first.
	completed []string
}

// commandRecord is one ledger entry: the payload's fingerprint, done (closed
// once the command finished) and the result kept for a replay.
type commandRecord struct {
	hash   [32]byte
	done   chan struct{}
	result *v1.CommandResult
}

// ledgerCapacity bounds the entries. The one that completed first is evicted
// to make room: the API is the least likely to deliver it again. With every
// entry still running, a new mutation is refused.
const ledgerCapacity = 4096

// run executes cmd through exec unless the ledger already holds its ID. IDs
// cannot be reused with different payloads. The ID is reserved before exec, so
// concurrent duplicates never execute a mutation twice. A duplicate waits for
// the first delivery and gets a copy of its kept result, or nil when ctx ends
// first; it calls waiting before it waits, since it runs nothing from there on.
func (l *commandLedger) run(ctx context.Context, cmd *v1.Command, waiting func(), exec func() *v1.CommandResult) *v1.CommandResult {
	if cmd.Id == "" {
		return handlers.ErrorResult("", "mutation requires a command ID")
	}
	hash, err := commandPayloadHash(cmd)
	if err != nil {
		// Answer instead of leaving the API to wait out its full timeout. Nothing
		// ran for this delivery, but mutation_not_started stays false: without a
		// fingerprint the ledger cannot rule out an earlier delivery of this ID
		// (for example before a restart).
		return handlers.ErrorResult(cmd.Id, "command payload cannot be fingerprinted; command was not executed by this delivery: "+err.Error())
	}
	record, cached, execute := l.reserve(ctx, cmd.Id, hash, waiting)
	if !execute {
		return cached
	}
	return l.execute(cmd.Id, record, isRGWCommand(cmd), exec)
}

// has reports whether the ledger holds an entry for id, running or completed.
func (l *commandLedger) has(id string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.entries[id] != nil
}

// reserve takes the ID for a new delivery (execute true), or returns what a
// duplicate gets instead: the first delivery's kept result once it finished,
// a refusal for a different payload or a full ledger, or nil when ctx ends
// while it waits.
func (l *commandLedger) reserve(ctx context.Context, id string, hash [32]byte, waiting func()) (*commandRecord, *v1.CommandResult, bool) {
	l.mu.Lock()
	if l.entries == nil {
		l.entries = make(map[string]*commandRecord)
	}
	if old := l.entries[id]; old != nil {
		l.mu.Unlock()
		if old.hash != hash {
			return nil, handlers.ErrorResult(id, "command ID reused with different payload"), false
		}
		waiting()
		select {
		case <-old.done:
			return nil, proto.Clone(old.result).(*v1.CommandResult), false
		case <-ctx.Done():
			return nil, nil, false
		}
	}
	if len(l.entries) >= ledgerCapacity {
		l.evictCompleted()
	}
	if len(l.entries) >= ledgerCapacity {
		l.mu.Unlock()
		return nil, handlers.ErrorResult(id, "command deduplication capacity exhausted; restart required"), false
	}
	record := &commandRecord{hash: hash, done: make(chan struct{})}
	l.entries[id] = record
	l.mu.Unlock()
	return record, nil, true
}

// evictCompleted makes room for one entry. It is called with mu held.
func (l *commandLedger) evictCompleted() {
	for len(l.entries) >= ledgerCapacity && len(l.completed) > 0 {
		delete(l.entries, l.completed[0])
		l.completed = l.completed[1:]
	}
}

// execute runs a command whose ID was just reserved and records its outcome.
// The ledger keeps a bounded copy of the result (compactLedgerResult); the
// caller sends the full one. A panic in exec leaves the outcome unknown.
func (l *commandLedger) execute(id string, record *commandRecord, rgw bool, exec func() *v1.CommandResult) *v1.CommandResult {
	result := handlers.ErrorResult(id, "command outcome unknown after interrupted execution; reconcile before retry")
	defer func() {
		record.result = compactLedgerResult(withholdRGWSecret(result, rgw))
		close(record.done)
		l.mu.Lock()
		l.completed = append(l.completed, id)
		l.mu.Unlock()
	}()
	result = exec()
	if result == nil {
		result = handlers.ErrorResult(id, "command returned no result; outcome unknown")
	}
	return result
}

// commandPayloadHash fingerprints a command in its legacy form when it is a
// feature write (resourcepolicy.LegacyWireCommand): the same command ID
// delivered as a legacy payload and later as its generic form, across an
// agent upgrade, is one command to the ledger, older records included.
func commandPayloadHash(command *v1.Command) ([32]byte, error) {
	canonical := resourcepolicy.LegacyWireCommand(command)
	if canonical == command {
		canonical = proto.Clone(command).(*v1.Command)
	}
	canonical.Traceparent = ""
	canonical.ResultDeliveryId = ""
	canonical.ResultDeadlineUnixMilli = 0
	canonical.ResultRetryBudgetMillis = 0
	raw, err := proto.MarshalOptions{Deterministic: true}.Marshal(canonical)
	return sha256.Sum256(raw), err
}

// ledgerResultLimit bounds a completed ledger entry. The agent keeps up to 4096
// of them in memory (at most 64 MiB).
const ledgerResultLimit = 16 << 10

// ledgerTextLimit bounds each free-text field kept after compaction.
const ledgerTextLimit = 2 << 10

// compactLedgerResult returns the copy of result the ledger keeps. A result
// within ledgerResultLimit is kept whole. A larger one keeps its payload type
// and outcome fields (error, message, flags) and drops bulky output: json_output
// is cleared and long text truncated. If that is still too large, it becomes
// an error that names the outcome. A replay therefore never turns a success
// into silence, and it never claims the command did not start.
func compactLedgerResult(result *v1.CommandResult) *v1.CommandResult {
	if result == nil {
		return nil
	}
	result = proto.Clone(result).(*v1.CommandResult)
	if proto.Size(result) <= ledgerResultLimit {
		return result
	}
	m := result.ProtoReflect()
	if fd := m.WhichOneof(m.Descriptor().Oneofs().ByName("payload")); fd != nil && fd.Message() != nil {
		payload := m.Mutable(fd).Message()
		fields := payload.Descriptor().Fields()
		for i := 0; i < fields.Len(); i++ {
			f := fields.Get(i)
			if f.Kind() != protoreflect.StringKind || f.Cardinality() == protoreflect.Repeated {
				continue
			}
			if f.Name() == "json_output" {
				payload.Clear(f)
				continue
			}
			if text := payload.Get(f).String(); len(text) > ledgerTextLimit {
				payload.Set(f, protoreflect.ValueOfString(strings.ToValidUTF8(text[:ledgerTextLimit], "")+" [truncated in agent ledger]"))
			}
		}
	}
	if proto.Size(result) <= ledgerResultLimit {
		return result
	}
	outcome := "succeeded"
	if commandResultFailed(result) {
		outcome = "failed"
	}
	return handlers.ErrorResult(result.CommandId, fmt.Sprintf("command already executed and %s; its result exceeded the agent ledger limit and was not retained; verify resource state", outcome))
}

// isRGWCommand reports an rgw_ admin operation: the executor class whose results
// may carry a show-once secret.
func isRGWCommand(cmd *v1.Command) bool {
	req := cmd.GetCephAdminCommandRequest()
	return req != nil && cephadmin.Executor(req.GetOperation()) == cephadmin.ExecutorHTTP
}

// withholdRGWSecret returns the copy of an rgw_ result the ledger keeps: the
// show-once secret is removed and secret_withheld set, so a duplicate delivery
// of the command ID answers the outcome without the credential, which only the
// first delivery carries (docs/specs/rgw-admin-operations.md, criterion 21).
// A result that does not parse loses its output altogether.
func withholdRGWSecret(result *v1.CommandResult, rgw bool) *v1.CommandResult {
	response := result.GetCephAdminCommandResponse()
	if !rgw || response == nil || response.GetJsonOutput() == "" {
		return result
	}
	kept := proto.Clone(result).(*v1.CommandResult)
	out := kept.GetCephAdminCommandResponse()
	var doc map[string]json.RawMessage
	if json.Unmarshal([]byte(out.GetJsonOutput()), &doc) != nil {
		out.JsonOutput = ""
		return kept
	}
	if _, has := doc["secret"]; has {
		delete(doc, "secret")
		doc["secret_withheld"] = json.RawMessage("true")
	}
	if raw, err := json.Marshal(doc); err == nil {
		out.JsonOutput = string(raw)
	} else {
		out.JsonOutput = ""
	}
	return kept
}
