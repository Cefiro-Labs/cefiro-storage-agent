package eventbased

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/discover/core"
)

func makeChange(name string, payloadBytes int) core.ResourceChange {
	return core.ResourceChange{
		Identifier: core.ResourceIdentifier{Kind: "Node", Name: name},
		Data:       map[string]interface{}{"payload": strings.Repeat("x", payloadBytes)},
		ChangeType: core.ChangeTypeUpdated,
	}
}

func TestFullScanBatcher_SplitsWhenSizeCapExceeded(t *testing.T) {
	var emitted []*core.ChangeSet
	b := &fullScanBatcher{
		emit:     func(cs *core.ChangeSet) error { emitted = append(emitted, cs); return nil },
		scanTime: time.Now(),
	}

	// Each change is ~1.5 MB, the cap is 4 MB → a flush every third change.
	const perChange = 1536 * 1024
	for i := 0; i < 9; i++ {
		if err := b.add(makeChange("node", perChange)); err != nil {
			t.Fatalf("add returned error: %v", err)
		}
	}
	if err := b.flush(); err != nil {
		t.Fatalf("flush returned error: %v", err)
	}

	if len(emitted) != 3 {
		t.Fatalf("expected 3 batches for 9 changes of ~1.5MB with a 4MB cap, got %d", len(emitted))
	}
	total := 0
	for _, cs := range emitted {
		if cs.Metadata.IsFinalBatch {
			t.Error("data batches must not carry IsFinalBatch; the empty completion signal does")
		}
		if cs.Metadata.TotalChanges != len(cs.Updated) {
			t.Errorf("TotalChanges %d != len(Updated) %d", cs.Metadata.TotalChanges, len(cs.Updated))
		}
		total += len(cs.Updated)
	}
	if total != 9 {
		t.Fatalf("expected all 9 changes delivered across batches, got %d", total)
	}
}

// After the transport refused a batch, later sources keep calling add (their
// own errors only mark the scan partial). Nothing more may reach the transport,
// and every add and flush returns the original failure.
func TestFullScanBatcher_StopsEmittingAfterTransportFailure(t *testing.T) {
	errTransport := errors.New("stream broken")
	calls := 0
	b := &fullScanBatcher{scanTime: time.Now(), maxBytes: 1, emit: func(*core.ChangeSet) error {
		calls++
		return errTransport
	}}

	if err := b.add(makeChange("a", 8)); !errors.Is(err, errTransport) {
		t.Fatalf("first add: %v", err)
	}
	for _, name := range []string{"b", "c"} {
		if err := b.add(makeChange(name, 8)); !errors.Is(err, errTransport) {
			t.Fatalf("add after the failure returned %v, want the sticky failure", err)
		}
	}
	// Below the cap too: nothing is even buffered after the failure.
	b.maxBytes = 1 << 20
	if err := b.add(makeChange("d", 8)); !errors.Is(err, errTransport) || b.cs != nil {
		t.Fatalf("add below the cap after the failure: err=%v buffered=%v", err, b.cs != nil)
	}
	if err := b.flush(); !errors.Is(err, errTransport) {
		t.Fatalf("flush after the failure returned %v, want the sticky failure", err)
	}
	if calls != 1 {
		t.Fatalf("the transport was called %d times; nothing may be emitted after it failed", calls)
	}
	if b.emitted != 0 {
		t.Fatalf("emitted=%d, the transport accepted nothing", b.emitted)
	}
}
