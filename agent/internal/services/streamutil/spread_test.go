package streamutil

import (
	"context"
	"io"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/retry"

	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
)

// Spec: docs/specs/agent-connection.md, backoff. When the API restarts, every
// agent sees the same EOF at the same moment. The immediate reconnect waits a
// random delay in [0, InitialSpread) so the fleet does not reconnect in the
// same instant; the delay differs between agents (here: between rounds).
func TestReconnectorSpreadsTheImmediateReconnect(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := testReconnector(t)
		r.InitialSpread = 2 * time.Second
		var spreads []time.Duration
		for range 32 {
			r.NoteDown(io.EOF) // an ordinary disconnect: no cooldown, only the spread
			r.mu.Lock()
			r.lastUp = time.Time{}
			r.mu.Unlock()
			spreads = append(spreads, waited(func() { r.Trigger(t.Context(), nil) }))
			r.mu.Lock()
			failures := r.unstableFailures
			r.mu.Unlock()
			if failures != 0 {
				t.Fatalf("an ordinary disconnect must not cool down: %d short-lived failures", failures)
			}
		}
		distinct := map[time.Duration]bool{}
		for _, d := range spreads {
			if d < 0 || d >= 2*time.Second {
				t.Fatalf("spread %v outside [0, 2s)", d)
			}
			distinct[d] = true
		}
		if len(distinct) < 2 {
			t.Fatalf("the spread must be random, got %v", spreads)
		}
	})
}

// A round that already paused (a cooldown after a rejection) is not spread a
// second time, and a negative InitialSpread disables the spread. The identity
// conflict's lease delay is exact (never jittered), so any spread on top of
// it would show in the time waited.
func TestReconnectorSpreadOnlyOnTheImmediatePath(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := testReconnector(t)
		r.InitialSpread = 2 * time.Second
		if d := waited(func() { r.Trigger(t.Context(), nil) }); d >= 2*time.Second {
			t.Fatalf("nothing up yet: an immediate, spread reconnect, waited %s", d)
		}
		conflict, err := status.New(codes.AlreadyExists, "lease held").WithDetails(&errdetails.RetryInfo{RetryDelay: durationpb.New(45 * time.Second)})
		if err != nil {
			t.Fatal(err)
		}
		r.NoteDown(conflict.Err())
		if d := waited(func() { r.Trigger(t.Context(), nil) }); d != 45*time.Second {
			t.Fatalf("short-lived: the cooldown and no spread, waited %s", d)
		}
		r.InitialSpread = -1
		r.mu.Lock()
		r.lastUp = time.Time{}
		r.mu.Unlock()
		if d := waited(func() { r.Trigger(t.Context(), nil) }); d != 0 {
			t.Fatalf("a negative InitialSpread must disable the spread, waited %s", d)
		}
	})
}

// The cooldown between exhausted rounds uses full jitter over (0, Cooldown]:
// agents that failed together must not retry together. The former (3d/4, d]
// window kept a fleet within a quarter of the cooldown of each other.
func TestReconnectorCooldownUsesFullJitter(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := testReconnector(t)
		below := 0
		for range 64 {
			r.mu.Lock()
			r.unstableFailures = 0
			r.mu.Unlock()
			var paused bool
			d := waited(func() { paused = r.pause(t.Context(), io.EOF, nil) })
			if !paused {
				t.Fatal("pause ended early")
			}
			if d <= 0 || d > r.Cooldown {
				t.Fatalf("cooldown %v outside (0, %v]", d, r.Cooldown)
			}
			if d < r.Cooldown/2 {
				below++
			}
		}
		if below == 0 {
			t.Fatal("full jitter must reach the lower half of the window")
		}
	})
}

// Waits inside a round use full jitter over (0, step] too: agents whose
// stream dropped together (an API restart) must not retry each attempt
// together. The former strategy only added 10–15% to each step, which kept a
// fleet in lockstep for the whole round.
func TestReconnectorRoundWaitsUseFullJitter(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var waits []time.Duration
		r := testReconnector(t)
		r.Policy = retry.Policy{Backoff: retry.Backoff{Initial: time.Second, Max: 4 * time.Second, Multiplier: 2}, Attempts: 6,
			OnRetry: func(_ int, _ error, wait time.Duration) { waits = append(waits, wait) }}
		r.Reestablish = func(context.Context) error { return status.Error(codes.Unavailable, "down") }
		steps := []time.Duration{time.Second, 2 * time.Second, 4 * time.Second, 4 * time.Second, 4 * time.Second}
		lowerHalf := 0
		for range 16 {
			waits = waits[:0]
			ctx, cancel := context.WithCancel(t.Context())
			r.OnRoundFailed = cancel
			r.Trigger(ctx, nil)
			cancel()
			if len(waits) != len(steps) {
				t.Fatalf("a 6-attempt round waits 5 times, got %v", waits)
			}
			for i, w := range waits {
				if w <= 0 || w > steps[i] {
					t.Fatalf("wait %d = %v outside (0, %v]", i, w, steps[i])
				}
				if w < steps[i]/2 {
					lowerHalf++
				}
			}
		}
		if lowerHalf == 0 {
			t.Fatal("full jitter must reach the lower half of each step")
		}
	})
}
