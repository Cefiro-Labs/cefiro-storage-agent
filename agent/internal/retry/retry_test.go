package retry

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	agenterrors "github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/errors"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metrics/metricstest"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// retryWaits reads how many waits cefiro_storage_agent_retry_delay_seconds observed,
// summed over its operations: the retries begun.
func retryWaits(t *testing.T, g *metricstest.Gatherer) uint64 {
	t.Helper()
	count, _ := g.Histogram("cefiro_storage_agent_retry_delay_seconds")
	return count
}

// failing returns an operation that fails its first n calls and counts calls.
func failing(n int, calls *int) func(context.Context) error {
	return func(context.Context) error {
		*calls++
		if *calls <= n {
			return errors.New("down")
		}
		return nil
	}
}

func TestDoCancelledContextRunsNoAttempt(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	calls := 0
	err := Do(ctx, Policy{}, failing(0, &calls))
	require.ErrorIs(t, err, context.Canceled)
	require.Zero(t, calls)
}

// The retry delay histogram observes one wait per retry: none for the first
// attempt or after the last one.
func TestDoCountsOnlyExecutedRetries(t *testing.T) {
	for _, tc := range []struct {
		name                     string
		failures, attempts, want int
	}{{"first_success", 0, 3, 0}, {"successful_retry", 1, 3, 1}, {"exhausted", 3, 3, 2}} {
		t.Run(tc.name, func(t *testing.T) {
			collector, g := metricstest.New(t)
			synctest.Test(t, func(t *testing.T) {
				p := Policy{Backoff: Backoff{Initial: time.Second, Max: time.Second}, Attempts: tc.attempts, Name: "test",
					Metrics: collector}
				calls := 0
				_ = Do(t.Context(), p, failing(tc.failures, &calls))
				require.Equal(t, uint64(tc.want), retryWaits(t, g), "calls=%d", calls)
			})
		})
	}
}

// A wait cut short by cancellation was begun, so it counts: the observation
// precedes the sleep, and the retry it announced never runs.
func TestDoCountsAWaitCutShortByCancellation(t *testing.T) {
	collector, g := metricstest.New(t)
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		p := Policy{Backoff: Backoff{Initial: time.Hour, Max: time.Hour}, Attempts: 3, Name: "test", Metrics: collector}
		go func() { time.Sleep(time.Second); cancel() }()
		calls := 0
		err := Do(ctx, p, failing(10, &calls))
		require.ErrorIs(t, err, context.Canceled)
		require.Equal(t, 1, calls, "the retry never ran")
		require.Equal(t, uint64(1), retryWaits(t, g))
	})
}

func TestDoEndsOnStopNonRetryableAndExhaustion(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cause := errors.New("lease held")
		calls := 0
		err := Do(t.Context(), Policy{}, func(context.Context) error { calls++; return Stop(cause) })
		require.Same(t, cause, err, "Stop returns its cause unwrapped")
		require.Equal(t, 1, calls)

		permanent := errors.New("forbidden")
		calls = 0
		err = Do(t.Context(), Policy{Retryable: func(err error) bool { return err != permanent }},
			func(context.Context) error { calls++; return permanent })
		require.Same(t, permanent, err, "a non-retryable error is returned as is")
		require.Equal(t, 1, calls)

		calls = 0
		err = Do(t.Context(), Policy{Attempts: 3, Name: "preflight_checks"}, failing(10, &calls))
		require.EqualError(t, err, "preflight_checks failed after 3 attempts: down")
		require.Equal(t, 3, calls)
	})
}

// Waits follow the backoff steps (1s, 2s, 4s, then the 4s cap) under full
// jitter: each in (0, step], never above the cap, and spread across the
// window so a fleet that failed together does not retry together.
func TestDoWaitsAreFullJitterWithinTheBackoffStep(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		steps := []time.Duration{time.Second, 2 * time.Second, 4 * time.Second, 4 * time.Second, 4 * time.Second}
		p := Policy{Backoff: Backoff{Initial: time.Second, Max: 4 * time.Second, Multiplier: 2}, Attempts: len(steps) + 1}
		lowerHalf := 0
		for range 32 {
			var waits []time.Duration
			p.OnRetry = func(_ int, _ error, wait time.Duration) { waits = append(waits, wait) }
			start, calls := time.Now(), 0
			require.Error(t, Do(t.Context(), p, failing(100, &calls)))
			require.Len(t, waits, len(steps))
			var total time.Duration
			for i, wait := range waits {
				require.Greater(t, wait, time.Duration(0))
				require.LessOrEqual(t, wait, steps[i])
				if wait < steps[i]/2 {
					lowerHalf++
				}
				total += wait
			}
			require.Equal(t, total, time.Since(start), "Do sleeps exactly the reported waits")
		}
		require.Positive(t, lowerHalf, "full jitter must reach the lower half of the step")
	})
}

func TestDoFinalQuarterJitterKeepsWaitsNearTheStep(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := Policy{Backoff: Backoff{Initial: 4 * time.Second, Max: 4 * time.Second}, Attempts: 20, Jitter: JitterDelay}
		p.OnRetry = func(_ int, _ error, wait time.Duration) {
			require.Greater(t, wait, 3*time.Second)
			require.LessOrEqual(t, wait, 4*time.Second)
		}
		calls := 0
		require.Error(t, Do(t.Context(), p, failing(100, &calls)))
		require.Equal(t, 20, calls)
	})
}

// A Retry-After hint lengthens the wait, and cancellation during the wait ends
// Do without another attempt.
func TestDoHonoursRetryAfterAndCancellation(t *testing.T) {
	for _, cancelEarly := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if cancelEarly {
				go func() { time.Sleep(time.Second); cancel() }()
			}
			started, calls := time.Now(), 0
			err := Do(ctx, Policy{Backoff: Backoff{Initial: time.Second}, Attempts: 2, Jitter: JitterDelay}, func(context.Context) error {
				calls++
				if calls == 1 {
					return &agenterrors.HTTPStatusError{StatusCode: 503, RetryAt: time.Now().Add(120 * time.Second)}
				}
				return nil
			})
			if cancelEarly {
				require.ErrorIs(t, err, context.Canceled)
				require.Equal(t, 1, calls)
			} else {
				require.NoError(t, err)
				require.Equal(t, 2, calls)
				require.Equal(t, 120*time.Second, time.Since(started))
			}
		})
	}
}

// A server delay (identity-conflict lease) replaces the step as is: neither
// jittered nor shortened, even when it is below the step.
func TestDoServerDelayReplacesTheStep(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fence := errors.New("fenced")
		p := Policy{Backoff: Backoff{Initial: time.Minute, Max: time.Minute}, Attempts: 3,
			ServerDelay: func(err error) (time.Duration, bool) { return 7 * time.Second, err == fence }}
		var waits []time.Duration
		p.OnRetry = func(_ int, _ error, wait time.Duration) { waits = append(waits, wait) }
		calls := 0
		require.NoError(t, Do(t.Context(), p, func(context.Context) error {
			calls++
			if calls == 1 {
				return fence
			}
			if calls == 2 {
				return errors.New("down")
			}
			return nil
		}))
		require.Equal(t, 7*time.Second, waits[0])
		require.LessOrEqual(t, waits[1], time.Minute)
	})
}

func TestDoReturnsContextErrorWhenAnAttemptFailsAfterCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	err := Do(ctx, Policy{}, func(context.Context) error { cancel(); return errors.New("down") })
	require.ErrorIs(t, err, context.Canceled)
}

func TestBackoffStepMatchesTheNextSequence(t *testing.T) {
	b := Backoff{Initial: 5 * time.Second, Max: 5 * time.Minute, Multiplier: 2}
	d := b.First()
	for n := 1; n <= 12; n++ {
		require.Equal(t, d, b.Step(n), "step %d", n)
		d = b.Next(d)
	}
	require.Equal(t, b.First(), b.Step(0))
}

func TestSleepStopsOnCancel(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		require.True(t, Sleep(t.Context(), time.Hour))
		ctx, cancel := context.WithCancel(t.Context())
		go func() { time.Sleep(time.Second); cancel() }()
		start := time.Now()
		require.False(t, Sleep(ctx, time.Hour))
		require.Equal(t, time.Second, time.Since(start))
	})
}

// Spec: agent-connection.md, criterion 99. OutageMax caps the wait after a
// failure to reach the peer only, and a later refusal gets the grown step.
func TestOutageMaxCapsOnlyTheWaitsAfterAFailureToReachThePeer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		unreachable := status.Error(codes.Unavailable, "refused")
		refused := status.Error(codes.PermissionDenied, "not registered")
		var waits []time.Duration
		p := Policy{Backoff: Backoff{Initial: 8 * time.Second, Max: time.Minute, Multiplier: 2}, Attempts: 5,
			OutageMax: 15 * time.Second, Jitter: func(d time.Duration) time.Duration { return d },
			OnRetry: func(_ int, _ error, wait time.Duration) { waits = append(waits, wait) }}
		attempt := 0
		err := Do(t.Context(), p, func(context.Context) error {
			attempt++
			if attempt == 4 {
				return refused
			}
			return unreachable
		})
		require.Error(t, err)
		require.Equal(t, []time.Duration{8 * time.Second, 15 * time.Second, 15 * time.Second, time.Minute}, waits)
	})
}

// Spec: agent-connection.md, criteria 74 and 100. A wake ends the jittered
// wait, also when it happens during the attempt, never before Retry-After.
func TestWakeShortensTheWaitButNotRetryAfter(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		for _, tc := range []struct {
			name       string
			retryAfter time.Duration
			min, max   time.Duration
		}{
			{"no hint", 0, 0, time.Second},
			{"hint", 20 * time.Second, 20 * time.Second, 20 * time.Second},
		} {
			woken := make(chan struct{})
			p := Policy{Backoff: Backoff{Initial: time.Hour}, Attempts: 2,
				Jitter: func(d time.Duration) time.Duration { return d },
				Wake:   func() <-chan struct{} { return woken }}
			calls := 0
			start := time.Now()
			require.NoError(t, Do(t.Context(), p, func(context.Context) error {
				if calls++; calls > 1 {
					return nil
				}
				close(woken) // the peer is back while this attempt runs
				if tc.retryAfter == 0 {
					return errors.New("down")
				}
				return &agenterrors.HTTPStatusError{StatusCode: 503, RetryAt: time.Now().Add(tc.retryAfter)}
			}), tc.name)
			require.GreaterOrEqual(t, time.Since(start), tc.min, tc.name)
			require.LessOrEqual(t, time.Since(start), tc.max, tc.name)
		}
	})
}
