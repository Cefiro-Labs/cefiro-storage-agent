package retry

import (
	"context"
	"errors"
	"fmt"
	"time"

	agenterrors "github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/errors"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metrics"
)

// OutageCap is the longest a stream or the gRPC channel waits between attempts
// after a failure to reach the API (agent-connection criterion 99).
const OutageCap = 30 * time.Second

// wakeSpread bounds the random delay after a wake.
const wakeSpread = time.Second

// Policy is one bounded or unbounded retry loop run by Do. Backoff gives the
// step before each retry (Initial, then ×Multiplier, capped at Max); Jitter
// spreads the step; a server hint can only lengthen the wait.
//
// Jitter choice: Do defaults to full jitter (FullJitter, uniform over
// (0, step]). Agents that failed together (an API restart, a Hydra outage)
// must not retry together, and full jitter de-synchronises a fleet fastest
// while never exceeding the step. Callers whose waits the connection spec
// bounds to the step's last quarter (startup retry, redial) pass JitterDelay
// instead. Token renewal runs no Do loop: its callers and its renewal loop
// share one cooldown (auth's renewalBackoff), stepped by hand with
// JitterDelay on each failed request.
type Policy struct {
	Backoff
	// Attempts bounds the calls of fn, the first included. Zero or less
	// retries until ctx ends, fn returns a Stop error, or Retryable refuses.
	Attempts int
	// Jitter spreads each backoff step; nil means FullJitter.
	Jitter func(time.Duration) time.Duration
	// Retryable reports whether err may be retried; nil retries every error.
	Retryable func(error) bool
	// ServerDelay returns a server-directed wait (an identity-conflict lease
	// fence) that replaces the jittered step for this retry. It is used as is:
	// never jittered, never shortened.
	ServerDelay func(error) (time.Duration, bool)
	// OutageMax, when positive, caps the step after a failure to reach the peer
	// (errors.Unreachable).
	OutageMax time.Duration
	// Wake, when set, is read before each attempt; closing the channel ends
	// the wait that follows it (SleepOrWake).
	Wake func() <-chan struct{}
	// OnRetry runs after a failed attempt, before its wait (logging).
	OnRetry func(attempt int, err error, wait time.Duration)
	// Name labels the retry metric; Metrics, when set, records each wait
	// before a retry (cefiro_storage_agent_retry_delay_seconds, whose _count counts
	// the retries begun).
	Name    string
	Metrics *metrics.Collector
}

type stopError struct{ cause error }

func (e *stopError) Error() string { return e.cause.Error() }
func (e *stopError) Unwrap() error { return e.cause }

// Stop ends a retry loop while preserving the original error: Do returns the
// cause unwrapped. The outer lifecycle owner can then honour a
// server-directed retry interval.
func Stop(err error) error { return &stopError{cause: err} }

// Do calls fn until it succeeds, ctx ends, fn returns a Stop error, the error
// is not Retryable, or Attempts calls failed. A cancelled ctx never runs the
// first or a later attempt. It returns nil, ctx.Err() (also when an attempt
// fails after ctx ended), a Stop's cause, a non-retryable error as is, or an
// error wrapping the last failure after the attempts ran out.
//
// Every wait is the jittered backoff step, raised to an HTTP Retry-After
// carried by the error (agenterrors.HTTPStatusError), or the ServerDelay.
func Do(ctx context.Context, p Policy, fn func(context.Context) error) error {
	step := p.First()
	for attempt := 1; ; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		var woken <-chan struct{}
		if p.Wake != nil && p.ServerDelay == nil { // a server's delay is never shortened
			woken = p.Wake() // before fn, so a wake during the attempt counts
		}
		err := fn(ctx)
		if err == nil {
			return nil
		}
		if stop, ok := errors.AsType[*stopError](err); ok {
			return stop.cause
		}
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}
		if p.Retryable != nil && !p.Retryable(err) {
			return err
		}
		if p.Attempts > 0 && attempt >= p.Attempts {
			name := p.Name
			if name == "" {
				name = "operation"
			}
			return fmt.Errorf("%s failed after %d attempts: %w", name, attempt, err)
		}
		wait := p.wait(step, err)
		if p.OnRetry != nil {
			p.OnRetry(attempt, err, wait)
		}
		if p.Metrics != nil {
			p.Metrics.RecordRetryDelay(ctx, p.Name, wait.Seconds())
		}
		if !SleepOrWake(ctx, wait, RetryAfter(err), woken) {
			return ctx.Err()
		}
		step = p.Next(step)
	}
}

// wait is the delay after a failure whose backoff step is step.
func (p Policy) wait(step time.Duration, err error) time.Duration {
	if p.ServerDelay != nil {
		if d, ok := p.ServerDelay(err); ok {
			return d
		}
	}
	jitter := p.Jitter
	if jitter == nil {
		jitter = FullJitter
	}
	step = p.Bound(step)
	if p.OutageMax > 0 && agenterrors.Unreachable(err) {
		step = min(step, p.OutageMax)
	}
	return max(jitter(step), RetryAfter(err))
}

// RetryAfter is the remaining server-requested wait carried by err (an HTTP
// Retry-After on agenterrors.HTTPStatusError), or 0.
func RetryAfter(err error) time.Duration {
	if httpErr, ok := errors.AsType[*agenterrors.HTTPStatusError](err); ok {
		return max(time.Until(httpErr.RetryAt), 0)
	}
	return 0
}

// Sleep waits d or until ctx ends, reporting whether the full wait elapsed.
func Sleep(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

// SleepOrWake is Sleep that closing woken ends early: after a random delay of
// at most 1s, so callers woken together do not act together, and never before
// floor or after d. A nil woken never wakes.
func SleepOrWake(ctx context.Context, d, floor time.Duration, woken <-chan struct{}) bool {
	start := time.Now()
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	case <-woken:
		slept := time.Since(start)
		early := max(floor-slept, FullJitter(wakeSpread))
		return Sleep(ctx, min(early, d-slept))
	}
}
