package streamutil

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"sync"
	"time"

	agenterrors "github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/errors"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/metrics"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/retry"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/agentwire"
)

// Reconnector serializes stream reconnection: at most one recovery loop in
// flight, retrying forever until the context is cancelled. It never gives up —
// the agent dials once and its ClientConn is persistent and auto-reconnects,
// so a later round will succeed; the connection monitor's pod-reboot remains
// the last resort.
type Reconnector struct {
	Logger *slog.Logger
	// Name labels logs and the backoff operation.
	Name string
	// Policy drives each independent round of attempts: its Attempts bound a
	// round (zero or less means one attempt per round), its waits use full
	// jitter unless it sets another. Its Name defaults to Name.
	Policy retry.Policy
	// Cooldown is the pause between exhausted rounds (avoids a hot loop).
	// Zero or less means DefaultCooldown.
	Cooldown time.Duration
	// OutageCeiling, when positive, replaces the limit of the doubled cooldown
	// after a failure to reach the API (errors.Unreachable); zero keeps one
	// limit for every failure.
	OutageCeiling time.Duration
	// InitialSpread bounds the random delay before an immediate reconnect (a
	// round that did not cool down first). When the API restarts every agent
	// loses its stream in the same instant; without a spread the whole fleet
	// reconnects in the same instant too. Zero means DefaultInitialSpread; a
	// negative value disables the spread.
	InitialSpread time.Duration
	// Reestablish performs a single reconnection attempt.
	Reestablish func(context.Context) error
	// Launch optionally admits the recovery goroutine to an owning lifecycle.
	// It returns false without running fn when that lifecycle is stopping.
	Launch func(fn func()) bool
	// OnUp activates the replacement while the recovery guard remains held.
	// Any failure reported during activation invalidates this candidate and is
	// handled by the same recovery owner before the guard is released.
	OnUp func()
	// OnRoundFailed runs after each exhausted backoff round (optional).
	OnRoundFailed func()
	// OnPanic records a panic escaping the loop (log line and counters), from
	// the deferred function that recovered it, so a stack it captures still
	// holds the panicking frames. Without it the reconnector logs the panic
	// and counts it with metrics.CountPanic.
	OnPanic func(recovered any)
	// MinStableUp is how long a re-established stream must stay up for the
	// reconnection to count as genuine. Zero disables the check.
	//
	// A bidirectional stream can Open successfully and be rejected by the server
	// inside its handler (identity conflict, auth): grpc-go's Open is not
	// blocking, so Reestablish returns nil and the verdict only arrives on the
	// consumer's first Recv. Without this, that consumer errors immediately,
	// Triggers a fresh round, which puts the backoff back at attempt
	// 0 — which has no delay — producing a reconnect loop that hammers the API
	// with no pacing at all. Treating a too-short "up" as a failed round is what
	// puts the Cooldown back in the path.
	MinStableUp time.Duration

	mu           sync.Mutex
	reconnecting bool
	// epoch identifies the current recovery loop. It is bumped every time the
	// guard is taken, so a loop that already released the guard (success path)
	// cannot clear a LATER loop's guard from its deferred cleanup.
	epoch int
	// revision changes on every failure notification and recovery request, even
	// while the guard is held. A replacement cannot erase an early rejection.
	revision uint64
	// lastUp is when the last reconnection reported success; downErr is the error
	// that most recently took the stream down (see NoteDown).
	lastUp  time.Time
	downErr error
	// lastDown survives a successful opening until an accepted response, so
	// callers outside the loop (the connection monitor's restart decision) can
	// still see why the stream keeps dropping during the window between a
	// successful Reestablish and the consumer's next rejection on Recv.
	lastDown error
	// Opening a stream does not reset consecutive short-lived failures: the
	// server's verdict can arrive after Open returned success.
	unstableFailures int
	// downSince is when the stream went down after it was last stably up (up
	// for MinStableUp), zero while it is: a stream that reopens and drops again
	// within MinStableUp keeps it. lastDownAt is the last time it went down.
	// See DownSince.
	downSince  time.Time
	lastDownAt time.Time
	// downPeriod is when the last down period began, kept after the stream is
	// stably up again (DownPeriod).
	downPeriod time.Time
	// renewalAt is when the API ended the stream, stably up, with a planned
	// renewal of its authorization (agentwire.IsRenewalRequired): no down
	// period opens while it reopens (Renewing, DownSince; agent-connection
	// criterion 91). renewalNoted carries a renewal NoteDown recorded to the
	// Trigger that follows it.
	renewalAt    time.Time
	renewalNoted bool
	// woken is closed, and replaced, by Wake; nil until an attempt reads it.
	woken chan struct{}
}

// Wake ends the wait that follows a failed opening, the one in progress or the
// one an attempt in flight leads to (agent-connection criterion 100). The
// pause after a short-lived stream is not ended.
func (r *Reconnector) Wake() {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.woken != nil {
		close(r.woken)
		r.woken = nil
	}
}

func (r *Reconnector) wakeSignal() <-chan struct{} {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.woken == nil {
		r.woken = make(chan struct{})
	}
	return r.woken
}

// markDownLocked records that the stream went down now. A down that follows
// a stable up starts a new down period; one within MinStableUp of the last
// reopen continues the current one. A planned renewal of a stably up stream
// starts none; a failure while that renewal reopens is down since the renewal
// when the stream never reopened, since now when it had. Callers hold r.mu.
func (r *Reconnector) markDownLocked(planned bool) {
	now := time.Now()
	stable := r.downSince.IsZero() || r.stablyUpLocked(now)
	switch {
	case planned && stable:
		if !r.renewingLocked(now) {
			r.renewalAt = now
		}
		r.downSince = time.Time{}
	case !r.renewalAt.IsZero():
		r.downSince = now
		if r.lastUp.Before(r.renewalAt) {
			r.downSince = r.renewalAt
		}
		r.renewalAt = time.Time{}
	case stable:
		r.downSince = now
	}
	if !r.downSince.IsZero() {
		r.downPeriod = r.downSince
	}
	r.lastDownAt = now
}

// renewingLocked reports whether a planned renewal has not settled: the
// stream has not reopened and stayed up for MinStableUp since it. Callers
// hold r.mu.
func (r *Reconnector) renewingLocked(now time.Time) bool {
	if r.renewalAt.IsZero() {
		return false
	}
	return r.lastUp.Before(r.renewalAt) || !r.stablyUpLocked(now)
}

// Renewing reports whether the stream is reopening after a planned renewal
// of its authorization that began less than MinStableUp ago. Its service
// counts it healthy meanwhile: the API renews every stream every 15 minutes,
// and that is not an outage for readiness or the connection monitor
// (agent-connection criterion 91).
func (r *Reconnector) Renewing() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	now := time.Now()
	return r.renewingLocked(now) && now.Sub(r.renewalAt) < r.MinStableUp
}

// stablyUpLocked reports whether the stream reopened after its last down and
// has stayed up for MinStableUp. Callers hold r.mu.
func (r *Reconnector) stablyUpLocked(now time.Time) bool {
	return !r.lastUp.IsZero() && !r.lastUp.Before(r.lastDownAt) && now.Sub(r.lastUp) >= r.MinStableUp
}

// DownSince returns when the stream went down and has not been stably up
// since: up, after its last reopen, for MinStableUp, the rule this
// reconnector paces by (a shorter up is a failed round, not a recovery). It
// returns zero for a stream that never went down or is stably up again. The
// connection monitor reads it, so a stream that keeps reopening and dropping
// counts as down from its first drop (agent-connection criterion 17). A
// planned renewal opens no down period (criterion 91) unless the stream has
// not reopened MinStableUp after it: it is then down since the renewal.
func (r *Reconnector) DownSince() time.Time {
	r.mu.Lock()
	defer r.mu.Unlock()
	now := time.Now()
	if r.renewingLocked(now) && r.lastUp.Before(r.renewalAt) && now.Sub(r.renewalAt) >= r.MinStableUp {
		return r.renewalAt
	}
	if !r.downSince.IsZero() && r.stablyUpLocked(now) {
		r.downSince = time.Time{}
	}
	return r.downSince
}

// DownPeriod returns when the last down period began, zero before the first.
// Unlike DownSince it stays once the stream is stably up, so an acceptance
// that comes late still finds it. A planned renewal is a down period only when
// the reopen took MinStableUp or more (criterion 91).
func (r *Reconnector) DownPeriod() time.Time {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.renewalAt.IsZero() {
		reopened := r.lastUp
		if reopened.Before(r.renewalAt) {
			reopened = time.Now() // accepted before the loop recorded the reopen
		}
		if reopened.Sub(r.renewalAt) >= r.MinStableUp {
			r.downPeriod = r.renewalAt
		}
	}
	return r.downPeriod
}

// NoteDown records the error that took the stream down. The Reestablish path
// cannot observe it — for a bidi stream the server's rejection surfaces on the
// consumer's Recv, long after Open returned nil — so consumers report it here.
// It is what lets the loop recognise an identity conflict on the churn path.
// A retired stream's failure (ErrSuperseded) did not take the current stream
// down: it is ignored, so it can neither hide the real reason nor invalidate a
// replacement that is activating.
func (r *Reconnector) NoteDown(err error) {
	if IsSuperseded(err) {
		return
	}
	r.mu.Lock()
	r.downErr = err
	r.lastDown = err
	r.revision++
	r.renewalNoted = agentwire.IsRenewalRequired(err)
	r.markDownLocked(r.renewalNoted)
	r.mu.Unlock()
}

// RecordOpenFailure publishes a synchronous opening failure without invalidating
// a later successful attempt in the same retry round.
func (r *Reconnector) RecordOpenFailure(err error) {
	if err == nil || IsSuperseded(err) {
		return
	}
	r.mu.Lock()
	r.lastDown = err
	r.mu.Unlock()
}

// LastDownErr returns the error that most recently took the stream down, kept
// across successful rounds. A reconnection that Opens fine and is rejected again
// on the next Recv leaves this pointing at the real reason (e.g. an identity
// conflict), which is what keeps the connection monitor from an ordered
// reboot that would only restart the losing pod every few minutes forever.
func (r *Reconnector) LastDownErr() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.lastDown
}

// AcceptanceObserver captures the recovery revision before a blocking receive.
// Invoke the returned observer only after a valid response from the current
// stream generation. Opening alone cannot retire a rejection; neither can a
// delayed response erase a failure reported after this observation began.
func (r *Reconnector) AcceptanceObserver() func() {
	r.mu.Lock()
	revision := r.revision
	r.mu.Unlock()
	return func() {
		r.mu.Lock()
		defer r.mu.Unlock()
		if r.revision == revision {
			r.lastDown = nil
		}
	}
}

// Trigger starts the recovery loop unless one is already in flight, and
// records the stream down (DownSince). onDown runs inside the loop goroutine
// before the first attempt — use it for teardown that must precede
// reconnection (closing the dead stream). Returns false if a loop was already
// running.
func (r *Reconnector) Trigger(ctx context.Context, onDown func()) bool {
	if ctx.Err() != nil {
		return false
	}
	epoch, ok := r.takeGuard()
	if !ok {
		return false
	}
	if r.Launch != nil {
		if !r.Launch(func() { r.run(ctx, onDown, epoch) }) {
			r.releaseIfCurrent(epoch)
			return false
		}
	} else {
		go r.run(ctx, onDown, epoch)
	}
	return true
}

// takeGuard claims the single-loop guard and returns the new epoch. ok is false
// when a loop is already in flight.
func (r *Reconnector) takeGuard() (int, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.revision++
	r.markDownLocked(r.renewalNoted)
	r.renewalNoted = false
	if r.reconnecting {
		return 0, false
	}
	r.reconnecting = true
	r.epoch++
	return r.epoch, true
}

// IsReconnecting reports whether a recovery loop is currently in flight.
func (r *Reconnector) IsReconnecting() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.reconnecting
}

func (r *Reconnector) run(ctx context.Context, onDown func(), epoch int) {
	// Every exit, including cancellation/panic, releases only this owner.
	defer r.releaseIfCurrent(epoch)
	defer func() {
		if rec := recover(); rec != nil {
			r.NoteDown(fmt.Errorf("reconnection panic: %v", rec))
			if r.OnPanic != nil {
				r.OnPanic(rec)
			} else {
				metrics.CountPanic("streamutil", "reconnect")
				r.Logger.Error("Panic in reconnection loop", "stream", r.Name, "panic", rec)
			}
		}
	}()

	if ctx.Err() != nil {
		return
	}
	if onDown != nil {
		onDown()
	}

	// A stream that died within MinStableUp of coming up never really
	// reconnected: the server rejected it inside its handler and the consumer
	// only learned on Recv. Pace this round like an exhausted one instead of
	// diving straight into a zero-delay attempt 0. The classification uses the
	// error the consumer reported through NoteDown, because Reestablish's own
	// error (nil, here) says nothing about why the stream dropped.
	// One ordinary disconnect can recover immediately during a rolling deploy.
	// Repeated short-lived Unavailable/EOF failures still need backoff: they
	// may be asynchronous rejections from an unavailable authorization store.
	paused, ok := r.pauseAfterRejectedActivation(ctx)
	if !ok {
		return
	}
	if !paused && !r.spread(ctx) {
		return
	}

	for ctx.Err() == nil {
		done, woken, err := r.runRound(ctx, onDown)
		if done {
			return
		}
		r.Logger.Warn("Reconnection round exhausted; cooling down and retrying",
			"stream", r.Name,
			"error", err,
			"round_attempts", r.roundPolicy().Attempts,
			"max_delay", r.Policy.Bound(r.Policy.Max))
		if r.OnRoundFailed != nil {
			r.OnRoundFailed()
		}
		if !r.pause(ctx, err, woken) {
			return
		}
	}
}

// pauseAfterRejectedActivation cools down before a round that follows a
// short-lived stream, or a first open refused for an identity another
// instance holds. paused reports whether it waited; ok is false when the
// context ended during the wait.
func (r *Reconnector) pauseAfterRejectedActivation(ctx context.Context) (paused, ok bool) {
	r.mu.Lock()
	up, downErr := r.lastUp, r.downErr
	if up.IsZero() && IsIdentityConflict(downErr) {
		// The stream never came up: its service's first open was refused,
		// and that open is this loop's to retry. Like a refused reopen
		// (runRound), it waits the lease hint before the next lease request.
		r.mu.Unlock()
		return true, r.pause(ctx, downErr, nil)
	}
	if r.MinStableUp <= 0 || up.IsZero() || time.Since(up) >= r.MinStableUp || downErr == nil {
		r.unstableFailures = 0
		r.mu.Unlock()
		return false, true
	}
	r.unstableFailures = min(r.unstableFailures+1, 10)
	failures := r.unstableFailures
	r.mu.Unlock()
	if failures == 1 && IsExpectedDisconnect(downErr) {
		return false, true
	}
	r.Logger.Warn("Stream repeatedly failed before becoming stable; backing off", "stream", r.Name, "up_for", time.Since(up).String(), "failures", failures, "error", downErr)
	return true, r.pause(ctx, downErr, nil)
}

// DefaultInitialSpread bounds the random delay before an immediate reconnect
// when Reconnector.InitialSpread is zero. It is short next to the stream
// keepalive and long enough to spread a fleet's reconnects after an API restart.
const DefaultInitialSpread = time.Second

// spread waits a uniformly random delay in [0, InitialSpread) before an
// immediate reconnect. Returns false if the context ended during the wait.
func (r *Reconnector) spread(ctx context.Context) bool {
	limit := r.InitialSpread
	if limit == 0 {
		limit = DefaultInitialSpread
	}
	if limit < 0 {
		return true
	}
	return retry.Sleep(ctx, time.Duration(rand.Int64N(int64(limit))))
}

// runRound also returns the wake signal of its last attempt, for the cooldown
// that follows an exhausted round.
func (r *Reconnector) runRound(ctx context.Context, onDown func()) (bool, <-chan struct{}, error) {
	r.mu.Lock()
	revision := r.revision
	r.mu.Unlock()
	var woken <-chan struct{}
	err := retry.Do(ctx, r.roundPolicy(), func(ctx context.Context) error {
		woken = r.wakeSignal()
		err := r.Reestablish(ctx)
		r.RecordOpenFailure(err)
		if IsIdentityConflict(err) {
			r.NoteDown(err)
			return retry.Stop(err) // Honor RetryInfo before another lease request.
		}
		return err
	})
	if ctx.Err() != nil {
		return true, nil, err
	}
	if err != nil {
		r.NoteDown(err)
		return false, woken, err
	}
	r.mu.Lock()
	unchanged := r.revision == revision
	r.mu.Unlock()
	if unchanged && r.OnUp != nil {
		r.OnUp()
	}
	done, err := r.activateRound(ctx, revision, onDown)
	return done, nil, err
}

// roundPolicy is Policy with its defaults: at least one attempt, the stream
// name as the metric label, and a log line per failed attempt.
func (r *Reconnector) roundPolicy() retry.Policy {
	p := r.Policy
	p.Attempts = max(p.Attempts, 1)
	p.Wake = r.wakeSignal
	if p.Name == "" {
		p.Name = r.Name
	}
	if p.OnRetry == nil {
		p.OnRetry = func(attempt int, err error, wait time.Duration) {
			r.Logger.Warn("Stream reconnection attempt failed, will retry",
				"stream", r.Name, "attempt", attempt, "max_attempts", p.Attempts, "retry_in", wait, "error", err)
		}
	}
	return p
}

func (r *Reconnector) activateRound(ctx context.Context, revision uint64, onDown func()) (bool, error) {
	r.mu.Lock()
	if ctx.Err() != nil {
		r.mu.Unlock()
		return true, ctx.Err()
	}
	if r.revision == revision {
		r.lastUp = time.Now()
		r.downErr = nil
		r.reconnecting = false
		r.mu.Unlock()
		r.Logger.Info("Stream reconnection successful", "stream", r.Name)
		return true, nil
	}
	err := r.downErr
	if err == nil {
		err = errors.New("replacement invalidated during stream activation")
	}
	r.mu.Unlock()
	if onDown != nil {
		onDown()
	}
	return false, err
}

// DefaultCooldown is the pause between exhausted rounds when
// Reconnector.Cooldown is zero or less: a zero cooldown would hit an
// unreachable API in a tight loop.
const DefaultCooldown = 10 * time.Second

// maxEscalatedCooldown caps the doubling of the cooldown over consecutive
// short-lived failures; a configured Cooldown above it is kept as is.
const maxEscalatedCooldown = 5 * time.Minute

// pause waits out the cooldown between rounds, stretching it when err says the
// rejection is deterministic. woken, when not nil, ends it early. Returns false
// if the context ended during the wait.
func (r *Reconnector) pause(ctx context.Context, err error, woken <-chan struct{}) bool {
	if !IsIdentityConflict(err) {
		// Full jitter: agents whose rounds failed together (an API outage)
		// must not start the next round together.
		return retry.SleepOrWake(ctx, retry.FullJitter(r.cooldownStep()), 0, woken)
	}
	// Another live instance owns this agent identity (cloned secret,
	// replicas>1, zombie pod). The rejection is deterministic until that
	// instance dies, so retry slowly and say why loudly — this log line is
	// how an operator discovers the duplicate.
	r.Logger.Error("Agent identity is in use by another live instance; retrying slowly until it releases",
		"stream", r.Name, "error", err)
	// A crashed pod's database lease is temporary. New servers advertise
	// its retry interval so replacement pods need not wait the duplicate-
	// identity fallback of five minutes. Bound hints to prevent hot loops
	// or an unbounded delay; legacy servers retain the original pacing.
	// This delay is a server lease fence and is never shortened by jitter.
	return retry.Sleep(ctx, retry.IdentityConflictDelay(err))
}

// cooldownStep is the cooldown before jitter: Cooldown (DefaultCooldown when
// zero or less), doubled for each short-lived failure after the first up to
// the escalation ceiling. It is positive and never shrinks as failures
// accumulate.
func (r *Reconnector) cooldownStep() time.Duration {
	cooldown := r.Cooldown
	if cooldown <= 0 {
		cooldown = DefaultCooldown
	}
	ceiling := max(cooldown, maxEscalatedCooldown)
	r.mu.Lock()
	failures := r.unstableFailures
	if r.OutageCeiling > 0 && agenterrors.Unreachable(r.downErr) {
		ceiling = max(cooldown, r.OutageCeiling)
	}
	r.mu.Unlock()
	for i := 1; i < failures; i++ {
		cooldown += min(cooldown, ceiling-cooldown) // min(2*cooldown, ceiling) without overflow
	}
	return cooldown
}

// releaseIfCurrent clears the reconnecting guard only if no later loop has taken
// it since this one started.
func (r *Reconnector) releaseIfCurrent(epoch int) {
	r.mu.Lock()
	if r.epoch == epoch {
		r.reconnecting = false
	}
	r.mu.Unlock()
}
