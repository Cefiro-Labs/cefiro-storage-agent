package lifecycle

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
)

type mockComponent struct {
	name     string
	startErr error
	stopErr  error
	started  bool
	stopped  bool
	// onStop, when set, is called with the name once Stop has finished.
	onStop func(name string)
	mu     sync.Mutex
}

func (m *mockComponent) Name() string { return m.name }

func (m *mockComponent) Start(context.Context) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.startErr != nil {
		return m.startErr
	}
	m.started = true
	return nil
}

func (m *mockComponent) Stop(context.Context) error {
	m.mu.Lock()
	m.stopped = true
	m.mu.Unlock()
	if m.onStop != nil {
		m.onStop(m.name)
	}
	return m.stopErr
}

func (m *mockComponent) wasStarted() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.started
}

func (m *mockComponent) wasStopped() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.stopped
}

func TestOrchestrator_StartAllAndStopAllReverseOrder(t *testing.T) {
	var mu sync.Mutex
	var stopOrder []string
	record := func(name string) {
		mu.Lock()
		defer mu.Unlock()
		stopOrder = append(stopOrder, name)
	}
	o := NewOrchestrator(slog.Default())
	first := &mockComponent{name: "first", onStop: record}
	second := &mockComponent{name: "second", onStop: record}
	o.Register(first)
	o.Register(second)

	require.NoError(t, o.StartAll(context.Background()))
	require.True(t, first.wasStarted())
	require.True(t, second.wasStarted())

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	require.NoError(t, o.StopAll(ctx))

	mu.Lock()
	defer mu.Unlock()
	require.Equal(t, []string{"second", "first"}, stopOrder)
}

// A failed start stops nothing itself; the owner's StopAll stops what
// started, once.
func TestOrchestrator_StartFailureLeavesStopsToStopAll(t *testing.T) {
	o := NewOrchestrator(slog.Default())
	started := &mockComponent{name: "started"}
	failing := &mockComponent{name: "failing", startErr: errors.New("boom")}
	o.Register(started)
	o.Register(failing)

	err := o.StartAll(context.Background())
	require.ErrorIs(t, err, failing.startErr)
	require.True(t, started.wasStarted())
	require.False(t, started.wasStopped(), "a failed start must not stop what started")
	require.False(t, failing.wasStarted())

	require.NoError(t, o.StopAll(context.Background()))
	require.True(t, started.wasStopped())
	require.False(t, failing.wasStopped(), "a component that never started is not stopped")
}

// After a failed start, a later StopAll joins the first one: no component is
// stopped twice. Only the shipped adapters' private `started` flags made a
// double stop harmless; a Component without one (e.g. HealthService, whose
// Stop closed a channel) would panic.
func TestOrchestrator_StopAllAfterStartFailureDoesNotDoubleStop(t *testing.T) {
	o := NewOrchestrator(slog.Default())
	started := &countingComponent{name: "started"}
	o.Register(started)
	o.Register(&mockComponent{name: "failing", startErr: errors.New("boom")})

	require.Error(t, o.StartAll(context.Background()))
	require.Equal(t, 0, started.stops())

	require.NoError(t, o.StopAll(context.Background()))
	require.NoError(t, o.StopAll(context.Background()))
	require.Equal(t, 1, started.stops(), "StopAll stopped a component twice")
}

// Spec: agent-self-termination.md criterion 1. A start cancelled by a signal
// leaves every started stop to StopAll, which waits for it with its own
// budget. The rollback used to stop them with the cancelled start context and
// keep "still stopping: context canceled"; StopAll then returned that at once.
func TestOrchestrator_CancelledStartLeavesStopsToTheShutdown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := NewOrchestrator(slog.Default())
		var stopped atomic.Bool
		o.Register(NewFuncComponent("slow_stop", func(context.Context) {}, func() {
			time.Sleep(5 * time.Second)
			stopped.Store(true)
		}))
		ctx, signal := context.WithCancel(context.Background())
		o.Register(NewFuncComponent("signalled", func(context.Context) { signal() }, func() {}))
		o.Register(NewFuncComponent("after_signal", func(context.Context) {}, func() {}))

		require.ErrorIs(t, o.StartAll(ctx), context.Canceled)
		shutdown, cancelShutdown := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancelShutdown()
		require.NoError(t, o.StopAll(shutdown))
		require.True(t, stopped.Load(), "StopAll returned before the started component stopped")
		time.Sleep(time.Minute) // A stop StopAll failed to wait for ends inside the bubble.
	})
}

type countingComponent struct {
	name  string
	mu    sync.Mutex
	count int
}

func (c *countingComponent) Name() string                { return c.name }
func (c *countingComponent) Start(context.Context) error { return nil }
func (c *countingComponent) Stop(context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.count++
	return nil
}
func (c *countingComponent) stops() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.count
}
