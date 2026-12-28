package commandstream

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/agentwire"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Spec: agent-connection.md, criterion 100. restored runs for a stream that
// was lost, not for the first one or a planned renewal, and once per down
// period: an API that accepts and drops over and over runs it once.
func TestOnlyAStreamThatWasLostWakesOncePerDownPeriod(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sm := testStreamManager(t, &mockAgentCommandClient{})
		// The reconnector's own bookkeeping, without a stream or a reader.
		sm.reconnector.Reestablish = func(context.Context) error { return nil }
		sm.reconnector.OnUp = nil
		restored := 0
		sm.restored = func() { restored++ }
		accept := func() { sm.notifyCommandStreamAccepted(t.Context()) }
		up := func() {
			sm.reconnector.Trigger(t.Context(), nil)
			time.Sleep(20 * time.Second) // past the spread and any pause
			synctest.Wait()
		}

		accept()
		require.Zero(t, restored, "the first stream")

		time.Sleep(time.Minute)
		sm.reconnector.NoteDown(agentwire.RenewalRequired())
		up()
		accept()
		require.Zero(t, restored, "a planned renewal")

		time.Sleep(time.Minute)
		for range 5 {
			sm.reconnector.NoteDown(status.Error(codes.Unavailable, "API gone"))
			up()
			time.Sleep(time.Second)
			accept()
		}
		require.Equal(t, 1, restored, "one down period")

		time.Sleep(time.Minute)
		sm.reconnector.NoteDown(status.Error(codes.Unavailable, "API gone again"))
		up()
		time.Sleep(40 * time.Second) // accepted only by the API's ping
		accept()
		require.Equal(t, 2, restored)
	})
}

// wakeFixture is a stream manager, accepted once, whose reopens are refused
// until refusedUntil and whose restored calls are counted.
type wakeFixture struct {
	*StreamManager
	refusedUntil time.Time
	restored     int
}

func newWakeFixture(t *testing.T) *wakeFixture {
	f := &wakeFixture{StreamManager: testStreamManager(t, &mockAgentCommandClient{})}
	f.reconnector.Reestablish = func(context.Context) error {
		if time.Now().Before(f.refusedUntil) {
			return status.Error(codes.Unavailable, "API gone")
		}
		return nil
	}
	f.reconnector.OnUp = nil
	f.StreamManager.restored = func() { f.restored++ }
	f.notifyCommandStreamAccepted(t.Context())
	return f
}

// drop ends the stream with err. It reopens once outage has passed.
func (f *wakeFixture) drop(t *testing.T, err error, outage time.Duration) {
	f.refusedUntil = time.Now().Add(outage)
	f.reconnector.NoteDown(err)
	f.reconnector.Trigger(t.Context(), nil)
}

// Spec: agent-connection.md, criteria 91 and 100. An outage that starts with
// a planned renewal is a loss once the reopen took 30 s; the next renewal is
// not.
func TestARenewalReopenedLateWakesOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newWakeFixture(t)
		time.Sleep(time.Minute)
		f.drop(t, agentwire.RenewalRequired(), time.Minute)
		time.Sleep(2 * time.Minute)
		f.notifyCommandStreamAccepted(t.Context())
		require.Equal(t, 1, f.restored)

		time.Sleep(15 * time.Minute)
		f.drop(t, agentwire.RenewalRequired(), 0)
		time.Sleep(20 * time.Second)
		f.notifyCommandStreamAccepted(t.Context())
		require.Equal(t, 1, f.restored)
	})
}

// Spec: agent-connection.md, criterion 100. The connection monitor's read of
// DownSince on a stream that is up again does not lose the wake of an
// acceptance that comes after it.
func TestALateAcceptanceWakesAfterDownSinceReadTheStreamUp(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newWakeFixture(t)
		time.Sleep(time.Minute)
		f.drop(t, status.Error(codes.Unavailable, "API gone"), 0)
		time.Sleep(time.Minute)
		require.Zero(t, f.reconnector.DownSince())
		f.notifyCommandStreamAccepted(t.Context())
		require.Equal(t, 1, f.restored)
	})
}
