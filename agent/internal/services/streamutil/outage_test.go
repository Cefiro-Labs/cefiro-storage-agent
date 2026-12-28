package streamutil

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/retry"

	"github.com/stretchr/testify/require"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
)

// Spec: agent-connection.md, criterion 99. With OutageCeiling, a stream that
// keeps failing to reach the API waits at most that long; the API's refusals,
// and a reconnector without it (the report stream), keep doubling.
func TestOutageCeilingCapsTheCooldownOnlyAfterAFailureToReachTheAPI(t *testing.T) {
	r := testReconnector(t)
	r.unstableFailures = 6
	r.NoteDown(status.Error(codes.Unavailable, "gateway: no healthy upstream"))
	require.Equal(t, 5*time.Minute, r.cooldownStep(), "no ceiling set")

	r.OutageCeiling = 15 * time.Second
	require.Equal(t, 15*time.Second, r.cooldownStep())
	r.NoteDown(status.Error(codes.PermissionDenied, "agent is not registered"))
	require.Equal(t, 5*time.Minute, r.cooldownStep(), "a refusal keeps its pace")

	r.Cooldown = time.Minute
	r.NoteDown(status.Error(codes.Unavailable, "refused"))
	require.Equal(t, time.Minute, r.cooldownStep(), "a longer cooldown is kept")
}

// Spec: agent-connection.md, criterion 100. Wake ends the wait after a failed
// opening: inside a round, between rounds, and when it comes mid-attempt.
func TestWakeEndsTheWaitAfterAFailedOpening(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		for _, attempts := range []int{2, 1} { // 1: the wait is the cooldown between rounds
			r := testReconnector(t)
			r.Policy = retry.Policy{Backoff: retry.Backoff{Initial: 24 * time.Hour}, Attempts: attempts}
			r.Cooldown = 24 * time.Hour
			calls := 0
			r.Reestablish = func(context.Context) error {
				if calls++; calls == 1 {
					r.Wake() // the API is back while this attempt fails
					return status.Error(codes.Unavailable, "refused")
				}
				return nil
			}
			d := waited(func() { r.Trigger(t.Context(), nil) })
			require.LessOrEqual(t, d, time.Second, "attempts per round: %d", attempts)
			require.Equal(t, 2, calls)
		}
	})
}

// Spec: agent-connection.md, criterion 100. The pause that follows a stream
// which opened and dropped at once is the brake on an API that accepts and
// cannot serve: Wake leaves it alone.
func TestWakeDoesNotEndThePauseAfterAShortLivedStream(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := testReconnector(t)
		r.Launch = nil
		r.Cooldown = 24 * time.Hour
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		r.Trigger(ctx, nil)
		synctest.Wait()
		r.NoteDown(status.Error(codes.Internal, "rejected"))
		r.Trigger(ctx, nil)
		synctest.Wait()
		r.Wake()
		time.Sleep(2 * time.Second)
		synctest.Wait()
		require.True(t, r.IsReconnecting(), "still pausing")
	})
}

// Spec: agent-connection.md, criterion 100. A lease holder's RetryInfo delay is
// the server's fence, not backoff: Wake leaves it alone.
func TestWakeDoesNotShortenAnIdentityConflictWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := testReconnector(t)
		conflict, err := status.New(codes.AlreadyExists, "lease held").WithDetails(
			&errdetails.RetryInfo{RetryDelay: durationpb.New(45 * time.Second)},
		)
		require.NoError(t, err)
		calls := 0
		r.Reestablish = func(context.Context) error {
			if calls++; calls == 1 {
				r.Wake()
				return conflict.Err()
			}
			return nil
		}
		require.Equal(t, 45*time.Second, waited(func() { r.Trigger(t.Context(), nil) }))
	})
}
