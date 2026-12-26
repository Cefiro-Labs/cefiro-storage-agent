package connection

import (
	"context"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestConnectionRecoveryLogic(t *testing.T) {
	// createTestConnectionMonitor: failure threshold 2, reboot delay 200ms.
	t.Run("ShouldTriggerReboot_OneConnectionFailing", func(t *testing.T) {
		// Fake time: the "recent failure" stays within the cooldown however
		// slow the host is between computing it and the check.
		synctest.Test(t, func(t *testing.T) {
			monitor := createTestConnectionMonitor()

			// One connection failing but below threshold
			shouldReboot := monitor.decides(
				true, 0, time.Now(), // CommandStream: connected
				false, 1, time.Now(), // ReportChanges: disconnected, 1 failure (below threshold)
			)

			assert.False(t, shouldReboot, "Single connection failure below threshold should not trigger reboot")

			// One connection at threshold but with a recent failure: the reboot cooldown
			// has not elapsed, so the connection's own reconnect loop is still retrying
			// and no reboot should fire yet.
			shouldReboot = monitor.decides(
				true, 0, time.Now(), // CommandStream: connected
				false, 2, time.Now(), // ReportChanges: disconnected, 2 failures, recent
			)

			assert.False(t, shouldReboot, "Single connection failure within cooldown should not trigger reboot")

			// One connection at threshold with an old failure (past cooldown): reboot.
			oldTime := time.Now().Add(-time.Millisecond * 300)
			shouldReboot = monitor.decides(
				true, 0, time.Now(), // CommandStream: connected
				false, 2, oldTime, // ReportChanges: disconnected, 2 failures, past cooldown
			)

			assert.True(t, shouldReboot, "Single connection failure at threshold past cooldown should trigger reboot")
		})
	})

	t.Run("ShouldTriggerReboot_BothConnectionsFailing", func(t *testing.T) {
		// Fake time: the "recent failure" stays within the cooldown however
		// slow the host is between computing it and the check.
		synctest.Test(t, func(t *testing.T) {
			monitor := createTestConnectionMonitor()

			// Both connections failing but recent failures (within cooldown)
			recentTime := time.Now().Add(-time.Millisecond * 50) // Recent failure
			shouldReboot := monitor.decides(
				false, 2, recentTime, // CommandStream: disconnected, 2 failures, recent
				false, 2, recentTime, // ReportChanges: disconnected, 2 failures, recent
			)

			assert.False(t, shouldReboot, "Recent failures within cooldown should not trigger reboot")

			// Both connections failing with old failures (past cooldown)
			oldTime := time.Now().Add(-time.Millisecond * 300) // Old failure (past cooldown)
			shouldReboot = monitor.decides(
				false, 2, oldTime, // CommandStream: disconnected, 2 failures, old
				false, 2, oldTime, // ReportChanges: disconnected, 2 failures, old
			)

			assert.True(t, shouldReboot, "Old failures past cooldown should trigger reboot")
		})
	})

	t.Run("BuildRebootReason_Messages", func(t *testing.T) {
		monitor := createTestConnectionMonitor()

		// Test different reboot reason messages
		cmd, report := streamSnapshot{failures: 3}, streamSnapshot{failures: 2}
		reason, reboot := monitor.rebootDecision(cmd, report)
		assert.True(t, reboot)
		assert.Equal(t, bothStreamsDown, reason)
		assert.Contains(t, reason.detail(cmd, report), "both connections failed")
		assert.Contains(t, reason.detail(cmd, report), "3 failures")
		assert.Contains(t, reason.detail(cmd, report), "2 failures")

		assert.Contains(t, commandStreamDown.detail(cmd, report), "CommandStream connection failed")
		assert.Contains(t, commandStreamDown.detail(cmd, report), "3 failures")

		assert.Contains(t, reportChangesDown.detail(cmd, report), "ReportChanges connection failed")
		assert.Contains(t, reportChangesDown.detail(cmd, report), "2 failures")
	})

	t.Run("RebootCallback_Execution", func(t *testing.T) {
		monitor := createTestConnectionMonitor()

		// Test reboot callback execution
		var rebootCalled bool
		var rebootReason string
		var rebootMutex sync.Mutex

		monitor.SetRebootCallback(func(reason string) {
			rebootMutex.Lock()
			defer rebootMutex.Unlock()
			rebootCalled = true
			rebootReason = reason
		})

		// Trigger a reboot
		monitor.triggerOrderedReboot(context.Background(), bothStreamsDown, "test_reboot_reason")

		// triggerOrderedReboot runs the callback synchronously: it has
		// returned by now, no wait needed.
		rebootMutex.Lock()
		assert.True(t, rebootCalled, "Reboot callback should be called")
		assert.Equal(t, "test_reboot_reason", rebootReason, "Reboot reason should be passed correctly")
		rebootMutex.Unlock()
	})
}
