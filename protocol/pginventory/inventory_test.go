package pginventory

import (
	"github.com/stretchr/testify/require"
	"testing"
)

func TestPGSeverityExactTokens(t *testing.T) {
	for state, want := range map[string]string{"active+clean": "healthy", "active+clean+scrubbing": "healthy", "inactive": "critical", "active+undersized+degraded": "warning", "active+inconsistent": "critical", "active+recovering": "warning", "activating": "critical", "activating+undersized+degraded": "critical", "undersized+degraded+peered": "critical", "unknown": "critical", "creating": "critical", "active+unknown": "critical", "active+clean+failed_repair": "critical", "active+snaptrim_error": "critical"} {
		require.Equal(t, want, Severity(state), state)
	}
}
