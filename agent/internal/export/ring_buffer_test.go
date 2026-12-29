package export

import (
	"testing"

	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/telemetryexport"
	"github.com/stretchr/testify/require"
)

func ringAt(r *itemRing, i int) item {
	return r.buf[(r.head+i)%len(r.buf)]
}

func TestItemRing_WrapAroundOrderAndZeroClearing(t *testing.T) {
	var r itemRing
	// Push more than QueueItems, popping once full so head wraps multiple times.
	total := telemetryexport.QueueItems + 5000
	for i := range total {
		if r.len() == telemetryexport.QueueItems {
			old := r.pop()
			require.EqualValues(t, i-telemetryexport.QueueItems, old.nanos)
		}
		r.push(item{nanos: int64(i), line: "payload", size: 64})
	}
	require.Equal(t, telemetryexport.QueueItems, r.len())
	require.Equal(t, telemetryexport.QueueItems, len(r.buf), "ring must stay bounded at QueueItems capacity")
	require.EqualValues(t, 5000, ringAt(&r, 0).nanos)
	require.EqualValues(t, total-1, ringAt(&r, r.len()-1).nanos)

	// Drain in batches across the wrap boundary and confirm FIFO order,
	// GC zeroing, and backing-array release once the oversized ring empties.
	backing := r.buf
	want := int64(5000)
	for r.len() > 0 {
		batch := r.take(777)
		require.NotEmpty(t, batch)
		for _, it := range batch {
			require.Equal(t, want, it.nanos)
			want++
		}
	}
	require.EqualValues(t, total, want)
	require.Zero(t, r.len())
	require.Nil(t, r.buf, "oversized ring backing array (>64) must be released when drained")
	for i, slot := range backing {
		require.Empty(t, slot.line, "popped slot %d must be zero-cleared for GC", i)
		require.Zero(t, slot.nanos, "popped slot %d must be zero-cleared", i)
	}

	// Small rings (<= 64) keep their backing array to avoid steady-state churn.
	for i := range 10 {
		r.push(item{nanos: int64(i), line: "small", size: 16})
	}
	require.Len(t, r.take(10), 10)
	require.Zero(t, r.len())
	require.NotNil(t, r.buf)
}
