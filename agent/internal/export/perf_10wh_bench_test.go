package export

import (
	"context"
	"io"
	"log/slog"
	"testing"

	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/telemetryexport"
)

func Benchmark10WH_OutageQueueFull20kChurn(b *testing.B) {
	e := New(slog.New(slog.NewTextHandler(io.Discard, nil)))
	d := telemetryexport.Destination{
		ID:       "outage-dest",
		Name:     "outage-dest",
		Kind:     telemetryexport.KindLoki,
		Signal:   telemetryexport.SignalLogs,
		Endpoint: "https://loki.example.invalid/push",
	}
	d.Normalize()
	batch := make([]item, 500)
	for i := range batch {
		batch[i] = item{
			nanos: int64(i + 1),
			line:  "osd.0 active+clean",
			size:  128,
		}
	}
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		b.StopTimer()
		w := newWorker(e, d, "fp")
		// Fill the queue to 20,000 items (simulating a prolonged destination outage).
		for range telemetryexport.QueueItems / len(batch) {
			w.enqueue(batch)
		}
		b.StartTimer()
		// Push 50,000 more items (100 batches of 500) while destination remains down.
		for range 100 {
			w.enqueue(batch)
		}
		b.StopTimer()
		w.stop()
		_ = context.Background()
		b.StartTimer()
	}
}
