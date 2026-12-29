package pginventory

import (
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"
)

func buildBenchPartBytes(b *testing.B, gen, fsid string, index, parts, total int) []byte {
	b.Helper()
	start := index * PartSize
	count := min(PartSize, total-start)
	pgs := make([]PG, count)
	for i := range count {
		p := (start + i) % 32
		primary := (start + i) % 100
		pgs[i] = PG{
			ID:      fmt.Sprintf("%d.%x", p+1, start+i),
			State:   "active+clean",
			Acting:  OSDSet{primary, (primary + 1) % 100, (primary + 2) % 100},
			Up:      OSDSet{primary, (primary + 1) % 100, (primary + 2) % 100},
			Primary: &primary,
		}
	}
	part := Part{
		Generation:  gen,
		FSID:        fsid,
		CollectedAt: time.Date(2026, 11, 6, 12, 0, 0, 0, time.UTC),
		Index:       index,
		Parts:       parts,
		Total:       total,
		PGs:         pgs,
	}
	raw, err := json.Marshal(part)
	if err != nil {
		b.Fatal(err)
	}
	return raw
}

func BenchmarkPGPoolID(b *testing.B) {
	b.Run("valid_50000", func(b *testing.B) {
		pgs := make([]PG, 50000)
		for i := range pgs {
			pgs[i] = PG{ID: fmt.Sprintf("%d.%x", (i%64)+1, i)}
		}
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			var sum int64
			for i := range pgs {
				id, err := pgs[i].PoolID()
				if err != nil {
					b.Fatal(err)
				}
				sum += id
			}
			if sum == 0 {
				b.Fatal("zero sum")
			}
		}
	})
	b.Run("malformed_1000", func(b *testing.B) {
		bad := []string{"", "invalid", "1.", ".a", "1.A", "1.g", "-1.a", "1.a.b", "1.a\n", "abc.1"}
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			for i := range 1000 {
				if _, err := (PG{ID: bad[i%len(bad)]}).PoolID(); err == nil {
					b.Fatal("expected error")
				}
			}
		}
	})
}

func BenchmarkPartDecodeAndValidate(b *testing.B) {
	b.Run("single_part_500_pgs", func(b *testing.B) {
		raw := buildBenchPartBytes(b, uuid.NewString(), uuid.NewString(), 0, 1, 500)
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			var p Part
			if err := json.Unmarshal(raw, &p); err != nil {
				b.Fatal(err)
			}
			if err := p.Validate(); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("full_gen_50000_pgs_100_parts", func(b *testing.B) {
		gen, fsid := uuid.NewString(), uuid.NewString()
		const total = 50000
		const numParts = total / PartSize
		raws := make([][]byte, numParts)
		for i := range numParts {
			raws[i] = buildBenchPartBytes(b, gen, fsid, i, numParts, total)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			for _, raw := range raws {
				var p Part
				if err := json.Unmarshal(raw, &p); err != nil {
					b.Fatal(err)
				}
				if err := p.Validate(); err != nil {
					b.Fatal(err)
				}
			}
		}
	})
}
