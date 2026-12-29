package pginventory

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestObservationRejectsInvalidIdentityBoundsAndPGMembership(t *testing.T) {
	for _, mode := range []string{"generation", "fsid", "count", "part index", "missing PG", "PG identity", "duplicate PG", "empty state", "oversized state", "missing acting", "missing up", "oversized acting", "oversized up"} {
		t.Run(mode, func(t *testing.T) {
			p := Part{Generation: uuid.NewString(), FSID: uuid.NewString(), CollectedAt: time.Now(), Parts: 1, Total: 1, PGs: []PG{{ID: "1.a", State: "active+clean", Acting: []int{0}, Up: []int{0}}}}
			switch mode {
			case "generation":
				p.Generation = "invalid"
			case "fsid":
				p.FSID = "invalid"
			case "count":
				p.Total = MaxPGs + 1
			case "part index":
				p.Index = 1
			case "missing PG":
				p.PGs = nil
			case "PG identity":
				p.PGs[0].ID = "invalid"
			case "duplicate PG":
				p.Total = 2
				p.PGs = append(p.PGs, p.PGs[0])
			case "empty state":
				p.PGs[0].State = ""
			case "oversized state":
				p.PGs[0].State = strings.Repeat("x", 513)
			case "missing acting":
				p.PGs[0].Acting = nil
			case "missing up":
				p.PGs[0].Up = nil
			case "oversized acting":
				p.PGs[0].Acting = make([]int, 65)
			case "oversized up":
				p.PGs[0].Up = make([]int, 65)
			}
			require.Error(t, p.Validate(), "an invalid observation must not authorize inventory publication")
		})
	}
}

func TestConfirmationNamesAGenerationAndCarriesNoPGs(t *testing.T) {
	ok := func() Part {
		return Part{Generation: uuid.NewString(), FSID: uuid.NewString(), CollectedAt: time.Now(), Confirm: true}
	}
	require.NoError(t, ok().Validate())
	for name, mutate := range map[string]func(*Part){
		"generation":      func(p *Part) { p.Generation = "invalid" },
		"fsid":            func(p *Part) { p.FSID = "" },
		"no clock":        func(p *Part) { p.CollectedAt = time.Time{} },
		"parts":           func(p *Part) { p.Parts = 1 },
		"total":           func(p *Part) { p.Total = 1 },
		"index":           func(p *Part) { p.Index = 1 },
		"PGs with a mark": func(p *Part) { p.PGs = []PG{{ID: "1.a", State: "active+clean", Acting: []int{0}, Up: []int{0}}} },
	} {
		p := ok()
		mutate(&p)
		require.Error(t, p.Validate(), name)
	}
	// Without the mark an empty part is not an inventory of no PGs by accident:
	// it still has to be a complete generation of one empty part.
	p := ok()
	p.Confirm = false
	require.Error(t, p.Validate())
}

func TestPGPoolIDDirectParsing(t *testing.T) {
	valid := map[string]int64{
		"0.0":                    0,
		"1.a":                    1,
		"01.0f":                  1,
		"42.deadbeef0123456789":  42,
		"9223372036854775807.ff": 9223372036854775807,
	}
	for id, want := range valid {
		got, err := (PG{ID: id}).PoolID()
		require.NoError(t, err, id)
		assert.Equal(t, want, got, id)
	}
	invalid := []string{
		"", ".", "1", "1.", ".a", "1.A", "1.g", "-1.a", "+1.a",
		"1.a.b", "1.a\n", " 1.a", "1.a ", "abc.1", "9223372036854775808.0",
	}
	for _, id := range invalid {
		_, err := (PG{ID: id}).PoolID()
		require.Error(t, err, "expected invalid PG ID %q to fail", id)
	}
}

func TestOSDSetUnmarshalJSONEdgeCases(t *testing.T) {
	valid := map[string]OSDSet{
		"[]":                        {},
		" [ ] ":                     {},
		"[0]":                       {0},
		"[-0]":                      {0},
		"[0,1,2]":                   {0, 1, 2},
		"[-1, 0, 2147483647]":       {-1, 0, 2147483647},
		"[\t10,\n20,\r\n30 ]":       {10, 20, 30},
		"[-9223372036854775808, 0]": {-9223372036854775808, 0},
		"[9223372036854775807]":     {9223372036854775807},
	}
	for raw, want := range valid {
		var got OSDSet
		require.NoError(t, json.Unmarshal([]byte(raw), &got), raw)
		require.NotNil(t, got, "valid empty or populated array must be non-nil for %s", raw)
		assert.Equal(t, want, got, raw)
	}

	nullCases := []string{"null", " null ", "[null]", "[0, null, 2]", "[0,null]"}
	for _, raw := range nullCases {
		var got OSDSet
		err := json.Unmarshal([]byte(raw), &got)
		require.ErrorContains(t, err, "null OSD in PG membership", raw)
	}

	invalidCases := []string{
		"[01]", "[-01]", "[+1]", "[1,]", "[,1]", "[1.5]", "[1e2]", `["1"]`,
		"{}", `"[]"`, "[1]x", "[99999999999999999999999999]", "[-99999999999999999999999999]",
	}
	for _, raw := range invalidCases {
		var got OSDSet
		require.Error(t, json.Unmarshal([]byte(raw), &got), "expected invalid OSDSet %s to fail", raw)
	}
}
