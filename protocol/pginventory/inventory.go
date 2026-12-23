// Package pginventory is the bounded wire contract for complete PG observations.
package pginventory

import (
	"bytes"
	"encoding/json"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
)

// ConfirmCapability is the report-v2 capability an API advertises when it takes
// a Part with Confirm set. An agent sends no confirmation to an API that did not
// advertise it: an older API fails the part's validation and marks the batch
// that carried it failed (docs/specs/ceph-connection-and-collection.md,
// criterion 17).
const ConfirmCapability = "pg-inventory-confirm-v1"

const PartSize = 500
const MaxPGs = 1000000

var pgID = regexp.MustCompile(`^([0-9]+)\.[0-9a-f]+$`)

type PG struct {
	ID      string `json:"pgid"`
	State   string `json:"state"`
	Acting  OSDSet `json:"acting"`
	Up      OSDSet `json:"up"`
	Primary *int   `json:"acting_primary,omitempty"`
}

// OSDSet decodes integer OSD IDs without interpreting a null member as osd.0.
type OSDSet []int

func (s *OSDSet) UnmarshalJSON(data []byte) error {
	// An integer array cannot contain the token "null" anywhere. Check the
	// bytes directly to avoid allocating a temporary pointer per replica.
	if bytes.Contains(data, []byte("null")) {
		return fmt.Errorf("null OSD in PG membership")
	}
	return json.Unmarshal(data, (*[]int)(s))
}

func (p PG) PoolID() (int64, error) {
	m := pgID.FindStringSubmatch(p.ID)
	if m == nil {
		return 0, fmt.Errorf("invalid PG ID")
	}
	return strconv.ParseInt(m[1], 10, 64)
}

type Part struct {
	Generation  string    `json:"generation"`
	FSID        string    `json:"fsid"`
	CollectedAt time.Time `json:"collected_at"`
	Index       int       `json:"index"`
	Parts       int       `json:"parts"`
	Total       int       `json:"total"`
	PGs         []PG      `json:"pgs"`
	// Confirm marks a part that carries no PGs: the sender read the inventory
	// of Generation again and it still stands as of CollectedAt.
	Confirm bool `json:"confirm,omitempty"`
}

func (p Part) Validate() error {
	if p.Confirm {
		return p.validateConfirm()
	}
	if _, err := uuid.Parse(p.Generation); err != nil {
		return fmt.Errorf("invalid generation")
	}
	if _, err := uuid.Parse(p.FSID); err != nil {
		return fmt.Errorf("invalid Ceph FSID")
	}
	if p.CollectedAt.IsZero() || p.Total < 0 || p.Total > MaxPGs || p.Parts != max(1, (p.Total+PartSize-1)/PartSize) || p.Index < 0 || p.Index >= p.Parts {
		return fmt.Errorf("invalid PG generation bounds")
	}
	expected := min(PartSize, p.Total-p.Index*PartSize)
	if len(p.PGs) != expected {
		return fmt.Errorf("incomplete PG part")
	}
	seen := map[string]bool{}
	for _, pg := range p.PGs {
		if _, err := pg.PoolID(); err != nil {
			return err
		}
		if seen[pg.ID] || pg.State == "" || len(pg.State) > 512 || len(pg.Acting) > 64 || len(pg.Up) > 64 || pg.Acting == nil || pg.Up == nil {
			return fmt.Errorf("invalid or duplicate PG")
		}
		seen[pg.ID] = true
	}
	return nil
}

func (p Part) validateConfirm() error {
	if _, err := uuid.Parse(p.Generation); err != nil {
		return fmt.Errorf("invalid generation")
	}
	if _, err := uuid.Parse(p.FSID); err != nil {
		return fmt.Errorf("invalid Ceph FSID")
	}
	if p.CollectedAt.IsZero() || p.Index != 0 || p.Parts != 0 || p.Total != 0 || len(p.PGs) != 0 {
		return fmt.Errorf("invalid PG generation confirmation")
	}
	return nil
}

// Severity matches exact Ceph state tokens: inactive must not match active.
// A reported PG state without the exact "active" token does not serve I/O and
// is critical (including "unknown", "creating", "activating", "peered", etc.),
// as are active states carrying critical damage or availability tokens.
func Severity(state string) string {
	tokens := map[string]bool{}
	for _, s := range strings.Split(state, "+") {
		if s != "" {
			tokens[s] = true
		}
	}
	if !tokens["active"] {
		return "critical"
	}
	for _, s := range []string{"incomplete", "inconsistent", "stale", "down", "peering", "inactive", "recovery_unfound", "backfill_unfound", "unknown", "failed_repair", "snaptrim_error"} {
		if tokens[s] {
			return "critical"
		}
	}
	for _, s := range []string{"degraded", "undersized", "recovering", "recovery_wait", "backfilling", "backfill_wait", "backfill_toofull", "recovery_toofull", "remapped"} {
		if tokens[s] {
			return "warning"
		}
	}
	if tokens["clean"] {
		return "healthy"
	}
	return "unknown"
}
