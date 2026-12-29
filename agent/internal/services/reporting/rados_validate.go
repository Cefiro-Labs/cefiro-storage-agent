package reporting

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math"
	"strconv"
	"strings"
)

// nulEscape is the only way valid JSON can carry U+0000, which PostgreSQL
// refuses in jsonb and text. Matches api/pkg/resourcewire/json.go.
var nulEscape = []byte(`\u0000`)

// hasNUL reports whether a valid JSON document carries an unescaped \u0000.
func hasNUL(raw []byte) bool {
	for i := 0; ; i++ {
		j := bytes.Index(raw[i:], nulEscape)
		if j < 0 {
			return false
		}
		i += j
		backslashes := 0
		for k := i; k >= 0 && raw[k] == '\\'; k-- {
			backslashes++
		}
		if backslashes%2 == 1 {
			return true
		}
	}
}

// rawView is a non-copying JSON slice view into a syntactically validated
// source buffer. Unlike encoding/json struct decoding, walking objects with
// rawView matches object keys with exact case and zero heap allocations for
// skipped fields.
type rawView []byte

func skipJSONSpace(b []byte, i int) int {
	for i < len(b) && (b[i] == ' ' || b[i] == '\t' || b[i] == '\n' || b[i] == '\r') {
		i++
	}
	return i
}

// scanJSONString scans a valid JSON string starting at its opening quote and
// returns the index just past its closing quote plus whether any escape ran.
func scanJSONString(b []byte, i int) (int, bool) {
	escaped := false
	i++ // skip opening '"'
	for i < len(b) {
		c := b[i]
		if c == '"' {
			return i + 1, escaped
		}
		if c == '\\' {
			escaped = true
			i += 2
			continue
		}
		i++
	}
	return len(b), escaped
}

// scanJSONValue returns the index just past a valid JSON value starting at i.
func scanJSONValue(b []byte, i int) int {
	if i >= len(b) {
		return i
	}
	switch b[i] {
	case '"':
		end, _ := scanJSONString(b, i)
		return end
	case '{', '[':
		return scanJSONComposite(b, i)
	default:
		for i < len(b) {
			c := b[i]
			if c == ',' || c == '}' || c == ']' || c == ' ' || c == '\t' || c == '\n' || c == '\r' {
				break
			}
			i++
		}
		return i
	}
}

func scanJSONComposite(b []byte, i int) int {
	depth := 1
	i++
	for i < len(b) && depth > 0 {
		switch b[i] {
		case '"':
			i, _ = scanJSONString(b, i)
		case '{', '[':
			depth++
			i++
		case '}', ']':
			depth--
			i++
		default:
			i++
		}
	}
	return i
}

// walkJSONObject iterates top-level key/value pairs of a syntactically valid
// JSON object in source order, matching keys with exact case (including
// unescaping JSON string escapes in keys).
func walkJSONObject(obj []byte, visit func(key []byte, val rawView) error) error {
	i := skipJSONSpace(obj, 1)
	if i < len(obj) && obj[i] == '}' {
		return nil
	}
	for i < len(obj) {
		kEnd, escaped := scanJSONString(obj, i)
		key := obj[i+1 : kEnd-1]
		if escaped {
			var unescaped string
			if err := json.Unmarshal(obj[i:kEnd], &unescaped); err != nil {
				return err
			}
			key = []byte(unescaped)
		}
		i = skipJSONSpace(obj, kEnd)
		i = skipJSONSpace(obj, i+1) // skip ':'
		vEnd := scanJSONValue(obj, i)
		if err := visit(key, rawView(obj[i:vEnd])); err != nil {
			return err
		}
		i = skipJSONSpace(obj, vEnd)
		if i < len(obj) && obj[i] == ',' {
			i = skipJSONSpace(obj, i+1)
			continue
		}
		break
	}
	return nil
}

// walkJSONArray iterates top-level elements of a syntactically valid JSON array.
func walkJSONArray(arr []byte, visit func(elem rawView) error) error {
	i := skipJSONSpace(arr, 1)
	if i < len(arr) && arr[i] == ']' {
		return nil
	}
	for i < len(arr) {
		vEnd := scanJSONValue(arr, i)
		if err := visit(rawView(arr[i:vEnd])); err != nil {
			return err
		}
		i = skipJSONSpace(arr, vEnd)
		if i < len(arr) && arr[i] == ',' {
			i = skipJSONSpace(arr, i+1)
			continue
		}
		break
	}
	return nil
}

// validateDaemonDumpJSON validates a syntactically valid JSON object daemon
// dump directly with exact-case key matching, avoiding generic map[string]any
// decode+normalize+marshal churn while matching agentwire.ValidateDaemonDump.
func validateDaemonDumpJSON(kind string, raw []byte) error {
	switch kind {
	case "ceph_osd_dump":
		return validateOSDDumpJSON(raw)
	case "ceph_mon_dump":
		return validateMonDumpJSON(raw)
	case "ceph_mgr_dump":
		return validateMgrDumpJSON(raw)
	case "ceph_fs_dump":
		return validateFsDumpJSON(raw)
	default:
		return nil
	}
}

func validateOSDDumpJSON(raw []byte) error {
	var osdsRaw, poolsRaw rawView
	if err := walkJSONObject(raw, func(key []byte, val rawView) error {
		switch string(key) {
		case "osds":
			osdsRaw = val
		case "pools":
			poolsRaw = val
		}
		return nil
	}); err != nil {
		return err
	}
	if err := validateOSDArrayJSON(osdsRaw); err != nil {
		return err
	}
	return validatePoolArrayJSON(poolsRaw)
}

func validateOSDArrayJSON(osdsRaw rawView) error {
	b := bytes.TrimSpace(osdsRaw)
	if len(b) == 0 || b[0] != '[' {
		return nil
	}
	seen := make(map[int]bool)
	return walkJSONArray(b, func(elem rawView) error {
		return validateOSDEntryJSON(elem, seen)
	})
}

func validateOSDEntryJSON(elem rawView, seen map[int]bool) error {
	trimmed := bytes.TrimSpace(elem)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return fmt.Errorf("invalid OSD entry")
	}
	var osdVal, upVal, inVal, stateVal rawView
	if err := walkJSONObject(trimmed, func(key []byte, val rawView) error {
		switch string(key) {
		case "osd":
			osdVal = val
		case "up":
			upVal = val
		case "in":
			inVal = val
		case "state":
			stateVal = val
		}
		return nil
	}); err != nil {
		return fmt.Errorf("invalid OSD entry")
	}
	id, ok := parseNonNegInt32Raw(osdVal)
	if !ok {
		return fmt.Errorf("invalid OSD id")
	}
	if seen[id] {
		return fmt.Errorf("duplicate daemon in osd_dump: osd.%d", id)
	}
	seen[id] = true
	if err := validateOSDFlagRaw(upVal, stateVal, "up", "down"); err != nil {
		return err
	}
	return validateOSDFlagRaw(inVal, stateVal, "in", "out")
}

func validatePoolArrayJSON(poolsRaw rawView) error {
	b := bytes.TrimSpace(poolsRaw)
	if len(b) == 0 || b[0] != '[' {
		return nil
	}
	return walkJSONArray(b, func(elem rawView) error {
		trimmed := bytes.TrimSpace(elem)
		if len(trimmed) == 0 || trimmed[0] != '{' {
			return fmt.Errorf("invalid pool entry")
		}
		var poolVal rawView
		if err := walkJSONObject(trimmed, func(key []byte, val rawView) error {
			if string(key) == "pool" {
				poolVal = val
			}
			return nil
		}); err != nil {
			return fmt.Errorf("invalid pool entry")
		}
		if _, ok := parseNonNegInt32Raw(poolVal); !ok {
			return fmt.Errorf("invalid pool id")
		}
		return nil
	})
}

func validateOSDFlagRaw(flag, stateRaw rawView, key, opposite string) error {
	if len(flag) > 0 {
		if len(flag) == 1 && (flag[0] == '0' || flag[0] == '1') {
			return nil
		}
		v, ok := parseFloat64Raw(flag)
		if !ok || (v != 0 && v != 1) {
			return fmt.Errorf("OSD requires up/in flags of 0 or 1")
		}
		return nil
	}
	trimmed := bytes.TrimSpace(stateRaw)
	if len(trimmed) > 0 && trimmed[0] == '[' {
		var positive, negative bool
		_ = walkJSONArray(trimmed, func(item rawView) error {
			state, ok := parseStringRaw(item)
			if !ok {
				return nil
			}
			positive = positive || strings.EqualFold(state, key)
			negative = negative || strings.EqualFold(state, opposite)
			return nil
		})
		if positive != negative {
			return nil
		}
	}
	return fmt.Errorf("OSD requires up/in flags or explicit state")
}

func validateMonDumpJSON(raw []byte) error {
	var monsRaw, quorumRaw rawView
	if err := walkJSONObject(raw, func(key []byte, val rawView) error {
		switch string(key) {
		case "mons":
			monsRaw = val
		case "quorum":
			quorumRaw = val
		}
		return nil
	}); err != nil {
		return err
	}
	monsBytes := bytes.TrimSpace(monsRaw)
	if len(monsBytes) == 0 || monsBytes[0] != '[' {
		return fmt.Errorf("mon_dump requires mons array")
	}
	names := make(map[string]bool)
	ranks := make(map[int]bool)
	idx := 0
	if err := walkJSONArray(monsBytes, func(elem rawView) error {
		err := validateMonEntryJSON(elem, idx, names, ranks)
		idx++
		return err
	}); err != nil {
		return err
	}
	return validateMonQuorumJSON(bytes.TrimSpace(quorumRaw), ranks)
}

func validateMonEntryJSON(elem rawView, idx int, names map[string]bool, ranks map[int]bool) error {
	trimmed := bytes.TrimSpace(elem)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return fmt.Errorf("mons[%d] must be an object", idx)
	}
	var nameVal, rankVal rawView
	if err := walkJSONObject(trimmed, func(key []byte, val rawView) error {
		switch string(key) {
		case "name":
			nameVal = val
		case "rank":
			rankVal = val
		}
		return nil
	}); err != nil {
		return fmt.Errorf("mons[%d] must be an object", idx)
	}
	if err := recordDaemonName(nameVal, "mons", idx, names); err != nil {
		return err
	}
	rank, ok := parseNonNegInt32Raw(rankVal)
	if !ok {
		return fmt.Errorf("monitor rank must be a nonnegative integer")
	}
	if ranks[rank] {
		return fmt.Errorf("duplicate monitor rank %d", rank)
	}
	ranks[rank] = true
	return nil
}

func validateMonQuorumJSON(quorumRaw []byte, ranks map[int]bool) error {
	quorumRaw = bytes.TrimSpace(quorumRaw)
	if len(quorumRaw) == 0 || quorumRaw[0] != '[' {
		return fmt.Errorf("mon_dump requires quorum array")
	}
	inQuorum := make(map[int]bool)
	return walkJSONArray(quorumRaw, func(item rawView) error {
		rank, ok := parseNonNegInt32Raw(item)
		if !ok {
			return fmt.Errorf("monitor rank must be a nonnegative integer")
		}
		if !ranks[rank] || inQuorum[rank] {
			return fmt.Errorf("invalid quorum rank %d", rank)
		}
		inQuorum[rank] = true
		return nil
	})
}

func validateMgrDumpJSON(raw []byte) error {
	var activeRaw, availRaw, standbysRaw rawView
	if err := walkJSONObject(raw, func(key []byte, val rawView) error {
		switch string(key) {
		case "active_name":
			activeRaw = val
		case "available":
			availRaw = val
		case "standbys":
			standbysRaw = val
		}
		return nil
	}); err != nil {
		return err
	}
	active, ok := parseStringRaw(activeRaw)
	if !ok {
		return fmt.Errorf("mgr_dump requires active_name")
	}
	if !isBoolRaw(availRaw) {
		return fmt.Errorf("mgr_dump requires available boolean")
	}
	standbysBytes := bytes.TrimSpace(standbysRaw)
	if len(standbysBytes) == 0 || standbysBytes[0] != '[' {
		return fmt.Errorf("mgr_dump requires standbys array")
	}
	seen := map[string]bool{}
	if active != "" {
		seen[active] = true
	}
	idx := 0
	return walkJSONArray(standbysBytes, func(elem rawView) error {
		err := validateMgrStandbyJSON(elem, idx, seen)
		idx++
		return err
	})
}

func validateMgrStandbyJSON(elem rawView, idx int, seen map[string]bool) error {
	trimmed := bytes.TrimSpace(elem)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return fmt.Errorf("standbys[%d] must be an object", idx)
	}
	var nameVal, availVal rawView
	if err := walkJSONObject(trimmed, func(key []byte, val rawView) error {
		switch string(key) {
		case "name":
			nameVal = val
		case "available":
			availVal = val
		}
		return nil
	}); err != nil {
		return fmt.Errorf("standbys[%d] must be an object", idx)
	}
	if err := recordDaemonName(nameVal, "standbys", idx, seen); err != nil {
		return err
	}
	if len(availVal) > 0 && !isBoolRaw(availVal) {
		return fmt.Errorf("standby available must be boolean")
	}
	return nil
}

func validateFsDumpJSON(raw []byte) error {
	var fsRaw, standbysRaw rawView
	if err := walkJSONObject(raw, func(key []byte, val rawView) error {
		switch string(key) {
		case "filesystems":
			fsRaw = val
		case "standbys":
			standbysRaw = val
		}
		return nil
	}); err != nil {
		return err
	}
	fsBytes := bytes.TrimSpace(fsRaw)
	if len(fsBytes) == 0 || fsBytes[0] != '[' {
		return fmt.Errorf("fs_dump requires a filesystems array")
	}
	seen := make(map[string]bool)
	idx := 0
	if err := walkJSONArray(fsBytes, func(item rawView) error {
		err := validateFsEntryJSON(item, idx, seen)
		idx++
		return err
	}); err != nil {
		return err
	}
	if len(standbysRaw) == 0 {
		return nil
	}
	standbysBytes := bytes.TrimSpace(standbysRaw)
	if len(standbysBytes) == 0 || standbysBytes[0] != '[' {
		return fmt.Errorf("standbys must be an array")
	}
	sIdx := 0
	return walkJSONArray(standbysBytes, func(item rawView) error {
		err := validateNamedObjectJSON(item, "standbys", sIdx, seen)
		sIdx++
		return err
	})
}

func validateFsEntryJSON(item rawView, idx int, seen map[string]bool) error {
	trimmed := bytes.TrimSpace(item)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return fmt.Errorf("filesystems[%d] must be an object", idx)
	}
	var mdsRaw rawView
	if err := walkJSONObject(trimmed, func(key []byte, val rawView) error {
		if string(key) == "mdsmap" {
			mdsRaw = val
		}
		return nil
	}); err != nil {
		return fmt.Errorf("filesystems[%d] must be an object", idx)
	}
	mdsBytes := bytes.TrimSpace(mdsRaw)
	if len(mdsBytes) == 0 || mdsBytes[0] != '{' {
		return fmt.Errorf("filesystems[%d] requires mdsmap", idx)
	}
	var infoRaw rawView
	if err := walkJSONObject(mdsBytes, func(key []byte, val rawView) error {
		if string(key) == "info" {
			infoRaw = val
		}
		return nil
	}); err != nil {
		return fmt.Errorf("filesystems[%d] requires mdsmap", idx)
	}
	infoBytes := bytes.TrimSpace(infoRaw)
	if len(infoBytes) == 0 || infoBytes[0] != '{' {
		return fmt.Errorf("filesystems[%d].mdsmap requires info object", idx)
	}
	// Collapse duplicate keys inside info the same way json.Unmarshal into a map does.
	byKey := make(map[string]rawView)
	if err := walkJSONObject(infoBytes, func(key []byte, val rawView) error {
		byKey[string(key)] = val
		return nil
	}); err != nil {
		return fmt.Errorf("filesystems[%d].mdsmap requires info object", idx)
	}
	aIdx := 0
	for _, daemon := range byKey {
		if err := validateNamedObjectJSON(daemon, "active", aIdx, seen); err != nil {
			return err
		}
		aIdx++
	}
	return nil
}

func validateNamedObjectJSON(row rawView, field string, idx int, seen map[string]bool) error {
	trimmed := bytes.TrimSpace(row)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return fmt.Errorf("%s[%d] must be an object", field, idx)
	}
	var nameVal rawView
	if err := walkJSONObject(trimmed, func(key []byte, val rawView) error {
		if string(key) == "name" {
			nameVal = val
		}
		return nil
	}); err != nil {
		return fmt.Errorf("%s[%d] must be an object", field, idx)
	}
	return recordDaemonName(nameVal, field, idx, seen)
}

func recordDaemonName(raw rawView, field string, idx int, seen map[string]bool) error {
	name, ok := parseStringRaw(raw)
	if !ok || strings.TrimSpace(name) == "" {
		return fmt.Errorf("%s[%d] requires a daemon name", field, idx)
	}
	if seen[name] {
		return fmt.Errorf("duplicate daemon in %s: %s", field, name)
	}
	seen[name] = true
	return nil
}

func parseStringRaw(raw rawView) (string, bool) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || trimmed[0] != '"' {
		return "", false
	}
	var s string
	if json.Unmarshal(trimmed, &s) != nil {
		return "", false
	}
	return s, true
}

func isBoolRaw(raw rawView) bool {
	trimmed := bytes.TrimSpace(raw)
	return bytes.Equal(trimmed, []byte("true")) || bytes.Equal(trimmed, []byte("false"))
}

func parseFloat64Raw(raw rawView) (float64, bool) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return 0, false
	}
	c := trimmed[0]
	if (c < '0' || c > '9') && c != '-' {
		return 0, false
	}
	v, err := strconv.ParseFloat(string(trimmed), 64)
	if err != nil || math.IsNaN(v) || math.IsInf(v, 0) {
		return 0, false
	}
	return v, true
}

func parseNonNegInt32Raw(raw rawView) (int, bool) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return 0, false
	}
	if n, ok := parsePlainUint31(trimmed); ok {
		return n, true
	}
	v, ok := parseFloat64Raw(trimmed)
	if !ok || v < 0 || v > math.MaxInt32 || math.Trunc(v) != v {
		return 0, false
	}
	return int(v), true
}

func parsePlainUint31(b []byte) (int, bool) {
	if len(b) == 0 || len(b) > 10 {
		return 0, false
	}
	if len(b) > 1 && b[0] == '0' {
		return 0, false
	}
	var n int64
	for _, c := range b {
		if c < '0' || c > '9' {
			return 0, false
		}
		n = n*10 + int64(c-'0')
		if n > math.MaxInt32 {
			return 0, false
		}
	}
	return int(n), true
}
