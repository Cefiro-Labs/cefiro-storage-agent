// Package resourcewire preserves JSON integer precision alongside legacy Struct data.
package resourcewire

import (
	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"bytes"
	"encoding/json"
	"fmt"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/types/known/structpb"
	"io"
	"math"
	"sort"
	"strings"
	"unicode/utf8"
)

// nulEscape is the only way JSON can carry U+0000, which PostgreSQL stores
// neither in jsonb nor in text.
var nulEscape = []byte(`\u0000`)

// hasNUL reports whether a valid JSON document carries U+0000: an escape
// \u0000 whose backslash is not itself escaped (`\\u0000` is a backslash
// and five characters).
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

// Decode keeps integers outside binary64's safe range as json.Number, while
// preserving legacy float64 semantics for small numeric fields and ratios.
// Every U+0000 in a key or string becomes U+FFFD.
func Decode(raw []byte) (map[string]interface{}, error) {
	value, err := decodeExact(raw)
	if err != nil {
		return nil, err
	}
	value = normalize(value, false)
	if m, ok := value.(map[string]interface{}); ok {
		return m, nil
	}
	if a, ok := value.([]interface{}); ok {
		return map[string]interface{}{"items": a}, nil
	}
	return map[string]interface{}{"value": value}, nil
}

// decodeExact decodes one JSON value with every number as json.Number and
// U+0000 already replaced.
func decodeExact(raw []byte) (interface{}, error) {
	d := json.NewDecoder(bytes.NewReader(raw))
	d.UseNumber()
	var value interface{}
	if err := d.Decode(&value); err != nil {
		return nil, err
	}
	var extra interface{}
	if err := d.Decode(&extra); err != io.EOF {
		return nil, fmt.Errorf("trailing JSON data")
	}
	if hasNUL(raw) {
		value = replaceNUL(value)
	}
	return value, nil
}

// replaceNUL replaces U+0000 with U+FFFD in every key and string of a decoded
// document (docs/specs/agent-kinds-and-outbox.md, criterion 39). A key that
// becomes equal to another key of its object never replaces it: a key without
// U+0000 keeps its value, and among keys that had one the first in byte order
// wins, so the result does not depend on map iteration.
func replaceNUL(v interface{}) interface{} {
	switch x := v.(type) {
	case string:
		return strings.ReplaceAll(x, "\x00", "\uFFFD")
	case map[string]interface{}:
		var keys []string
		for k, val := range x {
			x[k] = replaceNUL(val)
			if strings.IndexByte(k, 0) >= 0 {
				keys = append(keys, k)
			}
		}
		sort.Strings(keys)
		for _, k := range keys {
			val := x[k]
			delete(x, k)
			clean := strings.ReplaceAll(k, "\x00", "\uFFFD")
			if _, taken := x[clean]; !taken {
				x[clean] = val
			}
		}
	case []interface{}:
		for i, val := range x {
			x[i] = replaceNUL(val)
		}
	}
	return v
}

// withoutNUL is raw with U+0000 replaced; the very bytes when it has none.
func withoutNUL(raw []byte) ([]byte, error) {
	if !hasNUL(raw) {
		return raw, nil
	}
	value, err := decodeExact(raw)
	if err != nil {
		return nil, err
	}
	return json.Marshal(value)
}

func normalize(v interface{}, legacy bool) interface{} {
	switch x := v.(type) {
	case json.Number:
		f, err := x.Float64()
		// The boundary itself is retained: 9007199254740993 rounds down to 2^53.
		if err != nil || math.Abs(f) >= 1<<53 {
			if legacy {
				return x.String()
			}
			return x
		}
		return f
	case map[string]interface{}:
		for k, val := range x {
			x[k] = normalize(val, legacy)
		}
	case []interface{}:
		for i, val := range x {
			x[i] = normalize(val, legacy)
		}
	}
	return v
}

// RawJSONOnlyCapability is the report-v2 capability an API advertises when
// every one of its readers takes a resource from raw_json alone. Only then
// may an agent omit the legacy Struct (ResourceChange.data), which doubles
// the bytes, CPU and heap of every report
// (docs/specs/agent-kinds-and-outbox.md, criteria 32-35).
const RawJSONOnlyCapability = "raw-json-only-v1"

// Encode supplies both an exact JSON document and a legacy Struct. Unsafe
// numbers use decimal strings in the legacy projection, never rounded integers.
func Encode(raw []byte) (*structpb.Struct, []byte, error) {
	m, exact, err := encodeExact(raw)
	if err != nil {
		return nil, nil, err
	}
	st, err := structpb.NewStruct(normalize(m, true).(map[string]interface{}))
	return st, exact, err
}

// EncodeExact is Encode without the legacy Struct, for an API that
// negotiated RawJSONOnlyCapability. The exact document is the same bytes.
func EncodeExact(raw []byte) ([]byte, error) {
	_, exact, err := encodeExact(raw)
	return exact, err
}

// EncodeValue is Encode (withStruct) or EncodeExact of v's JSON that
// marshals v once. A document made only of the Go types JSON decodes to (the
// maps, slices, strings, float64 and integers of an unstructured object, or
// nil and bool), with valid UTF-8 and no U+0000, marshals to the very bytes
// EncodeExact returns for them: keys sorted, every number in its shortest
// form, nothing to replace. Those bytes are then its raw_json as they are,
// and v is decoded again only to build the Struct, when withStruct asks for
// it (the API did not negotiate RawJSONOnlyCapability). Any other v (a
// json.Number, a struct, a typed map or slice, a string to repair) goes
// through EncodeExact, as do documents nested deeper than exactDepth.
func EncodeValue(v interface{}, withStruct bool) (*structpb.Struct, []byte, error) {
	raw, err := json.Marshal(v)
	if err != nil {
		return nil, nil, err
	}
	if m, ok := v.(map[string]interface{}); !ok || m == nil || !exactValue(m, 0) {
		if withStruct {
			return Encode(raw)
		}
		exact, err := EncodeExact(raw)
		return nil, exact, err
	}
	if !withStruct {
		return nil, raw, nil
	}
	m, err := Decode(raw)
	if err != nil {
		return nil, nil, err
	}
	st, err := structpb.NewStruct(normalize(m, true).(map[string]interface{}))
	return st, raw, err
}

// exactDepth bounds the nesting EncodeValue walks; a deeper document goes
// through EncodeExact, whose decoder sets the limit.
const exactDepth = 1000

// exactValue reports whether v marshals to a fixed point of EncodeExact
// (EncodeValue).
func exactValue(v interface{}, depth int) bool {
	switch x := v.(type) {
	case nil, bool, float64, int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64:
		return true
	case string:
		return exactString(x)
	case map[string]interface{}:
		if depth >= exactDepth {
			return false
		}
		for k, val := range x {
			if !exactString(k) || !exactValue(val, depth+1) {
				return false
			}
		}
		return true
	case []interface{}:
		if depth >= exactDepth {
			return false
		}
		for _, val := range x {
			if !exactValue(val, depth+1) {
				return false
			}
		}
		return true
	}
	return false
}

// exactString reports whether s marshals and decodes back to itself: valid
// UTF-8 (json.Marshal replaces invalid bytes) without U+0000 (EncodeExact
// replaces it).
func exactString(s string) bool {
	return utf8.ValidString(s) && strings.IndexByte(s, 0) < 0
}

func encodeExact(raw []byte) (map[string]interface{}, []byte, error) {
	if len(raw) == 0 {
		raw = []byte("{}")
	}
	m, err := Decode(raw)
	if err != nil {
		return nil, nil, err
	}
	exact, err := json.Marshal(m)
	if err != nil {
		return nil, nil, err
	}
	return m, exact, nil
}

// RestoreStruct gives a raw_json-only change its legacy Struct back, as
// Encode would have built it, for a peer that did not negotiate
// RawJSONOnlyCapability. A change that has a Struct, or no raw_json, is left
// as it is.
func RestoreStruct(change *v1.ResourceChange) error {
	if change == nil || change.Data != nil || len(change.RawJson) == 0 {
		return nil
	}
	st, _, err := Encode(change.RawJson)
	if err != nil {
		return err
	}
	change.Data = st
	return nil
}
func Data(change *v1.ResourceChange) map[string]interface{} {
	if len(change.GetRawJson()) > 0 {
		// ReportChanges validates exact data before dispatch. Invalid data must
		// never silently fall back to a potentially different legacy projection.
		m, err := Decode(change.RawJson)
		if err == nil {
			return m
		}
		return nil
	}
	return replaceNUL(change.GetData().AsMap()).(map[string]interface{})
}

// Validate refuses exactly the documents Decode refuses, without building the
// document: a valid one, almost every one, is only scanned.
func Validate(raw []byte) error {
	if json.Valid(raw) {
		return nil
	}
	_, err := Decode(raw)
	return err
}

func JSON(change *v1.ResourceChange) ([]byte, error) {
	if len(change.GetRawJson()) > 0 {
		if err := Validate(change.RawJson); err != nil {
			return nil, err
		}
		return withoutNUL(change.RawJson)
	}
	if change.GetData() == nil {
		return []byte("{}"), nil
	}
	raw, err := protojson.Marshal(change.Data)
	if err != nil {
		return nil, err
	}
	return withoutNUL(raw)
}

// Unmarshal supports the generic map/array shapes used for granular discovery,
// preserving exact numbers before those maps are projected into DTOs.
func Unmarshal(raw []byte, target interface{}) error {
	d := json.NewDecoder(bytes.NewReader(raw))
	d.UseNumber()
	if err := d.Decode(target); err != nil {
		return err
	}
	var extra interface{}
	if err := d.Decode(&extra); err != io.EOF {
		return fmt.Errorf("trailing JSON data")
	}
	switch p := target.(type) {
	case *map[string]interface{}:
		normalize(*p, false)
	case *[]interface{}:
		normalize(*p, false)
	case *[]map[string]interface{}:
		for _, m := range *p {
			normalize(m, false)
		}
	}
	return nil
}
