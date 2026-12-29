// Package reporting provides RADOS ChangeSet building functions.
package reporting

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strconv"
	"unicode/utf8"

	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/agentwire"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/resourcewire"

	"google.golang.org/protobuf/types/known/timestamppb"

	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
)

// radosChangeSet is a RADOS set: upserts only. The collector never adds or
// deletes a RADOS resource (its resource table is a fixed literal), so every
// change travels as UPDATED in the Updated list; the ADDED value stays
// reserved on the wire (docs/specs/agent-kinds-and-outbox.md, criterion 48).
func radosChangeSet(changes []*v1.ResourceChange, meta *v1.ChangeMetadata) *v1.ChangeSet {
	return &v1.ChangeSet{Updated: changes, Metadata: meta}
}

// singleStruct builds a one-resource ChangeSet from a payload emitted verbatim:
// one cluster-scoped change (no name) of the resource's kind, versioned by the
// collector's digest, wrapped via radosChangeSet. A daemon dump is the dump
// alone, with no change per daemon: the API's dump processors write the
// daemon rows from it (docs/specs/agent-kinds-and-outbox.md, criteria 6 and
// 47). It is sent only when agentwire.ValidateDaemonDump, the validator those
// processors read it with, accepts the very document sent, so the agent never
// sends a dump the API refuses (criterion 46).
func (c *Converters) singleStruct(ch CephResourceChange, spec agentwire.RadosResource, payload []byte, meta *v1.ChangeMetadata) (*v1.ChangeSet, error) {
	if !c.withStruct() {
		if cs, handled, err := singleStructRaw(ch, spec, payload, meta); handled {
			return cs, err
		}
	}
	rc, err := c.change(spec.Kind, ch.Namespace, "", ch.Digest, payload)
	if err != nil {
		return nil, fmt.Errorf("invalid JSON for %s: %w", ch.Resource, err)
	}
	if spec.Shape == agentwire.RadosDaemonDump {
		dump, err := resourcewire.Decode(rc.RawJson)
		if err == nil {
			err = agentwire.ValidateDaemonDump(spec.Kind, dump)
		}
		if err != nil {
			return nil, fmt.Errorf("invalid %s observation: %w", ch.Resource, err)
		}
	}
	return radosChangeSet([]*v1.ResourceChange{rc}, meta), nil
}

// singleStructRaw handles clean raw-JSON-only RADOS objects without decoding
// into map[string]any and re-marshaling; non-object payloads, invalid UTF-8,
// or payloads with U+0000 return handled=false so singleStruct uses the full
// fallback path.
func singleStructRaw(ch CephResourceChange, spec agentwire.RadosResource, payload []byte, meta *v1.ChangeMetadata) (*v1.ChangeSet, bool, error) {
	raw := payload
	if len(raw) == 0 {
		raw = []byte("{}")
	}
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || trimmed[0] != '{' || hasNUL(trimmed) || !utf8.Valid(trimmed) {
		return nil, false, nil
	}
	if !json.Valid(trimmed) {
		return nil, false, nil
	}
	if spec.Shape == agentwire.RadosDaemonDump {
		if err := validateDaemonDumpJSON(spec.Kind, trimmed); err != nil {
			return nil, true, fmt.Errorf("invalid %s observation: %w", ch.Resource, err)
		}
	}
	rc := wireChange(spec.Kind, ch.Namespace, "", agentwire.ChangeUpdated, ch.Digest, nil, trimmed)
	return radosChangeSet([]*v1.ResourceChange{rc}, meta), true, nil
}

// BuildChangeSetFromRadosChange builds a proto ChangeSet from a RADOS collector change
func (c *Converters) BuildChangeSetFromRadosChange(ch CephResourceChange) (*v1.ChangeSet, error) {
	// Helper function to create the set's metadata. A RADOS set carries no
	// batch marker or sequence (IsFinalBatch false, SequenceNum 0): only the
	// Kubernetes full-scan trailer completes a cleanup cycle on the API.
	// The agentwire.ScanRADOSPrefix marks these sets as outside the K8s discovery
	// cycle (the API only logs ScanType; the send path uses the prefix to know a
	// dropped RADOS set never invalidates the cycle's completion signal).
	// Queue delay must not make an old observation look freshly collected.
	observedAt := timestamppb.Now()
	if !ch.CollectedAt.IsZero() {
		observedAt = timestamppb.New(ch.CollectedAt)
	}
	createMetadata := func(totalChanges int32) *v1.ChangeMetadata {
		scanType := ch.ScanType
		if scanType == "" {
			scanType = agentwire.ScanFull
		}
		return &v1.ChangeMetadata{
			ScanType:     agentwire.ScanRADOSPrefix + scanType,
			ScanTime:     observedAt,
			TotalChanges: totalChanges,
			MessageId:    ch.MessageID,
		}
	}

	// No DELETED branch: the collector never emits one (its resource table is a
	// fixed literal, so a key can never disappear — see auto_collector.go), and
	// the branch that used to live here built the deletion with Name:"", which
	// matches no row on the API side anyway. Stale RADOS rows are reclaimed by
	// the API's own cleanup sweep.

	// The collector's resource table (agentwire) says how each resource
	// reaches the wire.
	spec, ok := agentwire.LookupRadosResource(ch.Resource)
	if !ok {
		return nil, fmt.Errorf("unsupported resource type: %s", ch.Resource)
	}
	switch spec.Shape {
	case agentwire.RadosVerbatim, agentwire.RadosDaemonDump:
		// Single Ceph dump emitted verbatim under its kind. snapshot_inventory
		// is already an object ({"snapshots":[...]}), so it needs no wrapping.
		return c.singleStruct(ch, spec, ch.Payload, createMetadata(1))
	case agentwire.RadosWrapped:
		// The command returns a bare JSON array; structpb needs an object, so
		// wrap the array under the table's key. The API merges each entry into
		// its CephRadosPool (by pool name) or CephOsd (by backing daemon).
		wrapped := append(append([]byte(`{"`+spec.WrapKey+`":`), ch.Payload...), '}')
		return c.singleStruct(ch, spec, wrapped, createMetadata(1))
	case agentwire.RadosPerPool:
		// Split the payload (array of pools) into individual per-pool changes.
		changes, err := c.buildRadosPoolChanges(spec.Kind, ch.Namespace, ch.Payload)
		if err != nil {
			return nil, fmt.Errorf("invalid JSON for %s: %w", ch.Resource, err)
		}
		// Never emit a zero-change set. It carries nothing, and an empty set
		// looks like a trailer: the API takes only an empty ScanType "full" set
		// for one (scan-cycle criterion 1), but an older API took an empty set
		// for a completion signal and cleaned inventory with it.
		if len(changes) == 0 {
			return nil, nil
		}
		return radosChangeSet(changes, createMetadata(int32(len(changes)))), nil
	case agentwire.RadosComponentMetadata:
		// Component metadata: parse array and create individual changes per component.
		changes, err := c.buildComponentMetadataChanges(ch.Resource, ch.Namespace, ch.Payload)
		if err != nil {
			return nil, fmt.Errorf("invalid JSON for %s: %w", ch.Resource, err)
		}
		// A cluster without CephFS yields mds_metadata=[] every scan: an empty
		// set, which is never emitted (see the per-pool case above).
		if len(changes) == 0 {
			return nil, nil
		}
		return radosChangeSet(changes, createMetadata(int32(len(changes)))), nil
	default:
		return nil, fmt.Errorf("unsupported resource type: %s", ch.Resource)
	}
}

// componentIdentity is the name a metadata entry is stored under, or "" when
// the entry has none. An OSD is named by an integer id that is present and not
// negative (a null or text id is not an identity, and the API refuses the whole
// batch over one); the other daemons by a non-empty name.
func componentIdentity(field string, v any) string {
	if v == nil {
		return ""
	}
	if field == "id" {
		raw, err := json.Marshal(v)
		if err != nil {
			return ""
		}
		n, err := strconv.ParseUint(string(raw), 10, 31)
		if err != nil {
			return ""
		}
		return strconv.FormatUint(n, 10)
	}
	name, _ := v.(string)
	return name
}

// buildComponentMetadataChanges builds one change per component (mon, mgr,
// osd, mds) under the table's fan-out kind, named by its IDField.
func (c *Converters) buildComponentMetadataChanges(resource, namespace string, payload []byte) ([]*v1.ResourceChange, error) {
	spec, ok := agentwire.LookupRadosResource(resource)
	if !ok || spec.Shape != agentwire.RadosComponentMetadata {
		return nil, fmt.Errorf("unknown metadata resource: %s", resource)
	}
	kind, nameField := spec.FanoutKinds[0], spec.IDField
	// Keep identity, canonical bytes and resource version identical across
	// negotiations. c.change omits the Struct for raw-only peers.
	var metadataArray []map[string]interface{}
	if err := resourcewire.Unmarshal(payload, &metadataArray); err != nil {
		return nil, fmt.Errorf("failed to unmarshal metadata array: %w", err)
	}
	changes := make([]*v1.ResourceChange, 0, len(metadataArray))
	for _, metadata := range metadataArray {
		componentName := componentIdentity(nameField, metadata[nameField])
		if componentName == "" {
			c.logger.Warn("skipping metadata entry without a valid name or id", "resource", resource)
			continue
		}

		contentBytes, err := json.Marshal(metadata)
		if err != nil {
			c.logger.Warn("failed to marshal metadata", "resource", resource, "name", componentName, "error", err)
			continue
		}
		rc, err := c.change(kind, namespace, componentName, digestJSON(contentBytes), contentBytes)
		if err != nil {
			c.logger.Warn("failed to convert metadata to struct", "resource", resource, "name", componentName, "error", err)
			continue
		}
		changes = append(changes, rc)
	}
	return changes, nil
}
