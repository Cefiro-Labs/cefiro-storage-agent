package reporting

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"slices"
	"testing"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/discover/core"
	v1 "github.com/Cefiro-Labs/cefiro-storage-agent/protocol/api/v1"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/changewire"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/pginventory"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/resourcewire"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

// Raw-json-only resources (docs/specs/agent-kinds-and-outbox.md, criteria
// 34-35): the agent omits the legacy Struct only when the API negotiated it.

func rawOnlyConverters(rawOnly bool) *Converters {
	c := testConverters()
	c.rawJSONOnly = func() bool { return rawOnly }
	return c
}

func podDocument(i int) map[string]interface{} {
	var doc map[string]interface{}
	raw := fmt.Sprintf(`{"apiVersion":"v1","kind":"Pod","metadata":{"name":"rook-ceph-osd-%d","namespace":"rook-ceph","uid":"5d0c6c8e-3f0e-4b8e-9f43-%012d",
		"resourceVersion":"%d","labels":{"app":"rook-ceph-osd","ceph-osd-id":"%d","rook_cluster":"rook-ceph","topology-location-host":"node-%d"},
		"annotations":{"cefiro.io/observed":"true"}},"spec":{"nodeName":"node-%d","containers":[{"name":"osd","image":"quay.io/ceph/ceph:v19.2.1",
		"resources":{"limits":{"memory":"4Gi"},"requests":{"cpu":"500m","memory":"2Gi"}},"ports":[{"containerPort":6800},{"containerPort":6801}]}]},
		"status":{"phase":"Running","podIP":"10.42.0.%d","conditions":[{"type":"Ready","status":"True"},{"type":"ContainersReady","status":"True"}],
		"containerStatuses":[{"name":"osd","ready":true,"restartCount":%d,"started":true}]}}`, i, i, 1000+i, i, i%5, i%5, i%250, i%3)
	if err := json.Unmarshal([]byte(raw), &doc); err != nil {
		panic(err)
	}
	return doc
}

func kubernetesBatch(n int) *core.ChangeSet {
	cs := &core.ChangeSet{Metadata: core.ChangeMetadata{ScanType: "full", TotalChanges: n}}
	for i := range n {
		cs.Updated = append(cs.Updated, core.ResourceChange{
			Identifier: core.ResourceIdentifier{Kind: "Pod", Namespace: "rook-ceph", Name: fmt.Sprintf("rook-ceph-osd-%d", i)},
			Data:       podDocument(i), ChangeType: core.ChangeTypeUpdated, ResourceVersion: fmt.Sprint(1000 + i),
		})
	}
	return cs
}

func allChanges(cs *v1.ChangeSet) []*v1.ResourceChange {
	return slices.Concat(cs.Added, cs.Updated, cs.Deleted)
}

// The converters keep the Struct until the API negotiates raw_json only, and
// then omit it from every Kubernetes and RADOS resource, the exact document
// and everything else unchanged.
func TestConvertersOmitStructOnlyWhenNegotiated(t *testing.T) {
	type pair struct{ both, raw *v1.ChangeSet }
	sets := map[string]pair{}
	both, err := rawOnlyConverters(false).ConvertToProtoChangeSet(kubernetesBatch(3))
	require.NoError(t, err)
	raw, err := rawOnlyConverters(true).ConvertToProtoChangeSet(kubernetesBatch(3))
	require.NoError(t, err)
	sets["kubernetes"] = pair{both, raw}
	for _, resource := range slices.Sorted(maps.Keys(radosFixtures)) {
		change := CephResourceChange{Resource: resource, Namespace: "rook-ceph", Payload: json.RawMessage(radosFixtures[resource]),
			Digest: "d", ChangeType: core.ChangeTypeUpdated, ScanType: "full", MessageID: "m-" + resource}
		both, err := rawOnlyConverters(false).BuildChangeSetFromRadosChange(change)
		require.NoError(t, err, resource)
		raw, err := rawOnlyConverters(true).BuildChangeSetFromRadosChange(change)
		require.NoError(t, err, resource)
		sets[resource] = pair{both, raw}
	}
	require.Nil(t, testConverters().rawJSONOnly, "a converter without negotiation keeps the Struct")
	for name, p := range sets {
		require.NotEmpty(t, allChanges(p.both), name)
		for _, change := range allChanges(p.both) {
			require.NotNil(t, change.Data, "%s: without the capability every resource keeps its Struct", name)
			require.NotEmpty(t, change.RawJson, name)
		}
		for _, change := range allChanges(p.raw) {
			require.Nil(t, change.Data, "%s: raw_json only omits the Struct", name)
		}
		// Apart from the Struct (and JSON key order when raw_json-only keeps
		// the verbatim Ceph JSON bytes) the two sets carry identical documents.
		stripped := proto.Clone(p.both).(*v1.ChangeSet)
		strippedChanges, rawChanges := allChanges(stripped), allChanges(p.raw)
		require.Len(t, rawChanges, len(strippedChanges), name)
		for i := range strippedChanges {
			require.JSONEq(t, string(strippedChanges[i].RawJson), string(rawChanges[i].RawJson), name)
			require.Equal(t, resourcewire.Data(strippedChanges[i]), resourcewire.Data(rawChanges[i]), name)
			strippedChanges[i].Data = nil
			strippedChanges[i].RawJson = rawChanges[i].RawJson
		}
		stripped.Metadata, p.raw.Metadata = nil, nil // scan time is taken per build
		require.True(t, proto.Equal(stripped, p.raw), name)
	}
}

// On a fixture of 50 OSD Pods, a raw_json-only report is under 55% of the
// bytes of the same report with both forms (about 48% today).
func TestRawJSONOnlyShrinksReports(t *testing.T) {
	both, err := rawOnlyConverters(false).ConvertToProtoChangeSet(kubernetesBatch(50))
	require.NoError(t, err)
	raw, err := rawOnlyConverters(true).ConvertToProtoChangeSet(kubernetesBatch(50))
	require.NoError(t, err)
	bothSize, rawSize := proto.Size(both), proto.Size(raw)
	t.Logf("50 Pods: both forms %d bytes, raw_json only %d bytes (%.0f%%)", bothSize, rawSize, 100*float64(rawSize)/float64(bothSize))
	require.Less(t, rawSize*100, bothSize*55)
}

// The negotiation answer decides: report-v2 with raw-json-only turns it on;
// any answer without it (an older API, an answer the agent refuses) turns it
// off.
func TestNegotiationFollowsRawJSONOnly(t *testing.T) {
	svc := testReportingServiceWithClient(t, &mockAgentCommandClient{})
	qp := svc.queueProcessor
	require.False(t, qp.rawJSONOnly.Load(), "off until an API advertises it")
	require.NoError(t, svc.acceptReportProtocol(&v1.ChangeResponse{Status: "capabilities", Capabilities: []string{changewire.Capability, resourcewire.RawJSONOnlyCapability}}))
	require.True(t, qp.rawJSONOnly.Load())
	require.NoError(t, svc.acceptReportProtocol(&v1.ChangeResponse{Status: "capabilities", Capabilities: []string{changewire.Capability}}))
	require.False(t, qp.rawJSONOnly.Load(), "a report-v2 API without the capability gets the Struct")
	qp.rawJSONOnly.Store(true)
	require.Error(t, svc.acceptReportProtocol(&v1.ChangeResponse{Status: "capabilities", Capabilities: []string{resourcewire.RawJSONOnlyCapability}}))
	require.False(t, qp.rawJSONOnly.Load())
	qp.rawJSONOnly.Store(true)
	require.Error(t, svc.acceptReportProtocol(&v1.ChangeResponse{Status: "ack", MessageId: "legacy"}))
	require.False(t, qp.rawJSONOnly.Load(), "a legacy acknowledgement is refused and turns it off")
}

// The negotiation answer also decides whether the collector may send PG
// inventory confirmations (ceph-connection-and-collection, criterion 17): only
// an API that advertised pginventory.ConfirmCapability takes one, and a
// reconnect to an older API, or an answer the agent refuses, turns them off.
func TestNegotiationFollowsPGConfirmCapability(t *testing.T) {
	svc := testReportingServiceWithClient(t, &mockAgentCommandClient{})
	var accepted []bool
	svc.pgConfirm = func(ok bool) { accepted = append(accepted, ok) }
	require.NoError(t, svc.acceptReportProtocol(&v1.ChangeResponse{Status: "capabilities", Capabilities: []string{changewire.Capability, resourcewire.RawJSONOnlyCapability, pginventory.ConfirmCapability}}))
	require.NoError(t, svc.acceptReportProtocol(&v1.ChangeResponse{Status: "capabilities", Capabilities: []string{changewire.Capability, resourcewire.RawJSONOnlyCapability}}))
	require.Error(t, svc.acceptReportProtocol(&v1.ChangeResponse{Status: "capabilities", Capabilities: []string{pginventory.ConfirmCapability}}))
	require.Error(t, svc.acceptReportProtocol(&v1.ChangeResponse{Status: "ack", MessageId: "legacy"}))
	require.Equal(t, []bool{true, false, false, false}, accepted)
}

// Only the opening writes the negotiated state: the API sends its
// capabilities once, before anything else, and the opening reads them. A
// capabilities answer reaching the response reader (an API that broke that
// order) neither turns raw_json-only off nor clears an oversized mark.
func TestOnlyTheOpeningWritesTheNegotiation(t *testing.T) {
	svc := testReportingServiceWithClient(t, &mockAgentCommandClient{})
	qp := svc.queueProcessor
	require.NoError(t, svc.acceptReportProtocol(&v1.ChangeResponse{Status: "capabilities", Capabilities: []string{changewire.Capability, resourcewire.RawJSONOnlyCapability}}))
	oversized := &v1.ChangeSet{Updated: []*v1.ResourceChange{{Identifier: &v1.ResourceIdentifier{Kind: "ceph_pg_inventory", Namespace: "rook-ceph"}}}}
	qp.recordOversizedResources(oversized, changewire.MaxTransferBytes+1)

	late := &v1.ChangeResponse{Status: "capabilities", Capabilities: []string{changewire.Capability}}
	svc.responseHandler.processResponse(late) // the reader's path: onResponse is handleResponse
	require.True(t, qp.rawJSONOnly.Load(), "a late answer on the reader leaves raw_json-only alone")
	require.True(t, qp.HasOversizedResources(), "a late answer on the reader leaves the oversized marks alone")

	require.NoError(t, svc.acceptReportProtocol(late))
	require.False(t, qp.rawJSONOnly.Load(), "the next opening's answer replaces the last")
	require.False(t, qp.HasOversizedResources(), "a report-v2 opening clears every mark")
}

type capturingSender struct{ sent []*v1.ChangeSet }

func (s *capturingSender) Send(_ context.Context, cs *v1.ChangeSet) error {
	s.sent = append(s.sent, proto.Clone(cs).(*v1.ChangeSet))
	return nil
}

// A report converted while an API negotiated raw_json only (still queued in
// memory) gets its Struct back before it is sent on a stream
// whose API did not negotiate it; on one that did, it goes out as it is.
func TestQueuedRawJSONOnlyReportsGetTheirStructBackForAnOlderAPI(t *testing.T) {
	raw, err := rawOnlyConverters(true).ConvertToProtoChangeSet(kubernetesBatch(2))
	require.NoError(t, err)
	both, err := rawOnlyConverters(false).ConvertToProtoChangeSet(kubernetesBatch(2))
	require.NoError(t, err)
	// Named up front: the send gives an unnamed report a fresh message ID.
	for _, cs := range []*v1.ChangeSet{raw, both} {
		if cs.Metadata == nil {
			cs.Metadata = &v1.ChangeMetadata{}
		}
		cs.Metadata.MessageId = "report"
	}
	for _, negotiated := range []bool{true, false} {
		qp := NewQueueProcessor(4, slog.New(slog.NewTextHandler(io.Discard, nil)), nil, nil)
		qp.rawJSONOnly.Store(negotiated)
		sender := &capturingSender{}
		require.True(t, qp.processQueuedChangeSet(context.Background(), proto.Clone(raw).(*v1.ChangeSet), acked(qp, sender)))
		require.Len(t, sender.sent, 1)
		want := both
		if negotiated {
			want = raw
		}
		require.True(t, proto.Equal(want, sender.sent[0]), "negotiated=%v", negotiated)
	}
}

// Spec: agent-kinds-and-outbox criterion 14. A change the full scan keeps
// encoded (core.ResourceChange.Encoded) converts to the very resource its
// decoded document converts to, with or without the legacy Struct, and
// raw_json-only sends its bytes without a copy.
func TestEncodedChangeConvertsToTheSameResource(t *testing.T) {
	decoded := kubernetesBatch(3)
	decoded.Updated[0].Data.(map[string]interface{})["spec"].(map[string]interface{})["nodeSelector"] = map[string]interface{}{"a\x00b": "<x&y>", "big": int64(9007199254740993)}
	encoded := &core.ChangeSet{Metadata: decoded.Metadata}
	for _, change := range decoded.Updated {
		encoded.Updated = append(encoded.Updated, change.Encoded())
	}
	for _, rawOnly := range []bool{false, true} {
		converters := rawOnlyConverters(rawOnly)
		want, err := converters.ConvertToProtoChangeSet(decoded)
		require.NoError(t, err)
		got, err := converters.ConvertToProtoChangeSet(encoded)
		require.NoError(t, err)
		require.True(t, proto.Equal(want, got), "raw_json only %v:\nwant %v\ngot  %v", rawOnly, want, got)
		if rawOnly {
			for i, resource := range got.Updated {
				require.Same(t, &encoded.Updated[i].RawJSON[0], &resource.RawJson[0], "raw_json-only sends the encoded bytes as they are")
			}
		}
	}
}
