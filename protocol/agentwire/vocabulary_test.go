package agentwire

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// Agents and APIs in the field compare these exact bytes: a renamed constant
// is a refactor, a changed value is a protocol break. The literals here are
// the golden; they were recorded from what both sides spelled before the
// constants existed.
func TestAgentwireVocabularyIsStable(t *testing.T) {
	for _, tc := range []struct{ got, want string }{
		{ReportProtocolHeader, "x-cefiro-report-protocol"},
		{ReportProtocolV2, "2"},
		{ReportRejectionHeader, "x-cefiro-report-rejection"},
		{ReportRejectionV1, "1"},
		{CapacityProtocolHeader, "x-cefiro-capacity-protocol"},
		{CapacityProtocolV1, "1"},
		{InstanceIDHeader, "x-cefiro-instance-id"},
		{InstanceNameHeader, "x-cefiro-instance-name"},
		{CommandCapabilitiesHeader, "x-cefiro-command-capabilities"},
		{StatusCapabilities, "capabilities"},
		{StatusAck, "ack"},
		{StatusRejected, "rejected"},
		{StatusPolicyRejected, "policy_rejected"},
		{ScanFull, "full"},
		{ScanEvent, "event"},
		{ScanCommand, "command"},
		{ScanCapacity, "capacity"},
		{ScanRADOSPrefix, "rados:"},
		{ReportHello, "session:hello"},
		{ChangeAdded, "ADDED"},
		{ChangeUpdated, "UPDATED"},
		{ChangeDeleted, "DELETED"},
		{CapacityPolicyRejected, "capacity_policy_rejected"},
		{LogScopeRefusal, "namespace is outside the agent's log scope"},
		{AgentBusyPrefix, "agent busy: "},
		{LogReadBusy, "agent busy: too many pod log reads running"},
		{ReadScopeRefusal, "namespace is outside the agent's read scope"},
		{ReclaimPolicyOutOfScope, "OUT_OF_SCOPE"},
	} {
		require.Equal(t, tc.want, tc.got)
	}
	require.True(t, IsRADOSScan(ScanRADOSPrefix+ScanFull))
	require.False(t, IsRADOSScan(ScanFull))
	require.True(t, IsAgentBusy(LogReadBusy))
	require.False(t, IsAgentBusy("unsupported command type: list_resource_page"))
}

// The agent pings at least as rarely as the API allows; pinging more often
// would get every agent's transport closed with too_many_pings.
func TestAgentKeepaliveNotBelowServerMinTime(t *testing.T) {
	require.Positive(t, ServerKeepaliveMinTime)
	require.GreaterOrEqual(t, AgentKeepaliveTime, ServerKeepaliveMinTime)
}

// The refusal the API builds for a batch the subscription excludes is the one
// the agent recognises after the status crossed the wire, and nothing else
// is: a reworded message, another code or a plain error would make logtail
// retry the batch every tick instead of pausing.
func TestCapacityPolicyRejectedRoundTrip(t *testing.T) {
	sent := CapacityPolicyRejectedError()
	received := status.ErrorProto(status.Convert(sent).Proto())
	require.True(t, IsCapacityPolicyRejected(received))
	require.Equal(t, codes.PermissionDenied, status.Code(received))
	require.Equal(t, CapacityPolicyRejected, status.Convert(received).Message())

	for _, err := range []error{
		nil,
		errors.New(CapacityPolicyRejected),
		status.Error(codes.PermissionDenied, CapacityPolicyRejected+": logs are not in the plan"),
		status.Error(codes.FailedPrecondition, CapacityPolicyRejected),
		status.Error(codes.ResourceExhausted, "ingest cap"),
	} {
		require.False(t, IsCapacityPolicyRejected(err), "%v", err)
	}

	require.True(t, AnnouncesCapacityProtocol(metadata.Pairs(CapacityProtocolHeader, CapacityProtocolV1)))
	require.False(t, AnnouncesCapacityProtocol(metadata.Pairs(ReportProtocolHeader, ReportProtocolV2)))
	require.False(t, AnnouncesCapacityProtocol(nil))
	for _, values := range [][]string{{""}, {"2"}, {"1", "1"}, {"1", "2"}} {
		require.False(t, AnnouncesCapacityProtocol(metadata.MD{CapacityProtocolHeader: values}), "%q", values)
	}
}
