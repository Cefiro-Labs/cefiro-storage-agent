package ceph

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"testing"

	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/nodemaint"

	"github.com/stretchr/testify/require"
)

// nodeMaintenanceCluster answers every query of the inspection as a healthy
// three-node cluster: osd.3 on node-a (CRUSH host node-a, under rack-1 and
// default), monitors a, b and c in quorum, and a manager with one standby.
func nodeMaintenanceCluster() *mockCephClient {
	mock := safeCluster()
	mock.monByPrefix["health"] = []byte(`{"status":"HEALTH_OK","checks":{},"mutes":[]}`)
	mock.monByPrefix["osd ok-to-stop"] = []byte(`{"ok_to_stop":true,"osds":[3],"num_ok_pgs":10,"num_not_ok_pgs":0}`)
	mock.monByPrefix["osd dump"] = []byte(`{"epoch":9,"osds":[{"osd":3,"up":1,"in":1},{"osd":4,"up":1,"in":1},{"osd":5,"up":0,"in":1}],"crush_node_flags":{}}`)
	mock.monByPrefix["osd tree"] = []byte(`{"nodes":[` +
		`{"id":-1,"name":"default","type":"root","children":[-2]},` +
		`{"id":-2,"name":"rack-1","type":"rack","children":[-3,-4]},` +
		`{"id":-3,"name":"node-a","type":"host","children":[3]},` +
		`{"id":-4,"name":"node-b","type":"host","children":[4,5]},` +
		`{"id":3,"name":"osd.3","type":"osd"},{"id":4,"name":"osd.4","type":"osd"},{"id":5,"name":"osd.5","type":"osd"}]}`)
	mock.monByPrefix["pg dump"] = []byte(`{"pg_stats":[{"pgid":"1.0","state":"active+clean"},{"pgid":"1.1","state":"active+clean"}]}`)
	mock.monByPrefix["mgr dump"] = []byte(`{"active_name":"a","standbys":[{"name":"b"}]}`)
	return mock
}

func inspectFacts(t *testing.T, mock *mockCephClient, req nodemaint.InspectRequest) (nodemaint.CephFacts, error) {
	t.Helper()
	out, err := adminFor(managerFor(mock)).InspectNodeMaintenance(context.Background(), "rook-ceph", req)
	var facts nodemaint.CephFacts
	if err == nil {
		require.NoError(t, json.Unmarshal([]byte(out), &facts), out)
	}
	return facts, err
}

func TestMonitorDisruptionReadsOnlyQuorum(t *testing.T) {
	for _, tc := range []struct {
		name  string
		voter bool
	}{{"a", true}, {"c", false}} {
		t.Run(tc.name, func(t *testing.T) {
			mock := nodeMaintenanceCluster()
			mock.monByPrefix["quorum_status"] = []byte(`{"quorum_names":["a","b"],"monmap":{"mons":[{"name":"a"},{"name":"b"},{"name":"c"}]}}`)
			mock.monErrByPrefix["pg dump"] = errors.New("unrelated read unavailable")
			args := map[string]string{"request": fmt.Sprintf(`{"mons":[%q],"monitor_quorum_only":true}`, tc.name)}
			out, _, err := adminFor(managerFor(mock)).ExecuteBoundAdminCommand(context.Background(), "rook-ceph", nodemaint.InspectOperation, args, "")
			require.NoError(t, err)
			var facts nodemaint.CephFacts
			require.NoError(t, json.Unmarshal([]byte(out), &facts))
			require.Equal(t, []string{"a", "b"}, facts.Quorum)
			require.Equal(t, tc.voter, facts.MonOkToStop != nil)
			for _, command := range mock.sentCommands() {
				prefix := command["prefix"]
				require.True(t, prefix == "fsid" || prefix == "quorum_status" || tc.voter && prefix == "mon ok-to-stop", "unexpected read %s", prefix)
			}
		})
	}
}

// Criterion 18 (D7): a cluster-wide noout flag in the OSD map is not Rook's
// hold, which is a CRUSH node flag; only crush_node_flags counts.
func TestAGlobalNooutIsNotRooksHold(t *testing.T) {
	mock := nodeMaintenanceCluster()
	mock.monByPrefix["osd dump"] = []byte(`{"osds":[{"osd":3,"up":1,"in":1}],"flags":"noout","flags_set":["noout"],"crush_node_flags":{}}`)
	facts, err := inspectFacts(t, mock, nodemaint.InspectRequest{OSDs: []int{3}})
	require.NoError(t, err)
	require.Empty(t, facts.HoldBuckets)
}

// Criteria 2 to 4, 10, 18 and 26 of node maintenance read these facts: one
// connection answers health, the verdicts, the OSD map, the host and hold
// buckets, the placement groups, the monitors and the managers.
func TestInspectNodeMaintenanceReadsEveryFact(t *testing.T) {
	mock := nodeMaintenanceCluster()
	mock.monByPrefix["health"] = []byte(`{"status":"HEALTH_WARN","checks":{"OSDMAP_FLAGS":{"muted":false},"OLD":{"muted":true}},"mutes":[]}`)
	mock.monByPrefix["osd dump"] = []byte(`{"osds":[{"osd":5,"up":0,"in":1},{"osd":3,"up":1,"in":1}],"crush_node_flags":{"node-a":["noout"],"node-b":["noout"],"osd.4":["noout"]}}`)
	mock.monByPrefix["pg dump"] = []byte(`[{"pgid":"1.0","state":"active+clean"},{"pgid":"1.1","state":"active+recovering+degraded"},{"pgid":"1.2","state":"peering"},{"pgid":"1.3","state":"stale+active+clean"}]`)
	facts, err := inspectFacts(t, mock, nodemaint.InspectRequest{OSDs: []int{3}, Mons: []string{"a"}, MDS: []string{"myfs-a"}})
	require.NoError(t, err)

	require.Equal(t, "HEALTH_WARN", facts.Health)
	require.Equal(t, []string{"OSDMAP_FLAGS"}, facts.Checks, "a muted check is not listed")
	require.Equal(t, &nodemaint.Verdict{OK: true}, facts.OSDOkToStop)
	require.Equal(t, &nodemaint.Verdict{OK: true, Remaining: 2}, facts.MonOkToStop)
	require.Equal(t, map[string]nodemaint.Verdict{"myfs-a": {OK: true}}, facts.MDSOkToStop)
	require.Equal(t, []nodemaint.OSDState{{ID: 3, Up: true, In: true}, {ID: 5, Up: false, In: true}}, facts.OSDs)
	require.Equal(t, []string{"node-a"}, facts.HoldBuckets, "only the CRUSH ancestors of the requested OSDs count")
	require.Equal(t, "node-a", facts.HostBucket)
	require.Equal(t, 4, facts.PGs)
	require.Equal(t, 2, facts.Inactive, "peering and stale are inactive")
	require.Equal(t, 3, facts.Unhealthy)
	require.Equal(t, []string{"1.2", "1.3"}, facts.InactivePGs)
	require.Equal(t, []string{"a", "b", "c"}, facts.MonMap)
	require.Equal(t, []string{"a", "b", "c"}, facts.Quorum)
	require.Equal(t, "a", facts.MgrActive)
	require.Equal(t, 1, facts.MgrStandbys)
}

// Criterion 4 of the plan: the inspection runs only reads, and a node without
// daemons asks no verdict and reads no tree.
func TestInspectNodeMaintenanceSendsOnlyReads(t *testing.T) {
	reads := map[string]bool{"health": true, "osd ok-to-stop": true, "mon ok-to-stop": true, "mds ok-to-stop": true,
		"osd dump": true, "osd tree": true, "pg dump": true, "quorum_status": true, "mgr dump": true}
	mock := nodeMaintenanceCluster()
	_, err := inspectFacts(t, mock, nodemaint.InspectRequest{OSDs: []int{3}, Mons: []string{"a"}, MDS: []string{"x", "y"}})
	require.NoError(t, err)
	for _, cmd := range mock.sentCommands() {
		prefix, _ := cmd["prefix"].(string)
		require.True(t, reads[prefix] || prefix == "fsid", "inspection sent %q", prefix)
	}

	mock = nodeMaintenanceCluster()
	facts, err := inspectFacts(t, mock, nodemaint.InspectRequest{})
	require.NoError(t, err)
	require.Nil(t, facts.OSDOkToStop)
	require.Nil(t, facts.MonOkToStop)
	require.Empty(t, facts.MDSOkToStop)
	require.Empty(t, facts.HoldBuckets)
	for _, cmd := range mock.sentCommands() {
		prefix, _ := cmd["prefix"].(string)
		require.NotContains(t, []string{"osd ok-to-stop", "mon ok-to-stop", "mds ok-to-stop", "osd tree"}, prefix)
	}
}

// Criteria 2 and 3: EBUSY is Ceph's "no", carried with its reason; the PGs are
// capped at ten with a count of the rest, and the monitors that stay in quorum
// are counted from the quorum.
func TestInspectNodeMaintenanceVerdictsOfRefusals(t *testing.T) {
	bad := make([]string, 0, 13)
	for i := 12; i >= 0; i-- {
		bad = append(bad, fmt.Sprintf("1.%x", i))
	}
	badJSON, err := json.Marshal(bad)
	require.NoError(t, err)

	mock := nodeMaintenanceCluster()
	mock.monErrByPrefix["osd ok-to-stop"] = codedErr{code: -16}
	mock.monByPrefix["osd ok-to-stop"] = []byte(`{"ok_to_stop":false,"bad_become_inactive":` + string(badJSON) + `}`)
	mock.monErrByPrefix["mon ok-to-stop"] = codedErr{code: -16}
	mock.monErrByPrefix["mds ok-to-stop"] = codedErr{code: -16}
	mock.monByPrefix["quorum_status"] = []byte(`{"quorum_names":["a","b"],"monmap":{"mons":[{"name":"a"},{"name":"b"},{"name":"c"}]}}`)
	facts, err := inspectFacts(t, mock, nodemaint.InspectRequest{OSDs: []int{3, 4}, Mons: []string{"a"}, MDS: []string{"myfs-a"}})
	require.NoError(t, err)

	require.False(t, facts.OSDOkToStop.OK)
	require.Equal(t, []string{"1.0", "1.1", "1.2", "1.3", "1.4", "1.5", "1.6", "1.7", "1.8", "1.9"}, facts.OSDOkToStop.BadPGs)
	require.Equal(t, 3, facts.OSDOkToStop.More)
	require.NotEmpty(t, facts.OSDOkToStop.Detail)
	require.False(t, facts.MonOkToStop.OK)
	require.Equal(t, 1, facts.MonOkToStop.Remaining, "b stays in quorum once a stops")
	require.False(t, facts.MDSOkToStop["myfs-a"].OK)
}

// The ids of every requested OSD go in one `osd ok-to-stop`, the monitors in
// one `mon ok-to-stop`, and each MDS in its own call.
func TestInspectNodeMaintenanceAsksTheRequestedDaemons(t *testing.T) {
	mock := nodeMaintenanceCluster()
	_, err := inspectFacts(t, mock, nodemaint.InspectRequest{OSDs: []int{3, 4}, Mons: []string{"a", "b"}, MDS: []string{"x", "y"}})
	require.NoError(t, err)
	asked := map[string][][]any{}
	for _, cmd := range mock.sentCommands() {
		prefix, _ := cmd["prefix"].(string)
		if strings.HasSuffix(prefix, "ok-to-stop") {
			asked[prefix] = append(asked[prefix], cmd["ids"].([]any))
		}
	}
	require.Equal(t, [][]any{{"3", "4"}}, asked["osd ok-to-stop"])
	require.Equal(t, [][]any{{"a", "b"}}, asked["mon ok-to-stop"])
	require.Equal(t, [][]any{{"x"}, {"y"}}, asked["mds ok-to-stop"])
}

// A failed or unreadable query fails the inspection: a missing fact is never
// read as a healthy one.
func TestInspectNodeMaintenanceFailsOnAnyMissingFact(t *testing.T) {
	req := nodemaint.InspectRequest{OSDs: []int{3}, Mons: []string{"a"}, MDS: []string{"x"}}
	for _, tc := range []struct {
		name    string
		prefix  string
		reply   string
		failure error
		// answered is Ceph's own answer: asking again gets the same.
		answered bool
	}{
		{name: "health fails", prefix: "health", failure: errors.New("boom")},
		{name: "health unreadable", prefix: "health", reply: `{}`},
		{name: "osd ok-to-stop fails other than EBUSY", prefix: "osd ok-to-stop", failure: codedErr{code: -11}},
		{name: "mon ok-to-stop times out", prefix: "mon ok-to-stop", failure: codedErr{code: -110}},
		{name: "mds ok-to-stop denied", prefix: "mds ok-to-stop", failure: codedErr{code: -13}, answered: true},
		{name: "osd dump unreadable", prefix: "osd dump", reply: `{}`},
		{name: "osd without up", prefix: "osd dump", reply: `{"osds":[{"osd":3,"in":1}]}`},
		{name: "osd up null", prefix: "osd dump", reply: `{"osds":[{"osd":3,"up":null,"in":1}]}`},
		{name: "osd without in", prefix: "osd dump", reply: `{"osds":[{"osd":3,"up":0}]}`},
		{name: "osd in null", prefix: "osd dump", reply: `{"osds":[{"osd":3,"up":0,"in":null}]}`},
		{name: "duplicate OSD with conflicting state", prefix: "osd dump", reply: `{"osds":[{"osd":3,"up":1,"in":1},{"osd":3,"up":0,"in":1}]}`},
		{name: "invalid up state", prefix: "osd dump", reply: `{"osds":[{"osd":3,"up":-1,"in":1}]}`},
		{name: "invalid in state", prefix: "osd dump", reply: `{"osds":[{"osd":3,"up":0,"in":2}]}`},
		{name: "osd tree unreadable", prefix: "osd tree", reply: `[`},
		{name: "osd missing from the tree", prefix: "osd tree", reply: `{"nodes":[{"id":-1,"name":"default","type":"root"}]}`, answered: true},
		{name: "pg list unreadable", prefix: "pg dump", reply: `{}`},
		{name: "pg without a state", prefix: "pg dump", reply: `[{"pgid":"1.0"}]`},
		{name: "quorum unreadable", prefix: "quorum_status", reply: `{}`},
		{name: "mgr dump unreadable", prefix: "mgr dump", reply: `[`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mock := nodeMaintenanceCluster()
			if tc.reply != "" {
				mock.monByPrefix[tc.prefix] = []byte(tc.reply)
			}
			if tc.failure != nil {
				mock.monErrByPrefix[tc.prefix] = tc.failure
				delete(mock.monByPrefix, tc.prefix)
			}
			_, err := inspectFacts(t, mock, req)
			require.Error(t, err)
			require.Equal(t, tc.answered, cephAnswered(err), "%v", err)
		})
	}
}

// Every refusal of the argument is raised before a connection is attempted.
func TestNodeMaintenanceInspectArgumentValidation(t *testing.T) {
	for name, args := range map[string]map[string]string{
		"no argument":      {},
		"blank":            {"request": "  "},
		"not json":         {"request": "osds"},
		"unknown field":    {"request": `{"nodes":["a"]}`},
		"trailing data":    {"request": `{} {}`},
		"stray brace":      {"request": `{}}`},
		"negative osd":     {"request": `{"osds":[-1]}`},
		"unsafe name":      {"request": `{"mons":["a;b"]}`},
		"unsafe mds name":  {"request": `{"mds":["a b"]}`},
		"bad regex":        {"request": `{"pg_healthy_regex":"("}`},
		"extra argument":   {"request": `{}`, "extra": "x"},
		"too many daemons": {"request": `{"mons":[` + strings.TrimSuffix(strings.Repeat(`"a",`, 300), ",") + `]}`},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := buildNodeMaintenanceInspect(args)
			require.Error(t, err)
		})
	}
	cmd, err := buildNodeMaintenanceInspect(map[string]string{"request": `{}`})
	require.NoError(t, err)
	req := cmd["request"].(nodemaint.InspectRequest)
	require.Equal(t, nodemaint.DefaultPGHealthyRegex, req.PGHealthyRegex)
	require.NotNil(t, req.OSDs)
}

// Criterion 26: the placement groups are matched against the cluster's own
// pattern, not only Rook's default.
func TestInspectNodeMaintenanceUsesTheRequestedPGPattern(t *testing.T) {
	mock := nodeMaintenanceCluster()
	mock.monByPrefix["pg dump"] = []byte(`{"pg_stats":[{"pgid":"1.0","state":"active+clean+remapped"},{"pgid":"1.1","state":"active+clean"}]}`)
	facts, err := inspectFacts(t, mock, nodemaint.InspectRequest{})
	require.NoError(t, err)
	require.Equal(t, 1, facts.Unhealthy, "the default pattern does not list remapped")
	facts, err = inspectFacts(t, mock, nodemaint.InspectRequest{PGHealthyRegex: `^active\+clean(\+remapped)?$`})
	require.NoError(t, err)
	require.Zero(t, facts.Unhealthy)
	require.Zero(t, facts.Inactive)
	_, err = regexp.Compile(nodemaint.DefaultPGHealthyRegex)
	require.NoError(t, err)
}

// Table of recorded `osd ok-to-stop` bodies.
func TestOkToStopVerdictOfRecordedBodies(t *testing.T) {
	for _, tc := range []struct {
		name      string
		body      string
		status    string
		succeeded bool
		want      nodemaint.Verdict
	}{
		{name: "safe", body: `{"ok_to_stop":true,"osds":[1],"num_ok_pgs":5,"num_not_ok_pgs":0}`, succeeded: true, want: nodemaint.Verdict{OK: true}},
		{name: "unsafe at EBUSY", body: `{"ok_to_stop":false,"bad_become_inactive":["2.1","1.4"]}`, status: "unsafe to stop osd(s) at this time (2 PGs are or would become offline)",
			want: nodemaint.Verdict{Detail: "unsafe to stop osd(s) at this time (2 PGs are or would become offline)", BadPGs: []string{"1.4", "2.1"}}},
		{name: "no verdict in a failure body", body: `{}`, want: nodemaint.Verdict{Detail: "Ceph reports it is not safe to stop them"}},
		{name: "long reason is cut", body: `{"ok_to_stop":false}`, status: strings.Repeat("é", 400), want: nodemaint.Verdict{Detail: strings.Repeat("é", 128)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, *okToStopVerdict("osd ok-to-stop", []byte(tc.body), tc.status, tc.succeeded))
		})
	}
}
