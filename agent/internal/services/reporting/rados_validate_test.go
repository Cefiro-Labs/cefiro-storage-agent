package reporting

import (
	"encoding/json"
	"testing"
	"unicode/utf8"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/discover/core"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/agentwire"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/resourcewire"
	"github.com/stretchr/testify/require"
)

func TestValidateDaemonDumpJSON_MatchesAgentwire(t *testing.T) {
	cases := []struct {
		kind    string
		payload string
	}{
		// osd_dump
		{"ceph_osd_dump", `{}`},
		{"ceph_osd_dump", `{"osds":[]}`},
		{"ceph_osd_dump", `{"osds":[{"osd":0,"up":1,"in":0},{"osd":2,"state":["exists","up","out"]}],"pools":[{"pool":1}]}`},
		{"ceph_osd_dump", `{"osds":[{"osd":0,"up":1,"in":1},{"osd":0,"up":1,"in":1}]}`},
		{"ceph_osd_dump", `{"osds":[{"osd":-1,"up":1,"in":1}]}`},
		{"ceph_osd_dump", `{"osds":[{"osd":1.5,"up":1,"in":1}]}`},
		{"ceph_osd_dump", `{"osds":[{"osd":2147483648,"up":1,"in":1}]}`},
		{"ceph_osd_dump", `{"osds":[{"osd":0,"up":2,"in":1}]}`},
		{"ceph_osd_dump", `{"osds":[{"osd":0,"up":true,"in":1}]}`},
		{"ceph_osd_dump", `{"osds":[{"osd":0,"up":null,"in":1,"state":["up","in"]}]}`},
		{"ceph_osd_dump", `{"osds":[{"osd":0,"state":["up","down","in"]}]}`},
		{"ceph_osd_dump", `{"osds":["not-an-object"]}`},
		{"ceph_osd_dump", `{"osds":[{"osd":0,"up":1,"in":1}],"pools":[{"pool":-1}]}`},
		{"ceph_osd_dump", `{"osds":[{"osd":0,"up":1,"in":1}],"pools":["bad"]}`},
		// mon_dump
		{"ceph_mon_dump", `{"mons":[{"name":"a","rank":0},{"name":"b","rank":1}],"quorum":[0,1]}`},
		{"ceph_mon_dump", `{"mons":[{"name":"a","rank":0}]}`},
		{"ceph_mon_dump", `{"quorum":[0]}`},
		{"ceph_mon_dump", `{"mons":[{"name":" ","rank":0}],"quorum":[0]}`},
		{"ceph_mon_dump", `{"mons":[{"name":"a","rank":0},{"name":"a","rank":1}],"quorum":[0]}`},
		{"ceph_mon_dump", `{"mons":[{"name":"a","rank":0},{"name":"b","rank":0}],"quorum":[0]}`},
		{"ceph_mon_dump", `{"mons":[{"name":"a","rank":0}],"quorum":[0,0]}`},
		{"ceph_mon_dump", `{"mons":[{"name":"a","rank":0}],"quorum":[1]}`},
		{"ceph_mon_dump", `{"mons":["bad"],"quorum":[]}`},
		// mgr_dump
		{"ceph_mgr_dump", `{"active_name":"a","available":true,"standbys":[{"name":"b"},{"name":"c","available":false}]}`},
		{"ceph_mgr_dump", `{"active_name":"","available":false,"standbys":[]}`},
		{"ceph_mgr_dump", `{"available":true,"standbys":[]}`},
		{"ceph_mgr_dump", `{"active_name":"a","standbys":[]}`},
		{"ceph_mgr_dump", `{"active_name":"a","available":true}`},
		{"ceph_mgr_dump", `{"active_name":"a","available":true,"standbys":[{"name":"a"}]}`},
		{"ceph_mgr_dump", `{"active_name":"a","available":true,"standbys":[{"name":"b","available":"yes"}]}`},
		{"ceph_mgr_dump", `{"active_name":"a","available":true,"standbys":["bad"]}`},
		// fs_dump
		{"ceph_fs_dump", `{"filesystems":[]}`},
		{"ceph_fs_dump", `{"filesystems":[{"mdsmap":{"info":{"1":{"name":"mds-a"}}}}],"standbys":[{"name":"mds-b"}]}`},
		{"ceph_fs_dump", `{"filesystems":[{"mdsmap":{"info":{"1":{"name":"mds-a"}}}}],"standbys":[{"name":"mds-a"}]}`},
		{"ceph_fs_dump", `{"filesystems":[{"mdsmap":{"info":{"1":{"name":"mds-a"}}}}],"standbys":null}`},
		{"ceph_fs_dump", `{"filesystems":[{"mdsmap":{}}]}`},
		{"ceph_fs_dump", `{"filesystems":[{}]}`},
		{"ceph_fs_dump", `{"filesystems":["bad"]}`},
		{"ceph_fs_dump", `{}`},
		// Exact-case matching: uppercase/mixed-case keys must NOT match lowercase keys.
		{"ceph_osd_dump", `{"OSDS":[{"osd":0,"up":1,"in":1}]}`},
		{"ceph_osd_dump", `{"osds":[{"OSD":0,"up":1,"in":1}]}`},
		{"ceph_osd_dump", `{"osds":[{"osd":0,"UP":1,"in":1}]}`},
		{"ceph_osd_dump", `{"osds":[{"osd":0,"up":1,"IN":1}]}`},
		{"ceph_osd_dump", `{"osds":[{"osd":0,"up":1,"in":1}],"POOLS":[{"pool":-1}]}`},
		{"ceph_osd_dump", `{"osds":[{"osd":0,"up":1,"in":1}],"pools":[{"POOL":-1}]}`},
		{"ceph_mon_dump", `{"MONS":[{"name":"a","rank":0}],"quorum":[0]}`},
		{"ceph_mon_dump", `{"mons":[{"NAME":"a","rank":0}],"quorum":[0]}`},
		{"ceph_mon_dump", `{"mons":[{"name":"a","RANK":0}],"quorum":[0]}`},
		{"ceph_mon_dump", `{"mons":[{"name":"a","rank":0}],"QUORUM":[0]}`},
		{"ceph_mgr_dump", `{"ACTIVE_NAME":"a","available":true,"standbys":[]}`},
		{"ceph_mgr_dump", `{"active_name":"a","AVAILABLE":true,"standbys":[]}`},
		{"ceph_mgr_dump", `{"active_name":"a","available":true,"STANDBYS":[]}`},
		{"ceph_mgr_dump", `{"active_name":"a","available":true,"standbys":[{"NAME":"b"}]}`},
		{"ceph_mgr_dump", `{"active_name":"a","available":true,"standbys":[{"name":"b","AVAILABLE":"yes"}]}`},
		{"ceph_fs_dump", `{"FILESYSTEMS":[]}`},
		{"ceph_fs_dump", `{"filesystems":[{"MDSMAP":{"info":{"1":{"name":"mds-a"}}}}]}`},
		{"ceph_fs_dump", `{"filesystems":[{"mdsmap":{"INFO":{"1":{"name":"mds-a"}}}}]}`},
		{"ceph_fs_dump", `{"filesystems":[{"mdsmap":{"info":{"1":{"NAME":"mds-a"}}}}]}`},
		{"ceph_fs_dump", `{"filesystems":[{"mdsmap":{"info":{"1":{"name":"mds-a"}}}}],"STANDBYS":[{"name":"mds-a"}]}`},
	}

	for _, tc := range cases {
		dump, err := resourcewire.Decode([]byte(tc.payload))
		require.NoError(t, err, tc.payload)
		wantErr := agentwire.ValidateDaemonDump(tc.kind, dump)
		gotErr := validateDaemonDumpJSON(tc.kind, []byte(tc.payload))
		require.Equal(t, wantErr != nil, gotErr != nil, "kind=%s payload=%s wantErr=%v gotErr=%v", tc.kind, tc.payload, wantErr, gotErr)
	}
}

func TestRadosConvertersRawJSONFastPath_PreservesNULAndValidation(t *testing.T) {
	c := rawOnlyConverters(true)

	// U+0000 in a verbatim/daemon dump must still be replaced with U+FFFD via fallback.
	cs, err := c.BuildChangeSetFromRadosChange(CephResourceChange{
		Namespace:  "rook-ceph",
		Resource:   "osd_dump",
		Payload:    json.RawMessage(`{"osds":[{"osd":0,"up":1,"in":1,"note":"a\u0000b"}]}`),
		Digest:     "d1",
		ChangeType: core.ChangeTypeUpdated,
	})
	require.NoError(t, err)
	require.NotContains(t, string(cs.Updated[0].RawJson), `\u0000`)
	require.Contains(t, string(cs.Updated[0].RawJson), "\uFFFD")

	// U+0000 in component metadata must also be replaced with U+FFFD.
	metaCS, err := c.BuildChangeSetFromRadosChange(CephResourceChange{
		Namespace:  "rook-ceph",
		Resource:   "osd_metadata",
		Payload:    json.RawMessage(`[{"id":0,"note":"x\u0000y"},{"id":null},{"id":1,"hostname":"n1"}]`),
		Digest:     "d2",
		ChangeType: core.ChangeTypeUpdated,
	})
	require.NoError(t, err)
	require.Len(t, metaCS.Updated, 2)
	require.Equal(t, "0", metaCS.Updated[0].Identifier.Name)
	require.NotContains(t, string(metaCS.Updated[0].RawJson), `\u0000`)
	require.Contains(t, string(metaCS.Updated[0].RawJson), "\uFFFD")
	require.Equal(t, "1", metaCS.Updated[1].Identifier.Name)
	require.Nil(t, metaCS.Updated[1].Data)
}

func TestRadosConvertersRawJSONFastPath_InvalidUTF8FallsBackToSanitize(t *testing.T) {
	c := rawOnlyConverters(true)

	// Raw 0xff byte in daemon dump JSON string must fall back and become valid UTF-8.
	badDump := append([]byte(`{"osds":[{"osd":0,"up":1,"in":1,"note":"bad`), 0xff)
	badDump = append(badDump, []byte(`byte"}]}`)...)
	cs, err := c.BuildChangeSetFromRadosChange(CephResourceChange{
		Namespace:  "rook-ceph",
		Resource:   "osd_dump",
		Payload:    json.RawMessage(badDump),
		Digest:     "d-utf8-1",
		ChangeType: core.ChangeTypeUpdated,
	})
	require.NoError(t, err)
	require.True(t, utf8.Valid(cs.Updated[0].RawJson), "daemon dump RawJson must be valid UTF-8")
	require.Contains(t, string(cs.Updated[0].RawJson), "\uFFFD")

	// Raw 0xff byte in cluster_status verbatim JSON string.
	badStatus := append([]byte(`{"health":{"status":"HEALTH_OK","note":"`), 0xff)
	badStatus = append(badStatus, []byte(`"}}`)...)
	statusCS, err := c.BuildChangeSetFromRadosChange(CephResourceChange{
		Namespace:  "rook-ceph",
		Resource:   "cluster_status",
		Payload:    json.RawMessage(badStatus),
		Digest:     "d-utf8-2",
		ChangeType: core.ChangeTypeUpdated,
	})
	require.NoError(t, err)
	require.True(t, utf8.Valid(statusCS.Updated[0].RawJson), "cluster_status RawJson must be valid UTF-8")
	require.Contains(t, string(statusCS.Updated[0].RawJson), "\uFFFD")

	// Raw 0xff byte in component metadata entry.
	badMeta := append([]byte(`[{"id":7,"note":"`), 0xff)
	badMeta = append(badMeta, []byte(`"}]`)...)
	metaCS, err := c.BuildChangeSetFromRadosChange(CephResourceChange{
		Namespace:  "rook-ceph",
		Resource:   "osd_metadata",
		Payload:    json.RawMessage(badMeta),
		Digest:     "d-utf8-3",
		ChangeType: core.ChangeTypeUpdated,
	})
	require.NoError(t, err)
	require.Len(t, metaCS.Updated, 1)
	require.Equal(t, "7", metaCS.Updated[0].Identifier.Name)
	require.True(t, utf8.Valid(metaCS.Updated[0].RawJson), "metadata RawJson must be valid UTF-8")
	require.Contains(t, string(metaCS.Updated[0].RawJson), "\uFFFD")
}

func TestComponentIdentityRaw_MatchesLegacyEdgeCases(t *testing.T) {
	cases := []struct {
		name     string
		resource string
		payload  string
	}{
		{"invalid_utf8_name", "mon_metadata", "[{\"name\":\"a\xff\"}]"},
		{"float_int_id", "osd_metadata", `[{"id":1.0},{"id":1e2},{"id":1.5},{"id":-1}]`},
		{"duplicate_id_whitespace_colon", "osd_metadata", `[{"id":1,"x":0,"id" : 2}]`},
		{"duplicate_id_unicode_escape", "osd_metadata", `[{"id":1,"\u0069d":3}]`},
		{"uppercase_ID_ignored", "osd_metadata", `[{"ID":9},{"id":4,"ID":10}]`},
		{"duplicate_name_whitespace_colon", "mon_metadata", `[{"name":"a","x":0,"name" : "b"}]`},
		{"duplicate_name_unicode_escape", "mon_metadata", `[{"name":"a","\u006eame":"c"}]`},
		{"uppercase_NAME_ignored", "mon_metadata", `[{"NAME":"upper"},{"name":"real","NAME":"upper"}]`},
	}

	rawConv := rawOnlyConverters(true)
	legacyConv := rawOnlyConverters(false)

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			chg := CephResourceChange{
				Namespace:  "rook-ceph",
				Resource:   tc.resource,
				Payload:    json.RawMessage(tc.payload),
				Digest:     "d-" + tc.name,
				ChangeType: core.ChangeTypeUpdated,
			}
			gotRaw, errRaw := rawConv.BuildChangeSetFromRadosChange(chg)
			gotLegacy, errLegacy := legacyConv.BuildChangeSetFromRadosChange(chg)
			require.Equal(t, errLegacy != nil, errRaw != nil)
			if errLegacy != nil {
				return
			}
			require.Len(t, gotRaw.Updated, len(gotLegacy.Updated))
			for i := range gotLegacy.Updated {
				require.Equal(t, gotLegacy.Updated[i].Identifier.Name, gotRaw.Updated[i].Identifier.Name)
				require.Equal(t, gotLegacy.Updated[i].RawJson, gotRaw.Updated[i].RawJson)
				require.Equal(t, gotLegacy.Updated[i].ResourceVersion, gotRaw.Updated[i].ResourceVersion)
			}
		})
	}
}
