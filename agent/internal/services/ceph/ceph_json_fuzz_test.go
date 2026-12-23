package ceph

import (
	"bytes"
	"context"
	"encoding/json"
	"math"
	"regexp"
	"sort"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/cephcontract"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/nodemaint"

	"github.com/stretchr/testify/require"
)

// The fuzzers of the parsers that read Ceph's JSON (docs/CODE_QUALITY.md,
// fuzzing). The seeds are the shapes the 2026-11-18 and 2026-11-19 audits
// found: blanks before an array (A001), null inside ids and counters (A005,
// A10@p4, A10@p109), NaN and Inf as strings (A005), a stray closer after the
// value (A022), plus empty and wrong-typed documents. `go test` runs every
// seed; `go test -run '^$' -fuzz '^FuzzX$' -fuzztime 30s` explores further.

// blanks frame every seed: Ceph prints a newline after its JSON, and some
// releases a newline or spaces before it.
var blanks = []string{"", " ", "\n", " \t\r\n"}

func addFramed(f *testing.F, seeds ...string) {
	for _, seed := range seeds {
		for _, b := range blanks {
			f.Add([]byte(b + seed + b))
		}
	}
}

// commonSeeds are wrong documents every parser must survive.
var commonSeeds = []string{`null`, `{}`, `[]`, `[null]`, `{"a":1}}`, `{"a":1}]`, `"text"`, `0`, `{`, ``}

// FuzzSplitPGInventory: a pg dump in either supported shape splits into
// parts that validate, carry each PG once and add up to the total; blanks
// around the document never change the answer (2026-11-18 A001).
func FuzzSplitPGInventory(f *testing.F) {
	addFramed(f, commonSeeds...)
	addFramed(f,
		`[{"pgid":"1.0","state":"active+clean","acting":[0,1],"up":[0,1],"acting_primary":0}]`,
		`{"pg_stats":[{"pgid":"1.0","state":"active+clean","acting":[0],"up":[0]}]}`,
		`{"pg_stats":null}`, `{"pg_stats":[]}`, `{"pg_stats":[null]}`,
		`[{"pgid":"1.0","state":"active"},{"pgid":"1.0","state":"active"}]`,
		`[{"pgid":"1.0","state":"active","acting":[null],"up":[]}]`,
	)
	at := time.Unix(1700000000, 0).UTC()
	const fsid = "7445dfb5-ac05-4527-8a49-a6ee690c56d1"
	// The positive corpus must exercise the success properties below.
	seed, err := splitPGInventory([]byte(`[{"pgid":"1.0","state":"active","acting":[0],"up":[0]}]`), fsid, at)
	require.NoError(f, err)
	require.Len(f, seed, 1)
	f.Fuzz(func(t *testing.T, raw []byte) {
		parts, err := splitPGInventory(raw, fsid, at)
		framed, framedErr := splitPGInventory(append(append([]byte(" \n"), raw...), '\n'), fsid, at)
		require.Equal(t, err == nil, framedErr == nil, "blanks around the document changed the answer")
		if err != nil {
			require.Empty(t, parts)
			return
		}
		require.NotEmpty(t, parts)
		seen := map[string]bool{}
		count := 0
		for i, p := range parts {
			require.NoError(t, p.Validate())
			require.Equal(t, i, p.Index)
			require.Equal(t, len(parts), p.Parts)
			for _, pg := range p.PGs {
				require.False(t, seen[pg.ID], "PG %s in two parts", pg.ID)
				seen[pg.ID] = true
			}
			count += len(p.PGs)
		}
		require.Equal(t, parts[0].Total, count)
		require.Equal(t, parts[0].Total, framed[0].Total)
	})
}

// treeHasNullIDs reports a CRUSH tree with a node that is not an object, or
// whose id or one of whose children is null or absent.
func treeHasNullIDs(raw []byte) bool {
	var tree struct {
		Nodes []json.RawMessage `json:"nodes"`
	}
	if json.Unmarshal(raw, &tree) != nil {
		return false
	}
	for _, rawNode := range tree.Nodes {
		var n struct {
			ID       json.RawMessage   `json:"id"`
			Children []json.RawMessage `json:"children"`
		}
		if json.Unmarshal(rawNode, &n) != nil || len(n.ID) == 0 || string(n.ID) == "null" {
			return true
		}
		for _, c := range n.Children {
			if string(c) == "null" {
				return true
			}
		}
	}
	return false
}

// FuzzNodeInspectReplies: the five replies node maintenance inspects (health,
// OSD map, CRUSH tree, PG list, quorum) are read or refused, never guessed. A
// CRUSH node whose id or child is null is refused: decoded as 0 it would name
// osd.0 (2026-11-19 A10@p109). The PG count does not depend on blanks around
// the list (2026-11-18 A001).
func FuzzNodeInspectReplies(f *testing.F) {
	addFramed(f, commonSeeds...)
	addFramed(f,
		`{"status":"HEALTH_OK","checks":{}}`,
		`{"status":"HEALTH_WARN","checks":{"OSDMAP_FLAGS":{"muted":true},"X":null,"Y":{"muted":null}}}`,
		`{"osds":[{"osd":0,"up":1,"in":1},{"osd":1,"up":0,"in":1}],"crush_node_flags":{"host-a":["noout"]}}`,
		`{"osds":[{"osd":null,"up":1,"in":1}]}`, `{"osds":null}`,
		`{"nodes":[{"id":-2,"name":"host-a","type":"host","children":[0,1]},{"id":0,"name":"osd.0","type":"osd"},{"id":1,"name":"osd.1","type":"osd"}]}`,
		`{"nodes":[{"id":null,"name":"osd.0","type":"osd"}]}`,
		`{"nodes":[{"id":-2,"name":"host-a","type":"host","children":[null]},{"id":0,"name":"osd.0","type":"osd"}]}`,
		`{"nodes":[{"name":"osd.0","type":"osd"}]}`,
		`[{"pgid":"1.0","state":"active+clean"},{"pgid":"1.1","state":"stale+active"}]`,
		`{"pg_stats":[{"pgid":"1.0","state":"peering"}]}`, `{"pg_stats":null}`, `[{"pgid":"1.0","state":null}]`,
		`{"quorum_names":["a","b"],"monmap":{"mons":[{"name":"a"},{"name":"b"},{"name":"c"}]}}`,
		`{"quorum_names":null,"monmap":{"mons":[]}}`,
	)
	healthy := regexp.MustCompile(`^active\+clean$`)
	f.Fuzz(func(t *testing.T, raw []byte) {
		if status, checks, err := parseInspectHealth(raw); err == nil {
			require.NotEmpty(t, status)
			require.True(t, sort.StringsAreSorted(checks))
		}
		if osds, _, err := parseInspectOSDDump(raw); err == nil {
			require.True(t, sort.SliceIsSorted(osds, func(i, j int) bool { return osds[i].ID < osds[j].ID }))
		}
		if _, _, err := parseInspectTree(raw, []int{0}, nil); err == nil {
			require.False(t, treeHasNullIDs(raw), "a tree with a null id or child was read")
		}
		var facts nodemaint.CephFacts
		if err := countInspectPGs(raw, healthy, &facts); err == nil {
			require.LessOrEqual(t, facts.Inactive, facts.PGs)
			require.LessOrEqual(t, facts.Unhealthy, facts.PGs)
			require.LessOrEqual(t, len(facts.InactivePGs), nodemaint.MaxListed)
			var framed nodemaint.CephFacts
			require.NoError(t, countInspectPGs(append([]byte("\n "), raw...), healthy, &framed))
			require.Equal(t, facts.PGs, framed.PGs)
		}
		if monmap, quorum, err := parseInspectQuorum(raw); err == nil {
			require.NotEmpty(t, monmap)
			require.True(t, sort.StringsAreSorted(monmap))
			require.True(t, sort.StringsAreSorted(quorum))
		}
	})
}

// FuzzOKToStopVerdict: a verdict that is not OK always says why, in valid
// UTF-8 within its bound, and lists at most MaxListed PGs; a reply that is no
// JSON object with a boolean ok_to_stop leaves the command's own outcome.
func FuzzOKToStopVerdict(f *testing.F) {
	for _, seed := range append([]string{
		`{"ok_to_stop":true,"bad_become_inactive":[]}`, `{"ok_to_stop":false,"bad_become_inactive":["1.0","1.1"]}`,
		`{"ok_to_stop":null}`, `{"ok_to_stop":"true"}`, `{"bad_become_inactive":[null]}`,
	}, commonSeeds...) {
		f.Add([]byte(seed), "Error EBUSY: "+strings.Repeat("é", 300), true)
		f.Add([]byte(seed), "", false)
	}
	f.Fuzz(func(t *testing.T, body []byte, status string, succeeded bool) {
		v := okToStopVerdict("osd ok-to-stop", body, status, succeeded)
		require.LessOrEqual(t, len(v.BadPGs), nodemaint.MaxListed)
		if v.OK {
			require.Empty(t, v.Detail)
		} else {
			require.NotEmpty(t, v.Detail)
			require.True(t, utf8.ValidString(v.Detail))
			require.LessOrEqual(t, len(v.Detail), max(maxVerdictDetail, len("Ceph reports it is not safe to stop them")))
		}
		var doc struct {
			OK *bool `json:"ok_to_stop"`
		}
		if json.Unmarshal(body, &doc) != nil || doc.OK == nil {
			require.Equal(t, succeeded, v.OK, "a reply without a verdict decided it")
		}
	})
}

// safeToDestroyListsID is an oracle independent of osdSafeToDestroy: the reply
// is an object whose safe_to_destroy is a list holding id as a JSON integer.
// It decodes into a struct, as the guard does, so a key differing only in case
// and a repeated key resolve the same way for both.
func safeToDestroyListsID(body []byte, id int) bool {
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.UseNumber()
	var doc struct {
		Safe []any `json:"safe_to_destroy"`
	}
	if dec.Decode(&doc) != nil {
		return false
	}
	for _, v := range doc.Safe {
		if n, ok := v.(json.Number); ok && n.String() == jsonInt(id) {
			return true
		}
	}
	return false
}

func jsonInt(n int) string { b, _ := json.Marshal(n); return string(b) }

// quorumKeepsMajority is an oracle independent of monRemovalKeepsQuorum:
// after removing name, the distinct monmap members in quorum other than name
// are a majority of the remaining monmap, and name is in it.
func quorumKeepsMajority(body []byte, name string) bool {
	var status struct {
		QuorumNames []string `json:"quorum_names"`
		MonMap      struct {
			Mons []struct {
				Name string `json:"name"`
			} `json:"mons"`
		} `json:"monmap"`
	}
	if json.Unmarshal(body, &status) != nil {
		return false
	}
	monmap := map[string]bool{}
	for _, m := range status.MonMap.Mons {
		monmap[m.Name] = true
	}
	if !monmap[name] || len(monmap) != len(status.MonMap.Mons) {
		return false
	}
	left := map[string]bool{}
	for _, q := range status.QuorumNames {
		if q != name && monmap[q] {
			left[q] = true
		}
	}
	remaining := len(monmap) - 1
	return remaining >= 1 && len(left) >= remaining/2+1
}

// FuzzIrreversibleGuardsFailClosed: osd_destroy and mon_remove run only on a
// reply that proves them safe. A null id in safe_to_destroy is no id
// (2026-11-19 A10@p4); a repeated or unknown quorum name is no majority.
func FuzzIrreversibleGuardsFailClosed(f *testing.F) {
	for _, seed := range append([]string{
		`{"safe_to_destroy":[3]}`, `{"safe_to_destroy":[null]}`, `{"safe_to_destroy":null}`, `{"safe_to_destroy":["3"]}`,
		`{"safe_to_destroy":[3.0]}`, `{"safe_to_destroy":[3e0]}`, `{"safe_to_destroy":[0]}`,
		`{"Safe_To_Destroy":[3]}`, `{"safe_to_destroy":[4],"SAFE_TO_DESTROY":[3]}`,
		`{"quorum_names":["a","b","c"],"monmap":{"mons":[{"name":"a"},{"name":"b"},{"name":"c"}]}}`,
		`{"quorum_names":["b","b","b"],"monmap":{"mons":[{"name":"a"},{"name":"b"},{"name":"c"}]}}`,
		`{"quorum_names":["b","x"],"monmap":{"mons":[{"name":"a"},{"name":"b"},{"name":"c"}]}}`,
		`{"quorum_names":["b","c"],"monmap":{"mons":[{"name":"a"},{"name":"a"},{"name":"b"},{"name":"c"}]}}`,
	}, commonSeeds...) {
		f.Add([]byte(seed))
	}
	f.Fuzz(func(t *testing.T, body []byte) {
		mock := newMockCephClient(CephConnInfo{})
		mock.monByPrefix = map[string][]byte{"osd safe-to-destroy": body, "quorum_status": body}
		if err := osdSafeToDestroy(context.Background(), mock, "osd_destroy", map[string]any{"id": 3}); err == nil {
			require.True(t, safeToDestroyListsID(body, 3), "osd_destroy admitted on %q", body)
		}
		if err := monRemovalKeepsQuorum(context.Background(), mock, "mon_remove", map[string]any{"name": "a"}); err == nil {
			require.True(t, quorumKeepsMajority(body, "a"), "mon_remove admitted on %q", body)
		}
	})
}

// FuzzSubvolumeGroupNumbers: bytes_used is required and never null (2026-11-18
// A005); no figure read is NaN or Inf, which json.Marshal refuses, so the
// groups document always encodes.
func FuzzSubvolumeGroupNumbers(f *testing.F) {
	addFramed(f, commonSeeds...)
	addFramed(f,
		`{"bytes_used":1024,"bytes_quota":"infinite","bytes_pcent":"undefined","data_pool":"fs-data0"}`,
		`{"bytes_used":"2048","bytes_quota":4096,"bytes_pcent":"50.00"}`,
		`{"bytes_used":null}`, `{"bytes_quota":10}`, `{"bytes_used":1,"bytes_quota":null,"bytes_pcent":null}`,
		`{"bytes_used":1,"bytes_pcent":"NaN"}`, `{"bytes_used":1,"bytes_pcent":"Inf"}`,
		`{"bytes_used":1,"bytes_pcent":"+Inf"}`, `{"bytes_used":1,"bytes_pcent":"-Inf"}`,
		`{"bytes_used":"NaN"}`, `{"bytes_used":-1}`, `{"bytes_used":1.5}`, `{"bytes_used":"18446744073709551616"}`,
	)
	f.Fuzz(func(t *testing.T, raw []byte) {
		info, err := parseGroupInfo(raw)
		if err != nil {
			require.Nil(t, info)
			return
		}
		var doc struct {
			BytesUsed json.RawMessage `json:"bytes_used"`
		}
		require.NoError(t, json.Unmarshal(bytes.TrimSpace(raw), &doc))
		require.NotEmpty(t, doc.BytesUsed, "a group was read without bytes_used")
		require.NotEqual(t, "null", strings.TrimSpace(string(doc.BytesUsed)))
		if info.bytesPcent != nil {
			require.False(t, math.IsNaN(*info.bytesPcent) || math.IsInf(*info.bytesPcent, 0))
		}
		_, err = json.Marshal(map[string]any{"used": info.bytesUsed, "quota": info.bytesQuota, "pcent": info.bytesPcent})
		require.NoError(t, err)
	})
}

// FuzzReplayDescription: whatever a mirror site's description holds, its
// replay fields encode: "NaN" and "Inf" are numbers to ParseFloat and not to
// json.Marshal, which would drop the whole mirroring observation.
func FuzzReplayDescription(f *testing.F) {
	for _, seed := range []string{
		`replaying, {"replay_state":"idle","remote_snapshot_timestamp":1700000100,"local_snapshot_timestamp":"1700000000","bytes_per_second":12.5,"entries_behind_primary":42}`,
		`{"bytes_per_second":"NaN"}`, `{"bytes_per_second":"+Inf","entries_behind_primary":"-Inf"}`,
		`{"local_snapshot_timestamp":"1e30","remote_snapshot_timestamp":-9.3e18}`, `{"entries_behind_primary":null}`,
		`stopped`, `} {`, `{"replay_state":5}`,
	} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, description string) {
		r := parseReplay(description)
		if r == nil {
			return
		}
		_, err := json.Marshal(r)
		require.NoError(t, err)
		if r.BytesPerSecond != nil {
			require.False(t, math.IsNaN(*r.BytesPerSecond) || math.IsInf(*r.BytesPerSecond, 0))
		}
	})
}

// FuzzMirrorDaemonReplies: the service dump, the daemons' status, the mgr dump
// and a monitor's sessions are read into daemon clients or refused, whatever they hold: every
// client has a kind, and a manager client an address. (A client with neither
// id nor address matches no consumer: consumers.go requires a non-zero id.)
func FuzzMirrorDaemonReplies(f *testing.F) {
	addFramed(f, commonSeeds...)
	addFramed(f,
		`{"services":{"rbd-mirror":{"daemons":{"summary":"","4151":{"gid":4151,"addr":"10.0.0.1:0/1","metadata":{"instance_id":"4151"}}}}}}`,
		`{"services":{"rbd-mirror":{"daemons":{"4151":{"gid":null,"addr":null}}}}}`,
		`{"services":{"rbd-mirror":{"daemons":{"x":{"metadata":{"instance_id":"x"}}}}}}`,
		`{"rbd-mirror":{"4151":{"status":{"json":"{\"1\":{\"instance_id\":\"4200\"},\"2\":{\"instance_id\":null},\"3\":{\"instance_id\":\"0\"}}"}}}}`,
		`{"active_clients":[{"addrvec":[{"addr":"10.0.0.2:6800","nonce":1}]},{"addrvec":null},{"addrvec":[{"addr":""}]}]}`,
		`[{"entity_name":"client.rbd-mirror.a","global_id":4300,"addrs":{"addrvec":[{"addr":"10.0.0.3:0","nonce":7}]}},{"entity_name":"client.admin"}]`,
		`{"sessions":[{"entity_name":"mgr.x","global_id":null}]}`,
	)
	kinds := func(t *testing.T, clients []cephcontract.DaemonClient) {
		for _, c := range clients {
			require.NotEmpty(t, c.Kind)
		}
	}
	f.Fuzz(func(t *testing.T, raw []byte) {
		if out, err := serviceMirrorDaemons(raw); err == nil {
			kinds(t, out)
		}
		for _, c := range poolReplayers(raw) {
			require.Equal(t, cephcontract.DaemonKindRBDMirror, c.Kind)
			require.NotZero(t, c.GlobalID)
		}
		if out, err := mgrClients(raw); err == nil {
			kinds(t, out)
			for _, c := range out {
				require.NotEmpty(t, c.Addrs)
			}
		}
		kinds(t, sessionDaemons(raw))
	})
}

// Found by FuzzOKToStopVerdict: Ceph's status is bytes, and an invalid UTF-8
// sequence reached the verdict's detail untouched when it needed no cut.
func TestOKToStopDetailIsValidUTF8(t *testing.T) {
	for _, status := range []string{"\xb9", "EBUSY \xff\xfe", strings.Repeat("é", 200) + "\xb9"} {
		v := okToStopVerdict("osd ok-to-stop", []byte("0"), status, false)
		require.False(t, v.OK)
		require.True(t, utf8.ValidString(v.Detail), "%q", v.Detail)
		require.LessOrEqual(t, len(v.Detail), maxVerdictDetail)
	}
}
