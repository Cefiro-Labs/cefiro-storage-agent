package ceph

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/cephcontract"

	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/nodemaint"
)

// errnoEBUSY is what `osd|mon|mds ok-to-stop` answer, with the reason in the
// status line (and, for `osd ok-to-stop`, a JSON body), when the stop is unsafe.
const errnoEBUSY = 16

const (
	maxInspectOSDs   = 4096
	maxInspectNames  = 256
	maxInspectRegex  = 1024
	maxVerdictDetail = 256
)

// buildNodeMaintenanceInspect validates the argument of
// node_maintenance_inspect: "request", a nodemaint.InspectRequest in JSON. The
// command it builds holds the normalized request.
func buildNodeMaintenanceInspect(a map[string]string) (map[string]any, error) {
	for key := range a {
		if key != "request" {
			return nil, fmt.Errorf("%s accepts no %q argument", nodemaint.InspectOperation, key)
		}
	}
	raw := strings.TrimSpace(a["request"])
	if raw == "" {
		return nil, fmt.Errorf("missing %q", "request")
	}
	var req nodemaint.InspectRequest
	decoder := json.NewDecoder(strings.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&req); err != nil {
		return nil, fmt.Errorf("request is not a valid inspection request: %w", err)
	}
	if _, err := decoder.Token(); !errors.Is(err, io.EOF) {
		return nil, fmt.Errorf("request has trailing data")
	}
	if len(req.OSDs) > maxInspectOSDs || len(req.Mons) > maxInspectNames || len(req.MDS) > maxInspectNames {
		return nil, fmt.Errorf("request names too many daemons")
	}
	for _, id := range req.OSDs {
		if id < 0 {
			return nil, fmt.Errorf("invalid OSD id %d", id)
		}
	}
	for _, name := range append(slices.Clone(req.Mons), req.MDS...) {
		if len(name) > 128 || !cephNamePattern.MatchString(name) {
			return nil, fmt.Errorf("invalid daemon name %q", name)
		}
	}
	if req.MonitorQuorumOnly {
		if len(req.Mons) != 1 || len(req.MDS) != 0 || len(req.OSDs) != 0 || req.PGHealthyRegex != "" {
			return nil, fmt.Errorf("monitor_quorum_only requires exactly one monitor")
		}
		return map[string]any{"request": req}, nil
	}
	req.PGHealthyRegex = strings.TrimSpace(req.PGHealthyRegex)
	if req.PGHealthyRegex == "" {
		req.PGHealthyRegex = nodemaint.DefaultPGHealthyRegex
	}
	if len(req.PGHealthyRegex) > maxInspectRegex {
		return nil, fmt.Errorf("pg_healthy_regex is too long")
	}
	if _, err := regexp.Compile(req.PGHealthyRegex); err != nil {
		return nil, fmt.Errorf("pg_healthy_regex does not compile: %w", err)
	}
	if req.OSDs == nil {
		req.OSDs = []int{}
	}
	if req.Mons == nil {
		req.Mons = []string{}
	}
	if req.MDS == nil {
		req.MDS = []string{}
	}
	return map[string]any{"request": req}, nil
}

// inspectNodeMaintenance reads, on one connection, what the node maintenance
// plan and its settling and recovery checks need (docs/specs/node-maintenance.md
// criteria 2 to 4, 10, 18 and 26). It changes nothing. A query that fails or
// answers something unreadable fails the whole inspection: a missing fact is
// never read as a healthy one.
func inspectNodeMaintenance(ctx context.Context, client CephAdminClient, cmd map[string]any) (string, error) {
	req, ok := cmd["request"].(nodemaint.InspectRequest)
	if !ok {
		return "", cephcontract.NotStarted("%s: the command carries no request", nodemaint.InspectOperation)
	}
	if req.MonitorQuorumOnly {
		var facts nodemaint.CephFacts
		if err := readInspectQuorum(ctx, client, &facts); err != nil {
			return "", err
		}
		if slices.Contains(facts.Quorum, req.Mons[0]) {
			if err := askNodeVerdicts(ctx, client, req, &facts); err != nil {
				return "", err
			}
		}
		out, err := json.Marshal(facts)
		return string(out), err
	}
	pgHealthy, err := regexp.Compile(req.PGHealthyRegex)
	if err != nil {
		return "", cephcontract.NotStarted("%s: pg_healthy_regex does not compile: %w", nodemaint.InspectOperation, err)
	}
	facts := nodemaint.CephFacts{
		Checks: []string{}, OSDs: []nodemaint.OSDState{}, HoldBuckets: []string{}, InactivePGs: []string{},
		MonMap: []string{}, Quorum: []string{},
	}

	health, err := queryNodeMaintenance(ctx, client, "Ceph health", map[string]any{"prefix": "health", "detail": "detail"})
	if err != nil {
		return "", err
	}
	if facts.Health, facts.Checks, err = parseInspectHealth(health); err != nil {
		return "", err
	}

	if err := askNodeVerdicts(ctx, client, req, &facts); err != nil {
		return "", err
	}

	osdDump, err := queryNodeMaintenance(ctx, client, "Ceph OSD map", map[string]any{"prefix": "osd dump"})
	if err != nil {
		return "", err
	}
	var flags map[string][]string
	if facts.OSDs, flags, err = parseInspectOSDDump(osdDump); err != nil {
		return "", err
	}
	if len(req.OSDs) > 0 {
		tree, err := queryNodeMaintenance(ctx, client, "Ceph CRUSH tree", map[string]any{"prefix": "osd tree"})
		if err != nil {
			return "", err
		}
		if facts.HoldBuckets, facts.HostBucket, err = parseInspectTree(tree, req.OSDs, flags); err != nil {
			return "", err
		}
	}

	pgs, err := queryNodeMaintenance(ctx, client, "Ceph placement group list", map[string]any{"prefix": "pg dump", "dumpcontents": []string{"pgs_brief"}})
	if err != nil {
		return "", err
	}
	if err := countInspectPGs(pgs, pgHealthy, &facts); err != nil {
		return "", err
	}

	if err := readInspectQuorum(ctx, client, &facts); err != nil {
		return "", err
	}
	if facts.MonOkToStop != nil {
		facts.MonOkToStop.Remaining = quorumAfterStop(facts.Quorum, req.Mons)
	}

	mgr, err := queryNodeMaintenance(ctx, client, "Ceph manager map", map[string]any{"prefix": "mgr dump"})
	if err != nil {
		return "", err
	}
	var mgrDump struct {
		Active   string            `json:"active_name"`
		Standbys []json.RawMessage `json:"standbys"`
	}
	if json.Unmarshal(mgr, &mgrDump) != nil {
		return "", fmt.Errorf("the Ceph manager map is unreadable")
	}
	facts.MgrActive, facts.MgrStandbys = mgrDump.Active, len(mgrDump.Standbys)

	out, err := json.Marshal(facts)
	return string(out), err
}

func readInspectQuorum(ctx context.Context, client CephAdminClient, facts *nodemaint.CephFacts) error {
	raw, err := queryNodeMaintenance(ctx, client, "Ceph monitor quorum", map[string]any{"prefix": "quorum_status"})
	if err != nil {
		return err
	}
	facts.MonMap, facts.Quorum, err = parseInspectQuorum(raw)
	return err
}

// askNodeVerdicts asks Ceph whether the requested OSDs (in one call), monitors
// (in one call) and each MDS can stop.
func askNodeVerdicts(ctx context.Context, client CephAdminClient, req nodemaint.InspectRequest, facts *nodemaint.CephFacts) error {
	if len(req.OSDs) > 0 {
		ids := make([]string, len(req.OSDs))
		for i, id := range req.OSDs {
			ids[i] = strconv.Itoa(id)
		}
		verdict, err := askOkToStop(ctx, client, "osd ok-to-stop", ids)
		if err != nil {
			return err
		}
		facts.OSDOkToStop = verdict
	}
	if len(req.Mons) > 0 {
		verdict, err := askOkToStop(ctx, client, "mon ok-to-stop", req.Mons)
		if err != nil {
			return err
		}
		facts.MonOkToStop = verdict
	}
	for _, name := range req.MDS {
		verdict, err := askOkToStop(ctx, client, "mds ok-to-stop", []string{name})
		if err != nil {
			return err
		}
		if facts.MDSOkToStop == nil {
			facts.MDSOkToStop = map[string]nodemaint.Verdict{}
		}
		facts.MDSOkToStop[name] = *verdict
	}
	return nil
}

// queryNodeMaintenance sends one read and describes a failure from its error
// code alone.
func queryNodeMaintenance(ctx context.Context, client CephAdminClient, what string, command map[string]any) ([]byte, error) {
	out, _, err := cephCommand(ctx, client, command)
	if err != nil {
		return nil, cephxQueryError(what, err)
	}
	return out, nil
}

// askOkToStop sends an ok-to-stop question. Ceph answers "no" with EBUSY, the
// reason in the status line and, for OSDs, a JSON body: that is a verdict, not
// a failure. Any other error, or an answer that is neither, fails.
func askOkToStop(ctx context.Context, client CephAdminClient, prefix string, ids []string) (*nodemaint.Verdict, error) {
	what := "Ceph " + prefix
	body, status, err := cephCommand(ctx, client, map[string]any{"prefix": prefix, "ids": ids})
	if err == nil {
		return okToStopVerdict(prefix, body, status, true), nil
	}
	switch {
	case json.Valid(body):
		return okToStopVerdict(prefix, body, status, false), nil
	case cephcontract.HasErrno(err, errnoEBUSY):
		return okToStopVerdict(prefix, nil, status, false), nil
	}
	return nil, cephxQueryError(what, err)
}

func okToStopVerdict(prefix string, body []byte, status string, succeeded bool) *nodemaint.Verdict {
	v := &nodemaint.Verdict{OK: succeeded}
	if prefix == "osd ok-to-stop" {
		var doc struct {
			OkToStop *bool    `json:"ok_to_stop"`
			Bad      []string `json:"bad_become_inactive"`
		}
		if json.Unmarshal(body, &doc) == nil {
			if doc.OkToStop != nil {
				v.OK = *doc.OkToStop
			} else if !succeeded {
				v.OK = false
			}
			v.BadPGs, v.More = capNames(doc.Bad)
		}
	}
	if !v.OK {
		v.Detail = truncateText(strings.TrimSpace(status), maxVerdictDetail)
		if v.Detail == "" {
			v.Detail = "Ceph reports it is not safe to stop them"
		}
	}
	return v
}

// capNames sorts names and keeps the first MaxListed.
func capNames(names []string) (listed []string, more int) {
	sorted := slices.Clone(names)
	sort.Strings(sorted)
	if len(sorted) > nodemaint.MaxListed {
		return sorted[:nodemaint.MaxListed], len(sorted) - nodemaint.MaxListed
	}
	return sorted, 0
}

// truncateText is s as valid UTF-8, cut to at most max bytes without splitting
// a character. Ceph's status text is bytes: an invalid sequence becomes U+FFFD
// rather than reaching the verdict a person reads.
func truncateText(s string, max int) string {
	s = strings.ToValidUTF8(s, "\uFFFD")
	if len(s) <= max {
		return s
	}
	s = s[:max]
	for !utf8.ValidString(s) {
		s = s[:len(s)-1]
	}
	return s
}

func parseInspectHealth(raw []byte) (string, []string, error) {
	var h struct {
		Status string                     `json:"status"`
		Checks map[string]json.RawMessage `json:"checks"`
	}
	if json.Unmarshal(raw, &h) != nil || h.Status == "" {
		return "", nil, fmt.Errorf("the Ceph health reply is unreadable")
	}
	checks := []string{}
	for code, entry := range h.Checks {
		var check struct {
			Muted bool `json:"muted"`
		}
		if json.Unmarshal(entry, &check) == nil && check.Muted {
			continue
		}
		checks = append(checks, code)
	}
	sort.Strings(checks)
	return h.Status, checks, nil
}

func parseInspectOSDDump(raw []byte) ([]nodemaint.OSDState, map[string][]string, error) {
	var dump struct {
		OSDs *[]struct {
			OSD *int `json:"osd"`
			Up  *int `json:"up"`
			In  *int `json:"in"`
		} `json:"osds"`
		Flags map[string][]string `json:"crush_node_flags"`
	}
	if json.Unmarshal(raw, &dump) != nil || dump.OSDs == nil {
		return nil, nil, fmt.Errorf("the Ceph OSD map is unreadable")
	}
	osds := make([]nodemaint.OSDState, 0, len(*dump.OSDs))
	for _, o := range *dump.OSDs {
		if o.OSD == nil || *o.OSD < 0 || o.Up == nil || o.In == nil {
			return nil, nil, fmt.Errorf("the Ceph OSD map is unreadable")
		}
		if (*o.Up != 0 && *o.Up != 1) || (*o.In != 0 && *o.In != 1) {
			return nil, nil, fmt.Errorf("osd.%d has an invalid up or in state in the Ceph OSD map", *o.OSD)
		}
		osds = append(osds, nodemaint.OSDState{ID: *o.OSD, Up: *o.Up != 0, In: *o.In != 0})
	}
	sort.Slice(osds, func(i, j int) bool { return osds[i].ID < osds[j].ID })
	for i := 1; i < len(osds); i++ {
		if osds[i-1].ID == osds[i].ID {
			return nil, nil, fmt.Errorf("osd.%d appears twice in the Ceph OSD map", osds[i].ID)
		}
	}
	return osds, dump.Flags, nil
}

// parseInspectTree finds the CRUSH ancestors of the requested OSDs that carry
// noout, and the host bucket of the first requested OSD. An OSD missing from the
// tree fails the inspection: its failure domain would be unknown. So does a
// node whose id, or one of whose children, is null or absent: decoded as 0 it
// would name osd.0 and hand it another OSD's host.
func parseInspectTree(raw []byte, osds []int, flags map[string][]string) (holds []string, host string, err error) {
	var tree struct {
		Nodes []struct {
			ID       *int   `json:"id"`
			Name     string `json:"name"`
			Type     string `json:"type"`
			Children []*int `json:"children"`
		} `json:"nodes"`
	}
	if json.Unmarshal(raw, &tree) != nil || tree.Nodes == nil {
		return nil, "", fmt.Errorf("the Ceph CRUSH tree is unreadable")
	}
	type node struct{ name, kind string }
	byID := map[int]node{}
	parent := map[int]int{}
	for _, n := range tree.Nodes {
		if n.ID == nil {
			return nil, "", fmt.Errorf("the Ceph CRUSH tree is unreadable")
		}
		byID[*n.ID] = node{n.Name, n.Type}
		for _, child := range n.Children {
			if child == nil {
				return nil, "", fmt.Errorf("the Ceph CRUSH tree is unreadable")
			}
			parent[*child] = *n.ID
		}
	}
	idOf := map[string]int{}
	for id, n := range byID {
		idOf[n.name] = id
	}
	seen := map[string]bool{}
	holds = []string{}
	for i, osd := range osds {
		id, found := idOf["osd."+strconv.Itoa(osd)]
		if !found {
			return nil, "", cephcontract.Answered(fmt.Errorf("osd.%d is not in the Ceph CRUSH tree", osd))
		}
		firstHost := true
		for steps := 0; steps <= len(byID); steps++ {
			up, hasParent := parent[id]
			if !hasParent {
				break
			}
			id = up
			bucket := byID[id]
			if i == 0 && firstHost && bucket.kind == "host" {
				host, firstHost = bucket.name, false
			}
			if !seen[bucket.name] && slices.Contains(flags[bucket.name], "noout") {
				seen[bucket.name] = true
				holds = append(holds, bucket.name)
			}
		}
	}
	sort.Strings(holds)
	return holds, host, nil
}

// countInspectPGs counts the placement groups of a `pg dump pgs_brief` reply:
// all of them, the inactive ones (no active state, or stale) and the ones that
// do not match the healthy pattern.
func countInspectPGs(raw []byte, healthy *regexp.Regexp, facts *nodemaint.CephFacts) error {
	type brief struct {
		PGID  string `json:"pgid"`
		State string `json:"state"`
	}
	var briefs []brief
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) > 0 && trimmed[0] == '[' {
		if json.Unmarshal(trimmed, &briefs) != nil {
			return fmt.Errorf("the Ceph placement group list is unreadable")
		}
	} else {
		var wrapped struct {
			PGStats *[]brief `json:"pg_stats"`
		}
		if json.Unmarshal(trimmed, &wrapped) != nil || wrapped.PGStats == nil {
			return fmt.Errorf("the Ceph placement group list is unreadable")
		}
		briefs = *wrapped.PGStats
	}
	var inactive []string
	for _, pg := range briefs {
		if pg.PGID == "" || pg.State == "" {
			return fmt.Errorf("the Ceph placement group list is unreadable")
		}
		tokens := strings.Split(pg.State, "+")
		if !slices.Contains(tokens, "active") || slices.Contains(tokens, "stale") {
			inactive = append(inactive, pg.PGID)
		}
		if !healthy.MatchString(pg.State) {
			facts.Unhealthy++
		}
	}
	facts.PGs, facts.Inactive = len(briefs), len(inactive)
	listed, _ := capNames(inactive)
	facts.InactivePGs = listed
	return nil
}

func parseInspectQuorum(raw []byte) (monmap, quorum []string, err error) {
	var status struct {
		QuorumNames []string `json:"quorum_names"`
		MonMap      struct {
			Mons []struct {
				Name string `json:"name"`
			} `json:"mons"`
		} `json:"monmap"`
	}
	if json.Unmarshal(raw, &status) != nil || len(status.MonMap.Mons) == 0 {
		return nil, nil, fmt.Errorf("the Ceph monitor quorum reply is unreadable")
	}
	monmap = []string{}
	for _, m := range status.MonMap.Mons {
		monmap = append(monmap, m.Name)
	}
	quorum = append([]string{}, status.QuorumNames...)
	sort.Strings(monmap)
	sort.Strings(quorum)
	return monmap, quorum, nil
}

// quorumAfterStop is how many monitors stay in quorum once the stopped ones go.
func quorumAfterStop(quorum, stopped []string) int {
	n := 0
	for _, name := range quorum {
		if !slices.Contains(stopped, name) {
			n++
		}
	}
	return n
}
