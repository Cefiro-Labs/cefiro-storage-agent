package failover

import (
	"fmt"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/mirroring"
)

// mirroringCapability is the capability of the mirroring read (mirroring.md).
const mirroringCapability = "ceph-mirroring-v1"

// side returns a group side of the facts by its name (home or peer).
func (f Facts) side(name string) Side {
	if name == SidePeer {
		return f.Peer
	}
	return f.Home
}

// groupValue is the group label of the facts' two clusters.
func (f Facts) groupValue() string { return GroupValue(f.Home.Cluster.FSID, f.Peer.Cluster.FSID) }

// namesClash says the two clusters of the group carry the same CephCluster name (Rook's default is rook-ceph on
// both).
func (f Facts) namesClash() bool { return f.Home.Cluster.Name == f.Peer.Cluster.Name }

// agentIdent names a side's agent: its name, or the start of its ID when the name is empty.
func agentIdent(s Side) string {
	if s.Agent.Name != "" {
		return s.Agent.Name
	}
	if len(s.Agent.ID) > 8 {
		return s.Agent.ID[:8]
	}
	return s.Agent.ID
}

// label names a side in a note or a blocker: its cluster, which of the group's two sides it is and the agent
// that reports it, so two clusters with one name stay apart ("cluster rook-ceph (home side, agent lab-1)").
func (f Facts) label(name string) string {
	s := f.side(name)
	side := SideHome
	if name == SidePeer {
		side = SidePeer
	}
	if id := agentIdent(s); id != "" {
		return fmt.Sprintf("cluster %s (%s side, agent %s)", s.Cluster.Name, side, id)
	}
	return fmt.Sprintf("cluster %s (%s side)", s.Cluster.Name, side)
}

// labelCap is label at the start of a sentence.
func (f Facts) labelCap(name string) string {
	l := f.label(name)
	return strings.ToUpper(l[:1]) + l[1:]
}

// typedName is what the member types to name a side: the cluster's name, which is what the approval has always
// asked for; only when both clusters carry that name it is "<cluster>@<agent>", the one the plan shows, so the
// typed text names one side.
func (f Facts) typedName(name string) string {
	s := f.side(name)
	if !f.namesClash() {
		return s.Cluster.Name
	}
	return s.Cluster.Name + "@" + f.agentTyped(name)
}

// agentTyped is the agent part of typedName: the agent's name, or the start of its ID when the two agents share
// a name.
func (f Facts) agentTyped(name string) string {
	s, o := f.side(name), f.Home
	if name != SidePeer {
		o = f.Peer
	}
	if s.Agent.Name == "" || s.Agent.Name == o.Agent.Name {
		if len(s.Agent.ID) > 8 {
			return s.Agent.ID[:8]
		}
		return s.Agent.ID
	}
	return s.Agent.Name
}

func clusterRef(s Side) ClusterRef {
	return ClusterRef{AgentID: s.Agent.ID, ClusterID: s.Cluster.ID, Name: s.Cluster.Name, FSID: s.Cluster.FSID, ProjectID: s.Agent.ProjectID, UID: s.Cluster.UID}
}

// cefiroReps are a side's replications of the group with Cefiro's labels, by
// the claim they replicate.
func (s Side) cefiroReps(group string) map[string]ReplicationFacts {
	out := map[string]ReplicationFacts{}
	for _, r := range s.Replications {
		if HasCefiroLabels(r.Labels, group) && r.DataSource != "" {
			if _, dup := out[r.DataSource]; !dup {
				out[r.DataSource] = r
			}
		}
	}
	return out
}

func (s Side) claim(name string) (ClaimFacts, bool) {
	for _, c := range s.Claims {
		if c.Name == name {
			return c, true
		}
	}
	return ClaimFacts{}, false
}

func hasCapability(a AgentFacts, c string) bool { return slices.Contains(a.Capabilities, c) }

func fsidPrefix(fsid string) string {
	if !ValidFSID(fsid) {
		return ""
	}
	return fsid[:8]
}

// DiscoverGroups lists the groups of an organization (criterion 5): one per
// namespace of a cluster with a claim on a pool another cluster of the
// organization pulls (one per such cluster), or with a Cefiro replication
// whose label names that cluster as its home. A replication on the peer of a
// group belongs to the home's group, never to a group of its own.
func DiscoverGroups(clusters []ClusterIndex) []GroupKey {
	d := newDiscovery(clusters)
	for hi, h := range clusters {
		for ns, idx := range h.Namespaces {
			d.addClaimPools(hi, h, ns, idx)
			own := fsidPrefix(h.FSID)
			if own == "" {
				continue
			}
			if ui, ok := d.unique(own); !ok || ui != hi {
				continue
			}
			d.addLabels(hi, own, ns, idx)
		}
	}
	sort.Slice(d.out, func(i, j int) bool {
		a, b := d.out[i], d.out[j]
		if a.HomeClusterID != b.HomeClusterID {
			return a.HomeClusterID < b.HomeClusterID
		}
		if a.Namespace != b.Namespace {
			return a.Namespace < b.Namespace
		}
		return a.PeerClusterID < b.PeerClusterID
	})
	return d.out
}

// discovery is the state DiscoverGroups accumulates: the lookups of the
// organization's clusters and the groups found so far.
type discovery struct {
	clusters    []ClusterIndex
	byFSID      map[string]int
	prefixCount map[string]int
	prefixIdx   map[string]int
	seen        map[GroupKey]bool
	out         []GroupKey
}

func newDiscovery(clusters []ClusterIndex) *discovery {
	d := &discovery{clusters: clusters, byFSID: map[string]int{}, prefixCount: map[string]int{},
		prefixIdx: map[string]int{}, seen: map[GroupKey]bool{}}
	for i, c := range clusters {
		d.byFSID[c.FSID] = i
		if p := fsidPrefix(c.FSID); p != "" {
			d.prefixCount[p]++
			d.prefixIdx[p] = i
		}
	}
	return d
}

// unique is the cluster a prefix names, none when two clusters share it.
func (d *discovery) unique(prefix string) (int, bool) {
	if d.prefixCount[prefix] != 1 {
		return 0, false
	}
	return d.prefixIdx[prefix], true
}

func (d *discovery) add(h, p int, ns string) {
	if h == p {
		return
	}
	// Two Ceph clusters of one agent share a Kubernetes cluster: there is no
	// other cluster to move the application to, and the group's routes, which
	// ask for a peer agent, answer 404 for it (lab trial of 2026-11-12).
	if a := d.clusters[h].AgentID; a != "" && a == d.clusters[p].AgentID {
		return
	}
	k := GroupKey{HomeClusterID: d.clusters[h].ClusterID, Namespace: ns, PeerClusterID: d.clusters[p].ClusterID}
	if !d.seen[k] {
		d.seen[k] = true
		d.out = append(d.out, k)
	}
}

// addClaimPools adds the groups of the namespace's claims on a pool another
// cluster of the organization pulls.
func (d *discovery) addClaimPools(hi int, h ClusterIndex, ns string, idx NamespaceIndex) {
	for _, pool := range idx.ClaimPools {
		for _, fsid := range h.PulledBy[pool] {
			if pi, ok := d.byFSID[fsid]; ok {
				d.add(hi, pi, ns)
			}
		}
	}
}

// addLabels adds the groups of the namespace's Cefiro replication labels.
func (d *discovery) addLabels(hi int, own, ns string, idx NamespaceIndex) {
	for _, label := range idx.GroupLabels {
		h8, p8, ok := GroupSides(label)
		if !ok {
			continue
		}
		if h8 == own {
			if pi, ok := d.unique(p8); ok {
				d.add(hi, pi, ns)
			}
		} else if p8 != own {
			// A label of another pair, restored here: this cluster is neither side.
			continue
		} else if home, ok := d.unique(h8); ok {
			d.add(home, hi, ns)
		}
	}
}

func anyPrimary(reps map[string]ReplicationFacts) bool {
	for _, r := range reps {
		if r.State == StatePrimary {
			return true
		}
	}
	return false
}

// lastFailover preserves the promotion and fence across unrelated runs.
func lastFailover(f Facts) *Run {
	r := f.LastMove
	if r == nil {
		r = f.LastRun
	}
	if r == nil || r.Action != GroupFailover || r.Outcome != RunSucceeded || r.Home.ReplacedBy(f.Home.Cluster) || r.Peer.ReplacedBy(f.Peer.Cluster) {
		return nil
	}
	return r
}

// activeSide is the side whose Cefiro replications are primary; on a split the
// side the last succeeded failover promoted, else the home.
func activeSide(f Facts, home, peer map[string]ReplicationFacts) string {
	hp, pp := anyPrimary(home), anyPrimary(peer)
	switch {
	case hp && pp:
		if lf := lastFailover(f); lf != nil && (lf.Target == SideHome || lf.Target == SidePeer) {
			return lf.Target
		}
		return SideHome
	case pp:
		return SidePeer
	default:
		return SideHome
	}
}

// poolOf is the pool, RADOS namespace and image of a claim: from the record
// when there is one, else from the StorageClass.
func poolOf(sc StorageClassFacts, scOK bool, rec *RecoveryRecord) (pool, ns, image string) {
	if rec != nil {
		return rec.Pool, rec.RadosNamespace, rec.Image
	}
	if scOK {
		return sc.Pool, sc.RadosNamespace, ""
	}
	return "", "", ""
}

func coverage(a, o Side, c ClaimFacts, group string, areps map[string]ReplicationFacts) string {
	for _, r := range a.Replications {
		if r.DataSource == c.Name && !HasCefiroLabels(r.Labels, group) {
			return CoverageOutsideCefiro
		}
	}
	if c.VolumeName == "" || c.Phase != "Bound" {
		return CoverageNoVolume
	}
	sc, ok := a.StorageClasses[c.StorageClass]
	if !ok || !IsRBDDriver(sc.Provisioner) {
		return CoverageNotRBD
	}
	rep, hasRep := areps[c.Name]
	var rec *RecoveryRecord
	if hasRep {
		rec = rep.Recovery
	}
	pool, _, _ := poolOf(sc, true, rec)
	pf, ok := a.Pools[pool]
	if !ok || pf.Mode == "" || len(pf.PulledBy) == 0 {
		return CoverageNotMirrored
	}
	if !slices.Contains(pf.PulledBy, o.Cluster.FSID) {
		return CoverageOtherPeer
	}
	if hasRep && rep.Recovery != nil {
		return CoverageCovered
	}
	return CoverageCoverable
}

func imgOf(s Side, rec *RecoveryRecord) (ImageFacts, bool) {
	if rec == nil {
		return ImageFacts{}, false
	}
	im, ok := s.Images[ImageKey(rec.Pool, rec.RadosNamespace, rec.Image)]
	return im, ok
}

func copyRep(r ReplicationFacts) *ReplicationFacts { return &r }

// BuildGroup derives a group's claims, coverage, active side and state from
// its facts (criteria 6 to 9).
func BuildGroup(key GroupKey, f Facts) Group {
	label := f.groupValue()
	hreps, preps := f.Home.cefiroReps(label), f.Peer.cefiroReps(label)
	active := activeSide(f, hreps, preps)
	a, o := f.side(active), f.side(Other(active))
	areps, oreps := a.cefiroReps(label), o.cefiroReps(label)

	g := Group{Key: key, Label: label, Namespace: f.Namespace, Home: clusterRef(f.Home), Peer: clusterRef(f.Peer),
		Active: active, OpenRun: f.OpenRun, LastRun: f.LastRun, Stale: f.Home.Cluster.Stale || f.Peer.Cluster.Stale}

	claims := slices.Clone(a.Claims)
	sort.Slice(claims, func(i, j int) bool { return claims[i].Name < claims[j].Name })
	var sr splitRead
	for _, c := range claims {
		row, bothPrimary, stale := claimRowOf(f, active, c, label, areps, oreps)
		g.Claims = append(g.Claims, row)
		if row.Coverage == CoverageCovered {
			g.tally(row)
			if bothPrimary && sr.claim == "" {
				sr.claim = c.Name
			}
			sr.stale = append(sr.stale, stale...)
		}
	}
	g.NotCovered = len(g.Claims) - g.Covered
	g.ReplicationFaults = replicationFaults(f, active, areps, oreps)
	g.State, g.Reasons = groupState(f, g, sr, a)
	return g
}

// splitRead is what the claims say of a split: the first covered claim that is primary on both clusters ("" when
// none), and the reasons a replication-derived split was not counted because its row predates the last run.
type splitRead struct {
	claim string
	stale []string
}

// claimRowOf is the row of one claim of the active side, whether its image or its replication status is primary
// on both clusters, and the reasons a both-Primary reading of its replications is too old to count.
func claimRowOf(f Facts, active string, c ClaimFacts, label string, areps, oreps map[string]ReplicationFacts) (ClaimRow, bool, []string) {
	a, o := f.side(active), f.side(Other(active))
	sc, scOK := a.StorageClasses[c.StorageClass]
	row := ClaimRow{Name: c.Name, UID: c.UID, PersistentVolume: c.VolumeName, StorageClass: c.StorageClass,
		Coverage: coverage(a, o, c, label, areps)}
	arep, hasA := areps[c.Name]
	orep, hasO := oreps[c.Name]
	rec := (*RecoveryRecord)(nil)
	if hasA {
		row.Replication = copyRep(arep)
		rec = arep.Recovery
	}
	if hasO {
		row.Standby = copyRep(orep)
		if rec == nil {
			rec = orep.Recovery
		}
	}
	row.Recovery = rec
	row.Pool, row.RadosNamespace, row.Image = poolOf(sc, scOK, rec)
	himg, hok := imgOf(f.Home, rec)
	pimg, pok := imgOf(f.Peer, rec)
	hp, pp := hok && himg.Primary, pok && pimg.Primary
	// The images say which side is primary only as of their observation: one older than the last finished run still
	// shows what the run changed (the demoted side primary), so a side's report is served only when it was taken after
	// it. The other side's report still counts: after a failover the dead source never reports, yet the target's
	// fresh one says where the volume is primary. The split above reads both, and the state turns that into unknown.
	fh, fp := hp && sideReportedAfterRun(f, SideHome), pp && sideReportedAfterRun(f, SidePeer)
	switch {
	case fh && fp:
		row.PrimaryOn = "both"
	case fh:
		row.PrimaryOn = SideHome
	case fp:
		row.PrimaryOn = SidePeer
	default:
		row.PrimaryOn = ""
	}
	oimg, oOK := imgOf(o, rec)
	var stored, held *time.Time
	if hasA {
		stored = arep.LastSyncTime
	}
	if oOK {
		held = oimg.LastSyncedAt
	}
	row.LastSyncedAt = laterOf(stored, held)
	// The lag is the non-primary side's report.
	lagFrom := oimg
	lagOK := oOK
	if hp && !pp {
		lagFrom, lagOK = pimg, pok
	} else if pp && !hp {
		lagFrom, lagOK = himg, hok
	}
	if lagOK {
		row.LagSeconds = lagFrom.LagSeconds
	}
	// One predicate for the state and the plan: a claim whose replications both read Primary is split, and the
	// failback lists it, even before an image report says so.
	bothPrimary := hp && pp
	var stale []string
	fromRows := false
	if !bothPrimary && hasA && hasO && arep.StatusState == ReplicationStatusPrimary && orep.StatusState == ReplicationStatusPrimary {
		// The replications are rows of their own, reported separately from the images: after a run the old side's
		// row can still read Primary. Only rows from after the last finished run count.
		if stale = staleReplications(f, c.Name, active, arep, orep); len(stale) == 0 {
			bothPrimary, fromRows = true, true
		}
	}
	if fromRows {
		row.PrimaryOn = "both"
	}
	return row, bothPrimary, stale
}

// staleReplications are the reasons a claim's two replications cannot be read as of after the last finished run:
// one of them was reported before it ended, or never. Empty without a run.
func staleReplications(f Facts, claim, active string, arep, orep ReplicationFacts) []string {
	end := lastRunEnd(f)
	if end == nil {
		return nil
	}
	var out []string
	for _, r := range []struct {
		side string
		rep  ReplicationFacts
	}{{active, arep}, {Other(active), orep}} {
		if r.rep.ObservedAt == nil || r.rep.ObservedAt.Before(*end) {
			out = append(out, fmt.Sprintf("The replication of claim %s on %s was reported before the last run of the group.", claim, f.label(r.side)))
		}
	}
	return out
}

// tally counts a covered row into the group: the covered count, the oldest
// sync and the worst lag.
func (g *Group) tally(row ClaimRow) {
	g.Covered++
	if row.LastSyncedAt != nil && (g.OldestSync == nil || row.LastSyncedAt.Before(*g.OldestSync)) {
		t := *row.LastSyncedAt
		g.OldestSync = &t
	}
	if row.LagSeconds != nil && (g.WorstLag == nil || *row.LagSeconds > *g.WorstLag) {
		l := *row.LagSeconds
		g.WorstLag = &l
	}
}

func groupState(f Facts, g Group, sr splitRead, a Side) (string, []string) {
	if f.OpenRun != nil {
		return GroupInProgress, []string{fmt.Sprintf("A %s run of the group has not finished (phase %s).", f.OpenRun.Action, f.OpenRun.Phase)}
	}
	if f.OtherRun != nil {
		return GroupInProgress, []string{fmt.Sprintf(otherRunMessage+" (phase %s).", f.OtherRun.Action, f.OtherRun.Phase)}
	}
	if reason, ok := failedOverReason(f); ok {
		return GroupFailedOver, []string{reason}
	}
	if sr.claim != "" {
		// A split is read from the images' and the replications' observations: one older than the last finished
		// run still shows what the run changed (the demoted side primary), not what is true now.
		if old := olderThanLastRun(f); len(old) > 0 {
			return GroupUnknown, old
		}
		return GroupSplit, []string{fmt.Sprintf("The image of claim %s is primary on both clusters.", sr.claim)}
	}
	if len(sr.stale) > 0 {
		return GroupUnknown, dedupeStrings(append(sr.stale, unknownReasons(f)...))
	}
	if unk := unknownReasons(f); len(unk) > 0 {
		return GroupUnknown, unk
	}
	if g.Covered > 0 {
		// The images, the pools' verdicts and the side that is primary come from the mirroring observation, taken every
		// 2 minutes: one older than the last finished run still shows what the run changed. Until both sides have
		// reported after it nothing of them is read, so a settled group is not called degraded (nor a degraded one
		// protected). A side that never reports is already unknown above, once its observation is stale.
		if old := olderThanLastRun(f); len(old) > 0 {
			return GroupUnknown, old
		}
	}
	if deg := degradedReasons(f, g, a); len(deg) > 0 {
		return GroupDegraded, dedupeStrings(deg)
	}
	switch {
	case g.Covered > 0 && g.Covered < len(g.Claims):
		var names []string
		for _, row := range g.Claims {
			if row.Coverage != CoverageCovered {
				names = append(names, row.Name+" ("+row.Coverage+")")
			}
		}
		return GroupPartial, []string{fmt.Sprintf("%d of %d claims are covered; not covered: %v.", g.Covered, len(g.Claims), names)}
	case g.Covered == 0:
		return GroupUnprotected, []string{"No claim of the namespace is covered."}
	}
	return GroupProtected, []string{fmt.Sprintf("All %d claims are covered and nothing is degraded.", g.Covered)}
}

// failedOverReason is the reason of the failed-over state: the last successful move was a
// failover and its source cluster has not reported since.
func failedOverReason(f Facts) (string, bool) {
	lf := lastFailover(f)
	if lf == nil {
		return "", false
	}
	src := f.side(lf.Source)
	end := lf.EndedAt
	if end == nil {
		e := lf.UpdatedAt
		end = &e
	}
	if src.Cluster.ObservedAt == nil || src.Cluster.ObservedAt.Before(*end) {
		return fmt.Sprintf("The last successful move was a failover and %s has not reported since.", f.label(lf.Source)), true
	}
	return "", false
}

// unknownReasons are the reasons a side cannot be observed or driven.
func unknownReasons(f Facts) []string {
	var unk []string
	for _, name := range []string{SideHome, SidePeer} {
		s := f.side(name)
		if s.Cluster.Stale {
			unk = append(unk, fmt.Sprintf("The observation of %s is missing or stale.", f.label(name)))
		}
		if !s.Agent.Connected {
			// A disconnected agent advertises nothing: say that, not that it lacks the capabilities.
			unk = append(unk, fmt.Sprintf("The agent of %s is not connected.", f.label(name)))
			continue
		}
		if !hasCapability(s.Agent, mirroringCapability) {
			unk = append(unk, fmt.Sprintf("The agent of %s does not advertise %s.", f.label(name), mirroringCapability))
		}
		if !hasCapability(s.Agent, Capability) {
			unk = append(unk, fmt.Sprintf("The agent of %s does not advertise %s.", f.label(name), Capability))
		}
	}
	return unk
}

// laterOf is the later of two optional times, nil when neither is set.
func laterOf(a, b *time.Time) *time.Time {
	switch {
	case a == nil:
		return b
	case b == nil:
		return a
	case b.After(*a):
		return b
	}
	return a
}

// lastRunEnd is when the last finished run ended (its last update when it carries no end), nil without one.
func lastRunEnd(f Facts) *time.Time {
	if f.LastRun == nil {
		return nil
	}
	if f.LastRun.EndedAt != nil {
		return f.LastRun.EndedAt
	}
	e := f.LastRun.UpdatedAt
	return &e
}

// sideReportedAfterRun says a side's observation was taken after the last finished run ended, or that there is no run.
func sideReportedAfterRun(f Facts, name string) bool {
	end := lastRunEnd(f)
	if end == nil {
		return true
	}
	at := f.side(name).Cluster.ObservedAt
	return at != nil && !at.Before(*end)
}

// olderThanLastRun are the reasons the observation of a side predates the last finished run, so that what it
// reports of the images (primary or not) is what the run changed, not what is true now. Empty without a run or
// when both sides reported after it.
func olderThanLastRun(f Facts) []string {
	end := lastRunEnd(f)
	if end == nil {
		return nil
	}
	var out []string
	for _, name := range []string{SideHome, SidePeer} {
		if !sideReportedAfterRun(f, name) {
			at := f.side(name).Cluster.ObservedAt
			out = append(out, fmt.Sprintf("The observation of %s is older than the last run of the group: waiting for its next mirroring observation%s.",
				f.label(name), nextObservation(f.Now, at)))
		}
	}
	return out
}

// nextObservation says, as the tail of a sentence, roughly how long until the mirroring observation that follows
// the one taken at `at` (one is taken every mirroring.Cadence): " (one is taken about every 2 minutes)" when that is
// not known, else the time left.
func nextObservation(now time.Time, at *time.Time) string {
	every := fmt.Sprintf("one is taken about every %d minutes", int(mirroring.Cadence/time.Minute))
	if at == nil || now.IsZero() {
		return " (" + every + ")"
	}
	wait := at.Add(mirroring.Cadence).Sub(now)
	switch {
	case wait < time.Second:
		// Under a second rounds to "about 0 seconds": it is due.
		return " (" + every + ", and it is due now)"
	case wait >= 90*time.Second:
		return fmt.Sprintf(" (%s, the next in about %d minutes)", every, int((wait+30*time.Second)/time.Minute))
	}
	return fmt.Sprintf(" (%s, the next in about %d seconds)", every, int((wait+9*time.Second)/(10*time.Second))*10)
}

// verdictUnmirroredImages is the mirroring verdict of a pool that holds images that are not mirrored (mirroring.md).
const verdictUnmirroredImages = "unmirrored_images"

// defaultLagLimit is the lag above which a copy lags when its replication class names no interval.
const defaultLagLimit = time.Hour

// lagLimit is three times the interval of the claim's replication class, an hour when it names none.
func lagLimit(a Side, rep *ReplicationFacts) time.Duration {
	if rep == nil {
		return defaultLagLimit
	}
	iv := a.Classes[rep.Class].Interval
	var d time.Duration
	if n, ok := strings.CutSuffix(iv, "d"); ok {
		var days int
		if _, err := fmt.Sscanf(n, "%d", &days); err == nil {
			d = time.Duration(days) * 24 * time.Hour
		}
	} else if p, err := time.ParseDuration(iv); err == nil {
		d = p
	}
	if d <= 0 {
		return defaultLagLimit
	}
	return 3 * d
}

// ownImageFault says why one of the group's own images is not safe: not mirrored, without a copy on the other
// cluster, or lagging. "" when it is. Another application's images of the same pool never come in here (D3).
func ownImageFault(a, o Side, row ClaimRow) string {
	img, ok := imgOf(a, row.Recovery)
	if !ok || !img.Mirrored {
		return fmt.Sprintf("The image of claim %s is not mirrored.", row.Name)
	}
	cp, ok := imgOf(o, row.Recovery)
	if !ok {
		return fmt.Sprintf("The image of claim %s has no copy on the other cluster.", row.Name)
	}
	if row.LagSeconds != nil && time.Duration(*row.LagSeconds)*time.Second > lagLimit(a, row.Replication) {
		return fmt.Sprintf("The copy of claim %s lags behind its image.", row.Name)
	}
	// A snapshot copy that has not finished its first sync has no timestamp, so no lag in seconds: it holds no
	// complete copy yet. The mirroring read calls it lagging too, so its own reason goes first.
	if cp.LastSyncedAt == nil && cp.LagSeconds == nil && snapshotClass(a, row.Replication) {
		return fmt.Sprintf("The copy of claim %s has not finished its first sync.", row.Name)
	}
	// The mirroring read's own call covers what the lag in seconds cannot: a journal copy that falls behind, and a
	// copy that is missing.
	if img.Lagging || cp.Lagging {
		return fmt.Sprintf("The copy of claim %s is behind or missing.", row.Name)
	}
	return ""
}

// snapshotClass says the claim's replication class mirrors by snapshots: it names the mode, or, naming none, an
// interval (which only snapshot mode takes).
func snapshotClass(a Side, rep *ReplicationFacts) bool {
	if rep == nil {
		return false
	}
	c := a.Classes[rep.Class]
	return c.Mode == MirroringModeSnapshot || (c.Mode == "" && c.Interval != "")
}

// degradedReasons are the replications that are a fault (replicationReason) and the covered claims on a
// pool whose verdict is not protected. A pool whose only fault is images that
// are not mirrored (unmirrored_images) degrades the group only through its own
// images: a pool holds many applications (D3).
func degradedReasons(f Facts, g Group, a Side) []string {
	var deg []string
	for _, ft := range g.ReplicationFaults {
		deg = append(deg, fmt.Sprintf("The replication of claim %s on the %s side %s.", ft.Claim, ft.Side, ft.Reason))
	}
	for _, row := range g.Claims {
		if row.Coverage != CoverageCovered {
			continue
		}
		pf, ok := a.Pools[row.Pool]
		switch {
		case ok && pf.Protected:
		case ok && pf.Verdict == verdictUnmirroredImages:
			if why := ownImageFault(a, f.side(Other(g.Active)), row); why != "" {
				deg = append(deg, why)
			}
		default:
			deg = append(deg, fmt.Sprintf("The mirroring verdict of pool %s on %s is not protected.", row.Pool, f.label(g.Active)))
		}
	}
	return deg
}

func sortedKeys[V any](m map[string]V) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

func dedupeStrings(in []string) []string {
	seen := map[string]bool{}
	var out []string
	for _, s := range in {
		if !seen[s] {
			seen[s] = true
			out = append(out, s)
		}
	}
	return out
}
