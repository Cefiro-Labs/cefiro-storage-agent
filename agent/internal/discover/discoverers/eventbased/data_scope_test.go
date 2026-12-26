package eventbased

import (
	"context"
	"io"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/discover/core"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kube"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/agentwire"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/resourcepolicy"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/specgolden"

	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/watch"
)

// The data the agent sends without being asked (docs/specs/agent-data-scope.md).

// The namespace classes of the Scope table: where the rows of a kind come
// from in a cluster with one tracked namespace and one foreign namespace.
const (
	scopeClusterScoped = "cluster-scoped"
	scopeEveryNS       = "every namespace"
	scopeTrackedNS     = "tracked namespaces"
	scopeEventsNS      = "tracked namespaces; allowlisted objects elsewhere"
)

// scopeRow is one row of the spec's Scope table: the sources a reported kind
// comes from, the namespaces its rows come from, and the field selector it is
// read by.
type scopeRow struct {
	Sources    []string `json:"sources"`
	Namespaces string   `json:"namespaces"`
	Selector   string   `json:"selector,omitempty"`
}

// scopeClusterKinds are the kinds the apiserver serves without a namespace.
var scopeClusterKinds = map[string]bool{
	"StorageClass": true, "VolumeSnapshotClass": true, "VolumeSnapshotContent": true,
	"VolumeGroupSnapshotClass": true, "VolumeGroupSnapshotContent": true, "ObjectBucket": true, "Namespace": true,
	"Bucket": true, "BucketClass": true, "BucketAccessClass": true,
	"VolumeReplicationClass": true, "NetworkFence": true, "NetworkFenceClass": true, "Node": true,
}

// scopeUniverse is a cluster with one Rook namespace (rook-ceph, which holds
// the CephCluster and both operators) and one foreign namespace that holds an
// object of every other namespaced kind, each passing the scan's filters: a
// workload of the Ceph stack, a Ceph-backed claim, an rbd Driver, the
// operator ConfigMap by name. Where a kind's rows come from says how far the
// agent reads it.
type scopeUniverse struct{ fakeObserver }

func scopeObjects(kind, namespace string, opts kube.ListOptions) []unstructured.Unstructured {
	ceph := "rook-ceph.rbd.csi.ceph.com"
	obj := func(name string, fields map[string]interface{}) unstructured.Unstructured {
		o := universeObject(kind, namespace, name, nil)
		maps.Copy(o.Object, fields)
		return o
	}
	if scopeClusterKinds[kind] {
		if namespace != "rook-ceph" { // one cluster-scoped object, served once
			return nil
		}
		namespace = ""
		switch kind {
		case "Namespace":
			return []unstructured.Unstructured{universeObject("Namespace", "", "kube-system", nil)}
		case "StorageClass":
			return []unstructured.Unstructured{obj("ceph-rbd", map[string]interface{}{"provisioner": ceph})}
		case "VolumeSnapshotClass", "VolumeGroupSnapshotClass":
			return []unstructured.Unstructured{obj("ceph-snap", map[string]interface{}{"driver": ceph})}
		case "VolumeReplicationClass", "NetworkFenceClass":
			return []unstructured.Unstructured{obj("ceph-rbd", map[string]interface{}{"spec": map[string]interface{}{"provisioner": ceph}})}
		case "NetworkFence":
			return []unstructured.Unstructured{obj("fence", map[string]interface{}{"spec": map[string]interface{}{"driver": ceph}})}
		}
		return []unstructured.Unstructured{obj(strings.ToLower(kind), nil)}
	}
	spec := func(field string) map[string]interface{} {
		return map[string]interface{}{"spec": map[string]interface{}{field: map[string]interface{}{
			"storageClassName": "ceph-rbd", "volumeSnapshotClassName": "ceph-snap", "volumeGroupSnapshotClassName": "ceph-snap"}[field]}}
	}
	switch kind {
	case "CephCluster":
		if namespace != "rook-ceph" { // a CephCluster makes its namespace tracked
			return nil
		}
	case "Deployment":
		items := []unstructured.Unstructured{universeObject(kind, namespace, "rook-ceph-mgr-a", cephDaemonLabels())}
		if namespace == "rook-ceph" {
			items = append(items,
				universeObject(kind, namespace, "rook-ceph-operator", map[string]interface{}{"operator": "rook"}),
				universeObject(kind, namespace, "ceph-csi-controller-manager", nil))
		}
		return items
	case "Pod", "DaemonSet":
		return []unstructured.Unstructured{universeObject(kind, namespace, "rook-ceph-"+strings.ToLower(kind), cephDaemonLabels())}
	case "ConfigMap":
		return []unstructured.Unstructured{obj(strings.TrimPrefix(opts.FieldSelector, "metadata.name="), map[string]interface{}{"data": map[string]interface{}{"data": "a=10.0.0.1:6789"}})}
	case "Driver":
		return []unstructured.Unstructured{obj(ceph, nil)}
	case "PersistentVolumeClaim":
		return []unstructured.Unstructured{obj("data", spec("storageClassName"))}
	case "VolumeReplication":
		return []unstructured.Unstructured{obj("data", map[string]interface{}{"spec": map[string]interface{}{"volumeReplicationClass": "ceph-rbd"}})}
	case "CSIAddonsNode":
		return []unstructured.Unstructured{obj("node", map[string]interface{}{"spec": map[string]interface{}{"driver": map[string]interface{}{"name": ceph}}})}
	case "VolumeSnapshot":
		return []unstructured.Unstructured{obj("snap", spec("volumeSnapshotClassName"))}
	case "VolumeGroupSnapshot":
		return []unstructured.Unstructured{obj("group", spec("volumeGroupSnapshotClassName"))}
	case "Event":
		// One event about a Pod and one about the Ceph-backed claim.
		return []unstructured.Unstructured{
			obj("pod-event", map[string]interface{}{"involvedObject": map[string]interface{}{"kind": "Pod", "name": "rook-ceph-pod"}}),
			obj("claim-event", map[string]interface{}{"involvedObject": map[string]interface{}{"kind": "PersistentVolumeClaim", "name": "data", "apiVersion": "v1"}}),
		}
	}
	return []unstructured.Unstructured{obj(strings.ToLower(kind), nil)}
}

func (u *scopeUniverse) ListResources(_ context.Context, gvk schema.GroupVersionKind, opts kube.ListOptions) (*unstructured.UnstructuredList, error) {
	var items []unstructured.Unstructured
	for _, ns := range []string{"rook-ceph", "foreign"} {
		items = append(items, scopeObjects(gvk.Kind, ns, opts)...)
	}
	matched, err := matchingItems(items, opts)
	if err != nil {
		return nil, err
	}
	if opts.MetadataOnly {
		matched = metadataOnly(matched)
	}
	return &unstructured.UnstructuredList{Object: map[string]interface{}{}, Items: matched}, nil
}

// derivedScope is the Scope table the code yields on scopeUniverse: a full
// scan, an event per static and per-namespace watcher about the object of
// each namespace, and the Events scan that follows. A kind's namespaces are
// where its rows came from; its selector is the field selector its watcher
// reads it by, which the scan shares.
func derivedScope(t *testing.T) map[string]scopeRow {
	t.Helper()
	d := NewEventBasedCephDiscoverer(&scopeUniverse{}, slog.New(slog.NewTextHandler(io.Discard, nil)),
		config.DiscoveryConfig{EventSendTimeout: 50 * time.Millisecond, ChangeBufferSize: 8})
	sources := map[string]map[string]bool{}
	namespaces := map[string]map[string]bool{}
	note := func(source string, sets []*core.ChangeSet, scanType string) {
		for _, cs := range sets {
			if cs.Metadata.ScanType != scanType {
				continue
			}
			for _, group := range [][]core.ResourceChange{cs.Added, cs.Updated, cs.Deleted} {
				for _, change := range group {
					kind := change.Identifier.Kind
					if sources[kind] == nil {
						sources[kind], namespaces[kind] = map[string]bool{}, map[string]bool{}
					}
					sources[kind][source] = true
					namespaces[kind][change.Identifier.Namespace] = true
				}
			}
		}
	}

	var scanned []*core.ChangeSet
	scanOnce(t, context.Background(), d, func(cs *core.ChangeSet) error {
		scanned = append(scanned, cs)
		return nil
	})
	require.True(t, scanned[len(scanned)-1].Metadata.IsFinalBatch, "the universe must yield a complete scan")
	require.Equal(t, []string{"rook-ceph"}, d.getRookNamespaces(), "the foreign namespace must stay untracked")
	note("scan", scanned, agentwire.ScanFull)
	note("capacity", scanned, agentwire.ScanCapacity)

	// Each static watcher sees its object in both namespaces; the
	// per-namespace workload watchers run only in the tracked one.
	for _, w := range policyWatchers() {
		namespaces := []string{"rook-ceph", "foreign"}
		if w.name == "workload" {
			namespaces = namespaces[:1]
		}
		for _, ns := range namespaces {
			objects := scopeObjects(w.gvk.Kind, ns, kube.ListOptions{FieldSelector: "metadata.name=" + w.name})
			if w.filtered {
				labels := map[string]interface{}{}
				maps.Copy(labels, w.labels)
				objects = []unstructured.Unstructured{universeObject(w.gvk.Kind, ns, w.name, labels)}
			}
			for i := range objects {
				for _, ev := range []watch.EventType{watch.Modified, watch.Deleted} {
					d.processWatchEvent(context.Background(), d.logger, w.gvk, watch.Event{Type: ev, Object: &objects[i]}, w.filtered)
				}
			}
		}
		note("watch", drainChanges(d), agentwire.ScanEvent)
	}

	// The DELETED above took the claim out of the allowlist
	// (scan-cycle criterion 24); it still exists, so the next scan restores it.
	scanOnce(t, context.Background(), d, func(*core.ChangeSet) error { return nil })
	d.scanEvents(context.Background())
	events := drainChanges(d)
	note("events", events, agentwire.ScanEvent)
	tracked, elsewhere := map[string]bool{}, map[string]bool{}
	for _, cs := range events {
		for _, change := range cs.Added {
			inv, _ := change.Data.(map[string]interface{})["involvedObject"].(map[string]interface{})
			kind, _ := inv["kind"].(string)
			if slices.Contains(d.getRookNamespaces(), change.Identifier.Namespace) {
				tracked[kind] = true
			} else {
				elsewhere[kind] = true
			}
		}
	}

	out := map[string]scopeRow{}
	for kind, from := range namespaces {
		row := scopeRow{Sources: slices.Sorted(maps.Keys(sources[kind]))}
		switch {
		case kind == agentwire.KubernetesEventKind:
			// Every event of a tracked namespace; elsewhere only the
			// allowlisted storage objects'.
			require.True(t, tracked["Pod"] && tracked["PersistentVolumeClaim"], "a tracked namespace ships every event")
			require.Equal(t, map[string]bool{"PersistentVolumeClaim": true}, elsewhere, "elsewhere only the allowlisted objects' events ship")
			row.Namespaces = scopeEventsNS
		case from["foreign"]:
			row.Namespaces = scopeEveryNS
		case from[""] && len(from) == 1:
			row.Namespaces = scopeClusterScoped
		default:
			row.Namespaces = scopeTrackedNS
		}
		for _, target := range watchTargets() {
			if storedKind(target.gvk) == kind && target.fieldSelector != "" {
				row.Selector = target.fieldSelector
			}
		}
		out[kind] = row
	}
	return out
}

// Spec: agent-data-scope criterion 1. The Scope table is what the code reports
// and from where: every kind a full scan, a watcher, the Events scan or the
// capacity census sends, with its sources, the namespaces its rows come from
// and its selector. The table is derived by running them on scopeUniverse,
// whose sources are scannedKinds, csiKinds, watchTargets() and
// workloadWatchGVKs, and checked against testdata/data_scope.json, which
// tests/unit/test_agent_spec_tables.py compares with the spec. A kind added
// to any of them, or a scope that widens, changes the table. Every kind the
// table holds is in agentwire's catalog with the same sources, and the
// reverse, so no producer reports outside it.
func TestScopeTableMatchesScannedKindsAndWatchTargets(t *testing.T) {
	table := derivedScope(t)
	specgolden.Check(t, "data_scope.json", table)

	sourceBits := map[string]agentwire.Source{"scan": agentwire.SourceFullScan, "watch": agentwire.SourceWatch,
		"events": agentwire.SourceEvents, "capacity": agentwire.SourceCapacity}
	want := map[string]agentwire.Source{}
	for _, spec := range agentwire.Kinds() {
		if s := spec.Sources & (agentwire.SourceFullScan | agentwire.SourceWatch | agentwire.SourceEvents | agentwire.SourceCapacity); s != 0 {
			want[spec.Kind] = s
		}
	}
	got := map[string]agentwire.Source{}
	for kind, row := range table {
		for _, source := range row.Sources {
			got[kind] |= sourceBits[source]
		}
	}
	require.Equal(t, want, got, "the table and agentwire's catalog name the same kinds from the same sources")

	// Every watched or scanned GVK lands in a row, under its stored kind (the
	// operator Deployment watchers only queue scans; their rows are the
	// operators' and the Deployments').
	for _, gvk := range scannedKinds {
		require.Contains(t, table, gvk.Kind)
	}
	for _, target := range watchTargets() {
		require.Contains(t, table, storedKind(target.gvk))
	}
	for _, gvk := range workloadWatchGVKs {
		require.Equal(t, scopeTrackedNS, table[gvk.Kind].Namespaces, gvk.Kind)
	}
}

// Spec: agent-data-scope criterion 2. No Secret leaves the cluster: no source
// of discovery lists or watches one, the catalog has no Secret kind, the
// patch echo of a write to one sends nothing, and an on-demand read of one is
// refused (resourcepolicy.CanRead).
func TestNoSecretKindIsEverReported(t *testing.T) {
	for _, gvk := range scannedKinds {
		require.NotEqual(t, "Secret", gvk.Kind)
	}
	for _, k := range csiKinds {
		require.NotEqual(t, "Secret", k.gvk.Kind)
	}
	for _, target := range watchTargets() {
		require.NotEqual(t, "Secret", target.gvk.Kind)
	}
	for _, gvk := range workloadWatchGVKs {
		require.NotEqual(t, "Secret", gvk.Kind)
	}
	for kind := range derivedScope(t) {
		require.NotContains(t, strings.ToLower(kind), "secret")
	}
	for _, spec := range agentwire.Kinds() {
		require.NotContains(t, strings.ToLower(spec.Kind), "secret", "catalog kind %s", spec.Kind)
	}

	d := newCatalogDiscoverer()
	markRunning(d)
	d.setRookNamespaces(map[string]struct{}{"rook-ceph": {}})
	secret := universeObject("Secret", "rook-ceph", "rook-ceph-mon", cephDaemonLabels())
	secret.Object["data"] = map[string]interface{}{"mon-secret": "QVFE"}
	require.True(t, d.NotifyResourcePatched(schema.GroupVersionKind{Version: "v1", Kind: "Secret"}, &secret))
	require.Empty(t, drainChanges(d), "a patched Secret is never echoed")

	for _, group := range []string{"", "apps", "ceph.rook.io", "csi.ceph.io", "storage.k8s.io"} {
		require.False(t, resourcepolicy.CanRead(group, "v1", "Secret"), "group %q", group)
	}
}

// Spec: agent-data-scope criterion 4. In a namespace that is not tracked, an
// event ships only when its involvedObject is a storage kind, its API group is
// that kind's (or absent), and its kind and name are on the namespace's
// allowlist; in a tracked namespace every event ships.
func TestEventsScopeByInvolvedObjectKindGroupName(t *testing.T) {
	allowed := allow("PersistentVolumeClaim/data", "VolumeSnapshot/snap", "VolumeSnapshotContent/content",
		"VolumeGroupSnapshot/group", "VolumeGroupSnapshotContent/gcontent", "Pod/data", "ObjectBucketClaim/bucket",
		"CephObjectStoreUser/user", "CephBucketTopic/topic", "CephBucketNotification/notification",
		"CephObjectRealm/realm", "CephObjectZoneGroup/zonegroup", "CephObjectZone/zone")
	for _, tc := range []struct {
		kind, apiVersion, name string
		ships                  bool
	}{
		{"PersistentVolumeClaim", "v1", "data", true},
		{"PersistentVolumeClaim", "", "data", true},
		{"PersistentVolumeClaim", "v1", "theirs", false},
		{"PersistentVolumeClaim", "example.com/v1", "data", false},
		{"VolumeSnapshot", "snapshot.storage.k8s.io/v1", "snap", true},
		{"VolumeSnapshot", "v1", "snap", false},
		{"VolumeSnapshotContent", "snapshot.storage.k8s.io/v1", "content", true},
		{"VolumeSnapshotContent", "groupsnapshot.storage.k8s.io/v1beta2", "content", false},
		{"VolumeGroupSnapshot", "groupsnapshot.storage.k8s.io/v1beta2", "group", true},
		{"VolumeGroupSnapshot", "snapshot.storage.k8s.io/v1", "group", false},
		{"VolumeGroupSnapshotContent", "groupsnapshot.storage.k8s.io/v1beta1", "gcontent", true},
		{"ObjectBucketClaim", "objectbucket.io/v1alpha1", "bucket", true},
		{"ObjectBucketClaim", "", "bucket", false}, // no apiVersion: the group cannot be told, only a UID would vouch
		{"ObjectBucketClaim", "objectbucket.io/v1alpha1", "theirs", false},
		{"ObjectBucketClaim", "example.com/v1", "bucket", false},
		// Object storage wave 2a (object-storage criterion 136).
		{"CephObjectStoreUser", "ceph.rook.io/v1", "user", true},
		{"CephBucketTopic", "ceph.rook.io/v1", "topic", true},
		{"CephBucketNotification", "", "notification", false},
		{"CephBucketTopic", "ceph.rook.io/v1", "theirs", false},
		{"CephObjectStoreUser", "example.com/v1", "user", false},
		{"CephBucketNotification", "ceph.rook.io/v1", "topic", false}, // another kind's name
		// The multisite kinds (object-storage criterion 338).
		{"CephObjectRealm", "ceph.rook.io/v1", "realm", true},
		{"CephObjectZoneGroup", "", "zonegroup", false},
		{"CephObjectZone", "ceph.rook.io/v1", "zone", true},
		{"CephObjectZone", "ceph.rook.io/v1", "theirs", false},
		{"CephObjectZone", "example.com/v1", "zone", false},
		{"CephObjectRealm", "ceph.rook.io/v1", "zone", false},           // another kind's name
		{"Pod", "v1", "data", false},                                    // allowlisted name, not a storage kind
		{"PersistentVolume", "v1", "data", false},                       // OD-B28
		{"Secret", "v1", "data", false},                                 // never
		{"VolumeSnapshot", "snapshot.storage.k8s.io/v1", "data", false}, // the claim's name, another kind
	} {
		t.Run(tc.kind+"/"+tc.apiVersion+"/"+tc.name, func(t *testing.T) {
			involvedObject := map[string]interface{}{"kind": tc.kind, "name": tc.name}
			if tc.apiVersion != "" {
				involvedObject["apiVersion"] = tc.apiVersion
			}
			event := unstructured.Unstructured{Object: map[string]interface{}{
				"metadata":       map[string]interface{}{"name": "e", "namespace": "app", "resourceVersion": "1"},
				"involvedObject": involvedObject,
			}}
			for _, tracked := range []bool{false, true} {
				rm := &fakeObserver{items: map[string][]unstructured.Unstructured{"Event": {event}}}
				d := NewEventBasedCephDiscoverer(rm, slog.New(slog.NewTextHandler(io.Discard, nil)), config.DiscoveryConfig{ChangeBufferSize: 4})
				d.setRookNamespaces(map[string]struct{}{"rook-ceph": {}})
				if tracked {
					d.setRookNamespaces(map[string]struct{}{"rook-ceph": {}, "app": {}})
				}
				d.setStorageNamespaces(map[string]map[string]string{"app": allowed})
				d.scanEvents(context.Background())
				shipped := len(drain(d)) > 0
				require.Equal(t, tc.ships || tracked, shipped, "tracked=%v", tracked)
			}
		})
	}
}

// storageEventGroups is each storage kind's API group, written out apart from
// isStorageEvent for the fuzz oracle.
var storageEventGroups = map[string]string{
	"PersistentVolumeClaim":      "",
	"VolumeSnapshot":             "snapshot.storage.k8s.io",
	"VolumeSnapshotContent":      "snapshot.storage.k8s.io",
	"VolumeGroupSnapshot":        "groupsnapshot.storage.k8s.io",
	"VolumeGroupSnapshotContent": "groupsnapshot.storage.k8s.io",
	"ObjectBucketClaim":          "objectbucket.io",
	"CephObjectStoreUser":        "ceph.rook.io",
	"CephBucketTopic":            "ceph.rook.io",
	"CephBucketNotification":     "ceph.rook.io",
	"CephObjectRealm":            "ceph.rook.io",
	"CephObjectZoneGroup":        "ceph.rook.io",
	"CephObjectZone":             "ceph.rook.io",
}

// Spec: agent-data-scope invariant. Whatever events a tenant namespace holds
// and whatever its allowlist names, an event leaves it only when an
// independent oracle says its involvedObject is an allowlisted storage object
// of the right kind and group, and every such event does leave it (the seeds
// stay under the 500 cap).
func FuzzEventScopeNeverLeaksForeignObjects(f *testing.F) {
	f.Add([]byte{0, 0, 0, 1, 1, 1, 2, 2, 2}, []byte{0, 1})
	f.Add([]byte{3, 1, 0, 4, 2, 1, 5, 3, 2, 6, 0, 0}, []byte{2, 3, 4})
	f.Add([]byte{7, 4, 3, 1, 5, 0}, []byte{5, 6, 7})
	// An allowlisted claim's name on a snapshot of the right group, and on the
	// claim itself: only the claim's event may ship.
	f.Add([]byte{1, 2, 0, 0, 1, 0}, []byte{0})
	kinds := []string{"PersistentVolumeClaim", "VolumeSnapshot", "VolumeSnapshotContent", "VolumeGroupSnapshot",
		"VolumeGroupSnapshotContent", "Pod", "PersistentVolume", "Secret", "CephObjectStoreUser", "CephBucketTopic", "CephBucketNotification", "CephObjectRealm", "CephObjectZoneGroup", "CephObjectZone"}
	apiVersions := []string{"", "v1", "snapshot.storage.k8s.io/v1", "groupsnapshot.storage.k8s.io/v1beta2", "example.com/v1", "apps/v1", "ceph.rook.io/v1"}
	names := []string{"a", "b", "c", "d"}
	f.Fuzz(func(t *testing.T, eventBytes, allowBytes []byte) {
		if len(eventBytes) > 3*64 || len(allowBytes) > 32 {
			return
		}
		// An entry holds a UID or, as for a content bound to a snapshot, none.
		allowed := map[string]string{}
		for _, b := range allowBytes {
			allowed[kinds[int(b)%len(kinds)]+"/"+names[int(b/8)%len(names)]] = []string{"", "u1"}[int(b/32)%2]
		}
		var items []unstructured.Unstructured
		want := map[string]bool{}
		for i := 0; i+2 < len(eventBytes); i += 3 {
			kind := kinds[int(eventBytes[i])%len(kinds)]
			apiVersion := apiVersions[int(eventBytes[i+1])%len(apiVersions)]
			name := names[int(eventBytes[i+2])%len(names)]
			eventName := "e" + string(rune('a'+i/3%26)) + string(rune('a'+i/78))
			involved := map[string]interface{}{"kind": kind, "name": name}
			if apiVersion != "" {
				involved["apiVersion"] = apiVersion
			}
			uid := []string{"", "u1", "u2"}[int(eventBytes[i]/16)%3]
			if uid != "" {
				involved["uid"] = uid
			}
			items = append(items, unstructured.Unstructured{Object: map[string]interface{}{
				"metadata":       map[string]interface{}{"name": eventName, "namespace": "app", "uid": eventName, "resourceVersion": "1"},
				"involvedObject": involved,
			}})
			group, storage := storageEventGroups[kind]
			known, listed := allowed[kind+"/"+name]
			if apiVersion != "" {
				storage = storage && schema.FromAPIVersionAndKind(apiVersion, kind).Group == group
			} else {
				// Without an apiVersion only the core claim, or a UID that is the entry's, vouches.
				storage = storage && (group == "" || (uid != "" && uid == known))
			}
			// A UID that is set on both sides and differs is another incarnation of the name.
			storage = storage && (uid == "" || known == "" || uid == known)
			want[eventName] = storage && listed
		}
		rm := &fakeObserver{items: map[string][]unstructured.Unstructured{"Event": items}}
		d := NewEventBasedCephDiscoverer(rm, slog.New(slog.NewTextHandler(io.Discard, nil)), config.DiscoveryConfig{ChangeBufferSize: 8})
		d.setRookNamespaces(map[string]struct{}{"rook-ceph": {}})
		d.setStorageNamespaces(map[string]map[string]string{"app": allowed})
		d.scanEvents(context.Background())
		got := map[string]bool{}
		for _, cs := range drain(d) {
			for _, change := range cs.Added {
				require.Equal(t, "app", change.Identifier.Namespace)
				require.True(t, want[change.Identifier.Name], "event %s about %v left a tenant namespace", change.Identifier.Name,
					change.Data.(map[string]interface{})["involvedObject"])
				got[change.Identifier.Name] = true
			}
		}
		for name, ships := range want {
			require.Equal(t, ships, got[name], "event %s", name)
		}
	})
}

// Spec: agent-data-scope criterion 6 (OD-P1). In a tracked namespace the
// workload read model reports the Pods, Deployments and DaemonSets of the
// Ceph stack (by their labels or name, a Deployment's or DaemonSet's pod
// template labels, or an operator Deployment) and no other: not from the full
// scan, not from the per-namespace watchers, not as the echo of a write. A
// workload outside the tracked namespaces is never reported either.
func TestWorkloadModelShipsOnlyCephStack(t *testing.T) {
	templated := func(kind, name string, labels map[string]interface{}) unstructured.Unstructured {
		obj := universeObject(kind, "rook-ceph", name, nil)
		obj.Object["spec"] = map[string]interface{}{"template": map[string]interface{}{"metadata": map[string]interface{}{"labels": labels}}}
		return obj
	}
	// operator says the workload is an operator Deployment, whose watch event
	// queues a scan instead of emitting its row (watch-events criterion 8).
	reported := []struct {
		gvk      schema.GroupVersionKind
		obj      unstructured.Unstructured
		operator bool
	}{
		{podGVKForTest, universeObject("Pod", "rook-ceph", "osd-0", cephDaemonLabels()), false},
		{podGVKForTest, universeObject("Pod", "rook-ceph", "rook-ceph-tools-5d4f", nil), false},
		{podGVKForTest, universeObject("Pod", "rook-ceph", "rbd.csi.ceph.com-nodeplugin-x2", nil), false},
		{deploymentGVK, universeObject("Deployment", "rook-ceph", "rook-ceph-mgr-a", nil), false},
		{deploymentGVK, templated("Deployment", "mgr", map[string]interface{}{"app.kubernetes.io/part-of": "rook-ceph"}), false},
		{deploymentGVK, universeObject("Deployment", "rook-ceph", "operator", map[string]interface{}{"operator": "rook"}), true},
		{daemonSetGVK, universeObject("DaemonSet", "rook-ceph", "csi-rbdplugin", nil), false},
		{daemonSetGVK, templated("DaemonSet", "plugin", map[string]interface{}{"app": "csi-cephfsplugin"}), false},
	}
	unreported := []struct {
		gvk schema.GroupVersionKind
		obj unstructured.Unstructured
	}{
		{podGVKForTest, universeObject("Pod", "rook-ceph", "grafana-0", map[string]interface{}{"app": "grafana"})},
		{podGVKForTest, universeObject("Pod", "rook-ceph", "csi-hostpathplugin-0", map[string]interface{}{"app": "csi-hostpathplugin"})},
		{deploymentGVK, universeObject("Deployment", "rook-ceph", "grafana", map[string]interface{}{"app": "grafana"})},
		{deploymentGVK, templated("Deployment", "web", map[string]interface{}{"app": "web"})},
		{daemonSetGVK, universeObject("DaemonSet", "rook-ceph", "node-exporter", nil)},
	}

	byKind := map[string][]unstructured.Unstructured{"CephCluster": {universeObject("CephCluster", "rook-ceph", "ceph", nil)}}
	for _, w := range reported {
		byKind[w.gvk.Kind] = append(byKind[w.gvk.Kind], w.obj)
	}
	for _, w := range unreported {
		byKind[w.gvk.Kind] = append(byKind[w.gvk.Kind], w.obj)
	}
	// A Ceph workload of a namespace nothing tracks.
	byKind["Pod"] = append(byKind["Pod"], universeObject("Pod", "elsewhere", "rook-ceph-osd-1", cephDaemonLabels()))

	d := NewEventBasedCephDiscoverer(&fakeObserver{items: byKind}, slog.New(slog.NewTextHandler(io.Discard, nil)),
		config.DiscoveryConfig{EventSendTimeout: 50 * time.Millisecond, ChangeBufferSize: 8})
	scannedRows := map[string]bool{}
	scanOnce(t, context.Background(), d, func(cs *core.ChangeSet) error {
		for _, c := range cs.Updated {
			scannedRows[c.Identifier.Kind+" "+c.Identifier.Namespace+"/"+c.Identifier.Name] = true
		}
		return nil
	})
	markRunning(d)
	for _, w := range reported {
		id := w.gvk.Kind + " rook-ceph/" + w.obj.GetName()
		require.True(t, scannedRows[id], "the scan reports %s", id)
		obj := w.obj
		d.processWatchEvent(context.Background(), d.logger, w.gvk, watch.Event{Type: watch.Modified, Object: &obj}, false)
		if w.operator {
			require.Equal(t, 1, queuedScans(d), "an operator's watch event queues the scan that reports it: %s", id)
		} else {
			require.NotEmpty(t, drainChanges(d), "its watch event is reported: %s", id)
		}
		require.True(t, d.NotifyResourcePatched(w.gvk, &obj))
		require.NotEmpty(t, drainChanges(d), "its write is echoed: %s", id)
	}
	require.False(t, scannedRows["Pod elsewhere/rook-ceph-osd-1"], "an untracked namespace's workloads are not scanned")
	for _, w := range unreported {
		id := w.gvk.Kind + " rook-ceph/" + w.obj.GetName()
		require.False(t, scannedRows[id], "the scan must not report %s", id)
		for _, ev := range []watch.EventType{watch.Added, watch.Modified, watch.Deleted} {
			obj := w.obj
			d.processWatchEvent(context.Background(), d.logger, w.gvk, watch.Event{Type: ev, Object: &obj}, false)
			require.Empty(t, drainChanges(d), "%s of %s must report nothing", ev, id)
		}
		obj := w.obj
		require.True(t, d.NotifyResourcePatched(w.gvk, &obj))
		require.Empty(t, drainChanges(d), "a write to %s must not be echoed", id)
	}
	require.Zero(t, queuedScans(d), "a workload outside the Ceph stack queues no scan")
	elsewhere := universeObject("Deployment", "elsewhere", "rook-ceph-mgr-b", cephDaemonLabels())
	require.True(t, d.NotifyResourcePatched(deploymentGVK, &elsewhere))
	require.Empty(t, drainChanges(d), "a write to a workload of an untracked namespace is not echoed")
}

var podGVKForTest = schema.GroupVersionKind{Version: "v1", Kind: "Pod"}
