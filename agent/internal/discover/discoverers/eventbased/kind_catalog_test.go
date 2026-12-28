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

	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/watch"
)

// universeRM answers every listing with one object that passes the scan's
// filters, so a full scan reaches every source it has.
type universeRM struct{ fakeObserver }

// cephDaemonLabels are the labels Rook puts on a Ceph daemon's workloads,
// which makes them part of the Ceph stack (cephstack.Workload).
func cephDaemonLabels() map[string]interface{} {
	return map[string]interface{}{"rook_cluster": "rook-ceph"}
}

func universeObject(kind, namespace, name string, labels map[string]interface{}) unstructured.Unstructured {
	meta := map[string]interface{}{"name": name, "namespace": namespace, "uid": "uid-" + name, "resourceVersion": "1"}
	if labels != nil {
		meta["labels"] = labels
	}
	obj := map[string]interface{}{"kind": kind, "metadata": meta}
	// The classes and the claims and snapshots of a Ceph class, which are the
	// only ones the agent reports (agent-data-scope criterion 8).
	switch kind {
	case "StorageClass":
		obj["provisioner"] = "rook-ceph.rbd.csi.ceph.com"
	case "VolumeSnapshotClass", "VolumeGroupSnapshotClass":
		obj["driver"] = "rook-ceph.rbd.csi.ceph.com"
	case "PersistentVolumeClaim", "VolumeSnapshot", "VolumeGroupSnapshot":
		sk, _ := storageKindOf(kind)
		obj["spec"] = map[string]interface{}{sk.classField: universeClass}
	// Mirroring failover's kinds that belong to the Ceph-CSI RBD driver, the only
	// ones the agent reports (failoverScope).
	case volumeReplicationClassKind, networkFenceClassKind:
		obj["spec"] = map[string]interface{}{"provisioner": "rook-ceph.rbd.csi.ceph.com"}
	case volumeReplicationKind:
		obj["spec"] = map[string]interface{}{"volumeReplicationClass": universeClass}
	case networkFenceKind:
		obj["spec"] = map[string]interface{}{"driver": "rook-ceph.rbd.csi.ceph.com"}
	case csiAddonsNodeKind:
		obj["spec"] = map[string]interface{}{"driver": map[string]interface{}{"name": "rook-ceph.rbd.csi.ceph.com"}}
	}
	return unstructured.Unstructured{Object: obj}
}

// everyKindListed is the listings of a scan that failed none.
func everyKindListed() map[string]bool {
	listed := map[string]bool{}
	for _, gvk := range scannedKinds {
		listed[gvk.Kind] = true
	}
	return listed
}

// universeClass names the class of every universe class and of the claims and
// snapshots that use it.
const universeClass = "universe"

// publishUniverseClasses publishes the classes of the universe as the last
// scan would have, so a watch event of a claim or snapshot is decided.
func publishUniverseClasses(d *EventBasedCephDiscoverer) {
	classes := map[string]bool{}
	for _, k := range []string{"StorageClass", "VolumeSnapshotClass", "VolumeGroupSnapshotClass"} {
		classes[k+"/"+universeClass] = true
	}
	d.publishStorageScope(nil, classes, everyKindListed(), nil)
	seen := newFailoverScope()
	seen.classes[volumeReplicationClassKind+"/"+universeClass] = true
	seen.classes[networkFenceClassKind+"/"+universeClass] = true
	seen.driverNamespaces["rook-ceph"] = true
	d.publishFailoverScope(seen, map[string]bool{volumeReplicationClassKind: true, networkFenceClassKind: true}, true)
}

func (*universeRM) ListResources(_ context.Context, gvk schema.GroupVersionKind, opts kube.ListOptions) (*unstructured.UnstructuredList, error) {
	list := &unstructured.UnstructuredList{}
	add := func(items ...unstructured.Unstructured) { list.Items = append(list.Items, items...) }
	switch gvk.Kind {
	case "Namespace":
		add(universeObject("Namespace", "", "kube-system", nil))
	case "Event":
	case "Deployment":
		add(universeObject("Deployment", "rook-ceph", "rook-ceph-operator", map[string]interface{}{"operator": "rook"}),
			universeObject("Deployment", "rook-ceph", "ceph-csi-controller-manager", nil))
	case "ConfigMap":
		name := strings.TrimPrefix(opts.FieldSelector, "metadata.name=")
		add(universeObject("ConfigMap", "rook-ceph", name, nil))
	case "Driver":
		add(universeObject("Driver", "rook-ceph", "rook-ceph.rbd.csi.ceph.com", nil))
	case "Pod", "DaemonSet":
		// A workload of the Ceph stack: the scan reports no other.
		add(universeObject(gvk.Kind, "rook-ceph", "rook-ceph-"+strings.ToLower(gvk.Kind), cephDaemonLabels()))
	case "StorageClass", "VolumeSnapshotClass", "VolumeGroupSnapshotClass", volumeReplicationClassKind, networkFenceClassKind:
		add(universeObject(gvk.Kind, "", universeClass, nil))
	default:
		add(universeObject(gvk.Kind, "rook-ceph", strings.ToLower(gvk.Kind), nil))
	}
	return list, nil
}

func kindsIn(sets []*core.ChangeSet, scanType string) map[string]bool {
	out := map[string]bool{}
	for _, cs := range sets {
		if cs.Metadata.ScanType != scanType {
			continue
		}
		for _, group := range [][]core.ResourceChange{cs.Added, cs.Updated, cs.Deleted} {
			for _, change := range group {
				out[change.Identifier.Kind] = true
			}
		}
	}
	return out
}

func catalogKinds(source agentwire.Source) map[string]bool {
	out := map[string]bool{}
	for _, spec := range agentwire.Kinds() {
		if spec.Sources&source != 0 {
			out[spec.Kind] = true
		}
	}
	return out
}

func requireSameKinds(t *testing.T, what string, want, got map[string]bool) {
	t.Helper()
	require.Equal(t, slices.Sorted(maps.Keys(want)), slices.Sorted(maps.Keys(got)),
		"%s: produced kinds and agentwire catalog kinds differ", what)
}

func drainChanges(d *EventBasedCephDiscoverer) []*core.ChangeSet {
	var out []*core.ChangeSet
	for {
		select {
		case cs := <-d.changeChannel:
			out = append(out, cs)
		default:
			return out
		}
	}
}

func newCatalogDiscoverer() *EventBasedCephDiscoverer {
	return NewEventBasedCephDiscoverer(&universeRM{}, slog.New(slog.NewTextHandler(io.Discard, nil)),
		config.DiscoveryConfig{EventSendTimeout: 50 * time.Millisecond, ChangeBufferSize: 256})
}

// TestEveryProducedKindIsInTheCatalog drives the real producers and compares
// the kinds they emit with agentwire's catalog, in both directions: a kind no
// producer reaches is a dead catalog entry, and a produced kind outside the
// catalog would be dropped by the API.
func TestEveryProducedKindIsInTheCatalog(t *testing.T) {
	t.Run("full scan and capacity census", func(t *testing.T) {
		d := newCatalogDiscoverer()
		var sets []*core.ChangeSet
		scanOnce(t, context.Background(), d, func(cs *core.ChangeSet) error {
			sets = append(sets, cs)
			return nil
		})
		require.True(t, sets[len(sets)-1].Metadata.IsFinalBatch, "the fixture must yield a complete scan")
		requireSameKinds(t, "full scan", catalogKinds(agentwire.SourceFullScan), kindsIn(sets, "full"))
		requireSameKinds(t, "capacity", catalogKinds(agentwire.SourceCapacity), kindsIn(sets, "capacity"))
	})

	t.Run("watchers", func(t *testing.T) {
		d := newCatalogDiscoverer()
		d.setRookNamespaces(map[string]struct{}{"rook-ceph": {}})
		publishUniverseClasses(d)
		// One object per static watcher, labelled to match its selector, plus
		// one plain object per per-namespace workload watcher, and the operator
		// Deployments the per-namespace Deployment watcher sees too. Each goes
		// through the watcher's own path: a filtered watch's DELETED deletes
		// nothing (processWatchEvent).
		type watched struct {
			gvk      schema.GroupVersionKind
			obj      unstructured.Unstructured
			filtered bool
		}
		var inputs []watched
		for _, target := range watchTargets() {
			labels := map[string]interface{}{}
			for _, term := range strings.Split(target.labelSelector, ",") {
				if k, v, ok := strings.Cut(term, "="); ok {
					labels[k] = v
				}
			}
			name := strings.ToLower(storedKind(target.gvk))
			if strings.Contains(target.labelSelector, "ceph-csi") {
				name = "ceph-csi-controller-manager"
			}
			filtered := target.labelSelector != "" || target.fieldSelector != ""
			inputs = append(inputs, watched{target.gvk, universeObject(target.gvk.Kind, "rook-ceph", name, labels), filtered})
		}
		for _, gvk := range workloadWatchGVKs {
			inputs = append(inputs, watched{gvk, universeObject(gvk.Kind, "rook-ceph", "workload", cephDaemonLabels()), false})
		}
		inputs = append(inputs,
			watched{deploymentGVK, universeObject("Deployment", "rook-ceph", "rook-ceph-operator", map[string]interface{}{"operator": "rook"}), false},
			watched{deploymentGVK, universeObject("Deployment", "rook-ceph", "ceph-csi-controller-manager", nil), false})
		logger := slog.New(slog.NewTextHandler(io.Discard, nil))
		got := map[string]bool{}
		for i := range inputs {
			for _, ev := range []watch.EventType{watch.Modified, watch.Deleted} {
				d.processWatchEvent(context.Background(), logger, inputs[i].gvk, watch.Event{Type: ev, Object: &inputs[i].obj}, inputs[i].filtered)
			}
			maps.Copy(got, kindsIn(drainChanges(d), "event"))
		}
		requireSameKinds(t, "watchers", catalogKinds(agentwire.SourceWatch), got)
	})

	t.Run("events timeline", func(t *testing.T) {
		cs := EventChangeSet([]core.ResourceChange{EventResourceChange(universeObject("Event", "rook-ceph", "e", nil))})
		requireSameKinds(t, "events", catalogKinds(agentwire.SourceEvents), kindsIn([]*core.ChangeSet{cs}, "event"))
	})
}

// A command's patch echo carries only Kubernetes inventory kinds, under their
// stored names. The ceph-csi-operator CRs are re-scanned instead (the API
// patches OperatorConfig, which it would otherwise receive as an unregistered
// kind), and kinds the API never persists are not echoed.
func TestPatchEchoReportsOnlyCatalogKinds(t *testing.T) {
	inventory := catalogKinds(agentwire.SourceFullScan | agentwire.SourceWatch)
	gvks := []schema.GroupVersionKind{
		{Group: cephCSIAPIGroup, Version: "v1", Kind: "OperatorConfig"},
		{Group: cephCSIAPIGroup, Version: "v1", Kind: "Driver"},
		{Version: "v1", Kind: "PersistentVolume"},
		{Version: "v1", Kind: "Namespace"},
		{Version: "v1", Kind: "Secret"},
		{Group: "apps", Version: "v1", Kind: "Deployment"},
	}
	for _, target := range watchTargets() {
		gvks = append(gvks, target.gvk)
	}
	for _, gvk := range gvks {
		d := newCatalogDiscoverer()
		markRunning(d)
		d.setRookNamespaces(map[string]struct{}{"rook-ceph": {}})
		publishUniverseClasses(d)
		// A workload of the Ceph stack in a tracked namespace, which the scan
		// reports too (TestWorkloadModelShipsOnlyCephStack covers the others).
		name := "patched"
		if gvk.Kind == "ConfigMap" {
			name = operatorConfigName // the one ConfigMap the scan reports
		}
		obj := universeObject(gvk.Kind, "rook-ceph", name, cephDaemonLabels())
		require.True(t, d.NotifyResourcePatched(gvk, &obj), gvk.String())
		sets := drainChanges(d)
		for kind := range kindsIn(sets, "command") {
			require.True(t, inventory[kind], "%s echoed as %q, which the API does not persist", gvk, kind)
		}
		echoed := len(kindsIn(sets, "command")) > 0
		require.Equal(t, gvk.Group != cephCSIAPIGroup && inventory[gvk.Kind], echoed, gvk.String())
		if gvk.Group == cephCSIAPIGroup {
			require.Len(t, d.fullScanTrigger, 1, "%s must queue a re-scan", gvk)
		}
	}
}
