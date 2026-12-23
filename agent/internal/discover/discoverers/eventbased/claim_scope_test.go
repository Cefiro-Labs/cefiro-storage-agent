package eventbased

import (
	"context"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/discover/core"

	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/watch"
)

func scopedObject(kind, name, field, class string) unstructured.Unstructured {
	obj := map[string]interface{}{"kind": kind, "metadata": map[string]interface{}{"name": name, "namespace": "app", "uid": "uid-" + name}}
	if class != "" {
		obj["spec"] = map[string]interface{}{field: class}
	}
	return unstructured.Unstructured{Object: obj}
}

func classObject(kind, name, field, driver string) unstructured.Unstructured {
	return unstructured.Unstructured{Object: map[string]interface{}{"kind": kind, "metadata": map[string]interface{}{"name": name}, field: driver}}
}

// Spec: agent-data-scope criterion 8. The scan reports a PersistentVolumeClaim,
// VolumeSnapshot or VolumeGroupSnapshot only when its class is Ceph-backed: a
// class of another driver, a class the scan did not list and an object that
// names none are not reported, and are not allowlisted either.
func TestScanReportsOnlyCephBackedClaimsAndSnapshots(t *testing.T) {
	rm := &fakeObserver{items: map[string][]unstructured.Unstructured{
		"StorageClass":             {classObject("StorageClass", "ceph", "provisioner", "rook-ceph.rbd.csi.ceph.com"), classObject("StorageClass", "ebs", "provisioner", "ebs.csi.aws.com")},
		"VolumeSnapshotClass":      {classObject("VolumeSnapshotClass", "ceph", "driver", "rook-ceph.rbd.csi.ceph.com"), classObject("VolumeSnapshotClass", "ebs", "driver", "ebs.csi.aws.com")},
		"VolumeGroupSnapshotClass": {classObject("VolumeGroupSnapshotClass", "ceph", "driver", "rook-ceph.rbd.csi.ceph.com"), classObject("VolumeGroupSnapshotClass", "ebs", "driver", "ebs.csi.aws.com")},
		"PersistentVolumeClaim": {
			scopedObject("PersistentVolumeClaim", "ceph-pvc", "storageClassName", "ceph"),
			scopedObject("PersistentVolumeClaim", "ebs-pvc", "storageClassName", "ebs"),
			scopedObject("PersistentVolumeClaim", "unknown-class-pvc", "storageClassName", "gone"),
			scopedObject("PersistentVolumeClaim", "static-pvc", "", ""),
		},
		"VolumeSnapshot": {
			scopedObject("VolumeSnapshot", "ceph-snap", "volumeSnapshotClassName", "ceph"),
			scopedObject("VolumeSnapshot", "ebs-snap", "volumeSnapshotClassName", "ebs"),
		},
		"VolumeGroupSnapshot": {
			scopedObject("VolumeGroupSnapshot", "ceph-group", "volumeGroupSnapshotClassName", "ceph"),
			scopedObject("VolumeGroupSnapshot", "ebs-group", "volumeGroupSnapshotClassName", "ebs"),
		},
	}}
	d := NewEventBasedCephDiscoverer(rm, slog.New(slog.NewTextHandler(io.Discard, nil)), config.DiscoveryConfig{EventSendTimeout: time.Second, ChangeBufferSize: 64})
	reported := map[string]bool{}
	complete := false
	scanOnce(t, context.Background(), d, func(cs *core.ChangeSet) error {
		complete = complete || cs.Metadata.IsFinalBatch
		if cs.Metadata.IsFinalBatch {
			coverage := cs.Metadata.KindAvailability.CollectionMembership
			require.NotContains(t, coverage, "v1/PersistentVolumeClaim", "a claim was filtered from this inventory")
			require.Contains(t, coverage, "ceph.rook.io/v1/CephBlockPool")
		}
		for _, c := range cs.Updated {
			if scopedClaimKind(c.Identifier.Kind) {
				reported[c.Identifier.Kind+"/"+c.Identifier.Name] = true
			}
		}
		return nil
	})
	require.True(t, complete, "the scan stays complete: the API sweeps the rows it no longer receives")
	require.Equal(t, map[string]bool{
		"PersistentVolumeClaim/ceph-pvc": true, "VolumeSnapshot/ceph-snap": true, "VolumeGroupSnapshot/ceph-group": true,
	}, reported)
	require.Equal(t, map[string]string{"PersistentVolumeClaim/ceph-pvc": "uid-ceph-pvc", "VolumeSnapshot/ceph-snap": "uid-ceph-snap", "VolumeGroupSnapshot/ceph-group": "uid-ceph-group"},
		d.getStorageNamespaces()["app"])
}

// Spec: agent-data-scope criterion 8. A claim created before its class stays
// undecided, and unreported, until a scan publishes the class; the class's
// ADDED queues that scan. Seen on RKE2 (2026-11-03): without it the claim
// waited for the next periodic scan.
func TestClassAddedQueuesTheScanThatDecidesItsClaims(t *testing.T) {
	rm := &fakeObserver{items: map[string][]unstructured.Unstructured{
		"StorageClass": {classObject("StorageClass", "ceph", "provisioner", "rook-ceph.rbd.csi.ceph.com")},
	}}
	d := NewEventBasedCephDiscoverer(rm, slog.New(slog.NewTextHandler(io.Discard, nil)), config.DiscoveryConfig{EventSendTimeout: time.Second, ChangeBufferSize: 64})
	scannedClaims := func() []string {
		var names []string
		scanOnce(t, context.Background(), d, func(cs *core.ChangeSet) error {
			for _, c := range cs.Updated {
				if c.Identifier.Kind == "PersistentVolumeClaim" {
					names = append(names, c.Identifier.Name)
				}
			}
			return nil
		})
		return names
	}
	require.Empty(t, scannedClaims())

	ctx := context.Background()
	early := scopedObject("PersistentVolumeClaim", "early", "storageClassName", "late")
	rm.items["PersistentVolumeClaim"] = []unstructured.Unstructured{early}
	d.processResourceEvent(ctx, schema.GroupVersionKind{Version: "v1", Kind: "PersistentVolumeClaim"}, &early, watch.Added)
	require.Equal(t, 1, queuedScans(d), "a claim of a class not seen queues the scan that decides it")
	require.Empty(t, drainChanges(d))
	require.Empty(t, scannedClaims(), "its class does not exist yet: the claim stays unreported")

	late := classObject("StorageClass", "late", "provisioner", "late.csi.ceph.com")
	rm.items["StorageClass"] = append(rm.items["StorageClass"], late)
	classGVK := schema.GroupVersionKind{Group: "storage.k8s.io", Version: "v1", Kind: "StorageClass"}
	d.processResourceEvent(ctx, classGVK, &late, watch.Added)
	require.Equal(t, 1, queuedScans(d), "the class's ADDED queues the scan that publishes it")
	require.Len(t, drainChanges(d), 1, "and upserts the class's own row")
	require.Equal(t, []string{"early"}, scannedClaims(), "that scan reports the claim")

	d.processResourceEvent(ctx, classGVK, &late, watch.Modified)
	require.Zero(t, queuedScans(d), "a class's MODIFIED only upserts its row")
	require.Len(t, drainChanges(d), 1)
}

// Spec: agent-data-scope criterion 8. Deleting a class deletes nothing it
// provisioned, and changing one's parameters means deleting it and creating it
// again: what the objects record of their own driver keeps them reported.
func TestScanKeepsTheClaimsAndSnapshotsOfADeletedClass(t *testing.T) {
	provisioned := func(name, annotation, driver string) unstructured.Unstructured {
		obj := scopedObject("PersistentVolumeClaim", name, "storageClassName", "deleted")
		obj.SetAnnotations(map[string]string{annotation: driver})
		return obj
	}
	bound := func(kind, name, classField, contentField, content string) unstructured.Unstructured {
		obj := scopedObject(kind, name, classField, "deleted")
		obj.Object["status"] = map[string]interface{}{contentField: content}
		return obj
	}
	content := func(kind, name, driver string) unstructured.Unstructured {
		return unstructured.Unstructured{Object: map[string]interface{}{"kind": kind, "metadata": map[string]interface{}{"name": name}, "spec": map[string]interface{}{"driver": driver}}}
	}
	const ceph, ebs = "rook-ceph.rbd.csi.ceph.com", "ebs.csi.aws.com"
	rm := &fakeObserver{items: map[string][]unstructured.Unstructured{
		"PersistentVolumeClaim": {
			provisioned("ceph-pvc", "volume.kubernetes.io/storage-provisioner", ceph),
			provisioned("ceph-beta-pvc", "volume.beta.kubernetes.io/storage-provisioner", ceph),
			provisioned("ebs-pvc", "volume.kubernetes.io/storage-provisioner", ebs),
			scopedObject("PersistentVolumeClaim", "pending-pvc", "storageClassName", "deleted"),
		},
		"VolumeSnapshotContent": {content("VolumeSnapshotContent", "c-ceph", ceph), content("VolumeSnapshotContent", "c-ebs", ebs)},
		"VolumeSnapshot": {
			bound("VolumeSnapshot", "ceph-snap", "volumeSnapshotClassName", "boundVolumeSnapshotContentName", "c-ceph"),
			bound("VolumeSnapshot", "ebs-snap", "volumeSnapshotClassName", "boundVolumeSnapshotContentName", "c-ebs"),
			bound("VolumeSnapshot", "unread-content", "volumeSnapshotClassName", "boundVolumeSnapshotContentName", "c-gone"),
			scopedObject("VolumeSnapshot", "unbound-snap", "volumeSnapshotClassName", "deleted"),
		},
		"VolumeGroupSnapshotContent": {content("VolumeGroupSnapshotContent", "g-ceph", ceph)},
		"VolumeGroupSnapshot": {
			bound("VolumeGroupSnapshot", "ceph-group", "volumeGroupSnapshotClassName", "boundVolumeGroupSnapshotContentName", "g-ceph"),
			// A content of the other kind says nothing of a group.
			bound("VolumeGroupSnapshot", "wrong-kind", "volumeGroupSnapshotClassName", "boundVolumeGroupSnapshotContentName", "c-ceph"),
		},
	}}
	d := NewEventBasedCephDiscoverer(rm, slog.New(slog.NewTextHandler(io.Discard, nil)), config.DiscoveryConfig{EventSendTimeout: time.Second, ChangeBufferSize: 64})
	var reported []string
	scanOnce(t, context.Background(), d, func(cs *core.ChangeSet) error {
		for _, c := range cs.Updated {
			if scopedClaimKind(c.Identifier.Kind) {
				reported = append(reported, c.Identifier.Name)
			}
		}
		return nil
	})
	require.ElementsMatch(t, []string{"ceph-pvc", "ceph-beta-pvc", "ceph-snap", "ceph-group"}, reported)
	require.Equal(t, map[string]string{
		"PersistentVolumeClaim/ceph-pvc": "uid-ceph-pvc", "PersistentVolumeClaim/ceph-beta-pvc": "uid-ceph-beta-pvc",
		"VolumeSnapshot/ceph-snap": "uid-ceph-snap", "VolumeGroupSnapshot/ceph-group": "uid-ceph-group",
	}, d.getStorageNamespaces()["app"], "their Events and their pods' logs follow them")

	// The watch decides them as the scan did, from the contents it published.
	for _, item := range []struct {
		gvk schema.GroupVersionKind
		obj unstructured.Unstructured
	}{
		{schema.GroupVersionKind{Version: "v1", Kind: "PersistentVolumeClaim"}, rm.items["PersistentVolumeClaim"][0]},
		{schema.GroupVersionKind{Group: snapshotAPIGroup, Version: "v1", Kind: "VolumeSnapshot"}, rm.items["VolumeSnapshot"][0]},
	} {
		d.processResourceEvent(context.Background(), item.gvk, &item.obj, watch.Modified)
		require.Len(t, drainChanges(d), 1, "%s: a change of it is reported", item.gvk.Kind)
		require.Zero(t, queuedScans(d))
		d.handleResourceDeletion(context.Background(), item.gvk, &item.obj)
		require.Len(t, drainChanges(d), 1, "%s: and so is its deletion", item.gvk.Kind)
		queuedScans(d) // a deletion may queue the scan that sweeps after it
	}
}

// Every kind that decides a scoped kind is listed before it: one pass is enough.
func TestTheKindsThatDecideAClaimAreScannedBeforeIt(t *testing.T) {
	position := map[string]int{}
	for i, gvk := range scannedKinds {
		position[gvk.Kind] = i + 1
	}
	for _, k := range storageKinds {
		for _, decider := range []string{k.classKind, k.content} {
			if decider == "" {
				continue
			}
			require.NotZero(t, position[scannedClassKind(decider)], decider)
			require.Less(t, position[scannedClassKind(decider)], position[k.kind], "%s before %s", decider, k.kind)
		}
	}
}

func TestClaimBackingFailsClosed(t *testing.T) {
	classes := map[string]bool{"StorageClass/ceph": true, "StorageClass/ebs": false}
	pvc := func(class string) map[string]interface{} {
		return scopedObject("PersistentVolumeClaim", "x", "storageClassName", class).Object
	}
	require.Equal(t, backingCeph, backingOfClaim("PersistentVolumeClaim", pvc("ceph"), classes))
	require.Equal(t, backingOther, backingOfClaim("PersistentVolumeClaim", pvc("ebs"), classes))
	require.Equal(t, backingUndecided, backingOfClaim("PersistentVolumeClaim", pvc("new"), classes))
	require.Equal(t, backingUndecided, backingOfClaim("PersistentVolumeClaim", pvc(""), classes))
	require.Equal(t, backingUndecided, backingOfClaim("PersistentVolumeClaim", pvc("ceph"), nil))
}

// Criterion 8: the provisioner a claim records decides once its class is not
// known, and never against a known one: a claim restored from another cluster's
// backup carries that cluster's annotation.
func TestAClaimsRecordedProvisionerDecidesWithoutItsClass(t *testing.T) {
	classes := map[string]bool{"StorageClass/ceph": true, "StorageClass/ebs": false}
	const current, beta = "volume.kubernetes.io/storage-provisioner", "volume.beta.kubernetes.io/storage-provisioner"
	const ceph, ebs = "rook-ceph.rbd.csi.ceph.com", "ebs.csi.aws.com"
	for name, c := range map[string]struct {
		class       string
		annotations map[string]string
		want        claimBacking
	}{
		"Ceph, of an EBS class":          {"ebs", map[string]string{current: ceph}, backingOther},
		"EBS, of a Ceph class":           {"ceph", map[string]string{current: ebs}, backingCeph},
		"EBS, of a class not known":      {"gone", map[string]string{current: ebs}, backingUndecided},
		"EBS, of no class":               {"", map[string]string{current: ebs}, backingOther},
		"Ceph, of a deleted class":       {"gone", map[string]string{current: ceph}, backingCeph},
		"Ceph, of no class":              {"", map[string]string{current: ceph}, backingCeph},
		"beta alone":                     {"gone", map[string]string{beta: ceph}, backingCeph},
		"the current one before beta":    {"", map[string]string{current: ebs, beta: ceph}, backingOther},
		"an empty one records nothing":   {"gone", map[string]string{current: ""}, backingUndecided},
		"an empty one falls to the beta": {"gone", map[string]string{current: "", beta: ceph}, backingCeph},
	} {
		obj := scopedObject("PersistentVolumeClaim", "x", "storageClassName", c.class)
		obj.SetAnnotations(c.annotations)
		require.Equal(t, c.want, backingOfClaim("PersistentVolumeClaim", obj.Object, classes), name)
	}
}

// A command's echo (NotifyResourcePatched) of a claim is reported only for a
// Ceph-backed class; any other queues no echo, and an unknown class queues the
// scan that decides it.
func TestPatchEchoOfAClaimFollowsTheScope(t *testing.T) {
	gvk := schema.GroupVersionKind{Version: "v1", Kind: "PersistentVolumeClaim"}
	d := newCatalogDiscoverer()
	markRunning(d)
	d.setStorageClasses(map[string]bool{"StorageClass/ceph": true, "StorageClass/ebs": false})
	for class, want := range map[string][2]int{"ceph": {1, 0}, "ebs": {0, 0}, "new": {0, 1}} {
		obj := scopedObject("PersistentVolumeClaim", "x-"+class, "storageClassName", class)
		require.True(t, d.NotifyResourcePatched(gvk, &obj), class)
		require.Len(t, drainChanges(d), want[0], "echo of a %s claim", class)
		require.Equal(t, want[1], queuedScans(d), "scan for a %s claim", class)
	}
}
