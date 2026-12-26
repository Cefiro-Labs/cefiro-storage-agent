package eventbased

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"reflect"
	"testing"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/config"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/discover/core"
	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kube"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

func rookDeployment(name, namespace, uid, rv string, labels map[string]string) unstructured.Unstructured {
	meta := map[string]interface{}{
		"name": name, "namespace": namespace, "resourceVersion": rv,
	}
	if uid != "" {
		meta["uid"] = uid
	}
	if labels != nil {
		// Must be map[string]interface{}: unstructured.GetLabels() reads through
		// NestedStringMap and silently returns nothing for a map[string]string.
		// It went unnoticed while the fake keyed off the selector string instead
		// of the object's own labels.
		l := make(map[string]interface{}, len(labels))
		for k, v := range labels {
			l[k] = v
		}
		meta["labels"] = l
	}
	return unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": "apps/v1",
		"kind":       "Deployment",
		"metadata":   meta,
	}}
}

func csiDeployment(name string, specReplicas, statusReady, statusReplicas float64, image string) unstructured.Unstructured {
	return unstructured.Unstructured{Object: map[string]interface{}{
		"metadata": map[string]interface{}{"name": name, "namespace": "rook-ceph"},
		"spec": map[string]interface{}{
			"replicas": specReplicas,
			"template": map[string]interface{}{
				"spec": map[string]interface{}{
					"containers": []interface{}{
						map[string]interface{}{"image": image},
					},
				},
			},
		},
		"status": map[string]interface{}{
			"readyReplicas": statusReady,
			"replicas":      statusReplicas,
		},
	}}
}

func csiDaemonSet(name string, ready, desired float64) unstructured.Unstructured {
	return unstructured.Unstructured{Object: map[string]interface{}{
		"metadata": map[string]interface{}{"name": name, "namespace": "rook-ceph"},
		"status": map[string]interface{}{
			"numberReady":            ready,
			"desiredNumberScheduled": desired,
		},
	}}
}

func runRookOperatorScan(t *testing.T, rm *fakeObserver) ([]core.ResourceChange, map[string]struct{}, error) {
	t.Helper()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	d := NewEventBasedCephDiscoverer(rm, logger, config.DiscoveryConfig{FullScanInterval: time.Minute})

	var changes []core.ResourceChange
	batcher := &fullScanBatcher{scanTime: time.Now(), emit: func(cs *core.ChangeSet) error {
		changes = append(changes, cs.Updated...)
		return nil
	}}
	rookNS := make(map[string]struct{})
	err := d.scanRookOperators(batcher, rookNS, newWorkloadIndex(context.Background(), d, nil), clusterEvidence("rook-ceph"))
	if err == nil {
		if flushErr := batcher.flush(); flushErr != nil {
			t.Fatalf("flush: %v", flushErr)
		}
	}
	return changes, rookNS, err
}

func TestScanRookOperators_Discovers(t *testing.T) {
	op := rookDeployment("rook-ceph-operator", "rook-ceph", "uid-1", "42", map[string]string{"operator": "rook"})
	rm := &fakeObserver{items: map[string][]unstructured.Unstructured{"Deployment": {
		op,
		csiDeployment("ceph-csi-controller-manager", 1, 1, 1, "quay.io/cephcsi/ceph-csi-operator:v1.2.3"),
		csiDeployment("rbd-provisioner", 2, 2, 2, "ignored"),
		csiDaemonSet("csi-rbdplugin", 3, 3),
	}}}

	changes, rookNS, err := runRookOperatorScan(t, rm)
	if err != nil {
		t.Fatalf("scanRookOperators: %v", err)
	}
	if len(changes) != 1 {
		t.Fatalf("expected 1 RookOperator change, got %d", len(changes))
	}
	c := changes[0]
	if c.Identifier.Kind != "RookOperator" || c.Identifier.Name != "rook-ceph-operator" || c.Identifier.Namespace != "rook-ceph" {
		t.Fatalf("unexpected identifier: %+v", c.Identifier)
	}
	if c.ResourceVersion != "42" {
		t.Errorf("resourceVersion = %q, want 42", c.ResourceVersion)
	}
	if _, ok := rookNS["rook-ceph"]; !ok {
		t.Error("expected rook-ceph in rookNS map")
	}
}

// Deployment is built in: discovery not knowing it is a broken apiserver, not a
// cluster without operators. Reading it as "no operators" let a complete scan
// drop the live operator rows.
func TestScanRookOperators_UnknownDeploymentKindFails(t *testing.T) {
	rm := &fakeObserver{noCRD: map[string]bool{"Deployment": true}}
	changes, rookNS, err := runRookOperatorScan(t, rm)
	if err == nil {
		t.Fatal("a mapping miss for the built-in Deployment kind must fail the operator scan")
	}
	if len(changes) != 0 || len(rookNS) != 0 {
		t.Fatalf("expected nothing reported, got %d changes and %v", len(changes), rookNS)
	}
}

// A failed Deployment listing means the snapshot may be missing a live operator,
// and a "complete" scan without it would let the API's stale-cleanup delete its
// row — so the scan must abort rather than report a partial set.
func TestScanRookOperators_ListFailureAborts(t *testing.T) {
	rm := &fakeObserver{listErr: map[string]error{"Deployment": fmt.Errorf("apiserver timeout")}}
	_, _, err := runRookOperatorScan(t, rm)
	if err == nil {
		t.Fatal("expected error when the deployment listing fails")
	}
}

// _cefiro.csi carries the fleet status alone: the API reads only it and
// derives the operator version from the Deployment's image, so the agent no
// longer writes a version key.
func TestScanCSIHealth_Status(t *testing.T) { // NOSONAR -- cohesive protocol/orchestration contract keeps its invariants aligned.
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	cases := []struct {
		name    string
		deps    []unstructured.Unstructured
		dss     []unstructured.Unstructured
		want    map[string]interface{}
		wantNil bool
		// listFails makes both workload lists fail.
		listFails bool
	}{
		{
			name: "healthy",
			deps: []unstructured.Unstructured{
				csiDeployment("ceph-csi-controller-manager", 1, 1, 1, "quay.io/cephcsi/ceph-csi-operator:v9.0.0"),
				csiDeployment("rbd-provisioner", 2, 2, 2, ""),
				csiDeployment("cephfs-ctrlplugin", 1, 1, 1, ""),
			},
			dss:  []unstructured.Unstructured{csiDaemonSet("csi-rbdplugin", 3, 3)},
			want: map[string]interface{}{"status": "Healthy"},
		},
		{
			name: "degraded",
			deps: []unstructured.Unstructured{csiDeployment("rbd-provisioner", 2, 1, 2, "")},
			dss:  []unstructured.Unstructured{csiDaemonSet("csi-rbdplugin", 1, 3)},
			want: map[string]interface{}{"status": "Degraded"},
		},
		{
			name: "down",
			deps: []unstructured.Unstructured{csiDeployment("rbd-provisioner", 2, 0, 2, "")},
			dss:  []unstructured.Unstructured{csiDaemonSet("csi-rbdplugin", 0, 3)},
			want: map[string]interface{}{"status": "Down"},
		},
		{
			// Operator installed, no drivers yet: the fleet is legitimately empty, so
			// it is "None", NOT a red "Down" next to a green operator. The
			// controller's own rollout is the CSIOperator row's status, and must not
			// leak into the fleet verdict even while it is still 0/1.
			// "None" (read fine, nothing there), not "" — "" means the read failed,
			// and collapsing the two made the list render "—" for both.
			name: "controller only, no drivers → None",
			deps: []unstructured.Unstructured{
				csiDeployment("ceph-csi-controller-manager", 1, 0, 1, "quay.io/cephcsi/ceph-csi-operator:v1.0.4"),
			},
			want: map[string]interface{}{"status": "None"},
		},
		{
			// Nothing could be read, so the verdict must stay absent rather than
			// claim an empty fleet.
			name:      "nil when both workload lists fail",
			listFails: true,
			wantNil:   true,
		},
		{
			// Only one of the two roles exists: the fleet is half installed, which
			// no verdict describes.
			name: "provisioner only, no node plugin → unknown",
			deps: []unstructured.Unstructured{csiDeployment("rbd-provisioner", 2, 2, 2, "")},
			want: map[string]interface{}{"status": ""},
		},
		{
			name: "node plugin only, no provisioner → unknown",
			dss:  []unstructured.Unstructured{csiDaemonSet("csi-rbdplugin", 3, 3)},
			want: map[string]interface{}{"status": ""},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var rm kube.ResourceObserver
			if tc.listFails {
				// Both Deployment and DaemonSet namespace lists fail.
				rm = &fakeObserver{listErr: map[string]error{"Deployment": fmt.Errorf("list denied"), "DaemonSet": fmt.Errorf("list denied")}}
			} else {
				rm = &fakeObserver{items: map[string][]unstructured.Unstructured{"Deployment": tc.deps, "DaemonSet": tc.dss}}
			}
			d := NewEventBasedCephDiscoverer(rm, logger, config.DiscoveryConfig{FullScanInterval: time.Minute})
			got := d.scanCSIHealth("rook-ceph", newWorkloadIndex(context.Background(), d, nil))
			if tc.wantNil {
				if got != nil {
					t.Fatalf("expected nil CSI health, got %#v", got)
				}
				return
			}
			if !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("scanCSIHealth() = %#v, want %#v", got, tc.want)
			}
		})
	}
}

// A HALF-read snapshot must not produce a verdict either. The Deployments here
// are all ready, so counting them alone reports "Healthy" while the nodeplugin
// DaemonSets — possibly entirely down — were never read. Same contract as
// csiWorkloadReadiness: either read failing means unknown, not healthy.
func TestScanCSIHealth_HalfReadIsNil(t *testing.T) {
	rm := &fakeObserver{
		items:   map[string][]unstructured.Unstructured{"Deployment": {csiDeployment("rbd-provisioner", 2, 2, 2, "")}},
		listErr: map[string]error{"DaemonSet": fmt.Errorf("apiserver timeout")},
	}
	d := NewEventBasedCephDiscoverer(rm, slog.New(slog.NewTextHandler(io.Discard, nil)), config.DiscoveryConfig{})
	if got := d.scanCSIHealth("rook-ceph", newWorkloadIndex(context.Background(), d, nil)); got != nil {
		t.Fatalf("a half-read snapshot must yield no verdict, got %#v", got)
	}
}

func TestKnownCount(t *testing.T) {
	obj := map[string]interface{}{
		"status": map[string]interface{}{
			"readyReplicas": float64(7),
			"intVal":        4,
			"int64Val":      int64(9),
			"bad":           "x",
		},
	}
	if got := knownCount(obj, "status", "readyReplicas"); got != 7 {
		t.Errorf("float64 path = %d, want 7", got)
	}
	if got := knownCount(obj, "status", "intVal"); got != 4 {
		t.Errorf("int path = %d, want 4", got)
	}
	if got := knownCount(obj, "status", "int64Val"); got != 9 {
		t.Errorf("int64 path = %d, want 9", got)
	}
	if got := knownCount(obj, "status", "missing"); got != -1 {
		t.Errorf("missing key = %d, want unknown -1", got)
	}
	if got := knownCount(obj, "status", "bad"); got != -1 {
		t.Errorf("bad type = %d, want unknown -1", got)
	}
	if got := knownCount(obj, "nope"); got != -1 {
		t.Errorf("invalid intermediate = %d, want unknown -1", got)
	}
	if got := knownCount(obj); got != -1 {
		t.Errorf("empty key path = %d, want unknown -1", got)
	}
}

func TestScanRookConfigMaps_EmptyAndError(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	t.Run("empty list", func(t *testing.T) {
		rm := &fakeObserver{}
		d := NewEventBasedCephDiscoverer(rm, logger, config.DiscoveryConfig{FullScanInterval: time.Minute})
		batcher := &fullScanBatcher{scanTime: time.Now(), emit: func(*core.ChangeSet) error { return nil }}
		if err := d.scanRookConfigMaps(context.Background(), nil, batcher); err != nil {
			t.Fatalf("empty list: %v", err)
		}
	})

	t.Run("list error propagates", func(t *testing.T) {
		rm := &fakeObserver{listErr: map[string]error{"ConfigMap": fmt.Errorf("configmap list failed")}}
		d := NewEventBasedCephDiscoverer(rm, logger, config.DiscoveryConfig{FullScanInterval: time.Minute})
		batcher := &fullScanBatcher{scanTime: time.Now(), emit: func(*core.ChangeSet) error { return nil }}
		if err := d.scanRookConfigMaps(context.Background(), nil, batcher); err == nil {
			t.Fatal("expected list error")
		}
	})
}

// Per-driver plugin health: the Driver CRD's status is empty, so health rolls
// up from the "<driver>-ctrlplugin" Deployment + "<driver>-nodeplugin" DaemonSet.
func TestCSIDriverHealth(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	rm := &fakeObserver{items: map[string][]unstructured.Unstructured{
		"Deployment": {
			csiDeployment("rbd.csi.ceph.com-ctrlplugin", 1, 1, 1, ""),
			csiDeployment("cephfs.csi.ceph.com-ctrlplugin", 1, 0, 1, ""),
		},
		"DaemonSet": {
			csiDaemonSet("rbd.csi.ceph.com-nodeplugin", 3, 3),
			csiDaemonSet("cephfs.csi.ceph.com-nodeplugin", 1, 3),
		},
	}}
	d := NewEventBasedCephDiscoverer(rm, logger, config.DiscoveryConfig{FullScanInterval: time.Minute})
	readiness, err := d.csiWorkloadReadiness("rook-ceph", newWorkloadIndex(context.Background(), d, nil))
	if err != nil {
		t.Fatalf("csiWorkloadReadiness returned error: %v", err)
	}

	cases := map[string]string{
		"rbd.csi.ceph.com":    "Healthy",  // both plugins fully ready
		"cephfs.csi.ceph.com": "Degraded", // partial readiness
		"nvmeof.csi.ceph.com": "",         // no workloads → unknown, never Down
	}
	for driver, want := range cases {
		if got := csiDriverHealth(readiness, driver); got != want {
			t.Errorf("csiDriverHealth(%s) = %q, want %q", driver, got, want)
		}
	}

	// All plugins present but nothing ready → Down.
	down := map[string][2]int{"x-ctrlplugin": {0, 1}, "x-nodeplugin": {0, 3}}
	if got := csiDriverHealth(down, "x"); got != "Down" {
		t.Errorf("csiDriverHealth(down) = %q, want Down", got)
	}

	// Neither workload list readable → nil map → unknown.
	if got := csiDriverHealth(nil, "rbd.csi.ceph.com"); got != "" {
		t.Errorf("csiDriverHealth(nil) = %q, want empty", got)
	}
}

// An unreadable CSI fleet must still WRITE _cefiro.csi. The API merges _cefiro
// shallowly, so omitting the key kept the previous value forever: the CSIOperator
// row stayed "Healthy" with a fresh last_reported_at while the nodeplugins were
// down. "" (not read) stays distinct from "None" (read, no drivers).
func TestScanCSIOperators_UnreadFleetWritesEmptyKey(t *testing.T) {
	rm := &fakeObserver{
		items:   map[string][]unstructured.Unstructured{"Deployment": {csiDeployment("ceph-csi-operator-controller-manager", 1, 1, 1, "q.io/ceph-csi-operator:v1.2.3")}},
		listErr: map[string]error{"DaemonSet": fmt.Errorf("apiserver timeout")}, // half-read → scanCSIHealth returns nil
	}
	d := NewEventBasedCephDiscoverer(rm, slog.New(slog.NewTextHandler(io.Discard, nil)), config.DiscoveryConfig{})

	var changes []core.ResourceChange
	batcher := &fullScanBatcher{scanTime: time.Now(), emit: func(cs *core.ChangeSet) error {
		changes = append(changes, cs.Updated...)
		return nil
	}}
	if err := d.scanCSIOperators(batcher, map[string]struct{}{}, newWorkloadIndex(context.Background(), d, nil), clusterEvidence("rook-ceph")); err != nil {
		t.Fatalf("scanCSIOperators: %v", err)
	}
	if err := batcher.flush(); err != nil {
		t.Fatalf("flush: %v", err)
	}
	if len(changes) != 1 {
		t.Fatalf("expected one CSIOperator change, got %d", len(changes))
	}
	data := changeData(t, changes[0])
	mon, _ := data["_cefiro"].(map[string]interface{})
	csi, ok := mon["csi"].(map[string]interface{})
	if !ok {
		t.Fatalf("_cefiro.csi must be written even when unread (a missing key freezes the API row), got %#v", mon)
	}
	if csi["status"] != "" {
		t.Fatalf("unread fleet status = %#v, want \"\" (unknown, not None/Healthy)", csi["status"])
	}
}
