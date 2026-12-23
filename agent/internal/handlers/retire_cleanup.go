package handlers

import (
	"context"
	"fmt"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kube"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/resourcepolicy"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// The cleanup objects of a retirement (docs/specs/cluster-retirement.md, D1 to
// D6): what Rook and the ceph-csi operator leave of a cluster once its objects
// are gone. The gates here run on the same live proofs as every other
// retirement write, and a proof that does not hold refuses with
// mutation_not_started.

var (
	retireConfigMapGVK = schema.GroupVersionKind{Version: "v1", Kind: "ConfigMap"}
	retirePVGVK        = schema.GroupVersionKind{Version: "v1", Kind: "PersistentVolume"}
)

// retireMonitorTarget proves the release of the disaster-protection finalizer
// of the monitors' ConfigMap or Secret. The object is not Terminating (nothing
// deletes it): the proof is that the namespace's only CephCluster is dead and
// has been Terminating for the grace, so its delete is under way. The finalizer
// must still sit at the index the patch names.
func retireMonitorTarget(ctx context.Context, rm kube.CommandResourceManager, gvk schema.GroupVersionKind, target *unstructured.Unstructured, removal resourcepolicy.RetirementFinalizerRemoval) (*unstructured.Unstructured, string) {
	finalizers := target.GetFinalizers()
	if removal.Index >= len(finalizers) || finalizers[removal.Index] != removal.Finalizer {
		return nil, fmt.Sprintf("finalizer_moved: %s is not finalizer %d of %s %s/%s", removal.Finalizer, removal.Index, gvk.Kind, target.GetNamespace(), target.GetName())
	}
	if err := retireProveClusterDead(ctx, rm, target.GetNamespace(), gvk, target, true); err != nil {
		return nil, err.Error()
	}
	return target, ""
}

// retireProveCSI proves a CephConnection or a ClientProfile of the ceph-csi
// operator belongs to a dead cluster and nothing uses it. The cluster is the
// one the connection names, never the namespace the object lives in: the
// operator's own namespace holds a living cluster on many installs.
func retireProveCSI(ctx context.Context, rm kube.CommandResourceManager, gvk schema.GroupVersionKind, target *unstructured.Unstructured) error {
	connection := target
	if gvk.Kind == "ClientProfile" {
		ref, _, _ := unstructured.NestedString(target.Object, "spec", "cephConnectionRef", "name")
		if ref == "" {
			return fmt.Errorf("connection_unattributed: ClientProfile %s/%s names no CephConnection", target.GetNamespace(), target.GetName())
		}
		connectionGVK := schema.GroupVersionKind{Group: gvk.Group, Version: gvk.Version, Kind: "CephConnection"}
		found, ok, err := retireGet(ctx, rm, connectionGVK, target.GetNamespace(), ref)
		switch {
		case err != nil:
			return fmt.Errorf("cannot read CephConnection %s/%s: %w", target.GetNamespace(), ref, err)
		case !ok || found == nil:
			return fmt.Errorf("connection_unattributed: CephConnection %s/%s of ClientProfile %s does not exist", target.GetNamespace(), ref, target.GetName())
		}
		connection = found
	}
	cluster := connection.GetName()
	endpoints, ok, err := retireGet(ctx, rm, retireConfigMapGVK, cluster, resourcepolicy.MonEndpointsConfigMapName)
	if err != nil {
		return fmt.Errorf("cannot read the monitor endpoints of %s: %w", cluster, err)
	}
	data := ""
	if ok && endpoints != nil {
		data, _, _ = unstructured.NestedString(endpoints.Object, "data", "data")
	}
	if !resourcepolicy.CSIConnectionOfCluster(connection.Object, cluster, data) {
		return fmt.Errorf("connection_unattributed: CephConnection %s/%s is not the one Rook made for the cluster of namespace %s (its name and its monitors must both match)", connection.GetNamespace(), connection.GetName(), cluster)
	}
	if err := retireProveClusterDead(ctx, rm, cluster, gvk, target, true); err != nil {
		return err
	}
	if gvk.Kind == "ClientProfile" {
		volumes, err := rm.ListResources(ctx, retirePVGVK, kube.ListOptions{})
		if err != nil {
			return fmt.Errorf("cannot read the PersistentVolumes: %w", err)
		}
		if volumes != nil {
			for i := range volumes.Items {
				if resourcepolicy.CSIVolumeNamesProfile(volumes.Items[i].Object, target.GetName()) {
					return fmt.Errorf("profile_in_use: PersistentVolume %s still names ClientProfile %s as its clusterID", volumes.Items[i].GetName(), target.GetName())
				}
			}
		}
		return nil
	}
	profiles, err := rm.ListResources(ctx, schema.GroupVersionKind{Group: gvk.Group, Version: gvk.Version, Kind: "ClientProfile"}, kube.ListOptions{Namespace: target.GetNamespace()})
	if err != nil {
		return fmt.Errorf("cannot read the ClientProfiles of %s: %w", target.GetNamespace(), err)
	}
	if profiles != nil {
		for i := range profiles.Items {
			if profiles.Items[i].GetDeletionTimestamp() == nil && resourcepolicy.CSIProfileOfConnection(profiles.Items[i].Object, target.Object) {
				return fmt.Errorf("connection_in_use: ClientProfile %s still names CephConnection %s", profiles.Items[i].GetName(), target.GetName())
			}
		}
	}
	return nil
}
