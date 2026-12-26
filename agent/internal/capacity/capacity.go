// Package capacity builds the capacity censuses the agent sends for plan
// limits (docs/specs/capacity-census.md): the installation's CephClusters, and
// for each Ceph namespace the Kubernetes Node every OSD of its OSD map is
// counted on. It reads only through the kube read ports.
package capacity

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"time"

	"github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/kube"
	"github.com/Cefiro-Labs/cefiro-storage-agent/protocol/capacitywire"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// The census reads. The installation identity is the kube-system Namespace's
// UID; OSD placement comes from the OSD Pods and the Nodes.
var (
	censusNamespaceGVK      = schema.GroupVersionKind{Version: "v1", Kind: "Namespace"}
	censusNamespaceSelector = "metadata.name=kube-system"
	censusClusterGVK        = schema.GroupVersionKind{Group: "ceph.rook.io", Version: "v1", Kind: "CephCluster"}
	censusNodeGVK           = schema.GroupVersionKind{Version: "v1", Kind: "Node"}
	censusPodGVK            = schema.GroupVersionKind{Version: "v1", Kind: "Pod"}
)

// ClustersAccess is the access Clusters reads with, for the pre-flight: the
// kube-system Namespace by name, every CephCluster, and the CRD read that
// confirms a missing CephCluster kind.
func ClustersAccess() []kube.Access {
	return slices.Concat(
		kube.ReadAccess(censusNamespaceGVK, censusNamespaceSelector, false, "list"),
		kube.ReadAccess(censusClusterGVK, "", false, "list"),
		[]kube.Access{kube.ConfirmAbsenceAccess},
	)
}

// StorageAccess is the access Storage and NodeUIDs read with: the clusters'
// census, every Node and the OSD Pods.
func StorageAccess() []kube.Access {
	return slices.Concat(
		ClustersAccess(),
		kube.ReadAccess(censusNodeGVK, "", false, "list"),
		kube.ReadAccess(censusPodGVK, "", false, "list"),
	)
}

// capacityList retains bounded pages and rejects partial or unexpectedly large censuses.
func capacityList(ctx context.Context, rm kube.ResourceLister, gvk schema.GroupVersionKind, opts kube.ListOptions) ([]unstructured.Unstructured, error) {
	if rm == nil {
		return nil, fmt.Errorf("capacity resource reader unavailable")
	}
	opts.Limit = 500
	opts.SinglePage = true
	out := []unstructured.Unstructured{}
	version := ""
	err := kube.ForEachPage(ctx, metav1.ListOptions{ResourceVersion: opts.ResourceVersion, Continue: opts.Continue}, func(ctx context.Context, page metav1.ListOptions) (*unstructured.UnstructuredList, error) {
		opts.Continue, opts.ResourceVersion = page.Continue, page.ResourceVersion
		return rm.ListResources(ctx, gvk, opts)
	}, func(page *unstructured.UnstructuredList) error {
		if version != "" && page.GetResourceVersion() != version {
			return fmt.Errorf("census version changed")
		}
		version = page.GetResourceVersion()
		out = append(out, page.Items...)
		if len(out) > capacitywire.MaxItems {
			return fmt.Errorf("capacity census exceeds bound")
		}
		return nil
	})
	switch {
	case errors.Is(err, kube.ErrNilPage):
		return nil, fmt.Errorf("missing census page: %w", err)
	case errors.Is(err, kube.ErrRepeatedContinue):
		return nil, fmt.Errorf("repeated census cursor: %w", err)
	case err != nil:
		return nil, err
	}
	return out, nil
}

// Reader is the capacity census's read port: listings plus the CRD absence
// check, which an empty census needs before it may claim that no CephCluster
// exists.
type Reader interface {
	kube.ResourceLister
	kube.KindAbsenceConfirmer
}

// Clusters lists the installation's CephClusters. The API takes the result as
// the truth (it deletes every other capacity_clusters row of the
// installation), so an unknown CephCluster kind yields an empty census only
// once kube.ConfirmAbsent confirms its CRD is gone.
func Clusters(ctx context.Context, rm Reader) (capacitywire.Clusters, error) {
	c := capacitywire.Clusters{CollectedAt: time.Now(), Clusters: []capacitywire.Cluster{}}
	ns, e := capacityList(ctx, rm, censusNamespaceGVK, kube.ListOptions{FieldSelector: censusNamespaceSelector})
	if e != nil {
		return c, e
	}
	if len(ns) != 1 || ns[0].GetUID() == "" {
		return c, fmt.Errorf("installation identity unavailable")
	}
	c.InstallationUID = string(ns[0].GetUID())
	clusters, e := capacityList(ctx, rm, censusClusterGVK, kube.ListOptions{})
	if e != nil {
		var absent *kube.CRDNotFoundError
		if errors.As(e, &absent) {
			// An empty census is a claim that no cluster exists; discovery
			// briefly missing the group must not make it.
			if ce := kube.ConfirmAbsent(ctx, rm, censusClusterGVK); ce != nil {
				return c, ce
			}
			return c, c.Validate()
		}
		return c, e
	}
	for _, r := range clusters {
		c.Clusters = append(c.Clusters, capacitywire.Cluster{Namespace: r.GetNamespace(), Name: r.GetName(), UID: string(r.GetUID())})
	}
	return c, c.Validate()
}

// NodeUIDs maps every Node name to its UID. The list is served from the
// apiserver's watch cache (resourceVersion "0"): placement only needs a recent
// Node set, not a quorum read of every Node on each collection.
func NodeUIDs(ctx context.Context, rm kube.ResourceLister) (map[string]string, error) {
	nodes, e := capacityList(ctx, rm, censusNodeGVK, kube.ListOptions{ResourceVersion: "0", MetadataOnly: true})
	if e != nil {
		return nil, e
	}
	uids := make(map[string]string, len(nodes))
	for _, n := range nodes {
		uids[n.GetName()] = string(n.GetUID())
	}
	return uids, nil
}

// Storage requires a full OSD map. Missing placement is explicit: the API
// preserves the last known assignment instead of deleting a down/out OSD's host.
// nodeUIDs is the caller's Node listing (NodeUIDs), shared by every namespace
// of one collection cycle.
func Storage(ctx context.Context, rm Reader, namespace string, dump, metadata json.RawMessage, at time.Time, nodeUIDs map[string]string) (capacitywire.Storage, error) {
	d, e := parseCapacityOSDMap(dump)
	if e != nil {
		return capacitywire.Storage{}, e
	}
	clusters, e := Clusters(ctx, rm)
	if e != nil {
		return capacitywire.Storage{}, e
	}
	c := capacitywire.Storage{InstallationUID: clusters.InstallationUID, FSID: d.FSID, CollectedAt: at, OSDs: []capacitywire.OSD{}}
	for _, cl := range clusters.Clusters {
		if cl.Namespace == namespace {
			c.Cluster = cl
		}
	}
	pods, e := capacityList(ctx, rm, censusPodGVK, kube.ListOptions{Namespace: namespace, LabelSelector: "app=rook-ceph-osd", PlacementOnly: true})
	if e != nil {
		return c, e
	}
	hosts, ambiguous := osdPodHosts(pods)
	// Metadata is a fallback for down OSDs without a pod. Never use CRUSH's logical
	// host for portable PVC-backed OSDs when actual pod placement is available.
	var metas []struct {
		ID       *int   `json:"id"`
		Hostname string `json:"hostname"`
	}
	if e = json.Unmarshal(metadata, &metas); e != nil {
		return c, e
	}
	for _, m := range metas {
		if m.ID == nil || *m.ID < 0 {
			continue // an entry without an identity is no OSD's metadata, never OSD 0's
		}
		setFallbackOSDHost(hosts, *m.ID, m.Hostname)
	}
	for _, o := range *d.OSDs {
		host := hosts[*o.ID]
		node := capacitywire.OSD{ID: *o.ID}
		if !ambiguous[*o.ID] && nodeUIDs[host] != "" {
			node.NodeName = host
			node.NodeUID = nodeUIDs[host]
		}
		c.OSDs = append(c.OSDs, node)
	}
	return c, c.Validate()
}

func osdPodHosts(pods []unstructured.Unstructured) (map[int]string, map[int]bool) {
	hosts := map[int]string{}
	ambiguous := map[int]bool{}
	for _, p := range pods {
		id, e := strconv.Atoi(p.GetLabels()["ceph-osd-id"])
		if e != nil {
			continue
		}
		host, _, _ := unstructured.NestedString(p.Object, "spec", "nodeName")
		phase, _, _ := unstructured.NestedString(p.Object, "status", "phase")
		if host == "" || p.GetDeletionTimestamp() != nil || phase == "Succeeded" || phase == "Failed" {
			continue
		}
		if old := hosts[id]; old != "" && old != host {
			ambiguous[id] = true
		}
		hosts[id] = host
	}
	return hosts, ambiguous
}

type capacityOSDMap struct {
	FSID string `json:"fsid"`
	OSDs *[]struct {
		ID *int `json:"osd"`
	} `json:"osds"`
}

func parseCapacityOSDMap(dump json.RawMessage) (capacityOSDMap, error) {
	var d capacityOSDMap
	if e := json.Unmarshal(dump, &d); e != nil {
		return d, e
	}
	if d.OSDs == nil || d.FSID == "" {
		return d, fmt.Errorf("incomplete OSD map")
	}
	for _, o := range *d.OSDs {
		if o.ID == nil || *o.ID < 0 {
			return d, fmt.Errorf("missing or invalid OSD identity")
		}
	}
	return d, nil
}

func setFallbackOSDHost(hosts map[int]string, id int, hostname string) {
	if hosts[id] == "" {
		hosts[id] = hostname
	}
}
