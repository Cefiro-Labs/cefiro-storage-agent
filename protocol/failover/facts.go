package failover

import "time"

// Facts is what the API knows of one group's two clusters, from stored rows
// only (criteria 3, 5 to 9): the domain decides states, plans and the next
// step of a run from it and never reads anything else.
type Facts struct {
	Now       time.Time
	Namespace string
	Home      Side
	Peer      Side
	// OpenRun is the group's run that has not ended, LastRun the latest one
	// that has (nil when none).
	OpenRun *Run
	LastRun *Run
	// LastMove is the latest successful failover, failback or relocate.
	LastMove *Run
	// OtherRun is the namespace's run with another peer that has not ended. It
	// blocks this group's runs, since one namespace holds one open run, but it
	// is not this group's to show, resume, abort or supersede.
	OtherRun *Run
}

// Side is one cluster of a group as the API stores it.
type Side struct {
	Agent   AgentFacts
	Cluster ClusterFacts
	// Driver is the cluster's Ceph-CSI RBD driver (the csi.ceph.io Driver CR).
	Driver DriverFacts
	// CSIAddonsConnected says a CSIAddonsNode of the RBD driver reports
	// Connected: the CRDs, the controller and the sidecar run (criterion 3).
	CSIAddonsConnected bool
	// RBDMirrorReady says a CephRBDMirror of the cluster is Ready (D15).
	RBDMirrorReady bool
	// Pools are the cluster's CephBlockPools by Ceph pool name.
	Pools map[string]PoolFacts
	// StorageClasses by name.
	StorageClasses map[string]StorageClassFacts
	// ClientProfiles are the names of the driver's ClientProfiles.
	ClientProfiles []string
	// Claims and Replications are those of the group's namespace on this side.
	Claims       []ClaimFacts
	Replications []ReplicationFacts
	// Classes are the cluster's VolumeReplicationClasses by name.
	Classes map[string]ClassFacts
	// Mappings are the names of the ClientProfileMappings of the driver's namespace.
	Mappings []string
	// Fences are the cluster's NetworkFences.
	Fences []FenceFacts
	// Images are this cluster's reports of the group's images, by
	// ImageKey(pool, rados namespace, image), from the ceph_mirroring
	// observation (docs/specs/mirroring.md).
	Images map[string]ImageFacts
}

// ImageKey keys Side.Images.
func ImageKey(pool, radosNamespace, image string) string {
	return pool + "/" + radosNamespace + "/" + image
}

// AgentFacts is a side's agent.
type AgentFacts struct {
	ID        string
	ProjectID string
	Name      string
	Connected bool
	// DisconnectedSince is when the agent was last seen, while it is not
	// connected.
	DisconnectedSince *time.Time
	Capabilities      []string
	// ExecutesVolumes is the management policy's verdict on `volumes`; nil
	// when it could not be read (D12).
	ExecutesVolumes *bool
}

// ClusterFacts is a side's CephCluster.
type ClusterFacts struct {
	ID        string
	Name      string
	Namespace string
	UID       string
	FSID      string
	// HostNetwork says the CephCluster runs on host networking (D8).
	HostNetwork bool
	// Stale says the observation of the cluster is missing or older than the
	// mirroring read's staleness bound (criterion 9).
	Stale      bool
	ObservedAt *time.Time
}

// DriverFacts is a side's RBD driver.
type DriverFacts struct {
	Found bool
	// Name is the driver's name, its provisioner (…rbd.csi.ceph.com).
	Name string
	// Namespace is the driver's namespace, where its ClientProfiles and the
	// ClientProfileMapping live.
	Namespace        string
	DeployCSIAddons  bool
	GenerateOMapInfo bool
}

// PoolFacts is one CephBlockPool of a side.
type PoolFacts struct {
	Name      string
	Namespace string
	UID       string
	// PoolID is the pool's status.poolID, nil when Rook has not written it.
	PoolID *int
	// Mode is the pool's spec.mirroring.mode (image, pool) when mirroring is
	// enabled, "" when it is not.
	Mode string
	// PulledBy are the FSIDs of the clusters that pull this pool, as the
	// mirroring verdict joins them.
	PulledBy []string
	// Protected says the mirroring verdict of the pool is protected.
	Protected bool
	// Verdict is the mirroring verdict of the pool as the mirroring read gives
	// it (docs/specs/mirroring.md), "" when the facts do not carry it: then
	// only Protected counts, and any other verdict degrades the group.
	Verdict string
}

// StorageClassFacts is one StorageClass of a side.
type StorageClassFacts struct {
	Name           string
	Provisioner    string
	Pool           string
	ClusterID      string
	RadosNamespace string
	// The provisioner secret its parameters name.
	SecretName      string
	SecretNamespace string
}

// ClaimFacts is one stored PersistentVolumeClaim of the group's namespace.
type ClaimFacts struct {
	Name            string
	UID             string
	ResourceVersion string
	StorageClass    string
	VolumeName      string
	Phase           string
	AccessModes     []string
	Storage         string
	VolumeMode      string
	Labels          map[string]string
	// RecoveredFrom is the RecoveredFromAnnotation, set on a claim Cefiro
	// recovered.
	RecoveredFrom string
	// CreatedAt is the claim's creationTimestamp.
	CreatedAt *time.Time
}

// ReplicationFacts is one stored VolumeReplication of the group's namespace.
type ReplicationFacts struct {
	Name            string
	UID             string
	ResourceVersion string
	Labels          map[string]string
	// DataSource is the claim spec.dataSource names.
	DataSource string
	Class      string
	// State is spec.replicationState; StatusState is status.state.
	State       string
	StatusState string
	AutoResync  bool
	// Conditions are the status conditions by type: true when their status
	// is True.
	Conditions   map[string]bool
	LastSyncTime *time.Time
	Message      string
	// Recovery is the parsed RecoveryAnnotation; nil when missing or invalid.
	Recovery *RecoveryRecord
	// ObservedAt is when the stored row was last reported.
	ObservedAt *time.Time
}

// ClassFacts is one stored VolumeReplicationClass.
type ClassFacts struct {
	Name        string
	Provisioner string
	Interval    string
	// Mode is the class's mirroringMode parameter ("snapshot" or "journal"), "" when it names none.
	Mode   string
	Cefiro bool
}

// FenceFacts is one stored NetworkFence.
type FenceFacts struct {
	Name        string
	UID         string
	Labels      map[string]string
	State       string
	Result      string
	Generation  int64
	Terminating bool
	CIDRs       []string
	// ReportedAt is when the inventory last reported the fence's row (nil: not known).
	ReportedAt *time.Time
}

// Confirmed reports an applied fence on its original specification. CSI-Addons
// writes the same result for an unfence and does not bind it to a generation.
// Cefiro only creates and deletes its fence, so any spec edit needs a new review.
func (f FenceFacts) Confirmed() bool {
	return f.State == FenceStateFenced && f.Result == "Succeeded" && f.Generation == 1 && !f.Terminating
}

// changed distinguishes contrary evidence from a pending or older inventory row.
func (f FenceFacts) changed() bool {
	return f.State != FenceStateFenced || f.Generation > 1 || f.Terminating
}

// ImageFacts is one cluster's report of an image (the mirroring observation).
type ImageFacts struct {
	Primary      bool
	Mirrored     bool
	State        string
	LastSyncedAt *time.Time
	LagSeconds   *int64
	// Lagging is the mirroring read's own call that the copy is behind or missing (docs/specs/mirroring.md): the
	// only lag signal of a journal-mode copy, and the one of a copy whose first sync has not finished.
	Lagging bool
	// ReplayState is the copy's own status in Ceph's words ("up+replaying", "up+stopped", "down+replaying"...):
	// the non-primary site's local status as the mirroring read joins the two clusters' reports, the daemon's state
	// (Up) and the site's state together. "" when no report holds a copy, or the copy's cluster reports no local
	// site for it.
	ReplayState string
	ReportedAt  *time.Time
}

// ReplayStateReplaying is the copy status of a healthy mirror: the peer daemon is up and applying the primary's changes.
const ReplayStateReplaying = "up+replaying"
