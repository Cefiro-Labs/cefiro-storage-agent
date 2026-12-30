# Changelog

All notable changes to **Cefiro Storage Agent** are documented in this file.

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html). The agent has its own versions, independent of the platform it reports to.

## [Unreleased]

## [1.2.1] - 2026-12-30

**Cefiro Storage Agent 1.2.1 delivers inventory changes faster over high-latency connections and collects logs and node metrics in parallel.**

### Reporting and collection

- The agent can send several batches of changes while it waits for acknowledgements. It waits for earlier batches to be acknowledged before marking a full scan complete.
- Startup permission checks, log collection and node filesystem queries now run with bounded concurrency. A slow source holds up fewer other sources.
- The agent processes Kubernetes events and Ceph status reports with less overhead. When a telemetry destination is unavailable, the agent spends less time managing the queue of pending exports.

### Good to know when updating

- Upgrade Cefiro Storage Platform to 1.2.2 first, then update the agent in each cluster. Existing installations keep their current agent until you roll out the new version.

## [1.2.0] - 2026-12-28

**The agent reconnects sooner after an outage and does much less work in clusters that create and delete snapshots constantly.**

### Changed

- **Reconnection:** After the platform was unreachable, both agent streams come back sooner: typically about 23 seconds after a 150-second outage, instead of over two minutes. While it is down, the agent retries more often than before. A client certificate that the platform refuses still backs off for up to 5 minutes.
- **Snapshot discovery:** Creating or deleting a Ceph-backed `VolumeSnapshot` updates the storage allowlist incrementally instead of queuing a full cluster scan, which lowers CPU use and load on the Kubernetes API. Whatever the watch cannot decide still queues a scan.

### Fixed

- **Claims and snapshots reported late:** A claim that gets its class while a scan runs, a snapshot moved to another class and changes to group snapshots no longer wait for the next scheduled scan. After a failed list, one more scan is queued to recover what it missed.
- **Volumes of other storage drivers:** They no longer queue a full scan each while another scan is running.

### Good to know when updating

- **Order:** Update Cefiro Storage Platform to 1.2.0 before the agent. Against an older platform the agent works, but it can reconnect more slowly in some cases.
- **Snapshots deleted through GitOps:** When a merged change deletes a snapshot, its confirmation can take up to one `discovery.full_scan_interval` (5 minutes by default).

## [1.1.0] - 2026-12-26

### Changed

- **Claim discovery:** Adding or deleting a Ceph-backed `PersistentVolumeClaim` updates the storage allowlist incrementally instead of triggering a full cluster rescan, including changes that arrive while a scan is running.
- **Capacity census:** OSD pod placement reads use typed protobuf listings and keep only placement fields; node UID lookups use metadata-only listings.
- **Kubernetes API keepalive:** Detects dropped HTTP/2 connections to the Kubernetes API server in 20 s instead of 45 s.
- **Documentation:** Updated the repository README with installation guidance, status badges, and architecture overview.

### Fixed

- **Node and CSI mount maintenance:**
  - Re-reads Kubernetes and Ceph state after a lost answer instead of stalling an active step, cordon verification, node restore, or cancellation.
  - Bounds every maintenance action (35 s, 50 s on start) and journal checkpoint write (5 s) so a hanging read finishes cleanly before the caller times out.
  - Shares status reads per target so panel polls do not block active steps, Finish, or Cancel, and re-reads the journal if a status check times out.
  - Allows a maintenance whose cancellation stopped to restart cancellation cleanly.
- **RBD mirroring and failover:** Reads mirror replayer connections where Ceph reports them, and avoids retrying pool or replication patches once the object's spec changed or deletion started.
- **Command results and backpressure:** Preserves mutation outcomes when the result queue is saturated, re-reads Ceph after an unknown outcome, and returns a consistent `agent busy:` prefix so callers distinguish load shedding from unsupported commands.
- **Volume inventory:** Keeps volumes whose `StorageClass` was deleted in the inventory by falling back to the claim's recorded storage-provisioner annotation when the class is absent.
- **Object store ownership:** Recognizes buckets and users managed by peer `CephObjectStore` instances sharing the same zone before allowing RGW mutations.
- **Native Ceph metrics:** Reads native operation-slot gauges at scrape time.
- **Shared protocol (`protocol/`):** Refined OSD retirement planning, failover plan construction, placement-group inventory parsing, and resource JSON validation.

## [1.0.0] - 2026-12-20

The first release of Cefiro Storage Agent. It replaces the releases published as Cefiro Agent before the rename. The image, the chart, the namespace and the credentials Secret have new names, so install it as a new agent instead of upgrading an old one.

### Added

- **Kubernetes and Rook/Ceph discovery (`agent/`):** Complete, paginated discovery, with resource watches and events between scans. Kubernetes `Secret` objects are never reported.
- **Ceph monitoring and operations:** A native collector (`librados` and `librbd` 20.2.4) for health, daemons, pools, placement groups, mirroring, snapshots and client performance. Ceph commands are limited to an explicit allowlist.
- **Maintenance:** Node maintenance that respects PodDisruptionBudgets, CSI mount maintenance, RBD mirroring peering, and failover and failback.
- **Telemetry:** Kubelet, node and Prometheus metrics, pod logs, and export to your own OTLP, Prometheus and log backends.
- **Shared protocol (`protocol/`):** The gRPC and Protobuf definitions and the packages the agent shares with the platform.
- **Image and chart:** `ghcr.io/cefiro-labs/cefiro-storage-agent` and `oci://ghcr.io/cefiro-labs/charts/cefiro-storage-agent`. Both have the number of the release, and so does the version the agent reports to the console. Each release names the image digest it was tested with.

### Security

- **Outbound connections only:** OAuth2 client credentials over verified HTTPS, and gRPC over TLS. Plain connections need `api.allowInsecureTransport=true`, meant for local development.
- **Least privilege:** Operator installation, node access, maintenance and mirroring permissions can each be turned off in the chart. By default the agent reads only the Secrets the chart names. On Kubernetes 1.30 and later, admission policies also limit what the agent may write.
- **Runtime-only image:** It runs as the fixed user `65532` and ships no account tools.
- **Signed artifacts:** The image and the chart are signed with Cosign. The image carries an SBOM and provenance.

[Unreleased]: https://github.com/Cefiro-Labs/cefiro-storage-agent/compare/v1.2.1...HEAD
[1.2.1]: https://github.com/Cefiro-Labs/cefiro-storage-agent/compare/v1.2.0...v1.2.1
[1.2.0]: https://github.com/Cefiro-Labs/cefiro-storage-agent/compare/v1.1.0...v1.2.0
[1.1.0]: https://github.com/Cefiro-Labs/cefiro-storage-agent/compare/v1.0.0...v1.1.0
[1.0.0]: https://github.com/Cefiro-Labs/cefiro-storage-agent/releases/tag/v1.0.0
