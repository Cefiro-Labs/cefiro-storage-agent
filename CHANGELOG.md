# Changelog

All notable changes to **Cefiro Storage Agent** are documented in this file.

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html). The agent has its own versions, independent of the platform it reports to.

## [Unreleased]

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

[Unreleased]: https://github.com/Cefiro-Labs/cefiro-storage-agent/compare/v1.0.0...HEAD
[1.0.0]: https://github.com/Cefiro-Labs/cefiro-storage-agent/releases/tag/v1.0.0
