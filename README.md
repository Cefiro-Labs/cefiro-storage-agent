# Cefiro Storage Agent

[![OpenSSF Best Practices](https://www.bestpractices.dev/projects/18289/badge)](https://www.bestpractices.dev/projects/18289)

The open-source in-cluster Kubernetes and Ceph/Rook monitoring agent for [Cefiro Storage](https://storage.cefiro.io).

Cefiro Storage Agent runs inside your Kubernetes cluster, discovers Rook/Ceph and storage resources, collects RADOS/RBD/CephFS state and node/kubelet metrics, and opens outbound OAuth2-authenticated TLS gRPC streams to the Cefiro control plane (SaaS or self-hosted). Publishing this codebase under the Apache-2.0 license makes every RBAC permission, outbound data payload, admission policy, and Ceph command handler independently auditable.

## Repository layout

- `agent/` — Go binary (`cmd/server`) and internal discovery, Ceph RADOS/RGW, Kubernetes, kubelet scraper, telemetry exporter, and command-handling packages.
- `protocol/` — Shared gRPC/Protobuf definitions (`api/v1`) and wire-contract packages exchanged between the agent and Cefiro control plane.
- `deploy/helm/cefiro-storage-agent/` — Helm chart for installing and configuring the agent in a Kubernetes cluster.
- `deploy/helm/cefiro-storage-common/` — Shared library chart vendored by `cefiro-storage-agent`.
- `Dockerfile` — Multi-stage build with pinned Ceph (`librados` / `librbd`) runtime and native test stage.
- `agent/VERSION` — Number of the agent's releases, which the image, the chart and the running agent carry.

## Security and auditability

- **Outbound-only connectivity:** The agent initiates outbound HTTPS OAuth2 client-credentials token requests and bidirectional gRPC streams over verified TLS (`api.grpcTlsEnabled=true` by default). It never requires inbound cluster ingress.
- **Scoped Kubernetes data:** What leaves the cluster is bounded by `agent/internal/discover/` and `agent/internal/cephstack/`. Kubernetes `Secret` objects are never serialized or reported over `ReportChanges`.
- **Scoped writes and admission guardrails:** Write paths are enforced in code (`agent/internal/kube/write_inventory_test.go`), reflected in `deploy/helm/cefiro-storage-agent/templates/rbac.yaml`, and optionally constrained on Kubernetes 1.30+ by `ValidatingAdmissionPolicy` (`rbac.workloadWritePolicy` and `mountMaintenance.admissionPolicy`).
- **Ceph allowlist:** Native Ceph administrative operations are gated by an explicit allowlist in `agent/internal/services/ceph/` and `protocol/cephadmin/`.

For vulnerability reporting guidelines, see [SECURITY.md](SECURITY.md). Full product and deployment documentation is at <https://storage.cefiro.io/docs>.

## Installing with Helm

On a first install, open **Agents → Create agent** in Cefiro. Save the client
ID and secret shown there as `AGENT_API_CLIENT_ID` and `AGENT_API_CLIENT_SECRET`
in your shell. For a self-hosted installation, use the Helm command generated
by the console so the agent connects to your installation's API host.

Create the namespace if it does not exist. Create the Secret once, before
installing the chart. Skip these steps on upgrades with existing credentials.

```bash
kubectl create namespace cefiro-storage-agent
kubectl -n cefiro-storage-agent create secret generic cefiro-storage-agent-credentials \
  --from-literal=AGENT_API_CLIENT_ID="${AGENT_API_CLIENT_ID:?Set the agent client ID}" \
  --from-literal=AGENT_API_CLIENT_SECRET="${AGENT_API_CLIENT_SECRET:?Set the agent client secret}"
```

Published charts include `cefiro-storage-common` and pin immutable images. For Cefiro
Cloud, use the number of the [latest release](https://github.com/Cefiro-Labs/cefiro-storage-agent/releases/latest), without the `v`.

```bash
helm upgrade --install cefiro-storage-agent \
  oci://ghcr.io/cefiro-labs/charts/cefiro-storage-agent \
  --namespace cefiro-storage-agent --version "${CHART_VERSION:?Set the chart version}"
```

To render or install directly from this source checkout:

```bash
helm dependency build deploy/helm/cefiro-storage-agent
helm lint deploy/helm/cefiro-storage-agent
helm template cefiro-storage-agent deploy/helm/cefiro-storage-agent --namespace cefiro-storage-agent
```

## Running tests and building locally

Unit tests that do not link `librados` (`internal/services/ceph/native` and `cmd/server` require Ceph headers) run with a standard Go toolchain matching `go.work`:

```bash
cd protocol && go vet ./... && go test -count=1 ./...
cd agent && CGO_ENABLED=0 pkgs=$(go list -e -f '{{.ImportPath}}{{range .Deps}} {{.}}{{end}}' ./... | awk -v n='github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/services/ceph/native' '{for (i=1;i<=NF;i++) if ($i==n) next; print $1}') && go vet $pkgs && go test -count=1 $pkgs
```

Full native Ceph (`-tags ceph`) tests—including `cmd/server` and `internal/services/ceph/native`—and runtime image builds run inside Docker using `Dockerfile`:

```bash
docker build --target test -t cefiro-storage-agent:test .
docker run --rm cefiro-storage-agent:test

docker build --target runtime-ceph-debian -t cefiro-storage-agent:local .
```

## Contributing and mirror notice

`Cefiro-Labs/cefiro-storage-agent` is automatically synchronized from Cefiro Labs' upstream source repository. See [CHANGELOG.md](CHANGELOG.md) for release history, [CONTRIBUTING.md](CONTRIBUTING.md) for how to report issues or propose changes, and [LICENSE](LICENSE) and [NOTICE](NOTICE) for licensing terms.
