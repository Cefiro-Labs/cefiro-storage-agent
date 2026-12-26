<h1 align="center">
  <img src="assets/icon.svg" alt="Cefiro Storage Agent icon" width="96" height="96">
  <br>Cefiro Storage Agent
</h1>

<p align="center">
  The open-source agent that monitors and operates Rook/Ceph from inside your Kubernetes cluster.
</p>

<p align="center">
  <a href="https://github.com/Cefiro-Labs/cefiro-storage-agent/actions/workflows/ci.yml"><img src="https://img.shields.io/github/actions/workflow/status/Cefiro-Labs/cefiro-storage-agent/ci.yml?branch=main&style=flat&logo=githubactions&logoColor=white&label=CI" alt="CI"></a>
  <a href="https://github.com/Cefiro-Labs/cefiro-storage-agent/releases/latest"><img src="https://img.shields.io/github/v/release/Cefiro-Labs/cefiro-storage-agent?style=flat&logo=github&color=2563EB" alt="Latest release"></a>
  <a href="LICENSE"><img src="https://img.shields.io/github/license/Cefiro-Labs/cefiro-storage-agent?style=flat&color=0F766E" alt="License"></a>
  <img src="https://img.shields.io/badge/Go-1.26%2B-00ADD8?style=flat&logo=go&logoColor=white" alt="Go 1.26+">
  <img src="https://img.shields.io/badge/Kubernetes-1.25%2B-326CE5?style=flat&logo=kubernetes&logoColor=white" alt="Kubernetes 1.25+">
  <a href="https://github.com/Cefiro-Labs/cefiro-storage-agent/pkgs/container/charts%2Fcefiro-storage-agent"><img src="https://img.shields.io/badge/Helm-OCI-0F1689?style=flat&logo=helm&logoColor=white" alt="Helm OCI chart"></a>
  <a href="https://www.bestpractices.dev/projects/18289"><img src="https://www.bestpractices.dev/projects/18289/badge" alt="OpenSSF Best Practices"></a>
</p>

<p align="center">
  <a href="https://storage.cefiro.io/agent">Website</a>
  ·
  <a href="#about">About</a>
  ·
  <a href="#installing-with-helm">Installing</a>
  ·
  <a href="https://storage.cefiro.io/docs">Documentation</a>
  ·
  <a href="#security">Security</a>
  ·
  <a href="#building">Building</a>
</p>

<p align="center">
  <img src="assets/cefiro-storage-agent.webp" alt="The agent collects health, usage, configuration and data protection inside the cluster, and sends them over outbound TLS to Cefiro Storage Platform" width="900">
</p>

## About

Cefiro Storage Agent runs in each Kubernetes cluster where Rook manages Ceph. It discovers the storage, collects its state,
metrics and logs, and carries out the operations you start in [Cefiro Storage](https://storage.cefiro.io), either Cefiro
Storage Cloud or your own installation.

It opens every connection itself, over TLS, so the cluster needs no inbound access and nobody needs its kubeconfig. The code
is public so that you can check each permission it asks for, everything it sends and every Ceph command it can run.

## Features

|  |  |
|---|---|
| **Discovery** | Rook and Ceph resources, storage classes, volume claims, snapshots and buckets, with full scans and events between them. |
| **Ceph state** | Health, daemons, pools, placement groups, mirroring and snapshots, read natively with `librados` and `librbd`. |
| **Metrics and logs** | Ceph, kubelet and node metrics, client performance, and the logs of the Rook and Ceph pods. |
| **Export** | A copy of the metrics and logs to your own Prometheus, OTLP, Loki or HTTP backend. |
| **Operations** | Node and CSI mount maintenance, operator installation, and mirroring with failover and failback. |

## Installing with Helm

You need Kubernetes 1.25 or later (1.30 or later is recommended), `linux/amd64` nodes, Helm with OCI support and outbound
access to the platform on port 443. The image and the chart are public.

1. In the console, open **Agents → Create agent**. It shows the client ID and the secret once, with the commands for your
   installation. **On a self-hosted installation, use those commands**, because they carry the address of your API.

2. Create the namespace and the credentials, only the first time:

   ```bash
   kubectl create namespace cefiro-storage-agent
   kubectl -n cefiro-storage-agent create secret generic cefiro-storage-agent-credentials \
     --from-literal=AGENT_API_CLIENT_ID="${AGENT_API_CLIENT_ID:?Set the agent client ID}" \
     --from-literal=AGENT_API_CLIENT_SECRET="${AGENT_API_CLIENT_SECRET:?Set the agent client secret}"
   ```

3. Install the [latest release](https://github.com/Cefiro-Labs/cefiro-storage-agent/releases/latest):

   ```bash
   helm upgrade --install cefiro-storage-agent \
     oci://ghcr.io/cefiro-labs/charts/cefiro-storage-agent \
     --namespace cefiro-storage-agent --wait --timeout 5m
   ```

   Add `--version X.Y.Z` to install a given release. Each one runs exactly its own image. If the cluster doesn't have Rook
   yet, add `--set cephNamespaces.create=true`.

To upgrade, run the command of step 3 again. The [chart's page](https://github.com/Cefiro-Labs/cefiro-storage-agent/blob/main/deploy/helm/cefiro-storage-agent/README.md) describes its values,
and [Get started](https://storage.cefiro.io/docs/get-started) the whole process.

## Security

- **Outbound only:** it gets an OAuth2 token over HTTPS and opens gRPC streams over verified TLS.
- **No `Secret` objects reported:** by default it reads only the ones the chart names, and it never reports them. The names of your resources, their events and the settings of the Ceph workloads do leave the cluster:
  [what the agent sends](https://storage.cefiro.io/docs/data-and-security).
- **Limited permissions:** operator installation, node access, maintenance and mirroring can each be turned off in the chart.
  From Kubernetes 1.30, admission policies also limit what it may write.
- **Ceph allowlist:** it runs only the administrative Ceph commands of an explicit list.
- **Signed releases:** the image and the chart are signed with Cosign, and the image carries an SBOM and provenance. Each
  release says how to verify them.

To check it yourself, start here:

| Question | Where to look |
|---|---|
| What may it do in Kubernetes? | [`rbac.yaml`](https://github.com/Cefiro-Labs/cefiro-storage-agent/blob/main/deploy/helm/cefiro-storage-agent/templates/rbac.yaml) of the chart |
| What does it read and send? | [`agent/internal/discover/`](https://github.com/Cefiro-Labs/cefiro-storage-agent/tree/main/agent/internal/discover) and [`agent/internal/cephstack/`](https://github.com/Cefiro-Labs/cefiro-storage-agent/tree/main/agent/internal/cephstack) |
| What does it write? | [`write_inventory_test.go`](https://github.com/Cefiro-Labs/cefiro-storage-agent/blob/main/agent/internal/kube/write_inventory_test.go), which lists every place that may write |
| Which Ceph commands can it run? | [`agent/internal/services/ceph/`](https://github.com/Cefiro-Labs/cefiro-storage-agent/tree/main/agent/internal/services/ceph) and [`protocol/cephadmin/`](https://github.com/Cefiro-Labs/cefiro-storage-agent/tree/main/protocol/cephadmin) |

To report a vulnerability, follow [SECURITY.md](SECURITY.md).

## Building

| Path | What it holds |
|---|---|
| `agent/` | The agent, in Go. `agent/VERSION` is the number of its releases |
| `protocol/` | The gRPC and Protobuf definitions it shares with the platform |
| `deploy/helm/` | Its Helm chart, and the library chart that one uses |
| `Dockerfile` | The image, with a pinned Ceph client, and its tests |

Docker is enough to build the image and run every test, including the ones that need the Ceph libraries:

```bash
docker build --target test -t cefiro-storage-agent:test .
docker run --rm cefiro-storage-agent:test

docker build --target runtime-ceph-debian -t cefiro-storage-agent:local .
```

The tests that don't need them run with the Go version of `go.work`, and [CONTRIBUTING.md](CONTRIBUTING.md) has the commands.

To check the chart from this checkout:

```bash
helm dependency build deploy/helm/cefiro-storage-agent
helm lint deploy/helm/cefiro-storage-agent
helm template cefiro-storage-agent deploy/helm/cefiro-storage-agent --namespace cefiro-storage-agent
```

## Contributing

This repository is synchronized from the one where Cefiro Labs develops Cefiro Storage. Issues and pull requests are welcome
here: [CONTRIBUTING.md](CONTRIBUTING.md) explains how they are handled, and [CHANGELOG.md](CHANGELOG.md) what changed in
each one.

## License

Cefiro Storage Agent is distributed under the [Apache License 2.0](LICENSE). See also the [NOTICE](NOTICE).
