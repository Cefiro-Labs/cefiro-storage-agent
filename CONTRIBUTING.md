# Contributing to Cefiro Storage Agent

Thank you for your interest in auditing and improving **Cefiro Storage Agent**.

## Repository Mirror Model

`https://github.com/Cefiro-Labs/cefiro-storage-agent` is automatically synchronized from Cefiro Labs' upstream source repository so that the in-cluster agent, its wire protocol definitions, and its Helm chart remain open source and continuously auditable under the [Apache-2.0 license](LICENSE).

## Issues & Security Reports

- **Bugs and feature requests:** Please open a GitHub issue with the agent version (`agent/VERSION` / image tag), Kubernetes version, Rook/Ceph version, and redacted logs or `helm template` output.
- **Security vulnerabilities:** Please follow [SECURITY.md](SECURITY.md) instead of opening a public issue.

## Pull Requests

- Pull requests submitted here are reviewed against the upstream agent and shared protocol contracts.
- Because `protocol/` and Helm values define the contract between the agent and the Cefiro control plane, protocol-breaking changes may require coordinated upstream updates before inclusion.
- By submitting a contribution, you agree that it is licensed under the terms of the [Apache-2.0 license](LICENSE).
- New functionality and bug fixes must come with automated tests that cover them; a pull request that changes behaviour without a test will be asked for one.

Before submitting code changes, please run:

```bash
cd protocol && go vet ./... && go test -count=1 ./...
cd agent && CGO_ENABLED=0 pkgs=$(go list -e -f '{{.ImportPath}}{{range .Deps}} {{.}}{{end}}' ./... | awk -v n='github.com/Cefiro-Labs/cefiro-storage-agent/agent/internal/services/ceph/native' '{for (i=1;i<=NF;i++) if ($i==n) next; print $1}') && go vet $pkgs && go test -short -count=1 $pkgs
helm dependency build deploy/helm/cefiro-storage-agent
helm lint deploy/helm/cefiro-storage-agent
```
