Cefiro Storage agent chart

Images are selected only by `image.tag`. Source charts default to `latest` with
`Always` (development). Published charts pin an immutable tag with `IfNotPresent`:
`build-<run>-<attempt>` from main, `v<VERSION>` from release tags, so a pod
restart never changes the agent version. Main-channel build images are kept for
180 days (the newest 20 always); use release charts for long-lived installs. Legacy `image.digest` values are
accepted during upgrades but ignored, including with `--reuse-values`.

Release tags publish stable chart versions `<product-major>.<run_number>.<attempt>`
after all gates; main pushes and manual delivery add `-main`, which Helm installs
only when that exact version is requested. Product `VERSION` remains `appVersion`. CI records the tested
image digest and source revision as evidence. A new chart version rolls the pods;
an explicit `latest` still forces `Always`; explicit `Never` remains available
for preloaded images. Platform: linux/amd64. Supply environment endpoints and
credential Secret references in deployment values.
See [deployment](https://storage.cefiro.io/docs)
for verification and release policy.

Installing from this source directory needs its `cefiro-storage-common` library chart
(`file://../cefiro-storage-common`) vendored into the ignored `charts/` first; without it
`helm template` and `helm install` stop with "found in Chart.yaml, but missing in
charts/ directory: cefiro-storage-common". Run `helm dependency build deploy/helm/cefiro-storage-agent`. A published chart package already carries it
([delivery](https://storage.cefiro.io/docs)).

`values.schema.json` validates types before rendering. Use actual YAML booleans,
not quoted strings, for RBAC/TLS flags. Keep `values.schema.json` aligned when changing the values contract.

One installation supports discovery, management and operator installation.
Imperative/GitOps is an API preference; changing it does not reinstall the agent
or require a connection. Use `rbac.create=false` for externally supplied RBAC;
the workload write admission policies (`rbac.workloadWritePolicy`) still apply.
With external RBAC, still list in `rbac.cephNamespaces` the namespaces your
Roles cover: the chart passes them to the agent (`AGENT_CEPH_NAMESPACES`), whose
start-up check then reviews the Secret reads there and not cluster-wide.

## Fresh clusters

On a cluster without Rook, install with `--set cephNamespaces.create=true`: the
chart creates the namespaces of `rbac.cephNamespaces` (or `cephNamespaces.names`)
before their Roles, labeled `cefiro.io/ceph-namespace=true` (Cefiro's operator
wizards install only into a namespace they created or one with this label) and
Pod Security `privileged` (`enforce`, `audit`, `warn`). They are annotated
`helm.sh/resource-policy: keep`, so an uninstall never deletes them. Keep the
default `false` where Rook already runs: Helm refuses to install over an
existing namespace. Criterion 95 of
[the agent connection spec](https://storage.cefiro.io/docs) has the
details.

## RBAC and kubelet access

What each toggle grants, rule by rule, is in
[the agent connection spec](https://storage.cefiro.io/docs).
In short:

- A Role in each namespace of `rbac.cephNamespaces` (default `rook-ceph`, the
  namespaces where Rook runs and the CSI keys live) reads only the Secrets it
  names: `rook-ceph-mon`, the four default Rook CSI Secrets and
  `rbac.extraSecretNames`; and creates ConfigMaps and patches
  `rook-ceph-operator-config`, the operator configuration. A CephCluster in
  another namespace stays disconnected until its namespace is added there.
  `rbac.readAllSecrets=true` reads every Secret in the cluster instead.
- The base ClusterRole (always, with `rbac.create=true`) is neither read-only
  nor namespace-bound. It reads every ConfigMap, Pod, PVC and workload in the
  cluster, but no Secret. It writes cluster-wide what the product's own
  features send: delete/patch Pods (UI delete, guarded force delete);
  create/patch/delete PVCs, StorageClasses, snapshot objects and the Rook and
  ceph-csi CRs Cefiro manages; patch/delete Deployments (operator scale and
  uninstall, restart); patch StatefulSets and DaemonSets (restart);
  patch/delete PersistentVolumes (stuck-PV recovery); delete CSIDrivers. It
  also lets the API's generic resource routes write the Rook, ceph-csi and
  ObjectBucket CRs no feature writes; the spec lists them. It never writes
  Secrets, Jobs, CronJobs or ReplicaSets, never creates Deployments, DaemonSets
  or StatefulSets and never replaces (`update`) an object. The API's generic
  resource routes are bounded by these rules too. What of what it reads the
  agent sends to Cefiro is narrower, and listed in
  [the agent data scope spec](https://storage.cefiro.io/docs).
- `mountMaintenance.enabled` (default `true`) adds node patch, pod eviction in
  any namespace and PDB list, plus a Role in the release namespace for its
  helper Pods and journal ConfigMap (the only object the agent replaces, by
  name).
- `rbac.operatorInstall.enabled` (default `true`) adds a separate ClusterRole for
  installing the Rook/ceph-csi operator and the snapshot controller from
  Cefiro: Namespace, ServiceAccount, CRD and Deployment creation plus cluster
  RBAC with `escalate`/`bind`. With it the agent can grant any permission,
  including to itself: **the default installation is cluster-admin
  equivalent** for whoever controls the agent. Set it to `false` when the
  operators are installed by other means. Discovery and management keep
  working, with one narrowing: the agent can no longer read the
  ClusterRoleBindings that corroborate an operator, so an operator whose
  namespace holds no CephCluster and no `csi.ceph.io` CR (a freshly installed
  one) is reported only once it does. The agent detects the missing RBAC (SelfSubjectAccessReview) and
  reports the `operator-install-rbac-missing-v1` capability; the API then refuses
  imperative Rook/ceph-csi operator installs and upgrades with HTTP 424 and an
  actionable message before applying anything. GitOps planning stays available.
- Node stats are read from each kubelet directly (`https://<node>:10250`) with
  the short-lived token of a separate `<release>-kubelet-reader`
  ServiceAccount that holds only `nodes/stats` and `nodes/metrics`; the
  agent's own token never reaches a kubelet. Serving certificates are verified against
  `kubelet.caFile` (default: the cluster CA). With the default
  `rbac.nodeProxy.enabled=true` the agent runs `AGENT_K8S_KUBELET_ACCESS=auto`:
  a node whose kubelet is unreachable or unverifiable (self-signed serving
  certificates, as on kubeadm) falls back to the API-server proxy, logged once
  per node. That fallback needs `get nodes/proxy`, which also authorizes kubelet
  exec/attach over a WebSocket upgrade. Once the agent logs no fallback, set
  `rbac.nodeProxy.enabled=false` (direct only) to remove that permission.
  `kubelet.insecureSkipVerify=true` (labs only) sends the kubelet reader's
  token (never the agent's own) to unverified kubelets; like an unverified API
  it needs
  `api.allowInsecureTransport=true`, and rendering fails otherwise.
- Kubelets whose serving certificates the cluster CA does not sign (kubeadm's
  self-signed ones, a private kubelet CA) need their CA bundle: name ONE
  existing Secret (`kubelet.caSecretName`) or ConfigMap
  (`kubelet.caConfigMapName`) in the release namespace holding it under
  `kubelet.caKey` (default `ca.crt`). The chart mounts that key read-only at
  `/etc/cefiro/kubelet-ca/ca.crt` and points `AGENT_K8S_KUBELET_CA_FILE` at it;
  leave `kubelet.caFile` empty. The agent reads the bundle at startup, so
  restart it (`kubectl rollout restart`) after rotating it; a missing Secret,
  ConfigMap or key keeps the pod from starting. Rendering fails when both
  sources are set, or when `kubelet.caFile` names a path the chart does not
  mount (only the service-account CA path is accepted without a source).
- `kubelet.access` (`auto`, `direct` or `proxy`) selects the kubelet access
  mode explicitly. Empty (the default) follows `rbac.nodeProxy.enabled`:
  `auto` when true, `direct` when false. `auto` and `proxy` need
  `rbac.nodeProxy.enabled=true` and rendering fails otherwise; `proxy` never
  dials a kubelet (for clusters whose kubelet port is closed to pods).
- `networkPolicy.enabled` (default `false`) restricts ingress to the metrics
  port from `networkPolicy.metricsFrom` (egress stays open: API server, Ceph and
  Cefiro). **While it is off, any pod in the cluster reaches the diagnostic
  port** (`/info`, stats; the endpoints with cluster data stay off unless
  `AGENT_DIAGNOSTIC_EXPOSE_SENSITIVE=true`) and the metrics port; the install
  notes say so. It is not on by default because a policy also blocks kubelet
  probes on CNIs that do not exempt host traffic, leaving the pod never Ready,
  and with an empty `metricsFrom` it blocks every scrape. Enable it with your
  scraper's namespace once probes are known to pass (example in `values.yaml`).
- The metrics Service publishes NotReady addresses, so an agent that lost the
  API (and is therefore not Ready) can still be scraped.
- `credentials.revision` rolls the pod when the credentials change, for an
  external Secret and for inline `credentials.clientSecret` alike. The pod
  template carries only a hash of the Secret name, client ID and revision,
  never of the secret. `deploymentAnnotations` accepts a reloader annotation
  so a rotated credentials Secret restarts the agent without bumping
  `credentials.revision`.
  Without either, an agent whose credentials keep being rejected exits 1 after
  a sustained streak (10 rejections over at least 10 minutes; tune with
  `AGENT_CREDENTIAL_REJECTION_EXIT_*` in `extraEnv`) and restarts with the
  current Secret. A deleted agent left installed shows `CrashLoopBackOff`.
- `api.tlsInsecureSkipVerify=true` disables certificate verification and needs
  `api.allowInsecureTransport=true`, like a plaintext API.
- A private CA for the API goes in ONE existing Secret (`api.caSecretName`) or
  ConfigMap (`api.caConfigMapName`) holding the bundle under `api.caKey`
  (default `ca.crt`); it is mounted at `/etc/cefiro/api-ca/ca.crt`. Nothing
  else is needed from that object. `api.tlsSecretName` is for mutual TLS only:
  that Secret must hold `tls.crt` and `tls.key` (the agent exits without
  them); its `ca.crt` (`api.tlsSecretCAKey`) is used as the CA unless a
  separate CA source is set, and `api.tlsSecretCAKey=""` uses none (public CA).
  Existing mTLS installations keep working unchanged.
- `api.host` is a bare hostname or IP; a scheme, port or path fails rendering
  (use `api.httpScheme`, `api.httpPort`, `api.grpcPort`).
- `config.shutdownTimeoutSeconds` (default 30) is the agent's ordered-shutdown
  budget (`AGENT_SHUTDOWN_TIMEOUT`). Rendering fails unless
  `terminationGracePeriodSeconds` (default 45) is at least that plus 10.
- `extraEnv` reaches the agent variables the chart does not set. Naming one it
  sets (a ConfigMap key such as `AGENT_SHUTDOWN_TIMEOUT` or
  `AGENT_DIAGNOSTIC_ADDRESS`, `AGENT_POD_NAMESPACE`, `AGENT_POD_NAME` or
  `GOMEMLIMIT`) fails rendering and names the value to use instead.
- `healthChecks.memoryWarningThresholdMb` and `memoryCriticalThresholdMb`
  (MiB) default to 70% and 90% of `resources.limits.memory`. Explicit values
  above the limit, or a warning above the critical one, fail rendering.
Retired profile values are rejected. Remove `rbac.profile`,
`rbac.observeAllNamespaces`, `rbac.managedNamespaces`, `management.gitopsOnly`,
`ceph.access` and `ceph.managedNamespaces` before upgrading. Publish this chart
with its matching agent image; older binaries retain their old defaults.

## Verified CSI mount maintenance

`mountMaintenance.enabled: true` is the default and makes the renewal workflow
available in the cluster CephX transition dialog. It adds node patch, pod eviction and PDB read
permissions, plus a Role in the release namespace to create its probe Pods and
journal ConfigMap. The main agent remains unprivileged; temporary probes use its running
image digest. The probe container is not privileged (`privileged: false`, no
privilege escalation, every capability dropped but `SYS_ADMIN` and `SYS_PTRACE`,
AppArmor `Unconfined`, seccomp `RuntimeDefault`, SELinux type `spc_t`); it mounts
read-only hostPath `/proc` and `/sys` and a private debugfs (no hostPID), without
API credentials. Its namespace must still allow Pod Security `privileged`, because
of those hostPath mounts and the added capabilities. Admission must allow these probes. The workflow requires explicit
maintenance approval in Cefiro and respects disruption budgets. See
[the procedure and supported scope](https://storage.cefiro.io/docs).

The agent chart is stateless: it creates no PVC and mounts no state volume.
Legacy `persistence` values are accepted but ignored during upgrades. Previously
retained claims are not reused. Command reservations live in the API database;
maintenance progress lives in its Kubernetes ConfigMap.
