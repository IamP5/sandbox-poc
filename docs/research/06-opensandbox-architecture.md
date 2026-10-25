# OpenSandbox: architecture, isolation, Kubernetes runtime (research 2026-10-25)

Tags: [S: path-or-url] sourced, [I] inferred, [O] observed by running a command.
Repo paths are relative to a `git clone --depth 1` at commit dc96a46 (2026-10-25), stored in `scratchpad/opensandbox/repo`.

## 0. Canonical repo
- `gh repo view alibaba/OpenSandbox` resolves to **opensandbox-group/OpenSandbox**: Apache-2.0, about 16.2k stars, pushed 2026-10-25 [O]. The README describes it as "an open source project under the Linux Foundation" with a link to aaif.io, contributed by Alibaba [S: README.md:270].
- Latest stable release is 1.1.1 (2026-10-09). 1.2.0-rc.2 is a pre-release (2026-10-21), and the Helm charts on main are at 1.2.0-rc.2 [O: gh release list] [S: manifests/charts/opensandbox/Chart.yaml].

## 1. Components
| Component | Lang | Runs where | Source |
|---|---|---|---|
| Lifecycle server | Python, FastAPI | Deployment in `opensandbox-system`. Serves `/v1` lifecycle API, endpoint resolution, optional HTTP/WS proxy. Stores only snapshot and template records (SQLite by default, or Postgres); the k8s CRs are the source of truth for sandboxes. Single-active, no general HA | docs/architecture/control-plane/server.md, docs/architecture/index.md §3 |
| Controller (operator) | Go, controller-runtime | Deployment. Runs 3 reconcilers: BatchSandbox, Pool, SandboxSnapshot. Also runs an in-process TaskScheduler | docs/architecture/control-plane/operator.md, kubernetes/cmd/controller |
| execd | Go, Gin | Inside each sandbox container on port 44772, launched via `/opt/opensandbox/bootstrap.sh <entrypoint>`. Can act as init/reaper | docs/architecture/data-plane/execd.md, server/.../k8s/provider_common.py |
| egress | Go, nftables/iptables, optional mitmproxy | Sidecar container in the sandbox pod, sharing its netns. API on port 18080 | docs/architecture/network/egress.md, server/.../k8s/egress_helper.py |
| ingress gateway | Go | Optional Deployment. HTTP/WS reverse proxy that routes by header (`OpenSandbox-Ingress-To`), URI, or wildcard host | docs/architecture/network/ingress.md |
| task-executor | Go | In-pod HTTP server for task-mode BatchSandboxes. Runs processes locally or with `nsenter` into the main container | kubernetes/internal/task-executor/runtime/process.go |
| image-committer | Go | Job on the source node for pause and snapshot. Runs as root, mounts the hostPath containerd socket | kubernetes/internal/controller/sandboxsnapshot_lifecycle.go:325-351 |
| node-agent | Go | Optional DaemonSet that collects logs and syscalls (hostPaths /var/log/pods, /sys/fs/cgroup, tracefs) | manifests/charts/node-agent/values.yaml:91 |
| FastSandbox | external | Optional template-backed microVM backend, reached over gRPC "FastPath v2" | docs/architecture/fast-sandbox/ |

Runtimes: `runtime.type = docker | kubernetes`. Kubernetes uses `CompositeSandboxService`. A create request with `templateId` goes to FastSandbox; one with `image` or `snapshotId` goes to the workload provider, either `batchsandbox` (default) or `agent-sandbox` (kubernetes-sigs) [S: docs/architecture/index.md §3.2, §4.2].

## 2. Kubernetes runtime
- **Mapping:** each sandbox becomes one `BatchSandbox` CR (group `sandbox.opensandbox.io/v1alpha1`), named with the sandbox ID and `replicas: 1`. The controller creates the Pod [S: server/opensandbox_server/services/k8s/batchsandbox_provider.py:270-300].
  - The pod spec has init container `execd-installer`, which copies execd, bootstrap.sh and bwrap into the emptyDir `opensandbox-bin`. The main container is named `sandbox`.
  - Other pod spec settings: `automountServiceAccountToken: false`, `restartPolicy: Never`, optional `runtimeClassName`, and the egress sidecar is appended when networkPolicy is set [S: same file:183-262].
- **CRDs:** BatchSandbox, Pool, SandboxSnapshot [S: kubernetes/config/crd/bases/].
  - BatchSandbox fields: `replicas`, `template | poolRef`, `shardPatches`, `taskTemplate`, `expireTime`, `pause` [S: operator.md].
- **Warm pools:** a `Pool` CR keeps warm pods within a buffer band (`bufferMin`/`bufferMax`) and a total band (`poolMin`/`poolMax`).
  - Pacing: scaling and updates are limited by `maxUnavailable` (default 25%) per reconcile.
  - Recycling: `recycleStrategy` is `Delete` (default), `Restart`, or `Noop`. `Noop` leaks state into the next allocation.
  - Allocation is recorded in annotations (`sandbox.opensandbox.io/alloc-status`).
  - Exhaustion: the `PoolAllocationPending` condition is set and rechecked every 5 s, and the server returns a retryable 429.
  - Per-allocation identity: execd answers 503 until it receives its per-allocation binding (env, token).
  - Pool mode rejects per-request `volumes` and `networkPolicy`; those must be set in the pool template [S: operator.md; batchsandbox_provider.py:156-170; execd.md].
  - Claimed delivery time: 100 sandboxes in 0.92 s, against 23-76 s for SIG agent-sandbox [S: operator.md "Performance"].
- **Scheduling:** normal kube-scheduler for template mode. The pool auto-select plugins handle filtering and scoring [S: operator.md].
  - The default template tolerates every taint (`tolerations: - operator: Exists`) [S: server/opensandbox_server/examples/example.batchsandbox-template.yaml].
- **Status:** the BatchSandbox has phases Pending, Succeed, Pausing, Paused, Resuming, Failed, plus conditions. The server reads them through informers [S: operator.md "Reading status"].
- **TTL and cleanup:** create takes `timeout` in seconds (minimum 60). If it is null, the sandbox never expires, but k8s providers may reject that.
  - The server writes `spec.expireTime`. The controller deletes the CR once it has expired and requeues by the remaining duration [S: specs/sandbox-lifecycle.yml ~2253; kubernetes/internal/controller/batchsandbox_controller.go:132-141].
  - DELETE returns 204, then the sandbox shows `Stopping`, then 404 [S: server.md].
  - The expiration is absolute, so restarts do not reset it. `renew-expiration` extends it, and an optional renew-on-access mode exists [S: server.md; architecture/index.md §6.3].
- **Scale per controller:** the controller is one Deployment (replicaCount 1, leader election) [S: manifests/charts/controller/values.yaml:31,105].
  - Concurrency defaults: batchsandbox=32 and pool=16 workers, tunable with `--concurrency` [S: kubernetes/cmd/controller/main.go:63-64,206].
  - I found no documented per-controller sandbox cap [I].
- **Helm charts:** `manifests/charts/{base (CRDs+RBAC), controller, server, ingress-gateway, node-agent, fast-sandbox}`, plus the `opensandbox` umbrella chart.
- **RBAC is cluster-wide:**
  - Controller ClusterRole: pods and events CRUD, `pods/exec create`, jobs CRUD, configmaps/secrets get/list/watch, and its own CRDs [S: kubernetes/config/rbac/role.yaml; manifests/charts/controller/templates/clusterrole.yaml].
  - Server ClusterRole and ClusterRoleBinding: pods, services and configmaps CRUD, secrets create/get/delete, PVCs, namespaces get/list, runtimeclasses, all OpenSandbox CRs, and `sandbox.fast.io` [S: manifests/charts/server/templates/rbac.yaml].
  - Ingress-gateway ClusterRole: read pods, services and batchsandboxes [S: manifests/charts/ingress-gateway/templates/rbac.yaml].
  - The controller has no namespace-scoping flag [O: grep of main.go flags].
  - Multi-tenancy is namespace-per-tenant, through the server only [S: server.md].

## 3. Isolation
- **Runtimes:** runc (default), gVisor, Kata-QEMU, Kata-Firecracker, and Kata-CLH, plus the FastSandbox microVMs.
  - Selection is **server-wide** through `[secure_runtime] type/k8s_runtime_class`, which becomes `runtimeClassName`. There is no per-request choice. To offer two profiles you run 2 server releases [S: docs/guides/secure-container.md "Multiple Runtime Profiles"].
  - **gVisor and networkPolicy cannot be combined.** Requests are rejected with 400 because gVisor has no iptables nat table [S: server/opensandbox_server/services/validators.py:588-618; egress.md].
- **Security context defaults:**
  - The main sandbox container gets **no securityContext**: no runAsNonRoot, no read-only root, and the runtime's default caps.
  - With networkPolicy it only drops `NET_ADMIN`. The isolation-session option adds `SYS_ADMIN` and sets seccomp and AppArmor to `Unconfined` [S: provider_common.py:166-224].
  - execd runs as the container's main process, as whatever user the image uses. The code-interpreter image probably runs as root [I].
  - The egress sidecar adds `NET_ADMIN`.
  - The execd init container becomes **privileged** when `egress.disable_ipv6` is set [S: egress_helper.py:46-63,158].
  - Optional execd "hardening floor": caps drop, no_new_privs, a seccomp denylist and Landlock, when the operator enables it [S: execd.md "Layered security"].
  - The controller pod is non-root with drop ALL. Server and gateway securityContexts are `{}` [S: controller/values.yaml:145-155; server/values.yaml:64-66].
- **Egress:** per-sandbox policy (`networkPolicy`) is enforced by the sidecar in the shared netns.
  - Modes: `dns`, which returns NXDOMAIN for denied FQDNs, and `dns+nft`, which is default-deny nftables with DNS-learned, leased IPs.
  - Rule types: FQDN and wildcard, IP/CIDR, and TCP ports. The policy can be changed at runtime with PATCH `/policy`.
  - Operator `deny.always`/`allow.always` overlays and a port cap take precedence. DoT is blocked. The sidecar is fail-closed [S: egress.md].
  - The server chart default is `mode = "dns+nft"` [S: manifests/charts/server/values.yaml:134-136].
  - **Without networkPolicy there is no sidecar and the network is open.** K8s NetworkPolicy is deliberately not used, so pod-to-pod traffic is open by default. Cross-sandbox isolation needs `deny.always` covering the pod and service CIDRs [S: docs/guides/network-isolation.md].
- **Ingress and ports:** `GET /sandboxes/{id}/endpoints/{port}` returns one of three things:
  - the pod IP directly,
  - an ingress-gateway route,
  - or a server-proxy URL.
  - Optional `secureAccess` tokens on the gateway are stored as a CR annotation [S: architecture/index.md §6; server/.../k8s/create_helpers.py:76-79].
  - execd supports `EXECD_ACCESS_TOKEN` [S: components/execd/pkg/flag/parser.go:31], but the server code never sets it [O: grep, no hits]. So on the k8s path, execd on podIP:44772 is likely **unauthenticated** unless a template adds the token [I].
- **Secrets:** request `env` is written as plain pod env in the CR.
  - Credential Vault keeps secrets in the egress sidecar's memory and injects them through the TLS-MITM proxy (dns+nft mode). Matching is only on ports 80/443, and the workload never sees the secret [S: egress.md "Credentials"; docs/guides/credential-vault.md].
  - Per-request image pull secrets are created as k8s Secrets [S: batchsandbox_provider.py:254].

## 4. Interaction model
- Session and exec oriented. The flow is:
  1. Async create: `POST /v1/sandboxes` returns Pending, then the client polls.
  2. Resolve the execd endpoint.
  3. Call execd for `/command` (SSE foreground, or background with status and logs), `/session` (persistent bash), `/pty` (WS), `/code` (Jupyter), `/files` [S: architecture/index.md §7; execd.md].
- Pause/resume works through a rootfs commit to an OCI registry (replicas=1 only). Snapshots are also supported [S: operator.md].
- Run-to-completion exists only at the CRD level: `taskTemplate` and `shardTaskPatches` with preStart/postStop, `taskResourcePolicyWhenCompleted`, and task counters in status. It targets batch and RL workloads [S: operator.md "Task orchestration"].
- **Deadlines:** command `timeout` in ms on execd [S: specs/execd-api.yaml:419] and the sandbox TTL.
- **Idempotency:** the IDs are server-generated (`generate_sandbox_id`), and I found no idempotency key on create [S: kubernetes_service.py:1060] [O: grep "idempot" only hits policy DELETE].

## 5. arm64 / kind on macOS
- `docker manifest inspect` shows amd64 and arm64 for all of these [O]:
  - images: controller, server, execd, egress, ingress, nodeagent, image-committer, task-executor
  - tags: `release-1.1.1` and `release-1.2.0-rc.2`
  - registries: `sandbox-registry.cn-zhangjiakou.cr.aliyuncs.com/opensandbox/*` and `docker.io/opensandbox/*`
  - also `docker.io/opensandbox/code-interpreter:latest`
  - ("unknown" entries are attestations.)
- The chart defaults to the Aliyun (China) registry. The Docker Hub mirror has the same tags [S: manifests/charts/*/values.yaml; README.md:243] [O].
- Kind is the project's own e2e harness:
  - `kubernetes/Makefile setup-test-e2e` (default kindest/node v1.22.4)
  - `scripts/common/kubernetes-e2e.sh`, which builds images and runs `kind load`
  - `manifests/release/smoke-helm-release.sh`, which runs a released chart on kind v1.30.13
  - Both kind node images are multi-arch [O].
  - I found no macOS-specific doc [O: grep].
- Your current cluster `kind-agent-sandbox` has 3 nodes on arm64, k8s v1.36.1, containerd 2.3.1, linuxkit kernel 5.15. It has a `gvisor` RuntimeClass (runsc) and no OpenSandbox CRDs [O: kubectl get nodes/crd/runtimeclass].
- Feasibility [I]:
  - runc and the egress `dns+nft` mode should work if the linuxkit kernel has nft and nat.
  - gVisor RuntimeClass cannot be combined with networkPolicy.
  - Kata/Firecracker are not practical on Docker Desktop (no nested KVM).
  - Pause/snapshot needs a registry, plus the containerd socket at `/var/run/containerd/containerd.sock` in kind nodes.
