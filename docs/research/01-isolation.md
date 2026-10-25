# 01 — Sandbox isolation for untrusted coding-agent workloads on Kubernetes

Research date: 2026-10-25. Tags: **[S]** = sourced (see Sources), **[I]** = inferred / my judgement, **[O]** = observed locally on this Mac.

## TL;DR

1. **Use `kubernetes-sigs/agent-sandbox` as the substrate.** It is at **v1.0.8** (released 2026-10-22), and all four CRDs are `v1beta1`: `Sandbox` in `agents.x-k8s.io`, plus `SandboxTemplate`, `SandboxClaim` and `SandboxWarmPool` in `extensions.agents.x-k8s.io`. `v1alpha1` is deprecated. It does not isolate anything itself. Isolation comes from the `runtimeClassName` you set in the template. [S]
2. **Default production runtime: gVisor (`runsc`) through a RuntimeClass.** Kata Containers is the alternative where you need VM-grade isolation, a full guest kernel, Landlock or nested Docker. Kata with Firecracker (`kata-fc`) gives the best microVM density but needs `/dev/kvm`. [S]
3. **Isolation alone is not enough. Egress and credentials are the bigger risk for agents.** Use default-deny NetworkPolicy, an FQDN allowlist (Cilium `toFQDNs`, GKE `FQDNNetworkPolicy`, or an egress proxy), `automountServiceAccountToken: false`, and a credential-injecting proxy so the pod never holds a long-lived key. [S]
4. **Pod hardening baseline:** PSS `restricted` (non-root, drop ALL, `RuntimeDefault` seccomp, no privilege escalation), read-only root FS with tmpfs/PVC workspace, resource and PID limits. Add `hostUsers: false`, since user namespaces went GA in K8s 1.36. [S]
5. **kind on Mac arm64:** gVisor works if you mount linux-arm64 `runsc` binaries into the kind node and patch containerd (agent-sandbox ships this kind config). Kata and Firecracker do not work because Docker Desktop exposes no `/dev/kvm`. `hostUsers: false` probably fails on this Mac's Docker Desktop kernel (5.15). [S/I/O]

## Comparison

| Option | Isolation strength | Startup (cold) | Overhead | K8s integration | kind on Mac arm64 |
|---|---|---|---|---|---|
| runc + hardening (PSS restricted, seccomp, AppArmor) | Shares host kernel; a kernel bug means escape [S] | ~2 s cold in agent-sandbox bench [S] | ~none | Native | Yes [S] |
| runc + user namespaces (`hostUsers: false`) | Container root maps to an unprivileged host UID; still shares the kernel [S] | ~runc [I] | ~none | GA in 1.36, per-pod field [S] | Needs kernel 6.3+ and idmap mounts per third-party guides [S]. This Docker Desktop VM runs 5.15 [O], so likely no [I] |
| gVisor (`runsc`, systrap) | Userspace kernel; strong syscall-surface reduction ("Excellent with correct setup") [S] | Close to runc, sub-second. GKE warm pool: 90% of allocations in 200 ms [S] | CPU ~0%; simple syscalls ~2x; heavy open/close file I/O up to 10-200x [S] | RuntimeClass `handler: runsc`; GKE native [S] | **Yes.** arm64 supported, Linux 5.6+, systrap needs no nested virt [S]; agent-sandbox ships a kind config [S] |
| Kata (QEMU / Cloud Hypervisor) | Hardware VM boundary, own guest kernel [S] | ~8 s cold vs ~2 s runc in agent-sandbox e2e [S] | ~250m CPU + 350Mi RAM pod overhead per VM [S] | RuntimeClass `kata-qemu` / `kata-clh`; kata-deploy; AKS and GKE examples [S] | **No.** Needs KVM; nested virt is not available in the Docker Desktop VM [S/I] |
| Kata + Firecracker (`kata-fc`) | MicroVM, minimal device model [S] | ~125 ms VM boot, <5 MiB VMM memory [S] | Lowest of the VM options; devmapper snapshotter is operationally heavy [I] | RuntimeClass `kata-fc`; agent-sandbox example [S] | **No.** The example states macOS hosts cannot run kata-fc [S] |
| GKE Agent Sandbox (managed) | gVisor by default, pluggable Kata [S] | 300 sandboxes/s per cluster; Pod Snapshots for suspend/resume [S] | As gVisor | GA as of May 2026; GKE 1.36.3-gke.1767000+ for v1beta1 [S] | N/A (cloud only) |

Note: GKE's install doc says v1beta1 needs 1.36.3+. The agent-sandbox Anthropic use-case page says "the GKE add-on currently serves v1alpha1". Pin `apiVersion` to whatever controller you actually run. [S]

## Recommended layered defaults (production)

Admission control enforces these, and the `SandboxTemplate` bakes them in, so callers cannot opt out. [I, pattern from agent-sandbox threat model [S]]

1. **Runtime:** `runtimeClassName: gvisor` on a dedicated, tainted node pool. Use Kata/`kata-fc` on KVM-capable nodes for workloads that need Docker-in-sandbox, Landlock (e.g. nono), or a stronger trust boundary. Reject sandboxes without a sandboxed RuntimeClass using a ValidatingAdmissionPolicy (GKE ships one for the gVisor taint). [S]
2. **Pod security:** namespace labelled `pod-security.kubernetes.io/enforce: restricted`. The template should set `runAsNonRoot`, `runAsUser: 1000`, `allowPrivilegeEscalation: false`, `capabilities.drop: [ALL]`, `seccompProfile: RuntimeDefault`, `readOnlyRootFilesystem: true`, and `hostUsers: false` where the node kernel and runtime support it. Note that gVisor applies its own syscall filtering, so seccomp/AppArmor is defense in depth for the runc fallback path. [S for PSS fields; I for gVisor/seccomp interplay]
3. **Filesystem:** read-only root. Writable `emptyDir`/tmpfs for `/tmp` and `$HOME`. Per-task PVC or ephemeral volume for `/workspace` and outputs. Never mount host paths, kubeconfig, or cloud creds. [S]
4. **Resources:** CPU/memory requests and limits, `ephemeral-storage` limits, and a PID limit (kubelet `podPidsLimit`) to stop fork bombs. Set `activeDeadlineSeconds` or a sandbox TTL. [I, Docker equivalents in [S]]
5. **K8s API:** `automountServiceAccountToken: false`. agent-sandbox defaults this when using a `SandboxTemplate`. Each sandbox gets a dedicated SA with zero RBAC. [S]
6. **Network:**
   - Keep the template's **Managed NetworkPolicy**: ingress only from the sandbox-router, egress to the internet with RFC1918 and metadata ranges blocked. Tighten it to deny-all plus DNS plus an allowlist. [S]
   - For hostname allowlists (api.anthropic.com, github.com, registries), use Cilium `toFQDNs` with `rules: dns`, or GKE `FQDNNetworkPolicy`. Set agent-sandbox to `Unmanaged` when Cilium owns policy. [S]
   - Better still, use **egress through a proxy only**. Allow pod egress solely to an in-cluster proxy (Envoy/Squid/mitmproxy) that enforces the allowlist and logs. SNI/CONNECT-only proxies can be bypassed by domain fronting, so use TLS termination if the threat model needs it. [S]
7. **Credentials:**
   - Do not put the provider key in the pod. Point `ANTHROPIC_BASE_URL` at a gateway (e.g. LiteLLM or Envoy `credential_injector`) that holds the real key. [S]
   - Issue per-run scoped tokens and revoke them on process exit rather than relying on TTL (the containarium execution-scoped-token example). [S]
   - Handle git through a short-lived GitHub App installation token minted per task by the dispatcher, scoped to one repo. Better still, keep it out of the pod and push through a git proxy/MCP tool. [S for pattern; I for GitHub App specifics]
   - Avoid long-lived Secrets mounted into warm-pool pods. The agent-sandbox claude-code example mounts `ANTHROPIC_API_KEY` from a Secret, which is fine for demos but not for production. [S/I]
8. **In-pod least privilege (optional layer):** Claude Code permission rules or sandbox mode, or nono/Landlock, to constrain tools inside the pod. Not compatible with gVisor today. [S]

## Feasible on the kind PoC (Mac arm64, Docker Desktop)

| Control | PoC status |
|---|---|
| agent-sandbox v1.0.8 CRDs + controller + extensions | Yes. Install `sandbox-with-extensions.yaml` or `EXTENSIONS=true make deploy-kind`. [S] |
| gVisor RuntimeClass | **Yes, with setup** (see below) [S/I] |
| PSS restricted, read-only root FS, drop ALL, RuntimeDefault seccomp, no SA token | Yes [I] |
| AppArmor | Probably not. The Docker Desktop LinuxKit kernel typically lacks AppArmor. Skip it; gVisor covers that layer. [I] |
| `hostUsers: false` | Likely blocked. Docker Desktop here reports kernel **5.15.49-linuxkit** [O], below the 6.3 cited for idmap mounts [S]. Upgrading Docker Desktop may give a 6.x kernel [I]. Treat as optional. |
| NetworkPolicy (L3/L4) | Yes. kindnet implements NetworkPolicy via kube-network-policies (plus AdminNetworkPolicy). Verify egress enforcement empirically. [S/I] |
| FQDN egress | Install Cilium in kind (`disableDefaultCNI: true`) for `toFQDNs` [I], or simpler: an in-cluster egress proxy (Squid/Envoy allowlist) plus NetworkPolicy allowing only proxy and DNS egress [I] |
| Credential proxy | Yes. Run a small gateway Deployment and set `ANTHROPIC_BASE_URL` in the template. [S/I] |
| Kata / Firecracker | **No.** No `/dev/kvm` in the Docker Desktop VM. Test on a Linux KVM host (bare metal, or a cloud VM with nested virt) later. [S] |
| Warm pool + claim latency | Yes, functionally. Latency numbers are not representative. [I] |

**gVisor on kind recipe:**
1. Download `runsc` and `containerd-shim-runsc-v1` for **linux/arm64** into a host directory that is shared with Docker Desktop.
2. Mount both into the node via `extraMounts`.
3. Add a `containerdConfigPatches` entry `runtimes.runsc` with `runtime_type = "io.containerd.runsc.v1"`.
4. Apply `RuntimeClass{name: gvisor, handler: runsc}`.

This is the exact shape of `examples/openclaw-gvisor-sandbox/kind-config.yaml` [S]. The default systrap platform works without nested virtualization [S]. Arm64 behaviour inside a Docker Desktop node is not documented upstream, so smoke-test it with `kubectl run --overrides runtimeClassName=gvisor ... dmesg` [I].

Known gotchas:
- gVisor does not support cgroup namespaces, so you cannot run kind or Docker-with-`--cgroupns=private` *inside* a gVisor sandbox [S].
- Pin the gVisor release (latest seen: `release-20261019.0`). Legacy `runsc install` auto-download is dropped after Sept 2026 [S].
- Expect slow `npm install`/`git` on heavy small-file I/O under gVisor [S].

## Sources (read for this report)

- kubernetes-sigs/agent-sandbox repo (README; `api/v1beta1`, `extensions/api/v1beta1`; `docs/security/threat_model.md`; `docs/api.md`; `test/e2e/extensions/README.md`; examples `openclaw-gvisor-sandbox`, `claude-code-sandbox`, `firecracker-sandbox`, `demo-cilium-egress`, `nono-sandbox`, `containarium-execution-scoped-token`). https://github.com/kubernetes-sigs/agent-sandbox . Releases via GitHub API (v1.0.8, 2026-10-22).
- Agent Sandbox: Anthropic managed-agents use case. https://agent-sandbox.sigs.k8s.io/docs/use-cases/anthropic-managed-agents/
- Google Cloud blog, Agent Sandbox on GKE GA (2026-05-20). https://cloud.google.com/blog/products/containers-kubernetes/bringing-you-agent-sandbox-on-gke-and-agent-substrate
- GKE: Enable Agent Sandbox. https://docs.cloud.google.com/kubernetes-engine/docs/how-to/how-install-agent-sandbox
- gVisor install. https://gvisor.dev/docs/user_guide/install/
- gVisor platforms. https://gvisor.dev/docs/architecture_guide/platforms/
- gVisor issue #11313 (kind inside gVisor; cgroupns unsupported). https://github.com/google/gvisor/issues/11313
- Kubernetes v1.36 user namespaces GA. https://kubernetes.io/blog/2026/04/23/kubernetes-v1-36-userns-ga/ (plus third-party summary of kernel 6.3 / containerd 2.0 requirements: https://jorijn.com/en/blog/kubernetes-user-namespaces-pod-isolation-without-gvisor/ , search snippet only)
- Pod Security Standards. https://kubernetes.io/docs/concepts/security/pod-security-standards/
- Cilium DNS/FQDN policy. https://docs.cilium.io/en/stable/security/dns/
- kindnet network policies. https://kindnet.sigs.k8s.io/docs/user/network-policies/
- Claude Agent SDK: Securely deploying AI agents. https://code.claude.com/docs/en/agent-sdk/secure-deployment.md
- Kata Containers releases (4.3.1, 2026-10-21) via GitHub API. https://github.com/kata-containers/kata-containers
- Docker for Mac nested-virt issue (search result only). https://github.com/docker/for-mac/issues/6432
