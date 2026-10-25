# 03 — Managed / commercial agent sandbox platforms

Researched 2026-10-25. Tags: **[S]** means a source I read says it (see Sources). **[I]** means I inferred it or it comes from prior knowledge I did not re-check. Prices change often, so treat them as order-of-magnitude.

## TL;DR

- **The market agrees on the abstraction.** Every platform exposes the same verbs: create a sandbox from a template or image, exec, read/write files, expose a port, snapshot or pause, destroy. Coding-agent products (Copilot, Codex, Claude Code cloud) add git I/O around those verbs: clone in, push a branch or open a PR out. [S]
- **Isolation is VM-grade by default.** Firecracker or similar microVMs: E2B, Vercel, AgentCore Runtime, Fly, Cloudflare Containers, Runloop. gVisor: Modal, GKE Agent Sandbox. Kata/CLH, Firecracker or gVisor: Northflank. Plain containers on a shared kernel are now the exception. Daytona's default is containers, with VMs as an option. [S]
- **Session caps fall into a few bands.** About 1 hour for CI-style agents (Copilot: 59 min, hard). 8 hours for AgentCore. 24 hours for E2B Pro, Modal and Vercel Pro. Unbounded for Northflank and Fly. Platforms get past the caps with snapshot plus resume, not with longer runs. [S]
- **Kubernetes now has a first-party primitive.** `kubernetes-sigs/agent-sandbox` (SIG Apps, v1.0.x; GKE ships a managed version) provides `Sandbox`, `SandboxTemplate`, `SandboxClaim` and `SandboxWarmPool` CRDs over gVisor or Kata RuntimeClasses. That is most of the "build" side already done. [S]
- **Recommendation: build on k8s and keep a provider seam.** Run agent-sandbox + gVisor/Kata + KEDA behind an internal `SandboxProvider` interface whose shape matches E2B/Modal/Vercel. Keep egress and credentials in a proxy you own. A managed backend (E2B BYOC, Northflank BYOC, AgentCore, Claude self-hosted sandboxes) can then be added later without touching the AIDLC dispatcher. [I]

## Comparison

| Platform | Isolation | Cold start | Max session | Snapshot / pause | Pricing model | Self-host / BYOC |
|---|---|---|---|---|---|---|
| **E2B** | Firecracker microVM [S] | ~150 ms class [I] | 1 h Hobby / 24 h Pro, continuous; pause resets the clock [S] | Pause keeps FS + memory (~4 s/GiB to pause, ~1 s to resume); paused sandboxes kept until killed [S] | Per-second vCPU + GiB; plan fee [S] | OSS `e2b-dev/infra` (Terraform; GCP mature, AWS beta). BYOC on AWS/GCP for enterprise [S] |
| **Daytona** | Containers by default; Linux/Windows VMs optional [S] | <90 ms for containers [S] | Auto-stop/archive policies [S] | Snapshots, fork; memory snapshots on VMs only [S] | Usage-based [S] | **Public repo archived Oct 3, 2026; core development moved private in June 2026** [S]. "BYO compute" page exists [S]. Do not plan a self-host around the OSS repo. |
| **Modal Sandboxes** | gVisor; VM runtime optional [S] | Sub-second with named images [I] | 5 min default, 24 h max [S] | FS snapshots (30 d); memory snapshots (7 d); restore starts a new sandbox [S] | Per-second CPU core + GiB; egress $/GiB [S] | No [I] |
| **Vercel Sandbox** | Firecracker microVM (each session is one VM boot) [S][I] | Sub-second [I] | 5 min default; 45 min Hobby, 24 h Pro/Ent [S] | Persistent by default: FS auto-snapshotted on stop, 30-day expiry [S] | Active CPU-hr + provisioned GB-hr + network + per-creation fee [S] | No [I] |
| **Cloudflare Sandbox / Containers** | microVM per instance; Durable Object orchestrates [S] | Seconds, image-dependent [I] | Not stated; stops on inactivity timeout [S] | Snapshots up to 20 GB, 30-day retention [S] | Containers usage + Workers Paid + DO [S] | No. Hosts Claude Managed Agents sessions [S] |
| **AWS Bedrock AgentCore** | Runtime: microVM per session, memory sanitized on exit [S]. Code Interpreter: "containerized" [S] | Not published [I] | Runtime 8 h (15 min idle default). Runtime Instances: 14 d. Code Interpreter: 15 min default, up to 8 h [S] | No user snapshot API; session-scoped [I] | Per-second, active-CPU billing (no CPU charge during I/O wait); ~$0.09–0.13/vCPU-hr [S] | No, but runs in your AWS account/VPC [S][I] |
| **Fly.io Machines / Sprites** | Firecracker microVM [S] | Start of an existing machine "well under a second"; create can take seconds [S] | No limit stated [S] | Sprites: checkpoints on a persistent 100 GB disk. Machines: suspend [S][I] | Per-second CPU/mem; idle Sprites pay storage only [S] | No [I] |
| **Northflank** | Kata (Cloud Hypervisor), Firecracker or gVisor [S, vendor] | ~1–2 s create [S, vendor] | No platform limit [S, vendor] | Snapshots, suspend/resume [S, vendor] | Per-second vCPU/GB [S, vendor] | **Self-serve BYOC** into AWS/GCP/Azure/on-prem, on your k8s [S, vendor] |
| **Runloop** | microVM (VM + container layers) [S] | Not stated | 1 h default, configurable [S] | Disk snapshots; "blueprints" as base images; suspended devboxes cost $0 compute [S] | Plan + usage (CPU-hr, GB-hr, storage) [S] | Enterprise / VPC deploy [I] |
| **GitHub Copilot coding agent** | Ephemeral GitHub Actions runner [S] | Runner boot + `copilot-setup-steps` [S] | **59 min, cannot be extended** [S] | Optional `snapshot` key in the setup job [S] | Actions minutes + premium requests [I] | Self-hosted ARC runners supported; you must then turn off the built-in firewall and enforce egress yourself [S] |
| **OpenAI Codex cloud** | Container (`universal` image) behind an HTTP proxy [S] | Fast on cache hit [S] | Not stated | Container state cached up to 12 h; invalidated when scripts/env/secrets change [S] | Included in ChatGPT plans [I] | No |
| **Claude Code on the web** | Isolated Anthropic-managed VM per session [S] | Provisioned on demand [S] | Idle expiry, then a fresh VM is provisioned; conversation restored, running processes not [S] | Setup-script result cached (if it finishes in ~5 min) [S] | Counts against plan usage; no separate VM fee [S] | **Self-hosted environments** [S] |
| **Claude Managed Agents** | Fresh Linux container per session [S] | — | — | Packages cached per environment [S] | API pricing [I] | Self-hosted sandboxes (public beta); Cloudflare-hosted option [S] |
| **GKE Agent Sandbox** | gVisor (GKE Sandbox) or Kata via RuntimeClass [S] | Sub-second claim from a `SandboxWarmPool` [S] | Pod lifetime; scheduled deletion [S] | Pause/resume in the controller; "deep hibernation" still aspirational [S] | GKE node cost [I] | **Is self-host**: OSS `kubernetes-sigs/agent-sandbox` v1.0.2, Go/Python SDKs, Sandbox Router [S] |

## Extracted patterns

1. **Lifecycle API (de facto standard)** [S]. `create(template, resources, timeout, env, network_policy, metadata)` → `exec(cmd, stream)` → `files.read/write/upload` → `expose(port)` → `pause | snapshot` → `resume(snapshot_id)` → `destroy`. All three of E2B, Modal and Vercel also offer `set_timeout`/`extend_timeout` and an idle timeout. Codex, Copilot and Claude Code cloud keep this layer internal and expose a task API (prompt + repo + environment → branch/PR).
2. **Templates plus warm pools.** Startup cost is paid once at build time: E2B templates, Daytona snapshots, Runloop blueprints, Modal named images, Codex/Claude setup-script caches, and Copilot's `copilot-setup-steps.yml`. A warm pool of pre-booted instances hides the rest: GKE `SandboxWarmPool` + `SandboxClaim`. [S]
3. **Snapshotting comes in two tiers.** Filesystem snapshots (cheap, long-lived, 30 days on Vercel, Modal and Cloudflare) and memory snapshots (fast resume, short-lived, 7 days on Modal). Snapshot + restore is how platforms get past session caps. Resume usually means a *new* sandbox from a snapshot, not the same instance. Network connections do not survive (E2B). [S]
4. **Git-based I/O.** Clone at the task's branch, work, push to an agent-owned branch, open a PR. Results never come back as file blobs. Claude Code's **GitHub proxy** keeps git credentials outside the VM and attaches them server-side. Copilot pushes only to its own branch and opens one PR per task. [S]
5. **Egress allowlist through a proxy.** The tiers converge on *none / trusted (package registries + code hosts) / custom list / full*: Claude Code, Claude Managed Agents and Codex. Managed Agents returns a 403 naming the blocked host and warns that access is granted per host, not per operation, so an allowed host can still be used to exfiltrate data. Self-hosted runners (Copilot ARC) push egress back onto you. [S]
6. **Secrets stay out of the sandbox.** Three approaches seen: (a) **proxy-side injection**: Claude "network secrets" are added to requests for listed hosts after they leave the VM [S]; (b) **setup-only secrets**: Codex removes secrets before the agent phase [S]; (c) plain env injection: Modal, E2B [S]. Prefer (a), then (b).
7. **Observability.** Per-session event streams (Managed Agents), CloudTrail plus per-session metrics (AgentCore), stop-reason recording (Cloudflare), diff views and session sharing (Claude Code, Codex). The platforms show no common standard here. OTel spans per sandbox lifecycle step are the obvious choice. [S][I]
8. **Billing on active CPU.** AgentCore and Vercel bill CPU only while it is active, because agents spend most of their time waiting on the LLM. On k8s the equivalent is low CPU requests with bursting and overcommit (Northflank BYOC says ~40 sandboxes per node instead of 8 with a 20% guaranteed floor [S, vendor]). [S]

## Build vs buy (enterprise, Kubernetes-first)

**Position: build the control plane, buy nothing yet, design for a managed backend.** [I]

Why build on k8s:
- `agent-sandbox` CRDs + gVisor (or Kata on bare metal or nested-virt nodes) already give you isolation, templates, warm pools and claims. What's left to build is orchestration glue (KEDA scaling on queue depth, git I/O, egress proxy), not a new sandbox runtime.
- Data residency, internal git and registries, and private package mirrors all sit inside your network. Managed clouds need IP-allowlist exemptions (Claude Code cloud fails under org IP allowlisting [S]) or a BYOC deployment anyway.
- Pricing in the table works out to roughly $0.03–0.13 per vCPU-hr, plus fees. Agent workloads idle on the LLM, so dense k8s packing is usually cheaper at sustained volume. [I]

When to buy instead: you need fast memory snapshots or fork, Windows or macOS sandboxes, or bursty scale beyond the cluster, or the team can't run gVisor/Kata in production. Evaluate the options in this order:
1. **Northflank BYOC**: managed control plane on your cloud or k8s.
2. **E2B BYOC/self-host**: Firecracker, OSS infra.
3. **AgentCore Runtime**: AWS-native, 8 h sessions.
4. **Claude Managed Agents / Claude Code self-hosted environments**: if the agent is Claude, the agent loop is hosted and execution stays on your side.

Avoid planning a self-host around Daytona OSS: the repo is archived. [S]

### The abstraction boundary that keeps backends swappable [I]

Put the seam at **"sandbox session"**, below the AIDLC task dispatcher and above any runtime:

```
AIDLC app → Task Dispatcher (queue, retries, fan-out, PR bookkeeping)
              → SandboxProvider interface
                   ├─ K8sAgentSandboxProvider   (SandboxClaim + warm pool, gVisor/Kata)
                   ├─ E2BProvider / NorthflankProvider / AgentCoreProvider (later)
              ← events (OTel + status stream)
```

Interface (match E2B/Modal/Vercel semantics so adapters stay thin):
- `create(templateRef, resources, ttl, idleTimeout, networkPolicy, labels) → SandboxHandle`
- `exec(handle, cmd, {stream, timeout}) → {exitCode, stdout, stderr}`
- `putFiles / getFiles(handle, paths)`
- `snapshot(handle) → SnapshotRef` *(optional capability)*; `resume(SnapshotRef) → SandboxHandle`
- `extendTimeout(handle)`, `destroy(handle)`, `capabilities()` (memory snapshot? GPU? max TTL?)

Rules that keep the seam clean:
- **Git I/O lives outside the provider.** The dispatcher clones via a credential-holding git proxy and pushes or opens the PR itself. Sandboxes never hold long-lived tokens (the Claude Code GitHub proxy pattern).
- **Egress policy is declarative** (`none | trusted | custom[hosts] | full`). Each provider maps it to its own mechanism: NetworkPolicy + egress proxy on k8s, `allowed_hosts` on Managed Agents, the firewall on Copilot.
- **Secrets are references, never values**, resolved by the egress proxy (preferred) or at setup only.
- **Templates are OCI images** built by your CI. Every platform here can consume an image, so the image is the portable artifact. Snapshots are not portable.
- **Never depend on memory snapshots** for correctness. Treat them as a capability flag, because k8s backends can't match them today.

## Sources

- E2B persistence docs: https://docs.e2b.dev/sandbox/persistence
- E2B BYOC: https://e2b.dev/docs/byoc ; https://e2b.dev/enterprise.md ; https://www.agenticwire.news/article/e2b-self-hosted-guide
- E2B comparisons: https://upstash.com/blog/best-e2b-alternatives ; https://www.morphllm.com/e2b-pricing
- Daytona docs: https://www.daytona.io/docs/en/sandboxes ; repo (archived): https://github.com/daytonaio/daytona ; network config: https://www.mintlify.com/daytonaio/daytona/advanced/network-configuration
- Modal Sandboxes: https://modal.com/docs/guide/sandboxes ; https://fly.io/learn/sprites-vs-e2b-vs-modal-vs-daytona/
- Vercel Sandbox: https://vercel.com/kb/guide/vercel-sandbox-duration-and-persistence ; https://vercel.com/docs/vercel-sandbox/pricing
- Cloudflare: https://developers.cloudflare.com/sandbox/ ; https://developers.cloudflare.com/sandbox/platform/pricing/ ; https://developers.cloudflare.com/containers/platform-details/limits/
- AWS AgentCore: https://docs.aws.amazon.com/bedrock-agentcore/latest/devguide/runtime-lifecycle-settings.html ; https://docs.aws.amazon.com/bedrock-agentcore/latest/devguide/code-interpreter-tool.html ; https://aws.amazon.com/bedrock/agentcore/pricing/ ; https://docs.aws.amazon.com/bedrock-agentcore/latest/devguide/runtime-instances-how-it-works.html
- Fly.io: https://docs.fly.io/machines/overview ; https://fly.io/learn/ai-sandbox-pricing.md ; https://rywalker.com/research/sprites
- Northflank (vendor blog): https://northflank.com/blog/langsmith-sandboxes-alternatives ; https://northflank.com/blog/best-byoc-sandbox-platforms ; https://northflank.com/blog/aws-lambda-microvms-vs-northflank-pricing
- Runloop: https://docs.runloop.ai/devboxes ; https://apis.io/finops/runloop/runloop-finops/
- GitHub Copilot: https://docs.github.com/en/copilot/concepts/agents/coding-agent/about-coding-agent ; https://docs.github.com/en/copilot/how-tos/copilot-on-github/customize-copilot/customize-cloud-agent/customize-the-agent-environment
- OpenAI Codex: https://learn.chatgpt.com/docs/environments/cloud-environment ; https://siliconangle.com/2026/09/29/openais-codex-gets-reusable-cloud-environments-that-follow-developers-across-devices/
- Claude Code cloud: https://code.claude.com/docs/en/claude-code-on-the-web ; https://code.claude.com/docs/en/cloud-environments
- Claude Managed Agents: https://platform.claude.com/docs/en/managed-agents/environments ; https://mer.vin/2026/05/claude-managed-agents-self-hosted-sandboxes-and-private-mcp-tunnels/ ; https://itbrief.com.au/story/cloudflare-anthropic-launch-claude-agents-on-sandboxes
- GKE / k8s Agent Sandbox: https://github.com/kubernetes-sigs/agent-sandbox ; https://docs.cloud.google.com/kubernetes-engine/docs/how-to/how-install-agent-sandbox ; https://agent-sandbox.sigs.k8s.io/docs/use-cases/examples/latebind-storage-gke-sandbox/
