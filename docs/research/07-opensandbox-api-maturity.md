# OpenSandbox: API surface, SDKs, coding-agent fit, maturity (as of 2026-10-25)

Tags: [S: url] sourced, [I] inferred, [O] observed via command.

## Identity / governance
- Canonical repo: github.com/opensandbox-group/OpenSandbox. `gh api repos/alibaba/OpenSandbox` redirects there [O]. Org opensandbox-group created 2026-06-04 [O]. Repo created 2025-12-17 [O].
- AAIF = Agentic AI Foundation, a Linux Foundation-hosted "neutral home" for agentic standards (MCP, goose, AGENTS.md, A2A, agentgateway) [S: https://www.linuxfoundation.org/press/agentic-ai-foundation-announces-four-new-projects-agent-skills-open-responses-openenv-and-opensandbox]. README says "open source project under the Linux Foundation ... contributed by Alibaba" [O: README L270].
- OpenSandbox was contributed by Alibaba, announced 2026-10-22 at AGNTCon+MCPCon NA, along with Agent Skills (Anthropic), Open Responses (OpenAI), and OpenEnv (HF). AAIF now hosts 10 projects [S: same LF press]. No maturity tier (sandbox/incubating/graduated) is stated on the LF release or the aaif.io project page [S: https://aaif.io/projects/opensandbox].
- Alibaba joined AAIF as a Gold member on 2026-08-13 [S: https://www.linuxfoundation.org/press/agentic-ai-foundation-welcomes-57-new-members-gaining-major-financial-services-players-and-apac-leaders].
- Governance: GOVERNANCE.md, OSEP process, CODEOWNERS. Project maintainers are @jwx0925 @hittyt @Pangjiping @ninan-nn [O]. Maven group `com.alibaba.opensandbox`, npm `@alibaba-group/opensandbox`, and NuGet `Alibaba.OpenSandbox` names point to Alibaba ownership [O: README]. The Go module path is still github.com/alibaba/OpenSandbox [O].

## 1. API surface
Two OpenAPI 3.1 specs live in `specs/` [O].
- **Lifecycle API** (`sandbox-lifecycle.yml`, info.version 0.1.0, base `/v1`):
  - Sandboxes: GET/POST `/sandboxes`; GET/DELETE `/sandboxes/{id}`; PATCH `/metadata`; POST `/pause`, `/resume`, `/renew-expiration` (sets an absolute expiry); GET `/endpoints/{port}` (port exposure, optional server proxy and signed expiry).
  - Snapshots and templates: `/snapshots`, POST `/sandboxes/{id}/snapshots`, `/templates` (fsb only).
  - Network policy: `/networkpolicy` with GET/PUT/PATCH/DELETE.
  - **Credential Vault**: `/credential-vault` plus credentials and bindings. Credential values are write-only and injected at egress. A network policy is required, with deny-by-default recommended.
  - Metrics: `/metrics/events`.
  - States: Running, Pausing, Paused, Resuming, Stopping, Terminated, Failed [O].
- **Auth (lifecycle)**: header `OPEN-SANDBOX-API-KEY`; SDKs read env var `OPEN_SANDBOX_API_KEY` [O].
- **Execd API** (`execd-api.yaml`, version 1.0.0, in-sandbox daemon on port 44772):
  - Code interpreter: `/code`, `/code/contexts` (stateful).
  - Bash sessions: `/session/{id}/run`.
  - Commands: `/command` (foreground/background, `argv` mode), `/command/status/{id}`, `/command/{id}/logs`. Output streams over SSE.
  - Files: info, CRUD, permissions, mv, search, replace, upload, download; directories.
  - Per-uid/gid filesystem ops under `/v1/filesystem/...`.
  - `/metrics` and `/metrics/watch` (SSE).
  - `/v1/isolated/session/*` (per-session namespace isolation). Its `diff` and `commit` endpoints are **stubs that return 503** [O].
- **Auth (execd)**: header `X-EXECD-ACCESS-TOKEN` [O].
- **SDKs**: Python, Java/Kotlin, JS/TS, C#, Go. The roadmap tracks "SDK parity" across all five [O: ROADMAP.md]. Also shipped: a CLI, an MCP server, and a code-interpreter SDK [O].
- **PyPI**: `opensandbox` 1.1.1 (requires Python >=3.10). The first upload was 0.1.0 on 2025-12-18; the latest dev build is 1.1.2.dev20261020. `opensandbox-code-interpreter`, `opensandbox-cli`, and `opensandbox-mcp` are all at 1.1.1 [O].

## 2. Coding-agent fit
- `examples/` has runnable examples for **claude-code, codex-cli, gemini-cli, github-copilot-cli, opencode, qwen-code, kimi-cli, openclaw**. It also covers langgraph, google-adk, MS agent framework, deep-agents, harbor-evaluation, and kubernetes-sigs **agent-sandbox** [O].
- Claude Code example flow [O: examples/claude-code/main.py]:
  1. Starts the code-interpreter image.
  2. Runs `npm i -g @anthropic-ai/claude-code@latest` inside the sandbox.
  3. Runs `claude -p ... --output-format json` and `--resume`.
- **How the API key reaches the agent**: it is passed as plain container env (`ANTHROPIC_AUTH_TOKEN`, `ANTHROPIC_BASE_URL`, `ANTHROPIC_MODEL`, `IS_SANDBOX=1`) through `Sandbox.create(env=...)` [O]. The newer Credential Vault (egress-side injection) is the safer path, but the examples don't use it [O]/[I].
- **How results come back**: the example only parses stdout JSON. Nothing in it extracts code changes. You would have to use the files download API or run `git diff` through commands [I]. Native diff/commit is a stub [O].
- An `apply-patch.md` guide shows baking Codex's `apply_patch` into a custom execd image [O].

## 3. Maturity (measured)
- **License and popularity**: Apache-2.0; 16,157 stars; 1,502 forks [O].
- **Contributors**: 152, counting bots. Top contributor is Pangjiping with 1,774 commits; then ninan-nn 401 and hittyt 229 [O].
- **Issues and PRs**: 77 open issues vs 494 closed; 89 open PRs vs 1,458 merged. Only 1 open issue carries the `bug` label [O].
- **Activity**: last commit 2026-10-25T09:45Z (PR #2390) [O].
- **Releases**: 182 GitHub releases. The first was docker/execd 1.0.0 on 2025-12-17 [O].
  - Until 2026-09, components versioned separately and shipped several releases a week.
  - Unified "umbrella" line started with release-1.1.0 (2026-09-21): one version covers server, images, charts, CLI and all SDKs, with a Sigstore-signed BOM [O].
  - Since then: 1.1.1 (2026-10-09), 1.2.0-rc.1 (2026-10-15), 1.2.0-rc.2 (2026-10-21) [O].
- **API stability**: the lifecycle spec is still versioned 0.1.0 [O]. The roadmap explicitly says it is **not declaring a stable v1 API yet** and prefers additive changes, with an OSEP plus a migration path for breaking ones [O: ROADMAP.md]. The K8s CRD BatchSandbox is still `sandbox.opensandbox.io/v1alpha1` [O].
- **Security process**: GitHub private advisories with a 48h acknowledgement; only the latest release is supported; cosign/Sigstore signing [O: SECURITY.md]. **0 published security advisories** [O].
- **Adopters**: issue #143 "Who is using" has 25 comments, mostly Chinese organizations (China Unicom Digital, ICBC SDC, Laiye "replacing E2B", Atome, Teable, ICT/UCAS) [O]. No production adopters are named in the LF press release [S].
- **Docs**: substantial: site open-sandbox.ai, architecture docs, ~30 example guides, OSEPs, AGENTS.md [O].

## 4. Comparisons / benchmarks
- First-party Fast Sandbox (Firecracker) numbers, measured on 2 ACK nodes on 2026-10-08 [S: https://github.com/opensandbox-group/OpenSandbox/blob/main/docs/architecture/fast-sandbox/performance.md]:
  - Warm create: p50 64 ms serial; p99 125 ms at concurrency 10.
  - At **concurrency 20 only 51/100 succeeded**: 48 HTTP 429 capacity rejections and stuck CR deletions.
  - `commands.run` takes about 203 ms because of a 200 ms SSE close grace period.
  - Pause takes about 61 s and same-node resume about 63 s (to SDK readiness).
  - The doc itself calls these "not a production latency guarantee".
- Third-party framing: OpenSandbox is the self-hosted, K8s-friendly E2B alternative; E2B is hosted (Firecracker, ~150 ms). One critique reports 2-5 s starts on the Docker/K8s path [S: https://rywalker.com/research/opensandbox] [S: https://northflank.com/blog/alibaba-opensandbox-architecture-use-cases].
- Daytona went closed source in June 2026 per Helix. Helix calls kubernetes-sigs/agent-sandbox alpha (gVisor/Kata) and doesn't cover OpenSandbox [S: https://helix.ml/blog/self-hosted-agent-sandboxes].
- OpenSandbox can **use agent-sandbox as a workload provider** (requires agent-sandbox >= v0.5.0 serving `agents.x-k8s.io/v1beta1`). On pause the Pod is destroyed, so memory and rootfs are lost and only PVCs persist [O: docs/examples/agent-sandbox.md].
- No independent head-to-head benchmark was found [I].

## 5. Known issues / risks
- Kubernetes: 31 open issues match "kubernetes" [O], including:
  - #1457: K8s resume latency.
  - #2008: BatchSandbox pod-failure recovery rewrite (bug).
  - #2396: deletion accepted vs termination confirmed.
- gVisor/Kata: only 2 and 1 open hits, e.g. #1277, where execd's SSE stream doesn't terminate cleanly [O].
- arm64: no dedicated open issues [O]. Images are pulled from an Alibaba Cloud registry in cn-zhangjiakou by default [O].
- Security-related: 12 open issues match "security" [O], including:
  - #1773: isolated-session write cap is not enforced after allocation.
  - #2331: vault checkpoint flake.
  - #1275: per-user credential multi-tenancy.
- Full control-plane HA is still "Planned"; current HA covers only PostgreSQL-backed snapshot coordination [O: ROADMAP].
