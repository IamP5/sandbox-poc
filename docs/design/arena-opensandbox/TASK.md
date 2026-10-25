# Arena task: interactive agent sessions on OpenSandbox

## Product loop (the spec)

The AIDLC app holds specs and tasks for a team or initiative. A tech lead or developer picks a task and starts it with "our cloud agents", choosing the agent: `claude_code`, `copilot`, `codex`, `kiro` (and the existing deterministic `stub`). Then they:

1. Follow the agent's progress live from the app (structured progress: messages, tool uses, verify results, state changes).
2. Interact with it: send the agent a follow-up instruction, and open a terminal into the same sandbox to look around or fix something by hand. Several people may watch; one person at a time controls a terminal.
3. Get a branch `aidlc/<task_id>` with the work, updated after each agent turn, and close the session when done (or it closes on idle or deadline).

Batch use (the app fans out N tasks with no human attached) must keep working.

## What exists (read these, do not re-derive)

- `README.md`, `docs/design/DESIGN.md`, `docs/design/RUNTIME.md`: the shipped Job-based PoC.
- Code: `src/aidlc/contracts.py` (runner contract), `src/aidlc/dispatch/{domain,store,reconciler,api,backend,k8s_backend,publisher}.py`, `src/aidlc/runner/{main,agents,events}.py`, `db/schema.sql`, `src/aidlc/gateway/app.py`.
- Research: `docs/research/06-opensandbox-architecture.md`, `07-opensandbox-api-maturity.md`, `08-agent-clis.md` (exact headless argv, event shapes, gateway support per CLI), `09-opensandbox-spikes.md` (measured on our cluster: warm pool claim ~350 ms to first exec, PTY viewer/controller via the server proxy, what the proxy hides).

## Hard constraints

- OpenSandbox 1.1.1 on Kubernetes: sandbox ids are server-generated, no idempotency key on create; metadata labels on create exist and list can filter by metadata. Pool mode rejects per-request networkPolicy and volumes. The server API key must never reach a browser or a sandbox.
- execd inside the sandbox is unauthenticated on the pod IP (port 44772). Only the OpenSandbox server may reach it.
- gVisor plus Kubernetes NetworkPolicy on kind (no OpenSandbox egress sidecar). Kata/Firecracker only as configuration for KVM hosts.
- Credentials: the sandbox gets a per-attempt grant only; `llm-gateway` swaps it for the provider key. Claude Code, Codex and Copilot can all target a custom base URL (see 08). Kiro cannot: it needs its own key and direct egress (or HTTPS_PROXY). Your design must say what it does with Kiro.
- Keep these guarantees: idempotent dispatch (`Idempotency-Key`), at most one live sandbox per task, cancel, timeouts (queue and run), retry of infra failures only, `succeeded` only after the branch is published, crash-safe reconciler (every crash point converges on the next tick). The API holds no cluster credential; the reconciler is the only writer to the sandbox provider.
- Verifiable on this kind cluster with the stub agent (no LLM keys on this machine). Real CLIs get unit-tested argv/event parsing and an install check only.
- Python 3.13, FastAPI, Postgres, pydantic. Match the existing code's style.

## What to decide (one-way doors)

- The domain model once sessions are interactive: does `decide()` still fit, what replaces or extends attempt/task phases (session, turns, idle), and how cancel/timeout/retry/publish map onto it. Redesign as if interactivity had been there from day one; do not bolt it on.
- How the runner runs in an OpenSandbox sandbox (started via execd command or task, what reports completion, how a follow-up turn starts, how outcome is observed without a termination message).
- How progress and terminal I/O reach the app: event flow, the attach endpoint (WebSocket through dispatch-api to the OpenSandbox server proxy), authorization, controller exclusivity, audit.
- Idempotency against server-generated sandbox ids.
- The agent adapter registry for the five agents, and where each one's credentials live.
- Whether the Job backend stays, and how a backend is chosen.

## Output

Write only inside your candidate directory:
- `DESIGN.md` shaped per the architect rationale template (`/Users/tuba/.claude/plugins/cache/cursor-plugins/pstack/0.15.25/skills/architect/references/rationale-template.md`), usage first.
- `sketch/`: Python files with real types and signatures, `raise NotImplementedError` bodies, pseudocode comments for tricky logic. Include the new/changed schema SQL, the domain types and decide signature, the backend protocol, the agent registry, the API endpoints, and the Pool manifest.
- Keep DESIGN.md under about 400 lines.
