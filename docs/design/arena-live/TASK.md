# Arena task: live agent sessions from outside the cluster

## Product loop (the spec)

A tech lead or developer starts an AIDLC task with a cloud agent (`claude_code`, `codex`, `copilot`, `kiro`, or the deterministic `stub`). Today they follow structured progress over SSE, send follow-up turns through the API, and open a PTY terminal. That is turn-by-turn. The new requirement is that, once the sandbox is up and the agent session is running, the person drives it the way they drive Claude Code or Codex on their own laptop:

1. Assistant text and thinking stream as they are produced. Tool calls show up with their input, progress and result, including file diffs.
2. When the agent wants to do something the session's policy does not pre-approve, the person sees a permission prompt and answers it (allow once, allow always for this session, deny with a reason). The agent waits for the answer.
3. The person can interrupt a running turn, and can send a message while a turn runs (queued for the next turn, or steering the current turn where the agent supports it).
4. The person can switch mode (plan, ask-before-edits, auto) and model mid-session, where the agent supports it.
5. Closing the laptop and reopening the app later reconnects to the same live session with full history, including a pending prompt that is still waiting for an answer.
6. Several people may watch. One person at a time drives (sends messages, answers prompts).
7. The interaction happens in an app outside the Kubernetes cluster: the AIDLC web app, and possibly a local client (an ACP client such as Zed, or a terminal UI). A second option the user raised: the pod serves its own UI and the app hands out a link. Decide which, or both, and why.

Batch use (fan-out, nobody watching, auto-approve) must keep working on the same path. Every turn still lands as a commit on `aidlc/<task_id>`.

## What exists (read these, do not re-derive)

- `README.md`, `docs/design/DESIGN.md`, `docs/design/RUNTIME.md`, `docs/design/RUNNER-PROTOCOL.md`, `docs/design/SUBSCRIPTIONS.md`: the built system.
- Code: `src/aidlc/contracts.py`, `src/aidlc/runner/{daemon,driver,adapters,events,seat}.py`, `src/aidlc/dispatch/{domain,api,attach,store,reconciler,opensandbox_backend}.py`, `db/schema.sql`.
- Grounding for this arena (read all of them first):
  - `docs/design/arena-live/grounding/current-system.md`: how sessions, events, directives and terminals work today, with the seams and invariants a redesign must respect.
  - `docs/design/arena-live/grounding/acp.md`: ACP spec, each vendor's ACP adapter, native SDKs (Claude Agent SDK, Codex app-server, Copilot SDK), remote ACP, and a capability matrix.
  - `docs/design/arena-live/grounding/t3code.md`: how t3code drives Codex and Claude, normalizes events, and serves a remote client. Patterns to copy and to avoid.
  - `docs/design/arena-live/grounding/opensandbox.md`: OpenSandbox's agent examples, port exposure, ingress, `secureAccess`, execd streaming and stdin.
  - `docs/research/08-agent-clis.md`: the four CLIs' headless flags, event shapes and live channels.

## Hard constraints (from the built system)

- execd is unauthenticated on the pod IP. Only the OpenSandbox server reaches it. The OpenSandbox key never reaches a browser or a sandbox. Sandboxes accept no other ingress today.
- The sandbox holds only a per-attempt grant (plus the owner's own vendor credential in subscription mode). Provider keys live in `llm-gateway`. Kiro is the explicit exception.
- Keep: idempotent dispatch, at most one live sandbox per task, cancel, timeouts, infra retry, `succeeded` only after publish, crash-safe reconciler, single writer per column, owner-only rules for subscription tasks, audit of terminal access without keystrokes, the controller lease.
- A retried attempt starts the agent cold today, with briefs of earlier turns. Say what live sessions do on a lost sandbox.
- Verifiable on this kind cluster with the stub agent and no LLM keys (the gateway's canned mode exists). The stub must be able to produce a permission request, a streaming delta, and an interrupt, so the e2e suite can prove the loop.
- Python 3.13, FastAPI, Postgres, pydantic in the control plane. The in-sandbox side may use Node where a vendor's SDK or ACP adapter is Node-only; say so and say what it costs the image.

## What to decide (one-way doors)

- **The protocol at each hop.** Browser or local client to control plane, control plane to sandbox, runner to agent. Is ACP the one protocol for all vendors at the runner-to-agent hop? Does it go further out (end to end to the client), or stop at the pod and get normalized into our own canonical event and command model? Where each vendor falls short of the protocol, what fills the gap.
- **The live channel into the pod.** Today the runner pulls (long poll) and pushes events (POST). Live interaction needs low-latency commands into the pod and streaming out. Pick the transport (keep pull, a WebSocket the runner dials out, an OpenSandbox endpoint or ingress into the pod, execd stdin), and its auth.
- **The domain model.** What a turn, a pending permission request, a queued message, a mode change and a session reference are, who owns each, and how the pure `decide` / `directive_for` rules extend. Redesign as if live interaction had been there from day one.
- **Durability and reconnect.** What is stored, what is replayed, what a client sees on reconnect, what happens to a pending permission request when the runner, the control plane, or the sandbox dies.
- **Pod UI link versus in-app.** Whether a pod-served UI exists at all, what it would be (the vendor's own TUI in the terminal, a web UI in the pod, a t3code-style server), its auth through OpenSandbox ingress, and how it coexists with the app's own view without two drivers fighting.
- **Multi-client.** Watchers versus the driver, and how that maps onto the existing terminal lease.

## Output

Write only inside your candidate directory:
- `DESIGN.md` shaped per the architect rationale template (`/Users/tuba/.claude/plugins/cache/cursor-plugins/pstack/0.15.25/skills/architect/references/rationale-template.md`), usage first: the web app's calls, a local client's connection, and the runner's loop.
- `sketch/`: Python (and TypeScript where the in-pod side needs it) with real types and signatures, `raise NotImplementedError` bodies, pseudocode comments for tricky logic. Include the wire protocol at each hop (message types), the new and changed schema SQL, the domain types and the extended `decide`/`directive_for` signatures, the in-pod agent driver interface with one adapter per vendor named, and the API and WebSocket endpoints.
- Keep `DESIGN.md` under about 400 lines.

## Direction per candidate (each candidate gets one, and pushes it as far as it goes)

The arena needs whole-shape alternatives, not flavors of one shape. Each candidate owns one direction below, argues for it honestly, and still answers every "What to decide" item, including "pod link versus in-app" and "both?".

- **Candidate A: our protocol at the edge, ACP inside the pod, runner dials out.** The runner holds a long-lived agent session (ACP client over stdio, native SDK or app-server where ACP is weak) and dials one outbound WebSocket to the control plane. The control plane owns the sequenced event log, commands, the driver lease and fan-out. Clients speak our own documented WebSocket/SSE protocol.
- **Candidate B: ACP end to end.** The control plane exposes ACP itself (the remote HTTP/WebSocket transport) as an authenticated gateway, so any ACP client (Zed, a JetBrains or Neovim ACP client, and the AIDLC web app built on the ACP TypeScript SDK) attaches to a pod session. The gateway adds what ACP v1 lacks: replay, multi-client fan-out, the driver lease, auth. Say exactly which ACP messages it rewrites and why that is still ACP.
- **Candidate C: a session server in the pod, reached through the existing attach path.** The runner (or a session host beside it) serves the live session on pod loopback, t3code-style. The control plane reaches it only through dispatch-attach and execd's `/proxy/<port>` (or a pipe-mode PTY), so no new NetworkPolicy edge exists. The pod can also serve a web UI through that same relay, which gives the "link to a pod UI" option. The control plane keeps durable checkpoints and coarse events. Say what happens to the live log when the pod dies.
