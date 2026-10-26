# Candidate B: ACP end to end

Status: design sketch for the live-sessions arena. Types and signatures are in [sketch/](sketch/), with bodies that raise `NotImplementedError`. The sketch modules import against the repo (`uv run python -c "import sketch.gateway"` with this directory on the path).

## Problem

A person drives a running pod session the way they drive Claude Code or Codex on a laptop. Text and thinking stream. Tool calls show input, progress, result and diffs. Permission prompts wait for an answer. The person can interrupt, queue or steer, switch mode and model, close the laptop, and come back to the same session with a pending prompt still waiting. Others may watch while one person drives. The client is outside the cluster: the AIDLC web app, and editors that speak ACP (Zed, JetBrains, Neovim).

This candidate makes ACP v1 the one protocol on every hop and puts an authenticated ACP gateway in dispatch-api. The gateway adds what ACP v1 lacks: auth, replay after a cursor, fan-out, one driver, persisted requests, policy, and continuity across sandboxes.

Constraints the shape must honor, from the built system and the grounding:

- Nothing outside a sandbox may open a connection into it, except the reconciler and attach through OpenSandbox. dispatch-api never holds the OpenSandbox key. Any component that reaches the OpenSandbox server can exec into every sandbox, so no new component may reach it.
- The sandbox holds only the grant (plus the owner's credential in subscription mode). Every event passes the redactor.
- `decide` and `directive_for` stay pure and crash-simulated. Each table keeps one writer. Batch stays a policy on the same path. Every turn still ends in a TurnReport and a commit on `aidlc/<task_id>`.
- ACP v1 has no reconnect replay, no multi-client attach, no standard steering or queueing, and its remote transport RFD is Active, not final. Copilot's `--acp` auto-approves today (#4537). Anthropic's SDK terms bar a third-party product built on the Agent SDK from using a claude.ai login.

## Usage (caller's view)

### The web app

The app backend mints a ticket. The browser opens one WebSocket and speaks ACP with the official TypeScript SDK ([sketch/web_client.ts](sketch/web_client.ts)).

```ts
const t = await backend.post("/live-ticket", { role: "driver" });        // -> POST /v1/acp/tickets (tenant token, X-Actor)
const conn = client({ name: "aidlc-web" })
  .onNotification(methods.client.session.update, ui.apply)                // ACP shapes, rendered as Zed renders them
  .onRequest(methods.client.session.requestPermission, ui.askPermission)  // only the driver gets these
  .connect(createWebSocketStream(t.url));                                  // wss://api/v1/acp
await conn.agent.request(methods.agent.initialize, { protocolVersion: 1, clientCapabilities: {...},
  _meta: { aidlc: { ticket: t.ticket, role: "driver", events: true } } });  // the ticket is the first frame, as for terminals
await conn.agent.request(methods.agent.session.load, { sessionId: taskId, cwd: "/workspace/repo", mcpServers: [],
  _meta: { aidlc: { after: lastCursor } } });                               // replay only the tail this tab missed
await conn.agent.request(methods.agent.session.prompt, { sessionId: taskId, prompt: [{ type: "text", text }],
  _meta: { aidlc: { idempotency_key: msgId } } });                          // resolves when this turn finishes
conn.agent.notify(methods.agent.session.cancel, { sessionId: taskId });    // interrupt now
```

The ACP sessionId is the task id. Steering is `_session/steering`, mode and model are `session/set_config_option` on the canonical `mode` and `model` options, and taking control is `_aidlc/take_control`. REST stays: `POST /v1/runs`, `POST /v1/tasks/{id}/turns`, close, cancel, SSE. A batch caller changes nothing.

### A local ACP client

Editors launch ACP agents as local stdio commands. `aidlc-acp` ([sketch/shim.py](sketch/shim.py)) is that command. It bridges stdio ACP to the gateway's WebSocket and does auth and reconnect.

```jsonc
// Zed settings.json
"agent_servers": {
  "AIDLC orders": { "command": "aidlc-acp", "args": ["--server", "https://aidlc.example.com", "--repo", "demo", "--agent", "codex"] },
  "AIDLC attach": { "command": "aidlc-acp", "args": ["--server", "https://aidlc.example.com"] }
}
```

A new thread in Zed sends `session/new`. The shim adds `_meta.aidlc {idempotency_key, task}`, and the gateway starts an interactive task. The history picker is `session/list`. Opening an old thread is `session/load`. On a dropped socket the shim reconnects with `after` = the last cursor it forwarded, so Zed never sees a second replay, and its open prompt and permission requests stay open.

### The runner's loop

```python
peer = await adapter.spawn()                         # one ACP agent child per attempt, stdio, own process group
await peer.request("initialize", {fs: false, terminal: false, elicitation: {form: {}}})
await peer.request("session/new", {cwd: WORKSPACE, mcpServers: [], _meta: adapter.new_session_meta(interactive)})
async for method, rpc_id, params in link.frames():   # one WebSocket dialed out to ingest :8081 with the grant
    match method:
        case "session/prompt":  start run_turn(turn_no)    # id turn:<n>:<tries>; dedup as `current` does today
        case "session/cancel":  cancel_ladder()            # session/cancel, 10 s, then respawn the child
        case "session/close":   final(); exit(0)
        case _:                 forward(adapter.down(method, params))   # answers, steers, settings
# meanwhile: agent session/update -> adapter.up -> coalesce 50 ms -> redact -> seq -> link (resent until acked)
#            agent session/request_permission -> link.request_up(key) -> the gateway's answer -> agent
#            agent fs/* or terminal/* -> -32601
```

## Shape

### One protocol, three hops

| Hop | Protocol | Transport | Auth | Who is the ACP agent |
|---|---|---|---|---|
| client to control plane | ACP v1 | WebSocket profile of the remote-transport RFD, `wss://api/v1/acp` | single-use 60 s ticket in `initialize._meta.aidlc`, then `authorize` per session and per act | the gateway |
| control plane to sandbox | ACP v1 plus `_aidlc/*` | WebSocket the runner dials out to `ingest :8081/internal/v1/attempts/{t}/{n}/acp` | the grant header, live-attempt check, close 4410 for a zombie | the runner |
| runner to agent | ACP v1 (vendor dialects) | stdio, one child per attempt | none; the grant stays out of the child env | the vendor's agent |

Load-bearing decision 1: **ACP is the canonical event and command model, not a payload inside ours.** The log stores ACP `session/update` objects verbatim (type `acp:<kind>` in the existing `event` table). Commands are ACP methods. Vendor dialects die in the runner, which presents one "AIDLC profile" upward: a canonical `mode` option (`plan`, `ask`, `auto`), `_session/steering`, and the tool name in `_meta.aidlc.tool`. The gateway is the only code that rewrites ACP, and [`gateway.REWRITES`](sketch/gateway.py) lists every rewrite.

The rewrites, and why the result is still ACP:

| Message | Rewrite | Why it is still ACP |
|---|---|---|
| `initialize` | consumes `_meta.aidlc` (ticket, role); answers the gateway's own capabilities (`loadSession: true`, list, resume, close; no auth methods) | an agent advertises what it serves |
| `session/new` | only with `_meta.aidlc.task`: becomes `POST /v1/runs`. `cwd` and `mcpServers` are ignored | an agent decides its workspace; a client's MCP servers and their secrets never enter a sandbox |
| `session/load`, `resume`, `list` | served from our log and task table, never forwarded. `_meta.aidlc.after` limits replay | load semantics are the agent's; `after` is ACP v2's `replayFrom`, early, as `_meta` |
| `session/prompt` | becomes a turn row; the response waits until that turn finishes | v1 says the response ends the turn |
| `session/cancel` | becomes `cancel_requested_at` on the running and queued turns | ACP cancel ends all ongoing operations |
| `session/update` | sessionId becomes the task id; `_meta.aidlc {cursor, turn_no, actor}`; config options filtered by policy | id remapping is what a proxy does (proxy-chains RFD); `_meta` is reserved for this |
| `session/request_permission`, `elicitation/create` | to the driver only, with per-connection ids, re-issued on reconnect and on driver change. Watchers get the pending `tool_call_update` with `_meta.aidlc.request` | a tool call awaiting approval is `pending` in ACP; `$/cancel_request` withdraws a request from a demoted driver |
| `fs/*`, `terminal/*` | never cross: the runner advertises both false and answers -32601 | client capabilities are negotiated; an agent can never read a laptop through Zed |

Editors need none of `_meta.aidlc`: the shim adds the ticket, the role and the cursor. Everything else they see is standard ACP, so Zed renders the session with no AIDLC code. A watcher that tries to drive gets JSON-RPC error `-32001 not_driver`.

### The live channel into the pod

Load-bearing decision 2: **the runner dials one outbound WebSocket to ingest, and ACP rides it both ways.** Sandboxes already reach dispatch-api :8081. No new ingress, no new NetworkPolicy edge, no execd stdin, no OpenSandbox endpoint, and dispatch-api still never holds the key. The socket replaces `GET /inbox` and `POST /events`. `GET /input` and the two report PUTs stay HTTP, because they are large, idempotent and not session traffic.

The directives become ACP methods on that socket: `RunTurn` is `session/prompt` (id `turn:<n>:<tries>`), `Interrupt` is `session/cancel`, `Close` is `session/close`, and `Wait` sends nothing. The poll's query parameters become `_aidlc/hello` on connect and `_aidlc/status` on change. The poll's heartbeat becomes a 10 s WebSocket ping, and ingest writes `runner_seen_at` at most every 20 s. `HEARTBEAT_STALE` stays 60 s.

The runner keeps every frame until `_aidlc/ack {through}` and resends after reconnect. Ingest is idempotent on `(task, attempt, seq)` as today.

Several dispatch-api replicas: a runner socket lands on one replica, its home. Commands are rows plus `NOTIFY attempt_inbox`, the channel parked polls use today, so the home re-projects and pushes. Agent output goes to local client sockets at once, and to other replicas by `NOTIFY acp_live`, with the frame inline when under 7.5 KB. A client detects a gap by cursor and re-reads from the log.

Latency, in-cluster and estimated [I]: one frame is the vendor's token, plus at most 50 ms of coalescing, plus a runner-to-api hop, plus fan-out. Durability is off this path: the log commits in 100 ms batches behind the fan-out. Interrupt is one row update and commit, a NOTIFY, a push, then `session/cancel` to the agent. Permission prompts take the same path as text.

### The domain

Load-bearing decision 3: **every live concept is a row the existing lifecycle already understands, and the pending state is derived.** ([sketch/domain_live.py](sketch/domain_live.py), [sketch/schema_live.sql](sketch/schema_live.sql))

| Thing | What it is | Writer |
|---|---|---|
| Session reference | the task id. The vendor's session id is a ref in the TurnReport, never shown upward | API |
| Prompt | a turn row (`prompt` blocks, `source`). A prompt while a turn runs is a queued turn. `dispatch=interrupt` is today's `interrupt=true` | API (gateway, public side) |
| Cancel | `turn.cancel_requested_at` on the running and queued turns. A queued turn cancelled before it ran is *withdrawn*: finished, no report, no commit | API |
| Steer | a row delivered into the running turn. A steer the agent never applied before its turn finished is promoted to a queued turn (`Idempotency-Key steer:<n>`), so nothing typed is lost | API inserts, ingest sets `applied_at` |
| Agent request | permission prompt or question, keyed `(task, attempt, request_key)`. Resolved once by CAS, by the driver, an allow rule, the batch policy, or a timeout. Pending iff unresolved and its attempt has no outcome | ingest inserts, gateway resolves (both role `aidlc_api`) |
| Setting | mode and model as desired-state revisions; the newest wins; a new attempt starts with it | API |
| Allow rule | an allow-always answer, kept for the task, so a retried attempt does not ask again | API |
| Driver | one connection per task, `driver_lease`, same shape as `terminal_lease` | API |

`directive_for` extends into `directive_for_live`, which returns a `RunnerPlan` instead of one directive. The plan holds the lifecycle directive with today's meaning, plus a few additions. The lifecycle gains a bare interrupt (a running turn with `cancel_requested_at`) and skips withdrawn turns. The other items are `resolutions` the policy makes now, `answers` the runner still holds open, unapplied `steers`, a newer `settings` revision, and steer `promote`s. Every item has a stable id, so the gateway can resend the whole plan after any reconnect. It is evaluated on hello, on each `attempt_inbox` NOTIFY, and on a 5 s tick that replaces the 20 s parked poll and fires request timeouts.

`decide` changes in three places. The turn deadline pauses while a request waits on a person (`turn_deadline` sums the waits). `last_activity` counts the driver lease, answers, steers and settings. Withdrawn turns count as finished. No phase, action or outcome is added.

The request policy is one pure function, `resolve_without_person`, and the first match wins:
- Batch: permission gets allow-once (what bypass flags give today), and a question gets cancelled.
- A stored allow rule for the tool resolves it.
- After `request_timeout_s` (default 1800 s), permission gets reject-once with a reason, and a question gets cancelled.
- Otherwise it waits for the driver.

The client's prompt response follows `done_turns`, not the runner. `infra` and `blocked` keep it open, so a prompt survives a lost sandbox and answers when the retried turn finishes.

### Durability and reconnect

Stored: the log (`event`), turns, steers, settings, rules, agent requests with their decisions, the driver lease. Replayed: the log, compacted on read (chunks of one message merge, a tool call folds its updates), then queued prompts and pending requests derived from rows. Not stored: per-connection JSON-RPC ids and the home's uncommitted tail (at most 100 ms, also still held by the runner).

| What dies | Pending permission prompt | Queued prompts and steers | The running turn |
|---|---|---|---|
| A client (laptop closed) | stays pending. On reload, `session/load` re-issues it to the driver. It times out after `request_timeout_s` | rows, untouched | runs on |
| The control plane (dispatch-api restart) | the row is durable. The runner reconnects, its hello lists the request as still open, and ingest re-delivers a committed answer or the driver answers after reconnecting | rows; the plan is re-sent on hello | runs on in the pod; the agent child never notices |
| The runner process | expired (derived) when ProbeRunner finalizes the attempt; the next attempt's agent asks again | rows; the next attempt runs them | infra retry, as today |
| The sandbox | expired (derived). The client socket does not even drop: it is attached to the gateway | rows | attempt n+1 starts the agent cold with history briefs, then re-applies the newest setting. The log gets a notice and the client sees one continuous session |

A lost sandbox still means a cold agent, as today. The session the person sees continues, with the same sessionId, history, queue, mode, model and allow rules.

### Vendor coverage

| | Live path | Streaming, tools, diffs | Permission | Interrupt | Steer | Queue | Modes | Model | Gap and what fills it |
|---|---|---|---|---|---|---|---|---|---|
| Claude, gateway mode | `claude-agent-acp` 0.95, protocol v1 | Y | Y | Y | Y (`_session/steering`, v1 only) | gateway | plan, ask, auto | Y | none of note; pin the adapter |
| Claude, subscription | in-process translator over `claude --input-format stream-json --permission-prompt-tool stdio` | Y (diffs built from Edit and Write inputs) | Y | Y (`interrupt` control request) | Y (stdin message mid-turn) | gateway | plan, ask, auto | Y | the Agent SDK must not carry a claude.ai login; the translator is ours to maintain |
| Codex | `codex-acp` 2.2 over `app-server` | Y | Y | Y | Y (to `turn/steer`) | gateway | plan (`collaboration_mode`), ask, auto | Y | the plan option's category breaks the `_` rule; the adapter maps it |
| Copilot | our Node agent over `@github/copilot-sdk` | Y | Y (`onPermissionRequest`) | Y (`abort()`) | Y (`send immediate`) | gateway | ask, auto | Y | `--acp` auto-approves (#4537), so it is not used; no plan mode |
| Kiro | `kiro-cli acp` V3, experimental | Y | Y (`_meta.kiro.consent` mapped) | Y | Y (`_session/steer` renamed) | gateway | ask [unverified: plan via planner] | unverified | never seen from a real run; LiveCaps says what it does not do |
| Stub | `python -m aidlc.runner.stub_acp` | Y | Y | Y (also a stuck mode) | Y | gateway | plan, ask, auto | Y | built to prove the loop |

Queueing is the gateway's for every vendor. An agent never sees a second prompt while one runs, so v1's undefined concurrent-prompt behaviour never arises. The UI branches on `LiveCaps` (advertised in `initialize._meta.aidlc.caps`), never on agent kind. `LiveCaps.permissions` is false only for a backend that would not wait. The gateway then hides `ask` and `plan`, so no client shows an approve button the agent ignores.

Image cost: Node 22 is already in the image for the three npm CLIs. New packages are `@agentclientprotocol/claude-agent-acp`, `@agentclientprotocol/codex-acp`, `@github/copilot-sdk` and `@agentclientprotocol/sdk`. Estimated [I] at 150 to 250 MB, most of it codex-acp's bundled codex and the Agent SDK's bundled CLI. Pin both to the versions the image already ships so the binaries match.

### Pod UI link versus in-app

In-app only, plus any ACP client. No pod-served UI.

- A pod UI needs the ingress gateway with `secureAccess`. Its links are bearer capabilities, not bound to a user, and revocable only by rotating a cluster key.
- It would run beside the untrusted agent, which could tamper with it.
- It would bypass owner-only rules, the driver lease and the audit unless it re-implemented them.
- It adds nothing: ACP end to end already makes Zed, JetBrains and Neovim pod UIs, through a path that keeps every rule.

The "link" the app hands out is the app's own session URL and a copyable `aidlc-acp` line. The vendor TUIs cannot attach to an ACP adapter's process, so the terminal stays a shell beside the session, as today.

### Multi-client

Watchers and the driver use one socket type with two roles. `driver_lease` copies the terminal lease: take if free, takeover by NOTIFY, eviction, and a 10 s renew. It is a separate table because attach and the gateway are separate writers. Holding the agent drive does not give terminal control, nor the reverse. Both count as activity for the idle clock.

On a takeover, the old driver's replica sends `$/cancel_request` for each request it held open, then `_aidlc/role`. The new driver gets the pending requests re-issued. Answers race safely: the first CAS wins, and a stale tab's answer is dropped. On a subscription task, `DRIVE` and `ANSWER` are the owner's alone and `WATCH` is the tenant's, so takeover happens only between the owner's tabs.

### Security

- No new ingress into a sandbox and no new caller of the OpenSandbox server. The runner's socket uses the ingest edge, under the grant and the live-attempt check.
- The gateway runs `authorize_live` on every `session/load` and every driving act. It authorizes again when the ticket is redeemed. Origins are allowlisted. The ticket is never in a URL.
- Every decision on an agent request is a row: driver with actor, option and reason, or rule, policy or timeout. `driver_audit` records attach, takeover and evict with counts. Prompts are turn rows with their actor.
- `StreamRedactor` holds back a window of streaming text, so a secret split across two deltas is still caught. Every frame passes it: updates, tool inputs inside requests, lifecycle data.
- Client `fs` and `terminal` capabilities and client `mcpServers` are dropped at the gateway. The agent can reach neither the laptop nor the client's MCP secrets.

### Interface depth

The public surface is one WebSocket endpoint, one ticket call, and a protocol other people document and ship SDKs for. Behind it sit replay, compaction, fan-out across replicas, the driver lease, request persistence and policy, five vendor dialects, and continuity across sandboxes. The web app and Zed call the same handful of standard methods.

The runner hop reuses the same framing, so the runner is one ACP peer pointing two ways, not a second protocol. The cost is the rewrite table, which lives in exactly one module.

### Verifiable on kind (stub, no LLM keys)

| Guarantee | e2e check |
|---|---|
| deltas stream | `[stub:stream]`: the first `agent_message_chunk` reaches a WS client before the turn ends; chunk count is at most 10 |
| permission loop | `[stub:ask]`: allow writes the file and the commit has it; reject leaves no file; the row has the actor |
| interrupt | `[stub:slow]`: cancel gives stopReason `cancelled`, the turn `interrupted`, the partial patch committed. `[stub:stuck]`: respawn and `agent.restarted` |
| reconnect | drop the client while `[stub:ask2]` waits; `session/load` with `after` re-issues the same request_id; answer and finish |
| control-plane restart | delete the dispatch-api pod while `[stub:ask]` waits; the runner reconnects and the answer arrives; no duplicate event rows |
| sandbox loss | delete the sandbox while a request waits; it reads expired; attempt 2 asks again; the client socket stays open |
| one driver | a second socket gets watcher; its prompt gets `-32001`; takeover moves the requests |
| owner-only | a non-owner's prompt on a subscription stub task gets `-32002 not_owner` |
| batch | a fan-out of `[stub:ask]` tasks with nobody connected: resolved `via=policy`, all succeed, commits land |
| steer and queue | `[stub:steer]` echoes a steer; a prompt sent mid-turn runs next; an unapplied steer becomes a turn |
| isolation | `[stub:fsread]` gets -32601 and no frame reaches a client; `[stub:secret]` shows `[redacted]` across chunks |

## Synthesis decision

Filled in by arena.

## Tradeoffs accepted

- We accept a rewriting gateway in exchange for one protocol everywhere. The rewrites are listed, in one module, and all use ACP's own room for agents and proxies.
- We accept that a client which ignores `_meta.aidlc` (any ACP client behind a plain bridge) gets a full replay on every reconnect, in exchange for needing no AIDLC code in editors. The shim sends the cursor for them.
- We accept a Postgres row per 50 ms chunk while text streams, written in 100 ms batches, in exchange for one log that is both the replay source and the audit. Replay compacts on read.
- We accept two Claude adapters in one module, in exchange for staying inside Anthropic's terms in subscription mode while keeping the mature adapter in gateway mode.
- We accept writing and owning an ACP agent for Copilot, in exchange for permission gating that works today.
- We accept that a lost sandbox still restarts the agent cold, in exchange for sandboxes that hold nothing worth saving. The person sees one continuous session anyway.
- We accept a turn deadline that pauses while a person decides, in exchange for prompts that can wait while a laptop is closed. `request_timeout_s` and `session_timeout_s` still bound it.

## Alternatives considered

- **Our own protocol at the edge, ACP only inside the pod.** It hides the same complexity, but its surface is a protocol only we document. It exposes a second event model to the web app, and editors would need an adapter from it back to ACP anyway. It lost because the shim would then be a protocol translator, not a pipe.
- **Pass raw ACP through to the client, one client per agent process.** It has the thinnest gateway and no rewrites, but replay, multi-client, the driver, policy and audit all leak to the client or vanish. A lost sandbox would kill the client's session. It fails rubric items 1, 3 and 4.
- **The gateway reaches the pod (execd `/proxy/<port>` or a PTY pipe) instead of the runner dialing out.** It needs the OpenSandbox key in the process that serves browsers, or a second hop through attach, and puts the 1 MiB PTY replay ring on the critical path. The dial-out uses an edge that already exists.
- **ACP v2 now.** `state_update`, `messageId` and `replayFrom` are what this gateway emulates, but v2 is alpha and only the Claude adapter speaks it. Our `_meta.aidlc.after` and deferred prompt responses map onto v2 one to one when it ships.

## Open questions and risks

- Is the Claude Code CLI's stream-json control protocol (`--permission-prompt-tool stdio`, `control_request` interrupt and set_model) stable enough to own? We read it from the Agent SDK, not from documentation. Should subscription Claude start turn-by-turn and gain the translator later?
- Does Zed send `_session/steering`, or queue a second prompt while one runs? If not, Zed users only interrupt and send. Is that enough for editors?
- The remote-transport RFD is Active. Do we pin our WebSocket profile and track it, or wait for v1 final?
- Should a promoted steer run without asking, or wait in the queue for the driver to confirm it?
- Retention: live sessions write many more event rows. Should finished turns be compacted in place after publish, which breaks append-only, or archived?
- Kiro's ACP has never been seen from a real run. Is experimental with `LiveCaps` honest enough to ship it live?
- `request_timeout_s` defaults to 1800 s and answers reject. Should a tenant be able to make the default allow for its own interactive sessions?

## Next implementation step

Build `stub_acp`, the runner's `AgentPeer` and `GatewayLink`, and the gateway's runner socket with `directive_for_live`, and prove `[stub:stream]` and `[stub:ask]` end to end on kind through `aidlc-acp` before any vendor adapter.
