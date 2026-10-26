# Live agent sessions: our protocol at the edge, ACP in the pod, the runner dials out

Candidate A. Sketch: [sketch/](sketch/). Read in this order: `client_protocol.py` (what a client speaks), `live_domain.py` (who owns what), `live_contracts.py` (the runner contract), `runner_live.py` and `agent_driver.py` (the pod), `live_api.py` and `schema_live.sql` (the control plane). `stub_acp.py`, `copilot_acp/index.ts` and `local_client.py` fill in the edges.

## Problem

A person who starts an AIDLC task with a cloud agent should drive it the way they drive Claude Code or Codex on a laptop. Text and thinking stream as produced. Tool calls show input, progress, result and diffs. Permission prompts block the agent until answered. Interrupt is immediate. A message can join the running turn or queue behind it. Mode and model switch mid-session. Closing the laptop and coming back restores the session, including a prompt still waiting. Several people watch, one drives. Batch runs keep working on the same path, and every turn still lands as a commit on `aidlc/<task_id>`.

The built system is turn-by-turn on purpose, and its constraints shape the answer:

- Nothing can open a connection into a sandbox except the OpenSandbox server, and only the reconciler and dispatch-attach reach that. execd is unauthenticated on the pod IP, and the server proxy does not check the key in our single-tenant deploy (measured). Any new path into the pod widens the one barrier that holds.
- The runner already dials out: a long poll to ingest (:8081) that doubles as heartbeat, batched event POSTs, report PUTs. Sandboxes reach ingest today.
- `decide` and `directive_for` are pure and crash-simulated. Every table has one writer. Turns run one at a time and each ends in a TurnReport that becomes a commit.
- One CLI process per turn, stdin closed, every prompt bypassed. That is the seam that must change.
- ACP v1 covers streaming, tools, diffs, permissions, cancel, modes and models well. It has no replay, no multi-client, no standard steering, and Copilot's `--acp` auto-approves (#4537).

## Usage (caller's view)

### The web app

The app backend mints a ticket for the person (tenant token plus the verified actor), and the browser opens one socket per task.

```js
const { url, ticket } = await api.post(`/v1/tasks/${id}/live`, { client_id })     // 201, single use, 60 s
const ws = new WebSocket(url, "aidlc.session.v1")
ws.onopen = () => {
  ws.send(JSON.stringify({ type: "auth", ticket }))
  ws.send(JSON.stringify({ type: "subscribe", after: transcript.cursor, client_id }))  // null = full history
}
ws.onmessage = (m) => transcript.apply(JSON.parse(m.data))
// snapshot -> event* -> synced, then event | delta | state | control | receipt, forever

const cmd = (c) => ws.send(JSON.stringify({ type: "command", id: ulid(), cmd: c }))
cmd({ kind: "send", text, dispatch: snapshot.running_turn ? "steer" : "queue" })
cmd({ kind: "answer", request_id, decision: "allow_always" })    // or "allow_once", or "deny" + reason
cmd({ kind: "interrupt" })                                        // Esc
cmd({ kind: "configure", mode: "plan" })                          // Shift-Tab; model: "..." where caps allow
cmd({ kind: "take_control" })                                     // a watcher becomes the driver
```

What a client sees for one turn with a prompt (durable frames carry an `id`, deltas do not):

```
event  user.message     {source: "turn", turn_no: 3, text: "Add refunds"}
event  turn.started
delta  m:01J..  text  offset 0    "I'll add a refunds module"
event  agent.text       {stream: "m:01J..", offset: 0, text: "I'll add a refunds module and"}
event  agent.tool_call  {tool_call_id: "tc1", kind: "edit", status: "awaiting_answer", content: [diff]}
event  request.opened   {request_id: "r-1-4", kind: "permission", options: [allow_once, allow_always, reject_once]}
receipt                 {id: "01K..", ok: true}                       <- the person answered
event  request.resolved {request_id: "r-1-4", outcome: "allowed", by: "person", actor: "alice"}
event  agent.tool_call  {tool_call_id: "tc1", status: "completed"}
event  turn.finished    {status: "succeeded"}
state                   {state: "idle", turns: [... published_sha ...]}
```

Backends that do not want a socket use the same model over HTTP: `POST /v1/tasks/{id}/commands {id, cmd}` answers a `Receipt`, and `GET /v1/tasks/{id}/events` stays the SSE feed of the durable lane. `POST /v1/tasks/{id}/turns` is removed. Its two forms are `send` with `queue` and with `interrupt`.

### A local client

```bash
aidlc login                         # OIDC device flow; on kind: --token .local/demo-token --actor alice
aidlc attach 01jbx...               # terminal UI: streams, prompts, Esc interrupts, Shift-Tab cycles mode
aidlc attach 01jbx... --watch       # watcher; never takes the lease
```

Zed, or any ACP client, spawns the bridge as a custom agent. The bridge is an ACP agent toward the editor and a session-protocol client toward dispatch-api:

```json
{ "agent_servers": { "AIDLC orders": { "command": "aidlc", "args": ["acp", "01jbx..."] } } }
```

`session/load` replays our durable log as `session/update`s, which gives the editor the replay ACP v1 lacks.

### Batch

Unchanged for the caller: `POST /v1/runs` without `interactive`, watch `state` until `succeeded`, read `result.head_sha`. Underneath, batch is the same live session with mode `auto` and nobody connected. No request ever leaves the pod.

### The runner's loop

```python
link = Link(INGEST_URL, task, attempt, grant)                 # one outbound WS, grant on the upgrade
await link.connect(Hello(next_seq=0, current=0, ready=True, signed_in=...))
driver = AcpDriver(DIALECTS[kind], ctx, on_update=streams.feed, on_request=broker.on_request)
await driver.start(first_settings)                            # one agent process for the whole attempt
async for dset in link.directive_sets():                      # the whole desired state, pushed on change
    if (code := await session.apply(dset)) is not None:       # settings, answers, steers, interrupt, run, close
        return code
```

## Shape

### Three hops, three protocols

```mermaid
flowchart LR
  web["AIDLC web app"] -- "WS aidlc.session.v1 (ticket)<br/>or SSE + POST /commands" --> api["dispatch-api<br/>public :8080 | ingest :8081"]
  cli["aidlc attach / aidlc acp<br/>(Zed spawns it)"] -- "WS aidlc.session.v1 (token)" --> api
  api <--> pg[("Postgres<br/>event log, rows, NOTIFY")]
  run["runner (Python)"] -- "WS link, dialed out (grant)<br/>+ GET input, PUT reports" --> api
  run -- "ACP v1 over stdio" --> agent["agent process<br/>claude-agent-acp | codex-acp | copilot shim | kiro acp | stub_acp"]
  browser["browser terminal"] -- "WS + ticket (unchanged)" --> att["dispatch-attach"]
  att -- "PTY via OpenSandbox proxy" --> os["OpenSandbox"] --> run
```

| Hop | Protocol | Transport and auth | Why |
|---|---|---|---|
| client to control plane | ours, `aidlc.session.v1`: 4 client frames, 9 server frames, 6 commands (`client_protocol.py`) | WS per task on :8080. Browser: single-use ticket as first frame. Non-browser: bearer on upgrade. SSE and `POST /commands` carry the same frames | Replay, fan-out, the driver lease and owner rules live here, and ACP v1 has none of them |
| control plane to runner | the link: `Hello`, `State`, `Events`, `Delta` up; `Directives`, `Ack` down (`live_contracts.py`) | WS the runner dials to ingest :8081, grant on the upgrade, attempt-live check on upgrade and every 10 s | No new network edge. Push makes commands low-latency, and one duplex socket carries both lanes |
| runner to agent | ACP v1, pinned `protocolVersion: 1` | JSON-RPC over the child's stdio | One normalizer for five agents. ACP's turn model (prompt spans the turn) is our turn boundary |

ACP stops at the pod. The runner normalizes it into our canonical events, so a vendor adapter upgrade or an ACP v2 move changes one module, and clients never see vendor `_meta`.

### The domain

The task is still the session, and a turn is still one instruction that ends in one commit. New things get one owner each (`live_domain.py`):

| Thing | Where | Only writer | Notes |
|---|---|---|---|
| Queued message | `turn` row | API | Unchanged. A turn not yet handed out is the queue, across vendors and attempts. No agent-side queueing is used |
| Interrupt | `turn.interrupt_requested_at` | API | Bare interrupt now exists. The session survives it, and the queue behind it runs next |
| Steer | `steer` row; `delivered_at` | API; ingest | Targets the turn running when accepted. Joins that turn's commit. Missed if the turn ends first (derived) |
| Pending request | `permission_request` | ingest | Projected from `request.opened`/`request.resolved` in the same transaction as the event rows |
| Answer | `permission_answer`, PK = request | API | First answer wins. The runner decides the outcome; the row is the person's intent |
| Settings | `task.settings`, `settings_rev`; `attempt.settings_applied_rev` | API; ingest | Desired versus applied. A new attempt re-applies the desired rev from scratch |
| Driver | `driver_lease`, per person | API | 30 s, renewed by any live socket of the holder and by each command |
| Command receipt | `live_command` | API | Idempotency for every command, accepted or denied, and the audit trail |

Two pure functions carry the new rules, beside the existing ones:

- `directives_for(view, current, now) -> (DirectiveSet, Handout | None)` replaces `directive_for`. It returns the attempt's whole desired state, in apply order: settings, answers, steers, interrupt, run, close. Each item has an identity (rev, answer_id, steer_id, turn_no), so a resent set is a no-op, and a reconnect needs no catch-up protocol. The empty set is today's `Wait`. Its turn logic is today's, item for item.
- `plan_command(ctx, actor, cmd, now) -> (effects, denied)` says what a person's command does, the way `decide` says what the reconciler does. The store applies the effects in the transaction that inserts the receipt.

`decide` gains no rule. Its idle clock reads `controller_until`, which now counts the driver lease next to the terminal lease. Close, deadlines, retries and publishing are untouched, per single-source-of-truth: live features project from rows, they do not run a second lifecycle.

### Two lanes: a durable log and deltas

- **Durable lane.** The existing `event` table, keyed `(task, attempt, seq)`, `id` as the cursor. Coarse events flush at once (`request.*`, `turn.*`, `user.message`). Text goes in as `agent.text` chunks coalesced to 250 ms. Tool calls are whole-entity upserts on each status change, per the t3code pattern, so the latest row per `tool_call_id` is the truth.
- **Delta lane.** Ephemeral `Delta` frames, coalesced to 50 ms in the runner, never stored. They cross replicas inline in a `pg_notify('task_live', ...)` payload (at most 4 KB of text per frame). On one replica the Hub delivers in process.
- **One coordinate system.** Text in both lanes is addressed by `(stream, offset)` in redacted characters. A client merges a delta and a later durable chunk for the same offsets without doubling. A reconnecting client replays durable chunks and picks up live deltas, and the gap closes within 250 ms. This is separate-before-serializing-shared-state: the lanes never merge on the server, only at the reader.
- **Redaction holds across chunks.** `StreamRedactor` keeps back only the tail that could still grow into a known secret or a Claude token shape, which is usually nothing. Offsets count after redaction, so both lanes agree.

Estimated latencies on kind, not measured: first token about 60 to 80 ms behind the agent (50 ms window plus one WS hop and a NOTIFY). A prompt about 10 to 20 ms (urgent flush, one transaction, one NOTIFY). Interrupt about 20 to 50 ms to `session/cancel`. Today's follow-up measures 0.34 s through the long poll.

### Permission prompts and questions

- The agent calls `session/request_permission`, or `elicitation/create` for a question. `PermissionBroker` applies the mode first. In `auto` it allows at once, choosing `allow_always` when offered, so batch never asks. In `ask`, `edits` and `plan`, reads, searches and thinking pass, and the rest asks a person.
- Asking emits `request.opened` with its options (the agent's own option ids, verbatim) and a deadline, then parks on a Future. Only the runner holds the Future. Only the API writes the answer.
- An answer arrives as an `Answer` directive. The runner resolves once per request id and emits `request.resolved` with `by` (person, policy, timeout, turn_end), the actor and the receipt id. That event, the `permission_answer` row and the `live_command` row make every answer attributable.
- The deadline is `permission_timeout_s`, or the turn's soft deadline when unset. On expiry the runner denies and says so. A mode switch re-runs the policy over open requests, so switching to `auto` releases them.
- Deny with a reason picks the agent's `reject_once` option. ACP v1 carries no reason, so where `caps.deny_reason` is `steer` the runner steers "X was denied: reason" into the turn. Kiro gets the denial without the reason, and its caps say so.

### Driver, watchers, and the terminal lease

- Everyone who may READ a task may subscribe. Watching is free and multi-client by construction: the log is the fan-out.
- Every command but release checks `driver_lease`. A free or expired lease goes to the sender. The holder renews it. Another person gets `not_driver` (409). `take_control` needs TAKEOVER and moves it, and the old holder's sockets get a `control` frame.
- The lease is per person, not per socket. A person's laptop tab, phone and `aidlc attach` share it, so moving devices needs no takeover. Two of their tabs sending at once is harmless, because commands serialize under the task row lock and are idempotent by id.
- **Mapping onto the terminal lease.** `terminal_lease` stays per PTY connection, written by attach. Control of the terminal follows the driver. Attach allows terminal control only when the driver lease is free or held by the same person (`terminal_control_allowed`). When the driver changes hands, attach hears `driver_lease` and evicts the old holder's terminal controller with 4410. Viewers are untouched. attach writes nothing new, so each table keeps one writer.
- On a subscription task, ANSWER, CONFIGURE and DRIVE are owner-only, like FOLLOW_UP and INTERRUPT today. Watching stays tenant-wide, as the SSE stream already is.

### Vendors

ACP is the one protocol at the runner-to-agent hop. Where a vendor's ACP falls short, the fix sits in that vendor's `Dialect` or in an ACP agent we ship. Gaps every vendor shares (replay, multi-client, queueing, driver, auth) sit in the control plane.

| Agent | In the pod | Node | Gaps against ACP v1 and the UX | What fills them |
|---|---|---|---|---|
| stub | `stub_acp` (ours) | no | none | Markers `[stub:ask]`, `[stub:question]` and `[stub:slow]` produce a prompt, a question, a long stream to interrupt. Steers are echoed into the file it writes |
| claude_code | `claude-agent-acp` 0.95.x, `CLAUDE_AGENT_ACP_PROTOCOL=v1` | yes | Steering is an extension (v1 only). No deny reason. It offers a consumer login method | `_session/steering`. Reason sent as a steer. `claude-ai-login` hidden. The pinned `claude` binary passed through `_meta.claudeCode.options` |
| codex | `codex-acp` 2.2.x over `codex app-server` | yes | Mode is a non-standard config category. Mode semantics unverified. It bundles codex ^0.160 while the image pins 0.164 | The dialect maps modes; a contract test pins them. Queueing is ours. Version skew is open question 5 |
| copilot | `aidlc-copilot-acp` (ours, ~400 lines TS) over `@github/copilot-sdk` | yes | Native `--acp` auto-approves (#4537), has no steering (#5198), no model option (#4880), no usage (#4233) | The SDK has `onPermissionRequest`, `send({mode:"immediate"})`, `setModel()`, usage events. No diffs in tool content; the commit has them. No `plan` mode |
| kiro | `kiro-cli acp` (V3) | no | Never run against a real account. Mode ids unknown. No questions, no usage | Caps are conservative (`ask`, `auto`). `experimental` stays. The runner reads mode ids from `session/new` |

Each pinned build's capabilities are a static `LIVE_CAPS[kind]`. The API refuses a steer or a model switch without a runner round trip. The runner checks the agent's `initialize` answer against them and reports a mismatch as `runner.error`, so nothing claims a feature the adapter lacks. A test pins `set(LIVE_CAPS) == set(DIALECTS) == set(AgentKind)` and each dialect's modes against its caps.

**What the image pays.** Node 22 is already in the image for the CLIs. New: `claude-agent-acp` with the Agent SDK, `codex-acp` with its bundled codex, the Copilot SDK and our shim. An estimated 150 to 250 MB, not measured. Boot cost moves from every turn to once per attempt, so follow-ups get faster.

### Durability and reconnect

| Failure | Event log | Pending request | Queue, steers, settings | Commit |
|---|---|---|---|---|
| Client disconnects | Intact. The client resumes at its cursor: snapshot, replay, `synced` | Still parked in the runner. The snapshot lists it | Rows, unaffected | Unaffected |
| Control plane restarts | The runner keeps up to 20k unacked events and resends them (ingest dedupes on seq). Deltas during the gap are lost; durable chunks cover them | Still parked. An answer committed before the restart is projected again after reconnect | Rows; the next DirectiveSet is the full truth | Report PUTs retry as today |
| Agent process dies | `runner.error` | Resolved `turn_end` | Re-applied after `restart()` | The turn reports `agent_failed`. `session/load` resumes the ACP session where `caps.reload` |
| Runner or sandbox lost | Everything acked stays. The unacked tail is lost | `expired`, derived from "attempt has an outcome". Nobody writes it. The UI shows it as such | Queue runs in attempt n+1. An undelivered steer for the re-run turn is delivered to the re-run. Settings re-applied (applied rev starts at -1) | The last published commit. The running turn re-runs from the head, as today |

A live session on a lost sandbox starts its agent cold, as a retried attempt does today: a new ACP session, history briefs on the first turn, the same published head. The person keeps the whole conversation in the log and sees the attempt number change. "Allow always" grants die with the agent session.

### Pod UI link versus in-app

In-app only, plus local clients on the same protocol. No pod-served UI for the session, and no "both".

- A pod UI would need a browser-reachable path into the sandbox: the ingress gateway with `secureAccess` signed links. Those are bearer capabilities, not bound to a person, not revocable except by rotating a cluster-wide key, with no lifetime cap from OpenSandbox. Owner-only rules, the driver lease and the audit would all have to be rebuilt inside the untrusted pod, next to an agent that can rewrite them.
- A pod UI is a second driver. Two writers to the agent's stdin is the fight the lease exists to prevent.
- The vendor TUI in the terminal is not the session either. A person who runs `claude` there starts a second agent with its own state, as they can today.
- The link the app hands out is a deep link to its own session page, plus the `aidlc attach <task>` line for a laptop. That gives the "open it anywhere" feel without a server in the pod.
- If a pod-served preview is wanted later (a dev server), it goes through dispatch-attach's ticketed relay to execd `/proxy/<port>`, never a direct ingress link.

### Security

- **No new edge.** The runner dials ingest :8081, which every pool's NetworkPolicy already allows. Browsers and local clients reach only dispatch-api :8080. dispatch-api still holds no OpenSandbox key, and nothing reaches execd that did not before.
- **Every ingress is authorized per task and per actor.** The link checks the grant, then that the attempt is the live one, on upgrade and every 10 s (4410 for a zombie). A client socket runs `authorize(READ)` at connect, and every command runs `authorize` for its acts, then the driver lease, then `plan_command`.
- **Attribution.** Every command leaves a `live_command` row with actor, client id and receipt. Every answer also leaves a `permission_answer` row and a `request.resolved` event that names the actor.
- **Redaction.** Deltas, chunks and tool content all pass the redactor before framing, across chunk boundaries.
- **Question answers.** These are typed by a person and go to the agent unredacted (open question 6).

### Interface depth

- **Client.** A client learns one socket, one cursor, six commands and one merge rule. Behind that surface sit replay with snapshot fallback, cross-replica fan-out, idempotent receipts, the lease, owner rules, vendor differences, redaction and policy.
- **Runner.** It learns one pushed `DirectiveSet` instead of a poll loop, an events POST and per-directive ack rules.
- **AgentDriver.** It has seven methods and one implementation. Vendors differ by a `Dialect` record, not by a class hierarchy. That is the one place that knows a vendor's quirks.
- **Red-flag screen.** WS and `POST /commands` both call `LiveService.submit`, and SSE and WS share `sse_frames`, so neither pair is two ways to do one task. `LIVE_CAPS`, `DIALECTS` and `AgentKind` are pinned equal by a test, so they cannot drift as a hand-synced list. Every new row has one writer.

### What the diff touches

- `contracts.py`: the link frames, `DirectiveSet`, canonical event payloads, `LIVE_CAPS`, and `RunnerInput.live`.
- `dispatch/domain.py`: `directives_for`, `plan_command`, `ingest_effects`, `request_fate`, the three new acts, `TaskSpec.live`.
- `dispatch/live.py` (new) and Hub channels `task_live` and `driver_lease`. `dispatch/api.py` loses `/turns`, `/inbox` and `POST /events`. `dispatch/attach.py` reads `driver_lease`.
- `runner/`: `link.py`, `agent.py`, `dialects.py` and `stub_acp.py` are new. `driver.py` and the `CliAdapter` classes go; `signals.py` stays.
- `db/schema.sql`: five tables, four columns. The agent image gains three Node packages. `src/aidlc/client/` adds the `aidlc` CLI.

### Verifiable on kind, with the stub and no keys

| Guarantee | Check |
|---|---|
| Streaming | e2e `live_stream`: the first `delta` arrives before `turn.finished`; concatenated deltas equal the durable `agent.text` per stream |
| Prompt survives reconnect | e2e `live_permission`: `[stub:ask]`, close the socket, reconnect with the cursor, the snapshot lists the request, answer `allow_once`, the file is written, `request.resolved` names the actor. A second answer gets `already_answered` |
| Interrupt | e2e `live_interrupt`: `[stub:slow]`, interrupt, `turn.finished interrupted` within 2 s, the next `send` runs in the same ACP session (same `agent_session_ref`) |
| Steer and settings | e2e `live_steer`: the steered text is in the turn's commit. `live_settings`: `configure plan` gives `session.settings applied` and no file change |
| One driver | e2e `live_driver`: a second person's command gets `not_driver`. After `take_control`, the first gets a `control` frame and their terminal controller closes 4410. On a subscription task the second person gets `not_owner` |
| Control-plane restart | e2e `live_cp_restart`: restart dispatch-api while a request is pending, answer after, the turn completes, and no `(task, attempt, seq)` duplicates exist |
| Sandbox loss | e2e `live_lost`: delete the sandbox while a request is pending. The snapshot shows it `expired`, attempt 2 re-runs the turn, and a pending steer reaches the re-run |
| Batch on the same path | e2e `fanout` with `[stub:ask]` in batch: succeeds, no `permission_request` rows |
| Timeout | e2e `live_timeout`: `permission_timeout_s=30`, nobody answers, resolved `by: timeout` |
| Pure rules | `test_domain_sim.py` adds answers, steers, settings and lease changes to the crash histories. `ingest_effects` replays are no-ops. A unit test splits a secret across two deltas through `StreamRedactor` |
| No new reach | `check-isolation.sh` adds: a sandbox cannot reach dispatch-api :8080, only :8081 |

## Synthesis decision

Filled in by arena.

## Tradeoffs accepted

- We accept a Node runtime and an estimated 150 to 250 MB more image, in exchange for one protocol at the agent hop and one normalizer.
- We accept owning a Copilot ACP shim, in exchange for permission prompts that gate, which Copilot's own ACP server does not do today.
- We accept that up to 250 ms of text is not yet durable, in exchange for about four rows a second per streaming block instead of a row per token. A reconnect closes that gap within 250 ms. A runner crash loses it for good.
- We accept deltas riding Postgres NOTIFY (a 7 KB payload cap, Postgres on the hot path), in exchange for no sticky routing and no new broker.
- We accept that waiting on a person counts against `turn_timeout_s`, in exchange for leaving `decide`'s deadline rule untouched.
- We accept that "allow always" lasts one agent session and that a lost sandbox expires open prompts, in exchange for sandboxes that still hold nothing worth saving.
- We accept a per-person driver lease, so two tabs of one person can both send, in exchange for moving between devices without a takeover.
- We accept removing `POST /turns`, a change to the app's follow-up call, in exchange for one command path.
- We accept nearest-match mode mappings for Codex and Kiro until contract tests pin them, and say so in their caps.

## Alternatives considered

- **Keep the long poll and add a streaming events upload.** The surface is smaller for the runner, but commands queue behind a parked poll, and each answer needs a re-poll. It also keeps two half-duplex channels whose ordering the runner must reconcile. It lost on latency and on hidden complexity.
- **Native protocols per vendor in the runner** (Claude Agent SDK host, Codex app-server, Copilot SDK, Kiro ACP). This is richer: rewind, hooks, aggregated diffs. It also means four client implementations, three of them in Node hosts we write, with vendor quirks spread across them. ACP buys one client and one normalizer, at the cost of features we do not need for this UX.
- **Persist every delta as an event row.** Replay is trivial, but it writes 10 to 50 rows a second per session and makes Postgres the token pipe. The offset-addressed two-lane scheme gives the same replay correctness at about four rows a second.
- **Commands as a generic outbox the runner consumes and acks** (t3code's effect worker). It works, but it adds a second delivery idiom beside the system's own: directives as a pure projection of owned rows. The projection makes redelivery free and keeps the crash simulator meaningful.
- **A separate `dispatch-live` Deployment for sockets.** It isolates socket load, but adds a process and a second place that projects directives. Deferred until load says otherwise.

## Open questions and risks

1. Should time spent waiting on a person pause `turn_timeout_s`? Today a laptop closed overnight times the turn out.
2. Should terminal control follow the driver, with eviction on takeover, as proposed? Or should the two leases stay independent for gateway tasks?
3. Does the Copilot SDK's runtime honour the same `COPILOT_PROVIDER_*` BYOK env as the CLI? Copilot's live path depends on it, and a keyless e2e must prove it first.
4. Can `claude-agent-acp` run the image's pinned `claude` binary instead of its bundled one? When do we move from ACP v1 to v2, which only the Claude adapter speaks today?
5. `codex-acp` bundles codex ^0.160 while the image pins 0.164. Do we ship two codex binaries, or follow codex-acp's pin?
6. Question answers go to the agent and into `permission_answer.answer` unredacted. Should we store them at all, or only their shape?
7. At what session count does NOTIFY for deltas need a dedicated fan-out? Multi-replica dispatch-api is untested on kind.
8. Local clients need a real user credential. That is the same open OIDC question as SUBSCRIPTIONS.md question 1.
9. Should an "allow always" answer carry into a retried attempt? Matching it to the new agent's requests is vendor-specific.

## Next implementation step

Build `stub_acp` and `AcpDriver` against it, swap the long poll and events POST for the link with `directives_for` pushing whole sets, and make the e2e `live_stream` and `live_permission` scenarios pass on kind.
