# Candidate C: the pod hosts the live session, reached through attach

Direction: a session server in the pod, reached only through dispatch-attach and execd's `/proxy/<port>`. No new NetworkPolicy edge. The control plane keeps durable intent, checkpoints and coarse events. The live log lives in the pod and dies with it.

Sketch: [sketch/](sketch/). Read in this order: `contracts_live.py`, `wire.py`, `domain.py`, `schema.sql`, `runner/session_server.py`, `runner/agent.py`, `runner/daemon.py`, `dispatch/attach.py`, `dispatch/api.py`, `client/live_client.ts`. Everything imports (`uv run python -c "import sketch..."` from this folder).

## Problem

A person drives a cloud agent the way they drive Claude Code on a laptop: tokens and tool calls stream, the agent stops and asks, the person answers, interrupts, steers and switches mode. They close the laptop and come back to the same session, prompt still pending. Others watch. Batch fan-out keeps running on the same path, and every turn still lands as a commit on `aidlc/<task_id>`.

The built system makes this non-obvious in four ways:

- **Nothing reaches into a sandbox** except the reconciler and dispatch-attach, through the OpenSandbox server. The server proxy does not check the API key in our single-tenant deploy (measured), and execd is unauthenticated. So the list of processes that can reach the OpenSandbox server Service *is* the security boundary. A design must not lengthen that list, and must not lean on the key.
- **The agent shares the pod with whatever we run there.** Same uid, same loopback. Any in-pod listener is reachable from the agent's own tool calls.
- **Today's runner is turn-by-turn.** One CLI per turn, stdin closed, prompts off, events batched every 0.5 s through Postgres and clipped at 2000 characters.
- **The single writers, `decide`, idempotent reports and the controller lease are load-bearing.** Live interaction must fit inside them, not beside them.

## Usage (caller's view)

### The web app

The app backend mints a ticket, as it does for terminals today. The browser opens the socket.

```python
t = await dispatch.post(f"/v1/tasks/{tid}/session", headers={"X-Actor": user.id}, json={"role": "drive"})
return {"ws": t["url"], "ticket": t["ticket"]}          # wss://attach/v1/session, single use, 60 s
```

```ts
import { LiveSession } from "@aidlc/live-client";
const live = await LiveSession.open(api, taskId, "drive");     // auth, hello{epoch, after_seq}, catch-up, synced
live.on("item", render);                                        // whole-item upserts, rendered by id
await live.answer(approval.id, "allow_once");                   // socket: the waiting turn resumes
await live.send("use the existing Money type", "steer");        // socket: into the running turn
await live.send("then add a changelog entry", "queue");         // HTTP: POST /turns, the next turn
await live.interrupt();                                         // socket: session/cancel in the pod
await live.setMode("plan");                                     // HTTP: PUT /config, Configure in ~0.3 s
```

On the wire:

```
→ {"type":"auth","ticket":"tk_…"}
← {"type":"welcome","protocol":1,"epoch":"t-01j9…-a1.k3f","role":"drive","actor":"u-17","high_water":412}
→ {"type":"hello","epoch":"t-01j9…-a1.k3f","after_seq":398}
← {"type":"event","seq":405,"item":{"kind":"approval","id":"perm-7","status":"pending","title":"Run pytest -q",…}}
← {"type":"event","seq":412,"item":{"kind":"agent_message","id":"msg-31","text":"The failing test is…","done":false}}
← {"type":"synced","seq":412}
→ {"type":"answer","command_id":"c-81f2a9d0","request_id":"perm-7","decision":"allow_once"}
← {"type":"ack","command_id":"c-81f2a9d0","ok":true}
```

Watchers ask for `"role": "watch"`. A second driver asks with `"takeover": true` and evicts the first (close 4410). The task list needs no socket: `GET /v1/tasks/{id}` and SSE carry `needs: "approval"` and the approval rows, derived from coarse events.

The pod link, when the app wants to hand one out:

```python
link = await dispatch.post(f"/v1/tasks/{tid}/session/link", headers={"X-Actor": user.id}, json={"role": "watch"})
# {"url": "https://live.<domain>/s/<task>/ui/index.html#t=<ticket>", "expires_in_s": 120}
```

### A local client

```
$ aidlc login
$ aidlc live 01j9…                 # terminal UI: y/a/n answers, Ctrl-C interrupts
$ aidlc live 01j9… --acp           # an ACP agent over stdio, for Zed, JetBrains or Neovim
```

```json
{"agent_servers": {"aidlc": {"command": "aidlc", "args": ["live", "--acp", "01j9…"]}}}
```

The CLI takes the same ticket from dispatch-api and the same socket from attach. Its ACP bridge translates our items to `session/update`, pending approvals to `session/request_permission`, `session/cancel` to an interrupt and `session/prompt` to a turn or a steer (`client/aidlc_live.py`).

### The runner's loop

```python
server = SessionServer(SessionView(epoch), broker, commands=session, check=relay_token_check(grant, verify_pem))
await server.start()                                   # 127.0.0.1:47321, before any agent exists
inp = await ingest.get_input(); await session.clone(inp)
while True:
    match await ingest.poll(current, ready=True, config=session.applied_rev, signed_in=...):
        case RunTurn() as t:   session.start(t)            # agent.prompt(); deltas stream to the view
        case Interrupt(n):     session.interrupt(n, by="directive")
        case Configure(cfg):   await session.configure(cfg)
        case Close(reason):    return await session.final(...)   # agent.close(); server.close(4000)
        case Wait():           pass
# meanwhile the server calls session.interrupt / session.steer / broker.resolve for the live driver
```

## Shape

```mermaid
flowchart LR
  app["browser / app"] -- "HTTP: turns, config, tickets" --> api["dispatch-api"]
  app -- "WS session protocol + ticket" --> att["dispatch-attach<br/>(relay-signing key)"]
  link["pod UI tab<br/>(own origin)"] -- "same WS" --> att
  cli["aidlc live / Zed via --acp"] -- "same WS" --> att
  att -- "WS, unchanged frames<br/>+ RelayAuth token" --> os["OpenSandbox server proxy"]
  os -- "execd :44772 /proxy/47321" --> srv
  subgraph pod["sandbox pod"]
    srv["runner = session host<br/>127.0.0.1:47321"] -- "ACP v1, stdio" --> ag["agent"]
  end
  srv -- "long poll, coarse events, reports (grant)" --> api
  api --> pg[("Postgres")]
  att --> pg
```

### One rule decides where every piece lives

Anything that must outlive the pod goes through dispatch-api into Postgres. Anything that only makes sense while this pod lives goes over the live channel.

| Thing | Lives in | Only writer | Fate when the pod dies |
|---|---|---|---|
| Turn (new message, queued message) | `turn` row | API | kept; runs in attempt n+1 |
| Session config (mode, model) | `config_change`, insert-only | API | kept; `Configure` re-handed to n+1 |
| Checkpoint | TurnReport, FinalReport, commit | ingest, publisher | kept |
| Coarse events (final messages, tool results, approvals, steers, config) | `event` | ingest | kept |
| Driver lease | `control_lease` (channel `session`) | attach | released by attach on socket close |
| Answer audit | `control_audit` | attach | kept |
| Pending permission request | runner memory, inside the turn | runner (`PermissionBroker`) | gone; derived `expired` |
| Steer | sent to the running turn | runner | text kept as a coarse event; not replayed on retry |
| Live log (deltas, thoughts, tool output) | runner memory (`SessionView`) | runner | gone |

The pending request is the design's central bet. It cannot outlive the agent process that waits on it, so its liveness is stored nowhere else. The read side derives `expired` from "requested, never resolved, and the attempt has an outcome" (`domain.approval_view`). No process has to remember to expire anything, per derive-instead-of-sync.

### Protocol at each hop

| Hop | Protocol | Why |
|---|---|---|
| Client to attach | Session protocol v1, JSON over WebSocket. First frame `auth{ticket}` | The terminal's ticket pattern, unchanged |
| Attach to runner | The same frames. First frame `relay_auth{token}`. Through the server proxy and execd `/proxy/47321` | No new edge. Attach parses only `type` and the audited fields, so new item kinds need no attach change |
| Runner to agent | ACP v1 over stdio for all five agents | One client, one normalizer. Vendor dialects live in one table |
| Runner to control plane | Today's pull protocol: long poll (plus `config=<rev>` and a `Configure` answer), coarse events, reports | Batch, heartbeat and crash detection unchanged |
| App to dispatch-api | Today's HTTP and SSE, plus `session`, `session/link`, `config` | Durable intent stays on the API |

ACP stops at the pod. Clients never speak ACP to us, except through the local bridge, which is a translation on the user's machine. The v1 remote transport is a draft with no replay and no multi-client, and our session server already has both.

The session protocol (`wire.py`) has five client frames (`hello`, `answer`, `interrupt`, `steer`, `ping`) and five server frames (`welcome`, `event`, `synced`, `ack`, `bye`). Every `event` is a whole-item upsert: turn, user message, agent message, thought, tool call with diffs, approval, question, plan, and one `session` item (mode, model, running turn, driver, watchers, caps). Commands carry a client `command_id`. A repeat gets the first `ack`.

### The live log is a projection with a seq per item

`SessionView` keeps the latest version of each item and stamps it with a global seq. A client that has seen `after_seq` needs exactly the items whose latest version is newer, in seq order (`SessionView.since`). Catch-up is exact for any cursor and bounded by the number of items in the attempt. There is no ring buffer, no floor and no "too far behind" path. A cursor from another attempt (`epoch` mismatch) starts from zero.

Token chunks accumulate into their item. A 50 ms ticker publishes dirty items, so a burst of chunks costs one frame per item per tick. A slow consumer's queue overflows at 2000 frames, gets close 4429, and resumes by cursor without loss.

**Redaction with a horizon.** Every item passes the runner's `Redactor`, deltas included. Redacting chunk by chunk would let a secret split across chunks leave in halves. So the runner redacts the whole accumulated text and holds back its last `horizon` characters until the item is done (`stable_prefix`). The horizon is longer than any learned value, so any secret that starts before the cut ends inside text already redacted. A property test pins it for arbitrary chunkings.

Coarse events still go to ingest when an item finishes: the whole message text (clip raised to 20 000), tool status with diff stats, `approval.requested` and `approval.resolved` (with `by`), `user.steer`, `session.config`. Each carries the item's id, so a client merging SSE with the live stream dedupes by id. No delta is ever a Postgres row.

### The live channel and its auth

The relay path is `attach → /v1/sandboxes/{id}/proxy/44772/proxy/47321/session`. The port is a constant on both sides and never comes from a request, because execd proxies any loopback port, including the agent's own dev servers.

The session server binds 127.0.0.1 only, and NetworkPolicy admits only 44772 anyway, so the pod IP never exposes it. Its one credential check is a **relay token**: an Ed25519-signed `RelayToken{task, attempt, sandbox, actor, role, epoch, nonce, exp}`. Attach signs it with a new `relay-signing` key that only attach holds. The runner verifies it with the public key, mounted into every Pool from a ConfigMap like `broker-ca`. A token lives 30 s, is single use, and must name this pod's own sandbox id. That gives four properties:

- The agent's tool calls can open the loopback port but cannot mint a token, so they cannot answer their own prompts or watch.
- A token cannot be replayed into another pod through the unauthenticated proxy.
- Anything in `opensandbox-system` that reaches execd reaches a server that refuses it.
- The runner holds only a public key. Reading its memory gains nothing, and it sets `PR_SET_DUMPABLE(0)` anyway.

Authorization stays where it is. dispatch-api runs `authorize` before it mints a ticket. Attach runs it again at redeem, takes the lease, and signs the token with the verified actor and role. The runner trusts the token's actor for attribution and its role for a second wall: a watcher's command gets `ack(not_driver)`, after attach already dropped it.

### Domain: what changes in `decide` and `directive_for`

Nothing new enters `decide`. Approvals, steers and live interrupts happen inside a turn. Config is a projection. There is no new phase. The changes:

- `AgentSpec.mode` (`auto`, `ask`, `plan`) is config rev 0. `TaskSpec` refuses a batch task in any mode but `auto`, an `approval_timeout_s` above `turn_timeout_s`, and a mode the agent lacks. A batch task can never raise a prompt nobody answers.
- `config_change` rows (API, insert-only) fold into `SessionConfig` by `current_config`.
- `directive_for(..., config, applied_rev)` answers `Configure(config)` whenever the runner's reported rev is behind. A running turn is checked after Interrupt and the re-hand. Between turns, the check comes before the next `RunTurn`, so a turn starts in the right mode. `Configure` carries the whole config, so it is idempotent, re-handed until acknowledged by the next poll, and a fresh attempt converges from rev 0.
- `Act.DRIVE`, `Act.WATCH`, `Act.CONFIGURE`. On a subscription, DRIVE and CONFIGURE are the owner's, and WATCH is the tenant's, like READ, because the stream is redacted in the pod like every event.
- `driver_denied(leases, actor)`: while a live session lease is held, only its holder adds turns, resumes or configures over HTTP, the app included. Without a live lease, today's rules hold.
- `last_activity` reads `control_until(leases)`: a live driver is activity, a watcher is not.
- `approval_deadline` = the earlier of `approval_timeout_s` and the turn's soft deadline. On it the runner denies, by `policy:timeout`.

The daemon keeps its gates. One turn at a time. `RunTurn` is ignored while a turn runs. Close waits between turns. "Send while a turn runs" is either a steer into the running turn or a queued turn row, so the turn table is the message queue for every vendor. ACP standardizes neither steering nor queueing, and this design never needs the vendor to queue.

Interrupt is now bare: the live `interrupt{turn_no}` frame cancels the running turn (`session/cancel`, hard floor SIGINT then SIGKILL after 10 s). The turn reports `interrupted` with its partial patch, and its `turn.finished` names who. `turn_no` is required, so a late click cannot stop the next turn. The API's `interrupt: true` follow-up still works for callers without a socket.

### Durability and reconnect

| What fails | Live log | Pending prompt | Running turn | What the client sees |
|---|---|---|---|---|
| Client disconnect (laptop lid) | intact | waits until its deadline | continues | reconnect: `since(after_seq)`, prompt still pending |
| An attach replica restarts | intact | waits | continues | socket drops; the client reconnects through another replica |
| dispatch-api restarts | intact | waits | continues; poll retries; the event sink holds coarse events | live socket unaffected; SSE reconnects |
| OpenSandbox server down | intact | waits; nobody can answer; the deadline denies | continues | no live socket until it returns; SSE still works |
| Agent process crashes | intact | cancelled | `agent_failed`; the next prompt restarts the agent with `session/load` | items update in place |
| Runner crashes, or the sandbox is lost | **gone** | **gone**, derived `expired` | lost; attempt n+1 reruns it cold with briefs | `bye 4000` or a drop, 409 until n+1 is ready, then a new epoch |

A lost sandbox does what it does today: a retried attempt starts the agent cold, with briefs of finished turns. Queued turns and config survive, because they are rows. The live log, pending prompts and steers sent into the lost turn do not. The app shows the attempt boundary from SSE, and coarse events keep the earlier attempt's readable history: final messages, tool calls and who approved what. Writing the view to disk would not help, because a runner crash already ends the attempt and nobody could resume it.

### Vendors

| | stub | claude_code | codex | copilot | kiro |
|---|---|---|---|---|---|
| Agent process | `stub_acp` (Python) | `claude-agent-acp` 0.95, ACP v1 pinned | `codex-acp` 2.2 over app-server | **our shim** over `@github/copilot-sdk` | `kiro-cli acp` (V3) |
| Text, tool calls | yes | yes | yes | yes | yes, experimental |
| Thoughts | yes | yes | yes | no (unverified in SDK) | no (unverified) |
| Per-tool diffs | yes | yes | yes | no; git diff at turn end | no; git diff at turn end |
| Prompts the agent waits on | yes | yes (`canUseTool`) | yes (app-server approvals) | yes (`onPermissionRequest`) | yes (`_meta.kiro.consent`) |
| Interrupt | yes | yes | yes (`turn/interrupt`) | yes (`abort()`, may also stop sub-agents) | yes |
| Steer | yes | `_session/steering` | `_session/steering` → `turn/steer` | `send({mode:"immediate"})` | `_session/steer` |
| Modes auto / ask / plan | all | all (vendor) | all (vendor; ask unverified under gVisor) | auto, ask (runner policy) | auto (runner), ask (vendor) |
| Model switch | yes | config option | config option | `setModel` | config option |

What fills the gaps:

- **Copilot.** `--acp` auto-approves tool calls (#4537), so an approve button there would be a safety bug. The shim (`copilot_acp_shim.ts`, about 300 lines) puts an ACP face on the SDK and keeps the runner on one protocol.
- **Modes an agent lacks.** `auto` and `ask` become the runner's own policy: it answers every request, or forwards it. `plan` is not offered where the agent has none, and PUT /config answers 422.
- **A deny reason.** ACP v1 has no field for it. Claude, Codex and the stub get it as a steer right after `reject_once`. For Copilot and Kiro it is recorded, not sent.
- **Queueing.** The turn table, for everyone.
- **Replay and multi-client.** The session server.

`agent.py: VENDORS` is the one place that knows a vendor's quirks: argv, env (moved from `adapters.py`), steer method, mode bindings, the model option id, and `_meta` for `session/new` (Claude's `maxTurns`, `maxBudgetUsd` and `settingSources: []` as the `--bare` equivalent). `AcpDriver` is generic. Gateway and subscription credentials work as today, because the env rules move unchanged. On a Claude subscription, the in-session sign-in at the terminal still writes the file the SDK reads, and the agent starts only after `signed_in`.

**Image cost.** Node 22 is already in the image for three of the CLIs. New: `claude-agent-acp` with the Agent SDK (pointed at the installed `claude` binary so there is one Claude Code), `codex-acp` (pinned to the image's `@openai/codex`), `@github/copilot-sdk` with our shim, `@agentclientprotocol/sdk`, the pod UI bundle (about 300 KB), and `websockets` in the runner extra. Estimate 150 to 250 MB uncompressed. Not measured.

### Multi-client: one driver, epoch-fenced

`terminal_lease` becomes `control_lease(task, channel)`, with channels `terminal` (unchanged) and `session`. The take, renew, release and takeover code is reused as is. Each take draws `epoch` from a global sequence, and the relay token carries it. The runner remembers the highest epoch it has seen and refuses DRIVE frames below it (`ack(stale_driver)`, close 4409). An evicted tab's in-flight answer cannot land after a takeover, even if attach's eviction NOTIFY is late. The runner enforces the single driver without ever reading Postgres.

The terminal and the session are separate leases because they guard different inputs. On a subscription both are the owner's, so the question only arises on gateway tasks. Whether a terminal controller should be shut out while someone else drives is today's open question, and it stays open.

### Pod UI link versus in-app: both, one client, one lease

The web app's live view is primary. The pod also serves a static page at `/ui/`: the same `@aidlc/live-client` bundle, read from the image's read-only filesystem. Attach serves it on its own origin (`:8084` on kind, a separate host in production) at `/s/<task>/ui/`, and it opens the same `/session` socket through the same handler. Its tradeoffs:

- **Auth.** A `session/link` ticket rides in the URL fragment, so no server log or Referer sees it. It becomes the first frame. No cookies, CSP `connect-src 'self'`.
- **No second driver.** The pod UI is one more client under the same lease and epoch.
- **What it is for.** A link the app can hand out without embedding a live view. The page always matches the protocol of the runner that serves it, so there is no version skew across image rollouts.
- **Trust.** Its JavaScript comes from the pod, so it is trusted no more than the pod: it can act only on its own session, as the person who opened it.

Not built: a pod UI opened directly through the OpenSandbox ingress gateway with `secureAccess`. And no vendor TUI is attached to the live session. A `claude` or `codex` TUI in the terminal would be a second driver outside the lease.

### Batch on the same path

Batch is `interactive: false`, which forces mode `auto`. The runner sets the vendor's bypass mode, where there is one, and answers any request that still arrives with allow, by `policy:auto`. The session server runs and idles. A person can still watch a batch task live, which is new and free. Reports, commits and `decide` are untouched.

### Interface depth

The public surface is three HTTP calls (`session`, `session/link`, `config`), one socket with five client frames, and nine item kinds. Behind it sit the vendor dialects, coalescing, the redaction horizon, exact replay, epoch fencing, deadlines and the policy answers. The runner's agent seam has six methods. The call chain is server, then `Session`, then agent: two hops, three files.

## Verifiable on kind

| Guarantee | Check (stub, canned gateway, no LLM keys) |
|---|---|
| Deltas stream before the turn ends | e2e `s_live_stream`: the first `agent_message` event with `done:false` comes before `turn.finished`; record time to first event |
| Prompt, reconnect, answer | `s_live_permission`: `[stub:ask]`, pending item, drop the socket, reconnect with `after_seq`, still pending, answer, file written; `control_audit` row and `approval.resolved{by}` agree |
| Deny | same with deny: no file, turn succeeded with "denied" |
| Interrupt is immediate | `s_live_interrupt`: `[stub:slow]`, interrupt, `turn.finished` `interrupted` within 1 s, partial patch in the report |
| Steer lands in the same turn | `s_live_steer`: a steer into `[stub:slow]` appears in the stream and in that turn's commit |
| One driver | `s_live_driver`: a watcher's answer is dropped; a takeover evicts with 4410; a forged lower-epoch token gets `stale_driver`; POST /turns by a non-driver gets 409 |
| Batch never waits | `s_live_batch`: `interactive:false` with `[stub:ask]` succeeds, approval `by:"policy:auto"` |
| Deadline | `s_live_timeout`: `approval_timeout_s=10`, nobody answers, deny `by:"policy:timeout"` |
| Config survives retry | `s_live_config`: PUT plan, kill the sandbox, n+1's first `session.config` says plan |
| Lost pod | `s_live_lost`: kill the sandbox with a prompt pending: the view says `expired`, the turn reruns in n+1, new epoch |
| Loopback is not a back door | `check-isolation.sh`: from inside a sandbox, `127.0.0.1:47321/session` without a token gets 4401; a token for another sandbox gets 4401; a replayed nonce gets 4401 |
| No new edge | `check-isolation.sh`: the NetworkPolicy set is byte-identical; dispatch-api still cannot reach `opensandbox-server` |
| Redaction | unit property test of `stable_prefix` over random chunkings of text with learned values; e2e `leaks` extended to live frames |

## Synthesis decision

*Filled in by arena.*

## Tradeoffs accepted

- We accept losing the live log (deltas, thoughts, tool output bodies) with the pod, in exchange for no new durable streaming store and no delta ever written to Postgres.
- We accept two client channels, HTTP for durable intent and the socket for live commands, in exchange for one writer per durable row and queued messages that survive a lost pod. The client library hides the split.
- We accept that every live byte rides the OpenSandbox server proxy, a single-active Python process, in exchange for zero new NetworkPolicy edges.
- We accept one upstream socket per client, with the pod doing the fan-out, in exchange for attach staying a stateless relay.
- We accept that a pending prompt cannot be answered while the OpenSandbox server is down. Its deadline still fires.
- We accept that steers into a turn lost with its pod are not replayed on retry.
- We accept that an agent which leaves plan mode on its own (an approved plan) runs in a mode that differs from the desired config until the next config change. The runner reports it and does not write it back.
- We accept that the turn's soft deadline counts time spent waiting for an answer, in exchange for one turn clock.
- We accept a Node shim of our own for Copilot, in exchange for prompts the agent actually waits on.
- We accept a pod UI whose code is as trusted as the pod, in exchange for a link with no version skew. It is confined to its own origin and its own session.

## Alternatives considered

- **The agent itself in a pipe-mode execd PTY, attach as the ACP client.** It needs no in-pod server. It lost because the runner would no longer own the agent, so turn reports, redaction and policy would move into attach. It would also inherit execd's single controller and 1 MiB replay ring, and push ACP v1's missing replay and multi-client onto every client. Shallow interface, complexity exposed to callers.
- **A separate Node session host beside the runner, t3code-style.** It would reuse t3code's server patterns. It lost because two in-pod processes would own one agent, and it would need IPC for turn reports, a second redactor, and a rewrite of the runner's loop.
- **Stream every delta to the control plane and keep the log there.** It survives the pod. It lost inside this direction because it makes Postgres or a new streaming service carry token traffic, and it moves the hub out of the pod, which is the thing this shape exists to avoid.
- **Every command over the socket, with the runner numbering turns.** It would be one client channel. It lost on two counts. Two allocators would number turns, and queued messages would die with the pod. A turn-creating ingest call would also hand the agent, which holds the grant in gateway mode, the power to queue its own turns.
- **A pod UI opened directly through the ingress gateway with a `secureAccess` signed URL.** It needs no relay. It lost because the link is a bearer capability: not bound to a person, not revocable, uncapped in lifetime. It bypasses `authorize`, the lease and the audit, and it needs a new NetworkPolicy edge from the gateway.

## Open questions and risks

- On 1.1.1, does `/proxy/44772/proxy/47321/session` survive the server proxy's path handling? The raw-path fix (#2228) is in 1.2.0-rc.2. It is untested here, and it is the first spike.
- The single-active server proxy now carries every live stream, and before rc.2 (#2268) one slow endpoint lookup froze every stream on it. Do we wait for 1.2.0 stable before shipping, or multiplex one upstream per task per attach replica first?
- NetworkPolicy `opensandbox-control` lets every pod in `opensandbox-system` reach execd, not only the server. Should it narrow to the server's pods now that execd fronts the session server too? The relay token protects the session server either way. execd itself stays open.
- If the agent kills the runner (same uid), it can bind 47321 and show a fake session to a client that connects before the heartbeat marks the attempt lost. It cannot forge a token or act outside its own session. Is a server-proof in `welcome` worth adding?
- Is 900 s the right `approval_timeout_s` default for "close the laptop, come back"? Should an interactive default track `idle_timeout_s` instead?
- Codex `ask` mode needs approvals with Codex's own sandbox off under gVisor. Does codex-acp allow that combination? It is unverified.
- Who owns the Copilot shim's upkeep as the SDK moves? Should Copilot stay `auto`-only until the shim has run against a real account?
- Should each TurnReport carry the agent's redacted session transcript, so attempt n+1 could `session/load` it instead of starting cold? That would change today's accepted tradeoff, so it is deferred.
- Is the pod UI worth shipping in v1, or should the link open the app's own live view until someone needs it outside the app?

## Next implementation step

Spike on kind: a 30-line loopback WebSocket echo server with the relay-token check, in a warm stub sandbox, reached from dispatch-attach through `/v1/sandboxes/{id}/proxy/44772/proxy/47321/session` on 1.1.1. Measure the frame round trip, and confirm that a tokenless connection from inside the pod is refused.
