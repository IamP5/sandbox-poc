# Runner protocol (sandbox <-> control plane)

The contract types are in `src/aidlc/contracts.py`. This page fixes the transport: URLs, env, files, exit codes.

## Start

The reconciler starts the runner once per attempt with one execd background command through the OpenSandbox server proxy:

```
python -m aidlc.runner daemon
```

| Env var | Value |
|---|---|
| `AIDLC_GRANT` | Signed `AttemptGrant`. The runner never writes it to disk. The agent child gets it too, as its gateway key |
| `AIDLC_LINK_KEY` | The attempt's link key (`contracts.LINK_KEY_ENV`), 32 random bytes. Only the runner holds it, and no agent child gets it. Ingest stores its SHA-256 only. Only the attempt's first StartRunner carries it. A repeated start (a lost start response, or a reconciler crash between storing the key's hash and starting the runner) carries the grant alone, because the first runner's agent may already be running and could read the repeat's environ before that runner makes itself undumpable. A runner without a link key exits `5` at once, before the lock, ingest or `state.json`. If the first start never ran, the attempt is lost and retried |
| `INGEST_URL` | `http://dispatch-api.aidlc-system:8081` |
| `GATEWAY_URL` | `http://llm-gateway.aidlc-system:8080` |
| `GIT_URL` | `http://git-server.aidlc-system:8080` (read-only clone) |
| `EGRESS_PROXY_URL` | Set for pools that reach a vendor: Kiro (`:3128`) and each subscription pool (its `EGRESS` proxy port). Passed to the CLI child as `HTTPS_PROXY`, never used by the runner itself |
| `BROKER_URL` | Set only where the profile stores the credential (`EGRESS[...].broker`): `https://credential-broker.aidlc-system:8083`. Absent in the anthropic pool |
| `BROKER_CA_FILE` | The broker's TLS CA bundle. Unset = system roots |
| `HOME` | `/workspace/home` |
| `WORKSPACE` | `/workspace/repo` |

The runner's own HTTP clients ignore `HTTP(S)_PROXY`, so a pool may set them for the owner's shell.

The task and attempt come from the grant body, so the runner needs no other input.

## Files the runner owns in the sandbox

- `/workspace/.aidlc-runner/lock` holds a `flock`. A second `daemon` in the same sandbox cannot take it and exits `5` (DUPLICATE) at once, without touching ingest.
- `/workspace/.aidlc-runner/state.json` is written atomically (temp file plus rename):
  - `{"pid": <pid>, "exit_code": null}` while it runs.
  - `{"pid": <pid>, "exit_code": <code>}` right before it exits.
- `python -m aidlc.runner status` prints a `RunnerState` JSON (`{"running": bool, "exit_code": int|null}`) and exits 0. `running` is true iff the state file's pid is alive and its `exit_code` is null. If the pid is dead and `exit_code` is null, it prints `{"running": false, "exit_code": -1}`. The reconciler's ProbeRunner runs this as a foreground execd command.

## Ingest endpoints

Base `INGEST_URL/internal/v1/attempts/{task_id}/{attempt_no}`. Every call, the link upgrade included, carries two headers: `Authorization: Bearer <grant>` and `X-AIDLC-Link-Key: <link key>` (`contracts.LINK_KEY_HEADER`). The grant's `task_id` and `attempt_no` must match the path. Ingest compares the link key's hash with the one the reconciler stored at StartRunner, in constant time. The agent holds the grant as its gateway key, so without the link key it could read the input or PUT a forged report whose patch becomes a commit.

| Call | Body or answer | Notes |
|---|---|---|
| `GET /input` | `RunnerInput` | Fixed for the attempt. `live` is a `LivePolicy` on the live path, and null for an enrollment, which runs no turn |
| `WS /link` | the link, below | One per attempt. It carries the directives down and the events up, and its frames are the heartbeat |
| `PUT /turns/{turn_no}/report` | `TurnReport` | Idempotent upsert until the turn is published |
| `PUT /report` | `FinalReport` | Once, right before exit |

HTTP answers:
- `401`: a bad or expired grant, or a missing or wrong link key.
- `410`: this attempt is no longer the task's live attempt. The runner stops at once, sends no FinalReport, and exits `0`.
- `5xx` or a connection error: retry with backoff, for up to `AIDLC_INGEST_RETRY_S` (300 s).

## The link

`aidlc.runner.link` dials one WebSocket to `INGEST_URL` at `/internal/v1/attempts/{task_id}/{attempt_no}/link` (`contracts.LINK_PATH`), with the grant and the link key on the upgrade. Every attempt speaks it, on both paths. The frames are pydantic models in `contracts.py`.

| Direction | Frame | When |
|---|---|---|
| runner to ingest | `Hello{v: 3, current, ready, signed_in}` | First, on every connect. No Hello within 10 s closes the socket 4400 |
| runner to ingest | `LinkState{current, ready, signed_in}` | When the running turn, `ready` or `signed_in` changes. `current` is the turn running now (null = none), `ready` is true once the repo is cloned, and `signed_in` is set on a subscription attempt only |
| runner to ingest | `Events{events: [RunnerEvent]}` | The durable lane. At most `EVENTS_PER_BATCH_MAX` (100) events per frame |
| runner to ingest | `Delta{turn_no, stream, kind, offset, text}` | The ephemeral lane |
| ingest to runner | `Directives{set: DirectiveSet}` | After Hello, after each LinkState, and whenever a row behind the set changes |
| ingest to runner | `Ack{upto_seq}` | After each Events frame is committed |

**Directives.** `domain.directives_for` computes the attempt's whole desired state as one `DirectiveSet`, and ingest pushes the whole set each time. The runner applies its fields in order:
1. `settings` (`ApplySettings{rev, settings}`): applied once per rev, never older than the rev the agent runs with.
2. `rules`: the task's allow rules, as a set.
3. `answers`: a person's answers, each resolved once by `request_id`.
4. `steers`: messages for the running turn, each delivered once by `steer_id`.
5. `turn`: `run`, `interrupt` or `close`, keyed by `turn_no`. Null means there is nothing to run, interrupt or close.

A resent set is therefore a no-op, and a reconnect needs no catch-up protocol. The turn-by-turn CLI path reads only `turn`.

**Ack and resend.** Every event gets the next gapless `seq` and stays in the runner's buffer until an `Ack` covers it. After a reconnect the runner resends every unacked event, and ingest dedupes on `(task_id, attempt_no, seq)`. More than 20,000 unacked events end the attempt as infra. `request.*`, `turn.*`, `user.message`, `session.settings` and `agent.restarted` go at once. Other events wait up to 250 ms, so a burst goes out as one frame. `link.flush` waits for the Ack before each turn report, so the events of a turn are stored before its report.

**Refused events.** Ingest judges each event of a batch alone. An event whose `ts` has no UTC offset, a live payload that does not parse, or one past the first `EVENTS_PER_BATCH_MAX` of its frame is refused, and the others are stored. At a refused event's `seq` ingest stores a `runner.error` that names the seq, the type and the reason, so the loss is in the log and a resend of the same event dedupes against it. The Ack still covers the refused seq. When Postgres refuses a whole batch, ingest stores it one event at a time.

**Deltas.** The runner merges contiguous text of one stream for 50 ms, then sends it. A delta longer than 4096 characters (`DELTA_MAX_CHARS`) splits into several frames with advancing offsets, because each frame rides one Postgres NOTIFY. Deltas are never stored and never resent. While the link is down they are dropped, and the durable `agent.text` chunk for the same offsets follows. Text in both lanes is addressed by `(stream, offset)` in redacted characters. A stream is `m:<id>`, one text or thought block. Tool output has no delta: it rides `agent.tool_call`.

**Heartbeat.** Frames from the runner are the heartbeat. A link with nothing else to send sends `LinkState`, changed or not, once 10 s (`HEARTBEAT_S`) have passed since its last frame. A WebSocket ping every 10 s keeps the connection open, but ingest does not count it, because an open socket to a wedged runner is not a live runner. Ingest writes `attempt.runner_seen_at` at most every 20 s, and only when a frame arrived since the last write. `decide` calls a runner stale after 60 s, and the reconciler then probes it. Every 10 s ingest also checks that the attempt is still the task's live one.

**Close codes and upgrade answers.**

| Code | Meaning | The runner |
|---|---|---|
| HTTP 401, 403 or another 4xx at the upgrade | a bad grant or link key | stops with exit `4` (`IngestFailed`) |
| HTTP 410 at the upgrade, or close 4410 (`LINK_GONE`) | the attempt is not live | stops without a FinalReport, exit `0` |
| close 4409 (`LINK_SUPERSEDED`) | a newer link took the attempt's next `link_epoch` | stops like 4410, unless the close reason is `reconnect` |
| close 4400 | no Hello, or a frame that does not parse | reconnects |
| any other close or a network error | | reconnects with backoff from 0.25 s to 5 s. 300 s without a connection is infra, exit `4` |

## Lifecycle inside the daemon

1. Set `PR_SET_DUMPABLE(0)` first, in `__main__` before any import, so an agent running as the same uid cannot read the runner's `/proc/<pid>/environ`, `mem`, `maps` or `fd`, which hold the link key. Until that call any process of the uid can read the environ. `check-isolation.sh` proves the result on kind under gVisor, from a child of the runner and from a `kubectl exec`. Then exit `5` if there is no link key, take the lock and write `state.json`.
2. `GET /input`, open the link, and emit `runner.started`.
3. Clone `GIT_URL/<repo>.git` and check out `start_sha` if set, else `base_ref`. Write `.aidlc/context/*` and `.aidlc/TASK.md`. Add `.aidlc/`, the test caches and the vendor credential directories to `.git/info/exclude`. Emit `repo.cloned`. The commit checked out is the attempt's `base_sha`. A clone failure means FinalReport `infra` and exit `4`.
4. Apply each DirectiveSet. Its `turn` slot works the same on both paths:
   - `run`: start the turn in a background task, unless it runs already or was reported. One turn has these steps:
     1. Emit `turn.started`. The live path first emits `user.message` with the turn's actor.
     2. Run the agent: one `session/prompt` to the attempt's ACP agent on the live path, or one CLI process through its adapter on the CLI path.
     3. Make the cumulative patch (`git add -A`, then `git diff --binary --cached base_sha -- . ':(exclude).aidlc'`).
     4. If the agent succeeded, run the verify commands, and fail the turn if one fails. A plan-mode turn skips them.
     5. Emit `turn.finished`, wait for the link's Ack, then PUT the TurnReport.
     6. The turn's soft deadline is `timeout_s`. On the live path the clock stops while a request waits on a person. `contracts.paused` holds that rule, and the runner and `domain.turn_deadline` both call it. When the deadline passes, the turn reports `timed_out` with the partial patch.
     7. When `history` is non-empty, or the agent lost its session, prefix the prompt with the earlier turns' briefs.
   - `interrupt`: stop the running turn and report it `interrupted` with the partial patch. The session goes on.
   - `close`: no turn runs when this arrives. Snapshot the work tree, which may hold terminal edits made after the last turn. PUT a FinalReport with digest `closed` and exit `0`.
5. A TurnReport with status `infra` (the agent could not reach the gateway or could not start) makes the daemon PUT a FinalReport with digest `infra` and exit `4`. The next attempt runs that turn again.
6. On SIGTERM, stop the agent, write `state.json` with `143` and exit. There is no FinalReport, because the sandbox is being deleted.

## The live path: one ACP agent per attempt

`aidlc.runner.acp.AcpDriver` starts the attempt's agent before its first turn and keeps it for every turn. It speaks ACP v1 (`protocolVersion: 1`), newline-delimited JSON-RPC over the child's stdio. The child gets `PR_SET_PDEATHSIG(SIGKILL)`, so it dies with the runner.

- **Client capabilities.** `fs` and `terminal` are false: every agent runs its tools on the pod's own disk. A call to `fs/*` or `terminal/*` gets method-not-found. Form elicitation is on, for questions.
- **Turn.** A turn is one `session/prompt`. Its `stopReason` maps to the turn's status: `end_turn` is `succeeded`, `max_turn_requests` is `capped`, an error result goes through the dialect's `classify`, and a cancel the runner asked for is `interrupted` or `timed_out`. A `cancelled` stop after a deny in that turn is `interrupted`, with a reason that names the request and who denied it. Codex can only answer a deny that way. Any other stop is `agent_failed`.
- **Interrupt and the cancel ladder.** The runner sends `session/cancel`, which also resolves every open request `cancelled` (`turn_end`). If the prompt has not ended 10 s later (`CANCEL_GRACE_S`), the runner kills the agent, respawns it and emits `agent.restarted{reason, reloaded}`.
- **Restart.** A respawned agent reloads its session with `session/load` where `LIVE_CAPS[kind].reload` is true. Otherwise it starts a new session, and the next prompt carries the briefs of the attempt's finished turns.
- **Steer.** A steer goes to the running prompt through the dialect's `steer_method` (`_session/steering`). One the agent took is emitted as `user.message{source: "steer"}`. One the agent refused, or one whose turn ended first, is missed, and the control plane says so.
- **Settings.** `session/set_mode` or `session/set_config_option`, per the dialect. A change the agent refuses mid-turn is retried when the turn ends. The runner emits `session.settings{rev, settings, applied, reason, available_modes, available_models}`.
- **Updates.** `session/update` becomes canonical events: `agent.text` and `agent.thought` (with deltas), `agent.tool_call` (the whole entity whenever any part of it changes, diffs clipped at 64 KiB a side), `agent.plan` and `agent.usage`. No ACP shape leaves `acp.py`.

### Dialects

`runner/dialects.py` holds one `Dialect` per `AgentKind`. It is the one place that knows a vendor's quirks: argv, env, the mode and model mappings, the steering method, auth methods to hide, a `prepare` step before each spawn, and `classify` for a failed prompt. `tests/test_dialects.py` pins each dialect and its `LIVE_CAPS` row to `tests/fixtures/acp/<kind>.json`, which `scripts/capture_acp.sh` captured by running the pinned adapter in the agent image against the canned gateway.

| Agent | argv | Mode mapping (auto, ask, edits, plan) | Notes |
|---|---|---|---|
| `stub` | `python -m aidlc.runner.stub_acp` | `auto`, `ask`, `edits`, `plan` | Ours. Deterministic and keyless |
| `claude_code` | `claude-agent-acp --hide-claude-auth` in gateway mode, `claude-agent-acp` on a subscription | `bypassPermissions`, `default`, `acceptEdits`, `plan` | Runs the image's pinned `claude` (`CLAUDE_CODE_EXECUTABLE`), with `CLAUDE_AGENT_ACP_PROTOCOL=v1`. Gateway mode hides the `claude-ai-login` method. On a subscription the env carries no gateway URL or grant, only `CLAUDE_CONFIG_DIR` (the owner's `/login`), the vendor proxy and a model the task names. The adapter's own sign-out respawn works only under `--hide-claude-auth`, so after a `credential_expired` turn the runner restarts the agent before the next turn |
| `codex` | `codex-acp` | `agent-full-access`, `read-only`, none, `read-only` | The mode is a config option. `plan` also sets `collaboration_mode=plan`. Codex has no `edits`, because its only edit preset, `workspace-write`, also runs every shell command unasked. The API refuses `configure edits` for Codex (`unsupported`). `prepare` writes `$CODEX_HOME/config.toml` with the gateway provider, because codex-acp passes no flags to `codex app-server`. Runs the image's `codex` (`CODEX_PATH`) |
| `copilot` | `node /opt/aidlc/copilot-acp/index.js` | `auto`, `ask`, `ask`, none | Our ACP agent over `@github/copilot-sdk` 1.0.26, because `copilot --acp` approves tool calls itself (#4537). BYOK to the gateway from the same `COPILOT_PROVIDER_*` env as the CLI |
| `kiro` | `kiro-cli acp` | `kiro_default`, `kiro_default`, none, none | Experimental. Its modes are agents, not permission modes, so the broker applies ours. `prepare` fetches the vendor key with the grant. No steering and no model option |

## Permission broker

`runner/permissions.PermissionBroker` answers every `session/request_permission` and `elicitation/create`. The runner owns each pending request while it waits. The control plane owns the person's answer row.

1. The policy decides first (`verdict`):
   - `auto` allows every permission request with the agent's allow-once option, and declines every question. Batch never asks anyone.
   - `ask` lets `read`, `search` and `think` tool kinds through and asks a person for the rest.
   - `edits` also lets `edit` through.
   - `plan` lets `read`, `search` and `think` through. The agent's own plan mode keeps it from writing.
   - An allow rule, from a person's "allow always", lets a match through in `ask` and `edits`. Plan mode applies no rule. A rule is a `tool_kind` and a key, and it covers a request of that kind whose key starts with the rule's key word for word: `npm test` covers `npm test --watch`, never `npm testing`.
2. Otherwise the broker emits `request.opened{request_id, kind, title, tool_call_id, tool_kind, rule_prefix, options, question_schema, timeout_s}` and parks on a Future. `request_id` is `r<attempt>-<n>`. The options are the agent's own, with their option ids. `rule_prefix` is the key an "allow always" stores, which the dialect's `rule_key` takes from the tool call, never from its title: an execute request's `rawInput.command`, the one path a file tool touches, or a fetch's URL. A command that chains, pipes, redirects, substitutes or expands gets no key, and neither does a kind the dialect cannot key safely (Codex file changes, all of Kiro). With no key, `rule_prefix` is null, an "allow always" stores no rule, and the clients leave it out beside allow once.
3. A person's `Answer` in a DirectiveSet resolves it. Every allow, "allow always" included, picks the agent's `allow_once` option. The agent's own `allow_always` would make it stop asking for that action class, and no later mode switch could take that back. A person's "allow always" lives only as the task's allow rule, which the broker applies to each request. A deny picks `reject_once`, and a question's answer goes back as the form values. A second answer for the same request changes nothing.
4. The deadline is `LivePolicy.permission_timeout_s` (30 s to 8 h), or what the turn has left when it is unset. On the deadline the broker denies the request by itself.
5. A mode switch or a new allow rule re-runs the policy over the open requests, so switching to `auto` releases them. The end of a turn resolves its open requests `cancelled`.
6. Each request resolves exactly once, with `request.resolved{request_id, outcome, option_id, by, answer_id, actor}`. `by` is `person`, `policy`, `timeout` or `turn_end`.

A deny's reason reaches the agent as `LIVE_CAPS[kind].deny_reason` says: `native` in the reply (the stub, and Copilot as the SDK's feedback), `steer` as a steer into the turn (Claude), or `none` (Codex, whose deny ends the turn, and Kiro).

## Subscriptions

When `RunnerInput.agent.auth` is `subscription`, the profile is `agent.subscription` (`SUBSCRIPTIONS[kind]`, or `STUB_IN_SESSION`). `aidlc.runner.seat` owns everything below.

- **Unstored (Claude, stub in-session).** The runner only `stat`s the CLI's own file (`$HOME/.claude/.credentials.json`) and never opens it. `signed_in` is "the file exists, is non-empty, and its mtime is newer than the vendor's last refusal". It knows no Claude value, so it has nothing to redact.
- **Stored (Codex, Copilot, Kiro, stub).** After the clone, `POST BROKER_URL/v1/seat/checkout` with the grant. FILE artifacts go to 0600 files under `HOME`, ENV artifacts into the agent child's env only, on either path. `signed_in` is true once material is installed. A refusal the owner or time fixes (`seat_busy`, `seat_expired`, `seat_not_connected`, `seat_revoked`) keeps the gate shut and is retried every 30 s; any other refusal is FinalReport `infra`, exit 4; `410 attempt_not_live` is handled like ingest's 410.
- **Write-back (rotating: Codex, stub).** Every 5 s and after each turn the runner hashes the FILE artifacts and, on change, calls `checkin(base_generation, material)`. On `stale_generation` or `not_holder` it stops writing back, emits `runner.error {"seat": code, "op": "checkin"}`, and keeps working.
- **Blocked turns.** `aidlc.runner.signals.SIGNALS` classifies a failed turn's vendor answer, from the CLI's output or from a failed `session/prompt` through the dialect's `classify`, into a `Blocker` (`credential_expired`, `limit_reached` with `window` and `resets_at`, `not_entitled`), and the TurnReport carries status `blocked`. On `credential_expired`, a stored seat calls `expired(generation)`, and either kind reports `signed_in=0` until a newer sign-in (mtime, or a checked-in rotation) or a new deposit checks out.
- **Enrollment** (`purpose` `enroll`, `repo` null). Nothing is cloned and no turn comes. The runner checks out to learn the base generation, waits for the vendor's login at the terminal to write the file, checks it in, then sends `signed_in: true` on the link and PUTs a FinalReport `closed` / `enrolled` and exits 0.
- **Leak guards.** Every value the runner was handed or read back (and each long JSON string inside it) is replaced by `[redacted]` in events, summaries, reasons and blocker detail. A patch that contains one is not sent: the turn reports `agent_failed` (unless blocked) with the reason "the patch contains the owner's credential and was not published". `.claude/`, `.codex/`, `.copilot/`, `.kiro/` and `.stub/` are in `.git/info/exclude` in every mode.

## Agent adapters: the turn-by-turn CLI path

When `RunnerInput.live` is null, each turn runs one CLI process with stdin closed and every prompt bypassed. No work task takes this path any more: every agent runs live in both auth modes, and an enrollment, the one session without a live agent, takes no turns. The adapters stay until they are removed, and `tests/test_runner.py` drives them.

`AGENTS[kind].adapter` names a class in `aidlc.runner.adapters`. Each adapter is pure apart from one generic subprocess driver:

- `argv(ctx, turn) -> list[str]`
- `env(ctx) -> dict[str, str]`, which adds to a minimal base env (`PATH`, `HOME`, `LANG`) and never the runner's own env, so `AIDLC_GRANT` does not leak
- `parse(line) -> list[(EventType, data)]`
- `finish(exit_code, parsed state) -> TurnOutcome(status, reason, summary, session_ref, num_turns, cost_usd)`

The exact argv, env and event shapes per CLI are in `docs/research/08-agent-clis.md` (adapter recommendations). Each one is verified there against a fake gateway, and Claude, Copilot and Codex also ran against our keyless gateway. Key points:

- **Claude.** `is_error` decides success, not `subtype`.
- **Codex.** Run with stdin closed. It needs a writable `CODEX_HOME` that already exists.
- **Copilot.** BYOK `anthropic`, with `COPILOT_OFFLINE=true` and no `/v1` on the base URL.
- **Kiro.** Fetch the key with `GET GATEWAY_URL/v1/vendor-credentials/kiro` using the grant, then set it as `KIRO_API_KEY` for the child only. Set `HTTPS_PROXY=EGRESS_PROXY_URL`. Without a key it tries a browser login and exits 1, so a missing key must report `infra` with a clear reason before starting the CLI.
- **Subscription mode.** No adapter calls the gateway. Claude drops `--bare` and `--max-budget-usd`, sets `CLAUDE_CONFIG_DIR=$HOME/.claude` and no `ANTHROPIC_*`. Codex drops the gateway provider and uses `-c cli_auth_credentials_store="file"` with `CODEX_HOME=$HOME/.codex`. Copilot gets `COPILOT_GITHUB_TOKEN` from the seat and `--max-ai-credits` from `max_ai_credits`. Kiro gets `KIRO_API_KEY` from the seat. An unset `model` passes no model flag, so the plan picks.
- **Stub.** `python -m aidlc.runner.stub_cli`, a fake CLI that prints Claude stream-json. The live path runs `stub_acp` instead (below). It uses the Claude adapter's parser. Per-turn behaviour is set by a marker in the instruction:
  - `[stub:fail]`: agent failure.
  - `[stub:hang]`: never finishes.
  - `[stub:infra]`: cannot reach the gateway.
  - `[stub:limit]`: Claude's 429 "You've hit your session limit", resetting 5 s later.
  - `[stub:401]`: Claude's 401 "OAuth token has expired".
  - `[stub:rotate]`: on a sealed subscription, rewrites its credential file as a refresh would.
  - none: success. In gateway mode it makes one gateway call, then writes `src/<slug>_t<turn>.py` and a test for it, so the verify commands pass. On a subscription it never calls the gateway; it reads its own credential file and answers 401 when that is missing.
- **Stub login.** `aidlc-stub-login` (or `python -m aidlc.runner.stub_cli login`) is the stub's vendor login for the owner's terminal. It reads one token from stdin and writes it 0600: `echo sk-ant-oat-FAKE-1 | aidlc-stub-login` signs in the in-session profile (`$HOME/.stub/credentials.json`), and `echo stub-rt-FAKE-1 | aidlc-stub-login --enroll` writes the enrolled profile's `$HOME/.stub/auth.json`.

## The stub ACP agent

`python -m aidlc.runner.stub_acp` is the stub on the live path: an ACP v1 agent, deterministic and keyless. It answers `initialize`, `session/new`, `session/load` (it replays its transcript, kept under `--state-dir`, so a respawned stub can load it), `session/prompt`, `session/cancel`, `session/set_mode`, `session/set_config_option` (model) and `_session/steering`. Its modes are `auto`, `ask`, `edits` and `plan`. Each turn writes `src/<slug>_t<turn>.py` and a test, as `stub_cli` does. In plan mode it emits a plan and writes nothing.

Markers in the current instruction set its behaviour. Briefs of earlier turns never count.

| Marker | Behaviour |
|---|---|
| none | A short reply, then the write. In gateway mode, one gateway call per turn |
| `[stub:fail]`, `[stub:infra]`, `[stub:limit]`, `[stub:401]`, `[stub:rotate]` | `stub_cli`'s meanings, as a `session/prompt` error or a rotated credential file |
| `[stub:hang]` | Never ends on its own. Honours `session/cancel` |
| `[stub:stuck]` | Ignores `session/cancel`, to prove the kill-and-respawn ladder |
| `[stub:stream]` | A long reply (200 lines) in 200 chunks |
| `[stub:slow]` | Streams for about 30 s. Honours `session/cancel` |
| `[stub:ask]` | One permission request before the write. Allowed writes both files, rejected writes none |
| `[stub:ask2]` | One permission request per file |
| `[stub:cancel]` | With `ask` or `ask2`, a rejected request ends the turn `cancelled`, as Codex's only reject option does |
| `[stub:question]` | An elicitation. The answer is echoed in the reply |
| `[stub:steer]` | Waits up to 30 s for a steer before the write |
| `[stub:secret]` | A Claude-shaped token split across two chunks |
| `[stub:fsread]` | Calls `fs/read_text_file` and reports the error code it got |

A steer during any turn is echoed in the stream (`steered: <text>`) and appended to the module the turn writes, so it lands in that turn's commit.
