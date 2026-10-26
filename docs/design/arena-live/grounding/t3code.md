# t3code (pingdotgg/t3code): patterns for remote interactive agent sessions

Source: shallow clone at commit d1f7018 (2026-10-25), read only, nothing run or installed.
Paths are relative to the repo root. [S: path:line] means sourced, [I] means inferred.

## 1. Process topology

- **Three parts: one "environment server" plus thin clients.** A Node WebSocket server wraps the provider CLIs and serves web, desktop (Electron) and mobile (React Native) clients [S: AGENTS.md:3]. The server owns provider processes, terminals, Git and project files. Shared connection and domain state lives in `packages/client-runtime` [S: docs/internals/overview.md:10-14]. Remote clients never use their own filesystem or credentials in place of the environment's [S: docs/internals/overview.md:3-6].
- **Desktop is just a client that also launches a local server.** It runs the server as a Node child (`ELECTRON_RUN_AS_NODE: "1"`) [S: apps/desktop/src/backend/DesktopBackendConfiguration.ts:534]. It can turn the local server off and use only remote environments, because the renderer is served from `t3code://` and is not served by the backend [S: docs/internals/remote.md:103-113].
- **How each provider is spawned and driven:**
  - **Codex:** `codex app-server`, JSON-RPC over stdio [S: apps/server/src/provider/codexLaunchArgs.ts:12-15], through a typed Effect client in `packages/effect-codex-app-server` [S: apps/server/src/orchestration-v2/Adapters/CodexAdapterV2.ts:76-78]. It uses `turn/start`, `turn/steer`, `turn/interrupt` and server-initiated `item/commandExecution/requestApproval`, `item/fileChange/requestApproval` and `item/permissions/requestApproval` [S: CodexAdapterV2.ts:6277,6733,2459,5045,5117,5190].
  - **Claude:** `@anthropic-ai/claude-agent-sdk` `query()`, with `canUseTool`, `setModel`, `setPermissionMode`, `interrupt`, `forkSession` and `getSessionMessages` [S: apps/server/src/orchestration-v2/Adapters/ClaudeAdapterV2.ts:24-48,1052-1127]. The CLI is spawned in its own process group, and the whole group is SIGKILLed on exit [S: ClaudeAdapterV2.ts:328-350]. `includePartialMessages: true` turns on token streaming [S: ClaudeAdapterV2.ts:1415].
  - **ACP:** Grok and the "ACP Registry" agents run over ACP via `packages/effect-acp` and `packages/provider-acp` (`AcpSessionRuntime.ts`) [S: grep of provider-grok/provider-acp-registry imports].
  - **Others:** OpenCode runs an HTTP server per thread (1.x) or per instance (2.x). Pi runs in RPC mode [S: docs/internals/providers.md:14-37].
- **Driver kind vs instance.** A driver kind names an integration. An instance is one configuration plus one account, and work is routed by instance so two accounts never share session state [S: docs/internals/providers.md:8-10].

### Adapter interface (`packages/provider-core/src/server/ProviderAdapter.ts`)

- **Service.** `ProviderAdapterV2` = `{ instanceId, driver, getCapabilities(), planSelectionTransition(), openSession(input) -> Scoped<SessionRuntime> }` [S: ProviderAdapter.ts:630-648].
- **SessionRuntime.**
  - **Required:** `events: Stream<ProviderAdapterV2Event>`, `ensureThread`, `resumeThread`, `startTurn`, `steerTurn`, `interruptTurn`, `respondToRuntimeRequest`, `readThreadSnapshot`, `rollbackThread`, `forkThread` [S: ProviderAdapter.ts:543-628].
  - **Optional:** `subscribeEvents`, `injectHistory`, `compactThread`, `stopTask`, `stopSubagent`, `unloadThread`, `mcpApps`, `hasPendingBackgroundWork`.
- **Inputs carry app IDs plus provider refs.** For example, `TurnInput{threadId, runId, runOrdinal, attemptId, rootNodeId, providerThread, message, modelSelection, runtimePolicy}` [S: ProviderAdapter.ts:416-431]. `RuntimeRequestResponseInput{requestId, decision?, feedback?, answers?}` [S: ProviderAdapter.ts:447-453]. `RuntimePolicy{runtimeMode, interactionMode, cwd, approvalPolicy?, sandboxPolicy?, reasoningEffort?}` [S: ProviderAdapter.ts:48-55].
- **Capability flags.** Each adapter declares a large `Capabilities` struct with sections: sessions, threads, turns, streaming, tools, approvals, planning, subagents, context, checkpointing, identity, runtimePolicy [S: packages/contracts/src/orchestrationV2.ts:338-353]. Claude's example: `supportsModelSwitchInSession: true`, `supportsRuntimeModeSwitchInSession: false`, `pendingRequestsSurviveRestart: false`, `supportsActiveSteering: true`, `supportsQueuedMessages: true`, `canReadThreadSnapshot: false` [S: ClaudeAdapterV2.ts:353-380]. Features branch on these flags, not on provider names [S: docs/orchestration-v2/README.md:29].

## 2. Event model

- **Layers.** Native protocol, then rotating raw diagnostics (not durable state), then adapter/normalizer, then V2 event store, then runtime execution graph, then conversation projection, then UI [S: docs/orchestration-v2/README.md:46-56]. Raw frames are logged with a 64 KiB payload budget. Token deltas are filtered out of the logs [S: docs/internals/providers.md:146-155].
- **Adapter output events (provider-neutral).** `app_thread.created`, `provider_session.updated`, `provider_thread.updated`, `provider_turn.updated`, `node.updated`, `subagent.updated`, `message.updated`, `turn_item.updated`, `command_output.delta` (unpersisted), `runtime_request.updated`, `plan.updated`, and `turn.terminal`, which comes in a completed/interrupted/cancelled variant and a failed variant with `threadDisposition: reusable|broken` [S: ProviderAdapter.ts:79-167].
  - Almost all of these are whole-entity upserts ("X.updated"), not deltas.
  - Streaming text is buffered and re-emitted as the full accumulated text about every 50 ms [S: Adapters/ProviderTextDeltaCoalescer.ts:40-80; ClaudeAdapterV2.ts:6853].
- **Domain events (persisted).**
  - `thread.*` (lifecycle plus `runtime-mode-updated`, `interaction-mode-updated`, `model-selection-updated`, `provider-switched`).
  - `run.created/updated`, `run-attempt.*`, `node.updated`, `message.updated`, `turn-item.updated`, `runtime-request.updated`, `plan.updated`.
  - `checkpoint.captured`, `checkpoint.rollback-requested`, `provider-session.attached/detached/updated`, `provider-thread.updated`, `provider-turn.updated`, `context-transfer.*`, `subagent.updated` [S: packages/contracts/src/orchestrationV2.ts:1689-1833].
  - `StoredEvent = {sequence, commandId|null, event}` [S: orchestrationV2.ts:2084-2088].
- **Turn item types (the UI timeline).** user_message, assistant_message, reasoning, command_execution, file_change, file_search, web_search, dynamic_tool, approval_request, user_input_request, proposed_plan, todo_list, checkpoint, compaction, subagent, run_interrupt_request/result, error, system_notice, handoff, fork, and others [S: orchestrationV2.ts:1414-1629].
- **Graph model.** AppThread contains Runs (counted user turns, with status queued/starting/running/waiting/completed/interrupted/failed/cancelled/rolled_back). Each Run holds an ExecutionNode tree (tool, approval, subagent). ProviderThread and ProviderTurn are refs only: "App ids are primary. Provider ids are refs." Only completion of the root run completes a user turn [S: docs/orchestration-v2/README.md:24-40,64-77; core-graph-and-data-model.md:177-200]. Probe-derived facts:
  - `turn/completed` is the authoritative terminal event, not `thread/status/changed`.
  - Interrupt is acknowledged first, and the terminal event arrives later.
  - A subagent's turn can complete before its parent's [S: README.md:85-94].
- **Event sourcing.**
  - **Log and transaction.** The event log is the source of truth. The Orchestrator serializes commands and decides events with no I/O. `EventSink` commits, in one SQLite transaction, the events, the persisted projections, the command receipt and the outbox effects. Subscribers see events only after commit [S: docs/internals/overview.md:53-61; apps/server/src/orchestration-v2/EventSink.ts:69-196].
  - **Effects.** `EffectWorker` claims outbox effects and runs them, then feeds results back as events. Effect types include `provider-turn.start`, `.interrupt`, `.steer`, `.restart`, `runtime-request.respond`, `provider-thread.rollback` and `checkpoint.capture` [S: apps/server/src/orchestration-v2/EffectOutbox.ts:34-120].
  - **Ack and recovery.** A command ack means the intent committed, not that the provider acted. Effects tied to a lost provider process are retired on recovery rather than replayed [S: overview.md:63-67].
  - **Conditional writes.** `writeIfRunCurrent` and `writeIfProviderThreadOwner` act as optimistic guards, so late events from a stale attempt cannot clobber a newer one [S: EventSink.ts:94-125].
- **State rebuild.** Projections are persisted in the same transaction. Replay must stay decodable across schema versions, and unknown event types are skipped while the cursor still advances [S: overview.md:69-71; orchestrationV2.ts:3578-3609].

## 3. Client protocol

- **Transport.** Effect RPC (`effect/rpc`) over WebSocket at `/ws`, JSON serialization [S: apps/server/src/ws.ts:108,3311,3344-3379]. The schema lives in `packages/contracts/src/rpc.ts` (2,121 lines), with streams declared via `stream: true` [S: rpc.ts:676-680].
- **Orchestration methods.**
  - `orchestration.dispatchCommand` (all mutations).
  - `subscribeShell` (thread list) and `subscribeThread` (one thread's detail).
  - `subscribeCommandOutput` (unpersisted terminal tail for one expanded tool row).
  - `getTurnDiff`, `getFullThreadDiff`, `getThreadProjection`, `getTurnItem` [S: orchestrationV2.ts:3286-3306].
- **Subscribe and catch up.**
  - **Request.** `subscribeThread{threadId, afterSequence?, requestCompletionMarker?, acceptBoundedSnapshot?, ...}` [S: orchestrationV2.ts:3501-3510].
  - **Stream items.** `snapshot{snapshotSequence, projection, historyCursor?, hasMoreHistory?}`, `event{sequence, event}`, `synchronized` (end-of-catch-up marker) and `unknown-event` [S: orchestrationV2.ts:3611-3634].
  - **Server logic.** With `afterSequence`, the server reads highWater. It falls back to snapshot-then-live if `afterSequence > highWater`, if replay exceeds 128 events or 1 MiB, or if a create event is in range. Otherwise it streams the replay, then `synchronized`, then live from highWater. It subscribes before reading, and clients dedupe overlap by sequence [S: apps/server/src/ws.ts:786-990; orchestration-v2/ThreadStream.ts:15-20,94-112].
  - **Client side.** The client skips `item.sequence <= lastSequence` [S: packages/client-runtime/src/state/threads.ts:469-489]. It caches projection and cursor together, and only after an update finishes, so a cancelled update cannot advance the cursor [S: threads.ts:255-260; docs/internals/connection-runtime.md:106-109].
- **Live coalescing.** Within a 50 ms window, superseded `message.updated` and running `turn-item.updated` events for the same entity are dropped. The survivor keeps its original sequence position [S: orchestration-v2/ThreadLiveEventCoalescer.ts:18-60].
- **Reconnect.**
  - **Supervisor.** One owns retry with jittered exponential backoff (cap 5 min). Auth and offline failures wait for a wakeup instead of retrying. Foregrounding probes before reconnecting [S: docs/internals/connection-runtime.md:9-26].
  - **Readiness.** A session is "ready" only after the initial server config arrives. Transport health and data freshness are tracked separately [S: connection-runtime.md:48-60].
  - **Mutations.** Not replayed automatically. Idempotency comes from the client-supplied `commandId` plus server receipts. A duplicate returns the same receipt and last sequence [S: connection-runtime.md:111-116; docs/orchestration-v2/README.md:108].
- **Per-thread streams.** Streams are per thread, so a client pays only for what it views. The shell stream is separate and trimmed: idle subagents and settled threads older than the newest 25 are left out [S: overview.md:16-19; connection-runtime.md:62-74].

## 4. Interaction features

- **Approvals.**
  - **Request.** The Claude `canUseTool` callback builds a `RuntimeRequest` plus an approval node and turn item, emits them, and parks on an Effect `Deferred` in an in-memory `pendingRuntimeRequests` map. It also honors the SDK abort signal [S: ClaudeAdapterV2.ts:9174-9410].
  - **Response.** The client dispatches `runtime-request.respond{requestId, decision, feedback?, answers?}` [S: orchestrationV2.ts:3090-3098]. The resulting outbox effect calls `adapter.respondToRuntimeRequest`, which completes the Deferred [S: ClaudeAdapterV2.ts:10685-10725].
  - **Decisions.** accept, acceptForSession, acceptAlways, decline, cancel [S: packages/contracts/src/providerPolicy.ts:50-56]. Native option IDs must survive normalization [S: docs/internals/providers.md:128-131].
  - **`responseCapability`.** `live{providerSessionId}` (an RPC response is pending), `message` (answer by sending a new user message, as with Codex async questions), or `not_resumable{reason}` [S: orchestrationV2.ts:1080-1104]. Message-type requests survive a turn ending, a provider exit and a server restart [S: providers.md:106-118].
  - **Text reply.** While a Claude approval is pending, a typed reply declines it with feedback [S: docs/user/permission-modes.md:39-40].
- **User input.** Claude `AskUserQuestion` becomes `user_input` requests with answers [S: ClaudeAdapterV2.ts:9227-9260]. `thread.user-input.dismiss` dismisses one [S: orchestrationV2.ts:3100].
- **Interrupt.** `run.interrupt{runId, holdQueue?}` [S: orchestrationV2.ts:3041-3047] creates a `provider-turn.interrupt` effect, which calls Claude `query.interrupt()` or Codex `turn/interrupt` [S: ClaudeAdapterV2.ts:1127; CodexAdapterV2.ts:2459]. `thread.stop` also stops delegated tasks [S: orchestrationV2.ts:2723-2733].
- **Mid-turn messages.** `message.dispatch.dispatchMode` is one of `steer_active{targetRunId}`, `restart_active{targetRunId}`, `queue_after_active`, `start_immediately` or `defer_start` [S: orchestrationV2.ts:2990-2999].
  - The queue can be managed with `queued-run.reorder/cancel/edit` and `queued-message.promote-to-steer` [S: orchestrationV2.ts:3049-3088].
  - Claude steering pushes a user message with `priority: "now"` into the live query [S: ClaudeAdapterV2.ts:10261-10300].
  - Whether steering is allowed depends on `turns.supportsActiveSteering` [S: ClaudeAdapterV2.ts:372-380].
- **Plan mode.** `interactionMode: default|plan` [S: providerPolicy.ts:34] is set with `thread.interaction-mode.set` [S: orchestrationV2.ts:2942].
  - For Claude, plan mode maps to `permissionMode: "plan"`, and the permission callback is always installed [S: ClaudeAdapterV2.ts:2300-2305,2394-2401]. `ExitPlanMode` gets special handling [S: ClaudeAdapterV2.ts:9210-9214].
  - Plans become `plan.updated` and `proposed_plan` items. "Implement plan" is a `message.dispatch` with `sourcePlanRef` [S: orchestrationV2.ts:2977].
- **Permission modes.** `RuntimeMode = approval-required | auto-accept-edits | auto | full-access`, default `full-access` [S: providerPolicy.ts:25-32]. Each adapter maps the mode to its native setting. For Claude: default, acceptEdits, auto, bypassPermissions, dontAsk, plan, with a fallback when managed settings disable bypass [S: ClaudeAdapterV2.ts:2300-2410].
- **Model and provider selection.** `thread.model-selection.set` and `provider.switch` [S: orchestrationV2.ts:2948,3180]. The adapter's `planSelectionTransition` decides whether the change happens in-session (Claude `setModel`) or needs a restart [S: ProviderAdapter.ts:636-638; ClaudeAdapterV2.ts:1052]. A provider switch keeps the same app thread and attaches a portable context-handoff summary [S: docs/orchestration-v2/README.md:79-81].
- **Checkpoints, diffs and revert.**
  - Checkpoints are hidden Git refs under `refs/t3/checkpoints`, with no commits on the user's branch [S: apps/server/src/checkpointing/Utils.ts:4; overview.md:82-85].
  - Diffs are derived from checkpoints (Codex `turn/diff/updated` is disabled) [S: providers.md:157-159].
  - `checkpoint.rollback{scopeId, checkpointId, restoreFiles?}` [S: orchestrationV2.ts:3106-3112] must also roll back the provider conversation. A provider that cannot do that is rejected before any file changes [S: overview.md:82-86].
  - Run finalization (checkpoint, diff) is a separate milestone from the provider turn ending [S: overview.md:73-80].
- **Terminals.** The server owns the PTYs. History is capped at 5,000 lines or 8 MiB per terminal, and live events carry only new chunks. Query/response escape traffic is stripped from replayed history. Rendering uses `libghostty-vt` [S: docs/internals/terminal-runtime.md:3-44]. Tool output streams through `subscribeCommandOutput` frames (`replace|append`, `truncated`, `running`) [S: orchestrationV2.ts:3315-3323].
- **Outside agents.** `/mcp` exposes orchestration as MCP tools behind its own OAuth plus PKCE audience, with a read-only or runtime-mode ceiling [S: docs/internals/environment-auth.md:42-66].

## 5. Remote access

- **Same execution model on every route.** Direct, Tailscale, SSH and T3 Connect only change how a client reaches the server. The environment ID is stable across routes [S: docs/internals/remote.md:3-24].
- **Pairing.**
  - `t3 serve --host <ip>` then `t3 pair` prints a one-time link or QR code [S: docs/user/remote-access.md:43-65].
  - A hosted pairing URL puts the backend in the query and the secret in the fragment, so the secret never reaches the hosted origin [S: remote.md:76-80].
  - Exchanging the credential can narrow scopes but never widen them [S: environment-auth.md:9-18].
  - Endpoints: `/api/auth/pairing-token`, `/oauth/token`, `/api/auth/websocket-ticket[/:use]`, `/api/auth/clients/revoke` [S: packages/contracts/src/environmentHttp.ts:538-620].
- **WebSocket auth.**
  - **Tickets.** Bearer and DPoP clients mint short-lived WS tickets over HTTP, so long-lived tokens stay out of socket URLs. A DPoP ticket is bound to the client's proof key, and the upgrade carries a fresh proof in the query. Browsers authenticate with a cookie instead [S: environment-auth.md:73-86].
  - **Per-RPC scopes.** A middleware checks each RPC's declared scope before the handler runs. For example, `dispatchCommand` requires `orchestration:operate` [S: environment-auth.md:84-86; apps/server/src/auth/RpcAuthorization.ts:42,216-224].
  - **Credential expiry.** It does not close a healthy socket. Only new HTTP calls and upgrades need fresh credentials [S: connection-runtime.md:34-46].
- **T3 Connect.**
  - Uses Clerk identity and Cloudflare tunnels. The relay brokers a one-time, DPoP-bound bootstrap credential that the client exchanges directly with the environment.
  - The relay never proxies app traffic and never sees session tokens [S: docs/internals/t3-connect.md:1-57].
- **Routes.** Clients keep ordered route lists, preflight each one against the public descriptor before sending credentials, and learn LAN or tailnet routes from the server [S: remote.md:31-55].
- **Version skew.** Clients use capability flags advertised by the server and never assume their own version describes the server [S: remote.md:97-101; overview.md:21-38].

## 6. Headless and containers

- **Headless server.** `t3 serve` runs it "without opening a browser and print[s] headless pairing details". `t3 service install` sets up a background service [S: apps/server/src/cli/server.ts:76-80; README.md].
- **Configuration.** Env config includes `T3CODE_HOME`, `T3CODE_HOST`, `T3CODE_PORT`, `T3CODE_NO_BROWSER`, `T3CODE_BOOTSTRAP_FD` (bootstrap over a file descriptor) and OTLP exporters [S: apps/server/src/cli/config.ts:126-170].
- **Network exposure.** A headless service with no host binds all IPv4 interfaces but drops peers that are not loopback, private or tailnet addresses. This is explicitly not a firewall [S: remote.md:57-64].
- **SSH.** SSH can launch a remote server and forward a port. Cleanup stops only a server that the launcher itself started [S: remote.md:89-95].
- **Containers.** No first-party Dockerfile. The only container story is a devcontainer for contributors, where `vp run dev` prints a pairing URL on forwarded port 5733 [S: docs/internals/devcontainer.md:9]. State lives in SQLite under `T3CODE_HOME` [S: docs/internals/environment-auth.md:116-120]. Containerized deployment is not a design target [I].

## Patterns to copy

1. **One sequenced event log per session, with snapshot-plus-`afterSequence` resume, a bounded-replay fallback and an end-of-catch-up marker.** Our external app will drop connections often (browser tab, mobile). One cursor gives exact catch-up without the runner keeping per-client state. When the client is too far behind (more than 128 events or 1 MiB), send one fresh snapshot instead [S: ws.ts:786-990; ThreadStream.ts:94-112].
   - The log should live in the control plane (dispatch-api) or on a persistent volume, not only in the pod. Pods are ephemeral and t3's SQLite-in-environment assumption does not hold for us [I].
2. **Whole-entity "X.updated" events instead of append deltas.** The runner coalesces streaming text into the full accumulated text every 50 ms, and the server drops superseded updates while keeping sequence positions. Replay becomes idempotent and lossy links become harmless. High-volume stdout goes on a separate unpersisted tail stream [S: ProviderTextDeltaCoalescer.ts; ThreadLiveEventCoalescer.ts:18-60; orchestrationV2.ts:3315-3323].
3. **Commands with a client-generated `commandId`, durable receipts, and "ack = intent committed".** Side effects run from an outbox worker. Reconnect never replays mutations blindly, and a duplicate send returns the original receipt. This fits our split of dispatch-api (accepts and records commands) and runner (performs effects) [S: overview.md:53-67; EffectOutbox.ts:34-120].
4. **First-class `RuntimeRequest` entity with `responseCapability` (`live | message | not_resumable`).** Approvals and questions become persisted rows the remote UI can render after reconnect. In the runner, the adapter parks on an in-memory promise. When the runner or provider dies, the request is marked `not_resumable`, and a stuck spinner can never appear [S: orchestrationV2.ts:1080-1104; ClaudeAdapterV2.ts:9174-9410,10685-10725].
5. **Small adapter interface plus a capability struct.** Open a session that yields an event stream, then call `startTurn`, `steerTurn`, `interruptTurn`, `respondToRuntimeRequest`, `rollback` and `fork`, and declare capability flags. This maps directly onto Claude (Agent SDK), Codex (app-server JSON-RPC) and Kiro or Copilot (likely ACP-ish) inside our runner, and the UI branches on capabilities, not on provider names [S: ProviderAdapter.ts:543-648; ClaudeAdapterV2.ts:353-380].
6. **Explicit `dispatchMode` on every user message (`steer_active | queue_after_active | restart_active | start_immediately`), gated by capability.** This is exactly the "send a message while a turn runs" semantics. It covers Claude (steer now), Codex (`turn/steer`) and weaker CLIs (queue) without guessing [S: orchestrationV2.ts:2990-2999].
7. **App-owned IDs, with provider IDs stored only as refs, and Run separate from ProviderTurn.** Resume after a pod restart or reschedule (new provider session ID, same app thread) becomes a re-attach instead of an identity change. Only completion of the root run ends a user-visible turn [S: docs/orchestration-v2/README.md:33-40].
8. **Two orthogonal mode axes, `runtimeMode` (approval policy) and `interactionMode` (default or plan), mapped per adapter, with in-session vs restart switches decided by `planSelectionTransition`.** This gives clean UI controls for plan mode and permission level across four CLIs [S: providerPolicy.ts:25-36; ClaudeAdapterV2.ts:2300-2410].
9. **Short-lived WebSocket tickets minted over authenticated HTTP, plus a per-RPC required scope checked in middleware.** This fits an ingress-exposed dispatch-api: long-lived tokens never appear in WS URLs, and read-only observers can be separated from operators. DPoP binding is a cheap upgrade if we later allow untrusted networks [S: environment-auth.md:73-86; RpcAuthorization.ts:216-224].
10. **Client connection supervisor that owns retry.** It uses jittered backoff, tracks transport health separately from data freshness, and becomes "ready" only after the initial config arrives. This prevents a thundering herd of reconnects after a dispatch-api rollout [S: connection-runtime.md:9-60].
11. **Optional: checkpoints as hidden Git refs (`refs/t3/checkpoints/...`), with diffs derived from them.** This gives provider-independent diff and revert in the sandbox workspace, and a revert is refused when the provider cannot roll back its conversation [S: checkpointing/Utils.ts:4; overview.md:82-86].

## Patterns to avoid, or that do not fit

- **"The environment server owns everything, including durable state in local SQLite."** In t3 the machine that runs the provider also holds the log and the auth database. Our pods are disposable and multi-tenant, so durable state and auth belong to the control plane, and the runner should be a stateless effect executor plus event emitter [S: environment-auth.md:116-120] [I].
- **Effect-TS RPC as the wire protocol.** It is strongly typed but ties every client to Effect's RPC framing. For an external app, use a plain documented WebSocket/JSON (or SSE plus POST) schema with the same snapshot/event/synchronized shapes [S: ws.ts:108,3344] [I].
- **T3 Connect relay (Clerk plus Cloudflare tunnels plus Durable Objects), LAN or tailnet route learning, the private-IP listener heuristic.** These solve reaching a laptop behind NAT. We already have a cluster ingress and the control plane in between [S: t3-connect.md; remote.md:31-64].
- **Pairing links and QR codes as the main identity model.** This is single-user, device-centric auth. We need org or user identity from our own IdP. Scoped sessions and narrowing token exchange are still worth borrowing [S: environment-auth.md:9-18].
- **Default `full-access` runtime mode and `filesystem:read` of any path the server user can read.** These are fine on a personal machine but too wide for multi-tenant sandboxes. Default to supervised mode and keep the filesystem scoped to the workspace [S: providerPolicy.ts:32; environment-auth.md:127-134].
- **11k-line per-provider adapters (Claude 10,972 lines, Codex 7,445).** They chase every native nuance (subagents, `/goal`, PDF budgets, skills). Start with the minimal interface surface plus capability flags and grow only on demand [S: wc of Adapters/*.ts] [I].
- **Provider install and update management, plus account and profile isolation across instances on one host.** Our sandbox image pins the CLI versions, and credentials come from our credential-broker [S: providers.md:39-102].
- **Desktop keep-alive mounting of all running threads, Electron pre-ready and native-module rules, guest links.** These are product-specific to t3's surfaces [S: connection-runtime.md:97-104; overview.md:108-124].
