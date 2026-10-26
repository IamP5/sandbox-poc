# ACP as the single live-interaction protocol: research (as of 2026-10-25)

Tags: [S: url-or-path] sourced, [O] observed by reading package files (nothing was run), [I] inferred.
Scratch copies of packages: `/private/tmp/claude-501/-Users-tuba-Dev-projects-agent-sandbox/be127ea9-73f1-4faa-82f5-6a9b8e4ce475/scratchpad/src/acp/` (`sdk/`, `cla/`, `cdx/`, `csdk/`, `cxsdk/`, `cpsdk/`, `rfds/`, `registry.json`). Paths below written as `acp/...` are relative to that folder.

## TL;DR

- ACP v1 (protocolVersion 1, schema v1.26.0, 2026-10-16) covers the basics well: streaming text, thoughts, tool calls with diffs, permission prompts, cancel, modes, model selection through config options, load/resume/list/fork, usage, compaction. [S: acp/sdk/package/schema/v1/schema.json; gh releases agentclientprotocol/agent-client-protocol]
- It does **not** standardize mid-turn steering, prompt queueing, plan approval, multi-client attach, missed-event replay, hooks, or rewind. Each adapter fills those with its own `_meta` keys and `_`-prefixed methods, and the vendors do not agree on them (`_session/steering` for Claude and Codex, `_session/steer` for Kiro, nothing for Copilot).
- Remote transport is not stable. The Streamable HTTP + WebSocket RFD is "Active". The TS SDK 2.0.2 already ships a server and client for it. In v1 there is no in-flight message replay after a reconnect.
- ACP v2 (draft, schema v2.0.0-alpha.9) fixes the turn model: `session/prompt` returns on insertion, `state_update` reports running/idle/requires_action, `session/resume` gets `replayFrom`, subagents are baseline. It also **removes** client `fs/*` and `terminal/*`. Only the Claude adapter speaks v2 today.
- Adapter quality is uneven. Claude (0.95.0) is very mature. Codex (2.2.2, now a TS wrapper over `codex app-server`) is good. Kiro V3 is decent. Copilot `--acp` is public preview with open regressions: permission prompts are auto-approved again, no steering, no usage reporting.
- Recommendation: use **ACP inside the pod only**, with the runner acting as the ACP client over stdio. Do not run ACP end to end to the browser. Keep a native fallback per vendor where ACP is weak (Codex app-server, Copilot SDK). Details in section 6.

## 1. ACP spec

**Governance and versions.** Repo `agentclientprotocol/agent-client-protocol` (4.5k stars, pushed 2026-10-25). Latest releases on 2026-10-16: `v1.12.0` (Rust crate), `schema-v1.26.0`, `schema-v2.0.0-alpha.9` [S: `gh api repos/.../releases`]. The TS SDK is `@agentclientprotocol/sdk` 2.0.2 (2026-10-23). It is maintained by Ben Brandt, Agustin Gomes and Conrad Irwin (Zed) [O: `npm view`]. The SDK has four entrypoints: stable v1, `/unstable` v1, `/experimental/v2`, and `/experimental/v2/unstable`. "SDK package versions and ACP protocol versions are independent" [S: acp/sdk/package/MIGRATION_STABLE_UNSTABLE.md]. `ProtocolVersion` is an integer that is "only bumped for breaking changes" [S: schema.json `ProtocolVersion`]. In practice everyone negotiates 1 [S: https://kiro.dev/docs/cli/v3/acp-migration/].

**Transport.** Newline-delimited JSON-RPC 2.0 over stdio. Agents "SHOULD support stdio whenever possible", and Streamable HTTP is listed as "draft proposal in progress" [S: https://agentclientprotocol.com/protocol/transports]. See section 4 for remote.

**Methods in the v1 stable schema** [O: `x-method` values extracted from acp/sdk/package/schema/v1/schema.json]:

| Direction | Methods |
|---|---|
| Client to agent | `initialize`, `authenticate`, `logout`, `session/new`, `session/load` (cap `loadSession`), `session/resume`, `session/list`, `session/close`, `session/delete`, `session/prompt`, `session/set_mode`, `session/set_config_option`, notification `session/cancel`, `$/cancel_request` |
| Agent to client | `session/request_permission` (baseline), `fs/read_text_file`, `fs/write_text_file`, `terminal/create\|output\|release\|wait_for_exit\|kill`, `elicitation/create`, notifications `session/update` and `elicitation/complete` |
| v1 unstable only | `session/fork`, `providers/list\|set\|disable`, `mcp/message` (MCP over ACP) [O: schema.unstable.json] |

- There is no `session/set_model` in the stable schema. Model, effort and mode are `SessionConfigOption`s with categories `mode`, `model`, `model_config`, `thought_level`. Category names starting with `_` are free for custom use, and all others are reserved [O: schema `SessionConfigOptionCategory`]. Kiro moved from `session/set_model` (CLI v2) to `session/set_config_option` with `configId:"model"` (V3) [S: kiro acp-migration].
- `session/update` kinds in v1 stable: `user_message_chunk`, `agent_message_chunk`, `agent_thought_chunk`, `tool_call`, `tool_call_update`, `plan`, `available_commands_update`, `current_mode_update`, `config_option_update`, `session_info_update`, `usage_update`, `notice`, `compaction_update`, `compaction_summary_chunk`. Unstable adds `plan_update`, `plan_removed`, `subagent_update`, `session_message(_chunk)` [O].
- Tool call content is `content`, `diff`, or `terminal`. `ToolKind` is read/edit/delete/move/search/execute/think/fetch/… Permission options are `allow_once`, `allow_always`, `reject_once`, `reject_always`. Stop reasons are `end_turn`, `max_tokens`, `max_turn_requests`, `refusal`, `cancelled` [O: schema].
- Turn usage on the prompt response, session fork, subagents, and plan operations all require `/unstable` [S: MIGRATION_STABLE_UNSTABLE.md].

**Extension mechanism.** `_meta` on every type, custom methods prefixed with `_`, and custom capabilities advertised in `initialize` [S: https://agentclientprotocol.com/protocol/overview]. v2 unions accept unknown variants whose tag starts with `_` [S: acp/sdk/package/README.md]. A Proxy-chains RFD (Draft) defines ACP proxies "that sit between a client and an agent". That is exactly the role our runner would play [S: acp/rfds/proxy-chains.mdx].

**RFD status** [S: docs/docs.json in the spec repo]:
- Completed: session-config-options, session-list, session-resume, session-close, session-delete, session-usage, session-compaction, session-notices, message-id, elicitation, request-cancellation, acp-agent-registry, auth-methods, logout.
- Active: streamable-http-websocket-transport, subagents, client-system-prompt, mcp-over-acp, plus all v2 RFDs.
- Draft: session-fork, proxy-chains, plan-operations, end-turn-token-usage, diff-delete.

**What v1 cannot express for a full Claude Code / Codex UX:**
1. *Steering (a message sent mid-turn).* There is no standard method. Adapters use the extension `_session/steering`, advertised as `InitializeResponse._meta.steering.supported` [O: acp/cla/package/dist/acp-agent.js:244-249, 1439]. Kiro uses `_session/steer` with `steering_queued`/`steering_injected`/`steering_cleared` updates [S: kiro acp-migration].
2. *Queued prompts.* v1 `session/prompt` spans the whole turn, so a second prompt has undefined semantics. Claude advertises `_meta.claudeCode.promptQueueing:true` [O: acp-agent.js:~1383]. The v2 RFD says "This RFD does not specify queueing, steering, or whether agents insert new prompts while busy" [S: acp/rfds/v2-prompt.mdx].
3. *Plan approval.* There is no plan-approval request type. Claude's `ExitPlanMode` arrives as an ordinary `session/request_permission`, and the approved plan is then published as a plan update [O: acp/cla/package/dist/exit-plan.js].
4. *Subagents* are unstable in v1 and baseline in v2.
5. *Multi-client attach* is not defined. v2 only "provides a more flexible foundation" for multi-client replay [S: v2-prompt.mdx].
6. *Missed events after a reconnect.* "In-flight messages are not replayed" in v1 [S: acp/rfds/streamable-http-websocket-transport.mdx].
7. *Hooks* are not represented (Codex adds `_codex/hooks/list|trust` [O: acp/cdx/package/dist/index.js:39927]). *Rewind/checkpoints* and an *aggregated turn diff* are absent too. Diffs are per tool call only.
8. *Slash commands* are advertised (`available_commands_update`) but run as prompt text. Copilot's picker commands come back as plain text, and TUI commands such as `/diff` and `/undo` do not work over ACP [S: https://docs.github.com/en/copilot/reference/acp-server].
9. *Background tasks*, *goals*, and *structured failures* are all vendor `_meta`. Codex and Claude carry many JetBrains "AIR" extensions (`_meta.jetbrains.air.*`) [O: both READMEs].

**v2 draft (alpha.9) changes that matter to us** [O: acp/sdk/package/schema/v2/*.json; S: acp/rfds/v2-*.mdx]:
- `session/prompt` responds once the message is inserted and returns `messageId`. `state_update` (`running`/`idle`/`requires_action` + `stopReason` + `usage`) replaces the end-of-turn response. Agents can start work on their own initiative.
- `session/load` is merged into `session/resume` with `replayFrom:{type:"start"}`.
- The client `fs/*` and `terminal/*` methods are removed because they were "not widely adopted". They are replaced by agent-owned, display-only `terminal_update`/`terminal_output_chunk` [S: acp/rfds/v2-client-filesystem-terminal-capabilities.mdx].
- `session/set_mode` is removed. Mode becomes a config option.
- v2 is explicitly experimental: "wire protocol and these SDK APIs may change incompatibly in any release" [S: acp/sdk/package/README.md].

## 2. Vendor adapters

| Agent | Package / command, version, date | Maintainer | Built on | Maturity |
|---|---|---|---|---|
| Claude | `@agentclientprotocol/claude-agent-acp` 0.95.0, 2026-10-23 (bin `claude-agent-acp`) | ACP org (ex-Zed). `zed-industries/claude-code-acp` now redirects there. Old npm names `@zed-industries/claude-code-acp` 0.16.2 and `claude-agent-acp` 0.23.1 stopped on 2026-03-26 | `@anthropic-ai/claude-agent-sdk` 0.3.309 + ACP SDK 2.0.1 [O: package.json] | High: 2.7k stars, 248 releases since 2026-03-26 [O: gh, npm time] |
| Codex | `@agentclientprotocol/codex-acp` 2.2.2, 2026-10-10 | ACP org. The old Rust `zed-industries/codex-acp` is **archived** (last push 2026-07-22) [O: gh] | Spawns **`codex app-server`** and translates it; bundles `@openai/codex` ^0.160.1, ACP SDK ^1.5.0 (v1 only) [S: README; O: package.json] | Medium-high: 487 stars, active daily |
| Copilot | `copilot --acp [--stdio\|--port N]`, `@github/copilot` 1.0.103 | GitHub | native | "public preview and subject to change" [S: docs.github.com acp-server]. Many open ACP bugs (below) |
| Kiro | `kiro-cli acp [--agent X]`, CLI V3 (default since 2.x) | AWS/Kiro | native | V3 ACP documented, page updated 2026-10-09 [S: kiro acp-migration]. **Not in the ACP registry** [O: registry.json] |
| Gemini | `gemini --acp`, `@google/gemini-cli` 0.65.0 | Google | native (the original reference agent) | Listed in the registry with args `["--acp"]`. The flag is no longer `--experimental-acp` [O: registry.json] |

The ACP registry is at `https://cdn.agentclientprotocol.com/registry/v1/latest/registry.json`. It lists 43 agents, including claude-acp 0.95.0, codex-acp 2.2.2, github-copilot-cli 1.0.103, gemini 0.65.0, cursor, opencode, goose, junie and amp, and gives an npx or binary distribution for each [O: fetched 2026-10-25; S: https://agentclientprotocol.com/get-started/registry].

**Claude adapter feature mapping** [O: acp/cla/package/README.md, dist/*.js]:
- Capabilities: `loadSession` plus session `list/resume/close/delete/fork/additionalDirectories/systemPrompt` [O: acp-agent.js:1371-1404].
- Modes `default`, `acceptEdits`, `plan`, `auto`, `bypassPermissions`, `dontAsk`, with the mode exposed as a config option (`session-mode.js`). Model and effort are config options (`session-model.js`, `session-effort.js`).
- Permission requests through `canUseTool`. `AskUserQuestion` becomes an ACP form elicitation when the client advertises `elicitation.form` (acp-agent.js:7779).
- Steering through `_session/steering` (v1 only). `_session/async_task/stop` stops background tasks. `usage_update`, `compaction_update`, TodoWrite shown as `plan`, nested subagent child sessions, replay on load.
- It serves both v1 and v2 (`CLAUDE_AGENT_ACP_PROTOCOL=auto|v1|v2`). "Steering and the AIR extensions are v1 only for now" [S: README].
- Escape hatch: `_meta.claudeCode.options` passes SDK options through [S: README].
- The built-in tools read and write the agent host's disk. No tool routes through client `fs/*` or `terminal/*`: `tools.js` does not reference them, and `readTextFile` exists only as a pass-through API [O: grep].

**Codex adapter mapping** [O: acp/cdx/package/dist/index.js]:
- ACP calls map onto app-server as follows: prompt to `turn/start`, cancel to `turn/interrupt`, `_session/steering` to `turn/steer`, load/resume to `thread/resume`.
- Events consumed include `turn/diff/updated`, `thread/tokenUsage/updated`, `item/*/requestApproval`, and `item/tool/requestUserInput`.
- Plan mode is a config option `collaboration_mode` = `default|plan`. Its `category:"collaboration_mode"` is not `_`-prefixed, which breaks the spec rule for custom categories [O: index.js:34455-34470].
- Modes: `read-only`, `workspace-write`, `agent`, `agent-full-access` [S: README]. Auth: ChatGPT login, API key, or a "custom OpenAI-compatible gateway" [S: README].

**Copilot `--acp` gaps** (all open on 2026-10-25 unless noted) [S: `gh search issues --repo github/copilot-cli acp`]:
- #4537: auto-approves tool calls again; `session/request_permission` not sent since 1.0.81 (a regression of #845, which was closed 2026-01-02).
- #5198: no mid-turn steering, although the SDK has `mode:"immediate"`.
- #4555: `session/prompt` aborts the session and cancels background sub-agents.
- #4880: the model list is not exposed as a config option (`session/new` returns only mode and allow_all).
- #4233 and #4363: no `usage_update` and no cost reporting.
- #3256: no `session/fork`. #4106: subagent output is flattened into the parent stream.
- #3161: enterprise authentication is not supported.
- `session/new` cannot set tools or effort; those are server-wide flags [S: docs.github.com acp-server].

**Kiro V3** [S: https://kiro.dev/docs/cli/v3/acp-migration/]:
- Supports `session/new|list|load|fork|prompt|cancel|set_mode|set_config_option`, `session/request_permission` with `_meta.kiro.consent`, and steering through `_session/steer`.
- Usage through `_kiro/account/getUsage` and compaction through `_kiro/session/compact`. Optional methods are advertised in `agentCapabilities._meta.kiro.extensionMethods`.
- No subagent capability. No `fs` or `terminal` either; the only client capability it names is `_meta.kiro.openExternalUrl`.
- It still needs `KIRO_API_KEY` and egress to Kiro and AWS [S: docs/research/08-agent-clis.md].

## 3. Native SDK alternatives (what you get beyond ACP)

**Claude Agent SDK** (`@anthropic-ai/claude-agent-sdk` 0.3.310, 2026-10-23) [O: acp/csdk/package/sdk.d.ts:2915-3295]:
- `Query` has `interrupt()`, which returns `still_queued` uuids, plus `setPermissionMode()`, `setModel()`, `setMaxThinkingTokens()`, `streamInput()` for streaming input, mid-turn messages and priority, `stopTask(taskId)`, `rewindFiles(userMessageId)`, `supportedModels()`, and `mcpServerStatus()`.
- `PermissionMode` is `default|acceptEdits|bypassPermissions|plan|dontAsk|auto` (sdk.d.ts:2548). The `canUseTool` callback covers ExitPlanMode and AskUserQuestion. Hooks are in-process callbacks.
- Beyond ACP you get: hook callbacks, rewind, a typed SDKMessage stream that includes `total_cost_usd`, and no translation layer. The ACP adapter is itself a 1:1 consumer of this SDK, so ACP can only show a subset of it [I].
- Also present: `/browser` and `/bridge` entrypoints (`@alpha`) that speak SSE/WebSocket to Anthropic's hosted "CCR" session endpoints, with sequence-number resume (`getSseLastSequenceNum`, `initialSequenceNum`) [O: acp/csdk/package/browser-sdk.d.ts, bridge.d.ts]. That is a remote-attach design, but it is bound to Anthropic's hosted service and unusable for our pods [I].

**Codex app-server** (`codex app-server`, `@openai/codex` 0.164.0):
- Primitives are thread, turn and item. Methods: `thread/start|resume|fork|unsubscribe|rollback|compact/start`, `turn/start` (accepts `collaborationMode`), `turn/steer`, `turn/interrupt`, `review/start`, `model/list`, `collaborationMode/list`.
- Approvals arrive as server requests `item/commandExecution/requestApproval` and `item/fileChange/requestApproval`, with decisions `accept|acceptForSession|decline|cancel`.
- Events: `item/agentMessage/delta`, `turn/diff/updated` (an aggregated unified diff for the turn), `turn/plan/updated`, `thread/tokenUsage/updated`.
- Threads are subscribed per connection. After the last subscriber leaves, a thread stays loaded for a 30-minute grace period, and `codex --remote` attaches the TUI to a running server.
- Transports: stdio, `--listen ws://IP:PORT`, or `unix://`. "WebSocket transport is experimental and unsupported", and non-loopback listeners allow unauthenticated connections by default.
- `generate-ts` and `generate-json-schema` emit a schema matched to the version that generated it.
- [S: https://learn.chatgpt.com/docs/app-server (redirect from developers.openai.com/codex/app-server)]

**Codex SDK** (`@openai/codex-sdk` 0.164.0): it "wraps the `codex` CLI… exchanges JSONL events over stdin/stdout". It uses `exec --experimental-json` and offers only `run`/`runStreamed`, `resumeThread`, an `AbortSignal`, and an `approvalPolicy` setting. There is no interactive approval callback [S: acp/cxsdk/package/README.md; O: dist/index.d.ts:178-288]. It is not suitable for a live human UX.

**Copilot SDK** (`@github/copilot-sdk` 1.0.26, 2026-10-25): JSON-RPC to the Copilot runtime over `forStdio`, `forTcp`, `forUri(url,{connectionToken})`, or in-process FFI. It also has a multi-user `mode:"empty"`. Session calls: `send({mode:"enqueue"|"immediate"})` (immediate steers the active run), `abort()`, `setModel()`, `onPermissionRequest`, `onUserInputRequest`, `resumeSession()`, and a typed event schema [S: acp/cpsdk/package/README.md:250-741]. It is strictly richer than Copilot's ACP today [I].

## 4. Remote ACP and who serves fs/* and terminal/*

**Spec.** RFD "Streamable HTTP & WebSocket Transport" (Active; moved there 2026-07-02 "to reflect current Transports Working Group focus") [S: acp/rfds/streamable-http-websocket-transport.mdx]:
- A single `/acp` endpoint. `POST` carries client messages and returns 202, except `initialize`, which returns 200 with `Acp-Connection-Id`.
- `GET` opens SSE streams: one connection-scoped stream, plus one per session keyed by `Acp-Session-Id`. A `GET` with `Upgrade: websocket` switches to WebSocket.
- HTTP/2 is required. Clients "MUST support both" profiles and MUST honor cookies for sticky sessions.
- v1 guarantees: "Sessions survive disconnects… resume it via `session/load`", but reconnect, liveness and replay are "the implementer's responsibility". Message IDs, `Last-Event-ID` resumability and keepalive are deferred to v2.

**SDK.** `@agentclientprotocol/sdk` 2.0.2 already ships `transports/server.js` (`AcpServer`: "ACP server transport for Streamable HTTP and WebSocket connections"), `ws-server.js`, `http-stream.js` (`createHttpStream`, with a cookie store and HTTP 409 handling for session reattach), `sse.js`, and `ws-stream.js` [O: acp/sdk/package/dist/transports/*.d.ts]. None of the four vendor agents serves HTTP or WS themselves. Copilot has raw TCP (`--port`, binds 127.0.0.1, multiple connections) [S: docs.github.com acp-server]. Codex app-server has its own non-ACP WS transport.

**Community bridges** (stdio-to-WebSocket) [S: web search 2026-10-25]:
- `@rebornix/stdio-to-ws` (used by acp-ui, with `--persist` and `--grace-period`).
- `yellowlm/remote-acp-bridge` (authenticated WS to a server that spawns the agent), `aptove/bridge`, `acp2web`.
- formulahendry/acp-ui: a web client. Browsers cannot set WS headers, so the Bearer token goes in the WS subprotocol. On web and mobile, `fs/*` is advertised false and requests get `-32601` [S: https://github.com/formulahendry/acp-ui].
- A Copilot-extensions issue notes a contradiction in the draft: sessions "survive disconnects", but WS disconnect or DELETE cleans them up [S: https://github.com/ThomasMichon/copilot-extensions/issues/6908].

**fs/* and terminal/* when the client is remote.**
- These methods make the *agent* ask the *client* to read or write files and run terminals. They were designed for IDE buffers.
- In our topology the files are in the pod. If the browser were the ACP client, it would have to advertise `fs:false, terminal:false`, which is what acp-ui does.
- That loses nothing, because the Claude adapter and the native CLIs (Codex app-server, Copilot, Kiro) run tools against their own host's filesystem and shell anyway [O: Claude adapter grep; S: Kiro page names no fs/terminal; I for Copilot].
- If the pod-side runner is the ACP client, it *could* serve `fs/*` from the pod for audit or interception, but no current adapter routes its tools through it [I]. v2 deletes the surface entirely [S: v2 RFD].
- Conclusion: `fs/*` and `terminal/*` are irrelevant to us. Advertise them false. File diffs reach the UI through `tool_call` `diff` content, not through `fs/*`.

## 5. Licensing and ToS (only what the sources state)

- Claude Agent SDK overview: "Unless previously approved, Anthropic does not allow third party developers to offer claude.ai login or rate limits for their products, including agents built on the Claude Agent SDK. Use the API key authentication methods… instead." Use is governed by the Commercial Terms, and branding rules forbid calling the product "Claude Code" [S: https://code.claude.com/docs/en/agent-sdk/overview].
- The Claude ACP adapter still advertises a "Claude Subscription" terminal-login method (`claude-ai-login`, `auth login --claudeai`) unless it is hidden [O: acp-agent.js:1334-1366; `hide-claude-auth.js`]. For a hosted product, hide it and use API keys or the gateway [I].
- Adapter licenses are Apache-2.0 (Claude adapter) [O: README]. codex-acp's repo license metadata is "NOASSERTION" in the GitHub API, while its README states Apache-2.0 for contributions [O].
- No ToS text was found in the sources read about ChatGPT-plan login through codex-acp, Copilot over ACP, or Kiro keys. Not researched further.

## 6. Verdict: is ACP a good single protocol for us?

Legend: **Y** standard/works, **X** vendor extension (`_meta` or `_method`), **P** partial/limited, **N** no, **?** not verified.
"ACP-generic" means the v1 stable schema.

| Feature | ACP-generic | claude adapter 0.95 | codex-acp 2.2.2 | copilot --acp 1.0.103 | kiro acp V3 | native Claude SDK 0.3.310 | codex app-server 0.164 |
|---|---|---|---|---|---|---|---|
| Streaming text / thoughts | Y | Y | Y | Y | Y | Y | Y |
| Tool calls + status | Y | Y | Y | Y | Y | Y | Y |
| File diffs | Y per tool call | Y (+X AIR patch) | Y (+X) | ? | ? | P (tool input only) | Y + turn-aggregate |
| Human permission prompts | Y | Y | Y | **N** (#4537 regression) | Y | Y `canUseTool` | Y |
| Interrupt / cancel | Y | Y | Y | P (#4555 kills subagents) | Y | Y | Y |
| Message sent mid-turn (steer) | **N** | X `_session/steering` (v1 only) | X `_session/steering` → `turn/steer` | **N** (#5198) | X `_session/steer` | Y `streamInput` | Y `turn/steer` |
| Queued prompts | N (undefined) | X `promptQueueing` | ? | N | X `steering_queued` | Y | ? |
| Plan mode | P (mode/config) | Y mode `plan` | Y config `collaboration_mode` | ? | Y planner via `/plan` | Y | Y `collaborationMode` |
| Plan approval UI | N (generic permission) | P ExitPlanMode as permission | ? | ? | ? | Y | ? |
| Questions to the user | Y elicitation | Y (AskUserQuestion → form) | Y `requestUserInput` | ? | ? | Y | Y |
| Mode / model switch | Y config options | Y | Y | P (#4880 no model option) | Y | Y | Y |
| Resume after reconnect | Y load/resume | Y | Y | P | Y load | P (new process `resume`) | Y `thread/resume` |
| Replay of missed in-flight events | N (v2 planned) | N | N | N | N | N | ? |
| Multi-client attach | N | N | N | P (TCP, undocumented) | N | N | Y per-connection subscribe |
| Subagents | P unstable | Y | Y (negotiated) | N (#4106) | N | Y | Y |
| Usage / cost | Y `usage_update` | Y | Y tokens | **N** (#4233/#4363) | X | Y `total_cost_usd` | Y tokens |
| Compaction | Y | Y | Y | ? | X | Y | Y |
| Hooks | N | P (CLI settings only) | X `_codex/hooks/*` | N | N | Y callbacks | P |
| Rewind / checkpoints | N | N | ? | N | N | Y `rewindFiles` | Y `thread/rollback` |
| Remote transport | P (RFD Active, SDK impl) | stdio | stdio | TCP | stdio | local process | WS (experimental, unauthenticated by default) |

**Gaps that ACP cannot close by itself:**
1. **Steering and queueing are not standardized.** We would code to three dialects (`_session/steering`, `_session/steer`, none) and keep a per-vendor capability table anyway.
2. **No reconnect replay in v1.** The browser drops. Events emitted while it is gone are lost unless something *else* buffers them, and `session/load` replays only the transcript, not live tool or permission state [S: RFD]. We need our own sequenced event log in any case.
3. **No multi-client attach.** One stdio client per agent process. A second viewer, or a reviewer tab, needs a fan-out layer we own.
4. **The v1 turn model fights live UX.** `session/prompt` blocks until end of turn, and background and agent-initiated work is awkward. v2 fixes this, but v2 is alpha and only the Claude adapter speaks it.
5. **The lowest common denominator hides vendor value.** Examples: Codex `turn/diff/updated` and `thread/rollback`, Claude `rewindFiles` and hooks, Copilot `immediate` sends.
6. **Copilot's ACP is not trustworthy for permission gating today** (#4537). A UI that shows an "approve" button the agent never waits for is a safety bug.
7. **Auth and egress are out of scope for ACP.** Kiro still needs a real key and egress. ACP changes nothing in docs/research/08-agent-clis.md's credential findings.

**Recommendation: ACP inside the pod only, behind our own runner protocol.**
- **Pod.** The runner daemon becomes a long-lived ACP *client* over stdio, one agent process per session. This replaces the "spawn per turn + `--resume`" model.
  - The runner advertises `fs:false, terminal:false` and `elicitation.form`. It answers `session/request_permission` by forwarding to the human.
  - It owns policy: auto-deny on timeout, audit rows, gateway credentials.
  - It normalizes vendor extensions (`_session/steering` and `_session/steer` both become our "steer"). It writes every `session/update` to a sequenced, durable per-session event log.
  - This is the RFD's "proxy" role, and the Claude, Codex, Kiro and Gemini adapters all fit it [I].
- **Pod to app.** Use our own WebSocket/SSE protocol with sequence numbers, `Last-Event-ID` resume, multi-viewer fan-out, and a "pending permission" snapshot on attach.
  - Its payloads can *be* ACP `session/update` objects verbatim, so the browser renders ACP shapes. Transport, replay, auth and multiplexing stay ours.
  - Do not expose raw ACP to the browser. The v1 remote transport is a draft, has no replay, has no multi-client, and its auth is ad hoc (WS-subprotocol bearer tokens).
- **Per vendor.**
  - Claude: use `claude-agent-acp` pinned at 0.95.x. It is the most complete ACP agent, and it is the Agent SDK underneath. Switch to the native SDK only if we need hooks or rewind.
  - Codex: `codex-acp` is fine for v1 parity. Keep the option to talk `codex app-server` directly, since codex-acp is a translation of it anyway and app-server has multi-client, aggregate diffs and rollback.
  - Copilot: **do not use `--acp` for gated sessions** until #4537 is fixed. Prefer `@github/copilot-sdk` (`onPermissionRequest`, `immediate`/`enqueue`), or keep it headless-only.
  - Kiro: `kiro-cli acp` V3 is the only live surface, so ACP it is.
- **Track v2.** When v2 and the HTTP/WS transport stabilize, re-evaluate exposing ACP end to end. v2's `state_update`, `messageId`, `replayFrom` and baseline subagents are what a remote live UI needs. Until then, pin `protocolVersion: 1` and `CLAUDE_AGENT_ACP_PROTOCOL=v1` to avoid draft churn [I].

Net: ACP is a good **in-pod normalization layer** for about 80% of the UX (streaming, tools, diffs, permissions, cancel, modes, models, resume). It is not a complete "one protocol". Steering, replay and multi-client must live in our layer, and Copilot needs a native path.
