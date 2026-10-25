# Agent CLIs for headless sandbox runs (as of 2026-10-25)

Tags: [S: url-or-path] sourced, [O] observed by running a command on macOS arm64, [I] inferred.

Versions checked: `@anthropic-ai/claude-code` 2.1.310, `@github/copilot` 1.0.103, `@openai/codex` 0.164.0, Kiro CLI 2.34.0 [O: `npm view <pkg> version`, Kiro `manifest.json`].

"OS" below means the OpenSandbox clone at commit 531700c, `/private/tmp/claude-501/-Users-tuba-Dev-projects-agent-sandbox/a9a02104-3c70-4fb9-8b04-cbc7bfa58ac3/scratchpad/os`. "Fake gateway" means a local HTTP server that logged method, path, auth header prefix and `model`, then returned HTTP 500. It shows exactly what each CLI sends to a custom base URL. Script at `scratchpad/tools/logsrv.py`.

## 1. Claude Code

- **Install.** `npm i -g @anthropic-ai/claude-code` (Node >= 22) [O: package.json `engines`]. OS example uses `npm i -g @anthropic-ai/claude-code@latest` [S: OS/examples/claude-code/main.py:86].
- **arm64.** npm optional deps include `claude-code-linux-arm64` and `claude-code-linux-arm64-musl`, plus x64 and x64-musl [O: `npm view ... optionalDependencies`].
- **Headless argv.** `claude -p "<prompt>"` [S: https://code.claude.com/docs/en/headless].
  - Permissions. `--permission-mode bypassPermissions` or `--dangerously-skip-permissions` [O: `claude --help`]. Both refuse to run as root unless `IS_SANDBOX=1` is set. The binary contains "--dangerously-skip-permissions cannot be used with root/sudo privileges" and an `IS_SANDBOX==="1"` check [O: strings]. OS sets `IS_SANDBOX=1` [S: OS/examples/claude-code/main.py:73]. Without a permission flag, `-p` starts in Manual mode since v2.1.302 and denies anything that needs approval [S: headless doc]. `--permission-prompts none` stops it from waiting on a permission host [S: headless doc].
  - `--bare` skips hooks, plugins, CLAUDE.md and MCP auto-discovery, and accepts only `ANTHROPIC_API_KEY`/apiKeyHelper (no OAuth/keychain) [O: help; S: headless doc]. The docs say it will become the `-p` default [S: headless doc]. `ANTHROPIC_AUTH_TOKEN` still worked under `--bare` against the fake gateway [O].
  - Caps. `--max-turns <n>` works but is hidden from `--help` [O: binary strings, flag accepted]. `--max-budget-usd <amount>` [O: help]. Result subtypes include `error_max_turns` and `error_max_budget_usd` [S: claude-agent-sdk 0.3.310 `sdk.d.ts` SDKResultError].
  - Working dir is the process cwd. `--add-dir` adds more [O: help].
- **Streaming output.** `--output-format stream-json --verbose` gives JSONL. `--include-partial-messages` adds token deltas [S: headless doc]. Shapes [S: `sdk.d.ts`; O: run against fake gateway]:
  - `{"type":"system","subtype":"init","session_id","cwd","model","tools",...}` (a `system/ui_invalidate` line came before it [O]).
  - `{"type":"assistant","message":{content:[{type:"text",text}|{type:"tool_use",id,name,input}|{type:"thinking"}],usage},"parent_tool_use_id","session_id"}`. Messages from subagents carry a non-null `parent_tool_use_id`.
  - `{"type":"user","message":{content:[{type:"tool_result",tool_use_id,content,is_error}]}}`.
  - `{"type":"result","subtype":"success"|"error_during_execution"|"error_max_turns"|"error_max_budget_usd"|...,"is_error","result","num_turns","total_cost_usd","usage","modelUsage","permission_denials","session_id","api_error_status"}`.
  - **Caveat.** On an API failure the result was `subtype:"success"` with `is_error:true`, `api_error_status:500` and exit code 1 [O]. Decide success from `is_error` and the exit code, not from `subtype`.
- **Auth env.** `ANTHROPIC_AUTH_TOKEN` is sent as `Authorization: Bearer`. `ANTHROPIC_API_KEY` is sent as `x-api-key`. `apiKeyHelper` sends both [S: https://code.claude.com/docs/en/llm-gateway-connect.md].
- **Gateway.** `ANTHROPIC_BASE_URL` [S: same]. Against the fake gateway it sent `POST /v1/messages?beta=true` with `Authorization: Bearer <token>`, one request, no other hosts [O]. The gateway must forward `anthropic-version` and `anthropic-beta` verbatim. `/v1/messages/count_tokens` is optional [S: https://code.claude.com/docs/en/llm-gateway-protocol.md]. Set `CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC=1` to stop telemetry, update checks and similar calls to Anthropic and GitHub [S: llm-gateway-connect]. The WebFetch preflight still calls `api.anthropic.com` unless settings have `skipWebFetchPreflight: true` [S: same]. If the gateway rejects beta fields, set `CLAUDE_CODE_DISABLE_EXPERIMENTAL_BETAS=1` [S: same]. `x-claude-code-session-id` arrives on every request and works for per-attempt attribution [S: protocol doc].
- **Resume and follow-up.** `--resume <session_id>` or `--continue` per turn. `session_id` comes from `init` or `result` [S: headless doc; OS/examples/claude-code/main.py:107-113]. `--session-id <uuid>` pre-assigns the id [O: help]. For a live session, `--input-format stream-json --output-format stream-json` keeps the process open and reads user messages from stdin as `{"type":"user","message":{"role":"user","content":"..."},"parent_tool_use_id":null}` [O: help; S: `sdk.d.ts` SDKUserMessage]. This is the only one of the four with a documented stdin follow-up channel on the plain CLI.

## 2. GitHub Copilot CLI

- **Install.** `npm i -g @github/copilot` [O]. OS uses the script `curl -fsSL https://gh.io/copilot-install | PREFIX=... bash` [S: OS/examples/github-copilot-cli-sandbox/main.py:77-82].
- **arm64.** Optional deps include `copilot-linux-arm64` and `copilot-linuxmusl-arm64`, plus x64 and x64-musl [O: npm view].
- **Headless argv.** `copilot -p "<prompt>"` [O: help]. `--allow-all-tools` is "required for non-interactive mode" [O: help]. `--allow-all` (or `--yolo`) also lifts the path and URL checks. `--no-ask-user` removes the ask_user tool. `-C <dir>` sets the working dir. `-s` prints only the reply [O: help]. OS uses `copilot -sp "<prompt>"` [S: OS/examples/github-copilot-cli-sandbox/main.py:89].
  - Caps. `--max-ai-credits <n>` (minimum 30, a soft cap, applies to Copilot billing) [O: `copilot help limits`]. No max-turns flag. `--max-autopilot-continues` exists only for autopilot mode [O: help].
  - `COPILOT_AUTO_UPDATE=false` or `--no-auto-update` stops self-update [O: `copilot help environment`].
- **Streaming output.** `--output-format json` gives JSONL of session events `{type,data,id,timestamp,parentId,ephemeral?}` [O]. Types from the SDK schema [S: `@github/copilot-sdk` 1.0.26 `dist/generated/session-events.d.ts`]:
  - `assistant.message` data has `content`, `messageId`, `model`, `outputTokens`. `assistant.message_delta` carries streaming chunks.
  - `tool.execution_start` data has `toolCallId`, `toolName`, `arguments`. `tool.execution_complete` data has `toolCallId`, `success`, `result`, `error`.
  - `assistant.usage` data has `inputTokens`, `outputTokens`, `cacheReadTokens`, `cost`, `model`.
  - `session.error` data has `errorType`, `message`, `statusCode` [O].
  - The final line is `{"type":"result","sessionId","exitCode","usage":{premiumRequests,totalApiDurationMs,sessionDurationMs,codeChanges}}` [O]. Use `exitCode` for success or failure.
  - `--usage-output-file <f>` also writes final usage as JSON [O: help].
- **Auth env.** Default path uses `COPILOT_GITHUB_TOKEN`, `GH_TOKEN` or `GITHUB_TOKEN`, in that order of precedence [O: help environment]. A fine-grained PAT needs the "Copilot Requests" permission [S: OS/examples/github-copilot-cli-sandbox/main.py:30].
- **Gateway (BYOK).** `COPILOT_PROVIDER_BASE_URL` makes the CLI use that provider instead of GitHub routing, and "GitHub authentication is not required" [O: help environment; S: https://docs.github.com/en/copilot/how-tos/copilot-cli/customize-copilot/use-byok-models]. Related vars:
  - `COPILOT_PROVIDER_TYPE` = `openai` (default), `azure` or `anthropic`.
  - `COPILOT_PROVIDER_BEARER_TOKEN` or `COPILOT_PROVIDER_API_KEY`. `COPILOT_PROVIDER_API_KEY_COMMAND` runs a command per request.
  - `COPILOT_PROVIDER_WIRE_API` = `completions` (default) or `responses`.
  - `COPILOT_PROVIDER_HEADERS`, `COPILOT_MODEL` (required), `COPILOT_PROVIDER_WIRE_MODEL`, `COPILOT_PROVIDER_MAX_PROMPT_TOKENS`.
  - `COPILOT_OFFLINE=true` turns off GitHub auth, telemetry, web tools, the GitHub MCP server and auto-update [O: help environment].
  - With no GitHub token and `COPILOT_OFFLINE=true`, it reached the fake gateway with `Authorization: Bearer <token>` [O]. Paths observed:
    - type `anthropic` with base `.../v1` sent `POST /v1/v1/messages`, so for the anthropic type the base URL must not end in `/v1` [O].
    - type `openai` with base `.../v1` sent `POST /v1/chat/completions` for `completions` and `POST /v1/responses` for `responses` [O].
  - It retried a 500 five times (about 15 s) before `session.error` [O].
  - The model must support tool calling and streaming [S: BYOK doc].
- **Resume and follow-up.** `--resume <sessionId>`, `--continue`, `--session-id <uuid>` [O: help]. `sessionId` is on the final `result` event [O]. `--acp` runs it as an Agent Client Protocol server over stdio for a live multi-turn session [O: help].

## 3. OpenAI Codex CLI

- **Install.** `npm i -g @openai/codex` [O]. OS uses `npm install -g @openai/codex@latest` [S: OS/examples/codex-cli/main.py:88].
- **arm64.** Optional deps include `codex-linux-arm64` and `codex-linux-x64` [O: npm view]. No separate musl package is listed. Whether the Linux binary is static musl was not checked [I].
- **Headless argv.** `codex exec [OPTIONS] "<prompt>"` [O: `codex exec --help`].
  - Permissions. `--dangerously-bypass-approvals-and-sandbox` is "intended solely for running in environments that are externally sandboxed" [O: help]. `-s workspace-write` keeps Codex's own sandbox. The default is read-only. `--full-auto` was removed. `--approve-for-me` routes approvals to automatic review [S: https://learn.chatgpt.com/docs/non-interactive-mode]. Codex's Linux sandbox may not work inside gVisor, so the bypass flag is the practical choice in our container [I].
  - `-C <dir>` sets the working root. `--skip-git-repo-check` is needed outside a git repo. `--ephemeral` skips persisting the session. `--ignore-user-config`, `--output-schema <file>` and `-o <file>` (last message) are also available [O: help].
  - **Stdin caveat.** If stdin is an open pipe, exec appends it to the prompt and waits ("Reading additional input from stdin..."). Run it with `</dev/null` [O: a run hung until stdin was closed].
  - Caps. No max-turns or budget flag [O: help].
- **Streaming output.** `--json` gives JSONL [O: help]. Event and item types [S: https://github.com/openai/codex/blob/main/codex-rs/exec/src/exec_events.rs; O]:
  - `thread.started{thread_id}`, `turn.started`, `turn.completed{usage}`, `turn.failed{error:{message}}`, `item.started|item.updated|item.completed{item}`, `error{message}`.
  - `item.type` is one of `agent_message{text}`, `reasoning{text}`, `command_execution{command,aggregated_output,exit_code,status}`, `file_change{changes:[{path,kind}],status}`, `mcp_tool_call{server,tool,arguments,result,error,status}`, `collab_tool_call`, `web_search{query}`, `todo_list{items}`, `error{message}`.
  - `usage` has `input_tokens`, `cached_input_tokens`, `cache_write_input_tokens`, `output_tokens`, `reasoning_output_tokens`. There is no cost field.
  - Against the fake gateway the run emitted `thread.started`, `turn.started`, `error`, `turn.failed` and exited 1 [O]. Codex rewrote the HTTP 500 as "We're currently experiencing high demand", so the gateway's error text never reaches the event stream [O].
- **Auth env.** `CODEX_API_KEY` for `codex exec` [S: non-interactive doc]. `OPENAI_API_KEY` is used by the OS example [S: OS/examples/codex-cli/main.py:56]. `CODEX_HOME` relocates config, auth and sessions [O: strings].
- **Gateway.** Use a custom provider. Both forms reached the fake gateway [O]:
  - A `$CODEX_HOME/config.toml` with `model_provider="gw"` and `[model_providers.gw] base_url, env_key, wire_api="responses"`.
  - Inline `-c model_provider=gw -c 'model_providers.gw={name="gw",base_url="http://.../v1",env_key="GW_TOKEN",wire_api="responses"}'`.
  - It sent `POST /v1/responses` with `Authorization: Bearer $GW_TOKEN`, a single request [O].
  - `wire_api="chat"` is rejected ("no longer supported"), so the gateway must speak the OpenAI Responses API [S: https://github.com/openai/codex/blob/main/codex-rs/model-provider-info/src/lib.rs].
  - Provider keys also include `http_headers`, `env_http_headers`, `query_params`, `request_max_retries`, `stream_max_retries`, `stream_idle_timeout_ms` and `requires_openai_auth` [S: same file].
  - `openai_base_url` overrides the built-in provider [S: https://github.com/openai/codex/blob/main/codex-rs/core/config.schema.json]. The binary still contains an `OPENAI_BASE_URL` string, which OS relies on [O: strings; S: OS/examples/codex-cli/main.py:57]. The custom provider is the documented path.
- **Resume and follow-up.** `codex exec resume <thread_id> "<prompt>"` or `--last` [O: help; S: OS/examples/codex-cli/main.py:115-118]. Live follow-up needs `codex app-server` (experimental JSON-RPC daemon) or `codex queue --thread <id> --message <text>`, which targets an app-server session [O: help]. Neither was exercised.

## 4. Kiro CLI (AWS)

- **Install.** `curl -fsSL https://cli.kiro.dev/install | bash` installs `kiro-cli` and `kiro-cli-chat` into `~/.local/bin` and needs `unzip` [S: https://kiro.dev/docs/cli/headless.md; O: read install.sh, not run]. It is not on npm.
- **arm64.** Yes. The stable manifest has `kirocli-aarch64-linux` and `kirocli-aarch64-linux-musl` ("headless" variant, zip/tar.gz/xz/zst) plus x86_64 [O: https://prod.download.cli.kiro.dev/stable/latest/manifest.json]. aarch64 glibc builds need glibc >= 2.39, otherwise the installer picks musl. x86_64 needs >= 2.34 [O: install.sh lines 342-347]. For an image build, download the musl zip and verify it against the manifest checksum instead of piping the script [I].
- **Headless argv.** `kiro-cli chat --no-interactive --trust-all-tools "<prompt>"`, or pipe the prompt on stdin but not both [S: headless doc]. `--trust-tools=<ids>` is the narrower option. `--model <id>`, `--agent <name>`, `--effort <level>`, `--agent-engine v2|v3` (`--v3`) and `--require-mcp-startup` (exit 3) are also available [S: same]. No max-turns or budget flag is documented [S: same]. Working dir is the process cwd [I].
- **Streaming output.** `--output-format stream-json` gives JSONL and needs `--v2` or `--v3` [S: headless doc]. The event schema is not documented, and no shape was observed because the binary was not run [S: https://kiro.dev/docs/reference/cli-commands/]. A V3 interrupted run writes a final interruption record [S: headless doc]. Exit codes are 0 success, 1 failure (auth, args), 3 MCP startup, 4 agent not found [S: https://kiro.dev/docs/reference/exit-codes.md].
- **Auth env.** `KIRO_API_KEY` (`ksk_...`). Only Pro, Pro+, Pro Max and Power subscribers get it, and admin-managed subscriptions need it enabled. Usage draws on subscription credits [S: https://kiro.dev/docs/getting-started/authentication.md].
- **Gateway.** No custom base URL or BYOK. Only `HTTP_PROXY`, `HTTPS_PROXY` and `NO_PROXY` are honored [S: https://kiro.dev/docs/privacy-and-security/firewalls.md]. Traffic goes to `q.<region>.amazonaws.com`, `runtime.<region>.kiro.dev`, `prod.us-east-1.auth.desktop.kiro.dev` and a telemetry host [S: same]. An open feature request asks for custom endpoints [S: https://github.com/kirodotdev/Kiro/issues/9367]. Swapping a per-attempt token for the real key would need a TLS-intercepting egress proxy, a CA trusted inside the sandbox, and rewriting of Kiro's auth header. It is not known whether Kiro sends the API key directly or exchanges it for a token at the auth host [I].
- **Resume and follow-up.** `--resume-id <ID>` or `-r` per turn, and `--list-sessions` [S: cli-commands]. `kiro-cli acp` is an ACP JSON-RPC server over stdio (`session/prompt`, `session/load`) for live sessions [S: https://kiro.dev/docs/cli/acp.md].

## Comparison

| | Claude Code | Copilot CLI | Codex CLI | Kiro CLI |
|---|---|---|---|---|
| Install | npm (Node 22+) | npm or gh.io script | npm | curl script / zip |
| Linux arm64 | yes, glibc + musl [O] | yes, glibc + musl [O] | yes [O] | yes, glibc >= 2.39 or musl [O] |
| Headless | `-p` | `-p` | `exec` | `chat --no-interactive` |
| Auto-approve | `--permission-mode bypassPermissions` (+`IS_SANDBOX=1` as root) | `--allow-all --no-ask-user` | `--dangerously-bypass-approvals-and-sandbox` | `--trust-all-tools` |
| Turn/budget cap | `--max-turns`, `--max-budget-usd` | `--max-ai-credits` (Copilot billing) | none | none |
| JSONL | `stream-json` (needs `--verbose`) | `--output-format json` | `--json` | `--output-format stream-json` (V2/V3), schema undocumented |
| Cost in stream | `total_cost_usd` | `assistant.usage.cost` | tokens only | not documented |
| Wire API to gateway | Anthropic Messages | Anthropic Messages, OpenAI chat or Responses | OpenAI Responses only | none |
| Custom base URL | `ANTHROPIC_BASE_URL` | `COPILOT_PROVIDER_BASE_URL` | `model_providers.<id>.base_url` | no |
| Needs vendor account in sandbox | no | no (BYOK + offline) | no | yes (`KIRO_API_KEY`) |
| Resume | `--resume <id>` | `--resume <id>` | `exec resume <id>` | `--resume-id <id>` |
| Live follow-up | stdin `--input-format stream-json` | `--acp` | `app-server` (experimental) | `kiro-cli acp` |

## Adapter recommendations

Every adapter runs with cwd = cloned repo, stdin closed unless noted, and `$GW` = in-cluster gateway URL, `$TOK` = per-attempt token.

1. **Claude Code.**
   - argv: `claude -p "$PROMPT" --bare --output-format stream-json --verbose --permission-mode bypassPermissions --permission-prompts none --max-turns $N --max-budget-usd $B --model $MODEL`.
   - env: `ANTHROPIC_BASE_URL=$GW`, `ANTHROPIC_AUTH_TOKEN=$TOK`, `IS_SANDBOX=1`, `CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC=1`, `HOME=<writable>`.
   - Gateway serves `POST /v1/messages` (SSE) and forwards `anthropic-*` headers.
   - Success = exit 0 and `result.is_error == false`.
   - For developer interaction, keep the process alive with `--input-format stream-json` and write user lines to stdin, or use `--resume <session_id>` per turn.
   - `--max-budget-usd` uses client-side price estimates, so the gateway should still enforce spend [I].
2. **Codex.**
   - argv: `codex exec --json --dangerously-bypass-approvals-and-sandbox --skip-git-repo-check -C "$REPO" -m $MODEL -c model_provider=gw -c 'model_providers.gw={name="gw",base_url="'$GW'/v1",env_key="GW_TOKEN",wire_api="responses"}' "$PROMPT" </dev/null`.
   - env: `GW_TOKEN=$TOK`, `CODEX_HOME=<writable>`.
   - Gateway serves the OpenAI Responses API (`POST /v1/responses`, SSE).
   - No turn cap, so enforce wall-clock and token limits in the runner and at the gateway.
   - Success = exit 0 and a `turn.completed` with no `turn.failed`.
   - Follow-ups use `codex exec resume <thread_id> "<msg>"`.
3. **Copilot CLI (BYOK only).**
   - argv: `copilot -p "$PROMPT" --allow-all --no-ask-user --output-format json --no-auto-update -C "$REPO" --model $MODEL`.
   - env: `COPILOT_OFFLINE=true`, `COPILOT_PROVIDER_BASE_URL=$GW` (no trailing `/v1` for the anthropic type), `COPILOT_PROVIDER_TYPE=anthropic` (or `openai` with `COPILOT_PROVIDER_WIRE_API=responses`), `COPILOT_PROVIDER_BEARER_TOKEN=$TOK`, `COPILOT_HOME=<writable>`.
   - Do not set any GitHub token, because BYOK plus offline needs none [O].
   - Success = final `result.exitCode == 0`.
   - Follow-ups use `--resume <sessionId>`, or `--acp` for a live session.
   - Without BYOK the CLI needs a GitHub token with Copilot Requests and direct egress to GitHub, which breaks the "no real credentials" rule.
4. **Kiro CLI (cannot use the gateway).**
   - argv: `kiro-cli chat --no-interactive --v3 --trust-all-tools --output-format stream-json --model $MODEL "$PROMPT"`.
   - env: `KIRO_API_KEY` (a real, long-lived subscription key), `KIRO_HOME=<writable>`.
   - It needs egress to `*.kiro.dev` and `q.*.amazonaws.com`. That violates "only the gateway is reachable" and "no real credentials".
   - Options are to defer Kiro, to accept a scoped key plus an egress allowlist for Kiro attempts only, or to build a TLS-intercepting proxy that injects the key (unverified, [I]).
   - The stream-json schema must be captured from a real run before writing the parser.

Biggest caveats:
- Claude reports API failures as `subtype:"success"` with `is_error:true` [O].
- Codex blocks on an open stdin, and it only speaks the Responses API [O; S].
- Copilot's anthropic BYOK appends `/v1/messages` to the base URL [O].
- Kiro has no BYOK or base URL [S].
- `--max-turns` for Claude is undocumented in `--help` [O].
