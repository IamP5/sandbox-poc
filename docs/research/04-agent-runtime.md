# 04 — Agent runtime inside the sandbox pod (headless)

Researched 2026-10-25. Tags: **[S]** means a source listed below says it; **[I]** means it's my inference or recommendation.

## TL;DR

1. **Default runner: Claude Code headless, driven through the Claude Agent SDK.** Use `claude --bare -p ... --output-format stream-json --verbose`, or the Python/TS `query()` equivalent. It has hard caps (`--max-turns`, `--max-budget-usd`), structured final output (`--json-schema`), an NDJSON event stream that ends with a `result` record carrying `total_cost_usd`, and documented exit codes (0 = success, 143 = SIGTERM). **[S]**
2. **Permissions in an unattended pod.** Use `--permission-mode dontAsk` (or `acceptEdits`) plus an explicit `--allowedTools`/`--disallowedTools` list and `--permission-prompts none`. Since v2.1.302, `-p` starts in Manual mode, so anything not pre-approved is denied. `bypassPermissions` belongs only inside a pod that already has a NetworkPolicy, no host mounts, and short-lived credentials. **[S]** for the flags, **[I]** for the policy.
3. **Use `--bare`.** Without it, `-p` runs the hooks in the cloned repo's `.claude/settings.json` and connects its `.mcp.json` servers with no trust prompt. That is a supply-chain risk when the repo is untrusted. Bare mode skips that discovery and loads only what you pass (`--settings`, `--mcp-config`, `--append-system-prompt-file`). **[S]**
4. **Bedrock and Vertex need only env vars.** Bedrock: `CLAUDE_CODE_USE_BEDROCK=1` and `AWS_REGION`, using IRSA or Pod Identity through the default credential chain, with pinned `ANTHROPIC_DEFAULT_*_MODEL` IDs. Without a pin, the primary model defaults to Opus pricing. The `bedrock:InvokeModel*` IAM permissions are documented. **[S]** Vertex uses `CLAUDE_CODE_USE_VERTEX=1` and the GCP project and region variables. **[I]** I didn't re-read the Vertex page in this pass.
5. **AI-DLC handoff.** AWS AI-DLC (awslabs/aidlc-workflows, v2.11) runs Construction per Unit: 3.1 Functional Design, 3.2 NFR Requirements, 3.3 NFR Design, 3.4 Infrastructure Design, then **3.5 Code Generation**, which is a subagent stage that always runs and ends at an approval gate. 3.6 Build and Test runs once after all Units. **[S]** Our dispatcher should take over at 3.5. Mount that Unit's design artifacts read-only, have the agent write code into the repo, and return the 3.5 artifacts (`code-summary.md`, `traceability.json`, `source-manifest.json`) back to the AIDLC app. **[I]**

## Comparison

| Agent | Headless invocation | Progress stream | Caps (turns / cost / time) | Auth | Notes |
|---|---|---|---|---|---|
| **Claude Code CLI** | `claude --bare -p "<task>"` | `--output-format stream-json --verbose [--include-partial-messages]`. Events: `system/init`, `assistant`, `user`, `stream_event`, `system/api_retry`, `permission_denied`, final `result`. **[S]** | `--max-turns`, `--max-budget-usd` (a client-side estimate that includes subagents). For wall time, the pod's `activeDeadlineSeconds` sends SIGTERM and the process exits 143. **[S]** | `ANTHROPIC_API_KEY` or `apiKeyHelper`. Bare mode ignores OAuth. Bedrock, Vertex, and Foundry also work. **[S]** | `--json-schema` returns `structured_output`. `--no-session-persistence`. `--fallback-model`. **[S]** |
| **Claude Agent SDK** (py `claude-agent-sdk`, TS `@anthropic-ai/claude-agent-sdk`) | `query(prompt, ClaudeAgentOptions(...))` | Typed `AssistantMessage` and `ResultMessage` objects. Hooks (PreToolUse, PostToolUse, Stop, ...) let you forward events to your bus. **[S]** | `max_turns`, `max_budget_usd`. The result subtype tells you which cap fired (`error_max_turns`, `error_max_budget_usd`). **[S]** | Same as the CLI, passed through `env`. **[S]** | `setting_sources=[]` isolates the run from repo settings. `can_use_tool` and `sandbox` are configurable. `system_prompt` preset with `append`. **[S]** |
| **Claude Code sandbox** (`sandbox.*` settings) | Applies to Bash only. Uses bubblewrap + socat on Linux. **[S]** | n/a | n/a | n/a | Unprivileged containers need `enableWeakerNestedSandbox:true`. The docs recommend this only when the container is already the isolation boundary. `network.allowedDomains` adds an egress allowlist enforced by a proxy. **[S]** Treat it as defence in depth, not the boundary. **[I]** |
| **OpenAI Codex CLI** | `codex exec "<task>" --sandbox workspace-write` (`--full-auto` has been removed) **[S]** | `--json` gives JSONL: `thread.started`, `turn.started`/`turn.completed` (with token usage), `item.*`, `error`. **[S]** | No documented turn or cost cap. Enforce wall time externally. **[S]**/**[I]** | `CODEX_API_KEY` for a single run. **[S]** | `--output-schema`, `-o last.txt`, `--ephemeral`, `--ignore-user-config`. **[S]** |
| **OpenHands CLI** | `openhands --headless -t "<task>"` (or `-f`) **[S]** | `--json` gives JSONL action and observation events. **[S]** | Headless mode is always always-approve. Iteration and budget caps go through config or the SDK. **[I]**, not in the pages I read | `LLM_MODEL`, `LLM_API_KEY`, `LLM_BASE_URL` with `--override-with-envs` **[S]** | Ships its own Docker runtime model. Nesting it in our pod duplicates isolation. **[I]** |
| **Aider** | `aider --message-file task.md --yes-always` **[S]** | Text only. No JSON event stream. **[I]** | No cost or turn flag. `--timeout` applies per API call. **[S]** | Provider keys through litellm env vars **[I]** | `--auto-test --test-cmd`, `--no-auto-commits`. Single-shot edit model. Weak fit for long agentic tasks. **[I]** |
| **mini-swe-agent** | `mini -t "<task>" -y --exit-immediately` **[S]** | Trajectory JSON written at the end (`-o`). No live stream. **[S]** | `--cost-limit` (default config is $3). Step limit through config. **[S]**/**[I]** | litellm (`MSWEA_MODEL_NAME`) **[S]** | Good as an eval baseline. Too thin to be the production runner. **[I]** |
| **Goose** | `goose run -t "<task>"` or `--recipe r.yaml` **[S]** | `--output-format json\|stream-json` (from a third-party cheat sheet) | `--max-turns` / `GOOSE_MAX_TURNS` (default 1000). At the cap it **prompts the user**, which can hang a headless run. **[S]** | `GOOSE_PROVIDER`, `GOOSE_MODEL` **[I]** | Open issue #13035: recipe runs can stall until the turn cap. **[S]** |

**Recommendation [I]:** use Claude Agent SDK (TypeScript or Python) as the primary runner. Keep a thin "agent adapter" interface so Codex `exec` can be dropped in later. Skip Aider, mini-swe-agent, and Goose for production.

## Agent container image (best practice) [I unless marked]

- Base image: Debian slim plus the language toolchains the AIDLC Units target (node/bun, python+uv, jdk, go), and `git`, `gh`, `ripgrep`, `jq`, `bubblewrap`, `socat` **[S: sandbox deps]**. Pin the `claude` version with `claude install <ver>` **[S]**.
- Run as a non-root UID (e.g. 1000) with `readOnlyRootFilesystem` and writable `emptyDir` mounts at `/workspace`, `/tmp`, and `$HOME`. Set `HOME` explicitly so `~/.claude` lands on the writable volume.
- Git setup: `user.name`/`user.email` belong to a bot identity. Set `safe.directory=/workspace`. Use a short-lived GitHub App installation token through a credential helper and keep it out of the agent's env. Better still, have the **runner** (not the agent) push and open the PR after the agent exits. Then the model process never holds write credentials, and `Bash(git push *)` sits in `disallowedTools`.
- Secrets: put the LLM key behind `apiKeyHelper`, or use IRSA for Bedrock. Mask secrets with `sandbox.credentials` **[S]** when the sandbox is on.
- Egress: a NetworkPolicy allowlist (LLM endpoint, git host, package registries). This matches Claude Code's own `allowedDomains` model **[S]**.

## Recommended runner contract [I]

The pod entrypoint is a small runner (`agent-runner`). It reads `/input/task.json`, clones the repo, assembles context, runs the agent adapter, verifies the result, pushes, and writes `/output/result.json`. It also emits events on stdout as NDJSON, which a log shipper or sidecar forwards to the dispatcher.

### Input (`task.json`)
```json
{
  "task_id": "t-01HZ...", "batch_id": "b-...", "attempt": 1,
  "repo": {"url": "https://github.com/org/app.git", "base_branch": "main",
           "work_branch": "aidlc/unit-orders/t-01HZ", "depth": 50},
  "instruction": "Implement Unit 'orders' per functional-spec.md; make tests pass.",
  "aidlc": {
    "intent_ref": "aidlc/spaces/default/intents/261025-checkout",
    "unit": "orders",
    "context_files": ["inception/requirements/requirements.md",
                      "construction/orders/functional-design/functional-spec.md",
                      "construction/orders/nfr-design/security-design.md",
                      "construction/orders/code-generation/code-generation-plan.md"],
    "bundle_uri": "s3://aidlc-artifacts/t-01HZ/context.tar.zst"
  },
  "agent": {"kind": "claude-code", "model": "claude-sonnet-5-5",
            "fallback_model": "claude-opus-5-5",
            "permission_mode": "dontAsk",
            "allowed_tools": ["Read","Edit","Write","Glob","Grep","Bash(npm *)","Bash(git diff *)","Bash(git status *)"],
            "disallowed_tools": ["Bash(git push *)","Bash(curl *)","WebFetch"]},
  "limits": {"max_turns": 80, "max_budget_usd": 15, "wall_clock_s": 3600},
  "verify": {"commands": ["npm ci", "npm test -- --reporter=json"]},
  "output": {"mode": "pr", "pr_draft": true, "labels": ["aidlc", "agent"]}
}
```

### Output (`result.json`)
```json
{
  "task_id": "t-01HZ...", "status": "succeeded|failed|capped|timeout|cancelled",
  "agent": {"kind": "claude-code", "version": "2.1.3xx", "session_id": "...",
            "terminal_reason": "completed", "num_turns": 42,
            "cost_usd_estimate": 6.12, "model_usage": {}},
  "git": {"branch": "aidlc/unit-orders/t-01HZ", "base_sha": "...", "head_sha": "...",
          "pr_url": "https://github.com/org/app/pull/123",
          "patch_uri": "s3://.../t-01HZ.patch", "files_changed": 17},
  "verification": {"passed": true, "commands": [{"cmd": "npm test", "exit": 0, "summary": "212 passed"}]},
  "summary": {"text": "...", "open_questions": [], "risks": []},
  "aidlc_artifacts": {"code-summary.md": "s3://...", "traceability.json": "s3://...",
                      "source-manifest.json": "s3://..."},
  "permission_denials": []
}
```
The `summary` block comes from `--json-schema` / `output_format` **[S: feature]**. `status` is derived from the result subtype: `error_max_turns` and `error_max_budget_usd` map to `capped` **[S: subtypes]**.

### Event stream (runner NDJSON, one envelope per line)
```json
{"v":1,"task_id":"t-01HZ","seq":17,"ts":"2026-10-25T12:00:03Z","type":"agent.tool_use",
 "data":{"tool":"Bash","input_summary":"npm test","parent_tool_use_id":null}}
```
Types: `runner.started`, `repo.cloned`, `context.ready`, `agent.init` (from `system/init`), `agent.message`, `agent.tool_use`, `agent.tool_result`, `agent.retry` (`system/api_retry`), `agent.permission_denied`, `agent.usage` (cumulative cost), `verify.started`/`verify.finished`, `git.pushed`, `pr.opened`, `runner.finished` (embeds result.json), `runner.error`. Normalise vendor events (Claude stream-json, Codex JSONL, OpenHands JSONL) into this envelope inside the adapter, so the dispatcher stays agent-agnostic.

## Feeding AIDLC artifacts to the agent [I, structure from S]

- **Where they live.** v2 of AI-DLC writes artifacts under `aidlc/spaces/<space>/intents/<YYMMDD-label>/{inception,construction/<unit>/...}`. Code is written to the repo itself, never to the record dir. **[S]** Older v0.x setups used `aidlc-docs/` (`aidlc-docs/inception/...`, `aidlc-docs/audit.md`). **[S: secondary sources]** Support both layouts with a path map.
- **Bundle.** The runner copies the selected files into `/workspace/.aidlc-context/` (read-only, git-ignored).
- **Instruction layering.**
  1. The repo's own `CLAUDE.md` / `AGENTS.md` load only if you omit `--bare`. Prefer an explicit load: `--append-system-prompt-file /runner/agent-rules.md` (working agreement: stay in scope, run verify commands, don't push, write a summary).
  2. Generate a `TASK.md` that holds the instruction, the Unit name, and the acceptance criteria pulled from `functional-spec.md` and `code-generation-plan.md`. Link the context files by path, and don't inline them, so the agent reads them on demand and the prompt stays small.
  3. For Codex, OpenHands, or Goose, write the same rules to `AGENTS.md` in the workspace (AI-DLC itself supports Claude Code, Codex CLI, Kiro, Cursor, opencode, and Copilot **[S]**).
- **Approval gates.** AI-DLC requires a human approval at the end of 3.5 and halts on any failure, even in autonomous mode. Setting `AIDLC_SKIP_HUMAN_PRESENCE_GUARD=1` bypasses the human-message requirement. **[S]** Don't run the AI-DLC workflow engine inside the pod. Run plain code generation there, and let the AIDLC app own the gate by reviewing the draft PR and `code-summary.md`. **[I]**
- **Parallelism.** AI-DLC orders Units by `unit-of-work-dependency.md`. Its default is serial, with a "swarm" stage-major option. **[S]** The dispatcher can fan out the Units that have no dependency edge, one pod per Unit, each on its own branch. **[I]**

## Sources
- https://code.claude.com/docs/en/headless (bare mode, stream-json events, permission modes, `--permission-prompts`, SIGTERM/exit codes, cost fields)
- https://code.claude.com/docs/en/cli-reference (`--max-turns`, `--max-budget-usd`, `--permission-mode` values, `--json-schema`, `--settings`, `--no-session-persistence`, `--fallback-model`)
- https://code.claude.com/docs/en/agent-sdk/python (ClaudeAgentOptions, ResultMessage subtypes, `terminal_reason`, `model_usage`)
- https://code.claude.com/docs/en/amazon-bedrock (env vars, IAM, model pinning, Mantle)
- https://code.claude.com/docs/en/sandboxing (bubblewrap, allowedDomains, enableWeakerNestedSandbox, credentials masking)
- https://learn.chatgpt.com/docs/non-interactive-mode (redirected from developers.openai.com/codex/noninteractive; `codex exec`)
- https://docs.openhands.dev/openhands/usage/run-openhands/headless-mode ; https://docs.openhands.dev/openhands/usage/cli/command-reference
- https://aider.chat/docs/scripting.html ; https://aider.chat/docs/config/options.html
- https://mini-swe-agent.com/latest/usage/mini/
- https://goose-docs.ai/docs/guides/goose-cli-commands/ ; https://goose-docs.ai/docs/guides/environment-variables/ ; https://github.com/aaif-goose/goose/issues/13035 ; https://thevibefather.com/cheatsheets/goose (third-party)
- https://github.com/awslabs/aidlc-workflows ; https://awslabs.github.io/aidlc-workflows/guide/02-your-first-workflow/ ; https://raw.githubusercontent.com/awslabs/aidlc-workflows/main/docs/guide/04-phases-and-stages.md ; https://raw.githubusercontent.com/awslabs/aidlc-workflows/main/docs/guide/14-artifacts-reference.md
- https://aws.amazon.com/blogs/devops/building-with-ai-dlc-using-amazon-q-developer (legacy `aidlc-docs/`; seen in search results, not fetched in full)

Gaps: Agent SDK `SandboxSettings` field list (the page was truncated), the Vertex env var page, OpenHands iteration/budget flags, and the Goose stream-json schema. None of these were verified in this pass.
