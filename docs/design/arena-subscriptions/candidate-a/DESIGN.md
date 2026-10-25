# Agents on each developer's own subscription (candidate A)

Status: design sketch. Types and signatures are in [sketch/](sketch/). Nothing here has run against a real vendor account.

## Problem

A developer wants the tasks they start in the AIDLC app to spend their own Claude, ChatGPT (Codex), Copilot or Kiro plan instead of company keys, interactively and, where the vendor allows it, unattended. Company mode through `llm-gateway` stays.

The built platform resists this in three places. First, its credential story is "the sandbox holds only a grant, and the gateway swaps it for a provider key". The hard constraints forbid that swap for subscriptions, so in subscription mode **the real vendor credential is inside the sandbox, in the vendor's own CLI**. Second, the platform has tenants but no people: `actor` is a free-form body field, and anyone in the tenant may follow up, take control or view. A subscription session is someone's personal credential in a shell, so this has to change. Third, OpenSandbox has no user concept and no vault on gVisor pools, so the per-user layer is ours.

Constraints carried from Phase A:
- Pool sandboxes are created before anyone claims them, take no per-request volumes or network policy, and use `recycleStrategy: Delete`, so nothing survives a session. Per-user material can only arrive after the claim, through the runner.
- The terminal is a shared execd PTY relayed by `dispatch-attach`. Whoever controls it can read `/proc`, so **terminal control of a subscription sandbox is possession of the credential**.
- Egress for direct vendor traffic is the CONNECT-only `egress-proxy` (no TLS termination). Today its allowlist is the union across agents.
- `decide` / `directive_for` / `admit` are pure and simulator-tested. New lifecycle rules must live there, not in processes.

## Usage (caller's view)

The app now sends the person it acts for. The tenant token still authenticates the app; `X-AIDLC-User` names the person (prod: a verified OIDC subject, same function). Bodies no longer carry `actor`.

```http
PUT /v1/admin/subscriptions                       X-AIDLC-User: lead-1   (admin)
{"agents": ["claude_code", "codex", "copilot", "kiro"], "max_live_per_user": 3,
 "anthropic_commercial_terms": {"accepted": true}}            # required before claude_code can be listed

GET  /v1/me/connections                            X-AIDLC-User: ana
POST /v1/me/connections/copilot {"disclosure_version": 1}
  -> 201 {"agent": "copilot", "state": "pending",
          "device": {"user_code": "WDJB-MJHT", "verification_uri": "https://github.com/login/device"}}
POST /v1/me/connections/kiro {"disclosure_version": 1}
  -> 201 {"state": "pending", "deposit": {"url": "https://broker.example/v1/deposit", "ticket": "…", "expires_in_s": 300}}
POST /v1/me/connections/claude_code {"disclosure_version": 2}  -> 201 {"state": "consented", "sign_in": "each_session"}
POST /v1/me/connections/codex {"disclosure_version": 1}        -> 201 {"state": "consented", "sign_in": "first_session"}
DELETE /v1/me/connections/kiro                                  -> 202 (secret shredded, live Kiro tasks of ana cancelled)

POST /v1/runs                                      X-AIDLC-User: ana   Idempotency-Key: task-4711:start:1
{"tasks": [{"key": "orders", "repo": {"name": "demo"}, "interactive": true, "instruction": "…",
            "agent": {"kind": "codex", "plan": "subscription", "keep_sign_in": true}}]}
```

```python
# The app's settings page: one card per enabled agent, all driven by the ConnectionView.
for c in await dispatch.get("/v1/me/connections", headers=me(user)):
    ui.card(c["agent"], state=c["state"], disclosure=c["disclosure"], device=c.get("device"))
# Kiro: the browser posts the key straight to the broker; the app server never sees it.
await browser_fetch(dep["url"], json={"ticket": dep["ticket"], "api_key": typed_key})

# A session on the developer's plan. Events tell the UI when the owner must act.
task = (await dispatch.post("/v1/runs", headers=me(user) | idem(k), json=body))["tasks"][0]
async for ev in sse(f"/v1/tasks/{task['id']}/events", headers=me(user)):
    match ev["type"]:
        case "credential.awaiting_sign_in":   # Claude every session; Codex until a sign-in is kept
            ui.prompt_terminal(ev["data"]["how"])          # "Run `claude`, then /login"
            t = await dispatch.post(f"/v1/tasks/{tid}/terminal", headers=me(user), json={"mode": "control"})
        case "state" if ev["data"]["blocked"]:          # usage_limited (resets_at) or credential_expired
            ui.banner(ev["data"]["blocked"])               # action: open_terminal | reconnect | wait | resume
    ...
await dispatch.post(f"/v1/tasks/{tid}/resume", headers=me(user))   # after reconnecting, or "retry now"
```

A teammate opening Ana's subscription task gets the events, branch and patch as today, but `caps.follow_up`, `caps.terminal` and `caps.resume` are false, and the terminal ticket call answers 403. A tenant admin can close or cancel it, never drive or watch it.

## Shape

### One rule

The vendor's unmodified CLI holds the credential, inside the owner's sandbox, and talks to the vendor directly through the CONNECT proxy. The platform decides only two things per vendor: **whether that credential may outlive the sandbox**, and if so **who refreshes it**. Everything else (owner-only, egress, limits) follows from "a subscription sandbox contains a person's credential".

### Domain

| Thing | What it is | Owner (only writer) |
|---|---|---|
| Owner | `run.owner`: the authenticated person who created the run. Tasks inherit it. Immutable. Never taken from a body | API (insert) |
| Plan | `AgentSpec.plan`: `company` (today) or `subscription` (the owner's own) | API (spec, immutable) |
| Route | `AGENTS[kind].routes[plan]`: credential source, egress profile, wire, batch policy, owner concurrency, disclosure. The one registry | code |
| Connection | one per (tenant, owner, agent): the owner's consent to a disclosure version, plus at most one stored secret | API: consent, revoke request. Broker: state, secret, lease |
| Credential material | what the runner hands the CLI per turn: an env secret, an auth file, or "sign in here" | broker (issue), runner (in sandbox only) |

`Credential` gains four subscription sources next to `gateway_grant` and `company_key`:

- `sign_in`: the owner signs in inside this sandbox; nothing leaves it (Claude).
- `custody`: a sign-in made inside a sandbox may be kept; the stored bundle is leased to one sandbox at a time and only its CLI refreshes (Codex).
- `issued`: the broker holds a refresh credential and issues a short-lived access token per turn (Copilot).
- `user_key`: the owner's static vendor-issued key, handed per turn (Kiro).

### Per vendor

| | Claude Code | Codex | Copilot | Kiro |
|---|---|---|---|---|
| Route | `sign_in` | `custody` | `issued` | `user_key` |
| Connect once | consent only; nothing to store | consent; the first session's in-terminal `codex login --device-auth` with `keep_sign_in` deposits it | GitHub App device flow run by the broker (`github.com/login/device`) | paste a `ksk_` key; browser posts it to the broker with a single-use deposit ticket |
| Interactive | owner runs `claude` → `/login` in the session terminal; turn 1 waits for it | lease the kept sign-in; if none, same gate as Claude | issued token | stored key |
| Batch | attended start: the task waits for its owner's sign-in, then runs unattended | unattended, one live task per owner (admission) | unattended | unattended |
| Stored | **never** | `auth.json` bundle, envelope-encrypted, broker only | `ghr_` refresh + current `ghu_`, broker only | `ksk_` key, broker only |
| Refresher | the CLI in that one sandbox | the lease holder's CLI; the broker never refreshes | the broker, under the connection row lock | none (static) |
| In the sandbox | `$HOME/.claude/.credentials.json` until close (runner signs out) or delete | `$HOME/.codex/auth.json` for one lease | `COPILOT_GITHUB_TOKEN` in the CLI child env, ≤8 h | `KIRO_API_KEY` in the CLI child env |
| Limit → | 429 + "hit your … limit · resets …" → `usage_limited` with `resets_at` | `usage_limit_reached` → `usage_limited` | 402 quota, 429 after CLI retries → `usage_limited` | throttling/credit text → `usage_limited` (experimental) |
| Expired → | 401 → `credential_expired`, sign in again in the terminal | refresh failure/401 → `credential_expired`, connection `needs_reconnect` | refresh rejected → `credential_expired`, `needs_reconnect` | 401/403 → same |
| Revoke | `/logout` at close; the user can sign out at claude.ai | shred our copy; the user signs out sessions in ChatGPT | shred and revoke the grant at GitHub | shred; the user must revoke in the Kiro console |

Copilot uses an org-owned GitHub App with only the Copilot Requests user permission, not `copilot login`'s `gho_` token: GitHub documents this for multi-user hosts, tokens expire in 8 h, and a token that cannot create gists or push is a poor exfiltration tool from a sandbox whose egress allows `api.github.com`.

### What is stored, and where

One new process, `credential-broker` (Deployment in `aidlc-system`, role `aidlc_broker`). It is the only process that can decrypt, and the only one that hands credential material to a runner. The gateway's `/v1/vendor-credentials/kiro` moves here as the `company_key` source, so there is one way to fetch material.

- `connection_secret` holds `ciphertext`, `nonce`, `wrapped_dek`, `kek_id`, `generation`. AES-256-GCM with a per-secret DEK, wrapped by a KMS key (prod) or a `LocalKms` key in a Secret mounted only into the broker (kind). The AAD is `connection_id|tenant|owner|agent|generation`, so a ciphertext copied to another person's row does not decrypt: one person per credential is enforced by the crypto, not only by a WHERE clause.
- Column grants: `aidlc_api`, `aidlc_reconciler`, `aidlc_attach` cannot SELECT `connection_secret`. Only the latest generation is kept. Revoke deletes the row (the DEK goes with it).
- Listeners: `:8090` internal, reachable only from subscription and Kiro pools, authenticated by the attempt grant. `:8091` public, one route: `POST /v1/deposit` with a dispatch-api ticket (the attach ticket pattern). The API and the broker otherwise talk through Postgres rows and `NOTIFY connection_changed`, the way the API and the reconciler do.
- A runner gets material only if: the grant verifies, its attempt is the task's live bound attempt (`check_live`), `grant.plan` matches the route, `grant.owner == connection.owner`, the connection is `active`, and (custody) no other live attempt holds the lease.
- Never in a CR, a manifest, the work tree, an event, a report or a log. The runner writes files only under `$HOME` (outside `/workspace/repo`, so never in a patch) and env only into the CLI child. A runner-side `Redactor` knows every secret value in the sandbox (material it was handed plus the sign-in file the CLI wrote) and scrubs event data and summaries; a patch that contains one fails the turn (`agent_failed: patch contained credential material`) and is never published. Without the redactor, an agent echoing its token would put a Claude credential in our event table, which the terms forbid.
- `credential_audit` (broker, append-only): connected, issued, checked_out, checked_in, refreshed, refresh_failed, rejected, revoked, shredded, with attempt and generation. Never values.

### Custody: the Codex lease

OpenAI's CI guidance is "one `auth.json` per runner or serialized stream; the CLI refreshes and writes it back". The lease makes our sandboxes one serialized stream:

1. Admission keeps at most one live Codex-subscription attempt per owner (`Route.max_live_per_owner = 1`, a scope in `admit`).
2. The runner's first `GET /credential` checks out: the broker records `holder = (task, attempt)` and returns `FileSecret(.codex/auth.json, generation g)`. A checkout while another live attempt holds it is refused (the guard behind admission).
3. The runner watches the file. Whenever the CLI rewrites it (refresh, or the owner re-signing in), the runner `PUT`s it back with `base_generation = g`; the broker compare-and-sets to g+1. It also checks in after every turn and on SIGTERM.
4. The lease ends when the holder's attempt gets an outcome. Nothing to release, so a crash cannot leak a lease. A zombie check-in fails the CAS and the liveness check.
5. With no deposit yet, the route falls back to the sign-in gate. If the task has `keep_sign_in`, the first check-in (`base_generation = null`) creates the deposit. That is how a developer "connects Codex once".

The window that can strand a deposit is a CLI refresh followed by a sandbox crash before the watcher's next tick (2 s). The next lease then fails to refresh, gets `credential_expired`, and the connection goes `needs_reconnect`. It costs one re-sign-in, never a shared token.

### Sign-in gate and blocked turns

The gate is inside the turn, in the adapter's `prepare`: for `sign_in` and unconnected `custody` routes, if the CLI's credential file is missing (or was rejected since its mtime), the runner emits `credential.awaiting_sign_in` and waits for the file, bounded by the turn's soft deadline. The domain sees an ordinary running turn, so idle close and turn deadlines need no new rule.

After the CLI has run, two new `TurnStatus` values block the turn instead of failing or retrying it: `credential_expired` and `usage_limited` (with `resets_at` when the CLI says). Neither is `infra`, so no attempt is burned and the sandbox, the sign-in and the native session survive:

- `done_turns` excludes them, `pending_turns` excludes the blocked turn, and `decide` mirrors `TaskPhase.BLOCKED`. The idle clock treats a future `resets_at` as activity, so a limit does not close the session early. `session_timeout_s` still bounds everything.
- `directive_for(..., now, resume_requested_at)` re-hands the same turn when `now >= resets_at` or the owner's `POST /resume` is newer than the blocked report. Ingest resets that `turn_run` row (CAS on the blocked status, `tries + 1`), so the PK is unchanged.
- Batch stays open while blocked. If the deadline closes it first, `close_phase` gives `failed` with reason `credential_expired: …` or `usage_limited: … resets 04:33Z`, and `TaskView.blocked.kind` says which, so a fan-out caller never parses text.
- The runner also tells the broker `POST /credential/rejected {generation}` on `credential_expired`, which moves the connection to `needs_reconnect` (only if the generation still matches).

### Owner-only rules

`domain.authorize(principal, owner, plan, act)` is the one table. The API calls it for every route below; attach calls it again when it redeems a ticket.

| Act | Company plan (today) | Subscription plan |
|---|---|---|
| read task, events, patch, branch | tenant | tenant (the work product is the company's) |
| follow-up, resume | tenant | **owner** |
| terminal control, takeover | tenant (if `terminal_control`) | **owner**; takeover only between the owner's own tabs |
| terminal view | tenant | **owner** (the screen shows sign-in codes, account and usage) |
| close, cancel | tenant | owner or tenant admin (stopping never uses the credential) |

Routes that need the terminal for sign-in (`sign_in`, unconnected `custody`) are unavailable when the tenant is view-only, because the owner could never sign in. The platform never starts a subscription task for anyone but the requesting principal: there is no on-behalf-of field.

### Network

Subscription sandboxes never talk to `llm-gateway`. Each vendor gets its own egress profile, pool and proxy port, all rendered from `contracts.EGRESS`:

| Profile | Pool | `egress-proxy` port | CONNECT allowlist |
|---|---|---|---|
| `sandbox` (company) | `aidlc-runner` | none | (gateway only, as today) |
| `sandbox-anthropic` | `aidlc-runner-anthropic` | 3129 | `.anthropic.com`, `.claude.ai`, `.claude.com` |
| `sandbox-openai` | `aidlc-runner-openai` | 3130 | `chatgpt.com`, `.chatgpt.com`, `auth.openai.com` |
| `sandbox-github` | `aidlc-runner-github` | 3131 | `api.github.com`, `.githubcopilot.com` |
| `sandbox-vendor` (Kiro, both plans) | `aidlc-runner-vendor` | 3128 | `.kiro.dev`, `q.us-east-1.amazonaws.com` (tightened from `.amazonaws.com`) |
| broker egress | n/a | 3132 | `github.com`, `api.github.com` |

One proxy process listens on every port and picks the allowlist by the port it accepted on. Each pool's NetworkPolicy allows DNS, git, ingest, broker `:8090` and only its own proxy port. So a Claude sandbox cannot reach `api.github.com` or `chatgpt.com`, which a union allowlist would allow. The pool template sets `HTTPS_PROXY`, `NO_PROXY` and the vendor's home dirs (`CLAUDE_CONFIG_DIR`, `CODEX_HOME`) for execd's commands, so the owner's terminal shell and the runner's CLI see the same sign-in.

The gateway keeps company mode only. It refuses grants with `plan=subscription`, and `keda_active_attempts` counts only company-plan attempts, so a subscription-only cluster lets the gateway scale to zero.

### Limits

- Admission scopes: tenant `max_concurrent` as today, plus per (owner, agent) `min(route.max_live_per_owner, tenant.subscription_max_live)`. Codex is 1; others default to 3. Parallel sessions drain one plan N times faster, and GitHub's AUP forbids excessive bulk automation.
- `usage_limited` is surfaced in `TaskView.blocked` with `resets_at` and a `usage.limited` event. Interactive sessions wait in place. A batch fan-out on one subscription is bounded by `subscription_max_live`, and blocked tasks are visible without parsing.
- `max_budget_usd` has no meaning on a plan. The Claude adapter drops `--max-budget-usd` in subscription mode and keeps `--max-turns`. Copilot gets `--max-ai-credits` from a new optional `AgentSpec.max_ai_credits`.

### Compliance switches

- `tenant.subscription_agents` is empty by default. Adding `claude_code` violates a CHECK unless `anthropic_terms_accepted_at` and `_by` are set, so the Commercial Terms record exists before any Claude subscription session can.
- `Route.disclosure` is a versioned text per agent, shown on the connection card. The API refuses a subscription task unless the owner acknowledged the current version. It says: whose plan pays; that the agent and the owner's terminal can read the credential inside the sandbox; that only the owner can drive or watch; for Claude, that Pro/Max are consumer plans and Team/Enterprise seats are recommended; for Codex, one task at a time; for Kiro, Pro or higher and revoke in the Kiro console; for Copilot on a personal seat, that company code goes to a personal plan.
- Admins can list connections (state, last issued, never values), revoke anyone's, or remove an agent from the tenant. All three shred secrets and cancel the affected live tasks.
- Claude must run unmodified: the image pins the npm version and verifies its integrity hash. Subscription mode sets no base URL, no auth token, no `apiKeyHelper` and no `--bare` (bare ignores OAuth).

### Verification on kind, with fakes only

| Guarantee | Check |
|---|---|
| Claude material never leaves the sandbox | `Route` test: no `anthropic` route is `custody`/`issued`/`user_key`. Broker test: a check-in for `claude_code` is 403. e2e: the stub signs in with a fake `sk-ant-oat-FAKE` written through the terminal WS, then grep events, reports, every pod log and a DB dump for it: zero hits |
| Redaction | stub `[stub:leak]` prints the fake token in a message and writes it into a file: the event is scrubbed and the turn fails unpublished |
| Owner-only | API and attach tests: a teammate gets 403 on turns, resume and tickets; attach refuses a forged ticket for a non-owner (4403) |
| One person per credential | crypto test: a ciphertext moved to another owner's row fails to decrypt. Broker test: grant.owner ≠ connection.owner → 403 |
| Codex single refresher | broker tests: a second checkout while the holder is live is refused; a zombie check-in fails the CAS. e2e: the stub's custody mode rewrites `auth.json` mid-turn and the generation advances; SIGTERM checks in |
| Copilot single refresher | fake GitHub (httpx MockTransport): 20 concurrent issues near expiry make exactly one refresh call |
| Blocked, not retried | domain simulator gains `[stub:limit]` / `[stub:401]` histories: attempts never increase, re-hand after `resets_at` and after resume, batch deadline ends `failed` with the right `blocked.kind` |
| Egress per vendor | proxy unit test per port. e2e: from the anthropic pool, `CONNECT api.github.com:443` is refused; the gateway is unreachable |
| Revoke | revoke during a live session cancels it and deletes the secret row; the next issue is 409 |

## Synthesis decision

Filled in by arena.

## Tradeoffs accepted

- We accept the real credential inside the sandbox in every subscription mode, readable by the agent and the owner's terminal, in exchange for staying inside the hard constraints (no swap, no TLS interception). We contain it by per-vendor egress, owner-only control, redaction and short-lived material where the vendor offers it.
- We accept a refresh token (Codex) inside one sandbox at a time, in exchange for the vendor's own CLI being the only OAuth client that ever refreshes it. That is OpenAI's documented pattern, not one we invented.
- We accept three more warm pools (anthropic, openai, github) in exchange for per-vendor egress with no proxy auth and no token in the terminal shell. Their `bufferMin` can be 0 or 1. A miss costs 11–21 s, not correctness.
- We accept that a Claude fan-out needs one sign-in per task, in exchange for never storing a Claude credential. The disclosure points large fan-outs to company mode.
- We accept a blocked sandbox staying up until `resets_at` or the deadline, in exchange for keeping the sign-in and the agent's native session.
- We accept an API break (`actor` leaves turn and terminal bodies for `X-AIDLC-User`) in exchange for one source of identity.

## Alternatives considered

- **Gateway or proxy swaps the token** (sandbox holds a placeholder). Best containment, and it works on the wire for Claude and Codex. Forbidden by the hard constraints and, for Claude, by Anthropic's terms.
- **OpenSandbox Credential Vault.** Rejected by the server on gVisor and `poolRef`, and it is a MITM injector anyway.
- **The broker refreshes Codex and hands out only access tokens.** Keeps the refresh token out of sandboxes, but makes us a non-native OAuth client using Codex's `client_id`. It exposes less to the sandbox and more to vendor risk. Custody follows the documented CI pattern instead.
- **Attempt-level blocking** (a limit or 401 ends the attempt; resume starts attempt n+1). It reuses retry exactly, but a new sandbox loses the Claude sign-in and the native session, so the owner would sign in again after every limit. In-attempt re-hand costs one column and keeps both.
- **A sign-in gate as a domain phase before turn 1.** It needs a runner→ingest signal and new decide rules. Waiting inside `prepare` reuses turn deadlines and idle rules unchanged.
- **One union allowlist, or `Proxy-Authorization` with a per-attempt token.** The union lets a Claude sandbox reach `api.github.com`, a write-capable exfiltration host. Proxy auth needs a token in the owner's shell profile on disk.
- **A dedicated connect sandbox for every vendor.** Uniform, but Copilot's device flow and Kiro's key need no sandbox, and Codex's first session already is one.

## Open questions and risks

- **Biggest risk: vendors' view of the hosted patterns has not been confirmed with real accounts.** In particular, does Claude `/login` complete headless inside a gVisor sandbox through our PTY relay (open the URL, paste the PKCE code)? Is OpenAI fine with a company broker keeping a developer's `auth.json` for their own tasks? A human should run one real-account check per vendor before any tenant enables it.
- Claude on Pro/Max is under the Consumer Terms, whose automation clause sits awkwardly with attended-start batch. Should tenants be able to restrict Claude subscription to Team/Enterprise seats (`forceLoginOrgUUID` through managed settings baked into the anthropic pool image)?
- Which `claude` argv signs out and revokes non-interactively at close? If none exists, a gracefully closed session's token lives until expiry inside a deleted pod.
- Which GitHub App user permission makes Copilot requests, and do Enterprise IP allow lists block the cluster's egress IP?
- Codex device auth must be enabled in the user's ChatGPT security settings or by a workspace admin. Is "enable it, or use company mode" acceptable, or do we also accept an uploaded `auth.json` (a second way to connect)?
- Copilot and Kiro credit burn never passes us. Is `--max-ai-credits` plus the per-user live cap enough, or should the broker read Copilot's quota snapshot before issuing?

## Next implementation step

Add `Plan`, `Route` and `routes` to `contracts.AGENTS` with the stub's custody route, then make `directive_for`/`decide` handle the two blocked statuses under the existing crash simulator, before the broker exists.
