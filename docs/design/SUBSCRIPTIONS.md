# Agents on each developer's own subscription

Status: designed, not built. Synthesized from an arena of two candidates, cross-judged by Fable ([arena-subscriptions/](arena-subscriptions/)). Research with sources: [docs/research/subscriptions/](../research/subscriptions/). The platform it extends: [DESIGN.md](DESIGN.md), [RUNTIME.md](RUNTIME.md).

## Problem

A developer connects their own Claude, ChatGPT (Codex), GitHub Copilot or Kiro plan once in the AIDLC app. Then the tasks they start run on that plan instead of company API keys. That covers interactive sessions always, and unattended batch tasks where the vendor's terms allow it. Company mode through `llm-gateway` stays as it is.

The vendors' terms decide the shape, and they cut against the platform as built:

- **Claude.** Anthropic does not permit third parties to "collect, store, or intermediate Claude.ai credentials". It also does not permit routing requests through Free, Pro or Max credentials on behalf of users. It does allow an end user to sign in to the unmodified Claude Code binary in a hosted sandbox, with the company under Anthropic's Commercial Terms ([source](https://code.claude.com/docs/en/legal-and-compliance), verified directly).
- **No token swapping and no TLS interception, for any vendor.** For Claude this is forbidden outright. Codex and Copilot would need undocumented or intercepting patterns. Kiro's model traffic is AWS-signed. So in subscription mode the real credential lives inside the sandbox, in the vendor's own CLI, and the CLI talks to the vendor directly. The rule "a sandbox holds only a grant" no longer holds in this mode, and this design says so openly.
- **One person per credential** (every vendor's terms). No pooling, no shared seat, and nobody else's turn, terminal or shell acts with it.
- **Codex rotates its refresh token**, so a stored Codex sign-in has one live holder and one refresher, and that refresher is the Codex CLI.
- **OpenSandbox has no user concept.** Its Credential Vault is refused on gVisor and on pooled sandboxes. The per-user layer is ours.

## Usage (the app's view)

```http
PUT  /v1/admin/subscriptions/claude_code   {"enabled": true, "allow_batch": false, "attest_anthropic_commercial_terms": true}
GET  /v1/subscriptions                     X-Actor: <verified user>   # one card per agent: connect method, state, consent, hint
GET  /v1/subscriptions/codex/disclosure    # {version, bullets, vendor_terms_url, stored, batch, max_live}
PUT  /v1/subscriptions/codex/consent       {"version": "2026-10-25.1"}
POST /v1/subscriptions/codex/enroll        Idempotency-Key: e1        # Codex: a work-less session; the owner runs `codex login --device-auth`
POST /v1/subscriptions/kiro/deposit-ticket                             # Kiro, Copilot: {url, ticket}; the browser posts the key to the broker
DELETE /v1/subscriptions/kiro              # shred our copy, hard-cancel the owner's live Kiro tasks

POST /v1/runs   X-Actor: u-17
{"tasks": [{"key": "orders", "repo": {"name": "demo"}, "instruction": "...", "interactive": true,
            "agent": {"kind": "claude_code", "auth": "subscription"}}]}   # "auth" defaults to "gateway"
POST /v1/tasks/{id}/resume                 # owner: re-run a blocked turn now (after signing in again, or to retry a limit)
```

```python
async for ev in sse(f"/v1/tasks/{tid}/events"):
    if ev.type == "state" and ev.data["state"] == "awaiting_credential":    # Claude every session; Codex after expiry
        term = await dispatch.post(f"/v1/tasks/{tid}/terminal", json={"mode": "control"})  # owner only
        ui.show_terminal(term, hint="Sign in with Anthropic in this terminal")
    if ev.type == "state" and (b := ev.data.get("blocker")):    # {"kind": "limit_reached", "resets_at": ...} | credential_expired
        ui.show_blocker(b)                                       # wait (auto re-run at resets_at), sign in again, or resume
```

Identity is an `X-Actor` header carried by an `ActorVerifier` seam. In production this must be a verified OIDC subject for the end user, not a string the app makes up. A service run (`actor = app`) cannot use a subscription and gets `422 subscription_needs_user`.

## Shape

### Domain (base: candidate B)

| Thing | What it is | Single writer |
|---|---|---|
| Owner | `TaskSpec.owner`: the verified actor who created the task, stamped by the API, never taken from a body, kept across retries | API |
| Auth mode | `AgentSpec.auth`: `gateway` (today) or `subscription` | API (spec) |
| Route | `AGENTS[kind].route(auth)` gives `(Credential, EgressProfile)`. `Credential` gains `USER_SEAT`. Pool, proxy port, host list and broker reachability all derive from `EGRESS` | `contracts.py` |
| SubscriptionProfile | per vendor: `connect` (`in_session`, `enroll`, `paste`), `storage` (`none`, `sealed`), `rotates`, `max_live_per_owner`, `artifacts`, `tenant_attestation`, `disclosure_version`. `batch_allowed` is derived from it | `contracts.py` |
| Seat | `(tenant, owner, agent)`: consent per disclosure version, plus a sealed credential with state `connected`, `expired` or `revoked` and a `generation` fence, for stored vendors only | consent: API. Credential, lease, audit: broker |
| Purpose | `work` or `enroll`. Enroll is the same task, attempt, sandbox and terminal, with no repo and no turn. It exists only to capture a sign-in | API |
| signed_in | runner-reported on every poll. While it is false, no turn is handed out and the phase is `awaiting_credential` | ingest |
| Blocker | a turn ends `blocked`: `credential_expired`, `limit_reached` (window, `resets_at`) or `not_entitled`. Never `infra`, never an attempt retry | runner report |

There is one owner check, `domain.authorize(spec, actor, act)`, called at the API. `dispatch-attach` calls it again when it redeems a ticket (graft from A). `admit` gains one scope: FIFO within `max_live_per_owner` per `(tenant, owner, agent)`.

### Per vendor

| | Claude Code | Codex | Copilot | Kiro |
|---|---|---|---|---|
| Connect | `in_session`: the owner signs in with Anthropic's own login at the session terminal, every session | `enroll`: work-less session, `codex login --device-auth`, the runner captures `auth.json` | `paste`: a fine-grained PAT with Copilot Requests (`github_pat_`), browser to broker. Not `gho_`, which belongs to GitHub's own CLI | `paste`: `ksk_` key (paid plans), browser to broker |
| Stored by us | **never** (CHECK `agent <> 'claude_code'` on the sealed table) | sealed `auth.json` | sealed token | sealed key |
| In the sandbox | `~/.claude/.credentials.json`, written by the CLI. The runner checks its mtime only and never reads it | `~/.codex/auth.json`, 0600, written by the runner | `COPILOT_GITHUB_TOKEN` in the CLI child's env | `KIRO_API_KEY` in the CLI child's env |
| Batch | **no** (nothing stored; Consumer Terms on automation) | if the tenant sets `allow_batch` | if `allow_batch` | if `allow_batch` |
| Live per owner | 2 | **1** (the lease) | 3 | 2 |
| Refresher | the CLI in that one sandbox | the lease holder's CLI. The runner writes each rotation back | none (static) | none (static) |
| Broker reachable | **no** (no network route) | yes | yes | yes |
| Egress allowlist (CONNECT) | `.anthropic.com`, `.claude.com`, `.claude.ai` | `chatgpt.com`, `.chatgpt.com`, `auth.openai.com` | `api.github.com`, `.githubcopilot.com` | `.kiro.dev`, `q.us-east-1.amazonaws.com` |

The egress lists are narrowed (graft from A). The proxy needs exact-host and suffix matching only, which `allowed()` already does.

### Where a credential lives and how it moves (stored vendors only)

- **New process: `credential-broker`** (role `aidlc_broker`, TLS, port 8083). It is the only process that can decrypt, and it never calls a vendor.
- **At rest.** AES-256-GCM, with a per-write data key wrapped by KMS. The encryption context and AAD are `(tenant, owner, agent)`, so a row copied to another seat won't decrypt. On kind, a file KEK sits behind the same `KeyProvider`. Revoke deletes the row, so the data key goes with it.
- **Deposit (paste vendors).** dispatch-api mints a single-use 5-minute ticket (the `attach_ticket` pattern). The browser posts the key straight to the broker. The app backend and dispatch-api never see it.
- **Delivery.** `checkout` with the attempt grant. The seat comes from the grant (`tenant`, `owner`, `agent`); no parameter names a seat. The broker also requires the attempt to be live and bound to the grant's sandbox id. Material goes into runner memory, then a 0600 file under `HOME` or the CLI child's env. It never goes into a CR, the work tree, the runner's own env, an event or a log.
- **Codex lease (the baton).** A `seat_lease` row names the holder attempt, and `admit` already allows only one live attempt per Codex seat, so the lease is the backstop. The runner hashes `auth.json` every 5 s and after each turn, and calls `checkin(base_generation, material)` on change. The broker compare-and-sets the generation. The lease ends when the holder's attempt gets an outcome, so a crash cannot wedge a seat. Fix from Fable's review: the first deposit of an empty seat also takes the lease, so two attempts cannot both check in at generation 0.
- **Leak paths.**
  - The runner redacts every value it was handed from events, summaries and blocker text. It knows no Claude value, by design.
  - It refuses to publish a patch that contains a known secret.
  - It keeps `.claude/`, `.codex/`, `.copilot/` and `.kiro/` out of `git add -A`.
- **Audit.** `credential_audit` is append-only: deposited, enrolled, checked_out, checked_in, stale_checkin, expired, revoked, denied, each with task, attempt, actor and generation. It never stores values.

### Sign-in gate, expiry and limits

- **Sign-in gate.** On a subscription attempt with nothing signed in, the runner reports `signed_in=0` and the phase is `awaiting_credential`. Turn 1 waits. The owner attaches the terminal and runs the vendor's own login there. The runner sees the credential file newer than its last rejection, reports `signed_in=1`, and the turn runs. Fix from review: the check is the file's mtime newer than the last rejection, not that the file exists, so an expired file doesn't pass. If nobody signs in within `signin_timeout_s` (15 min), the turn ends `blocked: credential_required`.
- **Expiry.** The adapter classifies the vendor's answer from one `SIGNALS` table and reports `blocked / credential_expired`. For stored vendors it calls `expired(generation)`; a stale generation cannot expire a newer sign-in. Expired keeps the blob, so one stray 401 cannot destroy a good login.
- **Blocked turns resume in place** (graft from A).
  - `done_turns` excludes blocked turns. `directive_for` hands the same turn out again when `now >= resets_at` or when the owner's `POST /resume` is newer than the blocked report. Ingest resets that `turn_run` row by compare-and-set and counts `tries`.
  - No attempt is burned, and the sandbox, the sign-in and the agent's native session survive.
  - A future `resets_at` counts as activity on the idle clock. `session_timeout_s` still bounds everything.
  - A batch task that hits its deadline while blocked ends `failed`, with `blocker.kind` in the view, so fan-out callers never parse text.
- **Budgets.**
  - `max_budget_usd` doesn't apply to a plan, so the Claude adapter drops `--max-budget-usd` in subscription mode.
  - Copilot gets its own `AgentSpec.max_ai_credits` (minimum 30). Fix from review: it is not derived from dollars.
  - A 429 from the vendor is never retried as infra.

### Owner-only rules

| Act on a subscription task | Who |
|---|---|
| create, follow-up, interrupt, resume | owner |
| terminal control, view, takeover | owner (a shell can show a token). Takeover only between the owner's own tabs |
| close, cancel | owner or tenant admin. Ending a session doesn't use the plan |
| read state, events, patch, branch | anyone in the tenant (it's company work product; events are redacted in the sandbox) |
| revoke a seat, read its audit | owner for their own seat; admin for any seat, without values |

Revoking hard-cancels the owner's live tasks of that agent (graft from A). A graceful close would let a final check-in race the shred. Company-mode tasks keep today's rules.

### Network and gateway

- **Pools.** Each subscription vendor gets its own pool, label and `egress-proxy` port, rendered from `EGRESS`: `aidlc-runner-anthropic`, `-openai`, `-github`, and the existing `-vendor` for Kiro.
- **Pool policy.** Each pool's NetworkPolicy allows DNS, git-server, ingest, its own proxy port, and the broker only where the profile says so. The proxy stays CONNECT-only. It cannot read, add or swap a header.
- **Gateway.** It refuses grants with `auth=subscription`, so a seat never spends company keys. `keda_active_attempts` counts only gateway-mode attempts.
- **Pool template.** It sets `HTTPS_PROXY`, `NO_PROXY`, `CLAUDE_CONFIG_DIR` and `CODEX_HOME`, so the owner's shell and the runner's CLI see the same sign-in. Claude subscription runs drop `--bare` (it ignores OAuth) and run with a clean `CLAUDE_CONFIG_DIR`, without our `ANTHROPIC_BASE_URL` or auth token.

### Compliance switches

- **Per-agent switch.** `tenant_subscription(tenant, agent, enabled, allow_batch, attested_by, attested_at)` is off by default. Enabling `claude_code` requires a recorded attestation that the company accepted Anthropic's Commercial Terms, enforced by a CHECK.
- **Unmodified binaries.** The image pins each vendor binary and verifies its digest, and the runner never patches it.
- **Disclosure** for each agent and version, shown before the user connects. It covers:
  - where the credential lives, and that the agent and the owner's terminal can read it in the sandbox;
  - that only the owner can drive or watch;
  - that parallel sessions drain one plan;
  - what happens at a limit, and how to revoke at the vendor.
  - For Claude, it recommends Team or Enterprise seats over Pro or Max consumer plans.
  - Bumping the version asks everyone to consent again.
- **Legal sign-off** is the company's to obtain. This design cannot supply it.

### Verifiable on kind with fakes (graft from A)

A stub subscription profile (`stub` + `auth=subscription`, `connect=enroll`, `storage=sealed`, `rotates=true`) runs in its own pool. That way kind exercises the gate, enroll, checkout, the lease, check-in, rotation, expiry, blocked re-hand and redaction end to end without a vendor account.

| Guarantee | Check |
|---|---|
| No Claude credential reaches us | contract test: a Claude profile with `storage=none` and readable artifacts is rejected. Schema CHECK test. Isolation script: the anthropic pool cannot reach the broker. e2e with the stub's `in_session` mode: a fake `sk-ant-oat-FAKE` typed in the terminal appears in no event, report, log or DB dump |
| Owner-only | API and attach tests: a teammate gets 403 on turns, resume and tickets, and attach refuses a ticket at redeem if `authorize` fails |
| One person per credential | crypto test: a row moved to another seat fails to decrypt. Broker test: the seat always comes from the grant |
| Codex single refresher | broker tests: a second checkout is refused while the holder is live, a zombie check-in fails the generation CAS, and an empty-seat deposit takes the lease. The simulator gains seat histories with crashes between rotation and check-in |
| Blocked, not retried | simulator histories with `[stub:limit]` and `[stub:401]`: attempts never increase, the turn re-hands after `resets_at` and after resume, and a batch deadline ends `failed` with `blocker.kind` |
| Per-vendor egress | proxy unit test per port. Isolation: the anthropic pool's CONNECT to `api.github.com` is refused, and the gateway is unreachable from subscription pools |
| Revoke | revoking during a live session cancels it and deletes the sealed row, and the next checkout is 409 |

## Synthesis decision

Base **candidate B**. Fable and I picked it independently. Its compliance holds by construction: the Claude pool has no network route to the broker, the sealed table has a CHECK, Claude artifacts are `readable=False` and only checked by mtime, and the broker knows no vendor protocol. That last point is the safest place to be, because every hosted pattern here is unconfirmed by the vendors.

Grafts from A:
1. **The stub subscription profile**, so kind proves the path.
2. **Blocked turns resume in place**, with `resets_at` and `/resume`. B's terminal `BLOCKED` for batch is replaced.
3. **Narrow egress allowlists and `max_ai_credits`.**
4. **Attach re-checks `authorize` at redeem, and revoke hard-cancels.**

Fixes to B from the review:
- Claude `signed_in` uses mtime against the last rejection.
- Credits are their own field.
- The `gho_` prefix is dropped.
- The first deposit takes the Codex lease.

Rejected from A:
- **The runner reading the Claude credential file to redact it.** That puts a Claude credential in our process memory.
- **Claude batch after an attended start.** The Consumer Terms question is unresolved, and there is no tenant lever.
- **Copilot through an org GitHub App.** The required permission is unverified, and it puts a GitHub OAuth client in the broker. It stays an upgrade path once a real account confirms the permission.

## Tradeoffs accepted

- **The real credential sits in the sandbox.** The agent, a prompt injection, or the owner at the terminal can read it. We accept this in exchange for no interception and no swapping. It is the owner's own credential, in the owner's own sandbox, with egress to one vendor's hosts, and the paths into events and patches are guarded.
- **Codex's refresh token lives in one sandbox at a time.** In exchange, the vendor CLI is the only refresher, which is OpenAI's documented CI pattern. If a sandbox dies within about 5 s of a rotation, the next run asks the owner to sign in again.
- **No unattended Claude mode, and every Claude session needs a sign-in.** The disclosure points large fan-outs to company mode.
- **More warm pools**, one per vendor. Their `bufferMin` can be 0 or 1. A miss costs seconds, not correctness.
- **`signed_in` is runner-reported.** A compromised runner can lie, but it holds only its own owner's credential.
- **Identity rests on the app's verified user.** This is the biggest dependency. A bug there puts one person's plan under another's work.

## Alternatives considered

- **The gateway holds a vault and swaps tokens.** It's the shallowest option for callers, but it is exactly what Anthropic forbids, and the others would need undocumented or intercepting patterns.
- **OpenSandbox Credential Vault, or a sidecar that intercepts TLS.** Both are unavailable on gVisor and pooled sandboxes, and they intercept vendor TLS.
- **The broker refreshes Codex itself.** That would make us a non-native OAuth client of an undocumented protocol. It stays an upgrade path.
- **A long-lived personal sandbox per user.** It breaks warm pools and the "sandboxes hold nothing" cost model.
- **Pasting a Claude `setup-token` into the app for batch.** That is collecting a Claude credential.

## Open questions and risks (need a person, a real account, or legal)

1. **Identity.** Must `ActorVerifier` require the end user's OIDC ID token before any vendor is enabled? (Recommended: yes.)
2. **Claude sign-in through our terminal relay.** Does it complete inside gVisor through `dispatch-attach`? Does Anthropic read the one-time code passing through attach as keystrokes as "relaying"? Needs one real run and Anthropic's written view before Claude is enabled.
3. **Codex custody.** Is OpenAI fine with a company broker keeping a developer's `auth.json` for that developer's own tasks? How often does the CLI rotate?
4. **Vendor strings.** The error signals and host lists come from fakes and binary strings. Each needs one real-account pass. Kiro's exhaustion error has never been seen.
5. **Personal seats.** Is company code on a personal Pro, Max, Plus or Copilot Pro plan acceptable to the company? The tenant switch lets admins restrict to org seats where the vendor supports pinning (`forceLoginOrgUUID`, `forced_chatgpt_workspace_id`).

## Implementation order

1. **Pure core.** `AuthMode`, `SUBSCRIPTIONS`, `EGRESS`/`Route`, `TaskSpec` validation, `authorize`, seat-aware `admit`, blocked-turn handling in `directive_for` and `decide`, under the crash simulator. Add a registry test that renders pools, policies and proxy ports.
2. **Schema and API.** Owner, seats, consent, `tenant_subscription`, deposit tickets, enroll, resume, and the `authorize` calls in the API and attach.
3. **`credential-broker`.** `KeyProvider`, deposit, checkout, check-in, the lease, expired, revoke, and the audit.
4. **Runner.** Seat client, `signed_in` reporting, the sign-in gate, the Codex watcher, redaction, the stub subscription CLI, and subscription argv per adapter.
5. **Deploy.** Per-vendor pools and proxy ports, NetworkPolicies, gateway refusal, `up.sh`. Extend `check-isolation.sh` and `e2e.py` with the checks above.
6. **One real-account check per vendor, by a person**, before any tenant enables it.
