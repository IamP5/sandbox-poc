# Agents on each developer's own subscription (candidate B: the seat is a baton)

Sketch: [sketch/](sketch/). Files named below are deltas to the code as built (`contracts.py`, `dispatch/{domain,api,reconciler,store}.py`, `runner/adapters.py`, `db/schema.sql`) plus one new process.

## Problem

A developer connects their Claude, ChatGPT (Codex), GitHub Copilot or Kiro plan once. Their tasks then run on that plan, interactive and (where the vendor allows) unattended, with `llm-gateway` API-key mode untouched.

The vendor terms fix the shape, and they cut against the platform as built:
- **Claude**: no collecting, storing or relaying a Claude.ai credential. It exists only in that user's sandbox and dies with it.
- **No TLS interception, no token swap** at the gateway or proxy for any vendor. So the real credential must be inside the sandbox, and the CLI talks to the vendor itself. Today's invariant "a sandbox holds only a grant" is gone for this mode, and the design says so rather than hide it.
- **One person per credential.** Nobody else's turn, terminal or shell may act with it, admins included.
- **Codex rotates its refresh token**, so a stored Codex login has one live holder and one refresher.
- OpenSandbox has no users and no vault on gVisor pools. The per-user layer is ours.
- Dispatch authenticates tenants (the app), not people. `actor` is a string the app sends.

## Usage (caller's view)

```http
GET  /v1/subscriptions                      X-Actor: u-17      # [{agent, connect, stored, batch, state, tenant_enabled, consented, hint, ...}]
GET  /v1/subscriptions/codex/disclosure                         # {version, bullets[], vendor_terms_url, stored, batch, max_live}
PUT  /v1/subscriptions/codex/consent        {"version": "2026-10-25.1"}

# Connect. One way per vendor.
POST /v1/subscriptions/kiro/deposit-ticket                      # PASTE (Kiro, Copilot): {url, ticket}. The browser posts the key to the BROKER.
POST /v1/subscriptions/codex/enroll         Idempotency-Key: e1 # ENROLL (Codex): a work-less session; the owner runs `codex login --device-auth`
                                                                # Claude has no connect call: it signs in inside each session.

POST /v1/runs   X-Actor: u-17
{"tasks": [{"key": "orders", "repo": {"name": "demo"}, "instruction": "...", "interactive": false,
            "agent": {"kind": "codex", "auth": "subscription"}}]}      # "auth" defaults to "gateway": every existing caller is unchanged
```

```python
# Browser, PASTE vendors: the app backend never sees the key.
t = await app_api.post(f"/v1/subscriptions/{agent}/deposit-ticket")
await fetch(t["url"], method="POST", json={"ticket": t["ticket"], "secret": {"env:KIRO_API_KEY": key}, "expires_hint": expiry})

# Claude: the app renders state "awaiting_credential" as a sign-in screen.
async for ev in sse(f"/v1/tasks/{tid}/events"):
    if ev.type == "state" and ev.data["state"] == "awaiting_credential":
        term = await dispatch.post(f"/v1/tasks/{tid}/terminal", json={"mode": "control"})   # owner only; user runs `claude auth login`,
        ui.show_terminal(term, hint="Sign in with Anthropic")                              # opens the URL in their own browser, pastes the code back
    if ev.type == "state" and ev.data.get("blocker"):                                       # {"kind": "limit_reached", "window": "weekly", "resets_at": ...}
        ui.show_blocker(ev.data["blocker"])        # credential_expired -> "sign in again"; limit_reached -> wait or start an API-key task from the branch

# A teammate tries to continue my Codex session:
await dispatch.post(f"/v1/tasks/{tid}/turns", headers={"X-Actor": "u-99", ...})   # 403 {"error": "not_owner"}
```

A subscription task is owned by the actor who created it. Fan-out by a service (`actor` = `app`) cannot use a subscription: 422 `subscription_needs_user`. Everything else in the public API keeps its shape.

## Shape

```mermaid
flowchart LR
  app["AIDLC app / browser"] -- "runs, turns, consent, ticket" --> api["dispatch-api"]
  app -- "deposit {ticket, key} (PASTE vendors)" --> br["credential-broker :8083 (TLS)<br/>KMS, sealed rows, lease, audit"]
  api -- "intent rows, tickets" --> pg[("Postgres")]
  br --> pg
  rec["reconciler"] -- "claim from the vendor's pool; grant{owner, auth}" --> os["OpenSandbox"]
  os --> box["owner's sandbox, vendor pool<br/>runner + vendor CLI"]
  box -- "checkout / checkin / expired (grant)" --> br
  box -- "CONNECT, this vendor's hosts only" --> px["egress-proxy :314x"] --> v["vendor"]
  box -- "events, turns (grant)" --> api
```

The gateway is not on this path. Claude's pool has no route to the broker.

### Domain

| Thing | What it is | Single writer |
|---|---|---|
| **Owner** | The actor who created the task (`TaskSpec.owner`, stamped by the API from a verified `Actor`, never from the body). Every task has one; `app` for service runs | API, at creation |
| **Route** | `AGENTS[kind].route(auth)` = `(Credential, EgressProfile)`. `Credential` gains `USER_SEAT`. Pool, proxy port, host list and broker reachability derive from the profile via the `EGRESS` table | `contracts.py` (data) |
| **SubscriptionProfile** | Per vendor: `connect` (`in_session`, `enroll`, `paste`), `storage` (`none`, `sealed`), `rotates`, `max_live_per_owner`, `artifacts`, `tenant_attestation`, `disclosure_version`. `batch_allowed` is derived: stored means unattended is possible | `contracts.py` |
| **Seat** | `(tenant, owner, agent)`: consent, plus for stored vendors a sealed credential with state `connected / expired / revoked` and a `generation` fence | consent: API. Credential, lease, audit: broker only |
| **Purpose** | `work`, or `enroll`: the same Task, Attempt, sandbox and terminal, with no repo and no turn. Its only job is a captured credential | API (spec) |
| **signed_in** | A fact the runner re-derives and reports on every poll. While false on a subscription attempt no turn is handed out and the phase is `awaiting_credential` | ingest |
| **Blocker** | A turn ends `blocked` with `credential_expired`, `limit_reached` (window, `resets_at`) or `not_entitled`. Never `infra`, never retried | runner report |

`authorize(spec, actor, act)` in `domain.py` is the only owner check. `admit` gains one rule: FIFO within `max_live_per_owner` per `(tenant, owner, agent)`. Codex has 1, so a second Codex task of the same person queues without taking a sandbox.

Interface depth: the app learns one field (`agent.auth`), four read calls, two connect calls and a blocker. The vendors' differences (artifacts, hosts, caps, connect method, attestation) are rows in one table. The broker's whole runner-facing surface is three calls.

### Per vendor

| | Claude Code | Codex | Copilot | Kiro |
|---|---|---|---|---|
| Connect | `in_session`: owner runs `claude auth login` at the session terminal, every session | `enroll`: work-less session, owner runs `codex login --device-auth`, runner captures `auth.json` | `paste`: fine-grained PAT with "Copilot Requests" (or `gho_`/`ghu_`), browser to broker | `paste`: `ksk_` API key from app.kiro.dev (paid tiers) |
| Stored by us | **No.** Nothing exists outside the sandbox | Sealed `auth.json` | Sealed token | Sealed key |
| In the sandbox | `~/.claude/.credentials.json`, written by the CLI. The runner only `stat`s it | `~/.codex/auth.json`, 0600, written by the runner | `COPILOT_GITHUB_TOKEN` in the child's env | `KIRO_API_KEY` in the child's env |
| Interactive | yes (sign-in gate each session) | yes | yes | yes |
| Batch | **no.** 422: with nothing stored, unattended has no credential, and Consumer Terms bar automation off the API key | yes, if the tenant allows | yes, if the tenant allows | yes, if the tenant allows |
| Concurrency | 2 live per owner (each needs a human sign-in) | **1** (baton) | 3 | 2 |
| Refresh | the CLI, inside the sandbox | the CLI, inside the sandbox; the runner writes each rotation back (below) | none: static token | none: static key |
| Retry on infra loss | none (`attempts_allowed = 1`): a new sandbox needs a new sign-in, the owner decides | yes: a new attempt checks out again | yes | yes |
| Egress (CONNECT only) | `.anthropic.com`, `.claude.com`, `.claude.ai` | `.chatgpt.com`, `.openai.com` | `.github.com`, `.githubcopilot.com` | `.kiro.dev`, `.amazonaws.com` |
| Reaches broker | no | yes | yes | yes |
| Limit signal | exit 1 + 429 + "hit your session/weekly limit" + reset time | `usage_limit_reached` JSONL error | 402 quota, 429 rate limit | throttling text (schema never captured) |
| Tenant switch | `claude_code` needs an admin attestation of Anthropic's Commercial Terms | enable | enable | enable |

### Connect flows

- **Claude.** A session starts as any interactive task. The runner is ready, sees no credential, reports `signed_in=0`, the phase becomes `awaiting_credential`, and turn 1 is held. The owner attaches the terminal, runs Anthropic's own login in the sandbox, and pastes the code back there. The runner sees the file appear (a `stat`), reports `signed_in=1`, and turn 1 runs. If nobody signs in within `signin_timeout_s` (15 min) the task ends `blocked: credential_required`. The runner has no broker URL and its pool has no route to the broker, so uploading is impossible by construction, not by code review.
- **Codex.** `POST .../enroll` creates a `Purpose.ENROLL` task in the Codex pool. Its runner checks out with nothing stored (taking the baton), writes `config.toml` with `cli_auth_credentials_store = "file"`, and waits in `awaiting_credential`. The owner runs `codex login --device-auth` at the terminal and approves in their own browser. The runner sees a valid `auth.json`, checks it in, and closes the session. The task is `succeeded` and the seat is `connected`.
- **Copilot, Kiro.** The app calls `deposit-ticket` (needs consent, 5 min, one use, hash stored; same pattern as `attach_ticket`). The browser posts the key to the broker, which checks the prefix, seals it and answers. The app backend and dispatch-api never see it.

### Where a credential lives and how it moves

Stored vendors only. The broker is the one process that can read it:

- **At rest.** `seat_credential` holds AES-256-GCM ciphertext under a per-write data key. The data key is wrapped by the KMS key with `(tenant, owner, agent)` as encryption context and AAD, so a copied row will not open under another seat and an IAM policy can scope Decrypt per tenant. Only `aidlc_broker` can `SELECT sealed`. `seat_status` is the view everyone else reads. Revoking nulls the row, which destroys the only wrapped key (crypto-shred). The kind cluster uses a file KEK behind the same `KeyProvider`.
- **Delivery.** The runner calls `checkout` with its attempt grant over TLS. The seat comes from the grant (`tenant`, `owner`, `agent`), so there is no parameter that names someone else's. The broker also checks that the attempt is live and bound to the grant's sandbox id. The material goes into runner memory and then into a 0600 file under `HOME` or the agent child's env. Never a CR, the work tree, the runner's own env, an event or a log. The reconciler, the API and attach never see it.
- **Refresh.** The broker never speaks to a vendor and never refreshes anything. Only Codex rotates. Its holder holds the baton (a `seat_lease` row; `admit` already allows one live attempt per Codex seat, the lease is the backstop). The runner hashes `auth.json` every 5 s and after each turn and calls `checkin(base_generation, material)` on change. The broker accepts it only from the holder and only against the current generation, then bumps it. A sandbox that lost the baton cannot overwrite the next holder's login. The baton is freed when the holder attempt gets an outcome, so a crash cannot wedge a seat. There is one refresher at a time, and it is the vendor's own CLI.
- **Expiry.** The adapter classifies the vendor's answer (`SIGNALS`, one table). The runner reports `blocked / credential_expired`, calls `expired(generation)` (a stale generation cannot expire a newer login), and `signed_in` falls. An interactive task goes to `awaiting_credential` and the owner signs in again at the terminal, which for Codex is checked in and replaces the dead blob. A batch task ends `BLOCKED` (a new terminal phase). Expired keeps the blob, so one transient 401 cannot destroy a good login.
- **Revoke.** `DELETE /v1/subscriptions/{agent}` (owner, or an admin for offboarding) writes a `seat_intent` and closes the owner's live tasks of that agent. The broker destroys the row. The UI says plainly that this removes our copy; the token itself is revoked at the vendor (link in the disclosure).
- **Audit.** `credential_audit` is append-only: deposited, enrolled, checked_out, checked_in, stale_checkin, expired, revoked, denied, each with task, attempt, actor and generation, never material. The owner reads their own seat's trail.
- **Leak paths out of the sandbox.** The runner redacts every known secret value from events, summaries and blocker text, refuses to publish a patch that contains one (the turn fails `credential in diff`), and keeps `.claude/`, `.codex/`, `.copilot/`, `.kiro/` out of `git add -A`. For Claude it knows no value (it never reads the file), so it relies on path rules only.

### Owner-only rules

| Action on a subscription task | Who |
|---|---|
| Create, send a turn (incl. interrupt) | owner |
| Terminal, control or view, takeover | owner. A viewer of a shell sees what the shell shows, which can be a token. Tenant `terminal_control=false` still wins |
| Close, cancel | owner, or a tenant admin (ending a session does not use the plan) |
| Read state, events, patch, branch | any actor in the tenant: work product. Events are redacted before they leave the sandbox |
| Revoke a seat, see the roster and audit | owner (own seat); admin (any, no secrets) |
| Read a credential | nobody. Only a live attempt of that owner's own seat, by checkout |

`turn.actor` becomes the verified actor, not a body field. Retries (attempt n+1) keep the owner. Gateway-mode tasks keep today's rules.

### Network and the gateway

Each vendor gets its own pool, label and proxy port from `EGRESS`. The pool's NetworkPolicy allows DNS, git-server, ingest, that vendor's `egress-proxy` port, and the broker only if the rule says so. The proxy still tunnels CONNECT to allowlisted hosts on 443 and never terminates TLS, so it cannot read, add or swap a header. A compromised Claude sandbox reaches Anthropic and nothing else, not even Codex's hosts. Pools, policies, listeners and the manifests are rendered from `EGRESS`, and `tests/test_registry.py` fails the build if `deploy/` disagrees.

The gateway does nothing for a subscription run. It rejects subscription grants on its LLM and vendor-key routes, so a seat can never spend a company key, and `keda_active_attempts` counts only gateway-mode attempts so the gateway can scale to zero.

### Limits

The vendor's own error is the signal. `max_budget_usd` does not apply (a plan's spend never passes our gateway); `agent.usage` events still stream for display. A `limit_reached` turn does not fail the session: it stays `idle` with the blocker (window, `resets_at` when stated) so the owner can wait, or start an API-key task from the branch head. In a batch task it ends `BLOCKED`. Per-user concurrency is `admit` plus `max_live_per_owner`. 429 is never retried: burning attempts on an exhausted plan helps nobody.

### Compliance switches

- `tenant_subscription(tenant, agent, enabled, allow_batch, attested_by, attested_at)`. Off by default for every vendor. Admin-only `PUT /v1/admin/subscriptions/{agent}`.
- Enabling `claude_code` requires an attestation of Anthropic's Commercial Terms, enforced by a CHECK and recorded with who and when. The image build installs the vendor binary from its signed release and the runner never patches it (`install_check` plus a pinned digest). The company also needs its own legal sign-off, which this design cannot supply.
- `allow_batch` is a separate lever: an admin can keep a vendor interactive-only even where it could run unattended (Codex and Copilot automation terms are not clear-cut).
- Before connecting, the owner sees the `Disclosure` for `(agent, version)` from the profile: where it lives (sandbox only, or sealed and by whom), that only they can run on it, that parallel sessions drain one plan, what happens at a limit, how to revoke at the vendor, and the vendor terms link. Consent is recorded per version; bumping `disclosure_version` re-asks everyone.

### What is invariant (and where it is enforced)

1. No Claude credential reaches a process of ours: `Storage.NONE` forbids readable artifacts (`__post_init__`), the runner has no broker client, the pool has no broker route, and `seat_credential` CHECKs `agent <> 'claude_code'`.
2. A credential is used only for its owner's tasks: `authorize` at the API, seat taken from the grant at the broker, owner immutable in the spec, retries keep the owner.
3. One refresher for a rotating login: `admit` queue, broker lease, `generation` fence.
4. A seat never spends company keys and the reverse: grant `auth` checked at the gateway.

## Synthesis decision

Filled in by the arena orchestrator. Candidate B stands alone here: sealed opaque blobs with a baton, enrollment as a task purpose, a single `Route`/`SubscriptionProfile` registry.

## Tradeoffs accepted

- We accept that the real credential sits in the sandbox (a person at the terminal, or an agent steered by a prompt injection, can read it) in exchange for no interception and no swapping. It is the owner's own credential in the owner's own sandbox, egress reaches one vendor's hosts, and the leak paths into events and patches are guarded. Codex's refresh token is the worst case: it lives as long as the owner keeps the seat.
- We accept a baton lost to a hard kill: if a sandbox dies within about 5 s of a Codex rotation, the stored refresh token is stale and the next run reports `credential_expired`. We chose the vendor CLI as the only refresher over a broker that speaks OpenAI's refresh endpoint.
- We accept that Claude has no unattended mode and no automatic retry. Each session needs a human sign-in.
- We accept that an idle interactive Codex session holds the owner's only slot until its idle timeout.
- We accept that `signed_in` is runner-reported. A compromised runner can lie, but it holds only its own owner's credential.
- We accept no pre-flight validation of a pasted key. A typo surfaces as `credential_expired` on first use, in exchange for a broker that makes no vendor call.
- We accept a per-vendor pool and proxy port (more pools, more warm memory) in exchange for no cross-vendor egress.
- We accept that the same seat is shared across the owner's parallel sessions for Copilot and Kiro. It is one person, as the terms require.

## Alternatives considered

- **Gateway-held vault with token swap** (the research's suggestion). Shallow for callers, but it is exactly what the terms forbid for Claude and what the task rules out for all four. Rejected outright.
- **OpenSandbox Credential Vault or an MITM sidecar.** Unavailable on gVisor and `poolRef`, and it intercepts vendor TLS. Rejected.
- **Broker refreshes Codex tokens and hands the sandbox an access token only.** Smaller secret in the sandbox, but the broker would own OpenAI's undocumented refresh protocol and client id and break with each CLI release. Kept as an upgrade path.
- **A separate enrollment service and lifecycle.** Would re-implement claim, bind, strays, terminal and timeouts. `Purpose.ENROLL` reuses all of it for four small special cases in `domain.py`.
- **Two connect paths per vendor** (paste or enroll for Codex, and so on). More UX, but an agent copying the nearest path keeps both alive. One `Connect` per profile.
- **Per-turn checkout instead of per-session.** The sandbox would hold no credential while idle, but a terminal user needs one, and it adds a wait state per turn.
- **A long-lived personal sandbox per user holding every login.** One sign-in per vendor, but it breaks "sandboxes hold nothing worth saving", the warm-pool model and the cost model.
- **Letting the user paste a Claude `setup-token` into the app** for batch. That is collecting a Claude.ai credential.
- **One shared vendor pool with a union allowlist** (today's `VENDOR_PROXY`). Fewer pools, but a compromised sandbox reaches every vendor.

## Open questions and risks

1. **Identity.** Dispatch trusts the app's `actor`. Is the app's per-user auth strong enough to carry "one person per credential"? The `ActorVerifier` seam lets prod require the end user's OIDC ID token; should it be mandatory before any vendor is enabled? This is the biggest risk. Every other rule hangs on it, and a bug in the app silently puts one person's plan under another's work.
2. **Claude's terminal.** The login code passes through `dispatch-attach` as keystrokes. It is a one-time code bound to a PKCE verifier that stays in the sandbox, and attach stores counts only. Does Anthropic read that as "relaying"? Does `claude auth login` work headless in this PTY at all? Needs a human run and Anthropic's written view before Claude is enabled for anyone.
3. **Codex baton.** How often does the CLI rotate, and how fast does it write? If rotation happens more than every few minutes, the 5 s watch window matters. Does OpenAI object to a refresh token used from cluster egress IPs?
4. **Vendor strings.** `SIGNALS` and the egress host lists come from fakes and binary strings. Each needs one real-account pass (Kiro's exhaustion shape was never seen; Copilot needs the exact permission for `ghu_`).
5. **Dropping `--bare`** for Claude subscription runs means user settings and hooks in `~/.claude` load. Is a clean `CLAUDE_CONFIG_DIR` enough?
6. **`.amazonaws.com` for Kiro** is a broad exfiltration channel. Can the proxy allowlist support `q.*.amazonaws.com`-style patterns?
7. **Admin takeover.** Should an admin ever view a subscription terminal for support? We say no. Do the tenants?

## Next implementation step

Land the pure core with tests first: `AuthMode`, `SUBSCRIPTIONS`, `EGRESS`/`Route`, `TaskSpec` validation, `authorize`, the seat-aware `admit` and `refuse_start`, plus the registry test that renders pools, policies and proxy ports.
