# Kiro CLI on a user's own Kiro subscription

Can a developer run Kiro CLI headless in a sandbox against **their own** Kiro
subscription (Free / Pro / Pro+ / Pro Max / Power, Builder ID, IAM Identity
Center / enterprise), instead of a company vendor key?

As of 2026-10-25. Binary inspected: `aidlc/agent-sandbox:dev`, `kiro-cli`
2.34.0 (`/opt/kiro/kirocli/bin`, symlinked `/usr/local/bin`), run offline with
`--network none` and fake input only. Verdict: **ISSUES.**

Legacy note: Kiro CLI is the rebrand of the **Amazon Q Developer CLI** (`q` /
`qchat` shims still ship in the image, `Q_*` env vars, `codewhispererstreaming`
on the wire, profile ARNs `arn:aws:codewhisperer:...`). The subscription story
below is the Kiro one; it does not change the answer for Q.

## 1. Auth

- **Login methods** `kiro-cli login` with `--license free` (AWS Builder ID,
  Google, GitHub social) or `--license pro` (IAM Identity Center, needs
  `--identity-provider <start-url>` + `--region`); enterprise **External IdP**
  (Okta, Microsoft Entra) via work email / Start URL [O: `kiro-cli login
  --help`; S: https://kiro.dev/docs/getting-started/authentication/]. Observed
  auth modes in the binary: `BuilderId`, `IdentityCenter`, social, `EXTERNAL_IDP`
  (EnterpriseExternalIdp), `API_KEY` [O: strings].
- **Device flow** `--use-device-flow` exists [O: `--help`]; it is the default on
  a machine with no browser — CLI prints a URL + one-time code [S: auth doc].
  "External identity provider (IdP) login is not currently supported with device
  flow authentication" and an org admin "can turn off device flow sign-in for a
  Kiro profile" [S: auth doc] (observed: "Your organization has disabled device
  flow sign-in. Use browser sign-in." [O]).
- **`KIRO_API_KEY` (`ksk_...`)** Per-user. Created at app.kiro.dev → API Keys;
  "The full key value is only shown at creation time." "API key based
  authentication is only available for Kiro Pro, Pro+, Pro Max, and Power
  subscribers." Admin-managed subs: "your Kiro admin needs to enable API key
  authentication first." "API keys are long-lived credentials." Revoke in the
  Kiro web console. "Credits consumed using the API key are decremented from
  your subscription credits." [S: auth doc]. Precedence: live browser session >
  `KIRO_API_KEY` > prompt; `kiro-cli whoami` shows which [S].
- **Token storage** SQLite under `KIRO_HOME`/`KIRO_DATA_DIR` (default
  `~/.local/share/kiro` family; `data.sqlite3`), with a dedicated `auth_kv`
  table deliberately separated "to ensure the data is not available in all the
  same places that the state is available" [O: embedded migration SQL]. Device
  registration + refresh tokens held in a "secret store" [O].
- **Refresh** OAuth refresh-token flow against `prod.us-east-1.auth.desktop.kiro.dev`
  (`kiro/auth/getAccessToken`, `forceRefresh`, `expiresAt`); social/IdP refresh
  keyed `kirocli:social:token`, `kirocli:external-idp:token`, device reg
  `kirocli:odic:*` [O]. The `ksk_` path calls "GetProfile succeeded for API key"
  — the key is presented, a profile ARN resolved, and short-lived creds minted
  server-side [O; I].
- **Headless/CI guidance** Official: set `KIRO_API_KEY` as a CI secret, run
  `kiro-cli chat --no-interactive "..."` (PowerShell variant shown); "For
  interactive sessions, use browser-based sign-in instead." [S: auth doc].

## 2. Can the credential stay OUTSIDE the sandbox?

**Not cleanly.** Kiro has no custom base URL and no BYOK endpoint; only
`HTTP_PROXY` / `HTTPS_PROXY` / `ALL_PROXY` / `NO_PROXY` are honored [O: strings;
S: https://kiro.dev/docs/privacy-and-security/firewalls.md]. So keeping the key
out of the sandbox means a TLS-intercepting egress proxy, not a header injector.

Hosts and credential types on the wire [O: strings]:

| Host | Purpose | Credential |
|---|---|---|
| `prod.us-east-1.auth.desktop.kiro.dev` | ksk_/SSO token exchange, refresh | API key / OAuth refresh token → bearer |
| `oidc(.sso)`, `portal.sso`, `view.awsapps.com/start` | IAM Identity Center / Builder ID OIDC | device-code / OIDC |
| `q.<region>.amazonaws.com` | model traffic (`codewhispererstreaming`) | **SigV4** (`security_token`, `SignedHeaders`, `x-amzn-kiro-profile-arn`) |
| `runtime.<region>.kiro.dev`, `management.<region>.kiro.dev` | KAS / V3 sessions | bearer (`TokenTypeInterceptor`) |
| `*.telemetry.*.kiro.dev`, `client-telemetry.*.amazonaws.com` | telemetry | — |

TLS-interception feasibility (the binary is **Rust**, so Node CA env vars like
`NODE_EXTRA_CA_CERTS` do not apply):

- **No certificate/SPKI pinning found** [O: absence across both binaries].
- TLS roots come from the **system trust store**: `kiro-cli-chat` uses
  `rustls-platform-verifier` 0.7 + `reqwest`/`hyper-rustls`; `kiro-cli` uses
  `rustls-native-certs` (`with_native_roots`). `openssl-probe` paths and
  `SSL_CERT_FILE` / `SSL_CERT_DIR` are compiled in [O]. CONNECT tunneling is
  supported ("tunneling HTTPS over proxy") [O].
- So a custom CA added to the image trust store (`update-ca-certificates` at
  build, or `SSL_CERT_FILE`) **would be trusted** — MITM is technically
  possible.

But a proxy cannot just inject an `Authorization` header, because the model path
to `q.*.amazonaws.com` is **SigV4-signed over its headers**: to hold the key
outside, the proxy must terminate TLS, perform the `ksk_→GetProfile→STS` exchange
itself, and re-sign every request — i.e. reimplement Kiro's auth broker, brittle
across CLI versions, and arguably the "route requests outside Kiro's native
interfaces" the pricing page warns against. **Realistic option: inject the
per-user `KIRO_API_KEY` into the sandbox env per attempt** (as the current
vendor-key design does), accepting that the agent or a terminal user can read
it from `/proc`/env — now a long-lived, user-scoped key.

## 3. Terms / policy

Kiro is licensed as **AWS Content** under the **AWS Customer Agreement** (or
other AWS agreement), the **AWS Intellectual Property License**, and the **AWS
Service Terms** [S: https://kiro.dev/license/]. No standalone "kiro.dev/terms"
page (404); AWS AUP + Responsible AI Policy apply [S: https://kiro.dev/powers/terms/].

- **Allowed** Headless / CI automation with `KIRO_API_KEY` is explicitly
  documented and sanctioned [S: auth doc] — the CLI is a "native interface."
  Each developer's own key drawing their own subscription credits is the
  intended per-user model.
- **Allowed** Paid tiers get output indemnity and are not used to train
  foundation models [S: https://kiro.dev/enterprise/, Service Terms 50.x].
- **Disallowed / risky** API keys are per-user long-lived secrets shown once;
  nothing authorizes a platform to mint, hold, or pool other users' keys as a
  shared vendor credential — that is credential sharing / seat circumvention
  under enterprise terms. Admin-managed subs can have API-key auth **disabled**,
  and device flow disabled per profile.
- **Unclear** Whether a hosted platform submitting prompts under a developer's
  key counts as "acting on behalf of the user" vs. the user's own automated use;
  Free Tier / individual inputs may be retained (up to 60 days) and used to
  improve the service and are subject to Bedrock abuse monitoring [S: Service
  Terms 4-8/4-12/4-14]. Quote: Free Tier inputs kept "to detect activity that
  violates the Agreement."

## 4. Limits

- **Monthly credits** (unified pool, consumed fractionally per request; model
  multipliers apply): Free 50, Pro 1,000, Pro+ 2,000, Pro Max 5,000, Power
  10,000 [S: https://kiro.dev/docs/billing/, https://kiro.dev/pricing/]. Legacy
  split (vibe/spec requests) is superseded by credits [S: pricing blog].
- **Overage** Add-on credits $0.04 each (paid plans; opt-in), expire 12 months;
  Enterprise overage disabled by default [S: pricing]. Free has no add-ons.
- **Concurrency** Not documented anywhere [O: absent].
- **Error shape when exhausted** Not documented. Binary carries plan enums
  `FREE/PRO/PRO_MAX/POWER/POOLING`, a `MONTHLY_REQUEST_COUNT` retry classifier,
  and `ThrottlingException` / `AdminJustInTimeThrottling` / "Encountered
  unexpectedly high load" handling [O]. Headless exit codes: 0 ok, 1 failure
  (auth/args), 3 MCP startup, 4 agent-not-found [S: exit-codes doc]; credit
  exhaustion most likely surfaces as a throttling/service error on the stream,
  not a distinct exit code [I].

## Implications for a platform

- **Per-user subscriptions are viable only by putting the user's `ksk_` key
  inside the sandbox per attempt** — same shape as today's vendor-key path, just
  user-scoped. Keep it in env/`/proc`, never on disk or in manifests; state the
  residual read risk.
- **Long-lived key is the main downgrade vs. company keys.** `ksk_` has no TTL;
  a leaked key spends the dev's credits until they manually revoke. Mitigate:
  short-lived per-session pools, egress allowlist to Kiro hosts only, and a
  revoke runbook — but there is no scoped/expiring variant to issue.
- **MITM-inject (key outside the sandbox) is possible but not worth it.** No
  pinning + native CA roots make a build-time custom CA trusted, but SigV4 on
  `q.*.amazonaws.com` forces the proxy to reimplement Kiro's auth/signing
  exchange — fragile across versions and against the spirit of the terms.
- **Gate on plan + admin settings.** Only Pro/Pro+/Pro Max/Power can issue keys;
  enterprise admins may disable API-key auth or device flow. Detect `whoami` /
  `GetProfile` failure (exit 1) and surface "not entitled" rather than retrying.
- **Egress unchanged from the vendor-key design:** allow `*.kiro.dev`,
  `q.*.amazonaws.com`, the SSO/OIDC + `view.awsapps.com` auth hosts, and the
  telemetry host, through the CONNECT-only proxy; everything else stays blocked.
- **No budget cap.** Kiro has no turn/budget flag and its spend never passes the
  gateway, so per-user credit burn is invisible to us — cap via pool TTL and
  attempt count, and warn that throttling/credit errors appear only on the
  stream.
