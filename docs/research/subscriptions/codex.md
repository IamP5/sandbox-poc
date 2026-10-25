# Codex CLI on a developer's ChatGPT plan

Checked 2026-10-25 against `@openai/codex` 0.164.0. Tags: [S: url] sourced, [O] observed in a scratch dir with fake tokens and a local fake server (no real OpenAI endpoint was called; outbound proxy was pointed at a dead port), [I] inferred.

Shorthand: AUTH = https://learn.chatgpt.com/docs/auth, CICD = https://learn.chatgpt.com/docs/auth/ci-cd-auth, GW = https://learn.chatgpt.com/docs/enterprise/sign-in-with-chatgpt-through-a-gateway, PRICING = https://learn.chatgpt.com/docs/pricing (the developers.openai.com/codex/* URLs 308-redirect to these).

## 1. Auth

- **Methods.** `codex login` (browser, localhost callback on port 1455), `codex login --device-auth` (beta; must be enabled in ChatGPT security settings or by a workspace admin), `codex login --with-api-key` (stdin), and `codex login --with-access-token` (stdin, `CODEX_ACCESS_TOKEN`) [O: `codex login --help`; S: AUTH].
- **Access tokens are Enterprise-only.** Enterprise admins can let users mint Codex access tokens for "trusted, non-interactive local workflows" such as private CI [S: AUTH].
- **Storage.** `cli_auth_credentials_store` = `file` | `keyring` | `auto` | `ephemeral`. With `file`, credentials live in `$CODEX_HOME/auth.json` (default `~/.codex`). AUTH says to treat the file like a password [S: AUTH].
- **auth.json shape.** `{auth_mode:"chatgpt", OPENAI_API_KEY:null, tokens:{id_token, access_token, refresh_token, account_id}, last_refresh}` [O]. The CLI read the plan type and account id from the `https://api.openai.com/auth` claim of the JWT [O: fake JWTs with `chatgpt_plan_type`/`chatgpt_account_id` were accepted].
- **Refresh.**
  - Docs: Codex refreshes when `last_refresh` is older than about 8 days, and on a 401 it refreshes and retries. It writes the new tokens back to `auth.json` [S: CICD]. No token lifetimes are published [S: AUTH, CICD].
  - Observed with an expired `access_token` JWT: the CLI did `POST <refresh-url>` with a JSON body containing `client_id:"app_EMoamEEZ73f0CkXaXp7hrann"`, `grant_type:"refresh_token"`, `refresh_reason:"proactive_expiry"` and `refresh_token`. It then rewrote `auth.json` with the new tokens and `last_refresh` [O; the URL was redirected with `CODEX_REFRESH_TOKEN_URL_OVERRIDE`].
  - With a valid `exp` and `last_refresh` 55 days old, `exec` did not refresh [O]. So in exec the trigger seemed to be the JWT `exp`, not the 8-day rule [I].
  - On a 401 the CLI first re-read `auth.json` from disk (`auth_recovery_mode="managed"`, `phase="reload"`) and then retried [O].
- **`preferred_auth_method`.** Not documented. The current keys are `forced_login_method = "chatgpt"|"api"` and `forced_chatgpt_workspace_id`. On a mismatch, Codex logs out and exits [S: AUTH].
- **Headless and CI.** The official fallbacks are to copy `~/.codex/auth.json` to the box (scp, `docker cp`) or forward port 1455 over SSH [S: AUTH].
  - The CI guide supports ChatGPT auth only on "trusted, private infrastructure", with one `auth.json` per runner or per serialized stream [S: CICD].
  - The same guide says never to share one `auth.json` across concurrent jobs or machines, because a refresh rotates the token for everyone [S: CICD].
  - It also says not to use this for public or OSS repos, and that API keys remain the recommended choice for automation [S: CICD; S: PRICING].
- **Other surfaces.**
  - Codex cloud requires ChatGPT sign-in, with MFA [S: AUTH].
  - The IDE extension shares the CLI's cached login [S: AUTH].
  - `openai/codex-action` documents only `openai-api-key`, fed through a Responses API proxy. Its README says the key "still flows through the proxy" [S: https://github.com/openai/codex-action].

## 2. Can the credential stay outside the sandbox?

- **Endpoint and headers.** With ChatGPT auth, a turn is `POST {chatgpt_base_url}/codex/responses` (default `https://chatgpt.com/backend-api/codex`) [S: GW; O]. Headers observed [O]:
  - `authorization: Bearer <access_token>`
  - `chatgpt-account-id: <account_id>`
  - `originator: codex_exec`
  - `user-agent: codex_exec/0.164.0 (...)`
  - `session-id`, `thread-id`, `x-client-request-id`, `x-codex-window-id`, `x-codex-turn-metadata`, `x-codex-beta-features`, `x-openai-internal-codex-responses-lite: true`
- **Body.** Responses API with `stream:true` and `store:false` [O]. The default model was `gpt-6.1-sol` [O].
- **Side traffic.** The CLI also called `GET /codex/models`, `/wham/accounts/check` (workspace routing discovery), `/wham/settings/user`, `/ps/plugins/*`, `/plugins/featured` and `POST /ps/mcp` with the same bearer token [O].
  - With the built-in provider and `chatgpt_base_url` pointed at a stub, an unrecognised `/wham/accounts/check` answer was fatal: "selected workspace missing from routing discovery" [O].
- **The custom provider works.** The officially documented pattern is `[model_providers.gw] base_url=".../backend-api/codex", wire_api="responses", requires_openai_auth=true`, with the gateway forwarding `/models` and `/responses` to `chatgpt.com/backend-api/codex` [S: GW].
  - Against a local fake, this ran end to end (`turn.completed`, exit 0). Plugin and settings failures were non-fatal [O].
  - The app-server README says "explicitly external-auth providers bypass discovery" [S: https://github.com/openai/codex/blob/main/codex-rs/app-server/README.md].
- **A placeholder auth.json works on the wire.** The sandbox got an `auth.json` with a fake JWT `access_token` (exp +1 year) and an empty `refresh_token`. Codex sent the placeholder bearer plus `chatgpt-account-id` and completed the turn. It made no refresh attempt, and a 401 led to reload and retry with no refresh call [O].
  - So a gateway can replace `Authorization` with the developer's real token, and the real token and refresh token never enter the sandbox [I].
  - The documented gateway mode is different: it adds a gateway credential and forwards the ChatGPT headers "unchanged". The docs do not describe token injection [S: GW]. Injection is our own design and is not endorsed [I].
- **Central refresh is possible.**
  - The refresh endpoint is a plain OAuth refresh-token grant (default `auth.openai.com`, overridable via `CODEX_REFRESH_TOKEN_URL_OVERRIDE`) [O; strings].
  - A broker can hold `{access, refresh, id}` per developer, refresh before expiry, and serialise refreshes per account, which is what CICD's "one auth.json per stream" rule requires [I].
  - If the sandbox gets the placeholder, the CLI never refreshes as long as the fake `exp` is far in the future [O].
- **Other routes.**
  - The binary also has an external-token mode (`chatgptAuthTokens`), which CICD names as distinct from file auth [O: strings; S: CICD]. It was not exercised.
  - An HTTPS MITM proxy would also work (`CODEX_CA_CERTIFICATE` is honoured [S: AUTH]), but it is needless given the `base_url` route [I].
- **Error passthrough.** An upstream 429 with `{"error":{"type":"usage_limit_reached",...}}` surfaced as a JSONL `error` and `turn.failed` with "You've hit your usage limit. Upgrade to Pro ... or try again later.", exit 1 [O].

## 3. Terms and policy

- **Allowed.**
  - Codex is "included in your ChatGPT Free, Go, Plus, Pro, Business, Edu, or Enterprise plan" [S: PRICING].
  - Running it headless on your own trusted runner with your own copied `auth.json` is documented [S: AUTH, CICD].
  - On 2026-09-29, OpenAI also opened "Sign in with ChatGPT" so Plus and Pro plan usage can be spent in named partner apps such as OpenCode, Amp and Warp, with per-app weekly caps [S: https://xenospectrum.com/en/chatgpt-sign-in-subscription-apps/; S: https://daily.dev/posts/openai-makes-sign-in-with-chatgpt-a-way-to-use-your-subscription-in-third-party-developer-tools-7ewaoo6ze]. Those are secondary sources; the OpenAI primary page was not fetched.
- **Disallowed.**
  - Consumer Terms forbid sharing account credentials or making your account available to anyone else, and they bar automated extraction of "data or Output" [S: https://open.windriver.com/info/uni-license-list/licenses/openai-tou-20241211.html (archived copy); openai.com returned 403].
  - The Services Agreement (Business and Enterprise), effective 2026-01-01, says: "will not share Account access credentials or individual login credentials between multiple users" [S: https://openai.com/policies/services-agreement/].
  - The same agreement says seats are "used by, a single End User", and it bars reselling or leasing access [S: services agreement].
  - Using one developer's plan to run other people's tasks is therefore out [I from S].
  - CICD also rules out concurrent jobs on one `auth.json` and use on public or OSS repos [S: CICD].
- **Unclear.**
  - Whether a company platform that holds a developer's tokens and runs that developer's own tasks counts as the user's own use. It is plausibly fine per user, but it is not addressed [I].
  - Whether the generic "programmatic extraction" clause covers agent automation at all. Secondary analysis says it sits awkwardly with Codex's own CLI and that OpenAI has made no Anthropic-style ban [S: https://zylos.ai/research/2026-07-13-subscription-auth-boundaries-official-cli-agent-automation].
  - Business and Enterprise workspace rules: admins control sign-in through workspace membership and seats, can enforce `cli_auth_credentials_store` and `chatgpt_base_url`, and can pin a workspace [S: AUTH]. That means a workspace admin can block or allow this pattern centrally [I].

## 4. Limits

- **Windows.** A rolling 5-hour window plus "Weekly limits may also apply" [S: PRICING].
  - Plus and Standard Business get about 15-160 local messages per 5 hours on GPT-6.1 Sol, 5-45 on GPT-6 Astra, and 350-3,000 on GPT-6 Luna [S: PRICING].
  - Pro "currently has no five-hour limit" [S: PRICING]. Its 5-hour window was removed and restored for some plans during 2026, so the window is volatile [S: https://pasqualepillitteri.it/en/news/12697/openai-5-hour-codex-chatgpt-work-limit-plus].
  - Enterprise and Edu on flexible pricing have no fixed limits and draw on credits [S: PRICING].
- **When a limit is hit.** The current turn can finish, subject to fair use. After that, buy credits or fall back to an API key [S: PRICING].
  - The limit is shared across Codex local, cloud and IDE use, and since 2026-09-29 also with partner apps [S: PRICING; S: xenospectrum].
  - `/status` shows 5-hour and weekly usage [S: https://inventivehq.com/blog/codex-cli-usage-rate-limits].
  - The binary parses `x-codex-primary-*`, `x-codex-active-limit`, `x-codex-credits-*` and `x-codex-rate-limit-reached-type` response headers [O: strings].
- **Concurrency.** No published per-plan concurrency limit [S: PRICING is silent]. CICD's no-concurrent-`auth.json` rule is about token rotation, not quota [S: CICD].
- **Error shape.** HTTP 429 `usage_limit_reached` becomes JSONL `turn.failed` with the "usage limit" message and exit 1 [O against a fake that mimicked it]. The real body was not observed.
- **Models.**
  - Plus: GPT-6.1 Sol and GPT-6 Luna. Free and Go: GPT-6 Luna, subject to rollout [S: PRICING].
  - Enterprise and Edu have 6.1 Sol off until an admin enables it [S: PRICING].
  - API-key mode follows the key's models [S: PRICING].

## Implications for a platform

- Keep our gateway pattern. Give the sandbox a placeholder `auth.json` (fake far-future JWT, empty refresh token, real `account_id`) and a custom provider with `requires_openai_auth=true` whose `base_url` is the in-cluster gateway. The gateway swaps the bearer for the developer's real access token and forwards to `chatgpt.com/backend-api/codex` [O on the wire; real upstream not tested].
- The broker must own refresh per developer and serialise it, since refresh tokens rotate. It must also forward or stub the side endpoints (`/wham/*`, `/ps/*`, `/models`), or set `chatgpt_base_url` to the gateway too [I from O].
- Enforce strictly one developer = one ChatGPT seat = only that developer's tasks. Never pool tokens or let one plan serve teammates, which the Services Agreement and Terms forbid. Business and Enterprise admins can enforce or forbid the setup through managed config [S].
- Onboarding is a one-time `codex login --device-auth` (or a browser login) on the developer's own machine, with the token bundle uploaded to the broker. Enterprise workspaces can use admin-granted access tokens instead [S: AUTH].
- Map `usage_limit_reached` and `turn.failed` to a "developer quota exhausted" attempt outcome, not a platform error. Expect limits to change often (5-hour window churn in 2026), and offer an API-key fallback [S: PRICING; O].
- Biggest risk: token injection by a gateway is our own pattern, not a documented one, and OpenAI could tighten client attestation (the binary has attestation strings) or its routing checks [I].
