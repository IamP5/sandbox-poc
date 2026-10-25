"""New module src/aidlc/runner/seat.py plus the adapter edits. The sandbox side of a subscription.

`SeatSession` is the only runner code that touches the broker or a vendor credential. Adapters stay pure:
they get `ctx.seat_env` (a dict) and a `FailureSignals` classifier, and know nothing about the broker.

Rules the code below encodes (each is also a test):
  * Claude (Storage.NONE): `stat` only. The runner never opens `.claude/.credentials.json`, never uploads, has no broker URL.
  * Material is installed under HOME (FILE, 0600) or into the agent child's env (ENV). Never the work tree, never the
    runner's own env, never an event, never a log line.
  * Every string that leaves the sandbox (events, summaries, blocker detail, the patch) passes the Redactor first.
  * `signed_in` is a fact the runner re-derives on every poll, not a latch.
"""
from __future__ import annotations

import re
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path

from aidlc.contracts import AgentKind

from .broker import Checkout, Material, SeatBroker
from .contracts_delta import SUBSCRIPTIONS, Artifact, ArtifactKind, Blocker, Storage, SubscriptionProfile
from .domain_delta import Purpose

# --------------------------------------------------------------------------- redaction and the patch guard


class SecretInPatch(Exception):
    """A published checkpoint would carry the owner's credential. The turn is failed, the patch is dropped."""


@dataclass
class Redactor:
    """Replaces every known secret value (and its URL-safe and base64 forms) with [redacted]. Knows only what the
    broker returned; for an unstored vendor it knows nothing and relies on path rules (see guard_paths)."""

    values: tuple[str, ...] = ()

    def text(self, s: str) -> str:
        raise NotImplementedError

    def patch(self, diff: str) -> str:
        """Returns `diff`, or raises SecretInPatch if any value occurs in it or a hunk touches a credential path."""
        raise NotImplementedError


CREDENTIAL_PATHS = (".claude/", ".codex/", ".copilot/", ".kiro/")  # never inside WORKSPACE; also excluded from `git add -A`


# --------------------------------------------------------------------------- the session


@dataclass
class SeatSession:
    """One attempt's relationship with the owner's vendor credential."""

    agent: AgentKind
    purpose: Purpose
    home: Path
    broker: SeatBroker | None  # None for Storage.NONE: the Claude pool has no broker URL, so there is no client to misuse
    profile: SubscriptionProfile = field(init=False)
    generation: int = 0
    redactor: Redactor = field(default_factory=Redactor)
    _installed_digest: str | None = None  # of the FILE artifacts last installed or checked in

    def __post_init__(self) -> None:
        self.profile = SUBSCRIPTIONS[self.agent]
        assert (self.broker is None) == (self.profile.storage is Storage.NONE)

    async def acquire(self) -> bool:
        """At daemon start, after the clone. SEALED: checkout (takes the baton if the vendor rotates), install, True.
        ENROLL with nothing stored, and Claude: install nothing, False (the owner signs in at the terminal).
        A broker refusal other than seat_busy raises CredentialUnavailable -> FinalReport infra; seat_busy -> blocked."""
        raise NotImplementedError

    def signed_in(self) -> bool:
        """Cheap, called before every poll. SEALED: every FILE artifact present and parseable as JSON/non-empty.
        NONE: every FILE artifact exists with size > 0 (os.stat). Reports False after expired() until the owner signs in again."""
        raise NotImplementedError

    def env(self) -> dict[str, str]:
        """ENV artifacts, for the agent child only (merged by CliAdapter.env after the minimal base env)."""
        raise NotImplementedError

    async def sync(self) -> None:
        """Rotating vendors only (Codex), called every 5 s and after each turn: if the FILE artifacts' digest changed since
        we installed or last checked in, checkin(base=generation) and emit credential.checked_in. A StaleGeneration or
        NotHolder answer means the baton moved: stop syncing, emit runner.error, keep working with what we have.
        This is also how an owner who re-signs-in after an expiry replaces the dead stored credential."""
        raise NotImplementedError

    async def capture(self) -> bool:
        """ENROLL: when signed_in(), read the FILE artifacts into a Material and checkin(base=generation). True once stored."""
        raise NotImplementedError

    async def expired(self, detail: str) -> None:
        """An adapter classified the vendor's answer as a rejected credential. SEALED: broker.expired(generation).
        Always: signed_in() is False until the artifact is replaced. The task falls to AWAITING_CREDENTIAL."""
        raise NotImplementedError

    async def release(self) -> None:
        """Close/exit: final sync(), then unlink installed FILE artifacts. The sandbox is deleted next anyway."""
        raise NotImplementedError


# --------------------------------------------------------------------------- daemon edits (src/aidlc/runner/daemon.py)


def daemon_edits() -> None:
    """1. After the clone: seat = SeatSession.open(...) when inp.agent.auth is SUBSCRIPTION (BROKER_URL is in the env only for
          SEALED vendors). `await seat.acquire()`.
       2. The poll loop sends `signed_in=int(seat.signed_in())` beside `ready`; every 5 s `await seat.sync()` for rotating vendors.
          A False->True flip emits credential.ready; True->False emits credential.expired.
       3. Purpose.ENROLL: no turns. The loop is: poll (heartbeat) until `await seat.capture()`; then PUT FinalReport(digest.status
          "closed", reason "enrolled") and exit 0. A Close directive (timeout, cancel) ends it the usual way with no capture.
       4. Before PUT turn report: report.patch = redactor.patch(patch) (SecretInPatch -> status agent_failed, reason "credential in diff");
          summary, reason and every event payload pass redactor.text. A blocked turn calls `seat.expired(...)` when blocker.kind is
          credential_expired. `git add -A` runs with CREDENTIAL_PATHS excluded.
       5. wait_for_gateway is skipped for subscription adapters (the gateway is not on their path)."""
    raise NotImplementedError


# --------------------------------------------------------------------------- failure classification (one place, all vendors)


@dataclass(frozen=True)
class FailureSignals:
    """What each CLI says when the vendor, not our infrastructure, is the reason. Subscription mode only: in gateway mode
    a 401 still means "the gateway rejected our grant" (infra), here it means "your login is no good" (owner action)."""

    expired: re.Pattern[str]
    limit: re.Pattern[str]
    entitlement: re.Pattern[str] | None
    reset: re.Pattern[str] | None  # captures a time or duration the message states

    def classify(self, status: int | None, text: str) -> Blocker | None:
        """HTTP status wins over text. 401/403-with-expiry words -> credential_expired; 429/402 or limit words -> limit_reached
        (window and resets_at parsed when the message has them); entitlement words -> not_entitled; else None (not ours to name).
        Network failures through the egress proxy are not classified here: they stay `infra`."""
        raise NotImplementedError


SIGNALS: dict[AgentKind, FailureSignals] = {
    # Observed against fakes in docs/research/subscriptions; the real strings need one real-account pass (open question 4).
    AgentKind.CLAUDE_CODE: FailureSignals(
        expired=re.compile(r"Login expired|OAuth token has expired|Failed to authenticate|/login", re.I),
        limit=re.compile(r"hit your (session|weekly|\w+) limit", re.I), entitlement=None,
        reset=re.compile(r"resets? (\d{1,2}(:\d{2})?\s*[ap]m[^)]*)", re.I)),
    AgentKind.CODEX: FailureSignals(
        expired=re.compile(r"refresh token|log ?in again|sign in again|token_expired|\b401\b", re.I),
        limit=re.compile(r"usage_limit_reached|hit your usage limit", re.I), entitlement=None, reset=None),
    AgentKind.COPILOT: FailureSignals(
        expired=re.compile(r"could not be validated|No authentication information|bad credentials|\b401\b", re.I),
        limit=re.compile(r"\b402\b|quota|rate limit|rate_limited", re.I),
        entitlement=re.compile(r"disabled by your organization|not.*(entitled|subscribed)|Copilot.*(policy|access)", re.I), reset=None),
    AgentKind.KIRO: FailureSignals(  # experimental: the real exhaustion shape was never captured
        expired=re.compile(r"\b(401|403)\b|token.*(expired|invalid)|ksk_.*revoked|login required", re.I),
        limit=re.compile(r"Throttling|credits|limit|MONTHLY_REQUEST_COUNT", re.I),
        entitlement=re.compile(r"GetProfile|not entitled|API key.*(disabled|not enabled)", re.I), reset=None),
}


# --------------------------------------------------------------------------- adapter edits (src/aidlc/runner/adapters.py)


def adapter_edits() -> None:
    """TurnContext (CHANGED): + seat_env: Mapping[str, str] = {}; model: str | None.  EGRESS_PROXY_URL is per profile
    (host:port from EGRESS[...].proxy_port), set for every subscription adapter, passed as HTTPS_PROXY to the child only.

    CliAdapter.finish (CHANGED, base class): in subscription mode, before the adapter's own mapping,
        if (b := SIGNALS[kind].classify(status, redactor.text(detail))) is not None:
            return TurnOutcome("blocked", b.kind, summary=..., blocker=b)
    TurnOutcome (CHANGED): + blocker: Blocker | None. prepare(): no gateway wait.

    ClaudeCli  subscription: argv drops --bare (it ignores logins) and drops --model when ctx.model is None;
               own_env: CLAUDE_CONFIG_DIR=$HOME/.claude, CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC=1, proxy vars.
               No ANTHROPIC_BASE_URL, no ANTHROPIC_AUTH_TOKEN: the CLI talks to Anthropic itself with the owner's login.
    CodexCli   subscription: argv drops the gw provider flags; adds -c cli_auth_credentials_store="file"; CODEX_HOME=$HOME/.codex;
               no GW_TOKEN. Rust reqwest honours HTTPS_PROXY.
    CopilotCli subscription: argv drops BYOK; env = seat_env (COPILOT_GITHUB_TOKEN), COPILOT_HOME, proxy vars, no COPILOT_OFFLINE;
               adds --max-ai-credits from max_budget_usd as a soft guard only.
    KiroCli    subscription: prepare() does not call the gateway; env = seat_env (KIRO_API_KEY) + KIRO_HOME + proxy vars."""
    raise NotImplementedError
