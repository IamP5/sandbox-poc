"""Delta to src/aidlc/runner/{adapters,daemon,events}.py. New module aidlc/runner/credentials.py.

The runner is the only thing in the sandbox that talks to the broker. It holds material in memory and
writes it only where the vendor's CLI reads it: the CLI child's env (EnvSecret) or a 0600 file under HOME
(FileSecret). HOME (/workspace/home) is outside the work tree (/workspace/repo), so a patch never sees it.

New runner env (RUNNER-PROTOCOL.md):  BROKER_URL  http://credential-broker.aidlc-system:8090  (broker routes)
                                      EGRESS_PROXY_URL  http://egress-proxy.aidlc-system:<EGRESS[profile].proxy_port>
"""
from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path

from .contracts import CredentialMaterial, EnvSecret, FileSecret, Route, SignInHere

Emit = Callable[[str, dict], None]


class CredentialExpired(Exception):
    """Turn status credential_expired. Never `infra`: retrying with a new sandbox cannot fix it."""


# --------------------------------------------------------------------------- broker client


class CredentialClient:
    """GET/PUT/POST {BROKER_URL}/internal/v1/attempts/{task}/{n}/credential with the grant.
    410 -> Gone (the attempt is over, as with ingest). 409 lease_held -> retry with backoff for 60 s, then
    infra. 409 credential_expired / needs_reconnect -> CredentialExpired. 5xx -> backoff."""

    def __init__(self, broker_url: str, grant: str, task_id: str, attempt_no: int) -> None:
        raise NotImplementedError

    async def material(self) -> CredentialMaterial:
        raise NotImplementedError

    async def check_in(self, base_generation: int | None, content: str) -> int:
        raise NotImplementedError

    async def rejected(self, generation: int | None, reason: str) -> None:
        raise NotImplementedError


# --------------------------------------------------------------------------- redaction


class Redactor:
    """Every secret value present in this sandbox, so none reaches an event, a summary, a report or a patch.

    Sources: material the broker handed out, and (SIGN_IN / CUSTODY) the string values of the CLI's own
    sign-in file, re-read after every turn. Values never leave this object; only `scrub` output does.
    """

    MIN_LEN = 16

    def learn_material(self, material: CredentialMaterial) -> None:
        raise NotImplementedError

    def learn_file(self, path: Path) -> None:
        """Parse JSON and collect string leaves of at least MIN_LEN characters; ignore a missing file."""
        raise NotImplementedError

    def scrub(self, text: str) -> str:
        """Replace each known value with '[redacted]'. Applied in EventSink.emit to every string in data."""
        raise NotImplementedError

    def leaks(self, patch: str) -> bool:
        """True if the patch contains a known value. The turn then reports agent_failed and no patch."""
        raise NotImplementedError


# --------------------------------------------------------------------------- the per-attempt credential


@dataclass
class Prepared:
    env: dict[str, str]  # merged into the CLI child's env for this turn only
    generation: int | None


class AttemptCredential:
    """Owns the attempt's credential lifecycle in the sandbox. One per daemon, built from the route.

    prepare(turn)   before every turn (called from CliAdapter.prepare):
                    GATEWAY_GRANT   nothing (today's path)
                    SIGN_IN         gate
                    CUSTODY         material(): FileSecret -> write it, start the watcher; SignInHere -> gate,
                                    and if keep, start the watcher so the new sign-in is checked in
                    ISSUED/USER_KEY/COMPANY_KEY  material() -> EnvSecret into Prepared.env
    after_turn()    CUSTODY: check in if the file changed. All gated routes: redactor.learn_file.
    rejected(r)     on a credential_expired outcome: remember the sign-in file's mtime as rejected (the gate
                    then waits for a newer file) and tell the broker for broker-sourced routes.
    close()         on the Close directive, before the FinalReport: CUSTODY final check-in; SIGN_IN runs the
                    vendor's sign-out argv (revokes the login) best effort, bounded to 15 s.
    on_sigterm()    CUSTODY: one synchronous check-in, bounded to 3 s. Nothing else.
    """

    WATCH_EVERY_S = 2.0

    def __init__(self, route: Route, client: CredentialClient | None, home: Path, redactor: Redactor, emit: Emit) -> None:
        raise NotImplementedError

    async def prepare(self, deadline: datetime) -> Prepared:
        raise NotImplementedError

    async def gate(self, deadline: datetime) -> None:
        """Wait until the route's sign_in_file exists with an mtime newer than the last rejection.
        Emits credential.awaiting_sign_in once with route.sign_in_how, then credential.ready.
        At the deadline: raise CredentialExpired('not signed in before the turn deadline')."""
        raise NotImplementedError

    async def watch(self) -> None:
        """CUSTODY: poll the file's (mtime, size, sha256) every WATCH_EVERY_S; on change, check_in with the
        current base generation (None before the first keep) and emit credential.kept {generation}."""
        raise NotImplementedError

    async def after_turn(self) -> None:
        raise NotImplementedError

    async def rejected(self, reason: str) -> None:
        raise NotImplementedError

    async def close(self) -> None:
        raise NotImplementedError

    def on_sigterm(self) -> None:
        raise NotImplementedError


def write_secret_file(home: Path, material: FileSecret) -> Path:
    """Atomic 0600 write under HOME. Refuses any path that resolves outside HOME or under WORKSPACE."""
    raise NotImplementedError


def child_env(material: EnvSecret) -> dict[str, str]:
    return {material.var: material.value.get_secret_value()}


# --------------------------------------------------------------------------- adapter changes


def claude_subscription_env(home: Path, proxy_url: str) -> dict[str, str]:
    """ClaudeCli.own_env when route.credential is SIGN_IN. No ANTHROPIC_BASE_URL, no ANTHROPIC_AUTH_TOKEN,
    no apiKeyHelper: the CLI uses the owner's /login from CLAUDE_CONFIG_DIR. argv drops --bare (bare ignores
    OAuth) and --max-budget-usd (a plan has no dollar budget); keeps --max-turns."""
    return {
        "CLAUDE_CONFIG_DIR": str(home / ".claude"),
        "HTTPS_PROXY": proxy_url, "HTTP_PROXY": proxy_url, "NO_PROXY": "localhost,127.0.0.1,.svc,.cluster.local",
        "IS_SANDBOX": "1",
        "CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC": "1",
    }


@dataclass(frozen=True)
class VendorError:
    status: str  # a TurnStatus
    reason: str
    resets_at: datetime | None = None


def classify_claude(result: dict, now: datetime) -> VendorError | None:
    """Subscription mode only (company mode keeps today's 401/403 -> infra):
      api_error_status 429 and 'hit your' ... 'limit' -> usage_limited, resets_at parsed from
        'resets 4:33am (America/Sao_Paulo)' (the next such wall time after now; None if unparseable)
      api_error_status 401/403, 'Login expired', 'OAuth token has expired' -> credential_expired
      5xx, connection errors -> None (the caller keeps infra)."""
    raise NotImplementedError


def classify_codex(detail: str) -> VendorError | None:
    """'usage_limit_reached' / "You've hit your usage limit" -> usage_limited (no reset time on the wire);
    401, 'unauthorized', refresh failures -> credential_expired. Checked before CODEX_INFRA."""
    raise NotImplementedError


def classify_copilot(error: dict) -> VendorError | None:
    """session.error errorType quota (402) or rate_limit (429, after the CLI's own retries) -> usage_limited;
    'token found but could not be validated', 401 -> credential_expired."""
    raise NotImplementedError


def classify_kiro(exit_code: int, stderr_tail: str) -> VendorError | None:
    """Experimental: ThrottlingException, MONTHLY_REQUEST_COUNT, credit text -> usage_limited;
    GetProfile / auth failures -> credential_expired."""
    raise NotImplementedError
