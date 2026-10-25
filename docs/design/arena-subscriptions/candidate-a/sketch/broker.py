"""credential-broker: the only process that can decrypt a stored subscription credential, and the only one
that hands credential material to a runner. Role aidlc_broker. New module aidlc/broker/.

  :8090 internal  sandboxes of the subscription and Kiro pools, authenticated by the attempt grant
  :8091 public    POST /v1/deposit only (Kiro key), authenticated by a single-use ticket from dispatch-api

The API and the broker otherwise meet in Postgres: the API inserts `connection` (consent) and sets
`revoke_requested_at`; the broker owns every other connection column and all of `connection_secret`,
and wakes on NOTIFY connection_changed.

Invariants:
  B1 a secret decrypts only on its own row: AAD = connection_id|tenant|owner|agent|generation.
  B2 material goes only to the task's live bound attempt, whose grant names the connection's owner.
  B3 CUSTODY: at most one live holder per connection; check-ins compare-and-set on generation; the broker
     never refreshes a CUSTODY secret (REFRESHERS has no CUSTODY agent; a test pins it).
  B4 ISSUED: refresh happens under the connection row lock, so concurrent issues make one refresh.
  B5 Claude: no code path stores anything for claude_code; deposit, check-in and issue refuse it.
"""
from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime
from typing import Protocol

from .contracts import AgentKind, CheckIn, ConnectionState, CredentialMaterial, Rejected
from .domain import AttemptGrant


# --------------------------------------------------------------------------- envelope encryption


class Kms(Protocol):
    """Wraps data keys. Prod: a cloud KMS key the broker's workload identity alone may use.
    kind: LocalKms, a 32-byte key file from the `broker-kek` Secret mounted only into the broker."""

    key_id: str

    async def wrap(self, dek: bytes) -> bytes: ...
    async def unwrap(self, key_id: str, wrapped: bytes) -> bytes: ...


@dataclass(frozen=True)
class Sealed:
    kek_id: str
    wrapped_dek: bytes
    nonce: bytes
    ciphertext: bytes  # AES-256-GCM


@dataclass(frozen=True)
class SecretAad:
    connection_id: str
    tenant: str
    owner: str
    agent: AgentKind
    generation: int

    def encode(self) -> bytes:
        return "|".join((self.connection_id, self.tenant, self.owner, self.agent.value, str(self.generation))).encode()


async def seal(kms: Kms, plaintext: bytes, aad: SecretAad) -> Sealed:
    """Fresh DEK per call; the DEK never leaves this function unwrapped."""
    raise NotImplementedError


async def unseal(kms: Kms, sealed: Sealed, aad: SecretAad) -> bytes:
    """InvalidTag when the row's identity differs from the one it was sealed for (B1)."""
    raise NotImplementedError


# --------------------------------------------------------------------------- domain types


@dataclass(frozen=True)
class Connection:
    id: str
    tenant: str
    owner: str
    agent: AgentKind
    state: ConnectionState
    generation: int
    holder: tuple[str, int] | None  # CUSTODY lease: (task_id, attempt_no)
    expires_at: datetime | None


@dataclass(frozen=True)
class GitHubUserTokens:
    """The GitHub App user tokens a Copilot connection stores (as JSON, sealed)."""

    access_token: str  # ghu_, 8 h
    access_expires_at: datetime
    refresh_token: str  # ghr_, 6 months, rotates on every use
    refresh_expires_at: datetime


class Refused(Exception):
    """Maps to 403 (identity/route) or 409 (state: not active, lease held, generation moved)."""

    def __init__(self, status: int, code: str, detail: str = "") -> None:
        super().__init__(detail or code)
        self.status, self.code = status, code


class Refresher(Protocol):
    """ISSUED routes only. One per agent."""

    async def refresh(self, stored: GitHubUserTokens) -> GitHubUserTokens: ...  # raises Refused(409, 'credential_expired') on a rejected refresh


class GitHubAppRefresher:
    """POST https://github.com/login/oauth/access_token, grant_type=refresh_token, with the org App's
    client id and secret (the `github-app` Secret, broker only), through egress-proxy :3132."""

    def __init__(self, client_id: str, client_secret: str, proxy_url: str) -> None:
        raise NotImplementedError

    async def refresh(self, stored: GitHubUserTokens) -> GitHubUserTokens:
        raise NotImplementedError


REFRESHERS_FOR: frozenset[AgentKind] = frozenset({AgentKind.COPILOT})  # B3: never CODEX


# --------------------------------------------------------------------------- the broker


class BrokerStore(Protocol):
    """asyncpg, role aidlc_broker. Every method that changes a secret runs in one transaction holding the
    connection row lock (SELECT ... FOR UPDATE), and writes credential_audit in the same transaction."""

    async def live_attempt_matches(self, grant: AttemptGrant) -> bool: ...  # same rule as ingest check_live + sandbox_id
    async def task_keeps_sign_in(self, task_id: str) -> bool: ...
    async def lock_connection(self, tenant: str, owner: str, agent: AgentKind) -> Connection | None: ...
    async def read_secret(self, connection: Connection) -> Sealed | None: ...
    async def write_secret(self, connection: Connection, sealed: Sealed, generation: int, expires_at: datetime | None) -> None: ...
    async def set_holder(self, connection: Connection, holder: tuple[str, int]) -> None: ...
    async def holder_is_live(self, holder: tuple[str, int]) -> bool: ...
    async def set_state(self, connection: Connection, state: ConnectionState, generation_guard: int | None = None) -> bool: ...
    async def shred(self, connection: Connection) -> None: ...  # DELETE connection_secret, state=revoked, revoked_at
    async def audit(self, connection_id: str, action: str, attempt: tuple[str, int] | None, generation: int | None, detail: dict) -> None: ...


class Broker:
    def __init__(self, store: BrokerStore, kms: Kms, refreshers: Mapping[AgentKind, Refresher], company_keys: Mapping[AgentKind, str]) -> None:
        self.store, self.kms, self.refreshers, self.company_keys = store, kms, refreshers, company_keys

    async def issue(self, grant: AttemptGrant) -> CredentialMaterial:
        """GET /internal/v1/attempts/{task}/{n}/credential, once per turn.

        Route by AGENTS[grant.agent].route(grant.plan).credential:
          COMPANY_KEY  EnvSecret from company_keys (the gateway's old vendor-credentials endpoint)
          USER_KEY     unseal, EnvSecret(generation)
          ISSUED       under the row lock: refresh if the access token expires before now + turn_timeout + 5 min,
                       seal the rotated grant as generation + 1, return EnvSecret(ghu_, expires_at)
          CUSTODY      no secret: SignInHere(keep=task.keep_sign_in). Else: if a different live holder exists,
                       Refused(409, 'lease_held'); set holder = this attempt; FileSecret(generation)
          SIGN_IN      never called (the runner does not ask); Refused(403) if it is (B5)
        Every path first checks B2. Audits 'issued' or 'checked_out'.
        """
        raise NotImplementedError

    async def check_in(self, grant: AttemptGrant, body: CheckIn) -> int:
        """PUT .../credential. CUSTODY only. Returns the new generation.

        base_generation None: the first keep from this session. Requires task.keep_sign_in, creates the
          connection secret (or replaces one: a fresh sign-in supersedes), holder = this attempt.
        base_generation g: requires holder == this attempt and generation == g, else Refused(409,
          'generation_moved'). Writes g + 1. A no-op if the content is unchanged.
        Audits 'checked_in' with the generation, never the content.
        """
        raise NotImplementedError

    async def rejected(self, grant: AttemptGrant, body: Rejected) -> None:
        """POST .../credential/rejected. Moves the connection to NEEDS_RECONNECT only if body.generation is
        still current, so a late report about an old secret cannot undo a reconnect."""
        raise NotImplementedError

    async def deposit(self, ticket: str, api_key: str) -> None:
        """POST :8091/v1/deposit. Redeems a single-use 5-minute ticket (USER_KEY connections only), seals the
        key as generation + 1, state ACTIVE. The key is checked only for shape (`ksk_` prefix): the broker
        never calls Kiro. The first failed use moves it to NEEDS_RECONNECT."""
        raise NotImplementedError

    async def run_device_flow(self, connection: Connection) -> None:
        """BROKER_DEVICE_FLOW connections in CONSENTED without a secret: POST github.com/login/device/code with
        the App's client id, write user_code / verification_uri / expires_at (not secrets) to the row and
        state PENDING, then poll at GitHub's interval until authorized, denied or expired. The device_code
        stays in memory; a broker restart drops the flow and the user starts it again."""
        raise NotImplementedError

    async def revoke(self, connection: Connection) -> None:
        """On revoke_requested_at. ISSUED: DELETE /applications/{client_id}/grant at GitHub (best effort).
        All: shred. The API already cancelled the owner's live tasks for this agent in the same transaction
        that requested the revoke."""
        raise NotImplementedError


# --------------------------------------------------------------------------- HTTP surface (FastAPI, thin)

# internal :8090, header Authorization: Bearer <grant>; path must match the grant (403), attempt live (410)
#   GET  /internal/v1/attempts/{task_id}/{attempt_no}/credential           -> CredentialMaterial
#   PUT  /internal/v1/attempts/{task_id}/{attempt_no}/credential           CheckIn -> {"generation": n}
#   POST /internal/v1/attempts/{task_id}/{attempt_no}/credential/rejected  Rejected -> 204
# public :8091
#   POST /v1/deposit {"ticket", "api_key"} -> 204; 401 bad or used ticket
# Responses carry Cache-Control: no-store. Request bodies are never logged (uvicorn access log has no bodies;
# the app logs ids and codes only).
