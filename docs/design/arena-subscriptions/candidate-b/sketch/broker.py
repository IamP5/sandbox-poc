"""New process: credential-broker (src/aidlc/broker/), role aidlc_broker, port 8083 (TLS), its own Deployment.

It stores opaque blobs for the vendors whose profile says Storage.SEALED (Codex, Copilot, Kiro). It never
stores Claude and has no network route from the Claude pool. It knows no vendor protocol: it never calls a
vendor, never refreshes anything, never parses a token. What a blob means is the vendor CLI's business, and
what is inside it is the `Artifact` list of the agent's SubscriptionProfile.

Holds: the KEK access (KMS Decrypt on the seat key), the sealed rows, the lease rows, the audit log.
Does not hold: the OpenSandbox key, the grant signing key (only the verify key), any Kubernetes credential.

Two doors, nothing else:
  browser, with a one-time deposit ticket:   POST /v1/deposit              (PASTE vendors)
  runner, with its attempt grant:            POST /v1/seat/checkout | /checkin | /expired
and one background duty: consume seat_intent rows (revoke) that dispatch-api wrote.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Protocol

from fastapi import FastAPI
from pydantic import BaseModel, ConfigDict, Field

from aidlc.grant import AttemptGrant

from .seats import GrantFacts, Holder, SeatState, SeatStatus

Material = dict[str, str]  # {"file:.codex/auth.json": "...", "env:KIRO_API_KEY": "ksk_..."}; keys = Artifact.key
MAX_MATERIAL_BYTES = 64 * 1024

# --------------------------------------------------------------------------- the runner's view (what runner_seat.py imports)


class Checkout(BaseModel):
    model_config = ConfigDict(frozen=True)
    generation: int  # the fence: pass it back on checkin/expired
    state: SeatState
    material: Material | None  # None only for an ENROLL attempt with nothing stored yet


class SeatBroker(Protocol):
    """Three calls. The runner holds a client for this and nothing else; the grant authenticates each one and
    picks the seat (tenant, owner, agent come from the grant, so there is no parameter to ask for someone else's)."""

    async def checkout(self) -> Checkout:
        """Idempotent for the same attempt (a restarted runner gets the same answer). Takes the baton if the vendor rotates."""

    async def checkin(self, base_generation: int, material: Material) -> int:
        """Replace the blob if the caller is the holder and `base_generation` is current. Returns the new generation.
        Replaying the same material returns the generation it produced. Raises StaleGeneration or NotHolder."""

    async def expired(self, generation: int, detail: str) -> None:
        """The vendor rejected this generation. CONNECTED -> EXPIRED only if `generation` is still current."""


# --------------------------------------------------------------------------- keys


class KeyProvider(Protocol):
    """Wraps a data key under the KEK. AWS KMS in prod, a local file KEK on kind. `context` is bound as the KMS
    encryption context, so an IAM policy can say "this role may decrypt only for tenant X" and a row copied to
    another (tenant, owner, agent) fails to open."""

    async def wrap(self, dek: bytes, context: dict[str, str]) -> tuple[str, bytes]:  # (kek_id, wrapped)
        ...

    async def unwrap(self, kek_id: str, wrapped: bytes, context: dict[str, str]) -> bytes: ...


@dataclass(frozen=True)
class Sealed:
    """A row's secret half. Only broker.py can construct or open it; it is not importable as a type elsewhere."""

    kek_id: str
    wrapped_dek: bytes
    nonce: bytes
    ciphertext: bytes  # AES-256-GCM over json(Material); AAD = tenant|owner|agent|generation


async def seal(keys: KeyProvider, tenant: str, owner: str, agent: str, generation: int, material: Material) -> Sealed:
    """Fresh DEK per write. Destroying the row destroys the only wrapped copy of the DEK: revoke is crypto-shred."""
    raise NotImplementedError


async def unseal(keys: KeyProvider, tenant: str, owner: str, agent: str, generation: int, sealed: Sealed) -> Material:
    raise NotImplementedError


# --------------------------------------------------------------------------- store (the only SQL that touches seat_credential)


class BrokerStore:
    """Runs as aidlc_broker. One transaction per call, row lock on the seat so check-out/in cannot interleave."""

    async def seat_for_update(self, tenant: str, owner: str, agent: str) -> tuple[SeatStatus, Sealed | None, Holder | None]:
        raise NotImplementedError

    async def facts(self, grant: AttemptGrant) -> GrantFacts:
        """Reads attempt: live (outcome IS NULL) and attempt.sandbox_id == grant.sandbox_id. Raises if not."""
        raise NotImplementedError

    async def write_seat(self, key: tuple[str, str, str], generation: int, sealed: Sealed | None, state: SeatState, hint: str | None) -> None:
        raise NotImplementedError

    async def take_baton(self, key: tuple[str, str, str], task_id: str, attempt_no: int) -> None:
        """seat_lease upsert. The baton is released by nobody: the holder attempt ending (outcome set) frees it,
        so a crashed holder cannot wedge a seat."""
        raise NotImplementedError

    async def redeem_deposit(self, ticket: str) -> tuple[str, str, str] | None:
        """(tenant, owner, agent) for a valid unused ticket; marks it used in the same statement."""
        raise NotImplementedError

    async def audit(self, key: tuple[str, str, str], action: str, detail: dict, task_id: str | None = None,
                    attempt_no: int | None = None) -> None:
        """credential_audit, append-only. `detail` never holds material, only generation, sizes, reason codes."""
        raise NotImplementedError

    async def pending_intents(self) -> list[tuple[int, str, str, str, str]]:
        """(id, tenant, owner, agent, kind) from seat_intent; kind is "revoke"."""
        raise NotImplementedError


# --------------------------------------------------------------------------- the service


class DepositBody(BaseModel):
    model_config = ConfigDict(extra="forbid")
    ticket: str
    secret: Material
    expires_hint: datetime | None = None  # a fine-grained PAT's expiry, as the owner typed it


class CheckinBody(BaseModel):
    model_config = ConfigDict(extra="forbid")
    base_generation: int = Field(ge=0)
    material: Material


class ExpiredBody(BaseModel):
    model_config = ConfigDict(extra="forbid")
    generation: int = Field(ge=0)
    detail: str = Field("", max_length=300)


def validate_material(agent: str, material: Material, pasted: bool) -> None:
    """Boundary check, before anything is sealed: keys exactly equal the profile's Artifact keys, values are
    non-empty strings, total size <= MAX_MATERIAL_BYTES, and for PASTE vendors the value starts with one of
    `paste_prefixes`. It does not ask the vendor whether the credential works."""
    raise NotImplementedError


def build_broker_app(store: BrokerStore, keys: KeyProvider, grant_verify_key: bytes, cors_origins: tuple[str, ...]) -> FastAPI:
    """Routes: POST /v1/deposit (CORS only for the app's origin, no cookies), POST /v1/seat/{checkout,checkin,expired}
    (Authorization: Bearer <grant>), GET /healthz. Never logs a request or response body; the access log is off."""
    raise NotImplementedError


async def run_intents(store: BrokerStore, keys: KeyProvider) -> None:
    """Revoke: destroy the sealed row, state REVOKED, audit. LISTENs on seat_intent so it is prompt, sweeps every 30 s."""
    raise NotImplementedError
