"""New module src/aidlc/seats.py. Pure policy about seats; no I/O, no vendor protocol.

A *seat* is one person's connection to one vendor plan inside one tenant: (tenant, owner, agent).
This module owns the seat state machine, what an owner must have done before a task may start on it,
and who may touch the stored blob. The broker (storage) and the API (HTTP) call these; they add no rules.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum

from aidlc.contracts import AgentKind

from .contracts_delta import SUBSCRIPTIONS, Storage
from .domain_delta import Actor, Purpose, SeatKey, TaskSpec

# --------------------------------------------------------------------------- state


class SeatState(StrEnum):
    NOT_CONNECTED = "not_connected"  # no stored credential (also the permanent state of an unstored vendor)
    CONNECTED = "connected"
    EXPIRED = "expired"  # a runner reported the vendor rejected it; the owner must re-connect
    REVOKED = "revoked"  # the owner or an admin disconnected it; the blob is destroyed


@dataclass(frozen=True)
class SeatStatus:
    """What anyone may read about a seat. The sealed blob is not a field of any type outside broker.py."""

    key: SeatKey
    state: SeatState
    generation: int
    hint: str | None  # last four characters of a pasted key; None for files
    connected_at: datetime | None
    last_used_at: datetime | None
    expires_hint: datetime | None  # what the owner told us (a PAT's expiry); advisory
    consent_version: str | None


# transitions (SeatState), all fenced by `generation` in the store, so a stale writer changes nothing:
#   NOT_CONNECTED | EXPIRED | REVOKED --deposit / enroll check-in--> CONNECTED   (generation + 1)
#   CONNECTED --rotation check-in (Codex)--> CONNECTED                           (generation + 1)
#   CONNECTED --expired(generation == current)--> EXPIRED
#   any --revoke--> REVOKED                                                      (blob destroyed)


def next_state(state: SeatState, event: str, fenced_ok: bool) -> SeatState:
    """event: deposit | checkin | expired | revoke. A fenced event with fenced_ok False returns `state` unchanged."""
    raise NotImplementedError


# --------------------------------------------------------------------------- what must be true before a task starts


class Refusal(StrEnum):
    NOT_A_PERSON = "subscription_needs_user"  # actor is the "app"
    TENANT_DISABLED = "subscription_disabled"  # the tenant admin has not enabled this vendor (or attested the terms)
    BATCH_DISABLED = "batch_disabled"  # admin allows interactive only, or the vendor stores nothing
    CONSENT_REQUIRED = "consent_required"  # owner has not accepted the current disclosure version
    SEAT_NOT_CONNECTED = "seat_not_connected"
    SEAT_EXPIRED = "seat_expired"


@dataclass(frozen=True)
class TenantSubscription:
    tenant: str
    agent: AgentKind
    enabled: bool
    allow_batch: bool  # admin lever: interactive only even where the vendor would allow unattended runs
    attested_by: str | None  # the admin who attested `tenant_attestation` (Anthropic Commercial Terms for Claude)
    attested_at: datetime | None
    terms_version: str | None


def refuse_start(
    spec: TaskSpec, actor: Actor, tenant_sub: TenantSubscription | None, seat: SeatStatus | None,
) -> Refusal | None:
    """The API's single start gate for a subscription task (run creation and enroll). First failing rule wins.
    Replaces `agent_available` for this mode; the gateway's health is irrelevant because the gateway is not on the path.
    Enrollment is exempt from SEAT_*: it is how the seat comes to exist."""
    sub = SUBSCRIPTIONS[spec.agent.kind]
    if actor.id == "app" or actor.id != spec.owner:
        return Refusal.NOT_A_PERSON
    if tenant_sub is None or not tenant_sub.enabled or (sub.tenant_attestation and tenant_sub.attested_at is None):
        return Refusal.TENANT_DISABLED
    if not spec.interactive and not (sub.batch_allowed and tenant_sub.allow_batch):
        return Refusal.BATCH_DISABLED
    if seat is None or seat.consent_version != sub.disclosure_version:
        return Refusal.CONSENT_REQUIRED
    if sub.storage is Storage.SEALED and spec.purpose is Purpose.WORK:
        if seat.state is SeatState.EXPIRED:
            return Refusal.SEAT_EXPIRED
        if seat.state is not SeatState.CONNECTED:
            return Refusal.SEAT_NOT_CONNECTED
    return None


# --------------------------------------------------------------------------- who may take or replace the blob


@dataclass(frozen=True)
class GrantFacts:
    """What the broker knows about the caller after it verified the grant signature and read the attempt row."""

    key: SeatKey  # from the grant's tenant/owner/agent, never from the request
    task_id: str
    attempt_no: int
    purpose: Purpose
    attempt_is_live_and_bound: bool  # attempt.outcome IS NULL and attempt.sandbox_id == grant.sandbox_id


@dataclass(frozen=True)
class Holder:
    task_id: str
    attempt_no: int
    live: bool


def may_checkout(g: GrantFacts, seat: SeatState, holder: Holder | None) -> str | None:
    """None = allowed (the caller then becomes the holder if the vendor rotates). Else a refusal code.
    - the attempt must be live and bound to the grant's sandbox;
    - a rotating vendor has one live holder: another live attempt holding it -> "seat_busy" (admit should have prevented this);
    - WORK needs CONNECTED; ENROLL may start from any state, including none."""
    raise NotImplementedError


def may_checkin(g: GrantFacts, base_generation: int, current_generation: int, holder: Holder | None) -> str | None:
    """None = allowed. Only the current holder writes, and only against the generation it read ("stale_generation"):
    a sandbox that lost the baton cannot overwrite what the next holder checked in. An ENROLL attempt with no seat
    row checks in at generation 0."""
    raise NotImplementedError
