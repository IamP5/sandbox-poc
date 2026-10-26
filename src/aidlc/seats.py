"""Seat policy: pure rules about one person's connection to one vendor plan. No I/O, no vendor protocol.

A seat is (tenant, owner, agent). This module owns the seat state machine, what must be true before a
subscription task may start, and who may take or replace a stored credential. The API and the broker
call these and add no rules of their own. The sealed blob is not a field of any type here.
"""
from __future__ import annotations

from dataclasses import dataclass, replace
from datetime import datetime
from enum import StrEnum

from aidlc.contracts import SUBSCRIPTIONS, AgentKind, Connect, Identity, Purpose, Storage
from aidlc.dispatch.domain import APP_ACTOR, Actor, SeatKey, TaskSpec

# --------------------------------------------------------------------------- state


class SeatState(StrEnum):
    NOT_CONNECTED = "not_connected"  # nothing stored; also the permanent state of an unstored vendor (Claude)
    CONNECTED = "connected"
    EXPIRED = "expired"  # a runner reported the vendor rejected it; the blob stays, so one stray 401 destroys nothing
    REVOKED = "revoked"  # the owner or an admin disconnected it; the blob is destroyed


class SeatEvent(StrEnum):
    DEPOSIT = "deposit"  # a pasted key, or an enrollment's first check-in
    CHECKIN = "checkin"  # a rotation written back by the lease holder
    EXPIRE = "expire"  # expired(generation) from a runner
    REVOKE = "revoke"


@dataclass(frozen=True)
class SeatStatus:
    """What anyone in the tenant may read about a seat."""

    key: SeatKey
    state: SeatState
    generation: int  # fences every write: a writer that read an older generation changes nothing
    consent_version: str | None
    hint: str | None = None  # last four characters of a pasted key; None for files
    connected_at: datetime | None = None
    last_used_at: datetime | None = None


def next_state(state: SeatState, event: SeatEvent, fenced_ok: bool) -> SeatState:
    """The seat after `event`. fenced_ok = the writer's generation matched (the store bumps it on a write).

    A deposit or check-in connects from any state; an expiry only expires the generation it names; a
    revoke always wins. A fenced event that lost the generation race changes nothing.
    """
    if event is SeatEvent.REVOKE:
        return SeatState.REVOKED
    if not fenced_ok:
        return state
    if event in (SeatEvent.DEPOSIT, SeatEvent.CHECKIN):
        return SeatState.CONNECTED
    return SeatState.EXPIRED if state is SeatState.CONNECTED else state


# --------------------------------------------------------------------------- what must be true before a task starts


class Refusal(StrEnum):
    NOT_A_PERSON = "subscription_needs_user"
    TENANT_DISABLED = "subscription_disabled"  # the admin has not enabled this vendor, or not attested its terms
    BATCH_DISABLED = "batch_disabled"  # the vendor stores nothing, or the admin allows interactive only
    CONSENT_REQUIRED = "consent_required"  # the owner has not accepted the current disclosure version
    SEAT_NOT_CONNECTED = "seat_not_connected"
    SEAT_EXPIRED = "seat_expired"


@dataclass(frozen=True)
class TenantSubscription:
    tenant: str
    agent: AgentKind
    enabled: bool
    allow_batch: bool  # admin lever: interactive only even where the vendor would allow unattended runs
    attested_by: str | None  # the admin who attested the profile's tenant_attestation
    attested_at: datetime | None


def refuse_start(spec: TaskSpec, actor: Actor, tenant_sub: TenantSubscription | None,
                 seat: SeatStatus | None) -> Refusal | None:
    """The API's start gate for a subscription task, run creation and enrollment alike. First failing rule
    wins. An enrollment skips the seat rules: it is how the seat comes to exist."""
    sub = spec.agent.subscription
    assert sub is not None, "refuse_start is for subscription tasks"
    if actor.id == APP_ACTOR or actor.id != spec.owner:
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


def refuse_deposit(key: SeatKey, actor: Actor, tenant_sub: TenantSubscription | None, seat: SeatStatus | None) -> Refusal | None:
    """The API's gate before minting a deposit ticket for a pasted key: the same person, switch and consent rules as
    refuse_start, for a seat that has no task yet."""
    if actor.id == APP_ACTOR or actor.id != key.owner:
        return Refusal.NOT_A_PERSON
    if tenant_sub is None or not tenant_sub.enabled:
        return Refusal.TENANT_DISABLED
    if seat is None or seat.consent_version != SUBSCRIPTIONS[key.agent].disclosure_version:
        return Refusal.CONSENT_REQUIRED
    return None


# --------------------------------------------------------------------------- who may take or replace the blob


@dataclass(frozen=True)
class GrantFacts:
    """What the broker knows about a caller after it verified the grant and read the attempt row."""

    key: SeatKey  # from the grant's tenant, owner and agent, never from the request
    task_id: str
    attempt_no: int
    purpose: Purpose
    live_and_bound: bool  # attempt.outcome IS NULL and attempt.sandbox_id == grant.sandbox_id


@dataclass(frozen=True)
class Holder:
    """The lease on a rotating seat. It ends when the holder's attempt gets an outcome (live turns False)."""

    task_id: str
    attempt_no: int
    live: bool


def _rival(g: GrantFacts, holder: Holder | None) -> bool:
    """Another attempt holds the lease and is still live."""
    return holder is not None and holder.live and (holder.task_id, holder.attempt_no) != (g.task_id, g.attempt_no)


def may_checkout(g: GrantFacts, state: SeatState, holder: Holder | None) -> str | None:
    """None = allowed; on a rotating seat the caller then holds the lease. Else a refusal code.
    An enrollment may check out from any state, to learn the generation it will check in against."""
    sub = SUBSCRIPTIONS[g.key.agent]
    if not g.live_and_bound:
        return "attempt_not_live"
    if sub.storage is not Storage.SEALED:
        return "not_stored"
    if sub.rotates and _rival(g, holder):
        return "seat_busy"
    if g.purpose is Purpose.WORK and state is not SeatState.CONNECTED:
        return {SeatState.EXPIRED: "seat_expired", SeatState.REVOKED: "seat_revoked"}.get(state, "seat_not_connected")
    return None


def may_checkin(g: GrantFacts, base_generation: int, current_generation: int, holder: Holder | None) -> str | None:
    """None = allowed, and the store bumps the generation in the same compare-and-set. Only the lease holder
    writes, against the generation it read. A seat with no live holder (empty, or its holder ended) gives the
    lease to whoever wins the CAS, so two attempts can never both check in at generation 0."""
    sub = SUBSCRIPTIONS[g.key.agent]
    if not g.live_and_bound:
        return "attempt_not_live"
    if not (sub.rotates or g.purpose is Purpose.ENROLL):
        return "not_rotating"
    if _rival(g, holder):
        return "not_holder"
    if base_generation != current_generation:
        return "stale_generation"
    return None


# --------------------------------------------------------------------------- what the broker writes


@dataclass(frozen=True)
class Seat:
    """The broker's row for one stored seat as the rules see it. No row reads as the default."""

    state: SeatState = SeatState.NOT_CONNECTED
    generation: int = 0
    holder: Holder | None = None


@dataclass(frozen=True)
class Step:
    """One allowed broker call: the seat to write in the same transaction, and the audit action.
    wrote = the call stores a new blob at seat.generation; seat.holder differing from before = the caller took the lease."""

    seat: Seat
    audit: str
    wrote: bool = False


def _lease(g: GrantFacts, seat: Seat) -> Holder | None:
    return Holder(g.task_id, g.attempt_no, live=True) if SUBSCRIPTIONS[g.key.agent].rotates else seat.holder


def checkout(g: GrantFacts, seat: Seat) -> Step | str:
    """A step, or a refusal code. On a rotating seat the caller takes the lease."""
    if (code := may_checkout(g, seat.state, seat.holder)) is not None:
        return code
    return Step(replace(seat, holder=_lease(g, seat)), "checked_out")


def checkin(g: GrantFacts, seat: Seat, base_generation: int, stored: Identity | None, written: Identity | None) -> Step | str:
    """The holder's write-back, compare-and-set on the generation. The winner of an empty seat takes the lease in the
    same write. A work attempt never writes a revoked seat back; an enrollment started after the revoke reconnects it
    (revoke hard-cancels the live ones, so those are not live).

    A work attempt's write-back must sign in as the stored credential does: anything in its sandbox can rewrite the
    file, and the owner's later tasks would run on whatever account it names. An enrollment runs no agent, only the
    owner at the terminal, so it may sign in as anyone."""
    if (code := may_checkin(g, base_generation, seat.generation, seat.holder)) is not None:
        return code
    if g.purpose is Purpose.WORK and seat.state is SeatState.REVOKED:
        return "seat_revoked"
    if g.purpose is Purpose.WORK and (stored is None or stored != written):
        return "identity_changed"
    audit = "enrolled" if g.purpose is Purpose.ENROLL and seat.state is not SeatState.CONNECTED else "checked_in"
    return Step(Seat(next_state(seat.state, SeatEvent.CHECKIN, True), seat.generation + 1, _lease(g, seat)), audit, wrote=True)


def expire(g: GrantFacts, seat: Seat, generation: int) -> Step | str:
    """The vendor rejected `generation`. Only that generation expires: a stale report cannot expire a newer sign-in.
    The blob stays, so the generation does not move."""
    if not g.live_and_bound:
        return "attempt_not_live"
    if SUBSCRIPTIONS[g.key.agent].rotates and _rival(g, seat.holder):
        return "not_holder"
    if seat.state not in (SeatState.CONNECTED, SeatState.EXPIRED):
        return "seat_revoked" if seat.state is SeatState.REVOKED else "seat_not_connected"
    if generation != seat.generation:
        return "stale_generation"
    return Step(replace(seat, state=next_state(seat.state, SeatEvent.EXPIRE, True)), "expired")


def deposit(agent: AgentKind, seat: Seat) -> Step | str:
    """A pasted key from the owner's browser. It replaces whatever is stored, a revoked seat included: the ticket was
    minted for the owner after every start-gate check."""
    if SUBSCRIPTIONS[agent].connect is not Connect.PASTE:
        return "not_pasted"
    return Step(Seat(next_state(seat.state, SeatEvent.DEPOSIT, True), seat.generation + 1, seat.holder), "deposited", wrote=True)
