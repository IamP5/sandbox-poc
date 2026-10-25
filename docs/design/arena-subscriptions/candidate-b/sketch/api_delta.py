"""Delta to src/aidlc/dispatch/api.py (role aidlc_api). Public API additions and the edits to existing handlers.

The API still never talks to the sandbox provider and never holds a secret. It writes intent rows
(deposit ticket, revoke intent, consent, tenant switch) and reads `seat_status`, a view with no blob column.
"""
from __future__ import annotations

from datetime import datetime
from typing import Literal, Protocol

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse
from pydantic import BaseModel, ConfigDict, Field

from aidlc.contracts import AgentKind

from .contracts_delta import Blocker, Connect
from .domain_delta import Actor
from .seats import SeatState, SeatStatus, TenantSubscription

# --------------------------------------------------------------------------- who is asking


class ActorVerifier(Protocol):
    """Turns a request into an Actor. The seam that decides how strong "one person per credential" is.
    PoC: TrustTenantAssertion reads X-Actor / X-Actor-Admin set by the app (the tenant token proves the app, not the person).
    Prod: OidcVerifier checks the end user's ID token (X-User-Token) against the tenant's JWKS and takes `sub`."""

    async def actor(self, request: Request) -> Actor: ...


# --------------------------------------------------------------------------- wire models


class CreateRunRequestDelta(BaseModel):
    """CreateRunRequest (CHANGED): + `actor` is no longer in the body; it comes from ActorVerifier and is stamped into
    every TaskSpec.owner by the handler. A body that carries TaskSpec.owner is rejected (extra=forbid on the wire spec)."""

    model_config = ConfigDict(extra="forbid")


class Disclosure(BaseModel):
    """What the app must show before Connect, from SubscriptionProfile + a content table keyed by (agent, version)."""

    agent: AgentKind
    version: str
    connect: Connect
    stored: bool  # is a copy kept by us
    batch: bool  # can it run unattended
    max_live: int
    bullets: list[str]  # plain sentences: where it lives, who can use it, what drains it, how to revoke at the vendor
    vendor_terms_url: str
    tenant_attested_by: str | None  # Claude: the admin who attested the Commercial Terms


class SeatView(BaseModel):
    agent: AgentKind
    connect: Connect
    state: SeatState
    stored: bool
    batch: bool
    tenant_enabled: bool
    consented: bool  # consent_version == current disclosure version
    hint: str | None
    connected_at: datetime | None
    last_used_at: datetime | None
    expires_hint: datetime | None


class ConsentBody(BaseModel):
    model_config = ConfigDict(extra="forbid")
    version: str


class DepositTicketView(BaseModel):
    url: str  # the broker's /v1/deposit
    ticket: str  # single use, 5 minutes, hash stored; the browser posts {ticket, secret} to `url`
    expires_in_s: int = 300


class AdminSubscriptionBody(BaseModel):
    model_config = ConfigDict(extra="forbid")
    enabled: bool
    allow_batch: bool = False
    attest: Literal["anthropic_commercial_terms"] | None = None  # required to enable Claude; recorded with who and when


# TaskView (CHANGED): + owner: str, auth: AuthMode, purpose: Purpose, blocker: Blocker | None (from the latest turn's report),
# caps.follow_up/terminal unchanged in meaning but false for a non-owner viewer of a subscription task (the app greys the buttons;
# `authorize` is what enforces). TurnView (CHANGED): + blocker.


# --------------------------------------------------------------------------- new endpoints (all tenant-token + ActorVerifier)

def build_subscription_routes(app: FastAPI) -> None:
    """GET    /v1/subscriptions                          -> list[SeatView]   for the actor
    GET    /v1/subscriptions/{agent}/disclosure          -> Disclosure
    PUT    /v1/subscriptions/{agent}/consent             ConsentBody -> SeatView    (version must be current, else 409)
    POST   /v1/subscriptions/{agent}/deposit-ticket      -> DepositTicketView  (PASTE vendors; 409 otherwise; needs consent)
    POST   /v1/subscriptions/{agent}/enroll              Idempotency-Key -> 201 TaskView (ENROLL vendors; one live enroll per seat)
    DELETE /v1/subscriptions/{agent}[?owner=]            -> 202; owner, or an admin for any owner. Writes seat_intent(revoke) and
                                                          close_requested_at on that owner's live tasks of that agent.
    GET    /v1/subscriptions/{agent}/audit               -> credential_audit rows for the actor's own seat (admin: ?owner=)
    GET    /v1/admin/subscriptions                       -> roster: SeatView for every owner in the tenant (admin)
    PUT    /v1/admin/subscriptions/{agent}               AdminSubscriptionBody (admin). Enabling Claude without `attest` -> 422.
    """
    raise NotImplementedError


# --------------------------------------------------------------------------- edits to existing handlers


def edits_to_existing_handlers() -> None:
    """create_run:  actor = await verifier.actor(request); stamp spec.owner = actor.id on every task;
                    for each subscription task: refusal = seats.refuse_start(spec, actor, tenant_sub, seat);
                    422/409/403 {"error": <Refusal value>} (SEAT_*/CONSENT -> 409, TENANT/BATCH -> 403, NOT_A_PERSON -> 422);
                    skip the gateway-capability check for them (the gateway is not on their path).
                    Gateway tasks: unchanged, including `agent_available`.
       add_turn:    domain.authorize(spec, actor, Act.SEND_TURN) -> 403 {"error": "not_owner"}; turn.actor = actor.id (not the body).
       terminal_ticket: Act.TERMINAL_CONTROL / TERMINAL_VIEW by body.mode -> 403 not_owner. The ticket's actor is the verified actor.
       close_task / cancel_task / cancel_run: Act.CLOSE / Act.CANCEL.
       get_task / events / patch: Act.READ (always allowed in the tenant). Events may contain agent text, never credentials:
                    the runner redacts before it posts (runner_seat.Redactor), and the broker's material is never in any table the API reads.
       ingest inbox: accepts `signed_in=0|1` beside `ready`; writes attempt.signed_in / signed_in_changed_at in the poll's UPDATE
                    and NOTIFYs task_changed when it flips. put_turn_report: a report with status "blocked" must carry a Blocker (422 otherwise)."""
    raise NotImplementedError
