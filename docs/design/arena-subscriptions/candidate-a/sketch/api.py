"""Delta to src/aidlc/dispatch/api.py (public :8080) and store.py. Ingest (:8081) changes only in poll().

The API still holds no secret and no key that reaches a sandbox. For subscriptions it records consent,
mints deposit tickets, requests revokes, and enforces `authorize` on every task route.
"""
from __future__ import annotations

from datetime import datetime
from typing import Literal

from fastapi import Request
from pydantic import BaseModel, ConfigDict, Field

from .contracts import AgentKind, ConnectionState, Plan
from .domain import Act, Principal, TaskPhase, authorize

USER_HEADER = "x-aidlc-user"
ADMIN_HEADER = "x-aidlc-admin"  # PoC only; prod reads a role claim


async def principal_of(request: Request) -> Principal:
    """The one place identity is resolved. Tenant from the bearer token (as today); the person from
    X-AIDLC-User (1..200 chars, or absent = the app itself). Bodies never carry an actor any more:
    turn.actor, attach_ticket.actor and run.owner are all written from this."""
    raise NotImplementedError


# --------------------------------------------------------------------------- views


class DisclosureView(BaseModel):
    version: int
    points: list[str]


class DeviceView(BaseModel):
    user_code: str
    verification_uri: str
    expires_at: datetime


class DepositView(BaseModel):
    url: str  # the broker's public /v1/deposit
    ticket: str  # single use, 5 minutes; only its sha256 is stored
    expires_in_s: int = 300


class ConnectionView(BaseModel):
    agent: AgentKind
    state: ConnectionState | Literal["not_connected"]
    sign_in: Literal["each_session", "first_session", "none"]
    disclosure: DisclosureView
    acknowledged_version: int | None
    expires_at: datetime | None = None
    last_issued_at: datetime | None = None
    device: DeviceView | None = None  # Copilot, while PENDING
    deposit: DepositView | None = None  # Kiro, only in the POST response that minted it


class ConnectRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    disclosure_version: int  # must equal the route's current version, else 409


class BlockedView(BaseModel):
    kind: Literal["sign_in", "credential_expired", "usage_limited"]
    reason: str
    resets_at: datetime | None = None
    action: Literal["open_terminal", "reconnect", "wait", "resume"]


class AuthView(BaseModel):
    plan: Plan
    owner: str
    agent: AgentKind


class Caps(BaseModel):
    """Now computed for the requesting principal with `authorize`, not for the tenant."""

    follow_up: bool
    terminal: bool  # control
    view_terminal: bool
    resume: bool
    close: bool
    cancel: bool


class TaskViewAdditions(BaseModel):
    auth: AuthView
    blocked: BlockedView | None  # BLOCKED phase, or a running turn waiting at the sign-in gate (from its events)
    state: TaskPhase


class TurnRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    instruction: str = Field(min_length=1, max_length=50_000)
    interrupt: bool = False  # `actor` removed: it is the principal


class TerminalRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    mode: Literal["control", "view"] = "view"
    takeover: bool = False  # `actor` removed


class SubscriptionSettings(BaseModel):
    model_config = ConfigDict(extra="forbid")
    agents: list[AgentKind]
    max_live_per_user: int = Field(3, ge=1, le=20)
    anthropic_commercial_terms: dict[Literal["accepted"], bool] | None = None  # required to list claude_code


# --------------------------------------------------------------------------- routes (bodies sketched)


async def create_run(request: Request) -> object:
    """POST /v1/runs. Added: run.owner = principal.user. For every subscription task, under one read of the
    owner's connections: `route_unavailable(...)` must be None, else 422 {"error": <code>, "agent": ...}.
    A subscription task with no person (principal.user None) is 422 no_owner."""
    raise NotImplementedError


async def add_turn(task_id: str, request: Request) -> object:
    """POST /v1/tasks/{id}/turns. authorize(..., Act.FOLLOW_UP) -> 403, then as today with actor = principal."""
    raise NotImplementedError


async def resume_task(task_id: str, request: Request) -> object:
    """POST /v1/tasks/{id}/resume. authorize(Act.RESUME). Sets task.resume_requested_at = now() (overwrite;
    the latest request wins), NOTIFY task_changed + attempt_inbox. 409 unless the task is BLOCKED or a turn
    waits at the sign-in gate. Idempotent: a second resume before the re-hand changes nothing visible."""
    raise NotImplementedError


async def terminal_ticket(task_id: str, request: Request) -> object:
    """POST /v1/tasks/{id}/terminal. authorize(CONTROL or VIEW_TERMINAL); the ticket stores the principal
    and the task's plan and owner, and attach calls authorize again at redeem (a forged or stale ticket for a
    non-owner closes 4403)."""
    raise NotImplementedError


async def list_connections(request: Request) -> list[ConnectionView]:
    """GET /v1/me/connections: one view per agent the tenant enabled, with its disclosure."""
    raise NotImplementedError


async def connect(agent: AgentKind, request: Request) -> ConnectionView:
    """POST /v1/me/connections/{agent}. Insert (or re-acknowledge) the consent row; never a secret.
      CONSENT_ONLY / KEEP_FROM_SESSION: done (state consented).
      BROKER_DEVICE_FLOW: NOTIFY connection_changed; the broker starts the device flow. Poll GET for `device`.
      PASTE_KEY: also mint a deposit ticket and return it once.
    409 while a revoke of the previous connection is still pending."""
    raise NotImplementedError


async def disconnect(agent: AgentKind, request: Request) -> None:
    """DELETE /v1/me/connections/{agent}. One transaction: set revoke_requested_at, and cancel_requested_at
    on every non-terminal task of this owner with this agent on the subscription plan. The broker shreds."""
    raise NotImplementedError


async def admin_settings(request: Request, body: SubscriptionSettings) -> object:
    """PUT /v1/admin/subscriptions (admin). Removing an agent requests revoke of all its connections in the
    tenant and cancels their live tasks. Listing claude_code without accepted terms is 422 (and a CHECK)."""
    raise NotImplementedError


async def admin_revoke_user(user: str, request: Request) -> None:
    """DELETE /v1/admin/users/{user}/connections (admin; offboarding). Same as disconnect, for every agent."""
    raise NotImplementedError


# --------------------------------------------------------------------------- ingest change


async def poll(task_id: str, attempt_no: int, current: int | None, ready: bool) -> object:
    """ApiStore.poll: passes now and task.resume_requested_at to directive_for. On Handout(retry=True):
    UPDATE turn_run SET report = NULL, received_at = NULL, started_at = now(), tries = tries + 1
    WHERE (task, turn, attempt) AND report->>'status' IN ('credential_expired', 'usage_limited').
    Zero rows = someone else re-handed it; answer the directive anyway (the runner ignores a duplicate run)."""
    raise NotImplementedError
