"""dispatch-api: the public API on :8080 and sandbox ingest on :8081, in one process as role aidlc_api.

The API never talks to the sandbox provider and holds no key that can reach a sandbox. It writes intent
to Postgres and NOTIFYs; the reconciler acts, and dispatch-attach relays terminals. It never sees a vendor
credential either: a pasted key goes from the browser to credential-broker, with a ticket minted here.

Every request names a person through the ActorVerifier seam. A subscription task is its owner's: `authorize`
decides every act on it, and `seats.refuse_start` whether it may start at all.
Run both listeners with `python -m aidlc.dispatch.api`.
"""
from __future__ import annotations

import asyncio
import contextlib
import hashlib
import json
import logging
import os
import signal
from collections.abc import AsyncIterator, Awaitable, Callable, Iterable, Iterator
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Literal, Protocol

import uvicorn
from fastapi import FastAPI, HTTPException, Request, WebSocket, WebSocketDisconnect
from fastapi.responses import JSONResponse, PlainTextResponse, StreamingResponse
from pydantic import BaseModel, ConfigDict, Field, ValidationError
from starlette.requests import HTTPConnection

from aidlc.contracts import (
    LINK_KEY_HEADER,
    LINK_PATH,
    SUBSCRIPTIONS,
    AgentKind,
    AgentSpec,
    AuthMode,
    Blocker,
    Connect,
    FinalReport,
    GatewayHealth,
    LiveCaps,
    Purpose,
    Storage,
    SubscriptionProfile,
    TurnReport,
    agent_available,
)
from aidlc.disclosures import DISCLOSURES
from aidlc.dispatch.domain import (
    APP_ACTOR,
    Act,
    Actor,
    SeatKey,
    TaskPhase,
    TaskSpec,
    authorize,
    authorize_seat,
    derive_run_state,
    work_branch,
)
from aidlc.dispatch.live import serve_client, serve_link
from aidlc.dispatch.live_store import LiveStore
from aidlc.dispatch.store import (
    AttemptGone,
    IdempotencyMismatch,
    ReportFrozen,
    RunRecord,
    TaskRecord,
    Tenant,
    UnknownTask,
    create_pool,
    listen_forever,
)
from aidlc.grant import AttemptGrant, GrantError, verify
from aidlc.live_protocol import (
    CLOSE_BAD_CREDENTIAL,
    CLOSE_BAD_FRAME,
    CLOSE_FORBIDDEN,
    CLOSE_UNKNOWN_TASK,
    DENIAL_STATUS,
    PROTOCOL,
    Auth,
    Command,
    CommandFrame,
    Receipt,
    Send,
)
from aidlc.seats import Refusal, SeatState, SeatStatus, TenantSubscription, refuse_deposit, refuse_start

log = logging.getLogger(__name__)
MAX_TASKS_PER_RUN = 100
KEEPALIVE_S = 15.0
AUTH_TIMEOUT_S = 10.0


# --------------------------------------------------------------------------- wire models


class CreateRunRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    labels: dict[str, str] = {}
    tasks: list[TaskSpec] = Field(min_length=1, max_length=MAX_TASKS_PER_RUN)


class TurnRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    instruction: str = Field(min_length=1, max_length=50_000)
    interrupt: bool = False  # stop the running turn and run this one next


class TerminalRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    mode: Literal["control", "view"] = "view"
    takeover: bool = False


class AdminSubscriptionRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    enabled: bool
    allow_batch: bool = False
    attest_anthropic_commercial_terms: bool = False  # recorded with who and when; required to enable claude_code


class ConsentRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    version: str = Field(min_length=1, max_length=100)


class BranchView(BaseModel):
    name: str
    head_sha: str


class TurnView(BaseModel):
    turn_no: int
    actor: str
    state: str
    published_sha: str | None
    summary: str
    verification_passed: bool | None


class TerminalView(BaseModel):
    available: bool
    controller: str | None


class Caps(BaseModel):
    follow_up: bool
    terminal: bool
    live: LiveCaps | None  # what the live agent can do; None = this session runs turn by turn


class ResultView(BaseModel):
    """The batch caller's view of a finished task. Kept so fan-out callers read one field."""

    branch: str
    head_sha: str
    summary: str
    verification_passed: bool | None


class TaskView(BaseModel):
    id: str
    run_id: str
    key: str
    owner: str
    interactive: bool
    state: TaskPhase
    reason: str
    attempt: int | None
    cancelling: bool
    closing: bool
    created_at: datetime
    finished_at: datetime | None
    branch: BranchView | None
    turns: list[TurnView]
    terminal: TerminalView
    caps: Caps
    result: ResultView | None
    blocker: Blocker | None  # what only the owner, or time, can fix: wait for resets_at, sign in again, or resume
    needs: Literal["answer"] | None  # the agent waits on a person's answer


class TenantSubscriptionView(BaseModel):
    agent: AgentKind
    enabled: bool
    allow_batch: bool
    attested_by: str | None
    attested_at: datetime | None


class SeatView(BaseModel):
    """One card per agent: how it connects, whether the tenant allows it, and the actor's own seat. Never a value."""

    agent: AgentKind
    connect: Connect
    stored: bool
    batch: bool  # unattended runs: the vendor's credential is stored and the tenant allows it
    max_live: int
    enabled: bool
    consented: bool  # to the current disclosure version
    state: SeatState
    generation: int
    hint: str | None
    connected_at: datetime | None
    last_used_at: datetime | None


class DisclosureView(BaseModel):
    agent: AgentKind
    version: str
    connect: Connect
    stored: bool
    batch: bool
    max_live: int
    bullets: list[str]
    vendor_terms_url: str


class AuditView(BaseModel):
    id: int
    action: str
    task_id: str | None
    attempt_no: int | None
    actor: str | None
    generation: int | None
    detail: dict
    at: datetime


class RunView(BaseModel):
    id: str
    state: Literal["running", "succeeded", "failed", "partial", "cancelled"]
    labels: dict[str, str]
    created_at: datetime
    tasks: list[TaskView]


def task_view(t: TaskRecord) -> TaskView:
    live = not t.phase.terminal
    branch = BranchView(name=work_branch(t.id), head_sha=t.head_sha) if t.head_sha else None
    result = None
    if t.phase is TaskPhase.SUCCEEDED and branch is not None:
        last = next((u for u in reversed(t.turns) if u.state == "succeeded"), None)
        result = ResultView(branch=branch.name, head_sha=branch.head_sha, summary=last.summary if last else "",
                            verification_passed=last.verification_passed if last else None)
    return TaskView(
        id=t.id, run_id=t.run_id, key=t.key, owner=t.owner, interactive=t.interactive, state=t.phase, reason=t.phase_reason,
        attempt=t.attempt_no,
        cancelling=t.cancel_requested_at is not None and live,
        closing=(t.close_requested_at is not None or t.phase is TaskPhase.CLOSING) and live,
        created_at=t.created_at, finished_at=t.terminal_at, branch=branch,
        turns=[TurnView(turn_no=u.turn_no, actor=u.actor, state=u.state, published_sha=u.published_sha, summary=u.summary,
                        verification_passed=u.verification_passed) for u in t.turns],
        terminal=TerminalView(available=t.attempt_live and live, controller=t.controller),
        caps=Caps(follow_up=t.interactive and live and t.close_requested_at is None and t.cancel_requested_at is None,
                  terminal=t.attempt_live and live, live=t.live_caps),
        result=result,
        blocker=t.blocker,
        needs=t.needs,
    )


def seat_view(kind: AgentKind, sub: SubscriptionProfile, tenant_sub: TenantSubscription | None, seat: SeatStatus | None) -> SeatView:
    enabled = tenant_sub is not None and tenant_sub.enabled
    return SeatView(
        agent=kind, connect=sub.connect, stored=sub.storage is Storage.SEALED,
        batch=sub.batch_allowed and enabled and tenant_sub.allow_batch, max_live=sub.max_live_per_owner, enabled=enabled,
        consented=seat is not None and seat.consent_version == sub.disclosure_version,
        state=seat.state if seat else SeatState.NOT_CONNECTED, generation=seat.generation if seat else 0,
        hint=seat.hint if seat else None, connected_at=seat.connected_at if seat else None,
        last_used_at=seat.last_used_at if seat else None,
    )


def run_view(r: RunRecord) -> RunView:
    return RunView(id=r.id, state=derive_run_state([t.phase for t in r.tasks]), labels=r.labels,
                   created_at=r.created_at, tasks=[task_view(t) for t in r.tasks])


def request_sha256(body: object) -> str:
    return hashlib.sha256(json.dumps(body, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def respond(view: BaseModel, status: int) -> JSONResponse:
    return JSONResponse(view.model_dump(mode="json"), status_code=status)


# --------------------------------------------------------------------------- notifications fan-out


class Hub:
    """Fans this replica's Postgres notifications out to the SSE streams, runner links and client sockets of the
    tasks they name. Every channel's payload starts with the task id (task_live: "<task> <attempt> <delta>").
    ('*', '*') means: you may have missed some. A subscriber whose queue overflows gets it alone; a LISTEN
    reconnect gives it to everyone, since any notification may have been lost."""

    CHANNELS = ("task_changed", "task_status", "task_events", "attempt_inbox", "task_live", "driver_lease")
    QUEUE_MAX = 1000

    def __init__(self) -> None:
        self.by_task: dict[str, set[asyncio.Queue]] = {}
        self.everything: set[asyncio.Queue] = set()  # subscribers to every task

    def publish(self, channel: str, payload: str) -> None:
        task_id = payload.split(" ", 1)[0]
        for queue in (*self.by_task.get(task_id, ()), *self.everything):
            self._put(queue, (channel, payload))

    def resync(self) -> None:
        for queue in {q for queues in self.by_task.values() for q in queues} | self.everything:
            self._put(queue, ("*", "*"))

    @staticmethod
    def _put(queue: asyncio.Queue, note: tuple[str, str]) -> None:
        try:
            queue.put_nowait(note)
        except asyncio.QueueFull:
            while not queue.empty():
                queue.get_nowait()
            queue.put_nowait(("*", "*"))

    @contextlib.contextmanager
    def subscribe(self, task_ids: Iterable[str] | None = None) -> Iterator[asyncio.Queue]:
        """A queue of (channel, payload) for `task_ids`; None = every task."""
        queue: asyncio.Queue = asyncio.Queue(maxsize=self.QUEUE_MAX)
        tasks = None if task_ids is None else set(task_ids)
        if tasks is None:
            self.everything.add(queue)
        for t in tasks or ():
            self.by_task.setdefault(t, set()).add(queue)
        try:
            yield queue
        finally:
            self.everything.discard(queue)
            for t in tasks or ():
                self.by_task[t].discard(queue)
                if not self.by_task[t]:
                    del self.by_task[t]

    async def run(self, dsn: str) -> None:
        await listen_forever(dsn, self.CHANNELS, self.publish, self.resync)


# --------------------------------------------------------------------------- apps


class ActorVerifier(Protocol):
    """Turns a request into the person behind it, already scoped to the tenant its token proved. "One person per
    credential" is only as strong as this. Production must verify the end user's OIDC ID token here, which is an
    open question for a person (SUBSCRIPTIONS.md, open question 1); it is not built."""

    def __call__(self, request: HTTPConnection) -> Actor: ...


def trust_actor_header(request: HTTPConnection) -> Actor:
    """kind and tests: trust the X-Actor and X-Actor-Admin headers the app sends. The tenant token proves the app,
    not the person. No X-Actor = the app itself, which can never use a subscription."""
    name = request.headers.get("x-actor", "")
    if not name:
        return Actor(APP_ACTOR)
    if len(name) > 200:
        raise HTTPException(400, "X-Actor is at most 200 characters")
    admin = request.headers.get("x-actor-admin", "").lower() in ("1", "true")
    if admin:
        log.info("actor %s acts as tenant admin by X-Actor-Admin", name)
    return Actor(name, admin=admin and name != APP_ACTOR)


@dataclass
class Deps:
    store: LiveStore
    hub: Hub
    grant_verify_key: bytes
    gateway_health: Callable[[], Awaitable[GatewayHealth]]
    attach_url: str = "ws://localhost:8082/v1/terminal"
    actor_verifier: ActorVerifier = trust_actor_header
    broker_deposit_url: str = "https://localhost:8083/v1/deposit"  # credential-broker; the browser posts the key there


def gateway_capabilities(path: str | None) -> Callable[[], Awaitable[GatewayHealth]]:
    """Which agents the gateway can serve, from the file the deployment writes next to the provider keys.

    Not a live probe: KEDA scales the gateway to zero when no session is live, and an idle gateway must
    not make every new task look unavailable."""
    async def health() -> GatewayHealth:
        try:
            with open(path or "") as fh:
                return GatewayHealth.model_validate_json(fh.read())
        except (OSError, ValueError):
            return GatewayHealth(ok=False)

    return health


def _healthz(deps: Deps):
    async def healthz() -> JSONResponse:
        try:
            await deps.store.ping()
        except Exception as exc:  # noqa: BLE001 - any database failure means not ready
            return JSONResponse({"ok": False, "error": str(exc)}, status_code=503)
        return JSONResponse({"ok": True})

    return healthz


def _invalid(exc: Exception) -> JSONResponse:
    errors = exc.errors(include_url=False) if isinstance(exc, ValidationError) else str(exc)
    return JSONResponse({"error": "invalid_body", "detail": errors}, status_code=422)


class ApiError(Exception):
    """A refusal with a machine-readable code: {"error": code, "detail": why}."""

    def __init__(self, status: int, code: str, detail: str = "") -> None:
        super().__init__(detail)
        self.status, self.code, self.detail = status, code, detail


REFUSAL_STATUS = {
    Refusal.NOT_A_PERSON: 422,
    Refusal.TENANT_DISABLED: 403,
    Refusal.BATCH_DISABLED: 403,
    Refusal.CONSENT_REQUIRED: 409,
    Refusal.SEAT_NOT_CONNECTED: 409,
    Refusal.SEAT_EXPIRED: 409,
}


REFUSAL_WHY = {
    Refusal.NOT_A_PERSON: "a subscription runs for the person who starts it: send X-Actor, as that person",
    Refusal.TENANT_DISABLED: "a tenant admin has not switched this vendor on",
    Refusal.BATCH_DISABLED: "this vendor runs interactive sessions only here",
    Refusal.CONSENT_REQUIRED: "accept the current disclosure first",
    Refusal.SEAT_NOT_CONNECTED: "connect your plan first",
    Refusal.SEAT_EXPIRED: "your plan's sign-in expired: connect it again",
}


def refused(refusal: Refusal, kind: AgentKind) -> ApiError:
    return ApiError(REFUSAL_STATUS[refusal], refusal.value, f"{kind.value}: {REFUSAL_WHY[refusal]}")


def wants_subscription(raw_task: object) -> bool:
    """Peek before validation: a subscription task from the app must say why it failed, not fail validation."""
    agent = raw_task.get("agent") if isinstance(raw_task, dict) else None
    return isinstance(agent, dict) and agent.get("auth") == AuthMode.SUBSCRIPTION.value


def build_public_app(deps: Deps) -> FastAPI:
    app = FastAPI(title="aidlc dispatch")
    store = deps.store
    app.get("/healthz")(_healthz(deps))

    @app.exception_handler(ApiError)
    async def api_error(_request: Request, exc: ApiError) -> JSONResponse:
        return JSONResponse({"error": exc.code, "detail": exc.detail}, status_code=exc.status)

    async def tenant_of(request: HTTPConnection) -> Tenant:
        scheme, _, token = request.headers.get("authorization", "").partition(" ")
        if scheme.lower() != "bearer" or not token:
            raise HTTPException(401, "bearer token required")
        tenant = await store.tenant_by_token_sha256(hashlib.sha256(token.encode()).hexdigest())
        if tenant is None:
            raise HTTPException(401, "unknown token")
        return tenant

    async def caller(request: HTTPConnection) -> tuple[Tenant, Actor]:
        return await tenant_of(request), deps.actor_verifier(request)

    def person(actor: Actor) -> Actor:
        if actor.id == APP_ACTOR:
            raise ApiError(422, Refusal.NOT_A_PERSON.value, "a subscription belongs to a person: send X-Actor")
        return actor

    async def task_or_404(tenant: Tenant, task_id: str) -> TaskRecord:
        task = await store.task(tenant.id, task_id)
        if task is None:
            raise HTTPException(404, "task not found")
        return task

    async def authorized(tenant: Tenant, task_id: str, actor: Actor, *acts: Act) -> TaskSpec:
        spec = await store.task_spec(tenant.id, task_id)
        if spec is None:
            raise HTTPException(404, "task not found")
        for act in acts:
            if (denied := authorize(spec, actor, act)) is not None:
                raise ApiError(403, denied.code, denied.why)
        return spec

    def subscription(agent: str) -> tuple[AgentKind, SubscriptionProfile]:
        try:
            kind = AgentKind(agent)
        except ValueError:
            raise HTTPException(404, f"no agent {agent!r}") from None
        if kind not in SUBSCRIPTIONS:
            raise HTTPException(404, f"{agent} has no subscription mode")
        return kind, SUBSCRIPTIONS[kind]

    async def seat_owner(tenant: Tenant, actor: Actor, kind: AgentKind, owner: str | None, act: Act) -> SeatKey:
        """The seat an owner or an admin acts on: the actor's own, or `owner`'s for an admin."""
        seat = SeatKey(tenant.id, owner or person(actor).id, kind)
        if (denied := authorize_seat(seat, actor, act)) is not None:
            raise ApiError(403, denied.code, denied.why)
        return seat

    def idempotency_key(request: Request) -> str:
        key = request.headers.get("idempotency-key", "")
        if not 1 <= len(key) <= 200:
            raise HTTPException(400, "Idempotency-Key header required (1..200 chars)")
        return key

    async def start_gate(tenant: Tenant, actor: Actor, specs: list[TaskSpec]) -> None:
        subs = [s for s in specs if s.agent.auth is AuthMode.SUBSCRIPTION]
        if not subs:
            return
        switches, seats = await store.tenant_subscriptions(tenant.id), await store.seats(tenant.id, actor.id)
        for spec in subs:
            kind = spec.agent.kind
            if (refusal := refuse_start(spec, actor, switches.get(kind), seats.get(kind))) is not None:
                raise refused(refusal, kind)

    @app.post("/v1/runs")
    async def create_run(request: Request) -> JSONResponse:
        tenant, actor = await caller(request)
        key = idempotency_key(request)
        try:
            raw = await request.json()
            tasks = raw.get("tasks") if isinstance(raw, dict) else None
            if isinstance(tasks, list):
                if any(isinstance(t, dict) and ("owner" in t or "purpose" in t) for t in tasks):
                    raise ValueError("owner and purpose are set by the API, never by the body")
                if actor.id == APP_ACTOR and any(wants_subscription(t) for t in tasks):
                    person(actor)
                stamped = {**raw, "tasks": [{**t, "owner": actor.id} if isinstance(t, dict) else t for t in tasks]}
            else:
                stamped = raw
            body = CreateRunRequest.model_validate(stamped)
        except ValueError as exc:
            return _invalid(exc)
        # The owner is part of what was asked: the same body from another person is a different run.
        digest = request_sha256(raw) if actor.id == APP_ACTOR else request_sha256({"owner": actor.id, "request": raw})

        existing = await store.existing_run(tenant.id, key)
        if existing is not None:
            if existing[1] != digest:
                raise HTTPException(422, "Idempotency-Key reused with a different body")
            return respond(run_view(await store.run(tenant.id, existing[0])), 200)

        keys = [t.key for t in body.tasks]
        if len(set(keys)) != len(keys):
            raise HTTPException(422, "task keys must be unique within a run")
        if over := [t.key for t in body.tasks if t.limits.session_timeout_s > tenant.max_timeout_s]:
            raise HTTPException(422, f"session_timeout_s above the tenant limit {tenant.max_timeout_s}: {over}")
        await start_gate(tenant, actor, body.tasks)
        kinds = {t.agent.kind for t in body.tasks if t.agent.auth is AuthMode.GATEWAY}  # a seat never uses the gateway
        health = await deps.gateway_health() if kinds - {AgentKind.STUB} else GatewayHealth(ok=True)
        if missing := sorted(k.value for k in kinds if not agent_available(k, health, tenant.allow_vendor_keys)):
            return JSONResponse({"error": "agent_unavailable", "detail": f"not available for this tenant: {missing}"}, status_code=422)
        try:
            run_id, created = await store.create_run(tenant.id, key, digest, body.labels, body.tasks)
        except IdempotencyMismatch:
            raise HTTPException(422, "Idempotency-Key reused with a different body") from None
        return respond(run_view(await store.run(tenant.id, run_id)), 201 if created else 200)

    @app.get("/v1/runs/{run_id}")
    async def get_run(run_id: str, request: Request) -> JSONResponse:
        tenant = await tenant_of(request)
        run = await store.run(tenant.id, run_id)
        if run is None:
            raise HTTPException(404, "run not found")
        return respond(run_view(run), 200)

    @app.get("/v1/tasks/{task_id}")
    async def get_task(task_id: str, request: Request) -> JSONResponse:
        tenant = await tenant_of(request)
        return respond(task_view(await task_or_404(tenant, task_id)), 200)

    async def submit(tenant: Tenant, task_id: str, actor: Actor, client_id: str | None, command_id: str,
                     cmd: Command) -> Receipt:
        try:
            return await store.submit(tenant.id, task_id, actor, client_id, command_id, cmd, datetime.now(UTC))
        except UnknownTask:
            raise HTTPException(404, "task not found") from None

    def refusal(receipt: Receipt) -> JSONResponse:
        return JSONResponse({"error": receipt.error, "detail": receipt.detail, "receipt": receipt.model_dump(mode="json")},
                            status_code=DENIAL_STATUS[receipt.error])

    @app.post("/v1/tasks/{task_id}/live")
    async def live_ticket(task_id: str, request: Request) -> JSONResponse:
        """A single-use 60 s ticket for a browser's session socket: its first frame is {type: auth, ticket}."""
        tenant, actor = await caller(request)
        await authorized(tenant, task_id, actor, Act.READ)
        ticket = await store.create_live_ticket(task_id, tenant.id, actor.id)
        url = str(request.url.replace(scheme="wss" if request.url.scheme == "https" else "ws", query=""))
        return JSONResponse({"url": url, "ticket": ticket, "expires_in_s": 60}, status_code=201)

    @app.websocket("/v1/tasks/{task_id}/live")
    async def live_socket(ws: WebSocket, task_id: str) -> None:
        """aidlc.session.v1. Credentials on the upgrade (a tenant token, and the person as the ActorVerifier
        says), or else a ticket as the first frame."""
        if PROTOCOL not in ws.scope.get("subprotocols", []):
            await ws.accept()
            await ws.close(CLOSE_BAD_FRAME, f"offer the {PROTOCOL} subprotocol")
            return
        await ws.accept(subprotocol=PROTOCOL)
        if ws.headers.get("authorization"):
            try:
                tenant, actor = await caller(ws)
            except HTTPException as exc:
                await ws.close(CLOSE_BAD_CREDENTIAL, str(exc.detail)[:120])
                return
            tenant_id = tenant.id
        else:
            try:
                first = Auth.model_validate_json(await asyncio.wait_for(ws.receive_text(), AUTH_TIMEOUT_S))
            except (TimeoutError, ValueError, KeyError, WebSocketDisconnect):
                await ws.close(CLOSE_BAD_CREDENTIAL, "send {type: auth, ticket} first")
                return
            redeemed = await store.redeem_live_ticket(first.ticket, task_id)
            if redeemed is None:
                await ws.close(CLOSE_BAD_CREDENTIAL, "invalid, expired or used ticket")
                return
            tenant_id, actor = redeemed[0], Actor(redeemed[1])
        spec = await store.task_spec(tenant_id, task_id)
        if spec is None:
            await ws.close(CLOSE_UNKNOWN_TASK, "task not found")
            return
        if (denied := authorize(spec, actor, Act.READ)) is not None:
            await ws.close(CLOSE_FORBIDDEN, denied.why[:120])
            return
        await serve_client(ws, store, deps.hub, tenant_id, task_id, actor, lambda t: task_view(t).model_dump(mode="json"))

    @app.post("/v1/tasks/{task_id}/commands")
    async def command(task_id: str, request: Request) -> JSONResponse:
        """One CommandFrame's {id, cmd} over HTTP, for backends without a socket. 202 with the Receipt, or the
        refusal's status with it."""
        tenant, actor = await caller(request)
        try:
            body = await request.json()
            if not isinstance(body, dict):
                raise ValueError("send {id, cmd}")
            frame = CommandFrame.model_validate({**body, "type": "command"})
        except ValueError as exc:
            return _invalid(exc)
        receipt = await submit(tenant, task_id, actor, None, frame.id, frame.cmd)
        return refusal(receipt) if not receipt.ok else respond(receipt, 202)

    @app.post("/v1/tasks/{task_id}/turns")
    async def add_turn(task_id: str, request: Request) -> JSONResponse:
        """The app's follow-up call, kept: a send with dispatch queue or interrupt, its Idempotency-Key as the
        command id."""
        tenant, actor = await caller(request)
        key = idempotency_key(request)
        try:
            body = TurnRequest.model_validate(await request.json())
        except ValueError as exc:
            return _invalid(exc)
        cmd = Send(text=body.instruction, dispatch="interrupt" if body.interrupt else "queue")
        receipt = await submit(tenant, task_id, actor, None, key, cmd)
        if not receipt.ok:
            return refusal(receipt)
        view = task_view(await task_or_404(tenant, task_id))
        return JSONResponse({"turn_no": receipt.turn_no, "task": view.model_dump(mode="json")}, status_code=202)

    @app.post("/v1/tasks/{task_id}/resume")
    async def resume_task(task_id: str, request: Request) -> JSONResponse:
        """Re-run a blocked turn now: after signing in again, or to try a limit before resets_at."""
        tenant, actor = await caller(request)
        await authorized(tenant, task_id, actor, Act.RESUME)
        if not await store.request_resume(tenant.id, task_id):
            raise HTTPException(409, "task is finished")
        return respond(task_view(await task_or_404(tenant, task_id)), 202)

    @app.post("/v1/tasks/{task_id}/close")
    async def close_task(task_id: str, request: Request) -> JSONResponse:
        tenant, actor = await caller(request)
        await authorized(tenant, task_id, actor, Act.CLOSE)
        task = await task_or_404(tenant, task_id)
        if task.phase.terminal:
            return respond(task_view(task), 200)
        await store.request_close(tenant.id, task_id)
        return respond(task_view(await task_or_404(tenant, task_id)), 202)

    @app.post("/v1/tasks/{task_id}/cancel")
    async def cancel_task(task_id: str, request: Request) -> JSONResponse:
        tenant, actor = await caller(request)
        await authorized(tenant, task_id, actor, Act.CANCEL)
        task = await task_or_404(tenant, task_id)
        if task.phase.terminal:
            return respond(task_view(task), 200)
        await store.request_cancel(tenant.id, task_id=task_id)
        return respond(task_view(await task_or_404(tenant, task_id)), 202)

    @app.post("/v1/runs/{run_id}/cancel")
    async def cancel_run(run_id: str, request: Request) -> JSONResponse:
        tenant, actor = await caller(request)
        run = await store.run(tenant.id, run_id)
        if run is None:
            raise HTTPException(404, "run not found")
        if all(t.phase.terminal for t in run.tasks):
            return respond(run_view(run), 200)
        for t in run.tasks:
            if not t.phase.terminal:
                await authorized(tenant, t.id, actor, Act.CANCEL)
        await store.request_cancel(tenant.id, run_id=run_id)
        return respond(run_view(await store.run(tenant.id, run_id)), 202)

    @app.post("/v1/tasks/{task_id}/terminal")
    async def terminal_ticket(task_id: str, request: Request) -> JSONResponse:
        """Authorize an attach and mint a single-use 60 s ticket for the verified actor. The browser sends it as the
        first frame, and dispatch-attach authorizes again when it redeems it."""
        tenant, actor = await caller(request)
        try:
            body = TerminalRequest.model_validate(await request.json())
        except ValueError as exc:
            return _invalid(exc)
        acts = [Act.TERMINAL_CONTROL if body.mode == "control" else Act.TERMINAL_VIEW] + ([Act.TAKEOVER] if body.takeover else [])
        await authorized(tenant, task_id, actor, *acts)
        task = await task_or_404(tenant, task_id)
        if not task_view(task).caps.terminal:
            raise HTTPException(409, "no live sandbox to attach to")
        if body.mode == "control" and not tenant.terminal_control:
            raise HTTPException(403, "this tenant may only view terminals")
        ticket = await store.create_ticket(task_id, tenant.id, actor.id, body.mode, body.takeover)
        return JSONResponse({"url": deps.attach_url, "ticket": ticket, "expires_in_s": 60, "mode": body.mode}, status_code=201)

    @app.get("/v1/tasks/{task_id}/patch")
    async def get_patch(task_id: str, request: Request) -> PlainTextResponse:
        tenant = await tenant_of(request)
        patch = await store.patch(tenant.id, task_id)
        if patch is None:
            raise HTTPException(404, "no patch reported")
        return PlainTextResponse(patch, media_type="text/x-diff")

    # ------------------------------------------------------------------ subscriptions

    @app.put("/v1/admin/subscriptions/{agent}")
    async def set_tenant_subscription(agent: str, request: Request) -> JSONResponse:
        tenant, actor = await caller(request)
        kind, sub = subscription(agent)
        if not actor.admin:
            raise ApiError(403, "not_admin", "only a tenant admin switches a vendor on or off")
        try:
            body = AdminSubscriptionRequest.model_validate(await request.json())
        except ValueError as exc:
            return _invalid(exc)
        if body.allow_batch and not sub.batch_allowed:
            raise ApiError(422, "batch_not_allowed", f"{agent} stores nothing, so it cannot run unattended")
        attests = body.attest_anthropic_commercial_terms
        if attests and sub.tenant_attestation != "anthropic_commercial_terms":
            raise ApiError(422, "nothing_to_attest", f"{agent} needs no attestation")
        current = (await store.tenant_subscriptions(tenant.id)).get(kind)
        if body.enabled and sub.tenant_attestation and not attests and (current is None or current.attested_at is None):
            raise ApiError(422, "attestation_required", f"enabling {agent} requires attesting {sub.tenant_attestation}")
        row = await store.set_tenant_subscription(tenant.id, kind, body.enabled, body.allow_batch, actor.id if attests else None)
        view = TenantSubscriptionView(agent=kind, enabled=row.enabled, allow_batch=row.allow_batch,
                                      attested_by=row.attested_by, attested_at=row.attested_at)
        return respond(view, 200)

    @app.get("/v1/subscriptions")
    async def list_subscriptions(request: Request) -> JSONResponse:
        tenant, actor = await caller(request)
        switches, seats = await store.tenant_subscriptions(tenant.id), await store.seats(tenant.id, person(actor).id)
        cards = [seat_view(k, sub, switches.get(k), seats.get(k)) for k, sub in SUBSCRIPTIONS.items()]
        return JSONResponse({"subscriptions": [c.model_dump(mode="json") for c in cards]})

    @app.get("/v1/subscriptions/{agent}/disclosure")
    async def disclosure(agent: str, request: Request) -> JSONResponse:
        tenant = await tenant_of(request)
        kind, sub = subscription(agent)
        switch = (await store.tenant_subscriptions(tenant.id)).get(kind)
        view = DisclosureView(
            agent=kind, version=sub.disclosure_version, connect=sub.connect, stored=sub.storage is Storage.SEALED,
            batch=sub.batch_allowed and switch is not None and switch.enabled and switch.allow_batch, max_live=sub.max_live_per_owner,
            bullets=list(DISCLOSURES[(kind, sub.disclosure_version)]), vendor_terms_url=sub.terms_url,
        )
        return respond(view, 200)

    @app.put("/v1/subscriptions/{agent}/consent")
    async def consent(agent: str, request: Request) -> JSONResponse:
        tenant, actor = await caller(request)
        kind, sub = subscription(agent)
        try:
            body = ConsentRequest.model_validate(await request.json())
        except ValueError as exc:
            return _invalid(exc)
        if body.version != sub.disclosure_version:
            raise ApiError(409, "stale_disclosure", f"the current {agent} disclosure is {sub.disclosure_version}")
        seat = SeatKey(tenant.id, person(actor).id, kind)
        await store.consent(seat, body.version)
        status = (await store.seats(tenant.id, seat.owner)).get(kind)
        return respond(seat_view(kind, sub, (await store.tenant_subscriptions(tenant.id)).get(kind), status), 200)

    @app.post("/v1/subscriptions/{agent}/enroll")
    async def enroll(agent: str, request: Request) -> JSONResponse:
        """A work-less interactive session where the owner runs the vendor's own login at the terminal."""
        tenant, actor = await caller(request)
        kind, sub = subscription(agent)
        key = idempotency_key(request)
        person(actor)
        if sub.connect is not Connect.ENROLL:
            raise ApiError(409, "not_enrolled", f"{agent} is connected by {sub.connect.value}")
        spec = TaskSpec(key="enroll", owner=actor.id, purpose=Purpose.ENROLL, interactive=True,
                        agent=AgentSpec(kind=kind, auth=AuthMode.SUBSCRIPTION))
        digest = request_sha256({"enroll": kind.value, "owner": actor.id})
        existing = await store.existing_run(tenant.id, f"enroll:{key}")
        if existing is not None:
            if existing[1] != digest:
                raise HTTPException(422, "Idempotency-Key reused with a different body")
        else:
            await start_gate(tenant, actor, [spec])
        try:
            run_id, created = await store.create_run(tenant.id, f"enroll:{key}", digest, {}, [spec])
        except IdempotencyMismatch:
            raise HTTPException(422, "Idempotency-Key reused with a different body") from None
        [task] = (await store.run(tenant.id, run_id)).tasks
        return respond(task_view(task), 201 if created else 200)

    @app.post("/v1/subscriptions/{agent}/deposit-ticket")
    async def deposit_ticket(agent: str, request: Request) -> JSONResponse:
        """For a pasted key: the browser posts {ticket, value} to `url`, credential-broker. The key never passes here."""
        tenant, actor = await caller(request)
        kind, sub = subscription(agent)
        seat = SeatKey(tenant.id, person(actor).id, kind)
        if sub.connect is not Connect.PASTE:
            raise ApiError(409, "not_pasted", f"{agent} is connected by {sub.connect.value}")
        switch = (await store.tenant_subscriptions(tenant.id)).get(kind)
        if (refusal := refuse_deposit(seat, actor, switch, (await store.seats(tenant.id, actor.id)).get(kind))) is not None:
            raise refused(refusal, kind)
        ticket = await store.create_deposit_ticket(seat)
        return JSONResponse({"url": deps.broker_deposit_url, "ticket": ticket, "expires_in_s": 300}, status_code=201)

    @app.delete("/v1/subscriptions/{agent}")
    async def revoke(agent: str, request: Request, owner: str | None = None) -> JSONResponse:
        """Shred our copy and hard-cancel the owner's live tasks of this agent. An admin names any `owner`."""
        tenant, actor = await caller(request)
        kind, _ = subscription(agent)
        seat = await seat_owner(tenant, actor, kind, owner, Act.REVOKE_SEAT)
        done = await store.revoke_seat(seat, actor.id)
        return JSONResponse({"agent": kind.value, "owner": seat.owner, "shredded": done.shredded,
                             "cancelled": done.cancelled}, status_code=202)

    @app.get("/v1/subscriptions/{agent}/audit")
    async def audit(agent: str, request: Request, owner: str | None = None) -> JSONResponse:
        tenant, actor = await caller(request)
        kind, _ = subscription(agent)
        seat = await seat_owner(tenant, actor, kind, owner, Act.READ_AUDIT)
        rows = [AuditView(**vars(r)).model_dump(mode="json") for r in await store.seat_audit(seat)]
        return JSONResponse({"agent": kind.value, "owner": seat.owner, "audit": rows})

    def stream(run_id: str, tenant_id: str, request: Request, task_id: str | None) -> StreamingResponse:
        try:
            cursor = int(request.headers.get("last-event-id", "0"))
        except ValueError:
            cursor = 0
        return StreamingResponse(
            _event_stream(deps, tenant_id, run_id, cursor, task_id),
            media_type="text/event-stream",
            headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
        )

    @app.get("/v1/runs/{run_id}/events")
    async def run_events(run_id: str, request: Request) -> StreamingResponse:
        tenant = await tenant_of(request)
        if await store.run(tenant.id, run_id) is None:
            raise HTTPException(404, "run not found")
        return stream(run_id, tenant.id, request, None)

    @app.get("/v1/tasks/{task_id}/events")
    async def task_events(task_id: str, request: Request) -> StreamingResponse:
        tenant = await tenant_of(request)
        task = await task_or_404(tenant, task_id)
        return stream(task.run_id, tenant.id, request, task_id)

    return app


def _sse(event: str, data: object, event_id: int | None = None) -> str:
    head = f"id: {event_id}\n" if event_id is not None else ""
    return f"{head}event: {event}\ndata: {json.dumps(data, default=str)}\n\n"


async def _event_stream(deps: Deps, tenant_id: str, run_id: str, cursor: int, only_task: str | None) -> AsyncIterator[str]:
    """A `state` snapshot per task on connect, then live states and runner events after `cursor`."""
    store = deps.store
    run = await store.run(tenant_id, run_id)  # a run's tasks are fixed at creation; their state is read after subscribing
    keys = {t.id: t.key for t in run.tasks if only_task is None or t.id == only_task}
    with deps.hub.subscribe(keys) as queue:

        async def states(task_ids: set[str] | None = None) -> AsyncIterator[str]:
            current = await store.run(tenant_id, run_id)
            for t in current.tasks:
                if t.id in keys and (task_ids is None or t.id in task_ids):
                    yield _sse("state", task_view(t).model_dump(mode="json"))

        async def events() -> AsyncIterator[str]:
            nonlocal cursor
            while batch := await store.events_after(run_id, cursor, only_task):
                for e in batch:
                    cursor = e.id
                    data = {"task_id": e.task_id, "key": keys[e.task_id], "attempt": e.attempt_no, "turn_no": e.turn_no,
                            "seq": e.seq, "ts": e.ts.isoformat(), "type": e.type, "data": e.data}
                    yield _sse(e.type, data, e.id)

        async for chunk in states():
            yield chunk
        async for chunk in events():
            yield chunk
        while True:
            try:
                channel, payload = await asyncio.wait_for(queue.get(), KEEPALIVE_S)
            except TimeoutError:
                yield ": keepalive\n\n"
                continue
            if channel == "*":
                async for chunk in states():
                    yield chunk
                async for chunk in events():
                    yield chunk
            elif payload not in keys or channel in ("attempt_inbox", "driver_lease"):
                continue
            elif channel == "task_events":
                async for chunk in events():
                    yield chunk
            else:
                async for chunk in states({payload}):
                    yield chunk


def build_ingest_app(deps: Deps) -> FastAPI:
    app = FastAPI(title="aidlc ingest")
    store = deps.store
    app.get("/healthz")(_healthz(deps))

    async def runner_for(conn: HTTPConnection, task_id: str, attempt_no: int) -> AttemptGrant:
        """Verify the grant, require the attempt to be the task's live one (410 for a zombie), then the link key.
        The agent holds the grant too, as its gateway bearer; only the runner holds the link key."""
        scheme, _, token = conn.headers.get("authorization", "").partition(" ")
        if scheme.lower() != "bearer" or not token:
            raise HTTPException(401, "grant required")
        try:
            grant = verify(token, deps.grant_verify_key)
        except (GrantError, ValidationError):
            raise HTTPException(401, "invalid or expired grant") from None
        if (grant.task_id, grant.attempt_no) != (task_id, attempt_no):
            raise HTTPException(403, "grant is for another attempt")
        try:
            await store.check_live(task_id, attempt_no)
        except UnknownTask:
            raise HTTPException(404, "unknown attempt") from None
        except AttemptGone:
            raise HTTPException(410, "attempt is no longer live") from None
        if not await store.link_key_matches(task_id, attempt_no, conn.headers.get(LINK_KEY_HEADER, "")):
            raise HTTPException(401, "invalid link key")
        return grant

    base = "/internal/v1/attempts/{task_id}/{attempt_no}"

    @app.get(base + "/input")
    async def get_input(task_id: str, attempt_no: int, request: Request) -> JSONResponse:
        await runner_for(request, task_id, attempt_no)
        return JSONResponse((await store.runner_input(task_id, attempt_no)).model_dump(mode="json"))

    @app.websocket(LINK_PATH)
    async def runner_link(ws: WebSocket, task_id: str, attempt_no: int) -> None:
        try:
            await runner_for(ws, task_id, attempt_no)
        except HTTPException as exc:
            await ws.send_denial_response(JSONResponse({"detail": exc.detail}, status_code=exc.status_code))
            return
        await serve_link(ws, store, deps.hub, task_id, attempt_no)

    @app.put(base + "/turns/{turn_no}/report", status_code=204)
    async def put_turn_report(task_id: str, attempt_no: int, turn_no: int, request: Request) -> None:
        await runner_for(request, task_id, attempt_no)
        try:
            report = TurnReport.model_validate_json(await request.body())
        except ValueError as exc:
            raise HTTPException(422, str(exc)) from None
        if report.turn_no != turn_no:
            raise HTTPException(422, "turn_no in the body differs from the path")
        try:
            await store.put_turn_report(task_id, attempt_no, turn_no, report)
        except UnknownTask as exc:
            raise HTTPException(404, str(exc)) from None
        except ReportFrozen:
            raise HTTPException(409, "turn already published with a different report") from None

    @app.put(base + "/report", status_code=204)
    async def put_report(task_id: str, attempt_no: int, request: Request) -> None:
        await runner_for(request, task_id, attempt_no)
        try:
            report = FinalReport.model_validate_json(await request.body())
        except ValueError as exc:
            raise HTTPException(422, str(exc)) from None
        try:
            await store.put_final_report(task_id, attempt_no, report)
        except ReportFrozen:
            raise HTTPException(409, "attempt already finalized with a different report") from None

    return app


# --------------------------------------------------------------------------- process entrypoint


class _Server(uvicorn.Server):
    @contextlib.contextmanager
    def capture_signals(self):
        # Two servers share one loop; main() owns the signals and stops both.
        yield


async def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    dsn = os.environ["DATABASE_URL"]
    with open(os.environ["GRANT_VERIFY_KEY_FILE"], "rb") as fh:
        verify_key = fh.read()
    pool = await create_pool(dsn, min_size=1, max_size=20)
    hub = Hub()
    log.warning("identity: trusting the X-Actor header from the tenant's app; no OIDC verification is built")
    deps = Deps(LiveStore(pool), hub, verify_key, gateway_capabilities(os.environ.get("GATEWAY_CAPABILITIES_FILE")),
                attach_url=os.environ.get("ATTACH_URL", "ws://localhost:8082/v1/terminal"),
                broker_deposit_url=os.environ.get("BROKER_DEPOSIT_URL", "https://localhost:8083/v1/deposit"))
    servers = [
        _Server(uvicorn.Config(build_public_app(deps), host="0.0.0.0", port=8080, proxy_headers=False, timeout_graceful_shutdown=5)),
        _Server(uvicorn.Config(build_ingest_app(deps), host="0.0.0.0", port=8081, proxy_headers=False, timeout_graceful_shutdown=5)),
    ]
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, lambda: [setattr(s, "should_exit", True) for s in servers])
    hub_task = asyncio.create_task(hub.run(dsn))
    try:
        await asyncio.gather(*(s.serve() for s in servers))
    finally:
        hub_task.cancel()
        await pool.close()


if __name__ == "__main__":
    asyncio.run(main())
