"""credential-broker: the only process that can decrypt a stored seat credential. It never calls a vendor and knows
no vendor protocol: material is an opaque {Artifact.key: value} for the agent's SubscriptionProfile.

Two doors:
  browser, with a one-time deposit ticket:  POST /v1/deposit                          (paste vendors)
  runner, with its attempt grant:           POST /v1/seat/checkout | checkin | expired

The seat always comes from the ticket row or the grant, never from a body. No log line, error body or audit row
carries material, and request bodies are parsed here so a validation error cannot echo one.
"""
from __future__ import annotations

import asyncio
import logging
import os
from pathlib import Path

import uvicorn
from fastapi import FastAPI, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from pydantic import BaseModel, ConfigDict, Field, ValidationError

from aidlc.broker.sealing import FileKeyProvider, KeyProvider, Material, SealError, seal, unseal
from aidlc.broker.store import BrokerStore, Tx
from aidlc.contracts import SUBSCRIPTIONS, AgentKind, AuthMode, Purpose, Storage
from aidlc.dispatch.domain import Actor, SeatKey
from aidlc.dispatch.store import create_pool
from aidlc.grant import AttemptGrant, GrantError, verify
from aidlc.seats import GrantFacts, Seat, checkin, checkout, deposit, expire, refuse_deposit

log = logging.getLogger("aidlc.broker")
MAX_MATERIAL_BYTES = 64 * 1024

STATUS = {
    "invalid_grant": 401, "invalid_ticket": 401,
    "not_subscription": 403, "not_stored": 403, "subscription_disabled": 403, "consent_required": 403,
    "subscription_needs_user": 403,
    "attempt_not_live": 410, "ticket_used": 410, "ticket_expired": 410,
    "seat_busy": 409, "not_holder": 409, "stale_generation": 409, "not_rotating": 409,
    "seat_not_connected": 409, "seat_expired": 409, "seat_revoked": 409, "identity_changed": 409,
    "bad_request": 422, "bad_material": 422, "not_pasted": 422,
    "unseal_failed": 500,
}


class DepositBody(BaseModel):
    model_config = ConfigDict(extra="forbid")
    ticket: str = Field(min_length=1, max_length=256)
    value: str = Field(min_length=1, max_length=MAX_MATERIAL_BYTES)


class CheckinBody(BaseModel):
    model_config = ConfigDict(extra="forbid")
    base_generation: int = Field(ge=0)
    material: dict[str, str]


class ExpiredBody(BaseModel):
    model_config = ConfigDict(extra="forbid")
    generation: int = Field(ge=0)


class _Refused(Exception):
    def __init__(self, code: str) -> None:
        self.code = code


def _error(code: str) -> JSONResponse:
    return JSONResponse({"error": code}, status_code=STATUS[code], headers={"cache-control": "no-store"})


def _ok(body: dict, status: int = 200) -> JSONResponse:
    return JSONResponse(body, status_code=status, headers={"cache-control": "no-store"})


async def _parse[M: BaseModel](request: Request, model: type[M]) -> M | None:
    try:
        return model.model_validate_json(await request.body())
    except ValidationError:
        return None  # never logged or echoed: the error quotes the input


def material_ok(agent: AgentKind, material: Material) -> bool:
    """Boundary check before anything is sealed: exactly the profile's artifact keys, non-empty values, bounded size,
    and an account where the profile reads one. Whether the credential works is the vendor's business."""
    sub = SUBSCRIPTIONS[agent]
    keys = {a.key for a in sub.artifacts}
    size = sum(len(k.encode()) + len(v.encode()) for k, v in material.items())
    named = not any(a.identity for a in sub.artifacts) or sub.identity(material) is not None
    return set(material) == keys and all(material.values()) and size <= MAX_MATERIAL_BYTES and named


def build_broker_app(store: BrokerStore, keys: KeyProvider, grant_verify_key: bytes,
                     cors_origins: tuple[str, ...] = ()) -> FastAPI:
    app = FastAPI(title="aidlc credential-broker", docs_url=None, redoc_url=None, openapi_url=None)
    if cors_origins:
        # The browser posts a pasted key here from the app's origin; no cookies, so no credentials mode.
        app.add_middleware(CORSMiddleware, allow_origins=list(cors_origins), allow_methods=["POST"],
                           allow_headers=["content-type"], allow_credentials=False)

    @app.exception_handler(_Refused)
    async def refused(_: Request, exc: _Refused) -> JSONResponse:
        return _error(exc.code)

    @app.middleware("http")
    async def no_tracebacks(request: Request, call_next):
        # Catch here rather than in an exception handler, which re-raises into the server's traceback log.
        try:
            return await call_next(request)
        except Exception as exc:
            log.error("internal error: %s", type(exc).__name__)  # the type only: a message may quote a value
            return JSONResponse({"error": "internal"}, status_code=500)

    @app.get("/healthz")
    async def healthz() -> dict:
        return {"ok": True}

    def grant_of(request: Request) -> AttemptGrant:
        """Verified, and refused before any database access unless it is a subscription grant for a stored vendor.
        A Claude grant never reaches a seat table."""
        auth = request.headers.get("authorization", "")
        try:
            grant = verify(auth[7:], grant_verify_key) if auth.lower().startswith("bearer ") else None
        except (GrantError, ValueError):
            grant = None
        if grant is None:
            raise _Refused("invalid_grant")
        if grant.auth is not AuthMode.SUBSCRIPTION:
            raise _Refused("not_subscription")
        if (grant.agent is AgentKind.CLAUDE_CODE or grant.storage is not Storage.SEALED
                or grant.agent not in SUBSCRIPTIONS or SUBSCRIPTIONS[grant.agent].storage is not Storage.SEALED):
            log.warning("refused a grant for an unstored credential: agent=%s task=%s", grant.agent.value, grant.task_id)
            raise _Refused("not_stored")
        return grant

    async def deny(tx: Tx, g: GrantFacts, op: str, code: str, generation: int | None = None) -> JSONResponse:
        action = "stale_checkin" if (op, code) == ("checkin", "stale_generation") else "denied"
        await tx.audit(g.key, action, task_id=g.task_id, attempt_no=g.attempt_no, generation=generation,
                       detail={"op": op, "code": code})
        log.info("%s %s: seat=%s task=%s/%d code=%s", op, action, _seat(g.key), g.task_id, g.attempt_no, code)
        return _error(code)

    async def opened(tx: Tx, g: GrantFacts, op: str, seat: Seat, sealed) -> Material | JSONResponse:
        try:
            return await unseal(keys, g.key, sealed)
        except SealError:
            log.error("%s: seat=%s generation=%d does not open", op, _seat(g.key), seat.generation)
            return await deny(tx, g, op, "unseal_failed", seat.generation)

    @app.post("/v1/seat/checkout")
    async def seat_checkout(request: Request) -> JSONResponse:
        """Material for a work attempt; an enrollment learns only the generation it will check in against."""
        grant = grant_of(request)
        async with store.tx() as tx:
            g, seat, sealed = await tx.attempt_seat(grant)
            step = checkout(g, seat)
            if isinstance(step, str):
                return await deny(tx, g, "checkout", step, seat.generation)
            material = None
            if g.purpose is Purpose.WORK:
                material = await opened(tx, g, "checkout", seat, sealed)
                if isinstance(material, JSONResponse):
                    return material
                await tx.touch(g.key)
            await tx.apply(g.key, seat, step)
            await tx.audit(g.key, step.audit, task_id=g.task_id, attempt_no=g.attempt_no, generation=seat.generation,
                           detail={"purpose": g.purpose.value})
        log.info("checkout: seat=%s task=%s/%d generation=%d", _seat(g.key), g.task_id, g.attempt_no, seat.generation)
        return _ok({"generation": seat.generation, "state": step.seat.state.value, "material": material})

    @app.post("/v1/seat/checkin")
    async def seat_checkin(request: Request) -> JSONResponse:
        """The lease holder writes back a rotation, or an enrollment its first sign-in. Replaying the check-in that
        produced the current generation answers that generation, so a lost response cannot strand the runner."""
        grant = grant_of(request)
        body = await _parse(request, CheckinBody)
        async with store.tx() as tx:
            g, seat, sealed = await tx.attempt_seat(grant)
            if body is None or not material_ok(g.key.agent, body.material):
                return await deny(tx, g, "checkin", "bad_request" if body is None else "bad_material", seat.generation)
            stored = None
            if g.purpose is Purpose.WORK and sealed is not None:
                current = await opened(tx, g, "checkin", seat, sealed)
                if isinstance(current, JSONResponse):
                    return current
                stored = SUBSCRIPTIONS[g.key.agent].identity(current)
            step = checkin(g, seat, body.base_generation, stored, SUBSCRIPTIONS[g.key.agent].identity(body.material))
            if step == "stale_generation" and await _replay(g, seat, sealed, body):
                return _ok({"generation": seat.generation})
            if isinstance(step, str):
                return await deny(tx, g, "checkin", step, seat.generation)
            await tx.apply(g.key, seat, step, await seal(keys, g.key, body.material))
            await tx.audit(g.key, step.audit, task_id=g.task_id, attempt_no=g.attempt_no, generation=step.seat.generation)
        log.info("checkin %s: seat=%s task=%s/%d generation=%d", step.audit, _seat(g.key), g.task_id, g.attempt_no,
                 step.seat.generation)
        return _ok({"generation": step.seat.generation})

    async def _replay(g: GrantFacts, seat: Seat, sealed, body: CheckinBody) -> bool:
        mine = seat.holder is not None and (seat.holder.task_id, seat.holder.attempt_no) == (g.task_id, g.attempt_no)
        if not (g.live_and_bound and mine and sealed and body.base_generation + 1 == seat.generation):
            return False
        try:
            return await unseal(keys, g.key, sealed) == body.material
        except SealError:
            return False

    @app.post("/v1/seat/expired")
    async def seat_expired(request: Request) -> JSONResponse:
        grant = grant_of(request)
        body = await _parse(request, ExpiredBody)
        async with store.tx() as tx:
            g, seat, _ = await tx.attempt_seat(grant)
            if body is None:
                return await deny(tx, g, "expired", "bad_request", seat.generation)
            step = expire(g, seat, body.generation)
            if isinstance(step, str):
                return await deny(tx, g, "expired", step, seat.generation)
            await tx.apply(g.key, seat, step)
            await tx.audit(g.key, step.audit, task_id=g.task_id, attempt_no=g.attempt_no, generation=seat.generation)
        log.info("expired: seat=%s task=%s/%d generation=%d", _seat(g.key), g.task_id, g.attempt_no, seat.generation)
        return _ok({"generation": seat.generation, "state": step.seat.state.value})

    @app.post("/v1/deposit")
    async def deposit_key(request: Request) -> JSONResponse:
        """A pasted key, straight from the owner's browser. The ticket row names the seat and the owner."""
        if (body := await _parse(request, DepositBody)) is None:
            return _error("bad_request")
        async with store.tx() as tx:
            ticket = await tx.deposit_ticket(body.ticket)
            if ticket is None:
                log.info("deposit refused: unknown ticket")
                return _error("invalid_ticket")
            key = ticket.key
            if ticket.used or ticket.expired:
                # A log line, not an audit row: anyone holding a spent ticket could replay it into the owner's audit.
                code = "ticket_used" if ticket.used else "ticket_expired"
                log.info("deposit refused: seat=%s code=%s", _seat(key), code)
                return _error(code)
            seat, _ = await tx.lock_seat(key)

            async def refuse(code: str) -> JSONResponse:
                await tx.audit(key, "denied", actor=key.owner, generation=seat.generation,
                               detail={"op": "deposit", "code": code})
                log.info("deposit denied: seat=%s code=%s", _seat(key), code)
                return _error(code)

            if (refusal := refuse_deposit(key, Actor(key.owner), *await tx.deposit_gate(key, seat))) is not None:
                return await refuse(refusal.value)
            step = deposit(key.agent, seat)
            if isinstance(step, str):
                return await refuse(step)
            value = body.value.strip()
            material = {a.key: value for a in SUBSCRIPTIONS[key.agent].artifacts}
            if not value.startswith(SUBSCRIPTIONS[key.agent].paste_prefixes) or not material_ok(key.agent, material):
                return await refuse("bad_material")
            await tx.spend_ticket(body.ticket)
            await tx.apply(key, seat, step, await seal(keys, key, material), hint=value[-4:])
            await tx.audit(key, step.audit, actor=key.owner, generation=step.seat.generation)
        log.info("deposited: seat=%s generation=%d", _seat(key), step.seat.generation)
        return _ok({"agent": key.agent.value, "state": step.seat.state.value, "generation": step.seat.generation}, 201)

    return app


def _seat(key: SeatKey) -> str:
    return f"{key.tenant}/{key.owner}/{key.agent.value}"


# --------------------------------------------------------------------------- process entrypoint


async def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    pool = await create_pool(os.environ["DATABASE_URL"], min_size=1, max_size=10)
    app = build_broker_app(
        BrokerStore(pool), FileKeyProvider.from_path(os.environ["BROKER_KEK_FILE"]),
        Path(os.environ.get("GRANT_VERIFY_KEY_FILE", "/etc/grant/grant-verify.pem")).read_bytes(),
        tuple(o for o in os.environ.get("BROKER_CORS_ORIGINS", "").split(",") if o),
    )
    cert, key = os.environ.get("BROKER_TLS_CERT"), os.environ.get("BROKER_TLS_KEY")
    if not cert:
        log.warning("serving plain HTTP: BROKER_TLS_CERT is not set")
    server = uvicorn.Server(uvicorn.Config(app, host="0.0.0.0", port=int(os.environ.get("BROKER_PORT", "8083")),
                                           proxy_headers=False, access_log=False, ssl_certfile=cert, ssl_keyfile=key))
    try:
        await server.serve()
    finally:
        await pool.close()


if __name__ == "__main__":
    asyncio.run(main())
