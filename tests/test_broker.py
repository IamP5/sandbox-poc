"""credential-broker against a real database as aidlc_broker: sealing, the seat from the grant, the lease, the
generation fence, expiry, revoke, deposit tickets, and that no value leaks into logs, error bodies or the audit."""
from __future__ import annotations

import asyncio
import base64
import contextlib
import json
import logging
import os
import time
from contextlib import asynccontextmanager

import asyncpg
import httpx
import pytest

from aidlc.broker.app import build_broker_app
from aidlc.broker.sealing import FileKeyProvider, SealError, seal, unseal
from aidlc.broker.store import BrokerStore
from aidlc.contracts import SUBSCRIPTIONS, AgentKind, AgentSpec, AuthMode, Purpose, Storage
from aidlc.dispatch.domain import AttemptRef, Outcome, OutcomeKind, SeatKey, TaskSpec
from aidlc.dispatch.store import ApiStore, ReconcilerStore, create_pool, new_ulid
from aidlc.grant import AttemptGrant, new_keypair, sign

pytest_plugins = ["test_cp_pg"]

OWNER, MATE = "u-17", "u-42"
CODEX = SeatKey("acme", OWNER, AgentKind.CODEX)
KIRO = SeatKey("acme", OWNER, AgentKind.KIRO)
AUTH_V1 = '{"tokens": {"account_id": "acct-FAKE-owner", "refresh_token": "rt_FAKE_SECRET_v1"}}'
AUTH_V2 = '{"tokens": {"account_id": "acct-FAKE-owner", "refresh_token": "rt_FAKE_SECRET_v2"}}'
STRANGER = '{"tokens": {"account_id": "acct-FAKE-stranger", "refresh_token": "rt_FAKE_SECRET_v3"}}'
KIRO_KEY = "ksk_FAKE_SECRET_kiro_0001"
PRIVATE, PUBLIC = new_keypair()


def codex(auth: str) -> dict[str, str]:
    return {"file:.codex/auth.json": auth}


@pytest.fixture
async def broker_pool(clean):
    pool = await create_pool(clean["broker"], min_size=1, max_size=5)
    yield pool
    await pool.close()


@pytest.fixture
async def admin(clean):
    conn = await asyncpg.connect(clean["admin"])
    yield conn
    await conn.close()


@pytest.fixture
def api(api_pool) -> ApiStore:
    return ApiStore(api_pool)


@pytest.fixture
def rec(reconciler_pool) -> ReconcilerStore:
    return ReconcilerStore(reconciler_pool)


@pytest.fixture
def keys() -> FileKeyProvider:
    return FileKeyProvider(os.urandom(32))


@pytest.fixture
async def broker(broker_pool, keys):
    app = build_broker_app(BrokerStore(broker_pool), keys, PUBLIC)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://broker") as client:
        yield client


class Attempt:
    """A live, bound attempt of a subscription task, and its grant."""

    def __init__(self, task_id: str, owner: str, agent: AgentKind, purpose: Purpose, sandbox_id: str) -> None:
        self.ref = AttemptRef(task_id, 1)
        self.grant = AttemptGrant(task_id=task_id, attempt_no=1, sandbox_id=sandbox_id, tenant="acme", owner=owner,
                                  agent=agent, auth=AuthMode.SUBSCRIPTION, purpose=purpose, storage=Storage.SEALED,
                                  max_budget_usd=5, exp=int(time.time()) + 3600)

    def headers(self, **override) -> dict[str, str]:
        return {"Authorization": f"Bearer {sign(self.grant.model_copy(update=override), PRIVATE)}"}


async def attempt(api: ApiStore, rec: ReconcilerStore, *, owner: str = OWNER, agent: AgentKind = AgentKind.CODEX,
                  purpose: Purpose = Purpose.WORK) -> Attempt:
    work = purpose is Purpose.WORK
    spec = TaskSpec(key="k", owner=owner, purpose=purpose, repo={"name": "demo"} if work else None,
                    instruction="go" if work else None, interactive=True,
                    agent=AgentSpec(kind=agent, auth=AuthMode.SUBSCRIPTION))
    run_id, _ = await api.create_run("acme", new_ulid(), new_ulid(), {}, [spec])
    task_id = (await api.run("acme", run_id)).tasks[0].id
    sandbox_id = f"sb-{task_id[-6:]}"
    await rec.insert_attempt(AttemptRef(task_id, 1), None)
    assert await rec.bind(AttemptRef(task_id, 1), sandbox_id)
    return Attempt(task_id, owner, agent, purpose, sandbox_id)


async def ended(rec: ReconcilerStore, a: Attempt) -> None:
    await rec.finalize(a.ref, Outcome(kind=OutcomeKind.CLOSED))


async def enrolled(broker, api, rec, auth: str = AUTH_V1, owner: str = OWNER) -> None:
    """A Codex seat connected by an enrollment that then ended."""
    e = await attempt(api, rec, owner=owner, purpose=Purpose.ENROLL)
    base = (await broker.post("/v1/seat/checkout", headers=e.headers())).json()["generation"]
    r = await broker.post("/v1/seat/checkin", headers=e.headers(), json={"base_generation": base, "material": codex(auth)})
    assert r.status_code == 200, r.text
    await ended(rec, e)


async def audit(admin, owner: str = OWNER) -> list[tuple[str, dict]]:
    rows = await admin.fetch("SELECT action, detail FROM credential_audit WHERE owner = $1 ORDER BY id", owner)
    return [(r["action"], json.loads(r["detail"])) for r in rows]


async def seat_row(admin, key: SeatKey = CODEX):
    return await admin.fetchrow("SELECT * FROM seat_credential WHERE tenant_id = $1 AND owner = $2 AND agent = $3",
                                key.tenant, key.owner, key.agent.value)


# --------------------------------------------------------------------------- sealing


async def test_a_sealed_row_opens_only_for_its_own_seat_and_untampered(keys):
    sealed = await seal(keys, CODEX, codex(AUTH_V1))
    assert await unseal(keys, CODEX, sealed) == codex(AUTH_V1)
    for other in (SeatKey("acme", MATE, AgentKind.CODEX), SeatKey("globex", OWNER, AgentKind.CODEX),
                  SeatKey("acme", OWNER, AgentKind.STUB)):
        with pytest.raises(SealError):
            await unseal(keys, other, sealed)
    flipped = bytes([sealed.ciphertext[0] ^ 1]) + sealed.ciphertext[1:]
    for tampered in (sealed.__class__(sealed.kek_id, sealed.wrapped_dek, sealed.nonce, flipped),
                     sealed.__class__(sealed.kek_id, sealed.wrapped_dek[:-1] + b"\0", sealed.nonce, sealed.ciphertext)):
        with pytest.raises(SealError):
            await unseal(keys, CODEX, tampered)
    with pytest.raises(SealError):
        await unseal(FileKeyProvider(os.urandom(32)), CODEX, sealed)
    assert AUTH_V1.encode() not in sealed.ciphertext


async def test_every_write_uses_a_fresh_data_key(keys):
    a, b = await seal(keys, CODEX, codex(AUTH_V1)), await seal(keys, CODEX, codex(AUTH_V1))
    assert a.wrapped_dek != b.wrapped_dek and a.ciphertext != b.ciphertext


async def test_a_row_copied_into_another_seat_does_not_decrypt(broker, api, rec, admin):
    await enrolled(broker, api, rec)
    await admin.execute(
        """INSERT INTO seat_credential (tenant_id, owner, agent, state, generation, kek_id, wrapped_dek, nonce, sealed)
           SELECT tenant_id, $1, agent, state, generation, kek_id, wrapped_dek, nonce, sealed FROM seat_credential
           WHERE owner = $2""", MATE, OWNER)
    thief = await attempt(api, rec, owner=MATE)
    r = await broker.post("/v1/seat/checkout", headers=thief.headers())
    assert (r.status_code, r.json()) == (500, {"error": "unseal_failed"})
    assert ("denied", {"op": "checkout", "code": "unseal_failed"}) in await audit(admin, MATE)


# --------------------------------------------------------------------------- the seat comes from the grant


async def test_enroll_check_in_then_work_check_out(broker, api, rec, admin):
    e = await attempt(api, rec, purpose=Purpose.ENROLL)
    r = await broker.post("/v1/seat/checkout", headers=e.headers())
    assert r.json() == {"generation": 0, "state": "not_connected", "material": None}
    r = await broker.post("/v1/seat/checkin", headers=e.headers(), json={"base_generation": 0, "material": codex(AUTH_V1)})
    assert r.json() == {"generation": 1}
    await ended(rec, e)
    w = await attempt(api, rec)
    r = await broker.post("/v1/seat/checkout", headers=w.headers())
    assert r.json() == {"generation": 1, "state": "connected", "material": codex(AUTH_V1)}
    assert [a for a, _ in await audit(admin)] == ["checked_out", "enrolled", "checked_out"]
    row = await seat_row(admin)
    assert row["last_used_at"] is not None and row["hint"] is None


async def test_the_seat_always_comes_from_the_grant(broker, api, rec, admin):
    await enrolled(broker, api, rec, AUTH_V1, owner=OWNER)
    await enrolled(broker, api, rec, AUTH_V2, owner=MATE)
    mine = await attempt(api, rec)
    r = await broker.post("/v1/seat/checkout", headers=mine.headers(),
                          json={"tenant": "acme", "owner": MATE, "agent": "codex"})
    assert r.json()["material"] == codex(AUTH_V1), "a body cannot name another seat"
    r = await broker.post("/v1/seat/checkin", headers=mine.headers(),
                          json={"base_generation": 1, "material": codex(AUTH_V2), "owner": MATE})
    assert (r.status_code, r.json()) == (422, {"error": "bad_request"})
    # A grant that names another owner than its task (it cannot be minted, but the broker checks the row anyway).
    r = await broker.post("/v1/seat/checkout", headers=mine.headers(owner=MATE))
    assert (r.status_code, r.json()) == (410, {"error": "attempt_not_live"})
    # The same attempt from another sandbox is not bound.
    r = await broker.post("/v1/seat/checkout", headers=mine.headers(sandbox_id="sb-elsewhere"))
    assert r.status_code == 410
    mate_seat = await seat_row(admin, SeatKey("acme", MATE, AgentKind.CODEX))
    assert mate_seat["generation"] == 1, "nothing was written to the teammate's seat"


# --------------------------------------------------------------------------- the lease and the generation fence


async def test_a_rotating_seat_has_one_holder_until_its_attempt_ends(broker, api, rec, admin):
    await enrolled(broker, api, rec)
    a, b = await attempt(api, rec), await attempt(api, rec)
    assert (await broker.post("/v1/seat/checkout", headers=a.headers())).status_code == 200
    r = await broker.post("/v1/seat/checkout", headers=b.headers())
    assert (r.status_code, r.json()) == (409, {"error": "seat_busy"})
    r = await broker.post("/v1/seat/checkin", headers=b.headers(), json={"base_generation": 1, "material": codex(AUTH_V2)})
    assert (r.status_code, r.json()) == (409, {"error": "not_holder"})
    await ended(rec, a)
    r = await broker.post("/v1/seat/checkout", headers=b.headers())
    assert r.status_code == 200 and r.json()["material"] == codex(AUTH_V1)
    lease = await admin.fetchrow("SELECT task_id FROM seat_lease")
    assert lease["task_id"] == b.ref.task_id
    assert ("denied", {"op": "checkout", "code": "seat_busy"}) in await audit(admin)


async def test_a_zombie_check_in_fails_the_generation_cas(broker, api, rec, admin):
    await enrolled(broker, api, rec)
    a = await attempt(api, rec)
    await broker.post("/v1/seat/checkout", headers=a.headers())
    r = await broker.post("/v1/seat/checkin", headers=a.headers(), json={"base_generation": 1, "material": codex(AUTH_V2)})
    assert r.json() == {"generation": 2}
    r = await broker.post("/v1/seat/checkin", headers=a.headers(),
                          json={"base_generation": 1, "material": codex(AUTH_V1.replace("v1", "old"))})
    assert (r.status_code, r.json()) == (409, {"error": "stale_generation"})
    assert (await audit(admin))[-1] == ("stale_checkin", {"op": "checkin", "code": "stale_generation"})
    # A runner retrying the check-in whose response it lost gets the generation it produced, not a refusal.
    r = await broker.post("/v1/seat/checkin", headers=a.headers(), json={"base_generation": 1, "material": codex(AUTH_V2)})
    assert r.json() == {"generation": 2}
    await ended(rec, a)
    r = await broker.post("/v1/seat/checkin", headers=a.headers(), json={"base_generation": 2, "material": codex(AUTH_V1)})
    assert (r.status_code, r.json()) == (410, {"error": "attempt_not_live"})
    w = await attempt(api, rec)
    assert (await broker.post("/v1/seat/checkout", headers=w.headers())).json()["material"] == codex(AUTH_V2)


class SlowKeys(FileKeyProvider):
    """Sealing sits between the decision and the write, so a slow wrap makes two check-ins overlap there."""

    async def wrap(self, dek: bytes, context: bytes) -> tuple[str, bytes]:
        await asyncio.sleep(0.2)
        return await super().wrap(dek, context)


async def test_the_first_check_in_of_an_empty_seat_takes_the_lease_and_a_concurrent_one_loses(broker_pool, api, rec, admin):
    one, two = await attempt(api, rec, purpose=Purpose.ENROLL), await attempt(api, rec, purpose=Purpose.ENROLL)
    app = build_broker_app(BrokerStore(broker_pool), SlowKeys(os.urandom(32)), PUBLIC)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://broker") as broker:
        results = await asyncio.gather(*(
            broker.post("/v1/seat/checkin", headers=x.headers(), json={"base_generation": 0, "material": codex(auth)})
            for x, auth in ((one, AUTH_V1), (two, AUTH_V2))))
    codes = sorted(r.status_code for r in results)
    assert codes == [200, 409], [r.text for r in results]
    winner = (one, two)[[r.status_code for r in results].index(200)]
    assert (await admin.fetchrow("SELECT task_id FROM seat_lease"))["task_id"] == winner.ref.task_id
    assert (await seat_row(admin))["generation"] == 1
    actions = [a for a, _ in await audit(admin)]
    assert actions.count("enrolled") == 1


async def test_expiring_an_old_generation_does_not_expire_a_newer_sign_in(broker, api, rec, admin):
    await enrolled(broker, api, rec)
    a = await attempt(api, rec)
    await broker.post("/v1/seat/checkout", headers=a.headers())
    await broker.post("/v1/seat/checkin", headers=a.headers(), json={"base_generation": 1, "material": codex(AUTH_V2)})
    r = await broker.post("/v1/seat/expired", headers=a.headers(), json={"generation": 1})
    assert (r.status_code, r.json()) == (409, {"error": "stale_generation"})
    assert (await seat_row(admin))["state"] == "connected"
    r = await broker.post("/v1/seat/expired", headers=a.headers(), json={"generation": 2})
    assert r.json() == {"generation": 2, "state": "expired"}
    row = await seat_row(admin)
    assert row["state"] == "expired" and row["sealed"] is not None, "expired keeps the blob"
    await ended(rec, a)
    w = await attempt(api, rec)
    r = await broker.post("/v1/seat/checkout", headers=w.headers())
    assert (r.status_code, r.json()) == (409, {"error": "seat_expired"})


async def test_the_holder_signing_in_again_after_expiry_reconnects(broker, api, rec, admin):
    await enrolled(broker, api, rec)
    a = await attempt(api, rec)
    await broker.post("/v1/seat/checkout", headers=a.headers())
    await broker.post("/v1/seat/expired", headers=a.headers(), json={"generation": 1})
    r = await broker.post("/v1/seat/checkin", headers=a.headers(), json={"base_generation": 1, "material": codex(AUTH_V2)})
    assert r.json() == {"generation": 2}
    assert (await seat_row(admin))["state"] == "connected"


def jwt(claims: dict) -> str:
    """An unsigned JWT: the broker reads claims, it never verifies them."""
    def b64(obj: dict) -> str:
        return base64.urlsafe_b64encode(json.dumps(obj).encode()).decode().rstrip("=")
    return f"{b64({'alg': 'none'})}.{b64(claims)}.sig"


def id_only(sub: str, refresh: str) -> str:
    return json.dumps({"tokens": {"id_token": jwt({"sub": sub}), "refresh_token": refresh}})


@pytest.mark.parametrize(("signed_in", "swapped"), [
    (AUTH_V1, STRANGER),
    (id_only("user-FAKE-owner", "rt_FAKE_SECRET_v1"), id_only("user-FAKE-stranger", "rt_FAKE_SECRET_v2")),
    (AUTH_V1, json.dumps({"tokens": {"account_id": "acct-FAKE-owner", "access_token": jwt({"sub": "user-FAKE-stranger"}),
                                     "refresh_token": "rt_FAKE_SECRET_v2"}})),
], ids=["account_id", "id_token_sub", "forged_account_id"])
async def test_a_work_check_in_that_swaps_the_account_is_refused(broker, api, rec, admin, signed_in, swapped):
    await enrolled(broker, api, rec, signed_in)
    a = await attempt(api, rec)
    await broker.post("/v1/seat/checkout", headers=a.headers())
    r = await broker.post("/v1/seat/checkin", headers=a.headers(), json={"base_generation": 1, "material": codex(swapped)})
    assert (r.status_code, r.json()) == (409, {"error": "identity_changed"})
    assert (await audit(admin))[-1] == ("denied", {"op": "checkin", "code": "identity_changed"})
    await ended(rec, a)
    w = await attempt(api, rec)
    assert (await broker.post("/v1/seat/checkout", headers=w.headers())).json()["material"] == codex(signed_in)


async def test_a_rotation_keeps_the_account_and_an_enrollment_may_change_it(broker, api, rec, admin):
    await enrolled(broker, api, rec)
    a = await attempt(api, rec)
    await broker.post("/v1/seat/checkout", headers=a.headers())
    r = await broker.post("/v1/seat/checkin", headers=a.headers(), json={"base_generation": 1, "material": codex(AUTH_V2)})
    assert r.json() == {"generation": 2}
    await ended(rec, a)
    await enrolled(broker, api, rec, STRANGER)
    assert (await seat_row(admin))["generation"] == 3, "the owner at an enrollment terminal may sign in as anyone"


async def test_a_sign_in_that_names_no_account_is_not_stored(broker, api, rec, admin):
    e = await attempt(api, rec, purpose=Purpose.ENROLL)
    r = await broker.post("/v1/seat/checkin", headers=e.headers(),
                          json={"base_generation": 0, "material": codex('{"tokens": {"refresh_token": "rt_FAKE_SECRET"}}')})
    assert (r.status_code, r.json()) == (422, {"error": "bad_material"})
    assert await seat_row(admin) is None


async def test_checkout_after_revoke_is_409_and_a_new_enrollment_reconnects(broker, api, rec, admin):
    await enrolled(broker, api, rec)
    holder = await attempt(api, rec)
    await broker.post("/v1/seat/checkout", headers=holder.headers())
    assert (await api.revoke_seat(CODEX, OWNER)).shredded
    r = await broker.post("/v1/seat/checkin", headers=holder.headers(), json={"base_generation": 1, "material": codex(AUTH_V2)})
    assert (r.status_code, r.json()) == (410, {"error": "attempt_not_live"}), "revoke hard-cancelled the holder"
    await ended(rec, holder)
    w = await attempt(api, rec)
    r = await broker.post("/v1/seat/checkout", headers=w.headers())
    assert (r.status_code, r.json()) == (409, {"error": "seat_revoked"})
    r = await broker.post("/v1/seat/checkin", headers=w.headers(), json={"base_generation": 2, "material": codex(AUTH_V2)})
    assert (r.status_code, r.json()) == (409, {"error": "seat_revoked"}), "work never writes a revoked seat back"
    await ended(rec, w)
    await enrolled(broker, api, rec, AUTH_V2)
    row = await seat_row(admin)
    assert (row["state"], row["generation"]) == ("connected", 3)


class PausedStore(BrokerStore):
    """A revoke lands right after the broker read the attempt's liveness: the read waits for it, up to a moment."""

    def __init__(self, pool, read: asyncio.Event, revoked: asyncio.Event) -> None:
        super().__init__(pool)
        self.read, self.revoked = read, revoked

    @asynccontextmanager
    async def tx(self):
        async with super().tx() as tx:
            real = tx.facts

            async def facts(grant):
                got = await real(grant)
                self.read.set()
                with contextlib.suppress(TimeoutError):
                    await asyncio.wait_for(self.revoked.wait(), 0.5)
                return got

            tx.facts = facts
            yield tx


async def test_a_revoke_wins_over_an_enrollment_check_in_that_read_its_attempt_first(broker_pool, keys, api, rec, admin):
    e = await attempt(api, rec, purpose=Purpose.ENROLL)
    read, revoked = asyncio.Event(), asyncio.Event()

    async def revoke() -> None:
        await read.wait()
        await api.revoke_seat(CODEX, OWNER)
        revoked.set()

    app = build_broker_app(PausedStore(broker_pool, read, revoked), keys, PUBLIC)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://broker") as client:
        await asyncio.gather(
            client.post("/v1/seat/checkin", headers=e.headers(), json={"base_generation": 0, "material": codex(AUTH_V1)}),
            revoke())
    row = await seat_row(admin)
    assert row is None or (row["state"], row["sealed"]) == ("revoked", None), "nothing connected outlives the revoke"


# --------------------------------------------------------------------------- deposit


async def kiro_ticket(api: ApiStore, owner: str = OWNER) -> str:
    seat = SeatKey("acme", owner, AgentKind.KIRO)
    await api.set_tenant_subscription("acme", AgentKind.KIRO, True, False, None)
    await api.consent(seat, SUBSCRIPTIONS[AgentKind.KIRO].disclosure_version)
    return await api.create_deposit_ticket(seat)


async def test_a_deposit_seals_the_key_for_the_tickets_seat(broker, api, rec, admin):
    ticket = await kiro_ticket(api)
    r = await broker.post("/v1/deposit", json={"ticket": ticket, "value": f"  {KIRO_KEY}\n"})
    assert (r.status_code, r.json()) == (201, {"agent": "kiro", "state": "connected", "generation": 1})
    row = await seat_row(admin, KIRO)
    assert row["hint"] == KIRO_KEY[-4:] and row["connected_at"] is not None
    assert await admin.fetchval("SELECT actor FROM credential_audit WHERE action = 'deposited'") == OWNER
    w = await attempt(api, rec, agent=AgentKind.KIRO)
    r = await broker.post("/v1/seat/checkout", headers=w.headers())
    assert r.json()["material"] == {"env:KIRO_API_KEY": KIRO_KEY}


async def test_a_deposit_ticket_is_single_use_and_expires(broker, api, admin):
    ticket = await kiro_ticket(api)
    assert (await broker.post("/v1/deposit", json={"ticket": ticket, "value": KIRO_KEY})).status_code == 201
    for _ in range(3):
        r = await broker.post("/v1/deposit", json={"ticket": ticket, "value": KIRO_KEY})
        assert (r.status_code, r.json()) == (410, {"error": "ticket_used"})
    stale = await kiro_ticket(api)
    await admin.execute("UPDATE deposit_ticket SET expires_at = now() - interval '1 second' WHERE used_at IS NULL")
    r = await broker.post("/v1/deposit", json={"ticket": stale, "value": KIRO_KEY})
    assert (r.status_code, r.json()) == (410, {"error": "ticket_expired"})
    r = await broker.post("/v1/deposit", json={"ticket": "never-minted", "value": KIRO_KEY})
    assert (r.status_code, r.json()) == (401, {"error": "invalid_ticket"})
    assert (await seat_row(admin, KIRO))["generation"] == 1
    assert await audit(admin) == [("deposited", {})], "a spent or expired ticket, which anyone may replay, writes no audit"


async def test_a_deposit_is_checked_at_the_boundary_and_against_the_switch_and_consent(broker, api, admin):
    ticket = await kiro_ticket(api)
    r = await broker.post("/v1/deposit", json={"ticket": ticket, "value": "gho_FAKE_SECRET_wrong_kind"})
    assert (r.status_code, r.json()) == (422, {"error": "bad_material"})
    r = await broker.post("/v1/deposit", json={"ticket": ticket, "value": KIRO_KEY, "owner": MATE})
    assert (r.status_code, r.json()) == (422, {"error": "bad_request"})
    await api.set_tenant_subscription("acme", AgentKind.KIRO, False, False, None)
    r = await broker.post("/v1/deposit", json={"ticket": ticket, "value": KIRO_KEY})
    assert (r.status_code, r.json()) == (403, {"error": "subscription_disabled"})
    await api.set_tenant_subscription("acme", AgentKind.KIRO, True, False, None)
    assert (await broker.post("/v1/deposit", json={"ticket": ticket, "value": KIRO_KEY})).status_code == 201, \
        "a refused paste does not spend the ticket"
    await api.set_tenant_subscription("acme", AgentKind.CODEX, True, False, None)
    await api.consent(CODEX, SUBSCRIPTIONS[AgentKind.CODEX].disclosure_version)
    await admin.execute("""INSERT INTO deposit_ticket (ticket_sha256, tenant_id, owner, agent, expires_at)
                           VALUES (encode(sha256('codex-ticket'), 'hex'), 'acme', $1, 'codex', now() + interval '1 minute')""",
                        OWNER)
    r = await broker.post("/v1/deposit", json={"ticket": "codex-ticket", "value": AUTH_V1})
    assert (r.status_code, r.json()) == (422, {"error": "not_pasted"}), "an enrolled vendor is never pasted"


# --------------------------------------------------------------------------- grants the broker never serves


class NoDatabase:
    def tx(self):
        raise AssertionError("touched the database")


@pytest.mark.parametrize(("override", "status", "code"), [
    ({"agent": AgentKind.CLAUDE_CODE, "storage": Storage.SEALED}, 403, "not_stored"),
    ({"agent": AgentKind.STUB, "storage": Storage.NONE}, 403, "not_stored"),  # the stub's in-session mode
    ({"storage": None}, 403, "not_stored"),
    ({"auth": AuthMode.GATEWAY}, 403, "not_subscription"),
    ({"exp": 1}, 401, "invalid_grant"),
])
async def test_grants_for_unstored_credentials_are_refused_before_the_database(override, status, code, keys):
    app = build_broker_app(NoDatabase(), keys, PUBLIC)  # type: ignore[arg-type]
    g = Attempt("t1", OWNER, AgentKind.CODEX, Purpose.WORK, "sb-1")
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://broker") as client:
        for path in ("/v1/seat/checkout", "/v1/seat/checkin", "/v1/seat/expired"):
            r = await client.post(path, headers=g.headers(**override), json={})
            assert (r.status_code, r.json()) == (status, {"error": code})
        r = await client.post("/v1/seat/checkout", headers={"Authorization": "Bearer forged.token"})
        assert (r.status_code, r.json()) == (401, {"error": "invalid_grant"})


# --------------------------------------------------------------------------- nothing leaks


async def test_no_value_reaches_a_log_an_error_body_or_the_audit(broker, api, rec, admin, caplog):
    caplog.set_level(logging.DEBUG)
    secrets_ = (AUTH_V1, AUTH_V2, "rt_FAKE_SECRET", KIRO_KEY, "FAKE_SECRET")
    bodies: list[str] = []

    async def post(path: str, headers: dict | None = None, **kw) -> httpx.Response:
        r = await broker.post(path, headers=headers or {}, **kw)
        if path != "/v1/seat/checkout" or r.status_code != 200:
            bodies.append(r.text)
        return r

    e = await attempt(api, rec, purpose=Purpose.ENROLL)
    await post("/v1/seat/checkin", e.headers(), json={"base_generation": 0, "material": codex(AUTH_V1)})
    await post("/v1/seat/checkin", e.headers(), json={"base_generation": 0, "material": codex(AUTH_V2)})  # stale
    await post("/v1/seat/checkin", e.headers(), json={"base_generation": 1, "material": {"env:X": AUTH_V2}})
    await post("/v1/seat/checkin", e.headers(), json={"base_generation": "x", "material": codex(AUTH_V2)})
    await post("/v1/seat/checkin", e.headers(), content=f'{{"material": "{AUTH_V2}"'.encode())
    await ended(rec, e)
    w = await attempt(api, rec)
    assert (await post("/v1/seat/checkout", w.headers())).json()["material"] == codex(AUTH_V1)
    await post("/v1/seat/checkin", w.headers(), json={"base_generation": 1, "material": codex(AUTH_V2)})
    await post("/v1/seat/expired", w.headers(), json={"generation": 2})
    ticket = await kiro_ticket(api)
    await post("/v1/deposit", json={"ticket": ticket, "value": KIRO_KEY[::-1] + "_FAKE_SECRET"})
    await post("/v1/deposit", json={"ticket": ticket, "value": KIRO_KEY, "extra": KIRO_KEY})
    await post("/v1/deposit", json={"ticket": ticket, "value": KIRO_KEY})
    await post("/v1/deposit", json={"ticket": ticket, "value": KIRO_KEY})  # reused

    dump = []
    for table in ("credential_audit", "deposit_ticket", "seat_lease", "seat_credential"):
        dump += [repr(dict(r)) for r in await admin.fetch(f"SELECT * FROM {table}")]
    sealed = b"".join(r["sealed"] for r in await admin.fetch("SELECT sealed FROM seat_credential WHERE sealed IS NOT NULL"))
    logs = caplog.text + "".join(str(r.args) for r in caplog.records)
    assert bodies and caplog.records and dump
    for secret in secrets_:
        assert secret not in logs, f"{secret!r} in a log line"
        assert not any(secret in b for b in bodies), f"{secret!r} in a response body"
        assert not any(secret in d for d in dump), f"{secret!r} in a database row"
        assert secret.encode() not in sealed
