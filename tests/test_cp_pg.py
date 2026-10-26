"""Shared Postgres fixtures: a fresh database per session with db/schema.sql loaded and role logins."""
from __future__ import annotations

import asyncio
import hashlib
import os
from pathlib import Path

import asyncpg
import pytest

from aidlc.dispatch.store import create_pool

ADMIN_DSN = os.environ.get("AIDLC_TEST_PG", "postgresql://postgres:pw@localhost:55432/postgres")
SCHEMA = Path(__file__).resolve().parents[1] / "db/schema.sql"
TOKENS = {"acme": "acme-token", "globex": "globex-token"}

# The session socket's tickets, pending in db/schema.sql: attach_ticket does not fit, because only aidlc_attach may
# read and redeem it. Delete this once db/schema.sql carries the table.
LIVE_TICKET_DDL = """
CREATE TABLE live_ticket (                 -- api INSERT, api UPDATE used_at. Single use, 60 s, hash only
  ticket_sha256 text PRIMARY KEY,
  task_id       text NOT NULL REFERENCES task,
  tenant_id     text NOT NULL,
  actor         text NOT NULL,
  expires_at    timestamptz NOT NULL,
  used_at       timestamptz
);
GRANT SELECT, INSERT, UPDATE (used_at) ON live_ticket TO aidlc_api;
"""


def token_header(tenant: str = "acme") -> dict[str, str]:
    return {"Authorization": f"Bearer {TOKENS[tenant]}"}


async def _setup(name: str) -> None:
    admin = await asyncpg.connect(ADMIN_DSN)
    try:
        await admin.execute(f'DROP DATABASE IF EXISTS "{name}"')
        await admin.execute(f'CREATE DATABASE "{name}"')
    finally:
        await admin.close()
    db = await asyncpg.connect(ADMIN_DSN.rsplit("/", 1)[0] + f"/{name}")
    try:
        await db.execute(SCHEMA.read_text())
        await db.execute(LIVE_TICKET_DDL)
        for role in ("aidlc_api", "aidlc_reconciler", "aidlc_keda", "aidlc_attach", "aidlc_broker"):
            await db.execute(f"ALTER ROLE {role} PASSWORD 'pw'")
        await db.executemany(
            """INSERT INTO tenant (id, token_sha256, max_concurrent, max_timeout_s, allow_vendor_keys, terminal_control)
               VALUES ($1, $2, 2, 14400, $3, $3)""",
            [(t, hashlib.sha256(tok.encode()).hexdigest(), t == "acme") for t, tok in TOKENS.items()],
        )
    finally:
        await db.close()


@pytest.fixture(scope="session")
def database() -> dict[str, str]:
    name = f"aidlc_test_{os.getpid()}"
    try:
        asyncio.run(_setup(name))
    except (OSError, asyncpg.PostgresError) as exc:
        pytest.skip(f"no test Postgres at {ADMIN_DSN}: {exc}")
    base = ADMIN_DSN.split("://", 1)[1].split("@", 1)[1].rsplit("/", 1)[0]
    return {
        "admin": ADMIN_DSN.rsplit("/", 1)[0] + f"/{name}",
        "api": f"postgresql://aidlc_api:pw@{base}/{name}",
        "reconciler": f"postgresql://aidlc_reconciler:pw@{base}/{name}",
        "keda": f"postgresql://aidlc_keda:pw@{base}/{name}",
        "attach": f"postgresql://aidlc_attach:pw@{base}/{name}",
        "broker": f"postgresql://aidlc_broker:pw@{base}/{name}",
    }


@pytest.fixture
async def clean(database):
    conn = await asyncpg.connect(database["admin"])
    try:
        await conn.execute(
            """TRUNCATE run, task, attempt, attempt_report, turn, turn_run, event, attach_ticket, terminal,
                        terminal_lease, terminal_audit, tenant_subscription, seat_consent, seat_credential, seat_lease,
                        credential_audit, deposit_ticket RESTART IDENTITY CASCADE"""
        )
    finally:
        await conn.close()
    return database


@pytest.fixture
async def api_pool(clean):
    pool = await create_pool(clean["api"], min_size=1, max_size=5)
    yield pool
    await pool.close()


@pytest.fixture
async def reconciler_pool(clean):
    pool = await create_pool(clean["reconciler"], min_size=1, max_size=5)
    yield pool
    await pool.close()


@pytest.fixture
async def attach_pool(clean):
    pool = await create_pool(clean["attach"], min_size=1, max_size=5)
    yield pool
    await pool.close()
