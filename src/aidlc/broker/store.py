"""credential-broker's Postgres access, as aidlc_broker. The only SQL that reads a sealed credential.

Every call is one transaction that first takes the seat lock (an advisory lock on the seat, then the row), so
check-out, check-in, expiry and deposit on one seat run one at a time even before the seat has a row. Rules come
from aidlc.seats; this module only loads a Seat and writes the Step it is given.
"""
from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass

import asyncpg

from aidlc.broker.sealing import Sealed
from aidlc.contracts import SUBSCRIPTIONS, AgentKind, AuthMode
from aidlc.dispatch.domain import SeatKey
from aidlc.dispatch.store import take_seat_lock, ticket_sha256
from aidlc.grant import AttemptGrant
from aidlc.seats import GrantFacts, Holder, Seat, SeatState, SeatStatus, Step, TenantSubscription


class LostWrite(Exception):
    """A write found the seat changed under the lock. Cannot happen while every writer takes the lock."""


@dataclass(frozen=True)
class DepositTicket:
    key: SeatKey
    used: bool
    expired: bool


class Tx:
    def __init__(self, conn: asyncpg.Connection) -> None:
        self.conn = conn

    async def facts(self, grant: AttemptGrant) -> GrantFacts:
        """The grant names the seat. Live and bound = the attempt has no outcome, its task is neither cancelled nor
        terminal, the attempt is bound to the grant's sandbox, and the task row agrees with the grant's seat."""
        row = await self.conn.fetchrow(
            """SELECT a.sandbox_id, a.outcome IS NULL AS live, t.tenant_id, t.owner, t.agent, t.auth,
                      t.cancel_requested_at IS NULL AND t.terminal_at IS NULL AS open
               FROM attempt a JOIN task t ON t.id = a.task_id WHERE a.task_id = $1 AND a.attempt_no = $2""",
            grant.task_id, grant.attempt_no,
        )
        live = bool(
            row and row["live"] and row["open"] and row["sandbox_id"] == grant.sandbox_id
            and (row["tenant_id"], row["owner"], row["agent"], row["auth"])
            == (grant.tenant, grant.owner, grant.agent.value, AuthMode.SUBSCRIPTION.value)
        )
        return GrantFacts(key=SeatKey(grant.tenant, grant.owner, grant.agent), task_id=grant.task_id,
                          attempt_no=grant.attempt_no, purpose=grant.purpose, live_and_bound=live)

    async def attempt_seat(self, grant: AttemptGrant) -> tuple[GrantFacts, Seat, Sealed | None]:
        """The grant's seat locked, then its attempt read under that lock. A revoke takes the same lock before it
        cancels the attempt, so no call that reads the attempt live writes after the revoke."""
        seat, sealed = await self.lock_seat(SeatKey(grant.tenant, grant.owner, grant.agent))
        return await self.facts(grant), seat, sealed

    async def lock_seat(self, key: SeatKey) -> tuple[Seat, Sealed | None]:
        await take_seat_lock(self.conn, key)
        row = await self.conn.fetchrow(
            """SELECT state, generation, kek_id, wrapped_dek, nonce, sealed FROM seat_credential
               WHERE tenant_id = $1 AND owner = $2 AND agent = $3 FOR UPDATE""",
            key.tenant, key.owner, key.agent.value,
        )
        lease = await self.conn.fetchrow(
            """SELECT l.task_id, l.attempt_no, a.outcome IS NULL AS live
               FROM seat_lease l JOIN attempt a USING (task_id, attempt_no)
               WHERE l.tenant_id = $1 AND l.owner = $2 AND l.agent = $3""",
            key.tenant, key.owner, key.agent.value,
        )
        holder = Holder(lease["task_id"], lease["attempt_no"], lease["live"]) if lease else None
        if row is None:
            return Seat(holder=holder), None
        sealed = Sealed(row["kek_id"], row["wrapped_dek"], row["nonce"], row["sealed"]) if row["sealed"] else None
        return Seat(SeatState(row["state"]), row["generation"], holder), sealed

    async def apply(self, key: SeatKey, before: Seat, step: Step, sealed: Sealed | None = None,
                    hint: str | None = None) -> None:
        """Write `step` over `before`, compare-and-set on before.generation. A wrote step carries its `sealed` blob."""
        after, seat = step.seat, (key.tenant, key.owner, key.agent.value)
        if step.wrote:
            assert sealed is not None
            blob = (sealed.kek_id, sealed.wrapped_dek, sealed.nonce, sealed.ciphertext)
            if before.state is SeatState.NOT_CONNECTED:
                done = await self.conn.fetchval(
                    """INSERT INTO seat_credential (tenant_id, owner, agent, state, generation, kek_id, wrapped_dek,
                                                    nonce, sealed, hint, connected_at)
                       VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, now()) ON CONFLICT DO NOTHING RETURNING 1""",
                    *seat, after.state.value, after.generation, *blob, hint,
                )
            else:
                done = await self.conn.fetchval(
                    """UPDATE seat_credential SET state = $4, generation = $5, kek_id = $6, wrapped_dek = $7, nonce = $8,
                         sealed = $9, hint = $10, connected_at = CASE WHEN state = 'connected' THEN connected_at ELSE now() END
                       WHERE tenant_id = $1 AND owner = $2 AND agent = $3 AND generation = $11 RETURNING 1""",
                    *seat, after.state.value, after.generation, *blob, hint, before.generation,
                )
            if done is None:
                raise LostWrite
        elif after.state is not before.state:
            if await self.conn.fetchval(
                """UPDATE seat_credential SET state = $4
                   WHERE tenant_id = $1 AND owner = $2 AND agent = $3 AND generation = $5 RETURNING 1""",
                *seat, after.state.value, before.generation,
            ) is None:
                raise LostWrite
        if after.holder and (before.holder is None or (before.holder.task_id, before.holder.attempt_no)
                             != (after.holder.task_id, after.holder.attempt_no)):
            await self.conn.execute(
                """INSERT INTO seat_lease (tenant_id, owner, agent, task_id, attempt_no) VALUES ($1, $2, $3, $4, $5)
                   ON CONFLICT (tenant_id, owner, agent)
                   DO UPDATE SET task_id = EXCLUDED.task_id, attempt_no = EXCLUDED.attempt_no, taken_at = now()""",
                *seat, after.holder.task_id, after.holder.attempt_no,
            )

    async def touch(self, key: SeatKey) -> None:
        await self.conn.execute(
            "UPDATE seat_credential SET last_used_at = now() WHERE tenant_id = $1 AND owner = $2 AND agent = $3",
            key.tenant, key.owner, key.agent.value,
        )

    async def audit(self, key: SeatKey, action: str, *, task_id: str | None = None, attempt_no: int | None = None,
                    actor: str | None = None, generation: int | None = None, detail: dict | None = None) -> None:
        """Append-only. `detail` holds codes and sizes, never material."""
        await self.conn.execute(
            """INSERT INTO credential_audit (tenant_id, owner, agent, action, task_id, attempt_no, actor, generation, detail)
               VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)""",
            key.tenant, key.owner, key.agent.value, action, task_id, attempt_no, actor, generation, detail or {},
        )

    async def deposit_ticket(self, ticket: str) -> DepositTicket | None:
        """The ticket row, locked. None = no such ticket."""
        row = await self.conn.fetchrow(
            """SELECT tenant_id, owner, agent, used_at IS NOT NULL AS used, expires_at <= now() AS expired
               FROM deposit_ticket WHERE ticket_sha256 = $1 FOR UPDATE""",
            ticket_sha256(ticket),
        )
        if row is None:
            return None
        return DepositTicket(SeatKey(row["tenant_id"], row["owner"], AgentKind(row["agent"])), row["used"], row["expired"])

    async def spend_ticket(self, ticket: str) -> None:
        await self.conn.execute("UPDATE deposit_ticket SET used_at = now() WHERE ticket_sha256 = $1", ticket_sha256(ticket))

    async def deposit_gate(self, key: SeatKey, seat: Seat) -> tuple[TenantSubscription | None, SeatStatus]:
        """The switch and consent as they are now, for refuse_deposit: the ticket was minted up to 5 minutes ago."""
        row = await self.conn.fetchrow(
            """SELECT enabled, allow_batch, attested_by, attested_at FROM tenant_subscription
               WHERE tenant_id = $1 AND agent = $2""",
            key.tenant, key.agent.value,
        )
        current = SUBSCRIPTIONS[key.agent].disclosure_version
        consented = await self.conn.fetchval(
            """SELECT true FROM seat_consent
               WHERE tenant_id = $1 AND owner = $2 AND agent = $3 AND disclosure_version = $4""",
            key.tenant, key.owner, key.agent.value, current,
        )
        switch = TenantSubscription(key.tenant, key.agent, **dict(row)) if row else None
        return switch, SeatStatus(key=key, state=seat.state, generation=seat.generation,
                                  consent_version=current if consented else None)


class BrokerStore:
    def __init__(self, pool: asyncpg.Pool) -> None:
        self.pool = pool

    @asynccontextmanager
    async def tx(self) -> AsyncIterator[Tx]:
        async with self.pool.acquire() as conn, conn.transaction():
            yield Tx(conn)
