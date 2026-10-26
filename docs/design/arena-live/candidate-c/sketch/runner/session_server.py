"""The live session, served by the runner on pod loopback. New module: src/aidlc/runner/session_server.py.

One process, one event loop, three owners that never share a writer:
  SessionView      the live log: the latest version of every item, each with the seq of that version
  PermissionBroker the pending requests: one future per request, resolved once (driver, policy or deadline)
  SessionServer    sockets: auth, catch-up, fan-out, and command routing to the daemon's Session

The live log lives in this process's memory only. It is not on disk and not in Postgres. When the pod dies it is
gone, and so is every pending request (their agent process is gone too). What survives a pod is what the control
plane already holds: the coarse events (approvals, final messages, tool results, steers, config) and the
checkpoints on aidlc/<task_id>. A runner crash ends the attempt today (heartbeat, ProbeRunner, retry), so writing
the view to disk would buy nothing: nobody could resume it.
"""
from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from datetime import datetime
from typing import Protocol

from ..contracts_live import Mode, RelayToken, Role
from ..wire import Ack, Answer, Approval, Event, InterruptTurn, Item, Question, Steer, Synced, Welcome

COALESCE_S = 0.05  # dirty items publish at most every 50 ms
CONN_QUEUE = 2000  # frames per connection; overflow closes it with 4429 and the client resumes by after_seq
HANDSHAKE_S = 10
MAX_ITEM_TEXT = 64 * 1024


# --------------------------------------------------------------------------- redaction with a horizon


def stable_prefix(redacted_full: str, horizon: int, done: bool) -> str:
    """What may leave the pod of a growing text. `redacted_full` is Redactor.text() over the WHOLE text so far.

    Redacting chunk by chunk would let a secret split across two chunks leave in halves. Redacting the whole text
    and holding back the last `horizon` characters closes that: a secret that starts before the cut ends inside
    the text we already hold (it is shorter than the horizon), so the full-text redaction caught it.
    horizon = max(256, the longest value the Redactor has learned). When the item is done, everything goes.
    Pure. The property test: no prefix ever emitted contains a learned value, for any chunking."""
    if done:
        return redacted_full
    return redacted_full[: max(0, len(redacted_full) - horizon)]


# --------------------------------------------------------------------------- the live log


@dataclass
class _Versioned:
    item: Item
    seq: int


@dataclass
class SessionView:
    """The projection IS the log. Each upsert bumps the global seq and stamps the item with it. A client that has
    seen up to after_seq needs exactly the items whose latest version is newer, in seq order. No ring buffer, no
    floor, no "too far behind" fallback: catch-up is bounded by the number of items in this attempt."""

    epoch: str  # "t-<task>-a<n>.<boot nonce>": a cursor from another attempt or boot is meaningless here
    seq: int = 0
    items: dict[str, _Versioned] = field(default_factory=dict)

    def upsert(self, item: Item) -> int:
        self.seq += 1
        self.items[item.id] = _Versioned(item, self.seq)
        return self.seq

    def since(self, after_seq: int) -> list[Event]:
        """Exact catch-up. after_seq 0 (or a foreign epoch) returns the whole view."""
        changed = sorted((v for v in self.items.values() if v.seq > after_seq), key=lambda v: v.seq)
        return [Event(seq=v.seq, item=v.item) for v in changed]

    def get(self, item_id: str) -> Item | None:
        v = self.items.get(item_id)
        return v.item if v else None


# --------------------------------------------------------------------------- pending requests


Decision = Answer  # decision / answers / reason; `by` is the token's actor


@dataclass
class Pending:
    item: Approval | Question
    future: asyncio.Future[tuple[Answer, str]]  # (answer, by)
    deadline: datetime


class PermissionBroker:
    """Owns every pending request of this attempt. The agent driver awaits `ask`; exactly one of the driver's
    answer, the auto policy, the deadline, or the turn ending resolves it. Resolution is first-wins and
    idempotent: a second answer gets Ack(already_resolved). Every resolution emits approval.resolved with `by`."""

    def __init__(self, view: SessionView, publish: Callable[[Item], None], coarse: Callable[[str, dict, int | None], None],
                 clock: Callable[[], datetime]) -> None:
        self.pending: dict[str, Pending] = {}
        raise NotImplementedError

    async def ask(self, item: Approval | Question, mode: Mode, deadline: datetime) -> tuple[Answer, str]:
        """Called by the agent driver from inside a turn.
        - mode AUTO: answer allow_once at once, by "policy:auto" (the vendor's bypass mode usually means we
          never get here; Copilot and Kiro are runner-policy modes and do).
        - else: publish the item (status pending), emit approval.requested, wait for the future or the deadline.
          On the deadline: deny, by "policy:timeout", reason "no answer within N s".
        The turn's own cancel (interrupt, soft deadline, close) cancels the future: status "cancelled"."""
        raise NotImplementedError

    def resolve(self, cmd: Answer, by: str) -> Ack:
        raise NotImplementedError

    def cancel_all(self, why: str) -> None:
        """Turn ended or the agent process died: every pending item becomes cancelled, with a coarse event."""
        raise NotImplementedError


# --------------------------------------------------------------------------- what the server asks the daemon


class Commands(Protocol):
    """Implemented by daemon.Session. The server checks role and epoch; the Session checks turn state."""

    def interrupt(self, turn_no: int, by: str) -> Ack: ...
    async def steer(self, turn_no: int, text: str, by: str) -> Ack: ...


# --------------------------------------------------------------------------- sockets


@dataclass
class Conn:
    token: RelayToken
    queue: asyncio.Queue
    sent_seq: int = 0


class TokenCheck(Protocol):
    def __call__(self, raw: str) -> RelayToken: ...  # verifies signature, exp, attempt, sandbox; raises on failure


class SessionServer:
    """WebSocket /session and static /ui/ on 127.0.0.1:SESSION_PORT, using `websockets` (added to the runner extra).

    Per connection:
      1. first frame RelayAuth within HANDSHAKE_S, else close 4401. The token must name this task, attempt and
         sandbox, be unexpired, and its nonce unused. A token for another sandbox is a 4401, so a token can never
         be replayed into a different pod through the unauthenticated proxy.
      2. Welcome{epoch, role, actor, high_water}, then wait for Hello{epoch, after_seq}.
      3. subscribe the connection to live publishes first, then send view.since(c) where c = after_seq if the
         epoch matches else 0, then Synced. Overlap is possible and harmless: the client skips seq <= last.
      4. commands: a WATCH token gets Ack(not_driver) (attach already drops them; this is the second wall).
         A DRIVE token whose epoch is below self.driver_epoch gets Ack(stale_driver) and close 4409.
         A DRIVE token with a higher epoch raises self.driver_epoch: the newest lease wins without the runner ever
         reading Postgres. Command ids are remembered with their Ack, so a client's retry is idempotent.
      5. a full queue closes with 4429; the client reconnects with its after_seq and loses nothing.
    """

    def __init__(self, view: SessionView, broker: PermissionBroker, commands: Commands, check: TokenCheck,
                 ui_dir: str) -> None:
        self.view = view
        self.broker = broker
        self.commands = commands
        self.check = check
        self.conns: set[Conn] = set()
        self.driver_epoch = 0
        self.acks: dict[str, Ack] = {}
        self.dirty: set[str] = set()

    async def start(self) -> None:
        """Bind 127.0.0.1:SESSION_PORT before the agent exists. A failed bind is infra: something else holds the
        port, and that something could be impersonating us. Starts the coalescing ticker."""
        raise NotImplementedError

    def publish(self, item: Item) -> None:
        """Called by the driver and the broker. Marks the item dirty; the ticker upserts and fans out every
        COALESCE_S, so a burst of 200 token chunks becomes one Event per item per tick (t3code's coalescer)."""
        raise NotImplementedError

    async def _tick(self) -> None:
        raise NotImplementedError

    async def _serve(self, ws) -> None:
        raise NotImplementedError

    async def _command(self, conn: Conn, frame: Answer | InterruptTurn | Steer) -> Ack:
        raise NotImplementedError

    async def close(self, code: int, reason: str) -> None:
        """Bye to every connection. Called on Close (code 4000) and on SIGTERM."""
        raise NotImplementedError

    def watchers(self) -> int:
        return sum(1 for c in self.conns if c.token.role is Role.WATCH)


Publish = Callable[[Item], None]
AsyncAck = Callable[..., Awaitable[Ack]]
