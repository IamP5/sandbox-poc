"""One task's aidlc.session.v1 socket, kept open: reconnect with the cursor, and commands that survive a drop.

The token rides the upgrade (a non-browser client needs no ticket). On every connect the client subscribes after
its transcript's cursor, so a reconnect replays only what it missed. A command keeps its id until its Receipt
arrives and is resent on the next connection; the server answers a resent id with the same Receipt.
"""
from __future__ import annotations

import asyncio
import contextlib
import logging
import random
import uuid
from dataclasses import dataclass

import websockets
from websockets.exceptions import ConnectionClosed, InvalidStatus

from aidlc.live_protocol import (
    CLOSE_BAD_CREDENTIAL,
    CLOSE_BAD_FRAME,
    CLOSE_FORBIDDEN,
    CLOSE_UNKNOWN_TASK,
    PROTOCOL,
    Command,
    CommandFrame,
    Receipt,
    Subscribe,
)

from .config import Config
from .transcript import Change, Transcript, parse

log = logging.getLogger("aidlc.client")
BACKOFF_MAX_S = 30.0
FATAL_CLOSE = {CLOSE_BAD_FRAME: "refused the protocol", CLOSE_BAD_CREDENTIAL: "refused the token",
               CLOSE_FORBIDDEN: "says you may not read this task", CLOSE_UNKNOWN_TASK: "knows no such task"}


class ClientError(Exception):
    """The server will not take this client back by retrying: a bad token, a task it may not read, no such task."""


@dataclass(frozen=True)
class Connected:
    again: bool  # a reconnect, not the first connect


@dataclass(frozen=True)
class Disconnected:
    reason: str
    retry_in: float


Event = Change | Connected | Disconnected


class LiveClient:
    def __init__(self, cfg: Config, task_id: str, client_id: str) -> None:
        self.cfg, self.task_id, self.client_id = cfg, task_id, client_id
        self.transcript = Transcript()
        self.events: asyncio.Queue[Event] = asyncio.Queue()
        self._ws = None
        self._unreceipted: dict[str, tuple[CommandFrame, asyncio.Future[Receipt]]] = {}
        self._stopping = False

    async def run(self) -> None:
        """Connect, and reconnect on a drop, until stop(). Raises ClientError when retrying cannot help."""
        attempt = 0
        while not self._stopping:
            try:
                async with websockets.connect(self.cfg.live_url(self.task_id), subprotocols=[PROTOCOL],
                                              additional_headers=self.cfg.headers(), max_size=None,
                                              open_timeout=10) as ws:
                    self._ws = ws
                    await ws.send(Subscribe(after=self.transcript.cursor, client_id=self.client_id).model_dump_json())
                    for frame, _ in list(self._unreceipted.values()):
                        await ws.send(frame.model_dump_json())
                    self.events.put_nowait(Connected(again=self.transcript.snapshot is not None))
                    attempt = 0
                    await self._read(ws)
                reason = "closed"
                code = ws.close_code
            except InvalidStatus as exc:
                status = exc.response.status_code
                if status in (401, 403, 404):
                    raise ClientError(f"the server answered {status} to the upgrade") from None
                reason, code = f"upgrade answered {status}", None
            except ConnectionClosed as exc:
                reason, code = "connection lost", exc.rcvd.code if exc.rcvd else None
            except (OSError, TimeoutError) as exc:
                reason, code = f"cannot reach {self.cfg.server}: {exc.__class__.__name__}", None
            finally:
                self._ws = None
            if self._stopping:
                return
            if code in FATAL_CLOSE:
                raise ClientError(f"the server {FATAL_CLOSE[code]} (close {code})")
            attempt += 1
            delay = min(BACKOFF_MAX_S, 0.25 * 2 ** min(attempt, 8)) * random.uniform(0.7, 1.0)
            self.events.put_nowait(Disconnected(reason, delay))
            await asyncio.sleep(delay)

    async def _read(self, ws) -> None:
        async for raw in ws:
            frame = parse(raw)
            if frame is None:
                continue
            if isinstance(frame, Receipt):
                entry = self._unreceipted.pop(frame.id, None)
                if entry is not None and not entry[1].done():
                    entry[1].set_result(frame)
                continue
            for change in self.transcript.apply(frame):
                self.events.put_nowait(change)

    async def command(self, cmd: Command) -> Receipt:
        """Send once, resend on every reconnect until receipted."""
        frame = CommandFrame(id=uuid.uuid4().hex, cmd=cmd)
        future: asyncio.Future[Receipt] = asyncio.get_running_loop().create_future()
        self._unreceipted[frame.id] = (frame, future)
        if self._ws is not None:
            with contextlib.suppress(ConnectionClosed):
                await self._ws.send(frame.model_dump_json())
        return await future

    async def stop(self) -> None:
        self._stopping = True
        if self._ws is not None:
            await self._ws.close()
        for _, future in self._unreceipted.values():
            future.cancel()
