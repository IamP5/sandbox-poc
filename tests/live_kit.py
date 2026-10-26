"""Test kit for the live paths: serve an ASGI app on a real socket, and a runner's side of the link."""
from __future__ import annotations

import asyncio
import contextlib
import json
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

import uvicorn
import websockets
from pydantic import BaseModel

from aidlc.contracts import LINK_KEY_HEADER, DirectiveSet, Events, Hello, LinkState, RunnerEvent


class _Server(uvicorn.Server):
    @contextlib.contextmanager
    def capture_signals(self):
        yield


@asynccontextmanager
async def serving(app) -> AsyncIterator[str]:
    """Serve `app` on a free localhost port for the block; yields its ws:// base URL. WebSockets need a real
    server: httpx's ASGI transport speaks only HTTP."""
    server = _Server(uvicorn.Config(app, host="127.0.0.1", port=0, log_level="warning", lifespan="off",
                                    timeout_graceful_shutdown=1))
    task = asyncio.create_task(server.serve())
    while not server.started:
        if task.done():
            task.result()
        await asyncio.sleep(0.01)
    port = server.servers[0].sockets[0].getsockname()[1]
    try:
        yield f"ws://127.0.0.1:{port}"
    finally:
        server.should_exit = True
        await asyncio.wait_for(task, 10)


def event(seq: int, type_: str, turn_no: int | None = 1, **data) -> RunnerEvent:
    return RunnerEvent(seq=seq, ts="2026-10-26T12:00:00+00:00", type=type_, turn_no=turn_no, data=data)


class LinkRunner:
    """The runner's end of one link, stepped by the test. Opens with Hello, like the real runner."""

    def __init__(self, ws) -> None:
        self.ws = ws

    @classmethod
    async def connect(cls, url: str, grant_header: dict[str, str], link_key: str, *, current: int | None = None,
                      ready: bool = True, signed_in: bool | None = None) -> LinkRunner:
        """`link_key` is the one the reconciler put in the runner's env (LINK_KEY_ENV)."""
        ws = await websockets.connect(url, additional_headers={**grant_header, LINK_KEY_HEADER: link_key}, open_timeout=5)
        runner = cls(ws)
        await runner.send(Hello(current=current, ready=ready, signed_in=signed_in))
        return runner

    async def send(self, frame: BaseModel) -> None:
        await self.ws.send(frame.model_dump_json())

    async def frame(self, timeout: float = 5.0) -> dict:
        return json.loads(await asyncio.wait_for(self.ws.recv(), timeout))

    async def directives(self, timeout: float = 5.0) -> DirectiveSet:
        """The next Directives frame; Acks in between are skipped."""
        while (f := await self.frame(timeout))["type"] != "directives":
            pass
        return DirectiveSet.model_validate(f["set"])

    async def drain(self) -> list[dict]:
        frames = []
        with contextlib.suppress(TimeoutError):
            while True:
                frames.append(await self.frame(0.05))
        return frames

    async def state(self, current: int | None, ready: bool = True, signed_in: bool | None = None) -> DirectiveSet:
        """Say what it runs and get the whole desired state back: ingest answers every LinkState."""
        await self.drain()
        await self.send(LinkState(current=current, ready=ready, signed_in=signed_in))
        return await self.directives()

    async def events(self, *events: RunnerEvent) -> int:
        """Send one batch and wait for its Ack."""
        await self.send(Events(events=events))
        while (f := await self.frame())["type"] != "ack":
            pass
        return f["upto_seq"]

    async def closed(self, timeout: float = 5.0) -> int:
        """Wait for ingest to close the link; its close code."""
        with contextlib.suppress(websockets.ConnectionClosed):
            while True:
                await asyncio.wait_for(self.ws.recv(), timeout)
        return self.ws.close_code

    async def close(self) -> None:
        await self.ws.close()


async def upgrade_status(url: str, headers: dict[str, str]) -> int:
    """The HTTP status a refused upgrade answered."""
    try:
        ws = await websockets.connect(url, additional_headers=headers, open_timeout=5)
    except websockets.InvalidStatus as exc:
        return exc.response.status_code
    await ws.close()
    return 101
