"""`aidlc shell`: your terminal on a task sandbox's shared shell, relayed by dispatch-attach.

dispatch-api mints a single-use ticket for you, and on a subscription task only for its owner. The ticket goes as
the first frame, never in a URL. After that the frames are execd's PTY protocol: binary 0x00 stdin and JSON resize
go up; binary 0x01 stdout, 0x02 stderr and 0x03 replay (an 8-byte offset, then the bytes) come down, with JSON exit
and error frames. Ctrl-] detaches and leaves the shell running.
"""
from __future__ import annotations

import asyncio
import contextlib
import json
import os
import shutil
import signal
import sys
import termios
import tty
from dataclasses import dataclass

import httpx
import websockets
from websockets.exceptions import ConnectionClosed, InvalidHandshake

from .config import Config

DETACH = b"\x1d"  # Ctrl-]
CLOSE_REASONS = {
    4401: "the ticket was refused: it is single-use and lasts 60 s",
    4403: "you may not use this terminal",
    4404: "the task has no live sandbox",
    4409: "someone else controls this terminal; run again with --takeover",
    4410: "another person took control, or the session's driver changed",
}


class ShellError(Exception):
    ...


@dataclass(frozen=True)
class Output:
    data: bytes


@dataclass(frozen=True)
class Exited:
    code: int


@dataclass(frozen=True)
class Failed:
    reason: str


Frame = Output | Exited | Failed


def decode(raw: str | bytes) -> Frame | None:
    """One frame from the relay. None for frames a person does not need to see (connected, pong)."""
    if isinstance(raw, bytes):
        channel, body = raw[:1], raw[1:]
        if channel in (b"\x01", b"\x02"):
            return Output(body)
        if channel == b"\x03":
            return Output(body[8:])
        return None
    try:
        msg = json.loads(raw)
    except ValueError:
        return None
    if msg.get("type") == "exit":
        return Exited(int(msg.get("exit_code") or 0))
    if msg.get("type") == "error":
        return Failed(str(msg.get("error") or msg.get("code") or "the shell reported an error"))
    return None


def stdin_frame(data: bytes) -> bytes:
    return b"\x00" + data


def resize_frame(cols: int, rows: int) -> str:
    return json.dumps({"type": "resize", "cols": cols, "rows": rows})


async def ticket(cfg: Config, task_id: str, view: bool, takeover: bool) -> dict:
    try:
        async with httpx.AsyncClient(base_url=cfg.server, headers=cfg.headers(), timeout=15) as http:
            r = await http.post(f"/v1/tasks/{task_id}/terminal", json={"mode": "view" if view else "control",
                                                                       "takeover": takeover})
    except httpx.HTTPError as exc:
        raise ShellError(f"cannot reach dispatch-api at {cfg.server}: {exc.__class__.__name__}") from None
    if r.status_code != 201:
        try:
            body = r.json()
            why = f"{body.get('error', '')}: {body.get('detail', '')}".strip(": ")
        except ValueError:
            why = r.text[:200]
        raise ShellError(f"dispatch-api refused the terminal ({r.status_code}) {why}".rstrip())
    return r.json()


async def shell(cfg: Config, task_id: str, view: bool, takeover: bool) -> int:
    t = await ticket(cfg, task_id, view, takeover)
    try:
        ws = await websockets.connect(t["url"], max_size=None, open_timeout=10)
    except (OSError, TimeoutError, InvalidHandshake) as exc:
        raise ShellError(f"cannot reach the terminal relay at {t['url']}: {exc}") from None
    print(f"aidlc · {'watching' if view else 'controlling'} the shell of task {task_id} · Ctrl-] detaches, "
          "the shell keeps running", file=sys.stderr)
    try:
        await ws.send(json.dumps({"type": "auth", "ticket": t["ticket"]}))
        if sys.stdin.isatty():
            return await _interactive(ws, view)
        return await _piped(ws, view)
    finally:
        await ws.close()


async def _interactive(ws, view: bool) -> int:
    """Raw mode: every key goes to the remote shell except Ctrl-], and the window size follows this terminal."""
    loop = asyncio.get_running_loop()
    fd = sys.stdin.fileno()
    up: asyncio.Queue[bytes | str] = asyncio.Queue()
    detached = asyncio.Event()

    def on_stdin() -> None:
        try:
            data = os.read(fd, 4096)
        except OSError:
            data = b""
        if not data or DETACH in data:
            detached.set()
        elif not view:
            up.put_nowait(stdin_frame(data))

    def on_resize() -> None:
        up.put_nowait(resize_frame(*shutil.get_terminal_size()))

    saved = termios.tcgetattr(fd)
    tasks: set[asyncio.Task] = set()
    try:
        tty.setraw(fd)
        on_resize()
        loop.add_signal_handler(signal.SIGWINCH, on_resize)
        loop.add_reader(fd, on_stdin)
        receive, stop = loop.create_task(_receive(ws)), loop.create_task(detached.wait())
        tasks = {receive, stop, loop.create_task(_send(ws, up))}
        done, _ = await asyncio.wait({receive, stop}, return_when=asyncio.FIRST_COMPLETED)
        code = receive.result() if receive in done else 0
    finally:
        for task in tasks:
            task.cancel()
        with contextlib.suppress(Exception):
            loop.remove_reader(fd)
        with contextlib.suppress(Exception):
            loop.remove_signal_handler(signal.SIGWINCH)
        termios.tcsetattr(fd, termios.TCSADRAIN, saved)
    if detached.is_set():
        print("\r\naidlc · detached; the shell keeps running", file=sys.stderr)
    return code


async def _piped(ws, view: bool) -> int:
    """No terminal: send what stdin holds, then show the shell's output until it exits or the relay closes."""
    if not view:
        for chunk in await _read_all(sys.stdin.fileno()):
            await ws.send(stdin_frame(chunk))
    return await _receive(ws)


async def _read_all(fd: int) -> list[bytes]:
    loop = asyncio.get_running_loop()
    chunks: list[bytes] = []
    done = asyncio.Event()

    def on_stdin() -> None:
        data = os.read(fd, 65536)
        if data:
            chunks.append(data)
        else:
            done.set()

    try:
        loop.add_reader(fd, on_stdin)
    except (OSError, ValueError):  # a regular file: epoll refuses it, and reading it never blocks
        return [data] if (data := os.read(fd, 1 << 24)) else []
    try:
        await done.wait()
    finally:
        loop.remove_reader(fd)
    return chunks


async def _send(ws, up: asyncio.Queue[bytes | str]) -> None:
    with contextlib.suppress(ConnectionClosed):  # _receive reports why the relay closed
        while True:
            await ws.send(await up.get())


async def _receive(ws) -> int:
    out = sys.stdout.buffer
    try:
        async for raw in ws:
            match decode(raw):
                case Output(data):
                    out.write(data)
                    out.flush()
                case Exited(code):
                    return code
                case Failed(reason):
                    raise ShellError(reason)
    except ConnectionClosed:
        pass
    code = ws.close_code
    if code in CLOSE_REASONS:
        raise ShellError(CLOSE_REASONS[code])
    if code not in (1000, 1001):
        raise ShellError(f"the terminal relay closed ({code}) {ws.close_reason or 'without a reason'}")
    return 0
