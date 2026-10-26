from __future__ import annotations

import asyncio
import io
import json
import os
import sys
import threading

import pytest
import websockets

from aidlc.client import shell as shell_mod
from aidlc.client.config import Config
from aidlc.client.shell import (
    Exited,
    Failed,
    Output,
    ShellError,
    decode,
    resize_frame,
    stdin_frame,
)

CFG = Config(server="http://dispatch.test", token="tok", actor="alice")


def test_output_comes_from_stdout_stderr_and_the_replay_after_its_offset():
    assert decode(b"\x01hi") == Output(b"hi")
    assert decode(b"\x02oops") == Output(b"oops")
    assert decode(b"\x03" + (7).to_bytes(8, "big") + b"earlier") == Output(b"earlier")
    assert decode(b"\x00typed") is None, "stdin never comes down"


def test_json_frames_end_the_shell_or_say_why_and_the_rest_are_quiet():
    assert decode(json.dumps({"type": "exit", "exit_code": 3})) == Exited(3)
    assert decode(json.dumps({"type": "error", "error": "stdin write failed"})) == Failed("stdin write failed")
    assert decode(json.dumps({"type": "connected", "session_id": "p1"})) is None
    assert decode("not json") is None


def test_keystrokes_go_up_raw_and_a_resize_as_json():
    assert stdin_frame(b"claude\r") == b"\x00claude\r"
    assert json.loads(resize_frame(120, 40)) == {"type": "resize", "cols": 120, "rows": 40}


async def run_against(monkeypatch, relay, typed: bytes, view: bool = False):
    seen: list = []

    async def handler(ws):
        seen.append(json.loads(await ws.recv()))
        await relay(ws, seen)

    async with websockets.serve(handler, "127.0.0.1", 0) as server:
        port = server.sockets[0].getsockname()[1]

        async def fake_ticket(cfg, task_id, view_, takeover):
            return {"url": f"ws://127.0.0.1:{port}/v1/terminal", "ticket": f"tkt-{task_id}"}

        monkeypatch.setattr(shell_mod, "ticket", fake_ticket)
        read_end, write_end = os.pipe()

        def feed() -> None:  # a thread: more than a pipe buffer would block until the shell reads it
            with os.fdopen(write_end, "wb") as w:
                w.write(typed)

        threading.Thread(target=feed, daemon=True).start()
        monkeypatch.setattr(sys, "stdin", os.fdopen(read_end, "rb", buffering=0))
        out = io.BytesIO()
        monkeypatch.setattr(sys, "stdout", type("Out", (), {"buffer": out})())
        code = await asyncio.wait_for(shell_mod.shell(CFG, "t1", view, False), 5)
    return code, out.getvalue(), seen


async def test_the_ticket_goes_first_then_keystrokes_up_and_output_down_until_the_shell_exits(monkeypatch):
    async def relay(ws, seen):
        seen.append(await ws.recv())
        await ws.send(b"\x03" + (0).to_bytes(8, "big") + b"$ ")
        await ws.send(b"\x01signed in\r\n")
        await ws.send(json.dumps({"type": "exit", "exit_code": 3}))

    code, out, seen = await run_against(monkeypatch, relay, b"claude /login\n")
    assert seen[0] == {"type": "auth", "ticket": "tkt-t1"}, "the ticket is the first frame, never in the URL"
    assert seen[1] == b"\x00claude /login\n"
    assert out == b"$ signed in\r\n" and code == 3


async def test_a_viewer_sends_nothing_it_types(monkeypatch):
    async def relay(ws, seen):
        await ws.send(b"\x01hello\r\n")
        with pytest.raises(TimeoutError):
            seen.append(await asyncio.wait_for(ws.recv(), 0.3))
        await ws.send(json.dumps({"type": "exit", "exit_code": 0}))

    code, out, seen = await run_against(monkeypatch, relay, b"rm -rf /\n", view=True)
    assert seen == [{"type": "auth", "ticket": "tkt-t1"}] and out == b"hello\r\n" and code == 0


async def test_a_refusing_relay_says_why_in_words(monkeypatch):
    async def relay(ws, seen):
        await ws.close(4409, "controlled by bob")

    with pytest.raises(ShellError, match="--takeover"):
        await run_against(monkeypatch, relay, b"")


async def test_piped_input_is_all_sent_before_the_shell_answers_and_its_end_is_not_a_detach(monkeypatch):
    async def relay(ws, seen):
        seen.append(await ws.recv())
        seen.append(await ws.recv())
        await ws.send(b"\x01done\n")
        await ws.send(json.dumps({"type": "exit", "exit_code": 0}))

    code, out, seen = await run_against(monkeypatch, relay, b"ls\n" + b"x" * 70000)
    assert b"".join(f[1:] for f in seen[1:]) == b"ls\n" + b"x" * 70000 and out == b"done\n" and code == 0


async def test_an_abnormal_close_is_an_error_not_a_quiet_exit(monkeypatch):
    async def relay(ws, seen):
        await ws.close(1011, "terminal unavailable")

    with pytest.raises(ShellError, match="1011.*terminal unavailable"):
        await run_against(monkeypatch, relay, b"")


async def test_an_unreachable_relay_is_an_error_in_words(monkeypatch):
    async def fake_ticket(cfg, task_id, view, takeover):
        return {"url": "ws://127.0.0.1:9/v1/terminal", "ticket": "t"}

    monkeypatch.setattr(shell_mod, "ticket", fake_ticket)
    with pytest.raises(ShellError, match="cannot reach the terminal relay"):
        await shell_mod.shell(CFG, "t1", False, False)
