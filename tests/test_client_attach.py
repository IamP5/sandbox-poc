"""`aidlc attach --plain` against the real public API and ingest, a fake runner on the link, and the CLI as a
subprocess, the way a person runs it. A TCP proxy between the CLI and the API cuts the socket on demand."""
from __future__ import annotations

import asyncio
import contextlib
import json
import os
import stat
import sys
import time
from contextlib import asynccontextmanager

from live_kit import LinkRunner, event
from test_api import (  # noqa: F401 - fixtures
    ACME,
    PUBLIC,
    admin,
    api,
    bound,
    deps,
    gateway,
    new_task,
    rec,
    turn_report,
)
from test_live_api import PERMISSION, both_served, linked

from aidlc.client import config as client_config
from aidlc.client.attach import Answer, Controls, SendText, Style, parse_line, prompt_lines
from aidlc.client.transcript import Prompt, Transcript, parse
from aidlc.client.cli import main as cli_main
from aidlc.contracts import DirectiveSet, LinkState, TurnReport
from aidlc.live_protocol import Receipt

pytest_plugins = ["test_cp_pg"]
TOKEN = ACME["Authorization"].removeprefix("Bearer ")
DIFF = {"type": "diff", "path": "src/refunds.py", "old_text": None, "new_text": "def refund():\n    return 1\n"}


class Proxy:
    """TCP between a client and a server; cut() drops every open connection, as a flaky network would."""

    def __init__(self, target_port: int) -> None:
        self.target_port = target_port
        self.conns: list[asyncio.StreamWriter] = []
        self.server: asyncio.Server | None = None

    async def __aenter__(self) -> Proxy:
        self.server = await asyncio.start_server(self._pipe, "127.0.0.1", 0)
        return self

    async def __aexit__(self, *exc) -> None:
        self.cut()
        self.server.close()

    @property
    def url(self) -> str:
        return f"http://127.0.0.1:{self.server.sockets[0].getsockname()[1]}"

    def cut(self) -> None:
        for w in self.conns:
            w.transport.abort()
        self.conns.clear()

    async def _pipe(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        up_reader, up_writer = await asyncio.open_connection("127.0.0.1", self.target_port)
        self.conns += [writer, up_writer]

        async def copy(src: asyncio.StreamReader, dst: asyncio.StreamWriter) -> None:
            with contextlib.suppress(OSError):
                while data := await src.read(65536):
                    dst.write(data)
                    await dst.drain()
            dst.close()

        await asyncio.gather(copy(reader, up_writer), copy(up_reader, writer))


@asynccontextmanager
async def world(api_pool, gateway, database, api, rec):
    """A fresh interactive task bound to attempt 1, its fake runner linked, and a proxy to the public API."""
    task = await new_task(api)
    await bound(rec, task["id"])
    async with both_served(api_pool, gateway, database) as (deps, ingest_url, public_url), \
            linked(ingest_url, task["id"]) as runner, Proxy(int(public_url.rsplit(":", 1)[1])) as proxy:
        yield Runner(runner, deps.store, task["id"]), proxy


class Runner:
    """The runner's side as a script: events numbered in order, and turn reports."""

    def __init__(self, link: LinkRunner, store, task_id: str) -> None:
        self.link, self.store, self.task_id = link, store, task_id
        self.seq = 0
        self.current: int | None = None

    async def emit(self, type_: str, turn_no: int | None = 1, **data) -> None:
        await self.link.events(event(self.seq, type_, turn_no, **data))
        self.seq += 1

    async def desired(self, pred, timeout: float = 30) -> DirectiveSet:
        """The pushed desired state once pred holds. Asks for it whole, since events() skips pushes."""
        deadline = time.monotonic() + timeout
        while not pred(dset := await self.link.state(current=self.current)):
            assert time.monotonic() < deadline, f"no directive set matched: {dset}"
            await asyncio.sleep(0.1)
        return dset

    async def start(self, turn_no: int) -> None:
        await self.desired(lambda d: d.turn is not None and d.turn.kind == "run" and d.turn.turn_no == turn_no)
        self.current = turn_no
        await self.link.send(LinkState(current=turn_no, ready=True))
        await self.emit("turn.started", turn_no)

    async def finish(self, turn_no: int, status: str = "succeeded", files: int = 1) -> None:
        await self.emit("turn.finished", turn_no, status=status, reason="", files_changed=files, verification_passed=None)
        await self.store.put_turn_report(self.task_id, 1, turn_no, TurnReport.model_validate(turn_report(turn_no, status)))
        self.current = None
        await self.link.send(LinkState(current=None, ready=True))


class Cli:
    """`aidlc ...` as a subprocess: lines in on stdin, stdout collected."""

    def __init__(self, proc: asyncio.subprocess.Process) -> None:
        self.proc = proc
        self.out = ""
        self.reader = asyncio.create_task(self._read())

    @classmethod
    async def start(cls, server: str, *args: str, actor: str = "ana") -> Cli:
        proc = await asyncio.create_subprocess_exec(
            sys.executable, "-m", "aidlc.client.cli", *args, "--server", server, "--token", TOKEN, "--actor", actor,
            stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
            env={**os.environ, "PYTHONUNBUFFERED": "1"})
        return cls(proc)

    async def _read(self) -> None:
        while chunk := await self.proc.stdout.read(4096):
            self.out += chunk.decode()

    async def until(self, text: str, count: int = 1, timeout: float = 30) -> str:
        deadline = time.monotonic() + timeout
        while self.out.count(text) < count:
            if self.proc.returncode is not None or time.monotonic() > deadline:
                err = (await self.proc.stderr.read()).decode() if self.proc.returncode is not None else ""
                raise AssertionError(f"never saw {text!r} x{count}; stdout:\n{self.out}\nstderr:\n{err}")
            await asyncio.sleep(0.05)
        return self.out

    async def line(self, text: str) -> None:
        self.proc.stdin.write(text.encode() + b"\n")
        await self.proc.stdin.drain()

    async def exit_code(self, timeout: float = 10) -> int:
        code = await asyncio.wait_for(self.proc.wait(), timeout)
        await self.reader
        return code

    async def kill(self) -> None:
        if self.proc.returncode is None:
            self.proc.kill()
            await self.proc.wait()


@asynccontextmanager
async def cli(server: str, *args: str, actor: str = "ana"):
    c = await Cli.start(server, *args, actor=actor)
    try:
        yield c
    finally:
        await c.kill()


async def ask(r: Runner) -> None:
    """Turn 1 runs and its write waits on a person."""
    await r.start(1)
    await r.emit("agent.tool_call", tool_call_id="tc1", title="Write src/refunds.py", kind="edit", status="pending")
    await r.emit("request.opened", request_id="r-1", **PERMISSION)


async def allowed_and_done(r: Runner, answer_id: str) -> None:
    await r.emit("request.resolved", request_id="r-1", outcome="allowed", option_id="ok1", by="person",
                 answer_id=answer_id, actor="ana")
    await r.emit("agent.tool_call", tool_call_id="tc1", title="Write src/refunds.py", kind="edit", status="completed",
                 content=[DIFF])
    await r.emit("agent.text", stream="m:9", offset=0, text="Refunds are in.", final=True)
    await r.finish(1)


def test_login_saves_a_private_config_the_commands_read(tmp_path, monkeypatch, capsys):
    monkeypatch.setenv("XDG_CONFIG_HOME", str(tmp_path))
    assert cli_main(["login", "--server", "http://localhost:8080/", "--token", "t0k", "--actor", "ana"]) == 0
    path = tmp_path / "aidlc" / "config.json"
    assert stat.S_IMODE(path.stat().st_mode) == 0o600
    cfg = client_config.load()
    assert (cfg.server, cfg.token, cfg.actor) == ("http://localhost:8080", "t0k", "ana")
    assert cfg.live_url("t1") == "ws://localhost:8080/v1/tasks/t1/live"
    assert client_config.load(actor="ben").actor == "ben", "a flag beats the saved value"


async def test_attach_plain_shows_the_prompt_takes_the_answer_and_streams_the_turn(api_pool, gateway, database, api, rec):
    async with world(api_pool, gateway, database, api, rec) as (r, proxy), cli(proxy.url, "attach", r.task_id, "--plain") as c:
        await ask(r)
        await c.until("press 1-3")
        await c.line("1")
        dset = await r.desired(lambda d: bool(d.answers))
        [answer] = dset.answers
        assert (answer.request_id, answer.option_id, answer.actor) == ("r-1", "ok1", "ana")
        await allowed_and_done(r, answer.answer_id)
        out = await c.until("turn 1 succeeded")
        assert "allowed by ana" in out and "+def refund():" in out and "⏺ Refunds are in." in out
        await c.line("/quit")
        assert await c.exit_code() == 0


async def test_a_reconnect_resubscribes_with_the_cursor_and_shows_the_pending_prompt_again(api_pool, gateway, database,
                                                                                           api, rec):
    async with world(api_pool, gateway, database, api, rec) as (r, proxy), cli(proxy.url, "attach", r.task_id, "--plain") as c:
        await ask(r)
        await c.until("press 1-3")
        await r.emit("agent.text", stream="m:1", offset=0, text="Before the drop.")
        await c.until("Before the drop.")
        proxy.cut()
        await c.until("reconnected")
        await r.emit("agent.text", stream="m:1", offset=16, text=" After it.")
        out = await c.until("press 1-3", count=2)
        await c.until("After it.")
        assert c.out.count("Before the drop.") == 1 and c.out.count("── turn 1\n") == 1, "nothing at or below the cursor came twice"
        await c.line("1")
        [answer] = (await r.desired(lambda d: bool(d.answers))).answers
        assert answer.option_id == "ok1"
        assert "connection lost" in out or "closed" in out


async def test_watch_never_sends_a_command_or_takes_the_lease(api_pool, gateway, database, api, rec, admin):
    async with world(api_pool, gateway, database, api, rec) as (r, proxy), \
            cli(proxy.url, "attach", r.task_id, "--plain", "--watch") as c:
        await ask(r)
        await c.until("watching: the driver answers")
        for line in ("1", "add refunds", "/take", "/mode plan", "/interrupt"):
            await c.line(line)
        await c.until("watching: this client never drives", count=5)
        await c.line("/quit")
        assert await c.exit_code() == 0
    assert await admin.fetchval("SELECT count(*) FROM live_command") == 0
    assert await admin.fetchval("SELECT count(*) FROM driver_lease") == 0


async def test_a_bad_token_ends_attach_with_the_reason(api_pool, gateway, database, api, rec):
    async with world(api_pool, gateway, database, api, rec) as (r, proxy):
        proc = await asyncio.create_subprocess_exec(
            sys.executable, "-m", "aidlc.client.cli", "attach", r.task_id, "--plain", "--server", proxy.url,
            "--token", "bad", "--actor", "ana", stdin=asyncio.subprocess.DEVNULL, stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE)
        _, err = await asyncio.wait_for(proc.communicate(), 15)
    assert proc.returncode == 1 and "refused the token" in err.decode(), err.decode()


async def test_stdin_lines_survive_a_garbage_collection():
    script = ("import asyncio, gc\n"
              "from aidlc.client.attach import stdin_lines\n"
              "async def main():\n"
              "    lines = stdin_lines()\n"
              "    first = await anext(lines)\n"
              "    gc.collect()\n"
              "    print(first.strip(), (await asyncio.wait_for(anext(lines), 5)).strip())\n"
              "asyncio.run(main())\n")
    proc = await asyncio.create_subprocess_exec(sys.executable, "-c", script, stdin=asyncio.subprocess.PIPE,
                                                stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE)
    proc.stdin.write(b"1\n")
    await proc.stdin.drain()
    await asyncio.sleep(0.5)
    proc.stdin.write(b"2\n")
    out, err = await asyncio.wait_for(proc.communicate(), 10)
    assert out.decode().strip() == "1 2", err.decode()


def test_a_bare_number_answers_a_prompt_and_is_never_sent_as_a_turn():
    assert parse_line("2", prompt_open=True) == Answer(option=2)
    assert isinstance(parse_line("2", prompt_open=False), str)
    assert parse_line("/queue 2", prompt_open=False) == SendText("2", "queue")
    assert parse_line("add refunds", prompt_open=True) == SendText("add refunds")


class Recorder:
    """A LiveClient as Controls sees it: the transcript, and every command it sends."""

    def __init__(self) -> None:
        self.transcript, self.sent = Transcript(), []

    async def command(self, cmd):
        self.sent.append(cmd)
        return Receipt(id="c1", ok=True)


def opened_live(client: Recorder, **request) -> Prompt:
    t = client.transcript
    t.apply(parse(json.dumps({"type": "snapshot", "snapshot": {
        "task": {"id": "t1", "state": "working"}, "attempt": 1, "caps": None, "settings": {"mode": "ask"},
        "settings_rev": 0, "settings_applied_rev": 0, "running_turn": 1, "queued_turns": [], "requests": [],
        "missed_steers": [], "driver": {"actor": "ana", "until": None, "you": "driver"}, "high_water": 0}})))
    t.apply(parse(json.dumps({"type": "synced", "high_water": 0})))
    [prompt] = t.apply(parse(json.dumps({"type": "event", "id": 1, "attempt": 1, "turn_no": 1,
                                         "ts": "2026-10-26T12:00:00Z", "event": "request.opened",
                                         "data": {"request_id": "r-1", **request}})))
    return prompt


def options_line(client: Recorder, prompt: Prompt) -> str:
    return prompt_lines(prompt, client.transcript, watch=False, s=Style(False))[1].strip()


async def test_the_prompt_says_which_rule_allow_always_stores():
    client = Recorder()
    prompt = opened_live(client, **PERMISSION)
    assert options_line(client, prompt) == "1. Allow   2. always allow edit `app.py`   3. Reject"


async def test_an_allow_always_that_stores_no_rule_is_left_out_and_the_digits_follow_what_is_shown():
    client = Recorder()
    prompt = opened_live(client, **{**PERMISSION, "rule_prefix": None})
    assert options_line(client, prompt) == "1. Allow   2. Reject"
    await Controls(client, watch=False).do(Answer(option=2))
    assert [c.option_id for c in client.sent] == ["no1"]


async def test_an_allow_always_alone_says_it_stores_no_rule():
    client = Recorder()
    only = [o for o in PERMISSION["options"] if o["kind"] != "allow_once"]
    prompt = opened_live(client, **{**PERMISSION, "tool_kind": None, "options": only})
    assert options_line(client, prompt) == "1. Always (aidlc stores no rule for it)   2. Reject"
