"""`aidlc acp` as an editor runs it: a subprocess speaking ACP v1 on stdio, driven by a small ACP client here,
bridged to the real public API with a fake runner on the link."""
from __future__ import annotations

import asyncio
import contextlib
import json
import os
import sys
import time
from contextlib import asynccontextmanager

from test_api import admin, api, bound, deps, gateway, new_task, rec  # noqa: F401 - fixtures
from test_client_attach import DIFF, TOKEN, Runner, world
from test_live_api import PERMISSION

from aidlc.contracts import Delta

pytest_plugins = ["test_cp_pg"]


class Editor:
    """The editor's end: requests out, notifications and the agent's requests in."""

    def __init__(self, proc: asyncio.subprocess.Process) -> None:
        self.proc = proc
        self.next = 0
        self.calls: dict[int, asyncio.Future] = {}
        self.updates: list[dict] = []
        self.asked: list[dict] = []  # the agent's requests to us, unanswered first
        self._new = asyncio.Event()
        self.reader = asyncio.create_task(self._read())

    @classmethod
    @asynccontextmanager
    async def bridge(cls, server: str, *args: str):
        proc = await asyncio.create_subprocess_exec(
            sys.executable, "-m", "aidlc.client.cli", "acp", *args, "--server", server, "--token", TOKEN,
            "--actor", "ana", stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE, env={**os.environ, "PYTHONUNBUFFERED": "1"})
        editor = cls(proc)
        try:
            yield editor
        finally:
            if proc.returncode is None:
                proc.kill()
                await proc.wait()
            editor.reader.cancel()

    async def _read(self) -> None:
        while line := await self.proc.stdout.readline():
            msg = json.loads(line)
            if "method" not in msg:
                future = self.calls.pop(msg["id"])
                future.set_result(msg) if not future.done() else None
            elif msg["method"] == "session/update":
                self.updates.append(msg["params"]["update"])
            else:
                self.asked.append(msg)
            self._new.set()

    def _send(self, obj: dict) -> None:
        self.proc.stdin.write(json.dumps(obj).encode() + b"\n")

    async def call(self, method: str, params: dict, timeout: float = 20) -> dict:
        """The whole response: {"result": ...} or {"error": ...}."""
        self.next += 1
        future = asyncio.get_running_loop().create_future()
        self.calls[self.next] = future
        self._send({"jsonrpc": "2.0", "id": self.next, "method": method, "params": params})
        return await asyncio.wait_for(future, timeout)

    def start(self, method: str, params: dict) -> asyncio.Task:
        return asyncio.ensure_future(self.call(method, params, timeout=60))

    def notify(self, method: str, params: dict) -> None:
        self._send({"jsonrpc": "2.0", "method": method, "params": params})

    def reply(self, request: dict, result: dict) -> None:
        self._send({"jsonrpc": "2.0", "id": request["id"], "result": result})

    async def until(self, pred, timeout: float = 30):
        deadline = time.monotonic() + timeout
        while True:
            for item in [*self.updates, *self.asked]:
                if pred(item):
                    return item
            left = deadline - time.monotonic()
            if left <= 0:
                err = b""
                if self.proc.returncode is not None:
                    err = await self.proc.stderr.read()
                raise AssertionError(f"no match; updates={self.updates} asked={self.asked} stderr={err.decode()}")
            self._new.clear()
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(self._new.wait(), left)

    def said(self, kind: str = "agent_message_chunk") -> str:
        return "".join(u["content"]["text"] for u in self.updates if u["sessionUpdate"] == kind)


def chunk(said: str):
    return lambda u: u.get("sessionUpdate") == "agent_message_chunk" and u["content"]["text"] == said


def text(prompt: str) -> list[dict]:
    return [{"type": "text", "text": prompt}]


async def initialized(editor: Editor) -> dict:
    init = await editor.call("initialize", {"protocolVersion": 1, "clientCapabilities": {
        "fs": {"readTextFile": True, "writeTextFile": True}, "terminal": True}})
    return init["result"]


async def turn_1_done(r: Runner) -> None:
    await r.start(1)
    await r.emit("user.message", source="turn", actor="app", text="build orders")
    await r.emit("agent.text", stream="m:1", offset=0, text="Orders are ")
    await r.emit("agent.text", stream="m:1", offset=11, text="built.", final=True)
    await r.emit("agent.tool_call", tool_call_id="tc1", title="Write src/orders.py", kind="edit", status="completed",
                 content=[DIFF])
    await r.finish(1)


async def test_initialize_then_session_load_replays_the_log_before_answering(api_pool, gateway, database, api, rec):
    async with world(api_pool, gateway, database, api, rec) as (r, proxy), Editor.bridge(proxy.url) as editor:
        await turn_1_done(r)
        init = await initialized(editor)
        assert init["protocolVersion"] == 1 and init["agentCapabilities"]["loadSession"] is True
        loaded = await editor.call("session/load", {"sessionId": r.task_id, "cwd": "/tmp", "mcpServers": []})
        kinds = [u["sessionUpdate"] for u in editor.updates]
        assert kinds[:4] == ["user_message_chunk", "agent_message_chunk", "agent_message_chunk", "tool_call"], kinds
        assert editor.said() == "Orders are built." and editor.said("user_message_chunk") == "build orders"
        [tool] = [u for u in editor.updates if u["sessionUpdate"] == "tool_call"]
        assert (tool["status"], tool["content"][0]["type"], tool["content"][0]["path"]) == ("completed", "diff", "src/refunds.py")
        modes = loaded["result"]["modes"]
        assert modes["currentModeId"] == "ask" and [m["id"] for m in modes["availableModes"]] == ["auto", "ask", "edits", "plan"]


async def test_a_new_session_starts_from_now_and_a_prompt_resolves_when_its_turn_finishes(api_pool, gateway, database,
                                                                                         api, rec):
    async with world(api_pool, gateway, database, api, rec) as (r, proxy), Editor.bridge(proxy.url, r.task_id) as editor:
        await turn_1_done(r)
        await initialized(editor)
        new = await editor.call("session/new", {"cwd": "/tmp", "mcpServers": []})
        assert new["result"]["sessionId"] == r.task_id
        prompt = editor.start("session/prompt", {"sessionId": r.task_id, "prompt": text("add refunds")})
        await r.start(2)
        await r.emit("user.message", 2, source="turn", actor="ana", text="add refunds")
        await r.link.send(Delta(turn_no=2, stream="m:2", kind="text", offset=0, text="Adding "))
        await editor.until(chunk("Adding "))
        await r.link.send(Delta(turn_no=2, stream="m:2", kind="text", offset=7, text="refunds"))
        await r.emit("agent.text", 2, stream="m:2", offset=0, text="Adding refunds", final=True)
        assert not prompt.done(), "the prompt spans the turn"
        await r.finish(2)
        assert (await prompt)["result"] == {"stopReason": "end_turn"}
        assert editor.said() == "Adding refunds", "deltas and the durable chunk merged once; turn 1 was not replayed"
        assert editor.said("user_message_chunk") == "", "the editor's own prompt is not echoed back"


async def test_cancel_interrupts_the_prompts_turn_and_it_stops_cancelled(api_pool, gateway, database, api, rec):
    async with world(api_pool, gateway, database, api, rec) as (r, proxy), Editor.bridge(proxy.url, r.task_id) as editor:
        await turn_1_done(r)
        await initialized(editor)
        await editor.call("session/new", {"cwd": "/tmp", "mcpServers": []})
        prompt = editor.start("session/prompt", {"sessionId": r.task_id, "prompt": text("[stub:slow] go")})
        await r.start(2)
        editor.notify("session/cancel", {"sessionId": r.task_id})
        dset = await r.desired(lambda d: d.turn is not None and d.turn.kind == "interrupt")
        assert dset.turn.turn_no == 2
        await r.finish(2, "interrupted")
        assert (await prompt)["result"] == {"stopReason": "cancelled"}


async def test_a_permission_round_trips_and_survives_a_reconnect_without_a_second_replay(api_pool, gateway, database,
                                                                                         api, rec):
    async with world(api_pool, gateway, database, api, rec) as (r, proxy), Editor.bridge(proxy.url) as editor:
        await initialized(editor)
        await editor.call("session/load", {"sessionId": r.task_id, "cwd": "/tmp", "mcpServers": []})
        await r.start(1)
        await r.emit("agent.text", stream="m:1", offset=0, text="I'll write it.")
        await r.emit("agent.tool_call", tool_call_id="tc1", title="Edit app.py", kind="edit", status="pending")
        await r.emit("request.opened", request_id="r-1", **PERMISSION)
        asked = await editor.until(lambda m: m.get("method") == "session/request_permission")
        assert [(o["optionId"], o["name"]) for o in asked["params"]["options"]] == [
            ("ok1", "Allow"), ("okA", "always allow edit `app.py`"), ("no1", "Reject")]
        assert asked["params"]["toolCall"]["toolCallId"] == "tc1"
        proxy.cut()
        await r.emit("agent.text", stream="m:1", offset=14, text=" Waiting on you.")
        await editor.until(chunk(" Waiting on you."), timeout=45)
        assert editor.said() == "I'll write it. Waiting on you.", "the reconnect replayed nothing the editor had"
        assert sum(m.get("method") == "session/request_permission" for m in editor.asked) == 1, "asked once"
        editor.reply(asked, {"outcome": {"outcome": "selected", "optionId": "okA"}})
        [answer] = (await r.desired(lambda d: bool(d.answers))).answers
        assert (answer.request_id, answer.option_id, answer.decision, answer.actor) == ("r-1", "okA", "allow_always", "ana")


async def test_session_new_needs_a_task(api_pool, gateway, database, api, rec):
    async with world(api_pool, gateway, database, api, rec) as (r, proxy), Editor.bridge(proxy.url) as editor:
        await initialized(editor)
        refused = await editor.call("session/new", {"cwd": "/tmp", "mcpServers": []})
        assert "name the task" in refused["error"]["message"]
        named = await editor.call("session/new", {"cwd": "/tmp", "mcpServers": [], "_meta": {"aidlc": {"task_id": r.task_id}}})
        assert named["result"]["sessionId"] == r.task_id


async def test_set_mode_configures_and_steering_joins_the_running_turn(api_pool, gateway, database, api, rec):
    async with world(api_pool, gateway, database, api, rec) as (r, proxy), Editor.bridge(proxy.url, r.task_id) as editor:
        await initialized(editor)
        await editor.call("session/new", {"cwd": "/tmp", "mcpServers": []})
        assert "result" in await editor.call("session/set_mode", {"sessionId": r.task_id, "modeId": "plan"})
        dset = await r.desired(lambda d: d.settings.rev == 1)
        assert dset.settings.settings.mode == "plan"
        await r.start(1)
        steered = await editor.call("_session/steering", {"sessionId": r.task_id, "prompt": text("use decimals")})
        assert "result" in steered, steered
        [steer] = (await r.desired(lambda d: bool(d.steers))).steers
        assert (steer.turn_no, steer.text, steer.actor) == (1, "use decimals", "ana")
        bad = await editor.call("session/set_mode", {"sessionId": r.task_id, "modeId": "yolo"})
        assert bad["error"]["code"] == -32602
