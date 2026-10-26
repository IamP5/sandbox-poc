"""`aidlc acp <task>`: an ACP v1 agent on stdio for Zed and other ACP editors, bridged to aidlc.session.v1.

The editor spawns it as a custom agent. One ACP session is one AIDLC task. Toward the editor:

  initialize                 loadSession; the editor's fs and terminal are never called (the files live in the pod)
  session/new                attach from now: the task named on the command line or in _meta.aidlc.task_id, or a
                             new interactive task (--repo, --agent) created by the first prompt
  session/load               replay the task's durable log as session/update, then answer
  session/prompt             send a turn; answers with its stopReason once that turn finishes
  session/cancel             interrupt the prompt's turn
  _session/steering          steer the running turn
  session/set_mode, session/set_config_option   configure mode or model
  the agent's prompts        session/request_permission to the editor; its choice goes back as an answer

The socket reconnects with its cursor, so the editor never sees a second replay, and a permission request it is
showing stays open across the drop.
"""
from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import sys
import uuid
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Any

import httpx
from pydantic import ValidationError

from aidlc.contracts import LIVE_CAPS, MODES, AgentKind, AgentToolCall, DiffContent, LiveCaps, TextContent
from aidlc.live_protocol import AnswerRequest, Configure, InterruptTurn, Release, RequestView, Send, TakeControl

from .config import Config
from .connection import ClientError, LiveClient
from .transcript import (
    Caught,
    Notice,
    Phase,
    Plan,
    Prompt,
    Settings,
    Text,
    Tool,
    TurnFinished,
    UserText,
)

log = logging.getLogger("aidlc.client.acp")
PROTOCOL_VERSION = 1
INVALID_PARAMS = -32602
METHOD_NOT_FOUND = -32601
REFUSED = -32000
MODE_TEXT = {"auto": "Nothing asks", "ask": "Edits, commands and fetches ask", "edits": "Edits run; commands and fetches ask",
             "plan": "Plans and changes nothing"}
STOP = {"succeeded": "end_turn", "interrupted": "cancelled"}
COMMANDS = [{"name": "take", "description": "Take control of this session from whoever drives it"},
            {"name": "release", "description": "Hand control back"}]


class AcpError(Exception):
    def __init__(self, code: int, message: str) -> None:
        super().__init__(message)
        self.code, self.message = code, message


class Peer:
    """Newline-delimited JSON-RPC 2.0 over stdio, both directions."""

    def __init__(self, reader: asyncio.StreamReader, write: Callable[[bytes], None],
                 on_request: Callable[[str, dict], Awaitable[Any]], on_notify: Callable[[str, dict], Awaitable[None]]) -> None:
        self.reader, self.write = reader, write
        self.on_request, self.on_notify = on_request, on_notify
        self.calls: dict[int, asyncio.Future] = {}
        self.next = 0
        self.tasks: set[asyncio.Task] = set()

    def send(self, obj: dict) -> None:
        self.write(json.dumps(obj).encode() + b"\n")

    async def notify(self, method: str, params: dict) -> None:
        self.send({"jsonrpc": "2.0", "method": method, "params": params})

    async def request(self, method: str, params: dict) -> Any:
        self.next += 1
        future = asyncio.get_running_loop().create_future()
        self.calls[self.next] = future
        self.send({"jsonrpc": "2.0", "id": self.next, "method": method, "params": params})
        return await future

    async def serve(self) -> None:
        while raw := await self.reader.readline():
            try:
                msg = json.loads(raw)
            except ValueError:
                self.send({"jsonrpc": "2.0", "id": None, "error": {"code": -32700, "message": "parse error"}})
                continue
            method, mid = msg.get("method"), msg.get("id")
            if method is None:
                future = self.calls.pop(mid, None)
                if future is not None and not future.done():
                    if "error" in msg:
                        future.set_exception(AcpError(msg["error"].get("code", -32603), msg["error"].get("message", "")))
                    else:
                        future.set_result(msg.get("result"))
                continue
            task = asyncio.create_task(self._handle(mid, method, msg.get("params") or {}))
            self.tasks.add(task)
            task.add_done_callback(self.tasks.discard)

    async def _handle(self, mid: object, method: str, params: dict) -> None:
        if mid is None:
            with contextlib.suppress(AcpError):
                await self.on_notify(method, params)
            return
        try:
            self.send({"jsonrpc": "2.0", "id": mid, "result": await self.on_request(method, params)})
        except AcpError as exc:
            self.send({"jsonrpc": "2.0", "id": mid, "error": {"code": exc.code, "message": exc.message}})
        except ValidationError as exc:
            self.send({"jsonrpc": "2.0", "id": mid, "error": {"code": INVALID_PARAMS, "message": str(exc)[:300]}})
        except Exception as exc:  # one bad call must not take the bridge down
            log.exception("%s failed", method)
            self.send({"jsonrpc": "2.0", "id": mid, "error": {"code": -32603, "message": f"{type(exc).__name__}: {exc}"}})


@dataclass(frozen=True)
class NewTask:
    repo: str
    base_ref: str
    agent: str


def tool_update(call: AgentToolCall) -> dict:
    content = []
    for c in call.content:
        if isinstance(c, DiffContent):
            content.append({"type": "diff", "path": c.path, "oldText": c.old_text, "newText": c.new_text})
        elif isinstance(c, TextContent):
            content.append({"type": "content", "content": {"type": "text", "text": c.text}})
    status = {"awaiting_answer": "pending", "cancelled": "failed"}.get(call.status, call.status)
    return {"toolCallId": call.tool_call_id, "title": call.title, "kind": call.kind, "status": status,
            "rawInput": call.input, "locations": [{"path": p} for p in call.locations], "content": content}


def prompt_text(blocks: list) -> str:
    parts = []
    for b in blocks or ():
        if not isinstance(b, dict):
            continue
        if b.get("type") == "text":
            parts.append(str(b.get("text", "")))
        elif b.get("type") == "resource_link":
            parts.append(str(b.get("uri", "")))
        elif b.get("type") == "resource" and isinstance(b.get("resource"), dict):
            r = b["resource"]
            parts.append(f"{r.get('uri', '')}\n{r.get('text', '')}" if r.get("text") else str(r.get("uri", "")))
    return "\n".join(p for p in parts if p).strip()


class Bridge:
    def __init__(self, cfg: Config, task_id: str | None, new_task: NewTask | None, client_id: str) -> None:
        self.cfg, self.task_id, self.new_task, self.client_id = cfg, task_id, new_task, client_id
        self.peer: Peer | None = None
        self.client: LiveClient | None = None
        self.session_id: str | None = None
        self.work: list[asyncio.Task] = []
        self.history = False  # forward the first catch-up (session/load), or start from now (session/new)
        self.synced = asyncio.Event()
        self.ready = asyncio.Event()  # the session/new or session/load answer is out; prompts may go to the editor
        self.failed: str | None = None
        self.asked: set[str] = set()
        self.announced: set[str] = set()
        self.mine: set[int] = set()
        self.waiters: dict[int, asyncio.Future[str]] = {}
        self.ended: dict[int, str] = {}
        self.prompt_turn: int | None = None

    # ------------------------------------------------------------------ editor -> bridge

    async def on_request(self, method: str, params: dict) -> Any:
        match method:
            case "initialize":
                return {"protocolVersion": PROTOCOL_VERSION,
                        "agentCapabilities": {"loadSession": True,
                                              "promptCapabilities": {"image": False, "audio": False, "embeddedContext": True},
                                              "mcpCapabilities": {"http": False, "sse": False}},
                        "authMethods": [], "agentInfo": {"name": "aidlc", "title": "AIDLC", "version": "0.1.0"}}
            case "authenticate":
                return {}
            case "session/new":
                return await self._new(params)
            case "session/load":
                task_id = str(params.get("sessionId", ""))
                await self._attach(task_id, history=True)
                return self._session_info(with_id=False)
            case "session/prompt":
                return await self._prompt(params)
            case "_session/steering":
                await self._command(Send(text=self._text(params), dispatch="steer"))
                return {}
            case "session/set_mode":
                await self._command(Configure(mode=str(params.get("modeId"))))
                return {}
            case "session/set_config_option":
                key, value = params.get("configId"), str(params.get("value"))
                if key not in ("mode", "model"):
                    raise AcpError(INVALID_PARAMS, f"no config option {key}")
                await self._command(Configure(**{key: value}))
                return {"configOptions": self._config_options()}
        raise AcpError(METHOD_NOT_FOUND, f"method not found: {method}")

    async def on_notify(self, method: str, params: dict) -> None:
        if method == "session/cancel" and self.client is not None and self.prompt_turn is not None:
            receipt = await self.client.command(InterruptTurn(turn_no=self.prompt_turn))
            if not receipt.ok:
                await self._say(f"could not interrupt: {receipt.error}")

    async def _new(self, params: dict) -> dict:
        meta = (params.get("_meta") or {}).get("aidlc") or {}
        task_id = meta.get("task_id") or self.task_id
        if task_id:
            await self._attach(str(task_id), history=False)
            return self._session_info(with_id=True)
        if self.new_task is None:
            raise AcpError(INVALID_PARAMS, "name the task: `aidlc acp <task>`, or _meta.aidlc.task_id in session/new; "
                                           "or start the bridge with --repo and --agent to begin a new task")
        self.session_id = f"new-{uuid.uuid4().hex[:12]}"
        info = self._session_info(with_id=True, caps=LIVE_CAPS.get(AgentKind(self.new_task.agent)))
        asyncio.get_running_loop().call_soon(self.ready.set)
        return info

    async def _prompt(self, params: dict) -> dict:
        text = self._text(params)
        if text in ("/take", "/release"):
            await self._command(TakeControl() if text == "/take" else Release())
            await self._say("You have control." if text == "/take" else "Control released.")
            return {"stopReason": "end_turn"}
        if self.client is None and self.new_task is not None:
            turn = await self._create(text)
        else:
            receipt = await self._command(Send(text=text, dispatch="queue"))
            turn = receipt.turn_no
        self.mine.add(turn)
        self.prompt_turn = turn
        future = self.waiters.setdefault(turn, asyncio.get_running_loop().create_future())
        if turn in self.ended and not future.done():
            future.set_result(self.ended[turn])
        try:
            return {"stopReason": await future}
        finally:
            self.waiters.pop(turn, None)
            if self.prompt_turn == turn:
                self.prompt_turn = None

    async def _create(self, text: str) -> int:
        """The first prompt of a new session starts the task; its text is turn 1."""
        assert self.new_task is not None
        body = {"labels": {"client": "aidlc-acp"}, "tasks": [{
            "key": f"acp-{uuid.uuid4().hex[:8]}", "repo": {"name": self.new_task.repo, "base_ref": self.new_task.base_ref},
            "instruction": text, "agent": {"kind": self.new_task.agent}, "interactive": True}]}
        async with httpx.AsyncClient(timeout=30) as http:
            r = await http.post(f"{self.cfg.server.rstrip('/')}/v1/runs", json=body,
                                headers={**self.cfg.headers(), "Idempotency-Key": uuid.uuid4().hex})
        if r.status_code != 201:
            raise AcpError(REFUSED, f"the server refused the new task ({r.status_code}): {r.text[:300]}")
        task_id = r.json()["tasks"][0]["id"]
        session_id = self.session_id
        await self._attach(task_id, history=False)
        self.session_id = session_id
        await self._say(f"Started AIDLC task {task_id}. `aidlc attach {task_id}` follows it in a terminal.\n\n")
        return 1

    # ------------------------------------------------------------------ the session socket

    async def _attach(self, task_id: str, history: bool) -> None:
        await self._detach()
        self.task_id, self.session_id, self.history = task_id, task_id, history
        self.synced.clear()
        self.ready.clear()
        self.failed = None
        self.client = LiveClient(self.cfg, task_id, self.client_id)
        self.work = [asyncio.create_task(self._run(self.client)), asyncio.create_task(self._consume(self.client))]
        done = asyncio.create_task(self.synced.wait())
        await asyncio.wait([done, self.work[0]], return_when=asyncio.FIRST_COMPLETED)
        if not done.done():
            done.cancel()
            raise AcpError(REFUSED, self.failed or "the session socket closed before it caught up")
        # Runs after the caller's answer is written: Peer sends the result before this task yields again.
        asyncio.get_running_loop().call_soon(self.ready.set)

    async def _detach(self) -> None:
        if self.client is not None:
            await self.client.stop()
        for task in self.work:
            task.cancel()
        self.work = []
        self.client = None

    async def _run(self, client: LiveClient) -> None:
        try:
            await client.run()
        except ClientError as exc:
            self.failed = str(exc)
            for future in self.waiters.values():
                if not future.done():
                    future.set_exception(AcpError(REFUSED, str(exc)))

    async def _consume(self, client: LiveClient) -> None:
        while True:
            change = await client.events.get()
            history = getattr(change, "history", False)
            if isinstance(change, Caught):
                self.synced.set()
                continue
            if isinstance(change, Prompt):
                if change.pending:
                    asyncio.ensure_future(self._ask(change.request))
                continue
            if isinstance(change, TurnFinished):
                self._finished(change)
            elif isinstance(change, Phase) and change.terminal:
                for future in self.waiters.values():
                    if not future.done():
                        future.set_result("end_turn")
            if history and not self.history:
                continue
            for update in self._updates(change):
                await self.peer.notify("session/update", {"sessionId": self.session_id, "update": update})

    def _finished(self, change: TurnFinished) -> None:
        stop = STOP.get(change.status, "end_turn")
        self.ended[change.turn_no] = stop
        future = self.waiters.get(change.turn_no)
        if future is not None and not future.done():
            future.set_result(stop)

    def _updates(self, change) -> list[dict]:
        match change:
            case Text(kind="text" | "thought"):
                kind = "agent_message_chunk" if change.kind == "text" else "agent_thought_chunk"
                return [{"sessionUpdate": kind, "content": {"type": "text", "text": change.added}}]
            case Tool():
                first = change.call.tool_call_id not in self.announced
                self.announced.add(change.call.tool_call_id)
                return [{"sessionUpdate": "tool_call" if first else "tool_call_update", **tool_update(change.call)}]
            case Plan():
                return [{"sessionUpdate": "plan", "entries": [e.model_dump() for e in change.plan.entries]}]
            case UserText():
                if change.turn_no in self.mine and change.message.source == "turn":
                    return []  # the editor shows its own prompt already
                return [{"sessionUpdate": "user_message_chunk", "content": {"type": "text", "text": change.message.text}}]
            case Settings() if change.applied.applied:
                return [{"sessionUpdate": "current_mode_update", "currentModeId": change.applied.settings.mode}]
            case TurnFinished() if change.turn_no in self.mine and change.status not in STOP:
                reason = f": {change.reason}" if change.reason else ""
                return [self._chunk(f"\n\n[turn {change.turn_no} {change.status}{reason}]")]
            case Notice():
                return [self._chunk(f"\n\n[aidlc: {change.text}]\n\n")]
        return []

    @staticmethod
    def _chunk(text: str) -> dict:
        return {"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": text}}

    async def _ask(self, request: RequestView) -> None:
        """One session/request_permission per request, whatever the reconnects: the editor's dialog stays open."""
        await self.ready.wait()
        client = self.client
        if client is None or request.request_id in self.asked:
            return
        self.asked.add(request.request_id)
        if request.kind == "question":
            await self._say(f"\n\n[aidlc: the agent asks \"{request.title}\": answer it in the AIDLC app]\n\n")
            return
        call = client.transcript.tools.get(request.tool_call_id or "")
        tool = tool_update(call) if call else {"toolCallId": request.tool_call_id or request.request_id,
                                               "title": request.title, "status": "pending"}
        tool["title"] = request.title
        options = [{"optionId": c.option.option_id, "name": c.text, "kind": c.option.kind}
                   for c in client.transcript.choices(request)]
        try:
            result = await self.peer.request("session/request_permission",
                                             {"sessionId": self.session_id, "toolCall": tool, "options": options})
        except AcpError:
            return
        outcome = (result or {}).get("outcome") or {}
        if outcome.get("outcome") != "selected" or client is not self.client:
            return  # cancelled: the turn's end resolves the request
        receipt = await client.command(AnswerRequest(request_id=request.request_id, option_id=str(outcome.get("optionId"))))
        if not receipt.ok and receipt.error != "already_answered":
            await self._say(f"\n\n[aidlc: the answer was refused: {receipt.error} {receipt.detail}]\n\n")

    # ------------------------------------------------------------------ helpers

    async def _command(self, cmd):
        if self.client is None:
            raise AcpError(INVALID_PARAMS, "no session: call session/new or session/load first")
        if self.failed:
            raise AcpError(REFUSED, self.failed)
        receipt = await self.client.command(cmd)
        if not receipt.ok:
            t = self.client.transcript
            who = t.driver.actor if receipt.error == "not_driver" and t.driver and t.driver.actor else None
            hint = f"{who} drives this session; send /take to take control" if who else receipt.detail
            raise AcpError(REFUSED, f"{receipt.error}: {hint}".rstrip(": "))
        return receipt

    async def _say(self, text: str) -> None:
        await self.peer.notify("session/update", {"sessionId": self.session_id, "update": self._chunk(text)})

    @staticmethod
    def _text(params: dict) -> str:
        text = prompt_text(params.get("prompt") or [])
        if not text:
            raise AcpError(INVALID_PARAMS, "the prompt has no text")
        return text

    def _session_info(self, with_id: bool, caps: LiveCaps | None = None) -> dict:
        t = self.client.transcript if self.client else None
        caps = caps or (t.caps if t else None)
        info: dict = {"sessionId": self.session_id} if with_id else {}
        if caps is not None:
            mode = t.settings.mode if t and t.settings else "ask"
            info["modes"] = {"currentModeId": mode, "availableModes": [
                {"id": m, "name": m.capitalize(), "description": MODE_TEXT[m]} for m in MODES if m in caps.modes]}
            info["configOptions"] = self._config_options(caps)
        asyncio.get_running_loop().call_soon(
            lambda: asyncio.ensure_future(self.peer.notify("session/update", {"sessionId": self.session_id, "update": {
                "sessionUpdate": "available_commands_update", "availableCommands": COMMANDS}})))
        return info

    def _config_options(self, caps: LiveCaps | None = None) -> list[dict]:
        t = self.client.transcript if self.client else None
        caps = caps or (t.caps if t else None)
        if caps is None:
            return []
        mode = t.settings.mode if t and t.settings else "ask"
        options = [{"id": "mode", "name": "Mode", "category": "mode", "type": "select", "currentValue": mode,
                    "options": [{"value": m, "name": m.capitalize()} for m in MODES if m in caps.modes]}]
        models = t.applied.available_models if t and t.applied else ()
        if caps.model_switch and models:
            current = (t.settings.model if t.settings else None) or models[0]
            options.append({"id": "model", "name": "Model", "category": "model", "type": "select", "currentValue": current,
                            "options": [{"value": m, "name": m} for m in models]})
        return options


async def serve_stdio(cfg: Config, task_id: str | None, new_task: NewTask | None, client_id: str) -> int:
    loop = asyncio.get_running_loop()
    reader = asyncio.StreamReader(limit=16 * 1024 * 1024)
    await loop.connect_read_pipe(lambda: asyncio.StreamReaderProtocol(reader), sys.stdin)
    out = sys.stdout.buffer

    def write(data: bytes) -> None:
        out.write(data)
        out.flush()

    bridge = Bridge(cfg, task_id, new_task, client_id)
    bridge.peer = Peer(reader, write, bridge.on_request, bridge.on_notify)
    try:
        await bridge.peer.serve()
    finally:
        await bridge._detach()
    return 0
