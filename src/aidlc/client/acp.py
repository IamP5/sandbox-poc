from __future__ import annotations

import asyncio
import logging
import uuid
from collections.abc import Coroutine
from dataclasses import dataclass
from typing import Any

import acp
import httpx
from acp import schema
from acp.core import AgentSideConnection
from acp.helpers import update_available_commands, update_current_mode

from aidlc.contracts import LIVE_CAPS, MODES, AgentKind, AgentToolCall, DiffContent, LiveCaps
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
REFUSED = -32000
STDIN_LIMIT = 16 * 1024 * 1024
MODE_TEXT = {"auto": "Nothing asks", "ask": "Edits, commands and fetches ask", "edits": "Edits run; commands and fetches ask",
             "plan": "Plans and changes nothing"}
STOP = {"succeeded": "end_turn", "interrupted": "cancelled"}
COMMANDS = [schema.AvailableCommand(name="take", description="Take control of this session from whoever drives it"),
            schema.AvailableCommand(name="release", description="Hand control back")]
STEERING = "session/steering"  # an ACP extension method: on the wire, _session/steering


@dataclass(frozen=True)
class NewTask:
    repo: str
    base_ref: str
    agent: str


def tool_fields(call: AgentToolCall) -> dict[str, Any]:
    content = [acp.tool_diff_content(c.path, c.new_text, c.old_text) if isinstance(c, DiffContent)
               else acp.tool_content(acp.text_block(c.text)) for c in call.content]
    status = {"awaiting_answer": "pending", "cancelled": "failed"}.get(call.status, call.status)
    return {"tool_call_id": call.tool_call_id, "title": call.title, "kind": call.kind, "status": status,
            "raw_input": call.input, "locations": [schema.ToolCallLocation(path=p) for p in call.locations],
            "content": content}


def prompt_text(blocks: list) -> str:
    parts = []
    for b in blocks:
        if isinstance(b, schema.TextContentBlock):
            parts.append(b.text)
        elif isinstance(b, schema.ResourceContentBlock):
            parts.append(b.uri)
        elif isinstance(b, schema.EmbeddedResourceContentBlock):
            r = b.resource
            parts.append(f"{r.uri}\n{r.text}" if isinstance(r, schema.TextResourceContents) and r.text else r.uri)
    return "\n".join(p for p in parts if p).strip()


class Bridge:
    """The editor's ACP agent: an acp.Agent whose session is an AIDLC task, driven over the live protocol."""

    def __init__(self, cfg: Config, task_id: str | None, new_task: NewTask | None, client_id: str) -> None:
        self.cfg, self.task_id, self.new_task, self.client_id = cfg, task_id, new_task, client_id
        self.conn: AgentSideConnection | None = None
        self.client: LiveClient | None = None
        self.session_id: str | None = None
        self.work: list[asyncio.Task] = []
        self.followups: set[asyncio.Task] = set()
        self.replay_history = False
        self.synced = asyncio.Event()
        self.ready = asyncio.Event()
        self.failed: str | None = None
        self.asked: set[str] = set()
        self.announced: set[str] = set()
        self.mine: set[int] = set()
        self.waiters: dict[int, asyncio.Future[str]] = {}
        self.ended: dict[int, str] = {}
        self.prompt_turn: int | None = None

    def on_connect(self, conn: AgentSideConnection) -> None:
        self.conn = conn

    # What the editor calls.

    async def initialize(self, protocol_version: int, **kwargs: Any) -> schema.InitializeResponse:
        return schema.InitializeResponse(
            protocol_version=PROTOCOL_VERSION,
            agent_capabilities=schema.AgentCapabilities(
                load_session=True,
                prompt_capabilities=schema.PromptCapabilities(image=False, audio=False, embedded_context=True),
                mcp_capabilities=schema.McpCapabilities(http=False, sse=False)),
            auth_methods=[], agent_info=schema.Implementation(name="aidlc", title="AIDLC", version="0.1.0"))

    async def authenticate(self, method_id: str, **kwargs: Any) -> None:
        return None

    async def new_session(self, cwd: str, **kwargs: Any) -> schema.NewSessionResponse:
        meta = kwargs.get("aidlc") or {}
        task_id = meta.get("task_id") or self.task_id
        caps = None
        if task_id:
            await self._attach(str(task_id), replay_history=False)
        elif self.new_task is None:
            raise acp.RequestError(INVALID_PARAMS, "name the task: `aidlc acp <task>`, or _meta.aidlc.task_id in "
                                                   "session/new; or start the bridge with --repo and --agent to begin "
                                                   "a new task")
        else:
            self.session_id = f"new-{uuid.uuid4().hex[:12]}"
            caps = LIVE_CAPS.get(AgentKind(self.new_task.agent))
        self._after_reply(self._opened())
        return schema.NewSessionResponse(session_id=self.session_id, modes=self._modes(caps),
                                         config_options=self._config_options(caps))

    async def load_session(self, cwd: str, session_id: str, **kwargs: Any) -> schema.LoadSessionResponse:
        await self._attach(session_id, replay_history=True)
        self._after_reply(self._opened())
        return schema.LoadSessionResponse(modes=self._modes(), config_options=self._config_options())

    async def prompt(self, prompt: list, session_id: str, **kwargs: Any) -> schema.PromptResponse:
        text = self._text(prompt)
        if text in ("/take", "/release"):
            await self._command(TakeControl() if text == "/take" else Release())
            await self._say("You have control." if text == "/take" else "Control released.")
            return schema.PromptResponse(stop_reason="end_turn")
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
            return schema.PromptResponse(stop_reason=await future)
        finally:
            self.waiters.pop(turn, None)
            if self.prompt_turn == turn:
                self.prompt_turn = None

    async def cancel(self, session_id: str, **kwargs: Any) -> None:
        if self.client is not None and self.prompt_turn is not None:
            receipt = await self.client.command(InterruptTurn(turn_no=self.prompt_turn))
            if not receipt.ok:
                await self._say(f"could not interrupt: {receipt.error}")

    async def set_session_mode(self, mode_id: str, session_id: str, **kwargs: Any) -> None:
        await self._command(Configure(mode=mode_id))

    async def set_config_option(self, config_id: str, session_id: str, value: str | bool,
                                **kwargs: Any) -> schema.SetSessionConfigOptionResponse:
        if config_id not in ("mode", "model"):
            raise acp.RequestError(INVALID_PARAMS, f"no config option {config_id}")
        await self._command(Configure(**{config_id: str(value)}))
        return schema.SetSessionConfigOptionResponse(config_options=self._config_options())

    async def ext_method(self, method: str, params: dict[str, Any]) -> dict[str, Any]:
        if method != STEERING:
            raise acp.RequestError.method_not_found(f"_{method}")
        await self._command(Send(text=self._text(schema.PromptRequest.model_validate(params).prompt), dispatch="steer"))
        return {}

    # The task.

    async def _create(self, text: str) -> int:
        assert self.new_task is not None
        body = {"labels": {"client": "aidlc-acp"}, "tasks": [{
            "key": f"acp-{uuid.uuid4().hex[:8]}", "repo": {"name": self.new_task.repo, "base_ref": self.new_task.base_ref},
            "instruction": text, "agent": {"kind": self.new_task.agent}, "interactive": True}]}
        async with httpx.AsyncClient(timeout=30) as http:
            r = await http.post(f"{self.cfg.server.rstrip('/')}/v1/runs", json=body,
                                headers={**self.cfg.headers(), "Idempotency-Key": uuid.uuid4().hex})
        if r.status_code != 201:
            raise acp.RequestError(REFUSED, f"the server refused the new task ({r.status_code}): {r.text[:300]}")
        task_id = r.json()["tasks"][0]["id"]
        session_id = self.session_id
        await self._attach(task_id, replay_history=False)
        self.ready.set()
        self.session_id = session_id
        await self._say(f"Started AIDLC task {task_id}. `aidlc attach {task_id}` follows it in a terminal.\n\n")
        return 1

    async def _attach(self, task_id: str, replay_history: bool) -> None:
        await self._detach()
        self.task_id, self.session_id, self.replay_history = task_id, task_id, replay_history
        self.synced.clear()
        self.ready.clear()
        self.failed = None
        self.client = LiveClient(self.cfg, task_id, self.client_id)
        self.work = [asyncio.create_task(self._run(self.client)), asyncio.create_task(self._consume(self.client))]
        done = asyncio.create_task(self.synced.wait())
        await asyncio.wait([done, self.work[0]], return_when=asyncio.FIRST_COMPLETED)
        if not done.done():
            done.cancel()
            raise acp.RequestError(REFUSED, self.failed or "the session socket closed before it caught up")

    def _after_reply(self, then: Coroutine[Any, Any, object]) -> None:
        """Runs `then` after the reply the current handler returns: the SDK queues that reply before a new task starts."""
        task = asyncio.ensure_future(then)
        self.followups.add(task)
        task.add_done_callback(self._followed)

    def _followed(self, task: asyncio.Task) -> None:
        self.followups.discard(task)
        if not task.cancelled() and (exc := task.exception()) is not None:
            log.error("a step after a reply failed", exc_info=exc)

    async def _opened(self) -> None:
        await self._update(update_available_commands(COMMANDS))
        self.ready.set()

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
                    future.set_exception(acp.RequestError(REFUSED, str(exc)))

    async def _consume(self, client: LiveClient) -> None:
        while True:
            change = await client.events.get()
            first_catch_up = getattr(change, "first_catch_up", False)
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
            if first_catch_up and not self.replay_history:
                continue
            for update in self._updates(change):
                await self._update(update)

    def _finished(self, change: TurnFinished) -> None:
        stop = STOP.get(change.status, "end_turn")
        self.ended[change.turn_no] = stop
        future = self.waiters.get(change.turn_no)
        if future is not None and not future.done():
            future.set_result(stop)

    def _updates(self, change) -> list:
        match change:
            case Text(kind="text"):
                return [acp.update_agent_message_text(change.added)]
            case Text(kind="thought"):
                return [acp.update_agent_thought_text(change.added)]
            case Tool():
                first = change.call.tool_call_id not in self.announced
                self.announced.add(change.call.tool_call_id)
                fields = tool_fields(change.call)
                return [schema.ToolCallStart(session_update="tool_call", **fields) if first
                        else schema.ToolCallProgress(session_update="tool_call_update", **fields)]
            case Plan():
                return [acp.update_plan(acp.plan_entry(e.content, priority=e.priority, status=e.status)
                                        for e in change.plan.entries)]
            case UserText():
                if change.turn_no in self.mine and change.message.source == "turn":
                    return []
                return [acp.update_user_message_text(change.message.text)]
            case Settings() if change.applied.applied:
                return [update_current_mode(change.applied.settings.mode)]
            case TurnFinished() if change.turn_no in self.mine and change.status not in STOP:
                reason = f": {change.reason}" if change.reason else ""
                return [acp.update_agent_message_text(f"\n\n[turn {change.turn_no} {change.status}{reason}]")]
            case Notice():
                return [acp.update_agent_message_text(f"\n\n[aidlc: {change.text}]\n\n")]
        return []

    async def _ask(self, request: RequestView) -> None:
        await self.ready.wait()
        client = self.client
        if client is None or request.request_id in self.asked:
            return
        self.asked.add(request.request_id)
        if request.kind == "question":
            await self._say(f"\n\n[aidlc: the agent asks \"{request.title}\": answer it in the AIDLC app]\n\n")
            return
        call = client.transcript.tools.get(request.tool_call_id or "")
        fields = tool_fields(call) if call else {"tool_call_id": request.tool_call_id or request.request_id,
                                                 "status": "pending"}
        options = [schema.PermissionOption(option_id=c.option.option_id, name=c.text, kind=c.option.kind)
                   for c in client.transcript.choices(request)]
        assert self.conn is not None
        try:
            result = await self.conn.request_permission(
                session_id=self.session_id, tool_call=schema.ToolCallUpdate(**{**fields, "title": request.title}),
                options=options)
        except (acp.RequestError, ConnectionError):
            return
        if not isinstance(result.outcome, schema.AllowedOutcome) or client is not self.client:
            return
        receipt = await client.command(AnswerRequest(request_id=request.request_id, option_id=result.outcome.option_id))
        if not receipt.ok and receipt.error != "already_answered":
            await self._say(f"\n\n[aidlc: the answer was refused: {receipt.error} {receipt.detail}]\n\n")

    async def _command(self, cmd):
        if self.client is None:
            raise acp.RequestError(INVALID_PARAMS, "no session: call session/new or session/load first")
        if self.failed:
            raise acp.RequestError(REFUSED, self.failed)
        receipt = await self.client.command(cmd)
        if not receipt.ok:
            t = self.client.transcript
            who = t.driver.actor if receipt.error == "not_driver" and t.driver and t.driver.actor else None
            hint = f"{who} drives this session; send /take to take control" if who else receipt.detail
            raise acp.RequestError(REFUSED, f"{receipt.error}: {hint}".rstrip(": "))
        return receipt

    async def _update(self, update) -> None:
        assert self.conn is not None and self.session_id is not None
        await self.conn.session_update(session_id=self.session_id, update=update)

    async def _say(self, text: str) -> None:
        await self._update(acp.update_agent_message_text(text))

    @staticmethod
    def _text(blocks: list) -> str:
        text = prompt_text(blocks)
        if not text:
            raise acp.RequestError(INVALID_PARAMS, "the prompt has no text")
        return text

    def _caps(self, caps: LiveCaps | None) -> LiveCaps | None:
        return caps or (self.client.transcript.caps if self.client else None)

    def _modes(self, caps: LiveCaps | None = None) -> schema.SessionModeState | None:
        t = self.client.transcript if self.client else None
        if (caps := self._caps(caps)) is None:
            return None
        return schema.SessionModeState(
            current_mode_id=t.settings.mode if t and t.settings else "ask",
            available_modes=[schema.SessionMode(id=m, name=m.capitalize(), description=MODE_TEXT[m])
                             for m in MODES if m in caps.modes])

    def _config_options(self, caps: LiveCaps | None = None) -> list[schema.SessionConfigOptionSelect]:
        t = self.client.transcript if self.client else None
        if (caps := self._caps(caps)) is None:
            return []
        mode = t.settings.mode if t and t.settings else "ask"
        options = [schema.SessionConfigOptionSelect(
            id="mode", name="Mode", category="mode", type="select", current_value=mode,
            options=[schema.SessionConfigSelectOption(value=m, name=m.capitalize()) for m in MODES if m in caps.modes])]
        models = t.applied.available_models if t and t.applied else ()
        if caps.model_switch and models:
            current = (t.settings.model if t.settings else None) or models[0]
            options.append(schema.SessionConfigOptionSelect(
                id="model", name="Model", category="model", type="select", current_value=current,
                options=[schema.SessionConfigSelectOption(value=m, name=m) for m in models]))
        return options


async def serve_stdio(cfg: Config, task_id: str | None, new_task: NewTask | None, client_id: str) -> int:
    bridge = Bridge(cfg, task_id, new_task, client_id)
    try:
        await acp.run_agent(bridge, stdio_buffer_limit_bytes=STDIN_LIMIT)
    finally:
        await bridge._detach()
    return 0
