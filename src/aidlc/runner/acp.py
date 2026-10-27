from __future__ import annotations

import asyncio
import contextlib
import ctypes
import json
import logging
import os
import re
import shutil
import signal
import sys
from collections import deque
from collections.abc import Awaitable, Callable, Coroutine, Iterator, Mapping
from dataclasses import dataclass
from types import MappingProxyType
from typing import Any, Literal, TypeVar, get_args

import acp
from acp import schema
from acp.core import ClientSideConnection
from pydantic import BaseModel, ValidationError

from aidlc.contracts import (
    AgentCommand,
    AgentCommands,
    AgentModeChanged,
    AgentPlan,
    AgentSessionInfo,
    AgentToolCall,
    DiffContent,
    EventType,
    LiveSettings,
    Mode,
    PlanEntry,
    RequestOption,
    TextContent,
    ToolKind,
)

from .dialects import AgentInfra, Dialect, SessionContext
from .permissions import AgentRequest, Reply

log = logging.getLogger("aidlc.runner")

PROTOCOL_VERSION = 1
KILL_GRACE_S = 10.0
LINE_LIMIT = 32 * 1024 * 1024  # tool results can make a single JSONL line large
INIT_TIMEOUT_S = 60.0
AGENT_RPC_TIMEOUT_S = 30.0
INTERNAL_ERROR = -32603
MAX_DIFF_SIDE = 64 * 1024
MAX_OUTPUT = 16_000
CLIENT_CAPABILITIES = schema.ClientCapabilities(
    fs=schema.FileSystemCapabilities(read_text_file=False, write_text_file=False), terminal=False,
    elicitation=schema.ElicitationCapabilities(form=schema.ElicitationFormCapabilities()))
CLIENT_INFO = schema.Implementation(name="aidlc-runner", version="1")
TOOL_KINDS = frozenset(get_args(ToolKind))
StopReason = Literal["end_turn", "max_tokens", "max_turn_requests", "refusal", "cancelled"]
# The session/update kinds this SDK parses. It drops any other with a log line of its own, so the wire names one.
KNOWN_UPDATES = frozenset(get_args(c.model_fields["session_update"].annotation)[0]
                          for c in get_args(schema.SessionNotification.model_fields["update"].annotation))
PR_SET_PDEATHSIG = 1
PR_SET_DUMPABLE = 4
# JSON can escape half a UTF-16 surrogate pair, as a JS agent does when it cuts a string mid-pair. That is no text:
# no constrained str field validates it and UTF-8 cannot carry it, so it becomes U+FFFD as the message is read.
LONE_SURROGATE = re.compile("[\ud800-\udfff]")
T = TypeVar("T")


def killpg(pid: int, sig: int) -> None:
    with contextlib.suppress(ProcessLookupError, PermissionError):
        os.killpg(pid, sig)


def _summarize(value: object) -> str:
    if isinstance(value, dict):
        for key in ("command", "file_path", "path", "pattern", "url", "query"):
            if isinstance(value.get(key), str):
                return value[key]
    return str(value)[:200]


def _prctl(option: int, arg: int) -> None:
    if sys.platform.startswith("linux"):
        ctypes.CDLL(None, use_errno=True).prctl(option, arg, 0, 0, 0)


def make_undumpable() -> None:
    """The agent runs as our uid. Undumpable, it cannot read /proc/<runner>/environ, which holds AIDLC_LINK_KEY."""
    _prctl(PR_SET_DUMPABLE, 0)


def _die_with_parent() -> None:
    _prctl(PR_SET_PDEATHSIG, signal.SIGKILL)


def _text(value: object) -> object:
    if isinstance(value, str):
        return LONE_SURROGATE.sub("�", value)
    if isinstance(value, dict):
        return {_text(k): _text(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_text(v) for v in value]
    return value


class RpcError(Exception):
    """The agent answered a call with an error."""

    def __init__(self, code: int, message: str, data: object = None) -> None:
        super().__init__(message)
        self.code, self.message, self.data = code, message, data

    @classmethod
    def of(cls, exc: acp.RequestError) -> RpcError:
        message = str(exc)
        if isinstance(exc.data, str) and exc.data:  # Kiro says "Internal error" and puts what failed in data
            message = f"{message}: {exc.data}"
        return cls(exc.code, message, exc.data)

    @property
    def status(self) -> int | None:
        status = self.data.get("api_error_status") if isinstance(self.data, dict) else None
        return status if isinstance(status, int) else None


class AgentExited(Exception):
    ...


class Wire:
    """The SDK connection's transport: newline-delimited JSON over the agent's stdio. Ours, not the SDK's stdio
    framing, so a line over LINE_LIMIT, a line that is not JSON or an update kind the SDK cannot parse is dropped with
    a log line, a lone surrogate is repaired, and a write to a dead agent fails at once instead of queueing."""

    def __init__(self, proc: asyncio.subprocess.Process) -> None:
        assert proc.stdin is not None and proc.stdout is not None
        self._stdin, self._stdout = proc.stdin, proc.stdout

    async def send(self, message: dict[str, Any]) -> None:
        self._stdin.write(json.dumps(message).encode() + b"\n")
        await self._stdin.drain()

    async def receive(self) -> dict[str, Any] | None:
        while True:
            try:
                raw = await self._stdout.readline()
            except ValueError:  # one line over LINE_LIMIT; the reader drops it and carries on
                log.warning("dropping a line from the agent over %d bytes", LINE_LIMIT)
                continue
            if not raw:
                return None
            try:
                msg = _text(json.loads(raw))
            except ValueError:
                log.warning("agent wrote a line that is not JSON")
                continue
            if not isinstance(msg, dict):
                continue
            update = (msg.get("params") or {}).get("update") if msg.get("method") == "session/update" else None
            if isinstance(update, dict) and update.get("sessionUpdate") not in KNOWN_UPDATES:
                log.warning("dropping a session/update of a kind ACP %s cannot read: %s",
                            acp.PROTOCOL_VERSION, update.get("sessionUpdate"))
                continue
            return msg

    async def close(self) -> None:
        self._stdin.close()


@dataclass(frozen=True)
class TextChunk:
    kind: Literal["text", "thought"]
    text: str
    message_id: str | None = None


@dataclass(frozen=True)
class ToolUpdate:
    call: AgentToolCall


@dataclass(frozen=True)
class UsageUpdate:
    data: dict


@dataclass(frozen=True)
class AgentEvent:
    """An update the runner emits as is: its event type and payload."""

    type: EventType
    payload: BaseModel


AgentUpdate = TextChunk | ToolUpdate | UsageUpdate | AgentEvent
OnUpdate = Callable[[AgentUpdate], None]
OnRequest = Callable[[AgentRequest], Awaitable[Reply]]
Learn = Callable[[Mapping[str, str]], None]


@dataclass(frozen=True)
class PromptResult:
    stop: StopReason | None = None
    error: RpcError | None = None


@dataclass(frozen=True)
class Applied:
    applied: bool
    reason: str = ""
    available_modes: tuple[Mode, ...] = ()
    available_models: tuple[str, ...] = ()


def _no_session(exc: RpcError | TimeoutError) -> AgentInfra:
    what = exc.message if isinstance(exc, RpcError) else f"no answer in {AGENT_RPC_TIMEOUT_S:g}s"
    return AgentInfra(f"the agent did not start a session: {what}"[:500])


def _tool_content(block: BaseModel) -> DiffContent | TextContent | None:
    if isinstance(block, schema.FileEditToolCallContent):
        old, new = block.old_text, block.new_text
        cut = (old is not None and len(old) > MAX_DIFF_SIDE) or len(new) > MAX_DIFF_SIDE
        return DiffContent(path=block.path, old_text=old[:MAX_DIFF_SIDE] if old is not None else None,
                           new_text=new[:MAX_DIFF_SIDE], truncated=cut)
    if isinstance(block, schema.ContentToolCallContent) and isinstance(block.content, schema.TextContentBlock):
        return TextContent(text=block.content.text[:MAX_OUTPUT])
    return None


def _tool_output(u: schema.ToolCallStart | schema.ToolCallProgress | schema.ToolCallUpdate) -> str | None:
    raw = u.raw_output
    if raw is None:
        texts = [c.content.text for c in u.content or () if isinstance(c, schema.ContentToolCallContent)
                 and isinstance(c.content, schema.TextContentBlock)]
        raw = "\n".join(texts) if texts else None
    if raw is None:
        return None
    return (raw if isinstance(raw, str) else json.dumps(raw))[-MAX_OUTPUT:]


def _options(options: list[schema.PermissionOption]) -> tuple[RequestOption, ...]:
    return tuple(RequestOption(option_id=o.option_id, kind=o.kind, label=o.name) for o in options)


def _option_values(option: BaseModel | None) -> tuple[str, ...]:
    if not isinstance(option, schema.SessionConfigOptionSelect):
        return ()
    choices = [c for o in option.options for c in (o.options if isinstance(o, schema.SessionConfigSelectGroup) else (o,))]
    return tuple(c.value for c in choices)


class AcpDriver:
    """One agent process and its ACP session. It is the connection's acp.Client: session_update, request_permission
    and create_elicitation are what the agent calls."""

    def __init__(self, dialect: Dialect, ctx: SessionContext, on_update: OnUpdate, on_request: OnRequest, *,
                 learn: Learn) -> None:
        self.dialect = dialect
        self.ctx = ctx
        self._learn = learn
        self.session_id: str | None = None
        self.settings: LiveSettings | None = None
        self.prompting = asyncio.Event()
        self._on_update = on_update
        self._on_request = on_request
        self._proc: asyncio.subprocess.Process | None = None
        self._conn: ClientSideConnection | None = None
        self._stderr: deque[str] = deque(maxlen=40)
        self._stderr_task: asyncio.Task | None = None
        self._followups: set[asyncio.Task] = set()
        self._loads = False
        self._loading = False
        self._modes: tuple[str, ...] = ()
        self._config: dict[str, BaseModel] = {}
        self._tools: dict[str, AgentToolCall] = {}
        self._commands: AgentCommands | None = None

    @property
    def alive(self) -> bool:
        return self._proc is not None and self._proc.returncode is None

    def stderr_tail(self) -> str:
        return "".join(self._stderr)

    async def start(self, settings: LiveSettings) -> Applied:
        await self._spawn()
        try:
            await self._new_session()
            return await self.configure(settings)
        except (RpcError, TimeoutError) as exc:
            raise _no_session(exc) from None

    async def restart(self) -> bool:
        await self._kill()
        await self._spawn()
        try:
            reloaded = False
            if self.dialect.caps.reload and self._loads and self.session_id is not None:
                reloaded = await self._load()
            if not reloaded:
                await self._new_session()
        except (RpcError, TimeoutError) as exc:
            raise _no_session(exc) from None
        if self.settings is not None:
            with contextlib.suppress(RpcError, TimeoutError):
                await self.configure(self.settings)
        return reloaded

    async def prompt(self, text: str, turn_no: int) -> PromptResult:
        conn = self._live_conn()
        self._tools.clear()
        call = asyncio.ensure_future(conn.prompt(session_id=self.session_id, prompt=[acp.text_block(text)],
                                                 aidlc={"turn_no": turn_no}))
        await asyncio.sleep(0)  # the prompt's first step writes it, so a steer let through below follows it
        self.prompting.set()
        try:
            with self._answer():
                result = await call
        except RpcError as exc:
            return PromptResult(error=exc)
        finally:
            self.prompting.clear()
        return PromptResult(stop=result.stop_reason)

    async def steer(self, text: str) -> bool:
        if self.dialect.steer_method is None or not self.prompting.is_set() or self._conn is None:
            return False
        try:
            await self._call(self._conn.ext_method(self.dialect.steer_method, {
                "sessionId": self.session_id, "prompt": [{"type": "text", "text": text}]}))
        except (RpcError, AgentExited, TimeoutError):
            return False
        return True

    async def cancel(self) -> None:
        if self.alive and self._conn is not None:
            with contextlib.suppress(AgentExited, TimeoutError):
                await self._call(self._conn.cancel(session_id=self.session_id))

    async def configure(self, settings: LiveSettings) -> Applied:
        conn = self._live_conn()
        self.settings = settings
        d, reasons = self.dialect, []
        native = d.native_mode.get(settings.mode)
        if native is None or (d.mode_via == "set_mode" and self._modes and native not in self._modes):
            reasons.append(f"mode {settings.mode} is not offered by the agent")
        else:
            try:
                if d.mode_via == "set_mode":
                    await self._call(conn.set_session_mode(session_id=self.session_id, mode_id=native))
                else:
                    await self._set_option(d.mode_config_id or "mode", native)
                for option_id, value in d.mode_extras.get(settings.mode, {}).items():
                    await self._set_option(option_id, value)
            except RpcError as exc:
                if self.prompting.is_set():
                    raise
                reasons.append(f"mode {settings.mode}: {exc.message}")
        if settings.model is not None:
            offered = _option_values(self._config.get(d.model_config_id or ""))
            if d.model_config_id is None:
                reasons.append("the agent cannot switch models")
            elif offered and settings.model not in offered:
                reasons.append(f"model {settings.model} is not offered by the agent")
            else:
                try:
                    await self._set_option(d.model_config_id, settings.model)
                except RpcError as exc:
                    if self.prompting.is_set():
                        raise
                    reasons.append(f"model {settings.model}: {exc.message}")
        modes = tuple(m for m, n in d.native_mode.items() if not self._modes or n in self._modes)
        return Applied(not reasons, "; ".join(reasons), modes, _option_values(self._config.get(d.model_config_id or "")))

    async def close(self) -> None:
        if self._proc is None:
            return
        if self.alive:
            killpg(self._proc.pid, signal.SIGTERM)
            try:
                await asyncio.wait_for(self._proc.wait(), KILL_GRACE_S)
            except TimeoutError:
                pass
        await self._kill()

    # The agent's calls into this client.

    async def session_update(self, session_id: str, update: BaseModel, **kwargs: Any) -> None:
        if not self._loading and (on := UPDATES.get(type(update))) is not None:
            on(self, update)

    async def request_permission(self, options: list[schema.PermissionOption], session_id: str,
                                 tool_call: schema.ToolCallUpdate, **kwargs: Any) -> schema.RequestPermissionResponse:
        call = self._merge_tool(tool_call)
        req = AgentRequest("permission", call.title, call.kind, call.tool_call_id, _options(options),
                           rule_prefix=self.dialect.rule_key(call))
        reply = await self._on_request(req)
        outcome = (schema.AllowedOutcome(outcome="selected", option_id=reply.option_id or "")
                   if reply.outcome == "selected" else schema.DeniedOutcome(outcome="cancelled"))
        meta = None
        if reply.reason and self.dialect.caps.deny_reason == "native":
            meta = {"aidlc": {"reason": reply.reason}}
        elif reply.reason and self.dialect.caps.deny_reason == "steer":
            self._after_reply(self.steer(f"{call.title} was denied: {reply.reason}"))
        return schema.RequestPermissionResponse(outcome=outcome, field_meta=meta)

    async def create_elicitation(self, message: str, mode: BaseModel, **kwargs: Any) -> BaseModel:
        requested = getattr(mode, "requested_schema", None)
        req = AgentRequest("question", message, question_schema=requested.model_dump(
            mode="json", by_alias=True, exclude_none=True) if requested is not None else None)
        reply = await self._on_request(req)
        if reply.outcome == "accepted":
            return schema.AcceptElicitationResponse(action="accept", content=reply.values or {})
        if reply.outcome == "declined":
            return schema.DeclineElicitationResponse(action="decline")
        return schema.CancelElicitationResponse(action="cancel")

    # Updates, by kind: see UPDATES.

    def _chunk(self, kind: Literal["text", "thought"], u: schema.AgentMessageChunk | schema.AgentThoughtChunk) -> None:
        if isinstance(u.content, schema.TextContentBlock) and u.content.text:
            self._on_update(TextChunk(kind, u.content.text, u.message_id))

    def _merge_tool(self, u: schema.ToolCallStart | schema.ToolCallProgress | schema.ToolCallUpdate) -> AgentToolCall:
        old = self._tools.get(u.tool_call_id)
        fields: dict[str, Any] = {}
        if u.title is not None:
            fields["title"] = u.title
        if u.kind is not None:
            fields["kind"] = u.kind if u.kind in TOOL_KINDS else "other"
        if u.status is not None:
            fields["status"] = u.status
        if isinstance(u.raw_input, dict):
            fields["input"] = u.raw_input
            fields["input_summary"] = _summarize(u.raw_input)
        if u.locations is not None:
            fields["locations"] = tuple(loc.path for loc in u.locations)
        if u.content is not None:
            fields["content"] = tuple(c for c in map(_tool_content, u.content) if c is not None)
        if (output := _tool_output(u)) is not None:
            fields["output"] = output
        if (parent := self.dialect.parent_of(u.field_meta)) is not None:
            fields["parent_tool_call_id"] = parent
        if old is None:
            call = AgentToolCall.model_validate({"tool_call_id": u.tool_call_id, "title": "", "kind": "other",
                                                 "status": "pending", **fields})
        else:
            call = old.model_copy(update=fields)
        self._tools[u.tool_call_id] = call
        if call != old:
            self._on_update(ToolUpdate(call))
        return call

    def _plan(self, u: schema.AgentPlanUpdate) -> None:
        entries = tuple(PlanEntry(content=e.content, status=e.status, priority=e.priority) for e in u.entries)
        self._on_update(AgentEvent("agent.plan", AgentPlan(entries=entries)))

    def _usage(self, u: schema.UsageUpdate) -> None:
        self._on_update(UsageUpdate(u.model_dump(mode="json", by_alias=True, exclude_none=True,
                                                 exclude={"session_update"})))

    def _available_commands(self, u: schema.AvailableCommandsUpdate) -> None:
        commands = AgentCommands(commands=tuple(
            AgentCommand(name=c.name, description=c.description, hint=c.input.root.hint if c.input else None)
            for c in u.available_commands))
        if commands != self._commands:
            self._commands = commands
            self._on_update(AgentEvent("agent.commands", commands))

    def _current_mode(self, u: schema.CurrentModeUpdate) -> None:
        self._on_update(AgentEvent("agent.mode", AgentModeChanged(mode_id=u.current_mode_id)))

    def _session_info(self, u: schema.SessionInfoUpdate) -> None:
        if "title" in u.model_fields_set:  # absent leaves the title as it was; null clears it
            self._on_update(AgentEvent("agent.session_info", AgentSessionInfo(title=u.title)))

    def _config_options(self, u: schema.ConfigOptionUpdate) -> None:
        self._read_options(u.config_options)

    # The connection.

    def _live_conn(self) -> ClientSideConnection:
        if self._conn is None or not self.alive:
            raise AgentExited(self.stderr_tail())
        return self._conn

    @contextlib.contextmanager
    def _answer(self) -> Iterator[None]:
        try:
            yield
        except acp.RequestError as exc:
            raise RpcError.of(exc) from None
        except ValidationError as exc:
            raise RpcError(INTERNAL_ERROR, f"the agent's answer does not parse: {exc.errors()[0]['msg']}") from None
        except ConnectionError:
            raise AgentExited(self.stderr_tail()) from None

    async def _call(self, call: Awaitable[T], timeout: float | None = None) -> T:
        with self._answer():
            return await asyncio.wait_for(call, AGENT_RPC_TIMEOUT_S if timeout is None else timeout)

    def _after_reply(self, then: Coroutine[Any, Any, object]) -> None:
        """Runs `then` after the reply the current handler returns: the SDK writes that reply before a new task starts."""
        task = asyncio.ensure_future(then)
        self._followups.add(task)
        task.add_done_callback(self._followed)

    def _followed(self, task: asyncio.Task) -> None:
        self._followups.discard(task)
        if not task.cancelled() and (exc := task.exception()) is not None:
            log.error("a step after a reply failed", exc_info=exc)

    async def _spawn(self) -> None:
        argv = self.dialect.argv(self.ctx)
        if shutil.which(argv[0], path=self.ctx.path) is None:
            raise AgentInfra(f"agent not found: {argv[0]}")
        fetched = await self.dialect.prepare(self.ctx) if self.dialect.prepare else {}
        self._learn(fetched)
        env = {**self.ctx.tool_env, "PATH": self.ctx.path, "HOME": str(self.ctx.home), "LANG": self.ctx.lang,
               **self.dialect.env(self.ctx), **fetched, **self.ctx.seat_env}
        try:
            self._proc = await asyncio.create_subprocess_exec(
                *argv, cwd=self.ctx.workspace, env=env, stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE, limit=LINE_LIMIT, start_new_session=True,
                preexec_fn=_die_with_parent if sys.platform.startswith("linux") else None,
            )
        except (FileNotFoundError, PermissionError) as exc:
            raise AgentInfra(f"agent unavailable: {argv[0]}: {exc.strerror}") from None
        self._stderr.clear()
        self._stderr_task = asyncio.create_task(self._pump_stderr(self._proc))
        self._conn = acp.connect_to_agent(self, Wire(self._proc), use_unstable_protocol=True)
        try:
            init = await self._call(self._conn.initialize(
                protocol_version=PROTOCOL_VERSION, client_capabilities=CLIENT_CAPABILITIES, client_info=CLIENT_INFO),
                INIT_TIMEOUT_S)
        except (AgentExited, RpcError, TimeoutError) as exc:
            await self._kill()
            raise AgentInfra(f"agent did not initialize: {type(exc).__name__}: {exc}"[:500]) from None
        if init.protocol_version != PROTOCOL_VERSION:
            await self._kill()
            raise AgentInfra(f"agent speaks ACP {init.protocol_version}, not {PROTOCOL_VERSION}")
        self._loads = bool(init.agent_capabilities and init.agent_capabilities.load_session)

    async def _pump_stderr(self, proc: asyncio.subprocess.Process) -> None:
        assert proc.stderr
        async for raw in proc.stderr:
            self._stderr.append(raw.decode(errors="replace"))

    async def _kill(self) -> None:
        if self._proc is not None:
            killpg(self._proc.pid, signal.SIGKILL)
            await self._proc.wait()
        if self._conn is not None:
            await self._conn.close()
        for task in self._followups:
            task.cancel()
        if self._stderr_task is not None:
            with contextlib.suppress(asyncio.TimeoutError, asyncio.CancelledError):
                await asyncio.wait_for(self._stderr_task, 1)
        self.prompting.clear()

    async def _new_session(self) -> None:
        res = await self._call(self._live_conn().new_session(cwd=str(self.ctx.workspace), mcp_servers=[]))
        self.session_id = res.session_id
        self._read_session(res)

    async def _load(self) -> bool:
        self._loading = True
        try:
            res = await self._call(self._live_conn().load_session(cwd=str(self.ctx.workspace),
                                                                  session_id=self.session_id, mcp_servers=[]))
        except RpcError as exc:
            log.info("session/load refused: %s", exc.message)
            return False
        finally:
            self._loading = False
        self._read_session(res)
        return True

    def _read_session(self, res: schema.NewSessionResponse | schema.LoadSessionResponse) -> None:
        self._modes = tuple(m.id for m in res.modes.available_modes) if res.modes else ()
        self._read_options(res.config_options)

    def _read_options(self, options: list | None) -> None:
        for o in options or ():
            self._config[o.id] = o

    async def _set_option(self, option_id: str, value: str) -> None:
        res = await self._call(self._live_conn().set_config_option(config_id=option_id, session_id=self.session_id,
                                                                   value=value))
        self._read_options(res.config_options)


# Each session/update kind the runner reads, by the SDK's class for it. A kind not here (the agent's echo of a
# prompt, the unstable plan file updates) is dropped.
UPDATES: Mapping[type[BaseModel], Callable[[AcpDriver, Any], object]] = MappingProxyType({
    schema.AgentMessageChunk: lambda d, u: d._chunk("text", u),
    schema.AgentThoughtChunk: lambda d, u: d._chunk("thought", u),
    schema.ToolCallStart: AcpDriver._merge_tool,
    schema.ToolCallProgress: AcpDriver._merge_tool,
    schema.AgentPlanUpdate: AcpDriver._plan,
    schema.UsageUpdate: AcpDriver._usage,
    schema.AvailableCommandsUpdate: AcpDriver._available_commands,
    schema.CurrentModeUpdate: AcpDriver._current_mode,
    schema.SessionInfoUpdate: AcpDriver._session_info,
    schema.ConfigOptionUpdate: AcpDriver._config_options,
})
