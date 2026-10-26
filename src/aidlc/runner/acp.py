"""The live agent: one long-lived ACP v1 agent process per attempt, and the runner as its client.

JSON-RPC 2.0, newline-delimited, over the child's stdio. The runner advertises no fs and no terminal (every agent
runs its tools against the pod's own disk), answers session/request_permission and elicitation/create through
its PermissionBroker, and turns session/update into canonical updates. No ACP shape leaves this module; what
differs per vendor is its `Dialect`.
"""
from __future__ import annotations

import asyncio
import contextlib
import ctypes
import json
import logging
import re
import shutil
import signal
import sys
from collections import deque
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from typing import Any, Literal, get_args

from pydantic import ValidationError

from aidlc.contracts import (
    AgentPlan,
    AgentToolCall,
    DiffContent,
    LiveSettings,
    Mode,
    OptionKind,
    RequestOption,
    TextContent,
    ToolKind,
    ToolStatus,
)

from .adapters import AgentInfra, _summarize, wait_for_gateway
from .dialects import Dialect, SessionContext
from .driver import KILL_GRACE_S, LINE_LIMIT, killpg
from .permissions import AgentRequest, Reply

log = logging.getLogger("aidlc.runner")

PROTOCOL_VERSION = 1
INIT_TIMEOUT_S = 60.0
AGENT_RPC_TIMEOUT_S = 30.0  # session, mode, model and steer calls; an agent that cannot answer one is restarted
METHOD_NOT_FOUND = -32601
INTERNAL_ERROR = -32603
MAX_DIFF_SIDE = 64 * 1024
CLIENT_CAPABILITIES = {"fs": {"readTextFile": False, "writeTextFile": False}, "terminal": False,
                       "elicitation": {"form": {}}}
TOOL_KINDS = frozenset(get_args(ToolKind))
TOOL_STATUSES = frozenset(get_args(ToolStatus))
OPTION_KINDS = frozenset(get_args(OptionKind))
PR_SET_PDEATHSIG = 1
PR_SET_DUMPABLE = 4
# JSON can escape half a UTF-16 surrogate pair, as a JS agent does when it cuts a string mid-pair. That is no text:
# no str field validates it and UTF-8 cannot carry it, so it becomes U+FFFD as the message is read.
LONE_SURROGATE = re.compile("[\ud800-\udfff]")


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
        return LONE_SURROGATE.sub("\ufffd", value)
    if isinstance(value, dict):
        return {_text(k): _text(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_text(v) for v in value]
    return value


class RpcError(Exception):
    def __init__(self, code: int, message: str, data: object = None) -> None:
        super().__init__(message)
        self.code, self.message, self.data = code, message, data

    @property
    def status(self) -> int | None:
        """The vendor's HTTP status, where the agent puts one in the error's data."""
        status = self.data.get("api_error_status") if isinstance(self.data, dict) else None
        return status if isinstance(status, int) else None


class AgentExited(Exception):
    """The agent process ended; the message is its stderr tail."""


# --------------------------------------------------------------------------- what the driver hands the runner


@dataclass(frozen=True)
class TextChunk:
    kind: Literal["text", "thought"]
    text: str
    message_id: str | None = None


@dataclass(frozen=True)
class ToolUpdate:
    call: AgentToolCall  # the whole entity, merged from tool_call and tool_call_update


@dataclass(frozen=True)
class PlanUpdate:
    plan: AgentPlan


@dataclass(frozen=True)
class UsageUpdate:
    data: dict


AgentUpdate = TextChunk | ToolUpdate | PlanUpdate | UsageUpdate
OnUpdate = Callable[[AgentUpdate], None]
OnRequest = Callable[[AgentRequest], Awaitable[Reply]]
Learn = Callable[[Mapping[str, str]], None]  # the redactor's: a secret the runner now holds


@dataclass(frozen=True)
class Answered:
    """A request's result, and what to do once the agent has it: a follow-up the agent must hear after the answer."""

    result: dict
    then: Callable[[], Awaitable[object]]


@dataclass(frozen=True)
class PromptResult:
    stop: str | None = None  # ACP stopReason: end_turn, cancelled, max_tokens, max_turn_requests, refusal
    error: RpcError | None = None


@dataclass(frozen=True)
class Applied:
    applied: bool
    reason: str = ""
    available_modes: tuple[Mode, ...] = ()
    available_models: tuple[str, ...] = ()


# --------------------------------------------------------------------------- JSON-RPC over stdio


class Rpc:
    def __init__(self, proc: asyncio.subprocess.Process, on_request: Callable[[str, dict], Awaitable[Any]],
                 on_notify: Callable[[str, dict], None], tail: Callable[[], str]) -> None:
        self._proc = proc
        self._on_request = on_request
        self._on_notify = on_notify
        self._tail = tail
        self._calls: dict[int, asyncio.Future] = {}
        self._next = 0
        self._lock = asyncio.Lock()
        self._served: set[asyncio.Task] = set()
        self._reader = asyncio.create_task(self._read())

    async def request(self, method: str, params: dict) -> asyncio.Future:
        """Write the call and return the Future of its answer."""
        self._next += 1
        future = asyncio.get_running_loop().create_future()
        self._calls[self._next] = future
        await self._write({"jsonrpc": "2.0", "id": self._next, "method": method, "params": params})
        return future

    async def call(self, method: str, params: dict, timeout: float | None = None) -> Any:
        return await asyncio.wait_for(await self.request(method, params), timeout)

    async def notify(self, method: str, params: dict) -> None:
        await self._write({"jsonrpc": "2.0", "method": method, "params": params})

    def close(self) -> None:
        self._reader.cancel()
        for task in self._served:
            task.cancel()
        self._fail(AgentExited(self._tail()))

    def _fail(self, exc: Exception) -> None:
        calls, self._calls = self._calls, {}
        for future in calls.values():
            if not future.done():
                future.set_exception(exc)

    async def _write(self, obj: dict) -> None:
        stdin = self._proc.stdin
        assert stdin is not None
        async with self._lock:
            try:
                stdin.write(json.dumps(obj).encode() + b"\n")
                await stdin.drain()
            except (BrokenPipeError, ConnectionResetError) as exc:
                raise AgentExited(self._tail()) from exc

    async def _read(self) -> None:
        stdout = self._proc.stdout
        assert stdout is not None
        try:
            while True:
                try:
                    raw = await stdout.readline()
                except ValueError:  # one line over LINE_LIMIT; the reader drops it and carries on
                    continue
                if not raw:
                    return
                try:
                    msg = _text(json.loads(raw))
                except ValueError:
                    log.warning("agent wrote a line that is not JSON")
                    continue
                if isinstance(msg, dict):
                    self._dispatch(msg)
        finally:
            self._fail(AgentExited(self._tail()))

    def _dispatch(self, msg: dict) -> None:
        method, mid = msg.get("method"), msg.get("id")
        if isinstance(method, str) and mid is not None:
            task = asyncio.create_task(self._serve(mid, method, msg.get("params") or {}))
            self._served.add(task)
            task.add_done_callback(self._served.discard)
        elif isinstance(method, str):
            try:
                self._on_notify(method, msg.get("params") or {})
            except Exception:  # one update the runner cannot read must not end the session
                log.exception("dropping a %s the runner could not read", method)
        elif (future := self._calls.pop(mid, None)) is not None and not future.done():
            if (err := msg.get("error")) is not None:
                code, message, data = int(err.get("code", -32603)), str(err.get("message", "")), err.get("data")
                if isinstance(data, str) and data:  # Kiro says "Internal error" and puts what failed in data
                    message = f"{message}: {data}"
                future.set_exception(RpcError(code, message, data))
            else:
                future.set_result(msg.get("result"))

    async def _serve(self, mid: object, method: str, params: dict) -> None:
        then = None
        try:
            result = await self._on_request(method, params)
            if isinstance(result, Answered):
                result, then = result.result, result.then
            reply = {"jsonrpc": "2.0", "id": mid, "result": result}
        except RpcError as exc:
            reply = {"jsonrpc": "2.0", "id": mid, "error": {"code": exc.code, "message": exc.message}}
        except Exception:  # the agent waits on this answer, so it gets one
            log.exception("answering %s failed", method)
            reply = {"jsonrpc": "2.0", "id": mid, "error": {"code": INTERNAL_ERROR, "message": "the client failed"}}
        with contextlib.suppress(AgentExited):
            await self._write(reply)
            if then is not None:
                await then()


# --------------------------------------------------------------------------- the driver


def _no_session(exc: RpcError | TimeoutError) -> AgentInfra:
    what = exc.message if isinstance(exc, RpcError) else f"no answer in {AGENT_RPC_TIMEOUT_S:g}s"
    return AgentInfra(f"the agent did not start a session: {what}"[:500])


def _tool_content(block: object) -> DiffContent | TextContent | None:
    if not isinstance(block, dict):
        return None
    if block.get("type") == "diff":
        old, new = block.get("oldText"), str(block.get("newText") or "")
        cut = (old is not None and len(old) > MAX_DIFF_SIDE) or len(new) > MAX_DIFF_SIDE
        return DiffContent(path=str(block.get("path", "")), old_text=old[:MAX_DIFF_SIDE] if old is not None else None,
                           new_text=new[:MAX_DIFF_SIDE], truncated=cut)
    inner = block.get("content") if block.get("type") == "content" else None
    if isinstance(inner, dict) and inner.get("type") == "text":
        return TextContent(text=str(inner.get("text", ""))[:16_000])
    return None  # terminal content: we advertise no terminal


def _options(raw: object) -> tuple[RequestOption, ...]:
    return tuple(RequestOption(option_id=str(o["optionId"]), kind=o["kind"], label=str(o.get("name", "")))
                 for o in raw or () if isinstance(o, dict) and o.get("kind") in OPTION_KINDS and "optionId" in o)


class AcpDriver:
    """One agent session for one attempt. The runner serializes calls, except cancel and steer, which may come
    while a prompt is in flight."""

    def __init__(self, dialect: Dialect, ctx: SessionContext, on_update: OnUpdate, on_request: OnRequest, *,
                 learn: Learn) -> None:
        self.dialect = dialect
        self.ctx = ctx
        self._learn = learn
        self.session_id: str | None = None
        self.settings: LiveSettings | None = None
        self.prompting = asyncio.Event()  # the prompt request is written and not yet answered
        self._on_update = on_update
        self._on_request = on_request
        self._proc: asyncio.subprocess.Process | None = None
        self._rpc: Rpc | None = None
        self._stderr: deque[str] = deque(maxlen=40)
        self._stderr_task: asyncio.Task | None = None
        self._loads = False
        self._loading = False
        self._modes: tuple[str, ...] = ()  # native mode ids the agent offers
        self._config: dict[str, dict] = {}  # its config options, by id
        self._tools: dict[str, AgentToolCall] = {}

    @property
    def alive(self) -> bool:
        return self._proc is not None and self._proc.returncode is None

    def stderr_tail(self) -> str:
        return "".join(self._stderr)

    async def start(self, settings: LiveSettings) -> Applied:
        """Spawn, initialize, session/new, apply settings. Raises AgentInfra when the agent cannot start."""
        if self.ctx.subscription is None:
            await wait_for_gateway(self.ctx.gateway, self.ctx.gateway_wait_s)
        await self._spawn()
        try:
            await self._new_session()
            return await self.configure(settings)
        except (RpcError, TimeoutError) as exc:
            raise _no_session(exc) from None

    async def restart(self) -> bool:
        """Kill and respawn the agent and continue its session. True = the ACP session was loaded back. Raises
        AgentInfra, as start does, when the new process cannot start a session."""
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
        """session/prompt, which spans the turn. Raises AgentExited when the process dies first."""
        rpc = self._live_rpc()
        self._tools.clear()
        params = {"sessionId": self.session_id, "prompt": [{"type": "text", "text": text}],
                  "_meta": {"aidlc": {"turn_no": turn_no}}}
        future = await rpc.request("session/prompt", params)
        self.prompting.set()
        try:
            result = await future
        except RpcError as exc:
            return PromptResult(error=exc)
        finally:
            self.prompting.clear()
        return PromptResult(stop=str((result or {}).get("stopReason", "end_turn")))

    async def steer(self, text: str) -> bool:
        """The dialect's steering method into the running prompt. False = not taken (no turn runs)."""
        if self.dialect.steer_method is None or not self.prompting.is_set() or self._rpc is None:
            return False
        try:
            await self._rpc.call(self.dialect.steer_method,
                                 {"sessionId": self.session_id, "prompt": [{"type": "text", "text": text}]},
                                 timeout=AGENT_RPC_TIMEOUT_S)
        except (RpcError, AgentExited, TimeoutError):
            return False
        return True

    async def cancel(self) -> None:
        if self.alive and self._rpc is not None:
            with contextlib.suppress(AgentExited):
                await self._rpc.notify("session/cancel", {"sessionId": self.session_id})

    async def configure(self, settings: LiveSettings) -> Applied:
        """Mode, then model. A refusal while a prompt runs raises RpcError, so the caller can retry after it. An
        agent that leaves a call unanswered for AGENT_RPC_TIMEOUT_S raises TimeoutError."""
        rpc = self._live_rpc()
        self.settings = settings
        d, reasons = self.dialect, []
        native = d.native_mode.get(settings.mode)
        if native is None or (d.mode_via == "set_mode" and self._modes and native not in self._modes):
            reasons.append(f"mode {settings.mode} is not offered by the agent")
        else:
            try:
                if d.mode_via == "set_mode":
                    await rpc.call("session/set_mode", {"sessionId": self.session_id, "modeId": native},
                                   timeout=AGENT_RPC_TIMEOUT_S)
                else:
                    await self._set_option(rpc, d.mode_config_id or "mode", native)
                for option_id, value in d.mode_extras.get(settings.mode, {}).items():
                    await self._set_option(rpc, option_id, value)
            except RpcError as exc:
                if self.prompting.is_set():
                    raise
                reasons.append(f"mode {settings.mode}: {exc.message}")
        if settings.model is not None:
            offered = self._option_values(d.model_config_id)
            if d.model_config_id is None:
                reasons.append("the agent cannot switch models")
            elif offered and settings.model not in offered:
                reasons.append(f"model {settings.model} is not offered by the agent")
            else:
                try:
                    await self._set_option(rpc, d.model_config_id, settings.model)
                except RpcError as exc:
                    if self.prompting.is_set():
                        raise
                    reasons.append(f"model {settings.model}: {exc.message}")
        modes = tuple(m for m, n in d.native_mode.items() if not self._modes or n in self._modes)
        return Applied(not reasons, "; ".join(reasons), modes, self._option_values(d.model_config_id))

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

    # ------------------------------------------------------------------ process and session

    def _live_rpc(self) -> Rpc:
        if self._rpc is None or not self.alive:
            raise AgentExited(self.stderr_tail())
        return self._rpc

    async def _spawn(self) -> None:
        argv = self.dialect.argv(self.ctx)
        if shutil.which(argv[0], path=self.ctx.path) is None:
            raise AgentInfra(f"agent not found: {argv[0]}")
        fetched = await self.dialect.prepare(self.ctx) if self.dialect.prepare else {}
        self._learn(fetched)  # a fetched value is a key (Kiro's), and the agent may print its env
        env = {"PATH": self.ctx.path, "HOME": str(self.ctx.home), "LANG": self.ctx.lang, **self.dialect.env(self.ctx),
               **fetched, **self.ctx.seat_env}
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
        self._rpc = Rpc(self._proc, self._serve, self._notified, self.stderr_tail)
        try:
            init = await self._rpc.call("initialize", {
                "protocolVersion": PROTOCOL_VERSION, "clientCapabilities": CLIENT_CAPABILITIES,
                "clientInfo": {"name": "aidlc-runner", "version": "1"}}, timeout=INIT_TIMEOUT_S)
        except (AgentExited, RpcError, TimeoutError) as exc:
            await self._kill()
            raise AgentInfra(f"agent did not initialize: {type(exc).__name__}: {exc}"[:500]) from None
        if (init or {}).get("protocolVersion") != PROTOCOL_VERSION:
            await self._kill()
            raise AgentInfra(f"agent speaks ACP {(init or {}).get('protocolVersion')}, not {PROTOCOL_VERSION}")
        self._loads = bool(((init or {}).get("agentCapabilities") or {}).get("loadSession"))

    async def _pump_stderr(self, proc: asyncio.subprocess.Process) -> None:
        assert proc.stderr
        async for raw in proc.stderr:
            self._stderr.append(raw.decode(errors="replace"))

    async def _kill(self) -> None:
        if self._proc is not None:
            killpg(self._proc.pid, signal.SIGKILL)
            await self._proc.wait()
        if self._rpc is not None:
            self._rpc.close()
        if self._stderr_task is not None:
            with contextlib.suppress(asyncio.TimeoutError, asyncio.CancelledError):
                await asyncio.wait_for(self._stderr_task, 1)
        self.prompting.clear()

    async def _new_session(self) -> None:
        res = await self._live_rpc().call("session/new", {"cwd": str(self.ctx.workspace), "mcpServers": []},
                                          timeout=AGENT_RPC_TIMEOUT_S)
        self.session_id = str(res["sessionId"])
        self._read_session(res)

    async def _load(self) -> bool:
        """session/load. Its replay of the transcript is not news, so updates are dropped while it runs."""
        self._loading = True
        try:
            res = await self._live_rpc().call("session/load", {"sessionId": self.session_id,
                                                               "cwd": str(self.ctx.workspace), "mcpServers": []},
                                              timeout=AGENT_RPC_TIMEOUT_S)
        except RpcError as exc:
            log.info("session/load refused: %s", exc.message)
            return False
        finally:
            self._loading = False
        self._read_session(res or {})
        return True

    def _read_session(self, res: dict) -> None:
        modes = res.get("modes") or {}
        self._modes = tuple(str(m.get("id")) for m in modes.get("availableModes") or () if isinstance(m, dict))
        self._read_options(res.get("configOptions"))

    def _read_options(self, options: object) -> None:
        for o in options or ():
            if isinstance(o, dict) and "id" in o:
                self._config[str(o["id"])] = o

    def _option_values(self, option_id: str | None) -> tuple[str, ...]:
        option = self._config.get(option_id or "") or {}
        return tuple(str(v["value"]) for v in option.get("options") or () if isinstance(v, dict) and "value" in v)

    async def _set_option(self, rpc: Rpc, option_id: str, value: str) -> None:
        res = await rpc.call("session/set_config_option", {"sessionId": self.session_id, "configId": option_id,
                                                           "value": value}, timeout=AGENT_RPC_TIMEOUT_S)
        self._read_options((res or {}).get("configOptions"))

    # ------------------------------------------------------------------ agent -> client

    async def _serve(self, method: str, params: dict) -> dict | Answered:
        if method == "session/request_permission":
            return await self._permission(params)
        if method == "elicitation/create":
            return await self._elicitation(params)
        raise RpcError(METHOD_NOT_FOUND, f"method not found: {method}")  # fs/* and terminal/* among them

    async def _permission(self, params: dict) -> dict | Answered:
        call = self._merge_tool(params.get("toolCall") or {})
        req = AgentRequest("permission", call.title, call.kind, call.tool_call_id, _options(params.get("options")),
                           rule_prefix=self.dialect.rule_key(call))
        reply = await self._on_request(req)
        result: dict = {"outcome": {"outcome": "selected", "optionId": reply.option_id}
                        if reply.outcome == "selected" else {"outcome": "cancelled"}}
        if reply.reason and self.dialect.caps.deny_reason == "native":
            result["_meta"] = {"aidlc": {"reason": reply.reason}}
        elif reply.reason and self.dialect.caps.deny_reason == "steer":
            return Answered(result, lambda: self.steer(f"{call.title} was denied: {reply.reason}"))
        return result

    async def _elicitation(self, params: dict) -> dict:
        schema = params.get("requestedSchema")
        req = AgentRequest("question", str(params.get("message", "")),
                           question_schema=schema if isinstance(schema, dict) else None)
        reply = await self._on_request(req)
        if reply.outcome == "accepted":
            return {"action": "accept", "content": reply.values or {}}
        return {"action": "decline" if reply.outcome == "declined" else "cancel"}

    def _notified(self, method: str, params: dict) -> None:
        if method != "session/update" or self._loading:
            return
        u = params.get("update") or {}
        kind = u.get("sessionUpdate")
        if kind in ("agent_message_chunk", "agent_thought_chunk"):
            content = u.get("content") or {}
            if content.get("type") == "text" and content.get("text"):
                chunk_kind: Literal["text", "thought"] = "text" if kind == "agent_message_chunk" else "thought"
                self._on_update(TextChunk(chunk_kind, str(content["text"]), u.get("messageId")))
        elif kind in ("tool_call", "tool_call_update"):
            self._merge_tool(u)
        elif kind == "plan":
            try:
                self._on_update(PlanUpdate(AgentPlan.model_validate({"entries": u.get("entries") or []})))
            except ValidationError:
                log.info("dropping a plan update that does not parse")
        elif kind == "usage_update":
            self._on_update(UsageUpdate({k: v for k, v in u.items() if k != "sessionUpdate"}))

    def _merge_tool(self, u: dict) -> AgentToolCall:
        """tool_call and tool_call_update into the whole entity; a new one, or any change to it, is news."""
        tid = str(u.get("toolCallId") or "unknown")
        old = self._tools.get(tid)
        fields: dict[str, Any] = {}
        if isinstance(u.get("title"), str):
            fields["title"] = u["title"]
        if "kind" in u:
            fields["kind"] = u["kind"] if u["kind"] in TOOL_KINDS else "other"
        if u.get("status") in TOOL_STATUSES:
            fields["status"] = u["status"]
        if isinstance(u.get("rawInput"), dict):
            fields["input"] = u["rawInput"]
            fields["input_summary"] = _summarize(u["rawInput"])
        if isinstance(u.get("locations"), list):
            fields["locations"] = tuple(str(loc.get("path")) for loc in u["locations"] if isinstance(loc, dict))
        if isinstance(u.get("content"), list):
            fields["content"] = tuple(c for c in map(_tool_content, u["content"]) if c is not None)
        if old is None:
            call = AgentToolCall.model_validate({"tool_call_id": tid, "title": "", "kind": "other",
                                                 "status": "pending", **fields})
        else:
            call = old.model_copy(update=fields)
        self._tools[tid] = call
        if call != old:
            self._on_update(ToolUpdate(call))
        return call
