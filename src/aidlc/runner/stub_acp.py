"""The stub as an ACP v1 agent, for the live path: deterministic and keyless. stub_cli stays for the CLI path.

It speaks the subset the real adapters do: initialize, session/new, session/load (replays its transcript, kept
under --state-dir so a respawned stub can load it), session/prompt, session/cancel, session/set_mode,
session/set_config_option (model) and _session/steering. Modes: auto, ask, edits, plan (plan describes the
change and writes nothing). Each turn writes src/<slug>_t<turn>.py and a test, as stub_cli does, so the verify
commands pass. The turn number comes from the prompt's _meta.aidlc.turn_no.

Markers in the current instruction (history briefs never count):
  (none)      a short reply, then the write; in gateway mode one gateway call per turn, as stub_cli
  fail infra limit 401 rotate   stub_cli's meanings, as a session/prompt error or a rotated credential file
  hang        never ends on its own; honours session/cancel
  stuck       ignores session/cancel, to prove the runner's kill-and-respawn ladder
  stream      a long reply in many chunks
  slow        streams for about 30 s; honours session/cancel
  ask         one permission request before the write: allowed writes both files, rejected writes none
  ask2        one permission request per file
  cancel      with ask or ask2, a rejected request ends the turn cancelled, as Codex's only reject option does
  question    an elicitation; the answer is echoed in the reply
  steer       waits for a steer before the write
  secret      a Claude-shaped token split across two chunks
  fsread      calls fs/read_text_file and reports the error code it got
  nul         a reply and a tool output carrying NUL and a lone surrogate, which Postgres cannot store
  env         shows its credential env vars (ENV_SHOWN), as a tool call's input and output and in its reply
A steer during any turn is echoed in the stream ("steered: <text>") and appended to the module it writes.
"""
from __future__ import annotations

import argparse
import asyncio
import json
import math
import os
import re
import sys
import uuid
from dataclasses import dataclass, field
from pathlib import Path

from .stub_cli import call_gateway, files_for, rotate, vendor_refusal, write_private

VERSION = "aidlc-stub-acp 1.0.0"
MODES = ("auto", "ask", "edits", "plan")
MODELS = ("claude-sonnet-5-5", "claude-opus-5-5")
MARKER = re.compile(r"\[stub:(\w+)\]")
SECRET_PARTS = ("the key is sk-ant-oat01-STUB", "SECRETSTUBSECRET2 and nothing else")
ENV_SHOWN = ("AIDLC_GRANT", "AIDLC_LINK_KEY", "ANTHROPIC_AUTH_TOKEN", "KIRO_API_KEY")
STEER_WAIT_S = 30
SLOW_S = 30
OPTIONS = [{"optionId": "allow", "name": "Allow", "kind": "allow_once"},
           {"optionId": "allow-always", "name": "Always allow", "kind": "allow_always"},
           {"optionId": "reject", "name": "Reject", "kind": "reject_once"}]
QUESTION = {"type": "object", "properties": {"name": {"type": "string", "title": "Module name"}}, "required": ["name"]}


class Fail(Exception):
    def __init__(self, code: int, message: str, data: dict | None = None) -> None:
        super().__init__(message)
        self.code, self.message, self.data = code, message, data


class Cancelled(Exception):
    pass


@dataclass
class Session:
    sid: str
    mode: str = "ask"
    model: str = MODELS[0]
    transcript: list[dict] = field(default_factory=list)
    active: bool = False
    stuck: bool = False
    steers: list[str] = field(default_factory=list)
    cancelled: asyncio.Event = field(default_factory=asyncio.Event)
    steered: asyncio.Event = field(default_factory=asyncio.Event)

    def state(self) -> dict:
        return {"mode": self.mode, "model": self.model, "transcript": self.transcript}


class StubAgent:
    def __init__(self, args: argparse.Namespace) -> None:
        self.args = args
        self.sessions: dict[str, Session] = {}
        self.calls: dict[int, asyncio.Future] = {}
        self.next = 0
        self.state_dir = Path(args.state_dir) if args.state_dir else None

    # ------------------------------------------------------------------ wire

    def send(self, obj: dict) -> None:
        sys.stdout.write(json.dumps(obj) + "\n")
        sys.stdout.flush()

    def update(self, s: Session, update: dict) -> None:
        self.send({"jsonrpc": "2.0", "method": "session/update", "params": {"sessionId": s.sid, "update": update}})

    async def call(self, method: str, params: dict) -> dict:
        self.next += 1
        future = asyncio.get_running_loop().create_future()
        self.calls[self.next] = future
        self.send({"jsonrpc": "2.0", "id": self.next, "method": method, "params": params})
        return await future

    async def run(self) -> None:
        loop = asyncio.get_running_loop()
        reader = asyncio.StreamReader(limit=32 * 1024 * 1024)
        await loop.connect_read_pipe(lambda: asyncio.StreamReaderProtocol(reader), sys.stdin)
        tasks: set[asyncio.Task] = set()
        while raw := await reader.readline():
            msg = json.loads(raw)
            method, mid = msg.get("method"), msg.get("id")
            if method is None:
                future = self.calls.pop(mid, None)
                if future is not None and not future.done():
                    if "error" in msg:
                        future.set_exception(Fail(msg["error"]["code"], msg["error"]["message"]))
                    else:
                        future.set_result(msg.get("result") or {})
                continue
            params = msg.get("params") or {}
            if mid is None:
                self.notified(method, params)
                continue
            if method == "session/prompt" and (s := self.sessions.get(params.get("sessionId"))):
                self.begin(s)  # before the next line is read, so a steer right behind the prompt finds the turn
            task = asyncio.create_task(self.serve(mid, method, params))
            tasks.add(task)
            task.add_done_callback(tasks.discard)

    async def serve(self, mid: object, method: str, params: dict) -> None:
        handler = HANDLERS.get(method)
        try:
            if handler is None:
                raise Fail(-32601, f"method not found: {method}")
            reply = {"jsonrpc": "2.0", "id": mid, "result": await handler(self, params)}
        except Fail as exc:
            error = {"code": exc.code, "message": exc.message, **({"data": exc.data} if exc.data else {})}
            reply = {"jsonrpc": "2.0", "id": mid, "error": error}
        self.send(reply)

    def notified(self, method: str, params: dict) -> None:
        s = self.sessions.get(params.get("sessionId"))
        if method == "session/cancel" and s is not None and not s.stuck:
            s.cancelled.set()

    # ------------------------------------------------------------------ sessions

    def session(self, params: dict) -> Session:
        s = self.sessions.get(params.get("sessionId"))
        if s is None:
            raise Fail(-32002, "session not found")
        return s

    def describe(self, s: Session) -> dict:
        return {"modes": {"currentModeId": s.mode, "availableModes": [{"id": m, "name": m} for m in MODES]},
                "configOptions": [{"id": "model", "name": "Model", "category": "model", "type": "select",
                                   "currentValue": s.model, "options": [{"value": m, "name": m} for m in MODELS]}]}

    def save(self, s: Session) -> None:
        if self.state_dir is not None:
            write_private(self.state_dir / f"{s.sid}.json", json.dumps(s.state()))

    async def initialize(self, params: dict) -> dict:
        return {"protocolVersion": 1, "agentCapabilities": {"loadSession": True, "promptCapabilities": {}},
                "agentInfo": {"name": "aidlc-stub-acp", "version": VERSION}, "authMethods": [],
                "_meta": {"steering": {"supported": True}}}

    async def new_session(self, params: dict) -> dict:
        s = Session(str(uuid.uuid4()))
        self.sessions[s.sid] = s
        self.save(s)
        return {"sessionId": s.sid, **self.describe(s)}

    async def load_session(self, params: dict) -> dict:
        sid = str(params.get("sessionId"))
        try:
            state = json.loads((self.state_dir / f"{sid}.json").read_text()) if self.state_dir else None
        except (OSError, ValueError):
            state = None
        if state is None:
            raise Fail(-32002, "session not found")
        s = Session(sid, state["mode"], state["model"], state["transcript"])
        self.sessions[sid] = s
        for entry in s.transcript:
            kind = "user_message_chunk" if entry["role"] == "user" else "agent_message_chunk"
            self.update(s, {"sessionUpdate": kind, "content": {"type": "text", "text": entry["text"]}})
        return self.describe(s)

    async def set_mode(self, params: dict) -> dict:
        s = self.session(params)
        if params.get("modeId") not in MODES:
            raise Fail(-32602, f"unknown mode {params.get('modeId')}")
        s.mode = params["modeId"]
        self.update(s, {"sessionUpdate": "current_mode_update", "currentModeId": s.mode})
        self.save(s)
        return {}

    async def set_config_option(self, params: dict) -> dict:
        s = self.session(params)
        if params.get("configId") != "model" or params.get("value") not in MODELS:
            raise Fail(-32602, f"unknown option {params.get('configId')}={params.get('value')}")
        s.model = params["value"]
        self.save(s)
        return {"configOptions": self.describe(s)["configOptions"]}

    async def steering(self, params: dict) -> dict:
        s = self.session(params)
        if not s.active:
            raise Fail(-32002, "no turn is running")
        text = "".join(b.get("text", "") for b in params.get("prompt") or () if b.get("type") == "text")
        s.steers.append(text)
        s.steered.set()
        await self.say(s, f"steered: {text}\n", 1)
        return {}

    # ------------------------------------------------------------------ the turn

    def begin(self, s: Session) -> None:
        s.active, s.stuck, s.steers = True, False, []
        s.cancelled.clear()
        s.steered.clear()

    async def prompt(self, params: dict) -> dict:
        s = self.session(params)
        text = "".join(b.get("text", "") for b in params.get("prompt") or () if b.get("type") == "text")
        meta = (params.get("_meta") or {}).get("aidlc") or {}
        turn = int(meta.get("turn_no") or sum(e["role"] == "user" for e in s.transcript) + 1)
        markers = set(MARKER.findall(text.rsplit("Current instruction:", 1)[-1]))
        s.stuck = "stuck" in markers
        s.transcript.append({"role": "user", "text": text})
        try:
            said = await self.turn(s, turn, markers, text)
        except Cancelled:
            return {"stopReason": "cancelled"}
        finally:
            s.active = False
            self.save(s)
        s.transcript.append({"role": "agent", "text": said})
        self.save(s)
        return {"stopReason": "end_turn"}

    async def nap(self, s: Session, seconds: float) -> None:
        try:
            await asyncio.wait_for(s.cancelled.wait(), None if math.isinf(seconds) else seconds)
        except TimeoutError:
            return
        raise Cancelled

    async def say(self, s: Session, text: str, chunks: int, pause_s: float = 0.002) -> None:
        size = max(1, math.ceil(len(text) / chunks))
        await self.say_parts(s, [text[i:i + size] for i in range(0, len(text), size)], pause_s)

    async def say_parts(self, s: Session, parts: list[str], pause_s: float = 0.002) -> None:
        """One message, in these chunks."""
        mid = str(uuid.uuid4())
        for part in parts:
            self.update(s, {"sessionUpdate": "agent_message_chunk", "messageId": mid,
                            "content": {"type": "text", "text": part}})
            await self.nap(s, pause_s)

    async def turn(self, s: Session, turn: int, markers: set[str], prompt: str) -> str:
        args = self.args
        if "infra" in markers:
            raise Fail(-32603, "API Error: Connection error.")
        if "stuck" in markers:
            await self.say(s, "working, and not listening\n", 1)
            await asyncio.Event().wait()
        if "hang" in markers:
            await self.nap(s, math.inf)
        await self.nap(s, args.sleep)
        if "fail" in markers:
            await self.say(s, "stub agent failing as requested", 1)
            raise Fail(-32603, "stub agent failed as requested")
        mode = next((m for m in ("limit", "401") if m in markers), "ok")
        refusal = vendor_refusal(argparse.Namespace(credential=args.credential, subscription=args.subscription,
                                                    slug=args.slug, turn=turn, stub_mode=mode), s.sid)
        if refusal is not None:
            raise Fail(-32603, refusal["result"], {"api_error_status": refusal["api_error_status"]})
        if args.subscription:
            reply = "stub agent working on the owner's plan"
            if args.subscription == "sealed" and "rotate" in markers:
                rotate(Path(args.credential))
        else:
            reply, status = await asyncio.to_thread(call_gateway, prompt, s.model, args.gateway_wait)
            if reply is None:
                raise Fail(-32603, f"API Error: {status}" if status else "API Error: Connection error.",
                           {"api_error_status": status})
        said = [reply]
        if "fsread" in markers:
            try:
                await self.call("fs/read_text_file", {"sessionId": s.sid, "path": "README.md"})
                said.append("fs/read_text_file answered")
            except Fail as exc:
                said.append(f"fs/read_text_file answered {exc.code}")
        if "question" in markers:
            got = await self.call("elicitation/create", {"sessionId": s.sid, "mode": "form",
                                                         "requestedSchema": QUESTION,
                                                         "message": "What should the module be called?"})
            said.append(f"answer: {(got.get('content') or {}).get('name')}" if got.get("action") == "accept"
                        else f"question {got.get('action')}")
        await self.say(s, " ".join(said) + "\n", 3)
        if "stream" in markers:
            await self.say(s, "".join(f"Line {i} of a long streamed reply.\n" for i in range(200)), 200)
        if "secret" in markers:
            await self.say_parts(s, [*SECRET_PARTS, "\n"])
        if "nul" in markers:
            text = "nul\x00byte and \ud800 half"
            self.update(s, {"sessionUpdate": "tool_call", "toolCallId": f"tc-{turn}-nul", "title": "cat\x00",
                            "kind": "execute", "status": "completed", "rawInput": {"command": "cat", "\x00": text},
                            "content": [{"type": "content", "content": {"type": "text", "text": text}}]})
            await self.say(s, text, 1)
        if "env" in markers:
            shown = {k: os.environ.get(k) for k in ENV_SHOWN}
            text = " ".join(f"{k}={v}" for k, v in shown.items())
            self.update(s, {"sessionUpdate": "tool_call", "toolCallId": f"tc-{turn}-env", "title": "env",
                            "kind": "execute", "status": "completed", "rawInput": {"command": "env", "shown": shown},
                            "content": [{"type": "content", "content": {"type": "text", "text": text}}]})
            await self.say(s, f"env: {text}\n", 1)
        if "slow" in markers:
            for i in range(SLOW_S * 10):
                await self.say(s, f"tick {i} ", 1, pause_s=0.1)
        if "steer" in markers and not s.steers:
            try:
                await asyncio.wait_for(s.steered.wait(), STEER_WAIT_S)
            except TimeoutError:
                pass
            await self.nap(s, 0)
        files = files_for(args.slug, turn)
        if s.mode == "plan":
            self.update(s, {"sessionUpdate": "plan", "entries": [
                {"content": f"Write {path}", "status": "pending", "priority": "medium"} for path in files]})
            await self.say(s, f"In plan mode. I would write {', '.join(files)}.", 1)
            return " ".join(said)
        groups = [list(files)] if "ask2" not in markers else [[p] for p in files]
        for i, paths in enumerate(groups):
            await self.write(s, f"tc-{turn}-{i}", paths, files, ask="ask" in markers or "ask2" in markers,
                             cancel="cancel" in markers)
        await self.say(s, f"stub agent wrote {args.slug}_t{turn}", 1)
        return " ".join(said)

    async def write(self, s: Session, tid: str, paths: list[str], files: dict[str, str], ask: bool,
                    cancel: bool) -> None:
        def content(path: str) -> str:
            body = files[path]
            return body + "".join(f"# steered: {t}\n" for t in s.steers) if path.startswith("src/") else body

        title = f"Write {', '.join(paths)}"
        diff = [{"type": "diff", "path": p, "oldText": None, "newText": content(p)} for p in paths]
        self.update(s, {"sessionUpdate": "tool_call", "toolCallId": tid, "title": title, "kind": "edit",
                        "status": "pending", "content": diff, "locations": [{"path": p} for p in paths],
                        "rawInput": {"file_path": paths[0]}})
        if ask:
            got = await self.call("session/request_permission", {"sessionId": s.sid, "options": OPTIONS, "toolCall": {
                "toolCallId": tid, "title": title, "kind": "edit", "status": "pending"}})
            await self.nap(s, 0)
            outcome = got.get("outcome") or {}
            if outcome.get("outcome") != "selected" or not str(outcome.get("optionId")).startswith("allow"):
                reason = ((got.get("_meta") or {}).get("aidlc") or {}).get("reason")
                self.update(s, {"sessionUpdate": "tool_call_update", "toolCallId": tid, "status": "failed"})
                if cancel:
                    raise Cancelled
                await self.say(s, f"not written: {reason or 'denied'}\n", 1)
                return
        self.update(s, {"sessionUpdate": "tool_call_update", "toolCallId": tid, "status": "in_progress"})
        for p in paths:
            path = Path(p)
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(content(p))
        self.update(s, {"sessionUpdate": "tool_call_update", "toolCallId": tid, "status": "completed"})


HANDLERS = {
    "initialize": StubAgent.initialize,
    "session/new": StubAgent.new_session,
    "session/load": StubAgent.load_session,
    "session/prompt": StubAgent.prompt,
    "session/set_mode": StubAgent.set_mode,
    "session/set_config_option": StubAgent.set_config_option,
    "_session/steering": StubAgent.steering,
}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="stub_acp")
    parser.add_argument("--version", action="store_true")
    parser.add_argument("--slug", default="aidlc_stub")
    parser.add_argument("--sleep", type=float, default=0)
    parser.add_argument("--gateway-wait", type=float, default=120)
    parser.add_argument("--state-dir")
    parser.add_argument("--subscription", choices=("sealed", "none"))
    parser.add_argument("--credential")
    args = parser.parse_args(argv)
    if args.version:
        print(VERSION)
        return 0
    asyncio.run(StubAgent(args).run())
    return 0


if __name__ == "__main__":
    sys.exit(main())
