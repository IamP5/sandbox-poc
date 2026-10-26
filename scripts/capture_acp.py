"""Capture a live agent's real ACP answers, launched exactly as its Dialect launches it, for the contract fixtures.

Runs inside the agent image next to a canned llm-gateway (scripts/capture_acp.sh sets both up). Writes
<out>/<kind>.json: the initialize and session/new answers, and, with --prompt, every message of one prompt turn
with the permission requests answered by --answer (and --steer sent while the first one waits). With --model,
the model is switched after that turn and one more turn runs on it.
"""
from __future__ import annotations

import argparse
import asyncio
import json
import os
import sys
from pathlib import Path

from aidlc.contracts import AgentKind, RunnerInput
from aidlc.runner.acp import CLIENT_CAPABILITIES, PROTOCOL_VERSION
from aidlc.runner.dialects import DIALECTS, SessionContext


async def capture(args: argparse.Namespace) -> dict:
    kind = AgentKind(args.kind)
    dialect = DIALECTS[kind]
    workspace, home = Path(args.workspace), Path(args.home)
    workspace.mkdir(parents=True, exist_ok=True)
    home.mkdir(parents=True, exist_ok=True)
    inp = RunnerInput(task_id="capture", attempt_no=1, repo={"name": "demo"}, start_sha=None, agent={"kind": kind})
    ctx = SessionContext(inp=inp, workspace=workspace, home=home, grant=args.grant, gateway_url=args.gateway,
                         path=os.environ["PATH"])
    extra = await dialect.prepare(ctx) if dialect.prepare else {}
    env = {"PATH": ctx.path, "HOME": str(home), "LANG": ctx.lang, **dialect.env(ctx), **extra}
    proc = await asyncio.create_subprocess_exec(*dialect.argv(ctx), cwd=workspace, env=env, stdin=asyncio.subprocess.PIPE,
                                                stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
                                                limit=16 * 1024 * 1024)
    assert proc.stdin and proc.stdout and proc.stderr
    record: dict = {"kind": kind.value, "argv": dialect.argv(ctx), "env_keys": sorted(env), "messages": []}
    pending: dict[int, asyncio.Future] = {}
    next_id = 0

    async def send(obj: dict) -> None:
        proc.stdin.write(json.dumps(obj).encode() + b"\n")
        await proc.stdin.drain()

    async def call(method: str, params: dict, timeout: float = 120) -> dict:
        nonlocal next_id
        next_id += 1
        fut = asyncio.get_running_loop().create_future()
        pending[next_id] = fut
        await send({"jsonrpc": "2.0", "id": next_id, "method": method, "params": params})
        return await asyncio.wait_for(fut, timeout)

    async def read() -> None:
        while raw := await proc.stdout.readline():
            try:
                msg = json.loads(raw)
            except ValueError:
                continue
            record["messages"].append(msg)
            if "method" in msg and "id" in msg:
                if msg["method"] == "session/request_permission":
                    asyncio.create_task(answer(msg))
                else:
                    await send({"jsonrpc": "2.0", "id": msg["id"], "error": {"code": -32601, "message": "not found"}})
            elif "id" in msg and (fut := pending.pop(msg["id"], None)) is not None and not fut.done():
                fut.set_result(msg)

    async def answer(msg: dict) -> None:
        if args.steer and "steer" not in record:
            record["steer"] = await call(dialect.steer_method, {
                "sessionId": msg["params"]["sessionId"], "prompt": [{"type": "text", "text": args.steer}]}, 60)
        options = msg["params"].get("options") or []
        pick = next((o["optionId"] for o in options if o.get("kind") == args.answer), None)
        result: dict = {"outcome": {"outcome": "selected", "optionId": pick} if pick else {"outcome": "cancelled"}}
        if args.reason:
            result["_meta"] = {"aidlc": {"reason": args.reason}}
        await send({"jsonrpc": "2.0", "id": msg["id"], "result": result})

    reader = asyncio.create_task(read())
    try:
        record["initialize"] = await call("initialize", {"protocolVersion": PROTOCOL_VERSION,
                                                          "clientCapabilities": CLIENT_CAPABILITIES,
                                                          "clientInfo": {"name": "aidlc-runner", "version": "1"}}, 60)
        record["session_new"] = await call("session/new", {"cwd": str(workspace), "mcpServers": []})
        sid = (record["session_new"].get("result") or {}).get("sessionId")
        if sid and args.mode:
            native = dialect.native_mode[args.mode]
            if dialect.mode_via == "set_mode":
                record["set_mode"] = await call("session/set_mode", {"sessionId": sid, "modeId": native})
            else:
                record["set_mode"] = await call("session/set_config_option", {
                    "sessionId": sid, "configId": dialect.mode_config_id, "value": native})
        if sid and args.prompt:
            record["prompt"] = await call("session/prompt", {"sessionId": sid,
                                                             "prompt": [{"type": "text", "text": args.prompt}]}, 300)
        if sid and args.model:
            record["set_model"] = await call("session/set_config_option", {
                "sessionId": sid, "configId": dialect.model_config_id, "value": args.model})
            record["model_prompt_from"] = len(record["messages"])
            record["prompt_after_model"] = await call("session/prompt", {
                "sessionId": sid, "prompt": [{"type": "text", "text": "Reply with one short sentence."}]}, 300)
    except TimeoutError as exc:
        record["timeout"] = repr(exc)
    finally:
        proc.stdin.close()
        try:
            await asyncio.wait_for(proc.wait(), 5)
        except TimeoutError:
            proc.kill()
            await proc.wait()
        reader.cancel()
        record["stderr_tail"] = (await proc.stderr.read()).decode(errors="replace")[-4000:]
        record["returncode"] = proc.returncode
    return record


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("kind")
    ap.add_argument("--gateway", required=True)
    ap.add_argument("--grant", required=True)
    ap.add_argument("--workspace", default="/tmp/capture/ws")
    ap.add_argument("--home", default="/tmp/capture/home")
    ap.add_argument("--mode", help="one of our modes, applied as the dialect maps it")
    ap.add_argument("--model")
    ap.add_argument("--prompt")
    ap.add_argument("--answer", default="allow_once", help="the option kind to pick for each permission request")
    ap.add_argument("--reason", help="a deny reason, sent as the runner sends it (_meta.aidlc.reason)")
    ap.add_argument("--steer", help="steered into the turn when its first permission request arrives")
    ap.add_argument("--out", required=True)
    args = ap.parse_args()
    record = asyncio.run(capture(args))
    Path(args.out).write_text(json.dumps(record, indent=1, sort_keys=True) + "\n")
    print(json.dumps({k: record.get(k) for k in ("initialize", "session_new", "returncode")})[:3000], file=sys.stderr)


if __name__ == "__main__":
    main()
