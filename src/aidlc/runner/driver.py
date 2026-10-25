"""The one subprocess driver every adapter runs under."""
from __future__ import annotations

import asyncio
import contextlib
import os
import shutil
import signal
from collections import deque
from collections.abc import Callable
from dataclasses import replace

from aidlc.contracts import EventType

from .adapters import AgentInfra, CliAdapter, TurnOutcome

Emit = Callable[[EventType, dict], None]

KILL_GRACE_S = 10.0
LINE_LIMIT = 32 * 1024 * 1024  # tool results can make a single JSONL line large


def killpg(pid: int, sig: int) -> None:
    with contextlib.suppress(ProcessLookupError, PermissionError):
        os.killpg(pid, sig)


async def stop_group(proc: asyncio.subprocess.Process) -> None:
    """SIGINT the process group, then SIGKILL it if it outlives the grace period."""
    killpg(proc.pid, signal.SIGINT)
    try:
        await asyncio.wait_for(proc.wait(), KILL_GRACE_S)
    except TimeoutError:
        pass
    killpg(proc.pid, signal.SIGKILL)


async def drive(adapter: CliAdapter, emit: Emit, timeout_s: float, stop: asyncio.Event) -> TurnOutcome:
    """Run one turn of the agent CLI. `stop` set means interrupt; `timeout_s` is the soft deadline."""
    argv = adapter.argv()
    if shutil.which(argv[0], path=adapter.ctx.path) is None:
        return TurnOutcome("infra", f"agent CLI not found: {argv[0]}")
    try:
        await adapter.prepare()
    except AgentInfra as exc:
        return TurnOutcome("infra", str(exc), session_ref=adapter.ctx.resume_ref)
    try:
        proc = await asyncio.create_subprocess_exec(
            *argv, cwd=adapter.ctx.workspace, env=adapter.env(), stdin=asyncio.subprocess.DEVNULL,
            stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE, start_new_session=True, limit=LINE_LIMIT,
        )
    except (FileNotFoundError, PermissionError) as exc:
        return TurnOutcome("infra", f"agent CLI unavailable: {argv[0]}: {exc.strerror}")

    stderr: deque[str] = deque(maxlen=40)

    async def pump_stdout() -> None:
        assert proc.stdout
        while True:
            try:
                raw = await proc.stdout.readline()
            except ValueError:  # one line over LINE_LIMIT; the reader drops it and carries on
                continue
            if not raw:
                return
            for type_, data in adapter.parse(raw.decode(errors="replace")):
                emit(type_, data)

    async def pump_stderr() -> None:
        assert proc.stderr
        async for raw in proc.stderr:
            stderr.append(raw.decode(errors="replace"))

    run = asyncio.ensure_future(asyncio.gather(pump_stdout(), pump_stderr(), proc.wait()))
    stopped = asyncio.ensure_future(stop.wait())
    stopped_as: str | None = None
    try:
        done, _ = await asyncio.wait({run, stopped}, timeout=timeout_s, return_when=asyncio.FIRST_COMPLETED)
        if run not in done:
            stopped_as = "interrupted" if stopped in done else "timed_out"
            await stop_group(proc)
            try:
                # A grandchild that left the group can hold the pipes open; do not wait on it forever.
                await asyncio.wait_for(asyncio.shield(run), 5)
            except TimeoutError:
                pass
        code = await proc.wait()
    finally:
        stopped.cancel()
        if proc.returncode is None:
            killpg(proc.pid, signal.SIGKILL)
        if not run.done():
            run.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await run

    tail = "".join(stderr)
    outcome = adapter.finish(code, tail)
    if stopped_as == "timed_out":
        return replace(outcome, status="timed_out", reason=f"turn soft deadline of {timeout_s:.0f}s reached")
    if stopped_as == "interrupted":
        return replace(outcome, status="interrupted", reason="interrupted by directive")
    # The gateway-mode mapping reads a vendor refusal as infra or agent failure; on a plan it is the owner's to fix.
    if outcome.status in ("infra", "agent_failed") and (blocker := adapter.blocker(tail)) is not None:
        return replace(outcome, status="blocked", reason=blocker.kind, blocker=blocker)
    return outcome
