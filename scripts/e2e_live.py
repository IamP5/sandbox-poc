"""The live-session e2e scenarios (aidlc.session.v1 on the stub and the real ACP agents). scripts/e2e.py registers
them in its SCENARIOS table."""
from __future__ import annotations

import asyncio
import contextlib
import json
import os
import statistics
import subprocess
import sys
import tempfile
import time
import uuid

import httpx
import websockets

from e2e_kit import (
    API,
    HEADERS,
    OS_KEY,
    TERMINAL,
    TOKEN,
    actor,
    attach_url,
    branch_log,
    check,
    close_code,
    get_task,
    kubectl,
    port_forward,
    post_run,
    psql,
    read_until,
    sandboxes_for,
    task,
    wait_tasks,
    ws_connect,
)


# --------------------------------------------------------------------------- live sessions (aidlc.session.v1, the stub)

LIVE_PROTOCOL = "aidlc.session.v1"
TIMINGS: dict[str, list[float]] = {}


def timing(name: str, seconds: float) -> None:
    TIMINGS.setdefault(name, []).append(seconds)


def live_task(key: str, instruction: str, mode: str | None = None, permission_timeout_s: int | None = None,
              interactive: bool = True, **limits) -> dict:
    body = task(key, instruction, interactive=interactive, sleep_s=0,
                **({"idle_timeout_s": 600} if interactive else {}), **limits)
    body["live"] = {"mode": mode, "permission_timeout_s": permission_timeout_s}
    return body


LIVE_TASKS: list[str] = []  # every task post_live started; the scenario loop cancels what a scenario leaves live


def post_live(body: dict) -> str:
    r = post_run([body])
    assert r.status_code == 201, r.text
    LIVE_TASKS.append(r.json()["tasks"][0]["id"])
    return LIVE_TASKS[-1]


def cancel_all(task_ids: list[str]) -> None:
    """A live session left idle keeps llm-gateway scaled up for its idle_timeout_s, and gateway_idle fails on it.
    Cancelling a finished task changes nothing."""
    for tid in task_ids:
        try:
            r = httpx.post(f"{API}/v1/tasks/{tid}/cancel", headers=HEADERS, timeout=10)
            ok, detail = r.status_code in (200, 202), r.text[:200]
        except httpx.HTTPError as exc:
            ok, detail = False, repr(exc)
        if not ok:
            check(False, f"cancel the scenario's task {tid}", detail)


def is_event(f: dict, name: str, turn_no: int | None = None, **data) -> bool:
    return (f["type"] == "event" and f["event"] == name and (turn_no is None or f["turn_no"] == turn_no)
            and all(f["data"].get(k) == v for k, v in data.items()))


class Live:
    """One person's aidlc.session.v1 socket on one task, and every frame it got with its arrival time."""

    def __init__(self, task_id: str, who: str) -> None:
        self.task_id, self.who = task_id, who
        self.frames: list[tuple[float, dict]] = []
        self.start = 0  # until() looks at frames from here: the current connection's
        self.cursor: int | None = None
        self.snapshot: dict = {}
        self.ws = None
        self._reader: asyncio.Task | None = None
        self._new = asyncio.Event()

    async def open(self, after: int | None = None) -> dict:
        async with httpx.AsyncClient(timeout=10) as http:
            r = await http.post(f"{API}/v1/tasks/{self.task_id}/live", headers=actor(self.who), json={})
        assert r.status_code == 201, r.text
        body = r.json()
        self.start = len(self.frames)
        self.ws = await websockets.connect(body["url"], subprotocols=[LIVE_PROTOCOL], max_size=None)
        await self.ws.send(json.dumps({"type": "auth", "ticket": body["ticket"]}))
        await self.ws.send(json.dumps({"type": "subscribe", "after": after, "client_id": f"e2e-{self.who}"}))
        self._reader = asyncio.create_task(self._read(self.ws))
        await self.until(lambda f: f["type"] == "synced", 30)
        return self.snapshot

    async def _read(self, ws) -> None:
        with contextlib.suppress(websockets.ConnectionClosed):
            async for raw in ws:
                f = json.loads(raw)
                if f["type"] == "event":
                    self.cursor = max(self.cursor or 0, f["id"])
                elif f["type"] == "snapshot":
                    self.snapshot = f["snapshot"]
                self.frames.append((time.monotonic(), f))
                self._new.set()
        self._new.set()

    def seen(self) -> list[dict]:
        return [f for _, f in self.frames[self.start:]]

    async def until_at(self, pred, timeout: float = 60) -> tuple[float, dict]:
        """The first frame on this connection that matches, and when it arrived."""
        deadline = time.monotonic() + timeout
        checked = self.start
        while True:
            for i in range(checked, len(self.frames)):
                if pred(self.frames[i][1]):
                    return self.frames[i]
            checked = len(self.frames)
            if self._reader is None or self._reader.done():
                raise AssertionError(f"{self.who}'s socket closed ({self.ws.close_code}) before the frame came")
            left = deadline - time.monotonic()
            if left <= 0:
                raise AssertionError(f"no matching frame within {timeout}s on {self.who}'s socket")
            self._new.clear()
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(self._new.wait(), left)

    async def until(self, pred, timeout: float = 60) -> dict:
        return (await self.until_at(pred, timeout))[1]

    async def send_command(self, cmd: dict) -> tuple[str, float]:
        cid = uuid.uuid4().hex
        sent = time.monotonic()
        await self.ws.send(json.dumps({"type": "command", "id": cid, "cmd": cmd}))
        return cid, sent

    async def command(self, cmd: dict) -> dict:
        cid, _ = await self.send_command(cmd)
        return await self.until(lambda f: f["type"] == "receipt" and f["id"] == cid, 30)

    async def close(self) -> None:
        if self.ws is not None:
            await self.ws.close()
        if self._reader is not None:
            await self._reader


async def finished(c: Live, turn_no: int, timeout: float = 120) -> dict:
    return await c.until(lambda f: is_event(f, "turn.finished", turn_no), timeout)


def texts(frames: list[dict], turn_no: int, kind: str) -> dict[str, str]:
    """Per stream, the text of `kind` frames (delta or durable agent.text) of one turn, in offset order. Raises on
    a hole or an overlap, so equal text also means contiguous offsets."""
    pieces: dict[str, list[tuple[int, str]]] = {}
    for f in frames:
        if kind == "delta" and f["type"] == "delta" and f["turn_no"] == turn_no and f["kind"] == "text":
            pieces.setdefault(f["stream"], []).append((f["offset"], f["text"]))
        elif kind == "event" and is_event(f, "agent.text", turn_no):
            pieces.setdefault(f["data"]["stream"], []).append((f["data"]["offset"], f["data"]["text"]))
    out = {}
    for stream, parts in pieces.items():
        text = ""
        for offset, piece in sorted(parts):
            assert offset == len(text), f"{kind} stream {stream}: piece at {offset}, text so far {len(text)}"
            text += piece
        out[stream] = text
    return out


async def wait_idle(task_id: str, turns: int, timeout: float = 180) -> dict:
    return (await asyncio.to_thread(wait_tasks, [task_id], timeout,
                                    lambda t: t["state"] in {"idle", *TERMINAL} and len(t["turns"]) >= turns
                                    and t["turns"][turns - 1]["state"] not in ("pending", "running")))[task_id]


async def _live_stream() -> None:
    tid = post_live(live_task("live-stream", "Say hello."))
    await wait_idle(tid, 1)
    c = Live(tid, "alice")
    await c.open()
    for n in range(2, 7):
        await wait_idle(tid, n - 1)  # sent at turn.finished, a command would wait for that turn's report, not measure itself
        cid, sent = await c.send_command({"kind": "send", "text": f"[stub:stream] turn {n}"})
        receipt = await c.until(lambda f: f["type"] == "receipt" and f["id"] == cid, 30)
        check(receipt["ok"] and receipt["turn_no"] == n, f"live stream: send queued turn {n}", receipt)
        t_started, started = await c.until_at(lambda f: is_event(f, "turn.started", n), 60)
        t_delta, _ = await c.until_at(lambda f: f["type"] == "delta" and f["turn_no"] == n, 60)
        t_done, done = await c.until_at(lambda f: is_event(f, "turn.finished", n), 120)
        timing("send command -> turn.started at the client", t_started - sent)
        timing("turn.started -> first delta at the client", t_delta - t_started)
        if n == 2:
            check(t_delta < t_done, "live stream: the first delta arrives before turn.finished",
                  (round(t_delta - t_started, 3), round(t_done - t_started, 3)))
            check(done["data"]["status"] == "succeeded", "live stream: the streamed turn succeeded", done["data"])
            await asyncio.sleep(0.5)  # a durable chunk lands within EVENT_WINDOW_S of its delta
            frames = c.seen()
            deltas, durable = texts(frames, n, "delta"), texts(frames, n, "event")
            longest = max(durable.values(), key=len, default="")
            check(longest.count("of a long streamed reply") == 200, "live stream: the durable lane holds the whole reply",
                  len(longest))
            check(deltas == durable, "live stream: concatenated deltas equal the durable agent.text, per stream",
                  {s: (len(deltas.get(s, "")), len(t)) for s, t in durable.items()})
            check(sum(f["type"] == "delta" and f["turn_no"] == n for f in frames) > 1,
                  "live stream: the reply came as several deltas")
            ts = {f["event"]: f["ts"] for f in reversed(frames) if f["type"] == "event" and f["turn_no"] == n}
            print(f"INFO  live stream: runner clock turn.started -> first agent.text "
                  f"{(datetime_of(ts['agent.text']) - datetime_of(ts['turn.started'])):.3f}s (the agent's own time)")
    async with httpx.AsyncClient(timeout=10) as http:
        for n in range(7, 10):
            await wait_idle(tid, n - 1)
            sent = time.monotonic()
            r = await http.post(f"{API}/v1/tasks/{tid}/turns", headers={**actor("alice"), "Idempotency-Key": uuid.uuid4().hex},
                                json={"instruction": f"[stub:stream] turn {n}"})
            t_started, _ = await c.until_at(lambda f: is_event(f, "turn.started", n), 60)
            timing("POST /turns -> turn.started at the client", t_started - sent)
            check(r.status_code == 202, f"live stream: POST /turns queued turn {n}", r.text[:200])
            await finished(c, n)
    await c.close()


def datetime_of(ts: str) -> float:
    from datetime import datetime
    return datetime.fromisoformat(ts.replace("Z", "+00:00")).timestamp()


def s_live_stream() -> None:
    """[stub:stream]: deltas arrive before the turn ends and add up to the durable lane, stream by stream."""
    asyncio.run(_live_stream())


def turn_commit(task_id: str, turn_no: int) -> str:
    """`git show` of the turn's checkpoint commit on aidlc/<task_id>, or "" when the turn has none."""
    with port_forward("svc/git-server", 58182, 8080) as base, tempfile.TemporaryDirectory() as d:
        for _ in range(20):
            if subprocess.run(["git", "clone", "-q", "--branch", f"aidlc/{task_id}", f"{base}/demo.git", d],
                              capture_output=True).returncode == 0:
                log = subprocess.run(["git", "log", "--format=%H %s"], cwd=d, capture_output=True, text=True).stdout
                sha = next((line.split()[0] for line in log.splitlines() if line.endswith(f"(turn {turn_no})")), None)
                if sha is None:
                    return ""
                return subprocess.run(["git", "show", sha], cwd=d, capture_output=True, text=True).stdout
            time.sleep(0.5)
    return ""


def module(task_id: str, turn_no: int) -> str:
    return f"src/aidlc_{task_id}_t{turn_no}.py"


async def answer_when_asked(c: Live, turn_no: int, decision: str = "allow_once", reason: str = "") -> tuple[dict, dict]:
    """Answers the turn's next permission request as soon as it opens, timing the round trip. (opened, resolved)."""
    t_open, opened = await c.until_at(lambda f: is_event(f, "request.opened", turn_no), 120)
    rid, tool = opened["data"]["request_id"], opened["data"]["tool_call_id"]
    cid, sent = await c.send_command({"kind": "answer", "request_id": rid, "decision": decision, "reason": reason})
    t_res, resolved = await c.until_at(lambda f: is_event(f, "request.resolved", request_id=rid), 30)
    timing("request.opened -> request.resolved at the client (answer sent at once)", t_res - t_open)
    if decision != "deny":
        t_go, _ = await c.until_at(lambda f: is_event(f, "agent.tool_call", turn_no, tool_call_id=tool, status="in_progress"), 30)
        timing("request.opened -> the agent's tool call in_progress at the client", t_go - t_open)
    return opened, resolved


async def _live_permission() -> None:
    tid = post_live(live_task("live-perm", "[stub:ask] write the module"))
    c = Live(tid, "alice")
    await c.open()
    opened = await c.until(lambda f: is_event(f, "request.opened", 1), 180)
    rid = opened["data"]["request_id"]
    kinds = {o["kind"] for o in opened["data"]["options"]}
    check(opened["data"]["kind"] == "permission" and {"allow_once", "reject_once"} <= kinds,
          "live permission: [stub:ask] in mode ask opens a permission request", opened["data"])
    cursor = c.cursor
    await c.close()
    await asyncio.sleep(2)
    snap = await c.open(after=cursor)
    listed = [r for r in snap["requests"] if r["request_id"] == rid]
    check([r["fate"] for r in listed] == ["pending"], "live permission: after a reconnect the snapshot lists the request pending",
          snap["requests"])
    check(snap["task"]["needs"] == "answer", "live permission: the task view says it needs an answer", snap["task"]["needs"])
    check(all(f["id"] > cursor for f in c.seen() if f["type"] == "event"), "live permission: the reconnect replays nothing at or below the cursor")
    receipt = await c.command({"kind": "answer", "request_id": rid, "decision": "allow_once"})
    check(receipt["ok"], "live permission: allow_once accepted", receipt)
    resolved = await c.until(lambda f: is_event(f, "request.resolved", request_id=rid), 30)
    check(resolved["data"] | {"option_id": None} == {"request_id": rid, "outcome": "allowed", "option_id": None, "by": "person",
                                                    "answer_id": receipt["id"], "actor": "alice"},
          "live permission: request.resolved names the person, the actor and the answer", resolved["data"])
    again = await c.command({"kind": "answer", "request_id": rid, "decision": "allow_once"})
    check(not again["ok"] and again["error"] == "already_answered", "live permission: a second answer gets already_answered", again)
    done = await finished(c, 1)
    check(done["data"]["status"] == "succeeded", "live permission: the allowed turn succeeded", done["data"])
    await wait_idle(tid, 1)
    show = await asyncio.to_thread(turn_commit, tid, 1)
    check(f"+++ b/{module(tid, 1)}" in show, "live permission: the allowed file is in the turn's commit", show[:300])

    await c.command({"kind": "send", "text": "[stub:ask] write it again"})
    _, resolved = await answer_when_asked(c, 2, "deny", "not now")
    check(resolved["data"]["outcome"] == "denied" and resolved["data"]["actor"] == "alice", "live permission: deny resolves denied",
          resolved["data"])
    said = await c.until(lambda f: is_event(f, "agent.text", 2) and "not written" in f["data"]["text"], 30)
    check("not now" in said["data"]["text"], "live permission: the deny's reason reached the agent", said["data"]["text"])
    done = await finished(c, 2)
    await wait_idle(tid, 2)
    show = await asyncio.to_thread(turn_commit, tid, 2)
    check(done["data"]["status"] == "succeeded" and module(tid, 2) not in show and module(tid, 2) not in
          set((await asyncio.to_thread(branch_log, tid))[1]), "live permission: a denied write leaves no file", done["data"])
    for n in (3, 4, 5):
        await c.command({"kind": "send", "text": "[stub:ask] once more"})
        await answer_when_asked(c, n)
        await finished(c, n)
    await c.close()


def s_live_permission() -> None:
    """A prompt survives a reconnect, is answered once, and the answer is attributed; deny writes nothing."""
    asyncio.run(_live_permission())


async def _live_interrupt() -> None:
    tid = post_live(live_task("live-int", "Say hello."))
    await wait_idle(tid, 1)
    c = Live(tid, "alice")
    await c.open()
    for n in (2, 3, 4):
        await c.command({"kind": "send", "text": "[stub:slow] tick away"})
        await c.until(lambda f: f["type"] == "delta" and f["turn_no"] == n and "tick" in f["text"], 120)
        await asyncio.sleep(1)
        cid, sent = await c.send_command({"kind": "interrupt"})
        receipt = await c.until(lambda f: f["type"] == "receipt" and f["id"] == cid, 30)
        t_done, done = await c.until_at(lambda f: is_event(f, "turn.finished", n), 30)
        timing("interrupt command -> turn.finished at the client", t_done - sent)
        check(receipt["ok"] and done["data"]["status"] == "interrupted" and t_done - sent < 2,
              f"live interrupt: turn {n} finished interrupted within 2 s", (receipt, done["data"]["status"], round(t_done - sent, 3)))
    await c.command({"kind": "send", "text": "Now write the module."})
    started = await c.until(lambda f: is_event(f, "turn.started", 5), 60)
    done = await finished(c, 5)
    check(done["data"]["status"] == "succeeded" and started["data"]["resume"], "live interrupt: the next send runs and succeeds",
          (done["data"], started["data"]))
    check(not [f for f in c.seen() if is_event(f, "agent.restarted")], "live interrupt: no agent.restarted")
    await wait_idle(tid, 5)
    refs = await asyncio.to_thread(psql, f"SELECT DISTINCT report->>'agent_session_ref' FROM turn_run WHERE task_id = '{tid}'")
    check(len(refs) == 1 and refs[0], "live interrupt: every turn ran in the same agent session", refs)
    await c.close()


def s_live_interrupt() -> None:
    """[stub:slow]: an interrupt ends the turn within 2 s, and the session goes on with the same agent."""
    asyncio.run(_live_interrupt())


async def _live_stuck() -> None:
    tid = post_live(live_task("live-stuck", "Say hello."))
    await wait_idle(tid, 1)
    c = Live(tid, "alice")
    await c.open()
    await c.command({"kind": "send", "text": "[stub:stuck] spin"})
    await c.until(lambda f: f["type"] in ("delta", "event") and f.get("turn_no") == 2 and "not listening" in
                  (f.get("text") or f.get("data", {}).get("text", "")), 120)
    sent = time.monotonic()
    receipt = await c.command({"kind": "interrupt"})
    restarted = await c.until(lambda f: is_event(f, "agent.restarted"), 40)
    done = await finished(c, 2, 40)
    check(receipt["ok"] and restarted["data"]["reloaded"], "live stuck: the agent ignored session/cancel and was respawned, its "
          "session reloaded", restarted["data"])
    check(done["data"]["status"] == "interrupted", "live stuck: the stuck turn finished interrupted",
          (done["data"], round(time.monotonic() - sent, 1)))
    await c.command({"kind": "send", "text": "Now write the module."})
    done = await finished(c, 3)
    check(done["data"]["status"] == "succeeded", "live stuck: the session continues and the next turn succeeds", done["data"])
    await c.close()


def s_live_stuck() -> None:
    """[stub:stuck]: session/cancel is ignored, so the runner kills and respawns the agent; the session goes on."""
    asyncio.run(_live_stuck())


async def _live_steer() -> None:
    tid = post_live(live_task("live-steer", "Say hello."))
    await wait_idle(tid, 1)
    c = Live(tid, "alice")
    await c.open()
    await c.command({"kind": "send", "text": "[stub:steer] wait for a steer"})
    await c.until(lambda f: is_event(f, "turn.started", 2), 60)
    receipt = await c.command({"kind": "send", "text": "name it refunds", "dispatch": "steer"})
    check(receipt["ok"] and receipt["turn_no"] == 2, "live steer: the steer joins the running turn", receipt)
    told = await c.until(lambda f: is_event(f, "user.message", 2, source="steer", steer_id=receipt["id"]), 30)
    check(told["data"]["actor"] == "alice", "live steer: the runner told the agent, as user.message from alice", told["data"])
    done = await finished(c, 2)
    check(done["data"]["status"] == "succeeded", "live steer: the steered turn succeeded", done["data"])
    await wait_idle(tid, 2)
    show = await asyncio.to_thread(turn_commit, tid, 2)
    check("+# steered: name it refunds" in show, "live steer: the steered text is in that turn's commit", show[-400:])
    idle = await c.command({"kind": "send", "text": "too late", "dispatch": "steer"})
    check(not idle["ok"] and idle["error"] == "not_running", "live steer: a steer with nothing running is refused not_running", idle)
    await c.close()


def s_live_steer() -> None:
    """[stub:steer]: a steer sent while the turn runs reaches the agent and lands in that turn's commit."""
    asyncio.run(_live_steer())


async def _live_settings() -> None:
    tid = post_live(live_task("live-plan", "Say hello."))
    await wait_idle(tid, 1)
    c = Live(tid, "alice")
    snap = await c.open()
    receipt = await c.command({"kind": "configure", "mode": "plan"})
    check(receipt["ok"], "live settings: configure mode plan accepted", receipt)
    applied = await c.until(lambda f: is_event(f, "session.settings") and f["data"]["settings"]["mode"] == "plan", 30)
    check(applied["data"]["applied"] and applied["data"]["rev"] == snap["settings_rev"] + 1,
          "live settings: session.settings says plan applied, at the next rev", applied["data"])
    await c.command({"kind": "send", "text": "Write the module."})
    done = await finished(c, 2)
    planned = [f for f in c.seen() if is_event(f, "agent.plan", 2)]
    check(done["data"]["status"] == "succeeded" and planned, "live settings: the plan-mode turn succeeded with a plan", done["data"])
    await wait_idle(tid, 2)
    _, files = await asyncio.to_thread(branch_log, tid)
    check(module(tid, 1) in files and module(tid, 2) not in files, "live settings: the plan-mode turn wrote nothing",
          sorted(f for f in files if f.startswith("src/")))
    await c.close()
    snap = await c.open()
    check(snap["settings"]["mode"] == "plan" and snap["settings_applied_rev"] == snap["settings_rev"],
          "live settings: the snapshot shows plan desired and applied", (snap["settings"], snap["settings_rev"],
                                                                         snap["settings_applied_rev"]))
    await c.close()


def s_live_settings() -> None:
    """configure mode plan: applied by the agent, and a turn in plan mode changes no file."""
    asyncio.run(_live_settings())


async def _live_driver() -> None:
    tid = post_live(live_task("live-driver", "Say hello."))
    await wait_idle(tid, 1)
    alice, bob, carol = Live(tid, "alice"), Live(tid, "bob"), Live(tid, "carol")
    for c in (alice, bob, carol):
        await c.open()
    took = await alice.command({"kind": "take_control"})
    check(took["ok"], "live driver: alice takes the free driver lease", took)

    def ticket(who: str, mode: str) -> str:
        r = httpx.post(f"{API}/v1/tasks/{tid}/terminal", headers=actor(who), json={"mode": mode}, timeout=10)
        assert r.status_code == 201, r.text
        return r.json()["ticket"]

    with attach_url() as url:
        ctl = await ws_connect(url, ticket("alice", "control"))
        viewer = await ws_connect(url, ticket("carol", "view"))
        await ctl.send(json.dumps({"type": "stdin", "data": "echo alice-$((6*7))\n"}))
        check("alice-42" in await read_until(ctl, "alice-42"), "live driver: the driver controls the terminal")
        refused = await bob.command({"kind": "send", "text": "my turn"})
        check(not refused["ok"] and refused["error"] == "not_driver", "live driver: another person's command gets not_driver", refused)
        taken = await bob.command({"kind": "take_control"})
        check(taken["ok"], "live driver: bob takes control", taken)
        control = await alice.until(lambda f: f["type"] == "control" and f["driver"]["actor"] == "bob", 15)
        check(control["driver"]["you"] == "watcher", "live driver: alice gets a control frame naming bob", control)
        check(await close_code(ctl) == 4410, "live driver: alice's terminal controller is closed 4410", ctl.close_code)
        mine = await bob.command({"kind": "send", "text": "Write the module."})
        check(mine["ok"], "live driver: bob, now the driver, sends a turn", mine)
        bob_ctl = await ws_connect(url, ticket("bob", "control"))
        await bob_ctl.send(json.dumps({"type": "stdin", "data": "echo bob-$((6*7))\n"}))
        check("bob-42" in await read_until(viewer, "bob-42"), "live driver: carol's terminal viewer is untouched and sees bob's shell")
        await carol.ws.send(json.dumps({"type": "ping"}))
        check((await carol.until(lambda f: f["type"] == "pong", 10))["type"] == "pong", "live driver: carol's watcher socket stays open")
        await asyncio.sleep(1)
        alice_again = await alice.command({"kind": "send", "text": "mine again"})
        check(not alice_again["ok"] and alice_again["error"] == "not_driver", "live driver: alice is now a watcher", alice_again)
        for ws in (bob_ctl, viewer):
            await ws.close()
    for c in (alice, bob, carol):
        await c.close()


def s_live_driver() -> None:
    """One driver: a watcher's command is refused, take_control moves the lease and evicts the old terminal controller."""
    asyncio.run(_live_driver())


async def _live_cp_restart() -> None:
    tid = post_live(live_task("live-cp", "[stub:ask] write the module"))
    c = Live(tid, "alice")
    await c.open()
    opened = await c.until(lambda f: is_event(f, "request.opened", 1), 180)
    rid, cursor = opened["data"]["request_id"], c.cursor
    await c.close()
    [old] = (await asyncio.to_thread(kubectl, "-n", "aidlc-system", "get", "pod", "-l", "app=dispatch-api", "-o", "name")).split()
    await asyncio.to_thread(kubectl, "-n", "aidlc-system", "delete", old)
    await asyncio.to_thread(kubectl, "-n", "aidlc-system", "rollout", "status", "deploy/dispatch-api", "--timeout=120s")
    deadline = time.time() + 60
    while time.time() < deadline:
        with contextlib.suppress(httpx.HTTPError):
            if httpx.get(f"{API}/healthz", timeout=2).status_code == 200:
                break
        await asyncio.sleep(1)
    snap = await c.open(after=cursor)
    check([r["fate"] for r in snap["requests"] if r["request_id"] == rid] == ["pending"],
          "live cp restart: after dispatch-api restarted, the request is still pending", snap["requests"])
    receipt = await c.command({"kind": "answer", "request_id": rid, "decision": "allow_once"})
    resolved = await c.until(lambda f: is_event(f, "request.resolved", request_id=rid), 60)
    done = await finished(c, 1)
    check(receipt["ok"] and resolved["data"]["by"] == "person" and done["data"]["status"] == "succeeded",
          "live cp restart: the answer after the restart reaches the agent and the turn completes", (receipt, done["data"]))
    dupes = await asyncio.to_thread(psql, f"SELECT count(*) FROM (SELECT 1 FROM event WHERE task_id = '{tid}' "
                                          "GROUP BY attempt_no, seq HAVING count(*) > 1) d")
    gapless = await asyncio.to_thread(psql, f"SELECT count(*) = max(seq) + 1 FROM event WHERE task_id = '{tid}' AND attempt_no = 1")
    check(dupes == ["0"] and gapless == ["t"], "live cp restart: no duplicate and no missing (task, attempt, seq) rows",
          (dupes, gapless))
    await wait_idle(tid, 1)
    v = get_task(tid)
    check(v["attempt"] == 1, "live cp restart: the same attempt carried on", v["attempt"])
    await c.close()


def s_live_cp_restart() -> None:
    """dispatch-api restarts while a prompt waits: the runner's link reconnects, and the later answer still lands."""
    asyncio.run(_live_cp_restart())


async def _live_lost() -> None:
    tid = post_live(live_task("live-lost", "Say hello."))
    await wait_idle(tid, 1)
    c = Live(tid, "alice")
    await c.open()
    await c.command({"kind": "send", "text": "[stub:ask] write the module"})
    opened = await c.until(lambda f: is_event(f, "request.opened", 2), 60)
    rid = opened["data"]["request_id"]
    [box] = await asyncio.to_thread(sandboxes_for, tid)
    with port_forward("svc/opensandbox-server", 58191, 80, ns="opensandbox-system") as base:
        httpx.delete(f"{base}/v1/sandboxes/{box['id']}", headers={"OPEN-SANDBOX-API-KEY": OS_KEY}, timeout=10)
    again = await c.until(lambda f: is_event(f, "request.opened", 2) and f["attempt"] == 2, 240)
    await c.close()
    snap = await c.open()
    fates = {r["request_id"]: (r["attempt"], r["fate"]) for r in snap["requests"]}
    check(fates.get(rid) == (1, "expired"), "live lost: the snapshot shows attempt 1's request expired", fates)
    check(fates.get(again["data"]["request_id"]) == (2, "pending"), "live lost: attempt 2 re-ran the turn and asks again", fates)
    late = await c.command({"kind": "answer", "request_id": rid, "decision": "allow_once"})
    check(not late["ok"] and late["error"] == "expired", "live lost: answering the expired request is refused expired", late)
    await c.command({"kind": "answer", "request_id": again["data"]["request_id"], "decision": "allow_once"})
    done = await c.until(lambda f: is_event(f, "turn.finished", 2) and f["attempt"] == 2, 60)
    check(done["data"]["status"] == "succeeded", "live lost: the re-run turn succeeds in attempt 2", done["data"])
    await c.close()


def s_live_lost() -> None:
    """The sandbox is deleted while a prompt waits: the prompt expires and attempt 2 re-runs the turn."""
    asyncio.run(_live_lost())


def s_live_batch() -> None:
    """Batch is the live path in auto: [stub:ask] is allowed by policy, so no permission_request row is ever written."""
    tid = post_live(live_task("live-batch", "[stub:ask] write the module", interactive=False))
    v = wait_tasks([tid], 300)[tid]
    check(v["state"] == "succeeded", "live batch: a batch [stub:ask] task succeeds", (v["state"], v["reason"]))
    rows = psql(f"SELECT count(*) FROM permission_request WHERE task_id = '{tid}'")
    asked = psql(f"SELECT count(*) FROM event WHERE task_id = '{tid}' AND type LIKE 'request.%'")
    check(rows == ["0"] and asked == ["0"], "live batch: no permission_request rows and no request events", (rows, asked))
    check(module(tid, 1) in branch_log(tid)[1], "live batch: the policy-allowed file is published")


async def _live_timeout() -> None:
    tid = post_live(live_task("live-timeout", "[stub:ask] write the module", permission_timeout_s=30))
    c = Live(tid, "alice")
    await c.open()
    t_open, opened = await c.until_at(lambda f: is_event(f, "request.opened", 1), 180)
    check(opened["data"]["timeout_s"] == 30, "live timeout: the request carries permission_timeout_s", opened["data"])
    t_res, resolved = await c.until_at(lambda f: is_event(f, "request.resolved", request_id=opened["data"]["request_id"]), 60)
    check(resolved["data"]["by"] == "timeout" and resolved["data"]["outcome"] == "denied" and 28 <= t_res - t_open <= 35,
          "live timeout: nobody answered, so it resolved by timeout after about 30 s", (resolved["data"], round(t_res - t_open, 1)))
    done = await finished(c, 1)
    check(done["data"]["status"] == "succeeded", "live timeout: the turn finishes", done["data"])
    await c.close()


def s_live_timeout() -> None:
    """permission_timeout_s=30 and nobody answers: the runner denies it by itself and the turn ends."""
    asyncio.run(_live_timeout())


SECRET_NEEDLES = ("STUBSECRET", "sk-ant-oat01")


async def _live_leaks() -> None:
    tid = post_live(live_task("live-leaks", "Say hello."))
    await wait_idle(tid, 1)
    c = Live(tid, "alice")
    await c.open()
    await c.command({"kind": "send", "text": "[stub:secret] say the key"})
    done = await finished(c, 2)
    await wait_idle(tid, 2)
    await asyncio.sleep(1)
    frames = c.seen()
    deltas = "\n".join(texts(frames, 2, "delta").values())
    durable = "\n".join(texts(frames, 2, "event").values())
    events = "\n".join(await asyncio.to_thread(psql, f"SELECT data::text FROM event WHERE task_id = '{tid}' ORDER BY id"))
    reports = "\n".join(await asyncio.to_thread(psql, f"SELECT report::text FROM turn_run WHERE task_id = '{tid}'"))
    view = json.dumps(get_task(tid))
    patch = httpx.get(f"{API}/v1/tasks/{tid}/patch", headers=HEADERS, timeout=10).text
    dump = await asyncio.to_thread(kubectl, "-n", "aidlc-system", "exec", "deploy/postgres", "--", "pg_dump", "-U", "postgres", "aidlc")
    said = "the key is [redacted] and nothing else"
    check(done["data"]["status"] == "succeeded" and said in deltas and said in durable,
          "live leaks: the secret turn ran, and both lanes hold its redacted text (positive control)", done["data"])
    for name, text in (("delta stream", deltas), ("agent.text stream", durable), ("event row", events),
                       ("turn report", reports), ("task view", view), ("patch", patch), ("pg_dump", dump)):
        check(not any(n in text for n in SECRET_NEEDLES), f"live leaks: the split secret appears in no {name}",
              [n for n in SECRET_NEEDLES if n in text])
    await c.close()


def s_live_leaks() -> None:
    """[stub:secret] splits a Claude-shaped token across two chunks: no lane, report or patch carries it."""
    asyncio.run(_live_leaks())


async def aidlc_cli(*args: str, who: str = "alice") -> asyncio.subprocess.Process:
    """The local `aidlc` client as a person runs it, against the kind API."""
    return await asyncio.create_subprocess_exec(
        sys.executable, "-m", "aidlc.client.cli", *args, "--server", API, "--token", TOKEN, "--actor", who,
        stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
        env={**os.environ, "PYTHONUNBUFFERED": "1"})


class Plain:
    """`aidlc attach --plain`: lines to its stdin, its stdout collected with arrival times."""

    def __init__(self, proc: asyncio.subprocess.Process) -> None:
        self.proc, self.out = proc, ""
        self.reader = asyncio.create_task(self._read())

    async def _read(self) -> None:
        while chunk := await self.proc.stdout.read(4096):
            self.out += chunk.decode()

    async def until(self, text: str, timeout: float = 120) -> float:
        deadline = time.monotonic() + timeout
        while text not in self.out:
            if self.proc.returncode is not None or time.monotonic() > deadline:
                raise AssertionError(f"aidlc attach never printed {text!r}:\n{self.out[-2000:]}")
            await asyncio.sleep(0.05)
        return time.monotonic()

    async def line(self, text: str) -> float:
        self.proc.stdin.write(text.encode() + b"\n")
        await self.proc.stdin.drain()
        return time.monotonic()


async def _live_local_client() -> None:
    tid = post_live(live_task("live-local", "Say hello."))
    await wait_idle(tid, 1)
    c = Plain(await aidlc_cli("attach", tid, "--plain"))
    try:
        await c.until(f"aidlc · task {tid}", 30)
        await c.line("[stub:ask] write the module")
        shown = await c.until("press 1-", 180)
        check("? permission" in c.out, "local client: aidlc attach shows the agent's permission prompt", c.out[-600:])
        await c.line("1")
        resolved = await c.until("allowed by alice", 30)
        timing("aidlc attach: prompt shown -> answer resolved (keypress 1)", resolved - shown)
        await c.until("turn 2 succeeded", 120)
        check(f"+++ b/{module(tid, 2)}" in c.out, "local client: the write's diff shows under its tool call", c.out[-1500:])
        await c.line("/quit")
        code = await asyncio.wait_for(c.proc.wait(), 15)
        check(code == 0, "local client: /quit leaves with exit 0", code)
    finally:
        if c.proc.returncode is None:
            c.proc.kill()
    await wait_idle(tid, 2)
    show = await asyncio.to_thread(turn_commit, tid, 2)
    check(f"+++ b/{module(tid, 2)}" in show, "local client: the file allowed from aidlc attach is in the turn's commit", show[:300])


def s_live_local_client() -> None:
    """aidlc attach --plain drives a [stub:ask] turn: the prompt shows, a keypress answers it, the file lands."""
    asyncio.run(_live_local_client())


class AcpEditor:
    """A small ACP client driving `aidlc acp` over its stdio, as Zed would."""

    def __init__(self, proc: asyncio.subprocess.Process) -> None:
        self.proc = proc
        self.next = 0
        self.calls: dict[int, asyncio.Future] = {}
        self.updates: list[tuple[float, dict]] = []
        self.asked: asyncio.Queue[dict] = asyncio.Queue()
        self.reader = asyncio.create_task(self._read())

    async def _read(self) -> None:
        while line := await self.proc.stdout.readline():
            msg = json.loads(line)
            if "method" not in msg:
                self.calls.pop(msg["id"]).set_result(msg)
            elif msg["method"] == "session/update":
                self.updates.append((time.monotonic(), msg["params"]["update"]))
            else:
                self.asked.put_nowait(msg)

    def _send(self, obj: dict) -> None:
        self.proc.stdin.write(json.dumps(obj).encode() + b"\n")

    async def call(self, method: str, params: dict, timeout: float = 180) -> dict:
        self.next += 1
        future = asyncio.get_running_loop().create_future()
        self.calls[self.next] = future
        self._send({"jsonrpc": "2.0", "id": self.next, "method": method, "params": params})
        return await asyncio.wait_for(future, timeout)

    def reply(self, request: dict, result: dict) -> None:
        self._send({"jsonrpc": "2.0", "id": request["id"], "result": result})

    def said(self, since: int = 0, kind: str = "agent_message_chunk") -> str:
        return "".join(u["content"]["text"] for _, u in self.updates[since:] if u["sessionUpdate"] == kind)


async def _live_acp_bridge() -> None:
    tid = post_live(live_task("live-acp", "Say hello."))
    await wait_idle(tid, 1)
    editor = AcpEditor(await aidlc_cli("acp", tid))
    try:
        init = (await editor.call("initialize", {"protocolVersion": 1, "clientCapabilities": {}}))["result"]
        check(init["protocolVersion"] == 1 and init["agentCapabilities"]["loadSession"], "acp bridge: initialize offers loadSession", init)
        loaded = await editor.call("session/load", {"sessionId": tid, "cwd": "/tmp", "mcpServers": []})
        check("result" in loaded and editor.said(kind="user_message_chunk") == "Say hello." and "Stub reply" in editor.said(),
              "acp bridge: session/load replays turn 1 as session/update before it answers",
              (loaded, editor.said(kind="user_message_chunk"), editor.said()[:120]))
        check(loaded["result"]["modes"]["currentModeId"] == "ask", "acp bridge: the session's mode is ask", loaded["result"].get("modes"))

        before = len(editor.updates)
        sent = time.monotonic()
        prompt = asyncio.ensure_future(editor.call("session/prompt", {"sessionId": tid, "prompt": [
            {"type": "text", "text": "[stub:stream] stream a long reply"}]}))
        answer = await prompt
        done = time.monotonic()
        chunks = [(t, u) for t, u in editor.updates[before:] if u["sessionUpdate"] == "agent_message_chunk"]
        check(answer.get("result") == {"stopReason": "end_turn"}, "acp bridge: a [stub:stream] prompt ends end_turn", answer)
        check(len(chunks) > 1 and chunks[0][0] < done, "acp bridge: the reply streamed in several chunks before the prompt answered",
              (len(chunks), round(chunks[0][0] - sent, 3) if chunks else None, round(done - sent, 3)))
        check(editor.said(before).count("of a long streamed reply") == 200, "acp bridge: the streamed text came whole, once",
              editor.said(before).count("of a long streamed reply"))
        if chunks:
            timing("aidlc acp: session/prompt -> first agent_message_chunk", chunks[0][0] - sent)

        prompt = asyncio.ensure_future(editor.call("session/prompt", {"sessionId": tid, "prompt": [
            {"type": "text", "text": "[stub:ask] write the module"}]}))
        asked = await asyncio.wait_for(editor.asked.get(), 180)
        shown = time.monotonic()
        options = {o["kind"]: o["optionId"] for o in asked["params"]["options"]}
        check(asked["method"] == "session/request_permission" and "allow_once" in options,
              "acp bridge: the agent's permission request reaches the editor", asked)
        editor.reply(asked, {"outcome": {"outcome": "selected", "optionId": options.get("allow_once")}})
        answer = await prompt
        timing("aidlc acp: request_permission shown -> prompt answered", time.monotonic() - shown)
        check(answer.get("result") == {"stopReason": "end_turn"}, "acp bridge: the allowed turn ends end_turn", answer)
        check(editor.asked.empty(), "acp bridge: the editor was asked once")
    finally:
        if editor.proc.returncode is None:
            editor.proc.kill()
    await wait_idle(tid, 3)
    show = await asyncio.to_thread(turn_commit, tid, 3)
    check(f"+++ b/{module(tid, 3)}" in show, "acp bridge: the file the editor allowed is in the turn's commit", show[:300])


def s_live_acp_bridge() -> None:
    """aidlc acp under a small ACP client: initialize, session/load replays, a prompt streams, a permission round trip."""
    asyncio.run(_live_acp_bridge())


def s_agents() -> None:
    """The real Claude Code, Copilot and Codex ACP agents in the sandbox, against the gateway's canned answers: a
    batch turn runs in mode auto and streams; an interactive turn in mode ask round-trips a permission request."""
    agents = ("claude_code", "copilot", "codex")
    r = post_run([task(f"real-{a.replace('_', '-')}", "Reply with one short sentence.", agent=a) for a in agents])
    check(r.status_code == 201, "agents: claude_code, copilot and codex accepted", r.text[:300])
    if r.status_code != 201:
        return
    ids = {t["key"]: t["id"] for t in r.json()["tasks"]}
    views = wait_tasks(list(ids.values()), 300)
    for key, tid in ids.items():
        v = views[tid]
        check(v["state"] == "succeeded" and v["turns"][0]["state"] == "succeeded", f"agents: {key} finished a batch turn in the sandbox",
              (v["state"], v["reason"], v["turns"]))
        counts = dict(row.split("|") for row in psql(
            f"SELECT type, count(*) FROM event WHERE task_id = '{tid}' AND type IN ('agent.text', 'session.settings') GROUP BY type"))
        check(counts.get("session.settings", "0") != "0", f"agents: {key} ran as a live ACP agent", counts)
        check(counts.get("agent.text", "0") != "0", f"agents: {key} streamed agent.text", counts)

    git = asyncio.Lock()  # turn_commit port-forwards on one fixed local port

    async def asks(agent: str) -> None:
        """Mode ask: the canned model calls the agent's shell tool, the agent asks, alice allows, the command's file
        lands in the turn's commit, and the agent's text streams."""
        body = live_task(f"ask-{agent.replace('_', '-')}", "[canned:shell] Write canned.txt.", mode="ask")
        body["agent"], body["verify_commands"] = {"kind": agent}, []
        tid = await asyncio.to_thread(post_live, body)
        c = Live(tid, "alice")
        await c.open()
        try:
            opened = await c.until(lambda f: is_event(f, "request.opened", 1), 300)
            data = opened["data"]
            check(data["kind"] == "permission" and data["tool_kind"] == "execute" and "canned" in json.dumps(data),
                  f"agents: {agent} in mode ask asked before running its shell tool", data)
            receipt = await c.command({"kind": "answer", "request_id": data["request_id"], "decision": "allow_once"})
            resolved = await c.until(lambda f: is_event(f, "request.resolved", request_id=data["request_id"]), 30)
            check(receipt["ok"] and resolved["data"]["outcome"] == "allowed" and resolved["data"]["actor"] == "alice",
                  f"agents: {agent} took alice's allow_once", (receipt, resolved["data"]))
            done = await finished(c, 1, 300)
            check(done["data"]["status"] == "succeeded", f"agents: {agent}'s permission-gated turn succeeded", done["data"])
            said = "".join(f["data"]["text"] for f in c.seen() if is_event(f, "agent.text", 1))
            check("Stub reply from aidlc llm-gateway" in said, f"agents: {agent} streamed agent.text after its tool ran",
                  said[-200:])
            await wait_idle(tid, 1)
            async with git:
                show = await asyncio.to_thread(turn_commit, tid, 1)
            check("+++ b/canned.txt" in show, f"agents: {agent}'s allowed command wrote canned.txt into the turn's commit",
                  show[:300])
        finally:
            await c.close()

    async def all_ask() -> None:
        await asyncio.gather(*(asks(a) for a in agents))

    asyncio.run(all_ask())


def print_timings() -> None:
    for name, xs in TIMINGS.items():
        print(f"INFO  timing: {name}: n={len(xs)} median {statistics.median(xs):.3f}s min {min(xs):.3f}s max {max(xs):.3f}s")
