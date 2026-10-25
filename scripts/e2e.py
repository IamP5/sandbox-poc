"""End-to-end checks of the dispatch PoC against the live kind cluster.

Run: uv run python scripts/e2e.py [scenario ...]   (default: all)
Each scenario prints PASS/FAIL lines; the process exits non-zero if any check failed.
"""
from __future__ import annotations

import json
import subprocess
import sys
import tempfile
import threading
import time
import uuid
from pathlib import Path

import httpx

API = "http://localhost:8080"
TOKEN = (Path(__file__).resolve().parent.parent / ".local" / "demo-token").read_text().strip()
HEADERS = {"Authorization": f"Bearer {TOKEN}"}
SANDBOX_NS = "aidlc-sandboxes"
TERMINAL = {"succeeded", "failed", "timed_out", "cancelled"}

failures: list[str] = []


def check(ok: bool, what: str, detail: object = "") -> bool:
    print(f"{'PASS' if ok else 'FAIL'}  {what}" + ("" if ok or detail == "" else f"  ({detail})"))
    if not ok:
        failures.append(what)
    return ok


def kubectl(*args: str) -> str:
    return subprocess.run(["kubectl", *args], capture_output=True, text=True, check=True).stdout


def task(key: str, mode: str = "ok", sleep_s: int = 2, timeout_s: int = 600, **extra) -> dict:
    return {
        "key": key,
        "repo": {"name": "demo", "base_ref": "main"},
        "instruction": f"Implement Unit '{key}' with a function and a unit test.",
        "context": [{"path": f"construction/{key}/functional-spec.md", "content": f"# {key}\nReturn a greeting."}],
        "verify_commands": ["python -m pytest -q"] if mode == "ok" else [],
        "agent": {"kind": "stub", "stub_mode": mode, "stub_sleep_s": sleep_s},
        "limits": {"timeout_s": timeout_s, **extra.pop("limits", {})},
        **extra,
    }


def post_run(tasks: list[dict], key: str | None = None) -> httpx.Response:
    return httpx.post(
        f"{API}/v1/runs",
        headers={**HEADERS, "Idempotency-Key": key or f"e2e-{uuid.uuid4().hex[:10]}"},
        json={"labels": {"suite": "e2e"}, "tasks": tasks},
        timeout=30,
    )


def get_task(task_id: str) -> dict:
    return httpx.get(f"{API}/v1/tasks/{task_id}", headers=HEADERS, timeout=10).json()


def wait_tasks(task_ids: list[str], timeout_s: float, until=lambda t: t["state"] in TERMINAL) -> dict[str, dict]:
    deadline = time.time() + timeout_s
    views: dict[str, dict] = {}
    while time.time() < deadline:
        views = {tid: get_task(tid) for tid in task_ids}
        if all(until(v) for v in views.values()):
            return views
        time.sleep(2)
    return views


def jobs_for(task_id: str) -> list[str]:
    out = kubectl("-n", SANDBOX_NS, "get", "jobs", "-l", f"aidlc.io/task-id={task_id}", "-o", "name")
    return out.split()


def remote_branches() -> dict[str, str]:
    """branch -> sha, read through a port-forward to git-server."""
    pf = subprocess.Popen(
        ["kubectl", "-n", "aidlc-system", "port-forward", "svc/git-server", "58181:8080"],
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
    )
    try:
        for _ in range(30):
            out = subprocess.run(["git", "ls-remote", "http://localhost:58181/demo.git"], capture_output=True, text=True)
            if out.returncode == 0:
                return {ref.removeprefix("refs/heads/"): sha for sha, ref in (l.split("\t") for l in out.stdout.splitlines())}
            time.sleep(0.5)
        raise RuntimeError("git-server port-forward never came up")
    finally:
        pf.terminate()


def branch_file(branch: str, path: str) -> str:
    pf = subprocess.Popen(
        ["kubectl", "-n", "aidlc-system", "port-forward", "svc/git-server", "58182:8080"],
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
    )
    try:
        with tempfile.TemporaryDirectory() as d:
            for _ in range(30):
                if subprocess.run(["git", "clone", "-q", "--branch", branch, "http://localhost:58182/demo.git", d],
                                  capture_output=True).returncode == 0:
                    return (Path(d) / path).read_text() if (Path(d) / path).exists() else ""
                time.sleep(0.5)
        return ""
    finally:
        pf.terminate()


def gateway_replicas() -> int:
    return int(kubectl("-n", "aidlc-system", "get", "deploy", "llm-gateway", "-o", "jsonpath={.spec.replicas}") or 0)


# --------------------------------------------------------------------------- scenarios


def s_fanout() -> None:
    """4 tasks, Kueue quota of 3: all succeed, never more than 3 sandboxes at once, one branch each."""
    keys = [f"unit-{i}" for i in range(4)]
    peak = {"running": 0, "gateway": 0}
    stop = threading.Event()

    def watch() -> None:
        while not stop.is_set():
            pods = kubectl("-n", SANDBOX_NS, "get", "pods", "-l", "app.kubernetes.io/managed-by=aidlc-dispatch",
                           "--field-selector=status.phase=Running", "-o", "name").split()
            peak["running"] = max(peak["running"], len(pods))
            peak["gateway"] = max(peak["gateway"], gateway_replicas())
            time.sleep(1)

    threading.Thread(target=watch, daemon=True).start()
    r = post_run([task(k, sleep_s=12) for k in keys])
    check(r.status_code == 201, "fanout: POST /v1/runs -> 201", r.text[:200])
    run = r.json()
    ids = [t["id"] for t in run["tasks"]]
    views = wait_tasks(ids, 420)
    stop.set()
    check(all(v["state"] == "succeeded" for v in views.values()), "fanout: all 4 tasks succeeded",
          {v["key"]: (v["state"], v.get("reason")) for v in views.values()})
    check(0 < peak["running"] <= 3, f"fanout: peak concurrent sandboxes {peak['running']} within Kueue quota 3")
    check(peak["gateway"] >= 1, f"fanout: KEDA scaled llm-gateway up (peak {peak['gateway']})")
    branches = remote_branches()
    for v in views.values():
        result = v.get("result") or {}
        branch = result.get("branch")
        check(branch in branches and branches[branch] == result.get("head_sha"),
              f"fanout: {v['key']} branch {branch} published at reported sha", result)
    sample = next(iter(views.values()))
    check("def " in branch_file(sample["result"]["branch"], f"src/aidlc_{sample['id']}.py"),
          "fanout: published branch contains the agent's code")
    patch = httpx.get(f"{API}/v1/tasks/{sample['id']}/patch", headers=HEADERS, timeout=10)
    check(patch.status_code == 200 and "diff --git" in patch.text, "fanout: GET patch returns the diff")
    check(all(v.get("attempt") == 1 for v in views.values()), "fanout: each task ran exactly one attempt")
    check(all(jobs_for(t) == [] for t in ids), "fanout: sandbox Jobs deleted after the outcome was recorded")


def s_idempotency() -> None:
    key = f"e2e-idem-{uuid.uuid4().hex[:8]}"
    body = [task("idem")]
    a, b = post_run(body, key), post_run(body, key)
    check(a.status_code == 201 and b.status_code == 200, "idempotency: first 201, replay 200", (a.status_code, b.status_code))
    check(a.json()["id"] == b.json()["id"], "idempotency: replay returns the same run id")
    c = post_run([task("idem", sleep_s=3)], key)
    check(c.status_code == 422, "idempotency: same key with a different body -> 422", c.status_code)
    d = httpx.post(f"{API}/v1/runs", headers=HEADERS, json={"tasks": body}, timeout=10)
    check(d.status_code == 400, "idempotency: missing Idempotency-Key -> 400", d.status_code)
    tid = a.json()["tasks"][0]["id"]
    v = wait_tasks([tid], 300)[tid]
    check(v["state"] == "succeeded" and v.get("attempt") == 1, "idempotency: the one task ran once and succeeded",
          (v["state"], v.get("attempt"), v.get("reason")))
    check(len(jobs_for(tid)) <= 1, "idempotency: replays created no extra Job")


def s_cancel() -> None:
    r = post_run([task("cancel-me", mode="hang")])
    tid = r.json()["tasks"][0]["id"]
    wait_tasks([tid], 180, until=lambda t: t["state"] == "running")
    c = httpx.post(f"{API}/v1/tasks/{tid}/cancel", headers=HEADERS, timeout=10)
    check(c.status_code == 202, "cancel: running task -> 202", c.status_code)
    v = wait_tasks([tid], 90)[tid]
    check(v["state"] == "cancelled", "cancel: task ends cancelled", v["state"])
    time.sleep(4)
    check(jobs_for(tid) == [], "cancel: sandbox Job deleted")
    again = httpx.post(f"{API}/v1/tasks/{tid}/cancel", headers=HEADERS, timeout=10)
    check(again.status_code == 200 and again.json()["state"] == "cancelled", "cancel: cancelling a terminal task is a no-op")


def s_timeout() -> None:
    r = post_run([task("slowpoke", mode="hang", timeout_s=40)])
    tid = r.json()["tasks"][0]["id"]
    v = wait_tasks([tid], 240)[tid]
    check(v["state"] == "timed_out", "timeout: hanging task with timeout_s=40 ends timed_out", (v["state"], v.get("reason")))


def s_failures() -> None:
    r = post_run([task("agent-fails", mode="fail"), task("infra-flaky", mode="infra")])
    ids = {t["key"]: t["id"] for t in r.json()["tasks"]}
    views = wait_tasks(list(ids.values()), 300)
    fail, infra = views[ids["agent-fails"]], views[ids["infra-flaky"]]
    check(fail["state"] == "failed" and fail.get("attempt") == 1, "failures: agent failure is terminal, not retried",
          (fail["state"], fail.get("attempt")))
    check(infra["state"] == "failed" and infra.get("attempt") == 2, "failures: infra failure retried once, then failed",
          (infra["state"], infra.get("attempt")))


def s_crash() -> None:
    """Kill the reconciler mid-run; every task still converges, with no duplicate attempts."""
    r = post_run([task(f"crash-{i}", sleep_s=15) for i in range(3)])
    ids = [t["id"] for t in r.json()["tasks"]]
    wait_tasks(ids, 120, until=lambda t: t["state"] in {"running", "publishing", *TERMINAL})
    kubectl("-n", "aidlc-system", "delete", "pod", "-l", "app=dispatch-reconciler", "--wait=false")
    views = wait_tasks(ids, 300)
    check(all(v["state"] == "succeeded" for v in views.values()), "crash: all tasks succeeded across a reconciler restart",
          {v["key"]: v["state"] for v in views.values()})
    check(all(v.get("attempt") == 1 for v in views.values()), "crash: no task needed a second attempt")


def s_sse() -> None:
    r = post_run([task("streamed", sleep_s=4)])
    run = r.json()
    seen: list[tuple[str, dict]] = []
    with httpx.stream("GET", f"{API}/v1/runs/{run['id']}/events", headers=HEADERS, timeout=httpx.Timeout(10, read=240)) as s:
        event = None
        for line in s.iter_lines():
            if line.startswith("event:"):
                event = line[6:].strip()
            elif line.startswith("data:") and event:
                data = json.loads(line[5:])
                seen.append((event, data))
                if event == "state" and data.get("state") in TERMINAL:
                    break
    states = [d["state"] for e, d in seen if e == "state"]
    check(bool(states) and states[0] == "queued", "sse: first event is a state snapshot", states[:1])
    check(states[-1:] == ["succeeded"], "sse: stream ends with succeeded", states)
    check(any(e != "state" for e, _ in seen), "sse: runner progress events streamed", sorted({e for e, _ in seen}))


def s_claude_gate() -> None:
    body = task("needs-claude")
    body["agent"] = {"kind": "claude_code"}
    r = post_run([body])
    healthz = kubectl("-n", "aidlc-system", "get", "secret", "anthropic", "--ignore-not-found", "-o", "name")
    if healthz:
        check(r.status_code == 201, "claude gate: key installed, claude_code accepted", r.status_code)
    else:
        check(r.status_code == 422, "claude gate: no key installed, claude_code -> 422", r.status_code)


def s_gateway_idle() -> None:
    deadline = time.time() + 240
    while time.time() < deadline and gateway_replicas() != 0:
        time.sleep(5)
    check(gateway_replicas() == 0, "keda: llm-gateway scaled back to 0 when no attempts are live")


SCENARIOS = {
    "fanout": s_fanout, "idempotency": s_idempotency, "cancel": s_cancel, "timeout": s_timeout,
    "failures": s_failures, "crash": s_crash, "sse": s_sse, "claude_gate": s_claude_gate, "gateway_idle": s_gateway_idle,
}

if __name__ == "__main__":
    for name in sys.argv[1:] or SCENARIOS:
        print(f"--- {name}")
        try:
            SCENARIOS[name]()
        except Exception as exc:  # a crashed scenario is a failure, keep running the others
            check(False, f"{name}: scenario raised", repr(exc))
    print(f"\n{len(failures)} failed" if failures else "\nall checks passed")
    sys.exit(1 if failures else 0)
