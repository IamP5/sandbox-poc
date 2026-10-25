"""The runner's lock and state file, and the `status` command the reconciler's ProbeRunner runs."""
from __future__ import annotations

import fcntl
import json
import os
from pathlib import Path

DEFAULT_DIR = Path("/workspace/.aidlc-runner")


def take_lock(runner_dir: Path) -> int | None:
    """An fd holding an exclusive flock for the life of the process, or None if another runner has it."""
    runner_dir.mkdir(parents=True, exist_ok=True)
    fd = os.open(runner_dir / "lock", os.O_RDWR | os.O_CREAT, 0o600)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        os.close(fd)
        return None
    return fd


def write_state(runner_dir: Path, pid: int, exit_code: int | None) -> None:
    tmp = runner_dir / f"state.json.{pid}.tmp"
    tmp.write_text(json.dumps({"pid": pid, "exit_code": exit_code}))
    os.replace(tmp, runner_dir / "state.json")


def _alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    try:  # an unreaped zombie still answers kill(0)
        return Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()[0] != "Z"
    except (OSError, IndexError):
        return True


def runner_state(runner_dir: Path) -> dict:
    """RunnerState as JSON. A missing state file means the daemon never started here."""
    try:
        state = json.loads((runner_dir / "state.json").read_text())
    except (OSError, ValueError):
        return {"running": False, "exit_code": None}
    if state.get("exit_code") is not None:
        return {"running": False, "exit_code": state["exit_code"]}
    if _alive(int(state["pid"])):
        return {"running": True, "exit_code": None}
    return {"running": False, "exit_code": -1}
