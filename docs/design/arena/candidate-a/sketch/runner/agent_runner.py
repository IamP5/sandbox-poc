"""agent-runner: the only program in the sandbox image that talks to the dispatch API.

Two subcommands, two containers of the same pod, same image (so the main container never pulls):

  agent-runner claim   (initContainer "claim")
      reads the projected SA token (mounted ONLY into this container), POST /internal/v1/claims
      with retry/backoff up to 120s, writes /run/task/grant.json (0400) or /run/task/no-work.
      Exits 0 either way. On API unreachable after 120s: exit 1 (Job fails, ticket stays
      undelivered, KEDA retries with a new pod).

  agent-runner run     (container "agent")
      no-work marker -> exit 0 immediately (idle exit).
      Otherwise: heartbeat task, clone, run adapter until deadline - 20s, make patch,
      PUT artifact, POST result, exit 0. SIGTERM (cancel / Job deadline / node drain) -> stop
      adapter, best-effort partial result, exit 143. Any 401 from the API -> stop, exit 0
      (the ledger has already moved on; nothing we send matters).

Output leaves the sandbox ONLY as an HTTP upload of a git patch plus a result document. The pod
holds no git write credential and pushes nothing. Branch push / PR is the API-side publisher's job.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Protocol

# The runner imports the shared contract module (same package, vendored into the image).
from dispatch.domain import ClaimGrant, RunnerEvent, RunnerResult, StubBehavior, TaskInput, Usage

TOKEN_PATH = Path("/var/run/secrets/dispatch/token")  # projected, audience dispatch.aidlc.io
GRANT_PATH = Path("/run/task/grant.json")  # emptyDir medium=Memory, shared claim -> agent
NO_WORK_PATH = Path("/run/task/no-work")
WORKSPACE = Path("/workspace")


def cmd_claim(dispatch_url: str) -> int:
    raise NotImplementedError


def cmd_run(dispatch_url: str) -> int:
    """TODO:
      grant = ClaimGrant.model_validate_json(GRANT_PATH.read_text())
      api = RunnerApi(dispatch_url, grant.lease)
      with EventSink(api) as sink:                       # batches, seq numbers, 15s heartbeat
        sink.emit(RUNNER_STARTED, {"pod": $POD_NAME, "attempt": grant.attempt})
        repo = clone(grant.spec.repo, WORKSPACE / "repo")  # git clone --depth 50; base_sha recorded
        sink.emit(REPO_CLONED, {"base_sha": ...})
        adapter = ADAPTERS[grant.spec.agent.kind]()
        outcome = adapter.run(grant.spec, repo, sink.emit, stop_at=grant.deadline_at - 20s)
        patch = make_patch(repo)                       # git add -A; git diff --binary <base_sha>
        sha = api.put_artifact("patch", patch) if patch else None
        api.post_result(RunnerResult(status=outcome.status, summary=outcome.summary,
                                     patch_sha256=sha, usage=outcome.usage, detail=outcome.detail))
    """
    raise NotImplementedError


@dataclass(frozen=True)
class AgentOutcome:
    status: str  # "succeeded" | "failed" | "capped" | "timed_out"
    summary: str
    usage: Usage
    detail: dict[str, object]


Emit = Callable[[str, dict[str, object]], None]


class AgentAdapter(Protocol):
    def run(self, spec: TaskInput, repo: Path, emit: Emit, stop_at: datetime) -> AgentOutcome:
        """Run the agent in `repo` until it finishes or `stop_at`. Normalize vendor events into
        runner events via `emit`. Never pushes, never touches credentials."""
        ...


class StubAdapter:
    """Deterministic, no network. Behavior from spec.agent.stub:
    SUCCEED: write AIDLC_STUB.md (instruction + key), emit 3 tool_use events, succeed.
    FAIL:    same edit, report failed with a fake test summary.
    SLOW:    sleep stub_sleep_s in 1s steps (heartbeats keep flowing), then SUCCEED.
    CRASH:   os._exit(137) after the first event (no result -> WorkloadExited(FAILED) -> retry).
    HANG:    stop the heartbeat thread and sleep forever (-> LeaseStale -> retry)."""

    def run(self, spec: TaskInput, repo: Path, emit: Emit, stop_at: datetime) -> AgentOutcome:
        raise NotImplementedError


class ClaudeAdapter:
    """Claude Agent SDK `query()` with:
      env: ANTHROPIC_BASE_URL=<grant.gateway_url>, ANTHROPIC_API_KEY=<lease>   (gateway swaps it)
      setting_sources=[]                 # ignore the repo's .claude/ hooks and .mcp.json
      permission_mode="dontAsk", allowed_tools=[Read, Edit, Write, Glob, Grep, Bash(<verify cmds>)]
      disallowed_tools=[Bash(git push *), Bash(curl *), WebFetch]
      max_turns=spec.limits.max_turns, max_budget_usd=spec.limits.max_budget_usd
      append system prompt: runner rules (stay in scope, run verify, do not push, write summary)
    Map ResultMessage subtype: success -> succeeded; error_max_turns / error_max_budget_usd -> capped."""

    def run(self, spec: TaskInput, repo: Path, emit: Emit, stop_at: datetime) -> AgentOutcome:
        raise NotImplementedError


ADAPTERS: dict[str, type[AgentAdapter]] = {"stub": StubAdapter, "claude": ClaudeAdapter}


class RunnerApi:
    """Lease-authenticated client for /internal/v1/attempt/*. Retries 5xx/conn errors with
    backoff (all endpoints are idempotent); raises LeaseRevoked on 401."""

    def __init__(self, base_url: str, lease: object) -> None:
        raise NotImplementedError

    def post_events(self, events: list[RunnerEvent]) -> int:
        raise NotImplementedError

    def put_artifact(self, kind: str, data: bytes) -> str:
        raise NotImplementedError

    def post_result(self, result: RunnerResult) -> None:
        raise NotImplementedError


class LeaseRevoked(Exception):
    pass
