"""The provider seam. Three verbs a managed sandbox provider can also implement.

Everything k8s-specific (Job, pod securityContext, NetworkPolicy labels, termination-message parsing,
foreground deletion) is inside JobBackend. Nothing above this file imports kubernetes types.
Swapping to agent-sandbox SandboxClaim, E2B or AgentCore means writing another class with these methods;
the planner, the reconciler, the CRD and the HTTP API do not change.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from typing import AsyncIterator, Protocol

from .contracts import ResultEnvelope, TaskInput
from .profiles import Profile


@dataclass(frozen=True)
class SandboxKey:
    task_uid: str   # CR uid. Identity; survives name reuse.
    task_id: str
    tenant: str


@dataclass(frozen=True)
class SandboxSpec:
    key: SandboxKey
    profile: Profile
    input: TaskInput            # rendered by the reconciler, token already minted
    hard_deadline_seconds: int  # backstop the backend enforces itself: startup + timeout + grace


class SandboxState(StrEnum):
    PENDING = "pending"   # object exists; not running yet (scheduling, pulling, quota)
    RUNNING = "running"
    EXITED = "exited"     # finished; look at exit_code / result
    # ABSENT is represented by the key missing from observe_all()


@dataclass(frozen=True)
class SandboxObservation:
    key: SandboxKey
    ref: str                          # backend-opaque handle, stored in status.sandbox_ref
    state: SandboxState
    started_at: datetime | None       # first time the main process ran
    exit_code: int | None
    result: ResultEnvelope | None     # parsed from the backend's result channel; None if absent/unparseable
    hit_backstop: bool                # backend-enforced hard deadline fired
    infra_retries_exhausted: bool
    attempts: int                     # incarnations seen
    detail: str | None = None         # e.g. "ImagePullBackOff", for status.message


@dataclass(frozen=True)
class Capabilities:
    max_runtime_seconds: int | None   # clamps Limits.timeout_seconds at the API (AgentCore 8h, Copilot 59m...)


class SandboxBackend(Protocol):
    """Reconciler-side. Needs create/delete rights; the API process never gets one of these."""

    capabilities: Capabilities

    async def ensure(self, spec: SandboxSpec) -> None:
        """Create the sandbox if it does not exist. MUST be idempotent: AlreadyExists is success.
        K8s: create input Secret (ownerRef -> AgentTask), then Job named task_id."""

    async def observe_all(self) -> dict[str, SandboxObservation]:
        """One list per tick, keyed by task_uid. Absent key == no sandbox. Never N+1 per task."""

    async def destroy(self, key: SandboxKey) -> None:
        """Idempotent; NotFound is success. K8s: delete Job with propagationPolicy=Foreground."""


class LogReader(Protocol):
    """API-side, read-only. Split from SandboxBackend so the API's credentials cannot create sandboxes."""

    def follow(self, key: SandboxKey, follow: bool) -> AsyncIterator[str]:
        """NDJSON runner events + agent output. Raises LogsGone when the sandbox object has been GC'd."""


class LogsGone(Exception): ...


# --------------------------------------------------------------------------- k8s implementation


def render_job(spec: SandboxSpec) -> dict:
    """PURE: SandboxSpec -> Job manifest dict. Golden-file tested; see k8s/example-rendered-job.yaml.

    Invariants it always emits (callers cannot opt out; there is no parameter for them):
      restartPolicy Never; automountServiceAccountToken false; serviceAccountName sandbox-noop
      pod securityContext: runAsNonRoot, runAsUser 10001, seccompProfile RuntimeDefault, fsGroup 10001
      container: allowPrivilegeEscalation false, capabilities drop ALL, readOnlyRootFilesystem true
      volumes: emptyDir /workspace /tmp /home/agent; Secret <task_id>-input at /input (readOnly)
      terminationMessagePath /dev/termination-log, policy File
      labels: aidlc.io/managed, aidlc.io/role=sandbox, aidlc.io/task-uid, aidlc.io/egress=<tier>
      runtimeClassName iff profile.runtime_class; nodeSelector sandbox.aidlc.io/pool=agents
      activeDeadlineSeconds = hard_deadline_seconds; backoffLimit = profile.infra_retries
      ttlSecondsAfterFinished 3600
      podFailurePolicy: FailJob on runner exit {64,65}; Ignore on DisruptionTarget
    """
    raise NotImplementedError


def parse_observation(job: dict | None, pods: list[dict]) -> SandboxObservation | None:
    """PURE: Job + its pods -> observation. Result comes from the LAST terminated pod's termination message.
    Job Complete with no parseable message -> state=EXITED, result=None (planner maps to NO_RESULT)."""
    raise NotImplementedError


class JobBackend:
    capabilities = Capabilities(max_runtime_seconds=None)

    def __init__(self, client: object, namespace_for: "callable[[str], str]") -> None:
        raise NotImplementedError

    async def ensure(self, spec: SandboxSpec) -> None:
        raise NotImplementedError  # TODO: create Secret (409 ok) -> create Job (409 ok); 403 quota -> raise Retryable

    async def observe_all(self) -> dict[str, SandboxObservation]:
        raise NotImplementedError  # TODO: list jobs+pods (all ns, label aidlc.io/managed) -> group by task-uid -> parse_observation

    async def destroy(self, key: SandboxKey) -> None:
        raise NotImplementedError  # TODO: DELETE job (Foreground), 404 ok


class K8sLogReader:
    def follow(self, key: SandboxKey, follow: bool) -> AsyncIterator[str]:
        raise NotImplementedError  # TODO: pod by label task-uid -> GET pods/log?follow -> yield lines; none -> LogsGone


# Seam sketches (not built in the PoC) -----------------------------------------------------------


class SandboxClaimBackend:
    """agent-sandbox: ensure = SandboxClaim(name=task_id, template=profile.name); observe = Sandbox conditions;
    result channel = same termination message (pod still exists) or sidecar-free file read via the SDK."""


class E2BBackend:
    """ensure = Sandbox.create(template, envs, metadata={task_uid}) + start `agent-runner` in background;
    observe_all = list(metadata filter) + commands.list; result = files.read('/output/result.json');
    destroy = kill. max_runtime_seconds comes from the plan tier."""
