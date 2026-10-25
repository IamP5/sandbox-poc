"""The provider seam: everything about *where* sandboxes run hides behind `SandboxBackend`.

The ledger and HTTP layer never import Redis, KEDA, or a Kubernetes client. A managed provider
(E2B, AgentCore, Northflank BYOC) implements these four methods and reuses the same runner image
and the same /internal/v1 runner contract.

                 KedaJobBackend (PoC, pull)              E2BBackend (later, push)
ensure_started   ensure a live ticket on the profile     create sandbox for (task, attempt) if
                 stream; KEDA turns lag into Jobs        absent, env TASK_HINT + launch token
admit            TokenReview projected SA token ->       verify HMAC launch token ->
                 pod -> Job -> profile; offers = pop     offers = the one hinted task
                 tickets from that profile's stream
terminate        delete Job (Background propagation)     kill sandbox
observe          watch Jobs by ScaledJob label + relist  poll sandbox list
"""

from __future__ import annotations

from collections.abc import AsyncIterator, Sequence
from dataclasses import dataclass
from typing import Protocol

from .domain import ProfileName, TaskId, WorkloadRef
from .lifecycle import ExitReason


@dataclass(frozen=True)
class LaunchRequest:
    task_id: TaskId
    attempt: int
    profile: ProfileName


class Unauthenticated(Exception):
    """Claim credential did not resolve to a workload this backend launched -> HTTP 401."""


class Offer(Protocol):
    """One candidate (task, attempt) for a claimant. The dispatcher tries to claim it in the
    ledger, then settles it whether or not the claim won."""

    task_id: TaskId
    attempt: int

    async def settle(self) -> None:
        """KEDA: XACK the ticket and drop it from the index. Idempotent."""
        ...


class Claimant(Protocol):
    """A verified workload asking for work. Built only by `SandboxBackend.admit`."""

    workload: WorkloadRef
    profile: ProfileName

    def offers(self) -> AsyncIterator[Offer]:
        """Yields candidates until exhausted or a bounded number of pops (dead tickets are skipped
        server-side so a cancelled-while-queued task does not burn a pod)."""
        ...


@dataclass(frozen=True)
class WorkloadExit:
    workload_name: str
    reason: ExitReason


@dataclass(frozen=True)
class WorkloadsLive:
    """Periodic full listing; lets the reconciler terminate anything the ledger does not own."""

    names: frozenset[str]
    unclaimed_grace_names: frozenset[str]  # live < 2 min and never claimed: leave alone


Observation = WorkloadExit | WorkloadsLive


class SandboxBackend(Protocol):
    async def ensure_started(self, requests: Sequence[LaunchRequest]) -> None:
        """Idempotent. Called eagerly after enqueue and by the reconciler with *every* queued
        task, so a lost ticket (Redis restart, crash mid-claim) is re-created within one sweep."""
        ...

    async def admit(self, credential: str, hint: TaskId | None) -> Claimant:
        """Authenticate the calling sandbox and bind it to a workload + profile. Raises
        Unauthenticated. Derives the profile from authoritative backend metadata, never from
        anything the pod says about itself."""
        ...

    async def terminate(self, workload_name: str) -> None:
        """Idempotent; not-found is success. Takes the name only, so the reconciler can also
        terminate live workloads the ledger has no attempt for."""
        ...

    def observe(self) -> AsyncIterator[Observation]:
        """Infinite stream of exits plus periodic WorkloadsLive snapshots."""
        ...
