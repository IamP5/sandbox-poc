"""dispatch-reconciler: the only writer of sandboxes, task.phase, published_sha, and the only caller of a backend's
write methods. `tick`, `run`, `_reconcile` and the NOTIFY loop are unchanged from today. What changes is the load
(turns, presence, admission, activity are joined in) and `_apply`, shown below.

Correctness does not depend on one replica. Every write is set-once, CAS-guarded, or keyed by the deterministic
sandbox name; the only multi-step external effect (provider create) is fenced in the database.
"""
from __future__ import annotations

import logging
import time
from datetime import UTC, datetime

from aidlc.agents import AGENTS, Credential
from aidlc.backend import Backends, SandboxSpec
from aidlc.domain import (
    Action, ClaimSandbox, DeleteSandbox, Finalize, InsertSandbox, Publish, ReapDuplicates, RecordPhase, SandboxRef,
    SetTaskPhase, StartRunner, Terminate, TaskPhase,
)
from aidlc.grant import AttemptGrant, sign

log = logging.getLogger(__name__)
GRANT_SLACK_S = 600


def sandbox_spec(loaded, ref: SandboxRef, deadline_at: datetime, signing_key: bytes, own_keys: dict[str, str], env: dict[str, str]) -> SandboxSpec:
    """Pure. Signs the grant (exp = deadline + GRANT_SLACK_S; max_budget_usd from the spec; subject = ref.name), picks
    the pool ('runner', or 'runner-kiro' for OWN_KEY agents), and builds runner_env per contracts.py. For an OWN_KEY
    agent it adds AIDLC_OWN_KEY (the tenant's key from `own_keys`, which only this process has) and AIDLC_EGRESS_PROXY."""
    profile = AGENTS[loaded.task.spec.agent.kind]
    assert profile.credential is not Credential.OWN_KEY or loaded.task.tenant in own_keys
    raise NotImplementedError


class Applier:
    """Applies one Action. Each branch is one store call plus at most one backend call, in an order where a crash
    between the two leaves a snapshot `decide` handles."""

    def __init__(self, store, backends: Backends, publisher, signing_key: bytes, own_keys: dict[str, str], env: dict[str, str]) -> None:
        self.store, self.backends, self.publisher = store, backends, publisher
        self.signing_key, self.own_keys, self.env = signing_key, own_keys, env

    async def apply(self, loaded, action: Action) -> None:
        backend = self.backends.of(loaded.latest_backend)
        match action:
            case InsertSandbox(ref, deadline_at):
                # INSERT ... ON CONFLICT DO NOTHING; backend name = tenant.backend. The unique `sandbox_one_live` index
                # makes a second live row for the task fail loudly instead of corrupting I1.
                await self.store.insert_sandbox(ref, loaded.tenant_backend, deadline_at)
            case ClaimSandbox(ref):
                await self._claim(loaded, ref, backend)
            case StartRunner(ref):
                await backend.start_runner(sandbox_spec(loaded, ref, loaded.latest_deadline, self.signing_key, self.own_keys, self.env))
                await self.store.set_started_runner(ref)  # set-once; a crash before it only repeats the idempotent start
            case Terminate(ref, reason):
                await self.store.set_terminate_reason(ref, reason)  # first: classification survives a crash here
                await backend.terminate(ref)
            case RecordPhase(ref, phase):
                await self.store.record_phase(ref, phase)
            case Finalize(ref, outcome):
                await self.store.finalize(ref, outcome)  # set-once
            case DeleteSandbox(ref):
                await backend.delete(ref)
            case ReapDuplicates(ref, keep):
                await backend.reap(ref, keep)
            case Publish(task_id, turn_no):
                await self._publish(loaded, turn_no)
            case SetTaskPhase(phase, reason):
                # CLOSING is refused in SQL while an unfinished turn exists; terminal phases are refused when any
                # succeeded turn is unpublished (I4 in the database, not only in decide).
                await self.store.set_task_phase(loaded.task.task_id, phase, reason)

    async def _claim(self, loaded, ref: SandboxRef, backend) -> None:
        """
        may_create = await self.store.try_fence(ref, CLAIM_SETTLE_S)
            # UPDATE sandbox SET claim_attempted_at = now()
            #  WHERE (task_id, gen) = ... AND provider_id IS NULL
            #    AND (claim_attempted_at IS NULL OR claim_attempted_at < now() - settle) RETURNING 1
            # Written BEFORE the provider call: a reconciler that dies mid-create leaves the fence behind, so no
            # replica creates a second sandbox for CLAIM_SETTLE_S, by which time the first is listable.
        result = await backend.claim(sandbox_spec(...), may_create)
        match result.status:
            'adopted' | 'created': await self.store.set_provider_id(ref, result.provider_id)
                                   # UPDATE ... SET provider_id = $id WHERE provider_id IS NULL; unique index on provider_id.
                                   # Two replicas adopting concurrently both pick the earliest-created, so they agree;
                                   # the loser's CAS is a no-op. A different id that loses is a duplicate: decide emits
                                   # ReapDuplicates on the next tick, relative to what the DB recorded.
            'busy':     await self.store.release_fence(ref)       # nothing was created; retry next tick
            'deferred': pass
        """
        raise NotImplementedError

    async def _publish(self, loaded, turn_no: int) -> None:
        """Existing Publisher with one rule change. Tree = report.base_sha + report.patch (cumulative). Parent = the
        previous published turn's commit, else base_sha. Same inputs give the same sha, so republishing is a no-op
        push. PublishError (patch does not apply) fails the task as 'publish_failed', as today."""
        raise NotImplementedError


async def sweep_unknown(observations, known_names: set[str], backends: Backends, now: datetime, grace_s: int = 300) -> None:
    """Provider objects with our managed-by label and a name no task row explains, older than `grace_s`: delete.
    Covers a restored database. Not a lifecycle rule, so it is not in `decide`."""
    raise NotImplementedError
