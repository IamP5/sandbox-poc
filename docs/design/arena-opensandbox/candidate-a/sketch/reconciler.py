"""dispatch-reconciler (candidate A): still the only writer of attempts, turn_runs, task.phase and the sandbox
provider. Shape unchanged from src/aidlc/dispatch/reconciler.py: one backend list per tick, one load,
`admit` across tasks, then `decide` and apply per task. Only `_apply` grows.
"""
from __future__ import annotations

import time
from datetime import datetime

from aidlc.contracts import AGENTS, GRANT_ENV, AttemptGrant, Credential
from aidlc.dispatch.backend import BackendUnavailable, PoolExhausted, RunnerLaunch, SandboxBackend, SandboxSpec
from aidlc.dispatch.domain import (
    Action, AssignTurn, AttemptRef, DeleteSandbox, EnsureSandbox, Finalize, InsertAttempt, InterruptTurn,
    ProbeRunner, Publish, RecordPhase, RequestClose, SetTaskPhase, StartRunner, TaskSnapshot, Terminate, admit, decide,
)

GRANT_SLACK_S = 600


class Reconciler:
    async def tick(self, now: datetime | None = None) -> bool:
        """
        try: observations = await backend.observe_all()
        except BackendUnavailable: log; return False      # never decide on a view we could not read
        by_task = group observations by obs.ref.task_id
        loaded = await store.load(also_task_ids=by_task.keys())   # + turns, turn_runs+reports, final report, lease
        admitted = admit(candidates(loaded), live_counts(loaded), tenant quotas)
        snapshots = [TaskSnapshot(..., sandboxes=by_task[t], admitted=t in admitted) for t in loaded]
        gather(_reconcile(snap) for snap in snapshots)    # decide + apply in order, stop at first failure
        """
        raise NotImplementedError

    async def _apply(self, snap: TaskSnapshot, action: Action) -> None:
        """
        match action:
          InsertAttempt(ref, start_sha)  -> store.insert_attempt(ref, start_sha)            ON CONFLICT DO NOTHING
          EnsureSandbox(ref)             -> try: sid = await backend.ensure(sandbox_spec(snap, ref))
                                            except PoolExhausted: return                     # stays queued
                                            await store.bind(ref, sid)  # UPDATE ... SET sandbox_id=$sid, bound_at=now()
                                                                        # WHERE sandbox_id IS NULL. Losing is fine:
                                                                        # sid becomes a stray and is reaped next tick.
                                            FAULT POINT "after_create" (e2e): exit before bind
          RecordPhase(ref, phase)        -> store.record_phase
          StartRunner(ref)               -> grant = sign(AttemptGrant(..., sandbox_id=bound id, agent=kind,
                                                       vendor_key=profile.credential is VENDOR_KEY and tenant opted in,
                                                       exp=task deadline + GRANT_SLACK_S))
                                            cmd = await backend.start_runner(bound id, runner_launch(snap, grant))
                                            await store.record_runner(ref, cmd)              # set once
                                            FAULT POINT "after_start_runner": exit before record (flock makes the re-start a no-op)
          ProbeRunner(ref)               -> st = await backend.runner_status(bound id, cmd)
                                            if not st.running: store.record_runner_exit(ref, st.exit_code or -1)
          AssignTurn(ref, n)             -> store.assign_turn(ref, n); NOTIFY attempt_inbox  ON CONFLICT DO NOTHING
          InterruptTurn(ref, n)          -> store.mark_interrupt(ref, n); NOTIFY attempt_inbox   set once
          RequestClose(ref, why)         -> store.set_close_reason(ref, why); NOTIFY attempt_inbox set once
          Terminate(ref, why)            -> store.set_terminate_reason(ref, why); backend.delete(bound id)
          Finalize(ref, outcome)         -> store.finalize
          Publish(attempt, turn, parent) -> sha = publisher.publish_checkpoint(task, report, parent)
                                            store.set_published(...)                          set once
                                            PublishError -> SetTaskPhase(FAILED, "publish_failed")  (as today)
          DeleteSandbox(sid)             -> backend.delete(sid)
          SetTaskPhase(phase, reason)    -> store.set_task_phase
        """
        raise NotImplementedError


def sandbox_spec(snap: TaskSnapshot, ref: AttemptRef) -> SandboxSpec:
    """pool = AGENTS[spec.agent.kind].pool; expires_in_s = task deadline - now + CLOSE_GRACE + 60."""
    raise NotImplementedError


def runner_launch(snap: TaskSnapshot, grant: str) -> RunnerLaunch:
    """env = {GRANT_ENV: grant, INGEST_URL, GATEWAY_URL, GIT_URL, HOME=/workspace/home, WORKSPACE=/workspace/repo}
    plus HTTPS_PROXY=http://egress-proxy.aidlc-system:3128 iff the profile's egress is VENDOR_PROXY.
    Never a provider key, never the OpenSandbox key."""
    raise NotImplementedError
