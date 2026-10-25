"""dispatch-reconciler: the only writer of attempts, task.phase and the sandbox namespace.

Each tick: one backend list (`observe_all`), one load of every non-terminal task (plus terminal tasks
that still have sandboxes), then `decide` and apply per task. Ticks run every TICK_SECONDS, at once on
NOTIFY task_changed, and back to back while the previous tick made progress.

Correctness does not depend on running one replica: every write is set-once, guarded, or keyed by
the deterministic attempt name.
"""
from __future__ import annotations

import asyncio
import logging
import os
import time
from datetime import UTC, datetime

from aidlc.contracts import RunnerInput
from aidlc.dispatch.backend import AttemptSpec, SandboxBackend
from aidlc.dispatch.domain import (
    Action,
    AttemptRef,
    DeleteSandbox,
    EnsureSandbox,
    Finalize,
    InsertAttempt,
    Observation,
    Publish,
    RecordPhase,
    SetTaskPhase,
    TaskPhase,
    TaskSnapshot,
    Terminate,
    decide,
    hard_deadline_s,
    soft_deadline_s,
)
from aidlc.dispatch.publisher import Publisher, PublishError
from aidlc.dispatch.store import LoadedTask, ReconcilerStore, create_pool, listen_forever
from aidlc.grant import AttemptGrant, sign

log = logging.getLogger(__name__)
GRANT_SLACK_S = 600


def attempt_spec(loaded: LoadedTask, ref: AttemptRef, signing_key: bytes, now: float) -> AttemptSpec:
    task = loaded.task
    spec = task.spec
    expires = int(now) + spec.limits.queue_timeout_s + spec.limits.timeout_s + GRANT_SLACK_S
    grant = AttemptGrant(
        task_id=ref.task_id, attempt_no=ref.attempt_no, tenant=task.tenant, max_budget_usd=spec.agent.max_budget_usd, exp=expires
    )
    return AttemptSpec(
        ref=ref,
        run_id=task.run_id,
        tenant=task.tenant,
        queue=loaded.queue,
        runner_input=RunnerInput(
            task_id=ref.task_id,
            attempt_no=ref.attempt_no,
            repo=spec.repo,
            instruction=spec.instruction,
            context=spec.context,
            verify_commands=spec.verify_commands,
            agent=spec.agent,
            soft_deadline_s=soft_deadline_s(spec),
        ),
        grant=sign(grant, signing_key),
        hard_deadline_s=hard_deadline_s(spec),
    )


class Reconciler:
    def __init__(
        self,
        store: ReconcilerStore,
        backend: SandboxBackend,
        publisher: Publisher,
        signing_key: bytes,
        concurrency: int = 8,
    ) -> None:
        self.store = store
        self.backend = backend
        self.publisher = publisher
        self.signing_key = signing_key
        self.limit = asyncio.Semaphore(concurrency)

    async def tick(self, now: datetime | None = None) -> bool:
        """One pass over every task. True when some task moved, so the caller should tick again soon."""
        now = now or datetime.now(UTC)
        observations = await self.backend.observe_all()
        with_sandboxes = {AttemptRef.parse(name).task_id for name in observations}
        loaded = await self.store.load(with_sandboxes)
        moved = await asyncio.gather(*(self._reconcile(task, observations, now) for task in loaded))
        return any(moved)

    async def _reconcile(self, loaded: LoadedTask, observations: dict[str, Observation], now: datetime) -> bool:
        latest = loaded.attempts[-1] if loaded.attempts else None
        snapshot = TaskSnapshot(
            task=loaded.task,
            attempts=loaded.attempts,
            live=observations.get(latest.ref.name) if latest else None,
            report=loaded.report,
        )
        actions = decide(snapshot, now)
        async with self.limit:
            for action in actions:
                try:
                    await self._apply(loaded, action)
                except Exception:
                    log.exception("task %s: %s failed; retrying next tick", loaded.task.task_id, action)
                    return False
        # A repeated Terminate waits on the sandbox to stop; it is not progress worth an immediate re-tick.
        return any(not isinstance(a, Terminate) for a in actions)

    async def _apply(self, loaded: LoadedTask, action: Action) -> None:
        task_id = loaded.task.task_id
        match action:
            case InsertAttempt(ref):
                await self.store.insert_attempt(ref)
            case EnsureSandbox(ref):
                await self.backend.ensure(attempt_spec(loaded, ref, self.signing_key, time.time()))
            case Terminate(ref, reason):
                await self.store.set_terminate_reason(ref, reason)
                await self.backend.terminate(ref)
            case RecordPhase(ref, phase):
                await self.store.record_phase(ref, phase)
            case Finalize(ref, outcome):
                await self.store.finalize(ref, outcome)
            case DeleteSandbox(ref):
                await self.backend.delete(ref)
            case Publish(ref):
                await self._publish(loaded, ref)
            case SetTaskPhase(phase, reason):
                if await self.store.set_task_phase(task_id, phase, reason):
                    log.info("task %s -> %s %s", task_id, phase.value, reason)

    async def _publish(self, loaded: LoadedTask, ref: AttemptRef) -> None:
        task = loaded.task
        try:
            sha = await self.publisher.publish(task.task_id, task.spec.key, ref.attempt_no, task.spec.repo, loaded.report)
        except PublishError as exc:
            # The only lifecycle rule outside decide(): a report that cannot become a commit will not
            # become one on retry, and no attempt-row column records it.
            log.warning("task %s: publish failed permanently: %s", task.task_id, exc)
            await self.store.set_task_phase(task.task_id, TaskPhase.FAILED, f"publish_failed: {exc}"[:2000])
            return
        await self.store.set_published(ref, sha)

    async def run(self, wake: asyncio.Event, tick_seconds: float) -> None:
        while True:
            wake.clear()
            try:
                moved = await self.tick()
            except Exception:
                log.exception("tick failed")
                moved = False
            if moved:
                continue
            try:
                await asyncio.wait_for(wake.wait(), tick_seconds)
            except TimeoutError:
                pass


async def main() -> None:
    from aidlc.dispatch.k8s_backend import K8sConfig, K8sJobBackend

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    env = os.environ
    dsn = env["DATABASE_URL"]
    with open(env["GRANT_SIGNING_KEY_FILE"], "rb") as fh:
        signing_key = fh.read()
    pool = await create_pool(dsn, min_size=1, max_size=10)
    reconciler = Reconciler(
        ReconcilerStore(pool),
        K8sJobBackend.from_cluster(K8sConfig.from_env()),
        Publisher(env["GIT_URL"], env["GIT_PUSH_TOKEN"]),
        signing_key,
    )
    wake = asyncio.Event()
    listener = asyncio.create_task(listen_forever(dsn, ["task_changed"], lambda _ch, _p: wake.set(), wake.set))
    try:
        await reconciler.run(wake, float(env.get("TICK_SECONDS", "2")))
    finally:
        listener.cancel()
        await pool.close()


if __name__ == "__main__":
    asyncio.run(main())
