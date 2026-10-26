"""dispatch-reconciler: the only writer of attempts, turn.published_sha, task.phase and the sandbox provider.

Each tick: one backend list (`observe_all`), one load of every non-terminal task (plus terminal tasks
that still have sandboxes), `admit` across tenants, then `decide` and apply per task. Ticks run every
TICK_SECONDS, at once on NOTIFY task_changed, and back to back while the previous tick made progress.

Correctness does not depend on running one replica: every write is set-once, guarded, or keyed by the
attempt, and the sandbox bind is a compare-and-set.
"""
from __future__ import annotations

import asyncio
import base64
import hashlib
import hmac
import logging
import os
import time
from datetime import UTC, datetime

from aidlc.contracts import GRANT_ENV, LINK_KEY_ENV, Credential, EgressRule
from aidlc.dispatch.backend import BackendUnavailable, PoolBusy, SandboxBackend
from aidlc.dispatch.domain import (
    Action,
    AttemptRef,
    DeleteSandbox,
    EnsureSandbox,
    Finalize,
    InsertAttempt,
    ProbeRunner,
    Publish,
    RecordPhase,
    RequestClose,
    SandboxObservation,
    SetTaskPhase,
    StartRunner,
    TaskPhase,
    TaskSnapshot,
    Terminate,
    Waiting,
    admit,
    decide,
    grant_ttl_s,
    seat_of,
)
from aidlc.dispatch.publisher import Publisher, PublishError
from aidlc.dispatch.store import LoadedTask, ReconcilerStore, create_pool, link_key_sha256, listen_forever
from aidlc.egress_render import SANDBOX_HOME, runner_env
from aidlc.grant import AttemptGrant, sign

log = logging.getLogger(__name__)
SANDBOX_TTL_SLACK_S = 300  # the provider's own expiry, a backstop behind decide's deadlines


class RunnerEnv:
    """The env a runner daemon starts with. Its credentials are the grant, which the agent also holds as its API key,
    and the link key, which only the runner holds; the pool's proxy port and broker reach come from EGRESS, the same
    table its NetworkPolicy is rendered from."""

    def __init__(self, ingest_url: str, gateway_url: str, git_url: str) -> None:
        self.ingest_url, self.gateway_url, self.git_url = ingest_url, gateway_url, git_url

    def for_attempt(self, grant: str, link_key: str, rule: EgressRule) -> dict[str, str]:
        return {
            GRANT_ENV: grant,
            LINK_KEY_ENV: link_key,
            "INGEST_URL": self.ingest_url,
            "GATEWAY_URL": self.gateway_url,
            "GIT_URL": self.git_url,
            "HOME": SANDBOX_HOME,
            "WORKSPACE": "/workspace/repo",
            **runner_env(rule),
        }


def link_key(signing_key: bytes, ref: AttemptRef, sandbox_id: str) -> str:
    """The attempt's link key: 32 bytes only its runner holds, required on the link upgrade, so the agent, which
    holds the grant, cannot open or supersede the link. An HMAC under the grant signing key rather than random bytes:
    a repeated StartRunner (its start response lost) hands the same key to the runner that already holds the lock."""
    message = f"aidlc link key\0{ref.task_id}\0{ref.attempt_no}\0{sandbox_id}".encode()
    return base64.urlsafe_b64encode(hmac.new(signing_key, message, hashlib.sha256).digest()).decode().rstrip("=")


def snapshots(loaded: list[LoadedTask], observed: list[SandboxObservation]) -> list[TaskSnapshot]:
    """One snapshot per task, with `admitted` decided across all of them (tenant FIFO within quota, and
    within max_live_per_owner per seat)."""
    waiting, live, quota, seat_live = [], {}, {}, {}
    for t in loaded:
        quota[t.task.tenant] = t.tenant_quota
        latest = t.attempts[-1] if t.attempts else None
        if latest is None or latest.outcome is not None or t.task.phase.terminal:
            continue
        seat, sub = seat_of(t.task.tenant, t.task.spec), t.task.spec.agent.subscription
        if latest.sandbox_id is None:
            cap = sub.max_live_per_owner if sub is not None else 0
            waiting.append(Waiting(t.task.tenant, t.task.task_id, latest.created_at, seat, cap))
        else:
            live[t.task.tenant] = live.get(t.task.tenant, 0) + 1
            if seat is not None:
                seat_live[seat] = seat_live.get(seat, 0) + 1
    admitted = admit(waiting, live, quota, seat_live)
    by_task: dict[str, list[SandboxObservation]] = {}
    for o in observed:
        by_task.setdefault(o.ref.task_id, []).append(o)
    return [
        TaskSnapshot(
            task=t.task, attempts=t.attempts, turns=t.turns, turn_runs=t.turn_runs, final_report=t.final_report,
            sandboxes=tuple(by_task.get(t.task.task_id, ())), admitted=t.task.task_id in admitted,
            controller_until=t.controller_until, last_command_at=t.last_command_at,
            requests=t.requests,
        )
        for t in loaded
    ]


class Reconciler:
    def __init__(
        self,
        store: ReconcilerStore,
        backend: SandboxBackend,
        publisher: Publisher,
        signing_key: bytes,
        runner_env: RunnerEnv,
        concurrency: int = 8,
    ) -> None:
        self.store = store
        self.backend = backend
        self.publisher = publisher
        self.signing_key = signing_key
        self.runner_env = runner_env
        self.limit = asyncio.Semaphore(concurrency)

    async def tick(self, now: datetime | None = None) -> bool:
        """One pass over every task. True when some task moved, so the caller should tick again soon."""
        now = now or datetime.now(UTC)
        try:
            observed = await self.backend.observe_all()
        except BackendUnavailable as exc:
            log.warning("skipping tick: %s", exc)
            return False
        loaded = await self.store.load({o.ref.task_id for o in observed})
        by_id = {t.task.task_id: t for t in loaded}
        moved = await asyncio.gather(*(self._reconcile(by_id[s.task.task_id], s, now) for s in snapshots(loaded, observed)))
        return any(moved)

    async def _reconcile(self, loaded: LoadedTask, snapshot: TaskSnapshot, now: datetime) -> bool:
        actions = decide(snapshot, now)
        async with self.limit:
            for action in actions:
                try:
                    await self._apply(loaded, action)
                except PoolBusy as exc:
                    log.info("task %s: pool %s busy; staying queued", loaded.task.task_id, exc)
                    return False
                except Exception:
                    log.exception("task %s: %s failed; retrying next tick", loaded.task.task_id, action)
                    return False
        # Waiting on a sandbox to stop or a runner to answer is not progress worth an immediate re-tick.
        return any(not isinstance(a, Terminate | ProbeRunner) for a in actions)

    async def _apply(self, loaded: LoadedTask, action: Action) -> None:
        task = loaded.task
        match action:
            case InsertAttempt(ref, start_sha):
                await self.store.insert_attempt(ref, start_sha)
            case EnsureSandbox(ref):
                ttl = task.spec.limits.session_timeout_s + SANDBOX_TTL_SLACK_S
                sandbox_id = await self.backend.ensure(ref, task.spec.agent.route.pool, ttl)
                if not await self.store.bind(ref, sandbox_id):
                    log.info("task %s: %s already bound elsewhere; %s will be reaped", task.task_id, ref.name, sandbox_id)
            case RecordPhase(ref, phase):
                await self.store.record_phase(ref, phase)
            case StartRunner(ref):
                await self._start_runner(loaded, ref)
            case ProbeRunner(ref):
                sandbox_id = await self.store.bound_sandbox(ref)
                state = await self.backend.runner_state(sandbox_id)
                if not state.running:
                    await self.store.set_runner_exit(ref, state.exit_code if state.exit_code is not None else -1)
            case RequestClose(ref, reason):
                await self.store.request_close(ref, reason)
            case Terminate(ref, reason):
                await self.store.set_terminate_reason(ref, reason)
                if sandbox_id := await self.store.bound_sandbox(ref):
                    await self.backend.delete(sandbox_id)
            case Finalize(ref, outcome):
                await self.store.finalize(ref, outcome)
            case Publish():
                await self._publish(loaded, action)
            case DeleteSandbox(sandbox_id):
                await self.backend.delete(sandbox_id)
            case SetTaskPhase(phase, reason):
                if await self.store.set_task_phase(task.task_id, phase, reason):
                    log.info("task %s -> %s %s", task.task_id, phase.value, reason)

    async def _start_runner(self, loaded: LoadedTask, ref: AttemptRef) -> None:
        """The grant and the link key are minted here, after the bind, for the bound sandbox: a duplicate never gets
        them. The key's hash is stored before the runner starts, so the runner's first upgrade finds it."""
        task = loaded.task
        sandbox_id = await self.store.bound_sandbox(ref)
        assert sandbox_id is not None, "StartRunner before the bind"
        spec = task.spec
        route = spec.agent.route
        grant = AttemptGrant(
            task_id=ref.task_id, attempt_no=ref.attempt_no, sandbox_id=sandbox_id, tenant=task.tenant,
            owner=spec.owner, agent=spec.agent.kind, auth=spec.agent.auth, purpose=spec.purpose,
            storage=sub.storage if (sub := spec.agent.subscription) else None,
            vendor_key=route.credential is Credential.VENDOR_KEY, max_budget_usd=spec.agent.max_budget_usd,
            exp=int(time.time()) + grant_ttl_s(spec),
        )
        key = link_key(self.signing_key, ref, sandbox_id)
        await self.store.set_link_key(ref, link_key_sha256(key))
        env = self.runner_env.for_attempt(sign(grant, self.signing_key), key, route.rule)
        await self.backend.start_runner(sandbox_id, env)
        await self.store.set_runner_started(ref)

    async def _publish(self, loaded: LoadedTask, action: Publish) -> None:
        task = loaded.task
        if action.turn_no is None:
            report, summary, label = loaded.final_report, "Final snapshot of the session.", "final"
        else:
            run = next(r for r in loaded.turn_runs if r.turn_no == action.turn_no and r.report and r.report.status != "infra")
            report, summary, label = run.report, run.report.summary, f"turn {action.turn_no}"
        try:
            sha = await self.publisher.publish(task.task_id, task.spec.key, label, task.spec.repo, report, summary, action.parent_sha)
        except PublishError as exc:
            # The only lifecycle rule outside decide(): a checkpoint that cannot become a commit will not
            # become one on retry, and no column records it.
            log.warning("task %s: publish failed permanently: %s", task.task_id, exc)
            await self.store.set_task_phase(task.task_id, TaskPhase.FAILED, f"publish_failed: {exc}"[:2000])
            return
        if action.turn_no is None:
            await self.store.set_final_published(AttemptRef(task.task_id, action.attempt_no), sha)
        else:
            await self.store.set_turn_published(task.task_id, action.turn_no, sha)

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
    from aidlc.dispatch.opensandbox_backend import OpenSandboxBackend, OpenSandboxConfig

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    env = os.environ
    dsn = env["DATABASE_URL"]
    with open(env["GRANT_SIGNING_KEY_FILE"], "rb") as fh:
        signing_key = fh.read()
    pool = await create_pool(dsn, min_size=1, max_size=10)
    reconciler = Reconciler(
        ReconcilerStore(pool),
        OpenSandboxBackend(OpenSandboxConfig.from_env()),
        Publisher(env["GIT_URL"], env["GIT_PUSH_TOKEN"]),
        signing_key,
        RunnerEnv(env["INGEST_URL"], env["GATEWAY_URL"], env["GIT_URL"]),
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
