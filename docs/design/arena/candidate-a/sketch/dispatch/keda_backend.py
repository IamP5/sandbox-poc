"""KEDA ScaledJob backend: Redis Streams tickets in, KEDA-created Jobs out.

Data owned here (and nowhere else):
  Redis  stream  tickets:<profile>           entries {task_id, attempt}; group "claimers"
  Redis  hash    tickets:<profile>:index     field "<task_id>:<attempt>" -> entry id
  k8s    Jobs    created by KEDA from ScaledJob agent-<profile>; we only delete them

Why Redis Streams (not a list, not JetStream):
  - KEDA's redis-streams scaler in `lagCount` mode counts entries *not yet delivered* to the
    group. That is exactly "tasks waiting for a pod", and it scales to zero.
  - Entries are addressable by id, so "does task X still have a live ticket?" is a point lookup
    (index hash + XPENDING range), which is what makes ticket repair O(queued), not a scan.
  - The PEL covers the one crash window that matters (popped, not yet claimed in the ledger).
  - Redis is one small Deployment on kind and needs no durability: the ledger can rebuild every
    ticket (see ensure_started). JetStream's msg-id dedup and redelivery duplicate what the
    ledger already owns, and its KEDA scaler is community-maintained and reads the monitoring port.

Sharp edges (verified in PoC unit U2/U3):
  - Never XDEL. Deleting an undelivered entry makes the group's `lag` NULL until consumers pass it.
    Dead tickets are skipped at claim time instead.
  - Trim only below min(oldest PEL id, last-delivered-id) with XTRIM MINID, so lag stays valid.
  - Redis 7+ required for lag.
"""

from __future__ import annotations

from collections.abc import AsyncIterator, Sequence
from dataclasses import dataclass
from datetime import timedelta

from .backend import Claimant, LaunchRequest, Observation, Offer, SandboxBackend, Unauthenticated
from .domain import Profile, ProfileName, TaskId, WorkloadRef


@dataclass(frozen=True)
class KedaSettings:
    namespace: str = "aidlc-sandboxes"
    scaledjob_prefix: str = "agent-"  # ScaledJob name = prefix + profile name
    stream_prefix: str = "tickets:"
    group: str = "claimers"
    token_audience: str = "dispatch.aidlc.io"
    runner_service_account: str = "sandbox-runner"
    max_pops_per_claim: int = 10  # bound on dead tickets skipped by one claim
    pel_stale_after: timedelta = timedelta(seconds=30)  # popped but never settled -> re-ticket
    relist_every: timedelta = timedelta(seconds=30)


class KedaJobBackend(SandboxBackend):
    def __init__(
        self,
        redis: object,  # redis.asyncio.Redis
        kube: object,  # lightkube AsyncClient (typed models, async watch)
        profiles: dict[ProfileName, Profile],
        settings: KedaSettings = KedaSettings(),
    ) -> None:
        self._redis = redis
        self._kube = kube
        self._profiles = profiles
        self._s = settings

    async def bootstrap(self) -> None:
        """On API start: XGROUP CREATE tickets:<p> claimers $ MKSTREAM for every profile
        (BUSYGROUP is fine). KEDA's scaler errors if the group does not exist."""
        raise NotImplementedError

    async def ensure_started(self, requests: Sequence[LaunchRequest]) -> None:
        """For each request, make sure exactly one *live* ticket exists.

        TODO per profile:
          last_delivered = XINFO GROUPS tickets:<p> -> claimers.last-delivered-id
          for r in requests:
            id = HGET tickets:<p>:index "<task>:<attempt>"
            live = id and (id > last_delivered                       # waiting for a pod
                           or XPENDING idle(id) < pel_stale_after)   # being claimed right now
            if not live:
              if id: XACK tickets:<p> claimers id                    # release the stuck PEL entry
              new = XADD tickets:<p> * task_id <task> attempt <attempt>
              HSET tickets:<p>:index "<task>:<attempt>" new
          When called by the sweeper with the *full* queued set, also:
            HDEL index fields whose (task, attempt) is not in the set (task left the queue)
            XTRIM tickets:<p> MINID min(oldest PEL id, last_delivered)
            XGROUP DELCONSUMER for consumers with zero pending (one consumer per pod uid)

        Duplicate tickets (crash between XADD and HSET, or two sweepers) are harmless: the
        losing claim gets a `None` from decide() and the pod takes the next ticket or exits.
        """
        raise NotImplementedError

    async def admit(self, credential: str, hint: TaskId | None) -> Claimant:
        """credential = projected SA token (audience dispatch.aidlc.io, 10 min) read by the
        claim init container.

        TODO:
          if hint is not None: raise Unauthenticated   # KEDA pods never get hints
          tr = TokenReview(spec.token=credential, spec.audiences=[token_audience])
          require tr.status.authenticated
          require tr.status.user.username == f"system:serviceaccount:{ns}:{runner_service_account}"
          pod_name = tr.status.user.extra["authentication.kubernetes.io/pod-name"][0]
          pod_uid  = tr.status.user.extra["authentication.kubernetes.io/pod-uid"][0]
          pod = GET pods/<pod_name> in ns; require pod.metadata.uid == pod_uid
          job_name = pod.metadata.labels["batch.kubernetes.io/job-name"]
          job = GET jobs/<job_name>; scaledjob = job.metadata.labels["scaledjob.keda.sh/name"]
          profile = scaledjob.removeprefix(scaledjob_prefix)  -> must be in self._profiles
          return _StreamClaimant(WorkloadRef("keda-job", job_name, pod_uid), profile, ...)

        The profile comes from the Job KEDA created, so a pod cannot ask for another lane.
        """
        raise NotImplementedError

    async def terminate(self, workload_name: str) -> None:
        """DELETE jobs/<name> propagationPolicy=Background; 404 -> ok. The pod gets SIGTERM and
        terminationGracePeriodSeconds (30s). Its lease is already dead in the ledger."""
        raise NotImplementedError

    async def observe(self) -> AsyncIterator[Observation]:
        """Watch Jobs with label selector `scaledjob.keda.sh/name` in ns; resume on
        resourceVersion; on 410 Gone, relist. Emit:
          Job condition Complete               -> WorkloadExit(name, COMPLETED)
          Job condition Failed, DeadlineExceeded -> WorkloadExit(name, DEADLINE_EXCEEDED)
          Job condition Failed, other          -> WorkloadExit(name, FAILED)
          DELETED without a terminal condition -> WorkloadExit(name, VANISHED)
          every relist_every                   -> WorkloadsLive(active names, young-unclaimed names)
        KEDA's history limits delete finished Jobs; the watch sees the condition before that,
        and the lease sweep is the backstop if it does not.
        """
        raise NotImplementedError
        yield  # pragma: no cover


class _StreamClaimant(Claimant):
    def __init__(self, workload: WorkloadRef, profile: ProfileName, backend: KedaJobBackend) -> None:
        self.workload = workload
        self.profile = profile
        self._b = backend

    async def offers(self) -> AsyncIterator[Offer]:
        """TODO: up to max_pops_per_claim times:
             XREADGROUP GROUP claimers <pod_uid> COUNT 1 STREAMS tickets:<profile> >   (no BLOCK)
             none -> return (caller answers NoWork)
             yield _Ticket(entry_id, task_id, attempt)   # caller claims in ledger, then settle()
        Consumer name = pod uid, so XPENDING shows which pod was mid-claim if the API crashed."""
        raise NotImplementedError
        yield  # pragma: no cover


@dataclass
class _Ticket(Offer):
    entry_id: str
    task_id: TaskId
    attempt: int
    _stream: str
    _redis: object

    async def settle(self) -> None:
        """XACK stream claimers entry_id; HDEL index field if it still points at entry_id."""
        raise NotImplementedError
