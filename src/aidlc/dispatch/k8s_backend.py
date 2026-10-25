"""SandboxBackend on Kubernetes: one batch/v1 Job and one Secret per attempt, admitted by Kueue.

Both objects are named `AttemptRef.name`, so the apiserver's 409 on a duplicate create is the dedup.
The Job is created suspended with the tenant's Kueue queue label; Kueue admits by unsuspending it.
The Secret carries task.json and the grant and is owned by the Job, so deleting the Job (by us or by
the TTL controller) removes it too.
"""
from __future__ import annotations

import asyncio
import json
import os
from dataclasses import dataclass
from typing import Any

from kubernetes import client, config
from kubernetes.client.exceptions import ApiException
from pydantic import ValidationError

from aidlc.contracts import OutcomeDigest
from aidlc.dispatch.backend import AttemptSpec
from aidlc.dispatch.domain import AttemptRef, Observation, SandboxPhase

MANAGED_BY = "aidlc-dispatch"
SELECTOR = f"app.kubernetes.io/managed-by={MANAGED_BY}"
CONTAINER = "runner"
INPUT_DIR = "/etc/aidlc"
TTL_AFTER_FINISHED_S = 3600
SANDBOX_UID = 10001


@dataclass(frozen=True)
class K8sConfig:
    namespace: str
    image: str
    runtime_class: str  # "" = the node's default runtime (runc)
    gateway_url: str
    ingest_url: str
    git_url: str
    service_account: str = "sandbox-runner"
    cpu_request: str = "250m"
    cpu_limit: str = "2"
    memory: str = "2Gi"
    memory_request: str = "512Mi"
    workspace_size: str = "4Gi"

    @classmethod
    def from_env(cls) -> K8sConfig:
        env = os.environ
        return cls(
            namespace=env.get("SANDBOX_NAMESPACE", "aidlc-sandboxes"),
            image=env.get("RUNNER_IMAGE", "aidlc/runner:dev"),
            runtime_class=env.get("SANDBOX_RUNTIME_CLASS", "gvisor"),
            gateway_url=env["GATEWAY_URL"],
            ingest_url=env["INGEST_URL"],
            git_url=env["GIT_URL"],
        )


def attempt_labels(spec: AttemptSpec) -> dict[str, str]:
    return {
        "app.kubernetes.io/managed-by": MANAGED_BY,
        "aidlc.io/task-id": spec.ref.task_id,
        "aidlc.io/attempt": str(spec.ref.attempt_no),
        "aidlc.io/run-id": spec.run_id,
        "aidlc.io/egress": "sandbox",
        "kueue.x-k8s.io/queue-name": spec.queue,
    }


def render_job(spec: AttemptSpec, cfg: K8sConfig) -> dict[str, Any]:
    name = spec.ref.name
    labels = attempt_labels(spec)
    pod_spec: dict[str, Any] = {
        "restartPolicy": "Never",
        "serviceAccountName": cfg.service_account,
        "automountServiceAccountToken": False,
        "enableServiceLinks": False,
        "terminationGracePeriodSeconds": 30,
        "securityContext": {
            "runAsNonRoot": True,
            "runAsUser": SANDBOX_UID,
            "runAsGroup": SANDBOX_UID,
            "fsGroup": SANDBOX_UID,
            "seccompProfile": {"type": "RuntimeDefault"},
        },
        "containers": [
            {
                "name": CONTAINER,
                "image": cfg.image,
                "imagePullPolicy": "IfNotPresent",
                "env": [
                    {"name": "AIDLC_INPUT_DIR", "value": INPUT_DIR},
                    {"name": "GATEWAY_URL", "value": cfg.gateway_url},
                    {"name": "INGEST_URL", "value": cfg.ingest_url},
                    {"name": "GIT_URL", "value": cfg.git_url},
                    {"name": "HOME", "value": "/workspace/home"},
                    {"name": "WORKSPACE", "value": "/workspace/repo"},
                ],
                # Requests stay to cpu and memory: Kueue treats any requested resource the
                # ClusterQueue does not cover as inadmissible. emptyDir sizeLimit bounds disk.
                "resources": {
                    "requests": {"cpu": cfg.cpu_request, "memory": cfg.memory_request},
                    "limits": {"cpu": cfg.cpu_limit, "memory": cfg.memory},
                },
                "securityContext": {
                    "allowPrivilegeEscalation": False,
                    "readOnlyRootFilesystem": True,
                    "runAsNonRoot": True,
                    "capabilities": {"drop": ["ALL"]},
                },
                "terminationMessagePath": "/dev/termination-log",
                # Not FallbackToLogsOnError: logs are agent output and must never classify an attempt.
                "terminationMessagePolicy": "File",
                "volumeMounts": [
                    {"name": "input", "mountPath": INPUT_DIR, "readOnly": True},
                    {"name": "workspace", "mountPath": "/workspace"},
                    {"name": "tmp", "mountPath": "/tmp"},
                ],
            }
        ],
        "volumes": [
            {"name": "input", "secret": {"secretName": name, "defaultMode": 0o440}},
            {"name": "workspace", "emptyDir": {"sizeLimit": cfg.workspace_size}},
            {"name": "tmp", "emptyDir": {"sizeLimit": "1Gi"}},
        ],
    }
    if cfg.runtime_class:
        pod_spec["runtimeClassName"] = cfg.runtime_class
    return {
        "apiVersion": "batch/v1",
        "kind": "Job",
        "metadata": {"name": name, "namespace": cfg.namespace, "labels": labels},
        "spec": {
            "suspend": True,
            "backoffLimit": 0,
            "completions": 1,
            "parallelism": 1,
            "activeDeadlineSeconds": spec.hard_deadline_s,
            "ttlSecondsAfterFinished": TTL_AFTER_FINISHED_S,
            "template": {"metadata": {"labels": labels}, "spec": pod_spec},
        },
    }


def render_secret(spec: AttemptSpec, cfg: K8sConfig, job_uid: str) -> dict[str, Any]:
    name = spec.ref.name
    return {
        "apiVersion": "v1",
        "kind": "Secret",
        "type": "Opaque",
        "immutable": True,
        "metadata": {
            "name": name,
            "namespace": cfg.namespace,
            "labels": {
                "app.kubernetes.io/managed-by": MANAGED_BY,
                "aidlc.io/task-id": spec.ref.task_id,
                "aidlc.io/attempt": str(spec.ref.attempt_no),
            },
            "ownerReferences": [
                {"apiVersion": "batch/v1", "kind": "Job", "name": name, "uid": job_uid, "blockOwnerDeletion": False}
            ],
        },
        "stringData": {"task.json": spec.runner_input.model_dump_json(), "grant": spec.grant},
    }


def _condition(job: dict, kind: str) -> dict | None:
    for cond in (job.get("status") or {}).get("conditions") or []:
        if cond.get("type") == kind and cond.get("status") == "True":
            return cond
    return None


def _runner_termination(pods: list[dict]) -> tuple[OutcomeDigest | None, bool]:
    newest = sorted(pods, key=lambda p: p["metadata"].get("creationTimestamp") or "")
    for pod in reversed(newest):
        for status in (pod.get("status") or {}).get("containerStatuses") or []:
            terminated = ((status.get("state") or {}).get("terminated")) if status.get("name") == CONTAINER else None
            if not terminated:
                continue
            oom = terminated.get("reason") == "OOMKilled"
            try:
                digest = OutcomeDigest.model_validate_json(terminated.get("message") or "")
            except (ValidationError, ValueError):
                digest = None
            return digest, oom
    return None, False


def _phase(job: dict, pods: list[dict]) -> SandboxPhase:
    if _condition(job, "Complete"):
        return SandboxPhase.EXITED_OK
    failed = _condition(job, "Failed")
    if failed:
        return SandboxPhase.DEADLINE if failed.get("reason") == "DeadlineExceeded" else SandboxPhase.EXITED_ERROR
    if (job.get("spec") or {}).get("suspend"):
        return SandboxPhase.PENDING_ADMISSION
    if (job.get("status") or {}).get("ready") or any((p.get("status") or {}).get("phase") == "Running" for p in pods):
        return SandboxPhase.RUNNING
    return SandboxPhase.ADMITTED


def to_observation(job: dict, pods: list[dict]) -> Observation:
    """Job + its pods, as JSON dicts the apiserver returns, to a backend-neutral Observation."""
    digest, oom = _runner_termination(pods)
    return Observation(ref_name=job["metadata"]["name"], phase=_phase(job, pods), digest=digest, oom_killed=oom)


def group_observations(jobs: list[dict], pods: list[dict]) -> dict[str, Observation]:
    by_job: dict[str, list[dict]] = {}
    for pod in pods:
        labels = pod["metadata"].get("labels") or {}
        owner = labels.get("batch.kubernetes.io/job-name") or labels.get("job-name")
        if owner:
            by_job.setdefault(owner, []).append(pod)
    observations = {}
    for job in jobs:
        name = job["metadata"]["name"]
        try:
            AttemptRef.parse(name)
        except ValueError:
            continue
        observations[name] = to_observation(job, by_job.get(name, []))
    return observations


def _ignore(status: int, call, *args, **kwargs):
    try:
        return call(*args, **kwargs)
    except ApiException as exc:
        if exc.status != status:
            raise
        return None


class K8sJobBackend:
    def __init__(self, cfg: K8sConfig, batch: client.BatchV1Api, core: client.CoreV1Api) -> None:
        self.cfg = cfg
        self.batch = batch
        self.core = core

    @classmethod
    def from_cluster(cls, cfg: K8sConfig) -> K8sJobBackend:
        try:
            config.load_incluster_config()
        except config.ConfigException:
            config.load_kube_config()
        return cls(cfg, client.BatchV1Api(), client.CoreV1Api())

    async def ensure(self, spec: AttemptSpec) -> None:
        await asyncio.to_thread(self._ensure, spec)

    def _ensure(self, spec: AttemptSpec) -> None:
        ns, name = self.cfg.namespace, spec.ref.name
        try:
            uid = self.batch.create_namespaced_job(ns, render_job(spec, self.cfg)).metadata.uid
        except ApiException as exc:
            if exc.status != 409:
                raise
            uid = self.batch.read_namespaced_job(name, ns).metadata.uid
        _ignore(409, self.core.create_namespaced_secret, ns, render_secret(spec, self.cfg, uid))

    async def terminate(self, ref: AttemptRef) -> None:
        await asyncio.to_thread(
            _ignore, 404, self.batch.delete_namespaced_job, ref.name, self.cfg.namespace, propagation_policy="Foreground"
        )

    async def delete(self, ref: AttemptRef) -> None:
        def run() -> None:
            ns = self.cfg.namespace
            _ignore(404, self.batch.delete_namespaced_job, ref.name, ns, propagation_policy="Background")
            _ignore(404, self.core.delete_namespaced_secret, ref.name, ns)

        await asyncio.to_thread(run)

    async def observe_all(self) -> dict[str, Observation]:
        def run() -> dict[str, Observation]:
            ns = self.cfg.namespace
            jobs = self._items(self.batch.list_namespaced_job(ns, label_selector=SELECTOR, _preload_content=False))
            pods = self._items(self.core.list_namespaced_pod(ns, label_selector=SELECTOR, _preload_content=False))
            return group_observations(jobs, pods)

        return await asyncio.to_thread(run)

    @staticmethod
    def _items(response) -> list[dict]:
        return json.loads(response.data)["items"]
