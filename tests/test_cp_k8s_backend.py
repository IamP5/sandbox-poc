from __future__ import annotations

import pytest

from aidlc.contracts import AgentSpec, ExitCode, OutcomeDigest, RepoRef, RunnerInput
from aidlc.dispatch.backend import AttemptSpec
from aidlc.dispatch.domain import AttemptRef, SandboxPhase
from aidlc.dispatch.k8s_backend import K8sConfig, group_observations, render_job, render_secret, to_observation

TASK = "01jbx3k9q2w8e5r7t6y4u1i0p9"
NAME = f"t-{TASK}-a2"
CFG = K8sConfig(
    namespace="aidlc-sandboxes",
    image="aidlc/runner:dev",
    runtime_class="gvisor",
    gateway_url="http://llm-gateway.aidlc-system:8080",
    ingest_url="http://dispatch-api.aidlc-system:8081",
    git_url="http://git-server.aidlc-system:8080",
)


def attempt_spec() -> AttemptSpec:
    ref = AttemptRef(TASK, 2)
    return AttemptSpec(
        ref=ref,
        run_id="01jbx2aaaaaaaaaaaaaaaaaaaa",
        tenant="acme",
        queue="tenant-acme",
        runner_input=RunnerInput(
            task_id=TASK, attempt_no=2, repo=RepoRef(name="demo"), instruction="x", agent=AgentSpec(), soft_deadline_s=570
        ),
        grant="signed.grant",
        hard_deadline_s=600,
    )


def test_job_is_suspended_named_labeled_and_bounded() -> None:
    job = render_job(attempt_spec(), CFG)
    assert job["metadata"]["name"] == NAME
    assert job["metadata"]["namespace"] == "aidlc-sandboxes"
    labels = {
        "app.kubernetes.io/managed-by": "aidlc-dispatch",
        "aidlc.io/task-id": TASK,
        "aidlc.io/attempt": "2",
        "aidlc.io/run-id": "01jbx2aaaaaaaaaaaaaaaaaaaa",
        "aidlc.io/egress": "sandbox",
        "kueue.x-k8s.io/queue-name": "tenant-acme",
    }
    assert job["metadata"]["labels"] == labels
    assert job["spec"]["template"]["metadata"]["labels"] == labels
    spec = job["spec"]
    assert spec["suspend"] is True
    assert spec["backoffLimit"] == 0
    assert spec["activeDeadlineSeconds"] == 600
    assert spec["ttlSecondsAfterFinished"] == 3600


def test_pod_is_hardened() -> None:
    pod = render_job(attempt_spec(), CFG)["spec"]["template"]["spec"]
    assert pod["runtimeClassName"] == "gvisor"
    assert pod["restartPolicy"] == "Never"
    assert pod["serviceAccountName"] == "sandbox-runner"
    assert pod["automountServiceAccountToken"] is False
    assert pod["enableServiceLinks"] is False
    assert pod["securityContext"] == {
        "runAsNonRoot": True,
        "runAsUser": 10001,
        "runAsGroup": 10001,
        "fsGroup": 10001,
        "seccompProfile": {"type": "RuntimeDefault"},
    }
    (container,) = pod["containers"]
    assert container["securityContext"] == {
        "allowPrivilegeEscalation": False,
        "readOnlyRootFilesystem": True,
        "runAsNonRoot": True,
        "capabilities": {"drop": ["ALL"]},
    }
    assert container["terminationMessagePolicy"] == "File"
    assert container["terminationMessagePath"] == "/dev/termination-log"
    assert set(container["resources"]["limits"]) == {"cpu", "memory"}
    env = {e["name"]: e["value"] for e in container["env"]}
    assert env == {
        "AIDLC_INPUT_DIR": "/etc/aidlc",
        "GATEWAY_URL": CFG.gateway_url,
        "INGEST_URL": CFG.ingest_url,
        "GIT_URL": CFG.git_url,
        "HOME": "/workspace/home",
        "WORKSPACE": "/workspace/repo",
    }
    volumes = {v["name"]: v for v in pod["volumes"]}
    assert volumes["input"]["secret"]["secretName"] == NAME
    assert volumes["workspace"]["emptyDir"]["sizeLimit"] == "4Gi"
    assert not any("hostPath" in v for v in pod["volumes"])
    mounts = {m["mountPath"]: m for m in container["volumeMounts"]}
    assert mounts["/etc/aidlc"]["readOnly"] is True


def test_empty_runtime_class_means_node_default() -> None:
    cfg = K8sConfig(**{**CFG.__dict__, "runtime_class": ""})
    assert "runtimeClassName" not in render_job(attempt_spec(), cfg)["spec"]["template"]["spec"]


def test_secret_carries_only_input_and_grant_and_is_owned_by_the_job() -> None:
    secret = render_secret(attempt_spec(), CFG, "uid-1")
    assert secret["metadata"]["name"] == NAME
    assert secret["immutable"] is True
    assert set(secret["stringData"]) == {"task.json", "grant"}
    assert secret["stringData"]["grant"] == "signed.grant"
    assert RunnerInput.model_validate_json(secret["stringData"]["task.json"]).attempt_no == 2
    (owner,) = secret["metadata"]["ownerReferences"]
    assert (owner["kind"], owner["name"], owner["uid"]) == ("Job", NAME, "uid-1")


def job(suspend=False, conditions=(), ready=0, name=NAME) -> dict:
    return {
        "metadata": {"name": name},
        "spec": {"suspend": suspend},
        "status": {"conditions": [dict(c) for c in conditions], "ready": ready},
    }


def pod(phase="Running", terminated=None, created="2026-10-25T12:00:00Z", job_name=NAME) -> dict:
    state = {"terminated": terminated} if terminated else {"running": {}}
    return {
        "metadata": {"labels": {"batch.kubernetes.io/job-name": job_name}, "creationTimestamp": created},
        "status": {"phase": phase, "containerStatuses": [{"name": "runner", "state": state}]},
    }


OK = OutcomeDigest(exit_code=ExitCode.OK, status="succeeded")
COMPLETE = {"type": "Complete", "status": "True"}
FAILED = {"type": "Failed", "status": "True", "reason": "BackoffLimitExceeded"}
DEADLINE = {"type": "Failed", "status": "True", "reason": "DeadlineExceeded"}
FAILURE_TARGET = {"type": "FailureTarget", "status": "True", "reason": "DeadlineExceeded"}


@pytest.mark.parametrize(
    ("j", "pods", "phase"),
    [
        (job(suspend=True), [], SandboxPhase.PENDING_ADMISSION),
        (job(), [], SandboxPhase.ADMITTED),
        (job(), [pod(phase="Pending")], SandboxPhase.ADMITTED),
        (job(ready=1), [pod()], SandboxPhase.RUNNING),
        (job(), [pod()], SandboxPhase.RUNNING),
        (job(conditions=[FAILURE_TARGET]), [pod()], SandboxPhase.RUNNING),
        (job(conditions=[COMPLETE]), [], SandboxPhase.EXITED_OK),
        (job(conditions=[FAILED]), [], SandboxPhase.EXITED_ERROR),
        (job(conditions=[DEADLINE]), [], SandboxPhase.DEADLINE),
        (job(suspend=True, conditions=[COMPLETE]), [], SandboxPhase.EXITED_OK),
        (job(conditions=[{"type": "Complete", "status": "False"}]), [], SandboxPhase.ADMITTED),
    ],
)
def test_phase_mapping(j, pods, phase) -> None:
    assert to_observation(j, pods).phase is phase


def test_digest_comes_from_the_newest_pods_termination_message() -> None:
    old = pod("Failed", {"exitCode": 4, "message": "garbage"}, created="2026-10-25T12:00:00Z")
    new = pod("Succeeded", {"exitCode": 0, "message": OK.to_termination_message()}, created="2026-10-25T12:05:00Z")
    observation = to_observation(job(conditions=[COMPLETE]), [new, old])
    assert observation.digest == OK
    assert observation.oom_killed is False


def test_unparseable_termination_message_gives_no_digest() -> None:
    observation = to_observation(job(conditions=[FAILED]), [pod("Failed", {"exitCode": 1, "message": "{not json"})])
    assert observation.digest is None


def test_oom_killed() -> None:
    observation = to_observation(job(conditions=[FAILED]), [pod("Failed", {"exitCode": 137, "reason": "OOMKilled"})])
    assert observation.oom_killed is True
    assert observation.digest is None


def test_group_observations_keys_by_job_and_skips_foreign_names() -> None:
    other = f"t-{TASK}-a1"
    jobs = [job(conditions=[COMPLETE]), job(name=other, suspend=True), job(name="unrelated-job")]
    pods = [pod("Succeeded", {"exitCode": 0, "message": OK.to_termination_message()})]
    observations = group_observations(jobs, pods)
    assert set(observations) == {NAME, other}
    assert observations[NAME].digest == OK
    assert observations[other].digest is None


@pytest.mark.parametrize(
    ("manifest", "model"),
    [(render_job(attempt_spec(), CFG), "V1Job"), (render_secret(attempt_spec(), CFG, "uid-1"), "V1Secret")],
)
def test_manifest_round_trips_through_the_kubernetes_models(manifest, model) -> None:
    from kubernetes.client import ApiClient

    api = ApiClient()
    parsed = api._ApiClient__deserialize(manifest, model)
    assert api.sanitize_for_serialization(parsed) == manifest
