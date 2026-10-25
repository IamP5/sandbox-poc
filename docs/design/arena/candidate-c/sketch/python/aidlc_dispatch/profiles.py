"""Profiles: the only way a caller influences how a sandbox is built.

A caller names a profile; it cannot pass images, env, security context or runtimeClass. That keeps
hardening non-optional (per boundary-discipline: the policy is data we own, not request fields).
Loaded from a ConfigMap (k8s/profiles-configmap.yaml). Not a CRD: YAGNI until >1 team edits them.
"""
from __future__ import annotations

from enum import StrEnum
from typing import Literal

from pydantic import BaseModel, Field

from .contracts import AgentKind


class EgressTier(StrEnum):
    NONE = "none"        # DNS + in-cluster git proxy only (stub, offline tasks)
    TRUSTED = "trusted"  # + LLM gateway + package-registry proxy (the default for claude)
    # CUSTOM (per-task allowlist carried in the task token, enforced by the proxy) is a prod addition.


class Resources(BaseModel):
    cpu_request: str = "250m"
    cpu_limit: str = "1"
    memory_request: str = "512Mi"
    memory_limit: str = "2Gi"
    ephemeral_storage_limit: str = "4Gi"
    pids_limit: int = 512  # enforced by kubelet podPidsLimit in prod; informational on kind


class Profile(BaseModel):
    name: str
    backend: Literal["k8s-job"] = "k8s-job"  # "k8s-sandbox-claim" | "e2b" | "agentcore" later: same SandboxBackend protocol
    image: str
    resources: Resources = Field(default_factory=Resources)
    runtime_class: str | None = None  # PoC: None (runc). Prod: "gvisor" (enforced by VAP, not by trust)
    egress: EgressTier = EgressTier.NONE
    allowed_agents: frozenset[AgentKind] = frozenset({AgentKind.STUB})
    max_timeout_seconds: int = 3600
    startup_timeout_seconds: int = 300  # Scheduled -> Running budget; not part of the agent's timeout
    infra_retries: int = 2              # Job backoffLimit: pod crashes/evictions only (agent failures FailJob)
    retain_seconds: int = 3600          # terminal CR retention before GC


class Profiles(BaseModel):
    by_name: dict[str, Profile]

    def get(self, name: str | None) -> Profile:
        raise NotImplementedError  # TODO: by_name[name or "default"], else raise UnknownProfile (-> 422)


def load_profiles(path: str) -> Profiles:
    raise NotImplementedError  # TODO: yaml.safe_load -> Profiles.model_validate; fail fast at startup
