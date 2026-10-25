"""Render one ScaledJob per profile from profiles.yaml.

    python -m deploy.render_profiles profiles.yaml > k8s/30-scaledjobs.rendered.yaml

The ScaledJob name, stream name, and consumer group come from the same constants the API's
KedaSettings uses (imported, not retyped), so the API's stream and KEDA's trigger cannot drift.
CI check: re-render and `git diff --exit-code`.
"""

from __future__ import annotations

from pathlib import Path

from dispatch.domain import Profile
from dispatch.keda_backend import KedaSettings


def load_profiles(path: Path) -> dict[str, Profile]:
    raise NotImplementedError


def render_scaledjob(profile: Profile, settings: KedaSettings) -> dict[str, object]:
    """Fill the template in k8s/30-scaledjob-standard.yaml:
    name = settings.scaledjob_prefix + profile.name
    trigger.stream = settings.stream_prefix + profile.name; consumerGroup = settings.group
    maxReplicaCount = profile.max_concurrency
    activeDeadlineSeconds = profile.max_timeout_s + profile.claim_slack_s
    runtimeClassName / hostUsers / resources / image from profile."""
    raise NotImplementedError
