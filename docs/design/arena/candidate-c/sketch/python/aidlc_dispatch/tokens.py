"""Stateless per-task capability tokens (HMAC). No token DB, no revocation list.

Minted by the reconciler into the sandbox input; verified by the git proxy and LLM gateway, which share
the signing key (a Secret mounted into those three components and nowhere else). Expiry is the revocation
mechanism: exp = task deadline + grace, and the sandbox is destroyed on cancel/timeout anyway.
"""
from __future__ import annotations

from datetime import datetime

from pydantic import BaseModel


class Claims(BaseModel):
    task_id: str
    tenant: str
    git_repo: str            # repo URL the token may touch
    git_push_ref: str        # exactly one ref: refs/heads/<work_branch>
    llm: bool                # may call the LLM gateway
    egress_hosts: tuple[str, ...] = ()  # prod "custom" egress tier: allowlist enforced by the egress proxy
    exp: datetime


class BadToken(Exception): ...


def mint(signing_key: bytes, claims: Claims) -> str:
    raise NotImplementedError  # TODO: b64url(json(claims)) + "." + b64url(hmac_sha256(key, payload))


def verify(signing_key: bytes, token: str, now: datetime) -> Claims:
    raise NotImplementedError  # TODO: constant-time compare, check exp, raise BadToken
