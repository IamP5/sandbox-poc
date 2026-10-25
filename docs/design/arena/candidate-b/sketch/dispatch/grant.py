"""AttemptGrant: the single capability token a sandbox holds.

Ed25519-signed compact token (base64url(claims).base64url(sig)). The reconciler holds
the private key (Secret grant-signing-key, mounted ONLY into the reconciler). The gateway
and the ingest hold the public key. Stateless verification: the gateway scales to N
(KEDA) without a DB lookup per request.

Used three ways by the sandbox, always as the same string:
  - x-api-key / Authorization for the LLM route   (gateway swaps in the real provider key)
  - HTTP basic-auth password for the git route      (gateway swaps in the real git token)
  - Bearer for the ingest (events + report)
Revocation = the sandbox dies (cancel/deadline) + short exp. See DESIGN.md open questions.
"""
from __future__ import annotations

from datetime import datetime
from typing import Literal

from pydantic import BaseModel, ConfigDict

Scope = Literal["llm", "git:read", "git:push", "report"]


class AttemptGrant(BaseModel):
    model_config = ConfigDict(frozen=True)
    att: str                  # AttemptRef.name
    tenant: str
    repo: str                 # logical repo id; gateway maps to upstream URL + credential
    push_ref: str             # refs/heads/aidlc/<task_id> - the ONLY ref git:push may update
    scopes: tuple[Scope, ...]
    llm_budget_usd: float     # gateway-side spend cap, independent of the agent's own cap
    exp: datetime


class GrantMinter:
    def __init__(self, private_key_pem: bytes) -> None: raise NotImplementedError
    def mint(self, grant: AttemptGrant) -> str: raise NotImplementedError


class GrantVerifier:
    def __init__(self, public_key_pem: bytes) -> None: raise NotImplementedError

    def verify(self, token: str, need: Scope) -> AttemptGrant:
        """Signature, exp, scope. Raises GrantRejected (-> 401/403). Pure apart from clock."""
        raise NotImplementedError


class GrantRejected(Exception): ...
