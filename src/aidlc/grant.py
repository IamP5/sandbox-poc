"""Per-attempt credentials. The reconciler signs, the gateway and ingest verify.

Only the reconciler holds the private key. Verifiers hold the public key, so a
compromised gateway cannot mint grants. A grant is scoped to one attempt, names the
sandbox it was minted for (only the bound sandbox ever gets one), and expires shortly
after the session deadline. In subscription mode it also names the seat, (tenant, owner, agent), which is
the only seat credential-broker will serve it.
"""
from __future__ import annotations

import base64
import time

from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey, Ed25519PublicKey
from cryptography.hazmat.primitives.serialization import (
    Encoding,
    NoEncryption,
    PrivateFormat,
    PublicFormat,
    load_pem_private_key,
    load_pem_public_key,
)
from pydantic import BaseModel, ConfigDict

from aidlc.contracts import AgentKind, AuthMode, Purpose, Storage


class AttemptGrant(BaseModel):
    model_config = ConfigDict(frozen=True)
    task_id: str
    attempt_no: int
    sandbox_id: str
    tenant: str
    owner: str = "app"  # the task owner: the only person whose seat this attempt may check out
    agent: AgentKind  # the gateway allows only this agent's wire, and its vendor key only if vendor_key
    auth: AuthMode = AuthMode.GATEWAY  # the gateway refuses a subscription grant: a seat never spends company keys
    purpose: Purpose = Purpose.WORK
    storage: Storage | None = None  # subscription only: credential-broker serves SEALED alone (stub_in_session is NONE)
    vendor_key: bool = False  # the tenant opted in and the agent needs its vendor's own key
    max_budget_usd: float
    exp: int  # unix seconds


class GrantError(Exception):
    pass


def _b64(raw: bytes) -> str:
    return base64.urlsafe_b64encode(raw).rstrip(b"=").decode()


def _unb64(text: str) -> bytes:
    return base64.urlsafe_b64decode(text + "=" * (-len(text) % 4))


def sign(grant: AttemptGrant, private_pem: bytes) -> str:
    key = load_pem_private_key(private_pem, password=None)
    assert isinstance(key, Ed25519PrivateKey)
    body = grant.model_dump_json().encode()
    return f"{_b64(body)}.{_b64(key.sign(body))}"


def verify(token: str, public_pem: bytes, now: float | None = None) -> AttemptGrant:
    try:
        body_b64, sig_b64 = token.split(".", 1)
        body = _unb64(body_b64)
        key = load_pem_public_key(public_pem)
        assert isinstance(key, Ed25519PublicKey)
        key.verify(_unb64(sig_b64), body)
    except (ValueError, InvalidSignature, AssertionError) as exc:
        raise GrantError("invalid grant") from exc
    grant = AttemptGrant.model_validate_json(body)
    if grant.exp < (now if now is not None else time.time()):
        raise GrantError("grant expired")
    return grant


def new_keypair() -> tuple[bytes, bytes]:
    """(private_pem, public_pem). Used by deploy scripts and tests."""
    key = Ed25519PrivateKey.generate()
    private_pem = key.private_bytes(Encoding.PEM, PrivateFormat.PKCS8, NoEncryption())
    public_pem = key.public_key().public_bytes(Encoding.PEM, PublicFormat.SubjectPublicKeyInfo)
    return private_pem, public_pem


if __name__ == "__main__":
    import sys

    priv, pub = new_keypair()
    out = sys.argv[1] if len(sys.argv) > 1 else "."
    open(f"{out}/grant-signing.pem", "wb").write(priv)
    open(f"{out}/grant-verify.pem", "wb").write(pub)
