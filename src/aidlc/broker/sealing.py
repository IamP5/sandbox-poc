"""Envelope encryption for stored seat credentials. AES-256-GCM under a fresh data key per write, the data key
wrapped by a KEK behind `KeyProvider`. Both layers bind the seat (tenant, owner, agent) as AAD, so a row copied to
another seat does not open. Shredding the wrapped data key is the revoke."""
from __future__ import annotations

import hashlib
import json
import os
from dataclasses import dataclass
from pathlib import Path
from typing import Protocol

from cryptography.exceptions import InvalidTag
from cryptography.hazmat.primitives.ciphers.aead import AESGCM

from aidlc.dispatch.domain import SeatKey

Material = dict[str, str]  # {Artifact.key: value}; opaque to the broker


class SealError(Exception):
    """The blob, its wrapped key or its seat binding does not check out. Never carries the value."""


def seat_context(key: SeatKey) -> bytes:
    # A JSON array, so no choice of ids can make two seats encode alike.
    return json.dumps([key.tenant, key.owner, key.agent.value]).encode()


class KeyProvider(Protocol):
    """Wraps and unwraps data keys under a KEK the broker never sees in production. `context` is the seat, bound as
    AAD here and as the encryption context under a KMS, so a key policy can scope decryption by tenant."""

    async def wrap(self, dek: bytes, context: bytes) -> tuple[str, bytes]:
        """(kek_id, wrapped_dek)."""
        ...

    async def unwrap(self, kek_id: str, wrapped: bytes, context: bytes) -> bytes: ...


class FileKeyProvider:
    """The kind KEK: 32 random bytes in a file mounted from a Secret. A KMS provider implements the same two calls."""

    def __init__(self, kek: bytes) -> None:
        if len(kek) != 32:
            raise ValueError("the KEK must be 32 bytes")
        self._aead = AESGCM(kek)
        self.kek_id = "file:" + hashlib.sha256(kek).hexdigest()[:16]

    @classmethod
    def from_path(cls, path: str | Path) -> FileKeyProvider:
        return cls(Path(path).read_bytes())

    async def wrap(self, dek: bytes, context: bytes) -> tuple[str, bytes]:
        nonce = os.urandom(12)
        return self.kek_id, nonce + self._aead.encrypt(nonce, dek, context)

    async def unwrap(self, kek_id: str, wrapped: bytes, context: bytes) -> bytes:
        if kek_id != self.kek_id:
            raise SealError("sealed under another KEK")
        try:
            return self._aead.decrypt(wrapped[:12], wrapped[12:], context)
        except InvalidTag:
            raise SealError("wrapped key does not open for this seat") from None


@dataclass(frozen=True)
class Sealed:
    kek_id: str
    wrapped_dek: bytes
    nonce: bytes
    ciphertext: bytes


async def seal(keys: KeyProvider, key: SeatKey, material: Material) -> Sealed:
    context = seat_context(key)
    dek, nonce = AESGCM.generate_key(256), os.urandom(12)
    ciphertext = AESGCM(dek).encrypt(nonce, json.dumps(material, sort_keys=True).encode(), context)
    kek_id, wrapped = await keys.wrap(dek, context)
    return Sealed(kek_id, wrapped, nonce, ciphertext)


async def unseal(keys: KeyProvider, key: SeatKey, sealed: Sealed) -> Material:
    context = seat_context(key)
    dek = await keys.unwrap(sealed.kek_id, sealed.wrapped_dek, context)
    try:
        return json.loads(AESGCM(dek).decrypt(sealed.nonce, sealed.ciphertext, context))
    except InvalidTag:
        raise SealError("blob does not open for this seat") from None
