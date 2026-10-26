"""The sandbox side of a subscription: the owner's vendor credential, the broker client, and redaction.

Only this module touches credential-broker or a credential file. An unstored credential (Claude) is only ever
stat'ed, never opened: we must not collect it. Stored material lives in this process's memory, a 0600 file under
HOME, or the agent child's env. Never the runner's own env, the work tree, an event or a log.
"""
from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import os
import re
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from pathlib import Path

import httpx

from aidlc.contracts import ArtifactKind, Purpose, Storage, SubscriptionProfile

from .events import Gone

log = logging.getLogger("aidlc.runner")

# Vendor CLI homes. Kept out of `git add -A` in every mode, in case an agent or a person puts one in the work tree.
CREDENTIAL_DIRS = [".claude/", ".codex/", ".copilot/", ".kiro/", ".stub/"]
REDACTED = "[redacted]"
# Postgres stores neither NUL nor a lone UTF-16 surrogate in text or jsonb, so one in a tool's output would fail its
# event batch at ingest on every resend. Both become U+FFFD on their way out, one character for one.
UNSTORABLE = re.compile("[\x00\ud800-\udfff]")
MIN_SECRET = 8
MIN_LEAF = 16  # JSON leaves shorter than this are field values like "chatgpt", not secrets
CHECKOUT_RETRY_S = 30
# A Claude sign-in is never read, so its value is unknown here. These catch one an agent copied out, by shape:
# Anthropic OAuth access and refresh tokens (the stub's in-session sk-ant-oat-FAKE included), any other long
# sk-ant- key, and the value of a Claude credential file's JSON keys whatever its format.
CLAUDE_TOKEN_PREFIX = "sk-ant-"
CLAUDE_FIELD_KEYS = ("claudeAiOauth", "accessToken", "refreshToken")
CLAUDE_TOKEN = re.compile(rf"{CLAUDE_TOKEN_PREFIX}(?:oat|ort)\d*-[A-Za-z0-9_-]+|{CLAUDE_TOKEN_PREFIX}[A-Za-z0-9_-]{{20,}}")
CLAUDE_FIELD = re.compile(r'("(?:' + "|".join(CLAUDE_FIELD_KEYS) + r')"\s*:\s*)(?:"(?:[^"\\]|\\.){16,}"|\{[^{}]*\})')
# The owner (a sign-in, a deposit) or time (another attempt's lease ending) fixes these, so the gate stays shut.
OWNER_FIXES = frozenset({"seat_busy", "seat_not_connected", "seat_expired", "seat_revoked"})


class SeatRefused(Exception):
    def __init__(self, code: str) -> None:
        super().__init__(code)
        self.code = code


class SeatUnavailable(Exception):
    """No owner action fixes it: the broker is unreachable, misconfigured, or refused the grant itself."""


@dataclass(frozen=True)
class Checkout:
    generation: int
    material: dict[str, str] | None  # None for an enrollment


class SeatClient:
    """credential-broker's runner API. The seat comes from the grant; no call names one."""

    def __init__(self, http: httpx.AsyncClient, base_url: str, grant: str, retry_s: float) -> None:
        self._http = http
        self._base = base_url.rstrip("/")
        self._headers = {"Authorization": f"Bearer {grant}"}
        self.retry_s = retry_s

    async def _call(self, path: str, body: dict | None = None) -> dict:
        loop = asyncio.get_running_loop()
        give_up, delay = loop.time() + self.retry_s, 0.25
        while True:
            try:
                resp = await self._http.post(f"{self._base}{path}", json=body, headers=self._headers)
                if resp.status_code < 300:
                    return resp.json()
                if resp.status_code < 500:
                    code = str(resp.json().get("error", resp.status_code))
                    if code == "attempt_not_live":
                        raise Gone(path)
                    raise SeatRefused(code)
                log.warning("broker %s: HTTP %s", path, resp.status_code)
            except (httpx.HTTPError, ValueError) as exc:
                log.warning("broker %s unreachable: %s", path, type(exc).__name__)
            if loop.time() + delay > give_up:
                raise SeatUnavailable(f"credential-broker unreachable ({path})")
            await asyncio.sleep(delay)
            delay = min(delay * 2, 5.0)

    async def checkout(self) -> Checkout:
        got = await self._call("/v1/seat/checkout")
        return Checkout(int(got["generation"]), got.get("material"))

    async def checkin(self, base_generation: int, material: Mapping[str, str]) -> int:
        got = await self._call("/v1/seat/checkin", {"base_generation": base_generation, "material": dict(material)})
        return int(got["generation"])

    async def expired(self, generation: int) -> None:
        await self._call("/v1/seat/expired", {"generation": generation})


class Redactor:
    """Every credential value this runner was handed or read back, and in every mode the shapes of the Claude
    credential it knows no value of, by design."""

    def __init__(self) -> None:
        self._values: list[str] = []

    def learn(self, material: Mapping[str, str]) -> None:
        found = set(self._values)
        for value in material.values():
            found |= {v for v in (value, value.strip()) if len(v) >= MIN_SECRET}
            try:
                found |= {leaf for leaf in _leaves(json.loads(value)) if len(leaf) >= MIN_LEAF}
            except ValueError:
                pass
        self._values = sorted(found, key=len, reverse=True)

    @property
    def values(self) -> tuple[str, ...]:
        return tuple(self._values)

    def text(self, s: str) -> str:
        s = UNSTORABLE.sub("\ufffd", s)
        for value in self._values:
            s = s.replace(value, REDACTED)
        return CLAUDE_FIELD.sub(rf'\1"{REDACTED}"', CLAUDE_TOKEN.sub(REDACTED, s))

    def scrub(self, value: object) -> object:
        if isinstance(value, str):
            return self.text(value)
        if isinstance(value, dict):
            return {self.text(str(k)): self.scrub(v) for k, v in value.items()}
        if isinstance(value, list | tuple):
            return [self.scrub(v) for v in value]
        return value

    def leaks(self, s: str) -> bool:
        return any(value in s for value in self._values) or bool(CLAUDE_TOKEN.search(s) or CLAUDE_FIELD.search(s))


def _leaves(obj: object) -> list[str]:
    if isinstance(obj, str):
        return [obj]
    if isinstance(obj, dict):
        return [leaf for v in obj.values() for leaf in _leaves(v)]
    if isinstance(obj, list):
        return [leaf for v in obj for leaf in _leaves(v)]
    return []


def write_secret(home: Path, name: str, content: str) -> None:
    """Atomic 0600 write under HOME, which is outside the work tree."""
    path = home / name
    if not path.resolve().is_relative_to(home.resolve()):
        raise SeatUnavailable(f"credential path escapes HOME: {name}")
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    tmp = path.with_name(f".{path.name}.tmp")
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    try:
        os.fchmod(fd, 0o600)
        os.write(fd, content.encode())
    finally:
        os.close(fd)
    os.replace(tmp, path)


def _digest(files: Mapping[str, str]) -> str:
    return hashlib.sha256(json.dumps(files, sort_keys=True).encode()).hexdigest()


class Seat:
    """One attempt's hold on its owner's vendor credential. `signed_in` is re-derived on every poll, not latched.

    Unstored (Claude): signed in while the CLI's own file is newer than the vendor's last refusal; stat only.
    Stored: signed in after a checkout installed material, or (enrollment) after the broker accepted the capture,
    and not after the vendor refused it until a new sign-in is checked in or a new deposit checks out.
    """

    def __init__(self, profile: SubscriptionProfile, purpose: Purpose, home: Path, client: SeatClient | None,
                 redactor: Redactor, report: Callable[[dict], None]) -> None:
        assert (client is None) == (profile.storage is Storage.NONE), "only a stored credential has a broker"
        self.profile = profile
        self.purpose = purpose
        self.home = home
        self.client = client
        self.redactor = redactor
        self.report = report  # a runner.error event; never carries a value
        self.generation: int | None = None
        self.material: dict[str, str] = {}
        self.changed = asyncio.Event()  # signed_in flipped since the last poll began
        self._digest: str | None = None  # of the FILE artifacts as last installed or checked in
        self._live = False
        self._writer = True  # a rotating seat stops writing back once the broker says the baton moved
        self._rejected_ns: int | None = None
        self._next_checkout = 0.0
        self._seen = False
        self._lock = asyncio.Lock()

    @property
    def stored(self) -> bool:
        return self.client is not None

    @property
    def enrolling(self) -> bool:
        return self.purpose is Purpose.ENROLL

    def signed_in(self) -> bool:
        if self.stored:
            return self._live
        return all(self._fresh(a.name) for a in self.profile.artifacts)

    def _mtime_ns(self, name: str) -> int | None:
        try:
            st = os.stat(self.home / name)
        except OSError:
            return None
        return st.st_mtime_ns if st.st_size > 0 else None

    def _fresh(self, name: str) -> bool:
        mtime = self._mtime_ns(name)
        return mtime is not None and (self._rejected_ns is None or mtime > self._rejected_ns)

    def env(self) -> dict[str, str]:
        """ENV artifacts, for the agent child only."""
        return {a.name: self.material[a.key] for a in self.profile.artifacts
                if a.kind is ArtifactKind.ENV and a.key in self.material}

    async def start(self) -> None:
        async with self._lock:
            if self.client is not None:
                await self._checkout()
            self._seen = self.signed_in()

    async def tick(self) -> None:
        """Every few seconds and after each turn: write back a rotation, capture an enrollment, retry a refused
        checkout. Sets `changed` when signed_in flipped, so the daemon re-polls at once."""
        async with self._lock:
            if self.client is not None:
                await self._sync()
            now = self.signed_in()
            if now != self._seen:
                self._seen = now
                self.changed.set()

    async def rejected(self) -> None:
        """The vendor refused the credential (blocker credential_expired)."""
        async with self._lock:
            if self.client is None:
                self._rejected_ns = max((self._mtime_ns(a.name) or 0 for a in self.profile.artifacts), default=0)
            else:
                self._live = False
                self._next_checkout = asyncio.get_running_loop().time() + CHECKOUT_RETRY_S
                if self.generation is not None:
                    try:
                        await self.client.expired(self.generation)
                    except (SeatRefused, SeatUnavailable) as exc:
                        log.info("broker did not take expired: %s", exc)
            self._seen = False

    async def _checkout(self) -> None:
        assert self.client is not None
        try:
            got = await self.client.checkout()
        except SeatRefused as exc:
            if exc.code not in OWNER_FIXES:
                raise SeatUnavailable(f"credential-broker refused checkout: {exc.code}") from None
            log.info("checkout refused: %s", exc.code)
            self._next_checkout = asyncio.get_running_loop().time() + CHECKOUT_RETRY_S
            return
        self.generation = got.generation
        if got.material is not None:
            self._install(got.material)

    def _install(self, material: Mapping[str, str]) -> None:
        self.redactor.learn(material)
        files = {a.key: material[a.key] for a in self.profile.artifacts if a.kind is ArtifactKind.FILE}
        for a in self.profile.artifacts:
            if a.kind is ArtifactKind.FILE:
                write_secret(self.home, a.name, material[a.key])
        self.material, self._digest, self._live = dict(material), _digest(files), True

    def _read_files(self) -> dict[str, str] | None:
        """The FILE artifacts as the CLI left them, or None while one is missing or half-written."""
        out: dict[str, str] = {}
        for a in self.profile.artifacts:
            if a.kind is not ArtifactKind.FILE:
                continue
            assert a.readable, "a stored credential is readable"
            try:
                text = (self.home / a.name).read_text()
                if a.name.endswith(".json"):
                    json.loads(text)
            except (OSError, ValueError):
                return None
            if not text:
                return None
            out[a.key] = text
        return out

    async def _sync(self) -> None:
        assert self.client is not None
        writes_back = self.profile.rotates or self.enrolling
        if self.generation is None or (not self._live and not writes_back):
            if asyncio.get_running_loop().time() >= self._next_checkout:
                await self._checkout()
            return
        if not writes_back or not self._writer or (files := self._read_files()) is None:
            return
        self.redactor.learn(files)
        digest = _digest(files)
        if digest == self._digest:
            return
        material = {**self.material, **files}
        try:
            self.generation = await self.client.checkin(self.generation, material)
        except SeatRefused as exc:
            if self.enrolling and exc.code == "stale_generation":
                self.generation = None  # learn the current generation, then capture again
                return
            self._writer = False
            log.warning("stopped writing the credential back: %s", exc.code)
            self.report({"seat": exc.code, "op": "checkin"})
            return
        self.material, self._digest, self._live = material, digest, True
