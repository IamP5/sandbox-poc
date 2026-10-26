"""Where a local client finds dispatch-api and who it acts as: ~/.config/aidlc/config.json, mode 0600."""
from __future__ import annotations

import json
import os
from dataclasses import asdict, dataclass
from pathlib import Path


class ConfigError(Exception):
    pass


@dataclass(frozen=True)
class Config:
    server: str  # http(s)://host[:port] of dispatch-api's public API
    token: str  # the tenant token; production replaces it with the person's OIDC token
    actor: str  # X-Actor: the person, which the ActorVerifier trusts only where it is configured to (kind)

    def headers(self) -> dict[str, str]:
        return {"Authorization": f"Bearer {self.token}", "X-Actor": self.actor}

    def live_url(self, task_id: str) -> str:
        base = self.server.rstrip("/")
        scheme, rest = base.split("://", 1)
        return f"{'wss' if scheme == 'https' else 'ws'}://{rest}/v1/tasks/{task_id}/live"


def config_path() -> Path:
    root = os.environ.get("XDG_CONFIG_HOME") or str(Path.home() / ".config")
    return Path(root) / "aidlc" / "config.json"


def save(cfg: Config) -> Path:
    path = config_path()
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w") as f:
        json.dump(asdict(cfg), f, indent=2)
    path.chmod(0o600)  # O_CREAT's mode does not apply to a file that already existed
    return path


def load(server: str | None = None, token: str | None = None, actor: str | None = None) -> Config:
    """The saved config, with any value given on the command line taking precedence."""
    path = config_path()
    saved: dict = {}
    if path.exists():
        try:
            saved = json.loads(path.read_text())
        except ValueError as exc:
            raise ConfigError(f"{path} is not valid JSON: {exc}") from None
    values = {"server": server or saved.get("server"), "token": token or saved.get("token"),
              "actor": actor or saved.get("actor")}
    missing = [k for k, v in values.items() if not v]
    if missing:
        raise ConfigError(f"no {', '.join(missing)}: run `aidlc login --server URL --token TOKEN --actor NAME` first")
    if not values["server"].startswith(("http://", "https://")):
        raise ConfigError(f"server must be an http:// or https:// URL, not {values['server']!r}")
    return Config(**values)
