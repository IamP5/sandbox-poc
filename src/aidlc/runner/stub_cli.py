"""A fake Claude Code CLI for keyless runs: prints Claude stream-json and writes deterministic files.

Modes come from the StubCli adapter, which reads the marker in the turn's instruction:
ok (default), fail (is_error result), hang (never finishes), infra (gateway unreachable, as Claude reports it),
limit (the plan's session limit, resetting in a few seconds), 401 (the vendor refused the sign-in),
rotate (on a sealed subscription: rewrite the credential file, as Codex does when it refreshes).

On a subscription (--subscription) it never calls the gateway. It reads its own credential file the way a vendor
CLI does. `--subscription sealed` is the enrolled, stored profile (a Codex stand-in); `--subscription none` is the
in-session, never-stored one (a Claude stand-in) that the owner signs in to at the terminal with `aidlc-stub-login`.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import sys
import textwrap
import time
import uuid
from datetime import UTC, datetime, timedelta
from pathlib import Path

import httpx

VERSION = "aidlc-stub-cli 2.1.0"
LIMIT_RESET_S = 5


def emit(obj: dict) -> None:
    print(json.dumps(obj), flush=True)


def result(session_id: str, *, is_error: bool, text: str, api_error_status: int | None = None) -> dict:
    return {"type": "result", "subtype": "success", "is_error": is_error, "result": text, "num_turns": 1,
            "total_cost_usd": 0.0, "usage": {"input_tokens": 0, "output_tokens": 0}, "session_id": session_id,
            "api_error_status": api_error_status, "stop_reason": "end_turn"}


def call_gateway(prompt: str, model: str, wait_s: float) -> tuple[str | None, int | None]:
    """(reply text, None) on success; (None, status) on a refused call; (None, None) when unreachable."""
    base = os.environ.get("ANTHROPIC_BASE_URL", "").rstrip("/")
    headers = {"Authorization": f"Bearer {os.environ.get('ANTHROPIC_AUTH_TOKEN', '')}",
               "anthropic-version": "2023-06-01"}
    body = {"model": model, "max_tokens": 64, "messages": [{"role": "user", "content": prompt[:2000]}]}
    give_up, delay = time.monotonic() + wait_s, 0.25
    while True:
        try:
            resp = httpx.post(f"{base}/v1/messages", json=body, headers=headers, timeout=30)
            if resp.status_code == 200:
                blocks = resp.json().get("content", [])
                return "".join(b.get("text", "") for b in blocks if b.get("type") == "text"), None
            if resp.status_code < 500:
                return None, resp.status_code
        except httpx.HTTPError:
            pass
        if time.monotonic() + delay > give_up:
            return None, None
        time.sleep(delay)
        delay = min(delay * 2, 5.0)


def write_private(path: Path, content: str) -> None:
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    tmp = path.with_name(f".{path.name}.tmp")
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w") as fh:
        fh.write(content)
    os.replace(tmp, path)


def signed_in(credential: Path, profile: str) -> bool:
    try:
        text = credential.read_text()
        if profile == "sealed":
            return bool(json.loads(text)["tokens"]["refresh_token"])
    except (OSError, ValueError, KeyError, TypeError):
        return False
    return bool(text.strip())


def rotate(credential: Path) -> None:
    data = json.loads(credential.read_text())
    data["tokens"] = {**data["tokens"], "access_token": f"stub-at-{uuid.uuid4().hex}",
                      "refresh_token": f"stub-rt-{uuid.uuid4().hex}"}
    write_private(credential, json.dumps(data))


def vendor_refusal(args: argparse.Namespace, session_id: str) -> dict | None:
    """Claude's own shapes for a refused sign-in and a spent plan (docs/research/subscriptions/claude-code.md).

    On a subscription the stub's vendor remembers each turn it refused, next to the credential, so a re-handed turn
    meets the vendor as it is now: a limit that has reset, or a sign-in other than the one it refused."""
    credential = Path(args.credential) if args.credential else None
    if args.subscription and not signed_in(credential, args.subscription):
        return expired_result(session_id)
    memory = credential.with_name("vendor.json") if credential is not None else None
    seen = _recall(memory)
    key = f"{args.slug}:{args.turn}"
    if args.stub_mode == "401":
        login = hashlib.sha256(credential.read_bytes()).hexdigest() if credential is not None else None
        if memory is None or seen.get(key, {}).get("refused", login) == login:
            _remember(memory, seen, key, {"refused": login})
            return expired_result(session_id)
    if args.stub_mode == "limit":
        now = datetime.now(UTC)
        resets = datetime.fromisoformat(seen[key]["resets_at"]) if "resets_at" in seen.get(key, {}) else None
        if resets is None:
            resets = now + timedelta(seconds=LIMIT_RESET_S)
            _remember(memory, seen, key, {"resets_at": resets.isoformat(timespec="seconds")})
        if memory is None or now < resets:
            return result(session_id, is_error=True, api_error_status=429,
                          text=f"You've hit your session limit · resets {resets.isoformat(timespec='seconds')}")
    return None


def expired_result(session_id: str) -> dict:
    return result(session_id, is_error=True, text="Failed to authenticate. API Error: 401 OAuth token has expired",
                  api_error_status=401)


def _recall(memory: Path | None) -> dict:
    try:
        return json.loads(memory.read_text()) if memory is not None else {}
    except (OSError, ValueError):
        return {}


def _remember(memory: Path | None, seen: dict, key: str, fact: dict) -> None:
    if memory is not None:
        write_private(memory, json.dumps({**seen, key: fact}))


def files_for(slug: str, turn: int) -> dict[str, str]:
    """Deterministic in (slug, turn), so a re-run of the same turn yields the same patch."""
    name = f"{slug}_t{turn}"
    module = f'''\
        """Generated by the aidlc stub agent, turn {turn}."""


        def turn() -> int:
            return {turn}
        '''
    test = f'''\
        import sys
        from pathlib import Path

        sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))

        from {name} import turn


        def test_turn():
            assert turn() == {turn}
        '''
    return {f"src/{name}.py": textwrap.dedent(module), f"tests/test_{name}.py": textwrap.dedent(test)}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="stub_cli")
    parser.add_argument("--version", action="store_true")
    parser.add_argument("-p", "--prompt", default="")
    parser.add_argument("--model", default="stub")
    parser.add_argument("--resume")
    parser.add_argument("--stub-mode", choices=("ok", "fail", "hang", "infra", "limit", "401", "rotate"), default="ok")
    parser.add_argument("--slug", default="aidlc_stub")
    parser.add_argument("--turn", type=int, default=1)
    parser.add_argument("--sleep", type=float, default=0)
    parser.add_argument("--gateway-wait", type=float, default=120)
    parser.add_argument("--subscription", choices=("sealed", "none"))
    parser.add_argument("--credential")
    args, _claude_flags = parser.parse_known_args(argv)
    if args.version:
        print(VERSION)
        return 0

    session_id = args.resume or str(uuid.uuid5(uuid.NAMESPACE_URL, f"aidlc-stub:{args.slug}:{args.turn}"))
    emit({"type": "system", "subtype": "init", "cwd": os.getcwd(), "session_id": session_id,
          "tools": ["Bash", "Edit", "Read", "Write"], "model": args.model, "permissionMode": "bypassPermissions"})

    if args.stub_mode == "infra":
        emit(result(session_id, is_error=True, text="API Error: Connection error."))
        return 1
    if args.stub_mode == "hang":
        while True:
            time.sleep(3600)
    time.sleep(args.sleep)
    if args.stub_mode == "fail":
        emit({"type": "assistant", "message": {"role": "assistant", "model": args.model,
              "content": [{"type": "text", "text": "stub agent failing as requested"}]}, "session_id": session_id})
        emit(result(session_id, is_error=True, text="stub agent failed as requested"))
        return 1

    if (refusal := vendor_refusal(args, session_id)) is not None:
        emit(refusal)
        return 1
    if args.subscription:
        reply = "stub agent working on the owner's plan"
        if args.subscription == "sealed" and args.stub_mode == "rotate":
            rotate(Path(args.credential))
    else:
        reply, status = call_gateway(args.prompt, args.model, args.gateway_wait)
        if reply is None:
            text = f"API Error: {status}" if status else "API Error: Connection error."
            emit(result(session_id, is_error=True, text=text, api_error_status=status))
            return 1
    emit({"type": "assistant", "message": {"role": "assistant", "model": args.model,
          "content": [{"type": "text", "text": reply}]}, "session_id": session_id})
    for n, (rel, content) in enumerate(files_for(args.slug, args.turn).items()):
        path = Path(rel)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content)
        emit({"type": "assistant", "message": {"role": "assistant", "model": args.model, "content": [
            {"type": "tool_use", "id": f"toolu_stub_{args.turn}_{n}", "name": "Write", "input": {"file_path": rel}}]},
            "session_id": session_id})
    emit(result(session_id, is_error=False, text=f"stub agent wrote {args.slug}_t{args.turn}"))
    return 0


# Where the PACO demo (scripts/paco_demo.py) serves the stub's sign-in page, on the person's own machine.
STUB_OAUTH_URL = "http://localhost:8090/stub-oauth"


def login_main(argv: list[str] | None = None) -> int:
    """`aidlc-stub-login [--enroll]` at the session terminal: the stub's stand-in for a vendor's own login.

    Reads one token from stdin and writes it where the stub CLI looks, mode 0600, the way Claude's /login writes
    .credentials.json (in-session) or `codex login` writes auth.json (--enroll). It never prints the token.
    """
    from aidlc.contracts import STUB_IN_SESSION, SUBSCRIPTIONS, AgentKind

    parser = argparse.ArgumentParser(prog="aidlc-stub-login")
    parser.add_argument("--enroll", action="store_true", help="the stored, enrolled profile instead of in-session")
    parser.add_argument("--account", default="stub-acct-FAKE", help="the account an enrolled sign-in names")
    parser.add_argument("--oauth", action="store_true",
                        help="print what `claude auth login --claudeai` prints, then read the pasted code as the token")
    args = parser.parse_args(argv)
    if args.oauth:
        url = f"{os.environ.get('AIDLC_STUB_OAUTH_URL', STUB_OAUTH_URL)}?code=true&state={uuid.uuid4().hex}"
        link = f"\x1b]8;;{url}\x07{url}\x1b]8;;\x07"  # an OSC 8 hyperlink, as Claude's CLI prints it
        print(f"Opening browser to sign in\u2026\nIf the browser didn't open, visit: {link}", flush=True)
        print("Paste code here if prompted > ", end="", flush=True)
    elif sys.stdin.isatty():
        print("Paste a fake token: ", end="", file=sys.stderr, flush=True)
    token = sys.stdin.readline().strip()
    if not token:
        print("aidlc-stub-login: no token on stdin", file=sys.stderr)
        return 2
    home = Path(os.environ.get("HOME", "/workspace/home"))
    if args.enroll:
        path = home / SUBSCRIPTIONS[AgentKind.STUB].artifacts[0].name
        content = json.dumps({"auth_mode": "stub", "tokens": {"access_token": f"stub-at-{uuid.uuid4().hex}",
                                                               "refresh_token": token, "account_id": args.account}})
    else:
        path = home / STUB_IN_SESSION.artifacts[0].name
        content = json.dumps({"token": token})
    write_private(path, content)
    print(f"Signed in to the stub ({path}).", file=sys.stderr)
    return 0


if __name__ == "__main__":
    sys.exit(login_main(sys.argv[2:]) if sys.argv[1:2] == ["login"] else main())
