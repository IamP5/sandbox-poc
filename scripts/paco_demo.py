"""A PACO-style demo page for the kind PoC: pick spec tasks, run them, connect Claude per task, drive the live session.

  uv run python scripts/paco_demo.py            then open http://localhost:8090

It serves web/paco/ and forwards /api/* to dispatch-api with the tenant token and the actor added, so neither reaches
the browser. The browser opens the live socket and the terminal itself, with the single-use tickets the API hands out,
the way the real app would. /stub-oauth stands in for Anthropic's sign-in page when the stub rehearses Claude's.
"""
from __future__ import annotations

import argparse
import errno
import json
import secrets
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
STATIC = ROOT / "web" / "paco"
TYPES = {".html": "text/html; charset=utf-8", ".js": "text/javascript; charset=utf-8", ".css": "text/css; charset=utf-8"}
FORWARDED = ("Content-Type", "Idempotency-Key")

STUB_OAUTH = """<!doctype html><meta charset="utf-8"><title>Stub sign-in</title>
<body style="font:16px system-ui;max-width:32rem;margin:4rem auto;line-height:1.5">
<h1 style="font-size:1.4rem">Stub sign-in</h1>
<p>This page stands in for Anthropic's sign-in when the stub rehearses Claude's. Copy the code and paste it into
PACO's Connect step.</p>
<p><code style="font-size:1.3rem;padding:.4rem .6rem;background:#eee;border-radius:4px">{code}</code></p>
</body>"""


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):  # a redirect would carry the token to wherever it points
        return None


def handler(api: str, token: str, actor: str, port: int) -> type[BaseHTTPRequestHandler]:
    opener = urllib.request.build_opener(NoRedirect)
    hosts = {f"localhost:{port}", f"127.0.0.1:{port}"}

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, fmt: str, *args) -> None:
            pass

        def reply(self, status: int, body: bytes, content_type: str) -> None:
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self) -> None:
            path = self.path.split("?", 1)[0]
            if path.startswith("/api/"):
                return self.forward()
            if path == "/whoami":
                return self.reply(200, json.dumps({"actor": actor}).encode(), "application/json")
            if path == "/stub-oauth":
                return self.reply(200, STUB_OAUTH.format(code=f"stub-code-{secrets.token_hex(4)}").encode(), TYPES[".html"])
            file = (STATIC / ("index.html" if path == "/" else path.lstrip("/"))).resolve()
            if file.parent != STATIC or not file.is_file() or file.suffix not in TYPES:
                return self.reply(404, b"not found", "text/plain")
            self.reply(200, file.read_bytes(), TYPES[file.suffix])

        def do_POST(self) -> None:
            self.forward()

        def do_PUT(self) -> None:
            self.forward()

        def forward(self) -> None:
            if not self.path.startswith("/api/"):
                return self.reply(404, b"not found", "text/plain")
            # The token goes on every forwarded call, so only this page may make one: not another site, and not a
            # DNS-rebound name that resolves here.
            origin = self.headers.get("Origin")
            if self.headers.get("Host") not in hosts or (self.command != "GET" and origin not in {f"http://{h}" for h in hosts}):
                return self.reply(403, json.dumps({"error": "forbidden", "detail": "only the PACO demo page"}).encode(),
                                  "application/json")
            length = int(self.headers.get("Content-Length") or 0)
            body = self.rfile.read(length) if length else None
            headers = {"Authorization": f"Bearer {token}", "X-Actor": actor}
            headers |= {h: v for h in FORWARDED if (v := self.headers.get(h))}
            request = urllib.request.Request(api + self.path.removeprefix("/api"), data=body, headers=headers,
                                             method=self.command)
            try:
                with opener.open(request, timeout=30) as r:
                    self.reply(r.status, r.read(), r.headers.get("Content-Type", "application/json"))
            except urllib.error.HTTPError as e:
                self.reply(e.code, e.read(), e.headers.get("Content-Type", "application/json"))
            except OSError as e:
                self.reply(502, json.dumps({"error": "api_unreachable", "detail": str(e)}).encode(), "application/json")

    return Handler


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--api", default="http://localhost:8080", help="dispatch-api's public URL")
    parser.add_argument("--token", default="@.local/demo-token", help="the tenant token, or @FILE")
    parser.add_argument("--actor", default="alice", help="who you are; kind trusts it as X-Actor")
    parser.add_argument("--port", type=int, default=8090)
    args = parser.parse_args()
    token = (ROOT / args.token[1:]).read_text().strip() if args.token.startswith("@") else args.token
    try:
        server = ThreadingHTTPServer(("127.0.0.1", args.port), handler(args.api.rstrip("/"), token, args.actor, args.port))
    except OSError as exc:
        if exc.errno != errno.EADDRINUSE:
            raise
        raise SystemExit(f"port {args.port} is in use, maybe by another paco_demo.py: stop it, or pass --port") from None
    print(f"PACO demo on http://localhost:{args.port} as {args.actor}, API {args.api}", flush=True)
    server.serve_forever()


if __name__ == "__main__":
    main()
