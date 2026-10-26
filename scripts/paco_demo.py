"""The PACO demo for the kind PoC: run spec tasks as cloud agent sessions and chat with them, t3code-style.

  (cd web/app && npm ci && npm run build)
  uv run python scripts/paco_demo.py            then open http://localhost:8090

It serves the Angular build in web/app/dist/app/browser and forwards /api/* to dispatch-api with the tenant token
and the actor added, so neither reaches the browser. It adds X-Actor-Admin only on /api/v1/admin/*, where the page
switches a vendor on for the tenant. The browser opens the live socket and the terminal itself, with the single-use
tickets the API hands out, the way the real app would.

/deposit relays a pasted vendor key to credential-broker. The real app posts it from the browser straight to the
broker, but the broker's TLS comes from a CA only the kind cluster trusts (.local/broker-ca.pem), so a browser here
cannot. The relay neither logs nor stores the key. /stub-oauth stands in for Anthropic's sign-in page when the stub
rehearses Claude's.
"""
from __future__ import annotations

import argparse
import errno
import json
import secrets
import ssl
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
STATIC = ROOT / "web" / "app" / "dist" / "app" / "browser"
TYPES = {
    ".html": "text/html; charset=utf-8", ".js": "text/javascript; charset=utf-8", ".css": "text/css; charset=utf-8",
    ".ico": "image/x-icon", ".svg": "image/svg+xml", ".json": "application/json", ".txt": "text/plain; charset=utf-8",
    ".woff2": "font/woff2", ".map": "application/json",
}
FORWARDED = ("Content-Type", "Idempotency-Key")
MAX_DEPOSIT_BYTES = 64 * 1024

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


def handler(api: str, token: str, actor: str, port: int, broker: str, broker_ca: Path) -> type[BaseHTTPRequestHandler]:
    opener = urllib.request.build_opener(NoRedirect)
    broker_tls = ssl.create_default_context(cafile=str(broker_ca) if broker_ca.is_file() else None)
    broker_opener = urllib.request.build_opener(NoRedirect, urllib.request.HTTPSHandler(context=broker_tls))
    hosts = {f"localhost:{port}", f"127.0.0.1:{port}"}
    origins = {f"http://{h}" for h in hosts}

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, fmt: str, *args) -> None:
            pass

        def reply(self, status: int, body: bytes, content_type: str, cache: str = "no-store") -> None:
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", cache)
            self.end_headers()
            self.wfile.write(body)

        def error(self, status: int, code: str, detail: str) -> None:
            self.reply(status, json.dumps({"error": code, "detail": detail}).encode(), "application/json")

        def same_page(self) -> bool:
            """The token rides every forwarded call, so only this page may make one: not another site, and not a
            DNS-rebound name that resolves here."""
            return self.headers.get("Host") in hosts and (self.command == "GET" or self.headers.get("Origin") in origins)

        def do_GET(self) -> None:
            path = self.path.split("?", 1)[0]
            if path.startswith("/api/"):
                return self.forward()
            if path == "/whoami":
                return self.reply(200, json.dumps({"actor": actor}).encode(), "application/json")
            if path == "/stub-oauth":
                return self.reply(200, STUB_OAUTH.format(code=f"stub-code-{secrets.token_hex(4)}").encode(), TYPES[".html"])
            self.static(path)

        def static(self, path: str) -> None:
            if not (STATIC / "index.html").is_file():
                return self.reply(503, b"web/app is not built: cd web/app && npm ci && npm run build", "text/plain")
            file = (STATIC / path.lstrip("/")).resolve()
            if file.is_relative_to(STATIC) and file.is_file() and file.suffix in TYPES:
                # Hashed bundle names change with every build; index.html never caches.
                cache = "no-store" if file.name == "index.html" else "public, max-age=31536000, immutable"
                return self.reply(200, file.read_bytes(), TYPES[file.suffix], cache)
            if "." in path.rsplit("/", 1)[-1]:
                return self.reply(404, b"not found", "text/plain")
            self.reply(200, (STATIC / "index.html").read_bytes(), TYPES[".html"])  # a client route, e.g. /s/<task>

        def do_POST(self) -> None:
            if self.path.split("?", 1)[0] == "/deposit":
                return self.deposit()
            self.forward()

        def do_PUT(self) -> None:
            self.forward()

        def do_DELETE(self) -> None:
            self.forward()

        def forward(self) -> None:
            if not self.path.startswith("/api/"):
                return self.reply(404, b"not found", "text/plain")
            if not self.same_page():
                return self.error(403, "forbidden", "only the PACO demo page")
            length = int(self.headers.get("Content-Length") or 0)
            body = self.rfile.read(length) if length else None
            path = self.path.removeprefix("/api")
            headers = {"Authorization": f"Bearer {token}", "X-Actor": actor}
            if path.startswith("/v1/admin/"):
                headers["X-Actor-Admin"] = "true"  # the demo acts as the tenant admin for these calls only
            headers |= {h: v for h in FORWARDED if (v := self.headers.get(h))}
            request = urllib.request.Request(api + path, data=body, headers=headers, method=self.command)
            try:
                with opener.open(request, timeout=30) as r:
                    self.reply(r.status, r.read(), r.headers.get("Content-Type", "application/json"))
            except urllib.error.HTTPError as e:
                self.reply(e.code, e.read(), e.headers.get("Content-Type", "application/json"))
            except OSError as e:
                self.error(502, "api_unreachable", str(e))

        def deposit(self) -> None:
            """{ticket, value} to credential-broker's /v1/deposit, as the browser would post it. Never logged."""
            if not self.same_page():
                return self.error(403, "forbidden", "only the PACO demo page")
            length = int(self.headers.get("Content-Length") or 0)
            if not 0 < length <= MAX_DEPOSIT_BYTES:
                return self.error(422, "bad_request", "send {ticket, value}")
            try:
                sent = json.loads(self.rfile.read(length))
                body = json.dumps({"ticket": str(sent["ticket"]), "value": str(sent["value"])}).encode()
            except (ValueError, KeyError, TypeError):
                return self.error(422, "bad_request", "send {ticket, value}")
            request = urllib.request.Request(broker, data=body, headers={"Content-Type": "application/json"}, method="POST")
            try:
                with broker_opener.open(request, timeout=30) as r:
                    self.reply(r.status, r.read(), r.headers.get("Content-Type", "application/json"))
            except urllib.error.HTTPError as e:
                self.reply(e.code, e.read(), e.headers.get("Content-Type", "application/json"))
            except OSError as e:
                hint = "port-forward it: kubectl -n aidlc-system port-forward svc/credential-broker 8083"
                self.error(502, "broker_unreachable", f"{e.__class__.__name__}; {hint}")

    return Handler


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--api", default="http://localhost:8080", help="dispatch-api's public URL")
    parser.add_argument("--token", default="@.local/demo-token", help="the tenant token, or @FILE")
    parser.add_argument("--actor", default="alice", help="who you are; kind trusts it as X-Actor")
    parser.add_argument("--broker", default="https://localhost:8083/v1/deposit", help="credential-broker's deposit URL")
    parser.add_argument("--broker-ca", default=".local/broker-ca.pem", help="the CA that signed the broker's TLS")
    parser.add_argument("--port", type=int, default=8090)
    args = parser.parse_args()
    token = (ROOT / args.token[1:]).read_text().strip() if args.token.startswith("@") else args.token
    broker_ca = ROOT / args.broker_ca
    try:
        server = ThreadingHTTPServer(("127.0.0.1", args.port),
                                     handler(args.api.rstrip("/"), token, args.actor, args.port, args.broker, broker_ca))
    except OSError as exc:
        if exc.errno != errno.EADDRINUSE:
            raise
        raise SystemExit(f"port {args.port} is in use, maybe by another paco_demo.py: stop it, or pass --port") from None
    if not (STATIC / "index.html").is_file():
        print("web/app is not built yet: cd web/app && npm ci && npm run build", flush=True)
    print(f"PACO demo on http://localhost:{args.port} as {args.actor}, API {args.api}", flush=True)
    server.serve_forever()


if __name__ == "__main__":
    main()
