"""llm-gateway: the sandbox's only path to the LLM. Holds the provider key; sandboxes hold only grants.

With ANTHROPIC_API_KEY set it reverse-proxies the Messages API to UPSTREAM_URL with the grant swapped
for the real key. Without it, it answers with canned Messages API responses so the stub path runs keyless.
"""
from __future__ import annotations

import json
import os
import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path

import httpx
from fastapi import FastAPI, Request, Response
from fastapi.responses import JSONResponse, StreamingResponse
from starlette.background import BackgroundTask

from aidlc.grant import GrantError, verify

FORWARD_REQUEST_HEADERS = ("anthropic-version", "anthropic-beta", "content-type")
FORWARD_RESPONSE_HEADERS = ("content-type", "request-id", "anthropic-ratelimit-requests-remaining", "retry-after")
CANNED_TEXT = "Stub reply from aidlc llm-gateway (no provider key configured)."


def _grant_token(request: Request) -> str | None:
    if key := request.headers.get("x-api-key"):
        return key
    auth = request.headers.get("authorization", "")
    return auth[7:] if auth.lower().startswith("bearer ") else None


def _error(status: int, type_: str, message: str) -> JSONResponse:
    return JSONResponse({"type": "error", "error": {"type": type_, "message": message}}, status_code=status)


def canned_message(model: str) -> dict:
    return {
        "id": f"msg_stub_{uuid.uuid4().hex[:24]}",
        "type": "message",
        "role": "assistant",
        "model": model,
        "content": [{"type": "text", "text": CANNED_TEXT}],
        "stop_reason": "end_turn",
        "stop_sequence": None,
        "usage": {"input_tokens": 10, "output_tokens": 12},
    }


def canned_stream(model: str) -> list[bytes]:
    msg = canned_message(model)
    start = {**msg, "content": [], "stop_reason": None, "usage": {"input_tokens": 10, "output_tokens": 1}}
    events = [
        ("message_start", {"type": "message_start", "message": start}),
        ("content_block_start", {"type": "content_block_start", "index": 0, "content_block": {"type": "text", "text": ""}}),
        ("ping", {"type": "ping"}),
        ("content_block_delta", {"type": "content_block_delta", "index": 0, "delta": {"type": "text_delta", "text": CANNED_TEXT}}),
        ("content_block_stop", {"type": "content_block_stop", "index": 0}),
        ("message_delta", {"type": "message_delta", "delta": {"stop_reason": "end_turn", "stop_sequence": None}, "usage": {"output_tokens": 12}}),
        ("message_stop", {"type": "message_stop"}),
    ]
    return [f"event: {name}\ndata: {json.dumps(data)}\n\n".encode() for name, data in events]


def create_app(
    verify_key_pem: bytes,
    api_key: str | None,
    upstream_url: str = "https://api.anthropic.com",
    transport: httpx.AsyncBaseTransport | None = None,
) -> FastAPI:
    upstream = httpx.AsyncClient(
        base_url=upstream_url, transport=transport, timeout=httpx.Timeout(600, connect=10)
    ) if api_key else None

    @asynccontextmanager
    async def lifespan(_: FastAPI) -> AsyncIterator[None]:
        yield
        if upstream is not None:
            await upstream.aclose()

    app = FastAPI(title="aidlc llm-gateway", docs_url=None, redoc_url=None, openapi_url=None, lifespan=lifespan)

    @app.get("/healthz")
    async def healthz() -> dict:
        return {"ok": True, "claude": api_key is not None}

    @app.post("/v1/messages")
    async def messages(request: Request) -> Response:
        return await handle(request, "/v1/messages")

    @app.post("/v1/messages/count_tokens")
    async def count_tokens(request: Request) -> Response:
        return await handle(request, "/v1/messages/count_tokens")

    async def handle(request: Request, path: str) -> Response:
        token = _grant_token(request)
        try:
            if token is None:
                raise GrantError("missing grant")
            verify(token, verify_key_pem)
        except (GrantError, ValueError):
            return _error(401, "authentication_error", "invalid or expired grant")
        body = await request.body()
        if upstream is None:
            return _canned(path, body)
        return await _proxy(upstream, request, path, body)

    async def _proxy(client: httpx.AsyncClient, request: Request, path: str, body: bytes) -> Response:
        headers = {h: v for h in FORWARD_REQUEST_HEADERS if (v := request.headers.get(h))}
        headers["x-api-key"] = api_key  # type: ignore[assignment]
        # Identity encoding lets the body pass through byte for byte without re-encoding headers.
        headers["accept-encoding"] = "identity"
        upstream_req = client.build_request("POST", path, content=body, headers=headers, params=request.query_params)
        try:
            resp = await client.send(upstream_req, stream=True)
        except httpx.HTTPError:
            return _error(502, "api_error", "upstream unreachable")
        out_headers = {h: v for h in FORWARD_RESPONSE_HEADERS if (v := resp.headers.get(h))}
        return StreamingResponse(
            resp.aiter_raw(), status_code=resp.status_code, headers=out_headers, background=BackgroundTask(resp.aclose)
        )

    def _canned(path: str, body: bytes) -> Response:
        try:
            req = json.loads(body or b"{}")
        except json.JSONDecodeError:
            return _error(400, "invalid_request_error", "body is not JSON")
        if path.endswith("count_tokens"):
            return JSONResponse({"input_tokens": max(1, len(body) // 4)})
        model = req.get("model", "stub")
        if req.get("stream"):
            async def chunks() -> AsyncIterator[bytes]:
                for chunk in canned_stream(model):
                    yield chunk
            return StreamingResponse(chunks(), media_type="text/event-stream")
        return JSONResponse(canned_message(model))

    return app


def app_from_env() -> FastAPI:
    pem = Path(os.environ.get("GRANT_VERIFY_KEY_FILE", "/etc/grant/grant-verify.pem")).read_bytes()
    return create_app(
        verify_key_pem=pem,
        api_key=os.environ.get("ANTHROPIC_API_KEY") or None,
        upstream_url=os.environ.get("UPSTREAM_URL", "https://api.anthropic.com"),
    )


if __name__ == "__main__":
    import uvicorn

    uvicorn.run(app_from_env(), host="0.0.0.0", port=int(os.environ.get("PORT", "8080")), log_level="info")
