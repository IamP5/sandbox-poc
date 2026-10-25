"""llm-gateway: the sandbox's only path to the LLM. Holds the provider key; sandboxes hold only grants.

Two wire APIs: Anthropic Messages (Claude Code, Copilot BYOK) and OpenAI Responses (Codex). With a
provider's key set it reverse-proxies that API upstream with the grant swapped for the real key.
Without it, it answers with canned responses so the agent CLIs run end to end keyless.
"""
from __future__ import annotations

import json
import os
import uuid
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass
from pathlib import Path

import httpx
from fastapi import FastAPI, Request, Response
from fastapi.responses import JSONResponse, StreamingResponse
from starlette.background import BackgroundTask

from aidlc.contracts import AGENTS, WIRE_PATHS, AgentKind, AuthMode, Credential, GatewayHealth, Wire
from aidlc.grant import AttemptGrant, GrantError, verify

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


def canned_response(model: str) -> dict:
    msg_id = f"msg_stub_{uuid.uuid4().hex[:24]}"
    item = {
        "id": msg_id, "type": "message", "role": "assistant", "status": "completed",
        "content": [{"type": "output_text", "text": CANNED_TEXT, "annotations": []}],
    }
    usage = {
        "input_tokens": 10, "input_tokens_details": {"cached_tokens": 0},
        "output_tokens": 12, "output_tokens_details": {"reasoning_tokens": 0}, "total_tokens": 22,
    }
    return {"id": f"resp_stub_{uuid.uuid4().hex[:24]}", "object": "response", "status": "completed",
            "model": model, "output": [item], "usage": usage}


def canned_response_stream(model: str) -> list[bytes]:
    done = canned_response(model)
    item = done["output"][0]
    started = {**done, "status": "in_progress", "output": [], "usage": None}
    part = {"type": "output_text", "text": "", "annotations": []}
    events = [
        {"type": "response.created", "response": started},
        {"type": "response.in_progress", "response": started},
        {"type": "response.output_item.added", "output_index": 0, "item": {**item, "status": "in_progress", "content": []}},
        {"type": "response.content_part.added", "item_id": item["id"], "output_index": 0, "content_index": 0, "part": part},
        {"type": "response.output_text.delta", "item_id": item["id"], "output_index": 0, "content_index": 0, "delta": CANNED_TEXT},
        {"type": "response.output_text.done", "item_id": item["id"], "output_index": 0, "content_index": 0, "text": CANNED_TEXT},
        {"type": "response.content_part.done", "item_id": item["id"], "output_index": 0, "content_index": 0, "part": item["content"][0]},
        {"type": "response.output_item.done", "output_index": 0, "item": item},
        {"type": "response.completed", "response": done},
    ]
    return [f"event: {e['type']}\ndata: {json.dumps({**e, 'sequence_number': n})}\n\n".encode() for n, e in enumerate(events)]


@dataclass(frozen=True)
class Provider:
    """One upstream wire API. `auth` builds the upstream credential header from the real key."""

    upstream_url: str
    api_key: str | None
    forward_headers: tuple[str, ...]
    auth: Callable[[str], dict[str, str]]


def anthropic(api_key: str | None, upstream_url: str = "https://api.anthropic.com") -> Provider:
    return Provider(upstream_url, api_key, FORWARD_REQUEST_HEADERS, lambda key: {"x-api-key": key})


def openai(api_key: str | None, upstream_url: str = "https://api.openai.com") -> Provider:
    return Provider(upstream_url, api_key, ("content-type", "openai-beta"), lambda key: {"authorization": f"Bearer {key}"})


def route_allowed(grant: AttemptGrant, path: str) -> bool:
    """A grant spends only through its own agent's wire API: a Codex grant cannot call /v1/messages.
    A subscription grant spends nothing here: a seat never uses company keys."""
    return grant.auth is AuthMode.GATEWAY and path in WIRE_PATHS[AGENTS[grant.agent].wire]


def create_app(
    verify_key_pem: bytes,
    api_key: str | None,
    upstream_url: str = "https://api.anthropic.com",
    transport: httpx.AsyncBaseTransport | None = None,
    openai_provider: Provider | None = None,
    vendor_keys: dict[AgentKind, str] | None = None,
    canned_counts_as_available: bool = False,
) -> FastAPI:
    """`canned_counts_as_available`: a keyless test cluster reports its canned upstreams as available,
    so the real agent CLIs can run end to end against canned answers."""
    providers = {"anthropic": anthropic(api_key, upstream_url), "openai": openai_provider or openai(None)}
    vendor_keys = {k: v for k, v in (vendor_keys or {}).items() if v}
    upstreams = {
        name: httpx.AsyncClient(base_url=p.upstream_url, transport=transport, timeout=httpx.Timeout(600, connect=10))
        for name, p in providers.items() if p.api_key
    }

    @asynccontextmanager
    async def lifespan(_: FastAPI) -> AsyncIterator[None]:
        yield
        for client in upstreams.values():
            await client.aclose()

    app = FastAPI(title="aidlc llm-gateway", docs_url=None, redoc_url=None, openapi_url=None, lifespan=lifespan)

    @app.get("/healthz")
    async def healthz() -> dict:
        health = GatewayHealth(
            ok=True,
            upstreams={
                Wire.ANTHROPIC_MESSAGES: api_key is not None or canned_counts_as_available,
                Wire.OPENAI_RESPONSES: providers["openai"].api_key is not None or canned_counts_as_available,
            },
            vendor_keys={k: k in vendor_keys for k, p in AGENTS.items() if p.credential is Credential.VENDOR_KEY},
        )
        return health.model_dump(mode="json")

    @app.get("/v1/vendor-credentials/{agent}")
    async def vendor_credential(agent: str, request: Request) -> Response:
        """The one path a vendor key leaves the gateway: to the runner of an opted-in attempt for that agent."""
        grant = _grant(request)
        if grant is None:
            return _error(401, "authentication_error", "invalid or expired grant")
        if (grant.auth is not AuthMode.GATEWAY or grant.agent.value != agent or not grant.vendor_key
                or AGENTS[grant.agent].credential is not Credential.VENDOR_KEY):
            return _error(403, "permission_error", "this grant may not fetch that vendor key")
        if grant.agent not in vendor_keys:
            return _error(404, "not_found_error", "no vendor key configured")
        return JSONResponse({"api_key": vendor_keys[grant.agent]}, headers={"cache-control": "no-store"})

    def _grant(request: Request) -> AttemptGrant | None:
        token = _grant_token(request)
        try:
            return verify(token, verify_key_pem) if token else None
        except (GrantError, ValueError):
            return None

    @app.post("/v1/messages")
    async def messages(request: Request) -> Response:
        return await handle(request, "anthropic", "/v1/messages")

    @app.post("/v1/messages/count_tokens")
    async def count_tokens(request: Request) -> Response:
        return await handle(request, "anthropic", "/v1/messages/count_tokens")

    @app.post("/v1/responses")
    async def responses(request: Request) -> Response:
        return await handle(request, "openai", "/v1/responses")

    async def handle(request: Request, provider: str, path: str) -> Response:
        grant = _grant(request)
        if grant is None:
            return _error(401, "authentication_error", "invalid or expired grant")
        if not route_allowed(grant, path):
            return _error(403, "permission_error", f"agent {grant.agent.value} may not call {path}")
        body = await request.body()
        if provider not in upstreams:
            return _canned(path, body)
        return await _proxy(upstreams[provider], providers[provider], request, path, body)

    async def _proxy(client: httpx.AsyncClient, provider: Provider, request: Request, path: str, body: bytes) -> Response:
        headers = {h: v for h in provider.forward_headers if (v := request.headers.get(h))}
        headers.update(provider.auth(provider.api_key))  # type: ignore[arg-type]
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
        stream, whole = (canned_response_stream, canned_response) if path == "/v1/responses" else (canned_stream, canned_message)
        if req.get("stream"):
            async def chunks() -> AsyncIterator[bytes]:
                for chunk in stream(model):
                    yield chunk
            return StreamingResponse(chunks(), media_type="text/event-stream")
        return JSONResponse(whole(model))

    return app


def app_from_env() -> FastAPI:
    pem = Path(os.environ.get("GRANT_VERIFY_KEY_FILE", "/etc/grant/grant-verify.pem")).read_bytes()
    return create_app(
        verify_key_pem=pem,
        api_key=os.environ.get("ANTHROPIC_API_KEY") or None,
        upstream_url=os.environ.get("UPSTREAM_URL", "https://api.anthropic.com"),
        openai_provider=openai(os.environ.get("OPENAI_API_KEY") or None, os.environ.get("OPENAI_UPSTREAM_URL", "https://api.openai.com")),
        vendor_keys={AgentKind.KIRO: os.environ.get("KIRO_API_KEY", "")},
        canned_counts_as_available=os.environ.get("GATEWAY_CANNED_AVAILABLE") == "true",
    )


if __name__ == "__main__":
    import uvicorn

    uvicorn.run(app_from_env(), host="0.0.0.0", port=int(os.environ.get("PORT", "8080")), log_level="info")
