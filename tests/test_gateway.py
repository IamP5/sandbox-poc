import json
import time

import httpx
import pytest

from aidlc.contracts import AgentKind, AuthMode
from aidlc.gateway.app import CANNED_COMMAND, CANNED_TEXT, create_app, openai
from aidlc.grant import AttemptGrant, new_keypair, sign

PRIV, PUB = new_keypair()
OTHER_PRIV, _ = new_keypair()
REAL_KEY = "sk-ant-real-key"


def grant_token(priv: bytes = PRIV, exp_in: int = 600, agent: AgentKind = AgentKind.CLAUDE_CODE, vendor_key: bool = False,
                auth: AuthMode = AuthMode.GATEWAY) -> str:
    g = AttemptGrant(task_id="t1", attempt_no=1, sandbox_id="sb-1", tenant="acme", agent=agent, vendor_key=vendor_key,
                     auth=auth, max_budget_usd=5, exp=int(time.time()) + exp_in)
    return sign(g, priv)


def client_for(app) -> httpx.AsyncClient:
    return httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://gw")


BODY = {"model": "claude-sonnet-5-5", "max_tokens": 16, "messages": [{"role": "user", "content": "hi"}]}


@pytest.mark.parametrize(
    "headers",
    [
        {},
        {"x-api-key": "garbage"},
        {"x-api-key": grant_token(OTHER_PRIV)},
        {"x-api-key": grant_token(exp_in=-10)},
        {"authorization": "Bearer nope.nope"},
    ],
    ids=["missing", "garbage", "wrong-signer", "expired", "bad-bearer"],
)
async def test_rejects_bad_grant(headers):
    async with client_for(create_app(PUB, api_key=None)) as c:
        resp = await c.post("/v1/messages", json=BODY, headers=headers)
    assert resp.status_code == 401
    assert resp.json()["error"]["type"] == "authentication_error"


async def test_healthz_reports_claude_availability():
    async with client_for(create_app(PUB, api_key=None)) as c:
        assert (await c.get("/healthz")).json() == {
            "ok": True, "upstreams": {"anthropic_messages": False, "openai_responses": False}, "vendor_keys": {"kiro": False}}
    async with client_for(create_app(PUB, api_key=REAL_KEY, vendor_keys={AgentKind.KIRO: "ksk_x"})) as c:
        assert (await c.get("/healthz")).json() == {
            "ok": True, "upstreams": {"anthropic_messages": True, "openai_responses": False}, "vendor_keys": {"kiro": True}}


async def test_canned_mode_reports_upstreams_available_but_never_vendor_keys():
    async with client_for(create_app(PUB, api_key=None, canned_counts_as_available=True)) as c:
        health = (await c.get("/healthz")).json()
    assert health["upstreams"] == {"anthropic_messages": True, "openai_responses": True}
    assert health["vendor_keys"] == {"kiro": False}


async def test_canned_json_without_key_accepts_bearer_or_x_api_key():
    async with client_for(create_app(PUB, api_key=None)) as c:
        for headers in ({"x-api-key": grant_token()}, {"authorization": f"Bearer {grant_token()}"}):
            resp = await c.post("/v1/messages", json=BODY, headers=headers)
            assert resp.status_code == 200
            msg = resp.json()
            assert msg["type"] == "message" and msg["role"] == "assistant"
            assert msg["model"] == "claude-sonnet-5-5"
            assert msg["content"] == [{"type": "text", "text": CANNED_TEXT}]
            assert msg["stop_reason"] == "end_turn"


async def test_canned_sse_stream_without_key():
    async with client_for(create_app(PUB, api_key=None)) as c:
        resp = await c.post("/v1/messages", json={**BODY, "stream": True}, headers={"x-api-key": grant_token()})
    assert resp.status_code == 200
    assert resp.headers["content-type"].startswith("text/event-stream")
    frames = [f for f in resp.text.split("\n\n") if f]
    names = [f.split("\n")[0].removeprefix("event: ") for f in frames]
    assert names[0] == "message_start" and names[-1] == "message_stop"
    deltas = [json.loads(f.split("data: ", 1)[1]) for f in frames if f.startswith("event: content_block_delta")]
    assert "".join(d["delta"]["text"] for d in deltas) == CANNED_TEXT


async def test_canned_count_tokens():
    async with client_for(create_app(PUB, api_key=None)) as c:
        resp = await c.post("/v1/messages/count_tokens", json=BODY, headers={"x-api-key": grant_token()})
    assert resp.status_code == 200 and resp.json()["input_tokens"] > 0


async def test_proxy_swaps_grant_for_real_key_and_streams_through():
    seen: list[httpx.Request] = []
    sse = b"event: message_start\ndata: {}\n\nevent: message_stop\ndata: {}\n\n"

    def upstream(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return httpx.Response(200, stream=httpx.ByteStream(sse), headers={"content-type": "text/event-stream", "request-id": "req_1"})

    app = create_app(PUB, api_key=REAL_KEY, upstream_url="https://upstream.test", transport=httpx.MockTransport(upstream))
    grant = grant_token()
    headers = {
        "authorization": f"Bearer {grant}",
        "anthropic-version": "2023-06-01",
        "anthropic-beta": "some-beta-2026",
        "x-unrelated": "dropped",
    }
    async with client_for(app) as c:
        resp = await c.post("/v1/messages", json={**BODY, "stream": True}, headers=headers)

    assert resp.status_code == 200
    assert resp.content == sse
    assert resp.headers["request-id"] == "req_1"
    [req] = seen
    assert req.url == "https://upstream.test/v1/messages"
    assert req.headers["x-api-key"] == REAL_KEY
    assert "authorization" not in req.headers
    assert req.headers["anthropic-version"] == "2023-06-01"
    assert req.headers["anthropic-beta"] == "some-beta-2026"
    assert "x-unrelated" not in req.headers
    assert grant not in json.dumps(dict(req.headers))
    assert json.loads(req.content)["stream"] is True


async def test_proxy_passes_upstream_errors_and_count_tokens_path():
    def upstream(request: httpx.Request) -> httpx.Response:
        assert request.url.path == "/v1/messages/count_tokens"
        err = json.dumps({"type": "error", "error": {"type": "rate_limit_error"}}).encode()
        return httpx.Response(429, stream=httpx.ByteStream(err), headers={"retry-after": "3"})

    app = create_app(PUB, api_key=REAL_KEY, upstream_url="https://upstream.test", transport=httpx.MockTransport(upstream))
    async with client_for(app) as c:
        resp = await c.post("/v1/messages/count_tokens", json=BODY, headers={"x-api-key": grant_token()})
    assert resp.status_code == 429
    assert resp.headers["retry-after"] == "3"


async def test_proxy_upstream_unreachable_is_502():
    def upstream(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("boom")

    app = create_app(PUB, api_key=REAL_KEY, upstream_url="https://upstream.test", transport=httpx.MockTransport(upstream))
    async with client_for(app) as c:
        resp = await c.post("/v1/messages", json=BODY, headers={"x-api-key": grant_token()})
    assert resp.status_code == 502


RESPONSES_BODY = {"model": "gpt-5.5-codex", "input": [{"role": "user", "content": "hi"}], "stream": True}


async def test_canned_responses_stream_without_key():
    async with client_for(create_app(PUB, api_key=None)) as c:
        resp = await c.post("/v1/responses", json=RESPONSES_BODY, headers={"authorization": f"Bearer {grant_token(agent=AgentKind.CODEX)}"})
    assert resp.status_code == 200
    events = [json.loads(f.split("data: ", 1)[1]) for f in resp.text.split("\n\n") if f]
    assert events[0]["type"] == "response.created" and events[-1]["type"] == "response.completed"
    assert [e["sequence_number"] for e in events] == list(range(len(events)))
    assert "".join(e["delta"] for e in events if e["type"] == "response.output_text.delta") == CANNED_TEXT
    assert events[-1]["response"]["output"][0]["content"][0]["text"] == CANNED_TEXT


async def test_responses_rejects_bad_grant():
    async with client_for(create_app(PUB, api_key=None)) as c:
        resp = await c.post("/v1/responses", json=RESPONSES_BODY, headers={"authorization": "Bearer nope"})
    assert resp.status_code == 401


async def test_openai_proxy_swaps_grant_for_bearer_key():
    seen: list[httpx.Request] = []

    def upstream(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return httpx.Response(200, stream=httpx.ByteStream(b'{"object": "response"}'))

    app = create_app(PUB, api_key=None, transport=httpx.MockTransport(upstream),
                     openai_provider=openai("sk-openai-real", "https://oai.test"))
    grant = grant_token(agent=AgentKind.CODEX)
    async with client_for(app) as c:
        resp = await c.post("/v1/responses", json=RESPONSES_BODY, headers={"authorization": f"Bearer {grant}"})
    assert resp.status_code == 200 and resp.json() == {"object": "response"}
    [req] = seen
    assert req.url == "https://oai.test/v1/responses"
    assert req.headers["authorization"] == "Bearer sk-openai-real"
    assert grant not in json.dumps(dict(req.headers))


@pytest.mark.parametrize(("agent", "path", "status"), [
    (AgentKind.CODEX, "/v1/messages", 403),
    (AgentKind.CLAUDE_CODE, "/v1/responses", 403),
    (AgentKind.COPILOT, "/v1/messages", 200),
    (AgentKind.KIRO, "/v1/messages", 403),
    (AgentKind.STUB, "/v1/messages", 200),
])
async def test_a_grant_spends_only_through_its_agents_wire(agent, path, status):
    body = RESPONSES_BODY if path == "/v1/responses" else BODY
    async with client_for(create_app(PUB, api_key=None)) as c:
        resp = await c.post(path, json=body, headers={"authorization": f"Bearer {grant_token(agent=agent)}"})
    assert resp.status_code == status


async def test_vendor_key_only_for_an_opted_in_grant_of_that_agent():
    app = create_app(PUB, api_key=None, vendor_keys={AgentKind.KIRO: "ksk_real"})
    async with client_for(app) as c:
        ok = await c.get("/v1/vendor-credentials/kiro", headers={"authorization": f"Bearer {grant_token(agent=AgentKind.KIRO, vendor_key=True)}"})
        not_opted = await c.get("/v1/vendor-credentials/kiro", headers={"authorization": f"Bearer {grant_token(agent=AgentKind.KIRO)}"})
        other_agent = await c.get("/v1/vendor-credentials/kiro", headers={"authorization": f"Bearer {grant_token(vendor_key=True)}"})
        no_grant = await c.get("/v1/vendor-credentials/kiro")
    assert ok.status_code == 200 and ok.json() == {"api_key": "ksk_real"} and ok.headers["cache-control"] == "no-store"
    assert (not_opted.status_code, other_agent.status_code, no_grant.status_code) == (403, 403, 401)
    async with client_for(create_app(PUB, api_key=None)) as c:
        missing = await c.get("/v1/vendor-credentials/kiro", headers={"authorization": f"Bearer {grant_token(agent=AgentKind.KIRO, vendor_key=True)}"})
    assert missing.status_code == 404


async def test_a_subscription_grant_spends_no_company_key():
    app = create_app(PUB, api_key=None, vendor_keys={AgentKind.KIRO: "ksk_real"})
    async with client_for(app) as c:
        llm = await c.post("/v1/messages", json=BODY,
                           headers={"authorization": f"Bearer {grant_token(agent=AgentKind.STUB, auth=AuthMode.SUBSCRIPTION)}"})
        key = await c.get("/v1/vendor-credentials/kiro", headers={
            "authorization": f"Bearer {grant_token(agent=AgentKind.KIRO, vendor_key=True, auth=AuthMode.SUBSCRIPTION)}"})
    assert (llm.status_code, key.status_code) == (403, 403)


BASH_TOOL = {"name": "Bash", "input_schema": {"type": "object", "required": ["command"],
                                              "properties": {"command": {"type": "string"}}}}
EXEC_TOOL = {"type": "function", "name": "exec_command", "parameters": {
    "type": "object", "required": ["cmd"], "properties": {
        "cmd": {"type": "string"}, "justification": {"type": "string"},
        "sandbox_permissions": {"type": "string", "enum": ["use_default", "require_escalated"]}}}}


def sse_events(text: str) -> list[dict]:
    return [json.loads(f.split("data: ", 1)[1]) for f in text.split("\n\n") if f]


async def test_canned_marker_asks_for_the_agents_shell_tool_once_then_answers_text():
    ask = {**BODY, "stream": True, "tools": [BASH_TOOL], "messages": [
        {"role": "user", "content": [{"type": "text", "text": "[canned:shell] write it"}]},
        {"role": "system", "content": "a system message after the turn's user message"}]}
    done = {**ask, "messages": [*ask["messages"][:1], {"role": "assistant", "content": [{"type": "tool_use"}]},
                                {"role": "user", "content": [{"type": "tool_result", "content": ""}]}]}
    async with client_for(create_app(PUB, api_key=None)) as c:
        first = await c.post("/v1/messages", json=ask, headers={"x-api-key": grant_token()})
        second = await c.post("/v1/messages", json=done, headers={"x-api-key": grant_token()})
    events = sse_events(first.text)
    block = next(e["content_block"] for e in events if e["type"] == "content_block_start")
    args = json.loads(next(e["delta"]["partial_json"] for e in events if e["type"] == "content_block_delta"))
    assert block["type"] == "tool_use" and block["name"] == "Bash" and args == {"command": CANNED_COMMAND}
    assert next(e for e in events if e["type"] == "message_delta")["delta"]["stop_reason"] == "tool_use"
    assert "".join(e["delta"].get("text", "") for e in sse_events(second.text) if e["type"] == "content_block_delta") \
        == CANNED_TEXT


async def test_canned_marker_on_responses_calls_the_shell_function_as_an_escalation():
    body = {**RESPONSES_BODY, "tools": [EXEC_TOOL],
            "input": [{"type": "message", "role": "user", "content": [{"type": "input_text", "text": "[canned:shell] go"}]}]}
    async with client_for(create_app(PUB, api_key=None)) as c:
        resp = await c.post("/v1/responses", json=body, headers={"authorization": f"Bearer {grant_token(agent=AgentKind.CODEX)}"})
    events = sse_events(resp.text)
    assert [e["sequence_number"] for e in events] == list(range(len(events)))
    [item] = events[-1]["response"]["output"]
    assert item["type"] == "function_call" and item["name"] == "exec_command"
    assert json.loads(item["arguments"]) == {"cmd": CANNED_COMMAND, "sandbox_permissions": "require_escalated",
                                             "justification": "canned: write canned.txt"}
