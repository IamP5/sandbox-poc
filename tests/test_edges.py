import asyncio
import json

import pytest

from aidlc.dispatch.attach import input_counts
from aidlc.egress_proxy import allowed, allowlist, handle, parse_connect


def test_allowlist_comes_from_the_vendor_agents():
    assert allowlist() == (".amazonaws.com", ".kiro.dev")


@pytest.mark.parametrize(("host", "port", "ok"), [
    ("cli.kiro.dev", 443, True),
    ("kiro.dev", 443, True),
    ("q.us-east-1.amazonaws.com", 443, True),
    ("CLI.KIRO.DEV.", 443, True),
    ("cli.kiro.dev", 80, False),
    ("evilkiro.dev", 443, False),
    ("kiro.dev.evil.com", 443, False),
    ("example.com", 443, False),
])
def test_allowed(host, port, ok):
    assert allowed(host, port, allowlist()) is ok


def test_parse_connect():
    assert parse_connect(b"CONNECT cli.kiro.dev:443 HTTP/1.1\r\nHost: x\r\n\r\n") == ("cli.kiro.dev", 443)
    assert parse_connect(b"GET http://example.com/ HTTP/1.1\r\n\r\n") is None
    assert parse_connect(b"garbage") is None


async def test_proxy_refuses_a_host_outside_the_allowlist():
    reader = asyncio.StreamReader()
    reader.feed_data(b"CONNECT example.com:443 HTTP/1.1\r\nHost: example.com\r\n\r\n")
    reader.feed_eof()
    out = bytearray()

    class Writer:
        def write(self, data): out.extend(data)
        async def drain(self): pass
        def close(self): pass
        def get_extra_info(self, _): return ("10.0.0.1", 1)

    await handle(reader, Writer(), allowlist())
    assert out.startswith(b"HTTP/1.1 403")


def test_attach_audits_only_input_sizes():
    assert input_counts(json.dumps({"type": "stdin", "data": "ls -la\n"})) == (7, 1)
    assert input_counts(json.dumps({"type": "resize", "cols": 80, "rows": 24})) == (0, 0)
    assert input_counts(b"\x00echo hi\r") == (8, 1)
    assert input_counts(b"\x01not stdin") == (0, 0)


async def test_agent_gate_reads_deployment_capabilities_not_a_live_gateway(tmp_path):
    from aidlc.dispatch.api import gateway_capabilities

    f = tmp_path / "capabilities.json"
    f.write_text('{"ok": true, "upstreams": {"anthropic_messages": true, "openai_responses": false}, "vendor_keys": {"kiro": false}}')
    health = await gateway_capabilities(str(f))()
    assert health.upstreams["anthropic_messages"] and not health.upstreams["openai_responses"]
    assert (await gateway_capabilities(str(tmp_path / "missing.json"))()).ok is False
