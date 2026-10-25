import asyncio
import json

import pytest

from aidlc.contracts import EGRESS, EgressProfile
from aidlc.dispatch.attach import input_counts
from aidlc.egress_proxy import allowed, handle, listeners, parse_connect

KIRO = EGRESS[EgressProfile.KIRO].hosts


def test_proxy_listens_once_per_vendor_pool_with_its_own_hosts():
    ports = listeners()
    assert ports[3128] == KIRO  # the port company-mode Kiro already uses
    assert len(ports) == len({r.proxy_port for r in EGRESS.values() if r.proxy_port is not None}) == 4


@pytest.mark.parametrize(("host", "port", "ok"), [
    ("cli.kiro.dev", 443, True),
    ("kiro.dev", 443, True),
    ("q.us-east-1.amazonaws.com", 443, True),
    ("CLI.KIRO.DEV.", 443, True),
    ("cli.kiro.dev", 80, False),
    ("evilkiro.dev", 443, False),
    ("kiro.dev.evil.com", 443, False),
    ("example.com", 443, False),
    ("s3.amazonaws.com", 443, False),
    ("q.eu-central-1.amazonaws.com", 443, False),
])
def test_allowed(host, port, ok):
    assert allowed(host, port, KIRO) is ok


@pytest.mark.parametrize(("profile", "host", "ok"), [
    (EgressProfile.ANTHROPIC, "api.anthropic.com", True),
    (EgressProfile.ANTHROPIC, "claude.ai", True),
    (EgressProfile.ANTHROPIC, "api.github.com", False),
    (EgressProfile.ANTHROPIC, "chatgpt.com", False),
    (EgressProfile.OPENAI, "chatgpt.com", True),
    (EgressProfile.OPENAI, "auth.openai.com", True),
    (EgressProfile.OPENAI, "api.openai.com", False),
    (EgressProfile.GITHUB, "api.github.com", True),
    (EgressProfile.GITHUB, "api.individual.githubcopilot.com", True),
    (EgressProfile.GITHUB, "github.com", False),
    (EgressProfile.GITHUB, "api.anthropic.com", False),
])
def test_each_vendor_port_reaches_only_its_vendor(profile, host, ok):
    rule = EGRESS[profile]
    assert allowed(host, 443, listeners()[rule.proxy_port]) is ok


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

    await handle(reader, Writer(), KIRO)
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
