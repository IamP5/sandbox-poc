"""agent-gateway: the sandbox's only route to anything with a credential behind it.
Stateless (grant verified with a public key), so KEDA can scale it 0..N.

  /llm/{path}            -> LLM provider. Verifies grant(scope=llm) from x-api-key, replaces
                            it with the real key from Secret `llm-provider` (optional mount;
                            absent => 503 llm_disabled). Streams responses. Meters spend per
                            grant.att against grant.llm_budget_usd (in-memory per replica in the
                            PoC; Redis/DB counter in prod - see open questions).
  /git/{repo}.git/{path} -> git smart-HTTP upstream for grant.repo. Basic-auth password = grant.
                            upload-pack needs git:read; receive-pack needs git:push AND every
                            ref update in the pkt-line command list must equal grant.push_ref.
                            Upstream credential: PoC static token for the in-cluster git server;
                            prod GitHub App installation token minted per repo, cached < 1 h.
  /healthz

Deliberately NOT here: event/report ingest (sandbox talks to dispatch-api:8081 directly;
a forwarding hop would be a pass-through layer), and general internet egress (prod adds a
CONNECT allowlist proxy for package registries - a separate container in this pod).

Same image as dispatch (python), different entrypoint. httpx.AsyncClient streaming.
"""
from __future__ import annotations

from fastapi import APIRouter, Request
from fastapi.responses import StreamingResponse

router = APIRouter()


@router.api_route("/llm/{path:path}", methods=["GET", "POST"])
async def llm_proxy(path: str, request: Request) -> StreamingResponse:
    raise NotImplementedError


@router.api_route("/git/{repo}.git/{path:path}", methods=["GET", "POST"])
async def git_proxy(repo: str, path: str, request: Request) -> StreamingResponse:
    """TODO: for git-receive-pack, parse the pkt-line command section (old new ref) before
    streaming the packfile; reject if any ref != grant.push_ref."""
    raise NotImplementedError


def parse_receive_pack_refs(head: bytes) -> list[str]:
    """Pure. pkt-line commands -> ref names. Unit-testable against captured git traffic."""
    raise NotImplementedError
