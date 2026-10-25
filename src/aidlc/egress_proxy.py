"""egress-proxy: the only path out of a vendor pool. CONNECT to allowlisted hosts on 443, nothing else.

It tunnels TLS without terminating it, so it never sees a key the agent sends, and it cannot read, add or
swap a header. It listens once per egress profile that has a proxy port in `aidlc.contracts.EGRESS`, with
that profile's hosts as the allowlist, so a pool reaches only its own vendor: an entry starting with "."
matches that domain and its subdomains, any other entry matches exactly.
"""
from __future__ import annotations

import asyncio
import logging
from collections.abc import Mapping

from aidlc.contracts import EGRESS

log = logging.getLogger(__name__)
ALLOWED_PORTS = frozenset({443})
HEADER_LIMIT = 8192


def listeners() -> Mapping[int, tuple[str, ...]]:
    """proxy port -> its allowlist."""
    return {rule.proxy_port: rule.hosts for rule in EGRESS.values() if rule.proxy_port is not None}


def allowed(host: str, port: int, hosts: tuple[str, ...]) -> bool:
    host = host.lower().rstrip(".")
    if port not in ALLOWED_PORTS:
        return False
    return any(host == h or (h.startswith(".") and (host.endswith(h) or host == h[1:])) for h in hosts)


def parse_connect(head: bytes) -> tuple[str, int] | None:
    """'CONNECT host:port HTTP/1.1' -> (host, port); anything else -> None."""
    try:
        method, target, _version = head.split(b"\r\n", 1)[0].decode("ascii").split(" ")
        host, _, port = target.rpartition(":")
        return (host.strip("[]"), int(port)) if method == "CONNECT" and host else None
    except ValueError:
        return None


async def _pipe(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
    try:
        while data := await reader.read(65536):
            writer.write(data)
            await writer.drain()
    except (ConnectionError, asyncio.IncompleteReadError):
        pass
    finally:
        writer.close()


async def handle(reader: asyncio.StreamReader, writer: asyncio.StreamWriter, hosts: tuple[str, ...]) -> None:
    peer = writer.get_extra_info("peername")
    try:
        head = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), 10)
    except (asyncio.IncompleteReadError, asyncio.LimitOverrunError, TimeoutError):
        writer.close()
        return
    target = parse_connect(head)
    if target is None or not allowed(*target, hosts):
        log.info("denied %s -> %s", peer, target)
        writer.write(b"HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\n\r\n")
        await writer.drain()
        writer.close()
        return
    try:
        up_reader, up_writer = await asyncio.wait_for(asyncio.open_connection(*target), 10)
    except (OSError, TimeoutError):
        writer.write(b"HTTP/1.1 502 Bad Gateway\r\nContent-Length: 0\r\n\r\n")
        await writer.drain()
        writer.close()
        return
    log.info("tunnel %s -> %s:%s", peer, *target)
    writer.write(b"HTTP/1.1 200 Connection Established\r\n\r\n")
    await writer.drain()
    await asyncio.gather(_pipe(reader, up_writer), _pipe(up_reader, writer))


async def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    servers = []
    for port, hosts in listeners().items():
        servers.append(await asyncio.start_server(lambda r, w, hosts=hosts: handle(r, w, hosts), "0.0.0.0", port,
                                                  limit=HEADER_LIMIT))
        log.info("egress-proxy :%d allowing %s", port, ", ".join(hosts))
    await asyncio.gather(*(server.serve_forever() for server in servers))


if __name__ == "__main__":
    asyncio.run(main())
