"""中继进程入口。

环境变量：
    RELAY_LISTEN_HOST   门店侧监听地址，默认 0.0.0.0
    RELAY_LISTEN_PORT   门店侧监听端口，默认 9000
    CENTER_HOST         中心地址，默认 center
    CENTER_PORT         中心端口，默认 9100
    RELAY_STATS_PORT    观测 HTTP 端口，默认 9090（/stats、/health）
    RELAY_BUF_LIMIT     每方向用户态缓存上限（字节），默认 65536
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
from typing import Optional

from relay.core import RelayServer, SessionRegistry

log = logging.getLogger("relay")


class StatsHttpProtocol(asyncio.Protocol):
    """极简 HTTP/1.1，仅支持 GET，避免引入第三方依赖。"""

    def __init__(self, registry: SessionRegistry):
        self.registry = registry
        self._buffer = bytearray()
        self.transport: Optional[asyncio.Transport] = None

    def connection_made(self, transport: asyncio.Transport) -> None:
        self.transport = transport

    def data_received(self, data: bytes) -> None:
        self._buffer.extend(data)
        if b"\r\n\r\n" not in self._buffer:
            return
        request_line = bytes(self._buffer).split(b"\r\n", 1)[0].decode(
            "ascii", "replace")
        parts = request_line.split(" ")
        path = parts[1] if len(parts) >= 2 else "/"
        if path == "/health":
            self._respond(200, {"status": "ok"})
        elif path == "/stats":
            self._respond(200, self.registry.stats())
        else:
            self._respond(404, {"error": "not found"})

    def _respond(self, status: int, payload: dict) -> None:
        body = json.dumps(payload, ensure_ascii=False).encode()
        reason = "OK" if status == 200 else "Not Found"
        head = (
            f"HTTP/1.1 {status} {reason}\r\n"
            f"Content-Type: application/json; charset=utf-8\r\n"
            f"Content-Length: {len(body)}\r\n"
            "Connection: close\r\n"
            "\r\n"
        ).encode()
        self.transport.write(head + body)
        self.transport.close()


async def amain() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    loop = asyncio.get_running_loop()
    registry = SessionRegistry(loop)

    listen_host = os.environ.get("RELAY_LISTEN_HOST", "0.0.0.0")
    listen_port = int(os.environ.get("RELAY_LISTEN_PORT", "9000"))
    center_host = os.environ.get("CENTER_HOST", "center")
    center_port = int(os.environ.get("CENTER_PORT", "9100"))
    stats_port = int(os.environ.get("RELAY_STATS_PORT", "9090"))

    server = RelayServer(registry, center_host, center_port)
    tcp_server = await loop.create_server(
        server.build_client_protocol, listen_host, listen_port)
    stats_server = await loop.create_server(
        lambda: StatsHttpProtocol(registry), listen_host, stats_port)

    log.info("中继监听 %s:%s，上游中心 %s:%s，stats 端口 %s，每方向缓存上限 %s",
             listen_host, listen_port, center_host, center_port,
             stats_port, registry.stats()["buf_limit"])
    try:
        await asyncio.gather(tcp_server.serve_forever(),
                             stats_server.serve_forever())
    finally:
        tcp_server.close()
        stats_server.close()


if __name__ == "__main__":
    asyncio.run(amain())
