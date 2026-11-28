"""模拟中心接收端。

协议见 :mod:`common.protocol`：
  - 先读一行控制头 FAULTLOG/1 <size> <slow_ms> <abort_after>
  - 再按 slow_ms 调慢节奏读取 size 字节日志包，每读一段回一条 progress
  - 读到发送端 half-close（EOF）且收齐后，回整包 SHA-256 回执
  - abort_after > 0 时，读到指定字节数后直接 RST，模拟中心异常断开
  - 提前 EOF（包没收全就 FIN）回 error 并断开
"""

from __future__ import annotations

import asyncio
import hashlib
import logging
import os

from common.protocol import (
    encode_error,
    encode_progress,
    encode_receipt,
    parse_header,
)

log = logging.getLogger("center")
READ_CHUNK = 8 * 1024


async def handle_client(reader: asyncio.StreamReader,
                        writer: asyncio.StreamWriter) -> None:
    peer = writer.get_extra_info("peername")
    try:
        line = await reader.readline()
        if not line:
            log.warning("%s 未发送控制头即断开", peer)
            return
        header = parse_header(line)
        log.info("%s 新上传任务 size=%s slow_ms=%s abort_after=%s",
                 peer, header.size, header.slow_ms, header.abort_after)

        digest = hashlib.sha256()
        received = 0
        last_report = 0
        while received < header.size:
            if header.slow_ms:
                # 调慢本地接收端：每个读取窗口睡一会，制造慢读与背压。
                await asyncio.sleep(header.slow_ms / 1000.0)
            want = min(READ_CHUNK, header.size - received)
            chunk = await reader.read(want)
            if not chunk:
                writer.write(encode_error(
                    f"提前 EOF：期望 {header.size} 字节，实收 {received}"))
                await writer.drain()
                log.warning("%s 提前 EOF，实收 %s/%s",
                            peer, received, header.size)
                return
            digest.update(chunk)
            received += len(chunk)
            if 0 < header.abort_after <= received:
                # 模拟中心异常：直接 RST，不发 FIN、不回任何消息。
                log.warning("%s 模拟中心异常断开（读到 %s 字节）",
                            peer, received)
                writer.transport.abort()
                return
            if received - last_report >= READ_CHUNK or received == header.size:
                writer.write(encode_progress(received))
                await writer.drain()
                last_report = received

        # 数据收齐后等待发送端 half-close（门店发完即 shutdown(SHUT_WR)）。
        tail = await reader.read(1)
        if tail:
            writer.write(encode_error("载荷超过声明长度"))
            await writer.drain()
            return

        writer.write(encode_receipt(digest.hexdigest(), received))
        await writer.drain()
        log.info("%s 接收完成 %s 字节 sha256=%s",
                 peer, received, digest.hexdigest())
        # 回执发完再优雅关闭本侧。
        writer.close()
        try:
            await writer.wait_closed()
        except (ConnectionError, OSError):
            pass
    except (ValueError, UnicodeError) as exc:
        log.warning("%s 协议错误: %s", peer, exc)
        try:
            writer.write(encode_error(str(exc)))
            await writer.drain()
        except OSError:
            pass
        writer.close()
    except (ConnectionError, OSError) as exc:
        log.warning("%s 连接故障: %r", peer, exc)
        writer.transport.abort()


async def amain() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    host = os.environ.get("CENTER_LISTEN_HOST", "0.0.0.0")
    port = int(os.environ.get("CENTER_LISTEN_PORT", "9100"))
    server = await asyncio.start_server(handle_client, host, port)
    log.info("中心接收端监听 %s:%s", host, port)
    async with server:
        await server.serve_forever()


if __name__ == "__main__":
    asyncio.run(amain())
