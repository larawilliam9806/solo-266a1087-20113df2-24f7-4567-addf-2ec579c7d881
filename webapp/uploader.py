"""门店上传器（可独立以 ``python -m webapp.uploader`` 运行）。

流程严格贴合业务：
  1. 连接中继，写控制头 + 整包字节流；
  2. 发完后 write_eof() 关闭发送方向（half-close），接收方向保持打开；
  3. 持续读取中心经中继回传的 progress / receipt / error 事件；
  4. 收到 receipt 后本地复核 SHA-256，再退出。

stdout 每行输出一个 JSON 事件，Flask 页面实时消费：
  connecting, connected, sending, sent, store_aborted,
  progress, receipt, error, done

receipt 事件同时携带中心回执摘要与本地摘要，done 事件在失败时
携带实际错误原因（reason），网页可直接展示。
"""

from __future__ import annotations

import argparse
import asyncio
import hashlib
import json
import os
import sys

from common.protocol import ControlHeader
from webapp.payload import builtin_log

SEND_CHUNK = 32 * 1024


def emit(event: dict) -> None:
    sys.stdout.write(json.dumps(event, ensure_ascii=False) + "\n")
    sys.stdout.flush()


async def upload(args: argparse.Namespace) -> int:
    payload = builtin_log(args.size)
    local_digest = hashlib.sha256(payload).hexdigest()
    emit({"type": "prepared", "size": len(payload),
          "local_sha256": local_digest})

    last_error: str | None = None

    def fail(stage: str, message: str) -> None:
        nonlocal last_error
        last_error = message
        emit({"type": "error", "stage": stage, "message": message})

    def done(ok: bool, reason: str | None = None) -> None:
        event: dict = {"type": "done", "ok": ok}
        if not ok:
            # 失败时给出实际错误原因，供网页直接展示。
            event["reason"] = reason or last_error or "未知原因"
        emit(event)

    emit({"type": "connecting", "relay_host": args.relay_host,
          "relay_port": args.relay_port})
    try:
        reader, writer = await asyncio.open_connection(
            args.relay_host, args.relay_port)
    except OSError as exc:
        fail("connect",
             f"无法连接中继 {args.relay_host}:{args.relay_port}: {exc!r}")
        done(False)
        return 1
    emit({"type": "connected"})

    try:
        header = ControlHeader(
            size=len(payload),
            slow_ms=args.slow_ms,
            abort_after=args.center_abort_after,
        ).encode()
        writer.write(header)

        sent = 0
        while sent < len(payload):
            chunk = payload[sent:sent + SEND_CHUNK]
            writer.write(chunk)
            sent += len(chunk)
            emit({"type": "sending", "sent": sent, "total": len(payload)})
            # 中继背压时这里会真正等待，从而体现慢读造成的发送停滞。
            await writer.drain()
            if 0 < args.store_abort_after <= sent:
                emit({"type": "store_aborted", "at": sent})
                # 模拟门店异常：直接 RST，不发 FIN。
                writer.transport.abort()
                done(False, f"门店在发出 {sent} 字节后主动 RST（模拟异常断开）")
                return 2

        # 发完即关闭发送方向（half-close），接收方向继续等回执。
        await writer.drain()
        writer.write_eof()
        emit({"type": "sent", "half_closed": True, "bytes": sent})

        got_receipt = False
        async for raw_line in reader:
            line = raw_line.strip()
            if not line:
                continue
            try:
                msg = json.loads(line)
            except json.JSONDecodeError:
                fail("decode", line.decode("utf-8", "replace")[:200])
                continue
            mtype = msg.get("type")
            if mtype == "progress":
                emit({"type": "progress", "ack": msg.get("ack", 0),
                      "total": len(payload)})
            elif mtype == "receipt":
                got_receipt = True
                ok = msg.get("sha256") == local_digest \
                    and msg.get("size") == len(payload)
                emit({"type": "receipt", "sha256": msg.get("sha256"),
                      "local_sha256": local_digest,
                      "size": msg.get("size"), "digest_match": ok})
                break
            elif mtype == "error":
                fail("center", msg.get("message", ""))
                break
            else:
                fail("protocol", f"未知消息: {msg}")
                break

        if not got_receipt:
            # 流被对端提前结束（异常断开等）。
            if writer.is_closing() or reader.at_eof():
                fail("receive", "连接在收到回执前关闭（对端可能异常断开）")
            done(False)
            return 1

        writer.close()
        try:
            await writer.wait_closed()
        except (ConnectionError, OSError):
            pass
        done(True)
        return 0
    except (ConnectionError, OSError) as exc:
        fail("transfer", repr(exc))
        try:
            writer.transport.abort()
        except Exception:
            pass
        done(False)
        return 1


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description="门店故障日志上传器")
    p.add_argument("--relay-host",
                   default=os.environ.get("RELAY_HOST", "relay"))
    p.add_argument("--relay-port",
                   type=int, default=int(os.environ.get("RELAY_PORT", "9000")))
    p.add_argument("--size", type=int, default=1024 * 1024,
                   help="内置日志包大小（字节）")
    p.add_argument("--slow-ms", type=int, default=0,
                   help="让中心每个读取窗口睡眠的毫秒数（调慢接收端）")
    p.add_argument("--center-abort-after", type=int, default=0,
                   help=">0 时中心读到该字节数后 RST（模拟中心异常）")
    p.add_argument("--store-abort-after", type=int, default=0,
                   help=">0 时门店发到该字节数后 RST（模拟门店异常）")
    return p


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        return asyncio.run(upload(args))
    except KeyboardInterrupt:
        emit({"type": "error", "stage": "interrupted", "message": "中断"})
        emit({"type": "done", "ok": False, "reason": "中断"})
        return 130


if __name__ == "__main__":
    raise SystemExit(main())
