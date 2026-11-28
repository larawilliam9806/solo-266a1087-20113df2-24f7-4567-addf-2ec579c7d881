"""应用层线协议（明文，仅用于本联调环境）。

门店(store) -> 中心(center) 方向的第一行是控制头，随后是日志包字节流：

    FAULTLOG/1 <size> <slow_ms> <abort_after>\n
    <size> 字节的日志包，随后发送端 half-close 写方向（TCP FIN）

中心 -> 门店 方向是若干条以 \\n 分隔的 JSON 消息：
    {"type":"progress","ack":<已安全读取的字节数>}
    {"type":"receipt","sha256":"<整包十六进制摘要>","size":<字节数>}
    {"type":"error","message":"..."}

控制头中的参数只对中心有意义，中继不解析载荷、不解释控制头，
仅按字节双向搬运并正确转达 half-close。
"""

from __future__ import annotations

import json
from dataclasses import dataclass

MAGIC = b"FAULTLOG/1"
HEADER_TERMINATOR = b"\n"


@dataclass(frozen=True)
class ControlHeader:
    size: int
    slow_ms: int
    abort_after: int  # <=0 表示不主动断开

    def encode(self) -> bytes:
        return b"%s %d %d %d\n" % (
            MAGIC,
            self.size,
            self.slow_ms,
            self.abort_after,
        )


def parse_header(line: bytes) -> ControlHeader:
    parts = line.strip().split(b" ")
    if len(parts) != 4 or parts[0] != MAGIC:
        raise ValueError("非法控制头: %r" % line[:64])
    try:
        size, slow_ms, abort_after = (int(x) for x in parts[1:])
    except ValueError as exc:
        raise ValueError("控制头字段不是整数: %r" % line[:64]) from exc
    if size < 0 or slow_ms < 0 or abort_after < 0:
        raise ValueError("控制头字段不能为负")
    return ControlHeader(size=size, slow_ms=slow_ms, abort_after=abort_after)


def encode_progress(ack: int) -> bytes:
    return (json.dumps({"type": "progress", "ack": ack}, separators=(",", ":"))
            + "\n").encode()


def encode_receipt(sha256: str, size: int) -> bytes:
    return (json.dumps(
        {"type": "receipt", "sha256": sha256, "size": size},
        separators=(",", ":"),
    ) + "\n").encode()


def encode_error(message: str) -> bytes:
    return (json.dumps({"type": "error", "message": message},
                       separators=(",", ":"), ensure_ascii=False)
            + "\n").encode()
