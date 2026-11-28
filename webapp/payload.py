"""内置故障日志包生成。

内容是确定性的（固定种子的 LCG 伪随机字节 + 头部元信息），
因此同 size 多次上传的 SHA-256 完全一致，便于和中心回执核对。
"""

from __future__ import annotations


def builtin_log(size: int) -> bytes:
    """生成 size 字节的确定性内置日志包。"""
    if size <= 0:
        raise ValueError("日志包大小必须为正数")
    state = 0x1234_5678
    out = bytearray()
    header = f"FAULTLOG-BUILTIN size={size}\n".encode()
    out.extend(header)
    # LCG 伪随机字节，仅用于构造可复现的二进制载荷，不承担安全用途。
    while len(out) < size:
        state = (state * 1_103_515_245 + 12345) & 0xFFFF_FFFF
        out.extend(state.to_bytes(4, "little"))
    del out[size:]
    return bytes(out)
