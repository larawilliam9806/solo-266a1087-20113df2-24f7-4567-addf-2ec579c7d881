"""端到端集成测试（仅依赖标准库）。

直接在同一事件循环里拉起 center / relay，再以真实 TCP 连接验证：
  - 正常上传 + half-close + SHA-256 回执
  - 每方向用户态缓存硬上限 64 KiB（慢读场景下观测 max_buffered）
  - 中心慢读导致上传停顿时，发送端仍持续收到反向 progress
  - 中心 / 门店任一端异常断开，会话 failed 且两侧连接被释放
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from center.server import handle_client  # noqa: E402
from common.protocol import (  # noqa: E402
    ControlHeader,
    encode_receipt,
)
from relay.core import (  # noqa: E402
    BUF_LIMIT,
    READ_CHUNK,
    RelayServer,
    RelaySession,
    RelaySide,
    SessionRegistry,
)
from webapp.payload import builtin_log  # noqa: E402


class Harness:
    """在同一 loop 内启动 center 与 relay。"""

    def __init__(self, loop: asyncio.AbstractEventLoop):
        self.loop = loop
        self.registry = SessionRegistry(loop)
        self.center_server = None
        self.relay_server = None
        self.relay_port = 0
        self.center_port = 0

    async def start(self) -> None:
        self.center_server = await asyncio.start_server(
            handle_client, "127.0.0.1", 0)
        self.center_port = self.center_server.sockets[0].getsockname()[1]
        relay = RelayServer(self.registry, "127.0.0.1", self.center_port)
        self.relay_server = await self.loop.create_server(
            relay.build_client_protocol, "127.0.0.1", 0)
        self.relay_port = self.relay_server.sockets[0].getsockname()[1]
    async def stop(self) -> None:
        for srv in (self.relay_server, self.center_server):
            if srv is not None:
                srv.close()
        for srv in (self.relay_server, self.center_server):
            if srv is not None:
                await srv.wait_closed()

    async def open_store(self) -> tuple[asyncio.StreamReader,
                                        asyncio.StreamWriter]:
        return await asyncio.open_connection(
            "127.0.0.1", self.relay_port)


async def read_json_message(reader: asyncio.StreamReader) -> dict:
    line = await reader.readline()
    if not line:
        raise ConnectionError("对端在消息前关闭连接")
    return json.loads(line.decode())


async def pump_upload(writer: asyncio.StreamWriter, payload: bytes,
                      pause_event=None) -> int:
    """写完整包并 half-close；返回等待 drain 的次数（体现背压）。

    把门店侧传输写缓冲高水位调到 16 KiB：当中心慢读、中继对门店侧
    pause_reading 后，门店内核发送缓冲迅速填满，drain() 即确定性阻塞，
    从而可观测“发送等待期间仍持续收到反向 progress”。
    """
    writer.transport.set_write_buffer_limits(high=16 * 1024, low=8 * 1024)
    waits = 0
    view = memoryview(payload)
    sent = 0
    while sent < len(payload):
        writer.write(view[sent:sent + 32 * 1024])
        sent = min(len(payload), sent + 32 * 1024)
        await writer.drain()
        waits += 1
        if pause_event is not None:
            pause_event.set()
    writer.write_eof()
    return waits


async def wait_session_state(registry: SessionRegistry, state: str,
                             timeout: float = 5.0) -> "RelaySession | None":
    """轮询等待指定状态的会话出现，替代固定 sleep 的竞态写法。"""
    deadline = asyncio.get_running_loop().time() + timeout
    while asyncio.get_running_loop().time() < deadline:
        for s in registry.finished:
            if s.state == state:
                return s
        await asyncio.sleep(0.05)
    return None


class RelayE2ETest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.h = Harness(asyncio.get_running_loop())
        await self.h.start()

    async def asyncTearDown(self) -> None:
        await self.h.stop()

    async def test_normal_upload_half_close_and_receipt(self) -> None:
        payload = builtin_log(300 * 1024)
        reader, writer = await self.h.open_store()
        writer.write(ControlHeader(len(payload), 0, 0).encode())
        await pump_upload(writer, payload)

        # 发送方向已 half-close，接收方向仍能读到完整进度与回执。
        last_ack = 0
        while True:
            msg = await read_json_message(reader)
            if msg["type"] == "progress":
                self.assertGreaterEqual(msg["ack"], last_ack)
                last_ack = msg["ack"]
            elif msg["type"] == "receipt":
                self.assertEqual(msg["sha256"],
                                 hashlib.sha256(payload).hexdigest())
                self.assertEqual(msg["size"], len(payload))
                break
            else:
                self.fail(f"意外消息: {msg}")
        self.assertEqual(last_ack, len(payload))

        # 中心优雅关闭后，会话整体应正常收尾（轮询等待，避免固定 sleep 竞态）。
        writer.close()
        sess = await wait_session_state(self.h.registry, "closed")
        self.assertIsNotNone(sess, "会话未正常收尾")
        self.assertEqual(
            sess.dir_client_to_center.total_bytes,
            len(ControlHeader(len(payload), 0, 0).encode()) + len(payload))

    async def test_buffer_limit_and_progress_while_center_slow(self) -> None:
        # 2 MiB 包 + 中心每读一段睡 30ms，制造持续慢读与中继背压。
        size = 2 * 1024 * 1024
        payload = builtin_log(size)
        reader, writer = await self.h.open_store()
        writer.write(ControlHeader(size, 30, 0).encode())

        upload = asyncio.create_task(pump_upload(writer, payload))
        t_start = asyncio.get_running_loop().time()

        # 反向 progress 必须持续、独立地到达门店：中心慢读只影响
        # client->center 方向，center->client 的进度通道不受其背压影响。
        progress_count = 0
        last_ack = 0
        first_progress_at: float | None = None
        last_progress_at = 0.0
        while True:
            msg = await read_json_message(reader)
            if msg["type"] == "progress":
                self.assertGreater(msg["ack"], last_ack)
                last_ack = msg["ack"]
                now = asyncio.get_running_loop().time() - t_start
                if first_progress_at is None:
                    first_progress_at = now
                last_progress_at = now
                progress_count += 1
            elif msg["type"] == "receipt":
                self.assertEqual(msg["sha256"],
                                 hashlib.sha256(payload).hexdigest())
                break
            else:
                self.fail(f"意外消息: {msg}")
        await upload

        # 慢读耗时显著（2MiB / 8KiB * 30ms ≈ 7.7s），期间有多条进度，
        # 且首条进度在整体传输远未完成时就到达——证明反向通道不被慢读阻塞。
        self.assertGreater(progress_count, 10)
        self.assertLess(first_progress_at, last_progress_at * 0.5,
                        "首条进度到达过晚，反向通道疑似被慢读阻塞")
        self.assertGreater(last_progress_at, 2.0, "中心慢读未生效，耗时过短")

        # 等会话收尾，检查每方向用户态缓存峰值不超过 64 KiB 硬上限。
        writer.close()
        sess = await wait_session_state(self.h.registry, "closed")
        self.assertIsNotNone(sess, "会话未正常收尾")
        # client->center 经历了慢读背压，用户态队列必须顶到过上限。
        self.assertGreaterEqual(
            sess.dir_client_to_center.max_buffered, BUF_LIMIT - 1,
            "慢读下中继用户态队列未达到 64KiB 上限，背压未生效")
        for half in (sess.dir_client_to_center,
                     sess.dir_center_to_client):
            self.assertLessEqual(
                half.max_buffered, BUF_LIMIT + READ_CHUNK,
                f"{half.name} 缓存峰值 {half.max_buffered} 超过粒度上限")

    async def test_center_abort_marks_session_failed(self) -> None:
        size = 512 * 1024
        payload = builtin_log(size)
        reader, writer = await self.h.open_store()
        writer.write(ControlHeader(size, 0, size // 2).encode())

        await pump_upload(writer, payload)
        # 中心读到一半 RST：readline 最终拿到 EOF 或连接错误。
        with self.assertRaises((ConnectionError, asyncio.IncompleteReadError)):
            while True:
                msg = await read_json_message(reader)
                if msg["type"] != "progress":
                    self.fail(f"意外消息: {msg}")

        sess = await wait_session_state(self.h.registry, "failed")
        self.assertIsNotNone(sess, "中心异常后会话未标记 failed")
        self.assertIn("center", sess.fail_reason)
        # 两侧传输都应已被释放（abort 后处于 closing 状态）。
        self.assertTrue(sess.client.transport.is_closing())
        self.assertTrue(sess.center.transport.is_closing())
        writer.close()

    async def test_store_abort_marks_session_failed(self) -> None:
        size = 512 * 1024
        payload = builtin_log(size)
        reader, writer = await self.h.open_store()
        writer.write(ControlHeader(size, 0, 0).encode())
        # 发出部分数据后门店直接 RST。
        writer.write(payload[: 128 * 1024])
        await writer.drain()
        writer.transport.abort()

        sess = await wait_session_state(self.h.registry, "failed")
        self.assertIsNotNone(sess, "门店异常后会话未标记 failed")
        self.assertIn("client", sess.fail_reason)
        self.assertTrue(sess.center.transport.is_closing())

    async def test_eof_only_after_buffer_drained(self) -> None:
        """half-close 必须在已读数据全部转完后才转达给中心。"""
        size = 256 * 1024
        payload = builtin_log(size)

        # 自写一个“慢中心”：先不读，等客户端 half-close 后再读，
        # 验证它仍能收齐全包并看到 EOF（而非提前收到 EOF）。
        async def slow_center(c_reader, c_writer):
            header = await c_reader.readline()
            h = ControlHeader(*map(int, header.split()[1:]))
            await asyncio.sleep(0.2)  # 让中继先把数据积压起来
            data = await c_reader.readexactly(h.size)
            eof_byte = await c_reader.read(1)  # 必须是 EOF
            self.assertEqual(eof_byte, b"")
            c_writer.write(encode_receipt(
                hashlib.sha256(data).hexdigest(), len(data)))
            await c_writer.drain()
            c_writer.close()

        center_srv = await asyncio.start_server(
            slow_center, "127.0.0.1", 0)
        c_port = center_srv.sockets[0].getsockname()[1]
        reg = SessionRegistry(asyncio.get_running_loop())
        relay = RelayServer(reg, "127.0.0.1", c_port)
        relay_srv = await asyncio.get_running_loop().create_server(
            relay.build_client_protocol, "127.0.0.1", 0)
        r_port = relay_srv.sockets[0].getsockname()[1]

        reader, writer = await asyncio.open_connection("127.0.0.1", r_port)
        writer.write(ControlHeader(size, 0, 0).encode())
        writer.write(payload)
        await writer.drain()
        writer.write_eof()  # 立刻 half-close
        msg = await read_json_message(reader)
        self.assertEqual(msg["type"], "receipt")
        self.assertEqual(msg["sha256"], hashlib.sha256(payload).hexdigest())
        writer.close()
        center_srv.close()
        relay_srv.close()
        await center_srv.wait_closed()
        await relay_srv.wait_closed()

    async def test_relay_fails_fast_when_center_down(self) -> None:
        reg = SessionRegistry(asyncio.get_running_loop())
        # 指向一个保证没人监听的端口。
        relay = RelayServer(reg, "127.0.0.1", 1)
        relay_srv = await asyncio.get_running_loop().create_server(
            relay.build_client_protocol, "127.0.0.1", 0)
        port = relay_srv.sockets[0].getsockname()[1]
        reader, writer = await asyncio.open_connection("127.0.0.1", port)
        writer.write(b"FAULTLOG/1 10 0 0\n0123456789")
        # 中心拨不通 => 中继应 abort 门店侧：读返回 EOF 或连接重置。
        try:
            data = await reader.read()
            self.assertEqual(data, b"")
        except ConnectionError:
            pass  # RST 直接体现为 ConnectionResetError，同样符合“释放连接”
        sess = await wait_session_state(reg, "failed")
        self.assertIsNotNone(sess, "中心不可达时会话未标记 failed")
        relay_srv.close()
        await relay_srv.wait_closed()


class RelayBackpressureUnitTest(unittest.IsolatedAsyncioTestCase):
    """背压暂停/恢复配对的确定性回归测试。

    历史缺陷：快路径写出使目的端越过高水位后，在“空队列”状态下
    pause_reading；而恢复读取只发生在 pump 排空队列时——空队列的
    暂停永远无人恢复，源端永远阻塞在 drain 里（慢读场景下上传死锁）。
    """

    class FakeTransport:
        def __init__(self) -> None:
            self.buf_size = 0
            self.paused = False
            self.resumed = False
            self.writes: list[bytes] = []

        def write(self, data: bytes) -> None:
            self.writes.append(data)
            self.buf_size += len(data)

        def get_write_buffer_size(self) -> int:
            return self.buf_size

        def is_closing(self) -> bool:
            return False

        def pause_reading(self) -> None:
            self.paused = True

        def resume_reading(self) -> None:
            self.resumed = True

        def set_write_buffer_limits(self, high: int, low: int) -> None:
            pass

        def abort(self) -> None:
            pass

    async def test_fast_path_pause_always_gets_resumed(self) -> None:
        loop = asyncio.get_running_loop()
        registry = SessionRegistry(loop)
        session = registry.create()
        client_side = RelaySide(session, "client")
        center_side = RelaySide(session, "center")
        session.client = client_side
        session.center = center_side
        session.state = "open"
        client_t = self.FakeTransport()
        center_t = self.FakeTransport()
        client_side.transport = client_t
        center_side.transport = center_t

        # 目的端缓冲距高水位仅 1 字节：快路径 write 后立刻越限。
        center_t.buf_size = BUF_LIMIT - 1
        client_side.data_received(b"x" * 8)
        # 快路径直接写出，且绝不暂停读取（队列仍为空）。
        self.assertEqual(center_t.writes, [b"x" * 8])
        self.assertFalse(client_t.paused, "空队列时不得暂停读取")
        self.assertFalse(client_side.reading_paused)
        self.assertEqual(len(session.dir_client_to_center.buf), 0)

        # 目的端已背压：下一批数据走慢路径入队，此时（队列非空）才暂停。
        client_side.data_received(b"y" * 8)
        self.assertTrue(client_t.paused)
        self.assertEqual(len(session.dir_client_to_center.buf), 8)

        # 目的端排空缓冲（asyncio 此时会回调 resume_writing）：
        # pump 被唤醒、排空队列后必须恢复源端读取。
        center_t.buf_size = 0
        center_side.resume_writing()
        deadline = loop.time() + 3
        while not client_t.resumed and loop.time() < deadline:
            await asyncio.sleep(0.02)
        self.assertTrue(client_t.resumed, "pump 排空队列后未恢复读取")
        self.assertFalse(client_side.reading_paused)
        self.assertEqual(center_t.writes, [b"x" * 8, b"y" * 8])
        session.fail("test cleanup")


if __name__ == "__main__":
    unittest.main(verbosity=2)
