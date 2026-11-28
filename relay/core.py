"""TCP 中继核心。

语义要求（见 README）：

1. 纯字节双向转发，不解析应用载荷。
2. 某一方向读到 EOF（对端 half-close / shutdown(SHUT_WR)）后，
   必须先把该方向已读入的数据全部转完，再向另一侧转达 EOF；
   另一方向不受影响，可以继续传输。
3. 每条连接的每个方向，中继自身在用户态缓存最多 ``BUF_LIMIT``（默认 64 KiB）：
   队列到达上限即暂停读源端（TCP 背压），对端恢复读取后再继续。
4. 任一端异常断开（RST / 未走完 FIN 流程就消失），立即释放两侧连接，
   会话标记 failed 并记录原因，供网页展示。

实现模型：每条会话两个方向，各有一个有界 ``bytearray`` 队列和一个常驻
pump 协程。协议回调只做入队/置位/唤醒，pump 负责写出、转达 EOF 与背压恢复，
从而避免“回调里启停协程”造成的唤醒丢失竞态。
"""

from __future__ import annotations

import asyncio
import logging
import os
import time
import uuid
from dataclasses import dataclass, field
from typing import Optional

DEBUG = os.environ.get("RELAY_DEBUG") == "1"
log = logging.getLogger("relay.core")
if DEBUG:
    logging.basicConfig(level=logging.DEBUG,
                        format="%(asctime)s %(levelname)s %(message)s")

BUF_LIMIT = int(os.environ.get("RELAY_BUF_LIMIT", str(64 * 1024)))
# 每次喂给 transport.write 的最大块，避免一次性写入造成额外突发。
WRITE_CHUNK = 32 * 1024
# 单批 data_received 的最大字节数：与缓存上限同量级，
# 使“队列达上限后再暂停读取”造成的单批超限不超过一个 READ_CHUNK。
READ_CHUNK = BUF_LIMIT
FINISHED_SESSIONS_KEPT = 20


@dataclass
class Direction:
    """一个转发方向的有界队列与状态。"""

    name: str
    buf: bytearray = field(default_factory=bytearray)
    eof: bool = False          # 源端已 half-close
    eof_sent: bool = False     # 已向目的端转达 EOF
    total_bytes: int = 0
    max_buffered: int = 0
    last_activity: float = field(default_factory=time.monotonic)
    wakeup: Optional[asyncio.Event] = None       # 有新数据/EOF/连接建立
    writable: Optional[asyncio.Event] = None     # 目的传输恢复可写
    pump_task: Optional[asyncio.Task] = None

    def snapshot(self) -> dict:
        return {
            "name": self.name,
            "queued": len(self.buf),
            "eof": self.eof,
            "eof_sent": self.eof_sent,
            "total_bytes": self.total_bytes,
            "max_buffered": self.max_buffered,
            "limit": BUF_LIMIT,
        }


class RelaySide(asyncio.Protocol):
    """中继的一侧（client 侧或 center 侧）。"""

    def __init__(self, session: "RelaySession", side_name: str):
        self.session = session
        self.side_name = side_name          # "client" | "center"
        self.transport: Optional[asyncio.Transport] = None
        self.reading_paused = False
        self.fully_closed = False           # 收到过 connection_lost
        self.clean_eof = False              # 先收到过 eof_received 再 lost
        self._paused_writing = False
        # 中继主动 abort 的一侧：其 connection_lost 是连锁反应而非根因。
        self.relay_initiated_abort = False

    @property
    def incoming(self) -> Direction:
        return self.session.dir_client_to_center if self.side_name == "client" \
            else self.session.dir_center_to_client

    def connection_made(self, transport: asyncio.Transport) -> None:
        self.transport = transport
        # 限制单次 recv 大小，使单批 data_received 不超过缓存上限量级，
        # 配合用户态有界队列把单批超限控制在一个 READ_CHUNK 内。
        try:
            transport.max_size = READ_CHUNK  # type: ignore[attr-defined]
        except (AttributeError, TypeError):
            pass
        # 写缓冲高低水位：pause/resume_writing 仅作辅助信号；
        # 真正的背压判定在 data_received 中用 get_write_buffer_size() 做，
        # 不依赖内核 SO_SNDBUF 的具体行为。
        transport.set_write_buffer_limits(
            high=BUF_LIMIT, low=BUF_LIMIT // 2)
        self.session.on_connection_made(self)

    def backpressured(self) -> bool:
        """目的传输是否背压：传输层待写字节达到用户态上限。"""
        if self._paused_writing:
            return True
        return self.transport.get_write_buffer_size() >= BUF_LIMIT

    def data_received(self, data: bytes) -> None:
        half = self.incoming
        half.last_activity = time.monotonic()
        half.total_bytes += len(data)
        dst = self.session.dst_of(half)

        # 队列已有积压，或目的端背压/未就绪：进入用户态有界队列。
        if half.buf or dst is None or not dst.is_writable() \
                or dst.backpressured():
            half.buf.extend(data)
            if len(half.buf) > half.max_buffered:
                half.max_buffered = len(half.buf)
            if DEBUG:
                log.debug("%s 入队 %d (buf=%d)", self.side_name,
                          len(data), len(half.buf))
            self.session.wake(half)
            if not self.reading_paused:
                self.transport.pause_reading()
                self.reading_paused = True
                if DEBUG:
                    log.debug("%s 暂停读取（目的端背压/队列积压）",
                              self.side_name)
            return

        # 快路径：目的传输可写且队列空，直接写出，零队列拷贝。
        try:
            dst.transport.write(data)
        except (RuntimeError, OSError) as exc:
            self.session.fail(f"写 {dst.side_name} 侧失败: {exc!r}")
            return
        # write 可能已使传输缓冲越过高水位，后续数据走慢路径入队。
        if dst.backpressured() and not self.reading_paused:
            self.transport.pause_reading()
            self.reading_paused = True
            if DEBUG:
                log.debug("%s 暂停读取（目的传输达高水位）", self.side_name)

    def eof_received(self) -> bool:
        # 返回 True：保持传输打开，仅 half-close 本侧写方向，
        # 另一方向仍可继续收/发。
        self.clean_eof = True
        half = self.incoming
        half.eof = True
        half.last_activity = time.monotonic()
        if DEBUG:
            log.debug("%s 收到 half-close", self.side_name)
        self.session.wake(half)
        return True

    def pause_writing(self) -> None:
        self._paused_writing = True
        if DEBUG:
            log.debug("%s pause_writing", self.side_name)

    def resume_writing(self) -> None:
        self._paused_writing = False
        if DEBUG:
            log.debug("%s resume_writing", self.side_name)
        # 传输缓冲回落到低水位：标记可写并唤醒对应方向的 pump。
        outgoing = self.session.dir_center_to_client \
            if self.side_name == "client" else self.session.dir_client_to_center
        outgoing.writable.set()
        self.session.wake(outgoing)

    def connection_lost(self, exc: Optional[Exception]) -> None:
        self.fully_closed = True
        self.session.on_connection_lost(self, exc)

    def is_writable(self) -> bool:
        return self.transport is not None and not self.transport.is_closing()


class RelaySession:
    """一条端到端中继会话（两条 TCP 连接、两个方向）。"""

    def __init__(self, registry: "SessionRegistry", sid: str):
        self.registry = registry
        self.id = sid
        self.created_at = time.time()
        self.dir_client_to_center = Direction("client->center")
        self.dir_center_to_client = Direction("center->client")
        # client side 由 RelayServer.build_client_protocol 工厂创建并绑定；
        # pump 通过 dst_of/src_of 动态取用，不依赖构造期实例。
        self.client: Optional[RelaySide] = None
        self.center: Optional[RelaySide] = None
        self.state = "connecting"      # connecting | open | closed | failed
        self.fail_reason: Optional[str] = None
        self.closed_at: Optional[float] = None
        self._tasks: set[asyncio.Task] = set()
        self._finishing = False
        loop = registry.loop
        for half in (self.dir_client_to_center, self.dir_center_to_client):
            half.wakeup = asyncio.Event()
            half.writable = asyncio.Event()
            half.writable.set()   # 初始视为可写
            half.pump_task = loop.create_task(self._pump(half))
            self._tasks.add(half.pump_task)
            half.pump_task.add_done_callback(self._tasks.discard)

    # ---- 生命周期 ----
    def on_connection_made(self, side: RelaySide) -> None:
        if side.side_name == "center":
            self.center = side
            self.state = "open"
            # 中心拨上之前门店可能已发来数据（甚至已 half-close），唤醒 pump。
            self.wake(self.dir_client_to_center)
            self.wake(self.dir_center_to_client)

    def on_connection_lost(self, side: RelaySide,
                           exc: Optional[Exception]) -> None:
        if self.state in ("failed", "closed"):
            self._maybe_finalize()
            return
        # 中继主动 abort 的对侧关闭属于连锁反应，不是故障根因。
        if side.relay_initiated_abort:
            self._maybe_finalize()
            return
        if exc is not None or not side.clean_eof:
            # 异常断开：RST、重置、对端未发 FIN 直接消失。
            self.fail(
                f"{side.side_name} 侧异常断开: "
                f"{repr(exc) if exc else '未收到 FIN 连接即关闭'}"
            )
        else:
            self._maybe_finalize()

    def fail(self, reason: str) -> None:
        if self.state in ("failed", "closed"):
            return
        self.state = "failed"
        self.fail_reason = reason
        self.closed_at = time.time()
        self._abort_both()
        # 唤醒可能在等待的 pump，让其自行退出。
        for half in (self.dir_client_to_center, self.dir_center_to_client):
            if half.wakeup is not None:
                half.wakeup.set()
        for t in list(self._tasks):
            t.cancel()
        self._tasks.clear()
        self.registry.on_session_finished(self)

    def _maybe_finalize(self) -> None:
        if self.state in ("failed", "closed") or self._finishing:
            return
        sides = [self.client] + ([self.center] if self.center else [])
        if not all(s.fully_closed for s in sides):
            return
        self._finishing = True
        self.state = "closed"
        self.closed_at = time.time()
        for t in list(self._tasks):
            t.cancel()
        self._tasks.clear()
        self.registry.on_session_finished(self)

    def _abort_both(self) -> None:
        for side in (self.client, self.center):
            if side is None or side.transport is None:
                continue
            if not side.transport.is_closing():
                try:
                    # 标记为中继主动拆除：随后的 connection_lost 不报根因。
                    side.relay_initiated_abort = True
                    # abort() 立即 RST，不做优雅排空，释放两侧资源。
                    side.transport.abort()
                except Exception:
                    pass

    # ---- 转发 ----
    def dst_of(self, half: Direction) -> Optional[RelaySide]:
        return self.center if half.name == "client->center" else self.client

    def src_of(self, half: Direction) -> Optional[RelaySide]:
        return self.client if half.name == "client->center" else self.center

    def wake(self, half: Direction) -> None:
        if half.wakeup is not None and self.state != "failed":
            half.wakeup.set()

    def _check_complete(self) -> None:
        """两个方向的数据与 half-close 都转达完毕后，优雅拆除两侧连接。

        门店发完即 shutdown(SHUT_WR)、中心回完回执也关闭写方向，
        两端各自只关了一个方向；中继确认双向 EOF 均已转达且队列排空后，
        负责关闭剩余方向，使会话进入正常 closed 收尾。
        """
        if self.state != "open" or self._finishing:
            return
        halves = (self.dir_client_to_center, self.dir_center_to_client)
        if not all(h.eof_sent and not h.buf for h in halves):
            return

        def _close_later() -> None:
            for side in (self.client, self.center):
                if side is not None and side.is_writable():
                    try:
                        # 用 loop 延迟一拍关闭，确保 close 前所有缓冲（含
                        # 最后一个方向的 EOF）都已交付给内核。
                        self.registry.loop.call_soon(
                            lambda s=side: s.transport.close()
                            if s.is_writable() else None)
                    except OSError:
                        pass

        _close_later()

    async def _pump(self, half: Direction) -> None:
        """单方向常驻泵。

        每轮先尝试把能写的都写完（_try_drain 返回是否仍有待办），
        只有在真正无事可做时才清除唤醒位并等待，杜绝忙等与唤醒丢失：
          - 待办存在但目的端背压 → 等 writable（resume_writing 置位）
          - 目的端未就绪/无待办 → 等 wakeup（新数据、EOF、连接建立置位）
        """
        try:
            while self.state not in ("failed", "closed"):
                dst = self.dst_of(half)
                backpressured = (dst is not None and dst.is_writable()
                                 and dst.backpressured())
                if backpressured and self._has_pending(half):
                    # 目的端背压：阻塞等可写，绝不忙等。
                    half.writable.clear()
                    if dst.backpressured():  # 复查竞态
                        if DEBUG:
                            log.debug("pump %s 等待目的端可写", half.name)
                        await half.writable.wait()
                    continue
                # 先尽力排空一轮；返回 True 表示仍有待办。
                if await self._try_drain(half):
                    # 有待办但当下无法推进（目的端未就绪/未连接），
                    # 阻塞等下一次唤醒（连接建立、新数据、EOF）。
                    half.wakeup.clear()
                    if not self._has_pending(half):
                        await half.wakeup.wait()
                    elif dst is not None and dst.is_writable() \
                            and dst.backpressured():
                        half.wakeup.set()  # 下轮走背压阻塞分支
                        continue
                    else:
                        # 目的端缺失或不可写：等连接事件唤醒，不空转。
                        await half.wakeup.wait()
                    continue
                # 本轮已无事：清唤醒位后复查，避免与新事件竞态。
                half.wakeup.clear()
                if self._has_pending(half):
                    half.wakeup.set()
                    continue
                await half.wakeup.wait()
        except asyncio.CancelledError:
            return
        except (ConnectionError, RuntimeError, OSError) as exc:
            self.fail(f"转发 {half.name} 时连接故障: {exc!r}")

    def _has_pending(self, half: Direction) -> bool:
        return bool(half.buf) or (half.eof and not half.eof_sent)

    async def _try_drain(self, half: Direction) -> bool:
        """尽力排空一轮。返回 True 表示仍有待办，False 表示本轮已无事。"""
        dst = self.dst_of(half)
        if dst is None or not dst.is_writable():
            return self._has_pending(half)
        while self.state not in ("failed", "closed"):
            if dst.backpressured():
                return self._has_pending(half)  # 交回外层阻塞等待
            if half.buf:
                chunk = bytes(half.buf[:WRITE_CHUNK])
                del half.buf[: len(chunk)]
                dst.transport.write(chunk)
                half.last_activity = time.monotonic()
                src = self.src_of(half)
                if src is not None and src.reading_paused \
                        and len(half.buf) < BUF_LIMIT:
                    src.transport.resume_reading()
                    src.reading_paused = False
                    if DEBUG:
                        log.debug("%s 恢复读取", src.side_name)
                await asyncio.sleep(0)  # 让背压回调有机会触发
                continue
            # 队列已空：已读数据全部转完后才转达 half-close。
            if half.eof and not half.eof_sent:
                dst.transport.write_eof()
                half.eof_sent = True
                if DEBUG:
                    log.debug("已转达 half-close: %s", half.name)
                self._check_complete()
            return False
        return self._has_pending(half)

    # ---- 观测 ----
    def snapshot(self) -> dict:
        return {
            "id": self.id,
            "state": self.state,
            "fail_reason": self.fail_reason,
            "created_at": self.created_at,
            "closed_at": self.closed_at,
            "directions": {
                "client_to_center": self.dir_client_to_center.snapshot(),
                "center_to_client": self.dir_center_to_client.snapshot(),
            },
            "sides": {
                "client": self._side_snapshot(self.client),
                "center": self._side_snapshot(self.center),
            },
        }

    @staticmethod
    def _side_snapshot(side: Optional[RelaySide]) -> dict:
        if side is None:
            return {"connected": False}
        return {
            "connected": side.transport is not None and not side.fully_closed,
            "reading_paused": side.reading_paused,
            "writing_paused": side._paused_writing,
            "clean_eof": side.clean_eof,
        }


class SessionRegistry:
    """活动会话表 + 最近完成会话留存，供 stats HTTP 接口读取。"""

    def __init__(self, loop: asyncio.AbstractEventLoop):
        self.loop = loop
        self.active: dict[str, RelaySession] = {}
        self.finished: list[RelaySession] = []
        self.total_sessions = 0
        self.total_failed = 0

    def create(self) -> RelaySession:
        sid = uuid.uuid4().hex[:12]
        session = RelaySession(self, sid)
        self.active[sid] = session
        self.total_sessions += 1
        return session

    def on_session_finished(self, session: RelaySession) -> None:
        self.active.pop(session.id, None)
        if session.state == "failed":
            self.total_failed += 1
        self.finished.append(session)
        if len(self.finished) > FINISHED_SESSIONS_KEPT:
            del self.finished[: -FINISHED_SESSIONS_KEPT]

    def stats(self) -> dict:
        return {
            "buf_limit": BUF_LIMIT,
            "total_sessions": self.total_sessions,
            "total_failed": self.total_failed,
            "active": [s.snapshot() for s in self.active.values()],
            "finished": [s.snapshot() for s in reversed(self.finished)],
        }


class RelayServer:
    """监听门店连接：每来一条连接，向中心再拨一条连接并绑定会话。"""

    def __init__(self, registry: SessionRegistry, center_host: str,
                 center_port: int):
        self.registry = registry
        self.center_host = center_host
        self.center_port = center_port

    def build_client_protocol(self) -> RelaySide:
        # asyncio 在工厂返回后立刻对该协议调用 connection_made(transport)。
        session = self.registry.create()
        client_side = RelaySide(session, "client")
        session.client = client_side
        self.registry.loop.create_task(self._connect_center(session))
        return client_side
    async def _connect_center(self, session: RelaySession) -> None:
        try:
            await self.registry.loop.create_connection(
                lambda: RelaySide(session, "center"),
                self.center_host, self.center_port,
            )
        except OSError as exc:
            session.fail(
                f"无法连接中心 {self.center_host}:{self.center_port}: {exc!r}"
            )
