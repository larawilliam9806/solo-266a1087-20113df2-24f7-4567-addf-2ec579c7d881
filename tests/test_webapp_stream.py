"""联调页试传事件流测试。

覆盖语义（对应 README「关键语义与实现保证」第 5 条）：
  - 每次试传只保留最近 500 条事件，网页读得慢不阻塞上传器；
  - 保留中的事件按 seq 逐条投递，每条恰好一次；
  - 网页落后到漏看已淘汰事件时，先发 resync 快照恢复
    （已发送量 / 中心确认量 / 本地摘要 / 回执 / 错误），进度不倒退；
  - 试传结束时先把保留事件（含回执 / 失败原因）交付完，再发 end 停流；
  - 收到回执时事件同时携带两端 SHA-256 与核对结果；
  - 失败时 done 事件携带实际错误原因。

集成测试在同一台机器上拉起真实的 center / relay 子进程，
经 Flask 测试客户端完整走一遍 4 MiB 试传（即联调页内置最大包）。
"""

from __future__ import annotations

import hashlib
import json
import os
import socket
import subprocess
import sys
import tempfile
import threading
import time
import unittest
import urllib.request

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from webapp.app import (  # noqa: E402
    JOBS,
    MAX_EVENTS,
    Job,
    app as flask_app,
    job_event_stream,
)
from webapp.payload import builtin_log  # noqa: E402

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SIZE_4MIB = 4 * 1024 * 1024


def parse_sse(body: str) -> list[dict]:
    """把 SSE 报文解析成帧列表（跳过心跳注释）。"""
    frames = []
    for block in body.split("\n\n"):
        block = block.strip("\n")
        if not block or block.startswith(":"):
            continue
        frame = {"event": None, "data": None, "id": None}
        for line in block.splitlines():
            if line.startswith("event:"):
                frame["event"] = line[len("event:"):].strip()
            elif line.startswith("data:"):
                frame["data"] = json.loads(line[len("data:"):].strip())
            elif line.startswith("id:"):
                frame["id"] = int(line[len("id:"):].strip())
        frames.append(frame)
    return frames


def make_4mib_job() -> tuple[Job, str]:
    """构造一个已结束的 4 MiB 试传任务（646 条事件，超过 500 保留上限）。"""
    job = Job("fake4mib", {})
    digest = hashlib.sha256(builtin_log(SIZE_4MIB)).hexdigest()
    job.push({"type": "prepared", "size": SIZE_4MIB, "local_sha256": digest})
    job.push({"type": "connecting"})
    job.push({"type": "connected"})
    sent = 0
    while sent < SIZE_4MIB:
        sent = min(SIZE_4MIB, sent + 32 * 1024)
        job.push({"type": "sending", "sent": sent, "total": SIZE_4MIB})
    job.push({"type": "sent", "half_closed": True, "bytes": SIZE_4MIB})
    ack = 0
    while ack < SIZE_4MIB:
        ack = min(SIZE_4MIB, ack + 8 * 1024)
        job.push({"type": "progress", "ack": ack, "total": SIZE_4MIB})
    job.push({"type": "receipt", "sha256": digest, "local_sha256": digest,
              "size": SIZE_4MIB, "digest_match": True})
    job.push({"type": "done", "ok": True})
    job.finish(0)
    return job, digest


def upload_frames(frames: list[dict]) -> list[dict]:
    return [f for f in frames if f["event"] == "upload"]


class JobEventStreamTest(unittest.TestCase):
    """纯内存的事件流单元测试。"""

    def test_in_order_exactly_once_when_retained(self) -> None:
        job = Job("t", {})
        for i in range(10):
            job.push({"type": "sending", "sent": i + 1, "total": 10})
        job.push({"type": "done", "ok": True})
        job.finish(0)

        frames = parse_sse("".join(job_event_stream(job)))
        uploads = upload_frames(frames)
        self.assertEqual([f["data"]["seq"] for f in uploads],
                         list(range(1, 12)))
        # 每条事件的 SSE id 即其 seq，供断线重连续传。
        self.assertEqual([f["id"] for f in uploads], list(range(1, 12)))
        self.assertEqual(frames[0]["event"], "upload")
        self.assertNotIn("resync", {f["event"] for f in frames})
        self.assertEqual(frames[-1]["event"], "end")
        self.assertEqual(frames[-1]["data"]["returncode"], 0)

    def test_resync_when_events_evicted(self) -> None:
        """网页落后到漏掉已淘汰事件：先 resync 恢复状态，再续传保留事件。"""
        job, digest = make_4mib_job()
        self.assertEqual(job.pushed, 646)
        self.assertEqual(len(job.events), MAX_EVENTS)

        frames = parse_sse("".join(job_event_stream(job)))
        self.assertEqual(frames[0]["event"], "resync")
        snap = frames[0]["data"]
        # 快照恢复本次试传的已发送量、中心确认量与本地摘要。
        self.assertEqual(snap["dropped"], 646 - MAX_EVENTS)
        self.assertEqual(snap["sent"], SIZE_4MIB)
        self.assertEqual(snap["ack"], SIZE_4MIB)
        self.assertEqual(snap["local_sha256"], digest)
        self.assertEqual(snap["receipt"]["sha256"], digest)
        self.assertTrue(snap["receipt"]["digest_match"])
        self.assertTrue(snap["done"]["ok"])

        # 保留的 500 条事件仍按序逐条到达，每条恰好一次。
        uploads = upload_frames(frames)
        self.assertEqual(len(uploads), MAX_EVENTS)
        self.assertEqual([f["data"]["seq"] for f in uploads],
                         list(range(646 - MAX_EVENTS + 1, 647)))
        # 回执与最终结果在保留事件内，且 end 在它们之后。
        types = [f["data"]["type"] for f in uploads]
        self.assertIn("receipt", types)
        self.assertIn("done", types)
        self.assertLess(types.index("receipt"), types.index("done"))
        self.assertEqual(frames[-1]["event"], "end")
        self.assertTrue(frames[-1]["data"]["state"]["done"]["ok"])

    def test_last_event_id_resume(self) -> None:
        job, _ = make_4mib_job()
        # 游标仍在保留范围内：直接续传，不补快照。
        frames = parse_sse("".join(job_event_stream(job, last_event_id=600)))
        self.assertNotIn("resync", {f["event"] for f in frames})
        uploads = upload_frames(frames)
        self.assertEqual([f["data"]["seq"] for f in uploads],
                         list(range(601, 647)))
        self.assertEqual(frames[-1]["event"], "end")
        # 游标落在已淘汰区域：先补快照再续传。
        frames = parse_sse("".join(job_event_stream(job, last_event_id=100)))
        self.assertEqual(frames[0]["event"], "resync")
        uploads = upload_frames(frames)
        self.assertEqual(uploads[0]["data"]["seq"], 646 - MAX_EVENTS + 1)
        self.assertEqual(frames[-1]["event"], "end")

    def test_end_waits_for_events_pushed_before_finish(self) -> None:
        """结束时网页还在读前一批：保留事件（含最终结果）全部交付后才停流。"""
        job = Job("t", {})
        job.push({"type": "sending", "sent": 1, "total": 3})
        job.push({"type": "sending", "sent": 2, "total": 3})
        gen = job_event_stream(job)
        first = next(gen)  # 网页只读走了第 1 条
        # 上传器此刻收尾：回执与 done 在网页读取期间才推送。
        job.push({"type": "sending", "sent": 3, "total": 3})
        job.push({"type": "receipt", "sha256": "x", "local_sha256": "x",
                  "size": 3, "digest_match": True})
        job.push({"type": "done", "ok": True})
        job.finish(0)
        frames = parse_sse(first + "".join(gen))

        uploads = upload_frames(frames)
        self.assertEqual([f["data"]["seq"] for f in uploads], [1, 2, 3, 4, 5])
        self.assertEqual(uploads[-1]["data"]["type"], "done")
        # end 必须是最后一帧，且携带最终状态。
        self.assertEqual(frames[-1]["event"], "end")
        self.assertTrue(frames[-1]["data"]["state"]["done"]["ok"])
        self.assertTrue(
            frames[-1]["data"]["state"]["receipt"]["digest_match"])

    def test_live_stream_follows_producer(self) -> None:
        """事件边产生边消费：等待-唤醒路径不重不漏。"""
        job = Job("t", {})
        count = 50

        def produce() -> None:
            for i in range(count):
                job.push({"type": "sending", "sent": i + 1, "total": count})
                time.sleep(0.005)
            job.push({"type": "done", "ok": True})
            job.finish(0)

        t = threading.Thread(target=produce)
        t.start()
        frames = parse_sse("".join(job_event_stream(job)))
        t.join(timeout=10)
        uploads = upload_frames(frames)
        self.assertEqual([f["data"]["seq"] for f in uploads],
                         list(range(1, count + 2)))
        self.assertEqual(frames[-1]["event"], "end")

    def test_bounded_buffer_keeps_last_500_and_never_blocks(self) -> None:
        """没有消费者时推送 2000 条也不阻塞，只保留最近 500 条。"""
        job = Job("t", {})
        for i in range(2000):
            job.push({"type": "progress", "ack": i, "total": 2000})
        self.assertEqual(len(job.events), MAX_EVENTS)
        self.assertEqual(job.pushed, 2000)
        self.assertEqual(job.oldest_seq(), 2000 - MAX_EVENTS + 1)
        self.assertEqual(job.events[0]["seq"], 2000 - MAX_EVENTS + 1)
        self.assertEqual(job.events[-1]["seq"], 2000)

    def test_state_snapshot_never_regresses(self) -> None:
        job = Job("t", {})
        job.push({"type": "sending", "sent": 100, "total": 200})
        job.push({"type": "progress", "ack": 80, "total": 200})
        job.push({"type": "sending", "sent": 40, "total": 200})
        job.push({"type": "progress", "ack": 30, "total": 200})
        self.assertEqual(job.state["sent"], 100)
        self.assertEqual(job.state["ack"], 80)


def free_port() -> int:
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


def wait_for_port(port: int, timeout: float = 10.0) -> None:
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            with socket.create_connection(("127.0.0.1", port), 0.2):
                return
        except OSError:
            time.sleep(0.05)
    raise TimeoutError(f"端口 {port} 未在 {timeout}s 内就绪")


def wait_finished(job: Job, timeout: float = 60.0) -> None:
    deadline = time.time() + timeout
    while time.time() < deadline:
        with job.cond:
            if job.finished:
                return
        time.sleep(0.05)
    raise AssertionError("试传任务未在限时内结束")


def consume_stream(client, job_id: str, timeout: float = 60.0) -> str:
    """在限时内完整消费 SSE 流（防止回归导致测试挂死）。"""
    resp = client.get(f"/api/jobs/{job_id}/stream")
    out: dict[str, str] = {}

    def run() -> None:
        out["body"] = resp.get_data(as_text=True)

    t = threading.Thread(target=run, daemon=True)
    t.start()
    t.join(timeout)
    if t.is_alive():
        raise AssertionError("事件流未在限时内结束（疑似停流逻辑回归）")
    return out["body"]


class WebAppStreamIntegrationTest(unittest.TestCase):
    """真实 center/relay 子进程 + Flask 联调页的端到端事件流测试。"""

    @classmethod
    def setUpClass(cls) -> None:
        cls.center_port = free_port()
        cls.relay_port = free_port()
        cls.stats_port = free_port()
        cls._log = open(os.path.join(tempfile.gettempdir(),
                                     "webapp_stream_test.log"), "w")
        cls.center = subprocess.Popen(
            [sys.executable, "-m", "center"],
            cwd=REPO_ROOT, stdout=cls._log, stderr=subprocess.STDOUT,
            env={**os.environ, "CENTER_LISTEN_HOST": "127.0.0.1",
                 "CENTER_LISTEN_PORT": str(cls.center_port)})
        cls.relay = subprocess.Popen(
            [sys.executable, "-m", "relay"],
            cwd=REPO_ROOT, stdout=cls._log, stderr=subprocess.STDOUT,
            env={**os.environ, "RELAY_LISTEN_HOST": "127.0.0.1",
                 "RELAY_LISTEN_PORT": str(cls.relay_port),
                 "RELAY_STATS_PORT": str(cls.stats_port),
                 "CENTER_HOST": "127.0.0.1",
                 "CENTER_PORT": str(cls.center_port)})
        try:
            wait_for_port(cls.center_port)
            wait_for_port(cls.relay_port)
            wait_for_port(cls.stats_port)
        except Exception:
            cls.tearDownClass()
            raise

    @classmethod
    def tearDownClass(cls) -> None:
        for proc in (cls.relay, cls.center):
            proc.terminate()
        for proc in (cls.relay, cls.center):
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill()
        cls._log.close()

    def setUp(self) -> None:
        self._saved = {k: os.environ.get(k) for k in ("RELAY_HOST",
                                                      "RELAY_PORT")}
        os.environ["RELAY_HOST"] = "127.0.0.1"
        os.environ["RELAY_PORT"] = str(self.relay_port)
        self.client = flask_app.test_client()

    def tearDown(self) -> None:
        for key, value in self._saved.items():
            if value is None:
                os.environ.pop(key, None)
            else:
                os.environ[key] = value

    def create_job(self, **params) -> tuple[str, Job]:
        resp = self.client.post("/api/jobs", json=params)
        self.assertEqual(resp.status_code, 200, resp.get_data(as_text=True))
        job_id = resp.get_json()["job_id"]
        return job_id, JOBS[job_id]

    def test_4mib_upload_consumed_after_finish(self) -> None:
        """复现网管场景：4 MiB 试传，网页（流消费者）严重落后。

        事件总数超过 500 保留上限，消费开始前任务已结束：
        流必须先 resync 恢复最终状态，再交付保留事件，最后才停流。
        """
        job_id, job = self.create_job(size=SIZE_4MIB, slow_ms=0,
                                      center_abort_after=0,
                                      store_abort_after=0)
        wait_finished(job)
        self.assertEqual(job.returncode, 0)
        self.assertGreater(job.pushed, MAX_EVENTS)

        frames = parse_sse(consume_stream(self.client, job_id))
        self.assertEqual(frames[0]["event"], "resync")
        snap = frames[0]["data"]
        digest = hashlib.sha256(builtin_log(SIZE_4MIB)).hexdigest()
        # 恢复本次试传的已发送量、中心确认量与本地摘要。
        self.assertEqual(snap["sent"], SIZE_4MIB)
        self.assertEqual(snap["ack"], SIZE_4MIB)
        self.assertEqual(snap["local_sha256"], digest)
        # 回执携带两端 SHA-256 与核对结果。
        self.assertEqual(snap["receipt"]["sha256"], digest)
        self.assertEqual(snap["receipt"]["local_sha256"], digest)
        self.assertTrue(snap["receipt"]["digest_match"])
        self.assertTrue(snap["done"]["ok"])

        uploads = upload_frames(frames)
        self.assertEqual(len(uploads), MAX_EVENTS)
        seqs = [f["data"]["seq"] for f in uploads]
        self.assertEqual(seqs, list(range(seqs[0], seqs[0] + MAX_EVENTS)))
        receipt = next(f for f in uploads
                       if f["data"]["type"] == "receipt")
        self.assertEqual(receipt["data"]["sha256"], digest)
        self.assertEqual(receipt["data"]["local_sha256"], digest)
        self.assertTrue(receipt["data"]["digest_match"])
        self.assertEqual(uploads[-1]["data"]["type"], "done")
        self.assertEqual(frames[-1]["event"], "end")
        self.assertEqual(frames[-1]["data"]["returncode"], 0)
        self.assertTrue(frames[-1]["data"]["state"]["done"]["ok"])

        # 轮询接口同样能拿到最终状态快照。
        resp = self.client.get(f"/api/jobs/{job_id}")
        state = resp.get_json()["state"]
        self.assertTrue(state["done"]["ok"])
        self.assertEqual(state["sent"], SIZE_4MIB)
        self.assertEqual(state["ack"], SIZE_4MIB)

    def test_live_consume_during_upload(self) -> None:
        """网页实时跟随：事件按 seq 连续到达，回执在停流前显示。"""
        job_id, job = self.create_job(size=1024 * 1024, slow_ms=5,
                                      center_abort_after=0,
                                      store_abort_after=0)
        frames = parse_sse(consume_stream(self.client, job_id))
        wait_finished(job)
        self.assertEqual(job.returncode, 0)

        # 1 MiB 事件量低于保留上限：从头跟到尾，不需要 resync。
        self.assertNotIn("resync", {f["event"] for f in frames})
        uploads = upload_frames(frames)
        seqs = [f["data"]["seq"] for f in uploads]
        self.assertEqual(seqs, list(range(1, len(uploads) + 1)))
        types = [f["data"]["type"] for f in uploads]
        self.assertEqual(types[0], "prepared")
        self.assertLess(types.index("receipt"), types.index("done"))
        self.assertEqual(types[-1], "done")
        self.assertEqual(frames[-1]["event"], "end")
        self.assertTrue(frames[-1]["data"]["state"]["done"]["ok"])

    def test_center_abort_shows_actual_error(self) -> None:
        """中心异常断开：失败时展示实际错误原因，且中继标记会话失败。"""
        job_id, job = self.create_job(size=1024 * 1024, slow_ms=0,
                                      center_abort_after=256 * 1024,
                                      store_abort_after=0)
        wait_finished(job)
        self.assertNotEqual(job.returncode, 0)

        frames = parse_sse(consume_stream(self.client, job_id))
        self.assertEqual(frames[-1]["event"], "end")
        state = frames[-1]["data"]["state"]
        self.assertFalse(state["done"]["ok"])
        # 实际错误原因必须随 done 与状态快照给出。
        self.assertTrue(state["done"]["reason"])
        self.assertIsNotNone(state["error"])
        self.assertTrue(state["error"]["message"])
        error_events = [f["data"] for f in upload_frames(frames)
                        if f["data"]["type"] == "error"]
        self.assertTrue(error_events, "事件流中应包含 error 事件")
        self.assertTrue(error_events[-1]["message"])

        with urllib.request.urlopen(
                f"http://127.0.0.1:{self.stats_port}/stats",
                timeout=3) as resp:
            stats = json.loads(resp.read().decode())
        self.assertGreaterEqual(stats["total_failed"], 1)


if __name__ == "__main__":
    unittest.main(verbosity=2)
