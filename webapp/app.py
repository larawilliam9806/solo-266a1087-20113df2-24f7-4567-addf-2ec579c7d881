"""Flask 联调页：触发试传、实时事件流、中继观测代理。"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
import uuid
from collections import deque
from collections.abc import Iterator

from flask import (
    Flask,
    Response,
    jsonify,
    render_template,
    request,
)

app = Flask(__name__)

RELAY_STATS_URL = os.environ.get(
    "RELAY_STATS_URL", "http://relay:9090")
MAX_EVENTS = 500
JOBS: "dict[str, Job]" = {}
JOBS_LOCK = threading.Lock()

SIZE_CHOICES = (256 * 1024, 1024 * 1024, 4 * 1024 * 1024)


class Job:
    """一次试传任务：封装 uploader 子进程与事件总线。

    - 每条事件带单调递增 seq，只保留最近 MAX_EVENTS 条（满了淘汰最老），
      网页读得再慢也不会反压上传器子进程；
    - 随事件滚动维护状态快照（已发送量、中心确认量、本地摘要、回执、
      错误、最终结果），网页落后到漏看已淘汰事件时凭快照一次恢复。
    """

    def __init__(self, job_id: str, params: dict):
        self.id = job_id
        self.params = params
        self.events: "deque[dict]" = deque(maxlen=MAX_EVENTS)
        self.pushed = 0                 # 已推送事件总数（含已淘汰）
        self.cond = threading.Condition()
        self.finished = False
        self.returncode: int | None = None
        self.started_at = time.time()
        self.ended_at: float | None = None
        self.proc: subprocess.Popen | None = None
        self.state: dict = {
            "total": 0,
            "sent": 0,
            "ack": 0,
            "local_sha256": None,
            "receipt": None,
            "error": None,
            "done": None,
        }

    def push(self, event: dict) -> None:
        event = dict(event)
        event["t"] = round(time.time() - self.started_at, 3)
        with self.cond:
            self.pushed += 1
            event["seq"] = self.pushed
            self.events.append(event)
            self._absorb(event)
            self.cond.notify_all()

    def _absorb(self, event: dict) -> None:
        """把事件折算进状态快照；快照只增不减，绝不回退。"""
        st = self.state
        etype = event.get("type")
        if etype == "prepared":
            st["total"] = event.get("size") or st["total"]
            st["local_sha256"] = event.get("local_sha256") \
                or st["local_sha256"]
        elif etype == "sending":
            st["sent"] = max(st["sent"], int(event.get("sent", 0)))
            st["total"] = event.get("total") or st["total"]
        elif etype == "sent":
            st["sent"] = max(st["sent"], int(event.get("bytes", 0)))
        elif etype == "progress":
            st["ack"] = max(st["ack"], int(event.get("ack", 0)))
            st["total"] = event.get("total") or st["total"]
        elif etype == "receipt":
            st["receipt"] = {
                "sha256": event.get("sha256"),
                "local_sha256": event.get("local_sha256"),
                "size": event.get("size"),
                "digest_match": bool(event.get("digest_match")),
            }
            if event.get("size"):
                st["ack"] = max(st["ack"], int(event["size"]))
        elif etype == "error":
            st["error"] = {
                "stage": event.get("stage"),
                "message": event.get("message", ""),
            }
        elif etype == "store_aborted":
            st["error"] = {
                "stage": "store",
                "message": f"门店在发出 {event.get('at')} 字节后主动 RST"
                           "（模拟异常断开）",
            }
        elif etype == "done":
            st["done"] = {
                "ok": bool(event.get("ok")),
                "reason": event.get("reason"),
            }

    def oldest_seq(self) -> int:
        """当前保留的最老事件 seq；比它小的事件已被淘汰。"""
        return self.pushed - len(self.events) + 1 \
            if self.events else self.pushed + 1

    def snapshot(self) -> dict:
        """状态快照 + 事件游标，供 resync / end / 轮询接口使用。"""
        return {
            "seq": self.pushed,
            "dropped": self.pushed - len(self.events),
            **self.state,
        }

    def finish(self, returncode: int | None) -> None:
        with self.cond:
            self.finished = True
            self.returncode = returncode
            self.ended_at = time.time()
            self.cond.notify_all()


def _run_uploader(job: Job, cmd: list[str]) -> None:
    try:
        job.proc = subprocess.Popen(
            cmd,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            bufsize=1,
            cwd=os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
        )
        assert job.proc.stdout is not None
        for line in job.proc.stdout:
            line = line.strip()
            if not line:
                continue
            try:
                job.push(json.loads(line))
            except json.JSONDecodeError:
                job.push({"type": "uploader_log", "message": line[:300]})
        job.proc.wait()
        job.finish(job.proc.returncode)
    except OSError as exc:
        job.push({"type": "error", "stage": "spawn", "message": repr(exc)})
        job.finish(1)


@app.get("/")
def index() -> str:
    return render_template(
        "index.html",
        sizes=SIZE_CHOICES,
        buf_limit_hint="64 KiB",
    )


@app.post("/api/jobs")
def create_job() -> tuple[Response, int] | Response:
    form = request.get_json(silent=True) or request.form
    try:
        size = int(form.get("size", 1024 * 1024))
        slow_ms = max(0, int(form.get("slow_ms", 0)))
        center_abort_after = max(0, int(form.get("center_abort_after", 0)))
        store_abort_after = max(0, int(form.get("store_abort_after", 0)))
    except (TypeError, ValueError):
        return jsonify({"error": "参数必须为非负整数"}), 400
    if size <= 0 or size > 16 * 1024 * 1024:
        return jsonify({"error": "size 需在 1~16 MiB 之间"}), 400

    job_id = uuid.uuid4().hex[:12]
    params = {
        "size": size,
        "slow_ms": slow_ms,
        "center_abort_after": center_abort_after,
        "store_abort_after": store_abort_after,
    }
    job = Job(job_id, params)
    cmd = [
        sys.executable, "-m", "webapp.uploader",
        "--size", str(size),
        "--slow-ms", str(slow_ms),
        "--center-abort-after", str(center_abort_after),
        "--store-abort-after", str(store_abort_after),
    ]
    relay_host = os.environ.get("RELAY_HOST")
    relay_port = os.environ.get("RELAY_PORT")
    if relay_host:
        cmd += ["--relay-host", relay_host]
    if relay_port:
        cmd += ["--relay-port", relay_port]

    with JOBS_LOCK:
        JOBS[job_id] = job
        if len(JOBS) > 30:
            for old_id in list(JOBS)[:-30]:
                JOBS.pop(old_id, None)
    threading.Thread(target=_run_uploader, args=(job, cmd),
                     daemon=True).start()
    return jsonify({"job_id": job_id, "params": params})


@app.get("/api/jobs/<job_id>")
def get_job(job_id: str) -> Response:
    job = JOBS.get(job_id)
    if job is None:
        return jsonify({"error": "任务不存在"}), 404
    with job.cond:
        events = list(job.events)
        state = job.snapshot()
    return jsonify({
        "job_id": job.id,
        "params": job.params,
        "finished": job.finished,
        "returncode": job.returncode,
        "state": state,
        "events": events,
    })


def _sse(event: str, data: dict, event_id: int | None = None) -> str:
    head = f"id: {event_id}\n" if event_id is not None else ""
    return (f"{head}event: {event}\n"
            f"data: {json.dumps(data, ensure_ascii=False)}\n\n")


def job_event_stream(job: Job,
                     last_event_id: int | None = None) -> Iterator[str]:
    """按 seq 顺序输出一条连接的 SSE 帧。

    - 每条 upload 事件按 seq 逐条投递，恰好一次；
    - 游标落在已淘汰区域（网页落后太多）时，先补一帧 resync 状态快照，
      再从仍保留的最老事件续传；
    - 任务结束后，必须等保留事件全部交付才发 end 停流，
      保证最终结果（回执 / 失败原因）先到达网页。
    """
    next_seq = 1 if last_event_id is None else max(1, last_event_id + 1)
    while True:
        with job.cond:
            resync = None
            if next_seq < job.oldest_seq():
                resync = job.snapshot()
                next_seq = job.oldest_seq()
            batch = [ev for ev in job.events if ev["seq"] >= next_seq]
            if not batch and resync is None and not job.finished:
                # 无新事件：挂起等待，超时后走心跳，绝不忙等。
                job.cond.wait(timeout=15)
                if next_seq < job.oldest_seq():
                    resync = job.snapshot()
                    next_seq = job.oldest_seq()
                batch = [ev for ev in job.events if ev["seq"] >= next_seq]
            finished = job.finished
            returncode = job.returncode
            newest = job.pushed
            end_state = job.snapshot() if finished else None

        if resync is not None:
            # resync 不带 id：重连后仍需从游标处续传保留事件。
            yield _sse("resync", resync)
        for ev in batch:
            next_seq = ev["seq"] + 1
            yield _sse("upload", ev, event_id=ev["seq"])
        if finished and next_seq > newest:
            # 保留事件（含回执/失败原因）已全部交付，才允许停流。
            yield _sse("end", {"returncode": returncode, "state": end_state})
            return
        yield ": keepalive\n\n"


@app.get("/api/jobs/<job_id>/stream")
def stream_job(job_id: str) -> Response:
    job = JOBS.get(job_id)
    if job is None:
        return jsonify({"error": "任务不存在"}), 404
    last_id_raw = request.headers.get("Last-Event-ID")
    try:
        last_event_id = int(last_id_raw) if last_id_raw else None
    except ValueError:
        last_event_id = None

    # 事件流生成器不依赖请求上下文（Last-Event-ID 已提前取出），
    # 可被任意线程安全消费。
    return Response(job_event_stream(job, last_event_id),
                    mimetype="text/event-stream",
                    headers={"Cache-Control": "no-cache",
                             "X-Accel-Buffering": "no"})


@app.get("/api/relay/stats")
def relay_stats() -> Response:
    try:
        with urllib.request.urlopen(
                f"{RELAY_STATS_URL}/stats", timeout=3) as resp:
            payload = json.loads(resp.read().decode())
        return jsonify(payload)
    except (urllib.error.URLError, OSError, json.JSONDecodeError) as exc:
        return jsonify({"error": f"中继 stats 不可达: {exc!r}"}), 502


if __name__ == "__main__":
    app.run(host="0.0.0.0",
            port=int(os.environ.get("WEB_PORT", "8080")),
            threaded=True, debug=False)
