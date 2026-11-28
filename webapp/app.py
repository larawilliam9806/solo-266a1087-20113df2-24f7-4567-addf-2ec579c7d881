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

from flask import (
    Flask,
    Response,
    jsonify,
    render_template,
    request,
    stream_with_context,
)

app = Flask(__name__)

RELAY_STATS_URL = os.environ.get(
    "RELAY_STATS_URL", "http://relay:9090")
MAX_EVENTS = 500
JOBS: "dict[str, Job]" = {}
JOBS_LOCK = threading.Lock()

SIZE_CHOICES = (256 * 1024, 1024 * 1024, 4 * 1024 * 1024)


class Job:
    """一次试传任务：封装 uploader 子进程与事件总线。"""

    def __init__(self, job_id: str, params: dict):
        self.id = job_id
        self.params = params
        self.events: deque[dict] = deque(maxlen=MAX_EVENTS)
        self.cond = threading.Condition()
        self.finished = False
        self.returncode: int | None = None
        self.started_at = time.time()
        self.ended_at: float | None = None
        self.proc: subprocess.Popen | None = None

    def push(self, event: dict) -> None:
        event = dict(event)
        event["t"] = round(time.time() - self.started_at, 3)
        with self.cond:
            self.events.append(event)
            self.cond.notify_all()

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
    return jsonify({
        "job_id": job.id,
        "params": job.params,
        "finished": job.finished,
        "returncode": job.returncode,
        "events": events,
    })


@app.get("/api/jobs/<job_id>/stream")
def stream_job(job_id: str) -> Response:
    job = JOBS.get(job_id)
    if job is None:
        return jsonify({"error": "任务不存在"}), 404

    @stream_with_context
    def generate():
        sent = 0
        while True:
            with job.cond:
                events = list(job.events)
                if not events and not job.finished:
                    job.cond.wait(timeout=15)
                    events = list(job.events)
            for event in events[sent:]:
                sent += 1
                yield f"event: upload\ndata: {json.dumps(event, ensure_ascii=False)}\n\n"
            if job.finished:
                yield (f"event: end\ndata: {json.dumps({'returncode': job.returncode})}\n\n")
                return
            # 心跳，避免代理空闲断连。
            yield ": keepalive\n\n"

    return Response(generate(), mimetype="text/event-stream",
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
