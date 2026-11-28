"use strict";

const $ = (id) => document.getElementById(id);

const els = {
  form: $("run-form"),
  runBtn: $("run-btn"),
  jobState: $("job-state"),
  jobId: $("job-id"),
  sendFill: $("send-fill"),
  sendPct: $("send-pct"),
  sendDetail: $("send-detail"),
  ackFill: $("ack-fill"),
  ackPct: $("ack-pct"),
  ackDetail: $("ack-detail"),
  receipt: $("receipt-box"),
  rSha: $("r-sha"),
  rLocal: $("r-local"),
  rMatch: $("r-match"),
  rSize: $("r-size"),
  errorBox: $("error-box"),
  eventLog: $("event-log"),
  relayState: $("relay-state"),
  totalSessions: $("total-sessions"),
  totalFailed: $("total-failed"),
  activeCount: $("active-count"),
  relayDetail: $("relay-detail"),
};

let total = 0;
let localSha = "";
let evtSource = null;

function pct(value) {
  if (!total) return "0%";
  return ((value / total) * 100).toFixed(1) + "%";
}

function setBadge(text, cls) {
  els.jobState.textContent = text;
  els.jobState.className = "badge " + (cls || "");
}

function logEvent(ev) {
  const line = document.createElement("div");
  line.className = "ev-" + ev.type;
  line.textContent = `[${ev.t ?? ""}s] ${JSON.stringify(ev, null, 0)}`;
  els.eventLog.appendChild(line);
  els.eventLog.scrollTop = els.eventLog.scrollHeight;
}

function showError(message) {
  els.errorBox.textContent = message;
  els.errorBox.classList.remove("hidden");
}

function handleEvent(ev) {
  logEvent(ev);
  switch (ev.type) {
    case "prepared":
      total = ev.size;
      localSha = ev.local_sha256;
      els.sendDetail.textContent = `0 / ${total} 字节`;
      els.ackDetail.textContent = `0 / ${total} 字节`;
      break;
    case "connecting":
      setBadge("连接中继中…", "run");
      break;
    case "connected":
      setBadge("已连接，上传中…", "run");
      break;
    case "sending":
      els.sendFill.style.width = pct(ev.sent);
      els.sendPct.textContent = pct(ev.sent);
      els.sendDetail.textContent = `${ev.sent} / ${ev.total} 字节`;
      break;
    case "sent":
      els.sendFill.style.width = "100%";
      els.sendPct.textContent = "100%";
      setBadge("发送方向已 half-close，等待回执…", "run");
      break;
    case "progress":
      // 关键观测点：中心慢读导致发送停顿时，这里仍持续增长。
      els.ackFill.style.width = pct(ev.ack);
      els.ackPct.textContent = pct(ev.ack);
      els.ackDetail.textContent = `${ev.ack} / ${ev.total} 字节`;
      break;
    case "receipt":
      els.receipt.classList.remove("hidden");
      els.rSha.textContent = ev.sha256;
      els.rLocal.textContent = localSha;
      els.rSize.textContent = ev.size + " 字节";
      if (ev.digest_match) {
        els.rMatch.textContent = "✔ 一致";
        els.rMatch.className = "match-ok";
      } else {
        els.rMatch.textContent = "✘ 不一致";
        els.rMatch.className = "match-bad";
      }
      els.ackFill.style.width = "100%";
      els.ackPct.textContent = "100%";
      break;
    case "store_aborted":
      showError(`门店在发出 ${ev.at} 字节后主动 RST（模拟异常断开）`);
      break;
    case "error":
      showError(`[${ev.stage || "?"}] ${ev.message}`);
      break;
    case "done":
      if (ev.ok) {
        setBadge("成功：回执已收到且摘要一致", "ok");
      } else {
        setBadge("失败：" + (ev.reason || "连接异常，详见事件流"), "fail");
        if (els.errorBox.classList.contains("hidden")) {
          showError("任务失败，未收到有效回执（中继已释放两侧连接）");
        }
      }
      break;
  }
}

// 任务结束或 SSE 断开后恢复按钮。
function resetView() {
  total = 0;
  localSha = "";
  els.eventLog.innerHTML = "";
  els.receipt.classList.add("hidden");
  els.errorBox.classList.add("hidden");
  els.sendFill.style.width = "0%";
  els.ackFill.style.width = "0%";
  els.sendPct.textContent = "0%";
  els.ackPct.textContent = "0%";
  setBadge("启动中…", "run");
}

els.form.addEventListener("submit", async (e) => {
  e.preventDefault();
  if (evtSource) {
    evtSource.close();
    evtSource = null;
  }
  resetView();
  els.runBtn.disabled = true;

  const data = Object.fromEntries(new FormData(els.form).entries());
  let jobId;
  try {
    const resp = await fetch("/api/jobs", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(data),
    });
    const body = await resp.json();
    if (!resp.ok) throw new Error(body.error || "创建任务失败");
    jobId = body.job_id;
  } catch (err) {
    showError(err.message);
    setBadge("失败", "fail");
    els.runBtn.disabled = false;
    return;
  }
  els.jobId.textContent = "job " + jobId;

  evtSource = new EventSource(`/api/jobs/${jobId}/stream`);
  evtSource.addEventListener("upload", (msg) => {
    handleEvent(JSON.parse(msg.data));
  });
  evtSource.addEventListener("end", () => {
    evtSource.close();
    evtSource = null;
    els.runBtn.disabled = false;
  });
  evtSource.onerror = () => {
    if (evtSource) {
      showError("事件流连接中断");
      evtSource.close();
      evtSource = null;
      els.runBtn.disabled = false;
    }
  };
});

async function pollRelayStats() {
  try {
    const resp = await fetch("/api/relay/stats");
    const stats = await resp.json();
    if (!resp.ok) throw new Error(stats.error || "stats 不可达");
    els.relayState.textContent = "在线";
    els.relayState.className = "badge ok";
    els.totalSessions.textContent = stats.total_sessions;
    els.totalFailed.textContent = stats.total_failed;
    els.activeCount.textContent = stats.active.length;
    const view = {
      buf_limit: stats.buf_limit,
      active: stats.active,
      finished: stats.finished.slice(0, 5),
    };
    els.relayDetail.textContent = JSON.stringify(view, null, 2);
  } catch (err) {
    els.relayState.textContent = "不可达";
    els.relayState.className = "badge fail";
    els.relayDetail.textContent = err.message;
  }
}
pollRelayStats();
setInterval(pollRelayStats, 1000);
