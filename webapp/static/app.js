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
let lastSeq = 0;    // 已处理的最大事件 seq，用于去重（每条只显示一次）
let sentShown = 0;  // 已渲染的本地发送量（单调不减，进度不倒退）
let ackShown = 0;   // 已渲染的中心确认量（单调不减）

function pct(value) {
  if (!total) return "0%";
  return ((value / total) * 100).toFixed(1) + "%";
}

function renderSend() {
  els.sendFill.style.width = pct(sentShown);
  els.sendPct.textContent = pct(sentShown);
  els.sendDetail.textContent = `${sentShown} / ${total} 字节`;
}

function renderAck() {
  els.ackFill.style.width = pct(ackShown);
  els.ackPct.textContent = pct(ackShown);
  els.ackDetail.textContent = `${ackShown} / ${total} 字节`;
}

function setBadge(text, cls) {
  els.jobState.textContent = text;
  els.jobState.className = "badge " + (cls || "");
}

function logLine(text, cls) {
  const line = document.createElement("div");
  line.className = cls || "";
  line.textContent = text;
  els.eventLog.appendChild(line);
  els.eventLog.scrollTop = els.eventLog.scrollHeight;
}

function logEvent(ev) {
  logLine(`[${ev.t ?? ""}s] ${JSON.stringify(ev, null, 0)}`, "ev-" + ev.type);
}

function showError(message) {
  els.errorBox.textContent = message;
  els.errorBox.classList.remove("hidden");
}

function showReceiptView(sha, local, size, match) {
  els.receipt.classList.remove("hidden");
  els.rSha.textContent = sha;
  els.rLocal.textContent = local || localSha;
  els.rSize.textContent = size + " 字节";
  if (match) {
    els.rMatch.textContent = "✔ 一致";
    els.rMatch.className = "match-ok";
  } else {
    els.rMatch.textContent = "✘ 不一致";
    els.rMatch.className = "match-bad";
  }
}

function showDone(done) {
  if (done.ok) {
    setBadge("成功：回执已收到且摘要一致", "ok");
  } else {
    const reason = done.reason || "连接异常，详见事件流";
    setBadge("失败：" + reason, "fail");
    showError(reason);
  }
}

// 状态快照（resync / end 携带）：恢复进度，只增不减。
function applySnapshot(st) {
  if (!st) return;
  if (st.total) total = st.total;
  if (st.local_sha256) localSha = st.local_sha256;
  if (typeof st.sent === "number" && st.sent > sentShown) sentShown = st.sent;
  if (typeof st.ack === "number" && st.ack > ackShown) ackShown = st.ack;
  renderSend();
  renderAck();
  if (st.receipt) {
    showReceiptView(st.receipt.sha256, st.receipt.local_sha256,
                    st.receipt.size, st.receipt.digest_match);
  }
  if (st.error) showError(`[${st.error.stage || "?"}] ${st.error.message}`);
  if (st.done) showDone(st.done);
}

function handleEvent(ev) {
  if (typeof ev.seq === "number") {
    if (ev.seq <= lastSeq) return;  // 已显示过的事件不再重复
    lastSeq = ev.seq;
  }
  logEvent(ev);
  switch (ev.type) {
    case "prepared":
      total = ev.size;
      localSha = ev.local_sha256;
      renderSend();
      renderAck();
      break;
    case "connecting":
      setBadge("连接中继中…", "run");
      break;
    case "connected":
      setBadge("已连接，上传中…", "run");
      break;
    case "sending":
      if (ev.sent > sentShown) sentShown = ev.sent;
      renderSend();
      break;
    case "sent":
      sentShown = Math.max(sentShown, ev.bytes || 0);
      renderSend();
      setBadge("发送方向已 half-close，等待回执…", "run");
      break;
    case "progress":
      // 关键观测点：中心慢读导致发送停顿时，这里仍持续增长。
      if (ev.ack > ackShown) ackShown = ev.ack;
      renderAck();
      break;
    case "receipt":
      if (ev.size) ackShown = Math.max(ackShown, ev.size);
      renderAck();
      showReceiptView(ev.sha256, ev.local_sha256, ev.size, ev.digest_match);
      break;
    case "store_aborted":
      showError(`门店在发出 ${ev.at} 字节后主动 RST（模拟异常断开）`);
      break;
    case "error":
      showError(`[${ev.stage || "?"}] ${ev.message}`);
      break;
    case "done":
      showDone(ev);
      break;
  }
}

// 任务结束或 SSE 断开后恢复按钮。
function resetView() {
  total = 0;
  localSha = "";
  lastSeq = 0;
  sentShown = 0;
  ackShown = 0;
  els.eventLog.innerHTML = "";
  els.receipt.classList.add("hidden");
  els.errorBox.classList.add("hidden");
  renderSend();
  renderAck();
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
  evtSource.addEventListener("resync", (msg) => {
    // 页面落后、部分事件已被淘汰：先恢复最新状态，保留事件随后按序到达。
    const snap = JSON.parse(msg.data);
    logLine(`[resync] 页面落后，已跳过 ${snap.dropped} 条过期事件，` +
            `恢复最新进度（seq ${snap.seq}）`, "ev-resync");
    applySnapshot(snap);
  });
  evtSource.addEventListener("end", (msg) => {
    // 停流前先把最终结果落上界面（回执 / 失败原因）。
    try {
      const data = JSON.parse(msg.data);
      if (data && data.state) applySnapshot(data.state);
    } catch (_) { /* 忽略解析异常，事件已逐条处理过 */ }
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
