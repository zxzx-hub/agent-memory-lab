const $ = (id) => document.getElementById(id);

const state = { messages: [], logs: [] };

function value(id) { return $(id).value.trim(); }

function contextHeaders() {
  return {
    "Content-Type": "application/json",
    "X-Tenant-ID": value("tenant-id"),
    "X-Principal-ID": value("principal-id"),
    "X-Trace-ID": `front-${Date.now()}`,
  };
}

function apiUrl(path) {
  return `${value("api-base").replace(/\/$/, "")}${path}`;
}

async function request(path, options = {}) {
  const response = await fetch(apiUrl(path), {
    ...options,
    headers: { ...contextHeaders(), ...(options.headers || {}) },
  });
  const payload = await response.json().catch(() => ({}));
  if (!response.ok) throw new Error(payload.detail || payload.error || `HTTP ${response.status}`);
  return payload;
}

function logAction(label, detail, kind = "info") {
  state.logs.unshift({ label, detail, kind, time: new Date().toLocaleTimeString() });
  renderLogs();
}

function renderLogs() {
  const container = $("request-log");
  container.replaceChildren();
  if (!state.logs.length) {
    container.innerHTML = '<div class="empty-state">等待操作。</div>';
    return;
  }
  state.logs.slice(0, 12).forEach((entry) => {
    const row = document.createElement("div");
    row.className = `log-row ${entry.kind}`;
    const time = document.createElement("time"); time.textContent = entry.time;
    const label = document.createElement("strong"); label.textContent = entry.label;
    const detail = document.createElement("span"); detail.textContent = entry.detail;
    row.append(time, label, detail); container.append(row);
  });
}

function renderMessages() {
  const container = $("conversation");
  container.replaceChildren();
  if (!state.messages.length) {
    container.innerHTML = '<div class="empty-state">写入一条消息，开始观察记忆链路。</div>';
    $("event-count").textContent = "0 events"; return;
  }
  state.messages.forEach((message) => {
    const item = document.createElement("article"); item.className = `message ${message.role}`;
    const meta = document.createElement("div"); meta.className = "message-meta";
    meta.textContent = `${message.role === "user" ? "USER" : "SYSTEM"} · ${message.status}`;
    const body = document.createElement("p"); body.textContent = message.content;
    item.append(meta, body); container.append(item);
  });
  $("event-count").textContent = `${state.messages.length} events`;
}

function updateStats(stats = {}) {
  $("stat-events").textContent = stats.events ?? 0;
  $("stat-evidence").textContent = stats.evidence ?? 0;
  $("stat-candidates").textContent = stats.candidates ?? 0;
  $("stat-memories").textContent = stats.active_long_term ?? 0;
  $("stat-jobs").textContent = stats.jobs_pending ?? 0;
}

function showJson(id, valueToShow) {
  $(id).textContent = valueToShow ? JSON.stringify(valueToShow, null, 2) : "暂无数据";
}

function renderMemoryItems(packageData) {
  const container = $("long-term"); container.replaceChildren();
  const groups = [["facts", "FACT", "事实"], ["preferences", "PREFERENCE", "偏好"], ["constraints", "CONSTRAINT", "约束"], ["decisions", "DECISION", "决策"], ["progress", "PROGRESS", "进度"]];
  let count = 0;
  groups.forEach(([key, type, label]) => {
    (packageData?.[key] || []).forEach((item) => {
      count += 1;
      const card = document.createElement("article"); card.className = "memory-card";
      const top = document.createElement("div"); top.className = "memory-card-top";
      const badge = document.createElement("span"); badge.className = "memory-badge"; badge.textContent = label;
      const version = document.createElement("span"); version.textContent = `v${item.version} · ${type}`;
      top.append(badge, version);
      const content = document.createElement("p"); content.textContent = item.content;
      const reason = document.createElement("small"); reason.textContent = `${item.matched_reason} · confidence ${item.confidence}`;
      card.append(top, content, reason); container.append(card);
    });
  });
  if (!count) container.innerHTML = '<div class="empty-state">暂无已治理记忆</div>';
}

function renderContext(result) {
  const packageData = result?.result?.context_package || result?.context_package;
  if (!packageData) return;
  showJson("working-memory", packageData.working_memory);
  showJson("checkpoint", packageData.task_checkpoint);
  renderMemoryItems(packageData);
  const usage = packageData.token_usage;
  $("token-usage").textContent = usage ? `${usage.estimated_tokens} / ${usage.budget} tokens${usage.truncated ? " · 已截断" : ""}` : "尚未读取";
  if (result.stats) updateStats(result.stats);
}

async function refreshStats() {
  const result = await request("/api/stats", { headers: { "Content-Type": "application/json" } });
  updateStats(result);
}

async function readContext() {
  const result = await request("/api/read", {
    method: "POST",
    body: JSON.stringify({ mode: "context", workspace_id: value("workspace-id"), task_id: value("task-id"), query: value("message") || null, token_budget: 1200, top_k: 10 }),
  });
  renderContext(result);
  logAction("读取 Context Package", "working memory、checkpoint 和长期记忆已刷新", "success");
}

async function sendEvent() {
  const content = value("message"); if (!content) return;
  const idempotencyKey = value("idempotency-key") || `front-${Date.now()}`;
  const result = await request("/api/write", {
    method: "POST",
    body: JSON.stringify({ type: "event", workspace_id: value("workspace-id"), task_id: value("task-id"), content, role: "user", idempotency_key: idempotencyKey, force_consolidate: $("force-consolidate").checked }),
  });
  const writeResult = result.result;
  state.messages.push({ role: "user", content, status: writeResult.status }); renderMessages();
  logAction("写入原始事件", `${writeResult.status} · ${writeResult.event_id}`, "success");
  $("message").value = ""; $("idempotency-key").value = ""; await refreshStats();
}

async function runWorker() {
  const result = await request("/api/worker", { method: "POST", body: JSON.stringify({ max_jobs: 20 }) });
  logAction("运行 Worker", `完成 ${result.completed_job_ids.length} 个任务`, "success");
  updateStats(result.stats); await readContext();
}

async function consolidate() {
  const result = await request("/api/consolidate", { method: "POST", body: JSON.stringify({ workspace_id: value("workspace-id"), trigger: "manual" }) });
  const output = result.result.consolidation;
  logAction("Consolidate Once", `${output.evidence.length} evidence · ${output.long_term_candidates.length} candidates`, "success");
  await refreshStats(); await readContext();
}

async function evaluateGC() {
  const result = await request("/api/gc", { method: "POST", body: JSON.stringify({ mode: "evaluate", workspace_id: value("workspace-id") }) });
  const actions = result.result.actions || [];
  const summary = actions.map((item) => `${item.action}: ${item.memory_id}`).join(" · ") || "没有长期记忆需要评估";
  logAction("GC 评估", summary, "info"); updateStats(result.stats);
}

async function checkHealth() {
  try {
    const result = await request("/health", { headers: { "Content-Type": "application/json" } });
    $("health-dot").className = "online"; $("health-text").textContent = `${result.service} 已连接`;
    logAction("检查 API", "服务正常", "success"); await refreshStats();
  } catch (error) {
    $("health-dot").className = "offline"; $("health-text").textContent = "API 未连接";
    logAction("检查 API", error.message, "error");
  }
}

function bind(id, handler) {
  $(id).addEventListener("click", async () => {
    try { await handler(); } catch (error) { logAction("操作失败", error.message, "error"); }
  });
}

bind("health-button", checkHealth); bind("send-button", sendEvent); bind("worker-button", runWorker);
bind("consolidate-button", consolidate); bind("read-button", readContext); bind("gc-button", evaluateGC);
$("clear-log-button").addEventListener("click", () => { state.logs = []; renderLogs(); });
$("message").addEventListener("keydown", (event) => {
  if (event.key === "Enter" && !event.shiftKey) { event.preventDefault(); $("send-button").click(); }
});

renderMessages(); renderLogs(); checkHealth();
