/* ═══════════════════════════════════════════════
   Overstats Monitor — Dashboard App
   Bridge API + SSE + SVG 折线图 + 可折叠指令列表 + 节点点击筛选
   ═══════════════════════════════════════════════ */

// 如果 window.AstrBotPluginPage 不存在（本地测试环境），创建 mock bridge
if (!window.AstrBotPluginPage) {
  console.warn("[Monitor] AstrBotPluginPage not found, creating mock bridge");
  window.AstrBotPluginPage = {
    _mock: true,
    async ready() {
      return { pluginName: "overstats_full", pageTitle: "Overstats 监控 (本地测试)" };
    },
    async apiGet(endpoint, params) {
      let url = "/api/astrbot_plugin_overstats/" + endpoint;
      if (params && Object.keys(params).length) {
        const qs = Object.entries(params)
          .filter(([, v]) => v !== "" && v != null)
          .map(([k, v]) => encodeURIComponent(k) + "=" + encodeURIComponent(v))
          .join("&");
        if (qs) url += "?" + qs;
      }
      const resp = await fetch(url);
      if (!resp.ok) throw new Error("HTTP " + resp.status);
      return resp.json();
    },
    async apiPost(endpoint, body) {
      const resp = await fetch("/api/astrbot_plugin_overstats/" + endpoint, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(body || {}),
      });
      if (!resp.ok) throw new Error("HTTP " + resp.status);
      return resp.json();
    },
    async subscribeSSE(endpoint, handlers) {
      const url = "/api/astrbot_plugin_overstats/" + endpoint;
      try {
        const es = new EventSource(url);
        es.onopen = () => handlers.onOpen?.();
        es.onmessage = (e) => {
          try {
            const parsed = JSON.parse(e.data);
            if (!parsed._heartbeat) handlers.onMessage?.({ parsed, raw: e.data, event: e });
          } catch (_) { }
        };
        es.addEventListener("init", (e) => {
          try {
            const data = JSON.parse(e.data);
            if (Array.isArray(data)) data.forEach(item => handlers.onMessage?.({ parsed: item, raw: e.data, event: e }));
          } catch (_) { }
        });
        es.onerror = (e) => handlers.onError?.(e);
        return "mock-sse";
      } catch (e) {
        console.error("[MockBridge] SSE error:", e);
        return null;
      }
    },
    onContext(cb) {
      const mq = window.matchMedia("(prefers-color-scheme: dark)");
      mq.addEventListener("change", (e) => cb({ isDark: e.matches }));
    },
    getContext() {
      return { isDark: window.matchMedia("(prefers-color-scheme: dark)").matches };
    },
  };
}

const bridge = window.AstrBotPluginPage;

// ── State ──
let overviewData = null;
let commandsData = [];
let trendData = [];
let hourlyData = [];
let upstreamData = [];
let upstreamMeta = {};
let selectedCategory = "";
let selectedTimeRange = "week";
let customStart = null;
let customEnd = null;
let customDays = 7;
let selectedErrorLevel = "";
let selectedTrendDate = new Date().toISOString().slice(0, 10);
let cmdListExpanded = false;
let sseSubId = null;
let selectedCmd = "";

const CATEGORIES = ["基础绑定", "数据查询", "总结", "图表排行", "游戏资讯", "管理"];

// ══════════ Init ══════════

async function init() {
  function status(msg, color) {
    const el = document.getElementById("init-status");
    if (el) { el.textContent = msg; el.style.color = color; }
  }
  status("初始化中...", "var(--c-warning)");

  function safeBind(id, event, fn) {
    const el = document.getElementById(id);
    if (el) el.addEventListener(event, fn);
  }
  safeBind("btn-expand-cmds", "click", toggleCmdList);
  safeBind("btn-refresh", "click", refreshAll);
  safeBind("btn-apply-range", "click", applyCustomRange);
  safeBind("btn-clear-errors", "click", clearErrors);
  safeBind("btn-clear-stats", "click", clearAllStats);
  safeBind("cmd-search", "input", onSearchInput);
  bindTimeTabs();
  bindErrorTabs();
  buildCategoryTabs();
  status("事件已绑定 ✓", "var(--c-success)");

  try {
    await bridge.ready();
    status("连接到 Bridge ✓", "var(--c-success)");
    document.title = "Overstats 监控面板";
    handleContextChange();
    bridge.onContext(handleContextChange);
    await refreshAll();
    connectSSE();
    setInterval(refreshAll, 30000);
    status("", "");
  } catch (e) {
    console.error("[Monitor] Init failed:", e.message || e);
    status("Bridge 连接失败，请检查后端", "var(--c-error)");
  }
}

function bindTimeTabs() {
  document.querySelectorAll("#time-tabs .timetab").forEach(btn => {
    btn.addEventListener("click", () => setTimeRange(btn.dataset.range));
  });
}

function bindErrorTabs() {
  document.querySelectorAll("#err-level-tabs .tab").forEach(btn => {
    btn.addEventListener("click", () => setErrorLevel(btn.dataset.level));
  });
}

function handleContextChange() {
  const ctx = bridge.getContext?.();
  if (ctx) document.documentElement.setAttribute("data-theme", ctx.isDark ? "dark" : "light");
}

// ══════════ Time Range ══════════

function _fmt2(n) { return String(n).padStart(2, "0"); }
function isoUTC(d) {
  return d.getUTCFullYear() + "-" + _fmt2(d.getUTCMonth() + 1) + "-" + _fmt2(d.getUTCDate()) +
    "T" + _fmt2(d.getUTCHours()) + ":" + _fmt2(d.getUTCMinutes()) + ":" + _fmt2(d.getUTCSeconds()) +
    "." + String(d.getUTCMilliseconds()).padStart(3, "0") + "000";
}
function startOfWeekUTC(now) {
  const day = now.getUTCDay();
  const diff = day === 0 ? 6 : day - 1;
  return new Date(Date.UTC(now.getUTCFullYear(), now.getUTCMonth(), now.getUTCDate() - diff, 0, 0, 0, 0));
}

function getRangeParams() {
  const now = new Date();
  let start = null, end = null, days = 7;
  if (selectedTimeRange === "24h") {
    start = isoUTC(new Date(now.getTime() - 86400000)); end = isoUTC(now); days = 1;
  } else if (selectedTimeRange === "3d") {
    start = isoUTC(new Date(now.getTime() - 3 * 86400000)); end = isoUTC(now); days = 3;
  } else if (selectedTimeRange === "week") {
    start = isoUTC(startOfWeekUTC(now)); end = isoUTC(now); days = 7;
  } else if (selectedTimeRange === "month") {
    start = isoUTC(new Date(Date.UTC(now.getUTCFullYear(), now.getUTCMonth(), 1, 0, 0, 0, 0))); end = isoUTC(now); days = 30;
  } else if (selectedTimeRange === "custom") {
    start = customStart; end = customEnd; days = customDays;
  } else {
    start = null; end = null; days = 90;
  }
  return { start, end, days };
}

function setTimeRange(range) {
  selectedTimeRange = range;
  document.querySelectorAll("#time-tabs .timetab").forEach(t =>
    t.classList.toggle("active", t.dataset.range === range)
  );
  applyTimeRange();
}

function applyCustomRange() {
  const s = document.getElementById("range-start")?.value;
  const e = document.getElementById("range-end")?.value;
  if (!s || !e) { alert("请选择开始和结束日期"); return; }
  if (new Date(s) > new Date(e)) { alert("开始日期不能晚于结束日期"); return; }
  customStart = s + "T00:00:00";
  customEnd = e + "T23:59:59.999999";
  customDays = Math.max(1, Math.min(90, Math.round((new Date(e) - new Date(s)) / 86400000) + 1));
  selectedTimeRange = "custom";
  document.querySelectorAll("#time-tabs .timetab").forEach(t => t.classList.remove("active"));
  applyTimeRange();
}

async function applyTimeRange() {
  const st = document.getElementById("init-status");
  if (st) st.textContent = "加载时间范围数据...";
  await Promise.all([fetchOverview(), fetchCommands(), fetchTrend()]);
  renderOverview();
  renderCommands();
  renderTrend();
  renderRateLimit();
  updateRangeSummary();
  if (st) st.textContent = "";
}

function updateRangeSummary() {
  const el = document.getElementById("range-summary");
  if (!el) return;
  const { start, end } = getRangeParams();
  let text;
  if (selectedTimeRange === "week") text = "本周";
  else if (selectedTimeRange === "24h") text = "近 24 小时";
  else if (selectedTimeRange === "3d") text = "近 3 天";
  else if (selectedTimeRange === "month") text = "本月";
  else if (selectedTimeRange === "all") text = "全部时间";
  else text = `${customStart?.slice(0, 10)} ~ ${customEnd?.slice(0, 10)}`;
  if (start && end) text += `（${start.slice(0, 10)} ~ ${end.slice(0, 10)}）`;
  el.textContent = text;
}

// ══════════ Trend Node Click → 筛选时段分布 ══════════

function selectTrendDate(date) {
  selectedTrendDate = date;
  const st = document.getElementById("init-status");
  if (st) st.textContent = `加载时段: ${date}...`;
  fetchHourly(date).then(() => { renderHourly(); if (st) st.textContent = ""; });
}

function resetTrendDate() {
  selectedTrendDate = "";
  const titleEl = document.getElementById("hourly-title");
  if (titleEl) titleEl.innerHTML = '时段分布';
  fetchHourly().then(renderHourly);
}

function toggleCmdList() {
  cmdListExpanded = !cmdListExpanded;
  const list = document.getElementById("cmd-list");
  const btn = document.getElementById("btn-expand-cmds");
  if (list) list.classList.toggle("expanded", cmdListExpanded);
  if (btn) btn.textContent = cmdListExpanded ? "收起" : "展开全部";
}

// ══════════ Data Fetching ══════════

async function refreshAll() {
  await Promise.all([
    fetchOverview(),
    fetchCommands(),
    fetchTrend(),
    fetchHourly(selectedTrendDate),
    fetchUpstream(),
    fetchErrors(),
  ]);
  renderAll();
}

async function fetchOverview() {
  try {
    const { start, end } = getRangeParams();
    const params = {};
    if (start) params.start = start;
    if (end) params.end = end;
    overviewData = await bridge.apiGet("monitor/overview", params);
  } catch (e) { console.error("overview:", e.message); }
}

async function fetchCommands() {
  try {
    const params = {};
    if (selectedCategory) params.category = selectedCategory;
    const q = document.getElementById("cmd-search")?.value?.trim();
    if (q) params.search = q;
    const { start, end } = getRangeParams();
    if (start) params.start = start;
    if (end) params.end = end;
    commandsData = await bridge.apiGet("monitor/commands", params);
  } catch (e) { console.error("commands FAILED:", e.message || e); }
}

async function fetchTrend() {
  try {
    const { days } = getRangeParams();
    trendData = await bridge.apiGet("monitor/trend", { days });
  } catch (e) { console.error("trend:", e.message); }
}

async function fetchHourly(date) {
  try {
    const params = {};
    if (date) params.date = date;
    hourlyData = await bridge.apiGet("monitor/hourly", params);
  } catch (e) { console.error("hourly:", e.message); }
}

async function fetchUpstream() {
  try {
    const resp = await bridge.apiGet("monitor/backend/upstream", { limit: 15 });
    upstreamData = resp.items || [];
    upstreamMeta = resp;
    renderUpstream();
  } catch (e) { console.error("upstream:", e.message); }
}

async function fetchErrors() {
  try {
    const resp = await bridge.apiGet("monitor/errors", { limit: 50, level: selectedErrorLevel });
    renderErrors(resp.rows || []);
  } catch (e) { console.error("errors:", e.message); }
}

// ══════════ SSE ══════════

async function connectSSE() {
  if (sseSubId) return;
  try {
    sseSubId = await bridge.subscribeSSE("monitor/errors/stream", {
      onOpen() { showLiveBadge(true); },
      onMessage(event) {
        if (event.parsed && !event.parsed._heartbeat) {
          prependError(event.parsed);
          showLiveBadge(true);
        }
      },
      onError() { showLiveBadge(false); },
    });
  } catch (e) { console.error("SSE:", e.message); }
}

function showLiveBadge(show) {
  const el = document.getElementById("badge-live");
  if (el) el.style.display = show ? "inline-flex" : "none";
}

// ══════════ Render All ══════════

function renderAll() {
  renderOverview();
  renderCommands();
  renderTrend();
  renderHourly();
  renderUpstream();
  renderRateLimit();
  updateRangeSummary();
}

function renderOverview() {
  if (!overviewData) return;
  if (overviewData.error) {
    setEl("m-uptime", "--");
    setEl("m-total-cmds", "--");
    setEl("m-success-rate", "--");
    setEl("m-api-total", "--");
    setEl("nav-uptime", "X");
    const dot0 = document.getElementById("status-dot");
    if (dot0) dot0.className = "status-dot err";
    const st = document.getElementById("init-status");
    if (st) { st.textContent = `监控未就绪: ${overviewData.error}`; st.style.color = "var(--c-warning)"; }
    return;
  }
  const fmt = (v) => typeof v === "number" ? v.toLocaleString() : v;
  const uptimeH = ((overviewData.uptime_seconds || 0) / 3600).toFixed(1);
  setEl("m-uptime", `${uptimeH}h`);
  setEl("m-total-cmds", fmt(overviewData.cmd_total || 0));
  setEl("m-success-rate", `${((overviewData.cmd_success_rate || 0) * 100).toFixed(1)}%`);
  setEl("m-api-total", fmt(overviewData.api_total || 0));
  setEl("nav-uptime", `运行: ${uptimeH}h`);

  const dot = document.getElementById("status-dot");
  if (dot) dot.className = "status-dot ok";
}

function renderCommands() {
  const list = document.getElementById("cmd-list");
  if (!list) return;
  if (!commandsData || !commandsData.length) {
    list.innerHTML = `<p class="muted">暂无指令使用数据</p>`;
    closeCmdFailures();
    return;
  }
  const sorted = [...commandsData].sort((a, b) => b.total - a.total);
  const maxTotal = sorted[0]?.total || 1;
  list.innerHTML = sorted.map(c => {
    const rate = (c.success_rate != null) ? c.success_rate : null;
    const rateCls = rate == null ? "muted" : rate >= 0.95 ? "good" : rate >= 0.80 ? "warn" : "bad";
    const rateText = rate == null ? "—" : (rate * 100).toFixed(1) + "%";
    const softHint = (c.soft > 0) ? `（含 ${c.soft} 次不计入成功率）` : "";
    const sel = (c.cmd_name === selectedCmd) ? " selected" : "";
    return `<div class="cmd-row-slim${sel}" data-cmd="${esc(c.cmd_name)}" style="cursor:pointer" title="点击查看失败原因${softHint}">
      <span class="cmd-name" title="${esc(c.cmd_name)}">${esc(c.cmd_name)}</span>
      <div class="cmd-bar-mini"><div class="cmd-bar-mini-fill" style="width:${(c.total / maxTotal * 100).toFixed(0)}%"></div></div>
      <span class="cmd-count">${c.total.toLocaleString()}</span>
      <span class="cmd-rate ${rateCls}">${rateText}</span>
    </div>`;
  }).join("");

  if (cmdListExpanded) list.classList.add("expanded");
  else list.classList.remove("expanded");
  const btn = document.getElementById("btn-expand-cmds");
  if (btn) btn.textContent = cmdListExpanded ? "收起" : "展开全部";

  list.querySelectorAll(".cmd-row-slim").forEach(row => {
    row.addEventListener("click", () => selectCommand(row.dataset.cmd));
  });
}

function selectCommand(cmd) {
  if (selectedCmd === cmd) { closeCmdFailures(); return; }
  selectedCmd = cmd;
  document.querySelectorAll(".cmd-row-slim").forEach(r =>
    r.classList.toggle("selected", r.dataset.cmd === cmd)
  );
  fetchCmdFailures(cmd);
}

async function fetchCmdFailures(cmd) {
  const panel = document.getElementById("cmd-failures-panel");
  panel.style.display = "block";
  panel.innerHTML = `<div class="cf-header">指令「${esc(cmd)}」失败原因</div><div class="cf-empty">加载中...</div>`;
  const { start, end } = getRangeParams();
  const params = { cmd };
  if (start) params.start = start;
  if (end) params.end = end;
  try {
    const resp = await bridge.apiGet("monitor/commands/failures", params);
    renderCmdFailures(cmd, resp.reasons || []);
  } catch (e) {
    panel.innerHTML = `<div class="cf-header">指令「${esc(cmd)}」失败原因</div><div class="cf-empty">加载失败：${esc(e.message || e)}</div>`;
  }
}

function renderCmdFailures(cmd, reasons) {
  const panel = document.getElementById("cmd-failures-panel");
  if (!reasons.length) {
    panel.innerHTML = `<div class="cf-header">指令「${esc(cmd)}」失败原因</div><div class="cf-empty">该指令在当前时间范围内没有记录到失败原因</div>`;
    return;
  }
  const max = Math.max(1, ...reasons.map(r => r.count));
  const rows = reasons.map(r => {
    const pct = (r.count / max * 100).toFixed(0);
    const softBadge = r.is_soft
      ? `<span class="badge badge-soft" title="属于正常业务结果，不计入成功率">不计入成功率</span>`
      : "";
    return `<div class="cf-reason">
      <span class="cf-code">${esc(r.label)}</span>
      <div class="cf-bar-wrap"><div class="cf-bar-fill ${r.is_soft ? "soft" : ""}" style="width:${pct}%"></div></div>
      <span class="cf-count">${r.count} 次</span>
      ${softBadge}
    </div>`;
  }).join("");
  panel.innerHTML = `<div class="cf-header">
      指令「${esc(cmd)}」失败原因分布
      <button class="btn btn-compact" id="cf-close">关闭</button>
    </div>${rows}`;
  document.getElementById("cf-close").addEventListener("click", closeCmdFailures);
}

function closeCmdFailures() {
  selectedCmd = "";
  const panel = document.getElementById("cmd-failures-panel");
  if (panel) panel.style.display = "none";
  document.querySelectorAll(".cmd-row-slim").forEach(r => r.classList.remove("selected"));
}

function onSearchInput() {
  closeCmdFailures();
  if (!cmdListExpanded) toggleCmdList();
  fetchCommands().then(renderCommands);
}

function renderTrend() {
  const wrap = document.getElementById("trend-chart");
  if (!wrap) return;

  if (!trendData || !trendData.length) {
    wrap.innerHTML = `<p class="muted" style="padding:24px">暂无趋势数据</p>`;
    return;
  }

  let svgEl = document.getElementById("trend-svg");
  if (!svgEl || svgEl.tagName !== "svg") {
    wrap.innerHTML = `<svg class="line-chart-svg" viewBox="0 0 600 200" preserveAspectRatio="xMidYMid meet" id="trend-svg"></svg>`;
    svgEl = document.getElementById("trend-svg");
  }

  const byDate = {};
  for (const r of trendData) {
    if (!byDate[r.date]) byDate[r.date] = 0;
    byDate[r.date] += r.count;
  }
  const dates = Object.keys(byDate).sort();
  if (dates.length === 0) {
    svgEl.innerHTML = `<text x="300" y="100" text-anchor="middle" fill="var(--c-muted)" font-family="var(--ff-body)" font-size="13">暂无趋势数据</text>`;
    return;
  }

  const values = dates.map(d => byDate[d]);
  const maxVal = Math.max(1, ...values);
  const W = 600, H = 200, padL = 44, padR = 16, padT = 14, padB = 30;
  const pw = W - padL - padR, ph = H - padT - padB;
  const xFor = (i) => padL + (dates.length === 1 ? pw / 2 : (i / (dates.length - 1)) * pw);
  const yFor = (v) => padT + ph - (v / maxVal) * ph;

  const gridCount = 4;
  let gridLines = "";
  for (let i = 0; i <= gridCount; i++) {
    const y = padT + (i / gridCount) * ph;
    const val = Math.round(maxVal * (1 - i / gridCount));
    gridLines += `<line class="grid-line" x1="${padL}" y1="${y}" x2="${W - padR}" y2="${y}"/>`;
    gridLines += `<text class="grid-label" x="${padL - 6}" y="${y + 3}" text-anchor="end">${val}</text>`;
  }

  const polyPoints = dates.map((d, i) => `${xFor(i)},${yFor(byDate[d])}`).join(" ");
  const fillPoints = `${xFor(0)},${padT + ph} ${polyPoints} ${xFor(dates.length - 1)},${padT + ph}`;

  let dots = "";
  let dateLabels = "";
  const labelInterval = dates.length > 10 ? Math.ceil(dates.length / 8) : 1;
  for (let i = 0; i < dates.length; i++) {
    const cx = xFor(i), cy = yFor(byDate[dates[i]]);
    const isSelected = dates[i] === selectedTrendDate;
    const dotClass = isSelected ? "data-dot selected" : "data-dot";
    dots += `<circle class="${dotClass}" cx="${cx}" cy="${cy}" r="${isSelected ? 5 : 3.5}"
              data-date="${dates[i]}" data-count="${byDate[dates[i]]}" style="cursor:pointer">
              <title>${dates[i]}: ${byDate[dates[i]]} 次 — 点击筛选时段分布</title></circle>`;
    if (i % labelInterval === 0 || i === dates.length - 1) {
      dateLabels += `<text class="date-label" x="${cx}" y="${H - 6}">${dates[i].slice(5)}</text>`;
    }
  }

  const gradientDef = `<defs>
    <linearGradient id="lineGrad" x1="0" y1="0" x2="0" y2="1">
      <stop offset="0%" stop-color="var(--c-primary)" stop-opacity="0.4"/>
      <stop offset="100%" stop-color="var(--c-primary)" stop-opacity="0.02"/>
    </linearGradient>
  </defs>`;
  const axisLine = `<line class="axis-line" x1="${padL}" y1="${padT + ph}" x2="${W - padR}" y2="${padT + ph}"/>`;

  svgEl.innerHTML = gradientDef + gridLines + axisLine +
    `<polygon class="data-fill" points="${fillPoints}"/>` +
    `<polyline class="data-line" points="${polyPoints}"/>` +
    dots + dateLabels;

  svgEl.onclick = function(e) {
    const circle = e.target.closest("circle[data-date]");
    if (circle) selectTrendDate(circle.dataset.date);
  };
}

function renderHourly() {
  const el = document.getElementById("hourly-chart");
  const titleEl = document.getElementById("hourly-title");
  if (!el) return;

  if (titleEl) {
    if (selectedTrendDate) {
      titleEl.innerHTML = `时段分布 <span class="badge badge-coral" style="font-size:10px;margin-left:6px">${selectedTrendDate}</span>
        <button class="btn btn-compact" id="btn-reset-hourly" style="margin-left:8px">全部时间</button>`;
      setTimeout(() => {
        const rb = document.getElementById("btn-reset-hourly");
        if (rb) rb.addEventListener("click", resetTrendDate);
      }, 0);
    } else {
      titleEl.innerHTML = '时段分布';
    }
  }

  if (!hourlyData || !hourlyData.length) {
    el.innerHTML = `<p class="muted">暂无时段数据</p>`;
    return;
  }
  const maxVal = Math.max(1, ...hourlyData.map(r => r.count));
  el.innerHTML = hourlyData.map(r => {
    const h = Math.max(4, (r.count / maxVal * 100).toFixed(0));
    return `<div class="bar-col">
      <span class="bar-value">${r.count}</span>
      <div class="bar" style="height:${h}px"></div>
      <span class="bar-label">${r.hour}时</span>
    </div>`;
  }).join("");
}

function renderUpstream() {
  const el = document.getElementById("upstream-list");
  if (!el) return;
  if (upstreamMeta.available === false) {
    el.innerHTML = `<p class="muted">未找到 request_metrics.sqlite3 — 请在插件配置中填写 sqlite_db_path（Overstats 后端 match_stats.sqlite3 路径），并确认后端已开启数据库写入。</p>`;
    return;
  }
  if (!upstreamData.length) {
    const msg = upstreamMeta.table_exists === false
      ? "request_url_stats 表不存在 — 请确认 Overstats 后端版本支持上游统计"
      : "request_url_stats 表为空 — 后端处理请求后自动填充";
    el.innerHTML = `<p class="muted">${msg}</p>`;
    return;
  }
  const maxTotal = Math.max(1, ...upstreamData.map(u => u.total_requests || 0));
  el.innerHTML = upstreamData.map(u => {
    const w = ((u.total_requests || 0) / maxTotal * 100).toFixed(0);
    const rate = u.success_rate != null ? (u.success_rate * 100).toFixed(1) : "?";
    const badgeCls = u.success_rate >= 0.99 ? "badge-success" : "badge-warning";
    const parts = (u.url || "").replace(/^https?:\/\/[^/]+/, "").split("/").filter(Boolean);
    const urlShort = parts.length > 2 ? ".../" + parts.slice(-2).join("/") : parts.join("/");
    return `<div class="cmd-row">
      <div class="cmd-row-left"><div class="cmd-name" style="font-size:12px">${esc(urlShort)}</div></div>
      <div class="cmd-row-mid"><div class="cmd-bar-wrap"><div class="cmd-bar-fill" style="width:${w}%"></div></div></div>
      <div class="cmd-row-right">
        <span class="cmd-count" style="font-size:13px">${(u.total_requests||0).toLocaleString()}</span>
        <span class="badge ${badgeCls}">${rate}%</span>
        <span style="color:var(--c-success);font-size:11px">✓${(u.successful_requests||0).toLocaleString()}</span>
        <span style="color:var(--c-error);font-size:11px">✗${(u.failed_requests||0).toLocaleString()}</span>
      </div>
    </div>`;
  }).join("");
}

function renderRateLimit() {
  if (!overviewData) return;
  const rlConf = overviewData.rate_limit_config || {};
  const rlStats = overviewData.rate_limit || {};
  const cmdRL = rlStats["cmd"] || { total: 0, today: 0 };
  const details = document.getElementById("rate-limit-details");
  if (!details) return;
  details.innerHTML = [
    ["指令并发控制", rlConf.cmd_enabled ? "开启" : "关闭"],
    ["单用户并发上限", (rlConf.cmd_per_user_max ?? 0) > 0 ? rlConf.cmd_per_user_max : "不限"],
    ["全局并发容量", (rlConf.cmd_light_max ?? 0) > 0 ? rlConf.cmd_light_max : "不限"],
    ["特权独立后端", rlConf.privileged_backend_enabled ? "已启用" : "未启用"],
    ["指令拒绝 (累计)", cmdRL.total || 0],
    ["指令拒绝 (今日)", cmdRL.today || 0],
  ].map(([k, v]) => `<div class="detail-row"><span class="key">${k}</span><span class="val">${esc(String(v))}</span></div>`).join("");
}

function renderErrors(rows) {
  const el = document.getElementById("error-log");
  if (!el) return;
  if (!rows || !rows.length) { el.innerHTML = `<p class="code-line on-dark-soft">暂无错误记录。</p>`; return; }
  el.innerHTML = rows.map(r => {
    const ts = r.recorded_at ? new Date(r.recorded_at + "Z").toLocaleString() : "--";
    const lvl = (r.level || "").toUpperCase();
    const lvlCls = lvl === "ERROR" ? "lvl-error" : "lvl-warning";
    const cmd = r.command ? `<span class="cmd-tag">[${esc(r.command)}]</span>` : "";
    const msg = esc((r.message || "").slice(0, 300));
    return `<div class="code-line"><span class="ts">${ts}</span><span class="lvl ${lvlCls}">${lvl}</span>${cmd}<span class="msg">${msg}</span></div>`;
  }).join("");
}

function prependError(event) {
  const el = document.getElementById("error-log");
  if (!el) return;
  const ts = event.recorded_at ? new Date(event.recorded_at + "Z").toLocaleString() : "--";
  const lvl = (event.level || "").toUpperCase();
  const lvlCls = lvl === "ERROR" ? "lvl-error" : "lvl-warning";
  const cmd = event.command ? `<span class="cmd-tag">[${esc(event.command)}]</span>` : "";
  const msg = esc((event.message || "").slice(0, 300));
  const line = `<div class="code-line"><span class="ts">${ts}</span><span class="lvl ${lvlCls}">${lvl}</span>${cmd}<span class="msg">${msg}</span></div>`;
  el.insertAdjacentHTML("afterbegin", line);
  while (el.children.length > 200) el.lastChild.remove();
}

// ══════════ Category Tabs ══════════

function buildCategoryTabs() {
  const el = document.getElementById("category-tabs");
  if (!el) return;
  const allCats = [["", "全部"], ...CATEGORIES.map(c => [c, c])];
  el.innerHTML = allCats.map(([val, label], i) =>
    `<button class="tab${i === 0 ? ' active' : ''}" data-cat="${val}">${esc(label)}</button>`
  ).join("");
  el.querySelectorAll(".tab").forEach(btn => {
    btn.addEventListener("click", () => selectCategory(btn.dataset.cat));
  });
}

function selectCategory(cat) {
  selectedCategory = cat;
  closeCmdFailures();
  document.querySelectorAll("#category-tabs .tab").forEach(t =>
    t.classList.toggle("active", t.dataset.cat === cat)
  );
  fetchCommands().then(renderCommands);
}

function setErrorLevel(level) {
  selectedErrorLevel = level;
  document.querySelectorAll("#err-level-tabs .tab").forEach(t =>
    t.classList.toggle("active", t.dataset.level === level)
  );
  fetchErrors();
}

function clearErrors() {
  const el = document.getElementById("error-log");
  if (el) el.innerHTML = `<p class="code-line on-dark-soft">视图已清空。（数据仍保留在数据库）</p>`;
}

async function clearAllStats() {
  if (!confirm("确定清空全部统计数据？包括指令调用记录、API 请求、错误日志、限流记录。此操作不可撤销。")) return;
  try {
    const res = await bridge.apiPost("monitor/clear");
    const st = document.getElementById("init-status");
    if (st) st.textContent = `已清空 ${res.deleted} 条记录`;
    setTimeout(() => refreshAll(), 500);
  } catch (e) {
    alert("清空失败: " + (e.message || "未知错误"));
  }
}

// ══════════ Utils ══════════

function esc(s) { return String(s).replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;").replace(/"/g, "&quot;"); }
function setEl(id, text) { const el = document.getElementById(id); if (el) el.textContent = text; }

init();
