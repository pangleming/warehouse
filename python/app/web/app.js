/* 前端逻辑：只负责调 /api/query 与渲染三端结果，不做任何数据计算 */

const ENGINE_ORDER = ["A", "B", "C"];
const ENGINE_LABEL = { A: "A · openGauss", B: "B · Spark", C: "C · Neo4j" };
const STATUS_TEXT = { ok: "成功", unsupported: "不支持", offline: "未启动", error: "失败", skipped: "未请求" };

const state = { meta: null, current: null, results: null, activeTab: null };

/* ------------------------------ 工具 ------------------------------ */
const $ = (sel) => document.querySelector(sel);

function el(tag, cls, text) {
  const node = document.createElement(tag);
  if (cls) node.className = cls;
  if (text !== undefined && text !== null) node.textContent = text;
  return node;
}

function fmt(value) {
  if (value === null || value === undefined) return "—";
  if (typeof value === "number") {
    if (Number.isInteger(value)) return value.toLocaleString();
    return value.toFixed(2);
  }
  if (typeof value === "boolean") return value ? "是" : "否";
  if (typeof value === "object") return JSON.stringify(value);
  return String(value);
}

/* 某一列是否数值列：用于让表头与单元格采用同一种对齐方式 */
function numericColumns(rows, cols) {
  const out = {};
  cols.forEach((c) => {
    let seen = false;
    out[c] = rows.every((r) => {
      const v = r[c];
      if (v === null || v === undefined) return true;
      if (typeof v === "number") { seen = true; return true; }
      return false;
    }) && seen;
  });
  return out;
}

async function api(path, options) {
  const resp = await fetch(path, options);
  const data = await resp.json().catch(() => ({}));
  if (!resp.ok) throw new Error(data.error || `HTTP ${resp.status}`);
  return data;
}

/* ------------------------------ 顶栏 ------------------------------ */
function renderEngines(states) {
  const box = $("#engine-pills");
  box.innerHTML = "";
  ENGINE_ORDER.forEach((key) => {
    const st = states[key] || { online: false };
    const pill = el("span", "pill " + (st.online ? "online" : "offline"));
    pill.appendChild(el("span", "dot"));
    pill.appendChild(document.createTextNode(`${ENGINE_LABEL[key]}`));
    pill.title = st.online ? `在线 · 健康检查 ${st.latency_ms} ms` : `离线 · ${st.detail || "未连接"}`;
    box.appendChild(pill);
  });
  $("#scope-line").textContent = state.meta
    ? `三库协同 · ${state.meta.catalog.scope}`
    : "三库协同 · openGauss / Spark / Neo4j";
}

/* ------------------------------ 侧边栏 ------------------------------ */
function renderSidebar() {
  const side = $("#sidebar");
  side.innerHTML = "";
  const { categories, queries } = state.meta.catalog;
  categories.forEach((cat) => {
    const head = el("div", "cat-title");
    head.appendChild(document.createTextNode(cat.name));
    head.appendChild(el("small", null, cat.hint));
    side.appendChild(head);

    queries.filter((q) => q.category === cat.key).forEach((q) => {
      const btn = el("button", "qitem");
      btn.appendChild(el("span", "qid", q.id));
      btn.appendChild(el("span", null, q.title));
      btn.dataset.id = q.id;
      btn.addEventListener("click", () => selectQuery(q.id));
      side.appendChild(btn);
    });
  });
}

/* ------------------------------ 查询选择 ------------------------------ */
function selectQuery(id) {
  const q = state.meta.catalog.queries.find((item) => item.id === id);
  if (!q) return;
  state.current = q;
  state.results = null;
  state.activeTab = null;

  document.querySelectorAll(".qitem").forEach((node) => {
    node.classList.toggle("active", node.dataset.id === id);
  });

  const cat = state.meta.catalog.categories.find((c) => c.key === q.category);
  $("#q-crumb").textContent = `${cat ? cat.name : ""} · ${q.id}`;
  $("#q-title").textContent = q.title;
  $("#q-desc").textContent = q.desc;

  // 三端支持情况
  const map = $("#engine-map");
  map.innerHTML = "";
  ENGINE_ORDER.forEach((key) => {
    const supported = !!q.engines[key];
    const chip = el("span", "emap" + (supported ? " has" : ""),
      `${key}${supported ? " · " + q.engines[key] : " · 无对应查询"}`);
    map.appendChild(chip);
  });

  // 参数表单
  const form = $("#param-form");
  form.innerHTML = "";
  q.params.forEach((p) => {
    const field = el("div", "field");
    const label = el("label", null, p.label + (p.required ? " *" : ""));
    field.appendChild(label);

    let input;
    if (p.type === "choice") {
      input = el("select");
      (p.options || []).forEach((opt) => {
        const option = el("option", null, opt);
        option.value = opt;
        input.appendChild(option);
      });
    } else {
      input = el("input");
      input.type = p.type === "int" || p.type === "float" ? "number" : "text";
      if (p.type === "float") input.step = "0.1";
    }
    input.name = p.name;
    input.id = "param-" + p.name;
    if (p.default !== undefined && p.default !== null && p.default !== "") {
      input.value = p.default;
    }
    input.placeholder = p.default === "" ? "可留空" : "";
    field.appendChild(input);
    form.appendChild(field);
  });

  const note = $("#q-note");
  note.hidden = true;
  note.open = false;
  $("#q-note-text").textContent = q.note || "";

  $("#result-area").innerHTML = "";
}

function collectParams() {
  const params = {};
  if (!state.current) return params;
  state.current.params.forEach((p) => {
    const input = document.getElementById("param-" + p.name);
    if (!input) return;
    const value = input.value.trim();
    if (value !== "") params[p.name] = value;
  });
  return params;
}

/* ------------------------------ 执行查询 ------------------------------ */
async function runQuery() {
  if (!state.current) return;
  const btn = $("#btn-run");
  btn.disabled = true;
  btn.textContent = "查询中…";
  $("#result-area").innerHTML = "";
  $("#q-note").hidden = true;
  $("#run-hint").textContent = "正在向三端并发取数…";

  try {
    const data = await api("/api/query", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ query_id: state.current.id, params: collectParams() }),
    });
    state.results = data;
    const okEngines = ENGINE_ORDER.filter((k) => data.results[k] && data.results[k].status === "ok");
    state.activeTab = okEngines[0] || null;
    renderResults(data);
    $("#run-hint").textContent = okEngines.length
      ? `已完成 · ${okEngines.length} 个引擎返回数据`
      : "三端均未返回数据，请检查服务是否启动";
  } catch (err) {
    $("#result-area").innerHTML = "";
    const box = el("div", "empty", "查询失败：" + err.message);
    $("#result-area").appendChild(box);
    $("#run-hint").textContent = "查询失败";
  } finally {
    btn.disabled = false;
    btn.textContent = "执行查询";
  }
}

/* ------------------------------ 图表（纯 SVG，不依赖第三方库） ------------------------------ */
const SVG_NS = "http://www.w3.org/2000/svg";
const SERIES_COLOR = { A: "#a5c1e6", B: "#f6c4cf", C: "#9ed4ba" };

function svgNode(tag, attrs, text) {
  const node = document.createElementNS(SVG_NS, tag);
  Object.entries(attrs || {}).forEach(([k, v]) => node.setAttribute(k, String(v)));
  if (text !== undefined) node.textContent = text;
  return node;
}

function legend(keys) {
  const box = el("div", "legend");
  keys.forEach((k) => {
    const item = el("span");
    const dot = el("i");
    dot.style.background = SERIES_COLOR[k];
    item.appendChild(dot);
    item.appendChild(document.createTextNode(ENGINE_LABEL[k]));
    box.appendChild(item);
  });
  return box;
}

/* 单次查询：三端耗时横向条形图，条形右侧标注实测毫秒 */
function timingChart(results) {
  const card = el("div", "chart-card");
  card.appendChild(el("h3", null, "本次查询执行时间"));
  card.appendChild(el("p", "chart-sub", state.current?.comparable
    ? "三端客户端往返耗时；本项查询已统一统计规则。"
    : "三端客户端往返耗时；统计规则存在差异，耗时仅供观察。"));

  const keys = ENGINE_ORDER.filter((k) => results[k] && results[k].status === "ok"
    && results[k].wall_ms !== undefined && results[k].wall_ms !== null);
  if (!keys.length) {
    card.appendChild(el("div", "empty", "本次没有引擎返回可计时的结果"));
    return card;
  }

  const width = 900, labelW = 46, valueW = 84, barH = 12, gap = 18;
  const height = keys.length * (barH + gap) + 4;
  const plotW = width - labelW - valueW;
  const max = Math.max(...keys.map((k) => Number(results[k].wall_ms))) || 1;
  const svg = svgNode("svg", { viewBox: `0 0 ${width} ${height}`, width: "100%", height, role: "img" });

  keys.forEach((k, i) => {
    const ms = Number(results[k].wall_ms);
    const y = i * (barH + gap);
    svg.appendChild(svgNode("text", { x: 0, y: y + barH / 2, "dominant-baseline": "middle", "font-size": 12, fill: "#475467" }, k));
    const w = Math.max(2, (plotW * ms) / max);
    const rect = svgNode("rect", { x: labelW, y, width: w, height: barH, rx: 3,
      fill: SERIES_COLOR[k], opacity: 0.9 });
    rect.appendChild(svgNode("title", {}, `${ENGINE_LABEL[k]} · ${ms.toFixed(1)} ms`));
    svg.appendChild(rect);
    svg.appendChild(svgNode("text", { x: labelW + w + 8, y: y + barH / 2,
      "dominant-baseline": "middle", "font-size": 12, fill: "#1a1d23" }, `${ms.toFixed(1)} ms`));
  });

  card.appendChild(svg);
  card.appendChild(legend(keys));
  return card;
}

/* 55 条查询 × 三端：纵向分组柱状图，纵轴对数刻度（1ms 起），便于同时看 10ms 与 27s */
function perfChart(queries) {
  const keys = ENGINE_ORDER;
  const groupW = 19, barW = 3, plotH = 200, top = 22, left = 48, bottom = 56;
  const plotW = queries.length * groupW;
  const width = left + plotW + 12;
  const height = top + plotH + bottom;
  const values = [];
  queries.forEach((q) => keys.forEach((k) => {
    const ms = q.engines[k].ms;
    if (ms) values.push(ms);
  }));
  const maxMs = Math.max(100, ...values);
  const scale = (ms) => Math.log10(Math.max(ms, 1)) / Math.log10(maxMs);
  const svg = svgNode("svg", { viewBox: `0 0 ${width} ${height}`, width, height, role: "img" });

  [1, 10, 100, 1000, 10000].filter((t) => t <= maxMs * 1.2).forEach((t) => {
    const y = top + plotH - plotH * scale(t);
    svg.appendChild(svgNode("line", { x1: left, y1: y, x2: left + plotW, y2: y,
      stroke: "#eef1f5", "stroke-width": 1 }));
    svg.appendChild(svgNode("text", { x: left - 8, y: y + 3, "font-size": 10,
      fill: "#98a2b3", "text-anchor": "end" }, t >= 1000 ? `${t / 1000}s` : `${t}ms`));
  });

  queries.forEach((q, i) => {
    const gx = left + i * groupW;
    keys.forEach((k, j) => {
      const ms = q.engines[k].ms;
      if (!ms) return;
      const h = Math.max(1.5, plotH * scale(ms));
      const rect = svgNode("rect", { x: gx + j * (barW + 1), y: top + plotH - h,
        width: barW, height: h, rx: 1, fill: SERIES_COLOR[k], opacity: 0.88 });
      rect.appendChild(svgNode("title", {}, `${q.id} ${ENGINE_LABEL[k]} · ${ms} ms`));
      svg.appendChild(rect);
    });
    const label = svgNode("text", { x: gx + groupW / 2 - 2, y: top + plotH + 12,
      "font-size": 9, fill: "#667085", transform: `rotate(-60 ${gx + groupW / 2 - 2} ${top + plotH + 12})` }, q.id);
    svg.appendChild(label);
  });

  const box = el("div", "chart-scroll");
  box.appendChild(svg);
  return box;
}

/* ------------------------------ 结果渲染 ------------------------------ */
function renderResults(data) {
  const area = $("#result-area");
  area.innerHTML = "";
  $("#q-note").hidden = !state.current?.note;

  // 三端卡片
  const row = el("div", "engine-row");
  ENGINE_ORDER.forEach((key) => {
    const res = data.results[key] || { status: "skipped" };
    const card = el("div", "ecard " + res.status);
    const head = el("div", "ename");
    head.appendChild(document.createTextNode(ENGINE_LABEL[key]));
    head.appendChild(el("span", "badge " + res.status, STATUS_TEXT[res.status] || res.status));
    card.appendChild(head);

    if (res.status === "ok") {
      card.appendChild(el("div", "ebig", res.row_count + " 行"));
      const parts = [];
      if (res.wall_ms !== undefined) parts.push(`往返 ${res.wall_ms} ms`);
      if (res.engine_ms !== undefined && res.engine_ms !== null) parts.push(`引擎 ${Number(res.engine_ms).toFixed(1)} ms`);
      card.appendChild(el("div", "esub", parts.join(" · ")));
      if (res.native_query) card.appendChild(el("div", "esub", `原生查询 ${res.native_query}`));
      if (res.truncated) card.appendChild(el("div", "reason", "结果可能被截断"));
    } else {
      card.appendChild(el("div", "reason", res.reason || "—"));
    }
    row.appendChild(card);
  });
  area.appendChild(row);
  area.appendChild(timingChart(data.results));

  // 标签页
  const available = ENGINE_ORDER.filter((k) => data.results[k] && data.results[k].status === "ok");
  if (!available.length) {
    area.appendChild(el("div", "empty", "当前没有引擎返回数据。请先启动对应服务，或换一个三端都支持的查询。"));
    return;
  }
  if (!available.includes(state.activeTab)) state.activeTab = available[0];

  const tabs = el("div", "tabs");
  available.forEach((key) => {
    const tab = el("button", "tab" + (key === state.activeTab ? " active" : ""), ENGINE_LABEL[key]);
    tab.addEventListener("click", () => {
      state.activeTab = key;
      renderResults(data);
    });
    tabs.appendChild(tab);
  });
  area.appendChild(tabs);

  // 当前端表格
  const res = data.results[state.activeTab];
  area.appendChild(renderTable(res.rows || [], res));
}

function renderTable(rows, res) {
  const wrap = el("div");
  if (!rows.length) {
    wrap.appendChild(el("div", "empty", "该引擎返回 0 行（查询成功，但结果为空）"));
    return wrap;
  }

  const cols = [];
  rows.forEach((r) => Object.keys(r).forEach((k) => { if (!cols.includes(k)) cols.push(k); }));
  const numeric = numericColumns(rows, cols);

  const table = el("table", "data");
  const thead = el("thead");
  const trh = el("tr");
  cols.forEach((c) => trh.appendChild(el("th", numeric[c] ? "num" : null, c)));
  thead.appendChild(trh);
  table.appendChild(thead);

  const tbody = el("tbody");
  rows.slice(0, 200).forEach((r) => {
    const tr = el("tr");
    cols.forEach((c) => {
      const v = r[c];
      const td = el("td", typeof v === "number" ? "num" : null, fmt(v));
      tr.appendChild(td);
    });
    tbody.appendChild(tr);
  });
  table.appendChild(tbody);

  const box = el("div", "tablewrap");
  box.appendChild(table);
  wrap.appendChild(box);

  const meta = el("div", "rowmeta");
  meta.appendChild(el("span", null, `返回 ${res.row_count} 行 · 显示 ${Math.min(rows.length, 200)} 行`));
  if (res.native_query) meta.appendChild(el("span", null, `原生查询：${res.native_query}`));
  if (res.native_params) meta.appendChild(el("span", null, `原生参数：${JSON.stringify(res.native_params)}`));
  if (res.wall_ms !== undefined) meta.appendChild(el("span", null, `客户端往返：${res.wall_ms} ms`));
  wrap.appendChild(meta);
  return wrap;
}

/* ------------------------------ 三端证据 ------------------------------ */
function findTableLike(data) {
  if (Array.isArray(data)) {
    return data.every((x) => x && typeof x === "object") ? data : null;
  }
  if (data && typeof data === "object") {
    for (const key of ["results", "queries", "rows", "benchmark", "items", "comparison", "measures"]) {
      const candidate = findTableLike(data[key]);
      if (candidate) return candidate;
    }
  }
  return null;
}

function renderEvidence(data) {
  const area = $("#evidence-area");
  area.innerHTML = "";
  ENGINE_ORDER.forEach((key) => {
    const entries = data[key] || [];
    entries.forEach((entry) => {
      const block = el("div", "ev-block");
      block.appendChild(el("h3", null, `${ENGINE_LABEL[key]} · ${entry.title}`));
      block.appendChild(el("div", "path", entry.path));

      if (entry.missing) {
        block.appendChild(el("div", "reason", "该端未产出此文件"));
      } else if (entry.error) {
        block.appendChild(el("div", "reason", entry.error));
      } else {
        if (entry.data?.note) block.appendChild(el("p", "chart-sub", entry.data.note));
        const table = findTableLike(entry.data);
        if (table && table.length && table.length <= 200) {
          const cols = [];
          table.forEach((r) => Object.keys(r).forEach((k) => {
            if (!cols.includes(k) && (typeof r[k] !== "object" || r[k] === null)) cols.push(k);
          }));
          const numeric = numericColumns(table, cols);
          const box = el("div", "tablewrap");
          const elTable = el("table", "data");
          const thead = el("thead");
          const trh = el("tr");
          cols.forEach((c) => trh.appendChild(el("th", numeric[c] ? "num" : null, c)));
          thead.appendChild(trh);
          elTable.appendChild(thead);
          const tbody = el("tbody");
          table.forEach((r) => {
            const tr = el("tr");
            cols.forEach((c) => tr.appendChild(el("td", typeof r[c] === "number" ? "num" : null, fmt(r[c]))));
            tbody.appendChild(tr);
          });
          elTable.appendChild(tbody);
          box.appendChild(elTable);
          block.appendChild(box);
        }
        const details = el("details");
        details.appendChild(el("summary", null, "查看原始 JSON"));
        const pre = el("pre", "json", JSON.stringify(entry.data, null, 2));
        details.appendChild(pre);
        block.appendChild(details);
      }
      area.appendChild(block);
    });
  });
  if (!area.children.length) area.appendChild(el("div", "empty", "暂无证据文件"));
}

/* ------------------------------ 数仓概览 ------------------------------ */
function renderOverview() {
  const area = $("#overview-area");
  area.innerHTML = "";
  const wh = state.meta.warehouse || {};
  if (wh.error) {
    area.appendChild(el("div", "empty", wh.error));
    return;
  }

  if (wh.generated_at) {
    $("#overview-desc").textContent =
      `快照生成于 ${wh.generated_at}，三端装载自同一份 parquet；治理参数 ` +
      Object.entries(wh.params || {}).map(([k, v]) => `${k}=${v}`).join("，");
  }

  const cards = el("div", "grid-cards");
  Object.entries(wh.tables || {}).forEach(([name, rows]) => {
    const card = el("div", "stat");
    card.appendChild(el("div", "k", name));
    card.appendChild(el("div", "v", Number(rows).toLocaleString()));
    cards.appendChild(card);
  });
  area.appendChild(cards);

  const enginesBox = el("div", "ev-block");
  enginesBox.appendChild(el("h3", null, "三端服务状态"));
  const list = el("div", "rowmeta");
  Object.entries(state.meta.engines || {}).forEach(([key, st]) => {
    list.appendChild(el("span", null,
      `${ENGINE_LABEL[key]}：${st.online ? "在线" : "离线"}${st.detail ? " · " + st.detail : ""}`));
  });
  enginesBox.appendChild(list);
  area.appendChild(enginesBox);
}

/* ------------------------------ 性能对比 ------------------------------ */
async function renderPerformance() {
  const area = $("#perf-area");
  area.innerHTML = "";
  let data;
  try {
    data = await api("/api/performance");
  } catch (err) {
    area.appendChild(el("div", "empty", err.message));
    return;
  }
  if (data.error) {
    area.appendChild(el("div", "empty", data.error));
    return;
  }

  $("#perf-desc").textContent =
    `基于同一版本快照的 ${data.queries.length} 项原生查询（各端部分统计范围与去重方式不同），在 openGauss / Spark / Neo4j 三端的实测耗时` +
    `（数据源 ${data.source}，记录于 ${data.generated_at}）。`;

  const cards = el("div", "stat-row");
  ENGINE_ORDER.forEach((k) => {
    const s = data.summary[k];
    const card = el("div", "stat");
    card.appendChild(el("div", "k", `${ENGINE_LABEL[k]} · 本端调用中位耗时`));
    card.appendChild(el("div", "v", s ? `${Number(s.median).toLocaleString()} ms` : "—"));
    card.appendChild(el("div", "k", s
      ? `可用 ${s.ok}/${data.queries.length} 条 · 最快 ${s.min} ms · 最慢 ${s.max} ms`
      : "无可用记录"));
    cards.appendChild(card);
  });
  area.appendChild(cards);

  const chart = el("div", "chart-card");
  chart.appendChild(el("h3", null, "逐条查询三端执行时间"));
  chart.appendChild(el("p", "chart-sub", "纵轴为对数刻度（1ms 起）。仅 T01/T02/G01/G02 已统一口径；其余耗时用于各端观察，不作公平排名。"));
  chart.appendChild(perfChart(data.queries));
  chart.appendChild(legend(ENGINE_ORDER));
  area.appendChild(chart);

  const tableCard = el("div", "chart-card");
  tableCard.appendChild(el("h3", null, "数值明细"));
  tableCard.appendChild(el("p", "chart-sub", "单位毫秒（ms），客户端往返耗时；— 表示该端无此查询或未返回。"));
  const rows = data.queries.map((q) => ({
    查询: q.id,
    标题: q.title,
    "A · openGauss": q.engines.A.ms,
    "B · Spark": q.engines.B.ms,
    "C · Neo4j": q.engines.C.ms,
  }));
  tableCard.appendChild(renderTable(rows, { row_count: rows.length }));
  area.appendChild(tableCard);
}

/* ------------------------------ 启动 ------------------------------ */
async function boot() {
  try {
    state.meta = await api("/api/meta");
  } catch (err) {
    document.body.innerHTML = `<div style="padding:40px;font-family:sans-serif">无法连接后端：${err.message}</div>`;
    return;
  }
  renderEngines(state.meta.engines);
  renderSidebar();
  renderOverview();

  const first = state.meta.catalog.queries[0];
  if (first) selectQuery(first.id);

  document.querySelectorAll(".view-btn").forEach((btn) => {
    btn.addEventListener("click", async () => {
      document.querySelectorAll(".view-btn").forEach((b) => b.classList.toggle("active", b === btn));
      document.querySelectorAll(".view").forEach((v) => v.classList.remove("active"));
      document.getElementById("view-" + btn.dataset.view).classList.add("active");
      if (btn.dataset.view === "evidence") {
        try {
          renderEvidence(await api("/api/evidence"));
        } catch (err) {
          $("#evidence-area").innerHTML = "";
          $("#evidence-area").appendChild(el("div", "empty", err.message));
        }
      }
      if (btn.dataset.view === "perf") renderPerformance();
    });
  });

  $("#btn-run").addEventListener("click", runQuery);
  $("#btn-refresh").addEventListener("click", async () => {
    const states = await api("/api/engines");
    renderEngines(states);
  });

  const form = $("#param-form");
  form.addEventListener("submit", (e) => { e.preventDefault(); runQuery(); });
  document.addEventListener("keydown", (e) => {
    if ((e.metaKey || e.ctrlKey) && e.key === "Enter") runQuery();
  });
}

boot();
