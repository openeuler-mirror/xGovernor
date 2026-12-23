// Replay viewer page. Record text is always rendered with textContent.
(function () {
  "use strict";

  const R = window.Replay;
  const $ = (id) => document.getElementById(id);
  const SVG = "http://www.w3.org/2000/svg";
  const CARD_W = 168;
  const CARD_H = 58;
  const STEP_X = 196;
  const STEP_Y = 112;
  const POLL_MS = 2000;
  const LANE_GAP = 72;
  const LANE_STEP = CARD_H + 18;
  const ROLE_TEXT = { root: "初始代码", solver: "解题", author: "出题", merge: "合并" };

  const ui = {
    record: null, index: 0, playing: false, timer: null, node: null, tab: "events",
    view: { x: 0, y: 0, k: 1 }, autoFit: true, serverRun: null, poll: null, pollBusy: false,
    runOptions: new Map(),
    groups: null, hidden: new Set(), showFuture: false, openDetail: null, nodeCount: -1,
  };

  // ---------- small DOM helpers ----------
  function el(tag, attrs, ...children) {
    const node = document.createElement(tag);
    for (const [name, value] of Object.entries(attrs || {})) {
      if (value === null || value === undefined || value === false) continue;
      if (name === "class") node.className = value;
      else if (name === "text") node.textContent = value;
      else if (name.startsWith("on")) node.addEventListener(name.slice(2), value);
      else node.setAttribute(name, value === true ? "" : value);
    }
    for (const child of children.flat()) if (child !== null && child !== undefined && child !== false) node.append(child instanceof Node ? child : String(child));
    return node;
  }
  function svg(tag, attrs, ...children) {
    const node = document.createElementNS(SVG, tag);
    for (const [name, value] of Object.entries(attrs || {})) {
      if (value === null || value === undefined) continue;
      if (name === "text") node.textContent = value;
      else node.setAttribute(name, value);
    }
    for (const child of children) if (child) node.append(child);
    return node;
  }
  const none = (text) => el("span", { class: "none", text: text || "无数据" });
  const value = (v) => (v === null || v === undefined || v === "" ? none() : String(v));
  function fields(rows) {
    const list = el("dl", { class: "fields" });
    for (const [label, content] of rows) list.append(el("dt", { text: label }), el("dd", {}, content === null || content === undefined ? none() : content));
    return list;
  }
  function block(text, className) {
    return el("pre", { class: "block" + (className ? " " + className : ""), text: String(text) });
  }
  function jsonText(data) {
    return JSON.stringify(data, null, 2);
  }
  function collapsible(title, content, open) {
    const details = el("details", open ? { open: true } : {}, el("summary", { text: title }));
    details.append(typeof content === "string" ? block(content) : content);
    return details;
  }
  function timeText(timestamp) {
    const date = new Date(timestamp);
    if (Number.isNaN(date.getTime())) return "—";
    return date.toLocaleTimeString("zh-CN", { hour12: false });
  }
  function dateTimeText(timestamp) {
    const date = new Date(timestamp);
    if (Number.isNaN(date.getTime())) return null;
    return date.toLocaleString("zh-CN", { hour12: false });
  }
  function storage(action, key, data) {
    try {
      if (action === "get") return window.localStorage.getItem(key);
      window.localStorage.setItem(key, data);
    } catch (_) { /* storage may be unavailable */ }
    return null;
  }

  // ---------- loading ----------
  function showError(message) {
    stopPolling();
    $("empty").hidden = false;
    for (const id of ["summary", "workspace", "replay"]) $(id).hidden = true;
    const box = $("load-error");
    box.textContent = message;
    box.hidden = false;
  }

  function setRecord(record, keepPosition) {
    const previousEnd = ui.record ? ui.record.events.length : 0;
    const atEnd = !ui.record || ui.index >= previousEnd;
    ui.record = record;
    updateRunOption(record);
    if (!keepPosition) {
      ui.index = record.events.length;
      ui.node = null;
      ui.autoFit = true;
      ui.openDetail = null;
      ui.nodeCount = -1;
      stopPlaying();
    } else if (atEnd && $("follow").checked) {
      ui.index = record.events.length;
    }
    $("empty").hidden = true;
    $("load-error").hidden = true;
    for (const id of ["summary", "workspace", "replay"]) $(id).hidden = false;
    const live = !!ui.serverRun && !R.TERMINAL.has(record.run && record.run.status);
    $("follow-label").hidden = !live;
    document.title = "运行回放 · " + (R.codeSourceText(record.request && record.request.code_source) || (record.run && record.run.run_id) || "");
    if (!keepPosition) ui.follow = true;
    buildEvents(keepPosition);
    render();
  }

  function loadText(text) {
    let data;
    try { data = JSON.parse(text); } catch (_) { data = null; }
    return R.normalize(data);
  }

  async function openFile(file) {
    if (!file) return;
    stopPolling();
    ui.serverRun = null;
    $("run-select").selectedIndex = -1;
    try {
      setRecord(loadText(await file.text()));
    } catch (error) {
      showError(error.message || String(error));
    }
  }

  async function openDirectory(files) {
    stopPolling();
    ui.serverRun = null;
    $("run-select").selectedIndex = -1;
    const groups = new Map();
    for (const file of files) {
      if (!R.RECORD_FILES.includes(file.name)) continue;
      const path = file.webkitRelativePath || file.name;
      const directory = path.slice(0, Math.max(0, path.length - file.name.length - 1));
      if (!groups.has(directory)) groups.set(directory, {});
      groups.get(directory)[file.name] = file;
    }
    const usable = Array.from(groups.entries()).filter(([, entry]) => entry["events.jsonl"] || entry["state.json"]);
    if (!usable.length) { showError("所选目录中没有运行记录（events.jsonl 或 state.json）"); return; }
    usable.sort((a, b) => a[0].localeCompare(b[0]));
    ui.groups = new Map(usable);
    const select = $("dir-select");
    select.replaceChildren(...usable.map(([directory]) => el("option", { value: directory, text: directory.split("/").pop() || directory })));
    $("dir-picker").hidden = usable.length < 2;
    $("run-picker").hidden = true;
    await openGroup(usable[0][0]);
  }

  async function openGroup(directory) {
    try {
      setRecord(await R.readDirectory(ui.groups.get(directory)));
    } catch (error) {
      showError(error.message || String(error));
    }
  }

  async function fetchJson(url) {
    const response = await fetch(url, { cache: "no-store" });
    if (response.status === 400) throw new Error(R.UNSUPPORTED_RECORD);
    if (!response.ok) throw new Error(`请求失败（${response.status}）`);
    return response.json();
  }

  function runOptionText(run) {
    const title = run.task || run.goal || run.run_id.slice(0, 8);
    const status = R.STATUS_TEXT[run.status] || run.status;
    return [title, status, dateTimeText(run.updated_at)].filter(Boolean).join(" · ");
  }

  function updateRunOption(record) {
    const entry = ui.runOptions.get(ui.serverRun);
    if (!entry || record.run?.run_id !== ui.serverRun) return;
    const { run, option } = entry;
    // Detail responses carry event times. Keep the listing time until a newer event arrives.
    const latest = record.events.at(-1)?.timestamp;
    const updatedAt = Date.parse(latest) > Date.parse(run.updated_at) ? latest : run.updated_at;
    const status = record.run.status ?? run.status;
    if (status === run.status && updatedAt === run.updated_at) return;
    run.status = status;
    run.updated_at = updatedAt;
    option.textContent = runOptionText(run);
  }

  async function initServer() {
    if (!/^https?:$/.test(location.protocol)) return;
    let listing;
    try { listing = await fetchJson("api/runs"); } catch (_) { return; }
    const runs = Array.isArray(listing.runs) ? listing.runs : [];
    $("empty-hint").textContent = runs.length ? "记录只在本机读取。" : "运行目录中还没有运行；也可以打开导出的记录文件。";
    if (!runs.length) return;
    const select = $("run-select");
    select.replaceChildren(...runs.map((run) => {
      const option = el("option", { value: run.run_id, text: runOptionText(run) });
      ui.runOptions.set(run.run_id, { run, option });
      return option;
    }));
    $("run-picker").hidden = false;
    if (ui.record) {
      select.selectedIndex = -1;
      return;
    }
    const wanted = new URLSearchParams(location.hash.slice(1)).get("run");
    const chosen = runs.some((run) => run.run_id === wanted) ? wanted : runs[0].run_id;
    select.value = chosen;
    await openServerRun(chosen);
  }

  async function openServerRun(runId) {
    stopPolling();
    ui.serverRun = runId;
    $("dir-picker").hidden = true;
    const params = new URLSearchParams(location.hash.slice(1));
    params.set("run", runId);
    history.replaceState(null, "", "#" + params.toString());
    try {
      const record = await fetchJson("api/runs/" + encodeURIComponent(runId) + "?patch=0");
      if (ui.serverRun !== runId) return;
      setRecord(R.normalize(record, { deferPatch: true }));
      applyHash();
    } catch (error) {
      showError(error.message || String(error));
      return;
    }
    schedulePoll();
  }

  function schedulePoll() {
    stopPolling();
    if (!ui.serverRun || !ui.record || R.TERMINAL.has(ui.record.run && ui.record.run.status)) return;
    ui.poll = setTimeout(poll, POLL_MS);
  }
  function stopPolling() {
    if (ui.poll) clearTimeout(ui.poll);
    ui.poll = null;
  }
  async function poll() {
    const runId = ui.serverRun;
    try {
      const update = await fetchJson(`api/runs/${encodeURIComponent(runId)}?after=${R.lastSequence(ui.record)}&offset=${ui.record.event_offset || 0}&patch=0`);
      if (runId !== ui.serverRun) return;
      setRecord(R.merge(ui.record, update, { deferPatch: true }), true);
    } catch (_) { /* retry on the next tick */ }
    if (runId === ui.serverRun) schedulePoll();
  }

  // ---------- rendering ----------
  function currentSequence() {
    const events = ui.record.events;
    return ui.index > 0 ? Number(events[ui.index - 1].sequence) || 0 : 0;
  }

  function render() {
    const record = ui.record;
    const state = R.project(record, ui.index > 0 ? currentSequence() : -1);
    const atEnd = ui.index >= record.events.length;
    renderSummary(R.summarize(record, state, atEnd));
    renderGraph(state);
    renderCaption(state);
    updateEvents();
    renderTab(state, atEnd);
    renderReplay();
  }

  function stat(label, content, options) {
    const opts = options || {};
    const missing = content === null || content === undefined || content === "";
    const node = el("div", { class: "value" + (missing ? " unknown" : opts.tone ? " " + opts.tone : ""), title: opts.title || (missing ? null : String(content)) }, missing ? "无数据" : content);
    if (opts.small && !missing) node.append(el("small", { text: opts.small }));
    return el("div", { class: "stat" + (opts.wide ? " wide" : "") }, el("div", { class: "label", text: label }), node);
  }

  function renderSummary(s) {
    const tone = s.status === "completed" ? "ok" : (s.status === "failed" || s.status === "interrupted") ? "bad" : (s.status === "running" || s.status === "cancelling") ? "running" : null;
    const usage = s.usage ? (typeof s.usage.tokens === "number" ? s.usage.tokens.toLocaleString("zh-CN") + " tokens" : null) : null;
    const official = s.official ? s.official.text : null;
    $("summary").replaceChildren(
      stat("任务", s.task || s.goal, { wide: true, title: [s.task, s.goal].filter(Boolean).join("\n") }),
      stat("状态", s.statusText, { tone }),
      stat("后端", s.backend),
      stat("节点", String(s.nodes), { small: s.scored ? `已评分 ${s.scored}` : null }),
      stat("选父轮次", s.round),
      stat("出题版本", s.revision == null ? null : "v" + s.revision),
      stat("最高分", s.best ? R.formatNumber(s.best.value) : null, { small: s.best ? s.best.version || "评分版本无数据" : null, title: s.best ? `${s.best.node} · ${s.best.name} · ${s.best.version || "评分版本无数据"}` : null }),
      stat("用时", s.duration),
      ...(s.scorable ? [stat("首次可评分", s.scorable)] : []),
      ...(s.qualified ? [stat("首次通过评分", s.qualified)] : []),
      stat("选中", s.selected.length ? s.selected.join("、") : null),
      s.failureReason ? stat("失败原因", s.failureReason, { wide: true }) : stat("停止原因", s.stopText),
      ...(s.challenge ? [stat("满分挑战", s.challenge.text, { tone: s.challenge.incomplete ? null : s.challenge.success === true ? "ok" : s.challenge.success === false ? "bad" : "running" })] : []),
      ...(s.epochs ? [stat("整树重测", `${s.epochs} 次`)] : []),
      stat("官方评测", official, { tone: s.official && s.official.status === "passed" ? "ok" : s.official && s.official.status === "failed" ? "bad" : null }),
      stat("用量", usage, { small: s.usage && s.usage.token_usage_incomplete ? "不完整" : null }),
      stat("清理", s.cleanup ? (R.CLEANUP_TEXT[s.cleanup] || s.cleanup) : null),
    );
  }

  function truncate(text, limit) {
    const value = String(text ?? "");
    return value.length > limit ? value.slice(0, limit - 1) + "…" : value;
  }

  function roleText(role) {
    return role ? (ROLE_TEXT[role] || role) : "无数据";
  }

  function nodeStatusText(status) {
    return status ? (R.STAGE_TEXT[status] || R.NODE_TEXT[status] || status) : "无数据";
  }

  // One Author card per draft or revision of the scoring script.
  function renderAuthorLane(state, left, fresh) {
    const group = svg("g", {});
    const rounds = state.authorRounds;
    const rows = Math.max(rounds.length, 1);
    group.append(svg("rect", { class: "lane-band", x: left - 14, y: -CARD_H / 2 - 44, width: CARD_W + 28, height: rows * LANE_STEP + 44 + 6, rx: 12 }));
    group.append(svg("text", { class: "lane-title", x: left, y: -CARD_H / 2 - 18, text: "出题者（评分脚本）" }));
    if (!rounds.length) {
      const placeholder = svg("g", { class: "node lane-card pending", transform: `translate(${left},${-CARD_H / 2})` });
      placeholder.append(svg("rect", { class: "card", width: CARD_W, height: CARD_H, rx: 8 }));
      placeholder.append(svg("text", { x: 12, y: 34, text: "等待出题" }));
      group.append(placeholder);
      return group;
    }
    const current = currentSequence();
    rounds.forEach((round, index) => {
      const tone = round.failed ? "failed" : round.end === null ? "running" : "done";
      const classes = ["node", "lane-card", tone];
      if (ui.node === round.node) classes.push("focus");
      if (fresh && round.sequences.includes(current)) classes.push("fresh");
      const head = `第 ${index + 1} 轮` + (round.version !== null && round.version !== undefined ? ` · v${round.version}` : "");
      const body = (round.failed ? R.failedAuthorRound(round.retainedVersion) : round.end === null ? (round.revision ? "修订中" : "生成中") : (round.revision ? "修订完成" : "初版完成"))
        + (round.reason === "Full-score challenge" ? " · 满分挑战" : "");
      const span = [round.start, round.end].filter(Boolean).map(timeText).join("–");
      const card = svg("g", { class: classes.join(" "), transform: `translate(${left},${index * LANE_STEP - CARD_H / 2})`, "data-node": round.node, tabindex: "0", role: "button" });
      card.append(svg("title", { text: `${head}\n${body}${span ? `\n${span}` : ""}` }));
      card.append(svg("rect", { class: "card", width: CARD_W, height: CARD_H, rx: 8 }));
      card.append(svg("text", { x: 12, y: 22, text: head }));
      card.append(svg("text", { class: "sub", x: 12, y: 40, text: body }));
      if (span) card.append(svg("text", { class: "marker", x: 12, y: 53, text: span }));
      group.append(card);
    });
    return group;
  }

  function renderGraph(state) {
    const root = $("graph-root");
    const authors = state.order.filter((id) => state.nodes.get(id).role === "author");
    const lane = R.display(state.algorithm) || authors.length > 0;
    const layout = R.layout(state, lane ? new Set(authors) : null);
    const path = R.selectedPath(state);
    const selected = new Set(state.selection ? state.selection.candidates : []);
    const current = currentSequence();
    const fresh = ui.playing || ui.stepped;
    ui.stepped = false;
    const position = (id) => {
      const p = layout.positions.get(id);
      return { x: p.x * STEP_X, y: p.depth * STEP_Y };
    };
    const edges = svg("g", {});
    for (const edge of layout.edges) {
      const a = position(edge.from);
      const b = position(edge.to);
      const y1 = a.y + CARD_H / 2;
      const y2 = b.y - CARD_H / 2;
      const middle = (y1 + y2) / 2;
      const onPath = path.has(edge.from) && path.has(edge.to);
      edges.append(svg("path", {
        class: "edge" + (edge.primary ? "" : " extra") + (onPath ? " path" : ""),
        d: `M${a.x},${y1} C${a.x},${middle} ${b.x},${middle} ${b.x},${y2}`,
      }));
    }
    const nodes = svg("g", {});
    for (const id of state.order) {
      if (!layout.positions.has(id)) continue;
      const node = state.nodes.get(id);
      const p = position(id);
      const score = R.nodeScore(node);
      const classes = ["node", R.nodeTone(node)];
      if (path.has(id)) classes.push("path");
      if (selected.has(id)) classes.push("selected");
      if (ui.node === id) classes.push("focus");
      if (fresh && node.sequences.includes(current)) classes.push("fresh");
      const group = svg("g", { class: classes.join(" "), transform: `translate(${p.x - CARD_W / 2},${p.y - CARD_H / 2})`, "data-node": id, tabindex: "0", role: "button" });
      group.append(svg("title", { text: `${id}\n角色：${roleText(node.role)}\n状态：${nodeStatusText(node.status)}` }));
      group.append(svg("rect", { class: "card", width: CARD_W, height: CARD_H, rx: 8 }));
      group.append(svg("text", { x: 12, y: 22, text: truncate(id, score ? 13 : 19) }));
      group.append(svg("text", { class: "sub", x: 12, y: 40, text: truncate(`${roleText(node.role)} · ${nodeStatusText(node.status)}`, 22) }));
      const marks = [];
      const retry = node.retries.at(-1);
      if (retry) marks.push("补救 " + retry.attempt);
      if (node.forkSource) marks.push("补出");
      const challenge = state.challenges.filter((item) => item.parent === id).at(-1);
      if (challenge) marks.push(challenge.result?.reason === "author_revision_failed" ? "挑战未完成"
        : challenge.result ? (challenge.result.success ? "挑战达成" : "挑战未过") : "挑战中");
      const evaluated = node.evaluations.at(-1);
      if (evaluated && evaluated.revision != null) marks.push(`评分 v${evaluated.revision}`);
      else if (node.oracleRevision !== null && node.oracleRevision !== undefined && !challenge) marks.push(`评分脚本 v${node.oracleRevision}`);
      if (node.failure !== null) marks.push("回合失败");
      if (marks.length) group.append(svg("text", { class: "marker", x: 12, y: 53, text: marks.join(" · ") }));
      if (score) {
        const text = R.formatNumber(score.value);
        const width = 12 + text.length * 8;
        const tone = score.value >= 1 ? " high" : score.value <= 0 ? " low" : "";
        group.append(svg("g", { class: "badge" + tone, transform: `translate(${CARD_W - width - 8},8)` },
          svg("rect", { width, height: 22, rx: 11 }),
          svg("text", { x: width / 2, y: 15.5, "text-anchor": "middle", text })));
      }
      nodes.append(group);
    }
    const laneLeft = -CARD_W / 2 - LANE_GAP - CARD_W;
    state.authorRounds.forEach((round, index) => {
      for (const id of round.triggers || []) {
        if (!layout.positions.has(id)) continue;
        const source = position(id);
        edges.append(svg("path", { class: "edge extra", d: `M${source.x - CARD_W / 2},${source.y} L${laneLeft + CARD_W},${index * LANE_STEP}` },
          svg("title", { text: `${id} 触发第 ${index + 1} 轮修订` })));
      }
    });
    if (lane) root.replaceChildren(renderAuthorLane(state, laneLeft, fresh), edges, nodes);
    else root.replaceChildren(edges, nodes);
    $("graph-empty").hidden = state.order.length > 0;
    const laneRows = lane ? Math.max(state.authorRounds.length, 1) : 0;
    ui.bounds = {
      minX: lane ? laneLeft - 14 : -CARD_W / 2, minY: lane ? -CARD_H / 2 - 44 : -CARD_H / 2,
      maxX: (layout.width - 1) * STEP_X + CARD_W / 2,
      maxY: Math.max(layout.depth * STEP_Y + CARD_H / 2, laneRows * LANE_STEP - CARD_H / 2 + 6),
    };
    const drawn = state.order.length + state.authorRounds.length;
    if (ui.autoFit) {
      const event = state.currentEvent;
      const target = event && R.describe(event).node;
      const round = target === "author" ? state.authorRounds.at(-1) : null;
      const terminal = R.TERMINAL.has(state.status);
      if ((fresh || (ui.serverRun && $("follow").checked)) && !terminal && (layout.positions.has(target) || round)) {
        const points = round ? [{ x: laneLeft + CARD_W / 2, y: state.authorRounds.indexOf(round) * LANE_STEP },
          ...(round.triggers || []).filter((id) => layout.positions.has(id)).map(position)] : [position(target)];
        fit({ minX: Math.min(...points.map((p) => p.x)) - CARD_W / 2, maxX: Math.max(...points.map((p) => p.x)) + CARD_W / 2,
          minY: Math.min(...points.map((p) => p.y)) - CARD_H / 2, maxY: Math.max(...points.map((p) => p.y)) + CARD_H / 2 });
      } else if (terminal || drawn !== ui.nodeCount) fit();
    }
    ui.nodeCount = drawn;
    applyView();
  }

  function fit(bounds = ui.bounds) {
    const box = $("graph").getBoundingClientRect();
    if (!box.width || !box.height || !bounds) return;
    const pad = 56;
    const width = bounds.maxX - bounds.minX;
    const height = bounds.maxY - bounds.minY;
    const k = Math.min((box.width - pad * 2) / width, (box.height - pad * 2 - 30) / height, 1.4);
    ui.view.k = Math.max(0.15, k);
    ui.view.x = (box.width - width * ui.view.k) / 2 - bounds.minX * ui.view.k;
    ui.view.y = pad + 30 + ((box.height - pad * 2 - 30) - height * ui.view.k) / 2 - bounds.minY * ui.view.k;
  }
  function applyView() {
    $("graph-root").setAttribute("transform", `translate(${ui.view.x},${ui.view.y}) scale(${ui.view.k})`);
  }
  function zoom(factor, cx, cy) {
    const box = $("graph").getBoundingClientRect();
    const x = cx === undefined ? box.width / 2 : cx;
    const y = cy === undefined ? box.height / 2 : cy;
    const k = Math.min(3, Math.max(0.1, ui.view.k * factor));
    ui.view.x = x - (x - ui.view.x) * (k / ui.view.k);
    ui.view.y = y - (y - ui.view.y) * (k / ui.view.k);
    ui.view.k = k;
    ui.autoFit = false;
    applyView();
  }

  // Narrated caption; a long quiet stretch before the event is shown as its own hint.
  function renderCaption(state) {
    const event = state.currentEvent || state.lastEvent;
    const caption = $("caption");
    if (!event) { caption.replaceChildren(el("span", { text: "回放开头：还没有事件" })); return; }
    const events = ui.record.events;
    const position = events.indexOf(event);
    const before = position > 0 ? events[position - 1] : null;
    const gap = before ? (Date.parse(event.timestamp) - Date.parse(before.timestamp)) / 1000 : 0;
    caption.replaceChildren(...[
      el("span", { class: "caption-meta", text: `#${event.sequence} · ${timeText(event.timestamp)}` }),
      gap >= 60 ? el("span", { class: "caption-gap", text: `（距上一步 ${R.durationText(before.timestamp, event.timestamp)}）` }) : null,
      el("span", { class: "caption-text", text: R.narrate(event, state) }),
    ].filter(Boolean));
  }

  // ---------- event list ----------
  function buildEvents(append) {
    const list = $("events");
    if (!append) list.replaceChildren();
    const first = list.children.length;
    const rows = ui.record.events.slice(first).map((event, offset) => {
      const index = first + offset;
      const line = R.describe(event);
      const item = el("li", { "data-index": String(index + 1), "data-kind": event.type === "execution" ? "execution" : event.type === "artifact" ? "artifact" : line.kind });
      item.append(el("button", { type: "button", class: "event-row", title: line.text, onclick: () => onEventClick(index + 1, line.node) },
        el("span", { class: "seq", text: String(event.sequence ?? "") }),
        el("span", { class: "time", text: timeText(event.timestamp) }),
        el("span", { class: "kind " + line.kind, text: line.label }),
        el("span", { class: "text", text: line.text })));
      if (ui.openDetail === index + 1) item.append(eventDetail(event));
      return item;
    });
    for (const row of rows) list.append(row);
  }
  function eventDetail(event) {
    return el("div", { class: "event-detail" }, block(jsonText(event)));
  }
  function onEventClick(index, node) {
    stopPlaying();
    const previous = ui.openDetail;
    ui.openDetail = previous === index ? null : index;
    for (const item of $("events").children) {
      const detail = item.querySelector(".event-detail");
      if (detail) detail.remove();
      if (Number(item.dataset.index) === ui.openDetail) item.append(eventDetail(ui.record.events[index - 1]));
    }
    ui.index = index;
    if (node && ui.record.events.length) ui.node = node;
    render();
  }
  function updateEvents() {
    const list = $("events");
    let current = null;
    for (const item of list.children) {
      const index = Number(item.dataset.index);
      const future = index > ui.index;
      item.classList.toggle("future", future);
      item.classList.toggle("current", index === ui.index);
      item.hidden = ui.hidden.has(item.dataset.kind) || (future && !ui.showFuture);
      if (index === ui.index) current = item;
    }
    if (current && !current.hidden && (ui.playing || ui.follow) && ui.tab === "events") current.scrollIntoView({ block: "nearest" });
    ui.follow = false;
  }

  // ---------- tabs ----------
  function selectTab(name) {
    ui.tab = name;
    for (const button of document.querySelectorAll(".tabs button")) button.setAttribute("aria-selected", String(button.dataset.tab === name));
    for (const tab of ["events", "node", "result", "run"]) $("tab-" + tab).hidden = tab !== name;
    render();
  }

  function renderTab(state, atEnd) {
    if (ui.tab === "node") renderNode(state);
    else if (ui.tab === "result") renderResult(state, atEnd);
    else if (ui.tab === "run") renderRun(state, atEnd);
  }

  function candidateOf(id) {
    const selection = ui.record.selection;
    const candidates = selection && Array.isArray(selection.candidates) ? selection.candidates : [];
    return candidates.find((candidate) => candidate && candidate.candidate_id === id) || null;
  }

  function evidenceFor(ids) {
    const selection = ui.record.selection;
    const evidence = selection && Array.isArray(selection.evidence) ? selection.evidence : [];
    return evidence.filter((item) => item && ids.includes(item.evidence_id));
  }

  function openNode(id) {
    ui.node = id;
    selectTab("node");
  }

  function linkList(ids) {
    const span = el("span", {});
    ids.forEach((id, index) => {
      if (index) span.append("、");
      span.append(el("button", { type: "button", class: "link", text: id, onclick: () => openNode(id) }));
    });
    return span;
  }

  // Stage timeline; each stage lasts until the next one (or the replay cursor).
  function nodeStages(state, node) {
    if (!node.stages.length) {
      if (!node.history.length) return [];
      return [el("h2", { text: "状态变化" }), el("table", { class: "list" },
        el("tr", {}, el("th", { text: "#" }), el("th", { text: "时间" }), el("th", { text: "状态" })),
        node.history.map((entry) => el("tr", {}, el("td", { text: String(entry.sequence) }), el("td", { text: timeText(entry.timestamp) }), el("td", {}, value(entry.status)))))];
    }
    const until = state.lastTimestamp;
    return [el("h2", { text: "阶段" }), el("table", { class: "list" },
      el("tr", {}, ...["阶段", "开始", "用时", "检查点"].map((text) => el("th", { text }))),
      node.stages.map((stage, index) => {
        const next = node.stages[index + 1];
        const scored = stage.stage === "scoring" ? node.evaluations.find((item) => item.sequence > stage.sequence) : null;
        const end = next ? next.timestamp : scored ? scored.timestamp : (R.TERMINAL.has(state.status) ? null : until);
        return el("tr", { class: stage.error ? "bad" : null },
          el("td", { text: (R.STAGE_TEXT[stage.stage] || stage.stage || "—") + (stage.error ? " · " + stage.error : "") }),
          el("td", { text: timeText(stage.timestamp) }),
          el("td", { text: (end && R.durationText(stage.timestamp, end)) || "—" }),
          el("td", { class: "mono", text: stage.stateRef ? String(stage.stateRef).slice(0, 22) : "—" }));
      }))];
  }

  function nodeEvaluations(state, node) {
    if (!node.evaluations.length) return [];
    const parts = [el("h2", { text: "评分" }), el("table", { class: "list" },
      el("tr", {}, ...["用途", "版本", "分数", "检查项"].map((text) => el("th", { text }))),
      node.evaluations.map((item) => {
        const passed = item.checks.filter((check) => check.result === "pass").length;
        return el("tr", {},
          el("td", { text: R.PURPOSE_TEXT[item.purpose] || item.purpose || "—" }),
          el("td", { text: item.revision == null ? "—" : "v" + item.revision }),
          el("td", { text: R.formatNumber(item.score) }),
          el("td", { text: item.checks.length ? `${passed}/${item.checks.length}` : "—" }));
      }))];
    for (const item of node.evaluations) {
      const lines = item.checks.length ? item.checks.map((check) => check.line || `${check.test ?? ""} ${check.result ?? ""}`).join("\n") : String(item.feedback ?? "");
      if (lines.trim()) parts.push(collapsible(`v${item.revision ?? "?"} ${R.PURPOSE_TEXT[item.purpose] || item.purpose || ""} 反馈${item.truncated ? "（已截断）" : ""}`, lines, false));
    }
    return parts;
  }

  function nodeMessages(state, node) {
    if (!node.messages.length) return [];
    const parts = [el("h2", { text: "Agent 回复" })];
    node.messages.forEach((message, index) => {
      const title = [message.round != null ? `第 ${message.round + 1} 轮` : `第 ${index + 1} 回合`,
        message.attempt ? `补救 #${message.attempt}` : null, timeText(message.timestamp)].filter(Boolean).join(" · ");
      const body = el("div", {}, el("div", { class: "prose", text: String(message.summary || "（无可见回复）") }));
      if (message.tools.length) body.append(el("p", { class: "muted", text: "工具：" + message.tools.join(" → ") }));
      if (message.truncated) body.append(el("p", { class: "muted", text: "回复已截断。" }));
      parts.push(collapsible(title, body, index === node.messages.length - 1));
    });
    return parts;
  }

  const STEP_KIND_TEXT = { reply: "回复", thought: "思考", tool: "工具" };
  const AVAILABILITY_TEXT = { complete: "完整", partial: "部分", unavailable: "未采集" };
  const TOOL_STATUS_TEXT = { completed: "完成", error: "出错", failed: "失败", running: "进行中", pending: "等待", cancelled: "已取消" };

  function stepDuration(ms) {
    if (typeof ms !== "number" || !Number.isFinite(ms) || ms < 0) return "";
    return ms < 1000 ? `${Math.round(ms)} ms` : `${(ms / 1000).toFixed(ms < 10000 ? 1 : 0)} s`;
  }

  // One step of an agent turn: time, kind, what it did, then its excerpts.
  function traceStep(step, start) {
    const observed = step.timing_source === "observed";
    const at = typeof step.at === "number" && typeof start === "number"
      ? (observed ? "≈" : "") + "+" + stepDuration(step.at - start)
      : "";
    const head = el("div", { class: "trace-head" },
      el("span", { class: "trace-at mono", text: at || "—" }),
      el("span", { class: "trace-kind " + (step.kind || "other"), text: STEP_KIND_TEXT[step.kind] || step.kind || "步骤" }));
    if (step.kind === "tool") {
      head.append(el("span", { class: "mono", text: String(step.tool || "—") }));
      if (step.status) head.append(el("span", { class: "pill" + (/error|fail/.test(step.status) ? " bad" : ""), text: TOOL_STATUS_TEXT[step.status] || step.status }));
    }
    const duration = stepDuration(step.duration_ms);
    if (duration) head.append(el("span", { class: "muted", text: (observed ? "约 " : "") + duration }));
    const item = el("li", { class: "trace-step" }, head);
    const cut = step.truncated ? "（已截断）" : "";
    if (step.kind === "tool") {
      if (step.args_excerpt) item.append(el("div", { class: "trace-args mono", text: String(step.args_excerpt) }));
      if (step.output_excerpt) item.append(collapsible("输出" + cut, String(step.output_excerpt), false));
    } else if (step.text_excerpt) {
      item.append(el("div", { class: "prose trace-text" + (step.kind === "thought" ? " muted" : ""), text: String(step.text_excerpt) + (cut ? "\n" + cut : "") }));
    }
    return item;
  }

  // Agent turns bound to this node, read up to the replay cursor.
  function nodeTraces(state, node) {
    const traces = window.XGTurnTraces
      ? window.XGTurnTraces.readTurnTraces(ui.record, { node_id: node.id, through_seq: currentSequence() })
      : [];
    if (!traces.length) return [];
    const parts = [el("h2", { text: "执行轨迹" })];
    traces.forEach((trace, index) => {
      const tools = trace.steps.filter((step) => step.kind === "tool").length;
      const title = [`第 ${index + 1} 回合`, trace.attempt ? `补救 #${trace.attempt}` : null,
        `${trace.steps.length} 步` + (tools ? `（工具 ${tools}）` : ""),
        AVAILABILITY_TEXT[trace.availability] || trace.availability].filter(Boolean).join(" · ");
      let content;
      if (!trace.steps.length) {
        content = el("p", { class: "none", text: trace.availability === "unavailable" ? "该 Agent 没有提供这一回合的步骤。" : "这一回合没有步骤。" });
      } else {
        const start = trace.steps.map((step) => step.at).find((at) => typeof at === "number");
        content = el("ol", { class: "trace" }, trace.steps.map((step) => traceStep(step, start)));
        if (trace.availability === "partial") content = el("div", {}, el("p", { class: "muted", text: "Agent 只提供了部分字段，缺少的内容不显示。" }), content);
      }
      parts.push(collapsible(title, content, index === traces.length - 1));
    });
    return parts;
  }

  // Author node: one entry per draft or revision, with its trigger and script diff.
  function authorRounds(state) {
    if (!state.authorRounds.length) return [];
    const parts = [el("h2", { text: "出题轮次" })];
    state.authorRounds.forEach((round, index) => {
      const rows = [
        ["结果", round.failed ? R.failedAuthorRound(round.retainedVersion) : round.end === null ? "进行中" : (round.version == null ? "未改动" : "v" + round.version)],
        ["触发", round.triggers && round.triggers.length ? linkList(round.triggers) : none("初稿")],
        ...(round.reason ? [["原因", round.reason === "Full-score challenge" ? "满分挑战" : round.reason]] : []),
        ...(round.failureReason && round.failureReason !== round.reason ? [["失败原因", round.failureReason]] : []),
        ["时间", [round.start, round.end].filter(Boolean).map(timeText).join("–") || none()],
      ];
      parts.push(el("h3", { text: `第 ${index + 1} 轮` }), fields(rows));
      if (round.diff) parts.push(collapsible("评分脚本改动", diffBlock(round.diff), false));
    });
    return parts;
  }

  function renderNode(state) {
    const body = $("tab-node");
    if (!ui.node) { body.replaceChildren(el("p", { class: "none", text: "点击分支图中的节点查看详情。" })); return; }
    const node = state.nodes.get(ui.node);
    if (!node) { body.replaceChildren(el("p", { class: "none", text: `节点 ${ui.node} 在当前回放位置还没有出现。` })); return; }
    const score = R.nodeScore(node);
    const parts = [
      el("h2", { text: "节点" }),
      fields([
        ["ID", el("span", { class: "mono", text: node.id })],
        ["角色", roleText(node.role)],
        ["状态", R.STAGE_TEXT[node.status] || nodeStatusText(node.status)],
        ...(node.role === "author" ? [] : [
          ["父节点", node.parents.length ? node.parents.join("、") : none("无")],
          ["分数", score ? `${R.formatNumber(score.value)}（${score.name}）` : "—"],
          ["评分版本", score ? value(score.version) : none()],
        ]),
      ]),
    ];
    const algorithmDetails = [];
    if (node.product) {
      const { first, shallowest, representative, winner } = node.product;
      algorithmDetails.push(["相同补丁", node.product.sources.join("、")],
        ["首次出现", `${first.node} · #${first.sequence} · 深度 ${first.depth ?? "—"}`],
        ["最浅深度", Number.isFinite(shallowest) ? String(shallowest) : "—"],
        ["终选代表", representative ?? "—"], ["赢家", winner ?? "—"]);
    }
    if (node.retention) algorithmDetails.push(["留存状态", node.retention]);
    if (node.comparable === false) algorithmDetails.push(["交付核对", "无法确认与候选一致"]);
    if (node.decision) algorithmDetails.push(["终选", node.decision.reason || node.decision.label || "—"]);
    if (node.expandedFrom) algorithmDetails.push(["扩展自", node.expandedFrom]);
    if (node.forkSource) algorithmDetails.push(["补出", `由 ${node.forkSource} 触发`]);
    if (node.oracleRevision !== null && node.oracleRevision !== undefined) algorithmDetails.push(["测试修订", `第 ${node.oracleRevision} 版`]);
    if (node.failure !== null) algorithmDetails.push(["回合失败", el("span", { class: "prose", text: node.failure || "（无原因）" })]);
    if (algorithmDetails.length) parts.push(el("h2", { text: "算法详情" }), fields(algorithmDetails));
    if (node.role === "author") parts.push(...authorRounds(state));
    parts.push(...nodeStages(state, node), ...nodeEvaluations(state, node), ...nodeMessages(state, node), ...nodeTraces(state, node));
    for (const challenge of state.challenges.filter((item) => item.parent === node.id)) {
      const result = challenge.result;
      parts.push(el("h2", { text: "满分挑战" }), fields([
        ["挑战前版本", `v${challenge.revision ?? "—"}`],
        ["结果", result ? el("span", { class: "pill " + (result.success ? "ok" : "bad"), text: result.success ? "达成" : "未通过" }) : none("进行中或结果未知")],
        ["通过规则", result ? (R.MODE_TEXT[result.mode] || value(result.mode)) : none()],
        ["通过节点", result && result.passed.length ? linkList(result.passed) : none("无")],
      ]));
    }
    for (const choice of node.choices) {
      parts.push(el("h2", { text: `第 ${choice.round} 轮选父` }), el("table", { class: "list" },
        el("tr", {}, ...["候选", "访问次数", "UCT"].map((text) => el("th", { text }))),
        choice.candidates.map((candidate) => el("tr", { class: candidate.node_id === choice.node ? "selected" : null },
          el("td", { text: String(candidate.node_id ?? "—") }), el("td", { text: String(candidate.visits ?? 0) }), el("td", { text: R.uctText(candidate.uct) })))));
    }
    if (node.retries.length) {
      parts.push(el("h2", { text: "补救" }), el("table", { class: "list" },
        el("tr", {}, ...["次数", "原因", "时间"].map((text) => el("th", { text }))),
        node.retries.map((retry) => el("tr", {}, el("td", { text: String(retry.attempt ?? "—") }), el("td", { text: String(retry.reason ?? "—") }), el("td", { text: timeText(retry.timestamp) })))));
    }
    if (node.scores.length && !node.evaluations.length) {
      parts.push(el("h2", { text: "评分记录" }), el("table", { class: "list" },
        el("tr", {}, el("th", { text: "#" }), el("th", { text: "指标" }), el("th", { text: "版本" })),
        node.scores.map((entry) => el("tr", {},
          el("td", { text: String(entry.sequence) }),
          el("td", { text: Object.entries(entry.metrics).map(([name, number]) => `${name}=${R.formatNumber(number)}`).join(", ") || "—" }),
          el("td", {}, value(entry.version))))));
    }
    const candidate = ui.index === ui.record.events.length ? candidateOf(node.id) : null;
    if (candidate) {
      parts.push(el("h2", { text: "候选" }), fields([
        ["状态 ID", value(candidate.state_id)],
        ["停止原因", value(candidate.stop_reason)],
        ["分数", typeof candidate.score === "number" ? R.formatNumber(candidate.score) : "—"],
      ]));
      if (candidate.summary) parts.push(collapsible("候选摘要", String(candidate.summary)));
      const refs = Array.isArray(candidate.evidence_refs) ? candidate.evidence_refs : [];
      for (const item of evidenceFor(refs.concat(["official:" + node.id]))) parts.push(collapsible(`证据 · ${item.kind || "—"} · ${item.evidence_id}`, String(item.content ?? "")));
    }
    const related = node.sequences.filter((sequence, index, all) => all.indexOf(sequence) === index);
    if (related.length) {
      parts.push(el("h2", { text: "相关事件" }), el("table", { class: "list" }, related.map((sequence) => {
        const event = ui.record.events.find((item) => Number(item.sequence) === sequence);
        const line = event ? R.describe(event) : { label: "—", text: "" };
        return el("tr", {}, el("td", { text: String(sequence) }), el("td", { text: line.label }), el("td", { text: line.text }));
      })));
    }
    body.replaceChildren(...parts);
  }

  function diffBlock(text) {
    const pre = el("pre", { class: "block diff" });
    for (const line of String(text).split("\n")) {
      let kind = null;
      if (/^(diff --git|index |--- |\+\+\+ )/.test(line)) kind = "meta";
      else if (line.startsWith("@@")) kind = "hunk";
      else if (line.startsWith("+")) kind = "add";
      else if (line.startsWith("-")) kind = "del";
      pre.append(el("span", { class: kind, text: line + "\n" }));
    }
    return pre;
  }

  function renderResult(state, atEnd) {
    const record = ui.record;
    const body = $("tab-result");
    const parts = [];
    if (!atEnd) parts.push(el("p", { class: "muted", text: "回放尚未到结尾；以下是运行的最终结果。" }));
    const result = record.result;
    const run = record.run || {};
    parts.push(el("h2", { text: "结果" }), fields([
      ["状态", value(R.STATUS_TEXT[run.status] || run.status)],
      ["摘要", value(result ? result.summary : run.summary)],
      ["停止原因", result && result.stop_reason ? (R.STOP_TEXT[result.stop_reason] || result.stop_reason) : none()],
      ["选中", value(result && result.selected_candidate_id)],
      ["限制", result && result.limitations && result.limitations.length ? el("span", { class: "prose", text: result.limitations.join("\n") }) : none("无")],
    ]));
    if (record.failure) parts.push(el("h2", { text: "失败" }), fields([["代码", value(record.failure.code)], ["说明", el("span", { class: "prose", text: record.failure.message ?? "" })]]));
    const official = R.officialEvaluation(record);
    if (official) parts.push(el("h2", { text: "官方评测" }), fields([["结论", el("span", { class: "pill " + (official.status === "passed" ? "ok" : official.status === "failed" ? "bad" : ""), text: official.text })], ["候选", value(official.candidate)]]));
    if (state.official) {
      parts.push(el("h2", { text: "逐项官测" }));
      const report = state.official;
      parts.push(fields([["评测器", report.status], ["候选", report.node_id]]));
      if (report.tests == null) parts.push(none("未采集逐项结果"));
      else {
        const table = el("table", { class: "list" }, el("tr", {}, ...["分组", "结果", "测试"].map((text) => el("th", { text }))));
        for (const [group, outcomes] of Object.entries(report.tests)) {
          for (const [status, tests] of Object.entries(outcomes)) {
            for (const test of tests) table.append(el("tr", {}, ...[group, status, test].map((text) => el("td", { text }))));
          }
        }
        parts.push(table);
      }
    }
    if (result && result.answer) parts.push(el("h2", { text: "回答" }), el("div", { class: "prose", text: result.answer }));
    const selection = record.selection;
    const candidates = selection && Array.isArray(selection.candidates) ? selection.candidates : [];
    if (candidates.length) {
      const chosen = selection.selected_candidate_id;
      parts.push(el("h2", { text: "候选" }), el("table", { class: "list" },
        el("tr", {}, el("th", { text: "候选" }), el("th", { text: "分数" }), el("th", { text: "评分版本" })),
        candidates.map((candidate) => el("tr", {
          class: candidate.candidate_id === chosen ? "selected" : null, "data-node": candidate.candidate_id,
          onclick: () => { ui.node = candidate.candidate_id; selectTab("node"); },
        }, el("td", { text: String(candidate.candidate_id ?? "—") }), el("td", { text: typeof candidate.score === "number" ? R.formatNumber(candidate.score) : "—" }), el("td", {}, value(candidate.evaluation_version))))));
    }
    const evidence = selection && Array.isArray(selection.evidence) ? selection.evidence : [];
    if (evidence.length) {
      parts.push(el("h2", { text: "证据" }));
      for (const item of evidence) parts.push(collapsible(`${item.kind || "—"} · ${item.evidence_id || "—"}`, String(item.content ?? "")));
    }
    parts.push(el("h2", { text: "补丁" }));
    const status = record.patch_view.status;
    if (status === "delivered" && record.patch !== null) {
      parts.push(record.patch === "" ? none("无改动") : diffBlock(record.patch));
    } else if (status === "delivered" && ui.serverRun) {
      parts.push(el("button", { type: "button", onclick: async () => {
        const id = ui.serverRun;
        try {
          const update = await fetchJson(`api/runs/${encodeURIComponent(id)}?after=${R.lastSequence(ui.record)}&offset=${ui.record.event_offset || 0}`);
          if (ui.serverRun === id) setRecord(R.merge(ui.record, update), true);
        } catch (error) { showError(error.message || String(error)); }
      } }, "读取完整补丁"));
    } else {
      parts.push(none({ damaged: "已登记的补丁缺失或损坏", omitted: "补丁超过导出大小限制", unregistered: "无补丁" }[status]));
    }
    const artifacts = result && Array.isArray(result.artifacts) ? result.artifacts : [];
    if (artifacts.length || record.omitted.length) {
      parts.push(el("h2", { text: "产物" }), el("table", { class: "list" },
        el("tr", {}, el("th", { text: "产物" }), el("th", { text: "类型" }), el("th", { text: "说明" })),
        artifacts.map((item) => el("tr", {}, el("td", { text: String(item.artifact_id ?? "—") }), el("td", { text: String(item.kind ?? "—") }), el("td", { text: item.media_type || "" }))),
        record.omitted.map((item) => el("tr", {}, el("td", { text: String(item.artifact_id ?? "—") }), el("td", { text: "未放入记录" }), el("td", { text: `${item.reason ?? ""}${typeof item.bytes === "number" ? " · " + item.bytes.toLocaleString("zh-CN") + " 字节" : ""}` })))));
    }
    if (record.cleanup) parts.push(el("h2", { text: "清理" }), block(jsonText(record.cleanup)));
    body.replaceChildren(...parts);
  }

  function renderRun(state, atEnd) {
    const record = ui.record;
    const request = record.request;
    const run = record.run || {};
    const parts = [el("h2", { text: "运行" }), fields([
      ["运行 ID", value(run.run_id)],
      ["状态", value(R.STATUS_TEXT[run.status] || run.status)],
      ["后端", value(run.backend)],
      ["来源会话", run.source_session ? value(run.source_session.session_id) : none("无")],
      ["导出时间", value(record.exported_at && dateTimeText(record.exported_at))],
    ])];
    if (!request) {
      parts.push(el("h2", { text: "请求" }), none("记录中没有运行请求"));
    } else {
      const config = request.config || {};
      const algorithm = config.algorithm || {};
      const backend = config.backend || {};
      parts.push(el("h2", { text: "请求" }), fields([
        ["目标", value(request.goal)],
        ["代码来源", value(R.codeSourceText(request.code_source))],
        ["网络策略", value(config.network_policy)],
        ["后端选择", value(backend.selection === "explicit" ? backend.backend : backend.selection)],
        ["算法", value([algorithm.namespace, algorithm.version].filter(Boolean).join(" "))],
      ]));
      if (request.content) parts.push(collapsible("任务内容", String(request.content), false));
      if (algorithm.parameters) parts.push(collapsible("算法参数", jsonText(algorithm.parameters), false));
      if (config.requirements) parts.push(collapsible("执行要求", jsonText(config.requirements), false));
    }
    if (state.paired) parts.push(el("h2", { text: "对照运行" }), block(jsonText(state.paired)));
    if (state.selection_review) parts.push(el("h2", { text: "终选" }), block(jsonText(state.selection_review)));
    if (state.jobs.size) {
      parts.push(el("h2", { text: "逐项用量" }), el("table", { class: "list" },
        el("tr", {}, ...["任务", "角色", "尝试", "配置", "模型", "状态", "Tokens", "评分等待时间 (ms)"].map(text => el("th", { text }))),
        Array.from(state.jobs, ([id, job]) => {
          const binding = state.bindings.get(id);
          return el("tr", {}, ...[id, binding?.node_id ?? (job.kind === "exec" ? "命令" : "未知"),
            binding?.attempt, job.profile, job.model, job.status, job.total_tokens, job.elapsed_ms].map(item => el("td", {}, value(item))));
        })));
    }
    const usage = atEnd ? record.usage : state.usage;
    if (usage) parts.push(el("h2", { text: "用量" }), block(jsonText(usage)));
    const known = new Set(["format", "exported_at", "run", "request", "usage", "result", "failure", "events", "selection", "patch", "patch_view", "cleanup", "omitted"]);
    const extra = Object.keys(record).filter((key) => !known.has(key));
    if (extra.length) {
      parts.push(el("h2", { text: "其他字段" }));
      for (const key of extra) parts.push(collapsible(key, jsonText(record[key])));
    }
    $("tab-run").replaceChildren(...parts);
  }

  // ---------- replay ----------
  function renderReplay() {
    const total = ui.record.events.length;
    const scrub = $("scrub");
    scrub.max = String(total);
    scrub.value = String(ui.index);
    const event = ui.index > 0 ? ui.record.events[ui.index - 1] : null;
    $("position").textContent = `${ui.index} / ${total}` + (event ? ` · ${timeText(event.timestamp)}` : "");
    $("play").textContent = ui.playing ? "❚❚" : "▶";
    $("play").title = ui.playing ? "暂停（空格）" : "播放（空格）";
  }
  function goTo(index, stepped) {
    const total = ui.record ? ui.record.events.length : 0;
    ui.index = Math.max(0, Math.min(total, index));
    ui.stepped = !!stepped;
    ui.follow = true;
    render();
  }
  function stopPlaying() {
    ui.playing = false;
    if (ui.timer) clearTimeout(ui.timer);
    ui.timer = null;
  }
  function tick() {
    if (!ui.playing) return;
    if (ui.index >= ui.record.events.length) { stopPlaying(); renderReplay(); return; }
    goTo(ui.index + 1, true);
    ui.timer = setTimeout(tick, Number($("speed").value));
  }
  function togglePlay() {
    if (!ui.record) return;
    if (ui.playing) { stopPlaying(); renderReplay(); return; }
    if (ui.index >= ui.record.events.length) ui.index = 0;
    ui.playing = true;
    tick();
  }

  function togglePresent() {
    const on = document.body.classList.toggle("present");
    $("present").setAttribute("aria-pressed", String(on));
    ui.autoFit = true;
    requestAnimationFrame(() => { fit(); applyView(); });
  }

  // ---------- wiring ----------
  function wire() {
    $("file-input").addEventListener("change", (event) => { openFile(event.target.files[0]); event.target.value = ""; });
    $("dir-input").addEventListener("change", (event) => { openDirectory(Array.from(event.target.files)); event.target.value = ""; });
    $("dir-select").addEventListener("change", (event) => openGroup(event.target.value));
    $("run-select").addEventListener("change", (event) => openServerRun(event.target.value));
    for (const button of document.querySelectorAll(".tabs button")) button.addEventListener("click", () => selectTab(button.dataset.tab));
    for (const box of document.querySelectorAll("#filters input[data-kind]")) {
      box.addEventListener("change", () => { if (box.checked) ui.hidden.delete(box.dataset.kind); else ui.hidden.add(box.dataset.kind); updateEvents(); });
    }
    $("future-toggle").addEventListener("change", (event) => { ui.showFuture = event.target.checked; updateEvents(); });
    $("play").addEventListener("click", togglePlay);
    $("to-start").addEventListener("click", () => { stopPlaying(); goTo(0); });
    $("to-end").addEventListener("click", () => { stopPlaying(); goTo(Infinity); });
    $("step-back").addEventListener("click", () => { stopPlaying(); goTo(ui.index - 1); });
    $("step-forward").addEventListener("click", () => { stopPlaying(); goTo(ui.index + 1, true); });
    $("scrub").addEventListener("input", (event) => { stopPlaying(); goTo(Number(event.target.value)); });
    $("zoom-in").addEventListener("click", () => zoom(1.25));
    $("zoom-out").addEventListener("click", () => zoom(0.8));
    $("zoom-fit").addEventListener("click", () => { ui.autoFit = true; fit(); applyView(); });
    $("present").addEventListener("click", togglePresent);
    $("theme-toggle").addEventListener("click", () => {
      const dark = document.documentElement.dataset.theme
        ? document.documentElement.dataset.theme === "dark"
        : window.matchMedia("(prefers-color-scheme: dark)").matches;
      document.documentElement.dataset.theme = dark ? "light" : "dark";
      storage("set", "viewer-theme", document.documentElement.dataset.theme);
    });

    const graph = $("graph");
    let drag = null;
    graph.addEventListener("pointerdown", (event) => {
      if (event.button !== 0) return;
      drag = { x: event.clientX, y: event.clientY, vx: ui.view.x, vy: ui.view.y, moved: false, id: event.pointerId };
    });
    graph.addEventListener("pointermove", (event) => {
      if (!drag) return;
      const dx = event.clientX - drag.x;
      const dy = event.clientY - drag.y;
      if (!drag.moved && Math.hypot(dx, dy) < 4) return;
      if (!drag.moved) { drag.moved = true; graph.setPointerCapture(drag.id); graph.classList.add("dragging"); }
      ui.view.x = drag.vx + dx;
      ui.view.y = drag.vy + dy;
      ui.autoFit = false;
      applyView();
    });
    const endDrag = (event) => {
      if (!drag) return;
      const moved = drag.moved;
      drag = null;
      graph.classList.remove("dragging");
      if (moved) return;
      const target = event.target.closest && event.target.closest("[data-node]");
      if (target) { ui.node = target.dataset.node; selectTab("node"); }
    };
    graph.addEventListener("pointerup", endDrag);
    graph.addEventListener("pointercancel", () => { drag = null; graph.classList.remove("dragging"); });
    graph.addEventListener("wheel", (event) => {
      event.preventDefault();
      const box = graph.getBoundingClientRect();
      zoom(event.deltaY < 0 ? 1.12 : 1 / 1.12, event.clientX - box.left, event.clientY - box.top);
    }, { passive: false });
    graph.addEventListener("keydown", (event) => {
      const target = event.target.closest && event.target.closest("[data-node]");
      if (target && (event.key === "Enter" || event.key === " ")) { event.preventDefault(); ui.node = target.dataset.node; selectTab("node"); }
    });
    window.addEventListener("resize", () => { if (ui.record && ui.autoFit) { fit(); applyView(); } });

    document.addEventListener("keydown", (event) => {
      if (!ui.record || event.target.closest("input, select, textarea, [data-node]")) return;
      if (event.key === " ") { event.preventDefault(); togglePlay(); }
      else if (event.key === "ArrowLeft") { stopPlaying(); goTo(ui.index - 1); }
      else if (event.key === "ArrowRight") { stopPlaying(); goTo(ui.index + 1, true); }
      else if (event.key === "p" || event.key === "P") togglePresent();
    });

    document.addEventListener("dragover", (event) => { event.preventDefault(); $("drop").classList.add("over"); });
    document.addEventListener("dragleave", (event) => { if (!event.relatedTarget) $("drop").classList.remove("over"); });
    document.addEventListener("drop", (event) => {
      event.preventDefault();
      $("drop").classList.remove("over");
      const file = event.dataTransfer && event.dataTransfer.files[0];
      if (file) openFile(file);
    });
  }

  // Optional deep link: #run=<id>&tab=<events|node|result|run>&node=<id>
  function applyHash() {
    const params = new URLSearchParams(location.hash.slice(1));
    if (params.get("node")) ui.node = params.get("node");
    const tab = params.get("tab");
    if (["events", "node", "result", "run"].includes(tab)) selectTab(tab);
  }
  window.addEventListener("hashchange", () => { if (ui.record) applyHash(); });

  const theme = storage("get", "viewer-theme");
  if (theme === "light" || theme === "dark") document.documentElement.dataset.theme = theme;
  wire();
  initServer();
})();
