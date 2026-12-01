// Pure replay computations over run records (urn:xgovernor:run-record:1).
// No DOM access: app.js renders what these functions return.
(function (root) {
  "use strict";

  const FORMAT = "urn:xgovernor:run-record:1";
  const RECORD_FILES = ["state.json", "config.json", "usage.json", "result.json", "selection.json", "cleanup.json", "failure.json", "events.jsonl", "selected.patch"];
  const TERMINAL = new Set(["completed", "cancelled", "failed", "interrupted"]);
  const STATUS_TEXT = {
    accepted: "已接受", running: "运行中", cancelling: "取消中", completed: "已完成",
    cancelled: "已取消", failed: "失败", interrupted: "中断",
  };
  const CLEANUP_TEXT = { pending: "进行中", complete: "已完成", unknown: "未确认", failed: "失败" };
  const STOP_TEXT = {
    token_budget: "Token 预算用尽", time_budget: "时间预算用尽", node_budget: "节点数上限",
    token_usage_incomplete: "用量不完整", budget_exhausted: "预算用尽",
  };

  function parseLines(text) {
    const events = [];
    for (const line of String(text).split("\n")) {
      if (!line.trim()) continue;
      try { events.push(JSON.parse(line)); } catch (_) { break; }
    }
    return events;
  }

  function parseJson(text) {
    if (text === undefined || text === null) return null;
    try { return JSON.parse(text); } catch (_) { return null; }
  }

  // Build a record from the text of run-directory files keyed by file name.
  function fromFiles(files) {
    const run = parseJson(files["state.json"]);
    const projection = run?.record || {};
    let patchView = run?.patch_view || { status: "unregistered" };
    let patch = null;
    if (patchView.status === "delivered") {
      const bytes = files["selected.patch"];
      const isBuffer = bytes instanceof ArrayBuffer || ArrayBuffer.isView(bytes);
      if (isBuffer && bytes.byteLength === patchView.bytes) {
        try {
          patch = new TextDecoder("utf-8", { fatal: true }).decode(bytes);
        } catch (_) {
          // Invalid UTF-8 leaves the registered patch damaged.
        }
      }
      if (patch === null) patchView = { status: "damaged" };
    }
    if (run && typeof run === "object") {
      delete run.record;
      delete run.patch_view;
    }
    const projected = (key, filename) => Object.hasOwn(projection, key) ? projection[key] : parseJson(files[filename]);
    const events = files["events.jsonl"] !== undefined ? parseLines(files["events.jsonl"]) : [];
    const omitted = [];
    if (patchView.status === "omitted" || patchView.status === "damaged") {
      omitted.push({
        artifact_id: "selected.patch", bytes: patchView.bytes || 0,
        reason: patchView.status === "omitted" ? "size_limit" : "damaged",
      });
    }
    const record = {
      format: FORMAT,
      exported_at: null,
      run,
      request: parseJson(files["config.json"]) || projected("request", "config.json"),
      usage: projected("usage", "usage.json"),
      result: projected("result", "result.json"),
      failure: projected("failure", "failure.json"),
      events: Number.isInteger(projection.last_sequence)
        ? events.filter((event) => event.sequence <= projection.last_sequence) : events,
      selection: parseJson(files["selection.json"]),
      patch,
      patch_view: patchView,
      cleanup: parseJson(files["cleanup.json"]),
      omitted,
    };
    return normalize(record);
  }

  // Accept an exported record; unknown top-level fields are kept untouched.
  function normalize(input) {
    if (!input || typeof input !== "object" || Array.isArray(input)) throw new Error("不是运行记录");
    if (input.format !== undefined && input.format !== FORMAT) throw new Error("不支持的记录格式：" + String(input.format));
    const record = Object.assign({}, input);
    record.format = FORMAT;
    record.events = Array.isArray(input.events) ? input.events.filter((e) => e && typeof e === "object") : [];
    record.events.sort((a, b) => (Number(a.sequence) || 0) - (Number(b.sequence) || 0));
    // A saved `xg-go result` response wraps the run result; unwrap it.
    const wrapped = record.result;
    if (wrapped && typeof wrapped === "object" && "run" in wrapped && "result" in wrapped && !("summary" in wrapped)) {
      record.result = wrapped.result;
      if (!record.failure && wrapped.failure) record.failure = wrapped.failure;
      if (!record.run && wrapped.run) record.run = wrapped.run;
    }
    if (record.result && record.selection) {
      record.result = Object.assign({}, record.result, {
        answer: record.result.answer || record.selection.answer,
        limitations: record.result.limitations?.length ? record.result.limitations : record.selection.limitations,
      });
    }
    for (const key of ["run", "request", "usage", "result", "failure", "selection", "patch", "cleanup"]) {
      if (record[key] === undefined) record[key] = null;
    }
    if (!Array.isArray(record.omitted)) record.omitted = [];
    if (!record.run && record.events.length) record.run = { run_id: record.events[0].run_id || null };
    return record;
  }

  // Append events delivered after a cursor (follow mode); keeps sequences unique.
  function merge(record, update) {
    const next = normalize(Object.assign({}, record, update, { events: [] }));
    const seen = new Set();
    const events = [];
    for (const event of record.events.concat(update.events || [])) {
      const key = Number(event.sequence);
      if (seen.has(key)) continue;
      seen.add(key);
      events.push(event);
    }
    next.events = events.sort((a, b) => Number(a.sequence) - Number(b.sequence));
    return next;
  }

  function lastSequence(record) {
    const events = record.events;
    return events.length ? Number(events[events.length - 1].sequence) || 0 : 0;
  }

  function primaryScore(metrics) {
    if (!metrics || typeof metrics !== "object") return null;
    if (typeof metrics.score === "number") return { name: "score", value: metrics.score };
    const names = Object.keys(metrics).filter((name) => typeof metrics[name] === "number").sort();
    return names.length ? { name: names[0], value: metrics[names[0]] } : null;
  }

  function nodeOf(state, id, sequence) {
    let node = state.nodes.get(id);
    if (!node) {
      node = {
        id, parents: [], role: null, status: null, firstSequence: sequence, history: [], scores: [],
        details: [], expandedFrom: null, oracleRevision: null, failure: null, sequences: [],
      };
      state.nodes.set(id, node);
      state.order.push(id);
    }
    return node;
  }

  // MCTS author rounds: each draft or revision of the scoring script, in order.
  function authorStatus(state, node, status, timestamp, sequence) {
    const rounds = state.authorRounds;
    const open = rounds.length ? rounds[rounds.length - 1] : null;
    const isOpen = open && open.end === null && !open.failed;
    const value = String(status || "").toLowerCase();
    if (/running|pending|started|retry/.test(value)) {
      if (!isOpen) rounds.push({ node: node.id, start: timestamp, end: null, version: null, failed: false, revision: rounds.length > 0, sequences: [sequence] });
      else open.sequences.push(sequence);
    } else if (isOpen) {
      open.end = timestamp;
      open.failed = /fail|error|cancel/.test(value);
      open.sequences.push(sequence);
    }
  }

  function authorRevision(state, node, revision, timestamp, sequence) {
    const rounds = state.authorRounds;
    const pending = rounds.find((round) => round.version === null && !round.failed);
    if (pending) {
      pending.version = revision;
      if (pending.end === null) pending.end = timestamp;
      pending.sequences.push(sequence);
    } else {
      rounds.push({ node: node.id, start: null, end: timestamp, version: revision, failed: false, revision: true, sequences: [sequence] });
    }
  }

  function addParents(node, parents) {
    for (const parent of parents) if (typeof parent === "string" && !node.parents.includes(parent)) node.parents.push(parent);
  }

  const detailLabels = {
    author_round: "出题轮次", branch_message: "分支对话", parent_choice: "选父",
    node_stage: "阶段", retry: "重试", evaluation: "评分反馈", official_evaluation: "官方评测",
  };

  function detailText(name, d) {
    switch (name) {
      case "author_round": return `第 ${d.round + 1} 轮 · ${d.phase} · ${d.trigger_nodes?.join("、") || "初稿或无来源记录"}${d.revision == null ? "" : " · v" + d.revision}${d.reason ? " · " + d.reason : ""}${d.revision_diff ? "\n" + d.revision_diff : ""}`;
      case "branch_message": return [d.role, d.job_id, d.attempt ? `补救 #${d.attempt}` : null, d.summary, d.query, d.tools?.join(" → ")].filter(Boolean).join(" · ");
      case "parent_choice": return `第 ${d.round} 轮选父 · UCT ${d.uct ?? "未访问"} · 访问 ${d.visits}${d.candidates ? " · 候选 " + JSON.stringify(d.candidates) : ""}`;
      case "node_stage": return [d.stage, d.parent_id, d.fork_source, d.state_ref, d.error_class].filter(Boolean).join(" · ");
      case "retry": return `第 ${d.attempt} 次补救 · ${d.reason}`;
      case "evaluation": return `${d.purpose} · v${d.revision ?? "?"} · ${d.score} · ${d.feedback}${d.checks?.length ? "\n" + d.checks.map(c => c.line || c.test + " " + c.result).join("\n") : ""}`;
      case "official_evaluation": return [d.status, d.reason].filter(Boolean).join(" · ");
    }
  }

  function recordRound(state, event, data) {
    if (!state.explicitRounds) {
      state.authorRounds = [];
      state.explicitRounds = true;
    }
    let round = state.authorRounds.find((r) => r.number === data.round);
    if (!round) {
      round = { number: data.round, node: data.node_id, start: null, end: null, version: null,
        revision: data.base_revision != null, triggers: data.trigger_nodes || [], sequences: [] };
      state.authorRounds.push(round);
    }
    round.sequences.push(event.sequence);
    if (data.phase === "started") round.start = event.timestamp;
    else {
      round.end = event.timestamp;
      round.failed = data.phase === "failed";
      round.version = data.revision ?? null;
    }
  }

  // MCTS-specific extension handling; other namespaces stay generic.
  const MODULES = {
    mcts(state, event, data, sequence) {
      const name = event.payload.name;
      const id = typeof data.node_id === "string" ? data.node_id : null;
      if (id && Object.hasOwn(detailLabels, name)) {
        const node = nodeOf(state, id, sequence);
        node.details.push(event);
        node.sequences.push(sequence);
        if (name === "author_round") {
          recordRound(state, event, data);
          node.role = "author";
          node.status = data.phase === "started" ? "running" : data.phase;
          if (data.revision != null) state.revision = data.revision;
        } else if (name === "node_stage") {
          if (typeof data.parent_id === "string") addParents(node, [data.parent_id]);
          if (data.error_class) node.failure = data.error_class;
          node.status = data.stage;
          node.role ??= "solver";
        } else if (name === "parent_choice") state.round = data.round;
        else if (name === "official_evaluation") state.official = data;
        else if (name === "evaluation" && data.purpose === "parent_retest") {
          node.scores.push({ sequence, metrics: { score: data.score }, version: `oracle-v${data.revision}` });
        }
        return true;
      }
      if (name === "expansion" && id) {
        const node = nodeOf(state, id, sequence);
        node.expandedFrom = typeof data.parent_id === "string" ? data.parent_id : null;
        if (node.expandedFrom) addParents(node, [node.expandedFrom]);
        node.sequences.push(sequence);
        return true;
      }
      if (name === "oracle" && id) {
        const node = nodeOf(state, id, sequence);
        node.oracleRevision = data.revision === undefined ? null : data.revision;
        node.sequences.push(sequence);
        if (node.role === "author") {
          state.revision = node.oracleRevision;
          if (!state.explicitRounds) authorRevision(state, node, node.oracleRevision, event.timestamp || null, sequence);
        }
        return true;
      }
      if (name === "turn_failed" && id) {
        const node = nodeOf(state, id, sequence);
        node.failure = typeof data.reason === "string" ? data.reason : "";
        node.sequences.push(sequence);
        return true;
      }
      if (name === "search_stopped") {
        state.stopped = { reason: data.reason || null, remainingTokens: data.remaining_tokens ?? null, sequence };
        return true;
      }
      if (typeof name === "string" && name.startsWith("plugin.")) {
        if (typeof data.summary === "string") state.progress.push({ sequence, text: data.summary });
        return true;
      }
      return false;
    },
  };

  function project(record, upto) {
    const limit = upto === undefined ? Infinity : upto;
    const state = {
      sequence: 0, status: null, summary: null, cleanup: null, nodes: new Map(), order: [], selection: null,
      algorithm: null, authorRounds: [], revision: null, round: null, official: null, currentEvent: null,
      artifacts: [], executions: 0, stopped: null, progress: [], unknown: 0,
      firstTimestamp: null, lastTimestamp: null, lastEvent: null,
    };
    for (const event of record.events) {
      const sequence = Number(event.sequence) || 0;
      if (sequence > limit) break;
      state.sequence = sequence;
      state.lastEvent = event;
      if (["node", "score", "selection", "lifecycle"].includes(event.type) ||
          (event.type === "extension" && event.payload?.namespace === "mcts" &&
           typeof event.payload.name === "string" && !event.payload.name.startsWith("plugin."))) {
        state.currentEvent = event;
      }
      if (typeof event.timestamp === "string") {
        if (!state.firstTimestamp) state.firstTimestamp = event.timestamp;
        state.lastTimestamp = event.timestamp;
      }
      const payload = event.payload && typeof event.payload === "object" ? event.payload : {};
      switch (event.type) {
        case "lifecycle":
          state.status = payload.status || state.status;
          state.summary = payload.summary ?? state.summary;
          state.cleanup = payload.cleanup || state.cleanup;
          break;
        case "node": {
          if (typeof payload.node_id !== "string") { state.unknown += 1; break; }
          const node = nodeOf(state, payload.node_id, sequence);
          addParents(node, Array.isArray(payload.parents) ? payload.parents : []);
          node.role = payload.role ?? node.role;
          node.status = payload.status ?? node.status;
          node.history.push({ sequence, status: payload.status ?? null, timestamp: event.timestamp || null });
          node.sequences.push(sequence);
          if (node.role === "author" && !state.explicitRounds) authorStatus(state, node, payload.status, event.timestamp || null, sequence);
          break;
        }
        case "score": {
          if (typeof payload.node_id !== "string") { state.unknown += 1; break; }
          const node = nodeOf(state, payload.node_id, sequence);
          node.scores.push({ sequence, metrics: payload.metrics || {}, version: payload.evaluation_version ?? null });
          node.sequences.push(sequence);
          break;
        }
        case "selection":
          state.selection = {
            candidates: Array.isArray(payload.candidate_ids) ? payload.candidate_ids.slice() : [],
            reason: payload.reason ?? null, sequence,
          };
          break;
        case "artifact":
          if (payload.reference) state.artifacts.push(Object.assign({ sequence }, payload.reference));
          break;
        case "execution":
          state.executions += 1;
          break;
        case "extension": {
          const module = MODULES[payload.namespace];
          const data = payload.data && typeof payload.data === "object" ? payload.data : {};
          if (!module || !module(state, event, data, sequence)) state.unknown += 1;
          else if (!state.algorithm) state.algorithm = payload.namespace;
          break;
        }
        default:
          state.unknown += 1;
      }
    }
    return state;
  }

  function nodeScore(node) {
    const last = node.scores[node.scores.length - 1];
    if (!last) return null;
    const primary = primaryScore(last.metrics);
    return primary ? Object.assign({ version: last.version }, primary) : null;
  }

  // Ancestors of the selected candidates through every recorded parent.
  function selectedPath(state) {
    const path = new Set();
    const stack = state.selection ? state.selection.candidates.slice() : [];
    while (stack.length) {
      const id = stack.pop();
      if (path.has(id) || !state.nodes.has(id)) continue;
      path.add(id);
      stack.push(...state.nodes.get(id).parents);
    }
    return path;
  }

  // Layered layout: the first known parent places a node; further parents are extra edges.
  // `skip` leaves nodes drawn elsewhere (such as the MCTS author lane) out of the tree.
  function layout(state, skip) {
    const children = new Map();
    const roots = [];
    const primary = new Map();
    const order = skip ? state.order.filter((id) => !skip.has(id)) : state.order;
    const known = (id) => state.nodes.has(id) && !(skip && skip.has(id));
    for (const id of order) {
      const node = state.nodes.get(id);
      const parent = node.parents.find((candidate) => candidate !== id && known(candidate));
      if (parent === undefined) { roots.push(id); continue; }
      primary.set(id, parent);
      if (!children.has(parent)) children.set(parent, []);
      children.get(parent).push(id);
    }
    const positions = new Map();
    let leaf = 0;
    const visiting = new Set();
    function place(id, depth) {
      if (positions.has(id) || visiting.has(id)) return;
      visiting.add(id);
      const kids = (children.get(id) || []).filter((kid) => !positions.has(kid) && !visiting.has(kid));
      for (const kid of kids) place(kid, depth + 1);
      const placed = kids.filter((kid) => positions.has(kid) && positions.get(kid).depth === depth + 1);
      const x = placed.length ? (positions.get(placed[0]).x + positions.get(placed[placed.length - 1]).x) / 2 : leaf++;
      positions.set(id, { x, depth });
      visiting.delete(id);
    }
    for (const id of roots) place(id, 0);
    // Parent cycles leave nodes unplaced; put them in a final row instead of dropping them.
    const maxDepth = Math.max(0, ...Array.from(positions.values(), (p) => p.depth));
    for (const id of order) if (!positions.has(id)) positions.set(id, { x: leaf++, depth: maxDepth + 1 });
    const edges = [];
    for (const id of order) {
      for (const parent of state.nodes.get(id).parents) {
        if (parent === id || !known(parent)) continue;
        edges.push({ from: parent, to: id, primary: primary.get(id) === parent });
      }
    }
    return { positions, edges, width: Math.max(leaf, 1), depth: Math.max(0, ...Array.from(positions.values(), (p) => p.depth)) };
  }

  function codeSourceText(source) {
    if (!source || typeof source !== "object") return null;
    switch (source.kind) {
      case "task": return [source.task, source.reference].filter(Boolean).join(" · ");
      case "local_repository": return "本机仓库 " + (source.path ?? "");
      case "workspace_package": return "工作区包 " + String(source.digest || "").slice(0, 12);
      case "snapshot": return "快照 " + (source.state_id ?? "");
      default: return source.kind ? String(source.kind) : null;
    }
  }

  function officialEvaluation(record) {
    const evidence = record.selection && Array.isArray(record.selection.evidence) ? record.selection.evidence : [];
    const report = evidence.find((item) => item && item.kind === "official_report");
    if (!report) return null;
    const content = String(report.content ?? "");
    const match = /(?:^|[;\s])status=([A-Za-z_]+)/.exec(content);
    const status = match ? match[1] : null;
    const text = status === "passed" ? "通过" : status === "failed" ? "未通过" : status === "not_run" ? "未运行" : (status || content.trim() || "无数据");
    return { status, text, candidate: String(report.evidence_id || "").replace(/^official:/, "") || null };
  }

  function durationText(from, to) {
    const start = Date.parse(from);
    const end = Date.parse(to);
    if (!Number.isFinite(start) || !Number.isFinite(end) || end < start) return null;
    let seconds = Math.round((end - start) / 1000);
    const hours = Math.floor(seconds / 3600);
    seconds -= hours * 3600;
    const minutes = Math.floor(seconds / 60);
    seconds -= minutes * 60;
    if (hours) return `${hours} 小时 ${minutes} 分`;
    if (minutes) return `${minutes} 分 ${seconds} 秒`;
    return `${seconds} 秒`;
  }

  function summarize(record, state, atEnd) {
    const request = record.request || {};
    const run = record.run || {};
    let best = null;
    for (const id of state.order) {
      const score = nodeScore(state.nodes.get(id));
      if (score && (state.revision == null || [String(state.revision), `oracle-v${state.revision}`].includes(String(score.version).split(":").pop())) && (!best || score.value > best.value || (score.value === best.value && id < best.node))) best = Object.assign({ node: id }, score);
    }
    const scored = state.order.filter((id) => state.nodes.get(id).scores.length).length;
    const result = atEnd ? record.result : null;
    const stop = (result && result.stop_reason) || (state.stopped && state.stopped.reason) || null;
    const selected = state.selection ? state.selection.candidates : (result && result.selected_candidate_id ? [result.selected_candidate_id] : []);
    const usage = atEnd ? record.usage : null;
    const status = atEnd ? (run.status || state.status) : state.status;
    return {
      runId: run.run_id || null,
      goal: request.goal ?? null,
      task: codeSourceText(request.code_source),
      status, statusText: status ? (STATUS_TEXT[status] || status) : null, terminal: TERMINAL.has(status),
      backend: run.backend ?? null,
      nodes: state.order.length, scored, round: state.round, revision: state.revision,
      best,
      duration: durationText(state.firstTimestamp, state.lastTimestamp),
      selected,
      stop, stopText: stop ? (STOP_TEXT[stop] || stop) : null,
      usage,
      cleanup: atEnd ? ((record.run && record.run.cleanup) || state.cleanup) : state.cleanup,
      official: atEnd ? officialEvaluation(record) : null,
      failure: atEnd ? (record.failure || null) : null,
    };
  }

  // One line describing an event for the event list.
  function describe(event) {
    const payload = event && event.payload && typeof event.payload === "object" ? event.payload : {};
    switch (event.type) {
      case "lifecycle": return { kind: "lifecycle", label: "运行", text: `${STATUS_TEXT[payload.status] || payload.status || "—"}${payload.summary ? "：" + payload.summary : ""}` };
      case "node": return { kind: "node", label: "节点", text: `${payload.node_id ?? "—"} · ${payload.role ?? "—"} · ${payload.status ?? "—"}`, node: payload.node_id };
      case "score": {
        const primary = primaryScore(payload.metrics);
        return { kind: "score", label: "评分", text: `${payload.node_id ?? "—"} = ${primary ? formatNumber(primary.value) : "—"}${payload.evaluation_version ? " · " + payload.evaluation_version : ""}`, node: payload.node_id };
      }
      case "selection": return { kind: "selection", label: "选择", text: `${(payload.candidate_ids || []).join("、") || "无候选"}${payload.reason ? " · " + payload.reason : ""}` };
      case "artifact": return { kind: "artifact", label: "产物", text: `${payload.reference?.artifact_id ?? "—"} · ${payload.reference?.kind ?? "—"}` };
      case "execution": return { kind: "execution", label: "执行", text: `${payload.method ?? "—"} · ${payload.status ?? "—"}` };
      case "extension": {
        const data = payload.data && typeof payload.data === "object" ? payload.data : {};
        const name = `${payload.namespace ?? "?"}.${payload.name ?? "?"}`;
        if (payload.namespace === "mcts") {
          const node = typeof data.node_id === "string" ? data.node_id : undefined;
          if (Object.hasOwn(detailLabels, payload.name)) {
            return { kind: "extension", label: detailLabels[payload.name], node,
              text: `${node || "—"} · ${detailText(payload.name, data)}${data.detail_artifact ? " · 完整详情 " + data.detail_artifact : ""}` };
          }
          switch (payload.name) {
            case "expansion": return { kind: "extension", label: "扩展", text: `${data.parent_id ?? "—"} → ${data.node_id ?? "—"}`, node };
            case "oracle": return { kind: "extension", label: "测试修订", text: `${data.node_id ?? "—"} · 第 ${data.revision ?? "—"} 版`, node };
            case "turn_failed": return { kind: "failure", label: "回合失败", text: `${data.node_id ?? "—"} · ${data.reason ?? ""}`, node };
            case "search_stopped": return { kind: "extension", label: "停止搜索", text: `${STOP_TEXT[data.reason] || data.reason || "—"}${data.remaining_tokens != null ? " · 剩余 " + data.remaining_tokens + " tokens" : ""}` };
            default:
              if (typeof data.summary === "string") return { kind: "extension", label: "进度", text: data.summary };
              if (payload.name === "plugin.completed") return { kind: "extension", label: "算法完成", text: data.result?.summary ?? "" };
          }
        }
        return { kind: "unknown", label: "扩展", text: name };
      }
      default: return { kind: "unknown", label: "未知事件", text: String(event.type ?? "—") };
    }
  }

  function formatNumber(value) {
    if (typeof value !== "number" || !Number.isFinite(value)) return "—";
    return Number.isInteger(value) ? String(value) : value.toFixed(value < 10 ? 2 : 1);
  }

  const api = {
    FORMAT, RECORD_FILES, TERMINAL, STATUS_TEXT, CLEANUP_TEXT, STOP_TEXT,
    fromFiles, normalize, merge, lastSequence, project, layout, selectedPath, nodeScore, primaryScore,
    summarize, describe, durationText, formatNumber, officialEvaluation, codeSourceText,
  };
  if (typeof module === "object" && module.exports) module.exports = api;
  else root.Replay = api;
})(typeof globalThis !== "undefined" ? globalThis : this);
