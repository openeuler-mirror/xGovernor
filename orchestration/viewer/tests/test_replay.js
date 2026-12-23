// Replay computations: node --test orchestration/viewer/tests/test_replay.js
"use strict";
const test = require("node:test");
const assert = require("node:assert/strict");
const R = require("../static/replay.js");

let sequence = 0;
const ev = (type, payload) => ({ run_id: "r", sequence: ++sequence, source: { source: "algorithm", source_sequence: sequence }, timestamp: `2026-11-19T09:00:${String(sequence).padStart(2, "0")}Z`, type, payload });
const mcts = (name, data) => ev("extension", { namespace: "mcts", version: "1", schema: "urn:xgovernor:mcts:events:1", name, data });

sequence = 0;
const events = [
  ev("lifecycle", { status: "running", summary: "", cleanup: "pending" }),
  ev("node", { node_id: "root", parents: [], role: "root", status: "prepared" }),
  ev("node", { node_id: "a", parents: ["root"], role: "solver", status: "running" }),
  ev("node", { node_id: "b", parents: ["root"], role: "solver", status: "running" }),
  mcts("turn_failed", { node_id: "b", reason: "model refused" }),
  ev("node", { node_id: "m", parents: ["a", "b"], role: "merge", status: "running" }),
  ev("score", { node_id: "m", metrics: { pass: 3, score: 0.5 }, evaluation_version: "v1" }),
  ev("extension", { namespace: "other", version: "2", schema: "urn:other", name: "custom", data: { x: 1 } }),
  ev("mystery", { anything: true }),
  ev("selection", { candidate_ids: ["m"], reason: "best" }),
  ev("lifecycle", { status: "completed", summary: "done", cleanup: "complete" }),
];
const header = { format: R.FORMAT, request: {}, patch_view: { status: "unregistered" } };
const record = R.normalize({ ...header, events: events.slice().reverse(), extra_field: { kept: true } });

test("projecting successive pages preserves the same tree as replaying the complete record", () => {
  const state = R.project({ events: [] });
  R.projectEvents(state, events.slice(0, 4));
  assert.deepEqual(state, R.project(record, 4));
  R.projectEvents(state, events.slice(4));
  assert.deepEqual(state, R.project(record));
});

test("a retest without a separate score supplies the current best", () => {
  const record = { events: require("./retest-events.json") };
  const { best } = R.summarize(record, R.project(record), true);
  assert.deepEqual([best.node, best.value], ["n", 0.9]);
});

const stateFile = (patch_view = { status: "unregistered" }) => JSON.stringify({ run_id: "r", status: "completed", patch_view });
const files = { "state.json": stateFile(), "config.json": "{}" };

test("missing configuration and broken record JSON prevent directory replay", () => {
  assert.throws(() => R.fromFiles({ "state.json": stateFile() }));
  for (const name of ["config.json", "selection.json", "cleanup.json"]) {
    assert.throws(() => R.fromFiles({ ...files, [name]: "{broken" }));
  }
});

test("directory replay lists omitted files without reading their bodies", async () => {
  const view = { status: "omitted", bytes: 25 };
  const rec = await R.readDirectory({
    "state.json": new Blob([stateFile(view)]), "config.json": new Blob(["{}"]),
    "selected.patch": { size: 25 }, "workspace.tar": { size: 10 },
  });
  assert.equal(rec.patch, null);
  assert.deepEqual(rec.omitted, [
    { artifact_id: "selected.patch", bytes: 25, reason: "size_limit" },
    { artifact_id: "workspace.tar", bytes: 10, reason: "binary" },
  ]);
});

test("only deferred requests may lack a delivered patch body", () => {
  const update = { ...header, patch_view: { status: "delivered", bytes: 0 }, patch: null };
  const pending = R.normalize(update, { deferPatch: true });
  assert.equal(pending.patch_view.status, "delivered");
  assert.equal(R.merge(pending, { ...update, patch: "" }).patch, "");
  assert.equal(R.normalize(update).patch_view.status, "damaged");
});

test("checks projected patch byte length and UTF-8 before delivery", () => {
  const state = JSON.stringify({ patch_view: { status: "delivered", bytes: 2 } });
  const read = (bytes) => R.fromFiles({ ...files, "state.json": state, "selected.patch": bytes });
  assert.equal(read(Buffer.from("é")).patch, "é");
  const bomPatch = Buffer.from("\ufeff\ufeff+change\n");
  const withBOM = R.fromFiles({
    ...files,
    "state.json": JSON.stringify({ patch_view: { status: "delivered", bytes: bomPatch.length } }),
    "selected.patch": bomPatch,
  });
  assert.equal(withBOM.patch, "\ufeff+change\n");
  assert.equal(read(bomPatch).patch_view.status, "damaged");
  for (const bytes of [undefined, Buffer.from("éx"), Buffer.from([0xff, 0xfe])]) {
    const record = read(bytes);
    assert.equal(record.patch, null);
    assert.equal(record.patch_view.status, "damaged");
    assert.equal(record.omitted[0].reason, "damaged");
  }
});

test("reads the standalone result from a run directory", () => {
  const rec = R.fromFiles({ ...files, "result.json": '{"answer":"a"}' });
  assert.equal(rec.result.answer, "a");
});

test("a failed revision retains the published oracle and closes its challenge", () => {
  sequence = 0;
  const run = R.normalize({ ...header, events: [
    mcts("author_round", { node_id: "author", round: 0, phase: "completed", revision: 0 }),
    mcts("challenge_started", { parent_id: "root", revision: 0 }),
    mcts("author_round", { node_id: "author", round: 1, phase: "started", base_revision: 0, reason: "Full-score challenge" }),
    mcts("author_round", { node_id: "author", round: 1, phase: "failed", base_revision: 0, revision: 0, reason: "snapshot rejected" }),
    mcts("challenge_result", { parent_id: "root", success: false, mode: "any_pass", passed_nodes: [], reason: "author_revision_failed" }),
  ] });
  const state = R.project(run);
  const round = state.authorRounds[1];
  assert.equal(state.nodes.get("author").status, "completed");
  assert.equal(state.revision, 0);
  assert.equal(round.retainedVersion, 0);
  assert.equal(round.failureReason, "snapshot rejected");
});

test("follow and replay retain parent order, latest stage, retest score and selected ancestors", () => {
  const state = R.project({ events: require("./follow-events.json") });
  const a = state.nodes.get("a");
  assert.deepEqual(R.layout(state).edges, [
    { from: "root", to: "a", primary: true }, { from: "b", to: "a", primary: false },
    { from: "root", to: "b", primary: true },
  ]);
  assert.equal(a.status, "completed");
  assert.deepEqual(R.nodeScore(a), { name: "score", value: 0.9, version: "oracle-v2" });
  assert.deepEqual(R.selectedPath(state), new Set(["a", "b", "root"]));
});

test("flat sampling shares node tones and turn bindings without tree choices", () => {
  const detail = (name, data) => ev("extension", { namespace: "bon", version: "1", name, data });
  const input = { events: [
    ev("node", { node_id: "root", role: "root", parents: [], status: "prepared" }),
    ...["a", "b"].map(node_id => detail("node_stage", { node_id, parent_id: "root", stage: "solving" })),
    detail("turn_binding", { node_id: "a", job_id: "j" }),
    detail("parent_choice", { node_id: "root", candidates: [] }),
  ] };
  const state = R.project(input);
  assert.equal(R.nodeTone(state.nodes.get("a")), "running");
  assert.equal(R.layout(state).positions.get("b").depth, 1);
  assert.equal(state.choices.length, 0);
  const { readTurnTraces } = require("../static/turn-traces.js");
  assert.equal(readTurnTraces(input, { node_id: "a" })[0].job_id, "j");
  R.projectEvents(state, [ev("score", { node_id: "a", metrics: { score: 0 } }),
    ev("selection", { candidate_ids: ["a"] })]);
  assert.deepEqual(state.selection.candidates, ["a"]);
  assert.equal(R.nodeScore(state.nodes.get("a")).value, 0);
});

test("opening a portable file clears the server selection and stops polling", async () => {
  const source = require("node:fs").readFileSync(require.resolve("../static/app.js"), "utf8");
  const handlers = source.slice(source.indexOf("function loadText("), source.indexOf("async function openDirectory("));
  const ui = { serverRun: "old", polling: true };
  const select = { selectedIndex: 0 };
  const openFile = require("node:vm").compileFunction(handlers + "\nreturn openFile",
    ["ui", "$", "R", "stopPolling", "setRecord", "showError"])(ui, id => id === "run-select" && select, R,
      () => { ui.polling = false; }, value => { ui.record = value; }, assert.fail);
  await openFile({ text: async () => JSON.stringify({ ...header, events }) });
  assert.equal(ui.serverRun, null);
  assert.equal(ui.polling, false);
  assert.equal(select.selectedIndex, -1);
  assert.equal(ui.record.format, header.format);
});

test("candidate identity follows the first pending sequence independently of depth and selection", () => {
  sequence = 0;
  const host = (name, data) => ev("extension", { namespace: "run-manager", name, data });
  const sha256 = "a".repeat(64);
  const rows = [ev("lifecycle", { status: "accepted" })];
  for (const [node_id, depth] of [["early", 3], ["shallow", 1], ["winner", 2]]) {
    rows.push(mcts("dispatch", { node_id, parent_id: "root", depth, action: "submitted" }));
    rows.push(mcts("node_stage", { node_id, stage: "pending_score" }));
    rows.push(host("candidate_artifact", { node_id, sha256, complete: true, bytes: 7,
      pending_sequence: sequence, state_ref: node_id, base_state_id: "clean" }));
    rows.push(mcts("node_stage", { node_id, stage: "scoring" }));
    rows.push(mcts("evaluation", { node_id, state_ref: node_id, revision: 0, passed: true, oracle_sha256: node_id }));
  }
  rows.push(mcts("selection_decision", { node_id: "winner", representative: "winner", group: sha256 }));
  rows.push(ev("selection", { candidate_ids: ["winner"] }));
  rows.push(ev("lifecycle", { status: "failed" }));
  rows.push(ev("extension", { namespace: "agent", name: "job_usage", data: { job_id: "j", run_usage: { tokens: 4 } } }));
  const input = { events: rows, failure: { code: "NoCandidates", message: "failed to finish" } };
  const state = R.project(input);
  const group = state.nodes.get("early").product;
  assert.deepEqual(group.first, { node: "early", depth: 3, sequence: 3 });
  assert.equal(group.shallowest, 1);
  assert.equal(group.representative, "winner");
  assert.equal(group.winner, "winner");
  assert.equal(state.products.size, 1);
  assert.equal(R.summarize(input, state, false).usage.tokens, 4);
  const summary = R.summarize(input, state, true);
  assert.equal(summary.failureReason, "failed to finish");
  assert.equal(summary.scorable, "4 秒");
  assert.equal(summary.qualified, "5 秒");
  assert.equal(summary.duration, "18 秒");
});
