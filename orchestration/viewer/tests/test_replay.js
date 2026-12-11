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
const record = R.normalize({ format: R.FORMAT, events: events.slice().reverse(), extra_field: { kept: true } });

test("projects the state at a sequence", () => {
  const early = R.project(record, 4);
  assert.deepEqual(early.order, ["root", "a", "b"]);
  assert.equal(early.nodes.get("b").failure, null);
  assert.equal(early.status, "running");
  const full = R.project(record);
  assert.equal(full.nodes.get("b").failure, "model refused");
  assert.equal(R.nodeScore(full.nodes.get("m")).value, 0.5);
  assert.equal(full.status, "completed");
});

test("projecting successive pages preserves the same tree as replaying the complete record", () => {
  const state = R.project({ events: [] });
  R.projectEvents(state, events.slice(0, 4));
  assert.deepEqual(state, R.project(record, 4));
  R.projectEvents(state, events.slice(4));
  assert.deepEqual(state, R.project(record));
});

test("keeps every parent and highlights all ancestors of the selection", () => {
  const state = R.project(record);
  const { edges } = R.layout(state);
  assert.deepEqual(edges.filter((e) => e.to === "m").map((e) => [e.from, e.primary]), [["a", true], ["b", false]]);
  assert.deepEqual([...R.selectedPath(state)].sort(), ["a", "b", "m", "root"]);
});

test("counts unknown extensions and types and describes them generically", () => {
  assert.equal(R.project(record).unknown, 2);
  assert.equal(R.describe(events[7]).label, "扩展");
  assert.equal(R.describe(events[7]).text, "other.custom");
  assert.equal(R.describe(events[8]).label, "未知事件");
  assert.deepEqual(record.extra_field, { kept: true });
});

test("missing fields stay missing rather than inferred", () => {
  const summary = R.summarize(record, R.project(record), true);
  assert.equal(summary.task, null);
  assert.equal(summary.backend, null);
  assert.equal(summary.official, null);
  assert.equal(summary.usage, null);
  assert.deepEqual(summary.selected, ["m"]);
  assert.throws(() => R.normalize({ events: [] }), /不支持的运行记录/);
});

test("merges followed events without duplicates", () => {
  const first = R.normalize({ format: R.FORMAT, events: events.slice(0, 3) });
  const merged = R.merge(first, { run: { run_id: "r", status: "running" }, events: events.slice(2, 5) });
  assert.deepEqual(merged.events.map((e) => e.sequence), [1, 2, 3, 4, 5]);
  assert.equal(R.lastSequence(merged), 5);
});

const stateFile = (patch_view = { status: "unregistered" }) => JSON.stringify({ run_id: "r", status: "completed", patch_view });

test("reads run-directory files", () => {
  const rec = R.fromFiles({ "events.jsonl": events.map((e) => JSON.stringify(e)).join("\n") + "\n{broken", "state.json": stateFile() });
  assert.equal(rec.events.length, events.length);
  assert.equal(rec.request, null);
  assert.equal(rec.run.status, "completed");
});

test("checks projected patch byte length and UTF-8 before delivery", () => {
  const state = JSON.stringify({ patch_view: { status: "delivered", bytes: 2 } });
  const read = (bytes) => R.fromFiles({ "state.json": state, "selected.patch": bytes });
  assert.equal(read(Buffer.from("é")).patch, "é");
  const bomPatch = Buffer.from("\ufeff\ufeff+change\n");
  const withBOM = R.fromFiles({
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

test("places nodes caught in a parent cycle and replays by sequence, not position", () => {
  const cyc = R.normalize({ format: R.FORMAT, events: [
    { sequence: 10, type: "node", payload: { node_id: "x", parents: ["y"], role: "r", status: "s" } },
    { sequence: 20, type: "node", payload: { node_id: "y", parents: ["x"], role: "r", status: "s" } },
    { sequence: 40, type: "node", payload: { node_id: "z", parents: [], role: "r", status: "s" } },
  ] });
  assert.deepEqual(R.project(cyc, 25).order, ["x", "y"]);
  const { positions } = R.layout(R.project(cyc));
  assert.deepEqual([...positions.keys()].sort(), ["x", "y", "z"]);
  assert.deepEqual(R.selectedPath({ nodes: R.project(cyc).nodes, selection: { candidates: ["x"] } }), new Set(["x", "y"]));
});

test("reads the standalone result from a run directory", () => {
  const rec = R.fromFiles({ "state.json": stateFile(), "result.json": '{"answer":"a"}' });
  assert.equal(rec.result.answer, "a");
});

test("collects MCTS author rounds and keeps the author out of the search tree", () => {
  sequence = 0;
  const run = R.normalize({ format: R.FORMAT, events: [
    ev("node", { node_id: "root", parents: [], role: "root", status: "prepared" }),
    ev("node", { node_id: "author", parents: ["root"], role: "author", status: "running" }),
    ev("node", { node_id: "root/c0", parents: ["root"], role: "solver", status: "running" }),
    ev("node", { node_id: "author", parents: ["root"], role: "author", status: "completed" }),
    mcts("oracle", { node_id: "author", revision: 0 }),
    mcts("oracle", { node_id: "root/c0", revision: 0 }),
    mcts("oracle", { node_id: "author", revision: 1 }),
    ev("node", { node_id: "author", parents: ["root"], role: "author", status: "running" }),
    ev("node", { node_id: "author", parents: ["root"], role: "author", status: "failed" }),
  ] });
  const early = R.project(run, 2);
  assert.equal(early.algorithm, null);
  assert.deepEqual(early.authorRounds.map((r) => [r.version, r.end, r.failed]), [[null, null, false]]);
  const state = R.project(run);
  assert.equal(state.algorithm, "mcts");
  assert.deepEqual(state.authorRounds.map((r) => [r.version, r.revision, r.failed, r.end !== null]),
    [[0, false, false, true], [1, true, false, true], [null, true, true, true]]);
  const { positions, edges } = R.layout(state, new Set(["author"]));
  assert.deepEqual(Array.from(positions.keys()).sort(), ["root", "root/c0"]);
  assert.ok(edges.every((edge) => edge.to !== "author" && edge.from !== "author"));
});

test("details follow the replay cursor through a triggered revision and official grading", () => {
  sequence = 0;
  const run = R.normalize({ format: R.FORMAT, events: [
    mcts("author_round", { node_id: "author", round: 1, phase: "started", base_revision: 0, trigger_nodes: ["c0"] }),
    mcts("retry", { node_id: "c0", attempt: 1, reason: "missing file" }),
    ev("execution", { method: "snapshot" }),
    mcts("author_round", { node_id: "author", round: 1, phase: "completed", revision: 1, trigger_nodes: ["c0"] }),
    mcts("official_evaluation", { node_id: "c0", status: "failed", tests: { FAIL_TO_PASS: { failure: ["test_answer"] } } }),
  ] });
  const early = R.project(run, 3);
  assert.equal(early.currentEvent.sequence, 2);
  assert.equal(early.official, null);
  assert.equal(early.authorRounds[0].end, null);
  assert.match(R.describe(early.nodes.get("c0").details[0]).text, /missing file/);
  const end = R.project(run);
  assert.equal(end.authorRounds.length, 1);
  assert.deepEqual(end.authorRounds[0].triggers, ["c0"]);
  assert.equal(end.revision, 1);
  assert.deepEqual(end.official.tests.FAIL_TO_PASS.failure, ["test_answer"]);
});

test("failed fork retains its parent and current oracle score", () => {
  sequence = 0;
  const run = R.normalize({ format: R.FORMAT, events: [
    mcts("author_round", {node_id:"author", round:0, phase:"completed", revision:1}),
    ev("score", {node_id:"root", metrics:{score:0.5}, evaluation_version:"generic:oracle-v1"}),
    mcts("node_stage", {node_id:"child", parent_id:"root", stage:"fork_failed", error_class:"TimeoutError"}),
    mcts("expansion", {node_id:"other", parent_id:"root"}),
    ev("execution", {method:"release"}),
  ] });
  const state = R.project(run);
  assert.deepEqual(state.nodes.get("child").parents, ["root"]);
  assert.equal(state.nodes.get("child").failure, "TimeoutError");
  assert.equal(state.currentEvent.sequence, 4);
  assert.equal(R.summarize(run, state, true).best.value, 0.5);
});

test("business event advances through scoring, selection and termination", () => {
  const run = R.normalize({ format: R.FORMAT, events: require("./follow-events.json")});
  assert.equal(R.summarize(run, R.project(run, 5), false).best, null);
  assert.match(R.describe(R.project(run, 5).currentEvent).text, /—/);
  assert.deepEqual([1,2,3,4,5,6].map(seq => R.project(run, seq).currentEvent.sequence), [1,2,3,3,5,6]);
});

test("retests, challenges and epochs drive the current-revision best score and narration", () => {
  sequence = 0;
  const run = R.normalize({ format: R.FORMAT, events: [
    mcts("author_round", { node_id: "author", round: 0, phase: "completed", revision: 0 }),
    mcts("node_stage", { node_id: "c0", parent_id: "root", round: 1, stage: "forking" }),
    mcts("node_stage", { node_id: "c1", parent_id: "root", round: 1, stage: "forking", fork_source: "c0" }),
    ev("score", { node_id: "c0", metrics: { score: 1 }, evaluation_version: "generic:t:v1:oracle-v0" }),
    mcts("challenge_started", { parent_id: "root", revision: 0 }),
    mcts("author_round", { node_id: "author", round: 1, phase: "completed", revision: 1, base_revision: 0, trigger_nodes: ["c0", "c1"], reason: "Full-score challenge" }),
    mcts("evaluation", { node_id: "c1", purpose: "challenge_retest", revision: 1, score: 0.8, checks: [{ result: "pass", line: "PASS a" }, { result: "fail", line: "FAIL b" }] }),
    mcts("challenge_result", { parent_id: "root", success: false, mode: "all_pass", passed_nodes: [] }),
    mcts("epoch", { revision: 1, node_count: 2, rescore_ms: 1500 }),
    mcts("search_stopped", { reason: "challenge_satisfied" }),
  ] });
  const state = R.project(run);
  assert.equal(state.unknown, 0);
  assert.equal(state.nodes.get("c1").forkSource, "c0");
  assert.equal(state.nodes.get("c1").evaluations[0].purpose, "challenge_retest");
  const summary = R.summarize(run, state, true);
  assert.deepEqual([summary.best.node, summary.best.value, summary.best.version], ["c1", 0.8, "oracle-v1"]);
  assert.deepEqual(summary.challenge, { text: "挑战未通过", success: false, incomplete: false });
  assert.equal(summary.epochs, 1);
  assert.equal(summary.stopText, "挑战达成");
  assert.match(R.narrate(run.events[2], state), /c1 从 root 分叉（由 c0 触发补出）/);
  assert.match(R.narrate(run.events[5], state), /由 c0、c1 触发/);
  assert.match(R.describe(run.events[6]).text, /挑战复测 · v1 · 0\.80 · 1\/2 项通过/);
  assert.match(R.describe(run.events[8]).text, /v1 · 2 个节点 · 1\.50 秒/);
});

test("a failed revision retains the published oracle and closes its challenge", () => {
  sequence = 0;
  const run = R.normalize({ format: R.FORMAT, events: [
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
  assert.equal(R.failedAuthorRound(round.retainedVersion), "失败，沿用 v0");
  assert.equal(round.failureReason, "snapshot rejected");
  assert.equal(R.summarize(run, state, true).challenge.text, "挑战未完成");
  assert.match(R.describe(run.events[4]).text, /评分脚本修订失败/);
});

test("narration shows the solution conclusion of a visible reply", () => {
  sequence = 0;
  const event = mcts("branch_message", { node_id: "c0", attempt: 0, summary: "Looking first.<solution>\nFixed greet.\nMore.</solution>" });
  assert.equal(R.narrate(event, R.project(R.normalize({ format: R.FORMAT, events: [event] }))), "c0 回复：Fixed greet.");
});
