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
  assert.throws(() => R.normalize({ format: "urn:other:1", events: [] }), /不支持/);
});

test("merges followed events without duplicates", () => {
  const first = R.normalize({ events: events.slice(0, 3) });
  const merged = R.merge(first, { run: { run_id: "r", status: "running" }, events: events.slice(2, 5) });
  assert.deepEqual(merged.events.map((e) => e.sequence), [1, 2, 3, 4, 5]);
  assert.equal(R.lastSequence(merged), 5);
});

test("reads run-directory files", () => {
  const rec = R.fromFiles({ "events.jsonl": events.map((e) => JSON.stringify(e)).join("\n") + "\n{broken", "state.json": "{\"run_id\":\"r\",\"status\":\"completed\"}" });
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
  const cyc = R.normalize({ events: [
    { sequence: 10, type: "node", payload: { node_id: "x", parents: ["y"], role: "r", status: "s" } },
    { sequence: 20, type: "node", payload: { node_id: "y", parents: ["x"], role: "r", status: "s" } },
    { sequence: 40, type: "node", payload: { node_id: "z", parents: [], role: "r", status: "s" } },
  ] });
  assert.deepEqual(R.project(cyc, 25).order, ["x", "y"]);
  const { positions } = R.layout(R.project(cyc));
  assert.deepEqual([...positions.keys()].sort(), ["x", "y", "z"]);
  assert.deepEqual(R.selectedPath({ nodes: R.project(cyc).nodes, selection: { candidates: ["x"] } }), new Set(["x", "y"]));
});

test("unwraps a saved result response", () => {
  const rec = R.fromFiles({ "result.json": JSON.stringify({ run: { run_id: "r", status: "failed" }, result: { summary: "s", answer: "a", stop_reason: "x" }, failure: { code: "c", message: "m" } }) });
  assert.equal(rec.result.answer, "a");
  assert.equal(rec.failure.code, "c");
  assert.equal(rec.run.status, "failed");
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
