"use strict";

const assert = require("node:assert/strict");
const { readFileSync } = require("node:fs");
const { resolve } = require("node:path");
const { test } = require("node:test");
const { compileFunction } = require("node:vm");

const tui = resolve(__dirname, "../../plugins/opencode/tui.tsx");
const source = readFileSync(tui, "utf8");
// Evaluate the production selector without loading the Solid JSX components.
const selection = source.slice(source.indexOf("function isMctsPage("), source.indexOf("export default {"));
const { sessionTree, isMctsPage } = compileFunction(selection + "\nreturn { sessionTree, isMctsPage }", [], { filename: tui })();

function receipt(data) {
  return { type: "assistant", content: [{
    type: "tool", name: "xg-go_xg_go_command",
    state: { status: "completed", content: [{ type: "text", text: JSON.stringify(data) }] },
  }] };
}

test("uses the latest run ID and its first status page to identify an MCTS tree", () => {
  const messages = [receipt({ status: "accepted", run_id: "old" }), receipt({ status: "accepted", run_id: "new" }),
    receipt({ status: "completed", run_id: "old", effective: false })];
  const view = sessionTree(messages);
  assert.deepEqual(view, { id: "new", live: false });
  const run = { run_id: "new" };
  assert.ok(isMctsPage(view.id, { run, algorithm: "mcts" }));
  assert.ok(!isMctsPage(view.id, { run, algorithm: "other" }));
  messages.push({ type: "assistant", content: [{ type: "tool", name: "xg_go_live_follow",
    state: { status: "running", metadata: { run_id: "attached" } } }] });
  assert.ok(sessionTree(messages).live && sessionTree(messages).id === "attached");
});

test("node inspector switches from live tool activity to the selected node's final result", () => {
  const helpers = source.slice(source.indexOf("function recordActivity("), source.indexOf("function Tree("));
  const { recordActivity, nodeDetail } = compileFunction(helpers + "\nreturn { recordActivity, nodeDetail }",
    ["Replay", "statuses"])(require("../static/replay.js"), {});
  const current = new Map(), turns = new Map();
  const add = (namespace, name, data) => recordActivity(current, turns, {
    type: "extension", payload: { namespace, name, version: "1", data: { job_id: "j", ...data } },
  });
  const node = { id: "child", status: "solving", messages: [], scores: [] };
  const detail = (status = "running", result) => nodeDetail(node, turns.get(current.get(node.id)), status, result, true);
  add("agent", "turn_activity", { model: "demo", tools: ["read", "bash"] });
  add("mcts", "turn_binding", { node_id: "child" });
  add("agent", "turn_activity", { model: "demo", tools: [] });
  add("agent", "turn_trace", {});
  node.status = "completed";
  node.messages.push({summary: "<solution>Fixed</solution><query>old question</query>"});
  const selected = { selected_candidate_id: node.id, answer: "Delivered" };
  assert.ok(detail("completed", { result: selected }).includes(selected.answer));
  node.id = "root";
  const failed = { run: { summary: "No usable patch" }, failure: { message: "raw error" } };
  assert.ok(detail("failed", failed).includes(failed.run.summary));
});
