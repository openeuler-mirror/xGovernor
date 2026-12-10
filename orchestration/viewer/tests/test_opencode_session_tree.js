"use strict";

const assert = require("node:assert/strict");
const { readFileSync } = require("node:fs");
const { resolve } = require("node:path");
const { test } = require("node:test");
const { compileFunction } = require("node:vm");

const tui = resolve(__dirname, "../../plugins/opencode/tui.tsx");
const source = readFileSync(tui, "utf8");
// Evaluate the production selector without loading the Solid JSX components.
const selection = source.slice(source.indexOf("function isNewMctsCommand("), source.indexOf("export default {"));
const sessionTree = compileFunction(selection + "\nreturn sessionTree", [], { filename: tui })();

const slash = {
  type: "user",
  text: 'Pass "mcts" as the algorithm by prepending "--algorithm mcts" to the command text.\nCommand: Explain the GIL',
};
const reply = { type: "assistant", content: [{ type: "text", text: "The GIL is the Global Interpreter Lock." }] };
const idle = { type: "idle", outcome: "succeeded" };

function accepted(id) {
  return {
    type: "assistant",
    content: [{
      type: "tool",
      name: "xg-go_xg_go_command",
      state: {
        status: "completed",
        input: { command: "--algorithm mcts Explain the GIL" },
        content: [{ type: "text", text: JSON.stringify({ status: "accepted", run_id: id }) }],
      },
    }],
  };
}

test("clears a resolved /mcts reply without revealing an older run", () => {
  const messages = [accepted("previous-run"), idle, slash, reply];
  assert.equal(sessionTree(messages).pending, "等待任务受理…");
  assert.equal(sessionTree([...messages, idle]), undefined);
});

test("shows the run accepted after a follow-up to a direct answer", () => {
  const messages = [slash, reply, idle, { type: "user", text: "Run MCTS anyway" }, accepted("new-run")];
  assert.deepEqual(sessionTree(messages), { id: "new-run", live: true });
});

test("preserves waiting when the /mcts turn called an xg-go tool without a receipt", () => {
  const assistant = { type: "assistant", content: [{
    type: "tool", name: "xg-go_run_start", state: { status: "completed", content: [] },
  }] };
  assert.equal(sessionTree([slash, assistant, idle]).pending, "等待任务受理…");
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
  assert.equal(detail(), "等待调用状态…");
  add("mcts", "turn_binding", { node_id: "child" });
  assert.equal(detail(), "LLM · demo\nTool · read、bash");
  add("agent", "turn_activity", { model: "demo", tools: [] });
  assert.equal(detail(), "LLM · demo\nTool · 无");
  add("agent", "turn_trace", {});
  assert.equal(detail(), "等待节点结果…");
  node.status = "completed";
  node.messages.push({summary: "<solution>Fixed</solution><query>old question</query>"});
  assert.equal(detail(), "最终结果 · Fixed");
  assert.equal(detail("completed", {result: {selected_candidate_id: "child", answer: "Delivered"}}), "最终结果 · Delivered");
});
