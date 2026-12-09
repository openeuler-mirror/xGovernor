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
