"use strict";

const assert = require("node:assert/strict");
const { test } = require("node:test");
const { readTurnTraces } = require("../static/turn-traces.js");

function record(...events) {
  return {
    events: events.map(([namespace, name, data], index) => ({
      sequence: index + 1, type: "extension", payload: { version: "1", namespace, name, data },
    })),
  };
}

test("joins steps to their bound node and round in native step order", () => {
  const input = record(
    ["agent", "turn_trace", { job_id: "a", availability: "partial" }],
    ["agent", "turn_step", { job_id: "a", seq: 2, kind: "reply", text_excerpt: "Done" }],
    ["mcts", "turn_binding", { job_id: "a", node_id: "author", round: 2, attempt: 1 }],
    ["mcts", "turn_binding", { job_id: "b", node_id: "solver", attempt: 0 }],
    ["agent", "turn_step", { job_id: "a", seq: 1, kind: "tool", tool: "read", truncated: true }],
    ["agent", "turn_trace", { job_id: "b", availability: "complete" }],
  );
  assert.deepEqual(readTurnTraces(input, { node_id: "author", round: 2, attempt: 1 }), [{
    job_id: "a", attempt: 1, availability: "partial", steps: [
      { seq: 1, kind: "tool", tool: "read", truncated: true },
      { seq: 2, kind: "reply", text_excerpt: "Done" },
    ],
  }]);
  assert.equal(readTurnTraces(input, { node_id: "author", round: 2, through_seq: 4 })[0].steps.length, 1);
  assert.deepEqual(readTurnTraces(input, { node_id: "author", round: 1 }), []);
  assert.deepEqual(readTurnTraces(input, { node_id: "author", attempt: 0 }), []);
  assert.deepEqual(readTurnTraces(input, { node_id: "solver" }), [{
    job_id: "b", attempt: 0, availability: "complete", steps: [],
  }]);
});

test("handles old records and a bound turn with no collected trace", () => {
  assert.deepEqual(readTurnTraces(record(
    ["mcts", "branch_message", { node_id: "author", summary: "Old record" }],
  ), { node_id: "author" }), []);
  const input = record(
    ["mcts", "turn_binding", { job_id: "a", node_id: "author", attempt: 0 }],
    ["agent", "turn_trace", { job_id: "a", availability: "unavailable" }],
  );
  const expected = [{ job_id: "a", attempt: 0, availability: "unavailable", steps: [] }];
  assert.deepEqual(readTurnTraces(input, { node_id: "author" }), expected);
  assert.deepEqual(readTurnTraces(input, { node_id: "author", through_seq: 1 }), expected);
});
