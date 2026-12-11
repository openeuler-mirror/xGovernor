"use strict";

const assert = require("node:assert/strict");
const { readFileSync } = require("node:fs");
const path = require("node:path");
const test = require("node:test");
const vm = require("node:vm");
const Replay = require("../static/replay.js");

class Element {
  children = [];
  dataset = {};
  classList = { toggle() {} };
  checked = true;

  addEventListener() {}
  append(...children) { this.children.push(...children); }
  replaceChildren(...children) { this.children = children; }
  getBoundingClientRect() { return { width: 0, height: 0 }; }
  scrollIntoView() {}
  setAttribute(name, value) {
    if (name.startsWith("data-")) this.dataset[name.slice(5)] = value;
    else this[name] = value;
  }
}

test("polling updates only the current run option in place", async () => {
  const elements = new Map();
  const byId = (id) => {
    if (!elements.has(id)) elements.set(id, new Element());
    return elements.get(id);
  };
  const start = "2026-12-08T09:33:16Z";
  const next = "2026-12-08T09:33:34Z";
  const run = { run_id: "current", status: "running" };
  const reason = "No evaluated candidates. First failed node root/c1: model rejected";
  const event = (sequence, timestamp) => ({
    sequence, timestamp, type: "lifecycle", payload: { status: "running" },
  });
  const replies = new Map([
    ["api/runs", { runs: [
      { ...run, task: "MCTS", updated_at: start },
      { run_id: "other", task: "Other", status: "completed", updated_at: start },
    ] }],
    ["api/runs/current?patch=0", { format: Replay.FORMAT, run, events: [event(1, start)] }],
    ["api/runs/current?after=1&offset=0&patch=0", { run, events: [event(2, next)] }],
    ["api/runs/current?after=2&offset=0&patch=0", {
      run: { ...run, status: "failed" },
      failure: { code: "execution_failed", message: `algorithm failed: ${JSON.stringify({ code: "NoCandidates", message: reason })}` },
      events: [],
    }],
  ]);
  const polls = new Set();
  vm.runInNewContext(readFileSync(path.join(__dirname, "../static/app.js"), "utf8"), {
    window: { Replay, addEventListener() {} },
    document: {
      getElementById: byId, querySelectorAll: () => [], documentElement: new Element(),
      createElement: () => new Element(), createElementNS: () => new Element(), addEventListener() {},
    },
    Node: Element, URLSearchParams,
    location: { protocol: "http:", hash: "" }, history: { replaceState() {} },
    fetch: async (url) => {
      assert.ok(replies.has(url), url);
      const body = replies.get(url);
      replies.delete(url);
      return { ok: true, json: async () => body };
    },
    setTimeout: (fn) => { polls.add(fn); return fn; },
    clearTimeout: (fn) => polls.delete(fn),
  });
  await new Promise(setImmediate);

  const select = byId("run-select");
  const options = select.children;
  const [current, other] = options;
  const otherText = other.textContent;
  const timestamp = (value) => new Date(value).toLocaleString("zh-CN", { hour12: false });
  assert.equal(current.textContent, `MCTS · 运行中 · ${timestamp(start)}`);
  assert.equal(polls.size, 1);
  await [...polls][0]();
  assert.equal(current.textContent, `MCTS · 运行中 · ${timestamp(next)}`);
  assert.equal(polls.size, 1);
  await [...polls][0]();
  assert.equal(current.textContent, `MCTS · 失败 · ${timestamp(next)}`);
  const failure = byId("summary").children.find((stat) => stat.children[0].textContent === "失败原因");
  assert.equal(failure.children[1].children[0], reason);
  assert.equal(select.children, options);
  assert.equal(select.value, "current");
  assert.equal(other.textContent, otherText);
  assert.equal(polls.size, 0);
  assert.equal(replies.size, 0);
});
