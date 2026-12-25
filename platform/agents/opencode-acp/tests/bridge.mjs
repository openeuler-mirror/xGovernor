import assert from "node:assert/strict";
import { EventEmitter, on, once } from "node:events";
import { createServer } from "node:net";
import bridge from "../plugin/bridge.js";

// Hold individual replies at the plugin socket, including after AbortSignal fires.
const events = new EventEmitter();
const requests = on(events, "request");
const server = createServer(stream => {
  stream.setEncoding("utf8");
  let line = "";
  stream.on("data", chunk => {
    line += chunk;
    if (line.endsWith("\n")) {
      const { method, params } = JSON.parse(line);
      const reply = result => stream.end(result ? JSON.stringify({ result }) : "");
      if (method === "ready") reply({});
      else events.emit("request", method, params, reply);
    }
  });
});
const timer = setTimeout(() => assert.fail("Bridge stalled"), 10000);
server.listen(process.env.XG_OPENCODE_ACP_SOCKET);
await once(server, "listening");

async function next(expected, result) {
  const { value: [method, params, reply] } = await requests.next();
  assert.equal(method, expected);
  if (result) reply(result);
  return { params, reply };
}

const tools = {};
const ids = ["shell", "edit", "write", "read", "glob", "grep"];
const ctx = {
  location: { directory: "/workspace" },
  session: { hook() {} },
  permission: { hook() {}, assert() {} },
  tool: {
    hook() {},
    transform: transform => transform({
      list: () => ids.map(id => ({ id })),
      update: (id, change) => change(tools[id] = {}),
    }),
  },
};
for (const invalid of ["", "0", "abc", "1.5", "1e2"]) {
  process.env.XGOVERNOR_AGENT_SEARCH_ENTRIES = invalid;
  await assert.rejects(bridge.setup(ctx), /XGOVERNOR_AGENT_SEARCH_ENTRIES/);
}
const run = (id, args, controller) =>
  tools[id].execute(args, { sessionID: "session", signal: controller?.signal });
const edit = { path: "a", oldString: "x", newString: "y" };
const write = { path: "a", content: "new" };
const shell = { command: "echo done" };

async function finish(output = "", truncated = false, exitCode = 0) {
  await next("terminal/wait_for_exit", { exitCode });
  await next("terminal/output", { output, truncated });
  await next("terminal/release", {});
}

delete process.env.XGOVERNOR_AGENT_SEARCH_ENTRIES;
await bridge.setup(ctx);
const empty = run("grep", { pattern: "missing", limit: 0 });
await next("terminal/create", { terminalId: "empty" });
await finish("", false, 1);
assert.equal((await empty).content, "");
const full = run("glob", { pattern: "*" });
await next("terminal/create", { terminalId: "full" });
await finish("a\nb  \r\n");
assert.equal((await full).content, "a\nb  ");

process.env.XGOVERNOR_AGENT_SEARCH_ENTRIES = "1";
await bridge.setup(ctx);
// No other mutation may start between an edit's read and its write acknowledgement.
const active = new AbortController();
const editing = assert.rejects(run("edit", edit, active));
const read = await next("fs/read_text_file");
const queued = new AbortController();
const skipped = assert.rejects(run("shell", shell, queued));
const writing = run("write", write);
const searching = [run("glob", { pattern: "*" }), run("grep", { pattern: "x" }), run("read", { path: "." })];
const starts = [];
for (let i = 0; i < 3; ++i) starts.push(await next("terminal/create"));
assert.deepEqual(starts.map(r => r.params.command).sort(), ["bash", "grep", "test"]);
queued.abort();
await skipped;
read.reply({ content: "x" });
const sent = await next("fs/write_text_file");
assert.equal(sent.params.content, "y");
active.abort();
for (const start of starts) {
  start.reply({ terminalId: "search" });
  if (start.params.command === "test") {
    await finish();
    await next("terminal/create", { terminalId: "listing" });
  }
  await finish("a\nb\n", true);
}
for (const { content } of await Promise.all(searching)) {
  assert.match(content, /^a\n\[truncated/);
  assert.doesNotMatch(content, /\nb\n/);
}
sent.reply({});
await editing;
await next("terminal/create", { terminalId: "prepare" });
await finish("1");
const overwrite = await next("fs/write_text_file", {});
assert.equal(overwrite.params.content, "\uFEFFnew");
await writing;

// A cancelled create still owns its eventual ID through stop, exit and release.
const creating = new AbortController();
const cancelled = assert.rejects(run("shell", shell, creating));
const create = await next("terminal/create");
const following = run("edit", edit);
creating.abort();
create.reply({ terminalId: "shell" });
for (const method of ["kill", "wait_for_exit", "release"]) {
  const { params } = await next("terminal/" + method, {});
  assert.equal(params.terminalId, "shell");
}
await cancelled;
const initial = await next("fs/read_text_file");
const command = run("shell", shell);
const conflict = assert.rejects(run("edit", edit));
const afterConflict = run("edit", edit);
initial.reply({ content: "x" });
await next("fs/write_text_file", {});
await following;
await next("terminal/create", { terminalId: "command" });
await finish();
await command;
await next("fs/read_text_file", { content: "y" });
await conflict;
await next("fs/read_text_file", { content: "head\nx\r\nend\r\n" });
const mixed = await next("fs/write_text_file", {});
assert.equal(mixed.params.content, "head\ny\r\nend\r\n");
await afterConflict;

// Failed preparation must stop the write without blocking the queue.
const failed = assert.rejects(run("write", write), /probe failed/);
await next("terminal/create", { terminalId: "prepare" });
await finish("probe failed", false, 1);
await failed;

// An unacknowledged write blocks all later mutations on this instance.
const lost = assert.rejects(run("edit", edit));
await next("fs/read_text_file", { content: "x" });
const disconnected = await next("fs/write_text_file");
const blocked = assert.rejects(run("shell", shell));
disconnected.reply(null);
await Promise.all([lost, blocked]);
await assert.rejects(run("edit", edit));
server.close();
clearTimeout(timer);
