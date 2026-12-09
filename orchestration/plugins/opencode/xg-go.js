// OpenCode loads this entry as a local plugin. Runs belong to the MCP application.
import { execFileSync, spawn } from "node:child_process";
import { once } from "node:events";
import { createInterface } from "node:readline";
import { fileURLToPath } from "node:url";

const python = "python3";
const command = ["xg-go", "mcp", "--agent", "opencode"];

function connection() {
  if (process.env.XG_GO_MCP_URL === undefined) return { type: "local", command };
  const validator = fileURLToPath(new URL("../xg-go-remote.py", import.meta.url));
  const { url, headers } = JSON.parse(execFileSync(python, [validator], { encoding: "utf8" }));
  headers.Authorization = `Bearer ${process.env.XGOVERNOR_BEARER_TOKEN}`;
  return { type: "remote", url, oauth: false, headers };
}

function rpcResult({ result, error }) {
  if (error || result?.isError) throw new Error(error?.message || result.content[0].text);
  return result;
}

const initialize = { protocolVersion: "2025-11-25", capabilities: {},
  clientInfo: { name: "xg-go-follow", version: "1" } };

async function* runFrames(rpc, { run_id, after_sequence }) {
  let cursor = after_sequence;
  for (;;) {
    const result = await rpc("tools/call", { name: "run_follow",
      arguments: { run_id, after_sequence: cursor } });
    const page = result.structuredContent.result;
    yield page;
    if (page.terminal) return;
    cursor = page.next_sequence;
  }
}

async function* remoteFrames(binding, args, signal) {
  const headers = { ...binding.headers, "Content-Type": "application/json", Accept: "application/json, text/event-stream" };
  let id = 0;
  async function rpc(method, params, notification = false) {
    const message = { jsonrpc: "2.0", method, params };
    if (!notification) message.id = ++id;
    const reply = await fetch(binding.url, {
      method: "POST", redirect: "error", signal, headers, body: JSON.stringify(message),
    });
    if (!reply.ok) throw new Error(`Run follow returned HTTP ${reply.status}`);
    if (!notification) return rpcResult(await reply.json());
  }
  const server = await rpc("initialize", initialize);
  headers["MCP-Protocol-Version"] = server.protocolVersion;
  await rpc("notifications/initialized", {}, true);
  yield* runFrames(rpc, args);
}

async function* localFrames(args, signal) {
  const child = spawn(command[0], command.slice(1), { stdio: ["pipe", "pipe", "pipe"] });
  const closed = once(child, "close").then(([code]) => ({ code }), error => ({ error }));
  const lines = createInterface({ input: child.stdout });
  const responses = lines[Symbol.asyncIterator]();
  const errors = [];
  child.stderr.setEncoding("utf8").on("data", chunk => errors.push(chunk));
  child.stdin.on("error", () => {});
  let id = 0;
  async function rpc(method, params, notification = false) {
    const message = { jsonrpc: "2.0", method, params };
    if (!notification) message.id = ++id;
    await new Promise((resolve, reject) => {
      child.stdin.write(JSON.stringify(message) + "\n", error => error ? reject(error) : resolve());
    });
    if (notification) return;
    const { value, done } = await responses.next();
    if (done) {
      const { error } = await closed;
      throw error || new Error(errors.join("").trim() || "Follow process stopped");
    }
    return rpcResult(JSON.parse(value));
  }
  const stop = () => child.kill();
  signal.addEventListener("abort", stop, { once: true });
  try {
    if (signal.aborted) return;
    await rpc("initialize", initialize);
    await rpc("notifications/initialized", {}, true);
    yield* runFrames(rpc, args);
  } finally {
    signal.removeEventListener("abort", stop);
    lines.close();
    if (child.exitCode === null && child.signalCode === null) stop();
    await closed;
  }
}

async function follow(args, context) {
  const signal = context.signal;
  let cursor = args.after_sequence;
  const detached = () => ({ content: `已脱离 ${args.run_id} · next_sequence=${cursor ?? 0}` });
  if (signal.aborted) return detached();
  const binding = connection();
  const pages = binding.type === "remote" ? remoteFrames(binding, args, signal) : localFrames(args, signal);
  try {
    for await (const page of pages) {
      cursor = page.next_sequence;
      await context.progress({
        run_id: args.run_id, title: page.state, output: page.frame, next_sequence: cursor,
        rows: page.rows, height: page.height, width: page.width,
      });
      if (page.terminal) return { content: `${page.finished}\nnext_sequence=${cursor}` };
    }
  } catch (error) {
    if (!signal.aborted) throw error;
  }
  return detached();
}

export default {
  id: "xg-go",
  async setup(ctx) {
    await ctx.tool.transform((editor) => {
      // The live tool consumes MCP pages internally and streams them in one tool call.
      if (editor.list().some(tool => tool.id === "xg-go_run_follow")) editor.remove("xg-go_run_follow");
      editor.add({
        name: "xg_go_live_follow",
        options: { codemode: false },
        description: "Follow a run in one call. Progress streams until the run ends or you interrupt to detach.",
        input: { type: "object", properties: { run_id: { type: "string" }, after_sequence: { type: "integer", minimum: 0 } }, required: ["run_id"], additionalProperties: false },
        execute: follow,
      });
    });
    await ctx.mcp.transform((editor) => {
      if (editor.get("xg-go")) throw new Error("MCP server xg-go is already configured");
      editor.set("xg-go", { ...connection(), codemode: false });
    });
  },
  async server() {
    return {
      async config(config) {
        config.mcp ??= {};
        if (Object.hasOwn(config.mcp, "xg-go")) {
          throw new Error("MCP server xg-go is already configured");
        }
        config.mcp["xg-go"] = { ...connection(), enabled: true };
      },
    };
  },
};
