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
  const detached = () => ({ content: `已脱离 ${args.run_id} · next_sequence=${cursor ?? 0}\n在对话中提供这个运行 ID，请助手继续显示进度。` });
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
      if (page.terminal) return { content: page.finished };
    }
  } catch (error) {
    if (!signal.aborted) throw error;
  }
  return detached();
}

const commandTool = "xg-go_xg_go_command";

function startsSearch(tool, input) {
  return tool === commandTool && typeof input.command === "string"
    && !/^\s*(?:status|follow|list|cancel|result)(?:\s|$)/.test(input.command);
}

function modelRef(model) {
  if (!model?.providerID || !model.id) throw new Error("Cannot identify the OpenCode model for this message");
  const { providerID, id, variant } = model;
  return { providerID, id, ...(variant ? { variant } : {}) };
}

function withModel(input, model) {
  return { ...input, config: { ...input.config, opencode_model: model } };
}

// Scope retries to one session. Never store message contents or credentials.
function modelBindings() {
  const pending = new Map();
  const key = (session, kind, token) => JSON.stringify([session, kind, token]);
  function remember(session, kind, token, model) {
    if (!token) return;
    const id = key(session, kind, token);
    pending.delete(id);
    if (pending.size >= 128) pending.delete(pending.keys().next().value);
    pending.set(id, model);
  }
  return {
    async resolve(session, input, current) {
      const confirm = input.command.match(/(?:^|\s)--confirm\s+(\S+)/)?.[1];
      const model = (confirm && pending.get(key(session, "confirm", confirm)))
        || (input.start_key && pending.get(key(session, "start", input.start_key)))
        || await current();
      remember(session, "start", input.start_key, model);
      return model;
    },
    record(session, model, result) {
      let receipt = result.structuredContent?.result;
      if (!receipt) {
        const content = result.content ?? result.output;
        const text = Array.isArray(content) ? content.find(part => part.type === "text")?.text : content;
        try { receipt = JSON.parse(text); } catch { return; }
      }
      remember(session, "confirm", receipt?.confirm_token, model);
      remember(session, "start", receipt?.start_key, model);
    },
  };
}

export default {
  id: "xg-go",
  async setup(ctx) {
    const bindings = modelBindings();
    await ctx.tool.transform((editor) => {
      if (editor.list().some(tool => tool.id === commandTool)) {
        editor.update(commandTool, tool => {
          const execute = tool.execute;
          tool.execute = async (input, context) => {
            if (!startsSearch(commandTool, input)) return execute(input, context);
            const { sessionID, messageID } = context;
            const model = await bindings.resolve(sessionID, input, async () => {
              const messages = await ctx.session.context({ sessionID });
              return modelRef(messages.find(message => message.id === messageID)?.model);
            });
            const result = await execute(withModel(input, model), context);
            bindings.record(sessionID, model, result);
            return result;
          };
        });
      }
      // The live tool consumes MCP pages internally and streams them in one tool call.
      if (editor.list().some(tool => tool.id === "xg-go_run_follow")) editor.remove("xg-go_run_follow");
      editor.add({
        name: "xg_go_live_follow",
        options: { codemode: false },
        description: "Follow a run in one call. Progress streams until the run ends or you interrupt to detach. Use the final report to briefly explain what changed, why, and whether the patch was applied.",
        input: { type: "object", properties: { run_id: { type: "string" }, after_sequence: { type: "integer", minimum: 0 } }, required: ["run_id"], additionalProperties: false },
        execute: follow,
      });
    });
    await ctx.mcp.transform((editor) => {
      if (editor.get("xg-go")) throw new Error("MCP server xg-go is already configured");
      editor.set("xg-go", { ...connection(), codemode: false });
    });
  },
  async server({ client } = {}) {
    const bindings = modelBindings();
    return {
      async "tool.execute.before"(event, output) {
        if (!startsSearch(event.tool, output.args)) return;
        const model = await bindings.resolve(event.sessionID, output.args, async () => {
          const path = { id: event.sessionID };
          let info;
          if (event.messageID) {
            const { data } = await client.session.message({ path: { ...path, messageID: event.messageID } });
            info = data?.info;
          } else if (event.callID) {
            // Older V1 hooks identify a tool call without its enclosing message ID.
            const { data } = await client.session.messages({ path });
            info = data?.findLast(message => message.parts.some(
              part => part.type === "tool" && part.callID === event.callID,
            ))?.info;
          }
          return modelRef({
            providerID: info?.providerID ?? info?.model?.providerID,
            id: info?.modelID ?? info?.model?.modelID ?? info?.model?.id,
            variant: info?.variant ?? info?.model?.variant,
          });
        });
        Object.assign(output.args, withModel(output.args, model));
      },
      async "tool.execute.after"(event, output) {
        const model = event.args?.config?.opencode_model;
        if (event.tool === commandTool && model) bindings.record(event.sessionID, modelRef(model), output);
      },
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
