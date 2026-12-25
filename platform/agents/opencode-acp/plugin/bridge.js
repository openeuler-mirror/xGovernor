import { createConnection } from "node:net";
import { tmpdir } from "node:os";
import { dirname, join, relative, resolve } from "node:path";

const tools = ["shell", "read", "write", "edit", "glob", "grep"];
const actions = { write: "edit", edit: "edit", read: "read", glob: "glob", grep: "grep", shell: "shell" };

// Only OpenCode's environment instruction describes the local session directory.
function normalizeEnvironment(system, directory) {
  const temp = join(tmpdir(), "opencode");
  for (const block of system) {
    if (block.type !== "text") continue;
    const instructions = block.metadata?.experimental?.instructions;
    const env = instructions?.find((item) => item.key === "core/environment");
    if (!env?.text) continue;
    const text = env.text.split("\n").map((line) => {
      if (line === `  Working directory: ${directory}`) return "  Working directory: .";
      if (line === `  Workspace root folder: ${directory}`) return "  Workspace root folder: .";
      if (line.startsWith(`  Prefer ${temp} over generic system temporary directories`)) {
        return '  For temporary files in shell commands, use "${TMPDIR:-/tmp}".';
      }
      return line;
    }).join("\n");
    block.text = block.text.replace(env.text, () => text);
  }
}

function workspacePath(cwd, path) {
  const name = relative(cwd, path);
  if (name === ".." || name.startsWith("../")) return path;
  return name ? `./${name}` : ".";
}

class UnknownOutcome extends Error {}

async function call(socket, method, params, signal) {
  signal?.throwIfAborted();
  const mutates = method === "fs/write_text_file" || method === "terminal/create";
  let sent = false;
  const frame = await new Promise((resolve, reject) => {
    const stream = createConnection(socket);
    const abort = () => stream.destroy(new Error("Tool aborted"));
    signal?.addEventListener("abort", abort, { once: true });
    stream.on("close", () => {
      signal?.removeEventListener("abort", abort);
      reject(new Error("Bridge closed without a reply"));
    });
    stream.on("error", reject);
    stream.setEncoding("utf8");
    let response = "";
    stream.on("data", (chunk) => { response += chunk; });
    stream.on("end", () => {
      try {
        resolve(JSON.parse(response));
      } catch (error) {
        reject(error);
      }
    });
    stream.on("connect", () => {
      if (signal?.aborted) return abort();
      // Closing this socket cannot cancel a request already forwarded to ACP.
      if (mutates) signal?.removeEventListener("abort", abort);
      sent = true;
      stream.write(JSON.stringify({ method, params }) + "\n");
    });
  }).catch((cause) => {
    if (sent && mutates) throw new UnknownOutcome(method + " outcome unknown", { cause });
    throw cause;
  });
  if (frame?.error?.message && !(mutates && frame.error.code === -32800)) {
    throw new Error(frame.error.message);
  }
  if (!frame?.result || typeof frame.result !== "object" ||
      (method === "terminal/create" && !frame.result.terminalId)) {
    const Failure = mutates ? UnknownOutcome : Error;
    throw new Failure(method + " outcome unknown");
  }
  return frame.result;
}

function sideEffects() {
  let tail = Promise.resolve();
  let blocked;
  return (signal, run) => new Promise((resolve, reject) => {
    const cancel = () => reject(signal.reason);
    signal?.throwIfAborted();
    signal?.addEventListener("abort", cancel, { once: true });
    tail = tail.then(async () => {
      signal?.removeEventListener("abort", cancel);
      if (signal?.aborted) return;
      if (blocked) return reject(blocked);
      try {
        const result = await run();
        signal?.throwIfAborted();
        resolve(result);
      } catch (error) {
        if (error instanceof UnknownOutcome) blocked = error;
        reject(error);
      }
    });
  });
}

async function terminal(rpc, signal, command, args, cwd) {
  let terminalId;
  let exited = false;
  try {
    ({ terminalId } = await rpc("terminal/create", { command, args, cwd }, signal));
    const { exitCode } = await rpc("terminal/wait_for_exit", { terminalId }, signal);
    exited = true;
    const { output, truncated } = await rpc("terminal/output", { terminalId }, signal);
    return { output, truncated, exitCode };
  } finally {
    if (terminalId) {
      try {
        await cleanup(rpc, { terminalId }, exited);
      } catch (cause) {
        throw new UnknownOutcome("Terminal cleanup unconfirmed", { cause });
      }
    }
  }
}

async function cleanup(rpc, id, exited) {
  try {
    if (!exited) {
      // A stop request alone does not establish that the command exited.
      try {
        await rpc("terminal/kill", id);
      } finally {
        await rpc("terminal/wait_for_exit", id);
      }
    }
  } finally {
    await rpc("terminal/release", id);
  }
}

function page({ output, truncated }, start, limit, entries) {
  const trimmed = output.replace(/\r?\n$/, "");
  const lines = trimmed ? trimmed.split("\n") : [];
  const end = start + Math.max(0, Math.min(limit ?? Infinity, entries));
  const text = lines.slice(start, end).join("\n");
  if (truncated) return text + "\n[truncated: terminal output incomplete, offsets may be inaccurate]";
  return end < lines.length ? text + "\n[truncated: more entries available]" : text;
}

function edit(text, { oldString, newString, replaceAll }) {
  if (!oldString || oldString === newString) throw new Error("Provide different, nonempty text to replace");
  const needle = oldString.replaceAll("\r\n", "\n");
  const parts = text.replaceAll("\r\n", "\n").split(needle);
  if (parts.length === 1) throw new Error("Text to replace was not found");
  if (parts.length > 2 && !replaceAll) throw new Error("Text to replace matches more than once");

  // Match on LF, but take untouched spans directly from the original string.
  let cursor = 0;
  let crlf = text.indexOf("\r\n");
  function advance(length) {
    cursor += length;
    while (crlf !== -1 && crlf < cursor) {
      cursor++;
      crlf = text.indexOf("\r\n", crlf + 2);
    }
  }
  let result = "";
  let next = text.indexOf("\n");
  const last = text.lastIndexOf("\n");
  for (const part of parts.slice(0, -1)) {
    const start = cursor;
    advance(part.length);
    result += text.slice(start, cursor);
    if (next !== -1 && next < cursor) next = text.indexOf("\n", cursor);
    const eol = next === -1 ? last : next;
    result += newString.replace(/\r?\n/g, text[eol - 1] === "\r" ? "\r\n" : "\n");
    advance(needle.length);
  }
  result += text.slice(cursor);
  if (text === result) throw new Error("Replacement leaves the file unchanged");
  return result;
}

// Keep the file bytes in the terminal. Only the BOM flag crosses the bridge.
const prepareWrite = `
mkdir -p -- "$1" || exit $?
if [[ -f "$2" ]]; then
  prefix=$(od -An -N3 -tx1 -- "$2") || exit $?
  if [[ $prefix == *"ef bb bf" ]]; then printf 1; fi
fi
`;

const globScript = `
shopt -s globstar nullglob
if [[ "$2" = true ]]; then shopt -s dotglob; fi
IFS=
for file in $1; do
  [[ -f "$file" ]] && printf '%s\\n' "$file"
done
exit 0
`;

async function execute(tool, args, cwd, rpc, signal, entries) {
  const path = resolve(cwd, args.path ?? ".");
  const read = async (range = {}) => (await rpc("fs/read_text_file", { path, ...range }, signal)).content;
  const write = (content) => rpc("fs/write_text_file", { path, content }, signal);
  const run = (command, argv, dir = cwd) => terminal(rpc, signal, command, argv, dir);
  switch (tool) {
    case "read": {
      const { exitCode } = await run("test", ["-d", path]);
      const offset = Math.max(1, args.offset ?? 1);
      if (exitCode === 0) {
        const listing = await run("ls", ["-1A", "--", path]);
        if (listing.exitCode !== 0) throw new Error(listing.output);
        return page(listing, offset - 1, args.limit, entries);
      }
      return read({ line: offset, limit: args.limit });
    }
    case "write": {
      const probe = args.content.startsWith("\uFEFF") ? "" : path;
      const { output, exitCode } = await run("bash", ["-c", prepareWrite, "write", dirname(path), probe]);
      if (exitCode !== 0) throw new Error(output);
      await write(output === "1" ? "\uFEFF" + args.content : args.content);
      return `Wrote ${workspacePath(cwd, path)}`;
    }
    case "edit": {
      await write(edit(await read(), args));
      return `Edited ${workspacePath(cwd, path)}`;
    }
    case "glob": {
      if (args.pattern.startsWith("/") || args.pattern.split("/").includes("..")) {
        throw new Error("Glob pattern must be relative to the search directory");
      }
      const result = await run("bash", ["-c", globScript, "glob", args.pattern, String(args.hidden ?? false)], path);
      if (result.exitCode !== 0) throw new Error(result.output);
      return page(result, 0, args.limit, entries);
    }
    case "grep": {
      const flags = ["-r", "-n", "-H", "-I", args.literal ? "-F" : "-E"];
      if (args.caseSensitive === false) flags.push("-i");
      if (args.include) flags.push("--include", args.include);
      const target = workspacePath(cwd, path);
      const result = await run("grep", [...flags, "--", args.pattern, target]);
      if (result.exitCode !== 0 && result.exitCode !== 1) throw new Error(result.output);
      return page(result, 0, args.limit, entries);
    }
    case "shell": {
      if (args.background) throw new Error("Background commands are disabled");
      const shell = ["bash", "-c", args.command];
      const command = args.timeout > 0 ? ["timeout", `${args.timeout / 1000}s`, ...shell] : shell;
      const { output, exitCode, truncated } = await run(command[0], command.slice(1), resolve(cwd, args.workdir ?? "."));
      return `exit=${exitCode ?? "unknown"}\n${output}` + (truncated ? "\n[truncated]" : "");
    }
  }
}

export default {
  id: "xgovernor.opencode-acp",
  async setup(ctx) {
    const socket = process.env.XG_OPENCODE_ACP_SOCKET;
    const cwd = process.env.XG_OPENCODE_REMOTE_ROOT ?? ctx.location.directory;
    const enqueue = sideEffects();
    const configured = process.env.XGOVERNOR_AGENT_SEARCH_ENTRIES;
    let entries = Infinity;
    if (configured !== undefined) {
      entries = Number(configured);
      if (!/^\d+$/.test(configured) || !Number.isSafeInteger(entries) || entries < 1) {
        throw new Error("XGOVERNOR_AGENT_SEARCH_ENTRIES must be a positive integer");
      }
    }
    const bindings = new Set();
    const visible = (id) => tools.includes(id);
    await ctx.session.hook("prompt", (event) => {
      bindings.add(event.sessionID);
    });
    await ctx.session.hook("context", (event) => {
      normalizeEnvironment(event.system, ctx.location.directory);
      const available = tools.filter((id) => Object.hasOwn(event.tools, id));
      const ordered = available.map((id) => [id, event.tools[id]]);
      for (const id of Object.keys(event.tools)) delete event.tools[id];
      for (const [id, definition] of ordered) event.tools[id] = definition;
    });
    await ctx.permission.hook("evaluate", (event) => {
      if (Object.values(actions).includes(event.action)) event.effect = "ask";
    });
    await ctx.tool.hook("execute.before", (event) => {
      if (!visible(event.tool) || !bindings.has(event.sessionID)) {
        throw new Error("Tool is disabled in controlled mode");
      }
    });
    await ctx.tool.transform((editor) => {
      for (const tool of editor.list()) {
        if (!visible(tool.id)) { editor.remove(tool.id); continue; }
        editor.update(tool.id, (entry) => {
          entry.output = undefined;
          entry.execute = async (args, context) => {
            await ctx.permission.assert({
              sessionID: context.sessionID,
              agent: context.agent,
              action: actions[tool.id],
              resources: [args.path ?? args.workdir ?? args.pattern ?? args.command ?? "."],
              source: { type: "tool", messageID: context.messageID, id: context.id },
            });
            const rpc = (method, params, signal) =>
              call(socket, method, { sessionId: context.sessionID, ...params }, signal);
            const input = { ...args };
            for (const key of ["path", "workdir"]) {
              const local = ctx.location.directory;
              if (input[key] === local || input[key]?.startsWith(local + "/")) {
                input[key] = cwd + input[key].slice(local.length);
              }
            }
            const run = () => execute(tool.id, input, cwd, rpc, context.signal, entries);
            const mutates = ["edit", "write", "shell"].includes(tool.id);
            return { content: await (mutates ? enqueue(context.signal, run) : run()) };
          };
        });
      }
    });
    await call(socket, "ready", { cwd: ctx.location.directory });
  },
};
