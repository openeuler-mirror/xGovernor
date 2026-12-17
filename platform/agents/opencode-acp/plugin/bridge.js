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

function call(socket, method, params, signal) {
  return new Promise((resolve, reject) => {
    if (signal?.aborted) return reject(signal.reason);
    const stream = createConnection(socket);
    const abort = () => stream.destroy(new Error("Tool aborted"));
    signal?.addEventListener("abort", abort, { once: true });
    stream.on("close", () => signal?.removeEventListener("abort", abort));
    stream.on("error", reject);
    stream.setEncoding("utf8");
    let response = "";
    stream.on("data", (chunk) => { response += chunk; });
    stream.on("end", () => {
      try {
        const frame = JSON.parse(response);
        if (frame.error) reject(new Error(frame.error.message));
        else resolve(frame.result);
      } catch (error) {
        reject(error);
      }
    });
    stream.on("connect", () => stream.write(JSON.stringify({ method, params }) + "\n"));
  });
}

const globScript = `
shopt -s globstar nullglob
if [[ "$2" = true ]]; then shopt -s dotglob; fi
IFS=
for file in $1; do
  [[ -f "$file" ]] && printf '%s\\n' "$file"
done
exit 0
`;

async function execute(tool, args, cwd, rpc, signal) {
  const path = resolve(cwd, args.path ?? ".");
  const read = async (range = {}) => (await rpc("fs/read_text_file", { path, ...range }, signal)).content;
  const write = (content) => rpc("fs/write_text_file", { path, content }, signal);
  const terminal = async (command, args, cwd) => {
    const { terminalId } = await rpc("terminal/create", { command, args, cwd }, signal);
    try {
      const { exitCode } = await rpc("terminal/wait_for_exit", { terminalId }, signal);
      const { output, truncated } = await rpc("terminal/output", { terminalId }, signal);
      return { output: truncated ? output + "\n[truncated]" : output, exitCode };
    } finally {
      await rpc("terminal/release", { terminalId });
    }
  };
  const page = (text, start, limit) => text.trimEnd().split("\n").slice(start, limit == null ? undefined : start + limit).join("\n");
  switch (tool) {
    case "read": {
      const { exitCode } = await terminal("test", ["-d", path], cwd);
      const offset = Math.max(1, args.offset ?? 1);
      if (exitCode === 0) {
        const { output, exitCode } = await terminal("ls", ["-1A", "--", path], cwd);
        if (exitCode !== 0) throw new Error(output);
        return page(output, offset - 1, args.limit);
      }
      return read({ line: offset, limit: args.limit });
    }
    case "write": {
      const { output, exitCode } = await terminal("mkdir", ["-p", "--", dirname(path)], cwd);
      if (exitCode !== 0) throw new Error(output);
      await write(args.content);
      return `Wrote ${workspacePath(cwd, path)}`;
    }
    case "edit": {
      const text = await read();
      if (!args.oldString || args.oldString === args.newString) throw new Error("Provide different, nonempty text to replace");
      const parts = text.split(args.oldString);
      if (parts.length === 1) throw new Error("Text to replace was not found");
      if (parts.length > 2 && !args.replaceAll) throw new Error("Text to replace matches more than once");
      await write(parts.join(args.newString));
      return `Edited ${workspacePath(cwd, path)}`;
    }
    case "glob": {
      if (args.pattern.startsWith("/") || args.pattern.split("/").includes("..")) {
        throw new Error("Glob pattern must be relative to the search directory");
      }
      const { output, exitCode } = await terminal("bash", ["-c", globScript, "glob", args.pattern, String(args.hidden ?? false)], path);
      if (exitCode !== 0) throw new Error(output);
      return page(output, 0, args.limit);
    }
    case "grep": {
      const flags = ["-r", "-n", "-H", "-I", args.literal ? "-F" : "-E"];
      if (args.caseSensitive === false) flags.push("-i");
      if (args.include) flags.push("--include", args.include);
      const target = workspacePath(cwd, path);
      const { output, exitCode } = await terminal("grep", [...flags, "--", args.pattern, target], cwd);
      if (exitCode !== 0 && exitCode !== 1) throw new Error(output);
      return page(output, 0, args.limit);
    }
    case "shell": {
      if (args.background) throw new Error("Background commands are disabled");
      const shell = ["bash", "-c", args.command];
      const command = args.timeout > 0 ? ["timeout", `${args.timeout / 1000}s`, ...shell] : shell;
      const { output, exitCode } = await terminal(command[0], command.slice(1), resolve(cwd, args.workdir ?? "."));
      return `exit=${exitCode ?? "unknown"}\n${output}`;
    }
  }
}

export default {
  id: "xgovernor.opencode-acp",
  async setup(ctx) {
    const socket = process.env.XG_OPENCODE_ACP_SOCKET;
    const cwd = process.env.XG_OPENCODE_REMOTE_ROOT ?? ctx.location.directory;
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
            return { content: await execute(tool.id, input, cwd, rpc, context.signal) };
          };
        });
      }
    });
    await call(socket, "ready", { cwd: ctx.location.directory });
  },
};
