/**
 * xGovernor Bridge Extension
 *
 * Overrides pi's built-in file/exec tools (read, write, edit, bash, ls,
 * find, grep) so that every operation is proxied over a local HTTP bridge
 * (`platform/agents/pi`'s `Bridge`, see its module doc) instead of touching
 * this `pi` process's own local filesystem. `pi` runs unsandboxed on the
 * daemon host, but the sandboxed backend it must actually operate against
 * (a local directory or a remote e2b sandbox) lives on the other side of
 * that bridge.
 *
 * Loaded via `pi -e <this-dir>/index.ts --mode rpc`. Not meant to be used standalone
 * — see README.md.
 *
 * Modeled closely on Pi's own official "Gondolin" example extension
 * (`packages/coding-agent/examples/extensions/gondolin/index.ts` in
 * badlogic/pi-mono), which does the analogous thing for a local micro-VM
 * sandbox instead of an HTTP bridge.
 */

import path from "node:path";
import { AsyncLocalStorage } from "node:async_hooks";
import { randomUUID } from "node:crypto";
import { readFileSync } from "node:fs";
import { createConnection } from "node:net";
import { createInterface } from "node:readline";
import {
	createEditTool,
	createReadTool,
	createWriteTool,
	type EditOperations,
	type ExtensionAPI,
	type ReadOperations,
	type WriteOperations,
} from "@earendil-works/pi-coding-agent";
import { Type } from "typebox";

import { turnLimits, applyOutputLimit, launchConfig, registerModel, type ModelConfig } from "./model-config.ts";

// ---------------------------------------------------------------------------
// Environment
// ---------------------------------------------------------------------------

/**
 * The three env vars `platform/agents/pi::PiRuntime` sets on the spawned `pi`
 * child process (see `CONTRACT.md`). All three are required — this
 * extension is useless without a bridge to talk to.
 */
interface BridgeEnv {
	bridgeUrl: string;
	bridgeToken: string;
	workspaceRoot: string;
}

function readBridgeEnv(): BridgeEnv {
	const bridgeUrl = process.env.XGOVERNOR_BRIDGE_URL;
	const bridgeToken = process.env.XGOVERNOR_BRIDGE_TOKEN;
	const workspaceRoot = process.env.XGOVERNOR_WORKSPACE_ROOT;

	const missing: string[] = [];
	if (!bridgeUrl) missing.push("XGOVERNOR_BRIDGE_URL");
	if (!bridgeToken) missing.push("XGOVERNOR_BRIDGE_TOKEN");
	if (!workspaceRoot) missing.push("XGOVERNOR_WORKSPACE_ROOT");

	if (missing.length > 0) {
		throw new Error(
			`xgovernor-bridge-extension: missing required environment variable(s) [${missing.join(
				", ",
			)}]. This extension only works when launched by platform/agents/pi's PiRuntime, which sets these on the spawned 'pi' process — see CONTRACT.md.`,
		);
	}

	return { bridgeUrl: bridgeUrl as string, bridgeToken: bridgeToken as string, workspaceRoot: workspaceRoot as string };
}

// ---------------------------------------------------------------------------
// Bridge wire types (see CONTRACT.md for the authoritative, documented copy
// of this contract; kept in sync by hand since the Rust side of this bridge,
// platform/agents/pi/src/bridge.rs, is implemented independently from the same
// contract document).
// ---------------------------------------------------------------------------

interface BridgeErrorBody {
	error?: { kind?: string; message?: string };
}

type StatKind = "file" | "directory" | "symlink" | "other" | null;

interface StatResponse {
	exists: boolean;
	kind: StatKind;
	size_bytes: number | null;
	modified_at_ms: number | null;
}

interface ReadResponse {
	content_base64: string;
}

type WriteMode = "create" | "overwrite" | "atomic_overwrite";

interface WriteResponse {
	path: string;
}

interface ExecRequestBody {
	command: string;
	args: string[];
	cwd: string | null;
	env: Record<string, string> | null;
	timeout_ms: number | null;
	shell: string | null;
}

interface ExecResponse {
	stdout_base64: string;
	stderr_base64: string;
	exit_code: number | null;
	timed_out: boolean;
}

interface GlobResponse {
	paths: string[];
}

type GrepMode = "files_with_matches" | "content" | "count";

interface GrepRequestBody {
	query: string;
	base_dir: string;
	include: string | null;
	mode: GrepMode;
	head_limit: number | null;
}

interface GrepResponse {
	entries: string[];
}

interface WorkspaceRootResponse {
	path: string;
}

// ---------------------------------------------------------------------------
// BridgeClient: thin fetch() wrapper around the 8 bridge endpoints.
// ---------------------------------------------------------------------------

const toolContext = new AsyncLocalStorage<{ turn: string; operation: string; signal?: AbortSignal }>();
class BridgeClient {
    turn = "";
    withTool<T>(id: string, work: () => Promise<T>, signal?: AbortSignal): Promise<T> {
        if (signal?.aborted) return Promise.reject(new Error("tool cancelled"));
        return toolContext.run({ turn: this.turn, operation: id || randomUUID(), signal }, work);
    }
	constructor(
		private readonly baseUrl: string,
		private readonly token: string,
	) {}

	private async post<TResponse>(endpoint: string, body: unknown, signal?: AbortSignal): Promise<TResponse> {
		const url = `${this.baseUrl}${endpoint}`;
        const context = toolContext.getStore();
        signal = signal ?? context?.signal;
        if (signal?.aborted) throw new Error("tool cancelled");
		let response: Response;
		try {
			response = await fetch(url, {
				method: "POST",
				headers: {
					"Content-Type": "application/json",
					Authorization: `Bearer ${this.token}`,
                    ...(context ? { "x-xgovernor-turn": context.turn, "x-xgovernor-operation": context.operation } : {}),
				},
				body: JSON.stringify(body ?? {}),
				signal,
			});
		} catch (error) {
			if (signal?.aborted) throw error;
			throw new Error(
				`xgovernor bridge request to ${endpoint} failed: could not reach ${url} (${(error as Error).message})`,
			);
		}

		if (!response.ok) {
			let kind = "unknown";
			let message = response.statusText || `HTTP ${response.status}`;
			try {
				const parsed = (await response.json()) as BridgeErrorBody;
				if (parsed?.error?.kind) kind = parsed.error.kind;
				if (parsed?.error?.message) message = parsed.error.message;
			} catch {
				// Non-JSON error body: fall back to statusText above.
			}
			throw new Error(`xgovernor bridge request to ${endpoint} failed (${response.status} ${kind}): ${message}`);
		}

		return (await response.json()) as TResponse;
	}

	workspaceRoot(): Promise<WorkspaceRootResponse> {
		return this.post<WorkspaceRootResponse>("/v1/workspace-root", {});
	}

	stat(path: string): Promise<StatResponse> {
		return this.post<StatResponse>("/v1/stat", { path });
	}

	read(path: string): Promise<ReadResponse> {
		return this.post<ReadResponse>("/v1/read", { path });
	}

	write(path: string, contentBase64: string, mode: WriteMode): Promise<WriteResponse> {
		return this.post<WriteResponse>("/v1/write", { path, content_base64: contentBase64, mode });
	}

	mkdir(path: string): Promise<Record<string, never>> {
		return this.post<Record<string, never>>("/v1/mkdir", { path });
	}

	exec(request: ExecRequestBody, signal?: AbortSignal): Promise<ExecResponse> {
		return this.post<ExecResponse>("/v1/exec", request, signal);
	}

	glob(pattern: string, baseDir: string | null, limit: number | null): Promise<GlobResponse> {
		return this.post<GlobResponse>("/v1/glob", { pattern, base_dir: baseDir, limit });
	}

	grep(request: GrepRequestBody): Promise<GrepResponse> {
		return this.post<GrepResponse>("/v1/grep", request);
	}
}

// ---------------------------------------------------------------------------
// Shared helpers
// ---------------------------------------------------------------------------

function notFoundError(op: string, absolutePath: string): Error {
	return new Error(`ENOENT: no such file or directory, ${op} '${absolutePath}'`);
}

/** Extension-based MIME sniffing. The bridge has no dedicated endpoint for
 * this (see CONTRACT.md "Implementation notes"); ReadOperations.detectImageMimeType
 * is optional and only used to decide whether to treat a file as an image. */
function detectImageMimeTypeByExtension(absolutePath: string): string | null {
	switch (path.extname(absolutePath).toLowerCase()) {
		case ".png":
			return "image/png";
		case ".jpg":
		case ".jpeg":
			return "image/jpeg";
		case ".gif":
			return "image/gif";
		case ".webp":
			return "image/webp";
		case ".bmp":
			return "image/bmp";
		case ".svg":
			return "image/svg+xml";
		default:
			return null;
	}
}

function posixBasename(candidatePath: string): string {
	const normalized = candidatePath.split(path.sep).join("/");
	const segments = normalized.split("/").filter((segment) => segment.length > 0);
	return segments.length > 0 ? (segments[segments.length - 1] as string) : normalized;
}

/**
 * Rewrites a pi-supplied path from the daemon host's coordinate system into
 * the sandbox's. Pi's session cwd is the spawned `pi` process's
 * `process.cwd()` — i.e. the daemon's own working directory — and that host
 * path leaks into the model's tool arguments via pi's system prompt (see
 * pi_demo.md §11 "cwd 锚定" for the observed failure). Paths under the host
 * cwd have no meaning inside the sandbox, so they are remapped onto the
 * session's sandbox workspace root; paths already inside the workspace root
 * (or anywhere else in the sandbox) pass through untouched.
 *
 * Applied at the Operations boundary of every file/exec tool, so the
 * rewrite happens regardless of which tool (or the model) produced the path.
 */
function rewriteHostCwdPath(workspaceRoot: string, inputPath: string): string {
	const normalized = path.normalize(inputPath);
	if (!path.isAbsolute(normalized)) {
		// Pi resolves relative paths against its session cwd before calling
		// into Operations, so a relative path here is an unexpected fallback
		// case: anchor it to the sandbox workspace root.
		return path.resolve(workspaceRoot, normalized);
	}
	if (normalized === workspaceRoot || normalized.startsWith(workspaceRoot + path.sep)) {
		// Already sandbox-native (e.g. pi's own tool-root cwd): pass through.
		return normalized;
	}
	const hostCwd = process.cwd();
	if (normalized === hostCwd) {
		return workspaceRoot;
	}
	if (normalized.startsWith(hostCwd + path.sep)) {
		return path.join(workspaceRoot, normalized.slice(hostCwd.length + 1));
	}
	return normalized;
}

function createBridgeReadOperations(client: BridgeClient, workspaceRoot: string): ReadOperations {
	return {
		readFile: async (absolutePath) => {
			const response = await client.read(rewriteHostCwdPath(workspaceRoot, absolutePath));
			return Buffer.from(response.content_base64, "base64");
		},
		access: async (absolutePath) => {
			const stat = await client.stat(rewriteHostCwdPath(workspaceRoot, absolutePath));
			if (!stat.exists) throw notFoundError("access", absolutePath);
		},
		detectImageMimeType: async (absolutePath) =>
			detectImageMimeTypeByExtension(rewriteHostCwdPath(workspaceRoot, absolutePath)),
	};
}

function createBridgeWriteOperations(client: BridgeClient, workspaceRoot: string): WriteOperations {
	return {
		writeFile: async (absolutePath, content) => {
			// Pi's WriteOperations interface does not distinguish "create" from
			// "overwrite" (see CONTRACT.md "Implementation notes"); always use
			// atomic_overwrite, a safe superset for both cases.
			await client.write(
				rewriteHostCwdPath(workspaceRoot, absolutePath),
				Buffer.from(content, "utf8").toString("base64"),
				"atomic_overwrite",
			);
		},
		mkdir: async (dir) => {
			await client.mkdir(rewriteHostCwdPath(workspaceRoot, dir));
		},
	};
}

function createBridgeEditOperations(client: BridgeClient, workspaceRoot: string): EditOperations {
	const readOps = createBridgeReadOperations(client, workspaceRoot);
	const writeOps = createBridgeWriteOperations(client, workspaceRoot);
	return {
		readFile: readOps.readFile,
		writeFile: writeOps.writeFile,
		access: readOps.access,
	};
}

type ToolLimits = {
    tool_output_bytes?: number | null;
    read_lines?: number | null;
    search_entries?: number | null;
    terminal_output_bytes?: number | null;
};

const pageSchema = {
    offset: Type.Optional(Type.Integer({ minimum: 1 })),
    limit: Type.Optional(Type.Integer({ minimum: 1 })),
};

function page(entries: string[], offset: number = 1, requested?: number, name?: string, configured?: number | null): string {
    const start = Math.min(offset - 1, entries.length);
    const limit = Math.min(requested ?? Infinity, configured ?? Infinity);
    const end = Math.min(start + limit, entries.length);
    const text = entries.slice(start, end).join("\n");
    if (end === entries.length) return text;
    const parameter = limit === configured ? name : "limit";
    return `${text}\n[truncated: ${parameter}=${limit}; actual=${entries.length}; retained=[${start},${end}); next offset=${end+1}]`;
}

function textResult(text: string, max?: number | null, name = "tool_output_bytes") {
    if (max != null) {
        const bytes = Buffer.from(text);
        if (bytes.length > max) {
            let end = max;
            while (end > 0 && ((bytes[end] ?? 0) & 0xc0) === 0x80) end--;
            text = `${bytes.subarray(0, end).toString()}\n[truncated: ${name}=${max}; actual=${bytes.length}; retained=[0,${end})]`;
        }
    }
    return { content: [{ type: "text" as const, text }], details: undefined };
}

function registerOutputTools(pi: ExtensionAPI, client: BridgeClient, root: string, commandTimeoutMs?: number) {
    const limits: ToolLimits = JSON.parse(process.env.XGOVERNOR_PI_TOOL_LIMITS ?? "{}");
    const result = (text: string) => textResult(text, limits.tool_output_bytes);
    const resolve = (name?: string) => rewriteHostCwdPath(root, name || root);
    const searchPage = (entries: string[], params: {offset?: number; limit?: number}) =>
        result(page(entries.sort(), params.offset, params.limit, "search_entries", limits.search_entries));

    const read = createReadTool(root, { operations: createBridgeReadOperations(client, root) });
    pi.registerTool({
        ...read,
        description: "Read a workspace file. Use offset and limit to request a range of lines.",
        async execute(id, params, signal, onUpdate) {
            return client.withTool(id, async () => {
                const file = resolve(params.path);
                if (detectImageMimeTypeByExtension(file)) {
                    return read.execute(id, params, signal, onUpdate);
                }
                const response = await client.read(file);
                const text = Buffer.from(response.content_base64, "base64").toString();
                if (params.offset == null && params.limit == null && limits.read_lines == null) return result(text);
                const lines = text.match(/[^\n]*\n|[^\n]+$/g) ?? [];
                return result(page(lines.map(line => line.replace(/\r?\n$/, "")), params.offset, params.limit, "read_lines", limits.read_lines));
            }, signal);
        },
    });
    pi.registerTool({
        name: "ls", label: "List directory",
        description: "List workspace directory entries. Offset starts at one.",
        parameters: Type.Object({ path: Type.Optional(Type.String()), ...pageSchema }),
        execute: (id, params, signal) => client.withTool(id, async () => {
            const { paths } = await client.glob("*", resolve(params.path), null);
            return searchPage([...new Set(paths.map(posixBasename))], params);
        }, signal),
    });
    pi.registerTool({
        name: "find", label: "Find files",
        description: "Find workspace paths matching a glob. Offset starts at one.",
        parameters: Type.Object({ pattern: Type.String(), path: Type.Optional(Type.String()), ...pageSchema }),
        execute: (id, params, signal) => client.withTool(id, async () => {
            const base = resolve(params.path);
            const { paths } = await client.glob(params.pattern, base, null);
            return searchPage(paths.map(name => path.relative(base, name)), params);
        }, signal),
    });
    pi.registerTool({
        name: "grep", label: "Grep",
        description: "Search workspace contents. Offset starts at one.",
        parameters: Type.Object({
            pattern: Type.String(), path: Type.Optional(Type.String()), glob: Type.Optional(Type.String()),
            mode: Type.Optional(Type.Union([Type.Literal("files_with_matches"), Type.Literal("content"), Type.Literal("count")])),
            ...pageSchema,
        }),
        execute: (id, params, signal) => client.withTool(id, async () => {
            const { entries } = await client.grep({
                query: params.pattern, base_dir: resolve(params.path),
                include: params.glob ?? null, mode: params.mode ?? "content", head_limit: null,
            });
            return entries.length ? searchPage(entries, params) : result("No matches found");
        }, signal),
    });
    pi.registerTool({
        name: "bash", label: "Bash",
        description: "Run a Bash command in the workspace.",
        parameters: Type.Object({ command: Type.String(), timeout: Type.Optional(Type.Number({ minimum: 0 })) }),
        execute: (id, params, signal) => client.withTool(id, async () => {
            const requested = params.timeout && params.timeout > 0 ? Math.round(params.timeout * 1000) : undefined;
            const timeout = Math.min(commandTimeoutMs ?? Infinity, requested ?? Infinity);
            const response = await client.exec({
                command: params.command, args: [], cwd: root, env: null,
                timeout_ms: Number.isFinite(timeout) ? timeout : null, shell: "bash",
            }, signal);
            const text = Buffer.concat([
                Buffer.from(response.stdout_base64, "base64"),
                Buffer.from(response.stderr_base64, "base64"),
            ]).toString();
            const terminalLimit = limits.terminal_output_bytes;
            const output = terminalLimit != null && terminalLimit <= (limits.tool_output_bytes ?? Infinity)
                ? textResult(text, terminalLimit, "terminal_output_bytes")
                : result(text);
            if (response.timed_out || response.exit_code !== 0) {
                const reason = response.timed_out ? "Command timed out" : `Command exited with code ${response.exit_code}`;
                throw new Error(`${reason}\n${output.content[0]?.text ?? ""}`);
            }
            return output;
        }, signal),
    });
}

// ---------------------------------------------------------------------------
// Extension entry point
// ---------------------------------------------------------------------------

function startModelControl(register: (config: ModelConfig) => Promise<void>) {
    const port = process.env.XGOVERNOR_PI_MODEL_CONTROL_PORT;
    const token = process.env.XGOVERNOR_PI_MODEL_CONTROL_TOKEN;
    if (!port || !token) return;
    const socket = createConnection({ host: "127.0.0.1", port: Number(port) }, () => {
        socket.write(token);
        socket.unref();
    });
    socket.on("error", () => socket.destroy());
    const frames = createInterface({ input: socket, crlfDelay: Infinity });
    void (async () => {
        for await (const frame of frames) {
            let status = 1;
            try {
                await register(JSON.parse(frame));
            } catch {
                status = 0;
            }
            socket.write(Buffer.from([status]));
        }
    })().catch(() => socket.destroy());
}

export default async function (pi: ExtensionAPI): Promise<void> {
    const outputLimits = new Map<string, number | null | undefined>();
    const register = async (config: ModelConfig, persist = false) => {
        const model = await registerModel(pi, config, persist);
        outputLimits.set(JSON.stringify([config.provider, model.id]), config.capabilities?.max_tokens);
    };
    pi.on("before_provider_request", (event, ctx) => {
        if (!ctx.model) return;
        const key = JSON.stringify([ctx.model.provider, ctx.model.id]);
        return applyOutputLimit(event.payload, ctx.model.api, outputLimits.get(key));
    });
    const initialModel = launchConfig();
    if (initialModel) {
        // Register before the native CLI selects its startup model.
        try {
            await register(initialModel, true);
        } catch {
            throw new Error("Unable to register the configured Pi model");
        }
    }
    startModelControl(register);
	const env = readBridgeEnv();
	const client = new BridgeClient(env.bridgeUrl, env.bridgeToken);
	const workspaceRoot = env.workspaceRoot;
    // Only the trusted worker writes this host-side config. It is reloaded at
    // each prompt boundary, allowing init -> step role changes after a fork.
    type RoleConfig = {
        system_prompt?: string; max_turns?: number; tools_enabled?: boolean;
        tool_policy?: { allow?: string[] | null; deny?: string[] | null };
    };
    const { stepLimit, commandTimeoutMs } = turnLimits();
    let role: RoleConfig = {};
    let turns = 0;
    const sandboxTools = ["read", "write", "edit", "bash", "ls", "find", "grep"];
    let activeTools = new Set<string>();
    pi.on("before_agent_start", async () => {
        const configPath = process.env.XGOVERNOR_PI_ROLE_FILE;
        if (configPath) {
            client.turn = JSON.parse(readFileSync(path.join(path.dirname(configPath), "xgovernor-turn.json"), "utf8")).turn_id;
        }
        role = configPath ? JSON.parse(readFileSync(configPath, "utf8")) as RoleConfig : {};
        turns = 0;
        const allow = role.tool_policy?.allow ?? sandboxTools;
        const deny = role.tool_policy?.deny ?? [];
        for (const name of [...allow, ...deny]) {
            if (!sandboxTools.includes(name)) throw new Error(`Unknown Pi bridge tool: ${name}`);
        }
        activeTools = new Set(role.tools_enabled === false ? [] : allow.filter(name => !deny.includes(name)));
        pi.setActiveTools([...activeTools]);
        if (role.system_prompt != null) return { systemPrompt: role.system_prompt };
    });
    pi.on("turn_start", async (_event, ctx) => {
        turns += 1;
        const limit = Math.min(role.max_turns ?? Infinity, stepLimit ?? Infinity);
        if (turns > limit) {
            ctx.ui.notify(JSON.stringify({ type: "xgovernor_max_turns", turn_id: client.turn }));
            await ctx.abort();
        }
    });
    pi.on("tool_call", async (event) => {
        if (!activeTools.has(event.toolName)) return { block: true, reason: "Tool disallowed by role policy" };
    });

    registerOutputTools(pi, client, workspaceRoot, commandTimeoutMs);
    const writeTool = createWriteTool(workspaceRoot, { operations: createBridgeWriteOperations(client, workspaceRoot) });
    const editTool = createEditTool(workspaceRoot, { operations: createBridgeEditOperations(client, workspaceRoot) });
	pi.registerTool({
		...writeTool,
		async execute(id, params, signal, onUpdate) {
			return client.withTool(id, () => writeTool.execute(id, params, signal, onUpdate), signal);
		},
	});
	pi.registerTool({
		...editTool,
		async execute(id, params, signal, onUpdate) {
			return client.withTool(id, () => editTool.execute(id, params, signal, onUpdate), signal);
		},
	});
}
