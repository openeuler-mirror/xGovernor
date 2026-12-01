import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { existsSync, mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createInterface } from "node:readline";
import { test } from "node:test";
import { fileURLToPath } from "node:url";

async function readBytes(socket, count) {
    for (;;) {
        const bytes = socket.read(count);
        if (bytes !== null) return bytes;
        await once(socket, "readable", { signal: AbortSignal.timeout(5000) });
    }
}

test("real Pi disables discovery and accepts models over worker control", { timeout: 20000 }, async () => {
    const dir = mkdtempSync(join(tmpdir(), "xgov-discovery-"));
    mkdirSync(join(dir, ".pi", "extensions"), { recursive: true });
    const marker = join(dir, "unexpected-extension");
    writeFileSync(
        join(dir, ".pi", "extensions", "unwanted.ts"),
        `import {writeFileSync} from 'node:fs'; export default function(){writeFileSync(${JSON.stringify(marker)},'loaded');}`,
    );
    const server = createServer();
    server.listen(0, "127.0.0.1");
    await once(server, "listening");
    const connection = once(server, "connection", { signal: AbortSignal.timeout(8000) });
    const token = randomUUID();
    const child = spawn(process.env.PI_TEST_EXECUTABLE ?? "pi", [
        "--mode", "rpc", "--no-extensions", "--no-skills", "--no-context-files",
        "--no-prompt-templates", "--no-themes", "--no-session",
        "-e", fileURLToPath(new URL("index.ts", import.meta.url)),
    ], {
        cwd: dir,
        env: {
            ...process.env,
            HOME: dir,
            PI_OFFLINE: "1",
            PI_CODING_AGENT_DIR: join(dir, "agent"),
            XGOVERNOR_BRIDGE_URL: "http://127.0.0.1:1",
            XGOVERNOR_BRIDGE_TOKEN: "test",
            XGOVERNOR_WORKSPACE_ROOT: dir,
            XGOVERNOR_PI_MODEL_CONTROL_PORT: String(server.address().port),
            XGOVERNOR_PI_MODEL_CONTROL_TOKEN: token,
        },
    });
    const exited = once(child, "exit");
    let stderr = "";
    child.stderr.on("data", data => stderr += data);
    const lines = createInterface({ input: child.stdout });

    const replies = new Map();
    lines.on("line", line => {
        try {
            const response = JSON.parse(line);
            replies.get(response.id)?.(response);
        } catch { /* Ignore diagnostic output. */ }
    });
    const terminated = exited.then(() => { throw new Error(`Pi exited: ${stderr}`); });

    function rpc(id, request) {
        const reply = new Promise(resolve => replies.set(id, resolve));
        child.stdin.write(JSON.stringify({ id, ...request }) + "\n");
        return Promise.race([reply, terminated]).finally(() => replies.delete(id));
    }

    let control;
    try {
        [control] = await Promise.race([connection, terminated]);
        assert.equal((await readBytes(control, token.length)).toString(), token);
        control.write(JSON.stringify({
            provider: "fixture-provider",
            model: "fixture-model",
            capabilities: { context_window: 8000 },
            api: "openai-completions",
            apiBase: "http://127.0.0.1:1/v1",
            apiKey: "synthetic-control-secret",
        }) + "\n");
        assert.deepEqual(await readBytes(control, 1), Buffer.from([1]));
        const selected = await rpc("select", {
            type: "set_model",
            provider: "fixture-provider",
            modelId: "fixture-model",
        });
        assert.equal(selected.success, true, stderr);
        const commands = await rpc("commands", { type: "get_commands" });
        assert.equal(commands.success, true, stderr);
        assert.ok(!commands.data.commands.some(command => command.name === "xgovernor-model"));
        assert.equal(existsSync(marker), false);
    } finally {
        control?.destroy();
        server.close();
        child.kill();
        lines.close();
        await exited;
        rmSync(dir, { recursive: true, force: true });
    }
});
