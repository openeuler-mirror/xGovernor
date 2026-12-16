import assert from "node:assert/strict";
import test from "node:test";
import plugin from "./xg-go.js";

const command = "xg-go_xg_go_command";
const first = { providerID: "one", id: "family/alpha", variant: "high" };
const second = { providerID: "two", id: "beta" };

test("V1 resolves the tool call's own message and preserves its argument object", async () => {
  const session = { messages: async () => ({ data: [
    { info: { providerID: "one", modelID: first.id, variant: "high" }, parts: [{ type: "tool", callID: "c" }] },
    { info: { model: second }, parts: [] },
  ] }) };
  const hooks = await plugin.server({ client: { session } });
  const args = { command: "--algorithm mcts fix" };
  await hooks["tool.execute.before"]({ tool: command, sessionID: "a", callID: "c" }, { args });
  assert.deepEqual(args.config.opencode_model, first);
  await hooks["tool.execute.after"]({ tool: command, sessionID: "a", args }, {
    output: '{"confirm_token":"receipt"}',
  });
  const retry = { command: args.command + " --confirm receipt" };
  await hooks["tool.execute.before"]({ tool: command, sessionID: "a" }, { args: retry });
  assert.deepEqual(retry.config.opencode_model, first);
});

async function setup() {
  const messages = [
    { id: "old", model: { ...first, apiKey: "must stay private" } },
    { id: "new", model: second },
  ];
  const tools = {};
  await plugin.setup({
    session: { context: async ({ sessionID }) => sessionID === "a" ? messages : messages.slice(1) },
    mcp: { transform: callback => callback({ get() {}, set() {} }) },
    tool: { transform: callback => callback({
      list: () => [{ id: command }], add() {},
      update(name, transform) {
        const tool = { execute: async input => ({
          input, content: [{ type: "text", text: '{"confirm_token":"confirmation"}' }],
        }) };
        transform(tool);
        tools[name] = tool;
      },
    }) },
  });
  return async (name, input, messageID, sessionID = "a") =>
    (await tools[name].execute(input, { messageID, sessionID })).input;
}

test("command pins the calling message and its confirmation, not the newest model", async () => {
  const call = await setup();
  const input = { command: "--algorithm mcts fix" };
  assert.deepEqual(await call(command, input, "old"), { ...input, config: { opencode_model: first } });
  const retry = { command: input.command + " --confirm confirmation" };
  assert.deepEqual((await call(command, retry, "new")).config.opencode_model, first);
  assert.deepEqual((await call(command, input, "new")).config.opencode_model, second);
  assert.deepEqual(await call(command, { command: "status run" }), { command: "status run" });
  await assert.rejects(call(command, input, "unknown"), /model for this message/);
});

test("structured starts preserve settings, retain the model on retries and isolate sessions", async () => {
  const call = await setup();
  const input = { command: "fix", start_key: "k", config: { network_policy: "offline" } };
  assert.deepEqual((await call(command, input, "old")).config, { ...input.config, opencode_model: first });
  assert.deepEqual((await call(command, input, "new")).config.opencode_model, first);
  assert.deepEqual((await call(command, input, "new", "b")).config.opencode_model, second);
  assert.deepEqual((await call(command, { ...input, start_key: "k2" }, "new")).config.opencode_model, second);
});
