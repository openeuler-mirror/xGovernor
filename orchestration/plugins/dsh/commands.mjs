import { randomUUID } from "node:crypto";

export function apply(ctx) {
  ctx.inject(["commands"], ({ commands }) => {
    for (const [name, prompt] of Object.entries(prompts)) {
      commands.register({
        name,
        description: name === "xg-go" ? "Start an xg-go task or check its progress" : `Start an xg-go run using ${name}`,
        input: { hint: name === "xg-go" ? "<command>" : "<goal>" },
        handler: ({ agent, rawInput }) => {
          agent.steer({
            id: randomUUID(), role: "user", source: { kind: "user" },
            content: [{ type: "text", text: prompt + "\n\n" + rawInput.trim() }],
          });
          return { kind: "success" };
        },
      });
    }
  });
}
