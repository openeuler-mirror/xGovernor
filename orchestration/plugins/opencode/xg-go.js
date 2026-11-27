// OpenCode loads this entry as a local plugin. Runs belong to the MCP application.
import { execFileSync } from "node:child_process";
import { fileURLToPath } from "node:url";

const python = "python3";
const command = ["xg-go", "mcp"];

function connection() {
  if (process.env.XG_GO_MCP_URL === undefined) return { type: "local", command };
  const validator = fileURLToPath(new URL("../xg-go-remote.py", import.meta.url));
  const { url, headers } = JSON.parse(execFileSync(python, [validator], { encoding: "utf8" }));
  headers.Authorization = `Bearer ${process.env.XGOVERNOR_BEARER_TOKEN}`;
  return { type: "remote", url, oauth: false, headers };
}

export default {
  id: "xg-go",
  async setup(ctx) {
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
