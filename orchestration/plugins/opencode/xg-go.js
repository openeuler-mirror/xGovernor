// OpenCode loads this entry as a local plugin. Runs belong to the MCP application.
const command = ["xg-go", "mcp"];

function connection() {
  const endpoint = process.env.XGOVERNOR_MCTS_MCP_URL;
  if (endpoint === undefined) return { type: "local", command };

  const url = new URL(endpoint);
  const bound = /^\/api\/v1\/sessions\/[^/]+\/mcp$/.test(url.pathname);
  const loopback = ["127.0.0.1", "localhost", "[::1]"].includes(url.hostname);
  if (
    (url.protocol !== "https:" && !(url.protocol === "http:" && loopback)) ||
    url.username || url.password || url.search || url.hash ||
    (!bound && url.pathname !== "/api/v1/mcp")
  ) {
    throw new Error("Configure a secure xGovernor MCP endpoint");
  }

  const token = process.env.XGOVERNOR_BEARER_TOKEN;
  if (!token || /\s/.test(token)) throw new Error("Configure XGOVERNOR_BEARER_TOKEN");
  const headers = { Authorization: `Bearer ${token}` };
  if (bound) {
    const clientId = process.env.XGOVERNOR_MCTS_CLIENT_ID;
    if (!clientId || !/^[\x20-\x7e]{1,256}$/.test(clientId) || clientId !== clientId.trim()) {
      throw new Error("Configure XGOVERNOR_MCTS_CLIENT_ID with the session lease holder");
    }
    headers["X-XGovernor-Client-Id"] = clientId;
  }
  return { type: "remote", url: url.href, oauth: false, headers };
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
