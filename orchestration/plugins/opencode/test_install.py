import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest

from install import COMMAND, STATE, install


class InstallationTest(unittest.TestCase):
    def test_incomplete_installation_manifest_is_rejected(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            install(root)
            state = root / STATE
            manifest = json.loads(state.read_bytes())
            command = root / COMMAND
            del manifest["objects"][str(command)]
            state.write_text(json.dumps(manifest))
            original = command.read_bytes()
            with self.assertRaises(ValueError):
                install(root, uninstall=True)
            self.assertEqual(command.read_bytes(), original)
            self.assertEqual(json.loads(state.read_bytes()), manifest)

    def test_live_follow_returns_the_complete_terminal_report(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            install(root)
            env = dict(os.environ, XG_GO_MCP_URL="https://example.test/api/v1/mcp",
                       XGOVERNOR_BEARER_TOKEN="test")
            subprocess.run(["node", "--input-type=module"], cwd=root, env=env, check=True, text=True,
                           input=r"""
import assert from "node:assert/strict";
import plugin from "./plugins/xg-go.js";
let follow;
await plugin.setup({
  tool: { transform: edit => edit({ list: () => [], add: tool => { follow = tool; } }) },
  mcp: { transform: () => {} },
});
const finished = "report\n" + "答".repeat(400000) + "\n\n```\n    sample\n```\nTAIL";
const page = { terminal: true, next_sequence: 17, frame: "progress", finished };
globalThis.fetch = async () => Response.json({ result: { structuredContent: { result: page } } });
const reply = await follow.execute({ run_id: "run" }, {
  signal: new AbortController().signal, progress() {},
});
assert.equal(reply.content, finished);
""")
