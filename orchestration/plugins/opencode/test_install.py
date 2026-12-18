import json
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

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
            cli = root / "xg-go"
            cli.write_text(r'''#!/usr/bin/env python3
import json, sys
assert sys.argv[-3:] == ["mcp", "--agent", "opencode"]
for line in sys.stdin:
    message = json.loads(line)
    if "id" not in message:
        continue
    result = {"protocolVersion": "2025-11-25"}
    if message["method"] == "tools/call":
        assert message["params"]["name"] == "run_follow"
        finished = "report\n" + "答" * 400000 + "\n\n```\n    sample\n```\nTAIL"
        page = {"terminal": True, "next_sequence": 17, "frame": "progress", "finished": finished}
        result = {"structuredContent": {"result": page}}
    print(json.dumps({"jsonrpc": "2.0", "id": message["id"], "result": result}), flush=True)
''')
            cli.chmod(0o700)
            with patch("install.launch_command", return_value=str(cli)):
                install(root)
            subprocess.run(["node", "--input-type=module"], cwd=root, check=True, text=True,
                           input=r"""
import assert from "node:assert/strict";
import plugin from "./plugins/xg-go.js";
let follow;
await plugin.setup({
  tool: { transform: edit => edit({ list: () => [], add: tool => { follow = tool; } }) },
  mcp: { transform: () => {} },
});
const finished = "report\n" + "答".repeat(400000) + "\n\n```\n    sample\n```\nTAIL";
const reply = await follow.execute({ run_id: "run" }, {
  signal: new AbortController().signal, progress() {},
});
assert.equal(reply.content, finished);
""")
