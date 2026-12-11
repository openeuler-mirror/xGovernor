"""The plugin installers share one ownership and deployment binding policy."""

import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import install_support
from xiaoo.install import install as install_xiaoo

class PluginOwnershipTest(unittest.TestCase):
    def test_remote_registration_references_environment_credentials(self):
        endpoint = "https://example.test/api/v1/sessions/runtime-1/mcp"
        with tempfile.TemporaryDirectory() as directory, patch.dict(os.environ, {
            "HOME": directory,
            "XG_GO_MCP_URL": endpoint,
            "XG_GO_CLIENT_ID": "lease-holder",
            "XGOVERNOR_BEARER_TOKEN": "synthetic-credential",
        }, clear=True):
            root = Path(directory) / "config"
            install_xiaoo(root)
            config = (root / "mcp.json").read_text()
            server = json.loads(config)["mcpServers"]["xg-go"]
            self.assertEqual(server["url"], endpoint)
            self.assertEqual(server["bearer_token_env"], "XGOVERNOR_BEARER_TOKEN")
            self.assertNotIn("synthetic-credential", config)

    def test_rejecting_a_remote_address_preserves_registration(self):
        with tempfile.TemporaryDirectory() as directory, patch.dict(
            os.environ, {"HOME": directory}, clear=True,
        ):
            root = Path(directory) / "config"
            install_xiaoo(root)
            registration = root / "mcp.json"
            original = registration.read_bytes()
            os.environ["XG_GO_MCP_URL"] = "http://example.test/api/v1/mcp"
            with self.assertRaises(ValueError):
                install_xiaoo(root)
            self.assertEqual(registration.read_bytes(), original)

    def test_install_recovers_at_write_boundaries(self):
        with tempfile.TemporaryDirectory() as directory, patch.dict(
            os.environ, {"HOME": directory}, clear=True,
        ):
            home = Path(directory)
            root = home / "config"
            root.mkdir()
            registration = root / "mcp.json"
            journal = root / install_support.STATE
            skill = home / ".xiaoo/skills/xg-go/SKILL.md"
            command = home / ".xiaoo/commands/xg-go.md"
            original = b'{"mcpServers":{"other":{"command":"other"}}}'
            registration.write_bytes(original)
            replace = install_support._replace

            def interrupt(path, data, **options):
                if path == journal and skill.is_file():
                    raise OSError("interrupted before publishing the manifest")
                return replace(path, data, **options)

            with patch.object(install_support, "_replace", side_effect=interrupt):
                with self.assertRaises(OSError):
                    install_xiaoo(root)
            self.assertNotEqual(registration.read_bytes(), original)
            self.assertTrue(journal.is_file())
            self.assertTrue(skill.is_file())
            self.assertTrue(command.is_file())

            install_xiaoo(root, uninstall=True)
            self.assertEqual(registration.read_bytes(), original)
            for path in (journal, skill, command):
                self.assertFalse(path.exists(), path)

    def test_ownership_and_binding_are_consistent_across_platforms(self):
        with tempfile.TemporaryDirectory() as directory, patch.dict(
            os.environ, {"HOME": directory}, clear=True,
        ):
            home = Path(directory)
            root = home / "config"
            config = home / "deployment.json"
            config.write_text("{}")
            install_xiaoo(root, config=config)
            registration = root / "mcp.json"
            data = json.loads(registration.read_bytes())
            plugin = data["mcpServers"]["xg-go"]
            self.assertEqual(plugin["args"][:2], ["--config", str(config)])
            plugin["command"] = "user-command"
            registration.write_text(json.dumps(data))
            saved = registration.read_bytes()
            for uninstall in (False, True):
                with self.assertRaises(ValueError):
                    install_xiaoo(root, config=config.with_name("replacement.json"), uninstall=uninstall)
                self.assertEqual(registration.read_bytes(), saved)
            self.assertEqual(config.read_text(), "{}")
