import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from install import COMMAND, FILES, PANEL, STATE, install
import install_support


class InstallationTest(unittest.TestCase):
    def test_repeat_install_uninstall_preserves_user_configuration(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            config = root / "opencode.jsonc"
            original = b'{ // keep comments and unrelated settings\n "model": "custom/model",\n}\n'
            config.write_bytes(original)
            other = root / "plugins/other.js"
            other.parent.mkdir()
            other.write_text("export default async () => ({})\n")
            install(root)
            installed = {name: (root / name).read_bytes() for name in FILES}
            install(root)
            self.assertEqual(installed, {n: (root / n).read_bytes() for n in FILES})
            skill = root / "skills/xg-go/SKILL.md"
            skill.write_text("user customization\n")
            with self.assertRaisesRegex(ValueError, "Preserving"):
                install(root, uninstall=True)
            self.assertTrue((root / "plugins/xg-go.js").exists())
            skill.write_bytes(installed["skills/xg-go/SKILL.md"])
            install(root, uninstall=True)
            install(root, uninstall=True)
            self.assertEqual(config.read_bytes(), original)
            self.assertEqual(other.read_text(), "export default async () => ({})\n")
            self.assertFalse((root / STATE).exists())
            self.assertTrue(all(not (root / n).exists() for n in FILES))
            (root / "plugins/xg-go.js").write_text("user plugin")
            with self.assertRaisesRegex(ValueError, "Preserving"):
                install(root)
            self.assertFalse(skill.exists())

    def test_recover_interrupted_configuration_update(self):
        replace = install_support._replace
        for uninstall in (False, True):
            with self.subTest(uninstall=uninstall), tempfile.TemporaryDirectory() as temporary:
                root = Path(temporary)
                state = root / STATE
                panel = root / PANEL
                config = root / "updated.json"
                install(root)
                original_panel = panel.read_bytes()

                def interrupt(path, data, **kwargs):
                    if path == state and panel.read_bytes() != original_panel:
                        raise KeyboardInterrupt
                    replace(path, data, **kwargs)

                with patch.object(install_support, "_replace", side_effect=interrupt):
                    with self.assertRaises(KeyboardInterrupt):
                        install(root, config=config)
                self.assertIn(str(config).encode(), panel.read_bytes())
                self.assertIn(str(panel), json.loads(state.read_bytes())["pending"])

                install(root, uninstall=uninstall)
                if not uninstall:
                    self.assertEqual(panel.read_bytes(), original_panel)
                    install(root, uninstall=True)
                self.assertTrue(all(not path.exists() for path in (state, *(root / name for name in FILES))))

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
            with self.assertRaisesRegex(ValueError, "Unsupported plugin manifest"):
                install(root, uninstall=True)
            self.assertEqual(command.read_bytes(), original)
            self.assertEqual(json.loads(state.read_bytes()), manifest)

    def test_algorithm_commands_are_owned_and_follow_reinstall(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            mcts, alternate = (root / f"commands/{name}.md" for name in ("mcts", "alternate"))
            install(root, algorithms=("mcts",))
            self.assertIn('Pass "mcts"', mcts.read_text())
            alternate.write_text("User command")
            with self.assertRaisesRegex(ValueError, "Preserving"):
                install(root, algorithms=("mcts", "alternate"))
            self.assertEqual(alternate.read_text(), "User command")
            alternate.unlink()
            install(root, algorithms=("mcts", "alternate"))
            install(root, algorithms=("alternate",))
            self.assertFalse(mcts.exists())
