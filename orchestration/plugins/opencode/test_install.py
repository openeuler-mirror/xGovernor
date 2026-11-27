import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from install import COMMAND, FILES, STATE, install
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

    def test_recover_interrupted_command_upgrade(self):
        legacy_files = {name: source for name, source in FILES.items() if name != COMMAND}
        replace = install_support._replace
        for uninstall in (False, True):
            with self.subTest(uninstall=uninstall), tempfile.TemporaryDirectory() as temporary:
                root = Path(temporary)
                command = root / COMMAND
                state = root / STATE
                with patch.dict(FILES, legacy_files, clear=True):
                    install(root)

                def interrupt(path, data, **kwargs):
                    if path == state and command.exists():
                        raise KeyboardInterrupt
                    replace(path, data, **kwargs)

                with patch.object(install_support, "_replace", side_effect=interrupt):
                    with self.assertRaises(KeyboardInterrupt):
                        install(root)
                self.assertEqual(command.read_bytes(), FILES[COMMAND].read_bytes())
                self.assertIn(str(command), json.loads(state.read_bytes())["pending"])

                install(root, uninstall=uninstall)
                if not uninstall:
                    self.assertEqual(command.read_bytes(), FILES[COMMAND].read_bytes())
                    self.assertIn(str(command), json.loads(state.read_bytes())["objects"])
                    install(root, uninstall=True)
                self.assertTrue(all(not path.exists() for path in (state, *(root / name for name in FILES))))

    def test_legacy_uninstall_preserves_user_command(self):
        legacy_files = {name: source for name, source in FILES.items() if name != COMMAND}
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            with patch.dict(FILES, legacy_files, clear=True):
                install(root)
            command = root / COMMAND
            command.parent.mkdir()
            command.write_text("User command\n")
            with self.assertRaisesRegex(ValueError, "Preserving"):
                install(root)
            install(root, uninstall=True)
            self.assertEqual(command.read_text(), "User command\n")
            self.assertFalse((root / STATE).exists())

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
