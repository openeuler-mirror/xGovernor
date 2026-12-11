import json
from pathlib import Path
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
