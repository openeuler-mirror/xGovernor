"""Tests for credential files created by the native installer."""
import contextlib
import io
import json
import os
from pathlib import Path
import stat
import sys
import tempfile
import unittest
from unittest.mock import patch

import install


class InstallTest(unittest.TestCase):
    def test_installs_private_random_approval_key_and_config_reference(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            bundle = root / 'bundle'
            bundle.mkdir()
            for name in ('bin', 'wheelhouse', 'plugins', 'skills', 'examples'):
                (bundle / name).mkdir()
            bootstrap = bundle / 'share/xgovernor/docker-bootstrap'
            bootstrap.mkdir(parents=True)
            (bootstrap / 'bootstrap.py').write_text('# distribution initializer')
            (bootstrap / 'helper.py').write_text('# distribution helper')
            (bundle / 'bin/xg-go').touch()
            (bundle / 'distribution.json').write_text(json.dumps({
                'python': list(sys.version_info[:2]), 'machine': os.uname().machine,
            }))
            (bundle / 'examples/config.json').write_text(json.dumps({
                'models': {'solver': {'credential_ref': 'file:solver.key'}}, 'backends': [],
            }))

            keys = []
            for index in range(2):
                prefix = root / f'install{index}'
                config = root / f'config{index}' / 'config.json'
                with (
                    patch.object(install, '__file__', str(bundle / 'install.py')),
                    patch.object(sys, 'argv', ['install.py', '--prefix', str(prefix), '--config', str(config)]),
                    patch.object(install.subprocess, 'run'),
                    patch.object(install.shutil, 'which', return_value='/usr/bin/opencode'),
                    contextlib.redirect_stdout(io.StringIO()),
                ):
                    install.main()
                installed = prefix / 'share/xgovernor/docker-bootstrap'
                for helper in bootstrap.iterdir():
                    self.assertEqual((installed / helper.name).read_bytes(), helper.read_bytes())
                settings = json.loads(config.read_text())
                key = Path(settings['workspace_approval_key_ref'].removeprefix('file:'))
                self.assertEqual(key.parent, config.parent / 'credentials')
                self.assertEqual(stat.S_IMODE(key.parent.stat().st_mode), 0o700)
                self.assertEqual(stat.S_IMODE(key.stat().st_mode), 0o600)
                self.assertEqual(key.stat().st_uid, os.geteuid())
                keys.append(key.read_bytes())
                self.assertEqual((key.parent / 'solver.key').read_bytes(), b'')
            self.assertTrue(all(len(key) == 32 for key in keys))
            self.assertNotEqual(*keys)


if __name__ == '__main__':
    unittest.main()
