#!/usr/bin/env python3
"""Install this native xg-go bundle into a new directory owned by the current user."""
import argparse
import json
import os
from pathlib import Path
import secrets
import shlex
import shutil
import subprocess
import sys


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--prefix', type=Path, default=Path.home() / '.local/share/xg-go')
    parser.add_argument('--config', type=Path, default=Path.home() / '.config/xg-go/config.json')
    args = parser.parse_args()
    if sys.version_info < (3, 11):
        parser.error('Python 3.11+ with venv is required')
    source = Path(__file__).resolve().parent
    prefix = args.prefix.expanduser().absolute()
    config_path = args.config.expanduser().absolute()
    credentials = config_path.parent / 'credentials'
    manifest = json.loads((source / 'distribution.json').read_text())
    if manifest['python'] != list(sys.version_info[:2]):
        parser.error('bundle requires the same Python major/minor version used to build its wheels')
    if manifest['machine'] != os.uname().machine:
        parser.error('bundle architecture does not match this host')
    if any(path.exists() or path.is_symlink() for path in (prefix, config_path, credentials)):
        parser.error('prefix, configuration and credentials directory must be new paths; '
                     'existing files are preserved')
    credentials_created = False
    config_created = False
    prefix_created = False
    try:
        prefix.mkdir(parents=True, mode=0o700)
        prefix_created = True
        for name in ['bin', 'wheelhouse', 'plugins', 'skills', 'examples', 'share']:
            shutil.copytree(source / name, prefix / name)
        shutil.copy2(source / 'distribution.json', prefix / 'distribution.json')
        subprocess.run([sys.executable, '-m', 'venv', str(prefix / 'python')], check=True)
        python = prefix / 'python/bin/python3'
        subprocess.run([str(python), '-m', 'pip', 'install', '--no-index', '--find-links', str(prefix / 'wheelhouse'),
                        'xgovernor-mcts==0.1.1', 'xgovernor-tasks==0.1.1', 'xgovernor-opencode-host==0.1.1',
                        'xgovernor-viewer==0.1.0'], check=True)
        algorithm = prefix / 'algorithms/mcts'
        algorithm.mkdir(parents=True)
        (algorithm / '__main__.py').write_text('from xgovernor_mcts.bridge.managed import main\nmain()\n')
        launcher = prefix / 'bin/xg-go'
        launcher.rename(prefix / 'bin/xg-go-native')
        launcher.write_text('#!/bin/sh\nexport PATH=' + shlex.quote(str(prefix / 'python/bin')) + ':"$PATH"\nexec ' +
                            shlex.quote(str(prefix / 'bin/xg-go-native')) + ' "$@"\n')
        launcher.chmod(0o755)
        (prefix / 'runs').mkdir(mode=0o700)
        configuration = json.loads((prefix / 'examples/config.json').read_text())
        configuration.update(runs_dir=str(prefix / 'runs'), algorithms_dir=str(prefix / 'algorithms'),
                             python_executable=str(python), package_directory=str(prefix))
        opencode = shutil.which('opencode')
        if opencode:
            for backend in configuration['backends']:
                if 'e2b' in backend:
                    backend['e2b']['opencode_executable'] = str(Path(opencode).absolute())
        config_path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        credentials.mkdir(mode=0o700)
        credentials_created = True
        approval_key = credentials / 'workspace-approval.key'
        with open(approval_key, 'xb', opener=lambda path, flags: os.open(path, flags, 0o600)) as stream:
            stream.write(secrets.token_bytes(32))
        configuration['workspace_approval_key_ref'] = f'file:{approval_key}'
        credential_settings = [
            *configuration['models'].values(),
            *(backend['e2b'] for backend in configuration['backends'] if 'e2b' in backend),
        ]
        credential_files = []
        for settings in credential_settings:
            filename = Path(settings['credential_ref'].removeprefix('file:')).name
            path = credentials / filename
            os.close(os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600))
            settings['credential_ref'] = f'file:{path}'
            credential_files.append(path)
        with open(config_path, 'x', opener=lambda path, flags: os.open(path, flags, 0o600)) as stream:
            config_created = True
            stream.write(json.dumps(configuration, indent=2) + '\n')
    except BaseException:
        if config_created:
            config_path.unlink()
        if credentials_created:
            shutil.rmtree(credentials)
        if prefix_created:
            shutil.rmtree(prefix)
        raise
    print('Installed xg-go into ' + str(prefix))
    print('Add to your shell: export PATH=' + shlex.quote(str(prefix / 'bin')) + ':"$PATH"')
    print('Configuration: ' + str(config_path))
    if not opencode:
        print('OpenCode was not found on PATH. Install it, then update the E2B executable path:')
        config_arg = shlex.quote(str(config_path))
        update = (
            'import json, sys; from pathlib import Path; '
            'p = Path(sys.argv[1]); config = json.loads(p.read_text()); '
            'config["backends"][0]["e2b"]["opencode_executable"] = str(Path(sys.argv[2]).absolute()); '
            'p.write_text(json.dumps(config, indent=2) + chr(10))'
        )
        print(
            '  opencode="$(command -v opencode)" && python3 -c '
            + shlex.quote(update) + ' ' + config_arg + ' "$opencode"'
        )
    print('Fill the credential files you use with one API key per file (reviewer.key is optional):')
    for path in credential_files:
        print('  ' + str(path))


if __name__ == '__main__':
    main()
