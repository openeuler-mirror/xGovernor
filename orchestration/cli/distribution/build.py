#!/usr/bin/env python3
"""Build both xGovernor installation tarballs from a Git commit."""
import argparse
from contextlib import contextmanager
import gzip
import hashlib
import json
import os
from pathlib import Path
import shlex
import shutil
import subprocess
import sys
import tarfile
import tempfile
import time
import tomllib

DISTRIBUTION = Path('orchestration/cli/distribution')
BOOTSTRAP = Path('platform/sandbox/src/docker/image')
PI_EXTENSION = Path('platform/agents/pi/extension')
TARGETS = {
    'aarch64-unknown-linux-gnu': ('aarch64', 'arm64'),
    'x86_64-unknown-linux-gnu': ('x86_64', 'x64'),
}


def contained(destination, name):
    root = os.path.realpath(destination)
    return os.path.commonpath([root, os.path.realpath(os.path.join(root, name))]) == root


def legacy_data_filter(member, destination):
    # CPython before 3.11.4 (for example Debian 12) lacks tarfile.data_filter;
    # apply its containment and file-type rules to the exported snapshot.
    link = os.path.join(os.path.dirname(member.name), member.linkname) if member.issym() else member.linkname
    if (os.path.isabs(member.name) or not contained(destination, member.name)
            or (member.issym() or member.islnk()) and (os.path.isabs(member.linkname) or not contained(destination, link))
            or not (member.isreg() or member.isdir() or member.issym() or member.islnk())):
        raise tarfile.TarError(f'Unsafe archive member: {member.name}')
    member.uid = member.gid = 0
    member.uname = member.gname = ''
    member.mode &= 0o755
    member.mtime = time.time()
    return member


@contextmanager
def snapshot(root, commit, source):
    def extract_member(member, destination):
        clean = tarfile.data_filter(member, destination)
        if clean is not None:
            # A reused Cargo target must see this checkout as fresh even for older commits.
            clean.mtime = None
        return clean

    source.mkdir()
    try:
        with subprocess.Popen(['git', 'archive', commit], cwd=root, stdout=subprocess.PIPE) as git:
            with tarfile.open(fileobj=git.stdout, mode='r|') as archive:
                if hasattr(tarfile, 'data_filter'):
                    archive.extractall(source, filter=extract_member)
                else:
                    for member in archive:
                        archive.extract(legacy_data_filter(member, str(source)), source)
            if git.wait():
                raise RuntimeError('git archive failed')
        for name in ('build.py', 'install.py'):
            if (source / DISTRIBUTION / name).read_bytes() != (root / DISTRIBUTION / name).read_bytes():
                raise ValueError(f'Run the distribution scripts from the selected commit: {name}')
        yield
    finally:
        shutil.rmtree(source)


def cargo_build(source, profile, env, target):
    cargo = ['cargo', 'build', '--locked', '--message-format=json-render-diagnostics', '--profile', profile,
             '-p', 'orchestration-cli', '-p', 'xg-opencode-acp', '-p', 'session-server', '-p', 'platform-agent-pi',
             '--bin', 'xg-go', '--bin', 'xg-opencode-acp', '--bin', 'xg-server', '--bin', 'pi-worker']
    flags = env.get('CARGO_ENCODED_RUSTFLAGS')
    if flags is None:
        flags = '\x1f'.join(shlex.split(env.pop('RUSTFLAGS', '')))
    env['CARGO_ENCODED_RUSTFLAGS'] = '\x1f'.join(filter(None, [
        flags, f'--remap-path-prefix={source}=/xgovernor',
        f'--remap-path-prefix={env["CARGO_TARGET_DIR"]}=/xgovernor-target',
    ]))
    target_dir = Path(env['CARGO_TARGET_DIR'])
    if target:
        cargo.extend(('--target', target))
        target_dir /= target
    output = subprocess.check_output(cargo, cwd=source, env=env, text=True)
    cli = 'path+' + (source / 'orchestration/cli').as_uri()
    completion = next(Path(event['out_dir']) / 'xg-go.bash'
                      for event in map(json.loads, output.splitlines())
                      if event['reason'] == 'build-script-executed' and event['package_id'].split('#')[0] == cli)
    return target_dir / ('debug' if profile == 'dev' else 'release'), completion


def python_wheels(source, wheelhouse, work, env, wheel_platform):
    distribution = source / DISTRIBUTION
    wheelhouse.mkdir()
    build_wheels = work / 'build-wheels'
    pip = [sys.executable, '-m', 'pip', '--disable-pip-version-check']
    for lock, destination in [('python-build.lock', build_wheels), ('python-runtime.lock', wheelhouse)]:
        platform = ['--platform', wheel_platform] if wheel_platform and lock == 'python-runtime.lock' else []
        subprocess.run([*pip, 'download', '--only-binary=:all:', '--no-deps', '--require-hashes',
                        *platform, '-r', str(distribution / lock), '--dest', str(destination)], check=True, env=env)
    venv = work / 'build-python'
    subprocess.run([sys.executable, '-m', 'venv', str(venv)], check=True, env=env)
    pip = [str(venv / 'bin/python'), '-m', 'pip', '--disable-pip-version-check']
    subprocess.run([*pip, 'install', '--no-index', '--no-deps', *map(str, sorted(build_wheels.glob('*.whl')))],
                   check=True, env=env)
    packages = ('sdk', 'tasks', 'algorithms/mcts', 'legacy/opencode-host', 'viewer')
    subprocess.run([*pip, 'wheel', '--no-index', '--no-deps', '--no-build-isolation',
                    '--wheel-dir', str(wheelhouse), *[str(source / 'orchestration' / p) for p in packages]],
                   check=True, env=env)


def render_launcher(distribution, version):
    template = (distribution / 'install.sh').read_text(encoding='utf-8')
    probe = (distribution / 'preflight.py').read_text(encoding='utf-8')
    return template.replace('@XG_VERSION@', version).replace('@XG_PREFLIGHT@', shlex.quote(probe))


def stage_package(package, source, target, work, env, wheel_platform, completion):
    package.mkdir()
    shutil.copy2(source / DISTRIBUTION / 'install.py', package)
    bin_dir = package / 'bin'
    bin_dir.mkdir()
    shutil.copy2(target / package.name, bin_dir)
    bootstrap = package / 'share/xgovernor/docker-bootstrap'
    bootstrap.mkdir(parents=True)
    for name in ('bootstrap.py', 'helper.py', 'command_tree.py'):
        shutil.copy2(source / BOOTSTRAP / name, bootstrap)
    if package.name == 'xg-server':
        shutil.copy2(target / 'pi-worker', bin_dir)
        extension = package / 'share/xgovernor/pi-extension'
        shutil.copytree(source / PI_EXTENSION, extension)
        subprocess.run(['npm', 'ci', '--omit=dev', '--ignore-scripts', '--no-audit', '--no-fund'],
                       cwd=extension, env=env, check=True)
        shutil.copy2(source / DISTRIBUTION / 'xg-server.service', package / 'share')
        shutil.copy2(source / DISTRIBUTION / 'server.env.example', package / 'share')
    else:
        shutil.copy2(target / "xg-opencode-acp", bin_dir)
        bash_completion = package / 'share/bash-completion/xg-go'
        bash_completion.parent.mkdir()
        shutil.copy2(completion, bash_completion)
        shutil.copytree(source / 'orchestration/cli/examples', package / 'examples')
        for directory in ['plugins/opencode', 'plugins/xiaoo', 'plugins/dsh', 'skills/xg-go']:
            shutil.copytree(source / 'orchestration' / directory, package / directory)
        replay = Path('viewer/static/replay.js')
        (package / replay).parent.mkdir(parents=True)
        shutil.copy2(source / 'orchestration' / replay, package / replay)
        for name in ('install_support.py', 'remote.py'):
            shutil.copy2(source / 'orchestration/plugins' / name, package / 'plugins')
        for name in ('setup.py', 'preflight.py'):
            shutil.copy2(source / DISTRIBUTION / name, package / 'plugins')
        python_wheels(source, package / 'wheelhouse', work, env, wheel_platform)


def package_inventory(source, package):
    code = (
        "import json, runpy, sys; from pathlib import Path\n"
        "inventory = runpy.run_path(sys.argv[1])['inventory']\n"
        "print(json.dumps(inventory(Path(sys.argv[2]))))"
    )
    installer = source / DISTRIBUTION / 'install.py'
    return json.loads(subprocess.check_output([sys.executable, '-I', '-c', code, str(installer), str(package)]))


def archive_package(package, path):
    def normalize(member):
        member.uid = member.gid = member.mtime = 0
        member.uname = member.gname = ''
        member.mode = 0o755 if member.isdir() or member.mode & 0o111 else 0o644
        return member

    with path.open('xb') as stream, gzip.GzipFile(fileobj=stream, filename='', mtime=0) as compressed:
        with tarfile.open(fileobj=compressed, mode='w') as archive:
            archive.add(package, arcname=package.name, filter=normalize)
    with path.open('rb') as stream:
        digest = hashlib.file_digest(stream, 'sha256').hexdigest()
    path.with_name(path.name + '.sha256').write_text(f'{digest}  {path.name}\n', encoding='utf-8')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--commit', default='HEAD', help='Git commit to archive (default: HEAD)')
    parser.add_argument('--output-dir', type=Path, required=True)
    parser.add_argument('--source-dir', type=Path, help='unused path for the temporary Git snapshot')
    parser.add_argument('--target', choices=TARGETS, help='Rust target with a configured toolchain and linker')
    parser.add_argument('--profile', choices=['dev', 'release'], default='release')
    args = parser.parse_args()
    host_machine = os.uname().machine
    supported = {'linux': ('aarch64', 'x86_64'), 'darwin': ('arm64', 'x86_64')}
    if host_machine not in supported.get(sys.platform, ()):
        parser.error('build on Linux or macOS with a supported 64-bit CPU')
    if args.target and sys.platform != 'linux':
        parser.error('--target is for Linux cross-builds; build natively on macOS')
    if not (3, 11) <= sys.version_info[:2] <= (3, 14) or sys.implementation.name != 'cpython':
        parser.error('CPython 3.11–3.14 is required by the wheel lock')
    root = Path(__file__).resolve().parents[3]

    def git(*arguments):
        return subprocess.check_output(['git', *arguments], cwd=root, text=True).strip()

    commit = git('rev-parse', '--verify', '--end-of-options', f'{args.commit}^{{commit}}')
    output = args.output_dir.resolve()
    output.mkdir(parents=True, exist_ok=True)
    machine, npm_cpu = TARGETS[args.target] if args.target else (host_machine, None)
    wheel_platform = f'manylinux2014_{machine}' if machine != host_machine else None
    metadata = {'commit': commit, 'platform': sys.platform, 'machine': machine, 'python': list(sys.version_info[:2])}
    with tempfile.TemporaryDirectory(prefix='.xgovernor-build-', dir=output) as temporary:
        work = Path(temporary)
        source = args.source_dir.resolve() if args.source_dir else work / 'source'
        with snapshot(root, commit, source):
            workspace = tomllib.loads((source / 'Cargo.toml').read_text(encoding='utf-8'))
            version = workspace['workspace']['package']['version']
            names = ('xg-go', 'xg-server')
            archives = [work / f'{name}-{version}-{sys.platform}-{metadata["machine"]}.tar.gz' for name in names]
            launcher = work / 'install.sh'
            outputs = [p for archive in archives for p in (archive, archive.with_name(archive.name + '.sha256'))]
            outputs.append(launcher)
            if any(os.path.lexists(output / p.name) for p in outputs):
                parser.error('output release file already exists')
            env = dict(os.environ, SOURCE_DATE_EPOCH=git('show', '-s', '--format=%ct', commit),
                       CARGO_INCREMENTAL='0', PYTHONHASHSEED='0',
                       CARGO_TARGET_DIR=str(Path(os.environ.get('CARGO_TARGET_DIR', work / 'target')).resolve()))
            launcher.write_text(render_launcher(source / DISTRIBUTION, version), encoding='utf-8')
            launcher.chmod(0o755)
            if wheel_platform:
                env.update(npm_config_cpu=npm_cpu, npm_config_os='linux')
            target, completion = cargo_build(source, args.profile, env, args.target)
            for name, archive in zip(names, archives):
                package = work / name
                stage_package(package, source, target, work, env, wheel_platform, completion)
                distribution = dict(metadata, name=name, version=version, files=package_inventory(source, package))
                (package / 'distribution.json').write_text(
                    json.dumps(distribution, sort_keys=True, indent=2) + '\n', encoding='utf-8')
                archive_package(package, archive)

        published = []
        try:
            for path in outputs:
                destination = output / path.name
                os.link(path, destination)
                published.append(destination)
        except OSError:
            for destination in published:
                destination.unlink()
            raise
        for destination in published:
            print(destination)


if __name__ == '__main__':
    main()
