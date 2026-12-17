"""Read-only checks for the Python used to install xg-go."""
import sys


def check_sqlite(module):
    database = module.connect(":memory:")
    try:
        database.execute("SELECT 1").fetchone()
    finally:
        database.close()


def check_hashlib(module):
    import io
    module.sha256(b"").digest()
    module.file_digest(io.BytesIO(), "sha256").digest()


def check_ensurepip(module):
    # Some Python builds report a version even when the wheels are missing.
    from contextlib import suppress
    from importlib.resources import files
    from pathlib import Path
    if not module.version():
        raise ValueError("missing pip version")
    if hasattr(module, "_get_packages"):
        packages = module._get_packages()
        if "pip" not in packages:
            raise ValueError("missing pip wheel")
        for package in packages.values():
            wheel = (Path(package.wheel_path) if package.wheel_path else
                     files(module) / "_bundled" / package.wheel_name)
            with wheel.open("rb"):
                pass
        return

    def wheel_directories():
        for attribute in ("_WHEEL_PKG_DIR", "_WHEEL_DIR"):
            if directory := getattr(module, attribute, None):
                yield Path(directory)
        yield files(module) / "_bundled"

    for directory in wheel_directories():
        with suppress(OSError):
            for wheel in directory.iterdir():
                if not (wheel.name.startswith("pip-") and wheel.name.endswith(".whl")):
                    continue
                with suppress(OSError):
                    if wheel.is_file():
                        with wheel.open("rb"):
                            return
    raise ValueError("missing readable pip wheel")


def installation_errors():
    if sys.implementation.name != "cpython" or not (3, 11) <= sys.version_info[:2] <= (3, 14):
        yield "Use CPython 3.11–3.14 matching the bundle."
        return

    checks = {
        "fcntl": ("locking the installation", lambda m: m.flock),
        "venv": ("creating the runtime", lambda m: m.EnvBuilder(with_pip=True)),
        "ensurepip": ("bootstrapping pip", check_ensurepip),
        "zlib": ("unpacking the bundle and wheels", lambda m: m.decompress(m.compress(b"xg"))),
        "hashlib": ("verifying files", check_hashlib),
        "sqlite3": ("MCTS search memory", check_sqlite),
        "uuid": ("MCTS identifiers", lambda m: m.uuid4()),
    }
    missing = set()
    modules = ("gzip tarfile zipfile argparse json os pathlib re runpy secrets shlex shutil "
               "signal subprocess tempfile tomllib").split()
    for name in [*checks, *modules]:
        purpose, probe = checks.get(name, ("installation and setup", None))
        try:
            module = __import__(name)
            if probe:
                probe(module)
        except Exception as error:
            cause = error.name if isinstance(error, ImportError) and error.name else name
            if cause in missing:
                continue
            missing.add(cause)
            hint = "Use a complete Python build with this module."
            if cause in ("venv", "ensurepip"):
                hint = "Install the matching venv and pip bootstrap packages (Debian/Ubuntu: python3-venv)."
            detail = f" ({cause})" if cause != name else ""
            yield f"{name}{detail} is unavailable for {purpose}. {hint}"

    import os
    if not os.access("/bin/sh", os.X_OK):
        yield "Restore /bin/sh to run the xg-go launcher."
    try:
        import subprocess
    except ImportError:
        return  # Already reported by the module checks.
    try:
        result = subprocess.run(["readlink", "-f", "--", "/bin/sh"], capture_output=True)
        if result.returncode == 0 and result.stdout.strip() == os.fsencode(os.path.realpath("/bin/sh")):
            return
    except OSError:
        pass
    yield "The xg-go launcher needs readlink -f --. Install compatible coreutils on PATH."


if __name__ == "__main__":
    errors = list(installation_errors())
    if errors:
        print(f"Cannot install xg-go with {sys.executable}:", file=sys.stderr)
        for error in errors:
            print(f"  {error}", file=sys.stderr)
        sys.exit(1)
