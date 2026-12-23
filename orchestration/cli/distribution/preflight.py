"""Local Python checks shared by the installer and xg-go check."""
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


def runtime_version():
    return sys.implementation.name == "cpython" and (3, 11) <= sys.version_info[:2] <= (3, 14)


RUNTIME = {
    "hashlib": ("verifying files", check_hashlib),
    "sqlite3": ("search memory", check_sqlite),
    "uuid": ("run identifiers", lambda m: m.uuid4()),
}


def installation_errors():
    if not runtime_version():
        yield "Use CPython 3.11–3.14 matching the bundle."
        return

    checks = {
        "fcntl": ("locking the installation", lambda m: m.flock),
        "venv": ("creating the runtime", lambda m: m.EnvBuilder(with_pip=True)),
        "ensurepip": ("bootstrapping pip", check_ensurepip),
        "zlib": ("unpacking the bundle and wheels", lambda m: m.decompress(m.compress(b"xg"))),
        **RUNTIME,
    }
    modules = ("gzip tarfile zipfile argparse json os pathlib re runpy secrets shlex shutil "
               "signal subprocess tempfile tomllib").split()
    yield from module_errors(checks, modules, "installation and setup")

    yield from launcher_errors()


def module_errors(checks, modules, purpose_default):
    from importlib import import_module
    missing = set()
    for name in [*checks, *modules]:
        purpose, probe = checks.get(name, (purpose_default, None))
        try:
            module = import_module(name)
            if probe:
                probe(module)
        except (Exception, SystemExit) as error:
            cause = error.name if isinstance(error, ImportError) and error.name else name
            if cause in missing:
                continue
            missing.add(cause)
            hint = "Use a complete Python build with this module."
            if cause in ("venv", "ensurepip"):
                hint = "Install the matching venv and pip bootstrap packages (Debian/Ubuntu: python3-venv)."
            if name.startswith("xgovernor") or name == "jsonschema":
                hint = "Reinstall the matching xg-go bundle."
            detail = f" ({cause})" if cause != name else ""
            yield f"{name}{detail} is unavailable for {purpose}. {hint}"


def launcher_errors():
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


def worktree_platform(ctypes):
    import os
    if sys.platform == "darwin":
        lib = ctypes.CDLL("/usr/lib/libproc.dylib")
        lib.proc_pidinfo, lib.proc_listallpids, lib.proc_signal_with_audittoken
    else:
        ctypes.CDLL(None).prctl
        os.waitstatus_to_exitcode, os.waitid, os.WNOWAIT
        os.stat("/proc/self/fd")


def algorithm_errors(names):
    from importlib import import_module
    from xgovernor_algorithm_common.catalog import ALGORITHMS, check_runtime
    for name in names:
        try:
            plugin = import_module(ALGORITHMS[name]["module"])
            check_runtime(name, **plugin.runtime())
            plugin.normalize_parameters([])
            if not callable(plugin.main):
                raise ValueError("missing entry point")
        except (Exception, SystemExit) as error:
            yield f"{name}: check installed package, validator and templates ({error})"


def runtime_errors(worktree, algorithms=()):
    import os
    import shutil
    bash = ["bash", "--noprofile", "--norc", "-n", "-c", ":"]
    if worktree:
        tools = ["/bin/bash", "rm"]
        if sys.platform == "darwin":
            tools.append("/bin/launchctl")
        for tool in tools:
            if not shutil.which(tool):
                yield f"Install {tool} for worktree tasks."
        bash = ["env", "-u", "BASH_ENV", *bash]
        modules = "array fcntl json signal base64 tarfile selectors socket select uuid".split()
        if sys.platform == "linux":
            modules.append("termios")
        checks = {
            "ctypes": ("worktree process supervision", worktree_platform),
            "os": ("workspace diff", lambda m: m.fwalk),
            "hashlib": ("workspace diff", lambda m: m.sha256()),
        }
        yield from module_errors(checks, modules, "worktree")
    else:
        if not runtime_version():
            yield "Use the CPython 3.11–3.14 interpreter from the installed bundle."
        checks = {
            **RUNTIME,
            "jsonschema": ("schema validation", None),
            "xgovernor_algorithm_common.catalog": ("algorithm catalog", None),
            "xgovernor_tasks.common.mode": ("task discovery", lambda m: m.MODES.get("generic")),
        }
        yield from module_errors(checks, [], "algorithm runtime")
        try:
            yield from algorithm_errors(algorithms)
        except Exception as error:
            yield f"Cannot load algorithm catalog: {error}"
        try:
            import xgovernor_viewer.server
        except Exception:
            print("Warning: reinstall xg-go to restore the replay viewer.")
    try:
        import subprocess
    except ImportError:
        yield "Restore Python subprocess support for verification."
        return
    try:
        subprocess.run(bash, env={"PATH": os.environ.get("PATH", "")}, capture_output=True, check=True)
    except (OSError, subprocess.CalledProcessError):
        yield f"Install {'env with -u and ' if worktree else ''}Bash for task verification."


if __name__ == "__main__":
    if sys.argv[0] == "-c" and sys.argv[1:2] in (["runtime"], ["worktree"]):
        errors = list(runtime_errors(sys.argv[1] == "worktree", sys.argv[2:]))
        print(f"{sys.argv[1]} Python: {sys.executable}")
        for error in errors:
            print(error)
        sys.exit(bool(errors))
    errors = list(installation_errors())
    if errors:
        print(f"Cannot install xg-go with {sys.executable}:", file=sys.stderr)
        for error in errors:
            print(f"  {error}", file=sys.stderr)
        sys.exit(1)
