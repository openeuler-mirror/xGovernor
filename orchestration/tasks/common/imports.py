"""Report missing runtime dependencies only while loading bundled modules."""
from contextlib import contextmanager
import sys


@contextmanager
def dependency_imports(report=None):
    try:
        yield
    except ImportError as error:
        name = error.name or ""
        if name not in sys.stdlib_module_names and name not in {
            "jsonschema", "jsonschema_specifications", "referencing", "rpds", "attrs", "attr", "typing_extensions",
        }:
            raise
        native_load = name not in sys.modules and (error.path or "").endswith(".so")
        if not isinstance(error, ModuleNotFoundError) and not native_load:
            raise
        module = {"_sqlite3": "sqlite3 (_sqlite3)", "_ctypes": "ctypes (_ctypes)"}.get(name, name)
        detail = f"Cannot load {module} using {sys.executable}. Run xg-go check."
        if report:
            report(detail)
        raise SystemExit(detail) from error
