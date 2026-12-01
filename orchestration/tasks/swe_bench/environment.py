"""Dependencies for an offline SWE-bench testbed root."""

from pathlib import Path


def testbed_dependencies_command() -> str:
    """Install pytest at template build time using the testbed interpreter."""
    return (Path(__file__).parent / "env" / "ensure-pytest.sh").read_text(encoding="utf-8")
