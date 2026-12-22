"""Validate events using the installed MCTS schema."""
from functools import cache
from pathlib import Path

from xgovernor_algorithm_common.bridge import managed


@cache
def load_validator():
    return managed.load_validator(Path(__file__).resolve().parents[1] / "resources/events-v1.schema.json")
