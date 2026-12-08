"""Task-owned exclusions for file and patch delivery."""

import re
import sys
from pathlib import PurePosixPath

from .workspace_paths import ORACLE_DIRECTORY, exclude_workspace_path

_QUOTED = r'(?:[^"\\\n]|\\.)+'
_GIT_PATH = rf'(?:"{_QUOTED}"|[ab]/[^ \n]+)'
_UNIFIED = r"--- [^\n]+\n\+\+\+ [^\n]+\n(?=@@ )"

# Consume the unified header together with its Git header, when present.
# A mode line alone also represents an empty file addition or deletion.
_SECTION = re.compile(
    rf"^diff --git (?:a/(?P<plain_git_path>[^\n]+) b/(?P=plain_git_path)|{_GIT_PATH} (?P<git_path>{_GIT_PATH}))\n"
    r"(?:(?P<mode>new|deleted) file mode [0-7]+\n"
    r"|(?P<mode_change>old mode [0-7]+\nnew mode [0-7]+\n))?"
    r"(?:index [^\n]+\n(?:"
    r"(?P<git_binary>GIT binary patch\n(?=(?:literal|delta) [0-9]+\n))"
    r"|(?P<git_summary>Binary files [^\n]+ differ\n))?)?"
    rf"(?P<hunks>{_UNIFIED})?"
    r"|^--- (?P<old>[^\n]+)\n\+\+\+ (?P<new>[^\n]+)\n(?=@@ )"
    r"|^Binary files (?:/dev/null and (?P<binary_add>[^\n]+)"
    r"|a/(?P<binary_change>[^\n]+) and b/(?P=binary_change)"
    rf'|"a/(?P<quoted_binary>{_QUOTED})" and "b/(?P=quoted_binary)"'
    r"|(?P<binary_delete>[^\n]+) and /dev/null) differ\n",
    re.MULTILINE,
)
_GIT_ESCAPE = re.compile(rb'\\([0-7]{3}|["\\])')


def excluded_oracle(spec) -> str | None:
    if getattr(spec, "exclude_oracle_from_patch", False):
        if getattr(spec, "id", None) in {"generic", "opencode-generic"}:
            return f"{ORACLE_DIRECTORY}/"
        return spec.oracle_rel_path
    return None


def _relative_path(path: str) -> PurePosixPath:
    if path.startswith('"') and path.endswith('"'):
        def unescape(match: re.Match[bytes]) -> bytes:
            value = match[1]
            return bytes([int(value, 8)]) if len(value) == 3 else value

        path = _GIT_ESCAPE.sub(unescape, path[1:-1].encode("utf-8")).decode("utf-8")
    if not path.startswith(("a/", "b/")):
        raise ValueError("backend workspace diff has an invalid file path")
    return PurePosixPath(path[2:])


def _section_file(section: re.Match[str]) -> tuple[PurePosixPath, bool, bool]:
    if git_path := section["git_path"] or section["plain_git_path"]:
        binary = section["git_summary"] is not None
        if not binary and not any(section[group] for group in ("mode", "mode_change", "hunks", "git_binary")):
            raise ValueError("backend workspace diff is missing a file header")
        path = PurePosixPath(git_path) if section["plain_git_path"] else _relative_path(git_path)
        return path, section["mode"] == "new", binary
    if section["old"]:
        added = section["old"] == "/dev/null"
        return _relative_path(section["new"] if added else section["old"]), added, False
    path = section["binary_add"] or section["binary_delete"]
    if section["binary_change"]:
        path = f'a/{section["binary_change"]}'
    elif section["quoted_binary"]:
        path = f'"a/{section["quoted_binary"]}"'
    return _relative_path(path), section["binary_add"] is not None, True


def filter_workspace_patch(
    patch: str, *, oracle: str | None = None, reject_binary: bool = False,
    skip_new_in_cache: bool = True,
) -> str:
    """Filter file sections. An oracle path ending in '/' reserves a directory."""
    if not patch:
        return ""
    sections = list(_SECTION.finditer(patch))
    if not sections or sections[0].start() != 0:
        raise ValueError("backend workspace diff is not a unified patch")
    ends = [section.start() for section in sections[1:]] + [len(patch)]
    oracle_path = PurePosixPath(oracle) if oracle else None
    oracle_is_directory = bool(oracle and oracle.endswith("/"))
    product_only = oracle == f"{ORACLE_DIRECTORY}/"
    product = []
    for section, end in zip(sections, ends):
        path, added, binary = _section_file(section)
        if not product_only and (
            path == oracle_path or (oracle_is_directory and oracle_path in path.parents)
        ):
            continue
        skip_cache = product_only or (skip_new_in_cache and added)
        if exclude_workspace_path(
            path, include_vcs=not skip_cache, exclude_caches=skip_cache, exclude_private=product_only,
        ):
            continue
        content = patch[section.start():end]
        if reject_binary and (binary or re.search(r"^Binary files .* differ$", content, re.MULTILINE)):
            raise RuntimeError(f"cannot export binary product changes for {path}: Git binary patch unavailable")
        product.append(content)
    return "".join(product)


def task_patch(spec, patch: str) -> str:
    return filter_workspace_patch(
        patch, oracle=excluded_oracle(spec),
        reject_binary=getattr(spec, "require_git_binary_patch", False),
    )


def main() -> None:
    """Filter the backend patch from stdin for the run manager."""
    from .mode import MODES

    mode = sys.argv[1] if len(sys.argv) > 1 else ""
    mode = {"swe_bench": "sweverified", "swe-bench": "sweverified", "deep_swe": "deepswe"}.get(mode, mode)
    spec = MODES.all().get(mode) if mode else None
    patch = sys.stdin.buffer.read().decode("utf-8")
    sys.stdout.buffer.write(task_patch(spec, patch).encode("utf-8"))


if __name__ == "__main__":
    main()
