"""Discover task plugins and register their task implementations."""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable
import pkgutil

# --- 类型别名（避免循环 import） -------------------------------------------------
# task: 任意“任务对象”，只需满足 adapter 接口（issue_text/init_solver/.../materialize_script）。
Task = Any
# scorer: (sess_or_ckpt, task, host) -> (score, evidence_text)
Scorer = Callable[..., tuple[float, str]]
# materializer: (task) -> str  —— 生成沙箱内物化脚本（或执行物化的可调用对象）
Materializer = Callable[..., Any]
# loader: (spec, **kwargs) -> task
Loader = Callable[..., Task]
# artifact reader: (candidate_id, task) -> (path, text) —— selector 读候选产物
ArtifactReader = Callable[..., tuple[str, str]]
# artifact files reader: (candidate_id, task) -> dict[path, content] —— 最终写回产物文件
ArtifactFilesReader = Callable[..., dict[str, str]]
# Official adapters return a verdict (or None) and the exported artifact path.
OfficialEval = Callable[..., tuple[bool | None, Path]]

RES = Path(__file__).resolve().parents[1]


# --- 注册表 ----------------------------------------------------------------------
LOADERS: dict[str, Loader] = {}
SCORERS: dict[str, Scorer] = {}
MATERIALIZERS: dict[str, Materializer] = {}
ARTIFACT_READERS: dict[str, ArtifactReader] = {}
ARTIFACT_FILES_READERS: dict[str, ArtifactFilesReader] = {}
OFFICIALS: dict[str, OfficialEval] = {}


def register(registry: dict, name: str | None = None) -> Callable:
    """装饰器：把一个实现注册进对应注册表（默认用函数名）。"""

    def deco(fn):
        registry[name or fn.__name__] = fn
        return fn

    return deco


@dataclass(frozen=True)
class ModeSpec:
    """Registration of a task loader and its execution adapters."""

    id: str
    name: str
    # 已注册的 loader 名（构造任务对象）。
    load_task: str
    # 已注册的 scorer / materializer / artifact reader / official 名。
    scorer: str = "pytest"
    materialize: str = "swe-instance"
    artifact_reader: str = "git_diff"
    artifact_files_reader: str = ""
    official_eval: str | None = None
    # 沙箱内 oracle 文件（相对 repo 根）；host 侧暂存文件名。
    oracle_rel_path: str = "testcases.py"
    oracle_host_name: str = "testcases.py"
    exclude_oracle_from_patch: bool = False
    # 产物文件（相对 repo 根）；"" 表示产物是整个 repo 的 git diff（SWE 风格）。
    artifact_rel_path: str = ""
    # 模式级环境变量（如 E2B_TEMPLATE_NAME），主程序启动时设置。
    env: dict[str, str] = field(default_factory=dict)
    # 根状态与分支由 e2b、docker 或 OpenCode 宿主提供。
    runtime_backend: str = "e2b"
    configure_cli: Callable[[Any], None] | None = None
    opencode_adapter: Callable[..., Any] | None = None

    def loader(self) -> Loader:
        return LOADERS[self.load_task]

    def scorer_fn(self) -> Scorer:
        return SCORERS[self.scorer]

    def materializer(self) -> Materializer:
        return MATERIALIZERS[self.materialize]

    def artifact_reader_fn(self) -> ArtifactReader:
        return ARTIFACT_READERS[self.artifact_reader]

    def artifact_files_fn(self) -> ArtifactFilesReader | None:
        if not self.artifact_files_reader:
            return None
        return ARTIFACT_FILES_READERS[self.artifact_files_reader]

    def official_fn(self) -> OfficialEval | None:
        if self.official_eval is None:
            return None
        return OFFICIALS[self.official_eval]


class ModeRegistry:
    def __init__(self) -> None:
        self._modes: dict[str, ModeSpec] = {}

    def register(self, spec: ModeSpec) -> ModeSpec:
        if spec.id in self._modes:
            raise ValueError(f"mode already registered: {spec.id}")
        self._modes[spec.id] = spec
        return spec

    def get(self, mode_id: str) -> ModeSpec:
        _import_all()
        try:
            return self._modes[mode_id]
        except KeyError:
            raise SystemExit(
                f"unknown mode: {mode_id!r}; registered: {sorted(self._modes)}"
            ) from None

    def all(self) -> dict[str, ModeSpec]:
        _import_all()
        return dict(self._modes)

    def __contains__(self, mode_id: str) -> bool:
        return mode_id in self._modes


MODES = ModeRegistry()


def _import_all() -> None:
    """Discover every directory containing plugin.py; no task name list lives here."""
    import importlib
    import xgovernor_tasks as task_plugins

    for item in pkgutil.iter_modules(task_plugins.__path__):
        if item.ispkg and (RES / item.name / "plugin.py").is_file():
            importlib.import_module(f"{task_plugins.__name__}.{item.name}.plugin")
