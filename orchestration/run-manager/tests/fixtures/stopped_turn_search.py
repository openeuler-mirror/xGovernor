"""Exercise MCTS with deterministic adapter and workspace scoring fixtures."""
from pathlib import Path
from types import SimpleNamespace

from xgovernor_mcts.engine.executor import BenchmarkStrategy, RunExecutor
from xgovernor_sdk.protocol import notification, result
from xgovernor_sdk.stdio_transport import StdioTransport
from xgovernor_tasks.common.benchmark_util import Evaluation
from xgovernor_tasks.common.paths import WORKTREE_PATHS

PRODUCT = "answer.txt"


class Task:
    paths = WORKTREE_PATHS
    poc_sandbox_path = PRODUCT

    def init_solver(self):
        return "write the product"

    def step_solver(self, _previous):
        return self.init_solver()

    @property
    def spec(self):
        return SimpleNamespace(artifact_reader_fn=lambda: read_artifact, oracle_rel_path="verify.sh")


def read_artifact(_candidate, _task, *, host, branch_id, wait_job):
    data = host.file_read(branch_id, PRODUCT, timeout_ms=None)
    return PRODUCT, data.decode()


def score(host, branch_id, _task, _oracle, *, wait_job):
    data = host.file_read(branch_id, PRODUCT, timeout_ms=None)
    passed = data == b"verified\n"
    return Evaluation(1.0 if passed else 0.5, "scored product on its snapshot fork", passed)


class Search(BenchmarkStrategy):
    def prepare(self, executor):
        self.search_root_state_id = executor.context.root_state_id

    def _author_init(self, executor):
        self.oracle_ready.set()


def main():
    transport = StdioTransport()
    init = transport.recv()
    transport.send(result(init["id"], {
        "api_version": "mcts.rpc.v1", "plugin_version": "1",
        "required_host_capabilities": ["fork", "snapshot", "agent_turn", "release", "file_read", "diff"],
        "optional_host_capabilities": [],
    }, method="plugin.initialize"))
    start = transport.recv()
    params = start["params"]
    identity = {key: params[key] for key in ("plugin_id", "run_id")}
    sequence = 0

    def emit(method, payload):
        nonlocal sequence
        sequence += 1
        transport.send(notification(method, {**identity, "sequence": sequence, **payload}))

    executor = RunExecutor(
        params, transport, emit, strategy=Search(Task(), score, oracle=Path("unused-oracle")),
        managed_parameters={"max_concurrent": 1},
    )
    executor.host.profile_prompt = lambda _: ""
    fork = executor.host.fork

    def fork_online(parent_state_id, **options):
        options["offline"] = False
        return fork(parent_state_id, **options)

    executor.host.fork = fork_online
    transport.send(result(start["id"], {
        "run_id": params["run_id"], "status": "accepted",
    }, method="plugin.start"))
    executor.thread.start()
    while (message := transport.recv()) is not None:
        if message.get("method") == "plugin.shutdown":
            transport.send(result(message["id"], {"status": "ok"}, method="plugin.shutdown"))
            break
        executor.host.peer.dispatch(message)


if __name__ == "__main__":
    main()
