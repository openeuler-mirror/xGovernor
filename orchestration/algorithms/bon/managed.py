"""Managed Best-of-N entry and bounded, independent root sampling."""
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from pathlib import Path
from threading import Lock

from xgovernor_tasks.common.imports import dependency_imports
from xgovernor_algorithm_common.bridge import managed

with dependency_imports(managed.parameter_error if __name__ == "__main__" else None):
    import jsonschema  # Check dependencies before importing SDK modules.
    from xgovernor_algorithm_common.bridge import launch_spec
    from xgovernor_algorithm_common.catalog import ALGORITHMS, config_schema
    from xgovernor_algorithm_common.engine.candidate import Candidate, ExpansionFailed, private_attempt
    from xgovernor_algorithm_common.engine.executor import RunExecutor, SearchOutcome
    from xgovernor_algorithm_common.engine.strategy import BenchmarkStrategy
    from xgovernor_sdk.protocol import CAPABILITIES, PluginManifest
    from xgovernor_sdk.stdio_transport import StdioTransport

SPEC = ALGORITHMS["bon"]
RESOURCES = Path(__file__).parent / "resources"
SCHEMA = config_schema(RESOURCES / "run-config-v1.schema.json", "bon")
DEFAULTS = {k: v["default"] for k, v in SCHEMA["properties"].items() if "default" in v}
REQUIRED = ("snapshot", "fork", "agent_turn")
MANIFEST = PluginManifest("bon", "1.0.0", ("/bon",), required_capabilities=REQUIRED,
                          optional_capabilities=tuple(sorted(CAPABILITIES.difference(REQUIRED))))


def validate_parameters(parameters):
    return managed.validate_parameters(DEFAULTS | parameters, SCHEMA, DEFAULTS)


def normalize_parameters(layers):
    return validate_parameters({key: value for layer in layers for key, value in layer.items()})


class Sampler(RunExecutor):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs, event_schema=SPEC["events"], version=SPEC["version"],
                         algorithm_name="BoN")
        self.candidates = []
        self.failure = None
        self.abort = None
        self.lock = Lock()

    def configure(self):
        launch_spec.configure_profiles(self.host, self.managed_parameters["task"]["mode"],
                                       self.managed_parameters.get("roles", {}),
                                       manifest=launch_spec.load_manifest(), plugin_id="bon")

    def search_error(self):
        return self.abort

    def record_error(self, error):
        with self.lock:
            if self.abort is None and error is not self.strategy.author_error:
                self.abort = error

    def record_node_failure(self, child, error):
        with self.lock:
            if self.failure is None:
                self.failure = (child.node_id, error)
        child.failed, child.feedback = True, str(error)

    def attempt(self, child):
        self.check()
        edge = dict(node_id=child.node_id, parent_id=self.root.node_id, state_ref=self.root.state_id)
        try:
            with private_attempt(self.host, self.context.run_id, child, edge,
                                 timeout_ms=self.operation_timeout_ms(), emit=self.emit,
                                 check=self.check, clock=None, observe=self.extension,
                                 record_error=self.record_error, record_node_failure=self.record_node_failure):
                result = self.run_attempt(self.root, child, self.host)
        except ExpansionFailed:
            return
        self.check()
        child.state_id, child.solution = result.state_id, result.output
        child.record_evaluation(result.oracle_version, result.score, result.feedback, result.passed)
        self.record_completed(self.root, child, result)

    def create_scheduler(self, base_state_id):
        self.root = Candidate("root", state_id=base_state_id)
        return self.sample

    def sample(self):
        count = self.managed_parameters["n"]
        width = min(count, self.managed_parameters["max_concurrent"])
        pending = set()

        def dispatch(child, action):
            self.extension("dispatch", action=action, node_id=child.node_id, parent_id=self.root.node_id,
                           depth=1, dispatch_index=child.dispatch_index, sample=child.dispatch_index,
                           budget=count)

        def attempt(child):
            try:
                self.attempt(child)
            finally:
                dispatch(child, "finished")

        # Keep dispatch order independent of completion order. A future owns
        # its slot through the last release acknowledgement.
        with ThreadPoolExecutor(max_workers=width) as pool:
            while pending or len(self.candidates) < count:
                while len(pending) < width and len(self.candidates) < count:
                    self.check()
                    if self.strategy.author_error is not None:
                        raise self.strategy.author_error
                    child = Candidate(f"root/c{len(self.candidates)}", depth=1)
                    self.candidates.append(child)
                    child.dispatch_index = len(self.candidates)
                    dispatch(child, "reserved")
                    dispatch(child, "submitted")
                    pending.add(pool.submit(attempt, child))
                done, pending = wait(pending, return_when=FIRST_COMPLETED)
                for future in done:
                    future.result()

    def finish_search(self):
        return SearchOutcome(self.candidates, 0, "node_budget", self.failure)


def load_validator():
    return managed.load_validator(RESOURCES / "events-v1.schema.json")


def runtime():
    return dict(manifest=MANIFEST, version=SPEC["version"], schema=SCHEMA,
                validate=validate_parameters, validator=load_validator(),
                profiles=launch_spec.load_manifest(), strategy_type=BenchmarkStrategy,
                executor_type=Sampler)


def main():
    managed.serve(**runtime(), transport=StdioTransport())


if __name__ == "__main__":
    managed.validate_stdin(normalize_parameters)
