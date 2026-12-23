"""Fixed-oracle policy injected only by the private paired launchers."""
import hashlib
import json
import re
from pathlib import Path

from xgovernor_algorithm_common.bridge.managed import serve
from xgovernor_sdk.stdio_transport import StdioTransport
from xgovernor_tasks.common.paths import paths_for


def launch(runtime, directory, first):
    pair = Path(directory)

    def publish(strategy, executor, host, branch, number):
        # Hash what the Author actually sees before any turn, including dirty inputs.
        receipt = host.exec(branch, ["bash", "-o", "pipefail", "-c",
            "LC_ALL=C tar --sort=name --mtime=@0 --owner=0 --group=0 --exclude=.git -cf - . | sha256sum"],
            cwd=paths_for(strategy.task).repository, timeout_ms=executor.operation_timeout_ms(),
            idempotency_key=f"{executor.context.run_id}:paired-input")
        job = executor.wait_job(receipt)
        if job.exit_code != 0:
            raise ValueError(f"input fingerprint command failed (exit code {job.exit_code})")
        fields = (job.output or "").split(maxsplit=1)
        if not fields or not re.fullmatch(r"[0-9a-f]{64}", fields[0]):
            raise ValueError("invalid input fingerprint output")
        fingerprint = fields[0]
        identity = dict(task=strategy.task.issue_text(), input_sha256=fingerprint,
                        scorer_version=strategy.evaluation_version)
        path = pair / "initial.json"
        if first:
            strategy._prepare_initial_oracle(executor, host, branch, number)
            data = strategy.oracle_bytes
            digest = hashlib.sha256(data).hexdigest()
            with path.open("x") as seal:
                json.dump(dict(**identity, oracle_sha256=digest, script=data.hex()), seal)
        else:
            sealed = json.loads(path.read_text())
            data = bytes.fromhex(sealed.pop("script"))
            digest = sealed.pop("oracle_sha256")
            if identity != sealed or hashlib.sha256(data).hexdigest() != digest:
                raise ValueError("paired input or script mismatch")
            strategy.publish_initial(executor, host, branch, data)
            if strategy.oracle_bytes != data:
                raise ValueError("published script differs from initial script")
        executor.extension("paired", pair_id=pair.name, policy="fixed", source="author" if first else "sealed",
                           oracle_sha256=digest, input_sha256=fingerprint)

    serve(**runtime(), transport=StdioTransport(), initial_policy=publish)
