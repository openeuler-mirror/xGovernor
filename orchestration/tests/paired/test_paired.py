"""Exercise both installed stdio factories with deterministic host jobs."""
import base64
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import threading
import unittest

from runner import paired_parameters, wrappers

QUERY = """<query>
<item kind="test_bug">
test_name: example
problem: too strict
fix_request: check both cases
evidence: false negative
</item>
</query>"""


class Paired(unittest.TestCase):
    def arm(self, pair, name, *, production=False, mismatch=False, fingerprint_exit=0):
        run = name + ("-default" if production else "")
        work = pair / run
        work.mkdir()
        entry = (Path(__file__).resolve().parents[2] if production else pair) / "algorithms" / name
        budget = dict(n=2) if name == "bon" else dict(branching=1, max_iters=1)
        algorithm = dict(namespace=name, version="1", schema=f"urn:xgovernor:{name}:run-config:1",
                         parameters=dict(task=dict(mode="generic"), max_concurrent=1, **budget))
        runtime = work / "runtime.json"
        runtime.write_text(json.dumps(dict(request=dict(config=dict(algorithm=algorithm)))))
        process = subprocess.Popen([sys.executable, "-u", entry / "__main__.py"], cwd=work,
                                   env=dict(os.environ, XGOVERNOR_TASK_RUNTIME=str(runtime)),
                                   text=True, stdin=subprocess.PIPE, stdout=subprocess.PIPE)
        self.addCleanup(process.stdout.close)
        self.addCleanup(process.stdin.close)
        self.addCleanup(process.wait, timeout=5)
        self.addCleanup(process.kill)
        timeout = threading.Timer(25, process.kill)
        timeout.start()
        self.addCleanup(timeout.cancel)

        def send(**message):
            print(json.dumps(dict(jsonrpc="2.0", **message)), file=process.stdin, flush=True)

        caps = "snapshot fork agent_turn exec file_read file_write release diff".split()
        send(id=1, method="plugin.initialize", params=dict(plugin_id=name, host_version="test",
             supported_api_versions=["mcts.rpc.v1"], available_capabilities=caps))
        send(id=2, method="plugin.start", params=dict(plugin_id=name, run_id=run,
             root_state_id=run+"-root", granted_capabilities=caps, session_id="s", turn_id="t",
             goal="fix", content=""))
        roles, events, branches = [], [], {}
        clean = delayed = None
        for serial, line in enumerate(process.stdout):
            msg = json.loads(line)
            self.assertNotIn("error", msg)
            method, p = msg.get("method", ""), msg.get("params", {})
            if method in ("plugin.completed", "plugin.failed"):
                self.assertEqual(method, "plugin.failed" if mismatch or fingerprint_exit else "plugin.completed", p)
                if fingerprint_exit:
                    message = f"input fingerprint command failed (exit code {fingerprint_exit})"
                    self.assertIn(message, p["failure"]["message"])
                send(id=3, method="plugin.shutdown", params=dict(plugin_id=name, grace_period_ms=0))
                self.assertEqual(process.wait(timeout=5), 0)
                timeout.cancel()
                return roles, events
            if "event" in p:
                payload = p["event"]["payload"]
                if "name" in payload:
                    events.append((payload["name"], payload["data"]))
            if not method.startswith("host."):
                continue
            key = p.get("idempotency_key", "")
            uid = f"{run}-{serial}"
            if method == "host.fork":
                self.assertTrue(p["parent_state_id"].startswith(run+"-"))
                branches[uid] = p["parent_state_id"]
                result = dict(branch_id=uid)
            elif method == "host.snapshot":
                if key.endswith(":task-root-clean"):
                    clean = uid
                result = dict(state_id=uid, expires_at="2099-01-01T00:00:00Z")
            elif method == "host.release":
                result = dict(released=True)
            elif method == "host.diff":
                self.assertEqual(p["base_state_id"], clean)
                result = dict(content=f"--- a/a\n+++ b/a\n@@ -1 +1 @@\n-old\n+{serial}\n")
            elif method == "host.file_read":
                result = dict(content_base64=base64.b64encode(f"echo PASS {serial}\n".encode()).decode())
            elif method == "host.file_write":
                data = base64.b64decode(p["content_base64"])
                result = dict(written_bytes=len(data))
                if key.startswith("oracle:"):
                    events.append(("script", hashlib.sha256(data).hexdigest()))
            else:
                self.assertIn(method, ("host.agent_turn", "host.exec"))
                result = dict(job_id=uid, status="accepted")
                job = dict(run_id=run, job_id=uid, sequence=2, usage={}, output="PASS ok")
                if method == "host.exec":
                    job["exit_code"] = 0
                    if key.endswith(":paired-input"):
                        job["exit_code"] = fingerprint_exit
                        job["output"] = "" if fingerprint_exit else ("b" if mismatch else "a") * 64
                else:
                    profile = p["profile"]
                    roles.append(profile)
                    if profile == "submission-selector":
                        if not production:
                            self.assertEqual(branches[p["branch_id"]], clean)
                        job["output"] = "SELECTED: candidate_01" if "repair" in key else ""
                    elif profile == "memory-merge":
                        inputs = json.loads(p["input"][p["input"].rindex('{"kind": "test_bug", "inputs":'):])["inputs"]
                        job["output"] = json.dumps(dict(groups=[dict(
                            source_ids=[i["source_id"] for i in inputs], item=inputs[0]["item"])]))
                    elif profile.startswith("solver"):
                        if not production:
                            self.assertIn("paired", dict(events))
                        job["output"] = QUERY
            send(id=msg["id"], result=result)
            if "job_id" in result:
                if production and p.get("profile") == "solver-step" and "author-step" not in roles:
                    delayed = job
                    continue
                send(method="host.job.completed", params=job)
                if delayed and p.get("profile") == "author-step":
                    send(method="host.job.completed", params=delayed)
                    delayed = None
        self.fail("algorithm exited without a terminal event")

    def test_bon_only_inherits_supported_roles(self):
        from xgovernor_bon.managed import normalize_parameters
        shared = {"author-init", "solver-init", "submission-selector"}
        steps = {"author-step", "solver-step"}
        roles = {name: {"model": name} for name in shared | steps | {"memory-merge", "fork-judge"}}
        params = paired_parameters({"mcts": {"roles": roles, "selection_max_candidates": 2}})
        bon = normalize_parameters([params["bon"]])
        self.assertEqual(bon["roles"], {k: roles[k] for k in shared})
        self.assertEqual(bon["selection_max_candidates"], 2)
        self.assertEqual(set(params["mcts"]["roles"]), shared | steps)

    def test_failed_fingerprint_command_with_empty_output(self):
        with tempfile.TemporaryDirectory() as tmp:
            pair = Path(tmp)
            first, _ = wrappers(pair, 0)
            roles, _ = self.arm(pair, first, fingerprint_exit=7)
            self.assertEqual(roles, [])
            self.assertFalse((pair / "initial.json").exists())

    def test_fixed_and_production(self):
        with tempfile.TemporaryDirectory() as tmp:
            pair = Path(tmp)
            hashes = set()
            roles = []
            for name in wrappers(pair, 0):
                turns, events = self.arm(pair, name)
                roles.extend(turns)
                paired = dict(events)["paired"]
                hashes.add(paired["oracle_sha256"])
                evaluations = [e for k, e in events if k == "evaluation"]
                self.assertEqual(len(evaluations), 2)
                self.assertEqual([e["oracle_sha256"] for e in evaluations], [paired["oracle_sha256"]] * 2)
                self.assertEqual([e for k,e in events if k == "script"], [paired["oracle_sha256"]] * 2)
                self.assertEqual(dict(events)["selection_review"]["shortlisted"], 2)
                self.assertTrue(dict(events)["selection_review"]["repair"])
                for index in (1, 2):
                    actions = [d["action"] for k,d in events if k == "dispatch" and d["dispatch_index"] == index]
                    self.assertEqual(actions, ["reserved", "submitted", "finished"])
                self.assertEqual(dict(events)["solver_input"]["parent_revision"], 0 if name == "mcts" else None)
            self.assertEqual(len(hashes), 1)
            self.assertEqual(roles.count("author-init"), 1)
            self.assertFalse({"author-step", "memory-merge"}.intersection(roles))
            turns, _ = self.arm(pair, "mcts", production=True)
            self.assertIn("author-step", turns)

    def test_reversed_pair_rejects_changed_input(self):
        with tempfile.TemporaryDirectory() as tmp:
            pair = Path(tmp)
            first, second = wrappers(pair, 1)
            self.assertEqual(first, "bon")
            self.arm(pair, first)
            roles, _ = self.arm(pair, second, mismatch=True)
            self.assertEqual(roles, [])
