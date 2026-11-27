import hashlib
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest


class ConvertProgressTest(unittest.TestCase):
    def test_replay_of_completed_run_with_failed_node(self):
        goal = "/mcts swe example__project-42 expansions=2 branching=3"
        progress = [
            {"type": "lock_acquired", "lock": "startup"},
            {"type": "run_started", "text": goal, "instance": "example__project-42",
             "expansions": 2, "branching": 3},
            {"type": "node_started", "node": "bad", "parent": "root", "role": "solver"},
            {"type": "node_finished", "node": "bad", "role": "solver",
             "status": "failed", "error": "execution timed out"},
            {"type": "node_started", "node": "good", "parent": "root", "role": "solver"},
            {"type": "node_finished", "node": "good", "role": "solver",
             "status": "succeeded", "score": 0.8},
            {"type": "oracle_revised", "node": "good", "version": 2},
            {"type": "expansion_unproductive", "parent": "root"},
            {"type": "selection", "candidates": [{"node": "bad"}, {"node": "good"}]},
            {"type": "submission_selected", "selected": "good", "reason": "highest_score"},
            {"type": "run_finished", "status": "completed", "selected": "good",
             "resolved": True, "patch": "+fix\n"},
        ]
        rows = [
            dict(row, v=1, seq=index, run="demo", ts=f"2026-11-01T00:00:{index:02}Z")
            for index, row in enumerate(progress, 1)
        ]
        raw = "".join(json.dumps(row) + "\n" for row in rows).encode()
        with tempfile.TemporaryDirectory() as temporary:
            source = Path(temporary) / "empty-demo.jsonl"
            output = Path(temporary) / "replay.json"
            source.write_bytes(raw)
            subprocess.run([sys.executable, str(Path(__file__).resolve().parents[1] / "tools" / "convert_progress.py"),
                            str(source), "--output", str(output)], check=True)
            record = json.loads(output.read_text())
            self.assertEqual(source.read_bytes(), raw)

        events = record["events"]
        self.assertEqual(record["format"], "urn:xgovernor:run-record:1")
        self.assertEqual(record["run"]["status"], "completed")
        self.assertEqual(record["request"]["goal"], goal)
        self.assertEqual(record["request"]["code_source"]["reference"], "example__project-42")
        self.assertEqual(record["request"]["config"]["algorithm"]["parameters"],
                         {"expansions": 2, "branching": 3})
        self.assertEqual([row["sequence"] for row in events], list(range(1, len(events) + 1)))
        self.assertEqual(events[0]["source"], {"source": "demo-progress", "source_sequence": 1})
        self.assertEqual(events[0]["timestamp"], rows[1]["ts"])
        self.assertEqual(events[2]["payload"], {"node_id": "bad", "parents": ["root"],
                                                "role": "solver", "status": "failed"})
        extensions = {event["payload"]["name"]: event["payload"] for event in events
                      if event["type"] == "extension"}
        self.assertEqual(extensions["turn_failed"]["data"],
                         {"node_id": "bad", "reason": "execution timed out"})
        self.assertEqual(extensions["oracle"]["data"]["revision"], 2)
        self.assertEqual(extensions["expansion_unproductive"]["namespace"], "demo")
        score = next(event["payload"] for event in events if event["type"] == "score")
        self.assertEqual(score, {"node_id": "good", "metrics": {"score": 0.8},
                                 "evaluation_version": "unknown"})
        choices = [event["payload"]["candidate_ids"] for event in events
                   if event["type"] == "selection"]
        self.assertEqual(choices, [["good"]])
        self.assertEqual(extensions["selection"]["namespace"], "demo")
        self.assertEqual(record["result"]["selected_candidate_id"], "good")
        self.assertEqual(record["patch"], "+fix\n")
        self.assertEqual(record["selection"]["evidence"], [
            {"evidence_id": "official:good", "kind": "official_report", "content": "status=passed;"}
        ])
        self.assertEqual(record["conversion"]["discarded_events"], {"lock_acquired": 1})
        self.assertEqual(record["conversion"]["source_sha256"], hashlib.sha256(raw).hexdigest())
