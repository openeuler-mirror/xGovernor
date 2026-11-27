import unittest
from contextlib import nullcontext
from unittest.mock import Mock, call, patch

import run_greeting


class GreetingSessionTest(unittest.TestCase):
    def test_session_uses_deployment_names_and_never_transfers_local_files(self):
        server = Mock()
        server.post.side_effect = [
            {"runtime_id": "runtime-greeting"},
            {"status": "budget_confirmation_required"},
            {"status": "accepted", "run_id": "run-greeting"},
            {"status": "closed"},
        ]
        request = {
            "start_key": "greeting-request",
            "goal": "Update the greeting.",
            "config": {"budget": {"max_time_ms": 1000}},
        }
        heartbeat = Mock()
        with (
            patch.object(run_greeting, "keep_lease", return_value=nullcontext(heartbeat)),
            patch.object(run_greeting, "confirm") as confirm,
            patch.object(run_greeting, "wait_for_result") as wait,
            patch("builtins.print"),
        ):
            run_greeting.run_session(server, request, "solver", "greeting", 10)

        opened, preview, start, closed = server.post.call_args_list
        self.assertEqual(opened.args[0], "/sessions/open")
        self.assertEqual(opened.args[1]["llm"], {"profile": "solver"})
        self.assertEqual(opened.args[1]["template"], "greeting")
        self.assertEqual(
            opened.args[1]["deployment"]["options"]["provider_options"],
            {"timeout_secs": 1800},
        )
        self.assertEqual(preview.args[0], "/sessions/turns")
        self.assertEqual(start.args[0], "/sessions/turns")
        self.assertEqual(
            closed,
            call("/sessions/close", {"runtime_id": "runtime-greeting", "lease": {"client_id": "greeting-request"}}),
        )
        confirm.assert_called_once()
        heartbeat.assert_called_once()
        wait.assert_called_once()
