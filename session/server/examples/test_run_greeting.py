import unittest
from contextlib import nullcontext
from unittest.mock import Mock, call, patch

import run_greeting


class GreetingSessionTest(unittest.TestCase):
    def test_upload_reuses_the_previewed_request(self):
        server = Mock()
        tool = server.mcp.return_value
        tool.side_effect = [
            {"status": "confirmation_required", "confirm_token": "token", "workspace": {"manifest": {}},
             "goal": "Repair", "algorithm": "mcts", "parameters": {}},
            {"status": "accepted", "run_id": "run-1"},
        ]
        request = {"goal": "Repair", "start_key": "one", "algorithm": "mcts", "config": {}}
        with patch.object(run_greeting, "confirm"), patch.object(run_greeting, "wait_for_result", return_value="completed"):
            run_greeting.run_mcp(server, request)
        preview, start = tool.call_args_list
        self.assertEqual(preview.args, ("xg_go_command",))
        self.assertEqual(start, call("xg_go_command", **{**preview.kwargs, "command": "--algorithm mcts Repair --confirm token"}))

    def test_session_uses_deployment_names_and_never_transfers_local_files(self):
        server = Mock()
        server.post.side_effect = [
            {"runtime_id": "runtime-greeting"},
            {"status": "confirmation_required", "confirm_token": "preview-token",
             "goal": "Update the greeting.", "algorithm": "mcts", "parameters": {}},
            {"status": "preparing"},
            {"status": "accepted", "run_id": "run-greeting"},
            {"status": "closed"},
        ]
        request = {
            "start_key": "greeting-request",
            "goal": "Update the greeting.",
            "config": {},
        }
        heartbeat = Mock()
        with (
            patch.object(run_greeting, "keep_lease", return_value=nullcontext(heartbeat)),
            patch.object(run_greeting, "confirm") as confirm,
            patch.object(run_greeting, "wait_for_result", return_value="completed") as wait,
            patch("builtins.print"), patch.object(run_greeting, "sleep"),
        ):
            run_greeting.run_session(server, request, "solver", "greeting")

        opened, preview, start, retry, closed = server.post.call_args_list
        self.assertEqual(start.args[1]["text"], preview.args[1]["text"] + " --confirm preview-token")
        self.assertEqual(start.args, retry.args)
        self.assertEqual(opened.args[0], "/sessions/open")
        self.assertEqual(opened.args[1]["llm"], {"profile": "solver"})
        self.assertEqual(opened.args[1]["template"], "greeting")
        self.assertNotIn("deployment", opened.args[1])
        self.assertEqual(preview.args[0], "/sessions/turns")
        self.assertEqual(start.args[0], "/sessions/turns")
        self.assertEqual(
            closed,
            call("/sessions/close", {"runtime_id": "runtime-greeting", "lease": {"client_id": "greeting-request"}}),
        )
        confirm.assert_called_once()
        self.assertGreaterEqual(heartbeat.call_count, 2)
        wait.assert_called_once()


    def test_disconnect_resumes_from_displayed_cursor_and_waits_for_failed_writeback(self):
        server = Mock()
        request = {"start_key": "greeting-request", "goal": "Run a task.", "config": {}}
        call_mcp = server.mcp.return_value
        call_mcp.side_effect = [
            {"next_sequence": 12, "terminal": True},
            {"run": {"status": "failed"}},
            {"writeback": {"delivery": {"status": "pending"}}},
            {"writeback": {"delivery": {"status": "delivered"}}},
        ]

        def disconnect(path, body, **callbacks):
            callbacks["on_receipt"]({"status": "accepted", "run_id": "run-1"})
            callbacks["on_progress"]({"next_sequence": 9, "terminal": False})
            raise ConnectionError("Session stream disconnected.")

        server.post.side_effect = [
            {"runtime_id": "runtime-1"},
            {"status": "confirmation_required", "confirm_token": "token", "goal": "Run a task.", "algorithm": "mcts", "parameters": {}},
            None,
            {"status": "closed"},
        ]
        answers = iter(server.post.side_effect)

        def post(path, body, **callbacks):
            answer = next(answers)
            return disconnect(path, body, **callbacks) if answer is None else answer

        server.post.side_effect = post

        with (
            patch.object(run_greeting, "keep_lease", return_value=nullcontext(Mock())),
            patch.object(run_greeting, "confirm"),
            patch.object(run_greeting, "live_display", side_effect=lambda: nullcontext(Mock())),
            patch("builtins.print"), patch.object(run_greeting, "sleep"),
        ):
            with self.assertRaisesRegex(RuntimeError, "status=failed"):
                run_greeting.run_session(server, request, "solver", "greeting")
        self.assertEqual(call_mcp.call_args_list[0], call("run_follow", run_id="run-1", after_sequence=9))
        self.assertEqual(call_mcp.call_count, 4)
        self.assertEqual(server.post.call_args_list[-1].args[0], "/sessions/close")
