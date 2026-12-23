"""Build a completion and validate it against the SDK contract."""
from xgovernor_sdk.protocol import validate_completion_result


class ResultBuilder:
    @staticmethod
    def build(*, answer="", summary="", stop_reason="completed", candidates=None, evidence=None,
              selected_candidate_id=None, limitations=None, apply_plan=None, files=None):
        result = {
            "status": "completed", "summary": summary, "answer": answer, "stop_reason": stop_reason,
            "selected_candidate_id": selected_candidate_id, "candidates": list(candidates or []),
            "evidence": list(evidence or []), "limitations": list(limitations or []),
            "apply_plan": apply_plan,
        }
        if files is not None:
            result["files"] = files
        validate_completion_result(result)
        return result
