"""Targeted Phase 3 offline regression tests for Keil Agent System (K.A.S.).

Covers critical orchestration invariants not exercised by the Phase 2 baseline:
1. Valid native APPROVE/DENY message-ID binding and anti-replay.
2. Rejection of native APPROVE/DENY with missing or mismatched reply IDs.
3. Clarification resume preserving original context through completion.
4. Stale revision reply rejection and superseded-hash invalidation.
5. Closed-loop review feedback to Discussion Room via mock RPC callback.
6. Restart recovery with a persisted active handoff (no duplicate replay).
7. Documented natural-language classifier boundary (Vietnamese-centric heuristic).
"""

from __future__ import annotations

import dataclasses
import pathlib
import tempfile
import unittest

import connector
from mock_bridge import CHANNEL_ID, OWNER_UID, POLICY_PATH, _make_bridge, _msg


class TestPhase3TargetedRegressions(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.tmp_dir = pathlib.Path(self.tmp.name)
        self.submits: list[dict] = []
        self.receipts: list[dict] = []
        self.hooks: list[dict] = []
        self.rooms: list[dict] = []
        self.approval_calls: list[dict] = []

    def _build_core(self) -> connector.ConnectorCore:
        core = _make_bridge(
            self.tmp_dir,
            submit_log=self.submits,
            receipt_queue=self.receipts,
            webhooks=self.hooks,
            sent_rooms=self.rooms,
        )
        orig_rpc = core.rpc_call

        def extended_rpc(method: str, params=None):
            if method == "approval.respond":
                self.approval_calls.append(dict(params or {}))
                return {"status": "resolved"}
            if method == "groups.state":
                return {"room": {"latest_seq": 100}, "driver_status": {"working": False}}
            if method == "groups.log":
                return {"events": []}
            if method == "session.events.since":
                return {"events": [], "latest_seq": 0}
            return orig_rpc(method, params)

        core.rpc_call = extended_rpc
        return core

    def _send(self, core: connector.ConnectorCore, mid: str, text: str, **kw) -> str:
        return core.handle_discord_message(dataclasses.replace(_msg(mid, text), **kw))

    def _finish(self, core: connector.ConnectorCore, final_text: str, outcome: str = "completed") -> int:
        self.receipts.append({
            "status": "terminal",
            "outcome": outcome,
            "result": {"final_response": final_text},
        })
        return core.poll_once()

    def test_01_valid_native_approval_message_binding_and_anti_replay(self) -> None:
        core = self._build_core()
        core.active_handoff = {"session_id": "mock-sess-app-1", "admission_id": "mock-adm-1"}
        core.pending_approval = {
            "session_id": "mock-sess-app-1",
            "channel_id": CHANNEL_ID,
            "prompt_id": "prompt-approve-1",
            "execution_generation": 2,
            "approval_msg_id": "wh-approval-42",
        }

        res = self._send(core, "p3-101", "APPROVE", reply_to_message_id="wh-approval-42")
        self.assertEqual(res, "approval_approved")
        self.assertIsNone(core.pending_approval)
        self.assertEqual(len(self.approval_calls), 1)
        self.assertEqual(self.approval_calls[0]["choice"], "once")
        self.assertEqual(self.approval_calls[0]["prompt_id"], "prompt-approve-1")
        self.assertEqual(self.approval_calls[0]["execution_generation"], 2)

        # Duplicate APPROVE must not reach gateway again
        dup = self._send(core, "p3-102", "APPROVE", reply_to_message_id="wh-approval-42")
        self.assertEqual(dup, "ignored:no_pending_approval")
        self.assertEqual(len(self.approval_calls), 1)

        # Valid DENY binding
        core.pending_approval = {
            "session_id": "mock-sess-app-1",
            "channel_id": CHANNEL_ID,
            "prompt_id": "prompt-deny-2",
            "execution_generation": 3,
            "approval_msg_id": "wh-approval-43",
        }
        deny_res = self._send(core, "p3-103", "DENY", reply_to_message_id="wh-approval-43")
        self.assertEqual(deny_res, "approval_denied")
        self.assertEqual(len(self.approval_calls), 2)
        self.assertEqual(self.approval_calls[1]["choice"], "deny")

    def test_02_wrong_native_approval_reply_rejected(self) -> None:
        core = self._build_core()
        core.active_handoff = {"session_id": "mock-sess-app-2", "admission_id": "mock-adm-2"}
        core.pending_approval = {
            "session_id": "mock-sess-app-2",
            "channel_id": CHANNEL_ID,
            "prompt_id": "prompt-reject-1",
            "execution_generation": 1,
            "approval_msg_id": "wh-approval-99",
        }

        # Missing reply_to_message_id
        r_missing = self._send(core, "p3-201", "APPROVE")
        self.assertEqual(r_missing, "ignored:approval_reply_required")
        self.assertIsNotNone(core.pending_approval)

        # Wrong reply_to_message_id
        r_wrong = self._send(core, "p3-202", "APPROVE", reply_to_message_id="wh-unrelated-77")
        self.assertEqual(r_wrong, "ignored:approval_reply_mismatch")
        self.assertIsNotNone(core.pending_approval)

        # Same check for DENY with wrong reply ID
        r_wrong_deny = self._send(core, "p3-203", "DENY", reply_to_message_id="wh-unrelated-77")
        self.assertEqual(r_wrong_deny, "ignored:approval_reply_mismatch")
        self.assertEqual(len(self.approval_calls), 0)

    def test_03_clarification_resume_preserves_context_and_completes(self) -> None:
        core = self._build_core()
        r_init = self._send(core, "p3-301", "Tạo Google Docs mẫu kiểm thử")
        self.assertEqual(len(self.submits), 1)
        self.assertIsNotNone(core.active_handoff)

        self._finish(core, "[CLARIFICATION_NEEDED]Bạn muốn chọn màu tiêu đề nào cho bản mẫu?[/CLARIFICATION_NEEDED]")
        self.assertIsNotNone(core.pending_clarification)
        clar_msg_id = str(core.pending_clarification.get("discord_id") or "")
        self.assertEqual(core.tasks["task:p3-301"]["canonical_status"], "WAITING_CLARIFICATION")

        r_resume = self._send(
            core,
            "p3-302",
            "Chọn màu xanh dương cho tiêu đề bản mẫu",
            reply_to_message_id=clar_msg_id,
        )
        self.assertEqual(r_resume, "clarification_resumed")
        self.assertIsNone(core.pending_clarification)
        self.assertIsNotNone(core.active_handoff)
        self.assertEqual(len(self.submits), 2)
        self.assertIn("Tạo Google Docs mẫu kiểm thử", self.submits[-1]["prompt"])
        self.assertIn("màu xanh dương", self.submits[-1]["prompt"])

        self._finish(core, "PASS - Mock Google Docs created with blue header (ID: MOCK_DOC_301).")
        self.assertIsNone(core.active_handoff)
        self.assertEqual(core.tasks["task:p3-301"]["canonical_status"], "COMPLETED")
        self.assertTrue(any("MOCK_DOC_301" in h["content"] for h in self.hooks))

    def test_04_stale_revision_reply_rejected_and_hash_invalidated(self) -> None:
        core = self._build_core()
        self._send(core, "p3-401", "Đọc Calendar và đề xuất lịch học RAG mẫu, chờ tôi duyệt trước khi ghi.")
        self._finish(core, "[CONCRETE_PROPOSAL]Calendar: RAG 14-day plan 01/01/2099 09:00-10:00 UTC+7[/CONCRETE_PROPOSAL]")
        rev1_msg_id = str(core.pending_proposal["discord_id"])
        rev1_hash = str(core.pending_proposal["sha256"])

        self.assertEqual(self._send(core, "p3-402", "Rút xuống 7 ngày cho lịch học RAG này"), "proposal_modification_submitted")
        self.assertIn(rev1_hash, core.executed_hashes)
        self._finish(core, "[CONCRETE_PROPOSAL]Calendar: RAG 7-day plan 01/01/2099 09:00-10:00 UTC+7[/CONCRETE_PROPOSAL]")
        self.assertEqual(core.pending_proposal["revision"], 2)
        rev2_msg_id = str(core.pending_proposal["discord_id"])

        submits_before_approval = len(self.submits)
        # Replying to superseded Rev 1 message ID must fail closed
        r_stale = self._send(core, "p3-403", "Tôi xác nhận đề xuất này", reply_to_message_id=rev1_msg_id)
        self.assertEqual(r_stale, "ignored:stale_reply")
        self.assertEqual(len(self.submits), submits_before_approval)
        self.assertIsNotNone(core.pending_proposal)

        # Replying to current Rev 2 message ID succeeds
        r_ok = self._send(core, "p3-404", "Tôi xác nhận đề xuất này", reply_to_message_id=rev2_msg_id)
        self.assertEqual(r_ok, "handoff_submitted")
        self.assertEqual(len(self.submits), submits_before_approval + 1)

    def test_05_closed_loop_review_feedback_with_mock_callback(self) -> None:
        core = self._build_core()
        core.active_handoff = {
            "session_id": "mock-sess-clr-1",
            "admission_id": "mock-adm-clr-1",
            "submission_id": "sub:clr:501",
            "proposal_sha256": "hash-clr-501",
            "approval_mode": "VERIFIED_EXECUTE",
            "closed_loop_review": True,
            "orig_msg_id": "p3-501",
            "orig_task_id": "task:p3-501",
            "orig_author_id": OWNER_UID,
            "orig_channel_id": CHANNEL_ID,
            "orig_user_text": "Synthetic closed-loop review check",
            "target_profile": "default",
            "revision_count": 0,
        }

        sent = self._finish(core, "Mock verified execution summary: 4 ML study tasks created.")
        self.assertEqual(sent, 1)
        self.assertIsNone(core.active_handoff)
        self.assertEqual(len(self.rooms), 1)
        review_payload = self.rooms[0]["payload"]["text"]
        self.assertIn("[VERIFIED_EXECUTION_RESULT — READ-ONLY REVIEW TURN]", review_payload)
        self.assertIn("4 ML study tasks created.", review_payload)
        self.assertEqual(core.review_turn_event_id, "verified-review:sub:clr:501")

    def test_06_restart_recovery_with_active_handoff_resumes_without_replay(self) -> None:
        core1 = self._build_core()
        core1.handle_discord_message(_msg("p3-601", "Tạo Todoist task mẫu kiểm thử"))
        self.assertIsNotNone(core1.active_handoff)
        submits_before_restart = len(self.submits)
        saved_session_id = core1.active_handoff["session_id"]

        # Simulate process restart loading persisted state.json
        core2 = self._build_core()
        self.assertIsNotNone(core2.active_handoff)
        self.assertEqual(core2.active_handoff["session_id"], saved_session_id)
        self.assertEqual(len(self.submits), submits_before_restart, "Restart MUST NOT replay active handoff")

        # Complete resumed polling on the restarted instance
        self._finish(core2, "PASS - Recovered Todoist task MOCK_TODO_601.")
        self.assertIsNone(core2.active_handoff)
        self.assertEqual(core2.tasks["task:p3-601"]["canonical_status"], "COMPLETED")
        self.assertEqual(len(self.submits), submits_before_restart)
        self.assertTrue(any("MOCK_TODO_601" in h["content"] for h in self.hooks))

    def test_07_known_limitation_non_matching_natural_phrases_not_auto_classified(self) -> None:
        """Documented limitation: heuristic regexes are Vietnamese-centric and intentionally narrow."""
        self.assertFalse(connector._is_natural_confirmation("Sounds good, please go ahead"))
        self.assertFalse(connector._is_natural_confirmation("Có vẻ ổn đấy, để tôi suy nghĩ thêm nhé"))
        self.assertFalse(connector._is_cancel_request("Please forget about this plan"))
        self.assertFalse(connector._is_task_modification("Maybe make it a bit shorter later"))


if __name__ == "__main__":
    unittest.main()
