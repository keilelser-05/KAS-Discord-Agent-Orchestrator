from __future__ import annotations

import dataclasses
import json
import pathlib

import tempfile
import time
import unittest


import connector
from mock_bridge import CHANNEL_ID, OWNER_UID, POLICY_PATH, _make_bridge, _msg


class TestTaskContinuityV32(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.submits: list[dict] = []
        self.receipts: list[dict] = []
        self.hooks: list[dict] = []
        self.rooms: list[dict] = []
        self.room_events: list[dict] = []
        self.b = self._build_bridge()

    def _build_bridge(self):
        b = _make_bridge(
            pathlib.Path(self.tmp.name),
            submit_log=self.submits,
            receipt_queue=self.receipts,
            webhooks=self.hooks,
            sent_rooms=self.rooms,
        )
        orig_rpc = b.rpc_call

        def rpc_with_log(method, params=None):
            if method == "groups.log":
                since = int((params or {}).get("since_seq") or 0)
                return {"events": [e for e in self.room_events if int(e.get("seq") or 0) > since]}
            return orig_rpc(method, params)

        b.rpc_call = rpc_with_log
        return b

    def send(self, mid: str | int, text: str, **kw) -> str:
        return self.b.handle_discord_message(dataclasses.replace(_msg(str(mid), text), **kw))

    def finish(self, final_text: str, *, outcome: str = "completed") -> None:
        self.receipts.append({"status": "terminal", "outcome": outcome, "result": {"final_response": final_text}})
        self.b.poll_once()


    def test_12_progress_inquiry_while_executing(self):
        self.send(801, "Tạo Google Docs mẫu kiểm thử")
        self.assertIsNotNone(self.b.active_handoff)
        r_prog = self.send(802, "Tiến độ hiện tại thế nào?")
        self.assertEqual(r_prog, "status_reported")
        self.assertEqual(len(self.rooms), 0)
        self.assertEqual(self.b.last_user_request["message_id"], "801", "Progress query MUST NOT overwrite last_user_request")

        self.finish("PASS - Mock document ID DEMO_RESULT_A.")
        self.assertTrue(any("DEMO_RESULT_A" in h["content"] for h in self.hooks))


    def test_13_stop_during_clarification(self):
        self.send(901, "Tạo Google Docs mẫu kiểm thử")
        self.finish("[CLARIFICATION_NEEDED]Bạn muốn chọn màu nào cho bản mẫu?[/CLARIFICATION_NEEDED]")
        self.assertIsNotNone(self.b.pending_clarification)
        self.assertEqual(self.send(902, "STOP"), "stopped")
        self.assertIsNone(self.b.pending_clarification)
        self.assertEqual(self.b.task_state["status"], "cancelled")


    def test_14_late_response_ignored(self):
        self.send(1001, "Tạo Google Docs mẫu kiểm thử")
        self.b.last_user_request = {"event_id": "discord:1002", "message_id": "1002", "author_id": OWNER_UID, "channel_id": CHANNEL_ID, "text": "new demo"}
        self.finish("[CLARIFICATION_NEEDED]Bạn muốn chọn màu nào cho bản mẫu?[/CLARIFICATION_NEEDED]")
        self.assertIsNone(self.b.pending_clarification)
        self.assertIsNone(self.b.pending_proposal)


    def test_15_security_wrong_user_channel_reply_expired(self):
        self.send(1101, "Đọc Calendar và đề xuất lịch thử nghiệm cho bản mẫu, chờ tôi duyệt trước khi ghi.")
        self.finish("[CONCRETE_PROPOSAL]Calendar: Demo 01/01/2099 09:00-09:30 UTC+7[/CONCRETE_PROPOSAL]")
        self.assertEqual(self.send(1102, "Phê duyệt", author_id=999999), "ignored:unauthorized")
        self.assertEqual(self.send(1103, "Phê duyệt", channel_id=111111), "ignored:channel")
        self.assertEqual(self.send(1104, "Phê duyệt", reply_to_message_id="wrong-msg-id"), "ignored:stale_reply")
        self.b.pending_proposal["expires_at"] = time.time() - 10
        self.assertEqual(self.send(1105, "Phê duyệt"), "ignored:proposal_expired")
        self.assertEqual(len(self.submits), 1)


    def test_16_anti_replay_no_duplicate_execution(self):
        self.send(1201, "Đọc Calendar và đề xuất lịch thử nghiệm cho bản mẫu, chờ tôi duyệt trước khi ghi.")
        self.finish("[CONCRETE_PROPOSAL]Calendar: Demo 01/01/2099 09:00-09:30 UTC+7[/CONCRETE_PROPOSAL]")
        self.assertEqual(self.send(1202, "Phê duyệt"), "handoff_submitted")
        self.finish("Demo calendar updated")
        self.assertEqual(self.send(1203, "Phê duyệt"), "ignored:no_pending_proposal_natural")
        self.assertEqual(len(self.submits), 2)
