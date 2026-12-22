from __future__ import annotations

import dataclasses
import pathlib
import tempfile
import unittest

import connector
from mock_bridge import CHANNEL_ID, OWNER_UID, _make_bridge, _msg


class TestV331FinalClarification(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.submits: list[dict] = []
        self.receipts: list[dict] = []
        self.hooks: list[dict] = []
        self.rooms: list[dict] = []
        self.b = _make_bridge(
            pathlib.Path(self.tmp.name),
            submit_log=self.submits,
            receipt_queue=self.receipts,
            webhooks=self.hooks,
            sent_rooms=self.rooms,
        )

    def send(self, mid: int | str, text: str, **kw) -> str:
        return self.b.handle_discord_message(dataclasses.replace(_msg(str(mid), text), **kw))

    def finish(self, text: str, outcome: str = "completed") -> None:
        self.receipts.append({"status": "terminal", "outcome": outcome, "result": {"final_response": text}})
        self.b.poll_once()

    def _stage_demo_clarification(self) -> str:
        self.send(
            1001,
            "Tạo Google Docs mẫu kiểm thử",
        )
        self.finish(
            '[CLARIFICATION_NEEDED]Bạn muốn chọn màu nào cho bản mẫu?[/CLARIFICATION_NEEDED]'
        )
        self.assertIsNotNone(self.b.pending_clarification)
        self.assertEqual(self.b.pending_clarification["task_id"], "task:1001")
        return str(self.b.pending_clarification.get("discord_id") or "")


    def test_07_pending_clarification_plus_cancel_request(self):
        self._stage_demo_clarification()
        submits_before = len(self.submits)
        res = self.send(1006, "Hủy nhiệm vụ hiện tại giúp tôi")
        self.assertEqual(res, "task_cancelled")
        self.assertEqual(len(self.submits), submits_before)
        self.assertIsNone(self.b.pending_clarification)
        self.assertEqual(self.b.tasks["task:1001"]["canonical_status"], "CANCELLED")
