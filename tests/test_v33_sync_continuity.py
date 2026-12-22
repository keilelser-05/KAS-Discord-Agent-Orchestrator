from __future__ import annotations

import dataclasses
import hashlib
import json
import pathlib

import tempfile
import time
import unittest
from unittest.mock import Mock


import connector

HERMES_ROOT = pathlib.Path(__file__).resolve().parent / "fixtures"
POLICY_PATH = HERMES_ROOT / "mock_policy.json"
OWNER_UID = 81000000
OTHER_UID = 81000009
CHANNEL_ID = 81000008


def _make_bridge(
    tmp_dir: pathlib.Path,
    *,
    submit_log: list,
    receipt_queue: list,
    webhooks: list,
    sent_rooms: list,
    cancel_log: list | None = None,
    cancel_response: dict | Exception | None = None,
):
    cfg = connector.ConnectorConfig(
        channel_id=CHANNEL_ID,
        allowed_user_ids=frozenset({OWNER_UID}),
        room_id='mock-room',
        webhook_url='',
        bot_token='',
        state_path=tmp_dir / "state.json",
        hermes_home=HERMES_ROOT,
        policy_path=POLICY_PATH,
    )

    def fake_rpc(method, params=None):
        if method == "groups.state":
            return {"room": {"latest_seq": 100}, "driver_status": {"working": False}}
        if method == "groups.send":
            sent_rooms.append(params or {})
            return {"event": {"event_id": (params or {}).get("event_id", "ev-room")}}
        if method == "groups.log":
            return {"events": []}
        if method == "groups.stop":
            return {"cancelled": 1}
        if method == "prompt.receipt":
            if receipt_queue:
                return receipt_queue.pop(0)
            return {"status": "started"}
        if method == "prompt.cancel":
            if cancel_log is not None:
                cancel_log.append(params or {})
            if isinstance(cancel_response, Exception):
                raise cancel_response
            if isinstance(cancel_response, dict):
                return dict(cancel_response)
            return {"status": "terminal", "outcome": "cancelled"}
        if method == "session.events.since":
            return {"events": [], "latest_seq": 0}
        return {}

    def fake_submit(sub_id, prompt, profile="default", **_kw):
        idx = len(submit_log) + 1
        submit_log.append({"sub_id": sub_id, "prompt": prompt, "profile": profile})
        return {"session_id": f"sess-{idx}", "admission_id": f"adm-{idx}"}

    def fake_webhook(username, avatar, content):
        webhooks.append({"username": username, "content": content})
        return f"wh-{len(webhooks)}"

    return connector.ConnectorCore(
        cfg,
        rpc_call=fake_rpc,
        webhook_send=fake_webhook,
        handoff_submit=fake_submit,
    )


def _msg(
    mid: str,
    text: str,
    *,
    author_id: int = OWNER_UID,
    channel_id: int = CHANNEL_ID,
    is_bot: bool = False,
    webhook_id: int | None = None,
    reply_to_message_id: str | None = None,
):
    return connector.IncomingMessage(
        message_id=str(mid),
        channel_id=channel_id,
        author_id=author_id,
        content=text,
        is_bot=is_bot,
        webhook_id=webhook_id,
        reply_to_message_id=reply_to_message_id,
    )


class TestV33TaskStateSyncAndContinuity(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.tmp_dir = pathlib.Path(self.tmp.name)
        self.submits: list[dict] = []
        self.receipts: list[dict] = []
        self.hooks: list[dict] = []
        self.rooms: list[dict] = []
        self.cancels: list[dict] = []

    def _bridge(self, *, cancel_response=None):
        return _make_bridge(
            self.tmp_dir,
            submit_log=self.submits,
            receipt_queue=self.receipts,
            webhooks=self.hooks,
            sent_rooms=self.rooms,
            cancel_log=self.cancels,
            cancel_response=cancel_response,
        )

    def _finish(self, bridge, final_text: str, *, outcome: str = "completed"):
        self.receipts.append({"status": "terminal", "outcome": outcome, "result": {"final_response": final_text}})
        return bridge.poll_once()


    def test_08_approval_wrong_task_id_or_reply_rejected(self):
        b = self._bridge()
        b.handle_discord_message(_msg("801", "Đọc Calendar và đề xuất lịch thử nghiệm cho bản mẫu, chờ tôi duyệt trước khi ghi."))
        self._finish(b, "[CONCRETE_PROPOSAL]Calendar: Demo 01/01/2099 09:00-09:30 UTC+7[/CONCRETE_PROPOSAL]")

        r1 = b.handle_discord_message(_msg("802", "Tôi xác nhận đề xuất này", reply_to_message_id="999999"))
        self.assertEqual(r1, "ignored:stale_reply")

        r2 = b.handle_discord_message(_msg("803", "EXECUTE task:9999"))
        self.assertNotEqual(r2, "handoff_submitted")
        self.assertEqual(len(self.submits), 1)
        self.assertEqual(len(self.rooms), 0)


    def test_09_approval_wrong_revision_missing_reply_rejected_cleanly(self):
        b = self._bridge()
        b.handle_discord_message(_msg("901", "Đọc Calendar và đề xuất lịch thử nghiệm cho bản mẫu, chờ tôi duyệt trước khi ghi."))
        self._finish(b, "[CONCRETE_PROPOSAL]Calendar: Demo 01/01/2099 09:00-09:30 UTC+7[/CONCRETE_PROPOSAL]")
        b.handle_discord_message(_msg("902", "Đổi giờ thành 10:00"))
        self._finish(b, "[CONCRETE_PROPOSAL]Calendar: Demo 01/01/2099 10:00-10:30 UTC+7[/CONCRETE_PROPOSAL]")
        self.assertEqual(b.pending_proposal["revision"], 2)
        rev2_discord_id = b.pending_proposal["discord_id"]

        r_no_reply = b.handle_discord_message(_msg("903", "Tôi xác nhận đề xuất này"))
        self.assertEqual(r_no_reply, "ignored:revision_required")
        self.assertIsNotNone(b.pending_proposal)
        self.assertEqual(len(self.rooms), 0)
        self.assertIn("prop:901:rev2", self.hooks[-1]["content"])

        r_ok = b.handle_discord_message(_msg("904", "Tôi xác nhận đề xuất này", reply_to_message_id=rev2_discord_id))
        self.assertEqual(r_ok, "handoff_submitted")


    def test_10_expired_proposal_rejected(self):
        b = self._bridge()
        b.handle_discord_message(_msg("1001", "Đọc Calendar và đề xuất lịch thử nghiệm cho bản mẫu, chờ tôi duyệt trước khi ghi."))
        self._finish(b, "[CONCRETE_PROPOSAL]Calendar: Demo 01/01/2099 09:00-09:30 UTC+7[/CONCRETE_PROPOSAL]")
        b.pending_proposal["expires_at"] = time.time() - 10
        res = b.handle_discord_message(_msg("1002", "Tôi xác nhận đề xuất này"))
        self.assertEqual(res, "ignored:proposal_expired")
        self.assertEqual(b.tasks["task:1001"]["canonical_status"], "EXPIRED")
        self.assertEqual(len(self.submits), 1)


    def test_11_duplicate_approval_rejected(self):
        b = self._bridge()
        b.handle_discord_message(_msg("1101", "Đọc Calendar và đề xuất lịch thử nghiệm cho bản mẫu, chờ tôi duyệt trước khi ghi."))
        self._finish(b, "[CONCRETE_PROPOSAL]Calendar: Demo 01/01/2099 09:00-09:30 UTC+7[/CONCRETE_PROPOSAL]")
        self.assertEqual(b.handle_discord_message(_msg("1102", "Tôi xác nhận đề xuất này")), "handoff_submitted")
        self._finish(b, "Mock schedule saved")
        self.assertEqual(b.handle_discord_message(_msg("1103", "Tôi xác nhận đề xuất này")), "ignored:no_pending_proposal_natural")
        self.assertEqual(len(self.submits), 2)


    def test_12_bot_and_unauthorized_approval_rejected(self):
        b = self._bridge()
        b.handle_discord_message(_msg("1201", "Đọc Calendar và đề xuất lịch thử nghiệm cho bản mẫu, chờ tôi duyệt trước khi ghi."))
        self._finish(b, "[CONCRETE_PROPOSAL]Calendar: Demo 01/01/2099 09:00-09:30 UTC+7[/CONCRETE_PROPOSAL]")
        self.assertEqual(b.handle_discord_message(_msg("1202", "EXECUTE", is_bot=True)), "ignored:bot_or_webhook")
        self.assertEqual(b.handle_discord_message(_msg("1203", "Đồng ý", webhook_id=888)), "ignored:bot_or_webhook")
        self.assertEqual(b.handle_discord_message(_msg("1204", "EXECUTE", author_id=OTHER_UID)), "ignored:unauthorized")
        self.assertIsNotNone(b.pending_proposal)
        self.assertEqual(len(self.submits), 1)


    def test_13_cancel_pending_approval_natural_vietnamese(self):
        b = self._bridge()
        b.handle_discord_message(_msg("1301", "Đọc Calendar và đề xuất lịch thử nghiệm cho bản mẫu, chờ tôi duyệt trước khi ghi."))
        self._finish(b, "[CONCRETE_PROPOSAL]Calendar: Demo 01/01/2099 09:00-09:30 UTC+7[/CONCRETE_PROPOSAL]")
        old_hash = b.pending_proposal["sha256"]
        res = b.handle_discord_message(_msg("1302", "Hủy đề xuất này giúp tôi"))
        self.assertEqual(res, "task_cancelled")
        self.assertIsNone(b.pending_proposal)
        self.assertIn(old_hash, b.executed_hashes)
        self.assertEqual(b.tasks["task:1301"]["canonical_status"], "CANCELLED")
        self.assertIn("CANCELLED", self.hooks[-1]["content"])
        self.assertEqual(len(self.rooms), 0)


    def test_14_cancel_pending_clarification(self):
        b = self._bridge()
        b.handle_discord_message(_msg("1401", "Tạo Google Docs mẫu kiểm thử"))
        self._finish(b, "[CLARIFICATION_NEEDED]Bạn muốn chọn màu nào cho bản mẫu?[/CLARIFICATION_NEEDED]")
        self.assertIsNotNone(b.pending_clarification)
        res = b.handle_discord_message(_msg("1402", "Hủy nhiệm vụ hiện tại"))
        self.assertEqual(res, "task_cancelled")
        self.assertIsNone(b.pending_clarification)
        self.assertEqual(b.tasks["task:1401"]["canonical_status"], "CANCELLED")


    def test_15_cancel_running_task_outcomes(self):

        b1 = self._bridge(cancel_response={"status": "terminal", "outcome": "cancelled"})
        b1.handle_discord_message(_msg("1501", "Tạo Todoist task mẫu kiểm thử"))
        self.assertEqual(b1.handle_discord_message(_msg("1502", "Hủy nhiệm vụ hiện tại")), "handoff_cancelled")
        self.assertIsNone(b1.active_handoff)
        self.assertEqual(b1.tasks["task:1501"]["canonical_status"], "CANCELLED")
        self.assertIn("CANCELLED", self.hooks[-1]["content"])


        b2 = self._bridge(cancel_response={"status": "started", "outcome": "cancelling"})
        b2.handle_discord_message(_msg("1511", "Tạo Todoist task mẫu kiểm thử"))
        self.assertEqual(b2.handle_discord_message(_msg("1512", "Dừng công việc hiện tại")), "handoff_cancel_requested")
        self.assertEqual(b2.tasks["task:1511"]["canonical_status"], "CANCEL_REQUESTED")
        self.assertIn("CANCEL_REQUESTED", self.hooks[-1]["content"])


        b3 = self._bridge(cancel_response={"status": "terminal", "outcome": "completed"})
        b3.handle_discord_message(_msg("1521", "Tạo Todoist task mẫu kiểm thử"))
        self.assertEqual(b3.handle_discord_message(_msg("1522", "Hủy nhiệm vụ hiện tại")), "cancel_already_completed")
        self.assertIn("ALREADY_COMPLETED", self.hooks[-1]["content"])


        b4 = self._bridge(cancel_response=RuntimeError("rpc down"))
        b4.handle_discord_message(_msg("1531", "Tạo Todoist task mẫu kiểm thử"))
        self.assertEqual(b4.handle_discord_message(_msg("1532", "Hủy nhiệm vụ hiện tại")), "handoff_cancel_error")
        self.assertIn("CANCELLATION_UNCONFIRMED", self.hooks[-1]["content"])


    def test_16_late_completion_after_cancel_ignored(self):
        b = self._bridge(cancel_response={"status": "started", "outcome": "cancelling"})
        b.handle_discord_message(_msg("1601", "Đọc Calendar và đề xuất lịch thử nghiệm cho bản mẫu, chờ tôi duyệt trước khi ghi."))
        b.handle_discord_message(_msg("1602", "Hủy nhiệm vụ hiện tại"))
        self.assertTrue(b.active_handoff["discard_result"])

        sent = self._finish(b, "[CONCRETE_PROPOSAL]Calendar: Demo 01/01/2099 09:00-09:30 UTC+7[/CONCRETE_PROPOSAL]")
        self.assertEqual(sent, 0)
        self.assertIsNone(b.pending_proposal)


    def test_17_out_of_order_completion_does_not_overwrite_newer_state(self):
        b = self._bridge()
        b._sync_task_state(task_id="task:1701", status="cancelled", orig_msg_id="1701", orig_user_text="old demo", force=True)

        b._sync_task_state(task_id="task:1701", status="completed", orig_msg_id="1701", orig_user_text="old demo")
        self.assertEqual(b.tasks["task:1701"]["canonical_status"], "CANCELLED")


    def test_18_restart_does_not_replay_tasks(self):
        b1 = self._bridge()
        b1.handle_discord_message(_msg("1801", "Đọc Calendar và đề xuất lịch thử nghiệm cho bản mẫu, chờ tôi duyệt trước khi ghi."))
        self._finish(b1, "[CONCRETE_PROPOSAL]Calendar: Demo 01/01/2099 09:00-09:30 UTC+7[/CONCRETE_PROPOSAL]")
        b1.handle_discord_message(_msg("1802", "Hủy nhiệm vụ hiện tại"))
        submits_before = len(self.submits)

        b2 = self._bridge()
        b2.poll_once()
        self.assertEqual(len(self.submits), submits_before, "Restart MUST NOT replay tasks")
        self.assertEqual(b2.tasks["task:1801"]["canonical_status"], "CANCELLED")
        self.assertIsNone(b2.pending_proposal)


    def test_24_no_bot_loop(self):
        b = self._bridge()
        self.assertEqual(b.handle_discord_message(_msg("2401", "Bot synthetic confirmation", is_bot=True)), "ignored:bot_or_webhook")
        self.assertEqual(b.handle_discord_message(_msg("2402", "Webhook demo input", webhook_id=12345)), "ignored:bot_or_webhook")
        self.assertEqual(len(self.rooms), 0)
        self.assertEqual(len(self.submits), 0)


    def test_27_ordinary_conversation_not_approval(self):
        for phrase in [
            "Chào buổi sáng, bạn khỏe không?",
            "Hôm nay có gì mới?",
            "Giải thích cách làm một mô hình giấy.",
            "Hãy kể chuyện về một người máy nhỏ.",
        ]:
            self.assertFalse(connector._is_natural_confirmation(phrase), f"False confirmation: {phrase}")
            self.assertFalse(connector._is_cancel_request(phrase), f"False cancel: {phrase}")


    def test_28_progress_inquiry_triggers_zero_writes(self):
        b = self._bridge()
        b._sync_task_state(task_id="task:2801", status="completed", orig_msg_id="2801", orig_user_text="Demo plan", summary="Xong")
        for idx, q in enumerate([
            "Tiến độ hiện tại thế nào?",
            "Tình hình công việc đến đâu rồi?",
            "Báo cáo tiến độ giúp tôi",
        ], 1):
            res = b.handle_discord_message(_msg(f"281{idx}", q))
            self.assertEqual(res, "status_reported")
        self.assertEqual(len(self.submits), 0)
        self.assertEqual(len(self.rooms), 0)
