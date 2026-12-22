from __future__ import annotations

import pathlib

import tempfile
import time
import unittest


import connector

HERMES_ROOT = pathlib.Path(__file__).resolve().parent / "fixtures"
POLICY_PATH = HERMES_ROOT / "mock_policy.json"
OWNER_UID = 81000000
CHANNEL_ID = 81000008


def _make_e2e_bridge(
    tmp_dir: pathlib.Path,
    *,
    submit_log: list,
    receipt_queue: list,
    webhooks: list,
    sent_rooms: list,
    room_events_queue: list | None = None,
    cancel_log: list | None = None,
    cancel_responses: list | None = None,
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
    seq_counter = {"n": 100}

    def fake_rpc(method, params=None):
        if method == "groups.state":
            return {"room": {"latest_seq": seq_counter["n"]}, "driver_status": {"working": False}}
        if method == "groups.send":
            sent_rooms.append(params or {})
            return {"event": {"event_id": (params or {}).get("event_id", "ev-room")}}
        if method == "groups.log":
            if room_events_queue:
                evs = list(room_events_queue)
                room_events_queue.clear()
                return {"events": evs}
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
            if cancel_responses:
                resp = cancel_responses.pop(0)
                if isinstance(resp, Exception):
                    raise resp
                return resp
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
    reply_to_message_id: str | None = None,
):
    return connector.IncomingMessage(
        message_id=str(mid),
        channel_id=channel_id,
        author_id=author_id,
        content=text,
        reply_to_message_id=reply_to_message_id,
    )


class TestV331EndToEndLifecycleAndRouting(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.tmp_dir = pathlib.Path(self.tmp.name)
        self.submits: list[dict] = []
        self.receipts: list[dict] = []
        self.hooks: list[dict] = []
        self.rooms: list[dict] = []
        self.room_evs: list[dict] = []
        self.cancels: list[dict] = []
        self.cancel_resps: list = []

    def _bridge(self):
        return _make_e2e_bridge(
            self.tmp_dir,
            submit_log=self.submits,
            receipt_queue=self.receipts,
            webhooks=self.hooks,
            sent_rooms=self.rooms,
            room_events_queue=self.room_evs,
            cancel_log=self.cancels,
            cancel_responses=self.cancel_resps,
        )

    def _finish(self, b, text: str, outcome: str = "completed"):
        self.receipts.append({"status": "terminal", "outcome": outcome, "result": {"final_response": text}})
        return b.poll_once()


    def test_scenario_e1_persistence_reconciliation_and_eviction_safety(self):
        b1 = self._bridge()

        b1._sync_task_state(
            task_id="task:5001", status="awaiting_approval", author_id=OWNER_UID, channel_id=CHANNEL_ID,
            orig_msg_id="5001", orig_user_text="Demo request pending",
            proposal_id="prop:5001:rev1", revision=1, proposal_text="Calendar: Demo 01/01/2099 09:00",
            proposal_sha256="hash-5001", discord_id="wh-5001", expires_at=time.time() + 1800,
        )
        b1._sync_task_state(
            task_id="task:5002", status="awaiting_approval", author_id=OWNER_UID, channel_id=CHANNEL_ID,
            orig_msg_id="5002", orig_user_text="Expired demo request",
            proposal_id="prop:5002:rev1", revision=1, proposal_text="Old",
            proposal_sha256="hash-5002", discord_id="wh-5002", expires_at=time.time() - 60,
        )
        b1._sync_task_state(
            task_id="task:5003", status="executing", author_id=OWNER_UID, channel_id=CHANNEL_ID,
            orig_msg_id="5003", orig_user_text="Unconfirmed demo request",
        )

        for i in range(22):
            b1._sync_task_state(task_id=f"task:done-{i}", status="completed", orig_msg_id=f"d{i}", orig_user_text=f"Task xong {i}")
        self.assertIn("task:5001", b1.tasks, "Active waiting task MUST NOT be evicted by history cap!")
        b1._save_state()


        b2 = self._bridge()
        self.assertEqual(b2.tasks["task:5001"]["canonical_status"], "WAITING_APPROVAL")
        self.assertEqual(b2.tasks["task:5002"]["canonical_status"], "EXPIRED")
        self.assertEqual(b2.tasks["task:5003"]["canonical_status"], "UNCONFIRMED", "Stale RUNNING without execution becomes UNCONFIRMED, not COMPLETED/CANCELLED!")
        self.assertEqual(len(self.submits), 0, "Restart MUST NOT replay executions")


        r_exp = b2.handle_discord_message(_msg("5010", "EXECUTE task:5002"))
        self.assertEqual(r_exp, "ignored:target_expired")

        r_ok = b2.handle_discord_message(_msg("5011", "EXECUTE task:5001"))
        self.assertEqual(r_ok, "handoff_submitted")
