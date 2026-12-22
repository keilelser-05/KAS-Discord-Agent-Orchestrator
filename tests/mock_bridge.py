from __future__ import annotations

import pathlib

import tempfile
import unittest


import connector

HERMES_ROOT = pathlib.Path(__file__).resolve().parent / "fixtures"
POLICY_PATH = HERMES_ROOT / "mock_policy.json"
OWNER_UID = 81000000
CHANNEL_ID = 81000008


def _make_bridge(tmp_dir: pathlib.Path, *, submit_log: list, receipt_queue: list, webhooks: list, sent_rooms: list):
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
            return {"driver_status": {"working": False}}
        if method == "groups.send":
            sent_rooms.append(params or {})
            return {"event": {"event_id": (params or {}).get("event_id", "ev-room")}}
        if method == "groups.events":
            return {"events": []}
        if method == "prompt.receipt":
            return receipt_queue.pop(0) if receipt_queue else {"status": "running"}
        if method == "session.events":
            return {"events": []}
        return {}

    def fake_submit(sub_id, prompt, profile="default", **_kw):
        idx = len(submit_log) + 1
        submit_log.append({"sub_id": sub_id, "prompt": prompt, "profile": profile})
        return {"session_id": f"sess-{idx}", "admission_id": f"adm-{idx}"}

    def fake_webhook(username, avatar, content):
        webhooks.append({"username": username, "content": content})
        return f"wh-{len(webhooks)}"

    return connector.ConnectorCore(cfg, rpc_call=fake_rpc, webhook_send=fake_webhook, handoff_submit=fake_submit)


def _msg(mid: str, text: str, author_id: int = OWNER_UID, channel_id: int = CHANNEL_ID):
    return connector.IncomingMessage(message_id=str(mid), channel_id=channel_id, author_id=author_id, content=text)
