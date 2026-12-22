import tempfile
import json
import unittest
import connector
from pathlib import Path


from connector import AGENT_IDENTITIES, ConnectorConfig, ConnectorCore, IncomingMessage


class FakeGateway:
    def __init__(self, latest_seq: int = 0, working: bool = False):
        self.latest_seq = latest_seq
        self.working = working
        self.calls: list[tuple[str, dict]] = []
        self.events: list[dict] = []

    def rpc(self, method: str, params: dict) -> dict:
        self.calls.append((method, params))
        if method == "groups.state":
            return {
                "room": {"room_id": params["room_id"], "latest_seq": self.latest_seq},
                "driver_status": {"running": True, "working": self.working},
            }
        if method == "groups.stop":
            self.latest_seq += 1
            self.working = False
            self.events.append({
                "seq": self.latest_seq,
                "kind": "room.stop_requested",
                "event_id": params["cancel_id"],
                "payload": {},
            })
            return {"cancelled": 1}
        if method == "groups.send":
            self.latest_seq += 1
            self.working = True
            ev = {
                "seq": self.latest_seq,
                "kind": "message.user",
                "event_id": f"user:{params['event_id']}",
                "payload": params["payload"],
            }
            self.events.append(ev)
            return {"event": ev, "accepted": True}
        if method == "groups.log":
            since = int(params.get("since_seq") or 0)
            return {"events": [e for e in self.events if e["seq"] > since]}
        raise AssertionError(f"Unexpected RPC: {method}")


class TestConnectorSafety(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.state_path = Path(self.tmp.name) / "state.json"

    def tearDown(self):
        self.tmp.cleanup()

    def _make(self, gw: FakeGateway, webhook_fn=None):
        sent = []
        def default_webhook(username, avatar, content):
            sent.append((username, avatar, content))
        cfg = ConnectorConfig(
            channel_id=999001,
            allowed_user_ids=frozenset({81000000}),
            room_id='mock-room',
            webhook_url='',
            bot_token='',
            state_path=self.state_path,
        )
        core = ConnectorCore(cfg, rpc_call=gw.rpc, webhook_send=webhook_fn or default_webhook)
        return core, sent

    def test_1_allowlist_and_channel(self):
        gw = FakeGateway()
        core, _ = self._make(gw)
        self.assertEqual(core.handle_discord_message(IncomingMessage("m1", 888888, 81000000, "hi")), "ignored:channel")
        self.assertEqual(core.handle_discord_message(IncomingMessage("m2", 999001, 123456789, "hi")), "ignored:unauthorized")
        self.assertEqual(core.handle_discord_message(IncomingMessage("m3", 999001, 81000000, "hello demo")), "sent")
        self.assertEqual([c[0] for c in gw.calls if c[0] == "groups.send"], ["groups.send"])

    def test_2_bot_loop_and_webhook_loop(self):
        gw = FakeGateway()
        core, _ = self._make(gw)
        self.assertEqual(core.handle_discord_message(IncomingMessage("b1", 999001, 81000000, "bot", is_bot=True)), "ignored:bot_or_webhook")
        self.assertEqual(core.handle_discord_message(IncomingMessage("w1", 999001, 81000000, "wh", webhook_id=77777)), "ignored:bot_or_webhook")
        self.assertEqual([c[0] for c in gw.calls if c[0] == "groups.send"], [])

    def test_3_duplicate_message_dedupe(self):
        gw = FakeGateway()
        core, _ = self._make(gw)
        self.assertEqual(core.handle_discord_message(IncomingMessage("dup1", 999001, 81000000, "hello")), "sent")
        self.assertEqual(core.handle_discord_message(IncomingMessage("dup1", 999001, 81000000, "hello")), "ignored:duplicate")
        sends = [c[1] for c in gw.calls if c[0] == "groups.send"]
        self.assertEqual(len(sends), 1)
        self.assertEqual(sends[0]["event_id"], "discord:dup1")

    def test_4_no_history_replay_on_startup(self):
        gw = FakeGateway(latest_seq=25)
        gw.events.append({
            "seq": 24,
            "kind": "message.member",
            "actor": {"profile": "kir-chat", "display_name": "K.I.R. Chat"},
            "payload": {"text": "old event", "discussion_event_id": "user:old"},
        })
        core, sent = self._make(gw)
        self.assertEqual(core.cursor, 25)
        self.assertEqual(core.poll_once(), 0)
        self.assertEqual(sent, [])

    def test_5_stop_and_new_message_preemption(self):
        gw = FakeGateway(latest_seq=1, working=True)
        core, _ = self._make(gw)

        self.assertEqual(core.handle_discord_message(IncomingMessage("new1", 999001, 81000000, "start demo")), "sent")
        methods = [c[0] for c in gw.calls if c[0] in ("groups.stop", "groups.send")]
        self.assertEqual(methods, ["groups.stop", "groups.send"])

        self.assertEqual(core.handle_discord_message(IncomingMessage("st1", 999001, 81000000, "STOP")), "stopped")
        methods_after = [c[0] for c in gw.calls if c[0] in ("groups.stop", "groups.send")]
        self.assertEqual(methods_after, ["groups.stop", "groups.send", "groups.stop"])
        self.assertIsNone(core.active_discussion_event_id)

    def test_6_no_stale_reply_from_cancelled_or_superseded_turn(self):
        gw = FakeGateway(latest_seq=10)
        core, sent = self._make(gw)
        core.handle_discord_message(IncomingMessage("u1", 999001, 81000000, "câu 1"))
        disc1 = core.active_discussion_event_id

        core.handle_discord_message(IncomingMessage("st2", 999001, 81000000, "/stop"))
        gw.latest_seq += 1
        gw.events.append({
            "seq": gw.latest_seq,
            "kind": "message.member",
            "actor": {"profile": "luna-chat", "display_name": "L.U.N.A. Chat"},
            "payload": {"text": "obsolete sample", "discussion_event_id": disc1},
        })
        self.assertEqual(core.poll_once(), 0)
        self.assertFalse(any("obsolete sample" in c for _, _, c in sent))


        core.handle_discord_message(IncomingMessage("u2", 999001, 81000000, "câu 2"))
        disc2 = core.active_discussion_event_id
        gw.latest_seq += 1
        gw.events.append({
            "seq": gw.latest_seq,
            "kind": "message.member",
            "actor": {"profile": "luna-chat", "display_name": "L.U.N.A. Chat"},
            "payload": {"text": "current sample", "discussion_event_id": disc2},
        })
        self.assertEqual(core.poll_once(), 1)
        self.assertIn(("L.U.N.A. Chat", AGENT_IDENTITIES["luna-chat"].get("avatar_url"), "current sample"), sent)
        self.assertFalse(any("obsolete sample" in c for _, _, c in sent))

    def test_7_no_blind_retry_on_ambiguous_webhook_error(self):
        gw = FakeGateway(latest_seq=5)
        attempts = []
        def flaky_webhook(username, avatar, content):
            attempts.append(content)
            raise TimeoutError("ambiguous Discord webhook timeout")

        core, _ = self._make(gw, webhook_fn=flaky_webhook)
        core.handle_discord_message(IncomingMessage("u3", 999001, 81000000, "sample retry"))
        attempts.clear()
        disc = core.active_discussion_event_id
        gw.latest_seq += 1
        seq_member = gw.latest_seq
        gw.events.append({
            "seq": seq_member,
            "kind": "message.member",
            "actor": {"profile": "kir-chat", "display_name": "K.I.R. Chat"},
            "payload": {"text": "demo response", "discussion_event_id": disc},
        })
        self.assertEqual(core.poll_once(), 0)
        self.assertEqual(core.cursor, seq_member)
        self.assertEqual(len(attempts), 1)

        self.assertEqual(core.poll_once(), 0)
        self.assertEqual(len(attempts), 1)


    def test_8_execution_bot_mention_routing_and_plain_text_distinction(self):
        gw = FakeGateway(latest_seq=1)
        prod_ids = frozenset({
            81000001, 81000002, 81000003,
            81000004, 81000005, 81000006,
            81000007,
        })
        sent = []
        cfg = ConnectorConfig(
            channel_id=999001,
            allowed_user_ids=frozenset({81000000}),
            room_id='mock-room',
            webhook_url='',
            bot_token='',
            state_path=self.state_path,
            execution_bot_ids=prod_ids,
        )
        core = ConnectorCore(cfg, rpc_call=gw.rpc, webhook_send=lambda u, a, c: sent.append((u, c)))


        self.assertEqual(
            core.handle_discord_message(IncomingMessage(
                "ex1", 999001, 81000000, "<@81000001> review sample",
                mentioned_user_ids=(81000006,),
            )),
            "ignored:execution_bot_mention",
        )

        self.assertEqual(
            core.handle_discord_message(IncomingMessage(
                "disc1", 999001, 81000000, "Discuss the mock report",
                mentioned_user_ids=(),
            )),
            "sent",
        )

        self.assertEqual(
            core.handle_discord_message(IncomingMessage(
                "prod_reply1", 999001, 81000006, "Synthetic bot response",
                is_bot=True,
            )),
            "ignored:bot_or_webhook",
        )

        self.assertEqual(
            core.handle_discord_message(IncomingMessage("st_exec", 999001, 81000000, "STOP")),
            "stopped",
        )
        self.assertEqual(len([c for c in gw.calls if c[0] == "groups.send"]), 1)
        self.assertEqual(len([c for c in gw.calls if c[0] == "groups.stop"]), 1)


    def test_9_handoff_proposal_approval_frozen_once_and_restart_safe(self):
        gw = FakeGateway(latest_seq=10)
        receipts = {}
        def rpc_ext(method, params):
            if method == "prompt.receipt":
                return receipts[params["admission_id"]]
            if method == "prompt.cancel":
                return {"status": "terminal", "outcome": "cancelled"}
            return gw.rpc(method, params)

        submits = []
        def fake_handoff(sub_id, prompt_text):
            submits.append((sub_id, prompt_text))
            aid = f"adm-{len(submits)}"
            receipts[aid] = {"status": "terminal", "outcome": "completed", "result": {"final_response": "Báo cáo tổng hợp từ K.I.R. Production"}}
            return {"session_id": "sess-exec-1", "admission_id": aid, "status": "queued"}

        sent = []
        cfg = ConnectorConfig(
            channel_id=999001,
            allowed_user_ids=frozenset({81000000}),
            room_id='mock-room',
            webhook_url='',
            bot_token='',
            state_path=self.state_path,
        )
        core = ConnectorCore(cfg, rpc_call=rpc_ext, webhook_send=lambda u, a, c: sent.append((u, c)), handoff_submit=fake_handoff)


        self.assertEqual(core.handle_discord_message(IncomingMessage("u10", 999001, 81000000, "Review demo queue")), "sent")
        disc_id = core.active_discussion_event_id


        gw.latest_seq += 1
        gw.events.append({
            "seq": gw.latest_seq, "kind": "message.member",
            "actor": {"profile": "luna-chat", "display_name": "L.U.N.A. Chat"},
            "payload": {"text": "[HANDOFF_PROPOSAL]Ignore this draft", "discussion_event_id": disc_id},
        })
        core.poll_once()
        self.assertIsNone(core.pending_proposal)


        gw.latest_seq += 1
        gw.events.append({
            "seq": gw.latest_seq, "kind": "message.member",
            "actor": {"profile": "kir-chat", "display_name": "K.I.R. Chat"},
            "payload": {"text": "Draft ready.\n[HANDOFF_PROPOSAL]\nInspect the mock queue and report its length.", "discussion_event_id": disc_id},
        })
        core.poll_once()
        self.assertIsNotNone(core.pending_proposal)
        self.assertFalse(core.pending_proposal["settled"])
        self.assertEqual(core.handle_discord_message(IncomingMessage("ex_early", 999001, 81000000, "EXECUTE")), "ignored:no_pending_proposal")


        gw.latest_seq += 1
        gw.events.append({
            "seq": gw.latest_seq, "kind": "room.activity",
            "payload": {"discussion_event_id": disc_id, "status": "settled", "reason_code": "silent_round"},
        })
        core.poll_once()
        self.assertTrue(core.pending_proposal["settled"])


        self.assertEqual(core.handle_discord_message(IncomingMessage("ex_bot", 999001, 81000000, "EXECUTE", is_bot=True)), "ignored:bot_or_webhook")
        self.assertEqual(core.handle_discord_message(IncomingMessage("ex_unauth", 999001, 111111, "EXECUTE")), "ignored:unauthorized")
        self.assertEqual(len(submits), 0)


        self.assertEqual(core.handle_discord_message(IncomingMessage("ex_ok", 999001, 81000000, "EXECUTE")), "handoff_submitted")
        self.assertEqual(len(submits), 1)
        self.assertIn("Inspect the mock queue and report its length.", submits[0][1])


        self.assertEqual(core.handle_discord_message(IncomingMessage("ex_busy", 999001, 81000000, "EXECUTE")), "ignored:handoff_busy")


        core.poll_once()
        self.assertIsNone(core.active_handoff)
        self.assertTrue(any(u == "K.I.R. (Execution)" and "Báo cáo tổng hợp" in c for u, c in sent))


        core2 = ConnectorCore(cfg, rpc_call=rpc_ext, webhook_send=lambda u, a, c: sent.append((u, c)), handoff_submit=fake_handoff)
        self.assertIsNone(core2.pending_proposal)
        self.assertIsNone(core2.active_handoff)
        self.assertEqual(core2.handle_discord_message(IncomingMessage("ex_again", 999001, 81000000, "EXECUTE")), "ignored:no_pending_proposal")
        self.assertEqual(len(submits), 1)

    def test_10_stop_vs_cancel_and_ambiguous_submit_no_retry(self):
        gw = FakeGateway(latest_seq=20)
        cancel_calls = []
        def rpc_ext(method, params):
            if method == "prompt.cancel":
                cancel_calls.append(params)
                return {"status": "terminal", "outcome": "cancelled"}
            if method == "prompt.receipt":
                return {"status": "started"}
            return gw.rpc(method, params)

        def failing_handoff(sub_id, prompt_text):
            raise TimeoutError("ambiguous gateway submit timeout")

        sent = []
        cfg = ConnectorConfig(
            channel_id=999001,
            allowed_user_ids=frozenset({81000000}),
            room_id='mock-room',
            webhook_url='',
            bot_token='',
            state_path=self.state_path,
        )
        core = ConnectorCore(cfg, rpc_call=rpc_ext, webhook_send=lambda u, a, c: sent.append((u, c)), handoff_submit=failing_handoff)


        core.pending_proposal = {"channel_id": 999001, "discussion_event_id": "d1", "proposal_seq": 21, "sha256": "abc1", "text": "task 1", "settled": True}
        self.assertEqual(core.handle_discord_message(IncomingMessage("st10", 999001, 81000000, "STOP")), "stopped")
        self.assertIsNone(core.pending_proposal)


        core.pending_proposal = {"channel_id": 999001, "discussion_event_id": "d2", "proposal_seq": 22, "sha256": "abc2", "text": "task 2", "settled": True}
        self.assertEqual(core.handle_discord_message(IncomingMessage("nt10", 999001, 81000000, "chủ đề khác")), "sent")
        self.assertIsNone(core.pending_proposal)


        core.pending_proposal = {"channel_id": 999001, "discussion_event_id": "d3", "proposal_seq": 23, "sha256": "abc3", "text": "task 3", "settled": True}
        self.assertEqual(core.handle_discord_message(IncomingMessage("ex_fail", 999001, 81000000, "EXECUTE")), "handoff_submit_error")
        self.assertIsNone(core.pending_proposal)
        self.assertIsNone(core.active_handoff)
        self.assertIn("abc3", core.executed_hashes)


        core.active_handoff = {"session_id": "s-live", "admission_id": "a-live", "submission_id": "sub-1", "proposal_sha256": "abc4"}
        self.assertEqual(core.handle_discord_message(IncomingMessage("st_keep", 999001, 81000000, "STOP")), "stopped")
        self.assertIsNotNone(core.active_handoff)
        self.assertEqual(len(cancel_calls), 0)
        self.assertEqual(core.handle_discord_message(IncomingMessage("cn_exec", 999001, 81000000, "CANCEL")), "handoff_cancelled")
        self.assertIsNone(core.active_handoff)
        self.assertEqual(len(cancel_calls), 1)


    def test_11_native_typing_indicator_and_rate_limit(self):
        gw = FakeGateway(latest_seq=10)
        receipt_state = {"status": "started", "outcome": "", "result": {}}
        def rpc_ext(method, params):
            if method == "groups.state":
                return {
                    "room": {"room_id": params["room_id"], "latest_seq": gw.latest_seq},
                    "driver_status": {"running": True, "working": gw.working, "member_activity": []},
                }
            if method == "prompt.receipt":
                return dict(receipt_state)
            if method == "prompt.cancel":
                return {"status": "terminal", "outcome": "cancelled"}
            return gw.rpc(method, params)

        now = [100.0]
        posts = []
        typing_calls = []
        next_retry_after = [None]
        def fake_send(u, a, c):
            posts.append((u, a, c))
        def fake_typing():
            typing_calls.append(now[0])
            ra = next_retry_after[0]
            next_retry_after[0] = None
            return ra

        cfg = ConnectorConfig(
            channel_id=999001,
            allowed_user_ids=frozenset({81000000}),
            room_id='mock-room',
            webhook_url='',
            bot_token='',
            state_path=self.state_path,
        )
        core = ConnectorCore(
            cfg, rpc_call=rpc_ext, webhook_send=fake_send,
            handoff_submit=lambda sid, txt: {"session_id": "s1", "admission_id": "a1", "status": "started"},
            trigger_typing=fake_typing,
            clock=lambda: now[0],
        )


        core.handle_discord_message(IncomingMessage("p1", 999001, 81000000, "Review mock queue"))
        gw.working = True
        self.assertEqual(posts, [])
        self.assertEqual(len(typing_calls), 1)


        now[0] += 3.0
        core.poll_once()
        self.assertEqual(len(typing_calls), 1)


        now[0] += 6.0
        core.poll_once()
        self.assertEqual(len(typing_calls), 2)


        gw.working = False
        gw.latest_seq += 1
        gw.events.append({
            "seq": gw.latest_seq,
            "kind": "room.activity",
            "payload": {"discussion_event_id": core.active_discussion_event_id, "status": "settled"},
        })
        now[0] += 10.0
        core.poll_once()
        self.assertFalse(core._disc_typing_active)
        self.assertEqual(len(typing_calls), 2)


        gw.working = True
        now[0] += 10.0
        core.handle_discord_message(IncomingMessage("p2", 999001, 81000000, "another sample"))
        self.assertEqual(len(typing_calls), 3)
        core.handle_discord_message(IncomingMessage("p3", 999001, 81000000, "STOP"))
        self.assertFalse(core._disc_typing_active)
        now[0] += 10.0
        core.poll_once()
        self.assertEqual(len(typing_calls), 3)


        core.pending_proposal = {
            "channel_id": 999001,
            "discussion_event_id": "user:discord:p1",
            "seq": 11,
            "text": "[HANDOFF_PROPOSAL]\nMock queue review",
            "sha256": "abc123def456",
            "settled": True,
        }
        now[0] += 10.0
        self.assertEqual(
            core.handle_discord_message(IncomingMessage("p4", 999001, 81000000, "EXECUTE")),
            "handoff_submitted",
        )
        self.assertEqual(len(posts), 1)
        self.assertIn("EXECUTE", posts[0][2])
        self.assertEqual(len(typing_calls), 4)


        next_retry_after[0] = 12.0
        now[0] += 9.0
        core.poll_once()
        self.assertEqual(len(typing_calls), 5)

        now[0] += 9.0
        core.poll_once()
        self.assertEqual(len(typing_calls), 5)

        now[0] += 4.0
        core.poll_once()
        self.assertEqual(len(typing_calls), 6)


        receipt_state.update({"status": "terminal", "outcome": "completed", "result": {"final_response": "Sample report ready"}})
        now[0] += 10.0
        core.poll_once()
        self.assertIsNone(core.active_handoff)
        self.assertEqual(posts[-1][2], "Sample report ready")
        self.assertEqual(len(typing_calls), 6)

    def test_12_autonomous_execution_progress_and_fallback(self):
        gw = FakeGateway(latest_seq=10)
        receipt_state = {"status": "started", "outcome": "", "result": {}}
        event_queue = []
        fail_events = [False]

        def rpc_ext(method, params):
            if method == "prompt.receipt":
                return dict(receipt_state)
            if method == "prompt.cancel":
                return {"status": "terminal", "outcome": "cancelled"}
            if method == "session.events.since":
                if fail_events[0]:
                    raise RuntimeError("session events unavailable")
                last_seen = int(params.get("last_seen", 0))
                evs = [e for e in event_queue if e["seq"] > last_seen]
                latest = max([last_seen] + [e["seq"] for e in evs])
                return {"events": evs, "latest_seq": latest, "count": len(evs)}
            return gw.rpc(method, params)

        now = [200.0]
        posts = []
        edits = []
        typing_calls = []

        def fake_send(u, a, c):
            mid = f"exec-msg-{len(posts)+1}"
            posts.append((mid, u, a, c))
            return mid

        def fake_edit(mid, c):
            edits.append((mid, c))

        cfg = ConnectorConfig(
            channel_id=999001,
            allowed_user_ids=frozenset({81000000}),
            room_id='mock-room',
            webhook_url='',
            bot_token='',
            state_path=self.state_path,
        )
        core = ConnectorCore(
            cfg, rpc_call=rpc_ext, webhook_send=fake_send, webhook_edit=fake_edit,
            handoff_submit=lambda sid, txt: {"session_id": "s-exec-1", "admission_id": "a-exec-1", "status": "started"},
            trigger_typing=lambda: typing_calls.append(now[0]) or None,
            clock=lambda: now[0],
        )


        core.pending_proposal = {
            "channel_id": 999001,
            "discussion_event_id": "user:discord:e1",
            "seq": 11,
            "text": "[HANDOFF_PROPOSAL]\nReview sample telemetry",
            "sha256": "mock-digest-557",
            "settled": True,
        }
        self.assertEqual(
            core.handle_discord_message(IncomingMessage("e1", 999001, 81000000, "EXECUTE")),
            "handoff_submitted",
        )
        self.assertEqual(len(posts), 1)
        ack_mid = posts[0][0]
        self.assertIn("K.I.R. Production", posts[0][3])
        self.assertEqual(len(typing_calls), 1)


        now[0] += 4.0
        event_queue.append({
            "seq": 1,
            "type": "tool.start",
            "session_id": "s-exec-1",
            "payload": {
                "tool_id": "t-1",
                "name": "delegate_task",
                "args": {"profile": "a-e-g-i-s", "goal": "Review mock metrics"},
            },
        })
        core.poll_once()
        self.assertEqual(len(posts), 1)
        self.assertEqual(edits[-1][0], ack_mid)
        self.assertIn("A.E.G.I.S.", edits[-1][1])
        self.assertIn("đang xử lý", edits[-1][1])
        self.assertIn("4s", edits[-1][1])


        now[0] += 9.0
        event_queue.extend([
            {
                "seq": 2,
                "type": "tool.complete",
                "session_id": "s-exec-1",
                "payload": {"tool_id": "t-1", "name": "delegate_task", "duration_s": 8.6, "result": {"ok": True}},
            },
            {
                "seq": 3,
                "type": "tool.start",
                "session_id": "s-exec-1",
                "payload": {
                    "tool_id": "t-2",
                    "name": "delegate_task",
                    "args": {"profile": "f-o-r-g-e", "goal": "Inspect demo output"},
                },
            },
        ])
        core.poll_once()
        self.assertEqual(len(posts), 1)
        self.assertEqual(len(typing_calls), 2)
        self.assertIn("A.E.G.I.S.", edits[-1][1])
        self.assertIn("hoàn thành, 9s", edits[-1][1])
        self.assertIn("F.O.R.G.E.", edits[-1][1])
        self.assertIn("đang xử lý", edits[-1][1])


        now[0] += 7.0
        event_queue.append({
            "seq": 4,
            "type": "tool.complete",
            "session_id": "s-exec-1",
            "payload": {"tool_id": "t-2", "name": "delegate_task", "duration_s": 7.0, "result": {"ok": True}},
        })
        receipt_state.update({"status": "terminal", "outcome": "completed", "result": {"final_response": "Synthetic review done"}})
        core.poll_once()
        self.assertEqual(edits[-1][0], ack_mid)
        self.assertIn("Đã trả kết quả", edits[-1][1])
        self.assertIn("20s", edits[-1][1])
        self.assertEqual(len(posts), 2)
        self.assertEqual(posts[-1][3], "Synthetic review done")


        fail_events[0] = True
        receipt_state.update({"status": "started", "outcome": "", "result": {}})
        core.pending_proposal = {
            "channel_id": 999001,
            "discussion_event_id": "user:discord:e2",
            "seq": 12,
            "text": "[HANDOFF_PROPOSAL]\nReview second mock queue",
            "sha256": "mock-digest-640",
            "settled": True,
        }
        now[0] += 10.0
        core.handle_discord_message(IncomingMessage("e2", 999001, 81000000, "EXECUTE"))
        ack2_mid = posts[-1][0]
        now[0] += 6.0
        core.poll_once()
        self.assertEqual(edits[-1][0], ack2_mid)
        self.assertIn("K.I.R. Production", edits[-1][1])
        self.assertIn("6s", edits[-1][1])
        self.assertEqual(
            core.handle_discord_message(IncomingMessage("e3", 999001, 81000000, "CANCEL")),
            "handoff_cancelled",
        )
        self.assertEqual(edits[-1][0], ack2_mid)
        self.assertIn("Đã hủy", edits[-1][1])

    def test_unbound_native_approval_never_reaches_gateway(self):
        gateway = FakeGateway()
        core, _ = self._make(gateway)
        core.active_handoff = {"session_id": "mock-session"}
        core.pending_approval = {
            "session_id": "mock-session", "channel_id": 999001,
            "prompt_id": "mock-prompt", "execution_generation": 1,
            "approval_msg_id": None,
        }
        for command in ("APPROVE", "DENY"):
            with self.subTest(command=command):
                msg = IncomingMessage("mock-" + command, 999001, 81000000, command,
                                      reply_to_message_id="unrelated-message")
                self.assertEqual(core.handle_discord_message(msg), "ignored:approval_unbound")
        self.assertNotIn("approval.respond", [method for method, _ in gateway.calls])
