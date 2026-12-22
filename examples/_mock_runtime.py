"""Shared offline mock runtime for K.A.S. (Keil Agent System) demonstrations.

All agent responses, gateway RPC calls, webhook deliveries, and tool executions
here are synthetic in-memory mocks. Routing, state transitions, approval checks,
revision invalidation, and cancellation decisions execute through the real
ConnectorCore implementation in connector.py.
"""

from __future__ import annotations

import pathlib
import sys
import tempfile
from typing import Any

REPO_ROOT = pathlib.Path(__file__).resolve().parent.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

import connector  # noqa: E402

DEMO_CHANNEL_ID = 91000001
DEMO_OWNER_UID = 91000000
DEMO_UNAUTHORIZED_UID = 91000099
DEMO_ROOM_ID = "kas-offline-demo-room"

_BLOCKED_AUDIT_EVENTS = frozenset({
    "socket.connect",
    "socket.bind",
    "socket.getaddrinfo",
    "urllib.Request",
    "http.client.connect",
    "subprocess.Popen",
    "os.system",
    "os.posix_spawn",
    "os.spawn",
})


class OfflineAuditGuard:
    """Best-effort Python audit-hook monitor for offline demos.

    Detects network, subprocess, and unintended ~/.hermes filesystem access
    within the Python interpreter process. Note: this is a runtime guard,
    not an OS-level sandbox.
    """

    def __init__(self) -> None:
        self.violations: list[tuple[str, str]] = []
        self._installed = False

    def install(self) -> None:
        if self._installed:
            return
        self._installed = True

        def _hook(event: str, args: tuple[Any, ...]) -> None:
            if event in _BLOCKED_AUDIT_EVENTS:
                self.violations.append((event, repr(args)[:180]))
            elif event == "open" and args:
                path_str = str(args[0])
                if ".hermes" in path_str:
                    self.violations.append((event, path_str))

        sys.addaudithook(_hook)


class OfflineDemoHarness:
    """In-memory mock harness wiring synthetic callbacks into real ConnectorCore."""

    def __init__(self, tmp_dir: pathlib.Path) -> None:
        self.tmp_dir = tmp_dir
        self.state_path = tmp_dir / "state.json"
        self.mock_workspace = tmp_dir / "mock-workspace"
        self.mock_workspace.mkdir(parents=True, exist_ok=True)
        self.policy_path = REPO_ROOT / "autonomy_policy.example.json"

        self.latest_seq: int = 10
        self.room_events: list[dict[str, Any]] = []
        self.sent_rooms: list[dict[str, Any]] = []
        self.webhooks: list[dict[str, Any]] = []
        self.all_submissions: list[dict[str, Any]] = []
        self.planning_submissions: list[dict[str, Any]] = []
        self.write_executions: list[dict[str, Any]] = []
        self.receipt_queue: list[dict[str, Any]] = []
        self.cancel_calls: list[dict[str, Any]] = []
        self.rpc_log: list[str] = []

        cfg = connector.ConnectorConfig(
            channel_id=DEMO_CHANNEL_ID,
            allowed_user_ids=frozenset({DEMO_OWNER_UID}),
            room_id=DEMO_ROOM_ID,
            webhook_url="",
            bot_token="",
            state_path=self.state_path,
            hermes_home=self.mock_workspace,
            policy_path=self.policy_path,
        )
        self.core = connector.ConnectorCore(
            cfg,
            rpc_call=self._fake_rpc,
            webhook_send=self._fake_webhook,
            handoff_submit=self._fake_handoff_submit,
        )

    def _fake_rpc(self, method: str, params: dict[str, Any] | None = None) -> dict[str, Any]:
        self.rpc_log.append(method)
        p = params or {}
        if method == "groups.state":
            return {"room": {"latest_seq": self.latest_seq}, "driver_status": {"working": False}}
        if method == "groups.send":
            self.sent_rooms.append(p)
            return {"event": {"event_id": p.get("event_id", f"ev-room-{len(self.sent_rooms)}")}}
        if method == "groups.log":
            since = int(p.get("since_seq") or 0)
            return {"events": [e for e in self.room_events if int(e.get("seq") or 0) > since]}
        if method == "groups.stop":
            return {"cancelled": 1}
        if method == "prompt.receipt":
            if self.receipt_queue:
                return self.receipt_queue.pop(0)
            return {"status": "started"}
        if method == "prompt.cancel":
            self.cancel_calls.append(p)
            return {"status": "terminal", "outcome": "cancelled"}
        if method == "session.events.since":
            return {"events": [], "latest_seq": 0}
        return {}

    def _fake_webhook(self, username: str, avatar: str | None, content: str) -> str:
        msg_id = f"mock-wh-{len(self.webhooks) + 1}"
        self.webhooks.append({
            "message_id": msg_id,
            "username": username,
            "content": content,
        })
        return msg_id

    def _fake_handoff_submit(
        self,
        sub_id: str,
        prompt: str,
        profile: str = "default",
        **_kw: Any,
    ) -> dict[str, Any]:
        idx = len(self.all_submissions) + 1
        is_readonly_plan = (
            sub_id.startswith("plan:")
            or sub_id.startswith("modify:")
            or "[READ-ONLY PLANNING PHASE" in prompt
        )
        record = {
            "index": idx,
            "sub_id": sub_id,
            "profile": profile,
            "kind": "readonly_planning" if is_readonly_plan else "write_execution",
            "prompt": prompt,
        }
        self.all_submissions.append(record)
        if is_readonly_plan:
            self.planning_submissions.append(record)
        else:
            self.write_executions.append(record)
        return {
            "session_id": f"mock-sess-{idx}",
            "admission_id": f"mock-adm-{idx}",
            "status": "queued",
        }

    def send_user_message(
        self,
        message_id: str,
        content: str,
        *,
        author_id: int = DEMO_OWNER_UID,
        channel_id: int = DEMO_CHANNEL_ID,
        reply_to_message_id: str | None = None,
    ) -> str:
        msg = connector.IncomingMessage(
            message_id=message_id,
            channel_id=channel_id,
            author_id=author_id,
            content=content,
            reply_to_message_id=reply_to_message_id,
        )
        return self.core.handle_discord_message(msg)

    def push_room_member_message(
        self,
        profile: str,
        display_name: str,
        text: str,
        discussion_event_id: str,
    ) -> int:
        self.latest_seq += 1
        self.room_events.append({
            "seq": self.latest_seq,
            "kind": "message.member",
            "actor": {"profile": profile, "display_name": display_name},
            "payload": {"text": text, "discussion_event_id": discussion_event_id},
        })
        return self.latest_seq

    def push_room_settled(self, discussion_event_id: str) -> int:
        self.latest_seq += 1
        self.room_events.append({
            "seq": self.latest_seq,
            "kind": "room.activity",
            "payload": {
                "discussion_event_id": discussion_event_id,
                "status": "settled",
                "reason_code": "consensus_reached",
            },
        })
        return self.latest_seq

    def deliver_handoff_completion(self, final_response: str, outcome: str = "completed") -> int:
        self.receipt_queue.append({
            "status": "terminal",
            "outcome": outcome,
            "result": {"final_response": final_response},
        })
        return self.core.poll_once()


def print_banner(title: str, subtitle: str) -> None:
    print("=" * 64)
    print("KEIL AGENT SYSTEM (K.A.S.)")
    print(f"{title}")
    print(f"{subtitle}")
    print("=" * 64)
    print("Legend: [CORE]/[STATE]=Real ConnectorCore | [MOCK AGENT]/[MOCK TOOL]=Simulated | [VERIFY]=Real Assertion")
    print("-" * 64)


def log_step(tag: str, message: str) -> None:
    print(f"[{tag:<11}] {message}")


def verify(condition: bool, description: str) -> None:
    if not condition:
        log_step("FAIL", f"Assertion failed: {description}")
        raise AssertionError(description)
    log_step("VERIFY", f"PASS - {description}")


def make_temp_harness() -> tuple[tempfile.TemporaryDirectory[str], OfflineDemoHarness]:
    tmp = tempfile.TemporaryDirectory(prefix="kas_demo_")
    return tmp, OfflineDemoHarness(pathlib.Path(tmp.name))
