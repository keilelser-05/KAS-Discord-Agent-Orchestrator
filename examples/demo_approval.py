"""Demo A — Human-in-the-Loop Approval Workflow (Offline).

Demonstrates how Keil Agent System (K.A.S.) separates multi-agent discussion
from execution and requires explicit human approval before running any action.

Scenario:
    The user asks the agent group to plan a Machine Learning study roadmap and
    propose concrete review tasks. Non-lead agents cannot trigger execution,
    premature or unauthorized confirmations are rejected, valid confirmation
    triggers exactly one mock execution, and duplicate confirmation is blocked.

Run from the repository root:
    python3 examples/demo_approval.py
"""

from __future__ import annotations

import pathlib
import sys

EXAMPLES_DIR = pathlib.Path(__file__).resolve().parent
if str(EXAMPLES_DIR) not in sys.path:
    sys.path.insert(0, str(EXAMPLES_DIR))

from _mock_runtime import (  # noqa: E402
    DEMO_UNAUTHORIZED_UID,
    OfflineAuditGuard,
    log_step,
    make_temp_harness,
    print_banner,
    verify,
)


def run_demo() -> int:
    guard = OfflineAuditGuard()
    guard.install()

    print_banner(
        "Demo A — Human-in-the-Loop Approval Workflow",
        "Scenario: Machine Learning study plan & review task proposal",
    )

    tmp, harness = make_temp_harness()
    try:
        core = harness.core

        # 1. Synthetic user request (Vietnamese input matches original intent classifier)
        user_request_vi = (
            "Hãy cùng thảo luận xây dựng kế hoạch học Machine Learning "
            "và đề xuất tạo các nhiệm vụ ôn tập."
        )
        log_step("USER", f'"{user_request_vi}"')
        log_step("USER", '(English gloss: "Let us discuss building a Machine Learning study plan and propose review tasks.")')

        route_result = harness.send_user_message("demo-a-101", user_request_vi)
        log_step("CORE", f"handle_discord_message -> {route_result}")
        verify(route_result == "sent", "Request routed to Discussion Room (not executed directly)")
        verify(len(harness.sent_rooms) == 1, "Exactly 1 discussion turn dispatched to mock room")
        verify(len(harness.write_executions) == 0, "Zero executions triggered on initial request")

        disc_event_id = core.active_discussion_event_id
        verify(bool(disc_event_id), f"Active discussion event tracked ({disc_event_id})")

        # 2. Simulated multi-agent discussion (non-lead proposal must be ignored by real core)
        harness.push_room_member_message(
            "luna-chat",
            "L.U.N.A. Chat",
            "Suggested 4 ML focus areas: Linear Regression, Gradient Descent, Regularization, Evaluation.\n"
            "[HANDOFF_PROPOSAL]\nUnauthorized draft from non-lead member.\n[/HANDOFF_PROPOSAL]",
            disc_event_id,
        )
        harness.push_room_member_message(
            "atlas-chat",
            "A.T.L.A.S. Chat",
            "Confirmed weekly study cadence: 4 review tasks with spaced practice checkpoints.",
            disc_event_id,
        )
        core.poll_once()
        log_step("MOCK AGENT", "L.U.N.A. Chat & A.T.L.A.S. Chat contributed discussion inputs")
        verify(core.pending_proposal is None, "Non-lead [HANDOFF_PROPOSAL] ignored by ConnectorCore")

        # 3. Discussion Lead (kir-chat) emits structured proposal
        proposal_text = (
            "Create 4 Machine Learning review tasks in the mock study tracker:\n"
            "1. Linear Regression & Loss Functions\n"
            "2. Gradient Descent Optimization\n"
            "3. Bias-Variance & Regularization\n"
            "4. Cross-Validation & Model Evaluation"
        )
        harness.push_room_member_message(
            "kir-chat",
            "K.I.R. Chat",
            f"Consensus reached.\n[HANDOFF_PROPOSAL]\n{proposal_text}\n[/HANDOFF_PROPOSAL]",
            disc_event_id,
        )
        core.poll_once()
        log_step("MOCK AGENT", "K.I.R. Chat (Discussion Lead) emitted [HANDOFF_PROPOSAL]")
        verify(core.pending_proposal is not None, "ConnectorCore captured lead proposal")
        verify(core.pending_proposal.get("settled") is False, "Proposal is not settled before room.activity=settled")

        # Premature EXECUTE before discussion settlement must be rejected
        early_exec = harness.send_user_message("demo-a-102", "EXECUTE")
        log_step("CORE", f"Premature EXECUTE before settle -> {early_exec}")
        verify(early_exec == "ignored:no_pending_proposal", "Premature EXECUTE blocked before discussion settles")
        verify(len(harness.write_executions) == 0, "Zero executions before settlement")

        # 4. Discussion Room settles -> WAITING_APPROVAL
        harness.push_room_settled(disc_event_id)
        core.poll_once()
        verify(core.pending_proposal is not None and core.pending_proposal.get("settled") is True, "Proposal settled by room.activity")

        task_id = str(core.pending_proposal.get("task_id") or "")
        verify(bool(task_id) and task_id in core.tasks, f"Proposal synced into task registry ({task_id})")
        task_status = core.tasks[task_id]["canonical_status"]
        proposal_msg_id = str(core.pending_proposal.get("discord_id") or "")
        log_step("CORE", f"Proposal bound to task_id={task_id}, message_id={proposal_msg_id}")
        log_step("STATE", f"{task_id} -> {task_status}")

        # 5. Verify WAITING_APPROVAL and zero execution before human confirmation
        verify(task_status == "WAITING_APPROVAL", "Task entered WAITING_APPROVAL")
        verify(bool(proposal_msg_id), "Proposal bound to mock webhook message ID")
        verify(len(harness.write_executions) == 0, "No execution occurred before human confirmation")

        # Unauthorized user attempt must be rejected
        unauth_res = harness.send_user_message(
            "demo-a-103",
            "Tôi xác nhận đề xuất này",
            author_id=DEMO_UNAUTHORIZED_UID,
            reply_to_message_id=proposal_msg_id,
        )
        log_step("CORE", f"Unauthorized approval attempt -> {unauth_res}")
        verify(unauth_res == "ignored:unauthorized", "Unauthorized user confirmation rejected")
        verify(len(harness.write_executions) == 0, "Zero executions after unauthorized attempt")

        # 6. Valid human confirmation bound to proposal message
        confirm_vi = "Tôi xác nhận đề xuất này"
        log_step("USER", f'"{confirm_vi}" (reply_to={proposal_msg_id})')
        log_step("USER", '(English gloss: "I confirm this proposal")')

        approve_res = harness.send_user_message(
            "demo-a-104",
            confirm_vi,
            reply_to_message_id=proposal_msg_id,
        )
        log_step("CORE", f"handle_discord_message -> {approve_res}")
        verify(approve_res == "handoff_submitted", "Valid user confirmation approved and submitted handoff")
        verify(core.pending_proposal is None, "Pending proposal consumed atomically before execution")
        verify(core.active_handoff is not None, "Active handoff registered for polling")
        verify(len(harness.write_executions) == 1, "Exactly 1 mock execution triggered")
        verify(
            "Linear Regression & Loss Functions" in harness.write_executions[0]["prompt"],
            "Frozen proposal payload passed intact into handoff submission",
        )

        # 7. Mock tool execution completes & core delivers result
        mock_result = (
            "[MOCK TOOL RESULT] Created 4 Machine Learning review tasks in offline mock tracker: "
            "ML-01 Linear Regression, ML-02 Gradient Descent, ML-03 Regularization, ML-04 Evaluation."
        )
        log_step("MOCK TOOL", "Simulated execution completed with synthetic task IDs ML-01..ML-04")
        delivered = harness.deliver_handoff_completion(mock_result, outcome="completed")
        log_step("CORE", f"poll_once delivered {delivered} webhook message(s)")

        final_status = core.tasks[task_id]["canonical_status"]
        log_step("STATE", f"{task_id} -> {final_status}")
        verify(final_status == "COMPLETED", "Task transitioned to COMPLETED")
        verify(core.active_handoff is None, "Active handoff cleared after completion")
        verify(
            any("ML-01 Linear Regression" in w["content"] for w in harness.webhooks),
            "Execution result delivered to mock webhook log",
        )

        # 8. Duplicate approval prevention
        dup_natural = harness.send_user_message(
            "demo-a-105",
            confirm_vi,
            reply_to_message_id=proposal_msg_id,
        )
        dup_exec = harness.send_user_message("demo-a-106", "EXECUTE")
        log_step("CORE", f"Duplicate confirmations -> natural={dup_natural}, explicit={dup_exec}")
        verify(dup_natural == "ignored:target_completed", "Duplicate confirmation on completed proposal blocked (ignored:target_completed)")
        verify(dup_exec == "ignored:no_pending_proposal", "Duplicate EXECUTE command blocked")
        verify(len(harness.write_executions) == 1, "Total mock execution count remains exactly 1")
        verify(len(guard.violations) == 0, f"Offline audit guard violations == 0 (found {len(guard.violations)})")

        print("-" * 64)
        print("RESULT: PASS")
        print(f"Verified mock executions: {len(harness.write_executions)}")
        print(f"External actions: {len(guard.violations)}")
        print("=" * 64)
        return 0
    finally:
        tmp.cleanup()


if __name__ == "__main__":
    try:
        raise SystemExit(run_demo())
    except AssertionError:
        print("-" * 64)
        print("RESULT: FAIL")
        print("=" * 64)
        raise SystemExit(1)
