"""Demo B — Mid-Task Modification & Cancellation Workflow (Offline).

Demonstrates how Keil Agent System (K.A.S.) maintains conversation continuity,
preserves pending proposals across progress inquiries, invalidates superseded
revisions when a user modifies requirements, and prevents any write execution
after cancellation.

Scenario:
    The user asks for a 14-day RAG study plan proposal, checks progress,
    shortens the plan to 7 days (creating Revision 2 and invalidating Revision 1),
    and finally cancels the proposal.

Run from the repository root:
    python3 examples/demo_modification_cancel.py
"""

from __future__ import annotations

import pathlib
import sys

EXAMPLES_DIR = pathlib.Path(__file__).resolve().parent
if str(EXAMPLES_DIR) not in sys.path:
    sys.path.insert(0, str(EXAMPLES_DIR))

from _mock_runtime import (  # noqa: E402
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
        "Demo B — Modification & Cancellation Workflow",
        "Scenario: 14-day RAG study plan -> progress check -> 7-day revision -> cancel",
    )

    tmp, harness = make_temp_harness()
    try:
        core = harness.core

        # 1. Create synthetic 14-day RAG planning proposal (read-only planning phase)
        request_vi = (
            "Đọc Calendar và đề xuất kế hoạch học RAG 14 ngày để tạo lịch học mẫu, "
            "chờ tôi duyệt trước khi ghi."
        )
        log_step("USER", f'"{request_vi}"')
        log_step("USER", '(English gloss: "Read Calendar and propose a 14-day RAG study plan for a sample schedule; wait for my approval before writing.")')

        plan_res = harness.send_user_message("demo-b-201", request_vi)
        log_step("CORE", f"handle_discord_message -> {plan_res}")
        verify(plan_res == "readonly_planning_submitted", "Request entered read-only planning (zero writes)")
        verify(len(harness.planning_submissions) == 1, "1 read-only planning submission recorded")
        verify(len(harness.write_executions) == 0, "Zero write executions during planning")

        # Simulated planning agent outputs concrete proposal Rev 1
        rev1_body = (
            "RAG 14-Day Study Plan (Calendar Draft): "
            "Days 1-4 Document Loading & Chunking, "
            "Days 5-9 Embeddings & Vector Retrieval, "
            "Days 10-14 Reranking, Grounded Generation & Evaluation (2099-01-01 to 2099-01-14, 09:00-10:30 UTC+7)"
        )
        harness.deliver_handoff_completion(f"[CONCRETE_PROPOSAL]{rev1_body}[/CONCRETE_PROPOSAL]")
        log_step("MOCK AGENT", "Read-only planner returned 14-day RAG [CONCRETE_PROPOSAL]")

        verify(core.pending_proposal is not None, "ConnectorCore stored pending proposal Rev 1")
        task_id = str(core.pending_proposal["task_id"])
        rev1_id = str(core.pending_proposal.get("proposal_id") or "")
        rev1_msg_id = str(core.pending_proposal.get("discord_id") or "")
        rev1_hash = str(core.pending_proposal.get("sha256") or "")
        rev1_status = core.tasks[task_id]["canonical_status"]
        log_step("CORE", f"Proposal created: task_id={task_id}, proposal_id={rev1_id}, msg_id={rev1_msg_id}")
        log_step("STATE", f"{task_id} -> {rev1_status} (revision={core.pending_proposal['revision']})")
        verify(rev1_status == "WAITING_APPROVAL", "Task entered WAITING_APPROVAL for Rev 1")
        verify(core.pending_proposal["revision"] == 1, "Proposal revision is 1")
        verify("RAG" in core.pending_proposal["orig_user_text"], "Original RAG topic preserved")
        verify(len(harness.write_executions) == 0, "Zero write executions while waiting for approval")

        # 2. Progress inquiry must report status WITHOUT clearing pending proposal
        progress_vi = "Tiến độ hiện tại thế nào?"
        log_step("USER", f'"{progress_vi}"')
        log_step("USER", '(English gloss: "What is the current progress?")')

        prog_res = harness.send_user_message("demo-b-202", progress_vi)
        log_step("CORE", f"handle_discord_message -> {prog_res}")
        verify(prog_res == "status_reported", "Progress inquiry handled locally via status_reported")
        verify(core.pending_proposal is not None, "Pending proposal preserved after progress inquiry")
        verify(core.pending_proposal["sha256"] == rev1_hash, "Rev 1 digest unchanged after progress inquiry")
        verify(core.tasks[task_id]["canonical_status"] == "WAITING_APPROVAL", "Task remains WAITING_APPROVAL")
        verify(len(harness.sent_rooms) == 0, "Progress inquiry triggered zero Discussion Room writes")
        verify(len(harness.write_executions) == 0, "Progress inquiry triggered zero write executions")

        # 3. User modifies requirement: shorten 14-day RAG plan to 7 days
        modify_vi = "Rút xuống 7 ngày cho kế hoạch học RAG này"
        log_step("USER", f'"{modify_vi}"')
        log_step("USER", '(English gloss: "Shorten this RAG study plan down to 7 days")')

        mod_res = harness.send_user_message("demo-b-203", modify_vi)
        log_step("CORE", f"handle_discord_message -> {mod_res}")
        verify(mod_res == "proposal_modification_submitted", "Modification routed to read-only proposal revision")
        verify(rev1_hash in core.executed_hashes, "Superseded Rev 1 hash immediately invalidated")
        verify(len(harness.planning_submissions) == 2, "Modification submitted as read-only planning (revise)")
        verify(
            "RAG" in harness.planning_submissions[-1]["prompt"] and "7 ngày" in harness.planning_submissions[-1]["prompt"],
            "Modification prompt preserved original RAG topic and new 7-day constraint",
        )
        verify(len(harness.write_executions) == 0, "Zero write executions during modification")

        # Simulated planning agent outputs concrete proposal Rev 2
        rev2_body = (
            "RAG 7-Day Intensive Study Plan (Calendar Draft): "
            "Days 1-2 Chunking & Embeddings, "
            "Days 3-4 Vector Retrieval & Hybrid Search, "
            "Days 5-6 Reranking & Prompt Grounding, "
            "Day 7 RAGAS Evaluation (2099-01-01 to 2099-01-07, 09:00-10:30 UTC+7)"
        )
        harness.deliver_handoff_completion(f"[CONCRETE_PROPOSAL]{rev2_body}[/CONCRETE_PROPOSAL]")
        log_step("MOCK AGENT", "Read-only planner returned revised 7-day RAG [CONCRETE_PROPOSAL]")

        verify(core.pending_proposal is not None, "ConnectorCore stored revised proposal Rev 2")
        rev2_id = str(core.pending_proposal.get("proposal_id") or "")
        rev2_msg_id = str(core.pending_proposal.get("discord_id") or "")
        rev2_hash = str(core.pending_proposal.get("sha256") or "")
        log_step("CORE", f"Revised proposal created: proposal_id={rev2_id}, msg_id={rev2_msg_id}")
        log_step("STATE", f"{task_id} -> {core.tasks[task_id]['canonical_status']} (revision={core.pending_proposal['revision']})")
        verify(core.pending_proposal["revision"] == 2, "Proposal revision incremented to 2")
        verify(rev2_id.endswith(":rev2"), f"Proposal ID reflects rev2 ({rev2_id})")
        verify("RAG 7-Day" in core.pending_proposal["text"], "Revised 7-day RAG scope stored")

        # 4. Verify stale Rev 1 approval and unbound confirmation are rejected
        stale_rev1_res = harness.send_user_message(
            "demo-b-204",
            "Tôi xác nhận đề xuất này",
            reply_to_message_id=rev1_msg_id,
        )
        log_step("CORE", f"Stale approval replying to Rev 1 ({rev1_msg_id}) -> {stale_rev1_res}")
        verify(stale_rev1_res == "ignored:stale_reply", "Approval targeting superseded Rev 1 rejected")

        unbound_after_rev2 = harness.send_user_message("demo-b-205", "Tôi xác nhận đề xuất này")
        log_step("CORE", f"Unbound confirmation without reply after Rev 2 -> {unbound_after_rev2}")
        verify(unbound_after_rev2 == "ignored:revision_required", "Unbound confirmation blocked when revision >= 2")
        verify(len(harness.write_executions) == 0, "Zero write executions after rejected approvals")

        # 5. User cancels the pending proposal
        cancel_vi = "Hủy đề xuất này giúp tôi"
        log_step("USER", f'"{cancel_vi}"')
        log_step("USER", '(English gloss: "Please cancel this proposal")')

        cancel_res = harness.send_user_message("demo-b-206", cancel_vi)
        log_step("CORE", f"handle_discord_message -> {cancel_res}")
        final_status = core.tasks[task_id]["canonical_status"]
        log_step("STATE", f"{task_id} -> {final_status}")
        verify(cancel_res == "task_cancelled", "Cancellation accepted by ConnectorCore")
        verify(final_status == "CANCELLED", "Task transitioned to CANCELLED")
        verify(core.pending_proposal is None, "Pending proposal cleared on cancellation")
        verify(rev2_hash in core.executed_hashes, "Cancelled Rev 2 hash invalidated against replay")

        # 6. Verify stale approval after cancellation is rejected and zero write executions occur
        post_cancel_natural = harness.send_user_message(
            "demo-b-207",
            "Tôi xác nhận đề xuất này",
            reply_to_message_id=rev2_msg_id,
        )
        post_cancel_exec = harness.send_user_message("demo-b-208", f"EXECUTE {task_id}")
        log_step("CORE", f"Post-cancel approval attempts -> natural={post_cancel_natural}, explicit={post_cancel_exec}")
        verify(post_cancel_natural == "ignored:target_cancelled", "Natural confirmation on cancelled proposal blocked (ignored:target_cancelled)")
        verify(post_cancel_exec == "ignored:target_cancelled", "Explicit EXECUTE on cancelled task blocked (ignored:target_cancelled)")
        verify(len(harness.write_executions) == 0, "Zero write executions occurred across entire workflow")
        verify(len(guard.violations) == 0, f"Offline audit guard violations == 0 (found {len(guard.violations)})")

        print("-" * 64)
        print("RESULT: PASS")
        print(f"Read-only planning turns: {len(harness.planning_submissions)}")
        print(f"Verified write executions: {len(harness.write_executions)}")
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
