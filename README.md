# Keil Agent System (K.A.S.)

**Discord Multi-Agent Orchestrator**

![Python 3.12 Tested](https://img.shields.io/badge/Python-3.12%20tested-blue)
![Offline Tests](https://img.shields.io/badge/Offline%20Tests-41%20passed-brightgreen)
![Dependencies](https://img.shields.io/badge/Dependencies-Standard%20Library%20Only-informational)
![Status](https://img.shields.io/badge/Status-Preserved%20Research%20Prototype-lightgrey)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

A preserved multi-agent research prototype exploring stateful orchestration, discussion-to-execution separation, human-in-the-loop approvals, and conversational task continuity on top of Hermes Agent primitives.

## Overview

**Keil Agent System (K.A.S.)** is a sanitized, offline-reproducible snapshot of a custom orchestration layer (`ConnectorCore`) originally built to coordinate a group of specialized AI agents inside Discord on top of Hermes Agent's Native Groups API.

This repository preserves the core orchestration state machine (`connector.py`, 5,079 LOC, 33 `ConnectorCore` methods), an offline regression test suite (41 tests), and two runnable offline demonstrations that execute through the real orchestration logic using only the Python standard library.

**Intentionally excluded from this archive:**

- Live Discord gateway client, bot startup code, and HTTP webhook transport.
- Live Hermes Gateway runtime, personal agent profiles, and autonomy policies.
- External tool integrations (calendar, task trackers, document APIs, desktop automation) and credentials.

## Quick Start

No `pip install`, API keys, internet connection (after cloning), or Hermes installation is required. Verified environments:

- Python 3.11.9 on Windows
- Python 3.12.3 on Ubuntu
- Python 3.12.16 in an independent environment

Clone the repository and run the offline demonstrations and regression suite from the repository root:

```bash
git clone https://github.com/keilelser-05/KAS-Discord-Agent-Orchestrator.git
cd KAS-Discord-Agent-Orchestrator

# Run Demo A: Human-in-the-Loop Approval
python3 -B examples/demo_approval.py

# Run Demo B: Task Modification and Cancellation
python3 -B examples/demo_modification_cancel.py

# Run all 41 offline regression tests
python3 -B -m unittest discover -s tests -v

# Optional: verify execution without site-packages
python3 -B -S -m unittest discover -s tests -v
```

On Windows, use `python -B ...` (with `PYTHONUTF8=1` if your terminal encoding is not UTF-8). The `-B` flag avoids writing `__pycache__` bytecode files into the working tree.

## Motivation

Running multiple collaborating AI agents in a single chat channel exposes recurring coordination failure modes that stateless prompt chaining does not handle reliably:

- **Discussion vs. execution leakage:** Agents debating a plan should not trigger write operations before a user confirms a concrete proposal.
- **Context loss across turns:** Moving from multi-agent discussion to execution or clarification can drop the original user goal and constraints.
- **Pending-task interference:** A simple progress inquiry ("What is the current progress?") can accidentally overwrite or discard a waiting proposal.
- **Mid-task revisions and stale approvals:** When a user modifies a draft plan (for example, shortening a 14-day plan to 7 days), approving the earlier revision must fail closed.
- **Duplicate execution and late results:** Repeated confirmations, restarts, or delayed worker completions after cancellation must not cause duplicate or ghost side effects.

## Key Features

| Feature | Purpose | Verification |
|---|---|---|
| Discussion & Execution Separation | Routes planning to a discussion room and accepts `[HANDOFF_PROPOSAL]` only from the designated discussion lead (`kir-chat`). | Tested & mock verified (`demo_approval.py`, `test_connector.py`) |
| Human-in-the-Loop Approval Gate | Holds proposals in `WAITING_APPROVAL` with message-ID binding, 30-minute TTL, authorization checks, and fail-closed `APPROVE`/`DENY` reply verification. | Tested & mock verified (`demo_approval.py`, `test_phase3_regressions.py`) |
| Mid-Task Modification & Revision Safety | Converts modifications into read-only planning turns, increments proposal revisions (`rev1` -> `rev2`), and invalidates superseded proposal hashes. | Tested & mock verified (`demo_modification_cancel.py`, `test_v33_sync_continuity.py`) |
| Progress Tracking Continuity | Answers progress inquiries directly from the `ConnectorCore.tasks` registry without clearing pending proposals or issuing writes. | Tested & mock verified (`demo_modification_cancel.py`, `test_v32_continuity.py`) |
| Cancellation & Late-Result Suppression | Cancels pending or running tasks, records `CANCELLED` / `CANCEL_REQUESTED`, and discards delayed worker completions. | Tested & mock verified (`demo_modification_cancel.py`, `test_v33_sync_continuity.py`) |
| Clarification Resume | Parks or resumes `[CLARIFICATION_NEEDED]` rounds (up to 2 rounds) while preserving original task context. | Tested (`test_phase3_regressions.py`, `test_v331_final_clarification.py`) |
| Closed-Loop Review Feedback | Feeds verified execution output back to the discussion room as a read-only review turn (`groups.send`). | Tested with mock RPC (`test_phase3_regressions.py`); bounded product-evidence refinement verified statically |
| Restart Recovery & Deduplication | Persists atomic JSON state (`state.json`), prevents history replay, reconciles stale states, and tracks executed proposal SHA-256 digests. | Tested (`test_v331_lifecycle_routing.py`, `test_phase3_regressions.py`) |

## Architecture Overview

In the historical live setup, Discord messages entered through a Discord client adapter and `ConnectorCore` communicated with a local Hermes Gateway over RPC and Discord webhooks over HTTP. In this preserved offline repository, the live adapters are removed and `ConnectorCore` receives injected mock callbacks (`rpc_call`, `webhook_send`, `handoff_submit`) through dependency injection.

```mermaid
flowchart TD
    U["Synthetic User Input (IncomingMessage)"] --> R["ConnectorCore.handle_discord_message"]
    R -->|"Discussion Request"| D["Mock Discussion Room (groups.send / groups.log)"]
    R -->|"Read-Only Planning / Modification"| P["Mock Planner (handoff_submit: readonly_planning)"]
    R -->|"Progress Inquiry"| T["Task Registry (ConnectorCore.tasks)"]
    R -->|"Approval / Revision / Cancel"| G["Approval Gate & Guardrails"]

    D -->|"Lead [HANDOFF_PROPOSAL] + settled"| G
    P -->|"[CONCRETE_PROPOSAL]"| G
    G --> T
    G -->|"Validated Confirmation"| H["Handoff Dispatcher (handoff_submit)"]
    H --> M["Mock Gateway & Tool Execution (prompt.receipt)"]
    M -->|"ConnectorCore.poll_once"| W["Mock Webhook Delivery & State Persistence"]
```

For full architectural details—including the historical vs. offline diagrams, sequence diagram, and task state machine—see [docs/architecture.md](docs/architecture.md).

## Demonstrations

Both demos instantiate the real `ConnectorCore` class, wire in-memory mocks from `examples/_mock_runtime.py`, run real assertions on every state transition, and return a non-zero exit code if any verification fails. Because the preserved intent classifier uses Vietnamese-oriented patterns, user utterances remain in Vietnamese with English glosses printed alongside them.

### Demo A — Human-in-the-Loop Approval

- **Scenario:** A user asks the agent group to plan a Machine Learning study roadmap and propose four review tasks.
- **Verified behavior:** Non-lead proposals are ignored; premature `EXECUTE` before room settlement and unauthorized approvals are rejected; valid reply-bound confirmation triggers exactly one mock execution; duplicate confirmations are blocked (`ignored:target_completed`).
- **Command:** `python3 -B examples/demo_approval.py`

<details>
<summary>Actual terminal output (excerpt — intermediate verification lines omitted for brevity)</summary>

```text
================================================================
KEIL AGENT SYSTEM (K.A.S.)
Demo A — Human-in-the-Loop Approval Workflow
Scenario: Machine Learning study plan & review task proposal
================================================================
[USER       ] "Hãy cùng thảo luận xây dựng kế hoạch học Machine Learning và đề xuất tạo các nhiệm vụ ôn tập."
[CORE       ] handle_discord_message -> sent
[MOCK AGENT ] L.U.N.A. Chat & A.T.L.A.S. Chat contributed discussion inputs
[VERIFY     ] PASS - Non-lead [HANDOFF_PROPOSAL] ignored by ConnectorCore
[MOCK AGENT ] K.I.R. Chat (Discussion Lead) emitted [HANDOFF_PROPOSAL]
[CORE       ] Premature EXECUTE before settle -> ignored:no_pending_proposal
[STATE      ] task:seq-13 -> WAITING_APPROVAL
[CORE       ] Unauthorized approval attempt -> ignored:unauthorized
[USER       ] "Tôi xác nhận đề xuất này" (reply_to=mock-wh-3)
[CORE       ] handle_discord_message -> handoff_submitted
[MOCK TOOL  ] Simulated execution completed with synthetic task IDs ML-01..ML-04
[STATE      ] task:seq-13 -> COMPLETED
[CORE       ] Duplicate confirmations -> natural=ignored:target_completed, explicit=ignored:no_pending_proposal
----------------------------------------------------------------
RESULT: PASS
Verified mock executions: 1
External actions: 0
================================================================
```

</details>

### Demo B — Task Modification and Cancellation

- **Scenario:** A user requests a 14-day RAG study plan proposal, checks progress, shortens the plan to 7 days (`rev2`), and cancels the task.
- **Verified behavior:** Progress inquiry preserves Rev 1 without writes; modification invalidates Rev 1's SHA-256 digest and increments to `rev2`; stale replies targeting Rev 1 (`ignored:stale_reply`) and unbound confirmations (`ignored:revision_required`) are rejected; cancellation invalidates Rev 2 and blocks post-cancel approvals (`ignored:target_cancelled`) with zero write executions.
- **Command:** `python3 -B examples/demo_modification_cancel.py`

<details>
<summary>Actual terminal output (excerpt — intermediate verification lines omitted for brevity)</summary>

```text
================================================================
KEIL AGENT SYSTEM (K.A.S.)
Demo B — Modification & Cancellation Workflow
Scenario: 14-day RAG study plan -> progress check -> 7-day revision -> cancel
================================================================
[USER       ] "Đọc Calendar và đề xuất kế hoạch học RAG 14 ngày để tạo lịch học mẫu, chờ tôi duyệt trước khi ghi."
[CORE       ] handle_discord_message -> readonly_planning_submitted
[STATE      ] task:demo-b-201 -> WAITING_APPROVAL (revision=1)
[USER       ] "Tiến độ hiện tại thế nào?"
[CORE       ] handle_discord_message -> status_reported
[USER       ] "Rút xuống 7 ngày cho kế hoạch học RAG này"
[CORE       ] handle_discord_message -> proposal_modification_submitted
[STATE      ] task:demo-b-201 -> WAITING_APPROVAL (revision=2)
[CORE       ] Stale approval replying to Rev 1 (mock-wh-2) -> ignored:stale_reply
[CORE       ] Unbound confirmation without reply after Rev 2 -> ignored:revision_required
[USER       ] "Hủy đề xuất này giúp tôi"
[STATE      ] task:demo-b-201 -> CANCELLED
[CORE       ] Post-cancel approval attempts -> natural=ignored:target_cancelled, explicit=ignored:target_cancelled
----------------------------------------------------------------
RESULT: PASS
Read-only planning turns: 2
Verified write executions: 0
External actions: 0
================================================================
```

</details>

## Real vs. Simulated Components

| Component | Implementation | Status |
|---|---|---|
| `ConnectorCore` State Machine | `connector.py` (33 methods, deterministic routing and state reconciliation) | `REAL CORE LOGIC` |
| Approval Validation & Anti-Replay | Reply-ID binding, TTL checks, SHA-256 `executed_hashes` guard in `connector.py` | `REAL CORE LOGIC` |
| Task State Transitions & Registry | `CANONICAL_TASK_STATUS`, `_sync_task_state`, `_reconcile_task_states` | `REAL CORE LOGIC` |
| Proposal Revision & Cancellation | `_is_task_modification`, `_handle_cancel_request`, stale revision rejection | `REAL CORE LOGIC` |
| Duplicate & Loop Prevention | `_remember_message_id` ring buffer, bot/webhook filters | `REAL CORE LOGIC` |
| Closed-Loop Bounded Refinement | Review callback tested; file-based product-evidence refinement not live-tested | `PARTIALLY VERIFIED` |
| Multi-Agent Discussion Responses | Scripted synthetic events pushed to `groups.log` in `examples/` and `tests/` | `SIMULATED` |
| Hermes Gateway RPC & Handoff Runtime | In-memory fake callbacks (`_fake_rpc`, `_fake_handoff_submit`) | `SIMULATED` |
| Webhook Delivery & External Tools | In-memory recorder returning synthetic message IDs (`mock-wh-*`) | `SIMULATED` |
| Live Discord Adapter & Production Tools | Removed during archival sanitization | `EXCLUDED` |

## Testing

The historical production codebase contained 188 test methods across 10 files, many tied to live integration fixtures. During archival sanitization, those environment-coupled tests were excluded and replaced by a self-contained suite of **41 offline regression tests** across 6 test files in `tests/`:

- **Verified environment:** Python 3.12.3 (standard library only, tested with `-B` and `-B -S`).
- **Covered areas:** allowlist/channel guards, bot-loop prevention, deduplication, discussion-to-execution separation, native `APPROVE`/`DENY` reply binding, proposal expiration, stale revision rejection, clarification resume/cancel, progress inquiries, cancellation outcomes, late-result suppression, closed-loop review feedback, and restart recovery.
- **Limit of mock testing:** Passing 41 offline tests verifies `ConnectorCore`'s deterministic logic against synthetic inputs; it does not measure full code coverage or validate live Discord/Hermes network behavior.

## Known Limitations

- **Vietnamese-oriented regex routing:** Natural-language confirmation, progress, modification, and cancellation classifiers rely on narrow Vietnamese regex patterns and do not generalize to arbitrary phrasing or English sentences.
- **Schedule validation constraints:** Schedule-related concrete proposals require explicit `HH:MM` time tokens (enforced by `_schedule_problem`); otherwise `ConnectorCore` converts them into clarification prompts.
- **Mocked agent and tool behavior:** No LLM inference, real multi-agent reasoning, or real external side effects occur in this repository.
- **No live adapters:** Live Discord gateway handling, webhook HTTP transport, and Hermes runtime integration are excluded.
- **Best-effort runtime guard:** `examples/_mock_runtime.py` installs a Python `sys.addaudithook` monitor to catch unexpected network or subprocess events, which is an in-process check rather than an OS-level sandbox.
- **Offline tests do not imply live deployment readiness:** This archive demonstrates preserved orchestration mechanics rather than a deployable service.

## Project Status

- **Preserved research prototype:** Technical feature development is frozen, with no commitment to active feature releases.
- **Offline demonstrations:** Core routing, state management, approval validation, revision invalidation, and cancellation run through the real `ConnectorCore` orchestration logic, while agent responses, gateway RPCs, and tool executions are simulated.
- **No live production adapters:** Live Discord, Hermes Gateway, and external tool integrations are excluded.
- For the architectural trade-offs and the decision to freeze custom orchestration in favor of Hermes Native Groups, see [docs/lessons-learned.md](docs/lessons-learned.md).

## Documentation

- [docs/architecture.md](docs/architecture.md) — Historical vs. offline architecture, `ConnectorCore` design, sequence diagrams, and canonical task state machine.
- [docs/lessons-learned.md](docs/lessons-learned.md) — Engineering case study on scaling deterministic orchestration vs. upstream native capabilities.
- [SECURITY.md](SECURITY.md) — Offline security boundaries, sanitization scope, and reporting guidance.

## Acknowledgements

Keil Agent System was developed as an independent custom orchestration experiment built around the public RPC and Native Groups concepts of [Hermes Agent](https://github.com/NousResearch/hermes-agent) by Nous Research (MIT License; reference version `v0.23.6`, commit `a6d60eda2a`). Upstream Hermes Agent remains the work of Nous Research; this repository contains only the custom connector layer, offline regression suite, and mock demonstrations and is neither affiliated with nor endorsed by Nous Research.

## License

This project is licensed under the MIT License. See [LICENSE](LICENSE) for details.

Upstream [Hermes Agent](https://github.com/NousResearch/hermes-agent) (referenced at `v0.23.6`, commit `a6d60eda2a`) is licensed separately under the MIT License by Nous Research; no upstream source code is redistributed in this repository.
