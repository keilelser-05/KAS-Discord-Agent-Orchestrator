# Architecture — Keil Agent System (K.A.S.)

This document explains the design of `ConnectorCore` in `connector.py`, comparing the historical live deployment with the preserved offline architecture distributed in this repository. All class names, method names, and task states referenced below correspond directly to the current `connector.py` implementation.

## 1. System Design Goals

Keil Agent System was built to explore whether a deterministic Python state machine sitting between a chat interface and an agent runtime could enforce strict operational safety without modifying upstream agent internals. Its primary design goals were:

- Separate multi-agent brainstorming from side-effecting tool execution.
- Require explicit, revision-aware human approval before write operations.
- Maintain task continuity across multi-turn conversations, progress questions, clarifications, and mid-task edits.
- Prevent duplicate executions, bot feedback loops, and stale/late worker overwrites.
- Keep orchestration logic testable offline through dependency injection.

## 2. Historical Production Architecture

In the original live deployment, `ConnectorCore` operated as a bridge between Discord and a local Hermes Agent Gateway. Discord users interacted with multiple chat personas in a single channel; a discussion room coordinated read-only brainstorming, while a separate execution profile handled approved tool calls.

```mermaid
flowchart TD
    User["Human User in Discord"] --> Adapter["Discord Bot Adapter (Excluded)"]
    Adapter -->|"IncomingMessage"| Core["ConnectorCore (connector.py)"]
    Core -->|"groups.send / groups.log"| Room["Hermes Native Discussion Room (Excluded)"]
    Core -->|"Webhook HTTP POST/PATCH (Excluded)"| User
    Core -->|"Validated Handoff"| Exec["Hermes Execution Session (Excluded)"]
    Exec -->|"Tool Calls"| Tools["External Tools (Excluded)"]
    Exec -->|"prompt.receipt / session.events"| Core
    Core <-->|"Atomic JSON"| State["state.json"]
```

Live transport adapters (Discord gateway client, HTTP webhook client, credential setup utilities, and live autonomy policies) were intentionally removed during Phase 2 archival sanitization.

## 3. Current Offline Architecture

In this preserved repository, `ConnectorCore` remains intact (33 methods), while all external boundaries are replaced by deterministic in-memory callbacks provided by `tests/mock_bridge.py` or `examples/_mock_runtime.py`.

```mermaid
flowchart TD
    Driver["Demo Script or Unit Test"] -->|"IncomingMessage"| Core["ConnectorCore (Real Logic)"]
    Core <-->|"rpc_call"| MockRPC["In-Memory Mock Gateway RPC"]
    Core -->|"webhook_send / webhook_edit"| MockWH["Mock Webhook Recorder"]
    Core -->|"handoff_submit"| MockExec["Mock Planner & Tool Executor"]
    Core <-->|"Atomic JSON"| TmpState["Temporary state.json (Auto-Cleaned)"]
    Policy["autonomy_policy.example.json / mock_policy.json"] -->|"Read-Only"| Core
```

## 4. `ConnectorCore` Responsibilities

`connector.py` defines three top-level classes:

- `IncomingMessage` (frozen dataclass): normalized chat message carrying `message_id`, `channel_id`, `author_id`, `content`, `is_bot`, `webhook_id`, `mentioned_user_ids`, and `reply_to_message_id`.
- `ConnectorConfig` (frozen dataclass): channel and allowlist IDs, `room_id`, `state_path`, `hermes_home` (defaulting to `Path("mock-workspace")`), optional `policy_path`, and polling settings.
- `ConnectorCore`: stateful orchestrator exposing two primary entry points:
  - `handle_discord_message(msg: IncomingMessage) -> str` for synchronous user-message routing and command handling.
  - `poll_once() -> int` for polling discussion room logs (`groups.log`), execution receipts (`prompt.receipt`), and execution progress events (`session.events.since`).

## 5. Message Ingestion and Safety Filters

Every incoming message passes through ordered fail-closed gates at the top of `handle_discord_message`:

1. Channel check (`ignored:channel`) ensuring messages come from the configured `channel_id`.
2. Bot and webhook loop guard (`ignored:bot_or_webhook`) rejecting `is_bot=True` or non-null `webhook_id`.
3. Allowlist check (`ignored:unauthorized`) against `config.allowed_user_ids`.
4. Empty-content check (`ignored:empty`).
5. Execution-bot mention check (`ignored:execution_bot_mention`) when `execution_bot_ids` is configured.
6. Message-ID deduplication (`_remember_message_id`, ring buffer of 256 IDs, returning `ignored:duplicate`).

## 6. Intent Classification

After ingestion guards pass, `handle_discord_message` applies deterministic command and heuristic checks in strict priority order:

1. Explicit `STOP` / `/STOP` commands (`STOP_COMMANDS`) to halt discussion and invalidate pending proposals.
2. Native interactive `APPROVE` / `DENY` commands (`APPROVE_COMMANDS`, `DENY_COMMANDS`) bound to an active handoff prompt.
3. Explicit `CANCEL` commands (`CANCEL_COMMANDS`) and natural-language cancellation (`_is_cancel_request`).
4. Progress inquiries (`_is_progress_inquiry`), answered locally without mutating pending proposals.
5. Explicit `EXECUTE` commands (`EXECUTE_COMMANDS`) and concise natural-language confirmations (`_is_natural_confirmation`).
6. Pending clarification responses (`_classify_clarification_message`).
7. Mid-task proposal modifications (`_is_task_modification`).
8. Fallback to `_new_request` (either read-only planning or discussion room dispatch).

Natural-language classifiers rely on narrow Vietnamese regexes to minimize false-positive write executions.

## 7. Discussion and Execution Separation

Normal requests dispatched via `_new_request` are sent to the discussion room (`groups.send`) rather than executed immediately. When `poll_once()` reads `message.member` events from `groups.log`:

- Only the designated discussion lead (`DISCUSSION_LEAD_ID = "kir-chat"`) may emit a `[HANDOFF_PROPOSAL]...[/HANDOFF_PROPOSAL]` block that populates `pending_proposal`. Proposals emitted by other discussion personas are ignored.
- Even after `kir-chat` emits a proposal, `pending_proposal["settled"]` remains `False` until a `room.activity` event with `status` in `{"settled", "bounded"}` arrives for that `discussion_event_id`.
- Premature `EXECUTE` commands before settlement are rejected (`ignored:no_pending_proposal`).
- Upon settlement (when auto-approval policy does not apply), `ConnectorCore` posts an Approval Gate notice, binds the returned webhook message ID (`discord_id` / `discord_ids`), and syncs the task to `WAITING_APPROVAL`.

## 8. Handoff Lifecycle

Once a proposal is validated (or a read-only planning/modification turn is triggered), `ConnectorCore` invokes `_invoke_handoff_submit`, which delegates to the injected `handoff_submit` callback and records an `active_handoff` dictionary containing `session_id`, `admission_id`, `submission_id`, `orig_task_id`, `mode`, and `proposal_sha256`.

Single-concurrency enforcement (`ignored:handoff_busy`) prevents overlapping write handoffs. During subsequent `poll_once()` cycles, `_poll_active_handoff` queries `prompt.receipt` and optional `session.events.since` progress updates until the receipt reaches `status == "terminal"`.

## 9. Approval Lifecycle

`ConnectorCore` supports two distinct approval boundaries:

1. **Proposal Confirmation (`WAITING_APPROVAL`):** Triggered either by a settled discussion `[HANDOFF_PROPOSAL]` or by a read-only planner emitting `[CONCRETE_PROPOSAL]...[/CONCRETE_PROPOSAL]`. Before confirmation is accepted, `ConnectorCore` validates author authorization, channel match, 30-minute TTL (`APPROVAL_TTL_S`), reply message binding, revision requirements, and anti-replay hash checks. The pending proposal is consumed before submitting the handoff so retries cannot execute twice.
2. **Native Interactive Approval (`APPROVE` / `DENY`):** Used when an active handoff pauses on a gateway `pending_approval` prompt. `ConnectorCore` requires a non-empty `approval_msg_id` (`ignored:approval_unbound`), a non-empty `reply_to_message_id` (`ignored:approval_reply_required`), and an exact string match (`ignored:approval_reply_mismatch`) before clearing `pending_approval` and calling `rpc_call("approval.respond", ...)`.

## 10. Proposal Revision Management

When a user sends a modification request (matched by `_is_task_modification`) while a proposal is in `WAITING_APPROVAL`:

1. `_resolve_target_task` resolves the target task (supporting disambiguation if multiple waiting tasks exist).
2. The superseded proposal's SHA-256 digest is appended immediately to `executed_hashes`, permanently invalidating the old revision.
3. `pending_proposal` is cleared and a read-only modification planning handoff (`mode="readonly_planning"`, `rule_id="proposal_modification_readonly"`) is submitted with the original user request, previous proposal text, and modification constraints.
4. When the planner returns a new valid `[CONCRETE_PROPOSAL]` (passing `_schedule_problem` validation), `ConnectorCore` increments `revision` (e.g., `prop:<id>:rev2`) and binds a new webhook `discord_id`.
5. For `revision >= 2`, confirmations without a direct reply are rejected (`ignored:revision_required`), and replies targeting an older revision's message ID are rejected (`ignored:stale_reply`).

```mermaid
sequenceDiagram
    participant U as User
    participant C as ConnectorCore
    participant P as Mock Planner (Read-Only)
    participant E as Mock Executor

    U->>C: Request 14-day plan (wait before writing)
    C->>P: handoff_submit (readonly_planning)
    P-->>C: [CONCRETE_PROPOSAL] Rev 1
    C-->>U: WAITING_APPROVAL (prop:rev1, msg_1)
    U->>C: Progress inquiry
    C-->>U: status_reported (Rev 1 preserved)
    U->>C: Modify plan to 7 days
    Note over C: Rev 1 hash added to executed_hashes
    C->>P: handoff_submit (proposal_modification_readonly)
    P-->>C: [CONCRETE_PROPOSAL] Rev 2
    C-->>U: WAITING_APPROVAL (prop:rev2, msg_2)
    U->>C: Confirm replying to msg_1 (stale)
    C-->>U: ignored:stale_reply (0 writes)
    alt Approved on Rev 2
        U->>C: Confirm replying to msg_2
        C->>E: handoff_submit (verified execution)
        E-->>C: terminal completed
        C-->>U: COMPLETED result
    else Cancelled by User
        U->>C: Cancel proposal
        Note over C: Rev 2 hash invalidated, state=CANCELLED
        C-->>U: task_cancelled (0 writes)
    end
```

## 11. Task State Management

`ConnectorCore` maintains an authoritative `tasks: dict[str, dict[str, Any]]` registry alongside `task_state`. Statuses are normalized through `CANONICAL_TASK_STATUS` and `_to_canonical_status`:

- **Active statuses (`ACTIVE_TASK_STATUSES`):** `PROPOSED`, `QUEUED`, `RUNNING`, `WAITING_CLARIFICATION`, `WAITING_APPROVAL`, `CANCEL_REQUESTED`.
- **Inactive / terminal statuses:** `COMPLETED`, `PARTIAL`, `FAILED`, `CANCELLED`, `EXPIRED`, `SUPERSEDED`, `UNCONFIRMED`.

`_sync_task_state` enforces monotonic `state_version` increments, prevents out-of-order completions from overwriting cancelled/terminal states, supersedes orphaned parent tasks when child tasks advance, and caps terminal task history at 20 entries while never evicting active or waiting tasks.

```mermaid
stateDiagram-v2
    [*] --> PROPOSED: Lead proposal in discussion
    [*] --> RUNNING: Read-only planning or direct handoff
    PROPOSED --> WAITING_APPROVAL: Discussion settled
    RUNNING --> WAITING_APPROVAL: Concrete proposal returned
    RUNNING --> WAITING_CLARIFICATION: Clarification needed
    RUNNING --> COMPLETED: Receipt terminal completed
    RUNNING --> PARTIAL: Receipt partial outcome
    RUNNING --> FAILED: Receipt terminal failed
    RUNNING --> CANCEL_REQUESTED: Cancel RPC pending
    RUNNING --> CANCELLED: Cancel RPC terminal or STOP
    RUNNING --> UNCONFIRMED: Restart with orphaned RUNNING
    WAITING_CLARIFICATION --> RUNNING: User reply resumed
    WAITING_CLARIFICATION --> CANCELLED: User cancel or STOP
    WAITING_CLARIFICATION --> EXPIRED: TTL elapsed
    WAITING_APPROVAL --> RUNNING: Valid approval or modification
    WAITING_APPROVAL --> CANCELLED: User cancel or STOP
    WAITING_APPROVAL --> EXPIRED: TTL elapsed
    WAITING_APPROVAL --> SUPERSEDED: Replaced by newer revision/task
    CANCEL_REQUESTED --> CANCELLED: Late result discarded / cancelled
```

*(Note: `QUEUED` is also defined in `CANONICAL_TASK_STATUS` and `ACTIVE_TASK_STATUSES` as a valid pre-running status, though most offline paths transition directly into `RUNNING` or `WAITING_APPROVAL`.)*

## 12. Clarification Handling

When a worker response includes `[CLARIFICATION_NEEDED]...[/CLARIFICATION_NEEDED]` (or fails `_schedule_problem` validation on a concrete proposal), `_poll_active_handoff` stores `pending_clarification` (up to `MAX_CLARIFICATION_ROUNDS = 2`) and sets the task to `WAITING_CLARIFICATION`.

On the next user turn, `_classify_clarification_message` classifies the message as `answer`, `new_task`, `side_chat`, or `ambiguous`:

- `answer` clears `pending_clarification` atomically and submits a resumed prompt preserving the original request and intermediate results (`clarification_resumed`).
- `new_task` or `side_chat` parks the clarification via `_park_pending_clarification` so unrelated turns do not silently erase it.
- `ambiguous` asks the user to clarify without dispatching a write.

## 13. Progress Inquiry

Messages matched by `_is_progress_inquiry` are handled synchronously by `_format_progress_report`, reading directly from `self.tasks`, `self.pending_proposal`, `self.pending_clarification`, and `self.active_handoff`. Progress queries return `"status_reported"` and trigger zero discussion-room posts and zero handoff submissions.

## 14. Cancellation

`_handle_cancel_request` handles both explicit `CANCEL` commands and natural-language cancellation requests:

- **Waiting proposal or clarification:** Clears the waiting slot, appends any proposal hash to `executed_hashes`, marks the task `CANCELLED`, and returns `"task_cancelled"`.
- **Active handoff:** Calls `rpc_call("prompt.cancel", ...)`. Depending on the gateway response, `ConnectorCore` handles four explicit outcomes: immediate `CANCELLED` (`handoff_cancelled`), asynchronous `CANCEL_REQUESTED` with `discard_result=True` (`handoff_cancel_requested`), already finished (`cancel_already_completed`), or RPC error reporting `CANCELLATION_UNCONFIRMED` (`handoff_cancel_error`).

## 15. Deduplication

Duplicate prevention operates at three layers:

1. **Ingress deduplication:** `_seen_ids` (`deque(maxlen=256)`) drops repeated Discord message IDs.
2. **Atomic slot consumption:** `pending_proposal`, `pending_clarification`, and `pending_approval` are cleared before calling RPC or `handoff_submit`.
3. **Digest ledger:** `executed_hashes` retains the most recent 128 SHA-256 hashes of executed, superseded, and cancelled proposals.

## 16. Late-Result Handling

If a handoff was cancelled (`discard_result=True`), superseded by a newer user request, or resolved out of order:

- `_poll_active_handoff` suppresses webhook delivery and avoids creating new pending proposals from discarded runs.
- `_sync_task_state` refuses to overwrite terminal `CANCELLED` states with late `COMPLETED` updates unless explicitly forced.

## 17. Restart Recovery

`_save_state` writes `state.json` atomically (`tempfile.mkstemp`, `os.chmod(..., 0o600)`, `os.replace`). On startup, `_load_or_init_state`:

- Initializes fresh instances at the room's `latest_seq` so historical chat messages are never replayed.
- Restores persisted `cursor`, `tasks`, `pending_proposal`, `pending_clarification`, `active_handoff`, and `executed_hashes` when `state.json` matches `room_id`.
- Runs `_reconcile_task_states(on_startup=True)` to transition expired proposals to `EXPIRED`, consumed proposals to `SUPERSEDED`, and orphaned `RUNNING` tasks without an `active_handoff` to `UNCONFIRMED`.
- Resumes polling a persisted `active_handoff` without re-submitting it.

## 18. Dependency Injection

`ConnectorCore.__init__` accepts external I/O exclusively through keyword-only callables:

- `rpc_call(method, params)` — Gateway RPC transport.
- `webhook_send(username, avatar, content)` — Outbound message delivery returning a message ID.
- `handoff_submit(sub_id, prompt, ...)` — Execution submission callback (optional).
- `trigger_typing()`, `clock()`, and `webhook_edit(msg_id, content)` — Optional UI progress and deterministic time hooks.

Because `ConnectorCore` performs no network imports (`urllib`, `http`, `socket`, `subprocess` are absent from `connector.py`), unit tests and offline demos run deterministically in milliseconds.

## 19. Mock Runtime Design

`examples/_mock_runtime.py` wraps `ConnectorCore` in `OfflineDemoHarness`:

- Allocates an isolated `tempfile.TemporaryDirectory` per run for `state.json` and `mock-workspace`, cleaning up automatically on exit.
- Loads `autonomy_policy.example.json` (`"enabled": false`) read-only.
- Distinguishes `readonly_planning` submissions from `write_execution` submissions so Demo B can verify zero writes across planning, modification, and cancellation.
- Installs `OfflineAuditGuard` (`sys.addaudithook`) as a best-effort in-process monitor for unexpected network, subprocess, or configuration-directory opens.

## 20. Architectural Limitations and Verification Boundaries

- **Monolithic file structure:** `connector.py` (5,079 LOC) combines classifiers, formatting, policy evaluation, state reconciliation, and polling inside one module; it was intentionally frozen rather than refactored for archival preservation.
- **Statically present but not live-verified paths:** Bounded auto-refinement (`_maybe_trigger_bounded_refinement`) using disk-backed mock product evidence (`_load_product_evidence_for_review`) exists in `connector.py` and is verified statically; only the read-only closed-loop review callback (`groups.send`) is exercised directly by the offline test suite (`test_phase3_regressions.py`).
- **Heuristic intent routing:** Deterministic regexes provide predictable guardrails for tested Vietnamese phrasings, but scale poorly to open-ended natural language.
