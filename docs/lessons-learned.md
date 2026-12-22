# Lessons Learned — Building and Freezing a Custom Multi-Agent Orchestrator

This case study documents the engineering rationale behind Keil Agent System (Group A), the operational failure modes encountered in real use, why custom orchestration was eventually frozen in favor of Hermes Agent's native group workflow, and the design principles carried forward.

## 1. Original Goal

The project began with a practical goal: build a personal multi-agent workspace inside Discord that felt like collaborating with a small specialist team. The target experience combined six requirements:

- Natural multi-turn group conversation across specialized personas.
- Visible agent-to-agent collaboration before taking action.
- Continuity across follow-up questions, edits, and clarifications.
- Controlled execution boundaries so discussion never silently modified external tools.
- Explicit human supervision for write operations.
- Reliability during everyday use (restarts, timeouts, and duplicate messages).

## 2. Initial Architecture (Custom Orchestration Layer)

The initial prototype wrapped Hermes Agent's Native Groups API inside a custom Python bridge (`ConnectorCore`). The core hypothesis was that deterministic software guardrails should own every state transition while LLMs handled reasoning and drafting:

- **Discussion vs. execution separation:** Brainstorming stayed inside a read-only discussion room, while write actions required an explicit handoff to an execution session.
- **Structured handoff markers:** Only the discussion lead could emit `[HANDOFF_PROPOSAL]`, and read-only planners had to emit `[CONCRETE_PROPOSAL]` or `[CLARIFICATION_NEEDED]`.
- **Approval gate:** Proposals entered `WAITING_APPROVAL` with TTL expiration, reply-ID binding, and SHA-256 anti-replay digests.
- **Authoritative task registry:** A local JSON state file tracked task statuses across restarts so the connector remained the source of truth for what was pending, running, or cancelled.

## 3. Real Engineering Challenges

Operating this architecture in daily conversations surfaced failure modes that are easy to miss in single-turn demos:

1. **Progress inquiries disrupting pending proposals:** Asking "What is the current progress?" while a proposal awaited approval could be mistaken for a new request, clearing or superseding the pending proposal unless routed to a dedicated read-only status handler.
2. **Context loss across session boundaries:** Handing off a discussion conclusion into a separate execution session often lost subtle constraints from earlier user turns, requiring structured continuity blocks and intermediate-result tracking.
3. **Ambiguous natural-language confirmations:** Casual replies ("Looks interesting, let me think") must not trigger writes, yet forcing strict slash commands for every confirmation degraded usability. Narrow confirmation regexes reduced false positives but rejected valid variations.
4. **Stale proposal revisions:** When a user revised a draft plan (for example, changing duration or schedule constraints), both the old and new proposal messages remained visible in chat history. Without revision counters, hash invalidation, and reply binding, confirming an older message could execute an outdated plan.
5. **Cancellation ambiguity:** Cancelling a queued or running task is not always instantaneous. The orchestrator had to distinguish immediate cancellation (`CANCELLED`), pending cancellation (`CANCEL_REQUESTED`), already-completed runs (`ALREADY_COMPLETED`), and uncertain RPC errors (`CANCELLATION_UNCONFIRMED`).
6. **Duplicate execution risks:** Retrying an ambiguous network timeout or accepting a second confirmation for an already-submitted proposal risked duplicate external writes. This drove atomic slot consumption before RPC calls and a no-blind-retry policy.
7. **Long-message delivery and chunking:** Chat platform length limits required chunking long outputs while ensuring approval message-ID binding still tracked the deliverable message IDs accurately.
8. **Clarification routing ambiguity:** When a task paused for clarification, the user's next message might be an answer, an unrelated side comment, a brand-new task, or a cancellation. Parking clarifications instead of silently dropping them prevented lost work, but added routing branches.
9. **Growing rule complexity:** Each real-world edge case added another regex, guard condition, or reconciliation branch, gradually pushing `connector.py` past 5,000 lines.

## 4. What Worked

Several architectural decisions proved genuinely valuable and remain reusable outside this prototype:

- **Explicit canonical state transitions:** Normalizing task states (`WAITING_APPROVAL`, `WAITING_CLARIFICATION`, `RUNNING`, `CANCEL_REQUESTED`, `CANCELLED`, `EXPIRED`, `SUPERSEDED`, `UNCONFIRMED`) made debugging and recovery straightforward.
- **Human-in-the-loop approval invariants:** Fail-closed reply binding, TTL checks, and SHA-256 replay ledgers eliminated entire classes of accidental execution bugs.
- **Dependency injection from day one:** Injecting `rpc_call`, `webhook_send`, and `handoff_submit` made `ConnectorCore` fast and deterministic to test without standing up Discord or LLM backends.
- **Mock-based regression testing:** Capturing each operational bug as a small offline regression test prevented regressions as the state machine grew.
- **Revision-aware approvals:** Invalidating Rev 1 hashes before generating Rev 2 and requiring explicit reply binding on revised proposals solved stale-confirmation errors cleanly.
- **Clear execution boundaries:** Separating read-only planning from write execution prevented unverified drafts from mutating user data.

## 5. What Did Not Scale Well

Despite strong safety guarantees, the custom orchestration approach accumulated real friction:

- **Regex and heuristic maintenance:** Deterministic intent routing worked well for anticipated Vietnamese phrases, but every new phrasing style required careful regex tuning to avoid breaking existing patterns.
- **Duplicated responsibility with upstream:** As Hermes Agent's native group coordination matured, the custom connector increasingly duplicated conversation routing, turn management, and session state that upstream handled more naturally.
- **Session fragmentation:** Splitting discussion, planning, clarification, and execution across separate handoff envelopes preserved isolation but made free-flowing dialogue feel stiffer than a native group conversation.
- **High surface area in one module:** Maintaining thousands of lines of custom glue code for a personal assistant created ongoing cognitive overhead whenever upstream APIs or personal workflows changed.

## 6. Evaluating Hermes Native Groups

Because Group A was already built atop Hermes primitives, it was natural to evaluate a thinner setup using Hermes Native Groups directly (a parallel daily-use configuration outside this repository). The qualitative trade-offs observed during practical evaluation were:

| Dimension | Custom Orchestration (K.A.S. / Group A) | Hermes Native Groups |
|---|---|---|
| Conversation continuity | Structured via explicit continuity blocks; can feel rigid across handoff boundaries | More natural multi-turn group flow within native session context |
| Execution control | Explicit deterministic gates, revision invalidation, and anti-replay ledger | Relies primarily on upstream agent/platform controls |
| Approval management | Fine-grained message-ID binding, TTL, and revision enforcement | Lighter weight; fewer custom approval invariants |
| Maintenance complexity | High (~5,000+ LOC custom state machine and heuristic classifiers) | Low (minimal bridge code; tracks upstream improvements directly) |
| Extensibility | Flexible for custom deterministic policies, but each new flow adds glue code | Easier to adopt new upstream features without rewriting routing logic |
| User experience | Predictable for formal approve/modify/cancel workflows; brittle on phrasing mismatches | Smoother for informal daily collaboration and ad-hoc follow-ups |
| Operational overhead | Higher debugging and regression-maintenance cost | Lower day-to-day maintenance burden |

Neither approach is universally superior. Heavy deterministic orchestration makes sense when strict auditability, revision-bound approvals, and fail-closed execution gates outweigh conversational fluidity. Native group coordination is often preferable when natural dialogue and low maintenance overhead are the primary priorities.

## 7. Why Development Was Frozen

Feature development on Group A was deliberately stopped for pragmatic engineering reasons:

- Daily personal usage prioritized fluid group conversation over strict multi-stage handoff ceremonies.
- Continuing to expand regex-based routing would have increased maintenance cost faster than user-facing value.
- Re-implementing capabilities already evolving upstream in Hermes Agent offered diminishing returns.
- Freezing the codebase at a stable point allowed its strongest contributions—state reconciliation, approval safety, and offline testability—to be preserved cleanly as a research prototype rather than abandoned or over-engineered into an unnecessary framework.

## 8. Engineering Principles Learned

1. **Evaluate native platform capabilities before building custom orchestration.** Write custom control layers only where upstream primitives genuinely lack required guarantees.
2. **Keep orchestration thin unless safety invariants demand statefulness.** Every extra state transition and heuristic classifier carries a permanent maintenance tax.
3. **Separate intent interpretation from execution authority.** Natural-language parsing is probabilistic; execution gates, authorization, and replay checks should be deterministic and fail closed.
4. **Design for offline testability early.** Dependency injection turned a complex multi-service prototype into a codebase whose core state machine can still be verified in under 0.1 seconds with zero external services.
5. **Distinguish proposal completion from execution completion.** Generating a plan is not the same as executing it, and cancelling a request is not the same as confirming that a worker has stopped.
6. **Bind human approvals to an exact revision.** In chat interfaces where old messages remain visible, approval must identify *which* proposal revision is authorized.
7. **Measure user-facing outcomes, not architectural complexity.** A sophisticated state machine that frustrates everyday conversation is a signal to simplify, not to add more rules.
8. **Know when to stop and preserve.** Recognizing when a prototype has answered its design questions—and archiving it honestly—is as important as knowing how to build it.
