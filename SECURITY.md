# Security Policy

## Scope of This Repository

Keil Agent System (`KAS-Discord-Agent-Orchestrator`) is a **sanitized, offline research prototype**. It preserves the deterministic orchestration state machine (`connector.py`) together with synthetic unit tests (`tests/`) and offline demonstrations (`examples/`).

The distributed archive is designed to run without external network access or live credentials:

- **No production credentials required:** `.env.example` is a blank reference template and is never loaded automatically.
- **No live Discord integration:** Discord gateway listeners, bot tokens, and HTTP webhook clients were removed prior to archival.
- **No real tool execution:** All demonstrations and tests use in-memory mock callbacks for Gateway RPC, webhook delivery, and handoff execution.
- **Synthetic fixtures only:** Test fixtures (`tests/fixtures/mock_policy.json`) and demo payloads use synthetic IDs, future placeholder dates, and disabled default policy templates (`autonomy_policy.example.json` has `"enabled": false`).

## Built-In Orchestration Guardrails

Within `ConnectorCore` (`connector.py`), the following fail-closed controls are implemented and covered by offline regression tests:

- **Channel and user allowlist filtering:** Messages outside the configured `channel_id`, from non-allowlisted authors, or from bots/webhooks are ignored before routing.
- **Proposal and approval binding:** Pending proposals enforce a 30-minute TTL (`APPROVAL_TTL_S = 1800.0`), revision tracking (`rev1`, `rev2`, ...), and message-ID reply verification. Native `APPROVE`/`DENY` commands fail closed when `approval_msg_id` is missing (`ignored:approval_unbound`) or when `reply_to_message_id` is missing or mismatched.
- **Anti-replay protection:** Consumed, superseded, or cancelled proposal SHA-256 digests are recorded in `executed_hashes` to block duplicate execution.
- **Restricted state file permissions:** Persisted state files are written atomically via temporary files with mode `0600`.

## Limitations of Offline Isolation

The offline demonstrations include `OfflineAuditGuard` (`examples/_mock_runtime.py`), which registers a Python `sys.addaudithook` callback to flag unexpected socket, HTTP, subprocess, or configuration-directory file-open events.

**Important:** Python audit hooks are a best-effort in-process diagnostic guard, not an operating-system sandbox. They do not replace OS-level process isolation, containerization, or network namespaces.

## Risks of Reconnecting Live Integrations

This repository is archived for study and portfolio review and is not packaged for live deployment. If anyone chooses to attach live Discord, Hermes Gateway, or external tool adapters to `ConnectorCore`, they assume full responsibility for:

- Protecting bot tokens, webhook URLs, and API credentials outside version control.
- Auditing regex-based natural-language classifiers against prompt injection and ambiguous user inputs before enabling any write-capable tools.
- Reviewing `autonomy_policy` rules carefully and keeping write permissions disabled by default.
- Enforcing transport-level timeouts, authentication, and least-privilege execution boundaries outside `ConnectorCore`.

## Reporting a Security Issue

If you discover a security concern in this archived codebase (such as an approval-gate bypass, state-reconciliation flaw, or unintended sensitive data):

1. Do **not** post live credentials, private tokens, or exploit payloads in public discussions.
2. Once the repository is published on GitHub, report the issue through a private maintainer contact channel or repository security reporting mechanism if enabled by the repository owner, or open a minimal non-sensitive issue requesting a private contact path before sharing details.

Because this project is a frozen research prototype, security fixes are evaluated on a best-effort basis for archival hygiene rather than under an active maintenance SLA.
