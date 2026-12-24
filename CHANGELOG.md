# Changelog

## Unreleased

- Added opt-in [coding goals](docs/coding.md#coding-goals) with bounded rounds, a durable pause and independent command receipts. Existing tasks keep their follow-up policy. Goal sessions require a reader that understands [`goal/configured`](docs/log-compatibility.md#goal-rounds).

- Added optional [coding task checks](docs/coding.md#required-reads-and-writes) and `api.Options.Task`. Checked sessions retain each turn receipt, record bounded feedback and recheck file evidence on replay. [New log events](docs/log-compatibility.md#task-checks) apply only to opted-in sessions.

- Added optional [local context summaries](docs/context.md#local-summaries) through `ContextOptions.AutoCompactTokens` and `harness code --auto-compact`. A confirmed input window rejection can use one separately budgeted, smaller request. Existing sessions keep their original behavior.

- Added [`harness code --repeat-reminder`](docs/coding.md#repeated-observations) and the optional `api.Options.RepeatReminder` result selector. Repeated read-only observations can trigger advice in the next scheduled request. Existing sessions keep the option off.
- Added [`harness code --correct-truncated`](docs/coding.md#incomplete-tool-calls) and `api.Options.CorrectTruncated`. For a confirmed output limit with unfinished tool arguments, the native HTTP client can request one fresh proposal per turn. The discarded batch consumes its own step and usage. The default remains off.

- Custom models can implement [MeteredModel](docs/event-contract.md#adapter-meter) to report usage independently for failed attempts after verifying the terminal state. Existing adapters retain their settlement rules. For incomplete responses, the runtime still estimates charges from the reservation.
- External logs now support [optional conditional takeover and prefix verification](docs/event-contract.md#external-storage). Catching up from a cursor inside a batch no longer repeatedly scans the log from the beginning. With durable proof of the prefix, the runtime delivers events by page and still checks both original committed batches before dispatch.
- Added optional [cross-turn text summaries](docs/context.md#text-summaries). While a session is idle, the host can summarize consecutive older exchanges, update the summary as the session grows, or withdraw it. The runtime preserves the original history, recent messages, and user corrections. It records metering evidence separately for each accepted summary. The feature is off by default and makes no additional model calls.
- Fixed the classification of text output limits in streaming and non-streaming responses. The runtime now uses the terminal state and tool call fragments to distinguish `output_truncated`, `TOOL_ARGS_TRUNCATED`, and `response_incomplete`. It withholds the body of a non-streaming response that lacks a terminal state. Previously committed stream prefixes, trusted usage readings, and historical logs remain unchanged.

- Authorized callers can use `CancelPaused` after a restart to cancel a specific turn awaiting approval. The original deadline governs the decision. After cancellation, the runtime dispatches no further tool calls or model requests for that turn.
- Inspect the variance for each attempt in `ReplayView.BudgetReviews` and use `ReconcileBudget` to reconcile charges against evidence. The runtime lifts the budget block only if the charge has been booked and the cumulative budget has enough remaining balance. Added the mandatory `budget/reconciled` event. Older readers should stop when they encounter it.

- Fixed incorrect budget charges when native HTTP credential lookup fails or returns empty or malformed credentials. Unsent attempts release their reservations. Earlier dispatched attempts and historical ledger entries remain unchanged.
- Distinguished absent, empty, and conflicting streaming response IDs. Settlement uses trusted usage readings. Fixed replay, accounting, and resubmission after cancellation during retry preparation or backoff. The runtime verifies the limit that actually triggered the preflight rejection, the initial route, and the payload digest.
- The client checks a compressed response's declared length before enforcing limits on both encoded and decoded bytes. It checks complete SSE error events against the limit and preserves the valid prefix.
- The runtime rechecks sources and the batch boundary before publishing a fork and before delivering its receipt. Added tests for revocation and restoration of access across multiple root sources. When both byte and token limits are under pressure, compaction uses the results of previous combinations to guide further previews within a fixed limit.
- The store isolates handoff proofs by session and evicts them at a fixed capacity. Other tenants can continue working during file synchronization. Added measurements for successive takeovers, concurrent reads and writes, and growing histories.
- Restored the standard [MIT license](LICENSE) and original copyright notice. Added [ZIT 1.0](ZIT.md) to describe independent development and the project's position on use by Anthropic. The separately signed agreement adds no conditions to use or distribution under MIT.

- Added session forking to the CLI and Go API. Each independent branch verifies its ancestor sources and permissions.
- Added per-route context window checks, derived views that preserve complete tool groups, controlled readback of source fragments, and reversible context edits.
- Added JSONL creation intents, recovery from interruption points, and tenant-scoped command bindings. Preserve hidden files in the tenant directory when copying or restoring data. Never let old and new writers alternate control of the same data.
- The runtime rechecks the root sources of branches and readback results before each delivery and dispatch. Fixed budget checks for byte-only windows and route changes. Compaction now previews the actual payload before committing.
- Branch decoding now stops at the selected ancestor batch boundary. A single writer incrementally verifies synchronized batches. Added a standalone comparison tool for long sessions.
- The runtime estimates the budget against the final view before admitting input and preserves the evidence for each rejection at the stage where it occurred. Existing history and charges remain unchanged.
- Automatic excerpting skips protected groups and prefers a single group that actually relieves pressure. Controlled readback, subscriptions, and recovery reuse verifiable data within the same write lease and recheck authorization on every use.
- Recovery first closes out dispatched attempts. Rejection preserves unclaimed items. The runtime stops dispatch before the cumulative ledger can overflow and retains reconciliation evidence when actual usage exceeds the reservation.
- Distinguished preparation failures, oversized responses, and provider-confirmed input window overflows. The runtime rechecks root sources when delivering summaries and excerpts. Group selection uses the actual reduction in the metric that triggered compaction.
- After release and takeover, subscriptions drain only through the original batch boundary. Added comparisons for log tails after rejection and for rereading ancestors. Moved cross-package scenarios for the root package to test/.
- The native client preserves verifiable final usage when output is truncated or local policy blocks delivery. It stops retrying 429 and 5xx responses whose known length exceeds the limit. The runtime validates a provider's input rejection together with the step, turn, and receipt in the same batch.
- A deterministic preparation failure before a route change preserves the original attempt's outcome and any unclaimed input. Synchronous calls return the result of their own command. Shutdown still waits for the worker to exit.
- Automatic excerpting now previews complementary combinations and tries removing groups when the full set fails. Existing subscriptions can reuse append evidence verified by the immediately succeeding writer in the same store. They still recheck permissions for each frame.
- The native client checks response boundaries before review. Events that cross the limit never reach review. Invalid tool arguments still incur charges based on trusted final usage. The runtime checks failure batches for consistency in both directions before writing and during replay.
- Retries on the original route verify the frozen payload and the basis for metering. Added `metering/v1` and `context/proposal-rejected`. Older writers stop when they encounter these records. Rejecting an explicit proposal preserves the previous view. Automatic compaction tries complementary groups and removes groups in reverse order within a limit of 24 previews.
- After successive takeovers, existing subscriptions can reuse proof that writers only appended to the log. They still check authorization for each frame and close after the original release event.
- Retested seven historical upgrade paths together. New fork and compaction events require an updated reader. Restore the pre-upgrade backup before rolling back.
- Added a standalone Go module, an embeddable runtime, a single-host CLI, and an offline echo example.
- Added encrypted JSONL format 1, write leases, command deduplication, event subscriptions, read-only replay, and recovery that closes out interrupted work.
- Added a native Chat Completions client, a local mock service, tool validation and approval, and verification of writes with unknown outcomes.
- Added standalone module extraction and cross-module verification without local replacements.

- Added a durable inbox, per-frame and whole-response output review, budget-aware retries, fallback models, tool discovery, and a restricted execution port.
- Added per-item approval decisions, independent review, an injectable clock, three levels of idempotency, recovery of missing tool call declarations, and an audit trail for control commands.
- Verified replay and continued writes using a synthetic format 1 log from the first development commit. The format number stays the same. New event payloads include optional fields. Older programs may be unable to read events written by newer ones. Back up data and keys separately before upgrading.
