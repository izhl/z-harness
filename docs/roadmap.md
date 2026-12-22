# Open tasks

[z-harness](../README.md) · English · [简体中文](zh_CN/roadmap.md)

These tasks extend coverage of existing features. Claim a task in a GitHub issue and include synthetic test data and reproducible verification steps with your contribution.

| ID | Task | Acceptance criteria |
| --- | --- | --- |
| ZH-01 | Add an invalid-argument example to the bookshelf demo. | Use only public packages and a mock endpoint. Cover success, invalid arguments, and permission denial. |
| ZH-02 | Extend the event replay property tests and historical format fixtures. | Use a fixed random seed to generate inputs across batches. Verify identical replay results and refuse further writes when an unknown mandatory event appears. |
| ZH-03 | Turn the storage consistency cases into a reusable test suite. | Implement a minimal custom port in a separate Go module. Test stale write access, conflicts at the end of a batch, atomic release, and error identity. |
| ZH-04 | Measure and improve read performance for long sessions. | Compare read time and memory use for 100, 1,000, and 10,000 events. Preserve corruption detection and complete batch boundaries. |
| ZH-05 | Stress-test durable streaming delivery with slow readers. | Distinguish receipt of headers from the first content. Withhold content that fails policy checks and replay the committed prefix after a stream breaks. |
| ZH-06 | Improve approval recovery. | Use an injected clock to test multiple approvers, concurrent decisions, expiration scans after restart, and audits of late decisions. Verify that dispatch never occurs twice. |
| ZH-07 | Integrate a reviewed executor through the existing isolation port. | Explicitly reject execution when the required isolation is unavailable. Test working directory, network, and environment variable boundaries. |
| ZH-08 | Extend stress cases for forks and context management. | Use nested forks, identical text from different sources, and compensation across turns to verify source lookup, access revocation, and memory limits. Keep appends independent on each branch. |

## Development milestones

These milestones track development. Module tags identify formal releases. Each milestone has its own reproduction case, normal control case, and regression results. All six milestones from v3.1 through v3.6 have passed their targeted checks.

| Milestone | Scope | Status |
| --- | --- | --- |
| v3.1 | Release the budget reserved for a native HTTP attempt when credential lookup fails and the request is known to be unsent. [Regression tests](../test/credential_budget_test.go) cover retries, cancellation, restart, and a control case where the request was sent. | Targeted checks passed |
| v3.2 | [Cancellation while awaiting approval](../test/paused_cancel_test.go) covers restart and races with approval decisions. [Budget reconciliation](../test/budget_review_test.go) covers discrepancies, evidence, posting status, remaining balance, and repeated recovery. | Targeted checks passed |
| v3.3 | [Text truncation classification](../test/output_truncation_test.go) covers output limits for regular and streaming text, partial tool calls, missing terminal states, metering, and replay. | Targeted checks passed |
| v3.4 | [Cross-turn summaries](context.md#text-summaries) cover long text-only sessions, rolling compaction, separate metering, withdrawal, restart, and access revocation on forks. | Targeted checks passed |
| v3.5 | The [external storage contract](event-contract.md#external-storage) covers conditional takeover, pagination, cursors within batches, and incremental reads. | Targeted checks passed |
| v3.6 | [Optional terminal metering](event-contract.md#adapter-meter) covers attribution on failure, estimated charges, retries, and recovery. | Targeted checks passed |

## Additional regression cases

The following areas need ongoing coverage. Keep cross-package regression cases in `test/` and focused tests in the relevant subpackages. Each case should run independently within this module.

| ID | Task | Acceptance criteria |
| --- | --- | --- |
| ZH-09 | Check usage attribution and failure records for streaming responses. | Distinguish missing, empty, and conflicting response IDs. Cover settlement from actual usage, estimates based on reservations, and release without dispatch. Validate the failure stage, preferred route, limits, and digest on both write and replay. |
| ZH-10 | Cancel and recover during retry preparation or the retry wait. | Control the cancellation point with a clock or channel. After two recoveries and resubmission with the same key, verify that the original attempt settled exactly once. Check receipts, the queue, and dispatch counts. |
| ZH-11 | Check size limits for compressed responses and streaming error events. | Test declared transfer size and decoded body size separately, exactly at the limit and one byte over. Include chunked error events, early cancellation, and prefixes already delivered. |
| ZH-12 | Extend ZH-08 to cover fork authorization and context group selection. | Change source permissions during a control callback and verify publication and receipts separately. Preserve the previous view after proposal rejection. Under both constraints, select complete tool groups consistently within the trial limit. |
| ZH-13 | Extend ZH-04 to cover takeover across sessions and high concurrency. | Compare individual and batched handoffs in one store. Cover eight sessions with four existing subscriptions each, slow readers, contention within one session, and eviction. Check authorization on every frame, release boundaries, cursors after failure, and final views. |

Schedule sustained load tests separately once the features are complete. First fix the inputs, resource limits, sampling method, and acceptance criteria. Run at least three pairs of alternating measurements per toolchain, with each sustained run lasting at least 30 minutes. Report throughput, P95/P99 latency, longest wait, logical read volume, errors, and resource reclamation for each session. Run the race detector separately. Retain all failure records and keep verification enabled when optimizing performance.

Small documentation improvements, reproducible failures, and tests are especially welcome. Discuss compatibility first if a change affects interfaces, persistent formats, or dependencies.
