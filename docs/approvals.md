# Approval, cancellation, and verification

[z-harness](../README.md) · English · [简体中文](zh_CN/approvals.md)

## Configure trusted entry points

Each call to `Policy` receives the tenant, session, and tool call. Without a policy, the kernel denies tool execution. `AuthorizeControl` authorizes control commands separately and defaults to denial. Neither request content nor model output can grant permissions.

Write tools always require approval. Read-only tools can also set `RequiresApproval`. When `IndependentReview` is enabled, the host must also use `ControlSubject` to return a stable reviewer identity from the authenticated context. The host is responsible for resolving aliases, delegation, and shared accounts. It should deny the operation if it cannot identify the actual person. The initiator cannot approve or verify a call that requires independent review.

## Decide each call separately

When the status becomes `awaiting_approval`, call `Replay(ctx, tenant, session)`. The returned `Pending` includes all `Calls` in the group, the approval `Items`, and the absolute `Deadline`. Match each tool name and its arguments to its approval item by `CallID`. The following code submits a single decision already confirmed through a trusted interface.

```go
item := view.Pending.Items[index]
receipt, err := runtime.SubmitControl(ctx, ports.ControlCommand{
    TenantID:      view.TenantID,
    SessionID:     view.SessionID,
    ID:            decisionID,
    Kind:          ports.Approve,
    Reference:     view.Pending.Reference,
    CallID:        item.CallID,
    ArgumentsHash: item.ArgumentsHash,
})
```

- `Approve` and `Reject` affect only undecided items. Omit both `CallID` and `ArgumentsHash` to decide all remaining items at once. For compatibility with earlier group rejections, rejecting the entire group as the first decision also skips tools that require no approval.
- Assign each operation a stable command ID. Resubmitting the same command returns the original receipt. Changing the content under the same ID returns `ErrCommandConflict`. A new command that arrives too late records `no_effect` and leaves the terminal state unchanged.
- The kernel waits for all decisions before dispatching any call. Completing the decisions atomically records them and releases the short-lived lease. The next writer rechecks arguments, permissions, deadlines, and configuration. A failed check blocks only the affected call. Read-only tools can run concurrently only if they explicitly declare `ParallelSafe`. Exclusive tools wait for the preceding group of calls to finish. The kernel commits all results in the order the model declared the calls.
- A control receipt confirms that the decision took effect. If takeover or execution fails, the call may return both a receipt and an error. Check the original input in `ReplayView.Receipts` first. If all decisions are complete but execution has yet to resume, call `Resume`. Resubmitting the decision will not dispatch the tools again.

Pausing releases the original write lease. The original handle can explicitly queue `Steering` or `FollowUp` input. Neither can grant approval. Set the `Target` of `Cancel` to the original input command ID. Cancellation closes the group and discards pending input unless you set `KeepInbox` to preserve the queue. Closing the runtime leaves persisted approvals in place.

## Cancel a turn awaiting approval after a restart

The host can submit a cancellation directly even if `Resume` returns `ErrApprovalRequired` without a handle. Get the original command ID from the input receipt or the entry with status `Paused` in `ReplayView.Receipts`. Use `Pending.Reference` only for approval and rejection.

```go
receipt, err := runtime.SubmitControl(ctx, ports.ControlCommand{
    TenantID: view.TenantID, SessionID: view.SessionID, ID: cancelID,
    Kind: ports.CancelPaused, Reference: string(originalInputID),
})
```

Only an approval group with undecided items in the target turn can be canceled. If cancellation wins, the receipt reports `cancel_requested` and both the original command and queued inputs become `Canceled`. Existing decisions remain on record and no calls in the group will be dispatched. To retain the queue, use `Cancel` on the original handle with `KeepInbox`. If the deadline has passed, the group closes at the original deadline and the cancellation that triggered the timeout returns `no_effect`. A new cancellation is rejected if the target has ended or a different turn has begun. Retry with the original cancellation ID and the same principal.

## Discard an unclaimed input

With task checks or Goal, use an ordinary `AgentHandle.Inject` for the first prompt. New steering requires an open turn. A new follow-up can join an open turn or start a separate task directly after completion with an empty inbox and an idle writer. `LiveRuntime.Queue` always requires an open turn for new input. Ineligible idle input returns `ErrBusy` without appending an event. Retrying an authorized ID with the original input returns its current receipt. A different input under that ID conflicts. A released approval handle cannot add new input to a different checked pause. Ordinary sessions keep their existing behavior.

Older valid checked sessions can hold user input in `ready` or steering in `completed`. Use the same explicit discard procedure for those heads. A runnable follow-up after completion still takes its normal path.

After a checked turn fails, is canceled with `KeepInbox`, or closes as interrupted, inspect the first input in a private replay. Release any outstanding write handle. Authorize `DiscardQueued` separately in `AuthorizeControl` and use an atomic writer. A nonempty `view.DiscardableInput()` identifies the only eligible command, either steering or a user follow-up.

```go
target := view.DiscardableInput()
// Proceed only after the user selects this nonempty target for discard.
receipt, err := runtime.SubmitControl(ctx, ports.ControlCommand{
    TenantID: view.TenantID, SessionID: view.SessionID, ID: discardID,
    Kind: ports.DiscardQueued, Reference: string(target),
})
```

Retry with the same principal, control ID and target. The control receipt reports `cancel_requested`. The target gets its own `executed` / `canceled` receipt in the same batch using the existing inbox discard events. A new control for a stale target fails. Pending approvals, unverified outcomes, budget reviews and automatic continuations are ineligible. Replay again before deciding about the next input. Once the queue is empty, `Resume` and `Inject` with a fresh ID start a separate task with its own evidence and the same session ledger.

## Deadlines and restarts

The local runtime calculates an absolute deadline once from `ApprovalTTL`. Use `Clock` to supply a trusted clock and a one-shot timer. The timer callback can only wake the deadline check. The runtime reads the time again after acquiring write access. Reaching the exact deadline counts as a timeout. After a restart, the host should call `Resume` for known sessions to restore the timer for the original deadline. `Replay` alone starts no scheduling. If any items remain undecided, `Resume` returns `ErrApprovalRequired`.

After all decisions are in, the kernel checks the original deadline for each call that requires approval, both before recording dispatch and immediately before starting the tool. A call that reaches the deadline at either check returns `denied` with `TOOL_POLICY_BLOCKED`. Calls already running keep their own timeouts. Calls that do not require approval remain eligible under their usual policy.

If any pending item times out, the kernel closes the entire step in one batch. The batch records the remaining decisions, ordered results, terminal failure, and release of write access. This path resumes neither the model nor the tools. The `code` on each result event distinguishes three cases.

| Call state | Result code |
|---|---|
| Still awaiting a decision | `APPROVAL_TIMEOUT` |
| Approved or exempt from approval, awaiting dispatch | `ABORTED_BEFORE_DISPATCH` |
| Denied by policy or rejected during approval | `TOOL_POLICY_BLOCKED` |

## Verify unknown outcomes

Before executing each tool, the kernel commits a dispatch key bound to the tenant, session, turn, step, call, arguments, version, and configuration. The key covers only that call. The application remains responsible for preventing duplicate business operations across sessions.

| `ToolSpec.Idempotency` | Host callbacks |
|---|---|
| `Manual` (default) | `Execute`. A person checks the external state. |
| `NativeKey` | `ExecuteWithKey` passes the persisted dispatch key to the recipient. |
| `Queryable` | `ExecuteWithKey` and a read-only `LookupOutcome` use the same key to execute and verify the call. |

For a write with an unknown outcome, the runtime preserves the `outcome_unknown` history and blocks new operations. Release any outstanding write handle, then submit `VerifyOutcome` for the dispatch reference in `ReplayView.Unverified`. Read the corresponding `CallID` and `ArgumentsHash` from `Verifications[reference]` and include both unchanged.

For manual verification, supply a `Conclusion` and nonempty `Evidence`. Provide only an auditable evidence ID. Never include credentials or the body of a report. `ConfirmedSuccess` and `ConfirmedFailure` can clear this block. `Inconclusive` leaves the outcome unknown. If a legacy client submits only an evidence ID, the kernel marks the call as verified without inferring success or failure. For a queryable tool, specify `QueryOutcome` and leave `Evidence` empty. The read-only callback returns the conclusion and evidence ID.

The control command receipt records the reviewer, conclusion, and evidence reference. A contradictory conclusion creates an audit record of the conflict while preserving the previous conclusion. Verification never calls the execution function, appends a second tool result, or automatically retries the call.

## Reconcile usage above the reservation

A budget variance can also trigger `needs_verification`. Look up the model attempt ID in `ReplayView.BudgetReviews` to inspect usage, the price fixed for that attempt, cost, and `Variance`. Input tokens, output tokens, total tokens, and cost each have a signed variance relative to the reservation. `Booked` indicates whether the ledger recorded the usage. An overage in any one component requires review even if the total stays within the reservation.

Release any outstanding write handle first, or submit the review before calling `Resume` after a restart. The host uses `AuthorizeControl` to check the command kind, tenant, session, attempt, and evidence. It uses `ControlSubject` to identify the reviewer. The host must compare the record against the actual bill. Pass only a nonempty, auditable reference in `Evidence`. Keep credentials and invoice contents out of the log.

```go
receipt, err := runtime.SubmitControl(ctx, ports.ControlCommand{
    TenantID: view.TenantID, SessionID: view.SessionID, ID: reviewID,
    Kind: ports.ReconcileBudget, Reference: string(attemptID),
    Conclusion: ports.ConfirmedSuccess, Evidence: invoiceRef,
})
```

| Control receipt `Output` | Next steps |
|---|---|
| `inconclusive` | If the evidence is insufficient, submit `ports.Inconclusive` and a ticket reference. The session remains on hold. Use a new command ID when supplying further evidence. |
| `unbooked` | The original ledger could not accommodate the usage. The usage remains unbooked and the session stays blocked. |
| `budget_exhausted` | Usage is confirmed, but the cumulative token or cost budget is exhausted. The session stays blocked. |
| `reconciled` | Usage is confirmed and booked, with budget remaining. If no other reviews are pending, the session becomes `Interrupted`. The host can call `Resume` and submit new input, which must pass the full preflight check. |

Reconciliation leaves the original input receipt intact. It does not charge the difference, issue a refund, or resend the request. `VerifyOutcome` handles only tool dispatch keys. Both new controls require authorization when the command is committed and again when its receipt is delivered. If delivery permission is revoked after commit, restore authorization and resubmit with the same principal, content, and command ID to retrieve the original receipt.
