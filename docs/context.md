# Control what the model sees on each request

[z-harness](../README.md) · English · [简体中文](zh_CN/context.md)

The session log preserves the canonical history and everything delivered to the caller. Model requests can use shorter tool results or summaries the host supplies for completed turns. Both kinds of edits use the same append-only log. By default, the runtime registers no context tools and makes no inference calls to generate summaries. Read-only replay requires neither a model nor a tokenization service.

<a id="local-summaries"></a>
## Summarize older history locally

Set `cfg.Context.AutoCompactTokens = 32768` before creating a new session. Zero disables the policy. The target must exceed `MaxTokens + Window.Margin` and may be at most 2³⁰. [The external consumer example](../examples/embed/compact_test.go) uses the public API with a hard byte limit.

The runtime measures the complete encoded request including tools, system messages and feedback. It tries to reduce input at 80% of the smaller of the local target and any hard token window, after subtracting reserved output and margin. It uses an exact count when available and otherwise estimates one token per three bytes, rounded up. Byte pressure, configured triggers and insufficient remaining budget can also prompt selection. The target is advisory. Hard limits and reservation rules below still apply even when no history can shrink.

The selector tries older complete groups first, with at most 24 previews per request. It keeps user instructions, corrections, call IDs, arguments and result order. It protects the most recent tool groups and completed single-step text exchanges separately, one each by default. Approval, denied or uncertain outcomes, host summaries and reverted groups stay intact. Explicit excerpt settings keep their usual behavior. When possible the selector draws from the original filtered result behind a clip, so quoted lines can come from beyond the initial prefix. With `AuthorizeContext`, allow `summarize` and `read` for the selected sources. Later reads recheck access.

The default sampler uses the original lines of each message. An assistant JSON object or a tool named `read` gets no special treatment. An embedding host can set `Context.VersionedTextTool` to one registered read-only tool when enabling automatic summaries. The coding CLI selects its workspace `read` tool. For this tool only, an eligible successful result can expose line breaks inside `content` and include an untrusted `reported_revision`. The filtered result must match Go's compact `json.Marshal` encoding of exactly two string fields in order, `revision` (64 hexadecimal digits) and nonempty `content`. Additional or ambiguous fields and noncanonical encodings fall back to ordinary sampling. A quoted operation or revision never counts toward task checks.

Older assistant replies and tool results stay in their original roles. Each replacement carries a source reference and line numbers. Local rules sample early and recent lines about decisions, revisions, constraints, work, evidence and pending items in source order. Long lines have bounded excerpts. The labels and quoted values are untrusted. These rules cannot resolve conflicts, prove completion or guarantee recall. Repeated selection uses original records and retains eligible prior choices. It never summarizes a generated summary.

`ReplayView.Messages` remains canonical. `Context.Messages` reflects persistent edits. `Context.Auto` describes the last frozen primary request, with group indices into canonical history. A missing pre-selection wire size is recorded as -1. No local summary changes the edit version or uses a summary meter. The log still holds full source history, so replay cost and log size can grow.

### One smaller request after a rejection

Only the first native primary attempt can qualify. The client requires an isolated, complete JSON error with `error.code=context_length_exceeded` on HTTP 400, 413 or 200, or a complete first SSE error followed by clean EOF with an optional `[DONE]`. For a streaming request, HTTP 200 may carry this error as `application/json` (including media type parameters). The client bounds the error document to 64 KiB and the configured response limit. Other JSON documents cannot substitute for a successful stream. A bare 413 retains its existing failure classification. Mixed choices or usage, visible output, output truncation, refusal, other status codes and transport errors cannot initiate this recovery. Ordinary retry rules still apply separately.

The runtime checks the original payload and tool availability, then requires additional eligible history and a decrease in both encoded bytes and estimated input. It keeps feedback and pending input unchanged. The replacement consumes one step and needs a spare attempt, time and a fresh reservation after charging the original. The replacement cannot trigger another retry or truncation correction. A correction cannot initiate this recovery. After a crash, an open recovery or uncertain dispatched model attempt in this mode stops, even with `RetryUnknown`. Check [the event sequence](event-contract.md#window-recovery) and [upgrade rules](log-compatibility.md#local-summaries).

## Set limits for a single request

Configure the existing `api.Options` before calling `core.New`. This example caps the size in bytes of the actual JSON sent to the model. At 85% of the limit, the runtime tries to shorten older groups of tool calls and results.

```go
cfg.Window = ports.Window{
    MaxBytes: 64 << 10, TriggerPercent: 85, Revision: "chat-template-1",
}
cfg.Context.KeepRecent = 2
```

- `Window.Tokens` caps the context window for one request. The available input capacity is `Tokens - MaxTokens - Margin`. Custom adapters can implement [ports.TokenCounter](../api/ports/window.go) to count tokens locally using the final payload and the server's template. If the runtime cannot establish an upper bound, it returns `ErrWindowUnknown` without sending the request. Set `ByteUpperBound` explicitly only if the host can guarantee that the byte count covers every input token. The runtime uses the counter even when only `MaxBytes` is set or the per-request window is disabled. Exact counts take precedence. If unavailable, byte counts serve as a fallback only on routes that declare a trusted upper bound.
- Explicitly setting `TokenBudget`, `MaxTurnTokens`, or `MaxCostMicros` enables a hard budget. If the runtime refuses to send because a hard budget requires a trusted input bound and none is available, the error matches both `ErrLimit` and `ErrWindowUnknown`. With all three unset, the existing local resource limit of 1,048,576 remains in effect. Without metering, the default mode estimates usage from bytes and provides no cost guarantee. If reliable usage is unavailable after dispatch, the runtime conservatively charges the full reservation.
- Retries reuse the same logical request. The failover route measures its own payload. An empty `FailoverWindow` inherits the primary route's limits. If the same input cannot fit on the failover route, processing stops. Both routes share `Price`. The host must supply an upper bound on pricing that holds for both routes. Leave the failover route unconfigured if you cannot guarantee this.
- For each new logical request, the runtime checks the final payload against the session, turn, and cost budgets before admitting the user message. A rejected claim closes separately, preserving later messages, existing history, and actual charges. This preview incurs no charge. Each actual attempt gets its own reservation.
- Subscribe to `request/failed` to inspect the route, window, measurements, versions, pricing, and remaining allowance. `preflight.stage` distinguishes logical serialization, adapter preparation, wire payload, route window, and budget checks. The logical request and the complete wire payload each have an 8 MiB limit, checked before tokenization. If logical processing stops early or preparation fails, `wire_bytes=-1` indicates that no complete payload exists. Failure evidence retains only known lengths, digests, and the basis for the decision.
- If the adapter's Prepare method returns an invalid payload or a deterministic protocol or configuration error (including `ErrModelTooLarge`), the runtime records `prepare_failed` and skips dispatch. Cancellation, timeouts, and transport failures retain their own reasons. An oversized response produces `response_too_large`. Exceeding the policy buffer produces `output_buffer_exceeded`. For HTTP 400 the native client reads at most 64 KiB, subject to the response limit, and classifies the input as exceeding the window only if complete JSON explicitly specifies `error.code=context_length_exceeded`. HTTP 413 retains the input window classification. For all other statuses, including 429 and 5xx, the client checks the length first if known. For a successful response of unknown length, it reads at most one byte beyond the limit, solely to detect overflow. The entire non-streaming response or the blank line terminating an SSE event must fit within the limit before the client passes the content to local review. Earlier valid frames already committed remain visible. These limit and preparation failures do not trigger ordinary retries. Dispatched attempts settle as usual.
- The native client accepts complete usage for the current attempt only at a valid terminal state. A stream must also reach `[DONE]`. Usage may appear in the terminal frame or in a single subsequent usage frame. Invalid tool argument strings, arguments that fail the object constraint, a delivery refusal, revoked access, cancellation, or truncation with `length` never reverse confirmed charges. Usage from an unfinished response, duplicate readings, missing fields, or invalid values cannot replace a reservation. All-zero readings still mean unknown usage. The runtime does not trust usage returned with an error by a conventional external adapter. Adapters that implement [independent terminal metering](event-contract.md#adapter-meter) can supply verifiable usage for a failed attempt.
- On a retry over the same primary route, the runtime checks the effective quote against the frozen payload, metering method, and readings. A mismatch records `metering_conflict` and the previous terminal reason, stops retries, and preserves unclaimed input. Switching routes produces a separate quote for the actual failover route.
- The ledger caps cumulative tokens and cumulative cost in micro-units at 2⁶² each, even without an application-level cost limit. Trusted usage above the reservation pauses the session. Inspect `budget/reconciliation-required` for actual usage, the variance, and whether the charge was booked. The runtime books the actual amount when it can represent it. It never records a fictitious settlement for an amount it cannot represent.
- A zero `TriggerPercent` triggers compaction only after a limit is exceeded. Set `Context.ExcerptBytes` to shorten long results proactively. If pressure triggers compaction or context tools are enabled and no excerpt length is set, the default is the first 256 bytes, ending on a UTF-8 character boundary. Each excerpt includes a locator. If protected content still exceeds the window, the runtime returns `ErrModelTooLarge`. The 8 MiB safety limit still applies to the outer request.
- Use `Profile` to identify the data domain and the versions of the adapter and callback semantics. Use `Revision` to identify the metering and template versions. Start a new session after a configuration change. Recover existing sessions with their original configuration.

## Inspect, propose, and revert changes

The `Messages` returned by `rt.Replay` preserve the originally committed messages. If context settings or authorization callbacks are enabled, or the log contains view evidence, `Context.Messages` shows the current derived view and `Context.References` maps original message indices to tool references. `Context.Evidence` holds the most recently frozen primary route measurements. Later edits leave them intact. Older logs with zero-value settings retain their original output.

Before admitting input for a new request, the runtime previews compaction with the current tools, feedback, and pending input. If compaction increases pressure, exceeds a limit, or loses authorization, the runtime discards the proposal and records the decision. After a successful commit, it rebuilds the payload from committed history and checks it again before dispatch. Edits to an idle session preview only the history available at the time. The next turn gets its own checks.

Use [api.ContextEditor](../api/context.go) to submit a conditional edit to an idle session. The host supplies `AuthorizeContext` to check the current principal, source, version, operation, and range. In the example, `i` is the index of the selected tool message in the history.

```go
editor, ok := h.(api.ContextEditor)
if !ok {
    return ports.ErrConfig
}
v, err := rt.Replay(ctx, tenant, id)
if err != nil {
    return err
}
_, err = editor.EditContext(ctx, ports.ContextEdit{
    ExpectedSeq: v.LastSeq, BaseVersion: v.Context.Version,
    Reference: v.Context.References[i], Summary: "Stock checked. 3 books left.",
})
return err
```

To revert, replay again and pass fresh values for `ExpectedSeq` and `BaseVersion`. Set `RevertsSeq: v.Context.LastEdit` and omit `Reference`, `Turns`, `Summary`, and `Meter`. You can revert only the most recent unreverted change on this branch. The compensating edit appends a new version. The runtime no longer shortens the restored group automatically, but you can submit another explicit proposal. On conflict, replay first and check for user corrections. A rejection record can also advance the end of the log. If the last batch changes while the host waits for authorization or a preview, the stale edit cannot append a rejection to the new turn.

**Automatic compaction.** The runtime excludes whole groups that are protected or lack permission for compaction, then selects candidates by estimated net savings and chronological order. It previews individual groups and complementary combinations against the metrics under pressure, retaining candidates beyond the first eight groups. If the selection fails, it works backward through the selected set to remove groups that hurt the result and adds groups that relieve pressure on the other metric as needed.

When both bytes and tokens constrain the request, the runtime tracks the best measured combinations with a remaining byte shortfall and a remaining token shortfall separately. It favors combinations with a smaller shortfall and more headroom on the other metric. If both readings tie, it prefers to keep earlier content in its original form. If removing or adding one group still leaves the request over the limit, the runtime can try one more step on these two sets of candidates. It deduplicates by group identity and runs at most 24 previews. The original measurement and the final check after commit fall outside this count. This bounded search cannot guarantee a global optimum.

**Tool proposals.** Automatic excerpting runs only when there is no proposal. Multiple proposals, invalid references, no net savings, stale proposals, or insufficient permissions all leave the original view intact and record the reason for rejection. Recovery proceeds from the committed tool groups and rejection events. If the original view still exceeds a hard limit, the runtime rejects the request. A subsequent independent edit checks the version and permissions again.

The metric that triggered compaction must decrease, and every hard limit must still hold. For example, when only the byte window is exceeded, a reference may add a few tokens if the payload shrinks and still fits the token window and budget. For proactive compaction without pressure, each configured window metric and the input token count used by a hard budget must decrease. After commit, the runtime measures the persistent view again.

**Protected tool groups.** Only older, complete, authorized groups consisting entirely of read-only tools can be shortened. By default, the most recent assistant step is protected. Increase `KeepRecent` to protect more steps. The original user, system, and assistant messages and all call/result pairings remain intact. Groups involving approval, pending work, or rejected calls are ineligible. Each summary is limited to 4096 bytes and always treated as untrusted `tool` content. The group as a whole must shrink both in raw form and after JSON encoding. Tools should redact sensitive information before returning results. The trusted host must protect the log and replay output.

<a id="text-summaries"></a>
## Summaries across turns in long text-only sessions

Before creating the session, enable `cfg.Context.TextSummaries = true` and configure `cfg.AuthorizeContext`. You do not need to register context tools. On its own, this setting does not generate summaries, make inference calls for them or resend rejected input. The host can compact proactively near a limit. After a window failure, it can compact first and then resubmit any input that still needs processing with a new command ID.

- **Select a range.** Select only completed, single-step question-and-answer pairs with no tool calls. `KeepRecent` protects the most recent complete text turns, one by default. System prompts, approvals, tool groups, interrupted prefixes, and pending history are ineligible. The keys in `Context.TextTurns` are indices of user messages in `ReplayView.Messages`. Select consecutive references in their original order. Each covers one question and answer. A range cannot cross a tool group or split an active summary. References from other branches or earlier versions are invalid.
- **Preserve instructions.** By default, only assistant replies can be shortened. The runtime preserves every user message and correction verbatim and in order. A trusted host can mark standalone source material as `ports.InboxEntry{Text: data, Summarizable: true}` at injection time so that both the material and its reply can be shortened. Never pass this flag through from a client or mark input that also contains goals, constraints, or corrections. Steering entries cannot carry the flag. The kernel does not infer the meaning of the text.
- **Authorize and meter.** The host checks `user` and `assistant` access using `ContextAccess.Role`, the original session, the event sequence number, and the full byte range. Once enabled, reading and reusing completed text pairs requires authorization, even before summarization or after a revert. The host authorizes, generates, and verifies summaries. If it uses an external model, it must handle reservations, charges, failures, and recovery separately and disable tools and recursive summarization. The kernel accepts only completed results.
- **Commit.** Call `EditContext` at the end of the latest committed batch while the session is idle. In this example, `i` is the original index of the first turn, `summary` is a summary the host generated locally from the original text of two turns, and `receiptID` is unique within the branch. Replay again before the next compaction. You can include more original pairs as long as the new selection covers the previous summary in full.

```go
v, err := rt.Replay(ctx, tenant, id)
if err != nil {
    return err
}
first, second := v.Context.TextTurns[i], v.Context.TextTurns[i+2]
if first == "" || second == "" {
    return ports.ErrContextRejected
}
_, err = editor.EditContext(ctx, ports.ContextEdit{
    ExpectedSeq: v.LastSeq, BaseVersion: v.Context.Version,
    Turns: []string{first, second}, Summary: summary,
    Meter: &ports.SummaryMeter{ID: receiptID},
})
return err
```

A summary is limited to 4096 bytes and appears in the derived view as an `assistant` message marked `[untrusted summary]`. The edit must reduce the overall size of the text. The actual payload must also pass the window, token, and budget previews. If the preserved instructions or recent replies alone exceed a limit, the edit still fails. `Context.Evidence` describes the last frozen request. You cannot use it as a fresh measurement after an edit.

For local compaction, the only metering information required is a receipt ID. For external inference, also supply `Usage` and `CostMicros`. `Context.SummaryMeters` lists only the receipts accepted on this branch. Reverting an edit does not refund charges, child branches incur no duplicate charges, and the main request ledger stays separate. The host must reconcile external costs for unaccepted proposals separately. A revert still requires the original text to pass the window checks. See the [rolling compaction example](../test/text_summary_test.go) and the [fork and revocation example](../test/text_summary_fork_test.go).

## Let the model read the original content on demand

The following tools require `Context.Tools`, `Policy`, and `AuthorizeContext` together. They use the same discovery, argument checks, dispatch, and result ledger as ordinary tools. When a successful tool result exceeds `MaxToolResultBytes`, its first delivery already includes `[ref:…]`. Range readback works even if the excerpt is shorter than `ExcerptBytes`. The model passes only the 64 hexadecimal characters after `ref:`. Each reference is bound to the current tenant, data domain, branch, version, source event, and content. A content digest cannot retrieve data, and a reference grants no permission.

| Tool | Parameters and results |
| --- | --- |
| `context_read` | `reference`, `offset`, and `limit` select a range of the stored tool result in UTF-8 bytes. Each call reconstructs the source from the persistent log and checks authorization. The limit is 4096 bytes per call. Out-of-bounds ranges, split characters, and invalid sources are rejected. |
| `context_propose` | `reference` and `summary` propose a replacement for a complete older group. `proposed` acknowledges receipt only. A step can have at most one proposal. If several proposals succeed in one step, the runtime rejects them all. Once the whole group closes, the sole writer revalidates the proposal and decides whether to commit it. |

`AuthorizeContext` checks compaction and read permissions separately. `summarize`, `revert`, and `excerpt` authorize only the named operation. Creating a summary or excerpt of ordinary results also requires a `read` check for every root source in the group. In these checks, `Offset` is zero and `Limit` is the byte length of the original content after filtering. This can exceed the 4096-byte limit for one `context_read` call. When upgrading an existing callback, support both the full source range and subranges requested on demand. Keeping the original session configuration lets you reconstruct old logs without migration.

The runtime rechecks read access on replay, recovery, each subscription frame, delivery of historical receipts, and subsequent dispatch. It still checks the original source after a compensating edit. An embedded application without callbacks can continue to use automatic excerpts. Removing a callback cannot lift restrictions on an existing controlled session. After a [fork](fork.md), use the child session's references. Parent references no longer apply. For dynamic revocation, also configure `AuthorizeForkSource` to recheck each ancestor in turn. Compaction preserves the full results and still incurs the cost of reading history for validation before dispatch.

A fork point or the end of a subscription from a writer that has released its lease may precede the parent's first summary. With callbacks enabled, creating a fork, delivering inherited content, or draining an old subscription triggers checks on ordinary tool results eligible for compaction within that prefix. Even if there was no summary at the cutoff, delivering history requires the host to authorize the full ranges of these sources and any subranges previously read back. The child session never loads parent messages after the cutoff.

Readback always uses the filtered tool output. Suppose a first read returns 500 bytes at offset 4500 and a second read requests 9 bytes at offset 320 within that result. The callback sees the original tool's session, message sequence number, call ID, and a 9-byte range starting at offset 4820. Requests outside the previous readback range are rejected immediately. Further excerpting, compaction, and forking preserve this mapping. Authorization callbacks must tolerate concurrent and repeated checks and cannot rely on the number of invocations. If read access lapses or a required callback is missing, a session containing material read back from a tool blocks further dispatch, replay, and subscription delivery until authorization is restored.

Run `go test -count=1 -run 'Context|Audit' ./test ./internal/projection` and the [external embedding tests](../examples/embed/history_test.go) to check the full flow.
