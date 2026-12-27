# Workspace coding sessions

[CLI overview](../README.md) · [Approval and recovery rules](approvals.md)

Only `harness code` registers workspace tools. Starting a session lets the model **read eligible files without another prompt**. File contents, tool results and session history can reach the selected endpoint. Choose a small, trusted, disposable directory free of secrets. Keep the state directory private and outside the workspace. Protect the JSON output too.

For interactive review, steering and cancellation, see [Live CLI sessions](live.md). The examples below use separate invocations.

## Try a change

Use macOS or Linux, a trusted Go installation with `gofmt` on an absolute PATH outside the workspace, and a Chat Completions endpoint that supports tool calls. After [building the CLI](../README.md#try-it-locally), try this example with a running local endpoint.

```sh
work=$(mktemp -d)
state=$(mktemp -d)
printf 'package p\nvar x=1\n' > "$work/example.go"

coding_session() {
  ./harness code --workspace "$work" --dir "$state" --session example \
    --endpoint http://127.0.0.1:8080/v1/chat/completions --model local "$@"
}

coding_session --prompt 'Read example.go, rename x to y with edit, then read it again and run check.'
coding_session --action pending
```

Keep the same paths, session ID, model, endpoint and optional `--stream` and `--use-env-key` flags across invocations. The session binds the workspace path and directory identity, tool definitions and formatter installation. Changing them can prevent continuation. Use `./harness replay --dir "$state" --session example` to inspect the full history without a model or workspace.

Each invocation prints a JSON object. Check `status`, `cwd` and `limits`. At `awaiting_approval`, inspect `proposals`. For each item check its `tool`, `path`, `revision`, full `before` and `after` strings, and any `command` array. For a check, the file text goes to the displayed command on standard input. Treat all model messages and file text as untrusted. Copy tokens only from the corresponding top-level report fields.

Choose one action at a time, replacing the quoted placeholder with the actual token.

```sh
coding_session --action approve --token 'token from the reviewed proposal'
coding_session --action reject --token 'token from a different undecided proposal'
coding_session --action cancel --token 'cancel_token from the paused turn'
```

- `pending` reads the log and recomputes previews without dispatch. Each proposal token identifies one session, approval group, call and argument digest. A token selects a decision target. Anyone with access to the local state and CLI can make decisions.
- Each edit, write and check needs its own decision. The entire batch waits until all decisions are recorded. The last decision can run approved operations and continue the model immediately. Check `messages` for ordered results and `proposals` for the next pause. Rejection skips just that call. Canceling a still-pending turn skips the whole batch, including earlier approvals.
- The group has a ten-minute deadline. A stale or invalid target cannot be approved. Reject it or cancel the turn. A change detected after approval also prevents the operation. Ask the model to read again in a fresh step.
- Ctrl+C requests shutdown of active work. Completed changes remain in place. After an interrupt or lost response, inspect `pending` and use `coding_session --action resume` to recover, settle an expired group or finish a recorded handoff. Resume can run previously approved work. For a new turn, use `coding_session --action resume --prompt 'Read example.go again.'`.

## Required reads and writes

Use a fresh session to require evidence before accepting a deliverable. The option is off by default. It works with ordinary responses, `--stream` and `--live`. Run each command separately. Review the proposed change before deciding.

```sh
work=$(mktemp -d)
state=$(mktemp -d)
printf 'sample input\n' > "$work/input.txt"
checked() {
  ./harness code --workspace "$work" --dir "$state" --session copy \
    --endpoint http://127.0.0.1:8080/v1/chat/completions --model local \
    --require read:input.txt --require write:result.txt "$@"
}
checked --prompt 'Read input.txt and copy it into result.txt.'
checked --action pending
checked --action approve --token 'token from the current proposal'
checked --action resume
./harness replay --workspace "$work" --dir "$state" --session copy \
  --require read:input.txt --require write:result.txt
```

Specify 1–16 distinct `read:PATH` or `write:PATH` items. Use the [workspace path rules](#tool-and-concurrency-limits) and avoid colons and surrounding whitespace. Each path must have an existing parent. A file may be absent when starting. Paths are sent to the model as JSON in the system prompt. Order assigns item numbers. Repeat the same items in the same order for every action and replay. Keep the model, streaming mode, policy, budget and other session settings on writable commands. Tracing can change. Plain runs and the separate `--go-test` workflow do not accept these conditions.

Read `completion.status` alongside the original runtime `status`. A natural answer can close a turn with `status: completed` while the task is blocked. Check `completion.reason`, `completion.missing` and `task_history` for the current assessment and the recorded decisions at earlier stops. Full replay includes each original command receipt.

| Delivery status | Meaning |
| --- | --- |
| `completed` | A recorded completion matches the latest workspace evidence. |
| `continue` | Feedback was recorded for the same task. The normal dispatch checks still apply. |
| `paused` | Review the outstanding approval before work continues. |
| `blocked` | Evidence is missing or unreliable, or a policy, deadline or resource limit prevented progress. |

A running command exits 1 on an incomplete stop or error. It can exit 0 at a valid approval wait. Successful `pending`, `replay`, `cancel` and final `verify` commands report their own success. A manual verification can resolve an unknown write without establishing a successful tool result. A rejection prevents further requests for the task. Cancel any remaining pending group or settle the other decisions. A canceled or rejected result can be recorded without tool dispatch.

### Task result scope

For both checked tasks and goals, `completion.scope` is `latest_task`. The existing `completion.status`, reason and evidence apply to the **latest started user task**. To check the original assignment, require `completion.first_task.status == "completed"`. This is task 1 of the session even after restart. If no task has started, `missing_task` has no number or result list.

`completion.task_number` counts tasks from 1. `completion.tasks` lists each number, status, reason and `history_end` in start order. Slice `task_history` from the preceding end (initially 0) up to but excluding this end to obtain the task's natural stops. A failure can have no stops. Steering, automatic feedback and additional goal rounds stay in the same task. Only a started user follow-up gets a new number. Numbers convey no control authority.

The first result is also the latest for a single task. Earlier results record the outcome at handoff. The latest result incorporates current workspace checks. Full replay, pending, resume and progress pages with the checked contract report the same scope. A progress page carries the assessment even when its cursor excludes earlier decisions. Live reports omit control IDs.

| Started tasks in order | Latest status | First task | Run exit without other errors |
| --- | --- | --- | --- |
| Missing evidence when `/follow` takes priority, then success | `completed` | `blocked / follow_up_queued` | 0 |
| Success, then a follow-up with no progress | `blocked` | `completed / satisfied` | 1 |

A valid pause can also exit 0. Use the numbered result for the task you intend to accept. Later tasks cannot supply evidence to earlier ones.

### Evidence and limits

- Only complete, ordered tool groups from this user task count. A read must return the actual contents and revision. An approved whole-file write or unique edit must create or change the file. Its receipt contains the new revision, content SHA-256 and change indicator. Read an existing target in this task before changing it. A change invalidates a previous read, so require a fresh read of the final version when both operations name one file.
- For an existing file, finish a separate read batch before requesting a write or edit. A verified change in the same task can supply the next revision. A revision from a previous user task or a read in the proposed batch cannot. The CLI checks this before requesting approval and again at handoff and execution. A missing write prerequisite blocks every proposal in that batch, including `check`. Independent reads can still run. If `completion.reason` is `read_before_write`, follow `completion.hint` in a fresh task. Reject or cancel any blocked proposal left by an older version. Exclusive creation with revision `missing` still needs approval.
- The CLI compares the latest observations to current bytes and file identities, including inputs. A changed input, stale target or unavailable file can block progress. After an external change, replay can show a historical completion alongside `input_changed`. This check cannot prove that the model used the data correctly, detect every temporary change or guarantee future contents. Keep concurrent writers out.
- Missing items can trigger at most two follow-ups. Each names only outstanding numbers and operation kinds with fixed instructions. Earlier conversation and tool history remain in the normal request. A follow-up must resolve at least one previously missing item to earn another. No follow-up starts with fewer than two steps left. Steering stays in the current task. A queued user follow-up takes precedence and starts a new evidence boundary.
- Each task has 25 steps, one attempt per step and a 30-minute absolute deadline including approvals and process gaps. Each approval also has its own ten-minute limit. Truncation correction and a smaller request after a confirmed context rejection can each consume one extra step per task when enabled. All requests share the session ledger. Check `task.steps`, `task.feedback`, `task.attempts`, `task.tool_dispatches` and `task.tool_results`. A reservation or dispatch record alone cannot establish network delivery or execution. Estimated tokens are separate from measured input and output.
- For both ordinary checked tasks and goals, handle `request_timeout` when the native request expires first and `deadline` when the absolute task deadline wins. An earlier approval expiry yields `approval_timeout`. A later cancellation may close the turn as `canceled` while the attempt keeps its first timeout. Inspect `task.attempts` as well as `task.failure`. Replay keeps recorded reasons, including earlier `budget_exceeded` classifications. Update consumers that enumerate reason codes before upgrading writers.
- Replay needs no model configuration or credentials. It rechecks local files without running tools or hooks. Add `--after SEQ` with the last delivered cursor to receive only later progress and the current assessment. Keep the original workspace and formatter available. See [compatibility and recovery](log-compatibility.md#task-checks).

Run `go test -count=1 -v -run '^TestTask' ./cmd/harness ./internal/agent` for synthetic JSON and SSE examples, approval handoffs, interruption points and negative cases.

## Coding goals

Use `--goal` on a **new** session to give one task several bounded rounds. A step is one model request opportunity. A round is a turn with its own command and receipt. A natural answer ends the round after any steering is consumed. Accept a goal only when its [numbered result](#task-result-scope) is `completed`. For a single goal check `completion.status`. A turn receipt of `completed` alone can accompany missing evidence, a pause or a blocked goal.

For example, use a trusted local endpoint and run the commands separately. The model may finish in fewer rounds or ask for approval at a different point. Inspect the current report before choosing an action.

```sh
work=$(mktemp -d)
state=$(mktemp -d)
printf 'pond\n' > "$work/source"
goal_session() {
  ./harness code --dir "$state" --workspace "$work" --session uppercase \
    --endpoint http://127.0.0.1:8080/v1/chat/completions --model local \
    --goal --require read:source --require write:copy --require read:copy "$@"
}
goal_session --pause-after-round --prompt 'Uppercase source into copy and read it back.'
goal_session --action pending
# At round_boundary, resume without a prompt.
goal_session --action resume
# At awaiting_approval, inspect the path, revision and full proposed content first.
goal_session --action approve --token 'reviewed proposal token'
./harness replay --dir "$state" --workspace "$work" --session uppercase \
  --goal --require read:source --require write:copy --require read:copy
printf 'POND\n' | cmp - "$work/copy"
```

The ordered conditions assign one-based numbers and bind the session. Order does not prescribe the sequence of tools. Each read must observe the latest version, so a read followed by an edit of that file leaves the read outstanding. A changed write or edit satisfies a write-only condition without an extra read-back. The original [workspace rules](#evidence-and-limits) still require a known baseline for an existing target. An exclusive creation can use revision `missing`. Evidence establishes operations and current versions. Check the transformation independently, as with `cmp` above. An external change can revoke current success while leaving the original receipts and decisions intact.

### Running and stopping

- Repeat `--goal`, the same ordered conditions, workspace and [session settings](#try-a-change) on every coding action. A changed permission, model, endpoint, transport, budget or bound limit fails the configuration check. Use 1–16 distinct conditions. A required write conflicts with `--hook-read-only`. The separate `--go-test` workflow retains its passing-retest requirement and cannot use goals.
- Ordinary JSON is the default. For SSE, add `--stream` to the helper before starting. Use `--live` on start or resume for [interactive control](live.md). `/steer` stays inside the same goal. A queued `/follow` takes priority at a natural stop and starts a separate task under the same conditions, with a fresh evidence boundary and the shared session ledger. It cannot complete the earlier goal. Full replay preserves earlier counters in `past_goals`.
- `--pause-after-round` applies to this invocation. It stops only when another goal round is eligible. The next command is already accepted. Use `--action resume` to claim it, optionally pausing again. An approval wait still requires the individual decisions. Use `--action reject --token 'proposal token'` to reject one item or `--action cancel --token 'cancel_token from pending'` to cancel a waiting batch or queued round. Cancellation preserves previous effects. An unknown write needs [independent verification](#unknown-writes). A verification cannot supply missing tool evidence.
- Review `task.goal.round`, `task.goal.round_steps`, total `task.steps`, and the absolute `task.deadline`. Each `task_history` entry records a natural stop, missing items, newly satisfied numbers in `added`, and any next command. The historical `task.goal.reached` list never grants credit twice. Compare `completion.satisfied` and `completion.missing` for current evidence. A live report omits command IDs. Full replay includes the receipts.
- The existing task checker schedules **one** continuation only when items remain and this round first satisfied at least one condition. Feedback lists only outstanding numbers, operation kinds and a fixed instruction. Other conversation and tool data remain subject to the normal model context policy. Without `--goal`, the ordinary two-follow-up policy still applies.

| CLI option | Default | Accepted range |
| --- | --- | --- |
| `--goal-rounds` | 8 | 1–16 |
| `--goal-round-steps` | 6 | 2–25 |
| `--goal-steps` | 24 | 2–25 across the goal |
| `--goal-timeout` | 15m | Positive Go duration up to 30m |

The first limit reached wins. A new round needs two remaining steps and room in the ledger for two reservations at the latest quote. If this check stops the goal with `budget_exceeded`, the completed round keeps its verified `added` and cumulative `reached` items. Actual request sizes can grow, so every dispatch still needs its own preflight. Each step allows one attempt, 1,024 output tokens and up to two minutes. The CLI limits request and response bodies to 1 MiB each. [Session budgets](#session-token-budget), tool limits and the ten-minute approval cap still apply. The absolute goal deadline also bounds approvals and includes process gaps. When it expires first, the reason is `deadline`, including during a model request or an approval pause. A model request that times out independently reports `request_timeout`. An earlier approval timeout still reports `approval_timeout` after settlement. Optional argument correction and context recovery can each consume one extra step **per goal**, within the round and total limits. The existing restrictions on recovery of a corrective request still apply.

| Report | Interpretation |
| --- | --- |
| `completed / satisfied` | All conditions held at a natural stop and remain current. No further round runs. |
| `paused / round_boundary` or `paused / awaiting_approval` | The next round or a tool group is waiting. |
| `continue / missing` | A continuation was accepted. Recovery can claim an intact, unsent command. |
| `no_progress`, `follow_up_queued` | No new condition was satisfied, or user work took priority. |
| `step_limit`, `round_step_limit`, `round_limit`, `deadline`, `budget_exceeded` | Insufficient resources. Restarting cannot replenish them. |
| `request_timeout`, `approval_timeout` | The request or approval window expired before the task deadline. |
| `input_changed`, `stale_proposal`, `approval_rejected`, `denied`, `canceled` | Inspect the files and decisions. No new goal round is scheduled. |
| `unfinished_turn`, `pending_handoff`, `needs_verification`, `outcome_unknown` | Inspect the log before recovery. Uncertain dispatches are never automatically repeated. Inconsistent batches can fail replay outright. |

Running exits 0 on success or a valid pause of the latest goal, and 1 on a blocked latest goal or error. Successful inspection, cancellation and final verification report their own success. A terminal resume without work leaves the log untouched. Replay requires the workspace, formatter, local state and ordered goal contract. Omit model settings and credentials. Add `--after SEQ` for the committed progress suffix. Cursors count **session event sequences**, including hidden events. Save the last sequence delivered. Each goal `task/checked` progress event includes the round, its step count and reason.

Inspect `task.attempts` for reservations, recorded dispatch, response start, usage or estimate, settlement and outcome. A recorded dispatch can precede a hook veto. An unknown price is reported as `unknown`. See [migration and recovery](log-compatibility.md#goal-rounds). Run `go test -count=1 -v -run 'TestGoal|TestTaskApprovalRecovery' ./cmd/harness ./internal/agent` for deterministic loopback and fault-injection tests.

## Loop hooks

Add `--hook-trace` to any `code` invocation for best-effort JSON lines on stderr. Look for the `hook` field among live progress and repeat notices. The regular report stays on stdout. This works with ordinary JSON responses, `--stream` and `--live`. Tracing can change between processes. A read-only `pending` or `replay` produces no hooks.

Start a **new** session with `--hook-read-only` to deny `write`, `edit` and `go_test` even after approval. The registered `read` tool and approved `check` remain available. This setting still allows reads to reach the model, local state updates and usage charges. Keep the flag on every writable invocation, including approval, rejection, cancellation, verification and resume.

```sh
inspect_session() {
  ./harness code --workspace "$work" --dir "$state" --session inspect-only \
    --endpoint http://127.0.0.1:8080/v1/chat/completions --model local \
    --hook-read-only --hook-trace "$@"
}
inspect_session --prompt 'Read example.go and suggest a change.'
inspect_session --action pending
```

A user rejection yields `approval_rejected` without a tool dispatch. An approved write can reach `tool.before` and still produce `tool.blocked` with `code=hook_denied`. Its paired result is `denied`. In both cases the original function stays uncalled. Only native structured tool calls enter this path. Text that resembles a command has no authority.

Go hosts can register [trusted in-process hooks](../api/ports/hooks.go) before `core.New`. Run the [offline example](../examples/embed/hooks_test.go) with `go test -run '^TestExternalHooks$' ./examples/embed`. See [ordering, timing and delivery limits](event-contract.md#loop-hooks) and [session binding](log-compatibility.md#loop-hooks).

## Local context summaries

Start a new session with `--auto-compact`. The optional `--context-tokens` target defaults to 32768 and includes the output reservation. Use the same settings on subsequent invocations, including approval and resume. JSON, `--stream` and `--live` use the same policy.

```sh
inspect_files() {
  ./harness code --workspace "$work" --dir "$state" --session volumes \
    --auto-compact --context-tokens 16384 \
    --endpoint http://127.0.0.1:8080/v1/chat/completions --model local "$@"
}
inspect_files --prompt 'Read the notes in order and list decisions that still apply.'
inspect_files --action resume --prompt 'Include unresolved questions.'
```

The [local selector](context.md#local-summaries) quotes older history without calling a second model. It preserves user instructions and recent tool groups. It can miss facts or quote outdated decisions. Check originals before acting. A tool-shaped string in ordinary text stays text. Only structured calls can request an operation, and only a successful test of the current snapshot counts as a verified repair.

The optional `compact` report describes the last frozen primary request. Compare `before_bytes`, `wire_bytes`, `estimated_input` and the original assistant indices in `groups`. The local estimate cannot establish provider usage or authorize a hard budget. The normal `charged_tokens` and `estimated_attempts` fields still cover all attempts.

An explicit context rejection can consume an extra step and model request. The replacement requires a strictly smaller input and available budget. A single protected group can prevent any savings. The single-attempt `--go-test` profile allows local selection only. Neither a dropped stream nor malformed model output qualifies for window recovery. Run `go test -count=1 -v -run '^TestCompact' ./cmd/harness` for synthetic loopback checks.

## Repeated observations

Add `--repeat-reminder` when starting a new session and keep it for decisions and recovery. The option is off by default. It works with JSON, `--stream` and `--live`.

```sh
./harness code --workspace "$work" --dir "$state" --session inspect --repeat-reminder \
  --endpoint http://127.0.0.1:8080/v1/chat/completions --model local \
  --prompt 'Inspect example.go and explain the formatting issue.'
```

The first completed observation counts as one. The CLI compares consecutive `read` snapshots or individually approved `check` results, including identical nonzero `gofmt -d` exits. Tool name, arguments and full result must match. If the run reaches 3, 5 or 8, the next scheduled request includes a short system message asking the model to change approach or explain the blocker. A batch of six identical reads produces one reminder at threshold 5 with count 6. Only the consecutive run at the end of the batch matters.

Changes to arguments or output, other tools, edits, writes, tests, rejection, incomplete evidence, delivered steering, a new turn and a discarded truncated batch break the run. Waiting for approval preserves it. An unavailable file or clipped formatter output cannot establish equality. Repeatedly reading an unchanged file to wait for an external update can still trigger a reminder.

On first dispatch, a `TOOL_REPEAT` diagnostic identifies the tool, count, threshold and event sequence. Non-interactive commands flush these records to stderr on exit. Live mode displays them while running. Neither the advice nor the diagnostic includes arguments, paths, contents or hashes. Normal tool history still reaches the model. The advice counts against request limits and can increase input cost. It adds no step, grants no permission, and cannot force the model to stop. Existing transport retries keep the frozen request. With `--go-test`, each test and edit still needs approval, and only a passing test on the current revision establishes success.

Run `go test -count=1 -v -run '^TestRepeat' ./cmd/harness` for compiled CLI examples with deterministic loopback responses. The [argument identity test](../internal/event/repeat_test.go) constructs synthetic page and poll calls directly without registering new tools.

## Incomplete tool calls

By default, an output limit stops the turn. To allow one fresh model request, add the flag to the helper above and choose a fresh session ID. Run each command separately and inspect the current proposal before approving it.

```sh
short_session() {
  ./harness code --workspace "$work" --dir "$state" --session shorter --correct-truncated \
    --endpoint http://127.0.0.1:8080/v1/chat/completions --model local "$@"
}
short_session --prompt 'Read example.go and propose a small edit.'
short_session --action pending
short_session --action approve --token 'token from the new proposal'
short_session --action resume
```

The native client requires a complete response with `finish_reason=length`, unfinished tool arguments and tools offered on that step. SSE also requires `[DONE]`. The last call may still lack its ID and name. Even a complete write earlier in the batch gets no approval and never runs. The next step uses a short instruction without the discarded arguments. It repeats discovery, policy and argument checks. Only the replacement calls are eligible for execution, with fresh approval for each protected operation.

The extra request consumes a step, time and usage within the original limits. It may incur charges. A second truncation ends the turn. Missing budget, a refusal, a broken tool stream, malformed arguments on a normal finish, text alone or a fully formed batch at the cap cannot trigger correction. A dispatched correction is never automatically retried. Already committed results remain in history. Check unknown effects through [verification](#unknown-writes).

Keep the flag on subsequent writes, approvals and recovery, including `--stream`, [`--live`](live.md) and `--go-test`. The Go repair limit stays at eight steps including discarded steps. A passing retest on the current revision is still required. Plain `run` and `resume` have no workspace tools and reject the flag. Use `code --action resume` for coding sessions. Read-only `replay` takes no model flags.

## Repair a Go package

Use `--go-test` only with a small package you have reviewed and can share with the endpoint. **Approving a test compiles and runs the package, including initialization and test code.** Use a disposable copy with no secrets. Keep other writers out for the entire task. This mode requires macOS, the formatter described above, and trusted installations of `/usr/local/go/bin/go` (Go 1.24 or newer) and `/usr/bin/sandbox-exec`. Both executables and their parent directories must be root-owned, free of symlinks and protected from group and other writes. There is no fallback to unrestricted execution.

Try this example with the local endpoint from the previous section.

```sh
work=$(mktemp -d)
state=$(mktemp -d)
printf 'package sample\nfunc Twice(n int) int { return n }\n' > "$work/math.go"
printf 'package sample\nimport "testing"\nfunc TestTwice(t *testing.T) { if Twice(3) != 6 { t.Fatal("want 6") } }\n' > "$work/math_test.go"

repair_session() {
  ./harness code --go-test --workspace "$work" --dir "$state" --session twice \
    --endpoint http://127.0.0.1:8080/v1/chat/completions --model local "$@"
}

repair_session --prompt 'Fix Twice in math.go. Run the tests before and after the change.'
repair_session --action pending
repair_session --action approve --token 'token for the initial test'
repair_session --action approve --token 'token for the reviewed edit'
repair_session --action approve --token 'token for the rerun'
```

Run one command at a time. At each pause inspect the file list, project digest, executor digest and command or full edit preview. Review changes for hard-coded answers, side effects or attempts to bypass assertions. Substitute the fresh token only if the proposed operation is acceptable. Use the same `reject`, `cancel` and `resume` actions as above. Rejection ends this repair. Every approval expires after ten minutes. Use a new session for another task, a changed project or a different configuration. Repair sessions accept one prompt.

The CLI prefixes the prompt with a digest of file names, identities, contents and the execution configuration. It reconstructs progress from recorded calls and results on each restart. The model can request only one tool per step. It starts with `go_test({})`. An assertion failure returns a structured result directly to the model, including the revision, exit code, pass count, up to 16 failing names and up to 2 KiB of diagnostics. Some sensitive-looking text is redacted. Treat all diagnostics as potentially sensitive and untrusted. The model can read relevant files once each after a failure, then request a single literal edit to a file it read. An approved edit requires another test. Another failure allows another repair within the eight-step limit, including the final answer. There is one model attempt per step. The [session token budget](#session-token-budget) also applies.

**Require both `status: completed` and `repair: passed`** in the current coding report. A pass needs a complete matching package stream, exit zero, at least one passing test and no failures or skips. `runtime_status` and plain `replay` describe the recorded turn. An early answer or a later source change can leave that turn completed while the current report says `stopped`. Use `repair_session --action pending` to check the current files without dispatch. If interrupted, inspect pending work before resuming. Use the [verification procedure](#unknown-writes) for any unknown test or edit. A manual conclusion cannot supply a passing test result.

| Result or repair state | Meaning |
| --- | --- |
| `failed` in a test result | Exit 1 with failing tests and a package failure. The next step can read source. |
| `no_tests`, `skipped` | No passing evidence or a skipped test. Check build constraints and coverage. |
| `tool_error`, `timeout`, `output_limit` | Build, isolation or event stream problem, deadline reached or stdout exceeded the cap. |
| `input_changed`, `no_progress`, `early_stop` | Stale inputs, an attempted return to a tested revision or an answer before passing. |
| `approval_rejected`, `approval_expired`, `denied`, `canceled` | Operator, policy or deadline stopped the task. |
| `step_limit`, `resource_limit` | The step allowance or another runtime limit such as the token budget was exhausted. |

### Supported project and isolation limits

- Supply 1–64 regular UTF-8 `.go` files, at most 32 KiB each and 512 KiB total. Names start with an ASCII letter or digit and may contain letters, digits, dots, underscores and hyphens, up to 128 bytes. Exclude directories, links, module files, assets, cgo and third-party imports.
- The only editable regions are existing ordinary function bodies. Test files, initialization functions, imports, build constraints and signatures stay fixed. General `write` and formatter tools are absent in this mode.
- Each run uses a private copy under `/private/tmp`, a generated `go.mod` for `example.org/reviewed` at Go 1.24.0 and the fixed command `/usr/local/go/bin/go test -count=1 -json -mod=readonly .`. Platform file selection and build tags apply. No shell, custom arguments, dependency downloads or inherited environment are available. The run uses fresh home, temp and cache paths, local toolchain selection and disabled cgo, workspace and proxy settings.
- The sandbox denies network access. It permits metadata reads, system libraries, selected devices and the Go installation, confines writes to the copy and null device, and allows execution from the copy and Go installation. The CLI terminates the process group after 25 seconds, cancellation, 128 KiB stdout overflow or normal exit and removes the copy. Raw stderr stays out of model results.
- Use trusted code only. There are no hard memory, disk or process-count quotas. Forced host termination can prevent cleanup, and descendants leaving the process group can escape group cleanup.

## Session token budget

The report includes the last recorded event sequence (`last_seq`), cumulative `charged_tokens` and the number of attempts with estimated usage (`estimated_attempts`). By default the runtime uses its existing resource limits and may estimate usage.

For a hard session limit, first confirm that your endpoint's input token count, including any server-side template, never exceeds the serialized request size in bytes. Only then add **both** flags to the `coding_session` function before starting a new session and keep them unchanged across invocations.

```sh
--token-budget 65536 --byte-upper-bound
```

The runtime limits each request to 1 MiB, reserves one input token per request byte and allows up to 1,024 output tokens per attempt. If the remaining budget cannot cover that reservation, it refuses the request before contacting the model. Earlier approved operations remain in place. This depends on the endpoint honoring the bound and output limit. If a budget review is pending, follow the [budget review procedure](approvals.md#reconcile-usage-above-the-reservation) through the host API.

## Unknown writes

At `needs_verification`, stop and inspect the file independently. Match the `unverified` entry to the original tool call using the replay history. A dispatch without a known write outcome blocks further work. If you can establish the result, record `succeeded` or `failed` and a non-sensitive evidence ID.

```sh
coding_session --action verify --token 'reference from unverified' \
  --conclusion succeeded --evidence 'inspection-1'
```

If you cannot establish the outcome, use `--conclusion inconclusive` with an evidence ID. The report shows the recorded `verification` and keeps the reference in `unverified` for a later decision. While verification is required, `resume` and `verify` print the report and return a nonzero exit status. Use `pending` or `replay` to inspect the log without attempting recovery. A final conclusion resolves that reference without rerunning the write.

## Tool and concurrency limits

- `read` accepts a relative slash-separated path of up to 512 bytes. The tools reject hidden components, traversal, symlinks, multiply linked files, non-regular files and text containing NUL or invalid UTF-8. Files and replacements are limited to 32 KiB. Parent directories must exist.
- `edit` replaces one unique literal occurrence. `write` replaces the entire file or creates it exclusively with revision `missing`. Existing files require the exact revision from `read`, which covers the workspace, path, file identity and contents. Read again after a change before proposing another operation on that file.
- `check` only runs `gofmt -d` on the verified contents of a `.go` file. The CLI rechecks the workspace and formatter identities before launch. It supplies fixed arguments and a minimal environment, without a shell. It returns the exit code and up to 16 KiB of combined output. The tool timeout is five seconds. Cancellation terminates the formatter. Local filesystem calls can take longer to return.
- An advisory directory lock excludes other coding invocations using the same workspace root during each invocation. The CLI releases the lock on exit. A live console holds it even while waiting for approval. It rechecks the revision on the open descriptor before writing in place. Writes can be partial after interruption. There is no filesystem transaction or rollback. Keep other writers, overlapping workspace roots, special mounts and changes to directory structure or tool installations out of the workspace during use.

## Reproduce the checks

Run `go test -count=1 -run TestCode ./cmd/harness` for deterministic loopback scenarios with temporary directories and the real formatter. No model service or key is required.

On a supported Mac, run `go test -count=1 -v -run 'TestRepair|TestGoTest' ./cmd/harness`. `TestRepairCLI` builds the executable and uses separate processes for approvals with a deterministic loopback endpoint. It checks two failures, two edits, a passing rerun, read-only replay and invalidation after another change. Linux checks platform refusal and portable validation logic. It cannot validate macOS isolation.

- `TestCodeSession` approves an edit, rejects a write in the same batch and approves a separate check. Results reach the model in call order.
- `TestCodeBudget` checks that an insufficient budget prevents even the first HTTP request and that the session limit survives restart.
- `TestCodeCrashRecovery` exits a child process after a real file write and before the outcome is recorded. It checks read-only replay, recovery, an inconclusive inspection and final confirmation. Removing the file and resuming again verifies that the write stays resolved.
