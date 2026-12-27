# Live CLI sessions

Use `--live` with an SSE Chat Completions endpoint on macOS or Linux. It enables `--stream` and reads commands from standard input. For an ordinary model session use `run --live --prompt '...'`. Only [`code`](coding.md) enables workspace tools. Choose a trusted, disposable workspace without sensitive data. The model can read eligible files before asking for approval.

For example, with a local model serving the URL below, build the CLI from the repository root and try a small change.

```sh
go build -o harness ./cmd/harness
state=$(mktemp -d)
work=$(mktemp -d)
printf 'package demo\nvar count = 1\n' > "$work/demo.go"

session() {
  ./harness code --workspace "$work" --dir "$state" --session demo \
    --endpoint http://127.0.0.1:8080/v1/chat/completions --model local "$@"
}
session --live --prompt 'Read demo.go and propose changing count to 2.'
```

Without `--live`, `--stream` continues to select the wire protocol alone. Plain `run` still accepts its prompt on stdin. Live starts require `--prompt`. Use the same endpoint, model, streaming setting, credential option, workspace, budget and test mode on subsequent invocations.

With [`code --auto-compact`](coding.md#local-context-summaries), retain the target when resuming. A `request/failed` progress event with code `local-summary/v1` marks the rejection that consumed the recovery allowance. Check the final status to learn whether the smaller request succeeded. Queued steering and follow-ups keep their normal boundaries.

With [`code --goal`](coding.md#coding-goals), `task/checked` reports the round number, round steps and stop reason after the turn ends. Use `--pause-after-round` to exit with an eligible continuation queued. Inspect `pending` for its cancellation token or resume with the same ordered requirements. The goal deadline can shorten the approval window.

With [`code --repeat-reminder`](coding.md#repeated-observations), stderr can also show a `TOOL_REPEAT` diagnostic for the first dispatch of a logical request. This process-local notice has no replay or cursor entry. Delivered `/steer` input starts a fresh count. A queued `/follow` does so when its turn begins.

Add [`--correct-truncated`](coding.md#incomplete-tool-calls) to a new coding session and keep it on recovery. Progress shows `request/failed` with code `correct-truncated/v1` when a batch is discarded. Committed text remains visible by cursor, but the correction omits that interrupted prefix. A steering instruction stays in the current turn. A follow-up gets a new allowance after natural completion. A second truncation ends the turn with `TOOL_ARGS_TRUNCATED`.

## Give instructions

Type one command per line. Wait for a `queued` event before relying on an input surviving restart.

| Command | Behavior |
| --- | --- |
| `/steer Explain the tradeoff first` | Add an instruction to the open turn. The next safe model step consumes one steering instruction at a time in arrival order. |
| `/follow Read the changed file` | Queue a separate turn. Follow-ups start in arrival order after natural completion. |
| `/approve ID` or `/reject ID` | Decide one item using the fresh `id` on a `review` line. Replace `ID` with that value. |
| `/cancel` or Ctrl+C | Stop the active turn or cancel the pending batch. Cancel discards queued work. Completed effects remain. |

Steering and follow-ups are accepted during model output, tool execution and approval pauses. They use the encrypted session inbox. A command still being typed or awaiting admission can be lost. Input that misses the terminal commit has no guarantee of admission. After a failure, inspect outstanding entries with private replay before resuming. Without task checks a later completed turn may release queued work. The [Go repair workflow](coding.md#repair-a-go-package) remains a single reviewed task. It accepts steering, refuses `/follow`, preserves the initial snapshot and requires a passing retest after each edit.

Inspect the target, revision, proposed replacement, command and deadline where applicable. For `edit`, `before` and `after` are the old and new literals. For `write`, `after` is the entire proposed file, including an empty file if omitted. A test approval authorizes execution of the reviewed package. Use the private pending report for full file context or a masked proposal. A selector expires on decision or process exit. Re-entering the console creates new selectors. The group retains its original ten-minute deadline through partial decisions and restarts. Every item must be decided before the batch proceeds. Each approved operation still needs a valid policy, deadline and target revision at dispatch.

## Discard a queued input after a failed task

With `code --require`, including `--goal`, a failed, canceled or interrupted turn can leave accepted input in the inbox. Restart and ordinary resume leave it there. New prompts cannot pass it. After a crash, use resume to settle the interrupted turn first. Resolve any approval, unknown write or budget review before proceeding.

The same commands handle valid older checked sessions with queued input before the first task (`ready`) or late steering after completion (`completed`). These can originate from an embedding host using direct injection. Review the private queue before discarding a head. An invalid log requiring manual repair cannot use this procedure.

Use the original session settings. For example, for a live goal with one requirement, use the `session` helper above. Omit `--goal` for an ordinary checked task.

```sh
session --stream --goal --require read:demo.go --action pending
# Review the first inbox entry privately before discarding it.
./harness replay --dir "$state" --session demo --workspace "$work" --goal --require read:demo.go
session --stream --goal --require read:demo.go --action discard --token 'discard_token from pending'
```

Each `discard_token` selects only the first unclaimed user input. A successful discard exits zero and leaves the original task status and charges intact. Replay shows the input receipt as `executed` and `canceled`. A stale token fails. Inspect each remaining input separately. Discard never runs a command, undoes effects or approves tools. A paused automatic round still uses `cancel_token` and `--action cancel`.

After the queue is empty, an ordinary checked session accepts `--action resume --prompt 'New task'`. The Goal CLI continues to require a new session for a new prompt. An [embedding host](approvals.md#discard-an-unclaimed-input) can inject a fresh task under the same contract in either mode.

## Read progress and recover

Standard error carries JSON lines for committed assistant frames, tool dispatch and results, approvals, queued inputs and turn outcomes. Diagnostics can also appear there. Treat model text as untrusted. A prefix can be followed by `assistant/message-interrupted`. Incomplete tool batches never dispatch. A recorded tool result alone does not establish a passing test.

Standard output is a single JSON object. A live `run` returns the initiating command's receipt, even if follow-ups ran. Live `code` reports the session outcome without message history, approval tokens or verification references. Check the last turn event and exit status too. Progress omits raw responses, reasoning fields, queued text, tool arguments and tool results. Review lines show selected operation details. The CLI masks sensitive-looking text per frame. This heuristic cannot recognize arbitrary secrets or every fragment split across frames. Protect both output streams, terminal history and the state directory. Full replay and pending reports contain private data.

For checked `code`, including Goal, [task result scope](coding.md#task-result-scope) is explicit. `completion.status` and `completion.task_number` refer to the latest started task. Read `completion.first_task.status` for the original assignment and `completion.tasks` for the ordered outcomes. A blocked first task can be followed by a successful task and exit 0. A successful first task followed by a blocked task exits 1. The one-based numbers cannot control execution.

Closing stdin lets current work finish and exits at the next approval pause or terminal state. Closing or blocking the progress pipe can detach the viewer without stopping execution. Progress delivery is bounded. Save the last event sequence actually seen. The process retains the advisory workspace lock throughout live review. Exit before starting another coding invocation. There is no background service or second interactive attachment.

```sh
# Set this to the last seq you saw. Zero requests all visible progress.
cursor=0
./harness replay --dir "$state" --session demo --after "$cursor"
session --stream --action pending
session --live --action resume --after "$cursor"
```

`replay --after N` returns a read-only page with `events`, `status` and `last_seq`. Only event sequences strictly greater than N appear. Gaps include hidden events and writer lifecycle records. A cursor beyond the current tail is invalid. Store cursors per session. Omit `--after` for the original full replay.

`resume --stream --after N` and `code --stream --action resume --after N` return the same page shape after recovery. With `--live`, the suffix goes to stderr and stdout carries the final summary. Without a cursor the live console starts at the current tail. Current review prompts are regenerated independently of historical events. Recovery may append events, settle expired approvals, finish a durable handoff or continue eligible queued work. Reading past a cursor never reissues a committed operation. For `needs_verification`, inspect `pending` and [verify the outcome](coding.md#unknown-writes) independently. Verification cannot manufacture passing test evidence.

## Reproduce without an account

```sh
GOWORK=off GOPROXY=off GOTOOLCHAIN=local go test -count=1 -v \
  -run '^Test(Live.*|ExternalLive)$' ./cmd/harness ./examples/embed
```

The loopback tests build the CLI and hold the final SSE frame until the reader observes split Chinese text and four queue acknowledgments. They exercise approval handoff and restart, interrupted tool arguments, explicit cancellation, viewer disconnect and suffix recovery. The external example checks the optional `api.LiveRuntime` capability with a frame filter. The real test process group, cancellation, manual verification and approved repair run on supported Macs. Linux checks refusal of the macOS executor.
