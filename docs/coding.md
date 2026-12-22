# Workspace coding sessions

[CLI overview](../README.md) · [Approval and recovery rules](approvals.md)

Only `harness code` registers workspace tools. Starting a session lets the model **read eligible files without another prompt**. File contents, tool results and session history can reach the selected endpoint. Choose a small, trusted, disposable directory free of secrets. Keep the state directory private and outside the workspace. Protect the JSON output too.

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
- An advisory directory lock excludes other coding invocations using the same workspace root during each invocation. The CLI releases the lock while waiting for your next command. It rechecks the revision on the open descriptor before writing in place. Writes can be partial after interruption. There is no filesystem transaction or rollback. Keep other writers, overlapping workspace roots, special mounts and changes to directory structure or tool installations out of the workspace during use.

## Reproduce the checks

Run `go test -count=1 -run TestCode ./cmd/harness` for deterministic loopback scenarios with temporary directories and the real formatter. No model service or key is required.

- `TestCodeSession` approves an edit, rejects a write in the same batch and approves a separate check. Results reach the model in call order.
- `TestCodeBudget` checks that an insufficient budget prevents even the first HTTP request and that the session limit survives restart.
- `TestCodeCrashRecovery` exits a child process after a real file write and before the outcome is recorded. It checks read-only replay, recovery, an inconclusive inspection and final confirmation. Removing the file and resuming again verifies that the write stays resolved.
