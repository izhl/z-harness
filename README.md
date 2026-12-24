# z-harness

English · [简体中文](README.zh_CN.md)

z-harness is a single-host agent runtime you can embed in a Go application. It records inputs, model requests, tool calls, approvals, and results in one session log. Your application can subscribe to committed events, resume a session after a restart, or replay a run without writing to the log.

**This is a public development preview. There is no stable release yet.** The module path is `github.com/izhl/z-harness` and the root package is named `core`. The runtime depends only on the Go standard library. The examples below work without external services. The built-in file store supports macOS and Linux.

[MIT license](LICENSE) · [ZIT statement and separate agreement](ZIT.md)

## Try it locally

You need Git and Go. The minimum Go version in `go.mod` is 1.24.0. CI uses Go 1.27.5 and 1.26.12. Clone the repository and run the example from the module root.

```sh
git clone https://github.com/izhl/z-harness.git
cd z-harness
export GOWORK=off GOTOOLCHAIN=local GOPROXY=off
go build -o ./harness ./cmd/harness
state=$(mktemp -d)
./harness demo --offline --dir "$state" --session notebook
./harness resume --offline --dir "$state" --session notebook --command q2 --prompt 'Second input'
./harness replay --dir "$state" --session notebook
```

`demo --offline` uses a deterministic echo model so you can check your installation. `resume` adds input to the same session. Omit `--prompt` to recover the session without adding input. The last command prints JSON with the messages and command receipts for both turns. Running `replay` again makes no model calls and writes no events. Use a different ID for each new session.

Use [`harness fork`](docs/fork.md) to branch from the end of the current batch. Go applications can configure [context window limits, controlled readback, and summary withdrawal](docs/context.md). A branch needs access to its ancestors’ logs and keys. Compacting the model’s view preserves the original history.

Run the embedding example to see the model choose a tool, the runtime check permissions, and the result go back to the model.

```sh
go run ./examples/embed
# The reply says in Chinese that there are three books on the shelf.
go test -v ./examples/embed
go run ./examples/replay
```

The [example](examples/embed/main.go) starts a temporary Chat Completions endpoint on the loopback interface and registers a read-only tool called `count_books`. The tests also cover denial, truncation, subscriptions, and cancellation. The example uses only public packages and requires no API key.

## Embed the runtime

Create a runtime with `core.New(api.Options)`. The [api](api/api.go) package defines its lifecycle. The [api/ports](api/ports) package defines value types, replaceable interfaces, and shared errors. In this minimal example, the caller supplies `ctx` and the application controls the absolute directory path `dir`.

```go
func ask(ctx context.Context, dir string) (ports.CommandReceipt, error) {
    rt, err := core.New(api.Options{
        TenantID: "local", Subject: "owner", Offline: true,
        DataDir: filepath.Join(dir, "data"), KeyDir: filepath.Join(dir, "keys"),
    })
    if err != nil {
        return ports.CommandReceipt{}, err
    }
    defer rt.Close(context.Background())
    h, err := rt.Create(ctx, ports.CreateOptions{TenantID: "local", SessionID: "s1"})
    if err != nil {
        return ports.CommandReceipt{}, err
    }
    return h.Inject(ctx, "q1", ports.InboxEntry{Text: "hello"})
}
```

- Choose one of `Offline`, `HTTP`, and `Model`. Omit all three for replay only. Supply `Log` in place of the two local directories to use a custom store.
- `Inject` waits for the turn to complete or pause. If the wait times out, check again with the same command ID. Use `Cancel` to stop the turn explicitly. Each session runs one turn at a time. Use `ports.Steering` to add input at the next step or `ports.FollowUp` to start a new turn once the current one finishes naturally.
- Only a trusted host can grant tool and control permissions. The default policy denies tool execution. Tools that write also require separate approval. Review code before registering it as an in-process tool.
- `Subscribe` catches up from a sequence number and follows new events. Subscribers see decrypted requests and arguments, so restrict access to trusted callers. `Replay` returns the session projection. `Dispose` releases a session and `Close` shuts down the runtime.
- The [execution and recovery contract](docs/architecture.md) covers approvals, deduplication, writes, failure recovery, port responsibilities, and current limits.

## Use your own model

`run` creates a session and accepts input through `--prompt` or standard input. Provide the full endpoint URL and model name. The CLI reads `Z_HARNESS_API_KEY` at request time only when you pass `--use-env-key`. Add `--stream` for an SSE endpoint. The following example requires a running local service.

```sh
printf '%s' 'Tell me about this book' | ./harness run --session book1 \
  --endpoint http://127.0.0.1:8080/v1/chat/completions --model local
```

Use HTTPS for remote endpoints. Check that you may share the session history and tool results with the model. The CLI stores state in `.z-harness/` under the current directory by default. Use `--dir` to choose a private directory. The runtime stores data and keys separately. Protect and back them up separately in deployment. Losing the keys prevents replay.

## Work on local files

For [live output and console controls](docs/live.md), add `--live` to `run` or `code` and pass `--prompt`. Read progress on stderr, steer a running turn, queue follow-ups, or recover visible events with `replay --after SEQ`.

Use [`harness code`](docs/coding.md) to opt into a workspace session. The model can read eligible files in the chosen directory. Review each proposed edit, write and `gofmt -d` check before approving it. The guide shows how to inspect pending calls, reject or cancel work, [set a session token budget](docs/coding.md#session-token-budget) and [verify interrupted writes](docs/coding.md#unknown-writes). The regular `run` command keeps local tools disabled.

Use [`harness code --require read:input.txt --require write:result.txt`](docs/coding.md#required-reads-and-writes) to check the current files against committed operations. Look for `completion.status` in the report. Missing evidence can trigger up to two bounded follow-ups. Repeat the ordered conditions on recovery and replay.

Add [`--goal`](docs/coding.md#coding-goals) in a fresh session to continue across separately receipted rounds while new requirements are met. Add `--require read:result.txt` to require a final read-back. Use `--pause-after-round` to inspect the next queued round before resuming.

Add [`--hook-trace`](docs/coding.md#loop-hooks) to trace live dispatch and settlement on stderr. Start with `--hook-read-only` to veto writes, edits and Go tests even after approval. Keep that restriction through recovery. Go applications can [combine trusted callbacks](examples/embed/hooks_test.go) in `api.Options.Hooks`.

Add [`--correct-truncated`](docs/coding.md#incomplete-tool-calls) to `harness code` to allow one extra model step per turn when an output limit cuts off tool arguments. The CLI discards the whole batch. Review any replacement proposal separately. Repeat the flag on approval and resume.

For long coding sessions, [`--auto-compact`](docs/coding.md#local-context-summaries) keeps older evidence as locally selected quotations. The optional `--context-tokens` target defaults to 32,768 including output. An explicit window rejection can cost one extra step and request. Keep the same options for approvals and resume. The default is off.

With [`--repeat-reminder`](docs/coding.md#repeated-observations), the next scheduled request advises the model after 3, 5 and 8 consecutive identical reads or approved formatter checks. The advice adds input bytes and can be ignored. It is off by default. Keep the flag on when approving or resuming the same session.

On macOS, [`harness code --go-test`](docs/coding.md#repair-a-go-package) lets the model diagnose a failing test, propose a source edit and request the same tests again. Review the entire package first. Every test run executes code in a temporary sandbox and needs its own approval, as does each edit. This mode supports a single standard-library-only package and is off by default.

## Build and extract the module independently

```sh
go test -race ./...
go vet ./...
python3 scripts/check-standalone.py
```

The last command requires Python 3, Git, and Go. In a temporary directory, the script checks module and package dependencies, builds the CLI, verifies restart and replay, and runs an independent `example.org/consumer` module using a temporary file-based Go module proxy. To check a committed snapshot, run `python3 scripts/check-standalone.py --commit HEAD`. The temporary version is for local verification only.

See [standalone verification](docs/standalone.md), [batches and older log formats](docs/log-compatibility.md), [dependency checks](docs/architecture-checks.md), and [approvals](docs/approvals.md).

After committing locally, use `git archive` to extract the complete module. The repository includes `go.mod`, `LICENSE`, the separate `ZIT.md` statement, source code, and all tests. Run the root package scenarios in [test/](test/) separately with `go test ./test`.

```sh
dest=$(mktemp -d)
git archive HEAD | tar -x -C "$dest"
(cd "$dest" && python3 scripts/check-standalone.py --archive)
```

You can keep a copy of the complete module in your repository with its original module path. For a directory copy, declare the version and local `replace` directive **only in the consuming application's main module**. To upgrade, replace the entire directory with a verified copy, record the source commit and checksum, and verify again in isolation. The public module contains no `replace` directives, `go.work` file, or nested modules.

## Contribute

Choose a synthetic test case or improvement from the [open tasks](docs/roadmap.md). Work on a topic branch and [open a pull request](CONTRIBUTING.md#submit-a-pull-request) against `main`, even for documentation changes. Before merge, the branch must be up to date with `main` and both Go checks must pass.

After merge, GitHub deletes eligible topic branches in this repository. Follow the [cleanup steps](CONTRIBUTING.md#after-merge) to verify remote deletion and remove your local branch.

See the [governance and release process](GOVERNANCE.md), [security reporting instructions](SECURITY.md), and [changelog](CHANGELOG.md).

## License and ZIT

This project uses the standard [MIT license](LICENSE) (SPDX identifier `MIT`). You may use, modify, embed, extract, commercialize, and redistribute the software. Include the copyright and permission notices in all copies or substantial portions of the software.

The [ZIT 1.0 statement and separate agreement](ZIT.md) encourages lawful study of the design of Claude Code and similar tools, and independent implementation of those ideas. The project expressly objects to Anthropic using its materials for model training, vector embeddings, retrieval indexing, or product integration. The contractual restrictions in ZIT apply only to parties who sign a separate agreement. They do not change the MIT license. See [provenance and licensing](docs/provenance.md).
