# Coding style and review guide for z-harness

Use this guide when writing or reviewing a change. Start with the behavior a caller can observe. Identify who owns the state, what can fail, and what a caller sees after a retry or restart. Apply the sections relevant to the diff. Keep unrelated cleanup out of the patch.

## Keep the kernel small

- Prefer a direct implementation using the Go standard library. Extract a helper when it gives one rule a clear home, separates a side effect from a decision, or removes meaningful duplication. A forwarding function that only renames its arguments rarely helps.
- Keep related operations together. Split a file when its responsibilities change independently. Delete unreachable branches, speculative options and abandoned workarounds. Preserve checks that enforce a trust boundary or a documented compatibility guarantee.
- Define narrow interfaces for behavior the caller needs. Before adding a method to a public interface, consider existing external implementations. For example, [`MeteredModel`](../../../api/ports/model.go) adds an optional capability without requiring every `ModelAdapter` to implement it.
- Let the host supply deployment policy, credentials and business rules. The host owns the adapters it supplies. The runtime closes the resources it creates. Keep CLI flags and process setup in [`cmd/harness`](../../../cmd/harness). Importing a library package must not start workers, open files or change process settings.

## Respect package boundaries

The [import checks](../../../internal/architecture/dependencies_test.go) cover production files across platforms. Use these boundaries when deciding where a change belongs.

| Package | Allowed direct imports within the module |
| --- | --- |
| `api/ports` | None |
| `api` | `api/ports` |
| Root package `core` | `api`, `internal/agent` |
| CLI and examples | Root package, `api`, `api/ports` |

Keep exported signatures usable by a separate Go module. Check callback parameters, embedded interfaces, aliases and return types for inaccessible types. Exercise a changed API from an [external consumer](../../../docs/standalone.md). Keep the module buildable without a workspace, local replacements, vendored packages or third-party Go dependencies.

## Make Go code easy to read

- Run `gofmt`. Group standard library imports separately from module imports. Use a package alias only to resolve a collision or clarify a call site. Fix dependency cycles at the package boundary.
- Use Go's mixed case and consistent initialisms, as in `SessionID` and `HTTPOptions`. Use `ctx`, `err` and short receiver names in small scopes. Give longer-lived values a role and a unit, such as `maxResponseBytes`, `inputTokens` or `costMicros`. Use `time.Duration` for elapsed time.
- Keep [typed identities](../../../api/ports/identity.go) distinct. Passing a `ports.CommandID` where a `ports.SessionID` belongs should fail at compile time. Avoid converting identifiers to plain strings until a boundary requires it.
- Prefer concrete structs and typed callbacks to `map[string]any` and unchecked assertions. Limit input size before parsing. Reject ambiguous fields and validate decoded values before acting on them. Reuse [strict JSON parsing](../../../internal/strictjson/json.go) where the [package rules](../../../docs/architecture-checks.md) allow it.
- Put `context.Context` first on operations that accept it. Propagate cancellation and deadlines. Remove unused parameters from private helpers. When a signature is fixed, use an unnamed parameter or `_` where appropriate. Use early returns for invalid input and errors. Keep the successful path easy to follow.
- Start a doc comment on an exported declaration with its name. Explain ownership, units, zero values and concurrency guarantees where they matter. Inside functions, explain why an ordering constraint or workaround is necessary. Match the surrounding language and preserve license notices. Avoid narrating the code or leaving review labels in source.
- Define a default once at the layer that owns it. Name non-obvious limits and explain their basis. Keep machine-specific paths, endpoints and credentials out of portable defaults and fixtures.

## Preserve error identity and useful diagnostics

Return errors for invalid input and failed operations. Reuse [public errors](../../../api/ports/storage.go) and wrap with `%w` when callers need the cause. Use `errors.Is` for identity and `errors.As` for typed details. Matching message text or recreating a sentinel with `errors.New` loses the contract.

Both [text output limits and truncated tool arguments](../../../api/ports/model.go) match `ports.ErrModelTruncated`. Checking the broad error first in [`classify`](../../../internal/agent/attempt.go) would hide the specific reason. A regression test for an output limit should check both identities.

```go
if !errors.Is(err, ports.ErrModelOutputLimit) || !errors.Is(err, ports.ErrModelTruncated) {
	t.Fatalf("expected a text output limit, got %T", err)
}
```

Pair this assertion with checks on the [observable result](../../../test/output_truncation_test.go). A failed response must not dispatch a tool. A usage record can establish cost without authorizing output delivery.

Keep CLI output compatible with existing consumers. Use the existing diagnostic and observer paths. Do not put secrets, raw model payloads, workspace contents or session logs in diagnostics, test failures or public reports. Use synthetic data for examples and tests.

## Review stateful changes

Follow one operation from admission to its durable outcome. For each affected area, check the failure path as well as the ordinary path.

| Area | What to verify |
| --- | --- |
| [Session log](../../../api/ports/storage.go) | Order events by sequence. Read complete batches from zero or a previous batch tail. Check the expected tail and current lease epoch on append. Preserve event names and payload meanings. For format changes, include older [log fixtures and migration guidance](../../../docs/log-compatibility.md). |
| [Recovery](../../../docs/architecture.md) | `Replay` is read-only. `Resume` may append recovery events. Prove that retrying a command with the same ID and input does not repeat a committed effect. Check for conflicting input under the same ID. |
| [Approvals and tools](../../../docs/approvals.md) | Recheck the pending call, argument binding, policy and original deadline before dispatch. Expiry includes the exact deadline. Preserve an unknown write outcome for verification. A control receipt can accompany an execution error. |
| [Metering](../../../internal/projection/ledger.go) | Release the reservation for an unsent request. After dispatch, estimate unknown usage from the reservation. Verify that terminal evidence belongs to this attempt before accepting measured usage. |
| [Context](../../../docs/context.md) and [forks](../../../docs/fork.md) | Keep complete tool groups together and preserve the original log when compacting the model view. Recheck access to ancestor data before use or delivery, including when a cached view exists. |
| [Workspace tools](../../../docs/coding.md) | Keep workspace tools opt-in. Bind each edit and test run to the approved operation and revision. A changed snapshot invalidates prior evidence. A repair needs a passing test on the current revision. Refuse execution when required isolation is unavailable. |

For concurrent changes, identify who starts and stops each goroutine, owns each mutable buffer and releases each lease. Avoid holding a lock across an external callback that can block or re-enter the runtime. Cover cancellation and shutdown, including a blocked subscriber. Preserve committed result order when independent tools run in parallel.

## Test behavior and review the evidence

- Name the change that would break each test. Assert a caller-visible result, a persisted fact or an explicit invariant. Use a fake at an external boundary and exercise the real code under review. Avoid rebuilding the implementation's formula as the expected value.
- Prefer table cases for related boundaries. For races, control the interleaving with a channel, barrier or injected clock. A timeout can bound a wait. Sleeping cannot establish order. See [approval deadline tests](../../../test/approval_clock_test.go).
- Put cross-package scenarios in [`test/`](../../../test) and package-specific tests beside the package. Keep the module root free of `*_test.go`. Update [the test inventory](../../../scripts/testdata/required.txt) for added, removed or renamed tests and subtests. The runner rejects skipped, duplicate, missing and unregistered cases.
- Use temporary directories, loopback services and synthetic inputs. Keep existing assertions and limits unless a documented behavior change justifies revising them. Linux refusal tests cannot establish that the macOS test executor works.

From the module root, start with the affected behavior. These tests cover the truncation example above.

```sh
export GOWORK=off GOTOOLCHAIN=local GOPROXY=off
go test -count=1 -run '^(TestOutputTruncation|TestAdapterTruncationReason)$' ./test
```

For broader changes, use the local checks below. The [CI workflow](../../../.github/workflows/ci.yml) defines the full matrix and build steps.

```sh
gofmt -l .
go vet -mod=readonly ./...
go test -count=1 ./internal/architecture
python3 scripts/check-tests.py
python3 scripts/check-tests.py --race
python3 scripts/check-standalone.py --commit HEAD
```

Formatting should produce no paths. The last command checks a committed archive. Omit `--commit HEAD` to check the working tree, including untracked files that Git does not ignore.

## Give actionable feedback

In a review, point to the changed line, describe the triggering input or interleaving, state the impact and suggest a way to verify the fix. Separate correctness issues from optional style suggestions. Report what actually ran and any gaps.

> This early return releases the reservation on every `ErrModelCredential`. A custom adapter can also return that error after dispatch. Can we check the dispatch record first and verify the charge after replay in both cases?

See the [credential budget tests](../../../test/credential_budget_test.go) for these cases. Follow the [contribution guide](../../../CONTRIBUTING.md) and [merge rules](../../../GOVERNANCE.md#merging-changes).

The [SGLang-Omni coding guide](https://github.com/sgl-project/sglang-omni/blob/b8427189d62467309664c65c37b3c4ba3fa14dd8/.claude/skills/code-review/coding-style.md) inspired the review topics. For general Go idioms, see [Go Code Review Comments](https://go.dev/wiki/CodeReviewComments).
