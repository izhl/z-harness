# Forking a session after a completed turn

[z-harness](../README.md) · English · [简体中文](zh_CN/fork.md)

A fork lets two conversations share the same history through the end of a chosen batch and then continue independently. Creating a branch leaves the parent session unchanged and calls neither the model nor any tools.

## Try it locally

Run these commands from the module root. The example uses `jq` to read JSON fields. The kernel itself does not require it. Use `last_seq` from `replay` as the fork point. The `seq` in an input command receipt may fall in the middle of a batch.

```sh
dir=$(mktemp -d)
go build -o "$dir/harness" ./cmd/harness
"$dir/harness" run --dir "$dir" --session parent --offline --prompt 'Original question'
seq=$("$dir/harness" replay --dir "$dir" --session parent | jq -er '.last_seq')
child=$("$dir/harness" fork --dir "$dir" --session parent --offline \
  --through "$seq" --command branch-1 | jq -er '.child_session_id')
"$dir/harness" resume --dir "$dir" --session "$child" --offline --prompt 'Try another approach'
"$dir/harness" replay --dir "$dir" --session "$child"
"$dir/harness" replay --dir "$dir" --session parent
```

Only the child replay includes “Try another approach”. When forking or resuming an HTTP session, supply the same model and routing configuration as the parent. The CLI is designed for a single local principal and defaults to offline mode for `fork`.

## Fork from Go

Before creating the runtime, configure `api.Options.AuthorizeControl` to check the caller's permissions for `ports.Fork`, the tenant, the parent session, and the fork point. Control operations are denied by default. Call `rt.Replay` after the parent turn has ended. Save the selected batch boundary and a stable command ID, then call the function below. On success, open the child session with `rt.Resume(ctx, parent.TenantID, childID)` and inject new input.

```go
package example

import (
	"context"

	"github.com/izhl/z-harness/api"
	"github.com/izhl/z-harness/api/ports"
)

func Branch(ctx context.Context, rt api.Runtime, parent ports.ReplayView, id ports.CommandID) (ports.SessionID, error) {
	receipt, err := rt.SubmitControl(ctx, ports.ControlCommand{
		TenantID: parent.TenantID, SessionID: parent.SessionID,
		Kind: ports.Fork, ID: id, ThroughSeq: parent.LastSeq,
	})
	if err != nil {
		return "", err
	}
	return receipt.ChildSessionID, nil
}
```

## Retries, recovery, and permissions

- Give each intended fork a command ID unique within the tenant. The built-in JSONL store uses [one command namespace per tenant](log-compatibility.md) for input, cancellation, approval, verification, and fork commands. Even a parent and its child cannot reuse an ID. The CLI generates a random ID if you omit `--command`. If you lose the receipt or the process stops, retry with the same ID, caller, parent session, and batch boundary. A committed command returns the original branch. Changing the arguments produces `ErrCommandConflict`. Keep the original boundary even if the parent has advanced.
- A fork requires the same tenant, principal, and data domain, as well as a compatible configuration. The host identifies the data domain and custom adapter versions with `Profile`. Before using read-only replay to check compatibility, the host must verify the principal's identity and right to read historical data. A profile name grants no access. A fork point must be at the end of a batch in a nonempty session, with no active turn, pending approval, or unverified external effect at that point. A chain can be up to 32 forks deep.
- The first child batch records both `session/created` and `session/forked`. The latter references the parent log prefix and records the parent batch, projection version `projection_version`, seed reference, digest, and number of canonical messages `seed_length`. Replay uses these fields to validate and reconstruct the original messages, view version, and tool provenance. The child has its own sequence numbers, write lease, and usage accounting. It inherits no actionable approvals, queued commands, or credentials. The host enforces any aggregate budget across sessions.
- Recovery requires ancestor logs and keys. To support dynamic revocation, configure `AuthorizeForkSource` before creating the branch to check each parent source in turn. Keep the callback in place across restarts. Revoked access, a missing required callback or ancestor key, or an incomplete log prevents further reads from branches that depend on that source. The host is responsible for text already delivered, exports, and caches. A seed reference is not an authorization credential.

### Authorization changes during a fork

The kernel rechecks the control command and principal, the scope of read access to the root source, the direct parent, the ancestor chain, and the original batch boundary before publishing the child batch. It repeats these checks before delivering the initial receipt and any receipt returned on retry. The parent can keep appending events. The branch retains only the chosen prefix. Authorization callbacks may run repeatedly. They must neither depend on the number of invocations nor reenter the runtime.

Hosts with dynamic policies must give all callbacks in one operation a consistent view of authorization. For example, obtain the current policy revision and its cancellation signal from the policy service before submission. Bind that signal to the context passed to `SubmitControl`. Cancel immediately if the revision becomes invalid. The callback must deny access if it cannot verify the revision. If policy updates and fork commits must be mutually exclusive, the host should serialize them. Separate callback results alone cannot prove that the policy stayed unchanged across reads.

If the check before publication fails, the kernel creates no child batch. If publication succeeds but the delivery check fails, the branch remains committed and the kernel withholds the receipt and child ID. Once the kernel has read the child batch, a temporary outage affecting an ancestor log or an open branch will not trigger another creation attempt. When access and the sources are available again, resubmit the original command to retrieve the same branch.

Run `go test -count=1 -run '^TestFork' ./test` to exercise callback delays, unavailable sources, revocation, and recovery. The [policy revision example](../test/fork_roots_test.go) shows how the last source callback can revoke previously granted control or root read access and use the operation's cancellation signal to stop publication or delivery.
