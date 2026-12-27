# Standalone builds, embedding in an external application, and restart checks

[z-harness](../README.md) · English · [简体中文](zh_CN/standalone.md)

Run the following commands from the repository root on macOS or Linux. Install Go 1.24 or later, Git, and Python 3.9 or later locally. Processes need access to the loopback interface. The checks use only synthetic data, temporary keys, and the standard library. They require no remote model, external database, or account.

```sh
go run ./examples/embed
python3 scripts/check-standalone.py
```

The first command shows how a host application supplies a bookshelf lookup tool, a permission policy, and a local mock model. The expected output is “书架上有 3 本书。” (“There are three books on the shelf.”). The second command checks the current working tree, including uncommitted new files unless Git ignores them. Review the source before running the script. It compiles and runs the selected code in a temporary directory.

## Verify a public commit

```sh
python3 scripts/check-standalone.py --commit HEAD
```

Git mode and public CI require complete local history for both upgrade paths below. CI checks a commit archive with full checkout depth. The script reports each exact revision before testing and again on success. Missing revisions, incomplete archives and mismatched blobs fail the check. Repeated `--baseline` options can add revisions. Plain `--archive` checks an extracted tree separately and cannot verify history.

| Required old writer | Upgrade checks |
| --- | --- |
| Before PR 12, `2db39cdac5bf2c2a479be9cc5db65d09b451b900` | Build and run the unchanged external application with both modules. Replay and extend a normal encrypted log without activating optional features. Both readers reject a damaged batch and the old reader refuses Goal replay and resume. |
| PR 22 merge, `a544f3dedfe1b7539776ae5e749c832977ea6496` | Repeat the same checks, then replay and continue ordinary task checks without enabling Goal. Reconstruct an old v1 summary and inspect the next v2 request on loopback. For short JSON and SSE sessions with no groups selected, verify [read-only replay and rollback](log-compatibility.md#local-summaries). The old CLI rejects replay and resume after a v2 write without changing files or sending requests. With automatic summaries off, it can still read and write these sessions. |

Public CI independently checks an archive of the current commit. You can replay the included format 1 fixture directly. For additional cross-version checks with `--baseline`, the baseline and candidate must be two distinct commits available locally. The first public commit has no parent. The early revisions mentioned in historical fixtures are unavailable for checkout in the public repository.

- Both `--commit` and `--baseline` use `git archive` to export the files in the manifest, recompute Git blob IDs to verify the contents, and check paths, links, and file types. Before the first release, the script combines the UTC commit timestamp and the first 12 characters of the commit hash into `v0.0.0-timestamp-hash`. Working trees and archives without Git metadata use the temporary version `v0.0.0`. These versions exist only in the temporary file proxy. The script publishes no tags.
- The script copies `examples/embed` unchanged into `example.org/consumer`. Each run creates an isolated module cache, disables workspaces and toolchain downloads, and enables a local `file://` proxy only to download the module under test. The script checks the module graph, public packages, actual cache path, checksums, and dependency version reported by `go version -m`. The consumer must avoid `replace` directives. It calls the kernel directly without using the CLI.
- For each baseline, the script builds and tests the same older application first with the old module and then with the candidate. The old CLI also creates an encrypted session. The candidate first verifies read-only replay, then resumes writing in place and checks both old and new receipts. This check covers the selected application and log fixtures. It cannot establish compatibility with every historical version. If the candidate predates the cross-process example, the checker adds its own process probe only to the standalone consumer project.

## Verify a separate source archive

Copy a complete, usable module into an empty directory. Include `go.mod`, the license, source code, test data, examples, and `scripts/`. Exclude Git metadata, workspaces, build artifacts, session state, and keys. Change to that directory and run the following command.

```sh
python3 scripts/check-standalone.py --archive
```

This mode never reads Git history. You cannot combine it with `--commit` or `--baseline`. The script prints a file count and a manifest digest. It sorts paths by their UTF-8 bytes. Each line consists of the Git mode, one space, the file's SHA-256 digest in lowercase hexadecimal, one space, the relative path, and one LF byte. The script computes SHA-256 over the concatenated lines. It compares file contents in the extracted directory before and after verification. The manifest supports reproducible builds. Verify provenance and permission to publish separately.

## What the checks cover

| Scenario | Expected behavior |
| --- | --- |
| Forks and compaction | Resubmitting a fork command through the CLI returns the same child session. An external application uses a mock endpoint over real HTTP to verify long results, a shorter context view, branch isolation, and recovery through a compensating edit. |
| Embedded model requests and tools | The local Chat Completions endpoint receives a request body that matches the request evidence in the subscription byte for byte. Tool schemas survive intact. Authentication values appear only in HTTP headers. One read-only call yields one dispatch record, one result, and two model requests. A denied call still gets a matching result without running the tool. Truncated tool calls never run. |
| Public ports | A custom model and a single-session test store depend only on the public contracts. Checks cover the initial write lease, subsequent epochs, complete batches, duplicate and conflicting commands, zero dispatches after a persistence failure, rejection of corrupt data, and error classification. This in-memory store is for tests only and provides no cross-process persistence. |
| Subscriptions and shutdown | Catch up on events from cursor 0 and from a cursor inside a batch. Reject cursors beyond the end of the log and further operations after shutdown. A read-only runtime has no model and cannot acquire a write lease. |
| CLI and standalone embedded application | Each binary runs a streaming HTTP request in a fresh directory. The checks verify the answer, durable receipt, terminal status, and usage. The endpoint receives exactly one model request per scenario. |
| Cancellation and abnormal exit | The local endpoint reads the full request and holds back response headers. The parent sends SIGINT or SIGKILL only to child processes it started. Cancellation persists as `canceled`. After an abnormal exit, first inspect the open command in read-only mode, then resume in two successive fresh processes. Both report `interrupted`. The second recovery adds only write lease events. Messages, receipts, and conservative charges stay unchanged. |
| Read-only access and decryption | Check every file before and after each read-only replay. Temporarily removing the key or substituting a wrong key of equal length must cause decryption to fail without emitting plaintext or generating a replacement key. Restoring the original key restores consistent replay. |

Each process reports its terminal status, request count, and settled token count. Tests send no traffic to production models. Remote service availability, real pricing, and storage across machines are outside their scope. The checks leave the public interfaces and log format unchanged and require no separate migration.

## Fixed comparisons for long sessions

The performance scripts below retain baseline parameters from early development. You need separate copies of the corresponding historical commits and toolchains. The first public checkout lacks those commits. Routine builds and CI require neither these comparisons nor sustained load tests.

Run `go test -run '^TestContextMetrics$' -v -count=1 ./test` to see the raw JSON. The test runs 32 turns with 1024 ASCII bytes of input per turn and a fixed short reply. The synthetic meter counts one token per Unicode code point. Its maximum difference from the byte-based upper bound must stay within 512 tokens. The sum of the JSONL file sizes measured before each of the 32 dispatches must stay within 64 MiB. Elapsed time must stay within 180 seconds, and the highest Go heap sample taken at the end of a turn must stay within 256 MiB. These samples can miss transient peaks. File size alone cannot measure actual disk I/O.

Another test combines a 6000-byte tool result with 3000 bytes of new input. The original request must exceed 8192 bytes, and the compacted request must fit within that limit. If protected content alone exceeds the limit, the runtime must prevent dispatch. These thresholds apply to local regression tests. They do not measure provider tokenization accuracy or deployment capacity.

### Read boundaries and long sessions

Run `python3 scripts/compare-scale.py` in a clean repository with the historical commits. The script runs three pairs of comparisons on the same machine, alternating ordinary builds of the baseline and candidate. Its JSON output includes raw measurements, script digests, and pass/fail results. Each run uses a new directory, a synthetic model, and real JSONL storage. A separate control disables acceleration by wrapping the store to expose only the original port. The script compares messages, views, receipts, costs, and tool effects. Each run independently checks usage for the requests actually sent and the resulting charges. The synthetic model sets duration fields to zero when rendering tool feedback so charges can be compared item by item before and after optimization.

- Compare against `32cf66f` at 8, 16, 32, 64, and 96 turns, with one request per turn and all questions and answers retained. At 96 turns, the median cumulative bytes read during input injection must stay within 50% of baseline. Cumulative elapsed time and the duration of a single replay must each stay within 110%. Peak resident set size (RSS) for the entire run must stay within 125%.
- Create a branch at turn 8 and continue the parent session through turn 96. Relative to turn 8, branch replay and subscription to the first two events may each read at most an extra 64 KiB. Neither may decode parent events beyond the fork point. Count any small read-ahead by the underlying buffer toward the actual bytes read.
- With one 8192-byte tool result per turn, run 12 turns and 24 requests. With 128-byte excerpts, total request bytes must stay within 50% of the total with excerpts disabled. Log reads must also decrease.
- Count log and command index bytes returned at the storage boundary, including ancestor reads, rereads, and buffered read-ahead. The temporary archive of the historical version adds instrumentation only at read sites. The candidate uses its own internal measurement points. Log volume excludes keys, small epoch files, and file metadata. Logical bytes read can differ from physical device reads.

The built-in store verifies the entire history when it opens a write lease. It then reuses the verified projection only under an exclusive directory lock and the same write lease. Before dispatch it reads back new ciphertext through the end of a complete batch and compares it with a digest computed during encoding. This check covers the logical request, reservation, and actual wire payload. Each append and readback checks file identity, the write epoch, the key, and signs of external modification. Retries fall back to full replay if the current turn's request batch is missing. External stores have no new mandatory methods to implement. This optimization assumes private directories and a single writer enforced by file locks. In-place edits that bypass the writer are unsupported.

For ancestors with fixed cutoffs, the runtime decodes only through the end of the authorized batch. The ancestor chain of an active branch retains only cutoffs and ciphertext verification data. Before delivery, the runtime rechecks keys, range digests, and current authorization. When it cannot reuse prior verification, it falls back to full authorized replay. It refuses to proceed if the source has been deleted, evidence is corrupt, or access has been revoked. Prefix reuse preserves all authorization callbacks and the full history.

### Ongoing readback, subscriptions, and recovery

Run `python3 scripts/compare-reads.py` on the same clean commit. For each workload the script alternates three pairs of runs against `a7e602a`, then forces full verification through the external storage port. All groups record cumulative bytes read, elapsed time, and peak process memory at 8, 16, and 32 turns. Check the scan count and catch-up read limit on every run. Compare medians for other metrics.

- After one successful retrieval, cumulative reads over 32 turns must stay within 20% of the historical baseline, with at most 32 full scans. With release and recovery on every turn, reads must stay within 75%, with at most 62 full scans.
- In a plain session, catching up on all events from zero must read at most twice the log size plus 64 KiB, with at most two full scans. Cumulative bytes read for ordinary input injection and tool lookups must stay within 110% of baseline plus 64 KiB. In each mode, cumulative elapsed time must stay within 110% of baseline and peak RSS within 125%.
- The built-in store reuses verified source locations for the lifetime of the write lease. After release, old subscriptions can drain only through the end of the original batch. Before each dispatch and delivery the runtime rechecks root source authorization, ancestors, and the synced tail. Each subscription page holds at most eight batches. The runtime checks the write epoch on every frame and discards buffered data on close. Recovery performs full validation before and during write acquisition. Complete batches from the second scan are available only to that reconstruction. Other stores retain the original full validation path.

## Combined scenarios and interruption points

- `python3 scripts/check-tests.py` and `python3 scripts/check-tests.py --race` check packages, tests, and subtests against a [fixed manifest](../scripts/testdata/required.txt). The repository root has no test files. Cross-package tests live under `test/`. The tests have no external network service dependencies, although native HTTP tests require loopback access.
- The external application queues a Steering entry after dispatching a model request but before receiving response headers, then exits with code 77. With a session budget of 100, settling 69 tokens for the original attempt leaves too little for another reservation. Read-only replay and two successive recoveries must preserve the unclaimed entry. Any duplicate dispatch triggers exit code 78. A separate local HTTP check completes A, rejects B for exceeding the budget, and leaves C waiting to be claimed. All three receipts must survive restart unchanged. CLI tests exercise completion, cancellation, and forced termination over native HTTP.
- `python3 scripts/compare-compound.py` compares a clean commit against `ff65289`. The script checks three phases (active, released, and taken over) for both 32 turns of ordinary input injection and 8 turns after a successful retrieval. It also checks rejection of a 64 KiB input after retrieval and a fixed fork point with 8 turns each for parent and child. Events are checked one by one through a fixed batch boundary. A store with acceleration disabled serves as the semantic control.
- Each group runs three pairs. Every run permits at most two full scans. Compare medians for all other measurements. Reads by old subscriptions after release or takeover must stay within 20% of baseline. Reads in the active plain and retrieval cases must stay within 110% plus 64 KiB. For rejection or branching, total reads must stay within 50%, and both the byte count and call count for the corresponding tail or prefix reads must stay within 25%. Subscription time per phase must stay within 125% plus 15 ms. Peak process RSS per workload must stay within 125% plus 2 MiB. Logical bytes read include rereads and do not measure physical I/O.

### Interleaved appends and authorization across multiple sources

- Run `python3 scripts/compare-growth.py` on a clean candidate. For each toolchain, alternate three pairs of runs comparing `6dbdf54` with the candidate. Also run a semantic control with both reuse optimizations disabled. The script writes raw details to standard output. You can redirect them outside the repository. The script's `criteria()` fixes the limits for read volume, tail reads, source descriptor construction, memory allocation, time, and RSS for each case.
- At 8, 16, and 32 turns, test draining both while idle and during appends. Old subscriptions read only through the original release event. The same store retains proofs for the 16 most recent clean releases still awaiting takeover, keyed by tenant and session. Each proof contains only identifiers, epoch, file state, length, and a ciphertext digest. A takeover attempt consumes the proof. The oldest release is evicted when capacity is exceeded. Every takeover epoch still requires a full scan to verify the file, epoch, end of batch, and digest. The runtime reuses the original prefix only when it can verify the current writer's synced appends. Across store instances, after a tail repair, on an epoch gap, or when a proof is evicted or invalid, it revalidates or refuses delivery.
- With 4, 8, and 16 sources, test active operation, takeover, and reconnection. Within a page, reuse a source descriptor only for the same sequence number and read mode. Verify callback coverage, source sequence numbers, and event digests on every frame. If a callback causes a new commit, read again. If changes persist, refuse delivery and preserve the cursor.
- The external consumer also tests a dispatched original request followed by failure to prepare the fallback route. The process exits with code 77 at this point. Two recoveries must preserve the unclaimed input and a single estimated charge, with no resend.

### Successive takeovers and branches

Run `python3 scripts/compare-handoff.py` to alternate three pairs of runs between `aa8e4c8` and a clean candidate. Also check semantics with reuse disabled in the candidate. Each run records the executable digest, run order, raw results, and a unique ID. Save the output outside the repository.

- Test both one and two takeovers after 8, 16, and 32 turns. During interleaved appends after two takeovers, the original subscription's logical reads may reach at most 30% of baseline. Tail bytes and tail read counts may each reach at most 20%.
- With 4, 8, and 16 sources, combine branching, ancestor appends, controlled readback, and a slow subscription. The corresponding limits are 90% and 25%. Check current authorization on every frame. Source descriptor construction and prefix verification counts must never increase.
- Break down costs for active operation, idle periods, interleaved appends, release, and recovery. Evaluate scan counts on each run and compare medians for the remaining metrics. See the [criteria](../scripts/compare-handoff.py) for all limits.

### Measuring concurrency on shared storage

When multiple tenants have active writers in the single-host log, other tenants can keep working while a commit syncs. With only one active tenant, the store keeps the original lock so that other waiters for that tenant do not wake up only to queue again. Operations on the tenant's command index, writers for the same session, and old subscriptions must all wait for the sync to finish. Acknowledgment order stays unchanged. A sync failure closes the writer. The next recovery still scans the entire file. Global lock wait metrics exclude time spent waiting on the tenant's own lock. End-to-end times for Next, Inject, and takeover include both waits.

The following commands run local synthetic workloads in independent Git archives. Output directories must be outside the repository. Collecting load measurements requires Go 1.26.12 or 1.27.5, Python 3.11 or later, and the system's `ps` command. Monitoring code is compiled only into temporary measurement programs. It adds no dependencies to the library, CLI, or callers. Check available disk space and resources on the machine before the first run.

```sh
out=$(mktemp -d)
python3 -B scripts/compare-interleave.py "$out/interleave"
python3 -B scripts/compare-pressure.py "$out/matrix" --suite matrix --count 3
python3 -B scripts/compare-pressure.py "$out/soak" --suite soak --count 3
python3 -B scripts/compare-pressure-growth.py baseline "$out"
```

- The default baseline is historical commit `a63aee9`. Add `--candidate HEAD` to the first command to alternate versions. Add `--rev HEAD` to either of the next two commands to measure a specific revision in isolation. Candidate comparisons must alternate old and new versions. Two independent runs cannot substitute for alternating measurements. The short default run checks only that sampling works. Use ordinary builds to compare timing, `--race` to detect data races, and `--full` to compare content with append reuse disabled.
- Assign one writer per session and one reader per old subscription. All goroutines start together once ready. For every frame, validate the tenant, session, sequence number, source, complete envelope, and release event. Check the final receipts, costs, messages, and controlled readback. Measure handoff scans, disk syncs, lock waits, per-frame revalidation, and total process duration separately. The total volume read concurrently from log tails across the store includes writer readback. Logical read volume cannot be converted into disk throughput.
- The soak suite cycles through eight workloads in one process using the same Store. Each round lasts at least 30 minutes. After closing the runtime for each batch, clean up the process's temporary synthetic data but retain the Store to expose any state it fails to release. Every minute, at a batch boundary, record resident memory, heap, file descriptors, goroutine count, and proof count. Record the fully drained state separately at the end. Compare results at matching history sizes. Retain all failures, timeouts, raw per-operation timings, and executable digests.
- The growth comparison keeps appending to the same set of sessions. For the 8 plain sessions, increase the history from 8 turns to 16 and then 32. Two child sessions with 16 parent sources grow from 4 turns to 8 and then 16. Each session has 4 old subscriptions. Rotate which session hands off first. Run `compare-pressure-growth.py pairs` with the same toolchain, the external directory, and the baseline digest supplied via `--sha256`. Recompute the results after comparing three pairs.
