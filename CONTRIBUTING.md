# Contributing to z-harness

Start with the [open tasks](docs/roadmap.md). Before you begin, check for existing work and describe the problem, steps to reproduce it, and acceptance criteria in an issue. For security issues, follow the [private reporting process](SECURITY.md).

## Submit a pull request

Every change to `main` goes through a pull request (PR), including documentation and changes by maintainers. Direct pushes, force pushes, and deletion of `main` are blocked.

1. Create a topic branch from the latest commit on `main` in `izhl/z-harness`. If you do not have write access, work in a fork.
2. Run the [local checks](#development-setup) relevant to your change. Push your commits to the topic branch and open a PR against `izhl/z-harness:main`. Describe the change, how you verified it, and any compatibility impact.
3. Check the [Independent Go checks](.github/workflows/ci.yml) results on the PR. Both GitHub Actions jobs, `verify (1.26.12)` and `verify (1.27.5)`, must pass before merge. If a check fails, inspect its log and push any fixes to the same branch.
4. If `main` advances, bring your branch up to date with `main`, resolve any conflicts, and wait for both checks to pass again. A maintainer can then [merge the PR](GOVERNANCE.md#merging-changes).

## After merge

Once GitHub marks the PR **Merged**, it [automatically deletes eligible topic branches](GOVERNANCE.md#branch-cleanup) in this repository. Your local branch stays in your clone.

Replace `docs/my-change` with your branch name. This example assumes you pushed the branch to `origin`.

```sh
branch=docs/my-change
base=origin/main
git ls-remote --heads origin "refs/heads/$branch"
```

A successful query with no output means the remote branch is gone. If it still appears, check the source repository's settings and branch rules before deleting anything.

**If you used a fork**, run `git fetch upstream` and set `base=upstream/main` before continuing, assuming `upstream` points to `izhl/z-harness`.

With a clean working tree, run the following in the same shell. Fetching with `--prune` removes stale remote-tracking references. The last two commands delete the local branch only if its tip is already in the project's `main`.

```sh
git fetch --prune origin &&
git switch main &&
git merge --ff-only "$base" &&
git merge-base --is-ancestor "refs/heads/$branch" "$base" &&
git branch -d -- "$branch"
```

If any step fails, keep the branch and compare its commits with the merged PR. You may have added work since the merge, or a squash or rebase may have changed the commit IDs. Do not force-delete the branch.

## Development setup

Use Go, Git, and Python 3 in a separate Git working tree. Tests use only temporary directories, synthetic data, and local loopback addresses. Everyday development requires no model account or private services.

```sh
export GOWORK=off GOTOOLCHAIN=local GOPROXY=off
gofmt -l .
go vet ./...
go test -race -count=1 ./...
python3 scripts/check-standalone.py
```

`gofmt -l` should print nothing. Start each fix with a test that reproduces the problem, then run the checks above. If you change an API, update the examples that show how external applications use it. Keep each pull request focused on one issue to make review easier.

Cross-package scenarios for the root package live in [test/](test/). Run them separately with `go test -count=1 ./test`. Unit tests for subpackages, CLI tests, and tests for the standalone embedding example stay in their respective packages. Run `go test ./...` for the full suite. Running only `go test .` skips these tests.

## Code and data boundaries

- `api/ports` depends only on the standard library. `api` may import `api/ports`. Consumers should use only the root package and these two public packages. Check shared errors with `errors.Is` or `errors.As`.
- Keep the kernel independent of any business domain. The host supplies business rules, deployment configuration, and third-party adapters. Before adding a dependency, discuss why it is needed, its license and maintenance status, alternatives, and its impact on the module graph and offline builds.
- For changes to a persistent format, include fixtures from previous versions, valid and invalid examples, compatibility notes, and rollback instructions. Never give a published event name a new meaning.
- Test concurrency changes for cancellation, resource release, failures, and data races. Keep real inputs, credentials, internal addresses, and production traces out of logs and tests.
- Confirm that you have the right to contribute your work under [MIT](LICENSE). Identify third-party sources, describe your changes, and include any required attribution. As the independent development statement in [ZIT](ZIT.md) explains, you may study publicly documented design ideas behind Claude Code and implement them independently. Do not contribute third-party implementations, prompts, or private materials without authorization. You do not need to sign ZIT to contribute. Treat other participants with respect and give specific review feedback about behavior others can verify.

Maintainers review provenance, API compatibility, event semantics, tests, and dependencies before merging. If a proposal requires a design change, describe its impact and trade-offs in an issue first.
