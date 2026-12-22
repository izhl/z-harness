# Governance and releases

The initial maintainer, `@izhl`, is responsible for public APIs, compatibility, security report triage, and releases. Document changes to maintainer permissions in a public pull request, including the scope of the change and how responsibilities will transfer. Contributors can propose changes in issues. Maintainers explain in the relevant pull request why they accepted or deferred a proposal.

## Merging changes

The default branch, `main`, is protected. The same rules apply to contributors, maintainers, and repository administrators. All changes require a [pull request](CONTRIBUTING.md#submit-a-pull-request). Direct pushes, force pushes, and deletion of `main` are blocked.

Before merging, confirm that the PR branch is up to date with `main` and that both required GitHub Actions checks have passed on the current revision. The checks are `verify (1.26.12)` and `verify (1.27.5)`. When changing the [Go matrix](.github/workflows/ci.yml), update the required check names in branch protection, the contribution guide, and the PR template together.

The required approval count is zero, so a sole maintainer can merge their own PR once these conditions are met. Maintainers still review authorization, tests, documentation, and dependencies. For changes involving permissions, log formats, or key handling, first describe the threats and failure cases and invite a second reviewer.

CI for external pull requests runs without secrets and with read-only repository permissions. Never run code from external pull requests in a workflow with write access. Keep real keys out of build arguments and logs.

## Branch cleanup

This repository enables GitHub's [automatic deletion of head branches](https://docs.github.com/en/repositories/configuring-branches-and-merges-in-your-repository/configuring-pull-request-merges/managing-the-automatic-deletion-of-branches). After a PR merges, GitHub removes the source branch if the repository rules allow it. The target branch `main` stays protected.

For a PR from a fork, automatic deletion requires the fork to enable this setting and the person merging the PR to have write access to the fork. Contributors [clean up their local branches](CONTRIBUTING.md#after-merge) separately.

## Versioning and releases

`main` contains the source for the public development preview. There are no stable release tags yet. Public APIs and log formats may change before the first stable release. Document migration and rollback procedures for breaking changes in the changelog.

1. Review the [provenance records](docs/provenance.md), private reporting channel, dependency declarations, commit history, and release scope. Confirm the right to publish all contributions under [MIT](LICENSE) and preserve the license that accompanied each earlier version. The repository's [ZIT](ZIT.md) contains a public statement and a separate agreement template. Maintainers must never treat contributing, downloading, or using the project as signing the agreement. They may sign on a contributor's behalf only with authorization.
2. Choose a clean, reviewed commit. Run CI with both Go toolchains, extract the module independently, and verify it in an external consumer project. Before releasing a new format, use logs from the previous version to test read-only access and recovery.
3. Update `CHANGELOG.md` with the scope of compatibility, migration steps, and known limitations. Use an immutable `vMAJOR.MINOR.PATCH` tag. For v2 and later, include the corresponding major version in the Go module path. Do not create release tags for versions used by the test proxy.
4. Publish the commit ID, source archive, and SHA-256 checksum. Include the license notices required by the project and toolchain in binary distributions. If a defect surfaces, publish a corrected version and identify the affected versions. Never silently move an existing tag.
5. Users decide when to upgrade. Before upgrading, back up sessions and keys and check whether the version you would roll back to can read newly written data.
