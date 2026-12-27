# Public packages and import checks

[z-harness](../README.md) · English · [简体中文](zh_CN/architecture-checks.md)

Run the checks from the module root. They use only the current Go toolchain and the standard library.

```sh
GOWORK=off GOPROXY=off go test -count=1 -v ./internal/architecture
```

The [dependency check](../internal/architecture/dependencies_test.go) parses Go syntax trees for production code on all platforms, including files excluded from the current build. Ordinary subpackages belong to the same implementation layer as their parent. The check compares direct imports across layers against the `edges` table. Before adding a package or changing the direction of a dependency, review the design and negative test cases, then update the table. The Go compiler checks for import cycles on the actual build target.

| Importing package or layer | Direct dependencies allowed within this module |
| --- | --- |
| `api/ports` | None |
| `api` | `api/ports` |
| Root package | `api` and `internal/agent` |
| CLI and examples | The root package and both public API packages |
| Storage, sandbox, credentials | `api/ports` |
| Requests and projections | Requests may import projections and events. Projections may import events. Both may import ports. |
| Agent loop | Combines public contracts with internal implementations for models, tools, policy, storage, and other services. |

The check also flags string literals that duplicate messages passed to `errors.New` in `api/ports`. Creating a new error with the same message breaks identity checks with `errors.Is`. Reuse the public sentinel errors and wrap them with `%w` as needed. Port tests must still cover dynamically constructed errors and third-party behavior.

The [signature check](../internal/architecture/signatures_test.go) reads compiler export data for the current build and for `linux/amd64`, `linux/arm64` and `darwin/arm64` with cgo disabled on the three fixed targets. It disables workspaces and toolchain downloads. Cross-target checks inspect types without executing foreign binaries. It uses `go/types` to inspect exported objects in the root package, `api`, and `api/ports`, including inferred types, pointer methods, embedded interfaces, aliases, callbacks, and generic constraints. Public named types from the standard library are allowed. Types from this module must be exported and accessible. Struct fields and interface methods must allow external callers to construct values or implement interfaces.

Negative tests cover imports in the wrong direction, types from internal packages, and inaccessible fields and methods. Use `-count=1` to include new source files in the check without reusing cached test results. For independent module imports, error identity, and verification of actual build artifacts, see [standalone verification](standalone.md).
