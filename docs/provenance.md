# Provenance and publication scope

[z-harness](../README.md) · English · [简体中文](zh_CN/provenance.md)

| Material | Origin and purpose | Checks before publication |
| --- | --- | --- |
| Go code, examples, and synthetic tests | Written for this project with AI-assisted programming. The design uses common techniques such as event logs, embeddable interfaces, model-driven tool selection, and controlled dispatch. | Review each contributor’s rights, contractual and confidentiality obligations, and authority to license their work under MIT. |
| Documentation, scripts, and workflows | Written to support independent builds and collaboration. | Check examples, identifiers, paths, and history for internal material and credentials. |
| [MIT license](../LICENSE) | Restores the project's original standard license text and copyright notice. | Confirm that all contributions in the release can be distributed under MIT. |
| [ZIT 1.0](../ZIT.md) | A public statement and a separate agreement template drafted for this project. | Signing is optional for contributors and users. An authorized party should review the terms before entering into an agreement. |
| Go standard library and runtime | Supplied by the local Go toolchain. The repository includes no copies of their implementations. | When distributing binaries, check the toolchain's LICENSE, PATENTS, and third-party notices. |
| GitHub Actions | CI uses checkout and setup-go, each pinned to a commit. | Review the source, permissions, and changes before updating either action. |

The module currently has no third-party Go dependencies. External projects informed the design. This repository contains none of their implementation code, assets, or real sessions. Before adding third-party material, document its source URL, exact version, license terms, modifications, and required notices.

## Public development preview

The first public source snapshot includes the Go module, public documentation, synthetic tests, examples, and build verification tools. Earlier local development history and internal reviews remain private. Some fixtures retain the version identifiers used when the samples were generated so that their formats can be traced.

## Licensing

The current development preview uses the standard [MIT license](../LICENSE), with SPDX identifier `MIT`. ZIT separately states the project's position and provides an agreement template. The license accompanying each earlier version applies to that version. New contributions must identify their sources, retain existing third-party notices, and confirm that the contributor has the right to license the work under MIT.
