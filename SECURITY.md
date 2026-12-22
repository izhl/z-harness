# Reporting security vulnerabilities

Keep vulnerability details out of public issues, pull requests, and attachments. Please use [GitHub private vulnerability reporting](https://github.com/izhl/z-harness/security/advisories/new) whenever possible. If that option is unavailable, contact the maintainer, `@izhl`, through an established private channel. If you have no private channel, you may publicly request that the maintainer enable private reporting. Omit all vulnerability details from that request.

Include the commit ID, Go version, operating system, a minimal reproduction using synthetic data, and the expected and actual behavior. Do not upload real logs, keys, business data, or a full dump of environment variables. The maintainer assesses the impact privately and coordinates the fix and regression testing before publishing the affected scope and upgrade guidance.

## Trust boundaries

- This development preview runs on a single host. The host application is responsible for authentication, authorization, credentials, outbound network access, and tool isolation. The CLI defaults to local, single-user operation and provides no multi-user authentication or authorization. Do not expose it directly to the public internet.
- In-process tools and host-supplied storage and model adapters run with the host's privileges. They must honor cancellation. Do not run untrusted scripts, arbitrary shell commands, or downloaded executables.
- Replay results, receipts, and subscriptions returned by the API may contain plaintext. Treat them as sensitive data and avoid forwarding them directly to external clients. Treat model-generated arguments and text, as well as tool results, as untrusted input.
- Built-in encryption protects event payloads. Metadata remains visible, including tenant and session IDs in paths, batch boundaries, sizes, and sequence numbers. Keys reside in separate local files. Anyone with access to both the logs and the keys can decrypt the payloads. This design cannot protect against someone who controls the host under the same user account or against a full rollback to an older backup.
- Use private local paths with controlled access. Keep keys out of source repositories. Back up data and keys separately and verify that you can restore them. Never put credentials in model endpoint URLs.
