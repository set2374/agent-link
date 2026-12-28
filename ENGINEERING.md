# Engineering record

## Reuse Review:
- Need: Deliver durable peer messages across independent desktop agents without changing their session stores, injecting shell commands or assuming a human approved an action.
- Search: Reviewed the A2A request handler, the MCP stdio server, Codex queue delivery, Claude channel notifications and background task completion in desktop hosts. See [host integration](HOSTS.md) and [the wire contract](PROTOCOL.md).
- Native option: Use the official A2A JSON-RPC routes and protobuf messages, the MCP SDK stdio server, the existing Codex queue command, Claude channel events, and the background command completion behavior already used in the desktop clients. Use SQLite for transactions and filelock for portable process exclusion.
- Gap: The desktop queue and listener patterns alone lack an interoperable per-peer receipt and replay boundary. No verified public API appends a turn to the existing Antigravity desktop thread from another runtime.
- Decision: Wrap the native clients and extend the standard SDK handler with a message-only mailbox, one private state directory per project and common MCP tools. Reuse the working wait-and-exit behavior without importing any existing user configuration or state.
- Duplication check: No new JSON-RPC parser, model launcher, session-store reader, custom cryptography, file polling daemon or scheduler. The SQLite receipt record serves all transports.

## Root Cause Review:
- Symptom: A successful write can be mistaken for confirmed handling. An idle session can miss an in-flight handoff, or see a duplicate when a sender retries.
- Root cause: The underlying delivery contract varies between hosts. Existing session hosts have distinct event lifecycles. A listener cursor records consumed bytes, while a recipient decision happens later and can be lost on interruption.
- Evidence: The native Codex command queues a turn. The existing direct-lane listener advances a bookmark on read. Neither records the recipient's application-level acknowledgment.
- Scope: Each affected delivery path covers send, broadcast, review, vote, reply and wake paths, including process restarts and callers using different transports.
- Fix strategy: The mailbox schema separates stored messages, transient notices, explicit acknowledgments and replies. Persist each fan-out in a single transaction, deduplicate by sender and caller key, and bind operations to the authenticated participant.
- Regression test: The integration test suite in tests/test_service.py covers retries, visibility, active waits, advisory replies, wake payloads and restarts. tests/test_release.py exercises the installed CLI and channel over real local subprocesses using synthetic peers.
- Blast radius: New private project only. No existing client registrations, state, schedules, runner registrations, live data or permissions change.

## Codex-Native Verdict:
- Verdict: EXTENDS-NATIVE
- Codex evidence: codex-rs/cli/src/main.rs and codex-rs/cli/src/queue_cmd.rs expose queue by exact thread or name. The optional client uses the exact UUID form.
- Why ours: The native queue handles a single host. The project adds cross-host application receipts and peer mailboxes while leaving the native session lifecycle alone.

## Reuse Review: SSH bridge

- Need: Let remote peers use one mailbox while retaining loopback HTTP.
- Search: Inspected agent_link/client.py (connect, events), server.py (card and loopback routing), agent_link/__main__.py, pyproject.toml, tests/test_release.py and installed OpenSSH 10.5. No existing cross-machine transport was present.
- Native option: OpenSSH local port forwarding with a preconfigured host alias, existing SSH authentication and the existing token per peer.
- Gap: Starting an equivalent forward by hand requires keeping the two loopback addresses, ports, host verification and failure behavior consistent.
- Decision: Wrap the foreground client with an argument vector, one validated host and the same port on each end. Leave policy, keys and authorization to OpenSSH. Do not start the bridge implicitly.
- Duplication check: No second server, custom transport protocol, new dependency, remote command execution or changes to mailbox storage. Tests exercise validation, failure propagation and effective OpenSSH configuration without a live account.
