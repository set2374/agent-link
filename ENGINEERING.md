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

## Reuse Review: Codex inbox notifications

- Need: Wake an idle thread once for a burst of pending work and discard notifications for batches already handled through another path.
- Search: Inspected agent_link/client.py, agent_link/mailbox.py, tests/test_service.py, pyproject.toml, installed MCP and filelock, codex-rs/cli/src/queue_cmd.rs, Codex CLI 0.164.0 queue help and generated ThreadTurnsListParams, TurnStatus and ThreadQueueDeleteParams.
- Native option: Retain the exact UUID queue command and existing mailbox receive cursor. Use a bounded stdio request to the installed app server for the latest turn's status with items omitted.
- Gap: Queue submissions outlive mailbox acknowledgments. CLI queue offers no conditional enqueue or recall. An independent server cannot assume a thread unloaded there is idle in another process.
- Decision: Reuse one status connection per pending batch. Wait on busy turns, coalesce pending pages and recheck before sending a generic notice. Leave receipts, session state and existing queue entries alone.
- Duplication check: No new daemon, dependency, persistence mechanism or notification route. The existing CLI remains the sole writer for Codex notifications.

## Root Cause Review: queued notices after acknowledgment

- Symptom: Reading and acknowledging a burst while busy still results in a stream of stale Codex turns.
- Root cause: The underlying listener contract treated every receive row as an independent durable queue submission. Once queued, the host and mailbox maintain unrelated lifecycles.
- Evidence: The former watch loop called queue_codex once per events row. Mailbox.acknowledge updates the receipt only, and no queue submission ID was retained.
- Scope: The affected path is Codex notification delivery, including replies, bursts spanning multiple pages and acknowledgments from another client.
- Fix strategy: Use the pending inbox as the source for a single advisory wake. Defer during work, recheck after waiting and advance only through the submitted batch.
- Regression test: The integration test and unit cases in tests/test_codex.py cover active and interrupted turns, missing status, acknowledgments during waits and dispatch, pagination, rearming and queue failures.
- Blast radius: Only the optional Codex listener changes. No session resume, queue deletion, automatic acknowledgment or change to other hosts.

## Reuse Review: Optional authenticated webhook wake adapter

- Need: Provide an optional, best-effort, authenticated wake-only signal for peers that prefer push-based wake hints over polling, while keeping durable delivery and acknowledgments strictly on the existing mailbox and leaving all existing local listeners untouched.
- Search: Inspected `agent_link/mailbox.py:42-168`, `agent_link/server.py:139-227`, `agent_link/client.py:132-160`, `agent_link/codex.py`, `agent_link/__main__.py`, and `pyproject.toml` (installed `httpx>=0.28`, `starlette>=0.48`, `uvicorn>=0.35`, `pydantic`, `filelock>=3.20`, plus Python stdlib `hmac`, `hashlib`, `collections.OrderedDict`).
- Native option: Reuse `httpx.AsyncClient` for outbound webhook dispatch, `starlette`/`uvicorn` for the optional loopback receiver, `pydantic` strict models for opaque payload validation, stdlib `hmac`/`hashlib` for HMAC-SHA256 request signing, `filelock` (`listener_lock`) for single-wake-per-token enforcement, and the existing SQLite `messages` table for additive `first_read` lifecycle timestamps.
- Gap: Existing local wake mechanisms (`codex queue`, `claude/channel`, background completion) do not expose an authenticated HTTP webhook signal with bounded deduplication, burst coalescing, self/ACK suppression, and separate storage/wake/first-read/ACK diagnostics.
- Decision: Add an opt-in `agent_link/wake.py` module wired through optional parameters on `Mailbox` and `create_app` and optional CLI flags (`serve --wake-config`, `listen --webhook-port`). Keep default behavior completely unchanged when unconfigured.
- Duplication check: Zero new third-party dependencies, no second mailbox store, no alternate receipt protocol, and no changes to existing Codex, Claude Code, or background-completion listener paths.
