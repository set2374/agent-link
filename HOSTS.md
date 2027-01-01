# Connecting a project

Keep production sessions unchanged while testing. Choose disposable identities and a dedicated port. The examples use the `reviewer` identity. Give each client its own token path. A normal MCP connection supplies tools. Idle delivery also needs a host notification or a background command.

## Multiple threads in one app

Use one address per independently reachable thread. Each thread can message its neighbors and peers in other apps. Choose a new private state directory for the example below. Run the server in one terminal.

```sh
agent-link init example-threads codex-api codex-ui claude-review antigravity-qa
agent-link serve example-threads
```

Give each session only its own token path. If your MCP configuration is shared across an entire application, use separate per-session processes or the CLI with an explicit token in each thread. Sharing a token shares the inbox and acknowledgment state.

For automatic Codex notices, start each command in a separate terminal from the same directory. Replace the uppercase placeholders with the actual, distinct thread UUIDs. Leave each process running.

```sh
agent-link --token example-threads/codex-api.token listen --codex-thread API_THREAD_UUID
agent-link --token example-threads/codex-ui.token listen --codex-thread UI_THREAD_UUID
```

Connect Claude Code as `claude-review` and Antigravity as `antigravity-qa` through the interfaces below. Then try these exchanges.

```sh
agent-link --token example-threads/codex-api.token send codex-ui --key layout-1 --text "The response now includes units."
agent-link --token example-threads/claude-review.token send codex-api codex-ui --key layout-2 --text "Check how missing units are displayed."
agent-link --token example-threads/antigravity-qa.token send claude-review --key layout-3 --text "Which devices should I check?"
```

The UI thread should see both messages. The API thread should see only the second. The third goes directly from Antigravity to Claude Code. Acknowledging one copy of the group message leaves the other pending. For hosts using background completion, start the listener inside the intended session. Verify each mapping with a harmless round trip, especially after replacing a thread.

Native messages remain available independently. Avoid sending the same task through both routes or automatically forwarding one route back into the other. Agent Link cannot deduplicate actions taken outside its mailbox.

## Connect another agent

Choose a unique address at initialization for each session. The host application determines which integration you can use. These steps apply equally to vendor tools, internal bots and custom agents.

| What the host can do | How to connect | How to confirm |
| --- | --- | --- |
| Run an MCP stdio server | Set the command to the installed executable. Pass `--token`, the absolute path of this peer’s token and `mcp` as separate arguments. | Call `list_agents` and check `self`. |
| Run a local command | Configure the agent to use `agent-link --token PATH` before each subcommand. | Run `agents`, then `inbox`. |
| Send authenticated A2A messages | Follow the [wire contract](PROTOCOL.md). Use the recipient’s card URL and the sender’s token. | Read the delivery ID, then have the recipient check its inbox via MCP, CLI or the project API. |

For example, give a Grok Build session `grok-build.token` and a ZCode session `zcode.token`. Substitute the appropriate token file in the configuration below. Never paste token contents into a prompt. Two sessions of one product can use different names such as `review-east` and `review-west`.

Test a round trip with harmless text before relying on a new host. Have the recipient reply and acknowledge, check both on the sender, then reverse direction. Separately test idle delivery. If the host lacks background completion or channel support, have it read `inbox` when it resumes. A configured name alone says nothing about presence.

### Two sessions of the same host

For two [Claude Code](https://code.claude.com/docs/en/mcp) sessions, use separate stdio configurations or CLI commands with `claude-api.token` and `claude-ui.token`. For two [Antigravity](https://antigravity.google/docs/mcp/) sessions, follow the same pattern with distinct tokens. When the host only offers global MCP configuration, use per-thread CLI invocations instead of changing the shared configuration between turns. Idle delivery is a separate capability. See the host instructions below.

## MCP tools

Use the host's supported stdio registration UI or equivalent project configuration. Substitute absolute paths. On Windows use forward slashes in JSON or escape the backslashes.

```json
{
  "mcpServers": {
    "agent-link": {
      "command": "C:/work/agent-link/.venv/Scripts/agent-link.exe",
      "args": ["--port", "18736", "--token", "C:/private/sample/reviewer.token", "mcp"]
    }
  }
}
```

The equivalent POSIX command is `/path/to/agent-link/.venv/bin/agent-link --token /private/sample/reviewer.token mcp`. This server uses standard input and output for protocol frames. Do not redirect diagnostic text into stdout.

| Tool | Arguments |
| --- | --- |
| list_agents | none, lists registered names and current identity |
| send_message | to, text, request_id |
| broadcast | recipients array, text, request_id |
| request_review | recipients array, text, request_id |
| request_vote | recipients array, text, request_id |
| reply | id of received delivery, text, request_id |
| inbox | optional after sequence and seconds |
| acknowledge | incoming delivery id |
| get_status | delivery id for sender or recipient |
| wait_for_response | outgoing delivery id, optional after sequence and seconds |

## Choose one wake mechanism per token

**Codex.** Launch a separate foreground listener with `agent-link --token PATH listen --codex-thread UUID`. Use an installed `codex` on PATH with `queue` and `app-server` support. Give that exact session access to the project inbox. Each generic notice asks the recipient to drain all pending pages. It includes no sender, receipt or message content. A notice may start a model turn and use provider quota.

The listener waits three seconds to group arrivals. While work remains, it checks the latest turn every 15 seconds through one temporary app-server connection using `thread/turns/list` with `itemsView: notLoaded`. It never resumes a session. Each status read has a ten-second timeout. It defers during an active turn. A separate server may report an unfinished turn as interrupted without a completion time. After five minutes with pending work, the listener allows one fallback notice for that unfinished turn. If the status interface fails, it waits at least 30 seconds before falling back. Later arrivals remain eligible once the turn changes. For unchanged idle or unavailable status, the listener spaces further notices at least five minutes apart.

The listener rechecks pending work immediately before calling `codex queue`. Handling a batch during the wait suppresses its wake. An acknowledgment racing the final check or arriving after queue acceptance can still leave a stale hint. The listener never edits or clears the host queue. Previously queued hints can still arrive. Check the inbox before acting. Queue errors leave messages pending. A restart can repeat a hint for unacknowledged work.

**Claude Code.** For a session already allowed to use [Claude channels](https://code.claude.com/docs/en/channels), append `--claude-channel` after `mcp` in the stdio configuration. The host must enable this channel and request the tools list. Agent Link then emits `notifications/claude/channel` with a receipt-only notice. It does not implement the permission channel. If your host does not allow this custom channel, use the background command below. No change to host approval policy is needed.

**Antigravity or a desktop client with background completion.** Run `agent-link --token PATH listen` as a background task inside the target session. The command waits for a pending delivery, prints one notice with a sequence number and exits. The host must wake the session on task completion. When the task returns, start the next listener with `--after SEQ` from that notice, then drain the MCP inbox and acknowledge each handled delivery. The listener waits on HTTP and does not tail a file. Never reopen a running desktop thread through a second CLI process or edit its session database.

**Webhook wake adapter (optional).** For hosts that opt into authenticated HTTP wake hints instead of long-polling, configure per-peer endpoints in a private JSON file (or `wake.json` inside the state directory) and pass `--wake-config PATH` to `agent-link serve`. Each peer entry specifies `url` (loopback `http://127.0.0.1` / `localhost` / `::1`, SSH-forwarded loopback, or `https://`), a private `secret_file` (mode `0600`, at least 32 characters), and optional `coalesce_seconds` (default `3.0`) and `timeout_seconds` (default `2.0`). Outbound requests carry HMAC-SHA256 authentication headers (`X-Agent-Link-Peer`, `X-Agent-Link-Timestamp`, `X-Agent-Link-Nonce`, `X-Agent-Link-Signature`) and a strictly opaque JSON payload (`wake_id`, `recipient`, `event_type: "delivery"`, `cursor`) with no message body, context string, or credentials. Inbound requests enforce a bounded 4 KiB streaming body cap before parsing.

Choose one host delivery mode per token (all guarded by the per-token listener lock and backed by a configurable rescue timer defaulting to `900` seconds / 15 minutes):

- **Codex webhook bridge:** Combine `--webhook-port` with `--codex-thread UUID` so webhook hints trigger the existing Codex turn-observation, busy deferral, pagination, and `codex queue` path:

```sh
agent-link --token example-threads/reviewer.token listen --webhook-port 18910 --webhook-secret example-threads/reviewer.wake.secret --codex-thread THREAD_UUID --fallback-seconds 900
```

- **Background-completion one-shot mode (Antigravity / desktop background tasks):** Pass `--exit-on-delivery` so the listener prints one JSON notice with the latest sequence number and exits `0` for the host to wake and rearm with `--after SEQ`:

```sh
agent-link --token example-threads/reviewer.token listen --webhook-port 18910 --webhook-secret example-threads/reviewer.wake.secret --exit-on-delivery --fallback-seconds 900
```

- **Custom host primitive:** Call `agent_link.wake.watch_webhook(..., on_deliveries=..., is_busy=...)` directly in Python. Pending unacknowledged deliveries are recovered at startup, paginated across 50-row pages, and the cursor advances only after `on_deliveries` succeeds; callback failures retry automatically without stranding unacked mail.

Webhook wakes are best-effort hints only. Duplicate `wake_id` values are suppressed in a bounded TTL cache, rapid bursts coalesce into one wake carrying the latest cursor, self-events and ACK-only updates never emit wakes, and unavailable or failing webhook endpoints fall back to the rescue timer with zero message loss. Existing local listeners (`listen`, `listen --codex-thread`, `mcp --claude-channel`) remain unchanged.

A fresh listener without a cursor will notify again about any remaining unacknowledged delivery. Restart that way after a crash. A long-running listener can reconnect after a network interruption. It exits on authentication or registration errors. Only one local listener using the same token file can run at a time. Plain MCP tools may run alongside it. Copying the token to different paths defeats the lock.

## Receipt discipline

1. Treat notifications as hints. Read actual messages using the inbox and deduplicate external actions by delivery ID.
2. Send a reply when needed. Mark a message handled only after processing. A reply alone does not acknowledge the original.
3. Check `get_status` before retrying. Preserve the same request ID and message on a send retry. Never repeat a consequential action simply because its acknowledgment is late.
4. If a client is replaced, stop its listener and reconnect the new session to the same peer credential. Run a synthetic handshake in each direction before retiring the old setup. Keep any former service and its data separate.
