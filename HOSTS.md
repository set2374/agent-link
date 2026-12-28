# Connecting a project

Keep production sessions unchanged while testing. Choose disposable identities and a dedicated port. The examples use the `reviewer` identity. Give each client its own token path. A normal MCP connection supplies tools. Idle delivery also needs a host notification or a background command.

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

**Codex.** Launch a separate foreground listener with `agent-link --token PATH listen --codex-thread UUID`. It calls the installed `codex queue` for that specific thread. The notice contains a delivery ID and sender, never the peer's message body. Make sure the executable is on PATH and the target session can use this project's MCP tools. The host may defer the notice while busy. Sending a notice may start a model turn or use provider quota. A queue error exits the listener and leaves the message pending.

**Claude Code.** For a session already allowed to use [Claude channels](https://code.claude.com/docs/en/channels), append `--claude-channel` after `mcp` in the stdio configuration. The host must enable this channel and request the tools list. Agent Link then emits `notifications/claude/channel` with a receipt-only notice. It does not implement the permission channel. If your host does not allow this custom channel, use the background command below. No change to host approval policy is needed.

**Antigravity or a desktop client with background completion.** Run `agent-link --token PATH listen` as a background task inside the target session. The command waits for a pending delivery, prints one notice with a sequence number and exits. The host must wake the session on task completion. When the task returns, start the next listener with `--after SEQ` from that notice, then drain the MCP inbox and acknowledge each handled delivery. The listener waits on HTTP and does not tail a file. Never reopen a running desktop thread through a second CLI process or edit its session database.

A fresh listener without a cursor will notify again about any remaining unacknowledged delivery. Restart that way after a crash. A long-running listener can reconnect after a network interruption. It exits on authentication or registration errors. Only one local listener using the same token file can run at a time. Plain MCP tools may run alongside it. Copying the token to different paths defeats the lock.

## Receipt discipline

1. Treat notifications as hints. Read actual messages using the inbox and deduplicate external actions by delivery ID.
2. Send a reply when needed. Mark a message handled only after processing. A reply alone does not acknowledge the original.
3. Check `get_status` before retrying. Preserve the same request ID and message on a send retry. Never repeat a consequential action simply because its acknowledgment is late.
4. If a client is replaced, stop its listener and reconnect the new session to the same peer credential. Run a synthetic handshake in each direction before retiring the old setup. Keep any former service and its data separate.
