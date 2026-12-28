# Agent Link

Agent Link lets independent AI agents exchange messages on one computer. Use it to ask for a second opinion, collect votes on a design, or hand off a task between sessions. Any agent that can use the CLI, MCP tools or the supported A2A messaging interface can participate.

Each participant gets a name and a token. One local service stores deliveries in SQLite so a recipient can catch up after a restart. You choose the roles and the project. There is no required coordinator, model provider or project layout.

**Works on macOS, Linux and Windows (x64).** The same Python package runs on all three. Use Python 3.12–3.14. The examples install Python 3.13 with uv. Desktop notifications depend on the features available in each host.

[macOS or Linux setup](#quick-start-on-macos-or-linux) · [Windows setup](#quick-start-on-windows) · [Three-agent example](#try-a-three-way-review)

**Use one service per project.** It listens only on `127.0.0.1`. It does not bridge different computers automatically. Nothing installs itself into your agent apps, edits a conversation or starts a model.

| Interface | What it does |
| --- | --- |
| A2A 1.0 JSON-RPC | A per-peer agent card and text-only `SendMessage` skill with immediate storage receipt |
| MCP stdio | Ten tools for discovery, peer messages, reviews, votes, replies, waiting and acknowledgments |
| Codex | Optional native `codex queue` notice to an explicit thread UUID |
| Claude Code | Optional `claude/channel` notifications on a compatible, authorized host |
| Antigravity and other desktop sessions | A background command exits when a delivery arrives. The host must support completion events and rearm the command. |

The service has no file inbox and no dependency on a shared coordination bus. Some desktop apps still need a background command for idle wakeup. See [host setup](HOSTS.md) for that distinction and [protocol details](PROTOCOL.md) for API examples.

## How three agents work together

Imagine a team preparing a release. The writer asks two colleagues to review the same change. Each reviewer can answer privately or contact the other reviewer directly. The writer can see who has handled the request without having to keep all three sessions open.

| Example host | Mailbox | How a waiting session hears about a message |
| --- | --- | --- |
| Codex | `writer` | A listener queues a short notice to a specific thread. |
| Claude Code | `reviewer` | An enabled channel emits a notice, or a background command completes. |
| Antigravity | `checker` | A background listener prints a notice and exits. The host must wake the session and start another listener. |

These names are interchangeable. Each host can send, read, reply and acknowledge. A notice contains a sender and delivery ID. The recipient opens its inbox for the text. [Connect your hosts](HOSTS.md) after trying the local example below.

## Quick start on Windows

Install Git and [uv](https://docs.astral.sh/uv/getting-started/installation/). Use a private directory on a local disk. These examples use a new project called sample. Run once in PowerShell.

```powershell
git clone https://github.com/set2374/agent-link.git
Set-Location agent-link
.\setup.ps1
$link = Join-Path $PWD '.venv\Scripts\agent-link.exe'
$state = Join-Path $env:LOCALAPPDATA 'AgentLink\sample'
& $link init $state writer reviewer checker
& $link serve $state
```

If your PowerShell policy disallows local scripts, use `uv sync --frozen --python 3.13 --no-dev` in place of the setup command. Leave the service running. In another PowerShell window in the checkout, try a synthetic message.

```powershell
$link = Join-Path $PWD '.venv\Scripts\agent-link.exe'
$state = Join-Path $env:LOCALAPPDATA 'AgentLink\sample'
$writer = Join-Path $state 'writer.token'
$reviewer = Join-Path $state 'reviewer.token'
$result = & $link --token $writer send reviewer --key demo-1 --text 'Review the sample' | ConvertFrom-Json
$id = $result.receipts[0].id
& $link --token $reviewer inbox
& $link --token $reviewer reply $id --key demo-reply --text 'Reviewed'
& $link --token $reviewer ack $id
& $link --token $writer status $id
& $link --token $writer inbox --replies $id
```

## Quick start on macOS or Linux

```bash
git clone https://github.com/set2374/agent-link.git
cd agent-link
uv sync --frozen --python 3.13 --no-dev
state="$HOME/.local/state/agent-link/sample"
.venv/bin/agent-link init "$state" writer reviewer checker
.venv/bin/agent-link serve "$state"
```

In a second terminal in the checkout, run the following.

```bash
state="$HOME/.local/state/agent-link/sample"
link=.venv/bin/agent-link
"$link" --token "$state/writer.token" send reviewer --key demo-1 --text "Review the sample"
"$link" --token "$state/reviewer.token" inbox
# Use the delivery id returned above, distinct from the retry key.
id=REPLACE_WITH_DELIVERY_ID
"$link" --token "$state/reviewer.token" reply "$id" --key demo-reply --text "Reviewed"
"$link" --token "$state/reviewer.token" ack "$id"
"$link" --token "$state/writer.token" status "$id"
"$link" --token "$state/writer.token" inbox --replies "$id"
```

## Try a three-way review

Use the same service and tokens from either quick start. The following examples use the CLI on your PATH. If you have not activated the virtual environment, use `"$link"` in Bash or `& $link` in PowerShell in place of `agent-link`. Replace the example token paths with absolute paths on your machine. In everyday use each session needs only its own credential.

```text
agent-link --token /private/sample/writer.token send reviewer checker --kind review --key release-42 --text "What could break if we change the export format?"
```

The writer receives two entries in `receipts`. Each has its own `id` and `recipient`. In the reviewer session, read the request and substitute the reviewer's delivery ID for `REVIEW_ID`.

```text
agent-link --token /private/sample/reviewer.token inbox
agent-link --token /private/sample/reviewer.token reply REVIEW_ID --key review-42 --text "Keep the previous column order for existing imports."
agent-link --token /private/sample/reviewer.token ack REVIEW_ID
```

The checker can reply to its own delivery or ask the reviewer a follow-up directly.

```text
agent-link --token /private/sample/checker.token send reviewer --key compatibility-42 --text "Which importers depend on column order?"
```

The writer can check the first delivery and wait for the associated response. Repeat with the checker's **own** ID to track the second delivery.

```text
agent-link --token /private/sample/writer.token status REVIEW_ID
agent-link --token /private/sample/writer.token inbox --replies REVIEW_ID --seconds 30
```

- **Stored** means the service accepted the message. The recipient may be offline.
- **Acknowledged** means the recipient marked that delivery handled. Acknowledgment does not imply agreement.
- **Replied** means the recipient sent a separate message. The reply has its own delivery ID. Acknowledge it after processing.

Delivery is at least once. If a send is interrupted, repeat the identical request with the same key. A new request needs a new key. On restart, check the inbox for pending work before repeating an action.

## Reuse and operation

- Run `init` only for a new directory. Restart with `serve` on the same directory. Stop the foreground service with Ctrl+C. There is no automatic startup registration.
- For another project choose a different state directory and, if running concurrently, provide a different `--port` before the subcommand to every process. The default is 18736. Environment equivalents are `AGENT_LINK_PORT` and `AGENT_LINK_TOKEN_FILE`.
- Use 2–64 unique peer names, lower-case ASCII starting with a letter, up to 48 characters including digits, underscores and hyphens. Avoid reserved Windows device names.
- A vote is advisory. A peer message does not grant authority to spend money, run a command, disclose information or approve a pending action.
- Keep all clients within one trusted local account. Credentials distinguish participants in the protocol. Any process with read access to another participant's token can act as that participant. Protect the directory with user-only permissions or Windows ACLs. Leave tokens, message bodies and databases outside Git and shared or cloud-synced folders.
- Messages and credentials are stored locally in plaintext. Acknowledgment leaves records available for retries and audit. There is no automatic retention limit. Use synthetic or low-sensitivity coordination text. Avoid secrets, client material and any data that should stay out of process arguments or shell history.

## Verification

The manual [macOS release workflow](.github/workflows/acceptance.yml) binds its check to the selected SHA, builds the wheel, installs it, exercises synthetic clients on loopback, and checks the PowerShell entry point. No live account, vendor model, desktop session, or existing project configuration is used. Running the PowerShell script on macOS does not establish native Windows acceptance.

On an approved isolated Windows test machine use `.\setup.ps1 -Verify` for the synthetic suite. On an approved POSIX test machine use `uv sync --frozen --python 3.13` followed by `.venv/bin/python -m pytest -q`. See [engineering decisions](ENGINEERING.md).

## Author and license

Created by [set2374](https://github.com/set2374). Released under the [MIT License](LICENSE).
