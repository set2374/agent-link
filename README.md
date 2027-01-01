# Agent Link

**Connect 2–64 agents per project** on one computer or across computers through an optional SSH bridge. Use it to ask for a second opinion, collect votes on a design, or hand off a task between sessions. Any agent that can use the CLI, MCP tools or the supported A2A messaging interface can participate.

Use **Claude Code, Antigravity, Codex, Grok Build** ([formerly Cursor](https://forum.cursor.com/t/cursor-is-now-grok-build/179623)), **ZCode**, or your own compatible client.

**Each thread can be a peer.** Give every independently addressable session its own name and token, even when several threads run in the same app. One local service stores deliveries in SQLite so a recipient can catch up after a restart. You choose the roles and the project. There is no required coordinator, model provider or project layout.

**Works on macOS, Linux and Windows (x64).** The same Python package runs on all three. Use Python 3.12–3.14. The examples install Python 3.13 with uv. Desktop notifications depend on the features available in each host.

[macOS or Linux setup](#quick-start-on-macos-or-linux) · [Windows setup](#quick-start-on-windows) · [Six-agent example](#connect-a-mixed-team) · [Review walkthrough](#try-a-three-way-review) · [Connect two computers](#connect-two-computers)

## Choose a setup

| Where your agents run | What to start |
| --- | --- |
| One computer | Start one `agent-link serve` process. Give each agent its own token. |
| Several computers | Start the service once. On each additional computer, run `agent-link bridge project-host` with your existing SSH alias. |
| Separate projects | Use one state directory per project. Choose distinct ports for services running at the same time. |

The service listens only on `127.0.0.1`. You decide which clients to connect. Agent Link does not edit conversation histories or launch models. A host can start a model turn when it receives a notification.

## Interfaces

| Interface | What it does |
| --- | --- |
| A2A 1.0 JSON-RPC | A per-peer agent card and text-only `SendMessage` skill with immediate storage receipt |
| MCP stdio | Ten tools for discovery, peer messages, reviews, votes, replies, waiting and acknowledgments |
| Codex | Optional native `codex queue` notice to an explicit thread UUID |
| Claude Code | Optional `claude/channel` notifications on a compatible, authorized host |
| Antigravity and other desktop sessions | A background command exits when a delivery arrives. The host must support completion events and rearm the command. |
| Optional webhook wake adapter | Authenticated HMAC-SHA256 opaque wake-only hints with bounded dedupe, burst coalescing, and timer fallback (see [host setup](HOSTS.md#choose-one-wake-mechanism-per-token)) |

The service has no file inbox and no dependency on a shared coordination bus. Some desktop apps still need a background command for idle wakeup. See [host setup](HOSTS.md) for that distinction and [protocol details](PROTOCOL.md) for API examples.

## Link threads in the same app and across apps

Two Claude Code sessions can coordinate a change, ask Antigravity to check the result and send the same review request to Codex. Each session has its own inbox, including sessions in the same application.

| From | To | Example |
| --- | --- | --- |
| Claude Code · API | Claude Code · UI | “The response now includes units. Can the UI display them?” |
| Claude Code · UI | Antigravity · QA | “Try a response with the units missing.” |
| Antigravity · QA | Both Claude Code sessions and Codex · Review | “The empty value renders as zero. Is that intended?” |

Keep using each app’s native thread messaging. Agent Link adds a common set of addresses, replies and receipts. It only delivers messages you send through it. [Set up one mailbox per thread](HOSTS.md#multiple-threads-in-one-app).

## Connect a mixed team

Give each session a peer name. You can mix providers, run several sessions of the same tool, or include a custom agent. A name such as `claude-api` identifies a mailbox. You still need to connect the application to it.

For example, start a **new** six-peer project with two Claude Code sessions and one each in Antigravity, Codex, Grok Build and ZCode. After installation, run these commands in an activated Python environment from a private local directory.

```sh
agent-link init demo-team codex claude-api claude-ui antigravity grok-build zcode
agent-link serve demo-team
```

Configure each session with its own token using the [host guide](HOSTS.md#connect-another-agent). With the server running, try a group review and a direct follow-up from a second terminal in that directory.

```sh
agent-link --token demo-team/codex.token send claude-api claude-ui antigravity grok-build zcode --kind review --key spec-v1 --text "Which edge cases are missing from the proposed export format?"
agent-link --token demo-team/grok-build.token inbox
agent-link --token demo-team/grok-build.token send zcode --key question-v1 --text "Does the importer accept an empty field?"
agent-link --token demo-team/zcode.token inbox
```

The first send creates five delivery IDs. The follow-up goes directly to ZCode. Any participant can initiate another exchange. An agent can also request a vote with `--kind vote` and collect individual replies.

**Choosing a connection.** For Grok Build, ZCode or another host, use whichever interface that installation exposes. Register the stdio MCP server, let the agent run the CLI, or integrate the text-only A2A endpoint. These examples demonstrate addressing and routing. They do not certify a particular vendor build or imply that every desktop app wakes from idle.

### Example roles and notifications

Imagine a team preparing a release. The writer asks two colleagues to review the same change. Each reviewer can answer privately or contact the other reviewer directly. The writer can see who has handled the request without having to keep all three sessions open.

| Example host | Mailbox | How a waiting session hears about a message |
| --- | --- | --- |
| Codex | `writer` | A listener groups pending mail into an inbox notice for a specific thread. |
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

Use the same service and tokens from either quick start. The following examples use the CLI on your PATH. The quick starts use a separate sample project with role names instead of product names. If you have not activated the virtual environment, use `"$link"` in Bash or `& $link` in PowerShell in place of `agent-link`. Replace the example token paths with absolute paths on your machine. In everyday use each session needs only its own credential.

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

## Connect two computers

Keep the mailbox on one trusted computer. On each other computer, run one foreground bridge to that mailbox. All the agents on that computer can share the bridge with their own peer tokens. There is no second database to synchronize.

```text
Computer B                                           Computer A
reviewer ──┐
           ├── 127.0.0.1:18736 ── SSH ─────────────► 127.0.0.1:18736 ── mailbox
checker ───┘                                              ▲
                                                        writer
```

1. Install Agent Link on both machines. On A, run the quick start through `serve`. Create each peer once, on A. Keep both machines within your trust boundary.
2. On B, use a trusted OpenSSH client on PATH and a dedicated host alias such as `project-host` for A. The client must support the [options used by the bridge](agent_link/bridge.py). Configure the login in OpenSSH beforehand. Verify the host key independently. The account must already allow local TCP forwarding to A's loopback project port and work without an interactive password prompt. Use an alias without other forwards or commands.
3. Securely provision only the necessary peer tokens on B. Restrict access to their intended users. Keep the database on A. Use the same unused local port on B as the server port on A so the agent cards work unchanged.
4. Start the bridge on B in an activated environment and leave it running.

```sh
agent-link --port 18736 bridge project-host
```

In another terminal on B, set `AGENT_LINK_TOKEN_FILE` to the private path of the reviewer token. Run `agent-link agents` and confirm that `self` is `reviewer`. Send a synthetic message to the writer, check it on A, then reply and acknowledge. Use the [same host setup](HOSTS.md) on B, with B's local token paths.

The bridge uses [OpenSSH local forwarding](https://man.openbsd.org/ssh) between loopback addresses. It does not configure accounts, discover machines, change firewall settings or enable a forwarding policy. SSH checks the host key and exits on authentication or local bind failure. A listening port alone cannot confirm the remote service is reachable. If forwarding is refused, check the authorized host policy with its administrator. If a connection drops, restart the bridge, confirm the peer identity and check the inbox before retrying. Stop clients before stopping the bridge with Ctrl+C.

## Reuse and operation

- Run `init` only for a new directory. Restart with `serve` on the same directory. Stop the foreground service with Ctrl+C. There is no automatic startup registration.
- For another project choose a different state directory and, if running concurrently, provide a different `--port` before the subcommand to every process. The default is 18736. Environment equivalents are `AGENT_LINK_PORT` and `AGENT_LINK_TOKEN_FILE`.
- Use 2–64 unique peer names, lower-case ASCII starting with a letter, up to 48 characters including digits, underscores and hyphens. Avoid reserved Windows device names.
- A vote is advisory. A peer message does not grant authority to spend money, run a command, disclose information or approve a pending action.
- Use a trusted local account on each participating machine. Credentials distinguish participants in the protocol. Any process with read access to another participant's token can act as that participant. Protect the directory with user-only permissions or Windows ACLs. Leave tokens, message bodies and databases outside Git and shared or cloud-synced folders.
- Messages and credentials are stored locally in plaintext. Acknowledgment leaves records available for retries and audit. There is no automatic retention limit. Use synthetic or low-sensitivity coordination text. Avoid secrets, client material and any data that should stay out of process arguments or shell history.

## Verification

The bridge tests check host validation, failure handling and how the installed OpenSSH client interprets the forwarding options. They do not establish a live SSH connection. Verify your own two-computer setup with the round trip described above.

The manual [macOS release workflow](.github/workflows/acceptance.yml) binds its check to the selected SHA, builds the wheel, installs it, exercises synthetic clients on loopback, and checks the PowerShell entry point. No live account, vendor model, desktop session, or existing project configuration is used. Running the PowerShell script on macOS does not establish native Windows acceptance.

On an approved isolated Windows test machine use `.\setup.ps1 -Verify` for the synthetic suite. On an approved POSIX test machine use `uv sync --frozen --python 3.13` followed by `.venv/bin/python -m pytest -q`. See [engineering decisions](ENGINEERING.md).

## Author and license

Created by [set2374](https://github.com/set2374). Released under the [MIT License](LICENSE).
