import argparse
import asyncio
import json
import os
from pathlib import Path
from uuid import uuid4

import httpx
from filelock import Timeout

from .client import api, connect, watch
from .wake import DEFAULT_RESCUE_FALLBACK_SECONDS, read_private_secret


async def run(args):
    op = args.op
    async with connect(args.port, args.token) as client:
        if op == "mcp":
            from .tools import serve_stdio

            await serve_stdio(client, args.token, args.claude_channel)
            return
        if op == "listen":
            if args.webhook_port is not None:
                from .wake import watch_webhook

                who = (await api(client, "agents"))["self"]
                secret = read_private_secret(args.webhook_secret)
                await watch_webhook(
                    client,
                    args.token,
                    who,
                    secret,
                    args.webhook_port,
                    after=args.after,
                    fallback_seconds=args.fallback_seconds,
                    codex_thread=args.codex_thread,
                    exit_on_delivery=args.exit_on_delivery,
                )
                return
            await watch(client, args.token, args.codex_thread, args.after)
            return
        if op == "agents":
            result = await api(client, "agents")
        elif op == "send":
            result = await api(
                client, "send", to=args.to, kind=args.kind, text=args.text, request_id=args.key
            )
        elif op == "reply":
            result = await api(
                client, "send", reply_to=args.id, kind="reply", text=args.text, request_id=args.key
            )
        elif op == "inbox":
            result = await api(
                client, "receive", after=args.after, seconds=args.seconds, reply_to=args.replies
            )
        else:
            result = await api(client, op, id=args.id)
        print(json.dumps(result, indent=2))


def main():
    parser = argparse.ArgumentParser(prog="agent-link")
    parser.add_argument("--port", type=int, default=int(os.getenv("AGENT_LINK_PORT", "18736")))
    parser.add_argument("--token", type=Path, default=os.getenv("AGENT_LINK_TOKEN_FILE"))
    subs = parser.add_subparsers(dest="op", required=True)
    init = subs.add_parser("init")
    init.add_argument("folder", type=Path)
    init.add_argument("peers", nargs="+")
    serve = subs.add_parser("serve")
    serve.add_argument("folder", type=Path)
    serve.add_argument(
        "--wake-config",
        type=Path,
        default=None,
        help="Optional JSON file configuring authenticated webhook wake endpoints",
    )
    bridge = subs.add_parser("bridge", help="Forward this project port through OpenSSH")
    bridge.add_argument("host", help="Trusted OpenSSH hostname or config alias")
    subs.add_parser("agents")
    for name in ["ack", "status", "reply", "send"]:
        p = subs.add_parser(name)
        if name != "send":
            p.add_argument("id")
        else:
            p.add_argument("to", nargs="+")
            p.add_argument("--kind", choices=["message", "review", "vote"], default="message")
        if name in ("send", "reply"):
            p.add_argument("--text", required=True)
            p.add_argument("--key", default=uuid4().hex)
    inbox = subs.add_parser("inbox")
    inbox.add_argument("--seconds", type=int, default=0)
    inbox.add_argument("--replies")
    inbox.add_argument("--after", type=int, default=0)
    listen = subs.add_parser("listen")
    listen.add_argument("--after", type=int, default=0)
    listen.add_argument(
        "--codex-thread", help="Explicitly opt into notice-only Codex queue delivery"
    )
    listen.add_argument(
        "--webhook-port",
        type=int,
        default=None,
        help="Optional loopback port for authenticated webhook wake hints",
    )
    listen.add_argument(
        "--webhook-secret",
        type=Path,
        default=None,
        help="Private file (0600) containing the peer's HMAC webhook secret (>= 32 chars)",
    )
    listen.add_argument(
        "--fallback-seconds",
        type=float,
        default=DEFAULT_RESCUE_FALLBACK_SECONDS,
        help="Rescue timer poll interval in seconds when using --webhook-port (default: 900)",
    )
    listen.add_argument(
        "--exit-on-delivery",
        action="store_true",
        help="With --webhook-port, print one JSON notice on delivery and exit (for background-completion hosts)",
    )
    subs.add_parser("mcp").add_argument("--claude-channel", action="store_true")
    args = parser.parse_args()
    if not 1 <= args.port <= 65535:
        parser.error("Invalid port")
    if args.op == "listen":
        if args.exit_on_delivery and args.webhook_port is None:
            parser.error("--exit-on-delivery requires --webhook-port")
        if args.webhook_port is not None:
            if args.codex_thread and args.exit_on_delivery:
                parser.error("Choose one host delivery mode: --codex-thread or --exit-on-delivery")
            if not 1 <= args.webhook_port <= 65535:
                parser.error("Invalid --webhook-port")
            if args.webhook_secret is None:
                parser.error("--webhook-secret is required with --webhook-port")
            if args.fallback_seconds <= 0:
                parser.error("--fallback-seconds must be positive")
    try:
        if args.op == "bridge":
            from .bridge import forward

            forward(args.host, args.port)
            return
        if args.op in ("init", "serve"):
            os.environ.setdefault("OTEL_INSTRUMENTATION_A2A_SDK_ENABLED", "false")
            from .server import create_app, initialize

            os.umask(0o077)
            if args.op == "init":
                initialize(args.folder, args.peers)
                return
            import uvicorn

            uvicorn.run(
                create_app(args.folder, args.port, wake_config=args.wake_config),
                host="127.0.0.1",
                port=args.port,
                access_log=False,
                proxy_headers=False,
                timeout_graceful_shutdown=3,
            )
            return
        if args.token is None:
            parser.error("Provide --token FILE or AGENT_LINK_TOKEN_FILE")
        asyncio.run(run(args))
    except Timeout:
        parser.exit(1, "Another listener is already active for this token\n")
    except (OSError, ValueError, httpx.HTTPError) as exc:
        parser.exit(1, f"{exc}\n")


if __name__ == "__main__":
    main()
