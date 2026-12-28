"""Read just the newest turn's lifecycle via the Codex app-server protocol."""

import asyncio
import json
import sys
from contextlib import asynccontextmanager


async def _request(process, number, method, **params):
    request = {"id": number, "method": method, "params": params}
    process.stdin.write(json.dumps(request).encode() + b"\n")
    await process.stdin.drain()
    while line := await process.stdout.readline():
        frame = json.loads(line)
        if isinstance(frame, dict) and frame.get("id") == number and "method" not in frame:
            return frame["result"]
    raise EOFError


def lifecycle(turn):
    # A separate server can reconstruct an open turn as interrupted, with no end time.
    status = turn["status"]
    if status == "inProgress":
        return "busy", turn["id"]
    if status == "interrupted" and turn.get("completedAt") is None:
        return "unfinished", turn["id"]
    if status in ("completed", "failed", "interrupted"):
        return "idle", turn["id"]
    return "unknown", None


@asynccontextmanager
async def observe(thread):
    """Reuse one read-only stdio connection during a wait. Never resume the target."""
    process = None
    number = 0

    async def read():
        nonlocal process, number
        try:
            async with asyncio.timeout(10):
                if process is None:
                    process = await asyncio.create_subprocess_exec(
                        "codex",
                        "app-server",
                        "--listen",
                        "stdio://",
                        stdin=asyncio.subprocess.PIPE,
                        stdout=asyncio.subprocess.PIPE,
                        stderr=asyncio.subprocess.DEVNULL,
                    )
                    await _request(
                        process,
                        1,
                        "initialize",
                        clientInfo={
                            "name": "agent-link",
                            "title": "Agent Link",
                            "version": "0.1.0",
                        },
                    )
                    process.stdin.write(b'{"method":"initialized"}\n')
                    number = 1
                number += 1
                result = await _request(
                    process,
                    number,
                    "thread/turns/list",
                    threadId=thread,
                    limit=1,
                    sortDirection="desc",
                    itemsView="notLoaded",
                )
                return lifecycle(result["data"][0])
        except (OSError, EOFError, KeyError, TypeError, ValueError, IndexError):
            print("Agent Link cannot confirm Codex turn state. Deferring notice.", file=sys.stderr)
            return "unknown", None

    try:
        yield read
    finally:
        if process is not None:
            process.stdin.close()
            if process.returncode is None:
                try:
                    process.terminate()
                    await asyncio.wait_for(process.wait(), 2)
                except TimeoutError:
                    process.kill()
                    await process.wait()
                except ProcessLookupError:
                    pass
