"""Local wheel on a clean runner. Never contact an actual model or desktop."""

import json
import socket
import subprocess
import sys
import threading
import time
import urllib.request
from contextlib import contextmanager

import pytest

CLI = [sys.executable, "-m", "agent_link"]


@contextmanager
def child(args):
    with subprocess.Popen(args, stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True) as p:
        deadline = threading.Timer(45, p.kill)
        deadline.start()
        try:
            yield p
        finally:
            deadline.cancel()
            p.terminate()
            try:
                p.wait(timeout=5)
            except subprocess.TimeoutExpired:
                p.kill()


@pytest.fixture
def runtime(tmp_path):
    folder = tmp_path / "demo folder"
    subprocess.run([*CLI, "init", str(folder), "one", "two"], check=True)
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    base = [*CLI, "--port", str(port)]
    auth = "Bearer " + (folder / "one.token").read_text()
    url = f"http://127.0.0.1:{port}/v1/agents"
    with child([*base, "serve", str(folder)]) as proc:
        for _ in range(120):
            if proc.poll() is not None:
                pytest.fail("Service exited")
            try:
                with urllib.request.urlopen(
                    urllib.request.Request(url, data=b"{}", headers={"Authorization": auth}),
                    timeout=1,
                ) as r:
                    assert r.status == 200
                    break
            except OSError:
                time.sleep(0.1)
        else:
            pytest.fail("No local service")
        yield lambda name: [*base, "--token", str(folder / f"{name}.token")]


def call(args):
    return json.loads(subprocess.check_output(args, text=True, timeout=15))


def test_background_completion(runtime):
    with child([*runtime("two"), "listen"]) as waiter:
        receipt = call([*runtime("one"), "send", "two", "--text", "private body"])["receipts"][0]
        notice, _ = waiter.communicate(timeout=15)
        assert receipt["id"] in notice and "private body" not in notice
        assert call([*runtime("two"), "inbox"])["peer_data"][0]["body"] == "private body"


def test_mcp_channel(runtime):
    with child([*runtime("two"), "mcp", "--claude-channel"]) as mcp:

        def send(method, params, id=None):
            item = {"jsonrpc": "2.0", "method": method, "params": params}
            if id is not None:
                item["id"] = id
            mcp.stdin.write(json.dumps(item) + "\n")
            mcp.stdin.flush()

        def read():
            return json.loads(mcp.stdout.readline())

        send(
            "initialize",
            {
                "protocolVersion": "2025-06-18",
                "capabilities": {},
                "clientInfo": {"name": "check", "version": "1"},
            },
            1,
        )
        assert "claude/channel" in read()["result"]["capabilities"]["experimental"]
        send("notifications/initialized", {})
        send("tools/list", {}, 2)
        assert len(read()["result"]["tools"]) == 10
        receipt = call([*runtime("one"), "send", "two", "--text", "private body"])["receipts"][0]
        notification = read()
        assert notification["method"] == "notifications/claude/channel"
        assert notification["params"]["meta"]["delivery_id"] == receipt["id"]
        assert "private body" not in str(notification)
        send("tools/call", {"name": "inbox", "arguments": {}}, 3)
        assert "private body" in read()["result"]["content"][0]["text"]


def test_cross_client_handoff(runtime):
    sender = runtime("one")
    receiver = runtime("two")
    command = [
        *sender,
        "send",
        "two",
        "--kind",
        "review",
        "--text",
        "Review résumé — 第三稿",
        "--key",
        "repeatable",
    ]
    first = call(command)
    assert call(command) == first
    mid = first["receipts"][0]["id"]
    assert call([*receiver, "inbox"])["peer_data"][0]["body"] == "Review résumé — 第三稿"
    call([*receiver, "reply", mid, "--text", "Done", "--key", "reply-key"])
    call([*receiver, "ack", mid])
    assert call([*sender, "status", mid])["acknowledged"]
    assert call([*sender, "inbox", "--replies", mid])["peer_data"][0]["body"] == "Done"
    assert call([*receiver, "inbox"])["peer_data"] == []
