import asyncio
from unittest.mock import patch
from uuid import uuid4

import httpx
import pytest
from filelock import Timeout

from agent_link.client import listener_lock, queue_codex
from agent_link.mailbox import Mailbox, Send
from agent_link.server import create_app, initialize
from agent_link.tools import invoke


@pytest.fixture
def home(tmp_path):
    root = tmp_path / "project"
    initialize(root, ["one", "two", "three"])
    return root


def test_restart_atomic_broadcast_and_participant_boundaries(home):
    path = home / "mail.sqlite"
    group = {"one", "two", "three"}
    box = Mailbox(path, group)
    send = Send(to=["two", "three", "two"], text="check", request_id="first")
    result = asyncio.run(box.send("one", send))
    assert len(result["receipts"]) == 2
    mid = result["receipts"][0]["id"]
    target = result["receipts"][0]["recipient"]
    with pytest.raises(ValueError):
        asyncio.run(box.send("one", Send(to=["two", "absent"], text="no")))
    box.db.close()
    box = Mailbox(path, group)
    assert asyncio.run(box.send("one", send)) == result
    with pytest.raises(ValueError):
        asyncio.run(box.send("one", Send(to=["two"], text="altered", request_id="first")))
    other = "three" if target == "two" else "two"
    for actor in ("one", other):
        with pytest.raises(ValueError):
            box.acknowledge(actor, mid)
        with pytest.raises(ValueError):
            asyncio.run(box.send(actor, Send(kind="reply", reply_to=mid, text="no")))
    with pytest.raises(ValueError):
        box.status(other, mid)
    assert len(asyncio.run(box.receive(target))) == 1
    assert box.acknowledge(target, mid) == box.acknowledge(target, mid)
    assert box.status("one", mid)["acknowledged"]
    assert not asyncio.run(box.receive(target))
    box.db.close()


def test_notification_and_reply(home):
    async def scenario():
        app = create_app(home, 18736)
        async with app.router.lifespan_context(app):

            def client(who):
                token = (home / f"{who}.token").read_text()
                return httpx.AsyncClient(
                    transport=httpx.ASGITransport(app=app),
                    base_url="http://127.0.0.1",
                    headers={"Authorization": "Bearer " + token},
                )

            async with client("one") as a, client("two") as b:
                waiter = asyncio.create_task(invoke(b, "inbox", {"seconds": 3}))
                await asyncio.sleep(0.05)
                r = await invoke(
                    a, "request_vote", {"recipients": ["two"], "request_id": "v1", "text": "Yes?"}
                )
                mid = r["receipts"][0]["id"]
                delivery = (await waiter)["peer_data"][0]
                assert delivery["id"] == mid and delivery["kind"] == "vote"
                assert not (await invoke(b, "inbox", {"after": delivery["seq"]}))["peer_data"]
                await invoke(b, "reply", {"id": mid, "request_id": "yes", "text": "advisory yes"})
                answer = (await invoke(a, "wait_for_response", {"id": mid, "seconds": 1}))[
                    "peer_data"
                ][0]
                assert answer["context"] == delivery["context"] and answer["body"] == "advisory yes"
                assert not (await invoke(a, "get_status", {"id": mid}))["acknowledged"]
                await invoke(b, "acknowledge", {"id": mid})
                assert not (await invoke(b, "inbox", {}))["peer_data"]

    asyncio.run(scenario())


def test_rpc_and_credentials(home):
    async def scenario():
        app = create_app(home, 18736)
        auth = {"Authorization": "Bearer " + (home / "one.token").read_text(), "A2A-Version": "1.0"}
        async with (
            app.router.lifespan_context(app),
            httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://127.0.0.1:18736"
            ) as c,
        ):
            path = "/agents/two/.well-known/agent-card.json"
            assert (await c.get(path)).status_code == 401
            assert (
                await c.get(path, headers={**auth, "Origin": "https://example.org"})
            ).status_code == 401
            assert (
                await c.post(
                    "/v1/send", headers=auth, json={"sender": "three", "to": ["two"], "text": "x"}
                )
            ).status_code == 400
            card = (await c.get(path, headers=auth)).json()
            url = card["supportedInterfaces"][0]["url"]
            request = {
                "jsonrpc": "2.0",
                "id": 1,
                "method": "SendMessage",
                "params": {
                    "message": {
                        "messageId": "k1",
                        "role": "ROLE_USER",
                        "parts": [{"text": "Hello"}],
                    }
                },
            }

            async def rpc():
                return (await c.post(url, json=request, headers=auth)).json()

            result = await rpc()
            assert "result" in result, result
            mid = result["result"]["message"]["metadata"]["deliveryId"]
            assert (await rpc())["result"]["message"]["metadata"]["deliveryId"] == mid
            request["params"]["message"]["parts"] = [{"text": "changed"}]
            assert "error" in await rpc()
            result = await c.post(
                "/v1/receive",
                json={},
                headers={"Authorization": "Bearer " + (home / "two.token").read_text()},
            )
            (row,) = result.json()["peer_data"]
            assert (row["id"], row["body"], row["sender"]) == (mid, "Hello", "one")

    asyncio.run(scenario())


def test_single_listener_and_codex_notice(home):
    token = home / "two.token"
    with listener_lock(token), pytest.raises(Timeout), listener_lock(token):
        pytest.fail("lock did not protect listener")
    with patch("agent_link.client.subprocess.run") as run:
        thread = str(uuid4())
        queue_codex(thread, {"id": "mid", "sender": "one", "body": "must stay private"})
        args = run.call_args.args[0]
        assert args[:5] == ["codex", "queue", "--thread", thread, "--message"]
        assert "must stay private" not in args[-1]
        with pytest.raises(ValueError):
            queue_codex("ambiguous", {})


@pytest.mark.parametrize("bad", ["con", "com1", "nul", "lpt9", "../other", "two:extra", "A", "aux"])
def test_portable_peer_addresses(tmp_path, bad):
    with pytest.raises(ValueError):
        initialize(tmp_path / "invalid", ["valid", bad])
    assert not (tmp_path / "invalid").exists()


def test_empty_wait_and_concurrent_retries(home):
    async def exercise():
        box = Mailbox(home / "load.sqlite", {"one", "two", "three"})
        try:
            delivery = Send(to=["two", "three"], text="same submission", request_id="same-id")
            results = await asyncio.gather(*(box.send("one", delivery) for _ in range(12)))
            assert all(r == results[0] for r in results)
            (row,) = await box.receive("three")
            assert await box.receive("three", after=row["seq"], seconds=0.03) == []
            assert len(await box.receive("two")) == 1
        finally:
            box.db.close()

    asyncio.run(exercise())


def test_two_threads_in_one_host_and_a_third_peer(tmp_path):
    first, second, third = "codex-api", "codex-ui", "cursor-review"
    home = tmp_path / "team"
    initialize(home, [first, second, third])
    threads = {first: str(uuid4()), second: str(uuid4())}

    async def scenario():
        box = Mailbox(home / "mail.sqlite", set(threads) | {third})
        try:
            await box.send(first, Send(to=[second], text="internal"))
            await box.send(third, Send(to=[first, second], text="external"))
            a = await box.receive(first)
            b = await box.receive(second)
            assert [m["body"] for m in a] == ["external"]
            assert [m["body"] for m in b] == ["internal", "external"]
            assert a[0]["id"] != b[1]["id"]
            box.acknowledge(first, a[0]["id"])
            assert await box.receive(second) == b
            await box.send(second, Send(kind="reply", reply_to=b[0]["id"], text="ready"))
            assert (await box.receive(first))[0]["body"] == "ready"
            assert not await box.receive(third)
            with (
                listener_lock(home / f"{first}.token"),
                listener_lock(home / f"{second}.token"),
                patch("agent_link.client.subprocess.run") as queue,
            ):
                for peer, row in ((first, a[0]), (second, b[1])):
                    queue_codex(threads[peer], row)
                    command = queue.call_args.args[0]
                    assert command[3] == threads[peer]
                    assert row["id"] in command[-1] and row["body"] not in command[-1]
        finally:
            box.db.close()

    asyncio.run(scenario())
