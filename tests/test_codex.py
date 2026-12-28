import asyncio
import json
from contextlib import asynccontextmanager
from unittest.mock import AsyncMock, Mock
from uuid import uuid4

import pytest

from agent_link import client, codex

THREAD = str(uuid4())


@pytest.fixture
def inbox(monkeypatch):
    rows = [{"seq": i + 1, "kind": "reply" if i % 2 else "message"} for i in range(8)]
    clock = [0]
    queue = Mock()
    state = AsyncMock(return_value=("idle", "a"))

    @asynccontextmanager
    async def observe(thread):
        assert thread == THREAD
        yield state

    async def pending(_, after, seconds=0):
        return [row for row in rows if row["seq"] > after][:50]

    async def wait(seconds):
        clock[0] += seconds
        assert clock[0] < 2000

    monkeypatch.setattr(client, "_pending", pending)
    monkeypatch.setattr(client, "observe", observe)
    monkeypatch.setattr(client, "monotonic", lambda: clock[0])
    monkeypatch.setattr(client.asyncio, "sleep", wait)
    monkeypatch.setattr(client, "queue_codex", queue)
    return rows, state, queue


def wake(after=0, previous=None):
    return asyncio.run(client._wake(None, THREAD, after, previous))


def test_busy_acknowledged_before_idle(inbox):
    rows, state, queue = inbox

    async def busy():
        rows.clear()
        return "busy", "a"

    state.side_effect = busy
    assert wake() == (0, None)
    queue.assert_not_called()


def test_batch_covers_pages_and_later_deliveries_rearm(inbox):
    rows, state, queue = inbox
    rows.extend({"seq": i} for i in range(9, 107))
    state.side_effect = [("busy", "a"), ("unfinished", "a"), ("idle", "a")]
    end, previous = wake()
    assert end == len(rows) == 106
    queue.assert_called_once_with(THREAD)
    rows[:] = [{"seq": 107, "kind": "reply"}]
    state.side_effect = [("idle", "a"), ("busy", "b"), ("idle", "b")]
    assert wake(end, previous)[0] == 107
    assert queue.call_count == 2


def test_final_check_drops_drained_batch_without_skipping_new_work(inbox, monkeypatch):
    rows, _, queue = inbox
    pending = AsyncMock(side_effect=[rows, rows, [{"seq": 9}]])
    monkeypatch.setattr(client, "_pending", pending)
    assert wake() == (0, None)
    queue.assert_not_called()


def test_ack_during_status_check(inbox):
    rows, state, queue = inbox

    async def drain():
        rows.clear()
        return "idle", "a"

    state.side_effect = drain
    assert wake() == (0, None)
    queue.assert_not_called()


def test_unfinished_fallback_once_then_rearm_after_turn_change(inbox):
    rows, state, queue = inbox
    state.return_value = ("unfinished", "a")
    end, previous = wake()
    assert previous[1] >= 300
    queue.assert_called_once_with(THREAD)
    rows[:] = [{"seq": 9}]
    state.side_effect = [("unfinished", "a")] * 25 + [("idle", "b")]
    new_end, new_previous = wake(end, previous)
    assert new_end == 9 and new_previous[0] == "b"
    assert queue.call_count == 2


def test_unavailable_status_and_queue_error_preserve_pending(inbox):
    rows, state, queue = inbox
    state.return_value = ("unknown", None)
    queue.side_effect = OSError
    with pytest.raises(OSError):
        wake()
    queue.side_effect = None
    assert wake() == (len(rows), (None, 66))
    assert queue.call_count == 2


@pytest.mark.parametrize(
    ("status", "completed", "expected"),
    [
        ("inProgress", None, "busy"),
        ("interrupted", None, "unfinished"),
        ("interrupted", 30, "idle"),
        ("completed", 30, "idle"),
        ("failed", 30, "idle"),
    ],
)
def test_turn_metadata(status, completed, expected):
    turn = {"id": "a", "status": status, "completedAt": completed}
    assert codex.lifecycle(turn) == (expected, "a")


def test_one_observer_omits_items_and_never_resumes_or_deletes(monkeypatch):
    process = Mock(returncode=None)
    process.stdin.drain = AsyncMock()
    process.stdout.readline = AsyncMock(
        side_effect=[
            b'{"id":1,"result":{}}\n',
            b'{"method":"thread/status/changed"}\n',
            b'{"id":2,"result":{"data":[{"id":"a","status":"inProgress"}]}}\n',
            b'{"id":3,"error":{"code":-1}}\n',
        ]
    )
    process.wait = AsyncMock()
    spawn = AsyncMock(return_value=process)
    monkeypatch.setattr(codex.asyncio, "create_subprocess_exec", spawn)

    async def exercise():
        async with codex.observe(THREAD) as read:
            assert await read() == ("busy", "a")
            assert await read() == ("unknown", None)

    asyncio.run(exercise())
    spawn.assert_called_once()
    process.terminate.assert_called_once()
    requests = [json.loads(c.args[0]) for c in process.stdin.write.call_args_list]
    assert [r["method"] for r in requests] == ["initialize", "initialized"] + [
        "thread/turns/list"
    ] * 2
    for request in requests[2:]:
        assert request["params"] == {
            "threadId": THREAD,
            "itemsView": "notLoaded",
            "limit": 1,
            "sortDirection": "desc",
        }


def test_listener_handles_busy_burst_then_wakes_for_new_reply(monkeypatch, tmp_path):
    from agent_link.mailbox import Mailbox, Send

    box = Mailbox(tmp_path / "mail.sqlite", {"a", "b"})
    queue = Mock()
    arrivals = 0

    class Finished(Exception):
        pass

    async def api(_, op, after, seconds):
        nonlocal arrivals
        assert op == "receive"
        if seconds:
            arrivals += 1
            if arrivals == 2:
                outgoing = await box.send("b", Send(to=["a"], text="question"))
                mid = outgoing["receipts"][0]["id"]
                await box.send("a", Send(kind="reply", reply_to=mid, text="answer"))
            elif arrivals > 2:
                assert after == 10
                raise Finished
        return {"peer_data": await box.receive("b", after)}

    async def status():
        if arrivals == 1:
            for row in await box.receive("b"):
                box.acknowledge("b", row["id"])
            return "busy", "a"
        return "idle", "b"

    @asynccontextmanager
    async def observe(thread):
        yield status

    async def scenario():
        for i in range(8):
            await box.send("a", Send(to=["b"], text=f"update {i}"))
        with pytest.raises(Finished):
            await client.watch(None, tmp_path / "b.token", THREAD)
        assert [m["kind"] for m in await box.receive("b")] == ["reply"]
        queue.assert_called_once_with(THREAD)

    monkeypatch.setattr(client, "api", api)
    monkeypatch.setattr(client, "observe", observe)
    monkeypatch.setattr(client.asyncio, "sleep", AsyncMock())
    monkeypatch.setattr(client, "queue_codex", queue)
    try:
        asyncio.run(scenario())
    finally:
        box.db.close()
