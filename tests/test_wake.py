"""Unit and integration tests for the optional authenticated webhook wake adapter."""

import asyncio
import json
import os
import socket
import subprocess
import sys
import time
from contextlib import asynccontextmanager
from unittest.mock import patch
from uuid import uuid4

import httpx
import pytest
from filelock import Timeout
from pydantic import ValidationError

from agent_link.client import listener_lock
from agent_link.mailbox import Mailbox, Send
from agent_link.server import create_app, initialize
from agent_link.wake import (
    DEFAULT_RESCUE_FALLBACK_SECONDS,
    BoundedDedupeCache,
    PeerWebhookConfig,
    WakeConfig,
    WakeDiagnostics,
    WakeReceiver,
    WakeSignal,
    WebhookWakeAdapter,
    create_wake_receiver_app,
    generate_wake_secret,
    load_wake_config,
    sign_wake_request,
    verify_wake_request,
    watch_webhook,
)


def _free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def test_opaque_wake_signal_schema():
    sig = WakeSignal(wake_id="wake-1", recipient="peer-a", event_type="delivery", cursor=7)
    assert sig.model_dump() == {
        "wake_id": "wake-1",
        "recipient": "peer-a",
        "event_type": "delivery",
        "cursor": 7,
    }
    for bad in [
        {"wake_id": "w1", "recipient": "peer-a", "event_type": "delivery", "cursor": 1, "body": "x"},
        {"wake_id": "w1", "recipient": "peer-a", "event_type": "delivery", "cursor": 1, "context": "topic"},
        {"wake_id": "w1", "recipient": "peer-a", "event_type": "ack", "cursor": 1},
        {"wake_id": "w1", "recipient": "INVALID", "event_type": "delivery", "cursor": 1},
        {"wake_id": "w1", "recipient": "peer-a", "event_type": "delivery", "cursor": -1},
        {"wake_id": "", "recipient": "peer-a", "event_type": "delivery", "cursor": 0},
    ]:
        with pytest.raises(ValidationError):
            WakeSignal.model_validate(bad)


def test_hmac_auth_replay_and_scoped_peer_identity():
    secret = generate_wake_secret()
    nonce_cache = BoundedDedupeCache(max_entries=64, ttl_seconds=60.0)
    payload = WakeSignal(wake_id="w-ok", recipient="peer-a", cursor=1).model_dump_json().encode()

    headers = sign_wake_request(secret, "peer-a", payload, timestamp=1000, nonce="nonce-12345678")
    sig, status, _ = verify_wake_request(
        secret, "peer-a", headers, payload, nonce_cache, now_epoch=lambda: 1005.0
    )
    assert status == 202 and sig is not None and sig.wake_id == "w-ok"

    # Replayed nonce (401)
    sig2, status2, _ = verify_wake_request(
        secret, "peer-a", headers, payload, nonce_cache, now_epoch=lambda: 1006.0
    )
    assert status2 == 401 and sig2 is None

    # Missing auth headers (401)
    _, status_missing, _ = verify_wake_request(secret, "peer-a", {}, payload, nonce_cache)
    assert status_missing == 401

    # Invalid signature (401)
    bad_sig_headers = sign_wake_request(
        "wrong-" + secret, "peer-a", payload, timestamp=1000, nonce="nonce-bad-sig-1"
    )
    _, status_bad_sig, _ = verify_wake_request(
        secret, "peer-a", bad_sig_headers, payload, nonce_cache, now_epoch=lambda: 1005.0
    )
    assert status_bad_sig == 401

    # Stale timestamp (401)
    stale_headers = sign_wake_request(
        secret, "peer-a", payload, timestamp=500, nonce="nonce-stale-1234"
    )
    _, status_stale, _ = verify_wake_request(
        secret, "peer-a", stale_headers, payload, nonce_cache, now_epoch=lambda: 1005.0
    )
    assert status_stale == 401

    # Wrong peer in header (403)
    wrong_peer_headers = sign_wake_request(
        secret, "peer-b", payload, timestamp=1000, nonce="nonce-wrong-peer"
    )
    _, status_wrong_peer, _ = verify_wake_request(
        secret, "peer-a", wrong_peer_headers, payload, nonce_cache, now_epoch=lambda: 1005.0
    )
    assert status_wrong_peer == 403

    # Payload recipient mismatch (403)
    other_payload = (
        WakeSignal(wake_id="w-x", recipient="peer-b", cursor=2).model_dump_json().encode()
    )
    mismatch_headers = sign_wake_request(
        secret, "peer-a", other_payload, timestamp=1000, nonce="nonce-mismatch-1"
    )
    _, status_mismatch, _ = verify_wake_request(
        secret, "peer-a", mismatch_headers, other_payload, nonce_cache, now_epoch=lambda: 1005.0
    )
    assert status_mismatch == 403

    # Non-opaque / ACK payload (400)
    ack_body = json.dumps(
        {"wake_id": "w-ack", "recipient": "peer-a", "event_type": "ack", "cursor": 3}
    ).encode()
    ack_headers = sign_wake_request(
        secret, "peer-a", ack_body, timestamp=1000, nonce="nonce-ack-body-1"
    )
    _, status_ack, _ = verify_wake_request(
        secret, "peer-a", ack_headers, ack_body, nonce_cache, now_epoch=lambda: 1005.0
    )
    assert status_ack == 400

    # Oversized payload (413)
    big_body = b"{" + b"a" * 5000 + b"}"
    big_headers = sign_wake_request(
        secret, "peer-a", big_body, timestamp=1000, nonce="nonce-big-body-1"
    )
    _, status_big, _ = verify_wake_request(
        secret, "peer-a", big_headers, big_body, nonce_cache, now_epoch=lambda: 1005.0
    )
    assert status_big == 413


def test_bounded_streaming_body_read_rejects_oversized():
    async def scenario():
        secret = generate_wake_secret()
        receiver = WakeReceiver("peer-a", secret, lambda _s: None)
        app = create_wake_receiver_app(receiver)

        # 1. Oversized Content-Length header rejected immediately with 413
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://127.0.0.1"
        ) as c:
            resp = await c.post("/v1/wake", content=b"x" * 5000)
            assert resp.status_code == 413

            # 2. Chunked streaming body exceeding 4096 bytes rejected mid-stream with 413
            chunks_yielded = [0]

            async def oversized_stream():
                for _ in range(10):
                    chunks_yielded[0] += 1
                    yield b"a" * 1024

            resp_stream = await c.post("/v1/wake", content=oversized_stream())
            assert resp_stream.status_code == 413
            assert chunks_yielded[0] <= 5

    asyncio.run(scenario())


def test_bounded_dedupe_cache_eviction_and_ttl():
    now = [0.0]
    cache = BoundedDedupeCache(max_entries=3, ttl_seconds=10.0, clock=lambda: now[0])
    assert not cache.seen_or_add("k1")
    assert cache.seen_or_add("k1")
    assert not cache.seen_or_add("k2")
    assert not cache.seen_or_add("k3")
    assert cache.size == 3
    assert not cache.seen_or_add("k4")
    assert cache.size == 3
    assert not cache.contains("k1")
    assert cache.contains("k4")
    now[0] = 11.0
    assert cache.size == 0
    assert not cache.seen_or_add("k4")


def test_burst_coalescing_dedupe_and_loop_suppression(tmp_path):
    async def scenario():
        secret = generate_wake_secret()
        received: list[WakeSignal] = []
        raw_requests: list[tuple[dict[str, str], bytes]] = []

        async def on_wake(sig: WakeSignal):
            received.append(sig)

        receiver = WakeReceiver("two", secret, on_wake)
        app = create_wake_receiver_app(receiver)

        async def capture_transport(request: httpx.Request) -> httpx.Response:
            raw_requests.append((dict(request.headers), request.content))
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://127.0.0.1"
            ) as inner:
                return await inner.post(
                    request.url.path, content=request.content, headers=dict(request.headers)
                )

        cfg = WakeConfig(
            peers={
                "two": PeerWebhookConfig(url="http://127.0.0.1:9999/v1/wake", coalesce_seconds=0.06)
            }
        )
        client = httpx.AsyncClient(transport=httpx.MockTransport(capture_transport))
        adapter = WebhookWakeAdapter(cfg, {"two": secret}, client=client)
        box = Mailbox(tmp_path / "mail.sqlite", {"one", "two"}, wake_adapter=adapter)
        try:
            receipts = []
            for idx in range(5):
                res = await box.send(
                    "one",
                    Send(
                        to=["two"],
                        text=f"CONFIDENTIAL-SYNTHETIC-BODY-{idx}",
                        context=f"secret-topic-{idx}",
                        request_id=f"burst-{idx}",
                    ),
                )
                receipts.append(res["receipts"][0])
            await adapter.flush()

            assert len(received) == 1
            assert received[0].cursor == 5
            assert adapter.diagnostics.counters["sent"] == 1
            assert adapter.diagnostics.counters["coalesced"] == 4

            assert len(raw_requests) == 1
            hdrs, body = raw_requests[0]
            body_text = body.decode("utf-8")
            assert "CONFIDENTIAL-SYNTHETIC-BODY" not in body_text
            assert "secret-topic" not in body_text
            assert set(json.loads(body_text).keys()) == {
                "wake_id",
                "recipient",
                "event_type",
                "cursor",
            }
            assert "CONFIDENTIAL-SYNTHETIC-BODY" not in str(hdrs)

            # Idempotent retry triggers 0 wakes
            await box.send(
                "one",
                Send(
                    to=["two"],
                    text="CONFIDENTIAL-SYNTHETIC-BODY-0",
                    context="secret-topic-0",
                    request_id="burst-0",
                ),
            )
            await adapter.flush()
            assert len(received) == 1

            # Duplicate wake_id suppressed on sender and receiver
            dup_res = adapter.notify_delivery(
                sender="one",
                recipient="two",
                seq=5,
                delivery_id=receipts[0]["id"],
                wake_id=received[0].wake_id,
            )
            assert dup_res.outcome == "duplicate"
            assert adapter.diagnostics.counters["duplicate"] == 1

            dup_headers = sign_wake_request(secret, "two", body)
            st, resp_data = await receiver.handle_request(dup_headers, body)
            assert st == 200 and resp_data["status"] == "duplicate"
            assert len(received) == 1

            # Self-event suppressed
            self_res = adapter.notify_delivery(
                sender="two", recipient="two", seq=99, delivery_id="self-1"
            )
            assert self_res.outcome == "suppressed_self"
            assert adapter.diagnostics.counters["suppressed_self"] == 1

            # ACK-only event suppressed
            ack_res = adapter.notify_delivery(
                sender="one", recipient="two", seq=100, delivery_id="ack-1", event_type="ack"
            )
            assert ack_res.outcome == "suppressed_ack"
            assert adapter.diagnostics.counters["suppressed_ack"] == 1

            for r in receipts:
                box.acknowledge("two", r["id"])
            await adapter.flush()
            assert len(received) == 1
        finally:
            await adapter.close()
            await client.aclose()
            box.db.close()

    asyncio.run(scenario())


def test_busy_host_deferral_and_peer_scoped_diagnostics(tmp_path):
    async def scenario():
        home = tmp_path / "proj"
        initialize(home, ["one", "two", "three"])
        secret = generate_wake_secret()
        busy = [True]
        wakes: list[WakeSignal] = []

        async def on_wake(sig: WakeSignal):
            wakes.append(sig)

        receiver = WakeReceiver("two", secret, on_wake, is_busy=lambda: busy[0])
        recv_app = create_wake_receiver_app(receiver)

        async def forward(request: httpx.Request) -> httpx.Response:
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=recv_app), base_url="http://127.0.0.1"
            ) as inner:
                return await inner.post(
                    request.url.path, content=request.content, headers=dict(request.headers)
                )

        cfg = WakeConfig(
            peers={
                "two": PeerWebhookConfig(url="http://127.0.0.1:9999/v1/wake", coalesce_seconds=0.0)
            }
        )
        wake_http = httpx.AsyncClient(transport=httpx.MockTransport(forward))
        adapter = WebhookWakeAdapter(cfg, {"two": secret}, client=wake_http)
        app = create_app(home, 18736, wake_adapter=adapter)

        async with app.router.lifespan_context(app):
            def make_client(who: str):
                tok = (home / f"{who}.token").read_text().strip()
                return httpx.AsyncClient(
                    transport=httpx.ASGITransport(app=app),
                    base_url="http://127.0.0.1",
                    headers={"Authorization": f"Bearer {tok}"},
                )

            async with (
                make_client("one") as c1,
                make_client("two") as c2,
                make_client("three") as c3,
            ):
                r1 = (
                    await c1.post("/v1/send", json={"to": ["two"], "text": "m1", "request_id": "d1"})
                ).json()
                await c1.post("/v1/send", json={"to": ["two"], "text": "m2", "request_id": "d2"})
                await adapter.flush()
                assert wakes == []
                assert receiver.has_deferred
                assert receiver.diagnostics.counters["receiver_busy_deferred"] == 2

                busy[0] = False
                assert await receiver.drain_deferred() is True
                assert len(wakes) == 1 and wakes[0].cursor == 2
                assert await receiver.drain_deferred() is False

                mid = r1["receipts"][0]["id"]
                rows = (await c2.post("/v1/receive", json={})).json()["peer_data"]
                assert len(rows) == 2
                await c2.post("/v1/ack", json={"id": mid})
                st = (await c1.post("/v1/status", json={"id": mid})).json()
                assert st["created"] and st["first_read"] and st["acknowledged"]

                # Diagnostics counters AND deliveries are strictly peer-scoped
                diag_two = (await c2.post("/v1/diagnostics", json={})).json()
                diag_three = (await c3.post("/v1/diagnostics", json={})).json()
                assert len(diag_two["deliveries"]) == 2
                assert diag_two["counters"]["sent"] == 2
                assert diag_three["deliveries"] == []
                assert all(v == 0 for v in diag_three["counters"].values())
                d_rec = next(d for d in diag_two["deliveries"] if d["delivery_id"] == mid)
                assert d_rec["stored_at"]
                assert d_rec["wake_sent_at"]
                assert d_rec["first_read_at"]
                assert d_rec["acknowledged_at"]
                assert "body" not in d_rec
        await wake_http.aclose()

    asyncio.run(scenario())


def test_callback_failure_preserves_cursor_and_retries(tmp_path):
    async def scenario():
        home = tmp_path / "retry"
        initialize(home, ["one", "two"])
        secret = generate_wake_secret()
        recv_port = _free_port()
        cfg = WakeConfig(
            peers={
                "two": PeerWebhookConfig(
                    url=f"http://127.0.0.1:{recv_port}/v1/wake", coalesce_seconds=0.0
                )
            }
        )
        adapter = WebhookWakeAdapter(cfg, {"two": secret})
        app = create_app(home, 18736, wake_adapter=adapter)
        diag = WakeDiagnostics()
        attempts = [0]
        delivered: list[dict] = []
        done_evt = asyncio.Event()
        stop = asyncio.Event()

        async def flaky_callback(rows):
            attempts[0] += 1
            if attempts[0] <= 2:
                raise RuntimeError("transient host queue failure")
            delivered.extend(rows)
            done_evt.set()

        async with app.router.lifespan_context(app):
            def mk(who: str):
                tok = (home / f"{who}.token").read_text().strip()
                return httpx.AsyncClient(
                    transport=httpx.ASGITransport(app=app),
                    base_url="http://127.0.0.1",
                    headers={"Authorization": f"Bearer {tok}"},
                )

            async with mk("one") as c1, mk("two") as c2:
                task = asyncio.create_task(
                    watch_webhook(
                        c2,
                        home / "two.token",
                        "two",
                        secret,
                        recv_port,
                        fallback_seconds=900.0,
                        retry_seconds=0.05,
                        on_deliveries=flaky_callback,
                        stop_event=stop,
                        diagnostics=diag,
                    )
                )
                try:
                    await asyncio.sleep(0.1)
                    await c1.post(
                        "/v1/send", json={"to": ["two"], "text": "must not strand", "request_id": "r1"}
                    )
                    await asyncio.wait_for(done_evt.wait(), timeout=2.0)
                    assert attempts[0] == 3
                    assert diag.counters["callback_failures"] == 2
                    assert len(delivered) == 1
                    assert delivered[0]["body"] == "must not strand"
                finally:
                    stop.set()
                    await task

    asyncio.run(scenario())


def test_startup_unacked_recovery_and_multipage_pagination(tmp_path):
    async def scenario():
        home = tmp_path / "paginate"
        initialize(home, ["one", "two"])
        secret = generate_wake_secret()
        recv_port = _free_port()
        app = create_app(home, 18736)
        delivered: list[dict] = []
        done_evt = asyncio.Event()
        stop = asyncio.Event()

        async def on_deliveries(rows):
            delivered.extend(rows)
            if len(delivered) >= 65:
                done_evt.set()

        async with app.router.lifespan_context(app):
            def mk(who: str):
                tok = (home / f"{who}.token").read_text().strip()
                return httpx.AsyncClient(
                    transport=httpx.ASGITransport(app=app),
                    base_url="http://127.0.0.1",
                    headers={"Authorization": f"Bearer {tok}"},
                )

            async with mk("one") as c1, mk("two") as c2:
                # Pre-populate 65 unacknowledged messages BEFORE listener starts
                for idx in range(65):
                    await c1.post(
                        "/v1/send",
                        json={"to": ["two"], "text": f"backlog-{idx}", "request_id": f"pg-{idx}"},
                    )
                task = asyncio.create_task(
                    watch_webhook(
                        c2,
                        home / "two.token",
                        "two",
                        secret,
                        recv_port,
                        fallback_seconds=900.0,
                        on_deliveries=on_deliveries,
                        stop_event=stop,
                    )
                )
                try:
                    await asyncio.wait_for(done_evt.wait(), timeout=2.0)
                    assert len(delivered) == 65
                    assert [r["body"] for r in delivered[:2]] == ["backlog-0", "backlog-1"]
                    assert delivered[-1]["body"] == "backlog-64"
                finally:
                    stop.set()
                    await task

    asyncio.run(scenario())


def test_active_to_idle_dispatch_without_waiting_for_rescue_timer(tmp_path):
    async def scenario():
        home = tmp_path / "active_idle"
        initialize(home, ["one", "two"])
        secret = generate_wake_secret()
        recv_port = _free_port()
        cfg = WakeConfig(
            peers={
                "two": PeerWebhookConfig(
                    url=f"http://127.0.0.1:{recv_port}/v1/wake", coalesce_seconds=0.0
                )
            }
        )
        adapter = WebhookWakeAdapter(cfg, {"two": secret})
        app = create_app(home, 18736, wake_adapter=adapter)
        busy = [True]
        delivered: list[dict] = []
        done_evt = asyncio.Event()
        stop = asyncio.Event()

        async def on_deliveries(rows):
            delivered.extend(rows)
            done_evt.set()

        async with app.router.lifespan_context(app):
            def mk(who: str):
                tok = (home / f"{who}.token").read_text().strip()
                return httpx.AsyncClient(
                    transport=httpx.ASGITransport(app=app),
                    base_url="http://127.0.0.1",
                    headers={"Authorization": f"Bearer {tok}"},
                )

            async with mk("one") as c1, mk("two") as c2:
                task = asyncio.create_task(
                    watch_webhook(
                        c2,
                        home / "two.token",
                        "two",
                        secret,
                        recv_port,
                        fallback_seconds=900.0,
                        busy_poll_seconds=0.05,
                        on_deliveries=on_deliveries,
                        is_busy=lambda: busy[0],
                        stop_event=stop,
                    )
                )
                try:
                    await asyncio.sleep(0.1)
                    await c1.post(
                        "/v1/send", json={"to": ["two"], "text": "while-busy", "request_id": "ai1"}
                    )
                    await adapter.flush()
                    await asyncio.sleep(0.15)
                    # Must NOT dispatch while busy
                    assert delivered == []

                    # Transition to idle -> dispatches promptly without waiting 900s
                    t_idle = time.monotonic()
                    busy[0] = False
                    await asyncio.wait_for(done_evt.wait(), timeout=1.0)
                    elapsed_ms = (time.monotonic() - t_idle) * 1000.0
                    assert elapsed_ms < 500.0
                    assert len(delivered) == 1 and delivered[0]["body"] == "while-busy"
                finally:
                    stop.set()
                    await task

    asyncio.run(scenario())


def test_native_codex_webhook_bridge_busy_retry_and_queue(tmp_path):
    async def scenario():
        home = tmp_path / "codex_bridge"
        initialize(home, ["one", "two"])
        secret = generate_wake_secret()
        recv_port = _free_port()
        thread_id = str(uuid4())
        cfg = WakeConfig(
            peers={
                "two": PeerWebhookConfig(
                    url=f"http://127.0.0.1:{recv_port}/v1/wake", coalesce_seconds=0.0
                )
            }
        )
        adapter = WebhookWakeAdapter(cfg, {"two": secret})
        app = create_app(home, 18736, wake_adapter=adapter)
        diag = WakeDiagnostics()
        stop = asyncio.Event()
        queued = asyncio.Event()
        states = iter([("busy", "turn-1"), ("idle", "turn-1"), ("idle", "turn-2")])
        queue_attempts = [0]

        @asynccontextmanager
        async def fake_observe(_thread):
            async def read():
                return next(states, ("idle", "turn-2"))

            yield read

        def fake_queue(thread):
            queue_attempts[0] += 1
            assert thread == thread_id
            if queue_attempts[0] == 1:
                raise RuntimeError("transient codex queue error")
            queued.set()

        orig_sleep = asyncio.sleep

        async def fast_sleep(delay):
            # Speed up _wake's 3s/15s waits without affecting server startup/shutdown
            await orig_sleep(0.01 if delay >= 3 else delay)

        async with app.router.lifespan_context(app):
            def mk(who: str):
                tok = (home / f"{who}.token").read_text().strip()
                return httpx.AsyncClient(
                    transport=httpx.ASGITransport(app=app),
                    base_url="http://127.0.0.1",
                    headers={"Authorization": f"Bearer {tok}"},
                )

            with (
                patch("agent_link.client.observe", fake_observe),
                patch("agent_link.client.queue_codex", fake_queue),
                patch("agent_link.client.asyncio.sleep", fast_sleep),
            ):
                async with mk("one") as c1, mk("two") as c2:
                    task = asyncio.create_task(
                        watch_webhook(
                            c2,
                            home / "two.token",
                            "two",
                            secret,
                            recv_port,
                            fallback_seconds=900.0,
                            retry_seconds=0.05,
                            codex_thread=thread_id,
                            stop_event=stop,
                            diagnostics=diag,
                        )
                    )
                    try:
                        await orig_sleep(0.1)
                        await c1.post(
                            "/v1/send",
                            json={"to": ["two"], "text": "wake codex", "request_id": "cx1"},
                        )
                        await asyncio.wait_for(queued.wait(), timeout=2.0)
                        assert queue_attempts[0] == 2
                        assert diag.counters["callback_failures"] == 1
                    finally:
                        stop.set()
                        await task

    asyncio.run(scenario())


def test_background_completion_exit_on_delivery(tmp_path, capsys):
    async def scenario():
        home = tmp_path / "bg_exit"
        initialize(home, ["one", "two"])
        secret = generate_wake_secret()
        recv_port = _free_port()
        cfg = WakeConfig(
            peers={
                "two": PeerWebhookConfig(
                    url=f"http://127.0.0.1:{recv_port}/v1/wake", coalesce_seconds=0.0
                )
            }
        )
        adapter = WebhookWakeAdapter(cfg, {"two": secret})
        app = create_app(home, 18736, wake_adapter=adapter)

        async with app.router.lifespan_context(app):
            def mk(who: str):
                tok = (home / f"{who}.token").read_text().strip()
                return httpx.AsyncClient(
                    transport=httpx.ASGITransport(app=app),
                    base_url="http://127.0.0.1",
                    headers={"Authorization": f"Bearer {tok}"},
                )

            async with mk("one") as c1, mk("two") as c2:
                task = asyncio.create_task(
                    watch_webhook(
                        c2,
                        home / "two.token",
                        "two",
                        secret,
                        recv_port,
                        fallback_seconds=900.0,
                        exit_on_delivery=True,
                    )
                )
                await asyncio.sleep(0.1)
                res = (
                    await c1.post(
                        "/v1/send",
                        json={"to": ["two"], "text": "secret body", "request_id": "bg1"},
                    )
                ).json()
                await asyncio.wait_for(task, timeout=2.0)
                out = json.loads(capsys.readouterr().out.strip())
                assert out["seq"] == 1
                assert out["count"] == 1
                assert res["receipts"][0]["id"] in out["notice"]
                assert "secret body" not in out["notice"]

    asyncio.run(scenario())


def test_wake_failure_falls_back_to_timer_polling(tmp_path):
    async def scenario():
        home = tmp_path / "fallback"
        initialize(home, ["one", "two"])
        secret = generate_wake_secret()
        dead_port = _free_port()
        recv_port = _free_port()

        cfg = WakeConfig(
            peers={
                "two": PeerWebhookConfig(
                    url=f"http://127.0.0.1:{dead_port}/v1/wake",
                    coalesce_seconds=0.0,
                    timeout_seconds=0.2,
                )
            }
        )
        adapter = WebhookWakeAdapter(cfg, {"two": secret})
        app = create_app(home, 18736, wake_adapter=adapter)
        delivered: list[dict] = []
        got_msg = asyncio.Event()
        stop = asyncio.Event()
        listener_diag = WakeDiagnostics()

        async def on_deliveries(rows):
            delivered.extend(rows)
            got_msg.set()

        async with app.router.lifespan_context(app):
            def make_client(who: str):
                tok = (home / f"{who}.token").read_text().strip()
                return httpx.AsyncClient(
                    transport=httpx.ASGITransport(app=app),
                    base_url="http://127.0.0.1",
                    headers={"Authorization": f"Bearer {tok}"},
                )

            async with make_client("one") as c1, make_client("two") as c2:
                listener_task = asyncio.create_task(
                    watch_webhook(
                        c2,
                        home / "two.token",
                        "two",
                        secret,
                        recv_port,
                        fallback_seconds=0.15,
                        on_deliveries=on_deliveries,
                        stop_event=stop,
                        diagnostics=listener_diag,
                    )
                )
                try:
                    await asyncio.sleep(0.05)
                    res = await c1.post(
                        "/v1/send",
                        json={
                            "to": ["two"],
                            "text": "must arrive via fallback",
                            "request_id": "fb1",
                        },
                    )
                    assert res.status_code == 200
                    await adapter.flush()
                    assert adapter.diagnostics.counters["failed"] == 1
                    await asyncio.wait_for(got_msg.wait(), timeout=2.0)
                    assert len(delivered) == 1
                    assert delivered[0]["body"] == "must arrive via fallback"
                    assert listener_diag.counters["fallback_polls"] >= 1
                finally:
                    stop.set()
                    await listener_task

    asyncio.run(scenario())


def test_end_to_end_loopback_wake_latency_and_config_validation(tmp_path):
    assert DEFAULT_RESCUE_FALLBACK_SECONDS == 900.0

    # Plain http:// to non-loopback host rejected; https:// accepted
    with pytest.raises(ValidationError):
        PeerWebhookConfig(url="http://example.com/v1/wake")
    assert PeerWebhookConfig(url="https://example.com/v1/wake").url == "https://example.com/v1/wake"

    home = tmp_path / "e2e"
    initialize(home, ["one", "two"])
    secret = generate_wake_secret()
    secret_file = home / "two.wake.secret"
    secret_file.write_text(secret, encoding="utf-8")
    if os.name == "posix":
        os.chmod(secret_file, 0o600)
    recv_port = _free_port()
    wake_json = home / "wake.json"
    wake_json.write_text(
        json.dumps(
            {
                "peers": {
                    "two": {
                        "url": f"http://127.0.0.1:{recv_port}/v1/wake",
                        "secret_file": "two.wake.secret",
                        "coalesce_seconds": 0.0,
                        "timeout_seconds": 2.0,
                    }
                }
            }
        ),
        encoding="utf-8",
    )
    cfg, secrets_map = load_wake_config(wake_json)
    assert secrets_map["two"] == secret and "two" in cfg.peers

    if os.name == "posix":
        bad_secret = home / "bad.secret"
        bad_secret.write_text(secret, encoding="utf-8")
        os.chmod(bad_secret, 0o644)
        bad_cfg = home / "bad_wake.json"
        bad_cfg.write_text(
            json.dumps(
                {
                    "peers": {
                        "two": {
                            "url": f"http://127.0.0.1:{recv_port}/v1/wake",
                            "secret_file": "bad.secret",
                        }
                    }
                }
            ),
            encoding="utf-8",
        )
        with pytest.raises(ValueError, match="private"):
            load_wake_config(bad_cfg)

    async def scenario():
        app = create_app(home, 18736, wake_config=wake_json)
        got = asyncio.Event()
        received_rows: list[dict] = []
        stop = asyncio.Event()
        t_sent = [0.0]
        t_recv = [0.0]

        async def on_deliveries(rows):
            t_recv[0] = time.monotonic()
            received_rows.extend(rows)
            got.set()

        async with app.router.lifespan_context(app):
            def make_client(who: str):
                tok = (home / f"{who}.token").read_text().strip()
                return httpx.AsyncClient(
                    transport=httpx.ASGITransport(app=app),
                    base_url="http://127.0.0.1",
                    headers={"Authorization": f"Bearer {tok}"},
                )

            async with make_client("one") as c1, make_client("two") as c2:
                listener_task = asyncio.create_task(
                    watch_webhook(
                        c2,
                        home / "two.token",
                        "two",
                        secret,
                        recv_port,
                        fallback_seconds=900.0,
                        on_deliveries=on_deliveries,
                        stop_event=stop,
                    )
                )
                try:
                    await asyncio.sleep(0.15)
                    with pytest.raises(Timeout), listener_lock(home / "two.token"):
                        pytest.fail("listener_lock should prevent second listener")

                    t_sent[0] = time.monotonic()
                    await c1.post(
                        "/v1/send",
                        json={"to": ["two"], "text": "fast idle wake", "request_id": "e2e-1"},
                    )
                    await asyncio.wait_for(got.wait(), timeout=2.0)
                    latency_ms = (t_recv[0] - t_sent[0]) * 1000.0
                    assert latency_ms < 1000.0
                    assert received_rows[0]["body"] == "fast idle wake"
                finally:
                    stop.set()
                    await listener_task

    asyncio.run(scenario())


def test_cli_webhook_host_mode_validation(tmp_path):
    token = tmp_path / "peer.token"
    token.write_text("x" * 40, encoding="utf-8")
    secret = tmp_path / "peer.secret"
    secret.write_text("s" * 40, encoding="utf-8")

    # --codex-thread and --exit-on-delivery are mutually exclusive
    res = subprocess.run(
        [
            sys.executable,
            "-m",
            "agent_link",
            "--token",
            str(token),
            "listen",
            "--codex-thread",
            "00000000-0000-0000-0000-000000000001",
            "--webhook-port",
            "18999",
            "--webhook-secret",
            str(secret),
            "--exit-on-delivery",
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    assert res.returncode != 0
    assert "host delivery mode" in res.stderr.lower()

    # --exit-on-delivery without --webhook-port rejected
    res2 = subprocess.run(
        [
            sys.executable,
            "-m",
            "agent_link",
            "--token",
            str(token),
            "listen",
            "--exit-on-delivery",
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    assert res2.returncode != 0
    assert "--webhook-port" in res2.stderr
