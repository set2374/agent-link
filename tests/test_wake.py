"""Unit and integration tests for the optional authenticated webhook wake adapter."""

import asyncio
import json
import os
import socket
import subprocess
import sys
import time

import httpx
import pytest
from filelock import Timeout
from pydantic import ValidationError

from agent_link.client import listener_lock
from agent_link.mailbox import Mailbox, Send
from agent_link.server import create_app, initialize
from agent_link.wake import (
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

    # Valid request
    headers = sign_wake_request(secret, "peer-a", payload, timestamp=1000, nonce="nonce-12345678")
    sig, status, _ = verify_wake_request(
        secret, "peer-a", headers, payload, nonce_cache, now_epoch=lambda: 1005.0
    )
    assert status == 202 and sig is not None and sig.wake_id == "w-ok"

    # Replayed nonce rejected (401)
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
    other_payload = WakeSignal(wake_id="w-x", recipient="peer-b", cursor=2).model_dump_json().encode()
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


def test_bounded_dedupe_cache_eviction_and_ttl():
    now = [0.0]
    cache = BoundedDedupeCache(max_entries=3, ttl_seconds=10.0, clock=lambda: now[0])
    assert not cache.seen_or_add("k1")
    assert cache.seen_or_add("k1")
    assert not cache.seen_or_add("k2")
    assert not cache.seen_or_add("k3")
    assert cache.size == 3
    # Adding k4 evicts oldest (k1)
    assert not cache.seen_or_add("k4")
    assert cache.size == 3
    assert not cache.contains("k1")
    assert cache.contains("k4")
    # Advance past TTL -> all evicted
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
            peers={"two": PeerWebhookConfig(url="http://127.0.0.1:9999/v1/wake", coalesce_seconds=0.06)}
        )
        client = httpx.AsyncClient(transport=httpx.MockTransport(capture_transport))
        adapter = WebhookWakeAdapter(cfg, {"two": secret}, client=client)
        box = Mailbox(tmp_path / "mail.sqlite", {"one", "two"}, wake_adapter=adapter)
        try:
            # 1. Rapid burst of 5 messages -> coalesced into 1 wake with latest cursor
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

            # Verify wire payload is strictly opaque (zero body, zero context)
            assert len(raw_requests) == 1
            hdrs, body = raw_requests[0]
            body_text = body.decode("utf-8")
            assert "CONFIDENTIAL-SYNTHETIC-BODY" not in body_text
            assert "secret-topic" not in body_text
            assert set(json.loads(body_text).keys()) == {"wake_id", "recipient", "event_type", "cursor"}
            assert "CONFIDENTIAL-SYNTHETIC-BODY" not in str(hdrs)

            # 2. Idempotent retry of same request_id triggers 0 wakes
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

            # 3. Direct duplicate wake_id suppressed on sender and receiver
            dup_res = adapter.notify_delivery(
                sender="one",
                recipient="two",
                seq=5,
                delivery_id=receipts[0]["id"],
                wake_id=received[0].wake_id,
            )
            assert dup_res.outcome == "duplicate"
            assert adapter.diagnostics.counters["duplicate"] == 1

            # Duplicate wake_id sent directly to receiver with fresh nonce -> 200 duplicate
            dup_headers = sign_wake_request(secret, "two", body)
            st, resp_data = await receiver.handle_request(dup_headers, body)
            assert st == 200 and resp_data["status"] == "duplicate"
            assert len(received) == 1

            # 4. Self-event suppressed (0 wakes)
            self_res = adapter.notify_delivery(
                sender="two", recipient="two", seq=99, delivery_id="self-1"
            )
            assert self_res.outcome == "suppressed_self"
            assert adapter.diagnostics.counters["suppressed_self"] == 1

            # 5. ACK-only event suppressed (both direct and via Mailbox.acknowledge)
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


def test_busy_host_deferral_and_diagnostics_endpoint(tmp_path):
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
            peers={"two": PeerWebhookConfig(url="http://127.0.0.1:9999/v1/wake", coalesce_seconds=0.0)}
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

            async with make_client("one") as c1, make_client("two") as c2, make_client("three") as c3:
                # Send while peer 'two' is busy
                r1 = (await c1.post("/v1/send", json={"to": ["two"], "text": "m1", "request_id": "d1"})).json()
                await c1.post("/v1/send", json={"to": ["two"], "text": "m2", "request_id": "d2"})
                await adapter.flush()
                assert wakes == []
                assert receiver.has_deferred
                assert receiver.diagnostics.counters["receiver_busy_deferred"] == 2

                # Host becomes idle -> drains deferred wake once with latest cursor
                busy[0] = False
                assert await receiver.drain_deferred() is True
                assert len(wakes) == 1 and wakes[0].cursor == 2
                assert await receiver.drain_deferred() is False

                # Receive and acknowledge -> check separate lifecycle timestamps
                mid = r1["receipts"][0]["id"]
                rows = (await c2.post("/v1/receive", json={})).json()["peer_data"]
                assert len(rows) == 2
                await c2.post("/v1/ack", json={"id": mid})
                st = (await c1.post("/v1/status", json={"id": mid})).json()
                assert st["created"] and st["first_read"] and st["acknowledged"]

                # Diagnostics endpoint is scoped per peer
                diag_two = (await c2.post("/v1/diagnostics", json={})).json()
                diag_three = (await c3.post("/v1/diagnostics", json={})).json()
                assert len(diag_two["deliveries"]) == 2
                assert diag_three["deliveries"] == []
                d_rec = next(d for d in diag_two["deliveries"] if d["delivery_id"] == mid)
                assert d_rec["stored_at"]
                assert d_rec["wake_sent_at"]
                assert d_rec["first_read_at"]
                assert d_rec["acknowledged_at"]
                assert "body" not in d_rec
        await wake_http.aclose()

    asyncio.run(scenario())


def test_wake_failure_falls_back_to_timer_polling(tmp_path):
    async def scenario():
        home = tmp_path / "fallback"
        initialize(home, ["one", "two"])
        secret = generate_wake_secret()
        dead_port = _free_port()
        recv_port = _free_port()

        # Adapter points at a dead port so every webhook POST fails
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
                        "/v1/send", json={"to": ["two"], "text": "must arrive via fallback", "request_id": "fb1"}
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

    # Reject world-readable secret file on POSIX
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
                        fallback_seconds=30.0,
                        on_deliveries=on_deliveries,
                        stop_event=stop,
                    )
                )
                try:
                    await asyncio.sleep(0.15)
                    # Single listener lock is held while watch_webhook runs
                    with pytest.raises(Timeout), listener_lock(home / "two.token"):
                        pytest.fail("listener_lock should prevent second listener")

                    t_sent[0] = time.monotonic()
                    await c1.post(
                        "/v1/send", json={"to": ["two"], "text": "fast idle wake", "request_id": "e2e-1"}
                    )
                    await asyncio.wait_for(got.wait(), timeout=2.0)
                    latency_ms = (t_recv[0] - t_sent[0]) * 1000.0
                    assert latency_ms < 1000.0
                    assert received_rows[0]["body"] == "fast idle wake"
                finally:
                    stop.set()
                    await listener_task

    asyncio.run(scenario())


def test_cli_enforces_one_wake_mechanism_per_token(tmp_path):
    token = tmp_path / "peer.token"
    token.write_text("x" * 40, encoding="utf-8")
    secret = tmp_path / "peer.secret"
    secret.write_text("s" * 40, encoding="utf-8")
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
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    assert res.returncode != 0
    assert "one wake mechanism" in res.stderr.lower()
