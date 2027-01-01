"""Optional, authenticated, opaque wake-only webhook adapter.

Durable delivery and acknowledgements remain strictly on the Agent Link mailbox.
Wake signals are best-effort hints containing metadata only (zero message body,
zero coordination text, zero context strings, zero credentials).
"""

from __future__ import annotations

import asyncio
import hashlib
import hmac
import json
import logging
import os
import secrets
import time
from collections import OrderedDict
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Literal
from urllib.parse import urlparse
from uuid import UUID, uuid4

import httpx
from pydantic import BaseModel, ConfigDict, Field, ValidationError, field_validator
from starlette.applications import Starlette
from starlette.responses import JSONResponse
from starlette.routing import Route

from .mailbox import NAME

LOG = logging.getLogger(__name__)
WAKE_MAX_BODY_BYTES = 4096
WAKE_SIGNATURE_PREFIX = "sha256="
WAKE_HEADER_PEER = "x-agent-link-peer"
WAKE_HEADER_TIMESTAMP = "x-agent-link-timestamp"
WAKE_HEADER_NONCE = "x-agent-link-nonce"
WAKE_HEADER_SIGNATURE = "x-agent-link-signature"
DEFAULT_RESCUE_FALLBACK_SECONDS = 900.0
LOOPBACK_HOSTS = frozenset({"127.0.0.1", "localhost", "::1"})

_COUNTER_KEYS = (
    "sent",
    "failed",
    "coalesced",
    "duplicate",
    "suppressed_self",
    "suppressed_ack",
    "unconfigured",
    "received",
    "receiver_duplicate",
    "receiver_busy_deferred",
    "auth_rejected",
    "fallback_polls",
    "callback_failures",
)


def _empty_counters() -> dict[str, int]:
    return {k: 0 for k in _COUNTER_KEYS}


def _utc_now() -> str:
    return datetime.now(UTC).isoformat()


class WakeSignal(BaseModel):
    """Strictly opaque metadata-only wake signal. No body, context, or secrets."""

    model_config = ConfigDict(extra="forbid", strict=True)

    wake_id: str = Field(pattern=r"^[a-zA-Z0-9_.:-]{1,128}$")
    recipient: str = Field(min_length=1, max_length=48)
    event_type: Literal["delivery"] = "delivery"
    cursor: int = Field(ge=0, le=2**63 - 1)

    @field_validator("recipient")
    @classmethod
    def check_recipient(cls, value: str) -> str:
        if not NAME.fullmatch(value):
            raise ValueError("Invalid recipient peer name")
        return value


class PeerWebhookConfig(BaseModel):
    """Per-peer optional webhook endpoint configuration."""

    model_config = ConfigDict(extra="forbid", strict=True)

    url: str = Field(min_length=1, max_length=2048)
    secret: str | None = Field(default=None, min_length=32, max_length=512)
    secret_file: str | None = Field(default=None, min_length=1, max_length=1024)
    coalesce_seconds: float = Field(default=3.0, ge=0.0, le=60.0)
    timeout_seconds: float = Field(default=2.0, gt=0.0, le=30.0)

    @field_validator("url")
    @classmethod
    def check_url(cls, value: str) -> str:
        parsed = urlparse(value)
        if parsed.scheme not in ("http", "https") or not parsed.hostname:
            raise ValueError("Webhook URL must be http:// or https:// with a host")
        if parsed.scheme == "http" and parsed.hostname.lower() not in LOOPBACK_HOSTS:
            raise ValueError(
                "Plain http:// webhook URLs are restricted to loopback (use https:// or SSH forwarding)"
            )
        return value

    def resolve_secret(self, base_dir: Path | None = None) -> str:
        if self.secret and self.secret_file:
            raise ValueError("Provide either secret or secret_file, not both")
        if self.secret:
            return self.secret
        if not self.secret_file:
            raise ValueError("Webhook peer requires secret or secret_file")
        path = Path(self.secret_file)
        if not path.is_absolute() and base_dir is not None:
            path = base_dir / path
        return read_private_secret(path)


def read_private_secret(path: Path) -> str:
    """Read a webhook secret file, enforcing private permissions on POSIX."""
    if os.name == "posix" and path.exists() and (path.stat().st_mode & 0o077):
        raise ValueError("Webhook secret file must be private (0600)")
    value = path.read_text(encoding="utf-8").strip()
    if len(value) < 32:
        raise ValueError("Webhook secret must be at least 32 characters")
    return value


class WakeConfig(BaseModel):
    """Optional wake adapter configuration for a server state directory."""

    model_config = ConfigDict(extra="forbid", strict=True)

    peers: dict[str, PeerWebhookConfig] = Field(default_factory=dict)
    dedupe_max_entries: int = Field(default=1024, ge=16, le=65536)
    dedupe_ttl_seconds: float = Field(default=300.0, gt=0.0, le=86400.0)

    @field_validator("peers")
    @classmethod
    def check_peers(cls, value: dict[str, PeerWebhookConfig]) -> dict[str, PeerWebhookConfig]:
        for peer in value:
            if not NAME.fullmatch(peer):
                raise ValueError(f"Invalid peer name in wake config: {peer}")
        return value


def load_wake_config(path: Path) -> tuple[WakeConfig, dict[str, str]]:
    """Load and validate wake config plus per-peer resolved secrets."""
    raw = json.loads(path.read_text(encoding="utf-8"))
    cfg = WakeConfig.model_validate(raw)
    secrets_map = {
        peer: peer_cfg.resolve_secret(base_dir=path.parent)
        for peer, peer_cfg in cfg.peers.items()
    }
    return cfg, secrets_map


class BoundedDedupeCache:
    """Bounded TTL + LRU deduplication cache for wake IDs and auth nonces."""

    def __init__(
        self,
        max_entries: int = 1024,
        ttl_seconds: float = 300.0,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        if max_entries < 1:
            raise ValueError("max_entries must be >= 1")
        if ttl_seconds <= 0:
            raise ValueError("ttl_seconds must be > 0")
        self.max_entries = max_entries
        self.ttl_seconds = ttl_seconds
        self._clock = clock
        self._items: OrderedDict[str, float] = OrderedDict()

    def _evict_expired(self, now: float) -> None:
        cutoff = now - self.ttl_seconds
        while self._items:
            _, ts = next(iter(self._items.items()))
            if ts > cutoff:
                break
            self._items.popitem(last=False)

    def seen_or_add(self, key: str) -> bool:
        """Return True if key is already active in cache; otherwise insert and return False."""
        now = self._clock()
        self._evict_expired(now)
        if key in self._items:
            return True
        while len(self._items) >= self.max_entries:
            self._items.popitem(last=False)
        self._items[key] = now
        return False

    def contains(self, key: str) -> bool:
        now = self._clock()
        self._evict_expired(now)
        return key in self._items

    @property
    def size(self) -> int:
        self._evict_expired(self._clock())
        return len(self._items)


def _canonical_bytes(timestamp: str, nonce: str, peer: str, body: bytes) -> bytes:
    prefix = f"{timestamp}.{nonce}.{peer}.".encode()
    return prefix + body


def compute_signature(secret: str, timestamp: str, nonce: str, peer: str, body: bytes) -> str:
    digest = hmac.new(
        secret.encode("utf-8"),
        _canonical_bytes(timestamp, nonce, peer, body),
        hashlib.sha256,
    ).hexdigest()
    return WAKE_SIGNATURE_PREFIX + digest


def sign_wake_request(
    secret: str,
    peer: str,
    body: bytes,
    *,
    timestamp: int | None = None,
    nonce: str | None = None,
) -> dict[str, str]:
    ts = str(int(time.time()) if timestamp is None else int(timestamp))
    req_nonce = nonce or secrets.token_urlsafe(16)
    sig = compute_signature(secret, ts, req_nonce, peer, body)
    return {
        "Content-Type": "application/json",
        "X-Agent-Link-Peer": peer,
        "X-Agent-Link-Timestamp": ts,
        "X-Agent-Link-Nonce": req_nonce,
        "X-Agent-Link-Signature": sig,
    }


def verify_wake_request(
    secret: str,
    expected_peer: str,
    headers: dict[str, str] | Any,
    body: bytes,
    nonce_cache: BoundedDedupeCache,
    *,
    max_skew_seconds: int = 300,
    now_epoch: Callable[[], float] = time.time,
) -> tuple[WakeSignal | None, int, str]:
    """Authenticate and validate an inbound wake webhook request.

    Returns (signal, http_status, reason).
    - 413: body exceeds WAKE_MAX_BODY_BYTES
    - 401: missing/invalid auth headers, expired/future timestamp, replayed nonce, or bad signature
    - 403: authenticated peer mismatch (wrong peer scope)
    - 400: malformed JSON or invalid/non-opaque wake signal
    - 202: valid, authenticated wake signal
    """
    if len(body) > WAKE_MAX_BODY_BYTES:
        return None, 413, "Wake payload too large"

    norm = {k.lower(): v for k, v in headers.items()}
    peer = norm.get(WAKE_HEADER_PEER, "")
    ts_raw = norm.get(WAKE_HEADER_TIMESTAMP, "")
    nonce = norm.get(WAKE_HEADER_NONCE, "")
    sig = norm.get(WAKE_HEADER_SIGNATURE, "")

    if not peer or not ts_raw or not nonce or not sig:
        return None, 401, "Missing wake authentication headers"
    if not sig.startswith(WAKE_SIGNATURE_PREFIX) or len(nonce) < 8 or len(nonce) > 128:
        return None, 401, "Malformed wake authentication headers"
    try:
        ts_val = int(ts_raw)
    except ValueError:
        return None, 401, "Invalid wake timestamp"
    if abs(now_epoch() - ts_val) > max_skew_seconds:
        return None, 401, "Wake timestamp outside allowed skew window"

    if peer != expected_peer:
        return None, 403, "Peer scope mismatch"

    expected_sig = compute_signature(secret, ts_raw, nonce, peer, body)
    if not hmac.compare_digest(sig, expected_sig):
        return None, 401, "Invalid wake signature"

    if nonce_cache.seen_or_add(nonce):
        return None, 401, "Replayed wake nonce"

    try:
        parsed = json.loads(body.decode("utf-8"))
        signal = WakeSignal.model_validate(parsed)
    except (UnicodeDecodeError, json.JSONDecodeError, ValidationError):
        return None, 400, "Invalid wake payload"

    if signal.recipient != expected_peer:
        return None, 403, "Payload recipient does not match scoped peer"

    return signal, 202, "accepted"


@dataclass
class DeliveryLifecycle:
    """Separate timestamps for mailbox storage, wake dispatch, first read, and ACK."""

    delivery_id: str
    recipient: str
    seq: int
    stored_at: str | None = None
    wake_id: str | None = None
    wake_queued_at: str | None = None
    wake_sent_at: str | None = None
    wake_outcome: str | None = None
    wake_status_code: int | None = None
    wake_received_at: str | None = None
    first_read_at: str | None = None
    acknowledged_at: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "delivery_id": self.delivery_id,
            "recipient": self.recipient,
            "seq": self.seq,
            "stored_at": self.stored_at,
            "wake_id": self.wake_id,
            "wake_queued_at": self.wake_queued_at,
            "wake_sent_at": self.wake_sent_at,
            "wake_outcome": self.wake_outcome,
            "wake_status_code": self.wake_status_code,
            "wake_received_at": self.wake_received_at,
            "first_read_at": self.first_read_at,
            "acknowledged_at": self.acknowledged_at,
        }


class WakeDiagnostics:
    """Bounded in-memory diagnostics separating storage, wake, first read, and ACK.

    Counters are tracked both globally (for in-process programmatic inspection)
    and per peer (so peer-scoped snapshots never leak other peers' activity).
    """

    def __init__(self, max_records: int = 2048) -> None:
        self.max_records = max_records
        self._records: OrderedDict[str, DeliveryLifecycle] = OrderedDict()
        self.counters: dict[str, int] = _empty_counters()
        self._peer_counters: dict[str, dict[str, int]] = {}

    def _get_or_create(
        self, delivery_id: str, recipient: str = "", seq: int = 0
    ) -> DeliveryLifecycle:
        rec = self._records.get(delivery_id)
        if rec is None:
            while len(self._records) >= self.max_records:
                self._records.popitem(last=False)
            rec = DeliveryLifecycle(delivery_id=delivery_id, recipient=recipient, seq=seq)
            self._records[delivery_id] = rec
        else:
            if recipient and not rec.recipient:
                rec.recipient = recipient
            if seq and not rec.seq:
                rec.seq = seq
        return rec

    def record_stored(
        self, delivery_id: str, recipient: str, seq: int, stored_at: str | None = None
    ) -> None:
        rec = self._get_or_create(delivery_id, recipient, seq)
        if rec.stored_at is None:
            rec.stored_at = stored_at or _utc_now()

    def record_wake_queued(self, delivery_id: str, recipient: str, seq: int, wake_id: str) -> None:
        rec = self._get_or_create(delivery_id, recipient, seq)
        rec.wake_id = wake_id
        rec.wake_queued_at = _utc_now()

    def record_wake_outcome(
        self,
        delivery_ids: list[str],
        outcome: str,
        *,
        status_code: int | None = None,
        sent_at: str | None = None,
    ) -> None:
        ts = sent_at or _utc_now()
        for did in delivery_ids:
            rec = self._records.get(did)
            if rec is not None:
                if outcome == "duplicate" and rec.wake_outcome is not None:
                    continue
                rec.wake_outcome = outcome
                if status_code is not None:
                    rec.wake_status_code = status_code
                if outcome in ("sent", "failed") and rec.wake_sent_at is None:
                    rec.wake_sent_at = ts

    def record_first_read(self, delivery_id: str, read_at: str | None = None) -> None:
        rec = self._records.get(delivery_id)
        if rec is not None and rec.first_read_at is None:
            rec.first_read_at = read_at or _utc_now()

    def record_acknowledged(self, delivery_id: str, ack_at: str | None = None) -> None:
        rec = self._records.get(delivery_id)
        if rec is not None and rec.acknowledged_at is None:
            rec.acknowledged_at = ack_at or _utc_now()

    def inc(self, counter: str, amount: int = 1, *, peer: str | None = None) -> None:
        self.counters[counter] = self.counters.get(counter, 0) + amount
        if peer is not None:
            bucket = self._peer_counters.setdefault(peer, _empty_counters())
            bucket[counter] = bucket.get(counter, 0) + amount

    def snapshot(self, peer: str | None = None) -> dict[str, Any]:
        items = [
            rec.to_dict()
            for rec in self._records.values()
            if peer is None or rec.recipient == peer
        ]
        if peer is None:
            counters = dict(self.counters)
        else:
            counters = dict(self._peer_counters.get(peer, _empty_counters()))
        return {
            "counters": counters,
            "deliveries": items,
        }


@dataclass
class WakeDispatchResult:
    outcome: str
    wake_id: str | None = None
    status_code: int | None = None


@dataclass
class _PendingBatch:
    recipient: str
    wake_id: str
    cursor: int
    delivery_ids: list[str] = field(default_factory=list)
    task: asyncio.Task[None] | None = None


class WebhookWakeAdapter:
    """Optional outbound HMAC-authenticated webhook wake dispatcher.

    Best-effort only: never raises into mailbox writes, never sends message bodies
    or context strings, deduplicates by wake_id, coalesces rapid bursts per recipient,
    and suppresses self-events and ACK-only events.
    """

    def __init__(
        self,
        config: WakeConfig,
        secrets_by_peer: dict[str, str],
        *,
        client: httpx.AsyncClient | None = None,
        diagnostics: WakeDiagnostics | None = None,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self.config = config
        self._secrets = dict(secrets_by_peer)
        self._owns_client = client is None
        self._client = client or httpx.AsyncClient(follow_redirects=False)
        self.diagnostics = diagnostics or WakeDiagnostics()
        self._dedupe = BoundedDedupeCache(
            max_entries=config.dedupe_max_entries,
            ttl_seconds=config.dedupe_ttl_seconds,
            clock=clock,
        )
        self._pending: dict[str, _PendingBatch] = {}
        self._inflight: set[asyncio.Task[Any]] = set()
        self._closed = False

    @classmethod
    def from_file(
        cls,
        path: Path,
        *,
        client: httpx.AsyncClient | None = None,
        diagnostics: WakeDiagnostics | None = None,
    ) -> WebhookWakeAdapter:
        cfg, secrets_map = load_wake_config(path)
        return cls(cfg, secrets_map, client=client, diagnostics=diagnostics)

    def notify_delivery(
        self,
        *,
        sender: str,
        recipient: str,
        seq: int,
        delivery_id: str,
        stored_at: str | None = None,
        event_type: str = "delivery",
        wake_id: str | None = None,
    ) -> WakeDispatchResult:
        """Schedule a best-effort opaque wake for one durable mailbox delivery."""
        self.diagnostics.record_stored(delivery_id, recipient, seq, stored_at)

        if event_type != "delivery":
            self.diagnostics.inc("suppressed_ack", peer=recipient)
            self.diagnostics.record_wake_outcome([delivery_id], "suppressed_ack")
            return WakeDispatchResult(outcome="suppressed_ack")

        if sender == recipient:
            self.diagnostics.inc("suppressed_self", peer=recipient)
            self.diagnostics.record_wake_outcome([delivery_id], "suppressed_self")
            return WakeDispatchResult(outcome="suppressed_self")

        if self._closed or recipient not in self.config.peers:
            self.diagnostics.inc("unconfigured", peer=recipient)
            self.diagnostics.record_wake_outcome([delivery_id], "unconfigured")
            return WakeDispatchResult(outcome="unconfigured")

        resolved_wake_id = wake_id or f"wake-{delivery_id}"
        if self._dedupe.seen_or_add(resolved_wake_id):
            self.diagnostics.inc("duplicate", peer=recipient)
            self.diagnostics.record_wake_outcome([delivery_id], "duplicate")
            return WakeDispatchResult(outcome="duplicate", wake_id=resolved_wake_id)

        self.diagnostics.record_wake_queued(delivery_id, recipient, seq, resolved_wake_id)

        existing = self._pending.get(recipient)
        if existing is not None:
            existing.cursor = max(existing.cursor, seq)
            existing.delivery_ids.append(delivery_id)
            self.diagnostics.inc("coalesced", peer=recipient)
            self.diagnostics.record_wake_outcome([delivery_id], "coalesced")
            return WakeDispatchResult(outcome="coalesced", wake_id=existing.wake_id)

        batch = _PendingBatch(
            recipient=recipient,
            wake_id=resolved_wake_id,
            cursor=seq,
            delivery_ids=[delivery_id],
        )
        self._pending[recipient] = batch
        delay = self.config.peers[recipient].coalesce_seconds
        task = asyncio.create_task(self._dispatch_after(recipient, batch, delay))
        batch.task = task
        self._inflight.add(task)
        task.add_done_callback(self._inflight.discard)
        return WakeDispatchResult(outcome="queued", wake_id=resolved_wake_id)

    async def _dispatch_after(
        self, recipient: str, batch: _PendingBatch, delay: float
    ) -> None:
        try:
            if delay > 0:
                await asyncio.sleep(delay)
        except asyncio.CancelledError:
            return
        finally:
            if self._pending.get(recipient) is batch:
                del self._pending[recipient]

        if self._closed:
            return

        peer_cfg = self.config.peers[recipient]
        secret = self._secrets[recipient]
        signal = WakeSignal(
            wake_id=batch.wake_id,
            recipient=recipient,
            event_type="delivery",
            cursor=batch.cursor,
        )
        body = signal.model_dump_json().encode("utf-8")
        headers = sign_wake_request(secret, recipient, body)
        try:
            resp = await self._client.post(
                peer_cfg.url,
                content=body,
                headers=headers,
                timeout=peer_cfg.timeout_seconds,
            )
            if 200 <= resp.status_code < 300:
                self.diagnostics.inc("sent", peer=recipient)
                self.diagnostics.record_wake_outcome(
                    batch.delivery_ids, "sent", status_code=resp.status_code
                )
            else:
                self.diagnostics.inc("failed", peer=recipient)
                self.diagnostics.record_wake_outcome(
                    batch.delivery_ids, "failed", status_code=resp.status_code
                )
        except (httpx.HTTPError, OSError, ValueError, RuntimeError) as exc:
            LOG.debug("Best-effort wake dispatch failed: %s", exc)
            self.diagnostics.inc("failed", peer=recipient)
            self.diagnostics.record_wake_outcome(batch.delivery_ids, "failed")

    async def flush(self, timeout: float = 5.0) -> None:
        """Wait for all scheduled/in-flight wake dispatches to finish."""
        tasks = list(self._inflight)
        if tasks:
            await asyncio.wait_for(
                asyncio.gather(*tasks, return_exceptions=True), timeout=timeout
            )

    async def close(self) -> None:
        self._closed = True
        for task in list(self._inflight):
            task.cancel()
        if self._inflight:
            await asyncio.gather(*list(self._inflight), return_exceptions=True)
        self._pending.clear()
        if self._owns_client:
            await self._client.aclose()


WakeCallback = Callable[[WakeSignal], Awaitable[None] | None]
BusyCheck = Callable[[], bool]


class WakeReceiver:
    """Inbound authenticated webhook wake receiver with dedupe and busy-deferral."""

    def __init__(
        self,
        peer: str,
        secret: str,
        on_wake: WakeCallback,
        *,
        is_busy: BusyCheck | None = None,
        dedupe_max_entries: int = 1024,
        dedupe_ttl_seconds: float = 300.0,
        max_skew_seconds: int = 300,
        diagnostics: WakeDiagnostics | None = None,
        clock: Callable[[], float] = time.monotonic,
        now_epoch: Callable[[], float] = time.time,
    ) -> None:
        if not NAME.fullmatch(peer):
            raise ValueError("Invalid peer name")
        if len(secret) < 32:
            raise ValueError("Webhook secret must be at least 32 characters")
        self.peer = peer
        self._secret = secret
        self._on_wake = on_wake
        self._is_busy = is_busy
        self.max_skew_seconds = max_skew_seconds
        self.diagnostics = diagnostics or WakeDiagnostics()
        self._wake_dedupe = BoundedDedupeCache(
            max_entries=dedupe_max_entries,
            ttl_seconds=dedupe_ttl_seconds,
            clock=clock,
        )
        self._nonce_cache = BoundedDedupeCache(
            max_entries=max(dedupe_max_entries * 2, 2048),
            ttl_seconds=max(float(max_skew_seconds) * 2.0, dedupe_ttl_seconds),
            clock=clock,
        )
        self._now_epoch = now_epoch
        self._deferred: WakeSignal | None = None

    @property
    def has_deferred(self) -> bool:
        return self._deferred is not None

    async def handle_request(
        self, headers: dict[str, str] | Any, body: bytes
    ) -> tuple[int, dict[str, Any]]:
        signal, status, reason = verify_wake_request(
            self._secret,
            self.peer,
            headers,
            body,
            self._nonce_cache,
            max_skew_seconds=self.max_skew_seconds,
            now_epoch=self._now_epoch,
        )
        if signal is None:
            if status in (401, 403):
                self.diagnostics.inc("auth_rejected", peer=self.peer)
            return status, {"error": reason}

        if self._wake_dedupe.seen_or_add(signal.wake_id):
            self.diagnostics.inc("receiver_duplicate", peer=self.peer)
            return 200, {"status": "duplicate", "wake_id": signal.wake_id}

        self.diagnostics.inc("received", peer=self.peer)

        if self._is_busy is not None and self._is_busy():
            if self._deferred is None or signal.cursor >= self._deferred.cursor:
                self._deferred = signal
            self.diagnostics.inc("receiver_busy_deferred", peer=self.peer)
            return 202, {"status": "deferred_busy", "wake_id": signal.wake_id}

        result = self._on_wake(signal)
        if result is not None:
            await result
        return 202, {"status": "accepted", "wake_id": signal.wake_id}

    async def drain_deferred(self) -> bool:
        """Invoke callback once for any wake deferred while the host was busy."""
        if self._deferred is None:
            return False
        if self._is_busy is not None and self._is_busy():
            return False
        signal = self._deferred
        self._deferred = None
        result = self._on_wake(signal)
        if result is not None:
            await result
        return True


async def _read_bounded_body(request, max_bytes: int = WAKE_MAX_BODY_BYTES) -> bytes | None:
    """Enforce body size cap before and while streaming chunks."""
    content_length = request.headers.get("content-length")
    if content_length is not None and (
        not content_length.isdigit() or int(content_length) > max_bytes
    ):
        return None
    buf = bytearray()
    async for chunk in request.stream():
        if not chunk:
            continue
        if len(buf) + len(chunk) > max_bytes:
            return None
        buf.extend(chunk)
    return bytes(buf)


def create_wake_receiver_app(receiver: WakeReceiver) -> Starlette:
    """Create a minimal Starlette ASGI app exposing POST /v1/wake with bounded reads."""

    async def wake_endpoint(request):
        body = await _read_bounded_body(request, WAKE_MAX_BODY_BYTES)
        if body is None:
            return JSONResponse(
                {"error": "Wake payload too large"},
                status_code=413,
                headers={"Cache-Control": "no-store"},
            )
        status, payload = await receiver.handle_request(request.headers, body)
        return JSONResponse(payload, status_code=status, headers={"Cache-Control": "no-store"})

    async def health(_request):
        return JSONResponse({"status": "ok", "peer": receiver.peer})

    return Starlette(
        routes=[
            Route("/v1/wake", wake_endpoint, methods=["POST"]),
            Route("/healthz", health, methods=["GET"]),
        ]
    )


async def _fetch_all_pending(client: httpx.AsyncClient, after: int) -> list[dict[str, Any]]:
    """Paginate over all pending unacknowledged deliveries without skipping rows."""
    all_rows: list[dict[str, Any]] = []
    page_cursor = after
    while True:
        page = (await _receive_page(client, page_cursor))
        if not page:
            break
        all_rows.extend(page)
        page_cursor = page[-1]["seq"]
        if len(page) < 50:
            break
    return all_rows


async def _receive_page(client: httpx.AsyncClient, after: int) -> list[dict[str, Any]]:
    from .client import api

    return (await api(client, "receive", after=after, seconds=0))["peer_data"]


async def watch_webhook(
    client: httpx.AsyncClient,
    token_file: Path,
    peer: str,
    secret: str,
    port: int,
    *,
    after: int = 0,
    fallback_seconds: float = DEFAULT_RESCUE_FALLBACK_SECONDS,
    retry_seconds: float = 2.0,
    busy_poll_seconds: float = 1.0,
    codex_thread: str | None = None,
    exit_on_delivery: bool = False,
    on_deliveries: Callable[[list[dict[str, Any]]], Awaitable[None] | None] | None = None,
    is_busy: BusyCheck | None = None,
    stop_event: asyncio.Event | None = None,
    diagnostics: WakeDiagnostics | None = None,
) -> None:
    """Run one webhook wake receiver + rescue timer loop under the peer listener lock.

    Supports three host integration modes:
    - Native Codex bridge (codex_thread set): reuses agent_link.client._wake
      to observe turn state, defer while busy, paginate, and call codex queue.
    - Background-completion one-shot mode (exit_on_delivery=True): prints one
      JSON notice with the latest seq and exits 0 so hosts that wake on task
      completion can drain the inbox and rearm with --after SEQ.
    - Programmatic host callback (on_deliveries / is_busy): invokes the caller's
      callback with all paginated pending deliveries and advances the cursor
      strictly AFTER the callback succeeds.

    At startup, immediately recovers any already-pending unacknowledged deliveries.
    """
    import uvicorn

    from .client import _pending, _wake, listener_lock, notice

    resolved_thread = str(UUID(codex_thread)) if codex_thread is not None else None
    diag = diagnostics or WakeDiagnostics()
    wake_event = asyncio.Event()
    cursor = after
    codex_previous = None
    needs_retry = False

    async def _on_wake(_signal: WakeSignal) -> None:
        wake_event.set()

    receiver = WakeReceiver(
        peer=peer,
        secret=secret,
        on_wake=_on_wake,
        is_busy=is_busy,
        diagnostics=diag,
    )
    app = create_wake_receiver_app(receiver)
    server = uvicorn.Server(
        uvicorn.Config(
            app,
            host="127.0.0.1",
            port=port,
            access_log=False,
            log_level="error",
        )
    )
    server.install_signal_handlers = lambda: None  # type: ignore[method-assign]

    async def _drain() -> bool:
        """Drain pending deliveries. Returns True if caller should exit (exit_on_delivery)."""
        nonlocal cursor, codex_previous, needs_retry
        if resolved_thread is not None:
            try:
                if await _pending(client, cursor):
                    cursor, codex_previous = await _wake(
                        client, resolved_thread, cursor, codex_previous
                    )
                needs_retry = False
            except (httpx.HTTPError, OSError, ValueError, RuntimeError) as exc:
                LOG.debug("Codex webhook wake failed; will retry without advancing cursor: %s", exc)
                diag.inc("callback_failures", peer=peer)
                needs_retry = True
            return False

        try:
            rows = await _fetch_all_pending(client, cursor)
        except (httpx.HTTPError, OSError) as exc:
            LOG.debug("Mailbox poll failed; will retry: %s", exc)
            needs_retry = True
            return False

        if not rows:
            needs_retry = False
            return False

        next_cursor = rows[-1]["seq"]
        if on_deliveries is not None:
            try:
                res = on_deliveries(rows)
                if res is not None:
                    await res
            except (OSError, ValueError, RuntimeError) as exc:
                LOG.debug("Host delivery callback failed; cursor preserved at %d: %s", cursor, exc)
                diag.inc("callback_failures", peer=peer)
                needs_retry = True
                return False
            cursor = next_cursor
            needs_retry = False
            return exit_on_delivery

        if exit_on_delivery:
            print(
                json.dumps(
                    {
                        "notice": notice(rows[0]),
                        "seq": next_cursor,
                        "count": len(rows),
                    }
                ),
                flush=True,
            )
            cursor = next_cursor
            needs_retry = False
            return True

        for row in rows:
            print(json.dumps({"notice": notice(row), "seq": row["seq"]}), flush=True)
        cursor = next_cursor
        needs_retry = False
        return False

    with listener_lock(token_file):
        serve_task = asyncio.create_task(server.serve())
        try:
            while not server.started and not serve_task.done():
                await asyncio.sleep(0.01)

            # Startup recovery: drain any unacknowledged deliveries immediately if idle.
            if (is_busy is None or not is_busy()) and await _drain():
                return

            while stop_event is None or not stop_event.is_set():
                busy_now = is_busy is not None and is_busy()
                if needs_retry:
                    wait_timeout = min(retry_seconds, fallback_seconds)
                    is_rescue_wait = False
                elif receiver.has_deferred or busy_now:
                    wait_timeout = min(busy_poll_seconds, fallback_seconds)
                    is_rescue_wait = False
                else:
                    wait_timeout = fallback_seconds
                    is_rescue_wait = True

                waiters = [asyncio.create_task(wake_event.wait())]
                if stop_event is not None:
                    waiters.append(asyncio.create_task(stop_event.wait()))
                done, pending = await asyncio.wait(
                    waiters, timeout=wait_timeout, return_when=asyncio.FIRST_COMPLETED
                )
                for p in pending:
                    p.cancel()
                if pending:
                    await asyncio.gather(*pending, return_exceptions=True)

                if not done and is_rescue_wait:
                    diag.inc("fallback_polls", peer=peer)
                elif wake_event.is_set():
                    wake_event.clear()

                if stop_event is not None and stop_event.is_set():
                    break
                if is_busy is not None and is_busy():
                    continue
                if receiver.has_deferred:
                    await receiver.drain_deferred()
                    wake_event.clear()
                if await _drain():
                    return
        finally:
            server.should_exit = True
            await serve_task


def generate_wake_secret() -> str:
    """Generate a high-entropy per-peer webhook secret (>= 32 chars)."""
    return secrets.token_urlsafe(32)


def new_wake_id(prefix: str = "wake") -> str:
    return f"{prefix}-{uuid4().hex}"
