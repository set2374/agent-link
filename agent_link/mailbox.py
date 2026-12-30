"""One server owns each local SQLite mailbox. Delivery is at least once."""

import asyncio
import json
import logging
import re
import sqlite3
from datetime import UTC, datetime
from pathlib import Path
from typing import Literal
from uuid import uuid4

from pydantic import BaseModel, ConfigDict, Field, field_validator

LOG = logging.getLogger(__name__)
NAME = re.compile(r"[a-z][a-z0-9_-]{0,47}")
Kind = Literal["message", "review", "vote", "reply"]


def now():
    return datetime.now(UTC).isoformat()


class Send(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    to: list[str] = Field(default_factory=list, max_length=64)
    text: str = Field(min_length=1, max_length=8192)
    kind: Kind = "message"
    reply_to: str | None = None
    request_id: str = Field(
        default_factory=lambda: uuid4().hex, pattern=r"^[a-zA-Z0-9_.:-]{1,128}$"
    )
    context: str | None = Field(default=None, min_length=1, max_length=128)

    @field_validator("text")
    @classmethod
    def check_text(cls, value):
        if not value.strip() or any(ord(c) < 32 and c not in "\n\r\t" for c in value):
            raise ValueError("Empty or invalid message")
        return value


class Mailbox:
    def __init__(self, path: Path, peers: set[str], wake_adapter=None):
        self.peers = peers
        self.wake_adapter = wake_adapter
        self.changed = asyncio.Condition()
        self.db = sqlite3.connect(path)
        self.db.row_factory = sqlite3.Row
        self.db.executescript("""
        PRAGMA foreign_keys = ON;
        CREATE TABLE IF NOT EXISTS sends(
            sender TEXT, request_id TEXT, payload TEXT NOT NULL,
            PRIMARY KEY(sender,request_id));
        CREATE TABLE IF NOT EXISTS messages(
            seq INTEGER PRIMARY KEY AUTOINCREMENT, id TEXT UNIQUE NOT NULL,
            sender TEXT NOT NULL, recipient TEXT NOT NULL, request_id TEXT NOT NULL,
            kind TEXT NOT NULL, body TEXT NOT NULL, context TEXT NOT NULL,
            reply_to TEXT REFERENCES messages(id), created TEXT NOT NULL,
            first_read TEXT, acknowledged TEXT,
            UNIQUE(sender,request_id,recipient),
            FOREIGN KEY(sender,request_id) REFERENCES sends(sender,request_id));
        CREATE INDEX IF NOT EXISTS inbox ON messages(recipient,acknowledged,seq);
        CREATE INDEX IF NOT EXISTS replies ON messages(reply_to);
        """)
        cols = {r["name"] for r in self.db.execute("PRAGMA table_info(messages)")}
        if "first_read" not in cols:
            with self.db:
                self.db.execute("ALTER TABLE messages ADD COLUMN first_read TEXT")

    def rows(self, query, args):
        return [dict(r) for r in self.db.execute(query, args)]

    def status(self, who, mid):
        row = self.db.execute(
            """SELECT id,sender,recipient,context,created,first_read,acknowledged
          FROM messages WHERE id=? AND (sender=? OR recipient=?)""",
            (mid, who, who),
        ).fetchone()
        if not row:
            raise ValueError("No such message")
        return dict(row)

    def acknowledge(self, who, mid):
        with self.db:
            result = self.db.execute(
                """UPDATE messages SET acknowledged=COALESCE(acknowledged,?)
                WHERE id=? AND recipient=?""",
                (now(), mid, who),
            )
            if not result.rowcount:
                raise ValueError("No such delivery")
        st = self.status(who, mid)
        if self.wake_adapter is not None:
            try:
                self.wake_adapter.diagnostics.record_acknowledged(mid, st["acknowledged"])
            except (OSError, ValueError, RuntimeError) as exc:
                LOG.debug("Wake adapter hook failed: %s", exc)
        return st

    async def send(self, who: str, req: Send):
        targets = sorted(set(req.to))
        context = req.context
        if req.kind == "reply":
            if not req.reply_to:
                raise ValueError("Original delivery required")
            parent = self.status(who, req.reply_to)
            if parent["recipient"] != who or (targets and targets != [parent["sender"]]):
                raise ValueError("Invalid reply target")
            targets = [parent["sender"]]
            context = parent["context"]
        elif req.reply_to:
            raise ValueError("Use reply for an existing message")
        if not targets or who in targets or not set(targets) <= self.peers:
            raise ValueError("Unknown, empty or self destination")
        key = (who, req.request_id)
        payload = json.dumps([targets, req.text, req.kind, req.reply_to, context])
        inserted = False
        async with self.changed:
            with self.db:
                old = self.db.execute(
                    "SELECT payload FROM sends WHERE sender=? AND request_id=?", key
                ).fetchone()
                if old:
                    if old[0] != payload:
                        raise ValueError("Request ID already used with different content")
                else:
                    self.db.execute("INSERT INTO sends VALUES(?,?,?)", (*key, payload))
                    conversation = context or uuid4().hex
                    self.db.executemany(
                        """INSERT INTO messages
                    (id,sender,recipient,request_id,kind,body,context,reply_to,created)
                    VALUES (?,?,?,?,?,?,?,?,?)""",
                        [
                            (
                                uuid4().hex,
                                who,
                                t,
                                req.request_id,
                                req.kind,
                                req.text,
                                conversation,
                                req.reply_to,
                                now(),
                            )
                            for t in targets
                        ],
                    )
                    inserted = True
            self.changed.notify_all()
        receipts = self.rows(
            """SELECT seq,id,recipient,context,created,acknowledged
            FROM messages WHERE sender=? AND request_id=? ORDER BY seq""",
            key,
        )
        if inserted and self.wake_adapter is not None:
            for item in receipts:
                try:
                    self.wake_adapter.notify_delivery(
                        sender=who,
                        recipient=item["recipient"],
                        seq=item["seq"],
                        delivery_id=item["id"],
                        stored_at=item["created"],
                    )
                except (OSError, ValueError, RuntimeError) as exc:
                    LOG.debug("Wake adapter hook failed: %s", exc)
        return {
            "request_id": req.request_id,
            "receipts": [
                {k: item[k] for k in ("id", "recipient", "context", "created", "acknowledged")}
                for item in receipts
            ],
        }

    async def receive(self, who, after=0, seconds=0, reply_to=None):
        if reply_to and self.status(who, reply_to)["sender"] != who:
            raise ValueError("Not an outgoing message")

        def read():
            return self.rows(
                """SELECT seq,id,sender,kind,body,context,reply_to,created
                FROM messages WHERE recipient=? AND seq>? AND
                ((? IS NULL AND acknowledged IS NULL) OR reply_to=?)
                ORDER BY seq LIMIT 50""",
                (who, after, reply_to, reply_to),
            )

        async with self.changed:
            try:
                items = (
                    await asyncio.wait_for(self.changed.wait_for(read), seconds)
                    if seconds
                    else read()
                )
            except TimeoutError:
                return []
        if items and reply_to is None:
            read_ts = now()
            with self.db:
                self.db.executemany(
                    "UPDATE messages SET first_read=COALESCE(first_read,?) WHERE id=? AND recipient=?",
                    [(read_ts, item["id"], who) for item in items],
                )
            if self.wake_adapter is not None:
                for item in items:
                    try:
                        self.wake_adapter.diagnostics.record_first_read(item["id"], read_ts)
                    except (OSError, ValueError, RuntimeError) as exc:
                        LOG.debug("Wake adapter hook failed: %s", exc)
        return items
