"""Synthetic databases for the WP3a privacy scrub tests (no live data).

Every row an older release could have left behind, with canary strings in
each raw field and a made-up Telegram bot token in each error field, so a
test can prove that none of them survives the scrub anywhere in the file.
"""

from __future__ import annotations

import atexit
import json
import shutil
import sqlite3
import tempfile
import uuid
from contextlib import closing
from pathlib import Path

from mailbot_v26.bot_core.storage import Storage
from mailbot_v26.events.emitter import EventEmitter as ContractEventEmitter
from mailbot_v26.observability.decision_trace import DecisionTraceWriter
from mailbot_v26.observability.event_emitter import EventEmitter as LegacyEventEmitter
from mailbot_v26.storage.knowledge_db import KnowledgeDB
from mailbot_v26.storage.privacy_key import subject_key_path

ACCOUNT = "owner@example.com"
SENDER = "billing@vendor.example"
SUBJECT_KEY_HEX = "5a" * 32
SUBJECT_KEY = bytes.fromhex(SUBJECT_KEY_HEX)
# A made-up token in the shape of a real one (bot id : secret).
FAKE_TOKEN = "123456789:AAHdqTcvCH1vGWJxfSeofSAs0K5PALDsawZ"
TOKEN_SECRET = FAKE_TOKEN.split(":", 1)[1]
CANARIES = (
    "SUBJECT-CANARY-31337",
    "BODY-CANARY-27182",
    "SUMMARY-CANARY-16180",
    "PROMPT-CANARY-14142",
    "LEGACY-CANARY-17320",
    "METADATA-CANARY-22360",
)
TABLES = (
    "events_v1",
    "events",
    "interaction_events",
    "decision_traces",
    "emails",
    "queue",
    "telegram_snooze",
)


def _text(payload: object) -> str:
    return json.dumps(payload, ensure_ascii=False)


_TEMPLATE: list[Path] = []


def _schema_template() -> Path:
    """One empty database with the worker's tables per test process.

    Creating the schema (Storage, KnowledgeDB, both emitters, decision traces)
    takes about half a second on Windows; tests copy this file instead.
    """
    if not _TEMPLATE:
        folder = Path(tempfile.mkdtemp(prefix="letterbot-scrub-template-"))
        atexit.register(shutil.rmtree, folder, ignore_errors=True)
        template = folder / "template.sqlite"
        Storage(template).close()
        KnowledgeDB(template)
        ContractEventEmitter(template)
        LegacyEventEmitter(template)
        DecisionTraceWriter(template)
        _TEMPLATE.append(template)
    return _TEMPLATE[0]


def new_database(directory: Path, *, name: str = "mailbot.sqlite", with_key: bool = True) -> Path:
    """Empty database with the worker's tables (Storage, KnowledgeDB, emitters)."""
    directory.mkdir(parents=True, exist_ok=True)
    db_path = directory / name
    copy_database(_schema_template(), db_path)
    if with_key:
        write_subject_key(db_path)
    return db_path


def write_subject_key(db_path: Path) -> None:
    subject_key_path(db_path).write_text(SUBJECT_KEY_HEX + "\n", encoding="ascii")


def insert_v1(
    conn: sqlite3.Connection,
    *,
    event_type: str,
    payload: object,
    ts_utc: float = 1_760_000_000.0,
    email_id: int | None = None,
    entity_id: str | None = None,
    payload_json: str | None = None,
    fingerprint: str | None = None,
) -> int:
    text = payload if isinstance(payload, str) else _text(payload)
    cursor = conn.execute(
        """
        INSERT INTO events_v1 (
            event_type, ts_utc, ts, account_id, entity_id, email_id,
            payload, payload_json, schema_version, fingerprint
        ) VALUES (?, ?, NULL, ?, ?, ?, ?, ?, 1, ?)
        """,
        (
            event_type,
            ts_utc,
            ACCOUNT,
            entity_id,
            email_id,
            text,
            payload_json if payload_json is not None else text,
            fingerprint or uuid.uuid4().hex,
        ),
    )
    return int(cursor.lastrowid)


def insert_legacy(
    conn: sqlite3.Connection, *, event_type: str, payload: object, timestamp: str = "2026-10-01T10:00:00+00:00"
) -> None:
    conn.execute(
        "INSERT INTO events (id, type, timestamp, entity_id, email_id, payload) VALUES (?, ?, ?, NULL, NULL, ?)",
        (uuid.uuid4().hex, event_type, timestamp, _text(payload)),
    )


def insert_interaction(conn: sqlite3.Connection, *, event_type: str, metadata: object) -> None:
    conn.execute(
        "INSERT INTO interaction_events (id, entity_id, event_type, event_time, metadata, deviation, is_anomaly) "
        "VALUES (?, 'entity-1', ?, '2026-10-01T10:00:00', ?, NULL, 0)",
        (uuid.uuid4().hex, event_type, _text(metadata)),
    )


def insert_trace(conn: sqlite3.Connection, *, prompt_full: str | None, response_full: str = "ok") -> None:
    conn.execute(
        "INSERT INTO decision_traces (id, email_id, account_email, prompt_full, response_full, priority) "
        "VALUES (?, '1', ?, ?, ?, '🔵')",
        (uuid.uuid4().hex, ACCOUNT, prompt_full, response_full),
    )


def insert_error_rows(conn: sqlite3.Connection, *, uid: int = 1) -> int:
    """One email, queue item and snooze whose error columns carry the token."""
    error = f"HTTPSConnectionPool(host='api.telegram.org'): /bot{FAKE_TOKEN}/sendMessage failed"
    cursor = conn.execute(
        "INSERT INTO emails (account_email, uid, message_id, from_email, subject, received_at, "
        "status, error_last, created_at, updated_at) "
        "VALUES (?, ?, '<m@example>', ?, 'Plain subject', '2026-10-01T10:00:00', 'ERROR', ?, "
        "'2026-10-01T10:00:00', '2026-10-01T10:00:00')",
        (ACCOUNT, uid, SENDER, error),
    )
    email_id = int(cursor.lastrowid)
    conn.execute(
        "INSERT INTO queue (email_id, stage, attempts, not_before, last_error, created_at, updated_at) "
        "VALUES (?, 'TG', 2, NULL, ?, '2026-10-01T10:00:00', '2026-10-01T10:00:00')",
        (email_id, f"token {FAKE_TOKEN} rejected"),
    )
    conn.execute(
        "INSERT INTO telegram_snooze (email_id, deliver_at_utc, status, reminder_text, attempts, "
        "last_error, created_at, updated_at) "
        "VALUES (?, '2026-10-02T10:00:00', 'pending', 'Reminder', 1, ?, '2026-10-01T10:00:00', "
        "'2026-10-01T10:00:00')",
        (email_id, f"/bot{FAKE_TOKEN}/sendMessage 401"),
    )
    return email_id


def insert_raw_history(conn: sqlite3.Connection, *, copies: int = 1, ts_offset: float = 0.0) -> None:
    """Rows as older releases wrote them, in every event store."""
    subject, body, summary, prompt, legacy, metadata = CANARIES
    for index in range(copies):
        ts = 1_760_000_000.0 + ts_offset + index * 10
        insert_v1(
            conn,
            event_type="email_received",
            ts_utc=ts,
            email_id=index + 1,
            payload={
                "from_email": SENDER,
                "subject": f"{subject} invoice paid {index}",
                "attachments_count": 0,
                "body_chars": 100,
                "word_count": 12,
                "occurred_at_utc": ts,
                "thread_key": "thread-1",
                "engine": "priority_v2",
            },
        )
        insert_v1(
            conn,
            event_type="email_received",
            ts_utc=ts + 1,
            email_id=index + 1,
            payload={
                "from_email": SENDER,
                "subject": f"{subject} backfilled",
                "body_summary": f"{body} fast reply",
                "attachments_count": 1,
            },
        )
        insert_v1(
            conn,
            event_type="priority_decision_recorded",
            ts_utc=ts + 2,
            email_id=index + 1,
            payload={"priority": "🟡", "confidence": 40, "sender": SENDER, "subject": subject, "engine": "v2"},
        )
        insert_v1(
            conn,
            event_type="telegram_failed",
            ts_utc=ts + 3,
            email_id=index + 1,
            payload={"error": f"/bot{FAKE_TOKEN}/sendMessage timed out", "delivered": False},
        )
        insert_v1(
            conn,
            event_type="message_interpretation",
            ts_utc=ts + 4,
            email_id=index + 1,
            payload={"sender_email": SENDER, "doc_kind": "invoice", "amount": 10, "priority": "🟡"},
        )
        insert_legacy(
            conn,
            event_type="email_received",
            payload={
                "account_email": ACCOUNT,
                "from_email": SENDER,
                "subject": f"Re: {legacy} reminder {index}",
                "mail_type": "PAYMENT_REMINDER",
                "mail_type_reasons": ["mt.base=PAYMENT_REMINDER"],
            },
        )
        insert_legacy(
            conn,
            event_type="document_identity_seen",
            payload={"account_email": ACCOUNT, "document_id": f"INV-{index}", "subject": legacy},
        )
        insert_legacy(conn, event_type="telegram_empty_summary", payload={"summary": f"{summary} body"})
        insert_legacy(
            conn,
            event_type="telegram_delivery_failed",
            payload={"error": f"https://api.telegram.org/bot{FAKE_TOKEN}/sendMessage"},
        )
        insert_legacy(conn, event_type="telegram_delivery_succeeded", payload={"attempt": 1})
        insert_interaction(
            conn,
            event_type="email_received",
            metadata={"email_id": index + 1, "from_email": SENDER, "subject": metadata},
        )
        insert_interaction(conn, event_type="response_time", metadata={"response_time_hours": 1.5})
        insert_trace(conn, prompt_full=f"{prompt} full prompt with the email body")
        insert_trace(conn, prompt_full="")


def build_raw_database(directory: Path, *, copies: int = 3, with_key: bool = True) -> Path:
    db_path = new_database(directory, with_key=with_key)
    with closing(sqlite3.connect(db_path)) as conn:
        insert_raw_history(conn, copies=copies)
        insert_error_rows(conn)
        conn.commit()
    return db_path


def copy_database(source: Path, target: Path) -> None:
    """Consistent copy (backup API) of a test database, WAL content included."""
    target.parent.mkdir(parents=True, exist_ok=True)
    with closing(sqlite3.connect(source)) as src, closing(sqlite3.connect(target)) as dst:
        src.backup(dst)


def table_rows(db_path: Path) -> dict[str, list[tuple[object, ...]]]:
    """Every row of the scrubbed tables, by table, in rowid order."""
    rows: dict[str, list[tuple[object, ...]]] = {}
    with closing(sqlite3.connect(db_path)) as conn:
        for table in TABLES:
            rows[table] = [tuple(row) for row in conn.execute(f"SELECT rowid, * FROM {table} ORDER BY rowid")]
    return rows


def row_ids(db_path: Path) -> dict[str, list[int]]:
    with closing(sqlite3.connect(db_path)) as conn:
        return {
            table: [int(row[0]) for row in conn.execute(f"SELECT rowid FROM {table} ORDER BY rowid")]
            for table in TABLES
        }


def file_bytes(path: Path) -> bytes:
    return path.read_bytes() if path.exists() else b""


def stored_bytes(db_path: Path) -> bytes:
    """The database file and its WAL, as they are on disk."""
    return file_bytes(db_path) + file_bytes(db_path.with_name(db_path.name + "-wal"))


__all__ = [
    "ACCOUNT",
    "CANARIES",
    "FAKE_TOKEN",
    "SENDER",
    "SUBJECT_KEY",
    "SUBJECT_KEY_HEX",
    "TABLES",
    "TOKEN_SECRET",
    "build_raw_database",
    "copy_database",
    "file_bytes",
    "insert_error_rows",
    "insert_interaction",
    "insert_legacy",
    "insert_raw_history",
    "insert_trace",
    "insert_v1",
    "new_database",
    "row_ids",
    "stored_bytes",
    "table_rows",
    "write_subject_key",
]
