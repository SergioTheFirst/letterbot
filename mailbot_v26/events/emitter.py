from __future__ import annotations

import json
import sqlite3
from collections.abc import Mapping
from dataclasses import dataclass, replace
from datetime import datetime, timezone
from pathlib import Path

from mailbot_v26.events.contract import EventType, EventV1, fingerprint
from mailbot_v26.events.privacy import RAW_TEXT_KEYS, SUMMARY_KEY, scrub_payload
from mailbot_v26.observability import get_logger
from mailbot_v26.observability.redact import redact_secrets

logger = get_logger("mailbot")


def raw_text_keys(payload: object) -> list[str]:
    """Raw-text key names (events.privacy) anywhere in ``payload``, sorted.

    Names only, never values: what a privacy scrub drops or shortens.
    """
    found: set[str] = set()
    _collect_raw_text_keys(payload, found)
    return sorted(found)


def _collect_raw_text_keys(value: object, found: set[str]) -> None:
    if isinstance(value, Mapping):
        for key, item in value.items():
            if key in RAW_TEXT_KEYS or key == SUMMARY_KEY:
                found.add(str(key))
            else:
                _collect_raw_text_keys(item, found)
    elif isinstance(value, (list, tuple)):
        for item in value:
            _collect_raw_text_keys(item, found)


def _json_text(value: object) -> str:
    return json.dumps(value, ensure_ascii=False, default=str)


def _scrub_payload_json(event_type: EventType, payload_json: str) -> str:
    """An explicit payload_json scrubbed like the payload.

    A clean text is kept byte for byte (canonical decision traces keep their
    form and fingerprint); text that is not a JSON object only gets its
    tokens masked.
    """
    try:
        parsed = json.loads(payload_json)
    except (TypeError, ValueError):
        return redact_secrets(payload_json)
    if not isinstance(parsed, Mapping):
        return redact_secrets(payload_json)
    scrubbed = scrub_payload(event_type, parsed)
    if _json_text(scrubbed) == _json_text(parsed):
        return payload_json
    return json.dumps(scrubbed, ensure_ascii=False)


def privacy_scrubbed(event: EventV1) -> EventV1:
    """``event`` as events_v1 stores it (CONSTITUTION VII).

    Both payload columns go through events.privacy.scrub_payload: no raw
    subject, body summary or summary, bot tokens masked. The scrub is
    idempotent, so every stored payload is a fixed point of it, and the
    fingerprint computed from the result dedupes exact re-emits as before.
    """
    payload_json = event.payload_json
    if payload_json is not None:
        payload_json = _scrub_payload_json(event.event_type, payload_json)
    return replace(
        event,
        payload=scrub_payload(event.event_type, event.payload),
        payload_json=payload_json,
    )


@dataclass(slots=True)
class EventEmitter:
    db_path: Path

    def __post_init__(self) -> None:
        self._init_db()

    def _init_db(self) -> None:
        try:
            with sqlite3.connect(self.db_path, timeout=10) as conn:
                conn.execute("PRAGMA journal_mode=WAL;")
                conn.execute("""
                    CREATE TABLE IF NOT EXISTS events_v1 (
                        id INTEGER PRIMARY KEY AUTOINCREMENT,
                        event_type TEXT NOT NULL,
                        ts_utc REAL NOT NULL,
                        ts TEXT,
                        account_id TEXT NOT NULL,
                        entity_id TEXT,
                        email_id INTEGER,
                        payload JSON,
                        payload_json JSON,
                        schema_version INTEGER NOT NULL,
                        fingerprint TEXT NOT NULL UNIQUE
                    );
                    """)
                self._ensure_columns(conn)
                conn.execute("""
                    CREATE INDEX IF NOT EXISTS idx_events_v1_event_type_ts
                    ON events_v1(event_type, ts_utc);
                    """)
                # Legacy exact duplicate of idx_events_v1_event_type_ts.
                conn.execute("DROP INDEX IF EXISTS idx_events_type_ts;")
                conn.execute("""
                    CREATE INDEX IF NOT EXISTS idx_events_v1_account_ts
                    ON events_v1(account_id, ts_utc);
                    """)
                conn.execute("""
                    CREATE INDEX IF NOT EXISTS idx_events_v1_entity_ts
                    ON events_v1(entity_id, ts_utc);
                    """)
                conn.execute("""
                    CREATE INDEX IF NOT EXISTS idx_events_v1_email_id
                    ON events_v1(email_id);
                    """)
                conn.execute("""
                    CREATE INDEX IF NOT EXISTS idx_events_v1_event_type_ts_iso
                    ON events_v1(event_type, ts);
                    """)
                conn.execute("""
                    CREATE INDEX IF NOT EXISTS idx_events_v1_account_ts_iso
                    ON events_v1(account_id, ts);
                    """)
                conn.execute("""
                    CREATE INDEX IF NOT EXISTS idx_events_v1_entity_ts_iso
                    ON events_v1(entity_id, ts);
                    """)
        except Exception as exc:  # pragma: no cover - defensive logging
            logger.error("event_store_init_failed", error=str(exc))

    def _ensure_columns(self, conn: sqlite3.Connection) -> None:
        columns = {str(row[1]) for row in conn.execute("PRAGMA table_info(events_v1)")}
        if "ts" not in columns:
            conn.execute("ALTER TABLE events_v1 ADD COLUMN ts TEXT;")
        if "payload" not in columns:
            conn.execute("ALTER TABLE events_v1 ADD COLUMN payload JSON;")
        if "payload_json" not in columns:
            conn.execute("ALTER TABLE events_v1 ADD COLUMN payload_json JSON;")

    def emit(self, event: EventV1) -> bool:
        original = event
        # Only the scrubbed event is stored and fingerprinted (CONSTITUTION VII).
        event = privacy_scrubbed(original)
        payload = json.dumps(event.payload, ensure_ascii=False)
        _log_if_scrubbed(original, event, payload)
        fp = fingerprint(event)
        ts_iso = datetime.fromtimestamp(event.ts_utc, tz=timezone.utc).isoformat()
        payload_json = event.payload_json if event.payload_json is not None else payload
        try:
            with sqlite3.connect(self.db_path, timeout=10) as conn:
                conn.execute(
                    """
                    INSERT OR IGNORE INTO events_v1 (
                        event_type,
                        ts_utc,
                        ts,
                        account_id,
                        entity_id,
                        email_id,
                        payload,
                        payload_json,
                        schema_version,
                        fingerprint
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        event.event_type.value,
                        event.ts_utc,
                        ts_iso,
                        event.account_id,
                        event.entity_id,
                        event.email_id,
                        payload,
                        payload_json,
                        event.schema_version,
                        fp,
                    ),
                )
                conn.commit()
                return conn.total_changes > 0
        except Exception as exc:
            logger.error(
                "event_emit_failed",
                event_type=event.event_type.value,
                entity_id=event.entity_id,
                email_id=event.email_id,
                error=str(exc),
            )
            return False


def _log_if_scrubbed(original: EventV1, stored: EventV1, payload_text: str) -> None:
    """Warn when the choke point had to change a payload (key names only).

    Emit sites pass clean payloads; this fires when one passes raw text or an
    unmasked token, which is then dropped or masked rather than stored.
    """
    payload_json_scrubbed = stored.payload_json != original.payload_json
    if payload_text == _json_text(original.payload) and not payload_json_scrubbed:
        return
    logger.warning(
        "event_payload_scrubbed",
        store="events_v1",
        event_type=original.event_type.value,
        email_id=original.email_id,
        raw_text_keys=raw_text_keys(original.payload),
        payload_json_scrubbed=payload_json_scrubbed,
    )


__all__ = ["EventEmitter", "privacy_scrubbed", "raw_text_keys"]
