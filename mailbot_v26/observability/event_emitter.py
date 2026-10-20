from __future__ import annotations

import json
import sqlite3
import uuid
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from mailbot_v26.events.emitter import raw_text_keys
from mailbot_v26.events.privacy import LEGACY_SUBJECT_HASH_TYPE, scrub_legacy_payload
from mailbot_v26.observability import get_logger
from mailbot_v26.storage.privacy_key import load_subject_key, subject_key_path

logger = get_logger("mailbot")


@dataclass(frozen=True, slots=True)
class Event:
    id: str
    type: str
    timestamp: str
    entity_id: str | None
    email_id: str | None
    payload: dict[str, Any]


@dataclass(slots=True)
class EventEmitter:
    """Writes the legacy ``events`` table; every payload is privacy-scrubbed.

    CONSTITUTION VII: events.privacy.scrub_legacy_payload runs on every
    payload (no raw subject or summary, bot tokens masked). ``email_received``
    passes its subject only to have it stored as ``subject_hash``, keyed with
    ``<db>.subject.key``: read once, read-only (the worker creates the key at
    startup); without it no hash is stored and that is logged once.
    """

    path: Path
    _subject_key: bytes | None = field(
        default=None, init=False, repr=False, compare=False
    )
    _subject_key_loaded: bool = field(
        default=False, init=False, repr=False, compare=False
    )

    def __post_init__(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._init_db()

    def _init_db(self) -> None:
        try:
            with sqlite3.connect(self.path) as conn:
                conn.execute("PRAGMA journal_mode=WAL;")
                conn.execute("""
                    CREATE TABLE IF NOT EXISTS events (
                        id TEXT PRIMARY KEY,
                        type TEXT NOT NULL,
                        timestamp TEXT NOT NULL,
                        entity_id TEXT,
                        email_id TEXT,
                        payload JSON
                    );
                    """)
        except Exception as exc:  # pragma: no cover - defensive logging
            logger.error("event_store_init_failed", error=str(exc))

    def emit(
        self,
        *,
        type: str,
        timestamp: datetime | str | None = None,
        entity_id: str | None = None,
        email_id: int | str | None = None,
        payload: dict[str, Any] | None = None,
    ) -> None:
        event_time = timestamp or datetime.now(timezone.utc)
        if isinstance(event_time, datetime):
            event_timestamp = event_time.isoformat()
        else:
            event_timestamp = str(event_time)
        event = Event(
            id=uuid.uuid4().hex,
            type=type,
            timestamp=event_timestamp,
            entity_id=entity_id,
            email_id=str(email_id) if email_id is not None else None,
            payload=self._stored_payload(type, payload or {}),
        )
        try:
            with sqlite3.connect(self.path) as conn:
                conn.execute(
                    """
                    INSERT INTO events (
                        id,
                        type,
                        timestamp,
                        entity_id,
                        email_id,
                        payload
                    ) VALUES (?, ?, ?, ?, ?, ?)
                    """,
                    (
                        event.id,
                        event.type,
                        event.timestamp,
                        event.entity_id,
                        event.email_id,
                        json.dumps(event.payload, ensure_ascii=False),
                    ),
                )
                conn.commit()
        except Exception as exc:
            logger.error(
                "event_emit_failed",
                event_type=event.type,
                entity_id=event.entity_id,
                error=str(exc),
            )
            return
        logger.info(
            "event_emitted",
            event_type=event.type,
            entity_id=event.entity_id,
            email_id=event.email_id,
        )

    def _stored_payload(
        self, event_type: str, payload: Mapping[str, Any]
    ) -> dict[str, Any]:
        hashes_subject = event_type == LEGACY_SUBJECT_HASH_TYPE and "subject" in payload
        stored = scrub_legacy_payload(
            event_type,
            payload,
            subject_key=self._subject_hash_key() if hashes_subject else None,
        )
        _log_if_scrubbed(event_type, payload, stored, hashes_subject=hashes_subject)
        return stored

    def _subject_hash_key(self) -> bytes | None:
        if self._subject_key_loaded:
            return self._subject_key
        self._subject_key_loaded = True
        self._subject_key = load_subject_key(self.path)
        if self._subject_key is None:
            logger.warning(
                "subject_hash_key_unavailable",
                path=str(subject_key_path(self.path)),
                effect="email_received_events_stored_without_subject_hash",
            )
        return self._subject_key


def _log_if_scrubbed(
    event_type: str,
    payload: Mapping[str, Any],
    stored: Mapping[str, Any],
    *,
    hashes_subject: bool,
) -> None:
    """Warn when the choke point had to change a payload (key names only).

    The subject of email_received becoming subject_hash is the documented
    contract, not a warning; anything else means an emit site passed raw text
    or an unmasked token, which is dropped or masked instead of stored.
    """
    expected: Mapping[str, Any] = payload
    if hashes_subject:
        expected = {key: value for key, value in payload.items() if key != "subject"}
        if "subject_hash" in stored:
            expected = {**expected, "subject_hash": stored["subject_hash"]}
    if _json_text(stored) == _json_text(expected):
        return
    logger.warning(
        "event_payload_scrubbed",
        store="events",
        event_type=event_type,
        raw_text_keys=raw_text_keys(expected),
    )


def _json_text(value: object) -> str:
    return json.dumps(value, ensure_ascii=False, default=str)


__all__ = ["Event", "EventEmitter"]
