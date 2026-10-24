"""Row-level privacy scrub of stored event rows (pure functions, stdlib only).

One stored row in, its scrubbed column values out (or None when the row is
already a scrub fixed point). The rules are the live emitters' rules from
mailbot_v26.events.privacy, and a changed JSON column is serialized like
EventEmitter.emit writes it (``json.dumps(value, ensure_ascii=False)``), so
a scrubbed old row equals what the current emitters write. Text that is not
JSON can only carry a Telegram bot token, which is masked in place.
"""

from __future__ import annotations

import json
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Any

from mailbot_v26.events.contract import fingerprint_fields
from mailbot_v26.events.privacy import (
    scrub_json_value,
    scrub_legacy_payload,
    scrub_payload,
)
from mailbot_v26.observability.redact import redact_secrets


@dataclass(frozen=True)
class EventsV1Change:
    """New column values of one events_v1 row (an unchanged column keeps its value)."""

    payload: object
    payload_json: object
    fingerprint: str


@dataclass(frozen=True)
class _Scrubbed:
    value: Any
    text: str


def column_text(raw: object) -> str | None:
    """Stored column value as text; None for NULL, numbers and undecodable bytes."""
    if isinstance(raw, str):
        return raw
    if isinstance(raw, (bytes, bytearray)):
        try:
            return bytes(raw).decode("utf-8")
        except UnicodeDecodeError:
            return None
    return None


def decode_json(text: str) -> tuple[bool, Any]:
    """(True, value) for JSON text, (False, None) otherwise."""
    try:
        return True, json.loads(text)
    except (ValueError, RecursionError):
        return False, None


def is_fixed_point(scrubbed: Any, value: Any) -> bool:
    # ``is`` first: a top-level NaN never equals itself.
    return scrubbed is value or scrubbed == value


def _scrub_column(raw: object, scrub: Callable[[Any], Any]) -> _Scrubbed | None:
    """Scrubbed value and text of one JSON column; None when it is a fixed point."""
    text = column_text(raw)
    if text is None:
        return None
    decoded, value = decode_json(text)
    if not decoded:
        redacted = redact_secrets(text)
        return None if redacted == text else _Scrubbed(redacted, redacted)
    scrubbed = scrub(value)
    if is_fixed_point(scrubbed, value):
        return None
    return _Scrubbed(scrubbed, json.dumps(scrubbed, ensure_ascii=False))


def _event_scrubber(event_type: str) -> Callable[[Any], Any]:
    def scrub(value: Any) -> Any:
        if isinstance(value, dict):
            return scrub_payload(event_type, value)
        return scrub_json_value(value)

    return scrub


def _legacy_scrubber(event_type: str, subject_key: bytes | None) -> Callable[[Any], Any]:
    def scrub(value: Any) -> Any:
        if isinstance(value, dict):
            return scrub_legacy_payload(event_type, value, subject_key=subject_key)
        return scrub_json_value(value)

    return scrub


def scrub_events_v1_row(row: Mapping[str, Any]) -> EventsV1Change | None:
    """Scrubbed columns of one stored events_v1 row; None when nothing changes.

    ``row`` holds event_type, ts_utc, account_id, entity_id, email_id,
    payload, payload_json and schema_version. When both payload columns hold
    the same text (the emitter wrote payload_json = payload), one scrubbed
    text goes to both and the fingerprint covers the payload value, as
    EventEmitter.emit computes it; an explicit payload_json (decision traces)
    keeps its own text and the fingerprint covers that string.
    """
    event_type = str(row["event_type"] or "")
    scrub = _event_scrubber(event_type)
    payload, payload_json = row["payload"], row["payload_json"]
    same_text = payload is not None and payload == payload_json
    new_payload = _scrub_column(payload, scrub)
    new_json = new_payload if same_text else _scrub_column(payload_json, scrub)
    if new_payload is None and new_json is None:
        return None
    payload_value = new_payload.text if new_payload is not None else payload
    json_value = new_json.text if new_json is not None else payload_json
    if (payload_json is None or same_text) and new_payload is not None:
        fingerprint_payload: Any = new_payload.value
    else:
        fingerprint_payload = column_text(json_value)
    return EventsV1Change(
        payload=payload_value,
        payload_json=json_value,
        fingerprint=fingerprint_fields(
            event_type=event_type,
            ts_utc=row["ts_utc"],
            account_id=row["account_id"],
            entity_id=row["entity_id"],
            email_id=row["email_id"],
            payload=fingerprint_payload,
            schema_version=row["schema_version"],
        ),
    )


def scrub_legacy_event_row(
    event_type: object, payload: object, *, subject_key: bytes | None
) -> str | None:
    """Scrubbed payload text of one legacy ``events`` row; None when unchanged."""
    scrub = _legacy_scrubber(str(event_type or ""), subject_key)
    result = _scrub_column(payload, scrub)
    return result.text if result is not None else None


def scrub_interaction_metadata(metadata: object) -> str | None:
    """Scrubbed interaction_events.metadata text; None when unchanged."""
    result = _scrub_column(metadata, scrub_json_value)
    return result.text if result is not None else None


def scrub_error_text(text: object) -> str | None:
    """Error column text with tokens masked; None when it holds none."""
    if not isinstance(text, str) or not text:
        return None
    redacted = redact_secrets(text)
    return None if redacted == text else redacted


__all__ = [
    "EventsV1Change",
    "column_text",
    "decode_json",
    "is_fixed_point",
    "scrub_error_text",
    "scrub_events_v1_row",
    "scrub_interaction_metadata",
    "scrub_legacy_event_row",
]
