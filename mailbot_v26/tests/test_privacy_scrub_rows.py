"""WP3a step 5: row-level scrub of stored event rows (pure functions).

The one-time migration (storage.privacy_scrub) rewrites rows that older
releases stored. A scrubbed old row must equal what the current emitters
write through the shared helpers of events.privacy (the cross-lane
invariant): the same payload values, serialized like EventEmitter.emit
(``json.dumps(..., ensure_ascii=False)``), with the fingerprint the emitter
computes for that payload, and every written payload is a scrub fixed point.
"""

from __future__ import annotations

import json
import math

import pytest

from mailbot_v26.events.contract import EventType, EventV1, fingerprint
from mailbot_v26.events.privacy import (
    contains_raw_text,
    contains_secret,
    scrub_email_received,
    scrub_json_value,
    scrub_legacy_payload,
    scrub_payload,
    subject_hash,
)
from mailbot_v26.storage.privacy_scrub import (
    EventsV1Change,
    scrub_error_text,
    scrub_events_v1_row,
    scrub_interaction_metadata,
    scrub_legacy_event_row,
)

KEY = bytes(range(32))
FAKE_TOKEN = "123456789:AAHdqTcvCH1vGWJxfSeofSAs0K5PALDsawZ"


def _text(payload: object) -> str:
    return json.dumps(payload, ensure_ascii=False)


def _v1_row(
    payload: object,
    *,
    event_type: str = "email_received",
    payload_json: object = ...,
    ts_utc: float = 1700000000.5,
    account_id: str = "owner@example.com",
    entity_id: str | None = None,
    email_id: int | None = 42,
    schema_version: int = 1,
) -> dict[str, object]:
    text = payload if isinstance(payload, str) or payload is None else _text(payload)
    return {
        "event_type": event_type,
        "ts_utc": ts_utc,
        "account_id": account_id,
        "entity_id": entity_id,
        "email_id": email_id,
        "payload": text,
        "payload_json": text if payload_json is ... else payload_json,
        "schema_version": schema_version,
        "fingerprint": "old-fingerprint",
    }


def _live_email_received(subject: object) -> dict[str, object]:
    return {
        "from_email": "billing@vendor.example",
        "subject": subject,
        "attachments_count": 1,
        "body_chars": 120,
        "word_count": 20,
        "occurred_at_utc": 1700000000.0,
        "thread_key": "thread-1",
        "engine": "priority_v2",
    }


# --- privacy.py additions ------------------------------------------------------


def test_scrub_json_value_handles_any_json_value() -> None:
    assert scrub_json_value(None) is None
    assert scrub_json_value(7) == 7
    assert scrub_json_value(f"/bot{FAKE_TOKEN}/x") == "/bot<redacted>/x"
    assert scrub_json_value(
        [{"subject": "s", "keep": 1}, {"summary": "four"}, "plain"]
    ) == [{"keep": 1}, {"summary_chars": 4}, "plain"]
    nested = {"a": {"body_summary": "b", "list": [{"subject": "c"}]}}
    assert scrub_json_value(nested) == {"a": {"list": [{}]}}
    assert nested["a"]["body_summary"] == "b"  # input untouched


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ({}, False),
        ({"summary_chars": 3, "subject_hash": "ab", "subject_words": 2}, False),
        ({"subject": None}, True),
        ({"x": [{"body_summary": ""}]}, True),
        ([{"deep": {"summary": "s"}}], True),
        ("subject", False),
        (None, False),
    ],
)
def test_contains_raw_text_finds_raw_keys_at_any_depth(value: object, expected: bool) -> None:
    assert contains_raw_text(value) is expected


def test_contains_secret_matches_redact_secrets() -> None:
    assert contains_secret(f"https://api.telegram.org/bot{FAKE_TOKEN}/sendMessage")
    assert contains_secret(f'{{"error": "token {FAKE_TOKEN}"}}')
    assert not contains_secret("bot<redacted> and <redacted-token>")
    assert not contains_secret(None)
    assert not contains_secret(12345)


# --- events_v1 -----------------------------------------------------------------


def test_events_v1_row_scrubbed_like_the_emitter_writes_it() -> None:
    raw = _live_email_received("Invoice 42 is PAID")
    change = scrub_events_v1_row(_v1_row(raw))

    expected_payload = scrub_payload(EventType.EMAIL_RECEIVED, raw)
    emitted = EventV1(
        event_type=EventType.EMAIL_RECEIVED,
        ts_utc=1700000000.5,
        account_id="owner@example.com",
        entity_id=None,
        email_id=42,
        payload=expected_payload,
    )
    assert isinstance(change, EventsV1Change)
    assert change.payload == change.payload_json == _text(expected_payload)
    assert change.fingerprint == fingerprint(emitted)
    assert "Invoice" not in change.payload
    assert json.loads(change.payload)["text_markers"] == ["invoice", "paid"]


@pytest.mark.parametrize(
    ("event_type", "payload"),
    [
        ("email_received", _live_email_received("Счёт №7 оплачен")),
        (
            "email_received",
            {"from_email": "a@vendor.example", "subject": "s", "body_summary": "b c", "attachments_count": 0},
        ),
        (
            "priority_decision_recorded",
            {"priority": "🟡", "confidence": 55, "sender": "a@vendor.example", "subject": "x", "engine": "v2"},
        ),
        ("telegram_failed", {"error": f"/bot{FAKE_TOKEN}/sendMessage", "delivered": False}),
        ("llm_summary_generated", {"summary": "LLM summary of the email", "nested": {"subject": "y"}}),
    ],
)
def test_scrubbed_events_v1_rows_are_fixed_points(event_type: str, payload: dict) -> None:
    change = scrub_events_v1_row(_v1_row(payload, event_type=event_type))
    assert change is not None
    stored = json.loads(change.payload)

    assert stored == scrub_payload(event_type, payload)
    assert not contains_raw_text(stored)
    assert not contains_secret(change.payload)
    rescrubbed = _v1_row(stored, event_type=event_type)
    rescrubbed["fingerprint"] = change.fingerprint
    assert scrub_events_v1_row(rescrubbed) is None


def test_events_v1_row_without_raw_text_or_token_is_left_alone() -> None:
    clean = {"priority": "🔵", "confidence": 90, "sender": "a@vendor.example"}
    assert scrub_events_v1_row(_v1_row(clean, event_type="priority_decision_recorded")) is None
    # Formatting the emitter would not produce stays as stored: no rewrite.
    compact = json.dumps(clean, separators=(",", ":"), ensure_ascii=True)
    assert scrub_events_v1_row(_v1_row(compact, event_type="priority_decision_recorded")) is None
    assert scrub_events_v1_row(_v1_row(None)) is None
    assert scrub_events_v1_row(_v1_row("NaN", event_type="weird")) is None
    assert scrub_events_v1_row(_v1_row({"value": math.nan}, event_type="weird")) is None


def test_events_v1_explicit_payload_json_keeps_its_own_text() -> None:
    # DECISION_TRACE_RECORDED rows carry canonical JSON in payload_json and the
    # fingerprint covers that string: a clean trace is never rewritten.
    trace = json.dumps({"decision_key": "k", "explain_codes": ["A"]}, sort_keys=True, separators=(",", ":"))
    row = _v1_row(
        {"decision_kind": "PRIORITY_HEURISTIC", "trace_schema": "DecisionTraceV1", "trace_version": 1},
        event_type="DECISION_TRACE_RECORDED",
        payload_json=trace,
    )
    assert scrub_events_v1_row(row) is None

    dirty = dict(row, payload_json=json.dumps({"subject": "x", "k": 1}))
    change = scrub_events_v1_row(dirty)
    assert change is not None
    assert change.payload == row["payload"]  # the small payload was clean
    assert json.loads(change.payload_json) == {"k": 1}
    emitted = EventV1(
        event_type=EventType.DECISION_TRACE_RECORDED,
        ts_utc=1700000000.5,
        account_id="owner@example.com",
        entity_id=None,
        email_id=42,
        payload=json.loads(row["payload"]),
        payload_json=change.payload_json,
    )
    assert change.fingerprint == fingerprint(emitted)


def test_events_v1_row_without_payload_json_column_value() -> None:
    raw = {"from_email": "a@vendor.example", "subject": "Hello"}
    change = scrub_events_v1_row(_v1_row(raw, payload_json=None))
    assert change is not None
    assert change.payload_json is None
    assert json.loads(change.payload) == scrub_email_received(raw)


def test_events_v1_non_json_text_is_only_token_masked() -> None:
    row = _v1_row(f"failed: /bot{FAKE_TOKEN}/x", event_type="telegram_failed")
    change = scrub_events_v1_row(row)
    assert change is not None
    assert change.payload == change.payload_json == "failed: /bot<redacted>/x"
    assert scrub_events_v1_row(_v1_row("plain text", event_type="telegram_failed")) is None


# --- legacy events, interaction metadata, error columns ------------------------------


def test_legacy_email_received_row_gets_the_keyed_subject_hash() -> None:
    raw = {
        "account_email": "owner@example.com",
        "from_email": "billing@vendor.example",
        "subject": "Re: Reminder: Invoice 42",
        "mail_type": "PAYMENT_REMINDER",
    }
    new_text = scrub_legacy_event_row("email_received", _text(raw), subject_key=KEY)

    assert new_text == _text(scrub_legacy_payload("email_received", raw, subject_key=KEY))
    assert json.loads(new_text)["subject_hash"] == subject_hash("Reminder: Invoice 42", KEY)
    assert scrub_legacy_event_row("email_received", new_text, subject_key=KEY) is None
    assert scrub_legacy_event_row("email_received", new_text, subject_key=None) is None


def test_legacy_rows_of_other_types() -> None:
    assert json.loads(
        scrub_legacy_event_row("telegram_empty_summary", _text({"summary": "Body"}), subject_key=KEY)
    ) == {"summary_chars": 4}
    assert json.loads(
        scrub_legacy_event_row(
            "document_identity_seen", _text({"document_id": "D", "subject": "S"}), subject_key=KEY
        )
    ) == {"document_id": "D"}
    assert json.loads(
        scrub_legacy_event_row(
            "telegram_delivery_failed", _text({"error": f"/bot{FAKE_TOKEN}/x"}), subject_key=None
        )
    ) == {"error": "/bot<redacted>/x"}
    assert scrub_legacy_event_row("email_processed", _text({"ok": True}), subject_key=KEY) is None


def test_interaction_metadata_drops_the_subject_only() -> None:
    raw = {"email_id": 7, "from_email": "a@vendor.example", "subject": "Hello"}
    new_text = scrub_interaction_metadata(_text(raw))
    assert json.loads(new_text) == {"email_id": 7, "from_email": "a@vendor.example"}
    assert scrub_interaction_metadata(new_text) is None
    assert scrub_interaction_metadata(_text({"response_time_hours": 1.5})) is None
    assert scrub_interaction_metadata(None) is None


def test_error_text_masks_tokens_only() -> None:
    assert scrub_error_text(f"HTTPSConnectionPool: /bot{FAKE_TOKEN}/sendMessage") == (
        "HTTPSConnectionPool: /bot<redacted>/sendMessage"
    )
    assert scrub_error_text("timeout") is None
    assert scrub_error_text(None) is None
    assert scrub_error_text("") is None
