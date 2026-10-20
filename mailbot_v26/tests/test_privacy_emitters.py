"""WP3a step 4: both event emitters store privacy-scrubbed payloads.

CONSTITUTION VII: events never store a raw email subject, body or summary, and
no Telegram bot token. The two choke points put every payload through the
events.privacy scrub before it is stored (for events_v1 also before the
fingerprint is computed):

- events/emitter.EventEmitter.emit: events_v1, both payload columns;
- observability/event_emitter.EventEmitter.emit: the legacy ``events`` table,
  where ``email_received`` keeps its subject only as the keyed ``subject_hash``.

So every stored payload is a fixed point of the scrub (what the scrub
migration verifies), and the payload an older release stored raw scrubs to
exactly what the emitters store now: readers R1-R4 give the same answers on
re-emitted rows as on the raw ones.
"""

from __future__ import annotations

import json
import logging
import sqlite3
from contextlib import closing
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

from mailbot_v26.events.contract import EventType, EventV1, fingerprint
from mailbot_v26.events.emitter import EventEmitter as ContractEventEmitter
from mailbot_v26.events.privacy import (
    scrub_email_received,
    scrub_legacy_payload,
    scrub_payload,
    subject_hash,
)
from mailbot_v26.observability import event_emitter as legacy_module
from mailbot_v26.observability.decision_trace_v1 import (
    DecisionTraceV1,
    to_canonical_json,
)
from mailbot_v26.observability.event_emitter import EventEmitter as LegacyEventEmitter
from mailbot_v26.pipeline import processor
from mailbot_v26.storage.privacy_key import subject_key_path
from mailbot_v26.tests.test_privacy_reader_characterization import (
    _NOW,
    _OTHER_SENDER,
    _SENDER,
    _SUBJECT,
    _SUBJECT_KEY_HEX,
    ACCOUNT,
    _insert_baseline_chain,
    _insert_legacy_email_received,
    _new_db,
    _relationship_db,
    _reminder_chain_detail,
)
from mailbot_v26.tests.test_privacy_readers_derived import (
    _attention_db,
    _attention_views,
    _relationship_views,
    _trust_scores,
    _uncertainty_db,
    _uncertainty_views,
)

# A made-up token in the shape of a real one (bot id : secret).
FAKE_TOKEN = "123456789:AAHdqTcvCH1vGWJxfSeofSAs0K5PALDsawZ"
TOKEN_SECRET = FAKE_TOKEN.split(":", 1)[1]
BOT_URL = f"https://api.telegram.org/bot{FAKE_TOKEN}/sendMessage"
REDACTED_URL = "https://api.telegram.org/bot<redacted>/sendMessage"
CANARY = "kanareika"
CANARY_SUBJECT = f"Invoice 4711 paid {CANARY}-subject"
KEY = bytes.fromhex(_SUBJECT_KEY_HEX)
_TS = datetime(2026, 10, 15, 9, 0, tzinfo=timezone.utc).timestamp()


def _event(
    event_type: EventType,
    payload: dict[str, object],
    *,
    ts_utc: float = _TS,
    email_id: int | None = 7,
    payload_json: str | None = None,
) -> EventV1:
    return EventV1(
        event_type=event_type,
        ts_utc=ts_utc,
        account_id=ACCOUNT,
        entity_id=None,
        email_id=email_id,
        payload=payload,
        payload_json=payload_json,
    )


def _v1_rows(db_path: Path) -> list[dict[str, object]]:
    with closing(sqlite3.connect(db_path)) as conn:
        conn.row_factory = sqlite3.Row
        return [
            dict(row)
            for row in conn.execute(
                "SELECT event_type, payload, payload_json, fingerprint FROM events_v1 ORDER BY id"
            )
        ]


def _legacy_rows(db_path: Path) -> list[dict[str, object]]:
    with closing(sqlite3.connect(db_path)) as conn:
        conn.row_factory = sqlite3.Row
        return [
            dict(row)
            for row in conn.execute(
                "SELECT type, timestamp, email_id, payload FROM events ORDER BY rowid"
            )
        ]


def _stored_text(rows: list[dict[str, object]]) -> str:
    return "\n".join(
        str(value) for row in rows for value in row.values() if value is not None
    )


def _write_key(db_path: Path) -> None:
    subject_key_path(db_path).write_text(_SUBJECT_KEY_HEX + "\n", encoding="ascii")


def _messages(caplog: pytest.LogCaptureFixture, marker: str) -> list[str]:
    return [
        record.getMessage()
        for record in caplog.records
        if marker in record.getMessage()
    ]


# --- events_v1 choke point --------------------------------------------------


def test_v1_emit_stores_the_scrubbed_payload_in_both_columns(tmp_path: Path) -> None:
    db_path = tmp_path / "events.sqlite"
    emitter = ContractEventEmitter(db_path)
    received = {
        "from_email": "a@vendor.example",
        "subject": CANARY_SUBJECT,
        "body_summary": f"Summary words {CANARY}",
        "attachments_count": 0,
    }
    failed = {"delivered": False, "error": f"POST {BOT_URL} failed: 502"}

    assert emitter.emit(_event(EventType.EMAIL_RECEIVED, received))
    assert emitter.emit(_event(EventType.TELEGRAM_FAILED, failed, ts_utc=_TS + 1))

    rows = _v1_rows(db_path)
    assert [row["payload"] for row in rows] == [row["payload_json"] for row in rows]
    # Same text the events backfill and the scrub migration store.
    assert rows[0]["payload"] == json.dumps(
        scrub_email_received(received), ensure_ascii=False
    )
    assert json.loads(str(rows[1]["payload"])) == {
        "delivered": False,
        "error": f"POST {REDACTED_URL} failed: 502",
    }
    stored = _stored_text(rows)
    assert CANARY not in stored
    assert TOKEN_SECRET not in stored


_V1_PAYLOADS: list[tuple[EventType, dict[str, object]]] = [
    (
        EventType.EMAIL_RECEIVED,
        {
            "from_email": "a@vendor.example",
            "subject": CANARY_SUBJECT,
            "attachments_count": 0,
            "body_chars": 42,
            "word_count": 7,
            "occurred_at_utc": _TS,
            "thread_key": "0123456789abcdef",
            "engine": "priority_v2",
        },
    ),
    (
        EventType.PRIORITY_DECISION_RECORDED,
        {
            "priority": "🟡",
            "confidence": 40,
            "sender": "a@vendor.example",
            "subject": CANARY_SUBJECT,
            "engine": "priority_v2",
        },
    ),
    (EventType.TELEGRAM_FAILED, {"error": BOT_URL, "delivered": False}),
    (
        EventType.IMAP_HEALTH,
        {
            "subtype": "processing_failure",
            "detail": f"TG failed: {FAKE_TOKEN}",
            "stage": "TG",
            "error": f"bad url {BOT_URL}",
        },
    ),
    (
        EventType.COMMITMENT_CREATED,
        {"commitment_text": "Пришлю акт до пятницы", "from_email": "a@vendor.example"},
    ),
    (
        EventType.DELIVERY_POLICY_APPLIED,
        {"mode": "IMMEDIATE", "reason_codes": ("A", "B"), "sources": ["subject"]},
    ),
]


def test_v1_every_stored_payload_is_a_fixed_point_of_the_scrub(tmp_path: Path) -> None:
    db_path = tmp_path / "events.sqlite"
    emitter = ContractEventEmitter(db_path)
    for offset, (event_type, payload) in enumerate(_V1_PAYLOADS):
        assert emitter.emit(_event(event_type, payload, ts_utc=_TS + offset))

    rows = _v1_rows(db_path)
    assert len(rows) == len(_V1_PAYLOADS)
    for row, (event_type, payload) in zip(rows, _V1_PAYLOADS):
        stored = json.loads(str(row["payload"]))
        assert stored == scrub_payload(event_type, payload)
        assert scrub_payload(str(row["event_type"]), stored) == stored
        assert json.loads(str(row["payload_json"])) == stored
    stored_text = _stored_text(rows)
    assert CANARY not in stored_text
    assert TOKEN_SECRET not in stored_text
    # Kept on purpose (integrator decision D2): commitments are supporting facts.
    assert "Пришлю акт до пятницы" in stored_text


def test_v1_fingerprint_is_computed_from_the_stored_payload(tmp_path: Path) -> None:
    db_path = tmp_path / "events.sqlite"
    emitter = ContractEventEmitter(db_path)
    raw = _event(EventType.PRIORITY_DECISION_RECORDED, dict(_V1_PAYLOADS[1][1]))
    stored_event = replace(raw, payload=scrub_payload(raw.event_type, raw.payload))

    assert emitter.emit(raw) is True

    rows = _v1_rows(db_path)
    assert [row["fingerprint"] for row in rows] == [fingerprint(stored_event)]
    assert fingerprint(stored_event) != fingerprint(raw)
    # Exact re-emits are still deduplicated, raw or already scrubbed.
    assert emitter.emit(raw) is False
    assert emitter.emit(stored_event) is False
    assert len(_v1_rows(db_path)) == 1


def test_v1_clean_payloads_keep_their_text_and_fingerprint(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    db_path = tmp_path / "events.sqlite"
    emitter = ContractEventEmitter(db_path)
    trace = DecisionTraceV1(
        decision_key="0123456789abcdef0123",
        decision_kind="LLM_GATE",
        anchor_ts_utc=_TS,
        signals_evaluated=["TOP_PERCENTILE_CANDIDATE"],
        signals_fired=[],
        evidence={"matched": 0, "total": 1},
        model_fingerprint="f" * 64,
        explain_codes=[],
    )
    canonical = to_canonical_json(trace)
    trace_event = _event(
        EventType.DECISION_TRACE_RECORDED,
        {"decision_kind": "LLM_GATE", "trace_schema": "DecisionTraceV1", "trace_version": 1},
        payload_json=canonical,
    )
    gate_event = _event(
        EventType.GATE_FLIPPED,
        {"feature_name": "llm", "old_mode": "premium", "reason_codes": ("A", "B")},
        ts_utc=_TS + 1,
    )

    with caplog.at_level(logging.WARNING):
        assert emitter.emit(trace_event)
        assert emitter.emit(gate_event)

    rows = _v1_rows(db_path)
    # The canonical trace text survives byte for byte, so the decision-trace
    # emitter's existence check (fingerprint of the event it holds) still works.
    assert rows[0]["payload_json"] == canonical
    assert [row["fingerprint"] for row in rows] == [
        fingerprint(trace_event),
        fingerprint(gate_event),
    ]
    assert _messages(caplog, "event_payload_scrubbed") == []


def test_v1_explicit_payload_json_is_scrubbed_too(tmp_path: Path) -> None:
    db_path = tmp_path / "events.sqlite"
    emitter = ContractEventEmitter(db_path)
    structured = _event(
        EventType.TELEGRAM_FAILED,
        {"delivered": False},
        payload_json=json.dumps({"error": f"GET {BOT_URL}", "subject": CANARY_SUBJECT}),
    )
    unstructured = _event(
        EventType.TELEGRAM_FAILED,
        {"delivered": False},
        ts_utc=_TS + 1,
        payload_json=f"not json {FAKE_TOKEN}",
    )

    assert emitter.emit(structured)
    assert emitter.emit(unstructured)

    rows = _v1_rows(db_path)
    assert json.loads(str(rows[0]["payload_json"])) == {"error": f"GET {REDACTED_URL}"}
    assert rows[1]["payload_json"] == "not json <redacted-token>"
    assert rows[0]["fingerprint"] == fingerprint(
        replace(structured, payload_json=str(rows[0]["payload_json"]))
    )
    stored_text = _stored_text(rows)
    assert CANARY not in stored_text
    assert TOKEN_SECRET not in stored_text


def test_v1_scrubbing_at_the_choke_point_is_logged_without_raw_text(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    db_path = tmp_path / "events.sqlite"
    emitter = ContractEventEmitter(db_path)

    with caplog.at_level(logging.INFO):
        emitter.emit(_event(EventType.PRIORITY_DECISION_RECORDED, dict(_V1_PAYLOADS[1][1])))
        emitter.emit(_event(EventType.TELEGRAM_FAILED, {"error": BOT_URL}, ts_utc=_TS + 1))

    scrubbed = _messages(caplog, "event_payload_scrubbed")
    assert len(scrubbed) == 2
    assert "priority_decision_recorded" in scrubbed[0] and "subject" in scrubbed[0]
    assert "telegram_failed" in scrubbed[1]
    every_message = "\n".join(record.getMessage() for record in caplog.records)
    assert CANARY not in every_message
    assert TOKEN_SECRET not in every_message


# --- legacy events choke point ----------------------------------------------


def _legacy_received(subject: object = "RE: Reminder: Invoice 42") -> dict[str, object]:
    return {
        "account_email": ACCOUNT,
        "from_email": _SENDER,
        "subject": subject,
        "mail_type": "PAYMENT_REMINDER",
        "mail_type_reasons": ["mt.base=PAYMENT_REMINDER"],
    }


def test_legacy_email_received_stores_the_keyed_subject_hash(tmp_path: Path) -> None:
    db_path = tmp_path / "legacy.sqlite"
    _write_key(db_path)
    emitter = LegacyEventEmitter(db_path)
    raw = _legacy_received()

    emitter.emit(type="email_received", timestamp=_NOW, email_id=7, payload=raw)

    stored = json.loads(str(_legacy_rows(db_path)[0]["payload"]))
    assert stored == scrub_legacy_payload("email_received", raw, subject_key=KEY)
    assert list(stored) == [
        "account_email",
        "from_email",
        "mail_type",
        "mail_type_reasons",
        "subject_hash",
    ]
    assert stored["subject_hash"] == subject_hash(raw["subject"], KEY)
    assert raw["subject"] == "RE: Reminder: Invoice 42"  # caller's dict untouched


def test_legacy_subject_key_is_read_once_and_never_created(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    db_path = tmp_path / "legacy.sqlite"
    loads: list[Path] = []
    real_load = legacy_module.load_subject_key

    def counting_load(path: Path | str) -> bytes | None:
        loads.append(Path(path))
        return real_load(path)

    monkeypatch.setattr(legacy_module, "load_subject_key", counting_load)
    emitter = LegacyEventEmitter(db_path)

    emitter.emit(type="telegram_delivery_sla", payload={"edit_applied": False})
    emitter.emit(type="email_received", payload=_legacy_received())
    emitter.emit(type="email_received", payload=_legacy_received("Second"))

    assert loads == [db_path]
    assert not subject_key_path(db_path).exists()


def test_legacy_missing_key_is_logged_once_and_no_hash_is_stored(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    db_path = tmp_path / "legacy.sqlite"
    emitter = LegacyEventEmitter(db_path)

    with caplog.at_level(logging.WARNING):
        emitter.emit(type="email_received", payload=_legacy_received(CANARY_SUBJECT))
        emitter.emit(type="email_received", payload=_legacy_received("Second"))

    payloads = [json.loads(str(row["payload"])) for row in _legacy_rows(db_path)]
    assert payloads == [
        scrub_legacy_payload("email_received", _legacy_received(), subject_key=None)
    ] * 2
    assert all("subject" not in p and "subject_hash" not in p for p in payloads)
    assert len(_messages(caplog, "subject_hash_key_unavailable")) == 1
    assert CANARY not in "\n".join(record.getMessage() for record in caplog.records)


def test_legacy_emit_scrubs_every_type_and_masks_tokens(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    db_path = tmp_path / "legacy.sqlite"
    _write_key(db_path)
    emitter = LegacyEventEmitter(db_path)
    emitted: list[tuple[str, dict[str, object]]] = [
        ("email_received", _legacy_received(CANARY_SUBJECT)),
        (
            "document_identity_seen",
            {
                "account_email": ACCOUNT,
                "document_id": "doc-1",
                "status": "DOCUMENT_NEW",
                "sender_email": _SENDER,
                "subject": CANARY_SUBJECT,
                "context": "NEW_MESSAGE",
            },
        ),
        ("telegram_empty_summary", {"summary": f"{CANARY} summary"}),
        ("telegram_delivery_failed", {"error": f"POST {BOT_URL}"}),
        ("telegram_delivery_retry", {"attempt": 1, "error": f"token {FAKE_TOKEN}"}),
        ("commitment_created", {"commitment_text": "Пришлю акт до пятницы"}),
    ]

    with caplog.at_level(logging.WARNING):
        for event_type, payload in emitted:
            emitter.emit(type=event_type, timestamp=_NOW, email_id=7, payload=payload)

    rows = _legacy_rows(db_path)
    stored = [json.loads(str(row["payload"])) for row in rows]
    assert stored == [
        scrub_legacy_payload(event_type, payload, subject_key=KEY)
        for event_type, payload in emitted
    ]
    assert stored[1] == {
        "account_email": ACCOUNT,
        "document_id": "doc-1",
        "status": "DOCUMENT_NEW",
        "sender_email": _SENDER,
        "context": "NEW_MESSAGE",
    }
    assert stored[2] == {"summary_chars": len(f"{CANARY} summary")}
    assert stored[3] == {"error": f"POST {REDACTED_URL}"}
    assert stored[4] == {"attempt": 1, "error": "token <redacted-token>"}
    for row, payload in zip(rows, stored):
        assert scrub_legacy_payload(str(row["type"]), payload, subject_key=KEY) == payload
    stored_text = _stored_text(rows)
    assert CANARY not in stored_text
    assert TOKEN_SECRET not in stored_text
    # The keyed hash of email_received is the documented contract, not a warning;
    # every other type shown here reached the choke point unscrubbed.
    warnings = _messages(caplog, "event_payload_scrubbed")
    assert [w for w in warnings if "email_received" in w] == []
    assert len(warnings) == 4
    every_message = "\n".join(record.getMessage() for record in caplog.records)
    assert CANARY not in every_message
    assert TOKEN_SECRET not in every_message


def test_document_identity_reader_never_needed_the_subject(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    db_path = tmp_path / "legacy.sqlite"
    emitter = LegacyEventEmitter(db_path)
    emitter.emit(
        type="document_identity_seen",
        timestamp=_NOW,
        email_id=11,
        payload={
            "account_email": ACCOUNT,
            "document_id": "doc-1",
            "status": "DOCUMENT_NEW",
            "subject": CANARY_SUBJECT,
        },
    )
    monkeypatch.setattr(processor, "DB_PATH", db_path)

    found = processor._find_duplicate_document_event(
        account_email=ACCOUNT, document_id="doc-1", current_email_id=12
    )

    assert found is not None and found["email_id"] == "11"


# --- readers on re-emitted rows -----------------------------------------------


def _reemit_legacy(db_path: Path) -> None:
    """Delete the legacy rows and write them again through the emitter."""
    with closing(sqlite3.connect(db_path)) as conn:
        rows = conn.execute(
            "SELECT type, timestamp, entity_id, email_id, payload FROM events ORDER BY rowid"
        ).fetchall()
        conn.execute("DELETE FROM events")
        conn.commit()
    assert rows
    emitter = LegacyEventEmitter(db_path)
    for event_type, timestamp, entity_id, email_id, payload in rows:
        emitter.emit(
            type=event_type,
            timestamp=timestamp,
            entity_id=entity_id,
            email_id=email_id,
            payload=json.loads(payload),
        )


def _reemit_v1(db_path: Path) -> None:
    """Delete the events_v1 rows and write them again through the emitter."""
    with closing(sqlite3.connect(db_path)) as conn:
        rows = conn.execute(
            "SELECT event_type, ts_utc, account_id, entity_id, email_id, "
            "COALESCE(payload_json, payload), schema_version FROM events_v1 ORDER BY id"
        ).fetchall()
        conn.execute("DELETE FROM events_v1")
        conn.commit()
    assert rows
    emitter = ContractEventEmitter(db_path)
    for event_type, ts_utc, account_id, entity_id, email_id, payload, version in rows:
        assert emitter.emit(
            EventV1(
                event_type=EventType(event_type),
                ts_utc=ts_utc,
                account_id=account_id,
                entity_id=entity_id,
                email_id=email_id,
                payload=json.loads(payload),
                schema_version=version,
            )
        )


def _assert_no_raw_text(db_path: Path) -> None:
    rows = _v1_rows(db_path) + _legacy_rows(db_path)
    for row in rows:
        payload = json.loads(str(row["payload"]))
        assert not {"subject", "body_summary", "summary"} & set(payload)


@pytest.mark.parametrize(
    ("candidate", "expected_chain"),
    [
        ({"from_email": _OTHER_SENDER, "subject": "RE:   reminder:   INVOICE 42 "}, "3"),
        ({"from_email": _OTHER_SENDER, "subject": "Fwd: Re: Reminder: Invoice 42"}, "2"),
        ({"from_email": _OTHER_SENDER, "subject": "Another subject"}, "2"),
        ({"from_email": _OTHER_SENDER, "subject": ""}, "2"),
        ({"from_email": _OTHER_SENDER}, "2"),
        ({"from_email": "BILLING@Vendor.Example", "subject": "Unrelated"}, "3"),
    ],
)
def test_r1_reemitted_legacy_rows_give_the_same_reminder_chains(
    tmp_path: Path, candidate: dict[str, object], expected_chain: str
) -> None:
    db_path = _new_db(tmp_path, with_subject_key=True)
    with closing(sqlite3.connect(db_path)) as conn:
        _insert_baseline_chain(conn)
        _insert_legacy_email_received(
            conn,
            ts=_NOW - timedelta(days=3),
            payload={"account_email": ACCOUNT, "mail_type": "PAYMENT_REMINDER", **candidate},
        )
        conn.commit()
    before = _reminder_chain_detail(db_path, subject=_SUBJECT, from_email=_SENDER)

    _reemit_legacy(db_path)

    _assert_no_raw_text(db_path)
    assert before == expected_chain
    assert _reminder_chain_detail(db_path, subject=_SUBJECT, from_email=_SENDER) == before


def test_r2_reemitted_priority_decisions_list_the_same_items(tmp_path: Path) -> None:
    db_path = _uncertainty_db(tmp_path)
    before = _uncertainty_views(db_path)

    _reemit_v1(db_path)

    _assert_no_raw_text(db_path)
    assert _uncertainty_views(db_path) == before
    assert before[0]


def test_r3_reemitted_email_received_rows_give_the_same_word_counts(tmp_path: Path) -> None:
    db_path = _attention_db(tmp_path)
    before = _attention_views(db_path)

    _reemit_v1(db_path)

    _assert_no_raw_text(db_path)
    assert _attention_views(db_path) == before
    assert before[0]


def test_r4_reemitted_rows_keep_sender_profiles_and_trust_scores(tmp_path: Path) -> None:
    db_path = _relationship_db(tmp_path)
    before = _relationship_views(db_path)

    _reemit_v1(db_path)

    _assert_no_raw_text(db_path)
    assert _relationship_views(db_path) == before
    assert _trust_scores(db_path) == {
        "accounts@vendor.example": 2,
        "paid-invoices@billing.example": 2,
        "late@vendor.example": 0,
    }
