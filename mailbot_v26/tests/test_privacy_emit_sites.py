"""WP3a step 4: process_message stores no raw email text or bot token in event stores.

A canary subject, body and summary go through the real pipeline
(processor.process_message on a temporary database). None of them may reach
events_v1 (payload and payload_json), the legacy ``events`` table,
interaction_events.metadata or decision_traces.prompt_full. Every stored
payload is a fixed point of the events.privacy scrub, and EMAIL_RECEIVED is
exactly the scrub of the payload older releases stored for the same email, so
readers see the same facts (see test_privacy_emitters.py for R1-R4).

A bot token inside a Telegram delivery error is masked in both event stores
and in the log records of that failure.
"""

from __future__ import annotations

import json
import sqlite3
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace

import pytest

from mailbot_v26.events.contract import EventType
from mailbot_v26.events.privacy import (
    scrub_email_received,
    scrub_legacy_payload,
    scrub_payload,
    subject_hash,
    subject_words,
    text_markers,
)
from mailbot_v26.pipeline import processor
from mailbot_v26.storage.privacy_key import ensure_subject_key
from mailbot_v26.system_health import system_health
from mailbot_v26.worker.telegram_sender import DeliveryResult

ACCOUNT = "owner@example.com"
SENDER = "billing@vendor.example"
CANARY = "kanareika"
CANARY_SUBJECT = f"Invoice 4711 paid {CANARY}-subject"
CANARY_BODY = (
    f"Здравствуйте! Счёт № 4711 на сумму 15 000 руб. приложен. {CANARY}-body "
    "Оплатите, пожалуйста, до пятницы."
)
# Too short to be a meaningful summary: the telegram_empty_summary event fires.
CANARY_SUMMARY = CANARY
LLM_RESPONSE = '{"output":"ok"}'
FAKE_TOKEN = "123456789:AAHdqTcvCH1vGWJxfSeofSAs0K5PALDsawZ"
TOKEN_SECRET = FAKE_TOKEN.split(":", 1)[1]
BOT_URL = f"https://api.telegram.org/bot{FAKE_TOKEN}/sendMessage"
_RECEIVED_AT = datetime(2026, 10, 15, 9, 30, tzinfo=timezone.utc)


def _llm_result() -> SimpleNamespace:
    return SimpleNamespace(
        priority="🟡",
        action_line="Оплатить счёт",
        body_summary=CANARY_SUMMARY,
        attachment_summaries=[],
        llm_provider="cloudflare",
        llm_model="test-model",
        prompt_full=f"Subject: {CANARY_SUBJECT}\nBody: {CANARY_BODY}",
        prompt_vars={"subject": CANARY_SUBJECT},
        crm_context={},
        llm_request="{}",
        llm_response=LLM_RESPONSE,
    )


@pytest.fixture
def pipeline_db(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    """Processor singletons on a temp DB with its subject key, as the worker runs."""
    system_health.reset()
    db_path = tmp_path / "pipeline.sqlite"
    processor.configure_processor_db_path(db_path)
    key = ensure_subject_key(db_path)
    assert key
    monkeypatch.setattr(processor, "run_llm_stage", lambda **_kwargs: _llm_result())
    monkeypatch.setattr(
        processor,
        "feature_flags",
        SimpleNamespace(
            ENABLE_AUTO_PRIORITY=False,
            ENABLE_AUTO_ACTIONS=False,
            AUTO_ACTION_CONFIDENCE_THRESHOLD=0.75,
            ENABLE_SHADOW_PERSISTENCE=False,
            ENABLE_PREVIEW_ACTIONS=False,
        ),
    )
    monkeypatch.setattr(
        processor.shadow_priority_engine,
        "compute",
        lambda llm_priority, from_email: (llm_priority, None),
    )
    monkeypatch.setattr(
        processor.shadow_action_engine,
        "compute",
        lambda account_email, from_email: [],
    )
    yield db_path, key
    system_health.reset()


def _process(message_id: int = 501) -> None:
    processor.process_message(
        account_email=ACCOUNT,
        message_id=message_id,
        from_email=SENDER,
        subject=CANARY_SUBJECT,
        received_at=_RECEIVED_AT,
        body_text=CANARY_BODY,
        attachments=[],
        telegram_chat_id="chat",
    )


def _rows(db_path: Path, query: str) -> list[dict[str, object]]:
    with closing(sqlite3.connect(db_path)) as conn:
        conn.row_factory = sqlite3.Row
        return [dict(row) for row in conn.execute(query)]


def _event_store_rows(db_path: Path) -> dict[str, list[dict[str, object]]]:
    return {
        "events_v1": _rows(
            db_path,
            "SELECT event_type, payload, payload_json FROM events_v1 ORDER BY id",
        ),
        "events": _rows(db_path, "SELECT type, payload FROM events ORDER BY rowid"),
        "interaction_events": _rows(
            db_path,
            "SELECT event_type, metadata FROM interaction_events ORDER BY rowid",
        ),
        # response_full is kept on purpose (integrator decision D1).
        "decision_traces": _rows(
            db_path, "SELECT prompt_full, response_full FROM decision_traces"
        ),
    }


def _canary_hits(stores: dict[str, list[dict[str, object]]]) -> list[str]:
    hits: list[str] = []
    for store, rows in stores.items():
        for row in rows:
            for column, value in row.items():
                if store == "decision_traces" and column == "response_full":
                    continue
                text = str(value or "").lower()
                if CANARY in text or TOKEN_SECRET.lower() in text:
                    hits.append(f"{store}.{column}: {value}")
    return hits


def _of_type(rows: list[dict[str, object]], column: str, value: str) -> list[dict[str, object]]:
    return [row for row in rows if row[column] == value]


def _scrubbed_at_choke_point(caplog: pytest.LogCaptureFixture) -> list[str]:
    return [
        record.getMessage()
        for record in caplog.records
        if "event_payload_scrubbed" in record.getMessage()
    ]


def test_canary_text_never_reaches_an_event_store(
    pipeline_db, monkeypatch, caplog
) -> None:
    db_path, _key = pipeline_db
    monkeypatch.setattr(processor, "enqueue_tg", lambda **_kwargs: None)

    with caplog.at_level("WARNING"):
        _process()

    stores = _event_store_rows(db_path)
    hits = _canary_hits(stores)
    assert not hits, "\n".join(hits)
    for store in ("events_v1", "events", "interaction_events", "decision_traces"):
        assert stores[store], f"{store} got no rows: the canary run covers nothing"
    # Every emit site already passes a clean payload: the choke points only
    # back them up (the legacy email_received subject hash is their contract).
    assert _scrubbed_at_choke_point(caplog) == []


def test_event_payloads_carry_derived_facts_only(pipeline_db, monkeypatch) -> None:
    db_path, key = pipeline_db
    monkeypatch.setattr(processor, "enqueue_tg", lambda **_kwargs: None)

    _process()

    stores = _event_store_rows(db_path)
    v1_rows = stores["events_v1"]
    for row in v1_rows:
        payload = json.loads(str(row["payload"]))
        assert scrub_payload(str(row["event_type"]), payload) == payload
        assert json.loads(str(row["payload_json"])) == scrub_payload(
            str(row["event_type"]), json.loads(str(row["payload_json"]))
        )

    (received,) = _of_type(v1_rows, "event_type", EventType.EMAIL_RECEIVED.value)
    stored = json.loads(str(received["payload"]))
    assert list(stored) == [
        "from_email",
        "attachments_count",
        "body_chars",
        "word_count",
        "occurred_at_utc",
        "thread_key",
        "engine",
        "subject_words",
        "text_markers",
    ]
    assert stored["subject_words"] == subject_words(CANARY_SUBJECT)
    assert stored["text_markers"] == text_markers(CANARY_SUBJECT) == ["invoice", "paid"]
    # The payload releases before WP3a stored for this email scrubs to the same
    # text, so the scrub migration leaves new rows alone and readers agree.
    old_format = {
        "from_email": SENDER,
        "subject": CANARY_SUBJECT,
        **{
            name: stored[name]
            for name in (
                "attachments_count",
                "body_chars",
                "word_count",
                "occurred_at_utc",
                "thread_key",
                "engine",
            )
        },
    }
    assert received["payload"] == json.dumps(
        scrub_email_received(old_format), ensure_ascii=False
    )

    (decision,) = _of_type(
        v1_rows, "event_type", EventType.PRIORITY_DECISION_RECORDED.value
    )
    assert list(json.loads(str(decision["payload"]))) == [
        "priority",
        "confidence",
        "sender",
        "engine",
    ]

    legacy = stores["events"]
    for row in legacy:
        payload = json.loads(str(row["payload"]))
        assert scrub_legacy_payload(str(row["type"]), payload, subject_key=key) == payload
    (legacy_received,) = _of_type(legacy, "type", "email_received")
    legacy_payload = json.loads(str(legacy_received["payload"]))
    assert "subject" not in legacy_payload
    assert legacy_payload["subject_hash"] == subject_hash(CANARY_SUBJECT, key)
    (document,) = _of_type(legacy, "type", "document_identity_seen")
    assert "subject" not in json.loads(str(document["payload"]))

    (interaction,) = _of_type(stores["interaction_events"], "event_type", "email_received")
    assert json.loads(str(interaction["metadata"])) == {
        "email_id": 501,
        "from_email": SENDER,
    }

    assert stores["decision_traces"] == [
        {"prompt_full": "", "response_full": LLM_RESPONSE}
    ]


def test_empty_summary_event_stores_only_the_summary_length(pipeline_db) -> None:
    db_path, _key = pipeline_db
    context = processor.TelegramBuildContext(
        email_id=503,
        received_at=_RECEIVED_AT,
        priority="🟡",
        from_email=SENDER,
        subject=CANARY_SUBJECT,
        action_line="Ответить",
        mail_type="",
        body_summary=CANARY_SUMMARY,
        body_text=CANARY_BODY,
        attachment_summary="",
        attachment_details=[],
        attachment_files=[],
        attachments_count=0,
        extracted_text_len=len(CANARY_BODY),
        llm_failed=False,
        signal_invalid=False,
        insights=[],
        insight_digest=None,
        commitments_present=False,
        metadata={"account_email": ACCOUNT},
    )

    processor.build_telegram_payload(context)

    stores = _event_store_rows(db_path)
    hits = _canary_hits(stores)
    assert not hits, "\n".join(hits)
    (empty_summary,) = _of_type(stores["events"], "type", "telegram_empty_summary")
    assert json.loads(str(empty_summary["payload"])) == {
        "summary_chars": len(CANARY_SUMMARY)
    }


def test_bot_token_in_a_delivery_error_is_masked_in_events_and_logs(
    pipeline_db, monkeypatch, caplog
) -> None:
    db_path, _key = pipeline_db
    monkeypatch.setattr(
        processor,
        "enqueue_tg",
        lambda **_kwargs: DeliveryResult(
            delivered=False,
            retryable=True,
            error=f"HTTPSConnectionPool: Max retries exceeded with url: {BOT_URL}",
            status_code=502,
        ),
    )

    with caplog.at_level("INFO"), pytest.raises(RuntimeError):
        _process(message_id=502)

    stores = _event_store_rows(db_path)
    hits = _canary_hits(stores)
    assert not hits, "\n".join(hits)
    (failed,) = _of_type(stores["events_v1"], "event_type", EventType.TELEGRAM_FAILED.value)
    assert "bot<redacted>" in str(failed["payload"])
    (legacy_failed,) = _of_type(stores["events"], "type", "telegram_delivery_failed")
    assert "bot<redacted>" in str(legacy_failed["payload"])
    messages = [record.getMessage() for record in caplog.records]
    assert any("processing_error" in message for message in messages)
    assert [message for message in messages if TOKEN_SECRET in message] == []
    # Masked at the site already, not only by the emitters' choke points.
    assert _scrubbed_at_choke_point(caplog) == []
