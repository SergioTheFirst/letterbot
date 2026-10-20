"""WP3a step 4: stored error texts never keep a Telegram bot token.

emails.error_last, queue.last_error and telegram_snooze.last_error are written
by the bot_core.storage setters, often with str(exc) of a failed Bot API call,
whose request URL carries the token. Every setter masks it
(observability.redact.redact_secrets); a missing error stays NULL.
"""

from __future__ import annotations

from collections.abc import Callable
from datetime import datetime, timezone
from pathlib import Path

import pytest

from mailbot_v26.bot_core.storage import Storage

FAKE_TOKEN = "123456789:AAHdqTcvCH1vGWJxfSeofSAs0K5PALDsawZ"
TOKEN_SECRET = FAKE_TOKEN.split(":", 1)[1]
ERROR = f"HTTPSConnectionPool: Max retries with url: /bot{FAKE_TOKEN}/sendMessage (bare {FAKE_TOKEN})"
REDACTED = (
    "HTTPSConnectionPool: Max retries with url: /bot<redacted>/sendMessage "
    "(bare <redacted-token>)"
)


@pytest.fixture
def storage(tmp_path: Path):
    store = Storage(tmp_path / "storage.sqlite")
    yield store
    store.close()


def _email(storage: Storage) -> int:
    return storage.upsert_email(
        account_email="owner@example.com",
        uid=1,
        message_id="<1@example.com>",
        from_email="a@vendor.example",
        from_name="A",
        subject="Subject",
        received_at=datetime(2026, 10, 15, tzinfo=timezone.utc).isoformat(),
        attachments_count=0,
    )


def _queue_id(storage: Storage, email_id: int) -> int:
    storage.enqueue_stage(email_id, "TG")
    row = storage.conn.execute(
        "SELECT id FROM queue WHERE email_id = ?", (email_id,)
    ).fetchone()
    return int(row[0])


def _snooze_id(storage: Storage, email_id: int) -> int:
    now = datetime(2026, 10, 15, tzinfo=timezone.utc).isoformat()
    with storage.conn:
        cursor = storage.conn.execute(
            "INSERT INTO telegram_snooze (email_id, deliver_at_utc, reminder_text, "
            "created_at, updated_at) VALUES (?, ?, 'Reminder', ?, ?)",
            (email_id, now, now, now),
        )
    return int(cursor.lastrowid)


def _email_error(storage: Storage, email_id: int) -> object:
    return storage.conn.execute(
        "SELECT error_last FROM emails WHERE id = ?", (email_id,)
    ).fetchone()[0]


def _queue_error(storage: Storage, queue_id: int) -> object:
    return storage.conn.execute(
        "SELECT last_error FROM queue WHERE id = ?", (queue_id,)
    ).fetchone()[0]


def _snooze_error(storage: Storage, snooze_id: int) -> object:
    return storage.conn.execute(
        "SELECT last_error FROM telegram_snooze WHERE id = ?", (snooze_id,)
    ).fetchone()[0]


_EMAIL_SETTERS: dict[str, Callable[[Storage, int, str], None]] = {
    "set_email_error": lambda s, email_id, error: s.set_email_error(email_id, error),
    "set_email_delivery_failed": lambda s, email_id, error: s.set_email_delivery_failed(
        email_id, error
    ),
    "set_email_delivery_unknown": lambda s, email_id, error: s.set_email_delivery_unknown(
        email_id, error
    ),
}


@pytest.mark.parametrize("setter", sorted(_EMAIL_SETTERS))
def test_email_error_setters_mask_the_token(storage: Storage, setter: str) -> None:
    email_id = _email(storage)

    _EMAIL_SETTERS[setter](storage, email_id, ERROR)

    assert _email_error(storage, email_id) == REDACTED


def test_dead_letter_masks_the_token(storage: Storage) -> None:
    email_id = _email(storage)
    queue_id = _queue_id(storage, email_id)

    storage.dead_letter_queue_item(queue_id, email_id, ERROR)

    assert _email_error(storage, email_id) == REDACTED


def test_queue_error_setters_mask_the_token(storage: Storage) -> None:
    email_id = _email(storage)
    queue_id = _queue_id(storage, email_id)

    storage.mark_error(queue_id, ERROR, 30)
    assert _queue_error(storage, queue_id) == REDACTED

    storage.defer_queue_item(queue_id, f"deferred {FAKE_TOKEN}", 30)
    assert _queue_error(storage, queue_id) == "deferred <redacted-token>"


def test_snooze_retry_masks_the_token(storage: Storage) -> None:
    email_id = _email(storage)
    snooze_id = _snooze_id(storage, email_id)

    storage.reschedule_snooze_retry(
        snooze_id=snooze_id,
        next_deliver_at_utc=datetime(2026, 10, 16, tzinfo=timezone.utc).isoformat(),
        attempts=1,
        error=ERROR,
    )

    assert _snooze_error(storage, snooze_id) == REDACTED


def test_error_texts_without_a_token_are_stored_unchanged(storage: Storage) -> None:
    email_id = _email(storage)
    queue_id = _queue_id(storage, email_id)

    storage.mark_error(queue_id, "parse boom", 30)
    storage.set_email_error(email_id, None)  # type: ignore[arg-type]

    assert _queue_error(storage, queue_id) == "parse boom"
    assert _email_error(storage, email_id) is None
