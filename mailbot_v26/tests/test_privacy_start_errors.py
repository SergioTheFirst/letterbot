"""WP3a step 4: the worker loop masks bot tokens and creates the subject key.

str(exc) of a failed Bot API call carries the token in its URL. When a queue
stage fails, start._process_queue writes that text into events (TELEGRAM_FAILED,
IMAP_HEALTH detail/error, legacy telegram_delivery_failed/retry), the queue and
emails error columns, the failure notice and its log lines: all of them get
the masked text.

The keyed subject hash of legacy email_received events needs
``<db>.subject.key``; only the worker creates it, once at startup, after it
holds the instance lock and has pointed the processor at the database.
"""

from __future__ import annotations

import json
import logging
import sqlite3
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace

import pytest

import mailbot_v26.start as start_module
from mailbot_v26.bot_core.pipeline import PipelineContext
from mailbot_v26.bot_core.storage import Storage
from mailbot_v26.config_loader import AccountConfig
from mailbot_v26.events.emitter import EventEmitter as ContractEventEmitter
from mailbot_v26.observability.event_emitter import EventEmitter as LegacyEventEmitter
from mailbot_v26.storage.privacy_key import subject_key_path
from mailbot_v26.system_health import system_health
from mailbot_v26.tests.test_imap_health import _config, _reset_pipeline_cache
from mailbot_v26.tests.test_polling_loop import _build_imap, _install_common_patches

FAKE_TOKEN = "123456789:AAHdqTcvCH1vGWJxfSeofSAs0K5PALDsawZ"
TOKEN_SECRET = FAKE_TOKEN.split(":", 1)[1]
BOT_URL = f"https://api.telegram.org/bot{FAKE_TOKEN}/sendMessage"


@pytest.fixture(autouse=True)
def _isolated_runtime():
    _reset_pipeline_cache()
    system_health.reset()
    yield
    _reset_pipeline_cache()
    system_health.reset()


def _boom(_ctx: object) -> None:
    raise RuntimeError(f"Max retries exceeded with url: {BOT_URL}")


def _seed(tmp_path: Path, monkeypatch, *, stage: str, attempts: int = 0):
    config = _config(tmp_path)
    storage = Storage(config.storage.db_path)
    account = config.accounts[0]
    email_id = storage.upsert_email(
        account_email=account.login,
        uid=1,
        message_id="<1@example.com>",
        from_email="sender@example.com",
        from_name="Sender",
        subject="Subject",
        received_at=datetime.now(timezone.utc).isoformat(),
        attachments_count=0,
    )
    storage.enqueue_stage(email_id, stage)
    storage.conn.execute(
        "UPDATE queue SET attempts = ? WHERE email_id = ?", (attempts, email_id)
    )
    storage.conn.commit()
    start_module.PIPELINE_CACHE[email_id] = PipelineContext(
        email_id=email_id, account_email=account.login, uid=1
    )
    db_path = config.storage.db_path
    monkeypatch.setattr(
        start_module.processor_module, "contract_event_emitter", ContractEventEmitter(db_path)
    )
    monkeypatch.setattr(start_module, "event_emitter", LegacyEventEmitter(db_path))
    monkeypatch.setattr(start_module, "_fail_open_process", lambda *_a, **_k: None)
    notices: list[str] = []
    monkeypatch.setattr(
        start_module,
        "send_telegram",
        lambda payload: notices.append(payload.html_text)
        or SimpleNamespace(delivered=True, error=None),
    )
    return storage, config, email_id, notices


def _run(storage: Storage, config) -> None:
    start_module._process_queue(
        storage, config, SimpleNamespace(), SimpleNamespace(ENABLE_PREMIUM_PROCESSOR=False)
    )


def _stored_text(db_path: Path) -> str:
    with closing(sqlite3.connect(db_path)) as conn:
        parts = [
            str(value)
            for query in (
                "SELECT payload, payload_json FROM events_v1",
                "SELECT payload FROM events",
                "SELECT error_last FROM emails",
                "SELECT last_error FROM queue",
            )
            for row in conn.execute(query)
            for value in row
            if value is not None
        ]
    return "\n".join(parts)


def _record_messages(caplog: pytest.LogCaptureFixture) -> list[str]:
    return [record.getMessage() for record in caplog.records]


def test_failed_pipeline_stage_masks_the_token_everywhere(
    tmp_path: Path, monkeypatch, caplog
) -> None:
    storage, config, email_id, _notices = _seed(tmp_path, monkeypatch, stage="PARSE")
    monkeypatch.setattr(start_module, "stage_parse", _boom)

    with caplog.at_level(logging.INFO):
        _run(storage, config)

    stored = _stored_text(config.storage.db_path)
    assert "bot<redacted>" in stored
    assert TOKEN_SECRET not in stored
    queue_error = storage.conn.execute(
        "SELECT last_error FROM queue WHERE email_id = ?", (email_id,)
    ).fetchone()[0]
    assert queue_error == "Max retries exceeded with url: https://api.telegram.org/bot<redacted>/sendMessage"
    with closing(sqlite3.connect(config.storage.db_path)) as conn:
        (health,) = conn.execute(
            "SELECT payload FROM events_v1 WHERE event_type = 'imap_health_v1'"
        ).fetchone()
    payload = json.loads(health)
    assert payload["detail"] == f"PARSE failed: {queue_error}"
    assert payload["error"] == queue_error
    assert [m for m in _record_messages(caplog) if TOKEN_SECRET in m] == []


def test_dead_lettered_stage_masks_the_token_in_the_email_row(
    tmp_path: Path, monkeypatch
) -> None:
    storage, config, email_id, _notices = _seed(
        tmp_path, monkeypatch, stage="PARSE", attempts=2
    )
    monkeypatch.setattr(start_module, "stage_parse", _boom)

    _run(storage, config)

    status, error_last = storage.conn.execute(
        "SELECT status, error_last FROM emails WHERE id = ?", (email_id,)
    ).fetchone()
    assert status == "ERROR"
    assert "bot<redacted>" in error_last
    assert TOKEN_SECRET not in _stored_text(config.storage.db_path)


def test_telegram_stage_retry_masks_the_token(tmp_path: Path, monkeypatch, caplog) -> None:
    storage, config, email_id, _notices = _seed(tmp_path, monkeypatch, stage="TG")
    monkeypatch.setattr(start_module, "stage_tg", _boom)

    with caplog.at_level(logging.INFO):
        _run(storage, config)

    stored = _stored_text(config.storage.db_path)
    assert TOKEN_SECRET not in stored
    with closing(sqlite3.connect(config.storage.db_path)) as conn:
        (retry,) = conn.execute(
            "SELECT payload FROM events WHERE type = 'telegram_delivery_retry'"
        ).fetchone()
    assert "bot<redacted>" in json.loads(retry)["error"]
    assert [m for m in _record_messages(caplog) if TOKEN_SECRET in m] == []


def test_telegram_stage_final_failure_masks_the_token(
    tmp_path: Path, monkeypatch, caplog
) -> None:
    storage, config, email_id, notices = _seed(
        tmp_path, monkeypatch, stage="TG", attempts=start_module.MAX_TELEGRAM_STAGE_ATTEMPTS - 1
    )
    monkeypatch.setattr(start_module, "stage_tg", _boom)

    with caplog.at_level(logging.INFO):
        _run(storage, config)

    status, error_last = storage.conn.execute(
        "SELECT status, error_last FROM emails WHERE id = ?", (email_id,)
    ).fetchone()
    assert status == "DELIVERY_FAILED"
    assert "bot<redacted>" in error_last
    with closing(sqlite3.connect(config.storage.db_path)) as conn:
        (legacy,) = conn.execute(
            "SELECT payload FROM events WHERE type = 'telegram_delivery_failed'"
        ).fetchone()
        (contract,) = conn.execute(
            "SELECT payload FROM events_v1 WHERE event_type = 'telegram_failed'"
        ).fetchone()
    assert json.loads(legacy)["error"] == error_last
    assert json.loads(contract)["error"] == error_last
    assert notices and all(TOKEN_SECRET not in text for text in notices)
    # The notice is Telegram HTML: the placeholder arrives escaped.
    assert any("bot&lt;redacted&gt;" in text for text in notices)
    assert TOKEN_SECRET not in _stored_text(config.storage.db_path)
    assert [m for m in _record_messages(caplog) if TOKEN_SECRET in m] == []


def test_worker_creates_the_subject_key_after_the_lock_and_db_setup(
    monkeypatch, tmp_path: Path
) -> None:
    account = AccountConfig(
        account_id="acc1",
        login="acc1@example.com",
        password="pw",
        host="imap.example.com",
        port=993,
        use_ssl=True,
        telegram_chat_id="chat1",
    )
    monkeypatch.setattr(
        start_module, "ResilientIMAP", _build_imap({account.login: [[]]})
    )
    _install_common_patches(monkeypatch, [account], tmp_path)
    db_path = tmp_path / "mailbot.sqlite"
    order: list[str] = []

    real_lock = start_module._acquire_instance_lock_or_exit
    real_configure = start_module.processor_module.configure_processor_db_path
    real_ensure = start_module.ensure_subject_key

    def lock(path: Path):
        order.append("lock")
        return real_lock(path)

    def configure(path: Path) -> None:
        order.append("db_path")
        real_configure(path)

    def ensure(path: Path, **kwargs):
        order.append("key")
        assert Path(path) == db_path
        return real_ensure(path, **kwargs)

    def backfill(path: Path, **_kwargs) -> None:
        order.append("backfill")
        assert subject_key_path(path).exists()

    monkeypatch.setattr(start_module, "_acquire_instance_lock_or_exit", lock)
    monkeypatch.setattr(
        start_module.processor_module, "configure_processor_db_path", configure
    )
    monkeypatch.setattr(start_module, "ensure_subject_key", ensure)
    monkeypatch.setattr(start_module, "maybe_backfill_events", backfill)

    start_module.main(max_cycles=1)

    assert order[:3] == ["lock", "db_path", "key"]
    assert order.count("key") == 1
    assert "backfill" in order[3:]
    key_text = subject_key_path(db_path).read_text(encoding="ascii").strip()
    assert len(key_text) == 64


def test_worker_starts_without_a_subject_key(
    monkeypatch, tmp_path: Path, caplog
) -> None:
    account = AccountConfig(
        account_id="acc1",
        login="acc1@example.com",
        password="pw",
        host="imap.example.com",
        port=993,
        use_ssl=True,
        telegram_chat_id="chat1",
    )
    monkeypatch.setattr(
        start_module, "ResilientIMAP", _build_imap({account.login: [[], []]})
    )
    _install_common_patches(monkeypatch, [account], tmp_path)

    def broken(_path: Path, **_kwargs):
        raise RuntimeError("disk on fire")

    monkeypatch.setattr(start_module, "ensure_subject_key", broken)

    caplog.set_level(logging.INFO, logger="mailbot")
    start_module.main(max_cycles=2)

    assert "Cycle #2 started" in caplog.text
    assert "subject_hash_key_unavailable" in caplog.text
