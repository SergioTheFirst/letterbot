"""WP3a step 5: start.main runs the privacy scrub once, later starts tail-pass.

The worker calls storage.privacy_scrub right after the events backfill, under
its instance lock and before processing mail. The first start scrubs the
whole history (backup, verify, compaction); every later start only rewrites
rows added after the cursor. A failing scrub never stops the worker: it is
logged, shown as a warning and retried at the next start.
"""

from __future__ import annotations

import json
import logging
import sqlite3
from contextlib import closing
from pathlib import Path

import pytest

import mailbot_v26.start as start_module
from mailbot_v26.config_loader import AccountConfig
from mailbot_v26.storage import privacy_scrub, privacy_scrub_files, privacy_scrub_targets
from mailbot_v26.tests._privacy_scrub_helpers import (
    insert_legacy,
    insert_raw_history,
    new_database,
)
from mailbot_v26.tests.test_polling_loop import _build_imap, _install_common_patches

_ACCOUNT = AccountConfig(
    account_id="acc1",
    login="acc1@example.com",
    password="pw",
    host="imap.example.com",
    port=993,
    use_ssl=True,
    telegram_chat_id="chat1",
)


@pytest.fixture(autouse=True)
def _no_backoff(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(privacy_scrub_files, "sleep", lambda _seconds: None)


def _prepare(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Path:
    db_path = new_database(tmp_path)
    with closing(sqlite3.connect(db_path)) as conn:
        insert_raw_history(conn, copies=2)
        conn.commit()
    _install_common_patches(monkeypatch, [_ACCOUNT], tmp_path)
    monkeypatch.setattr(start_module, "app_root", lambda: tmp_path / "app")
    return db_path


def _start(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(start_module, "ResilientIMAP", _build_imap({_ACCOUNT.login: [[]]}))
    start_module.main(max_cycles=1)


def _marker(db_path: Path) -> dict[str, object]:
    with closing(sqlite3.connect(db_path)) as conn:
        conn.row_factory = sqlite3.Row
        row = dict(conn.execute("SELECT * FROM privacy_scrub_state WHERE id = 1").fetchone())
    row["counts"] = json.loads(row.pop("counts_json"))
    return row


def test_first_start_scrubs_once_and_later_starts_only_tail_pass(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    db_path = _prepare(monkeypatch, tmp_path)
    runs: list[privacy_scrub.PrivacyScrubResult] = []
    original = privacy_scrub.run_privacy_scrub

    def recording_run(*args, **kwargs):
        result = original(*args, **kwargs)
        runs.append(result)
        return result

    monkeypatch.setattr(privacy_scrub, "run_privacy_scrub", recording_run)

    _start(monkeypatch)

    assert [result.status for result in runs] == ["done"]
    first = _marker(db_path)
    assert first["phase"] == "done" and first["completed_at"]
    assert "privacy" in capsys.readouterr().out.lower()  # the one-time delay is announced
    assert list(db_path.parent.glob("*.prescrub-*")) == []

    with closing(sqlite3.connect(db_path)) as conn:
        insert_legacy(conn, event_type="email_received", payload={"from_email": "a@b.example", "subject": "late"})
        conn.commit()
    backups: list[Path] = []
    monkeypatch.setattr(privacy_scrub_files, "write_backup", lambda _conn, target: backups.append(target))
    compactions: list[object] = []
    monkeypatch.setattr(privacy_scrub_files, "compact", lambda *args, **kwargs: compactions.append(args))

    _start(monkeypatch)

    assert [result.status for result in runs] == ["done", "tail"]
    assert runs[1].changed["events"] == 1
    assert backups == [] and compactions == []
    second = _marker(db_path)
    assert second["completed_at"] == first["completed_at"]
    assert second["counts"]["tail"]["runs"] == 1
    with closing(sqlite3.connect(db_path)) as conn:
        payloads = [str(text) for (text,) in conn.execute("SELECT payload FROM events")]
    assert not any('"subject"' in text for text in payloads)


def test_a_failing_scrub_does_not_stop_the_worker(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
    capsys: pytest.CaptureFixture[str],
) -> None:
    db_path = _prepare(monkeypatch, tmp_path)

    def broken(*_args, **_kwargs):
        raise sqlite3.OperationalError("database is locked")

    monkeypatch.setattr(privacy_scrub_targets, "scrub_events_v1_row", broken)
    caplog.set_level(logging.INFO, logger="mailbot")

    _start(monkeypatch)

    assert "Cycle #1 started" in caplog.text  # the worker kept going
    assert any("privacy_scrub_failed" in record.getMessage() for record in caplog.records)
    assert "[WARN]" in capsys.readouterr().out
    assert _marker(db_path)["last_error"] == "probe: OperationalError"


def test_a_degraded_scrub_is_shown_and_retried(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    db_path = _prepare(monkeypatch, tmp_path)
    original = privacy_scrub_files.free_bytes
    monkeypatch.setattr(privacy_scrub_files, "free_bytes", lambda _path: 0)

    _start(monkeypatch)

    output = capsys.readouterr().out
    assert "[WARN]" in output and "next start" in output
    assert _marker(db_path)["last_error"] == "backup_low_disk_space"

    monkeypatch.setattr(privacy_scrub_files, "free_bytes", original)
    _start(monkeypatch)

    assert _marker(db_path)["phase"] == "done"
