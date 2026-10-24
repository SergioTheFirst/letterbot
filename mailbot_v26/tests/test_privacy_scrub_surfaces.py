"""WP3a step 5: where the privacy scrub shows up besides its CLI.

- the doctor adds one line while backup archives made before the scrub
  still exist (they may hold the Telegram bot token: rotate it);
- the Commands page shows ``privacy_scrub --status`` (read-only) and lists
  ``--run`` / ``--verify`` as command-line only (writes data).
No line shows row content, file names of archives or a secret.
"""

from __future__ import annotations

import json
import sqlite3
import sys
from contextlib import closing
from pathlib import Path

import pytest

from mailbot_v26 import doctor
from mailbot_v26.storage import privacy_scrub_files
from mailbot_v26.storage.privacy_scrub import run_privacy_scrub
from mailbot_v26.tests._privacy_scrub_helpers import (
    CANARIES,
    TOKEN_SECRET,
    build_raw_database,
)
from mailbot_v26.web_observability import commands_registry
from mailbot_v26.web_observability.app import create_app

_ARCHIVES = ("backup_20260101_100000.zip", "backup_20260102_100000.zip")


@pytest.fixture(autouse=True)
def _no_backoff(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(privacy_scrub_files, "sleep", lambda _seconds: None)
    monkeypatch.delenv("WEB_OBSERVABILITY_TOKEN", raising=False)
    monkeypatch.delenv("WEB_PASSWORD", raising=False)
    monkeypatch.delattr(sys, "frozen", raising=False)


def _scrubbed_with_old_archives(tmp_path: Path) -> tuple[Path, Path]:
    db_path = build_raw_database(tmp_path / "data", copies=1)
    backups_dir = tmp_path / "backups"
    backups_dir.mkdir()
    for name in _ARCHIVES:
        (backups_dir / name).write_bytes(b"PK")
    assert run_privacy_scrub(db_path, backups_dir=backups_dir).status == "done"
    return db_path, backups_dir


# --- doctor ------------------------------------------------------------------------


def test_doctor_tells_to_rotate_the_token_while_old_archives_exist(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    db_path, backups_dir = _scrubbed_with_old_archives(tmp_path)
    monkeypatch.setattr(doctor, "_DOCTOR_LOCALE", "en")

    entries = doctor._check_privacy_backups(db_path)

    assert len(entries) == 1
    entry = entries[0]
    assert entry.status == "WARN"
    assert "2" in entry.details and "token" in entry.details.lower()
    assert not any(name in entry.details for name in _ARCHIVES)
    assert str(backups_dir) not in entry.details

    for name in _ARCHIVES:
        (backups_dir / name).unlink()
    assert doctor._check_privacy_backups(db_path) == []


def test_doctor_line_is_absent_without_a_scrub_marker(tmp_path: Path) -> None:
    db_path = build_raw_database(tmp_path, copies=1)

    assert doctor._check_privacy_backups(db_path) == []
    assert doctor._check_privacy_backups(tmp_path / "absent.sqlite") == []
    assert doctor._check_privacy_backups(None) == []
    assert not (tmp_path / "absent.sqlite").exists()


def test_doctor_checks_include_the_privacy_line(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    db_path, _ = _scrubbed_with_old_archives(tmp_path)
    config_dir = tmp_path / "config"
    config_dir.mkdir()
    (config_dir / "settings.ini").write_text(
        f"[storage]\ndb_path = {db_path}\n[ui]\nlocale = en\n", encoding="utf-8"
    )
    monkeypatch.setattr(doctor, "_check_telegram", lambda _token: doctor.DoctorEntry("Telegram", "OK", ""))
    monkeypatch.setattr(doctor, "_check_llm", lambda _base_dir: [])
    monkeypatch.setattr(doctor, "_check_imap", lambda _accounts: [])

    entries = doctor.run_doctor_checks(config_dir=config_dir)

    assert [entry.component for entry in entries if entry.component == "Backups"] == ["Backups"]


# --- Commands page -------------------------------------------------------------------


def _app(tmp_path: Path, db_path: Path):
    config_dir = tmp_path / "config-web"
    config_dir.mkdir()
    (config_dir / "settings.ini").write_text("[ui]\nlocale = en\n", encoding="utf-8")
    return create_app(
        db_path=db_path,
        password="lan password 42",
        secret_key="secret",
        config_dir=config_dir,
        allow_cidrs=["192.168.0.0/16"],
    )


def test_registry_lists_the_status_panel_and_the_cli_only_run() -> None:
    entries = {entry.key: entry for entry in commands_registry.ENTRIES}
    status = entries["privacy-scrub-status"]
    run = entries["privacy-scrub"]
    assert status.module == run.module == "mailbot_v26.tools.privacy_scrub"
    assert status.href == "/commands#privacy-scrub-status" and status.place == "panel"
    assert run.reason == "writes_data" and run.db_flag == "--db"
    assert {"--run", "--verify", "--db", "--backups-dir"} <= set(run.options)
    assert "--status" in status.options


def test_commands_page_shows_the_scrub_status_without_content(tmp_path: Path) -> None:
    db_path, _ = _scrubbed_with_old_archives(tmp_path)
    app = _app(tmp_path, db_path)

    with app.test_client() as client:
        api = client.get("/api/commands/privacy-scrub-status")
        page = client.get("/commands").get_data(as_text=True)

    assert api.status_code == 200
    result = api.get_json()
    assert result["state"] == "done"
    assert result["changed_total"] > 0
    assert result["old_backups"] == 2
    assert 'id="privacy-scrub-status"' in page
    assert "privacy_scrub --run" in page
    for body in (json.dumps(result), page):
        for canary in CANARIES:
            assert canary not in body
        assert TOKEN_SECRET not in body
        assert not any(name in body for name in _ARCHIVES)


def test_commands_status_panel_before_the_first_scrub(tmp_path: Path) -> None:
    db_path = build_raw_database(tmp_path / "data", copies=1)
    app = _app(tmp_path, db_path)

    with app.test_client() as client:
        result = client.get("/api/commands/privacy-scrub-status").get_json()

    assert result["state"] == "not_started"
    assert result["pending_total"] > 0
    with closing(sqlite3.connect(db_path)) as conn:
        assert conn.execute("SELECT COUNT(*) FROM privacy_scrub_state").fetchone()[0] == 0


def test_commands_status_panel_for_a_missing_database(tmp_path: Path) -> None:
    db_path = tmp_path / "data" / "absent.sqlite"
    db_path.parent.mkdir()
    app = _app(tmp_path, db_path)

    with app.test_client() as client:
        result = client.get("/api/commands/privacy-scrub-status").get_json()

    assert result["state"] in {"missing_db", "not_started"}
