"""WP3a step 5: CLI tools/privacy_scrub.py (--status / --run / --verify).

--run takes the worker's instance lock itself and refuses while Letterbot (or
another maintenance run) holds it; --status and --verify open the database
read-only and never change a byte of it. Output never shows row content.
"""

from __future__ import annotations

import sqlite3
from contextlib import closing
from pathlib import Path

import pytest

from mailbot_v26.storage import privacy_scrub, privacy_scrub_files
from mailbot_v26.system.instance_lock import acquire_instance_lock
from mailbot_v26.tests._privacy_scrub_helpers import (
    CANARIES,
    TOKEN_SECRET,
    build_raw_database,
    table_rows,
)
from mailbot_v26.tools import privacy_scrub as privacy_scrub_cli


@pytest.fixture(autouse=True)
def _no_backoff(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(privacy_scrub_files, "sleep", lambda _seconds: None)


def _files(folder: Path) -> dict[str, bytes]:
    return {path.name: path.read_bytes() for path in folder.iterdir() if path.is_file()}


def _assert_no_content(output: str) -> None:
    for canary in CANARIES:
        assert canary not in output
    assert TOKEN_SECRET not in output


def test_run_refuses_while_the_instance_lock_is_held(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    db_path = build_raw_database(tmp_path, copies=1)
    rows = table_rows(db_path)
    lock = acquire_instance_lock(db_path)
    assert lock is not None
    try:
        code = privacy_scrub_cli.main(["--run", "--db", str(db_path)])
    finally:
        lock.release()

    output = capsys.readouterr().out
    assert code == 3
    assert "running" in output.lower()
    assert table_rows(db_path) == rows
    with closing(sqlite3.connect(db_path)) as conn:
        tables = {name for (name,) in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        if "privacy_scrub_state" in tables:
            assert conn.execute("SELECT COUNT(*) FROM privacy_scrub_state").fetchone()[0] == 0


def test_run_reports_a_lock_error_and_changes_nothing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    db_path = build_raw_database(tmp_path, copies=1)
    rows = table_rows(db_path)

    def broken(_db_path: object) -> None:
        raise privacy_scrub_cli.InstanceLockError("no permission to lock")

    monkeypatch.setattr(privacy_scrub_cli, "acquire_instance_lock", broken)

    assert privacy_scrub_cli.main(["--run", "--db", str(db_path)]) == 2
    assert "no permission to lock" in capsys.readouterr().out
    assert table_rows(db_path) == rows


def test_run_scrubs_and_releases_the_lock(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    db_path = build_raw_database(tmp_path / "data", copies=2)
    backups_dir = tmp_path / "backups"
    backups_dir.mkdir()
    (backups_dir / "backup_20260101_100000.zip").write_bytes(b"PK")

    code = privacy_scrub_cli.main(["--run", "--db", str(db_path), "--backups-dir", str(backups_dir)])

    output = capsys.readouterr().out
    assert code == 0
    assert "done" in output
    assert "rotate" in output.lower()  # old archive may hold the bot token
    _assert_no_content(output)
    lock = acquire_instance_lock(db_path)  # released again
    assert lock is not None
    lock.release()
    assert privacy_scrub.verify_privacy_scrub(db_path).ok


def test_status_and_verify_are_read_only(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    db_path = build_raw_database(tmp_path, copies=2)
    before = _files(tmp_path)

    status_code = privacy_scrub_cli.main(["--status", "--db", str(db_path)])
    status_output = capsys.readouterr().out
    verify_code = privacy_scrub_cli.main(["--verify", "--db", str(db_path)])
    verify_output = capsys.readouterr().out

    after = _files(tmp_path)
    for name, content in before.items():
        assert after.get(name) == content, name
    for name in set(after) - set(before):
        assert name == f"{db_path.name}-shm" or (name == f"{db_path.name}-wal" and after[name] == b""), name
    assert status_code == 0 and "not started" in status_output.lower()
    assert verify_code == 1 and "subject" in verify_output.lower()
    _assert_no_content(status_output + verify_output)

    no_backups = tmp_path / "no-backups"
    assert privacy_scrub_cli.main(["--run", "--db", str(db_path), "--backups-dir", str(no_backups)]) == 0
    capsys.readouterr()
    assert privacy_scrub_cli.main(["--verify", "--db", str(db_path)]) == 0
    assert "ok" in capsys.readouterr().out.lower()


def test_missing_database_is_reported_and_not_created(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    db_path = tmp_path / "absent.sqlite"

    for mode in ("--run", "--status", "--verify"):
        assert privacy_scrub_cli.main([mode, "--db", str(db_path)]) == 2
        assert "not found" in capsys.readouterr().out.lower()
    assert list(tmp_path.iterdir()) == []


def test_exactly_one_mode_is_required(capsys: pytest.CaptureFixture[str]) -> None:
    with pytest.raises(SystemExit):
        privacy_scrub_cli.main([])
    with pytest.raises(SystemExit):
        privacy_scrub_cli.main(["--run", "--status"])
    capsys.readouterr()
