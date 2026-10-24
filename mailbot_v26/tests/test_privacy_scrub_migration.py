"""WP3a step 5: the one-time privacy scrub of stored rows (storage.privacy_scrub).

Synthetic databases only (tests/_privacy_scrub_helpers.py). Each test runs
run_privacy_scrub the way start.main does (backup, compaction) unless it
says otherwise, and checks one property of the design: resumable phases, a
kept backup on a failed verify, compaction without leftovers, the tail pass,
untouched row counts and reader outputs.
"""

from __future__ import annotations

import json
import logging
import sqlite3
from contextlib import closing
from pathlib import Path

import pytest

from mailbot_v26.events.privacy import contains_raw_text, contains_secret
from mailbot_v26.storage import privacy_scrub, privacy_scrub_files, privacy_scrub_targets
from mailbot_v26.storage.knowledge_db import KnowledgeDB
from mailbot_v26.storage.privacy_scrub import (
    FINGERPRINT_DUP_MARK,
    PHASE_COMPACT_PENDING,
    PHASE_DONE,
    PHASE_SCRUB,
    PHASE_VERIFY_FAILED,
    privacy_scrub_status,
    run_privacy_scrub,
    verify_privacy_scrub,
)
from mailbot_v26.tests._privacy_scrub_helpers import (
    CANARIES,
    FAKE_TOKEN,
    SENDER,
    SUBJECT_KEY,
    TOKEN_SECRET,
    build_raw_database,
    copy_database,
    file_bytes,
    insert_legacy,
    insert_raw_history,
    insert_v1,
    new_database,
    row_ids,
    stored_bytes,
    table_rows,
    write_subject_key,
)


@pytest.fixture(autouse=True)
def _no_backoff(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(privacy_scrub_files, "sleep", lambda _seconds: None)


def _run(db_path: Path, **kwargs):
    return run_privacy_scrub(db_path, **kwargs)


def _marker(db_path: Path) -> dict[str, object]:
    with closing(sqlite3.connect(db_path)) as conn:
        conn.row_factory = sqlite3.Row
        row = conn.execute("SELECT * FROM privacy_scrub_state WHERE id = 1").fetchone()
    assert row is not None
    marker = dict(row)
    marker["cursor"] = json.loads(marker.pop("cursor_json"))
    marker["counts"] = json.loads(marker.pop("counts_json"))
    return marker


def _prescrub_backups(db_path: Path) -> list[Path]:
    return sorted(db_path.parent.glob(f"{db_path.name}.prescrub-*"))


def _record_backups(monkeypatch: pytest.MonkeyPatch) -> list[Path]:
    backups: list[Path] = []
    monkeypatch.setattr(
        privacy_scrub_files, "write_backup", lambda _conn, target: backups.append(target)
    )
    return backups


def _payload_texts(db_path: Path) -> list[str]:
    with closing(sqlite3.connect(db_path)) as conn:
        texts = [
            str(text)
            for query in (
                "SELECT payload FROM events_v1",
                "SELECT payload_json FROM events_v1",
                "SELECT payload FROM events",
                "SELECT metadata FROM interaction_events",
            )
            for (text,) in conn.execute(query)
            if text is not None
        ]
    return texts


def _assert_fully_scrubbed(db_path: Path) -> None:
    for text in _payload_texts(db_path):
        assert not contains_raw_text(json.loads(text)), text
        assert not contains_secret(text), text
    with closing(sqlite3.connect(db_path)) as conn:
        prompts = conn.execute(
            "SELECT COUNT(*) FROM decision_traces WHERE COALESCE(prompt_full, '') != ''"
        ).fetchone()[0]
        errors = [
            str(value)
            for query in (
                "SELECT error_last FROM emails",
                "SELECT last_error FROM queue",
                "SELECT last_error FROM telegram_snooze",
            )
            for (value,) in conn.execute(query)
            if value
        ]
    assert prompts == 0
    assert errors and not any(contains_secret(value) for value in errors)
    assert verify_privacy_scrub(db_path).ok


# --- full run ------------------------------------------------------------------


def test_full_run_scrubs_every_store_and_deletes_the_backup(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    db_path = build_raw_database(tmp_path)
    created: list[Path] = []
    original_backup = privacy_scrub_files.write_backup

    def spy_backup(conn: sqlite3.Connection, target: Path) -> None:
        original_backup(conn, target)
        assert target.exists()
        created.append(target)

    monkeypatch.setattr(privacy_scrub_files, "write_backup", spy_backup)
    with caplog.at_level(logging.INFO, logger="mailbot"):
        result = _run(db_path)

    assert result.status == "done" and not result.degraded
    assert result.phase == PHASE_DONE
    assert len(created) == 1 and created[0].name.startswith("mailbot.sqlite.prescrub-")
    assert not created[0].exists()  # deleted on success
    assert _prescrub_backups(db_path) == []
    _assert_fully_scrubbed(db_path)
    marker = _marker(db_path)
    assert marker["phase"] == PHASE_DONE and marker["backup_path"] is None
    assert marker["completed_at"] and marker["last_error"] is None
    assert marker["scrub_version"] == privacy_scrub.SCRUB_VERSION
    changed = marker["counts"]["changed"]
    assert changed["events_v1"] == 12  # 3 copies x (2 email_received + decision + failure)
    assert changed["events"] == 12  # 3 x (email_received, identity, empty summary, failure)
    assert changed["interaction_events"] == 3
    assert changed["decision_traces"] == 3
    assert changed["emails.error_last"] == changed["queue.last_error"] == 1
    assert changed["telegram_snooze.last_error"] == 1
    messages = [record.getMessage() for record in caplog.records]
    assert any(message.startswith("privacy_scrub_started") for message in messages)
    assert any(message.startswith("privacy_scrub_done") for message in messages)
    for message in messages:
        for canary in CANARIES:
            assert canary not in message
        assert TOKEN_SECRET not in message


def test_error_columns_are_redacted(tmp_path: Path) -> None:
    db_path = build_raw_database(tmp_path, copies=1)

    _run(db_path)

    with closing(sqlite3.connect(db_path)) as conn:
        email_error = conn.execute("SELECT error_last FROM emails").fetchone()[0]
        queue_error = conn.execute("SELECT last_error FROM queue").fetchone()[0]
        snooze_error = conn.execute("SELECT last_error FROM telegram_snooze").fetchone()[0]
    assert email_error == (
        "HTTPSConnectionPool(host='api.telegram.org'): /bot<redacted>/sendMessage failed"
    )
    assert queue_error == "token <redacted-token> rejected"
    assert snooze_error == "/bot<redacted>/sendMessage 401"


def test_backfill_is_marked_done(tmp_path: Path) -> None:
    db_path = build_raw_database(tmp_path, copies=1)
    with closing(sqlite3.connect(db_path)) as conn:
        assert conn.execute("SELECT COUNT(*) FROM events_backfill_state").fetchone()[0] == 0

    _run(db_path)

    with closing(sqlite3.connect(db_path)) as conn:
        status = conn.execute("SELECT status FROM events_backfill_state WHERE id = 1").fetchone()
    assert status[0] == "done"


def test_compaction_leaves_no_canary_bytes_and_no_free_pages(tmp_path: Path) -> None:
    db_path = build_raw_database(tmp_path, copies=40)
    before = stored_bytes(db_path)
    assert all(canary.encode("utf-8") in before for canary in CANARIES)
    assert TOKEN_SECRET.encode("ascii") in before

    result = _run(db_path)

    assert result.status == "done"
    after = stored_bytes(db_path)
    for canary in CANARIES:
        assert canary.encode("utf-8") not in after, canary
    assert TOKEN_SECRET.encode("ascii") not in after
    assert file_bytes(db_path.with_name(db_path.name + "-wal")) == b""
    with closing(sqlite3.connect(db_path)) as conn:
        assert conn.execute("PRAGMA freelist_count").fetchone()[0] == 0
    assert result.db_bytes_after is not None and result.db_bytes_before is not None
    assert {"probe", "backup", "scrub", "verify", "compact"} <= set(result.timings)


def test_row_counts_unchanged_and_no_row_deleted(tmp_path: Path) -> None:
    db_path = build_raw_database(tmp_path, copies=5)
    before = row_ids(db_path)

    _run(db_path)

    assert row_ids(db_path) == before


# --- idempotence, nothing to do, resume ----------------------------------------


def test_idempotent_rerun_makes_no_backup_and_no_change(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    db_path = build_raw_database(tmp_path)
    assert _run(db_path).status == "done"
    rows = table_rows(db_path)
    completed_at = _marker(db_path)["completed_at"]
    backups = _record_backups(monkeypatch)

    result = _run(db_path)

    assert result.status == "tail"
    assert sum(result.changed.values()) == 0
    assert backups == [] and _prescrub_backups(db_path) == []
    assert table_rows(db_path) == rows
    marker = _marker(db_path)
    assert marker["completed_at"] == completed_at
    assert marker["counts"]["tail"]["runs"] == 1


def test_database_without_raw_rows_is_done_without_backup(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    db_path = new_database(tmp_path)
    with closing(sqlite3.connect(db_path)) as conn:
        insert_v1(conn, event_type="message_interpretation", payload={"doc_kind": "invoice"})
        conn.commit()
    rows = table_rows(db_path)
    backups = _record_backups(monkeypatch)

    result = _run(db_path)

    assert result.status == "nothing_to_do"
    assert backups == []
    assert table_rows(db_path) == rows
    assert _marker(db_path)["phase"] == PHASE_DONE
    with closing(sqlite3.connect(db_path)) as conn:
        assert conn.execute("SELECT status FROM events_backfill_state").fetchone()[0] == "done"


def test_missing_database_is_not_created(tmp_path: Path) -> None:
    db_path = tmp_path / "absent.sqlite"

    result = _run(db_path)

    assert result.status == "missing_db" and not result.degraded
    assert not db_path.exists()


def test_crash_mid_batch_resumes_to_the_same_end_state(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    crashed = build_raw_database(tmp_path / "crashed", copies=4)
    reference = tmp_path / "reference" / crashed.name
    copy_database(crashed, reference)
    write_subject_key(reference)
    assert _run(reference, batch_size=3).status == "done"

    original = privacy_scrub_targets.scrub_legacy_event_row
    calls = {"count": 0}

    def crash_on_the_eighth_row(*args, **kwargs):
        calls["count"] += 1
        if calls["count"] == 8:  # the middle of the third batch
            raise RuntimeError("simulated crash")
        return original(*args, **kwargs)

    monkeypatch.setattr(privacy_scrub_targets, "scrub_legacy_event_row", crash_on_the_eighth_row)
    with pytest.raises(RuntimeError, match="simulated crash"):
        _run(crashed, batch_size=3)

    marker = _marker(crashed)
    assert marker["phase"] == PHASE_SCRUB
    assert marker["last_error"] == "scrub: RuntimeError"
    assert marker["cursor"]["events"] == 6  # two whole batches committed
    assert len(_prescrub_backups(crashed)) == 1  # kept until the scrub succeeds
    with closing(sqlite3.connect(crashed)) as conn:
        third_batch = [
            str(text)
            for (text,) in conn.execute("SELECT payload FROM events WHERE rowid IN (7, 8, 9)")
        ]
    assert any('"subject"' in text or '"summary"' in text for text in third_batch)

    monkeypatch.setattr(privacy_scrub_targets, "scrub_legacy_event_row", original)
    result = _run(crashed, batch_size=3)

    assert result.status == "done"
    assert table_rows(crashed) == table_rows(reference)
    assert _prescrub_backups(crashed) == []
    assert _marker(crashed)["last_error"] is None


def test_failed_verify_keeps_the_backup_and_retries_next_start(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    db_path = build_raw_database(tmp_path, copies=2)
    original = privacy_scrub_targets.scrub_interaction_metadata
    # A scrub bug: interaction metadata is never rewritten.
    monkeypatch.setattr(privacy_scrub_targets, "scrub_interaction_metadata", lambda _text: None)

    with caplog.at_level(logging.ERROR, logger="mailbot"):
        result = _run(db_path)

    assert result.status == "verify_failed" and result.degraded
    assert result.verify is not None and not result.verify.ok
    assert result.verify.raw_text_rows == {"interaction_events": 2}
    marker = _marker(db_path)
    assert marker["phase"] == PHASE_VERIFY_FAILED
    assert str(marker["last_error"]).startswith("verify_failed:")
    backup = Path(str(marker["backup_path"]))
    assert backup.exists() and _prescrub_backups(db_path) == [backup]
    assert any("privacy_scrub_verify_failed" in record.getMessage() for record in caplog.records)

    monkeypatch.setattr(privacy_scrub_targets, "scrub_interaction_metadata", original)
    retry = _run(db_path)

    assert retry.status == "done"
    assert not backup.exists()
    _assert_fully_scrubbed(db_path)


# --- tail pass -------------------------------------------------------------------


def test_tail_pass_scrubs_late_raw_rows_without_backup_or_vacuum(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    db_path = build_raw_database(tmp_path, copies=2)
    assert _run(db_path).status == "done"
    cursor_before = _marker(db_path)["cursor"]
    # A rolled-back release wrote raw rows again.
    with closing(sqlite3.connect(db_path)) as conn:
        insert_raw_history(conn, copies=1, ts_offset=10_000)
        conn.commit()
    compacted: list[object] = []
    monkeypatch.setattr(privacy_scrub_files, "compact", lambda *args, **kwargs: compacted.append(args))
    backups = _record_backups(monkeypatch)

    result = _run(db_path)

    assert result.status == "tail"
    assert result.changed["events_v1"] == 4 and result.changed["events"] == 4
    assert result.changed["interaction_events"] == 1 and result.changed["decision_traces"] == 1
    assert sum(result.scanned.values()) < 40  # only the rows after the cursor
    assert backups == [] and compacted == []
    _assert_fully_scrubbed(db_path)
    cursor_after = _marker(db_path)["cursor"]
    assert all(cursor_after[name] > cursor_before[name] for name in cursor_before)


def test_old_release_backfill_rows_after_the_scrub_are_scrubbed_by_the_tail(tmp_path: Path) -> None:
    db_path = build_raw_database(tmp_path, copies=1)
    _run(db_path)
    with closing(sqlite3.connect(db_path)) as conn:
        insert_v1(
            conn,
            event_type="email_received",
            payload={"from_email": SENDER, "subject": "late", "body_summary": "raw", "attachments_count": 0},
        )
        insert_legacy(conn, event_type="email_received", payload={"from_email": SENDER, "subject": "late"})
        conn.commit()

    assert _run(db_path).status == "tail"

    _assert_fully_scrubbed(db_path)


# --- fingerprints ------------------------------------------------------------------


def test_fingerprint_collisions_get_a_scrub_dup_suffix(tmp_path: Path) -> None:
    db_path = new_database(tmp_path)
    twin = {"priority": "🟡", "confidence": 40, "sender": SENDER, "engine": "v2"}
    with closing(sqlite3.connect(db_path)) as conn:
        first = insert_v1(
            conn, event_type="priority_decision_recorded", payload={**twin, "subject": "One"}, email_id=5
        )
        second = insert_v1(
            conn, event_type="priority_decision_recorded", payload={**twin, "subject": "Two"}, email_id=5
        )
        conn.commit()

    result = _run(db_path)

    assert result.status == "done" and result.collisions == 1
    with closing(sqlite3.connect(db_path)) as conn:
        rows = dict(conn.execute("SELECT id, fingerprint FROM events_v1 ORDER BY id").fetchall())
        payloads = [json.loads(text) for (text,) in conn.execute("SELECT payload FROM events_v1")]
    assert set(rows) == {first, second}  # nothing deleted
    assert rows[second] == f"{rows[first]}{FINGERPRINT_DUP_MARK}{second}"
    assert payloads == [twin, twin]
    assert _marker(db_path)["counts"]["collisions"] == 1


# --- degraded states ----------------------------------------------------------------


def test_low_disk_space_waits_without_touching_anything(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    db_path = build_raw_database(tmp_path, copies=1)
    rows = table_rows(db_path)
    original = privacy_scrub_files.free_bytes
    monkeypatch.setattr(privacy_scrub_files, "free_bytes", lambda _path: 1024)

    result = _run(db_path)

    assert result.status == "waiting_disk_space" and result.degraded
    assert table_rows(db_path) == rows
    assert _prescrub_backups(db_path) == []
    assert _marker(db_path)["last_error"] == "backup_low_disk_space"

    monkeypatch.setattr(privacy_scrub_files, "free_bytes", original)
    assert _run(db_path).status == "done"


def test_missing_subject_key_blocks_the_scrub(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    db_path = build_raw_database(tmp_path, copies=1)
    rows = table_rows(db_path)
    monkeypatch.setattr(privacy_scrub, "ensure_subject_key", lambda *_args, **_kwargs: None)

    result = _run(db_path)

    assert result.status == "blocked" and result.degraded
    assert table_rows(db_path) == rows
    assert _marker(db_path)["last_error"] == "subject_key_unavailable"


def test_the_worker_key_is_created_and_recorded(tmp_path: Path) -> None:
    db_path = build_raw_database(tmp_path, copies=1, with_key=False)
    key_file = db_path.with_name(db_path.name + ".subject.key")
    assert not key_file.exists()

    _run(db_path)

    assert key_file.exists()
    marker = _marker(db_path)
    assert marker["key_id"] and len(str(marker["key_id"])) == 12


def test_compaction_busy_goes_pending_and_retries_next_start(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    db_path = build_raw_database(tmp_path, copies=1)
    waits: list[float] = []
    original = privacy_scrub_files.wal_checkpoint
    monkeypatch.setattr(privacy_scrub_files, "wal_checkpoint", lambda _conn: 1)
    monkeypatch.setattr(privacy_scrub_files, "sleep", waits.append)

    result = _run(db_path)

    assert result.status == "compact_pending" and result.degraded
    assert waits == [1.0, 2.0, 4.0]  # retried three times with backoff
    marker = _marker(db_path)
    assert marker["phase"] == PHASE_COMPACT_PENDING and marker["last_error"] == "compact_busy"
    assert len(_prescrub_backups(db_path)) == 1  # deleted only after compaction

    monkeypatch.setattr(privacy_scrub_files, "wal_checkpoint", original)
    retry = _run(db_path)

    assert retry.status == "done"
    assert _prescrub_backups(db_path) == []


def test_backup_that_cannot_be_deleted_is_retried_next_start(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    db_path = build_raw_database(tmp_path, copies=1)

    def locked(_path: Path) -> None:
        raise PermissionError("locked by another process")

    original = privacy_scrub_files.remove_file
    monkeypatch.setattr(privacy_scrub_files, "remove_file", locked)
    result = _run(db_path)

    assert result.status == "backup_delete_pending" and result.degraded
    marker = _marker(db_path)
    assert marker["last_error"] == "backup_delete_failed: PermissionError"
    assert len(_prescrub_backups(db_path)) == 1

    monkeypatch.setattr(privacy_scrub_files, "remove_file", original)
    assert _run(db_path).status == "done"
    assert _prescrub_backups(db_path) == []


# --- old backups, status -------------------------------------------------------------


def test_old_backup_archives_are_counted_once(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    db_path = build_raw_database(tmp_path / "data", copies=1)
    backups_dir = tmp_path / "backups"
    backups_dir.mkdir()
    for name in ("backup_20260101_100000.zip", "backup_20260102_100000.zip"):
        (backups_dir / name).write_bytes(b"PK")
    (backups_dir / "notes.txt").write_text("x", encoding="utf-8")

    with caplog.at_level(logging.WARNING, logger="mailbot"):
        _run(db_path, backups_dir=backups_dir)
        _run(db_path, backups_dir=backups_dir)

    warnings = [
        record.getMessage()
        for record in caplog.records
        if "privacy_scrub_old_backups" in record.getMessage()
    ]
    assert len(warnings) == 1 and "count=2" in warnings[0]
    assert privacy_scrub_status(db_path).old_backups == 2
    (backups_dir / "backup_20260101_100000.zip").unlink()
    assert privacy_scrub_status(db_path).old_backups == 1


def test_status_and_verify_never_change_the_database(tmp_path: Path) -> None:
    db_path = build_raw_database(tmp_path, copies=2)
    files_before = {path.name: path.read_bytes() for path in tmp_path.iterdir() if path.is_file()}

    status = privacy_scrub_status(db_path)
    report = verify_privacy_scrub(db_path)

    files_after = {path.name: path.read_bytes() for path in tmp_path.iterdir() if path.is_file()}
    for name, content in files_before.items():
        assert files_after.get(name) == content, name
    for name in set(files_after) - set(files_before):
        assert name == f"{db_path.name}-shm" or (
            name == f"{db_path.name}-wal" and files_after[name] == b""
        ), name
    assert status.state == "not_started"
    assert status.pending["events_v1"] == 10 and status.pending["events"] == 10
    assert not report.ok
    assert report.raw_text_rows["events_v1"] == 6 and report.token_rows["events_v1"] == 2
    assert report.prompt_rows == 2


def test_status_after_the_scrub(tmp_path: Path) -> None:
    db_path = build_raw_database(tmp_path, copies=1)
    _run(db_path)

    status = privacy_scrub_status(db_path)

    assert status.state == PHASE_DONE
    assert status.completed_at and status.last_error is None
    assert status.changed["events_v1"] == 4
    assert all(count == 0 for count in status.pending.values())
    assert status.backup_path is None and not status.backup_exists
    assert status.last_verify.get("ok") is True


def test_marker_table_in_schema_sql_matches_the_module(tmp_path: Path) -> None:
    from_schema = tmp_path / "schema.sqlite"
    KnowledgeDB(from_schema)
    from_module = tmp_path / "module.sqlite"
    with closing(sqlite3.connect(from_module)) as conn:
        privacy_scrub.ensure_marker_table(conn)

    def columns(path: Path) -> list[tuple[object, ...]]:
        with closing(sqlite3.connect(path)) as conn:
            return [tuple(row) for row in conn.execute("PRAGMA table_info(privacy_scrub_state)")]

    assert columns(from_schema) == columns(from_module)
    assert columns(from_schema)


def test_the_token_never_reaches_the_marker_or_the_logs_on_failure(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    db_path = build_raw_database(tmp_path, copies=1)

    def explode(*_args, **_kwargs):
        raise sqlite3.OperationalError(f"disk I/O error near /bot{FAKE_TOKEN}/")

    monkeypatch.setattr(privacy_scrub_targets, "scrub_events_v1_row", explode)
    with caplog.at_level(logging.INFO, logger="mailbot"), pytest.raises(sqlite3.OperationalError):
        _run(db_path)

    assert _marker(db_path)["last_error"] == "probe: OperationalError"
    for record in caplog.records:
        assert TOKEN_SECRET not in record.getMessage()


def test_scrub_with_an_ephemeral_key_creates_no_key_file(tmp_path: Path) -> None:
    db_path = build_raw_database(tmp_path, copies=1, with_key=False)

    result = _run(db_path, make_backup=False, subject_key=SUBJECT_KEY)

    assert result.status == "done"
    assert not db_path.with_name(db_path.name + ".subject.key").exists()
    assert _prescrub_backups(db_path) == []
    _assert_fully_scrubbed(db_path)
