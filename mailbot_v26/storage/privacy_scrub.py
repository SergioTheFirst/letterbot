"""One-time privacy scrub of rows stored before WP3a (CONSTITUTION VII).

Older releases wrote raw email subjects, body summaries and Telegram bot
tokens into the event stores. This migration rewrites those rows in place
with the helpers the live emitters use (events.privacy, applied per row by
storage.privacy_scrub_rows), so a scrubbed old row equals what the current
emitters write:

- events_v1 payload / payload_json: ``scrub_payload``; the fingerprint of a
  changed row is recomputed (contract.fingerprint_fields) and a collision
  gets ``<fingerprint>:scrub-dup:<id>``; rows are never deleted;
- legacy events payload: ``scrub_legacy_payload`` with the worker's key
  (email_received keeps a keyed ``subject_hash``, storage.privacy_key);
- interaction_events.metadata: raw text keys dropped;
- decision_traces.prompt_full: emptied (integrator decision D1, no reader);
- emails.error_last, queue.last_error, telegram_snooze.last_error: tokens
  masked.

Phases (storage.privacy_scrub_state), each resumable after a crash:
probe -> backup -> scrub -> verify -> backfill_guard -> compact ->
delete_backup -> done. ``verify_failed``, ``compact_pending``,
``backup_delete_pending``, a low-disk wait and a missing subject key are
retried at the next start. Once done, a run scrubs only rows added after
the cursor (tail pass) and re-checks the error columns.

start.main runs it under the worker's instance lock; the CLI
(tools/privacy_scrub.py) takes the lock itself. Logs, the marker and results
carry counts, phases, paths and error classes only, never row content.
"""

from __future__ import annotations

import logging
import sqlite3
import time
from collections.abc import Callable, Mapping
from contextlib import closing
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Any

from mailbot_v26.storage import privacy_scrub_files as files
from mailbot_v26.storage.privacy_key import ensure_subject_key, subject_key_id
from mailbot_v26.storage.privacy_scrub_rows import (
    EventsV1Change,
    scrub_error_text,
    scrub_events_v1_row,
    scrub_interaction_metadata,
    scrub_legacy_event_row,
)
from mailbot_v26.storage.privacy_scrub_state import (
    MARKER_DDL,
    PHASE_BACKFILL_GUARD,
    PHASE_BACKUP,
    PHASE_BACKUP_DELETE_PENDING,
    PHASE_COMPACT,
    PHASE_COMPACT_PENDING,
    PHASE_DELETE_BACKUP,
    PHASE_DONE,
    PHASE_PROBE,
    PHASE_SCRUB,
    PHASE_VERIFY,
    PHASE_VERIFY_FAILED,
    SCRUB_VERSION,
    STATUS_MISSING_DB,
    ScrubState,
    added,
    commit_state,
    ensure_marker_table,
    read_state,
    rollback,
    utc_now,
    with_counts,
    write_state,
)
from mailbot_v26.storage.privacy_scrub_status import (
    PrivacyScrubStatus,
    privacy_scrub_status,
    verify_privacy_scrub,
)
from mailbot_v26.storage.privacy_scrub_targets import (
    FINGERPRINT_DUP_MARK,
    TARGET_NAMES,
    ScrubTarget,
    VerifyReport,
    build_targets,
    max_rowid,
    read_batches,
    row_counts,
    rows_after,
    verify_stores,
)

logger = logging.getLogger("mailbot")

BATCH_SIZE = 500
PROGRESS_EVERY_BATCHES = 20
FREE_SPACE_FACTOR = 2.2

STATUS_NOTHING_TO_DO = "nothing_to_do"
STATUS_DONE = "done"
STATUS_TAIL = "tail"
STATUS_BLOCKED = "blocked"
STATUS_WAITING_DISK_SPACE = "waiting_disk_space"
STATUS_BACKUP_FAILED = "backup_failed"
STATUS_VERIFY_FAILED = "verify_failed"
STATUS_COMPACT_PENDING = "compact_pending"
STATUS_BACKUP_DELETE_PENDING = "backup_delete_pending"
DEGRADED_STATUSES = frozenset(
    {
        STATUS_BLOCKED,
        STATUS_WAITING_DISK_SPACE,
        STATUS_BACKUP_FAILED,
        STATUS_VERIFY_FAILED,
        STATUS_COMPACT_PENDING,
        STATUS_BACKUP_DELETE_PENDING,
    }
)

_BACKFILL_DDL = """
CREATE TABLE IF NOT EXISTS events_backfill_state (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    status TEXT NOT NULL,
    completed_at TEXT
)
"""


@dataclass(frozen=True)
class PrivacyScrubResult:
    """What one run did; ``degraded`` means Letterbot retries at the next start."""

    status: str
    phase: str
    changed: Mapping[str, int] = field(default_factory=dict)
    scanned: Mapping[str, int] = field(default_factory=dict)
    collisions: int = 0
    backup_path: str | None = None
    db_bytes_before: int | None = None
    db_bytes_after: int | None = None
    timings: Mapping[str, float] = field(default_factory=dict)
    verify: VerifyReport | None = None
    error: str | None = None

    @property
    def degraded(self) -> bool:
        return self.status in DEGRADED_STATUSES


@dataclass
class _Run:
    """What one run needs and collects (its totals reach the marker per batch)."""

    db_path: Path
    make_backup: bool
    compact: bool
    batch_size: int
    backups_dir: Path | None
    announce: Callable[[int], None] | None
    targets: tuple[ScrubTarget, ...] = ()
    subject_key: bytes | None = None
    db_bytes_before: int = 0
    changed: dict[str, int] = field(default_factory=lambda: dict.fromkeys(TARGET_NAMES, 0))
    scanned: dict[str, int] = field(default_factory=lambda: dict.fromkeys(TARGET_NAMES, 0))
    collisions: int = 0
    timings: dict[str, float] = field(default_factory=dict)
    verify: VerifyReport | None = None
    tail_done: bool = False

    def timed(self, phase: str, started: float) -> None:
        elapsed = time.monotonic() - started
        self.timings[phase] = round(self.timings.get(phase, 0.0) + elapsed, 3)


def _result(status: str, state: ScrubState, run: _Run) -> PrivacyScrubResult:
    return PrivacyScrubResult(
        status=status,
        phase=state.phase,
        changed=dict(run.changed),
        scanned=dict(run.scanned),
        collisions=run.collisions,
        backup_path=state.backup_path,
        db_bytes_before=run.db_bytes_before,
        db_bytes_after=files.db_bytes(run.db_path),
        timings=dict(run.timings),
        verify=run.verify,
        error=state.last_error,
    )


def _degraded(
    conn: sqlite3.Connection,
    state: ScrubState,
    run: _Run,
    status: str,
    error: str,
    *,
    phase: str | None = None,
) -> PrivacyScrubResult:
    state = commit_state(conn, replace(state, phase=phase or state.phase, last_error=error))
    return _result(status, state, run)


# ------------------------------------------------------------------ scrub pass


def _scrub_batch(
    conn: sqlite3.Connection, state: ScrubState, run: _Run, target: ScrubTarget, after: int
) -> tuple[ScrubState, list[sqlite3.Row]]:
    """One batch in one BEGIN IMMEDIATE; the cursor commits with its rows."""
    conn.execute("BEGIN IMMEDIATE")
    try:
        rows = conn.execute(target.select_sql, (after, run.batch_size)).fetchall()
        changed = collisions = 0
        for row in rows:
            change = target.plan(row, run.subject_key)
            if change is None:
                continue
            changed += 1
            collisions += int(target.apply(conn, row, change))
        new_state = state
        if rows:
            cursor = dict(state.cursor)
            if target.persist_cursor:
                cursor[target.name] = int(rows[-1]["rid"])
            counts = {
                **state.counts,
                "changed": added(state.counts, "changed", target.name, changed),
                "scanned": added(state.counts, "scanned", target.name, len(rows)),
                "collisions": int(state.counts.get("collisions", 0) or 0) + collisions,
            }
            new_state = replace(state, cursor=cursor, counts=counts)
            write_state(conn, new_state)
        conn.execute("COMMIT")
    except BaseException:
        rollback(conn)
        raise
    run.scanned[target.name] += len(rows)
    run.changed[target.name] += changed
    run.collisions += collisions
    return new_state, rows


def _scrub_target(
    conn: sqlite3.Connection, state: ScrubState, run: _Run, target: ScrubTarget
) -> ScrubState:
    after = int(state.cursor.get(target.name, 0)) if target.persist_cursor else 0
    batches = 0
    while True:
        state, rows = _scrub_batch(conn, state, run, target, after)
        if not rows:
            return state
        after = int(rows[-1]["rid"])
        batches += 1
        if batches % PROGRESS_EVERY_BATCHES == 0:
            logger.info(
                "privacy_scrub_progress table=%s batches=%d scanned=%d changed=%d",
                target.name,
                batches,
                run.scanned[target.name],
                run.changed[target.name],
            )
        if len(rows) < run.batch_size:
            return state


def _scrub_all(conn: sqlite3.Connection, state: ScrubState, run: _Run) -> ScrubState:
    """Every target from its cursor (all rows on a full pass, the tail later)."""
    for target in run.targets:
        state = _scrub_target(conn, state, run, target)
    run.tail_done = True
    return state


def _ensure_tail(conn: sqlite3.Connection, state: ScrubState, run: _Run) -> ScrubState:
    """Rows written after the cursor since the last run (once per run)."""
    if run.tail_done:
        return state
    started = time.monotonic()
    state = _scrub_all(conn, state, run)
    run.timed("tail", started)
    return state


def _pending_rows(conn: sqlite3.Connection, state: ScrubState, run: _Run) -> int:
    return sum(
        rows_after(conn, target.name, int(state.cursor.get(target.name, 0)))
        for target in run.targets
        if target.persist_cursor
    )


# ------------------------------------------------------------------ phases


def _set_backfill_guard(conn: sqlite3.Connection) -> None:
    """events_backfill_state = done: an older release's backfill would re-add raw rows."""
    conn.execute(_BACKFILL_DDL)
    row = conn.execute("SELECT status FROM events_backfill_state WHERE id = 1").fetchone()
    if row is not None and row[0] == "done":
        return
    conn.execute("BEGIN IMMEDIATE")
    try:
        conn.execute(
            "INSERT INTO events_backfill_state (id, status, completed_at) VALUES (1, 'done', ?) "
            "ON CONFLICT(id) DO UPDATE SET status = 'done', completed_at = excluded.completed_at",
            (utc_now(),),
        )
        conn.execute("COMMIT")
    except BaseException:
        rollback(conn)
        raise
    previous = row[0] if row is not None else "none"
    logger.info("privacy_scrub_backfill_guard_set previous_status=%s", previous)


def _probe(conn: sqlite3.Connection, run: _Run) -> bool:
    """True when at least one row would change (stops at the first one)."""
    for target in run.targets:
        for rows in read_batches(conn, target, 0, run.batch_size):
            if any(target.plan(row, run.subject_key) is not None for row in rows):
                return True
    return False


def _step_probe(conn: sqlite3.Connection, state: ScrubState, run: _Run):
    started = time.monotonic()
    found = _probe(conn, run)
    run.timed(PHASE_PROBE, started)
    if found:
        started_at = state.started_at or utc_now()
        return commit_state(conn, replace(state, phase=PHASE_BACKUP, started_at=started_at))
    _set_backfill_guard(conn)
    cursor = {
        target.name: max_rowid(conn, target.name)
        for target in run.targets
        if target.persist_cursor
    }
    done = replace(state, phase=PHASE_DONE, completed_at=utc_now(), last_error=None, cursor=cursor)
    state = commit_state(conn, done)
    logger.info("privacy_scrub_probe_clean: nothing to scrub, no backup")
    return _result(STATUS_NOTHING_TO_DO, state, run)


def _to_scrub(state: ScrubState, baseline: Mapping[str, Any]) -> ScrubState:
    return with_counts(replace(state, phase=PHASE_SCRUB, cursor={}), baseline=dict(baseline))


def _step_backup(conn: sqlite3.Connection, state: ScrubState, run: _Run):
    started = time.monotonic()
    if not run.make_backup:
        baseline = row_counts(conn)
        run.timed(PHASE_BACKUP, started)
        return commit_state(conn, _to_scrub(state, baseline))
    needed = int(FREE_SPACE_FACTOR * files.db_bytes(run.db_path))
    free = files.free_bytes(run.db_path.parent)
    if free < needed:
        logger.warning(
            "privacy_scrub_waiting reason=low_disk_space free_bytes=%d needed_bytes=%d: "
            "retried at the next start",
            free,
            needed,
        )
        return _degraded(conn, state, run, STATUS_WAITING_DISK_SPACE, "backup_low_disk_space")
    target = Path(state.backup_path) if state.backup_path else files.backup_target(run.db_path)
    # Recorded first, so a crash mid-copy leaves a known file to reuse.
    state = commit_state(conn, replace(state, backup_path=str(target)))
    files.write_backup(conn, target)
    check, baseline = files.check_backup(target)
    if check != "ok":
        logger.error("privacy_scrub_backup_failed path=%s quick_check=%s", target, check)
        return _degraded(conn, state, run, STATUS_BACKUP_FAILED, "backup_quick_check_failed")
    run.timed(PHASE_BACKUP, started)
    logger.info(
        "privacy_scrub_backup_created path=%s bytes=%d seconds=%.1f",
        target,
        files.file_size(target),
        run.timings[PHASE_BACKUP],
    )
    return commit_state(conn, _to_scrub(state, baseline))


def _step_verify_failed(conn: sqlite3.Connection, state: ScrubState, run: _Run):
    """Retry after a failed verify: a full pass again; the backup stays."""
    logger.info("privacy_scrub_retry after=verify_failed: scanning every row again")
    return commit_state(conn, _to_scrub(state, row_counts(conn)))


def _step_scrub(conn: sqlite3.Connection, state: ScrubState, run: _Run):
    started = time.monotonic()
    rows = _pending_rows(conn, state, run)
    logger.info(
        "privacy_scrub_started rows=%d backup=%s batch_size=%d",
        rows,
        "yes" if state.backup_path else "no",
        run.batch_size,
    )
    if run.announce is not None:
        run.announce(rows)
    state = _scrub_all(conn, state, run)
    run.timed(PHASE_SCRUB, started)
    return commit_state(conn, replace(state, phase=PHASE_VERIFY))


def _step_verify(conn: sqlite3.Connection, state: ScrubState, run: _Run):
    state = _ensure_tail(conn, state, run)
    started = time.monotonic()
    baseline = state.counts.get("baseline")
    report = verify_stores(
        conn, run.targets, baseline if isinstance(baseline, Mapping) else {}, run.batch_size
    )
    run.verify = report
    run.timed(PHASE_VERIFY, started)
    state = with_counts(
        state, verify={"ok": report.ok, "at": utc_now(), "detail": report.summary()}
    )
    if not report.ok:
        logger.error(
            "privacy_scrub_verify_failed %s backup=%s: kept, retried at the next start",
            report.summary(),
            state.backup_path or "none",
        )
        error = f"verify_failed: {report.summary()}"
        return _degraded(
            conn, state, run, STATUS_VERIFY_FAILED, error, phase=PHASE_VERIFY_FAILED
        )
    logger.info(
        "privacy_scrub_verified rows=%d seconds=%.1f",
        sum(report.rows_checked.values()),
        run.timings[PHASE_VERIFY],
    )
    return commit_state(conn, replace(state, phase=PHASE_BACKFILL_GUARD))


def _step_backfill_guard(conn: sqlite3.Connection, state: ScrubState, run: _Run):
    _set_backfill_guard(conn)
    return commit_state(conn, replace(state, phase=PHASE_COMPACT))


def _step_compact(conn: sqlite3.Connection, state: ScrubState, run: _Run):
    state = _ensure_tail(conn, state, run)
    if not run.compact:
        return commit_state(conn, replace(state, phase=PHASE_DELETE_BACKUP))
    started = time.monotonic()
    before = files.db_bytes(run.db_path)
    if not files.compact(conn, run.db_path):
        logger.warning(
            "privacy_scrub_compact_pending: the database stayed busy; retried at the next start"
        )
        return _degraded(
            conn, state, run, STATUS_COMPACT_PENDING, "compact_busy", phase=PHASE_COMPACT_PENDING
        )
    run.timed(PHASE_COMPACT, started)
    after = files.db_bytes(run.db_path)
    logger.info(
        "privacy_scrub_compacted bytes_before=%d bytes_after=%d seconds=%.1f",
        before,
        after,
        run.timings[PHASE_COMPACT],
    )
    sizes = {"bytes_before_compact": before, "bytes_after_compact": after}
    return commit_state(conn, with_counts(replace(state, phase=PHASE_DELETE_BACKUP), sizes=sizes))


def _step_delete_backup(conn: sqlite3.Connection, state: ScrubState, run: _Run):
    state = _ensure_tail(conn, state, run)
    if state.backup_path:
        started = time.monotonic()
        backup = Path(state.backup_path)
        for path in files.backup_files(backup):
            error = files.delete_with_retries(path)
            if error is None:
                continue
            logger.error(
                "privacy_scrub_backup_delete_failed path=%s error_class=%s: "
                "retried at the next start",
                path,
                type(error).__name__,
            )
            code = f"backup_delete_failed: {type(error).__name__}"
            return _degraded(
                conn, state, run, STATUS_BACKUP_DELETE_PENDING, code,
                phase=PHASE_BACKUP_DELETE_PENDING,
            )
        run.timed(PHASE_DELETE_BACKUP, started)
        logger.info("privacy_scrub_backup_deleted path=%s", backup)
    return _finish(conn, replace(state, backup_path=None), run)


def _old_backups(run: _Run, state: ScrubState) -> dict[str, Any] | None:
    """Backup archives made before the scrub: counted (and logged) once, after changes."""
    if run.backups_dir is None or "old_backups" in state.counts:
        return None
    changed = state.counts.get("changed")
    if not isinstance(changed, Mapping) or not any(int(v or 0) for v in changed.values()):
        return None
    folder = run.backups_dir
    names = (
        sorted(path.name for path in folder.glob("backup_*.zip") if path.is_file())
        if folder.is_dir()
        else []
    )
    if names:
        logger.warning(
            "privacy_scrub_old_backups count=%d dir=%s: archives made before the scrub may "
            "hold the Telegram bot token; rotate the token, then delete them",
            len(names),
            folder,
        )
    return {"dir": str(folder), "files": names}


def _finish(conn: sqlite3.Connection, state: ScrubState, run: _Run) -> PrivacyScrubResult:
    sections: dict[str, Any] = {"timings": dict(run.timings)}
    old_backups = _old_backups(run, state)
    if old_backups is not None:
        sections["old_backups"] = old_backups
    done = replace(state, phase=PHASE_DONE, completed_at=utc_now(), last_error=None)
    state = commit_state(conn, with_counts(done, **sections))
    logger.info(
        "privacy_scrub_done changed=%d collisions=%d seconds=%.1f",
        sum(run.changed.values()),
        run.collisions,
        sum(run.timings.values()),
    )
    return _result(STATUS_DONE, state, run)


def _step_done(conn: sqlite3.Connection, state: ScrubState, run: _Run) -> PrivacyScrubResult:
    """Later starts: rows written after the cursor, and the error columns."""
    started = time.monotonic()
    state = _scrub_all(conn, state, run)
    run.timed("tail", started)
    changed = sum(run.changed.values())
    previous = state.counts.get("tail")
    previous = previous if isinstance(previous, Mapping) else {}
    tail = {
        "runs": int(previous.get("runs", 0) or 0) + 1,
        "changed": int(previous.get("changed", 0) or 0) + changed,
    }
    state = commit_state(conn, with_counts(replace(state, last_error=None), tail=tail))
    if changed:
        files.empty_wal_quickly(conn)
    logger.info(
        "privacy_scrub_tail_pass scanned=%d changed=%d", sum(run.scanned.values()), changed
    )
    return _result(STATUS_TAIL, state, run)


_STEPS: dict[str, Callable[[sqlite3.Connection, ScrubState, _Run], Any]] = {
    PHASE_PROBE: _step_probe,
    PHASE_BACKUP: _step_backup,
    PHASE_VERIFY_FAILED: _step_verify_failed,
    PHASE_SCRUB: _step_scrub,
    PHASE_VERIFY: _step_verify,
    PHASE_BACKFILL_GUARD: _step_backfill_guard,
    PHASE_COMPACT: _step_compact,
    PHASE_COMPACT_PENDING: _step_compact,
    PHASE_DELETE_BACKUP: _step_delete_backup,
    PHASE_BACKUP_DELETE_PENDING: _step_delete_backup,
    PHASE_DONE: _step_done,
}


# ------------------------------------------------------------------ entry points


def _connect(db_path: Path) -> sqlite3.Connection:
    timeout = files.BUSY_TIMEOUT_MS / 1000
    conn = sqlite3.connect(db_path, timeout=timeout, isolation_level=None)
    conn.row_factory = sqlite3.Row
    conn.execute(f"PRAGMA busy_timeout = {files.BUSY_TIMEOUT_MS}")
    conn.execute("PRAGMA secure_delete = ON")
    return conn


def _start_state(conn: sqlite3.Connection) -> ScrubState:
    ensure_marker_table(conn)
    state = read_state(conn)
    if state is None:
        return commit_state(conn, ScrubState(started_at=utc_now()))
    if state.scrub_version < SCRUB_VERSION:
        logger.info(
            "privacy_scrub_version_upgrade from=%d to=%d: scanning every row again",
            state.scrub_version,
            SCRUB_VERSION,
        )
        restart = replace(
            state, phase=PHASE_PROBE, scrub_version=SCRUB_VERSION, cursor={}, completed_at=None
        )
        return commit_state(conn, restart)
    return state


def _advance(
    conn: sqlite3.Connection, state: ScrubState, run: _Run, subject_key: bytes | None
) -> PrivacyScrubResult:
    key = subject_key
    if key is None:
        key = ensure_subject_key(run.db_path, expected_key_id=state.key_id)
    if not key:
        logger.error(
            "privacy_scrub_blocked reason=subject_key_unavailable: retried at the next start"
        )
        return _degraded(conn, state, run, STATUS_BLOCKED, "subject_key_unavailable")
    run.subject_key = key
    if state.key_id != subject_key_id(key):
        state = commit_state(conn, replace(state, key_id=subject_key_id(key)))
    run.targets = build_targets(conn)
    while True:
        step = _STEPS.get(state.phase)
        if step is None:
            logger.warning("privacy_scrub_unknown_phase phase=%s: starting over", state.phase)
            state = commit_state(conn, replace(state, phase=PHASE_PROBE, cursor={}))
            continue
        outcome = step(conn, state, run)
        if isinstance(outcome, PrivacyScrubResult):
            return outcome
        state = outcome


def _record_failure(conn: sqlite3.Connection, fallback_phase: str, exc: BaseException) -> None:
    """Write the error class into the marker (never its message) and log it."""
    phase = fallback_phase
    try:
        rollback(conn)
        state = read_state(conn)
        if state is not None:
            phase = state.phase
            commit_state(conn, replace(state, last_error=f"{phase}: {type(exc).__name__}"))
    except sqlite3.Error as record_exc:
        logger.error(
            "privacy_scrub_state_write_failed error_class=%s", type(record_exc).__name__
        )
    logger.error(
        "privacy_scrub_failed phase=%s error_class=%s: retried at the next start",
        phase,
        type(exc).__name__,
        exc_info=True,
    )


def run_privacy_scrub(
    db_path: Path | str,
    *,
    make_backup: bool = True,
    compact: bool = True,
    subject_key: bytes | None = None,
    backups_dir: Path | None = None,
    batch_size: int = BATCH_SIZE,
    announce: Callable[[int], None] | None = None,
) -> PrivacyScrubResult:
    """Advance the scrub of ``db_path`` as far as it goes in this run.

    The caller holds the instance lock (start.main, the CLI) or owns a
    private copy (the shadow tool: ``make_backup=False`` plus an ephemeral
    ``subject_key``; without one the worker key next to the database is
    loaded or created). ``backups_dir`` holds the backup archives counted
    once when a scrub that changed rows completes; ``announce`` hears the
    row count before a full pass. Expected degraded states come back as a
    result (``degraded``); any other error is recorded in the marker (class
    only), logged and raised. A missing database is never created.
    """
    path = Path(db_path)
    if not path.exists():
        return PrivacyScrubResult(status=STATUS_MISSING_DB, phase="")
    if batch_size <= 0:
        raise ValueError("batch_size must be > 0")
    run = _Run(
        db_path=path,
        make_backup=make_backup,
        compact=compact,
        batch_size=batch_size,
        backups_dir=Path(backups_dir) if backups_dir is not None else None,
        announce=announce,
        db_bytes_before=files.db_bytes(path),
    )
    with closing(_connect(path)) as conn:
        state = _start_state(conn)
        try:
            return _advance(conn, state, run, subject_key)
        except Exception as exc:
            _record_failure(conn, state.phase, exc)
            raise


def maybe_run_privacy_scrub(db_path: Path | str, **kwargs: Any) -> PrivacyScrubResult:
    """start.main's call: run_privacy_scrub (a missing database is left alone)."""
    return run_privacy_scrub(db_path, **kwargs)


__all__ = [
    "DEGRADED_STATUSES",
    "EventsV1Change",
    "FINGERPRINT_DUP_MARK",
    "MARKER_DDL",
    "PHASE_BACKFILL_GUARD",
    "PHASE_BACKUP",
    "PHASE_BACKUP_DELETE_PENDING",
    "PHASE_COMPACT",
    "PHASE_COMPACT_PENDING",
    "PHASE_DELETE_BACKUP",
    "PHASE_DONE",
    "PHASE_PROBE",
    "PHASE_SCRUB",
    "PHASE_VERIFY",
    "PHASE_VERIFY_FAILED",
    "PrivacyScrubResult",
    "PrivacyScrubStatus",
    "SCRUB_VERSION",
    "VerifyReport",
    "ensure_marker_table",
    "maybe_run_privacy_scrub",
    "privacy_scrub_status",
    "run_privacy_scrub",
    "scrub_error_text",
    "scrub_events_v1_row",
    "scrub_interaction_metadata",
    "scrub_legacy_event_row",
    "verify_privacy_scrub",
]
