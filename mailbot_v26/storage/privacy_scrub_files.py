"""File-level steps of the WP3a privacy scrub: backup copy, compaction, deletion.

- the pre-scrub backup is a consistent copy through the SQLite backup API,
  switched to a rollback journal so it is one file (``<db>.prescrub-<UTC>``);
- compaction is wal_checkpoint(TRUNCATE), VACUUM, wal_checkpoint(TRUNCATE)
  until no free page and an empty WAL remain: then no old row version is
  left in the database file or its WAL; a busy database is retried with
  backoff and reported, never waited on for long;
- deletion retries Windows sharing locks (antivirus, indexer).

Paths and error classes only in logs, never file content.
"""

from __future__ import annotations

import logging
import os
import shutil
import sqlite3
import time
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path

from mailbot_v26.storage.privacy_scrub_targets import quick_check, row_counts
from mailbot_v26.storage.sqlite_uri import sqlite_readonly_uri

logger = logging.getLogger("mailbot")

BUSY_TIMEOUT_MS = 10_000
SHORT_BUSY_TIMEOUT_MS = 2_000
BACKUP_INFIX = ".prescrub-"
# Waits between the attempts of a step another process can block.
COMPACT_RETRY_SECONDS = (1.0, 2.0, 4.0)
DELETE_RETRY_SECONDS = (0.5, 1.0, 2.0)

# Backoff waits (a seam for tests).
sleep = time.sleep


def file_size(path: Path) -> int:
    try:
        return path.stat().st_size
    except OSError:
        return 0


def wal_path(db_path: Path) -> Path:
    return db_path.with_name(f"{db_path.name}-wal")


def db_bytes(db_path: Path) -> int:
    """The database file and its WAL, as they take space on disk."""
    return file_size(db_path) + file_size(wal_path(db_path))


def free_bytes(folder: Path) -> int:
    return int(shutil.disk_usage(folder).free)


def remove_file(path: Path) -> None:
    os.remove(path)


def backup_target(db_path: Path) -> Path:
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    return db_path.with_name(f"{db_path.name}{BACKUP_INFIX}{stamp}.sqlite")


def write_backup(conn: sqlite3.Connection, target: Path) -> None:
    """Consistent copy through the SQLite backup API, as one self-contained file."""
    with closing(sqlite3.connect(target)) as destination:
        conn.backup(destination)
        destination.execute("PRAGMA journal_mode = DELETE")


def backup_files(backup: Path) -> tuple[Path, ...]:
    """The pre-scrub copy and the SQLite files that can appear next to it."""
    suffixes = ("-journal", "-wal", "-shm")
    return (backup, *(backup.with_name(f"{backup.name}{suffix}") for suffix in suffixes))


def check_backup(target: Path) -> tuple[str, dict[str, dict[str, int]]]:
    """(quick_check, row counts) of the copy, read-only; ("missing", {}) without one."""
    if not target.exists():
        return "missing", {}
    with closing(sqlite3.connect(sqlite_readonly_uri(target), uri=True)) as backup:
        return quick_check(backup), row_counts(backup)


def wal_checkpoint(conn: sqlite3.Connection) -> int:
    """PRAGMA wal_checkpoint(TRUNCATE); its ``busy`` flag (0 = done)."""
    return int(conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()[0])


def _compact_once(conn: sqlite3.Connection, db_path: Path) -> bool:
    wal = str(conn.execute("PRAGMA journal_mode").fetchone()[0]).lower() == "wal"
    if wal and wal_checkpoint(conn) != 0:
        return False
    conn.execute("VACUUM")
    if wal and wal_checkpoint(conn) != 0:
        return False
    if int(conn.execute("PRAGMA freelist_count").fetchone()[0]) != 0:
        return False
    return not wal or file_size(wal_path(db_path)) == 0


def compact(conn: sqlite3.Connection, db_path: Path) -> bool:
    """True once the file has no free page and the WAL is empty; False when busy.

    Each attempt waits at most SHORT_BUSY_TIMEOUT_MS for other connections;
    a busy attempt is retried after each wait of COMPACT_RETRY_SECONDS.
    """
    conn.execute(f"PRAGMA busy_timeout = {SHORT_BUSY_TIMEOUT_MS}")
    try:
        for attempt, wait in enumerate((*COMPACT_RETRY_SECONDS, None), start=1):
            try:
                if _compact_once(conn, db_path):
                    return True
                reason = "busy"
            except sqlite3.OperationalError as exc:
                reason = type(exc).__name__
            if wait is None:
                return False
            logger.info(
                "privacy_scrub_compact_retry attempt=%d reason=%s wait_seconds=%.1f",
                attempt,
                reason,
                wait,
            )
            sleep(wait)
        return False
    finally:
        conn.execute(f"PRAGMA busy_timeout = {BUSY_TIMEOUT_MS}")


def empty_wal_quickly(conn: sqlite3.Connection) -> None:
    """Truncate the WAL holding old versions of tail rows (best effort, short wait)."""
    conn.execute(f"PRAGMA busy_timeout = {SHORT_BUSY_TIMEOUT_MS}")
    try:
        if wal_checkpoint(conn) != 0:
            logger.info("privacy_scrub_tail_checkpoint_busy: the WAL empties at a later checkpoint")
    except sqlite3.OperationalError as exc:
        logger.info("privacy_scrub_tail_checkpoint_failed error_class=%s", type(exc).__name__)
    finally:
        conn.execute(f"PRAGMA busy_timeout = {BUSY_TIMEOUT_MS}")


def delete_with_retries(path: Path) -> OSError | None:
    """Delete one file, retrying sharing locks; the last error, if any (missing = done)."""
    error: OSError | None = None
    for wait in (*DELETE_RETRY_SECONDS, None):
        try:
            remove_file(path)
            return None
        except FileNotFoundError:
            return None
        except OSError as exc:
            error = exc
        if wait is None:
            break
        sleep(wait)
    return error


__all__ = [
    "BACKUP_INFIX",
    "BUSY_TIMEOUT_MS",
    "COMPACT_RETRY_SECONDS",
    "DELETE_RETRY_SECONDS",
    "SHORT_BUSY_TIMEOUT_MS",
    "backup_files",
    "backup_target",
    "check_backup",
    "compact",
    "db_bytes",
    "delete_with_retries",
    "empty_wal_quickly",
    "file_size",
    "free_bytes",
    "remove_file",
    "wal_checkpoint",
    "wal_path",
    "write_backup",
]
