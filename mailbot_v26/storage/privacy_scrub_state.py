"""Marker of the WP3a privacy scrub: table privacy_scrub_state (one row, id = 1).

It records how far the scrub got so every phase resumes after a crash: the
phase, a cursor (last rowid scanned per append-only table, committed in the
same transaction as the rows it covers), counts, the pre-scrub backup path,
the id of the subject-hash key and the last error code. Counts, phases,
paths and error classes only, never row content.
"""

from __future__ import annotations

import json
import logging
import sqlite3
from collections.abc import Mapping
from dataclasses import dataclass, field, replace
from datetime import datetime, timezone
from typing import Any

logger = logging.getLogger("mailbot")

SCRUB_VERSION = 1

PHASE_PROBE = "probe"
PHASE_BACKUP = "backup"
PHASE_SCRUB = "scrub"
PHASE_VERIFY = "verify"
PHASE_VERIFY_FAILED = "verify_failed"
PHASE_BACKFILL_GUARD = "backfill_guard"
PHASE_COMPACT = "compact"
PHASE_COMPACT_PENDING = "compact_pending"
PHASE_DELETE_BACKUP = "delete_backup"
PHASE_BACKUP_DELETE_PENDING = "backup_delete_pending"
PHASE_DONE = "done"

# A database path that does not exist: nothing is created, nothing to scrub.
STATUS_MISSING_DB = "missing_db"

# The same columns as storage/schema.sql (a test compares both).
MARKER_DDL = """
CREATE TABLE IF NOT EXISTS privacy_scrub_state (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    scrub_version INTEGER NOT NULL,
    phase TEXT NOT NULL,
    cursor_json TEXT NOT NULL DEFAULT '{}',
    counts_json TEXT NOT NULL DEFAULT '{}',
    backup_path TEXT,
    key_id TEXT,
    started_at TEXT,
    updated_at TEXT,
    completed_at TEXT,
    last_error TEXT
)
"""


@dataclass(frozen=True)
class ScrubState:
    phase: str = PHASE_PROBE
    scrub_version: int = SCRUB_VERSION
    cursor: Mapping[str, int] = field(default_factory=dict)
    counts: Mapping[str, Any] = field(default_factory=dict)
    backup_path: str | None = None
    key_id: str | None = None
    started_at: str | None = None
    completed_at: str | None = None
    last_error: str | None = None


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def ensure_marker_table(conn: sqlite3.Connection) -> None:
    """Create privacy_scrub_state (the same DDL as storage/schema.sql)."""
    conn.execute(MARKER_DDL)


def _json_object(text: object, what: str) -> dict[str, Any]:
    if not text:
        return {}
    try:
        value = json.loads(str(text))
    except ValueError:
        logger.warning("privacy_scrub_state_unreadable field=%s: starting it over", what)
        return {}
    return value if isinstance(value, dict) else {}


def read_state(conn: sqlite3.Connection) -> ScrubState | None:
    row = conn.execute(
        "SELECT scrub_version, phase, cursor_json, counts_json, backup_path, key_id, "
        "started_at, completed_at, last_error FROM privacy_scrub_state WHERE id = 1"
    ).fetchone()
    if row is None:
        return None
    cursor = _json_object(row[2], "cursor_json")
    return ScrubState(
        phase=str(row[1] or PHASE_PROBE),
        scrub_version=int(row[0] or 0),
        cursor={str(name): value for name, value in cursor.items() if isinstance(value, int)},
        counts=_json_object(row[3], "counts_json"),
        backup_path=row[4],
        key_id=row[5],
        started_at=row[6],
        completed_at=row[7],
        last_error=row[8],
    )


def write_state(conn: sqlite3.Connection, state: ScrubState) -> None:
    """Upsert the marker inside the caller's transaction."""
    conn.execute(
        """
        INSERT INTO privacy_scrub_state (
            id, scrub_version, phase, cursor_json, counts_json, backup_path,
            key_id, started_at, updated_at, completed_at, last_error
        ) VALUES (1, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(id) DO UPDATE SET
            scrub_version = excluded.scrub_version,
            phase = excluded.phase,
            cursor_json = excluded.cursor_json,
            counts_json = excluded.counts_json,
            backup_path = excluded.backup_path,
            key_id = excluded.key_id,
            started_at = excluded.started_at,
            updated_at = excluded.updated_at,
            completed_at = excluded.completed_at,
            last_error = excluded.last_error
        """,
        (
            state.scrub_version,
            state.phase,
            json.dumps(dict(state.cursor), sort_keys=True),
            json.dumps(dict(state.counts), sort_keys=True),
            state.backup_path,
            state.key_id,
            state.started_at,
            utc_now(),
            state.completed_at,
            state.last_error,
        ),
    )


def rollback(conn: sqlite3.Connection) -> None:
    if conn.in_transaction:
        conn.execute("ROLLBACK")


def commit_state(conn: sqlite3.Connection, state: ScrubState) -> ScrubState:
    """Write the marker in its own BEGIN IMMEDIATE transaction."""
    conn.execute("BEGIN IMMEDIATE")
    try:
        write_state(conn, state)
        conn.execute("COMMIT")
    except BaseException:
        rollback(conn)
        raise
    return state


def with_counts(state: ScrubState, **sections: Any) -> ScrubState:
    return replace(state, counts={**state.counts, **sections})


def added(counts: Mapping[str, Any], section: str, name: str, amount: int) -> dict[str, int]:
    """``counts[section]`` with ``amount`` added to ``name`` (a new dict)."""
    current = counts.get(section)
    totals = dict(current) if isinstance(current, Mapping) else {}
    totals[name] = int(totals.get(name, 0) or 0) + amount
    return totals


__all__ = [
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
    "SCRUB_VERSION",
    "STATUS_MISSING_DB",
    "ScrubState",
    "added",
    "commit_state",
    "ensure_marker_table",
    "read_state",
    "rollback",
    "utc_now",
    "with_counts",
    "write_state",
]
