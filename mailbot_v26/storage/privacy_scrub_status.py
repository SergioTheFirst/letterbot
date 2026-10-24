"""Read-only views of the WP3a privacy scrub (CLI --status/--verify, dashboard, doctor).

Both open the database with ``mode=ro`` plus ``query_only``: they never
create the database, a table or a journal and never change a byte of it.
They return counts, phases and paths only, never row content.
"""

from __future__ import annotations

import sqlite3
from collections.abc import Mapping
from contextlib import closing
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from mailbot_v26.storage.privacy_scrub_state import STATUS_MISSING_DB, ScrubState, read_state
from mailbot_v26.storage.privacy_scrub_targets import (
    APPEND_TABLES,
    VerifyReport,
    build_targets,
    rows_after,
    table_columns,
    verify_stores,
)
from mailbot_v26.storage.sqlite_uri import sqlite_readonly_uri

STATE_NOT_STARTED = "not_started"
VERIFY_BATCH_SIZE = 500


@dataclass(frozen=True)
class PrivacyScrubStatus:
    """The scrub marker as --status, the dashboard and the doctor show it."""

    db_path: Path
    state: str
    scrub_version: int | None = None
    started_at: str | None = None
    completed_at: str | None = None
    changed: Mapping[str, int] = field(default_factory=dict)
    collisions: int = 0
    backup_path: str | None = None
    backup_exists: bool = False
    pending: Mapping[str, int] = field(default_factory=dict)
    old_backups: int = 0
    last_error: str | None = None
    last_verify: Mapping[str, Any] = field(default_factory=dict)


def _connect_readonly(db_path: Path) -> sqlite3.Connection:
    conn = sqlite3.connect(sqlite_readonly_uri(db_path), uri=True)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA query_only = ON")
    return conn


def _read_marker(conn: sqlite3.Connection) -> ScrubState | None:
    return read_state(conn) if table_columns(conn, "privacy_scrub_state") else None


def _existing_old_backups(counts: Mapping[str, Any]) -> int:
    """Recorded pre-scrub backup archives that still exist (names stay private)."""
    recorded = counts.get("old_backups")
    if not isinstance(recorded, Mapping) or not isinstance(recorded.get("files"), list):
        return 0
    folder = Path(str(recorded.get("dir") or ""))
    return sum(1 for name in recorded["files"] if (folder / str(name)).is_file())


def _mapping(value: object) -> dict[str, Any]:
    return dict(value) if isinstance(value, Mapping) else {}


def privacy_scrub_status(db_path: Path | str) -> PrivacyScrubStatus:
    """Read-only state of the scrub; never creates or changes the database."""
    path = Path(db_path)
    if not path.exists():
        return PrivacyScrubStatus(db_path=path, state=STATUS_MISSING_DB)
    with closing(_connect_readonly(path)) as conn:
        state = _read_marker(conn)
        cursor = state.cursor if state is not None else {}
        pending = {
            table: rows_after(conn, table, int(cursor.get(table, 0)))
            for table in APPEND_TABLES
            if table_columns(conn, table)
        }
    if state is None:
        return PrivacyScrubStatus(db_path=path, state=STATE_NOT_STARTED, pending=pending)
    backup = state.backup_path
    return PrivacyScrubStatus(
        db_path=path,
        state=state.phase,
        scrub_version=state.scrub_version,
        started_at=state.started_at,
        completed_at=state.completed_at,
        changed=_mapping(state.counts.get("changed")),
        collisions=int(state.counts.get("collisions", 0) or 0),
        backup_path=backup,
        backup_exists=bool(backup) and Path(str(backup)).exists(),
        pending=pending,
        old_backups=_existing_old_backups(state.counts),
        last_error=state.last_error,
        last_verify=_mapping(state.counts.get("verify")),
    )


def verify_privacy_scrub(
    db_path: Path | str, *, batch_size: int = VERIFY_BATCH_SIZE
) -> VerifyReport:
    """Full read-only check that no stored row still holds raw text or a token."""
    path = Path(db_path)
    if not path.exists():
        raise FileNotFoundError(path)
    with closing(_connect_readonly(path)) as conn:
        state = _read_marker(conn)
        baseline = _mapping(state.counts.get("baseline")) if state is not None else {}
        return verify_stores(conn, build_targets(conn), baseline, batch_size)


__all__ = [
    "PrivacyScrubStatus",
    "STATE_NOT_STARTED",
    "privacy_scrub_status",
    "verify_privacy_scrub",
]
