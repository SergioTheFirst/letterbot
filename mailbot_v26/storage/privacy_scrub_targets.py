"""The stores the WP3a privacy scrub walks, and its full-scan verification.

Each target reads one table in rowid order in batches, plans the change of a
row with the pure functions of storage.privacy_scrub_rows and applies it.
Append-only stores (events_v1, events, interaction_events, decision_traces)
are walked behind a persisted cursor; the error columns of emails, queue and
telegram_snooze are updated in place, so every run walks them whole. A
missing table or column is skipped with an info log.
"""

from __future__ import annotations

import logging
import sqlite3
from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass
from typing import Any

from mailbot_v26.events.privacy import contains_raw_text, contains_secret
from mailbot_v26.storage.privacy_scrub_rows import (
    EventsV1Change,
    column_text,
    decode_json,
    scrub_error_text,
    scrub_events_v1_row,
    scrub_interaction_metadata,
    scrub_legacy_event_row,
)

logger = logging.getLogger("mailbot")

FINGERPRINT_DUP_MARK = ":scrub-dup:"
APPEND_TABLES = ("events_v1", "events", "interaction_events", "decision_traces")
ERROR_COLUMNS = (
    ("emails", "error_last"),
    ("queue", "last_error"),
    ("telegram_snooze", "last_error"),
)
TARGET_NAMES = APPEND_TABLES + tuple(f"{table}.{column}" for table, column in ERROR_COLUMNS)
# Tables whose rows verify proves were all kept. Not ``queue``: a work queue
# whose finished items are deleted by design between two runs.
COUNTED_TABLES = APPEND_TABLES + ("emails", "telegram_snooze")

_V1_COLUMNS = (
    "event_type",
    "ts_utc",
    "account_id",
    "entity_id",
    "email_id",
    "payload",
    "payload_json",
    "schema_version",
    "fingerprint",
)


@dataclass(frozen=True)
class ScrubTarget:
    """One store: how to read a batch, plan the change of a row and apply it."""

    name: str
    select_sql: str
    plan: Callable[[sqlite3.Row, bytes | None], Any]
    apply: Callable[[sqlite3.Connection, sqlite3.Row, Any], bool]
    raw_columns: tuple[str, ...] = ()
    # False for error texts: plain strings, only checked for tokens.
    json_columns: bool = True
    persist_cursor: bool = True


def _plan_events_v1(row: sqlite3.Row, _key: bytes | None) -> EventsV1Change | None:
    return scrub_events_v1_row(row)


def _plan_legacy(row: sqlite3.Row, key: bytes | None) -> str | None:
    return scrub_legacy_event_row(row["type"], row["payload"], subject_key=key)


def _plan_interaction(row: sqlite3.Row, _key: bytes | None) -> str | None:
    return scrub_interaction_metadata(row["metadata"])


def _plan_trace(row: sqlite3.Row, _key: bytes | None) -> str | None:
    return "" if row["has_prompt"] else None


def _plan_error(row: sqlite3.Row, _key: bytes | None) -> str | None:
    return scrub_error_text(row["value"])


def _apply_events_v1(columns: tuple[str, ...]):
    assignments = ", ".join(f"{name} = ?" for name in columns)
    update_sql = f"UPDATE events_v1 SET {assignments}, fingerprint = ? WHERE rowid = ?"

    def apply(conn: sqlite3.Connection, row: sqlite3.Row, change: EventsV1Change) -> bool:
        """Write the change; True when its fingerprint collided (kept, suffixed)."""
        rid = int(row["rid"])
        fingerprint = change.fingerprint
        collided = False
        if fingerprint != row["fingerprint"]:
            clash = conn.execute(
                "SELECT 1 FROM events_v1 WHERE fingerprint = ? AND rowid != ? LIMIT 1",
                (fingerprint, rid),
            ).fetchone()
            if clash is not None:
                fingerprint = f"{fingerprint}{FINGERPRINT_DUP_MARK}{rid}"
                collided = True
                logger.info("privacy_scrub_fingerprint_collision event_id=%d", rid)
        values = {"payload": change.payload, "payload_json": change.payload_json}
        conn.execute(update_sql, (*(values[name] for name in columns), fingerprint, rid))
        return collided

    return apply


def _apply_text(update_sql: str):
    def apply(conn: sqlite3.Connection, row: sqlite3.Row, new_text: str) -> bool:
        conn.execute(update_sql, (new_text, int(row["rid"])))
        return False

    return apply


def table_columns(conn: sqlite3.Connection, table: str) -> frozenset[str]:
    """Column names of ``table`` (empty when it does not exist)."""
    # ``table`` is one of this module's constants, never input.
    return frozenset(str(row[1]) for row in conn.execute(f"PRAGMA table_info({table})"))


def _select(table: str, wanted: tuple[str, ...], present: frozenset[str]) -> str:
    columns = ", ".join(name if name in present else f"NULL AS {name}" for name in wanted)
    return (
        f"SELECT rowid AS rid, {columns} FROM {table} "
        "WHERE rowid > ? ORDER BY rowid LIMIT ?"
    )


def _skipped(name: str, present: frozenset[str]) -> None:
    reason = "missing_table" if not present else "missing_column"
    logger.info("privacy_scrub_table_skipped table=%s reason=%s", name, reason)


def _events_v1_target(conn: sqlite3.Connection) -> ScrubTarget | None:
    present = table_columns(conn, "events_v1")
    payload_columns = tuple(name for name in ("payload", "payload_json") if name in present)
    if not payload_columns or "fingerprint" not in present:
        _skipped("events_v1", present)
        return None
    return ScrubTarget(
        name="events_v1",
        select_sql=_select("events_v1", _V1_COLUMNS, present),
        plan=_plan_events_v1,
        apply=_apply_events_v1(payload_columns),
        raw_columns=("payload", "payload_json"),
    )


def _text_target(
    conn: sqlite3.Connection,
    table: str,
    wanted: tuple[str, ...],
    column: str,
    plan: Callable[[sqlite3.Row, bytes | None], Any],
) -> ScrubTarget | None:
    present = table_columns(conn, table)
    if not set(wanted) <= present:
        _skipped(table, present)
        return None
    return ScrubTarget(
        name=table,
        select_sql=_select(table, wanted, present),
        plan=plan,
        apply=_apply_text(f"UPDATE {table} SET {column} = ? WHERE rowid = ?"),
        raw_columns=(column,),
    )


def _trace_target(conn: sqlite3.Connection) -> ScrubTarget | None:
    present = table_columns(conn, "decision_traces")
    if "prompt_full" not in present:
        _skipped("decision_traces", present)
        return None
    return ScrubTarget(
        name="decision_traces",
        select_sql=(
            "SELECT rowid AS rid, "
            "(prompt_full IS NOT NULL AND prompt_full != '') AS has_prompt "
            "FROM decision_traces WHERE rowid > ? ORDER BY rowid LIMIT ?"
        ),
        plan=_plan_trace,
        apply=_apply_text("UPDATE decision_traces SET prompt_full = ? WHERE rowid = ?"),
    )


def _error_target(conn: sqlite3.Connection, table: str, column: str) -> ScrubTarget | None:
    name = f"{table}.{column}"
    present = table_columns(conn, table)
    if column not in present:
        _skipped(name, present)
        return None
    return ScrubTarget(
        name=name,
        select_sql=(
            f"SELECT rowid AS rid, {column} AS value FROM {table} "
            f"WHERE rowid > ? AND {column} IS NOT NULL AND {column} != '' "
            "ORDER BY rowid LIMIT ?"
        ),
        plan=_plan_error,
        apply=_apply_text(f"UPDATE {table} SET {column} = ? WHERE rowid = ?"),
        raw_columns=("value",),
        json_columns=False,
        persist_cursor=False,
    )


def build_targets(conn: sqlite3.Connection) -> tuple[ScrubTarget, ...]:
    """The stores this database has, in scrub order."""
    candidates = [
        _events_v1_target(conn),
        _text_target(conn, "events", ("type", "payload"), "payload", _plan_legacy),
        _text_target(conn, "interaction_events", ("metadata",), "metadata", _plan_interaction),
        _trace_target(conn),
        *(_error_target(conn, table, column) for table, column in ERROR_COLUMNS),
    ]
    return tuple(target for target in candidates if target is not None)


def read_batches(
    conn: sqlite3.Connection, target: ScrubTarget, after: int, size: int
) -> Iterator[list[sqlite3.Row]]:
    """Read-only walk over a target in rowid order (probe, verify)."""
    while True:
        rows = conn.execute(target.select_sql, (after, size)).fetchall()
        if not rows:
            return
        yield rows
        if len(rows) < size:
            return
        after = int(rows[-1]["rid"])


def rows_after(conn: sqlite3.Connection, table: str, after: int) -> int:
    row = conn.execute(f"SELECT COUNT(*) FROM {table} WHERE rowid > ?", (after,)).fetchone()
    return int(row[0])


def max_rowid(conn: sqlite3.Connection, table: str) -> int:
    return int(conn.execute(f"SELECT COALESCE(MAX(rowid), 0) FROM {table}").fetchone()[0])


def row_counts(conn: sqlite3.Connection) -> dict[str, dict[str, int]]:
    """Rows and highest rowid of every counted table this database has."""
    counts: dict[str, dict[str, int]] = {}
    for table in COUNTED_TABLES:
        if not table_columns(conn, table):
            continue
        rows, highest = conn.execute(
            f"SELECT COUNT(*), COALESCE(MAX(rowid), 0) FROM {table}"
        ).fetchone()
        counts[table] = {"rows": int(rows), "max_rowid": int(highest)}
    return counts


def quick_check(conn: sqlite3.Connection) -> str:
    results = [str(row[0]) for row in conn.execute("PRAGMA quick_check")]
    return "ok" if results == ["ok"] else "; ".join(results[:3])


# ------------------------------------------------------------------ verify


@dataclass(frozen=True)
class VerifyReport:
    """Full-scan check of a scrubbed database: counts only, never content."""

    rows_checked: Mapping[str, int]
    raw_text_rows: Mapping[str, int]
    token_rows: Mapping[str, int]
    unscrubbed_rows: Mapping[str, int]
    prompt_rows: int
    row_count_mismatches: Mapping[str, tuple[int, int]]
    quick_check: str

    @property
    def ok(self) -> bool:
        return (
            not self.raw_text_rows
            and not self.token_rows
            and not self.unscrubbed_rows
            and self.prompt_rows == 0
            and not self.row_count_mismatches
            and self.quick_check == "ok"
        )

    def summary(self) -> str:
        return (
            f"raw_text={sum(self.raw_text_rows.values())} "
            f"tokens={sum(self.token_rows.values())} "
            f"unscrubbed={sum(self.unscrubbed_rows.values())} "
            f"prompts={self.prompt_rows} "
            f"row_counts={len(self.row_count_mismatches)} "
            f"quick_check={self.quick_check}"
        )


def _row_flags(target: ScrubTarget, row: sqlite3.Row) -> tuple[bool, bool, bool]:
    """(raw text, token, not a fixed point) for one row.

    The fixed-point check runs the target's own plan without a subject key:
    a row that is already scrubbed needs none, a raw one changes anyway.
    """
    raw_text = token = False
    texts = {column_text(row[column]) for column in target.raw_columns} - {None}
    for text in texts:
        token = token or contains_secret(text)
        if target.json_columns:
            decoded, value = decode_json(str(text))
            raw_text = raw_text or (decoded and contains_raw_text(value))
    unscrubbed = target.plan(row, None) is not None
    return raw_text, token, unscrubbed


def _count_mismatches(
    conn: sqlite3.Connection, baseline: Mapping[str, Any]
) -> dict[str, tuple[int, int]]:
    """Tables where a row present in ``baseline`` is gone (rows added later are fine)."""
    mismatches: dict[str, tuple[int, int]] = {}
    for table, expected in baseline.items():
        if not isinstance(expected, Mapping) or table not in COUNTED_TABLES:
            continue
        rows = int(expected.get("rows", 0))
        actual = int(
            conn.execute(
                f"SELECT COUNT(*) FROM {table} WHERE rowid <= ?",
                (int(expected.get("max_rowid", 0)),),
            ).fetchone()[0]
        )
        if actual != rows:
            mismatches[table] = (rows, actual)
    return mismatches


def verify_stores(
    conn: sqlite3.Connection,
    targets: tuple[ScrubTarget, ...],
    baseline: Mapping[str, Any],
    batch_size: int,
) -> VerifyReport:
    """Every row of every target, the stored prompts, row counts, quick_check."""
    checked: dict[str, int] = {}
    flagged: tuple[dict[str, int], dict[str, int], dict[str, int]] = ({}, {}, {})
    for target in targets:
        if target.name == "decision_traces":
            continue  # counted below without reading the prompts
        for rows in read_batches(conn, target, 0, batch_size):
            checked[target.name] = checked.get(target.name, 0) + len(rows)
            for row in rows:
                for flag, totals in zip(_row_flags(target, row), flagged):
                    if flag:
                        totals[target.name] = totals.get(target.name, 0) + 1
    prompt_rows = 0
    if "prompt_full" in table_columns(conn, "decision_traces"):
        prompt_rows = int(
            conn.execute(
                "SELECT COUNT(*) FROM decision_traces "
                "WHERE prompt_full IS NOT NULL AND prompt_full != ''"
            ).fetchone()[0]
        )
    raw_rows, token_rows, unscrubbed_rows = flagged
    return VerifyReport(
        rows_checked=checked,
        raw_text_rows=raw_rows,
        token_rows=token_rows,
        unscrubbed_rows=unscrubbed_rows,
        prompt_rows=prompt_rows,
        row_count_mismatches=_count_mismatches(conn, baseline),
        quick_check=quick_check(conn),
    )


__all__ = [
    "APPEND_TABLES",
    "COUNTED_TABLES",
    "ERROR_COLUMNS",
    "FINGERPRINT_DUP_MARK",
    "ScrubTarget",
    "TARGET_NAMES",
    "VerifyReport",
    "build_targets",
    "max_rowid",
    "quick_check",
    "read_batches",
    "row_counts",
    "rows_after",
    "table_columns",
    "verify_stores",
]
