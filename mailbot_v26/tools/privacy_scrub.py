"""Privacy scrub of stored events (WP3a): --status, --run, --verify.

    python -m mailbot_v26.tools.privacy_scrub --status [--db PATH]
    python -m mailbot_v26.tools.privacy_scrub --run [--db PATH] [--backups-dir DIR]
    python -m mailbot_v26.tools.privacy_scrub --verify [--db PATH]

Letterbot runs the same one-time scrub at start (storage.privacy_scrub);
``--run`` does it now. It takes Letterbot's instance lock itself and refuses
while Letterbot (or another maintenance run) holds it. ``--status`` and
``--verify`` open the database read-only and never change it. The output
shows counts, phases and paths only, never row content.

Exit codes: 0 done / clean; 1 not finished yet or problems found; 2 database
missing or the lock could not be checked; 3 Letterbot is running.
"""

from __future__ import annotations

import argparse
from collections.abc import Mapping
from pathlib import Path

from mailbot_v26.config.paths import app_root, runtime_log_path
from mailbot_v26.config_loader import ConfigError, load_storage_config
from mailbot_v26.storage.privacy_scrub import (
    PrivacyScrubResult,
    PrivacyScrubStatus,
    VerifyReport,
    privacy_scrub_status,
    run_privacy_scrub,
    verify_privacy_scrub,
)
from mailbot_v26.system.instance_lock import (
    InstanceLockError,
    acquire_instance_lock,
    instance_lock_path,
)

EXIT_OK = 0
EXIT_NOT_FINISHED = 1
EXIT_UNAVAILABLE = 2
EXIT_RUNNING = 3

_ERROR_TARGETS = ("emails.error_last", "queue.last_error", "telegram_snooze.last_error")


def _resolve_db_path(base_dir: Path) -> Path:
    config_dir = base_dir / "mailbot_v26" / "config"
    try:
        return load_storage_config(config_dir).db_path
    except ConfigError:
        return base_dir / "data" / "mailbot.sqlite"


def _counts(values: Mapping[str, int], names: tuple[str, ...] | None = None) -> str:
    items = [(name, int(values.get(name, 0) or 0)) for name in (names or tuple(values))]
    return ", ".join(f"{name}={count}" for name, count in items) or "none"


def _changed_line(changed: Mapping[str, int]) -> str:
    stores = {name: count for name, count in changed.items() if name not in _ERROR_TARGETS}
    errors = sum(int(changed.get(name, 0) or 0) for name in _ERROR_TARGETS)
    return f"{_counts(stores)}, error columns={errors}"


def _old_backups_line(count: int) -> str:
    return (
        f"Old backup archives that may hold the Telegram bot token: {count}. "
        "Rotate the token (@BotFather), put the new one into accounts.ini, "
        "then delete those archives."
    )


def format_status(status: PrivacyScrubStatus) -> str:
    lines = ["Letterbot privacy scrub of stored events", f"DB: {status.db_path}"]
    if status.state == "not_started":
        lines.append(
            "State: not started. Letterbot runs it at its next start "
            "(or use --run while Letterbot is stopped)."
        )
        lines.append(f"Rows to scan: {_counts(status.pending)}")
        return "\n".join(lines)
    lines.append(f"State: {status.state} (scrub version {status.scrub_version})")
    lines.append(f"Started: {status.started_at or '-'}  Completed: {status.completed_at or '-'}")
    lines.append(f"Rows changed: {_changed_line(status.changed)}")
    lines.append(f"Fingerprint collisions kept as duplicates: {status.collisions}")
    lines.append(f"Rows not scanned yet: {_counts(status.pending)}")
    if status.backup_path:
        present = "present" if status.backup_exists else "missing"
        lines.append(
            f"Pre-scrub backup ({present}, deleted when the scrub finishes): "
            f"{status.backup_path}"
        )
    if status.last_verify:
        outcome = "ok" if status.last_verify.get("ok") else "problems"
        lines.append(
            f"Last check: {outcome} at {status.last_verify.get('at', '-')} "
            f"({status.last_verify.get('detail', '')})"
        )
    if status.old_backups:
        lines.append(_old_backups_line(status.old_backups))
    if status.last_error:
        lines.append(f"Last error: {status.last_error}")
    return "\n".join(lines)


def format_verify(db_path: Path, report: VerifyReport) -> str:
    lines = [
        "Letterbot privacy scrub: verify (read-only)",
        f"DB: {db_path}",
        f"Rows checked: {_counts(report.rows_checked)}",
        f"Result: {'OK' if report.ok else 'PROBLEMS FOUND'}",
    ]
    if report.raw_text_rows:
        lines.append(
            f"Rows with a raw subject, body summary or summary key: {_counts(report.raw_text_rows)}"
        )
    if report.token_rows:
        lines.append(f"Rows with a Telegram bot token: {_counts(report.token_rows)}")
    if report.unscrubbed_rows:
        lines.append(f"Rows the scrub would still change: {_counts(report.unscrubbed_rows)}")
    if report.prompt_rows:
        lines.append(f"Decision traces with a stored prompt: {report.prompt_rows}")
    for table, (expected, actual) in sorted(report.row_count_mismatches.items()):
        lines.append(f"Row count changed: {table} expected={expected} now={actual}")
    lines.append(f"quick_check: {report.quick_check}")
    return "\n".join(lines)


def format_result(result: PrivacyScrubResult, status: PrivacyScrubStatus) -> str:
    lines = [
        "Letterbot privacy scrub: run",
        f"DB: {status.db_path}",
        f"Result: {result.status} (phase {result.phase})",
        f"Rows changed in this run: {_changed_line(result.changed)}",
    ]
    if result.collisions:
        lines.append(f"Fingerprint collisions kept as duplicates: {result.collisions}")
    if result.degraded:
        lines.append(
            f"Not finished: {result.error or result.status}. Run it again later; "
            "Letterbot also retries at its next start."
        )
    if status.old_backups:
        lines.append(_old_backups_line(status.old_backups))
    return "\n".join(lines)


def _run(db_path: Path, backups_dir: Path) -> int:
    try:
        lock = acquire_instance_lock(db_path)
    except InstanceLockError as exc:
        print(f"[ERROR] Cannot check whether Letterbot is running: {exc}")
        return EXIT_UNAVAILABLE
    if lock is None:
        print(
            f"[ERROR] Letterbot is running (lock: {instance_lock_path(db_path)}). "
            "Stop it first; it also runs this scrub at start."
        )
        return EXIT_RUNNING
    try:
        result = run_privacy_scrub(
            db_path,
            backups_dir=backups_dir,
            announce=lambda rows: print(
                f"Scrubbing {rows} stored rows; this can take a few minutes."
            ),
        )
    except Exception as exc:
        print(
            f"[ERROR] The privacy scrub stopped ({type(exc).__name__}); details are in the log. "
            "The next run continues where it stopped."
        )
        return EXIT_NOT_FINISHED
    finally:
        lock.release()
    print(format_result(result, privacy_scrub_status(db_path)))
    return EXIT_NOT_FINISHED if result.degraded else EXIT_OK


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        prog="python -m mailbot_v26.tools.privacy_scrub",
        description="One-time privacy scrub of stored events (subjects, summaries, bot tokens).",
    )
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--status", action="store_true", help="Show the scrub state (read-only).")
    mode.add_argument("--run", action="store_true", help="Scrub now (Letterbot must be stopped).")
    mode.add_argument(
        "--verify", action="store_true", help="Check every stored row, change nothing (read-only)."
    )
    parser.add_argument("--db", type=Path, help="Database path (default: settings.ini [storage]).")
    parser.add_argument(
        "--backups-dir",
        type=Path,
        help="Folder with backup archives to count (default: <Letterbot folder>/backups).",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    db_path = Path(args.db) if args.db else _resolve_db_path(app_root())
    if not db_path.exists():
        print(f"Database not found: {db_path}")
        return EXIT_UNAVAILABLE
    if args.status:
        print(format_status(privacy_scrub_status(db_path)))
        return EXIT_OK
    if args.verify:
        report = verify_privacy_scrub(db_path)
        print(format_verify(db_path, report))
        return EXIT_OK if report.ok else EXIT_NOT_FINISHED
    backups_dir = Path(args.backups_dir) if args.backups_dir else app_root() / "backups"
    return _run(db_path, backups_dir)


if __name__ == "__main__":
    from mailbot_v26.observability import configure_logging

    configure_logging(log_path=runtime_log_path())
    raise SystemExit(main())
