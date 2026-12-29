"""Worker acknowledgement shared with the read-only dashboard across processes.

The editor's ETag is keyed per process. Never publish a hash of accounts.ini.
Compare the identity of the atomic file replacement on the server instead.
"""
from __future__ import annotations

import json
import logging
import time
from datetime import datetime, timezone
from pathlib import Path

logger = logging.getLogger(__name__)
_NAME = ".letterbot-route.json"


def route_version(folder: Path) -> list[int]:
    stat = (folder / "accounts.ini").stat()
    return [stat.st_ino, stat.st_mtime_ns, stat.st_size]


class RouteStatus:
    def __init__(self, folder: Path, interval: int = 120):
        self.path = folder / _NAME
        self.ttl = max(600, int(interval) * 3)
        self.version: list[int] | None = None
        self.applied_at: str | None = None

    def publish(self, version: list[int] | None, channel: str | None, status: str = "applied") -> None:
        if channel is None:
            self.applied_at = None
        elif self.version != version or self.applied_at is None:
            self.applied_at = datetime.now(timezone.utc).isoformat(timespec="seconds")
        self.version = version
        record = {
            "version": version, "channel": channel, "status": status,
            "applied_at": self.applied_at, "expires": time.time() + self.ttl,
        }
        try:
            tmp = self.path.with_suffix(".tmp")
            tmp.write_text(json.dumps(record), encoding="utf-8")
            tmp.replace(self.path)
        except OSError as exc:
            logger.warning("route_status_write_failed error_class=%s", type(exc).__name__)

    def close(self) -> None:
        try:
            self.path.unlink(missing_ok=True)
        except OSError as exc:
            logger.warning("route_status_close_failed error_class=%s", type(exc).__name__)


def read_route_status(folder: Path | None) -> dict[str, object]:
    unknown = {"applied": None, "applied_at": None}
    if folder is None:
        return unknown
    try:
        record = json.loads((folder / _NAME).read_text(encoding="utf-8"))
        if not isinstance(record, dict) or float(record["expires"]) < time.time():
            return unknown
        version = route_version(folder)
    except (OSError, ValueError, TypeError, KeyError):
        return unknown
    state = record.get("status")
    if record.get("version") != version:
        state = "pending"
    if state in ("restart_required", "invalid", "pending"):
        return {"applied": False, "status": state, "channel": None, "applied_at": None}
    if state != "applied" or record.get("channel") not in ("Telegram", "MAX"):
        return unknown
    try:
        applied_at = datetime.fromisoformat(record["applied_at"]).isoformat()
    except (KeyError, TypeError, ValueError):
        return unknown
    return {"applied": True, "status": state, "channel": record["channel"], "applied_at": applied_at}
