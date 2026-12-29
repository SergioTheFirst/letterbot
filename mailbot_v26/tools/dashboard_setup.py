"""Interactive Windows launchers only. Run Settings before the worker exists."""
from __future__ import annotations

import logging
import time
import webbrowser
from pathlib import Path

from mailbot_v26.config_loader import load_storage_config, load_web_config
from mailbot_v26.tools.config_bootstrap import check_config_ready
from mailbot_v26.web_observability.accounts_status import (
    FILE_OK, all_issues, read_accounts_file,
)

logger = logging.getLogger(__name__)


def _ready(folder: Path) -> bool:
    accounts = read_accounts_file(folder)
    return (
        accounts.state == FILE_OK
        and not any(issue.blocking for issue in all_issues(accounts))
        and check_config_ready(folder)[0]
    )


def configure_if_needed(folder: Path) -> None:
    if _ready(folder):
        return
    from mailbot_v26.web_observability.app import start_web_in_thread

    port = load_web_config(folder).port or 8787
    url = f"http://127.0.0.1:{port}/accounts#settings-editor-title"
    try:
        server = start_web_in_thread(
            config_dir=folder, db_path=load_storage_config(folder).db_path,
            host="127.0.0.1", port=port,
        )
    except (OSError, RuntimeError) as exc:
        logger.warning("dashboard_setup_failed error_class=%s", type(exc).__name__)
        print("[WARN] Settings could not start. Check the dashboard port and configuration.")
        return
    try:
        print(f"[SETUP] {url}", flush=True)
        print("[SETUP] Choose MAX or Telegram, then add a mailbox. Letterbot will start automatically.")
        if not webbrowser.open(url):
            print("[SETUP] Open the link above on this computer.")
        while not _ready(folder):
            time.sleep(1)
        # Give the browser time to render the confirmation after the atomic save.
        time.sleep(2)
    finally:
        server.shutdown()
        server.server_close()
