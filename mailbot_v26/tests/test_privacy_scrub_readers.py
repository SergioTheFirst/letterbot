"""WP3a step 5: readers R1-R4 answer the same before and after the scrub.

The databases are the synthetic ones the W2 reader tests use (raw rows as
older releases stored them); here the real migration (run_privacy_scrub,
with backup and compaction) rewrites them instead of a test helper.
"""

from __future__ import annotations

import json
import sqlite3
from contextlib import closing
from datetime import timedelta
from pathlib import Path

import pytest

from mailbot_v26.events.privacy import contains_raw_text
from mailbot_v26.storage import privacy_scrub_files
from mailbot_v26.storage.privacy_scrub import run_privacy_scrub
from mailbot_v26.tests.test_privacy_reader_characterization import (
    _NOW,
    _OTHER_SENDER,
    _SENDER,
    _SUBJECT,
    ACCOUNT,
    _insert_baseline_chain,
    _insert_legacy_email_received,
    _new_db,
    _relationship_db,
    _reminder_chain_detail,
)
from mailbot_v26.tests.test_privacy_readers_derived import (
    _attention_db,
    _attention_views,
    _relationship_views,
    _uncertainty_db,
    _uncertainty_views,
)


@pytest.fixture(autouse=True)
def _no_backoff(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(privacy_scrub_files, "sleep", lambda _seconds: None)


def _scrub(db_path: Path) -> None:
    result = run_privacy_scrub(db_path)
    assert result.status == "done", result
    with closing(sqlite3.connect(db_path)) as conn:
        texts = [
            str(text)
            for query in (
                "SELECT COALESCE(payload_json, payload) FROM events_v1",
                "SELECT payload FROM events",
            )
            for (text,) in conn.execute(query)
        ]
    assert texts
    assert not any(contains_raw_text(json.loads(text)) for text in texts)


_R1_CURRENT_SUBJECTS = (
    _SUBJECT,
    "Re: Re: Reminder: Invoice 42",
    "re: reminder: invoice 42",
    "Another subject",
    "   ",
)


def _reminder_chains(db_path: Path) -> list[str | None]:
    return [
        _reminder_chain_detail(db_path, subject=subject, from_email=sender)
        for subject in _R1_CURRENT_SUBJECTS
        for sender in (_SENDER, "someone@else.example")
    ]


def test_r1_reminder_chains_are_unchanged(tmp_path: Path) -> None:
    db_path = _new_db(tmp_path, with_subject_key=True)
    with closing(sqlite3.connect(db_path)) as conn:
        _insert_baseline_chain(conn)
        for days_ago, subject in (
            (3, "RE:   reminder:   INVOICE 42 "),
            (4, "Another subject"),
            (5, "Fwd: Re: Reminder: Invoice 42"),
            (6, ""),
        ):
            _insert_legacy_email_received(
                conn,
                ts=_NOW - timedelta(days=days_ago),
                payload={
                    "account_email": ACCOUNT,
                    "from_email": _OTHER_SENDER,
                    "subject": subject,
                    "mail_type": "PAYMENT_REMINDER",
                },
            )
        conn.commit()
    before = _reminder_chains(db_path)
    assert {"2", "3", "4"} & set(filter(None, before))

    _scrub(db_path)

    assert _reminder_chains(db_path) == before


def test_r2_uncertainty_queue_is_unchanged(tmp_path: Path) -> None:
    db_path = _uncertainty_db(tmp_path)
    before = _uncertainty_views(db_path)

    _scrub(db_path)

    assert _uncertainty_views(db_path) == before


def test_r3_weekly_attention_is_unchanged(tmp_path: Path) -> None:
    db_path = _attention_db(tmp_path)
    before = _attention_views(db_path)

    _scrub(db_path)

    assert _attention_views(db_path) == before


def test_r4_sender_trust_profiles_are_unchanged(tmp_path: Path) -> None:
    db_path = _relationship_db(tmp_path)
    before = _relationship_views(db_path)

    _scrub(db_path)

    assert _relationship_views(db_path) == before
