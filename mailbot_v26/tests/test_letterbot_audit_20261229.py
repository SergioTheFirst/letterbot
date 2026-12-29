"""One-off characterization of 6d868a6. Assertions describe defects, not desired behavior."""
import email
from datetime import timedelta
from unittest.mock import Mock

import pytest

from mailbot_v26 import doctor, start
from mailbot_v26.config_loader import load_config
from mailbot_v26.imap_client import ResilientIMAP
from mailbot_v26.tests import test_imap_cursor_commit as cursor
from mailbot_v26.tests import test_imap_refetch as refetch
from mailbot_v26.tests import test_mail_account_healthcheck as health
from mailbot_v26.tests import test_max_integration as route
from mailbot_v26.tests import test_runtime_health as alerts
from mailbot_v26.tests import test_settings_editor_api as editor
from mailbot_v26.tools.dashboard_setup import _ready
from mailbot_v26.worker.telegram_sender import DeliveryResult

account = cursor.account
scripted = cursor.fake
server = refetch.fake
_clean_env = editor._clean_env


def save(client, csrf, **changes):
    data = {"etag": editor._state(client)["etag"], **changes}
    return editor._post(client, route.SAVE, data, token=csrf).status_code


def test_route_stays_after_login_change(tmp_path):
    folder = editor._config(tmp_path)
    original = load_config(folder)
    with editor._app(tmp_path, folder).test_client() as client:
        token = editor._csrf(client)
        change = {"op": "update", "id": "work_mail", "fields": {"login": "new@gmail.com"}}
        assert save(client, token, changes=[change]) == 200
        assert save(client, token, max=route.MAX) == 200
        assert client.get("/api/settings/applied").get_json()["applied"] is None
    assert load_config(folder).keys.max_delivery.target_id == route.USER
    assert start._reload_max_route(folder, original) is None
    assert original.keys.max_delivery is None


@pytest.mark.parametrize("missing", ["port=993", "use_ssl=true"])
def test_setup_disagrees_with_dashboard(tmp_path, missing):
    config = route.MAILBOX.replace(missing, "") + "[delivery.max]\nenabled=true\nbot_token=fake\ntarget_id=42\n"
    folder = editor._config(tmp_path, accounts=config)
    with editor._app(tmp_path, folder).test_client() as client:
        assert not client.get("/api/accounts/status").get_json()["startup_blocked"]
    assert not _ready(folder)


def test_placeholder_blocks_return_to_default_telegram(tmp_path):
    folder = editor._config(tmp_path, accounts=editor.ACCOUNTS.replace("272250747", "CHANGE_ME"))
    with editor._app(tmp_path, folder).test_client() as client:
        token = editor._csrf(client)
        assert save(client, token, max=route.MAX) == 200
        assert save(client, token, max={"enabled": False}) == 422


def test_doctor_treats_service_sections_as_mailboxes(tmp_path):
    folder = editor._config(tmp_path)
    assert len(load_config(folder).accounts) == 1
    check, boxes = doctor._validate_accounts_ini(folder)
    assert check.status == "WARN"
    assert {"work_mail", "telegram", "gigachat"} <= {row["account_id"] for row in boxes}


def test_doctor_misses_missing_password(tmp_path):
    folder = editor._config(tmp_path, accounts=route.MAILBOX.replace("password=fake", ""))
    check, _ = doctor._validate_accounts_ini(folder)
    assert check.status == "WARN"


def test_first_fetch_failure_loses_selected_uid(tmp_path, scripted, account):
    scripted.uidvalidity = 7
    scripted.set_messages(cursor._messages([1], start=cursor.START - timedelta(hours=1)))
    scripted.body_fail_uids = {1}
    state = cursor.StateManager(tmp_path / "state.json")

    def poll():
        first = start._is_first_run_account(state=state, storage=None, account_email=account.login)
        client = ResilientIMAP(
            account, state, cursor.START, allow_prestart_emails=False, first_run_bootstrap=first,
            first_run_bootstrap_hours=24, first_run_bootstrap_max_messages=50,
        )
        assert client.fetch_new_messages() == []
        return client.commit_cursor([])

    assert poll().failed_uids == (1,)
    assert state.get_uid_attempts(account.login) == {1: 1}
    scripted.body_fail_uids.clear()
    second = poll()
    assert second.cursor == 1 and not second.dead_uids
    assert state.get_uid_attempts(account.login) == {}


def test_refetch_without_identity_accepts_reused_uid(server, account):
    server.uidvalidity = None
    other = refetch.raw_email("<different@example.org>")
    server.set_messages({7: refetch.server_item(other)})
    result = ResilientIMAP(account, state=None).fetch_message_by_uid(
        7, expected_uidvalidity=100, expected_message_id=None
    )
    assert result.found and result.raw == other


def test_oversize_loses_headers(server, account):
    server.set_messages({7: refetch.server_item(refetch.raw_email(), size=3 * 1024 * 1024)})
    client = ResilientIMAP(account, state=None, max_email_mb=1, start_time=cursor.START)
    [(uid, raw)] = client.fetch_new_messages()
    assert client.last_message_ids[uid]
    msg = email.message_from_bytes(raw)
    assert msg.get("Message-ID") is None and msg.get("Date") is None


def test_alert_is_marked_sent_without_transport(tmp_path):
    manager = alerts._manager(tmp_path)
    error = TimeoutError("SSL handshake timed out")
    assert manager.on_failure("acc1", error, cursor.START)[0]
    assert manager.get_state("acc1").last_alert_sent_at_utc == cursor.START
    assert not manager.on_failure("acc1", error, cursor.START + timedelta(minutes=1))[0]


def test_transient_login_timeout_removes_account(tmp_path, monkeypatch, account):
    class Offline(health.FakeIMAPClient):
        def login(self, login, password):
            raise TimeoutError("temporary timeout")

    monkeypatch.setattr(health.mail_accounts, "_imap_client_cls", lambda: Offline)
    config = health._make_config(tmp_path, [account])
    send = Mock(return_value=DeliveryResult(True, False))
    result = health.mail_accounts.run_startup_mail_account_healthcheck(config, send, return_outcome=True)
    assert result.accounts_to_poll == []
    assert result.results[0].status == "FAILED"


@pytest.mark.parametrize("reservation", ["reserved", "unavailable", "duplicate"])
def test_snooze_delivery_state(tmp_path, monkeypatch, reservation):
    config = load_config(editor._config(tmp_path))
    storage = Mock()
    item = {"id": 20, "email_id": 10, "deliver_at_utc": cursor.START.isoformat()}
    storage.list_due_snoozes.return_value = [item]
    storage.get_email_account.return_value = config.accounts[0].login
    storage.reserve_telegram_delivery.return_value = reservation
    monkeypatch.setattr(start, "_build_snooze_return_text", lambda *args, **kw: "reminder")
    send = Mock(return_value=DeliveryResult(False, False, maybe_delivered=True))
    monkeypatch.setattr(start, "_sender", lambda cfg: send)
    start._process_due_snoozes(storage=storage, config=config)
    if reservation == "duplicate":
        send.assert_not_called()
        storage.mark_snooze_delivered.assert_called_once()
        return
    send.assert_called_once()
    storage.reschedule_snooze_retry.assert_called_once()
    if reservation == "reserved":
        storage.release_telegram_delivery.assert_called_once()
        item["deliver_at_utc"] = storage.reschedule_snooze_retry.call_args.kwargs["next_deliver_at_utc"]
        item["attempts"] = 1
        start._process_due_snoozes(storage=storage, config=config)
        assert send.call_count == 2
        assert len({call.kwargs["delivery_key"] for call in storage.reserve_telegram_delivery.call_args_list}) == 2
