"""Offline regression checks for routing, startup recovery and alert settlement."""
from datetime import datetime, timedelta, timezone
from unittest.mock import Mock

import pytest

from mailbot_v26 import start
from mailbot_v26.config.route_status import RouteStatus, route_version
from mailbot_v26.config_loader import load_config
from mailbot_v26.health.mail_accounts import MailAccountHealth
from mailbot_v26.tests import test_max_integration as route
from mailbot_v26.tests import test_runtime_health as health
from mailbot_v26.tests import test_settings_editor_api as editor
from mailbot_v26.worker.telegram_sender import DeliveryResult

_clean_env = editor._clean_env
NOW = datetime(2026, 12, 29, tzinfo=timezone.utc)


@pytest.mark.parametrize("delete", [False, True])
def test_switch_after_mailbox_change_requires_restart(tmp_path, delete):
    folder = editor._config(tmp_path, accounts=editor.ACCOUNTS + "\n" + route.MAILBOX + "telegram_chat_id=25\n")
    original = load_config(folder)
    status = RouteStatus(folder)
    status.publish(route_version(folder), "Telegram")
    with editor._app(tmp_path, folder).test_client() as client:
        csrf = editor._csrf(client)
        def saved(**fields):
            body = {"etag": editor._state(client)["etag"], **fields}
            assert editor._post(client, route.SAVE, body, token=csrf).status_code == 200

        def applied():
            return client.get("/api/settings/applied").get_json()

        assert applied()["applied"] and applied()["channel"] == "Telegram"
        change = {"op": "remove", "id": "max"} if delete else {
            "op": "update", "id": "work_mail", "fields": {"login": "new@gmail.com"}
        }
        saved(changes=[change])
        saved(max=route.MAX)
        assert applied()["status"] == "pending"
        with pytest.raises(start.RouteConflict, match="restart_required"):
            start._refresh_delivery(folder, original, status, Mock())
        assert applied()["status"] == "restart_required"
        assert not applied()["applied"] and applied()["channel"] is None
        current = load_config(folder)
        start._refresh_delivery(folder, current, status, Mock())
        assert applied()["applied"] and applied()["channel"] == "MAX"
        assert applied()["applied_at"]
        assert route.TOKEN not in str(applied()) + status.path.read_text(encoding="utf-8")
    status.close()
    assert not status.path.exists()


def test_runtime_retries_startup_outage_and_confirms_alert_only_after_send(tmp_path):
    manager = health._manager(tmp_path)
    account = health._account()
    failure = MailAccountHealth("acc1", account.host, "FAILED", "connect timed out")
    start._record_startup_failures(manager, [account], [failure], NOW)
    assert not manager.should_attempt("acc1", NOW)
    assert manager.should_attempt("acc1", NOW + timedelta(minutes=1))
    assert manager.get_state("acc1").last_alert_sent_at_utc is None
    first = Mock(return_value=DeliveryResult(False, True, status_code=429, retry_after=120))
    manager.deliver_pending("acc1", NOW, first)
    first.assert_called_once()
    assert manager.get_state("acc1").last_alert_sent_at_utc is None
    manager = health._manager(tmp_path)
    sent = Mock(return_value=DeliveryResult(True, False))
    manager.deliver_pending("acc1", NOW + timedelta(minutes=1), sent)
    sent.assert_not_called()
    later = NOW + timedelta(minutes=2)
    manager.deliver_pending("acc1", later, sent)
    manager.deliver_pending("acc1", later, sent)
    sent.assert_called_once()
    assert manager.get_state("acc1").last_alert_sent_at_utc == later


@pytest.mark.parametrize("unknown", [False, True])
def test_alert_cancels_on_recovery_or_unknown(tmp_path, unknown):
    manager = health._manager(tmp_path)
    error = TimeoutError("connect timed out")
    manager.on_failure("acc1", error, NOW)
    send = Mock(return_value=DeliveryResult(False, not unknown, maybe_delivered=unknown))
    manager.deliver_pending("acc1", NOW, send)
    manager = health._manager(tmp_path)
    if unknown:
        manager.on_failure("acc1", error, NOW + timedelta(minutes=3))
    else:
        manager.on_success("acc1", NOW + timedelta(minutes=3))
    manager.deliver_pending("acc1", NOW + timedelta(minutes=5), send)
    send.assert_called_once()
    assert manager.get_state("acc1").last_alert_sent_at_utc is None


@pytest.mark.parametrize("all_down", [True, False])
def test_worker_resumes_after_startup_timeout_without_restart(tmp_path, monkeypatch, all_down):
    from mailbot_v26.health.mail_accounts import StartupMailHealthcheckOutcome
    from mailbot_v26.tests import test_polling_loop as polling

    accounts = [health._account("offline"), health._account("other")]
    polling._install_common_patches(monkeypatch, accounts, tmp_path)
    results = [MailAccountHealth(a.account_id, a.host, "FAILED", "connect timed out")
               for a in accounts if all_down or a is accounts[0]]
    ok = [] if all_down else [accounts[1]]
    monkeypatch.setattr(start, "run_startup_mail_account_healthcheck",
                        lambda *args, **kw: StartupMailHealthcheckOutcome(ok, results))
    clock = [NOW]

    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return clock[0].astimezone(tz) if tz else clock[0].replace(tzinfo=None)

    def sleep(seconds):
        clock[0] += timedelta(seconds=seconds)

    calls = []
    monkeypatch.setattr(start, "datetime", Clock)
    monkeypatch.setattr(start.time, "sleep", sleep)
    monkeypatch.setattr(start, "run_digest_tick", Mock())
    monkeypatch.setattr(start, "run_inbound_polling", Mock())
    monkeypatch.setattr(start, "ResilientIMAP", polling._build_imap({a.login: [] for a in accounts}, calls))
    start.main(config_dir=tmp_path, max_cycles=2)
    assert calls.count(accounts[0].login) == 1
    assert calls.count(accounts[1].login) == (1 if all_down else 2)
    assert start.processor_module.system_health.component_state("Mail") == "ok"


def test_changed_recipient_uses_new_route_and_does_not_mutate_old_config(tmp_path):
    folder = editor._config(tmp_path, accounts=route.MAILBOX + (
        "[delivery.max]\nenabled=true\nbot_token=fake\ntarget_id=42\n"
    ))
    original = load_config(folder)
    status = RouteStatus(folder)
    install = Mock()
    assert start._refresh_delivery(folder, original, status, install) is original
    install.assert_not_called()
    path = folder / "accounts.ini"
    path.write_text(path.read_text(encoding="utf-8").replace("=42", "=123"), encoding="utf-8")
    updated = start._refresh_delivery(folder, original, status, install)
    install.assert_called_once_with(updated)
    assert updated.keys.max_delivery.target_id == "123"
    assert original.keys.max_delivery.target_id == "42"
    assert updated.accounts[0].telegram_chat_id == "max:user_id:123"
