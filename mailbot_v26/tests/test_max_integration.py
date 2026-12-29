"""Offline dashboard, routing and queue checks for MAX."""
from __future__ import annotations

import json
import logging
from urllib.parse import parse_qs, urlsplit

import pytest

from mailbot_v26 import start
from mailbot_v26.config_loader import load_config, validate_telegram_contract
from mailbot_v26.max_config import MaxDelivery
from mailbot_v26.pipeline import processor
from mailbot_v26.tests import test_delivery_invariants as deliveries
from mailbot_v26.tests import test_settings_editor_api as editor
from mailbot_v26.tools import dashboard_setup
from mailbot_v26.tools.config_bootstrap import check_config_ready
from mailbot_v26.worker import max_sender
from mailbot_v26.worker.telegram_sender import DeliveryResult

_isolated_runtime = deliveries._isolated_runtime
events = deliveries.events
telegram = deliveries.telegram
_clean_env = editor._clean_env

TOKEN = "fake-max-test-token-dont-echo"
USER = "9007199254740993"
MAX = {"enabled": True, "bot_token": TOKEN, "target_type": "user_id", "target_id": USER}
PROBE = "/api/settings/max/test"
SAVE = "/api/settings/accounts"
MAILBOX = (
    "[max]\nlogin=me@example.org\npassword=fake\nhost=imap.example.org\n"
    "port=993\nuse_ssl=true\n"
)


def test_first_run_goes_straight_to_editor(tmp_path, monkeypatch):
    from unittest.mock import Mock

    folder = editor._config(tmp_path, accounts=MAILBOX)
    server = Mock()
    launch = Mock(return_value=server)
    monkeypatch.setattr(editor.web_app, "start_web_in_thread", launch)
    monkeypatch.setattr(dashboard_setup.time, "sleep", Mock(side_effect=[None, None, None]))
    opened = []

    def open_page(url):
        opened.append(url)
        with (folder / "accounts.ini").open("a", encoding="utf-8") as stream:
            stream.write("[delivery.max]\nenabled=true\nbot_token=fake\ntarget_id=42\n")
        return True

    monkeypatch.setattr(dashboard_setup.webbrowser, "open", open_page)
    dashboard_setup.configure_if_needed(folder)
    dashboard_setup.configure_if_needed(folder)
    assert opened == ["http://127.0.0.1:8787/accounts#settings-editor-title"]
    assert launch.call_count == 1 and launch.call_args.kwargs["host"] == "127.0.0.1"
    server.shutdown.assert_called_once()
    server.server_close.assert_called_once()


def test_max_only_save_status_and_startup(tmp_path, caplog):
    folder = editor._config(tmp_path, accounts=MAILBOX)
    app = editor._app(tmp_path, folder)
    caplog.set_level(logging.INFO)
    with app.test_client() as client:
        csrf = editor._csrf(client)
        before = editor._state(client)
        assert not before["max"]["enabled"]
        response = editor._post(client, SAVE, {"etag": before["etag"], "max": MAX}, token=csrf)
        assert response.status_code == 200 and response.get_json()["backup"]
        state = editor._state(client)
        assert state["max"] == {
            "enabled": True, "token_set": True, "target_type": "user_id", "target_id": USER,
        }
        assert [row["id"] for row in state["accounts"]] == ["max"]
        status = client.get("/api/accounts/status").get_json()
        assert not status["startup_blocked"]
        assert status["max"]["token_set"]
        page = client.get("/accounts").get_data(as_text=True)
        assert "MAX" in page
        assert TOKEN not in page + json.dumps([state, status, response.get_json()]) + caplog.text
        # Saving an edited recipient without a token retains the existing secret.
        change = {"enabled": True, "target_type": "chat_id", "target_id": "-200"}
        body = {"etag": state["etag"], "max": change}
        assert editor._post(client, SAVE, body, token=csrf).status_code == 200
        assert editor._post(client, SAVE, body, token=csrf).status_code == 409
        off = {"etag": editor._state(client)["etag"], "max": {"enabled": False}}
        assert editor._post(client, SAVE, off, token=csrf).status_code == 422
    assert check_config_ready(folder)[0]
    assert start._run_startup_preflight(folder) == (True, [], [])
    config = load_config(folder)
    assert config.keys.max_delivery == MaxDelivery(TOKEN, "chat_id", "-200")
    assert TOKEN not in repr(config)
    assert not config.keys.telegram_bot_token
    assert not validate_telegram_contract(config, config_dir=folder)
    assert config.accounts[0].telegram_chat_id == "max:chat_id:-200"


def test_enabled_max_switch_and_restore_previous_telegram(tmp_path):
    folder = editor._config(tmp_path)
    original = load_config(folder)
    with editor._app(tmp_path, folder).test_client() as client:
        csrf = editor._csrf(client)
        def save(settings):
            body = {"etag": editor._state(client)["etag"], "max": settings}
            assert editor._post(client, SAVE, body, token=csrf).status_code == 200

        save(MAX)
        active = start._reload_max_route(folder, original)
        assert active.keys.max_delivery.target_id == USER
        assert not active.keys.telegram_bot_token
        assert start._reload_max_route(folder, active) is None
        save({"enabled": False})
        restored = start._reload_max_route(folder, active)
        assert restored.accounts == original.accounts
        assert restored.keys == original.keys
        assert editor._state(client)["max"]["token_set"]


@pytest.mark.parametrize("patch", [
    {"target_type": "other"}, {"target_id": "-5"}, {"target_id": "0"},
    {"target_id": 123}, {"target_id": "9223372036854775808"},
    {"target_id": "1\n[mail]"}, {"enabled": "true"}, {"bot_token": "abc\r\nfoo"},
    {"bot_token": "CHANGE_ME"}, {"bot_token": " "}, {"api_url": "http://example.org"},
])
def test_invalid_max_rejected_before_write(tmp_path, patch):
    folder = editor._config(tmp_path, accounts=MAILBOX)
    with editor._app(tmp_path, folder).test_client() as client:
        body = {"etag": editor._state(client)["etag"], "max": {**MAX, **patch}}
        response = editor._post(client, SAVE, body, token=editor._csrf(client))
        assert response.status_code == 422
        assert TOKEN not in response.get_data(as_text=True)
    assert (folder / "accounts.ini").read_text(encoding="utf-8") == MAILBOX


def test_pairing_bound_to_browser_and_bot_test_is_explicit(tmp_path, monkeypatch):
    folder = editor._config(tmp_path, accounts=MAILBOX)
    app = editor._app(tmp_path, folder)
    sent = []
    expected = []

    def lookup(token, nonce):
        assert token == TOKEN and nonce == expected[0]
        return USER

    def send(target, message):
        sent.append((target, message))
        return DeliveryResult(True, False, mode="max", message_id="mid.1")

    monkeypatch.setattr(max_sender, "bot_username", lambda token: "Demo_bot")
    monkeypatch.setattr(max_sender, "lookup_user", lookup)
    monkeypatch.setattr(max_sender, "send_max", send)
    with app.test_client() as client:
        csrf = editor._csrf(client)
        def probe(action, **kwargs):
            data = {"action": action, "bot_token": TOKEN, **kwargs}
            return editor._post(client, PROBE, data, token=csrf).get_json()

        assert editor._post(client, PROBE, {"action": "connect"}, token="bad").status_code == 403
        assert probe("lookup")["code"] == "max_expired"
        link = probe("connect")["url"]
        assert TOKEN not in link
        assert link.startswith("https://max.ru/Demo_bot?start=")
        expected.append(parse_qs(urlsplit(link).query)["start"][0])
        assert probe("lookup") == {"ok": True, "target_id": USER}
        assert probe("lookup")["code"] == "max_expired"
        assert not sent
        assert probe("send", target_type="user_id", target_id=USER)["ok"]
        assert len(sent) == 1 and sent[0][0] == MaxDelivery(TOKEN, "user_id", USER)
        assert "Letter" in sent[0][1]
        assert (folder / "accounts.ini").read_text(encoding="utf-8") == MAILBOX


@pytest.mark.parametrize("premium", [True, False])
@pytest.mark.parametrize("unknown", [True, False])
def test_max_in_queue_never_reposts_or_falls_back_to_telegram(
    tmp_path, monkeypatch, telegram, events, premium, unknown
):
    if premium:
        deliveries._patch_premium(monkeypatch, events)
        monkeypatch.setattr(processor, "MAX_TELEGRAM_WAIT_SECONDS", -1)
    config, storage, worker, flags = deliveries._setup(tmp_path, monkeypatch, premium=premium)
    target = MaxDelivery(TOKEN, "user_id", USER)
    config.keys.max_delivery = target
    config.keys.telegram_bot_token = ""
    monkeypatch.setattr(config.accounts[0], "telegram_chat_id", target.scope)
    calls = []

    def send(destination, text, *, message_id=None):
        assert destination == target and text.strip()
        calls.append(message_id)
        if unknown:
            return DeliveryResult(False, False, mode="max", maybe_delivered=True,
                                  error="delivery_unknown:MaxResponse")
        return DeliveryResult(True, False, mode="max", message_id="mid.1")

    monkeypatch.setattr(max_sender, "send_max", send)
    email_id = deliveries._seed_email(storage, stage="PARSE" if premium else "TG")
    start._process_queue(storage, config, worker, flags)
    storage.enqueue_stage(email_id, "TG")
    deliveries._seed_context(email_id, stage="TG")
    start._process_queue(storage, config, worker, flags)
    assert calls == ([None, "mid.1"] if premium and not unknown else [None])
    assert telegram.calls == 0
    status, _, delivered = deliveries._email_row(storage, email_id)
    if unknown:
        assert status == "DELIVERY_UNKNOWN"
    else:
        assert delivered
    assert not deliveries._queue_rows(storage)
