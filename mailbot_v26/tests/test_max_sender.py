"""Offline MAX transport contract. No bot credentials or live requests."""
import json
import ssl
from unittest.mock import Mock
from urllib.parse import parse_qs, urlsplit

import pytest

from mailbot_v26.max_config import MaxDelivery
from mailbot_v26.worker import max_sender as api

TOKEN = "fake-test-token-123456789012345678901234567890"
TARGET = MaxDelivery(token=TOKEN, target_type="user_id", target_id="9007199254740993")


@pytest.fixture
def connection(monkeypatch):
    conn = Mock()
    factory = Mock(return_value=conn)
    monkeypatch.setattr(api, "HTTPSConnection", factory)
    monkeypatch.setattr(api, "_pace", lambda: None)
    monkeypatch.setattr(api, "create_default_context", lambda: "trusted")
    conn.factory = factory
    return conn


def response(data, status=200, retry_after=None):
    reply = Mock(status=status)
    reply.read.return_value = json.dumps(data).encode()
    reply.getheader.return_value = retry_after
    return reply


def test_send_max_user_text_and_opaque_edit_id(connection):
    mid = "mid.X+Y/1"
    connection.getresponse.side_effect = [
        response({"message": {"body": {"mid": mid}}}),
        response({"success": True}),
        response({"success": False}),
    ]
    result = api.send_max(TARGET, "<b>Счёт</b>\nA &amp; B &lt;name@example.org&gt;")
    assert result.mode == "max" and result.delivered and result.message_id == mid
    connection.factory.assert_called_once_with(
        "platform-api2.max.ru", timeout=8.0, context="trusted"
    )
    method, path = connection.request.call_args.args
    assert method == "POST" and urlsplit(path).path == "/messages"
    assert parse_qs(urlsplit(path).query) == {
        "user_id": [TARGET.target_id], "disable_link_preview": ["true"]
    }
    params = connection.request.call_args.kwargs
    assert params["headers"]["Authorization"] == TOKEN
    assert json.loads(params["body"]) == {"text": "Счёт\nA & B <name@example.org>"}
    assert api.send_max(TARGET, "Updated", message_id=mid).delivered
    method, path = connection.request.call_args.args
    assert method == "PUT" and parse_qs(urlsplit(path).query) == {"message_id": [mid]}
    assert json.loads(connection.request.call_args.kwargs["body"])["notify"] is False
    assert not api.send_max(TARGET, "Updated", message_id=mid).delivered
    assert connection.request.call_count == 3


def test_chat_limit_and_retry_after(connection):
    connection.getresponse.return_value = response({}, 429, "12")
    chat = MaxDelivery(token=TOKEN, target_type="chat_id", target_id="-123")
    result = api.send_max(chat, "а" * 4100)
    assert result.retryable and not result.maybe_delivered and result.retry_after == 12
    assert result.error == "max_rate"
    assert "chat_id=-123" in connection.request.call_args.args[1]
    text = json.loads(connection.request.call_args.kwargs["body"])["text"]
    assert text == "а" * 3999 + "…"
    connection.request.assert_called_once()


@pytest.mark.parametrize("status", [200, 503])
def test_unconfirmed_post_never_retried(connection, status):
    connection.getresponse.return_value = response({"message": TOKEN}, status)
    result = api.send_max(TARGET, "Email")
    assert result.maybe_delivered and not result.retryable and not result.delivered
    assert result.error == "delivery_unknown:MaxResponse"
    connection.request.assert_called_once()


def test_connect_vs_read_failure(connection, caplog):
    connection.connect.side_effect = ssl.SSLCertVerificationError(TOKEN)
    result = api.send_max(TARGET, "private body")
    assert result.error == "max_tls" and not result.maybe_delivered
    connection.request.assert_not_called()
    connection.connect.side_effect = None
    connection.getresponse.side_effect = TimeoutError(TOKEN)
    result = api.send_max(TARGET, "private body")
    assert result.maybe_delivered and not result.retryable
    assert TOKEN not in repr(result) + caplog.text
    assert "private body" not in caplog.text


def test_identity_and_non_consuming_lookup(connection):
    started = {
        "update_type": "bot_started", "payload": "exact-nonce",
        "user": {"user_id": int(TARGET.target_id), "is_bot": False},
    }
    connection.getresponse.side_effect = [
        response({"is_bot": True, "username": "test_bot", "user_id": 7}),
        response({"subscriptions": []}),
        response({"updates": [started]}),
        response({"subscriptions": []}),
        response({"updates": [
            dict(started, payload="other"),
            dict(started, update_type="message_created"),
            dict(started, user={"is_bot": True, "user_id": 88}),
        ]}),
    ]
    assert api.bot_username(TOKEN) == "test_bot"
    assert api.lookup_user(TOKEN, "exact-nonce") == TARGET.target_id
    with pytest.raises(api.MaxError, match="max_pending"):
        api.lookup_user(TOKEN, "exact-nonce")
    for call in connection.request.call_args_list:
        method, path = call.args
        assert method == "GET" and TOKEN not in path
        if path.startswith("/updates"):
            assert parse_qs(urlsplit(path).query) == {"types": ["bot_started"], "timeout": ["0"]}


@pytest.mark.parametrize("status,code", [(200, "max_webhook"), (301, "max_api"), (401, "max_auth")])
def test_probe_never_redirects_or_changes_subscriptions(connection, status, code):
    connection.getresponse.return_value = response({"subscriptions": [{"url": TOKEN}]}, status)
    with pytest.raises(api.MaxError, match=code) as exc:
        api.lookup_user(TOKEN, "nonce")
    assert TOKEN not in str(exc.value)
    connection.request.assert_called_once()
    assert connection.request.call_args.args == ("GET", "/subscriptions")


def test_max_write_rate(monkeypatch):
    clock = Mock()
    clock.monotonic.return_value = 25.0
    monkeypatch.setattr(api, "time", clock)
    monkeypatch.setattr(api, "_last_write", 0.0)
    api._pace()
    clock.sleep.assert_not_called()
    api._pace()
    clock.sleep.assert_called_once_with(pytest.approx(0.51))


def test_invalid_header_and_invalid_target(connection):
    with pytest.raises(api.MaxError, match="max_auth"):
        api.bot_username(TOKEN + "\nX-Fake: nope")
    invalid = MaxDelivery(token=TOKEN, target_type="user_id", target_id="-123")
    assert api.send_max(invalid, "test").error == "max_target"
    connection.factory.assert_not_called()
