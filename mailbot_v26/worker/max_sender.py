"""MAX Bot API. Fixed origin, system trust store, no redirects or automatic retries."""
from __future__ import annotations

import html
import json
import logging
import re
import ssl
import threading
import time
from contextlib import closing
from http.client import HTTPException, HTTPSConnection
from ssl import create_default_context
from urllib.parse import urlencode

from mailbot_v26.max_config import MaxDelivery, valid_target, valid_token
from mailbot_v26.worker.telegram_sender import DeliveryResult

log = logging.getLogger(__name__)
_write_lock = threading.Lock()
_last_write = 0.0
_UNKNOWN = "delivery_unknown:MaxResponse"


class MaxError(Exception):
    """Use only local codes in logs, settings responses and delivery records."""

    def __init__(self, code: str, status: int | None = None, retry_after: float | None = None):
        super().__init__(code)
        self.code = code
        self.status = status
        self.retry_after = retry_after


def _pace() -> None:
    # One destination per worker. Both sends and edits count towards this limit.
    global _last_write
    with _write_lock:
        delay = _last_write + 0.51 - time.monotonic()
        if delay > 0:
            time.sleep(delay)
        _last_write = time.monotonic()


def _request(token: str, method: str, path: str, timeout: float, payload: dict | None = None) -> dict:
    if not valid_token(token):
        raise MaxError("max_auth")
    headers = {"Authorization": token, "Content-Type": "application/json"}
    body = json.dumps(payload).encode("utf-8") if payload is not None else None
    posting = False
    try:
        with closing(HTTPSConnection(
            "platform-api2.max.ru", timeout=timeout, context=create_default_context()
        )) as conn:
            # A failed connection is safe to retry. A lost POST reply is not.
            conn.connect()
            if method != "GET":
                _pace()
            posting = method == "POST"
            conn.request(method, path, body=body, headers=headers)
            reply = conn.getresponse()
            status = reply.status
            if status == 429:
                retry = reply.getheader("Retry-After") or ""
                seconds = int(retry) if re.fullmatch(r"[0-9]{1,9}", retry) else 2
                raise MaxError("max_rate", status, min(3600, max(1, seconds)))
            if status == 401:
                raise MaxError("max_auth", status)
            if method != "GET" and status in (400, 403, 404):
                raise MaxError("max_target", status)
            if status != 200:
                ambiguous = posting and (status >= 500 or status == 408)
                raise MaxError(_UNKNOWN if ambiguous else "max_api", status)
            data = json.loads(reply.read(1_048_576))
    except ssl.SSLError:
        raise MaxError(_UNKNOWN if posting else "max_tls") from None
    except (OSError, HTTPException):
        raise MaxError(_UNKNOWN if posting else "max_network") from None
    except (ValueError, RecursionError):
        raise MaxError(_UNKNOWN if posting else "max_api") from None
    if not isinstance(data, dict):
        raise MaxError(_UNKNOWN if posting else "max_api")
    return data


def bot_username(token: str, *, timeout: float = 6.0) -> str:
    data = _request(token, "GET", "/me", timeout)
    if data.get("is_bot") is not True:
        raise MaxError("max_auth")
    username = data.get("username")
    if not isinstance(username, str) or username == token:
        return ""
    return username if re.fullmatch(r"[a-zA-Z0-9_-]+", username) else ""


def lookup_user(token: str, nonce: str, *, timeout: float = 6.0) -> str:
    """One setup probe only. Never remove a webhook or acknowledge updates."""
    subscriptions = _request(token, "GET", "/subscriptions", timeout).get("subscriptions")
    if not isinstance(subscriptions, list):
        raise MaxError("max_api")
    if subscriptions:
        raise MaxError("max_webhook")
    data = _request(token, "GET", "/updates?types=bot_started&timeout=0", timeout)
    updates = data.get("updates")
    if not isinstance(updates, list):
        raise MaxError("max_api")
    for event in updates:
        if not isinstance(event, dict) or event.get("update_type") != "bot_started":
            continue
        user = event.get("user")
        if not nonce or event.get("payload") != nonce or not isinstance(user, dict):
            continue
        user_id = str(user.get("user_id"))
        if user.get("is_bot") is False and valid_target("user_id", user_id):
            return user_id
    raise MaxError("max_pending")


def send_max(
    target: MaxDelivery,
    html_text: str,
    *,
    timeout: float = 8.0,
    message_id: str | None = None,
) -> DeliveryResult:
    """Send a plain text summary, or update the same message without a second push."""
    method = "POST" if message_id is None else "PUT"
    plain = re.sub(r"</?[a-zA-Z][\w-]*(?:\s+[^>]*)?>", "", html_text or "")
    text = html.unescape(plain).strip()
    if len(text) > 4000:
        text = text[:3999] + "…"
    try:
        if not valid_target(target.target_type, target.target_id):
            raise MaxError("max_target")
        if not text or message_id == "":
            raise MaxError("max_api")
        if message_id is None:
            query = urlencode({target.target_type: target.target_id, "disable_link_preview": "true"})
            data = _request(target.token, method, "/messages?" + query, timeout, {"text": text})
            message = data.get("message")
            body = message.get("body") if isinstance(message, dict) else None
            mid = body.get("mid") if isinstance(body, dict) else None
            if not isinstance(mid, str) or not mid or target.token in mid:
                raise MaxError(_UNKNOWN, 200)
            message_id = mid
        else:
            query = urlencode({"message_id": message_id})
            data = _request(target.token, method, "/messages?" + query, timeout, {"text": text, "notify": False})
            if data.get("success") is not True:
                raise MaxError("max_api", 200)
    except MaxError as exc:
        log.warning("max_delivery_failed code=%s status=%s", exc.code, exc.status)
        return DeliveryResult(
            delivered=False,
            retryable=exc.code in {"max_network", "max_rate"},
            maybe_delivered=exc.code == _UNKNOWN,
            mode="max", error=exc.code, status_code=exc.status, retry_after=exc.retry_after,
        )
    log.info("max_delivery_succeeded method=%s", method)
    return DeliveryResult(True, False, mode="max", message_id=message_id, status_code=200)
