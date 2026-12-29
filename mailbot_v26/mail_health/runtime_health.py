from __future__ import annotations

import json
import logging
from dataclasses import asdict, dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Callable, Dict, Tuple

from mailbot_v26.config_loader import AccountConfig
from mailbot_v26.health.mail_accounts import _mask_login
from mailbot_v26.ui.i18n import DEFAULT_LOCALE
from mailbot_v26.worker.telegram_sender import DeliveryResult

logger = logging.getLogger(__name__)


@dataclass
class AccountRuntimeState:
    account_id: str
    consecutive_failures: int = 0
    last_error: str | None = None
    last_error_class: str | None = None
    failure_bucket: str | None = None
    next_retry_at_utc: datetime | None = None
    cooldown_until_utc: datetime | None = None
    cooldown_reason: str | None = None
    last_alert_sent_at_utc: datetime | None = None
    last_alert_fingerprint: str | None = None
    alert_fingerprint: str | None = None
    alert_state: str | None = None
    alert_attempts: int = 0
    alert_due_at_utc: datetime | None = None


@dataclass
class _AccountMeta:
    account_id: str
    login: str
    host: str
    port: int
    use_ssl: bool


class AccountRuntimeHealthManager:
    def __init__(
        self,
        state_path: Path,
        *,
        alert_cooldown_minutes: int = 60,
        locale_resolver: Callable[[], str] | None = None,
    ) -> None:
        self._state_path = state_path
        self._alert_cooldown = timedelta(minutes=alert_cooldown_minutes)
        self._states: Dict[str, AccountRuntimeState] = {}
        self._account_meta: Dict[str, _AccountMeta] = {}
        self._locale_resolver = locale_resolver or (lambda: DEFAULT_LOCALE)
        self._load_state()

    def register_account(self, account: AccountConfig) -> None:
        self._account_meta[account.account_id] = _AccountMeta(
            account_id=account.account_id,
            login=account.username or account.login,
            host=account.host,
            port=account.port,
            use_ssl=account.use_ssl,
        )

    def should_attempt(self, account_id: str, now_utc: datetime) -> bool:
        state = self._get_state(account_id)
        if state.next_retry_at_utc is None:
            return True
        return now_utc >= state.next_retry_at_utc

    def get_state(self, account_id: str) -> AccountRuntimeState:
        return self._get_state(account_id)

    def format_timestamp(self, value: datetime | None) -> str | None:
        return self._format_dt(value)

    def on_success(self, account_id: str, now_utc: datetime) -> None:
        state = self._get_state(account_id)
        updated = AccountRuntimeState(
            account_id=state.account_id,
            consecutive_failures=0,
            last_error=None,
            last_error_class=None,
            failure_bucket=None,
            next_retry_at_utc=None,
            cooldown_until_utc=None,
            cooldown_reason=None,
            last_alert_sent_at_utc=state.last_alert_sent_at_utc,
            last_alert_fingerprint=state.last_alert_fingerprint,
        )
        self._states[account_id] = updated
        self._save_state()

    def on_failure(
        self, account_id: str, exc: Exception, now_utc: datetime
    ) -> Tuple[bool, str]:
        state = self._get_state(account_id)
        message = self._normalize_error_message(exc)
        error_class = exc.__class__.__name__
        failure_bucket = self._classify_failure(
            error_class=error_class, message=message
        )
        if failure_bucket == state.failure_bucket:
            consecutive_failures = state.consecutive_failures + 1
        else:
            consecutive_failures = 1

        next_retry_at: datetime
        cooldown_until_utc: datetime | None = None
        cooldown_reason: str | None = None
        if failure_bucket == "imap_network_timeout" and consecutive_failures >= 3:
            cooldown_until_utc = now_utc + timedelta(hours=24)
            next_retry_at = cooldown_until_utc
            cooldown_reason = "repeated_handshake_connect_failures"
        else:
            backoff_minutes = self._calculate_backoff_minutes(consecutive_failures)
            if failure_bucket == "imap_auth":
                backoff_minutes = max(15, backoff_minutes)
            next_retry_at = now_utc + timedelta(minutes=backoff_minutes)

        updated = AccountRuntimeState(
            account_id=account_id,
            consecutive_failures=consecutive_failures,
            last_error=message,
            last_error_class=error_class,
            failure_bucket=failure_bucket,
            next_retry_at_utc=next_retry_at,
            cooldown_until_utc=cooldown_until_utc,
            cooldown_reason=cooldown_reason,
            last_alert_sent_at_utc=state.last_alert_sent_at_utc,
            last_alert_fingerprint=state.last_alert_fingerprint,
        )
        fingerprint = self._build_fingerprint(
            account_id=account_id,
            error_class=error_class,
            message=message,
            failure_bucket=failure_bucket,
        )

        # An attempt in progress must never be mistaken for a confirmed delivery.
        # Keep retries independent of the (potentially much longer) IMAP backoff.
        if state.alert_fingerprint == fingerprint:
            updated.alert_fingerprint = fingerprint
            updated.alert_state = state.alert_state
            updated.alert_attempts = state.alert_attempts
            updated.alert_due_at_utc = state.alert_due_at_utc
        should_alert = updated.alert_state is None and self._should_alert(updated, fingerprint, now_utc)
        if should_alert:
            updated.alert_fingerprint = fingerprint
            updated.alert_state = "pending"
            updated.alert_due_at_utc = now_utc

        self._states[account_id] = updated
        self._save_state()

        alert_text = self._build_alert_text(account_id, updated, now_utc)
        return should_alert, alert_text

    def deliver_pending(
        self, account_id: str, now_utc: datetime, send: Callable[[str], DeliveryResult]
    ) -> None:
        state = self._get_state(account_id)
        if (
            state.alert_state != "pending" or not state.consecutive_failures
            or not state.alert_due_at_utc or state.alert_due_at_utc > now_utc
        ):
            return
        # Persist the uncertainty *before* posting. A crash after the request
        # cannot cause another post when the worker starts again.
        state.alert_state = "unknown"
        state.alert_due_at_utc = None
        state.alert_attempts += 1
        self._save_state()
        try:
            result = send(self._build_alert_text(account_id, state, now_utc))
        except Exception as exc:
            logger.warning("imap_alert_unknown error_class=%s", type(exc).__name__)
            return
        if result.delivered:
            state.last_alert_sent_at_utc = now_utc
            state.last_alert_fingerprint = state.alert_fingerprint
            state.alert_fingerprint = None
            state.alert_state = None
        elif getattr(result, "maybe_delivered", False):
            logger.warning("imap_alert_unknown account_id=%s", account_id)
        elif getattr(result, "retryable", False) and state.alert_attempts < 4:
            delay = max(60 * self._calculate_backoff_minutes(state.alert_attempts),
                        getattr(result, "retry_after", None) or 0)
            state.alert_due_at_utc = now_utc + timedelta(seconds=delay)
            state.alert_state = "pending"
        else:
            state.alert_state = "failed"
        self._save_state()
        logger.info("imap_alert_result account_id=%s status=%s", account_id,
                    state.alert_state or "delivered")

    def _should_alert(
        self, state: AccountRuntimeState, fingerprint: str, now_utc: datetime
    ) -> bool:
        if (
            state.cooldown_until_utc is not None
            and now_utc < state.cooldown_until_utc
            and fingerprint == state.last_alert_fingerprint
        ):
            return False
        if fingerprint != state.last_alert_fingerprint:
            return True
        if state.last_alert_sent_at_utc is None:
            return True
        return now_utc - state.last_alert_sent_at_utc >= self._alert_cooldown

    @staticmethod
    def _normalize_error_message(exc: Exception) -> str:
        message = str(exc) or repr(exc)
        message = message if message else "<no error message>"
        return " ".join(message.split())

    @staticmethod
    def _classify_failure(*, error_class: str, message: str) -> str:
        lowered = f"{error_class} {message}".lower()
        if (
            "handshake" in lowered
            or "connect" in lowered
            or "socket" in lowered
            or "connection" in lowered
        ) and ("timeout" in lowered or "timed out" in lowered or "ssl" in lowered):
            return "imap_network_timeout"
        if "auth" in lowered or "password" in lowered or "login" in lowered:
            return "imap_auth"
        if "unavailable" in lowered or "temporarily unavailable" in lowered:
            return "imap_server_unavailable"
        if (
            "dns" in lowered
            or "getaddrinfo" in lowered
            or "name or service not known" in lowered
            or "connection refused" in lowered
            or "refused" in lowered
        ):
            return "imap_connectivity"
        return "other"

    def _current_locale(self) -> str:
        try:
            locale = str(self._locale_resolver() or "").strip()
        except Exception:
            locale = ""
        return locale or DEFAULT_LOCALE

    def _ui_text(self, *, en: str, ru: str) -> str:
        return en if self._current_locale().casefold().startswith("en") else ru

    def _human_diagnosis(self, state: AccountRuntimeState) -> str:
        lowered = f"{state.last_error_class or ''} {state.last_error or ''}".lower()
        if state.failure_bucket == "imap_auth":
            return self._ui_text(
                en="invalid login or password",
                ru="неверный логин или пароль",
            )
        if state.failure_bucket == "imap_network_timeout" and (
            "handshake" in lowered or "ssl" in lowered
        ):
            return self._ui_text(
                en="secure connection failed",
                ru="ошибка защищённого соединения",
            )
        if state.failure_bucket == "imap_network_timeout":
            return self._ui_text(
                en="server is taking too long to respond",
                ru="сервер долго не отвечает",
            )
        if state.failure_bucket == "imap_server_unavailable":
            return self._ui_text(
                en="mail server is unavailable",
                ru="почтовый сервер недоступен",
            )
        if state.failure_bucket == "imap_connectivity":
            return self._ui_text(
                en="unable to connect to the mail server",
                ru="не удается подключиться к почтовому серверу",
            )
        if "timeout" in lowered or "timed out" in lowered:
            return self._ui_text(
                en="server is taking too long to respond",
                ru="сервер долго не отвечает",
            )
        return self._ui_text(
            en="temporary mail connectivity issue",
            ru="временная ошибка подключения к почте",
        )

    def _get_state(self, account_id: str) -> AccountRuntimeState:
        if account_id not in self._states:
            self._states[account_id] = AccountRuntimeState(account_id=account_id)
        return self._states[account_id]

    @staticmethod
    def _calculate_backoff_minutes(consecutive_failures: int) -> int:
        if consecutive_failures <= 1:
            return 1
        if consecutive_failures == 2:
            return 5
        if consecutive_failures == 3:
            return 15
        if consecutive_failures == 4:
            return 60
        return 360

    def _build_alert_text(
        self, account_id: str, state: AccountRuntimeState, now_utc: datetime
    ) -> str:
        meta = self._account_meta.get(account_id)
        login = meta.login if meta else account_id
        masked_login = _mask_login(login)
        diagnosis = self._human_diagnosis(state)
        retry_in = self._format_retry(state.next_retry_at_utc, now_utc)
        lines = [
            self._ui_text(
                en=f"⚠️ Mailbox {masked_login} is temporarily unavailable",
                ru=f"⚠️ Почта {masked_login} временно недоступна",
            ),
            f"{self._ui_text(en='Reason', ru='Причина')}: {diagnosis}",
            f"{self._ui_text(en='Next attempt', ru='Следующая попытка')}: {retry_in}",
        ]
        if state.cooldown_until_utc is not None:
            lines.append(
                self._ui_text(
                    en="Cooldown: 24h (repeated connection failures)",
                    ru="Режим паузы: 24 часа (повторяющиеся ошибки соединения)",
                )
            )
        return "\n".join(lines)

    def _format_retry(self, next_retry_at: datetime | None, now_utc: datetime) -> str:
        if next_retry_at is None:
            return self._ui_text(en="now", ru="сейчас")
        remaining = max(next_retry_at - now_utc, timedelta())
        total_minutes = int(remaining.total_seconds() // 60)
        hours, minutes = divmod(total_minutes, 60)
        parts: list[str] = []
        if hours:
            parts.append(self._ui_text(en=f"{hours} h", ru=f"{hours} ч"))
        if minutes:
            parts.append(self._ui_text(en=f"{minutes} min", ru=f"{minutes} мин"))
        if not parts:
            parts.append(self._ui_text(en="0 min", ru="0 мин"))
        retry_at_text = (
            next_retry_at.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")
        )
        return self._ui_text(
            en=f"in {' '.join(parts)} (at {retry_at_text})",
            ru=f"через {' '.join(parts)} (в {retry_at_text})",
        )

    def _build_fingerprint(
        self,
        account_id: str,
        error_class: str,
        message: str,
        failure_bucket: str,
    ) -> str:
        meta = self._account_meta.get(account_id)
        host = meta.host if meta else "<unknown>"
        port = meta.port if meta else 0
        if failure_bucket == "imap_network_timeout":
            return f"{failure_bucket}:{host}:{port}"
        return f"{error_class}:{message}:{host}:{port}"

    def _load_state(self) -> None:
        if not self._state_path.exists():
            return
        try:
            payload = json.loads(self._state_path.read_text(encoding="utf-8"))
        except Exception:
            return
        for account_id, raw in payload.items():
            self._states[account_id] = AccountRuntimeState(
                account_id=account_id,
                consecutive_failures=raw.get("consecutive_failures", 0),
                last_error=raw.get("last_error"),
                last_error_class=raw.get("last_error_class"),
                failure_bucket=raw.get("failure_bucket"),
                next_retry_at_utc=self._parse_dt(raw.get("next_retry_at_utc")),
                cooldown_until_utc=self._parse_dt(raw.get("cooldown_until_utc")),
                cooldown_reason=raw.get("cooldown_reason"),
                last_alert_sent_at_utc=self._parse_dt(
                    raw.get("last_alert_sent_at_utc")
                ),
                last_alert_fingerprint=raw.get("last_alert_fingerprint"),
                alert_fingerprint=raw.get("alert_fingerprint"),
                alert_state=raw.get("alert_state"),
                alert_attempts=raw.get("alert_attempts", 0),
                alert_due_at_utc=self._parse_dt(raw.get("alert_due_at_utc")),
            )

    def _save_state(self) -> None:
        self._state_path.parent.mkdir(parents=True, exist_ok=True)
        payload = {}
        for account_id, state in self._states.items():
            payload[account_id] = {
                **asdict(state),
                "next_retry_at_utc": self._format_dt(state.next_retry_at_utc),
                "cooldown_until_utc": self._format_dt(state.cooldown_until_utc),
                "last_alert_sent_at_utc": self._format_dt(state.last_alert_sent_at_utc),
                "alert_due_at_utc": self._format_dt(state.alert_due_at_utc),
            }
        tmp_path = self._state_path.with_suffix(".tmp")
        tmp_path.write_text(json.dumps(payload, indent=2), encoding="utf-8")
        tmp_path.replace(self._state_path)

    @staticmethod
    def _parse_dt(value: str | None) -> datetime | None:
        if not value:
            return None
        try:
            return datetime.fromisoformat(value)
        except ValueError:
            return None

    @staticmethod
    def _format_dt(value: datetime | None) -> str | None:
        if value is None:
            return None
        if value.tzinfo is None:
            value = value.replace(tzinfo=timezone.utc)
        return value.isoformat()


__all__ = ["AccountRuntimeHealthManager", "AccountRuntimeState"]
