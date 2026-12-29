from __future__ import annotations

from dataclasses import asdict, dataclass
import imaplib
import logging
import socket
import ssl
from typing import Callable, Iterable, List, Optional

from mailbot_v26 import deps

from mailbot_v26.config_loader import AccountConfig, BotConfig
from mailbot_v26.observability import logger as observability_logger
from mailbot_v26.pipeline.telegram_payload import TelegramPayload
from mailbot_v26.system_health import system_health
from mailbot_v26.telegram_utils import telegram_safe
from mailbot_v26.worker.telegram_sender import DeliveryResult


def _imap_client_cls():
    deps.require("imapclient", "imapclient", "Нужен для IMAP-подключения")
    from imapclient import IMAPClient

    return IMAPClient


@dataclass
class MailAccountHealth:
    account_id: str
    host: str
    status: str
    error: str | None


@dataclass
class StartupMailHealthcheckOutcome:
    accounts_to_poll: List[AccountConfig]
    results: List[MailAccountHealth]
    unavailable_reason: str | None = None


def check_mail_accounts(
    accounts: Iterable[AccountConfig],
    *,
    timeout_sec: float | None = None,
) -> List[MailAccountHealth]:
    results: List[MailAccountHealth] = []
    observability = observability_logger.get_logger("mailbot")
    logger = logging.getLogger(__name__)
    for account in accounts:
        imap_client_cls = _imap_client_cls()
        client: Optional[object] = None
        try:
            if timeout_sec is None:
                client = imap_client_cls(
                    account.host, port=account.port, ssl=account.use_ssl
                )
            else:
                client = imap_client_cls(
                    account.host,
                    port=account.port,
                    ssl=account.use_ssl,
                    timeout=timeout_sec,
                )
            client.login(
                account.username or account.login,
                account.password,
            )
            client.select_folder("INBOX", readonly=True)
            results.append(
                MailAccountHealth(
                    account_id=account.account_id,
                    host=account.host,
                    status="OK",
                    error=None,
                )
            )
            observability.info(
                "account_login_ok",
                account_id=account.account_id,
            )
        except Exception as exc:
            error_details = _format_exception(exc)
            masked_login = _mask_login(account.username or account.login)
            logger.error(
                "IMAP login failed for %s: %s (host=%s port=%s use_ssl=%s login=%s)",
                account.account_id,
                error_details,
                account.host,
                account.port,
                account.use_ssl,
                masked_login,
            )
            if isinstance(exc, socket.gaierror):
                logger.error(
                    "IMAP login DNS error for %s: %s (host=%s port=%s use_ssl=%s login=%s)",
                    account.account_id,
                    error_details,
                    account.host,
                    account.port,
                    account.use_ssl,
                    masked_login,
                )
            elif isinstance(exc, socket.timeout):
                logger.error(
                    "IMAP login timeout for %s: %s (host=%s port=%s use_ssl=%s login=%s)",
                    account.account_id,
                    error_details,
                    account.host,
                    account.port,
                    account.use_ssl,
                    masked_login,
                )
            elif isinstance(exc, imaplib.IMAP4.error):
                logger.error(
                    "IMAP login auth failure for %s: %s (host=%s port=%s use_ssl=%s login=%s)",
                    account.account_id,
                    error_details,
                    account.host,
                    account.port,
                    account.use_ssl,
                    masked_login,
                )
            elif isinstance(exc, (ConnectionRefusedError, ConnectionResetError)):
                logger.error(
                    "IMAP login connection refused/reset for %s: %s (host=%s port=%s use_ssl=%s login=%s)",
                    account.account_id,
                    error_details,
                    account.host,
                    account.port,
                    account.use_ssl,
                    masked_login,
                )
            results.append(
                MailAccountHealth(
                    account_id=account.account_id,
                    host=account.host,
                    status="FAILED",
                    error=error_details,
                )
            )
            observability.error(
                "account_login_failed",
                account_id=account.account_id,
                error=error_details,
                host=account.host,
                port=account.port,
                use_ssl=account.use_ssl,
                login=masked_login,
            )
        finally:
            if client is not None:
                try:
                    client.logout()
                except Exception:
                    logging.getLogger(__name__).warning(
                        "IMAP logout failed for %s", account.account_id
                    )
    return results


IMAP_TEST_CODES = ("OK", "AUTH", "DNS", "REFUSED", "TLS", "TIMEOUT", "OTHER")


def classify_imap_failure(exc: BaseException, stage: str) -> str:
    """Result code for a failed login probe; ``stage`` is connect/login/select."""
    if isinstance(exc, socket.gaierror):
        return "DNS"
    if isinstance(exc, (socket.timeout, TimeoutError)):
        return "TIMEOUT"
    if isinstance(exc, ssl.SSLError):
        return "TLS"
    if isinstance(exc, ConnectionRefusedError):
        return "REFUSED"
    if isinstance(exc, imaplib.IMAP4.error):
        # imapclient's LoginError is an IMAP4.error raised by login().
        return "AUTH" if stage == "login" else "OTHER"
    if isinstance(exc, OSError) and stage == "connect":
        return "REFUSED"
    return "OTHER"


def probe_imap_login(
    *,
    host: str,
    port: int,
    use_ssl: bool,
    login: str,
    password: str,
    timeout_sec: float = 10.0,
) -> str:
    """Settings "Test connection": connect, log in, SELECT INBOX read-only, log out.

    Changes nothing in the mailbox (no flags, no fetch). Returns one of
    IMAP_TEST_CODES; neither the server's text nor the exception message is
    returned or logged (both can quote the login).
    """
    log = logging.getLogger(__name__)
    stage = "connect"
    client: Optional[object] = None
    try:
        client = _imap_client_cls()(host, port=port, ssl=use_ssl, timeout=timeout_sec)
        stage = "login"
        client.login(login, password)
        stage = "select"
        client.select_folder("INBOX", readonly=True)
        code = "OK"
    except Exception as exc:
        code = classify_imap_failure(exc, stage)
        log.info(
            "settings_imap_test_failed code=%s stage=%s error_class=%s",
            code,
            stage,
            type(exc).__name__,
        )
    finally:
        if client is not None:
            try:
                client.logout()
            except Exception as exc:
                log.debug("settings_imap_test_logout_failed error_class=%s", type(exc).__name__)
    return code


def _format_exception(exc: Exception) -> str:
    message = str(exc)
    if not message or message == "None":
        message = repr(exc)
    if not message or message == "None":
        message = "<No error details>"
    return f"{exc.__class__.__name__}: {message}"


def _mask_login(login: str) -> str:
    if not login:
        return "<empty>"
    return f"{login[:2]}...({len(login)})"


def filter_accounts_by_health(
    accounts: Iterable[AccountConfig],
    results: Iterable[MailAccountHealth],
) -> List[AccountConfig]:
    failed = {result.account_id for result in results if result.status != "OK"}
    return [account for account in accounts if account.account_id not in failed]


def format_account_failure_message(result: MailAccountHealth) -> str:
    reason = result.error or "unknown error"
    return "\n".join(
        [
            "\U0001f6a8 ACCOUNT LOGIN FAILED",
            f"Account: {result.account_id}",
            f"Host: {result.host}",
            f"Reason: {reason}",
        ]
    )


def run_startup_mail_account_healthcheck(
    config: BotConfig,
    send_telegram_func: Callable[[TelegramPayload], DeliveryResult],
    *,
    return_outcome: bool = False,
    defer_alerts: bool = False,
) -> List[AccountConfig] | StartupMailHealthcheckOutcome:
    logger = logging.getLogger("mailbot")
    observability = observability_logger.get_logger("mailbot")
    try:
        results = check_mail_accounts(config.accounts)
    except Exception as exc:
        error_details = _format_exception(exc)
        logger.exception("mail_account_healthcheck_unavailable")
        observability.error("mail_account_healthcheck_unavailable", error=error_details)
        system_health.update_component("Mail", False, reason=error_details)
        outcome = StartupMailHealthcheckOutcome(
            accounts_to_poll=list(config.accounts),
            results=[],
            unavailable_reason=error_details,
        )
        if return_outcome:
            return outcome
        return outcome.accounts_to_poll

    observability.info(
        "mail_account_healthcheck",
        results=[asdict(result) for result in results],
    )

    failed = [result for result in results if result.status != "OK"]
    if not failed:
        system_health.update_component("Mail", True)
        outcome = StartupMailHealthcheckOutcome(
            accounts_to_poll=list(config.accounts),
            results=results,
        )
        if return_outcome:
            return outcome
        return outcome.accounts_to_poll

    observability.warning(
        "mail_account_startup_blocked",
        failed=[asdict(result) for result in failed],
    )

    if defer_alerts:
        # The worker owns retry scheduling and delivery acknowledgements. The
        # standalone check below retains its immediate warning and filtered list.
        system_health.update_component("Mail", len(failed) < len(config.accounts))
        return StartupMailHealthcheckOutcome(list(config.accounts), results)

    chat_id = config.general.admin_chat_id
    if not chat_id and config.accounts:
        chat_id = config.accounts[0].telegram_chat_id
    if not chat_id:
        logger.error("Mail account warning skipped: missing admin chat id")
    else:
        for result in failed:
            warning = format_account_failure_message(result)
            payload = TelegramPayload(
                html_text=telegram_safe(warning),
                priority="🔴",
                metadata={
                    "bot_token": config.keys.telegram_bot_token,
                    "chat_id": chat_id,
                },
            )
            send_result = send_telegram_func(payload)
            if not send_result.delivered:
                logger.error(
                    "Mail account warning failed to send for %s", result.account_id
                )

    accounts_to_poll = filter_accounts_by_health(config.accounts, results)
    if not accounts_to_poll:
        logger.error(
            "\n" + "!" * 80 + "\n"
            "[MAIL-ACCOUNT-ERROR] Все IMAP аккаунты недоступны. EMERGENCY MODE."
            "\n" + "!" * 80
        )
        system_health.update_component("Mail", False, reason="All IMAP accounts failed")
    else:
        system_health.update_component("Mail", True)

    outcome = StartupMailHealthcheckOutcome(
        accounts_to_poll=accounts_to_poll,
        results=results,
    )
    if return_outcome:
        return outcome
    return outcome.accounts_to_poll


__all__ = [
    "MailAccountHealth",
    "StartupMailHealthcheckOutcome",
    "check_mail_accounts",
    "filter_accounts_by_health",
    "format_account_failure_message",
    "run_startup_mail_account_healthcheck",
]
