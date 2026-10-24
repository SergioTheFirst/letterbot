from __future__ import annotations

import argparse
import importlib
import ipaddress
import logging
import os
import socket
import sqlite3
import sys
from dataclasses import dataclass
from pathlib import Path

from mailbot_v26.deps import DependencyError, require_runtime_for
from mailbot_v26.storage.privacy_scrub import privacy_scrub_status
from mailbot_v26.storage.sqlite_uri import sqlite_readonly_uri
from mailbot_v26.config_loader import (
    ACCOUNT_ID_PATTERN,
    CONFIG_DIR,
    BotConfig,
    ConfigError,
    load_accounts_config,
    load_general_config,
    load_keys_config,
    load_storage_config,
    load_web_config,
)
from mailbot_v26.config_yaml import ConfigError as YamlConfigError
from mailbot_v26.config_yaml import build_bot_config
from mailbot_v26.config_yaml import load_config as load_yaml_config
from mailbot_v26.config_yaml import validate_config as validate_yaml_config
from mailbot_v26.health.mail_accounts import check_mail_accounts
from mailbot_v26.config.ini_utils import read_user_ini_with_defaults
from mailbot_v26.config.paths import resolve_config_paths
from mailbot_v26.llm import router as llm_router
from mailbot_v26.priority.priority_engine_v2 import (
    load_priority_v2_config,
    load_vip_senders,
)
from mailbot_v26.pipeline.telegram_payload import TelegramPayload
from mailbot_v26.telegram_utils import telegram_safe
from mailbot_v26.ui.i18n import DEFAULT_LOCALE, get_locale
from mailbot_v26.version import __version__
from mailbot_v26.worker.telegram_sender import (
    DeliveryResult,
    ping_telegram,
    send_telegram,
)
from mailbot_v26.tools.networking import get_primary_ipv4


@dataclass(frozen=True)
class DoctorEntry:
    component: str
    status: str
    details: str


@dataclass(frozen=True)
class DoctorReport:
    entries: list[DoctorEntry]
    telegram_sent: bool
    telegram_error: str | None


REQUIRED_IMPORTS = [
    "imapclient",
    "requests",
    "yaml",
    "openpyxl",
    "docx",
    "pdfminer",
    "pyttsx3",
    "dotenv",
    "nltk",
    "langdetect",
    "flask",
]

OPTIONAL_IMPORTS = [
    "numpy",
    "pandas",
    "xlrd",
    "ldap",
]

DEPENDENCY_IMPORTS = REQUIRED_IMPORTS + OPTIONAL_IMPORTS

REQUIRED_TABLES = {
    "emails",
    "events_v1",
    "attachments",
    "commitments",
}

CRITICAL_COMPONENTS = {"SQLite"}

logger = logging.getLogger(__name__)
_DOCTOR_LOCALE = DEFAULT_LOCALE


def _get_doctor_locale(config_dir: Path | None = None) -> str:
    if config_dir is None:
        return DEFAULT_LOCALE
    try:
        import configparser as _cp

        parser = _cp.ConfigParser()
        parser.read(
            [str(config_dir / "settings.ini"), str(config_dir / "config.ini")],
            encoding="utf-8",
        )
        return get_locale(parser)
    except Exception:
        return DEFAULT_LOCALE


def _set_doctor_locale(locale: str) -> None:
    global _DOCTOR_LOCALE
    _DOCTOR_LOCALE = str(locale).strip() or DEFAULT_LOCALE


def _ui_text(*, en: str, ru: str) -> str:
    return en if _DOCTOR_LOCALE.casefold().startswith("en") else ru


def _status_label(status: str) -> str:
    labels = {
        "OK": _ui_text(en="OK", ru="ОК"),
        "WARN": _ui_text(en="WARNING", ru="ПРЕДУПРЕЖДЕНИЕ"),
        "FAIL": _ui_text(en="ERROR", ru="ОШИБКА"),
    }
    return labels.get(status, status)


def _is_missing_secret(value: object) -> bool:
    if isinstance(value, (tuple, list)):
        return any(_is_missing_secret(item) for item in value)
    token = str(value or "").strip()
    return not token or token.upper() == "CHANGE_ME"


def run_doctor(config_dir: Path | None = None) -> DoctorReport:
    base_dir = config_dir or CONFIG_DIR
    _set_doctor_locale(_get_doctor_locale(base_dir))
    require_runtime_for("doctor")
    entries, config_data = run_doctor_checks(config_dir=base_dir, return_config=True)

    report_text = _format_report(entries, base_dir)
    print(report_text)

    telegram_sent, telegram_error = _send_report_to_telegram(
        report_text,
        config_data.get("telegram_bot_token"),
        config_data.get("report_chat_id"),
    )

    if telegram_sent:
        print(
            _ui_text(
                en="[OK] Doctor report sent to Telegram",
                ru="[ОК] Отчёт доктора отправлен в Telegram",
            )
        )
    else:
        print(
            _ui_text(
                en="[WARNING] Doctor report not sent to Telegram",
                ru="[ПРЕДУПРЕЖДЕНИЕ] Отчёт доктора не отправлен в Telegram",
            )
            + (f" ({telegram_error})" if telegram_error else "")
        )

    return DoctorReport(
        entries=entries, telegram_sent=telegram_sent, telegram_error=telegram_error
    )


def print_lan_url(config_dir: Path | None = None) -> int:
    base_dir = config_dir or CONFIG_DIR
    web = load_web_config(base_dir)
    bind = web.host
    port = web.port

    if _is_loopback_bind(bind):
        print(f"Local only: http://127.0.0.1:{port}/")
        print(
            "Not reachable from LAN. Set [web] host = 0.0.0.0 (or your LAN IP) in settings.ini."
        )
        return 0

    if bind == "0.0.0.0":
        detected = get_primary_ipv4()
        if detected:
            print(f"Open from another device: http://{detected}:{port}/")
        else:
            print(f"Open from another device: http://<PC IPv4>:{port}/")
            print(
                "Could not detect LAN IPv4 automatically. Run ipconfig and use IPv4 Address."
            )
        print("Firewall may block incoming connections; see docs.")
        return 0

    print(f"Open from another device: http://{bind}:{port}/")
    return 0


def run_doctor_checks(
    config_dir: Path | None = None,
    *,
    return_config: bool = False,
) -> list[DoctorEntry] | tuple[list[DoctorEntry], dict[str, object]]:
    base_dir = config_dir or CONFIG_DIR
    _set_doctor_locale(_get_doctor_locale(base_dir))
    entries: list[DoctorEntry] = []

    entries.append(_check_python())
    entries.append(_check_venv())
    entries.append(_check_dependencies())

    config_entries, config_data = _check_config_files(base_dir)
    entries.extend(config_entries)

    storage_entry = _check_sqlite(config_data.get("db_path"))
    entries.append(storage_entry)
    entries.extend(_check_privacy_backups(config_data.get("db_path")))

    telegram_entry = _check_telegram(config_data.get("telegram_bot_token"))
    entries.append(telegram_entry)

    entries.extend(_check_llm(base_dir))

    entries.extend(_check_imap(config_data.get("account_configs")))

    if return_config:
        return entries, config_data
    return entries


def has_critical_issues(report: DoctorReport) -> bool:
    for entry in report.entries:
        if entry.component in CRITICAL_COMPONENTS and entry.status == "FAIL":
            return True
    return False


def report_exit_code(report: DoctorReport, *, strict: bool = False) -> int:
    if not strict:
        return 0
    return 2 if has_critical_issues(report) else 0


def _check_python() -> DoctorEntry:
    version = sys.version_info
    ok = version >= (3, 10)
    status = "OK" if ok else "WARN"
    details = f"{version.major}.{version.minor}.{version.micro}"
    if not ok:
        details = (
            f"{details} "
            f"({_ui_text(en='requires >=3.10', ru='требуется >=3.10')})"
        )
    return DoctorEntry("Python", status, details)


def _check_venv() -> DoctorEntry:
    in_venv = sys.prefix != sys.base_prefix or bool(os.environ.get("VIRTUAL_ENV"))
    status = "OK" if in_venv else "WARN"
    details = (
        _ui_text(en="active", ru="активирован")
        if in_venv
        else _ui_text(en="not found", ru="не обнаружен")
    )
    return DoctorEntry("Virtualenv", status, details)


def _check_dependencies() -> DoctorEntry:
    missing_required: list[str] = []
    missing_optional: list[str] = []
    for module in REQUIRED_IMPORTS:
        try:
            importlib.import_module(module)
        except Exception:
            missing_required.append(module)
    for module in OPTIONAL_IMPORTS:
        try:
            importlib.import_module(module)
        except Exception:
            missing_optional.append(module)
    if missing_required:
        joined_required = ", ".join(sorted(missing_required))
        details = _ui_text(
            en=f"missing: {joined_required}",
            ru=f"отсутствуют: {joined_required}",
        )
        if missing_optional:
            joined_optional = ", ".join(sorted(missing_optional))
            details = (
                f"{details}; "
                + _ui_text(
                    en=f"optional missing: {joined_optional} (non-blocking)",
                    ru=f"опционально отсутствуют: {joined_optional} (не блокирует запуск)",
                )
            )
        return DoctorEntry("Dependencies", "FAIL", details)
    if missing_optional:
        joined_optional = ", ".join(sorted(missing_optional))
        return DoctorEntry(
            "Dependencies",
            "WARN",
            _ui_text(
                en=f"optional missing: {joined_optional} (non-blocking)",
                ru=f"опционально отсутствуют: {joined_optional} (не блокирует запуск)",
            ),
        )
    return DoctorEntry(
        "Dependencies",
        "OK",
        _ui_text(en="imports OK", ru="импорты успешны"),
    )


def _check_config_files(base_dir: Path) -> tuple[list[DoctorEntry], dict[str, object]]:
    entries: list[DoctorEntry] = []
    data: dict[str, object] = {"accounts": [], "account_configs": []}
    resolved = resolve_config_paths(base_dir)

    raw_config, bot_config, yaml_errors = _load_doctor_bot_config(base_dir)
    if not resolved.two_file_mode:
        if yaml_errors:
            entries.append(DoctorEntry("config.yaml", "WARN", "; ".join(yaml_errors)))
        else:
            entries.append(
                DoctorEntry(
                    "config.yaml",
                    "OK",
                    _ui_text(en="loaded", ru="загружен"),
                )
            )
    data["raw_config"] = raw_config
    data["bot_config"] = bot_config

    if not resolved.two_file_mode:
        data["priority_v2_config"] = load_priority_v2_config(base_dir)
        data["vip_senders"] = load_vip_senders(base_dir)

    try:
        general = load_general_config(base_dir)
        entries.append(
            DoctorEntry(
                "settings.ini (general)",
                "OK",
                _ui_text(en="loaded", ru="загружен"),
            )
        )
        data["admin_chat_id"] = general.admin_chat_id
    except ConfigError as exc:
        entries.append(DoctorEntry("settings.ini", "FAIL", str(exc)))

    try:
        keys = load_keys_config(base_dir)
        token = keys.telegram_bot_token
        if resolved.two_file_mode:
            details = _ui_text(en="loaded", ru="загружен")
            if not token and resolved.keys_path.exists():
                legacy_keys = read_user_ini_with_defaults(
                    resolved.keys_path,
                    logger=logger,
                    scope_label="doctor legacy keys fallback",
                )
                token = str(
                    legacy_keys.get("telegram", "bot_token", fallback="")
                ).strip()
                if token:
                    details = _ui_text(
                        en="loaded (legacy keys.ini fallback)",
                        ru="загружен (legacy keys.ini fallback)",
                    )
            entries.append(DoctorEntry("accounts.ini (secrets)", "OK", details))
        else:
            status = "OK"
            details = _ui_text(en="loaded", ru="загружен")
            if not resolved.keys_path.exists():
                status = "WARN"
                details = _ui_text(
                    en="legacy keys.ini not found",
                    ru="legacy keys.ini не найден",
                )
            entries.append(DoctorEntry("keys.ini", status, details))
        data["telegram_bot_token"] = token
    except ConfigError as exc:
        entries.append(DoctorEntry("accounts.ini/keys.ini", "WARN", str(exc)))

    try:
        storage = load_storage_config(base_dir)
        data["db_path"] = storage.db_path
    except ConfigError as exc:
        entries.append(DoctorEntry("storage", "FAIL", str(exc)))

    try:
        web = load_web_config(base_dir)
        data["web_host"] = web.host
        data["web_port"] = web.port
        entries.append(
            DoctorEntry("web (settings.ini)", "OK", f"host={web.host}; port={web.port}")
        )
        if _is_port_busy(web.host, web.port):
            entries.append(
                DoctorEntry(
                    "web port availability",
                    "WARN",
                    _ui_text(
                        en=(
                            f"Port {web.port} is busy. Open "
                            f"{base_dir / 'settings.ini'} and change [web] port = ..."
                        ),
                        ru=(
                            f"Порт {web.port} занят. Откройте "
                            f"{base_dir / 'settings.ini'} и измените [web] port = ..."
                        ),
                    ),
                )
            )
        else:
            entries.append(
                DoctorEntry(
                    "web port availability",
                    "OK",
                    _ui_text(en="port available", ru="порт свободен"),
                )
            )
    except ConfigError as exc:
        entries.append(DoctorEntry("web (settings.ini)", "WARN", str(exc)))

    accounts_entry, accounts = _validate_accounts_ini(base_dir)
    entries.append(accounts_entry)
    data["accounts"] = accounts
    try:
        data["account_configs"] = load_accounts_config(base_dir)
    except ConfigError as exc:
        entries.append(DoctorEntry("accounts.ini (strict)", "FAIL", str(exc)))

    report_chat_id = _resolve_report_chat_id(data)
    data["report_chat_id"] = report_chat_id

    return entries, data


def _validate_accounts_ini(
    base_dir: Path,
) -> tuple[DoctorEntry, list[dict[str, object]]]:
    path = base_dir / "accounts.ini"
    if not path.exists():
        repo_root = Path(__file__).resolve().parents[1]
        source = repo_root / "mailbot_v26" / "config" / "accounts.ini.example"
        target = path
        return (
            DoctorEntry(
                "accounts.ini",
                "FAIL",
                _ui_text(
                    en=(
                        f"File not found: {path}. "
                        f'Create it with: copy "{source}" "{target}"'
                    ),
                    ru=(
                        f"Файл не найден: {path}. "
                        f'Создайте файл командой: copy "{source}" "{target}"'
                    ),
                ),
            ),
            [],
        )

    parser = read_user_ini_with_defaults(
        path,
        logger=logger,
        scope_label="doctor accounts.ini check",
    )
    accounts: list[dict[str, object]] = []
    issues: list[str] = []
    has_critical = False

    for section_name in parser.sections():
        if not ACCOUNT_ID_PATTERN.fullmatch(section_name):
            issues.append(
                _ui_text(
                    en=f"invalid section id: {section_name}",
                    ru=f"некорректный id секции: {section_name}",
                )
            )
            has_critical = True
            continue
        section = parser[section_name]
        raw_account_issues: list[str] = []
        display_account_issues: list[str] = []
        login = section.get("login", "").strip()
        password = section.get("password", "").strip()
        host = section.get("host", "").strip()
        chat_id = section.get("telegram_chat_id", "").strip()

        if not login:
            raw_account_issues.append("нет login")
            display_account_issues.append(
                _ui_text(en="missing login", ru="нет login")
            )
        if not password:
            raw_account_issues.append("нет password")
            display_account_issues.append(
                _ui_text(en="missing password", ru="нет password")
            )
        if not host:
            raw_account_issues.append("нет host")
            display_account_issues.append(_ui_text(en="missing host", ru="нет host"))

        try:
            port = section.getint("port", fallback=993)
            if not (1 <= port <= 65535):
                raw_account_issues.append("порт вне диапазона")
                display_account_issues.append(
                    _ui_text(en="port out of range", ru="порт вне диапазона")
                )
        except ValueError:
            port = None
            raw_account_issues.append("некорректный port")
            display_account_issues.append(
                _ui_text(en="invalid port", ru="некорректный port")
            )

        try:
            use_ssl = section.getboolean("use_ssl", fallback=True)
        except ValueError:
            use_ssl = None
            raw_account_issues.append("некорректный use_ssl")
            display_account_issues.append(
                _ui_text(en="invalid use_ssl", ru="некорректный use_ssl")
            )

        if not chat_id:
            raw_account_issues.append("нет telegram_chat_id")
            display_account_issues.append(
                _ui_text(
                    en="missing telegram_chat_id",
                    ru="нет telegram_chat_id",
                )
            )

        if any(
            issue in raw_account_issues
            for issue in (
                "missing login",
                "missing password",
                "missing host",
                "invalid port",
                "invalid use_ssl",
            )
        ):
            has_critical = True

        if display_account_issues:
            issues.append(f"{section_name}: {', '.join(display_account_issues)}")

        accounts.append(
            {
                "account_id": section_name,
                "login": login,
                "password": password,
                "host": host,
                "port": port,
                "use_ssl": use_ssl,
                "telegram_chat_id": chat_id,
            }
        )

    if not accounts:
        issues.append(
            _ui_text(
                en="accounts are not configured",
                ru="учётные записи не заданы",
            )
        )
        has_critical = True

    if not issues:
        status = "OK"
    else:
        status = "FAIL" if has_critical else "WARN"
    details = _ui_text(en="valid", ru="валидно") if not issues else "; ".join(issues)
    return DoctorEntry("accounts.ini", status, details), accounts


def _resolve_report_chat_id(data: dict[str, object]) -> str | None:
    admin_chat_id = str(data.get("admin_chat_id") or "").strip()
    if admin_chat_id:
        return admin_chat_id
    accounts = data.get("accounts") or []
    for account in accounts:
        chat_id = str(account.get("telegram_chat_id") or "").strip()
        if chat_id:
            return chat_id
    return None


def _is_port_busy(host: str, port: int) -> bool:
    if not host:
        host = "127.0.0.1"
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            sock.bind((host, int(port)))
        return False
    except OSError:
        return True


def _resolve_yaml_config_path(config_dir: Path | None) -> Path | None:
    return resolve_config_paths(config_dir).yaml_path


def _config_template_hint(config_path: Path, *, two_file_mode: bool = False) -> str:
    example_path = config_path.with_name(f"{config_path.name}.example")
    if two_file_mode:
        return _ui_text(
            en=(
                f"File not found: {config_path}. Use template {example_path}. "
                f"Copy: copy {example_path.name} {config_path.name}"
            ),
            ru=(
                f"Файл не найден: {config_path}. Используйте шаблон {example_path}. "
                f"Скопировать: copy {example_path.name} {config_path.name}"
            ),
        )
    compact_example_path = config_path.with_name("config.ini.compact.example")
    return _ui_text(
        en=(
            f"File not found: {config_path}. Use template {example_path} "
            f"or start from compact {compact_example_path}. "
            f"Copy (full): copy {example_path.name} {config_path.name}. "
            f"Copy (compact): copy config.ini.compact.example config.ini"
        ),
        ru=(
            f"Файл не найден: {config_path}. Используйте шаблон {example_path} "
            f"или начните с компактного {compact_example_path}. "
            f"Скопировать (полный): copy {example_path.name} {config_path.name}. "
            f"Скопировать (compact): copy config.ini.compact.example config.ini"
        ),
    )


def _build_default_bot_config() -> BotConfig:
    repo_root = Path(__file__).resolve().parents[1]
    return build_bot_config({}, repo_root=repo_root)


def _yaml_template_hint(config_dir: Path | None) -> str:
    if config_dir is not None and config_dir.is_file():
        config_path = config_dir
    else:
        base_dir = config_dir or Path(__file__).resolve().parent
        config_path = base_dir / "config.yaml"
    return f"Optional legacy config.yaml not found: {config_path}"


def _load_doctor_bot_config(
    config_dir: Path | None,
) -> tuple[dict[str, object], BotConfig, list[str]]:
    resolved = resolve_config_paths(config_dir)
    if resolved.two_file_mode:
        return {}, _build_default_bot_config(), []

    config_path = _resolve_yaml_config_path(config_dir)
    if config_path is None:
        message = _yaml_template_hint(config_dir)
        logger.info(message)
        return {}, _build_default_bot_config(), [message]

    try:
        raw = load_yaml_config(config_path)
    except YamlConfigError as exc:
        message = str(exc)
        raw_detail = getattr(exc, "raw_detail", None)
        logger.info(message)
        if raw_detail:
            logger.debug("doctor_config_yaml_parse_raw %s", raw_detail)
        return {}, _build_default_bot_config(), [message]

    ok, error = validate_yaml_config(raw)
    if not ok:
        message = error or "Invalid config.yaml"
        logger.warning("doctor config.yaml invalid: %s; using defaults", message)
        return raw, _build_default_bot_config(), [message]
    return raw, build_bot_config(raw, repo_root=Path(__file__).resolve().parents[1]), []


def _is_loopback_bind(bind: str) -> bool:
    if not bind:
        return False
    if bind.lower() == "localhost":
        return True
    try:
        return ipaddress.ip_address(bind).is_loopback
    except ValueError:
        return False


def _check_sqlite(db_path: object) -> DoctorEntry:
    if not db_path:
        return DoctorEntry(
            "SQLite",
            "FAIL",
            _ui_text(en="db_path is not set", ru="db_path не указан"),
        )
    path = Path(db_path)
    try:
        with sqlite3.connect(sqlite_readonly_uri(path), uri=True) as conn:
            cursor = conn.execute("SELECT name FROM sqlite_master WHERE type='table';")
            tables = {row[0] for row in cursor.fetchall()}
    except sqlite3.Error as exc:
        return DoctorEntry("SQLite", "FAIL", f"{path} ({exc})")

    missing = sorted(REQUIRED_TABLES - tables)
    if missing:
        joined = ", ".join(missing)
        return DoctorEntry(
            "SQLite",
            "WARN",
            _ui_text(en=f"missing tables: {joined}", ru=f"нет таблиц: {joined}"),
        )
    return DoctorEntry("SQLite", "OK", str(path))


def _check_privacy_backups(db_path: object) -> list[DoctorEntry]:
    """One line while backup archives made before the WP3a privacy scrub exist.

    Those archives hold the database as it was, possibly with the Telegram
    bot token inside stored error texts: the user should rotate the token.
    Read-only (the scrub marker); names no archive and shows no secret.
    """
    if not db_path:
        return []
    try:
        status = privacy_scrub_status(Path(str(db_path)))
    except (sqlite3.Error, OSError, ValueError) as exc:
        logger.warning("doctor_privacy_scrub_status_failed error_class=%s", type(exc).__name__)
        return []
    if status.old_backups <= 0:
        return []
    count = status.old_backups
    return [
        DoctorEntry(
            "Backups",
            "WARN",
            _ui_text(
                en=(
                    f"{count} backup archive(s) made before the privacy cleanup may contain "
                    "the Telegram bot token: revoke it in @BotFather, put the new token into "
                    "accounts.ini, then delete those archives"
                ),
                ru=(
                    f"{count} архив(ов) резервных копий, сделанных до очистки приватных данных, "
                    "могут содержать токен Telegram-бота: отзовите его в @BotFather, укажите "
                    "новый токен в accounts.ini и удалите эти архивы"
                ),
            ),
        )
    ]


def _check_telegram(bot_token: object) -> DoctorEntry:
    token = str(bot_token or "").strip()
    if not token:
        return DoctorEntry(
            "Telegram",
            "WARN",
            _ui_text(
                en="bot token is not set; sending skipped",
                ru="bot token не задан; отправка пропущена",
            ),
        )
    ok, details = ping_telegram(token)
    status = "OK" if ok else "WARN"
    return DoctorEntry("Telegram", status, details)


def _check_llm(base_dir: Path) -> list[DoctorEntry]:
    entries: list[DoctorEntry] = []
    try:
        config = llm_router._load_llm_config(base_dir)
        router = llm_router.LLMRouter(config)
    except Exception as exc:
        return [
            DoctorEntry(
                "LLM",
                "WARN",
                _ui_text(
                    en=f"config error: {exc}",
                    ru=f"ошибка конфигурации: {exc}",
                ),
            )
        ]

    entries.append(
        _check_provider(
            router, "gigachat", config.gigachat_enabled, config.gigachat_api_key
        )
    )
    entries.append(
        _check_provider(
            router,
            "cloudflare",
            config.cloudflare_enabled,
            (config.cloudflare_account_id, config.cloudflare_api_key),
        )
    )
    return entries


def _check_provider(
    router: llm_router.LLMRouter,
    name: str,
    enabled_flag: bool,
    has_credentials: object,
) -> DoctorEntry:
    provider = router._providers.get(name)
    if not enabled_flag and _is_missing_secret(has_credentials):
        return DoctorEntry(
            name.capitalize(),
            "WARN",
            _ui_text(en="disabled", ru="отключен"),
        )
    if _is_missing_secret(has_credentials):
        return DoctorEntry(name.capitalize(), "WARN", "NOT CONFIGURED")
    if not provider:
        return DoctorEntry(
            name.capitalize(),
            "WARN",
            _ui_text(en="provider unavailable", ru="провайдер недоступен"),
        )
    ok = provider.healthcheck()
    status = "OK" if ok else "WARN"
    details = (
        _ui_text(en="active", ru="активен")
        if ok
        else _ui_text(en="healthcheck failed", ru="проверка не пройдена")
    )
    return DoctorEntry(name.capitalize(), status, details)


def _check_imap(accounts: object, *, timeout_sec: float = 10.0) -> list[DoctorEntry]:
    if not accounts:
        return [
            DoctorEntry(
                "IMAP",
                "WARN",
                _ui_text(en="no configured accounts", ru="нет настроенных аккаунтов"),
            )
        ]

    results = check_mail_accounts(accounts, timeout_sec=timeout_sec)

    failures = [result for result in results if result.status != "OK"]
    if not failures:
        return [
            DoctorEntry(
                "IMAP",
                "OK",
                _ui_text(
                    en=f"{len(results)} accounts OK",
                    ru=f"{len(results)} аккаунтов в порядке",
                ),
            )
        ]

    status = "WARN"

    details = "; ".join(
        (
            f"{result.account_id}: "
            f"{result.error or _ui_text(en='error', ru='ошибка')}"
        )
        for result in failures
    )
    return [DoctorEntry("IMAP", status, details)]


def _format_report(entries: list[DoctorEntry], base_dir: Path) -> str:
    lines = [
        _ui_text(
            en="=== LETTERBOT DOCTOR REPORT ===",
            ru="=== ОТЧЁТ ДОКТОРА LETTERBOT ===",
        ),
        _ui_text(en=f"Version: {__version__}", ru=f"Версия: {__version__}"),
        _ui_text(
            en=f"Config directory: {base_dir}",
            ru=f"Каталог конфигурации: {base_dir}",
        ),
        "",
    ]
    for entry in entries:
        detail = f" ({entry.details})" if entry.details else ""
        status_display = _status_label(entry.status)
        lines.append(f"- {entry.component}: {status_display}{detail}")
    return "\n".join(lines)


def _send_report_to_telegram(
    report: str,
    bot_token: object,
    chat_id: object,
) -> tuple[bool, str | None]:
    token = str(bot_token or "")
    chat = str(chat_id or "")
    if not token or not chat:
        return False, "missing token or chat id"
    payload = TelegramPayload(
        html_text=telegram_safe(report),
        priority="🔵",
        metadata={"bot_token": token, "chat_id": chat},
    )
    try:
        result: DeliveryResult = send_telegram(payload)
        return result.delivered, result.error
    except Exception as exc:
        return False, str(exc)


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(prog="python -m mailbot_v26.doctor")
    parser.add_argument("--config-dir", default=None)
    parser.add_argument("--strict", action="store_true")
    args = parser.parse_args(argv)

    try:
        report = run_doctor(
            config_dir=Path(args.config_dir) if args.config_dir else None
        )
    except DependencyError as exc:
        print(str(exc), file=sys.stderr)
        sys.exit(2)

    sys.exit(report_exit_code(report, strict=bool(args.strict)))


__all__ = [
    "DoctorEntry",
    "DoctorReport",
    "has_critical_issues",
    "report_exit_code",
    "run_doctor",
    "run_doctor_checks",
    "main",
    "print_lan_url",
]
