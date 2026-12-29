from __future__ import annotations

import io
from dataclasses import dataclass
from pathlib import Path
from typing import Callable

from mailbot_v26.config_loader import ACCOUNT_ID_PATTERN, CONFIG_DIR
from mailbot_v26.config.ini_utils import new_user_ini_parser, read_user_ini_with_defaults
from mailbot_v26.config.paths import resolve_config_paths
from mailbot_v26.max_config import MAX_SECTION, active_max
from mailbot_v26.config_yaml import (
    SUPPORTED_SCHEMA_VERSION,
    ConfigError as YamlConfigError,
    load_config as load_yaml_config,
    validate_config_with_hints as validate_yaml_config_with_hints,
    get_schema_version,
)

SYSTEM_SECTIONS = {"telegram", "cloudflare", "gigachat", "llm", MAX_SECTION}
BOOTSTRAP_EXAMPLE_ACCOUNT_ID = "example_account"


@dataclass(frozen=True)
class ConfigFinding:
    """One validate-config / config-ready line, also shown on the dashboard.

    ``message`` writes the INI section it is about as "{section}" and never
    carries an option value; ``text`` is the exact line the CLI prints.
    """

    message: str
    section: str = ""

    @property
    def text(self) -> str:
        return self.shown(lambda section: section)

    def shown(self, label: Callable[[str], str]) -> str:
        """The line with the section name passed through ``label`` (masking)."""
        if not self.section:
            return self.message
        return self.message.replace("{section}", label(self.section))


SETTINGS_TEMPLATE = """[general]
check_interval = 120
max_email_mb = 15
max_attachment_mb = 15
max_zip_uncompressed_mb = 80
max_extracted_chars = 50000
max_extracted_total_chars = 120000
admin_chat_id =
attention_cost_per_hour = 0

[maintenance]
maintenance_mode = 0

[ingest]
allow_prestart_emails = false
first_run_bootstrap_hours = 24
first_run_bootstrap_max_messages = 20

[storage]
db_path = data/mailbot.sqlite

[web]
host = 127.0.0.1
port = 8787

[telegram_ui]
; Show engineering DecisionTrace in Telegram action row (false = hidden in normal UX).
show_decision_trace = false

[web_ui]
; Password for Web UI login. Empty is allowed only as local fallback and logs a warning.
password = CHANGE_ME
; Explicitly allow local smoke bypass for loopback-only/dev-safe checks (default keeps auth/CIDR strict).
allow_local_smoke_bypass = false

[llm]
primary = gigachat

[gigachat]
enabled = true
; Runtime credential lives in accounts.ini [gigachat].
; Legacy-only fallback remains supported in code for old settings.ini files.

[cloudflare]
enabled = true

[llm_safety]
gigachat_max_consecutive_errors = 3
gigachat_max_latency_sec = 10
gigachat_cooldown_sec = 600

[llm_queue]
llm_request_queue_enabled = false
max_concurrent_llm_calls = 1

[llm_usage]
llm_percentile_threshold = 80
llm_usage_window_days = 7
force_llm_always = false

[ui]
locale = en

[branding]
show_watermark = true

[features]
enable_auto_priority = true
enable_daily_digest = true
enable_weekly_digest = true
enable_weekly_accuracy_report = false
enable_weekly_calibration_report = false
enable_digest_insights = false
enable_digest_action_templates = false
enable_anomaly_alerts = true
enable_attention_economics = false
enable_hierarchical_mail_types = false
enable_quality_metrics = true
enable_preview_actions = true
enable_priority_v2 = true
enable_narrative_binding = true
enable_narrative_patterns = true
enable_circadian_delivery = true
enable_flow_protection = false
enable_attention_debt = true
enable_surprise_budget = true
enable_silence_as_signal = enabled
enable_deadlock_detection = enabled
enable_premium_processor = true
enable_premium_clarity_v1 = true
enable_behavior_metrics_digest = false
enable_trust_bootstrap = false
enable_regret_minimization = false
enable_uncertainty_queue = false
enable_commitment_chain_digest = false

[support]
; Master switch: false disables /support page and all web support surfaces.
enabled = false
; Visibility switch: hides nav/footer/cockpit link while keeping /support available when enabled=true.
show_in_nav = true
; Card/page title for support block.
label = Поддержать LetterBot.ru
; Calm helper text shown on support page hero.
text = LetterBot.ru остаётся бесплатным. Спасибо за поддержку развития.
; The support URL is fixed in source (mailbot_v26/config_loader.py)
; and always points to the official LetterBot.ru project page.
; This setting is read-only and cannot be changed here.
; url = https://boosty.to/personalbot/donate?qr=true  [hardcoded]
; Secondary details line (bank, SBP, context).
details = Например: Boosty / СБП / карта
; Optional QR image path relative to config folder (png/jpg/svg).
qr_image = support_qr.png
; Weekly Telegram support footer switch (existing behavior, rate-limited).
telegram = true
; Min days between asks (hard cap: 30 by default).
min_days_between_asks = 30
; Short message shown in weekly digest footer.
message = Поддержать LetterBot.ru → https://letterbot.ru

[premium_clarity]
premium_clarity_confidence_dots = auto
premium_clarity_confidence_threshold = 75
premium_clarity_confidence_dots_scale = 10

[daily_digest]
enabled = true
hour = 9
minute = 0

[weekly_digest]
weekday = fri
hour = 19
minute = 0

[weekly_accuracy_report]
window_days = 7

[weekly_calibration_report]
window_days = 7
top_n = 3
min_corrections = 10

[digest_insights]
window_days = 7
max_items = 3

[commitment_chain_digest]
window_days = 30
max_entities = 3
max_items_per_entity = 2

[behavior_metrics_digest]
window_days = 7

[uncertainty_queue]
window_days = 1
min_confidence = 70
max_items = 5

[trust_bootstrap]
learning_days = 14
min_samples = 10
max_allowed_surprise_rate = 0.30
hide_action_templates_until_ready = true
templates_window_days = 7
templates_min_corrections = 10
templates_max_surprise_rate = 0.15

[regret_minimization]
window_days = 90
trust_drop_window_days = 7
min_samples = 5

[delivery_policy]
immediate_value_threshold = 60
critical_risk_threshold = 80

[flow_protection]
focus_hours = 9-12

[auto_priority_gate]
enabled = true
window_days = 30
min_samples = 10
max_correction_rate = 0.15
cooldown_hours = 168

[deadlock_policy]
window_days = 5
min_messages = 10
cooldown_hours = 168
max_per_run = 20

[silence_policy]
lookback_days = 60
min_messages = 5
silence_factor = 3.0
min_silence_days = 7
cooldown_hours = 336
max_per_run = 20

[trust]
half_life_days = 90
weight_commitment = 0.5
weight_response = 0.3
weight_trend = 0.2
max_response_stddev_hours = 72
min_response_samples = 2
min_trend_samples = 2
"""

ACCOUNTS_TEMPLATE = """[example_account]
; account_id rules: lowercase, [a-z0-9_], no spaces.
; For Windows login use domain\\user without quotes (example: HQ\\MedvedevSS).
login = user@example.com
password = CHANGE_ME
host = imap.example.com
port = 993
use_ssl = true
telegram_chat_id = CHANGE_ME

[telegram]
bot_token = CHANGE_ME
chat_id = CHANGE_ME

[cloudflare]
account_id = CHANGE_ME
api_token = CHANGE_ME

[gigachat]
api_key = CHANGE_ME
"""


def _write_if_missing(path: Path, content: str) -> bool:
    if path.exists():
        return False
    path.write_text(content, encoding="utf-8")
    return True


def _write_example(path: Path, content: str) -> bool:
    example_path = path.with_name(f"{path.name}.example")
    if example_path.exists():
        return False
    example_path.write_text(content, encoding="utf-8")
    return True


def init_config(base_dir: Path = CONFIG_DIR) -> dict[str, list[Path]]:
    base_dir.mkdir(parents=True, exist_ok=True)
    created: list[Path] = []
    examples: list[Path] = []

    targets = {
        base_dir / "settings.ini": SETTINGS_TEMPLATE,
        base_dir / "accounts.ini": ACCOUNTS_TEMPLATE,
    }

    for path, content in targets.items():
        if _write_if_missing(path, content):
            created.append(path)
            continue
        if _write_example(path, content):
            examples.append(path.with_name(f"{path.name}.example"))

    return {"created": created, "examples": examples}


def run_init_config(base_dir: Path = CONFIG_DIR) -> None:
    result = init_config(base_dir)
    created = result["created"]
    examples = result["examples"]

    print("init-config: configuration templates ready.")
    for path in created:
        print(f"CREATED: {path}")
    for path in examples:
        print(f"EXAMPLE: {path}")


def _write_text(path: Path, content: str) -> None:
    path.write_text(content, encoding="utf-8")


def migrate_two_file_config(
    base_dir: Path = CONFIG_DIR,
    *,
    legacy_backups: bool = True,
    write: Callable[[Path, str], None] = _write_text,
) -> dict[str, list[Path]]:
    """Convert config.ini / config.yaml / keys.ini to settings.ini + accounts.ini.

    Both new files are computed before either is written, and ``write`` is the
    only way settings.ini / accounts.ini are written (the Settings page passes
    an atomic writer with backup). The legacy files are only read; with
    ``legacy_backups=False`` (the Settings page) no ``.bak`` copy of them is
    written either.
    """
    base_dir.mkdir(parents=True, exist_ok=True)
    backups: list[Path] = []
    created: list[Path] = []

    settings_path = base_dir / "settings.ini"
    accounts_path = base_dir / "accounts.ini"
    legacy_settings = base_dir / "config.ini"
    legacy_keys = base_dir / "keys.ini"
    legacy_yaml = base_dir / "config.yaml"

    settings_text: str | None = None
    if not settings_path.exists():
        if legacy_settings.exists():
            settings_text = legacy_settings.read_text(encoding="utf-8")
        else:
            settings_text = SETTINGS_TEMPLATE

    accounts_missing = not accounts_path.exists()
    accounts_text = ACCOUNTS_TEMPLATE if accounts_missing else None
    if legacy_keys.exists():
        # utf-8-sig: Notepad's "UTF-8 with BOM" must parse like plain UTF-8.
        # Values as written (no %-interpolation), like every user INI reader.
        parser = new_user_ini_parser()
        if accounts_text is None:
            parser.read(accounts_path, encoding="utf-8-sig")
        else:
            parser.read_string(accounts_text)
        legacy = new_user_ini_parser()
        legacy.read(legacy_keys, encoding="utf-8-sig")
        for section in ("telegram", "cloudflare"):
            if section in legacy and section not in parser:
                parser[section] = dict(legacy[section])
        buffer = io.StringIO()
        parser.write(buffer)
        accounts_text = buffer.getvalue()

    if settings_text is not None:
        write(settings_path, settings_text)
        created.append(settings_path)
    if accounts_text is not None:
        write(accounts_path, accounts_text)
        if accounts_missing:
            created.append(accounts_path)

    if legacy_backups:
        for legacy_path, suffix in (
            (legacy_settings, ".ini.bak"),
            (legacy_yaml, ".yaml.bak"),
            (legacy_keys, ".ini.bak"),
        ):
            if not legacy_path.exists():
                continue
            backup = legacy_path.with_suffix(suffix)
            if not backup.exists():
                backup.write_text(
                    legacy_path.read_text(encoding="utf-8"), encoding="utf-8"
                )
                backups.append(backup)

    return {"created": created, "backups": backups}


def run_migrate_config(base_dir: Path = CONFIG_DIR) -> None:
    result = migrate_two_file_config(base_dir)
    print("Using new 2-file config mode")
    for path in result["created"]:
        print(f"CREATED: {path}")
    for path in result["backups"]:
        print(f"BACKUP: {path}")


def _is_placeholder(value: str) -> bool:
    token = value.strip()
    return not token or token == "CHANGE_ME"


def _is_imap_section(section_name: str) -> bool:
    return section_name.lower() not in SYSTEM_SECTIONS


def _is_bootstrap_example_account(section_name: str) -> bool:
    return section_name.strip().lower() == BOOTSTRAP_EXAMPLE_ACCOUNT_ID


def config_ready_findings(
    base_dir: Path = CONFIG_DIR,
) -> tuple[list[ConfigFinding], list[ConfigFinding]]:
    """(critical, warnings) of config-ready; check_config_ready prints them."""
    critical: list[ConfigFinding] = []
    warnings: list[ConfigFinding] = []

    accounts_path = base_dir / "accounts.ini"
    if not accounts_path.exists():
        critical.append(ConfigFinding("Missing accounts.ini"))
        return critical, warnings

    parser = read_user_ini_with_defaults(
        accounts_path,
        scope_label="config-ready accounts.ini",
    )
    if not parser.sections():
        critical.append(ConfigFinding("accounts.ini has no sections"))
        return critical, warnings

    has_valid_imap_account = False
    for section_name in parser.sections():
        if not _is_imap_section(section_name):
            continue

        if not ACCOUNT_ID_PATTERN.fullmatch(section_name):
            critical.append(
                ConfigFinding(
                    "Invalid IMAP account section '{section}': use lowercase [a-z0-9_], no spaces",
                    section_name,
                )
            )
            continue

        if _is_bootstrap_example_account(section_name):
            critical.append(
                ConfigFinding(
                    "[example_account] is still the bootstrap template: rename the section "
                    "and replace example login/host values"
                )
            )
            continue

        section = parser[section_name]
        missing = [
            key
            for key in ("login", "password", "host", "port", "use_ssl")
            if _is_placeholder(section.get(key, ""))
        ]
        if missing:
            critical.append(
                ConfigFinding(
                    f"[{{section}}] missing required fields: {', '.join(missing)}",
                    section_name,
                )
            )
            continue

        try:
            port = section.getint("port")
            if not (1 <= port <= 65535):
                critical.append(
                    ConfigFinding("[{section}] port must be between 1 and 65535", section_name)
                )
                continue
        except ValueError:
            critical.append(ConfigFinding("[{section}] port must be an integer", section_name))
            continue

        try:
            section.getboolean("use_ssl")
        except ValueError:
            critical.append(ConfigFinding("[{section}] use_ssl must be true/false", section_name))
            continue

        has_valid_imap_account = True

    if not has_valid_imap_account:
        critical.append(ConfigFinding("No ready IMAP account found in accounts.ini"))

    destination = active_max(parser)
    if destination:
        if destination.error:
            critical.append(ConfigFinding("Invalid MAX token or recipient. Check Settings > MAX."))
        return critical, warnings
    telegram_section = parser["telegram"] if parser.has_section("telegram") else None
    if telegram_section is None or _is_placeholder(
        telegram_section.get("bot_token", "")
    ):
        warnings.append(
            ConfigFinding(
                "[telegram] bot_token is not configured (Telegram delivery may be disabled)"
            )
        )

    return critical, warnings


def check_config_ready(
    base_dir: Path = CONFIG_DIR,
) -> tuple[bool, list[str], list[str]]:
    critical, warnings = config_ready_findings(base_dir)
    return (
        not critical,
        [finding.text for finding in critical],
        [finding.text for finding in warnings],
    )


def run_config_ready(base_dir: Path = CONFIG_DIR, *, verbose: bool = False) -> int:
    ready, critical, warnings = check_config_ready(base_dir)
    if verbose:
        print("config-ready: readiness report")
        print(f"STATUS: {'OK' if ready else 'NOT_READY'}")
        for item in critical:
            print(f"CRITICAL: {item}")
        for item in warnings:
            print(f"WARN: {item}")
    return 0 if ready else 2


def validate_config_findings(base_dir: Path = CONFIG_DIR) -> list[ConfigFinding]:
    """validate-config's findings; validate_config returns their CLI lines."""
    issues: list[ConfigFinding] = []

    settings_path = base_dir / "settings.ini"
    legacy_settings_path = base_dir / "config.ini"
    accounts_path = base_dir / "accounts.ini"

    if not base_dir.exists():
        issues.append(ConfigFinding(f"Config directory not found: {base_dir}"))
        return issues

    if not settings_path.exists() and not legacy_settings_path.exists():
        issues.append(ConfigFinding("Missing settings.ini (or legacy config.ini)"))
    if not accounts_path.exists():
        issues.append(ConfigFinding("Missing accounts.ini"))

    if not accounts_path.exists():
        return issues

    parser = read_user_ini_with_defaults(
        accounts_path,
        scope_label="validate-config accounts.ini",
    )

    if not parser.sections():
        issues.append(ConfigFinding("accounts.ini has no account sections"))
        return issues

    destination = active_max(parser)
    if destination and destination.error:
        issues.append(ConfigFinding("Invalid MAX token or recipient. Check Settings > MAX."))
    has_imap_section = False
    # [telegram] chat_id is the default chat for mailboxes without their own.
    default_chat_id = (
        parser.get("telegram", "chat_id", fallback="")
        if parser.has_section("telegram")
        else ""
    )

    for section_name in parser.sections():
        section = parser[section_name]
        lowered = section_name.lower()

        if lowered == MAX_SECTION or (destination and lowered == "telegram"):
            continue
        if lowered == "telegram":
            if _is_placeholder(section.get("bot_token", "")):
                issues.append(ConfigFinding("[telegram] bot_token is not configured"))
            continue

        if lowered == "cloudflare":
            if _is_placeholder(section.get("account_id", "")):
                issues.append(ConfigFinding("[cloudflare] account_id is not configured"))
            if _is_placeholder(section.get("api_token", "")):
                issues.append(ConfigFinding("[cloudflare] api_token is not configured"))
            continue

        if lowered == "gigachat":
            if _is_placeholder(section.get("api_key", "")):
                issues.append(ConfigFinding("[gigachat] api_key is not configured"))
            continue

        if lowered == "llm":
            if _is_placeholder(section.get("primary", "")):
                issues.append(ConfigFinding("[llm] primary is not configured"))
            continue

        has_imap_section = True
        messages: list[str] = []
        if not ACCOUNT_ID_PATTERN.fullmatch(section_name):
            issues.append(
                ConfigFinding(
                    "Invalid account_id '{section}': use lowercase [a-z0-9_], no spaces",
                    section_name,
                )
            )
            continue

        host = section.get("host", "").strip()
        if not host:
            messages.append("[{section}] host is required")

        login = section.get("login", "").strip()
        if not login:
            messages.append("[{section}] login is required")

        password = section.get("password", "").strip()
        if not password:
            messages.append("[{section}] password is required")

        if "port" not in section:
            messages.append("[{section}] port is required")
        else:
            try:
                port = section.getint("port")
                if not (1 <= port <= 65535):
                    messages.append("[{section}] port must be between 1 and 65535")
            except ValueError:
                messages.append("[{section}] port must be an integer")

        if "use_ssl" not in section:
            messages.append("[{section}] use_ssl is required (true/false)")
        else:
            try:
                section.getboolean("use_ssl")
            except ValueError:
                messages.append("[{section}] use_ssl must be true/false")

        telegram_chat_id = section.get("telegram_chat_id", "").strip()
        if not destination and not telegram_chat_id and _is_placeholder(default_chat_id):
            messages.append(
                "[{section}] telegram_chat_id is recommended for Telegram delivery"
            )
        for message in messages:
            issues.append(ConfigFinding(message, section_name))

    if not has_imap_section:
        issues.append(ConfigFinding("accounts.ini has no IMAP account sections"))

    return issues


def validate_config(base_dir: Path = CONFIG_DIR) -> tuple[bool, list[str]]:
    findings = validate_config_findings(base_dir)
    return not findings, [finding.text for finding in findings]


def _resolve_yaml_config_path(base_dir: Path = CONFIG_DIR) -> Path | None:
    return resolve_config_paths(base_dir).yaml_path


def run_validate_config(
    base_dir: Path = CONFIG_DIR, *, compat: bool = False, strict: bool = False
) -> int:
    if not compat:
        ok, errors = validate_config(base_dir)
        print("validate-config: configuration report")
        if ok:
            print("STATUS: OK")
            return 0

        print("STATUS: WARN")
        for error in errors:
            print(f"WARN: {error}")
        return 1 if strict else 0

    config_path = _resolve_yaml_config_path(base_dir)
    if config_path is None:
        config_path = Path(base_dir) / "config.yaml"
    try:
        raw_config = load_yaml_config(config_path)
    except (FileNotFoundError, YamlConfigError, OSError) as exc:
        print(f"[INFO] {exc}")
        return 0

    schema_version = get_schema_version(raw_config)
    ok, error, hints = validate_yaml_config_with_hints(raw_config)

    print(f"Supported schema_version: {SUPPORTED_SCHEMA_VERSION}")
    print(f"Config schema_version: {schema_version}")
    print(f"Status: {'OK' if ok else 'FAIL'}")
    if error:
        print(f"Error: {error}")
    for hint in hints:
        print(f"Hint: {hint}")

    if ok:
        return 0
    return 2
