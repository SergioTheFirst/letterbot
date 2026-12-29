"""MAX is an explicit alternative to Telegram for the whole installation."""
from __future__ import annotations

import configparser
import re
from dataclasses import dataclass, field

# A dotted section cannot shadow an existing mailbox (including one named max).
MAX_SECTION = "delivery.max"


def valid_token(value: object) -> bool:
    return (
        isinstance(value, str)
        and value.upper() != "CHANGE_ME"
        and re.fullmatch(r"[!-~]{1,512}", value) is not None
    )


def valid_target(target_type: object, target_id: object) -> bool:
    if target_type not in ("user_id", "chat_id") or not isinstance(target_id, str):
        return False
    if not re.fullmatch(r"-?[1-9][0-9]{0,18}", target_id):
        return False
    lower = 1 if target_type == "user_id" else -(2**63)
    return lower <= int(target_id) < 2**63


@dataclass(frozen=True)
class MaxDelivery:
    token: str = field(repr=False)
    target_type: str
    target_id: str

    @property
    def scope(self) -> str:
        return f"max:{self.target_type}:{self.target_id}"

    @property
    def error(self) -> str:
        if not valid_token(self.token):
            return "max_token"
        if not valid_target(self.target_type, self.target_id):
            return "max_target"
        return ""


def max_settings(parser: configparser.ConfigParser) -> MaxDelivery:
    def value(key: str, default: str = "") -> str:
        return parser.get(MAX_SECTION, key, raw=True, fallback=default).strip()

    return MaxDelivery(value("bot_token"), value("target_type", "user_id"), value("target_id"))


def active_max(parser: configparser.ConfigParser) -> MaxDelivery | None:
    if not parser.has_option(MAX_SECTION, "enabled"):
        return None
    try:
        enabled = parser.getboolean(MAX_SECTION, "enabled")
    except ValueError:
        # Reject an ambiguous route instead of falling back to another recipient.
        return MaxDelivery("", "", "")
    return max_settings(parser) if enabled else None
