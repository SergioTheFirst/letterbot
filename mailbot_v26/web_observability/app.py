from __future__ import annotations

import argparse
import base64
import csv
import configparser
import hashlib
import hmac
import html
import io
import mimetypes
import ipaddress
import json
import logging
import math
import os
import re
import secrets
import socket
import sqlite3
import sys
import threading
import time
from collections import Counter, deque
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable, Iterable, Mapping, Optional
from urllib.parse import urlsplit

try:
    from flask import (
        Flask,
        Response,
        g,
        jsonify,
        redirect,
        render_template,
        request,
        session,
        url_for,
    )

    USING_FLASK_STUB = False
except ModuleNotFoundError:
    from mailbot_v26.web_observability.flask_stub import (
        Flask,
        Response,
        jsonify,
        redirect,
        render_template,
        request,
        session,
        url_for,
    )

    g = None  # the stub sends no CSP header, so no nonce is needed
    USING_FLASK_STUB = True

from mailbot_v26.config.route_status import read_route_status
from mailbot_v26.config_loader import (
    CONFIG_DIR,
    _PROJECT_SUPPORT_URL,
    load_storage_config,
    load_web_config,
    load_web_ui_password_from_ini,
)
from mailbot_v26.config.paths import app_root, resolve_config_paths, runtime_log_path
from mailbot_v26.storage.sqlite_uri import sqlite_readonly_uri
from mailbot_v26.deps import DependencyError, require_runtime_for
from mailbot_v26.config_yaml import (
    ConfigError as YamlConfigError,
    _is_default_weak_web_password,
    load_config as load_yaml_config,
    validate_config as validate_yaml_config,
    resolve_support_enabled,
)
from mailbot_v26.observability.calibration_report import (
    compute_priority_calibration_report,
)
from mailbot_v26.observability.decision_trace_store import load_latest_decision_traces
from mailbot_v26.observability.decision_trace_v1 import (
    from_canonical_json,
    get_default_decision_trace_emitter,
)
from mailbot_v26.observability.decision_trace_view import summaries_as_payload
from mailbot_v26.events.contract import EventType
from mailbot_v26.storage.analytics import KnowledgeAnalytics
from mailbot_v26.system.truth_guard import (
    assert_not_projection_source,
    mark_as_stale,
)
from mailbot_v26.ui.i18n import DEFAULT_LOCALE, get_locale, t as i18n_t
from mailbot_v26.version import get_version
from mailbot_v26.web_observability.doctor_export import build_diagnostics_zip
from mailbot_v26.tools.networking import get_primary_ipv4

logger = logging.getLogger(__name__)

ALLOWED_WINDOWS = {7, 30, 90}
ALLOWED_ARCHIVE_WINDOWS = {1, 7, 30, 90}
ARCHIVE_PAGE_SIZE = 25
COMMITMENTS_PAGE_SIZE = 50
ARCHIVE_STATUSES = {"any", "ok", "warn", "fail"}
ARCHIVE_PRIORITY_FILTERS = {"", "high", "medium", "low", "suppressed"}
ARCHIVE_CONFIDENCE_FILTERS = {"", "high", "medium", "low"}
ARCHIVE_DOC_KINDS = (
    "invoice",
    "payroll",
    "reconciliation",
    "contract",
    "generic",
    "other",
)
COMMITMENT_STATUSES = {"open", "closed", "all"}
EVENTS_GROUP_PAGE_SIZE = 20
EVENT_FILTERS = {"all", "processing", "delivery", "health", "learning"}
WEB_EMAIL_REDACTED_PREVIEW = "Summary hidden"
# Any address-shaped token, not only ASCII dotted ones: IDN local parts and
# hosts and dotless hosts (root@localhost) are masked too. Bounded by the RFC
# 5321 local-part/domain limits so a long token cannot make matching quadratic.
WEB_EMAIL_PATTERN = re.compile(
    r"[^\s@<>()\[\]{},;:'\"]{1,64}@[^\s@<>()\[\]{},;:'\"]{1,255}"
)
LANE_KEYS = ("all", "critical", "commitments", "deferred", "failures", "learning")
LANE_LABELS = {
    "all": "all",
    "critical": "critical",
    "commitments": "commitments",
    "deferred": "deferred",
    "failures": "failures",
    "learning": "learning",
}
ALLOWED_ATTENTION_SORTS = {"time", "cost", "count"}
DEFAULT_HOMEPAGE_DONATE_URL = "https://pay.cloudtips.ru/p/00d77c6a"
DEFAULT_HOMEPAGE_DONATE_QR_PATH = Path(__file__).resolve().parent.parent / "qrcode.png"
DEFAULT_HOMEPAGE_DONATE_QR_ALT = "QR code to support LetterBot.ru"
DEFAULT_HOMEPAGE_DONATE_QR_SIZE = 192


@dataclass(frozen=True)
class DashboardVars:
    account_emails: list[str]
    window_days: int
    limit: int
    pii: bool


@dataclass(frozen=True)
class WebUISettings:
    enabled: bool
    bind: str
    port: int
    password: str
    api_token: str
    allow_lan: bool
    allow_cidrs: list[str]
    prod_server: bool
    require_strong_password_on_lan: bool
    allow_local_smoke_bypass: bool = False


@dataclass(frozen=True)
class SupportMethod:
    type: str
    label: str
    details: str
    phone: str
    number: str
    url: str
    qr_image: str
    qr_image_data_uri: str


@dataclass(frozen=True)
class SupportSettings:
    enabled: bool
    show_in_nav: bool
    methods: list[SupportMethod]
    text: str = ""


_TTL_CACHE_MAX_ENTRIES = 256


class _TTLCache:
    """TTL cache bounded in size.

    Keys often carry a DB change token or a time bucket, so stale keys are never
    requested again; ``set`` prunes expired entries and evicts the oldest ones
    beyond ``max_entries`` so memory stays bounded in a long-running process.
    """

    def __init__(
        self, ttl_seconds: float, max_entries: int = _TTL_CACHE_MAX_ENTRIES
    ) -> None:
        self._ttl_seconds = max(0.0, ttl_seconds)
        self._max_entries = max(1, int(max_entries))
        # Insertion order == store order (set re-inserts), so the oldest is first.
        self._items: dict[tuple[object, ...], tuple[float, object]] = {}
        self._lock = threading.Lock()

    def get(self, key: tuple[object, ...]) -> object | None:
        if not self._ttl_seconds:
            return None
        with self._lock:
            item = self._items.get(key)
            if not item:
                return None
            stored_at, value = item
            if time.monotonic() - stored_at > self._ttl_seconds:
                self._items.pop(key, None)
                return None
            return value

    def set(self, key: tuple[object, ...], value: object) -> None:
        if not self._ttl_seconds:
            return
        now = time.monotonic()
        with self._lock:
            self._items.pop(key, None)
            self._items[key] = (now, value)
            while self._items:
                oldest_key = next(iter(self._items))
                stored_at, _ = self._items[oldest_key]
                if (
                    len(self._items) <= self._max_entries
                    and now - stored_at <= self._ttl_seconds
                ):
                    break
                del self._items[oldest_key]


STATUS_STRIP_REFRESH_MS = 10_000
HEALTH_REFRESH_MS = 30_000
DASHBOARD_REFRESH_MS = 15_000
STATUS_STRIP_STALE_SECONDS = 900.0
PROCESSING_SPANS_STALE_SECONDS = 900.0

_COCKPIT_CACHE = _TTLCache(10.0)
_HEALTH_SUMMARY_CACHE = _TTLCache(15.0)
_HEALTH_COMPONENT_CACHE = _TTLCache(30.0)
_HEALTH_INCIDENT_CACHE = _TTLCache(30.0)
_EVENTS_NARRATIVE_CACHE = _TTLCache(20.0)
_COMMITMENTS_CACHE = _TTLCache(20.0)
_COMMITMENTS_COUNT_CACHE = _TTLCache(15.0)
_ATTENTION_TOTALS_CACHE = _TTLCache(20.0)
_ATTENTION_TABLE_CACHE = _TTLCache(20.0)
_BUDGET_CACHE = _TTLCache(20.0)
_TRIAGE_LANES_CACHE = _TTLCache(20.0)
_DECISION_TRACE_CACHE = _TTLCache(20.0)
_DECISION_TRACE_HIST_CACHE = _TTLCache(30.0)
_DASHBOARD_CACHE: dict[str, Any] = {
    "ts": 0.0,
    "payload": None,
    "key": None,
}
# The key already carries the DB change token; the entry must outlive one
# cockpit poll interval or the next poll can never hit it.
_DASHBOARD_CACHE_TTL = 2 * DASHBOARD_REFRESH_MS / 1000.0
# strftime('%s', ...) returns TEXT, and TEXT compares greater than any number:
# window filters must cast it or they count every row ever stored.
_SQL_EMAIL_EPOCH = (
    "COALESCE(CAST(strftime('%s', received_at) AS INTEGER), "
    "CAST(strftime('%s', created_at) AS INTEGER), 0)"
)
_SQL_CREATED_EPOCH = "COALESCE(CAST(strftime('%s', created_at) AS INTEGER), 0)"


def _open_readonly_connection(db_path: Path) -> sqlite3.Connection:
    # as_uri() escapes '#', '?' and '%' that would otherwise split the URI.
    uri = sqlite_readonly_uri(db_path)
    conn = sqlite3.connect(uri, uri=True)
    try:
        conn.execute("PRAGMA busy_timeout = 750")
        conn.execute("PRAGMA query_only = ON")
    except sqlite3.Error:
        conn.close()
        raise
    return conn


def _table_columns(conn: sqlite3.Connection, table_name: str) -> set[str]:
    try:
        rows = conn.execute(f"PRAGMA table_info({table_name});").fetchall()
    except sqlite3.Error:
        return set()
    return {str(row[1]) for row in rows}


def _render_template(app: Flask, template_name: str, **context: object) -> str:
    context.setdefault("request", request)
    context.setdefault("session", session)
    context.setdefault("ui_locale", str(app.config.get("UI_LOCALE") or DEFAULT_LOCALE))
    support_settings = app.config.get("SUPPORT_SETTINGS")
    support_enabled = bool(
        isinstance(support_settings, SupportSettings) and support_settings.enabled
    )
    support_nav_enabled = bool(
        support_enabled
        and isinstance(support_settings, SupportSettings)
        and support_settings.show_in_nav
    )
    support_url = ""
    if isinstance(support_settings, SupportSettings):
        for method in support_settings.methods:
            candidate = str(method.url or "").strip()
            if candidate:
                support_url = candidate
                break
    donate_enabled = bool(app.config.get("DONATE_ENABLED", False))
    context.setdefault("support_enabled", support_enabled)
    context.setdefault("support_url", support_url)
    context.setdefault("support_nav_enabled", support_nav_enabled)
    context.setdefault("cfg", {"features": {"donate_enabled": donate_enabled}})
    context.setdefault("homepage_donate", app.config.get("HOMEPAGE_DONATE", {}))
    context.setdefault("app_version", get_version())
    context.setdefault("csp_nonce", _csp_nonce())
    if USING_FLASK_STUB:
        template_path = Path(app.template_folder or "") / template_name
        return _render_stub_html(template_name, context, template_path)
    return render_template(template_name, **context)


def _csp_nonce() -> str:
    """Per-request nonce shared by the CSP header and inline <script> tags."""
    if g is None:
        return ""
    nonce = getattr(g, "csp_nonce", None)
    if not nonce:
        nonce = secrets.token_urlsafe(18)
        g.csp_nonce = nonce
    return str(nonce)


def _apply_security_headers(response: Response) -> Response:
    response.headers["Content-Security-Policy"] = (
        f"script-src 'self' 'nonce-{_csp_nonce()}'; object-src 'none'; "
        "base-uri 'none'; frame-ancestors 'none'"
    )
    response.headers["X-Frame-Options"] = "DENY"
    response.headers["X-Content-Type-Options"] = "nosniff"
    response.headers["Referrer-Policy"] = "no-referrer"
    return response


def _render_stub_html(
    template_name: str, context: Mapping[str, object], template_path: Path
) -> str:
    dashboard_vars = (
        context.get("dashboard_vars") if isinstance(context, Mapping) else None
    )
    window_val = getattr(dashboard_vars, "window_days", 7) if dashboard_vars else 7
    limit_val = getattr(dashboard_vars, "limit", 25) if dashboard_vars else 25
    account_scope = ""
    if dashboard_vars and getattr(dashboard_vars, "account_emails", None):
        account_scope = ",".join(getattr(dashboard_vars, "account_emails"))
    account_email = html.escape(str(context.get("account_email") or ""))
    lane_value = (
        html.escape(str(context.get("lane") or "")) if "lane" in context else ""
    )

    def _options(values: list[int], selected: int) -> str:
        opts: list[str] = []
        for value in values:
            sel = " selected" if value == selected else ""
            opts.append(f'<option value="{value}"{sel}>{value}</option>')
        if selected not in values:
            opts.append(f'<option value="{selected}" selected>{selected}</option>')
        return "".join(opts)

    account_hidden = (
        f'<input type="hidden" name="account_email" value="{account_email}">'
        if account_email
        else ""
    )
    lane_hidden = (
        f'<input type="hidden" name="lane" value="{lane_value}">' if lane_value else ""
    )
    cfg = context.get("cfg") if isinstance(context, Mapping) else {}
    features = cfg.get("features") if isinstance(cfg, Mapping) else {}
    donate_enabled = (
        bool(features.get("donate_enabled")) if isinstance(features, Mapping) else False
    )
    nav_support_enabled = (
        bool(context.get("support_nav_enabled"))
        if isinstance(context, Mapping)
        else False
    ) and donate_enabled
    support_enabled = (
        bool(context.get("support_enabled")) if isinstance(context, Mapping) else False
    )
    support_url = (
        str(context.get("support_url") or "").strip()
        if isinstance(context, Mapping)
        else ""
    )
    donate_surfaces_enabled = support_enabled and bool(support_url)
    nav_links = [
        '<a href="/" class="nav-link">Cockpit</a>',
        '<a href="/archive" class="nav-link">Archive</a>',
        '<a href="/health" class="nav-link">Health</a>',
        '<a href="/events" class="nav-link">Events</a>',
        '<a href="/doctor" class="nav-link">Doctor</a>',
    ]
    if nav_support_enabled:
        nav_links.append('<a href="/support" class="nav-link">Support</a>')
    header = (
        f"<nav>{''.join(nav_links)}</nav>"
        '<div class="dashboard-vars">'
        f'<input id="account_emails" name="account_emails" value="{html.escape(account_scope)}">'
        f'<select name="window_days">{_options([7, 30, 90], int(window_val))}</select>'
        f'<select name="limit">{_options([10, 25, 50], int(limit_val))}</select>'
        f"{account_hidden}"
        f"{lane_hidden}"
        "</div>"
    )

    if template_name in {"bridge.html", "cockpit.html"}:
        activity_rows = (
            context.get("activity_rows") if isinstance(context, Mapping) else []
        )
        digest_today = (
            context.get("digest_today") if isinstance(context, Mapping) else []
        )
        digest_week = context.get("digest_week") if isinstance(context, Mapping) else []
        engineer_mode = (
            bool(context.get("engineer_mode"))
            if isinstance(context, Mapping)
            else False
        )
        lane_pills = context.get("lane_pills") if isinstance(context, Mapping) else []
        lane_html = ""
        if isinstance(lane_pills, list) and lane_pills:
            lane_html = (
                '<div class="lane-pills">'
                + "".join(
                    (
                        '<a class="lane-pill {active}" href="{url}">'
                        "{label} {count}</a>"
                    ).format(
                        active="active" if pill.get("active") else "",
                        url=html.escape(str(pill.get("url") or "")),
                        label=html.escape(str(pill.get("label") or "")),
                        count=html.escape(str(pill.get("count") or "")),
                    )
                    for pill in lane_pills
                )
                + "</div>"
            )
        activity_body = "".join(
            """
            <tr>
              <td>{delivered}</td><td>{e2e}</td><td>{from_label}</td><td>{to_label}</td>
              <td>{preview}</td><td>{status}</td><td>{mode}</td>
            </tr>
            """.format(
                delivered=html.escape(row.get("delivered", "")),
                e2e=html.escape(str(row.get("e2e") or "")),
                from_label=html.escape(str(row.get("from_label") or "")),
                to_label=html.escape(str(row.get("to_label") or "")),
                preview=html.escape(str(row.get("telegram_preview") or "")),
                status=html.escape(str(row.get("status") or "")),
                mode=html.escape(str(row.get("mode") or "")),
            )
            for row in (activity_rows or [])
        )
        digest_today_block = (
            "".join(
                f"<li>{html.escape(str(item.get('title') or ''))} {html.escape(str(item.get('time') or ''))}</li>"
                for item in (digest_today or [])
            )
            or '<div class="hint">Adjust filters to view today\'s highlights.</div>'
        )
        digest_week_block = (
            "".join(
                f"<li>{html.escape(str(item.get('title') or ''))} {html.escape(str(item.get('time') or ''))}</li>"
                for item in (digest_week or [])
            )
            or '<div class="hint">Expand window to see weekly digest.</div>'
        )
        engineer_block = (
            '<div data-testid="engineer-blocks"><details><summary>Engineer</summary></details></div>'
            if engineer_mode
            else ""
        )
        donate_corner = ""
        donate_bottom = ""
        if donate_surfaces_enabled:
            safe_support_url = html.escape(support_url)
            donate_corner = (
                '<a class="donate-corner" href="'
                f'{safe_support_url}" target="_blank" rel="noopener noreferrer">Donate</a>'
            )
            donate_bottom = (
                '<div class="donate-bottom-link">'
                f'<a href="{safe_support_url}" target="_blank" rel="noopener noreferrer">Donate</a>'
                "</div>"
            )
        support_card = ""
        if nav_support_enabled:
            support_preview = ""
            methods = (
                context.get("support_methods") if isinstance(context, Mapping) else []
            )
            if isinstance(methods, list) and methods:
                qr_uri = str(getattr(methods[0], "qr_image_data_uri", "") or "")
                if qr_uri:
                    support_preview = '<img alt="Support QR" src="%s">' % html.escape(
                        qr_uri
                    )
            support_card = f'<h2>?????????? LetterBot.ru</h2><a href="/support">/support</a>{support_preview}'
        footer_parts = ['<footer class="app-footer">']
        if nav_support_enabled:
            footer_parts.append('<a href="/support" class="footer-support-link">Support</a>')
        if donate_surfaces_enabled:
            footer_parts.append(
                '<a href="'
                f'{html.escape(support_url)}" class="footer-donate-link" target="_blank" rel="noopener noreferrer">Donate</a>'
            )
        footer_parts.append("</footer>")
        footer = "".join(footer_parts)
        quality_summary = (
            context.get("quality_summary") if isinstance(context, Mapping) else {}
        )
        quality_summary = (
            quality_summary if isinstance(quality_summary, Mapping) else {}
        )
        quality_block = ""
        if bool(quality_summary.get("available")):
            quality_block = (
                '<div data-testid="quality-summary">'
                f'<div>{html.escape(str(quality_summary.get("corrections") or "0"))}</div>'
                f'<div>{html.escape(str(quality_summary.get("surprise_rate") or "—"))}</div>'
                f'<div>{html.escape(str(quality_summary.get("trust_hint") or ""))}</div>'
                "</div>"
            )
        else:
            quality_block = (
                '<div data-testid="quality-summary">'
                "Not enough feedback yet."
                "</div>"
            )
        dashboard_preview = (
            context.get("dashboard_preview") if isinstance(context, Mapping) else {}
        )
        dashboard_preview = (
            dashboard_preview if isinstance(dashboard_preview, Mapping) else {}
        )
        dashboard_preview_events = (
            context.get("dashboard_preview_events") if isinstance(context, Mapping) else []
        )
        dashboard_preview_events = (
            dashboard_preview_events if isinstance(dashboard_preview_events, list) else []
        )
        preview_meta = dashboard_preview.get("meta")
        preview_meta = preview_meta if isinstance(preview_meta, Mapping) else {}
        preview_block = (
            '<div class="card live-dashboard-preview" data-testid="live-dashboard">'
            '<div class="section-title"><h2>System</h2></div>'
            '<div class="metric-row">'
            f'<span class="badge muted">Emails: <b id="preview-emails-today">{html.escape(str(dashboard_preview.get("emails_today") if dashboard_preview.get("emails_today") is not None else "unknown"))}</b></span>'
            f'<span class="badge muted">LLM: <b id="preview-llm-calls">{html.escape(str(dashboard_preview.get("llm_calls_today") if dashboard_preview.get("llm_calls_today") is not None else "unknown"))}</b></span>'
            f'<span class="badge muted">Priority: <b id="preview-priority-red">{html.escape(str(((dashboard_preview.get("priority") or {}) if isinstance(dashboard_preview.get("priority"), Mapping) else {}).get("red") if (((dashboard_preview.get("priority") or {}) if isinstance(dashboard_preview.get("priority"), Mapping) else {}).get("red") is not None) else "unknown"))}</b></span>'
            f'<span class="badge muted">Events: <b id="preview-events-count">{html.escape(str(len(dashboard_preview_events)))}</b></span>'
            "</div>"
            f'<div class="hint"><span id="preview-dashboard-status">Preview status: {html.escape(str(preview_meta.get("status") or "unknown"))}</span></div>'
            f'<div class="hint" id="preview-dashboard-updated">Payload updated: {html.escape(str(context.get("dashboard_preview_updated") or "unknown"))}</div>'
            f'<div class="hint" id="preview-dashboard-detail">{html.escape(str(context.get("dashboard_preview_detail") or "Waiting for canonical runtime data."))}</div>'
            '<ul id="preview-recent-events">'
            + (
                "".join(
                    f'<li>{html.escape(str(item.get("text") or item.get("type") or "event"))}</li>'
                    for item in dashboard_preview_events
                    if isinstance(item, Mapping)
                )
                or f'<li class="hint">{html.escape(str(context.get("dashboard_preview_events_empty") or "No recent events yet."))}</li>'
            )
            + "</ul></div>"
        )
        donate_block = ""
        homepage_donate = (
            context.get("homepage_donate") if isinstance(context, Mapping) else {}
        )
        homepage_donate = homepage_donate if isinstance(homepage_donate, Mapping) else {}
        donate_url = str(homepage_donate.get("url") or "").strip()
        if donate_url:
            donate_qr = str(homepage_donate.get("qr_image_data_uri") or "").strip()
            donate_img = ""
            if donate_qr:
                donate_img = (
                    '<a class="donate-qr-link" href="'
                    f'{html.escape(donate_url)}" target="_blank" rel="noopener noreferrer">'
                    f'<img src="{html.escape(donate_qr)}" alt="{html.escape(str(homepage_donate.get("qr_alt") or DEFAULT_HOMEPAGE_DONATE_QR_ALT))}" width="{html.escape(str(homepage_donate.get("qr_width") or DEFAULT_HOMEPAGE_DONATE_QR_SIZE))}" height="{html.escape(str(homepage_donate.get("qr_height") or DEFAULT_HOMEPAGE_DONATE_QR_SIZE))}"></a>'
                )
            else:
                donate_img = (
                    f'<div class="hint">{html.escape(str(homepage_donate.get("fallback_message") or "QR unavailable."))}</div>'
                )
            donate_block = (
                '<div class="card donate-card" data-testid="homepage-donate">'
                f'<h2>{html.escape(str(homepage_donate.get("title") or "Support LetterBot.ru"))}</h2>'
                f"{donate_img}"
                f'<p><a href="{html.escape(donate_url)}" target="_blank" rel="noopener noreferrer">{html.escape(donate_url)}</a></p>'
                "</div>"
            )
        return (
            f"<html><body>{header}{donate_corner}{preview_block}<h2>Today Digest</h2>{digest_today_block}<h2>Week Digest</h2>{digest_week_block}"
            f"<h2>Recent Activity</h2>{lane_html}{quality_block}{engineer_block}{support_card}{donate_block}<table>{activity_body}</table>{donate_bottom}{footer}</body></html>"
        )

    if template_name in {"health.html", "partials/health_overview.html"}:
        component_matrix = (
            context.get("component_matrix") if isinstance(context, Mapping) else []
        )
        incidents = context.get("incidents") if isinstance(context, Mapping) else []
        cooldown_active = (
            bool(context.get("cooldown_active")) if isinstance(context, Mapping) else False
        )
        cooldown_resume_at = (
            str(context.get("cooldown_resume_at") or "")
            if isinstance(context, Mapping)
            else ""
        )
        cooldown_resume_relative = (
            str(context.get("cooldown_resume_relative") or "")
            if isinstance(context, Mapping)
            else ""
        )
        cooldown_reason = (
            str(context.get("cooldown_reason") or "")
            if isinstance(context, Mapping)
            else ""
        )
        engineer_mode = (
            bool(context.get("engineer_mode"))
            if isinstance(context, Mapping)
            else False
        )
        health_trend = (
            context.get("health_trend") if isinstance(context, Mapping) else []
        )
        component_rows = "".join(
            """
            <tr data-testid="component-row">
              <td>{component}</td><td>{status}</td><td>{last_check}</td><td>{last_issue}</td>
            </tr>
            """.format(
                component=html.escape(str(row.get("name") or row.get("component") or "")),
                status=html.escape(str(row.get("status") or "")),
                last_check=html.escape(
                    str(row.get("last_ok_relative") or row.get("last_check") or "")
                ),
                last_issue=html.escape(str(row.get("detail") or row.get("last_issue") or "")),
            )
            for row in (component_matrix or [])
        )
        incident_rows = "".join(
            """
            <tr data-testid="incident-row">
              <td>{ts}</td><td>{component}</td><td>{symptom}</td><td>{outcome}</td>
            </tr>
            """.format(
                ts=html.escape(str(row.get("ts") or "")),
                component=html.escape(str(row.get("component") or "")),
                symptom=html.escape(str(row.get("symptom") or "")),
                outcome=html.escape(str(row.get("outcome") or "")),
            )
            for row in (incidents or [])
        )
        trend_rows = "".join(
            """
            <tr data-testid="health-trend-row" data-snapshot="{snapshot}">
              <td>{ts}</td><td>{mode}</td><td>{gates}</td><td>{metrics}</td><td>{snapshot_short}</td>
            </tr>
            """.format(
                ts=html.escape(str(row.get("ts") or "")),
                mode=html.escape(str(row.get("mode") or "")),
                gates=html.escape(str(row.get("gates") or "")),
                metrics=html.escape(str(row.get("metrics") or "")),
                snapshot=html.escape(str(row.get("snapshot") or "")),
                snapshot_short=html.escape(str(row.get("snapshot_short") or "")),
            )
            for row in (health_trend or [])
        )
        engineer_block = (
            '<div data-testid="health-engineer-block"></div>' if engineer_mode else ""
        )
        cooldown_block = ""
        if cooldown_active:
            cooldown_block = (
                '<div data-testid="health-cooldown-block">'
                f"{html.escape(cooldown_reason)} {html.escape(cooldown_resume_at)} {html.escape(cooldown_resume_relative)}"
                "</div>"
            )
        html_body = (
            f'{header}{cooldown_block}<div data-testid="health-component-matrix">Component matrix</div>'
            f"<table>{component_rows}</table><table>{incident_rows}</table>"
            f"<table>{trend_rows}</table>{engineer_block}"
        )
        if template_name == "partials/health_overview.html":
            return html_body
        return f"<html><body>{html_body}</body></html>"

    if template_name == "archive.html":
        archive_rows = (
            context.get("archive_rows") if isinstance(context, Mapping) else []
        )
        selected_detail = (
            context.get("selected_detail") if isinstance(context, Mapping) else None
        )
        rows = []
        for row in archive_rows or []:
            rows.append(
                """
                <tr data-email-id="{email_id}">
                  <td>{priority}</td><td>{sender}</td><td>{doc_kind}</td>
                  <td>{amount}</td><td>{due_date}</td><td>{action}</td><td>{confidence}</td><td>{received}</td>
                </tr>
                """.format(
                    email_id=html.escape(str(row.get("message_id") or row.get("email_id") or "")),
                    priority=html.escape(str(row.get("priority_label") or "")),
                    sender=html.escape(str(row.get("sender_display") or "")),
                    doc_kind=html.escape(str(row.get("doc_kind_label") or "")),
                    amount=html.escape(str(row.get("amount_display") or "")),
                    due_date=html.escape(str(row.get("due_date") or "")),
                    action=html.escape(str(row.get("action_label") or "")),
                    confidence=html.escape(str(row.get("confidence_text") or "")),
                    received=html.escape(str(row.get("received_relative") or "")),
                )
            )
        header_row = (
            "<tr><th>Priority</th><th>Sender</th><th>Doc kind</th>"
            "<th>Amount</th><th>Due date</th><th>Action</th><th>Confidence</th><th>Received</th></tr>"
        )
        detail_block = ""
        if isinstance(selected_detail, Mapping):
            detail_block = (
                '<div data-testid="archive-detail">'
                f"{html.escape(str(selected_detail.get('interpretation_summary') or ''))}"
                f"{html.escape(str(selected_detail.get('why_classified') or ''))}"
                "</div>"
            )
        return f"<html><body>{header}<table>{header_row}{''.join(rows)}</table>{detail_block}</body></html>"

    if template_name == "commitments.html":
        commitments_rows = (
            context.get("commitments_rows") if isinstance(context, Mapping) else []
        )
        rows = []
        for row in commitments_rows or []:
            rows.append(
                """
                <tr data-commitment-id="{commitment_id}">
                  <td>{last_activity}</td><td>{counterparty}</td><td>{account}</td>
                  <td>{kind}</td><td>{due}</td><td>{evidence}</td><td>{forensics}</td>
                </tr>
                """.format(
                    commitment_id=html.escape(str(row.get("commitment_id") or "")),
                    last_activity=html.escape(str(row.get("last_activity") or "")),
                    counterparty=html.escape(str(row.get("counterparty_label") or "")),
                    account=html.escape(str(row.get("account_label") or "")),
                    kind=html.escape(str(row.get("kind") or "")),
                    due=html.escape(str(row.get("due_signal") or "")),
                    evidence=html.escape(str(row.get("evidence_count") or "")),
                    forensics=html.escape(str(row.get("forensics_url") or "")),
                )
            )
        header_row = (
            "<tr><th>Last activity (UTC)</th><th>Counterparty</th><th>Account</th>"
            "<th>Kind / Status</th><th>Age / Due</th><th>Evidence</th><th>Forensics</th></tr>"
        )
        return f"<html><body>{header}<table>{header_row}{''.join(rows)}</table></body></html>"

    if template_name == "email_detail.html":
        timeline_rows = (
            context.get("timeline_rows") if isinstance(context, Mapping) else []
        )
        evidence_rows = (
            context.get("evidence_rows") if isinstance(context, Mapping) else []
        )
        engineer_mode = (
            bool(context.get("engineer_mode"))
            if isinstance(context, Mapping)
            else False
        )
        rows = []
        for row in timeline_rows or []:
            extra_cols = ""
            if engineer_mode:
                extra_cols = f"<td>{html.escape(str(row.get('error_code') or ''))}</td>"
            rows.append(
                """
                <tr data-stage="{stage}" data-span-id="{span_id}">
                  <td>{ts}</td><td>{stage}</td><td>{duration}</td><td>{outcome}</td>{extra_cols}
                </tr>
                """.format(
                    stage=html.escape(str(row.get("stage") or "")),
                    span_id=html.escape(str(row.get("span_id") or "")),
                    ts=html.escape(str(row.get("ts") or "")),
                    duration=html.escape(str(row.get("duration_ms") or "")),
                    outcome=html.escape(str(row.get("outcome") or "")),
                    extra_cols=extra_cols,
                )
            )
        evidence = []
        for row in evidence_rows or []:
            evidence.append(
                """
                <tr data-evidence-id="{evidence_id}">
                  <td>{ts}</td><td>{kind}</td><td>{event_type}</td><td>{stage}</td><td>{duration}</td>
                </tr>
                """.format(
                    evidence_id=html.escape(str(row.get("id") or "")),
                    ts=html.escape(str(row.get("ts") or "")),
                    kind=html.escape(str(row.get("kind") or "")),
                    event_type=html.escape(str(row.get("event_type") or "")),
                    stage=html.escape(str(row.get("stage") or "")),
                    duration=html.escape(str(row.get("duration") or "")),
                )
            )
        return f"<html><body>{header}<table>{''.join(evidence)}</table><table>{''.join(rows)}</table></body></html>"

    if template_name == "support.html":
        methods = context.get("support_methods") if isinstance(context, Mapping) else []
        rows: list[str] = []
        for method in methods or []:
            label = html.escape(str(getattr(method, "label", "") or ""))
            phone = html.escape(str(getattr(method, "phone", "") or ""))
            number = html.escape(str(getattr(method, "number", "") or ""))
            url = html.escape(str(getattr(method, "url", "") or ""))
            details = html.escape(str(getattr(method, "details", "") or ""))
            rows.append(
                f'<div class="support-method"><h3>{label}</h3><p>{details}</p><p>{phone}</p><p>{number}</p><p>{url}</p><button>Copy</button></div>'
            )
        return f"<html><body>{header}{''.join(rows)}</body></html>"

    if template_name == "events.html":
        groups = context.get("groups") if isinstance(context, Mapping) else []
        blocks = []
        for group in groups or []:
            if not isinstance(group, Mapping):
                continue
            group_kind = group.get("group_kind")
            headline = (
                group.get("headline")
                if isinstance(group.get("headline"), Mapping)
                else {}
            )
            if group_kind == "email":
                label = f"Email {group.get('group_id')}"
            else:
                label = str(headline.get("label") or group.get("group_id") or "")
            blocks.append(f'<div class="event-group">{html.escape(label)}</div>')
        body = (
            "".join(blocks)
            if blocks
            else '<div class="hint">Adjust window_days or account scope.</div>'
        )
        return f"<html><body>{header}{body}</body></html>"

    if template_name == "attention.html":
        summary = context.get("summary") if isinstance(context, Mapping) else {}
        entities = summary.get("entities") if isinstance(summary, Mapping) else []
        rows = "".join(
            """
            <tr>
              <td>{label}</td><td>{count}</td><td>{minutes}</td><td>{cost}</td><td>{signals}</td>
            </tr>
            """.format(
                label=html.escape(str(row.get("entity_label") or "")),
                count=html.escape(str(row.get("message_count") or 0)),
                minutes=html.escape(str(row.get("estimated_read_minutes") or 0.0)),
                cost=html.escape(str(row.get("estimated_cost") or "")),
                signals=html.escape(str(row.get("signals") or "")),
            )
            for row in (entities or [])
            if isinstance(row, Mapping)
        )
        table = (
            '<table class="table compact fixed attention-table">'
            f"<tbody>{rows}</tbody></table>"
        )
        return f"<html><body>{header}{table}</body></html>"

    return render_template(str(template_path), **context)


def _static_url() -> str:
    return (
        url_for("static", filename="style.css")
        if not USING_FLASK_STUB
        else "/static/style.css"
    )


def _build_select_options(values: list[str], selected: str | None) -> str:
    options = []
    for value in values:
        escaped = html.escape(value)
        is_selected = " selected" if value == selected else ""
        options.append(f'<option value="{escaped}"{is_selected}>{escaped}</option>')
    return "".join(options)


def _build_window_options(selected: int | None) -> str:
    options = []
    for value in [7, 30, 90]:
        is_selected = " selected" if value == selected else ""
        options.append(
            f'<option value="{value}"{is_selected}>Last {value} days</option>'
        )
    return "".join(options)


def _parse_event_filter(raw: Optional[str]) -> tuple[str, Optional[str]]:
    if raw is None or raw == "":
        return "all", None
    cleaned = str(raw).strip().lower()
    if cleaned in EVENT_FILTERS:
        return cleaned, None
    return "all", f"type must be one of {', '.join(sorted(EVENT_FILTERS))}"


def _parse_lane(raw: Optional[str]) -> str:
    cleaned = str(raw or "all").strip().lower()
    if cleaned in LANE_KEYS:
        return cleaned
    return "all"


def _build_lane_pills(
    *,
    selected_lane: str,
    counts: Mapping[str, int],
    base_params: Mapping[str, str],
    endpoint: str,
) -> list[dict[str, object]]:
    pills: list[dict[str, object]] = []
    for lane_key in LANE_KEYS:
        params = dict(base_params)
        params["lane"] = lane_key
        pills.append(
            {
                "key": lane_key,
                "label": LANE_LABELS.get(lane_key, lane_key),
                "count": int(counts.get(lane_key, 0) or 0),
                "url": url_for(endpoint, **params),
                "active": lane_key == selected_lane,
            }
        )
    return pills


def _parse_page(raw: Optional[str], *, default: int = 1) -> int:
    try:
        value = int(raw or default)
    except (TypeError, ValueError):
        return default
    return max(1, value)


def _build_archive_window_options(selected: int | None) -> str:
    options = []
    for value in [1, 7, 30, 90]:
        is_selected = " selected" if value == selected else ""
        options.append(f'<option value="{value}"{is_selected}>{value} days</option>')
    return "".join(options)


def _format_number(value: object) -> str:
    try:
        number = float(value)
    except (TypeError, ValueError):
        return "–"
    if number.is_integer():
        return str(int(number))
    return f"{number:.2f}"


def _format_duration_ms(value: object) -> str:
    numeric = _safe_float(value)
    if numeric is None:
        return "–"
    return f"{_format_number(numeric)} ms"


def _safe_float(value: object) -> float | None:
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def _format_percent(value: object) -> str:
    numeric = _safe_float(value)
    if numeric is None:
        return "–"
    return _format_number(numeric * 100)


def _format_bytes(value: object) -> str:
    try:
        size = float(value)
    except (TypeError, ValueError):
        return "–"
    if size < 0:
        return "–"
    for unit in ["B", "KB", "MB", "GB"]:
        if size < 1024.0:
            return f"{size:.1f}{unit}" if unit != "B" else f"{int(size)}{unit}"
        size /= 1024.0
    return f"{size:.1f}TB"


def _format_ts_utc(value: object) -> str:
    try:
        ts = float(value)
    except (TypeError, ValueError):
        return "–"
    try:
        dt = datetime.fromtimestamp(ts, tz=timezone.utc)
    except (OverflowError, OSError, ValueError):
        return "–"
    return dt.strftime("%Y-%m-%d %H:%M:%S UTC")


def _parse_datetime_value(value: object) -> datetime | None:
    if value in (None, ""):
        return None
    try:
        numeric = float(value)
    except (TypeError, ValueError):
        text = str(value).strip()
        if not text:
            return None
        normalized = text.replace("Z", "+00:00")
        try:
            parsed = datetime.fromisoformat(normalized)
        except ValueError:
            return None
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=timezone.utc)
        return parsed.astimezone(timezone.utc)
    try:
        return datetime.fromtimestamp(numeric, tz=timezone.utc)
    except (OverflowError, OSError, ValueError):
        return None


def _format_relative_time(value: object, *, now: datetime | None = None) -> str:
    dt = _parse_datetime_value(value)
    if dt is None:
        return "never"
    anchor = now or datetime.now(timezone.utc)
    delta_seconds = int((anchor - dt).total_seconds())
    if delta_seconds < 0:
        delta_seconds = abs(delta_seconds)
        if delta_seconds < 60:
            return f"in {delta_seconds}s"
        if delta_seconds < 3600:
            return f"in {max(1, delta_seconds // 60)}m"
        if delta_seconds < 86_400:
            return f"in {max(1, delta_seconds // 3600)}h"
        return f"in {max(1, delta_seconds // 86_400)}d"
    if delta_seconds < 60:
        return f"{delta_seconds}s ago"
    if delta_seconds < 3600:
        return f"{max(1, delta_seconds // 60)}m ago"
    if delta_seconds < 86_400:
        return f"{max(1, delta_seconds // 3600)}h ago"
    return f"{max(1, delta_seconds // 86_400)}d ago"


def _format_remaining_time(value: object, *, now: datetime | None = None) -> str:
    dt = _parse_datetime_value(value)
    if dt is None:
        return "unknown"
    anchor = now or datetime.now(timezone.utc)
    remaining = max(dt - anchor, timedelta())
    total_minutes = int(remaining.total_seconds() // 60)
    hours, minutes = divmod(total_minutes, 60)
    parts: list[str] = []
    if hours:
        parts.append(f"{hours}h")
    if minutes:
        parts.append(f"{minutes}m")
    if not parts:
        parts.append("0m")
    return " ".join(parts)


def _format_decimal_amount(value: object) -> str:
    numeric = _safe_float(value)
    if numeric is None:
        return ""
    sign = "-" if numeric < 0 else ""
    abs_value = abs(numeric)
    if abs_value.is_integer():
        return f"{sign}{int(abs_value):,}".replace(",", " ")
    return f"{sign}{abs_value:,.2f}".replace(",", " ")


def _archive_priority_bucket(value: object) -> str:
    normalized = str(value or "").strip().lower()
    if normalized in {"🔴", "red", "high"}:
        return "high"
    if normalized in {"🟡", "yellow", "medium"}:
        return "medium"
    if normalized in {"🔵", "blue", "low"}:
        return "low"
    if normalized in {"suppressed", "muted", "gray", "grey", "deferred"}:
        return "suppressed"
    return "low" if normalized else ""


def _archive_priority_label(bucket: str) -> str:
    return {
        "high": "High priority",
        "medium": "Medium priority",
        "low": "Low priority",
        "suppressed": "Suppressed",
    }.get(bucket, "Unknown priority")


def _archive_priority_class(bucket: str) -> str:
    return {
        "high": "danger",
        "medium": "warn",
        "low": "success",
        "suppressed": "muted",
    }.get(bucket, "muted")


def _archive_doc_kind(value: object) -> str:
    normalized = str(value or "").strip().lower()
    if normalized in {"invoice", "payroll", "reconciliation", "contract", "generic"}:
        return normalized
    return "other"


def _archive_confidence_band(value: object) -> str:
    confidence = _safe_float(value) or 0.0
    if confidence >= 0.8:
        return "high"
    if confidence >= 0.5:
        return "medium"
    return "low"


def _archive_action_label(action: object, *, doc_kind: str) -> str:
    normalized = str(action or "").strip().lower()
    if doc_kind == "invoice" or any(token in normalized for token in ("pay", "оплат", "к оплат")):
        return "Pay"
    if doc_kind in {"contract", "reconciliation"} or any(
        token in normalized
        for token in ("review", "check", "провер", "договор", "сверк", "sign")
    ):
        return "Review"
    if normalized:
        return "Note"
    return "—"


def _archive_doc_kind_label(doc_kind: str) -> str:
    return {
        "invoice": "invoice",
        "payroll": "payroll",
        "reconciliation": "reconciliation",
        "contract": "contract",
        "generic": "generic",
        "other": "other",
    }.get(doc_kind, "other")


def _archive_interpretation_summary(item: Mapping[str, object]) -> str:
    doc_kind = _archive_doc_kind_label(str(item.get("doc_kind") or "other"))
    issuer = str(item.get("issuer_display") or "").strip()
    amount = str(item.get("amount_display") or "").strip()
    due_date = str(item.get("due_date") or "").strip()
    action = str(item.get("action_label") or "").strip()
    parts = [doc_kind.capitalize()]
    if issuer:
        parts.append(f"from {issuer}")
    if amount:
        parts.append(f"for {amount}")
    if due_date:
        parts.append(f"due {due_date}")
    summary = " ".join(parts).strip()
    if not summary:
        summary = "Interpretation available"
    if action and action != "—":
        return f"{summary}. Action: {action}."
    return f"{summary}."


def _archive_why_classified(item: Mapping[str, object]) -> str:
    facts: list[str] = []
    doc_kind = _archive_doc_kind_label(str(item.get("doc_kind") or "other"))
    facts.append(doc_kind)
    issuer = str(item.get("issuer_display") or "").strip()
    if issuer:
        facts.append(f"issuer {issuer}")
    amount = str(item.get("amount_display") or "").strip()
    if amount:
        facts.append(f"amount {amount}")
    due_date = str(item.get("due_date") or "").strip()
    if due_date:
        facts.append(f"due {due_date}")
    reference = str(item.get("reference") or "").strip()
    if reference:
        facts.append(f"reference {reference}")
    action = str(item.get("action_label") or "").strip()
    if action and action != "—":
        facts.append(f"action {action}")
    return "Classified because detected: " + ", ".join(facts[:6]) + "."


def _humanize_health_detail(
    component: str,
    *,
    subtype: str = "",
    detail: str = "",
    status: str = "",
) -> str:
    # DEPRECATED: use _humanize_health_detail_localized; kept for safety.
    lowered = f"{subtype} {detail}".lower()
    if component == "IMAP":
        if status == "unavailable":
            return "История IMAP health недоступна — проверьте events_v1 и доступ к базе"
        if status == "unknown":
            return "Нет подтверждённого успешного IMAP цикла в выбранном окне"
        if "auth" in lowered or "login" in lowered or "password" in lowered:
            return "Ошибка авторизации — проверьте пароль IMAP в настройках"
        if subtype == "cooldown" or "cooldown" in lowered:
            return "Активен cooldown — повторная попытка будет позже"
        if "timeout" in lowered or "timed out" in lowered or "connect" in lowered:
            return "Сервер IMAP недоступен — последний контакт завершился ошибкой"
        if subtype == "dead_letter":
            return "Есть письма в dead-letter — проверьте сбойные сообщения"
        if subtype == "processing_failure":
            return "Ошибка обработки письма — проверьте последние сбои"
        if status == "down":
            return "Нет свежего успешного контакта с IMAP"
    if component == "Telegram":
        if status == "unavailable":
            return "Статус Telegram недоступен — health snapshot отсутствует"
        if status == "unknown":
            return "Нет подтверждённого Telegram health snapshot в выбранном окне"
        if "token" in lowered or "auth" in lowered:
            return "Ошибка Telegram — проверьте токен и доступность API"
        if status != "ok":
            return "Доставка в Telegram деградировала — проверьте последние ошибки"
    if component == "LLM":
        if status == "unavailable":
            return "Статус LLM недоступен — snapshot и метрики не прочитаны"
        if status == "unknown":
            return "Нет свежего LLM snapshot в выбранном окне"
        if status != "ok":
            return "Активен fallback режим — LLM недоступен, работает только template"
    if component == "DB":
        if status == "unavailable":
            return "Статус БД недоступен — проверьте файл SQLite и права доступа"
        if status == "unknown":
            return "Нет подтверждённого DB snapshot в выбранном окне"
        if status != "ok":
            return "База данных недоступна или перегружена — проверьте файл и блокировки"
    if component == "Scheduler / Digests":
        if status == "unavailable":
            return "Статус планировщика недоступен — runtime snapshot отсутствует"
        if status == "unknown":
            return "Нет свежего подтверждения цикла планировщика"
        if status != "ok":
            return "Планировщик дайджестов давно не подтверждал успешный цикл"
    sanitized = " ".join(str(detail or "").split())
    if "traceback" in sanitized.lower():
        return "Подробности скрыты — откройте Details для диагностики"
    return sanitized


def _humanize_health_detail_localized(
    component: str,
    *,
    subtype: str = "",
    detail: str = "",
    status: str = "",
    locale: str = DEFAULT_LOCALE,
) -> str:
    use_en = str(locale or DEFAULT_LOCALE).strip().casefold().startswith("en")

    def _t(*, en: str, ru: str) -> str:
        return en if use_en else ru

    lowered = f"{subtype} {detail}".lower()
    if component == "IMAP":
        if status == "unavailable":
            return _t(
                en="IMAP health history unavailable — check events_v1 and database access",
                ru="История IMAP health недоступна — проверьте events_v1 и доступ к базе",
            )
        if status == "unknown":
            return _t(
                en="No confirmed successful IMAP cycle in the selected window",
                ru="Нет подтверждённого успешного IMAP цикла в выбранном окне",
            )
        if "auth" in lowered or "login" in lowered or "password" in lowered:
            return _t(
                en="Authentication error — check the IMAP password in settings",
                ru="Ошибка авторизации — проверьте пароль IMAP в настройках",
            )
        if subtype == "cooldown" or "cooldown" in lowered:
            return _t(
                en="Cooldown active — the next attempt will happen later",
                ru="Активен cooldown — повторная попытка будет позже",
            )
        if "timeout" in lowered or "timed out" in lowered or "connect" in lowered:
            return _t(
                en="IMAP server unavailable — the last contact ended with an error",
                ru="Сервер IMAP недоступен — последний контакт завершился ошибкой",
            )
        if subtype == "dead_letter":
            return _t(
                en="There are emails in dead-letter — review failed messages",
                ru="Есть письма в dead-letter — проверьте сбойные сообщения",
            )
        if subtype == "processing_failure":
            return _t(
                en="Email processing error — review recent failures",
                ru="Ошибка обработки письма — проверьте последние сбои",
            )
        if status == "down":
            return _t(
                en="No recent successful IMAP contact",
                ru="Нет свежего успешного контакта с IMAP",
            )
    if component == "Telegram":
        if status == "unavailable":
            return _t(
                en="Telegram status unavailable — health snapshot missing",
                ru="Статус Telegram недоступен — health snapshot отсутствует",
            )
        if status == "unknown":
            return _t(
                en="No confirmed Telegram health snapshot in the selected window",
                ru="Нет подтверждённого Telegram health snapshot в выбранном окне",
            )
        if "token" in lowered or "auth" in lowered:
            return _t(
                en="Telegram error — check the bot token and API availability",
                ru="Ошибка Telegram — проверьте токен и доступность API",
            )
        if status != "ok":
            return _t(
                en="Telegram delivery degraded — check recent errors",
                ru="Доставка в Telegram деградировала — проверьте последние ошибки",
            )
    if component == "LLM":
        if status == "unavailable":
            return _t(
                en="LLM status unavailable — snapshot and metrics could not be read",
                ru="Статус LLM недоступен — snapshot и метрики не прочитаны",
            )
        if status == "unknown":
            return _t(
                en="No recent LLM snapshot in the selected window",
                ru="Нет свежего LLM snapshot в выбранном окне",
            )
        if status != "ok":
            return _t(
                en="Fallback mode active — LLM unavailable, template path only",
                ru="Активен fallback режим — LLM недоступен, работает только template",
            )
    if component == "DB":
        if status == "unavailable":
            return _t(
                en="DB status unavailable — check the SQLite file and access rights",
                ru="Статус БД недоступен — проверьте файл SQLite и права доступа",
            )
        if status == "unknown":
            return _t(
                en="No confirmed DB snapshot in the selected window",
                ru="Нет подтверждённого DB snapshot в выбранном окне",
            )
        if status != "ok":
            return _t(
                en="Database unavailable or overloaded — check the file and locks",
                ru="База данных недоступна или перегружена — проверьте файл и блокировки",
            )
    if component == "Scheduler / Digests":
        if status == "unavailable":
            return _t(
                en="Scheduler status unavailable — runtime snapshot missing",
                ru="Статус планировщика недоступен — runtime snapshot отсутствует",
            )
        if status == "unknown":
            return _t(
                en="No recent scheduler-cycle confirmation",
                ru="Нет свежего подтверждения цикла планировщика",
            )
        if status != "ok":
            return _t(
                en="Digest scheduler has not confirmed a successful cycle recently",
                ru="Планировщик дайджестов давно не подтверждал успешный цикл",
            )
    sanitized = " ".join(str(detail or "").split())
    if "traceback" in sanitized.lower():
        return _t(
            en="Details hidden — open Details for diagnostics",
            ru="Подробности скрыты — откройте Details для диагностики",
        )
    return sanitized


def _format_due_signal(*, created_ts: float | None, deadline_iso: str | None) -> str:
    now = datetime.now(timezone.utc)
    if deadline_iso:
        try:
            deadline = datetime.fromisoformat(deadline_iso).replace(tzinfo=timezone.utc)
        except ValueError:
            deadline = None
        if deadline:
            delta = deadline - now
            days = int(delta.total_seconds() // 86400)
            if days < 0:
                return f"Overdue {-days}d"
            if days == 0:
                return "Due today"
            return f"Due in {days}d"
    if created_ts is None:
        return "–"
    try:
        created = datetime.fromtimestamp(float(created_ts), tz=timezone.utc)
    except (OverflowError, OSError, ValueError, TypeError):
        return "–"
    delta = now - created
    days = max(0, int(delta.total_seconds() // 86400))
    return f"Age {days}d"


def _summarize_mapping(
    data: Mapping[str, object] | None, *, limit: int = 4, escape_html: bool = True
) -> str:
    """Short "key: value; ..." summary.

    escape_html=True is for HTML built by hand; values handed to a Jinja
    template must stay plain text, the template escapes them.
    """
    if not data:
        return "–"
    escape = html.escape if escape_html else str
    items: list[str] = []
    for key in sorted(data.keys()):
        if len(items) >= max(1, limit):
            break
        value = data.get(key)
        value_str = escape(str(value)) if value is not None else "–"
        items.append(f"{escape(str(key))}: {value_str}")
    return "; ".join(items) if items else "–"


def _short_id(value: object, length: int = 8) -> str:
    if not value:
        return ""
    text = str(value)
    return text[:length]


def _events_table(items: list[dict[str, object]]) -> str:
    if not items:
        return ""
    rows = []

    def _detail_badges(details: Mapping[str, object] | None) -> str:
        if not details:
            return ""
        badges: list[str] = []
        for key in sorted(details.keys()):
            if len(badges) >= 3:
                break
            value = details.get(key)
            badges.append(
                f'<span class="badge">{html.escape(str(key))}: {html.escape(str(value))}</span>'
            )
        return " ".join(badges)

    for item in items:
        details_badges = _detail_badges(
            item.get("details") if isinstance(item, Mapping) else {}
        )
        rows.append(
            """
            <tr>
              <td>{}</td>
              <td><span class="badge">{}</span></td>
              <td>{}</td>
              <td>{}</td>
              <td>{}</td>
              <td>{}</td>
            </tr>
            """.format(
                html.escape(_format_ts_utc(item.get("ts_utc"))),
                html.escape(str(item.get("event_type") or "")),
                html.escape(_short_id(item.get("email_id"), 12)),
                html.escape(_short_id(item.get("entity_id"), 12)),
                html.escape(str(item.get("summary") or "")),
                details_badges,
            )
        )
    return (
        '<table class="data-table">'
        "<thead><tr><th>Timestamp (UTC)</th><th>Type</th><th>Email ID</th><th>Entity ID</th><th>Summary</th><th>Details</th></tr></thead>"
        + f"<tbody>{''.join(rows)}</tbody></table>"
    )


def _build_activity_table_rows(
    activity_rows: list[dict[str, object]],
) -> list[dict[str, object]]:
    if not activity_rows:
        return []
    table_rows: list[dict[str, object]] = []
    for row in activity_rows:
        delivered_ts = row.get("delivered_ts_utc") or row.get("received_ts_utc")
        e2e_value = row.get("e2e_seconds")
        status_text = str(row.get("status") or "")
        status_class = "muted"
        if status_text.lower() == "delivered":
            status_class = "success"
        elif status_text.lower() == "failed":
            status_class = "danger"
        table_rows.append(
            {
                "delivered": _format_ts_utc(delivered_ts) if delivered_ts else "",
                "e2e": _format_number(e2e_value) if e2e_value is not None else "",
                "from_label": _sanitize_sender_label(row.get("from_label")),
                "to_label": _sanitize_account_label(row.get("to_label")),
                "telegram_preview": _sanitize_email_preview(
                    row.get("telegram_preview")
                ),
                "status": status_text or "",
                "status_class": status_class,
                "mode": row.get("delivery_mode") or "",
            }
        )
    return table_rows


def _summarize_digest_rows(rows: list[dict[str, object]]) -> list[dict[str, object]]:
    if not rows:
        return []
    digest_items: list[dict[str, object]] = []
    for row in rows:
        delivered_ts = row.get("delivered_ts_utc") or row.get("received_ts_utc")
        digest_items.append(
            {
                "title": _sanitize_email_preview(row.get("telegram_preview")),
                "from_label": _sanitize_sender_label(row.get("from_label")),
                "status": row.get("status") or "",
                "time": _format_ts_utc(delivered_ts) if delivered_ts else "",
            }
        )
    return digest_items


def _mask_email_address(value: object) -> str:
    if not value:
        return ""
    text = str(value).strip()
    if "@" not in text:
        return ""
    local, _, domain = text.partition("@")
    if not domain:
        return ""
    first = local[0] if local else ""
    return f"{first}…@{domain}"


def _mask_account_emails(values: Iterable[str]) -> list[str]:
    return [_mask_email_address(value) for value in values if value]


def _sanitize_email_label(value: object, *, fallback: str) -> str:
    if value is None:
        return ""
    text = str(value).strip()
    if not text:
        return ""
    if "…@" in text:
        return text
    match = WEB_EMAIL_PATTERN.search(text)
    if not match:
        return fallback
    return _mask_email_address(match.group(0))


def _sanitize_sender_label(value: object) -> str:
    return _sanitize_email_label(value, fallback="Sender hidden") if value else ""


def _mask_emails_in_text(value: object) -> str:
    """Keep a label readable but mask any e-mail address inside it."""
    text = str(value or "").strip()
    return WEB_EMAIL_PATTERN.sub(lambda match: _mask_email_address(match.group(0)), text)


def _hashed_email_key(key: str) -> str:
    """Stable web id for an analytics key that embeds a sender (address or name)."""
    digest = hashlib.sha256(key.encode("utf-8")).hexdigest()[:16]
    return f"email-sha256:{digest}"


def _is_sender_keyed_issuer(issuer_key: object) -> bool:
    """True when issuer_profile keyed the issuer by the raw sender string.

    It does ("email:<sender>") for generic mail domains and for a sender
    without an address.
    """
    return str(issuer_key or "").strip().lower().startswith("email:")


def _display_safe_issuer_label(issuer_key: object, issuer_label: object) -> str:
    """Issuer label for the web that never shows the raw sender.

    A sender-keyed issuer is labelled by the raw sender string itself, whatever
    its shape (IDN, dotless host, display name only), so that label fails
    closed: only its masked address token is shown, or a neutral placeholder
    when there is none. Other labels (domain, tax id, company name) keep their
    text with any embedded address masked.
    """
    if not _is_sender_keyed_issuer(issuer_key):
        return _mask_emails_in_text(issuer_label)
    label = str(issuer_label or "").strip()
    if not label:
        return ""
    match = WEB_EMAIL_PATTERN.search(label)
    return _mask_email_address(match.group(0)) if match else "Sender hidden"


def _display_safe_issuer(item: Mapping[str, object]) -> dict[str, object]:
    """Web copy of a top-issuer profile without the raw sender address.

    For generic mail domains (or a sender without an address) issuer_profile
    keys and labels the issuer by the raw sender; analytics keeps it for the
    Telegram digest, the web hashes the key and masks the label.
    """
    safe = dict(item)
    issuer_key = str(item.get("issuer_key") or "")
    safe["issuer_label"] = _display_safe_issuer_label(
        issuer_key, item.get("issuer_label")
    )
    if _is_sender_keyed_issuer(issuer_key) or "@" in issuer_key:
        safe["issuer_key"] = _hashed_email_key(issuer_key)
    return safe


def _display_safe_attention_entity(item: Mapping[str, object]) -> dict[str, object]:
    """Web copy of an attention-economics row without the raw sender address.

    Analytics keys attention rows by the lower-cased from_email string (the
    Telegram digest needs it). That string is the sender whatever its shape
    (IDN, dotless host, display name only), so every id is hashed, not only
    the ones an address pattern recognises; the web keeps a stable hashed id
    and a masked label only.
    """
    safe = dict(item)
    entity_id = str(item.get("entity_id") or "")
    if entity_id:
        safe["entity_id"] = _hashed_email_key(entity_id)
    safe["entity_label"] = _mask_emails_in_text(item.get("entity_label"))
    return safe


def _sanitize_account_label(value: object) -> str:
    return _sanitize_email_label(value, fallback="Account hidden") if value else ""


def _sanitize_email_preview(value: object) -> str:
    if not value:
        return ""
    return WEB_EMAIL_REDACTED_PREVIEW


def _sanitize_archive_row(row: Mapping[str, object]) -> dict[str, object]:
    return {
        **row,
        "from_label": _sanitize_sender_label(row.get("from_label")),
        "account_label": _sanitize_account_label(row.get("account_label")),
        "preview": _sanitize_email_preview(row.get("preview")),
    }


def _sanitize_event_headline(
    headline: Mapping[str, object] | None,
) -> dict[str, object]:
    if not headline:
        return {}
    sanitized = dict(headline)
    sanitized["from_masked"] = _sanitize_sender_label(headline.get("from_masked"))
    sanitized["to_masked"] = _sanitize_account_label(headline.get("to_masked"))
    sanitized["preview_masked"] = _sanitize_email_preview(
        headline.get("preview_masked")
    )
    return sanitized


def _health_current_block(current: dict[str, object] | None) -> str:
    if not current:
        return ""
    system_mode = html.escape(str(current.get("system_mode") or ""))
    gates_state = current.get("gates_state") if isinstance(current, dict) else {}
    metrics_brief = current.get("metrics_brief") if isinstance(current, dict) else {}
    rows = []
    gates_summary = _summarize_mapping(gates_state)
    metrics_summary = _summarize_mapping(metrics_brief)
    rows.append("""
        <div class="metric"><div class="label">System mode</div><div class="value"><span class="badge">{}</span></div></div>
        """.format(system_mode or "–"))
    rows.append("""
        <div class="metric"><div class="label">Last check (UTC)</div><div class="value">{}</div></div>
        """.format(_format_ts_utc(current.get("ts_end_utc"))))
    rows.append("""
        <div class="metric"><div class="label">Gates</div><div class="value">{}</div></div>
        """.format(gates_summary))
    rows.append("""
        <div class="metric"><div class="label">Metrics</div><div class="value">{}</div></div>
        """.format(metrics_summary))
    return f"<div class=\"metrics-grid\">{''.join(rows)}</div>"


def _health_timeline_block(timeline: list[dict[str, object]]) -> str:
    if not timeline:
        return ""
    rows = []
    for item in timeline:
        rows.append(
            """
            <tr>
              <td>{}</td>
              <td><span class="badge">{}</span></td>
              <td>{}</td>
              <td>{}</td>
              <td>{}</td>
            </tr>
            """.format(
                html.escape(_format_ts_utc(item.get("ts_end_utc"))),
                html.escape(str(item.get("system_mode") or "")),
                _summarize_mapping(item.get("gates_state"), limit=3),
                _summarize_mapping(item.get("metrics_brief"), limit=3),
                html.escape(_short_id(item.get("snapshot_id"), 10)),
            )
        )
    return (
        '<table class="data-table">'
        "<thead><tr><th>Timestamp (UTC)</th><th>Mode</th><th>Gates</th><th>Metrics</th><th>Snapshot</th></tr></thead>"
        + f"<tbody>{''.join(rows)}</tbody></table>"
    )


def _load_web_ui_settings(config_path: Path | None) -> WebUISettings:
    def _defaults() -> WebUISettings:
        return WebUISettings(
            enabled=True,
            bind="127.0.0.1",
            port=8787,
            password="",
            api_token="",
            allow_lan=False,
            allow_cidrs=[],
            prod_server=False,
            require_strong_password_on_lan=True,
            allow_local_smoke_bypass=False,
        )

    if config_path is None or not config_path.exists():
        logger.warning("config.yaml missing for web UI; using deterministic defaults")
        return _defaults()
    try:
        raw = load_yaml_config(config_path)
    except (FileNotFoundError, YamlConfigError) as exc:
        logger.warning(
            "config.yaml load failed for web UI; using defaults: %s", str(exc)
        )
        return _defaults()
    ok, error = validate_yaml_config(raw)
    if not ok:
        logger.warning(
            "config.yaml validation failed for web UI; using defaults: %s",
            error or "Invalid config.yaml",
        )
        return _defaults()
    web_ui = raw.get("web_ui")
    if not isinstance(web_ui, dict):
        logger.warning("config.yaml missing web_ui section; using defaults")
        return _defaults()
    enabled = bool(web_ui.get("enabled", False))
    bind = str(web_ui.get("bind", "127.0.0.1")).strip()
    port = int(web_ui.get("port", 8080))
    password = str(web_ui.get("password", "")).strip()
    api_token = str(web_ui.get("api_token", "") or "").strip()
    allow_lan = bool(web_ui.get("allow_lan", False))
    allow_cidrs = web_ui.get("allow_cidrs") or []
    prod_server = bool(web_ui.get("prod_server", False))
    require_strong_password_on_lan = bool(
        web_ui.get("require_strong_password_on_lan", True)
    )
    allow_local_smoke_bypass = bool(web_ui.get("allow_local_smoke_bypass", False))
    if not isinstance(allow_cidrs, list):
        allow_cidrs = []
    return WebUISettings(
        enabled=enabled,
        bind=bind,
        port=port,
        password=password,
        api_token=api_token,
        allow_lan=allow_lan,
        allow_cidrs=[str(item) for item in allow_cidrs],
        prod_server=prod_server,
        require_strong_password_on_lan=require_strong_password_on_lan,
        allow_local_smoke_bypass=allow_local_smoke_bypass,
    )


def _load_local_smoke_bypass_from_ini(config_dir: Path) -> bool:
    parser = configparser.ConfigParser()
    for candidate in (config_dir / "settings.ini", config_dir / "config.ini"):
        if not candidate.exists():
            continue
        try:
            parser.read(candidate, encoding="utf-8-sig")
        except (OSError, configparser.Error) as exc:
            logger.warning(
                "web_ui_smoke_bypass_read_failed path=%s error=%s", candidate, exc
            )
            continue
        if parser.has_section("web_ui"):
            return parser.getboolean(
                "web_ui", "allow_local_smoke_bypass", fallback=False
            )
    return False


def _is_safe_relative_path(candidate: str) -> bool:
    """True only for a same-site path: one leading slash, no scheme/host.

    Browsers treat ``\\`` like ``/`` and drop tabs/newlines, so ``/\\evil``
    or ``/<TAB>/evil`` would become a protocol-relative off-site URL.
    """
    if not candidate.startswith("/") or candidate.startswith("//"):
        return False
    if "\\" in candidate or any(ord(ch) < 0x20 or ord(ch) == 0x7F for ch in candidate):
        return False
    parts = urlsplit(candidate)
    return not parts.scheme and not parts.netloc


def _resolve_login_next_target(next_path: str | None) -> str:
    candidate = str(next_path or "").strip()
    if not _is_safe_relative_path(candidate) or candidate == "/l":
        return url_for("index")
    return candidate


def _image_data_uri(path: Path) -> str:
    if not path.exists() or not path.is_file():
        return ""
    mime_type, _ = mimetypes.guess_type(str(path))
    if not mime_type or not mime_type.startswith("image/"):
        mime_type = "image/png"
    encoded = base64.b64encode(path.read_bytes()).decode("ascii")
    return f"data:{mime_type};base64,{encoded}"


def _homepage_donate_context(
    *,
    qr_path: Path | None = None,
) -> dict[str, object]:
    resolved_qr_path = Path(qr_path) if qr_path is not None else DEFAULT_HOMEPAGE_DONATE_QR_PATH
    qr_data_uri = ""
    fallback_message = ""
    if not resolved_qr_path.exists():
        logger.warning(
            "homepage_donate_qr_missing",
            extra={"path": str(resolved_qr_path)},
        )
        fallback_message = (
            f"QR unavailable: {resolved_qr_path.as_posix()} was not found."
        )
    elif not resolved_qr_path.is_file():
        logger.warning(
            "homepage_donate_qr_invalid",
            extra={"path": str(resolved_qr_path)},
        )
        fallback_message = (
            f"QR unavailable: {resolved_qr_path.as_posix()} is not a file."
        )
    else:
        try:
            qr_data_uri = _image_data_uri(resolved_qr_path)
        except OSError as exc:
            logger.warning(
                "homepage_donate_qr_load_failed",
                extra={"path": str(resolved_qr_path), "error": str(exc)},
            )
            fallback_message = (
                f"QR unavailable: {resolved_qr_path.as_posix()} could not be read."
            )
        if not qr_data_uri and not fallback_message:
            fallback_message = (
                f"QR unavailable: {resolved_qr_path.as_posix()} is empty or corrupted."
            )
    return {
        "title": "Support LetterBot.ru",
        "url": DEFAULT_HOMEPAGE_DONATE_URL,
        "qr_image_data_uri": qr_data_uri,
        "qr_alt": DEFAULT_HOMEPAGE_DONATE_QR_ALT,
        "qr_width": DEFAULT_HOMEPAGE_DONATE_QR_SIZE,
        "qr_height": DEFAULT_HOMEPAGE_DONATE_QR_SIZE,
        "fallback_message": fallback_message,
        "source_path": resolved_qr_path.as_posix(),
    }


def _dashboard_meta_summary(meta: Mapping[str, object] | None) -> str:
    if not isinstance(meta, Mapping):
        return "Waiting for canonical runtime data."
    sections = meta.get("sections")
    if not isinstance(sections, Mapping):
        return "Waiting for canonical runtime data."
    issues: list[str] = []
    for name, entry in sections.items():
        if not isinstance(entry, Mapping):
            continue
        status = str(entry.get("status") or "").strip()
        if not status or status == "ok":
            continue
        detail = str(entry.get("detail") or status).strip()
        issues.append(f"{name}: {detail}")
    if issues:
        return " · ".join(issues[:3])
    return "Canonical events and runtime storage are in sync."


def _dashboard_updated_label(generated_at: object) -> str:
    raw_value = str(generated_at or "").strip()
    if not raw_value:
        return "unknown"
    try:
        parsed = datetime.fromisoformat(raw_value.replace("Z", "+00:00"))
    except ValueError:
        return "unknown"
    normalized = parsed.astimezone(timezone.utc)
    return normalized.strftime("%Y-%m-%d %H:%M UTC")


def _scoped_in_clause(
    column_name: str, values: Iterable[str] | None
) -> tuple[str, list[object]]:
    scoped: list[object] = []
    seen: set[str] = set()
    for value in values or []:
        cleaned = str(value or "").strip()
        if not cleaned or cleaned in seen:
            continue
        seen.add(cleaned)
        scoped.append(cleaned)
    if not scoped:
        return "", []
    placeholders = ", ".join(["?"] * len(scoped))
    return f" AND {column_name} IN ({placeholders})", scoped


def _dashboard_metric_text(value: object, suffix: str = "") -> str:
    if value is None:
        return _format_number(None)
    formatted = _format_number(value)
    if formatted == _format_number(None):
        return formatted
    return f"{formatted}{suffix}"


def _dashboard_percent_text(value: object) -> str:
    if value is None:
        return _format_percent(None)
    formatted = _format_percent(value)
    if formatted == _format_percent(None):
        return formatted
    return f"{formatted}%"


def _dashboard_latency_view(
    summary: Mapping[str, object] | None, *, window_days: int
) -> dict[str, object]:
    detail = f"No latency data for the last {max(1, int(window_days))}d."
    base = {
        "status": "unknown",
        "status_label": "NO LATENCY DATA",
        "status_class": "muted",
        "available": False,
        "sample_count": 0,
        "sample_count_display": "0 spans",
        "pipeline_p50": _format_number(None),
        "pipeline_p95": _format_number(None),
        "llm_p90": _format_number(None),
        "error_rate": _format_percent(None),
        "fallback_rate": _format_percent(None),
        "detail": detail,
    }
    if not isinstance(summary, Mapping):
        return base
    sample_count = int(summary.get("span_count") or 0)
    if sample_count <= 0:
        return base
    return {
        "status": "ok",
        "status_label": "LIVE",
        "status_class": "success",
        "available": True,
        "sample_count": sample_count,
        "sample_count_display": f"{sample_count} spans",
        "pipeline_p50": _dashboard_metric_text(
            summary.get("total_duration_ms_p50"), " ms"
        ),
        "pipeline_p95": _dashboard_metric_text(
            summary.get("total_duration_ms_p95"), " ms"
        ),
        "llm_p90": _dashboard_metric_text(summary.get("llm_latency_ms_p90"), " ms"),
        "error_rate": _dashboard_percent_text(summary.get("error_rate")),
        "fallback_rate": _dashboard_percent_text(summary.get("fallback_rate")),
        "detail": f"{sample_count} spans captured in the last {max(1, int(window_days))}d.",
    }


def _dashboard_health_view(payload: Mapping[str, object] | None) -> dict[str, object]:
    raw_components = payload.get("components") if isinstance(payload, Mapping) else []
    if not isinstance(raw_components, list):
        raw_components = []
    core_components = {"imap", "db", "scheduler / digests"}
    components: list[dict[str, object]] = []
    counts: Counter[str] = Counter()
    core_statuses: list[str] = []
    auxiliary_down = 0
    for item in raw_components[:5]:
        if not isinstance(item, Mapping):
            continue
        name = str(item.get("name") or "Component").strip() or "Component"
        status = str(item.get("status") or "unknown").strip().lower() or "unknown"
        counts[status] += 1
        if name.lower() in core_components:
            core_statuses.append(status)
        elif status == "down":
            auxiliary_down += 1
        components.append(
            {
                "name": name,
                "status": status.upper(),
                "status_class": _status_class_for_label(status),
                "detail": str(
                    item.get("detail") or item.get("last_ok_relative") or ""
                ).strip(),
            }
        )
    if not components:
        return {
            "status": "unknown",
            "status_label": "UNKNOWN",
            "status_class": "muted",
            "detail": "No health evidence available for this scope.",
            "components": [],
        }
    statuses = [
        str(item.get("status") or "").strip().lower()
        for item in raw_components
        if isinstance(item, Mapping)
    ]
    degraded_count = counts.get("degraded", 0) + auxiliary_down
    if any(status == "down" for status in core_statuses):
        status = "down"
        status_label = "DOWN"
        detail = "One or more core components are down."
    elif degraded_count:
        status = "degraded"
        status_label = "DEGRADED"
        detail = f"{degraded_count} component(s) need attention."
    elif all(status in {"unknown", "unavailable"} for status in statuses):
        status = "unknown"
        status_label = "UNKNOWN"
        detail = "Health evidence is not available yet."
    elif any(
        status in {"unknown", "unavailable", "disabled", "not configured"}
        for status in statuses
    ):
        status = "partial"
        status_label = "PARTIAL"
        detail = "Some components do not have confirmed health evidence."
    else:
        status = "ok"
        status_label = "LIVE"
        detail = "Core health signals are present."
    return {
        "status": status,
        "status_label": status_label,
        "status_class": _status_class_for_label(status),
        "detail": detail,
        "components": components,
    }


def _recent_llm_provider_samples(
    db_path: Path,
    *,
    account_emails: Iterable[str] | None = None,
    limit: int = 3,
) -> list[dict[str, object]]:
    account_clause, account_params = _scoped_in_clause("account_id", account_emails)
    try:
        with _open_readonly_connection(db_path) as conn:
            conn.row_factory = sqlite3.Row
            rows = conn.execute(
                (
                    "SELECT ts_start_utc, llm_provider, llm_model "
                    "FROM processing_spans "
                    "WHERE llm_provider IS NOT NULL "
                    "AND TRIM(llm_provider) != ''"
                    f"{account_clause} "
                    "ORDER BY ts_start_utc DESC "
                    "LIMIT ?"
                ),
                (*account_params, max(1, int(limit))),
            ).fetchall()
    except sqlite3.OperationalError:
        return []
    samples: list[dict[str, object]] = []
    seen: set[str] = set()
    for row in rows:
        provider = str(row["llm_provider"] or "").strip()
        model = str(row["llm_model"] or "").strip()
        label = " ".join(part for part in [provider, model] if part)
        if not provider or label in seen:
            continue
        seen.add(label)
        samples.append(
            {
                "label": label,
                "provider": provider,
                "model": model,
                "ts": _format_ts_utc(row["ts_start_utc"]),
            }
        )
    return samples


def _recent_decision_trace_items(
    db_path: Path,
    *,
    account_emails: Iterable[str] | None = None,
    limit: int = 3,
) -> list[dict[str, object]]:
    account_clause, account_params = _scoped_in_clause("account_id", account_emails)
    try:
        with _open_readonly_connection(db_path) as conn:
            conn.row_factory = sqlite3.Row
            rows = conn.execute(
                (
                    "SELECT email_id, ts_utc, payload_json, payload "
                    "FROM events_v1 "
                    "WHERE event_type = ?"
                    f"{account_clause} "
                    "ORDER BY ts_utc DESC "
                    "LIMIT ?"
                ),
                (
                    EventType.DECISION_TRACE_RECORDED.value,
                    *account_params,
                    max(3, int(limit) * 4),
                ),
            ).fetchall()
    except sqlite3.OperationalError:
        return []
    items: list[dict[str, object]] = []
    seen: set[tuple[int, str]] = set()
    for row in rows:
        trace = from_canonical_json(str(row["payload_json"] or row["payload"] or ""))
        if not trace:
            continue
        email_id = int(row["email_id"] or 0)
        decision_kind = str(trace.decision_kind or "decision").strip() or "decision"
        key = (email_id, decision_kind)
        if key in seen:
            continue
        seen.add(key)
        codes = [str(code).strip() for code in trace.explain_codes[:3] if str(code).strip()]
        items.append(
            {
                "email_id": email_id,
                "decision_kind": decision_kind,
                "codes": codes,
                "codes_text": ", ".join(codes) if codes else "no explain codes",
                "ts": _format_ts_utc(row["ts_utc"]),
            }
        )
        if len(items) >= max(1, int(limit)):
            break
    return items


def _dashboard_ai_view(
    *,
    llm_calls_today: object,
    llm_fallback_today: object,
    llm_section: Mapping[str, object] | None,
    trace_health: Mapping[str, object] | None,
    recent_traces: list[dict[str, object]],
    recent_providers: list[dict[str, object]],
) -> dict[str, object]:
    llm_status = (
        str(llm_section.get("status") or "").strip().lower()
        if isinstance(llm_section, Mapping)
        else ""
    )
    llm_detail = (
        str(llm_section.get("detail") or llm_status).strip()
        if isinstance(llm_section, Mapping)
        else ""
    )
    snapshot = trace_health.get("snapshot") if isinstance(trace_health, Mapping) else {}
    snapshot = snapshot if isinstance(snapshot, Mapping) else {}
    coverage_sample = (
        trace_health.get("trace_coverage_sample")
        if isinstance(trace_health, Mapping)
        else {}
    )
    coverage_sample = coverage_sample if isinstance(coverage_sample, Mapping) else {}
    delivered = int(coverage_sample.get("delivered") or 0)
    traced = int(coverage_sample.get("traced") or 0)
    coverage = (
        _safe_float(trace_health.get("trace_coverage"))
        if isinstance(trace_health, Mapping)
        else None
    )
    coverage_display = (
        f"{traced}/{delivered} ({coverage * 100:.0f}%)"
        if delivered and coverage is not None
        else ("0/0" if delivered == 0 else f"{traced}/{delivered}")
    )
    attempted = int(snapshot.get("attempted") or 0)
    dropped = int(snapshot.get("dropped") or 0)
    calls_value = (
        "unknown" if llm_calls_today is None else str(int(llm_calls_today or 0))
    )
    fallback_value = (
        "unknown"
        if llm_fallback_today is None
        else str(int(llm_fallback_today or 0))
    )
    if delivered > 0 and traced == 0:
        status = "degraded"
        label = "DEGRADED"
        detail = "Delivered emails exist, but no decision traces were recorded in the latest sample."
    elif recent_traces or recent_providers or traced > 0 or int(llm_calls_today or 0) > 0:
        status = "ok"
        label = "LIVE"
        if delivered > 0:
            detail = f"Decision traces cover {coverage_display} of recent delivered emails."
        elif recent_traces:
            detail = "Recent decision traces are available."
        else:
            detail = "Recent LLM activity is available."
    elif llm_status == "unavailable":
        status = "unavailable"
        label = "UNAVAILABLE"
        detail = llm_detail or "AI runtime data is unavailable."
    elif llm_status in {"partial", "unknown"}:
        status = "unknown"
        label = "NO AI DATA"
        detail = llm_detail or "No recent LLM calls or decision traces were recorded."
    elif bool(snapshot.get("breaker_open")) and (attempted > 0 or dropped > 0):
        status = "degraded"
        label = "DEGRADED"
        detail = "Decision trace recorder is degraded; recent trace drops were detected."
    else:
        status = "unknown"
        label = "NO AI DATA"
        detail = "No recent LLM calls or decision traces were recorded."
    return {
        "status": status,
        "status_label": label,
        "status_class": _status_class_for_label(status),
        "detail": detail,
        "llm_calls_today": calls_value,
        "llm_fallback_today": fallback_value,
        "trace_coverage": coverage_display,
        "recent_traces": recent_traces[:3],
        "recent_providers": recent_providers[:3],
    }


def _dashboard_priority_display(bucket: str) -> str:
    return {
        "high": "HIGH",
        "medium": "MEDIUM",
        "low": "LOW",
        "suppressed": "SUPPRESSED",
    }.get(bucket, "UNKNOWN")


def _dashboard_runtime_view(
    *,
    health: Mapping[str, object] | None,
    imap_payload: Mapping[str, object] | None,
    pipeline_payload: Mapping[str, object] | None,
) -> dict[str, object]:
    health_map = health if isinstance(health, Mapping) else {}
    imap_map = imap_payload if isinstance(imap_payload, Mapping) else {}
    pipeline_map = pipeline_payload if isinstance(pipeline_payload, Mapping) else {}
    status = str(health_map.get("status") or "unknown").strip().lower() or "unknown"
    status_label = (
        str(health_map.get("status_label") or "UNKNOWN").strip().upper() or "UNKNOWN"
    )
    detail = str(health_map.get("detail") or "").strip()
    if not detail:
        detail = "No runtime evidence available for this scope."

    last_candidates = [
        _parse_datetime_value(imap_map.get("last_success_ts")),
        _parse_datetime_value(pipeline_map.get("last_processed_ts")),
    ]
    valid_candidates = [candidate for candidate in last_candidates if candidate is not None]
    last_evidence = max(valid_candidates) if valid_candidates else None
    last_processed = _parse_datetime_value(pipeline_map.get("last_processed_ts"))
    last_imap = _parse_datetime_value(imap_map.get("last_success_ts"))

    if last_evidence is None:
        runtime_detail = (
            "Process start and uptime are not persisted in canonical runtime storage."
        )
    else:
        runtime_detail = (
            "Process start and uptime are not persisted; showing the latest runtime evidence instead."
        )

    # The IMAP badge repeats the IMAP health component listed on the same
    # card, so the page never shows two different IMAP verdicts.
    raw_components = health_map.get("components")
    imap_component = next(
        (
            item
            for item in (raw_components if isinstance(raw_components, list) else [])
            if isinstance(item, Mapping)
            and str(item.get("name") or "").strip().lower() == "imap"
        ),
        None,
    )
    imap_status_label = (
        str(imap_component.get("status") or "").strip().upper()
        if imap_component is not None
        else ""
    ) or "UNKNOWN"
    imap_status_class = (
        str(imap_component.get("status_class") or "").strip()
        if imap_component is not None
        else ""
    ) or "muted"

    return {
        "status": status,
        "status_label": status_label,
        "status_class": _status_class_for_label(status),
        "imap_status_label": imap_status_label,
        "imap_status_class": imap_status_class,
        "detail": detail,
        "started_at": None,
        "started_at_display": "UNAVAILABLE",
        "uptime_seconds": None,
        "uptime_display": "UNAVAILABLE",
        "last_runtime_evidence_at": (
            last_evidence.isoformat() if last_evidence is not None else None
        ),
        "last_runtime_evidence_display": (
            last_evidence.strftime("%Y-%m-%d %H:%M:%S UTC")
            if last_evidence is not None
            else "UNAVAILABLE"
        ),
        "last_runtime_evidence_relative": (
            _format_relative_time(last_evidence)
            if last_evidence is not None
            else "No runtime evidence yet."
        ),
        "last_processed_at": (
            last_processed.isoformat() if last_processed is not None else None
        ),
        "last_processed_display": (
            last_processed.strftime("%Y-%m-%d %H:%M:%S UTC")
            if last_processed is not None
            else "UNAVAILABLE"
        ),
        "last_imap_success_at": last_imap.isoformat() if last_imap is not None else None,
        "last_imap_success_display": (
            last_imap.strftime("%Y-%m-%d %H:%M:%S UTC")
            if last_imap is not None
            else "UNAVAILABLE"
        ),
        "availability_note": runtime_detail,
    }


def _dashboard_processed_rows_view(
    conn: sqlite3.Connection,
    *,
    account_event_clause: str,
    account_event_params: list[object],
    email_columns: set[str],
    limit: int,
) -> dict[str, object]:
    base = {
        "status": "unknown",
        "status_label": "NO DATA",
        "status_class": "muted",
        "detail": "No processed emails recorded for this scope.",
        "rows": [],
        "available_count": 0,
    }
    resolved_limit = max(5, min(int(limit or 25), 100))
    try:
        interpretation_rows = conn.execute(
            (
                "SELECT ts, ts_utc, account_id, email_id, payload_json, payload "
                "FROM events_v1 "
                "WHERE event_type = ?"
                f"{account_event_clause} "
                "ORDER BY ts_utc DESC, email_id DESC "
                "LIMIT ?"
            ),
            (
                EventType.MESSAGE_INTERPRETATION.value,
                *account_event_params,
                max(resolved_limit * 4, 50),
            ),
        ).fetchall()
    except sqlite3.Error as exc:
        return {
            **base,
            "status": "unavailable",
            "status_label": "UNAVAILABLE",
            "status_class": "warn",
            "detail": f"Processed email timeline unavailable: {exc}",
        }

    latest_rows: list[sqlite3.Row] = []
    seen_email_ids: set[int] = set()
    for row in interpretation_rows:
        email_id = int(row["email_id"] or 0)
        if email_id <= 0 or email_id in seen_email_ids:
            continue
        seen_email_ids.add(email_id)
        latest_rows.append(row)
        if len(latest_rows) >= resolved_limit:
            break
    if not latest_rows:
        return base

    email_map: dict[int, dict[str, object]] = {}
    email_query_error = ""
    if "id" in email_columns:
        select_columns = ["id"]
        for name in (
            "account_email",
            "from_email",
            "priority",
            "action_line",
            "body_summary",
            "received_at",
            "created_at",
        ):
            if name in email_columns:
                select_columns.append(name)
        placeholders = ", ".join(["?"] * len(latest_rows))
        query = (
            f"SELECT {', '.join(select_columns)} "
            "FROM emails "
            f"WHERE id IN ({placeholders})"
        )
        try:
            email_rows = conn.execute(
                query,
                [int(row["email_id"] or 0) for row in latest_rows],
            ).fetchall()
        except sqlite3.Error as exc:
            email_query_error = str(exc)
        else:
            for row in email_rows:
                email_map[int(row["id"])] = dict(row)

    rows: list[dict[str, object]] = []
    missing_info_count = 0
    for row in latest_rows:
        raw_payload = row["payload_json"] or row["payload"]
        try:
            payload = json.loads(str(raw_payload or "{}"))
        except (TypeError, ValueError):
            payload = {}
        if not isinstance(payload, dict):
            payload = {}
        email_id = int(row["email_id"] or 0)
        email_row = email_map.get(email_id, {})
        event_dt = _parse_datetime_value(row["ts"])
        if event_dt is None:
            event_dt = _parse_datetime_value(row["ts_utc"])
        received_dt = (
            _parse_datetime_value(email_row.get("received_at"))
            or _parse_datetime_value(email_row.get("created_at"))
            or event_dt
        )
        issuer_label = _clamp_text(
            _display_safe_issuer_label(
                payload.get("issuer_key"), payload.get("issuer_label")
            ),
            64,
        )
        sender_display = issuer_label or "Sender hidden"
        priority_bucket = _archive_priority_bucket(
            payload.get("priority") or email_row.get("priority") or ""
        )
        interpretation_action = str(payload.get("action") or "").strip()
        action_line = str(email_row.get("action_line") or "").strip()
        body_summary = str(email_row.get("body_summary") or "").strip()
        info_primary = _clamp_text(
            _scrub_pii_line(action_line or interpretation_action), 160
        )
        info_secondary = _clamp_text(_scrub_pii_line(body_summary), 240)
        info_available = bool(info_primary or info_secondary)
        if not info_available:
            missing_info_count += 1
            info_primary = "UNAVAILABLE"
        if not info_primary and info_secondary:
            info_primary, info_secondary = info_secondary, ""
        if received_dt is None:
            date_display = "UNAVAILABLE"
            time_display = "UNAVAILABLE"
            relative_display = "Timestamp unavailable"
            ts_iso = None
        else:
            date_display = received_dt.strftime("%Y-%m-%d")
            time_display = received_dt.strftime("%H:%M:%S UTC")
            relative_display = _format_relative_time(received_dt)
            ts_iso = received_dt.isoformat()
        rows.append(
            {
                "email_id": email_id,
                "account_email": str(
                    payload.get("account_email")
                    or email_row.get("account_email")
                    or row["account_id"]
                    or ""
                ).strip(),
                "sender_display": sender_display,
                "priority": priority_bucket,
                "priority_label": _dashboard_priority_display(priority_bucket),
                "priority_class": _archive_priority_class(priority_bucket),
                "date": date_display,
                "time": time_display,
                "received_at": ts_iso,
                "received_relative": relative_display,
                "info_primary": info_primary,
                "info_secondary": info_secondary,
                "info_available": info_available,
                "info_text": " ".join(
                    part for part in (info_primary, info_secondary) if part
                ).strip(),
            }
        )

    if not rows:
        return base
    if email_query_error:
        detail = f"Processed summaries are partial because emails lookup failed: {email_query_error}"
        status = "partial"
    elif missing_info_count:
        detail = (
            f"{missing_info_count} processed row(s) are missing persisted Telegram-safe summary fields."
        )
        status = "partial"
    else:
        detail = "Processed email timeline is backed by canonical interpretation events."
        status = "ok"
    return {
        "status": status,
        "status_label": (
            "LIVE" if status == "ok" else "PARTIAL" if status == "partial" else "NO DATA"
        ),
        "status_class": _status_class_for_label(status),
        "detail": detail,
        "rows": rows,
        "available_count": len(rows),
    }


def _load_support_settings(config_path: Path | None) -> SupportSettings:
    def _from_ini(settings_path: Path) -> SupportSettings:
        parser = configparser.ConfigParser()
        if not settings_path.exists():
            return SupportSettings(enabled=False, show_in_nav=False, methods=[])
        try:
            parser.read(settings_path, encoding="utf-8-sig")
        except (OSError, configparser.Error) as exc:
            logger.warning(
                "support_settings_ini_load_failed path=%s error=%s",
                settings_path,
                exc,
            )
            return SupportSettings(enabled=False, show_in_nav=False, methods=[])
        if not parser.has_section("support"):
            return SupportSettings(enabled=False, show_in_nav=False, methods=[])

        enabled = parser.getboolean("support", "enabled", fallback=False)
        show_in_nav = parser.getboolean("support", "show_in_nav", fallback=True)
        label = parser.get("support", "label", fallback="?????????? LetterBot.ru").strip()
        text = parser.get("support", "text", fallback="").strip()
        details = parser.get("support", "details", fallback="").strip()
        url = _PROJECT_SUPPORT_URL
        qr_rel = parser.get("support", "qr_image", fallback="").strip()
        qr_uri = ""
        if qr_rel:
            qr_path = (settings_path.parent / qr_rel).resolve()
            try:
                qr_uri = _image_data_uri(qr_path)
            except Exception as exc:
                logger.warning(
                    "support_qr_load_failed path=%s error=%s", qr_path, exc
                )
                qr_uri = ""
        method = SupportMethod(
            type="support",
            label=label,
            details=details,
            phone="",
            number="",
            url=url,
            qr_image=qr_rel,
            qr_image_data_uri=qr_uri,
        )
        methods = [method] if enabled else []
        return SupportSettings(
            enabled=enabled, show_in_nav=show_in_nav, methods=methods, text=text
        )

    if config_path is None:
        return SupportSettings(enabled=False, show_in_nav=False, methods=[])
    settings_path = config_path.parent / "settings.ini"
    if not config_path.exists():
        return _from_ini(settings_path)
    try:
        raw = load_yaml_config(config_path)
    except Exception as exc:
        logger.warning("support_config_load_failed error=%s", exc)
        return _from_ini(settings_path)
    if not isinstance(raw, dict):
        return _from_ini(settings_path)
    if not resolve_support_enabled(raw):
        return _from_ini(settings_path)
    support = raw.get("support")
    if not isinstance(support, dict):
        return _from_ini(settings_path)
    enabled = bool(support.get("enabled", False))
    ui = support.get("ui") if isinstance(support.get("ui"), dict) else {}
    show_in_nav = bool(ui.get("show_in_nav", False))
    methods_raw = (
        support.get("methods") if isinstance(support.get("methods"), list) else []
    )
    if not enabled or not methods_raw:
        return _from_ini(settings_path)
    methods: list[SupportMethod] = []
    base_dir = config_path.parent
    for item in methods_raw:
        if not isinstance(item, dict):
            continue
        qr_rel = str(item.get("qr_image", "") or "").strip()
        qr_uri = ""
        if qr_rel:
            qr_path = (base_dir / qr_rel).resolve()
            try:
                qr_uri = _image_data_uri(qr_path)
            except Exception as exc:
                logger.warning(
                    "support_qr_load_failed path=%s error=%s", qr_path, exc
                )
                qr_uri = ""
        methods.append(
            SupportMethod(
                type=str(item.get("type", "") or "").strip(),
                label=str(item.get("label", "") or "").strip(),
                details=str(item.get("details", "") or "").strip(),
                phone=str(item.get("phone", "") or "").strip(),
                number=str(item.get("number", "") or "").strip(),
                url=_PROJECT_SUPPORT_URL,
                qr_image=qr_rel,
                qr_image_data_uri=qr_uri,
            )
        )
    return SupportSettings(enabled=enabled, show_in_nav=show_in_nav, methods=methods)


def _load_web_ui_secrets(config_dir: Path) -> tuple[str, float]:
    parser = configparser.ConfigParser()
    config_path = config_dir / "config.ini"
    if config_path.exists():
        try:
            parser.read(config_path, encoding="utf-8-sig")
        except (OSError, configparser.Error):
            logger.warning("Failed to read config.ini from %s", config_path)
    secret_key = os.environ.get("WEB_SECRET_KEY") or parser.get(
        "general", "web_secret_key", fallback=""
    )
    if not secret_key:
        # Never a shared constant: that would let anyone forge sessions on every
        # install. A random key lives only in this process (sessions reset on
        # restart) and is never written to disk.
        logger.warning(
            "WEB_SECRET_KEY missing; using a random per-process key "
            "(web sessions reset on restart)"
        )
        secret_key = secrets.token_hex(32)
    try:
        attention_cost = float(
            parser.get("general", "attention_cost_per_hour", fallback="0")
        )
    except (TypeError, ValueError, configparser.Error):
        attention_cost = 0.0
    attention_cost = max(0.0, attention_cost)
    return secret_key, attention_cost


def _parse_account_emails(raw: str | None) -> list[str]:
    if not raw:
        return []
    seen: set[str] = set()
    emails: list[str] = []
    for item in raw.split(","):
        trimmed = item.strip()
        if not trimmed:
            continue
        if trimmed in seen:
            continue
        seen.add(trimmed)
        emails.append(trimmed)
    return emails


def _parse_archive_status(raw: Optional[str]) -> tuple[str, Optional[str]]:
    if raw is None or raw == "":
        return "any", None
    cleaned = str(raw).strip().lower()
    if cleaned in ARCHIVE_STATUSES:
        return cleaned, None
    return "any", "status must be one of any, ok, warn, fail"


def _parse_commitment_status(raw: Optional[str]) -> tuple[str, Optional[str]]:
    if raw is None or raw == "":
        return "open", None
    cleaned = str(raw).strip().lower()
    if cleaned in COMMITMENT_STATUSES:
        return cleaned, None
    return "open", "status must be one of open, closed, all"


def _parse_window_days(
    raw: Optional[str], default: int = 7, allowed: set[int] | None = None
) -> tuple[Optional[int], Optional[str]]:
    if raw is None or raw == "":
        if allowed is not None and default not in allowed:
            return (
                None,
                f"window_days must be one of {', '.join(map(str, sorted(allowed)))}",
            )
        if default < 1 or default > 365:
            return None, "window_days must be between 1 and 365"
        return default, None
    try:
        value = int(raw)
    except (TypeError, ValueError):
        return None, "window_days must be an integer"
    if allowed is not None and value not in allowed:
        return (
            None,
            f"window_days must be one of {', '.join(map(str, sorted(allowed)))}",
        )
    if value < 1 or value > 365:
        return None, "window_days must be between 1 and 365"
    return value, None


def _parse_limit(
    raw: Optional[str],
    default: int = 200,
    max_limit: int = 500,
    min_value: int = 1,
) -> tuple[int | None, Optional[str]]:
    if raw is None or raw == "":
        return default, None
    try:
        value = int(raw)
    except (TypeError, ValueError):
        return None, "limit must be an integer"
    if value < min_value:
        return None, f"limit must be >= {min_value}"
    if value > max_limit:
        return max_limit, None
    return value, None


def resolve_dashboard_vars(
    request, session, allow_pii: bool | None = None
) -> DashboardVars:
    try:
        session_vars = session.get("dashboard_vars") or {}
    except Exception:
        session_vars = {}

    def _session_value(key: str) -> object:
        if isinstance(session_vars, Mapping):
            return session_vars.get(key)
        return None

    def _parse_accounts(raw: object) -> list[str]:
        if isinstance(raw, list):
            return [
                item for item in (s.strip() for s in raw if isinstance(s, str)) if item
            ]
        return _parse_account_emails(str(raw)) if raw not in (None, "") else []

    def _clean_email_list(emails: list[str]) -> list[str]:
        """Remove repr-like garbage values before persisting dashboard scope."""
        result: list[str] = []
        for item in emails:
            cleaned = str(item).strip()
            if (
                "@" in cleaned
                and not cleaned.startswith("[")
                and not cleaned.startswith('"')
            ):
                result.append(cleaned)
        return result

    query_accounts_raw = request.args.get("account_emails")
    accounts = _parse_accounts(query_accounts_raw)
    if not accounts:
        accounts = _parse_accounts(_session_value("account_emails"))

    def _int_in_range(
        raw_value: object, minimum: int, maximum: int, default: int
    ) -> int:
        try:
            value = int(raw_value)
        except (TypeError, ValueError):
            return default
        return max(minimum, min(maximum, value))

    window_raw = request.args.get("window_days")
    window_days = None
    if window_raw is not None:
        window_days = _int_in_range(window_raw, 1, 365, 7)
    elif _session_value("window_days") is not None:
        window_days = _int_in_range(_session_value("window_days"), 1, 365, 7)
    else:
        window_days = 7

    limit_raw = request.args.get("limit")
    limit_value = None
    if limit_raw is not None:
        limit_value = _int_in_range(limit_raw, 1, 200, 25)
    elif _session_value("limit") is not None:
        limit_value = _int_in_range(_session_value("limit"), 1, 200, 25)
    else:
        limit_value = 25

    if allow_pii is None:
        allow_pii_flag = str(os.getenv("WEB_OBSERVABILITY_ALLOW_PII", "0")).lower() in {
            "1",
            "true",
            "yes",
            "on",
        }
    else:
        allow_pii_flag = bool(allow_pii)

    pii_raw = request.args.get("pii") if allow_pii_flag else None
    pii_value = False
    if allow_pii_flag and pii_raw is not None:
        pii_value = str(pii_raw).lower() in {"1", "true", "yes", "on"}
    elif allow_pii_flag and _session_value("pii") is not None:
        pii_value = bool(_session_value("pii"))

    resolved = DashboardVars(
        account_emails=accounts,
        window_days=window_days,
        limit=limit_value,
        pii=pii_value if allow_pii_flag else False,
    )
    try:
        session["dashboard_vars"] = {
            "account_emails": _clean_email_list(resolved.account_emails),
            "window_days": resolved.window_days,
            "limit": resolved.limit,
            "pii": resolved.pii,
        }
    except Exception:
        logger.debug("Dashboard vars session persist skipped", exc_info=True)
    return resolved


def _resolve_cockpit_mode(request, session) -> str:
    try:
        session_vars = session.get("cockpit_mode")
    except Exception:
        session_vars = None
    raw_mode = request.args.get("mode")
    if raw_mode is None and session_vars:
        raw_mode = str(session_vars)
    mode = str(raw_mode or "basic").strip().lower()
    if mode == "owner":
        mode = "basic"
    if mode not in {"basic", "engineer"}:
        mode = "basic"
    try:
        session["cockpit_mode"] = mode
    except Exception:
        logger.debug("Cockpit mode session persist skipped", exc_info=True)
    return mode


def _status_from_value(value: object) -> tuple[str, str]:
    if value is None or value == "":
        return "unknown", "muted"
    if isinstance(value, bool):
        return ("ok", "success") if value else ("down", "danger")
    text = str(value).strip()
    if not text:
        return "unknown", "muted"
    lowered = text.lower()
    if lowered in {
        "ok",
        "open",
        "healthy",
        "ready",
        "true",
        "1",
        "up",
        "pass",
        "green",
    }:
        return "ok", "success"
    if lowered in {"partial", "unavailable", "not available"}:
        return lowered, "warn"
    if lowered in {"warn", "warning", "degraded", "yellow"}:
        return "warn", "warn"
    if lowered in {"disabled", "not configured"}:
        return lowered, "muted"
    if lowered in {"down", "fail", "failed", "error", "closed", "red", "false", "0"}:
        return "down", "danger"
    return text, "muted"


def _status_from_mapping(
    values: Mapping[str, object], *, keys: Iterable[str]
) -> object | None:
    for key in keys:
        if key in values:
            return values.get(key)
    for candidate_key in sorted(values.keys(), key=lambda item: str(item).lower()):
        candidate_value = values.get(candidate_key)
        lowered = str(candidate_key).lower()
        for key in keys:
            if key in lowered:
                return candidate_value
    return None


def _status_strip_view(
    status_strip: Mapping[str, object] | None, *, now_ts: float
) -> dict[str, object]:
    status_strip = status_strip or {}
    system_mode = str(status_strip.get("system_mode") or "unknown")
    gates_state = (
        status_strip.get("gates_state") if isinstance(status_strip, Mapping) else {}
    )
    metrics_brief = (
        status_strip.get("metrics_brief") if isinstance(status_strip, Mapping) else {}
    )
    gates_state = gates_state if isinstance(gates_state, Mapping) else {}
    metrics_brief = metrics_brief if isinstance(metrics_brief, Mapping) else {}
    metrics_window = {}
    if metrics_brief:
        for window_key in sorted(metrics_brief.keys(), key=lambda item: str(item)):
            window_values = metrics_brief.get(window_key)
            if isinstance(window_values, Mapping):
                metrics_window = window_values
                break
        if not metrics_window and isinstance(metrics_brief, Mapping):
            metrics_window = metrics_brief

    imap_value = _status_from_mapping(gates_state, keys=["imap", "mail", "inbox"])
    llm_failure_rate = None
    if isinstance(metrics_window, Mapping):
        llm_failure_rate = metrics_window.get("llm_failure_rate")
    tg_success_rate = None
    if isinstance(metrics_window, Mapping):
        tg_success_rate = metrics_window.get("telegram_delivery_success_rate")
    db_value = _status_from_mapping(gates_state, keys=["db", "database", "sqlite"])

    llm_status = "unknown"
    llm_class = "muted"
    llm_rate = _safe_float(llm_failure_rate)
    if llm_rate is not None:
        if llm_rate < 0.05:
            llm_status, llm_class = "ok", "success"
        elif llm_rate < 0.12:
            llm_status, llm_class = "warn", "warn"
        else:
            llm_status, llm_class = "down", "danger"

    tg_status = "unknown"
    tg_class = "muted"
    tg_rate = _safe_float(tg_success_rate)
    if tg_rate is not None:
        if tg_rate >= 0.98:
            tg_status, tg_class = "ok", "success"
        elif tg_rate >= 0.9:
            tg_status, tg_class = "warn", "warn"
        else:
            tg_status, tg_class = "down", "danger"

    db_size_bytes = status_strip.get("db_size_bytes")
    db_status, db_class = _status_from_value(db_value)

    imap_status_text, imap_class = _status_from_value(imap_value)

    updated_ts = _safe_float(status_strip.get("updated_ts_utc"))
    updated_ago = "unknown"
    if updated_ts is not None:
        age = max(0, int(now_ts - updated_ts))
        updated_ago = f"{age}s ago"
    stale_guard = mark_as_stale(
        source="status_strip",
        snapshot_ts=updated_ts,
        now_ts=now_ts,
        threshold_seconds=STATUS_STRIP_STALE_SECONDS,
        context="web_status_strip",
        logger_=logger,
    )

    return {
        "system_mode": system_mode,
        "imap": {"text": imap_status_text, "class": imap_class},
        "llm": {"text": llm_status, "class": llm_class},
        "telegram": {"text": tg_status, "class": tg_class},
        "db": {"text": db_status, "class": db_class},
        "db_size": _format_bytes(db_size_bytes),
        "updated_ago": updated_ago,
        "truth_source": "processing_spans.status_strip",
        "snapshot_stale": bool(stale_guard.get("stale")),
        "snapshot_age_seconds": stale_guard.get("age_seconds"),
    }


def _golden_signals_view(golden_signals: Mapping[str, object] | None) -> dict[str, str]:
    if not golden_signals:
        return {}
    latency_p50 = _format_number(golden_signals.get("latency_p50_ms"))
    latency_p95 = _format_number(golden_signals.get("latency_p95_ms"))
    error_rate = _format_percent(golden_signals.get("error_rate"))
    fallback_rate = _format_percent(golden_signals.get("fallback_rate"))
    tg_failure_rate = _format_percent(golden_signals.get("tg_failure_rate"))
    traffic_volume = _format_number(golden_signals.get("span_count"))
    db_size = _format_bytes(golden_signals.get("db_size_bytes"))
    saturation_parts = [
        part for part in [db_size, f"{traffic_volume} spans"] if part != "–"
    ]
    saturation = " • ".join(saturation_parts) if saturation_parts else "–"
    return {
        "latency_p50": f"{latency_p50} ms" if latency_p50 != "—" else "—",
        "latency_p95": f"{latency_p95} ms" if latency_p95 != "–" else "–",
        "error_rate": f"{error_rate}%" if error_rate != "–" else "–",
        "fallback_rate": f"{fallback_rate}%" if fallback_rate != "–" else "–",
        "tg_failure_rate": f"{tg_failure_rate}%" if tg_failure_rate != "–" else "–",
        "traffic_volume": traffic_volume if traffic_volume != "–" else "–",
        "saturation": saturation,
    }


def _home_quality_summary(
    *,
    analytics: KnowledgeAnalytics,
    db_path: Path,
    account_email: str,
    account_emails: list[str],
    window_days: int,
) -> dict[str, object]:
    safe = {
        "available": False,
        "corrections": "0",
        "surprise_rate": "—",
        "trust_hint": "Quality is stable in the baseline mode.",
    }
    if not account_email:
        return safe
    now_ts = datetime.now(timezone.utc).timestamp()
    since_ts = now_ts - max(1, int(window_days)) * 24 * 60 * 60
    corrections = 0
    surprise_rate = "—"
    try:
        breakdown = analytics.weekly_surprise_breakdown(
            account_email=account_email,
            account_emails=account_emails,
            since_ts=since_ts,
            top_n=3,
            min_corrections=1,
        )
    except Exception:
        breakdown = None
    if isinstance(breakdown, Mapping):
        corrections = int(breakdown.get("corrections") or 0)
        surprises = int(breakdown.get("surprises") or 0)
        if corrections > 0:
            surprise_rate = f"{(surprises / corrections) * 100:.0f}%"
    if not corrections:
        try:
            calibration = compute_priority_calibration_report(
                db_path=db_path,
                days=max(1, int(window_days)),
                max_rows=500,
                now_ts_utc=now_ts,
            )
        except Exception:
            calibration = {}
        totals = calibration.get("totals") if isinstance(calibration, Mapping) else {}
        if isinstance(totals, Mapping):
            corrections = int(totals.get("decisions_corrected") or 0)
        drift = calibration.get("drift") if isinstance(calibration, Mapping) else {}
        if isinstance(drift, Mapping):
            drift_rate = _safe_float(drift.get("surprise_rate_last_7d"))
            if drift_rate is not None:
                surprise_rate = f"{drift_rate * 100:.0f}%"
    trust_hint = "Quality is stable in the baseline mode."
    try:
        trust_delta = analytics.latest_trust_score_delta(limit=100)
    except Exception:
        trust_delta = None
    if isinstance(trust_delta, Mapping):
        delta_value = _safe_float(trust_delta.get("delta"))
        if delta_value is not None:
            if delta_value <= -0.1:
                trust_hint = "Attention: trust is dropping, review the latest changes."
            elif delta_value >= 0.1:
                trust_hint = "Trust is rising, and the current automation is behaving more consistently."
    return {
        "available": corrections > 0,
        "corrections": str(corrections),
        "surprise_rate": surprise_rate,
        "trust_hint": trust_hint,
    }


def _metrics_window(metrics_brief: Mapping[str, object] | None) -> Mapping[str, object]:
    if not metrics_brief:
        return {}
    if not isinstance(metrics_brief, Mapping):
        return {}
    for window_key in sorted(metrics_brief.keys(), key=lambda item: str(item)):
        window_values = metrics_brief.get(window_key)
        if isinstance(window_values, Mapping):
            return window_values
    return {}


def _status_class_for_mode(mode: str) -> str:
    normalized = mode.upper()
    if normalized == "FULL":
        return "success"
    if "EMERGENCY" in normalized:
        return "danger"
    if "DEGRADED" in normalized:
        return "warn"
    return "muted"


def _status_class_for_label(label: str) -> str:
    normalized = str(label or "").strip().lower()
    if normalized in {"ok", "delivered", "success", "full", "ready"}:
        return "success"
    if normalized in {"partial", "unavailable", "not available"}:
        return "warn"
    if normalized in {"failed", "fail", "error", "down", "emergency"}:
        return "danger"
    if normalized in {"warn", "warning", "degraded", "in-flight", "pending"}:
        return "warn"
    return "muted"


def _health_mode_explanation(
    mode: str, gates_state: Mapping[str, object] | None
) -> str:
    if not mode:
        return "Health snapshots unavailable for this scope."
    normalized = mode.upper()
    if normalized == "FULL":
        return "All core systems are operating within normal thresholds."
    if "EMERGENCY" in normalized:
        return "Emergency read-only mode is active; review incidents and gate failures."
    if "DEGRADED" in normalized:
        return "Operating in degraded mode with active safeguards."
    if gates_state:
        return "Health gate evaluation completed with mixed signals."
    return "Operating status captured; monitor for changes."


def _clamp_text(value: object, limit: int = 96) -> str:
    text = str(value or "").strip()
    if not text:
        return "–"
    if len(text) <= limit:
        return text
    return text[: max(0, limit - 1)] + "…"


def _health_golden_signals_view(
    *,
    summary: Mapping[str, object] | None,
    metrics_brief: Mapping[str, object] | None,
) -> dict[str, str]:
    summary = summary if isinstance(summary, Mapping) else {}
    metrics_window = _metrics_window(metrics_brief)
    tg_success = _format_percent(metrics_window.get("telegram_delivery_success_rate"))
    fallback_rate = _format_percent(summary.get("fallback_rate"))
    latency_p95 = _format_number(summary.get("total_duration_ms_p95"))
    return {
        "tg_success_rate": f"{tg_success}%" if tg_success != "–" else "–",
        "fallback_rate": f"{fallback_rate}%" if fallback_rate != "–" else "–",
        "latency_p95": f"{latency_p95} ms" if latency_p95 != "–" else "–",
    }


def _derive_incident_component(item: Mapping[str, object]) -> str:
    error_code = str(item.get("error_code") or "").lower()
    llm_provider = str(item.get("llm_provider") or "").lower()
    if "telegram" in error_code or error_code.startswith("tg_") or "tg_" in error_code:
        return "Telegram"
    if "imap" in error_code or "mail" in error_code:
        return "IMAP"
    if "sqlite" in error_code or "db" in error_code:
        return "DB"
    if llm_provider or "llm" in error_code:
        return "LLM"
    return "Pipeline"


def _health_incidents_view(rows: list[dict[str, object]]) -> list[dict[str, object]]:
    if not rows:
        return []
    sorted_rows = sorted(
        rows,
        key=lambda item: (
            -(_safe_float(item.get("ts_start") or item.get("ts_start_utc")) or 0.0),
            str(item.get("span_id") or ""),
        ),
    )
    results: list[dict[str, object]] = []
    for item in sorted_rows:
        component = _derive_incident_component(item)
        symptom = _clamp_text(item.get("error_code") or "Processing error", 72)
        outcome = _clamp_text(item.get("outcome") or "error", 40)
        results.append(
            {
                "ts": _format_ts_utc(item.get("ts_start") or item.get("ts_start_utc")),
                "component": component,
                "symptom": symptom,
                "outcome": outcome,
                "span_id": item.get("span_id") or "",
            }
        )
    return results


def _health_component_matrix_view(
    *,
    current: Mapping[str, object] | None,
    status_strip: Mapping[str, object] | None,
    incidents: list[dict[str, object]],
) -> list[dict[str, object]]:
    if not current or not status_strip:
        return []
    incident_by_component: dict[str, dict[str, object]] = {}
    for item in incidents:
        component = str(item.get("component") or "")
        if component and component not in incident_by_component:
            incident_by_component[component] = item

    last_check = _format_ts_utc(current.get("ts_end_utc"))
    system_mode = str(current.get("system_mode") or "")
    system_status = system_mode or "unknown"
    system_class = _status_class_for_mode(system_status) if system_status else "muted"

    component_order = [
        ("IMAP", "imap"),
        ("LLM", "llm"),
        ("Telegram", "telegram"),
        ("DB", "db"),
        ("System", "system"),
    ]
    rows: list[dict[str, object]] = []
    for label, key in component_order:
        if key == "system":
            status_text = system_status or "unknown"
            status_class = system_class
        else:
            status_entry = (
                status_strip.get(key) if isinstance(status_strip, Mapping) else None
            )
            status_text = (
                str(status_entry.get("text"))
                if isinstance(status_entry, Mapping)
                and status_entry.get("text") is not None
                else "unknown"
            )
            status_class = (
                str(status_entry.get("class"))
                if isinstance(status_entry, Mapping)
                and status_entry.get("class") is not None
                else "muted"
            )
        incident = incident_by_component.get(label)
        if incident:
            last_issue = f"{incident.get('symptom')} · {incident.get('outcome')}"
        elif label == "System" and system_status.upper() == "FULL":
            last_issue = "All checks green."
        else:
            last_issue = "No recent incidents."
        rows.append(
            {
                "component": label,
                "status": status_text,
                "status_class": status_class,
                "last_check": last_check,
                "last_issue": _clamp_text(last_issue, 96),
            }
        )
    return rows


def _health_trend_view(timeline: list[dict[str, object]]) -> list[dict[str, object]]:
    if not timeline:
        return []
    sorted_items = sorted(
        timeline,
        key=lambda item: (
            _safe_float(item.get("ts_end_utc")) or 0.0,
            str(item.get("snapshot_id") or ""),
        ),
        reverse=True,
    )
    results: list[dict[str, object]] = []
    for item in sorted_items:
        snapshot_id = str(item.get("snapshot_id") or "")
        results.append(
            {
                "ts": _format_ts_utc(item.get("ts_end_utc")),
                "mode": item.get("system_mode") or "–",
                "gates": _summarize_mapping(
                    item.get("gates_state"), limit=2, escape_html=False
                ),
                "metrics": _summarize_mapping(
                    item.get("metrics_brief"), limit=2, escape_html=False
                ),
                "snapshot": snapshot_id,
                "snapshot_short": _short_id(snapshot_id, 10),
            }
        )
    return results


def _engineer_slowest_view(rows: list[dict[str, object]]) -> list[dict[str, object]]:
    if not rows:
        return []
    sorted_rows = sorted(
        rows,
        key=lambda item: (
            -(_safe_float(item.get("total_ms")) or 0.0),
            -(_safe_float(item.get("started_at") or item.get("ts_start_utc")) or 0.0),
            str(item.get("span_id") or ""),
        ),
    )
    results: list[dict[str, object]] = []
    for item in sorted_rows:
        results.append(
            {
                "started": _format_ts_utc(
                    item.get("started_at") or item.get("ts_start_utc")
                ),
                "total_ms": _format_number(
                    item.get("total_ms") or item.get("total_duration_ms")
                ),
                "outcome": item.get("outcome") or "–",
                "llm": " ".join(
                    part
                    for part in [item.get("llm_provider"), item.get("llm_model")]
                    if part
                )
                or "–",
                "snapshot": item.get("health_snapshot_id")
                or item.get("snapshot_id")
                or "–",
            }
        )
    return results


def _engineer_errors_view(rows: list[dict[str, object]]) -> list[dict[str, object]]:
    if not rows:
        return []
    sorted_rows = sorted(
        rows,
        key=lambda item: (
            -(_safe_float(item.get("ts_start") or item.get("ts_start_utc")) or 0.0),
            str(item.get("span_id") or ""),
        ),
    )
    results: list[dict[str, object]] = []
    for item in sorted_rows:
        results.append(
            {
                "ts": _format_ts_utc(item.get("ts_start") or item.get("ts_start_utc")),
                "outcome": item.get("outcome") or "–",
                "error_code": item.get("error_code") or "–",
                "llm": " ".join(
                    part
                    for part in [item.get("llm_provider"), item.get("llm_model")]
                    if part
                )
                or "–",
                "total_ms": _format_number(item.get("total_duration_ms")),
            }
        )
    return results


def _latency_distribution_view(
    rows: list[dict[str, object]],
) -> list[dict[str, object]]:
    if not rows:
        return []
    max_count = max(int(row.get("count") or 0) for row in rows) or 1
    results: list[dict[str, object]] = []
    for row in rows:
        count = int(row.get("count") or 0)
        bar_len = max(1, round((count / max_count) * 20)) if count else 0
        bar = "#" * bar_len
        results.append({"label": row.get("label") or "", "count": count, "bar": bar})
    return results


def _validate_latency_params(
    *,
    args,
    require_account: bool = True,
    default_account: str | None = None,
    window_default: int = 7,
    allowed_windows: set[int] | None = ALLOWED_WINDOWS,
) -> tuple[Optional[str], list[str], Optional[int], Optional[str]]:
    account_email = (args.get("account_email") or "").strip()
    account_emails = _parse_account_emails(args.get("account_emails"))
    window_days, error = _parse_window_days(
        args.get("window_days"), window_default, allowed_windows
    )
    if error:
        return None, [], None, error
    if account_emails and account_email and account_email not in account_emails:
        return None, [], None, "account_email must match one of account_emails"
    if not account_email and account_emails:
        account_email = account_emails[0]
    if not account_email and default_account:
        account_email = default_account
    if not account_emails and account_email:
        account_emails = [account_email]
    if require_account and not account_email:
        return None, [], None, "account_email is required"
    return account_email, account_emails, window_days, None


def _parse_attention_sort(raw: Optional[str]) -> tuple[str, Optional[str]]:
    if raw is None or raw == "":
        return "time", None
    cleaned = str(raw).strip().lower()
    if cleaned in ALLOWED_ATTENTION_SORTS:
        return cleaned, None
    return "time", "sort must be one of: time, cost, count"


def _validate_attention_params(
    *,
    args,
    default_account: str | None = None,
) -> tuple[list[str], int, str, Optional[str]]:
    account_email = (args.get("account_email") or "").strip()
    account_emails = _parse_account_emails(args.get("account_emails"))
    window_days, window_error = _parse_window_days(
        args.get("window_days"), 30, allowed=ALLOWED_WINDOWS
    )
    if window_error:
        return [], 0, "time", window_error
    sort_mode, sort_error = _parse_attention_sort(args.get("sort"))
    if sort_error:
        return [], 0, "time", sort_error
    if account_emails and account_email and account_email not in account_emails:
        return [], 0, "time", "account_email must match one of account_emails"
    if not account_emails and account_email:
        account_emails = [account_email]
    if not account_emails and default_account:
        account_emails = [default_account]
    if not account_emails:
        return [], 0, "time", "account_emails is required"
    return account_emails, window_days or 30, sort_mode, None


def _validate_learning_params(
    *,
    args,
    default_account: str | None = None,
) -> tuple[Optional[str], list[str], Optional[int], Optional[int], Optional[str]]:
    account_email = (args.get("account_email") or "").strip()
    account_emails = _parse_account_emails(args.get("account_emails"))
    window_days, window_error = _parse_window_days(args.get("window"), 30)
    if window_error:
        return None, [], None, None, window_error
    limit, limit_error = _parse_limit(
        args.get("limit"), default=50, max_limit=200, min_value=1
    )
    if limit_error:
        return None, [], None, None, limit_error
    if account_emails and account_email and account_email not in account_emails:
        return None, [], None, None, "account_email must match one of account_emails"
    if not account_email and account_emails:
        account_email = account_emails[0]
    if not account_email and default_account:
        account_email = default_account
    if not account_emails and account_email:
        account_emails = [account_email]
    if not account_email:
        return None, [], None, None, "account_email is required"
    return account_email, account_emails, window_days, limit, None


def _available_accounts(db_path: Path) -> list[str]:
    query = "SELECT DISTINCT account_id FROM processing_spans ORDER BY account_id ASC"
    try:
        with _open_readonly_connection(db_path) as conn:
            rows = conn.execute(query).fetchall()
    except sqlite3.OperationalError:
        rows = []
    accounts = [str(row[0]) for row in rows if row and row[0]]
    if accounts:
        return accounts
    emails_query = (
        "SELECT DISTINCT account_email FROM emails ORDER BY account_email ASC"
    )
    try:
        with _open_readonly_connection(db_path) as conn:
            rows = conn.execute(emails_query).fetchall()
    except sqlite3.OperationalError:
        rows = []
    accounts = [str(row[0]) for row in rows if row and row[0]]
    if accounts:
        return accounts
    fallback_query = "SELECT DISTINCT account_id FROM events_v1 ORDER BY account_id ASC"
    try:
        with _open_readonly_connection(db_path) as conn:
            rows = conn.execute(fallback_query).fetchall()
    except sqlite3.OperationalError:
        return []
    return [str(row[0]) for row in rows if row and row[0]]


def _db_size_bytes(db_path: Path) -> int | None:
    try:
        return db_path.stat().st_size
    except OSError:
        return None


def _path_stat_token(path: Path) -> tuple[int | None, int | None]:
    try:
        stat_result = path.stat()
    except OSError:
        return None, None
    return int(stat_result.st_mtime_ns), int(stat_result.st_size)


def _db_change_token(db_path: Path) -> tuple[tuple[str, int | None, int | None], ...]:
    tokens: list[tuple[str, int | None, int | None]] = []
    for suffix in ("", "-wal", "-shm"):
        target = db_path if not suffix else db_path.with_name(db_path.name + suffix)
        mtime_ns, size_bytes = _path_stat_token(target)
        tokens.append((target.name, mtime_ns, size_bytes))
    return tuple(tokens)


def _decision_trace_payload(
    db_path: Path, email_id: int
) -> tuple[list[dict[str, object]], str]:
    cache_key = ("decision_trace", str(db_path), int(email_id))
    cached = _DECISION_TRACE_CACHE.get(cache_key)
    if cached is not None:
        return cached  # type: ignore[return-value]
    traces = load_latest_decision_traces(
        db_path=db_path, email_id=email_id, limit=10, read_only=True
    )
    payload = summaries_as_payload(traces)
    updated = datetime.now(timezone.utc).isoformat()
    _DECISION_TRACE_CACHE.set(cache_key, (payload, updated))
    return payload, updated


def _decision_trace_histogram(
    db_path: Path, *, limit: int = 1000
) -> tuple[list[dict[str, object]], str]:
    cache_key = ("decision_trace_hist", str(db_path), int(limit))
    cached = _DECISION_TRACE_HIST_CACHE.get(cache_key)
    if cached is not None:
        return cached  # type: ignore[return-value]
    counts: Counter[str] = Counter()
    try:
        with _open_readonly_connection(db_path) as conn:
            rows = conn.execute(
                """
                SELECT payload_json
                FROM events_v1
                WHERE event_type = ?
                ORDER BY ts_utc DESC
                LIMIT ?
                """,
                ("DECISION_TRACE_RECORDED", int(limit)),
            ).fetchall()
    except sqlite3.OperationalError:
        rows = []
    for (payload_json,) in rows:
        trace = from_canonical_json(payload_json)
        if not trace:
            continue
        for code in trace.explain_codes:
            counts[code] += 1
    histogram = [
        {"code": code, "count": int(count)}
        for code, count in sorted(counts.items(), key=lambda item: (-item[1], item[0]))
    ]
    updated = datetime.now(timezone.utc).isoformat()
    _DECISION_TRACE_HIST_CACHE.set(cache_key, (histogram, updated))
    return histogram, updated


def _get_or_create_csrf_token() -> str:
    token = session.get("csrf_token")
    if isinstance(token, str) and token:
        return token
    token = secrets.token_urlsafe(32)
    session["csrf_token"] = token
    return token


def _validate_csrf_token() -> bool:
    expected = session.get("csrf_token")
    if not isinstance(expected, str) or not expected:
        return False
    provided = request.form.get("csrf_token", "")
    if not provided:
        # Page scripts posting JSON (the Settings editor) send it as a header.
        headers = getattr(request, "headers", None)
        provided = headers.get("X-CSRF-Token", "") if headers is not None else ""
    # Bytes compare: hmac.compare_digest raises TypeError on non-ASCII str.
    return _secret_matches(provided, expected)


def _text_response(body: str, status_code: int) -> Response:
    if USING_FLASK_STUB:
        return Response(body, status_code=status_code)
    return Response(body, status=status_code)


def _request_remote_addr() -> str | None:
    try:
        remote_addr = request.remote_addr
    except Exception:
        return None
    if remote_addr is None:
        return None
    return str(remote_addr)


def _extract_forwarded_ip() -> str | None:
    try:
        forwarded = request.headers.get("X-Forwarded-For", "")
    except Exception:
        forwarded = ""
    if forwarded:
        first = str(forwarded).split(",", 1)[0].strip()
        if first:
            return first
    try:
        real_ip = request.headers.get("X-Real-IP", "")
    except Exception:
        real_ip = ""
    real_ip = str(real_ip).strip()
    return real_ip or None


def _trusted_forwarded_loopback_ip(
    remote_addr: str | None, bind_address: str
) -> str | None:
    forwarded_ip = _extract_forwarded_ip()
    if not forwarded_ip:
        return None
    try:
        forwarded = ipaddress.ip_address(forwarded_ip)
    except ValueError:
        return None
    if not forwarded.is_loopback:
        return None
    if _is_loopback(remote_addr):
        return str(forwarded)
    try:
        remote = ipaddress.ip_address(str(remote_addr or ""))
    except ValueError:
        return None
    if _is_loopback_bind(bind_address) and remote.is_private:
        return str(forwarded)
    return None


def _local_smoke_bypass_allowed(app: Flask, remote_addr: str | None) -> bool:
    if not bool(app.config.get("WEB_UI_ALLOW_LOCAL_SMOKE_BYPASS", False)):
        return False
    if _is_loopback(remote_addr):
        return True
    forwarded_loopback = _trusted_forwarded_loopback_ip(
        remote_addr,
        str(app.config.get("WEB_UI_BIND", "127.0.0.1")),
    )
    if forwarded_loopback:
        logger.info(
            "WEB_UI_LOCAL_SMOKE_BYPASS request_remote=%s forwarded_loopback=%s",
            remote_addr,
            forwarded_loopback,
        )
        return True
    return False


REMOTE_SESSION_MAX_AGE_SECONDS = 12 * 3600
_SESSION_TAG_FALLBACK_KEY = secrets.token_bytes(32)
# Fetched by page scripts or non-browser clients: answer 401, never a redirect.
_REMOTE_AUTH_NO_REDIRECT_PREFIXES = ("/api/", "/partial/")
_REMOTE_ACCESS_DISABLED_TEXT = (
    "Remote access to the LetterBot.ru web UI is disabled because no web "
    "password or API token is configured (placeholders such as CHANGE_ME do "
    "not count). On the Letterbot computer set password under [web_ui] in "
    "settings.ini (or the WEB_PASSWORD environment variable), or "
    "web_ui.api_token in config.yaml, then restart Letterbot. Local access on "
    "this computer (http://127.0.0.1) keeps working without a password."
)


class _LoginThrottle:
    """In-memory per-client backoff for failed remote logins.

    The first FREE_ATTEMPTS failures cost nothing; every further failure
    doubles the lockout from BASE_DELAY_SECONDS up to MAX_DELAY_SECONDS. State
    lives for the process lifetime and is bounded to MAX_TRACKED_CLIENTS.
    """

    FREE_ATTEMPTS = 3
    BASE_DELAY_SECONDS = 2.0
    MAX_DELAY_SECONDS = 300.0
    MAX_TRACKED_CLIENTS = 1024

    def __init__(self, clock: Callable[[], float] = time.monotonic) -> None:
        self._clock = clock
        self._lock = threading.Lock()
        # client -> (consecutive failures, locked until per clock)
        self._state: dict[str, tuple[int, float]] = {}

    def retry_after(self, client: str) -> int:
        """Seconds the client must still wait before the next attempt."""
        with self._lock:
            entry = self._state.get(client)
        if entry is None:
            return 0
        remaining = entry[1] - self._clock()
        return int(math.ceil(remaining)) if remaining > 0 else 0

    def record_failure(self, client: str) -> tuple[int, int]:
        """Count one failure; return (failures, lockout seconds)."""
        with self._lock:
            failures = self._state.get(client, (0, 0.0))[0] + 1
            over = failures - self.FREE_ATTEMPTS
            delay = 0.0
            if over > 0:
                delay = min(
                    self.MAX_DELAY_SECONDS,
                    self.BASE_DELAY_SECONDS * (2 ** min(over - 1, 16)),
                )
            if client not in self._state and len(self._state) >= self.MAX_TRACKED_CLIENTS:
                stalest = min(self._state, key=lambda key: self._state[key][1])
                del self._state[stalest]
            self._state[client] = (failures, self._clock() + delay)
        return failures, int(math.ceil(delay))

    def reset(self, client: str) -> None:
        with self._lock:
            self._state.pop(client, None)


def _secret_matches(provided: object, expected: str) -> bool:
    """Constant-time compare; non-str or empty values never match."""
    if not expected or not isinstance(provided, str) or not provided:
        return False
    return hmac.compare_digest(provided.encode("utf-8"), expected.encode("utf-8"))


def _usable_secret(value: object) -> str:
    """The configured secret, or "" for empty or shipped placeholder values."""
    secret = str(value or "")
    return "" if _is_default_weak_web_password(secret) else secret


def _remote_password(app: Flask) -> str:
    return _usable_secret(app.config.get("WEB_PASSWORD"))


def _remote_api_token(app: Flask) -> str:
    return _usable_secret(app.config.get("COCKPIT_API_TOKEN"))


def _remote_auth_configured(app: Flask) -> bool:
    return bool(_remote_password(app) or _remote_api_token(app))


def _credential_tag(app: Flask) -> str:
    """HMAC of the current network credentials under the app's secret key.

    A login session keeps the tag of the credentials it signed in with: once
    the dashboard password or API token changes (Settings page, or a restart
    with another value), every older session stops working. Keyed, so the
    cookie holds nothing that tests password guesses without the key.
    """
    key = app.secret_key
    key_bytes = key if isinstance(key, bytes) else str(key or "").encode("utf-8")
    if not key_bytes:
        # create_app always sets a key; never put an unkeyed password hash in a cookie.
        key_bytes = _SESSION_TAG_FALLBACK_KEY
    message = "\x00".join(
        ("letterbot-session-v1", _remote_password(app), _remote_api_token(app))
    )
    return hmac.new(key_bytes, message.encode("utf-8"), hashlib.sha256).hexdigest()


def _stamp_session_credentials(app: Flask) -> None:
    """Bind the caller's session to the credentials as they are now."""
    session["credential_tag"] = _credential_tag(app)


def _session_authenticated(app: Flask) -> bool:
    """True for a fresh login session made with the current credentials."""
    authenticated_at = session.get("authenticated_at")
    if session.get("authenticated") is not True or not isinstance(
        authenticated_at, (int, float)
    ):
        return False
    max_age = float(
        app.config.get(
            "WEB_UI_REMOTE_SESSION_MAX_AGE_SECONDS", REMOTE_SESSION_MAX_AGE_SECONDS
        )
    )
    if time.time() - float(authenticated_at) > max_age:
        return False
    return _secret_matches(session.get("credential_tag"), _credential_tag(app))


def _ensure_authenticated(app: Flask) -> bool:
    """True when the request carries a fresh login session or the API token.

    Only non-loopback requests are asked for this; loopback stays login-free.
    """
    if _session_authenticated(app):
        return True
    # Werkzeug EnvironHeaders is not a collections.abc.Mapping; the Flask stub
    # request has no headers at all.
    headers = getattr(request, "headers", None)
    header_token = headers.get("X-Api-Token") if headers is not None else None
    return _secret_matches(header_token, _remote_api_token(app))


def _render_login_page(
    app: Flask, *, next_target: str, error_message: str = ""
) -> str:
    return _render_template(
        app,
        "login.html",
        title="Sign in",
        auth_configured=_remote_auth_configured(app),
        disabled_text=_REMOTE_ACCESS_DISABLED_TEXT,
        error_message=error_message,
        next_target=next_target,
        csrf_token=_get_or_create_csrf_token(),
    )


def _remote_access_disabled_response(app: Flask, remote_addr: str | None) -> Response:
    # Logged loudly once per process; afterwards per request at DEBUG only.
    level = logging.DEBUG
    if not app.config.get("WEB_UI_REMOTE_AUTH_REFUSAL_LOGGED"):
        app.config["WEB_UI_REMOTE_AUTH_REFUSAL_LOGGED"] = True
        level = logging.WARNING
    logger.log(
        level,
        "WEB_UI_REMOTE_AUTH_NOT_CONFIGURED refused remote=%s path=%s: "
        "set web_ui password or api_token to allow LAN access",
        remote_addr,
        request.path,
    )
    return _text_response(_render_login_page(app, next_target="/"), 403)


def _remote_auth_denial(app: Flask, remote_addr: str | None) -> Response | None:
    """Gate one non-loopback request; None lets it through."""
    if not _remote_auth_configured(app):
        return _remote_access_disabled_response(app, remote_addr)
    if request.endpoint == "login" or _ensure_authenticated(app):
        return None
    path = str(request.path or "/")
    if request.method == "GET" and not path.startswith(
        _REMOTE_AUTH_NO_REDIRECT_PREFIXES
    ):
        raw_query = getattr(request, "query_string", b"") or b""
        query = raw_query.decode("utf-8", "replace") if raw_query else ""
        return redirect(url_for("login", next=f"{path}?{query}" if query else path))
    return _text_response(
        "Unauthorized: sign in at /login or send the X-Api-Token header", 401
    )


def _handle_remote_login(app: Flask, remote_addr: str | None, target: str) -> Response:
    throttle: _LoginThrottle = app.config["WEB_UI_LOGIN_THROTTLE"]
    client = remote_addr or "unknown"
    retry_after = throttle.retry_after(client)
    if retry_after > 0:
        logger.warning(
            "WEB_UI_LOGIN_THROTTLED remote=%s retry_after_s=%d", client, retry_after
        )
        response = _text_response(
            _render_login_page(
                app,
                next_target=target,
                error_message=(
                    f"Too many failed attempts. Try again in {retry_after} seconds."
                ),
            ),
            429,
        )
        if not USING_FLASK_STUB:
            response.headers["Retry-After"] = str(retry_after)
        return response
    if not _validate_csrf_token():
        logger.warning("WEB_UI_LOGIN_CSRF_REJECTED remote=%s", client)
        return _text_response("Forbidden: invalid CSRF token", 403)
    provided = request.form.get("password", "")
    if _secret_matches(provided, _remote_password(app)) or _secret_matches(
        provided, _remote_api_token(app)
    ):
        throttle.reset(client)
        session.clear()
        session["authenticated"] = True
        session["authenticated_at"] = time.time()
        _stamp_session_credentials(app)
        logger.info("WEB_UI_LOGIN_OK remote=%s", client)
        return redirect(target)
    failures, lockout_seconds = throttle.record_failure(client)
    logger.warning(
        "WEB_UI_LOGIN_FAILED remote=%s failures=%d lockout_s=%d",
        client,
        failures,
        lockout_seconds,
    )
    return _text_response(
        _render_login_page(
            app, next_target=target, error_message="Wrong password or token."
        ),
        401,
    )


def _is_loopback(remote_addr: str | None) -> bool:
    if not remote_addr:
        return True
    try:
        return ipaddress.ip_address(remote_addr).is_loopback
    except ValueError:
        return False


def _cockpit_token_ok(token: str | None, expected: str) -> bool:
    return _secret_matches(token, expected)


def _parse_cidrs(values: Iterable[str]) -> list[ipaddress._BaseNetwork]:
    networks: list[ipaddress._BaseNetwork] = []
    for raw in values:
        if not raw:
            continue
        try:
            networks.append(ipaddress.ip_network(str(raw), strict=False))
        except ValueError:
            logger.warning("Invalid CIDR in web_ui.allow_cidrs: %s", raw)
    return networks


def _ip_allowed(
    remote_addr: str | None, allow_cidrs: Iterable[ipaddress._BaseNetwork]
) -> bool:
    if _is_loopback(remote_addr):
        return True
    if not remote_addr:
        return False
    try:
        address = ipaddress.ip_address(remote_addr)
    except ValueError:
        return False
    for network in allow_cidrs:
        if address in network:
            return True
    return False


def _is_loopback_bind(bind: str) -> bool:
    if not bind:
        return False
    if bind.lower() == "localhost":
        return True
    try:
        return ipaddress.ip_address(bind).is_loopback
    except ValueError:
        return False


_LOOPBACK_HOST_NAMES = frozenset({"localhost", "127.0.0.1", "::1"})
_WILDCARD_BIND_HOSTS = frozenset({"", "0.0.0.0", "::"})
_LAN_HOST_NAMES_REFRESH_SECONDS = 60.0


def _split_host_header(raw: str) -> tuple[str, str | None] | None:
    """Split a Host header into (lowercase hostname, port); None if malformed."""
    value = str(raw or "").strip().lower()
    if not value:
        return None
    if value.startswith("["):
        host, closed, rest = value[1:].partition("]")
        if not closed or not host:
            return None
        if not rest:
            return host, None
        if rest.startswith(":") and len(rest) > 1:
            return host, rest[1:]
        return None
    host, has_port, port = value.partition(":")
    if not host or ":" in port or (has_port and not port):
        return None
    return host, (port if has_port else None)


def _lan_host_names() -> frozenset[str]:
    """This machine's LAN addresses and hostname, for the LAN-mode Host allowlist."""
    names: set[str] = set()
    try:
        primary = get_primary_ipv4()
    except Exception as exc:
        logger.warning("WEB_UI_LAN_HOSTS_PRIMARY_FAILED error=%s", exc)
        primary = None
    if primary:
        names.add(str(primary).lower())
    try:
        hostname = socket.gethostname()
        names.add(hostname.lower())
        for info in socket.getaddrinfo(hostname, None):
            names.add(str(info[4][0]).split("%", 1)[0].lower())
    except OSError as exc:
        logger.warning("WEB_UI_LAN_HOSTS_RESOLVE_FAILED error=%s", exc)
    names.discard("")
    return frozenset(names)


def _lan_host_allowed(app: Flask, hostname: str) -> bool:
    now = time.monotonic()
    cached = app.config.get("WEB_UI_LAN_HOST_NAMES")
    if isinstance(cached, tuple):
        computed_at, names = cached
        if hostname in names:
            return True
        # A miss re-reads the addresses (DHCP may change them), at most once a minute.
        if now - computed_at < _LAN_HOST_NAMES_REFRESH_SECONDS:
            return False
    names = _lan_host_names()
    app.config["WEB_UI_LAN_HOST_NAMES"] = (now, names)
    return hostname in names


def _host_header_allowed(app: Flask) -> bool:
    """DNS-rebinding guard: answer only Host names this server is reachable as."""
    if USING_FLASK_STUB:
        return True
    parsed = _split_host_header(request.host)
    if parsed is None:
        return False
    hostname, port = parsed
    if port is not None:
        allowed_ports = {str(app.config.get("WEB_UI_PORT") or "")}
        server_port = str(request.environ.get("SERVER_PORT") or "")
        if server_port:
            allowed_ports.add(server_port)
        if port not in allowed_ports:
            return False
    if hostname in _LOOPBACK_HOST_NAMES:
        return True
    bind = str(app.config.get("WEB_UI_BIND") or "").strip().lower().strip("[]")
    if bind not in _WILDCARD_BIND_HOSTS and hostname == bind:
        return True
    if not app.config.get("WEB_UI_ALLOWED_CIDRS"):
        return False
    return _lan_host_allowed(app, hostname)


def _resolve_yaml_config_path(
    config_path: Path | None, config_dir: Path
) -> Path | None:
    if config_path is not None:
        return config_path
    resolved = resolve_config_paths(config_dir)
    if resolved.yaml_path is not None:
        return resolved.yaml_path
    return None


def _scrub_pii_line(line: str) -> str:
    cleaned = WEB_EMAIL_PATTERN.sub("[redacted]", line)
    return cleaned[:200]


def _tail_lines(path: Path, *, limit: int = 50) -> list[str]:
    if limit <= 0:
        return []
    try:
        with path.open("r", encoding="utf-8", errors="replace") as handle:
            return list(deque(handle, maxlen=limit))
    except OSError:
        return []


def _decision_trace_health_payload(
    db_path: Path,
    *,
    limit: int = 300,
    account_emails: Iterable[str] | None = None,
) -> dict[str, object]:
    emitter = get_default_decision_trace_emitter()
    snapshot = emitter.snapshot()
    delivered_ids: list[int] = []
    traces_found: set[int] = set()
    account_clause, account_params = _scoped_in_clause("account_id", account_emails)
    try:
        with _open_readonly_connection(db_path) as conn:
            rows = conn.execute(
                """
                SELECT email_id
                FROM events_v1
                WHERE event_type = ?
                  AND email_id IS NOT NULL
                """
                + account_clause
                + """
                ORDER BY ts_utc DESC
                LIMIT ?
                """,
                (EventType.TELEGRAM_DELIVERED.value, *account_params, int(limit)),
            ).fetchall()
            delivered_ids = [int(row[0]) for row in rows if row and row[0] is not None]
            if delivered_ids:
                placeholders = ", ".join(["?"] * len(delivered_ids))
                trace_rows = conn.execute(
                    f"""
                    SELECT DISTINCT email_id
                    FROM events_v1
                    WHERE event_type = ?
                      AND email_id IN ({placeholders})
                      {account_clause}
                    """,
                    [
                        EventType.DECISION_TRACE_RECORDED.value,
                        *delivered_ids,
                        *account_params,
                    ],
                ).fetchall()
                traces_found = {
                    int(row[0]) for row in trace_rows if row and row[0] is not None
                }
    except sqlite3.OperationalError:
        delivered_ids = []
        traces_found = set()
    delivered_total = len(set(delivered_ids))
    traced_total = len(traces_found)
    trace_coverage = traced_total / delivered_total if delivered_total else None
    log_path = Path(
        snapshot.get("drop_log_path") or "logs/decision_trace_failures.ndjson"
    )
    tail_lines = _tail_lines(log_path, limit=50)
    tail_payload = [_scrub_pii_line(line) for line in tail_lines if line]
    return {
        "snapshot": snapshot,
        "trace_coverage": trace_coverage,
        "trace_coverage_sample": {
            "delivered": delivered_total,
            "traced": traced_total,
        },
        "drop_log_tail": tail_payload,
    }


def create_app(
    *,
    db_path: Path,
    password: str,
    secret_key: str,
    title: str = "Observability Console",
    attention_cost_per_hour: float = 0.0,
    allow_pii: bool | None = None,
    api_token: str = "",
    allow_cidrs: Iterable[str] | None = None,
    config_dir: Path | None = None,
    config_path: Path | None = None,
    log_path: Path | None = None,
    dist_root: Path | None = None,
    web_ui_bind: str = "127.0.0.1",
    web_ui_port: int = 8080,
    allow_local_smoke_bypass: bool = False,
    support_settings: SupportSettings | None = None,
) -> Flask:
    app = Flask(
        __name__,
        template_folder=str(Path(__file__).parent / "templates"),
        static_folder=str(Path(__file__).parent / "static"),
    )
    app.config["DB_PATH"] = Path(db_path)
    app.config["WEB_PASSWORD"] = password
    app.config["APP_TITLE"] = title
    app.config["ATTENTION_COST_PER_HOUR"] = max(0.0, float(attention_cost_per_hour))
    resolved_allow_pii = allow_pii
    if resolved_allow_pii is None:
        resolved_allow_pii = str(
            os.getenv("WEB_OBSERVABILITY_ALLOW_PII", "0")
        ).lower() in {
            "1",
            "true",
            "yes",
            "on",
        }
    app.config["WEB_OBSERVABILITY_ALLOW_PII"] = bool(resolved_allow_pii)
    env_token = str(os.getenv("WEB_OBSERVABILITY_TOKEN", "")).strip()
    app.config["COCKPIT_API_TOKEN"] = env_token or str(api_token or "").strip()
    app.secret_key = secret_key
    app.config["SESSION_COOKIE_HTTPONLY"] = True
    app.config["SESSION_COOKIE_SAMESITE"] = "Lax"
    allowed_networks = _parse_cidrs(allow_cidrs or [])
    app.config["WEB_UI_ALLOWED_CIDRS"] = allowed_networks
    app.config["WEB_UI_LOGIN_THROTTLE"] = _LoginThrottle()
    app.config["WEB_UI_REMOTE_SESSION_MAX_AGE_SECONDS"] = REMOTE_SESSION_MAX_AGE_SECONDS
    if allowed_networks and not _remote_auth_configured(app):
        logger.warning(
            "WEB_UI_REMOTE_AUTH_NOT_CONFIGURED allow_cidrs=%d: LAN requests get 403 "
            "until a non-placeholder web_ui password or api_token is set",
            len(allowed_networks),
        )
    app.config["WEB_UI_STARTED_AT"] = time.monotonic()
    app.config["DOCTOR_EXPORT_LAST_TS"] = {}
    app.config["DOCTOR_EXPORT_COOLDOWN_SECONDS"] = 60
    app.config["DOCTOR_CONFIG_PATH"] = (
        Path(config_path) if config_path else Path("config.yaml")
    )
    app.config["DOCTOR_LOG_PATH"] = Path(log_path) if log_path else Path("mailbot.log")
    app.config["DOCTOR_DIST_ROOT"] = Path(dist_root) if dist_root else Path.cwd()
    app.config["WEB_UI_BIND"] = str(web_ui_bind)
    app.config["WEB_UI_PORT"] = int(web_ui_port)
    app.config["WEB_UI_ALLOW_LOCAL_SMOKE_BYPASS"] = bool(allow_local_smoke_bypass)
    ui_locale = DEFAULT_LOCALE
    if config_dir is not None:
        try:
            parser = configparser.ConfigParser()
            parser.read(
                [
                    str(Path(config_dir) / "settings.ini"),
                    str(Path(config_dir) / "config.ini"),
                ],
                encoding="utf-8-sig",
            )
            ui_locale = get_locale(parser)
        except Exception:
            ui_locale = DEFAULT_LOCALE
    app.config["UI_LOCALE"] = str(ui_locale or DEFAULT_LOCALE)
    app.config["ANALYTICS_FACTORY"] = lambda: KnowledgeAnalytics(
        app.config["DB_PATH"], read_only=True
    )
    resolved_support_settings = support_settings or SupportSettings(
        enabled=False,
        show_in_nav=False,
        methods=[],
    )
    app.config["SUPPORT_SETTINGS"] = resolved_support_settings
    app.config["DONATE_ENABLED"] = bool(resolved_support_settings.enabled)
    app.config["HOMEPAGE_DONATE"] = _homepage_donate_context()

    @app.before_request
    def _guard_request():
        # Before the loopback smoke bypass: a rebinding page talks from loopback.
        if not _host_header_allowed(app):
            logger.warning(
                "WEB_UI_HOST_REJECTED host=%r path=%s",
                str(request.host)[:100],
                request.path,
            )
            return _text_response("Bad Request: unexpected Host header", 400)
        remote_addr = _request_remote_addr()
        if _local_smoke_bypass_allowed(app, remote_addr):
            return None
        if not _ip_allowed(remote_addr, app.config.get("WEB_UI_ALLOWED_CIDRS", [])):
            return Response("Forbidden", status=403)
        cockpit_endpoints = {
            "api_cockpit_calibration",
            "api_cockpit_decision_trace_health",
        }
        if request.endpoint in cockpit_endpoints:
            # Werkzeug EnvironHeaders is not a collections.abc.Mapping, so no
            # isinstance check; the Flask stub request has no headers at all.
            headers = getattr(request, "headers", None)
            header_token = headers.get("X-Api-Token") if headers is not None else None
            token = header_token or request.args.get("token")
            if not _cockpit_token_ok(token, _remote_api_token(app)):
                return Response("Forbidden", status=403)
            return None
        if request.endpoint == "static" or request.path.startswith("/static"):
            return None
        # Loopback stays login-free; every other client must authenticate.
        if not _is_loopback(remote_addr):
            denial = _remote_auth_denial(app, remote_addr)
            if denial is not None:
                return denial
        if request.endpoint == "login":
            # The login form checks its own CSRF token.
            return None
        if request.method == "POST" and not _validate_csrf_token():
            return _text_response("Forbidden: invalid CSRF token", 403)
        return None

    if not USING_FLASK_STUB:
        # Every response, including guard rejections, static files and 404s.
        app.after_request(_apply_security_headers)

        @app.errorhandler(404)
        def not_found(_error):
            # The access guard has already run. The requested address is never
            # echoed back into the page (no reflected input).
            if request.path.startswith("/api/"):
                response = jsonify({"error": "not found"})
                response.status_code = 404
                return response
            return (
                _render_template(
                    app,
                    "not_found.html",
                    title=app.config["APP_TITLE"],
                    page_title="Page not found",
                ),
                404,
            )

    @app.route("/login", methods=["GET", "POST"])
    def login():
        next_raw = request.form.get("next") if request.method == "POST" else None
        target = _resolve_login_next_target(next_raw or request.args.get("next"))
        remote_addr = _request_remote_addr()
        if (
            _is_loopback(remote_addr)
            or _local_smoke_bypass_allowed(app, remote_addr)
            or _ensure_authenticated(app)
        ):
            return redirect(target)
        if request.method == "POST":
            return _handle_remote_login(app, remote_addr, target)
        return _render_login_page(app, next_target=target)

    @app.route("/doctor", methods=["GET"])
    def doctor() -> str:
        dist_root = Path(app.config["DOCTOR_DIST_ROOT"])
        manifest_path = dist_root / "manifest.sha256.json"
        if not manifest_path.exists():
            manifest_status = "NO_MANIFEST"
        else:
            from mailbot_v26.integrity import verify_shipped_files

            try:
                ok = not verify_shipped_files(dist_root, manifest_path)
            except Exception as exc:
                logger.warning("doctor_manifest_check_failed error=%s", exc)
                ok = False
            manifest_status = "OK" if ok else "MODIFIED"
        return _render_template(
            app,
            "doctor.html",
            title=app.config["APP_TITLE"],
            page_title="One-click Doctor",
            app_version=get_version(),
            manifest_status=manifest_status,
            log_path=str(app.config["DOCTOR_LOG_PATH"]),
            csrf_token=_get_or_create_csrf_token(),
        )

    @app.route("/support", methods=["GET"])
    def support() -> str:
        support_settings = app.config.get("SUPPORT_SETTINGS")
        if (
            not isinstance(support_settings, SupportSettings)
            or not support_settings.enabled
        ):
            if USING_FLASK_STUB:
                return _text_response("Not Found", 404)
            # Same in-app 404 page (with navigation) as any unknown address.
            return not_found(None)
        return _render_template(
            app,
            "support.html",
            title=app.config["APP_TITLE"],
            page_title="Support",
            support_methods=support_settings.methods,
            support_text=support_settings.text,
            hide_limit=True,
            dashboard_vars=None,
            pii_allowed=False,
            share_url="",
        )

    @app.route("/doctor/export", methods=["POST"])
    def doctor_export() -> Response:
        user_key = str(session.get("auth_user") or _request_remote_addr() or "local")
        now_monotonic = time.monotonic()
        last_by_user = app.config["DOCTOR_EXPORT_LAST_TS"]
        assert isinstance(last_by_user, dict)
        cooldown = int(app.config.get("DOCTOR_EXPORT_COOLDOWN_SECONDS", 60))
        previous = float(last_by_user.get(user_key, 0.0) or 0.0)
        if previous and now_monotonic - previous < cooldown:
            wait_seconds = max(1, int(cooldown - (now_monotonic - previous)))
            return Response(
                f"Too many exports. Retry in {wait_seconds}s.",
                status=429,
            )
        last_by_user[user_key] = now_monotonic
        app.config["DOCTOR_EXPORT_LAST_TS"] = last_by_user

        payload = build_diagnostics_zip(
            Path(app.config["DOCTOR_CONFIG_PATH"]),
            Path(app.config["DOCTOR_LOG_PATH"]),
            Path(app.config["DB_PATH"]),
            Path(app.config["DOCTOR_DIST_ROOT"]),
            web_ui_bind=str(app.config["WEB_UI_BIND"]),
            web_ui_port=int(app.config["WEB_UI_PORT"]),
            uptime_seconds=int(now_monotonic - float(app.config["WEB_UI_STARTED_AT"])),
        )
        headers = {
            "Content-Type": "application/zip",
            "Content-Disposition": 'attachment; filename="diagnostics.zip"',
            "Cache-Control": "no-store",
        }
        if USING_FLASK_STUB:
            return Response(payload, status_code=200, headers=headers)
        return Response(payload, status=200, headers=headers)

    @app.route("/")
    def index():
        dashboard_vars = _dashboard_vars()
        accounts = _available_accounts(app.config["DB_PATH"])
        default_account = accounts[0] if accounts else None

        account_email = (request.args.get("account_email") or "").strip()
        if not account_email and dashboard_vars.account_emails:
            account_email = dashboard_vars.account_emails[0]
        if not account_email:
            account_email = default_account or ""
        account_emails = dashboard_vars.account_emails or (
            [] if not account_email else [account_email]
        )
        if account_email and account_email not in account_emails:
            account_emails.append(account_email)
        account_emails = sorted({email for email in account_emails if email})
        window_days = dashboard_vars.window_days or 7
        lane = _parse_lane(request.args.get("lane"))
        reveal_pii = bool(app.config.get("WEB_OBSERVABILITY_ALLOW_PII")) and bool(
            dashboard_vars.pii
        )
        mode = _resolve_cockpit_mode(request, session)
        include_engineer = mode == "engineer"

        analytics = _analytics()
        cache_key = (
            "cockpit",
            str(app.config["DB_PATH"]),
            _db_change_token(app.config["DB_PATH"]),
            tuple(account_emails),
            window_days,
            bool(reveal_pii),
            bool(include_engineer),
        )
        summary = _COCKPIT_CACHE.get(cache_key)
        if summary is None:
            try:
                summary = analytics.cockpit_summary(
                    account_emails=account_emails,
                    window_days=window_days,
                    allow_pii=reveal_pii,
                    include_engineer=include_engineer,
                    activity_limit=15,
                )
            except Exception as exc:
                logger.warning("cockpit_summary_failed", extra={"error": str(exc)})
                summary = {}
            _COCKPIT_CACHE.set(cache_key, summary)

        summary = summary if isinstance(summary, Mapping) else {}
        status_strip = _status_strip_view(
            summary.get("status_strip") if isinstance(summary, Mapping) else None,
            now_ts=time.time(),
        )
        activity_cache_key = (
            "lane_activity",
            str(app.config["DB_PATH"]),
            _db_change_token(app.config["DB_PATH"]),
            tuple(account_emails),
            window_days,
            lane,
            dashboard_vars.limit,
            bool(reveal_pii),
        )
        cached_activity = _COCKPIT_CACHE.get(activity_cache_key)
        if cached_activity is None:
            if account_emails and hasattr(analytics, "lane_activity_rows"):
                try:
                    cached_activity = analytics.lane_activity_rows(
                        account_email=account_emails[0],
                        account_emails=account_emails,
                        window_days=window_days,
                        limit=dashboard_vars.limit,
                        lane=lane,
                        reveal_pii=reveal_pii,
                    )
                except Exception as exc:
                    logger.warning("cockpit_lane_activity_failed", extra={"error": str(exc)})
                    cached_activity = []
            else:
                cached_activity = (
                    summary.get("recent_activity")
                    if isinstance(summary, Mapping)
                    else []
                )
            _COCKPIT_CACHE.set(activity_cache_key, cached_activity)
        activity_rows = _build_activity_table_rows(
            cached_activity if isinstance(cached_activity, list) else []
        )
        lane_counts: dict[str, int] = {key: 0 for key in LANE_KEYS}
        if account_emails and hasattr(analytics, "lane_counts"):
            lane_cache_key = (
                "lane_counts",
                str(app.config["DB_PATH"]),
                _db_change_token(app.config["DB_PATH"]),
                tuple(account_emails),
                window_days,
            )
            cached_counts = _COCKPIT_CACHE.get(lane_cache_key)
            if isinstance(cached_counts, Mapping):
                lane_counts = {
                    key: int(cached_counts.get(key) or 0) for key in LANE_KEYS
                }
            else:
                try:
                    lane_counts = analytics.lane_counts(
                        account_email=account_emails[0],
                        account_emails=account_emails,
                        window_days=window_days,
                    )
                except Exception as exc:
                    logger.warning("cockpit_lane_counts_failed", extra={"error": str(exc)})
                    lane_counts = {key: 0 for key in LANE_KEYS}
                _COCKPIT_CACHE.set(lane_cache_key, lane_counts)
        digest_today = (
            summary.get("today_digest") if isinstance(summary, Mapping) else {}
        )
        digest_week = summary.get("week_digest") if isinstance(summary, Mapping) else {}
        today_source = digest_today.get("items", []) if lane == "all" else []
        week_source = digest_week.get("items", []) if lane == "all" else []
        today_items = _summarize_digest_rows(today_source)
        week_items = _summarize_digest_rows(week_source)
        golden_signals = _golden_signals_view(
            summary.get("golden_signals") if isinstance(summary, Mapping) else {}
        )
        engineer_payload = (
            summary.get("engineer") if isinstance(summary, Mapping) else {}
        )
        engineer_slowest = _engineer_slowest_view(
            engineer_payload.get("slow_spans", [])
            if isinstance(engineer_payload, Mapping)
            else []
        )
        engineer_errors = _engineer_errors_view(
            engineer_payload.get("recent_errors", [])
            if isinstance(engineer_payload, Mapping)
            else []
        )
        latency_distribution = _latency_distribution_view(
            engineer_payload.get("latency_distribution", [])
            if isinstance(engineer_payload, Mapping)
            else []
        )
        open_commitments = 0
        commitments_url = None
        if account_emails and hasattr(analytics, "commitment_status_counts"):
            commitments_cache_key = (
                "commitments_open",
                str(app.config["DB_PATH"]),
                tuple(account_emails),
            )
            cached_counts = _COMMITMENTS_COUNT_CACHE.get(commitments_cache_key)
            if cached_counts is None:
                cached_counts = analytics.commitment_status_counts(
                    account_email=account_emails[0],
                    account_emails=account_emails,
                )
                _COMMITMENTS_COUNT_CACHE.set(commitments_cache_key, cached_counts)
            if isinstance(cached_counts, Mapping):
                open_commitments = int(cached_counts.get("pending") or 0)
            commitments_params = {}
            if account_emails:
                commitments_params["account_emails"] = ",".join(account_emails)
            commitments_params["window_days"] = str(window_days)
            commitments_params["status"] = "open"
            if reveal_pii:
                commitments_params["pii"] = "1"
            if mode:
                commitments_params["mode"] = mode
            commitments_url = url_for("commitments", **commitments_params)

        scope_hint = None
        if account_email and "@" in account_email and not account_email.startswith("["):
            scope_hint = f"{account_email} • last {window_days} days"

        def _mode_link(target: str) -> str:
            params = {k: v for k, v in request.args.items()}
            if "account_emails" not in params and account_emails:
                params["account_emails"] = ",".join(account_emails)
            if "window_days" not in params:
                params["window_days"] = str(window_days)
            if reveal_pii and "pii" not in params:
                params["pii"] = "1"
            if "lane" not in params:
                params["lane"] = lane
            params["mode"] = target
            return url_for("index", **params)

        lane_params: dict[str, str] = {}
        if account_emails:
            lane_params["account_emails"] = ",".join(account_emails)
        if window_days:
            lane_params["window_days"] = str(window_days)
        if dashboard_vars.limit:
            lane_params["limit"] = str(dashboard_vars.limit)
        if reveal_pii:
            lane_params["pii"] = "1"
        if mode:
            lane_params["mode"] = mode

        share_params = dict(lane_params)
        share_params["lane"] = lane
        share_url = url_for("index", **share_params)
        lane_pills = _build_lane_pills(
            selected_lane=lane,
            counts=lane_counts,
            base_params=lane_params,
            endpoint="index",
        )
        quality_summary = _home_quality_summary(
            analytics=analytics,
            db_path=app.config["DB_PATH"],
            account_email=account_email,
            account_emails=account_emails,
            window_days=window_days,
        )
        dashboard_preview = _dashboard_payload()
        dashboard_preview_meta = (
            dashboard_preview.get("meta")
            if isinstance(dashboard_preview, Mapping)
            else {}
        )
        dashboard_preview_meta = (
            dashboard_preview_meta if isinstance(dashboard_preview_meta, Mapping) else {}
        )
        dashboard_preview_events = (
            list(dashboard_preview.get("recent_events") or [])[:5]
            if isinstance(dashboard_preview, Mapping)
            else []
        )
        events_section = dashboard_preview_meta.get("sections", {})
        events_entry = (
            events_section.get("events")
            if isinstance(events_section, Mapping)
            else {}
        )
        events_entry = events_entry if isinstance(events_entry, Mapping) else {}
        if dashboard_preview_events:
            dashboard_preview_events_empty = ""
        else:
            events_status = str(events_entry.get("status") or "").strip()
            events_detail = str(events_entry.get("detail") or events_status).strip()
            if events_status and events_status != "ok":
                dashboard_preview_events_empty = f"Unavailable: {events_detail}"
            else:
                dashboard_preview_events_empty = "No recent events yet."

        return _render_template(
            app,
            "cockpit.html",
            title=app.config["APP_TITLE"],
            page_title="",
            scope_hint=scope_hint,
            dashboard_vars=dashboard_vars,
            account_email=account_email,
            account_emails_value=",".join(account_emails),
            window_days=window_days,
            status_strip=status_strip,
            golden_signals=golden_signals,
            activity_rows=activity_rows,
            lane=lane,
            lane_pills=lane_pills,
            digest_today=today_items,
            digest_today_counts=digest_today.get("counts", []),
            digest_week=week_items,
            digest_week_counts=digest_week.get("counts", []),
            pii_allowed=bool(app.config.get("WEB_OBSERVABILITY_ALLOW_PII")),
            pii_enabled=reveal_pii,
            cockpit_mode=mode,
            mode_basic_url=_mode_link("basic"),
            mode_engineer_url=_mode_link("engineer"),
            engineer_mode=include_engineer,
            engineer_slowest=engineer_slowest,
            engineer_errors=engineer_errors,
            latency_distribution=latency_distribution,
            open_commitments=open_commitments,
            commitments_url=commitments_url,
            quality_summary=quality_summary,
            dashboard_preview=dashboard_preview,
            dashboard_preview_events=dashboard_preview_events,
            dashboard_preview_updated=_dashboard_updated_label(
                dashboard_preview_meta.get("generated_at")
            ),
            dashboard_preview_detail=_dashboard_meta_summary(dashboard_preview_meta),
            dashboard_preview_events_empty=dashboard_preview_events_empty,
            support_methods=app.config["SUPPORT_SETTINGS"].methods[:1],
            hide_limit=True,
            status_refresh_ms=STATUS_STRIP_REFRESH_MS,
            dashboard_refresh_ms=DASHBOARD_REFRESH_MS,
            share_url=share_url,
        )

    @app.route("/cockpit")
    def cockpit_redirect():
        return redirect(url_for("index"))

    @app.route("/dashboard")
    def dashboard_page():
        return index()

    @app.route("/l")
    def legacy_home_redirect():
        return redirect(url_for("index"))

    @app.route("/archive")
    def archive():
        dashboard_vars = _dashboard_vars()
        account_emails = _resolve_account_scope(dashboard_vars)
        window_raw = request.args.get("window_days")
        if window_raw is None and dashboard_vars.window_days:
            window_raw = str(dashboard_vars.window_days)
        window_days, window_error = _parse_window_days(
            window_raw, default=7, allowed=ALLOWED_ARCHIVE_WINDOWS
        )
        sender_filter = (request.args.get("sender") or "").strip()
        priority_filter = str(request.args.get("priority") or "").strip().lower()
        if priority_filter not in ARCHIVE_PRIORITY_FILTERS:
            priority_filter = ""
        doc_kind_filter = str(request.args.get("doc_kind") or "").strip().lower()
        if doc_kind_filter not in ARCHIVE_DOC_KINDS:
            doc_kind_filter = ""
        confidence_band = str(request.args.get("confidence_band") or "").strip().lower()
        if confidence_band not in ARCHIVE_CONFIDENCE_FILTERS:
            confidence_band = ""
        page = _parse_page(request.args.get("page"), default=1)
        raw_message_id = (request.args.get("message_id") or "").strip()
        selected_message_id = int(raw_message_id) if raw_message_id.isdigit() else None
        reveal_pii = bool(app.config.get("WEB_OBSERVABILITY_ALLOW_PII")) and bool(
            dashboard_vars.pii
        )
        mode = _resolve_cockpit_mode(request, session)
        error_message = window_error
        archive_payload: dict[str, object] = {"items": [], "total": 0, "page": 1, "pages": 1}
        if account_emails and window_days:
            cache_key = (
                "archive_interpretation",
                str(app.config["DB_PATH"]),
                tuple(account_emails),
                window_days,
                sender_filter.lower(),
                priority_filter,
                doc_kind_filter,
                confidence_band,
                page,
                bool(reveal_pii),
                int(time.time()) // 15,
            )
            cached_payload = _COCKPIT_CACHE.get(cache_key)
            if isinstance(cached_payload, Mapping):
                archive_payload = dict(cached_payload)
            else:
                archive_payload = _archive_api_payload(
                    account_emails=account_emails,
                    window_days=window_days,
                    sender_filter=sender_filter,
                    priority_filter=priority_filter,
                    doc_kind_filter=doc_kind_filter,
                    confidence_band=confidence_band,
                    page=page,
                    per_page=ARCHIVE_PAGE_SIZE,
                )
                _COCKPIT_CACHE.set(cache_key, archive_payload)
        else:
            error_message = error_message or "Select an account to view the archive."

        rows = archive_payload.get("items") if isinstance(archive_payload, Mapping) else []
        if not isinstance(rows, list):
            rows = []
        total_count = int(archive_payload.get("total") or 0) if isinstance(archive_payload, Mapping) else 0
        page = int(archive_payload.get("page") or page) if isinstance(archive_payload, Mapping) else page
        total_pages = int(archive_payload.get("pages") or 1) if isinstance(archive_payload, Mapping) else 1

        def _base_params() -> dict[str, str]:
            params: dict[str, str] = {}
            if account_emails:
                params["account_emails"] = ",".join(account_emails)
            if window_days:
                params["window_days"] = str(window_days)
            if sender_filter:
                params["sender"] = sender_filter
            if priority_filter:
                params["priority"] = priority_filter
            if doc_kind_filter:
                params["doc_kind"] = doc_kind_filter
            if confidence_band:
                params["confidence_band"] = confidence_band
            if reveal_pii:
                params["pii"] = "1"
            if mode:
                params["mode"] = mode
            return params

        base_params = _base_params()

        prev_url = None
        if page > 1:
            prev_params = dict(base_params)
            prev_params["page"] = str(page - 1)
            prev_url = url_for("archive", **prev_params)
        next_url = None
        if page < total_pages:
            next_params = dict(base_params)
            next_params["page"] = str(page + 1)
            next_url = url_for("archive", **next_params)

        formatted_rows = []
        for row in rows:
            if not isinstance(row, Mapping):
                continue
            detail_params = dict(base_params)
            detail_params["page"] = str(page)
            detail_params["message_id"] = str(int(row.get("message_id") or 0))
            formatted_rows.append({**row, "detail_url": url_for("archive", **detail_params)})

        active_filters: list[str] = []
        if sender_filter:
            active_filters.append(f"Sender: {sender_filter}")
        if priority_filter:
            active_filters.append(f"Priority: {priority_filter}")
        if doc_kind_filter:
            active_filters.append(f"Doc kind: {doc_kind_filter}")
        if confidence_band:
            active_filters.append(f"Confidence: {confidence_band}")

        selected_detail = None
        if selected_message_id:
            selected_detail = _archive_detail_payload(
                account_emails=account_emails,
                message_id=selected_message_id,
            )
            if selected_detail is None:
                error_message = error_message or "Interpretation not found for this message."

        return _render_template(
            app,
            "archive.html",
            title=app.config["APP_TITLE"],
            page_title="Email Archive",
            dashboard_vars=dashboard_vars,
            account_emails=account_emails,
            window_days=window_days or 7,
            sender_filter=sender_filter,
            priority_filter=priority_filter,
            doc_kind_filter=doc_kind_filter,
            confidence_band=confidence_band,
            page=page,
            total_pages=total_pages,
            total_count=total_count,
            page_size=ARCHIVE_PAGE_SIZE,
            archive_rows=formatted_rows,
            selected_detail=selected_detail,
            prev_url=prev_url,
            next_url=next_url,
            active_filters=active_filters,
            window_options=_build_archive_window_options(window_days or 7),
            pii_allowed=bool(app.config.get("WEB_OBSERVABILITY_ALLOW_PII")),
            pii_enabled=reveal_pii,
            # The archive ignores the mode; it only carries it through links.
            cockpit_mode=mode,
            error=error_message,
            hide_limit=True,
            share_url=url_for("archive", **base_params),
        )

    @app.route("/commitments")
    def commitments():
        dashboard_vars = _dashboard_vars()
        account_emails = _resolve_account_scope(dashboard_vars)
        window_raw = request.args.get("window_days")
        if window_raw is None and dashboard_vars.window_days:
            window_raw = str(dashboard_vars.window_days)
        window_days, window_error = _parse_window_days(
            window_raw, default=7, allowed=ALLOWED_WINDOWS
        )
        status, status_error = _parse_commitment_status(request.args.get("status"))
        page = _parse_page(request.args.get("page"), default=1)
        reveal_pii = bool(app.config.get("WEB_OBSERVABILITY_ALLOW_PII")) and bool(
            dashboard_vars.pii
        )
        mode = _resolve_cockpit_mode(request, session)

        error_message = window_error or status_error
        rows: list[dict[str, object]] = []
        total_count = 0
        if account_emails and window_days:
            analytics = _analytics()
            cache_key = (
                "commitments",
                str(app.config["DB_PATH"]),
                tuple(account_emails),
                window_days,
                status,
                page,
                bool(reveal_pii),
            )
            payload = _COMMITMENTS_CACHE.get(cache_key)
            if payload is None:
                payload = analytics.commitments_ledger_page(
                    account_emails=account_emails,
                    window_days=window_days,
                    status=status,
                    page=page,
                    page_size=COMMITMENTS_PAGE_SIZE,
                    reveal_pii=reveal_pii,
                    evidence_limit=8,
                )
                _COMMITMENTS_CACHE.set(cache_key, payload)
            rows = payload.get("rows") if isinstance(payload, Mapping) else []
            if not isinstance(rows, list):
                rows = []
            total_count = (
                int(payload.get("total_count") or 0)
                if isinstance(payload, Mapping)
                else 0
            )
        else:
            error_message = error_message or "Select an account to view commitments."

        total_pages = (
            max(1, int(math.ceil(total_count / COMMITMENTS_PAGE_SIZE)))
            if total_count
            else 1
        )
        if page > total_pages:
            page = total_pages

        def _base_params() -> dict[str, str]:
            params: dict[str, str] = {}
            if account_emails:
                params["account_emails"] = ",".join(account_emails)
            if window_days:
                params["window_days"] = str(window_days)
            if status and status != "open":
                params["status"] = status
            if reveal_pii:
                params["pii"] = "1"
            if mode:
                params["mode"] = mode
            return params

        base_params = _base_params()
        detail_params = dict(base_params)
        detail_params["page"] = str(page)

        prev_url = None
        if page > 1:
            prev_params = dict(base_params)
            prev_params["page"] = str(page - 1)
            prev_url = url_for("commitments", **prev_params)
        next_url = None
        if page < total_pages:
            next_params = dict(base_params)
            next_params["page"] = str(page + 1)
            next_url = url_for("commitments", **next_params)

        status_links = {
            "open": url_for("commitments", **{**base_params, "status": "open"}),
            "closed": url_for("commitments", **{**base_params, "status": "closed"}),
            "all": url_for("commitments", **{**base_params, "status": "all"}),
        }

        formatted_rows = []
        for row in rows:
            evidence_items = row.get("evidence") if isinstance(row, Mapping) else []
            evidence_rows = []
            if isinstance(evidence_items, list):
                for evidence in evidence_items:
                    if not isinstance(evidence, Mapping):
                        continue
                    duration_ms = evidence.get("duration_ms")
                    evidence_rows.append(
                        {
                            "ts": _format_ts_utc(evidence.get("ts_utc")),
                            "event_type": evidence.get("event_type") or "",
                            "stage": evidence.get("stage") or "",
                            "outcome": evidence.get("outcome") or "",
                            "duration": (
                                _format_duration_ms(duration_ms)
                                if duration_ms is not None
                                else ""
                            ),
                            "event_id": evidence.get("event_id") or "",
                        }
                    )
            status_value = str(row.get("status") or "").strip()
            status_label = status_value.upper() if status_value else "UNKNOWN"
            source_label = str(row.get("source") or "").strip()
            kind_label = status_label
            if source_label:
                kind_label = f"{status_label} · {source_label}"
            email_id = row.get("email_id")
            forensics_url = None
            if email_id:
                try:
                    forensics_url = url_for(
                        "email_details", email_id=int(email_id), **detail_params
                    )
                except (TypeError, ValueError):
                    forensics_url = None
            formatted_rows.append(
                {
                    "commitment_id": row.get("commitment_id"),
                    "last_activity": _format_ts_utc(row.get("last_activity_ts")),
                    "counterparty_label": row.get("counterparty_label") or "",
                    "account_label": row.get("account_label") or "",
                    "kind": kind_label,
                    "due_signal": _format_due_signal(
                        created_ts=row.get("created_ts"),
                        deadline_iso=row.get("deadline_iso"),
                    ),
                    "evidence_count": int(row.get("evidence_count") or 0),
                    "evidence_last_ts": _format_ts_utc(row.get("last_evidence_ts")),
                    "evidence_rows": evidence_rows,
                    "forensics_url": forensics_url,
                }
            )

        return _render_template(
            app,
            "commitments.html",
            title=app.config["APP_TITLE"],
            page_title="Commitments Ledger",
            dashboard_vars=dashboard_vars,
            account_emails=account_emails,
            window_days=window_days or 7,
            status=status,
            page=page,
            total_pages=total_pages,
            total_count=total_count,
            page_size=COMMITMENTS_PAGE_SIZE,
            commitments_rows=formatted_rows,
            detail_params=detail_params,
            prev_url=prev_url,
            next_url=next_url,
            status_links=status_links,
            pii_allowed=bool(app.config.get("WEB_OBSERVABILITY_ALLOW_PII")),
            pii_enabled=reveal_pii,
            cockpit_mode=mode,
            error=error_message,
            hide_limit=True,
        )

    @app.route("/email/<int:email_id>")
    def email_details(email_id: int):
        dashboard_vars = _dashboard_vars()
        reveal_pii = bool(app.config.get("WEB_OBSERVABILITY_ALLOW_PII")) and bool(
            dashboard_vars.pii
        )
        mode = _resolve_cockpit_mode(request, session)
        include_engineer = mode == "engineer"
        analytics = _analytics()
        detail = analytics.email_forensics_detail(
            email_id=email_id, reveal_pii=reveal_pii
        )
        if not detail:
            return (
                _render_template(
                    app,
                    "email_detail.html",
                    title=app.config["APP_TITLE"],
                    page_title="Email Details",
                    dashboard_vars=dashboard_vars,
                    pii_allowed=bool(app.config.get("WEB_OBSERVABILITY_ALLOW_PII")),
                    pii_enabled=reveal_pii,
                    cockpit_mode=mode,
                    mode_basic_url=url_for("archive", mode="basic"),
                    mode_engineer_url=url_for("archive", mode="engineer"),
                    engineer_mode=include_engineer,
                    error="Email record not found.",
                    hide_limit=True,
                ),
                404,
            )

        detail = _sanitize_archive_row(detail)
        timeline_raw = analytics.email_processing_timeline(email_id=email_id)
        timeline_rows = []
        for row in timeline_raw:
            timeline_rows.append(
                {
                    "ts": _format_ts_utc(row.get("ts_start_utc")),
                    "stage": row.get("stage") or "",
                    "duration_ms": _format_duration_ms(row.get("duration_ms")),
                    "outcome": row.get("outcome") or "",
                    "error_code": row.get("error_code") or "",
                    "span_id": row.get("span_id") or "",
                }
            )

        evidence_items = []
        event_evidence = analytics.email_forensics_events(email_id=email_id, limit=8)
        for event in event_evidence:
            evidence_items.append(
                {
                    "kind": "event",
                    "id": event.get("event_id") or "",
                    "ts_utc": event.get("ts_utc"),
                    "event_type": event.get("event_type") or "",
                    "stage": event.get("stage") or "",
                    "outcome": event.get("outcome") or "",
                    "duration_ms": event.get("duration_ms"),
                }
            )
        span_seen: set[str] = set()
        for row in timeline_raw:
            span_id = str(row.get("span_id") or "").strip()
            if not span_id or span_id in span_seen:
                continue
            span_seen.add(span_id)
            evidence_items.append(
                {
                    "kind": "span",
                    "id": span_id,
                    "ts_utc": row.get("ts_start_utc"),
                    "event_type": "processing_span",
                    "stage": row.get("stage") or "",
                    "outcome": row.get("outcome") or "",
                    "duration_ms": row.get("duration_ms"),
                }
            )
        evidence_items.sort(
            key=lambda item: (
                -float(item.get("ts_utc") or 0.0),
                str(item.get("kind") or ""),
                str(item.get("id") or ""),
            )
        )
        evidence_rows = []
        for item in evidence_items[:8]:
            duration_ms = item.get("duration_ms")
            evidence_rows.append(
                {
                    "kind": item.get("kind") or "",
                    "id": item.get("id") or "",
                    "ts": _format_ts_utc(item.get("ts_utc")),
                    "event_type": item.get("event_type") or "",
                    "stage": item.get("stage") or "",
                    "outcome": item.get("outcome") or "",
                    "duration": (
                        _format_duration_ms(duration_ms)
                        if duration_ms is not None
                        else ""
                    ),
                }
            )

        status_label = detail.get("status") or ""
        status_class = "muted"
        if status_label.lower() == "delivered":
            status_class = "success"
        elif status_label.lower() == "failed":
            status_class = "danger"
        elif status_label.lower() == "in-flight":
            status_class = "warn"

        e2e_ms = None
        if detail.get("e2e_seconds") is not None:
            try:
                e2e_ms = float(detail.get("e2e_seconds")) * 1000.0
            except (TypeError, ValueError):
                e2e_ms = None

        archive_params = {}
        for key in ("account_emails", "window_days", "status", "page", "mode", "pii"):
            value = request.args.get(key)
            if value:
                archive_params[key] = value
        archive_url = url_for("archive", **archive_params)
        decision_traces, decision_trace_updated = _decision_trace_payload(
            app.config["DB_PATH"], email_id
        )
        histogram, histogram_updated = _decision_trace_histogram(app.config["DB_PATH"])

        return _render_template(
            app,
            "email_detail.html",
            title=app.config["APP_TITLE"],
            page_title=f"Email {email_id}",
            dashboard_vars=dashboard_vars,
            pii_allowed=bool(app.config.get("WEB_OBSERVABILITY_ALLOW_PII")),
            pii_enabled=reveal_pii,
            cockpit_mode=mode,
            mode_basic_url=url_for("email_details", email_id=email_id, mode="basic"),
            mode_engineer_url=url_for(
                "email_details", email_id=email_id, mode="engineer"
            ),
            engineer_mode=include_engineer,
            hide_limit=True,
            detail={
                "email_id": email_id,
                "received": _format_ts_utc(detail.get("received_ts_utc")),
                "account": detail.get("account_label") or "",
                "from_label": detail.get("from_label") or "",
                "status": status_label,
                "status_class": status_class,
                "delivery_mode": detail.get("delivery_mode") or "",
                "failure_reason": detail.get("failure_reason") or "",
                "e2e_ms": _format_duration_ms(e2e_ms),
                "preview": detail.get("preview") or "",
            },
            timeline_rows=timeline_rows,
            evidence_rows=evidence_rows,
            archive_url=archive_url,
            cockpit_url=url_for("index"),
            decision_traces=decision_traces,
            decision_trace_updated=decision_trace_updated,
            decision_trace_histogram=histogram,
            decision_trace_hist_updated=histogram_updated,
        )

    @app.route("/partial/status_strip")
    def status_strip_partial():
        dashboard_vars = _dashboard_vars()
        accounts = _available_accounts(app.config["DB_PATH"])
        default_account = accounts[0] if accounts else None
        account_email = (request.args.get("account_email") or "").strip()
        if not account_email and dashboard_vars.account_emails:
            account_email = dashboard_vars.account_emails[0]
        if not account_email:
            account_email = default_account or ""
        account_emails = dashboard_vars.account_emails or (
            [] if not account_email else [account_email]
        )
        if account_email and account_email not in account_emails:
            account_emails.append(account_email)
        account_emails = sorted({email for email in account_emails if email})
        window_days = dashboard_vars.window_days or 7
        reveal_pii = bool(app.config.get("WEB_OBSERVABILITY_ALLOW_PII")) and bool(
            dashboard_vars.pii
        )
        include_engineer = False

        analytics = _analytics()
        cache_key = (
            "cockpit",
            str(app.config["DB_PATH"]),
            _db_change_token(app.config["DB_PATH"]),
            tuple(account_emails),
            window_days,
            bool(reveal_pii),
            bool(include_engineer),
        )
        summary = _COCKPIT_CACHE.get(cache_key)
        if summary is None:
            try:
                summary = analytics.cockpit_summary(
                    account_emails=account_emails,
                    window_days=window_days,
                    allow_pii=reveal_pii,
                    include_engineer=include_engineer,
                    activity_limit=15,
                )
            except Exception as exc:
                logger.warning("status_strip_summary_failed", extra={"error": str(exc)})
                summary = {}
            _COCKPIT_CACHE.set(cache_key, summary)

        summary = summary if isinstance(summary, Mapping) else {}
        status_strip = _status_strip_view(
            summary.get("status_strip") if isinstance(summary, Mapping) else None,
            now_ts=time.time(),
        )
        return _render_template(
            app,
            "partials/status_strip.html",
            status_strip=status_strip,
        )

    def _analytics() -> KnowledgeAnalytics:
        factory = app.config.get("ANALYTICS_FACTORY")
        if callable(factory):
            return factory()
        return KnowledgeAnalytics(app.config["DB_PATH"], read_only=True)

    def _dashboard_vars() -> DashboardVars:
        return resolve_dashboard_vars(
            request,
            session,
            allow_pii=bool(app.config.get("WEB_OBSERVABILITY_ALLOW_PII")),
        )

    def _resolve_account_scope(dashboard_vars: DashboardVars) -> list[str]:
        accounts = _available_accounts(app.config["DB_PATH"])
        default_account = accounts[0] if accounts else None
        raw_accounts = request.args.get("account_emails")
        resolved = _parse_account_emails(raw_accounts) if raw_accounts else []
        if not resolved:
            resolved = list(dashboard_vars.account_emails)
        if not resolved and default_account:
            resolved = [default_account]
        return sorted({email for email in resolved if email})

    def _dashboard_event_text(event_type: str, raw_payload: object) -> str:
        payload_text = ""
        if raw_payload:
            try:
                loaded = json.loads(str(raw_payload))
                if isinstance(loaded, dict):
                    for key in ("text", "message", "reason", "summary", "priority"):
                        value = loaded.get(key)
                        if value:
                            payload_text = str(value).strip()
                            break
            except (TypeError, ValueError):
                payload_text = str(raw_payload).strip()

        if event_type == "email_processed":
            return payload_text or "email processed"
        if event_type == "priority_classified":
            return (
                f"priority {payload_text}".strip()
                if payload_text
                else "priority classified"
            )
        if event_type == "llm_summary_generated":
            return payload_text or "llm summary generated"
        if event_type in {"priority_correction", "priority_correction_recorded"}:
            return (
                f"priority corrected {payload_text}".strip()
                if payload_text
                else "priority corrected"
            )
        if event_type == "pipeline_error":
            return payload_text or "pipeline error"
        return payload_text or event_type

    def _dashboard_payload() -> dict[str, object]:
        now = time.time()
        try:
            dashboard_vars = _dashboard_vars()
            account_scope = _resolve_account_scope(dashboard_vars)
            window_days = max(1, int(getattr(dashboard_vars, "window_days", 7) or 7))
            row_limit = max(10, int(getattr(dashboard_vars, "limit", 25) or 25))
            reveal_pii = bool(getattr(dashboard_vars, "pii", False))
            if not account_scope:
                fallback_account = str(request.args.get("account_email") or "").strip()
                if fallback_account:
                    account_scope = [fallback_account]
            if not account_scope:
                available_accounts = _available_accounts(app.config["DB_PATH"])
                if available_accounts:
                    account_scope = [str(available_accounts[0])]
        except Exception as exc:
            logger.warning(
                "dashboard_scope_resolution_failed",
                extra={"error": type(exc).__name__},
            )
            account_scope = []
            window_days = 7
            row_limit = 25
            reveal_pii = False
        # Keyed by the resolved scope: the session can remember a scope that
        # the query string does not repeat.
        cache_key = (
            str(app.config["DB_PATH"]),
            _db_change_token(app.config["DB_PATH"]),
            tuple(account_scope),
            window_days,
            row_limit,
            reveal_pii,
        )
        cached = _DASHBOARD_CACHE.get("payload")
        if (
            cached is not None
            and _DASHBOARD_CACHE.get("key") == cache_key
            and (now - _DASHBOARD_CACHE["ts"]) < _DASHBOARD_CACHE_TTL
        ):
            return cached

        now_ts = datetime.now(timezone.utc).timestamp()
        day_ago_ts = now_ts - 86_400
        hour_ago_ts = now_ts - 3_600
        week_ago_ts = now_ts - 7 * 86_400
        payload: dict[str, object] = {
            "emails_today": None,
            "emails_last_hour": None,
            "llm_calls_today": None,
            "llm_fallback_today": None,
            "priority": {"red": None, "yellow": None, "blue": None},
            "corrections_week": None,
            "surprise_rate": None,
            "recent_events": [],
            "top_contacts": [],
            "top_issuers": [],
            "interpretation": {
                "invoice_count": None,
                "contract_count": None,
                "invoice_total": None,
            },
            "business": {
                "payable_amount_total": None,
                "payable_invoice_count": None,
                "documents_waiting_attention_count": None,
                "contract_review_count": None,
                "reconciliation_attention_count": None,
                "silence_risk_count": None,
                "overdue_due_count": None,
                "due_soon_count": None,
            },
            "latency": {
                "status": "unknown",
                "status_label": "NO LATENCY DATA",
                "status_class": "muted",
                "available": False,
                "sample_count": 0,
                "sample_count_display": "0 spans",
                "pipeline_p50": "вЂ“",
                "pipeline_p95": "вЂ“",
                "llm_p90": "вЂ“",
                "error_rate": "вЂ“",
                "fallback_rate": "вЂ“",
                "detail": "No latency data for the last 7d.",
            },
            "health": {
                "status": "unknown",
                "status_label": "UNKNOWN",
                "status_class": "muted",
                "detail": "No health evidence available for this scope.",
                "components": [],
            },
            "ai": {
                "status": "unknown",
                "status_label": "NO AI DATA",
                "status_class": "muted",
                "detail": "No recent LLM calls or decision traces were recorded.",
                "llm_calls_today": "unknown",
                "llm_fallback_today": "unknown",
                "trace_coverage": "0/0",
                "recent_traces": [],
                "recent_providers": [],
            },
            "runtime": {
                "status": "unknown",
                "status_label": "UNKNOWN",
                "status_class": "muted",
                "detail": "No runtime evidence available for this scope.",
                "started_at": None,
                "started_at_display": "UNAVAILABLE",
                "uptime_seconds": None,
                "uptime_display": "UNAVAILABLE",
                "last_runtime_evidence_at": None,
                "last_runtime_evidence_display": "UNAVAILABLE",
                "last_runtime_evidence_relative": "No runtime evidence yet.",
                "last_processed_at": None,
                "last_processed_display": "UNAVAILABLE",
                "last_imap_success_at": None,
                "last_imap_success_display": "UNAVAILABLE",
                "availability_note": "Process start and uptime are not persisted in canonical runtime storage.",
            },
            "processed_table": {
                "status": "unknown",
                "status_label": "NO DATA",
                "status_class": "muted",
                "detail": "No processed emails recorded for this scope.",
                "rows": [],
                "available_count": 0,
            },
            "meta": {
                "status": "ok",
                "generated_at": datetime.now(timezone.utc).isoformat(),
                "sections": {
                    "emails": {"status": "ok", "detail": None},
                    "llm": {"status": "ok", "detail": None},
                    "priority": {"status": "ok", "detail": None},
                    "learning": {"status": "ok", "detail": None},
                    "events": {"status": "ok", "detail": None},
                    "interpretation": {"status": "ok", "detail": None},
                    "business": {"status": "ok", "detail": None},
                    "contacts": {"status": "ok", "detail": None},
                    "issuers": {"status": "ok", "detail": None},
                    "latency": {"status": "ok", "detail": None},
                    "health": {"status": "ok", "detail": None},
                    "ai": {"status": "ok", "detail": None},
                    "runtime": {"status": "ok", "detail": None},
                    "processed": {"status": "ok", "detail": None},
                },
            },
        }
        meta = payload["meta"] if isinstance(payload.get("meta"), dict) else {}

        def _mark_section(section: str, status: str, detail: str) -> None:
            sections = meta.get("sections")
            if not isinstance(sections, dict):
                return
            severity = {"ok": 0, "partial": 1, "unknown": 1, "unavailable": 2}
            current = sections.get(section)
            current_status = (
                str(current.get("status") or "ok")
                if isinstance(current, Mapping)
                else "ok"
            )
            if severity.get(status, 0) >= severity.get(current_status, 0):
                sections[section] = {"status": status, "detail": detail}

        def _finalize_meta() -> None:
            sections = meta.get("sections")
            if not isinstance(sections, Mapping):
                return
            statuses = [str(item.get("status") or "ok") for item in sections.values()]
            if not statuses or all(status == "ok" for status in statuses):
                meta["status"] = "ok"
            elif all(status in {"unknown", "unavailable"} for status in statuses):
                meta["status"] = "unavailable"
            else:
                meta["status"] = "partial"

        account_clause = ""
        account_params: list[object] = []
        if account_scope:
            placeholders = ", ".join(["?"] * len(account_scope))
            account_clause = f" AND account_email IN ({placeholders})"
            account_params.extend(account_scope)

        account_event_clause = ""
        account_event_params: list[object] = []
        if account_scope:
            placeholders = ", ".join(["?"] * len(account_scope))
            account_event_clause = f" AND account_id IN ({placeholders})"
            account_event_params.extend(account_scope)

        def _cache_and_return() -> dict[str, object]:
            _finalize_meta()
            _DASHBOARD_CACHE["payload"] = payload
            _DASHBOARD_CACHE["ts"] = now
            _DASHBOARD_CACHE["key"] = cache_key
            return payload

        try:
            with _open_readonly_connection(app.config["DB_PATH"]) as conn:
                conn.row_factory = sqlite3.Row
                email_columns = _table_columns(conn, "emails")

                try:
                    row = conn.execute(
                        (
                            "SELECT "
                            "COUNT(*) AS emails_today, "
                            "SUM(CASE WHEN ("
                            f"{_SQL_EMAIL_EPOCH} >= ?"
                            ") THEN 1 ELSE 0 END) AS emails_last_hour "
                            "FROM emails "
                            f"WHERE {_SQL_EMAIL_EPOCH} >= ?"
                            f"{account_clause}"
                        ),
                        (hour_ago_ts, day_ago_ts, *account_params),
                    ).fetchone()
                except sqlite3.Error as exc:
                    _mark_section("emails", "unavailable", f"emails metrics unavailable: {exc}")
                else:
                    if row:
                        payload["emails_today"] = int(row["emails_today"] or 0)
                        payload["emails_last_hour"] = int(row["emails_last_hour"] or 0)

                if "llm_provider" in email_columns:
                    try:
                        llm_row = conn.execute(
                            (
                                "SELECT COUNT(*) AS llm_calls_today "
                                "FROM emails "
                                "WHERE llm_provider IS NOT NULL "
                                "AND TRIM(llm_provider) != '' "
                                f"AND {_SQL_EMAIL_EPOCH} >= ?"
                                f"{account_clause}"
                            ),
                            (day_ago_ts, *account_params),
                        ).fetchone()
                    except sqlite3.Error as exc:
                        _mark_section("llm", "unavailable", f"LLM call metrics unavailable: {exc}")
                    else:
                        if llm_row:
                            payload["llm_calls_today"] = int(llm_row["llm_calls_today"] or 0)
                else:
                    _mark_section("llm", "partial", "emails.llm_provider missing in this schema")

                try:
                    fallback_row = conn.execute(
                        (
                            "SELECT COUNT(*) AS llm_fallback_today "
                            "FROM events_v1 "
                            "WHERE ts_utc >= ? "
                            f"{account_event_clause} "
                            "AND ("
                            "event_type IN ('llm_fallback', 'llm_fallback_used', 'pipeline_error') "
                            "OR LOWER(event_type) LIKE '%fallback%'"
                            ")"
                        ),
                        (day_ago_ts, *account_event_params),
                    ).fetchone()
                except sqlite3.Error as exc:
                    _mark_section("llm", "unavailable", f"LLM fallback feed unavailable: {exc}")
                else:
                    if fallback_row:
                        payload["llm_fallback_today"] = int(
                            fallback_row["llm_fallback_today"] or 0
                        )

                if "priority" in email_columns:
                    try:
                        pr_row = conn.execute(
                            (
                                "SELECT "
                                "SUM(CASE WHEN priority IN ('🔴', 'red', 'RED') THEN 1 ELSE 0 END) AS red, "
                                "SUM(CASE WHEN priority IN ('🟡', 'yellow', 'YELLOW') THEN 1 ELSE 0 END) AS yellow, "
                                "SUM(CASE WHEN priority IN ('🔵', 'blue', 'BLUE') THEN 1 ELSE 0 END) AS blue "
                                "FROM emails "
                                f"WHERE {_SQL_EMAIL_EPOCH} >= ?"
                                f"{account_clause}"
                            ),
                            (day_ago_ts, *account_params),
                        ).fetchone()
                    except sqlite3.Error as exc:
                        _mark_section("priority", "unavailable", f"priority metrics unavailable: {exc}")
                    else:
                        if pr_row:
                            payload["priority"] = {
                                "red": int(pr_row["red"] or 0),
                                "yellow": int(pr_row["yellow"] or 0),
                                "blue": int(pr_row["blue"] or 0),
                            }
                else:
                    _mark_section("priority", "partial", "emails.priority missing in this schema")

                try:
                    corr_row = conn.execute(
                        (
                            "SELECT COUNT(*) AS corrections_week "
                            "FROM priority_feedback "
                            "WHERE kind IN ('correction', 'priority_correction') "
                            f"AND {_SQL_CREATED_EPOCH} >= ?"
                            f"{account_clause}"
                        ),
                        (week_ago_ts, *account_params),
                    ).fetchone()
                except sqlite3.Error as exc:
                    _mark_section("learning", "unavailable", f"priority feedback unavailable: {exc}")
                else:
                    if corr_row:
                        payload["corrections_week"] = int(corr_row["corrections_week"] or 0)

                try:
                    surprise_row = conn.execute(
                        (
                            "SELECT "
                            "SUM(CASE WHEN event_type = 'surprise_detected' THEN 1 ELSE 0 END) AS surprises, "
                            "SUM(CASE WHEN event_type = 'priority_correction_recorded' THEN 1 ELSE 0 END) AS corrections "
                            "FROM events_v1 "
                            "WHERE ts_utc >= ?"
                            f"{account_event_clause}"
                        ),
                        (week_ago_ts, *account_event_params),
                    ).fetchone()
                except sqlite3.Error as exc:
                    _mark_section("learning", "unavailable", f"learning event feed unavailable: {exc}")
                else:
                    surprises = int(surprise_row["surprises"] or 0) if surprise_row else 0
                    corrections = (
                        int(surprise_row["corrections"] or 0) if surprise_row else 0
                    )
                    payload["surprise_rate"] = (
                        round(surprises / corrections, 4) if corrections > 0 else 0.0
                    )

                try:
                    interpretation_row = conn.execute(
                        (
                            "SELECT "
                            "SUM(CASE WHEN json_extract(payload, '$.doc_kind') = 'invoice' THEN 1 ELSE 0 END) AS invoice_count, "
                            "SUM(CASE WHEN json_extract(payload, '$.doc_kind') = 'contract' THEN 1 ELSE 0 END) AS contract_count, "
                            "SUM(CASE WHEN json_extract(payload, '$.doc_kind') = 'invoice' THEN COALESCE(CAST(json_extract(payload, '$.amount') AS REAL), 0) ELSE 0 END) AS invoice_total "
                            "FROM events_v1 "
                            "WHERE event_type = 'message_interpretation' "
                            "AND ts_utc >= ?"
                            f"{account_event_clause}"
                        ),
                        (week_ago_ts, *account_event_params),
                    ).fetchone()
                except sqlite3.Error as exc:
                    _mark_section(
                        "interpretation",
                        "unavailable",
                        f"interpretation event feed unavailable: {exc}",
                    )
                    interpretation_row = None
                if interpretation_row:
                    payload["interpretation"] = {
                        "invoice_count": int(interpretation_row["invoice_count"] or 0),
                        "contract_count": int(
                            interpretation_row["contract_count"] or 0
                        ),
                        "invoice_total": int(
                            round(float(interpretation_row["invoice_total"] or 0))
                        ),
                    }

                try:
                    recent_rows = conn.execute(
                        (
                            "SELECT ts, ts_utc, event_type, payload_json, payload "
                            "FROM events_v1 "
                            "WHERE event_type IN ("
                            "'email_processed', 'priority_classified', 'llm_summary_generated', "
                            "'priority_correction', 'priority_correction_recorded', 'pipeline_error'"
                            ")"
                            f"{account_event_clause} "
                            "ORDER BY ts_utc DESC "
                            "LIMIT 20"
                        ),
                        tuple(account_event_params),
                    ).fetchall()
                except sqlite3.Error as exc:
                    _mark_section("events", "unavailable", f"event feed unavailable: {exc}")
                    recent_rows = []
                recent_events: list[dict[str, str]] = []
                for item in recent_rows:
                    event_type = str(item["event_type"] or "")
                    raw_payload = item["payload_json"] or item["payload"]
                    ts = item["ts"]
                    if not ts:
                        ts_utc = float(item["ts_utc"] or 0.0)
                        ts = datetime.fromtimestamp(ts_utc, tz=timezone.utc).isoformat()
                    recent_events.append(
                        {
                            "ts": str(ts or ""),
                            "type": event_type,
                            "text": _dashboard_event_text(event_type, raw_payload),
                        }
                    )
                payload["recent_events"] = recent_events
                payload["processed_table"] = _dashboard_processed_rows_view(
                    conn,
                    account_event_clause=account_event_clause,
                    account_event_params=account_event_params,
                    email_columns=email_columns,
                    limit=row_limit,
                )
                processed_status = str(
                    payload["processed_table"].get("status") or "unknown"
                ).strip()
                processed_detail = str(
                    payload["processed_table"].get("detail") or processed_status
                ).strip()
                if processed_status == "partial":
                    _mark_section("processed", "partial", processed_detail)
                elif processed_status in {"unknown", "unavailable"}:
                    _mark_section(
                        "processed",
                        "unavailable" if processed_status == "unavailable" else "unknown",
                        processed_detail,
                    )
                try:
                    analytics = _analytics()
                except Exception as exc:
                    logger.warning("dashboard_analytics_factory_failed", extra={"error": str(exc)})
                    _mark_section("business", "unavailable", f"analytics unavailable: {exc}")
                    _mark_section("contacts", "unavailable", f"analytics unavailable: {exc}")
                    _mark_section("issuers", "unavailable", f"analytics unavailable: {exc}")
                else:
                    account_email = account_scope[0] if account_scope else ""
                    if account_email:
                        try:
                            business_summary = analytics.business_summary(
                                account_email=account_email,
                                account_emails=account_scope,
                                window_days=7,
                                top_issuer_limit=5,
                            )
                        except Exception as exc:
                            logger.warning(
                                "dashboard_business_summary_failed",
                                extra={"error": str(exc)},
                            )
                            _mark_section(
                                "business",
                                "unavailable",
                                f"business summary unavailable: {exc}",
                            )
                            _mark_section(
                                "issuers",
                                "unavailable",
                                f"issuer summary unavailable: {exc}",
                            )
                        else:
                            payload["business"] = {
                                key: value
                                for key, value in business_summary.items()
                                if key != "top_issuers"
                            }
                            payload["top_issuers"] = [
                                _display_safe_issuer(item)
                                for item in business_summary.get("top_issuers") or []
                            ]
                        try:
                            payload["top_contacts"] = (
                                analytics.top_sender_relationship_profiles(
                                    account_email=account_email,
                                    account_emails=account_scope,
                                    days=7,
                                    limit=5,
                                )
                            )
                        except Exception as exc:
                            logger.warning(
                                "dashboard_top_contacts_failed",
                                extra={"error": str(exc)},
                            )
                            _mark_section(
                                "contacts",
                                "unavailable",
                                f"contact summary unavailable: {exc}",
                            )
                    else:
                        _mark_section(
                            "business",
                            "partial",
                            "account scope unavailable for this summary",
                        )
                        _mark_section(
                            "contacts",
                            "partial",
                            "account scope unavailable for this summary",
                        )
                        _mark_section(
                            "issuers",
                            "partial",
                            "account scope unavailable for this summary",
                        )
                    if account_email:
                        try:
                            latency_summary = analytics.processing_spans_metrics_digest(
                                account_email=account_email,
                                account_emails=account_scope,
                                window_days=window_days,
                            )
                        except Exception as exc:
                            logger.warning(
                                "dashboard_latency_summary_failed",
                                extra={"error": str(exc)},
                            )
                            _mark_section(
                                "latency",
                                "unavailable",
                                f"latency summary unavailable: {exc}",
                            )
                        else:
                            payload["latency"] = _dashboard_latency_view(
                                latency_summary, window_days=window_days
                            )
                            latency_status = str(
                                payload["latency"].get("status") or "unknown"
                            ).strip()
                            latency_detail = str(
                                payload["latency"].get("detail") or latency_status
                            ).strip()
                            if latency_status == "unknown":
                                _mark_section("latency", "unknown", latency_detail)
                    else:
                        payload["latency"] = _dashboard_latency_view(
                            {}, window_days=window_days
                        )
                        _mark_section(
                            "latency",
                            "unknown",
                            "account scope unavailable for latency summary",
                        )
        except sqlite3.Error as exc:
            logger.warning("dashboard_payload_failed", extra={"error": str(exc)})
            for section in (
                "emails",
                "llm",
                "priority",
                "learning",
                "events",
                "interpretation",
                "business",
                "contacts",
                "issuers",
                "latency",
                "health",
                "ai",
            ):
                _mark_section(section, "unavailable", f"dashboard DB read failed: {exc}")
        health_payload = _health_status_payload(
            account_scope,
            window_days=window_days,
        )
        payload["health"] = _dashboard_health_view(health_payload)
        health_status = str(payload["health"].get("status") or "unknown").strip()
        health_detail = str(payload["health"].get("detail") or health_status).strip()
        if health_status == "down":
            _mark_section("health", "partial", health_detail)
        elif health_status in {"degraded", "partial"}:
            _mark_section("health", "partial", health_detail)
        elif health_status in {"unknown", "unavailable"}:
            _mark_section(
                "health",
                "unavailable" if health_status == "unavailable" else "unknown",
                health_detail,
            )

        sections = meta.get("sections") if isinstance(meta, Mapping) else {}
        llm_section = sections.get("llm") if isinstance(sections, Mapping) else {}
        trace_health = _decision_trace_health_payload(
            app.config["DB_PATH"],
            limit=300,
            account_emails=account_scope,
        )
        imap_payload = _imap_health_payload(account_scope)
        pipeline_payload = _pipeline_health_payload(account_scope)
        recent_traces = _recent_decision_trace_items(
            app.config["DB_PATH"], account_emails=account_scope, limit=3
        )
        recent_providers = _recent_llm_provider_samples(
            app.config["DB_PATH"], account_emails=account_scope, limit=3
        )
        payload["ai"] = _dashboard_ai_view(
            llm_calls_today=payload.get("llm_calls_today"),
            llm_fallback_today=payload.get("llm_fallback_today"),
            llm_section=llm_section if isinstance(llm_section, Mapping) else {},
            trace_health=trace_health,
            recent_traces=recent_traces,
            recent_providers=recent_providers,
        )
        ai_status = str(payload["ai"].get("status") or "unknown").strip()
        ai_detail = str(payload["ai"].get("detail") or ai_status).strip()
        if ai_status in {"degraded", "partial"}:
            _mark_section("ai", "partial", ai_detail)
        elif ai_status == "unavailable":
            _mark_section("ai", "unavailable", ai_detail)
        elif ai_status == "unknown":
            _mark_section("ai", "unknown", ai_detail)
        payload["runtime"] = _dashboard_runtime_view(
            health=payload.get("health"),
            imap_payload=imap_payload,
            pipeline_payload=pipeline_payload,
        )
        runtime_status = str(payload["runtime"].get("status") or "unknown").strip()
        runtime_detail = str(
            payload["runtime"].get("availability_note")
            or payload["runtime"].get("detail")
            or runtime_status
        ).strip()
        if runtime_status in {"degraded", "partial"}:
            _mark_section("runtime", "partial", runtime_detail)
        elif runtime_status in {"unknown", "unavailable"}:
            _mark_section(
                "runtime",
                "unavailable" if runtime_status == "unavailable" else "unknown",
                runtime_detail,
            )
        elif payload["runtime"].get("started_at") is None:
            _mark_section("runtime", "partial", runtime_detail)
        return _cache_and_return()

    def _imap_health_payload(account_emails: list[str]) -> dict[str, object]:
        now_ts = datetime.now(timezone.utc).timestamp()
        since_24h = now_ts - 86_400
        # dead_letter_count is kept as an alias of dead_letter_count_24h. An
        # all-time count kept IMAP "degraded" forever after one poison UID; the
        # worker reports dead letters in Telegram (one aggregated alert / 24 h).
        payload: dict[str, object] = {
            "status": "unknown",
            "last_success_ts": None,
            "reconnect_count_24h": None,
            "dead_letter_count_24h": None,
            "dead_letter_count": None,
        }
        account_clause = ""
        account_params: list[object] = []
        if account_emails:
            placeholders = ", ".join(["?"] * len(account_emails))
            account_clause = f" AND account_id IN ({placeholders})"
            account_params.extend(account_emails)
        try:
            with _open_readonly_connection(app.config["DB_PATH"]) as conn:
                conn.row_factory = sqlite3.Row
                success_row = conn.execute(
                    (
                        "SELECT ts, ts_utc "
                        "FROM events_v1 "
                        "WHERE event_type = ? "
                        "AND json_extract(payload, '$.subtype') IN ('success', 'startup', 'reconnect', 'uidvalidity_change')"
                        f"{account_clause} "
                        "ORDER BY ts_utc DESC LIMIT 1"
                    ),
                    (EventType.IMAP_HEALTH.value, *account_params),
                ).fetchone()
                reconnect_row = conn.execute(
                    (
                        "SELECT COUNT(*) AS reconnects "
                        "FROM events_v1 "
                        "WHERE event_type = ? "
                        "AND ts_utc >= ? "
                        "AND json_extract(payload, '$.subtype') = 'reconnect'"
                        f"{account_clause}"
                    ),
                    (EventType.IMAP_HEALTH.value, since_24h, *account_params),
                ).fetchone()
                dead_letter_row = conn.execute(
                    (
                        "SELECT COUNT(*) AS dead_letters "
                        "FROM events_v1 "
                        "WHERE event_type = ? "
                        "AND ts_utc >= ? "
                        "AND json_extract(payload, '$.subtype') = 'dead_letter'"
                        f"{account_clause}"
                    ),
                    (EventType.IMAP_HEALTH.value, since_24h, *account_params),
                ).fetchone()
        except sqlite3.Error:
            payload["status"] = "unavailable"
            return payload

        last_success_ts = ""
        last_success_utc = 0.0
        if success_row:
            last_success_ts = str(success_row["ts"] or "")
            last_success_utc = float(success_row["ts_utc"] or 0.0)
            if not last_success_ts and last_success_utc > 0:
                last_success_ts = datetime.fromtimestamp(
                    last_success_utc, tz=timezone.utc
                ).isoformat()
        reconnect_count = int(reconnect_row["reconnects"] or 0) if reconnect_row else 0
        dead_letter_count = (
            int(dead_letter_row["dead_letters"] or 0) if dead_letter_row else 0
        )
        payload["last_success_ts"] = last_success_ts or None
        payload["reconnect_count_24h"] = reconnect_count
        payload["dead_letter_count_24h"] = dead_letter_count
        payload["dead_letter_count"] = dead_letter_count

        if last_success_utc <= 0:
            payload["status"] = "unknown"
            return payload
        age_seconds = max(now_ts - last_success_utc, 0.0)
        if age_seconds > 3_600:
            payload["status"] = "down"
        elif age_seconds > 900 or dead_letter_count > 0:
            payload["status"] = "degraded"
        else:
            payload["status"] = "ok"
        return payload

    def _pipeline_health_payload(account_emails: list[str]) -> dict[str, object]:
        now_ts = datetime.now(timezone.utc).timestamp()
        since_24h = now_ts - 86_400
        payload: dict[str, object] = {
            "status": "unknown",
            "last_processed_ts": None,
            "processing_failure_count_24h": None,
            "pending_action_count": None,
        }
        account_clause = ""
        account_params: list[object] = []
        if account_emails:
            placeholders = ", ".join(["?"] * len(account_emails))
            account_clause = f" AND account_id IN ({placeholders})"
            account_params.extend(account_emails)
        try:
            with _open_readonly_connection(app.config["DB_PATH"]) as conn:
                conn.row_factory = sqlite3.Row
                processed_row = conn.execute(
                    (
                        "SELECT ts, ts_utc "
                        "FROM events_v1 "
                        "WHERE event_type = ?"
                        f"{account_clause} "
                        "ORDER BY ts_utc DESC LIMIT 1"
                    ),
                    (EventType.MESSAGE_INTERPRETATION.value, *account_params),
                ).fetchone()
                failure_row = conn.execute(
                    (
                        "SELECT COUNT(*) AS failures "
                        "FROM events_v1 "
                        "WHERE event_type = ? "
                        "AND ts_utc >= ? "
                        "AND json_extract(payload, '$.subtype') = 'processing_failure'"
                        f"{account_clause}"
                    ),
                    (EventType.IMAP_HEALTH.value, since_24h, *account_params),
                ).fetchone()
        except sqlite3.Error:
            payload["status"] = "unavailable"
            return payload

        last_processed_ts = ""
        last_processed_utc = 0.0
        if processed_row:
            last_processed_ts = str(processed_row["ts"] or "")
            last_processed_utc = float(processed_row["ts_utc"] or 0.0)
            if not last_processed_ts and last_processed_utc > 0:
                last_processed_ts = datetime.fromtimestamp(
                    last_processed_utc, tz=timezone.utc
                ).isoformat()
        processing_failures = int(failure_row["failures"] or 0) if failure_row else 0
        payload["last_processed_ts"] = last_processed_ts or None
        payload["processing_failure_count_24h"] = processing_failures

        try:
            analytics = _analytics()
            primary = account_emails[0] if account_emails else ""
            if primary:
                business_summary = analytics.business_summary(
                    account_email=primary,
                    account_emails=account_emails,
                    window_days=30,
                    top_issuer_limit=5,
                )
                payload["pending_action_count"] = int(
                    business_summary.get("documents_waiting_attention_count") or 0
                )
        except Exception as exc:
            logger.warning("pipeline_pending_actions_failed", extra={"error": str(exc)})

        if last_processed_utc <= 0:
            payload["status"] = "unknown"
            return payload
        age_seconds = max(now_ts - last_processed_utc, 0.0)
        payload["status"] = (
            "degraded"
            if age_seconds > 900 or processing_failures > 0
            else "ok"
        )
        return payload

    def _scoped_event_rows(
        *,
        account_emails: list[str],
        event_type: str,
        since_ts: float | None = None,
        email_id: int | None = None,
        limit: int | None = None,
    ) -> list[dict[str, object]]:
        query = (
            "SELECT ts, ts_utc, account_id, email_id, payload_json "
            "FROM events_v1 WHERE event_type = ?"
        )
        params: list[object] = [event_type]
        if since_ts is not None:
            query += " AND ts_utc >= ?"
            params.append(float(since_ts))
        if email_id is not None:
            query += " AND email_id = ?"
            params.append(int(email_id))
        if account_emails:
            placeholders = ", ".join(["?"] * len(account_emails))
            query += f" AND account_id IN ({placeholders})"
            params.extend(account_emails)
        query += " ORDER BY ts_utc DESC, email_id DESC"
        if limit is not None:
            query += " LIMIT ?"
            params.append(max(1, int(limit)))
        try:
            with _open_readonly_connection(app.config["DB_PATH"]) as conn:
                conn.row_factory = sqlite3.Row
                return [dict(row) for row in conn.execute(query, params).fetchall()]
        except sqlite3.Error:
            return []

    def _archive_item_from_events(
        interpretation_row: Mapping[str, object],
        received_row: Mapping[str, object] | None,
    ) -> dict[str, object]:
        # CONSTITUTION: the web never shows raw subjects or senders, whatever the
        # PII toggle says. Rows carry the issuer label or a masked sender only.
        interpretation_payload = (
            json.loads(str(interpretation_row.get("payload_json") or "{}"))
            if interpretation_row.get("payload_json")
            else {}
        )
        if not isinstance(interpretation_payload, dict):
            interpretation_payload = {}
        received_payload: dict[str, object] = {}
        if received_row and received_row.get("payload_json"):
            try:
                loaded = json.loads(str(received_row.get("payload_json") or "{}"))
                if isinstance(loaded, dict):
                    received_payload = loaded
            except (TypeError, ValueError):
                received_payload = {}
        message_id = int(interpretation_row.get("email_id") or 0)
        sender_email = str(
            interpretation_payload.get("sender_email")
            or received_payload.get("from_email")
            or ""
        ).strip()
        # issuer_profile labels a sender-keyed issuer by the raw sender string.
        issuer_display = _display_safe_issuer_label(
            interpretation_payload.get("issuer_key"),
            interpretation_payload.get("issuer_label"),
        )
        sender_display = (
            issuer_display or _sanitize_sender_label(sender_email) or "Sender hidden"
        )
        doc_kind = _archive_doc_kind(interpretation_payload.get("doc_kind"))
        priority_bucket = _archive_priority_bucket(interpretation_payload.get("priority"))
        confidence = _safe_float(interpretation_payload.get("confidence")) or 0.0
        received_ts = (
            received_row.get("ts_utc")
            if received_row is not None and received_row.get("ts_utc") is not None
            else interpretation_row.get("ts_utc")
        )
        received_dt = _parse_datetime_value(received_ts)
        action_label = _archive_action_label(
            interpretation_payload.get("action"), doc_kind=doc_kind
        )
        amount_display = _format_decimal_amount(interpretation_payload.get("amount"))
        reference = str(interpretation_payload.get("document_id") or "").strip()
        item = {
            "message_id": message_id,
            "email_id": message_id,
            "sender_display": sender_display,
            "issuer_display": issuer_display or sender_display,
            "doc_kind": doc_kind,
            "doc_kind_label": _archive_doc_kind_label(doc_kind),
            "amount": interpretation_payload.get("amount"),
            "amount_display": amount_display,
            "due_date": str(interpretation_payload.get("due_date") or "").strip(),
            "action": str(interpretation_payload.get("action") or "").strip(),
            "action_label": action_label,
            "confidence": round(confidence, 4),
            "confidence_text": f"{confidence:.2f}",
            "priority": priority_bucket,
            "priority_label": _archive_priority_label(priority_bucket),
            "priority_class": _archive_priority_class(priority_bucket),
            "received_ts": _safe_float(received_ts) or 0.0,
            "received_at": _format_ts_utc(received_ts),
            "received_relative": _format_relative_time(received_ts),
            "reference": reference,
            "context": str(interpretation_payload.get("context") or "").strip(),
            "template_id": str(interpretation_payload.get("template_id") or "").strip(),
        }
        item["interpretation_summary"] = _archive_interpretation_summary(item)
        item["why_classified"] = _archive_why_classified(item)
        item["low_confidence_warning"] = confidence < 0.5
        item["received_title"] = (
            received_dt.isoformat().replace("+00:00", "Z")
            if received_dt is not None
            else None
        )
        return item

    def _archive_api_payload(
        *,
        account_emails: list[str],
        window_days: int,
        sender_filter: str,
        priority_filter: str,
        doc_kind_filter: str,
        confidence_band: str,
        page: int,
        per_page: int,
    ) -> dict[str, object]:
        if not account_emails or window_days <= 0:
            return {"items": [], "total": 0, "page": 1, "pages": 1}
        since_ts = datetime.now(timezone.utc).timestamp() - (window_days * 86_400)
        interpretation_rows = _scoped_event_rows(
            account_emails=account_emails,
            event_type=EventType.MESSAGE_INTERPRETATION.value,
            since_ts=since_ts,
        )
        latest_interpretations: dict[int, dict[str, object]] = {}
        for row in interpretation_rows:
            email_id = int(row.get("email_id") or 0)
            if email_id and email_id not in latest_interpretations:
                latest_interpretations[email_id] = row
        received_rows = _scoped_event_rows(
            account_emails=account_emails,
            event_type=EventType.EMAIL_RECEIVED.value,
            since_ts=since_ts,
        )
        latest_received: dict[int, dict[str, object]] = {}
        for row in received_rows:
            email_id = int(row.get("email_id") or 0)
            if email_id and email_id not in latest_received:
                latest_received[email_id] = row
        items = [
            _archive_item_from_events(
                interpretation_row=row,
                received_row=latest_received.get(email_id),
            )
            for email_id, row in latest_interpretations.items()
        ]
        # Match only what the row already displays (issuer label / masked
        # sender), so the filter cannot probe whether a raw address exists.
        sender_search = sender_filter.strip().lower()
        filtered: list[dict[str, object]] = []
        for item in items:
            if sender_search:
                haystack = " ".join(
                    [
                        str(item.get("sender_display") or ""),
                        str(item.get("issuer_display") or ""),
                    ]
                ).lower()
                if sender_search not in haystack:
                    continue
            if priority_filter and item.get("priority") != priority_filter:
                continue
            if doc_kind_filter and item.get("doc_kind") != doc_kind_filter:
                continue
            if confidence_band and _archive_confidence_band(item.get("confidence")) != confidence_band:
                continue
            filtered.append(item)
        filtered.sort(
            key=lambda item: (
                -float(item.get("received_ts") or 0.0),
                -int(item.get("message_id") or 0),
            )
        )
        resolved_page = max(1, int(page))
        resolved_per_page = max(1, min(int(per_page or ARCHIVE_PAGE_SIZE), 100))
        total = len(filtered)
        pages = max(1, int(math.ceil(total / resolved_per_page))) if total else 1
        if resolved_page > pages:
            resolved_page = pages
        start = (resolved_page - 1) * resolved_per_page
        end = start + resolved_per_page
        page_items = filtered[start:end]
        return {
            "items": page_items,
            "total": total,
            "page": resolved_page,
            "pages": pages,
            "per_page": resolved_per_page,
        }

    def _archive_detail_payload(
        *,
        account_emails: list[str],
        message_id: int,
    ) -> dict[str, object] | None:
        interpretation_rows = _scoped_event_rows(
            account_emails=account_emails,
            event_type=EventType.MESSAGE_INTERPRETATION.value,
            email_id=message_id,
            limit=1,
        )
        if not interpretation_rows:
            return None
        received_rows = _scoped_event_rows(
            account_emails=account_emails,
            event_type=EventType.EMAIL_RECEIVED.value,
            email_id=message_id,
            limit=1,
        )
        item = _archive_item_from_events(
            interpretation_row=interpretation_rows[0],
            received_row=received_rows[0] if received_rows else None,
        )
        return {
            "message_id": item["message_id"],
            "interpretation_summary": item["interpretation_summary"],
            "why_classified": item["why_classified"],
            "key_facts": {
                "amount": item["amount_display"] or None,
                "due_date": item["due_date"] or None,
                "counterparty": item["issuer_display"] or None,
                "reference": item["reference"] or None,
            },
            "confidence": item["confidence"],
            "issuer_display": item["issuer_display"],
            "low_confidence_warning": item["low_confidence_warning"],
        }

    def _telegram_delivery_unknown_count(
        account_emails: list[str], *, since_ts: float, channel: str = "Telegram"
    ) -> int | None:
        """Emails whose message may or may not have arrived (WP1a).

        Same evidence as NotificationSLAResult.unknown_24h: TELEGRAM_FAILED
        events with delivery_state "unknown", minus emails delivered after all.
        A count only; None when events_v1 cannot be read.
        """
        payload_expr = "COALESCE(NULLIF(failed.payload_json, ''), failed.payload)"
        query = (
            "SELECT COUNT(DISTINCT failed.email_id) FROM events_v1 AS failed "
            "WHERE failed.event_type = ? AND failed.ts_utc >= ? "
            "AND failed.email_id IS NOT NULL "
            f"AND CASE WHEN json_valid({payload_expr}) "
            f"THEN json_extract({payload_expr}, '$.delivery_state') END = 'unknown' "
            f"AND CASE WHEN json_valid({payload_expr}) THEN CASE "
            f"WHEN json_extract({payload_expr}, '$.channel') = 'MAX' "
            f"OR json_extract({payload_expr}, '$.mode') = 'max' THEN 'MAX' "
            "ELSE 'Telegram' END END = ? "
            "AND NOT EXISTS (SELECT 1 FROM events_v1 AS delivered "
            "WHERE delivered.event_type = ? AND delivered.email_id = failed.email_id)"
        )
        params: list[object] = [
            EventType.TELEGRAM_FAILED.value,
            float(since_ts),
            channel,
            EventType.TELEGRAM_DELIVERED.value,
        ]
        if account_emails:
            placeholders = ", ".join(["?"] * len(account_emails))
            query += f" AND failed.account_id IN ({placeholders})"
            params.extend(account_emails)
        try:
            with _open_readonly_connection(app.config["DB_PATH"]) as conn:
                row = conn.execute(query, params).fetchone()
        except sqlite3.Error as exc:
            logger.warning(
                "web_health_delivery_unknown_unavailable",
                extra={"error": type(exc).__name__},
            )
            return None
        return int(row[0] or 0) if row else 0

    def _delivery_activity(account_emails: list[str], since: float) -> dict[str, dict[str, float]]:
        # The event names predate MAX. Use the recorded channel, never today's
        # config, to assign a historical success or failure to its transport.
        filters = ""
        params: list[object] = [
            EventType.TELEGRAM_DELIVERED.value, EventType.TELEGRAM_FAILED.value, since
        ]
        if account_emails:
            filters = " AND account_id IN (" + ",".join("?" for _ in account_emails) + ")"
            params.extend(account_emails)
        query = """
            WITH deliveries AS (
                SELECT event_type, ts_utc, COALESCE(NULLIF(payload_json, ''), payload) AS data
                FROM events_v1 WHERE event_type IN (?, ?) AND ts_utc >= ?
        """ + filters + """
            )
            SELECT CASE WHEN json_valid(data) THEN COALESCE(
                json_extract(data, '$.channel'),
                CASE WHEN json_extract(data, '$.mode') = 'max' THEN 'MAX' END
            ) END AS channel, event_type, MAX(ts_utc)
            FROM deliveries GROUP BY 1, 2
        """
        result: dict[str, dict[str, float]] = {}
        try:
            with _open_readonly_connection(app.config["DB_PATH"]) as conn:
                for channel, event, timestamp in conn.execute(query, params):
                    if channel in ("Telegram", "MAX"):
                        result.setdefault(channel, {})[event] = float(timestamp)
        except sqlite3.Error as exc:
            logger.warning("delivery_activity_unavailable", extra={"error": type(exc).__name__})
        return result

    def _unknown_reminders(account_emails: list[str]) -> int | None:
        query = (
            "SELECT COUNT(*) FROM telegram_snooze s JOIN emails e ON e.id = s.email_id "
            "WHERE s.status = 'unknown'"
        )
        if account_emails:
            query += " AND e.account_email IN (" + ",".join("?" for _ in account_emails) + ")"
        try:
            with _open_readonly_connection(app.config["DB_PATH"]) as conn:
                if not conn.execute(
                    "SELECT 1 FROM sqlite_master WHERE type='table' AND name='telegram_snooze'"
                ).fetchone():
                    return 0
                return int(conn.execute(query, account_emails).fetchone()[0])
        except sqlite3.Error as exc:
            logger.warning("reminder_health_unavailable", extra={"error": type(exc).__name__})
            return None

    def _health_status_payload(
        account_emails: list[str],
        *,
        window_days: int,
        now: datetime | None = None,
    ) -> dict[str, object]:
        now_dt = now or datetime.now(timezone.utc)
        now_ts = now_dt.timestamp()

        def _component_status(
            last_ok: object,
            *,
            explicit_status: str = "",
            hard_down: bool = False,
            degraded: bool = False,
            use_age_threshold: bool = True,
        ) -> str:
            normalized_status = str(explicit_status or "").strip().lower()
            if normalized_status in {"unknown", "unavailable", "disabled", "not configured"}:
                return normalized_status
            parsed = _parse_datetime_value(last_ok)
            if hard_down:
                return "down"
            if not use_age_threshold and normalized_status:
                if normalized_status in {"warn", "degraded", "partial"}:
                    return "degraded"
                if normalized_status in {"ok", "live", "success"}:
                    return "ok"
            if parsed is None:
                return "unknown"
            age_seconds = max(now_ts - parsed.timestamp(), 0.0)
            if age_seconds > 3600:
                return "down"
            if degraded or age_seconds > 600:
                return "degraded"
            return "ok"

        account_clause = ""
        account_params: list[object] = []
        if account_emails:
            placeholders = ", ".join(["?"] * len(account_emails))
            account_clause = f" AND account_id IN ({placeholders})"
            account_params.extend(account_emails)

        latest_imap_event: dict[str, object] | None = None
        try:
            with _open_readonly_connection(app.config["DB_PATH"]) as conn:
                conn.row_factory = sqlite3.Row
                row = conn.execute(
                    (
                        "SELECT ts, ts_utc, payload_json FROM events_v1 "
                        "WHERE event_type = ?"
                        f"{account_clause} "
                        "ORDER BY ts_utc DESC LIMIT 1"
                    ),
                    (EventType.IMAP_HEALTH.value, *account_params),
                ).fetchone()
                latest_imap_event = dict(row) if row is not None else None
                cooldown_row = conn.execute(
                    (
                        "SELECT ts, ts_utc, payload_json FROM events_v1 "
                        "WHERE event_type = ? "
                        "AND json_extract(payload_json, '$.subtype') = 'cooldown'"
                        f"{account_clause} "
                        "ORDER BY ts_utc DESC LIMIT 1"
                    ),
                    (EventType.IMAP_HEALTH.value, *account_params),
                ).fetchone()
        except sqlite3.Error:
            cooldown_row = None

        imap_payload = _imap_health_payload(account_emails)
        pipeline_payload = _pipeline_health_payload(account_emails)
        summary = _health_summary_payload(
            account_emails=account_emails,
            window_days=max(1, window_days),
            reveal_pii=False,
            mode="basic",
        )
        current = summary.get("current") if isinstance(summary, Mapping) else None
        status_strip = summary.get("status_strip") if isinstance(summary, Mapping) else None
        incidents = _health_incidents_payload(
            account_emails=account_emails,
            window_days=max(1, window_days),
            reveal_pii=False,
            mode="basic",
        )
        incident_by_component: dict[str, dict[str, object]] = {}
        for incident in incidents:
            name = str(incident.get("component") or "").strip()
            if name and name not in incident_by_component:
                incident_by_component[name] = incident

        last_snapshot_ts = (
            current.get("ts_end_utc")
            if isinstance(current, Mapping)
            else None
        )
        projection_stale = mark_as_stale(
            source="processing_spans",
            snapshot_ts=last_snapshot_ts,
            now_ts=now_ts,
            threshold_seconds=PROCESSING_SPANS_STALE_SECONDS,
            context="web_health_status",
            logger_=logger,
        )
        evidence_since_ts = now_ts - (max(1, int(window_days)) * 86_400)
        telegram_canonical_evidence = bool(
            _scoped_event_rows(
                account_emails=account_emails,
                event_type=EventType.TELEGRAM_DELIVERED.value,
                since_ts=evidence_since_ts,
                limit=1,
            )
            or _scoped_event_rows(
                account_emails=account_emails,
                event_type=EventType.TELEGRAM_FAILED.value,
                since_ts=evidence_since_ts,
                limit=1,
            )
        )
        llm_canonical_evidence = bool(
            _scoped_event_rows(
                account_emails=account_emails,
                event_type=EventType.DECISION_TRACE_RECORDED.value,
                since_ts=evidence_since_ts,
                limit=1,
            )
            or _scoped_event_rows(
                account_emails=account_emails,
                event_type=EventType.MESSAGE_INTERPRETATION.value,
                since_ts=evidence_since_ts,
                limit=1,
            )
        )
        component_canonical_evidence = {
            "Telegram": telegram_canonical_evidence,
            "DB": bool(app.config["DB_PATH"].exists()),
            "LLM": llm_canonical_evidence,
        }
        telegram_delivery_unknown_24h = _telegram_delivery_unknown_count(
            account_emails, since_ts=now_ts - 86_400
        )
        max_unknown = _telegram_delivery_unknown_count(
            account_emails, since_ts=now_ts - 86_400, channel="MAX"
        )
        activity = _delivery_activity(account_emails, evidence_since_ts)
        active_channel = read_route_status(app.config.get("SETTINGS_CONFIG_DIR")).get("channel")
        latest_imap_payload: dict[str, object] = {}
        if latest_imap_event and latest_imap_event.get("payload_json"):
            try:
                loaded = json.loads(str(latest_imap_event.get("payload_json") or "{}"))
                if isinstance(loaded, dict):
                    latest_imap_payload = loaded
            except (TypeError, ValueError):
                latest_imap_payload = {}
        imap_status = _component_status(
            imap_payload.get("last_success_ts"),
            explicit_status=str(imap_payload.get("status") or ""),
            hard_down=imap_payload.get("status") == "down",
            degraded=imap_payload.get("status") == "degraded",
        )
        components: list[dict[str, object]] = []
        imap_last_ok = _parse_datetime_value(imap_payload.get("last_success_ts"))
        components.append(
            {
                "name": "IMAP",
                "status": imap_status,
                "status_class": _status_class_for_label(imap_status),
                "last_ok": imap_last_ok.isoformat() if imap_last_ok else None,
                "last_ok_relative": _format_relative_time(imap_payload.get("last_success_ts")),
                "detail": None
                if imap_status == "ok"
                else _humanize_health_detail_localized(
                    "IMAP",
                    subtype=str(latest_imap_payload.get("subtype") or ""),
                    detail=str(latest_imap_payload.get("detail") or ""),
                    status=imap_status,
                    locale=str(app.config.get("UI_LOCALE") or DEFAULT_LOCALE),
                ),
                "truth_source": "events_v1",
                "canonical_evidence": True,
                "stale": False,
                "snapshot_age_seconds": None,
            }
        )

        # New evidence is channel-specific. Keep the old snapshot fallback
        # when only legacy (untagged) history is available.
        if activity or active_channel == "MAX":
            for channel, count in (("Telegram", telegram_delivery_unknown_24h), ("MAX", max_unknown)):
                if not (channel in activity or channel == active_channel or count):
                    continue
                data = activity.get(channel, {})
                success = data.get(EventType.TELEGRAM_DELIVERED.value)
                failure = data.get(EventType.TELEGRAM_FAILED.value)
                status = "ok" if success else "unknown"
                if failure and (not success or failure >= success):
                    status = "degraded"
                last_ok = _parse_datetime_value(success)
                detail = _humanize_health_detail_localized(
                    "Telegram", status=status, locale=str(app.config.get("UI_LOCALE") or DEFAULT_LOCALE)
                ) if status != "ok" else None
                components.append({
                    "name": channel, "status": status, "status_class": _status_class_for_label(status),
                    "last_ok": last_ok.isoformat() if last_ok else None,
                    "last_ok_relative": _format_relative_time(success) if success else None,
                    "detail": detail.replace("Telegram", channel) if detail else None,
                    "delivery_unknown_24h": count, "truth_source": "events_v1",
                    "canonical_evidence": bool(data), "stale": False, "snapshot_age_seconds": None,
                })

        strip_entries = status_strip if isinstance(status_strip, Mapping) else {}
        for component_name, strip_key in (
            ("Telegram", "telegram"),
            ("DB", "db"),
            ("LLM", "llm"),
        ):
            if component_name == "Telegram" and (activity or active_channel == "MAX"):
                continue
            strip_status = (
                strip_entries.get(strip_key)
                if isinstance(strip_entries, Mapping)
                else None
            )
            status_text = (
                str(strip_status.get("text") or "")
                if isinstance(strip_status, Mapping)
                else ""
            )
            normalized_status_text = status_text.strip().lower()
            status = _component_status(
                last_snapshot_ts,
                explicit_status=normalized_status_text,
                hard_down=normalized_status_text == "down",
                degraded=normalized_status_text in {"warn", "degraded", "partial"},
                use_age_threshold=False,
            )
            canonical_evidence = bool(
                component_canonical_evidence.get(component_name, False)
            )
            if (
                bool(projection_stale.get("stale"))
                and normalized_status_text
                and normalized_status_text
                not in {"unknown", "unavailable", "disabled", "not configured"}
                and not canonical_evidence
            ):
                assert_not_projection_source(
                    source="processing_spans",
                    context=f"web_health_component:{component_name.lower()}",
                    logger_=logger,
                )
                logger.warning(
                    "web_projection_without_canonical_evidence",
                    extra={
                        "component": component_name.lower(),
                        "source": "processing_spans.status_strip",
                        "snapshot_age_seconds": projection_stale.get("age_seconds"),
                    },
                )
            incident = incident_by_component.get(component_name, {})
            raw_detail = str(incident.get("symptom") or "").strip()
            component_last_ok = _parse_datetime_value(last_snapshot_ts)
            delivery_fields: dict[str, object] = (
                {"delivery_unknown_24h": telegram_delivery_unknown_24h}
                if component_name == "Telegram"
                else {}
            )
            components.append(
                {
                    "name": component_name,
                    "status": status,
                    "status_class": _status_class_for_label(status),
                    "last_ok": (
                        component_last_ok.isoformat() if component_last_ok else None
                    ),
                    "last_ok_relative": _format_relative_time(last_snapshot_ts),
                    "detail": None
                    if status == "ok"
                    else _humanize_health_detail_localized(
                        component_name,
                        detail=raw_detail,
                        status=status,
                        locale=str(app.config.get("UI_LOCALE") or DEFAULT_LOCALE),
                    ),
                    "truth_source": "processing_spans.status_strip",
                    "canonical_evidence": canonical_evidence,
                    "stale": bool(projection_stale.get("stale")),
                    "snapshot_age_seconds": projection_stale.get("age_seconds"),
                    **delivery_fields,
                }
            )

        scheduler_status = _component_status(
            pipeline_payload.get("last_processed_ts"),
            explicit_status=str(pipeline_payload.get("status") or ""),
            hard_down=pipeline_payload.get("status") == "down",
            degraded=pipeline_payload.get("status") == "degraded",
        )
        scheduler_last_ok = _parse_datetime_value(pipeline_payload.get("last_processed_ts"))
        components.append(
            {
                "name": "Scheduler / Digests",
                "status": scheduler_status,
                "status_class": _status_class_for_label(scheduler_status),
                "last_ok": (
                    scheduler_last_ok.isoformat() if scheduler_last_ok else None
                ),
                "last_ok_relative": _format_relative_time(
                    pipeline_payload.get("last_processed_ts")
                ),
                "detail": None
                if scheduler_status == "ok"
                else _humanize_health_detail_localized(
                    "Scheduler / Digests",
                    status=scheduler_status,
                    locale=str(app.config.get("UI_LOCALE") or DEFAULT_LOCALE),
                ),
                "truth_source": "events_v1",
                "canonical_evidence": True,
                "stale": False,
                "snapshot_age_seconds": None,
            }
        )

        cooldown_active = False
        cooldown_resume_at = None
        cooldown_reason = None
        if cooldown_row is not None:
            try:
                cooldown_payload = json.loads(str(cooldown_row["payload_json"] or "{}"))
            except (TypeError, ValueError):
                cooldown_payload = {}
            if isinstance(cooldown_payload, dict):
                cooldown_resume_at = (
                    str(cooldown_payload.get("cooldown_resume_at") or "").strip()
                    or str(cooldown_payload.get("resume_at") or "").strip()
                    or str(cooldown_payload.get("next_retry_at") or "").strip()
                    or None
                )
                cooldown_reason = _humanize_health_detail_localized(
                    "IMAP",
                    subtype="cooldown",
                    detail=str(cooldown_payload.get("detail") or ""),
                    status="degraded",
                    locale=str(app.config.get("UI_LOCALE") or DEFAULT_LOCALE),
                )
                if cooldown_resume_at is not None:
                    resume_dt = _parse_datetime_value(cooldown_resume_at)
                    cooldown_active = bool(resume_dt and resume_dt > now_dt)
        return {
            "components": components,
            "telegram_delivery_unknown_24h": telegram_delivery_unknown_24h,
            "max_delivery_unknown_24h": max_unknown,
            "unconfirmed_reminders": _unknown_reminders(account_emails),
            "cooldown_active": cooldown_active,
            "cooldown_resume_at": cooldown_resume_at,
            "cooldown_resume_relative": (
                _format_remaining_time(cooldown_resume_at, now=now_dt)
                if cooldown_active and cooldown_resume_at
                else None
            ),
            "cooldown_reason": cooldown_reason,
        }

    def _attention_payload(
        *,
        account_emails: list[str],
        window_days: int,
        sort_mode: str,
    ) -> dict[str, object]:
        totals_cache_key = (
            "attention_totals",
            str(app.config["DB_PATH"]),
            _db_change_token(app.config["DB_PATH"]),
            tuple(account_emails),
            window_days,
        )
        table_cache_key = (
            "attention_table",
            str(app.config["DB_PATH"]),
            _db_change_token(app.config["DB_PATH"]),
            tuple(account_emails),
            window_days,
            sort_mode,
        )
        cached_totals = _ATTENTION_TOTALS_CACHE.get(totals_cache_key)
        cached_entities = _ATTENTION_TABLE_CACHE.get(table_cache_key)
        if isinstance(cached_totals, Mapping) and isinstance(cached_entities, list):
            return {
                **cached_totals,
                "entities": cached_entities,
                "sort": sort_mode,
                "limit": 50,
            }
        analytics = _analytics()
        summary = analytics.attention_economics_summary(
            account_emails=account_emails,
            window_days=window_days,
            limit=50,
            sort=sort_mode,
            attention_cost_per_hour=float(
                app.config.get("ATTENTION_COST_PER_HOUR", 0.0)
            ),
        )
        totals_payload = {
            "window_days": summary.get("window_days"),
            "account_emails": summary.get("account_emails"),
            "limit": summary.get("limit"),
            "totals": summary.get("totals", {}),
            "lane_breakdown": summary.get("lane_breakdown", []),
            "top_contact_label": _mask_emails_in_text(
                summary.get("top_contact_label", "")
            ),
            "generated_at_utc": summary.get("generated_at_utc", ""),
        }
        _ATTENTION_TOTALS_CACHE.set(totals_cache_key, totals_payload)
        raw_entities = summary.get("entities", [])
        entities = [
            _display_safe_attention_entity(item)
            for item in (raw_entities if isinstance(raw_entities, list) else [])
            if isinstance(item, Mapping)
        ]
        _ATTENTION_TABLE_CACHE.set(table_cache_key, entities)
        return {
            **totals_payload,
            "entities": entities,
            "sort": sort_mode,
            "limit": summary.get("limit", 50),
        }

    def _budget_cockpit_payload(
        *,
        account_emails: list[str],
        window_days: int,
        trend_days: int,
    ) -> dict[str, object]:
        cache_key = (
            "cockpit_budgets",
            str(app.config["DB_PATH"]),
            _db_change_token(app.config["DB_PATH"]),
            tuple(account_emails),
            window_days,
            trend_days,
        )
        cached = _BUDGET_CACHE.get(cache_key)
        if isinstance(cached, Mapping):
            return dict(cached)
        analytics = _analytics()
        status = analytics.budgets_llm_status(
            account_emails=account_emails,
            window_days=window_days,
        )
        trend = analytics.budgets_llm_trend(
            account_emails=account_emails,
            days=trend_days,
        )
        accounts = status.get("accounts") if isinstance(status, Mapping) else None
        masked_accounts: list[dict[str, object]] = []
        if isinstance(accounts, list):
            for entry in accounts:
                if not isinstance(entry, Mapping):
                    continue
                account_label = (
                    entry.get("account_label") or entry.get("account_email") or ""
                )
                masked_label = _mask_email_address(account_label)
                sanitized = dict(entry)
                sanitized["account_label"] = masked_label or ""
                sanitized.pop("account_email", None)
                masked_accounts.append(sanitized)
        masked_status = dict(status) if isinstance(status, Mapping) else {}
        if masked_accounts:
            masked_status["accounts"] = masked_accounts
        payload = {"status": masked_status, "trend": trend}
        _BUDGET_CACHE.set(cache_key, payload)
        return payload

    def _triage_lane_payload(
        *,
        account_emails: list[str],
        window_days: int,
    ) -> dict[str, object]:
        cache_key = (
            "cockpit_lanes",
            str(app.config["DB_PATH"]),
            _db_change_token(app.config["DB_PATH"]),
            tuple(account_emails),
            window_days,
        )
        cached = _TRIAGE_LANES_CACHE.get(cache_key)
        if isinstance(cached, Mapping):
            return dict(cached)
        analytics = _analytics()
        payload = analytics.triage_lane_distribution(
            account_emails=account_emails,
            window_days=window_days,
        )
        _TRIAGE_LANES_CACHE.set(cache_key, payload)
        return payload

    def _health_summary_payload(
        *,
        account_emails: list[str],
        window_days: int,
        reveal_pii: bool,
        mode: str,
    ) -> dict[str, object]:
        cache_key = (
            "health_summary",
            str(app.config["DB_PATH"]),
            _db_change_token(app.config["DB_PATH"]),
            tuple(account_emails),
            window_days,
            mode,
            reveal_pii,
        )
        cached = _HEALTH_SUMMARY_CACHE.get(cache_key)
        if isinstance(cached, Mapping):
            return dict(cached)
        db_size_bytes = _db_size_bytes(app.config["DB_PATH"])
        summary: dict[str, object] = {
            "current": None,
            "status_strip": _status_strip_view(
                {
                    "system_mode": "unknown",
                    "gates_state": {},
                    "metrics_brief": {},
                    "updated_ts_utc": None,
                    "db_size_bytes": db_size_bytes,
                },
                now_ts=time.time(),
            ),
            "metrics_digest": {},
            "trend": [],
            "metrics_brief": {},
            "db_size_bytes": db_size_bytes,
        }
        if not account_emails:
            _HEALTH_SUMMARY_CACHE.set(cache_key, summary)
            return summary

        primary = account_emails[0]
        analytics = _analytics()
        try:
            current = analytics.processing_spans_health_current(
                account_email=primary,
                account_emails=account_emails,
                window_days=window_days,
            )
        except Exception as exc:
            logger.warning("health_summary_current_failed", extra={"error": str(exc)})
            current = None
        try:
            metrics_digest = analytics.processing_spans_metrics_digest(
                account_email=primary,
                account_emails=account_emails,
                window_days=window_days,
            )
        except Exception as exc:
            logger.warning("health_summary_metrics_failed", extra={"error": str(exc)})
            metrics_digest = {}
        try:
            trend = analytics.processing_spans_health_timeline(
                account_email=primary,
                account_emails=account_emails,
                window_days=window_days,
                limit=5,
            )
        except Exception as exc:
            logger.warning("health_summary_timeline_failed", extra={"error": str(exc)})
            trend = []
        status_payload = {
            "system_mode": current.get("system_mode") if current else "unknown",
            "gates_state": current.get("gates_state") if current else {},
            "metrics_brief": current.get("metrics_brief") if current else {},
            "updated_ts_utc": current.get("ts_end_utc") if current else None,
            "db_size_bytes": db_size_bytes,
        }
        summary = {
            "current": current,
            "status_strip": _status_strip_view(status_payload, now_ts=time.time()),
            "metrics_digest": metrics_digest,
            "trend": trend,
            "metrics_brief": current.get("metrics_brief") if current else {},
            "db_size_bytes": db_size_bytes,
        }
        _HEALTH_SUMMARY_CACHE.set(cache_key, summary)
        return summary

    def _health_incidents_payload(
        *,
        account_emails: list[str],
        window_days: int,
        reveal_pii: bool,
        mode: str,
    ) -> list[dict[str, object]]:
        cache_key = (
            "health_incidents",
            str(app.config["DB_PATH"]),
            _db_change_token(app.config["DB_PATH"]),
            tuple(account_emails),
            window_days,
            mode,
            reveal_pii,
        )
        cached = _HEALTH_INCIDENT_CACHE.get(cache_key)
        if isinstance(cached, list):
            return cached
        if not account_emails:
            _HEALTH_INCIDENT_CACHE.set(cache_key, [])
            return []
        primary = account_emails[0]
        analytics = _analytics()
        try:
            raw_incidents = analytics.processing_spans_recent_errors(
                account_email=primary,
                account_emails=account_emails,
                window_days=window_days,
                limit=10,
            )
        except Exception as exc:
            logger.warning("health_incidents_failed", extra={"error": str(exc)})
            raw_incidents = []
        incidents = _health_incidents_view(raw_incidents)[:5]
        _HEALTH_INCIDENT_CACHE.set(cache_key, incidents)
        return incidents

    def _health_component_payload(
        *,
        current: Mapping[str, object] | None,
        status_strip: Mapping[str, object] | None,
        incidents: list[dict[str, object]],
        account_emails: list[str],
        window_days: int,
        reveal_pii: bool,
        mode: str,
    ) -> list[dict[str, object]]:
        cache_key = (
            "health_components",
            str(app.config["DB_PATH"]),
            _db_change_token(app.config["DB_PATH"]),
            tuple(account_emails),
            window_days,
            mode,
            reveal_pii,
        )
        cached = _HEALTH_COMPONENT_CACHE.get(cache_key)
        if isinstance(cached, list):
            return cached
        components = _health_component_matrix_view(
            current=current,
            status_strip=status_strip,
            incidents=incidents,
        )
        _HEALTH_COMPONENT_CACHE.set(cache_key, components)
        return components

    @app.route("/api/v1/cockpit/budgets", methods=["GET"])
    @app.route("/api/cockpit/budgets", methods=["GET"])
    def api_cockpit_budgets():
        account_emails, window_days, _, error = _validate_attention_params(
            args=request.args
        )
        if error:
            resp = jsonify({"error": error})
            resp.status_code = 400
            return resp
        trend_days, trend_error = _parse_window_days(
            request.args.get("days"), 30, allowed=ALLOWED_WINDOWS
        )
        if trend_error:
            resp = jsonify({"error": trend_error})
            resp.status_code = 400
            return resp
        resolved_window = window_days or 30
        resolved_trend = trend_days or 30
        payload = _budget_cockpit_payload(
            account_emails=account_emails,
            window_days=resolved_window,
            trend_days=resolved_trend,
        )
        return jsonify(
            {
                "window_days": resolved_window,
                "account_emails": _mask_account_emails(account_emails),
                "status": payload.get("status", {}),
                "trend": payload.get("trend", {}),
            }
        )

    @app.route("/api/v1/cockpit/lanes", methods=["GET"])
    @app.route("/api/cockpit/lanes", methods=["GET"])
    def api_cockpit_lanes():
        account_emails, window_days, _, error = _validate_attention_params(
            args=request.args
        )
        if error:
            resp = jsonify({"error": error})
            resp.status_code = 400
            return resp
        resolved_window = window_days or 30
        payload = _triage_lane_payload(
            account_emails=account_emails,
            window_days=resolved_window,
        )
        return jsonify(
            {
                "window_days": resolved_window,
                "account_emails": _mask_account_emails(account_emails),
                "distribution": payload,
            }
        )

    @app.route("/api/v1/cockpit/decision-trace", methods=["GET"])
    def api_cockpit_decision_trace():
        raw_email_id = (request.args.get("email_id") or "").strip()
        if not raw_email_id.isdigit():
            return jsonify({"error": "email_id is required"}), 400
        email_id = int(raw_email_id)
        traces, updated = _decision_trace_payload(app.config["DB_PATH"], email_id)
        histogram, histogram_updated = _decision_trace_histogram(app.config["DB_PATH"])
        return jsonify(
            {
                "email_id": email_id,
                "traces": traces,
                "last_updated_ts": updated,
                "histogram": histogram,
                "histogram_last_updated_ts": histogram_updated,
            }
        )

    @app.route("/api/v1/cockpit/calibration", methods=["GET"])
    def api_cockpit_calibration():
        days, days_error = _parse_window_days(
            request.args.get("days"), 30, allowed=ALLOWED_WINDOWS
        )
        if days_error:
            return jsonify({"error": days_error}), 400
        max_rows, limit_error = _parse_limit(
            request.args.get("max_rows"), default=1000, max_limit=2000, min_value=10
        )
        if limit_error:
            return jsonify({"error": limit_error}), 400
        report = compute_priority_calibration_report(
            db_path=app.config["DB_PATH"],
            days=days or 30,
            max_rows=max_rows or 1000,
        )
        return jsonify(report)

    @app.route("/api/v1/cockpit/decision-trace/health", methods=["GET"])
    def api_cockpit_decision_trace_health():
        limit, limit_error = _parse_limit(
            request.args.get("limit"), default=300, max_limit=1000, min_value=50
        )
        if limit_error:
            return jsonify({"error": limit_error}), 400
        payload = _decision_trace_health_payload(
            app.config["DB_PATH"], limit=limit or 300
        )
        return jsonify(payload)

    @app.route("/api/v1/observability/latency_summary", methods=["GET"])
    def api_latency_summary():
        account_email, account_emails, window_days, error = _validate_latency_params(
            args=request.args, require_account=True
        )
        if error:
            return jsonify({"error": error}), 400
        analytics = _analytics()
        summary = analytics.processing_spans_metrics_digest(
            account_email=account_email,
            account_emails=account_emails,
            window_days=window_days or 7,
        )
        recent_errors = analytics.processing_spans_recent_errors(
            account_email=account_email,
            account_emails=account_emails,
            window_days=window_days or 7,
        )
        slowest = analytics.processing_spans_slowest(
            account_email=account_email,
            account_emails=account_emails,
            window_days=window_days or 7,
            limit=5,
        )
        return jsonify(
            {
                "window_days": window_days,
                "account_email": account_email,
                "account_emails": account_emails,
                "summary": summary,
                "recent_errors": recent_errors,
                "slowest": slowest,
            }
        )

    @app.route("/api/dashboard", methods=["GET"])
    def api_dashboard():
        return jsonify(_dashboard_payload())

    @app.route("/api/archive", methods=["GET"])
    def api_archive():
        dashboard_vars = _dashboard_vars()
        account_emails = _resolve_account_scope(dashboard_vars)
        window_raw = request.args.get("window_days")
        if window_raw is None and dashboard_vars.window_days:
            window_raw = str(dashboard_vars.window_days)
        window_days, _ = _parse_window_days(
            window_raw, default=7, allowed=ALLOWED_ARCHIVE_WINDOWS
        )
        sender_filter = (request.args.get("sender") or "").strip()
        priority_filter = str(request.args.get("priority") or "").strip().lower()
        if priority_filter not in ARCHIVE_PRIORITY_FILTERS:
            priority_filter = ""
        doc_kind_filter = str(request.args.get("doc_kind") or "").strip().lower()
        if doc_kind_filter not in ARCHIVE_DOC_KINDS:
            doc_kind_filter = ""
        confidence_band = str(request.args.get("confidence_band") or "").strip().lower()
        if confidence_band not in ARCHIVE_CONFIDENCE_FILTERS:
            confidence_band = ""
        per_page = max(1, min(int(request.args.get("per_page") or ARCHIVE_PAGE_SIZE), 100))
        return jsonify(
            _archive_api_payload(
                account_emails=account_emails,
                window_days=window_days or 7,
                sender_filter=sender_filter,
                priority_filter=priority_filter,
                doc_kind_filter=doc_kind_filter,
                confidence_band=confidence_band,
                page=_parse_page(request.args.get("page"), default=1),
                per_page=per_page,
            )
        )

    @app.route("/api/archive/<int:message_id>/detail", methods=["GET"])
    def api_archive_detail(message_id: int):
        dashboard_vars = _dashboard_vars()
        account_emails = _resolve_account_scope(dashboard_vars)
        payload = _archive_detail_payload(
            account_emails=account_emails,
            message_id=message_id,
        )
        if payload is None:
            return jsonify({"error": "message_not_found"}), 404
        return jsonify(payload)

    @app.route("/api/health/imap", methods=["GET"])
    def api_health_imap():
        account_scope = _resolve_account_scope(_dashboard_vars())
        return jsonify(_imap_health_payload(account_scope))

    @app.route("/api/health/pipeline", methods=["GET"])
    def api_health_pipeline():
        account_scope = _resolve_account_scope(_dashboard_vars())
        return jsonify(_pipeline_health_payload(account_scope))

    @app.route("/api/health/status", methods=["GET"])
    def api_health_status():
        dashboard_vars = _dashboard_vars()
        account_scope = _resolve_account_scope(dashboard_vars)
        window_days = dashboard_vars.window_days or 7
        return jsonify(
            _health_status_payload(account_scope, window_days=max(1, window_days))
        )

    @app.route("/api/v1/observability/health_timeline", methods=["GET"])
    def api_health_timeline():
        account_email, account_emails, window_days, error = _validate_latency_params(
            args=request.args, require_account=True, window_default=7
        )
        if error:
            return jsonify({"error": error}), 400
        analytics = _analytics()
        resolved_window = window_days or 30
        current = analytics.processing_spans_health_current(
            account_email=account_email,
            account_emails=account_emails,
            window_days=resolved_window,
        )
        timeline = analytics.processing_spans_health_timeline(
            account_email=account_email,
            account_emails=account_emails,
            window_days=resolved_window,
        )
        return jsonify(
            {
                "window_days": resolved_window,
                "account_email": account_email,
                "account_emails": account_emails,
                "current": current,
                "timeline": timeline,
            }
        )

    @app.route("/api/v1/events/timeline", methods=["GET"])
    def api_events_timeline():
        account_email, account_emails, window_days, error = _validate_latency_params(
            args=request.args, require_account=True, window_default=30
        )
        if error:
            return jsonify({"error": error}), 400
        limit, limit_error = _parse_limit(
            request.args.get("limit"), default=200, max_limit=500
        )
        if limit_error:
            return jsonify({"error": limit_error}), 400
        resolved_window = window_days or 30
        analytics = _analytics()
        items = analytics.events_timeline(
            account_email=account_email,
            account_emails=account_emails,
            window_days=resolved_window,
            limit=limit or 0,
        )
        return jsonify(
            {
                "window_days": resolved_window,
                "account_email": account_email,
                "account_emails": account_emails,
                "items": items,
            }
        )

    def _relationship_user_label() -> str:
        """Label of the graph node for the user, in the dashboard language."""
        return i18n_t(
            "web.relationships.you",
            locale=str(app.config.get("UI_LOCALE") or DEFAULT_LOCALE),
        )

    @app.route("/api/v1/relationships/graph", methods=["GET"])
    def api_relationships_graph():
        account_email, account_emails, window_days, error = _validate_latency_params(
            args=request.args, require_account=True, window_default=30
        )
        if error:
            resp = jsonify({"error": error})
            resp.status_code = 400
            return resp
        limit, limit_error = _parse_limit(
            request.args.get("limit"), default=50, max_limit=200
        )
        if limit_error:
            resp = jsonify({"error": limit_error})
            resp.status_code = 400
            return resp
        analytics = _analytics()
        graph = analytics.relationship_graph(
            account_email=account_email,
            account_emails=account_emails,
            window_days=window_days or 30,
            limit=limit or 50,
            user_label=_relationship_user_label(),
        )
        return jsonify(graph)

    @app.route("/api/v1/relationships/contact", methods=["GET"])
    def api_relationship_contact():
        account_email, account_emails, window_days, error = _validate_latency_params(
            args=request.args, require_account=True, window_default=30
        )
        if error:
            resp = jsonify({"error": error})
            resp.status_code = 400
            return resp
        contact_id = request.args.get("contact_id", "")
        if not contact_id:
            resp = jsonify({"error": "contact_id is required"})
            resp.status_code = 400
            return resp
        analytics = _analytics()
        detail = analytics.relationship_contact_detail(
            account_email=account_email,
            account_emails=account_emails,
            contact_id=contact_id,
            window_days=window_days or 30,
        )
        if not detail:
            resp = jsonify({"error": "contact unavailable"})
            resp.status_code = 404
            return resp
        return jsonify(detail)

    @app.route("/api/v1/intelligence/attention_economics", methods=["GET"])
    def api_attention_economics():
        account_emails, window_days, sort_mode, error = _validate_attention_params(
            args=request.args
        )
        if error:
            resp = jsonify({"error": error})
            resp.status_code = 400
            return resp
        summary = _attention_payload(
            account_emails=account_emails,
            window_days=window_days or 30,
            sort_mode=sort_mode,
        )
        return jsonify(summary)

    @app.route("/api/v1/intelligence/learning_summary", methods=["GET"])
    def api_learning_summary():
        accounts = _available_accounts(app.config["DB_PATH"])
        default_account = accounts[0] if accounts else None
        account_email, account_emails, window_days, limit, error = (
            _validate_learning_params(
                args=request.args, default_account=default_account
            )
        )
        if error:
            resp = jsonify({"error": error})
            resp.status_code = 400
            return resp
        analytics = _analytics()
        summary = analytics.behavioral_metrics_summary(
            account_email=account_email,
            account_emails=account_emails,
            window_days=window_days or 30,
            now_ts=datetime.now(timezone.utc).timestamp(),
        )
        return jsonify(summary)

    @app.route("/api/v1/intelligence/learning_timeline", methods=["GET"])
    def api_learning_timeline():
        accounts = _available_accounts(app.config["DB_PATH"])
        default_account = accounts[0] if accounts else None
        account_email, account_emails, window_days, limit, error = (
            _validate_learning_params(
                args=request.args, default_account=default_account
            )
        )
        if error:
            resp = jsonify({"error": error})
            resp.status_code = 400
            return resp
        analytics = _analytics()
        timeline = analytics.learning_timeline(
            account_email=account_email,
            account_emails=account_emails,
            window_days=window_days or 30,
            limit=limit or 50,
            now_ts=datetime.now(timezone.utc).timestamp(),
        )
        return jsonify(timeline)

    @app.route("/latency", methods=["GET"])
    def latency():
        dashboard_vars = _dashboard_vars()
        accounts = _available_accounts(app.config["DB_PATH"])
        default_account = accounts[0] if accounts else None
        account_email_arg = (request.args.get("account_email") or "").strip()
        resolved_account = account_email_arg or (
            dashboard_vars.account_emails[0] if dashboard_vars.account_emails else ""
        )
        if not resolved_account and default_account:
            resolved_account = default_account
        account_email, account_emails, window_days, error = _validate_latency_params(
            args={
                **{k: v for k, v in request.args.items()},
                "account_email": resolved_account,
                "account_emails": ",".join(dashboard_vars.account_emails),
                "window_days": str(dashboard_vars.window_days),
            },
            require_account=False,
            default_account=default_account,
            allowed_windows=None,
        )
        error_message = error or (
            "Select an account to view latency." if not account_email else ""
        )
        analytics = _analytics()
        summary: dict[str, object] | None = None
        recent_errors: list[dict[str, object]] = []
        slowest: list[dict[str, object]] = []
        activity_rows: list[dict[str, object]] = []
        reveal_pii = bool(app.config.get("WEB_OBSERVABILITY_ALLOW_PII")) and bool(
            dashboard_vars.pii
        )
        if not error_message and account_email:
            summary = analytics.processing_spans_metrics_digest(
                account_email=account_email,
                account_emails=account_emails,
                window_days=window_days or 7,
            )
            recent_errors = analytics.processing_spans_recent_errors(
                account_email=account_email,
                account_emails=account_emails,
                window_days=window_days or 7,
                limit=10,
            )
            slowest = analytics.processing_spans_slowest(
                account_email=account_email,
                account_emails=account_emails,
                window_days=window_days or 7,
                limit=5,
            )
            activity_rows = analytics.recent_mail_activity(
                account_email=account_email,
                account_emails=account_emails,
                window_days=window_days or 7,
                limit=dashboard_vars.limit or 25,
                reveal_pii=reveal_pii,
            )

        sample_size = int(summary.get("span_count") or 0) if summary else 0
        metrics_cards: list[dict[str, object]] = []
        stage_breakdown: list[dict[str, object]] = []
        slowest_rows: list[dict[str, object]] = []
        error_rows: list[dict[str, object]] = []
        activity_table_rows: list[dict[str, object]] = _build_activity_table_rows(
            activity_rows
        )

        if summary:
            metrics_cards = [
                {
                    "label": "Pipeline p50",
                    "value": _format_number(summary.get("total_duration_ms_p50")),
                    "suffix": "ms",
                },
                {
                    "label": "Pipeline p90",
                    "value": _format_number(summary.get("total_duration_ms_p90")),
                    "suffix": "ms",
                },
                {
                    "label": "Pipeline p95",
                    "value": _format_number(summary.get("total_duration_ms_p95")),
                    "suffix": "ms",
                },
                {
                    "label": "LLM p90",
                    "value": _format_number(summary.get("llm_latency_ms_p90")),
                    "suffix": "ms",
                },
                {
                    "label": "Error rate",
                    "value": _format_percent(summary.get("error_rate")),
                    "suffix": "%",
                },
                {
                    "label": "Fallback rate",
                    "value": _format_percent(summary.get("fallback_rate")),
                    "suffix": "%",
                },
                {
                    "label": "Quality avg",
                    "value": _format_number(summary.get("llm_quality_avg")),
                    "suffix": "score",
                },
                {
                    "label": "Samples",
                    "value": _format_number(sample_size),
                    "suffix": "spans",
                },
            ]
            total_avg = _safe_float(summary.get("total_duration_ms_avg")) or 0.0
            stage_stats = (
                summary.get("stage_durations") if isinstance(summary, dict) else {}
            )
            for stage_name in sorted(stage_stats.keys()):
                stats = stage_stats.get(stage_name) or {}
                avg = _safe_float(stats.get("avg")) or 0.0
                share_percent = 0.0
                if total_avg > 0:
                    share_percent = max(0.0, min(100.0, (avg / total_avg) * 100.0))
                stage_breakdown.append(
                    {
                        "name": stage_name,
                        "avg": _format_number(stats.get("avg")),
                        "p50": _format_number(stats.get("p50")),
                        "p90": _format_number(stats.get("p90")),
                        "p95": _format_number(stats.get("p95")),
                        "share": f"{share_percent:.1f}",
                    }
                )

        if slowest:
            sorted_slowest = sorted(
                slowest,
                key=lambda item: (
                    -(_safe_float(item.get("total_ms")) or 0.0),
                    -(_safe_float(item.get("started_at")) or 0.0),
                    str(item.get("span_id") or ""),
                ),
            )
            for item in sorted_slowest:
                slowest_rows.append(
                    {
                        "started": _format_ts_utc(item.get("started_at")),
                        "total_ms": _format_number(item.get("total_ms")),
                        "outcome": item.get("outcome") or "–",
                        "llm": " ".join(
                            part
                            for part in [
                                item.get("llm_provider"),
                                item.get("llm_model"),
                            ]
                            if part
                        )
                        or "–",
                        "snapshot": item.get("health_snapshot_id") or "–",
                    }
                )

        if recent_errors:
            sorted_errors = sorted(
                recent_errors,
                key=lambda item: (
                    -(_safe_float(item.get("ts_start")) or 0.0),
                    str(item.get("span_id") or ""),
                ),
            )
            for item in sorted_errors:
                error_rows.append(
                    {
                        "ts": _format_ts_utc(item.get("ts_start")),
                        "outcome": item.get("outcome") or "–",
                        "error_code": item.get("error_code") or "–",
                        "llm": " ".join(
                            part
                            for part in [
                                item.get("llm_provider"),
                                item.get("llm_model"),
                            ]
                            if part
                        )
                        or "–",
                        "total_ms": _format_number(item.get("total_duration_ms")),
                    }
                )

        scope_hint = None
        if account_email:
            scope_hint = f"{account_email} • last {window_days or 7} days"

        return _render_template(
            app,
            "latency.html",
            title=app.config["APP_TITLE"],
            page_title="Latency",
            error=error_message,
            scope_hint=scope_hint,
            dashboard_vars=dashboard_vars,
            account_options=accounts,
            account_email=account_email,
            account_emails_value=",".join(account_emails),
            window_options=[7, 30, 90],
            window_days=window_days or 7,
            metrics_cards=metrics_cards,
            stage_breakdown=stage_breakdown,
            slowest_spans=slowest_rows,
            recent_errors=error_rows,
            sample_size=sample_size,
            activity_rows=activity_table_rows,
            pii_allowed=bool(app.config.get("WEB_OBSERVABILITY_ALLOW_PII")),
            pii_enabled=reveal_pii,
        )

    @app.route("/attention", methods=["GET"])
    def attention():
        accounts = _available_accounts(app.config["DB_PATH"])
        default_account = accounts[0] if accounts else None
        account_emails, window_days, sort_mode, error = _validate_attention_params(
            args=request.args, default_account=default_account
        )
        error_message = error or ""
        if error_message:
            summary = {
                "window_days": window_days or 30,
                "account_emails": account_emails,
                "limit": 50,
                "sort": sort_mode,
                "totals": {
                    "estimated_read_minutes": 0.0,
                    "message_count": 0,
                    "estimated_cost": 0.0,
                },
                "entities": [],
                "lane_breakdown": [],
                "top_contact_label": "",
                "generated_at_utc": "",
            }
        else:
            summary = _attention_payload(
                account_emails=account_emails,
                window_days=window_days or 30,
                sort_mode=sort_mode,
            )
        generated_at = summary.get("generated_at_utc") or ""
        scope_hint = ""
        if account_emails:
            if len(account_emails) == 1:
                scope_hint = f"{account_emails[0]} • last {window_days or 30} days"
            else:
                scope_hint = (
                    f"{len(account_emails)} accounts • last {window_days or 30} days"
                )
        total_minutes = float(
            summary.get("totals", {}).get("estimated_read_minutes") or 0.0
        )
        total_hours = round(total_minutes / 60.0, 2)
        attention_cost = float(app.config.get("ATTENTION_COST_PER_HOUR", 0.0))
        csv_params: dict[str, str] = {
            "account_emails": ",".join(account_emails),
            "window_days": str(window_days or 30),
            "sort": sort_mode,
        }
        attention_csv_url = url_for("attention_csv", **csv_params)
        sort_options = [
            {"value": "time", "label": "time", "selected": sort_mode == "time"},
            {"value": "cost", "label": "cost", "selected": sort_mode == "cost"},
            {"value": "count", "label": "count", "selected": sort_mode == "count"},
        ]
        dashboard_vars = _dashboard_vars()
        return _render_template(
            app,
            "attention.html",
            title=app.config["APP_TITLE"],
            page_title="Attention economics",
            scope_hint=scope_hint,
            dashboard_vars=dashboard_vars,
            hide_limit=True,
            error=error_message or None,
            attention_url=url_for("attention"),
            attention_csv_url=attention_csv_url,
            account_emails_value=",".join(account_emails),
            window_days=window_days or 30,
            sort_options=sort_options,
            summary=summary,
            generated_at=generated_at,
            total_hours=total_hours,
            attention_cost_per_hour=attention_cost,
            lane_labels=LANE_LABELS,
        )

    @app.route("/attention.csv", methods=["GET"])
    def attention_csv():
        accounts = _available_accounts(app.config["DB_PATH"])
        default_account = accounts[0] if accounts else None
        account_emails, window_days, sort_mode, error = _validate_attention_params(
            args=request.args, default_account=default_account
        )
        if error:
            resp = jsonify({"error": error})
            resp.status_code = 400
            return resp
        summary = _attention_payload(
            account_emails=account_emails,
            window_days=window_days or 30,
            sort_mode=sort_mode,
        )
        rows = summary.get("entities", [])
        output = io.StringIO()
        writer = csv.writer(output)
        writer.writerow(
            ["Contact", "Emails", "Attention minutes", "Estimated cost", "Signals"]
        )
        for row in rows if isinstance(rows, list) else []:
            writer.writerow(
                [
                    str(row.get("entity_label") or ""),
                    int(row.get("message_count") or 0),
                    f"{float(row.get('estimated_read_minutes') or 0.0):.2f}",
                    str(row.get("estimated_cost") or ""),
                    str(row.get("signals") or ""),
                ]
            )
        csv_text = output.getvalue()
        response = Response(
            csv_text.encode("utf-8"), mimetype="text/csv; charset=utf-8"
        )
        response.headers = {"Content-Disposition": "attachment; filename=attention.csv"}
        return response

    @app.route("/learning", methods=["GET"])
    def learning():
        accounts = _available_accounts(app.config["DB_PATH"])
        default_account = accounts[0] if accounts else None
        account_email, account_emails, window_days, limit, error = (
            _validate_learning_params(
                args=request.args, default_account=default_account
            )
        )
        error_message = error or (
            "Account selection required" if not account_email else ""
        )
        analytics = _analytics()
        summary: dict[str, object] | None = None
        timeline: dict[str, object] | None = None
        calibration_report: dict[str, object] | None = None
        decision_trace_health: dict[str, object] | None = None
        if not error_message and account_email:
            now_ts = datetime.now(timezone.utc).timestamp()
            resolved_window = window_days or 30
            resolved_limit = limit or 50
            summary = analytics.behavioral_metrics_summary(
                account_email=account_email,
                account_emails=account_emails,
                window_days=resolved_window,
                now_ts=now_ts,
            )
            timeline = analytics.learning_timeline(
                account_email=account_email,
                account_emails=account_emails,
                window_days=resolved_window,
                limit=resolved_limit,
                now_ts=now_ts,
            )
            calibration_report = compute_priority_calibration_report(
                db_path=app.config["DB_PATH"],
                days=resolved_window,
                max_rows=1000,
                now_ts_utc=now_ts,
            )
            decision_trace_health = _decision_trace_health_payload(
                app.config["DB_PATH"], limit=300
            )
        account_options = _build_select_options(accounts, account_email)
        window_options = _build_window_options(window_days or 30)
        limit_value = str(limit or 50)
        error_block = (
            f'<div class="alert">{html.escape(error_message)}</div>'
            if error_message
            else ""
        )
        return _render_template(
            app,
            "learning.html",
            title=app.config["APP_TITLE"],
            static_url=_static_url(),
            latency_url=url_for("latency"),
            health_url=url_for("health"),
            attention_url=url_for("attention"),
            events_url=url_for("events"),
            relationships_url=url_for("relationships"),
            learning_url=url_for("learning"),
            error_block=error_block,
            account_options=account_options,
            account_emails_value=",".join(account_emails),
            window_options=window_options,
            limit_value=limit_value,
            summary=summary or {},
            timeline=timeline or {"items": []},
            calibration=calibration_report or {},
            decision_trace_health=decision_trace_health or {},
        )

    @app.route("/health", methods=["GET"])
    def health():
        dashboard_vars = _dashboard_vars()
        accounts = _available_accounts(app.config["DB_PATH"])
        default_account = accounts[0] if accounts else None
        account_email = (request.args.get("account_email") or "").strip()
        if not account_email and dashboard_vars.account_emails:
            account_email = dashboard_vars.account_emails[0]
        if not account_email:
            account_email = default_account or ""
        account_emails = dashboard_vars.account_emails or (
            [] if not account_email else [account_email]
        )
        if account_email and account_email not in account_emails:
            account_emails.append(account_email)
        account_emails = sorted({email for email in account_emails if email})
        window_days = dashboard_vars.window_days or 7
        reveal_pii = bool(app.config.get("WEB_OBSERVABILITY_ALLOW_PII")) and bool(
            dashboard_vars.pii
        )
        mode = _resolve_cockpit_mode(request, session)
        include_engineer = mode == "engineer"

        summary = _health_summary_payload(
            account_emails=account_emails,
            window_days=window_days,
            reveal_pii=reveal_pii,
            mode=mode,
        )
        current = summary.get("current") if isinstance(summary, Mapping) else None
        status_strip = (
            summary.get("status_strip") if isinstance(summary, Mapping) else None
        )
        metrics_digest = (
            summary.get("metrics_digest") if isinstance(summary, Mapping) else {}
        )
        metrics_brief = (
            summary.get("metrics_brief") if isinstance(summary, Mapping) else {}
        )
        trend = summary.get("trend") if isinstance(summary, Mapping) else []

        incidents = _health_incidents_payload(
            account_emails=account_emails,
            window_days=window_days,
            reveal_pii=reveal_pii,
            mode=mode,
        )
        health_status = _health_status_payload(
            account_emails=account_emails,
            window_days=window_days,
        )

        if isinstance(current, Mapping):
            system_mode = str(current.get("system_mode") or "")
            gates_state = (
                current.get("gates_state")
                if isinstance(current.get("gates_state"), Mapping)
                else {}
            )
            last_snapshot = _format_ts_utc(current.get("ts_end_utc"))
        else:
            system_mode = ""
            gates_state = {}
            last_snapshot = "–"
        health_header = {
            "mode": system_mode or "unknown",
            "mode_class": _status_class_for_mode(system_mode),
            "last_snapshot": last_snapshot,
            "explanation": _health_mode_explanation(system_mode, gates_state),
        }

        health_signals = _health_golden_signals_view(
            summary=metrics_digest if isinstance(metrics_digest, Mapping) else {},
            metrics_brief=metrics_brief if isinstance(metrics_brief, Mapping) else {},
        )
        trend_rows = _health_trend_view(trend if isinstance(trend, list) else [])

        engineer_timeline_rows: list[dict[str, object]] = []
        if include_engineer and account_emails:
            analytics = _analytics()
            engineer_timeline = analytics.processing_spans_health_timeline(
                account_email=account_emails[0],
                account_emails=account_emails,
                window_days=window_days,
                limit=200,
            )
            engineer_timeline_rows = _health_trend_view(engineer_timeline)

        scope_hint = None
        if account_email:
            scope_hint = f"{account_email} • last {window_days} days"

        def _mode_link(target: str) -> str:
            params = {k: v for k, v in request.args.items()}
            if "account_emails" not in params and account_emails:
                params["account_emails"] = ",".join(account_emails)
            if "window_days" not in params:
                params["window_days"] = str(window_days)
            if reveal_pii and "pii" not in params:
                params["pii"] = "1"
            params["mode"] = target
            return url_for("health", **params)

        error_message = ""
        if not account_emails:
            error_message = "Account scope required to display health snapshots."

        return _render_template(
            app,
            "health.html",
            title=app.config["APP_TITLE"],
            page_title="Health Cockpit",
            scope_hint=scope_hint,
            dashboard_vars=dashboard_vars,
            account_email=account_email,
            pii_allowed=bool(app.config.get("WEB_OBSERVABILITY_ALLOW_PII")),
            pii_enabled=reveal_pii,
            cockpit_mode=mode,
            mode_basic_url=_mode_link("basic"),
            mode_engineer_url=_mode_link("engineer"),
            engineer_mode=include_engineer,
            status_strip=status_strip or {},
            health_header=health_header,
            health_signals=health_signals,
            health_trend=trend_rows,
            engineer_timeline=engineer_timeline_rows,
            component_matrix=health_status.get("components") or [],
            unconfirmed_reminders=health_status.get("unconfirmed_reminders"),
            incidents=incidents,
            cooldown_active=bool(health_status.get("cooldown_active")),
            cooldown_resume_at=health_status.get("cooldown_resume_at"),
            cooldown_resume_relative=health_status.get("cooldown_resume_relative"),
            cooldown_reason=health_status.get("cooldown_reason"),
            status_refresh_ms=STATUS_STRIP_REFRESH_MS,
            health_refresh_ms=HEALTH_REFRESH_MS,
            error=error_message,
            hide_limit=True,
        )

    @app.route("/partial/health", methods=["GET"])
    def health_partial():
        dashboard_vars = _dashboard_vars()
        accounts = _available_accounts(app.config["DB_PATH"])
        default_account = accounts[0] if accounts else None
        account_email = (request.args.get("account_email") or "").strip()
        if not account_email and dashboard_vars.account_emails:
            account_email = dashboard_vars.account_emails[0]
        if not account_email:
            account_email = default_account or ""
        account_emails = dashboard_vars.account_emails or (
            [] if not account_email else [account_email]
        )
        if account_email and account_email not in account_emails:
            account_emails.append(account_email)
        account_emails = sorted({email for email in account_emails if email})
        window_days = dashboard_vars.window_days or 7
        reveal_pii = bool(app.config.get("WEB_OBSERVABILITY_ALLOW_PII")) and bool(
            dashboard_vars.pii
        )
        mode = _resolve_cockpit_mode(request, session)

        incidents = _health_incidents_payload(
            account_emails=account_emails,
            window_days=window_days,
            reveal_pii=reveal_pii,
            mode=mode,
        )
        health_status = _health_status_payload(
            account_emails=account_emails,
            window_days=window_days,
        )
        return _render_template(
            app,
            "partials/health_overview.html",
            component_matrix=health_status.get("components") or [],
            unconfirmed_reminders=health_status.get("unconfirmed_reminders"),
            incidents=incidents,
            cooldown_active=bool(health_status.get("cooldown_active")),
            cooldown_resume_at=health_status.get("cooldown_resume_at"),
            cooldown_resume_relative=health_status.get("cooldown_resume_relative"),
            cooldown_reason=health_status.get("cooldown_reason"),
        )

    @app.route("/events", methods=["GET"])
    def events():
        dashboard_vars = _dashboard_vars()
        account_emails = _resolve_account_scope(dashboard_vars)
        window_days, window_error = _parse_window_days(
            request.args.get("window_days"),
            default=30,
            allowed=ALLOWED_WINDOWS,
        )
        lane = _parse_lane(request.args.get("lane"))
        event_filter, filter_error = _parse_event_filter(request.args.get("type"))
        page = _parse_page(request.args.get("page"), default=1)
        reveal_pii = bool(app.config.get("WEB_OBSERVABILITY_ALLOW_PII")) and bool(
            dashboard_vars.pii
        )
        error_message = window_error or filter_error
        if not account_emails:
            error_message = error_message or "Account scope required to view events."

        adjusted_dashboard = DashboardVars(
            account_emails=account_emails,
            window_days=window_days or 30,
            limit=dashboard_vars.limit,
            pii=dashboard_vars.pii,
        )
        scope_hint = None
        if account_emails:
            scope_hint = f"{account_emails[0]} • last {window_days or 30} days"

        analytics = _analytics()
        narrative: dict[str, object] = {"groups": [], "total_groups": 0, "page": page}
        lane_counts: dict[str, int] = {key: 0 for key in LANE_KEYS}
        if not error_message and window_days:
            cache_key = (
                "events_narrative_lane",
                str(app.config["DB_PATH"]),
                tuple(account_emails),
                window_days,
                lane,
                event_filter,
                page,
                bool(reveal_pii),
                int(time.time()) // 15,
            )
            cached = _EVENTS_NARRATIVE_CACHE.get(cache_key)
            if isinstance(cached, Mapping):
                narrative = dict(cached)
            else:
                if hasattr(analytics, "lane_event_groups"):
                    narrative = analytics.lane_event_groups(
                        account_email=account_emails[0],
                        account_emails=account_emails,
                        window_days=window_days,
                        lane=lane,
                        event_filter=event_filter,
                        page=page,
                        page_size=EVENTS_GROUP_PAGE_SIZE,
                        reveal_pii=reveal_pii,
                    )
                else:
                    narrative = analytics.events_narrative_v1(
                        account_email=account_emails[0],
                        account_emails=account_emails,
                        window_days=window_days,
                        event_filter=event_filter,
                        page=page,
                        page_size=EVENTS_GROUP_PAGE_SIZE,
                        reveal_pii=reveal_pii,
                    )
                _EVENTS_NARRATIVE_CACHE.set(cache_key, narrative)
            if hasattr(analytics, "lane_counts"):
                lane_cache_key = (
                    "lane_counts",
                    str(app.config["DB_PATH"]),
                    tuple(account_emails),
                    window_days,
                )
                cached_counts = _COCKPIT_CACHE.get(lane_cache_key)
                if isinstance(cached_counts, Mapping):
                    lane_counts = {
                        key: int(cached_counts.get(key) or 0) for key in LANE_KEYS
                    }
                else:
                    lane_counts = analytics.lane_counts(
                        account_email=account_emails[0],
                        account_emails=account_emails,
                        window_days=window_days,
                    )
                    _COCKPIT_CACHE.set(lane_cache_key, lane_counts)

        groups: list[dict[str, object]] = []
        for group in narrative.get("groups", []):
            headline = group.get("headline") if isinstance(group, Mapping) else {}
            group_kind = group.get("group_kind")
            group_id = group.get("group_id")
            forensics_url = None
            if group_kind == "email":
                headline = _sanitize_event_headline(headline)
            if group_kind == "email" and group_id is not None:
                params = {
                    "account_emails": ",".join(account_emails),
                    "window_days": str(window_days or 30),
                }
                if reveal_pii:
                    params["pii"] = "1"
                params["id"] = str(int(group_id))
                forensics_url = url_for("email_detail_redirect", **params)
            status_label = ""
            if isinstance(headline, Mapping):
                if group_kind == "email":
                    status_label = str(headline.get("delivery_status") or "")
                else:
                    status_label = str(headline.get("status_label") or "")

            groups.append(
                {
                    "group_kind": group_kind,
                    "group_id": group_id,
                    "ts_first": _format_ts_utc(group.get("ts_first")),
                    "ts_last": _format_ts_utc(group.get("ts_last")),
                    "event_count": group.get("event_count") or 0,
                    "headline": headline or {},
                    "timeline": [
                        {
                            "ts": _format_ts_utc(item.get("ts_utc")),
                            "event_type": item.get("event_type") or "",
                            "stage": item.get("stage") or "",
                            "outcome": item.get("outcome") or "",
                            "notes_safe": item.get("notes_safe") or "",
                        }
                        for item in (group.get("timeline") or [])
                    ],
                    "forensics_url": forensics_url,
                    "status_label": status_label,
                    "status_class": _status_class_for_label(status_label),
                }
            )

        total_groups = int(narrative.get("total_groups") or 0)
        total_pages = (
            max(1, int(math.ceil(total_groups / EVENTS_GROUP_PAGE_SIZE)))
            if total_groups
            else 1
        )
        if page > total_pages:
            page = total_pages

        def _base_params() -> dict[str, str]:
            params: dict[str, str] = {}
            if account_emails:
                params["account_emails"] = ",".join(account_emails)
            if window_days:
                params["window_days"] = str(window_days)
            if lane:
                params["lane"] = lane
            if event_filter and event_filter != "all":
                params["type"] = event_filter
            if reveal_pii:
                params["pii"] = "1"
            return params

        base_params = _base_params()
        prev_url = None
        if page > 1:
            prev_params = dict(base_params)
            prev_params["page"] = str(page - 1)
            prev_url = url_for("events", **prev_params)
        next_url = None
        if page < total_pages:
            next_params = dict(base_params)
            next_params["page"] = str(page + 1)
            next_url = url_for("events", **next_params)

        return _render_template(
            app,
            "events.html",
            title=app.config["APP_TITLE"],
            page_title="Events Narrative",
            dashboard_vars=adjusted_dashboard,
            scope_hint=scope_hint,
            pii_allowed=bool(app.config.get("WEB_OBSERVABILITY_ALLOW_PII")),
            pii_enabled=reveal_pii,
            error=error_message,
            hide_limit=True,
            lane=lane,
            lane_pills=_build_lane_pills(
                selected_lane=lane,
                counts=lane_counts,
                base_params=base_params,
                endpoint="events",
            ),
            groups=groups,
            event_filter=event_filter,
            page=page,
            total_pages=total_pages,
            total_groups=total_groups,
            prev_url=prev_url,
            next_url=next_url,
            share_url=url_for("events", **base_params, page=page),
        )

    @app.route("/email", methods=["GET"])
    def email_detail_redirect():
        email_id_raw = request.args.get("id")
        try:
            email_id = int(email_id_raw or 0)
        except (TypeError, ValueError):
            email_id = 0
        if email_id <= 0:
            return redirect(url_for("archive"))
        params: dict[str, str] = {}
        for key in ("account_emails", "window_days", "status", "page", "mode", "pii"):
            value = request.args.get(key)
            if value:
                params[key] = value
        return redirect(url_for("email_details", email_id=email_id, **params))

    @app.route("/relationships", methods=["GET"])
    def relationships():
        accounts = _available_accounts(app.config["DB_PATH"])
        default_account = accounts[0] if accounts else None
        account_email, account_emails, window_days, error = _validate_latency_params(
            args=request.args,
            require_account=False,
            default_account=default_account,
            window_default=30,
        )
        limit, limit_error = _parse_limit(
            request.args.get("limit"), default=50, max_limit=200
        )
        error_message = (
            error
            or limit_error
            or ("Account selection required" if not account_email else "")
        )
        analytics = _analytics()
        graph: dict[str, object] | None = None
        if not error_message and account_email:
            graph = analytics.relationship_graph(
                account_email=account_email,
                account_emails=account_emails,
                window_days=window_days or 30,
                limit=limit or 50,
                user_label=_relationship_user_label(),
            )
        account_options = _build_select_options(accounts, account_email)
        window_options = _build_window_options(window_days or 30)
        limit_value = str(limit or 50)
        error_block = (
            f'<div class="alert">{html.escape(error_message)}</div>'
            if error_message
            else ""
        )
        return _render_template(
            app,
            "relationships.html",
            title=app.config["APP_TITLE"],
            static_url=_static_url(),
            latency_url=url_for("latency"),
            health_url=url_for("health"),
            attention_url=url_for("attention"),
            events_url=url_for("events"),
            relationships_url=url_for("relationships"),
            error_block=error_block,
            account_options=account_options,
            account_emails_value=",".join(account_emails),
            window_options=window_options,
            limit_value=limit_value,
            graph=graph or {},
        )

    @app.route("/relationships/contact", methods=["GET"])
    def relationships_contact():
        accounts = _available_accounts(app.config["DB_PATH"])
        default_account = accounts[0] if accounts else None
        account_email, account_emails, window_days, error = _validate_latency_params(
            args=request.args,
            require_account=False,
            default_account=default_account,
            window_default=30,
        )
        contact_id = request.args.get("contact_id", "")
        error_message = error or ("contact_id is required" if not contact_id else "")
        analytics = _analytics()
        detail: dict[str, object] | None = None
        if not error_message and account_email:
            detail = analytics.relationship_contact_detail(
                account_email=account_email,
                account_emails=account_emails,
                contact_id=contact_id,
                window_days=window_days or 30,
            )
            if not detail:
                error_message = "Contact unavailable"
        account_options = _build_select_options(accounts, account_email)
        window_options = _build_window_options(window_days or 30)
        error_block = (
            f'<div class="alert">{html.escape(error_message)}</div>'
            if error_message
            else ""
        )
        return _render_template(
            app,
            "relationships_contact.html",
            title=app.config["APP_TITLE"],
            static_url=_static_url(),
            latency_url=url_for("latency"),
            health_url=url_for("health"),
            attention_url=url_for("attention"),
            events_url=url_for("events"),
            relationships_url=url_for("relationships"),
            error_block=error_block,
            account_options=account_options,
            account_emails_value=",".join(account_emails),
            window_options=window_options,
            contact_id=html.escape(contact_id),
            detail=detail or {},
        )

    # Settings lane routes (/accounts); imported here, the module imports app.
    from mailbot_v26.web_observability.settings_api import register_settings_routes

    register_settings_routes(app, config_dir=config_dir)
    from mailbot_v26.web_observability.commands_page import register_commands_routes

    register_commands_routes(app)
    return app


def _build_access_urls(*, bind_address: str, port: int) -> tuple[str, str | None]:
    if _is_loopback_bind(bind_address):
        return f"http://127.0.0.1:{port}/", None
    if bind_address == "0.0.0.0":
        detected = get_primary_ipv4()
        local_url = f"http://127.0.0.1:{port}/"
        if detected:
            return local_url, f"http://{detected}:{port}/"
        return local_url, None
    try:
        parsed = ipaddress.ip_address(bind_address)
    except ValueError:
        return f"http://127.0.0.1:{port}/", None
    if parsed.version == 4 and parsed.is_private:
        return f"http://127.0.0.1:{port}/", f"http://{bind_address}:{port}/"
    return f"http://127.0.0.1:{port}/", None


def main() -> None:
    require_runtime_for("web_ui")
    parser = argparse.ArgumentParser(description="LetterBot.ru Observability Console")
    parser.add_argument("--db", type=Path, help="Path to SQLite database")
    parser.add_argument(
        "--config", type=Path, default=CONFIG_DIR, help="Config directory"
    )
    parser.add_argument("--config-yaml", type=Path, help="Path to config.yaml")
    parser.add_argument(
        "--bind", help="Bind address (default from settings.ini [web].host)"
    )
    parser.add_argument(
        "--port",
        type=int,
        help="Port to listen on (default from settings.ini [web].port)",
    )
    args = parser.parse_args()

    config_dir = args.config if args.config else CONFIG_DIR
    config_path = _resolve_yaml_config_path(args.config_yaml, config_dir)
    web_ui = _load_web_ui_settings(config_path)
    support_settings = _load_support_settings(config_path)
    if not web_ui.enabled:
        raise RuntimeError("web_ui.enabled=false: refusing to start Web UI")

    web_runtime = load_web_config(config_dir)
    local_smoke_bypass_enabled = _load_local_smoke_bypass_from_ini(config_dir)
    if local_smoke_bypass_enabled:
        logger.warning("WEB_UI_LOCAL_SMOKE_BYPASS_ACTIVE allow_local_smoke_bypass=true")

    bind_address = args.bind or web_runtime.host or web_ui.bind or "127.0.0.1"
    port = args.port or web_runtime.port or web_ui.port or 8787
    if not _is_loopback_bind(bind_address):
        if not web_ui.allow_lan:
            raise RuntimeError("web_ui.allow_lan=false: bind outside loopback refused")
        if not web_ui.allow_cidrs:
            raise RuntimeError("web_ui.allow_cidrs must be set when allow_lan=true")
        if not web_ui.prod_server:
            raise RuntimeError(
                "web_ui.prod_server=false: bind outside loopback requires waitress server (set web_ui.prod_server=true)"
            )
    if web_ui.allow_lan:
        logger.info(
            "WEB_UI_LAN_ENABLED bind=%s port=%s allow_cidrs=%s",
            bind_address,
            port,
            web_ui.allow_cidrs,
        )

    if web_ui.prod_server:
        require_runtime_for("web_ui_prod")

    secret_key, attention_cost = _load_web_ui_secrets(config_dir)
    env_password = str(os.environ.get("WEB_PASSWORD") or "").strip()
    yaml_password = str(web_ui.password or "").strip()
    ini_password = load_web_ui_password_from_ini(config_dir)
    if env_password:
        password = env_password
    elif ini_password:
        password = ini_password
    else:
        password = yaml_password
    if not password:
        logger.warning("web_ui_password_not_configured_using_empty_password")

    if args.db:
        db_path = args.db
    else:
        storage = load_storage_config(config_dir)
        db_path = storage.db_path

    local_url, lan_url = _build_access_urls(
        bind_address=str(bind_address), port=int(port)
    )
    logger.info("WEB_UI_URL_LOCAL %s", local_url)
    if lan_url:
        logger.info("WEB_UI_URL_LAN %s", lan_url)
        logger.info(
            "WEB_UI_FIREWALL_HINT Firewall may block incoming connections; see docs."
        )

    app = create_app(
        db_path=db_path,
        password=password,
        secret_key=secret_key,
        attention_cost_per_hour=attention_cost,
        api_token=web_ui.api_token,
        allow_cidrs=web_ui.allow_cidrs,
        config_dir=config_dir,
        config_path=config_path,
        log_path=runtime_log_path(),
        dist_root=app_root(),
        web_ui_bind=bind_address,
        web_ui_port=int(port),
        allow_local_smoke_bypass=local_smoke_bypass_enabled,
        support_settings=support_settings,
    )
    try:
        if web_ui.prod_server:
            from waitress import serve

            serve(app, host=str(bind_address), port=int(port))
            return

        app.run(
            host=str(bind_address),
            port=int(port),
            debug=False,
            use_reloader=False,
            threaded=True,
        )
    except OSError as exc:
        if "Address already in use" in str(exc):
            print(
                f"[ERROR] Port {port} is already in use. Open settings.ini in the config directory and change [web] port = ..."
            )
            raise SystemExit(1)
        raise


WEB_THREAD_READY_TIMEOUT_SECONDS = 15.0
# settings.ini [web] host outside loopback (the Settings page's "local
# network" switch) admits only private and link-local addresses; every such
# client still has to sign in with the dashboard password.
LAN_PRIVATE_CIDRS = (
    "10.0.0.0/8",
    "172.16.0.0/12",
    "192.168.0.0/16",
    "169.254.0.0/16",
    "fc00::/7",
    "fe80::/10",
)


def _web_start_failure_message(exc: BaseException, host: str, port: int) -> str:
    if isinstance(exc, SystemExit):
        # werkzeug prints the OS error and calls sys.exit() when bind() fails.
        reason = "the port is busy or the address is unavailable"
    else:
        reason = f"{type(exc).__name__}: {exc}"
    hint = ""
    if isinstance(exc, (SystemExit, OSError)):
        hint = " Free the port or change [web] port in settings.ini, then restart."
    return f"Web UI could not start on {host}:{port}: {reason}.{hint}"


def start_web_in_thread(
    *,
    config_dir: Path,
    db_path: Path,
    host: str = "127.0.0.1",
    port: int = 8787,
    password: str = "",
    ready_timeout: float = WEB_THREAD_READY_TIMEOUT_SECONDS,
) -> Any:
    """Start the Flask web UI in a background daemon thread.

    Safe to call from a frozen PyInstaller EXE where subprocess
    cannot spawn a separate web process. Returns the running server only once
    it listens; raises RuntimeError when it cannot start (busy port, bad
    config) or is not listening within ``ready_timeout`` seconds, so callers
    report "[OK]" only for a server that accepts connections.
    """
    ready = threading.Event()
    outcome: dict[str, Any] = {}

    def _run() -> None:
        try:
            from werkzeug.serving import make_server

            ini_password = load_web_ui_password_from_ini(config_dir)
            env_password = str(os.environ.get("WEB_PASSWORD") or "").strip()
            resolved_password = env_password or ini_password or password

            secret_key, attention_cost = _load_web_ui_secrets(config_dir)
            local_smoke_bypass = _load_local_smoke_bypass_from_ini(config_dir)
            if local_smoke_bypass:
                logger.warning(
                    "WEB_UI_LOCAL_SMOKE_BYPASS_ACTIVE allow_local_smoke_bypass=true"
                )
            lan = not _is_loopback_bind(host)
            if lan:
                logger.info(
                    "WEB_UI_LAN_ENABLED bind=%s port=%s allow_cidrs=private",
                    host,
                    port,
                )

            app = create_app(
                db_path=db_path,
                password=resolved_password,
                secret_key=secret_key,
                attention_cost_per_hour=attention_cost,
                allow_cidrs=list(LAN_PRIVATE_CIDRS) if lan else None,
                config_dir=config_dir,
                config_path=None,
                log_path=runtime_log_path(),
                dist_root=app_root(),
                web_ui_bind=host,
                web_ui_port=int(port),
                allow_local_smoke_bypass=local_smoke_bypass,
                support_settings=None,
            )
            # This launcher binds to settings.ini [web] host, so the Settings
            # page may switch network access (it applies after a restart).
            app.config["SETTINGS_LAN_TOGGLE"] = True
            # make_server binds in its constructor, so "ready" means listening.
            server = make_server(host, int(port), app, threaded=True)
        except (SystemExit, Exception) as exc:
            message = _web_start_failure_message(exc, host, int(port))
            outcome["error"] = message
            logger.error("web_thread_failed error=%s", message)
            try:
                print(f"[ERROR] {message}")
            finally:
                ready.set()
            return
        outcome["server"] = server
        logger.info("WEB_UI_LISTENING host=%s port=%s", host, port)
        ready.set()
        try:
            server.serve_forever()
        except Exception as exc:
            logger.error("web_thread_stopped error=%s", exc)
            print(f"[ERROR] Web UI stopped: {type(exc).__name__}: {exc}")

    thread = threading.Thread(target=_run, name="web-ui", daemon=True)
    thread.start()
    if not ready.wait(ready_timeout):
        message = (
            f"Web UI on {host}:{port} was not listening after {ready_timeout:g}s"
        )
        logger.error("web_thread_not_ready error=%s", message)
        raise RuntimeError(message)
    if "error" in outcome:
        raise RuntimeError(outcome["error"])
    return outcome["server"]


if __name__ == "__main__":
    try:
        main()
    except DependencyError as exc:
        print(str(exc), file=sys.stderr)
        raise SystemExit(2)
