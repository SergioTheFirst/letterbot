# mailbot_v26/pipeline/processor.py

from __future__ import annotations

import json
import os
import hashlib
import re
import sqlite3
import tempfile
import threading
import time
from contextlib import contextmanager
from functools import lru_cache
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from enum import Enum
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Callable, Iterator, Optional

from mailbot_v26.actions.auto_action_engine import AutoActionEngine
from mailbot_v26.budgets.consumer import BudgetConsumer
from mailbot_v26.budgets.gate import BudgetGate
from mailbot_v26.budgets.gate import BudgetGateConfig
from mailbot_v26.budgets.importance import (
    heuristic_importance,
    is_top_percentile,
    record_importance_score,
)
from mailbot_v26.behavior.attention_engine import (
    DeliveryContext,
    DeliveryDecision,
    DeliveryMode,
    decide_delivery,
    score_email,
)
from mailbot_v26.behavior.deadlock_detector import maybe_emit_deadlock
from mailbot_v26.behavior.threading import compute_thread_key
from mailbot_v26.config.deadlock_policy import load_deadlock_policy_config
from mailbot_v26.config.paths import import_time_db_path
from mailbot_v26.config.delivery_policy import (
    DeliveryPolicyConfig,
    load_delivery_policy_config,
)
from mailbot_v26.config.learning import get_learning_config
from mailbot_v26.config.budget_policy import (
    load_budget_gate_config,
    load_budget_usage_config,
)
from mailbot_v26.config.flow_protection import (
    FlowProtectionConfig,
    load_flow_protection_config,
)
from mailbot_v26.config.llm_queue import LLMQueueConfig, load_llm_queue_config
from mailbot_v26.config.premium_clarity import load_premium_clarity_config
from mailbot_v26.config.premium_clarity import PremiumClarityConfig
from mailbot_v26.config_loader import (
    get_account_scope,
    resolve_account_scope,
)
from mailbot_v26.facts.fact_extractor import FactExtractor
from mailbot_v26.domain.document_templates import select_document_template
from mailbot_v26.domain.issuer_profile import IssuerProfile, build_issuer_profile
from mailbot_v26.domain.template_promotion import find_runtime_template_promotion
from mailbot_v26.domain.fact_snippets import pick_attachment_fact, pick_email_body_fact
from mailbot_v26.domain.mail_type_classifier import MailTypeClassifier
from mailbot_v26.features import FeatureFlags
from mailbot_v26.config.auto_priority_gate import (
    AutoPriorityGateConfig,
    load_auto_priority_gate_config,
)
from mailbot_v26.config.budget_policy import BudgetUsageConfig
from mailbot_v26.config.deadlock_policy import DeadlockPolicyConfig
from mailbot_v26.insights.auto_priority_quality_gate import (
    AutoPriorityGateStateStore,
    AutoPriorityQualityGate,
)
from mailbot_v26.insights.commitment_signals import (
    CommitmentReliabilityMetrics,
    compute_commitment_reliability,
)
from mailbot_v26.insights.commitment_tracker import Commitment, detect_commitments
from mailbot_v26.insights.commitment_lifecycle import (
    CommitmentStatusUpdate,
    evaluate_commitment_updates,
)
from mailbot_v26.insights.anomaly_engine import (
    Anomaly,
    compute_anomalies,
    max_anomaly_severity,
)
from mailbot_v26.insights.aggregator import (
    Insight,
    aggregate_insights,
    append_narrative_insight,
)
from mailbot_v26.insights.digest import InsightDigest, build_insight_digest
from mailbot_v26.insights.narrative_composer import NarrativeResult, compose_narrative
from mailbot_v26.insights.relationship_anomaly import RelationshipAnomalyDetector
from mailbot_v26.insights.relationship_health import RelationshipHealthCalculator
from mailbot_v26.insights.temporal_reasoning import (
    TemporalReasoningEngine,
    TemporalState,
)
from mailbot_v26.insights.trust_score import TrustScoreCalculator
from mailbot_v26.events.contract import EventType, EventV1
from mailbot_v26.events.emitter import EventEmitter as ContractEventEmitter
from mailbot_v26.observability import get_logger
from mailbot_v26.telegram_utils import (
    cap_telegram_text,
    escape_tg_html,
    telegram_text_units,
)
from mailbot_v26.ui.emoji_whitelist import strip_disallowed_emojis
from mailbot_v26.observability.decision_trace import DecisionTraceWriter
from mailbot_v26.observability.decision_trace_v1 import (
    DecisionTraceV1,
    compute_decision_key,
    compute_model_fingerprint,
    get_default_decision_trace_emitter,
    sanitize_trace,
    to_canonical_json,
)
from mailbot_v26.observability.event_emitter import EventEmitter
from mailbot_v26.observability.metrics import (
    GateEvaluation,
    MetricsAggregator,
    SystemGates,
    SystemHealthSnapshotter,
)
from mailbot_v26.observability.processing_span import ProcessingSpanRecorder
from mailbot_v26.observability.notification_sla import (
    NotificationAlertStore,
    NotificationSLAResult,
    compute_notification_sla,
)
from mailbot_v26.observability.relationship_health_snapshot import (
    RelationshipHealthSnapshotWriter,
)
from mailbot_v26.observability.trust_snapshot import TrustSnapshotWriter
from mailbot_v26.priority.auto_engine import AutoPriorityEngine, AutoPriorityOutcome
from mailbot_v26.priority.confidence_engine import (
    PriorityConfidenceEngine,
    PRIORITY_ORDER,
)
from mailbot_v26.priority.auto_gates import (
    AutoPriorityCircuitBreaker,
    AutoPriorityGates,
)
from mailbot_v26.llm.runtime_flags import RuntimeFlags, RuntimeFlagStore
from mailbot_v26.priority.shadow_engine import ShadowPriorityEngine
from mailbot_v26.priority.priority_engine_v2 import (
    PriorityBreakdownItem,
    PriorityV2Config,
    PriorityEngineV2,
    PriorityResultV2,
    VipSenderMatcher,
)
from mailbot_v26.telegram.keyboard_builder import build_notification_keyboard
from mailbot_v26.text.clean_email import clean_email_body, segment_email_body
from mailbot_v26.text.mojibake import (
    normalize_mojibake_text as _normalize_mojibake_text_impl,
)
from .attention_gate import (
    AttentionGateInput,
    apply_attention_gate,
    max_insight_severity,
)
from .insight_arbiter import InsightArbiterInput, apply_insight_arbiter
from .stage_llm import LLMStageDisabled, run_llm_stage
from .stage_telegram import enqueue_tg, send_preview_to_telegram, send_system_notice
from .telegram_payload import TelegramPayload
from . import tg_renderer
from .tg_renderer import (
    _escape_dynamic,
    _normalize_attachment_text,
    _truncate_attachment_text,
)
from mailbot_v26.storage.analytics import KnowledgeAnalytics
from mailbot_v26.storage.context_layer import ContextStore
from mailbot_v26.storage.knowledge_db import KnowledgeDB
from mailbot_v26.storage.runtime_overrides import RuntimeOverrideStore
from mailbot_v26.system_health import OperationalMode, system_health
from mailbot_v26.system.orchestrator import SystemOrchestrator, SystemPolicyDecision
from mailbot_v26.tasks.shadow_actions import ShadowActionEngine
from mailbot_v26.max_config import MaxDelivery
from mailbot_v26.worker import max_sender
from mailbot_v26.worker.telegram_sender import (
    DeliveryResult,
    edit_telegram_message,
    should_retry_minimal_payload,
)
from mailbot_v26.llm.request_queue import (
    BackgroundLLMWorker,
    LLMRequest,
    LLMRequestQueue,
)
from .signal_quality import evaluate_signal_quality
from mailbot_v26.ui.i18n import (
    DEFAULT_LOCALE,
    get_locale,
    humanize_mail_type,
    humanize_reason_codes,
    humanize_severity,
    t,
)

logger = get_logger("mailbot")
# Backward-compatible symbol expected by monkeypatch-based tests.
_SEND_PREVIEW_ALIAS = send_preview_to_telegram

_SUBJECT_PREFIX_RE = re.compile(
    r"^(?:(?:re|fw|fwd|отв|пер|ответ|перес)\s*:\s*)+", re.IGNORECASE
)


@lru_cache(maxsize=2048)
def _normalize_token(token: str) -> str:
    return _normalized_lower(str(token or "")).strip()


# _normalized_lower is pure (the mojibake normalizer reads only constants) and is
# called on the same email texts by dozens of rules, so results are memoized.
# Both caches are bounded so the long-running worker keeps a fixed footprint;
# texts above _NORMALIZED_LOWER_CACHE_MAX_CHARS are never cached.
_NORMALIZED_LOWER_SHORT_MAX_CHARS = 8192
_NORMALIZED_LOWER_CACHE_MAX_CHARS = 262_144


def _normalized_lower(text: str) -> str:
    source = str(text or "")
    if len(source) <= _NORMALIZED_LOWER_SHORT_MAX_CHARS:
        return _normalized_lower_short(source)
    if len(source) <= _NORMALIZED_LOWER_CACHE_MAX_CHARS:
        return _normalized_lower_long(source)
    return _normalized_lower_uncached(source)


@lru_cache(maxsize=256)
def _normalized_lower_short(source: str) -> str:
    return _normalized_lower_uncached(source)


@lru_cache(maxsize=8)
def _normalized_lower_long(source: str) -> str:
    return _normalized_lower_uncached(source)


def _normalized_lower_uncached(source: str) -> str:
    normalized = _normalize_mojibake_text_impl(source)
    if any(marker in normalized for marker in ("Р", "С", "рџ", "вЂ", "Ð", "Ñ")):
        for encoding in ("cp1251", "latin-1", "cp1252"):
            try:
                candidate = normalized.encode(encoding).decode("utf-8")
            except (UnicodeEncodeError, UnicodeDecodeError):
                continue
            if candidate != normalized:
                normalized = _normalize_mojibake_text_impl(candidate)
                break
    return normalized.casefold()


def _contains_any(text: str, tokens: tuple[str, ...] | list[str]) -> bool:
    raw = str(text or "").casefold()
    normalized = _normalized_lower(text)
    for token in tokens:
        raw_token = str(token or "").casefold().strip()
        normalized_token = _normalize_token(str(token or ""))
        if raw_token and (raw_token in raw or raw_token in normalized):
            return True
        if normalized_token and (
            normalized_token in raw or normalized_token in normalized
        ):
            return True
    return False


_PRIORITY_RED = "🔴"
_PRIORITY_YELLOW = "🟡"
_PRIORITY_BLUE = "🔵"


def _normalize_priority_value(priority: str) -> str:
    normalized = _normalize_mojibake_text_impl(str(priority or "")).strip()
    if normalized in {_PRIORITY_RED, _PRIORITY_YELLOW, _PRIORITY_BLUE}:
        return normalized
    aliases = {
        "🔴": _PRIORITY_RED,
        "🟡": _PRIORITY_YELLOW,
        "🔵": _PRIORITY_BLUE,
        "red": _PRIORITY_RED,
        "yellow": _PRIORITY_YELLOW,
        "blue": _PRIORITY_BLUE,
        "high": _PRIORITY_RED,
        "medium": _PRIORITY_YELLOW,
        "low": _PRIORITY_BLUE,
    }

    lowered = str(priority or "").casefold()
    for token, value in aliases.items():
        if token.casefold() == lowered:
            return value
    return _PRIORITY_BLUE


def _normalize_subject_for_compare(text: str) -> str:
    working = (text or "").strip()
    if not working:
        return ""
    working = re.sub(r"<[^>]+>", " ", working)
    working = working.replace("\\", "/")
    working = re.sub(r"\s+", " ", working)
    while True:
        stripped = _SUBJECT_PREFIX_RE.sub("", working).strip()
        if stripped == working:
            break
        working = stripped
    return working.casefold()


def _maybe_drop_duplicate_subject_line(
    header_subject: str,
    body_lines: list[str],
) -> list[str]:
    if not body_lines:
        return body_lines
    first_line = (body_lines[0] or "").strip()
    if not first_line:
        return body_lines
    normalized_subject = _normalize_subject_for_compare(header_subject)
    normalized_first = _normalize_subject_for_compare(first_line)
    if normalized_subject and normalized_subject == normalized_first:
        return body_lines[1:]
    return body_lines


class _LazyFeatureFlags:
    def __init__(self) -> None:
        self._flags: FeatureFlags | None = None

    def _resolve(self) -> FeatureFlags:
        if self._flags is None:
            self._flags = FeatureFlags()
        return self._flags

    def __getattr__(self, name: str) -> Any:
        return getattr(self._resolve(), name)


def _build_db_singletons(db_path: Path) -> dict[str, Any]:
    """The database-backed singletons for ``db_path``, built in import order.

    KnowledgeDB goes first: it creates and migrates the schema the others read.
    """
    singletons: dict[str, Any] = {
        "knowledge_db": KnowledgeDB(db_path),
        "analytics": KnowledgeAnalytics(db_path),
        "decision_trace_writer": DecisionTraceWriter(db_path),
        "trust_snapshot_writer": TrustSnapshotWriter(db_path),
        "relationship_health_snapshot_writer": RelationshipHealthSnapshotWriter(
            db_path
        ),
        "context_store": ContextStore(db_path),
        "event_emitter": EventEmitter(db_path),
        "contract_event_emitter": ContractEventEmitter(db_path),
        "runtime_override_store": RuntimeOverrideStore(db_path),
        "metrics_aggregator": MetricsAggregator(db_path),
        "processing_span_recorder": ProcessingSpanRecorder(db_path),
        "notification_alert_store": NotificationAlertStore(db_path),
    }
    singletons["budget_gate"] = BudgetGate(
        db_path, BudgetGateConfig(), emitter=singletons["contract_event_emitter"]
    )
    return singletons


_DB_SINGLETONS: dict[Path, dict[str, Any]] = {}
_DB_SINGLETONS_LOCK = threading.Lock()


def _shared_db_singletons(db_path: Path) -> dict[str, Any]:
    singletons = _DB_SINGLETONS.get(db_path)
    if singletons is not None:
        return singletons
    with _DB_SINGLETONS_LOCK:
        singletons = _DB_SINGLETONS.get(db_path)
        if singletons is None:
            singletons = _build_db_singletons(db_path)
            _DB_SINGLETONS[db_path] = singletons
            logger.info("processor_db_singletons_initialized", db_path=str(db_path))
        return singletons


class _LazyDbResource:
    """Stands in for a database-backed singleton until its first use (A22).

    Importing this module must not open, create or migrate a database: CLI tools
    import it, and under Task Scheduler the CWD-relative default would land in
    System32. Each attribute access goes to the singleton for the current
    DB_PATH; the first one builds the whole set (KnowledgeDB first, so the schema
    exists for every reader). Modules that imported a singleton by name thus
    follow the path configure_processor_db_path() set. Module globals are never
    rebound here, so tests that replace one keep their fake; attribute writes go
    to the real object, so monkeypatching its methods keeps working.
    """

    __slots__ = ("_lazy_label",)

    def __init__(self, label: str) -> None:
        object.__setattr__(self, "_lazy_label", label)

    def _lazy_resolve(self) -> Any:
        return _shared_db_singletons(DB_PATH)[self._lazy_label]

    def __getattr__(self, name: str) -> Any:
        if name.startswith("_lazy_"):
            # Unset slot (e.g. a copy made without __init__): never recurse.
            raise AttributeError(name)
        return getattr(self._lazy_resolve(), name)

    def __setattr__(self, name: str, value: Any) -> None:
        setattr(self._lazy_resolve(), name, value)

    def __delattr__(self, name: str) -> None:
        delattr(self._lazy_resolve(), name)

    def __repr__(self) -> str:
        return f"<lazy {self._lazy_label} for {DB_PATH}>"


# === Инициализация write-only БД ===
# A22: nothing here touches the database at import time. The database-backed
# singletons are lazy stand-ins until first use; configure_processor_db_path()
# (start.main) replaces them, and everything built on them, eagerly.
DB_PATH = import_time_db_path()
_PROCESSOR_DB_CONFIGURED = False
knowledge_db = _LazyDbResource("knowledge_db")
analytics = _LazyDbResource("analytics")
decision_trace_writer = _LazyDbResource("decision_trace_writer")
trust_snapshot_writer = _LazyDbResource("trust_snapshot_writer")
relationship_health_snapshot_writer = _LazyDbResource(
    "relationship_health_snapshot_writer"
)
context_store = _LazyDbResource("context_store")
event_emitter = _LazyDbResource("event_emitter")
contract_event_emitter = _LazyDbResource("contract_event_emitter")
decision_trace_emitter = get_default_decision_trace_emitter()
shadow_priority_engine = ShadowPriorityEngine(analytics)
priority_engine_v2 = PriorityEngineV2(
    analytics,
    config=PriorityV2Config(),
    vip_senders=VipSenderMatcher(),
)
shadow_action_engine = ShadowActionEngine(analytics)
priority_confidence_engine = PriorityConfidenceEngine()
_UI_LOCALE = DEFAULT_LOCALE
_UI_LOCALE_CONFIGURED = False
auto_priority_gates = AutoPriorityGates(analytics)
auto_priority_breaker = AutoPriorityCircuitBreaker(analytics)
auto_priority_gate_config: AutoPriorityGateConfig | None = None
deadlock_policy: DeadlockPolicyConfig | None = None
premium_clarity_config: PremiumClarityConfig | None = None
budget_gate_config: BudgetGateConfig | None = None
budget_usage_config: BudgetUsageConfig | None = None
llm_queue_config: LLMQueueConfig | None = None
auto_priority_gate_state_store = AutoPriorityGateStateStore(knowledge_db)
auto_priority_quality_gate = AutoPriorityQualityGate(
    analytics=analytics,
    state_store=auto_priority_gate_state_store,
)
runtime_override_store = _LazyDbResource("runtime_override_store")
metrics_aggregator = _LazyDbResource("metrics_aggregator")
system_gates = SystemGates()
system_snapshotter = SystemHealthSnapshotter(metrics_aggregator, system_gates)
processing_span_recorder = _LazyDbResource("processing_span_recorder")
feature_flags = _LazyFeatureFlags()
runtime_flag_store = RuntimeFlagStore()
trust_score_calculator = TrustScoreCalculator(analytics)
relationship_health_calculator = RelationshipHealthCalculator(
    analytics,
    trust_score_calculator,
)
relationship_anomaly_detector = RelationshipAnomalyDetector(
    analytics,
    trust_score_calculator,
)
temporal_reasoning_engine = TemporalReasoningEngine(analytics)
auto_priority_engine = AutoPriorityEngine(
    auto_priority_gates,
    auto_priority_breaker,
    runtime_flag_store,
    system_health,
    enabled_flag=lambda: feature_flags.ENABLE_AUTO_PRIORITY,
)
auto_action_engine = AutoActionEngine(confidence_threshold=0.75)
system_orchestrator = SystemOrchestrator()
notification_alert_store = _LazyDbResource("notification_alert_store")
MAX_TELEGRAM_WAIT_SECONDS = 180
_CORRECTION_CACHE_TTL = 60.0
_CORRECTION_COUNT_CACHE: dict[str, tuple[int, float]] = {}
_MIN_CORRECTIONS_FOR_PREVIEW = 10

_PREVIEW_CORRECTIONS_TTL_SECONDS = _CORRECTION_CACHE_TTL
_preview_corrections_cache = _CORRECTION_COUNT_CACHE
budget_gate = _LazyDbResource("budget_gate")
budget_consumer = BudgetConsumer(budget_gate)
llm_request_queue: LLMRequestQueue | None = None
llm_worker: Optional[BackgroundLLMWorker] = None
_ORIGINAL_RUN_LLM_STAGE = run_llm_stage
_MODULE_CONFIG_DIR: Path | None = None


def configure_processor_config_dir(config_dir: Path) -> None:
    """Configure config search path for processor module-level loaders."""
    global _MODULE_CONFIG_DIR
    global auto_priority_gate_config, deadlock_policy, premium_clarity_config
    global budget_gate_config, budget_usage_config, llm_queue_config

    _MODULE_CONFIG_DIR = config_dir
    auto_priority_gate_config = load_auto_priority_gate_config(config_dir)
    deadlock_policy = load_deadlock_policy_config(config_dir)
    premium_clarity_config = load_premium_clarity_config(config_dir)
    budget_gate_config = load_budget_gate_config(config_dir)
    budget_usage_config = load_budget_usage_config(config_dir)
    llm_queue_config = load_llm_queue_config(config_dir)

    _load_auto_priority_gate_config_cached.cache_clear()
    _load_deadlock_policy_cached.cache_clear()
    _load_premium_clarity_config_cached.cache_clear()
    _load_budget_gate_config_cached.cache_clear()
    _load_budget_usage_config_cached.cache_clear()
    _load_llm_queue_config_cached.cache_clear()
    try:
        import configparser as _cp

        _parser = _cp.ConfigParser()
        _parser.read(
            [
                str(_MODULE_CONFIG_DIR / "settings.ini"),
                str(_MODULE_CONFIG_DIR / "config.ini"),
            ],
            encoding="utf-8",
        )
        configure_processor_locale(get_locale(_parser))
    except Exception:
        pass


def configure_processor_locale(locale: str) -> None:
    """Set the UI locale used for all Telegram-facing text."""
    global _UI_LOCALE
    global _UI_LOCALE_CONFIGURED
    _UI_LOCALE = str(locale).strip() or DEFAULT_LOCALE
    _UI_LOCALE_CONFIGURED = True


def _resolve_outbound_ui_locale() -> str:
    try:
        override = str(runtime_override_store.get_value("ui_locale") or "").strip()
    except Exception as exc:  # pragma: no cover - defensive logging
        logger.error("processor_ui_locale_override_failed", error=str(exc))
        override = ""
    if override:
        return override
    if _UI_LOCALE_CONFIGURED:
        return str(_UI_LOCALE or "").strip() or DEFAULT_LOCALE
    return DEFAULT_LOCALE


def _locale_text(locale: str, *, en: str, ru: str) -> str:
    return en if str(locale or "").strip().casefold().startswith("en") else ru


# Module globals configure_processor_db_path() rebinds (offline_processor_db
# restores exactly these); keep in sync with its `global` statements.
_DB_BOUND_GLOBALS = (
    "DB_PATH",
    "_PROCESSOR_DB_CONFIGURED",
    "knowledge_db",
    "analytics",
    "decision_trace_writer",
    "trust_snapshot_writer",
    "relationship_health_snapshot_writer",
    "context_store",
    "event_emitter",
    "contract_event_emitter",
    "shadow_priority_engine",
    "priority_engine_v2",
    "shadow_action_engine",
    "auto_priority_gates",
    "auto_priority_breaker",
    "auto_priority_gate_state_store",
    "auto_priority_quality_gate",
    "runtime_override_store",
    "metrics_aggregator",
    "system_snapshotter",
    "processing_span_recorder",
    "trust_score_calculator",
    "relationship_health_calculator",
    "relationship_anomaly_detector",
    "temporal_reasoning_engine",
    "auto_priority_engine",
    "notification_alert_store",
    "budget_gate",
    "budget_consumer",
)


def configure_processor_db_path(db_path: Path) -> None:
    """Point every database-backed singleton at ``db_path`` and open it now."""
    global DB_PATH, _PROCESSOR_DB_CONFIGURED
    global knowledge_db, analytics, decision_trace_writer, trust_snapshot_writer
    global relationship_health_snapshot_writer, context_store, event_emitter
    global contract_event_emitter, shadow_priority_engine, priority_engine_v2
    global shadow_action_engine, auto_priority_gates, auto_priority_breaker
    global auto_priority_gate_state_store, auto_priority_quality_gate
    global metrics_aggregator, system_snapshotter, processing_span_recorder
    global trust_score_calculator, relationship_health_calculator
    global relationship_anomaly_detector, temporal_reasoning_engine
    global auto_priority_engine, notification_alert_store, budget_gate, budget_consumer
    global runtime_override_store

    resolved_db_path = Path(db_path)
    if _PROCESSOR_DB_CONFIGURED and resolved_db_path == DB_PATH:
        return

    DB_PATH = resolved_db_path
    knowledge_db = KnowledgeDB(DB_PATH)
    analytics = KnowledgeAnalytics(DB_PATH)
    decision_trace_writer = DecisionTraceWriter(DB_PATH)
    trust_snapshot_writer = TrustSnapshotWriter(DB_PATH)
    relationship_health_snapshot_writer = RelationshipHealthSnapshotWriter(DB_PATH)
    context_store = ContextStore(DB_PATH)
    event_emitter = EventEmitter(DB_PATH)
    contract_event_emitter = ContractEventEmitter(DB_PATH)
    shadow_priority_engine = ShadowPriorityEngine(analytics)
    priority_engine_v2 = PriorityEngineV2(
        analytics,
        config=PriorityV2Config(),
        vip_senders=VipSenderMatcher(),
    )
    shadow_action_engine = ShadowActionEngine(analytics)
    auto_priority_gates = AutoPriorityGates(analytics)
    auto_priority_breaker = AutoPriorityCircuitBreaker(analytics)
    auto_priority_gate_state_store = AutoPriorityGateStateStore(knowledge_db)
    auto_priority_quality_gate = AutoPriorityQualityGate(
        analytics=analytics,
        state_store=auto_priority_gate_state_store,
    )
    runtime_override_store = RuntimeOverrideStore(DB_PATH)
    metrics_aggregator = MetricsAggregator(DB_PATH)
    system_snapshotter = SystemHealthSnapshotter(metrics_aggregator, system_gates)
    processing_span_recorder = ProcessingSpanRecorder(DB_PATH)
    trust_score_calculator = TrustScoreCalculator(analytics)
    relationship_health_calculator = RelationshipHealthCalculator(
        analytics,
        trust_score_calculator,
    )
    relationship_anomaly_detector = RelationshipAnomalyDetector(
        analytics,
        trust_score_calculator,
    )
    temporal_reasoning_engine = TemporalReasoningEngine(analytics)
    auto_priority_engine = AutoPriorityEngine(
        auto_priority_gates,
        auto_priority_breaker,
        runtime_flag_store,
        system_health,
        enabled_flag=lambda: feature_flags.ENABLE_AUTO_PRIORITY,
    )
    notification_alert_store = NotificationAlertStore(DB_PATH)
    budget_gate = BudgetGate(
        DB_PATH, BudgetGateConfig(), emitter=contract_event_emitter
    )
    budget_consumer = BudgetConsumer(budget_gate)
    _PROCESSOR_DB_CONFIGURED = True


@contextmanager
def offline_processor_db() -> Iterator[Path]:
    """Point the singletons at a throwaway database, restoring them on exit.

    Offline tools (golden-corpus evaluator, dry run) must never read or write the
    user's database: its runtime overrides (e.g. ui_locale) would change their
    output, and a CWD-relative default would create stray database files.
    """
    saved = {name: globals()[name] for name in _DB_BOUND_GLOBALS}
    with tempfile.TemporaryDirectory(prefix="letterbot-offline-") as tmp_dir:
        offline_path = Path(tmp_dir) / "offline.sqlite"
        try:
            configure_processor_db_path(offline_path)
            logger.info("processor_offline_db_configured", db_path=str(offline_path))
            yield offline_path
        finally:
            globals().update(saved)
            with _DB_SINGLETONS_LOCK:
                _DB_SINGLETONS.pop(offline_path, None)


@lru_cache(maxsize=1)
def _load_auto_priority_gate_config_cached() -> AutoPriorityGateConfig:
    return load_auto_priority_gate_config(_MODULE_CONFIG_DIR)


def get_auto_priority_gate_config() -> AutoPriorityGateConfig:
    if auto_priority_gate_config is not None:
        return auto_priority_gate_config
    return _load_auto_priority_gate_config_cached()


@lru_cache(maxsize=1)
def _load_deadlock_policy_cached() -> DeadlockPolicyConfig:
    return load_deadlock_policy_config(_MODULE_CONFIG_DIR)


def get_deadlock_policy_config() -> DeadlockPolicyConfig:
    if deadlock_policy is not None:
        return deadlock_policy
    return _load_deadlock_policy_cached()


@lru_cache(maxsize=1)
def _load_premium_clarity_config_cached() -> PremiumClarityConfig:
    return load_premium_clarity_config(_MODULE_CONFIG_DIR)


def get_premium_clarity_config() -> PremiumClarityConfig:
    if premium_clarity_config is not None:
        return premium_clarity_config
    return _load_premium_clarity_config_cached()


@lru_cache(maxsize=1)
def _load_budget_gate_config_cached() -> BudgetGateConfig:
    return load_budget_gate_config(_MODULE_CONFIG_DIR)


def get_budget_gate_config() -> BudgetGateConfig:
    if budget_gate_config is not None:
        return budget_gate_config
    return _load_budget_gate_config_cached()


@lru_cache(maxsize=1)
def _load_budget_usage_config_cached() -> BudgetUsageConfig:
    return load_budget_usage_config(_MODULE_CONFIG_DIR)


def get_budget_usage_config() -> BudgetUsageConfig:
    if budget_usage_config is not None:
        return budget_usage_config
    return _load_budget_usage_config_cached()


@lru_cache(maxsize=1)
def _load_llm_queue_config_cached() -> LLMQueueConfig:
    return load_llm_queue_config(_MODULE_CONFIG_DIR)


def get_llm_queue_config() -> LLMQueueConfig:
    if llm_queue_config is not None:
        return llm_queue_config
    return _load_llm_queue_config_cached()


def get_llm_request_queue() -> LLMRequestQueue:
    global llm_request_queue
    if llm_request_queue is None:
        llm_request_queue = LLMRequestQueue(
            max_size=get_llm_queue_config().llm_request_queue_size
        )
    return llm_request_queue


@dataclass(frozen=True, slots=True)
class PolicyInputs:
    metrics: dict[str, dict[str, float]] | None
    gates: GateEvaluation | None
    runtime_flags: RuntimeFlags
    notification_sla: NotificationSLAResult | None


@dataclass
class Attachment:
    """Attachment contract: extracted text is a string (possibly empty)."""

    filename: str
    content: bytes = b""
    content_type: str = ""
    text: str = ""
    size_bytes: int = 0
    metadata: dict[str, Any] = field(default_factory=dict)


@dataclass
class AttachmentSummary:
    filename: str
    description: str
    kind: str = ""
    priority: int = 0
    text_length: int = 0


@dataclass(frozen=True, slots=True)
class MailTypeAttachment:
    filename: str | None
    content_type: str


@dataclass(frozen=True, slots=True)
class DeliverySLAOutcome:
    result: DeliveryResult
    delivery_mode: str
    elapsed_to_first_send_seconds: float
    edit_applied: bool


def _emit_contract_event(
    event_type: EventType,
    *,
    ts_utc: float,
    account_id: str,
    entity_id: str | None,
    email_id: int | None,
    payload: dict[str, Any],
) -> None:
    try:
        event = EventV1(
            event_type=event_type,
            ts_utc=ts_utc,
            account_id=account_id,
            entity_id=entity_id,
            email_id=email_id,
            payload=payload,
        )
        contract_event_emitter.emit(event)
    except Exception as exc:  # pragma: no cover - defensive logging
        logger.error(
            "contract_event_emit_failed", event_type=event_type.value, error=str(exc)
        )


def _emit_decision_trace(
    trace: DecisionTraceV1,
    *,
    account_id: str,
    entity_id: str | None,
    email_id: int | None,
    ts_utc: float,
) -> None:
    event = EventV1(
        event_type=EventType.DECISION_TRACE_RECORDED,
        ts_utc=ts_utc,
        account_id=account_id,
        entity_id=entity_id,
        email_id=email_id,
        payload={
            "decision_kind": trace.decision_kind,
            "trace_schema": trace.trace_schema,
            "trace_version": trace.trace_version,
        },
        payload_json=to_canonical_json(trace),
    )
    decision_trace_emitter.emit(contract_event_emitter, event)


def _build_delivery_context(
    *,
    now_local: datetime,
    policy_config: DeliveryPolicyConfig,
    flow_config: FlowProtectionConfig | None,
    enable_circadian: bool,
    enable_flow_protection: bool,
    immediate_sent_last_hour: int,
) -> DeliveryContext:
    return DeliveryContext(
        now_local=now_local,
        immediate_sent_last_hour=immediate_sent_last_hour,
    )


def _count_recent_immediate_deliveries(*, account_email: str, since_ts: float) -> int:
    if not account_email:
        return 0
    try:
        with sqlite3.connect(DB_PATH) as conn:
            rows = conn.execute(
                """
                SELECT payload
                FROM events_v1
                WHERE account_id = ?
                  AND event_type = ?
                  AND ts_utc >= ?
                """,
                (account_email, EventType.DELIVERY_POLICY_APPLIED.value, since_ts),
            ).fetchall()
    except sqlite3.OperationalError:
        return 0
    count = 0
    for row in rows:
        try:
            payload = json.loads(row[0] or "{}")
        except (TypeError, ValueError):
            payload = {}
        if str(payload.get("mode") or "").upper() == DeliveryMode.IMMEDIATE.value:
            count += 1
    return count


def _coerce_delivery_result(result: object, *, email_id: int) -> DeliveryResult:
    if isinstance(result, DeliveryResult):
        return result
    if isinstance(result, bool):
        logger.warning(
            "telegram_delivery_result_coerced",
            email_id=email_id,
            reason="bool_returned",
        )
        return DeliveryResult(
            delivered=result,
            retryable=False,
            error=None if result else "telegram_delivery_failed",
            mode="html",
            retry_count=0,
        )
    if result is None:
        logger.warning(
            "telegram_delivery_result_coerced",
            email_id=email_id,
            reason="none_returned",
        )
        return DeliveryResult(
            delivered=True,
            retryable=False,
            error=None,
            mode="html",
            retry_count=0,
        )
    logger.warning(
        "telegram_delivery_result_coerced",
        email_id=email_id,
        reason=f"unexpected_type:{type(result).__name__}",
    )
    return DeliveryResult(
        delivered=True,
        retryable=False,
        error=None,
        mode="html",
        retry_count=0,
    )


def _apply_delivery_sla(
    *,
    processing_started_at: float,
    wait_budget_seconds: float,
    minimal_payload: TelegramPayload,
    final_payload: TelegramPayload,
    send_func: Callable[[TelegramPayload], DeliveryResult],
    edit_func: Callable[[int | str, TelegramPayload], bool] | None,
    on_edit_failure: Callable[[str], None] | None,
    force_minimal_then_edit: bool = False,
    monotonic: Callable[[], float] = time.monotonic,
) -> DeliverySLAOutcome:
    initial_elapsed = monotonic() - processing_started_at
    delivery_mode = "final_first_send"
    first_payload = final_payload
    if force_minimal_then_edit or initial_elapsed > wait_budget_seconds:
        delivery_mode = "minimal_then_edit"
        first_payload = minimal_payload
    result = send_func(first_payload)
    elapsed_to_first_send_seconds = max(0.0, monotonic() - processing_started_at)
    if delivery_mode == "final_first_send" and should_retry_minimal_payload(result):
        # Telegram refused the full payload (not shown): one minimal push under
        # the same delivery key, never edited afterwards.
        rejected_status = result.status_code
        delivery_mode = "minimal_after_reject"
        result = send_func(minimal_payload)
        logger.warning(
            "telegram_minimal_retry_after_reject",
            rejected_status_code=rejected_status,
            retry_delivered=result.delivered,
            retry_status_code=result.status_code,
        )
    edit_applied = False
    if delivery_mode == "minimal_then_edit" and result.delivered:
        message_id = result.message_id
        if message_id and edit_func:
            edit_applied = bool(edit_func(message_id, final_payload))
            if not edit_applied and on_edit_failure:
                on_edit_failure("edit_failed")
        elif on_edit_failure:
            on_edit_failure("missing_message_id")
    return DeliverySLAOutcome(
        result=result,
        delivery_mode=delivery_mode,
        elapsed_to_first_send_seconds=elapsed_to_first_send_seconds,
        edit_applied=edit_applied,
    )


def _report_delivery_unknown(
    *,
    delivery_result: DeliveryResult,
    account_email: str,
    email_id: int,
    telegram_chat_id: str,
    entity_id: str | None,
    received_at: datetime,
    delivery_ts: float,
) -> None:
    """The message may be in the chat: make it visible, never resend or retry."""
    from mailbot_v26.pipeline.delivery_guard import (
        DELIVERY_UNKNOWN,
        delivery_unknown_error_class,
    )

    error_class = delivery_unknown_error_class(delivery_result.error)
    logger.error(
        "telegram_delivery_unknown",
        email_id=email_id,
        chat_id=telegram_chat_id,
        error_class=error_class,
    )
    channel = "MAX" if delivery_result.mode == "max" else "Telegram"
    change = system_health.update_component(
        channel, False, reason=DELIVERY_UNKNOWN
    )
    _notify_system_mode_change(
        change=change,
        chat_id=telegram_chat_id,
        account_email=account_email,
    )
    event_emitter.emit(
        type="telegram_delivery_failed",
        timestamp=received_at,
        email_id=email_id,
        payload={
            "error": DELIVERY_UNKNOWN,
            "channel": channel,
            "delivery_state": "unknown",
            "error_class": error_class,
        },
    )
    _emit_contract_event(
        EventType.TELEGRAM_FAILED,
        ts_utc=delivery_ts,
        account_id=account_email,
        entity_id=entity_id,
        email_id=email_id,
        payload={
            "delivered": False,
            "error": DELIVERY_UNKNOWN,
            "channel": channel,
            "delivery_state": "unknown",
            "error_class": error_class,
            "occurred_at_utc": delivery_ts,
            "mode": delivery_result.mode,
            "retry_count": delivery_result.retry_count,
        },
    )


def _priority_confidence_percent(
    *,
    confidence_score: float | None,
    deadlines_count: int,
    commitments_count: int,
    attachments_only: bool,
    extracted_text_len: int,
    priority: str,
) -> int:
    if confidence_score is not None:
        try:
            raw_score = float(confidence_score) * 100
        except (TypeError, ValueError):
            raw_score = 0.0
        return max(0, min(100, int(round(raw_score))))
    score = 50
    if deadlines_count > 0:
        score += 20
    if commitments_count > 0:
        score += 15
    if attachments_only or extracted_text_len > 0:
        score += 10
    if PRIORITY_ORDER.get(priority, 0) >= 1:
        score += 10
    return max(0, min(100, score))


def _collect_policy_inputs() -> PolicyInputs:
    metrics: dict[str, dict[str, float]] | None = None
    gates: GateEvaluation | None = None
    runtime_flags = RuntimeFlags()
    notification_sla: NotificationSLAResult | None = None
    try:
        metrics = metrics_aggregator.snapshot()
        gates = system_gates.evaluate(metrics)
    except Exception as exc:  # pragma: no cover - defensive logging
        logger.error("system_policy_metrics_failed", error=str(exc))
    try:
        runtime_flags, _ = runtime_flag_store.get_flags()
    except Exception as exc:  # pragma: no cover - defensive logging
        logger.error("system_policy_runtime_flags_failed", error=str(exc))
    if getattr(feature_flags, "ENABLE_NOTIFICATION_SLA", True):
        try:
            notification_sla = compute_notification_sla(analytics=analytics)
        except Exception as exc:  # pragma: no cover - defensive logging
            logger.error("notification_sla_compute_failed", error=str(exc))
    return PolicyInputs(
        metrics=metrics,
        gates=gates,
        runtime_flags=runtime_flags,
        notification_sla=notification_sla,
    )


def _build_health_snapshot_payload() -> dict[str, Any]:
    try:
        metrics = metrics_aggregator.snapshot()
        gates_eval = system_gates.evaluate(metrics)
        return {
            "metrics": metrics,
            "gates": {
                "passed": gates_eval.passed if gates_eval else False,
                "failed": list(gates_eval.failed_reasons) if gates_eval else [],
            },
            "system_mode": system_health.mode.value,
            # "off" (intentionally disabled) vs "degraded" (enabled LLM failing).
            "llm_state": system_health.component_state("LLM"),
        }
    except Exception as exc:  # pragma: no cover - defensive logging
        logger.error("health_snapshot_payload_failed", error=str(exc))
        return {}


def _evaluate_policy(
    policy_inputs: PolicyInputs,
    *,
    has_daily_digest_content: bool = False,
    has_weekly_digest_content: bool = False,
) -> SystemPolicyDecision:
    system_mode = system_health.mode
    telegram_ok = system_mode != OperationalMode.DEGRADED_NO_TELEGRAM
    fallback = system_orchestrator.legacy_decision(
        system_mode=system_mode,
        runtime_flags=policy_inputs.runtime_flags,
        feature_flags=feature_flags,
        has_daily_digest_content=has_daily_digest_content,
        has_weekly_digest_content=has_weekly_digest_content,
    )
    gate_result = None
    auto_priority_gate_enabled = bool(
        getattr(get_auto_priority_gate_config(), "enabled", False)
    )
    quality_metrics_enabled = bool(
        getattr(feature_flags, "ENABLE_QUALITY_METRICS", False)
    )
    if auto_priority_gate_enabled and quality_metrics_enabled:
        engine_label = (
            "priority_v2_auto"
            if getattr(feature_flags, "ENABLE_AUTO_PRIORITY", False)
            else "priority_v2_shadow"
        )
        try:
            gate_result = auto_priority_quality_gate.evaluate(
                engine=engine_label,
                window_days=get_auto_priority_gate_config().window_days,
                min_samples=get_auto_priority_gate_config().min_samples,
                max_correction_rate=get_auto_priority_gate_config().max_correction_rate,
                cooldown_hours=get_auto_priority_gate_config().cooldown_hours,
            )
        except Exception as exc:  # pragma: no cover - defensive logging
            logger.error("auto_priority_quality_gate_failed", error=str(exc))
    return system_orchestrator.evaluate(
        system_mode=system_mode,
        metrics=policy_inputs.metrics,
        gates=policy_inputs.gates,
        runtime_flags=policy_inputs.runtime_flags,
        feature_flags=feature_flags,
        telegram_ok=telegram_ok,
        has_daily_digest_content=has_daily_digest_content,
        has_weekly_digest_content=has_weekly_digest_content,
        auto_priority_gate_result=gate_result,
        auto_priority_gate_enabled=auto_priority_gate_enabled,
        enable_quality_metrics=quality_metrics_enabled,
        fallback_decision=fallback,
        notification_sla=policy_inputs.notification_sla,
    )


def _notification_alert_fingerprint(reasons: list[str]) -> str:
    return "|".join(sorted(reasons))


def _maybe_alert_notification_sla(
    *,
    account_email: str,
    telegram_chat_id: str,
    sla_result: NotificationSLAResult | None,
    consecutive_failures: int,
    telegram_delivered: bool | None = None,
    telegram_bot_token: str | None = None,
) -> None:
    if telegram_delivered is False:
        return
    if not getattr(feature_flags, "ENABLE_NOTIFICATION_SLA", False):
        return
    reasons: list[str] = []
    if sla_result is not None:
        reasons.extend(sla_result.degraded_reasons())
    if consecutive_failures >= 3:
        reasons.append("consecutive_failures")
    if not reasons:
        return
    fingerprint = _notification_alert_fingerprint(reasons)
    now_dt = datetime.now(timezone.utc)
    if not notification_alert_store.should_alert(fingerprint=fingerprint, now=now_dt):
        return
    locale = _resolve_outbound_ui_locale()
    no_data = t("sla.alert.no_data", locale=locale)
    delivery_pct = f"{sla_result.delivery_rate_24h * 100:.1f}%" if sla_result else no_data
    p90_latency = (
        f"{int(sla_result.p90_latency_24h)}{'s' if str(locale).startswith('en') else 'с'}"
        if sla_result and sla_result.p90_latency_24h is not None
        else no_data
    )
    top_error = no_data
    if sla_result and sla_result.top_error_reasons_24h:
        top = sla_result.top_error_reasons_24h[0]
        top_error = f"{top.reason} ({top.share * 100:.1f}%)"
    action_hint = (
        t("sla.alert.action.plain_text", locale=locale)
        if consecutive_failures >= 3
        else t("sla.alert.action.retrying", locale=locale)
    )
    alert_prefix = t("sla.alert.title", locale=locale)
    alert_text = (
        f"{alert_prefix}\n"
        f"{t('sla.alert.delivery', locale=locale)}: {delivery_pct}\n"
        f"{t('sla.alert.latency', locale=locale)}: {p90_latency}\n"
        f"{t('sla.alert.top_error', locale=locale)}: {top_error}\n"
        f"{t('sla.alert.action', locale=locale)}: {action_hint}"
    )
    payload = TelegramPayload(
        html_text=escape_tg_html(alert_text),
        priority="\U0001f534",
        metadata={
            "bot_token": telegram_bot_token or "",
            "chat_id": telegram_chat_id,
            "account_email": account_email,
        },
    )
    try:
        result = enqueue_tg(email_id=0, payload=payload)
        if result is None or not result.delivered:
            # Not remembered: the cooldown starts only once an alert got through.
            logger.warning(
                "notification_sla_alert_send_failed",
                error=(result.error if result is not None else None) or "send_failed",
            )
            return
        notification_alert_store.save_alert(fingerprint, now=now_dt)
        logger.info("notification_sla_alert_sent", reasons=reasons)
    except Exception as exc:  # pragma: no cover - defensive logging
        logger.error("notification_sla_alert_failed", error=str(exc))


@dataclass
class InboundMessage:
    subject: str
    body: str
    sender: str = ""
    mail_type: str = ""
    attachments: list[Attachment] = field(default_factory=list)
    received_at: datetime | None = None
    rfc_message_id: str | None = None
    in_reply_to: str | None = None
    references: str | None = None


@dataclass(frozen=True, slots=True)
class EmailContext:
    subject: str
    from_email: str
    body_text: str
    attachments_count: int
    summary: str = ""
    action_line: str = ""


@dataclass(frozen=True, slots=True)
class TelegramRenderContext:
    extracted_text_len: int
    attachments_count: int
    llm_failed: bool
    signal_invalid: bool


@dataclass(frozen=True, slots=True)
class MessageDecision:
    priority: str
    action: str
    facts: dict[str, Any]
    summary: str
    doc_kind: str
    amount: str
    due_date: str
    confidence: float
    context: str


@dataclass(frozen=True, slots=True)
class MessageInterpretation:
    email_id: str
    sender_email: str
    doc_kind: str | None
    amount: float | None
    due_date: str | None
    action: str
    priority: str
    confidence: float
    context: str
    document_id: str | None
    template_id: str | None = None
    issuer_key: str | None = None
    issuer_label: str | None = None
    issuer_domain: str | None = None
    issuer_tax_id: str | None = None


@dataclass(frozen=True, slots=True)
class TelegramBuildContext:
    email_id: int
    received_at: datetime
    priority: str
    from_email: str
    subject: str
    action_line: str
    mail_type: str
    body_summary: str
    body_text: str
    attachment_summary: str
    attachment_details: list[dict[str, Any]]
    attachment_files: list[dict[str, Any]]
    attachments_count: int
    extracted_text_len: int
    llm_failed: bool
    signal_invalid: bool
    insights: list[Insight]
    insight_digest: InsightDigest | None
    commitments_present: bool
    relationship_profile: dict[str, Any] | None = None
    interpretation: MessageInterpretation | None = None
    preview_hint: str | None = None
    metadata: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class LlmContext:
    entity_resolution: Any | None
    signal_quality: Any
    llm_body_text: str
    fallback_used: bool


@dataclass(frozen=True, slots=True)
class AnalyticsResult:
    email_row_id: int | None
    commitment_status_updates: list[CommitmentStatusUpdate]
    commitment_signal_preview: dict[str, object] | None
    trust_result: Any | None
    health_snapshot: Any | None
    temporal_insights: list[TemporalState]
    aggregated_insights: list[Insight]
    insight_digest: InsightDigest | None


@dataclass(frozen=True, slots=True)
class RenderResult:
    payload: TelegramPayload
    render_mode: TelegramRenderMode
    payload_invalid: bool
    attachment_details: list[dict[str, Any]]
    attachment_summary: str
    extracted_text_len: int
    body_summary: str
    premium_clarity_enabled: bool


class TelegramRenderMode(Enum):
    FULL = "full"
    SAFE_FALLBACK = "safe_fallback"
    SHORT_TEMPLATE = "short_template"


def choose_tg_render_mode(ctx: TelegramRenderContext) -> TelegramRenderMode:
    if ctx.extracted_text_len > 0 or ctx.attachments_count > 0:
        mode = TelegramRenderMode.FULL
    elif ctx.llm_failed or ctx.signal_invalid:
        mode = TelegramRenderMode.SAFE_FALLBACK
    else:
        mode = TelegramRenderMode.SHORT_TEMPLATE
    assert not (
        mode == TelegramRenderMode.SHORT_TEMPLATE
        and (ctx.extracted_text_len > 0 or ctx.attachments_count > 0)
    )
    return mode


class InvalidTelegramPayload(ValueError):
    pass


class MessageProcessor:
    _ATTACHMENT_SNIPPET_LIMIT = 120
    _MAX_ATTACHMENTS = 12
    _VERB_ORDER = tuple(
        _normalize_mojibake_text_impl(v)
        for v in ("Проверить", "Ответить", "Сделать", "Согласовать")
    )

    def __init__(self, config: Any, state: Any) -> None:
        self.config = config
        self.state = state
        get_auto_priority_gate_config()
        get_deadlock_policy_config()
        get_premium_clarity_config()
        loaded_budget_gate_config = get_budget_gate_config()
        get_budget_usage_config()
        get_llm_queue_config()
        global budget_gate, budget_consumer
        budget_gate = BudgetGate(
            DB_PATH,
            loaded_budget_gate_config,
            emitter=contract_event_emitter,
        )
        budget_consumer = BudgetConsumer(budget_gate)
        self._last_ordinary_result: dict[str, Any] = {}

    def get_last_ordinary_result(self) -> dict[str, Any]:
        return dict(self._last_ordinary_result)

    def process(self, account_login: str, message: InboundMessage) -> str:
        """Lightweight placeholder processor to keep imports stable."""
        locale = _resolve_outbound_ui_locale()
        sender = message.sender or _locale_text(
            locale, en="unknown", ru="неизвестно"
        )
        display_sender = sender
        if "@" in sender:
            local = sender.split("@", 1)[0].replace(".", " ").replace("_", " ").strip()
            if local:
                display_sender = local.title()
        subject = message.subject or _locale_text(
            locale, en="(no subject)", ru="(без темы)"
        )
        body_text = message.body or ""
        priority = self._choose_priority(subject, body_text, message.attachments or [])
        action_line = self._normalize_action_subject(
            message.mail_type,
            subject,
            message.attachments or [],
            body_text,
        )
        summary = self._summarize_body(body_text, subject)
        attachments = self._build_attachment_summaries(
            message.attachments or [], subject
        )

        safe_sender = escape_tg_html(display_sender)
        safe_subject = escape_tg_html(subject)
        safe_summary = escape_tg_html(summary)
        safe_account_login = escape_tg_html(account_login)

        body_lines = _maybe_drop_duplicate_subject_line(subject, [subject])
        lines = [f"{priority} \u043e\u0442 {safe_sender} \u2014 {safe_subject}"]
        if body_lines:
            lines.append(f"<b>{escape_tg_html(body_lines[0])}</b>")
        lines.append(escape_tg_html(action_line))
        if safe_summary:
            lines.append(f"<i>{safe_summary}</i>")
        if attachments:
            lines.extend(self._render_attachments(attachments))
        lines.append(f"<i>аккаунт: {safe_account_login}</i>")
        text = _normalize_mojibake_text("\n".join(lines))
        self._last_ordinary_result = {
            "text": text,
            "priority": priority,
            "sender": sender,
            "subject": subject,
            "action_line": action_line,
            "summary": summary,
            "attachments": [
                {
                    "filename": attachment.filename,
                    "text": attachment.text,
                    "content_type": attachment.content_type,
                    "size_bytes": attachment.size_bytes,
                    "metadata": attachment.metadata,
                }
                for attachment in (message.attachments or [])
            ],
        }
        return text

    @classmethod
    def _trim_attachment_snippet(cls, text: str) -> str:
        if len(text) <= cls._ATTACHMENT_SNIPPET_LIMIT:
            return text
        return f"{text[: cls._ATTACHMENT_SNIPPET_LIMIT - 1]}…"

    def _render_attachments(self, attachments: list[AttachmentSummary]) -> list[str]:
        rendered: list[str] = []
        for attachment in attachments:
            filename = escape_tg_html(attachment.filename)
            description = self._trim_attachment_snippet(attachment.description or "")
            description = escape_tg_html(description)
            if description:
                rendered.append(f"{filename} — {description}")
            else:
                rendered.append(filename)
        return rendered

    def _build_attachment_summaries(
        self,
        attachments: list[Attachment],
        subject: str,
    ) -> list[AttachmentSummary]:
        summaries: list[AttachmentSummary] = []
        for attachment in attachments:
            if self._is_image_attachment(attachment):
                continue
            kind = self._attachment_kind(attachment)
            try:
                description, text_length = self._summarize_attachment(
                    attachment,
                    subject,
                    kind,
                )
            except Exception:
                description, text_length = "", len(attachment.text or "")
            summaries.append(
                AttachmentSummary(
                    filename=attachment.filename,
                    description=description,
                    kind=kind,
                    priority=0,
                    text_length=text_length,
                )
            )
        return summaries

    def _summarize_attachment(
        self,
        attachment: Attachment,
        subject: str,
        kind: str,
    ) -> tuple[str, int]:
        text = (attachment.text or "").strip()
        if not text:
            return "", 0
        lowered_subject = (subject or "").lower()
        doc_type = "OTHER"
        if kind in {"XLS", "XLSX", "XLSM", "XLSB", "TABLE"}:
            doc_type = "TABLE"
        elif kind in {"DOC", "DOCX"} and any(
            token in lowered_subject for token in ("договор", "contract")
        ):
            doc_type = "CONTRACT"
        snippet = pick_attachment_fact(text, attachment.filename, doc_type) or ""
        snippet = snippet.replace('"', "").replace("В«", "").replace("В»", "")
        snippet = snippet.replace(";", " ").replace("|", " ")
        snippet = re.sub(r"\s+", " ", snippet).strip()
        if not snippet:
            snippet = re.sub(
                r"\s+", " ", text.replace(";", " ").replace("|", " ")
            ).strip()
        if not snippet:
            return "", len(text)
        words = snippet.split()
        if len(words) < 2:
            fallback = re.sub(
                r"\s+", " ", text.replace(";", " ").replace("|", " ")
            ).strip()
            fallback_words = fallback.split()
            if len(fallback_words) >= 2:
                snippet = " ".join(fallback_words[:6])
                words = snippet.split()
        if len(words) > 12:
            snippet = " ".join(words[:12])
        if len(snippet) > self._ATTACHMENT_SNIPPET_LIMIT:
            snippet = self._trim_attachment_snippet(snippet)
        return snippet, len(text)

    def _summarize_body(self, body: str, subject: str) -> str:
        cleaned = clean_email_body(body)
        if not cleaned:
            return ""
        cleaned = self._unescape_newlines(cleaned)
        base = pick_email_body_fact(cleaned) or cleaned
        base = re.sub(r"[<>]", "", base)
        base = base.replace('"', "").replace("В«", "").replace("В»", "")
        base = re.sub(r"\s+", " ", base).strip()
        if not base or self._is_greeting_only(base):
            return ""
        words = base.split()
        if len(words) < 8:
            words = cleaned.split()
        if len(words) < 8:
            extra_words = [word for word in subject.split() if word]
            words.extend(extra_words)
        if len(words) < 8:
            return ""
        summary = " ".join(words[:12]).strip()
        if len(summary) > 120:
            summary = summary[:119].rstrip() + "…"
        return summary

    @staticmethod
    def _unescape_newlines(text: str) -> str:
        if "\\n" in text and "\n" not in text:
            return text.replace("\\r\\n", "\n").replace("\\n", "\n")
        return text

    @staticmethod
    def _is_greeting_only(text: str) -> bool:
        greetings = (
            "добрый день",
            "добрый вечер",
            "здравствуйте",
            "привет",
            "hello",
            "hi",
        )
        lowered = text.lower().strip()
        if (
            any(lowered.startswith(greet) for greet in greetings)
            and len(lowered.split()) <= 4
        ):
            return True
        return False

    @staticmethod
    def _choose_priority(subject: str, body: str, attachments: list[Attachment]) -> str:
        combined = _normalized_lower(" ".join([subject or "", body or ""]))
        attachment_names = _normalized_lower(
            " ".join(att.filename for att in attachments if att.filename)
        )
        attachment_text = _normalized_lower(
            " ".join((att.text or "") for att in attachments if att.text)
        )
        evidence = " ".join((combined, attachment_names, attachment_text)).strip()
        if _contains_any(
            evidence, ("срочно", "urgent", "оплат", "security alert", "offline", "авар")
        ):
            return _normalize_mojibake_text("🔴")
        if _contains_any(
            evidence,
            ("договор", "contract", "согласован", "approval", "счет", "invoice"),
        ):
            return _normalize_mojibake_text("🟡")
        if _contains_any(attachment_names, ("invoice", "счет", "счёт")):
            return _normalize_mojibake_text("🟡")
        if _contains_any(attachment_names, ("contract", "договор")):
            return _normalize_mojibake_text("🟡")
        return _normalize_mojibake_text("🔵")

    @staticmethod
    def _is_image_attachment(attachment: Attachment) -> bool:
        content_type = (attachment.content_type or "").lower()
        filename = (attachment.filename or "").lower()
        if content_type.startswith("image/"):
            return True
        return filename.endswith(
            (".png", ".jpg", ".jpeg", ".gif", ".bmp", ".tiff", ".webp")
        )

    @staticmethod
    def _attachment_kind(attachment: Attachment) -> str:
        filename = (attachment.filename or "").lower()
        content_type = (attachment.content_type or "").lower()
        extension = filename.rsplit(".", 1)[-1] if "." in filename else ""
        if "excel" in content_type or extension in {"xls", "xlsx", "xlsm", "xlsb"}:
            return "XLS"
        if "word" in content_type or extension in {"doc", "docx"}:
            return "DOC"
        if "pdf" in content_type or extension == "pdf":
            return "PDF"
        if extension:
            return extension.upper()
        return "FILE"

    def _normalize_action_subject(
        self,
        mail_type: str,
        subject: str,
        attachments: list[Attachment],
        body_text: str = "",
    ) -> str:
        def _out(text: str) -> str:
            return _normalize_mojibake_text(text)

        normalized_mail_type = _normalized_lower(mail_type).replace("_", "")
        if normalized_mail_type:
            if (
                normalized_mail_type.startswith("act")
                or "reconciliation" in normalized_mail_type
            ):
                return _out("Проверить акт")
            if normalized_mail_type.startswith(
                "invoice"
            ) or normalized_mail_type.startswith("paymentreminder"):
                return _out("Оплатить счёт")
            if normalized_mail_type.startswith("overdueinvoice"):
                return _out("Оплатить счёт")
            if (
                normalized_mail_type.startswith("contract")
                or "amendment" in normalized_mail_type
            ):
                return _out("Проверить договор")

        lowered = _normalized_lower(
            " ".join(
                [
                    subject or "",
                    body_text or "",
                    " ".join(att.text or "" for att in attachments if att.text),
                ]
            )
        )
        if _contains_any(
            lowered,
            (
                "недоступ",
                "offline",
                "авари",
                "инцидент",
                "security",
                "утечк",
                "взлом",
                "phish",
                "promo",
                "скидк",
                "распродаж",
            ),
        ):
            return _out("Проверить")
        if _contains_any(lowered, _FACT_PAYROLL_MARKERS):
            return _out("Ознакомиться")
        if _contains_any(lowered, _NO_ACTION_INFO_MARKERS):
            return _out("Проверить")
        if _contains_any(lowered, _FACT_NO_PAYMENT_MARKERS) or _contains_any(
            lowered, _FACT_NON_PAYMENT_INVOICE_REFERENCE_MARKERS
        ):
            return _out("Проверить")
        if _contains_any(lowered, _RESPONSE_REQUEST_MARKERS) and not _contains_any(
            lowered, ("счет", "счёт", "invoice", "оплат", "договор", "contract", "agreement")
        ):
            return _out("Ответить")
        if _contains_any(lowered, ("счет", "счёт", "invoice", "оплат")):
            return _out("Оплатить счёт")
        if _contains_any(lowered, ("договор", "contract", "соглашени")):
            return _out("Проверить договор")
        if _contains_any(lowered, ("прайс", "цена", "цен")):
            return _out("Проверить цены")
        if any(
            str(att.filename or "").lower().endswith((".xls", ".xlsx"))
            for att in attachments
            if att.filename
        ):
            return _out("Проверить таблицу")
        return _out("Проверить письмо")


__all__ = ["Attachment", "AttachmentSummary", "InboundMessage", "MessageProcessor"]


def _is_shadow_higher(shadow_priority: str, llm_priority: str) -> bool:
    priority_order = {"🔵": 0, "🟡": 1, "🔴": 2}
    return priority_order.get(
        _normalize_priority_value(shadow_priority), 0
    ) > priority_order.get(_normalize_priority_value(llm_priority), 0)


def _lookup_sender_stats(from_email: str) -> dict[str, object]:
    normalized = (from_email or "").strip().lower()
    if not normalized:
        return {}

    try:
        for row in analytics.sender_stats():
            sender = str(row.get("sender_email") or "").strip().lower()
            if sender == normalized:
                return row
    except Exception as exc:  # pragma: no cover - defensive logging
        logger.error("confidence_lookup_failed", error=str(exc))
    return {}


def _recent_history(from_email: str) -> dict[str, object]:
    normalized = (from_email or "").strip().lower()
    if not normalized:
        return {}

    try:
        records = [
            row
            for row in analytics.priority_escalations(limit=50)
            if str(row.get("from_email") or "").strip().lower() == normalized
        ]
        if not records:
            return {}

        escalations = len(records)
        is_trending_up = escalations >= 2
        return {"escalations": escalations, "is_trending_up": is_trending_up}
    except Exception as exc:  # pragma: no cover - defensive logging
        logger.error("confidence_history_failed", error=str(exc))
        return {}


def _sanitize_preview_line(text: str) -> str:
    cleaned = (
        text.replace("<", "")
        .replace(">", "")
        .replace("*", "")
        .replace("_", "")
        .replace("\n", " ")
        .replace("\r", " ")
    )
    return " ".join(cleaned.split())


def _render_sources(
    *,
    subject: str,
    body_text: str,
    attachments: list[dict[str, Any]],
) -> list[str]:
    sources: list[str] = []
    if subject:
        sources.append("subject")
    if body_text:
        sources.append("body")
    if attachments:
        sources.append("attachment_filename")
    if any(_attachment_text_length(attachment) > 0 for attachment in attachments):
        sources.append("attachment_text")
    return sources


def _deadline_within_days(
    commitments: list[Commitment],
    *,
    received_at: datetime,
    days: int,
) -> bool:
    if days <= 0:
        return False
    for commitment in commitments:
        if not commitment.deadline_iso:
            continue
        try:
            deadline_date = datetime.fromisoformat(commitment.deadline_iso).date()
        except ValueError:
            continue
        delta_days = (deadline_date - received_at.date()).days
        if 0 <= delta_days <= days:
            return True
    return False


_TELEGRAM_BODY_LIMIT = 800
_MIN_TELEGRAM_LEN = 40
_MIN_SUMMARY_WORDS = 2
_MIN_SUMMARY_CHARS = 12
_ALLOWED_TG_TAGS = {"<b>", "</b>", "<i>", "</i>", "<tg-spoiler>", "</tg-spoiler>"}
_SUMMARY_PLACEHOLDER_PATTERNS = (
    "проверить письмо",
    "проверь письмо",
    "check email",
    "check mail",
)

_FACT_EXTRACTOR = FactExtractor()
_SUMMARY_NUMBER_PATTERN = re.compile(r"\d+(?:[ \u00A0]?\d+)*(?:[.,]\d+)?")
_DATE_VALUE_PATTERN = re.compile(r"\b\d{1,2}\.\d{1,2}\.(?:\d{2}|\d{4})\b")


@dataclass(frozen=True, slots=True)
class _FactItem:
    label: str
    value: str
    tag: str


def _has_high_risk(insights: list[Insight]) -> bool:
    for insight in insights:
        if insight.severity.upper() != "HIGH":
            continue
        if "risk" in insight.type.lower():
            return True
    return False


def _attachment_kind(attachment: dict[str, Any]) -> str:
    content_type = str(
        attachment.get("content_type") or attachment.get("type") or ""
    ).lower()
    filename = str(attachment.get("filename") or "").lower()
    extension = filename.rsplit(".", 1)[-1] if "." in filename else ""
    if "pdf" in content_type or extension == "pdf":
        return "PDF"
    if "word" in content_type or extension in {"doc", "docx"}:
        return "DOC"
    if (
        "excel" in content_type
        or "spreadsheet" in content_type
        or extension in {"xls", "xlsx"}
    ):
        return "XLS"
    if extension:
        return extension.upper()
    if content_type:
        return content_type.split("/")[-1].upper()
    return "FILE"


def _attachment_text_length(attachment: dict[str, Any]) -> int:
    if isinstance(attachment.get("chars"), int):
        return int(attachment["chars"])
    text = attachment.get("text") or ""
    if isinstance(text, bytes):
        return len(text.decode(errors="ignore"))
    return len(str(text))


def _build_attachment_details(
    attachments: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    details: list[dict[str, Any]] = []
    for attachment in attachments:
        details.append(
            {
                "kind": _attachment_kind(attachment),
                "chars": _attachment_text_length(attachment),
            }
        )
    return details


def _build_attachment_summary(details: list[dict[str, Any]]) -> str:
    if not details:
        return ""
    locale = _resolve_outbound_ui_locale()
    total_chars = sum(detail["chars"] for detail in details)
    lines = [
        (
            f"Attachments: {len(details)}"
            if str(locale).startswith("en")
            else f"Вложения: {len(details)}"
        ),
        (
            f"Total text: {total_chars} chars"
            if str(locale).startswith("en")
            else f"Всего текста: {total_chars} chars"
        ),
    ]
    lines.extend(f"- {detail['kind']}: {detail['chars']} chars" for detail in details)
    return "\n".join(lines)


def _attachment_size_bytes(attachment: dict[str, Any]) -> int:
    for key in ("size_bytes", "size"):
        value = attachment.get(key)
        if isinstance(value, int):
            return int(value)
    content = attachment.get("content")
    if isinstance(content, (bytes, bytearray)):
        return len(content)
    return 0


def _build_no_llm_summary(
    body_text: str,
    attachments: list[dict[str, Any]],
    commitments_present: bool,
) -> str:
    source_lines: list[str] = []
    if body_text.strip():
        source_lines.append(body_text.strip())
    for attachment in attachments:
        text = str(attachment.get("text") or "").strip()
        if text:
            source_lines.append(text)
    if not source_lines:
        return ""

    source = "\n".join(source_lines)
    cleaned = " ".join(source.split())
    if not cleaned:
        return ""

    cleaned = re.sub(r"(?i)sent from my iphone.*$", "", cleaned).strip()
    cleaned = re.sub(r"(?i)this e-mail.*confidential.*$", "", cleaned).strip()
    if not cleaned:
        return ""

    sentence_parts = re.split(r"(?<=[.!?])\s+", cleaned)
    meaningful: list[str] = []
    for part in sentence_parts:
        line = part.strip(" \t\n\r-•")
        if len(line) < 8:
            continue
        lowered = line.lower()
        if any(
            marker in lowered
            for marker in (
                "disclaimer",
                "конфиденциаль",
                "не является публичной офертой",
            )
        ):
            continue
        meaningful.append(line)
        if len(meaningful) == 2:
            break

    if meaningful:
        return "Коротко: " + " ".join(meaningful)
    fallback = cleaned[:220].rstrip()
    if fallback:
        return f"Коротко: {fallback}"
    return ""


def _normalize_fact_value(value: str) -> str:
    cleaned = " ".join((value or "").split())
    cleaned = strip_disallowed_emojis(cleaned)
    return cleaned


def _render_fact_tag(tag: str) -> str:
    if not tag:
        return ""
    return f" ({tag})"


def _fact_items_from_text(text: str, *, tag: str) -> list[_FactItem]:
    if not text:
        return []
    facts = _FACT_EXTRACTOR.extract_facts(text)
    date_matches = {match.group(0) for match in _DATE_VALUE_PATTERN.finditer(text)}
    items: list[_FactItem] = []
    for amount in facts.amounts:
        value = _normalize_fact_value(amount)
        if value:
            if date_matches and any(value in date for date in date_matches):
                continue
            items.append(_FactItem(label="Сумма", value=value, tag=tag))
    for date_value in facts.dates:
        value = _normalize_fact_value(date_value)
        if value:
            items.append(_FactItem(label="Дата", value=value, tag=tag))
    for doc_number in facts.doc_numbers:
        value = _normalize_fact_value(doc_number)
        if value:
            items.append(_FactItem(label="Номер", value=value, tag=tag))
    return items


def _summary_numbers_supported(summary: str, *, subject: str, body_text: str) -> bool:
    summary_numbers = {
        match.group(0) for match in _SUMMARY_NUMBER_PATTERN.finditer(summary or "")
    }
    if not summary_numbers:
        return True
    source_text = f"{subject}\n{body_text}".strip()
    source_numbers = {
        match.group(0) for match in _SUMMARY_NUMBER_PATTERN.finditer(source_text)
    }
    return summary_numbers.issubset(source_numbers)


def _collect_fact_items(
    *,
    subject: str,
    body_text: str,
    attachments: list[dict[str, Any]],
) -> list[_FactItem]:
    items: list[_FactItem] = []
    items.extend(_fact_items_from_text(subject, tag="тема"))
    items.extend(_fact_items_from_text(body_text, tag="письмо"))
    attachment_items: list[_FactItem] = []
    attachment_tags: dict[tuple[str, str], set[str]] = {}
    for attachment in attachments:
        raw_filename = str(attachment.get("filename") or "").strip()
        if not raw_filename:
            continue
        attachment_text = attachment.get("text") or ""
        if isinstance(attachment_text, bytes):
            attachment_text = attachment_text.decode(errors="ignore")
        attachment_text = str(attachment_text)
        if not attachment_text.strip():
            continue
        tag = _escape_dynamic(strip_disallowed_emojis(raw_filename))
        for item in _fact_items_from_text(attachment_text, tag=tag):
            attachment_items.append(item)
            key = (item.label, item.value)
            attachment_tags.setdefault(key, set()).add(tag)
    for item in attachment_items:
        tags = attachment_tags.get((item.label, item.value), set())
        if len(tags) <= 1:
            items.append(item)
        else:
            items.append(_FactItem(label=item.label, value=item.value, tag=""))
    return items


def _contains_numeric_fact(text: str) -> bool:
    return bool(_SUMMARY_NUMBER_PATTERN.search(text or ""))


def _strip_numeric_facts(text: str) -> str:
    cleaned = _SUMMARY_NUMBER_PATTERN.sub(" ", text or "")
    return re.sub(r"\s+", " ", cleaned).strip()


def _strip_attachment_numeric_summary(text: str) -> str:
    cleaned = _strip_numeric_facts(text)
    cleaned = re.sub(r"[в„–#]+", " ", cleaned)
    cleaned = re.sub(r"[в‚Ѕ$в‚¬]+", " ", cleaned)
    cleaned = re.sub(r"\s+", " ", cleaned).strip()
    return cleaned.strip(" -–—:;,.")


def _should_suppress_numeric_facts(
    *,
    extraction_failed: bool,
    confidence_available: bool,
    confidence_percent: int,
    confidence_dots_threshold: int,
) -> bool:
    if extraction_failed:
        return True
    if not confidence_available:
        return True
    return confidence_percent < confidence_dots_threshold


def _select_premium_clarity_fact_items(
    *,
    subject: str,
    body_text: str,
    attachments: list[dict[str, Any]],
    suppress_numeric_facts: bool,
) -> list[_FactItem]:
    if suppress_numeric_facts:
        return []
    items = _collect_fact_items(
        subject=subject,
        body_text=body_text,
        attachments=attachments,
    )
    seen: set[tuple[str, str, str]] = set()
    selected: list[_FactItem] = []
    for item in items:
        key = (item.label, item.value, item.tag)
        if key in seen:
            continue
        seen.add(key)
        selected.append(item)
        if len(selected) >= 2:
            break
    return selected


def _build_premium_clarity_facts(
    *,
    subject: str,
    body_text: str,
    attachments: list[dict[str, Any]],
    suppress_numeric_facts: bool,
) -> str:
    selected = _select_premium_clarity_fact_items(
        subject=subject,
        body_text=body_text,
        attachments=attachments,
        suppress_numeric_facts=suppress_numeric_facts,
    )
    rendered = [
        f"{item.label}: {item.value}{_render_fact_tag(item.tag)}" for item in selected
    ]
    return "; ".join(rendered)


def _fact_type_label(label: str) -> str:
    return {
        "Сумма": "amount",
        "Дата": "date",
        "Номер": "doc_number",
    }.get(label, "other")


def _fact_source_tag(tag: str) -> str:
    if not tag:
        return ""
    if tag == "тема":
        return "subject"
    if tag == "письмо":
        return "body"
    return "attachment"


def _confidence_bucket(
    *,
    confidence_available: bool,
    confidence_percent: int,
) -> str:
    if not confidence_available:
        return "na"
    if confidence_percent >= 75:
        return "hi"
    if confidence_percent >= 50:
        return "med"
    return "low"


def _build_premium_clarity_attachments(
    attachments: list[dict[str, Any]],
    attachment_summaries: list[dict[str, Any]],
    *,
    suppress_numeric_facts: bool,
) -> list[str]:
    locale = _resolve_outbound_ui_locale()
    summary_by_name: dict[str, str] = {}
    for summary in attachment_summaries:
        filename = str(summary.get("filename") or "").strip()
        if not filename:
            continue
        summary_text = str(summary.get("summary") or "").strip()
        if not summary_text:
            continue
        summary_by_name[filename.lower()] = summary_text
    lines = [
        _locale_text(
            locale,
            en=f"📎 Attachments ({len(attachments)}):",
            ru=f"📎 Вложения ({len(attachments)}):",
        )
    ]
    for attachment in attachments[:3]:
        raw_filename = attachment.get("filename") or _locale_text(
            locale, en="attachment", ru="вложение"
        )
        filename = _escape_dynamic(strip_disallowed_emojis(raw_filename))
        summary_text = summary_by_name.get(str(raw_filename).strip().lower(), "")
        summary_text = _normalize_attachment_text(summary_text)
        if summary_text:
            summary_text = _truncate_attachment_text(summary_text)
        if summary_text and suppress_numeric_facts:
            summary_text = _strip_attachment_numeric_summary(summary_text)
        if summary_text:
            safe_text = _escape_dynamic(strip_disallowed_emojis(summary_text))
            lines.append(f"• {filename} — {safe_text}")
        else:
            lines.append(f"• {filename}")
    remaining = len(attachments) - 3
    if remaining > 0:
        lines.append(
            _locale_text(
                locale,
                en=f"... and {remaining} more",
                ru=f"... и ещё {remaining}",
            )
        )
    return lines


def _format_confidence_dots(confidence_percent: int, scale: int) -> str:
    dots_scale = scale if scale in {5, 10} else 10
    filled = min(dots_scale, (confidence_percent * dots_scale) // 100)
    empty = dots_scale - filled
    return f"{'●' * filled}{'○' * empty}"


def _should_show_confidence_dots(
    *,
    mode: str,
    threshold: int,
    confidence_available: bool,
    confidence_percent: int,
) -> bool:
    normalized_mode = (mode or "").strip().lower()
    if normalized_mode not in {"auto", "always", "never"}:
        normalized_mode = "auto"
    if normalized_mode == "never":
        return False
    if not confidence_available:
        return False
    if normalized_mode == "always":
        return True
    return confidence_percent < threshold


def _build_premium_clarity_spoiler_lines(
    lines: list[str],
    *,
    dots: str = "",
) -> list[str]:
    if not lines:
        return []
    sanitized = []
    for line in lines:
        cleaned = (line or "").strip()
        if cleaned:
            sanitized.append(_escape_dynamic(strip_disallowed_emojis(cleaned)))
    if not sanitized:
        return []
    limited = sanitized[:6]
    closing = "</tg-spoiler>"
    if dots:
        closing = f"{closing} {dots}"
    return ["<tg-spoiler>", "Подробнее:", *limited, closing]


def _enforce_premium_clarity_line_budget(
    *,
    base_lines: list[str],
    primary_fact_line: str,
    attachment_lines: list[str],
    action_line: str,
    optional_lines: list[str],
    spoiler_lines: list[str],
    dots_text: str,
    max_lines: int = 18,
) -> list[str]:
    def _build_lines(
        *,
        spoiler_details: list[str],
        optional_details: list[str],
    ) -> list[str]:
        lines = [*base_lines]
        if primary_fact_line:
            lines.append(primary_fact_line)
        lines.extend(attachment_lines)
        lines.append(action_line)
        lines.extend(optional_details)
        spoiler_block = _build_premium_clarity_spoiler_lines(
            spoiler_details,
            dots=dots_text,
        )
        if spoiler_block:
            lines.extend(spoiler_block)
        return lines

    current_optional = list(optional_lines)
    current_spoiler = list(spoiler_lines)
    lines = _build_lines(
        spoiler_details=current_spoiler,
        optional_details=current_optional,
    )
    if len(lines) <= max_lines:
        return lines

    if current_spoiler:
        trimmed_spoiler = list(current_spoiler)
        while (
            trimmed_spoiler
            and len(
                _build_lines(
                    spoiler_details=trimmed_spoiler,
                    optional_details=current_optional,
                )
            )
            > max_lines
        ):
            trimmed_spoiler.pop()
        current_spoiler = trimmed_spoiler
        lines = _build_lines(
            spoiler_details=current_spoiler,
            optional_details=current_optional,
        )
        if len(lines) <= max_lines:
            return lines

    if current_optional:
        trimmed_optional = list(current_optional)
        while (
            trimmed_optional
            and len(
                _build_lines(
                    spoiler_details=current_spoiler,
                    optional_details=trimmed_optional,
                ),
                html=True,
            )
            > max_lines
        ):
            trimmed_optional.pop()
        current_optional = trimmed_optional
        lines = _build_lines(
            spoiler_details=current_spoiler,
            optional_details=current_optional,
        )
        if len(lines) <= max_lines:
            return lines

    lines = _build_lines(
        spoiler_details=[],
        optional_details=current_optional,
    )
    return lines[:max_lines]


def _pick_action_emoji(action_text: str) -> str:
    if _is_urgent_action(action_text):
        return "⚡"
    if not action_text:
        return "⚡"
    lowered_action = action_text.lower()
    if any(token in lowered_action for token in ("ответ", "напис", "сообщ", "reply")):
        return "💬"
    if any(token in lowered_action for token in ("позже", "отлож", "pause")):
        return "⏸️"
    return "⚡"


def _is_urgent_action(action_text: str) -> bool:
    lowered_action = (action_text or "").lower()
    if not lowered_action:
        return False
    urgency_tokens = (
        "срочно",
        "немед",
        "как можно скорее",
        "сегодня",
        "оплат",
        "счет",
        "счёт",
        "invoice",
        "до конца дня",
    )
    return any(token in lowered_action for token in urgency_tokens)


def _count_marker_hits(text: str, markers: tuple[str, ...]) -> int:
    return sum(1 for marker in markers if marker and marker in text)


def _select_premium_short_action(
    *,
    normalized_mail_type: str,
    normalized_subject: str,
    normalized_body: str,
    normalized_action: str,
    normalized_evidence: str,
) -> str:
    tech_security_markers = (
        "недоступен",
        "недоступна",
        "недоступно",
        "offline",
        "outage",
        "device unreachable",
        "не удается подключиться",
        "не удаётся подключиться",
        "security alert",
        "важное оповещение",
        "подозрительный вход",
        "авар",
        "сбой",
    )
    reconciliation_markers = ("акт сверки", "reconciliation")
    signed_markers = (
        "signed contract",
        "signed agreement",
        "подписан договор",
        "подписано",
    )
    promo_markers = (
        "fyi",
        "к сведению",
        "for your information",
        "информацион",
        "ознаком",
        "промо",
        "рассылк",
        "инвести",
        "доходност",
        "вебинар",
        "акция",
    )
    payroll_markers = _FACT_PAYROLL_MARKERS
    no_payment_markers = _FACT_NO_PAYMENT_MARKERS
    no_action_markers = _NO_ACTION_INFO_MARKERS
    response_markers = _RESPONSE_REQUEST_MARKERS
    direct_payment_markers = (
        "оплатить",
        "please pay",
        "pay by",
        "complete payment",
        "payment reminder",
        "second notice",
        "final notice",
        "просроченный счет",
        "просроченный счёт",
        "задолженность",
        "outstanding balance",
    )
    invoice_markers = (
        "invoice",
        "счет",
        "счёт",
        "счет №",
        "счёт №",
        "к оплате",
        "срок оплаты",
        "оплатить до",
        "сумма",
        "итого",
        "всего",
        "оплат",
    )
    strong_invoice_phrases = (
        "счет на оплат",
        "счёт на оплат",
        "invoice",
        "к оплате",
        "срок оплаты",
        "оплатить до",
        "счет №",
        "счёт №",
    )

    if any(marker in normalized_evidence for marker in tech_security_markers):
        return "Проверить"
    if (
        normalized_mail_type.startswith("ACT")
        or "RECONCILIATION" in normalized_mail_type
    ):
        return "Сверить"
    if any(marker in normalized_evidence for marker in reconciliation_markers):
        return "Сверить"
    if "SIGNED" in normalized_mail_type and any(
        token in normalized_mail_type for token in ("CONTRACT", "AGREEMENT")
    ):
        return "Зафиксировать"
    if any(marker in normalized_evidence for marker in signed_markers):
        return "Зафиксировать"
    if any(marker in normalized_evidence for marker in no_action_markers):
        return "Проверить"
    if any(marker in normalized_evidence for marker in no_payment_markers):
        return "Проверить"
    if any(marker in normalized_evidence for marker in promo_markers):
        return "Ознакомиться"
    if any(marker in normalized_evidence for marker in payroll_markers):
        return "Ознакомиться"

    subject_invoice_hits = _count_marker_hits(normalized_subject, invoice_markers)
    body_invoice_hits = _count_marker_hits(normalized_body, invoice_markers)
    evidence_invoice_hits = _count_marker_hits(normalized_evidence, invoice_markers)
    strong_invoice_signal = any(
        phrase in normalized_subject or phrase in normalized_body
        for phrase in strong_invoice_phrases
    )
    invoice_signal = strong_invoice_signal or (
        subject_invoice_hits >= 1
        and (body_invoice_hits >= 1 or evidence_invoice_hits >= 2)
    )
    if (
        normalized_mail_type.startswith("INVOICE")
        or "PAYMENT_REMINDER" in normalized_mail_type
    ):
        invoice_signal = invoice_signal or (
            subject_invoice_hits + body_invoice_hits >= 1
        )
    if not invoice_signal:
        action_invoice_hits = _count_marker_hits(normalized_action, invoice_markers)
        invoice_signal = action_invoice_hits >= 2 or any(
            phrase in normalized_action for phrase in strong_invoice_phrases
        )
    if invoice_signal:
        if (
            normalized_mail_type.startswith("PAYMENT_REMINDER")
            or any(marker in normalized_evidence for marker in direct_payment_markers)
        ):
            return "Оплатить"
        return "Проверить"

    if any(marker in normalized_evidence for marker in response_markers):
        return "Ответить"
    if any(token in normalized_action for token in ("ответ", "reply", "напис")):
        return "Ответить"
    return "Проверить"


def _build_premium_clarity_text(
    *,
    priority: str,
    received_at: datetime,
    from_email: str,
    from_name: str | None,
    subject: str,
    mail_type: str,
    action_line: str,
    body_summary: str,
    body_text: str,
    attachments: list[dict[str, Any]],
    attachment_summaries: list[dict[str, Any]],
    insights: list[Insight],
    insight_digest: InsightDigest | None,
    commitments: list[Commitment],
    attachments_count: int,
    extracted_text_len: int,
    confidence_percent: int,
    confidence_available: bool,
    confidence_dots_mode: str,
    confidence_dots_threshold: int,
    confidence_dots_scale: int,
    extraction_failed: bool,
) -> str:
    priority = _normalize_priority_value(strip_disallowed_emojis(priority or ""))
    locale = _resolve_outbound_ui_locale()
    sender_display = from_email or from_name or _locale_text(
        locale, en="unknown", ru="неизвестно"
    )
    safe_sender = _escape_dynamic(strip_disallowed_emojis(sender_display))
    safe_subject = _escape_dynamic(
        strip_disallowed_emojis(
            subject or _locale_text(locale, en="(no subject)", ru="(без темы)")
        )
    )
    action_text = strip_disallowed_emojis(_resolve_action_line(action_line))
    normalized_mail_type = (mail_type or "").strip().upper()
    normalized_action = _normalized_lower(re.sub(r"[\W_]+", " ", action_text).strip())
    normalized_subject = _normalized_lower(
        re.sub(r"[\W_]+", " ", subject or "").strip()
    )
    normalized_body = _normalized_lower(
        re.sub(
            r"[\W_]+", " ", " ".join(part for part in (body_summary, body_text) if part)
        ).strip()
    )
    evidence_text = " ".join(
        part
        for part in (
            action_text,
            subject,
            body_summary,
            body_text,
            " ".join(
                str(attachment.get("filename") or "") for attachment in attachments
            ),
            " ".join(
                str(attachment.get("text") or "")[:180] for attachment in attachments
            ),
            " ".join(str(item.get("summary") or "") for item in attachment_summaries),
        )
        if part
    )
    fact_body_text = _main_body_for_facts(body_text)
    fact_text = " ".join(
        part
        for part in (
            subject,
            body_summary,
            fact_body_text,
            " ".join(str(attachment.get("text") or "") for attachment in attachments),
        )
        if part
    )
    message_facts = _collect_message_facts(
        subject=subject,
        body_text=" ".join(part for part in (body_summary, fact_body_text) if part),
        attachments=attachments,
        mail_type=mail_type,
    )
    message_facts = _validate_message_facts(message_facts, evidence_text=fact_text)
    message_facts = _score_message_facts(
        message_facts,
        evidence_text=fact_text,
        attachment_text=" ".join(
            str(attachment.get("text") or "") for attachment in attachments
        ),
    )
    message_facts = _consistency_check_message_facts(
        message_facts,
        evidence_text=fact_text,
        attachment_text=" ".join(
            str(attachment.get("text") or "") for attachment in attachments
        ),
    )
    context = _detect_conversation_context(
        subject=subject,
        body_text=" ".join(part for part in (body_summary, body_text) if part),
        message_facts=message_facts,
    )
    fact_evidence = " ".join(
        str(value)
        for value in (
            message_facts.get("doc_kind"),
            message_facts.get("amount"),
            message_facts.get("due_date"),
            message_facts.get("doc_number"),
        )
        if value
    )
    if fact_evidence:
        evidence_text = " ".join((evidence_text, fact_evidence)).strip()
    normalized_evidence = _normalized_lower(
        re.sub(r"[\W_]+", " ", evidence_text).strip()
    )
    short_action = _select_premium_short_action(
        normalized_mail_type=normalized_mail_type,
        normalized_subject=normalized_subject,
        normalized_body=normalized_body,
        normalized_action=normalized_action,
        normalized_evidence=normalized_evidence,
    )
    decision = _build_message_decision(
        priority=priority,
        action_line=short_action,
        summary=body_summary,
        message_facts=message_facts,
        sender_email=from_email,
        subject=subject,
        body_text=body_text,
        attachments=attachments,
        context=context,
    )
    short_action = decision.action
    body_summary = decision.summary
    safe_action = _escape_dynamic(
        tg_renderer._localize_outbound_action(short_action, locale=locale)
    )
    excerpt_source = (body_summary or "").strip() or (body_text or "").strip()
    excerpt = tg_renderer._clean_excerpt(excerpt_source, max_lines=3)

    if attachments:
        first_name = _escape_dynamic(
            strip_disallowed_emojis(
                str(
                    attachments[0].get("filename")
                    or _locale_text(locale, en="attachment", ru="вложение")
                )
            )
        )
        if len(attachments) == 1:
            attachment_line = _locale_text(
                locale,
                en=f"📎 1 attachment: {first_name}",
                ru=f"📎 1 вложение: {first_name}",
            )
        else:
            attachment_line = _locale_text(
                locale,
                en=f"📎 {len(attachments)} attachments",
                ru=f"📎 {len(attachments)} вложения",
            )
    else:
        attachment_line = _locale_text(
            locale, en="📎 0 attachments", ru="📎 0 вложений"
        )

    lines = [
        f"{priority} {_locale_text(locale, en='from', ru='от')} {safe_sender}:",
        safe_subject,
        safe_action,
        "",
        attachment_line,
    ]
    if excerpt:
        lines.extend(
            _escape_dynamic(strip_disallowed_emojis(line))
            for line in excerpt.splitlines()[:3]
            if line.strip()
        )

    deduped_lines = tg_renderer.dedup_rendered_lines(lines)
    return "\n".join(deduped_lines)


def _trim_telegram_body(text: str) -> str:
    # Whole lines + plain-text cut: a raw char cut could split a tag or entity.
    return cap_telegram_text(text.strip(), limit=_TELEGRAM_BODY_LIMIT)


def _looks_like_subject_only(text: str, subject: str) -> bool:
    if not text.strip():
        return True
    lines = [line.strip() for line in text.splitlines() if line.strip()]
    if len(lines) > 2:
        return False
    normalized = " ".join(lines).lower()
    normalized_subject = (subject or "").strip().lower()
    if normalized_subject and normalized_subject in normalized:
        return len(normalized) <= len(normalized_subject) + 10
    return len(lines) == 1


def _build_minimal_telegram_payload(
    *,
    priority: str,
    from_email: str,
    subject: str,
    attachments: list[dict[str, Any]],
    metadata: dict[str, Any],
    reply_markup: dict[str, Any] | None,
) -> TelegramPayload:
    minimal_attachments: list[dict[str, Any]] = []
    for attachment in attachments:
        minimal_attachments.append(
            {
                "filename": attachment.get("filename") or "",
                "content_type": attachment.get("content_type")
                or attachment.get("type")
                or "",
                "text": "",
            }
        )
    minimal_text = tg_renderer.build_minimal_telegram_text(
        priority=priority,
        from_email=from_email,
        subject=subject,
        attachments=minimal_attachments,
        locale=_resolve_outbound_ui_locale(),
    )
    trimmed_text = _trim_telegram_body(minimal_text)
    return TelegramPayload(
        html_text=trimmed_text,
        priority=priority,
        metadata=metadata,
        reply_markup=reply_markup,
    )


def _interpretation_amount_text(amount: float | None) -> str:
    if amount is None:
        return ""
    try:
        rounded = int(round(float(amount)))
    except (TypeError, ValueError):
        return ""
    if rounded <= 0:
        return ""
    return _format_amount_value(rounded)


def _build_telegram_text(
    *,
    priority: str,
    from_email: str,
    subject: str,
    action_line: str,
    mail_type: str = "",
    body_summary: str,
    body_text: str,
    attachments: list[dict[str, Any]] | None = None,
    attachment_summary: str | None = None,
    relationship_profile: dict[str, Any] | None = None,
    interpretation: MessageInterpretation | None = None,
) -> str:
    locale = _resolve_outbound_ui_locale()
    attachments = attachments or []
    resolved_action = _resolve_action_line(action_line)
    mail_type_for_render = mail_type

    if interpretation is not None:
        interpreted_doc_kind = str(interpretation.doc_kind or "").strip().lower()
        mail_type_for_render = interpreted_doc_kind.upper() or mail_type
        message_facts: dict[str, Any] = {
            "doc_kind": interpreted_doc_kind,
            "amount": _interpretation_amount_text(interpretation.amount),
            "due_date": str(interpretation.due_date or "").strip(),
            "invoice_signal": interpreted_doc_kind == "invoice",
            "payroll_signal": interpreted_doc_kind == "payroll",
            "contract_signal": interpreted_doc_kind == "contract",
            "incident_signal": interpreted_doc_kind == "incident",
        }
        interpreted_action = str(interpretation.action or "").strip()
        if interpreted_action:
            resolved_action = _resolve_action_line(interpreted_action)
    else:
        fact_body_text = _main_body_for_facts(body_text)
        fact_text = " ".join(
            part
            for part in (
                subject,
                body_summary,
                fact_body_text,
                " ".join(
                    str(attachment.get("text") or "") for attachment in attachments
                ),
            )
            if part
        )
        message_facts = _collect_message_facts(
            subject=subject,
            body_text=" ".join(part for part in (body_summary, fact_body_text) if part),
            attachments=attachments,
            mail_type=mail_type,
        )
        message_facts = _validate_message_facts(message_facts, evidence_text=fact_text)
        message_facts = _score_message_facts(
            message_facts,
            evidence_text=fact_text,
            attachment_text=" ".join(
                str(attachment.get("text") or "") for attachment in attachments
            ),
        )
        message_facts = _consistency_check_message_facts(
            message_facts,
            evidence_text=fact_text,
            attachment_text=" ".join(
                str(attachment.get("text") or "") for attachment in attachments
            ),
        )

    if attachment_summary is None:
        rendered = tg_renderer.render_telegram_message(
            priority=priority,
            from_email=from_email,
            subject=subject,
            action_line=resolved_action,
            summary=body_summary,
            attachments=attachments,
            mail_type=mail_type_for_render,
            message_facts=message_facts,
            relationship_profile=relationship_profile,
            locale=locale,
        )
        return _normalize_mojibake_text(rendered)
    fields = tg_renderer.apply_semantic_gates(
        action_line=resolved_action,
        summary=body_summary,
    )
    safe_sender = escape_tg_html(
        from_email or ("unknown" if str(locale).startswith("en") else "неизвестно")
    )
    safe_subject = escape_tg_html(
        subject or ("(no subject)" if str(locale).startswith("en") else "(без темы)")
    )
    safe_summary = escape_tg_html(fields.summary or "")
    localized_action = tg_renderer._localize_outbound_action(
        fields.action_line,
        locale=locale,
    )
    if not localized_action:
        localized_action = (
            "No action needed"
            if str(locale).startswith("en")
            else "Действий не требуется"
        )
    body_lines = tg_renderer._maybe_drop_duplicate_subject_line(
        subject,
        [localized_action],
    )
    lines = [
        f"{priority} {'from' if str(locale).startswith('en') else 'от'} {safe_sender} — {safe_subject}"
    ]
    if body_lines:
        lines.append(escape_tg_html(body_lines[0]))
    if safe_summary:
        lines.append(safe_summary)
    if attachment_summary is None and attachments:
        attachment_summary = _build_attachment_summary(
            _build_attachment_details(attachments)
        )
    if attachment_summary:
        lines.append(attachment_summary)
    return _normalize_mojibake_text(tg_renderer.dedup_rendered_text("\n".join(lines)))


def _build_progressive_telegram_payload(
    *,
    priority: str,
    metadata: dict[str, Any],
) -> TelegramPayload:
    locale = _resolve_outbound_ui_locale()
    return TelegramPayload(
        html_text=_normalize_mojibake_text(
            "📧 Email received\nProcessing attachments…"
            if str(locale).startswith("en")
            else "📧 Письмо получено\nОбрабатываю вложения…"
        ),
        priority=priority,
        metadata=metadata,
        reply_markup=None,
    )


def _normalize_action_line(action_line: str) -> str:
    cleaned = (action_line or "").strip()
    if cleaned.lower().startswith("сделать:"):
        cleaned = cleaned.split(":", 1)[1].strip()
    return cleaned


def _resolve_action_line(action_line: str) -> str:
    cleaned = _normalize_mojibake_text(_normalize_action_line(action_line))
    if not cleaned:
        return "Проверить"
    normalized = re.sub(r"[\W_]+", " ", cleaned.lower()).strip()
    generic_actions = {
        "действий не требуется",
        "действие не требуется",
        "требует рассмотрения",
        "проверьте вручную",
        "attention needed",
        "недостаточно данных для оценки",
    }
    if normalized in generic_actions:
        return "Проверить"
    return cleaned


def _build_priority_signal_text(
    body_text: str, attachments: list[dict[str, Any]]
) -> str:
    base = (body_text or "").strip()
    signals: list[str] = []
    cleaned_attachment_texts: list[str] = []
    for attachment in attachments[:4]:
        filename = str(attachment.get("filename") or "").strip()
        if not filename:
            continue
        filename_lower = filename.lower()
        signals.append(filename_lower)
        attachment_text = _clean_attachment_page_artifacts(
            str(attachment.get("text") or "")
        ).strip()
        if attachment_text:
            cleaned_attachment_texts.append(attachment_text)
        doc_type = _detect_attachment_doc_type(
            filename=filename_lower,
            content_type=attachment.get("content_type") or attachment.get("type"),
        )
        context_source = " ".join(
            part
            for part in (
                body_text or "",
                filename,
                attachment_text[:240],
            )
            if part
        )
        has_table_context = _has_keyword_context(
            context_source, _ATTACHMENT_CONTEXT_KEYWORDS
        )
        if doc_type == "TABLE" and not has_table_context:
            continue
        if filename_lower.endswith((".xls", ".xlsx", ".xlsm", ".xlsb")):
            signals.append("excel attachment")
        if attachment_text:
            fact = pick_attachment_fact(attachment_text, filename_lower, doc_type)
            if fact:
                signals.append(fact[:180])
            compact_text = re.sub(r"\s+", " ", attachment_text)
            if len(compact_text) > 220:
                compact_text = compact_text[:219].rstrip() + "…"
            signals.append(compact_text)
    fact_body_text = _main_body_for_facts(body_text)
    fact_text = " ".join(
        part
        for part in (
            fact_body_text,
            " ".join(cleaned_attachment_texts),
        )
        if part
    )
    facts = _collect_message_facts(
        subject="",
        body_text=fact_body_text,
        attachments=attachments,
        mail_type="",
    )
    facts = _validate_message_facts(facts, evidence_text=fact_text)
    facts = _score_message_facts(
        facts,
        evidence_text=fact_text,
        attachment_text=" ".join(cleaned_attachment_texts),
    )
    facts = _consistency_check_message_facts(
        facts,
        evidence_text=fact_text,
        attachment_text=" ".join(cleaned_attachment_texts),
    )
    if facts["doc_kind"]:
        signals.append(str(facts["doc_kind"]))
    if facts["amount"]:
        signals.append(f"amount {facts['amount']}")
    if facts["due_date"]:
        signals.append(f"due {facts['due_date']}")
    if facts["doc_number"]:
        signals.append(f"doc {facts['doc_number']}")
    if facts["invoice_signal"]:
        signals.append("invoice payment required")
    if facts["contract_signal"]:
        signals.append("contract signature required")
    if facts["incident_signal"]:
        signals.append("incident security alert")
    if not signals:
        return base
    signal_text = " ".join(dict.fromkeys(signals))
    return " ".join(part for part in (base, signal_text) if part).strip()


_FACT_AMOUNT_RE = re.compile(
    r"(\d{1,3}(?:[ ,\u00a0]\d{3})+|\d{4,})(?:[\.,]\d{1,2})?\s*(?:\u20bd|\u0440\u0443\u0431\.?|rub|rur|usd|\$|eur|\u20ac)?",
    re.IGNORECASE,
)
_FACT_DUE_RE = re.compile(
    r"(?:\u043e\u043f\u043b\u0430\u0442(?:\u0438\u0442\u044c|\u0430|\u0435)?\s*\u0434\u043e|\u0443\u043f\u043b\u0430\u0442\u0438\u0442\u044c\s*\u0434\u043e|\u0441\u0440\u043e\u043a\s*\u043e\u043f\u043b\u0430\u0442[\u044b\u0438]?|pay\s*by|due\s*date|payment\s*due)\s*[:\-]?\s*(\d{2}\.\d{2}(?:\.\d{2,4})?)",
    re.IGNORECASE,
)
_FACT_DATE_RE = re.compile(r"\b\d{2}\.\d{2}(?:\.\d{2,4})?\b")
_FACT_DOC_NUMBER_RE = re.compile(
    r"(?:\u0441\u0447[\u0435\u0451]\u0442|invoice|\u0434\u043e\u0433\u043e\u0432\u043e\u0440|contract|\u0430\u043a\u0442)\s*(?:\u2116|no\.?|n\s*\u00b0)\s*([0-9a-z\u0430-\u044f\-/]{1,32})",
    re.IGNORECASE,
)
_FACT_INVOICE_MARKERS = (
    "счет",
    "счёт",
    "invoice",
    "к оплате",
    "оплатить",
    "срок оплаты",
    "итого",
)
_FACT_PAYROLL_MARKERS = (
    "расчетный листок",
    "расчётный листок",
    "зарплат",
    "начислен",
    "удержан",
    "оклад",
    "табель",
    "ведомость",
    "reconciliation statement",
    "акт сверки",
    "взаимных расчетов",
    "взаимных расчётов",
)
_FACT_CONTRACT_MARKERS = ("договор", "contract", "agreement", "подпис", "signature")
_FACT_INCIDENT_MARKERS = (
    "недоступ",
    "offline",
    "outage",
    "security alert",
    "подозрительный вход",
    "авар",
    "инцидент",
    "сбой",
)
_FACT_DECISION_SIGNAL_MARKERS = {
    "invoice": _FACT_INVOICE_MARKERS,
    "payroll": _FACT_PAYROLL_MARKERS,
    "contract": _FACT_CONTRACT_MARKERS,
    "incident": _FACT_INCIDENT_MARKERS,
}
_INVOICE_AMOUNT_POSITIVE_MARKERS = (
    "итого к оплате",
    "к оплате",
    "сумма к оплате",
    "итого",
    "итоговый платеж",
    "итоговый платёж",
    "payable",
    "amount due",
)
_PAYROLL_AMOUNT_NEGATIVE_MARKERS = (
    "начислено",
    "удержано",
    "всего начислено",
    "налог",
    "страховые",
    "к выплате",
    "акт сверки",
    "взаимных расчетов",
    "взаимных расчётов",
)
_PAYROLL_AMOUNT_POSITIVE_MARKERS = ("к выплате", "итого к выплате", "начислено")
_CONTEXT_REPLY_SUBJECT_MARKERS = ("re:", "отв:", "reply:")
_CONTEXT_FORWARD_SUBJECT_MARKERS = ("fw:", "fwd:", "переслано:")
_CONTEXT_CONFIRMATION_MARKERS = (
    "оплатили",
    "подтверждаем",
    "согласовано",
    "получено",
    "спасибо",
)
_CONTEXT_DISCUSSION_MARKERS = (
    "исправили",
    "обновили",
    "комментарий",
    "правка",
    "правки",
)
_PAYMENT_ACTION_MARKERS = ("оплат", "payment", "pay")
_DIRECT_PAYMENT_INTENT_MARKERS = (
    "оплатить",
    "please pay",
    "pay by",
    "complete payment",
    "final notice",
    "second notice",
    "payment reminder",
    "overdue payment",
    "outstanding balance",
)
_CONTRACT_FINAL_ACTION_MARKERS = ("подпис", "соглас", "утверд", "заключ")
_FACT_CURRENCY_RE = re.compile(r"(руб\.?|₽|usd|\$|eur|€)", re.IGNORECASE)
_FACT_MAX_AMOUNT = 10_000_000_000
_FACT_ENGLISH_MONTH_DATE_RE = re.compile(
    r"\b(?:jan(?:uary)?|feb(?:ruary)?|mar(?:ch)?|apr(?:il)?|may|jun(?:e)?|"
    r"jul(?:y)?|aug(?:ust)?|sep(?:tember)?|oct(?:ober)?|nov(?:ember)?|"
    r"dec(?:ember)?)\s+\d{1,2},\s+\d{4}\b",
    re.IGNORECASE,
)
_ENGLISH_MONTH_TO_NUMBER = {
    "jan": 1,
    "january": 1,
    "feb": 2,
    "february": 2,
    "mar": 3,
    "march": 3,
    "apr": 4,
    "april": 4,
    "may": 5,
    "jun": 6,
    "june": 6,
    "jul": 7,
    "july": 7,
    "aug": 8,
    "august": 8,
    "sep": 9,
    "september": 9,
    "oct": 10,
    "october": 10,
    "nov": 11,
    "november": 11,
    "dec": 12,
    "december": 12,
}
_FACT_NO_PAYMENT_MARKERS = (
    "no payment is needed",
    "nothing to pay",
    "payment is not needed",
    "no payment action is required",
    "payment action is not required",
    "оплачивать ничего не нужно",
    "оплата не требуется",
    "не нужно оплачивать",
    "действий по оплате не требуется",
)
_FACT_NON_PAYMENT_INVOICE_REFERENCE_MARKERS = (
    "historic invoice",
    "invoice copy",
    "old invoice",
    "старый счет",
    "старый счёт",
    "копия счета",
    "копия счёта",
    "отправим счет",
    "отправим счёт",
    "send invoice later",
    "for reference",
)
_RESPONSE_REQUEST_MARKERS = (
    "please confirm",
    "confirm receipt",
    "confirm whether",
    "let us know",
    "respond by",
    "reply",
    "подтверд",
    "сможете ли",
    "можете ли",
    "сообщить",
)
_NO_ACTION_INFO_MARKERS = (
    "действий не требуется",
    "действие не требуется",
    "no action needed",
    "for reference",
)
_CONTRACT_DEADLINE_RE = re.compile(
    r"(?:подписать|подписание|sign|signature|review and sign|approve|agreement|contract|договор)"
    r"[^.\n]{0,80}?(?:by|до)\s*(\d{2}\.\d{2}(?:\.\d{2,4})?)",
    re.IGNORECASE,
)
_CONTRACT_DEADLINE_EN_RE = re.compile(
    r"(?:sign|signature|review and sign|approve|agreement|contract)"
    r"[^.\n]{0,80}?(?:by)\s*"
    r"((?:jan(?:uary)?|feb(?:ruary)?|mar(?:ch)?|apr(?:il)?|may|jun(?:e)?|"
    r"jul(?:y)?|aug(?:ust)?|sep(?:tember)?|oct(?:ober)?|nov(?:ember)?|"
    r"dec(?:ember)?)\s+\d{1,2},\s+\d{4})",
    re.IGNORECASE,
)


_AMOUNT_POSITIVE_CONTEXT_MARKERS = tuple(
    dict.fromkeys((*_INVOICE_AMOUNT_POSITIVE_MARKERS, "total payable"))
)
_AMOUNT_NEGATIVE_CONTEXT_MARKERS = tuple(
    dict.fromkeys(
        (
            *_PAYROLL_AMOUNT_NEGATIVE_MARKERS,
            "\u043d\u043e\u043c\u0435\u0440",
            "\u0441\u0442\u0440\u043e\u043a\u0430",
        )
    )
)
_AMOUNT_EVIDENCE_KEYWORDS = tuple(
    dict.fromkeys(
        (
            *_AMOUNT_POSITIVE_CONTEXT_MARKERS,
            "\u0438\u0442\u043e\u0433\u043e",
            "\u043a \u043e\u043f\u043b\u0430\u0442\u0435",
            "\u0441\u0443\u043c\u043c\u0430",
            "\u043e\u043f\u043b\u0430\u0442",
            "\u0440\u0443\u0431",
            "invoice",
            "\u0441\u0447\u0435\u0442",
            "\u0441\u0447\u0451\u0442",
            "amount due",
            "total payable",
            "total",
        )
    )
)
_DUE_DATE_EVIDENCE_KEYWORDS = (
    "\u043e\u043f\u043b\u0430\u0442\u0438\u0442\u044c \u0434\u043e",
    "\u0441\u0440\u043e\u043a \u043e\u043f\u043b\u0430\u0442\u044b",
    "\u0443\u043f\u043b\u0430\u0442\u0438\u0442\u044c \u0434\u043e",
    "pay by",
    "due date",
    "payment due",
)
_DOC_NUMBER_EVIDENCE_KEYWORDS = (
    "\u0441\u0447\u0435\u0442",
    "\u0441\u0447\u0451\u0442",
    "invoice",
    "\u0434\u043e\u0433\u043e\u0432\u043e\u0440",
    "contract",
    "\u0430\u043a\u0442",
)
_TABLE_TOTAL_ANCHORS = (
    "\u0438\u0442\u043e\u0433\u043e",
    "\u043a \u043e\u043f\u043b\u0430\u0442\u0435",
    "\u0441\u0443\u043c\u043c\u0430 \u043a \u043e\u043f\u043b\u0430\u0442\u0435",
    "amount due",
    "total payable",
    "total due",
)
_ATTACHMENT_SUBTOTAL_ANCHORS = (
    "subtotal",
    "sub total",
    "\u043f\u043e\u0434\u044b\u0442\u043e\u0433",
    "\u0431\u0435\u0437 \u043d\u0434\u0441",
    "\u0432\u0441\u0435\u0433\u043e \u0442\u043e\u0432\u0430\u0440\u043e\u0432",
)
_ATTACHMENT_TAX_ANCHORS = (
    "tax",
    "vat",
    "\u043d\u0434\u0441",
    "\u043d\u0430\u043b\u043e\u0433",
)
_ATTACHMENT_NON_TOTAL_ANCHORS = tuple(
    dict.fromkeys(
        (
            *_PAYROLL_AMOUNT_NEGATIVE_MARKERS,
            "\u043e\u0441\u0442\u0430\u0442\u043e\u043a",
            "\u0441\u0430\u043b\u044c\u0434\u043e",
            "balance",
            "page",
            "\u0441\u0442\u0440.",
            "\u0441\u0442\u0440\u0430\u043d\u0438\u0446\u0430",
        )
    )
)
_ATTACHMENT_STRONG_TOTAL_ANCHORS = tuple(
    dict.fromkeys((*_TABLE_TOTAL_ANCHORS, "payable", "total"))
)
_ATTACHMENT_PAGE_MARKER_RE = re.compile(
    r"^\s*(?:page|стр\.?|страница)\s*\d+(?:\s*(?:/|of|из)\s*\d+)?\s*$",
    re.IGNORECASE,
)
_ATTACHMENT_CONTEXT_KEYWORDS = tuple(
    dict.fromkeys(
        (
            *_AMOUNT_EVIDENCE_KEYWORDS,
            *_FACT_CONTRACT_MARKERS,
            *_FACT_INCIDENT_MARKERS,
            *_FACT_INVOICE_MARKERS,
        )
    )
)
_STRONG_CONSISTENCY_ISSUES = {
    "payroll_overrides_invoice",
    "subtotal_tax_total_mismatch",
    "line_total_mismatch",
    "attachment_non_invoice_table",
    "due_date_not_after_invoice_date",
    "due_date_header_not_payment",
}


def _has_keyword_context(text: str, keywords: tuple[str, ...]) -> bool:
    normalized = _normalized_lower(text)
    if not normalized:
        return False
    return any(
        keyword and _contains_any(normalized, (str(keyword),)) for keyword in keywords
    )


def _attachment_boundary_key(line: str) -> str:
    normalized = _normalized_lower(" ".join(str(line or "").split()))
    if not normalized:
        return ""
    return re.sub(r"\d+", "#", normalized)


def _clean_attachment_page_artifacts(text: str) -> str:
    source = _normalize_mojibake_text(str(text or ""))
    if not source.strip():
        return ""

    raw_pages = [page for page in re.split(r"\f+", source) if page.strip()]
    if not raw_pages:
        raw_pages = [source]

    pages: list[list[str]] = []
    boundary_counts: dict[str, int] = {}

    for page in raw_pages:
        lines = [
            line.rstrip()
            for line in page.splitlines()
            if line.strip()
            and not _ATTACHMENT_PAGE_MARKER_RE.fullmatch(" ".join(line.split()))
        ]
        pages.append(lines)
        if len(raw_pages) <= 1:
            continue
        boundary_lines = lines[:2] + lines[-2:]
        seen_page_keys: set[str] = set()
        for line in boundary_lines:
            key = _attachment_boundary_key(line)
            if not key or key in seen_page_keys:
                continue
            seen_page_keys.add(key)
            boundary_counts[key] = boundary_counts.get(key, 0) + 1

    repeated_boundary_keys = {
        key for key, count in boundary_counts.items() if count >= 2
    }
    if not repeated_boundary_keys:
        return "\n".join(
            "\n".join(line for line in page if line.strip())
            for page in pages
            if any(line.strip() for line in page)
        ).strip()

    cleaned_pages: list[str] = []
    for page_lines in pages:
        boundary_keys = {
            _attachment_boundary_key(line)
            for line in page_lines[:2] + page_lines[-2:]
            if _attachment_boundary_key(line)
        }
        kept_lines = [
            line
            for line in page_lines
            if _attachment_boundary_key(line) not in repeated_boundary_keys
            or _attachment_boundary_key(line) not in boundary_keys
        ]
        if kept_lines:
            cleaned_pages.append("\n".join(kept_lines))
    return "\n".join(cleaned_pages).strip()


def _select_attachment_line_amount(
    line: str,
) -> tuple[str, float] | tuple[None, None]:
    amount_candidates: list[tuple[str, float]] = []
    for match in _FACT_AMOUNT_RE.finditer(line):
        candidate = " ".join(match.group(0).replace("В ", " ").split())
        digits = re.sub(r"[^0-9]", "", candidate)
        if not digits:
            continue
        try:
            candidate_int = int(digits)
        except ValueError:
            continue
        if candidate_int <= 10 or candidate_int >= _FACT_MAX_AMOUNT:
            continue
        parsed = _to_float_amount(candidate)
        if parsed is None:
            continue
        amount_candidates.append((candidate, parsed))
    if not amount_candidates:
        return None, None
    return amount_candidates[-1]


def _extract_attachment_table_profile(text: str) -> dict[str, Any]:
    cleaned_text = _clean_attachment_page_artifacts(text)
    profile: dict[str, Any] = {
        "cleaned_text": cleaned_text,
        "total_text": "",
        "total_value": None,
        "subtotal_value": None,
        "tax_value": None,
        "line_sum": None,
        "negative_context": False,
        "table_like": False,
        "has_consistent_total": False,
        "has_conflict": False,
        "subtotal_tax_consistent": False,
        "subtotal_tax_conflict": False,
        "line_sum_consistent": False,
        "line_sum_conflict": False,
    }
    if not cleaned_text.strip():
        return profile

    lowered = _normalized_lower(cleaned_text)
    profile["negative_context"] = _contains_any(lowered, _ATTACHMENT_NON_TOTAL_ANCHORS)

    total_candidate: tuple[int, str, float] | None = None
    line_totals: list[float] = []
    for raw_line in cleaned_text.splitlines():
        line = " ".join(raw_line.replace("|", " ").split())
        normalized_line = _normalized_lower(line)
        if not normalized_line:
            continue
        amount_text, amount_value = _select_attachment_line_amount(line)
        if amount_text is None or amount_value is None:
            continue

        has_total_anchor = _contains_any(normalized_line, _ATTACHMENT_STRONG_TOTAL_ANCHORS)
        has_subtotal_anchor = _contains_any(
            normalized_line, _ATTACHMENT_SUBTOTAL_ANCHORS
        )
        has_tax_anchor = _contains_any(normalized_line, _ATTACHMENT_TAX_ANCHORS)
        has_negative_anchor = _contains_any(
            normalized_line, _ATTACHMENT_NON_TOTAL_ANCHORS
        )
        if has_total_anchor or has_subtotal_anchor or has_tax_anchor:
            profile["table_like"] = True
        if has_subtotal_anchor:
            profile["subtotal_value"] = amount_value
            continue
        if has_tax_anchor:
            profile["tax_value"] = amount_value
            continue
        if has_total_anchor and not has_negative_anchor:
            priority = 2 if _contains_any(normalized_line, _TABLE_TOTAL_ANCHORS) else 1
            if total_candidate is None or priority > total_candidate[0]:
                total_candidate = (priority, amount_text, amount_value)
            elif total_candidate is not None and priority == total_candidate[0]:
                if amount_value >= total_candidate[2]:
                    total_candidate = (priority, amount_text, amount_value)
            continue
        if has_negative_anchor:
            continue
        separators = raw_line.count("\t") + raw_line.count("|")
        numeric_tokens = len(list(_FACT_AMOUNT_RE.finditer(raw_line)))
        if separators > 0 or numeric_tokens >= 2:
            profile["table_like"] = True
            line_totals.append(amount_value)

    if total_candidate is not None:
        _, total_text, total_value = total_candidate
        profile["total_text"] = total_text
        profile["total_value"] = total_value
    if line_totals:
        profile["line_sum"] = round(sum(line_totals), 2)

    subtotal = profile["subtotal_value"]
    tax = profile["tax_value"]
    total = profile["total_value"]
    line_sum = profile["line_sum"]
    if subtotal is not None and tax is not None and total is not None:
        expected_total = subtotal + tax
        tolerance = max(1.0, abs(total) * 0.03)
        if abs(expected_total - total) <= tolerance:
            profile["has_consistent_total"] = True
            profile["subtotal_tax_consistent"] = True
        else:
            profile["has_conflict"] = True
            profile["subtotal_tax_conflict"] = True
    if line_sum is not None:
        compare_target = subtotal if subtotal is not None else total
        if compare_target is not None:
            tolerance = max(1.0, abs(compare_target) * 0.03)
            if abs(line_sum - compare_target) <= tolerance:
                profile["has_consistent_total"] = True
                profile["line_sum_consistent"] = True
            else:
                profile["has_conflict"] = True
                profile["line_sum_conflict"] = True
    return profile


def _extract_numbers_in_evidence_window(
    text: str,
    keywords: tuple[str, ...],
    window: int = 120,
) -> list[dict[str, Any]]:
    source = _normalize_mojibake_text(str(text or ""))
    if not source.strip():
        return []

    lowered = _normalized_lower(source)
    candidates: list[dict[str, Any]] = []
    seen: set[tuple[int, int, str]] = set()
    normalized_keywords = [
        _normalize_token(str(keyword)) for keyword in keywords if str(keyword).strip()
    ]

    for keyword in normalized_keywords:
        scan_offset = 0
        keyword_len = len(keyword)
        while True:
            index = lowered.find(keyword, scan_offset)
            if index < 0:
                break
            left = max(0, index - window)
            right = min(len(source), index + keyword_len + window)
            segment = source[left:right]
            for match in _FACT_AMOUNT_RE.finditer(segment):
                amount_value = " ".join(match.group(0).replace(" ", " ").split())
                global_start = left + match.start()
                global_end = left + match.end()
                dedupe_key = (global_start, global_end, amount_value)
                if dedupe_key in seen:
                    continue
                context = lowered[
                    max(0, global_start - 36) : min(len(lowered), global_end + 36)
                ]
                if _is_noise_amount_candidate(
                    source=source,
                    start=global_start,
                    end=global_end,
                    amount_value=amount_value,
                    context=context,
                ):
                    continue
                seen.add(dedupe_key)
                candidates.append(
                    {
                        "amount": amount_value,
                        "start": global_start,
                        "end": global_end,
                        "context": context,
                        "window_hit": True,
                    }
                )
            scan_offset = index + keyword_len

    if candidates:
        candidates.sort(key=lambda item: (int(item["start"]), int(item["end"])))
        return candidates

    for match in _FACT_AMOUNT_RE.finditer(source):
        amount_value = " ".join(match.group(0).replace(" ", " ").split())
        global_start = match.start()
        global_end = match.end()
        context = lowered[
            max(0, global_start - 36) : min(len(lowered), global_end + 36)
        ]
        if _is_noise_amount_candidate(
            source=source,
            start=global_start,
            end=global_end,
            amount_value=amount_value,
            context=context,
        ):
            continue
        candidates.append(
            {
                "amount": amount_value,
                "start": global_start,
                "end": global_end,
                "context": context,
                "window_hit": False,
            }
        )
    return candidates


def _extract_pattern_candidates_in_window(
    text: str,
    *,
    anchors: tuple[str, ...],
    pattern: re.Pattern[str],
    window: int = 120,
    group: int = 0,
    allow_fallback: bool = True,
) -> list[dict[str, Any]]:
    source = _normalize_mojibake_text(str(text or ""))
    if not source.strip():
        return []

    lowered = _normalized_lower(source)
    normalized_anchors = [
        _normalize_token(str(anchor)) for anchor in anchors if str(anchor).strip()
    ]
    candidates: list[dict[str, Any]] = []
    seen: set[tuple[int, int, str]] = set()

    for anchor in normalized_anchors:
        scan_offset = 0
        anchor_len = len(anchor)
        while True:
            index = lowered.find(anchor, scan_offset)
            if index < 0:
                break
            left = max(0, index - window)
            right = min(len(source), index + anchor_len + window)
            segment = source[left:right]
            for match in pattern.finditer(segment):
                value = str(match.group(group) or "").strip()
                if not value:
                    continue
                global_start = left + match.start(group)
                global_end = left + match.end(group)
                dedupe_key = (global_start, global_end, value)
                if dedupe_key in seen:
                    continue
                seen.add(dedupe_key)
                context = lowered[
                    max(0, global_start - 36) : min(len(lowered), global_end + 36)
                ]
                candidates.append(
                    {
                        "value": value,
                        "start": global_start,
                        "end": global_end,
                        "context": context,
                        "window_hit": True,
                    }
                )
            scan_offset = index + anchor_len

    if candidates:
        candidates.sort(key=lambda item: (int(item["start"]), int(item["end"])))
        return candidates

    if not allow_fallback:
        return []

    for match in pattern.finditer(source):
        value = str(match.group(group) or "").strip()
        if not value:
            continue
        global_start = match.start(group)
        global_end = match.end(group)
        context = lowered[max(0, global_start - 36) : min(len(lowered), global_end + 36)]
        candidates.append(
            {
                "value": value,
                "start": global_start,
                "end": global_end,
                "context": context,
                "window_hit": False,
            }
        )
    return candidates


def _is_noise_amount_candidate(
    *,
    source: str,
    start: int,
    end: int,
    amount_value: str,
    context: str,
) -> bool:
    digits = re.sub(r"[^0-9]", "", str(amount_value or ""))
    if not digits:
        return True
    if any(
        start >= match.start() and end <= match.end()
        for match in _FACT_DATE_RE.finditer(source)
    ):
        return True
    if any(
        start >= match.start() and end <= match.end()
        for match in _FACT_ENGLISH_MONTH_DATE_RE.finditer(source)
    ):
        return True
    has_currency = bool(_FACT_CURRENCY_RE.search(str(amount_value or "")))
    prefix = source[max(0, start - 12) : start]
    if re.search(r"[A-Za-zА-Яа-я]{2,}[-_/]?$", prefix) and not has_currency:
        return True
    try:
        numeric_value = int(digits)
    except ValueError:
        return False
    if 2000 <= numeric_value <= 2100 and not has_currency:
        normalized_context = _normalized_lower(context)
        if not _contains_any(normalized_context, _AMOUNT_POSITIVE_CONTEXT_MARKERS):
            return True
    return False


def _compute_decision_confidence(
    *,
    message_facts: dict[str, Any],
    subject: str,
    body_text: str,
    attachments: list[dict[str, Any]],
) -> float:
    amount = str(message_facts.get("amount") or "").strip()
    due_date = str(message_facts.get("due_date") or "").strip()
    doc_number = str(message_facts.get("doc_number") or "").strip()
    amount_window_hit = bool(message_facts.get("amount_window_hit", not amount))
    due_date_window_hit = bool(message_facts.get("due_date_window_hit", not due_date))
    doc_number_window_hit = bool(message_facts.get("doc_number_window_hit", not doc_number))
    attachment_facts = [
        str(item).strip()
        for item in (message_facts.get("attachment_facts") or [])
        if str(item).strip()
    ]
    evidence_facts = sum(bool(value) for value in (amount, due_date, doc_number)) + min(
        len(attachment_facts), 2
    )

    doc_kind = str(message_facts.get("doc_kind") or "").strip().lower()
    lowered_body = " ".join(part for part in (subject, body_text) if part).lower()
    attachment_text = " ".join(
        str(item.get("text") or "") for item in attachments
    ).lower()
    filename_text = " ".join(
        str(item.get("filename") or "") for item in attachments
    ).lower()
    markers = _FACT_DECISION_SIGNAL_MARKERS.get(doc_kind, ())
    body_signal = bool(markers) and any(marker in lowered_body for marker in markers)
    attachment_signal = bool(markers) and any(
        marker in attachment_text for marker in markers
    )
    filename_signal = bool(markers) and any(
        marker in filename_text for marker in markers
    )
    signal_count = sum(
        bool(message_facts.get(key))
        for key in ("invoice_signal", "contract_signal", "incident_signal")
    )

    confidence = 0.1
    confidence += min(evidence_facts, 3) * 0.2
    confidence += min(signal_count, 2) * 0.1
    if body_signal:
        confidence += 0.25
    if attachment_signal:
        confidence += 0.15
    if message_facts.get("incident_signal"):
        confidence += 0.35
    if bool(message_facts.get("amount_context_missing")):
        confidence -= 0.2
    if amount and not amount_window_hit:
        confidence -= 0.12
    if due_date and not due_date_window_hit:
        confidence -= 0.08
    if doc_number and not doc_number_window_hit:
        confidence -= 0.08
    consistency_penalty = float(message_facts.get("consistency_penalty") or 0.0)
    if consistency_penalty > 0:
        confidence -= min(max(consistency_penalty, 0.0), 0.6)
    consistency_boost = float(message_facts.get("consistency_boost") or 0.0)
    if consistency_boost > 0:
        confidence += min(max(consistency_boost, 0.0), 0.2)
    template_boost = float(message_facts.get("template_confidence_boost") or 0.0)
    if template_boost > 0:
        confidence += min(max(template_boost, 0.0), 0.2)
    consistency_issues = {
        str(item) for item in (message_facts.get("consistency_issues") or []) if item
    }
    if doc_kind == "invoice" and any(
        issue in consistency_issues for issue in _STRONG_CONSISTENCY_ISSUES
    ):
        confidence = min(confidence, 0.42)
    if (
        doc_kind == "invoice"
        and filename_signal
        and not body_signal
        and not attachment_signal
        and evidence_facts == 0
    ):
        confidence = min(confidence, 0.3)

    return max(0.0, min(confidence, 1.0))


def _validate_message_facts(
    facts: dict[str, Any],
    *,
    evidence_text: str = "",
) -> dict[str, Any]:
    validated = dict(facts)
    amount_raw = str(validated.get("amount") or "").strip()
    amount_digits = re.sub(r"[^0-9]", "", amount_raw)
    amount_context_missing = False
    if amount_digits:
        try:
            amount_value = int(amount_digits)
        except ValueError:
            amount_value = 0
        plain_amount = re.fullmatch(r"\d+", amount_raw.replace(" ", "")) is not None
        looks_like_table_row = plain_amount and len(amount_digits) <= 3
        if (
            amount_value <= 10
            or amount_value >= _FACT_MAX_AMOUNT
            or looks_like_table_row
        ):
            validated["amount"] = ""
        else:
            lowered_evidence = (evidence_text or "").lower()
            amount_context_missing = not bool(
                _FACT_CURRENCY_RE.search(lowered_evidence)
            )
    else:
        validated["amount"] = ""
    validated["amount_context_missing"] = amount_context_missing

    due_date = str(validated.get("due_date") or "").strip()
    if due_date:
        match = _FACT_DATE_RE.search(due_date)
        if match:
            day, month, year_raw = (match.group(0).split(".") + [""])[:3]
            try:
                year = int(year_raw) if year_raw else datetime.now().year
                if year_raw and len(year_raw) == 2:
                    year += 2000
                due_dt = datetime(year=year, month=int(month), day=int(day))
                min_dt = datetime(year=2000, month=1, day=1)
                max_dt = datetime.now() + timedelta(days=730)
                if due_dt < min_dt or due_dt > max_dt:
                    validated["due_date"] = ""
            except ValueError:
                validated["due_date"] = ""
        else:
            validated["due_date"] = ""

    doc_number = str(validated.get("doc_number") or "").strip()
    if doc_number:
        normalized_doc = re.sub(r"[^0-9a-zа-я]", "", doc_number.lower())
        if len(normalized_doc) < 3 or len(normalized_doc) > 24:
            validated["doc_number"] = ""
        else:
            amount_for_compare = re.sub(
                r"[^0-9]", "", str(validated.get("amount") or "")
            )
            if amount_for_compare and normalized_doc == amount_for_compare:
                validated["doc_number"] = ""
            else:
                lowered_evidence = _normalized_lower(str(evidence_text or ""))
                doc_value = _normalized_lower(doc_number)
                doc_index = lowered_evidence.find(doc_value) if doc_value else -1
                if doc_index >= 0:
                    context = lowered_evidence[
                        max(0, doc_index - 40) : min(
                            len(lowered_evidence), doc_index + len(doc_value) + 40
                        )
                    ]
                    has_doc_anchor = _contains_any(context, _DOC_NUMBER_EVIDENCE_KEYWORDS)
                    if (
                        not has_doc_anchor
                        and re.fullmatch(r"\d{1,4}", normalized_doc) is not None
                    ):
                        validated["doc_number"] = ""
                        validated["doc_number_window_hit"] = False

    return validated


def _score_amount_candidate(
    amount_value: str,
    *,
    context_text: str,
    is_attachment_context: bool,
    doc_kind: str,
) -> int:
    score = 0
    normalized_context = _normalized_lower(context_text)
    if _contains_any(normalized_context, ("итого", "total")):
        score += 5
    if doc_kind == "invoice" and _contains_any(
        normalized_context, _AMOUNT_POSITIVE_CONTEXT_MARKERS
    ):
        score += 7
    if doc_kind == "invoice" and _contains_any(
        normalized_context, _AMOUNT_NEGATIVE_CONTEXT_MARKERS
    ):
        score -= 8
    if doc_kind == "payroll" and _contains_any(
        normalized_context, _PAYROLL_AMOUNT_POSITIVE_MARKERS
    ):
        score += 6
    if doc_kind == "payroll" and _contains_any(
        normalized_context, _AMOUNT_POSITIVE_CONTEXT_MARKERS
    ):
        score -= 6
    if _FACT_CURRENCY_RE.search(normalized_context):
        score += 3
    if _FACT_DATE_RE.search(normalized_context):
        score += 2
    if is_attachment_context:
        score += 1
    if _contains_any(normalized_context, _AMOUNT_NEGATIVE_CONTEXT_MARKERS):
        score -= 2
    if _contains_any(normalized_context, ("строка", "row", "line")):
        score -= 3
    return score


def _extract_table_total_amount(text: str) -> str:
    source = _normalize_mojibake_text(str(text or ""))
    if not source.strip():
        return ""

    for line in source.splitlines():
        normalized_line = _normalized_lower(" ".join(line.split()))
        if not normalized_line:
            continue
        if not _contains_any(normalized_line, _TABLE_TOTAL_ANCHORS):
            continue
        if _contains_any(normalized_line, _PAYROLL_AMOUNT_NEGATIVE_MARKERS):
            continue

        best_amount = ""
        best_value = 0
        for match in _FACT_AMOUNT_RE.finditer(line):
            candidate = " ".join(match.group(0).replace(" ", " ").split())
            digits = re.sub(r"[^0-9]", "", candidate)
            if not digits:
                continue
            try:
                value = int(digits)
            except ValueError:
                continue
            if value <= 10 or value >= _FACT_MAX_AMOUNT:
                continue
            if value > best_value:
                best_value = value
                best_amount = candidate

        if best_amount:
            return best_amount
    return ""


def _normalize_amount_candidate(amount_value: str) -> str:
    candidate = " ".join(str(amount_value or "").replace(" ", " ").split())
    candidate = re.sub(
        r"\s*(?:usd|\$|eur|€)\s*$", "", candidate, flags=re.IGNORECASE
    ).strip()
    return candidate


def _score_message_facts(
    facts: dict[str, Any],
    *,
    evidence_text: str = "",
    attachment_text: str = "",
) -> dict[str, Any]:
    scored = dict(facts)
    source = _normalize_mojibake_text(str(evidence_text or ""))
    if not source.strip():
        return scored

    attachment_profile = _extract_attachment_table_profile(attachment_text)
    attachment_source = _normalize_mojibake_text(
        str(attachment_profile.get("cleaned_text") or "")
    )
    best_amount = ""
    best_score: int | None = None
    best_currency_hit = False
    best_window_hit = False
    lower_source = _normalized_lower(source)
    doc_kind = _normalized_lower(str(scored.get("doc_kind") or "")).strip()
    attachment_lower = _normalized_lower(attachment_source)
    table_total_amount = _normalize_amount_candidate(
        str(attachment_profile.get("total_text") or "")
    )
    attachment_has_currency = bool(_FACT_CURRENCY_RE.search(attachment_lower))
    attachment_negative_context = bool(attachment_profile.get("negative_context"))
    attachment_has_consistent_total = bool(
        attachment_profile.get("has_consistent_total")
    )
    attachment_has_conflict = bool(attachment_profile.get("has_conflict"))
    candidates = _extract_numbers_in_evidence_window(
        source,
        _AMOUNT_EVIDENCE_KEYWORDS,
        window=120,
    )

    for candidate_item in candidates:
        candidate_raw = str(candidate_item.get("amount") or "").strip()
        candidate = _normalize_amount_candidate(candidate_raw)
        if not candidate:
            continue
        candidate_digits = re.sub(r"[^0-9]", "", candidate)
        if not candidate_digits:
            continue
        try:
            candidate_int = int(candidate_digits)
        except ValueError:
            continue
        plain_amount = re.fullmatch(r"\d+", candidate.replace(" ", "")) is not None
        looks_like_table_row = plain_amount and len(candidate_digits) <= 3
        if (
            candidate_int <= 10
            or candidate_int >= _FACT_MAX_AMOUNT
            or looks_like_table_row
        ):
            continue

        candidate_start = int(candidate_item.get("start") or 0)
        candidate_end = int(candidate_item.get("end") or candidate_start)
        context = _normalized_lower(
            str(
                candidate_item.get("context")
                or lower_source[
                    max(0, candidate_start - 36) : min(
                        len(lower_source), candidate_end + 36
                    )
                ]
            )
        )
        has_invoice_context = _contains_any(context, _AMOUNT_POSITIVE_CONTEXT_MARKERS)
        has_payroll_context = _contains_any(context, _AMOUNT_NEGATIVE_CONTEXT_MARKERS)
        has_currency_context = bool(_FACT_CURRENCY_RE.search(context))

        has_table_total_context = _contains_any(context, _TABLE_TOTAL_ANCHORS)
        in_attachment = bool(attachment_source) and candidate_raw in attachment_source

        window_hit = bool(candidate_item.get("window_hit"))
        if not window_hit and not (has_invoice_context or has_currency_context):
            continue
        if doc_kind == "payroll" and (
            not has_payroll_context or not has_currency_context
        ):
            continue
        if (
            in_attachment
            and doc_kind == "invoice"
            and not has_currency_context
            and not attachment_has_currency
        ):
            continue

        candidate_score = _score_amount_candidate(
            candidate,
            context_text=context,
            is_attachment_context=in_attachment,
            doc_kind=doc_kind,
        )
        prefix_context = _normalized_lower(
            lower_source[max(0, candidate_start - 20) : candidate_start]
        )
        if _contains_any(prefix_context, _AMOUNT_POSITIVE_CONTEXT_MARKERS):
            candidate_score += 6
        if table_total_amount and in_attachment:
            if _normalize_amount_candidate(candidate) == table_total_amount:
                candidate_score += 12
                if attachment_has_consistent_total:
                    candidate_score += 4
            else:
                candidate_score -= 6
                if attachment_has_conflict:
                    candidate_score -= 4
        if (
            in_attachment
            and doc_kind == "invoice"
            and not has_table_total_context
            and candidate != table_total_amount
        ):
            candidate_score -= 2
        if in_attachment and attachment_negative_context and candidate != table_total_amount:
            candidate_score -= 6

        candidate_currency_hit = (
            bool(_FACT_CURRENCY_RE.search(candidate_raw)) or has_currency_context
        )
        if candidate_currency_hit:
            candidate_score += 4
        elif doc_kind == "invoice" and bool(_FACT_CURRENCY_RE.search(lower_source)):
            candidate_score -= 4

        if best_score is None or candidate_score > best_score:
            best_amount = candidate
            best_score = candidate_score
            best_currency_hit = candidate_currency_hit
            best_window_hit = bool(window_hit)
        elif candidate_score == best_score:
            if candidate_currency_hit and not best_currency_hit:
                best_amount = candidate
                best_currency_hit = True
                best_window_hit = bool(window_hit)
            elif candidate_currency_hit == best_currency_hit and len(candidate) > len(
                best_amount
            ):
                best_amount = candidate
                best_window_hit = bool(window_hit)

    if best_score is None:
        return scored

    scored["amount"] = best_amount
    scored["amount_context_missing"] = not bool(_FACT_CURRENCY_RE.search(lower_source))
    scored["amount_window_hit"] = best_window_hit
    scored["attachment_table_total"] = table_total_amount
    scored["attachment_table_negative_context"] = attachment_negative_context
    scored["attachment_table_has_consistent_total"] = attachment_has_consistent_total
    scored["attachment_table_has_conflict"] = attachment_has_conflict
    return scored


def _to_float_amount(value: str) -> float | None:
    raw = str(value or "").replace("\u00a0", " ").strip()
    if not raw:
        return None
    match = re.search(r"\d[\d\s,\.]*", raw)
    if not match:
        return None
    token = match.group(0).replace(" ", "").strip(".,")
    if not token:
        return None
    if "," in token and "." in token:
        last_comma = token.rfind(",")
        last_dot = token.rfind(".")
        if last_comma > last_dot and len(token) - last_comma - 1 <= 2:
            token = token.replace(".", "").replace(",", ".")
        elif len(token) - last_dot - 1 <= 2:
            token = token.replace(",", "")
        else:
            token = token.replace(",", "").replace(".", "")
    elif "," in token:
        parts = token.split(",")
        if len(parts) > 1 and all(len(part) == 3 for part in parts[1:]):
            token = "".join(parts)
        elif len(parts) == 2 and len(parts[1]) <= 2:
            token = f"{parts[0]}.{parts[1]}"
        else:
            token = "".join(parts)
    elif "." in token:
        parts = token.split(".")
        if len(parts) > 1 and all(len(part) == 3 for part in parts[1:]):
            token = "".join(parts)
        elif len(parts) == 2 and len(parts[1]) <= 2:
            token = f"{parts[0]}.{parts[1]}"
        else:
            token = "".join(parts)
    try:
        return float(token)
    except ValueError:
        return None


def _extract_amount_for_keywords(text: str, keywords: tuple[str, ...]) -> float | None:
    source = _normalize_mojibake_text(str(text or ""))
    lowered = _normalized_lower(source)
    normalized_keywords = [
        _normalize_token(k) for k in keywords if str(k or "").strip()
    ]
    keyword_amount_re = re.compile(r"\d+(?:[  ]\d{3})*(?:[\.,]\d+)?", re.IGNORECASE)

    saw_keyword_anchor = False

    for keyword in normalized_keywords:
        if not keyword:
            continue
        keyword_pattern = re.compile(
            rf"(?<![a-zа-я0-9]){re.escape(keyword)}(?![a-zа-я0-9])", re.IGNORECASE
        )
        for keyword_match in keyword_pattern.finditer(lowered):
            saw_keyword_anchor = True
            index = keyword_match.start()
            segment = source[index : min(len(source), index + 48)]
            for amount_match in keyword_amount_re.finditer(segment):
                parsed = _to_float_amount(amount_match.group(0))
                if parsed is not None:
                    return parsed

    if not saw_keyword_anchor:
        return None

    for item in _extract_numbers_in_evidence_window(source, keywords, window=120):
        parsed = _to_float_amount(item.get("amount"))
        if parsed is not None:
            return parsed
    return None


def _parse_ddmmyyyy(value: str) -> datetime | None:
    token = str(value or "").strip()
    if not token:
        return None
    match = _FACT_DATE_RE.search(token)
    if not match:
        return None
    parts = match.group(0).split(".")
    if len(parts) < 2:
        return None
    day = int(parts[0])
    month = int(parts[1])
    year = datetime.now().year
    if len(parts) > 2 and parts[2]:
        year = int(parts[2])
        if len(parts[2]) == 2:
            year += 2000
    try:
        return datetime(year=year, month=month, day=day)
    except ValueError:
        return None


def _normalize_fact_due_date(value: str) -> str:
    token = str(value or "").strip()
    if not token:
        return ""
    numeric_match = _FACT_DATE_RE.search(token)
    if numeric_match:
        return numeric_match.group(0)
    english_match = _FACT_ENGLISH_MONTH_DATE_RE.search(token)
    if not english_match:
        return ""
    cleaned = english_match.group(0).replace(",", "")
    parts = cleaned.split()
    if len(parts) != 3:
        return ""
    month = _ENGLISH_MONTH_TO_NUMBER.get(parts[0].lower())
    if month is None:
        return ""
    try:
        day = int(parts[1])
        year = int(parts[2])
        return f"{day:02d}.{month:02d}.{year:04d}"
    except ValueError:
        return ""


def _consistency_check_message_facts(
    facts: dict[str, Any],
    *,
    evidence_text: str = "",
    attachment_text: str = "",
) -> dict[str, Any]:
    checked = dict(facts)
    source_text = str(evidence_text or "")
    attachment_profile = _extract_attachment_table_profile(attachment_text)

    issues = [
        str(item)
        for item in (checked.get("consistency_issues") or [])
        if str(item).strip()
    ]
    penalty = float(checked.get("consistency_penalty") or 0.0)
    boost = float(checked.get("consistency_boost") or 0.0)

    if bool(checked.get("payroll_signal")) and (
        bool(checked.get("invoice_signal"))
        or str(checked.get("doc_kind") or "").strip().lower() == "invoice"
    ):
        checked["invoice_signal"] = False
        checked["doc_kind"] = "payroll"
        issues.append("payroll_overrides_invoice")
        penalty += 0.25
    if bool(attachment_profile.get("negative_context")) and str(
        checked.get("doc_kind") or ""
    ).strip().lower() == "invoice":
        issues.append("attachment_non_invoice_table")
        penalty += 0.2

    subtotal = _extract_amount_for_keywords(
        source_text,
        (
            "subtotal",
            "sub total",
            "\u043f\u043e\u0434\u044b\u0442\u043e\u0433",
            "\u0431\u0435\u0437 \u043d\u0434\u0441",
        ),
    )
    tax = _extract_amount_for_keywords(
        source_text,
        (
            "tax",
            "vat",
            "\u043d\u0434\u0441",
            "\u043d\u0430\u043b\u043e\u0433",
        ),
    )
    total = _extract_amount_for_keywords(
        source_text,
        (
            "total",
            "amount due",
            "total payable",
            "\u0438\u0442\u043e\u0433\u043e",
            "\u043a \u043e\u043f\u043b\u0430\u0442\u0435",
        ),
    )
    if subtotal is not None and tax is not None and total is not None:
        expected_total = subtotal + tax
        tolerance = max(1.0, abs(total) * 0.03)
        if abs(expected_total - total) > tolerance:
            issues.append("subtotal_tax_total_mismatch")
            penalty += 0.2
        else:
            boost += 0.1

    line_match = re.search(
        r"(\d+(?:[\.,]\d+)?)\s*(?:x|\*|×)\s*(\d+(?:[\.,]\d+)?)\s*(?:=|≈|~)\s*(\d+(?:[\.,]\d+)?)",
        source_text,
        flags=re.IGNORECASE,
    )
    if line_match:
        qty = _to_float_amount(line_match.group(1))
        price = _to_float_amount(line_match.group(2))
        line_total = _to_float_amount(line_match.group(3))
        if qty is not None and price is not None and line_total is not None:
            expected_line_total = qty * price
            tolerance = max(1.0, abs(line_total) * 0.03)
            if abs(expected_line_total - line_total) > tolerance:
                issues.append("line_total_mismatch")
                penalty += 0.15
    if bool(attachment_profile.get("subtotal_tax_conflict")):
        issues.append("subtotal_tax_total_mismatch")
        penalty += 0.2
    elif bool(attachment_profile.get("subtotal_tax_consistent")):
        boost += 0.1
    if bool(attachment_profile.get("line_sum_conflict")):
        issues.append("line_total_mismatch")
        penalty += 0.15
    elif bool(attachment_profile.get("line_sum_consistent")):
        boost += 0.05

    if str(checked.get("amount") or "").strip() and bool(
        checked.get("amount_context_missing")
    ):
        issues.append("amount_without_currency")
        penalty += 0.15
    if str(checked.get("amount") or "").strip() and not bool(
        checked.get("amount_window_hit", True)
    ):
        issues.append("amount_weak_window")
        penalty += 0.1
    if str(checked.get("doc_number") or "").strip() and not bool(
        checked.get("doc_number_window_hit", True)
    ):
        issues.append("doc_number_weak_context")
        penalty += 0.08

    due_date_raw = str(checked.get("due_date") or "").strip()
    lower_source = _normalized_lower(source_text)
    if due_date_raw:
        due_idx = lower_source.find(_normalized_lower(due_date_raw))
        due_context = ""
        if due_idx >= 0:
            due_context = lower_source[
                max(0, due_idx - 40) : min(
                    len(lower_source), due_idx + len(due_date_raw) + 40
                )
            ]
        has_due_anchor = _contains_any(due_context, _DUE_DATE_EVIDENCE_KEYWORDS)
        has_invoice_header_anchor = _contains_any(
            due_context,
            (
                "invoice date",
                "\u0434\u0430\u0442\u0430 \u0441\u0447\u0435\u0442\u0430",
                "\u0434\u0430\u0442\u0430 \u0441\u0447\u0451\u0442\u0430",
                "\u0434\u0430\u0442\u0430 \u0434\u043e\u043a\u0443\u043c\u0435\u043d\u0442\u0430",
            ),
        )
        if has_invoice_header_anchor and not has_due_anchor:
            checked["due_date"] = ""
            issues.append("due_date_header_not_payment")
            penalty += 0.2
        elif not has_due_anchor and not bool(checked.get("due_date_window_hit", True)):
            issues.append("due_date_weak_context")
            penalty += 0.1

    due_date = _parse_ddmmyyyy(str(checked.get("due_date") or ""))
    invoice_date_match = re.search(
        r"(?:invoice\s*date|\u0434\u0430\u0442\u0430\s*\u0441\u0447[\u0435\u0451]\u0442\u0430|\u0434\u0430\u0442\u0430\s*\u0434\u043e\u043a\u0443\u043c\u0435\u043d\u0442\u0430)\s*[:\-]?\s*(\d{2}\.\d{2}(?:\.\d{2,4})?)",
        source_text,
        flags=re.IGNORECASE,
    )
    invoice_date = (
        _parse_ddmmyyyy(invoice_date_match.group(1)) if invoice_date_match else None
    )
    if due_date is not None and invoice_date is None:
        date_candidates = [
            _parse_ddmmyyyy(token) for token in _FACT_DATE_RE.findall(source_text)
        ]
        date_candidates = [item for item in date_candidates if item is not None]
        for candidate in date_candidates:
            if candidate != due_date:
                invoice_date = candidate
                break
    if due_date is not None and invoice_date is not None and due_date <= invoice_date:
        checked["due_date"] = ""
        issues.append("due_date_not_after_invoice_date")
        penalty += 0.2

    checked["consistency_issues"] = list(dict.fromkeys(issues))
    checked["consistency_penalty"] = round(max(0.0, penalty), 3)
    checked["consistency_boost"] = round(max(0.0, boost), 3)
    return checked


def _main_body_for_facts(text: str) -> str:
    source_text = str(text or "")
    segmented = segment_email_body(source_text)
    main_body = str(segmented.get("main_body") or "").strip()
    cleaned = clean_email_body(source_text).strip() or source_text
    result = main_body or cleaned
    quoted_removed = bool(str(segmented.get("quoted_thread") or "").strip())
    signature_removed = bool(str(segmented.get("signature_block") or "").strip())
    disclaimer_removed = bool(str(segmented.get("disclaimer_block") or "").strip())
    forwarded_removed = bool(str(segmented.get("forwarded_thread") or "").strip())
    if quoted_removed or signature_removed or disclaimer_removed or forwarded_removed:
        logger.info(
            "email_body_segmentation",
            segmentation_applied=True,
            main_body_length=len(result),
            quoted_removed=quoted_removed,
            signature_removed=signature_removed,
            disclaimer_removed=disclaimer_removed,
            forwarded_removed=forwarded_removed,
        )
    return result


def _collect_message_facts(
    *,
    subject: str,
    body_text: str,
    attachments: list[dict[str, Any]],
    mail_type: str,
) -> dict[str, Any]:
    normalized_subject = _normalize_mojibake_text(subject)
    cleaned_body_text = _normalize_mojibake_text(_main_body_for_facts(body_text))
    pdf_attachment_texts: list[str] = []
    table_attachment_texts: list[str] = []
    other_attachment_texts: list[str] = []
    attachment_facts: list[str] = []

    for attachment in attachments[:6]:
        text_value = _clean_attachment_page_artifacts(
            str(attachment.get("text") or "")
        ).strip()
        if not text_value:
            continue

        filename = _normalize_mojibake_text(str(attachment.get("filename") or ""))
        content_type = attachment.get("content_type") or attachment.get("type")
        doc_type = _detect_attachment_doc_type(
            filename=filename,
            content_type=content_type,
        )
        context_source = " ".join(
            part
            for part in (
                normalized_subject,
                cleaned_body_text,
                filename,
                text_value[:240],
            )
            if part
        )
        if doc_type == "TABLE" and not _has_keyword_context(
            context_source, _ATTACHMENT_CONTEXT_KEYWORDS
        ):
            continue

        compact_text = text_value[:300]
        lowered_filename = filename.lower()
        if lowered_filename.endswith(".pdf"):
            pdf_attachment_texts.append(compact_text)
        elif doc_type == "TABLE":
            table_attachment_texts.append(compact_text)
        else:
            other_attachment_texts.append(compact_text)

        fact = pick_attachment_fact(text_value, filename, doc_type)
        if fact:
            attachment_facts.append(_normalize_mojibake_text(fact))

    evidence_text = _normalize_mojibake_text(
        " ".join(
            part
            for part in (
                normalized_subject,
                cleaned_body_text,
                " ".join(pdf_attachment_texts),
                " ".join(other_attachment_texts),
                " ".join(table_attachment_texts),
                " ".join(attachment_facts),
            )
            if part
        )
    )
    lowered = _normalized_lower(evidence_text)
    normalized_mail_type = _normalized_lower(mail_type).replace("_", "")
    explicit_invoice = normalized_mail_type.startswith("invoice")
    explicit_payroll = normalized_mail_type.startswith("payroll")
    contract_context_signal = (
        normalized_mail_type.startswith("contract")
        or "agreement" in normalized_mail_type
        or _contains_any(lowered, _FACT_CONTRACT_MARKERS)
    )
    no_payment_needed = _contains_any(lowered, _FACT_NO_PAYMENT_MARKERS)
    invoice_reference_only = _contains_any(
        lowered, _FACT_NON_PAYMENT_INVOICE_REFERENCE_MARKERS
    )

    amount = ""
    amount_window_hit = False
    amount_candidates = _extract_numbers_in_evidence_window(
        evidence_text,
        _AMOUNT_EVIDENCE_KEYWORDS,
        window=120,
    )
    attachment_source = " ".join(
        (
            " ".join(pdf_attachment_texts),
            " ".join(table_attachment_texts),
            " ".join(other_attachment_texts),
        )
    ).strip()
    attachment_source_norm = _normalized_lower(attachment_source)
    for candidate_item in amount_candidates:
        candidate_value_raw = str(candidate_item.get("amount") or "").strip()
        candidate_value = _normalize_amount_candidate(candidate_value_raw)
        if not candidate_value:
            continue
        context = _normalized_lower(str(candidate_item.get("context") or ""))
        has_positive = _contains_any(context, _AMOUNT_POSITIVE_CONTEXT_MARKERS)
        has_currency = bool(_FACT_CURRENCY_RE.search(context)) or bool(
            _FACT_CURRENCY_RE.search(candidate_value_raw)
        )
        in_attachment = (
            bool(attachment_source_norm) and candidate_value_raw in attachment_source
        )
        if explicit_invoice and in_attachment and not has_currency:
            continue
        if has_positive or has_currency:
            amount = candidate_value
            amount_window_hit = bool(candidate_item.get("window_hit"))
            break
    if not amount and amount_candidates and not explicit_invoice:
        amount = _normalize_amount_candidate(
            str(amount_candidates[0].get("amount") or "").strip()
        )
        amount_window_hit = bool(amount_candidates[0].get("window_hit"))

    due_date = ""
    due_date_window_hit = False
    due_match = _FACT_DUE_RE.search(evidence_text)
    if due_match:
        due_date = _normalize_fact_due_date(due_match.group(1))
        due_date_window_hit = bool(due_date)
    if not due_date:
        english_due_match = re.search(
            r"(?:please\s+pay\s+by|pay\s+by|payment\s*due|due\s*date)\s*[:\-]?\s*"
            r"((?:jan(?:uary)?|feb(?:ruary)?|mar(?:ch)?|apr(?:il)?|may|jun(?:e)?|"
            r"jul(?:y)?|aug(?:ust)?|sep(?:tember)?|oct(?:ober)?|nov(?:ember)?|"
            r"dec(?:ember)?)\s+\d{1,2},\s+\d{4})",
            evidence_text,
            flags=re.IGNORECASE,
        )
        if english_due_match:
            due_date = _normalize_fact_due_date(english_due_match.group(1))
            due_date_window_hit = bool(due_date)
    if not due_date:
        due_candidates = _extract_pattern_candidates_in_window(
            evidence_text,
            anchors=_DUE_DATE_EVIDENCE_KEYWORDS,
            pattern=_FACT_DATE_RE,
            window=120,
            group=0,
            allow_fallback=False,
        )
        if due_candidates:
            due_date = _normalize_fact_due_date(
                str(due_candidates[0].get("value") or "").strip()
            )
            due_date_window_hit = bool(due_date) and bool(
                due_candidates[0].get("window_hit")
            )
    if not due_date and contract_context_signal:
        contract_due_match = _CONTRACT_DEADLINE_RE.search(evidence_text)
        if contract_due_match:
            due_date = _normalize_fact_due_date(contract_due_match.group(1))
            due_date_window_hit = bool(due_date)
    if not due_date and contract_context_signal:
        contract_due_match = _CONTRACT_DEADLINE_EN_RE.search(evidence_text)
        if contract_due_match:
            due_date = _normalize_fact_due_date(contract_due_match.group(1))
            due_date_window_hit = bool(due_date)
    if not due_date and (
        explicit_invoice
        or (
            _contains_any(lowered, _FACT_INVOICE_MARKERS)
            and not (no_payment_needed or invoice_reference_only)
        )
    ):
        generic_date = _FACT_DATE_RE.search(evidence_text)
        due_date = generic_date.group(0) if generic_date else ""
        due_date_window_hit = False

    doc_number = ""
    doc_number_window_hit = False
    doc_number_candidates = _extract_pattern_candidates_in_window(
        evidence_text,
        anchors=_DOC_NUMBER_EVIDENCE_KEYWORDS,
        pattern=_FACT_DOC_NUMBER_RE,
        window=120,
        group=1,
    )
    if doc_number_candidates:
        doc_number = str(doc_number_candidates[0].get("value") or "").strip()
        doc_number_window_hit = bool(doc_number_candidates[0].get("window_hit"))
    payment_intent_signal = (
        not no_payment_needed
        and not invoice_reference_only
        and _contains_any(lowered, _DIRECT_PAYMENT_INTENT_MARKERS)
    )
    if (no_payment_needed or invoice_reference_only) and not explicit_invoice:
        amount = ""
        amount_window_hit = False
        due_date = ""
        due_date_window_hit = False
        doc_number = ""
        doc_number_window_hit = False
    payroll_signal = explicit_payroll or (
        not explicit_invoice and _contains_any(lowered, _FACT_PAYROLL_MARKERS)
    )
    invoice_signal = (
        explicit_invoice or _contains_any(lowered, _FACT_INVOICE_MARKERS)
    ) and not payroll_signal
    if invoice_signal and not explicit_invoice and (
        no_payment_needed or invoice_reference_only
    ):
        invoice_signal = False
    contract_signal = contract_context_signal
    if contract_signal and not normalized_mail_type.startswith("contract") and (
        no_payment_needed or invoice_reference_only
    ) and not _contains_any(
        lowered,
        (
            "подпис",
            "signature",
            "sign",
            "approve",
            "amendment",
            "addendum",
            "допсоглаш",
        ),
    ):
        contract_signal = False
    incident_signal = normalized_mail_type in {
        "incident",
        "securityalert",
    } or _contains_any(lowered, _FACT_INCIDENT_MARKERS)

    doc_kind = ""
    if incident_signal:
        doc_kind = "incident"
    elif payroll_signal:
        doc_kind = "payroll"
    elif contract_signal:
        doc_kind = "contract"
    elif invoice_signal:
        doc_kind = "invoice"

    if payroll_signal:
        due_date = ""
        due_date_window_hit = False

    return {
        "amount": amount,
        "amount_window_hit": amount_window_hit,
        "due_date": due_date,
        "due_date_window_hit": due_date_window_hit,
        "doc_number": doc_number,
        "doc_number_window_hit": doc_number_window_hit,
        "doc_kind": doc_kind,
        "invoice_signal": invoice_signal,
        "payment_intent_signal": payment_intent_signal,
        "payroll_signal": payroll_signal,
        "contract_signal": contract_signal,
        "incident_signal": incident_signal,
        "attachment_facts": attachment_facts,
    }


def _detect_conversation_context(
    *,
    subject: str,
    body_text: str,
    message_facts: dict[str, Any],
) -> str:
    normalized_subject = (subject or "").strip().lower()
    normalized_body = (body_text or "").strip().lower()
    if any(marker in normalized_body for marker in _CONTEXT_CONFIRMATION_MARKERS):
        return "CONFIRMATION"
    if any(marker in normalized_body for marker in _CONTEXT_DISCUSSION_MARKERS):
        return "DISCUSSION"
    if any(
        normalized_subject.startswith(marker)
        for marker in _CONTEXT_FORWARD_SUBJECT_MARKERS
    ):
        return "FORWARD"
    if any(
        normalized_subject.startswith(marker)
        for marker in _CONTEXT_REPLY_SUBJECT_MARKERS
    ):
        return "REPLY"
    if message_facts.get("contract_signal") and any(
        token in normalized_body for token in ("правк", "коммент", "обсуд")
    ):
        return "DISCUSSION"
    return "NEW_MESSAGE"


def _build_document_identity(
    *,
    message_facts: dict[str, Any],
    sender_email: str,
    subject: str,
) -> str:
    sender_local = (sender_email or "").split("@", 1)[0].strip().lower()
    sender_token = re.sub(r"[^0-9a-zа-я]+", "_", sender_local).strip("_") or "unknown"
    normalized_subject = _normalize_subject_for_compare(subject)
    subject_token = (
        re.sub(r"[^0-9a-zа-я]+", "_", normalized_subject).strip("_")[:40]
        or "no_subject"
    )
    doc_number = re.sub(
        r"[^0-9a-zа-я]+",
        "",
        str(message_facts.get("doc_number") or "").lower(),
    )
    amount_token = re.sub(r"[^0-9]", "", str(message_facts.get("amount") or ""))
    doc_kind = str(message_facts.get("doc_kind") or "document").lower() or "document"
    if doc_number:
        return f"{doc_kind}_{doc_number}_{sender_token}"
    fallback_seed = "|".join((subject_token, amount_token, sender_token))
    digest = hashlib.sha1(fallback_seed.encode("utf-8")).hexdigest()[:12]
    return f"{doc_kind}_{digest}"


def _build_sender_relationship_profile(
    *,
    analytics: KnowledgeAnalytics,
    account_email: str,
    sender_email: str,
    account_emails: list[str] | None = None,
) -> dict[str, Any] | None:
    try:
        return analytics.sender_relationship_profile(
            account_email=account_email,
            sender_email=sender_email,
        )
    except Exception as exc:  # pragma: no cover - defensive logging
        logger.error(
            "sender_relationship_profile_failed",
            sender_email=sender_email,
            error=str(exc),
        )
        return None


def _find_duplicate_document_event(
    *,
    account_email: str,
    document_id: str,
    current_email_id: int | None = None,
) -> dict[str, Any] | None:
    if not document_id:
        return None
    try:
        with sqlite3.connect(DB_PATH) as conn:
            cur = conn.execute(
                """
                SELECT id, email_id, payload
                FROM events
                WHERE type = ?
                ORDER BY timestamp DESC
                LIMIT 200
                """,
                ("document_identity_seen",),
            )
            for row in cur.fetchall():
                payload_raw = row[2]
                if not payload_raw:
                    continue
                try:
                    payload = json.loads(payload_raw)
                except json.JSONDecodeError:
                    continue
                if str(payload.get("account_email") or "") != account_email:
                    continue
                if str(payload.get("document_id") or "") != document_id:
                    continue
                if current_email_id is not None and str(row[1] or "") == str(
                    current_email_id
                ):
                    continue
                return {
                    "event_id": row[0],
                    "email_id": row[1],
                }
    except Exception as exc:  # pragma: no cover - defensive logging
        logger.error("document_identity_lookup_failed", error=str(exc))
    return None


def _soften_duplicate_action(action_line: str) -> str:
    normalized = _normalized_lower((action_line or "").strip())
    if not normalized:
        return _normalize_mojibake_text("Зафиксировать")
    if _contains_any(normalized, ("зафикс", "провер", "ознаком", "ответ")):
        return _normalize_mojibake_text(action_line)
    return _normalize_mojibake_text("Зафиксировать")


def _parse_interpretation_amount(raw_amount: Any) -> float | None:
    if raw_amount is None:
        return None
    return _to_float_amount(str(raw_amount))


def _build_message_interpretation(
    *,
    email_id: int,
    sender_email: str,
    message_facts: dict[str, Any],
    decision: MessageDecision,
    document_id: str | None,
    action: str | None = None,
    priority: str | None = None,
    issuer_profile: IssuerProfile | None = None,
) -> MessageInterpretation:
    due_date = (
        str(decision.due_date or message_facts.get("due_date") or "").strip() or None
    )
    doc_kind = (
        str(decision.doc_kind or message_facts.get("doc_kind") or "").strip().lower()
        or None
    )
    resolved_action = str(action or decision.action or "").strip()
    resolved_priority = str(priority or decision.priority or "").strip()
    resolved_issuer_profile = issuer_profile or build_issuer_profile(
        sender_email=sender_email,
        message_facts=message_facts,
    )
    return MessageInterpretation(
        email_id=str(email_id),
        sender_email=str(sender_email or "").strip(),
        doc_kind=doc_kind,
        amount=_parse_interpretation_amount(
            decision.amount or message_facts.get("amount")
        ),
        due_date=due_date,
        action=resolved_action,
        priority=resolved_priority,
        confidence=float(decision.confidence or 0.0),
        context=str(decision.context or "").strip() or "NEW_MESSAGE",
        document_id=(str(document_id).strip() or None) if document_id else None,
        template_id=(str(message_facts.get("template_id") or "").strip() or None),
        issuer_key=(
            str(resolved_issuer_profile.issuer_key).strip()
            if resolved_issuer_profile is not None
            else None
        ),
        issuer_label=(
            str(resolved_issuer_profile.issuer_label).strip()
            if resolved_issuer_profile is not None
            else None
        ),
        issuer_domain=(
            str(resolved_issuer_profile.sender_domain).strip()
            if resolved_issuer_profile is not None and resolved_issuer_profile.sender_domain
            else None
        ),
        issuer_tax_id=(
            str(resolved_issuer_profile.issuer_tax_id).strip()
            if resolved_issuer_profile is not None and resolved_issuer_profile.issuer_tax_id
            else None
        ),
    )


def _normalize_summary_text(summary: str) -> str:
    cleaned = re.sub(r"[\W_]+", " ", (summary or "").lower()).strip()
    return re.sub(r"\s+", " ", cleaned)


def _is_summary_placeholder(summary: str) -> bool:
    normalized = _normalize_summary_text(summary)
    if not normalized:
        return True
    for pattern in _SUMMARY_PLACEHOLDER_PATTERNS:
        if normalized == pattern:
            return True
        if normalized.startswith(pattern) and len(normalized.split()) <= 4:
            return True
    return False


def _is_meaningful_summary(summary: str) -> bool:
    if _is_summary_placeholder(summary):
        return False
    if len((summary or "").strip()) < _MIN_SUMMARY_CHARS:
        return False
    words = _normalize_summary_text(summary).split()
    if len(words) < _MIN_SUMMARY_WORDS:
        return False
    return True


def _normalize_mojibake_text(text: str) -> str:
    return _normalize_mojibake_text_impl(str(text or ""))


def _validate_telegram_markup(text: str) -> None:
    for tag in re.findall(r"</?[^>]+>", text):
        if tag not in _ALLOWED_TG_TAGS:
            raise InvalidTelegramPayload(f"forbidden_tag:{tag}")
    stripped = text
    for tag in _ALLOWED_TG_TAGS:
        stripped = stripped.replace(tag, "")
    if "<" in stripped or ">" in stripped:
        raise InvalidTelegramPayload("unsafe_angle_brackets")
    if re.search(r"&(?!(?:[a-zA-Z]+|#\d+);)", text):
        raise InvalidTelegramPayload("unescaped_ampersand")
    if text.count("```") % 2 != 0 or text.count("`") % 2 != 0:
        raise InvalidTelegramPayload("malformed_markdown")


def validate_tg_payload(text: str, ctx: EmailContext) -> str:
    if len(text.strip()) < _MIN_TELEGRAM_LEN:
        raise InvalidTelegramPayload("too short")
    if not ctx.subject.strip():
        raise InvalidTelegramPayload("missing_subject")
    if not ctx.from_email.strip():
        raise InvalidTelegramPayload("missing_sender")
    summary = ctx.summary if ctx.summary.strip() else ctx.body_text
    has_attachments = ctx.attachments_count > 0
    if not _is_meaningful_summary(summary) and not has_attachments:
        raise InvalidTelegramPayload("summary_invalid")
    action_line = ctx.action_line.strip() or "Действий не требуется"
    if not action_line:
        raise InvalidTelegramPayload("missing_action")
    normalized_text = _normalized_lower(text)
    has_attachment_marker = any(
        marker in normalized_text
        for marker in (
            "влож",
            "attachment",
            "📎",
            "💰",
            "акт сверки",
            "счёт",
            "счет",
        )
    )
    if ctx.attachments_count > 0 and not has_attachment_marker:
        raise InvalidTelegramPayload("attachments missing")
    if _looks_like_subject_only(text, ctx.subject) and (
        ctx.body_text.strip() or ctx.attachments_count > 0
    ):
        raise InvalidTelegramPayload("subject_only")
    _validate_telegram_markup(text)
    return text


def _build_tg_fallback(
    *,
    priority: str = "🔵",
    subject: str,
    from_email: str,
    attachments: list[dict[str, Any]] | None = None,
    attachment_summary: str | None = None,
) -> str:
    rendered = tg_renderer.build_tg_fallback(
        priority=priority,
        subject=subject,
        from_email=from_email,
        attachments=attachments or [],
    )
    if attachment_summary:
        rendered = f"{rendered}\n{escape_tg_html(attachment_summary)}"
    return rendered


def _build_tg_short_template(*, priority: str, subject: str, from_email: str) -> str:
    return tg_renderer.build_tg_short_template(
        priority=priority,
        subject=subject,
        from_email=from_email,
    )


def _build_tg_plain_text(
    *,
    priority: str,
    subject: str,
    from_email: str,
    action_line: str,
    attachments: list[dict[str, Any]],
    locale: str | None = None,
) -> str:
    resolved_locale = locale or _resolve_outbound_ui_locale()
    safe_subject = escape_tg_html(
        subject or _locale_text(resolved_locale, en="(no subject)", ru="(без темы)")
    )
    safe_sender = escape_tg_html(
        from_email or _locale_text(resolved_locale, en="unknown", ru="неизвестно")
    )
    resolved_action = escape_tg_html(
        tg_renderer._localize_outbound_action(
            _resolve_action_line(action_line), locale=resolved_locale
        )
    )
    lines = [
        f"{priority} {_locale_text(resolved_locale, en='from', ru='от')} {safe_sender}:",
        safe_subject,
        resolved_action,
    ]
    if attachments:
        lines.append(
            _locale_text(
                resolved_locale,
                en=f"Attachments: {len(attachments)}",
                ru=f"Вложения: {len(attachments)}",
            )
        )
    return "\n".join(lines)


def _build_insights_section(
    insights: list[Insight], digest: InsightDigest | None
) -> str:
    if not insights and digest is None:
        return ""
    lines = ["", "Insights"]
    if digest is not None:
        status = _sanitize_preview_line(digest.status_label)
        headline = _sanitize_preview_line(digest.headline)
        if status:
            lines.append(status)
        if headline:
            lines.append(headline)
        for line in (digest.short_explanation or "").split("\n"):
            cleaned = _sanitize_preview_line(line)
            if cleaned:
                lines.append(cleaned)
    for insight in insights:
        title = _sanitize_preview_line(insight.type)
        severity = _sanitize_preview_line(insight.severity)
        explanation = _sanitize_preview_line(insight.explanation)
        recommendation = _sanitize_preview_line(insight.recommendation)
        lines.append(f"• {title} ({severity})")
        lines.append(f"  {explanation}")
        lines.append(f"  Рекомендация: {recommendation}")
    return "\n".join(lines)


def _filter_insights_for_render(
    insights: list[Insight],
    *,
    action_line: str,
    summary: str,
) -> list[Insight]:
    filtered = tg_renderer.apply_semantic_gates(
        action_line=action_line,
        summary=summary,
        insights=[insight.explanation for insight in insights],
    ).insights
    if not filtered:
        return []
    normalized = {
        tg_renderer.normalize_sentence(sentence) for sentence in filtered if sentence
    }
    return [
        insight
        for insight in insights
        if tg_renderer.normalize_sentence(insight.explanation) in normalized
    ]


def _build_signal_hints(insights: list[Insight]) -> list[str]:
    hints: list[str] = []
    seen_types: set[str] = set()
    for insight in insights:
        insight_type = str(insight.type or "").strip().lower()
        explanation = _sanitize_preview_line(insight.explanation)
        normalized_expl = explanation.lower()
        if (
            "silence" in insight_type
            or "молч" in insight_type
            or "silence" in normalized_expl
            or "молчит" in normalized_expl
        ) and "silence" not in seen_types:
            if explanation:
                hints.append(f"⚠ {explanation}")
                seen_types.add("silence")
                continue
        if (
            "deadlock" in insight_type
            or "без ответа" in insight_type
            or "deadlock" in normalized_expl
            or "без ответа" in normalized_expl
        ) and "deadlock" not in seen_types:
            if explanation:
                hints.append(f"💬 {explanation}")
                seen_types.add("deadlock")
                continue
    return hints


def _extract_narrative_insight(
    insights: list[Insight],
) -> tuple[NarrativeResult | None, list[Insight]]:
    narrative: NarrativeResult | None = None
    remaining: list[Insight] = []
    for insight in insights:
        if insight.type == "Narrative":
            fact = (
                insight.metadata.get("fact")
                if insight.metadata
                else insight.explanation
            )
            pattern = insight.metadata.get("pattern") if insight.metadata else None
            action = (
                insight.metadata.get("action")
                if insight.metadata
                else insight.recommendation
            )
            if fact:
                narrative = NarrativeResult(
                    fact=fact,
                    pattern=pattern,
                    action=action,
                    reasons=tuple(),
                )
            continue
        remaining.append(insight)
    return narrative, remaining


def build_telegram_payload(
    context: TelegramBuildContext,
) -> tuple[TelegramPayload, TelegramRenderMode, bool]:
    render_context = TelegramRenderContext(
        extracted_text_len=context.extracted_text_len,
        attachments_count=context.attachments_count,
        llm_failed=context.llm_failed,
        signal_invalid=context.signal_invalid,
    )
    render_mode = choose_tg_render_mode(render_context)
    payload_invalid = False
    fallback_reasons: list[str] = []
    telegram_text_raw = ""
    summary_valid = _is_meaningful_summary(context.body_summary)
    if not summary_valid:
        event_emitter.emit(
            type="telegram_empty_summary",
            timestamp=context.received_at,
            email_id=context.email_id,
            payload={"summary": context.body_summary},
        )

    has_minimal_display_data = bool(
        (context.from_email or "").strip() and (context.subject or "").strip()
    )
    if context.signal_invalid and not has_minimal_display_data:
        fallback_reasons.append("signal_invalid_no_data")
    if not has_minimal_display_data:
        fallback_reasons.append("no_display_data")

    if summary_valid and render_mode == TelegramRenderMode.SHORT_TEMPLATE:
        render_mode = TelegramRenderMode.FULL
    if fallback_reasons:
        render_mode = TelegramRenderMode.SAFE_FALLBACK
        logger.warning(
            "tg_payload_invalid",
            email_id=context.email_id,
            reason=",".join(fallback_reasons),
            attachments=context.attachments_count,
            body_chars=len(context.body_text or ""),
        )
        event_emitter.emit(
            type="tg_payload_invalid",
            timestamp=context.received_at,
            email_id=context.email_id,
            payload={
                "reason": ",".join(fallback_reasons),
                "attachments": context.attachments_count,
                "body_chars": len(context.body_text or ""),
            },
        )

    if render_mode == TelegramRenderMode.FULL:
        try:
            telegram_text_raw = _build_telegram_text(
                priority=context.priority,
                from_email=context.from_email,
                subject=context.subject,
                action_line=context.action_line,
                body_summary=context.body_summary,
                body_text=context.body_text,
                mail_type=context.mail_type,
                attachments=context.attachment_files,
                attachment_summary=None,
                relationship_profile=context.relationship_profile,
                interpretation=context.interpretation,
            )
        except Exception as exc:
            logger.error("tg_render_failed", email_id=context.email_id, error=str(exc))
            render_mode = TelegramRenderMode.SAFE_FALLBACK
            payload_invalid = True
            fallback_reasons.append("render_failed")
    if render_mode == TelegramRenderMode.SAFE_FALLBACK:
        try:
            telegram_text_raw = _build_tg_fallback(
                priority=context.priority,
                subject=context.subject,
                from_email=context.from_email,
                attachments=context.attachment_files,
                attachment_summary=None,
            )
        except Exception as exc:
            logger.error(
                "tg_fallback_render_failed", email_id=context.email_id, error=str(exc)
            )
            telegram_text_raw = ""
    if render_mode == TelegramRenderMode.SHORT_TEMPLATE:
        try:
            telegram_text_raw = _build_tg_short_template(
                priority=context.priority,
                subject=context.subject,
                from_email=context.from_email,
            )
        except Exception as exc:
            logger.error(
                "tg_short_render_failed", email_id=context.email_id, error=str(exc)
            )
            telegram_text_raw = ""
    if not telegram_text_raw:
        telegram_text_raw = _build_tg_plain_text(
            priority=context.priority,
            subject=context.subject,
            from_email=context.from_email,
            action_line=context.action_line,
            attachments=context.attachment_files,
            locale=_resolve_outbound_ui_locale(),
        )

    no_llm_summary = ""
    if context.attachments_count > 0 and (not summary_valid or context.signal_invalid):
        no_llm_summary = _build_no_llm_summary(
            context.body_text or "",
            context.attachment_files,
            context.commitments_present,
        )
    if no_llm_summary:
        telegram_text_raw = f"{telegram_text_raw}\n\n{no_llm_summary}"

    narrative, remaining_insights = _extract_narrative_insight(context.insights)
    remaining_insights = _filter_insights_for_render(
        remaining_insights,
        action_line=_resolve_action_line(context.action_line),
        summary=context.body_summary,
    )

    if render_mode == TelegramRenderMode.FULL:
        ctx = EmailContext(
            subject=context.subject,
            from_email=context.from_email,
            body_text=context.body_text or "",
            attachments_count=context.attachments_count,
            summary=context.body_summary,
            action_line=_resolve_action_line(context.action_line),
        )
        try:
            telegram_text_raw = validate_tg_payload(telegram_text_raw, ctx)
        except InvalidTelegramPayload as exc:
            payload_invalid = True
            render_mode = TelegramRenderMode.SAFE_FALLBACK
            logger.warning(
                "tg_payload_invalid",
                email_id=context.email_id,
                reason=str(exc),
                attachments=context.attachments_count,
                body_chars=len(context.body_text or ""),
            )
            logger.warning(
                "payload_validation_failed",
                email_id=context.email_id,
                reason=str(exc),
                attachments=context.attachments_count,
                body_chars=len(context.body_text or ""),
            )
            event_emitter.emit(
                type="tg_payload_invalid",
                timestamp=context.received_at,
                email_id=context.email_id,
                payload={
                    "reason": str(exc),
                    "attachments": context.attachments_count,
                    "body_chars": len(context.body_text or ""),
                },
            )
            event_emitter.emit(
                type="payload_validation_failed",
                timestamp=context.received_at,
                email_id=context.email_id,
                payload={
                    "reason": str(exc),
                    "attachments": context.attachments_count,
                    "body_chars": len(context.body_text or ""),
                },
            )
            telegram_text_raw = _build_tg_fallback(
                priority=context.priority,
                subject=context.subject,
                from_email=context.from_email,
                attachments=context.attachment_files,
                attachment_summary=context.attachment_summary,
            )
    telegram_text = _normalize_mojibake_text(telegram_text_raw)

    if render_mode == TelegramRenderMode.FULL and not payload_invalid:
        if narrative:
            narrative_block = tg_renderer.format_narrative_block(
                fact=narrative.fact,
                context=narrative.pattern,
                action=narrative.action,
            )
            telegram_text = f"{telegram_text}\n\n{narrative_block}"
        signal_hints = _build_signal_hints(remaining_insights)
        if signal_hints:
            telegram_text = f"{telegram_text}\n" + "\n".join(signal_hints)
        insights_section = _build_insights_section(
            remaining_insights, context.insight_digest
        )
        if insights_section:
            telegram_text = f"{telegram_text}{escape_tg_html(insights_section)}"
    if context.preview_hint:
        telegram_text = f"{telegram_text}\n→ {escape_tg_html(_sanitize_preview_line(context.preview_hint))}"
    telegram_text = tg_renderer.finalize_telegram_message(
        text=telegram_text,
        priority=context.priority,
        account_email=str(context.metadata.get("account_email") or ""),
        locale=_resolve_outbound_ui_locale(),
    )
    if render_mode != TelegramRenderMode.FULL or payload_invalid:
        fallback_reason = (
            ",".join(fallback_reasons)
            if fallback_reasons
            else "payload_validation_failed"
        )
        event_emitter.emit(
            type="telegram_payload_fallback_used",
            timestamp=context.received_at,
            email_id=context.email_id,
            payload={
                "reason": fallback_reason,
                "render_mode": render_mode.name,
            },
        )
    event_emitter.emit(
        type="telegram_payload_validated",
        timestamp=context.received_at,
        email_id=context.email_id,
        payload={
            "render_mode": render_mode.name,
            "payload_invalid": payload_invalid,
            "fallback_used": render_mode != TelegramRenderMode.FULL or payload_invalid,
        },
    )
    telegram_text = _normalize_mojibake_text(telegram_text)
    capped_text = cap_telegram_text(telegram_text)
    if capped_text != telegram_text:
        logger.warning(
            "telegram_text_capped",
            email_id=context.email_id,
            original_units=telegram_text_units(telegram_text),
            capped_units=telegram_text_units(capped_text),
        )
        telegram_text = capped_text
    metadata = {
        "subject": context.subject,
        "sender": context.from_email,
        "extracted_text": context.body_text,
        "attachments_summary": context.attachment_summary,
        "attachments_count": context.attachments_count,
        "insights": {
            "digest": (
                {
                    "status_label": context.insight_digest.status_label,
                    "headline": context.insight_digest.headline,
                    "short_explanation": context.insight_digest.short_explanation,
                }
                if context.insight_digest
                else None
            ),
            "items": [
                {
                    "type": insight.type,
                    "severity": insight.severity,
                    "explanation": insight.explanation,
                    "recommendation": insight.recommendation,
                }
                for insight in context.insights
            ],
        },
    }
    metadata.update(context.metadata)
    payload = TelegramPayload(
        html_text=telegram_text,
        priority=context.priority,
        metadata=metadata,
        reply_markup=build_notification_keyboard(
            render_mode=render_mode.value,
            doc_kind=(
                context.interpretation.doc_kind if context.interpretation is not None else None
            ),
            priority=context.priority,
            message_key=context.email_id,
            show_decision_trace=False,
            locale=_resolve_outbound_ui_locale(),
        ),
    )
    assert "Сделать:" not in payload.html_text
    return payload, render_mode, payload_invalid


def _extract_preview_actions(proposed_action: dict | list | None) -> list[str]:
    if not proposed_action:
        return []
    actions: list[str] = []
    if isinstance(proposed_action, dict):
        candidate = proposed_action.get("text")
        if candidate:
            actions.append(str(candidate))
    elif isinstance(proposed_action, list):
        for entry in proposed_action:
            if isinstance(entry, dict):
                candidate = entry.get("text")
            else:
                candidate = entry
            if candidate:
                actions.append(str(candidate))
    else:
        actions.append(str(proposed_action))
    return [_sanitize_preview_line(action) for action in actions if action]


def _get_correction_count(account_email: str) -> int:
    key = str(account_email or "").strip()
    if not key:
        return 0
    now_mono = time.monotonic()
    cached = _CORRECTION_COUNT_CACHE.get(key)
    if cached is not None:
        cached_value, cached_at = cached
        if now_mono - cached_at <= _CORRECTION_CACHE_TTL:
            return int(cached_value)
    try:
        value = int(analytics.count_all_time_corrections(account_emails=[key]))
    except Exception as exc:  # pragma: no cover - defensive logging
        logger.error(
            "preview_corrections_query_failed", account_email=key, error=str(exc)
        )
        value = 0
    _CORRECTION_COUNT_CACHE[key] = (max(0, value), now_mono)
    return max(0, value)


def _get_all_time_corrections_cached(account_email: str) -> int:
    return _get_correction_count(account_email)


def _read_llm_field(llm_result: Any, key: str, default: Any = None) -> Any:
    if isinstance(llm_result, dict):
        return llm_result.get(key, default)
    return getattr(llm_result, key, default)


def _normalize_llm_result(raw: Any) -> Any:
    if raw is None:
        return raw
    if not isinstance(raw, dict):
        return raw
    summary = str(raw.get("summary") or raw.get("body_summary") or "")
    action_line = str(raw.get("action_line") or "")
    attachment_summaries = raw.get("attachment_summaries")
    if not isinstance(attachment_summaries, list):
        attachment_summaries = []
    return SimpleNamespace(
        priority=raw.get("priority"),
        summary=summary,
        body_summary=summary,
        action_line=action_line,
        attachment_summaries=attachment_summaries,
        used_llm=bool(raw.get("used_llm", False)),
        model=raw.get("model"),
        provider=raw.get("provider"),
        fallback_used=raw.get("fallback_used"),
        llm_provider=raw.get("llm_provider") or raw.get("provider"),
    )


def _extract_llm_tokens(llm_result: Any) -> Optional[int]:
    raw = _read_llm_field(llm_result, "tokens_used", None)
    if raw is None:
        raw = _read_llm_field(llm_result, "token_usage", None)
    if raw is None:
        raw = _read_llm_field(llm_result, "tokens", None)
    try:
        return int(raw) if raw is not None else None
    except (TypeError, ValueError):
        return None


def _estimate_input_chars(
    body_text: str, attachments: list[dict[str, Any]], subject: str
) -> int:
    total = len(subject or "") + len(body_text or "")
    for attachment in attachments:
        text = attachment.get("text") or ""
        total += len(str(text))
    return total


def _count_recent_importance_history(
    *,
    account_email: str,
    received_at: datetime,
    window_days: int,
    current_email_id: int,
) -> int | None:
    since_ts = (received_at - timedelta(days=window_days)).timestamp()
    try:
        with sqlite3.connect(DB_PATH) as conn:
            row = conn.execute(
                """
                SELECT COUNT(1)
                FROM email_importance_scores
                WHERE account_email = ?
                  AND ts_utc >= ?
                  AND email_id != ?
                """,
                (account_email, since_ts, int(current_email_id)),
            ).fetchone()
    except Exception as exc:  # pragma: no cover - defensive logging
        logger.error("importance_history_count_failed", error=str(exc))
        return None
    return int(row[0]) if row else 0


def _build_heuristic_llm_result(
    *, subject: str, body_text: str, priority: str, attachments: list[dict[str, Any]]
) -> SimpleNamespace:
    fact_body_text = _main_body_for_facts(body_text)
    fact_text = " ".join(
        part
        for part in (
            subject,
            fact_body_text,
            " ".join(str(item.get("text") or "") for item in attachments),
        )
        if part
    )
    message_facts = _collect_message_facts(
        subject=subject,
        body_text=fact_body_text,
        attachments=attachments,
        mail_type="",
    )
    message_facts = _validate_message_facts(message_facts, evidence_text=fact_text)
    message_facts = _score_message_facts(
        message_facts,
        evidence_text=fact_text,
        attachment_text=" ".join(
            str(attachment.get("text") or "") for attachment in attachments
        ),
    )
    message_facts = _consistency_check_message_facts(
        message_facts,
        evidence_text=fact_text,
        attachment_text=" ".join(
            str(attachment.get("text") or "") for attachment in attachments
        ),
    )
    context = _detect_conversation_context(
        subject=subject,
        body_text=body_text,
        message_facts=message_facts,
    )
    action_line = _build_heuristic_action_line(
        priority=priority, message_facts=message_facts
    )
    summary = _build_heuristic_summary(
        subject=subject,
        body_text=body_text,
        attachments=attachments,
        message_facts=message_facts,
    )
    decision = _build_message_decision(
        priority=priority,
        action_line=action_line,
        summary=summary,
        message_facts=message_facts,
        subject=subject,
        body_text=body_text,
        attachments=attachments,
        context=context,
    )
    return SimpleNamespace(
        priority=decision.priority,
        action_line=decision.action,
        body_summary=decision.summary,
        attachment_summaries=_build_heuristic_attachment_summaries(attachments),
        llm_provider="heuristic",
    )


def _build_heuristic_summary(
    *,
    subject: str,
    body_text: str,
    attachments: list[dict[str, Any]] | None = None,
    message_facts: dict[str, Any] | None = None,
) -> str:
    text = clean_email_body(body_text or "").strip()
    attachment_items = attachments or []
    if not text and attachment_items:
        attachment_text = " ".join(
            str(item.get("text") or "") for item in attachment_items
        ).strip()
        if attachment_text:
            text = clean_email_body(attachment_text).strip()
    if not text:
        return ""

    def _contains_probable_blob(value: str) -> bool:
        for token in value.split():
            compact = token.strip()
            if len(compact) < 32:
                continue
            if re.fullmatch(r"[A-Za-z0-9+/=]+", compact):
                return True
        return False

    for paragraph in text.split("\n"):
        normalized = re.sub(r"\s+", " ", paragraph).strip()
        if len(normalized) >= _MIN_SUMMARY_CHARS and not _contains_probable_blob(
            normalized
        ):
            text = normalized[:200]
            break
    normalized_text = re.sub(r"\s+", " ", text)
    if len(normalized_text) >= _MIN_SUMMARY_CHARS and not _contains_probable_blob(
        normalized_text
    ):
        text = normalized_text[:200]
    else:
        text = ""
    facts = message_facts or {}
    if facts.get("doc_kind") == "invoice":
        additions: list[str] = []
        if facts.get("amount") and facts["amount"] not in text:
            additions.append(f"сумма {facts['amount']}")
        if facts.get("due_date") and facts["due_date"] not in text:
            additions.append(f"оплатить до {facts['due_date']}")
        if additions:
            text = "; ".join(part for part in (text, ", ".join(additions)) if part)
    return text[:200]


def _build_heuristic_action_line(
    *, priority: str, message_facts: dict[str, Any] | None = None
) -> str:
    facts = message_facts or {}
    if facts.get("incident_signal"):
        return "Зафиксировать"
    if facts.get("invoice_signal"):
        return "Оплатить"
    if facts.get("contract_signal"):
        return "Проверить"
    normalized_priority = _normalize_mojibake_text(priority)
    if normalized_priority == "🔴":
        return "Срочно требует внимания"
    if normalized_priority == "🟡":
        return "Требует рассмотрения"
    return "Ознакомиться"


def _set_message_doc_kind(
    message_facts: dict[str, Any], *, doc_kind: str
) -> dict[str, Any]:
    normalized_doc_kind = _normalized_lower(doc_kind).strip()
    message_facts["doc_kind"] = normalized_doc_kind
    message_facts["invoice_signal"] = normalized_doc_kind == "invoice"
    message_facts["payroll_signal"] = normalized_doc_kind == "payroll"
    message_facts["contract_signal"] = normalized_doc_kind == "contract"
    message_facts["incident_signal"] = normalized_doc_kind == "incident"
    return message_facts


def _apply_document_template_layer(
    *,
    message_facts: dict[str, Any],
    account_id: str = "",
    sender_email: str,
    subject: str,
    body_text: str,
    attachments: list[dict[str, Any]],
    action_line: str,
    priority_locked_by_user: bool = False,
) -> tuple[dict[str, Any], str]:
    facts = dict(message_facts or {})
    learning_config = get_learning_config()
    attachment_names = [
        str(item.get("filename") or "").strip() for item in (attachments or [])
    ]
    attachment_text = " ".join(
        str(item.get("text") or "")[:240] for item in (attachments or [])
    )
    normalized_template_text = _normalized_lower(
        " ".join(
            part
            for part in (
                subject,
                body_text,
                " ".join(attachment_names),
                attachment_text,
            )
            if part
        )
    )
    direct_payment_hint_markers = (
        "оплатить",
        "please pay",
        "pay by",
        "complete payment",
        "final notice",
        "second notice",
        "просроченный счет",
        "просроченный счёт",
        "задолженность",
        "outstanding balance",
    )
    match = select_document_template(
        sender_email=sender_email,
        subject=subject,
        body_text=body_text,
        attachment_names=attachment_names,
        attachment_text=attachment_text,
    )
    normalized_action = _normalize_mojibake_text((action_line or "").strip())
    resolved_action = normalized_action or str(action_line or "").strip()
    if match is not None:
        template = match.template
        facts["template_id"] = template.id
        facts["template_strong_match"] = bool(match.strong_match)
        facts["template_sender_match"] = bool(match.sender_match)
        if match.preferred_amount_anchor_hit and str(facts.get("amount") or "").strip():
            facts["amount_window_hit"] = True
        if match.preferred_due_date_anchor_hit and str(facts.get("due_date") or "").strip():
            facts["due_date_window_hit"] = True

        confidence_boost = float(template.confidence_boost or 0.0)
        if confidence_boost > 0:
            if match.strong_match:
                facts["template_confidence_boost"] = min(confidence_boost, 0.2)
            elif match.sender_match:
                # Sender-only confidence influence must stay weak.
                facts["template_confidence_boost"] = min(confidence_boost, 0.04)

        if template.doc_kind_override and match.strong_match:
            if str(template.doc_kind_override).strip().lower() == "invoice":
                if (
                    bool(facts.get("invoice_signal"))
                    or str(facts.get("amount") or "").strip()
                    or str(facts.get("due_date") or "").strip()
                    or _contains_any(
                        normalized_template_text, direct_payment_hint_markers
                    )
                ):
                    _set_message_doc_kind(facts, doc_kind=template.doc_kind_override)
            else:
                _set_message_doc_kind(facts, doc_kind=template.doc_kind_override)

        if template.action_override and match.strong_match:
            resolved_action = template.action_override
        elif template.action_hint and match.strong_match:
            lowered = _normalized_lower(resolved_action)
            if not resolved_action or _contains_any(
                lowered,
                (
                    "\u043f\u0440\u043e\u0432\u0435\u0440\u0438\u0442\u044c",
                    "\u043e\u0437\u043d\u0430\u043a\u043e\u043c",
                    "check",
                    "review",
                ),
            ):
                if (
                    str(template.doc_kind_override or "").strip().lower() == "invoice"
                    and not _contains_any(
                        normalized_template_text, direct_payment_hint_markers
                    )
                ):
                    pass
                else:
                    resolved_action = template.action_hint

        suppression_flags = {
            str(flag).strip()
            for flag in (template.strong_suppression_flags or ())
            if str(flag).strip()
        }
        if (
            "suppress_invoice_payment_action" in suppression_flags
            and _contains_any(_normalized_lower(resolved_action), _PAYMENT_ACTION_MARKERS)
        ):
            if match.strong_match and template.action_override:
                resolved_action = template.action_override
            elif str(facts.get("doc_kind") or "").strip().lower() == "contract":
                resolved_action = "\u041f\u0440\u043e\u0432\u0435\u0440\u0438\u0442\u044c \u0434\u043e\u0433\u043e\u0432\u043e\u0440"
            else:
                resolved_action = "\u041f\u0440\u043e\u0432\u0435\u0440\u0438\u0442\u044c"

    promoted_doc_kind = str(facts.get("doc_kind") or "").strip().lower()
    promotion, promotion_reason = find_runtime_template_promotion(
        DB_PATH,
        account_id=account_id,
        sender_email=sender_email,
        doc_kind=promoted_doc_kind,
    )
    if promotion is not None:
        shadow_enabled = bool(learning_config.template_promotion_shadow)
        runtime_enabled = bool(learning_config.template_promotion_runtime)
        logger.info(
            "promotion_candidate_found",
            account_id=str(account_id or "").strip(),
            sender_email=(sender_email or "").strip().lower(),
            template_id=promotion.signal.template_id,
            scope=promotion.signal.scope_kind,
            correction_count=promotion.signal.correction_count,
            contradiction_count=0,
            mode="runtime" if runtime_enabled else "shadow",
        )
        contradictions = 0
        consistency_issues = {
            str(item)
            for item in (facts.get("consistency_issues") or [])
            if str(item).strip()
        }
        if any(issue in consistency_issues for issue in _STRONG_CONSISTENCY_ISSUES):
            contradictions += 1
        if promoted_doc_kind == "invoice" and (
            bool(facts.get("payroll_signal"))
            or str(facts.get("doc_kind") or "").strip().lower() in {"payroll", "reconciliation"}
        ):
            contradictions += 1
        if (
            str(facts.get("template_id") or "").strip()
            and str(facts.get("template_id") or "").strip() != promotion.signal.template_id
        ):
            contradictions += 1
        if promoted_doc_kind == "invoice":
            content_supported = bool(
                facts.get("invoice_signal")
                or facts.get("amount_window_hit")
                or facts.get("due_date_window_hit")
                or facts.get("doc_number_window_hit")
                or (
                    str(facts.get("amount") or "").strip()
                    and _contains_any(
                        normalized_template_text,
                        (
                            "invoice",
                            "\u0441\u0447\u0435\u0442",
                            "\u0441\u0447\u0451\u0442",
                            "\u0438\u0442\u043e\u0433\u043e",
                            "\u043a \u043e\u043f\u043b\u0430\u0442\u0435",
                            "amount due",
                            "payment due",
                        ),
                    )
                )
            )
        elif promoted_doc_kind == "payroll":
            content_supported = bool(
                facts.get("payroll_signal")
                or _contains_any(
                    normalized_template_text,
                    (
                        "\u0440\u0430\u0441\u0447\u0435\u0442\u043d\u044b\u0439 \u043b\u0438\u0441\u0442\u043e\u043a",
                        "\u0440\u0430\u0441\u0447\u0451\u0442\u043d\u044b\u0439 \u043b\u0438\u0441\u0442\u043e\u043a",
                        "\u043d\u0430\u0447\u0438\u0441\u043b\u0435\u043d\u043e",
                        "\u0443\u0434\u0435\u0440\u0436\u0430\u043d\u043e",
                        "\u043a \u0432\u044b\u043f\u043b\u0430\u0442\u0435",
                    ),
                )
            )
        elif promoted_doc_kind == "reconciliation":
            content_supported = bool(
                _contains_any(
                    normalized_template_text,
                    (
                        "\u0430\u043a\u0442 \u0441\u0432\u0435\u0440\u043a\u0438",
                        "\u0432\u0437\u0430\u0438\u043c\u043d\u044b\u0445 \u0440\u0430\u0441\u0447\u0435\u0442\u043e\u0432",
                        "\u0432\u0437\u0430\u0438\u043c\u043d\u044b\u0445 \u0440\u0430\u0441\u0447\u0451\u0442\u043e\u0432",
                        "reconciliation",
                    ),
                )
            )
        else:
            content_supported = bool(
                facts.get("contract_signal")
                or _contains_any(
                    normalized_template_text,
                    (
                        "\u0434\u043e\u0433\u043e\u0432\u043e\u0440",
                        "\u0441\u043e\u0433\u043b\u0430\u0448\u0435\u043d\u0438\u0435",
                        "\u0434\u043e\u043f\u0441\u043e\u0433\u043b\u0430\u0448\u0435\u043d\u0438\u0435",
                        "contract",
                        "amendment",
                    ),
                )
            )
        blocked_reason: str | None = None
        if priority_locked_by_user:
            blocked_reason = "manual_override"
        elif contradictions > 0:
            blocked_reason = "contradictions"
        elif (
            bool(learning_config.template_promotion_require_content_agreement)
            and not content_supported
        ):
            blocked_reason = "sender_only_without_content_support"
        elif not runtime_enabled:
            blocked_reason = "runtime_disabled"
        elif not shadow_enabled and not runtime_enabled:
            blocked_reason = "shadow_disabled"

        if blocked_reason == "contradictions":
            logger.info(
                "promotion_rejected_reason",
                account_id=str(account_id or "").strip(),
                sender_email=(sender_email or "").strip().lower(),
                template_id=promotion.signal.template_id,
                scope=promotion.signal.scope_kind,
                correction_count=promotion.signal.correction_count,
                contradiction_count=contradictions,
                reason=blocked_reason,
            )
        elif blocked_reason is not None:
            logger.info(
                "promotion_rejected_reason",
                account_id=str(account_id or "").strip(),
                sender_email=(sender_email or "").strip().lower(),
                template_id=promotion.signal.template_id,
                scope=promotion.signal.scope_kind,
                correction_count=promotion.signal.correction_count,
                contradiction_count=0,
                reason=blocked_reason,
            )
        else:
            existing_boost = float(facts.get("template_confidence_boost") or 0.0)
            facts["template_id"] = str(facts.get("template_id") or "").strip() or promotion.signal.template_id
            facts["template_promotion_applied"] = True
            facts["template_promotion_scope_kind"] = promotion.signal.scope_kind
            facts["template_promotion_scope_value"] = promotion.signal.scope_value
            facts["template_promotion_correction_count"] = promotion.signal.correction_count
            facts["template_promotion_strength"] = promotion.signal.strength
            facts["template_confidence_boost"] = min(
                0.2,
                existing_boost + float(promotion.confidence_boost or 0.0),
            )
            logger.info(
                "promotion_applied",
                account_id=str(account_id or "").strip(),
                sender_email=(sender_email or "").strip().lower(),
                template_id=promotion.signal.template_id,
                scope=promotion.signal.scope_kind,
                correction_count=promotion.signal.correction_count,
                contradiction_count=0,
            )
    elif promotion_reason not in {"missing_scope", "no_candidate", "unsupported_doc_kind"}:
        logger.info(
            "promotion_rejected_reason",
            account_id=str(account_id or "").strip(),
            sender_email=(sender_email or "").strip().lower(),
            template_id=str(facts.get("template_id") or "").strip(),
            scope="",
            correction_count=0,
            contradiction_count=0,
            reason=promotion_reason,
        )

    return facts, resolved_action


def _build_message_decision(
    *,
    priority: str,
    action_line: str,
    summary: str,
    message_facts: dict[str, Any],
    account_id: str = "",
    sender_email: str = "",
    subject: str = "",
    body_text: str = "",
    attachments: list[dict[str, Any]] | None = None,
    context: str = "NEW_MESSAGE",
    priority_locked_by_user: bool = False,
) -> MessageDecision:
    attachment_items = attachments or []
    direct_payment_markers = _DIRECT_PAYMENT_INTENT_MARKERS + (
        "просроченный счет",
        "просроченный счёт",
        "задолженность",
    )
    message_facts, action_line = _apply_document_template_layer(
        message_facts=message_facts,
        account_id=account_id,
        sender_email=sender_email,
        subject=subject,
        body_text=body_text,
        attachments=attachment_items,
        action_line=action_line,
        priority_locked_by_user=priority_locked_by_user,
    )
    doc_kind = str(message_facts.get("doc_kind") or "")
    confidence = _compute_decision_confidence(
        message_facts=message_facts,
        subject=subject,
        body_text=body_text,
        attachments=attachment_items,
    )
    resolved_action = _normalize_mojibake_text(
        (action_line or "").strip()
    ) or _build_heuristic_action_line(
        priority=priority,
        message_facts=message_facts,
    )
    resolved_action_lower = _normalized_lower(resolved_action)
    invoice_spreadsheet_attachment = any(
        str(item.get("filename") or "").lower().endswith(
            (".xls", ".xlsx", ".xlsm", ".xlsb")
        )
        for item in attachment_items
    )
    decision_evidence = _normalized_lower(
        " ".join(
            part
            for part in (
                subject,
                body_text,
                str(action_line or ""),
                " ".join(
                    str(item.get("filename") or "") for item in attachment_items
                ),
                " ".join(str(item.get("text") or "")[:180] for item in attachment_items),
            )
            if part
        )
    )
    consistency_issues = {
        str(item) for item in (message_facts.get("consistency_issues") or []) if item
    }
    if (
        doc_kind == "invoice"
        and any(issue in consistency_issues for issue in _STRONG_CONSISTENCY_ISSUES)
        and _contains_any(resolved_action_lower, _PAYMENT_ACTION_MARKERS)
    ):
        resolved_action = "Проверить"
        resolved_action_lower = _normalized_lower(resolved_action)

    if (
        doc_kind == "invoice"
        and resolved_action_lower in {"проверить", "проверить письмо"}
        and not any(issue in consistency_issues for issue in _STRONG_CONSISTENCY_ISSUES)
        and (
            bool(message_facts.get("payment_intent_signal"))
            or _contains_any(decision_evidence, direct_payment_markers)
            or invoice_spreadsheet_attachment
            or (
                bool(message_facts.get("attachment_table_has_consistent_total"))
                and bool(str(message_facts.get("due_date") or "").strip())
                and bool(message_facts.get("attachment_facts"))
            )
        )
    ):
        resolved_action = "Оплатить"
    if doc_kind == "contract" and resolved_action_lower in {
        "проверить",
        "проверить письмо",
    }:
        resolved_action = "Проверить договор"
    if doc_kind == "incident" and "оплат" in resolved_action_lower:
        resolved_action = "Зафиксировать"
    if doc_kind == "payroll" and "оплат" in resolved_action_lower:
        resolved_action = "Ознакомиться"

    payment_action_hits = _count_marker_hits(
        _normalized_lower(action_line or ""),
        ("оплат", "счет", "счёт", "invoice"),
    )
    if (
        doc_kind == "invoice"
        and confidence < 0.45
        and _normalized_lower(resolved_action) == "оплатить"
        and payment_action_hits < 2
        and not (
            str(message_facts.get("amount") or "").strip()
            and str(message_facts.get("due_date") or "").strip()
        )
    ):
        resolved_action = "Проверить"

    if (
        context == "CONFIRMATION"
        and message_facts.get("invoice_signal")
        and _contains_any(_normalized_lower(resolved_action), _PAYMENT_ACTION_MARKERS)
    ):
        resolved_action = "Зафиксировать"
    if (
        context == "DISCUSSION"
        and message_facts.get("contract_signal")
        and _contains_any(
            _normalized_lower(resolved_action), _CONTRACT_FINAL_ACTION_MARKERS
        )
    ):
        resolved_action = "Обсудить правки"

    resolved_summary = _normalize_mojibake_text(summary)
    if doc_kind == "invoice":
        amount_text = str(message_facts.get("amount") or "").strip()
        formatted_amount = amount_text
        parsed_amount = _to_float_amount(amount_text)
        if parsed_amount is not None:
            formatted_amount = _format_amount_value(int(round(parsed_amount)))
        tokens = " ".join(
            str(value)
            for value in (formatted_amount, message_facts.get("due_date"))
            if value
        )
        if tokens and not resolved_summary:
            summary_label = (
                "Invoice due"
                if str(_resolve_outbound_ui_locale()).startswith("en")
                else "Счёт к оплате"
            )
            resolved_summary = f"{summary_label}: {tokens}".strip()
    if doc_kind == "payroll":
        message_facts["due_date"] = ""
        if not str(message_facts.get("amount") or "").strip():
            resolved_summary = resolved_summary or ""

    return MessageDecision(
        priority=_normalize_mojibake_text(priority),
        action=_normalize_mojibake_text(resolved_action),
        facts=message_facts,
        summary=_normalize_mojibake_text(resolved_summary),
        doc_kind=doc_kind,
        amount=str(message_facts.get("amount") or ""),
        due_date=str(message_facts.get("due_date") or ""),
        confidence=confidence,
        context=context,
    )


def _build_heuristic_attachment_summaries(
    attachments: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    summaries: list[dict[str, Any]] = []
    for attachment in attachments:
        filename = str(attachment.get("filename") or "")
        raw_text = _clean_attachment_page_artifacts(
            str(attachment.get("text") or "")
        ).strip()
        summary = ""
        if raw_text:
            doc_type = _detect_attachment_doc_type(
                filename=filename,
                content_type=attachment.get("content_type") or attachment.get("type"),
            )
            fact = pick_attachment_fact(raw_text, filename, doc_type)
            source = fact or raw_text
            normalized = re.sub(
                r"\s+", " ", source.replace(";", " ").replace("|", " ")
            ).strip()
            if normalized:
                words = [word for word in normalized.split() if len(word) > 1]
                if len(words) >= 4:
                    summary = " ".join(words[:16])
                else:
                    summary = " ".join(normalized.split()[:16])
                if len(summary) > 160:
                    summary = summary[:159].rstrip() + "…"
        summaries.append(
            {
                "filename": filename,
                "summary": summary,
            }
        )
    return summaries


def _detect_attachment_doc_type(*, filename: str, content_type: Any) -> str:
    lowered_filename = (filename or "").casefold()
    lowered_filename_norm = _normalized_lower(lowered_filename)
    lowered_type = _normalized_lower(str(content_type or ""))
    if (
        lowered_filename.endswith((".xls", ".xlsx", ".xlsm", ".xlsb"))
        or "excel" in lowered_type
    ):
        return "TABLE"
    contract_tokens = ("contract", "agreement", "договор")
    invoice_tokens = ("invoice", "bill", "счёт", "счет")
    table_doc_tokens = ("акт", "накладная", "листок")
    if lowered_filename.endswith((".doc", ".docx")) or "word" in lowered_type:
        return (
            "CONTRACT"
            if _contains_any(lowered_filename_norm, contract_tokens)
            else "OTHER"
        )
    if lowered_filename.endswith(".pdf") and _contains_any(
        lowered_filename_norm, (*invoice_tokens, *table_doc_tokens)
    ):
        return "TABLE"
    return "OTHER"


def _compute_heuristic_priority(
    *,
    subject: str,
    body_text: str,
    from_email: str,
    mail_type: str | None,
    received_at: datetime,
    commitments: list[Commitment],
    attachments: list[dict[str, Any]] | None = None,
) -> PriorityResultV2 | None:
    if not getattr(feature_flags, "ENABLE_PRIORITY_V2", False):
        return None
    try:
        return priority_engine_v2.compute(
            subject=subject,
            body_text=_build_priority_signal_text(body_text or "", attachments or []),
            from_email=from_email,
            mail_type=mail_type or "",
            received_at=received_at,
            commitments=commitments,
        )
    except Exception as exc:  # pragma: no cover - defensive logging
        logger.error("heuristic_priority_failed", error=str(exc))
        return None


_PRIORITY_LEVEL_TO_SCORE = {_PRIORITY_BLUE: 25, _PRIORITY_YELLOW: 45, _PRIORITY_RED: 80}
_PRIORITY_SCORE_TO_LEVEL = (
    (70, _PRIORITY_RED),
    (35, _PRIORITY_YELLOW),
    (0, _PRIORITY_BLUE),
)
_PRIORITY_LEVEL_TO_RANK = {
    _PRIORITY_BLUE: 1,
    _PRIORITY_YELLOW: 2,
    _PRIORITY_RED: 3,
}
_SENDER_MEMORY_WINDOW_DAYS = 45
_SENDER_MEMORY_MIN_CORRECTIONS = 3
_SENDER_MEMORY_MAX_ABS_BIAS = 12
_SENDER_MEMORY_STEP = 4
_SENDER_MEMORY_CORRECTION_SCORES = {
    _PRIORITY_BLUE: -1,
    _PRIORITY_YELLOW: 0,
    _PRIORITY_RED: 1,
}


def _sender_memory_correction_signal(
    *,
    old_priority: str,
    new_priority: str,
    fallback_priority: str,
) -> int | None:
    normalized_old = _normalize_priority_value(old_priority)
    normalized_new = _normalize_priority_value(new_priority)
    old_rank = _PRIORITY_LEVEL_TO_RANK.get(normalized_old)
    new_rank = _PRIORITY_LEVEL_TO_RANK.get(normalized_new)
    if old_rank is not None and new_rank is not None:
        return new_rank - old_rank
    token = _normalize_priority_value(fallback_priority)
    return _SENDER_MEMORY_CORRECTION_SCORES.get(token)


def _sender_memory_bias_for_priority(
    *,
    sender_email: str,
    account_email: str | None = None,
) -> tuple[int, int]:
    normalized_sender = str(sender_email or "").strip().lower()
    if not normalized_sender:
        return 0, 0
    normalized_account = str(account_email or "").strip().lower()
    cutoff = datetime.now(timezone.utc) - timedelta(days=_SENDER_MEMORY_WINDOW_DAYS)
    try:
        with sqlite3.connect(knowledge_db.path) as conn:
            query = """
                SELECT
                    COALESCE(json_extract(contract.payload_json, '$.old_priority'), '') AS old_priority,
                    COALESCE(json_extract(contract.payload_json, '$.new_priority'), '') AS new_priority,
                    feedback.value AS fallback_priority
                FROM priority_feedback AS feedback
                LEFT JOIN events_v1 AS contract
                    ON contract.event_type = 'priority_correction_recorded'
                    AND contract.email_id = CASE
                        WHEN feedback.email_id GLOB '[0-9]*' THEN CAST(feedback.email_id AS INTEGER)
                        ELSE NULL
                    END
                    AND COALESCE(json_extract(contract.payload_json, '$.new_priority'), '') = feedback.value
                WHERE feedback.kind = 'priority_correction'
                    AND LOWER(COALESCE(feedback.sender_email, '')) = ?
                    AND datetime(feedback.created_at) >= datetime(?)
            """
            params: list[object] = [normalized_sender, cutoff.isoformat()]
            if normalized_account:
                query += """
                    AND LOWER(COALESCE(feedback.account_email, '')) = ?
                """
                params.append(normalized_account)
            query += """
                ORDER BY datetime(feedback.created_at) DESC, feedback.id DESC
                LIMIT 40
            """
            rows = conn.execute(query, params).fetchall()
    except Exception as exc:  # pragma: no cover - defensive logging
        logger.error(
            "sender_memory_lookup_failed",
            sender_email=normalized_sender,
            account_email=normalized_account,
            error=str(exc),
        )
        return 0, 0

    corrections: list[int] = []
    for row in rows:
        score = _sender_memory_correction_signal(
            old_priority=str(row[0] or "").strip(),
            new_priority=str(row[1] or "").strip(),
            fallback_priority=str(row[2] or "").strip(),
        )
        if score:
            corrections.append(score)
    sample_count = len(corrections)
    if sample_count < _SENDER_MEMORY_MIN_CORRECTIONS:
        return 0, sample_count

    drift = sum(corrections)
    if drift == 0:
        return 0, sample_count
    bias = max(
        -_SENDER_MEMORY_MAX_ABS_BIAS,
        min(_SENDER_MEMORY_MAX_ABS_BIAS, drift * _SENDER_MEMORY_STEP),
    )
    return bias, sample_count


def _is_dampening_protected_high_signal(
    *,
    mail_type: str | None,
    priority_v2_result: PriorityResultV2 | None,
) -> bool:
    normalized_mail_type = str(mail_type or "").strip().upper()
    if any(
        marker in normalized_mail_type
        for marker in ("INVOICE", "INCIDENT", "SECURITY", "CONTRACT", "CLAIM")
    ):
        return True
    if not priority_v2_result:
        return False
    joined = " ".join(priority_v2_result.reason_codes).upper()
    return any(
        marker in joined
        for marker in ("INVOICE", "SECURITY", "ALERT", "CLAIM", "DEADLINE")
    )


def _apply_sender_memory_to_priority(
    *,
    priority: str,
    sender_email: str,
    account_email: str | None = None,
    mail_type: str | None,
    priority_v2_result: PriorityResultV2 | None,
    email_id: int,
) -> str:
    priority = _normalize_priority_value(priority)
    priority = _normalize_priority_value(priority)
    if priority not in _PRIORITY_LEVEL_TO_SCORE:
        return priority
    bias, sample_count = _sender_memory_bias_for_priority(
        sender_email=sender_email,
        account_email=account_email,
    )
    if bias == 0:
        return priority
    if bias < 0 and _is_dampening_protected_high_signal(
        mail_type=mail_type,
        priority_v2_result=priority_v2_result,
    ):
        logger.info(
            "sender_memory_skipped_high_signal",
            email_id=email_id,
            sender_email=(sender_email or "").strip().lower(),
            account_email=(account_email or "").strip().lower(),
            base_priority=priority,
            bias=bias,
            samples=sample_count,
            mail_type=str(mail_type or ""),
        )
        return priority

    base_score = _PRIORITY_LEVEL_TO_SCORE[priority]
    adjusted_score = max(0, min(100, base_score + bias))
    adjusted_priority = priority
    for threshold, level in _PRIORITY_SCORE_TO_LEVEL:
        if adjusted_score >= threshold:
            adjusted_priority = level
            break

    if priority != _PRIORITY_RED and adjusted_priority == _PRIORITY_RED:
        adjusted_priority = _PRIORITY_YELLOW

    if adjusted_priority != priority:
        logger.info(
            "sender_memory_applied",
            email_id=email_id,
            sender_email=(sender_email or "").strip().lower(),
            account_email=(account_email or "").strip().lower(),
            base_priority=priority,
            final_priority=adjusted_priority,
            bias=bias,
            samples=sample_count,
        )
    else:
        logger.info(
            "sender_memory_no_effect",
            email_id=email_id,
            sender_email=(sender_email or "").strip().lower(),
            account_email=(account_email or "").strip().lower(),
            base_priority=priority,
            bias=bias,
            samples=sample_count,
        )
    return adjusted_priority


def _process_llm_queue_request(request: LLMRequest) -> None:
    try:
        llm_ctx = SimpleNamespace(
            account_email=request.account_email,
            email_id=request.email_id,
            from_email=request.from_email,
            subject=request.subject,
            body_text=request.body_text,
            attachments_text=[
                str(item.get("text") or "") for item in request.attachments
            ],
            llm_result=None,
        )
        llm_result = run_llm_stage(
            subject=request.subject,
            from_email=request.from_email,
            body_text=request.body_text,
            attachments=request.attachments,
            ctx=llm_ctx,
        )
    except LLMStageDisabled as disabled:
        # AI was switched off after the request was queued: nothing to do.
        logger.info(
            "llm_queue_request_skipped",
            email_id=request.email_id,
            reason=disabled.reason,
        )
        return
    except Exception as exc:  # pragma: no cover - defensive logging
        logger.error(
            "llm_queue_request_failed", email_id=request.email_id, error=str(exc)
        )
        return
    if not llm_result:
        logger.warning("llm_queue_empty_result", email_id=request.email_id)
        return
    tokens_used = _extract_llm_tokens(llm_result)
    model_name = str(
        _read_llm_field(llm_result, "llm_provider", "gigachat") or "gigachat"
    )
    budget_consumer.on_llm_call(
        account_email=request.account_email,
        tokens_used=tokens_used,
        input_chars=request.input_chars,
        model=model_name,
        success=True,
    )


def _ensure_llm_worker() -> BackgroundLLMWorker:
    global llm_worker
    if llm_worker is None:
        llm_worker = BackgroundLLMWorker(
            get_llm_request_queue(),
            _process_llm_queue_request,
            poll_timeout_sec=get_llm_queue_config().llm_request_queue_timeout_sec,
        )
    llm_worker.start()
    return llm_worker


def _resolve_llm_budget_access(
    *,
    account_email: str,
    use_llm_candidate: bool,
    force_llm_always: bool,
    email_id: int,
) -> tuple[bool, bool, bool]:
    if not use_llm_candidate:
        return False, False, False
    budget_gate_allow = budget_gate.can_use_llm(account_email)
    if budget_gate_allow:
        return True, True, False
    if force_llm_always:
        logger.warning(
            "llm_budget_gate_override",
            email_id=email_id,
            account_email=account_email,
        )
        return True, False, True
    return False, False, False


def _enqueue_llm_request_with_retry(request: LLMRequest, *, email_id: int) -> bool:
    timeout_sec = max(0.0, float(get_llm_queue_config().llm_request_queue_timeout_sec))
    queued = get_llm_request_queue().enqueue(request, timeout_sec=timeout_sec)
    if queued:
        return True
    logger.warning(
        "llm_queue_enqueue_timeout",
        email_id=email_id,
        timeout_sec=timeout_sec,
    )
    queued = get_llm_request_queue().enqueue(request, timeout_sec=0.0)
    if queued:
        logger.info("llm_queue_enqueue_retry_ok", email_id=email_id)
        return True
    logger.warning(
        "llm_queue_enqueue_rejected",
        email_id=email_id,
        timeout_sec=timeout_sec,
    )
    return False


def _normalize_reason_code(reason: str) -> str:
    labels = humanize_reason_codes((reason,), locale=_resolve_outbound_ui_locale())
    return labels[0] if labels else ""


def _format_mail_type_label(mail_type: str) -> str:
    return humanize_mail_type(
        mail_type, locale=_resolve_outbound_ui_locale()
    ) or "unknown"


def _format_amount_value(value: int) -> str:
    return f"{value:,}".replace(",", " ")


def _format_deadline_days(days_out: int) -> str:
    locale = _resolve_outbound_ui_locale()
    if str(locale).startswith("en"):
        if days_out < 0:
            return "overdue"
        if days_out == 0:
            return "today"
        if days_out == 1:
            return "Tomorrow"
        return f"in {days_out} days"
    if days_out < 0:
        return "просрочено"
    if days_out == 0:
        return "сегодня"
    if days_out == 1:
        return "через 1 день"
    if 2 <= days_out <= 4:
        return f"через {days_out} дня"
    return f"через {days_out} дней"


def _parse_deadline_iso(deadline_iso: str | None) -> datetime | None:
    if not deadline_iso:
        return None
    try:
        return datetime.fromisoformat(deadline_iso)
    except ValueError:
        return None


def _select_breakdown_item(
    breakdown: tuple[PriorityBreakdownItem, ...],
    signal: str,
) -> PriorityBreakdownItem | None:
    candidates = [item for item in breakdown if item.signal == signal]
    if not candidates:
        return None
    return max(candidates, key=lambda item: item.points)


def _build_priority_explain_lines(
    *,
    mail_type: str | None,
    mail_type_reasons: list[str],
    priority_v2_result: PriorityResultV2 | None,
    commitments: list[Commitment],
    received_at: datetime,
) -> list[str]:
    locale = _resolve_outbound_ui_locale()
    is_en = str(locale).startswith("en")
    type_label = "Type" if is_en else "Тип"
    deadline_label = "Deadline" if is_en else "Дедлайн"
    amount_label_name = "Amount" if is_en else "Сумма"
    urgency_label = "Urgency" if is_en else "Срочность"
    reason_prefix = "reason" if is_en else "причина"
    no_data_label = "no data" if is_en else "нет данных"
    lines: list[str] = []
    breakdown = priority_v2_result.breakdown if priority_v2_result else tuple()

    if mail_type:
        reason = mail_type_reasons[0] if mail_type_reasons else None
        if not reason:
            mail_type_item = _select_breakdown_item(breakdown, "mail_type")
            reason = mail_type_item.reason_code if mail_type_item else None
        reason_label = _normalize_reason_code(reason or "")
        line = f"{type_label}: {_format_mail_type_label(mail_type)}"
        if reason_label:
            line = f"{line} ({reason_prefix}: {reason_label})"
        lines.append(line)

    deadline_item = _select_breakdown_item(breakdown, "deadline")
    if deadline_item and deadline_item.detail:
        try:
            days_out = int(deadline_item.detail)
        except ValueError:
            days_out = 0
        line = f"{deadline_label}: {_format_deadline_days(days_out)}"
        reason_label = _normalize_reason_code(deadline_item.reason_code)
        if reason_label:
            line = f"{line} ({reason_prefix}: {reason_label})"
        lines.append(line)
    elif commitments:
        parsed_deadlines = [
            _parse_deadline_iso(commitment.deadline_iso)
            for commitment in commitments
            if commitment.deadline_iso
        ]
        parsed_deadlines = [deadline for deadline in parsed_deadlines if deadline]
        if parsed_deadlines:
            nearest = min(parsed_deadlines)
            days_out = (nearest.date() - received_at.date()).days
            line = f"{deadline_label}: {_format_deadline_days(days_out)}"
            lines.append(line)

    amount_item = _select_breakdown_item(breakdown, "amount")
    if amount_item and amount_item.detail:
        try:
            amount_value = int(float(amount_item.detail))
        except ValueError:
            amount_value = 0
        if amount_value > 0:
            amount_label = _format_amount_value(amount_value)
            line = f"{amount_label_name}: {amount_label}"
            reason_label = _normalize_reason_code(amount_item.reason_code)
            if reason_label:
                line = f"{line} ({reason_prefix}: {reason_label})"
            lines.append(line)

    if len(lines) < 3:
        urgency_item = _select_breakdown_item(breakdown, "urgency")
        if urgency_item and urgency_item.detail:
            detail = _sanitize_preview_line(str(urgency_item.detail))
            line = f"{urgency_label}: {detail}"
            reason_label = _normalize_reason_code(urgency_item.reason_code)
            if reason_label:
                line = f"{line} ({reason_prefix}: {reason_label})"
            lines.append(line)

    if not lines:
        lines.append(no_data_label)

    return [_sanitize_preview_line(line) for line in lines[:3]]


def _build_preview_message(
    *,
    action_text: str,
    reasons: list[str],
    confidence: float | None,
    priority_explain_lines: list[str],
) -> str:
    locale = _resolve_outbound_ui_locale()
    action_line = _sanitize_preview_line(action_text)
    localized_reasons = humanize_reason_codes(reasons, locale=locale)
    safe_reasons = [
        _sanitize_preview_line(reason)
        for reason in (localized_reasons or reasons)
        if reason
    ]
    if not safe_reasons:
        safe_reasons = [t("inbound.status.no_data", locale=locale)]
    confidence_value = confidence if confidence is not None else 0.0
    lines = [
        t("preview.title", locale=locale),
        "",
        t("preview.action", locale=locale),
        f"• {action_line}",
        t("preview.reason", locale=locale),
    ]
    lines.extend(f"• {reason}" for reason in safe_reasons)
    if priority_explain_lines:
        lines.append("")
        lines.append(t("preview.why", locale=locale))
        lines.extend(f"- {line}" for line in priority_explain_lines)
    lines.append(
        f"{t('preview.confidence', locale=locale)}: {confidence_value:.2f}"
    )
    lines.append("")
    lines.append(t("preview.decision_buttons", locale=locale))
    lines.append(t("preview.priority_buttons", locale=locale))
    return "\n".join(lines)


def _append_commitments_preview(
    preview_text: str, commitments: list[Commitment]
) -> str:
    if not commitments:
        return preview_text
    locale = _resolve_outbound_ui_locale()
    lines = [preview_text, "", t("preview.commitments", locale=locale)]
    status_labels = {
        "pending": ("", t("preview.commitment.pending", locale=locale)),
        "fulfilled": ("", t("preview.commitment.fulfilled", locale=locale)),
        "expired": ("", t("preview.commitment.expired", locale=locale)),
        "unknown": ("", t("preview.commitment.unknown", locale=locale)),
    }
    for commitment in commitments:
        safe_text = _sanitize_preview_line(commitment.commitment_text)
        icon, label = status_labels.get(
            commitment.status,
            ("", commitment.status or t("preview.commitment.unknown", locale=locale)),
        )
        line = f'• "{safe_text}" — {label}'.replace("  ", " ").strip()
        lines.append(line)
    return "\n".join(lines)


def _append_commitment_signal_preview(
    preview_text: str,
    *,
    from_email: str,
    score: int,
    label: str,
    fulfilled_count: int,
    expired_count: int,
) -> str:
    locale = _resolve_outbound_ui_locale()
    safe_sender = _sanitize_preview_line(
        from_email or t("preview.unknown_sender", locale=locale)
    )
    lines = [
        preview_text,
        "",
        t("preview.relationship_context", locale=locale),
        f"  {t('preview.counterparty', locale=locale)}: {safe_sender}",
        f"  {t('preview.commitment_reliability', locale=locale)}: {label} {score}/100",
        "  "
        + t(
            "preview.commitment_stats",
            locale=locale,
            fulfilled_count=fulfilled_count,
            expired_count=expired_count,
        ),
    ]
    return "\n".join(lines)


def _append_insights_preview(
    preview_text: str,
    insights: list[Insight],
) -> str:
    if not insights:
        return preview_text
    locale = _resolve_outbound_ui_locale()
    lines = [preview_text, "", t("preview.insights", locale=locale)]
    for insight in insights:
        title = _sanitize_preview_line(insight.type)
        severity = _sanitize_preview_line(insight.severity)
        explanation = _sanitize_preview_line(insight.explanation)
        recommendation = _sanitize_preview_line(insight.recommendation)
        lines.append(f"• {title} ({severity})")
        lines.append(f"  {explanation}")
        lines.append(f"  Рекомендация: {recommendation}")
    return "\n".join(lines)


def _append_narrative_preview(
    preview_text: str,
    narrative: NarrativeResult | None,
) -> str:
    if narrative is None:
        return preview_text
    locale = _resolve_outbound_ui_locale()
    lines = preview_text.split("\n")
    insert_at = len(lines)
    for idx, line in enumerate(lines):
        cleaned = line.strip()
        if cleaned.startswith("[") and cleaned.endswith("]"):
            insert_at = idx
            break
    narrative_lines = ["", t("preview.narrative", locale=locale)]
    narrative_lines.append(
        f"{t('preview.fact', locale=locale)} {_sanitize_preview_line(narrative.fact)}"
    )
    if narrative.pattern:
        narrative_lines.append(
            f"{t('preview.context', locale=locale)} {_sanitize_preview_line(narrative.pattern)}"
        )
    if narrative.action:
        narrative_lines.append(
            f"{t('preview.action_detail', locale=locale)} {_sanitize_preview_line(narrative.action)}"
        )
    lines[insert_at:insert_at] = narrative_lines
    return "\n".join(lines)


def _append_insight_digest_preview(
    preview_text: str,
    digest: InsightDigest | None,
) -> str:
    if digest is None:
        return preview_text
    locale = _resolve_outbound_ui_locale()
    status = _sanitize_preview_line(digest.status_label)
    headline = _sanitize_preview_line(digest.headline)
    lines = [preview_text, "", t("preview.digest", locale=locale), status, headline]
    if digest.short_explanation:
        for line in digest.short_explanation.split("\n"):
            clean_line = _sanitize_preview_line(line)
            if clean_line:
                lines.append(clean_line)
    return "\n".join(lines)


def _append_anomalies_preview(
    preview_text: str,
    anomalies: list[Anomaly],
) -> str:
    if not anomalies:
        return preview_text
    locale = _resolve_outbound_ui_locale()
    lines = [preview_text, "", t("preview.signals", locale=locale)]
    for anomaly in anomalies:
        title = _sanitize_preview_line(anomaly.title)
        severity = _sanitize_preview_line(humanize_severity(anomaly.severity, locale=locale))
        details = _sanitize_preview_line(anomaly.details)
        lines.append(f"• {title} ({severity})")
        if details:
            lines.append(f"  {details}")
    return "\n".join(lines)


def _build_signal_fallback(subject: str, from_email: str) -> str:
    locale = _resolve_outbound_ui_locale()
    safe_subject = subject or t("preview.no_subject", locale=locale)
    safe_sender = from_email or t("preview.unknown_sender", locale=locale)
    return (
        f"{t('preview.signal_unavailable', locale=locale)}\n"
        f"{t('preview.subject', locale=locale)} {safe_subject}\n"
        f"{t('preview.sender', locale=locale)} {safe_sender}"
    )


def _notify_system_mode_change(
    *,
    change,
    chat_id: str,
    account_email: str,
) -> None:
    if change is None or str(chat_id).startswith("max:"):
        return
    try:
        sent = send_system_notice(
            chat_id=chat_id,
            notice_text=system_health.system_notice(change),
            account_email=account_email,
        )
        if sent:
            logger.info(
                "system_mode_notice_sent",
                chat_id=chat_id,
                account_email=account_email,
                mode=change.current.value,
            )
        else:
            logger.info(
                "system_mode_notice_skipped",
                chat_id=chat_id,
                account_email=account_email,
                mode=change.current.value,
                reason="unconfigured",
            )
    except Exception as exc:  # pragma: no cover - optional notification
        logger.error(
            "system_mode_notice_failed",
            chat_id=chat_id,
            account_email=account_email,
            error=str(exc),
        )


def _check_crm_available() -> bool:
    try:
        with sqlite3.connect(knowledge_db.path) as conn:
            conn.execute("SELECT 1;")
        return True
    except Exception:
        return False


def _load_priority_snapshot(email_id: int) -> tuple[str | None, str]:
    try:
        with sqlite3.connect(knowledge_db.path) as conn:
            row = conn.execute(
                """
                SELECT priority, priority_source
                FROM emails
                WHERE id = ?
                """,
                (email_id,),
            ).fetchone()
    except Exception as exc:  # pragma: no cover - defensive logging
        logger.error("priority_snapshot_load_failed", email_id=email_id, error=str(exc))
        return None, "auto"

    if not row:
        return None, "auto"

    priority = strip_disallowed_emojis(str(row[0] or "").strip())
    if priority not in {"🔴", "🟡", "🔵"}:
        priority = None

    source = str(row[1] or "auto").strip().lower()
    if source not in {"auto", "user_override"}:
        source = "auto"

    return priority, source


def _build_context(
    *,
    message_id: int,
    from_email: str,
    from_name: str | None,
    subject: str,
    received_at: datetime,
    body_text: str,
) -> LlmContext:
    entity_resolution = None
    try:
        entity_resolution = context_store.resolve_sender_entity(
            from_email=from_email,
            from_name=from_name,
            entity_type="person",
            event_time=received_at,
        )
        if entity_resolution:
            logger.info(
                "entity_resolved",
                entity_id=entity_resolution.entity_id,
                entity_type=entity_resolution.entity_type,
                confidence=entity_resolution.confidence,
            )
            try:
                context_store.resolve_entity_relationships(
                    entity_id=entity_resolution.entity_id,
                    from_email=from_email,
                    from_name=from_name,
                    event_time=received_at,
                )
            except Exception as exc:  # pragma: no cover - defensive logging
                logger.error("entity_relationship_resolution_failed", error=str(exc))
    except Exception as exc:  # pragma: no cover - defensive logging
        logger.error("entity_resolution_failed", error=str(exc))
    signal_quality = evaluate_signal_quality(body_text or "")
    fallback_used = False
    llm_body_text = body_text
    if not signal_quality.is_usable:
        llm_body_text = _build_signal_fallback(subject, from_email)
        fallback_used = True
        logger.info("signal_fallback_used", reason=signal_quality.reason)
    logger.info(
        "signal_evaluated",
        email_id=message_id,
        entropy=signal_quality.entropy,
        printable_ratio=signal_quality.printable_ratio,
        quality_score=signal_quality.quality_score,
        is_usable=signal_quality.is_usable,
        fallback_used=fallback_used,
    )
    return LlmContext(
        entity_resolution=entity_resolution,
        signal_quality=signal_quality,
        llm_body_text=llm_body_text,
        fallback_used=fallback_used,
    )


def _record_analytics(
    *,
    account_email: str,
    message_id: int,
    from_email: str,
    from_name: str | None,
    subject: str,
    received_at: datetime,
    body_text: str,
    llm_result: Any,
    llm_provider: str | None,
    priority: str,
    priority_source: str,
    original_priority: str | None,
    priority_reason: str | None,
    shadow_priority_to_persist: str | None,
    shadow_priority_reason_to_persist: str | None,
    shadow_action_line_to_persist: str | None,
    shadow_action_reason_to_persist: str | None,
    confidence_score_to_persist: float | None,
    confidence_decision_to_persist: str | None,
    proposed_action_type_to_persist: str | None,
    proposed_action_text_to_persist: str | None,
    proposed_action_confidence_to_persist: float | None,
    confidence_score: float | None,
    shadow_priority: str,
    action_line: str,
    body_summary: str,
    attachment_summaries: list[dict[str, Any]],
    rfc_message_id: str | None,
    in_reply_to: str | None,
    references: str | None,
    thread_key: str,
    commitments: list[Commitment],
    enable_commitments: bool,
    entity_resolution: Any | None,
    signal_quality: Any,
    fallback_used: bool,
    telegram_chat_id: str,
) -> AnalyticsResult:
    commitment_status_updates: list[CommitmentStatusUpdate] = []
    commitment_signal_preview: dict[str, object] | None = None
    email_row_id: int | None = None
    trust_result = None
    health_snapshot = None
    temporal_insights: list[TemporalState] = []
    aggregated_insights: list[Insight] = []
    insight_digest: InsightDigest | None = None

    if enable_commitments and from_email:
        if system_health.mode == OperationalMode.EMERGENCY_READ_ONLY:
            logger.error(
                "commitment_status_update_failed",
                email_id=message_id,
                sender=from_email,
                error="crm_unavailable",
            )
        else:
            try:
                pending_commitments = knowledge_db.fetch_pending_commitments_by_sender(
                    from_email=from_email
                )
                commitment_status_updates = evaluate_commitment_updates(
                    pending_commitments,
                    message_body=body_text or "",
                    message_received_at=received_at,
                    now=datetime.now(timezone.utc),
                )
                if commitment_status_updates:
                    saved = knowledge_db.update_commitment_statuses(
                        updates=commitment_status_updates
                    )
                    if not saved:
                        logger.error(
                            "commitment_status_update_failed",
                            email_id=message_id,
                            sender=from_email,
                            error="commitment_status_save_failed",
                        )
                        commitment_status_updates = []
                    else:
                        for update in commitment_status_updates:
                            logger.info(
                                "commitment_status_changed",
                                commitment_id=update.commitment_id,
                                old_status=update.old_status,
                                new_status=update.new_status,
                                reason=update.reason,
                            )
                            _emit_contract_event(
                                EventType.COMMITMENT_STATUS_CHANGED,
                                ts_utc=received_at.timestamp(),
                                account_id=account_email,
                                entity_id=(
                                    entity_resolution.entity_id
                                    if entity_resolution
                                    else None
                                ),
                                email_id=message_id,
                                payload={
                                    "commitment_id": update.commitment_id,
                                    "old_status": update.old_status,
                                    "new_status": update.new_status,
                                    "reason": update.reason,
                                    "deadline_iso": update.deadline_iso,
                                    "commitment_text": update.commitment_text,
                                    "from_email": from_email,
                                },
                            )
                            if update.new_status == "fulfilled":
                                logger.info(
                                    "commitment_fulfilled_detected",
                                    commitment_id=update.commitment_id,
                                    reason=update.reason,
                                )
                                event_emitter.emit(
                                    type="commitment_fulfilled",
                                    timestamp=received_at,
                                    email_id=message_id,
                                    payload={
                                        "commitment_id": update.commitment_id,
                                        "old_status": update.old_status,
                                        "new_status": update.new_status,
                                        "reason": update.reason,
                                        "deadline_iso": update.deadline_iso,
                                        "commitment_text": update.commitment_text,
                                    },
                                )
                            if update.new_status == "expired":
                                logger.info(
                                    "commitment_expired",
                                    commitment_id=update.commitment_id,
                                    reason=update.reason,
                                )
                                _emit_contract_event(
                                    EventType.COMMITMENT_EXPIRED,
                                    ts_utc=received_at.timestamp(),
                                    account_id=account_email,
                                    entity_id=(
                                        entity_resolution.entity_id
                                        if entity_resolution
                                        else None
                                    ),
                                    email_id=message_id,
                                    payload={
                                        "commitment_id": update.commitment_id,
                                        "old_status": update.old_status,
                                        "new_status": update.new_status,
                                        "reason": update.reason,
                                        "deadline_iso": update.deadline_iso,
                                        "commitment_text": update.commitment_text,
                                        "from_email": from_email,
                                    },
                                )
                                event_emitter.emit(
                                    type="commitment_expired",
                                    timestamp=received_at,
                                    email_id=message_id,
                                    payload={
                                        "commitment_id": update.commitment_id,
                                        "old_status": update.old_status,
                                        "new_status": update.new_status,
                                        "reason": update.reason,
                                        "deadline_iso": update.deadline_iso,
                                        "commitment_text": update.commitment_text,
                                    },
                                )
            except Exception as exc:  # pragma: no cover - defensive logging
                logger.error(
                    "commitment_status_update_failed",
                    email_id=message_id,
                    sender=from_email,
                    error=str(exc),
                )

    try:
        prompt_full = _read_llm_field(llm_result, "prompt_full", "") or ""
        response_full = (
            _read_llm_field(llm_result, "response_full", "")
            or _read_llm_field(llm_result, "llm_response", "")
            or ""
        )
        llm_model = _read_llm_field(llm_result, "llm_model", "") or ""
        decision_trace_writer.write(
            email_id=str(message_id),
            account_email=account_email,
            signal_entropy=signal_quality.entropy,
            signal_printable_ratio=signal_quality.printable_ratio,
            signal_quality_score=signal_quality.quality_score,
            signal_fallback_used=fallback_used,
            prompt_full=prompt_full,
            llm_provider=llm_provider or "unknown",
            llm_model=llm_model,
            response_full=response_full,
            confidence=confidence_score,
            priority=priority,
            action_line=action_line,
            shadow_priority=shadow_priority,
        )
        logger.info(
            "decision_traced",
            email_id=message_id,
            provider=llm_provider or "unknown",
            entropy=signal_quality.entropy,
            fallback_used=fallback_used,
            priority=priority,
            confidence=confidence_score or 0.0,
        )
    except Exception as exc:
        logger.error(
            "TRACE_WRITE_FAILED",
            email_id=message_id,
            error=str(exc),
        )

    try:
        if not _check_crm_available():
            change = system_health.update_component(
                "CRM",
                False,
                reason="CRM unavailable",
            )
            _notify_system_mode_change(
                change=change,
                chat_id=telegram_chat_id,
                account_email=account_email,
            )
        # message_id is the Storage emails.id of this email (start.py passes
        # ctx.email_id): update that row, never insert a second one (B24).
        email_row_id = knowledge_db.save_email(
            storage_email_id=message_id,
            account_email=account_email,
            from_email=from_email,
            subject=subject,
            received_at=received_at.isoformat(),
            priority=priority,
            priority_source=priority_source,
            original_priority=original_priority,
            priority_reason=priority_reason,
            shadow_priority=shadow_priority_to_persist,
            shadow_priority_reason=shadow_priority_reason_to_persist,
            shadow_action_line=shadow_action_line_to_persist,
            shadow_action_reason=shadow_action_reason_to_persist,
            confidence_score=confidence_score_to_persist,
            confidence_decision=confidence_decision_to_persist,
            proposed_action_type=proposed_action_type_to_persist,
            proposed_action_text=proposed_action_text_to_persist,
            proposed_action_confidence=proposed_action_confidence_to_persist,
            llm_provider=llm_provider,
            action_line=action_line,
            body_summary=body_summary,
            raw_body=body_text,
            rfc_message_id=rfc_message_id,
            in_reply_to=in_reply_to,
            references=references,
            thread_key=thread_key,
            attachment_summaries=[
                (a["filename"], a["summary"]) for a in attachment_summaries
            ],
        )
        if feature_flags.ENABLE_SHADOW_PERSISTENCE:
            logger.info(
                "shadow_persist_saved",
                email_id=message_id,
                account_email=account_email,
            )
        change = system_health.update_component("CRM", True)
        _notify_system_mode_change(
            change=change,
            chat_id=telegram_chat_id,
            account_email=account_email,
        )
        deadlock_mode = getattr(feature_flags, "ENABLE_DEADLOCK_DETECTION", "disabled")
        if deadlock_mode in {"shadow", "enabled"}:
            try:
                maybe_emit_deadlock(
                    knowledge_db=knowledge_db,
                    event_emitter=contract_event_emitter,
                    account_email=account_email,
                    thread_key=thread_key,
                    policy=get_deadlock_policy_config(),
                    now_ts=received_at.timestamp(),
                )
            except Exception as exc:  # pragma: no cover - defensive logging
                logger.error("deadlock_detection_failed", error=str(exc))
    except Exception as exc:
        change = system_health.update_component(
            "CRM",
            False,
            reason=str(exc) or "CRM write failed",
        )
        _notify_system_mode_change(
            change=change,
            chat_id=telegram_chat_id,
            account_email=account_email,
        )
        logger.error("knowledge_db_failed", error=str(exc))
        logger.error(
            "processing_error",
            stage="crm",
            email_id=message_id,
            error=str(exc),
        )

    if enable_commitments and commitments:
        if system_health.mode == OperationalMode.EMERGENCY_READ_ONLY:
            logger.error(
                "commitments_persist_failed",
                email_id=message_id,
                error="crm_unavailable",
            )
        elif email_row_id is None:
            logger.error(
                "commitments_persist_failed",
                email_id=message_id,
                error="missing_email_row_id",
            )
        else:
            try:
                saved = knowledge_db.save_commitments(
                    email_row_id=email_row_id,
                    commitments=commitments,
                )
            except Exception as exc:  # pragma: no cover - defensive logging
                logger.error(
                    "commitments_persist_failed",
                    email_id=message_id,
                    error=str(exc),
                )
            else:
                if saved:
                    logger.info(
                        "commitments_persisted",
                        email_id=message_id,
                        count=len(commitments),
                    )
                    for commitment in commitments:
                        try:
                            event_emitter.emit(
                                type="commitment_created",
                                timestamp=received_at,
                                entity_id=(
                                    entity_resolution.entity_id
                                    if entity_resolution
                                    else None
                                ),
                                email_id=message_id,
                                payload={
                                    "commitment_text": commitment.commitment_text,
                                    "deadline_iso": commitment.deadline_iso,
                                    "status": commitment.status,
                                    "source": commitment.source,
                                    "confidence": commitment.confidence,
                                },
                            )
                            _emit_contract_event(
                                EventType.COMMITMENT_CREATED,
                                ts_utc=received_at.timestamp(),
                                account_id=account_email,
                                entity_id=(
                                    entity_resolution.entity_id
                                    if entity_resolution
                                    else None
                                ),
                                email_id=message_id,
                                payload={
                                    "commitment_text": commitment.commitment_text,
                                    "deadline_iso": commitment.deadline_iso,
                                    "status": commitment.status,
                                    "source": commitment.source,
                                    "confidence": commitment.confidence,
                                    "from_email": from_email,
                                },
                            )
                        except Exception as exc:  # pragma: no cover - defensive logging
                            logger.error(
                                "commitment_event_failed",
                                email_id=message_id,
                                error=str(exc),
                            )
                else:
                    logger.error(
                        "commitments_persist_failed",
                        email_id=message_id,
                        error="commitments_save_failed",
                    )

    if enable_commitments and entity_resolution and from_email:
        try:
            stats = analytics.commitment_stats_by_sender(
                from_email=from_email,
                days=30,
            )
            metrics = CommitmentReliabilityMetrics(
                total_commitments=stats["total_commitments"],
                fulfilled_count=stats["fulfilled_count"],
                expired_count=stats["expired_count"],
                unknown_count=stats["unknown_count"],
            )
            signal = compute_commitment_reliability(metrics)
            previous_label = knowledge_db.upsert_entity_signal(
                entity_id=entity_resolution.entity_id,
                signal_type="commitment_reliability",
                score=signal.score,
                label=signal.label,
                computed_at=datetime.now(timezone.utc).isoformat(),
                sample_size=signal.sample_size,
            )
            logger.info(
                "entity_signal_computed",
                entity_id=entity_resolution.entity_id,
                signal_type="commitment_reliability",
                score=signal.score,
                label=signal.label,
                sample_size=signal.sample_size,
            )
            if previous_label and previous_label != signal.label:
                logger.info(
                    "entity_signal_changed",
                    entity_id=entity_resolution.entity_id,
                    signal_type="commitment_reliability",
                    old_label=previous_label,
                    new_label=signal.label,
                    score=signal.score,
                    sample_size=signal.sample_size,
                )
            if signal.sample_size > 0:
                commitment_signal_preview = {
                    "score": signal.score,
                    "label": signal.label,
                    "fulfilled_count": metrics.fulfilled_count,
                    "expired_count": metrics.expired_count,
                }
        except Exception as exc:  # pragma: no cover - defensive logging
            logger.error(
                "entity_signal_compute_failed",
                entity_id=entity_resolution.entity_id,
                signal_type="commitment_reliability",
                error=str(exc),
            )

    if entity_resolution:
        try:
            last_received = context_store.latest_interaction_event_time(
                entity_id=entity_resolution.entity_id,
                event_type="email_received",
            )
            if last_received and received_at > last_received:
                response_time_hours = (
                    received_at - last_received
                ).total_seconds() / 3600.0
                context_store.record_interaction_event(
                    entity_id=entity_resolution.entity_id,
                    event_type="response_time",
                    event_time=received_at,
                    metadata={
                        "response_time_hours": round(response_time_hours, 4),
                        "previous_received_at": last_received.isoformat(),
                    },
                )
            context_store.record_interaction_event(
                entity_id=entity_resolution.entity_id,
                event_type="email_received",
                event_time=received_at,
                metadata={
                    "email_id": message_id,
                    "from_email": from_email,
                    "subject": subject,
                },
            )
            baseline_value, _ = context_store.recompute_email_frequency(
                entity_id=entity_resolution.entity_id
            )
            logger.info(
                "baseline_updated",
                entity_id=entity_resolution.entity_id,
                metric="email_frequency",
                value=baseline_value,
            )
        except Exception as exc:  # pragma: no cover - defensive logging
            logger.error("context_layer_failed", error=str(exc))

    if entity_resolution and from_email:
        try:
            trust_result = trust_score_calculator.compute(
                entity_id=entity_resolution.entity_id,
                from_email=from_email,
            )
            trust_snapshot_writer.write(trust_result.snapshot)
            computed_at = (
                trust_result.snapshot.computed_at.isoformat()
                if trust_result.snapshot.computed_at
                else datetime.now(timezone.utc).isoformat()
            )
            logger.info(
                "trust_v2_computed",
                entity_id=entity_resolution.entity_id,
                trust_score=trust_result.snapshot.score,
                model_version=trust_result.snapshot.model_version,
                data_quality=trust_result.snapshot.data_quality,
                components={
                    "commitment": trust_result.components.commitment_reliability,
                    "response": trust_result.components.response_consistency,
                    "trend": trust_result.components.trend,
                },
                sample_size=trust_result.snapshot.sample_size,
                data_window_days=trust_result.data_window_days,
                computed_at=computed_at,
            )
            event_emitter.emit(
                type="trust_score_updated",
                timestamp=datetime.now(timezone.utc),
                entity_id=entity_resolution.entity_id,
                email_id=message_id,
                payload={
                    "trust_score": trust_result.snapshot.score,
                    "sample_size": trust_result.snapshot.sample_size,
                    "data_window_days": trust_result.data_window_days,
                    "model_version": trust_result.snapshot.model_version,
                    "data_quality": trust_result.snapshot.data_quality,
                    "computed_at": computed_at,
                    "components": {
                        "commitment": trust_result.components.commitment_reliability,
                        "response": trust_result.components.response_consistency,
                        "trend": trust_result.components.trend,
                    },
                },
            )
            _emit_contract_event(
                EventType.TRUST_SCORE_UPDATED,
                ts_utc=datetime.now(timezone.utc).timestamp(),
                account_id=account_email,
                entity_id=entity_resolution.entity_id,
                email_id=message_id,
                payload={
                    "trust_score": trust_result.snapshot.score,
                    "sample_size": trust_result.snapshot.sample_size,
                    "data_window_days": trust_result.data_window_days,
                    "model_version": trust_result.snapshot.model_version,
                    "data_quality": trust_result.snapshot.data_quality,
                    "computed_at": computed_at,
                    "components": {
                        "commitment": trust_result.components.commitment_reliability,
                        "response": trust_result.components.response_consistency,
                        "trend": trust_result.components.trend,
                    },
                },
            )
        except Exception as exc:  # pragma: no cover - defensive logging
            logger.error(
                "trust_score_compute_failed",
                entity_id=entity_resolution.entity_id,
                error=str(exc),
            )

    if entity_resolution and from_email and trust_result is not None:
        try:
            health_snapshot = relationship_health_calculator.compute(
                entity_id=entity_resolution.entity_id,
                from_email=from_email,
                trust_score_result=trust_result,
            )
            relationship_health_snapshot_writer.write(health_snapshot)
            logger.info(
                "relationship_health_computed",
                entity_id=entity_resolution.entity_id,
                health_score=health_snapshot.health_score,
                trust_score=health_snapshot.components_breakdown.get("trust_score"),
                commitments_expired_30d=health_snapshot.components_breakdown.get(
                    "commitments_expired_30d"
                ),
                response_time_delta=health_snapshot.components_breakdown.get(
                    "response_time_delta"
                ),
                trend=health_snapshot.components_breakdown.get("trend_delta"),
                data_window_days=health_snapshot.data_window_days,
            )
            event_emitter.emit(
                type="relationship_health_updated",
                timestamp=datetime.now(timezone.utc),
                entity_id=entity_resolution.entity_id,
                email_id=message_id,
                payload={
                    "health_score": health_snapshot.health_score,
                    "reason": health_snapshot.reason,
                    "components": health_snapshot.components_breakdown,
                    "data_window_days": health_snapshot.data_window_days,
                },
            )
            _emit_contract_event(
                EventType.RELATIONSHIP_HEALTH_UPDATED,
                ts_utc=datetime.now(timezone.utc).timestamp(),
                account_id=account_email,
                entity_id=entity_resolution.entity_id,
                email_id=message_id,
                payload={
                    "health_score": health_snapshot.health_score,
                    "reason": health_snapshot.reason,
                    "components": health_snapshot.components_breakdown,
                    "data_window_days": health_snapshot.data_window_days,
                },
            )
        except Exception as exc:  # pragma: no cover - defensive logging
            logger.error(
                "relationship_health_compute_failed",
                entity_id=entity_resolution.entity_id,
                error=str(exc),
            )
        else:
            try:
                anomalies = relationship_anomaly_detector.detect(
                    entity_id=entity_resolution.entity_id,
                    from_email=from_email,
                    trust_score_result=trust_result,
                    health_snapshot=health_snapshot,
                )
                if anomalies:
                    for anomaly in anomalies:
                        logger.info(
                            "relationship_anomaly_detected",
                            entity_id=anomaly.entity_id,
                            anomaly_type=anomaly.anomaly_type,
                            severity=anomaly.severity,
                            rhs_current=health_snapshot.health_score,
                            trust_score=trust_result.snapshot.score,
                            evidence=anomaly.evidence,
                        )
                else:
                    logger.info(
                        "relationship_anomaly_none",
                        entity_id=entity_resolution.entity_id,
                        rhs_current=health_snapshot.health_score,
                        trust_score=trust_result.snapshot.score,
                    )
            except Exception as exc:  # pragma: no cover - defensive logging
                logger.error(
                    "relationship_anomaly_detection_failed",
                    entity_id=entity_resolution.entity_id,
                    error=str(exc),
                )

    if entity_resolution:
        try:
            temporal_insights = temporal_reasoning_engine.evaluate(
                entity_id=entity_resolution.entity_id,
                from_email=from_email,
                now=datetime.now(timezone.utc),
            )
            if temporal_insights:
                logger.info(
                    "temporal_insights_detected",
                    entity_id=entity_resolution.entity_id,
                    insight_types=[state.state_type for state in temporal_insights],
                    severities=[state.severity for state in temporal_insights],
                )
        except Exception as exc:  # pragma: no cover - defensive logging
            logger.error(
                "temporal_insight_failed",
                entity_id=entity_resolution.entity_id,
                error=str(exc),
            )

    if entity_resolution:
        try:
            aggregated_insights = aggregate_insights(
                temporal_insights,
                trust_result.snapshot.score if trust_result else None,
                health_snapshot,
            )
            if aggregated_insights:
                logger.info(
                    "insights_aggregated",
                    entity_id=entity_resolution.entity_id,
                    insight_types=[insight.type for insight in aggregated_insights],
                    severities=[insight.severity for insight in aggregated_insights],
                )
        except Exception as exc:  # pragma: no cover - defensive logging
            logger.error(
                "insight_aggregation_failed",
                entity_id=entity_resolution.entity_id,
                error=str(exc),
            )

        try:
            insight_digest = build_insight_digest(
                aggregated_insights,
                trust_result.snapshot.score if trust_result else None,
                health_snapshot,
            )
            logger.info(
                "insight_digest_built",
                entity_id=entity_resolution.entity_id,
                status_label=insight_digest.status_label,
                headline=insight_digest.headline,
            )
        except Exception as exc:  # pragma: no cover - defensive logging
            logger.error(
                "insight_digest_failed",
                entity_id=entity_resolution.entity_id,
                error=str(exc),
            )

    return AnalyticsResult(
        email_row_id=email_row_id,
        commitment_status_updates=commitment_status_updates,
        commitment_signal_preview=commitment_signal_preview,
        trust_result=trust_result,
        health_snapshot=health_snapshot,
        temporal_insights=temporal_insights,
        aggregated_insights=aggregated_insights,
        insight_digest=insight_digest,
    )


def _render_notification(
    *,
    message_id: int,
    received_at: datetime,
    priority: str,
    from_email: str,
    from_name: str | None,
    subject: str,
    action_line: str,
    mail_type: str,
    body_summary: str,
    body_text: str,
    attachments: list[dict[str, Any]],
    llm_result: Any,
    signal_quality: Any,
    aggregated_insights: list[Insight],
    insight_digest: InsightDigest | None,
    telegram_chat_id: str,
    telegram_bot_token: str,
    account_email: str,
    attachment_summaries: list[dict[str, Any]],
    commitments: list[Commitment],
    relationship_profile: dict[str, Any] | None = None,
    interpretation: MessageInterpretation | None = None,
    enable_premium_clarity: bool = False,
    preview_hint: str | None = None,
) -> RenderResult:
    attachment_details = _build_attachment_details(attachments)
    attachment_summary = _build_attachment_summary(attachment_details)
    extracted_text_len = len(body_text or "")
    try:
        arbiter_result = apply_insight_arbiter(
            InsightArbiterInput(
                llm_summary=body_summary,
                extracted_text_len=extracted_text_len,
                attachment_details=attachment_details,
                commitments=commitments,
                email_id=message_id,
            )
        )
    except Exception as exc:  # pragma: no cover - safety net
        logger.error(
            "[INSIGHT-ARBITER] failed",
            email_id=message_id,
            error=str(exc),
        )
    else:
        body_summary = arbiter_result.summary
    build_context = TelegramBuildContext(
        email_id=message_id,
        received_at=received_at,
        priority=priority,
        from_email=from_email,
        subject=subject,
        action_line=action_line,
        mail_type=mail_type or "",
        body_summary=body_summary,
        body_text=body_text or "",
        attachment_summary=attachment_summary,
        attachment_details=attachment_details,
        attachment_files=attachments,
        attachments_count=len(attachments),
        extracted_text_len=extracted_text_len,
        llm_failed=bool(_read_llm_field(llm_result, "failed", False))
        or bool(_read_llm_field(llm_result, "error", False)),
        signal_invalid=not signal_quality.is_usable,
        insights=aggregated_insights,
        insight_digest=insight_digest,
        commitments_present=bool(commitments),
        relationship_profile=relationship_profile,
        interpretation=interpretation,
        preview_hint=preview_hint,
        metadata={
            "chat_id": telegram_chat_id,
            "bot_token": telegram_bot_token,
            "account_email": account_email,
            "action_line": (
                interpretation.action if interpretation is not None else action_line
            ),
            "body_summary": body_summary,
            "attachment_summaries": attachment_summaries,
        },
    )
    payload, render_mode, payload_invalid = build_telegram_payload(build_context)
    return RenderResult(
        payload=payload,
        render_mode=render_mode,
        payload_invalid=payload_invalid,
        attachment_details=attachment_details,
        attachment_summary=attachment_summary,
        extracted_text_len=extracted_text_len,
        body_summary=body_summary,
        premium_clarity_enabled=enable_premium_clarity,
    )


def process_message(
    *,
    account_email: str,
    message_id: int,
    from_email: str,
    from_name: str | None = None,
    subject: str,
    received_at: datetime,
    body_text: str,
    attachments: list[dict[str, Any]],
    telegram_chat_id: str,
    telegram_bot_token: str = "",
    rfc_message_id: str | None = None,
    in_reply_to: str | None = None,
    references: str | None = None,
    delivery_guard: Any = None,
    max_delivery: MaxDelivery | None = None,
) -> None:
    """
    delivery_guard: optional pipeline.delivery_guard.EmailDeliveryGuard; when
    given, the Telegram POST happens only under its reservation and the caller
    settles the email by guard.outcome.

    Главный pipeline:
    PARSE в†’ LLM в†’ (SAVE TO DB) в†’ TELEGRAM

    NOTE: Поведение Telegram и LLM НЕ МЕНЯЕМ
    """

    anchor_received_at: datetime | None = received_at
    if received_at is None:
        logger.warning("received_at_missing_fallback", email_id=message_id)
        received_at = datetime.now(timezone.utc)
        anchor_received_at = None
    configure_processor_locale(_resolve_outbound_ui_locale())

    span = processing_span_recorder.start(account_id=account_email, email_id=message_id)
    processing_started_at = time.monotonic()
    outcome = "ok"
    error_code = ""
    llm_provider_for_span: str | None = None
    llm_model_for_span: str | None = None
    llm_latency_ms: int | None = None
    llm_quality_score: float | None = None
    llm_used = False
    health_snapshot_payload: dict[str, Any] | None = None
    fallback_used = False
    telegram_delivered = False
    delivery_mode_for_span = ""
    elapsed_to_first_send_seconds = 0.0
    edit_applied = False
    parse_timer_start = time.perf_counter()

    try:
        try:
            system_snapshotter.maybe_log()
        except Exception as exc:  # pragma: no cover - defensive logging
            logger.error("system_health_snapshot_failed", error=str(exc))
        policy_inputs = _collect_policy_inputs()

        # ---------- Stage PARSE (Commitment Tracker) ----------
        # Lengths and counts only: raw subjects/senders never go to the log.
        logger.info(
            "email_received",
            email_id=message_id,
            account=account_email,
            subject_len=len(subject or ""),
            body_len=len(body_text or ""),
            attachments=len(attachments or []),
            received_at=received_at.isoformat(),
        )
        thread_key = compute_thread_key(
            account_email=account_email,
            rfc_message_id=rfc_message_id,
            in_reply_to=in_reply_to,
            references=references,
            subject=subject,
            from_email=from_email,
        )
        mail_type: str | None = None
        mail_type_reasons: list[str] = []
        hierarchy_enabled = getattr(
            feature_flags, "ENABLE_HIERARCHICAL_MAIL_TYPES", False
        )
        mail_type_attachments = [
            MailTypeAttachment(
                filename=attachment.get("filename"),
                content_type=attachment.get("content_type")
                or attachment.get("type")
                or "",
            )
            for attachment in attachments or []
        ]
        try:
            mail_type, mail_type_reasons = MailTypeClassifier.classify_detailed(
                subject=subject,
                body=body_text or "",
                attachments=mail_type_attachments,
                enable_hierarchy=hierarchy_enabled,
            )
        except Exception as exc:  # pragma: no cover - defensive logging
            logger.error(
                "mail_type_classification_failed",
                email_id=message_id,
                error=str(exc),
            )
            mail_type = MailTypeClassifier.classify(
                subject=subject,
                body=body_text or "",
                attachments=mail_type_attachments,
            )
            mail_type_reasons = ["mt.base=fallback"]
        if mail_type:
            logger.info(
                "mail_type_classified",
                email_id=message_id,
                mail_type=mail_type,
                reason_codes=mail_type_reasons,
                hierarchy_enabled=hierarchy_enabled,
            )
        commitments: list[Commitment] = []
        enable_commitments = getattr(feature_flags, "ENABLE_COMMITMENT_TRACKER", False)
        if enable_commitments:
            try:
                commitments = detect_commitments(body_text or "")
                if commitments:
                    logger.info(
                        "commitment_detected",
                        email_id=message_id,
                        account=account_email,
                        sender=from_email,
                        count=len(commitments),
                        has_deadlines=any(c.deadline_iso for c in commitments),
                    )
            except Exception as exc:  # pragma: no cover - defensive logging
                logger.error(
                    "commitment_detection_failed",
                    email_id=message_id,
                    error=str(exc),
                )

        try:
            event_emitter.emit(
                type="email_received",
                timestamp=received_at,
                email_id=message_id,
                payload={
                    "account_email": account_email,
                    "from_email": from_email,
                    "subject": subject,
                    "mail_type": mail_type,
                    "mail_type_reasons": mail_type_reasons,
                },
            )
        except Exception as exc:  # pragma: no cover - defensive logging
            logger.error("event_emit_failed", error=str(exc))

        span.record_stage(
            "parse", int((time.perf_counter() - parse_timer_start) * 1000)
        )

        # ---------- Stage LLM ----------
        llm_context = _build_context(
            message_id=message_id,
            from_email=from_email,
            from_name=from_name,
            subject=subject,
            received_at=received_at,
            body_text=body_text or "",
        )
        entity_resolution = llm_context.entity_resolution
        signal_quality = llm_context.signal_quality
        llm_quality_score = signal_quality.quality_score
        contract_event_entity_id = (
            entity_resolution.entity_id if entity_resolution else None
        )
        contract_event_payload = {
            "from_email": from_email,
            "subject": subject,
            "attachments_count": len(attachments),
            "body_chars": len(body_text or ""),
            "word_count": len(re.findall(r"\b\w+\b", body_text or "")),
            "occurred_at_utc": received_at.timestamp(),
            "thread_key": thread_key,
        }
        for attachment in attachments:
            _emit_contract_event(
                EventType.ATTACHMENT_EXTRACTED,
                ts_utc=received_at.timestamp(),
                account_id=account_email,
                entity_id=entity_resolution.entity_id if entity_resolution else None,
                email_id=message_id,
                payload={
                    "filename": attachment.get("filename"),
                    "content_type": attachment.get("content_type")
                    or attachment.get("type"),
                    "size_bytes": _attachment_size_bytes(attachment),
                    "text_length": _attachment_text_length(attachment),
                },
            )
        llm_body_text = llm_context.llm_body_text
        fallback_used = llm_context.fallback_used

        importance = heuristic_importance(
            subject=subject,
            body_text=body_text or "",
            from_email=from_email,
            attachments=attachments,
        )
        try:
            record_importance_score(
                db_path=DB_PATH,
                account_email=account_email,
                email_id=message_id,
                score=importance.score,
                occurred_at=received_at,
            )
        except Exception as exc:  # pragma: no cover - defensive logging
            logger.error(
                "importance_score_store_failed", email_id=message_id, error=str(exc)
            )

        # Root cause: anchor budget percentile window to received_at for deterministic tests.
        use_llm_candidate = False
        prior_history_count: int | None = None
        force_llm_always = False
        try:
            usage_config = get_budget_usage_config()
            force_llm_always = bool(getattr(usage_config, "force_llm_always", False))
            percentile_result = is_top_percentile(
                db_path=DB_PATH,
                account_email=account_email,
                current_score=importance.score,
                percentile_threshold=usage_config.llm_percentile_threshold,
                window_days=usage_config.window_days,
                anchor_ts_utc=(
                    anchor_received_at.timestamp() if anchor_received_at else None
                ),
                received_at=anchor_received_at,
            )
            prior_history_count = _count_recent_importance_history(
                account_email=account_email,
                received_at=received_at,
                window_days=usage_config.window_days,
                current_email_id=message_id,
            )
            has_insufficient_history = (
                prior_history_count is not None and prior_history_count < 3
            )
            if not percentile_result.anchored:
                logger.warning(
                    "importance_score_anchor_missing",
                    email_id=message_id,
                )
            use_llm_candidate = percentile_result.is_top
            if has_insufficient_history and not percentile_result.is_top:
                use_llm_candidate = True
                logger.info(
                    "llm_cold_start_percentile_allow",
                    email_id=message_id,
                    account_email=account_email,
                    prior_history_count=prior_history_count,
                    anchored=percentile_result.anchored,
                )
        except Exception as exc:  # pragma: no cover - defensive logging
            logger.error("importance_score_percentile_failed", error=str(exc))
        can_use_llm, budget_gate_allow, llm_budget_override = (
            _resolve_llm_budget_access(
                account_email=account_email,
                use_llm_candidate=use_llm_candidate,
                force_llm_always=force_llm_always,
                email_id=message_id,
            )
        )
        if use_llm_candidate and not can_use_llm:
            _emit_contract_event(
                EventType.GATE_FLIPPED,
                ts_utc=received_at.timestamp(),
                account_id=account_email,
                entity_id=contract_event_entity_id,
                email_id=message_id,
                payload={
                    "feature_name": "clarity_formatter",
                    "old_mode": "premium",
                    "new_mode": "basic",
                },
            )
            _emit_contract_event(
                EventType.GATE_FLIPPED,
                ts_utc=received_at.timestamp(),
                account_id=account_email,
                entity_id=contract_event_entity_id,
                email_id=message_id,
                payload={
                    "feature_name": "trust_bootstrap",
                    "old_mode": "premium",
                    "new_mode": "basic",
                },
            )
        anchor_ts_utc = received_at.timestamp()
        attention_signals: dict[str, bool] = {
            "TOP_PERCENTILE_CANDIDATE": use_llm_candidate,
        }
        if use_llm_candidate:
            attention_signals["BUDGET_GATE_ALLOW"] = budget_gate_allow
            if llm_budget_override:
                attention_signals["LLM_FORCE_ALWAYS"] = True
        attention_signals_evaluated = sorted(attention_signals.keys())
        attention_signals_fired = sorted(
            [key for key, fired in attention_signals.items() if fired]
        )
        attention_trace = DecisionTraceV1(
            decision_key=compute_decision_key(
                account_id=account_email,
                email_id=message_id,
                decision_kind="ATTENTION_GATE",
                anchor_ts_utc=anchor_ts_utc,
            ),
            decision_kind="ATTENTION_GATE",
            anchor_ts_utc=anchor_ts_utc,
            signals_evaluated=attention_signals_evaluated,
            signals_fired=attention_signals_fired,
            evidence={
                "matched": len(attention_signals_fired),
                "total": len(attention_signals_evaluated),
            },
            model_fingerprint=compute_model_fingerprint(
                {
                    "usage_config": get_budget_usage_config(),
                    "gate_config": get_budget_gate_config(),
                }
            ),
            explain_codes=attention_signals_fired,
        )
        attention_trace = sanitize_trace(attention_trace)
        _emit_decision_trace(
            attention_trace,
            account_id=account_email,
            entity_id=contract_event_entity_id,
            email_id=message_id,
            ts_utc=anchor_ts_utc,
        )

        snapshot_priority, snapshot_priority_source = _load_priority_snapshot(
            message_id
        )
        priority_locked_by_user = (
            snapshot_priority_source == "user_override"
            and snapshot_priority is not None
        )

        if priority_locked_by_user:
            heuristic_priority = snapshot_priority or "🔵"
            priority_v2_result = None
            logger.info(
                "priority_user_override_locked",
                email_id=message_id,
                priority=heuristic_priority,
            )
        else:
            priority_v2_result = _compute_heuristic_priority(
                subject=subject,
                body_text=body_text or "",
                from_email=from_email,
                mail_type=mail_type,
                received_at=received_at,
                commitments=commitments,
                attachments=attachments,
            )
            heuristic_priority = (
                priority_v2_result.priority if priority_v2_result else "🔵"
            )
        if priority_v2_result:
            priority_body_text = _build_priority_signal_text(
                body_text or "", attachments
            )
            priority_signals = priority_engine_v2.evaluate_signals(
                subject=subject,
                body_text=priority_body_text,
                from_email=from_email,
                mail_type=mail_type or "",
                received_at=received_at,
                commitments=commitments,
            )
            priority_signals_evaluated = sorted(priority_signals.keys())
            priority_signals_fired = sorted(
                [key for key, fired in priority_signals.items() if fired]
            )
            priority_trace = DecisionTraceV1(
                decision_key=compute_decision_key(
                    account_id=account_email,
                    email_id=message_id,
                    decision_kind="PRIORITY_HEURISTIC",
                    anchor_ts_utc=anchor_ts_utc,
                ),
                decision_kind="PRIORITY_HEURISTIC",
                anchor_ts_utc=anchor_ts_utc,
                signals_evaluated=priority_signals_evaluated,
                signals_fired=priority_signals_fired,
                evidence={
                    "matched": len(priority_signals_fired),
                    "total": len(priority_signals_evaluated),
                },
                model_fingerprint=priority_engine_v2.model_fingerprint(),
                explain_codes=priority_engine_v2.explain_codes(priority_v2_result),
            )
            priority_trace = sanitize_trace(priority_trace)
            _emit_decision_trace(
                priority_trace,
                account_id=account_email,
                entity_id=contract_event_entity_id,
                email_id=message_id,
                ts_utc=anchor_ts_utc,
            )

        llm_result = None
        input_chars = _estimate_input_chars(llm_body_text, attachments, subject)
        llm_queue_cfg = get_llm_queue_config()
        llm_queue_path_enabled = (
            llm_queue_cfg.llm_request_queue_enabled
            and llm_queue_cfg.max_concurrent_llm_calls == 1
            and run_llm_stage is _ORIGINAL_RUN_LLM_STAGE
        )
        llm_was_queued = False
        llm_called_direct = False
        llm_stage_disabled = False
        if use_llm_candidate and can_use_llm:
            llm_start = time.perf_counter()
            try:
                llm_ctx = SimpleNamespace(
                    account_email=account_email,
                    email_id=message_id,
                    from_email=from_email,
                    subject=subject,
                    body_text=llm_body_text,
                    attachments_text=[
                        str(item.get("text") or "") for item in attachments
                    ],
                    llm_result=None,
                )
                llm_result = run_llm_stage(
                    subject=subject,
                    from_email=from_email,
                    body_text=llm_body_text,
                    attachments=attachments,
                    ctx=llm_ctx,
                )
                if not llm_result:
                    raise RuntimeError("LLM stage returned empty result")
                llm_used = True
                llm_called_direct = True
            except LLMStageDisabled as disabled:
                # AI is intentionally off (not wired / not configured): the
                # heuristic result is the normal path, not a failure, so no
                # processing_error, no DEGRADED_NO_LLM and nothing queued.
                # system_health logs the change to "off" (once); a mode change
                # out of a stale degraded state is not announced in Telegram,
                # since "capabilities restored" would be untrue with AI off.
                llm_stage_disabled = True
                system_health.disable_component("LLM", reason=disabled.reason)
                llm_result = _build_heuristic_llm_result(
                    subject=subject,
                    body_text=body_text or "",
                    priority=heuristic_priority,
                    attachments=attachments,
                )
            except Exception as exc:
                change = system_health.update_component(
                    "LLM",
                    False,
                    reason=str(exc) or "LLM stage failed",
                )
                _notify_system_mode_change(
                    change=change,
                    chat_id=telegram_chat_id,
                    account_email=account_email,
                )
                logger.error(
                    "processing_error",
                    stage="llm",
                    email_id=message_id,
                    error=str(exc),
                )
                llm_result = _build_heuristic_llm_result(
                    subject=subject,
                    body_text=body_text or "",
                    priority=heuristic_priority,
                    attachments=attachments,
                )
                fallback_used = True
                if llm_queue_path_enabled:
                    _ensure_llm_worker()
                    request = LLMRequest(
                        account_email=account_email,
                        email_id=message_id,
                        subject=subject,
                        from_email=from_email,
                        body_text=llm_body_text,
                        attachments=attachments,
                        received_at=received_at,
                        input_chars=input_chars,
                    )
                    queued = _enqueue_llm_request_with_retry(
                        request,
                        email_id=message_id,
                    )
                    llm_was_queued = queued
            llm_latency_ms = int((time.perf_counter() - llm_start) * 1000)
            span.record_stage("llm", llm_latency_ms)
        else:
            llm_result = _build_heuristic_llm_result(
                subject=subject,
                body_text=body_text or "",
                priority=heuristic_priority,
                attachments=attachments,
            )
            llm_latency_ms = 0
            span.record_stage("llm", llm_latency_ms)

        llm_gate_signals = {
            "LLM_CANDIDATE": use_llm_candidate,
            "LLM_BUDGET_OK": can_use_llm,
            "LLM_FORCE_ALWAYS": llm_budget_override,
            "LLM_QUEUE_ENABLED": llm_queue_path_enabled,
            "LLM_QUEUED": llm_was_queued,
            "LLM_CALLED_DIRECT": llm_called_direct,
            "LLM_STAGE_DISABLED": llm_stage_disabled,
        }
        llm_gate_signals_evaluated = sorted(llm_gate_signals.keys())
        llm_gate_signals_fired = sorted(
            [key for key, fired in llm_gate_signals.items() if fired]
        )
        llm_gate_trace = DecisionTraceV1(
            decision_key=compute_decision_key(
                account_id=account_email,
                email_id=message_id,
                decision_kind="LLM_GATE",
                anchor_ts_utc=anchor_ts_utc,
            ),
            decision_kind="LLM_GATE",
            anchor_ts_utc=anchor_ts_utc,
            signals_evaluated=llm_gate_signals_evaluated,
            signals_fired=llm_gate_signals_fired,
            evidence={
                "matched": len(llm_gate_signals_fired),
                "total": len(llm_gate_signals_evaluated),
            },
            model_fingerprint=compute_model_fingerprint(
                {
                    "llm_queue_config": get_llm_queue_config(),
                }
            ),
            explain_codes=llm_gate_signals_fired,
        )
        llm_gate_trace = sanitize_trace(llm_gate_trace)
        _emit_decision_trace(
            llm_gate_trace,
            account_id=account_email,
            entity_id=contract_event_entity_id,
            email_id=message_id,
            ts_utc=anchor_ts_utc,
        )

        if not llm_result:
            change = system_health.update_component(
                "LLM",
                False,
                reason="LLM returned empty result",
            )
            _notify_system_mode_change(
                change=change,
                chat_id=telegram_chat_id,
                account_email=account_email,
            )
            logger.warning("llm_empty_result", email_id=message_id)
            outcome = "partial"
            error_code = "llm_empty"
            try:
                _emit_contract_event(
                    EventType.EMAIL_RECEIVED,
                    ts_utc=received_at.timestamp(),
                    account_id=account_email,
                    entity_id=contract_event_entity_id,
                    email_id=message_id,
                    payload={**contract_event_payload, "engine": "llm"},
                )
            except Exception as exc:  # pragma: no cover - defensive logging
                logger.error("contract_event_emit_failed", error=str(exc))
            return
        if llm_used:
            change = system_health.update_component("LLM", True)
            _notify_system_mode_change(
                change=change,
                chat_id=telegram_chat_id,
                account_email=account_email,
            )
        if fallback_used and outcome == "ok":
            outcome = "fallback"

        llm_result = _normalize_llm_result(llm_result)

        if priority_locked_by_user:
            priority = snapshot_priority or heuristic_priority
            priority_source = "user_override"
        else:
            priority = llm_result.priority or heuristic_priority
            priority_source = "auto"
        original_priority: str | None = None
        priority_reason: str | None = None
        action_line = llm_result.action_line
        body_summary = llm_result.body_summary
        attachment_summaries = llm_result.attachment_summaries
        fact_body_text = _main_body_for_facts(body_text)
        fact_text = " ".join(
            part
            for part in (
                subject,
                body_summary,
                fact_body_text,
                " ".join(
                    str(attachment.get("text") or "") for attachment in attachments
                ),
            )
            if part
        )
        message_facts = _collect_message_facts(
            subject=subject,
            body_text=" ".join(part for part in (body_summary, fact_body_text) if part),
            attachments=attachments,
            mail_type=mail_type or "",
        )
        message_facts = _validate_message_facts(message_facts, evidence_text=fact_text)
        message_facts = _score_message_facts(
            message_facts,
            evidence_text=fact_text,
            attachment_text=" ".join(
                str(attachment.get("text") or "") for attachment in attachments
            ),
        )
        message_facts = _consistency_check_message_facts(
            message_facts,
            evidence_text=fact_text,
            attachment_text=" ".join(
                str(attachment.get("text") or "") for attachment in attachments
            ),
        )
        context = _detect_conversation_context(
            subject=subject,
            body_text=" ".join(part for part in (body_summary, body_text) if part),
            message_facts=message_facts,
        )
        decision = _build_message_decision(
            priority=priority,
            action_line=action_line,
            summary=body_summary,
            message_facts=message_facts,
            account_id=account_email,
            sender_email=from_email,
            subject=subject,
            body_text=body_text,
            attachments=attachments,
            context=context,
            priority_locked_by_user=priority_locked_by_user,
        )
        duplicate_event: dict[str, Any] | None = None
        document_id = ""
        relationship_profile: dict[str, Any] | None = None
        should_check_document_identity = bool(
            decision.doc_kind == "invoice"
            or decision.facts.get("doc_number")
            or decision.facts.get("amount")
        )
        if should_check_document_identity:
            document_id = _build_document_identity(
                message_facts=decision.facts,
                sender_email=from_email,
                subject=subject,
            )
            duplicate_event = _find_duplicate_document_event(
                account_email=account_email,
                document_id=document_id,
                current_email_id=message_id,
            )
            if duplicate_event and decision.context != "NEW_MESSAGE":
                action_line = _soften_duplicate_action(decision.action)
                logger.info(
                    "document_duplicate_detected",
                    email_id=message_id,
                    duplicate_email_id=duplicate_event.get("email_id"),
                    document_id=document_id,
                )
            else:
                action_line = decision.action
            event_emitter.emit(
                type="document_identity_seen",
                timestamp=received_at,
                email_id=message_id,
                payload={
                    "account_email": account_email,
                    "document_id": document_id,
                    "status": (
                        "DOCUMENT_DUPLICATE" if duplicate_event else "DOCUMENT_NEW"
                    ),
                    "doc_number": decision.facts.get("doc_number"),
                    "amount": decision.facts.get("amount"),
                    "sender_email": from_email,
                    "subject": subject,
                    "context": decision.context,
                    "duplicate_of_email_id": (
                        duplicate_event.get("email_id") if duplicate_event else None
                    ),
                },
            )
        else:
            action_line = decision.action

        interpretation: MessageInterpretation | None = None

        relationship_profile = _build_sender_relationship_profile(
            analytics=analytics,
            account_email=account_email,
            sender_email=from_email,
        )
        if relationship_profile is not None:
            has_doc_context = decision.doc_kind in {"invoice", "contract"}
            if not has_doc_context:
                relationship_profile = None
        body_summary = decision.summary
        llm_provider: str | None = None
        if hasattr(llm_result, "llm_provider"):
            llm_provider = getattr(llm_result, "llm_provider")
        elif isinstance(llm_result, dict):
            llm_provider = llm_result.get("llm_provider")
        llm_provider_for_span = llm_provider

        if llm_used:
            tokens_used = _extract_llm_tokens(llm_result)
            budget_consumer.on_llm_call(
                account_email=account_email,
                tokens_used=tokens_used,
                input_chars=input_chars,
                model=llm_provider or "gigachat",
                success=True,
            )

        # ---------- Shadow Priority (read-only, dry run) ----------
        priority_v2_result = None
        priority_v2_enabled = (
            bool(getattr(feature_flags, "ENABLE_PRIORITY_V2", False))
            and not priority_locked_by_user
        )
        if priority_v2_enabled:
            try:
                priority_body_text = _build_priority_signal_text(
                    body_text or "", attachments
                )
                priority_v2_result = priority_engine_v2.compute(
                    subject=subject,
                    body_text=priority_body_text,
                    from_email=from_email,
                    mail_type=mail_type or "",
                    received_at=received_at,
                    commitments=commitments,
                )
                logger.info(
                    "priority_v2_computed",
                    email_id=message_id,
                    score=priority_v2_result.score,
                    priority=priority_v2_result.priority,
                    reasons=priority_v2_result.reason_codes[:5],
                    model_version=priority_v2_result.model_version,
                )
            except Exception as exc:  # pragma: no cover - defensive logging
                logger.error("priority_v2_failed", error=str(exc))
                priority_v2_result = None

        if priority_locked_by_user:
            shadow_priority = priority
            shadow_reason = "user_override_lock"
        else:
            shadow_priority, shadow_reason = shadow_priority_engine.compute(
                llm_priority=priority,
                from_email=from_email,
            )
            if priority_v2_result and _is_shadow_higher(
                priority_v2_result.priority,
                shadow_priority,
            ):
                shadow_priority = priority_v2_result.priority
                shadow_reason = "Priority v2: " + ", ".join(
                    priority_v2_result.reason_codes[:5]
                )
        if shadow_priority != priority:
            logger.info(
                "shadow_priority_computed",
                from_email=from_email or "",
                current_priority=priority,
                shadow_priority=shadow_priority,
                reason=shadow_reason or "",
            )

        priority_engine_label = (
            "user_override"
            if priority_locked_by_user
            else ("priority_v2_shadow" if priority_v2_result else "llm")
        )

        # ---------- Stage 1.4: AUTO PRIORITY (feature-flagged + runtime) ----------
        confidence_score: float | None = None
        confidence_decision: str | None = None
        llm_priority_for_confidence = priority
        should_score_confidence = _is_shadow_higher(shadow_priority, priority) and (
            feature_flags.ENABLE_AUTO_PRIORITY or feature_flags.ENABLE_AUTO_ACTIONS
        )
        if should_score_confidence:
            confidence_score = priority_confidence_engine.score(
                llm_priority=priority,
                shadow_priority=shadow_priority,
                sender_stats=_lookup_sender_stats(from_email),
                recent_history=_recent_history(from_email),
            )

        policy_decision = _evaluate_policy(policy_inputs)
        auto_priority_outcome = AutoPriorityOutcome(
            final_priority=priority,
            original_priority=None,
            priority_reason=None,
            confidence_score=confidence_score,
            confidence_decision=None,
            gate_decision=None,
            applied=False,
            skipped_reason=None,
        )
        if not priority_locked_by_user and policy_decision.allow_auto_priority:
            try:
                auto_priority_outcome = auto_priority_engine.evaluate(
                    llm_priority=priority,
                    shadow_priority=shadow_priority,
                    shadow_reason=shadow_reason,
                    confidence_score=confidence_score,
                )
            except Exception as exc:  # pragma: no cover - defensive logging
                logger.error("auto_priority_error", error=str(exc))
        elif priority_locked_by_user:
            auto_priority_outcome = AutoPriorityOutcome(
                final_priority=priority,
                original_priority=None,
                priority_reason=None,
                confidence_score=confidence_score,
                confidence_decision=None,
                gate_decision=None,
                applied=False,
                skipped_reason="user_override_locked",
            )
            logger.info(
                "auto_priority_skipped",
                reason="user_override_locked",
                email_id=message_id,
                system_mode=policy_decision.mode.value,
            )
        elif feature_flags.ENABLE_AUTO_PRIORITY:
            auto_priority_outcome = AutoPriorityOutcome(
                final_priority=priority,
                original_priority=None,
                priority_reason=None,
                confidence_score=confidence_score,
                confidence_decision=None,
                gate_decision=None,
                applied=False,
                skipped_reason="policy_denied",
            )
            logger.info(
                "auto_priority_skipped",
                reason="policy_denied",
                email_id=message_id,
                system_mode=policy_decision.mode.value,
            )

        if auto_priority_outcome.applied:
            original_priority = auto_priority_outcome.original_priority
            priority = auto_priority_outcome.final_priority
            priority_reason = auto_priority_outcome.priority_reason
            confidence_decision = auto_priority_outcome.confidence_decision
            priority_engine_label = "priority_v2_auto"
        elif auto_priority_outcome.confidence_decision:
            confidence_decision = auto_priority_outcome.confidence_decision

        if not priority_locked_by_user:
            sender_memory_priority = _apply_sender_memory_to_priority(
                priority=priority,
                sender_email=from_email,
                account_email=account_email,
                mail_type=mail_type,
                priority_v2_result=priority_v2_result,
                email_id=message_id,
            )
            if sender_memory_priority != priority:
                original_priority = original_priority or priority
                priority = sender_memory_priority
                priority_source = "sender_memory"
                priority_engine_label = "sender_memory"
                if not priority_reason:
                    priority_reason = "Sender correction memory"
            else:
                priority = sender_memory_priority

        issuer_profile = build_issuer_profile(
            sender_email=from_email,
            subject=subject,
            body_text=" ".join(
                part for part in (body_summary, body_text) if str(part or "").strip()
            ),
            attachment_names=[
                str(attachment.get("filename") or "").strip()
                for attachment in attachments
            ],
            attachment_text=" ".join(
                str(attachment.get("text") or "")[:240] for attachment in attachments
            ),
            message_facts=decision.facts,
        )
        interpretation = _build_message_interpretation(
            email_id=message_id,
            sender_email=from_email,
            message_facts=decision.facts,
            decision=decision,
            document_id=document_id or None,
            action=action_line,
            priority=priority,
            issuer_profile=issuer_profile,
        )
        _emit_contract_event(
            EventType.MESSAGE_INTERPRETATION,
            ts_utc=received_at.timestamp(),
            account_id=account_email,
            entity_id=contract_event_entity_id,
            email_id=message_id,
            payload={
                "sender_email": interpretation.sender_email,
                "doc_kind": interpretation.doc_kind,
                "amount": interpretation.amount,
                "due_date": interpretation.due_date,
                "priority": interpretation.priority,
                "action": interpretation.action,
                "confidence": interpretation.confidence,
                "context": interpretation.context,
                "document_id": interpretation.document_id,
                "template_id": interpretation.template_id,
                "issuer_key": interpretation.issuer_key,
                "issuer_label": interpretation.issuer_label,
                "issuer_domain": interpretation.issuer_domain,
                "issuer_tax_id": interpretation.issuer_tax_id,
            },
        )

        if policy_decision.allow_auto_priority and should_score_confidence:
            logger.info(
                "auto_priority_confidence_scored",
                llm_priority=llm_priority_for_confidence,
                shadow_priority=shadow_priority,
                confidence=confidence_score or 0.0,
                threshold=AutoPriorityGates.MIN_CONFIDENCE,
                decision=confidence_decision or "SKIPPED",
            )

        logger.info(
            "auto_priority_summary",
            enabled=auto_priority_outcome.applied,
            applied=auto_priority_outcome.applied,
            llm_priority=llm_priority_for_confidence,
            shadow_priority=shadow_priority,
            final_priority=priority,
            confidence=confidence_score or 0.0,
        )

        logger.info(
            "llm_decision",
            email_id=message_id,
            llm_provider=llm_provider or "unknown",
            priority_llm=llm_result.priority,
            priority_shadow=shadow_priority,
            final_priority=priority,
            confidence=confidence_score or 0.0,
            action_line=action_line,
            latency_ms=llm_latency_ms,
        )

        try:
            _emit_contract_event(
                EventType.EMAIL_RECEIVED,
                ts_utc=received_at.timestamp(),
                account_id=account_email,
                entity_id=contract_event_entity_id,
                email_id=message_id,
                payload={**contract_event_payload, "engine": priority_engine_label},
            )
        except Exception as exc:  # pragma: no cover - defensive logging
            logger.error("contract_event_emit_failed", error=str(exc))

        if policy_decision.allow_auto_priority or feature_flags.ENABLE_AUTO_PRIORITY:
            logger.info(
                "auto_priority_evaluated",
                email_id=message_id,
                enabled=auto_priority_outcome.applied,
                original_priority=original_priority or llm_result.priority,
                final_priority=priority,
                reason=priority_reason or "",
                skipped_reason=auto_priority_outcome.skipped_reason or "",
            )

        # ---------- Shadow Action (read-only, dry run) ----------
        shadow_tasks = shadow_action_engine.compute(
            account_email=account_email,
            from_email=from_email,
        )
        shadow_action_line: str | None = None
        shadow_action_reason: str | None = None
        if shadow_tasks:
            shadow_action_line, shadow_action_reason = shadow_tasks[0]
        for task, reason in shadow_tasks:
            logger.info(
                "shadow_action_candidate",
                from_email=from_email or "",
                task=task or "",
                reason=reason or "",
            )

        shadow_priority_to_persist: str | None = None
        shadow_priority_reason_to_persist: str | None = None
        shadow_action_line_to_persist: str | None = None
        shadow_action_reason_to_persist: str | None = None
        confidence_score_to_persist: float | None = None
        confidence_decision_to_persist: str | None = None
        proposed_action_type_to_persist: str | None = None
        proposed_action_text_to_persist: str | None = None
        proposed_action_confidence_to_persist: float | None = None
        proposed_action: dict | None = None
        if feature_flags.ENABLE_AUTO_ACTIONS:
            proposed_action = auto_action_engine.propose(
                llm_action_line=action_line,
                shadow_action=shadow_action_line,
                priority=priority,
                confidence=confidence_score or 0.0,
            )

            if proposed_action:
                logger.info(
                    "auto_action_stored",
                    action_type=proposed_action.get("type", ""),
                    confidence=proposed_action.get("confidence", 0.0),
                    source=proposed_action.get("source", ""),
                )
            else:
                logger.info("auto_action_skipped", reason="conditions_not_met")

        preview_hint: str | None = None
        if (
            getattr(feature_flags, "ENABLE_PREVIEW_ACTIONS", False)
            and proposed_action
            and policy_decision.allow_preview
            and _get_correction_count(account_email) >= _MIN_CORRECTIONS_FOR_PREVIEW
        ):
            preview_actions = [
                action for action in _extract_preview_actions(proposed_action) if action
            ]
            if not preview_actions:
                logger.info(
                    "preview_actions_skipped",
                    reason="no_proposals",
                    email_id=message_id,
                    account_email=account_email,
                    system_mode=policy_decision.mode.value,
                )
            else:
                preview_reasons = [
                    reason
                    for reason in (shadow_action_reason, shadow_reason, priority_reason)
                    if reason
                ]
                preview = {
                    "email_id": message_id,
                    "original_priority": original_priority or llm_result.priority,
                    "final_priority": priority,
                    "proposed_actions": [proposed_action],
                    "confidence": proposed_action.get("confidence", 0.0),
                    "reasons": preview_reasons,
                }
                logger.info("preview_action_generated", preview=preview)
                preview_hint = preview_actions[0]
                try:
                    knowledge_db.save_preview_action(
                        email_id=message_id,
                        proposed_action=proposed_action,
                        confidence=proposed_action.get("confidence"),
                    )
                except Exception as exc:  # pragma: no cover - defensive logging
                    logger.error("preview_action_persist_failed", error=str(exc))
        elif (
            getattr(feature_flags, "ENABLE_PREVIEW_ACTIONS", False) and proposed_action
        ):
            preview_skip_reason = "insufficient_corrections"
            if not policy_decision.allow_preview:
                preview_skip_reason = (
                    "system_degraded_no_llm"
                    if policy_decision.mode == OperationalMode.DEGRADED_NO_LLM
                    else "policy_denied"
                )
            logger.info(
                "preview_actions_skipped",
                reason=preview_skip_reason,
                email_id=message_id,
                account_email=account_email,
                system_mode=policy_decision.mode.value,
            )

        if feature_flags.ENABLE_SHADOW_PERSISTENCE:
            shadow_priority_to_persist = shadow_priority
            shadow_priority_reason_to_persist = shadow_reason
            shadow_action_line_to_persist = shadow_action_line
            shadow_action_reason_to_persist = shadow_action_reason
            confidence_score_to_persist = confidence_score
            confidence_decision_to_persist = confidence_decision
            proposed_action_type_to_persist = (
                proposed_action.get("type") if proposed_action else None
            )
            proposed_action_text_to_persist = (
                proposed_action.get("text") if proposed_action else None
            )
            proposed_action_confidence_to_persist = (
                proposed_action.get("confidence") if proposed_action else None
            )

        analytics_result = _record_analytics(
            account_email=account_email,
            message_id=message_id,
            from_email=from_email,
            from_name=from_name,
            subject=subject,
            received_at=received_at,
            body_text=body_text,
            llm_result=llm_result,
            llm_provider=llm_provider,
            priority=priority,
            priority_source=priority_source,
            original_priority=original_priority,
            priority_reason=priority_reason,
            shadow_priority_to_persist=shadow_priority_to_persist,
            shadow_priority_reason_to_persist=shadow_priority_reason_to_persist,
            shadow_action_line_to_persist=shadow_action_line_to_persist,
            shadow_action_reason_to_persist=shadow_action_reason_to_persist,
            confidence_score_to_persist=confidence_score_to_persist,
            confidence_decision_to_persist=confidence_decision_to_persist,
            proposed_action_type_to_persist=proposed_action_type_to_persist,
            proposed_action_text_to_persist=proposed_action_text_to_persist,
            proposed_action_confidence_to_persist=proposed_action_confidence_to_persist,
            confidence_score=confidence_score,
            shadow_priority=shadow_priority,
            action_line=action_line,
            body_summary=body_summary,
            attachment_summaries=attachment_summaries,
            rfc_message_id=rfc_message_id,
            in_reply_to=in_reply_to,
            references=references,
            thread_key=thread_key,
            commitments=commitments,
            enable_commitments=enable_commitments,
            entity_resolution=entity_resolution,
            signal_quality=signal_quality,
            fallback_used=fallback_used,
            telegram_chat_id=telegram_chat_id,
        )

        narrative: NarrativeResult | None = None
        if getattr(feature_flags, "ENABLE_NARRATIVE_BINDING", True):
            narrative = compose_narrative(
                email_id=message_id,
                subject=subject,
                body_text=body_text or "",
                from_email=from_email,
                mail_type=mail_type or "",
                received_at=received_at,
                attachments=attachments or [],
                entity_id=entity_resolution.entity_id if entity_resolution else None,
                analytics=analytics,
                commitments=commitments,
                enable_patterns=getattr(
                    feature_flags, "ENABLE_NARRATIVE_PATTERNS", True
                ),
            )
            if narrative:
                append_narrative_insight(
                    analytics_result.aggregated_insights,
                    fact=narrative.fact,
                    pattern=narrative.pattern,
                    action=narrative.action,
                )

        policy_decision = _evaluate_policy(policy_inputs)
        anomalies: list[Anomaly] = []
        if policy_decision.allow_anomaly_alerts and entity_resolution:
            try:
                anomalies = compute_anomalies(
                    entity_id=entity_resolution.entity_id,
                    analytics=analytics,
                    now_dt=received_at,
                )
                logger.info(
                    "anomaly_computed",
                    email_id=message_id,
                    entity_id=entity_resolution.entity_id,
                    count=len(anomalies),
                    max_severity=max_anomaly_severity(anomalies),
                )
            except Exception as exc:  # pragma: no cover - defensive logging
                logger.error(
                    "anomaly_compute_failed",
                    email_id=message_id,
                    entity_id=entity_resolution.entity_id,
                    error=str(exc),
                )
                anomalies = []

        enable_premium_clarity = bool(
            getattr(feature_flags, "ENABLE_PREMIUM_CLARITY_V1", False)
        )
        render_start = time.perf_counter()
        render_result = _render_notification(
            message_id=message_id,
            received_at=received_at,
            priority=priority,
            from_email=from_email,
            from_name=from_name,
            subject=subject,
            action_line=action_line,
            mail_type=mail_type or "",
            body_summary=body_summary,
            body_text=body_text or "",
            attachments=attachments,
            llm_result=llm_result,
            signal_quality=signal_quality,
            aggregated_insights=analytics_result.aggregated_insights,
            insight_digest=analytics_result.insight_digest,
            telegram_chat_id=telegram_chat_id,
            telegram_bot_token=telegram_bot_token,
            account_email=account_email,
            attachment_summaries=attachment_summaries,
            commitments=commitments,
            relationship_profile=relationship_profile,
            interpretation=interpretation,
            enable_premium_clarity=enable_premium_clarity,
            preview_hint=preview_hint,
        )
        payload = render_result.payload
        render_mode = render_result.render_mode
        payload_invalid = render_result.payload_invalid
        logger.info(
            "tg_render_mode_selected",
            email_id=message_id,
            mode=render_mode.name,
            extracted_text_len=render_result.extracted_text_len,
            attachments=len(attachments),
        )
        deadlines_count = sum(
            1 for commitment in commitments if commitment.deadline_iso
        )
        attachments_only = (
            render_result.extracted_text_len <= 0 and len(attachments) > 0
        )
        confidence_percent = _priority_confidence_percent(
            confidence_score=confidence_score,
            deadlines_count=deadlines_count,
            commitments_count=len(commitments),
            attachments_only=attachments_only,
            extracted_text_len=render_result.extracted_text_len,
            priority=priority,
        )
        if render_result.premium_clarity_enabled:
            confidence_available = confidence_score is not None
            extraction_failed = (
                render_result.extracted_text_len <= 0 and len(attachments) > 0
            )
            premium_payload = TelegramPayload(
                html_text=_build_premium_clarity_text(
                    priority=priority,
                    received_at=received_at,
                    from_email=from_email,
                    from_name=from_name,
                    subject=subject,
                    mail_type=mail_type,
                    action_line=action_line,
                    body_summary=body_summary,
                    body_text=body_text or "",
                    attachments=attachments,
                    attachment_summaries=attachment_summaries,
                    insights=analytics_result.aggregated_insights,
                    insight_digest=analytics_result.insight_digest,
                    commitments=commitments,
                    attachments_count=len(attachments),
                    extracted_text_len=render_result.extracted_text_len,
                    confidence_percent=confidence_percent,
                    confidence_available=confidence_available,
                    confidence_dots_mode=get_premium_clarity_config().confidence_dots_mode,
                    confidence_dots_threshold=(
                        get_premium_clarity_config().confidence_dots_threshold
                    ),
                    confidence_dots_scale=(
                        get_premium_clarity_config().confidence_dots_scale
                    ),
                    extraction_failed=extraction_failed,
                ),
                priority=priority,
                metadata=render_result.payload.metadata,
                reply_markup=render_result.payload.reply_markup,
            )
            render_result = RenderResult(
                payload=premium_payload,
                render_mode=render_result.render_mode,
                payload_invalid=render_result.payload_invalid,
                attachment_details=render_result.attachment_details,
                attachment_summary=render_result.attachment_summary,
                extracted_text_len=render_result.extracted_text_len,
                body_summary=render_result.body_summary,
                premium_clarity_enabled=render_result.premium_clarity_enabled,
            )
            payload = render_result.payload
        span.record_stage("render", int((time.perf_counter() - render_start) * 1000))
        priority_engine_for_event = "shadow"
        if auto_priority_outcome.applied:
            priority_engine_for_event = "rules"
        elif priority_v2_result:
            priority_engine_for_event = "priority_v2"
        _emit_contract_event(
            EventType.PRIORITY_DECISION_RECORDED,
            ts_utc=received_at.timestamp(),
            account_id=account_email,
            entity_id=contract_event_entity_id,
            email_id=message_id,
            payload={
                "priority": priority,
                "confidence": confidence_percent,
                "sender": from_email or "",
                "subject": subject or "",
                "engine": priority_engine_for_event,
            },
        )
        action_text = strip_disallowed_emojis(_resolve_action_line(action_line))
        high_impact = (
            priority == "🔴"
            or _deadline_within_days(commitments, received_at=received_at, days=3)
            or _is_urgent_action(action_text)
        )
        low_confidence = confidence_percent <= 40
        extraction_failed = (
            render_result.extracted_text_len <= 0 and len(attachments) > 0
        )
        suppress_numeric_facts = _should_suppress_numeric_facts(
            extraction_failed=extraction_failed,
            confidence_available=confidence_score is not None,
            confidence_percent=confidence_percent,
            confidence_dots_threshold=get_premium_clarity_config().confidence_dots_threshold,
        )
        shown_fact_items: list[_FactItem] = []
        if render_result.premium_clarity_enabled:
            shown_fact_items = _select_premium_clarity_fact_items(
                subject=subject or "",
                body_text=body_text or "",
                attachments=attachments or [],
                suppress_numeric_facts=suppress_numeric_facts,
            )
        shown_fact_types: list[str] = []
        fact_sources: list[str] = []
        for item in shown_fact_items:
            fact_type = _fact_type_label(item.label)
            if fact_type not in shown_fact_types:
                shown_fact_types.append(fact_type)
            source = _fact_source_tag(item.tag)
            if source and source not in fact_sources:
                fact_sources.append(source)
        has_attachment_fact_provenance = any(
            item.tag and item.tag not in {"тема", "письмо"} for item in shown_fact_items
        )
        if high_impact or low_confidence or extraction_failed:
            _emit_contract_event(
                EventType.TG_RENDER_RECORDED,
                ts_utc=received_at.timestamp(),
                account_id=account_email,
                entity_id=contract_event_entity_id,
                email_id=message_id,
                payload={
                    "shown_fact_types": shown_fact_types,
                    "fact_sources": fact_sources,
                    "extraction_failed": extraction_failed,
                    "confidence_bucket": _confidence_bucket(
                        confidence_available=confidence_score is not None,
                        confidence_percent=confidence_percent,
                    ),
                    "attachments_count": len(attachments),
                    "suppressed_numeric_facts": suppress_numeric_facts,
                    "has_attachment_fact_provenance": has_attachment_fact_provenance,
                },
            )
        relationship_health_delta: float | None = None
        if analytics_result.health_snapshot is not None:
            value = analytics_result.health_snapshot.components_breakdown.get(
                "trend_delta"
            )
            try:
                relationship_health_delta = float(value)
            except (TypeError, ValueError):
                relationship_health_delta = None
        attention_gate_deferred = False
        attention_reason = "default_send"
        try:
            gate_result = apply_attention_gate(
                AttentionGateInput(
                    priority=priority,
                    commitments=commitments,
                    deadlines_count=deadlines_count,
                    insight_severity=max_insight_severity(
                        analytics_result.aggregated_insights
                    ),
                    attachments_only=render_result.extracted_text_len <= 0
                    and len(attachments) > 0,
                    relationship_health_delta=relationship_health_delta,
                    email_id=message_id,
                )
            )
            attention_gate_deferred = gate_result.deferred
            attention_reason = gate_result.reason
        except Exception as exc:  # pragma: no cover - defensive fallback
            logger.error(
                "[ATTENTION-GATE] failed",
                email_id=message_id,
                error=str(exc),
            )
            attention_gate_deferred = False
            attention_reason = "gate_failed"

        enable_circadian = bool(
            getattr(feature_flags, "ENABLE_CIRCADIAN_DELIVERY", False)
        )
        enable_flow_protection = bool(
            getattr(feature_flags, "ENABLE_FLOW_PROTECTION", False)
        )
        enable_attention_debt = bool(
            getattr(feature_flags, "ENABLE_ATTENTION_DEBT", False)
        )
        behavior_enabled = (
            enable_circadian or enable_attention_debt or enable_flow_protection
        )
        delivery_decision: DeliveryDecision | None = None
        delivery_context: DeliveryContext | None = None

        if behavior_enabled:
            try:
                policy_config = load_delivery_policy_config()
                flow_config = (
                    load_flow_protection_config() if enable_flow_protection else None
                )
                now_local = received_at.astimezone()
                immediate_sent_last_hour = 0
                if enable_attention_debt:
                    since_ts = time.time() - 3600
                    immediate_sent_last_hour = _count_recent_immediate_deliveries(
                        account_email=account_email,
                        since_ts=since_ts,
                    )
                scores = score_email(
                    priority=priority,
                    commitments_count=len(commitments),
                    deadlines_count=deadlines_count,
                    insight_severity=max_insight_severity(
                        analytics_result.aggregated_insights
                    ),
                    relationship_health_delta=relationship_health_delta,
                )
                context = _build_delivery_context(
                    now_local=now_local,
                    policy_config=policy_config,
                    flow_config=flow_config,
                    enable_circadian=enable_circadian,
                    enable_flow_protection=enable_flow_protection,
                    immediate_sent_last_hour=immediate_sent_last_hour,
                )
                delivery_context = context
                delivery_decision = decide_delivery(
                    scores=scores,
                    context=context,
                    policy=policy_config,
                    attention_gate_deferred=attention_gate_deferred,
                )
                attention_reason = (
                    ",".join(delivery_decision.reason_codes) or attention_reason
                )

                if enable_attention_debt:
                    debt_bucket = "low"
                    if delivery_decision.attention_debt >= 70:
                        debt_bucket = "high"
                    elif delivery_decision.attention_debt >= 30:
                        debt_bucket = "medium"
                    _emit_contract_event(
                        EventType.ATTENTION_DEBT_UPDATED,
                        ts_utc=received_at.timestamp(),
                        account_id=account_email,
                        entity_id=(
                            entity_resolution.entity_id if entity_resolution else None
                        ),
                        email_id=message_id,
                        payload={
                            "attention_debt": delivery_decision.attention_debt,
                            "bucket": debt_bucket,
                            "immediate_last_hour": immediate_sent_last_hour,
                            "max_per_hour": policy_config.max_immediate_per_hour,
                        },
                    )

            except Exception as exc:  # pragma: no cover - defensive fallback
                logger.error(
                    "[BEHAVIOR-ENGINE] failed",
                    email_id=message_id,
                    error=str(exc),
                )
                behavior_enabled = False
                delivery_decision = None
                attention_reason = "behavior_failed"

        sources = _render_sources(
            subject=subject or "",
            body_text=body_text or "",
            attachments=attachments,
        )
        extraction_success = not (
            render_result.extracted_text_len <= 0 and len(attachments) > 0
        )
        if behavior_enabled and delivery_decision and delivery_context:
            resolved_scope = resolve_account_scope(account_email)
            scope_chat_id = telegram_chat_id or (
                resolved_scope.chat_id if resolved_scope else None
            )
            scope_emails = (
                list(resolved_scope.account_emails) if resolved_scope else None
            )
            if not scope_emails and account_email:
                scope_emails = [account_email]
            scope_payload = get_account_scope(
                chat_id=scope_chat_id,
                account_emails=scope_emails,
            )
            _emit_contract_event(
                EventType.DELIVERY_POLICY_APPLIED,
                ts_utc=received_at.timestamp(),
                account_id=account_email,
                entity_id=entity_resolution.entity_id if entity_resolution else None,
                email_id=message_id,
                payload={
                    "mode": delivery_decision.mode.value,
                    "reason_codes": delivery_decision.reason_codes,
                    "thresholds_used": delivery_decision.thresholds_used,
                    "attention_debt": delivery_decision.attention_debt,
                    "priority": priority,
                    "confidence_percent": confidence_percent,
                    "extraction_success": extraction_success,
                    "attachment_count": len(attachments),
                    "sources": sources,
                    **scope_payload,
                },
            )

        send_start = time.perf_counter()
        telegram_delivered = False
        delivery_ts = time.time()
        consecutive_tg_failures = 0
        delivery_result: DeliveryResult | None = None
        wait_budget_seconds = MAX_TELEGRAM_WAIT_SECONDS
        delivery_mode_for_span = "final_first_send"
        elapsed_to_first_send_seconds = 0.0
        edit_applied = False
        elapsed_before_delivery = max(0.0, time.perf_counter() - processing_started_at)
        progressive_debug_enabled = str(
            os.getenv("MAILBOT_ENABLE_PROGRESSIVE_PREMESSAGE", "")
        ).strip().lower() in {"1", "true", "yes", "on", "debug", "dev"}
        progressive_mode_enabled = progressive_debug_enabled and (
            bool(attachments) or elapsed_before_delivery > 1.0
        )
        minimal_payload = _build_minimal_telegram_payload(
            priority=priority,
            from_email=from_email,
            subject=subject,
            attachments=attachments,
            metadata=dict(payload.metadata),
            reply_markup=payload.reply_markup,
        )
        if progressive_mode_enabled:
            minimal_payload = _build_progressive_telegram_payload(
                priority=priority,
                metadata=dict(payload.metadata),
            )
        edit_errors: list[str] = []

        def _on_edit_failure(reason: str) -> None:
            edit_errors.append(reason)
            event_emitter.emit(
                type="telegram_edit_failed",
                timestamp=received_at,
                email_id=message_id,
                payload={"reason": reason, "chat_id": telegram_chat_id},
            )

        def _edit_payload(message_id: int | str, final_payload: TelegramPayload) -> bool:
            if max_delivery is not None:
                return max_sender.send_max(
                    max_delivery, final_payload.html_text, message_id=str(message_id)
                ).delivered
            bot_token = str(
                payload.metadata.get("bot_token")
                or minimal_payload.metadata.get("bot_token")
                or ""
            )
            chat_id = str(
                payload.metadata.get("chat_id")
                or minimal_payload.metadata.get("chat_id")
                or ""
            )
            return edit_telegram_message(
                bot_token=bot_token,
                chat_id=chat_id,
                message_id=message_id,
                html_text=final_payload.html_text,
                reply_markup=final_payload.reply_markup,
            )

        def _send_payload(message_payload: TelegramPayload) -> DeliveryResult:
            if delivery_guard is not None:
                blocked = delivery_guard.before_send()
                if blocked is not None:
                    return blocked
            sent = _coerce_delivery_result(
                max_sender.send_max(max_delivery, message_payload.html_text)
                if max_delivery is not None
                else enqueue_tg(email_id=message_id, payload=message_payload),
                email_id=message_id,
            )
            if delivery_guard is not None:
                delivery_guard.after_send(sent)
            return sent

        sla_outcome = _apply_delivery_sla(
            processing_started_at=processing_started_at,
            wait_budget_seconds=wait_budget_seconds,
            minimal_payload=minimal_payload,
            final_payload=payload,
            send_func=_send_payload,
            edit_func=_edit_payload,
            on_edit_failure=_on_edit_failure,
            force_minimal_then_edit=progressive_mode_enabled,
        )
        delivery_result = sla_outcome.result
        channel = "MAX" if max_delivery is not None else "Telegram"
        delivery_mode_for_span = sla_outcome.delivery_mode
        elapsed_to_first_send_seconds = sla_outcome.elapsed_to_first_send_seconds
        edit_applied = sla_outcome.edit_applied
        try:
            if delivery_result is None:
                raise RuntimeError("telegram_delivery_result_missing")
            if (
                delivery_guard is not None
                and delivery_guard.outcome == "duplicate"
            ):
                # Already delivered earlier (confirmed): nothing was posted now.
                logger.info(
                    "telegram_delivery_skipped_duplicate",
                    email_id=message_id,
                    chat_id=telegram_chat_id,
                )
            elif delivery_result.maybe_delivered and not delivery_result.delivered:
                _report_delivery_unknown(
                    delivery_result=delivery_result,
                    account_email=account_email,
                    email_id=message_id,
                    telegram_chat_id=telegram_chat_id,
                    entity_id=(
                        entity_resolution.entity_id if entity_resolution else None
                    ),
                    received_at=received_at,
                    delivery_ts=delivery_ts,
                )
            elif not delivery_result.delivered:
                if delivery_result.retryable:
                    raise RuntimeError(
                        delivery_result.error or "Telegram delivery failed"
                    )
                logger.error(
                    "telegram_delivery_non_retryable",
                    email_id=message_id,
                    chat_id=telegram_chat_id,
                    error=delivery_result.error or "unknown error",
                )
                change = system_health.update_component(
                    channel,
                    False,
                    reason=delivery_result.error or f"{channel} send failed",
                )
                _notify_system_mode_change(
                    change=change,
                    chat_id=telegram_chat_id,
                    account_email=account_email,
                )
                logger.warning(
                    "telegram_delivery_non_retryable_no_fallback_message",
                    email_id=message_id,
                    chat_id=telegram_chat_id,
                )
            else:
                telegram_delivered = True
                change = system_health.update_component(channel, True)
                _notify_system_mode_change(
                    change=change,
                    chat_id=telegram_chat_id,
                    account_email=account_email,
                )
                if render_mode != TelegramRenderMode.FULL or payload_invalid:
                    logger.warning(
                        "telegram_fallback_sent",
                        email_id=message_id,
                        chat_id=telegram_chat_id,
                        success=True,
                    )
                logger.info(
                    "telegram_sent",
                    email_id=message_id,
                    chat_id=telegram_chat_id,
                    success=True,
                )
        except Exception as exc:
            change = system_health.update_component(
                channel,
                False,
                reason=str(exc) or f"{channel} send failed",
            )
            _notify_system_mode_change(
                change=change,
                chat_id=telegram_chat_id,
                account_email=account_email,
            )
            event_emitter.emit(
                type="telegram_delivery_failed",
                timestamp=received_at,
                email_id=message_id,
                payload={"error": str(exc), "channel": channel},
            )
            _emit_contract_event(
                EventType.TELEGRAM_FAILED,
                ts_utc=delivery_ts,
                account_id=account_email,
                entity_id=entity_resolution.entity_id if entity_resolution else None,
                email_id=message_id,
                payload={
                    "error": str(exc),
                    "delivered": False,
                    "occurred_at_utc": delivery_ts,
                    "mode": "max" if max_delivery is not None else "html",
                    "channel": channel,
                    "retry_count": 0,
                },
            )
            consecutive_tg_failures = notification_alert_store.record_failure(
                datetime.fromtimestamp(delivery_ts, tz=timezone.utc)
            )
            logger.error(
                "processing_error",
                stage="telegram",
                email_id=message_id,
                error=str(exc),
            )
            raise
        if telegram_delivered:
            notification_alert_store.reset_failures()
            event_emitter.emit(
                type="telegram_delivery_succeeded",
                timestamp=received_at,
                email_id=message_id,
                payload={
                    "channel": channel,
                    "render_mode": render_mode.name,
                    "delivery_mode": delivery_mode_for_span,
                    "edit_applied": edit_applied,
                    "message_id": (
                        delivery_result.message_id if delivery_result else None
                    ),
                },
            )
            _emit_contract_event(
                EventType.TELEGRAM_DELIVERED,
                ts_utc=delivery_ts,
                account_id=account_email,
                entity_id=entity_resolution.entity_id if entity_resolution else None,
                email_id=message_id,
                payload={
                    "render_mode": render_mode.name,
                    "priority": priority,
                    "mail_type": mail_type or "",
                    "from_email": from_email,
                    "delivered": True,
                    "channel": channel,
                    "occurred_at_utc": delivery_ts,
                    "mode": delivery_result.mode if delivery_result else "html",
                    "retry_count": (
                        delivery_result.retry_count if delivery_result else 0
                    ),
                    "message_id": (
                        delivery_result.message_id if delivery_result else None
                    ),
                    "chat_id": telegram_chat_id,
                    "delivery_mode": delivery_mode_for_span,
                },
            )

        event_emitter.emit(
            type="telegram_delivery_sla",
            timestamp=received_at,
            email_id=message_id,
            payload={
                "delivery_mode": delivery_mode_for_span,
                "wait_budget_seconds": wait_budget_seconds,
                "elapsed_to_first_send_seconds": elapsed_to_first_send_seconds,
                "edit_applied": edit_applied,
                "edit_errors": edit_errors,
            },
        )

        _maybe_alert_notification_sla(
            account_email=account_email,
            telegram_chat_id=telegram_chat_id,
            sla_result=policy_decision.notification_sla,
            consecutive_failures=consecutive_tg_failures,
            telegram_delivered=telegram_delivered,
            telegram_bot_token=telegram_bot_token,
        )
        span.record_stage("send", int((time.perf_counter() - send_start) * 1000))
    except Exception as exc:
        outcome = "error"
        error_code = exc.__class__.__name__
        raise
    finally:
        if health_snapshot_payload is None:
            health_snapshot_payload = _build_health_snapshot_payload()
        processing_span_recorder.finalize(
            span,
            llm_provider=llm_provider_for_span,
            llm_model=llm_model_for_span,
            llm_latency_ms=llm_latency_ms,
            llm_quality_score=llm_quality_score,
            fallback_used=fallback_used,
            outcome=outcome,
            error_code=error_code,
            health_snapshot_payload=health_snapshot_payload,
            delivery_mode=delivery_mode_for_span,
            wait_budget_seconds=MAX_TELEGRAM_WAIT_SECONDS,
            elapsed_to_first_send_ms=int(elapsed_to_first_send_seconds * 1000),
            edit_applied=edit_applied,
        )
