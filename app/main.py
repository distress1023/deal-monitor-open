"""FastAPI entrypoint for deal-monitor Phase 2.1.

Webhook:
  auth -> parse -> short transaction persists raw event_log (pending for LLM) + dedup claim
  -> returns 200 immediately; background worker then runs:
     parse-cache reuse / DeepSeek atomic extraction (direct, no proxy, quota, retry policy)
     -> deterministic pricing -> completed-day ledger benchmark (cold-start Xianbao reference)
     -> immutable price_history append -> alert decision
     -> atomic (event update + pending placeholder + notify_queue) in one transaction
     -> atomic-claim dispatcher sends ringing HTML card; delivery writes 12h cooldown.
"""
from __future__ import annotations

import asyncio
import hashlib
import hmac
import json
import logging
import os
import re
import sys
import time
import urllib.parse
from contextlib import asynccontextmanager, suppress
from dataclasses import dataclass, field, replace
from logging.handlers import RotatingFileHandler
from pathlib import Path
from typing import Any

from fastapi import FastAPI, Header, Request
from fastapi.responses import JSONResponse

from app import __version__
from app.adapters.xianbao import parse_xianbao_payload, resolve_image_access
from app.payload_parse import parse_webhook_payload
from app.benchmark import XianbaoPriceClient, beijing_day
from app.calculator import CALC_VERSION, CONTROLLED_CATEGORIES, SPEC_WARNING_REASONS
from app.categories import (
    normalize_disabled_categories,
    valid_category_set,
    valid_custom_categories,
)
from app.config import (
    BASE_DIR,
    RuleSet,
    Settings,
    _normalize_series_key,
    _safe_rule_error,
    load_rules,
    load_rules_with_meta,
    load_settings,
    parse_rules_text,
    summarize_rules,
)
from app.db import (
    DECISION_ANALYZED,
    DECISION_DROPPED_DEDUP,
    DECISION_DROPPED_DYNAMIC_BLOCK,
    DECISION_DROPPED_GATE,
    DECISION_DROPPED_NON_IMPORT,
    DECISION_DROPPED_NON_TARGET,
    DECISION_DROPPED_RULE,
    DECISION_DROPPED_UNPRICEABLE,
    DECISION_SAMPLED,
    cancel_below_lower_bound_public_tasks,
    cancel_removed_broadcasts,
    cancel_steal_tasks,
    mark_steal_seen,
    claim_pending_event,
    claim_system_alert,
    check_db_health,
    commit_event_outcome,
    fetch_pending_event_ids,
    get_event_row,
    get_last_event_ts,
    get_llm_usage,
    get_wecom_cover_quota_usage,
    get_parse_cache,
    get_parse_observability,
    ingest_webhook_deal,
    init_db,
    list_dynamic_blocklist,
    put_parse_cache,
    reserve_llm_call,
    reset_processing_events,
    update_event_result,
)
from app.health import HeartbeatMonitor, cleanup_loop, heartbeat_loop
from app.llm_parser import (
    DeepSeekClient,
    LLMCapExceeded,
    LLMConfigError,
    LLMParseError,
    PROMPT_VERSION,
    build_parse_cache_key_for_deal,
    call_deepseek_analyze,
    effective_prompt_version,
    llm_error_reason,
    parse_analysis_json,
)
from app.cards import CardDeliveryService, build_reply_markup, render_card_plain
from app.media_fetcher import (
    CardMedia,
    MediaFetcher,
    validate_article_url,
)
from app.models import RawDeal, WebhookResponse
from app.notifications import NotificationDispatcher, extract_taokouling
from app.pipeline import cold_public_blocked, evaluate_analysis, persist_analysis_side_effects
from app.deal_validation import (
    GLOBAL_EXCLUDED_REASON,
    PRICE_CONFLICT_REASONS,
    detect_pre_model_price_conflict,
    filter_traffic_text,
    global_product_exclusion_reason,
    sanitize_purchase_fields,
    source_purchase_restrictions,
    validate_price_fields,
)
from app.steal_radar import StealRadarManager, identity_from_deal
from app.prefilter import (
    build_fingerprint_key,
    evaluate,
    evaluate_gates,
    find_dynamic_block,
    strict_whitelist_brand_tokens,
)
from app.reports import monthly_report_loop
from app.ops_report import admin_daily_report_loop, next_admin_daily_run_at
from app.telegram_bot import TelegramBot
from app.watches import (
    handle_webhook_watch_alerts,
    record_watch_seen_for_deal,
    watch_poll_loop,
)
from app.wecom import (
    RedactingFormatter,
    WECOM_IMAGE_PROXY_HOSTS,
    WECOM_PRODUCT_KINDS,
    WeComClient,
    build_wecom_product_notification,
    image_dimensions_ok,
    is_wecom_detail_image_collision,
    parse_wecom_queue_envelope,
    register_wecom_secret,
    unwrap_trusted_wecom_image_url,
    validate_wecom_url,
    watch_outlet_context,
    wecom_allowed_to_send,
    wecom_corp_fingerprint,
    wecom_status,
    wecom_webhook_direct_image_allowed,
)
from app.wecom_poster import (
    COVER_DEGRADE_REASONS,
    PendingCoverBytesStore,
    WeComCoverRuntime,
)
from app.xianbao_public import XianbaoPublicClient, extract_xianbao_article_id

logger = logging.getLogger("deal_monitor")

MAX_BODY_BYTES = 256 * 1024
BROADCAST_PRODUCT_KINDS = frozenset({"hot", "normal", "price_drop", "spec_warning"})
LOG_FORMAT = "%(asctime)s %(levelname)s [%(name)s] %(message)s"
LOG_FILE_MAX_BYTES = 10 * 1024 * 1024
LOG_FILE_BACKUPS = 3

_UNPARSEABLE = object()
_AUTO = object()


# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------
def setup_logging(log_dir: str | Path) -> None:
    """RotatingFileHandler app.log (10MB x 3) + stdout; redact noisy HTTP clients."""
    directory = Path(log_dir)
    directory.mkdir(parents=True, exist_ok=True)
    formatter = RedactingFormatter(LOG_FORMAT)

    file_handler = RotatingFileHandler(
        directory / "app.log",
        maxBytes=LOG_FILE_MAX_BYTES,
        backupCount=LOG_FILE_BACKUPS,
        encoding="utf-8",
    )
    file_handler.setFormatter(formatter)
    stream_handler = logging.StreamHandler(sys.stdout)
    stream_handler.setFormatter(formatter)

    root = logging.getLogger()
    for handler in list(root.handlers):
        root.removeHandler(handler)
        with suppress(Exception):
            handler.close()
    root.setLevel(logging.INFO)
    root.addHandler(file_handler)
    root.addHandler(stream_handler)

    for name in ("uvicorn", "uvicorn.error", "uvicorn.access"):
        uv_logger = logging.getLogger(name)
        uv_logger.handlers.clear()
        uv_logger.propagate = True

    # httpx logs full request URLs at INFO, which would expose the TG bot token.
    for name in ("httpx", "httpcore"):
        logging.getLogger(name).setLevel(logging.WARNING)


def _redact(text: Any, secret: str) -> str:
    value = str(text)
    if not secret:
        return value
    return value.replace(secret, "***")


def _one_line(value: Any, limit: int = 120) -> str:
    if value is None:
        return ""
    text = re.sub(r"\s+", " ", str(value)).strip()
    return text[:limit] + ("…" if len(text) > limit else "")


# ---------------------------------------------------------------------------
# Payload parsing (tolerant: JSON object, JSON scalar, form-urlencoded, raw text)
# ---------------------------------------------------------------------------
def _decode_body(raw: bytes) -> str:
    try:
        return raw.decode("utf-8")
    except UnicodeDecodeError:
        try:
            return raw.decode("gb18030")
        except UnicodeDecodeError:
            return raw.decode("utf-8", errors="replace")


def _parse_payload(raw_text: str, content_type: str | None) -> dict[str, Any]:
    """Delegate to the shared pure parser (ingress == event recovery semantics)."""
    return parse_webhook_payload(raw_text, content_type)


# ---------------------------------------------------------------------------
# Lifespan helpers
# ---------------------------------------------------------------------------
@dataclass(frozen=True)
class RuntimeRulesSnapshot:
    """Immutable per-event rules snapshot (references are never mutated after publish)."""

    rules: RuleSet
    dairy_import_only: bool
    custom_categories: dict[str, dict[str, Any]]
    cold_start_baselines: dict[str, float]
    prompt_version: str
    rules_used: str
    rules_warning: str | None
    rules_info: dict[str, Any]
    warnings: tuple[str, ...] = ()
    source: str = "rules"
    metadata: dict[str, Any] = field(default_factory=dict, repr=False, compare=False)
    require_spec_unit_in_gate: bool = False
    steal_radar: dict[str, Any] = field(default_factory=dict)
    below_lower_bound_broadcast: bool = False
    below_lower_bound_daily_public_cap: int = 3
    relative_anomaly_ratio: float = 0.0
    brand_deal_cooldown_minutes: int = 0
    disabled_categories: tuple[str, ...] = ()
    wecom_cover_mode: str = "off"
    wecom_cover_daily_cap: int = 200
    wecom_cover_monthly_cap: int = 2600
    wecom_cover_warnings: tuple[str, ...] = ()


def _load_rules_for_startup(
    settings: Settings,
) -> tuple[RuleSet, dict[str, Any], str, str | None]:
    target = Path(settings.rules_path)
    example = BASE_DIR / "config" / "rules.example.yaml"
    try:
        rules, meta = load_rules_with_meta(target)
        return rules, meta, str(target), None
    except Exception as exc:
        safe = _safe_rule_error(exc)
        try:
            same_file = target.resolve() == example.resolve()
        except OSError:
            same_file = False
        if not same_file and example.is_file():
            try:
                ex_rules, ex_meta = load_rules_with_meta(example)
            except Exception as ex2:
                raise ValueError(_safe_rule_error(ex2)) from None
            warning = (
                f"规则文件解析失败（{safe}）；已回退使用示例规则，"
                "请修正 config/rules.yaml 后重载或重启。"
            )
            logger.error("规则回退：%s", warning)
            return ex_rules, ex_meta, str(example), warning
        raise ValueError(safe) from None


def _load_rules_with_fallback(settings: Settings) -> tuple[RuleSet, str, str | None]:
    rules, _meta, used, warning = _load_rules_for_startup(settings)
    return rules, used, warning


def _collect_rule_warnings(rules: RuleSet) -> list[str]:
    legal = set(CONTROLLED_CATEGORIES) | set(
        valid_custom_categories(getattr(rules, "custom_categories", {})).keys()
    )
    warnings: list[str] = []
    seen: set[str] = set()
    for item in (
        list(getattr(rules, "custom_category_warnings", []) or [])
        + list(getattr(rules, "steal_radar_warnings", []) or [])
        + list(getattr(rules, "brand_deal_cooldown_warnings", []) or [])
        + list(getattr(rules, "wecom_cover_warnings", []) or [])
        + list(getattr(rules, "global_product_exclusions_warnings", []) or [])
        + list(getattr(rules, "relative_anomaly_warnings", []) or [])
    ):
        text = str(item or "").strip()
        if text and text not in seen:
            seen.add(text)
            warnings.append(text)
    for field_name in ("disabled_categories",):
        values = getattr(rules, field_name, []) or []
        if isinstance(values, (list, tuple)):
            for item in values:
                name = str(item or "").strip()
                label = f"{field_name}:{name}"
                if name and name not in legal and label not in seen:
                    seen.add(label)
                    warnings.append(label)
    for field_name in ("category_allowed_brands", "category_blocked_terms"):
        mapping = getattr(rules, field_name, {}) or {}
        if isinstance(mapping, dict):
            for key in mapping.keys():
                name = str(key or "").strip()
                label = f"{field_name}:{name}"
                if name and name not in legal and label not in seen:
                    seen.add(label)
                    warnings.append(label)
    return warnings


def _warn_unknown_rule_categories(rules: RuleSet) -> list[str]:
    """Warn (never block) on unknown category keys + custom parser warnings."""
    warnings = _collect_rule_warnings(rules)
    if warnings:
        shown = "；".join(warnings[:20])
        if len(warnings) > 20:
            shown += f"；…另 {len(warnings) - 20} 条"
        logger.warning(
            "规则文件告警（请核对拼写/配置；未阻断启动）：%s",
            shown,
        )
    return warnings


def _rules_source_label(used_path: str, warning: str | None) -> str:
    if warning:
        return "example_fallback"
    try:
        if Path(used_path).resolve() == (BASE_DIR / "config" / "rules.example.yaml").resolve():
            return "example"
    except OSError:
        pass
    return "rules"


def _resolve_reload_target(settings: Settings) -> Path:
    env_explicit = bool((os.environ.get("RULES_PATH") or "").strip())
    settings_path = Path(settings.rules_path)
    if env_explicit:
        return settings_path
    runtime = (BASE_DIR / "config" / "rules.yaml").resolve()
    example = (BASE_DIR / "config" / "rules.example.yaml").resolve()
    try:
        resolved = settings_path.resolve()
    except OSError:
        return settings_path
    if resolved not in {runtime, example}:
        return settings_path
    if resolved == runtime:
        return settings_path
    # Auto-selected example (implicit default): reload must target the real
    # config/rules.yaml rather than re-reading the example fallback.
    return BASE_DIR / "config" / "rules.yaml"


def _make_rules_snapshot(
    rules: RuleSet,
    *,
    rules_used: str,
    rules_warning: str | None,
    meta: dict[str, Any],
    warnings: list[str] | None = None,
    source: str = "rules",
) -> RuntimeRulesSnapshot:
    custom = valid_custom_categories(getattr(rules, "custom_categories", {}))
    disabled = normalize_disabled_categories(
        getattr(rules, "disabled_categories", ()), custom
    )
    warning_list = list(warnings or [])
    info = summarize_rules(rules, warnings=warning_list, source=source)
    radar_raw = getattr(rules, "steal_radar", {}) or {}
    radar = dict(radar_raw) if isinstance(radar_raw, dict) else {}
    for list_key in ("exclude_keywords", "trigger_keywords", "noise_blocklist"):
        if isinstance(radar.get(list_key), (list, tuple)):
            radar[list_key] = list(radar[list_key])
    return RuntimeRulesSnapshot(
        rules=rules,
        dairy_import_only=bool(getattr(rules, "dairy_import_only", False)),
        custom_categories=custom,
        cold_start_baselines=dict(getattr(rules, "cold_start_baselines", {}) or {}),
        prompt_version=effective_prompt_version(custom, disabled),
        rules_used=rules_used,
        rules_warning=rules_warning,
        rules_info=info,
        warnings=tuple(warning_list),
        source=source,
        metadata=dict(meta or {}),
        require_spec_unit_in_gate=bool(getattr(rules, "require_spec_unit_in_gate", False)),
        steal_radar=radar,
        below_lower_bound_broadcast=bool(getattr(rules, "below_lower_bound_broadcast", False)),
        below_lower_bound_daily_public_cap=int(
            getattr(rules, "below_lower_bound_daily_public_cap", 3) or 0
        ),
        relative_anomaly_ratio=float(
            getattr(rules, "relative_anomaly_ratio", 0.0) or 0.0
        ),
        brand_deal_cooldown_minutes=int(
            getattr(rules, "brand_deal_cooldown_minutes", 0) or 0
        ),
        disabled_categories=disabled,
        wecom_cover_mode=(
            str(getattr(rules, "wecom_cover_mode", "off") or "off")
            if str(getattr(rules, "wecom_cover_mode", "off") or "off") in {"off", "poster_v2"}
            else "off"
        ),
        wecom_cover_daily_cap=int(
            getattr(rules, "wecom_cover_daily_cap", 200)
            if getattr(rules, "wecom_cover_daily_cap", 200) is not None else 200
        ),
        wecom_cover_monthly_cap=int(
            getattr(rules, "wecom_cover_monthly_cap", 2600)
            if getattr(rules, "wecom_cover_monthly_cap", 2600) is not None else 2600
        ),
        wecom_cover_warnings=tuple(
            str(x) for x in (getattr(rules, "wecom_cover_warnings", []) or [])
        ),
    )


def _publish_rules_snapshot(
    app: FastAPI,
    snapshot: RuntimeRulesSnapshot,
    *,
    meta: dict[str, Any] | None = None,
    target: Path | None = None,
) -> None:
    """Single synchronous no-await publication of all legacy + new runtime fields."""
    old_radar = getattr(app.state, "steal_radar", None)
    app.state.rules = snapshot.rules
    app.state.rules_snapshot = snapshot
    app.state.dairy_import_only = snapshot.dairy_import_only
    app.state.rules_used = snapshot.rules_used
    app.state.rules_warning = snapshot.rules_warning
    app.state.rules_info = snapshot.rules_info
    app.state.custom_categories = snapshot.custom_categories
    app.state.disabled_categories = snapshot.disabled_categories
    app.state.require_spec_unit_in_gate = snapshot.require_spec_unit_in_gate
    app.state.steal_radar = snapshot.steal_radar
    app.state.below_lower_bound_broadcast = snapshot.below_lower_bound_broadcast
    app.state.below_lower_bound_daily_public_cap = snapshot.below_lower_bound_daily_public_cap
    app.state.relative_anomaly_ratio = snapshot.relative_anomaly_ratio
    app.state.brand_deal_cooldown_minutes = snapshot.brand_deal_cooldown_minutes
    app.state.wecom_cover_mode = snapshot.wecom_cover_mode
    app.state.wecom_cover_daily_cap = snapshot.wecom_cover_daily_cap
    app.state.wecom_cover_monthly_cap = snapshot.wecom_cover_monthly_cap
    app.state.wecom_cover_warnings = snapshot.wecom_cover_warnings
    if meta is not None:
        app.state.rules_meta = meta
    if target is not None:
        app.state.rules_reload_target = target
    manager = getattr(app.state, "radar_manager", None)
    if manager is not None:
        try:
            notify = getattr(manager, "notify_rules_reload", None)
            if callable(notify):
                notify(old_radar or {}, snapshot.steal_radar)
        except Exception:
            pass
    # Rule-switch cleanup is performed asynchronously by reload_runtime_rules / the
    # dispatcher maintenance path; publishing must stay non-blocking (no SQLite here).
    wake = getattr(app.state, "radar_wake", None)
    if callable(wake):
        try:
            wake()
        except Exception:
            pass


def _valid_category_map_keys(
    rules: RuleSet, field_name: str, valid_categories: set[str]
) -> set[str]:
    mapping = getattr(rules, field_name, {}) or {}
    if not isinstance(mapping, dict):
        return set()
    out: set[str] = set()
    for raw_cat, values in mapping.items():
        cat = str(raw_cat or "").strip()
        if cat in valid_categories and isinstance(values, (list, tuple)) and any(
            str(v).strip() for v in values
        ):
            out.add(cat)
    return out


def _validate_reload_transition(
    old_snapshot: RuntimeRulesSnapshot | None,
    old_meta: dict[str, Any],
    new_rules: RuleSet,
    new_meta: dict[str, Any],
    settings: Settings,
) -> None:
    new_present = set(new_meta.get("present_keys") or set())
    if new_rules.strict_brand_whitelist and not strict_whitelist_brand_tokens(new_rules):
        raise ValueError("严格品牌白名单已开启但有效白名单为空")
    if old_snapshot is None:
        return
    old_rules = old_snapshot.rules
    old_valid = valid_category_set(getattr(old_rules, "custom_categories", {}))
    new_valid = valid_category_set(getattr(new_rules, "custom_categories", {}))
    old_custom = valid_custom_categories(getattr(old_rules, "custom_categories", {}))
    new_custom = valid_custom_categories(getattr(new_rules, "custom_categories", {}))

    if old_custom:
        if not new_meta.get("custom_present"):
            raise ValueError(
                "关键字段缺失：custom_categories（已使用自定义配置时显式清空请写 custom_categories: {}）"
            )
        if new_meta.get("custom_non_mapping"):
            raise ValueError("关键字段类型错误：custom_categories 需为映射")
        invalid_new = set(new_meta.get("invalid_custom_keys") or set())
        if invalid_new & set(old_custom.keys()):
            raise ValueError("自定义品类配置错误导致原有有效品类被跳过，已拒绝切换")
        new_warning_codes = new_meta.get("custom_warning_codes") or {}
        new_presence = new_meta.get("custom_field_presence") or {}
        for old_key in old_custom:
            if old_key not in new_custom:
                continue
            codes = set(new_warning_codes.get(old_key) or ())
            # Invalid baseline is ignored (not a restriction); malformed range or
            # import_only on an existing category is a format error and rejected.
            fatal_codes = codes - {"baseline"}
            if fatal_codes:
                raise ValueError("自定义品类字段格式错误：原有有效品类字段非法或格式错误")
            old_cfg = old_custom.get(old_key) or {}
            if bool(old_cfg.get("import_only", False)) and not bool(
                new_custom[old_key].get("import_only", False)
            ):
                fields = set(new_presence.get(old_key) or ())
                if "import_only" not in fields:
                    raise ValueError(
                        "关键字段缺失：custom_categories 自定义品类的 import_only（原先已开启）"
                    )

    # v1.1.21: protect existing series bindings and required_title restrictions
    # while their category remains enabled.
    new_disabled = set(
        normalize_disabled_categories(
            getattr(new_rules, "disabled_categories", ()),
            getattr(new_rules, "custom_categories", {}),
        )
    )
    for old_key, old_cfg in old_custom.items():
        if not isinstance(old_cfg, dict):
            continue
        old_bindings = old_cfg.get("series_bindings")
        if not isinstance(old_bindings, dict) or not old_bindings:
            continue
        if old_key in new_disabled:
            continue
        new_cfg = new_custom.get(old_key)
        if not isinstance(new_cfg, dict):
            raise ValueError("关键字段缺失：custom_categories 带 series_bindings 的原有品类")
        new_bindings = new_cfg.get("series_bindings")
        if not isinstance(new_bindings, dict) or not new_bindings:
            raise ValueError(
                "关键字段缺失：custom_categories series_bindings（原有系列绑定不能漏写）"
            )
        new_by_norm = {
            _normalize_series_key(k): (k, v)
            for k, v in new_bindings.items()
            if isinstance(k, str) and isinstance(v, dict)
        }
        for old_child, old_entry in old_bindings.items():
            if not isinstance(old_entry, dict):
                continue
            norm_child = _normalize_series_key(old_child)
            new_pair = new_by_norm.get(norm_child)
            if new_pair is None:
                raise ValueError(
                    "关键字段缺失：custom_categories series_bindings 原有子品牌绑定不能漏写"
                )
            new_entry = new_pair[1]
            old_parent = str(old_entry.get("parent") or "").strip()
            new_parent = str(new_entry.get("parent") or "").strip()
            if _normalize_series_key(old_parent) != _normalize_series_key(new_parent):
                raise ValueError(
                    "关键字段冲突：custom_categories series_bindings 原有子品牌父品牌不能放宽或改动"
                )
            old_req = old_entry.get("required_title")
            if isinstance(old_req, str) and old_req.strip():
                new_req = new_entry.get("required_title")
                if not isinstance(new_req, str) or not new_req.strip():
                    raise ValueError(
                        "关键字段缺失：custom_categories series_bindings 原有 required_title 限制不能漏写"
                    )
                if _normalize_series_key(old_req) != _normalize_series_key(new_req):
                    raise ValueError(
                        "关键字段冲突：custom_categories series_bindings 原有 required_title 不能改动"
                    )

    # v1.1.22: protect configured global product exclusions once enabled.
    def _norm_ge_term(value: Any) -> str:
        return _normalize_series_key(value)

    old_ge = getattr(old_rules, "global_product_exclusions", {}) or {}
    new_ge = getattr(new_rules, "global_product_exclusions", {}) or {}
    if not isinstance(old_ge, dict):
        old_ge = {}
    if not isinstance(new_ge, dict):
        new_ge = {}
    old_ge_active = bool(
        old_ge.get("terms") or old_ge.get("series_only") or old_ge.get("frozen_raw_pork")
    )
    if old_ge_active:
        if "global_product_exclusions" not in new_present:
            raise ValueError(
                "关键字段缺失：global_product_exclusions（已启用的全局商品排除配置不能漏写）"
            )
        if not isinstance(new_ge, dict) or not new_ge:
            raise ValueError("关键字段冲突：global_product_exclusions 无效或为空")
        old_terms = [str(x) for x in (old_ge.get("terms") or []) if str(x or "").strip()]
        new_terms_norm = {
            _norm_ge_term(x) for x in (new_ge.get("terms") or []) if str(x or "").strip()
        }
        for term in old_terms:
            if _norm_ge_term(term) not in new_terms_norm:
                raise ValueError(
                    "关键字段缺失：global_product_exclusions.terms 原有排除词不能漏写"
                )
        if bool(old_ge.get("frozen_raw_pork")):
            if new_ge.get("frozen_raw_pork") is not True:
                raise ValueError(
                    "关键字段缺失：global_product_exclusions.frozen_raw_pork 原已启用不能关闭"
                )
        old_series = old_ge.get("series_only")
        if isinstance(old_series, dict) and old_series:
            new_series = new_ge.get("series_only")
            if not isinstance(new_series, dict) or not new_series:
                raise ValueError(
                    "关键字段缺失：global_product_exclusions.series_only 原有系列限制不能漏写"
                )
            for key in ("category", "brand", "parent", "required_title"):
                old_val = str(old_series.get(key) or "").strip()
                new_val = str(new_series.get(key) or "").strip()
                if not new_val or _norm_ge_term(old_val) != _norm_ge_term(new_val):
                    raise ValueError(
                        f"关键字段冲突：global_product_exclusions.series_only.{key} 不能丢失或改动"
                    )
            old_aliases = {
                _norm_ge_term(x) for x in (old_series.get("parent_aliases") or []) if str(x or "").strip()
            }
            new_aliases = {
                _norm_ge_term(x) for x in (new_series.get("parent_aliases") or []) if str(x or "").strip()
            }
            if not old_aliases.issubset(new_aliases):
                raise ValueError(
                    "关键字段缺失：global_product_exclusions.series_only.parent_aliases 原有别名不能漏写"
                )

    # v1.1.13: protect enabled radar gate/radar switches/caps/keywords against
    # accidental omission, while explicit false/empty/disable remains legal.
    for field_name, default_value in (
        ("require_spec_unit_in_gate", False),
        ("below_lower_bound_broadcast", False),
        ("below_lower_bound_daily_public_cap", 3),
        ("relative_anomaly_ratio", 0.0),
        ("brand_deal_cooldown_minutes", 0),
    ):
        if field_name in new_present:
            continue
        if field_name not in set(old_meta.get("present_keys") or set()):
            continue
        old_value = getattr(old_rules, field_name, default_value)
        if old_value != default_value:
            raise ValueError(f"关键字段缺失：{field_name}（原先已设置的非默认限制不能因漏写而消失）")
    old_radar = getattr(old_rules, "steal_radar", {}) or {}
    new_radar = getattr(new_rules, "steal_radar", {}) or {}
    if not isinstance(old_radar, dict):
        old_radar = {}
    if not isinstance(new_radar, dict):
        new_radar = {}
    old_steal_present = set(old_meta.get("steal_present_keys") or set())
    new_steal_present = set(new_meta.get("steal_present_keys") or set())
    old_steal_mapping = bool(old_meta.get("steal_mapping_present")) or bool(old_steal_present)
    if old_steal_mapping:
        if not new_meta.get("steal_mapping_present"):
            raise ValueError(
                "关键字段缺失：steal_radar（显式关闭请在映射中写 enabled: false）"
            )
        if "enabled" not in new_steal_present:
            raise ValueError("关键字段缺失：steal_radar.enabled（原先已有雷达配置）")
    new_explicit_off = (
        "enabled" in new_steal_present and not bool(new_radar.get("enabled", False))
    )
    if (
        bool(old_radar.get("enabled", False))
        and not bool(new_radar.get("enabled", False))
        and "enabled" not in new_steal_present
    ):
        raise ValueError("关键开关缺失：steal_radar.enabled（原先已开启）")
    if old_steal_mapping and not new_explicit_off:
        for key in sorted(old_steal_present):
            if key not in new_steal_present:
                raise ValueError(
                    f"关键字段缺失：steal_radar.{key}（启用中不能因漏写放宽或丢失配置）"
                )

    old_cover_mode = getattr(old_rules, "wecom_cover_mode", "off")
    if old_cover_mode == "poster_v2" and "wecom_cover_mode" not in new_present:
        raise ValueError(
            "关键字段缺失：wecom_cover_mode（原先已开启 WeCom 海报封面；显式写 \"off\" 可关闭）"
        )

    if (
        old_rules.strict_brand_whitelist
        and not new_rules.strict_brand_whitelist
        and "strict_brand_whitelist" not in new_present
    ):
        raise ValueError("关键开关缺失：strict_brand_whitelist（原先已开启）")

    if (
        settings.dairy_import_only is None
        and bool(old_rules.dairy_import_only)
        and not bool(new_rules.dairy_import_only)
        and "dairy_import_only" not in new_present
    ):
        raise ValueError("关键开关缺失：dairy_import_only（原先已开启）")

    guarded_fields = (
        "gate_blocklist", "paper_keywords", "paper_allowed_brands",
        "kitchen_paper_allowed_brands", "wash_keywords", "wash_domestic_brands",
        "wash_import_brands", "wash_import_clues",
        "hard_blacklist", "whitelist", "dairy_keywords", "dairy_domestic_brands",
        "dairy_import_brands", "dairy_import_clues", "cold_start_baselines",
        "category_hints", "brand_aliases", "controlled_categories",
    )
    for field_name in guarded_fields:
        if not bool(getattr(old_rules, field_name, None)):
            continue
        if bool(getattr(new_rules, field_name, None)):
            continue
        if field_name not in new_present:
            raise ValueError(
                f"关键字段缺失：{field_name}（原先已启用的限制不能因漏写而消失）"
            )

    old_disabled = {
        c for c in (getattr(old_rules, "disabled_categories", []) or []) if c in old_valid
    }
    new_disabled = {
        c for c in (getattr(new_rules, "disabled_categories", []) or []) if c in new_valid
    }
    if old_disabled and not new_disabled:
        if "disabled_categories" not in new_present:
            raise ValueError("关键字段缺失：disabled_categories（原先停用品类不能因漏写而消失）")
        if getattr(new_rules, "disabled_categories", None):
            raise ValueError("名单类型错误：disabled_categories 中没有有效的已注册品类")

    for field_name in ("category_allowed_brands", "category_blocked_terms"):
        old_keys = _valid_category_map_keys(old_rules, field_name, old_valid)
        old_still_valid = old_keys & new_valid
        if not old_still_valid:
            continue
        new_keys = _valid_category_map_keys(new_rules, field_name, new_valid)
        if new_keys:
            continue
        if field_name not in new_present:
            raise ValueError(
                f"关键字段缺失：{field_name}（原先已启用的限制不能因漏写而消失）"
            )
        if getattr(new_rules, field_name, None):
            raise ValueError(f"名单类型错误：{field_name} 的有效品类限制全部消失")


def _read_reload_candidate(
    target: Path,
    old_snapshot: RuntimeRulesSnapshot | None,
    old_meta: dict[str, Any],
    settings: Settings,
) -> tuple[RuleSet, dict[str, Any], list[str]]:
    try:
        text = target.read_text(encoding="utf-8")
    except OSError as exc:
        raise ValueError(f"规则文件读取失败（{type(exc).__name__}）") from None
    rules, meta = parse_rules_text(text, strict_types=True)
    _validate_reload_transition(old_snapshot, old_meta, rules, meta, settings)
    warnings = _collect_rule_warnings(rules)
    return rules, meta, warnings


async def reload_runtime_rules(app: FastAPI) -> dict[str, Any]:
    """Serialized safe reload of ONE file into a fresh immutable runtime snapshot."""
    lock = getattr(app.state, "rules_reload_lock", None)
    if lock is None:
        lock = asyncio.Lock()
        app.state.rules_reload_lock = lock
    async with lock:
        settings: Settings = app.state.settings
        old_snapshot = getattr(app.state, "rules_snapshot", None)
        old_meta = getattr(app.state, "rules_meta", {}) or {}
        if old_snapshot is None and getattr(app.state, "rules", None) is not None:
            legacy_rules = app.state.rules
            old_snapshot = _make_rules_snapshot(
                legacy_rules,
                rules_used=str(getattr(app.state, "rules_used", "") or ""),
                rules_warning=getattr(app.state, "rules_warning", None),
                meta=old_meta,
                source="legacy",
            )
        target = getattr(app.state, "rules_reload_target", None)
        if target is None:
            target = _resolve_reload_target(settings)
        target = Path(target)
        try:
            new_rules, new_meta, warnings = await asyncio.to_thread(
                _read_reload_candidate, target, old_snapshot, old_meta, settings
            )
            # Apply non-None env override to the new object BEFORE publishing (new
            # object is not shared yet; old snapshot is never mutated).
            if settings.dairy_import_only is not None:
                new_rules.dairy_import_only = bool(settings.dairy_import_only)
            snapshot = _make_rules_snapshot(
                new_rules,
                rules_used=str(target),
                rules_warning=None,
                meta=new_meta,
                warnings=warnings,
                source="rules",
            )
            _publish_rules_snapshot(app, snapshot, meta=new_meta, target=target)
            dispatcher = getattr(app.state, "dispatcher", None)
            if dispatcher is not None:
                try:
                    cleanup_async = getattr(dispatcher, "cleanup_rule_based_tasks_async", None)
                    if callable(cleanup_async):
                        cancelled = await cleanup_async(int(time.time()))
                    else:
                        cleanup = getattr(dispatcher, "_cleanup_rule_based_tasks", None)
                        cancelled = await asyncio.to_thread(cleanup, int(time.time())) if callable(cleanup) else 0
                    if cancelled:
                        dispatcher.wake()
                except Exception:
                    logger.debug("规则重载后清理雷达/异常卡任务失败（已忽略）", exc_info=True)
        except Exception as exc:
            reason = _safe_rule_error(exc)
            logger.warning("规则重载失败（已保留原规则）：%s", reason)
            old_info = (
                old_snapshot.rules_info if old_snapshot is not None else {}
            ) or {}
            actual_cover_mode = (
                getattr(old_snapshot, "wecom_cover_mode", "off")
                if old_snapshot is not None else "off"
            )
            return {
                "ok": False,
                "error": reason,
                "reason": reason,
                "summary": f"重载失败，继续使用原规则（{reason}）",
                "builtin_enabled": old_info.get("builtin_enabled", 0),
                "custom_enabled": old_info.get("custom_enabled", 0),
                "brand_deal_cooldown_minutes": old_info.get(
                    "brand_deal_cooldown_minutes", 0
                ),
                "wecom_cover_mode": actual_cover_mode,
                "wecom_cover_daily_cap": int(
                    getattr(old_snapshot, "wecom_cover_daily_cap", 0)
                    if old_snapshot is not None else 0
                ),
                "wecom_cover_monthly_cap": int(
                    getattr(old_snapshot, "wecom_cover_monthly_cap", 0)
                    if old_snapshot is not None else 0
                ),
                "warnings_total": old_info.get("warnings_total", 0),
                "warnings": [],
            }
        if warnings:
            _warn_unknown_rule_categories(new_rules)
        logger.info("规则重载成功：%s", snapshot.rules_info.get("summary"))
        result = dict(snapshot.rules_info)
        result["ok"] = True
        result["reloaded"] = True
        return result


async def _maybe_close(obj: Any) -> None:
    if obj is None:
        return
    close = getattr(obj, "aclose", None)
    if close is None:
        return
    try:
        await close()
    except Exception:  # pragma: no cover
        pass


def _schedule_background(app: FastAPI, coro: Any, *, name: str) -> asyncio.Task[Any]:
    """Track fire-and-forget background tasks so they are cancelled cleanly on shutdown."""
    tasks: set[asyncio.Task[Any]] = app.state.background_tasks
    task = asyncio.create_task(coro, name=name)
    tasks.add(task)

    def _done(t: asyncio.Task[Any]) -> None:
        tasks.discard(t)
        if t.cancelled():
            return
        exc = t.exception()
        if exc is not None:  # pragma: no cover - defensive
            logger.error("后台任务 %s 异常退出：%s", t.get_name(), type(exc).__name__)

    task.add_done_callback(_done)
    return task


def _deal_from_event_row(row: dict[str, Any]) -> Any:
    """Rebuild RawDeal from the durably persisted raw payload."""
    raw_payload = str(row.get("raw_payload") or "")
    payload = _parse_payload(raw_payload, None)
    deal = parse_xianbao_payload(payload, raw_text=raw_payload)
    if not deal.source and row.get("source"):
        deal = deal.model_copy(update={"source": str(row.get("source"))})
    return deal


def _prefilter_tag_from_pending_reason(reason: str) -> str:
    text = str(reason or "")
    marker = "prefilter:"
    if marker in text:
        return text.split(marker, 1)[1].strip() or "none"
    return "none"


_STEPS_SPEC_PRICE_RE = re.compile(
    r"(?:\d+(?:\.\d+)?\s*(?:g|kg|ml|l|斤|克|千克|公斤|毫升|升|抽|卷|颗|粒|片|袋|包|盒|瓶|支|件|个))"
    r"|(?:[¥￥]\s*\d+(?:\.\d+)?)"
    r"|(?:\d+(?:\.\d+)?\s*元)",
    re.IGNORECASE,
)


def _steps_have_spec_or_price(steps: list[str] | None) -> bool:
    for step in steps or []:
        if _STEPS_SPEC_PRICE_RE.search(str(step or "")):
            return True
    return False


def _norm_info_text(value: Any) -> str:
    text = str(value or "").casefold()
    return re.sub(r"[\s，,。.;；:：!！?？()（）\[\]【】\-_/|]+", "", text)


def _steps_add_new_info(deal: RawDeal, steps: list[str] | None) -> bool:
    """Skip the second LLM call when fetched steps add no new spec/price evidence."""
    step_list = [str(s or "").strip() for s in (steps or []) if str(s or "").strip()]
    if not step_list:
        return False
    combined = " ".join([
        str(getattr(deal, "title", "") or ""),
        str(getattr(deal, "summary", "") or ""),
        str(getattr(deal, "content", "") or ""),
        str(getattr(deal, "category_raw", "") or ""),
        str(getattr(deal, "price_raw", "") or ""),
        str(getattr(deal, "history_low", "") or ""),
    ])
    orig_norm = _norm_info_text(combined)
    for step in step_list:
        for match in _STEPS_SPEC_PRICE_RE.finditer(step):
            token = _norm_info_text(match.group(0))
            if token and token not in orig_norm:
                return True
    return False


def _needs_steps_reprice(outcome: Any, deal: Any, media: Any) -> bool:
    """Only SMZDM-fetched steps for an initially spec-incomplete quote qualify (once)."""
    if media is None or not getattr(media, "buy_steps", None):
        return False
    ref = getattr(media, "ref", None)
    source = str(getattr(ref, "source", "") or "")
    if source and source != "smzdm":
        return False
    steps = getattr(media, "buy_steps", None)
    if not _steps_have_spec_or_price(steps):
        return False
    if not _steps_add_new_info(deal, steps):
        return False
    calc = getattr(outcome, "calc", None)
    if calc is None:
        return False
    if (
        getattr(calc, "ok", False)
        and getattr(calc, "order_total_known", False)
        and getattr(calc, "ledger_eligible", False)
        and not getattr(calc, "display_only", False)
    ):
        return False
    return str(getattr(calc, "invalid_reason", "") or "") in SPEC_WARNING_REASONS


def _deal_with_post_steps(deal: RawDeal, steps: list[str] | None) -> RawDeal:
    lines: list[str] = []
    for idx, step in enumerate(steps or [], start=1):
        text = " ".join(str(step or "").split())
        if text:
            lines.append(f"{idx}. {text}")
    if not lines:
        return deal
    block = "原帖怎么买步骤：\n" + "\n".join(lines)
    if len(block) > 900:
        block = block[:900]
    base = str(deal.summary or "").strip()
    if base:
        room = max(0, 1000 - len(block) - 1)
        prefix = base[:room].rstrip() if room > 0 else ""
        summary = (prefix + "\n" + block) if prefix else block
    else:
        summary = block
    summary = summary[:1000]
    return deal.model_copy(update={"summary": summary})


def _reprice_improved(outcome: Any) -> bool:
    calc = getattr(outcome, "calc", None)
    return bool(
        getattr(outcome, "decision", "") == DECISION_ANALYZED
        and calc is not None
        and getattr(calc, "ok", False)
        and getattr(calc, "order_total_known", False)
        and getattr(calc, "ledger_eligible", False)
        and not getattr(calc, "display_only", False)
    )


def _reprice_contradicts(outcome: Any) -> bool:
    """True when reprice supplies explicit counter-evidence; never keep stale initial."""
    if getattr(outcome, "relative_anomaly", False):
        return True
    decision = str(getattr(outcome, "decision", "") or "")
    reason = str(getattr(outcome, "reason", "") or "")
    if decision == DECISION_DROPPED_UNPRICEABLE and reason in PRICE_CONFLICT_REASONS:
        return True
    if decision == DECISION_DROPPED_RULE and reason == GLOBAL_EXCLUDED_REASON:
        return True
    return False


async def _send_llm_config_alert(app: FastAPI, *, status_code: int | None, event_id: int) -> None:
    """One Chinese TG alert per config-error signature per 24h (never leaks secrets)."""
    settings: Settings = app.state.settings
    key = f"alert:llm:config:{status_code or 'unknown'}"
    try:
        claimed = await asyncio.to_thread(
            claim_system_alert, settings.db_path, key, int(time.time()), 86400
        )
    except Exception:
        logger.exception("记录 DeepSeek 配置告警节流失败")
        return
    if not claimed:
        return
    bot = getattr(app.state, "bot", None)
    if bot is None:
        return
    code_text = f"HTTP {status_code}" if status_code else "配置缺失"
    text = (
        f"⚠️ DeepSeek 接口配置异常（{code_text}），已停止对该条重试，24 小时内不再重复提醒。"
        "请核对 DEEPSEEK_API_KEY、模型名或账户余额；线报原文已落盘保存（事件 #%s）。" % event_id
    )
    try:
        await bot.send_message(text)
    except Exception:
        logger.warning("DeepSeek 配置异常提醒发送失败")


async def _prepare_wecom_final_image(
    media_fetcher: Any,
    trusted_product_image: Any,
    card_snapshot: Any,
    *,
    source_kind: str,
    deadline: float | None = None,
    clock: Any = None,
) -> Any:
    """Verify/reuse the exact final WeCom image object without touching TG cache."""
    if trusted_product_image is None or not isinstance(card_snapshot, dict):
        return None
    orig_url = getattr(trusted_product_image, "url", None)
    if not isinstance(orig_url, str) or not orig_url:
        return None
    snap_main = card_snapshot.get("main_image_url") or ""
    if not isinstance(snap_main, str) or orig_url != snap_main:
        return None
    if not image_dimensions_ok(trusted_product_image):
        return None
    unwrapped = unwrap_trusted_wecom_image_url(orig_url)
    if not unwrapped:
        return None
    try:
        orig_host = (urllib.parse.urlsplit(orig_url).hostname or "").lower()
    except ValueError:
        return None
    is_proxy = orig_host in WECOM_IMAGE_PROXY_HOSTS
    if source_kind == "webhook" and not is_proxy:
        if not wecom_webhook_direct_image_allowed(orig_url):
            return None
    if is_wecom_detail_image_collision(card_snapshot, orig_url, unwrapped):
        return None
    if not is_proxy:
        # Direct original == final URL; the already downloaded trusted object is
        # the verified credential and must not trigger another request.
        return trusted_product_image
    verify_fn = getattr(media_fetcher, "verify_wecom_cover_image", None)
    if not callable(verify_fn):
        return None
    try:
        final_image = await verify_fn(unwrapped, deadline=deadline)
    except asyncio.CancelledError:
        raise
    except Exception as exc:
        logger.debug("企微封面最终图核验异常（已降级文字卡）：%s", type(exc).__name__)
        return None
    if final_image is None:
        return None
    if getattr(final_image, "url", None) != unwrapped:
        return None
    if not image_dimensions_ok(final_image):
        return None
    if is_wecom_detail_image_collision(card_snapshot, getattr(final_image, "url", None)):
        return None
    return final_image


def _current_app_rules_snapshot(app: FastAPI) -> RuntimeRulesSnapshot | None:
    snapshot = getattr(app.state, "rules_snapshot", None)
    if isinstance(snapshot, RuntimeRulesSnapshot):
        return snapshot
    rules = getattr(app.state, "rules", None)
    if rules is None:
        return None
    state_dairy = getattr(app.state, "dairy_import_only", None)
    if state_dairy is not None and bool(getattr(rules, "dairy_import_only", False)) != bool(state_dairy):
        rules = replace(rules, dairy_import_only=bool(state_dairy))
    used = str(getattr(app.state, "rules_used", "") or "")
    warning = getattr(app.state, "rules_warning", None)
    warnings = _collect_rule_warnings(rules)
    return _make_rules_snapshot(
        rules,
        rules_used=used,
        rules_warning=warning,
        meta=getattr(app.state, "rules_meta", {}) or {},
        warnings=warnings,
        source="legacy",
    )


async def _drop_recovered_pending_event(
    app: FastAPI,
    *,
    event_id: int,
    decision: str,
    reason: str,
    snapshot: RuntimeRulesSnapshot,
    runtime: Settings,
    watch_direct: dict[str, Any] | None = None,
    deal: Any = None,
) -> None:
    """Finalize a recovered pending event dropped by re-checked gates (no LLM quota)."""
    db_path = runtime.db_path
    now = int(time.time())
    if decision == DECISION_DROPPED_GATE and watch_direct is not None:
        try:
            result = await asyncio.to_thread(
                commit_event_outcome,
                db_path,
                event_id=event_id,
                decision=decision,
                reason=reason,
                now=now,
                prompt_version=snapshot.prompt_version,
                calc_version=CALC_VERSION,
                watch_direct=watch_direct,
            )
            watch_result = result.get("watch_result") or {}
            if watch_result.get("queued"):
                dispatcher = getattr(app.state, "dispatcher", None)
                if dispatcher is not None:
                    dispatcher.wake()
                if deal is not None:
                    try:
                        await asyncio.to_thread(
                            mark_steal_seen, db_path, identity_from_deal(deal), now
                        )
                    except Exception:
                        pass
        except Exception:
            logger.exception("恢复事件 #%s 门禁落盘失败", event_id)
            return
        _submit_recovered_radar_candidate(app, deal, decision=decision, reason=reason, snapshot=snapshot)
        return
    await asyncio.to_thread(
        update_event_result,
        db_path,
        event_id,
        decision=decision,
        reason=reason,
        now=now,
        prompt_version=snapshot.prompt_version,
        calc_version=CALC_VERSION,
    )
    if decision == DECISION_DROPPED_GATE:
        _submit_recovered_radar_candidate(app, deal, decision=decision, reason=reason, snapshot=snapshot)


def _submit_recovered_radar_candidate(
    app: FastAPI,
    deal: Any,
    *,
    decision: str,
    reason: str,
    snapshot: RuntimeRulesSnapshot,
) -> None:
    """Post-commit radar handover for recovered dropped-gate events (no network)."""
    if deal is None or decision != DECISION_DROPPED_GATE:
        return
    manager = getattr(app.state, "radar_manager", None)
    if manager is None:
        return
    try:
        manager.submit_webhook_candidate(
            deal,
            decision=decision,
            reason=reason,
            snapshot=snapshot,
            origin="webhook",
        )
    except Exception:
        logger.debug("恢复事件雷达候选提交失败（已忽略）", exc_info=True)


async def _process_pending_event(
    app: FastAPI,
    event_id: int,
    rules_snapshot: RuntimeRulesSnapshot | None = None,
) -> None:
    """Background worker: cache reuse / DeepSeek -> pricing -> ledger -> atomic enqueue."""
    settings: Settings = app.state.settings
    db_path = settings.db_path
    snapshot_map = getattr(app.state, "event_rules_snapshots", None)
    pre_snapshot = rules_snapshot
    if pre_snapshot is None and isinstance(snapshot_map, dict):
        pre_snapshot = snapshot_map.get(int(event_id))
    try:
        row = await asyncio.to_thread(claim_pending_event, db_path, event_id)
    except asyncio.CancelledError:
        raise
    except Exception:
        logger.exception("领取待处理事件 #%s 失败", event_id)
        return
    if isinstance(snapshot_map, dict):
        snapshot_map.pop(int(event_id), None)
    if row is None:
        return

    recovery_mode = pre_snapshot is None
    snapshot = pre_snapshot
    if snapshot is None:
        # Restart/legacy path: no inbound snapshot survived; take current rules ONCE after claim.
        snapshot = _current_app_rules_snapshot(app)
    if snapshot is None:
        snapshot = _make_rules_snapshot(
            RuleSet(),
            rules_used="",
            rules_warning=None,
            meta={},
            warnings=[],
            source="legacy",
        )
    event_rules_snapshot = snapshot
    prompt_version = snapshot.prompt_version
    runtime_rules = snapshot.rules
    custom_categories = snapshot.custom_categories
    disabled_categories = snapshot.disabled_categories
    cold_start_baselines = snapshot.cold_start_baselines
    effective_dairy_import_only = bool(snapshot.dairy_import_only)
    effective_brand_cooldown_minutes = int(
        getattr(event_rules_snapshot, "brand_deal_cooldown_minutes", 0) or 0
    )

    try:
        deal = _deal_from_event_row(row)
    except Exception as exc:
        logger.warning("待处理事件 #%s 原文重建失败：%s", event_id, type(exc).__name__)
        await asyncio.to_thread(
            update_event_result,
            db_path,
            event_id,
            decision=DECISION_SAMPLED,
            reason="llm_error:payload_rebuild",
            now=int(time.time()),
            prompt_version=prompt_version,
            calc_version=CALC_VERSION,
        )
        return

    runtime: Settings = settings
    chat_id = (
        int(runtime.tg_allowed_chat_id)
        if runtime.tg_enabled and runtime.tg_allowed_chat_id is not None
        else None
    )
    if recovery_mode:
        # Re-apply necessary local gates BEFORE spending model quota. Never re-run raw
        # ingestion/dedup/side effects; event is already claimed uniquely.
        try:
            dynamic_keywords = await asyncio.to_thread(list_dynamic_blocklist, db_path)
        except Exception:
            dynamic_keywords = []
        dynamic_hit = find_dynamic_block(deal.title, deal.summary, dynamic_keywords) if dynamic_keywords else ""
        if dynamic_hit:
            await _drop_recovered_pending_event(
                app, event_id=event_id, decision=DECISION_DROPPED_DYNAMIC_BLOCK,
                reason=f"dynamic_block:{dynamic_hit}", snapshot=snapshot, runtime=runtime,
                deal=deal,
            )
            return
    # v1.1.22: global product exclusions / pre-model price ambiguity always guard
    # direct, cached, recovered and step-repriced paths before spending model quota.
    if global_product_exclusion_reason(
        title=getattr(deal, "title", "") or "",
        summary=getattr(deal, "summary", "") or "",
        content=getattr(deal, "content", "") or "",
        rules=runtime_rules,
    ):
        await _drop_recovered_pending_event(
            app, event_id=event_id, decision=DECISION_DROPPED_RULE,
            reason=GLOBAL_EXCLUDED_REASON, snapshot=snapshot, runtime=runtime,
            deal=deal,
        )
        return
    pre_model_price = detect_pre_model_price_conflict(
        getattr(deal, "title", "") or "",
        getattr(deal, "summary", "") or "",
        getattr(deal, "price_raw", "") or "",
    )
    if pre_model_price:
        await _drop_recovered_pending_event(
            app, event_id=event_id, decision=DECISION_DROPPED_UNPRICEABLE,
            reason=pre_model_price, snapshot=snapshot, runtime=runtime,
            deal=deal,
        )
        return
    if recovery_mode:
        prefilter_result = evaluate(deal, runtime_rules)
        if prefilter_result.blacklist_hits:
            await _drop_recovered_pending_event(
                app, event_id=event_id, decision=DECISION_DROPPED_RULE,
                reason="blacklist:" + ",".join(prefilter_result.blacklist_hits),
                snapshot=snapshot, runtime=runtime, deal=deal,
            )
            return
        gate_reason = evaluate_gates(deal, runtime_rules)
        if gate_reason == GLOBAL_EXCLUDED_REASON:
            await _drop_recovered_pending_event(
                app, event_id=event_id, decision=DECISION_DROPPED_RULE,
                reason=GLOBAL_EXCLUDED_REASON, snapshot=snapshot, runtime=runtime,
                deal=deal,
            )
            return
        if gate_reason in PRICE_CONFLICT_REASONS:
            await _drop_recovered_pending_event(
                app, event_id=event_id, decision=DECISION_DROPPED_UNPRICEABLE,
                reason=gate_reason, snapshot=snapshot, runtime=runtime,
                deal=deal,
            )
            return
        if gate_reason:
            watch_direct = {
                "title": deal.title,
                "url": deal.url,
                "price_raw": deal.price_raw,
                "summary": deal.summary,
                "content": deal.content,
                "source": deal.source,
                "rules": runtime_rules,
                "dry_run": runtime.dry_run,
                "owner_chat_id": runtime.tg_allowed_chat_id,
                "broadcast_chat_ids": runtime.tg_broadcast_chat_ids,
                "watch_broadcast_enabled": bool(runtime.watch_broadcast_enabled),
                "wecom_context": watch_outlet_context(
                    runtime, getattr(app.state, "wecom_client", None)
                ),
                "now": int(time.time()),
            }
            await _drop_recovered_pending_event(
                app, event_id=event_id, decision=DECISION_DROPPED_GATE,
                reason=f"gate:{gate_reason}", snapshot=snapshot, runtime=runtime,
                watch_direct=watch_direct, deal=deal,
            )
            return

    fallback_reason = f"prefilter:{_prefilter_tag_from_pending_reason(row.get('reason') or '')}"
    deepseek = getattr(app.state, "deepseek", None)
    llm_model = str(getattr(deepseek, "model", "") or runtime.deepseek_model) if deepseek is not None else runtime.deepseek_model
    if deepseek is None:
        await asyncio.to_thread(
            update_event_result,
            db_path,
            event_id,
            decision=DECISION_SAMPLED,
            reason=fallback_reason,
            now=int(time.time()),
            llm_model=llm_model,
            prompt_version=prompt_version,
            calc_version=CALC_VERSION,
        )
        return

    # 1) Parse-cache reuse keyed by ALL six model inputs + model/prompt/calc versions.
    cache_key = build_parse_cache_key_for_deal(
        deal,
        llm_model=llm_model,
        prompt_version=prompt_version,
        calc_version=CALC_VERSION,
    )
    analysis = None
    cache_hit = False
    cached_model: str | None = None
    if cache_key:
        try:
            cached = await asyncio.to_thread(get_parse_cache, db_path, cache_key)
        except Exception:
            cached = None
        if cached:
            try:
                analysis = parse_analysis_json(str(cached.get("llm_json") or ""))
                cache_hit = True
                cached_model = str(cached.get("llm_model") or "") or None
            except Exception:
                analysis = None
                cache_hit = False

    # 2) DeepSeek atomic extraction with persistent daily cap.
    if not cache_hit:
        def quota_check() -> tuple[bool, int, int, bool]:
            return reserve_llm_call(db_path, beijing_day(int(time.time())), runtime.daily_llm_cap)

        try:
            analysis = await call_deepseek_analyze(
                deepseek,
                deal,
                custom_categories=custom_categories,
                disabled_categories=disabled_categories,
                quota_check=quota_check,
            )
        except asyncio.CancelledError:
            raise
        except LLMCapExceeded as exc:
            logger.warning("DeepSeek 今日调用达到上限：%d/%d，暂停调用并降级采样", exc.used, exc.cap)
            if exc.first_hit:
                bot = getattr(app.state, "bot", None)
                if bot is not None:
                    try:
                        await bot.send_message(
                            f"⚠️ DeepSeek 今日调用已达上限（{exc.used}/{exc.cap}），已暂停自动解析，明日自动恢复；期间新线报仅本地门禁后采样落盘。"
                        )
                    except Exception:
                        logger.warning("DeepSeek 熔断提醒发送失败")
            await asyncio.to_thread(
                update_event_result,
                db_path,
                event_id,
                decision=DECISION_SAMPLED,
                reason="llm_cap_reached",
                now=int(time.time()),
                llm_model=llm_model,
                prompt_version=prompt_version,
                calc_version=CALC_VERSION,
            )
            return
        except LLMConfigError as exc:
            reason = llm_error_reason(exc)
            logger.error("DeepSeek 配置错误（HTTP %s，不重试）事件 #%s", exc.status_code, event_id)
            await _send_llm_config_alert(app, status_code=exc.status_code, event_id=event_id)
            await asyncio.to_thread(
                update_event_result,
                db_path,
                event_id,
                decision=DECISION_SAMPLED,
                reason=reason,
                now=int(time.time()),
                llm_model=llm_model,
                prompt_version=prompt_version,
                calc_version=CALC_VERSION,
            )
            return
        except LLMParseError as exc:
            reason = llm_error_reason(exc)
            if reason.startswith("llm_config_error"):
                # Also treat config-looking LLMParseError (e.g. wrapped HTTP 400/401/403) as
                # non-retryable config failure and alert once.
                logger.error("DeepSeek 配置错误（不重试）事件 #%s：%s", event_id, reason)
                match = re.search(r"http_(\d{3})", reason)
                await _send_llm_config_alert(
                    app, status_code=int(match.group(1)) if match else None, event_id=event_id
                )
            else:
                logger.warning("DeepSeek 抽取失败（已降级采样落盘）事件 #%s：%s", event_id, reason)
            await asyncio.to_thread(
                update_event_result,
                db_path,
                event_id,
                decision=DECISION_SAMPLED,
                reason=reason,
                now=int(time.time()),
                llm_model=llm_model,
                prompt_version=prompt_version,
                calc_version=CALC_VERSION,
            )
            return
        except Exception as exc:
            reason = llm_error_reason(LLMParseError(type(exc).__name__, code="error"))
            logger.warning("DeepSeek 调用异常（已降级采样落盘）事件 #%s：%s", event_id, type(exc).__name__)
            await asyncio.to_thread(
                update_event_result,
                db_path,
                event_id,
                decision=DECISION_SAMPLED,
                reason=reason,
                now=int(time.time()),
                llm_model=llm_model,
                prompt_version=prompt_version,
                calc_version=CALC_VERSION,
            )
            return

    assert analysis is not None
    llm_json = analysis.model_dump_json()
    if cache_hit and cached_model:
        llm_model = cached_model
    if not cache_hit and cache_key:
        try:
            await asyncio.to_thread(
                put_parse_cache,
                db_path,
                cache_key,
                llm_json=llm_json,
                llm_model=llm_model,
                prompt_version=prompt_version,
                calc_version=CALC_VERSION,
                now=int(time.time()),
            )
        except Exception:
            logger.debug("写入解析缓存失败（已忽略）", exc_info=True)

    # 3) Deterministic pricing -> completed-day benchmark -> immutable ledger -> alert decision.
    finished_at = int(time.time())
    chat_id = (
        int(runtime.tg_allowed_chat_id)
        if runtime.tg_enabled and runtime.tg_allowed_chat_id is not None
        else None
    )
    try:
        outcome = await evaluate_analysis(
            db_path=db_path,
            deal=deal,
            analysis=analysis,
            now=finished_at,
            dry_run=runtime.dry_run,
            chat_id=chat_id,
            xianbao_client=getattr(app.state, "xianbao_client", None),
            llm_model=llm_model,
            region_province=runtime.user_region_province,
            region_city=runtime.user_region_city,
            region_hard_filter=runtime.region_hard_filter,
            persist=False,
            event_id=event_id,
            cold_start_baselines=cold_start_baselines,
            dairy_import_only=effective_dairy_import_only,
            rules=runtime_rules,
            custom_categories=custom_categories,
            prompt_version=prompt_version,
            brand_deal_cooldown_minutes=effective_brand_cooldown_minutes,
        )
    except asyncio.CancelledError:
        raise
    except Exception as exc:
        logger.exception("分析后处理异常，已降级采样落盘：%s", type(exc).__name__)
        await asyncio.to_thread(
            update_event_result,
            db_path,
            event_id,
            decision=DECISION_SAMPLED,
            reason="analysis_error",
            now=int(time.time()),
            llm_json=llm_json,
            llm_model=llm_model,
            prompt_version=prompt_version,
            calc_version=CALC_VERSION,
            cache_hit=cache_hit,
        )
        return

    purchase_suppressed = False
    if (
        outcome.notification is not None
        and outcome.notification.snapshot_data
        and outcome.notification.snapshot_data.get("purchase_rejected")
    ):
        purchase_suppressed = True
        outcome.notification = None

    # On-demand public SMZDM fetch + compliant 线报酷 native Webhook images fallback
    # Also retain original-post steps for a possible reprice of a silent candidate.
    media = None
    webhook_image = None
    final_product_image = None
    media_deadline: float | None = None
    media_clock = None
    media_fetcher = getattr(app.state, "media_fetcher", None)
    if (
        runtime.enable_photo_cards
        and not runtime.dry_run
        and (
            (outcome.notification is not None and outcome.notification.snapshot_data)
            or getattr(outcome, "steps_reprice_candidate", False)
        )
        and media_fetcher is not None
        and not bool(getattr(outcome, "brand_cooldown_suppressed", False))
    ):
        raw_clock = getattr(media_fetcher, "_clock", None)
        media_clock = raw_clock if callable(raw_clock) else time.monotonic
        media_deadline = float(media_clock()) + 2.5

        def _remaining_media_budget() -> float:
            if media_deadline is None:
                return 0.0
            remain = media_deadline - float(media_clock())
            return remain if remain > 0.05 else 0.0

        if getattr(deal, "url", ""):
            remaining = _remaining_media_budget()
            if remaining > 0:
                try:
                    media = await media_fetcher.fetch_for_card(deal.url, budget=remaining)
                except asyncio.CancelledError:
                    raise
                except Exception:
                    logger.debug("公开原帖取图/取步骤异常（已降级纯文字卡片）", exc_info=True)
                    media = None
        has_media_image = bool(
            media is not None
            and (
                getattr(media, "detail_image", None) is not None
                or getattr(media, "product_image", None) is not None
                or getattr(media, "detail_image_url", None)
                or getattr(media, "main_image_url", None)
            )
        )
        deal_images = [str(x) for x in (getattr(deal, "images", None) or []) if str(x or "").strip()]
        remaining = _remaining_media_budget()
        if (
            outcome.notification is not None
            and not has_media_image
            and deal_images
            and remaining > 0
            and callable(getattr(media_fetcher, "fetch_webhook_image", None))
        ):
            try:
                webhook_image = await media_fetcher.fetch_webhook_image(deal_images, budget=remaining)
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.debug("Webhook 合规备选图下载异常（已降级纯文字卡片）", exc_info=True)
                webhook_image = None
            if webhook_image is not None:
                image_url = str(getattr(webhook_image, "url", "") or "")
                if media is None:
                    media = CardMedia(
                        ref=None,
                        title=str(getattr(deal, "title", "") or ""),
                        product_image=webhook_image,
                        main_image_url=image_url or None,
                    )
                else:
                    media.product_image = webhook_image
                    media.main_image_url = image_url or None

    # Feature 1 (v1.1.5): an initially spec-incomplete SMZDM quote whose public original-post
    # steps contain spec/price facts is re-parsed ONCE through DeepSeek (same daily quota),
    # then deterministically priced/booked again to remove the "spec missing above, spec in
    # steps below" contradiction. Any failure keeps the original initial outcome.
    reprice_ok = False
    persist_deal = deal
    if (
        not purchase_suppressed
        and media is not None
        and deepseek is not None
        and _needs_steps_reprice(outcome, deal, media)
    ):
        try:
            steps_deal = _deal_with_post_steps(deal, getattr(media, "buy_steps", None))

            def reprice_quota_check() -> tuple[bool, int, int, bool]:
                return reserve_llm_call(
                    db_path, beijing_day(int(time.time())), runtime.daily_llm_cap
                )

            second_analysis = await call_deepseek_analyze(
                deepseek,
                steps_deal,
                custom_categories=custom_categories,
                disabled_categories=disabled_categories,
                quota_check=reprice_quota_check,
            )
            second_outcome = await evaluate_analysis(
                db_path=db_path,
                deal=steps_deal,
                analysis=second_analysis,
                now=finished_at,
                dry_run=runtime.dry_run,
                chat_id=chat_id,
                xianbao_client=getattr(app.state, "xianbao_client", None),
                llm_model=llm_model,
                region_province=runtime.user_region_province,
                region_city=runtime.user_region_city,
                region_hard_filter=runtime.region_hard_filter,
                persist=False,
                event_id=event_id,
                cold_start_baselines=cold_start_baselines,
                dairy_import_only=effective_dairy_import_only,
                rules=runtime_rules,
                custom_categories=custom_categories,
                prompt_version=prompt_version,
                brand_deal_cooldown_minutes=effective_brand_cooldown_minutes,
            )
            if _reprice_improved(second_outcome):
                outcome = second_outcome
                analysis = second_analysis
                llm_json = second_analysis.model_dump_json()
                cache_hit = False
                reprice_ok = True
                persist_deal = steps_deal
                logger.info(
                    "原帖怎么买步骤补算成功 event_id=%s ledger=%s kind=%s",
                    event_id,
                    second_outcome.ledger_action,
                    getattr(second_outcome.notification, "kind", None),
                )
            elif _reprice_contradicts(second_outcome):
                # v1.1.22: explicit counter-evidence from steps must not fall back
                # to a stale/wrong initial quote.
                outcome = second_outcome
                analysis = second_analysis
                llm_json = second_analysis.model_dump_json()
                cache_hit = False
                persist_deal = steps_deal
                logger.info(
                    "原帖怎么买步骤补算提供明确反证，已拒绝初判 event_id=%s reason=%s",
                    event_id,
                    getattr(second_outcome, "reason", ""),
                )
            else:
                logger.info("原帖怎么买步骤补算未改善，保留初判 event_id=%s", event_id)
        except asyncio.CancelledError:
            raise
        except LLMCapExceeded as exc:
            logger.warning(
                "原帖步骤补算达到今日调用上限（%d/%d），保留初判 event_id=%s",
                exc.used, exc.cap, event_id,
            )
        except LLMConfigError as exc:
            logger.warning(
                "原帖步骤补算配置错误（HTTP %s），保留初判 event_id=%s", exc.status_code, event_id
            )
        except Exception as exc:
            logger.warning(
                "原帖步骤补算失败，保留初判 event_id=%s：%s", event_id, type(exc).__name__
            )

    if (
        not purchase_suppressed
        and outcome.notification is not None
        and outcome.notification.snapshot_data
        and outcome.notification.snapshot_data.get("purchase_rejected")
    ):
        purchase_suppressed = True
        outcome.notification = None

    # Side effects are NOT written here: commit_event_outcome writes them once inside the
    # same BEGIN IMMEDIATE transaction as snapshot/queue/event completion (rollback on failure).
    reason = outcome.reason
    if purchase_suppressed:
        reason = f"{reason};purchase_step_rejected"
    if cache_hit:
        reason = f"{reason};cache=hit"
    if reprice_ok:
        reason = f"{reason};reprice=steps_ok"
    notification: dict[str, Any] | None = None
    card_snapshot: dict[str, Any] | None = None
    blb_flag = False
    is_relative_anomaly = bool(getattr(outcome, "relative_anomaly", False))
    if outcome.notification is not None:
        payload = outcome.notification
        blb_flag = bool(getattr(payload, "below_lower_bound", False))
        notification = {
            "chat_id": payload.chat_id,
            "html_text": payload.html_text,
            "reply_markup_json": payload.reply_markup_json,
            "kind": payload.kind,
            "dedup_key": payload.dedup_key,
            "unit_price": payload.unit_price,
            "ttl_seconds": 7200,
            "card_id": str(event_id),
            "ledger_eligible": bool(
                getattr(outcome.calc, "ledger_eligible", False)
            ) if outcome.calc is not None else True,
            "display_only": bool(
                getattr(outcome.calc, "display_only", False)
            ) if outcome.calc is not None else False,
        }
        if payload.snapshot_data:
            snapshot = dict(payload.snapshot_data)
            snapshot["card_id"] = str(event_id)
            snapshot["event_id"] = int(event_id)
            snapshot["chat_id"] = int(payload.chat_id)
            if media is not None:
                ref = getattr(media, "ref", None)
                post_id_value = None
                if ref is not None and getattr(ref, "post_id", None) is not None:
                    post_id_value = str(ref.post_id)
                if not post_id_value and getattr(deal, "url", ""):
                    smzdm_ref = validate_article_url(deal.url)
                    if smzdm_ref is not None:
                        post_id_value = str(smzdm_ref.post_id)
                if not post_id_value and getattr(deal, "url", ""):
                    xianbao_article_id = extract_xianbao_article_id(deal.url)
                    if xianbao_article_id:
                        post_id_value = str(xianbao_article_id)
                if not post_id_value and webhook_image is not None:
                    webhook_url = str(
                        getattr(webhook_image, "url", "") or getattr(media, "main_image_url", "") or ""
                    ).strip()
                    if webhook_url:
                        post_id_value = "wb:" + hashlib.sha256(webhook_url.encode("utf-8")).hexdigest()[:16]
                if post_id_value:
                    snapshot["post_id"] = post_id_value
                snapshot["detail_image_url"] = getattr(media, "detail_image_url", None)
                if getattr(media, "main_image_url", None) and getattr(media, "product_image", None) is not None:
                    snapshot["main_image_url"] = media.main_image_url
                if getattr(media, "buy_steps", None):
                    trusted_steps = [
                        str(s).strip() for s in (media.buy_steps or []) if str(s or "").strip()
                    ]
                    source_texts = [
                        getattr(deal, "title", "") or "",
                        getattr(deal, "summary", "") or "",
                        getattr(deal, "content", "") or "",
                        getattr(deal, "markdown", "") or "",
                    ]
                    safe_how, safe_steps, rejected_step = sanitize_purchase_fields(
                        model_how_to_buy=getattr(analysis, "how_to_buy", "") or "",
                        source_texts=source_texts,
                        trusted_steps=trusted_steps,
                    )
                    if rejected_step:
                        purchase_suppressed = True
                        outcome.notification = None
                    else:
                        safe_trusted = [
                            filter_traffic_text(str(s or "")) for s in trusted_steps
                        ]
                        restrictions = source_purchase_restrictions(
                            "\n".join([*source_texts, *[s for s in safe_trusted if s]])
                        )
                        snapshot["how_to_buy"] = safe_how
                        snapshot["buy_steps_json"] = json.dumps(safe_steps, ensure_ascii=False)
                        snapshot["purchase_restrictions"] = "；".join(restrictions)
                        snapshot["purchase_rejected"] = 0
                        snapshot["taokouling"] = extract_taokouling(
                            getattr(deal, "summary", "") or "",
                            getattr(deal, "title", "") or "",
                            " ".join(safe_steps),
                        )
                if getattr(media, "buy_url", None) and not bool(
                    getattr(outcome.notification, "below_lower_bound", False)
                ):
                    snapshot["buy_url"] = media.buy_url
            if purchase_suppressed:
                snapshot["purchase_rejected"] = 1
                notification = None
                card_snapshot = None
            else:
                # Default first-screen state: steps expanded, price-detail image preferred.
                snapshot["how_open"] = 1
                snapshot["media_role"] = "price" if snapshot.get("detail_image_url") else "product"
                # Store expanded native card text in queue (used only for plain fallbacks/tools;
                # actual delivery is driven by the immutable snapshot).
                notification["html_text"] = render_card_plain(
                    snapshot, how_open=True, layout=runtime.effective_layout
                )
                notification["reply_markup_json"] = json.dumps(
                    build_reply_markup(snapshot, how_open=True, layout=runtime.effective_layout, is_photo=False),
                    ensure_ascii=False,
                )
                card_snapshot = snapshot

    # Optional pure read-only group/channel broadcasts: ONLY product cards (hot/normal/
    # price_drop/spec_warning), sanitized (no personal compare, row-1 URL buttons only).
    public_blocked = notification is not None and cold_public_blocked(
        outcome, db_path=db_path, now=finished_at, baselines=cold_start_baselines,
        custom_categories=custom_categories,
    )
    if public_blocked:
        reason += ";public_blocked=cold_baseline"
    broadcast_notifications: list[dict[str, Any]] = []
    if (
        not public_blocked
        and not is_relative_anomaly
        and card_snapshot is not None
        and notification is not None
        and runtime.tg_broadcast_chat_ids
        and str(notification.get("kind") or "") in BROADCAST_PRODUCT_KINDS
    ):
        b_kind = str(notification.get("kind") or "")
        broadcast_html = render_card_plain(
            card_snapshot, how_open=True, layout=runtime.effective_layout, broadcast=True
        )
        broadcast_markup = build_reply_markup(
            card_snapshot, how_open=True, layout=runtime.effective_layout, is_photo=False, broadcast=True
        )
        broadcast_markup_json = json.dumps(broadcast_markup, ensure_ascii=False)
        for broadcast_chat_id in runtime.tg_broadcast_chat_ids:
            broadcast_notifications.append({
                "chat_id": int(broadcast_chat_id),
                "html_text": broadcast_html,
                "reply_markup_json": broadcast_markup_json,
                "kind": f"broadcast:{b_kind}",
                "ttl_seconds": 7200,
            })

    # v1.1.9/v1.1.10 WeCom self-built app outbound accompaniment (product cards only).
    # All public link/image checks happen outside the commit transaction.
    wecom_notification: dict[str, Any] | None = None
    wecom_cancel_reason: str | None = None
    wecom_client = getattr(app.state, "wecom_client", None)
    if public_blocked:
        wecom_cancel_reason = "cold_baseline"
    elif is_relative_anomaly:
        wecom_cancel_reason = "relative_anomaly_private_only"
    elif notification is not None:
        notification_kind = str(notification.get("kind") or "")
        if card_snapshot is not None and (
            notification_kind in WECOM_PRODUCT_KINDS or notification_kind == "spec"
        ):
            if wecom_allowed_to_send(runtime, wecom_client) and runtime.tg_enabled:
                try:
                    trusted_product_image = None
                    trusted_image_source = ""
                    if webhook_image is not None:
                        trusted_product_image = webhook_image
                        trusted_image_source = "webhook"
                    elif media is not None:
                        ref = getattr(media, "ref", None)
                        if ref is not None and str(getattr(ref, "source", "") or "") == "smzdm":
                            candidate = getattr(media, "product_image", None)
                            if candidate is not None:
                                trusted_product_image = candidate
                                trusted_image_source = "smzdm"
                    wecom_image_access: str | None = None
                    if trusted_product_image is not None:
                        if trusted_image_source == "webhook":
                            wecom_image_access = resolve_image_access(
                                getattr(deal, "image_provenance", {}) or {},
                                getattr(trusted_product_image, "url", None),
                            )
                            if wecom_image_access not in {"upload", "direct"}:
                                wecom_image_access = "blocked"
                        elif trusted_image_source == "smzdm":
                            wecom_image_access = "upload"
                        else:
                            wecom_image_access = "blocked"
                    final_product_image = None
                    if (
                        trusted_product_image is not None
                        and wecom_image_access != "blocked"
                        and runtime.enable_photo_cards
                        and not runtime.dry_run
                        and not blb_flag
                        and str(card_snapshot.get("card_kind") or "").strip().lower()
                        != "below_lower_bound"
                        and str(card_snapshot.get("tier") or "").strip().lower()
                        != "below_lower_bound"
                        and media_fetcher is not None
                    ):
                        final_product_image = await _prepare_wecom_final_image(
                            media_fetcher,
                            trusted_product_image,
                            card_snapshot,
                            source_kind=trusted_image_source,
                            deadline=media_deadline,
                            clock=media_clock,
                        )
                    source_article_id = None
                    if deal.url:
                        source_article_id = extract_xianbao_article_id(deal.url)
                    poster_enabled = (
                        str(getattr(event_rules_snapshot, "wecom_cover_mode", "off") or "off")
                        == "poster_v2"
                        and wecom_image_access == "upload"
                        and final_product_image is not None
                    )
                    wecom_notification = build_wecom_product_notification(
                        card_snapshot,
                        runtime,
                        kind=notification_kind,
                        trusted_product_image=trusted_product_image,
                        final_product_image=final_product_image,
                        allow_trusted_direct_fallback=False,
                        source_article_id=source_article_id,
                        benchmark=getattr(outcome, "benchmark", None),
                        poster_enabled=poster_enabled,
                        image_access=wecom_image_access,
                    )
                except asyncio.CancelledError:
                    raise
                except Exception:
                    logger.warning("企业微信商品卡构建失败 event_id=%s（已跳过，不影响 TG）", event_id)
                    wecom_notification = None
                if wecom_notification is None:
                    wecom_cancel_reason = "wecom_card_unavailable"
            else:
                wecom_cancel_reason = "wecom_disabled"
        elif wecom_client is not None:
            wecom_cancel_reason = "wecom_kind_not_allowed"

    # v1.1.7 custom watches (all persisted inside commit_event_outcome's single transaction):
    #  - regular product card triggered => mark matching watches seen (never double-send);
    #  - dropped_non_target or analyzed without a regular push notification => direct watch alerts.
    watch_seen_for_deal: dict[str, Any] | None = None
    watch_direct: dict[str, Any] | None = None
    watch_broadcast_ids = runtime.tg_broadcast_chat_ids
    if purchase_suppressed:
        watch_seen_for_deal = None
        watch_direct = None
    elif outcome.notification is not None:
        watch_seen_for_deal = {
            "title": deal.title, "url": deal.url, "now": finished_at,
        }
    elif outcome.decision in {DECISION_DROPPED_NON_TARGET, DECISION_ANALYZED}:
        watch_direct = {
            "title": deal.title,
            "url": deal.url,
            "price_raw": deal.price_raw,
            "summary": deal.summary,
            "content": deal.content,
            "source": deal.source,
            "event_id": event_id,
            "rules": runtime_rules,
            "dry_run": runtime.dry_run,
            "owner_chat_id": runtime.tg_allowed_chat_id,
            "broadcast_chat_ids": watch_broadcast_ids,
            "watch_broadcast_enabled": bool(runtime.watch_broadcast_enabled),
            "wecom_context": watch_outlet_context(runtime, wecom_client),
            "now": finished_at,
        }

    # 4) ONE transaction: side effects + watch seen/direct + snapshot + queue + event done.
    try:
        commit_result = await asyncio.to_thread(
            commit_event_outcome,
            db_path,
            event_id=event_id,
            decision=outcome.decision,
            reason=reason,
            now=finished_at,
            notification=notification,
            broadcast_notifications=broadcast_notifications or None,
            wecom_notification=wecom_notification,
            wecom_cancel_reason=wecom_cancel_reason,
            card_snapshot=card_snapshot,
            llm_json=outcome.llm_json or llm_json,
            llm_model=llm_model,
            prompt_version=prompt_version,
            calc_version=CALC_VERSION,
            cache_hit=cache_hit,
            persist_side_effects={
                "deal": persist_deal,
                "analysis": analysis,
                "outcome": outcome,
                "now": finished_at,
                "event_id": event_id,
                "card_id": str(event_id),
                "rules": runtime_rules,
                "custom_categories": custom_categories,
            },
            watch_seen_for_deal=watch_seen_for_deal,
            watch_direct=watch_direct,
            below_lower_bound=blb_flag,
            blb_public_enabled=(
                False
                if is_relative_anomaly
                else bool(getattr(runtime_rules, "below_lower_bound_broadcast", False))
            ),
            blb_public_cap=int(
                getattr(runtime_rules, "below_lower_bound_daily_public_cap", 3) or 0
            ),
            brand_deal_cooldown_minutes=int(
                getattr(event_rules_snapshot, "brand_deal_cooldown_minutes", 0) or 0
            ),
            clock=time.time,
        )
    except asyncio.CancelledError:
        raise
    except Exception:
        logger.exception("提交事件 #%s 结果失败", event_id)
        return

    watch_result = commit_result.get("watch_result") or {}
    queue_status = commit_result.get("queue_status")
    # v1.1.17: pass verified original image bytes into the shared cover pool BEFORE
    # dispatcher.wake()/any subsequent await, keyed by the exact committed tuple.
    if (
        queue_status in {"enqueued", "updated_lower"}
        and isinstance(wecom_notification, dict)
        and final_product_image is not None
    ):
        try:
            cover_qid = commit_result.get("wecom_queue_id")
            cover_ver = commit_result.get("wecom_queue_version")
            cover_cid = commit_result.get("wecom_queue_card_id")
            cover_eid = commit_result.get("wecom_queue_event_id")
            if (
                cover_qid is not None
                and cover_ver is not None
                and cover_cid is not None
                and cover_eid is not None
                and int(cover_eid) == int(event_id)
            ):
                envelope = parse_wecom_queue_envelope(
                    wecom_notification.get("reply_markup_json")
                )
                if envelope is not None and envelope.get("spec") is not None:
                    meta_for_store = envelope.get("meta") or {}
                    picurl_for_store = str(meta_for_store.get("picurl") or "")
                    image_url_for_store = str(getattr(final_product_image, "url", "") or "")
                    image_bytes_for_store = getattr(final_product_image, "content", None)
                    image_url_matches = bool(
                        image_url_for_store
                        and (
                            image_url_for_store == picurl_for_store
                            or validate_wecom_url(image_url_for_store) == picurl_for_store
                        )
                    )
                    if (
                        picurl_for_store
                        and image_url_matches
                        and isinstance(image_bytes_for_store, (bytes, bytearray))
                    ):
                        cover_store = getattr(app.state, "pending_cover_bytes", None)
                        if cover_store is None:
                            cover_store = PendingCoverBytesStore()
                            try:
                                app.state.pending_cover_bytes = cover_store
                            except Exception:
                                pass
                        cover_store.put(
                            (
                                int(cover_qid),
                                int(cover_ver),
                                int(cover_eid),
                                str(cover_cid),
                                picurl_for_store,
                            ),
                            bytes(image_bytes_for_store),
                        )
        except Exception:
            logger.debug("暂存 WeCom 封面原图失败（后续回退原链）", exc_info=True)
    if watch_result.get("queued"):
        dispatcher = getattr(app.state, "dispatcher", None)
        if dispatcher is not None:
            dispatcher.wake()
        logger.info(
            "关注直通车入队 event_id=%s queued=%s", event_id, watch_result.get("queued")
        )
    # Cross-track dedup: only an ACTUALLY queued daily card / watch alert marks the
    # radar identity seen; radar pushes never suppress daily processing.
    daily_queued = bool(
        notification
        and queue_status in {"enqueued", "updated_lower", "pending_kept"}
        and commit_result.get("notification_id")
    )
    if daily_queued or int(watch_result.get("queued") or 0) > 0:
        try:
            await asyncio.to_thread(
                mark_steal_seen, db_path, identity_from_deal(deal), finished_at
            )
        except Exception:
            logger.debug("标记雷达跨轨已见失败（已忽略）", exc_info=True)

    if notification and queue_status in {"enqueued", "updated_lower"}:
        dispatcher = getattr(app.state, "dispatcher", None)
        if dispatcher is not None:
            dispatcher.wake()
        logger.info(
            "通知入队 id=%s event_id=%s kind=%s status=%s（2 小时内有效，实时发送）",
            commit_result.get("notification_id"),
            event_id,
            notification.get("kind"),
            queue_status,
        )
        if commit_result.get("broadcast_queue_count"):
            logger.info(
                "群广播入队 event_id=%s count=%s（脱敏卡片/仅第1排按钮/2小时有效）",
                event_id,
                commit_result.get("broadcast_queue_count"),
            )
        if commit_result.get("wecom_queue_id"):
            logger.info(
                "企业微信通知入队 id=%s event_id=%s kind=%s（仅公开字段/接口受理不代表已读）",
                commit_result.get("wecom_queue_id"),
                event_id,
                (wecom_notification or {}).get("kind"),
            )
        elif wecom_notification is not None:
            logger.info(
                "企业微信通知未入队 event_id=%s queue_status=%s（父任务未更新或已取消）",
                event_id,
                queue_status,
            )
    # Post-analysis radar entry: only committed dropped_non_target / dropped_non_import
    # events are handed off, never dynamic/rule/dedup drops.
    if outcome.decision in {DECISION_DROPPED_NON_TARGET, DECISION_DROPPED_NON_IMPORT}:
        manager = getattr(app.state, "radar_manager", None)
        if manager is not None:
            try:
                manager.submit_webhook_candidate(
                    deal,
                    decision=outcome.decision,
                    reason=str(commit_result.get("reason") or reason),
                    snapshot=event_rules_snapshot,
                    origin="webhook",
                )
            except Exception:
                logger.debug("分析后雷达候选提交失败（已忽略）", exc_info=True)
    logger.info(
        "事件处理完成 event_id=%s decision=%s source=%s | title=%s | reason=%s",
        event_id,
        outcome.decision,
        deal.source,
        _one_line(deal.title, 60) or "（无标题）",
        _one_line(commit_result.get("reason") or reason, 200),
    )


async def _schedule_pending_events(
    app: FastAPI, *, page_size: int = 200, concurrency: int = 4
) -> int:
    """Bounded page loop: schedule all pending events with a small concurrency semaphore."""
    db_path = app.state.settings.db_path
    semaphore = asyncio.Semaphore(max(1, int(concurrency)))
    after_id = 0
    scheduled = 0
    while True:
        try:
            ids = await asyncio.to_thread(
                fetch_pending_event_ids, db_path, int(page_size), after_id=after_id
            )
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("分页读取待处理事件失败")
            return scheduled
        if not ids:
            return scheduled
        for pending_id in ids:
            async def _runner(pid: int = int(pending_id)) -> None:
                async with semaphore:
                    await _process_pending_event(app, pid)

            _schedule_background(app, _runner(), name=f"process-event-{pending_id}")
        scheduled += len(ids)
        last_id = int(ids[-1])
        if last_id <= after_id:
            return scheduled
        after_id = last_id
        if len(ids) < int(page_size):
            return scheduled


async def pending_sweep_loop(app: FastAPI, *, interval_seconds: float = 60.0) -> None:
    """Light periodic recovery sweep for any pending events that missed scheduling."""
    interval = max(10.0, float(interval_seconds))
    while True:
        try:
            await asyncio.sleep(interval)
            scheduled = await _schedule_pending_events(app)
            if scheduled:
                logger.info("定期补扫：重新调度待处理事件 %d 条", scheduled)
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("定期补扫待处理事件失败（不影响 Webhook 服务）")


@asynccontextmanager
async def lifespan(app: FastAPI):
    settings: Settings = app.state.settings
    setup_logging(settings.log_dir)
    started_at = int(time.time())
    app.state.started_at = started_at
    app.state.background_tasks = set()

    init_db(settings.db_path)
    rules, rules_meta, rules_used, rules_warning = _load_rules_for_startup(settings)
    rule_warnings = _warn_unknown_rule_categories(rules)
    effective_dairy_import_only = (
        settings.dairy_import_only
        if settings.dairy_import_only is not None
        else bool(getattr(rules, "dairy_import_only", False))
    )
    # Env override (DAIRY_IMPORT_ONLY) takes precedence over rules.yaml for both gate and stage-2.
    rules.dairy_import_only = bool(effective_dairy_import_only)
    rules_snapshot = _make_rules_snapshot(
        rules,
        rules_used=rules_used,
        rules_warning=rules_warning,
        meta=rules_meta,
        warnings=rule_warnings,
        source=_rules_source_label(rules_used, rules_warning),
    )
    reload_target = _resolve_reload_target(settings)
    app.state.rules_reload_lock = asyncio.Lock()
    app.state.event_rules_snapshots = {}
    _publish_rules_snapshot(
        app, rules_snapshot, meta=rules_meta, target=reload_target
    )

    deepseek = app.state.injected_deepseek
    if deepseek is _AUTO:
        deepseek = None
        if settings.deepseek_api_key.strip():
            deepseek = DeepSeekClient(
                api_key=settings.deepseek_api_key,
                base_url=settings.deepseek_base_url,
                model=settings.deepseek_model,
            )
    app.state.deepseek = deepseek

    xianbao_client = app.state.injected_xianbao
    if xianbao_client is _AUTO:
        xianbao_client = XianbaoPriceClient()
    app.state.xianbao_client = xianbao_client

    media_fetcher = app.state.injected_media_fetcher
    if media_fetcher is _AUTO:
        media_fetcher = MediaFetcher() if settings.enable_photo_cards else None
    app.state.media_fetcher = media_fetcher

    xianbao_public = app.state.injected_xianbao_public
    if xianbao_public is _AUTO:
        xianbao_public = XianbaoPublicClient()
    app.state.xianbao_public = xianbao_public

    register_wecom_secret(settings.wecom_secret)
    injected_wecom = getattr(app.state, "injected_wecom_client", _AUTO)
    if injected_wecom is _AUTO:
        existing_wecom = getattr(app.state, "wecom_client", _AUTO)
        if existing_wecom is not _AUTO and existing_wecom is not None:
            wecom_client = existing_wecom
        else:
            wecom_client = WeComClient.from_settings(settings)
    else:
        wecom_client = injected_wecom
    app.state.wecom_client = wecom_client
    wecom_summary = wecom_status(settings, client_available=wecom_client is not None)

    logger.info("deal-monitor v1.1.36 启动（version=%s）", __version__)
    logger.info(
        "配置：DRY_RUN=%s（%s）| TZ=%s | DB=%s | 日志目录=%s",
        settings.dry_run,
        "干跑：完成解析/算价/入账，不发商品推送" if settings.dry_run else "实时推送模式",
        settings.tz,
        settings.db_path,
        settings.log_dir,
    )
    logger.info(
        "原生图文卡片：ENABLE_PHOTO_CARDS=%s｜CARD_ACTION_LAYOUT=%s（仅确定推送的公开值得买原帖按需取图，预算≤2.5s，不重试）",
        settings.enable_photo_cards, settings.effective_layout,
    )
    if settings.tg_broadcast_chat_ids:
        logger.info(
            "纯净好价群广播：已启用 %d 个目标（仅商品好价/破底/降价/规格不全；脱敏+仅第1排按钮；独立队列）",
            len(settings.tg_broadcast_chat_ids),
        )
    else:
        logger.info("纯净好价群广播：未配置 TG_BROADCAST_CHAT_IDS（默认不启用）")
    if settings.watch_broadcast_enabled:
        if settings.tg_broadcast_chat_ids:
            logger.info(
                "关注提醒群广播：已启用（独立公开正文，不含关注词/上限价/取消按钮；仅第1排链接按钮）"
            )
        else:
            logger.info("关注提醒群广播：WATCH_BROADCAST_ENABLED=true 但未配置 TG_BROADCAST_CHAT_IDS，仅私聊")
    else:
        logger.info("关注提醒群广播：未启用（默认仅私聊；如需同步发群请在 .env 设置 WATCH_BROADCAST_ENABLED=true）")
    if wecom_summary["configured"] and wecom_summary["ready"]:
        if settings.dry_run:
            logger.info(
                "企业微信自建应用通知：已配置但 DRY_RUN=true（不取令牌/不发送/不新增待发任务；收件人数=%d；自定义反代=%s）",
                wecom_summary["recipients"], wecom_summary["custom_proxy"],
            )
        elif not settings.tg_enabled:
            logger.warning(
                "企业微信自建应用通知：已配置但缺少有效 TG 私聊配置，不产生新的企业微信任务（收件人数=%d；自定义反代=%s）",
                wecom_summary["recipients"], wecom_summary["custom_proxy"],
            )
        else:
            logger.info(
                "企业微信自建应用通知：已就绪并允许发送（收件人数=%d；自定义反代=%s；接口受理不代表微信端已读/送达）",
                wecom_summary["recipients"], wecom_summary["custom_proxy"],
            )
    elif wecom_summary["partially_configured"]:
        logger.warning(
            "企业微信自建应用通知：未启用（配置不完整或非法：%s）",
            wecom_summary["reason"],
        )
    else:
        logger.info("企业微信自建应用通知：未配置（默认关闭；示例配置留空）")
    if not settings.tg_enabled:
        logger.warning(
            "缺少有效 TG 私聊配置（TG_BOT_TOKEN / TG_ALLOWED_CHAT_ID），不产生新的企业微信任务"
        )
    logger.info(
        "规则摘要：%s",
        rules_snapshot.rules_info.get("summary", ""),
    )
    logger.info(
        "WeCom 海报封面：mode=%s（日限 %s / 月限 %s；仅在开启且非干跑/允许发图/兑换成功 news 时尝试上传，失败回退原链）",
        rules_snapshot.wecom_cover_mode,
        rules_snapshot.wecom_cover_daily_cap,
        rules_snapshot.wecom_cover_monthly_cap,
    )
    logger.info(
        "乳品进口门禁：DAIRY_IMPORT_ONLY=%s（%s；纯牛奶/酸奶严格仅收原装进口，面包/吐司等烘焙主商品豁免）",
        bool(effective_dairy_import_only),
        "显式环境变量覆盖" if settings.dairy_import_only is not None else "沿用 rules.yaml",
    )
    logger.info("Webhook：容器内 0.0.0.0:8000（宿主机仅 127.0.0.1:18080）；内网地址 http://deal-monitor:8000/webhook/xianbao")

    if not settings.webhook_token_configured:
        logger.warning("WEBHOOK_TOKEN 未配置：/webhook/xianbao 将拒绝所有请求")
    elif settings.webhook_token_is_placeholder:
        logger.warning("WEBHOOK_TOKEN 仍是示例占位值，请尽快改为随机密钥")

    if deepseek is None:
        logger.warning("DEEPSEEK_API_KEY 未配置：DeepSeek 抽取优雅降级，仅本地门禁通过后采样落盘（不崩溃重启）")
    else:
        actual_model = str(getattr(deepseek, "model", "") or settings.deepseek_model)
        logger.info(
            "DeepSeek 已启用（直连 %s，实际调用模型=%s（来自 DEEPSEEK_MODEL），并发 2，每日上限 %d；HTTP 400/401/403 等配置错误不重试）",
            settings.deepseek_base_url,
            actual_model,
            settings.daily_llm_cap,
        )
    logger.info("线报酷 /api/v1/price 冷启动参考已就绪（直连，10 分钟缓存，≤30 次/分钟；标题组口径不参与定级）")
    logger.info(
        "线报酷公开查询已就绪（直连｜每端点≤20次/分钟｜限流尊重 Retry-After｜MCP 社区共识5分钟缓存）；月报自动推送 ENABLE_MONTHLY_REPORT=%s（每月1日10:00 北京时间推送上月，空月跳过）",
        settings.enable_monthly_report,
    )
    _daily_next_ts = next_admin_daily_run_at(started_at)
    _daily_next_label = time.strftime("%Y-%m-%d %H:%M", time.gmtime(_daily_next_ts + 8 * 3600))
    logger.info(
        "管理员日报：ENABLE_ADMIN_DAILY_REPORT=%s（%s）；下次自动运行=%s（Asia/Shanghai 每日 08:30，仅管理员正数私聊）",
        settings.enable_admin_daily_report,
        "干跑/未启用时不自动发送也不占标记" if (settings.dry_run or not settings.enable_admin_daily_report) else "已启用",
        _daily_next_label,
    )

    monitor = HeartbeatMonitor(settings.db_path, started_at)
    app.state.heartbeat = monitor

    bot: TelegramBot | None = None
    if settings.tg_enabled:
        try:
            bot = TelegramBot(
                token=settings.tg_bot_token,
                allowed_chat_id=int(settings.tg_allowed_chat_id or 0),
                proxy=settings.tg_proxy,
                db_path=settings.db_path,
                dry_run=settings.dry_run,
                started_at=started_at,
                heartbeat=monitor,
                daily_llm_cap=settings.daily_llm_cap,
                llm_configured=deepseek is not None,
                enable_photo_cards=settings.enable_photo_cards,
                card_layout=settings.effective_layout,
                media_fetcher=media_fetcher,
                xianbao_client=xianbao_client,
                xianbao_public=xianbao_public,
                deepseek=deepseek,
                rules=rules,
                rules_warning=rules_warning,
                rules_getter=lambda: app.state.rules,
                rules_warning_getter=lambda: getattr(app.state, "rules_warning", None),
                reload_rules_fn=lambda: reload_runtime_rules(app),
                wecom_status=wecom_summary,
            )
            monitor.sender = bot
            await bot.start()
            logger.info(
                "Telegram Bot 已启动（Long Polling；仅响应白名单 chat_id；代理=%s）",
                "TG_PROXY" if settings.tg_proxy else "直连",
            )
        except Exception as exc:
            logger.warning(
                "Telegram Bot 初始化失败（已优雅降级为仅 Webhook 服务，请检查 TG_PROXY 等配置）：%s",
                _redact(str(exc), settings.tg_bot_token),
            )
            bot = None
            monitor.sender = None
    elif settings.tg_partially_configured:
        logger.warning("Telegram 配置不完整：需同时设置 TG_BOT_TOKEN 与 TG_ALLOWED_CHAT_ID；已降级为仅 Webhook 服务")
    else:
        logger.warning("Telegram Bot 未配置（TG_BOT_TOKEN / TG_ALLOWED_CHAT_ID 为空），已降级为仅 Webhook 服务")
    app.state.bot = bot

    cover_runtime = WeComCoverRuntime(clock=time.monotonic)
    app.state.wecom_cover_runtime = cover_runtime
    app.state.pending_cover_bytes = cover_runtime.pending_store
    app.state.wecom_cover_cache = cover_runtime.cache

    card_delivery = None
    if bot is not None:
        card_delivery = CardDeliveryService(
            settings.db_path, bot, media_fetcher=media_fetcher,
            enable_photo_cards=settings.enable_photo_cards,
            layout=settings.effective_layout, heartbeat=monitor,
            broadcast_prefer_product_photo=settings.broadcast_prefer_product_photo,
        )
    dispatcher = NotificationDispatcher(
        settings.db_path, sender=bot, heartbeat=monitor, card_delivery=card_delivery,
        xianbao_public=xianbao_public,
        broadcast_chat_ids=settings.tg_broadcast_chat_ids,
        owner_chat_id=settings.tg_allowed_chat_id,
        watch_broadcast_enabled=settings.watch_broadcast_enabled,
        wecom_client=wecom_client,
        wecom_settings=settings,
        rules_getter=lambda: getattr(app.state, "rules", None),
        pending_cover_bytes=cover_runtime.pending_store,
        wecom_cover_cache=cover_runtime.cache,
        cover_runtime=cover_runtime,
    )
    app.state.dispatcher = dispatcher
    app.state.card_delivery = card_delivery

    # v1.1.13 steal radar: bounded queue + patrol loop; never blocks webhook insertions.
    radar_manager: StealRadarManager | None = None
    try:
        radar_manager = StealRadarManager(
            db_path=settings.db_path,
            settings=settings,
            snapshot_getter=lambda: getattr(app.state, "rules_snapshot", None)
            or _current_app_rules_snapshot(app),
            deepseek=deepseek,
            xianbao_public=xianbao_public,
            wecom_client=wecom_client,
            dispatcher=dispatcher,
            clock=time.time,
            enable_patrol=True,
        )
        app.state.radar_manager = radar_manager
        app.state.radar_wake = radar_manager.wake
        await radar_manager.start()
    except Exception:
        logger.warning("大漏雷达初始化失败（不影响主服务）", exc_info=True)
        radar_manager = None
        app.state.radar_manager = None
    # Startup cleanup: drop unsent/retrying broadcast rows whose target is no longer configured,
    # and cancel pending watch broadcasts when WATCH_BROADCAST_ENABLED=false.
    try:
        cancelled_broadcasts = await asyncio.to_thread(
            cancel_removed_broadcasts,
            settings.db_path,
            settings.tg_broadcast_chat_ids,
            watch_broadcast_enabled=settings.watch_broadcast_enabled,
        )
        if cancelled_broadcasts:
            logger.info("启动核验：已取消 %d 条已移除群目标或关闭关注群播的旧广播任务", cancelled_broadcasts)
    except Exception:
        logger.debug("启动核验旧群广播任务失败（已忽略）", exc_info=True)
    try:
        cancelled_wecom = await dispatcher.cleanup_wecom_pending_async(int(time.time()))
        if cancelled_wecom:
            logger.info(
                "启动核验：已取消 %d 条企业微信旧任务（关闭/干跑/目标移除/绑定变更）",
                cancelled_wecom,
            )
    except Exception:
        logger.debug("启动核验企业微信旧任务失败（已忽略）", exc_info=True)
    try:
        cancelled_rules = await dispatcher.cleanup_rule_based_tasks_async(int(time.time()))
        if cancelled_rules:
            logger.info("启动核验：已按当前规则取消 %d 条雷达/异常卡公开任务", cancelled_rules)
    except Exception:
        logger.debug("启动核验雷达/异常卡旧任务失败（已忽略）", exc_info=True)

    cleanup_task = asyncio.create_task(
        cleanup_loop(
            settings.db_path,
            settings.event_retention_days,
            dedup_retention_days=settings.dedup_retention_days,
        ),
        name="cleanup-loop",
    )
    heartbeat_task = asyncio.create_task(heartbeat_loop(monitor), name="heartbeat-loop")
    dispatcher_task = asyncio.create_task(dispatcher.run(), name="notify-dispatcher")
    watch_task = asyncio.create_task(
        watch_poll_loop(
            settings.db_path,
            xianbao_public,
            rules=lambda: app.state.rules,
            dry_run=settings.dry_run,
            owner_chat_id=settings.tg_allowed_chat_id,
            broadcast_chat_ids=settings.tg_broadcast_chat_ids,
            watch_broadcast_enabled=settings.watch_broadcast_enabled,
            wecom_context=watch_outlet_context(settings, wecom_client),
            interval_seconds=settings.watch_poll_interval_seconds,
            dispatcher=dispatcher,
        ),
        name="watch-poll-loop",
    )
    monthly_task: asyncio.Task[Any] | None = None
    if settings.enable_monthly_report and bot is not None:
        monthly_task = asyncio.create_task(
            monthly_report_loop(settings.db_path, bot, rules=lambda: app.state.rules),
            name="monthly-report-loop",
        )
    admin_daily_task: asyncio.Task[Any] | None = None
    if (
        settings.enable_admin_daily_report
        and not settings.dry_run
        and bot is not None
        and settings.tg_allowed_chat_id is not None
        and int(settings.tg_allowed_chat_id) > 0
    ):
        admin_daily_task = asyncio.create_task(
            admin_daily_report_loop(
                settings.db_path,
                bot,
                daily_llm_cap=settings.daily_llm_cap,
                admin_chat_id=int(settings.tg_allowed_chat_id),
                dry_run=settings.dry_run,
                enabled=settings.enable_admin_daily_report,
            ),
            name="admin-daily-report-loop",
        )
    app.state.cleanup_task = cleanup_task
    app.state.heartbeat_task = heartbeat_task
    app.state.dispatcher_task = dispatcher_task
    app.state.watch_task = watch_task
    app.state.monthly_task = monthly_task
    app.state.admin_daily_task = admin_daily_task
    app.state.admin_daily_next_run_at = _daily_next_ts

    pending_sweep_task = asyncio.create_task(
        pending_sweep_loop(app), name="pending-sweep-loop"
    )
    app.state.pending_sweep_task = pending_sweep_task

    # Startup recovery: interrupted 'processing' rows return to pending; bounded paging drain.
    try:
        reset_count = await asyncio.to_thread(reset_processing_events, settings.db_path)
        pending_scheduled = await _schedule_pending_events(app, page_size=200, concurrency=4)
        if reset_count or pending_scheduled:
            logger.info("启动恢复：重置 processing=%d 条，分页重新调度待处理=%d 条", reset_count, pending_scheduled)
    except Exception:
        logger.exception("启动恢复待处理事件失败（不影响 Webhook 服务）")

    try:
        yield
    finally:
        logger.info("deal-monitor 正在关闭…")
        # Stop radar acceptance first, cancel queued waiters/workers, then shut down
        # loops/background tasks and finally close network clients.
        if radar_manager is not None:
            try:
                await radar_manager.stop()
            except Exception:
                logger.debug("停止大漏雷达失败（已忽略）", exc_info=True)
        loop_tasks = [dispatcher_task, cleanup_task, heartbeat_task, watch_task, pending_sweep_task]
        if monthly_task is not None:
            loop_tasks.append(monthly_task)
        if admin_daily_task is not None:
            loop_tasks.append(admin_daily_task)
        for task in loop_tasks:
            task.cancel()
        bg_tasks = list(getattr(app.state, "background_tasks", set()))
        for task in bg_tasks:
            task.cancel()
        await asyncio.gather(*loop_tasks, *bg_tasks, return_exceptions=True)
        try:
            await dispatcher.aclose()
        except Exception:
            pass
        if bot is not None:
            await bot.stop()
        await _maybe_close(deepseek)
        await _maybe_close(xianbao_client)
        await _maybe_close(xianbao_public)
        await _maybe_close(media_fetcher)
        await _maybe_close(wecom_client)
        try:
            cover_runtime.shutdown()
        except Exception:
            pass
        logger.info("deal-monitor 已停止")


# ---------------------------------------------------------------------------
# App factory
# ---------------------------------------------------------------------------
def create_app(
    settings: Settings | None = None,
    *,
    deepseek_client: Any = _AUTO,
    xianbao_client: Any = _AUTO,
    media_fetcher: Any = _AUTO,
    xianbao_public: Any = _AUTO,
    xianbao_public_client: Any = _AUTO,
    wecom_client: Any = _AUTO,
) -> FastAPI:
    app = FastAPI(
        title="deal-monitor",
        version=__version__,
        description="v1.1.36: local gates -> DeepSeek extraction -> deterministic pricing -> immutable ledger -> native photo cards -> TG private cards + WeCom self-built app public cards (multi-line news/textcard + optional V2 poster cover with public reference market) -> personal purchase ledger, public xianbao search/rank/coupons, community consensus, natural-language buy ledger, monthly report, region/user hardening",
        lifespan=lifespan,
    )
    app.state.settings = settings or load_settings()
    register_wecom_secret(getattr(app.state.settings, "wecom_secret", ""))
    app.state.injected_deepseek = deepseek_client
    app.state.injected_xianbao = xianbao_client
    app.state.injected_media_fetcher = media_fetcher
    app.state.injected_wecom_client = wecom_client
    app.state.injected_xianbao_public = (
        xianbao_public if xianbao_public is not _AUTO else xianbao_public_client
    )

    @app.post("/webhook/xianbao", response_model=WebhookResponse)
    async def webhook_xianbao(
        request: Request,
        x_webhook_token: str | None = Header(default=None, alias="X-Webhook-Token"),
    ) -> Any:
        runtime: Settings = request.app.state.settings
        rules_snapshot = getattr(request.app.state, "rules_snapshot", None)
        if not isinstance(rules_snapshot, RuntimeRulesSnapshot):
            rules_snapshot = _current_app_rules_snapshot(request.app)
        if rules_snapshot is None:
            rules_snapshot = _make_rules_snapshot(
                RuleSet(), rules_used="", rules_warning=None, meta={}, warnings=[], source="legacy"
            )
        rules: RuleSet = rules_snapshot.rules
        remote = request.client.host if request.client else "-"

        # 1) Token auth (fail closed; never log secrets)
        if not runtime.webhook_token_configured or runtime.webhook_token_is_placeholder:
            logger.error("webhook 被拒绝：服务端未配置有效 WEBHOOK_TOKEN 或仍为示例占位值 remote=%s", remote)
            return JSONResponse(status_code=503, content={"ok": False, "detail": "webhook token not configured"})
        if not x_webhook_token or not hmac.compare_digest(
            x_webhook_token.encode("utf-8"), runtime.webhook_token.encode("utf-8")
        ):
            logger.warning("webhook 鉴权失败 remote=%s", remote)
            return JSONResponse(status_code=401, content={"ok": False, "detail": "invalid webhook token"})

        # 2) Body size guard + tolerant read
        declared_length = request.headers.get("content-length")
        if declared_length and declared_length.isdigit() and int(declared_length) > MAX_BODY_BYTES:
            return JSONResponse(status_code=413, content={"ok": False, "detail": "payload too large"})
        raw_bytes = await request.body()
        if len(raw_bytes) > MAX_BODY_BYTES:
            return JSONResponse(status_code=413, content={"ok": False, "detail": "payload too large"})
        if not raw_bytes.strip():
            return JSONResponse(status_code=400, content={"ok": False, "detail": "empty body"})

        raw_text = _decode_body(raw_bytes)
        payload = _parse_payload(raw_text, request.headers.get("content-type"))

        # 3) Normalize + pure local prefilter/gates (no network / no LLM in request path).
        deal = parse_xianbao_payload(payload, raw_text=raw_text)
        now = int(time.time())
        db_path = runtime.db_path
        monitor = getattr(request.app.state, "heartbeat", None)
        if monitor is not None:
            monitor.note_inbound(now)

        prefilter_result = evaluate(deal, rules)
        gate_reason = evaluate_gates(deal, rules)
        dedup_key = build_fingerprint_key(
            deal.title,
            deal.content,
            deal.summary,
            deal.price_raw,
            fallback_url=deal.url,
        )
        deepseek_available = getattr(request.app.state, "deepseek", None) is not None

        # 4) ONE short transaction: dynamic blocklist -> raw dedup claim -> blacklist/gate ->
        #    persist raw payload (pending when LLM work is required) + optional direct watch
        #    alerts (same connection/transaction) -> commit -> return 200.
        webhook_watch_broadcast_ids = runtime.tg_broadcast_chat_ids
        outcome = await asyncio.to_thread(
            ingest_webhook_deal,
            db_path,
            deal=deal,
            prefilter=prefilter_result,
            gate_reason=gate_reason,
            dedup_key=dedup_key,
            window_seconds=runtime.dedup_window_seconds,
            now=now,
            llm_enabled=deepseek_available,
            watch_direct={
                "title": deal.title,
                "url": deal.url,
                "price_raw": deal.price_raw,
                "summary": deal.summary,
                "content": deal.content,
                "source": deal.source,
                "rules": rules,
                "dry_run": runtime.dry_run,
                "owner_chat_id": runtime.tg_allowed_chat_id,
                "broadcast_chat_ids": webhook_watch_broadcast_ids,
                "watch_broadcast_enabled": bool(runtime.watch_broadcast_enabled),
                "wecom_context": watch_outlet_context(
                    runtime, getattr(request.app.state, "wecom_client", None)
                ),
                "now": now,
            },
            rules=rules,
        )

        if outcome.decision == DECISION_DROPPED_DYNAMIC_BLOCK:
            logger.info(
                "webhook 入站 event_id=%s decision=%s source=%s | 动态黑名单命中「%s」",
                outcome.event_id,
                outcome.decision,
                deal.source,
                _one_line(outcome.reason.split("dynamic_block:", 1)[-1], 30),
            )
        elif outcome.deduped:
            logger.info(
                "webhook 入站 event_id=%s decision=%s deduped=True source=%s | title=%s",
                outcome.event_id,
                outcome.decision,
                deal.source,
                _one_line(deal.title, 60) or "（无标题）",
            )
        elif outcome.pending:
            logger.info(
                "webhook 入站 event_id=%s decision=pending source=%s | 原文已落盘，转后台解析 | title=%s",
                outcome.event_id,
                deal.source,
                _one_line(deal.title, 60) or "（无标题）",
            )
            snapshot_map = getattr(request.app.state, "event_rules_snapshots", None)
            if not isinstance(snapshot_map, dict):
                snapshot_map = {}
                request.app.state.event_rules_snapshots = snapshot_map
            snapshot_map[int(outcome.event_id)] = rules_snapshot
            _schedule_background(
                request.app,
                _process_pending_event(
                    request.app, outcome.event_id, rules_snapshot=rules_snapshot
                ),
                name=f"process-event-{outcome.event_id}",
            )
        else:
            logger.info(
                "webhook 入站 event_id=%s decision=%s source=%s | title=%s | reason=%s",
                outcome.event_id,
                outcome.decision,
                deal.source,
                _one_line(deal.title, 60) or "（无标题）",
                _one_line(outcome.reason, 120),
            )

        # v1.1.7 custom watch Channel B (immediate pre-gate / non-LLM path) was enqueued inside
        # ingest_webhook_deal's transaction; here we only wake the dispatcher / log the result.
        watch_result = outcome.watch_result or {}
        if watch_result.get("queued"):
            dispatcher = getattr(request.app.state, "dispatcher", None)
            if dispatcher is not None:
                dispatcher.wake()
            logger.info(
                "关注直通车入队 event_id=%s queued=%s",
                outcome.event_id, watch_result.get("queued"),
            )
            # Actual queued watch alert counts as cross-track delivery for radar dedup.
            try:
                await asyncio.to_thread(
                    mark_steal_seen, db_path, identity_from_deal(deal), now
                )
            except Exception:
                logger.debug("标记关注直通雷达跨轨已见失败（已忽略）", exc_info=True)

        # v1.1.13 radar dual entry (Webhook post-commit only): dropped_gate candidates
        # (including missing_spec_unit / brand_not_in_whitelist) are handed off without
        # any network await in the request path. Dynamic/rule/dedup drops never enter.
        if outcome.decision == DECISION_DROPPED_GATE and not outcome.deduped and not outcome.pending:
            radar_manager = getattr(request.app.state, "radar_manager", None)
            if radar_manager is not None:
                try:
                    radar_manager.submit_webhook_candidate(
                        deal,
                        decision=outcome.decision,
                        reason=outcome.reason,
                        snapshot=rules_snapshot,
                        origin="webhook",
                    )
                except Exception:
                    logger.debug("Webhook 雷达候选提交失败（已忽略）", exc_info=True)
        return WebhookResponse(ok=True, event_id=outcome.event_id, deduped=outcome.deduped)

    @app.get("/healthz")
    async def healthz(request: Request) -> Any:
        runtime: Settings = request.app.state.settings
        now = int(time.time())
        started_at = int(getattr(request.app.state, "started_at", now))
        db_ok, journal_mode, error = await asyncio.to_thread(check_db_health, runtime.db_path)
        last_event_ts: int | None = None
        observability: dict[str, Any] = {}
        if db_ok:
            try:
                last_event_ts = await asyncio.to_thread(get_last_event_ts, runtime.db_path)
            except Exception:
                last_event_ts = None
            try:
                observability = await asyncio.to_thread(get_parse_observability, runtime.db_path, now)
            except Exception:
                observability = {}
        deepseek = getattr(request.app.state, "deepseek", None)
        usage = await asyncio.to_thread(get_llm_usage, runtime.db_path, beijing_day(now)) if db_ok else {"calls": 0}
        monitor = getattr(request.app.state, "heartbeat", None)
        radar_manager = getattr(request.app.state, "radar_manager", None)
        radar_status: dict[str, Any]
        try:
            if radar_manager is not None:
                radar_status = radar_manager.status(now)
            else:
                radar_cfg = getattr(request.app.state, "steal_radar", {}) or {}
                radar_status = {
                    "enabled": bool(radar_cfg.get("enabled", False)),
                    "webhook_enabled": bool(radar_cfg.get("webhook_enabled", True)),
                    "broadcast_tg": bool(radar_cfg.get("broadcast_tg", False)),
                    "broadcast_wecom": bool(radar_cfg.get("broadcast_wecom", False)),
                    "running": False,
                }
        except Exception:
            radar_status = {"enabled": False, "running": False, "error": "status_unavailable"}
        radar_cfg_state = getattr(request.app.state, "steal_radar", {}) or {}
        if not isinstance(radar_cfg_state, dict):
            radar_cfg_state = {}
        rules_snapshot_hz = getattr(request.app.state, "rules_snapshot", None)
        cover_mode = str(
            getattr(rules_snapshot_hz, "wecom_cover_mode",
                    getattr(request.app.state, "wecom_cover_mode", "off"))
            or "off"
        )
        if cover_mode not in {"off", "poster_v2"}:
            cover_mode = "off"
        raw_daily_cap = (
            getattr(rules_snapshot_hz, "wecom_cover_daily_cap", None)
            if rules_snapshot_hz is not None
            else getattr(request.app.state, "wecom_cover_daily_cap", 200)
        )
        raw_monthly_cap = (
            getattr(rules_snapshot_hz, "wecom_cover_monthly_cap", None)
            if rules_snapshot_hz is not None
            else getattr(request.app.state, "wecom_cover_monthly_cap", 2600)
        )
        cover_daily_cap = int(raw_daily_cap if raw_daily_cap is not None else 0)
        cover_monthly_cap = int(raw_monthly_cap if raw_monthly_cap is not None else 0)
        cover_runtime = getattr(request.app.state, "wecom_cover_runtime", None)
        if cover_runtime is not None:
            cover_counters = cover_runtime.counters()
        else:
            cover_counters = {
                "cache_hits": 0,
                "upload_successes": 0,
                "upload_failures": 0,
                "consecutive_failures": 0,
                "circuit_open": False,
                "circuit_remaining_seconds": 0,
                "degraded": {key: 0 for key in COVER_DEGRADE_REASONS},
            }
        cover_degraded = {
            key: int((cover_counters.get("degraded") or {}).get(key, 0))
            for key in COVER_DEGRADE_REASONS
        }
        cover_daily_used: int | None = None
        cover_monthly_used: int | None = None
        cover_quota_known = False
        if db_ok:
            try:
                cover_usage = await asyncio.to_thread(
                    get_wecom_cover_quota_usage,
                    runtime.db_path,
                    corp_fingerprint=wecom_corp_fingerprint(
                        getattr(runtime, "wecom_corp_id", "")
                    ),
                    now=now,
                )
                if cover_usage.get("quota_known") is True:
                    du = cover_usage.get("daily_used")
                    mu = cover_usage.get("monthly_used")
                    if (
                        isinstance(du, int) and not isinstance(du, bool)
                        and isinstance(mu, int) and not isinstance(mu, bool)
                        and du >= 0 and mu >= 0
                    ):
                        cover_daily_used = du
                        cover_monthly_used = mu
                        cover_quota_known = True
                else:
                    cover_daily_used = None
                    cover_monthly_used = None
                    cover_quota_known = False
            except Exception:
                cover_daily_used = None
                cover_monthly_used = None
                cover_quota_known = False
        wecom_cover_status = {
            "mode": cover_mode,
            "enabled": cover_mode == "poster_v2",
            "template": "v2",
            "daily_used": cover_daily_used,
            "monthly_used": cover_monthly_used,
            "daily_cap": cover_daily_cap,
            "monthly_cap": cover_monthly_cap,
            "daily": {"used": cover_daily_used, "cap": cover_daily_cap},
            "monthly": {"used": cover_monthly_used, "cap": cover_monthly_cap},
            "quota_known": cover_quota_known,
            "circuit_open": bool(cover_counters.get("circuit_open")),
            "circuit_remaining_seconds": int(
                cover_counters.get("circuit_remaining_seconds") or 0
            ),
            "consecutive_failures": int(cover_counters.get("consecutive_failures") or 0),
            "circuit": {
                "open": bool(cover_counters.get("circuit_open")),
                "remaining_seconds": int(
                    cover_counters.get("circuit_remaining_seconds") or 0
                ),
                "consecutive_failures": int(
                    cover_counters.get("consecutive_failures") or 0
                ),
            },
            "cache_hits": int(cover_counters.get("cache_hits") or 0),
            "upload_successes": int(cover_counters.get("upload_successes") or 0),
            "upload_failures": int(cover_counters.get("upload_failures") or 0),
            "degraded": cover_degraded,
            "degraded_reasons": cover_degraded,
        }
        body: dict[str, Any] = {
            "status": "ok" if db_ok else "error",
            "service": "deal-monitor",
            "version": __version__,
            "phase": "phase3.2",
            "dry_run": runtime.dry_run,
            "uptime_seconds": max(0, now - started_at),
            "db": {"ok": True, "journal_mode": journal_mode} if db_ok else {"ok": False, "error": error},
            "webhook_token_configured": bool(
                runtime.webhook_token_configured and not runtime.webhook_token_is_placeholder
            ),
            "rules_warning": getattr(request.app.state, "rules_warning", None),
            "rules_info": getattr(request.app.state, "rules_info", None),
            "require_spec_unit_in_gate": bool(
                getattr(request.app.state, "require_spec_unit_in_gate", False)
            ),
            "below_lower_bound": {
                "broadcast": bool(
                    getattr(request.app.state, "below_lower_bound_broadcast", False)
                ),
                "daily_public_cap": int(
                    getattr(request.app.state, "below_lower_bound_daily_public_cap", 3) or 0
                ),
            },
            "radar": radar_status,
            "steal_radar": radar_status,
            "telegram": {
                "configured": runtime.tg_enabled,
                "bot_started": getattr(request.app.state, "bot", None) is not None,
            },
            "wecom": wecom_status(
                runtime,
                client_available=getattr(request.app.state, "wecom_client", None) is not None,
            ),
            "wecom_cover": wecom_cover_status,
            "llm": {
                "configured": deepseek is not None,
                "model": runtime.deepseek_model,
                "calls_today": int(usage.get("calls", 0)),
                "daily_cap": int(runtime.daily_llm_cap),
            },
            "last_event_ts": last_event_ts,
            "parse": {
                "last_ok_ts": observability.get("last_parse_ok_ts"),
                "last_success_ts": observability.get("last_parse_ok_ts"),
                "ok_1h": observability.get("parse_ok_1h", 0),
                "success_1h": observability.get("parse_ok_1h", 0),
                "fail_1h": observability.get("parse_fail_1h", 0),
                "failure_1h": observability.get("parse_fail_1h", 0),
                "budget_skips_today": observability.get("budget_skips_today", 0),
            },
            "last_parse_ok_ts": observability.get("last_parse_ok_ts"),
            "last_parse_success_ts": observability.get("last_parse_ok_ts"),
            "parse_ok_1h": observability.get("parse_ok_1h", 0),
            "parse_success_1h": observability.get("parse_ok_1h", 0),
            "parse_fail_1h": observability.get("parse_fail_1h", 0),
            "parse_failure_1h": observability.get("parse_fail_1h", 0),
            "budget_skips_today": observability.get("budget_skips_today", 0),
            "last_product_delivered_ts": observability.get("last_product_delivered_ts"),
        }
        if monitor is not None:
            snapshot = monitor.snapshot()
            last_product = max(
                [
                    int(v)
                    for v in (
                        observability.get("last_product_delivered_ts"),
                        snapshot.get("last_product_delivered_ts"),
                    )
                    if v is not None
                ],
                default=None,
            )
            body["last_product_delivered_ts"] = last_product
            body["heartbeat"] = {
                "last_inbound_ts": snapshot.get("last_inbound_ts"),
                "last_notify_success_ts": snapshot.get("last_notify_success_ts"),
                "last_product_delivered_ts": last_product,
                "failure_count": snapshot.get("failure_count"),
                "next_retry_ts": snapshot.get("next_retry_ts"),
            }
        return JSONResponse(status_code=200 if db_ok else 503, content=body)

    return app


app = create_app()
