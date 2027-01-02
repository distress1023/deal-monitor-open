"""Phase 2.1 post-LLM pipeline: deterministic pricing → benchmark → ledger → alert decision.

Synchronous except the optional cold-start Xianbao reference lookup. Performs no Telegram
I/O: it returns a NotificationPayload for the worker to enqueue atomically together with
the event update. Delivery cooldown is written only when the dispatcher confirms delivery.
"""
from __future__ import annotations

import json
import logging
import math
import re
import unicodedata
from dataclasses import dataclass
from typing import Any

from app.benchmark import (
    AlertClassification,
    BenchmarkSnapshot,
    LocalStats,
    COLD_START_MIN_DAYS,
    COHORT_DROP_RATIO,
    quote_baseline,
    XianbaoPriceClient,
    append_price_history_quote,
    build_benchmark_snapshot,
    check_deal_cooldown,
    classify_alert,
    deal_alert_key,
    fetch_xianbao_market,
    query_cohort_local_stats,
    query_local_stats,
    spec_warning_key,
    verified_brand_tier,
)
from app.calculator import (
    CALC_VERSION,
    CONTROLLED_CATEGORIES,
    PAPER_ZHANG_REJECT_REASONS,
    SPEC_WARNING_REASONS,
    CalcResult,
    compute_price,
    validate_paper_zhang_chou,
)
from app.categories import valid_custom_categories
from app.config import RuleSet
from app.cards import (
    build_card_snapshot_data,
    build_item_match_key,
    build_personal_compare,
    build_reply_markup,
    render_card_caption,
)
from app.db import (
    DECISION_ANALYZED,
    DECISION_DROPPED_NON_IMPORT,
    DECISION_DROPPED_NON_TARGET,
    DECISION_DROPPED_RULE,
    DECISION_DROPPED_UNPRICEABLE,
    check_brand_deal_cooldown,
    get_effective_category_state,
    is_item_muted,
)
from app.llm_parser import LLMAnalysis, PROMPT_VERSION
from app.models import RawDeal
from app.deal_validation import (
    GLOBAL_EXCLUDED_REASON,
    PRICE_CONFLICT_REASONS,
    global_product_exclusion_reason,
    purchase_eligibility_conflict,
    sanitize_purchase_fields,
    validate_price_fields,
    validate_purchase_claims,
)
from app.price_memory import (
    memory_alert_key,
    preview_price_memory_drop,
    record_price_memory_observation,
)
from app.notifications import (
    build_deal_card,
    build_partial_price_card,
    is_region_excluded,
)
from app.prefilter import (
    UNKNOWN_BRAND_VALUES,
    _is_negated,
    any_brand_token_matches,
    brand_field_matches_tokens,
    brand_token_matches,
    category_blocked_term_hit,
    evaluate_series_brand_access,
    expand_allowed_brand_tokens,
    is_whitelisted_brand_for_category,
    normalize_brand_text,
)

logger = logging.getLogger("deal_monitor.pipeline")

_DROP_AMOUNT_RE = re.compile(r"较上次降\s*([0-9]+(?:\.[0-9]+)?)\s*元")
_STRONG_SIGNAL_WORDS = ("历史低价", "史低", "神价", "漏洞", "绝对值", "新低", "bug", "Bug")
_UNKNOWN_BRAND_VALUES = UNKNOWN_BRAND_VALUES
# Compatibility alias for callers importing the old private helper from pipeline.
_brand_field_matches_tokens = brand_field_matches_tokens


def _resolved_custom_categories(
    rules: RuleSet | None, custom_categories: dict[str, Any] | None
) -> dict[str, dict[str, Any]]:
    if custom_categories is not None:
        return valid_custom_categories(custom_categories)
    if rules is not None:
        return valid_custom_categories(getattr(rules, "custom_categories", {}))
    return {}


def _is_effective_head_brand(
    analysis: Any,
    category: str,
    rules: RuleSet | None,
    custom_categories: dict[str, dict[str, Any]],
    *,
    title: str | None = None,
) -> bool:
    brand = str(getattr(analysis, "brand", "") or "")
    declared = str(getattr(analysis, "brand_tier", "unknown") or "unknown")
    tier = verified_brand_tier(
        brand,
        category,
        declared_tier=declared,
        rules=rules,
        custom_categories=custom_categories,
        title=title,
    )
    return tier == "head"


@dataclass
class NotificationPayload:
    chat_id: int
    html_text: str
    reply_markup_json: str | None
    kind: str  # hot | normal | spec_warning | price_reference
    dedup_key: str | None = None
    unit_price: float | None = None
    snapshot_data: dict[str, Any] | None = None  # Phase 3.1 immutable card snapshot payload
    below_lower_bound: bool = False
    brand_cooldown_suppressed: bool = False


@dataclass
class AnalysisOutcome:
    decision: str
    reason: str
    llm_json: str | None
    llm_model: str | None
    prompt_version: str | None
    calc_version: str | None
    calc: CalcResult | None = None
    analysis: LLMAnalysis | None = None
    benchmark: BenchmarkSnapshot | None = None
    classification: Any = None
    ledger_action: str | None = None
    price_history_id: int | None = None
    item_match_key: str | None = None
    personal_compare: dict[str, Any] | None = None
    notification: NotificationPayload | None = None
    deal_key: str | None = None
    category_mode: str = "normal"
    brand_cooldown_suppressed: bool = False
    brand_cooldown_precheck: bool = False
    brand_cooldown_minutes: int = 0
    steps_reprice_candidate: bool = False
    relative_anomaly: bool = False


def _positive_finite_float(val: Any) -> float | None:
    """Return a finite positive float, rejecting None/bool/NaN/Inf and invalid types."""
    if val is None or isinstance(val, bool):
        return None
    try:
        f = float(val)
    except (TypeError, ValueError, OverflowError):
        return None
    if not math.isfinite(f) or f <= 0:
        return None
    return f


def cold_public_blocked(outcome: AnalysisOutcome, *, db_path, now, baselines, custom_categories) -> bool:
    """Gate only the final public copies, never the private candidate or its ledger."""
    calc = outcome.calc
    kind = getattr(outcome.notification, "kind", None)
    if not kind or not calc or not calc.ok:
        return False
    eff = _positive_finite_float(calc.effective_unit_price)
    if eff is None:
        return False
    reasons = getattr(outcome.classification, "reasons", None) or ()
    if kind != "price_drop" and "cold_history_low" not in reasons:
        return False
    baseline = quote_baseline(calc, baselines, custom_categories)
    bench = outcome.benchmark
    if bench is not None:
        local_days = int(getattr(bench, "local_days", 0) or 0)
        cohort_days = int(getattr(bench, "cohort_days", 0) or 0)
        local_median = getattr(bench, "median_unit", None)
        cohort_median = getattr(bench, "cohort_median_unit", None)
    else:
        local_stats = query_local_stats(db_path, calc=calc, now=now)
        local_days = int(getattr(local_stats, "days", 0) or 0)
        local_median = getattr(local_stats, "median_unit", None)
        cohort_days = 0
        cohort_median = None
        if local_days < COLD_START_MIN_DAYS:
            cohort_stats = query_cohort_local_stats(db_path, calc=calc, now=now)
            cohort_days = int(getattr(cohort_stats, "days", 0) or 0)
            cohort_median = getattr(cohort_stats, "median_unit", None)

    # Cold-start (0-2 completed days): preserve v1.1.26 behavior.
    if max(local_days, cohort_days) < COLD_START_MIN_DAYS:
        return baseline is not None and eff >= float(baseline)

    # Mature layers: only price_drop public copies are gated; pure cold_history_low
    # keeps its historical v1.1.26 behavior.
    if kind != "price_drop":
        return False
    # Strictly mirror classify_alert without Layer 1 -> Layer 2 fallback.
    if local_days >= COLD_START_MIN_DAYS:
        med = _positive_finite_float(local_median)
        if med is not None:
            return eff > med * 0.90 + 1e-9
        return baseline is not None and eff >= float(baseline)
    if cohort_days >= COLD_START_MIN_DAYS:
        cmed = _positive_finite_float(cohort_median)
        if cmed is not None:
            return eff > cmed * COHORT_DROP_RATIO + 1e-9
        return baseline is not None and eff >= float(baseline)
    return False


def _strong_signal(deal: RawDeal) -> bool:
    low = str(deal.history_low or "")
    if "新低" in low:
        return True
    match = _DROP_AMOUNT_RE.search(low)
    if match:
        try:
            if float(match.group(1)) >= 3.0:
                return True
        except ValueError:
            pass
    text = f"{deal.title} {deal.history_low} {deal.summary}"
    return any(word in text for word in _STRONG_SIGNAL_WORDS)


def _memory_price_yuan(compare: dict[str, Any] | None) -> float:
    try:
        return int((compare or {}).get("current_price_cents") or 0) / 100.0
    except (TypeError, ValueError):
        return 0.0


def _record_memory_compare(
    db_path: str,
    *,
    deal: RawDeal,
    analysis: LLMAnalysis,
    calc: CalcResult,
    now: int,
    event_id: int | None = None,
    custom_categories: dict[str, Any] | None = None,
    rules: RuleSet | None = None,
) -> dict[str, Any] | None:
    try:
        result = record_price_memory_observation(
            db_path, deal=deal, analysis=analysis, calc=calc, now=now, event_id=event_id,
            custom_categories=custom_categories, rules=rules,
        )
    except Exception:
        logger.debug("同款价格记忆记录失败（已忽略）", exc_info=True)
        return None
    if result and result.get("is_price_drop") and result.get("compare"):
        return dict(result["compare"])
    return None


def _preview_memory_compare(
    db_path: str,
    *,
    deal: RawDeal,
    analysis: LLMAnalysis,
    calc: CalcResult,
    now: int,
    custom_categories: dict[str, Any] | None = None,
    rules: RuleSet | None = None,
) -> dict[str, Any] | None:
    try:
        return preview_price_memory_drop(
            db_path, deal=deal, analysis=analysis, calc=calc, now=now,
            custom_categories=custom_categories, rules=rules,
        )
    except Exception:
        logger.debug("同款价格记忆预览失败（已忽略）", exc_info=True)
        return None


def persist_analysis_side_effects(
    db_path: str,
    *,
    deal: RawDeal,
    analysis: LLMAnalysis,
    outcome: AnalysisOutcome,
    now: int,
    event_id: int | None = None,
    card_id: str | None = None,
    conn: Any = None,
    raise_on_error: bool = False,
    rules: RuleSet | None = None,
    custom_categories: dict[str, Any] | None = None,
) -> AnalysisOutcome:
    """Persist memory observation + strict price_history ONCE for the final chosen version.

    Used with evaluate_analysis(persist=False): initial/rejected reprice candidates never
    touch product_price_memory / price_history / price_memory_observations. When called
    from ``commit_event_outcome`` with a shared ``conn`` and ``raise_on_error=True``,
    any failure propagates so the whole event transaction rolls back and stays retryable.
    """
    calc = outcome.calc
    if calc is None:
        return outcome
    if (
        getattr(outcome, "relative_anomaly", False)
        or bool(getattr(getattr(outcome, "notification", None), "below_lower_bound", False))
    ):
        return outcome
    resolved_custom = _resolved_custom_categories(rules, custom_categories)
    if global_product_exclusion_reason(
        title=getattr(deal, "title", "") or "",
        summary=getattr(deal, "summary", "") or "",
        content=getattr(deal, "content", "") or "",
        rules=rules,
    ):
        return outcome
    paper_reason, _paper_detail = validate_paper_zhang_chou(
        category=getattr(calc, "category", "") or "",
        title=getattr(deal, "title", "") or "",
        summary=getattr(deal, "summary", "") or "",
        analysis=analysis,
    )
    if calc.invalid_reason in PAPER_ZHANG_REJECT_REASONS or paper_reason:
        outcome.calc = None
        return outcome
    if validate_price_fields(
        analysis,
        title=getattr(deal, "title", "") or "",
        summary=getattr(deal, "summary", "") or "",
        price_raw=getattr(deal, "price_raw", "") or "",
        custom_categories=resolved_custom,
        strict_single_spec=True,
    ) in PRICE_CONFLICT_REASONS:
        outcome.calc = None
        return outcome
    try:
        record_price_memory_observation(
            db_path, deal=deal, analysis=analysis, calc=calc, now=now,
            event_id=event_id, card_id=card_id, conn=conn,
            custom_categories=resolved_custom, rules=rules,
        )
    except Exception:
        if raise_on_error:
            raise
        logger.debug("同款价格记忆落盘失败（已忽略）", exc_info=True)
    if (
        calc.ok
        and calc.order_total_known
        and calc.ledger_eligible
        and not calc.display_only
        and outcome.decision == DECISION_ANALYZED
    ):
        try:
            action, price_id = append_price_history_quote(
                db_path, calc=calc, analysis=analysis, deal=deal, now=now,
                event_id=event_id, conn=conn, rules=rules,
                custom_categories=resolved_custom,
            )
            outcome.ledger_action = action
            outcome.price_history_id = price_id
            if outcome.notification is not None and outcome.notification.snapshot_data:
                outcome.notification.snapshot_data["price_history_id"] = price_id
        except Exception:
            if raise_on_error:
                raise
            logger.debug("严格行情落盘失败（已忽略）", exc_info=True)
    return outcome


def _resolve_brand_cooldown_minutes(
    brand_deal_cooldown_minutes: int | None, rules: RuleSet | None
) -> int:
    if brand_deal_cooldown_minutes is not None:
        try:
            return max(0, int(brand_deal_cooldown_minutes))
        except (TypeError, ValueError, OverflowError):
            return 0
    try:
        return max(0, int(getattr(rules, "brand_deal_cooldown_minutes", 0) or 0))
    except (TypeError, ValueError, OverflowError):
        return 0


def _brand_cooldown_allows(
    db_path: str,
    *,
    now: int,
    minutes: int,
    owner_chat_id: int | None,
    kind: str | None,
    calc: CalcResult | None,
    dedup_key: str | None,
    item_match_key: str | None,
    event_id: int | None,
) -> bool:
    if minutes <= 0 or calc is None:
        return True
    if not (
        getattr(calc, "ok", False)
        and getattr(calc, "order_total_known", False)
        and getattr(calc, "ledger_eligible", False)
        and not getattr(calc, "display_only", False)
    ):
        return True
    return check_brand_deal_cooldown(
        db_path,
        now=now,
        minutes=minutes,
        owner_chat_id=owner_chat_id,
        kind=kind,
        category=calc.category,
        brand=calc.brand,
        standard_unit_label=calc.standard_unit_label,
        effective_unit_price=calc.effective_unit_price,
        order_total_known=True,
        ledger_eligible=True,
        display_only=False,
        calc_ok=True,
        tissue_size=getattr(calc, "tissue_size", None),
        same_item_key=dedup_key,
        current_dedup_key=dedup_key,
        item_match_key=item_match_key,
        exclude_event_id=event_id,
    )


def _memory_classification(strict: AlertClassification | None = None) -> AlertClassification:
    return AlertClassification(
        tier="price_drop",
        reasons=["memory_price_drop"],
        new_low=False,
        prior_min_unit=getattr(strict, "prior_min_unit", None) if strict else None,
        median_unit=getattr(strict, "median_unit", None) if strict else None,
    )


def _cold_benchmark() -> BenchmarkSnapshot:
    return BenchmarkSnapshot(
        local_days=0, local_count=0, local_min_unit=None, local_avg_unit=None, cold_start=True
    )


def _prepare_below_lower_bound_alert(
    db_path: str,
    *,
    deal: RawDeal,
    analysis: LLMAnalysis,
    calc: CalcResult,
    now: int,
    dry_run: bool,
    chat_id: int | None,
    region_blocked: bool,
    region_province: str,
    region_city: str,
    region_hard_filter: bool,
    override_unit_price: float | None = None,
) -> tuple[NotificationPayload | None, str]:
    """Build the private below-lower-bound warning; never ledger/memory/purchase."""
    computed: Any
    if override_unit_price is not None:
        if not (
            isinstance(override_unit_price, (int, float))
            and not isinstance(override_unit_price, bool)
            and math.isfinite(float(override_unit_price))
            and float(override_unit_price) > 0
        ):
            return None, ";below_lower_bound_not_queued:non_finite_price"
        computed = float(override_unit_price)
    else:
        if calc.out_of_range_side != "below_low":
            return None, ""
        computed = calc.computed_unit_price
        if not (
            isinstance(computed, (int, float))
            and math.isfinite(float(computed))
            and float(computed) > 0
        ):
            return None, ";below_lower_bound_not_queued:non_finite_price"
    if not calc.brand or not calc.series_or_product or not calc.standard_unit_label:
        return None, ";below_lower_bound_not_queued:missing_identity"
    if dry_run:
        return None, ";below_lower_bound_not_queued:dry_run"
    if chat_id is None:
        return None, ";below_lower_bound_not_queued:no_tg"
    if region_blocked:
        return None, ";below_lower_bound_not_queued:region_hard_blocked"
    mode = "normal"
    try:
        state = get_effective_category_state(db_path, calc.category, now)
        if state is not None:
            mode = str(state.get("stock_mode") or "normal").lower()
    except Exception:
        mode = "normal"
    if mode == "muted":
        return None, ";below_lower_bound_not_queued:category_muted"
    try:
        match_key = build_item_match_key(analysis, calc, deal)
        if is_item_muted(db_path, match_key, now):
            return None, ";below_lower_bound_not_queued:item_muted"
    except Exception:
        pass
    warn_key = spec_warning_key(calc, deal)
    try:
        if not check_deal_cooldown(db_path, warn_key, 0.0, now):
            return None, ";below_lower_bound_not_queued:cooldown"
    except Exception:
        pass
    snapshot = build_card_snapshot_data(
        card_id="",
        event_id=None,
        chat_id=int(chat_id),
        deal=deal,
        analysis=analysis,
        calc=calc,
        tier="below_lower_bound",
        card_kind="below_lower_bound",
        price_history_id=None,
        personal_compare=None,
        memory_compare=None,
        now=now,
        region_province=region_province,
        region_city=region_city,
        region_hard_filter=region_hard_filter,
    )
    snapshot["partial_unit_price"] = float(computed)
    snapshot["standard_unit_label"] = str(calc.standard_unit_label or "")
    snapshot["partial_unit_suffix"] = str(
        calc.standard_unit_suffix or calc.partial_unit_suffix or ""
    )
    snapshot["partial_spec_text"] = str(calc.spec_text or calc.partial_spec_text or "")
    if not snapshot.get("spec_summary"):
        snapshot["spec_summary"] = snapshot["partial_spec_text"]
    snapshot["can_oneclick_buy"] = 0
    snapshot["price_history_id"] = None
    snapshot["tier"] = "below_lower_bound"
    snapshot["card_kind"] = "below_lower_bound"
    snapshot["order_total_known"] = 0
    for _money_key in (
        "cash_total_cents",
        "rebate_cash_cents",
        "effective_total_cents",
        "cash_unit_price",
        "effective_unit_price",
        "total_standard_units",
    ):
        snapshot[_money_key] = None
    # Never expose a direct-purchase action/link on below-lower-bound warnings.
    snapshot["buy_url"] = None
    html_text = render_card_caption(snapshot, how_open=True)
    markup = build_reply_markup(snapshot, how_open=True, is_photo=False)
    payload = NotificationPayload(
        chat_id=int(chat_id),
        html_text=html_text,
        reply_markup_json=json.dumps(markup, ensure_ascii=False) if markup else None,
        kind="spec_warning",
        dedup_key=warn_key,
        unit_price=None,
        snapshot_data=snapshot,
        below_lower_bound=True,
    )
    return payload, ""


def _build_deal_notification(
    *,
    deal: RawDeal,
    analysis: LLMAnalysis,
    calc: CalcResult,
    benchmark: BenchmarkSnapshot,
    classification: AlertClassification,
    memory_compare: dict[str, Any] | None,
    chat_id: int,
    now: int,
    region_province: str,
    region_city: str,
    region_hard_filter: bool,
    personal_compare: dict[str, Any] | None = None,
    price_history_id: int | None = None,
) -> NotificationPayload:
    snapshot_data = build_card_snapshot_data(
        card_id="", event_id=None, chat_id=int(chat_id), deal=deal, analysis=analysis,
        calc=calc, benchmark=benchmark, classification=classification, tier=classification.tier,
        card_kind="deal", price_history_id=price_history_id, personal_compare=personal_compare,
        memory_compare=memory_compare, now=now, region_province=region_province,
        region_city=region_city, region_hard_filter=region_hard_filter,
    )
    html_text, markup_json = build_deal_card(
        tier=classification.tier, calc=calc, analysis=analysis, benchmark=benchmark,
        deal=deal, history_low=deal.history_low, classification=classification,
        region_province=region_province, region_city=region_city,
        region_hard_filter=region_hard_filter, memory_compare=memory_compare,
    )
    if memory_compare:
        dedup_key = memory_alert_key(str(memory_compare.get("memory_key") or ""))
        unit_price = _memory_price_yuan(memory_compare)
    else:
        dedup_key = deal_alert_key(calc)
        unit_price = float(calc.effective_unit_price)
    return NotificationPayload(
        chat_id=int(chat_id),
        html_text=html_text,
        reply_markup_json=markup_json,
        kind=classification.tier,
        dedup_key=dedup_key,
        unit_price=unit_price,
        snapshot_data=snapshot_data,
    )


def _prepare_memory_drop_push(
    db_path: str,
    *,
    deal: RawDeal,
    analysis: LLMAnalysis,
    calc: CalcResult,
    memory_compare: dict[str, Any],
    now: int,
    dry_run: bool,
    chat_id: int | None,
    region_blocked: bool,
    region_province: str,
    region_city: str,
    region_hard_filter: bool,
    benchmark: BenchmarkSnapshot | None = None,
    personal_compare: dict[str, Any] | None = None,
    price_history_id: int | None = None,
    category_mode: str | None = None,
    allow_muted_hot: bool = False,
    brand_deal_cooldown_minutes: int = 0,
    event_id: int | None = None,
) -> tuple[NotificationPayload | None, str, AlertClassification]:
    """Gate a memory price-drop push; returns (payload, reason_suffix, classification)."""
    classification = _memory_classification()
    if dry_run:
        return None, "dry_run", classification
    if chat_id is None:
        return None, "no_tg", classification
    if region_blocked:
        return None, "region_hard_blocked", classification
    match_key = build_item_match_key(analysis, calc, deal)
    if is_item_muted(db_path, match_key, now):
        return None, "item_muted", classification
    mode = category_mode
    if mode is None:
        try:
            state = get_effective_category_state(db_path, calc.category, now)
            mode = str(state["stock_mode"]) if state else "normal"
        except Exception:
            mode = "normal"
    if str(mode or "normal").strip().lower() == "muted" and not allow_muted_hot:
        return None, "category_muted", classification
    dedup_key = memory_alert_key(str(memory_compare.get("memory_key") or ""))
    price_yuan = _memory_price_yuan(memory_compare)
    if not check_deal_cooldown(db_path, dedup_key, price_yuan, now):
        return None, "price_drop_cooldown", classification
    brand_suppressed = not _brand_cooldown_allows(
        db_path,
        now=now,
        minutes=int(brand_deal_cooldown_minutes or 0),
        owner_chat_id=chat_id,
        kind="price_drop",
        calc=calc,
        dedup_key=dedup_key,
        item_match_key=match_key,
        event_id=event_id,
    )
    payload = _build_deal_notification(
        deal=deal,
        analysis=analysis,
        calc=calc,
        benchmark=benchmark or _cold_benchmark(),
        classification=classification,
        memory_compare=memory_compare,
        chat_id=int(chat_id),
        now=now,
        region_province=region_province,
        region_city=region_city,
        region_hard_filter=region_hard_filter,
        personal_compare=personal_compare,
        price_history_id=price_history_id,
    )
    payload.brand_cooldown_suppressed = brand_suppressed
    if brand_suppressed:
        return payload, "brand_deal_cooldown_precheck", classification
    return payload, "price_drop_queued", classification


async def evaluate_analysis(
    *,
    db_path: str,
    deal: RawDeal,
    analysis: LLMAnalysis,
    now: int,
    dry_run: bool,
    chat_id: int | None,
    xianbao_client: XianbaoPriceClient | None = None,
    llm_model: str | None = "deepseek-chat",
    region_province: str = "",
    region_city: str = "",
    region_hard_filter: bool = False,
    persist: bool = True,
    event_id: int | None = None,
    cold_start_baselines: dict[str, float] | None = None,
    dairy_import_only: bool = False,
    rules: RuleSet | None = None,
    custom_categories: dict[str, Any] | None = None,
    prompt_version: str | None = None,
    brand_deal_cooldown_minutes: int | None = None,
) -> AnalysisOutcome:
    llm_json = analysis.model_dump_json()
    resolved_custom = _resolved_custom_categories(rules, custom_categories)
    effective_prompt_version = str(prompt_version or PROMPT_VERSION)
    effective_brand_minutes = _resolve_brand_cooldown_minutes(
        brand_deal_cooldown_minutes, rules
    )
    meta = dict(
        llm_json=llm_json,
        llm_model=llm_model,
        prompt_version=effective_prompt_version,
        calc_version=CALC_VERSION,
        analysis=analysis,
    )
    region_text = str(getattr(analysis, "region_restriction", "") or "").strip()
    region_blocked = bool(
        region_hard_filter and is_region_excluded(region_text, region_province, region_city)
    )
    if global_product_exclusion_reason(
        title=getattr(deal, "title", "") or "",
        summary=getattr(deal, "summary", "") or "",
        content=getattr(deal, "content", "") or "",
        rules=rules,
    ):
        return AnalysisOutcome(
            decision=DECISION_DROPPED_RULE,
            reason=GLOBAL_EXCLUDED_REASON,
            **meta,
        )

    if not analysis.is_target_deal:
        return AnalysisOutcome(decision=DECISION_DROPPED_NON_TARGET, reason="non_target", **meta)

    category = (analysis.category or "").strip()
    if category not in CONTROLLED_CATEGORIES and category not in resolved_custom:
        return AnalysisOutcome(
            decision=DECISION_DROPPED_NON_TARGET,
            reason=f"category_invalid:{category or 'empty'}",
            **meta,
        )

    # v1.1.11 Stage-2 precision gates run before pricing/memory/ledger/notifications
    # (and apply equally to parse-cache hits because they execute on every analysis).
    disabled_categories = getattr(rules, "disabled_categories", ()) if rules is not None else ()
    if category in (disabled_categories or ()):
        return AnalysisOutcome(
            decision=DECISION_DROPPED_NON_TARGET,
            reason=f"category_disabled:{category}",
            **meta,
        )

    blocked_terms_map = (
        getattr(rules, "category_blocked_terms", {}) if rules is not None else {}
    ) or {}
    blocked_terms = (
        blocked_terms_map.get(category, []) if isinstance(blocked_terms_map, dict) else []
    ) or []
    if blocked_terms:
        blocked_hit = category_blocked_term_hit(
            deal.title,
            analysis.series_or_product,
            blocked_terms,
            getattr(rules, "negation_prefixes", None) if rules is not None else None,
        )
        if blocked_hit:
            return AnalysisOutcome(
                decision=DECISION_DROPPED_NON_TARGET,
                reason=f"category_blocked_term:{category}:{blocked_hit}",
                **meta,
            )

    allowed_brands_map = (
        getattr(rules, "category_allowed_brands", {}) if rules is not None else {}
    ) or {}
    allowed_brands = (
        allowed_brands_map.get(category, []) if isinstance(allowed_brands_map, dict) else []
    ) or []
    brand_raw = str(analysis.brand or "").strip()
    series_access = evaluate_series_brand_access(
        category=category,
        brand=analysis.brand,
        title=deal.title,
        custom_categories=resolved_custom,
        category_allowed_brands=allowed_brands_map if isinstance(allowed_brands_map, dict) else {},
        brand_aliases=(getattr(rules, "brand_aliases", {}) if rules is not None else {}) or {},
        category_blocked_terms=(
            getattr(rules, "category_blocked_terms", {}) if rules is not None else {}
        ) or {},
        negation_prefixes=(
            getattr(rules, "negation_prefixes", None) if rules is not None else None
        ),
    )
    if series_access is not None:
        if not series_access:
            return AnalysisOutcome(
                decision=DECISION_DROPPED_NON_TARGET,
                reason=f"category_brand_not_allowed:{category}:{brand_raw or 'unknown'}",
                **meta,
            )
    elif allowed_brands:
        expanded_tokens = expand_allowed_brand_tokens(
            allowed_brands, getattr(rules, "brand_aliases", {}) or {}
        )
        brand_cf = unicodedata.normalize("NFKC", brand_raw).casefold()
        if brand_cf not in _UNKNOWN_BRAND_VALUES:
            matched = _brand_field_matches_tokens(expanded_tokens, brand_cf)
            if not matched and len(brand_cf) >= 2:
                brand_contain = normalize_brand_text(brand_cf)
                title_text = str(deal.title or "")
                for token in expanded_tokens:
                    if (
                        brand_contain
                        and brand_contain in normalize_brand_text(token)
                        and brand_token_matches(token, title_text)
                    ):
                        matched = True
                        break
        else:
            matched = any_brand_token_matches(expanded_tokens, str(deal.title or ""))
        if not matched:
            return AnalysisOutcome(
                decision=DECISION_DROPPED_NON_TARGET,
                reason=f"category_brand_not_allowed:{category}:{brand_raw or 'unknown'}",
                **meta,
            )

    _purchase_source_text = "\n".join(
        str(x or "") for x in (
            getattr(deal, "title", "") or "",
            getattr(deal, "summary", "") or "",
            getattr(deal, "content", "") or "",
            getattr(deal, "markdown", "") or "",
        ) if str(x or "").strip()
    )
    _eligibility_conflict = purchase_eligibility_conflict(
        _purchase_source_text,
        [
            getattr(analysis, "how_to_buy", "") or "",
            getattr(analysis, "rebate_desc", "") or "",
            getattr(analysis, "rebate_points_text", "") or "",
        ],
    )
    if _eligibility_conflict:
        return AnalysisOutcome(
            decision=DECISION_DROPPED_RULE,
            reason=_eligibility_conflict,
            **meta,
        )
    _claim_error = validate_purchase_claims(
        _purchase_source_text,
        [
            getattr(analysis, "rebate_desc", "") or "",
            getattr(analysis, "rebate_points_text", "") or "",
        ],
    )
    if _claim_error:
        return AnalysisOutcome(
            decision=DECISION_DROPPED_RULE,
            reason=_claim_error,
            **meta,
        )
    _, _, _purchase_rejected = sanitize_purchase_fields(
        model_how_to_buy=getattr(analysis, "how_to_buy", "") or "",
        source_texts=[_purchase_source_text],
    )
    if _purchase_rejected:
        return AnalysisOutcome(
            decision=DECISION_DROPPED_RULE,
            reason="purchase_step_missing",
            **meta,
        )

    calc = compute_price(
        analysis,
        title=deal.title,
        summary=deal.summary,
        dairy_import_only=dairy_import_only,
        custom_categories=resolved_custom,
    )
    if calc.invalid_reason == "non_import":
        return AnalysisOutcome(
            decision=DECISION_DROPPED_NON_IMPORT,
            reason=f"non_import:{calc.detail}",
            calc=calc,
            **meta,
        )
    if calc.invalid_reason in PAPER_ZHANG_REJECT_REASONS:
        paper_reason = f"unpriceable:{calc.invalid_reason}"
        if calc.detail:
            paper_reason += f":{calc.detail}"
        return AnalysisOutcome(
            decision=DECISION_DROPPED_UNPRICEABLE,
            reason=paper_reason,
            calc=calc,
            **meta,
        )
    price_conflict = validate_price_fields(
        analysis,
        title=deal.title,
        summary=deal.summary,
        price_raw=deal.price_raw,
        custom_categories=resolved_custom,
        strict_single_spec=True,
        check_explicit_cash=bool(resolved_custom),
    )
    if price_conflict:
        return AnalysisOutcome(
            decision=DECISION_DROPPED_UNPRICEABLE,
            reason=price_conflict,
            calc=None,
            **meta,
        )

    # Independent same-product price memory (never writes price_history / reports).
    # persist=False is a pure evaluation (read-only preview) used before the final
    # reprice version is chosen; only the selected final version writes once.
    # v1.1.13 isolation: invalid/out-of-range/quantity-conflict quotes never touch
    # price memory or trigger a stale-memory price-drop push.
    _calc_detail = str(getattr(calc, "detail", "") or "")
    _memory_blocked = (
        calc.invalid_reason in {
            "non_import", "out_of_range", "quantity_conflict",
            *PRICE_CONFLICT_REASONS, *PAPER_ZHANG_REJECT_REASONS,
        }
        or (calc.invalid_reason == "missing_spec" and _calc_detail.startswith("roll_paper_"))
    )
    rel_ratio = float(getattr(rules, "relative_anomaly_ratio", 0.0) or 0.0)
    _defer_memory_check = (
        not _memory_blocked
        and calc.ok
        and calc.order_total_known
        and calc.ledger_eligible
        and not calc.display_only
        and 0.0 < rel_ratio <= 0.8
    )
    memory_compare: dict[str, Any] | None = None
    if _memory_blocked:
        memory_compare = None
    elif _defer_memory_check:
        memory_compare = None
    elif persist:
        memory_compare = _record_memory_compare(
            db_path, deal=deal, analysis=analysis, calc=calc, now=now, event_id=event_id,
            custom_categories=resolved_custom, rules=rules,
        )
    else:
        memory_compare = _preview_memory_compare(
            db_path, deal=deal, analysis=analysis, calc=calc, now=now,
            custom_categories=resolved_custom, rules=rules,
        )

    if not calc.ok:
        reason = f"unpriceable:{calc.invalid_reason}"
        if calc.detail:
            reason += f":{calc.detail}"
        notification: NotificationPayload | None = None
        classification: AlertClassification | None = None
        if memory_compare is not None:
            # Same product >=5% cheaper than last seen: allow 🟢 降价提醒 even when weight/spec
            # is missing and even inside the 12h delivery cooldown; never claims a new low.
            notification, drop_reason, classification = _prepare_memory_drop_push(
                db_path, deal=deal, analysis=analysis, calc=calc, memory_compare=memory_compare,
                now=now, dry_run=dry_run, chat_id=chat_id, region_blocked=region_blocked,
                region_province=region_province, region_city=region_city,
                region_hard_filter=region_hard_filter,
                brand_deal_cooldown_minutes=effective_brand_minutes,
                event_id=event_id,
            )
            reason += f";memory_price_drop;{drop_reason}"
            brand_suppressed = bool(
                notification is not None and notification.brand_cooldown_suppressed
            )
            return AnalysisOutcome(
                decision=DECISION_DROPPED_UNPRICEABLE,
                reason=reason,
                calc=calc,
                classification=classification,
                notification=notification,
                brand_cooldown_suppressed=brand_suppressed,
                brand_cooldown_precheck=brand_suppressed,
                brand_cooldown_minutes=effective_brand_minutes,
                **meta,
            )
        # v1.1.13 below-lower-bound anomaly warning (finite positive quote strictly below
        # safety floor): isolated from price memory/ledger; private alert independent of
        # public broadcast setting.
        blb_notification, blb_reason = _prepare_below_lower_bound_alert(
            db_path,
            deal=deal,
            analysis=analysis,
            calc=calc,
            now=now,
            dry_run=dry_run,
            chat_id=chat_id,
            region_blocked=region_blocked,
            region_province=region_province,
            region_city=region_city,
            region_hard_filter=region_hard_filter,
        )
        if blb_notification is not None or blb_reason:
            reason += blb_reason
            return AnalysisOutcome(
                decision=DECISION_DROPPED_UNPRICEABLE,
                reason=reason,
                calc=calc,
                notification=blb_notification,
                **meta,
            )
        # Keep the existing original-post reprice opportunity without making a
        # warning payload, snapshot, cooldown reservation or broadcast child.
        reprice_candidate = bool(
            calc.invalid_reason in SPEC_WARNING_REASONS
            and str(analysis.brand_tier or "").lower() == "head"
            and _strong_signal(deal)
            and not region_blocked
            and not dry_run and chat_id is not None
            and calc.brand and calc.series_or_product
            and check_deal_cooldown(db_path, spec_warning_key(calc, deal), 0.0, now)
        )
        return AnalysisOutcome(
            decision=DECISION_DROPPED_UNPRICEABLE,
            reason=reason,
            calc=calc,
            steps_reprice_candidate=reprice_candidate,
            **meta,
        )

    # Display-only partial unit price (buy_quantity unknown): no order total / savings / ledger.
    if not calc.order_total_known:
        reason = f"display_only_price:{calc.invalid_reason or 'missing_quantity'};no_ledger"
        notification = None
        classification = None
        if memory_compare is not None:
            notification, drop_reason, classification = _prepare_memory_drop_push(
                db_path, deal=deal, analysis=analysis, calc=calc, memory_compare=memory_compare,
                now=now, dry_run=dry_run, chat_id=chat_id, region_blocked=region_blocked,
                region_province=region_province, region_city=region_city,
                region_hard_filter=region_hard_filter,
                brand_deal_cooldown_minutes=effective_brand_minutes,
                event_id=event_id,
            )
            reason = f"{reason};memory_price_drop;{drop_reason}"
            brand_suppressed = bool(
                notification is not None and notification.brand_cooldown_suppressed
            )
            return AnalysisOutcome(
                decision=DECISION_ANALYZED,
                reason=reason,
                calc=calc,
                classification=classification,
                notification=notification,
                brand_cooldown_suppressed=brand_suppressed,
                brand_cooldown_precheck=brand_suppressed,
                brand_cooldown_minutes=effective_brand_minutes,
                **meta,
            )
        if dry_run:
            reason = f"dry_run;{reason}"
        elif chat_id is None:
            reason = f"no_tg;{reason}"
        elif region_blocked:
            reason = f"region_hard_blocked;{reason}"
        elif calc.brand and calc.series_or_product:
            ref_key = spec_warning_key(calc, deal)
            if check_deal_cooldown(db_path, ref_key, 0.0, now):
                html_text, markup_json = build_partial_price_card(
                    calc=calc, analysis=analysis, deal=deal,
                    region_province=region_province, region_city=region_city,
                    region_hard_filter=region_hard_filter,
                )
                partial_snapshot = build_card_snapshot_data(
                    card_id="", event_id=None, chat_id=int(chat_id), deal=deal,
                    analysis=analysis, calc=calc, tier="normal", card_kind="price_reference",
                    price_history_id=None, personal_compare=None, now=now,
                    region_province=region_province, region_city=region_city,
                    region_hard_filter=region_hard_filter,
                )
                notification = NotificationPayload(
                    chat_id=int(chat_id),
                    html_text=html_text,
                    reply_markup_json=markup_json,
                    kind="price_reference",
                    dedup_key=ref_key,
                    unit_price=None,
                    snapshot_data=partial_snapshot,
                )
                reason += ";price_reference_queued"
            else:
                reason += ";reference_cooldown"
        return AnalysisOutcome(
            decision=DECISION_ANALYZED,
            reason=reason,
            calc=calc,
            notification=notification,
            **meta,
        )

    # Display-only roll price (卷纸 only has rolls, no weight): never enters ledger/benchmark.
    if not calc.ledger_eligible:
        reason = f"display_only_roll;label={calc.standard_unit_label}"
        if memory_compare is not None:
            notification, drop_reason, classification = _prepare_memory_drop_push(
                db_path, deal=deal, analysis=analysis, calc=calc, memory_compare=memory_compare,
                now=now, dry_run=dry_run, chat_id=chat_id, region_blocked=region_blocked,
                region_province=region_province, region_city=region_city,
                region_hard_filter=region_hard_filter,
                brand_deal_cooldown_minutes=effective_brand_minutes,
                event_id=event_id,
            )
            brand_suppressed = bool(
                notification is not None and notification.brand_cooldown_suppressed
            )
            return AnalysisOutcome(
                decision=DECISION_ANALYZED,
                reason=f"{reason};memory_price_drop;{drop_reason}",
                calc=calc,
                classification=classification,
                notification=notification,
                brand_cooldown_suppressed=brand_suppressed,
                brand_cooldown_precheck=brand_suppressed,
                brand_cooldown_minutes=effective_brand_minutes,
                **meta,
            )
        return AnalysisOutcome(
            decision=DECISION_ANALYZED,
            reason=reason,
            calc=calc,
            **meta,
        )

    # Compare-before-write: local stats come only from COMPLETED Beijing days before today.
    local_stats = query_local_stats(db_path, calc=calc, now=now)
    # Layer 2 only applies to effective head brands (model declaration + verification,
    # including strict per-category whitelist promotion) when exact local days <3.
    cohort_stats = LocalStats()
    if local_stats.days < 3 and _is_effective_head_brand(
        analysis, category, rules, resolved_custom, title=str(deal.title or "")
    ):
        try:
            cohort_stats = query_cohort_local_stats(db_path, calc=calc, now=now)
        except Exception:
            logger.debug("同品类头部参考查询失败（已忽略）", exc_info=True)
            cohort_stats = LocalStats()
    xianbao_market = None
    if local_stats.days < 3 and cohort_stats.days < 3 and xianbao_client is not None:
        try:
            xianbao_market = await fetch_xianbao_market(
                xianbao_client, deal=deal, analysis=analysis
            )
        except Exception as exc:  # never break pipeline for optional reference
            logger.debug("线报酷冷启动参考获取异常（已忽略）：%s", type(exc).__name__)
            xianbao_market = None

    benchmark = build_benchmark_snapshot(
        local_stats, calc=calc, xianbao=xianbao_market, cohort_stats=cohort_stats
    )
    if _defer_memory_check:
        active_ref: float | None = None
        if int(getattr(local_stats, "days", 0) or 0) >= COLD_START_MIN_DAYS:
            active_ref = _positive_finite_float(benchmark.median_unit)
        elif int(getattr(cohort_stats, "days", 0) or 0) >= COLD_START_MIN_DAYS:
            active_ref = _positive_finite_float(benchmark.cohort_median_unit)
        else:
            rel_baselines = (
                cold_start_baselines
                if cold_start_baselines is not None
                else (
                    dict(getattr(rules, "cold_start_baselines", {}) or {})
                    if rules is not None
                    else None
                )
            )
            active_ref = _positive_finite_float(
                quote_baseline(calc, rel_baselines, resolved_custom)
            )
        eff = _positive_finite_float(calc.effective_unit_price)
        if (
            eff is not None
            and active_ref is not None
            and eff < active_ref * rel_ratio
        ):
            blb_notification, blb_reason = _prepare_below_lower_bound_alert(
                db_path,
                deal=deal,
                analysis=analysis,
                calc=calc,
                now=now,
                dry_run=dry_run,
                chat_id=chat_id,
                region_blocked=region_blocked,
                region_province=region_province,
                region_city=region_city,
                region_hard_filter=region_hard_filter,
                override_unit_price=eff,
            )
            return AnalysisOutcome(
                decision=DECISION_DROPPED_UNPRICEABLE,
                reason=(
                    f"relative_anomaly_below_ref:eff={eff:.4f}"
                    f"<ref={active_ref:.4f}*{rel_ratio:.2f}{blb_reason}"
                ),
                calc=calc,
                benchmark=benchmark,
                notification=blb_notification,
                relative_anomaly=True,
                **meta,
            )
        if persist:
            memory_compare = _record_memory_compare(
                db_path, deal=deal, analysis=analysis, calc=calc, now=now,
                event_id=event_id, custom_categories=resolved_custom, rules=rules,
            )
        else:
            memory_compare = _preview_memory_compare(
                db_path, deal=deal, analysis=analysis, calc=calc, now=now,
                custom_categories=resolved_custom, rules=rules,
            )
    category_state = None
    try:
        category_state = get_effective_category_state(db_path, calc.category, now)
    except Exception:
        category_state = None
    category_mode = str(category_state["stock_mode"]) if category_state else "normal"
    classification = classify_alert(
        calc=calc, benchmark=benchmark, analysis=analysis, history_low=deal.history_low,
        category_mode=category_mode, cold_start_baselines=cold_start_baselines,
        rules=rules, custom_categories=resolved_custom,
        title=str(deal.title or ""),
    )
    # Append immutable snapshot only in immediate-persist mode; deferred mode writes once
    # after the final candidate is chosen (persist_analysis_side_effects).
    if persist:
        ledger_action, price_history_id = append_price_history_quote(
            db_path, calc=calc, analysis=analysis, deal=deal, now=now, event_id=event_id,
            rules=rules, custom_categories=resolved_custom,
        )
    else:
        # Deferred: commit_event_outcome writes inside its transaction and rewrites the reason.
        ledger_action, price_history_id = "deferred", None
    match_key = build_item_match_key(analysis, calc, deal)

    base_reason = (
        f"tier={classification.tier or 'none'};ledger={ledger_action};"
        f"reasons={','.join(classification.reasons) or 'none'}"
    )
    if memory_compare is not None:
        personal_compare_mem = build_personal_compare(db_path, analysis, calc, now=now, deal=deal)
        notification, drop_reason, drop_classification = _prepare_memory_drop_push(
            db_path, deal=deal, analysis=analysis, calc=calc, memory_compare=memory_compare,
            now=now, dry_run=dry_run, chat_id=chat_id, region_blocked=region_blocked,
            region_province=region_province, region_city=region_city,
            region_hard_filter=region_hard_filter, benchmark=benchmark,
            personal_compare=personal_compare_mem, price_history_id=price_history_id,
            category_mode=category_mode,
            # Genuine strict hot still breaks through a muted category; it is surfaced
            # as 🟢 降价提醒 (never falsely as 破底) while the memory drop is what triggered.
            allow_muted_hot=(classification.tier == "hot"),
            brand_deal_cooldown_minutes=effective_brand_minutes,
            event_id=event_id,
        )
        brand_suppressed = bool(
            notification is not None and notification.brand_cooldown_suppressed
        )
        if brand_suppressed:
            mem_reason = f"brand_deal_cooldown_precheck;{base_reason};memory_price_drop"
        elif notification is not None:
            mem_reason = f"push_queued:price_drop;{base_reason};memory_price_drop"
        else:
            mem_reason = f"{drop_reason};{base_reason};memory_price_drop"
        return AnalysisOutcome(
            decision=DECISION_ANALYZED,
            reason=mem_reason,
            calc=calc,
            benchmark=benchmark,
            classification=drop_classification,
            ledger_action=ledger_action,
            price_history_id=price_history_id,
            item_match_key=match_key,
            personal_compare=personal_compare_mem if notification is not None else None,
            category_mode=category_mode,
            notification=notification,
            deal_key=memory_alert_key(str(memory_compare.get("memory_key") or "")),
            brand_cooldown_suppressed=brand_suppressed,
            brand_cooldown_precheck=brand_suppressed,
            brand_cooldown_minutes=effective_brand_minutes,
            **meta,
        )
    if classification.tier is None:
        return AnalysisOutcome(
            decision=DECISION_ANALYZED,
            reason=base_reason,
            calc=calc,
            benchmark=benchmark,
            classification=classification,
            ledger_action=ledger_action,
            price_history_id=price_history_id,
            item_match_key=match_key,
            category_mode=category_mode,
            **meta,
        )

    if is_item_muted(db_path, match_key, now):
        return AnalysisOutcome(
            decision=DECISION_ANALYZED,
            reason=f"item_muted;{base_reason}",
            calc=calc,
            benchmark=benchmark,
            classification=classification,
            ledger_action=ledger_action,
            price_history_id=price_history_id,
            item_match_key=match_key,
            category_mode=category_mode,
            **meta,
        )

    if dry_run:
        return AnalysisOutcome(
            decision=DECISION_ANALYZED,
            reason=f"dry_run;{base_reason}",
            calc=calc,
            benchmark=benchmark,
            classification=classification,
            ledger_action=ledger_action,
            price_history_id=price_history_id,
            item_match_key=match_key,
            category_mode=category_mode,
            **meta,
        )
    if chat_id is None:
        return AnalysisOutcome(
            decision=DECISION_ANALYZED,
            reason=f"no_tg;{base_reason}",
            calc=calc,
            benchmark=benchmark,
            classification=classification,
            ledger_action=ledger_action,
            price_history_id=price_history_id,
            item_match_key=match_key,
            category_mode=category_mode,
            **meta,
        )
    if region_blocked:
        return AnalysisOutcome(
            decision=DECISION_ANALYZED,
            reason=f"region_hard_blocked;{base_reason}",
            calc=calc,
            benchmark=benchmark,
            classification=classification,
            ledger_action=ledger_action,
            price_history_id=price_history_id,
            item_match_key=match_key,
            category_mode=category_mode,
            **meta,
        )

    deal_key = deal_alert_key(calc)
    if not check_deal_cooldown(db_path, deal_key, calc.effective_unit_price, now):
        return AnalysisOutcome(
            decision=DECISION_ANALYZED,
            reason=f"cooldown_suppressed;{base_reason}",
            calc=calc,
            benchmark=benchmark,
            classification=classification,
            ledger_action=ledger_action,
            price_history_id=price_history_id,
            item_match_key=match_key,
            category_mode=category_mode,
            deal_key=deal_key,
            brand_cooldown_minutes=effective_brand_minutes,
            **meta,
        )

    brand_suppressed = not _brand_cooldown_allows(
        db_path,
        now=now,
        minutes=effective_brand_minutes,
        owner_chat_id=chat_id,
        kind=classification.tier,
        calc=calc,
        dedup_key=deal_key,
        item_match_key=match_key,
        event_id=event_id,
    )

    personal_compare = build_personal_compare(db_path, analysis, calc, now=now, deal=deal)
    snapshot_data = build_card_snapshot_data(
        card_id="", event_id=None, chat_id=int(chat_id), deal=deal, analysis=analysis,
        calc=calc, benchmark=benchmark, classification=classification, tier=classification.tier,
        card_kind="deal", price_history_id=price_history_id, personal_compare=personal_compare,
        now=now, region_province=region_province, region_city=region_city,
        region_hard_filter=region_hard_filter,
    )
    html_text, markup_json = build_deal_card(
        tier=classification.tier,
        calc=calc,
        analysis=analysis,
        benchmark=benchmark,
        deal=deal,
        history_low=deal.history_low,
        classification=classification,
        region_province=region_province,
        region_city=region_city,
        region_hard_filter=region_hard_filter,
    )
    outcome_reason = (
        f"brand_deal_cooldown_precheck;{base_reason}"
        if brand_suppressed
        else f"push_queued:{classification.tier};{base_reason}"
    )
    # NOTE: delivery cooldown is written by mark_notification_sent() only after confirmed send.
    return AnalysisOutcome(
        decision=DECISION_ANALYZED,
        reason=outcome_reason,
        calc=calc,
        benchmark=benchmark,
        classification=classification,
        ledger_action=ledger_action,
        price_history_id=price_history_id,
        item_match_key=match_key,
        personal_compare=personal_compare,
        category_mode=category_mode,
        notification=NotificationPayload(
            chat_id=int(chat_id),
            html_text=html_text,
            reply_markup_json=markup_json,
            kind=classification.tier,
            dedup_key=deal_key,
            unit_price=float(calc.effective_unit_price),
            snapshot_data=snapshot_data,
            brand_cooldown_suppressed=brand_suppressed,
        ),
        deal_key=deal_key,
        brand_cooldown_suppressed=brand_suppressed,
        brand_cooldown_precheck=brand_suppressed,
        brand_cooldown_minutes=effective_brand_minutes,
        **meta,
    )
