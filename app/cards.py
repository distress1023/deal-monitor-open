"""Phase 3.1 immutable card snapshots, native caption rendering, action keyboards and
personal-purchase comparison / delivery helper.

Card UI state (media_role / how_open / chat_id / message_id) lives in ``card_snapshots`` and is
mutated only in place (editMessageMedia / editMessageCaption / editMessageText); one deal rings once.
"""
from __future__ import annotations

import asyncio
import html as html_lib
import json
import logging
import re
import time
from contextlib import closing
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any
from urllib.parse import urlsplit

from app.benchmark import beijing_day_bounds
from app.calculator import CONTROLLED_CATEGORIES, PROCESSED_MEAT_RISK_FLAG, normalize_unit_for_category
from app.config import CARD_LAYOUT_COMPACT, CARD_LAYOUT_MINIMAL, _normalize_card_layout
from app.db import (
    connect,
    get_card_snapshot,
    get_media_cache,
    get_purchase_history_for_match,
    get_purchase_history_for_series_prefix,
    save_media_cache,
    update_card_snapshot,
)
from app.media_fetcher import (
    MediaFetcher,
    extract_buy_url_from_text,
    is_guangdiu_tutorial_image,
    validate_article_url,
    validate_buy_url,
)
from app.notifications import (
    classify_telegram_response,
    esc,
    extract_taokouling,
    is_broadcast_queue_item,
    is_region_warning,
    one_line,
)
from app.deal_validation import (
    filter_traffic_text,
    sanitize_purchase_fields,
    source_purchase_restrictions,
    strip_empty_buy_step_stubs,
)
from app.prefilter import normalize_field_text

logger = logging.getLogger("deal_monitor.cards")

_VISIBLE_TAG_RE = re.compile(r"<[^>]+>")


def _plain_text_len(html_text: str) -> int:
    return len(html_lib.unescape(_VISIBLE_TAG_RE.sub("", str(html_text or ""))))


def _html_to_plain(html_text: str, *, limit: int = 0) -> str:
    plain = _VISIBLE_TAG_RE.sub("", str(html_text or ""))
    plain = html_lib.unescape(plain)
    plain = re.sub(r"[ \t]+\n", "\n", plain)
    plain = re.sub(r"\n{3,}", "\n\n", plain).strip()
    if limit and len(plain) > limit:
        plain = plain[: max(0, limit - 1)] + "…"
    return plain

BJ_TZ = timezone(timedelta(hours=8), name="Asia/Shanghai")
CARD_INITIAL_VISIBLE_LIMIT = 400
CARD_EXPANDED_VISIBLE_LIMIT = 950
CAPTION_HARD_LIMIT = 1024
TRUNCATED_STEPS_MARKER = "…（完整步骤请点原文）"

_FLAVOR_WORDS = (
    "虾仁", "牛肉", "猪肉", "羊肉", "鸡肉", "韭菜", "荠菜", "白菜", "玉米", "三鲜", "菌菇",
    "酸菜", "芹菜", "大葱", "粉丝", "豆腐", "黑芝麻", "花生", "芝麻", "红豆", "紫薯", "奶黄",
    "豆沙", "莲蓉", "叉烧", "鲜肉", "荠菜", "泡菜", "咖喱", "番茄", "香辣", "原味", "桂花",
)


def _s(snapshot: Any, key: str, default: Any = None) -> Any:
    if isinstance(snapshot, dict):
        return snapshot.get(key, default)
    try:
        return snapshot[key]
    except Exception:
        try:
            value = getattr(snapshot, key)
            return default if value is None else value
        except Exception:
            return default


def _fmt_num(value: Any) -> str:
    try:
        f = float(value)
    except (TypeError, ValueError):
        return "0"
    if abs(f - round(f)) < 1e-9:
        return str(int(round(f)))
    return f"{f:.4f}".rstrip("0").rstrip(".")


def _money2(value: Any) -> str:
    try:
        return f"{float(value):.2f}"
    except (TypeError, ValueError):
        return "0.00"


def _suffix_from_label(label: Any) -> str:
    text = str(label or "").strip()
    if text.startswith("元/"):
        return text[2:] or "份"
    return text or "份"


# ---------------------------------------------------------------------------
# Strict item match key
# ---------------------------------------------------------------------------
def _detect_flavors(text: str) -> list[str]:
    src = normalize_field_text(text)
    found = [w for w in _FLAVOR_WORDS if w in src]
    # Drop subsumed shorter terms (e.g. 肉? no; 芝麻 inside 黑芝麻 keep both would over-split? keep sorted unique)
    return sorted(set(found))


def build_item_match_key(
    analysis: Any, calc: Any, deal: Any = None, *, custom_categories: Any = None
) -> str:
    """规范品牌 + 细分类 + 系列/核心属性(馅料) + 单包规格 + 纸品层数/尺寸 + 组合包数（单列）。"""
    brand = normalize_field_text(_get(analysis, "brand", "") or getattr(calc, "brand", ""))
    category = str(_get(analysis, "category", "") or getattr(calc, "category", "") or "").strip()
    series = _get(analysis, "series_or_product", "") or getattr(calc, "series_or_product", "")
    series_norm = normalize_field_text(series)
    title = str(getattr(deal, "title", "") or "") if deal is not None else ""
    flavors = _detect_flavors(f"{series} {title}")
    flavor_part = ",".join(flavors) if flavors else "-"
    unit_value = getattr(calc, "unit_spec_value", None)
    raw_unit = str(getattr(calc, "unit_spec_unit", "") or "").strip()
    if custom_categories and category not in set(CONTROLLED_CATEGORIES):
        norm_unit = normalize_unit_for_category(raw_unit, category, custom_categories)
        if norm_unit:
            raw_unit = norm_unit
    unit_unit = raw_unit.lower()
    unit_part = "unit_unknown"
    if unit_value is not None and unit_unit:
        try:
            v = float(unit_value)
            if unit_unit in {"g", "kg", "斤"}:
                grams = v * (1000.0 if unit_unit == "kg" else (500.0 if unit_unit == "斤" else 1.0))
                unit_part = f"{_fmt_num(grams)}g"
            elif unit_unit in {"ml", "l"}:
                mls = v * (1000.0 if unit_unit == "l" else 1.0)
                unit_part = f"{_fmt_num(mls)}ml"
            else:
                unit_part = f"{_fmt_num(v)}{unit_unit}"
        except (TypeError, ValueError):
            unit_part = f"{unit_value}{unit_unit}"
    packs = getattr(calc, "packs_per_item", None)
    packs_part = f"p{int(packs)}" if isinstance(packs, int) and packs > 0 else "p_unknown"
    layers_part = "-"
    size_part = "-"
    if category in set(CONTROLLED_CATEGORIES) and category.startswith("纸品-"):
        layers = getattr(calc, "tissue_layers", None)
        if layers is None:
            layers = _get(analysis, "tissue_layers", None)
        layers_part = f"L{int(layers)}" if layers else "L_unknown"
        if str(getattr(calc, "standard_unit_label", "") or "") == "元/100抽" or category.startswith(
            ("纸品-抽纸", "纸品-湿厕纸", "纸品-棉柔巾", "纸品-厨房用纸")
        ):
            size = getattr(calc, "tissue_size", None) or None
            size_part = str(size) if size else "size_unknown"
    if category in set(CONTROLLED_CATEGORIES) and category.startswith("进口-牙膏"):
        # Weight (g) vs volume (ml) must never collide even with equal numeric values.
        unit_part = f"{_fmt_num(unit_value)}{unit_unit}" if unit_value is not None else unit_part
    parts = [brand or "brand_unknown", category or "cat_unknown", series_norm or "series_unknown", flavor_part, unit_part, layers_part, size_part, packs_part]
    try:
        calc_flags = list(getattr(calc, "risk_flags", []) or [])
    except TypeError:
        calc_flags = []
    if PROCESSED_MEAT_RISK_FLAG in calc_flags:
        parts.append("processed_meat")
    return "|".join(parts)


def build_series_match_key(analysis: Any, calc: Any, deal: Any = None) -> str:
    series_key = build_item_match_key(analysis, calc, deal).split("|")
    return "|".join(series_key[:4]) + "|"


def item_display_label(analysis: Any) -> str:
    brand = str(_get(analysis, "brand", "") or "").strip()
    series = str(_get(analysis, "series_or_product", "") or "").strip()
    return " ".join(p for p in (brand, series) if p) or "好价商品"


def _get(analysis: Any, key: str, default: Any = None) -> Any:
    if isinstance(analysis, dict):
        return analysis.get(key, default)
    return getattr(analysis, key, default)


# ---------------------------------------------------------------------------
# Personal purchase comparison
# ---------------------------------------------------------------------------
def _comparison_processed_state(
    *, calc_risk_flags: Any = None, item_match_key: Any = None, product_key: Any = None
) -> bool:
    if calc_risk_flags:
        try:
            if PROCESSED_MEAT_RISK_FLAG in list(calc_risk_flags):
                return True
        except TypeError:
            pass
    if "|processed_meat" in str(item_match_key or ""):
        return True
    if "|调理拼接肉" in str(product_key or ""):
        return True
    return False


def build_personal_compare(
    db_path: str,
    analysis: Any,
    calc: Any,
    *,
    now: int,
    deal: Any = None,
) -> dict[str, Any] | None:
    """Compare current quote with personal purchases (unlimited history, is_deleted=0)."""
    if not getattr(calc, "ok", False) or not getattr(calc, "order_total_known", False):
        return None
    units = getattr(calc, "total_standard_units", None)
    if not units or float(units) <= 0:
        return None
    match_key = build_item_match_key(analysis, calc, deal)
    series_key = build_series_match_key(analysis, calc, deal)
    eff = float(getattr(calc, "effective_unit_price", 0.0) or 0.0)
    suffix = str(getattr(calc, "standard_unit_suffix", "") or _suffix_from_label(getattr(calc, "standard_unit_label", "")))
    current_label = str(getattr(calc, "standard_unit_label", "") or "")
    exact = get_purchase_history_for_match(db_path, match_key)
    exact = [r for r in exact if r.get("effective_unit_price") is not None and float(r["effective_unit_price"]) > 0]
    if exact:
        latest = exact[0]
        latest_price = float(latest["effective_unit_price"])
        label = str(latest.get("standard_unit_label") or current_label or "")
        label_suffix = _suffix_from_label(label)
        days = max(0, int((int(now) - int(latest["bought_at"])) // 86400))
        diff = (latest_price - eff) * float(units)
        compare_word = "少花" if diff > 0.005 else ("贵了" if diff < -0.005 else "持平")
        if diff > 0.005 or diff < -0.005:
            action = f"{compare_word} ¥{abs(diff):.2f}"
        else:
            action = "持平"
        display_line = (
            f"▸ 上次实买：¥{latest_price:.2f}/{label_suffix}（{days}天前）→ 这次买 "
            f"{_fmt_num(units)} {suffix}{action}"
        )
        min_price = min(float(r["effective_unit_price"]) for r in exact)
        is_low = eff < min_price - 1e-9
        return {
            "type": "exact",
            "item_match_key": match_key,
            "latest_unit_price": round(latest_price, 4),
            "latest_label": label,
            "latest_suffix": label_suffix,
            "days_ago": days,
            "latest_spec": str(latest.get("spec_summary") or ""),
            "current_unit_price": round(eff, 4),
            "current_total_units": float(units),
            "current_suffix": suffix,
            "diff_amount": round(diff, 2),
            "min_purchase_unit_price": round(min_price, 4),
            "is_personal_low": bool(is_low),
            "display_line": display_line,
        }
    series_rows = get_purchase_history_for_series_prefix(db_path, series_key)
    series_rows = [
        r for r in series_rows
        if r.get("effective_unit_price") is not None and float(r["effective_unit_price"]) > 0
    ]
    if series_rows:
        if not str(current_label or "").strip():
            return None
        current_processed = _comparison_processed_state(
            calc_risk_flags=getattr(calc, "risk_flags", None),
            item_match_key=match_key,
            product_key=getattr(calc, "product_key", None),
        )

        def _series_compatible(row: Any) -> bool:
            row_label = str(row.get("standard_unit_label") or "").strip()
            if not row_label or row_label != current_label:
                return False
            row_processed = _comparison_processed_state(
                item_match_key=row.get("item_match_key"),
                product_key=row.get("product_key"),
            )
            return row_processed == current_processed

        series_rows = [r for r in series_rows if _series_compatible(r)]
    if series_rows:
        latest = series_rows[0]
        label_suffix = _suffix_from_label(latest.get("standard_unit_label") or current_label)
        days = max(0, int((int(now) - int(latest["bought_at"])) // 86400))
        display_line = (
            f"▸ 同系列上次参考：¥{float(latest['effective_unit_price']):.2f}/{label_suffix}"
            f"（{days}天前，规格不同）"
        )
        return {
            "type": "series",
            "item_match_key": match_key,
            "series_key": series_key,
            "latest_unit_price": round(float(latest["effective_unit_price"]), 4),
            "days_ago": days,
            "latest_spec": str(latest.get("spec_summary") or ""),
            "display_line": display_line,
            "is_personal_low": False,
        }
    return None


def format_personal_compare_for_snapshot(compare: dict[str, Any] | None) -> str | None:
    if not compare:
        return None
    return json.dumps(compare, ensure_ascii=False)


# ---------------------------------------------------------------------------
# Snapshot data builder
# ---------------------------------------------------------------------------
def build_card_snapshot_data(
    *,
    card_id: str,
    event_id: int | None,
    chat_id: int | None,
    deal: Any,
    analysis: Any,
    calc: Any,
    benchmark: Any = None,
    classification: Any = None,
    tier: str | None = None,
    card_kind: str = "deal",
    price_history_id: int | None = None,
    personal_compare: dict[str, Any] | None = None,
    memory_compare: dict[str, Any] | None = None,
    now: int | None = None,
    source_media: dict[str, Any] | None = None,
    region_province: str = "",
    region_city: str = "",
    region_hard_filter: bool = False,
) -> dict[str, Any]:
    now = int(time.time() if now is None else now)
    brand = str(_get(analysis, "brand", "") or getattr(calc, "brand", "") or "").strip()
    series = str(_get(analysis, "series_or_product", "") or getattr(calc, "series_or_product", "") or "").strip()
    product_name = " ".join(p for p in (brand, series) if p) or one_line(getattr(deal, "title", "") or "好价商品", 60)
    platform = str(_get(analysis, "platform", "") or "").strip()
    spec_summary = str(getattr(calc, "spec_text", "") or getattr(calc, "partial_spec_text", "") or "").strip()
    if not spec_summary:
        unit_v = getattr(calc, "unit_spec_value", None)
        unit_u = getattr(calc, "unit_spec_unit", None)
        if unit_v is not None and unit_u:
            spec_summary = f"{_fmt_num(unit_v)}{unit_u}"
    if not spec_summary and memory_compare and memory_compare.get("missing_weight"):
        spec_summary = "规格/克重待确认"
    model_how_to_buy = str(_get(analysis, "how_to_buy", "") or "").strip()
    trusted_steps = [
        str(s).strip() for s in ((source_media or {}).get("buy_steps") or []) if str(s or "").strip()
    ]
    source_texts = [
        getattr(deal, "title", "") or "",
        getattr(deal, "summary", "") or "",
        getattr(deal, "content", "") or "",
        getattr(deal, "markdown", "") or "",
    ]
    how_to_buy, steps, _rejected_step = sanitize_purchase_fields(
        model_how_to_buy=model_how_to_buy,
        source_texts=source_texts,
        trusted_steps=trusted_steps or None,
    )
    safe_trusted_for_restrictions = [
        filter_traffic_text(s) for s in trusted_steps if filter_traffic_text(s)
    ]
    restrictions = source_purchase_restrictions(
        "\n".join([*source_texts, *safe_trusted_for_restrictions])
    ) if not _rejected_step else []
    token = "" if _rejected_step else extract_taokouling(
        getattr(deal, "summary", ""),
        getattr(deal, "title", ""),
        " ".join(steps),
    )
    region = str(_get(analysis, "region_restriction", None) or "").strip()
    region_warning = 1 if is_region_warning(
        region, region_province, region_city, hard_filter=region_hard_filter
    ) else 0
    order_known = bool(getattr(calc, "order_total_known", False))
    calc_ok = bool(getattr(calc, "ok", False))
    can_oneclick = bool(calc_ok and order_known and not getattr(calc, "display_only", False))
    units = float(getattr(calc, "total_standard_units", 0.0) or 0.0)
    buy_quantity = getattr(calc, "buy_quantity", None)
    units_per_order = None
    if order_known and units > 0 and buy_quantity:
        units_per_order = units / float(buy_quantity)
    elif not order_known:
        units_per_order = float(getattr(calc, "partial_units_per_item", 0.0) or 0.0) or None
    item_key = build_item_match_key(analysis, calc, deal)
    classification_reasons = ",".join(getattr(classification, "reasons", []) or []) if classification is not None else ""
    cold_baseline_unit = getattr(classification, "cold_baseline_unit", None) if classification is not None else None
    cohort_days = int(getattr(classification, "cohort_days", 0) or 0) if classification is not None else 0
    if not cohort_days:
        try:
            cohort_days = int(_s(benchmark, "cohort_days", 0) or 0) if benchmark is not None else 0
        except (TypeError, ValueError):
            cohort_days = 0
    cohort_median_unit = (
        getattr(classification, "cohort_median_unit", None) if classification is not None else None
    )
    if cohort_median_unit is None and benchmark is not None:
        cohort_median_unit = _s(benchmark, "cohort_median_unit", None)
    size_missing_warning = 1 if (
        classification is not None and getattr(classification, "size_missing_warning", False)
    ) else 0
    comparison_source = (
        getattr(classification, "comparison_source", None) if classification is not None else None
    )
    risk_flags: list[str] = []
    for source_flags in (
        getattr(calc, "risk_flags", None) if calc is not None else None,
        _get(analysis, "risk_flags", None) if analysis is not None else None,
    ):
        if isinstance(source_flags, str):
            source_flags = [source_flags]
        if isinstance(source_flags, (list, tuple)):
            for flag in source_flags:
                text = str(flag or "").strip()
                if text and text not in risk_flags:
                    risk_flags.append(text)
    # Static direct-purchase link: HTML extraction (source_media.buy_url) or xianbao
    # 好单/微博 summary text. Never fetched; invalid/unknown hosts are silently dropped.
    summary_text = ""
    if deal is not None:
        summary_text = str(getattr(deal, "summary", "") or "")
    buy_url = validate_buy_url((source_media or {}).get("buy_url")) if source_media else None
    if not buy_url:
        buy_url = extract_buy_url_from_text(summary_text)
    default_role = "price" if (source_media or {}).get("detail_image_url") else "product"
    # Personal compare computed without deal title? regenerate with deal title if matchup differs.
    if personal_compare is not None and personal_compare.get("item_match_key") not in (None, item_key):
        personal_compare = None
    snapshot: dict[str, Any] = {
        "card_id": str(card_id) if card_id is not None else None,
        "event_id": event_id,
        "price_history_id": price_history_id,
        "chat_id": chat_id,
        "message_id": None,
        "tier": tier or (getattr(classification, "tier", None) if classification is not None else None),
        "card_kind": card_kind,
        "product_name": product_name,
        "brand": brand,
        "category": str(getattr(calc, "category", "") or _get(analysis, "category", "") or ""),
        "series_or_product": series,
        "platform": platform,
        "spec_summary": spec_summary,
        "price_scope": getattr(calc, "price_scope", "") or "",
        "rebate_scope": getattr(calc, "rebate_scope", "") or "none",
        "price_already_after_rebate": 1 if getattr(calc, "price_already_after_rebate", False) else 0,
        "unit_spec_value": getattr(calc, "unit_spec_value", None),
        "unit_spec_unit": getattr(calc, "unit_spec_unit", None),
        "packs_per_item": getattr(calc, "packs_per_item", None),
        "buy_quantity": buy_quantity,
        "units_per_order": units_per_order,
        "order_total_known": 1 if order_known else 0,
        "can_oneclick_buy": 1 if can_oneclick else 0,
        "cash_total_cents": int(getattr(calc, "cash_total_cents", 0) or 0) if order_known else None,
        "rebate_cash_cents": int(getattr(calc, "rebate_cents", 0) or 0) if order_known else None,
        "effective_total_cents": int(getattr(calc, "effective_total_cents", 0) or 0) if order_known else None,
        "cash_unit_price": float(getattr(calc, "cash_unit_price", 0.0) or 0.0) if calc_ok else None,
        "effective_unit_price": float(getattr(calc, "effective_unit_price", 0.0) or 0.0) if calc_ok else None,
        "total_standard_units": units if order_known and units > 0 else None,
        "standard_unit_label": str(getattr(calc, "standard_unit_label", "") or ""),
        "rebate_desc": str(_get(analysis, "rebate_desc", "") or ""),
        "rebate_points_text": str(getattr(calc, "points_text", "") or _get(analysis, "rebate_points_text", "") or ""),
        "tissue_size": getattr(calc, "tissue_size", None) or _get(analysis, "tissue_size", None),
        "tissue_layers": getattr(calc, "tissue_layers", None) or _get(analysis, "tissue_layers", None),
        "partial_unit_price": (
            getattr(calc, "computed_unit_price", None)
            if card_kind == "below_lower_bound"
            else getattr(calc, "partial_unit_price", None)
        ),
        "partial_unit_suffix": (
            getattr(calc, "standard_unit_suffix", "") or getattr(calc, "partial_unit_suffix", "") or ""
            if card_kind == "below_lower_bound"
            else getattr(calc, "partial_unit_suffix", "") or ""
        ),
        "partial_spec_text": getattr(calc, "partial_spec_text", "") or "",
        "source": str(getattr(deal, "source", "") or ""),
        "source_url": str(getattr(deal, "url", "") or ""),
        "buy_url": buy_url,
        "post_id": (source_media or {}).get("post_id"),
        "main_image_url": (source_media or {}).get("main_image_url"),
        "detail_image_url": (source_media or {}).get("detail_image_url"),
        "buy_steps_json": json.dumps(steps, ensure_ascii=False),
        "how_to_buy": how_to_buy,
        "purchase_restrictions": "；".join(restrictions),
        "purchase_rejected": 1 if _rejected_step else 0,
        "taokouling": token,
        "region_text": one_line(region, 80) if region_warning else "",
        "region_warning": region_warning,
        "history_low": str(getattr(deal, "history_low", "") or ""),
        "classification_reasons": classification_reasons,
        "risk_flags_json": json.dumps(risk_flags, ensure_ascii=False) if risk_flags else None,
        "comparison_source": comparison_source,
        "cold_baseline_unit": cold_baseline_unit,
        "cohort_days": cohort_days,
        "cohort_median_unit": cohort_median_unit,
        "size_missing_warning": size_missing_warning,
        "personal_compare_json": format_personal_compare_for_snapshot(personal_compare),
        "memory_compare_json": (
            json.dumps(memory_compare, ensure_ascii=False) if memory_compare else None
        ),
        "item_match_key": item_key,
        "media_role": default_role,
        "how_open": 1,
        "is_photo": 0,
        "created_at": now,
        "updated_at": now,
    }
    if source_media:
        if source_media.get("main_image_url") is None:
            snapshot["main_image_url"] = None
        snapshot["detail_image_url"] = source_media.get("detail_image_url")
        snapshot["post_id"] = source_media.get("post_id")
        if not snapshot.get("buy_url"):
            snapshot["buy_url"] = validate_buy_url(source_media.get("buy_url"))
        # Trusted source steps are already synchronized by sanitize_purchase_fields above.
        snapshot["how_to_buy"] = how_to_buy
        snapshot["buy_steps_json"] = json.dumps(steps, ensure_ascii=False)
        snapshot["purchase_restrictions"] = "；".join(restrictions)
        snapshot["purchase_rejected"] = 1 if _rejected_step else 0
        snapshot["media_role"] = "price" if snapshot.get("detail_image_url") else "product"
        snapshot["how_open"] = 1
    return snapshot


# ---------------------------------------------------------------------------
# Caption rendering (HTML for photo caption / text card)
# ---------------------------------------------------------------------------
def _load_buy_steps(snapshot: Any) -> list[str]:
    raw = _s(snapshot, "buy_steps_json")
    steps: list[str] = []
    if isinstance(raw, str) and raw.strip():
        try:
            parsed = json.loads(raw)
            if isinstance(parsed, list):
                for item in parsed:
                    raw_step = str(item).strip()
                    if raw_step:
                        cleaned = strip_empty_buy_step_stubs(raw_step)
                        if cleaned:
                            steps.append(cleaned)
        except (TypeError, ValueError):
            steps = []
    if not steps:
        how = strip_empty_buy_step_stubs(str(_s(snapshot, "how_to_buy", "") or "").strip())
        if how:
            steps = [how]
    return steps


def _load_compare(snapshot: Any) -> dict[str, Any] | None:
    raw = _s(snapshot, "personal_compare_json")
    if not isinstance(raw, str) or not raw.strip():
        return None
    try:
        parsed = json.loads(raw)
        return parsed if isinstance(parsed, dict) else None
    except (TypeError, ValueError):
        return None


def _load_memory_compare(snapshot: Any) -> dict[str, Any] | None:
    raw = _s(snapshot, "memory_compare_json")
    if not isinstance(raw, str) or not raw.strip():
        return None
    try:
        parsed = json.loads(raw)
        return parsed if isinstance(parsed, dict) else None
    except (TypeError, ValueError):
        return None


def _load_risk_flags(snapshot: Any) -> list[str]:
    raw = _s(snapshot, "risk_flags_json")
    if isinstance(raw, list):
        return [str(x).strip() for x in raw if str(x).strip()]
    if not isinstance(raw, str) or not raw.strip():
        return []
    try:
        parsed = json.loads(raw)
    except (TypeError, ValueError):
        return []
    if not isinstance(parsed, list):
        return []
    return [str(x).strip() for x in parsed if str(x).strip()]


def _price_block_raw(snapshot: Any) -> tuple[str, str | None]:
    """Return (raw blockquote text, extra raw price note or None)."""
    kind = str(_s(snapshot, "card_kind", "deal") or "deal")
    if kind == "deal":
        mem = _load_memory_compare(snapshot)
        if mem and (
            _s(snapshot, "effective_unit_price") is None
            or not _s(snapshot, "order_total_known", 0)
        ):
            cur_cents = int(mem.get("current_price_cents") or 0)
            return f"本次 ¥{cur_cents / 100:.2f}\n规格/件数待确认 · 未计入严格单价账本", None
    if kind == "below_lower_bound":
        price = _s(snapshot, "partial_unit_price")
        try:
            p = float(price) if price is not None else None
        except (TypeError, ValueError):
            p = None
        suffix = (
            _s(snapshot, "partial_unit_suffix")
            or _suffix_from_label(_s(snapshot, "standard_unit_label"))
        )
        if p is not None and p == p and p not in (float("inf"), float("-inf")) and p > 0:
            headline = f"折算约 ¥{p:.2f}/{suffix} · 低于安全下限"
        else:
            headline = "价格待核对 · 低于安全下限"
        return (
            f"{headline}\n请核对原文总价和规格，本条未计入历史行情",
            None,
        )
    if kind == "spec_warning":
        return "规格/到手价证据不足，未入账\n不宣称新低，请点开原文核对", None
    if kind == "price_reference":
        price = _s(snapshot, "partial_unit_price")
        if price is None:
            price = _s(snapshot, "effective_unit_price")
        suffix = _s(snapshot, "partial_unit_suffix") or _suffix_from_label(_s(snapshot, "standard_unit_label"))
        return f"单件折合 ¥{_money2(price)}/{suffix}\n购买件数未明确，仅展示单价", None
    cash_cents = int(_s(snapshot, "cash_total_cents", 0) or 0)
    rebate_cents = int(_s(snapshot, "rebate_cash_cents", 0) or 0)
    eff_cents = int(_s(snapshot, "effective_total_cents", 0) or 0)
    cash = cash_cents / 100.0
    rebate = rebate_cents / 100.0
    effective = eff_cents / 100.0 if eff_cents else max(0.0, cash - rebate)
    eff_unit = _s(snapshot, "effective_unit_price")
    if eff_unit is None:
        units = float(_s(snapshot, "total_standard_units", 0) or 0)
        eff_unit = (effective / units) if units > 0 else 0.0
    suffix = _suffix_from_label(_s(snapshot, "standard_unit_label"))
    if rebate > 0:
        desc = one_line(_s(snapshot, "rebate_desc", "") or "返利", 14)
        block = (
            f"券后实付 ¥{cash:.2f}｜返{desc} ¥{rebate:.2f}\n"
            f"折合 ¥{effective:.2f}（¥{float(eff_unit):.2f}/{suffix}）"
        )
    else:
        block = f"券后实付 ¥{cash:.2f}\n¥{float(eff_unit):.2f}/{suffix}"
    return block, None


def _header_prefix(snapshot: Any) -> tuple[str, str]:
    kind = str(_s(snapshot, "card_kind", "deal") or "deal")
    if kind == "price_reference":
        return "💡", "单价参考"
    if kind == "below_lower_bound":
        return "⚠️", "疑似神漏｜请核对单位"
    if kind == "spec_warning":
        return "⚠️", "规格不全"
    tier = str(_s(snapshot, "tier", "") or "")
    if tier == "hot":
        return "🔥", "破底漏价"
    if tier == "price_drop":
        return "🟢", "降价提醒"
    return "🟢", "常规好价"


def _assemble_caption(
    snapshot: Any,
    *,
    product_raw: str,
    spec_raw: str,
    compare_raw: str,
    low_tag: bool,
    region_raw: str,
    steps: list[str] | None,
    how_open: bool,
    truncated: bool,
    memory_raw: str = "",
    reference_lines: list[str] | None = None,
) -> str:
    emoji, label = _header_prefix(snapshot)
    kind = str(_s(snapshot, "card_kind", "deal") or "deal")
    lines: list[str] = [f"{emoji} <b>{esc(label)}｜{esc(product_raw)}</b>"]
    if spec_raw:
        lines.append(esc(spec_raw))
    block_raw, _extra = _price_block_raw(snapshot)
    lines.append("<blockquote>" + esc(block_raw) + "</blockquote>")
    if memory_raw:
        lines.append(esc(memory_raw))
    for reference_line in reference_lines or []:
        if reference_line:
            lines.append(esc(reference_line))
    if compare_raw:
        lines.append(esc(compare_raw))
    if low_tag:
        lines.append("🎉 破个人实买史低")
    if region_raw:
        lines.append(f"⚠️ 限区提醒：{esc(region_raw)}")
    restrictions_raw = str(_s(snapshot, "purchase_restrictions", "") or "").strip()
    if restrictions_raw:
        lines.append(f"▸ 参与条件：{esc(restrictions_raw)}")
    token = str(_s(snapshot, "taokouling", "") or "").strip()
    if token:
        lines.append(f"<code>{esc(token)}</code>")
    if how_open:
        lines.append("")
        lines.append("▸ <b>怎么买</b>")
        if steps:
            for idx, step in enumerate(steps, start=1):
                lines.append(f"{idx}. {esc(step)}")
        if truncated:
            lines.append(TRUNCATED_STEPS_MARKER)
        if not steps and not truncated:
            lines.append("请点原文查看购买步骤。")
    return "\n".join(lines)


_CRITICAL_STEP_RE = re.compile(
    r"(?:仅限|不含|需拍|需领|必须先|务必|需先|领券|领[^，。；;\n]{0,6}券|"
    r"限新客|限会员|限购|不发货|不发|除外|不包邮|满\s*\d+\s*减\s*\d+|拍\s*\d+|下单\s*\d+)"
    r"[^，。；;\n]{0,20}"
)


def _safe_truncate_step(text: str, max_len: int) -> tuple[str, bool]:
    raw = str(text or "")
    if len(raw) <= max_len:
        return raw, False
    if max_len <= 1:
        return "…", True
    prefix = raw[: max_len - 1]
    critical = _CRITICAL_STEP_RE.findall(raw)
    if critical:
        # Do not cut off critical limitation wording. Keep full restriction clauses
        # (whole clauses only) and omit optional excess text before them.
        kept_parts = []
        for clause in re.split(r"([，,；;。])", raw):
            if not clause or clause in "，,；;。":
                if kept_parts and kept_parts[-1] not in "，,；;。":
                    kept_parts.append(clause)
                continue
            if _CRITICAL_STEP_RE.search(clause):
                kept_parts.append(clause)
        safe = "".join(kept_parts).strip()
        if safe and len(safe) <= max_len:
            return safe, True
        # Last resort: begin with the first complete critical clause itself.
        first = _CRITICAL_STEP_RE.search(raw)
        if first:
            clause = first.group(0).strip()
            if len(clause) <= max_len - 1:
                return clause + "…", True
            return clause[: max_len - 1] + "…", True
    return raw[: max_len - 1].rstrip() + "…", True


def render_card_caption(
    snapshot: Any,
    *,
    how_open: bool | None = None,
    layout: str | None = None,
    broadcast: bool = False,
) -> str:
    """Build HTML caption. Default (None/True): steps expanded, <=950 visible & <=1024 raw.

    Explicit how_open=False keeps the compact no-steps variant for internal callers/tests;
    all delivery paths use the expanded default (there is no collapse button anymore).
    ``broadcast=True`` hard-strips every personal purchase comparison line/tag.
    """
    _ = _normalize_card_layout(layout or CARD_LAYOUT_COMPACT)  # layout no longer affects keyboard
    if how_open is None:
        how_open = True
    product_full = str(_s(snapshot, "product_name", "") or "好价商品")
    platform = one_line(_s(snapshot, "platform", "") or "", 16)
    spec_full = one_line(_s(snapshot, "spec_summary", "") or "", 46)
    compare = None if broadcast else _load_compare(snapshot)
    compare_full = one_line(compare.get("display_line", ""), 76) if compare else ""
    memory = _load_memory_compare(snapshot)
    memory_full = one_line(memory.get("display_line", ""), 120) if memory else ""
    low_tag = False if broadcast else bool(compare and compare.get("is_personal_low"))
    region_full = one_line(_s(snapshot, "region_text", "") or "", 36) if _s(snapshot, "region_warning", 0) else ""
    reference_lines: list[str] = []
    cold_baseline_raw = _s(snapshot, "cold_baseline_unit")
    cohort_days_raw = _s(snapshot, "cohort_days", 0)
    cohort_median_raw = _s(snapshot, "cohort_median_unit")
    suffix = _suffix_from_label(_s(snapshot, "standard_unit_label", ""))
    try:
        if cold_baseline_raw is not None and float(cold_baseline_raw) > 0:
            reference_lines.append(
                f"▸ 冷启动参考：低于品类常识好价线 ¥{float(cold_baseline_raw):.2f}/{suffix}（本地账本积累中）"
            )
        elif int(cohort_days_raw or 0) >= 3 and cohort_median_raw is not None:
            reference_lines.append(
                f"▸ 同类参考：同品类近90天有{int(cohort_days_raw)}天报价，中位数 ¥{float(cohort_median_raw):.2f}"
            )
    except (TypeError, ValueError):
        pass
    if bool(_s(snapshot, "size_missing_warning", 0)):
        reference_lines.append("⚠️ 原文未标抽纸尺寸，请点开确认大小")
    if PROCESSED_MEAT_RISK_FLAG in _load_risk_flags(snapshot):
        reference_lines.append("⚠️ 调理拼接肉提醒：非原切肉，请核对配料表与烹饪说明")

    def spec_line(pn: int, sn: int) -> str:
        parts = []
        p = one_line(platform, 16) if platform else ""
        s = one_line(spec_full, sn) if spec_full else ""
        if p and s:
            parts.append(f"{p} · {s}")
        elif p or s:
            parts.append(p or s)
        return one_line(" ".join(parts), pn + sn + 4)

    # Initial screen: try progressively tighter raw clips until both visible<=400 and raw<=1024.
    base_html = ""
    chosen = None
    for prod_len, spec_len, cmp_len, reg_len, mem_len in (
        (26, 46, 76, 36, 120), (22, 38, 62, 30, 100), (16, 30, 44, 22, 80),
        (12, 22, 24, 14, 60), (8, 16, 0, 0, 0),
    ):
        p_raw = one_line(product_full, prod_len)
        s_raw = one_line(spec_line(spec_len, spec_len), spec_len + 20) if spec_len else ""
        c_raw = one_line(compare_full, cmp_len) if cmp_len and compare_full else ""
        r_raw = one_line(region_full, reg_len) if reg_len and region_full else ""
        m_raw = one_line(memory_full, mem_len) if mem_len and memory_full else ""
        candidate = _assemble_caption(
            snapshot, product_raw=p_raw, spec_raw=s_raw, compare_raw=c_raw, low_tag=low_tag,
            region_raw=r_raw, steps=None, how_open=False, truncated=False, memory_raw=m_raw,
            reference_lines=reference_lines,
        )
        chosen = (p_raw, s_raw, c_raw, r_raw, m_raw)
        base_html = candidate
        if _plain_text_len(candidate) <= CARD_INITIAL_VISIBLE_LIMIT and len(candidate) <= CAPTION_HARD_LIMIT:
            break
    assert chosen is not None
    if not how_open:
        return base_html

    p_raw, s_raw, c_raw, r_raw, m_raw_fallback = chosen
    steps_full = _load_buy_steps(snapshot)
    if not steps_full:
        expanded = _assemble_caption(
            snapshot, product_raw=p_raw, spec_raw=s_raw, compare_raw=c_raw, low_tag=low_tag,
            region_raw=r_raw, steps=[], how_open=True, truncated=False, memory_raw=memory_full,
            reference_lines=reference_lines,
        )
        return expanded if len(expanded) <= CAPTION_HARD_LIMIT else base_html

    # Expanded: fit complete original steps by reducing per-step/system raw budget before escaping.
    attempts = ((8, 180), (6, 150), (5, 120), (4, 100), (3, 80), (2, 64), (2, 44), (1, 44), (1, 28), (1, 14))
    best = base_html
    for max_steps, max_len in attempts:
        trimmed_steps: list[str] = []
        truncated = False
        for i, step in enumerate(steps_full):
            if i >= max_steps:
                truncated = True
                break
            text = step.strip()
            text, was_truncated = _safe_truncate_step(text, max_len)
            if was_truncated:
                truncated = True
            trimmed_steps.append(text)
        candidate = _assemble_caption(
            snapshot, product_raw=p_raw, spec_raw=s_raw, compare_raw=c_raw, low_tag=low_tag,
            region_raw=r_raw, steps=trimmed_steps, how_open=True, truncated=truncated,
            memory_raw=memory_full,
            reference_lines=reference_lines,
        )
        if _plain_text_len(candidate) <= CARD_EXPANDED_VISIBLE_LIMIT and len(candidate) <= CAPTION_HARD_LIMIT:
            return candidate
        best = candidate
    # Last resort: only marker (still never slices HTML).
    return _assemble_caption(
        snapshot, product_raw=p_raw, spec_raw=s_raw, compare_raw=c_raw, low_tag=low_tag,
        region_raw=r_raw, steps=[], how_open=True, truncated=True,
        memory_raw=m_raw_fallback or memory_full,
        reference_lines=reference_lines,
    )


def render_card_plain(
    snapshot: Any,
    *,
    how_open: bool | None = None,
    layout: str | None = None,
    broadcast: bool = False,
) -> str:
    return _html_to_plain(
        render_card_caption(snapshot, how_open=how_open, layout=layout, broadcast=broadcast), limit=0
    )


# ---------------------------------------------------------------------------
# Inline keyboard
# ---------------------------------------------------------------------------
def _valid_url(url: Any) -> str | None:
    candidate = str(url or "").strip()
    if not candidate or len(candidate) > 1900 or any(ch.isspace() for ch in candidate):
        return None
    if not candidate.lower().startswith(("http://", "https://")):
        return None
    return candidate


def _source_button_text(url: str) -> str:
    if validate_article_url(url) is not None:
        return "去值得买看原文 ↗"
    try:
        host = (urlsplit(url).hostname or "").lower()
    except ValueError:
        host = ""
    if host == "smzdm.com" or host.endswith(".smzdm.com"):
        return "去值得买看原文 ↗"
    return "去线报看原文 ↗"


def _callback(data: str) -> str:
    encoded = data.encode("utf-8")
    if len(encoded) > 64:
        raise ValueError("callback_data exceeds 64 bytes")
    return data


def build_reply_markup(
    snapshot: Any,
    *,
    how_open: bool | None = None,
    media_role: str | None = None,
    layout: str | None = None,
    is_photo: bool | None = None,
    broadcast: bool = False,
) -> dict[str, Any]:
    """Build the clean 2-row keyboard (image/how toggles removed).

    Row 1: [直达购买 ↗ (primary)] + [看原文 ↗] when a static direct buy URL exists;
           otherwise a full-width [去值得买看原文 ↗] / [去线报看原文 ↗] (primary).
    Row 2: [🛒 我买了] [🚫 买不到] [❌ 算错了] (private only; NEVER in broadcast mode).
    The legacy keyword args are accepted for caller compatibility but no longer alter layout.
    """
    _ = (how_open, media_role, layout, is_photo)
    card_id = str(_s(snapshot, "card_id", "") or "")
    rows: list[list[dict[str, Any]]] = []

    source_url = _valid_url(_s(snapshot, "source_url", ""))
    buy_url = validate_buy_url(_s(snapshot, "buy_url", ""))
    kind_guard = str(_s(snapshot, "card_kind", "deal") or "deal")
    tier_guard = str(_s(snapshot, "tier", "") or "")
    if kind_guard == "below_lower_bound" or tier_guard == "below_lower_bound":
        # Warning cards are source/feedback only: never a direct purchase button.
        buy_url = None
    if buy_url:
        row1 = [{"text": "直达购买 ↗", "url": buy_url, "style": "primary"}]
        if source_url:
            row1.append({"text": "看原文 ↗", "url": source_url})
        rows.append(row1)
    elif source_url:
        rows.append([{
            "text": _source_button_text(source_url),
            "url": source_url,
            "style": "primary",
        }])

    if card_id and not broadcast:
        card_kind = str(_s(snapshot, "card_kind", "deal") or "deal")
        tier = str(_s(snapshot, "tier", "") or "")
        if card_kind == "below_lower_bound" or tier == "below_lower_bound":
            # No one-click purchase from below-lower-bound cards; feedback only.
            rows.append([
                {"text": "🚫 买不到", "callback_data": _callback(f"no:{card_id}")},
                {"text": "❌ 算错了", "callback_data": _callback(f"bad:{card_id}")},
            ])
        else:
            rows.append([
                {"text": "🛒 我买了", "callback_data": _callback(f"buy:{card_id}")},
                {"text": "🚫 买不到", "callback_data": _callback(f"no:{card_id}")},
                {"text": "❌ 算错了", "callback_data": _callback(f"bad:{card_id}")},
            ])
    return {"inline_keyboard": rows}


def markup_json(markup: dict[str, Any] | None) -> str | None:
    if markup is None:
        return None
    return json.dumps(markup, ensure_ascii=False)


def _media_cache_entry_usable(
    cached: Any, *, role: str, current_url: Any
) -> bool:
    """Guard product-role TG file reuse against wrong source or tutorial images."""
    if not isinstance(cached, dict) or not cached.get("telegram_file_id"):
        return False
    if role != "product":
        return True
    cached_url = str(cached.get("source_url") or "")
    current = str(current_url or "")
    if not cached_url or not current or cached_url != current:
        return False
    if is_guangdiu_tutorial_image(current) or is_guangdiu_tutorial_image(cached_url):
        return False
    return True


def media_cache_source(snapshot: Any) -> str:
    """Media cache source namespace: 'webhook' for wb: fallback, else 'smzdm' article media."""
    post_id = str(_s(snapshot, "post_id", "") or "")
    if post_id.startswith("wb:"):
        return "webhook"
    if post_id or validate_article_url(_s(snapshot, "source_url", "")) is not None:
        return "smzdm"
    return str(_s(snapshot, "source", "") or "unknown")


def parse_callback_data(data: Any) -> tuple[str, list[str]] | None:
    text = str(data or "").strip()
    if not text or len(text.encode("utf-8")) > 64:
        return None
    parts = text.split(":")
    if not parts or not parts[0]:
        return None
    return parts[0], parts[1:]


def purchase_panel_markup(
    purchase_id: int, *, allow_mute: bool = True, version: int | None = None
) -> dict[str, Any]:
    rows: list[list[dict[str, Any]]] = []
    if allow_mute:
        rows.append([
            {"text": "🔇 静音同款30天", "callback_data": f"pm:{int(purchase_id)}:30"},
            {"text": "🔇 静音同款15天", "callback_data": f"pm:{int(purchase_id)}:15"},
            {"text": "不静音", "callback_data": f"pm:{int(purchase_id)}:0"},
        ])
    undo_data = (
        f"pu:{int(purchase_id)}:{int(version)}" if version is not None else f"pu:{int(purchase_id)}"
    )
    rows.append([
        {"text": "✏️ 改实付价", "callback_data": f"pe:{int(purchase_id)}:p"},
        {"text": "✏️ 改数量", "callback_data": f"pe:{int(purchase_id)}:q"},
        {"text": "↩️ 撤销", "callback_data": undo_data},
    ])
    return {"inline_keyboard": rows}


# ---------------------------------------------------------------------------
# Delivery helper (photo first, compact text fallback, no duplicate sends)
# ---------------------------------------------------------------------------
@dataclass
class DeliveryResult:
    ok: bool
    status: str = "ok"  # ok | transient | permanent | migrated | rate_limited
    status_code: int = 0
    error_code: int | None = None
    description: str = ""
    retry_after: int | None = None
    migrate_to_chat_id: int | None = None
    message_id: int | None = None
    file_id: str | None = None

    def __bool__(self) -> bool:
        return bool(self.ok)


def _safe_int(value: Any) -> int | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def _extract_result_info(raw: Any) -> dict[str, Any]:
    info: dict[str, Any] = {
        "ok": False, "status": "", "message_id": None, "file_id": None,
        "status_code": 0, "error_code": None, "description": "",
        "retry_after": None, "migrate_to_chat_id": None,
    }
    if raw is None:
        return info
    if isinstance(raw, dict):
        status = str(raw.get("status") or "").lower()
        info["status"] = status
        info["ok"] = bool(raw.get("ok")) or status == "ok"
        info["message_id"] = _safe_int(raw.get("message_id"))
        if raw.get("file_id") is not None:
            info["file_id"] = str(raw.get("file_id"))
        info["status_code"] = _safe_int(raw.get("status_code")) or 0
        info["error_code"] = _safe_int(raw.get("error_code"))
        info["description"] = str(raw.get("description") or "")
        info["retry_after"] = _safe_int(raw.get("retry_after"))
        info["migrate_to_chat_id"] = _safe_int(raw.get("migrate_to_chat_id"))
        params = raw.get("parameters")
        if isinstance(params, dict):
            if info["retry_after"] is None:
                info["retry_after"] = _safe_int(params.get("retry_after"))
            if info["migrate_to_chat_id"] is None:
                info["migrate_to_chat_id"] = _safe_int(params.get("migrate_to_chat_id"))
        return info
    if isinstance(raw, (tuple, list)):
        info["ok"] = bool(raw[0]) if raw else False
        if len(raw) > 1:
            info["message_id"] = _safe_int(raw[1])
        if len(raw) > 2 and isinstance(raw[2], dict):
            nested = _extract_result_info(raw[2])
            for key in ("status_code", "error_code", "description", "retry_after", "migrate_to_chat_id"):
                if nested.get(key):
                    info[key] = nested[key]
        return info
    if hasattr(raw, "ok"):
        info["ok"] = bool(getattr(raw, "ok", False))
        info["status"] = str(getattr(raw, "status", "") or "")
        info["message_id"] = _safe_int(getattr(raw, "message_id", None))
        info["status_code"] = _safe_int(getattr(raw, "status_code", None)) or 0
        info["error_code"] = _safe_int(getattr(raw, "error_code", None))
        info["description"] = str(getattr(raw, "description", "") or "")
        info["retry_after"] = _safe_int(getattr(raw, "retry_after", None))
        info["migrate_to_chat_id"] = _safe_int(getattr(raw, "migrate_to_chat_id", None))
        return info
    info["ok"] = bool(raw)
    return info


def _is_media_format_error(status_code: int, description: str) -> bool:
    if status_code not in (0, 400, 415):
        return False
    low = str(description or "").lower()
    if any(skip in low for skip in ("chat not found", "upgraded to a supergroup", "bot was kicked", "forbidden")):
        return False
    return any(
        marker in low
        for marker in (
            "photo", "image", "media", "file", "dimension", "jpeg", "jpg", "png", "webp",
            "file_id", "file identifier", "file reference", "process_failed", "too big",
            "too large", "can't parse", "wrong remote file",
        )
    )


def _classify_failure(info: dict[str, Any]) -> tuple[str, int | None, int | None]:
    normalized = classify_telegram_response(info)
    status = str(normalized.get("status") or "transient")
    if status == "ok":
        status = "transient"
    return (
        status,
        _safe_int(normalized.get("retry_after")),
        _safe_int(normalized.get("migrate_to_chat_id")),
    )


def _failure_result(info: dict[str, Any]) -> DeliveryResult:
    normalized = classify_telegram_response(info)
    status = str(normalized.get("status") or "transient")
    if status == "ok":
        status = "transient"
    return DeliveryResult(
        False,
        status,
        status_code=int(normalized.get("status_code") or 0),
        error_code=_safe_int(normalized.get("error_code")),
        description=str(normalized.get("description") or ""),
        retry_after=_safe_int(normalized.get("retry_after")),
        migrate_to_chat_id=_safe_int(normalized.get("migrate_to_chat_id")),
    )


_CARD_SECONDARY_WRITE_TIMEOUT = 0.25


def _short_update_card_snapshot(
    db_path: str,
    card_id: str,
    *,
    chat_id: int,
    message_id: Any,
    is_photo: int,
    media_role: str,
    updated_at: int,
    timeout: float = _CARD_SECONDARY_WRITE_TIMEOUT,
) -> bool:
    with closing(connect(db_path, timeout=timeout)) as conn:
        cur = conn.execute(
            "UPDATE card_snapshots SET chat_id = ?, message_id = ?, is_photo = ?, "
            "media_role = ?, how_open = 1, updated_at = ? WHERE card_id = ?",
            (
                int(chat_id), message_id, int(is_photo), str(media_role),
                int(updated_at), str(card_id),
            ),
        )
        return bool(cur.rowcount)


def _short_save_media_cache(
    db_path: str,
    *,
    source: str,
    post_id: str,
    media_role: str,
    source_url: str | None,
    telegram_file_id: str,
    now: int | None = None,
    timeout: float = _CARD_SECONDARY_WRITE_TIMEOUT,
) -> None:
    timestamp = int(time.time() if now is None else now)
    with closing(connect(db_path, timeout=timeout)) as conn:
        conn.execute(
            """
            INSERT INTO media_cache (source, post_id, media_role, source_url, telegram_file_id, updated_at)
            VALUES (?, ?, ?, ?, ?, ?)
            ON CONFLICT(source, post_id, media_role) DO UPDATE SET
                source_url = excluded.source_url,
                telegram_file_id = excluded.telegram_file_id,
                updated_at = excluded.updated_at
            """,
            (
                str(source), str(post_id), str(media_role), source_url,
                str(telegram_file_id), timestamp,
            ),
        )


class CardDeliveryService:
    """Delivers a queued notification as native photo card or compact text card."""

    def __init__(
        self,
        db_path: str,
        sender: Any,
        *,
        media_fetcher: MediaFetcher | None = None,
        enable_photo_cards: bool = True,
        layout: str = CARD_LAYOUT_COMPACT,
        heartbeat: Any = None,
        broadcast_prefer_product_photo: bool = False,
    ) -> None:
        self.db_path = db_path
        self.sender = sender
        self.media_fetcher = media_fetcher
        self.enable_photo_cards = bool(enable_photo_cards)
        self.layout = _normalize_card_layout(layout)
        self.heartbeat = heartbeat
        self.broadcast_prefer_product_photo = bool(broadcast_prefer_product_photo)

    def _last_message_id(self) -> int | None:
        value = getattr(self.sender, "last_message_id", None)
        try:
            return int(value) if value is not None else None
        except (TypeError, ValueError):
            return None

    async def _send_text_raw(
        self,
        text: str,
        *,
        chat_id: int,
        reply_markup: dict[str, Any] | None,
        parse_mode: str | None = None,
    ) -> DeliveryResult:
        result_sender = getattr(self.sender, "send_message_result", None)
        if callable(result_sender):
            try:
                raw = await result_sender(
                    text,
                    parse_mode=parse_mode,
                    reply_markup=reply_markup,
                    disable_notification=False,
                    chat_id=int(chat_id),
                )
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                return DeliveryResult(False, "transient", description=type(exc).__name__)
            info = _extract_result_info(raw)
            if info["ok"]:
                return DeliveryResult(
                    True, "ok", message_id=info.get("message_id"),
                    status_code=int(info.get("status_code") or 0),
                )
            return _failure_result(info)
        send_fn = getattr(self.sender, "send_message", None)
        if not callable(send_fn):
            return DeliveryResult(False, "permanent", description="sender_missing")
        try:
            ok = bool(await send_fn(
                text,
                parse_mode=parse_mode,
                reply_markup=reply_markup,
                disable_notification=False,
                chat_id=int(chat_id),
            ))
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            return DeliveryResult(False, "transient", description=type(exc).__name__)
        if ok:
            return DeliveryResult(True, "ok", message_id=self._last_message_id())
        return DeliveryResult(False, "transient", description="sender_failed")

    async def _best_effort_secondary(self, op: str, fn: Any, *args: Any, **kwargs: Any) -> None:
        """Best-effort post-acceptance state write; never changes the send result."""
        try:
            await asyncio.to_thread(fn, *args, **kwargs)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.warning(
                "卡片附属写入未完成（操作=%s，类型=%s；已保留发送成功结果）",
                op, type(exc).__name__,
            )

    @staticmethod
    def _notify_primary_accepted(on_accepted: Any) -> None:
        if on_accepted is None:
            return
        try:
            on_accepted()
        except Exception as exc:
            logger.warning("卡片受理保护登记异常（类型=%s）", type(exc).__name__)

    async def _send_text_card(
        self, snapshot: dict[str, Any], chat_id: int, *, on_accepted: Any = None
    ) -> DeliveryResult:
        caption_html = render_card_caption(snapshot, how_open=True, layout=self.layout)
        plain = _html_to_plain(caption_html, limit=0)
        role = "price" if _valid_url(snapshot.get("detail_image_url")) else "product"
        markup = build_reply_markup(snapshot, how_open=True, media_role=role, layout=self.layout, is_photo=False)
        result = await self._send_text_raw(plain, chat_id=chat_id, reply_markup=markup, parse_mode=None)
        if result.ok:
            self._notify_primary_accepted(on_accepted)
            await self._best_effort_secondary(
                "card_snapshot_text",
                _short_update_card_snapshot,
                self.db_path, snapshot["card_id"], chat_id=int(chat_id),
                message_id=result.message_id, is_photo=0, media_role=role,
                updated_at=int(time.time()),
            )
        return result

    def _broadcast_text_markup(self, item: dict[str, Any]) -> dict[str, Any] | None:
        raw = self._parse_markup(item.get("reply_markup_json"))
        if not isinstance(raw, dict):
            return None
        rows: list[list[dict[str, Any]]] = []
        for row in raw.get("inline_keyboard") or []:
            if not isinstance(row, list):
                continue
            safe: list[dict[str, Any]] = []
            for button in row:
                if not isinstance(button, dict) or "callback_data" in button:
                    continue
                url = _valid_url(button.get("url"))
                if url:
                    clean = dict(button)
                    clean["url"] = url
                    safe.append(clean)
            if safe:
                rows.append(safe)
        return {"inline_keyboard": rows[:1]} if rows else None

    async def _send_broadcast_text(self, item: dict[str, Any], chat_id: int) -> DeliveryResult:
        """Send a plain broadcast card without touching private card state or personal data."""
        card_id = item.get("card_id")
        snapshot = (
            await asyncio.to_thread(get_card_snapshot, self.db_path, str(card_id))
            if card_id else None
        )
        if snapshot is not None:
            plain = render_card_plain(snapshot, how_open=True, layout=self.layout, broadcast=True)
            markup_obj = build_reply_markup(
                snapshot, how_open=True, layout=self.layout, is_photo=False, broadcast=True
            )
            markup = markup_obj if markup_obj.get("inline_keyboard") else None
            parse_mode = None
        else:
            plain = str(item.get("html_text") or "")
            markup = self._broadcast_text_markup(item)
            kind = str(item.get("kind") or "").strip().lower()
            parse_mode = "HTML" if kind == "broadcast:watch_alert" else None
        return await self._send_text_raw(
            plain, chat_id=int(chat_id), reply_markup=markup, parse_mode=parse_mode
        )

    async def _deliver_broadcast(self, item: dict[str, Any]) -> DeliveryResult:
        """Group/channel delivery: reuse cached file_id when available; never mutate private state."""
        try:
            chat_id = int(item.get("chat_id") or 0)
        except (TypeError, ValueError):
            return DeliveryResult(False, "permanent", description="invalid_chat_id")
        if not chat_id:
            return DeliveryResult(False, "permanent", description="invalid_chat_id")
        card_id = item.get("card_id")
        snapshot = (
            await asyncio.to_thread(get_card_snapshot, self.db_path, str(card_id))
            if card_id else None
        )
        if snapshot is None:
            return await self._send_broadcast_text(item, chat_id)
        caption = render_card_caption(snapshot, how_open=True, layout=self.layout, broadcast=True)
        markup_obj = build_reply_markup(
            snapshot, how_open=True, layout=self.layout, is_photo=False, broadcast=True
        )
        markup = markup_obj if markup_obj.get("inline_keyboard") else None
        source = media_cache_source(snapshot)
        post_id = str(snapshot.get("post_id") or "")
        try_photo = bool(
            self.enable_photo_cards
            and callable(getattr(self.sender, "send_photo_card", None))
            and source
            and post_id
        )
        if try_photo:
            if self.broadcast_prefer_product_photo:
                role_candidates = (("product", snapshot.get("main_image_url")),)
            else:
                role_candidates = (
                    ("price", snapshot.get("detail_image_url")),
                    ("product", snapshot.get("main_image_url")),
                )
            seen_urls: set[str] = set()
            for role, raw_url in role_candidates:
                url = _valid_url(raw_url)
                if not url or url in seen_urls:
                    continue
                seen_urls.add(url)
                cached = await asyncio.to_thread(
                    get_media_cache, self.db_path, source, post_id, role
                )
                if not _media_cache_entry_usable(cached, role=role, current_url=url):
                    continue
                file_id = str(cached.get("telegram_file_id") or "") if cached else ""
                if not file_id:
                    continue
                try:
                    outcome = await self.sender.send_photo_card(
                        caption,
                        photo_bytes=None,
                        file_id=file_id,
                        reply_markup=markup,
                        chat_id=chat_id,
                        disable_notification=False,
                    )
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    return DeliveryResult(False, "transient", description=type(exc).__name__)
                info = _extract_result_info(outcome)
                if info["ok"]:
                    return DeliveryResult(True, "ok", message_id=info.get("message_id"), file_id=file_id)
                failure = _failure_result(info)
                if failure.status == "permanent" and _is_media_format_error(
                    failure.status_code, failure.description
                ):
                    logger.info("群广播图片格式被拒（chat=%s card=%s），尝试纯文字广播", chat_id, card_id)
                    break
                return failure
        return await self._send_broadcast_text(item, chat_id)

    async def deliver(
        self, item: dict[str, Any], *, on_accepted: Any = None
    ) -> DeliveryResult:
        """Return DeliveryResult (truthy iff delivered) with Telegram error semantics preserved."""
        if is_broadcast_queue_item(item):
            return await self._deliver_broadcast(item)
        card_id = item.get("card_id")
        chat_id = int(item.get("chat_id") or 0)
        if not card_id:
            return await self._send_text_raw(
                item.get("html_text") or "", chat_id=chat_id,
                reply_markup=self._parse_markup(item.get("reply_markup_json")), parse_mode="HTML",
            )
        snapshot = await asyncio.to_thread(get_card_snapshot, self.db_path, str(card_id))
        if snapshot is None:
            return await self._send_text_raw(
                item.get("html_text") or "", chat_id=chat_id,
                reply_markup=self._parse_markup(item.get("reply_markup_json")), parse_mode="HTML",
            )
        chat_id = int(item.get("chat_id") or snapshot.get("chat_id") or 0)
        source = media_cache_source(snapshot)
        post_id = str(snapshot.get("post_id") or "")
        image_candidates: list[tuple[str, str]] = []
        for role, raw_url in (
            ("price", snapshot.get("detail_image_url")),
            ("product", snapshot.get("main_image_url")),
        ):
            url = _valid_url(raw_url)
            if url and all(url != existing for _, existing in image_candidates):
                image_candidates.append((role, url))
        try_photo = bool(
            self.enable_photo_cards
            and image_candidates
            and callable(getattr(self.sender, "send_photo_card", None))
        )
        if try_photo:
            for role, image_url in image_candidates:
                file_id = None
                if source and post_id:
                    cached = await asyncio.to_thread(
                        get_media_cache, self.db_path, source, post_id, role
                    )
                    if _media_cache_entry_usable(cached, role=role, current_url=image_url):
                        file_id = str(cached["telegram_file_id"])
                image_bytes = None
                mime = "image/jpeg"
                if not file_id and self.media_fetcher is not None:
                    image = self.media_fetcher.get_cached_image(image_url)
                    if image is None:
                        try:
                            try:
                                image = await self.media_fetcher.download_image(
                                    image_url, allow_webhook_host=True
                                )
                            except TypeError:
                                # Compatibility with older test doubles that accept only (url).
                                image = await self.media_fetcher.download_image(image_url)
                        except Exception:
                            image = None
                    if image is not None:
                        image_bytes, mime = image.content, image.mime
                if not (file_id or image_bytes):
                    continue
                caption = render_card_caption(snapshot, how_open=True, layout=self.layout)
                markup = build_reply_markup(
                    snapshot, how_open=True, media_role=role, layout=self.layout, is_photo=True
                )
                try:
                    outcome = await self.sender.send_photo_card(
                        caption,
                        photo_bytes=image_bytes,
                        mime=mime,
                        file_id=file_id,
                        reply_markup=markup,
                        chat_id=chat_id,
                        disable_notification=False,
                    )
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    return DeliveryResult(False, "transient", description=type(exc).__name__)
                info = _extract_result_info(outcome)
                if info["ok"]:
                    message_id = info.get("message_id")
                    new_file_id = info.get("file_id")
                    self._notify_primary_accepted(on_accepted)
                    if new_file_id and source and post_id:
                        await self._best_effort_secondary(
                            "media_cache",
                            _short_save_media_cache,
                            self.db_path, source=source, post_id=post_id, media_role=role,
                            source_url=image_url, telegram_file_id=str(new_file_id),
                            now=int(time.time()),
                        )
                    await self._best_effort_secondary(
                        "card_snapshot_photo",
                        _short_update_card_snapshot,
                        self.db_path, snapshot["card_id"], chat_id=chat_id,
                        message_id=message_id, is_photo=1, media_role=role,
                        updated_at=int(time.time()),
                    )
                    result_file_id = (
                        str(new_file_id) if new_file_id
                        else (str(file_id) if file_id else None)
                    )
                    return DeliveryResult(
                        True, "ok", message_id=message_id,
                        file_id=result_file_id,
                    )
                failure = _failure_result(info)
                if failure.status == "permanent" and _is_media_format_error(
                    failure.status_code, failure.description
                ):
                    logger.info("Telegram 明确拒绝图片卡（card=%s），降级纯文字卡片且不补发图片", card_id)
                    break
                # Ambiguous/5xx/429/permanent errors: let dispatcher decide retry/terminal.
                return failure
        return await self._send_text_card(snapshot, chat_id, on_accepted=on_accepted)

    @staticmethod
    def _parse_markup(raw: Any) -> dict[str, Any] | None:
        if isinstance(raw, dict):
            return raw
        if not raw:
            return None
        try:
            parsed = json.loads(raw)
            return parsed if isinstance(parsed, dict) else None
        except (TypeError, ValueError):
            return None
