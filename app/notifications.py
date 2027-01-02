"""Phase 2.1 Telegram HTML card builder + atomic expiring notification queue worker."""
from __future__ import annotations

import asyncio
import html
import inspect
import json
import logging
import random
import re
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from contextvars import ContextVar
from typing import Any, Protocol
from urllib.parse import urlsplit

from app.benchmark import BenchmarkSnapshot
from app.calculator import PROCESSED_MEAT_RISK_FLAG, CalcResult
from app.deal_validation import (
    GLOBAL_EXCLUDED_REASON,
    filter_traffic_text,
    global_product_exclusion_reason,
    sanitize_purchase_fields,
    source_purchase_restrictions,
)
from app.db import (
    cancel_below_lower_bound_public_tasks,
    cancel_removed_broadcasts,
    cancel_steal_tasks,
    cancel_wecom_notification,
    claim_due_notification,
    connect,
    expire_notifications,
    is_sqlite_lock_error,
    fetch_due_notifications,
    finalize_wecom_cover_decision,
    get_card_snapshot,
    get_wecom_cover_quota_usage,
    mark_notification_expired,
    mark_notification_failed,
    mark_notification_invalid,
    mark_notification_retry,
    mark_notification_sent,
    mark_wecom_notification_retry,
    mark_wecom_notification_sent,
    mark_wecom_notification_terminal,
    requeue_stale_claims,
    reserve_wecom_cover_quota,
    _beijing_day_str,
)
from app.wecom import (
    WECOM_MAX_UNKNOWN_RETRIES,
    WECOM_PRODUCT_QUEUE_KINDS,
    WECOM_QUEUE_KINDS,
    WECOM_RETRY_DELAYS,
    WECOM_STEAL_KIND,
    WECOM_WATCH_KIND,
    build_wecom_decided_markup,
    intersect_parties,
    intersect_recipients,
    parse_wecom_queue_envelope,
    parse_wecom_queue_meta,
    register_wecom_secret,
    validate_hosted_wecom_cover_url,
    validate_wecom_meta,
    validate_wecom_url,
    wecom_allowed_to_send,
    wecom_binding_fingerprint,
    wecom_corp_fingerprint,
    wecom_status,
)
from app.wecom_poster import (
    WeComCoverRuntime,
    poster_cache_key,
    validate_wecom_poster_spec,
)
from app.xianbao_public import (
    article_id_from_record,
    extract_xianbao_article_id,
    is_invalid_consensus,
)

logger = logging.getLogger("deal_monitor.notify")

QUEUE_TTL_SECONDS = 7200
QUEUE_RETRY_DELAYS: tuple[int, ...] = (60, 180, 300)
CLAIM_TIMEOUT_SECONDS = 300
DELAYED_CONSENSUS_THRESHOLD_SECONDS = 900
_COVER_ROW_ERROR = object()
_SQLITE_SHORT_TIMEOUT = 0.08
_SQLITE_MAINTENANCE_BUDGET = 1.25
_SQLITE_CONFIRM_BUDGET = 2.0
_SQLITE_EXECUTOR = ThreadPoolExecutor(max_workers=2, thread_name_prefix="dm-sqlite")
_XB_LINK_RE = re.compile(r"https?://(?:www\.|new\.)?xianbao\.fun/[^\s\"'<>]+", re.IGNORECASE)


class SQLiteLockDeferred(Exception):
    """Internal: bounded SQLite BUSY/LOCKED retry budget was exhausted safely."""


def _sqlite_stats_template() -> dict[str, Any]:
    return {
        "lock_busy": 0,
        "lock_retries": 0,
        "deferred": 0,
        "confirmed": 0,
        "recovered": 0,
        "pending_confirm": 0,
        "non_lock_errors": 0,
        "wait_ms": 0.0,
        "operations": {},
    }

def _picurl_has_explicit_risk(picurl: str) -> bool:
    """True when the URL itself carries explicit unsafe image hints.

    Used only for legacy rows without recoverable event evidence, so a tutorial /
    order / QR / conflict URL cannot be sent merely because the raw event is gone.
    Hosted WeCom URLs are opaque and never judged by path tokens here.
    """
    text = str(picurl or "").strip()
    if not text:
        return False
    try:
        host = (urlsplit(text).hostname or "").rstrip(".").lower()
    except Exception:
        return True
    if host in {"wework.qpic.cn", "p.qpic.cn"}:
        return False
    try:
        from app.adapters.xianbao import _image_url_has_sensitive_hint
        from app.media_fetcher import _guangdiu_dimension_scan

        if _image_url_has_sensitive_hint(text):
            return True
        if host == "l.guangdiu.com":
            ok, pairs, ambiguous = _guangdiu_dimension_scan(text)
            if ok and ((500, 1500) in pairs or len(pairs) > 1 or ambiguous):
                return True
    except Exception:
        return False
    return False


_URL_RE = re.compile(r"https?://\S+", re.IGNORECASE)
_TAOKOU_RE = re.compile(r"[￥¥][A-Za-z0-9]{6,24}[￥¥]")
_REGION_EXCLUDE_ACTIONS = (
    "除外|不发货|不发|不售|不卖|不支持|无货|不参与|不可购|不能买|停发|限售|"
    "不配送|不到货|无法配送"
)
_REGION_GENERIC_NATIONWIDE = ("全国", "不限", "无限制", "全国通发", "全国包邮", "全国可拍")
_REGION_SUFFIXES = ("壮族自治区", "回族自治区", "维吾尔自治区", "自治区", "省", "市", "地区", "区域")
_REGION_HARD_FILTER_DEFAULT = False


def _region_tokens(province: Any, city: Any) -> list[str]:
    tokens: list[str] = []
    for raw in (province, city):
        text = str(raw or "").strip()
        if not text:
            continue
        candidates = [text]
        for suffix in _REGION_SUFFIXES:
            if text.endswith(suffix) and len(text) > len(suffix) + 1:
                candidates.append(text[: -len(suffix)].strip())
        for cand in candidates:
            if cand and cand not in tokens:
                tokens.append(cand)
    return tokens


def _region_exclusion_re(province: Any = "", city: Any = "") -> re.Pattern[str] | None:
    tokens = _region_tokens(province, city)
    if not tokens:
        return None
    alt = "|".join(re.escape(t) for t in sorted(tokens, key=len, reverse=True))
    acts = _REGION_EXCLUDE_ACTIONS
    pattern = (
        rf"(?:{alt})(?:省|市|自治区|壮族自治区|回族自治区|维吾尔自治区|地区|区域)?(?:{acts})"
        rf"|(?:{alt})[^。；;\n]{{0,12}}(?:{acts})"
        rf"|(?:不发|不售|不卖|不配送|停发|限售)[^。；;\n]{{0,8}}(?:{alt})"
        rf"|(?:{alt})(?:省|市)?以外(?:的)?(?:地区|区域)?(?:{acts})"
        rf"|不发(?:{alt})|不售(?:{alt})|不卖(?:{alt})|停发(?:{alt})"
        rf"|除(?:了)?(?:{alt})|(?:不含|排除|去掉|除去)(?:{alt})"
    )
    return re.compile(pattern)


def is_region_excluded(region: Any, province: Any = "", city: Any = "") -> bool:
    """True only when target province/city and an exclusion action share one clause.

    Splits on sentence/clause separators so "浙江可买，江苏除外" does NOT exclude 浙江.
    """
    text = str(region or "").strip()
    if not text:
        return False
    pattern = _region_exclusion_re(province, city)
    tokens = _region_tokens(province, city)
    if pattern is None or not tokens:
        return False
    clauses = [c.strip() for c in re.split(r"[，,；;。.\n|/]+", text) if c.strip()]
    for clause in clauses:
        if not any(token in clause for token in tokens):
            continue
        if pattern.search(clause):
            return True
    return False


def _is_generic_nationwide_only(text: str) -> bool:
    rest = str(text or "")
    for word in sorted(_REGION_GENERIC_NATIONWIDE, key=len, reverse=True):
        rest = rest.replace(word, "")
    rest = re.sub(r"[\s，,。.;；:：!！?？()（）\[\]【】\-_/|]+", "", rest)
    return rest == ""


def _get(obj: Any, key: str, default: Any = None) -> Any:
    if isinstance(obj, dict):
        return obj.get(key, default)
    return getattr(obj, key, default)


def is_broadcast_queue_item(item: Any) -> bool:
    """Identify independent group/channel broadcast rows sharing notify_queue."""
    if not isinstance(item, dict):
        return False
    if item.get("broadcast"):
        return True
    return str(item.get("kind") or "").strip().lower().startswith("broadcast:")


def is_wecom_queue_item(item: Any) -> bool:
    """Exact WeCom kind allowlist (unknown wecom:% subtypes are rejected)."""
    if not isinstance(item, dict):
        return False
    kind = str(item.get("kind") or "").strip().lower()
    return kind in WECOM_QUEUE_KINDS


def _is_wecom_channel_item(item: Any) -> bool:
    if not isinstance(item, dict):
        return False
    kind = str(item.get("kind") or "").strip().lower()
    return kind == "wecom" or kind.startswith("wecom:")


def _is_unknown_channel_item(item: Any) -> bool:
    kind = str((item or {}).get("kind") or "").strip().lower() if isinstance(item, dict) else ""
    if ":" not in kind:
        return False
    prefix = kind.split(":", 1)[0]
    return prefix not in {"broadcast", "wecom"}


def _safe_int(value: Any) -> int | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def classify_telegram_response(raw: Any) -> dict[str, Any]:
    """Shared Telegram send-result classifier for carded and card-less messages.

    Accepts SendResult objects, DeliveryResult objects/dicts, Telegram JSON dicts,
    legacy ``(ok, message_id)`` tuples and plain bools. Explicit statuses
    (ok/permanent/migrated/rate_limited/transient) keep priority; a bare
    ``{"status": "error"}`` / ``(False, id)`` / ``False`` remains transient.
    Structured HTTP/error codes classify 403 & 400 chat-not-found as permanent,
    400 migrate_to_chat_id as migrated, and 429 as rate_limited with retry_after.
    """
    out: dict[str, Any] = {
        "ok": False, "status": "transient", "status_code": 0, "error_code": None,
        "description": "", "retry_after": None, "migrate_to_chat_id": None,
        "message_id": None, "file_id": None,
    }
    if raw is None:
        return out
    explicit_status = ""
    if isinstance(raw, (tuple, list)):
        out["ok"] = bool(raw[0]) if raw else False
        if len(raw) > 1:
            out["message_id"] = _safe_int(raw[1])
        if len(raw) > 2 and isinstance(raw[2], dict):
            nested = raw[2]
            params = nested.get("parameters") if isinstance(nested.get("parameters"), dict) else {}
            out["status_code"] = _safe_int(nested.get("status_code")) or 0
            out["error_code"] = _safe_int(nested.get("error_code"))
            out["description"] = str(nested.get("description") or "")
            out["retry_after"] = _safe_int(nested.get("retry_after"))
            if out["retry_after"] is None:
                out["retry_after"] = _safe_int(params.get("retry_after"))
            out["migrate_to_chat_id"] = _safe_int(nested.get("migrate_to_chat_id"))
            if out["migrate_to_chat_id"] is None:
                out["migrate_to_chat_id"] = _safe_int(params.get("migrate_to_chat_id"))
            explicit_status = str(nested.get("status") or "").strip().lower()
    elif isinstance(raw, dict):
        explicit_status = str(raw.get("status") or "").strip().lower()
        ok_val = raw.get("ok")
        if ok_val is None and explicit_status == "ok":
            ok_val = True
        out["ok"] = bool(ok_val)
        out["message_id"] = _safe_int(raw.get("message_id"))
        if raw.get("file_id") is not None:
            out["file_id"] = str(raw.get("file_id"))
        out["status_code"] = _safe_int(raw.get("status_code")) or 0
        out["error_code"] = _safe_int(raw.get("error_code"))
        out["description"] = str(raw.get("description") or "")
        out["retry_after"] = _safe_int(raw.get("retry_after"))
        out["migrate_to_chat_id"] = _safe_int(raw.get("migrate_to_chat_id"))
        params = raw.get("parameters")
        if isinstance(params, dict):
            if out["retry_after"] is None:
                out["retry_after"] = _safe_int(params.get("retry_after"))
            if out["migrate_to_chat_id"] is None:
                out["migrate_to_chat_id"] = _safe_int(params.get("migrate_to_chat_id"))
    elif hasattr(raw, "ok"):
        out["ok"] = bool(getattr(raw, "ok", False))
        explicit_status = str(getattr(raw, "status", "") or "").strip().lower()
        out["message_id"] = _safe_int(getattr(raw, "message_id", None))
        file_id = getattr(raw, "file_id", None)
        if file_id is not None:
            out["file_id"] = str(file_id)
        out["status_code"] = _safe_int(getattr(raw, "status_code", None)) or 0
        out["error_code"] = _safe_int(getattr(raw, "error_code", None))
        out["description"] = str(getattr(raw, "description", "") or "")
        out["retry_after"] = _safe_int(getattr(raw, "retry_after", None))
        out["migrate_to_chat_id"] = _safe_int(getattr(raw, "migrate_to_chat_id", None))
    else:
        out["ok"] = bool(raw)

    if out["ok"]:
        out["status"] = "ok"
        return out

    explicit = {
        "permanent": "permanent", "failed_permanent": "permanent",
        "migrated": "migrated", "rate_limited": "rate_limited", "transient": "transient",
    }.get(explicit_status)
    status_code = int(out["status_code"] or 0)
    error_code = _safe_int(out.get("error_code")) or 0
    description = str(out.get("description") or "")
    low = description.lower()
    if out["retry_after"] is None:
        match = re.search(r"retry[_\s-]*after[:\s]+(\d+)", low)
        if match:
            out["retry_after"] = int(match.group(1))
    migrate_to = _safe_int(out.get("migrate_to_chat_id"))

    # Explicit statuses (e.g., DeliveryResult) keep priority over reclassification;
    # fill missing retry_after for explicit rate_limited from a retry-after description.
    if explicit in {"permanent", "migrated", "rate_limited", "transient"}:
        out["status"] = explicit
        return out

    if status_code == 429 or error_code == 429 or "too many requests" in low:
        out["status"] = "rate_limited"
        return out
    if migrate_to is not None or "upgraded to a supergroup" in low or "migrate_to_chat_id" in low:
        out["status"] = "migrated"
        return out
    permanent_markers = (
        "chat not found", "bot was kicked", "bot was blocked", "forbidden", "not enough rights",
        "chat_write_forbidden", "bot is not a member", "user is deactivated", "peer_id_invalid",
        "chat_id is empty", "group chat was deactivated", "bot can't initiate conversation",
        "not a member of the chat", "have no rights to send",
    )
    if (
        status_code in (401, 403)
        or error_code in (401, 403)
        or "forbidden" in low
        or any(marker in low for marker in permanent_markers)
        or status_code == 400
        or error_code == 400
    ):
        out["status"] = "permanent"
        return out
    out["status"] = "transient"
    return out


def _delivery_dict(raw: Any) -> dict[str, Any]:
    """Normalize a CardDeliveryService.DeliveryResult / sender result to a dict."""
    return classify_telegram_response(raw)


def esc(value: Any) -> str:
    return html.escape(str(value if value is not None else ""), quote=True)


def one_line(value: Any, limit: int = 100, *, strip_urls: bool = False) -> str:
    """Normalize and truncate a RAW field BEFORE html escaping."""
    text = str(value if value is not None else "")
    if strip_urls:
        text = _URL_RE.sub(" ", text)
    text = re.sub(r"\s+", " ", text).strip()
    if len(text) > limit:
        return text[:limit] + "…"
    return text


def extract_taokouling(*texts: Any) -> str:
    for text in texts:
        if not text:
            continue
        # Never extract a token from a traffic-diversion sentence/clause.
        safe_text = filter_traffic_text(str(text))
        if not safe_text:
            continue
        match = _TAOKOU_RE.search(safe_text)
        if match:
            token = match.group(0)
            return "￥" + token[1:-1] + "￥"
    return ""


def _deal_source_text(deal: Any) -> str:
    return "\n".join(
        str(getattr(deal, attr, "") or "")
        for attr in ("title", "summary", "content", "markdown")
        if str(getattr(deal, attr, "") or "").strip()
    )


def is_region_warning(
    region: Any,
    province: Any = "",
    city: Any = "",
    *,
    hard_filter: bool = False,
) -> bool:
    """Show the extracted region-restriction hint without hard-coded personal region.

    * No configured region: show the original extracted hint for any meaningful
      restriction/exclusion; pure nationwide/unlimited wording stays quiet.
    * Configured region: explicit exclusion of the user's province/city always
      wins over "全国"; local-only mentions including the user's region stay quiet.
    * hard_filter is only an advisory flag; actual push blocking is done by callers.
    """
    _ = hard_filter
    text = str(region or "").strip()
    if not text or text.lower() in {"null", "none", "n/a", "na", "无", "不限", "无限制"}:
        return False
    tokens = _region_tokens(province, city)
    if tokens:
        if is_region_excluded(text, province, city):
            return True
        if any(token in text for token in tokens):
            return False
        if any(k in text for k in _REGION_GENERIC_NATIONWIDE):
            return False
        return True
    if _is_generic_nationwide_only(text):
        return False
    return True


def reply_markup_for_url(url: str) -> dict[str, Any] | None:
    candidate = str(url or "").strip()
    if not candidate or not candidate.lower().startswith(("http://", "https://")):
        return None
    if any(ch.isspace() for ch in candidate) or len(candidate) > 1900:
        return None
    return {"inline_keyboard": [[{"text": "🔗 直达链接", "url": candidate}]]}


def _money(value: float) -> str:
    return f"{float(value):.2f}"


def _tier_title(tier: str) -> str:
    if tier == "hot":
        return "🔥 囤货刚需"
    if tier == "price_drop":
        return "🟢 降价提醒"
    return "🟢 日常好价"


def _product_display(analysis: Any, limit: int = 72) -> str:
    brand = one_line(_get(analysis, "brand", "") or "", 28)
    series = one_line(_get(analysis, "series_or_product", "") or "", 36)
    joined = " ".join(p for p in (brand, series) if p) or "好价商品"
    return one_line(joined, limit)


def _basis_parts(classification: Any) -> list[str]:
    parts: list[str] = []
    if classification is None:
        return parts
    pct = getattr(classification, "below_avg_pct", None)
    if pct is not None and float(pct) > 0.05:
        parts.append(f"低于近期均价 {float(pct):.1f}%")
    if bool(getattr(classification, "new_low", False)):
        # Claimed ONLY when strictly below the comparable historical minimum.
        parts.append("创近90天新低")
    reasons = list(getattr(classification, "reasons", []) or [])
    if "cold_history_low" in reasons:
        parts.append("原文自带低位标注")
    if "cold_xianbao_id_positive" in reasons:
        parts.append("文章精确判价偏低")
    if "cold_personal_purchase" in reasons:
        parts.append("个人实买参考")
    if "below_cohort_median_15" in reasons:
        parts.append("低于同类头部中位数 15%")
    if "cold_start_baseline" in reasons or "cold_start_baseline_missing_size" in reasons:
        parts.append("低于冷启动常识参考线")
    return parts


def build_deal_card(
    *,
    tier: str,
    calc: CalcResult,
    analysis: Any,
    benchmark: BenchmarkSnapshot,
    deal: Any,
    history_low: str = "",
    classification: Any = None,
    region_province: str = "",
    region_city: str = "",
    region_hard_filter: bool = False,
    memory_compare: dict[str, Any] | None = None,
) -> tuple[str, str | None]:
    """Build the Chinese HTML deal card and reply_markup JSON (or None)."""
    product_name = _product_display(analysis)
    suffix = one_line(calc.standard_unit_suffix or "", 12)
    tier_emoji, tier_label = _tier_title(tier).split(" ", 1)
    lines: list[str] = [f"{tier_emoji} <b>{esc(tier_label)}｜{esc(product_name)}</b>", ""]
    memory_line = str((memory_compare or {}).get("display_line") or "").strip()
    memory_only_price = bool(memory_compare) and (not calc.ok or not calc.order_total_known)

    if memory_only_price:
        cur_cents = int((memory_compare or {}).get("current_price_cents") or 0)
        lines.append(
            f"<b>本次 ¥{cur_cents / 100:.2f}</b>　规格/件数待确认（仅同款参考，未入严格单价账本）"
        )
        if memory_line:
            lines.append(esc(memory_line))
        lines.append("")
    else:
        lines.append(
            f"<b>¥{_money(calc.effective_unit_price)} / {esc(suffix)}</b>　"
            f"折合实付 ¥{_money(calc.effective_total)}（{esc(one_line(calc.spec_text, 60))}）"
        )
        if calc.rebate_value > 0:
            rebate_desc = one_line(_get(analysis, "rebate_desc", "") or "返利", 24)
            lines.append(
                f"<i>实付 ¥{_money(calc.cash_total)}，含返 ¥{_money(calc.rebate_value)} {esc(rebate_desc)}，"
                f"返后折合 ¥{_money(calc.effective_total)}</i>"
            )
        elif calc.points_text:
            lines.append(
                f"<i>实付 ¥{_money(calc.cash_total)}；另返 {esc(one_line(calc.points_text, 40))}（未折现，未计入单价）</i>"
            )
        if calc.price_already_after_rebate and calc.declared_rebate_cash > 0:
            lines.append("<i>原文标注报价已扣返利，未重复扣减</i>")
        if memory_line:
            lines.append(esc(memory_line))
        lines.append("")

    # ▸ 近期参考 / 同类参考 / 冷启动参考 (completed days only)
    reasons = list(getattr(classification, "reasons", []) or []) if classification is not None else []
    baseline_used = "cold_start_baseline" in reasons or "cold_start_baseline_missing_size" in reasons
    cold_baseline_unit = getattr(classification, "cold_baseline_unit", None) if classification is not None else None
    try:
        cohort_days = int(getattr(classification, "cohort_days", 0) or 0) if classification is not None else 0
    except (TypeError, ValueError):
        cohort_days = 0
    if not cohort_days:
        try:
            cohort_days = int(getattr(benchmark, "cohort_days", 0) or 0)
        except (TypeError, ValueError):
            cohort_days = 0
    cohort_median = getattr(classification, "cohort_median_unit", None) if classification is not None else None
    if cohort_median is None:
        cohort_median = getattr(benchmark, "cohort_median_unit", None)
    size_missing_warning = bool(
        classification is not None and getattr(classification, "size_missing_warning", False)
    )
    median = benchmark.median_unit
    if benchmark.local_days > 0 and median is not None and benchmark.local_min_unit is not None:
        ref = (
            f"近90天有 {benchmark.local_days} 天报价，"
            f"均价 ¥{_money(median)} / {esc(suffix)}｜"
            f"最低 ¥{_money(benchmark.local_min_unit)} / {esc(suffix)}"
        )
        if benchmark.savings_vs_avg > 0 and calc.order_total_known:
            ref += f"（少花 ¥{_money(benchmark.savings_vs_avg)}）"
    elif cohort_days >= 3 and cohort_median is not None and not baseline_used:
        ref = f"同类参考：同品类近90天有{cohort_days}天报价，中位数 ¥{_money(cohort_median)}"
    else:
        ref = "本地暂无历史报价"
    lines.append(f"▸ <b>近期参考</b>：{ref}")
    if cold_baseline_unit is not None:
        lines.append(
            esc(f"▸ 冷启动参考：低于品类常识好价线 ¥{float(cold_baseline_unit):.2f}/{suffix}（本地账本积累中）")
        )
    if size_missing_warning:
        lines.append("⚠️ 原文未标抽纸尺寸，请点开确认大小")
    risk_flags: list[str] = []
    for source_flags in (
        getattr(calc, "risk_flags", None),
        _get(analysis, "risk_flags", None),
    ):
        if isinstance(source_flags, str):
            source_flags = [source_flags]
        if isinstance(source_flags, (list, tuple)):
            for flag in source_flags:
                text = str(flag or "").strip()
                if text and text not in risk_flags:
                    risk_flags.append(text)
    if PROCESSED_MEAT_RISK_FLAG in risk_flags:
        lines.append("⚠️ <b>调理拼接肉提醒</b>：非原切肉，请核对配料表与烹饪说明")

    basis = _basis_parts(classification)
    if basis:
        lines.append(f"▸ <b>判价依据</b>：{esc('；'.join(basis))}")

    # ▸ 线报标注（冷启动参考线兜底时不重复展示原文新低标注/外部行情，避免宣称新低）
    note_parts: list[str] = []
    if not baseline_used and str(history_low or "").strip():
        note_parts.append(esc(one_line(history_low, 40)))
    if not baseline_used and benchmark.cold_start and benchmark.xianbao_label:
        label = one_line(benchmark.xianbao_label, 20)
        mode = benchmark.xianbao_mode or (benchmark.xianbao or {}).get("mode")
        suffix_note = "（组口径，仅供参考）" if mode == "title" and (benchmark.xianbao or {}).get("caliber") == "group" else ""
        note_parts.append(f"线报酷90天行情：{esc(label)}{suffix_note}")
    if note_parts:
        lines.append(f"▸ <b>线报标注</b>：{'｜'.join(note_parts)}")

    # ▸ 来源买法
    platform = one_line(_get(analysis, "platform", "") or "", 30)
    raw_how = str(_get(analysis, "how_to_buy", "") or "")
    source_for_how = _deal_source_text(deal)
    safe_how, _safe_steps, _how_rejected = sanitize_purchase_fields(
        model_how_to_buy=raw_how,
        source_texts=[source_for_how],
    )
    if _how_rejected:
        safe_how = ""
    elif not safe_how and "<" in raw_how:
        # Preserve legacy HTML-escaping tests for untrusted markup; still traffic-filtered.
        safe_how = filter_traffic_text(raw_how)
    how_to_buy = one_line(
        safe_how, 120, strip_urls=True
    )
    source_parts = [p for p in (platform, how_to_buy) if p]
    if source_parts:
        lines.append(f"▸ <b>来源买法</b>：{esc('｜'.join(source_parts))}")
    purchase_restrictions = source_purchase_restrictions(_deal_source_text(deal))
    if purchase_restrictions:
        lines.append(f"▸ <b>参与条件</b>：{esc(one_line('；'.join(purchase_restrictions), 60))}")

    # ▸ ⚠️ 限区提醒（未配置地区时仅展示提取到的限区原文提示）
    region = _get(analysis, "region_restriction", None)
    if is_region_warning(region, region_province, region_city, hard_filter=region_hard_filter):
        lines.append(f"▸ <b>⚠️ 限区提醒</b>：{esc(one_line(region, 60))}")

    token = extract_taokouling(_get(deal, "summary", ""), _get(deal, "title", ""), how_to_buy)
    if token:
        lines.extend(["", f"<code>{esc(token)}</code>"])

    markup = reply_markup_for_url(str(_get(deal, "url", "") or ""))
    return "\n".join(lines), (json.dumps(markup, ensure_ascii=False) if markup else None)


def build_spec_warning_card(
    *,
    analysis: Any,
    deal: Any,
    detail: str = "",
    region_province: str = "",
    region_city: str = "",
    region_hard_filter: bool = False,
) -> tuple[str, str | None]:
    """Low-noise '⚠️ 规格不全' hint: never claims a new low, never enters ledger."""
    product_name = _product_display(analysis, 64)
    lines = [
        f"⚠️ <b>规格不全｜{esc(product_name)}</b>",
        "",
        "本地未入账（规格/到手价证据不足），仅作线索提醒；不宣称新低，请点开链接核对规格与价格。",
    ]
    platform = one_line(_get(analysis, "platform", "") or "", 30)
    how_to_buy = one_line(
        filter_traffic_text(_get(analysis, "how_to_buy", "") or ""), 100, strip_urls=True
    )
    source_parts = [p for p in (platform, how_to_buy) if p]
    if source_parts:
        lines.extend(["", f"▸ <b>来源买法</b>：{esc('｜'.join(source_parts))}"])
    purchase_restrictions = source_purchase_restrictions(_deal_source_text(deal))
    if purchase_restrictions:
        lines.append(f"▸ <b>参与条件</b>：{esc(one_line('；'.join(purchase_restrictions), 60))}")
    region = _get(analysis, "region_restriction", None)
    if is_region_warning(region, region_province, region_city, hard_filter=region_hard_filter):
        lines.append(f"▸ <b>⚠️ 限区提醒</b>：{esc(one_line(region, 60))}")
    markup = reply_markup_for_url(str(_get(deal, "url", "") or ""))
    return "\n".join(lines), (json.dumps(markup, ensure_ascii=False) if markup else None)


def build_partial_price_card(
    *,
    calc: CalcResult,
    analysis: Any,
    deal: Any,
    region_province: str = "",
    region_city: str = "",
    region_hard_filter: bool = False,
) -> tuple[str, str | None]:
    """Display-only per-unit reference when order quantity is unknown.

    Shows only evidenced per-unit price; NEVER shows order total, savings (少花) or any
    one-tap purchase amount; never enters ledger.
    """
    product_name = _product_display(analysis)
    suffix = one_line(calc.partial_unit_suffix or calc.standard_unit_suffix or "", 12)
    price = calc.partial_unit_price if calc.partial_unit_price is not None else calc.effective_unit_price
    lines = [
        f"💡 <b>单价参考｜{esc(product_name)}</b>",
        "",
        f"<b>¥{_money(price)} / {esc(suffix)}</b>　单件折合（{esc(one_line(calc.partial_spec_text, 40))}）",
        "<i>购买件数未明确，仅展示单件折合单价；不计算整单总价与省钱额，不入账。</i>",
    ]
    if calc.partial_rebate_excluded:
        lines.append("<i>整单返利未计入（缺少整单件数）</i>")
    elif calc.points_text:
        lines.append(f"<i>另返 {esc(one_line(calc.points_text, 40))}（未折现）</i>")
    if PROCESSED_MEAT_RISK_FLAG in list(getattr(calc, "risk_flags", []) or []):
        lines.append("⚠️ <b>调理拼接肉提醒</b>：非原切肉，请核对配料表与烹饪说明")
    platform = one_line(_get(analysis, "platform", "") or "", 30)
    how_to_buy = one_line(
        filter_traffic_text(_get(analysis, "how_to_buy", "") or ""), 100, strip_urls=True
    )
    source_parts = [p for p in (platform, how_to_buy) if p]
    if source_parts:
        lines.extend(["", f"▸ <b>来源买法</b>：{esc('｜'.join(source_parts))}"])
    purchase_restrictions = source_purchase_restrictions(_deal_source_text(deal))
    if purchase_restrictions:
        lines.append(f"▸ <b>参与条件</b>：{esc(one_line('；'.join(purchase_restrictions), 60))}")
    region = _get(analysis, "region_restriction", None)
    if is_region_warning(region, region_province, region_city, hard_filter=region_hard_filter):
        lines.append(f"▸ <b>⚠️ 限区提醒</b>：{esc(one_line(region, 60))}")
    token = extract_taokouling(_get(deal, "summary", ""), _get(deal, "title", ""), how_to_buy)
    if token:
        lines.extend(["", f"<code>{esc(token)}</code>"])
    markup = reply_markup_for_url(str(_get(deal, "url", "") or ""))
    return "\n".join(lines), (json.dumps(markup, ensure_ascii=False) if markup else None)


class MessageSender(Protocol):
    async def send_message(self, text: str, **kwargs: Any) -> bool:  # pragma: no cover
        ...


class NotificationDispatcher:
    """Atomic-claim queue dispatcher with 1m -> 3m -> 5m retry and 2h expiry."""

    def __init__(
        self,
        db_path: str,
        sender: MessageSender | None = None,
        *,
        retry_delays: tuple[int, ...] = QUEUE_RETRY_DELAYS,
        poll_interval: float = 3.0,
        heartbeat: Any = None,
        claim_timeout_seconds: int = CLAIM_TIMEOUT_SECONDS,
        card_delivery: Any = None,
        xianbao_public: Any = None,
        broadcast_chat_ids: Any = None,
        owner_chat_id: int | None = None,
        max_broadcasts_per_tick: int = 5,
        watch_broadcast_enabled: bool = True,
        wecom_client: Any = None,
        wecom_settings: Any = None,
        wecom_config: Any = None,
        settings: Any = None,
        max_wecom_per_tick: int = 5,
        rules_getter: Any = None,
        pending_cover_bytes: Any = None,
        wecom_cover_cache: Any = None,
        cover_runtime: Any = None,
        cover_clock: Any = None,
        cover_wall_clock: Any = None,
    ) -> None:
        self.db_path = db_path
        self._rules_getter = rules_getter
        self._cover_runtime = (
            cover_runtime
            if cover_runtime is not None
            else WeComCoverRuntime(
                store=pending_cover_bytes,
                cache=wecom_cover_cache,
                clock=cover_clock or time.monotonic,
            )
        )
        self.pending_cover_bytes = self._cover_runtime.pending_store
        self.wecom_cover_cache = self._cover_runtime.cache
        self._cover_clock = cover_clock or getattr(
            self._cover_runtime, "clock", time.monotonic
        )
        self._cover_wall_clock = cover_wall_clock or time.time
        shared_inflight = getattr(self.wecom_cover_cache, "inflight", None)
        if not isinstance(shared_inflight, dict):
            shared_inflight = {}
            try:
                self.wecom_cover_cache.inflight = shared_inflight
            except Exception:
                pass
        self._cover_inflight: dict[str, tuple[Any, Any]] = shared_inflight
        self._cover_round_budget_seconds = 2.0
        self._cover_item_budget_seconds = 1.0
        self._steal_liveness_cache: dict[str, tuple[int, str]] = {}
        self.sender = sender
        self.retry_delays = tuple(int(d) for d in retry_delays) or QUEUE_RETRY_DELAYS
        self.poll_interval = float(poll_interval)
        self.heartbeat = heartbeat
        self.claim_timeout_seconds = int(claim_timeout_seconds)
        self.card_delivery = card_delivery
        self.xianbao_public = xianbao_public
        # None = legacy/unrestricted (unit tests); explicit iterable (including empty)
        # enforces the currently configured broadcast target whitelist.
        self.broadcast_chat_ids = (
            None if broadcast_chat_ids is None
            else tuple(int(x) for x in broadcast_chat_ids)
        )
        # Default True keeps direct low-level calls/tests compatible; main.py injects
        # Settings.watch_broadcast_enabled so production defaults to private-only.
        self.watch_broadcast_enabled = bool(watch_broadcast_enabled)
        self.owner_chat_id = int(owner_chat_id) if owner_chat_id is not None else None
        self.max_broadcasts_per_tick = max(1, int(max_broadcasts_per_tick))
        config = wecom_settings if wecom_settings is not None else (
            settings if settings is not None else wecom_config
        )
        self.wecom_client = wecom_client
        self.wecom_settings = config
        self.max_wecom_per_tick = max(1, int(max_wecom_per_tick))
        if config is not None:
            register_wecom_secret(getattr(config, "wecom_secret", ""))
        self._wake_event = asyncio.Event()
        self._wecom_wake_event = asyncio.Event()
        self._sqlite_stats = _sqlite_stats_template()
        self._sqlite_stats_lock = threading.Lock()
        self._sqlite_io_lock = threading.Lock()
        self._lock_warn_last: dict[str, float] = {}
        self._pending_confirmations: dict[tuple[str, int], dict[str, Any]] = {}
        self._pending_confirm_tasks: dict[tuple[str, int], asyncio.Task[Any]] = {}
        self._deferred_claims: dict[tuple[str, int], dict[str, Any]] = {}
        self._deferred_claim_tasks: dict[tuple[str, int], asyncio.Task[Any]] = {}
        self._pending_outcome_writes: dict[tuple[str, int], dict[str, Any]] = {}
        self._pending_outcome_tasks: dict[tuple[str, int], asyncio.Task[Any]] = {}
        self._unconfirmed_ids: set[int] = set()
        self._wall_override: ContextVar[Any] = ContextVar(
            f"dm_wall_{id(self)}", default=None
        )
        self._closing = False

    def wake(self) -> None:
        self._wake_event.set()
        self._wecom_wake_event.set()

    def _delay_for(self, retry_count: int) -> int:
        idx = max(0, min(retry_count - 1, len(self.retry_delays) - 1))
        return self.retry_delays[idx]

    def _wecom_delay_for(self, retry_count: int) -> int:
        idx = max(0, min(retry_count - 1, len(WECOM_RETRY_DELAYS) - 1))
        return int(WECOM_RETRY_DELAYS[idx])

    def _wecom_watch_enabled(self) -> bool:
        cfg = self.wecom_settings
        if cfg is not None and hasattr(cfg, "watch_broadcast_enabled"):
            return bool(self.watch_broadcast_enabled and getattr(cfg, "watch_broadcast_enabled"))
        return bool(self.watch_broadcast_enabled)

    def _latest_rules(self) -> Any:
        getter = self._rules_getter
        if getter is None:
            return None
        try:
            return getter() if callable(getter) else getter
        except Exception:
            logger.debug("读取最新规则失败（发送前复核跳过本次规则检查）", exc_info=True)
            return None

    @staticmethod
    def _unwrap_rules(rules: Any) -> Any:
        if rules is None:
            return None
        if hasattr(rules, "global_product_exclusions"):
            return rules
        inner = getattr(rules, "rules", None)
        return inner if inner is not None else rules

    @staticmethod
    def _parse_watch_meta(raw: Any) -> dict[str, Any] | None:
        if isinstance(raw, dict):
            return raw
        if not isinstance(raw, str) or not raw.strip():
            return None
        try:
            parsed = json.loads(raw)
        except (TypeError, ValueError):
            return None
        if isinstance(parsed, dict) and any(
            k in parsed for k in ("title", "summary", "content", "original_title")
        ):
            return parsed
        return None

    def _event_identity_texts_sync(
        self, event_id: Any, timeout: float = 5.0
    ) -> tuple[str, str, str] | None:
        eid = _safe_int(event_id)
        if not eid:
            return None
        with closing(connect(self.db_path, timeout=float(timeout))) as conn:
            row = conn.execute(
                "SELECT raw_title, raw_payload FROM event_log WHERE id = ?",
                (int(eid),),
            ).fetchone()
        if row is None:
            return None
        title = str(row["raw_title"] or "").strip()
        summary = ""
        content = ""
        raw_payload = str(row["raw_payload"] or "").strip()
        if raw_payload:
            try:
                from app.adapters.xianbao import parse_xianbao_payload
                from app.payload_parse import parse_webhook_payload

                payload = parse_webhook_payload(raw_payload, None)
                deal = parse_xianbao_payload(payload, raw_text=raw_payload)
                if deal.title:
                    title = title or str(deal.title)
                summary = str(deal.summary or "")
                content = str(deal.content or deal.markdown or "")
            except Exception:
                try:
                    parsed = json.loads(raw_payload)
                except (TypeError, ValueError):
                    parsed = None
                if isinstance(parsed, dict):
                    title = title or str(parsed.get("title") or "")
                    summary = str(parsed.get("summary") or "")
                    content = str(parsed.get("content") or parsed.get("markdown") or "")
        if not (title or summary or content):
            return None
        return title, summary, content

    def _snapshot_identity_texts_sync(
        self, card_id: Any, event_id: Any, timeout: float = 5.0
    ) -> tuple[str, str, str] | None:
        with closing(connect(self.db_path, timeout=float(timeout))) as conn:
            row = None
            if card_id:
                row = conn.execute(
                    "SELECT product_name, brand, series_or_product FROM card_snapshots "
                    "WHERE card_id = ? ORDER BY rowid DESC LIMIT 1",
                    (str(card_id),),
                ).fetchone()
            if row is None and event_id:
                row = conn.execute(
                    "SELECT product_name, brand, series_or_product FROM card_snapshots "
                    "WHERE event_id = ? ORDER BY rowid DESC LIMIT 1",
                    (int(event_id),),
                ).fetchone()
        if row is None:
            return None
        title = str(row["product_name"] or "").strip()
        summary = " ".join(
            p for p in (str(row["brand"] or "").strip(), str(row["series_or_product"] or "").strip()) if p
        )
        if not (title or summary):
            return None
        return title, summary, ""

    @staticmethod
    def _steal_identity_texts(meta: dict[str, Any]) -> tuple[str, str, str] | None:
        original_title = str(meta.get("original_title") or "").strip()
        detail_title = str(meta.get("detail_title") or "").strip()
        current_title = str(meta.get("title") or "").strip()
        title = original_title or current_title or detail_title
        details: list[str] = []
        for value in (
            meta.get("original_snippet"),
            meta.get("detail_snippet"),
            meta.get("snippet"),
        ):
            text = str(value or "").strip()
            if text and text not in details:
                details.append(text)
        if detail_title and detail_title != title:
            details.append(detail_title)
        content = str(meta.get("detail_snippet") or meta.get("snippet") or "").strip()
        if not (title or details or content):
            return None
        return title, "\n".join(details), content

    def _global_identity_texts_sync(
        self,
        item: dict[str, Any],
        timeout: float = 5.0,
    ) -> tuple[str, str, str] | None:
        kind = str(item.get("kind") or "").strip().lower()
        if self._steal_kind(item):
            meta = self._parse_steal_meta(item)
            return self._steal_identity_texts(meta) if meta is not None else None
        if kind in {"watch_alert", "broadcast:watch_alert", WECOM_WATCH_KIND}:
            meta = self._parse_watch_meta(item.get("source"))
            if meta is None:
                parent_id = _safe_int(item.get("parent_queue_id"))
                if parent_id:
                    with closing(connect(self.db_path, timeout=float(timeout))) as conn:
                        prow = conn.execute(
                            "SELECT source FROM notify_queue WHERE id = ?",
                            (int(parent_id),),
                        ).fetchone()
                    if prow is not None:
                        meta = self._parse_watch_meta(prow["source"])
            if meta is not None:
                title = str(meta.get("title") or meta.get("original_title") or "").strip()
                summary = str(meta.get("summary") or "").strip()
                content = str(meta.get("content") or meta.get("desc") or "").strip()
                if title or summary or content:
                    return title, summary, content
            if _safe_int(item.get("event_id")):
                return self._event_identity_texts_sync(item.get("event_id"), timeout=timeout)
            return None
        event_id = _safe_int(item.get("event_id"))
        if event_id:
            texts = self._event_identity_texts_sync(event_id, timeout=timeout)
            if texts is not None:
                return texts
        card_id = item.get("card_id")
        if card_id or event_id:
            return self._snapshot_identity_texts_sync(card_id, event_id, timeout=timeout)
        return None

    def _queue_global_invalid_sync(
        self,
        item: dict[str, Any],
        rules: Any,
        timeout: float = 5.0,
    ) -> str | None:
        """Pre-send exclusions, including legacy rows created before v1.1.25."""
        kind = str(item.get("kind") or "").strip().lower()
        if kind in {"spec_warning", "broadcast:spec_warning", "wecom:spec_warning"}:
            # BLB uses the same kind. Check the persisted card before cancelling.
            if not self._is_blb_card_id(item.get("card_id"), timeout=timeout):
                return "wecom_spec_warning_disabled" if kind.startswith("wecom:") else "spec_warning_disabled"
        rules_obj = self._unwrap_rules(rules)
        if rules_obj is None:
            return None
        if kind and any(
            marker in kind
            for marker in ("monthly", "heartbeat", "report", "admin", "ops", "maintenance")
        ):
            return None
        is_product_kind = (
            self._steal_kind(item)
            or kind in {"watch_alert", "broadcast:watch_alert", WECOM_WATCH_KIND}
            or kind in {
                "hot", "normal", "price_drop", "spec_warning",
                "below_lower_bound", "price_reference", "drop", "steal",
            }
            or kind.startswith(("broadcast:hot", "broadcast:normal", "broadcast:price_drop",
                                "broadcast:spec_warning", "broadcast:below_lower_bound"))
            or kind in WECOM_PRODUCT_QUEUE_KINDS
        )
        if not is_product_kind and not kind:
            is_product_kind = bool(_safe_int(item.get("event_id")))
        if not is_product_kind:
            return None
        texts = self._global_identity_texts_sync(item, timeout=timeout)
        if texts is None:
            return None
        title, summary, content = texts
        if global_product_exclusion_reason(
            title=title, summary=summary, content=content, rules=rules_obj
        ):
            return GLOBAL_EXCLUDED_REASON
        return None

    @staticmethod
    def _steal_kind(item: Any) -> str:
        kind = str((item or {}).get("kind") or "").strip().lower() if isinstance(item, dict) else ""
        return kind if kind in {"steal_alert", "broadcast:steal_alert", WECOM_STEAL_KIND} else ""

    @staticmethod
    def _parse_steal_meta(item: dict[str, Any]) -> dict[str, Any] | None:
        raw = item.get("source")
        if isinstance(raw, dict):
            return raw
        if not isinstance(raw, str) or not raw.strip():
            return None
        try:
            parsed = json.loads(raw)
        except (TypeError, ValueError):
            return None
        return parsed if isinstance(parsed, dict) else None

    def _dynamic_block_hit(self, text: str) -> str:
        hay = str(text or "").casefold()
        if not hay.strip():
            return ""
        try:
            with closing(connect(self.db_path)) as conn:
                rows = conn.execute(
                    "SELECT keyword FROM dynamic_blocklist ORDER BY created_at ASC, keyword ASC"
                ).fetchall()
        except Exception:
            return ""
        for row in rows:
            kw = str(row["keyword"] or "").strip()
            if kw and kw.casefold() in hay:
                return kw
        return ""

    def _steal_sync_invalid(self, item: dict[str, Any], rules: Any, current: int) -> str | None:
        kind = self._steal_kind(item)
        if not kind:
            return None
        if rules is not None:
            radar = getattr(rules, "steal_radar", None)
            radar = radar if isinstance(radar, dict) else {}
            if not bool(radar.get("enabled", False)):
                return "steal_radar_disabled"
            if kind == "broadcast:steal_alert" and not bool(radar.get("broadcast_tg", False)):
                return "steal_broadcast_disabled"
            if kind == WECOM_STEAL_KIND and not bool(radar.get("broadcast_wecom", False)):
                return "steal_broadcast_disabled"
        # Target checks: owner change (private) / configured broadcast targets.
        chat_id = _safe_int(item.get("chat_id"))
        if kind == "steal_alert" and self.owner_chat_id is not None:
            try:
                if chat_id is None or int(chat_id) != int(self.owner_chat_id):
                    return "steal_target_changed"
            except (TypeError, ValueError):
                return "steal_target_changed"
        if kind == "broadcast:steal_alert" and self.broadcast_chat_ids is not None:
            try:
                allowed_targets = {int(x) for x in self.broadcast_chat_ids}
            except (TypeError, ValueError):
                allowed_targets = set()
            if chat_id is None or int(chat_id) not in allowed_targets:
                return "broadcast_target_removed"
        meta = self._parse_steal_meta(item)
        if meta is None:
            return "steal_invalid_payload"
        try:
            expires_at = int(item.get("expires_at") or 0)
            created_at = int(item.get("created_at") or 0)
        except (TypeError, ValueError):
            expires_at = 0
            created_at = 0
        if created_at > 0 and expires_at > created_at + 7200:
            return "steal_expired"
        deadline = meta.get("deadline")
        try:
            if deadline is not None:
                deadline_i = int(deadline)
                if deadline_i > 0:
                    expires_at = min(expires_at, deadline_i) if expires_at > 0 else deadline_i
        except (TypeError, ValueError):
            pass
        if expires_at > 0 and int(current) >= expires_at:
            return "steal_expired"
        # Source/buy URL safety + metadata structure recheck (reject unsafe/private/redirect).
        try:
            from app.media_fetcher import validate_buy_url
            from app.wecom import validate_wecom_url
            from app.steal_radar import trusted_source_url

            src_meta = trusted_source_url(meta.get("url"))
            if src_meta is None:
                return "steal_invalid_payload"
            buy_url = meta.get("buy_url")
            if buy_url:
                clean_buy = validate_wecom_url(str(buy_url))
                if not clean_buy or not validate_buy_url(clean_buy):
                    return "steal_invalid_payload"
                if any(
                    key in str(buy_url).lower()
                    for key in ("redirect", "redirect_uri", "url=", "target=", "goto=", "token=", "secret=", "password=")
                ):
                    return "steal_invalid_payload"
            if kind != WECOM_STEAL_KIND:
                raw_markup = item.get("reply_markup_json")
                markup = None
                if isinstance(raw_markup, str) and raw_markup:
                    try:
                        markup = json.loads(raw_markup)
                    except (TypeError, ValueError):
                        markup = None
                elif isinstance(raw_markup, dict):
                    markup = raw_markup
                if not isinstance(markup, dict):
                    return "steal_invalid_payload"
                rows = markup.get("inline_keyboard")
                if not isinstance(rows, list) or len(rows) != 1 or not isinstance(rows[0], list):
                    return "steal_invalid_payload"
                buttons = rows[0]
                if not (1 <= len(buttons) <= 2):
                    return "steal_invalid_payload"
                for btn in buttons:
                    if not isinstance(btn, dict):
                        return "steal_invalid_payload"
                    if "callback_data" in btn or "switch_inline_query" in btn or "login_url" in btn:
                        return "steal_invalid_payload"
                    if not isinstance(btn.get("text"), str) or not btn.get("text", "").strip():
                        return "steal_invalid_payload"
                    b_url = validate_wecom_url(btn.get("url"))
                    if not b_url:
                        return "steal_invalid_payload"
        except Exception:
            return "steal_invalid_payload"
        check_text = str(meta.get("check_text") or "")
        if not check_text:
            check_text = f"{meta.get('title') or ''}\n{meta.get('snippet') or ''}"
        if rules is not None:
            radar = getattr(rules, "steal_radar", None)
            if isinstance(radar, dict):
                low = check_text.casefold()
                for kw in radar.get("exclude_keywords") or []:
                    text = str(kw or "").strip()
                    if text and text.casefold() in low:
                        return "steal_excluded_keyword"
        if self._dynamic_block_hit(check_text):
            return "steal_dynamic_block"
        if rules is not None:
            identity_texts = self._steal_identity_texts(meta)
            if identity_texts is not None:
                g_title, g_summary, g_content = identity_texts
                if global_product_exclusion_reason(
                    title=g_title, summary=g_summary, content=g_content,
                    rules=self._unwrap_rules(rules),
                ):
                    return GLOBAL_EXCLUDED_REASON
        return None

    async def _steal_liveness_state(
        self, item: dict[str, Any], current: int, *, force_refresh: bool = True
    ) -> str:
        meta = self._parse_steal_meta(item)
        if not isinstance(meta, dict):
            return "tech_error"
        article_id = str(meta.get("article_id") or "").strip()
        if not article_id:
            # Trusted non-xianbao source: freshness/TTL enforced by queue expiry.
            return "alive"
        if not article_id.isascii() or not article_id.isdigit():
            return "tech_error"
        cached = self._steal_liveness_cache.get(article_id)
        if cached is not None:
            ts, cached_state = cached
            if int(ts) <= int(current) and int(current) - int(ts) <= 15:
                return cached_state
        client = self.xianbao_public
        if client is None:
            return "tech_error"
        state = "tech_error"
        try:
            classified_fn = getattr(client, "status_summary_classified", None)
            if callable(classified_fn):
                try:
                    res = await classified_fn(
                        [article_id], background=False, force_refresh=force_refresh
                    )
                except TypeError:
                    res = await classified_fn([article_id])
                entry = (res or {}).get(article_id) if isinstance(res, dict) else None
                state = str((entry or {}).get("state") or "tech_error")
            else:
                fn = getattr(client, "status_summary", None)
                if not callable(fn):
                    return "tech_error"
                try:
                    res = await fn(
                        [article_id], background=False, force_refresh=force_refresh
                    )
                except TypeError:
                    res = await fn([article_id], background=False)
                summary = (res or {}).get(article_id) if isinstance(res, dict) else None
                state = self._classify_liveness_summary(article_id, summary)
        except asyncio.CancelledError:
            raise
        except Exception:
            state = "tech_error"
        if state not in {"dead", "alive", "no_votes_fresh", "tech_error"}:
            state = "tech_error"
        # Also verify article detail body/404 when the client supports it: a live
        # consensus summary must never override an explicit 已黄/结束 body or 404.
        if state != "dead":
            fetch_article = getattr(client, "fetch_article", None)
            if callable(fetch_article):
                try:
                    try:
                        detail = await fetch_article(article_id, background=False)
                    except TypeError:
                        detail = await fetch_article(article_id)
                    if detail is None:
                        state = "tech_error"
                    elif isinstance(detail, dict):
                        from app.steal_radar import text_indicates_dead

                        body = " ".join(
                            str(detail.get(k) or "")
                            for k in ("title", "published_text", "summary", "content")
                        )
                        if text_indicates_dead(body):
                            state = "dead"
                    else:
                        state = "tech_error"
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    exc_kind = str(getattr(exc, "kind", "") or "")
                    status_code = getattr(exc, "status", None)
                    if exc_kind == "not_found" or status_code == 404:
                        state = "dead"
                    else:
                        state = "tech_error"
        self._steal_liveness_cache[article_id] = (int(current), state)
        if len(self._steal_liveness_cache) > 256:
            oldest = min(self._steal_liveness_cache, key=lambda k: self._steal_liveness_cache[k][0])
            self._steal_liveness_cache.pop(oldest, None)
        return state

    @staticmethod
    def _classify_liveness_summary(article_id: str, summary: Any) -> str:
        if not isinstance(summary, dict):
            return "tech_error"
        try:
            total = int(summary.get("total") or 0)
            raw_total = int(summary.get("raw_total", total) or 0)
            result = int(summary.get("result") or 0)
            burst = int(summary.get("burst") or 0)
            dead = int(summary.get("dead") or 0)
            alive = int(summary.get("alive") or 0)
        except (TypeError, ValueError):
            return "tech_error"
        if (
            is_invalid_consensus(summary)
            or (total > 0 and result in (2, 3) and burst != 1)
            or (dead >= 2 and dead > alive)
        ):
            return "dead"
        if result == 1:
            return "alive"
        if (total == 0 and raw_total == 0) or result == 0:
            return "no_votes_fresh"
        return "tech_error"

    def _cleanup_rule_based_tasks(self, current: int, *, timeout: float = 5.0) -> int:
        rules = self._latest_rules()
        if rules is None:
            return 0
        cancelled = 0
        try:
            radar = getattr(rules, "steal_radar", None)
            radar = radar if isinstance(radar, dict) else {}
            if not bool(radar.get("enabled", False)):
                cancelled += cancel_steal_tasks(
                    self.db_path, reason="steal_radar_disabled", channel="all", timeout=timeout
                )
            else:
                if not bool(radar.get("broadcast_tg", False)):
                    cancelled += cancel_steal_tasks(
                        self.db_path, reason="steal_broadcast_disabled", channel="broadcast",
                        timeout=timeout,
                    )
                if not bool(radar.get("broadcast_wecom", False)):
                    cancelled += cancel_steal_tasks(
                        self.db_path, reason="steal_broadcast_disabled", channel="wecom",
                        timeout=timeout,
                    )
            if not bool(getattr(rules, "below_lower_bound_broadcast", False)):
                cancelled += cancel_below_lower_bound_public_tasks(
                    self.db_path, reason="below_lower_bound_public_disabled", timeout=timeout
                )
        except Exception as exc:
            if is_sqlite_lock_error(exc):
                raise
            logger.debug("按最新规则清理雷达/异常卡公开任务失败", exc_info=True)
        return cancelled

    async def cleanup_rule_based_tasks_async(self, current: int) -> int:
        try:
            result = await self._sqlite_retry(
                "rule_cleanup",
                self._cleanup_rule_based_tasks,
                int(current),
                timeout=_SQLITE_SHORT_TIMEOUT,
                budget=_SQLITE_MAINTENANCE_BUDGET,
            )
            return int(result or 0)
        except SQLiteLockDeferred:
            return 0
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.debug("按最新规则清理雷达/异常卡公开任务失败", exc_info=True)
            return 0

    def _queue_xianbao_article_id(self, item: dict[str, Any]) -> str | None:
        """Trusted xianbao site article ID only: stored field, snapshot, or xianbao links."""
        stored = str(item.get("source_article_id") or "").strip()
        if stored.isdigit():
            return stored
        card_id = item.get("card_id")
        if card_id:
            try:
                snapshot = get_card_snapshot(self.db_path, str(card_id))
            except Exception:
                snapshot = None
            if snapshot:
                found = article_id_from_record(snapshot)
                if found:
                    return found
        html_text = str(item.get("html_text") or "")
        for match in _XB_LINK_RE.finditer(html_text):
            found = extract_xianbao_article_id(match.group(0))
            if found:
                return found
        # Legacy rows may only carry the original button URL inside reply_markup_json.
        raw_markup = item.get("reply_markup_json")
        if raw_markup:
            try:
                parsed_markup = json.loads(raw_markup) if isinstance(raw_markup, str) else raw_markup
            except (TypeError, ValueError):
                parsed_markup = None
            stack = [parsed_markup]
            while stack:
                node = stack.pop()
                if isinstance(node, dict):
                    stack.extend(node.values())
                elif isinstance(node, (list, tuple)):
                    stack.extend(node)
                elif isinstance(node, str) and node.startswith(("http://", "https://")):
                    found = extract_xianbao_article_id(node)
                    if found:
                        return found
        return None

    async def _consensus_invalid(self, item: dict[str, Any]) -> bool:
        """True only when xianbao community consensus explicitly says invalid/sold-out."""
        if self.xianbao_public is None:
            return False
        article_id = self._queue_xianbao_article_id(item)
        if not article_id:
            return False
        try:
            invalid_fn = getattr(self.xianbao_public, "invalid_ids", None)
            if callable(invalid_fn):
                try:
                    invalid = await invalid_fn([article_id], background=True)
                except TypeError:
                    invalid = await invalid_fn([article_id])
                return article_id in {str(x) for x in (invalid or set())}
            summary_fn = getattr(self.xianbao_public, "status_summary", None)
            if callable(summary_fn):
                try:
                    summaries = await summary_fn([article_id], background=True)
                except TypeError:
                    summaries = await summary_fn([article_id])
                return is_invalid_consensus((summaries or {}).get(article_id))
        except asyncio.CancelledError:
            raise
        except Exception:
            return False
        return False

    async def _abandon_if_delayed_invalid(self, item: dict[str, Any], current: int) -> bool:
        """Delayed >15min notification whose xianbao article has expired/sold-out consensus."""
        try:
            created_at = int(item.get("created_at") or 0)
        except (TypeError, ValueError):
            return False
        if created_at <= 0 or current - created_at <= DELAYED_CONSENSUS_THRESHOLD_SECONDS:
            return False
        return await self._consensus_invalid(item)

    def _watch_queue_invalid(self, item: dict[str, Any]) -> str | None:
        """Before sending a watch row, re-check watch exists/ready/version/current max price."""
        kind = str(item.get("kind") or "").strip().lower()
        if kind not in {"watch_alert", "broadcast:watch_alert", WECOM_WATCH_KIND}:
            return None
        watch_id = _safe_int(item.get("watch_id"))
        if not watch_id:
            return "watch_unlinked"
        with closing(connect(self.db_path)) as conn:
            row = conn.execute(
                "SELECT id, max_price_cents, version, baseline_status FROM custom_watches WHERE id = ?",
                (int(watch_id),),
            ).fetchone()
        if row is None:
            return "watch_removed"
        if str(row["baseline_status"] or "ready") != "ready":
            return "baseline_pending"
        queued_version = _safe_int(item.get("watch_version"))
        if queued_version is not None and queued_version != int(row["version"] or 1):
            return "watch_changed"
        max_cents = _safe_int(row["max_price_cents"])
        if max_cents is not None and max_cents > 0:
            price = item.get("unit_price")
            if price is None:
                return "price_unknown"
            try:
                price_cents = int(round(float(price) * 100))
            except (TypeError, ValueError):
                return "price_unknown"
            if price_cents > max_cents:
                return "over_max_price"
        return None

    async def _notify_owner_migration(self, item: dict[str, Any], delivery: dict[str, Any]) -> None:
        owner = self.owner_chat_id
        if owner is None:
            raw_owner = getattr(self.sender, "_allowed_chat_id", None)
            owner = _safe_int(raw_owner)
        if owner is None:
            return
        old_chat = item.get("chat_id")
        new_chat = delivery.get("migrate_to_chat_id")
        text = (
            "⚠️ <b>群广播目标已升级/迁移</b>\n"
            f"旧群 chat_id：<code>{esc(old_chat)}</code>\n"
        )
        if new_chat is not None:
            text += f"新群 chat_id：<code>{esc(new_chat)}</code>\n"
        text += (
            "已停止向旧群发送，不会自动转发。\n"
            "请本人确认新群号后手动更新 .env 的 TG_BROADCAST_CHAT_IDS，并重新创建 deal-monitor。"
        )
        try:
            await self.sender.send_message(text, chat_id=int(owner))
        except Exception:
            logger.debug("群迁移私聊提示发送失败（已忽略）", exc_info=True)

    def cleanup_wecom_pending(
        self, now: int | None = None, *, timeout: float = 5.0
    ) -> int:
        """Cancel pending/sending WeCom rows when disabled, dry-run or target removed."""
        _ = now
        cfg = self.wecom_settings
        with closing(connect(self.db_path, timeout=timeout)) as conn:
            rows = conn.execute(
                """
                SELECT id, status, kind, reply_markup_json, card_id
                FROM notify_queue
                WHERE kind LIKE 'wecom:%' AND status IN ('pending', 'sending')
                """
            ).fetchall()
        if not rows:
            return 0
        disabled_reason: str | None = None
        if cfg is None:
            disabled_reason = "wecom_disabled"
        elif bool(getattr(cfg, "dry_run", True)):
            disabled_reason = "wecom_dry_run"
        elif not bool(getattr(cfg, "wecom_configured", False)):
            disabled_reason = "wecom_disabled"
        current_binding = ""
        current_users: tuple[str, ...] = ()
        current_parties: tuple[str, ...] = ()
        if cfg is not None and bool(getattr(cfg, "wecom_configured", False)):
            current_binding = wecom_binding_fingerprint(
                getattr(cfg, "wecom_corp_id", ""), getattr(cfg, "wecom_agent_id", None)
            )
            current_users = tuple(getattr(cfg, "wecom_to_users", ()) or ())
            current_parties = tuple(getattr(cfg, "wecom_to_parties", ()) or ())
        rules = self._latest_rules()
        radar = getattr(rules, "steal_radar", None) if rules is not None else None
        radar = radar if isinstance(radar, dict) else None
        cancelled = 0
        for row in rows:
            rid = int(row["id"])
            kind = str(row["kind"] or "").strip().lower()
            reason: str | None = None
            if disabled_reason:
                reason = disabled_reason
            elif not is_wecom_queue_item({"kind": kind}):
                reason = "wecom_unknown_kind"
            elif kind == WECOM_WATCH_KIND and not self._wecom_watch_enabled():
                reason = "watch_broadcast_disabled"
            elif kind == WECOM_STEAL_KIND and radar is not None and (
                not bool(radar.get("enabled", False))
                or not bool(radar.get("broadcast_wecom", False))
            ):
                reason = (
                    "steal_radar_disabled"
                    if not bool(radar.get("enabled", False))
                    else "steal_broadcast_disabled"
                )
            elif (
                kind == "wecom:spec_warning"
                and rules is not None
                and not bool(getattr(rules, "below_lower_bound_broadcast", False))
                and self._is_blb_card_id(row["card_id"])
            ):
                reason = "below_lower_bound_public_disabled"
            else:
                meta = parse_wecom_queue_meta(row["reply_markup_json"])
                if meta is None:
                    reason = "wecom_invalid_payload"
                elif str(meta.get("binding") or "") != current_binding:
                    reason = "wecom_binding_changed"
                elif not intersect_recipients(
                    meta.get("to_users"), current_users
                ) and not intersect_parties(meta.get("to_parties"), current_parties):
                    reason = "wecom_recipients_removed"
            if reason and cancel_wecom_notification(
                self.db_path, rid, reason=reason, timeout=timeout
            ):
                cancelled += 1
        return cancelled

    async def cleanup_wecom_pending_async(self, now: int | None = None) -> int:
        try:
            result = await self._sqlite_retry(
                "wecom_cleanup",
                self.cleanup_wecom_pending,
                now,
                timeout=_SQLITE_SHORT_TIMEOUT,
                budget=_SQLITE_MAINTENANCE_BUDGET,
            )
            return int(result or 0)
        except SQLiteLockDeferred:
            return 0
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.debug("清理企业微信旧任务失败", exc_info=True)
            return 0

    def _tg_row_state_reason_sync(
        self,
        item_id: int,
        expected_version: int,
        expected_claimed_at: int,
        current: int,
        timeout: float = 5.0,
    ) -> str | None:
        with closing(connect(self.db_path, timeout=timeout)) as conn:
            row = conn.execute(
                "SELECT status, COALESCE(version, 1) AS version, claimed_at, expires_at "
                "FROM notify_queue WHERE id = ?",
                (int(item_id),),
            ).fetchone()
        if row is None:
            return "tg_state_changed"
        if (
            str(row["status"] or "") != "sending"
            or int(row["version"] or 1) != int(expected_version)
            or int(row["claimed_at"] or 0) != int(expected_claimed_at)
        ):
            return "tg_state_changed"
        if int(row["expires_at"] or 0) <= int(current):
            return "tg_expired"
        return None

    def _wecom_row_state_reason(
        self,
        item_id: int,
        expected_version: int,
        expected_claimed_at: int,
        current: int,
        timeout: float = 5.0,
    ) -> str | None:
        with closing(connect(self.db_path, timeout=timeout)) as conn:
            row = conn.execute(
                "SELECT status, version, claimed_at, expires_at FROM notify_queue WHERE id = ?",
                (int(item_id),),
            ).fetchone()
        if row is None:
            return "wecom_state_changed"
        if str(row["status"] or "") != "sending":
            return "wecom_state_changed"
        if int(row["version"] or 1) != int(expected_version):
            return "wecom_state_changed"
        if int(row["claimed_at"] or 0) != int(expected_claimed_at):
            return "wecom_state_changed"
        if int(row["expires_at"] or 0) <= int(current):
            return "wecom_expired"
        return None

    def _wecom_recipient_list(self, meta: dict[str, Any]) -> list[str]:
        cfg = self.wecom_settings
        if cfg is None:
            return []
        return intersect_recipients(
            meta.get("to_users"), tuple(getattr(cfg, "wecom_to_users", ()) or ())
        )

    def _wecom_party_list(self, meta: dict[str, Any]) -> list[str]:
        cfg = self.wecom_settings
        if cfg is None:
            return []
        return intersect_parties(
            meta.get("to_parties"), tuple(getattr(cfg, "wecom_to_parties", ()) or ())
        )

    def _wecom_initial_recipients(self, meta: dict[str, Any]) -> list[str]:
        """Initial per-claim recipient intersection (queue snapshot ∩ config ∩ client)."""
        active = self._wecom_recipient_list(meta)
        client_users = getattr(self.wecom_client, "_to_users", None)
        if isinstance(client_users, (list, tuple)):
            active = intersect_recipients(active, client_users)
        return active

    def _wecom_initial_parties(self, meta: dict[str, Any]) -> list[str]:
        active = self._wecom_party_list(meta)
        client_parties = getattr(self.wecom_client, "_to_parties", None)
        if isinstance(client_parties, (list, tuple)):
            active = intersect_parties(active, client_parties)
        return active

    def _wecom_send_authorization(
        self,
        meta: dict[str, Any],
        active_so_far: list[str],
        active_parties_so_far: list[str] | None = None,
    ) -> dict[str, Any]:
        """Latest dispatcher config/binding authorization for one actual POST."""
        cfg = self.wecom_settings
        if cfg is None:
            return {"recipients": [], "parties": [], "reason": "wecom_disabled"}
        current_users = tuple(getattr(cfg, "wecom_to_users", ()) or ())
        current_parties = tuple(getattr(cfg, "wecom_to_parties", ()) or ())
        shrunk = intersect_recipients(active_so_far, current_users)
        shrunk_parties = intersect_parties(active_parties_so_far or [], current_parties)
        if not shrunk and not shrunk_parties:
            return {"recipients": [], "parties": [], "reason": "wecom_recipients_removed"}
        binding = wecom_binding_fingerprint(
            getattr(cfg, "wecom_corp_id", ""), getattr(cfg, "wecom_agent_id", None)
        )
        if str(meta.get("binding") or "") != binding:
            return {"recipients": [], "parties": [], "reason": "wecom_binding_changed"}
        if not wecom_allowed_to_send(cfg, self.wecom_client):
            reason = "wecom_dry_run" if bool(getattr(cfg, "dry_run", True)) else "wecom_disabled"
            return {"recipients": [], "parties": [], "reason": reason}
        return {"recipients": shrunk, "parties": shrunk_parties, "reason": None}

    def _wecom_pre_post_reason(
        self,
        item: dict[str, Any],
        expected_version: int,
        expected_claimed_at: int,
        current: int,
        timeout: float = 5.0,
    ) -> str | None:
        item_id = int(item["id"])
        state = self._wecom_row_state_reason(
            item_id, expected_version, expected_claimed_at, current, timeout=timeout
        )
        if state:
            return state
        cfg = self.wecom_settings
        if cfg is None or not wecom_allowed_to_send(cfg, self.wecom_client):
            return "wecom_dry_run" if bool(getattr(cfg, "dry_run", True)) else "wecom_disabled"
        kind = str(item.get("kind") or "").strip().lower()
        if kind == WECOM_WATCH_KIND and not self._wecom_watch_enabled():
            return "watch_broadcast_disabled"
        if not is_wecom_queue_item(item):
            return "wecom_unknown_kind"
        global_invalid = self._queue_global_invalid_sync(
            item, self._latest_rules(), timeout=timeout
        )
        if global_invalid:
            return self._safe_wecom_reason(global_invalid, "wecom_state_busy")
        if kind == WECOM_WATCH_KIND:
            invalid = self._watch_queue_invalid(item)
            if invalid:
                return invalid
        if kind == WECOM_STEAL_KIND:
            invalid = self._steal_sync_invalid(item, self._latest_rules(), current)
            if invalid:
                return self._safe_wecom_reason(invalid, "steal_liveness_unavailable")
        if kind in ("broadcast:spec_warning", "wecom:spec_warning") and self._blb_public_disabled(
            item, self._latest_rules(), timeout=timeout
        ):
            return "below_lower_bound_public_disabled"
        meta = parse_wecom_queue_meta(item.get("reply_markup_json"))
        if meta is None:
            return "wecom_invalid_payload"
        binding = wecom_binding_fingerprint(
            getattr(cfg, "wecom_corp_id", ""), getattr(cfg, "wecom_agent_id", None)
        )
        if str(meta.get("binding") or "") != binding:
            return "wecom_binding_changed"
        if not self._wecom_recipient_list(meta) and not self._wecom_party_list(meta):
            return "wecom_recipients_removed"
        return None

    def _is_blb_card_id(self, card_id: Any, timeout: float = 5.0) -> bool:
        if not card_id:
            return False
        try:
            snapshot = get_card_snapshot(self.db_path, str(card_id), timeout=timeout)
        except Exception as exc:
            if is_sqlite_lock_error(exc):
                raise
            snapshot = None
        if not snapshot:
            return False
        return (
            str(snapshot.get("card_kind") or "").strip().lower() == "below_lower_bound"
            or str(snapshot.get("tier") or "").strip().lower() == "below_lower_bound"
        )

    def _blb_public_disabled(
        self, item: dict[str, Any], rules: Any, timeout: float = 5.0
    ) -> bool:
        kind = str(item.get("kind") or "").strip().lower()
        if kind not in ("broadcast:spec_warning", "wecom:spec_warning"):
            return False
        if rules is None or bool(getattr(rules, "below_lower_bound_broadcast", False)):
            return False
        return self._is_blb_card_id(item.get("card_id"), timeout=timeout)

    def _safe_wecom_reason(self, reason: Any, fallback: str) -> str:
        text = str(reason or "").strip()
        if text and re.fullmatch(
            r"(?:wecom|watch|baseline|price|over_max|unknown)_[a-z0-9_]+"
            r"(?::(?:[a-z0-9_]+|-?[0-9]+(?:/[0-9]+)?)){0,2}",
            text,
        ):
            return text[:120]
        if text and re.fullmatch(r"[a-z][a-z0-9_]{0,40}", text):
            return text
        return fallback

    # ------------------------------------------------------------------
    # v1.1.19 bounded SQLite work / diagnostics / accepted confirmation
    # ------------------------------------------------------------------
    def _stat(self, key: str, op: str, *, delta: int = 1, wait_ms: float = 0.0) -> None:
        with self._sqlite_stats_lock:
            st = self._sqlite_stats
            if key in ("lock_busy", "lock_retries", "deferred", "confirmed", "recovered", "pending_confirm", "non_lock_errors"):
                st[key] = int(st.get(key, 0)) + int(delta)
            elif key == "wait_ms":
                st["wait_ms"] = round(float(st.get("wait_ms", 0.0)) + float(wait_ms), 3)
            ops = st.setdefault("operations", {})
            rec = ops.setdefault(str(op), {"busy": 0, "retries": 0, "deferred": 0, "recovered": 0, "wait_ms": 0.0})
            if key == "lock_busy":
                rec["busy"] = int(rec.get("busy", 0)) + 1
            elif key == "lock_retries":
                rec["retries"] = int(rec.get("retries", 0)) + 1
            elif key == "deferred":
                rec["deferred"] = int(rec.get("deferred", 0)) + 1
            elif key == "recovered":
                rec["recovered"] = int(rec.get("recovered", 0)) + 1
            elif key == "wait_ms":
                rec["wait_ms"] = round(float(rec.get("wait_ms", 0.0)) + float(wait_ms), 3)

    def sqlite_diagnostics(self) -> dict[str, Any]:
        with self._sqlite_stats_lock:
            st = self._sqlite_stats
            return {
                "lock_busy": int(st.get("lock_busy", 0)),
                "lock_retries": int(st.get("lock_retries", 0)),
                "wait_ms": round(float(st.get("wait_ms", 0.0)), 3),
                "deferred": int(st.get("deferred", 0)),
                "confirmed": int(st.get("confirmed", 0)),
                "recovered": int(st.get("recovered", 0)),
                "pending_confirm": len(self._pending_confirmations),
                "pending_deferred": len(self._deferred_claims) + len(self._pending_outcome_writes),
                "pending_outcome": len(self._pending_outcome_writes),
                "stalled_confirm": len(self._unconfirmed_ids),
                "non_lock_errors": int(st.get("non_lock_errors", 0)),
                "operations": {
                    str(k): dict(v) for k, v in (st.get("operations") or {}).items()
                },
            }

    def _warn_lock(self, op: str, attempts: int, elapsed: float, *, deferred: bool) -> None:
        now = time.monotonic()
        last = self._lock_warn_last.get(op, 0.0)
        if not deferred and now - last < 5.0:
            return
        if deferred or now - last >= 5.0:
            self._lock_warn_last[op] = now
            logger.warning(
                "SQLite 锁忙（操作=%s，尝试=%d，已等待=%.2fs，%s）",
                op, int(attempts), max(0.0, float(elapsed)),
                "已按阶段延后/待恢复" if deferred else "短时争用仍在有限重试",
            )

    async def _sqlite_call(
        self, fn: Any, *args: Any, timeout: float | None = None, **kwargs: Any
    ) -> Any:
        loop = asyncio.get_running_loop()
        call_kwargs = dict(kwargs)
        if timeout is not None:
            call_kwargs["timeout"] = float(timeout)

        def _invoke() -> Any:
            # Serialize per-dispatcher worker operations: a cancelled coroutine
            # cannot cause an overlapping second SQLite transaction in flight.
            with self._sqlite_io_lock:
                return fn(*args, **call_kwargs)

        return await loop.run_in_executor(_SQLITE_EXECUTOR, _invoke)

    async def _sqlite_retry(
        self,
        op: str,
        fn: Any,
        *args: Any,
        timeout: float = _SQLITE_SHORT_TIMEOUT,
        budget: float = _SQLITE_MAINTENANCE_BUDGET,
        deadline: float | None = None,
        max_attempts: int = 120,
        **kwargs: Any,
    ) -> Any:
        started = time.monotonic()
        last_wait_mark = started
        limit = started + float(budget)
        if deadline is not None:
            limit = min(limit, float(deadline))
        delay = 0.04
        attempts = 0
        while True:
            if attempts > 0 and time.monotonic() >= limit:
                self._stat("deferred", op)
                self._warn_lock(op, attempts, time.monotonic() - started, deferred=True)
                raise SQLiteLockDeferred(op)
            attempts += 1
            call_timeout = timeout
            if deadline is not None:
                remaining = float(deadline) - time.monotonic()
                if remaining <= 0:
                    self._stat("deferred", op)
                    raise SQLiteLockDeferred(op)
                call_timeout = max(0.02, min(float(timeout), remaining))
            try:
                result = await self._sqlite_call(fn, *args, timeout=call_timeout, **kwargs)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                if not is_sqlite_lock_error(exc):
                    self._stat("non_lock_errors", op)
                    raise
                now = time.monotonic()
                self._stat("lock_busy", op)
                self._stat("wait_ms", op, wait_ms=max(0.0, (now - last_wait_mark) * 1000.0))
                last_wait_mark = now
                if attempts >= max_attempts or now >= limit:
                    self._stat("deferred", op)
                    self._warn_lock(op, attempts, now - started, deferred=True)
                    raise SQLiteLockDeferred(op)
                self._stat("lock_retries", op)
                remaining = limit - now
                if remaining <= 0:
                    continue
                sleep_for = min(
                    delay + random.uniform(0.0, 0.015),
                    max(0.005, remaining),
                    0.10,
                )
                await asyncio.sleep(max(0.005, sleep_for))
                delay = min(delay * 1.5, 0.10)
                continue
            if attempts > 1:
                self._stat("recovered", op)
                logger.info(
                    "SQLite 锁忙后恢复（操作=%s，尝试=%d，耗时=%.0fms）",
                    op, attempts, (time.monotonic() - started) * 1000.0,
                )
            return result

    async def _maintenance_db(
        self,
        op: str,
        fn: Any,
        *args: Any,
        default: Any = None,
        timeout: float = _SQLITE_SHORT_TIMEOUT,
        budget: float = _SQLITE_MAINTENANCE_BUDGET,
        **kwargs: Any,
    ) -> Any:
        try:
            return await self._sqlite_retry(
                op, fn, *args, timeout=timeout, budget=budget, **kwargs
            )
        except SQLiteLockDeferred:
            return default

    async def _fetch_due_async(
        self, current: int, *, channel: str, limit: int = 10
    ) -> list[dict[str, Any]]:
        try:
            rows = await self._sqlite_retry(
                f"{channel}_fetch_due",
                fetch_due_notifications,
                self.db_path,
                current,
                limit,
                channel=channel,
                timeout=_SQLITE_SHORT_TIMEOUT,
                budget=0.8,
            )
            return list(rows or [])
        except SQLiteLockDeferred:
            return []

    def _protected_ids(self) -> set[int]:
        ids: set[int] = set()
        for _channel, qid in self._pending_confirmations:
            ids.add(int(qid))
        for _channel, qid in self._deferred_claims:
            ids.add(int(qid))
        for _channel, qid in self._pending_outcome_writes:
            ids.add(int(qid))
        ids.update(int(qid) for qid in self._unconfirmed_ids)
        return ids

    async def _claim_due_async(
        self, item_id: int, current: int, channel: str
    ) -> dict[str, Any] | None:
        try:
            claimed = await self._sqlite_retry(
                f"{channel}_claim",
                claim_due_notification,
                self.db_path,
                int(item_id),
                int(current),
                channel=channel,
                timeout=_SQLITE_SHORT_TIMEOUT,
                budget=_SQLITE_MAINTENANCE_BUDGET,
                protected_ids=self._protected_ids(),
            )
            return claimed if isinstance(claimed, dict) else None
        except SQLiteLockDeferred:
            return None

    def _fetch_row_state_sync(
        self, item_id: int, timeout: float = 0.25
    ) -> dict[str, Any] | None:
        with closing(connect(self.db_path, timeout=float(timeout))) as conn:
            row = conn.execute(
                "SELECT status, COALESCE(version, 1) AS version, claimed_at, "
                "retry_count, next_retry_at FROM notify_queue WHERE id = ?",
                (int(item_id),),
            ).fetchone()
        return dict(row) if row is not None else None

    def _state_is_confirmed(self, rec: dict[str, Any], state: Any) -> bool:
        if not isinstance(state, dict):
            return False
        try:
            return (
                str(state.get("status") or "") == "sent"
                and int(state.get("version") or 1) == int(rec.get("expected_version") or 1)
            )
        except (TypeError, ValueError):
            return False

    def _state_matches_claim(self, rec: dict[str, Any], state: Any) -> bool:
        if not isinstance(state, dict):
            return False
        try:
            return (
                str(state.get("status") or "") == "sending"
                and int(state.get("version") or 1) == int(rec.get("expected_version") or 1)
                and int(state.get("claimed_at") or 0) == int(rec.get("expected_claimed_at") or 0)
            )
        except (TypeError, ValueError):
            return False

    def _state_matches_target(
        self,
        state: Any,
        expected_version: int,
        target_status: str | None,
        target_retry_count: int | None = None,
        target_next_retry_at: int | None = None,
    ) -> bool:
        if not isinstance(state, dict) or not target_status:
            return False
        try:
            if str(state.get("status") or "") != str(target_status):
                return False
            if int(state.get("version") or 1) != int(expected_version):
                return False
            if state.get("claimed_at") not in (None, 0, "0"):
                return False
            if str(target_status) == "pending":
                if int(state.get("retry_count") or 0) != int(target_retry_count):
                    return False
                if state.get("next_retry_at") is None:
                    return False
                if int(state.get("next_retry_at")) != int(target_next_retry_at):
                    return False
            return True
        except (TypeError, ValueError):
            return False

    def _apply_confirmed_side_effects(self, rec: dict[str, Any]) -> None:
        if rec.get("side_effects_applied"):
            return
        rec["side_effects_applied"] = True
        if self.heartbeat is None:
            return
        item = rec.get("item") or {}
        current = int(rec.get("current") or 0)
        channel = str(rec.get("channel") or "")
        kind = str(item.get("kind") or "").strip().lower()
        try:
            if channel == "tg":
                if not is_broadcast_queue_item(item):
                    if kind == "steal_alert":
                        self.heartbeat.note_notify_success(current)
                    else:
                        self.heartbeat.note_product_delivered(current)
            elif channel == "wecom" and kind == WECOM_STEAL_KIND:
                self.heartbeat.note_notify_success(current)
        except Exception:
            logger.debug("更新最近商品送达时间失败", exc_info=True)

    def _begin_confirmation(
        self,
        channel: str,
        item: dict[str, Any],
        *,
        current: int,
        note: str | None = None,
        expected_version: int | None = None,
        expected_claimed_at: int | None = None,
    ) -> asyncio.Task[Any] | None:
        key = (str(channel), int(item["id"]))
        rec = self._pending_confirmations.get(key)
        if rec is None:
            version = (
                int(expected_version)
                if expected_version is not None
                else (_safe_int(item.get("version")) or 1)
            )
            claimed = (
                int(expected_claimed_at)
                if expected_claimed_at is not None
                else (_safe_int(item.get("claimed_at")) or 0)
            )
            rec = {
                "channel": str(channel),
                "item": dict(item),
                "current": int(current),
                "note": note,
                "expected_version": version,
                "expected_claimed_at": claimed,
                "attempts": 0,
                "started": time.monotonic(),
            }
            self._pending_confirmations[key] = rec
            self._stat("pending_confirm", f"{channel}_register", delta=1)
        elif note is not None and rec.get("note") is None:
            rec["note"] = note
        task = self._pending_confirm_tasks.get(key)
        if task is not None and not task.done():
            return task
        if self._closing:
            return None
        task = asyncio.create_task(
            self._confirm_pending_loop(key), name=f"sqlite-confirm-{key[0]}-{key[1]}"
        )
        self._pending_confirm_tasks[key] = task
        return task

    def _register_pending_confirmation(
        self,
        channel: str,
        item: dict[str, Any],
        *,
        current: int,
        note: str | None = None,
        expected_version: int | None = None,
        expected_claimed_at: int | None = None,
    ) -> None:
        self._begin_confirmation(
            channel, item, current=current, note=note,
            expected_version=expected_version,
            expected_claimed_at=expected_claimed_at,
        )

    async def _confirm_once_sync_callable(self, rec: dict[str, Any]) -> bool:
        key_id = int((rec.get("item") or {})["id"])
        channel = str(rec.get("channel") or "")
        version = int(rec.get("expected_version") or 1)
        claimed = int(rec.get("expected_claimed_at") or 0)
        if channel == "tg":
            item = rec["item"]
            return bool(
                await self._sqlite_call(
                    mark_notification_sent,
                    self.db_path,
                    key_id,
                    int(rec.get("current") or 0),
                    expected_version=version,
                    expected_claimed_at=claimed,
                    sent_unit_price=item.get("unit_price"),
                    timeout=_SQLITE_SHORT_TIMEOUT,
                )
            )
        return bool(
            await self._sqlite_call(
                mark_wecom_notification_sent,
                self.db_path,
                key_id,
                int(rec.get("current") or 0),
                expected_version=version,
                expected_claimed_at=claimed,
                note=rec.get("note"),
                timeout=_SQLITE_SHORT_TIMEOUT,
            )
        )

    def _finish_confirmation_success(
        self, key: tuple[str, int], rec: dict[str, Any], op: str, *, reason: str
    ) -> None:
        self._pending_confirmations.pop(key, None)
        self._stat("confirmed", op)
        self._apply_confirmed_side_effects(rec)
        logger.info(
            "SQLite 受理确认完成（队列 #%s，延迟尝试 %d 次，方式=%s）",
            key[1], int(rec.get("attempts") or 0), reason,
        )

    async def _confirm_pending_loop(self, key: tuple[str, int]) -> bool:
        delay = 0.10
        op = f"{key[0]}_ack"
        had_busy = False
        last_mark = time.monotonic()
        try:
            while not self._closing:
                rec = self._pending_confirmations.get(key)
                if rec is None:
                    return False
                if int(rec.get("attempts") or 0) >= 900:
                    self._pending_confirmations.pop(key, None)
                    self._unconfirmed_ids.add(int(key[1]))
                    logger.error(
                        "SQLite 受理确认长时间未恢复（队列 #%s，重试已达上限）；保留保护不重发，等待重启核对",
                        key[1],
                    )
                    return False
                rec["attempts"] = int(rec.get("attempts") or 0) + 1
                try:
                    ok = await self._confirm_once_sync_callable(rec)
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    now = time.monotonic()
                    if is_sqlite_lock_error(exc):
                        had_busy = True
                        self._stat("lock_busy", op)
                        self._stat("lock_retries", op)
                        self._stat("wait_ms", op, wait_ms=max(0.0, (now - last_mark) * 1000.0))
                        last_mark = now
                        if rec["attempts"] == 1 or rec["attempts"] % 5 == 0:
                            self._warn_lock(
                                op, rec["attempts"], now - float(rec.get("started") or now),
                                deferred=True,
                            )
                    else:
                        self._stat("non_lock_errors", op)
                        logger.error(
                            "SQLite 受理确认异常（队列 #%s，类型=%s；保留隔离不重发）",
                            key[1], type(exc).__name__, exc_info=True,
                        )
                    await asyncio.sleep(delay)
                    delay = min(delay * 1.4, 0.50)
                    continue
                if ok:
                    if had_busy:
                        self._stat("recovered", op)
                    self._finish_confirmation_success(key, rec, op, reason="write")
                    return True
                state = None
                try:
                    state = await self._sqlite_call(
                        self._fetch_row_state_sync, key[1], timeout=_SQLITE_SHORT_TIMEOUT
                    )
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    now = time.monotonic()
                    if is_sqlite_lock_error(exc):
                        had_busy = True
                        self._stat("lock_busy", op)
                        self._stat("lock_retries", op)
                        self._stat("wait_ms", op, wait_ms=max(0.0, (now - last_mark) * 1000.0))
                        last_mark = now
                        if rec["attempts"] == 1 or rec["attempts"] % 5 == 0:
                            self._warn_lock(
                                op, rec["attempts"], now - float(rec.get("started") or now),
                                deferred=True,
                            )
                    else:
                        self._stat("non_lock_errors", op)
                        logger.error(
                            "SQLite 受理确认重读异常（队列 #%s，类型=%s；保留隔离不重发）",
                            key[1], type(exc).__name__, exc_info=True,
                        )
                    await asyncio.sleep(delay)
                    delay = min(delay * 1.4, 0.50)
                    continue
                if self._state_is_confirmed(rec, state):
                    if had_busy:
                        self._stat("recovered", op)
                    self._finish_confirmation_success(key, rec, op, reason="reread_sent")
                    return True
                if self._state_matches_claim(rec, state):
                    await asyncio.sleep(delay)
                    delay = min(delay * 1.4, 0.50)
                    continue
                self._pending_confirmations.pop(key, None)
                logger.warning(
                    "SQLite 受理确认条件已变更（队列 #%s，未重发消息）", key[1]
                )
                return False
            return False
        except asyncio.CancelledError:
            raise
        finally:
            cur = asyncio.current_task()
            if self._pending_confirm_tasks.get(key) is cur:
                self._pending_confirm_tasks.pop(key, None)

    async def _await_confirmation(
        self, task: asyncio.Task[Any] | None, *, budget: float = _SQLITE_CONFIRM_BUDGET
    ) -> Any:
        if task is None:
            return "deferred"
        try:
            result = await asyncio.wait_for(asyncio.shield(task), timeout=float(budget))
        except asyncio.CancelledError:
            raise
        except asyncio.TimeoutError:
            return "deferred"
        except Exception as exc:
            logger.warning("SQLite 受理确认任务异常（类型=%s）", type(exc).__name__)
            return False
        return True if result is True else False

    async def _confirm_tg_ack(
        self, item: dict[str, Any], current: int, *, existing_task: Any = None
    ) -> Any:
        task = (
            existing_task
            if existing_task is not None
            else self._begin_confirmation("tg", item, current=current)
        )
        return await self._await_confirmation(task)

    async def _confirm_wecom_ack(
        self,
        item: dict[str, Any],
        current: int,
        *,
        expected_version: int,
        expected_claimed_at: int,
        note: str | None = None,
        existing_task: Any = None,
    ) -> Any:
        task = (
            existing_task
            if existing_task is not None
            else self._begin_confirmation(
                "wecom", item, current=current, note=note,
                expected_version=expected_version,
                expected_claimed_at=expected_claimed_at,
            )
        )
        return await self._await_confirmation(task)

    def _ensure_pending_outcome_task(self, key: tuple[str, int]) -> None:
        if self._closing:
            return
        task = self._pending_outcome_tasks.get(key)
        if task is not None and not task.done():
            return
        task = asyncio.create_task(
            self._pending_outcome_loop(key), name=f"sqlite-outcome-{key[0]}-{key[1]}"
        )
        self._pending_outcome_tasks[key] = task

    def _register_pending_outcome(
        self,
        channel: str,
        item: dict[str, Any],
        *,
        op: str,
        fn: Any,
        call_args: tuple[Any, ...],
        call_kwargs: dict[str, Any],
        expected_version: int,
        expected_claimed_at: int,
        target_status: str | None,
        target_retry_count: int | None = None,
        target_next_retry_at: int | None = None,
    ) -> None:
        key = (str(channel), int(item["id"]))
        if key not in self._pending_outcome_writes:
            self._pending_outcome_writes[key] = {
                "channel": str(channel),
                "item": dict(item),
                "op": str(op),
                "fn": fn,
                "call_args": tuple(call_args),
                "call_kwargs": dict(call_kwargs),
                "expected_version": int(expected_version),
                "expected_claimed_at": int(expected_claimed_at),
                "target_status": target_status,
                "target_retry_count": target_retry_count,
                "target_next_retry_at": target_next_retry_at,
                "attempts": 0,
                "started": time.monotonic(),
            }
        self._ensure_pending_outcome_task(key)

    def _finish_outcome_success(
        self, key: tuple[str, int], rec: dict[str, Any], op: str, had_busy: bool
    ) -> None:
        self._pending_outcome_writes.pop(key, None)
        if had_busy:
            self._stat("recovered", op)
        logger.info(
            "SQLite 锁忙后已补写结果（操作=%s，队列 #%s，尝试 %d 次）",
            op, key[1], int(rec.get("attempts") or 0),
        )

    async def _pending_outcome_loop(self, key: tuple[str, int]) -> bool:
        delay = 0.10
        had_busy = False
        last_mark = time.monotonic()
        try:
            while not self._closing:
                rec = self._pending_outcome_writes.get(key)
                if rec is None:
                    return False
                op = str(rec.get("op") or f"{key[0]}_outcome")
                if int(rec.get("attempts") or 0) >= 900:
                    self._pending_outcome_writes.pop(key, None)
                    self._unconfirmed_ids.add(int(key[1]))
                    logger.error(
                        "SQLite 结果补写长时间未恢复（操作=%s，队列 #%s）；保留保护等待重启核对",
                        op, key[1],
                    )
                    return False
                rec["attempts"] = int(rec.get("attempts") or 0) + 1
                try:
                    ok = await self._sqlite_call(
                        rec["fn"], *rec["call_args"],
                        timeout=_SQLITE_SHORT_TIMEOUT, **rec["call_kwargs"],
                    )
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    now = time.monotonic()
                    if is_sqlite_lock_error(exc):
                        had_busy = True
                        self._stat("lock_busy", op)
                        self._stat("lock_retries", op)
                        self._stat("wait_ms", op, wait_ms=max(0.0, (now - last_mark) * 1000.0))
                        last_mark = now
                        if rec["attempts"] == 1 or rec["attempts"] % 5 == 0:
                            self._warn_lock(
                                op, rec["attempts"], now - float(rec.get("started") or now),
                                deferred=True,
                            )
                    else:
                        self._stat("non_lock_errors", op)
                        logger.error(
                            "SQLite 结果补写异常（操作=%s，队列 #%s，类型=%s）；保留隔离，先重读再补写",
                            op, key[1], type(exc).__name__, exc_info=True,
                        )
                        state = None
                        try:
                            state = await self._sqlite_call(
                                self._fetch_row_state_sync, key[1],
                                timeout=_SQLITE_SHORT_TIMEOUT,
                            )
                        except asyncio.CancelledError:
                            raise
                        except Exception:
                            state = None
                        if self._state_matches_target(
                            state, int(rec.get("expected_version") or 1),
                            rec.get("target_status"), rec.get("target_retry_count"),
                            rec.get("target_next_retry_at"),
                        ):
                            self._finish_outcome_success(key, rec, op, had_busy)
                            return True
                    await asyncio.sleep(delay)
                    delay = min(delay * 1.4, 0.50)
                    continue
                if ok:
                    self._finish_outcome_success(key, rec, op, had_busy)
                    return True
                state = None
                try:
                    state = await self._sqlite_call(
                        self._fetch_row_state_sync, key[1], timeout=_SQLITE_SHORT_TIMEOUT
                    )
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    now = time.monotonic()
                    if is_sqlite_lock_error(exc):
                        had_busy = True
                        self._stat("lock_busy", op)
                        self._stat("lock_retries", op)
                        self._stat("wait_ms", op, wait_ms=max(0.0, (now - last_mark) * 1000.0))
                        last_mark = now
                        if rec["attempts"] == 1 or rec["attempts"] % 5 == 0:
                            self._warn_lock(
                                op, rec["attempts"], now - float(rec.get("started") or now),
                                deferred=True,
                            )
                    else:
                        self._stat("non_lock_errors", op)
                        logger.error(
                            "SQLite 结果补写重读异常（操作=%s，队列 #%s，类型=%s）；保留隔离",
                            op, key[1], type(exc).__name__, exc_info=True,
                        )
                    await asyncio.sleep(delay)
                    delay = min(delay * 1.4, 0.50)
                    continue
                if self._state_matches_target(
                    state, int(rec.get("expected_version") or 1),
                    rec.get("target_status"), rec.get("target_retry_count"),
                    rec.get("target_next_retry_at"),
                ):
                    self._finish_outcome_success(key, rec, op, had_busy)
                    return True
                self._pending_outcome_writes.pop(key, None)
                logger.warning(
                    "SQLite 结果写回条件已变更（操作=%s，队列 #%s），未覆盖新状态",
                    op, key[1],
                )
                return False
            return False
        except asyncio.CancelledError:
            raise
        finally:
            cur = asyncio.current_task()
            if self._pending_outcome_tasks.get(key) is cur:
                self._pending_outcome_tasks.pop(key, None)

    async def _commit_outcome(
        self,
        channel: str,
        item: dict[str, Any],
        *,
        op: str,
        fn: Any,
        call_args: tuple[Any, ...] = (),
        call_kwargs: dict[str, Any] | None = None,
        expected_version: int,
        expected_claimed_at: int,
        target_status: str | None,
        target_retry_count: int | None = None,
        target_next_retry_at: int | None = None,
    ) -> Any:
        kwargs = dict(call_kwargs or {})
        try:
            res = await self._sqlite_retry(
                op, fn, *call_args,
                timeout=_SQLITE_SHORT_TIMEOUT,
                budget=_SQLITE_MAINTENANCE_BUDGET,
                **kwargs,
            )
        except asyncio.CancelledError:
            raise
        except SQLiteLockDeferred:
            self._register_pending_outcome(
                channel, item, op=op, fn=fn, call_args=call_args,
                call_kwargs=kwargs, expected_version=expected_version,
                expected_claimed_at=expected_claimed_at,
                target_status=target_status,
                target_retry_count=target_retry_count,
                target_next_retry_at=target_next_retry_at,
            )
            return "deferred"
        except Exception as exc:
            if not is_sqlite_lock_error(exc):
                logger.error(
                    "SQLite 结果写回异常（操作=%s，队列 #%s，类型=%s）；保留隔离并仅后台补写数据库",
                    op, int(item["id"]), type(exc).__name__, exc_info=True,
                )
                state = None
                try:
                    state = await self._sqlite_call(
                        self._fetch_row_state_sync, int(item["id"]),
                        timeout=_SQLITE_SHORT_TIMEOUT,
                    )
                except asyncio.CancelledError:
                    raise
                except Exception:
                    state = None
                if self._state_matches_target(
                    state, expected_version, target_status,
                    target_retry_count, target_next_retry_at,
                ):
                    return True
                self._register_pending_outcome(
                    channel, item, op=op, fn=fn, call_args=call_args,
                    call_kwargs=kwargs, expected_version=expected_version,
                    expected_claimed_at=expected_claimed_at,
                    target_status=target_status,
                    target_retry_count=target_retry_count,
                    target_next_retry_at=target_next_retry_at,
                )
                return "deferred"
            self._register_pending_outcome(
                channel, item, op=op, fn=fn, call_args=call_args,
                call_kwargs=kwargs, expected_version=expected_version,
                expected_claimed_at=expected_claimed_at,
                target_status=target_status,
                target_retry_count=target_retry_count,
                target_next_retry_at=target_next_retry_at,
            )
            return "deferred"
        if res:
            return True
        state = None
        try:
            state = await self._sqlite_call(
                self._fetch_row_state_sync, int(item["id"]),
                timeout=_SQLITE_SHORT_TIMEOUT,
            )
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            if is_sqlite_lock_error(exc):
                self._register_pending_outcome(
                    channel, item, op=op, fn=fn, call_args=call_args,
                    call_kwargs=kwargs, expected_version=expected_version,
                    expected_claimed_at=expected_claimed_at,
                    target_status=target_status,
                    target_retry_count=target_retry_count,
                    target_next_retry_at=target_next_retry_at,
                )
                return "deferred"
            self._stat("non_lock_errors", op)
            logger.error(
                "SQLite 结果写回重读异常（操作=%s，队列 #%s，类型=%s）；保留隔离并仅后台补写数据库",
                op, int(item["id"]), type(exc).__name__, exc_info=True,
            )
            self._register_pending_outcome(
                channel, item, op=op, fn=fn, call_args=call_args,
                call_kwargs=kwargs, expected_version=expected_version,
                expected_claimed_at=expected_claimed_at,
                target_status=target_status,
                target_retry_count=target_retry_count,
                target_next_retry_at=target_next_retry_at,
            )
            return "deferred"
        if self._state_matches_target(
            state, expected_version, target_status,
            target_retry_count, target_next_retry_at,
        ):
            return True
        return False

    def _ensure_deferred_claim_task(self, key: tuple[str, int]) -> None:
        if self._closing:
            return
        task = self._deferred_claim_tasks.get(key)
        if task is not None and not task.done():
            return
        task = asyncio.create_task(
            self._deferred_claim_loop(key), name=f"sqlite-defer-{key[0]}-{key[1]}"
        )
        self._deferred_claim_tasks[key] = task

    async def _deferred_claim_loop(self, key: tuple[str, int]) -> None:
        delay = 0.10
        op = f"{key[0]}_defer"
        try:
            while not self._closing and key in self._deferred_claims:
                rec = self._deferred_claims[key]
                if int(rec.get("attempts") or 0) >= 900:
                    self._deferred_claims.pop(key, None)
                    logger.error(
                        "SQLite 延后重写长时间未恢复（队列 #%s，重试已达上限）；保留原状态等待回收/重启",
                        key[1],
                    )
                    return
                rec["attempts"] = int(rec.get("attempts") or 0) + 1
                item = rec["item"]
                version = int(rec.get("expected_version") or 1)
                claimed = int(rec.get("expected_claimed_at") or 0)
                next_retry = int(self._cover_wall_now()) + int(rec.get("delay") or 1)
                try:
                    if rec["channel"] == "tg":
                        ok = await self._sqlite_call(
                            mark_notification_retry,
                            self.db_path,
                            key[1],
                            int(item.get("retry_count") or 0),
                            next_retry,
                            last_error=str(rec.get("reason") or "sqlite_busy"),
                            timeout=_SQLITE_SHORT_TIMEOUT,
                            expected_version=version,
                            expected_claimed_at=claimed,
                        )
                    else:
                        ok = await self._sqlite_call(
                            mark_wecom_notification_retry,
                            self.db_path,
                            key[1],
                            int(item.get("retry_count") or 0),
                            next_retry,
                            expected_version=version,
                            expected_claimed_at=claimed,
                            last_error=str(rec.get("reason") or "wecom_state_busy"),
                            timeout=_SQLITE_SHORT_TIMEOUT,
                        )
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    if is_sqlite_lock_error(exc):
                        if rec["attempts"] == 1 or rec["attempts"] % 5 == 0:
                            self._warn_lock(op, rec["attempts"], time.monotonic() - float(rec.get("started") or time.monotonic()), deferred=True)
                        await asyncio.sleep(delay)
                        delay = min(delay * 1.4, 0.50)
                        continue
                    self._stat("non_lock_errors", op)
                    logger.error(
                        "SQLite 延后重写异常（队列 #%s，类型=%s）",
                        key[1], type(exc).__name__, exc_info=True,
                    )
                    return
                if ok:
                    self._deferred_claims.pop(key, None)
                    self._stat("recovered", op)
                    logger.info(
                        "SQLite 锁忙后已安全延后队列任务（队列 #%s，尝试 %d 次）",
                        key[1], rec["attempts"],
                    )
                    return
                # Claim/version changed: leave current owner untouched.
                self._deferred_claims.pop(key, None)
                logger.warning("SQLite 延后重写条件已变更（队列 #%s，未覆盖新状态）", key[1])
                return
        except asyncio.CancelledError:
            raise
        finally:
            cur = asyncio.current_task()
            if self._deferred_claim_tasks.get(key) is cur:
                self._deferred_claim_tasks.pop(key, None)

    async def _defer_claimed_row(
        self,
        channel: str,
        item: dict[str, Any],
        reason: str,
        expected_version: int,
        expected_claimed_at: int,
        *,
        delay: int = 1,
        budget: float = 0.9,
    ) -> Any:
        """Conditionally return a claimed row to pending after a transient lock.

        Retry count is preserved (short lock contention is not a business retry).
        If the lock is still held, a bounded background task writes the conditional
        release once writable; the row remains protected from reclaim meanwhile.
        Returns True/False/"deferred".
        """
        key = (str(channel), int(item["id"]))
        next_retry = int(self._cover_wall_now()) + int(delay)
        try:
            if channel == "tg":
                ok = await self._sqlite_retry(
                    "tg_defer",
                    mark_notification_retry,
                    self.db_path,
                    int(item["id"]),
                    int(item.get("retry_count") or 0),
                    next_retry,
                    last_error=str(reason),
                    timeout=_SQLITE_SHORT_TIMEOUT,
                    budget=budget,
                    expected_version=int(expected_version),
                    expected_claimed_at=int(expected_claimed_at),
                )
            else:
                ok = await self._sqlite_retry(
                    "wecom_defer",
                    mark_wecom_notification_retry,
                    self.db_path,
                    int(item["id"]),
                    int(item.get("retry_count") or 0),
                    next_retry,
                    expected_version=int(expected_version),
                    expected_claimed_at=int(expected_claimed_at),
                    last_error=str(reason),
                    timeout=_SQLITE_SHORT_TIMEOUT,
                    budget=budget,
                )
            return bool(ok)
        except SQLiteLockDeferred:
            self._deferred_claims[key] = {
                "channel": str(channel),
                "item": dict(item),
                "reason": str(reason),
                "expected_version": int(expected_version),
                "expected_claimed_at": int(expected_claimed_at),
                "delay": int(delay),
                "attempts": 0,
                "started": time.monotonic(),
            }
            self._stat("deferred", f"{channel}_defer")
            self._ensure_deferred_claim_task(key)
            return "deferred"

    async def aclose(self) -> None:
        """Bounded shutdown: cancel background retries, then best-effort flush memory results."""
        self._closing = True
        tasks = (
            list(self._pending_confirm_tasks.values())
            + list(self._deferred_claim_tasks.values())
            + list(self._pending_outcome_tasks.values())
        )
        for task in tasks:
            if not task.done():
                task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)

        for key, rec in list(self._pending_confirmations.items()):
            try:
                ok = await asyncio.wait_for(
                    self._confirm_once_sync_callable(rec), timeout=0.5
                )
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                if not is_sqlite_lock_error(exc):
                    self._stat("non_lock_errors", "shutdown_ack")
                    logger.error(
                        "关闭时受理确认异常（队列 #%s，类型=%s）；保留隔离不重发",
                        key[1], type(exc).__name__,
                    )
                ok = False
            if ok:
                self._pending_confirmations.pop(key, None)
                self._stat("confirmed", "shutdown_ack")
                self._apply_confirmed_side_effects(rec)
                continue
            state = None
            try:
                state = await self._sqlite_call(
                    self._fetch_row_state_sync, key[1], timeout=_SQLITE_SHORT_TIMEOUT
                )
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                if not is_sqlite_lock_error(exc):
                    self._stat("non_lock_errors", "shutdown_ack")
                    logger.error(
                        "关闭时受理确认重读异常（队列 #%s，类型=%s）；保留隔离不重发",
                        key[1], type(exc).__name__,
                    )
                state = None
            if self._state_is_confirmed(rec, state):
                self._pending_confirmations.pop(key, None)
                self._stat("confirmed", "shutdown_ack")
                self._apply_confirmed_side_effects(rec)
            else:
                logger.warning(
                    "关闭时仍有未确认受理行（队列 #%s）；保留 sending 状态避免本进程重发",
                    key[1],
                )

        for key, rec in list(self._pending_outcome_writes.items()):
            op = str(rec.get("op") or "outcome")
            try:
                ok = await asyncio.wait_for(
                    self._sqlite_call(
                        rec["fn"], *rec["call_args"],
                        timeout=_SQLITE_SHORT_TIMEOUT, **rec["call_kwargs"],
                    ),
                    timeout=0.5,
                )
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                if not is_sqlite_lock_error(exc):
                    self._stat("non_lock_errors", op)
                    logger.error(
                        "关闭时结果补写异常（操作=%s，队列 #%s，类型=%s）；保留隔离",
                        op, key[1], type(exc).__name__,
                    )
                ok = False
            if ok:
                self._pending_outcome_writes.pop(key, None)
                self._stat("recovered", op)
                continue
            state = None
            try:
                state = await self._sqlite_call(
                    self._fetch_row_state_sync, key[1], timeout=_SQLITE_SHORT_TIMEOUT
                )
            except Exception:
                state = None
            if self._state_matches_target(
                state, int(rec.get("expected_version") or 1),
                rec.get("target_status"), rec.get("target_retry_count"),
                rec.get("target_next_retry_at"),
            ):
                self._pending_outcome_writes.pop(key, None)
                self._stat("recovered", op)
            else:
                logger.warning(
                    "关闭时仍有未落库结果（操作=%s，队列 #%s）；保留原行等待恢复",
                    op, key[1],
                )

        for key, rec in list(self._deferred_claims.items()):
            item = rec["item"]
            next_retry = int(self._cover_wall_now()) + 1
            try:
                if rec["channel"] == "tg":
                    ok = await self._sqlite_call(
                        mark_notification_retry,
                        self.db_path,
                        key[1],
                        int(item.get("retry_count") or 0),
                        next_retry,
                        last_error=str(rec.get("reason") or "sqlite_busy"),
                        expected_version=int(rec.get("expected_version") or 1),
                        expected_claimed_at=int(rec.get("expected_claimed_at") or 0),
                        timeout=_SQLITE_SHORT_TIMEOUT,
                    )
                else:
                    ok = await self._sqlite_call(
                        mark_wecom_notification_retry,
                        self.db_path,
                        key[1],
                        int(item.get("retry_count") or 0),
                        next_retry,
                        expected_version=int(rec.get("expected_version") or 1),
                        expected_claimed_at=int(rec.get("expected_claimed_at") or 0),
                        last_error=str(rec.get("reason") or "wecom_state_busy"),
                        timeout=_SQLITE_SHORT_TIMEOUT,
                    )
                if ok:
                    self._deferred_claims.pop(key, None)
            except Exception:
                pass
        try:
            await asyncio.wait_for(self._sqlite_call(lambda: None), timeout=0.5)
        except Exception:
            pass
        self._pending_confirm_tasks.clear()
        self._deferred_claim_tasks.clear()
        self._pending_outcome_tasks.clear()

    async def _process_tg_due(self, current: int) -> list[str]:
        actions: list[str] = []
        if self.sender is None:
            return actions
        real_start = int(time.time())
        synthetic_time = abs(int(current) - real_start) > 5

        def _tg_now() -> int:
            if synthetic_time:
                return int(current)
            return max(int(current), int(time.time()))

        broadcasts_processed = 0
        for queued in await self._fetch_due_async(current, channel="tg"):
            if is_broadcast_queue_item(queued) and broadcasts_processed >= self.max_broadcasts_per_tick:
                # Private cards are ordered first; cap slow group attempts per tick.
                break
            item_id = int(queued["id"])
            claimed = await self._claim_due_async(item_id, current, "tg")
            if claimed is None:
                continue
            item = claimed
            kind = str(item.get("kind") or "").strip().lower()
            if is_broadcast_queue_item(item):
                broadcasts_processed += 1
            # Channel separation is strict: never route WeCom or unknown prefixed
            # channels through CardDeliveryService / TG sender / TG classifier.
            if _is_wecom_channel_item(item) or _is_unknown_channel_item(item):
                await self._maintenance_db("tg_mark_failed", mark_notification_failed, self.db_path, item_id, "cancelled", "unknown_channel")
                actions.append(f"cancelled:{item_id}")
                logger.warning("通知渠道未知或不匹配（队列 #%s），已拒发", item_id)
                continue
            if kind == "broadcast:watch_alert" and not self.watch_broadcast_enabled:
                await self._maintenance_db("tg_mark_failed", mark_notification_failed, self.db_path, item_id, "cancelled", "watch_broadcast_disabled")
                actions.append(f"cancelled:{item_id}")
                continue
            if (
                is_broadcast_queue_item(item)
                and self.broadcast_chat_ids is not None
                and int(item.get("chat_id") or 0) not in self.broadcast_chat_ids
            ):
                await self._maintenance_db("tg_mark_failed", mark_notification_failed, self.db_path, item_id, "cancelled", "broadcast_target_removed")
                actions.append(f"cancelled:{item_id}")
                continue
            if _tg_now() >= int(item["expires_at"]):
                await self._maintenance_db("tg_mark_expired", mark_notification_expired, self.db_path, item_id, "expired")
                actions.append(f"expired:{item_id}")
                continue
            latest_rules = self._latest_rules()
            expected_version = _safe_int(item.get("version")) or 1
            expected_claimed_at = _safe_int(item.get("claimed_at")) or 0
            try:
                global_invalid = await self._sqlite_retry(
                    "tg_global_exclude",
                    self._queue_global_invalid_sync,
                    item,
                    latest_rules,
                    timeout=_SQLITE_SHORT_TIMEOUT,
                    budget=0.8,
                )
            except asyncio.CancelledError:
                raise
            except SQLiteLockDeferred:
                outcome = await self._defer_claimed_row(
                    "tg", item, "global_rules_busy",
                    expected_version, expected_claimed_at, delay=1,
                )
                actions.append(
                    f"retry:{item_id}:1" if outcome is True
                    else (f"deferred:{item_id}" if outcome == "deferred" else f"unconfirmed:{item_id}")
                )
                continue
            if global_invalid:
                await self._maintenance_db(
                    "tg_mark_failed", mark_notification_failed,
                    self.db_path, item_id, "cancelled", global_invalid,
                )
                actions.append(f"cancelled:{item_id}")
                logger.info("商品任务全局排除复核未通过（队列 #%s，%s），已取消发送", item_id, global_invalid)
                continue
            if self._steal_kind(item):
                invalid_reason = self._steal_sync_invalid(item, latest_rules, current)
                if invalid_reason:
                    await self._maintenance_db("tg_mark_failed", mark_notification_failed, self.db_path, item_id, "cancelled", invalid_reason)
                    actions.append(f"cancelled:{item_id}")
                    logger.info("雷达任务复核未通过（队列 #%s，%s），已取消发送", item_id, invalid_reason)
                    continue
                try:
                    meta_check = self._parse_steal_meta(item) or {}
                    deadline_i = int(meta_check.get("deadline") or 0)
                    if deadline_i > 0 and int(current) >= deadline_i:
                        await self._maintenance_db("tg_mark_failed", mark_notification_failed, self.db_path, item_id, "cancelled", "steal_expired")
                        actions.append(f"cancelled:{item_id}")
                        continue
                except (TypeError, ValueError):
                    pass
            if self._blb_public_disabled(item, latest_rules):
                await self._maintenance_db("tg_mark_failed", mark_notification_failed, 
                    self.db_path, item_id, "cancelled", "below_lower_bound_public_disabled"
                )
                actions.append(f"cancelled:{item_id}")
                continue
            if kind in {"watch_alert", "broadcast:watch_alert"}:
                invalid_reason = self._watch_queue_invalid(item)
                if invalid_reason:
                    await self._maintenance_db("tg_mark_failed", mark_notification_failed, self.db_path, item_id, "cancelled", invalid_reason)
                    actions.append(f"cancelled:{item_id}")
                    logger.info("关注提醒复核未通过（队列 #%s，%s），已取消发送", item_id, invalid_reason)
                    continue
                if await self._consensus_invalid(item):
                    await self._maintenance_db("tg_mark_invalid", mark_notification_invalid, self.db_path, item_id)
                    actions.append(f"expired_invalid:{item_id}")
                    logger.info("关注提醒（队列 #%s）社区共识已失效/售罄，已放弃发送", item_id)
                    continue
            elif self._steal_kind(item):
                state = await self._steal_liveness_state(item, current, force_refresh=True)
                if state == "dead":
                    await self._maintenance_db("tg_mark_failed", mark_notification_failed, self.db_path, item_id, "cancelled", "steal_dead")
                    actions.append(f"cancelled:{item_id}")
                    logger.info("雷达任务（队列 #%s）发前强制验活为失效，已取消", item_id)
                    continue
                if state == "tech_error":
                    retry_count = int(item["retry_count"] or 0) + 1
                    delay = self._delay_for(retry_count)
                    if current + delay >= int(item["expires_at"]):
                        await self._maintenance_db("tg_mark_expired", mark_notification_expired, 
                            self.db_path, item_id, "steal_liveness_unavailable"
                        )
                        actions.append(f"expired:{item_id}")
                    else:
                        await self._maintenance_db("tg_mark_retry", mark_notification_retry, 
                            self.db_path, item_id, retry_count, current + delay,
                            last_error="steal_liveness_unavailable",
                        )
                        actions.append(f"retry:{item_id}:{delay}")
                    continue
                # Re-check latest rules/keywords after liveness before the actual send.
                invalid_after = self._steal_sync_invalid(item, self._latest_rules(), current)
                if invalid_after:
                    await self._maintenance_db("tg_mark_failed", mark_notification_failed, self.db_path, item_id, "cancelled", invalid_after)
                    actions.append(f"cancelled:{item_id}")
                    continue
            elif await self._abandon_if_delayed_invalid(item, current):
                await self._maintenance_db("tg_mark_invalid", mark_notification_invalid, self.db_path, item_id)
                actions.append(f"expired_invalid:{item_id}")
                logger.info("延迟通知（队列 #%s）社区共识已失效/售罄，已放弃发送", item_id)
                continue
            # Final pre-send state/expiry recheck after every async business check.
            # A lock during this read defers the claimed row without sending.
            now_send = _tg_now()
            if now_send >= int(item["expires_at"]):
                await self._maintenance_db("tg_mark_expired", mark_notification_expired, self.db_path, item_id, "expired")
                actions.append(f"expired:{item_id}")
                continue
            expected_version = _safe_int(item.get("version")) or 1
            expected_claimed_at = _safe_int(item.get("claimed_at")) or 0
            try:
                pre_reason = await self._sqlite_retry(
                    "tg_pre_send_state",
                    self._tg_row_state_reason_sync,
                    item_id,
                    expected_version,
                    expected_claimed_at,
                    now_send,
                    timeout=_SQLITE_SHORT_TIMEOUT,
                    budget=0.8,
                )
            except asyncio.CancelledError:
                raise
            except SQLiteLockDeferred:
                outcome = await self._defer_claimed_row(
                    "tg", item, "tg_state_busy",
                    expected_version, expected_claimed_at, delay=1,
                )
                actions.append(
                    f"retry:{item_id}:1" if outcome is True
                    else (f"deferred:{item_id}" if outcome == "deferred" else f"unconfirmed:{item_id}")
                )
                continue
            if pre_reason == "tg_expired" or (
                not pre_reason and _tg_now() >= int(item["expires_at"])
            ):
                await self._maintenance_db("tg_mark_expired", mark_notification_expired, self.db_path, item_id, "expired")
                actions.append(f"expired:{item_id}")
                continue
            if pre_reason:
                await self._maintenance_db(
                    "tg_mark_failed", mark_notification_failed,
                    self.db_path, item_id, "cancelled", pre_reason,
                )
                actions.append(f"cancelled:{item_id}")
                logger.info("通知队列发前状态已变更（队列 #%s，%s），已取消", item_id, pre_reason)
                continue
            markup = None
            raw_markup = item.get("reply_markup_json")
            if raw_markup:
                try:
                    parsed = json.loads(raw_markup)
                    if isinstance(parsed, dict):
                        markup = parsed
                except (TypeError, ValueError):
                    markup = None
            accepted_card_task = None
            try:
                if self.card_delivery is not None and item.get("card_id"):
                    deliver_fn = self.card_delivery.deliver
                    supports_hook = False
                    try:
                        sig = inspect.signature(deliver_fn)
                        supports_hook = any(
                            p.kind == inspect.Parameter.VAR_KEYWORD or p.name == "on_accepted"
                            for p in sig.parameters.values()
                        )
                    except (TypeError, ValueError):
                        supports_hook = False
                    accept_task_holder: dict[str, Any] = {}

                    def _accept_hook() -> None:
                        accept_task_holder["task"] = self._begin_confirmation(
                            "tg", item, current=current
                        )

                    if supports_hook:
                        raw_delivery = await deliver_fn(item, on_accepted=_accept_hook)
                    else:
                        raw_delivery = await deliver_fn(item)
                    accepted_card_task = accept_task_holder.get("task")
                    delivery = _delivery_dict(raw_delivery)
                elif callable(getattr(self.sender, "send_message_result", None)):
                    raw_delivery = await self.sender.send_message_result(
                        item["html_text"],
                        parse_mode="HTML",
                        reply_markup=markup,
                        disable_notification=False,
                        chat_id=int(item["chat_id"]),
                    )
                    delivery = _delivery_dict(raw_delivery)
                else:
                    ok = bool(await self.sender.send_message(
                        item["html_text"],
                        parse_mode="HTML",
                        reply_markup=markup,
                        disable_notification=False,
                        chat_id=int(item["chat_id"]),
                    ))
                    delivery = _delivery_dict(ok)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.warning("通知发送异常（队列 #%s）：%s", item_id, type(exc).__name__)
                delivery = {"ok": False, "status": "transient", "description": type(exc).__name__}
            if delivery["ok"]:
                confirmed = await self._confirm_tg_ack(
                    item, current, existing_task=accepted_card_task
                )
                if confirmed is True:
                    actions.append(f"sent:{item_id}")
                elif confirmed == "deferred":
                    logger.warning(
                        "通知已受理但 sent 确认仍待数据库补写（队列 #%s），仅后台确认不重发",
                        item_id,
                    )
                    actions.append(f"ack_pending:{item_id}")
                else:
                    logger.warning("通知送达确认版本/领取标记不匹配（队列 #%s），未写冷却", item_id)
                    actions.append(f"unconfirmed:{item_id}")
                continue
            status = str(delivery.get("status") or "transient")
            desc = str(delivery.get("description") or "")
            if status in {"permanent", "migrated"}:
                final_status = "migrated" if status == "migrated" else "failed_permanent"
                reason = ""
                if delivery.get("migrate_to_chat_id") is not None:
                    reason += f"migrated_to:{delivery.get('migrate_to_chat_id')};"
                if delivery.get("status_code"):
                    reason += f"http_{delivery.get('status_code')};"
                reason += desc or status
                res = await self._commit_outcome(
                    "tg", item,
                    op="tg_terminal",
                    fn=mark_notification_failed,
                    call_args=(self.db_path, item_id, final_status, reason[:1000]),
                    call_kwargs={
                        "expected_version": expected_version,
                        "expected_claimed_at": expected_claimed_at,
                    },
                    expected_version=expected_version,
                    expected_claimed_at=expected_claimed_at,
                    target_status=final_status,
                )
                if res is True:
                    if status == "migrated" and is_broadcast_queue_item(item):
                        await self._notify_owner_migration(item, delivery)
                    actions.append(f"{final_status}:{item_id}")
                    logger.warning("通知发送永久失败（队列 #%s，%s）：%s", item_id, final_status, desc[:120])
                else:
                    actions.append(f"unconfirmed:{item_id}")
                    logger.warning(
                        "通知永久结果待后台补写或领取条件已变更（队列 #%s，状态=%s，结果=%s）",
                        item_id, final_status, res,
                    )
                continue
            if status == "rate_limited":
                retry_after = max(1, int(_safe_int(delivery.get("retry_after")) or 60))
                next_retry = current + retry_after
                reason = f"rate_limited:{retry_after}s;{desc}"[:1000]
                if next_retry >= int(item["expires_at"]):
                    res = await self._commit_outcome(
                        "tg", item,
                        op="tg_terminal",
                        fn=mark_notification_expired,
                        call_args=(self.db_path, item_id, reason),
                        call_kwargs={
                            "expected_version": expected_version,
                            "expected_claimed_at": expected_claimed_at,
                        },
                        expected_version=expected_version,
                        expected_claimed_at=expected_claimed_at,
                        target_status="expired",
                    )
                    actions.append(f"expired:{item_id}" if res is True else f"unconfirmed:{item_id}")
                    logger.warning(
                        "Telegram 限流等待（%ds）超过队列 #%s 有效期，%s",
                        retry_after, item_id, "已终止" if res is True else "终止结果待补写/已失权",
                    )
                    continue
                new_retry_count = int(item["retry_count"] or 0) + 1
                res = await self._commit_outcome(
                    "tg", item,
                    op="tg_retry",
                    fn=mark_notification_retry,
                    call_args=(self.db_path, item_id, new_retry_count, next_retry),
                    call_kwargs={
                        "last_error": reason,
                        "expected_version": expected_version,
                        "expected_claimed_at": expected_claimed_at,
                    },
                    expected_version=expected_version,
                    expected_claimed_at=expected_claimed_at,
                    target_status="pending",
                    target_retry_count=new_retry_count,
                    target_next_retry_at=next_retry,
                )
                if res is True:
                    actions.append(f"retry:{item_id}:{retry_after}")
                    logger.warning(
                        "Telegram 限流（队列 #%s），严格遵守 Retry-After=%ds，最早 %d 后重试",
                        item_id, retry_after, next_retry,
                    )
                else:
                    actions.append(f"unconfirmed:{item_id}")
                    logger.warning(
                        "Telegram 限流结果待后台补写或领取条件已变更（队列 #%s，等待 %ds，结果=%s）",
                        item_id, retry_after, res,
                    )
                continue
            retry_count = int(item["retry_count"] or 0) + 1
            delay = self._delay_for(retry_count)
            reason = f"{status}:{desc}"[:1000]
            if current + delay >= int(item["expires_at"]):
                res = await self._commit_outcome(
                    "tg", item,
                    op="tg_terminal",
                    fn=mark_notification_expired,
                    call_args=(self.db_path, item_id, reason),
                    call_kwargs={
                        "expected_version": expected_version,
                        "expected_claimed_at": expected_claimed_at,
                    },
                    expected_version=expected_version,
                    expected_claimed_at=expected_claimed_at,
                    target_status="expired",
                )
                actions.append(f"expired:{item_id}" if res is True else f"unconfirmed:{item_id}")
                logger.warning(
                    "通知发送失败且重试将过期（队列 #%s），%s",
                    item_id, "已标记过期丢弃" if res is True else "过期结果待补写/已失权",
                )
                continue
            res = await self._commit_outcome(
                "tg", item,
                op="tg_retry",
                fn=mark_notification_retry,
                call_args=(self.db_path, item_id, retry_count, current + delay),
                call_kwargs={
                    "last_error": reason,
                    "expected_version": expected_version,
                    "expected_claimed_at": expected_claimed_at,
                },
                expected_version=expected_version,
                expected_claimed_at=expected_claimed_at,
                target_status="pending",
                target_retry_count=retry_count,
                target_next_retry_at=current + delay,
            )
            if res is True:
                actions.append(f"retry:{item_id}:{delay}")
                logger.warning(
                    "通知发送失败（队列 #%s，第 %d 次），%d 秒后重试（过期即丢弃）",
                    item_id, retry_count, delay,
                )
            else:
                actions.append(f"unconfirmed:{item_id}")
                logger.warning(
                    "通知失败重试结果待后台补写或领取条件已变更（队列 #%s，第 %d 次，结果=%s）",
                    item_id, retry_count, res,
                )
        return actions

    # ------------------------------------------------------------------
    # v1.1.17 WeCom V2 cover decision pipeline (bounded, fail-safe)
    # ------------------------------------------------------------------
    def _cover_now(self) -> float:
        return float(self._cover_clock())

    def _cover_wall_now(self) -> int:
        override = getattr(self, "_wall_override", None)
        if override is not None:
            fn = override.get()
            if fn is not None:
                try:
                    return int(fn())
                except Exception:
                    pass
        return int(self._cover_wall_clock())

    def _cover_rules_info(self) -> dict[str, Any] | None:
        rules = self._latest_rules()
        if rules is None:
            return None
        if not hasattr(rules, "wecom_cover_mode") and hasattr(rules, "rules"):
            rules = getattr(rules, "rules")
        mode = str(getattr(rules, "wecom_cover_mode", "off") or "off").strip().lower()
        if mode not in {"off", "poster_v2"}:
            mode = "off"
        daily = getattr(rules, "wecom_cover_daily_cap", 200)
        monthly = getattr(rules, "wecom_cover_monthly_cap", 2600)
        if isinstance(daily, bool) or not isinstance(daily, int) or daily < 0:
            daily = 0
        if isinstance(monthly, bool) or not isinstance(monthly, int) or monthly < 0:
            monthly = 0
        return {"mode": mode, "daily_cap": int(daily), "monthly_cap": int(monthly)}

    def _cover_fetch_row_sync(self, item_id: int) -> Any:
        try:
            with closing(connect(self.db_path, timeout=0.25)) as conn:
                row = conn.execute(
                    "SELECT id, status, COALESCE(version, 1) AS version, claimed_at, "
                    "expires_at, event_id, card_id, kind, reply_markup_json "
                    "FROM notify_queue WHERE id = ?",
                    (int(item_id),),
                ).fetchone()
            return dict(row) if row is not None else None
        except Exception as exc:
            if is_sqlite_lock_error(exc):
                raise
            return _COVER_ROW_ERROR

    def _event_image_access_sync(
        self, item: dict[str, Any], meta: dict[str, Any]
    ) -> str | None:
        """Recover raw-event image provenance for backlog/restart policy checks.

        ``None`` means no recoverable raw event exists (compatibility for synthetic
        legacy queue rows); otherwise returns upload/direct/blocked.  Lock-busy
        database errors propagate so the caller can defer without a policy cancel.
        """
        event_id = item.get("event_id")
        picurl = str(meta.get("picurl") or "")
        if event_id is None:
            return "blocked" if _picurl_has_explicit_risk(picurl) else None
        card_id = item.get("card_id")
        try:
            with closing(connect(self.db_path, timeout=0.25)) as conn:
                ev = conn.execute(
                    "SELECT raw_payload FROM event_log WHERE id = ?", (int(event_id),)
                ).fetchone()
                if ev is None:
                    return "blocked" if _picurl_has_explicit_risk(picurl) else None
                raw_payload = str(ev["raw_payload"] or "")
                snap = None
                if card_id is not None:
                    snap = conn.execute(
                        "SELECT main_image_url FROM card_snapshots "
                        "WHERE event_id = ? AND card_id = ? ORDER BY rowid DESC LIMIT 1",
                        (int(event_id), str(card_id)),
                    ).fetchone()
                snap_url = str(snap["main_image_url"] or "") if snap is not None else ""
        except Exception as exc:
            if is_sqlite_lock_error(exc):
                raise
            raise
        if not raw_payload.strip():
            return "blocked"
        try:
            from app.adapters.xianbao import parse_xianbao_payload, resolve_image_access
            from app.media_fetcher import _is_official_preferred_image_host
            from app.payload_parse import parse_webhook_payload
            from app.wecom import wecom_webhook_direct_image_allowed

            payload = parse_webhook_payload(raw_payload, None)
            deal = parse_xianbao_payload(payload, raw_text=raw_payload)
        except Exception:
            return "blocked"
        prov = getattr(deal, "image_provenance", {}) or {}
        try:
            host = (urlsplit(picurl).hostname or "").rstrip(".").lower()
        except Exception:
            return "blocked"
        hosted = host in {"wework.qpic.cn", "p.qpic.cn"}
        if bool(prov.get("suspicious")):
            return "blocked"
        access = resolve_image_access(prov, picurl)
        if access in {"upload", "direct", "blocked"}:
            # Explicit per-candidate policy (including tutorial/conflict/generic
            # blocked) is final; never borrow another snapshot/candidate's access.
            return access
        if hosted:
            # A fully verified fixed hosted image from a non-suspicious raw event
            # remains eligible for retry; it is never re-uploaded here.
            return "upload"
        # Independent trusted article main image (e.g. SMZDM) is accepted only
        # when the queued URL equals the current event+card snapshot, or equals
        # the validated one-layer Sogou proxy unwrap of that snapshot URL.
        if snap_url and picurl and _is_official_preferred_image_host(host):
            if picurl == snap_url:
                return "upload"
            try:
                from app.wecom import unwrap_trusted_wecom_image_url

                unwrapped_snap = unwrap_trusted_wecom_image_url(snap_url)
            except Exception:
                unwrapped_snap = None
            if unwrapped_snap and unwrapped_snap == picurl:
                return "upload"
        raw_candidates = 0
        try:
            raw_candidates = int(prov.get("raw_candidates") or 0)
        except (TypeError, ValueError):
            raw_candidates = 0
        if raw_candidates == 0:
            # Old rows with no candidate evidence: keep only verified legal direct
            # links (hosted fixed handled above); never grant permanent upload.
            if wecom_webhook_direct_image_allowed(picurl):
                return "direct"
            return "blocked"
        return "blocked"

    def _cover_degrade(self, reason: str) -> None:
        mapping = {
            "cover_mode_off": "mode_off",
            "cover_spec_invalid": "spec_invalid",
            "cover_no_bytes": "no_bytes",
            "cover_rules_unavailable": "rules_unavailable",
            "cover_circuit_open": "circuit_open",
            "cover_busy": "busy",
            "cover_budget": "budget",
            "cover_encode_failed": "encode_failed",
            "cover_image_invalid": "image_invalid",
            "cover_quota_zero": "quota_zero",
            "cover_quota_exhausted": "quota_exhausted",
            "cover_upload_failed": "upload_failed",
            "cover_upload_rate_limited": "upload_rate_limited",
            "cover_upload_ambiguous": "upload_ambiguous",
            "cover_cache_invalid": "cache_invalid",
            "cover_db_error": "db_error",
            "cover_business": "business_cancelled",
            "cover_state_changed": "state_changed",
        }
        self._cover_runtime.record_degrade(mapping.get(str(reason or ""), "other"))

    async def _cover_check_state(
        self,
        item: dict[str, Any],
        *,
        expected_version: int,
        expected_claimed_at: int,
        meta: dict[str, Any],
        expected_raw: str | None = None,
        active_scope: list[str] | None = None,
        active_parties_scope: list[str] | None = None,
    ) -> dict[str, Any]:
        try:
            row = await self._sqlite_call(self._cover_fetch_row_sync, int(item["id"]))
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            if is_sqlite_lock_error(exc):
                wall_now = self._cover_wall_now()
                return {"reason": "__sqlite_busy__", "busy": True, "row": None, "active": [], "active_parties": [], "now": wall_now}
            row = _COVER_ROW_ERROR
        # Time is re-read AFTER the asynchronous DB read (and any lock wait).
        wall_now = self._cover_wall_now()
        if row is _COVER_ROW_ERROR:
            return {"reason": "cover_db_error", "row": None, "active": [], "active_parties": [], "now": wall_now}
        if row is None:
            return {"reason": "wecom_state_changed", "row": None, "active": [], "active_parties": [], "now": wall_now}
        try:
            row_version = int(row.get("version") or 1)
            row_claimed = int(row.get("claimed_at") or 0)
            row_expires = int(row.get("expires_at") or 0)
        except (TypeError, ValueError):
            return {"reason": "wecom_state_changed", "row": row, "active": [], "active_parties": [], "now": wall_now}
        if (
            str(row.get("status") or "") != "sending"
            or row_version != int(expected_version)
            or row_claimed != int(expected_claimed_at)
            or row.get("event_id") != item.get("event_id")
            or row.get("card_id") != item.get("card_id")
            or str(row.get("kind") or "").strip().lower()
            != str(item.get("kind") or "").strip().lower()
        ):
            return {"reason": "wecom_state_changed", "row": row, "active": [], "active_parties": [], "now": wall_now}
        if expected_raw is not None and str(row.get("reply_markup_json") or "") != str(expected_raw):
            return {"reason": "wecom_state_changed", "row": row, "active": [], "active_parties": [], "now": wall_now}
        if row_expires <= wall_now:
            return {"reason": "wecom_expired", "row": row, "active": [], "active_parties": [], "now": wall_now}
        cfg = self.wecom_settings
        if cfg is None or not wecom_allowed_to_send(cfg, self.wecom_client):
            reason_biz = (
                "wecom_dry_run"
                if cfg is not None and bool(getattr(cfg, "dry_run", True))
                else "wecom_disabled"
            )
            return {"reason": reason_biz, "row": row, "active": [], "active_parties": [], "now": wall_now}
        binding = wecom_binding_fingerprint(
            getattr(cfg, "wecom_corp_id", ""), getattr(cfg, "wecom_agent_id", None)
        )
        if str(meta.get("binding") or "") != binding:
            return {"reason": "wecom_binding_changed", "row": row, "active": [], "active_parties": [], "now": wall_now}
        active = intersect_recipients(
            meta.get("to_users"), tuple(getattr(cfg, "wecom_to_users", ()) or ())
        )
        if active_scope is not None:
            # Never expand a previously returned smaller scope.
            active = intersect_recipients(active_scope, active)
        active_parties = intersect_parties(
            meta.get("to_parties"), tuple(getattr(cfg, "wecom_to_parties", ()) or ())
        )
        if active_parties_scope is not None:
            active_parties = intersect_parties(active_parties_scope, active_parties)
        if not active and not active_parties:
            return {"reason": "wecom_recipients_removed", "row": row, "active": [], "active_parties": [], "now": wall_now}
        return {
            "reason": None,
            "row": row,
            "active": active,
            "active_parties": active_parties,
            "now": wall_now,
        }

    async def _cover_terminalize(
        self,
        item: dict[str, Any],
        reason: str,
        expected_version: int,
        expected_claimed_at: int,
    ) -> str:
        safe = self._safe_wecom_reason(reason, "wecom_state_changed")
        status = "expired" if safe == "wecom_expired" else "cancelled"
        try:
            confirmed = await self._maintenance_db(
                "wecom_terminal",
                mark_wecom_notification_terminal,
                self.db_path,
                int(item["id"]),
                status,
                safe,
                expected_version=expected_version,
                expected_claimed_at=expected_claimed_at,
                default=False,
            )
        except asyncio.CancelledError:
            raise
        except Exception:
            confirmed = False
        if confirmed:
            return (
                f"wecom_expired:{int(item['id'])}"
                if status == "expired"
                else f"wecom_cancelled:{int(item['id'])}"
            )
        return f"wecom_unconfirmed:{int(item['id'])}"

    async def _cover_schedule_retry(
        self,
        item: dict[str, Any],
        reason: str,
        expected_version: int,
        expected_claimed_at: int,
    ) -> str:
        safe = self._safe_wecom_reason(reason, "wecom_cover_decision_unconfirmed")
        new_retry = int(item.get("retry_count") or 0) + 1
        delay = self._wecom_delay_for(new_retry)
        now_wall = self._cover_wall_now()
        next_retry = now_wall + delay
        try:
            if next_retry >= int(item.get("expires_at") or 0):
                confirmed = await self._maintenance_db(
                    "wecom_terminal",
                    mark_wecom_notification_terminal,
                    self.db_path,
                    int(item["id"]),
                    "expired",
                    safe,
                    expected_version=expected_version,
                    expected_claimed_at=expected_claimed_at,
                    default=False,
                )
                return (
                    f"wecom_expired:{int(item['id'])}"
                    if confirmed else f"wecom_unconfirmed:{int(item['id'])}"
                )
            updated = await self._maintenance_db(
                "wecom_retry",
                mark_wecom_notification_retry,
                self.db_path,
                int(item["id"]),
                new_retry,
                next_retry,
                expected_version=expected_version,
                expected_claimed_at=expected_claimed_at,
                last_error=safe,
                default=False,
            )
            return (
                f"wecom_retry:{int(item['id'])}:{delay}"
                if updated else f"wecom_unconfirmed:{int(item['id'])}"
            )
        except asyncio.CancelledError:
            raise
        except Exception:
            return f"wecom_unconfirmed:{int(item['id'])}"

    async def _cover_apply_decision(
        self,
        item: dict[str, Any],
        *,
        expected_version: int,
        expected_claimed_at: int,
        expected_binding: str,
        original_meta: dict[str, Any],
        original_raw: str,
        chosen_picurl: str,
        hosted: bool,
        active_scope: list[str] | None = None,
        active_parties_scope: list[str] | None = None,
    ) -> dict[str, Any]:
        pre_state = await self._cover_check_state(
            item,
            expected_version=expected_version,
            expected_claimed_at=expected_claimed_at,
            meta=original_meta,
            expected_raw=original_raw,
            active_scope=active_scope,
            active_parties_scope=active_parties_scope,
        )
        if pre_state.get("reason"):
            pre_reason = str(pre_state["reason"])
            if pre_reason == "__sqlite_busy__":
                return {"ok": False, "deferred_busy": True}
            if pre_reason.startswith("wecom_"):
                return {"ok": False, "business_reason": pre_reason}
            return {"ok": False, "retry_reason": "wecom_cover_decision_unconfirmed"}
        # Retain the scope returned by the pre-check; later config changes can
        # only shrink this set, never switch to a different recipient.
        pre_active = list(pre_state.get("active") or [])
        pre_active_parties = list(pre_state.get("active_parties") or [])
        if not pre_active and not pre_active_parties:
            return {"ok": False, "business_reason": "wecom_recipients_removed"}
        try:
            built = build_wecom_decided_markup(
                original_raw, chosen_picurl, hosted=bool(hosted)
            )
        except Exception:
            built = None
        if built is None:
            return {"ok": False, "retry_reason": "wecom_cover_decision_unconfirmed"}
        expected_markup, expected_meta = built
        wall_now = self._cover_wall_now()
        try:
            fin = await self._sqlite_retry(
                "wecom_finalize",
                finalize_wecom_cover_decision,
                self.db_path,
                queue_id=int(item["id"]),
                version=int(expected_version),
                claimed_at=int(expected_claimed_at),
                event_id=item.get("event_id"),
                card_id=item.get("card_id"),
                expires_at=int(item.get("expires_at") or 0),
                now=wall_now,
                kind=str(item.get("kind") or "").strip().lower(),
                expected_reply_markup_json=original_raw,
                new_picurl=chosen_picurl,
                hosted=bool(hosted),
                timeout=_SQLITE_SHORT_TIMEOUT,
                budget=0.8,
            )
        except asyncio.CancelledError:
            raise
        except SQLiteLockDeferred:
            return {"ok": False, "deferred_busy": True}
        except Exception:
            fin = {"status": "error"}
        if not isinstance(fin, dict):
            fin = {"status": "error"}
        try:
            row = await self._sqlite_call(self._cover_fetch_row_sync, int(item["id"]))
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            if is_sqlite_lock_error(exc):
                return {"ok": False, "deferred_busy": True}
            row = _COVER_ROW_ERROR
        if row is _COVER_ROW_ERROR or row is None:
            return {"ok": False, "retry_reason": "wecom_cover_decision_unconfirmed"}
        wall_after = self._cover_wall_now()
        try:
            identity_ok = (
                str(row.get("status") or "") == "sending"
                and int(row.get("version") or 1) == int(expected_version)
                and int(row.get("claimed_at") or 0) == int(expected_claimed_at)
                and row.get("event_id") == item.get("event_id")
                and row.get("card_id") == item.get("card_id")
                and str(row.get("kind") or "").strip().lower()
                == str(item.get("kind") or "").strip().lower()
                and int(row.get("expires_at") or 0) == int(item.get("expires_at") or 0)
                and int(row.get("expires_at") or 0) > wall_after
            )
        except (TypeError, ValueError):
            identity_ok = False
        if not identity_ok:
            return {"ok": False, "retry_reason": "wecom_cover_decision_unconfirmed"}
        read_markup = str(row.get("reply_markup_json") or "")
        envelope = parse_wecom_queue_envelope(read_markup)
        if (
            read_markup == expected_markup
            and envelope is not None
            and envelope.get("decided")
            and not envelope.get("spec_present")
        ):
            meta_r = dict(envelope.get("meta") or {})
            same = (
                meta_r.get("version") == original_meta.get("version")
                and meta_r.get("msgtype") == original_meta.get("msgtype")
                and meta_r.get("title") == original_meta.get("title")
                and meta_r.get("description") == original_meta.get("description")
                and meta_r.get("url") == original_meta.get("url")
                and meta_r.get("to_users") == original_meta.get("to_users")
                and meta_r.get("to_parties") == original_meta.get("to_parties")
                and meta_r.get("binding") == original_meta.get("binding")
            )
            pic = str(meta_r.get("picurl") or "")
            if hosted:
                valid_pic = validate_hosted_wecom_cover_url(pic)
            else:
                valid_pic = (
                    validate_wecom_url(pic)
                    if pic == str(original_meta.get("picurl") or "")
                    else None
                )
            if (
                same
                and valid_pic
                and str(meta_r.get("binding") or "") == str(expected_binding or "")
                and pic == str(expected_meta.get("picurl") or "")
            ):
                cfg = self.wecom_settings
                active = (
                    intersect_recipients(
                        meta_r.get("to_users"),
                        tuple(getattr(cfg, "wecom_to_users", ()) or ()),
                    )
                    if cfg is not None else []
                )
                active_parties = (
                    intersect_parties(
                        meta_r.get("to_parties"),
                        tuple(getattr(cfg, "wecom_to_parties", ()) or ()),
                    )
                    if cfg is not None else []
                )
                active = intersect_recipients(pre_active, active)
                active_parties = intersect_parties(pre_active_parties, active_parties)
                if active_scope is not None:
                    active = intersect_recipients(active, active_scope)
                if active_parties_scope is not None:
                    active_parties = intersect_parties(active_parties, active_parties_scope)
                if not active and not active_parties:
                    return {"ok": False, "business_reason": "wecom_recipients_removed"}
                return {
                    "ok": True,
                    "markup": read_markup,
                    "meta": meta_r,
                    "active": active,
                    "active_parties": active_parties,
                }
        if read_markup == original_raw or str(fin.get("status") or "") in {
            "error", "invalid", "not_matched"
        }:
            return {"ok": False, "retry_reason": "wecom_cover_decision_unconfirmed"}
        return {"ok": False, "retry_reason": "wecom_cover_decision_conflict"}

    async def _handle_cover_for_item(
        self,
        item: dict[str, Any],
        *,
        kind: str,
        meta: dict[str, Any],
        expected_version: int,
        expected_claimed_at: int,
        round_deadline: float,
        image_access: str | None = None,
        active_scope: list[str] | None = None,
        active_parties_scope: list[str] | None = None,
    ) -> dict[str, Any] | None:
        raw_markup = item.get("reply_markup_json")
        envelope = parse_wecom_queue_envelope(raw_markup)
        if envelope is None:
            return None
        if envelope.get("decided"):
            pic = str(meta.get("picurl") or "")
            try:
                host = (urlsplit(pic).hostname or "").lower()
            except Exception:
                host = ""
            if host in {"wework.qpic.cn", "p.qpic.cn"}:
                valid_fixed = validate_hosted_wecom_cover_url(pic)
            else:
                valid_fixed = validate_wecom_url(pic)
            if not valid_fixed:
                action = await self._cover_terminalize(
                    item, "wecom_invalid_payload", expected_version, expected_claimed_at
                )
                return {"mode": "done", "action": action}
            return None
        if not envelope.get("spec_present"):
            return None
        if kind not in WECOM_PRODUCT_QUEUE_KINDS or meta.get("msgtype") != "news":
            return None
        if kind == "wecom:spec_warning" and self._is_blb_card_id(item.get("card_id")):
            return None

        runtime = self._cover_runtime
        expected_binding = str(meta.get("binding") or "")
        original_meta = dict(meta)
        original_raw = str(raw_markup or "")
        original_picurl = str(meta.get("picurl") or "")
        spec = envelope.get("spec")
        item_deadline = min(
            float(round_deadline), self._cover_now() + self._cover_item_budget_seconds
        )
        scope: list[str] | None = list(active_scope) if active_scope is not None else None
        party_scope: list[str] | None = (
            list(active_parties_scope) if active_parties_scope is not None else None
        )
        key_tuple: tuple[Any, ...] | None = None
        image_bytes: bytes | None = None

        def _sync_scope(state_result: dict[str, Any]) -> None:
            nonlocal scope, party_scope
            if scope is not None and isinstance(state_result.get("active"), list):
                scope = list(state_result["active"])
            if party_scope is not None and isinstance(
                state_result.get("active_parties"), list
            ):
                party_scope = list(state_result["active_parties"])

        def _requeue_bytes() -> None:
            if key_tuple is not None and image_bytes is not None:
                try:
                    self.pending_cover_bytes.put(key_tuple, image_bytes)
                except Exception:
                    pass

        async def _defer_cover_busy(reason: str = "wecom_cover_state_busy") -> dict[str, Any]:
            _requeue_bytes()
            outcome = await self._defer_claimed_row(
                "wecom", item, reason, expected_version, expected_claimed_at, delay=1
            )
            if outcome is True:
                return {"mode": "done", "action": f"wecom_retry:{int(item['id'])}:1"}
            if outcome == "deferred":
                return {"mode": "done", "action": f"wecom_deferred:{int(item['id'])}"}
            return {"mode": "done", "action": f"wecom_unconfirmed:{int(item['id'])}"}

        async def _finish(dec_result: dict[str, Any]) -> dict[str, Any]:
            if dec_result.get("deferred_busy"):
                self._cover_degrade("cover_db_error")
                return await _defer_cover_busy()
            if dec_result.get("ok"):
                return {
                    "mode": "send",
                    "meta": dec_result["meta"],
                    "active": dec_result["active"],
                    "active_parties": list(dec_result.get("active_parties") or []),
                    "markup": dec_result["markup"],
                }
            if dec_result.get("retry_reason"):
                action = await self._cover_schedule_retry(
                    item,
                    str(dec_result["retry_reason"]),
                    expected_version,
                    expected_claimed_at,
                )
                return {"mode": "done", "action": action}
            if dec_result.get("business_reason"):
                self._cover_degrade("cover_business")
                action = await self._cover_terminalize(
                    item,
                    str(dec_result["business_reason"]),
                    expected_version,
                    expected_claimed_at,
                )
                return {"mode": "done", "action": action}
            action = await self._cover_schedule_retry(
                item, "wecom_cover_decision_unconfirmed", expected_version, expected_claimed_at
            )
            return {"mode": "done", "action": action}

        async def _fallback_original(reason: str) -> dict[str, Any]:
            self._cover_degrade(reason)
            dec_result = await self._cover_apply_decision(
                item,
                expected_version=expected_version,
                expected_claimed_at=expected_claimed_at,
                expected_binding=expected_binding,
                original_meta=original_meta,
                original_raw=original_raw,
                chosen_picurl=original_picurl,
                hosted=False,
                active_scope=scope,
                active_parties_scope=party_scope,
            )
            return await _finish(dec_result)

        async def _business_result(reason: str) -> dict[str, Any]:
            runtime.record_degrade("business_cancelled")
            action = await self._cover_terminalize(
                item, reason, expected_version, expected_claimed_at
            )
            return {"mode": "done", "action": action}

        if image_access == "direct":
            # Legacy single-image direct eligibility never grants permanent upload.
            try:
                self.pending_cover_bytes.take(
                    (
                        int(item["id"]),
                        int(expected_version),
                        item.get("event_id"),
                        str(item.get("card_id")),
                        original_picurl,
                    )
                )
            except Exception:
                pass
            return await _fallback_original("cover_spec_invalid")
        if spec is None:
            return await _fallback_original("cover_spec_invalid")
        if not bool(getattr(self.wecom_settings, "enable_photo_cards", False)):
            return await _fallback_original("cover_mode_off")

        rules_info = self._cover_rules_info()
        if rules_info is None:
            return await _fallback_original("cover_rules_unavailable")
        if rules_info["mode"] != "poster_v2":
            try:
                self.pending_cover_bytes.take(
                    (
                        int(item["id"]),
                        int(expected_version),
                        item.get("event_id"),
                        str(item.get("card_id")),
                        original_picurl,
                    )
                )
            except Exception:
                pass
            return await _fallback_original("cover_mode_off")

        key_tuple = (
            int(item["id"]),
            int(expected_version),
            item.get("event_id"),
            str(item.get("card_id")),
            original_picurl,
        )
        try:
            image_bytes = self.pending_cover_bytes.take(key_tuple)
        except Exception:
            image_bytes = None
        if not isinstance(image_bytes, (bytes, bytearray)) or not image_bytes:
            return await _fallback_original("cover_no_bytes")
        image_bytes = bytes(image_bytes)
        try:
            cache_key = poster_cache_key(
                binding=expected_binding,
                provider="wecom_upload_image",
                image_bytes=image_bytes,
                spec=spec,
            )
        except Exception:
            # Before any decision is fixed, an unexpected cache-key failure keeps
            # the bytes available for the later retry; no stale send may occur.
            try:
                self.pending_cover_bytes.put(key_tuple, image_bytes)
            except Exception:
                pass
            raise
        if not cache_key:
            return await _fallback_original("cover_spec_invalid")

        cached = None
        try:
            cached = self.wecom_cover_cache.get(cache_key)
        except Exception:
            cached = None
        if cached:
            try:
                runtime.record_cache_hit()
            except Exception:
                pass
            dec_result = await self._cover_apply_decision(
                item,
                expected_version=expected_version,
                expected_claimed_at=expected_claimed_at,
                expected_binding=expected_binding,
                original_meta=original_meta,
                original_raw=original_raw,
                chosen_picurl=cached,
                hosted=True,
                active_scope=scope,
                active_parties_scope=party_scope,
            )
            return await _finish(dec_result)

        if runtime.circuit_open():
            return await _fallback_original("cover_circuit_open")
        if rules_info["daily_cap"] <= 0 or rules_info["monthly_cap"] <= 0:
            return await _fallback_original("cover_quota_zero")
        if item_deadline - self._cover_now() <= 0:
            return await _fallback_original("cover_budget")

        # Single-flight per cache key inside this dispatcher event loop.
        loop = asyncio.get_running_loop()
        inflight = self._cover_inflight.get(cache_key)
        if inflight is not None and inflight[0] is loop and not inflight[1].done():
            existing_future = inflight[1]
            remaining = item_deadline - self._cover_now()
            if remaining <= 0:
                return await _fallback_original("cover_budget")
            try:
                result_flag = await asyncio.wait_for(
                    asyncio.shield(existing_future), timeout=remaining
                )
            except asyncio.TimeoutError:
                return await _fallback_original("cover_budget")
            except asyncio.CancelledError:
                raise
            except Exception:
                result_flag = False
            if not result_flag:
                return await _fallback_original("cover_busy")
            info_now = self._cover_rules_info()
            if info_now is None:
                return await _fallback_original("cover_rules_unavailable")
            if info_now["mode"] != "poster_v2":
                return await _fallback_original("cover_mode_off")
            try:
                cached_after = self.wecom_cover_cache.get(cache_key)
            except Exception:
                cached_after = None
            if not cached_after:
                return await _fallback_original("cover_busy")
            try:
                runtime.record_cache_hit()
            except Exception:
                pass
            dec_result = await self._cover_apply_decision(
                item,
                expected_version=expected_version,
                expected_claimed_at=expected_claimed_at,
                expected_binding=expected_binding,
                original_meta=original_meta,
                original_raw=original_raw,
                chosen_picurl=cached_after,
                hosted=True,
                active_scope=scope,
                active_parties_scope=party_scope,
            )
            return await _finish(dec_result)

        owner_future = loop.create_future()
        self._cover_inflight[cache_key] = (loop, owner_future)

        def _resolve_owner(value: bool) -> None:
            if not owner_future.done():
                try:
                    owner_future.set_result(bool(value))
                except Exception:
                    pass

        try:
            enc_timeout = max(0.0, item_deadline - self._cover_now())
            if enc_timeout <= 0:
                _resolve_owner(False)
                return await _fallback_original("cover_budget")
            enc_status, poster_bytes = await runtime.encode(
                spec, image_bytes, timeout=enc_timeout
            )
            if enc_status != "ok" or not isinstance(poster_bytes, (bytes, bytearray)) or not poster_bytes:
                _resolve_owner(False)
                if enc_status == "busy":
                    return await _fallback_original("cover_busy")
                if enc_status == "timeout":
                    return await _fallback_original("cover_budget")
                if enc_status == "invalid":
                    return await _fallback_original("cover_image_invalid")
                return await _fallback_original("cover_encode_failed")
            poster_bytes = bytes(poster_bytes)

            state = await self._cover_check_state(
                item,
                expected_version=expected_version,
                expected_claimed_at=expected_claimed_at,
                meta=original_meta,
                expected_raw=original_raw,
                active_scope=scope,
                active_parties_scope=party_scope,
            )
            _sync_scope(state)
            if state.get("busy") or state.get("reason") == "__sqlite_busy__":
                _resolve_owner(False)
                return await _defer_cover_busy()
            if state.get("reason"):
                reason_state = str(state["reason"])
                _resolve_owner(False)
                if reason_state.startswith("wecom_"):
                    return await _business_result(reason_state)
                return await _fallback_original(reason_state)
            info_pre = self._cover_rules_info()
            if info_pre is None:
                _resolve_owner(False)
                return await _fallback_original("cover_rules_unavailable")
            if info_pre["mode"] != "poster_v2":
                _resolve_owner(False)
                return await _fallback_original("cover_mode_off")
            if info_pre["daily_cap"] <= 0 or info_pre["monthly_cap"] <= 0:
                _resolve_owner(False)
                return await _fallback_original("cover_quota_zero")
            if item_deadline - self._cover_now() <= 0:
                _resolve_owner(False)
                return await _fallback_original("cover_budget")

            upload_fn = getattr(self.wecom_client, "upload_image", None)
            if not callable(upload_fn):
                _resolve_owner(False)
                return await _fallback_original("cover_upload_failed")

            cfg = self.wecom_settings
            corp_fp = wecom_corp_fingerprint(getattr(cfg, "wecom_corp_id", ""))

            async def _cover_pre_post_upload() -> str | None:
                nonlocal scope
                st = await self._cover_check_state(
                    item,
                    expected_version=expected_version,
                    expected_claimed_at=expected_claimed_at,
                    meta=original_meta,
                    expected_raw=original_raw,
                    active_scope=scope,
                    active_parties_scope=party_scope,
                )
                if st.get("busy"):
                    return "wecom_cover_state_busy"
                _sync_scope(st)
                if st.get("reason"):
                    return str(st["reason"])
                info_now = self._cover_rules_info()
                if info_now is None:
                    return "cover_rules_unavailable"
                if info_now["mode"] != "poster_v2":
                    return "cover_mode_off"
                if info_now["daily_cap"] <= 0 or info_now["monthly_cap"] <= 0:
                    return "cover_quota_zero"
                if item_deadline - self._cover_now() <= 0:
                    return "cover_budget"
                wall_now = self._cover_wall_now()
                try:
                    quota_res = await self._sqlite_retry(
                        "wecom_quota_reserve",
                        reserve_wecom_cover_quota,
                        self.db_path,
                        corp_fingerprint=corp_fp,
                        now=wall_now,
                        daily_cap=info_now["daily_cap"],
                        monthly_cap=info_now["monthly_cap"],
                        timeout=_SQLITE_SHORT_TIMEOUT,
                        budget=max(0.05, min(1.0, item_deadline - self._cover_now())),
                    )
                except asyncio.CancelledError:
                    raise
                except SQLiteLockDeferred:
                    return "wecom_cover_state_busy"
                except Exception:
                    return "cover_db_error"
                if not isinstance(quota_res, dict) or not quota_res.get("reserved"):
                    reason_q = str((quota_res or {}).get("reason") if isinstance(quota_res, dict) else "error")
                    if reason_q in {
                        "daily_cap_exceeded", "monthly_cap_exceeded",
                        "quota_zero", "invalid_cap",
                    }:
                        return "cover_quota_exhausted"
                    return "cover_db_error"
                reserved_day = str(quota_res.get("day") or "")
                reserved_month = str(quota_res.get("month") or "")
                expected_daily = quota_res.get("daily_used")
                expected_monthly = quota_res.get("monthly_used")
                if (
                    not reserved_day or not reserved_month
                    or isinstance(expected_daily, bool) or not isinstance(expected_daily, int)
                    or isinstance(expected_monthly, bool) or not isinstance(expected_monthly, int)
                    or expected_daily <= 0 or expected_monthly <= 0
                ):
                    return "cover_db_error"
                wall_final = self._cover_wall_now()
                try:
                    usage_final = await self._sqlite_retry(
                        "wecom_quota_usage",
                        get_wecom_cover_quota_usage,
                        self.db_path,
                        corp_fingerprint=corp_fp,
                        now=wall_final,
                        timeout=_SQLITE_SHORT_TIMEOUT,
                        budget=max(0.05, min(1.0, item_deadline - self._cover_now())),
                    )
                except asyncio.CancelledError:
                    raise
                except SQLiteLockDeferred:
                    return "wecom_cover_state_busy"
                except Exception:
                    return "cover_db_error"
                # Final async state check; after this return no more awaits occur
                # before the client's actual multipart POST.
                state_final = await self._cover_check_state(
                    item,
                    expected_version=expected_version,
                    expected_claimed_at=expected_claimed_at,
                    meta=original_meta,
                    expected_raw=original_raw,
                    active_scope=scope,
                    active_parties_scope=party_scope,
                )
                if state_final.get("busy"):
                    return "wecom_cover_state_busy"
                _sync_scope(state_final)
                if state_final.get("reason"):
                    return str(state_final["reason"])
                info_final = self._cover_rules_info()
                if info_final is None:
                    return "cover_rules_unavailable"
                if info_final["mode"] != "poster_v2":
                    return "cover_mode_off"
                if info_final["daily_cap"] <= 0 or info_final["monthly_cap"] <= 0:
                    return "cover_quota_zero"
                if not usage_final.get("quota_known"):
                    return "cover_db_error"
                daily_used = usage_final.get("daily_used")
                monthly_used = usage_final.get("monthly_used")
                if (
                    isinstance(daily_used, bool) or not isinstance(daily_used, int)
                    or isinstance(monthly_used, bool) or not isinstance(monthly_used, int)
                ):
                    return "cover_db_error"
                now_wall = self._cover_wall_now()
                today = _beijing_day_str(now_wall)
                month = today[:7]
                if (
                    reserved_day != today or reserved_month != month
                    or str(usage_final.get("day") or "") != today
                    or str(usage_final.get("month") or "") != month
                ):
                    return "cover_quota_exhausted"
                # The reservation result is authoritative for this attempt:
                # concurrent increases are allowed, but a missing/decreased row or
                # a lowered cap is never treated as a valid reservation.
                if (
                    daily_used < expected_daily
                    or monthly_used < expected_monthly
                    or daily_used > info_final["daily_cap"]
                    or monthly_used > info_final["monthly_cap"]
                ):
                    return "cover_quota_exhausted"
                if item_deadline - self._cover_now() <= 0:
                    # Reservation is conservative and never refunded if the budget
                    # expires before the actual POST.
                    return "cover_budget"
                return None

            upload_kwargs: dict[str, Any] = {"pre_post_check": _cover_pre_post_upload}
            try:
                sig = inspect.signature(upload_fn)
                accepts_kwargs = any(
                    p.kind == inspect.Parameter.VAR_KEYWORD
                    for p in sig.parameters.values()
                )
                if accepts_kwargs or "deadline" in sig.parameters:
                    upload_kwargs["deadline"] = item_deadline
            except (TypeError, ValueError):
                upload_kwargs["deadline"] = item_deadline
            upload_remaining = item_deadline - self._cover_now()
            if upload_remaining <= 0:
                _resolve_owner(False)
                return await _fallback_original("cover_budget")
            try:
                upload_coro = upload_fn(poster_bytes, **upload_kwargs)
                upload_res = await asyncio.wait_for(
                    upload_coro, timeout=upload_remaining
                )
            except asyncio.TimeoutError:
                upload_res = {"category": "ambiguous", "reason": "wecom_cover_timeout"}
            except asyncio.CancelledError:
                raise
            except Exception:
                upload_res = {"category": "ambiguous", "reason": "wecom_cover_transport"}
            if not isinstance(upload_res, dict):
                upload_res = {"category": "ambiguous", "reason": "wecom_cover_bad_response"}
            category = str(upload_res.get("category") or "")
            up_reason = str(upload_res.get("reason") or "")
            if category == "ok":
                hosted_url = validate_hosted_wecom_cover_url(upload_res.get("url"))
                if not hosted_url:
                    qid = item.get("id")
                    logger.warning(
                        "WeCom 海报封面上传降级（qid=%s category=%s reason=%s code=%s）",
                        qid,
                        category,
                        "invalid_hosted_url",
                        None,
                    )
                    runtime.record_upload_failure()
                    _resolve_owner(False)
                    return await _fallback_original("cover_upload_ambiguous")
                try:
                    self.wecom_cover_cache.put(cache_key, hosted_url)
                except Exception:
                    pass
                runtime.record_upload_success()
                _resolve_owner(True)
                state_after = await self._cover_check_state(
                    item,
                    expected_version=expected_version,
                    expected_claimed_at=expected_claimed_at,
                    meta=original_meta,
                    expected_raw=original_raw,
                    active_scope=scope,
                active_parties_scope=party_scope,
                )
                _sync_scope(state_after)
                if state_after.get("busy") or state_after.get("reason") == "__sqlite_busy__":
                    return await _defer_cover_busy()
                if state_after.get("reason"):
                    reason_state = str(state_after["reason"])
                    if reason_state.startswith("wecom_"):
                        return await _business_result(reason_state)
                    return await _fallback_original(reason_state)
                info_after = self._cover_rules_info()
                if info_after is None:
                    return await _fallback_original("cover_rules_unavailable")
                if info_after["mode"] != "poster_v2":
                    return await _fallback_original("cover_mode_off")
                dec_result = await self._cover_apply_decision(
                    item,
                    expected_version=expected_version,
                    expected_claimed_at=expected_claimed_at,
                    expected_binding=expected_binding,
                    original_meta=original_meta,
                    original_raw=original_raw,
                    chosen_picurl=hosted_url,
                    hosted=True,
                    active_scope=scope,
                active_parties_scope=party_scope,
                )
                return await _finish(dec_result)
            if category == "cancelled":
                _resolve_owner(False)
                if up_reason in {
                    "wecom_cover_state_busy", "wecom_cover_db_busy", "wecom_state_busy",
                }:
                    return await _defer_cover_busy(up_reason)
                if up_reason.startswith("cover_"):
                    return await _fallback_original(up_reason)
                return await _business_result(up_reason)
            _resolve_owner(False)
            qid = item.get("id")
            raw_code = upload_res.get("code")
            err_code = raw_code if isinstance(raw_code, int) and not isinstance(raw_code, bool) else None
            logger.warning(
                "WeCom 海报封面上传降级（qid=%s category=%s reason=%s code=%s）",
                qid,
                category,
                up_reason or "unknown",
                err_code,
            )
            if category == "rate_limit":
                runtime.record_upload_failure(rate_limited=True)
                return await _fallback_original("cover_upload_rate_limited")
            runtime.record_upload_failure()
            if category == "ambiguous":
                return await _fallback_original("cover_upload_ambiguous")
            return await _fallback_original("cover_upload_failed")
        except asyncio.CancelledError:
            _resolve_owner(False)
            raise
        finally:
            _resolve_owner(False)
            current_inflight = self._cover_inflight.get(cache_key)
            if current_inflight is not None and current_inflight[1] is owner_future:
                self._cover_inflight.pop(cache_key, None)

    async def _recover_cover_after_exception(
        self,
        item: dict[str, Any],
        *,
        original_meta: dict[str, Any],
        original_raw: str,
        expected_version: int,
        expected_claimed_at: int,
        active_scope: list[str] | None = None,
        active_parties_scope: list[str] | None = None,
    ) -> dict[str, Any]:
        """After an unexpected cover-path error, never send stale metadata.

        Re-read under the same claim identity.  Only a fully verified fixed row may
        enter the normal authorized send path; otherwise retry/stop without send.
        """
        item_id = int(item["id"])
        try:
            row = await self._sqlite_call(self._cover_fetch_row_sync, item_id)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            if is_sqlite_lock_error(exc):
                outcome = await self._defer_claimed_row(
                    "wecom", item, "wecom_cover_state_busy",
                    int(expected_version), int(expected_claimed_at), delay=1,
                )
                action = (
                    f"wecom_retry:{item_id}:1" if outcome is True
                    else (f"wecom_deferred:{item_id}" if outcome == "deferred"
                          else f"wecom_unconfirmed:{item_id}")
                )
                return {"mode": "done", "action": action}
            row = _COVER_ROW_ERROR
        if row is _COVER_ROW_ERROR or row is None:
            return {"mode": "done", "action": f"wecom_unconfirmed:{item_id}"}
        wall_now = self._cover_wall_now()
        try:
            identity_ok = (
                str(row.get("status") or "") == "sending"
                and int(row.get("version") or 1) == int(expected_version)
                and int(row.get("claimed_at") or 0) == int(expected_claimed_at)
                and row.get("event_id") == item.get("event_id")
                and row.get("card_id") == item.get("card_id")
                and str(row.get("kind") or "").strip().lower()
                == str(item.get("kind") or "").strip().lower()
                and int(row.get("expires_at") or 0) == int(item.get("expires_at") or 0)
                and int(row.get("expires_at") or 0) > wall_now
            )
        except (TypeError, ValueError):
            identity_ok = False
        if not identity_ok:
            return {"mode": "done", "action": f"wecom_unconfirmed:{item_id}"}
        read_markup = str(row.get("reply_markup_json") or "")
        if read_markup == original_raw:
            # No decision was committed.  Do not fall back to a stale send; retry
            # the same row later under normal queue eligibility.
            action = await self._cover_schedule_retry(
                item, "wecom_cover_decision_unconfirmed",
                expected_version, expected_claimed_at,
            )
            return {"mode": "done", "action": action}
        envelope = parse_wecom_queue_envelope(read_markup)
        if (
            envelope is None
            or not envelope.get("decided")
            or envelope.get("spec_present")
        ):
            return {"mode": "done", "action": f"wecom_unconfirmed:{item_id}"}
        fixed_meta = dict(envelope.get("meta") or {})
        same = (
            fixed_meta.get("version") == original_meta.get("version")
            and fixed_meta.get("msgtype") == original_meta.get("msgtype")
            and fixed_meta.get("title") == original_meta.get("title")
            and fixed_meta.get("description") == original_meta.get("description")
            and fixed_meta.get("url") == original_meta.get("url")
            and fixed_meta.get("to_users") == original_meta.get("to_users")
            and fixed_meta.get("to_parties") == original_meta.get("to_parties")
            and fixed_meta.get("binding") == original_meta.get("binding")
        )
        if not same:
            return {"mode": "done", "action": f"wecom_unconfirmed:{item_id}"}
        cfg = self.wecom_settings
        if cfg is None:
            return {"mode": "done", "action": f"wecom_unconfirmed:{item_id}"}
        current_binding = wecom_binding_fingerprint(
            getattr(cfg, "wecom_corp_id", ""), getattr(cfg, "wecom_agent_id", None)
        )
        if str(fixed_meta.get("binding") or "") != current_binding:
            return {"mode": "done", "action": f"wecom_unconfirmed:{item_id}"}
        pic = str(fixed_meta.get("picurl") or "")
        try:
            host = (urlsplit(pic).hostname or "").lower()
        except Exception:
            host = ""
        if host in {"wework.qpic.cn", "p.qpic.cn"}:
            valid_pic = validate_hosted_wecom_cover_url(pic)
        else:
            valid_pic = (
                validate_wecom_url(pic)
                if pic == str(original_meta.get("picurl") or "")
                else None
            )
        if not valid_pic:
            return {"mode": "done", "action": f"wecom_unconfirmed:{item_id}"}
        active = self._wecom_recipient_list(fixed_meta)
        if active_scope is not None:
            active = intersect_recipients(active_scope, active)
        active_parties = self._wecom_party_list(fixed_meta)
        if active_parties_scope is not None:
            active_parties = intersect_parties(active_parties_scope, active_parties)
        if not active and not active_parties:
            action = await self._cover_terminalize(
                item, "wecom_recipients_removed", expected_version, expected_claimed_at
            )
            return {"mode": "done", "action": action}
        return {
            "mode": "send",
            "meta": fixed_meta,
            "active": active,
            "active_parties": active_parties,
            "markup": read_markup,
        }

    async def _process_wecom_due(self, current: int) -> list[str]:
        round_start = time.monotonic()
        real_start = int(time.time())
        base_clock = self._cover_wall_clock
        synthetic_time = (base_clock is time.time) and abs(int(current) - real_start) > 5

        def _effective_wall() -> int:
            elapsed = max(0, int(time.monotonic() - round_start))
            base = int(current) + elapsed
            if synthetic_time:
                return base
            try:
                wall = int(base_clock())
            except Exception:
                wall = 0
            return max(base, wall)

        token = self._wall_override.set(_effective_wall)
        try:
            return await self._process_wecom_due_inner(current)
        finally:
            try:
                self._wall_override.reset(token)
            except Exception:
                pass

    async def _process_wecom_due_inner(self, current: int) -> list[str]:
        actions: list[str] = []
        cfg = self.wecom_settings
        if self.wecom_client is None or cfg is None:
            return actions
        if not wecom_allowed_to_send(cfg, self.wecom_client):
            return actions
        cover_round_deadline = self._cover_now() + self._cover_round_budget_seconds

        def _round_now() -> int:
            try:
                return int(self._cover_wall_now())
            except Exception:
                return int(current)

        processed = 0
        due = await self._fetch_due_async(
            current, channel="wecom", limit=self.max_wecom_per_tick
        )
        for queued in due:
            if processed >= self.max_wecom_per_tick:
                break
            item_id = int(queued["id"])
            claimed = await self._claim_due_async(item_id, current, "wecom")
            if claimed is None:
                continue
            processed += 1
            item = claimed
            expected_version = _safe_int(item.get("version")) or 1
            expected_claimed_at = _safe_int(item.get("claimed_at")) or 0
            kind = str(item.get("kind") or "").strip().lower()

            async def _strict_terminal(status: str, reason: str) -> bool:
                res = await self._commit_outcome(
                    "wecom", item,
                    op="wecom_terminal",
                    fn=mark_wecom_notification_terminal,
                    call_args=(self.db_path, item_id, status, reason),
                    call_kwargs={
                        "expected_version": expected_version,
                        "expected_claimed_at": expected_claimed_at,
                    },
                    expected_version=expected_version,
                    expected_claimed_at=expected_claimed_at,
                    target_status=status,
                )
                return res is True

            if not is_wecom_queue_item(item):
                await _strict_terminal("cancelled", "wecom_unknown_kind")
                actions.append(f"wecom_cancelled:{item_id}")
                continue
            if _round_now() >= int(item["expires_at"]):
                await _strict_terminal("expired", "wecom_expired")
                actions.append(f"wecom_expired:{item_id}")
                continue
            latest_rules = self._latest_rules()
            try:
                global_invalid = await self._sqlite_retry(
                    "wecom_global_exclude",
                    self._queue_global_invalid_sync,
                    item,
                    latest_rules,
                    timeout=_SQLITE_SHORT_TIMEOUT,
                    budget=0.8,
                )
            except asyncio.CancelledError:
                raise
            except SQLiteLockDeferred:
                outcome = await self._defer_claimed_row(
                    "wecom", item, "wecom_state_busy",
                    expected_version, expected_claimed_at, delay=1,
                )
                actions.append(
                    f"wecom_retry:{item_id}:1" if outcome is True
                    else (f"wecom_deferred:{item_id}" if outcome == "deferred" else f"wecom_unconfirmed:{item_id}")
                )
                continue
            if global_invalid:
                safe_reason = self._safe_wecom_reason(global_invalid, "wecom_state_busy")
                await _strict_terminal("cancelled", safe_reason)
                actions.append(f"wecom_cancelled:{item_id}")
                logger.info("WeCom 商品任务全局排除复核未通过（队列 #%s，%s），已取消", item_id, safe_reason)
                continue
            if kind == WECOM_STEAL_KIND:
                steal_invalid = self._steal_sync_invalid(item, latest_rules, current)
                invalid_reason = self._safe_wecom_reason(
                    steal_invalid, "steal_liveness_unavailable"
                )
                if steal_invalid:
                    await _strict_terminal("cancelled", invalid_reason)
                    actions.append(f"wecom_cancelled:{item_id}")
                    continue
            if self._blb_public_disabled(item, latest_rules):
                await _strict_terminal("cancelled", "below_lower_bound_public_disabled")
                actions.append(f"wecom_cancelled:{item_id}")
                continue
            if kind == WECOM_WATCH_KIND and not self._wecom_watch_enabled():
                await _strict_terminal("cancelled", "watch_broadcast_disabled")
                actions.append(f"wecom_cancelled:{item_id}")
                continue
            if kind == WECOM_WATCH_KIND:
                invalid_reason = self._watch_queue_invalid(item)
                if invalid_reason:
                    invalid_reason = self._safe_wecom_reason(invalid_reason, "wecom_invalid_watch")
                    await _strict_terminal("cancelled", invalid_reason)
                    actions.append(f"wecom_cancelled:{item_id}")
                    logger.info("WeCom 关注提醒复核未通过（队列 #%s，%s），已取消", item_id, invalid_reason)
                    continue
                if await self._consensus_invalid(item):
                    await _strict_terminal("expired_invalid", "wecom_consensus_invalid")
                    actions.append(f"wecom_expired_invalid:{item_id}")
                    logger.info("WeCom 关注提醒（队列 #%s）社区共识已失效，已放弃发送", item_id)
                    continue
            elif kind == WECOM_STEAL_KIND:
                state = await self._steal_liveness_state(item, current, force_refresh=True)
                if state == "dead":
                    await _strict_terminal("cancelled", "steal_dead")
                    actions.append(f"wecom_cancelled:{item_id}")
                    continue
                if state == "tech_error":
                    new_retry = int(item.get("retry_count") or 0) + 1
                    delay = self._wecom_delay_for(new_retry)
                    if current + delay >= int(item["expires_at"]):
                        await _strict_terminal("expired", "steal_liveness_unavailable")
                        actions.append(f"wecom_expired:{item_id}")
                    else:
                        updated = await self._maintenance_db(
                            "wecom_retry",
                            mark_wecom_notification_retry,
                            self.db_path, item_id, new_retry, current + delay,
                            expected_version=expected_version,
                            expected_claimed_at=expected_claimed_at,
                            last_error="steal_liveness_unavailable",
                            default=False,
                        )
                        if updated:
                            actions.append(f"wecom_retry:{item_id}:{delay}")
                        else:
                            actions.append(f"wecom_unconfirmed:{item_id}")
                    continue
                after_rule = self._steal_sync_invalid(item, self._latest_rules(), current)
                if after_rule:
                    await _strict_terminal(
                        "cancelled",
                        self._safe_wecom_reason(after_rule, "steal_liveness_unavailable"),
                    )
                    actions.append(f"wecom_cancelled:{item_id}")
                    continue
            elif await self._abandon_if_delayed_invalid(item, current):
                await _strict_terminal("expired_invalid", "wecom_consensus_invalid")
                actions.append(f"wecom_expired_invalid:{item_id}")
                logger.info("WeCom 延迟通知（队列 #%s）社区共识已失效，已放弃发送", item_id)
                continue
            after_consensus = await self._maintenance_db(
                "wecom_state",
                self._wecom_row_state_reason,
                item_id, expected_version, expected_claimed_at, _round_now(),
                default="__sqlite_busy__",
            )
            if after_consensus == "__sqlite_busy__":
                outcome = await self._defer_claimed_row(
                    "wecom", item, "wecom_state_busy",
                    expected_version, expected_claimed_at, delay=1,
                )
                actions.append(
                    f"wecom_retry:{item_id}:1" if outcome is True
                    else (f"wecom_deferred:{item_id}" if outcome == "deferred" else f"wecom_unconfirmed:{item_id}")
                )
                continue
            if after_consensus:
                if after_consensus == "wecom_expired":
                    await _strict_terminal("expired", "wecom_expired")
                    actions.append(f"wecom_expired:{item_id}")
                continue
            meta = parse_wecom_queue_meta(item.get("reply_markup_json"))
            if meta is None:
                await _strict_terminal("cancelled", "wecom_invalid_payload")
                actions.append(f"wecom_cancelled:{item_id}")
                continue
            binding = wecom_binding_fingerprint(
                getattr(cfg, "wecom_corp_id", ""), getattr(cfg, "wecom_agent_id", None)
            )
            if str(meta.get("binding") or "") != binding:
                await _strict_terminal("cancelled", "wecom_binding_changed")
                actions.append(f"wecom_cancelled:{item_id}")
                continue
            active = self._wecom_initial_recipients(meta)
            active_parties = self._wecom_initial_parties(meta)
            if not active and not active_parties:
                await _strict_terminal("cancelled", "wecom_recipients_removed")
                actions.append(f"wecom_cancelled:{item_id}")
                continue
            if kind in WECOM_PRODUCT_QUEUE_KINDS and meta.get("msgtype") == "news":
                cover_original_meta = dict(meta)
                cover_original_raw = str(item.get("reply_markup_json") or "")
                try:
                    wecom_image_access = await self._sqlite_call(
                        self._event_image_access_sync, item, meta
                    )
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    if is_sqlite_lock_error(exc):
                        self._cover_degrade("cover_db_error")
                        outcome = await self._defer_claimed_row(
                            "wecom", item, "wecom_cover_state_busy",
                            expected_version, expected_claimed_at, delay=1,
                        )
                        logger.warning(
                            "WeCom 图片资格读取遇 SQLite 锁忙（队列 #%s），本轮不上传不发送并延后复核",
                            item_id,
                        )
                        actions.append(
                            f"wecom_retry:{item_id}:1" if outcome is True
                            else (f"wecom_deferred:{item_id}" if outcome == "deferred" else f"wecom_unconfirmed:{item_id}")
                        )
                        continue
                    raise
                if wecom_image_access == "blocked":
                    confirmed = await _strict_terminal("cancelled", "wecom_image_policy_blocked")
                    actions.append(
                        f"wecom_cancelled:{item_id}" if confirmed
                        else f"wecom_unconfirmed:{item_id}"
                    )
                    logger.warning(
                        "WeCom 队列 #%s 图片外发资格未通过复核，已阻止发送（wecom_image_policy_blocked）",
                        item_id,
                    )
                    continue
                try:
                    cover_outcome = await self._handle_cover_for_item(
                        item,
                        kind=kind,
                        meta=meta,
                        expected_version=expected_version,
                        expected_claimed_at=expected_claimed_at,
                        round_deadline=cover_round_deadline,
                        image_access=wecom_image_access,
                        active_scope=active,
                        active_parties_scope=active_parties,
                    )
                except asyncio.CancelledError:
                    raise
                except Exception:
                    self._cover_degrade("cover_state_changed")
                    logger.warning(
                        "WeCom 封面处理异常（队列 #%s，重读固定状态后决定，不发送旧元数据）",
                        item_id,
                    )
                    cover_outcome = await self._recover_cover_after_exception(
                        item,
                        original_meta=cover_original_meta,
                        original_raw=cover_original_raw,
                        expected_version=expected_version,
                        expected_claimed_at=expected_claimed_at,
                        active_scope=active,
                        active_parties_scope=active_parties,
                    )
                if cover_outcome is not None:
                    if cover_outcome.get("mode") == "done":
                        action = str(cover_outcome.get("action") or "")
                        if action:
                            actions.append(action)
                        continue
                    if cover_outcome.get("mode") == "send":
                        meta = dict(cover_outcome.get("meta") or {})
                        active = list(cover_outcome.get("active") or [])
                        active_parties = list(cover_outcome.get("active_parties") or [])
                        item["reply_markup_json"] = str(cover_outcome.get("markup") or "")
                        if not active and not active_parties:
                            await _strict_terminal("cancelled", "wecom_recipients_removed")
                            actions.append(f"wecom_cancelled:{item_id}")
                            continue

            supports_resolver = True
            supports_parties = False
            try:
                sig = inspect.signature(self.wecom_client.send_card)
                accepts_kwargs = any(
                    p.kind == inspect.Parameter.VAR_KEYWORD
                    for p in sig.parameters.values()
                )
                supports_resolver = bool(
                    accepts_kwargs or "recipient_resolver" in sig.parameters
                )
                supports_parties = bool(
                    accepts_kwargs or "parties" in sig.parameters
                )
            except (TypeError, ValueError):
                supports_resolver = False
                supports_parties = False

            async def pre_post() -> str | None:
                now_pre = _round_now()
                try:
                    reason_pre = await self._sqlite_retry(
                        "wecom_pre_post",
                        self._wecom_pre_post_reason,
                        item, expected_version, expected_claimed_at, now_pre,
                        timeout=_SQLITE_SHORT_TIMEOUT,
                        budget=0.8,
                    )
                except SQLiteLockDeferred:
                    return "wecom_state_busy"
                if reason_pre:
                    return reason_pre
                if active_parties:
                    auth_now = self._wecom_send_authorization(
                        meta, active, active_parties
                    )
                else:
                    auth_now = self._wecom_send_authorization(meta, active)
                if auth_now.get("reason"):
                    return str(auth_now["reason"])
                shrunk_now = list(auth_now.get("recipients") or [])
                shrunk_parties_now = list(auth_now.get("parties") or [])
                if shrunk_now != active or shrunk_parties_now != active_parties:
                    if not shrunk_now and not shrunk_parties_now:
                        return "wecom_recipients_removed"
                    if not supports_resolver:
                        # Legacy client cannot rebuild the request with a smaller
                        # recipient list; abort before POST and schedule a safe retry.
                        return "wecom_recipients_changed"
                    # Keep the smaller set for later asynchronous callbacks.  The
                    # standard client also receives the same shrinking resolver.
                    active[:] = shrunk_now
                    active_parties[:] = shrunk_parties_now
                rules_pre = self._latest_rules()
                try:
                    blb_disabled = await self._sqlite_retry(
                        "wecom_pre_post_blb",
                        self._blb_public_disabled,
                        item, rules_pre,
                        timeout=_SQLITE_SHORT_TIMEOUT,
                        budget=0.6,
                    )
                except SQLiteLockDeferred:
                    return "wecom_state_busy"
                if blb_disabled:
                    return "below_lower_bound_public_disabled"
                if kind == WECOM_STEAL_KIND:
                    invalid_pre = self._steal_sync_invalid(item, rules_pre, now_pre)
                    if invalid_pre:
                        return self._safe_wecom_reason(invalid_pre, "steal_liveness_unavailable")
                    state_pre = await self._steal_liveness_state(
                        item, now_pre, force_refresh=True
                    )
                    if state_pre == "dead":
                        return "steal_dead"
                    if state_pre == "tech_error":
                        return "steal_liveness_unavailable"
                    invalid_late = self._steal_sync_invalid(item, self._latest_rules(), now_pre)
                    if invalid_late:
                        return self._safe_wecom_reason(invalid_late, "steal_liveness_unavailable")
                return None

            def _recipient_resolver(
                active_so_far: list[str],
                active_parties_so_far: list[str] | None = None,
            ) -> dict[str, Any]:
                party_so_far = (
                    list(active_parties_so_far)
                    if active_parties_so_far is not None
                    else list(active_parties)
                )
                if party_so_far:
                    auth = self._wecom_send_authorization(
                        meta, active_so_far, party_so_far
                    )
                else:
                    auth = self._wecom_send_authorization(meta, active_so_far)
                if auth.get("reason"):
                    return auth
                recipients = intersect_recipients(active, auth.get("recipients") or [])
                parties = intersect_parties(active_parties, auth.get("parties") or [])
                if not recipients and not parties:
                    return {
                        "recipients": [],
                        "parties": [],
                        "reason": "wecom_recipients_removed",
                    }
                active[:] = recipients
                active_parties[:] = parties
                return {"recipients": recipients, "parties": parties, "reason": None}

            send_kwargs: dict[str, Any] = {
                "recipients": active, "pre_post_check": pre_post,
            }
            if supports_parties:
                send_kwargs["parties"] = active_parties
            if supports_resolver:
                send_kwargs["recipient_resolver"] = _recipient_resolver
            try:
                result = await self.wecom_client.send_card(meta, **send_kwargs)
            except asyncio.CancelledError:
                raise
            except Exception:
                confirmed = await _strict_terminal("failed_permanent", "wecom_transport_failed")
                actions.append(f"wecom_failed:{item_id}" if confirmed else f"wecom_unconfirmed:{item_id}")
                logger.warning(
                    "WeCom 发送异常（队列 #%s，原因=wecom_transport_failed，落库=%s）",
                    item_id, confirmed,
                )
                continue
            if not isinstance(result, dict) or result.get("category") not in {
                "ok", "permanent", "retry", "rate_limit", "ambiguous", "cancelled"
            }:
                confirmed = await _strict_terminal("failed_permanent", "wecom_invalid_response")
                actions.append(f"wecom_failed:{item_id}" if confirmed else f"wecom_unconfirmed:{item_id}")
                logger.warning(
                    "WeCom 返回格式异常（队列 #%s，原因=wecom_invalid_response，落库=%s）",
                    item_id, confirmed,
                )
                continue
            category = str(result.get("category") or "")
            reason = self._safe_wecom_reason(result.get("reason"), "wecom_unknown")
            if category == "ok":
                accepted = int(_safe_int(result.get("accepted_count")) or 0)
                rejected = int(_safe_int(result.get("rejected_count")) or 0)
                note = reason if reason.startswith("wecom_partial:") else None
                confirmed = await self._confirm_wecom_ack(
                    item, current,
                    expected_version=expected_version,
                    expected_claimed_at=expected_claimed_at,
                    note=note,
                )
                if confirmed is True:
                    actions.append(f"wecom_sent:{item_id}")
                    logger.info(
                        "WeCom 队列 #%s 已被接口受理（accepted=%d total=%d）",
                        item_id, accepted, accepted + rejected,
                    )
                elif confirmed == "deferred":
                    logger.warning(
                        "WeCom 已受理但 sent 确认仍待数据库补写（队列 #%s），仅后台确认不重发",
                        item_id,
                    )
                    actions.append(f"wecom_ack_pending:{item_id}")
                else:
                    actions.append(f"wecom_unconfirmed:{item_id}")
                    logger.warning("WeCom 受理确认版本/领取标记不匹配（队列 #%s），未改写状态", item_id)
                continue
            if category == "cancelled":
                if reason in {"wecom_recipients_changed", "wecom_state_busy"}:
                    outcome = await self._defer_claimed_row(
                        "wecom", item, reason, expected_version, expected_claimed_at, delay=1
                    )
                    actions.append(
                        f"wecom_retry:{item_id}:1" if outcome is True
                        else (f"wecom_deferred:{item_id}" if outcome == "deferred" else f"wecom_unconfirmed:{item_id}")
                    )
                    continue
                status = "expired" if reason == "wecom_expired" else "cancelled"
                confirmed = await _strict_terminal(status, reason)
                actions.append(
                    (f"wecom_expired:{item_id}" if status == "expired" else f"wecom_cancelled:{item_id}")
                    if confirmed else f"wecom_unconfirmed:{item_id}"
                )
                continue
            if category == "permanent":
                final_reason = reason if reason != "wecom_unknown" else "wecom_permanent"
                confirmed = await _strict_terminal("failed_permanent", final_reason)
                actions.append(f"wecom_failed:{item_id}" if confirmed else f"wecom_unconfirmed:{item_id}")
                logger.warning(
                    "WeCom 永久失败（队列 #%s，原因=%s，落库=%s）",
                    item_id, final_reason, confirmed,
                )
                continue
            # retry / rate_limit / ambiguous (never immediately resend; same payload/type).
            retry_count_before = int(item.get("retry_count") or 0)
            unknown_code = _safe_int(result.get("unknown_code"))
            if unknown_code is not None and retry_count_before >= WECOM_MAX_UNKNOWN_RETRIES:
                final_reason = f"wecom_code:{unknown_code}"
                confirmed = await _strict_terminal("failed_permanent", final_reason)
                actions.append(f"wecom_failed:{item_id}" if confirmed else f"wecom_unconfirmed:{item_id}")
                logger.warning(
                    "WeCom 未知码重试耗尽（队列 #%s，原因=%s，落库=%s）",
                    item_id, final_reason, confirmed,
                )
                continue
            new_retry = retry_count_before + 1
            delay = self._wecom_delay_for(new_retry)
            if category == "rate_limit":
                retry_after = _safe_int(result.get("retry_after"))
                if retry_after is not None:
                    delay = max(delay, int(retry_after))
            next_retry = current + delay
            if next_retry >= int(item["expires_at"]):
                confirmed = await _strict_terminal("expired", reason)
                actions.append(f"wecom_expired:{item_id}" if confirmed else f"wecom_unconfirmed:{item_id}")
                logger.warning(
                    "WeCom 重试超过有效期（队列 #%s，原因=%s），落库=%s",
                    item_id, reason, confirmed,
                )
                continue
            updated = await self._commit_outcome(
                "wecom", item,
                op="wecom_retry",
                fn=mark_wecom_notification_retry,
                call_args=(self.db_path, item_id, new_retry, next_retry),
                call_kwargs={
                    "expected_version": expected_version,
                    "expected_claimed_at": expected_claimed_at,
                    "last_error": reason,
                },
                expected_version=expected_version,
                expected_claimed_at=expected_claimed_at,
                target_status="pending",
                target_retry_count=new_retry,
                target_next_retry_at=next_retry,
            )
            if updated is True:
                actions.append(f"wecom_retry:{item_id}:{delay}")
                logger.warning(
                    "WeCom 发送未成功（队列 #%s，第 %d 次，原因=%s），%d 秒后按原卡片重试",
                    item_id, new_retry, reason, delay,
                )
            else:
                actions.append(f"wecom_unconfirmed:{item_id}")
                logger.warning(
                    "WeCom 重试结果待后台补写或领取条件已变更（队列 #%s，第 %d 次，原因=%s，结果=%s）",
                    item_id, new_retry, reason, updated,
                )
        return actions

    async def process_due(self, now: int | None = None) -> list[str]:
        """Process expired entries and due pending sends. Returns action log strings."""
        current = int(time.time() if now is None else now)
        actions: list[str] = []
        expired = await self._maintenance_db(
            "expire", expire_notifications, self.db_path, current, default=0
        )
        if expired:
            actions.append(f"expired:{expired}")
        recovered = await self._maintenance_db(
            "requeue", requeue_stale_claims, self.db_path, current, self.claim_timeout_seconds,
            protected_ids=self._protected_ids(), default=0,
        )
        if recovered:
            actions.append(f"recovered:{recovered}")
        if self.broadcast_chat_ids is not None:
            cancelled = await self._maintenance_db(
                "broadcast_cleanup",
                cancel_removed_broadcasts,
                self.db_path,
                self.broadcast_chat_ids,
                current,
                watch_broadcast_enabled=self.watch_broadcast_enabled,
                default=0,
            )
            if cancelled:
                actions.append(f"cancelled:{cancelled}")
        rule_cancelled = await self.cleanup_rule_based_tasks_async(current)
        if rule_cancelled:
            actions.append(f"cancelled:{rule_cancelled}")
        wecom_cancelled = await self.cleanup_wecom_pending_async(current)
        if wecom_cancelled:
            actions.append(f"wecom_cancelled:{wecom_cancelled}")
        actions.extend(await self._process_tg_due(current))
        actions.extend(await self._process_wecom_due(current))
        return actions

    async def _run_tg_loop(self) -> None:
        while True:
            try:
                current = int(time.time())
                _ = await self._maintenance_db(
                    "expire", expire_notifications, self.db_path, current, default=0
                )
                _ = await self._maintenance_db(
                    "requeue", requeue_stale_claims, self.db_path, current,
                    self.claim_timeout_seconds, protected_ids=self._protected_ids(), default=0,
                )
                if self.broadcast_chat_ids is not None:
                    await self._maintenance_db(
                        "broadcast_cleanup",
                        cancel_removed_broadcasts,
                        self.db_path,
                        self.broadcast_chat_ids,
                        current,
                        watch_broadcast_enabled=self.watch_broadcast_enabled,
                        default=0,
                    )
                await self.cleanup_rule_based_tasks_async(current)
                await self._process_tg_due(current)
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("通知队列任务异常（不影响 Webhook 服务）")
            ready = getattr(self, "_tg_ready_event", None)
            if ready is not None:
                ready.set()
            self._wake_event.clear()
            try:
                await asyncio.wait_for(self._wake_event.wait(), timeout=self.poll_interval)
            except asyncio.TimeoutError:
                pass

    async def _run_wecom_loop(self) -> None:
        while True:
            try:
                current = int(time.time())
                await self.cleanup_rule_based_tasks_async(current)
                await self.cleanup_wecom_pending_async(current)
                if self.wecom_client is not None and self.wecom_settings is not None:
                    await self._process_wecom_due(current)
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("企业微信通知队列任务异常（不影响其它渠道）")
            self._wecom_wake_event.clear()
            try:
                await asyncio.wait_for(self._wecom_wake_event.wait(), timeout=self.poll_interval)
            except asyncio.TimeoutError:
                pass

    async def run(self) -> None:
        # Start the TG loop first and give its first (bounded <=50ms) tick a chance
        # to finish quick queue work; slow network sends cannot delay WeCom beyond 50ms.
        ready = asyncio.Event()
        self._tg_ready_event = ready
        tg_task = asyncio.create_task(self._run_tg_loop(), name="notify-dispatcher-tg")
        try:
            await asyncio.wait_for(ready.wait(), timeout=0.05)
        except asyncio.TimeoutError:
            pass
        finally:
            self._tg_ready_event = None
        wecom_task = asyncio.create_task(self._run_wecom_loop(), name="notify-dispatcher-wecom")
        try:
            await asyncio.gather(tg_task, wecom_task)
        finally:
            for task in (tg_task, wecom_task):
                if not task.done():
                    task.cancel()
            await asyncio.gather(tg_task, wecom_task, return_exceptions=True)
            try:
                await self.aclose()
            except Exception:
                pass
