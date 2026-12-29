"""Phase 2.1 Telegram HTML card builder + atomic expiring notification queue worker."""
from __future__ import annotations

import asyncio
import html
import json
import logging
import re
import time
from contextlib import closing
from typing import Any, Protocol

from app.benchmark import BenchmarkSnapshot
from app.calculator import PROCESSED_MEAT_RISK_FLAG, CalcResult
from app.db import (
    cancel_below_lower_bound_public_tasks,
    cancel_removed_broadcasts,
    cancel_steal_tasks,
    cancel_wecom_notification,
    claim_due_notification,
    connect,
    expire_notifications,
    fetch_due_notifications,
    get_card_snapshot,
    mark_notification_expired,
    mark_notification_failed,
    mark_notification_invalid,
    mark_notification_retry,
    mark_notification_sent,
    mark_wecom_notification_retry,
    mark_wecom_notification_sent,
    mark_wecom_notification_terminal,
    requeue_stale_claims,
)
from app.wecom import (
    WECOM_MAX_UNKNOWN_RETRIES,
    WECOM_PRODUCT_QUEUE_KINDS,
    WECOM_QUEUE_KINDS,
    WECOM_RETRY_DELAYS,
    WECOM_STEAL_KIND,
    WECOM_WATCH_KIND,
    intersect_recipients,
    parse_wecom_queue_meta,
    register_wecom_secret,
    validate_wecom_meta,
    wecom_allowed_to_send,
    wecom_binding_fingerprint,
    wecom_status,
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
_XB_LINK_RE = re.compile(r"https?://(?:www\.|new\.)?xianbao\.fun/[^\s\"'<>]+", re.IGNORECASE)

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
        match = _TAOKOU_RE.search(str(text))
        if match:
            token = match.group(0)
            return "￥" + token[1:-1] + "￥"
    return ""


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
        return "🔥 破底漏价"
    if tier == "price_drop":
        return "🟢 降价提醒"
    return "🟢 常规好价"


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
    how_to_buy = one_line(_get(analysis, "how_to_buy", "") or "", 120, strip_urls=True)
    source_parts = [p for p in (platform, how_to_buy) if p]
    if source_parts:
        lines.append(f"▸ <b>来源买法</b>：{esc('｜'.join(source_parts))}")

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
    how_to_buy = one_line(_get(analysis, "how_to_buy", "") or "", 100, strip_urls=True)
    source_parts = [p for p in (platform, how_to_buy) if p]
    if source_parts:
        lines.extend(["", f"▸ <b>来源买法</b>：{esc('｜'.join(source_parts))}"])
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
    how_to_buy = one_line(_get(analysis, "how_to_buy", "") or "", 100, strip_urls=True)
    source_parts = [p for p in (platform, how_to_buy) if p]
    if source_parts:
        lines.extend(["", f"▸ <b>来源买法</b>：{esc('｜'.join(source_parts))}"])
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
    ) -> None:
        self.db_path = db_path
        self._rules_getter = rules_getter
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

    def _cleanup_rule_based_tasks(self, current: int) -> int:
        rules = self._latest_rules()
        if rules is None:
            return 0
        cancelled = 0
        try:
            radar = getattr(rules, "steal_radar", None)
            radar = radar if isinstance(radar, dict) else {}
            if not bool(radar.get("enabled", False)):
                cancelled += cancel_steal_tasks(
                    self.db_path, reason="steal_radar_disabled", channel="all"
                )
            else:
                if not bool(radar.get("broadcast_tg", False)):
                    cancelled += cancel_steal_tasks(
                        self.db_path, reason="steal_broadcast_disabled", channel="broadcast"
                    )
                if not bool(radar.get("broadcast_wecom", False)):
                    cancelled += cancel_steal_tasks(
                        self.db_path, reason="steal_broadcast_disabled", channel="wecom"
                    )
            if not bool(getattr(rules, "below_lower_bound_broadcast", False)):
                cancelled += cancel_below_lower_bound_public_tasks(
                    self.db_path, reason="below_lower_bound_public_disabled"
                )
        except Exception:
            logger.debug("按最新规则清理雷达/异常卡公开任务失败", exc_info=True)
        return cancelled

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

    def cleanup_wecom_pending(self, now: int | None = None) -> int:
        """Cancel pending/sending WeCom rows when disabled, dry-run or target removed."""
        _ = now
        cfg = self.wecom_settings
        with closing(connect(self.db_path)) as conn:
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
        if cfg is not None and bool(getattr(cfg, "wecom_configured", False)):
            current_binding = wecom_binding_fingerprint(
                getattr(cfg, "wecom_corp_id", ""), getattr(cfg, "wecom_agent_id", None)
            )
            current_users = tuple(getattr(cfg, "wecom_to_users", ()) or ())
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
                elif not intersect_recipients(meta.get("to_users"), current_users):
                    reason = "wecom_recipients_removed"
            if reason and cancel_wecom_notification(self.db_path, rid, reason=reason):
                cancelled += 1
        return cancelled

    def _wecom_row_state_reason(
        self,
        item_id: int,
        expected_version: int,
        expected_claimed_at: int,
        current: int,
    ) -> str | None:
        with closing(connect(self.db_path)) as conn:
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

    def _wecom_pre_post_reason(
        self,
        item: dict[str, Any],
        expected_version: int,
        expected_claimed_at: int,
        current: int,
    ) -> str | None:
        item_id = int(item["id"])
        state = self._wecom_row_state_reason(
            item_id, expected_version, expected_claimed_at, current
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
        if kind == WECOM_WATCH_KIND:
            invalid = self._watch_queue_invalid(item)
            if invalid:
                return invalid
        if kind == WECOM_STEAL_KIND:
            invalid = self._steal_sync_invalid(item, self._latest_rules(), current)
            if invalid:
                return self._safe_wecom_reason(invalid, "steal_liveness_unavailable")
        if kind in ("broadcast:spec_warning", "wecom:spec_warning") and self._blb_public_disabled(
            item, self._latest_rules()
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
        if not self._wecom_recipient_list(meta):
            return "wecom_recipients_removed"
        return None

    def _is_blb_card_id(self, card_id: Any) -> bool:
        if not card_id:
            return False
        try:
            snapshot = get_card_snapshot(self.db_path, str(card_id))
        except Exception:
            snapshot = None
        if not snapshot:
            return False
        return (
            str(snapshot.get("card_kind") or "").strip().lower() == "below_lower_bound"
            or str(snapshot.get("tier") or "").strip().lower() == "below_lower_bound"
        )

    def _blb_public_disabled(self, item: dict[str, Any], rules: Any) -> bool:
        kind = str(item.get("kind") or "").strip().lower()
        if kind not in ("broadcast:spec_warning", "wecom:spec_warning"):
            return False
        if rules is None or bool(getattr(rules, "below_lower_bound_broadcast", False)):
            return False
        return self._is_blb_card_id(item.get("card_id"))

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

    async def _process_tg_due(self, current: int) -> list[str]:
        actions: list[str] = []
        if self.sender is None:
            return actions
        broadcasts_processed = 0
        for queued in fetch_due_notifications(self.db_path, current):
            if is_broadcast_queue_item(queued) and broadcasts_processed >= self.max_broadcasts_per_tick:
                # Private cards are ordered first; cap slow group attempts per tick.
                break
            item_id = int(queued["id"])
            claimed = claim_due_notification(self.db_path, item_id, current, channel="tg")
            if claimed is None:
                continue
            item = claimed
            kind = str(item.get("kind") or "").strip().lower()
            if is_broadcast_queue_item(item):
                broadcasts_processed += 1
            # Channel separation is strict: never route WeCom or unknown prefixed
            # channels through CardDeliveryService / TG sender / TG classifier.
            if _is_wecom_channel_item(item) or _is_unknown_channel_item(item):
                mark_notification_failed(self.db_path, item_id, "cancelled", "unknown_channel")
                actions.append(f"cancelled:{item_id}")
                logger.warning("通知渠道未知或不匹配（队列 #%s），已拒发", item_id)
                continue
            if kind == "broadcast:watch_alert" and not self.watch_broadcast_enabled:
                mark_notification_failed(self.db_path, item_id, "cancelled", "watch_broadcast_disabled")
                actions.append(f"cancelled:{item_id}")
                continue
            if (
                is_broadcast_queue_item(item)
                and self.broadcast_chat_ids is not None
                and int(item.get("chat_id") or 0) not in self.broadcast_chat_ids
            ):
                mark_notification_failed(self.db_path, item_id, "cancelled", "broadcast_target_removed")
                actions.append(f"cancelled:{item_id}")
                continue
            if current >= int(item["expires_at"]):
                mark_notification_expired(self.db_path, item_id, "expired")
                actions.append(f"expired:{item_id}")
                continue
            latest_rules = self._latest_rules()
            if self._steal_kind(item):
                invalid_reason = self._steal_sync_invalid(item, latest_rules, current)
                if invalid_reason:
                    mark_notification_failed(self.db_path, item_id, "cancelled", invalid_reason)
                    actions.append(f"cancelled:{item_id}")
                    logger.info("雷达任务复核未通过（队列 #%s，%s），已取消发送", item_id, invalid_reason)
                    continue
                try:
                    meta_check = self._parse_steal_meta(item) or {}
                    deadline_i = int(meta_check.get("deadline") or 0)
                    if deadline_i > 0 and int(current) >= deadline_i:
                        mark_notification_failed(self.db_path, item_id, "cancelled", "steal_expired")
                        actions.append(f"cancelled:{item_id}")
                        continue
                except (TypeError, ValueError):
                    pass
            if self._blb_public_disabled(item, latest_rules):
                mark_notification_failed(
                    self.db_path, item_id, "cancelled", "below_lower_bound_public_disabled"
                )
                actions.append(f"cancelled:{item_id}")
                continue
            if kind in {"watch_alert", "broadcast:watch_alert"}:
                invalid_reason = self._watch_queue_invalid(item)
                if invalid_reason:
                    mark_notification_failed(self.db_path, item_id, "cancelled", invalid_reason)
                    actions.append(f"cancelled:{item_id}")
                    logger.info("关注提醒复核未通过（队列 #%s，%s），已取消发送", item_id, invalid_reason)
                    continue
                if await self._consensus_invalid(item):
                    mark_notification_invalid(self.db_path, item_id)
                    actions.append(f"expired_invalid:{item_id}")
                    logger.info("关注提醒（队列 #%s）社区共识已失效/售罄，已放弃发送", item_id)
                    continue
            elif self._steal_kind(item):
                state = await self._steal_liveness_state(item, current, force_refresh=True)
                if state == "dead":
                    mark_notification_failed(self.db_path, item_id, "cancelled", "steal_dead")
                    actions.append(f"cancelled:{item_id}")
                    logger.info("雷达任务（队列 #%s）发前强制验活为失效，已取消", item_id)
                    continue
                if state == "tech_error":
                    retry_count = int(item["retry_count"] or 0) + 1
                    delay = self._delay_for(retry_count)
                    if current + delay >= int(item["expires_at"]):
                        mark_notification_expired(
                            self.db_path, item_id, "steal_liveness_unavailable"
                        )
                        actions.append(f"expired:{item_id}")
                    else:
                        mark_notification_retry(
                            self.db_path, item_id, retry_count, current + delay,
                            last_error="steal_liveness_unavailable",
                        )
                        actions.append(f"retry:{item_id}:{delay}")
                    continue
                # Re-check latest rules/keywords after liveness before the actual send.
                invalid_after = self._steal_sync_invalid(item, self._latest_rules(), current)
                if invalid_after:
                    mark_notification_failed(self.db_path, item_id, "cancelled", invalid_after)
                    actions.append(f"cancelled:{item_id}")
                    continue
            elif await self._abandon_if_delayed_invalid(item, current):
                mark_notification_invalid(self.db_path, item_id)
                actions.append(f"expired_invalid:{item_id}")
                logger.info("延迟通知（队列 #%s）社区共识已失效/售罄，已放弃发送", item_id)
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
            try:
                if self.card_delivery is not None and item.get("card_id"):
                    raw_delivery = await self.card_delivery.deliver(item)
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
                confirmed = mark_notification_sent(
                    self.db_path, item_id, current,
                    expected_version=_safe_int(item.get("version")),
                    expected_claimed_at=_safe_int(item.get("claimed_at")),
                    sent_unit_price=item.get("unit_price"),
                )
                if confirmed:
                    if self.heartbeat is not None and not is_broadcast_queue_item(item):
                        try:
                            if kind == "steal_alert":
                                # Radar alert success only notes notify success, never
                                # advances last_product_delivered_ts.
                                self.heartbeat.note_notify_success(current)
                            else:
                                self.heartbeat.note_product_delivered(current)
                        except Exception:  # pragma: no cover - defensive
                            logger.debug("更新最近商品送达时间失败", exc_info=True)
                    actions.append(f"sent:{item_id}")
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
                mark_notification_failed(self.db_path, item_id, final_status, reason[:1000])
                if status == "migrated" and is_broadcast_queue_item(item):
                    await self._notify_owner_migration(item, delivery)
                actions.append(f"{final_status}:{item_id}")
                logger.warning("通知发送永久失败（队列 #%s，%s）：%s", item_id, final_status, desc[:120])
                continue
            if status == "rate_limited":
                retry_after = max(1, int(_safe_int(delivery.get("retry_after")) or 60))
                next_retry = current + retry_after
                reason = f"rate_limited:{retry_after}s;{desc}"[:1000]
                if next_retry >= int(item["expires_at"]):
                    mark_notification_expired(self.db_path, item_id, reason)
                    actions.append(f"expired:{item_id}")
                    logger.warning(
                        "Telegram 限流等待（%ds）超过队列 #%s 有效期，已终止", retry_after, item_id
                    )
                    continue
                mark_notification_retry(
                    self.db_path, item_id, int(item["retry_count"] or 0) + 1, next_retry,
                    last_error=reason,
                )
                actions.append(f"retry:{item_id}:{retry_after}")
                logger.warning(
                    "Telegram 限流（队列 #%s），严格遵守 Retry-After=%ds，最早 %d 后重试",
                    item_id, retry_after, next_retry,
                )
                continue
            retry_count = int(item["retry_count"] or 0) + 1
            delay = self._delay_for(retry_count)
            reason = f"{status}:{desc}"[:1000]
            if current + delay >= int(item["expires_at"]):
                mark_notification_expired(self.db_path, item_id, reason)
                actions.append(f"expired:{item_id}")
                logger.warning("通知发送失败且重试将过期（队列 #%s），已标记过期丢弃", item_id)
                continue
            mark_notification_retry(self.db_path, item_id, retry_count, current + delay, last_error=reason)
            actions.append(f"retry:{item_id}:{delay}")
            logger.warning(
                "通知发送失败（队列 #%s，第 %d 次），%d 秒后重试（过期即丢弃）",
                item_id, retry_count, delay,
            )
        return actions

    async def _process_wecom_due(self, current: int) -> list[str]:
        actions: list[str] = []
        cfg = self.wecom_settings
        if self.wecom_client is None or cfg is None:
            return actions
        if not wecom_allowed_to_send(cfg, self.wecom_client):
            return actions
        processed = 0
        due = fetch_due_notifications(
            self.db_path, current, limit=self.max_wecom_per_tick, channel="wecom"
        )
        for queued in due:
            if processed >= self.max_wecom_per_tick:
                break
            item_id = int(queued["id"])
            claimed = claim_due_notification(self.db_path, item_id, current, channel="wecom")
            if claimed is None:
                continue
            processed += 1
            item = claimed
            expected_version = _safe_int(item.get("version")) or 1
            expected_claimed_at = _safe_int(item.get("claimed_at")) or 0
            kind = str(item.get("kind") or "").strip().lower()

            def _strict_terminal(status: str, reason: str) -> bool:
                return mark_wecom_notification_terminal(
                    self.db_path, item_id, status, reason,
                    expected_version=expected_version,
                    expected_claimed_at=expected_claimed_at,
                )

            if not is_wecom_queue_item(item):
                _strict_terminal("cancelled", "wecom_unknown_kind")
                actions.append(f"wecom_cancelled:{item_id}")
                continue
            if current >= int(item["expires_at"]):
                _strict_terminal("expired", "wecom_expired")
                actions.append(f"wecom_expired:{item_id}")
                continue
            latest_rules = self._latest_rules()
            if kind == WECOM_STEAL_KIND:
                steal_invalid = self._steal_sync_invalid(item, latest_rules, current)
                invalid_reason = self._safe_wecom_reason(
                    steal_invalid, "steal_liveness_unavailable"
                )
                if steal_invalid:
                    _strict_terminal("cancelled", invalid_reason)
                    actions.append(f"wecom_cancelled:{item_id}")
                    continue
            if self._blb_public_disabled(item, latest_rules):
                _strict_terminal("cancelled", "below_lower_bound_public_disabled")
                actions.append(f"wecom_cancelled:{item_id}")
                continue
            if kind == WECOM_WATCH_KIND and not self._wecom_watch_enabled():
                _strict_terminal("cancelled", "watch_broadcast_disabled")
                actions.append(f"wecom_cancelled:{item_id}")
                continue
            if kind == WECOM_WATCH_KIND:
                invalid_reason = self._watch_queue_invalid(item)
                if invalid_reason:
                    invalid_reason = self._safe_wecom_reason(invalid_reason, "wecom_invalid_watch")
                    _strict_terminal("cancelled", invalid_reason)
                    actions.append(f"wecom_cancelled:{item_id}")
                    logger.info("WeCom 关注提醒复核未通过（队列 #%s，%s），已取消", item_id, invalid_reason)
                    continue
                if await self._consensus_invalid(item):
                    _strict_terminal("expired_invalid", "wecom_consensus_invalid")
                    actions.append(f"wecom_expired_invalid:{item_id}")
                    logger.info("WeCom 关注提醒（队列 #%s）社区共识已失效，已放弃发送", item_id)
                    continue
            elif kind == WECOM_STEAL_KIND:
                state = await self._steal_liveness_state(item, current, force_refresh=True)
                if state == "dead":
                    _strict_terminal("cancelled", "steal_dead")
                    actions.append(f"wecom_cancelled:{item_id}")
                    continue
                if state == "tech_error":
                    new_retry = int(item.get("retry_count") or 0) + 1
                    delay = self._wecom_delay_for(new_retry)
                    if current + delay >= int(item["expires_at"]):
                        _strict_terminal("expired", "steal_liveness_unavailable")
                        actions.append(f"wecom_expired:{item_id}")
                    else:
                        updated = mark_wecom_notification_retry(
                            self.db_path, item_id, new_retry, current + delay,
                            expected_version=expected_version,
                            expected_claimed_at=expected_claimed_at,
                            last_error="steal_liveness_unavailable",
                        )
                        if updated:
                            actions.append(f"wecom_retry:{item_id}:{delay}")
                        else:
                            actions.append(f"wecom_unconfirmed:{item_id}")
                    continue
                after_rule = self._steal_sync_invalid(item, self._latest_rules(), current)
                if after_rule:
                    _strict_terminal(
                        "cancelled",
                        self._safe_wecom_reason(after_rule, "steal_liveness_unavailable"),
                    )
                    actions.append(f"wecom_cancelled:{item_id}")
                    continue
            elif await self._abandon_if_delayed_invalid(item, current):
                _strict_terminal("expired_invalid", "wecom_consensus_invalid")
                actions.append(f"wecom_expired_invalid:{item_id}")
                logger.info("WeCom 延迟通知（队列 #%s）社区共识已失效，已放弃发送", item_id)
                continue
            after_consensus = self._wecom_row_state_reason(
                item_id, expected_version, expected_claimed_at, current
            )
            if after_consensus:
                if after_consensus == "wecom_expired":
                    _strict_terminal("expired", "wecom_expired")
                    actions.append(f"wecom_expired:{item_id}")
                continue
            meta = parse_wecom_queue_meta(item.get("reply_markup_json"))
            if meta is None:
                _strict_terminal("cancelled", "wecom_invalid_payload")
                actions.append(f"wecom_cancelled:{item_id}")
                continue
            binding = wecom_binding_fingerprint(
                getattr(cfg, "wecom_corp_id", ""), getattr(cfg, "wecom_agent_id", None)
            )
            if str(meta.get("binding") or "") != binding:
                _strict_terminal("cancelled", "wecom_binding_changed")
                actions.append(f"wecom_cancelled:{item_id}")
                continue
            active = self._wecom_recipient_list(meta)
            if not active:
                _strict_terminal("cancelled", "wecom_recipients_removed")
                actions.append(f"wecom_cancelled:{item_id}")
                continue

            async def pre_post() -> str | None:
                now_pre = int(time.time())
                reason_pre = self._wecom_pre_post_reason(
                    item, expected_version, expected_claimed_at, now_pre
                )
                if reason_pre:
                    return reason_pre
                rules_pre = self._latest_rules()
                if self._blb_public_disabled(item, rules_pre):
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

            try:
                result = await self.wecom_client.send_card(
                    meta, recipients=active, pre_post_check=pre_post
                )
            except asyncio.CancelledError:
                raise
            except Exception:
                _strict_terminal("failed_permanent", "wecom_transport_failed")
                actions.append(f"wecom_failed:{item_id}")
                logger.warning("WeCom 发送异常（队列 #%s，原因=wecom_transport_failed）", item_id)
                continue
            if not isinstance(result, dict) or result.get("category") not in {
                "ok", "permanent", "retry", "rate_limit", "ambiguous", "cancelled"
            }:
                _strict_terminal("failed_permanent", "wecom_invalid_response")
                actions.append(f"wecom_failed:{item_id}")
                logger.warning("WeCom 返回格式异常（队列 #%s，原因=wecom_invalid_response）", item_id)
                continue
            category = str(result.get("category") or "")
            reason = self._safe_wecom_reason(result.get("reason"), "wecom_unknown")
            if category == "ok":
                accepted = int(_safe_int(result.get("accepted_count")) or 0)
                rejected = int(_safe_int(result.get("rejected_count")) or 0)
                note = reason if reason.startswith("wecom_partial:") else None
                confirmed = mark_wecom_notification_sent(
                    self.db_path, item_id, current,
                    expected_version=expected_version,
                    expected_claimed_at=expected_claimed_at,
                    note=note,
                )
                if confirmed:
                    if kind == WECOM_STEAL_KIND and self.heartbeat is not None:
                        try:
                            self.heartbeat.note_notify_success(current)
                        except Exception:
                            pass
                    actions.append(f"wecom_sent:{item_id}")
                    logger.info(
                        "WeCom 队列 #%s 已被接口受理（accepted=%d total=%d）",
                        item_id, accepted, accepted + rejected,
                    )
                else:
                    actions.append(f"wecom_unconfirmed:{item_id}")
                    logger.warning("WeCom 受理确认版本/领取标记不匹配（队列 #%s），未改写状态", item_id)
                continue
            if category == "cancelled":
                status = "expired" if reason == "wecom_expired" else "cancelled"
                confirmed = _strict_terminal(status, reason)
                actions.append(
                    (f"wecom_expired:{item_id}" if status == "expired" else f"wecom_cancelled:{item_id}")
                    if confirmed else f"wecom_unconfirmed:{item_id}"
                )
                continue
            if category == "permanent":
                final_reason = reason if reason != "wecom_unknown" else "wecom_permanent"
                _strict_terminal("failed_permanent", final_reason)
                actions.append(f"wecom_failed:{item_id}")
                logger.warning("WeCom 永久失败（队列 #%s，原因=%s）", item_id, final_reason)
                continue
            # retry / rate_limit / ambiguous (never immediately resend; same payload/type).
            retry_count_before = int(item.get("retry_count") or 0)
            unknown_code = _safe_int(result.get("unknown_code"))
            if unknown_code is not None and retry_count_before >= WECOM_MAX_UNKNOWN_RETRIES:
                final_reason = f"wecom_code:{unknown_code}"
                _strict_terminal("failed_permanent", final_reason)
                actions.append(f"wecom_failed:{item_id}")
                logger.warning("WeCom 未知码重试耗尽（队列 #%s，原因=%s）", item_id, final_reason)
                continue
            new_retry = retry_count_before + 1
            delay = self._wecom_delay_for(new_retry)
            if category == "rate_limit":
                retry_after = _safe_int(result.get("retry_after"))
                if retry_after is not None:
                    delay = max(delay, int(retry_after))
            next_retry = current + delay
            if next_retry >= int(item["expires_at"]):
                _strict_terminal("expired", reason)
                actions.append(f"wecom_expired:{item_id}")
                logger.warning("WeCom 重试超过有效期（队列 #%s，原因=%s），已终止", item_id, reason)
                continue
            updated = mark_wecom_notification_retry(
                self.db_path, item_id, new_retry, next_retry,
                expected_version=expected_version,
                expected_claimed_at=expected_claimed_at,
                last_error=reason,
            )
            if updated:
                actions.append(f"wecom_retry:{item_id}:{delay}")
                logger.warning(
                    "WeCom 发送未成功（队列 #%s，第 %d 次，原因=%s），%d 秒后按原卡片重试",
                    item_id, new_retry, reason, delay,
                )
            else:
                actions.append(f"wecom_unconfirmed:{item_id}")
        return actions

    async def process_due(self, now: int | None = None) -> list[str]:
        """Process expired entries and due pending sends. Returns action log strings."""
        current = int(time.time() if now is None else now)
        actions: list[str] = []
        expired = expire_notifications(self.db_path, current)
        if expired:
            actions.append(f"expired:{expired}")
        recovered = requeue_stale_claims(self.db_path, current, self.claim_timeout_seconds)
        if recovered:
            actions.append(f"recovered:{recovered}")
        if self.broadcast_chat_ids is not None:
            cancelled = cancel_removed_broadcasts(
                self.db_path,
                self.broadcast_chat_ids,
                current,
                watch_broadcast_enabled=self.watch_broadcast_enabled,
            )
            if cancelled:
                actions.append(f"cancelled:{cancelled}")
        rule_cancelled = self._cleanup_rule_based_tasks(current)
        if rule_cancelled:
            actions.append(f"cancelled:{rule_cancelled}")
        wecom_cancelled = self.cleanup_wecom_pending(current)
        if wecom_cancelled:
            actions.append(f"wecom_cancelled:{wecom_cancelled}")
        actions.extend(await self._process_tg_due(current))
        actions.extend(await self._process_wecom_due(current))
        return actions

    async def _run_tg_loop(self) -> None:
        while True:
            try:
                current = int(time.time())
                _ = expire_notifications(self.db_path, current)
                _ = requeue_stale_claims(self.db_path, current, self.claim_timeout_seconds)
                if self.broadcast_chat_ids is not None:
                    cancel_removed_broadcasts(
                        self.db_path,
                        self.broadcast_chat_ids,
                        current,
                        watch_broadcast_enabled=self.watch_broadcast_enabled,
                    )
                self._cleanup_rule_based_tasks(current)
                await self._process_tg_due(current)
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("通知队列任务异常（不影响 Webhook 服务）")
            self._wake_event.clear()
            try:
                await asyncio.wait_for(self._wake_event.wait(), timeout=self.poll_interval)
            except asyncio.TimeoutError:
                pass

    async def _run_wecom_loop(self) -> None:
        while True:
            try:
                current = int(time.time())
                self._cleanup_rule_based_tasks(current)
                self.cleanup_wecom_pending(current)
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
        tg_task = asyncio.create_task(self._run_tg_loop(), name="notify-dispatcher-tg")
        wecom_task = asyncio.create_task(self._run_wecom_loop(), name="notify-dispatcher-wecom")
        try:
            await asyncio.gather(tg_task, wecom_task)
        finally:
            for task in (tg_task, wecom_task):
                if not task.done():
                    task.cancel()
            await asyncio.gather(tg_task, wecom_task, return_exceptions=True)
