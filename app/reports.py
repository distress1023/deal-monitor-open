"""Family monthly savings report + gentle repurchase reminders (Phase 3.2).

Honest accounting rules:
  * cash spend = sum of valid purchase_history.cash_total_cents in the month;
  * expected rebates are reported on a separate line, never added to cash spend;
  * estimated savings are ONLY computed for purchases that have a reliable recent
    comparable market average (price_history same item/series, is_deleted=0, last 90 days);
    the comparable share is printed explicitly (e.g. 可比交易 6/8 笔);
  * repurchase reminders are gentle (<=3) and skipped while the category is in `low` or `muted`.
"""
from __future__ import annotations

import asyncio
import html as html_lib
import logging
import re
import time
from contextlib import closing
from datetime import datetime, timedelta, timezone
from typing import Any

from app.categories import CONTROLLED_CATEGORIES, valid_custom_categories
from app.db import connect, get_effective_category_state, update_purchase_reference

logger = logging.getLogger("deal_monitor.reports")

_REPORT_CUSTOM_STRIP_RE = re.compile(r"[<>{}`【】]")
_REPORT_CONTROL_RE = re.compile(r"[\x00-\x1f\x7f-\x9f]")


def _resolve_rules_once(rules: Any) -> Any:
    """Resolve an object or zero-arg getter exactly once; getter errors propagate."""
    if callable(rules):
        return rules()
    return rules


def _custom_categories_from_rules(rules: Any) -> dict[str, dict[str, Any]]:
    if rules is None:
        return {}
    if isinstance(rules, dict):
        raw = rules.get("custom_categories", {})
    else:
        raw = getattr(rules, "custom_categories", {})
    return valid_custom_categories(raw)


def _custom_report_group_name(value: Any) -> str:
    text = _REPORT_CONTROL_RE.sub(" ", str(value or ""))
    text = _REPORT_CUSTOM_STRIP_RE.sub("", text)
    text = re.sub(r"\s+", " ", text).strip()
    return text[:24] if text else "其他自定义"

BJ_TZ = timezone(timedelta(hours=8), name="Asia/Shanghai")
CASH_WINDOW_DAYS = 90
REFERENCE_WINDOW_DAYS = 90
REFERENCE_MIN_DAYS = 3
REFERENCE_ALGO_VERSION = "p1.1-daily-min-median-1"
_REFERENCE_PLACEHOLDERS = frozenset(
    {
        "",
        "unknown",
        "brand_unknown",
        "cat_unknown",
        "series_unknown",
        "unit_unknown",
        "none",
        "null",
        "n/a",
        "na",
        "无",
        "未知",
    }
)
DEFAULT_REPURCHASE_DAYS: dict[str, int] = {
    "oil": 45,
    "rice": 30,
    "paper": 35,
    "frozen": 25,
    "imported": 60,
}
NEED_GROUPS: tuple[tuple[str, str, tuple[str, ...]], ...] = (
    ("oil", "食用油", ("油-",)),
    ("rice", "大米", ("米-",)),
    ("paper", "抽纸/卷纸", ("纸品-抽纸", "纸品-卷纸")),
    ("frozen", "冷冻面点", ("面点-",)),
    ("imported", "进口洗护/牙膏", ("进口-",)),
)
REPORT_GROUPS: tuple[tuple[str, tuple[str, ...]], ...] = (
    ("早餐面点", ("面点-", "烘焙-")),
    ("生鲜冻肉", ("冻肉-", "半成品-")),
    ("乳品", ("乳品-",)),
    ("柴米油盐", ("米-", "面粉-", "油-", "调味-")),
    ("日用纸品", ("纸品-",)),
    ("进口洗护", ("进口-",)),
    ("其他", ()),
)
_MONTH_RE = re.compile(r"^(\d{4})-(0[1-9]|1[0-2])$")


def _now_ts(now: int | float | None = None) -> int:
    return int(time.time() if now is None else now)


def month_bounds(year: int, month: int) -> tuple[int, int]:
    start = datetime(int(year), int(month), 1, tzinfo=BJ_TZ)
    if int(month) == 12:
        end = datetime(int(year) + 1, 1, 1, tzinfo=BJ_TZ)
    else:
        end = datetime(int(year), int(month) + 1, 1, tzinfo=BJ_TZ)
    return int(start.timestamp()), int(end.timestamp())


def previous_month(year: int, month: int) -> tuple[int, int]:
    if int(month) <= 1:
        return int(year) - 1, 12
    return int(year), int(month) - 1


def default_month(now: int | float | None = None) -> tuple[int, int]:
    dt = datetime.fromtimestamp(_now_ts(now), BJ_TZ)
    return dt.year, dt.month


def parse_month_argument(args: Any, now: int | float | None = None) -> tuple[int, int] | None:
    """Parse [] -> current Beijing month; ['YYYY-MM'] -> that month; invalid -> None."""
    if isinstance(args, str):
        parts = args.split()
    elif isinstance(args, (list, tuple)):
        parts = [str(x) for x in args if str(x).strip()]
    else:
        parts = []
    if not parts:
        return default_month(now)
    text = parts[0].strip()
    match = _MONTH_RE.match(text)
    if not match:
        return None
    return int(match.group(1)), int(match.group(2))


def category_group(
    category: Any, custom_categories: dict[str, dict[str, Any]] | None = None
) -> str:
    cat = str(category or "").strip()
    if cat in set(CONTROLLED_CATEGORIES):
        for name, prefixes in REPORT_GROUPS:
            if name == "其他":
                continue
            if any(cat.startswith(prefix) for prefix in prefixes):
                return name
        return "其他"
    valid_custom = valid_custom_categories(custom_categories)
    if cat in valid_custom:
        return _custom_report_group_name(valid_custom[cat].get("report_group"))
    return "其他"


def repurchase_thresholds(rules: Any = None, overrides: dict[str, Any] | None = None) -> dict[str, int]:
    result = dict(DEFAULT_REPURCHASE_DAYS)
    configured: Any = None
    if isinstance(rules, dict):
        configured = rules.get("repurchase_days", rules)
    elif rules is not None:
        configured = getattr(rules, "repurchase_days", None)
    if isinstance(configured, dict):
        for key, value in configured.items():
            if key in result:
                try:
                    if int(value) > 0:
                        result[key] = int(value)
                except (TypeError, ValueError):
                    pass
    if isinstance(overrides, dict):
        for key, value in overrides.items():
            if key in result:
                try:
                    if int(value) > 0:
                        result[key] = int(value)
                except (TypeError, ValueError):
                    pass
    return result


def _purchase_cash_cents(p: dict[str, Any]) -> int:
    raw = p.get("cash_total_cents")
    if raw is not None:
        try:
            return max(0, int(raw))
        except (TypeError, ValueError):
            pass
    try:
        return max(0, int(round(float(p.get("actual_total_price") or 0) * 100)))
    except (TypeError, ValueError):
        return 0


def _valid_reference_field(value: Any) -> str:
    text = str(value or "").strip()
    if text.casefold() in _REFERENCE_PLACEHOLDERS:
        return ""
    return text


def compute_reference_baseline(
    db_path: str,
    *,
    bought_at: int,
    category: Any,
    brand: Any,
    product_key: Any,
    standard_unit_label: Any,
    exclude_price_history_id: int | None = None,
    tissue_size: Any = None,
    tissue_layers: Any = None,
) -> dict[str, Any]:
    """Frozen purchase-time reference baseline.

    Window is strictly [bought_at - 90d, bought_at), excluding the triggering quote.
    Same brand + same category + same series/product_key + same standard unit only;
    tissue paper priced per 100抽 additionally requires the same canonical tissue_size
    and tissue_layers as benchmark.query_local_stats (never cross-size);
    unknown/placeholder identity never matches. Per Beijing day take the lowest
    effective unit price, then the median across days; require >= 3 valid days.
    """
    cat = _valid_reference_field(category)
    br = _valid_reference_field(brand)
    pk = _valid_reference_field(product_key)
    label = _valid_reference_field(standard_unit_label)
    base = {"unit_price": None, "sample_days": 0, "algo_version": REFERENCE_ALGO_VERSION}
    if not cat or not br or not pk or not label:
        return base
    try:
        end_ts = int(bought_at)
    except (TypeError, ValueError):
        return base
    start_ts = end_ts - REFERENCE_WINDOW_DAYS * 86400
    sql = """
        SELECT effective_unit_price, created_at FROM price_history
        WHERE is_deleted = 0 AND created_at >= ? AND created_at < ?
          AND category = ? AND brand = ? AND product_key = ? AND standard_unit_label = ?
          AND effective_unit_price IS NOT NULL AND effective_unit_price > 0
    """
    params: list[Any] = [start_ts, end_ts, cat, br, pk, label]
    try:
        from app.calculator import is_tissue_size_sensitive, normalize_tissue_size

        size_sensitive = is_tissue_size_sensitive(cat, label)
    except Exception:
        normalize_tissue_size = None  # type: ignore[assignment]
        size_sensitive = False
    if size_sensitive:
        norm_size = (normalize_tissue_size(tissue_size) or "") if normalize_tissue_size else ""
        try:
            layers = int(tissue_layers) if tissue_layers not in (None, "") else 0
        except (TypeError, ValueError):
            layers = 0
        if layers < 0:
            layers = 0
        sql += " AND COALESCE(tissue_size, '') = ? AND COALESCE(tissue_layers, 0) = ?"
        params.extend([norm_size, layers])
    if exclude_price_history_id is not None:
        sql += " AND id != ?"
        params.append(int(exclude_price_history_id))
    with closing(connect(db_path)) as conn:
        rows = conn.execute(sql, tuple(params)).fetchall()
    daily_min: dict[int, float] = {}
    for row in rows:
        try:
            ts = int(row["created_at"])
            val = float(row["effective_unit_price"])
        except (TypeError, ValueError, KeyError):
            continue
        if not (val > 0 and val == val and val != float("inf")):
            continue
        day_key = (ts + 8 * 3600) // 86400  # Beijing natural day
        prev = daily_min.get(day_key)
        if prev is None or val < prev:
            daily_min[day_key] = val
    vals = sorted(daily_min.values())
    sample_days = len(vals)
    if sample_days < REFERENCE_MIN_DAYS:
        return {"unit_price": None, "sample_days": sample_days, "algo_version": REFERENCE_ALGO_VERSION}
    mid = sample_days // 2
    median = vals[mid] if sample_days % 2 else (vals[mid - 1] + vals[mid]) / 2.0
    return {
        "unit_price": round(float(median), 6),
        "sample_days": sample_days,
        "algo_version": REFERENCE_ALGO_VERSION,
    }


def get_or_freeze_purchase_reference(db_path: str, purchase: dict[str, Any]) -> dict[str, Any]:
    """Return frozen reference baseline; lazily compute+freeze for legacy rows."""
    algo = str(purchase.get("reference_algo_version") or "").strip()
    if algo:
        try:
            unit = float(purchase["reference_unit_price"]) if purchase.get("reference_unit_price") is not None else None
        except (TypeError, ValueError):
            unit = None
        try:
            days = int(purchase.get("reference_sample_days") or 0)
        except (TypeError, ValueError):
            days = 0
        return {"unit_price": unit, "sample_days": days, "algo_version": algo}
    ref = compute_reference_baseline(
        db_path,
        bought_at=int(purchase.get("bought_at") or 0),
        category=purchase.get("category"),
        brand=purchase.get("brand"),
        product_key=purchase.get("product_key"),
        standard_unit_label=purchase.get("standard_unit_label"),
        exclude_price_history_id=purchase.get("price_history_id"),
        tissue_size=purchase.get("tissue_size"),
        tissue_layers=purchase.get("tissue_layers"),
    )
    if purchase.get("id") is not None:
        try:
            update_purchase_reference(
                db_path,
                int(purchase["id"]),
                unit_price=ref["unit_price"],
                sample_days=int(ref["sample_days"]),
                algo_version=str(ref["algo_version"]),
            )
        except Exception:
            logger.debug("冻结历史月报参考基准失败（已忽略）", exc_info=True)
    purchase["reference_unit_price"] = ref["unit_price"]
    purchase["reference_sample_days"] = int(ref["sample_days"])
    purchase["reference_algo_version"] = str(ref["algo_version"])
    return ref


def _build_reminders(
    db_path: str, now: int, thresholds: dict[str, int], rules: Any = None
) -> list[dict[str, Any]]:
    disabled_categories = {
        str(item).strip()
        for item in (getattr(rules, "disabled_categories", ()) or ())
        if str(item).strip()
    } if rules is not None else set()
    builtin_categories = set(CONTROLLED_CATEGORIES)
    with closing(connect(db_path)) as conn:
        rows = conn.execute(
            "SELECT * FROM purchase_history WHERE is_deleted = 0 ORDER BY bought_at DESC, id DESC"
        ).fetchall()
    purchases = [dict(r) for r in rows]
    reminders: list[dict[str, Any]] = []
    for key, group_label, prefixes in NEED_GROUPS:
        latest = next(
            (
                p
                for p in purchases
                if str(p.get("category") or "").strip() in builtin_categories
                and any(str(p.get("category") or "").startswith(pref) for pref in prefixes)
            ),
            None,
        )
        if latest is None:
            continue
        threshold = int(thresholds.get(key, DEFAULT_REPURCHASE_DAYS[key]))
        try:
            bought_at = int(latest.get("bought_at") or 0)
        except (TypeError, ValueError):
            continue
        if bought_at <= 0:
            continue
        days = max(0, (int(now) - bought_at) // 86400)
        if days <= threshold:
            continue
        category = str(latest.get("category") or "").strip()
        if not category:
            continue
        if category in disabled_categories:
            continue
        state = get_effective_category_state(db_path, category, int(now))
        if state is not None and str(state.get("stock_mode") or "").lower() in {"low", "muted"}:
            continue
        label = str(latest.get("series_or_product") or latest.get("brand") or category.split("-", 1)[-1]).strip()
        command = f"缺货 {category}"
        text = f"上次买{label}已过去 {days} 天，快见底可发 {command}"
        reminders.append({
            "key": key,
            "group": group_label,
            "category": category,
            "label": label,
            "days": int(days),
            "threshold": threshold,
            "command": command,
            "text": text,
        })
    reminders.sort(key=lambda r: r["days"] - r["threshold"], reverse=True)
    return reminders[:3]


def build_monthly_report(
    db_path: str,
    year: int,
    month: int,
    *,
    now: int | float | None = None,
    rules: Any = None,
    thresholds: dict[str, Any] | None = None,
) -> dict[str, Any]:
    resolved_rules = _resolve_rules_once(rules)
    custom_categories = _custom_categories_from_rules(resolved_rules)
    current = _now_ts(now)
    start_ts, end_ts = month_bounds(year, month)
    with closing(connect(db_path)) as conn:
        rows = conn.execute(
            """
            SELECT * FROM purchase_history
            WHERE is_deleted = 0 AND bought_at >= ? AND bought_at < ?
            ORDER BY bought_at ASC, id ASC
            """,
            (start_ts, end_ts),
        ).fetchall()
    purchases = [dict(r) for r in rows]
    cash_total_cents = 0
    rebate_expected_cents = 0
    comparable_count = 0
    below_reference_total = 0.0
    above_reference_total = 0.0
    fixed_group_names = [name for name, _ in REPORT_GROUPS]
    group_stats = {name: {"name": name, "count": 0, "cash_cents": 0} for name in fixed_group_names}
    dynamic_group_names: set[str] = set()
    details: list[dict[str, Any]] = []
    for p in purchases:
        cash_cents = _purchase_cash_cents(p)
        cash_total_cents += cash_cents
        try:
            rebate_expected_cents += max(0, int(p.get("rebate_expected_cents") or 0))
        except (TypeError, ValueError):
            pass
        raw_cat = str(p.get("category") or "").strip()
        if raw_cat in set(CONTROLLED_CATEGORIES):
            group_name = category_group(raw_cat)
        elif raw_cat in custom_categories:
            group_name = category_group(raw_cat, custom_categories)
        else:
            group_name = "其他"
        if group_name not in group_stats:
            group_stats[group_name] = {"name": group_name, "count": 0, "cash_cents": 0}
            if group_name not in fixed_group_names:
                dynamic_group_names.add(group_name)
        group_stats[group_name]["count"] += 1
        group_stats[group_name]["cash_cents"] += cash_cents
        ref = get_or_freeze_purchase_reference(db_path, p)
        ref_unit = ref.get("unit_price")
        ref_days = int(ref.get("sample_days") or 0)
        comparable = False
        below = 0.0
        above = 0.0
        try:
            units = float(p.get("total_standard_units") or 0)
        except (TypeError, ValueError):
            units = 0.0
        try:
            eff_unit = float(p.get("effective_unit_price")) if p.get("effective_unit_price") is not None else None
        except (TypeError, ValueError):
            eff_unit = None
        if eff_unit is None and units > 0:
            rebate = int(p.get("rebate_expected_cents") or 0)
            eff_unit = max(0, cash_cents - rebate) / 100.0 / units
        if (
            ref_unit is not None
            and ref_days >= REFERENCE_MIN_DAYS
            and float(ref_unit) > 0
            and units > 0
            and eff_unit is not None
            and eff_unit > 0
        ):
            comparable = True
            comparable_count += 1
            diff = (float(ref_unit) - float(eff_unit)) * units
            if diff > 0:
                below = diff
                below_reference_total += diff
            elif diff < 0:
                above = -diff
                above_reference_total += -diff
        details.append({
            "id": p.get("id"),
            "brand": p.get("brand") or "",
            "series_or_product": p.get("series_or_product") or p.get("product_key") or "",
            "category": p.get("category") or "",
            "cash_total_cents": cash_cents,
            "effective_unit_price": eff_unit,
            "total_standard_units": units,
            "standard_unit_label": p.get("standard_unit_label") or "",
            "comparable": comparable,
            "reference_unit_price": ref_unit,
            "reference_sample_days": ref_days,
            "reference_algo_version": ref.get("algo_version"),
            "reference_status": "ok" if comparable else "样本不足",
            "savings": round(below, 2),
            "above_reference": round(above, 2),
        })
    thresholds_map = repurchase_thresholds(resolved_rules, thresholds)
    reminders = _build_reminders(db_path, current, thresholds_map, resolved_rules)
    ordered_group_names = [
        *fixed_group_names,
        *sorted(name for name in dynamic_group_names if name not in fixed_group_names),
    ]
    return {
        "year": int(year),
        "month": int(month),
        "label": f"{int(year):04d}-{int(month):02d}",
        "start_ts": start_ts,
        "end_ts": end_ts,
        "purchase_count": len(purchases),
        "cash_total_cents": cash_total_cents,
        "cash_total": cash_total_cents / 100.0,
        "rebate_expected_cents": rebate_expected_cents,
        "rebate_expected": rebate_expected_cents / 100.0,
        "comparable_count": comparable_count,
        "savings_total": round(below_reference_total, 2),
        "below_reference_total": round(below_reference_total, 2),
        "above_reference_total": round(above_reference_total, 2),
        "reference_algo_version": REFERENCE_ALGO_VERSION,
        "groups": [group_stats[name] for name in ordered_group_names],
        "reminders": reminders,
        "thresholds": thresholds_map,
        "purchases": details,
    }


def _esc(value: Any) -> str:
    return html_lib.escape(str(value if value is not None else ""), quote=True)


def format_monthly_report_messages(report: dict[str, Any]) -> list[str]:
    year = int(report.get("year") or 0)
    month = int(report.get("month") or 0)
    header = f"📊 <b>家庭省钱月报（{year:04d}-{month:02d}）</b>"
    if int(report.get("purchase_count") or 0) == 0:
        return [header + "\n\n本月暂无个人实买记录，不估算节省额。"]
    lines: list[str] = [
        header,
        "",
        f"实付现金支出：<b>¥{float(report.get('cash_total') or 0):.2f}</b>（{int(report.get('purchase_count') or 0)} 笔）",
    ]
    if int(report.get("rebate_expected_cents") or 0) > 0:
        lines.append(
            f"另含预计返卡/返利 <b>¥{float(report.get('rebate_expected') or 0):.2f}</b>（单独列示，不计入实付现金）"
        )
    comparable = int(report.get("comparable_count") or 0)
    total = int(report.get("purchase_count") or 0)
    below = float(report.get("below_reference_total", report.get("savings_total") or 0))
    above = float(report.get("above_reference_total") or 0)
    if above > 0:
        lines.append(f"可比交易 {comparable}/{total} 笔（按购买时点前90天同品牌同款基准）")
    else:
        lines.append(f"可比交易 {comparable}/{total} 笔，对比近期均价估算少花 <b>¥{below:.2f}</b>")
    lines.append(f"· 低于参考价合计：少花 <b>¥{below:.2f}</b>")
    lines.append(f"· 高于参考价合计：多花 <b>¥{above:.2f}</b>")
    lines.append(
        "<i>基准固定为购买前90天同品牌、同品类、同系列/规格、同标准单位的每日最低价中位数（≥3个有效日）；样本不足不计入可比，改价沿用原基准，无基准不硬编节省。</i>"
    )
    lines.extend(["", "<b>分大类</b>"])
    for group in report.get("groups") or []:
        lines.append(
            f"· {_esc(group.get('name'))}：{int(group.get('count') or 0)} 笔｜¥{int(group.get('cash_cents') or 0) / 100.0:.2f}"
        )
    reminders = report.get("reminders") or []
    if reminders:
        lines.extend(["", "<b>🔔 温和复购提醒</b>"])
        for rem in reminders[:3]:
            lines.append(
                f"· {_esc(rem.get('text'))}（可按 <code>{_esc(rem.get('command'))}</code> 标记缺货）"
            )
    return ["\n".join(lines)]


def _marker_key(year: int, month: int) -> str:
    return f"monthly_report:{int(year):04d}-{int(month):02d}"


def _has_marker(db_path: str, key: str) -> bool:
    with closing(connect(db_path)) as conn:
        row = conn.execute(
            "SELECT 1 FROM alert_dedup WHERE dedup_key = ? LIMIT 1", (key,)
        ).fetchone()
    return row is not None


def _write_marker(db_path: str, key: str, now: int) -> None:
    with closing(connect(db_path)) as conn:
        conn.execute(
            """
            INSERT INTO alert_dedup (dedup_key, last_unit_price, last_pushed_at)
            VALUES (?, NULL, ?)
            ON CONFLICT(dedup_key) DO UPDATE SET last_pushed_at = excluded.last_pushed_at
            """,
            (key, int(now)),
        )


async def maybe_send_monthly_report(
    db_path: str,
    sender: Any,
    *,
    now: int | float | None = None,
    rules: Any = None,
    thresholds: dict[str, Any] | None = None,
) -> str:
    """Once per Beijing month on day 1 at/after 10:00 send previous month's report.

    Returns one of: not_due | already_sent | empty_skipped | no_sender | send_failed | sent.
    Markers live in alert_dedup (`monthly_report:YYYY-MM`) so restarts never duplicate sends.
    """
    current = _now_ts(now)
    dt = datetime.fromtimestamp(current, BJ_TZ)
    if dt.day != 1 or dt.hour < 10:
        return "not_due"
    prev_year, prev_month = previous_month(dt.year, dt.month)
    key = _marker_key(prev_year, prev_month)
    if _has_marker(db_path, key):
        return "already_sent"
    resolved_rules = _resolve_rules_once(rules)
    report = build_monthly_report(
        db_path, prev_year, prev_month, now=current, rules=resolved_rules, thresholds=thresholds
    )
    if int(report.get("purchase_count") or 0) == 0:
        _write_marker(db_path, key, current)
        return "empty_skipped"
    if sender is None:
        return "no_sender"
    messages = format_monthly_report_messages(report)
    for message in messages:
        try:
            try:
                ok = bool(await sender.send_message(message, parse_mode="HTML"))
            except TypeError:
                ok = bool(await sender.send_message(message))
        except asyncio.CancelledError:
            raise
        except Exception:
            ok = False
        if not ok:
            return "send_failed"
    _write_marker(db_path, key, current)
    return "sent"


async def monthly_report_loop(
    db_path: str,
    sender: Any,
    *,
    interval_seconds: float = 30.0,
    rules: Any = None,
    thresholds: dict[str, Any] | None = None,
) -> None:
    while True:
        try:
            action = await maybe_send_monthly_report(
                db_path, sender, rules=rules, thresholds=thresholds
            )
            if action == "send_failed":
                await asyncio.sleep(min(600.0, max(60.0, interval_seconds * 10)))
                continue
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("月报定时任务异常（不影响其余服务）")
        await asyncio.sleep(max(1.0, float(interval_seconds)))
