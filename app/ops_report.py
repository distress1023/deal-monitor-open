"""Administrator daily operations report and runtime statistics (v1.1.24).

Pure local aggregation, formatting and delivery coordination. No model calls,
no external network access except the existing Telegram sender passed by main.
All report text uses aggregate counts and fixed Chinese labels only; raw
reasons, titles, URLs, contacts, user IDs, rule words and exception strings
are never rendered.
"""
from __future__ import annotations

import asyncio
import logging
import re
import sqlite3
import time
from contextlib import closing
from datetime import date, datetime, time as dtime, timedelta, timezone
from pathlib import Path
from typing import Any, Iterable

from app.db import STEAL_EVAL_PREFIX, STEAL_PUSH_PREFIX, connect

logger = logging.getLogger("deal_monitor.ops")

BJ_TZ = timezone(timedelta(hours=8))
ADMIN_DAILY_REPORT_HOUR = 8
ADMIN_DAILY_REPORT_MINUTE = 30
OPS_DAILY_PREFIX = "ops_daily:"
OPS_DAILY_RETRY_PREFIX = "ops_daily_retry:"
OPS_CAP_PREFIX = "ops_cap:"

OPS_DAILY_STATE_CLAIMED = 1
OPS_DAILY_STATE_SENT = 2
OPS_DAILY_STATE_FAILED = 3
OPS_DAILY_STATE_UNCERTAIN = 4

OPS_DAILY_MAX_ATTEMPTS = 3
OPS_DAILY_RETRY_BACKOFFS: tuple[int, ...] = (60, 300, 900)
MAX_TG_MESSAGE_CHARS = 4096

_LOGGER_UNCERTAIN_ONCE: set[str] = set()

_INTERNAL_KIND_PREFIXES = (
    "ops", "admin_report", "monthly_report", "monthly", "report", "heartbeat", "maintenance",
)
_NORMAL_PRIMARY_KINDS = frozenset({
    "hot", "normal", "price_drop", "spec_warning", "price_reference",
    "below_lower_bound", "drop",
})
_STEAL_PRIMARY_KINDS = frozenset({"steal_alert"})
_WATCH_PRIMARY_KINDS = frozenset({"watch_alert"})

_REASON_LABEL_RULES: tuple[tuple[str, str], ...] = (
    ("reason = 'global_product_excluded'", "全局排除"),
    ("reason LIKE 'price_scope_conflict%'", "价格口径冲突"),
    ("reason LIKE 'price_spec_ambiguous%'", "规格起价歧义"),
    ("reason LIKE 'price_spec_conflict%'", "规格价格冲突"),
    ("reason LIKE 'price_%'", "价格规格冲突"),
    ("reason LIKE 'dynamic_block%' OR decision = 'dropped_dynamic_block'", "动态屏蔽"),
    ("reason LIKE 'blacklist%' OR reason LIKE '%blacklist%'", "黑名单规则"),
    ("reason LIKE 'gate:%' OR decision = 'dropped_gate'", "门禁拦截"),
    ("reason LIKE 'non_import%' OR decision = 'dropped_non_import'", "非进口"),
    ("reason LIKE 'category_%' OR reason LIKE 'brand_%' OR decision = 'dropped_non_target'", "品类或品牌限制"),
    ("reason LIKE 'llm_%'", "模型异常"),
    ("reason LIKE 'unpriceable%' OR decision = 'dropped_unpriceable'", "无法核价"),
    ("decision = 'dropped_dedup' OR reason LIKE 'dedup%'", "重复线报"),
)
_REASON_LABEL_CASE_SQL = "CASE "
for _cond, _label in _REASON_LABEL_RULES:
    _REASON_LABEL_CASE_SQL += f"WHEN {_cond} THEN '{_label}' "
_REASON_LABEL_CASE_SQL += "ELSE '其他原因' END"

_DROPPED_BUCKET_SQL = (
    "CASE "
    "WHEN decision = 'dropped_dedup' THEN '去重' "
    "WHEN decision IN ('dropped_rule','dropped_dynamic_block') THEN '规则与动态' "
    "WHEN decision = 'dropped_gate' THEN '门禁' "
    "WHEN decision IN ('dropped_non_target','dropped_non_import') THEN '非目标或非进口' "
    "WHEN decision = 'dropped_unpriceable' THEN '无法核价' "
    "ELSE '其他' END"
)
_DROPPED_BUCKETS = ("去重", "规则与动态", "门禁", "非目标或非进口", "无法核价", "其他")


class OpsStatsUnavailable(RuntimeError):
    """Local aggregation could not read consistent data (busy/missing/error)."""


class OpsReportTooLong(ValueError):
    """Formatted report exceeds the Telegram single-message limit."""


def _beijing_now(now: int | float | None) -> datetime:
    return datetime.fromtimestamp(int(time.time() if now is None else now), BJ_TZ)


def _beijing_day_str(ts: int | float) -> str:
    return _beijing_now(ts).strftime("%Y-%m-%d")


def _parse_report_date(day: Any, now: int | float | None = None) -> date:
    if isinstance(day, date) and not isinstance(day, datetime):
        return day
    if isinstance(day, datetime):
        return day.astimezone(BJ_TZ).date() if day.tzinfo else day.date()
    text = str(day or "").strip().lower()
    today = _beijing_now(now).date()
    if text in {"today", "current", "今日", "今天", ""}:
        return today
    if text in {"yesterday", "昨日", "昨天"}:
        return today - timedelta(days=1)
    return datetime.strptime(text, "%Y-%m-%d").date()


def _day_bounds(day: date) -> tuple[int, int]:
    start_dt = datetime.combine(day, dtime.min, tzinfo=BJ_TZ)
    start = int(start_dt.timestamp())
    return start, start + 86400


def _is_daily_due(now: int | float) -> bool:
    dt = _beijing_now(now)
    return (dt.hour, dt.minute) >= (ADMIN_DAILY_REPORT_HOUR, ADMIN_DAILY_REPORT_MINUTE)


def next_admin_daily_run_at(now: int | float | None = None) -> int:
    """Next Beijing 08:30 timestamp strictly after ``now``."""
    current = int(time.time() if now is None else now)
    dt = _beijing_now(current)
    target = datetime.combine(dt.date(), dtime(ADMIN_DAILY_REPORT_HOUR, ADMIN_DAILY_REPORT_MINUTE), tzinfo=BJ_TZ)
    target_ts = int(target.timestamp())
    if current < target_ts:
        return target_ts
    return target_ts + 86400


def _format_hhmm(ts: int | None) -> str:
    if ts is None:
        return "—"
    return _beijing_now(ts).strftime("%H:%M")


def _format_rate(success: int, failed: int) -> str:
    denominator = int(success) + int(failed)
    if denominator <= 0:
        return "—"
    pct = 100.0 * int(success) / denominator
    if abs(pct - round(pct)) < 1e-9:
        return f"{int(round(pct))}%"
    return f"{pct:.1f}%"


def _ro_connect(db_path: str | Path, timeout: float) -> sqlite3.Connection:
    path = Path(str(db_path))
    if not path.exists():
        raise OpsStatsUnavailable("missing_database")
    wait = max(0.05, float(timeout))
    try:
        conn = sqlite3.connect(
            f"file:{path.as_posix()}?mode=ro", uri=True,
            timeout=wait, isolation_level=None,
        )
        conn.row_factory = sqlite3.Row
        conn.execute(f"PRAGMA busy_timeout={max(50, int(wait * 1000))}")
        conn.execute("PRAGMA query_only=ON")
        return conn
    except Exception as exc:
        raise OpsStatsUnavailable(type(exc).__name__) from exc


def _kind_lower(kind: Any) -> str:
    return str(kind or "").strip().lower()


def _is_internal_kind(kind: str) -> bool:
    if not kind:
        return False
    return any(kind == p or kind.startswith(p + ":") or kind.startswith(p + "_")
               for p in _INTERNAL_KIND_PREFIXES)


def _channel_for_kind(kind: str) -> str:
    if kind == "wecom" or kind.startswith("wecom:"):
        return "wecom"
    return "tg"


def _primary_group_for_kind(kind: str) -> str | None:
    if kind in _NORMAL_PRIMARY_KINDS:
        return "normal"
    if kind in _STEAL_PRIMARY_KINDS:
        return "steal"
    if kind in _WATCH_PRIMARY_KINDS:
        return "watch"
    return None


def _delivery_class(status: Any, last_error: Any) -> str:
    st = str(status or "").strip().lower()
    err = str(last_error or "").strip().lower()
    uncertain_markers = (
        "wecom_unknown", "wecom_unconfirmed", "wecom_cover_decision_unconfirmed",
        "unknown_result", "unconfirmed", "ambiguous", "partial", "timeout",
    )
    if st == "sent":
        if any(m in err for m in uncertain_markers):
            return "uncertain"
        return "success"
    if st in {"failed_permanent", "failed"}:
        return "failed"
    if st in {"cancelled", "expired", "expired_invalid", "migrated"}:
        return "cancelled_expired"
    if st in {"pending", "sending"}:
        if any(m in err for m in uncertain_markers):
            return "uncertain"
        return "pending"
    return "uncertain"


def _empty_delivery_channel() -> dict[str, Any]:
    return {
        "success": 0, "failed": 0, "cancelled_expired": 0,
        "pending": 0, "uncertain": 0, "total": 0,
        "success_rate": None,
    }


def _finalize_delivery_channel(channel: dict[str, Any]) -> None:
    channel["total"] = (
        int(channel["success"]) + int(channel["failed"])
        + int(channel["cancelled_expired"]) + int(channel["pending"])
        + int(channel["uncertain"])
    )
    denom = int(channel["success"]) + int(channel["failed"])
    channel["success_rate"] = (
        round(100.0 * int(channel["success"]) / denom, 1) if denom > 0 else None
    )


def aggregate_ops_report(
    db_path: str | Path,
    *,
    now: int | float | None = None,
    day: Any = "today",
    daily_llm_cap: int = 600,
    admin_chat_id: int | None = None,
    timeout: float = 1.0,
) -> dict[str, Any]:
    """Read-only, single-pass aggregation for the admin daily report or /ops."""
    started = time.monotonic()
    now_ts = int(time.time() if now is None else now)
    target_day = _parse_report_date(day, now=now_ts)
    day_str = target_day.isoformat()
    day_start, day_end = _day_bounds(target_day)
    now_dt = _beijing_now(now_ts)
    is_today = target_day == now_dt.date()
    current_hour = now_dt.hour
    mode = "today" if is_today else "yesterday"
    cap_value = max(0, int(daily_llm_cap))
    admin_id = int(admin_chat_id) if admin_chat_id is not None else None

    conn = _ro_connect(db_path, timeout)
    try:
        try:
            conn.execute("BEGIN")
            # A. Inbound / decision buckets.
            bucket_rows = conn.execute(
                """
                SELECT CASE
                    WHEN COALESCE(processing_status,'') = 'pending' THEN 'pending'
                    WHEN COALESCE(processing_status,'') = 'processing' THEN 'processing'
                    WHEN COALESCE(decision,'') GLOB 'dropped_*' THEN 'dropped'
                    WHEN COALESCE(decision,'') = 'analyzed' THEN 'analyzed'
                    WHEN COALESCE(decision,'') = 'sampled'
                         AND COALESCE(reason,'') = 'llm_cap_reached' THEN 'quota_skipped'
                    ELSE 'other'
                END AS bucket, COUNT(*) AS c
                FROM event_log
                WHERE created_at >= ? AND created_at < ?
                GROUP BY bucket
                """,
                (day_start, day_end),
            ).fetchall()
            buckets = {str(r["bucket"]): int(r["c"] or 0) for r in bucket_rows}
            pending_ev = buckets.get("pending", 0)
            processing_ev = buckets.get("processing", 0)
            dropped_total = buckets.get("dropped", 0)
            analyzed = buckets.get("analyzed", 0)
            quota_skipped_a = buckets.get("quota_skipped", 0)
            other = buckets.get("other", 0)
            received = pending_ev + processing_ev + dropped_total + analyzed + quota_skipped_a + other

            dropped_rows = conn.execute(
                f"""
                SELECT {_DROPPED_BUCKET_SQL} AS bucket, COUNT(*) AS c
                FROM event_log
                WHERE created_at >= ? AND created_at < ?
                  AND COALESCE(processing_status,'done') NOT IN ('pending','processing')
                  AND COALESCE(decision,'') GLOB 'dropped_*'
                GROUP BY bucket
                """,
                (day_start, day_end),
            ).fetchall()
            blocked_buckets = {k: 0 for k in _DROPPED_BUCKETS}
            for r in dropped_rows:
                key = str(r["bucket"])
                if key in blocked_buckets:
                    blocked_buckets[key] = int(r["c"] or 0)

            reason_rows = conn.execute(
                f"""
                SELECT {_REASON_LABEL_CASE_SQL} AS label, COUNT(*) AS c
                FROM event_log
                WHERE created_at >= ? AND created_at < ?
                  AND COALESCE(processing_status,'done') NOT IN ('pending','processing')
                  AND COALESCE(decision,'') GLOB 'dropped_*'
                GROUP BY label
                """,
                (day_start, day_end),
            ).fetchall()
            block_reasons = sorted(
                ({"label": str(r["label"]), "count": int(r["c"] or 0)} for r in reason_rows),
                key=lambda x: (-x["count"], x["label"]),
            )

            # B. Fixed 24 Beijing hour buckets (one grouped query, zero-filled).
            hourly_rows = conn.execute(
                """
                SELECT CAST(((created_at + 28800) % 86400) / 3600 AS INTEGER) AS hr,
                       COUNT(*) AS received,
                       SUM(CASE WHEN COALESCE(processing_status,'done') NOT IN ('pending','processing')
                                     AND COALESCE(decision,'') GLOB 'dropped_*'
                                THEN 1 ELSE 0 END) AS blocked
                FROM event_log
                WHERE created_at >= ? AND created_at < ?
                GROUP BY hr
                """,
                (day_start, day_end),
            ).fetchall()
            hourly_map = {int(r["hr"]): (int(r["received"] or 0), int(r["blocked"] or 0))
                          for r in hourly_rows}
            hourly: list[dict[str, Any]] = []
            for h in range(24):
                rec, blk = hourly_map.get(h, (0, 0))
                future = bool(is_today and h > current_hour)
                current = bool(is_today and h == current_hour)
                hourly.append({
                    "hour": h, "received": rec, "blocked": blk,
                    "complete": not future and not current,
                    "current": current, "future": future,
                })

            # C. Model usage, first-full marker and primary-flow cap skips.
            usage_row = conn.execute(
                "SELECT calls FROM llm_usage WHERE day = ?", (day_str,)
            ).fetchone()
            usage_calls = int(usage_row["calls"] or 0) if usage_row is not None else 0
            cap_row = conn.execute(
                "SELECT last_unit_price, last_pushed_at FROM alert_dedup WHERE dedup_key = ?",
                (OPS_CAP_PREFIX + day_str,),
            ).fetchone()
            first_full_ts: int | None = None
            first_full_cap: int | None = None
            if cap_row is not None:
                try:
                    first_full_cap = int(round(float(cap_row["last_unit_price"])))
                except (TypeError, ValueError):
                    first_full_cap = None
                try:
                    first_full_ts = int(cap_row["last_pushed_at"])
                except (TypeError, ValueError):
                    first_full_ts = None
            skip_row = conn.execute(
                """
                SELECT COUNT(*) AS c, MIN(processed_at) AS first_ts
                FROM event_log
                WHERE processing_status = 'done' AND reason = 'llm_cap_reached'
                  AND processed_at >= ? AND processed_at < ?
                """,
                (day_start, day_end),
            ).fetchone()
            skip_count = int(skip_row["c"] or 0)
            skip_first_ts = (
                int(skip_row["first_ts"])
                if skip_row is not None and skip_row["first_ts"] is not None else None
            )
            skip_unknown_row = conn.execute(
                """
                SELECT COUNT(*) AS c FROM event_log
                WHERE processing_status = 'done' AND reason = 'llm_cap_reached'
                  AND (processed_at IS NULL OR processed_at <= 0)
                """
            ).fetchone()
            skip_unknown_time = int(skip_unknown_row["c"] or 0)

            # D. Realtime backlog, same `now`, no date filter.
            ev_backlog = conn.execute(
                """
                SELECT processing_status AS ps, COUNT(*) AS c, MIN(created_at) AS mn
                FROM event_log
                WHERE COALESCE(processing_status,'') IN ('pending','processing')
                GROUP BY ps
                """
            ).fetchall()
            pending_events_now = 0
            processing_events_now = 0
            min_pending_event_ts: int | None = None
            for r in ev_backlog:
                ps = str(r["ps"] or "")
                if ps == "pending":
                    pending_events_now = int(r["c"] or 0)
                    min_pending_event_ts = (
                        int(r["mn"]) if r["mn"] is not None else None
                    )
                elif ps == "processing":
                    processing_events_now = int(r["c"] or 0)
            nq_backlog = conn.execute(
                """
                SELECT status, COUNT(*) AS c, MIN(created_at) AS mn
                FROM notify_queue
                WHERE status IN ('pending','sending')
                GROUP BY status
                """
            ).fetchall()
            pending_notify_now = 0
            sending_notify_now = 0
            min_pending_notify_ts: int | None = None
            for r in nq_backlog:
                st = str(r["status"] or "")
                if st == "pending":
                    pending_notify_now = int(r["c"] or 0)
                    min_pending_notify_ts = (
                        int(r["mn"]) if r["mn"] is not None else None
                    )
                elif st == "sending":
                    sending_notify_now = int(r["c"] or 0)
            expired_row = conn.execute(
                "SELECT COUNT(*) AS c FROM notify_queue WHERE status = 'pending' AND expires_at <= ?",
                (now_ts,),
            ).fetchone()
            expired_pending = int(expired_row["c"] or 0)
            oldest_pending_event_sec = (
                max(0, now_ts - min_pending_event_ts)
                if pending_events_now and min_pending_event_ts is not None else 0
            )
            oldest_pending_sec = (
                max(0, now_ts - min_pending_notify_ts)
                if pending_notify_now and min_pending_notify_ts is not None else 0
            )

            # E/F. Queue rows created in target day, aggregate only (no payload).
            nq_rows = conn.execute(
                """
                SELECT kind, status, last_error, chat_id,
                       CASE WHEN parent_queue_id IS NULL THEN 0 ELSE 1 END AS has_parent,
                       COUNT(*) AS c
                FROM notify_queue
                WHERE created_at >= ? AND created_at < ?
                GROUP BY kind, status, last_error, chat_id, has_parent
                """,
                (day_start, day_end),
            ).fetchall()
            radar_rows = conn.execute(
                "SELECT dedup_key, last_unit_price FROM alert_dedup WHERE dedup_key IN (?, ?)",
                (STEAL_EVAL_PREFIX + day_str, STEAL_PUSH_PREFIX + day_str),
            ).fetchall()
        except sqlite3.Error as exc:
            raise OpsStatsUnavailable(type(exc).__name__) from exc
        finally:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
    finally:
        try:
            conn.close()
        except Exception:
            pass

    radar_eval = 0
    radar_push = 0
    for r in radar_rows:
        try:
            cnt = max(0, int(round(float(r["last_unit_price"] or 0))))
        except (TypeError, ValueError, OverflowError):
            cnt = 0
        key = str(r["dedup_key"])
        if key == STEAL_EVAL_PREFIX + day_str:
            radar_eval = cnt
        elif key == STEAL_PUSH_PREFIX + day_str:
            radar_push = cnt

    primary = {
        "normal": {"queued": 0, "sent": 0},
        "steal": {"queued": 0, "sent": 0},
        "watch": {"queued": 0, "sent": 0},
    }
    tg = _empty_delivery_channel()
    wecom = _empty_delivery_channel()
    other_channel_tasks = 0
    for r in nq_rows:
        kind = _kind_lower(r["kind"])
        if _is_internal_kind(kind):
            continue
        status = str(r["status"] or "").strip().lower()
        count = int(r["c"] or 0)
        last_error = r["last_error"]
        chat_id = r["chat_id"]
        has_parent = bool(r["has_parent"])
        channel = _channel_for_kind(kind)
        # F. Channel delivery (includes broadcast and WeCom copies; one row = one task).
        cls = _delivery_class(status, last_error)
        target_ch = wecom if channel == "wecom" else tg
        target_ch[cls] += count
        # E. Unified admin TG non-broadcast primary tasks.
        group = None if (channel == "wecom" or kind.startswith("broadcast:")) else _primary_group_for_kind(kind)
        if group is not None and not has_parent:
            if admin_id is None or (isinstance(chat_id, int) and chat_id == admin_id):
                primary[group]["queued"] += count
                if status == "sent":
                    primary[group]["sent"] += count
                continue
        # Everything else is not part of the primary benchmark. Only standalone
        # non-primary rows are flagged as channel-only tasks; copies linked to a
        # primary row (broadcast/wecom parent_queue_id) are normal delivery copies.
        if not has_parent:
            other_channel_tasks += count

    _finalize_delivery_channel(tg)
    _finalize_delivery_channel(wecom)
    delivery_totals = {
        key: int(tg[key]) + int(wecom[key])
        for key in ("success", "failed", "cancelled_expired", "pending", "uncertain")
    }

    report: dict[str, Any] = {
        "mode": mode,
        "date": day_str,
        "date_label": target_day.strftime("%m/%d"),
        "generated_at": now_ts,
        "timezone": "Asia/Shanghai",
        "inbound": {
            "received": received,
            "blocked": dropped_total,
            "blocked_buckets": blocked_buckets,
            "pending": pending_ev,
            "processing": processing_ev,
            "analyzed": analyzed,
            "quota_skipped": quota_skipped_a,
            "other": other,
            "block_reasons": block_reasons,
            "hourly": hourly,
        },
        "model": {
            "usage_calls": usage_calls,
            "effective_cap": cap_value,
            "cap_disabled": cap_value <= 0,
            "first_full_ts": first_full_ts,
            "first_full_cap": first_full_cap,
            "first_full_known": bool(cap_value > 0 and first_full_ts is not None),
            "cap_skipped_count": skip_count,
            "cap_skipped_first_ts": skip_first_ts,
            "cap_skipped_unknown_time": skip_unknown_time,
            "radar_eval": radar_eval,
            "radar_push": radar_push,
        },
        "backlog": {
            "pending_events": pending_events_now,
            "processing_events": processing_events_now,
            "oldest_pending_event_sec": oldest_pending_event_sec,
            "pending_notify": pending_notify_now,
            "sending_notify": sending_notify_now,
            "oldest_pending_sec": oldest_pending_sec,
            "expired_pending": expired_pending,
        },
        "notifications": {
            "primary": primary,
            "other_channel_tasks": other_channel_tasks,
            "delivery": {
                "tg": tg,
                "wecom": wecom,
                "totals": delivery_totals,
            },
        },
        "meta": {
            "duration_ms": round((time.monotonic() - started) * 1000.0, 2),
            "timeout_seconds": float(timeout),
        },
    }
    return report


def build_ops_report(
    db_path: str | Path,
    *,
    now: int | float | None = None,
    day: Any = "today",
    daily_llm_cap: int = 600,
    admin_chat_id: int | None = None,
    timeout: float = 1.0,
) -> dict[str, Any]:
    return aggregate_ops_report(
        db_path, now=now, day=day, daily_llm_cap=daily_llm_cap,
        admin_chat_id=admin_chat_id, timeout=timeout,
    )


def build_ops_report_text(
    db_path: str | Path,
    *,
    now: int | float | None = None,
    day: Any = "today",
    daily_llm_cap: int = 600,
    admin_chat_id: int | None = None,
    timeout: float = 1.0,
) -> tuple[str, dict[str, Any]]:
    report = build_ops_report(
        db_path, now=now, day=day, daily_llm_cap=daily_llm_cap,
        admin_chat_id=admin_chat_id, timeout=timeout,
    )
    text = format_ops_report(report)
    validate_ops_report_text(text)
    return text, report


def _conclusion_lines(report: dict[str, Any]) -> list[str]:
    mode = report.get("mode") or "today"
    target_word = "昨天" if mode == "yesterday" else "今日"
    model = report.get("model") or {}
    backlog = report.get("backlog") or {}
    delivery = ((report.get("notifications") or {}).get("delivery") or {})
    lines: list[str] = []
    cap = int(model.get("effective_cap") or 0)
    calls = int(model.get("usage_calls") or 0)
    skips = int(model.get("cap_skipped_count") or 0)
    first_known = bool(model.get("first_full_known"))
    if cap > 0 and first_known:
        line = f"{target_word} {_format_hhmm(model.get('first_full_ts'))} 用满模型额度"
        if skips > 0:
            line += f"，主链路 {skips} 条未分析"
        lines.append(line)
    elif cap > 0 and calls >= cap:
        line = f"{target_word}模型额度达到上限（首次用满时间未知／部分覆盖）"
        if skips > 0:
            line += f"，主链路 {skips} 条未分析"
        lines.append(line)
    elif skips > 0:
        lines.append(f"{target_word}主链路 {skips} 条因额度未分析（首次用满时间未知／部分覆盖）")
    pending_notify = backlog.get("pending_notify")
    if pending_notify is not None and int(pending_notify) > 0:
        lines.append(
            f"当前待发 {int(pending_notify)} 条，最久等了 {int(backlog.get('oldest_pending_sec') or 0)} 秒"
        )
    pending_events = backlog.get("pending_events")
    if pending_events is not None and int(pending_events) > 0:
        lines.append(
            f"当前待分析 {int(pending_events)} 条，最久待分析 "
            f"{int(backlog.get('oldest_pending_event_sec') or 0)} 秒"
        )
    failed = int((delivery.get("tg") or {}).get("failed") or 0) + int(
        (delivery.get("wecom") or {}).get("failed") or 0
    )
    if failed > 0:
        lines.append(f"{target_word}渠道明确失败 {failed} 条")
    if not lines:
        lines.append("暂无额度触顶、队列积压或渠道明确失败")
    return lines


def format_ops_report(report: dict[str, Any]) -> str:
    """Render the complete plain-text report without truncation."""
    date_label = str(report.get("date_label") or "")
    mode = str(report.get("mode") or "today")
    header_suffix = "日报" if mode == "yesterday" else "今日"
    lines: list[str] = [f"📊 好价监控 · {date_label} {header_suffix}"]
    lines.extend(_conclusion_lines(report))
    lines.append("")

    inbound = report.get("inbound") or {}
    buckets = inbound.get("blocked_buckets") or {}
    lines.append(
        f"📥 收到 {int(inbound.get('received') or 0)} 条 · "
        f"主流程拦截 {int(inbound.get('blocked') or 0)} 条"
    )
    lines.append(
        " · ".join(f"{name} {int(buckets.get(name) or 0)}" for name in _DROPPED_BUCKETS)
    )
    lines.append(
        f"待分析 {int(inbound.get('pending') or 0)} · 处理中 {int(inbound.get('processing') or 0)}"
        f" · 已分析 {int(inbound.get('analyzed') or 0)}"
        f" · 额度跳过 {int(inbound.get('quota_skipped') or 0)}"
        f" · 其他 {int(inbound.get('other') or 0)}"
    )
    reason_parts = [
        f"{r['label']} {int(r['count'])}"
        for r in (inbound.get("block_reasons") or []) if int(r.get("count") or 0) > 0
    ]
    if reason_parts:
        lines.append("主要拦截原因：" + " · ".join(reason_parts))
    lines.append("按小时看 收到/拦截（北京时间）")
    hourly = inbound.get("hourly") or []
    tokens: list[str] = []
    for item in hourly:
        h = int(item.get("hour") or 0)
        if bool(item.get("future")):
            tokens.append(f"{h:02d} —")
        else:
            suffix = "*" if not bool(item.get("complete")) else ""
            tokens.append(f"{h:02d} {int(item.get('received') or 0)}/{int(item.get('blocked') or 0)}{suffix}")
    for idx in range(0, min(24, len(tokens)), 3):
        lines.append("   ".join(tokens[idx:idx + 3]))
    if mode == "today":
        lines.append("（* 当前小时未完；— 尚未到）")
    lines.append("")

    model = report.get("model") or {}
    cap = int(model.get("effective_cap") or 0)
    calls = int(model.get("usage_calls") or 0)
    if cap <= 0:
        model_line = f"🧠 模型 {calls}/0（已禁用）"
    else:
        model_line = f"🧠 模型 {calls}/{cap}"
        if bool(model.get("first_full_known")):
            at_cap = model.get("first_full_cap")
            cap_note = ""
            if at_cap is not None and int(at_cap) != cap:
                cap_note = f"（当时上限 {int(at_cap)}）"
            model_line += f" · 首次用满 {_format_hhmm(model.get('first_full_ts'))}{cap_note}"
        else:
            model_line += " · 首次用满 未知／部分覆盖（无当日达上限原子标记；当前上限仅供参考）"
    lines.append(model_line)
    skip_count = int(model.get("cap_skipped_count") or 0)
    skip_first = _format_hhmm(model.get("cap_skipped_first_ts")) if skip_count > 0 else "—"
    skip_line = f"主链路首次因额度跳过 {skip_first} · 共 {skip_count} 条"
    unknown_time = int(model.get("cap_skipped_unknown_time") or 0)
    if unknown_time > 0:
        skip_line += f"（处理时间未知 {unknown_time} 条）"
    lines.append(skip_line)
    primary = (report.get("notifications") or {}).get("primary") or {}
    def _pair(key: str) -> str:
        item = primary.get(key) or {}
        return f"{int(item.get('queued') or 0)}/{int(item.get('sent') or 0)}"
    lines.append("📣 主通知 入队/已发")
    lines.append(
        f"普通 {_pair('normal')} · 大漏 {_pair('steal')} · 关注 {_pair('watch')}"
    )
    lines.append(
        f"雷达评估 {int(model.get('radar_eval') or 0)} 次 · "
        f"确认入队 {int(model.get('radar_push') or 0)} 次"
    )
    other_channel = int((report.get("notifications") or {}).get("other_channel_tasks") or 0)
    if other_channel > 0:
        lines.append(f"另有独立其他渠道任务 {other_channel} 条（已计入渠道投递，不计入主通知基准）")
    lines.append("")

    delivery = (report.get("notifications") or {}).get("delivery") or {}
    tg = delivery.get("tg") or {}
    wecom = delivery.get("wecom") or {}
    totals = delivery.get("totals") or {}
    lines.append("📬 渠道投递（含广播副本）")
    lines.append(
        f"TG 成功 {int(tg.get('success') or 0)} · 失败 {int(tg.get('failed') or 0)} · "
        f"成功率 {_format_rate(int(tg.get('success') or 0), int(tg.get('failed') or 0))}"
    )
    lines.append(
        f"企微 成功 {int(wecom.get('success') or 0)} · 失败 {int(wecom.get('failed') or 0)} · "
        f"成功率 {_format_rate(int(wecom.get('success') or 0), int(wecom.get('failed') or 0))}"
    )
    lines.append(
        f"未决 {int(totals.get('pending') or 0)} · 取消或过期 {int(totals.get('cancelled_expired') or 0)}"
        f" · 未知 {int(totals.get('uncertain') or 0)}"
    )
    lines.append("仅按本地队列记录；接口受理不代表已读，部分受理/待确认计入未知。")
    lines.append("")

    backlog = report.get("backlog") or {}
    sample_dt = _beijing_now(report.get("generated_at"))
    lines.append(f"⏱ {sample_dt.strftime('%m/%d %H:%M')} 实时队列")
    lines.append(
        f"待分析 {int(backlog.get('pending_events') or 0)} · "
        f"处理中 {int(backlog.get('processing_events') or 0)} · "
        f"最久待分析 {int(backlog.get('oldest_pending_event_sec') or 0)} 秒"
    )
    lines.append(
        f"待发 {int(backlog.get('pending_notify') or 0)} · "
        f"发送中 {int(backlog.get('sending_notify') or 0)} · "
        f"最久待发 {int(backlog.get('oldest_pending_sec') or 0)} 秒"
    )
    expired_pending = int(backlog.get("expired_pending") or 0)
    if expired_pending > 0:
        lines.append(f"过期仍待发 {expired_pending} 条（待清理，不自动清理）")
    text = "\n".join(lines)
    validate_ops_report_text(text)
    return text


def validate_ops_report_text(text: str) -> None:
    value = str(text or "")
    if not value.strip():
        raise OpsReportTooLong("empty_report")
    if len(value) > MAX_TG_MESSAGE_CHARS:
        raise OpsReportTooLong("report_too_long")
    if any(ch in value for ch in ("\x00", "\r")):
        raise OpsReportTooLong("invalid_control")


# ---------------------------------------------------------------------------
# Automatic daily delivery markers and sending
# ---------------------------------------------------------------------------
def _ops_daily_keys(day_str: str) -> tuple[str, str]:
    return OPS_DAILY_PREFIX + day_str, OPS_DAILY_RETRY_PREFIX + day_str


def _flag_key(day_str: str) -> str:
    return f"ops_daily_warned:{day_str}"


def _read_marker_state(db_path: str | Path, key: str) -> tuple[int | None, int | None, str | None]:
    """Return (state, timestamp, error) or (None,None,None) if absent."""
    try:
        with closing(connect(db_path, timeout=1.0)) as conn:
            row = conn.execute(
                "SELECT last_unit_price, last_pushed_at FROM alert_dedup WHERE dedup_key = ?",
                (key,),
            ).fetchone()
        if row is None:
            return None, None, None
        try:
            state = int(round(float(row["last_unit_price"])))
        except (TypeError, ValueError):
            state = None
        try:
            ts = int(row["last_pushed_at"])
        except (TypeError, ValueError):
            ts = None
        return state, ts, None
    except Exception as exc:
        return None, None, type(exc).__name__


def _read_retry_state(db_path: str | Path, key: str) -> tuple[int, int, str | None]:
    try:
        with closing(connect(db_path, timeout=1.0)) as conn:
            row = conn.execute(
                "SELECT last_unit_price, last_pushed_at FROM alert_dedup WHERE dedup_key = ?",
                (key,),
            ).fetchone()
        if row is None:
            return 0, 0, None
        count = max(0, int(round(float(row["last_unit_price"] or 0))))
        next_retry = int(row["last_pushed_at"] or 0)
        return count, next_retry, None
    except Exception as exc:
        return 0, 0, type(exc).__name__


def _claim_ops_daily(
    db_path: str | Path, key: str, retry_key: str, now: int,
    *, max_attempts: int = OPS_DAILY_MAX_ATTEMPTS, timeout: float = 1.0,
) -> tuple[str, int]:
    """Atomically claim today's report slot after stats have been built.

    Returns (outcome, state) where outcome is 'claimed', 'already_sent',
    'already_claimed', 'already_uncertain', 'retry_backoff', 'failed_exhausted',
    or 'unavailable'.
    """
    try:
        with closing(connect(db_path, timeout=max(0.2, float(timeout)))) as conn:
            try:
                conn.execute("BEGIN IMMEDIATE")
                row = conn.execute(
                    "SELECT last_unit_price, last_pushed_at FROM alert_dedup WHERE dedup_key = ?",
                    (key,),
                ).fetchone()
                state = None
                if row is not None:
                    try:
                        state = int(round(float(row["last_unit_price"])))
                    except (TypeError, ValueError):
                        state = None
                if row is None:
                    conn.execute(
                        "INSERT INTO alert_dedup (dedup_key, last_unit_price, last_pushed_at) "
                        "VALUES (?, ?, ?)",
                        (key, float(OPS_DAILY_STATE_CLAIMED), int(now)),
                    )
                    conn.execute("COMMIT")
                    return "claimed", OPS_DAILY_STATE_CLAIMED
                if state == OPS_DAILY_STATE_SENT:
                    conn.execute("COMMIT")
                    return "already_sent", state
                if state == OPS_DAILY_STATE_UNCERTAIN:
                    conn.execute("COMMIT")
                    return "already_uncertain", state
                if state == OPS_DAILY_STATE_CLAIMED:
                    conn.execute("COMMIT")
                    return "already_claimed", state
                if state == OPS_DAILY_STATE_FAILED:
                    retry_row = conn.execute(
                        "SELECT last_unit_price, last_pushed_at FROM alert_dedup WHERE dedup_key = ?",
                        (retry_key,),
                    ).fetchone()
                    retry_count = 0
                    next_retry = 0
                    if retry_row is not None:
                        try:
                            retry_count = max(0, int(round(float(retry_row["last_unit_price"] or 0))))
                        except (TypeError, ValueError):
                            retry_count = 0
                        try:
                            next_retry = int(retry_row["last_pushed_at"] or 0)
                        except (TypeError, ValueError):
                            next_retry = 0
                    if retry_count >= int(max_attempts):
                        conn.execute("COMMIT")
                        return "failed_exhausted", state
                    if next_retry > int(now):
                        conn.execute("COMMIT")
                        return "retry_backoff", state
                    cur = conn.execute(
                        "UPDATE alert_dedup SET last_unit_price = ?, last_pushed_at = ? "
                        "WHERE dedup_key = ? AND last_unit_price = ?",
                        (float(OPS_DAILY_STATE_CLAIMED), int(now), key,
                         float(OPS_DAILY_STATE_FAILED)),
                    )
                    if not cur.rowcount:
                        conn.execute("COMMIT")
                        return "already_claimed", state
                    conn.execute("COMMIT")
                    return "claimed", OPS_DAILY_STATE_CLAIMED
                # Unknown/corrupt state is treated conservatively as uncertain, never sent.
                conn.execute("COMMIT")
                return "already_uncertain", state
            except Exception:
                try:
                    conn.execute("ROLLBACK")
                except Exception:
                    pass
                raise
    except Exception as exc:
        logger.debug("管理员日报抢占失败（%s）", type(exc).__name__)
        return "unavailable", -1


def _mark_ops_daily_result(
    db_path: str | Path, key: str, retry_key: str, now: int,
    *, state: int, retry_count: int | None = None,
    next_retry_at: int | None = None,
) -> bool:
    try:
        with closing(connect(db_path, timeout=1.0)) as conn:
            try:
                conn.execute("BEGIN IMMEDIATE")
                conn.execute(
                    "UPDATE alert_dedup SET last_unit_price = ?, last_pushed_at = ? "
                    "WHERE dedup_key = ?",
                    (float(state), int(now), key),
                )
                if state == OPS_DAILY_STATE_SENT:
                    conn.execute("DELETE FROM alert_dedup WHERE dedup_key = ?", (retry_key,))
                elif state == OPS_DAILY_STATE_FAILED and retry_count is not None:
                    conn.execute(
                        "INSERT INTO alert_dedup (dedup_key, last_unit_price, last_pushed_at) "
                        "VALUES (?, ?, ?) "
                        "ON CONFLICT(dedup_key) DO UPDATE SET "
                        "last_unit_price = excluded.last_unit_price, "
                        "last_pushed_at = excluded.last_pushed_at",
                        (retry_key, float(retry_count), int(next_retry_at or now)),
                    )
                conn.execute("COMMIT")
                return True
            except Exception:
                try:
                    conn.execute("ROLLBACK")
                except Exception:
                    pass
                raise
    except Exception as exc:
        logger.warning("管理员日报状态写回失败（%s）", type(exc).__name__)
        return False


def _warn_uncertain_once(db_path: str | Path, day_str: str, reason: str) -> None:
    marker = f"{db_path}:{day_str}:{reason}"
    if marker in _LOGGER_UNCERTAIN_ONCE:
        return
    _LOGGER_UNCERTAIN_ONCE.add(marker)
    logger.warning(
        "管理员日报发送结果不确定，已保留占位并停止自动重试，可手动 /ops 查询（日期=%s，类别=%s）",
        day_str, reason,
    )


def _classify_send_result(result: Any) -> tuple[str, int | None]:
    if result is None:
        return "uncertain", None
    if isinstance(result, bool):
        return ("sent", None) if result else ("definite_failure", None)
    if isinstance(result, dict):
        get = lambda key, default=None: result.get(key, default)
    else:
        get = lambda key, default=None: getattr(result, key, default)
    try:
        ok = bool(get("ok", False))
    except Exception:
        ok = False
    retry_after = get("retry_after", None)
    try:
        retry_after_i = int(retry_after) if retry_after is not None else None
    except (TypeError, ValueError):
        retry_after_i = None
    if retry_after_i is not None and retry_after_i < 0:
        retry_after_i = None
    if ok:
        return "sent", retry_after_i
    status = get("status_code", None)
    error_code = get("error_code", None)
    try:
        status_i = int(status) if status is not None else 0
    except (TypeError, ValueError):
        status_i = 0
    try:
        err_i = int(error_code) if error_code is not None else 0
    except (TypeError, ValueError):
        err_i = 0
    code = status_i or err_i
    # Explicit Telegram API rejections (client/config/rate limit) are definite non-acceptance.
    if code in {400, 401, 402, 403, 404, 405, 409, 413, 414, 422, 429}:
        return "definite_failure", retry_after_i
    # 4xx other than timeout/rate-limit: Telegram answered with a rejection.
    if 400 <= code < 500 and code not in {408, 429}:
        return "definite_failure", retry_after_i
    # 0 (transport/timeout), 408, 5xx, 200-without-ok: acceptance is uncertain.
    return "uncertain", retry_after_i


async def _send_ops_report_once(
    sender: Any, text: str, chat_id: int
) -> tuple[str, int | None]:
    """Send only to the bound admin private chat. Network ambiguity is uncertain."""
    send_result = getattr(sender, "send_message_result", None)
    try:
        if callable(send_result):
            try:
                raw = await send_result(text, parse_mode=None, chat_id=int(chat_id))
            except TypeError:
                try:
                    raw = await send_result(text, chat_id=int(chat_id))
                except TypeError:
                    raw = await send_result(text)
            return _classify_send_result(raw)
        send_plain = getattr(sender, "send_message", None)
        if not callable(send_plain):
            return "uncertain", None
        try:
            raw = await send_plain(text, parse_mode=None, chat_id=int(chat_id))
        except TypeError:
            try:
                raw = await send_plain(text, chat_id=int(chat_id))
            except TypeError:
                raw = await send_plain(text)
        if isinstance(raw, bool):
            return ("sent", None) if raw else ("definite_failure", None)
        return _classify_send_result(raw)
    except asyncio.CancelledError:
        raise
    except Exception:
        return "uncertain", None


async def maybe_send_admin_daily_report(
    db_path: str | Path,
    sender: Any,
    *,
    now: int | float | None = None,
    daily_llm_cap: int = 600,
    admin_chat_id: int | None = None,
    dry_run: bool = False,
    enabled: bool = True,
    timeout: float = 1.0,
    max_attempts: int = OPS_DAILY_MAX_ATTEMPTS,
) -> str:
    """Send yesterday's Beijing-day report once, only after 08:30 Beijing time.

    Returns actions such as disabled / dry_run / no_sender / no_admin_chat /
    not_due / already_sent / already_claimed / already_uncertain /
    retry_backoff / failed_exhausted / unavailable / report_too_long /
    send_failed / send_uncertain / sent.
    """
    current = int(time.time() if now is None else now)
    if not enabled:
        return "disabled"
    if dry_run:
        return "dry_run"
    if sender is None:
        return "no_sender"
    if admin_chat_id is None:
        return "no_admin_chat"
    try:
        admin_id = int(admin_chat_id)
    except (TypeError, ValueError):
        return "no_admin_chat"
    if admin_id <= 0:
        return "no_admin_chat"
    if not _is_daily_due(current):
        return "not_due"
    target_day = _parse_report_date("yesterday", now=current)
    day_str = target_day.isoformat()
    key, retry_key = _ops_daily_keys(day_str)

    state, _ts, err = _read_marker_state(db_path, key)
    if err:
        return "unavailable"
    if state == OPS_DAILY_STATE_SENT:
        return "already_sent"
    if state == OPS_DAILY_STATE_UNCERTAIN:
        _warn_uncertain_once(db_path, day_str, "previous_uncertain")
        return "already_uncertain"
    if state == OPS_DAILY_STATE_CLAIMED:
        _warn_uncertain_once(db_path, day_str, "previous_claimed")
        return "already_claimed"
    if state == OPS_DAILY_STATE_FAILED:
        retry_count, next_retry, retry_err = _read_retry_state(db_path, retry_key)
        if retry_err:
            return "unavailable"
        if retry_count >= int(max_attempts):
            return "failed_exhausted"
        if next_retry > current:
            return "retry_backoff"

    # Build the complete report BEFORE claiming the daily marker.
    try:
        report = await asyncio.to_thread(
            aggregate_ops_report,
            db_path, now=current, day=target_day,
            daily_llm_cap=daily_llm_cap, admin_chat_id=admin_id, timeout=timeout,
        )
        text = format_ops_report(report)
        validate_ops_report_text(text)
    except OpsReportTooLong:
        return "report_too_long"
    except OpsStatsUnavailable:
        return "unavailable"
    except Exception as exc:
        logger.warning("管理员日报聚合异常（%s），本次不发送", type(exc).__name__)
        return "unavailable"

    claim, _state = await asyncio.to_thread(
        _claim_ops_daily, db_path, key, retry_key, current,
        max_attempts=max_attempts, timeout=timeout,
    )
    if claim != "claimed":
        if claim == "already_claimed":
            _warn_uncertain_once(db_path, day_str, "claimed")
        elif claim == "already_uncertain":
            _warn_uncertain_once(db_path, day_str, "uncertain")
        return claim

    # Network request happens only after the claim transaction committed.
    outcome, retry_after = await _send_ops_report_once(sender, text, admin_id)
    if outcome == "sent":
        await asyncio.to_thread(
            _mark_ops_daily_result, db_path, key, retry_key, current,
            state=OPS_DAILY_STATE_SENT,
        )
        return "sent"
    if outcome == "uncertain":
        await asyncio.to_thread(
            _mark_ops_daily_result, db_path, key, retry_key, current,
            state=OPS_DAILY_STATE_UNCERTAIN,
        )
        _warn_uncertain_once(db_path, day_str, "send_uncertain")
        return "send_uncertain"

    # Definite non-acceptance: finite bounded retry with Retry-After support.
    retry_count, _next_retry, retry_err = await asyncio.to_thread(
        _read_retry_state, db_path, retry_key
    )
    if retry_err:
        retry_count = 0
    retry_count += 1
    base_delay = OPS_DAILY_RETRY_BACKOFFS[
        min(max(0, retry_count - 1), len(OPS_DAILY_RETRY_BACKOFFS) - 1)
    ]
    delay = max(int(base_delay), int(retry_after or 0))
    next_retry = int(current) + delay
    # Automatic retry for a given report never crosses the next Beijing midnight;
    # at midnight the target report date changes and old days are not backfilled.
    today_end = _day_bounds(_beijing_now(current).date())[1]
    next_retry = min(next_retry, max(int(current), today_end - 1))
    await asyncio.to_thread(
        _mark_ops_daily_result, db_path, key, retry_key, current,
        state=OPS_DAILY_STATE_FAILED, retry_count=retry_count,
        next_retry_at=next_retry,
    )
    return "send_failed"


async def admin_daily_report_loop(
    db_path: str | Path,
    sender: Any,
    *,
    daily_llm_cap: int = 600,
    admin_chat_id: int | None = None,
    dry_run: bool = False,
    enabled: bool = True,
    interval_seconds: float = 30.0,
    clock: Any = None,
    timeout: float = 1.0,
) -> None:
    """Background loop; checks immediately (can backfill yesterday once after 08:30)."""
    while True:
        try:
            now = int(clock() if callable(clock) else time.time())
            action = await maybe_send_admin_daily_report(
                db_path, sender, now=now, daily_llm_cap=daily_llm_cap,
                admin_chat_id=admin_chat_id, dry_run=dry_run, enabled=enabled,
                timeout=timeout,
            )
            if action in {"sent", "send_failed", "send_uncertain", "unavailable"}:
                logger.debug("管理员日报调度结果：%s", action)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            # Never propagate report failures into webhook/pricing/notification flows
            # and never emit a second alert loop from here.
            logger.warning("管理员日报定时任务异常（已忽略，类型=%s）", type(exc).__name__)
        await asyncio.sleep(max(1.0, float(interval_seconds)))
