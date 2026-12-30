"""v1.1.24 synthetic regression tests (admin daily report, runtime stats, R1-R3).

All brands, rules, recipients, broadcasts and model outputs are synthetic.
Fixed Beijing timestamps are used throughout; tests never touch production data.
"""
from __future__ import annotations

import asyncio
import json
import os
import re
import shutil
import sqlite3
import tempfile
import time
import unittest
from contextlib import closing
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

from app import main, ops_report, watches
from app.adapters.xianbao import parse_xianbao_payload
from app.calculator import compute_price
from app.cards import build_card_snapshot_data, render_card_plain
from app.config import DEFAULT_RULES_EXAMPLE, RuleSet, Settings, load_settings
from app.db import (
    DECISION_ANALYZED,
    DECISION_PENDING,
    _reserve_llm_call_conn,
    acquire_steal_claim,
    connect,
    get_event_row,
    init_db,
    insert_event,
    put_parse_cache,
    get_parse_cache,
    reserve_llm_call,
    reserve_steal_eval,
    steal_daily_counts,
)
from app.deal_validation import (
    GLOBAL_EXCLUDED_REASON,
    PRICE_SPEC_AMBIGUOUS,
    _extract_spec_tiers,
    _tier_price_map,
    detect_pre_model_price_conflict,
    global_product_exclusion_reason,
    sanitize_purchase_fields,
    validate_price_fields,
)
from app.llm_parser import LLMAnalysis
from app.models import RawDeal
from app.ops_report import (
    OPS_DAILY_STATE_CLAIMED,
    OPS_DAILY_STATE_FAILED,
    OPS_DAILY_STATE_SENT,
    OPS_DAILY_STATE_UNCERTAIN,
    OpsReportTooLong,
    OpsStatsUnavailable,
    aggregate_ops_report,
    build_ops_report_text,
    format_ops_report,
    next_admin_daily_run_at,
    validate_ops_report_text,
)
from app.telegram_bot import BOT_COMMANDS, HELP_TEXT, TelegramBot, parse_user_command
from app.wecom import _desc_line5

BJ = timezone(timedelta(hours=8))
CLEAN = "合成-清洁液"
ICE = "合成-冰淇淋"
TITLE = "甲牌清洁液 600ml×2瓶"
OWNER = 42
GROUP = -1001234567890


def bj(y: int, m: int, d: int, hh: int = 0, mm: int = 0, ss: int = 0) -> int:
    return int(datetime(y, m, d, hh, mm, ss, tzinfo=BJ).timestamp())


def _tempdir(case: unittest.TestCase) -> Path:
    path = Path(tempfile.mkdtemp(prefix="deal-monitor-p55-"))
    case.addCleanup(lambda: shutil.rmtree(path, True))
    return path


def _rules(*, global_cfg: dict | None = None) -> RuleSet:
    data = {
        "custom_categories": {
            CLEAN: {
                "unit_mode": "jin_or_liter", "range": [0.5, 300.0], "baseline": 50.0,
                "import_only": False, "report_group": "合成清洁", "description": "x",
            },
            ICE: {
                "unit_mode": "jin", "range": [1.0, 200.0], "baseline": 22.0,
                "import_only": False, "report_group": "合成冻品", "description": "x",
                "series_bindings": {"乐可": {"parent": "禾伊", "required_title": "经典乐可"}},
            },
        },
        "category_allowed_brands": {CLEAN: ["甲牌"], ICE: ["乐可", "禾伊"]},
        "category_blocked_terms": {CLEAN: ["坏词"], ICE: ["坏牌"]},
        "brand_aliases": {"乐可": ["KroTest", "经典乐可", "禾伊 经典乐可"]},
        "dairy_import_only": False, "strict_brand_whitelist": False,
    }
    if global_cfg is not None:
        data["global_product_exclusions"] = global_cfg
    return RuleSet.from_dict(data)


def _global_cfg() -> dict:
    return {
        "terms": ["甲牛", "Acme", "乙麦", "酥皮"],
        "series_only": {"category": ICE, "brand": "乐可", "parent_aliases": ["HeYi"]},
        "frozen_raw_pork": True,
    }


def _settings(tmp: Path, **overrides) -> Settings:
    data = dict(
        dry_run=False, webhook_token="phase55-token", db_path=str(tmp / "deal.db"),
        log_dir=str(tmp / "logs"), rules_path=str(DEFAULT_RULES_EXAMPLE),
        tg_bot_token="test-bot-token", tg_allowed_chat_id=OWNER,
        tg_broadcast_chat_ids=(GROUP,), deepseek_api_key="test-key",
        deepseek_model="fake", daily_llm_cap=100, enable_photo_cards=False,
        enable_monthly_report=False, wecom_corp_id="ww1234567890abcdef",
        wecom_agent_id=1000002, wecom_secret="test-wecom-value-123",
        wecom_to_users=("Alice", "Bob"), wecom_proxy_url="",
    )
    data.update(overrides)
    return Settings(**data)


def _analysis_data(**overrides):
    data = {
        "is_target_deal": True, "category": CLEAN, "brand": "甲牌",
        "series_or_product": "清洁液", "brand_tier": "other", "platform": "合成商城",
        "price_scope": "order_total", "price_already_after_rebate": False,
        "final_cash_price": 27, "rebate_scope": "none", "rebate_cash_value": 0,
        "rebate_points_text": None, "rebate_desc": "", "unit_spec_value": 600,
        "unit_spec_unit": "ml", "packs_per_item": 2, "buy_quantity": 1,
        "tissue_layers": None, "tissue_size": None, "is_genuine_import": False,
        "import_origin_evidence": None, "evidence_quotes": ["27元"], "uncertainties": [],
        "parse_confidence": "high", "region_restriction": None, "how_to_buy": "",
        "risk_flags": [],
    }
    data.update(overrides)
    return data


def _analysis(**overrides) -> LLMAnalysis:
    return LLMAnalysis.model_validate(_analysis_data(**overrides))


def _deal(title: str, summary: str = "", **overrides) -> RawDeal:
    data = {
        "source": "xianbao_haodan", "title": title, "summary": summary,
        "content": f"{title}\n{summary}".strip(), "category_raw": "合成线报-食品",
        "price_raw": "27", "url": "https://www.smzdm.com/p/900560001/",
    }
    data.update(overrides)
    return RawDeal(**data)


def _event(
    db: str, created: int, decision: str, reason: str, *,
    processing_status: str = "done", processed_at: int | None = None,
    title: str = "SECRET_TITLE", payload: str = "SECRET_PAYLOAD",
) -> int:
    with closing(connect(db)) as conn:
        cur = conn.execute(
            "INSERT INTO event_log (source, raw_title, raw_payload, decision, reason, created_at, "
            "processing_status, processed_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            ("xianbao_zdm", title, payload, decision, reason, int(created),
             processing_status, processed_at),
        )
        return int(cur.lastrowid)


def _queue(
    db: str, kind: str | None, status: str, created: int, *,
    chat_id: int | None = OWNER, last_error: str | None = None,
    parent_queue_id: int | None = None, event_id: int | None = 1,
    watch_id: int | None = None, expires_at: int | None = None,
    html_text: str = "SECRET_HTML", sent_at: int | None = None,
) -> int:
    with closing(connect(db)) as conn:
        cur = conn.execute(
            "INSERT INTO notify_queue (event_id, chat_id, html_text, status, retry_count, "
            "expires_at, created_at, kind, last_error, parent_queue_id, watch_id, sent_at, version) "
            "VALUES (?, ?, ?, ?, 0, ?, ?, ?, ?, ?, ?, ?, 1)",
            (event_id, chat_id, html_text, status,
             int(expires_at if expires_at is not None else created + 3600),
             int(created), kind, last_error, parent_queue_id, watch_id, sent_at),
        )
        return int(cur.lastrowid)


def _marker(db: str, key: str) -> tuple[float, int] | None:
    with closing(connect(db)) as conn:
        row = conn.execute(
            "SELECT last_unit_price, last_pushed_at FROM alert_dedup WHERE dedup_key=?",
            (key,),
        ).fetchone()
    if row is None:
        return None
    return float(row["last_unit_price"]), int(row["last_pushed_at"])


class OpsAggregationPhase55Tests(unittest.TestCase):
    def _empty_db(self) -> str:
        tmp = _tempdir(self)
        db = str(tmp / "ops.db")
        init_db(db)
        return db

    def test_inbound_buckets_hour_buckets_month_boundary_and_zero_day(self):
        db = self._empty_db()
        day = date(2026, 5, 31)
        start, end = int(datetime(2026, 5, 31, 0, 0, tzinfo=BJ).timestamp()), int(datetime(2026, 6, 1, 0, 0, tzinfo=BJ).timestamp())
        cases = [
            (start + 60, "pending", "pending", "pending", None),
            (start + 120, "pending", "pending", "processing", None),
            (start + 3600, "dropped_dedup", "dedup", "done", start + 3601),
            (start + 3660, "dropped_rule", "blacklist:SECRET_RULE", "done", start + 3661),
            (start + 3720, "dropped_dynamic_block", "dynamic_block:SECRET_RULE", "done", start + 3721),
            (start + 3780, "dropped_gate", "gate:SECRET_RULE", "done", start + 3781),
            (start + 3840, "dropped_non_target", "category_invalid:SECRET", "done", start + 3841),
            (start + 3900, "dropped_non_import", "non_import:SECRET", "done", start + 3901),
            (start + 3960, "dropped_unpriceable", "price_scope_conflict", "done", start + 3961),
            (start + 4020, "dropped_unknown", "mystery_SECRET_reason", "done", start + 4021),
            (start + 23 * 3600 + 100, "analyzed", "ok", "done", start + 23 * 3600 + 200),
            (start + 23 * 3600 + 300, "sampled", "llm_cap_reached", "done", start + 23 * 3600 + 400),
            (start + 23 * 3600 + 500, "sampled", "other_sample", "done", start + 23 * 3600 + 600),
            (start + 23 * 3600 + 700, "unknown_decision", "SECRET_raw", "done", start + 23 * 3600 + 800),
        ]
        for created, dec, reason, ps, processed in cases:
            _event(db, created, dec, reason, processing_status=ps, processed_at=processed)
        # Outside-day events must not enter the target day.
        _event(db, end, "analyzed", "ok", processed_at=end)
        _event(db, start - 1, "analyzed", "ok", processed_at=start - 1)
        now = bj(2026, 6, 1, 9, 0)
        report = aggregate_ops_report(db, now=now, day="yesterday", daily_llm_cap=10, admin_chat_id=OWNER)
        ib = report["inbound"]
        self.assertEqual(report["date"], "2026-05-31")
        self.assertEqual(report["mode"], "yesterday")
        self.assertEqual(ib["received"], 14)
        self.assertEqual(ib["blocked"], 8)
        self.assertEqual(ib["pending"], 1)
        self.assertEqual(ib["processing"], 1)
        self.assertEqual(ib["analyzed"], 1)
        self.assertEqual(ib["quota_skipped"], 1)
        self.assertEqual(ib["other"], 2)
        buckets = ib["blocked_buckets"]
        self.assertEqual(buckets, {
            "去重": 1, "规则与动态": 2, "门禁": 1,
            "非目标或非进口": 2, "无法核价": 1, "其他": 1,
        })
        self.assertEqual(sum(buckets.values()), ib["blocked"])
        hourly = ib["hourly"]
        self.assertEqual(len(hourly), 24)
        self.assertEqual(sum(x["received"] for x in hourly), ib["received"])
        self.assertEqual(sum(x["blocked"] for x in hourly), ib["blocked"])
        self.assertEqual(hourly[0]["received"], 2)
        self.assertEqual(hourly[1]["received"], 8)
        self.assertEqual(hourly[1]["blocked"], 8)
        self.assertEqual(hourly[23]["received"], 4)
        self.assertTrue(all(x["complete"] for x in hourly))
        labels = {r["label"]: r["count"] for r in ib["block_reasons"]}
        self.assertEqual(labels.get("黑名单规则"), 1)
        self.assertEqual(labels.get("门禁拦截"), 1)
        self.assertEqual(labels.get("动态屏蔽"), 1)
        self.assertEqual(labels.get("价格口径冲突"), 1)
        self.assertEqual(labels.get("其他原因"), 1)
        text = format_ops_report(report)
        for secret in ("SECRET_TITLE", "SECRET_PAYLOAD", "SECRET_RULE", "SECRET_raw",
                       "mystery_SECRET_reason", "blacklist", "gate:", "dropped_"):
            self.assertNotIn(secret, text)
        for hh in range(24):
            self.assertIn(f"{hh:02d} ", text)
        self.assertLessEqual(len(text), 4096)
        # Zero day still displays zeros and dashes for zero denominators.
        zero = aggregate_ops_report(db, now=now, day=date(2026, 5, 29), daily_llm_cap=10, admin_chat_id=OWNER)
        self.assertEqual(zero["inbound"]["received"], 0)
        self.assertEqual(zero["inbound"]["blocked"], 0)
        zero_text = format_ops_report(zero)
        self.assertIn("收到 0 条 · 主流程拦截 0 条", zero_text)
        self.assertIn("成功率 —", zero_text)
        self.assertIn("05/29 日报", zero_text)
        # Today view: hours after current are '—', current hour marked incomplete,
        # totals still equal the sum of all numeric buckets (future buckets are zero).
        _event(db, bj(2026, 6, 1, 10, 5), "analyzed", "ok", processed_at=bj(2026, 6, 1, 10, 6))
        today = aggregate_ops_report(db, now=bj(2026, 6, 1, 10, 30), day="today", daily_llm_cap=10, admin_chat_id=OWNER)
        h10 = today["inbound"]["hourly"][10]
        h11 = today["inbound"]["hourly"][11]
        self.assertTrue(h10["current"])
        self.assertFalse(h10["complete"])
        self.assertTrue(h11["future"])
        self.assertEqual(sum(x["received"] for x in today["inbound"]["hourly"]), today["inbound"]["received"])
        today_text = format_ops_report(today)
        self.assertIn("10 1/0*", today_text)
        self.assertIn("11 —", today_text)
        self.assertIn("今日", today_text)
        self.assertIn("06/01 10:30 实时队列", today_text)

    def test_backlog_oldest_fields_future_expired_empty_and_lock_busy(self):
        db = self._empty_db()
        now = bj(2026, 6, 19, 9, 0)
        empty = aggregate_ops_report(db, now=now, day="yesterday", daily_llm_cap=10, admin_chat_id=OWNER)
        bl = empty["backlog"]
        self.assertEqual(bl["pending_events"], 0)
        self.assertEqual(bl["processing_events"], 0)
        self.assertEqual(bl["oldest_pending_event_sec"], 0)
        self.assertEqual(bl["pending_notify"], 0)
        self.assertEqual(bl["sending_notify"], 0)
        self.assertEqual(bl["oldest_pending_sec"], 0)
        self.assertEqual(bl["expired_pending"], 0)
        _event(db, now - 90, "pending", "pending", processing_status="pending")
        _event(db, now - 30, "pending", "pending", processing_status="processing")
        _queue(db, "normal", "pending", now - 46, expires_at=now + 1000)
        _queue(db, "normal", "sending", now - 120)
        _queue(db, "normal", "pending", now - 10, expires_at=now - 1)
        _queue(db, "normal", "sent", now - 500)
        _queue(db, "normal", "cancelled", now - 500)
        report = aggregate_ops_report(db, now=now, day="yesterday", daily_llm_cap=10, admin_chat_id=OWNER)
        bl = report["backlog"]
        self.assertEqual(bl["pending_events"], 1)
        self.assertEqual(bl["processing_events"], 1)
        self.assertEqual(bl["oldest_pending_event_sec"], 90)
        self.assertEqual(bl["pending_notify"], 2)
        self.assertEqual(bl["sending_notify"], 1)
        self.assertEqual(bl["oldest_pending_sec"], 46)
        self.assertEqual(bl["expired_pending"], 1)
        text = format_ops_report(report)
        self.assertIn("过期仍待发 1 条（待清理，不自动清理）", text)
        # Future created_at never makes the elapsed wait negative.
        db2 = self._empty_db()
        _queue(db2, "normal", "pending", now + 500)
        rep2 = aggregate_ops_report(db2, now=now, day="yesterday", daily_llm_cap=10, admin_chat_id=OWNER)
        self.assertEqual(rep2["backlog"]["oldest_pending_sec"], 0)
        self.assertEqual(rep2["backlog"]["pending_notify"], 1)
        # Read failure / lock busy is unavailable, never fake zero.
        lock_conn = connect(db2, timeout=1.0)
        try:
            lock_conn.execute("PRAGMA locking_mode=EXCLUSIVE")
            lock_conn.execute("BEGIN EXCLUSIVE")
            lock_conn.execute(
                "INSERT INTO llm_usage (day, calls, notified, updated_at) VALUES ('2026-06-18', 1, 0, ?)",
                (now,),
            )
            with self.assertRaises(OpsStatsUnavailable):
                aggregate_ops_report(db2, now=now, day="yesterday", daily_llm_cap=10,
                                     admin_chat_id=OWNER, timeout=0.05)
        finally:
            try:
                lock_conn.execute("ROLLBACK")
            except Exception:
                pass
            lock_conn.close()

    def test_llm_cap_marker_transactions_radar_old_days_and_skips(self):
        db = self._empty_db()
        day = "2026-06-18"
        t1, t2, t3 = bj(2026, 6, 18, 10, 0), bj(2026, 6, 18, 16, 42), bj(2026, 6, 18, 16, 45)
        ok1, calls1, cap1, hit1 = reserve_llm_call(db, day, 2, t1)
        self.assertTrue(ok1)
        self.assertEqual((calls1, cap1, hit1), (1, 2, False))
        self.assertIsNone(_marker(db, f"ops_cap:{day}"))
        ok2, calls2, cap2, hit2 = reserve_llm_call(db, day, 2, t2)
        self.assertTrue(ok2)
        self.assertEqual((calls2, cap2, hit2), (2, 2, False))
        marker2 = _marker(db, f"ops_cap:{day}")
        self.assertIsNotNone(marker2)
        self.assertEqual(marker2, (2.0, t2))
        ok3, calls3, _cap3, _hit3 = reserve_llm_call(db, day, 2, t3)
        self.assertFalse(ok3)
        self.assertEqual(calls3, 2)
        self.assertEqual(_marker(db, f"ops_cap:{day}"), (2.0, t2))  # first full time retained
        # cap=0 disabled: no reservation, no marker.
        db0 = self._empty_db()
        self.assertFalse(reserve_llm_call(db0, day, 0, t1)[0])
        self.assertIsNone(_marker(db0, f"ops_cap:{day}"))
        # Rollback of a reservation reaching cap rolls back the marker too.
        db_rb = self._empty_db()
        self.assertTrue(reserve_llm_call(db_rb, day, 2, t1)[0])
        conn = connect(db_rb, timeout=1.0)
        try:
            conn.execute("BEGIN IMMEDIATE")
            allowed, calls, _cap, _hit = _reserve_llm_call_conn(conn, day, 2, t2, mark_global_notified=False)
            self.assertTrue(allowed)
            self.assertEqual(calls, 2)
            self.assertIsNotNone(conn.execute(
                "SELECT 1 FROM alert_dedup WHERE dedup_key=?", (f"ops_cap:{day}",)
            ).fetchone())
            conn.execute("ROLLBACK")
        finally:
            conn.close()
        self.assertIsNone(_marker(db_rb, f"ops_cap:{day}"))
        with closing(connect(db_rb)) as check:
            self.assertEqual(
                check.execute("SELECT calls FROM llm_usage WHERE day=?", (day,)).fetchone()[0], 1
            )
        # Radar consuming the last remaining call marks first-full in the same transaction.
        db_rad = self._empty_db()
        self.assertTrue(reserve_llm_call(db_rad, day, 2, t1)[0])
        holder = acquire_steal_claim(db_rad, "xb:1", t2, ttl_seconds=60)
        self.assertIsNotNone(holder)
        res = reserve_steal_eval(
            db_rad, identity="xb:1", holder=holder, day=day,
            eval_cap=3, push_cap=3, llm_cap=2, now=t2,
        )
        self.assertTrue(res["ok"], res)
        self.assertEqual(res["llm_calls"], 2)
        self.assertEqual(_marker(db_rad, f"ops_cap:{day}"), (2.0, t2))
        radar_report = aggregate_ops_report(
            db_rad, now=bj(2026, 6, 19, 8, 30), day="yesterday",
            daily_llm_cap=2, admin_chat_id=OWNER,
        )
        self.assertEqual(radar_report["model"]["radar_eval"], 1)
        self.assertEqual(radar_report["model"]["radar_push"], 0)
        self.assertTrue(radar_report["model"]["first_full_known"])
        next_day_radar = aggregate_ops_report(
            db_rad, now=bj(2026, 6, 20, 8, 30), day="yesterday",
            daily_llm_cap=2, admin_chat_id=OWNER,
        )
        self.assertEqual(next_day_radar["model"]["radar_eval"], 0)
        # Parse cache read does not consume quota or create first-full markers.
        put_parse_cache(db_rad, "cache-key", llm_json="{}", llm_model="fake",
                        prompt_version="p", calc_version="c", now=t1)
        get_parse_cache(db_rad, "cache-key")
        self.assertEqual(_marker(db_rad, f"ops_cap:{day}"), (2.0, t2))
        # Skip events use processed_at day, first time and unknown processed_at separately.
        _event(db, bj(2026, 6, 18, 16, 45), "sampled", "llm_cap_reached", processed_at=t3)
        _event(db, bj(2026, 6, 18, 16, 46), "sampled", "llm_cap_reached", processed_at=t3 + 60)
        _event(db, bj(2026, 6, 18, 23, 59), "sampled", "llm_cap_reached", processed_at=bj(2026, 6, 19, 0, 1))
        _event(db, bj(2026, 6, 18, 12, 0), "sampled", "llm_cap_reached", processed_at=None)
        _event(db, bj(2026, 6, 18, 12, 1), "sampled", "llm_error", processed_at=t3)
        _event(db, bj(2026, 6, 18, 12, 2), "sampled", "llm_cap_reached",
               processing_status="pending", processed_at=t3)
        # Seed usage for old day without marker: must show unknown/partial, not a fake timestamp.
        with closing(connect(db_rb)) as conn:
            conn.execute(
                "INSERT INTO llm_usage (day, calls, notified, updated_at) VALUES (?, ?, 0, ?) "
                "ON CONFLICT(day) DO UPDATE SET calls=excluded.calls, updated_at=excluded.updated_at",
                (day, 2, t3),
            )
        report = aggregate_ops_report(db, now=bj(2026, 6, 19, 8, 30), day="yesterday",
                                      daily_llm_cap=2, admin_chat_id=OWNER)
        model = report["model"]
        self.assertTrue(model["first_full_known"])
        self.assertEqual(model["first_full_ts"], t2)
        self.assertEqual(model["first_full_cap"], 2)
        self.assertEqual(model["cap_skipped_count"], 2)
        self.assertEqual(model["cap_skipped_first_ts"], t3)
        self.assertEqual(model["cap_skipped_unknown_time"], 1)
        text = format_ops_report(report)
        self.assertIn("首次用满 16:42", text)
        self.assertIn("主链路首次因额度跳过 16:45 · 共 2 条（处理时间未知 1 条）", text)
        old_report = aggregate_ops_report(db_rb, now=bj(2026, 6, 19, 8, 30), day="yesterday",
                                          daily_llm_cap=2, admin_chat_id=OWNER)
        self.assertFalse(old_report["model"]["first_full_known"])
        old_text = format_ops_report(old_report)
        self.assertIn("未知／部分覆盖", old_text)
        self.assertNotIn("首次用满 16:", old_text)
        # Disabled cap zero wording.
        _event(db_rb, bj(2026, 6, 18, 9, 0), "analyzed", "ok", processed_at=bj(2026, 6, 18, 9, 1))
        disabled = aggregate_ops_report(db_rb, now=bj(2026, 6, 19, 8, 30), day="yesterday",
                                        daily_llm_cap=0, admin_chat_id=OWNER)
        self.assertIn("模型 2/0（已禁用）", format_ops_report(disabled))

    def test_primary_delivery_mapping_rates_partial_unknown_and_watch(self):
        db = self._empty_db()
        day = bj(2026, 6, 18, 0, 0)
        # One same product: primary private + broadcast + wecom row.
        _queue(db, "normal", "sent", day + 100, parent_queue_id=None, sent_at=day + 101)
        _queue(db, "broadcast:normal", "sent", day + 100, chat_id=GROUP, parent_queue_id=1, sent_at=day + 101)
        _queue(db, "wecom:normal", "sent", day + 100, chat_id=0, parent_queue_id=1, sent_at=day + 101)
        # Watch without event_id (patrol row) and its broadcast.
        _queue(db, "watch_alert", "sent", day + 200, event_id=None, watch_id=9, sent_at=day + 201)
        _queue(db, "broadcast:watch_alert", "failed_permanent", day + 200, chat_id=GROUP,
               event_id=None, watch_id=9, last_error="telegram_error", parent_queue_id=4)
        # Steal + wecom copy.
        _queue(db, "steal_alert", "sent", day + 300, event_id=None, sent_at=day + 301)
        _queue(db, "wecom:steal_alert", "cancelled", day + 300, chat_id=0,
               event_id=None, last_error="steal_expired")
        # WeCom partial accepted must be uncertain, not complete success.
        _queue(db, "wecom:normal", "sent", day + 400, chat_id=0,
               last_error="wecom_partial:1/2")
        # Ambiguous WeCom outcome pending with unknown marker -> uncertain, not pending.
        _queue(db, "wecom:normal", "pending", day + 410, chat_id=0,
               last_error="wecom_unknown:read_timeout")
        # Ordinary pending/sending/expired rows.
        _queue(db, "normal", "pending", day + 500, event_id=2)
        _queue(db, "normal", "sending", day + 501, event_id=2)
        _queue(db, "spec_warning", "expired", day + 502, event_id=3)
        _queue(db, "price_drop", "cancelled", day + 503, event_id=4)
        _queue(db, "wecom:normal", "expired_invalid", day + 504, chat_id=0)
        # Internal/non-product kinds are excluded.
        _queue(db, "ops_daily", "sent", day + 600, chat_id=OWNER)
        _queue(db, "monthly_report", "sent", day + 601, chat_id=OWNER)
        _queue(db, "heartbeat", "sent", day + 602, chat_id=OWNER)
        # Rows on other days are excluded from this day.
        _queue(db, "normal", "sent", day - 1, event_id=5, sent_at=day + 10)
        report = aggregate_ops_report(db, now=bj(2026, 6, 19, 8, 30), day="yesterday",
                                      daily_llm_cap=10, admin_chat_id=OWNER)
        primary = report["notifications"]["primary"]
        self.assertEqual(primary["normal"], {"queued": 5, "sent": 1})  # sent/pending/sending/spec_warning/price_drop
        self.assertEqual(primary["steal"], {"queued": 1, "sent": 1})
        self.assertEqual(primary["watch"], {"queued": 1, "sent": 1})
        delivery = report["notifications"]["delivery"]
        tg = delivery["tg"]
        wc = delivery["wecom"]
        self.assertEqual(tg["success"], 4)  # normal private + broadcast + watch + steal
        self.assertEqual(tg["failed"], 1)
        self.assertEqual(tg["cancelled_expired"], 2)  # expired + cancelled
        self.assertEqual(tg["pending"], 2)
        self.assertEqual(tg["uncertain"], 0)
        self.assertEqual(tg["success_rate"], 80.0)
        self.assertEqual(wc["success"], 1)
        self.assertEqual(wc["failed"], 0)
        self.assertEqual(wc["cancelled_expired"], 2)  # cancelled + expired_invalid
        self.assertEqual(wc["pending"], 0)
        self.assertEqual(wc["uncertain"], 2)  # partial sent + unknown pending
        self.assertEqual(wc["success_rate"], 100.0)
        self.assertEqual(report["notifications"]["other_channel_tasks"] > 0, True)
        text = format_ops_report(report)
        self.assertIn("普通 5/1 · 大漏 1/1 · 关注 1/1", text)
        self.assertIn("TG 成功 4 · 失败 1 · 成功率 80%", text)
        self.assertIn("企微 成功 1 · 失败 0 · 成功率 100%", text)
        self.assertIn("未决 2 · 取消或过期 4 · 未知 2", text)
        self.assertNotIn("ops_daily", text)
        self.assertNotIn("monthly_report", text)
        # Fixed sample rule: success 2 / failed 1 / cancelled 1 => 66.7%.
        db2 = self._empty_db()
        d2 = bj(2026, 6, 18, 1, 0)
        _queue(db2, "normal", "sent", d2 + 1, sent_at=d2 + 2)
        _queue(db2, "broadcast:normal", "sent", d2 + 3, chat_id=GROUP, sent_at=d2 + 4)
        _queue(db2, "normal", "failed_permanent", d2 + 5, last_error="x")
        _queue(db2, "normal", "cancelled", d2 + 6, last_error="x")
        rep2 = aggregate_ops_report(db2, now=bj(2026, 6, 19, 8, 30), day="yesterday",
                                    daily_llm_cap=10, admin_chat_id=OWNER)
        self.assertIn("TG 成功 2 · 失败 1 · 成功率 66.7%", format_ops_report(rep2))
        # Only-other-channel task set is clearly marked, not counted as primary.
        db3 = self._empty_db()
        _queue(db3, "wecom:normal", "sent", d2 + 10, chat_id=0, sent_at=d2 + 11)
        rep3 = aggregate_ops_report(db3, now=bj(2026, 6, 19, 8, 30), day="yesterday",
                                    daily_llm_cap=10, admin_chat_id=OWNER)
        self.assertEqual(sum(v["queued"] for v in rep3["notifications"]["primary"].values()), 0)
        self.assertGreater(rep3["notifications"]["other_channel_tasks"], 0)
        self.assertIn("其他渠道任务", format_ops_report(rep3))
        self.assertIn("TG 成功 0 · 失败 0 · 成功率 —", format_ops_report(rep3))

    def test_report_length_validation_and_performance_budget(self):
        self.assertEqual(validate_ops_report_text("ok"), None)
        with self.assertRaises(OpsReportTooLong):
            validate_ops_report_text("x" * 5000)
        with self.assertRaises(OpsReportTooLong):
            validate_ops_report_text("")
        db = self._empty_db()
        day = bj(2026, 6, 18, 0, 0)
        for i in range(120):
            _event(db, day + i * 60, "analyzed", "ok", processed_at=day + i * 60 + 1)
            _queue(db, "normal", "sent", day + i * 60 + 2, sent_at=day + i * 60 + 3)
        started = time.monotonic()
        report = aggregate_ops_report(db, now=bj(2026, 6, 19, 8, 30), day="yesterday",
                                      daily_llm_cap=10, admin_chat_id=OWNER)
        elapsed = time.monotonic() - started
        self.assertLess(elapsed, 3.0)
        self.assertLess(report["meta"]["duration_ms"], 3000)
        text = format_ops_report(report)
        self.assertLessEqual(len(text), 4096)
        self.assertGreaterEqual(len(text.splitlines()), 20)
        # Missing fields in old rows do not crash aggregation.
        with closing(connect(db)) as conn:
            conn.execute(
                "INSERT INTO notify_queue (event_id, chat_id, html_text, status, retry_count, "
                "expires_at, created_at, kind, version) VALUES (NULL, NULL, 'x', 'sent', 0, ?, ?, NULL, 1)",
                (day + 9999, day + 10000),
            )
        rep_old = aggregate_ops_report(db, now=bj(2026, 6, 19, 8, 30), day="yesterday",
                                       daily_llm_cap=10, admin_chat_id=OWNER)
        self.assertIsInstance(rep_old, dict)


class OpsManualAndSchedulerPhase55Tests(unittest.IsolatedAsyncioTestCase):
    def _db(self) -> str:
        tmp = _tempdir(self)
        db = str(tmp / "ops.db")
        init_db(db)
        return db

    async def test_manual_ops_identity_usage_dry_run_and_no_marker(self):
        db = self._db()
        today = bj(2026, 6, 19, 10, 0)
        yday = bj(2026, 6, 18, 9, 0)
        _event(db, today - 3600, "analyzed", "ok", processed_at=today - 3500)
        _event(db, yday, "analyzed", "ok", processed_at=yday + 1)
        bot = TelegramBot(
            token="123456:FAKE-TOKEN", allowed_chat_id=OWNER, proxy="", db_path=db,
            dry_run=True, started_at=today, daily_llm_cap=10,
        )
        sent: list[tuple[str, dict]] = []

        async def fake_send(text, **kwargs):
            sent.append((text, kwargs))
            return True

        bot.send_message = fake_send  # type: ignore[method-assign]

        def update(text, **msg_extra):
            msg = {
                "message_id": 1, "date": today,
                "chat": {"id": OWNER, "type": "private"},
                "from": {"id": OWNER, "is_bot": False, "first_name": "Admin"},
                "text": text,
            }
            msg.update(msg_extra)
            return {"update_id": 1, "message": msg}

        with mock.patch("app.telegram_bot.time.time", return_value=today):
            await bot._handle_update(update("/ops"))
        self.assertEqual(len(sent), 1)
        self.assertIn("今日", sent[0][0])
        self.assertIn("实时队列", sent[0][0])
        self.assertIn("06/19 10:00 实时队列", sent[0][0])
        self.assertIsNone(marker_for(db, "ops_daily:2026-06-18"))
        self.assertIsNone(marker_for(db, "ops_daily:2026-06-19"))
        sent.clear()
        with mock.patch("app.telegram_bot.time.time", return_value=today):
            await bot._handle_update(update("/ops yesterday"))
        self.assertEqual(len(sent), 1)
        self.assertIn("06/18 日报", sent[0][0])
        self.assertIn("实时队列", sent[0][0])
        sent.clear()
        with mock.patch("app.telegram_bot.time.time", return_value=today):
            await bot._handle_update(update("/ops something-else"))
        self.assertEqual(len(sent), 1)
        self.assertIn("用法", sent[0][0])
        # All invalid identities are silently rejected with zero sends.
        sent.clear()
        bad_updates = [
            update("/ops", chat={"id": OWNER, "type": "group"}),
            update("/ops", chat={"id": OWNER, "type": "channel"}),
            update("/ops", chat={"id": OWNER + 1, "type": "private"}),
            update("/ops", **{"from": {"id": OWNER + 1, "is_bot": False}}),
            {"update_id": 2, "message": {"message_id": 2, "chat": {"id": OWNER, "type": "private"}, "text": "/ops"}},
            update("/ops", forward_origin={"type": "user", "date": today}),
            update("/ops", forward_from={"id": OWNER}),
            update("/ops", forward_from_message_id=7),
            update("/ops", is_automatic_forward=True),
            update("/ops", sender_chat={"id": OWNER, "type": "channel"}),
        ]
        with mock.patch("app.telegram_bot.time.time", return_value=today):
            for upd in bad_updates:
                await bot._handle_update(upd)
        self.assertEqual(sent, [])
        # Help/menu includes ops without replacing existing commands.
        names = [c["command"] for c in BOT_COMMANDS]
        self.assertIn("ops", names)
        self.assertIn("/ops", HELP_TEXT)
        self.assertEqual(parse_user_command("/ops yesterday"), ("ops", ["yesterday"]))
        await bot._client.aclose()

    async def test_auto_schedule_dedup_concurrency_retry_uncertain_and_switches(self):
        db = self._db()
        now_early = bj(2026, 6, 19, 8, 29, 59)
        now_due = bj(2026, 6, 19, 8, 30)
        _event(db, bj(2026, 6, 18, 10, 0), "analyzed", "ok", processed_at=bj(2026, 6, 18, 10, 1))

        class Sender:
            def __init__(self, result=True):
                self.result = result
                self.calls: list[str] = []
            async def send_message_result(self, text, **kwargs):
                self.calls.append(text)
                if isinstance(self.result, Exception):
                    raise self.result
                return self.result

        s = Sender(True)
        self.assertEqual(await ops_report.maybe_send_admin_daily_report(
            db, s, now=now_early, daily_llm_cap=10, admin_chat_id=OWNER), "not_due")
        self.assertEqual(s.calls, [])
        self.assertIsNone(marker_for(db, "ops_daily:2026-06-18"))
        self.assertEqual(await ops_report.maybe_send_admin_daily_report(
            db, s, now=now_due, daily_llm_cap=10, admin_chat_id=OWNER), "sent")
        self.assertEqual(len(s.calls), 1)
        self.assertIn("06/18 日报", s.calls[0])
        m = marker_for(db, "ops_daily:2026-06-18")
        self.assertIsNotNone(m)
        self.assertEqual(m, (float(OPS_DAILY_STATE_SENT), now_due))
        # Same day restart/new sender does not resend.
        self.assertEqual(await ops_report.maybe_send_admin_daily_report(
            db, Sender(True), now=now_due + 3600, daily_llm_cap=10, admin_chat_id=OWNER), "already_sent")
        self.assertEqual(marker_for(db, "ops_daily:2026-06-18"), m)
        # Next day sends its own report normally.
        next_day = bj(2026, 6, 20, 8, 30)
        s2 = Sender(True)
        self.assertEqual(await ops_report.maybe_send_admin_daily_report(
            db, s2, now=next_day, daily_llm_cap=10, admin_chat_id=OWNER), "sent")
        self.assertEqual(len(s2.calls), 1)
        self.assertIn("06/19 日报", s2.calls[0])
        # Dry-run / disabled / missing sender / missing or invalid admin chat: no send, no marker.
        for kw in (
            {"dry_run": True}, {"enabled": False}, {"sender": None},
            {"admin_chat_id": None}, {"admin_chat_id": 0}, {"admin_chat_id": -100},
        ):
            db_sw = self._db()
            kwargs = {"now": now_due, "daily_llm_cap": 10, "admin_chat_id": OWNER}
            kwargs.update(kw)
            sender = kwargs.pop("sender", Sender(True))
            action = await ops_report.maybe_send_admin_daily_report(db_sw, sender, **kwargs)
            self.assertIn(action, {"dry_run", "disabled", "no_sender", "no_admin_chat"}, kw)
            self.assertEqual(marker_for(db_sw, "ops_daily:2026-06-18"), None)
            if isinstance(sender, Sender):
                self.assertEqual(sender.calls, [])
        # Concurrency: two workers, one send.
        db_c = self._db()
        sc = Sender(True)
        results = await asyncio.gather(
            ops_report.maybe_send_admin_daily_report(db_c, sc, now=now_due, daily_llm_cap=10, admin_chat_id=OWNER),
            ops_report.maybe_send_admin_daily_report(db_c, sc, now=now_due, daily_llm_cap=10, admin_chat_id=OWNER),
        )
        self.assertEqual(len(sc.calls), 1)
        self.assertIn(sorted(results), (["already_claimed", "sent"], ["already_sent", "sent"]))
        # Definite 429 failure with Retry-After -> bounded backoff, respects retry_after.
        db_f = self._db()
        f1 = Sender({"ok": False, "status_code": 429, "retry_after": 120})
        self.assertEqual(await ops_report.maybe_send_admin_daily_report(
            db_f, f1, now=now_due, daily_llm_cap=10, admin_chat_id=OWNER), "send_failed")
        self.assertEqual(len(f1.calls), 1)
        self.assertEqual(marker_for(db_f, "ops_daily:2026-06-18")[0], float(OPS_DAILY_STATE_FAILED))
        retry_marker = marker_for(db_f, "ops_daily_retry:2026-06-18")
        self.assertEqual(retry_marker, (1.0, now_due + 120))
        f2 = Sender(True)
        self.assertEqual(await ops_report.maybe_send_admin_daily_report(
            db_f, f2, now=now_due + 60, daily_llm_cap=10, admin_chat_id=OWNER), "retry_backoff")
        self.assertEqual(f2.calls, [])
        self.assertEqual(await ops_report.maybe_send_admin_daily_report(
            db_f, f2, now=now_due + 121, daily_llm_cap=10, admin_chat_id=OWNER), "sent")
        self.assertEqual(len(f2.calls), 1)
        self.assertIsNone(marker_for(db_f, "ops_daily_retry:2026-06-18"))
        # Uncertain result preserves placeholder and never blindly resends.
        db_u = self._db()
        u1 = Sender(TimeoutError("socket timeout"))
        self.assertEqual(await ops_report.maybe_send_admin_daily_report(
            db_u, u1, now=now_due, daily_llm_cap=10, admin_chat_id=OWNER), "send_uncertain")
        self.assertEqual(marker_for(db_u, "ops_daily:2026-06-18")[0], float(OPS_DAILY_STATE_UNCERTAIN))
        u2 = Sender(True)
        self.assertEqual(await ops_report.maybe_send_admin_daily_report(
            db_u, u2, now=now_due + 3600, daily_llm_cap=10, admin_chat_id=OWNER), "already_uncertain")
        self.assertEqual(u2.calls, [])
        # Crash/claim placeholder before send remains a non-success placeholder.
        db_p = self._db()
        with closing(connect(db_p)) as conn:
            conn.execute(
                "INSERT INTO alert_dedup (dedup_key, last_unit_price, last_pushed_at) VALUES (?,?,?)",
                ("ops_daily:2026-06-18", float(OPS_DAILY_STATE_CLAIMED), now_due - 5),
            )
        p_sender = Sender(True)
        self.assertEqual(await ops_report.maybe_send_admin_daily_report(
            db_p, p_sender, now=now_due, daily_llm_cap=10, admin_chat_id=OWNER), "already_claimed")
        self.assertEqual(p_sender.calls, [])
        self.assertEqual(marker_for(db_p, "ops_daily:2026-06-18")[0], float(OPS_DAILY_STATE_CLAIMED))
        # Finite retry ceiling: 3 failed attempts then stop.
        db_x = self._db()
        t = now_due
        fails = []
        for _ in range(4):
            sf = Sender({"ok": False, "status_code": 400})
            act = await ops_report.maybe_send_admin_daily_report(
                db_x, sf, now=t, daily_llm_cap=10, admin_chat_id=OWNER)
            fails.append((act, len(sf.calls)))
            t += 901
        self.assertEqual([x[0] for x in fails], ["send_failed", "send_failed", "send_failed", "failed_exhausted"])
        self.assertEqual(sum(x[1] for x in fails), 3)
        # Too-long report aborts before claiming marker.
        db_l = self._db()
        with mock.patch.object(ops_report, "MAX_TG_MESSAGE_CHARS", 50):
            sl = Sender(True)
            self.assertEqual(await ops_report.maybe_send_admin_daily_report(
                db_l, sl, now=now_due, daily_llm_cap=10, admin_chat_id=OWNER), "report_too_long")
            self.assertEqual(sl.calls, [])
            self.assertIsNone(marker_for(db_l, "ops_daily:2026-06-18"))

    def test_next_run_and_settings_defaults(self):
        self.assertEqual(next_admin_daily_run_at(bj(2026, 6, 19, 8, 29, 59)), bj(2026, 6, 19, 8, 30))
        self.assertEqual(next_admin_daily_run_at(bj(2026, 6, 19, 8, 30)), bj(2026, 6, 20, 8, 30))
        self.assertFalse(Settings().enable_admin_daily_report)
        with mock.patch.dict(os.environ, {"ENABLE_ADMIN_DAILY_REPORT": "true"}, clear=False):
            self.assertTrue(load_settings(seed_dotenv=False).enable_admin_daily_report)
        with mock.patch.dict(os.environ, {"ENABLE_ADMIN_DAILY_REPORT": "false"}, clear=False):
            self.assertFalse(load_settings(seed_dotenv=False).enable_admin_daily_report)


def marker_for(db: str, key: str) -> tuple[float, int] | None:
    return _marker(db, key)


class FixesR1R2R3Phase55Tests(unittest.IsolatedAsyncioTestCase):
    def test_r1_required_condition_details_empty_partial_full_and_limits(self):
        rules = _rules()
        title = "甲牌清洁液 600ml×2瓶"
        summary = "必须先领10元券，拍2瓶，实付27元"
        deal = _deal(title, summary)
        analysis = _analysis(final_cash_price=27, how_to_buy="拍2瓶", evidence_quotes=[summary])
        calc = compute_price(analysis, title=title, summary=summary, custom_categories=rules.custom_categories)
        for details in ([], ["拍2瓶"], ["必须先领10元券", "拍2瓶"], ["先领10元券", "拍2瓶"]):
            snap = build_card_snapshot_data(
                card_id="1", event_id=1, chat_id=OWNER, deal=deal, analysis=analysis,
                calc=calc, tier="normal", card_kind="deal", now=bj(2026, 6, 19),
                source_media={"buy_steps": details} if details else None,
            )
            self.assertEqual(snap["purchase_rejected"], 0, details)
            steps = json.loads(snap["buy_steps_json"])
            self.assertEqual(steps.count("拍2瓶"), 1, (details, steps))
            self.assertEqual(sum(1 for s in steps if "领10元券" in s), 1, (details, steps))
            self.assertEqual(len(steps), 2, (details, steps))
            caption = render_card_plain(snap, how_open=True, broadcast=True)
            self.assertIn("领10元券", caption)
            self.assertEqual(caption.count("领10元券"), 1)
            self.assertEqual(caption.count("拍2瓶"), 1)
            wx = _desc_line5(snap) or ""
            self.assertIn("领10元券", wx)
            self.assertIn("拍2瓶", wx)
            self.assertEqual(wx.count("拍2瓶"), 1)
        # Conflict/traffic/length still reject instead of restoring anything fake.
        conflict_how, conflict_steps, conflict_rej = sanitize_purchase_fields(
            model_how_to_buy="老客也享", source_texts=["限新客，拍2瓶"],
        )
        self.assertTrue(conflict_rej)
        self.assertEqual((conflict_how, conflict_steps), ("", []))
        traffic_how, traffic_steps, traffic_rej = sanitize_purchase_fields(
            model_how_to_buy="拍2瓶", source_texts=["必须先加微信领券，拍2瓶"],
            trusted_steps=["拍2瓶"],
        )
        self.assertTrue(traffic_rej)
        self.assertEqual((traffic_how, traffic_steps), ("", []))
        long_source = "必须先领10元券" + "很长的说明文字" * 40 + "，拍2瓶"
        long_steps, long_rej = ops_report_steps(long_source)
        self.assertTrue(long_rej)
        self.assertEqual(long_steps, [])

    async def test_r1_main_backfill_broadcast_and_wecom_visible(self):
        rules = _rules()
        tmp = _tempdir(self)
        db = str(tmp / "backfill.db")
        init_db(db)
        title = "甲牌清洁液 600ml×2瓶"
        summary = "必须先领10元券，拍2瓶，实付27元"
        # Fake media detail only repeats 拍2瓶; initial + backfill must keep coupon.
        media_title = title

        class FakeMedia:
            ref = SimpleNamespace(post_id="900560001")
            title = media_title
            buy_steps = ["拍2瓶"]
            buy_url = None
            main_image_url = None
            detail_image_url = None
            product_image = None
            detail_image = None

        class FakeMediaFetcher:
            async def fetch_for_card(self, url, budget=None):
                return FakeMedia()

        class FakeDeepSeek:
            model = "fake"
            configured = True
            async def analyze(self, deal, quota_check=None, **kwargs):
                quota_check and quota_check()
                return _analysis(final_cash_price=27, how_to_buy="拍2瓶", evidence_quotes=[summary])

        settings = _settings(
            tmp, db_path=db, log_dir=str(tmp / "logs"), enable_photo_cards=True,
            enable_monthly_report=False,
        )
        snap = main._make_rules_snapshot(rules, rules_used="test", rules_warning=None,
                                         meta={}, warnings=[], source="rules")
        app = SimpleNamespace(state=SimpleNamespace(
            settings=settings, deepseek=FakeDeepSeek(), xianbao_client=None, xianbao_public=None,
            event_rules_snapshots={}, media_fetcher=FakeMediaFetcher(), dispatcher=None,
            bot=None, wecom_client=None, pending_cover_bytes=None, radar_manager=None,
            rules=rules, rules_snapshot=snap, dairy_import_only=False,
        ))
        payload = {
            "title": title, "summary": summary, "content": f"{title}\n{summary}",
            "category_raw": "合成线报-食品", "price_raw": "27",
            "url": "https://www.smzdm.com/p/900560001/", "source": "xianbao_zdm",
        }
        deal = parse_xianbao_payload(payload, raw_text=json.dumps(payload, ensure_ascii=False))
        eid = insert_event(db, deal=deal, decision=DECISION_PENDING, reason="pending_llm;prefilter:none",
                           now=bj(2026, 6, 19), processing_status="pending")
        await main._process_pending_event(app, eid, rules_snapshot=snap)
        with closing(connect(db)) as conn:
            snap_row = dict(conn.execute("SELECT * FROM card_snapshots WHERE event_id=?", (eid,)).fetchone())
            queues = [dict(r) for r in conn.execute("SELECT * FROM notify_queue WHERE event_id=?", (eid,)).fetchall()]
        steps = json.loads(snap_row["buy_steps_json"])
        self.assertEqual(steps.count("拍2瓶"), 1)
        self.assertEqual(sum(1 for s in steps if "领10元券" in s), 1)
        self.assertEqual(len(steps), 2)
        group_rows = [q for q in queues if q["kind"].startswith("broadcast:")]
        self.assertGreaterEqual(len(group_rows), 1)
        group_text = group_rows[0]["html_text"]
        self.assertIn("必须先领10元券", group_text)
        self.assertIn("拍2瓶", group_text)
        self.assertEqual(group_text.count("领10元券"), 1)
        self.assertEqual(group_text.count("拍2瓶"), 1)
        # WeCom description built from the same final snapshot keeps both once.
        wx = _desc_line5(snap_row) or ""
        self.assertIn("领10元券", wx)
        self.assertEqual(wx.count("拍2瓶"), 1)

    async def test_r2_composite_single_explanation_and_background_transaction(self):
        rules = _rules()
        title = "甲牌清洁液 600ml×2瓶"
        for summary in (
            "两瓶合计95元，单瓶600ml",
            "下单2瓶，合计实付95元，单瓶600ml，共1200ml",
        ):
            tiers = _extract_spec_tiers(f"{title}\n{summary}")
            self.assertEqual(len(tiers), 1, (summary, tiers))
            self.assertEqual((tiers[0].dim, tiers[0].base, tiers[0].count), ("volume", Decimal("600"), 2))
            self.assertIsNone(detect_pre_model_price_conflict(title, summary, "95"))
            analysis = _analysis(final_cash_price=95, packs_per_item=2, buy_quantity=1)
            self.assertIsNone(validate_price_fields(
                analysis, title=title, summary=summary, price_raw="95", strict_single_spec=True,
            ))
        mixed = "600ml×2瓶 或 800ml 单瓶 9元起"
        self.assertEqual(detect_pre_model_price_conflict("甲牌清洁液 " + mixed, "", "9"), PRICE_SPEC_AMBIGUOUS)
        self.assertEqual(_extract_spec_tiers("甲牌清洁液 " + mixed)[1].base, Decimal("800"))
        # Same capacity but explicitly separate single-sale offer stays two tiers.
        separate = "甲牌清洁液 600ml×2瓶 20元，600ml单瓶 12元"
        tiers = _extract_spec_tiers(separate)
        self.assertEqual(len(tiers), 2)
        price_map, any_money = _tier_price_map(separate, tiers)
        self.assertTrue(any_money)
        self.assertEqual(set(price_map.values()), {2000, 1200})
        for priced_single in (
            "600ml×2瓶 20元，单瓶600ml仅12元",
            "600ml×2瓶 20元，600ml单瓶 12元",
            "600ml×2瓶 20元，单卖600ml 12元",
        ):
            self.assertEqual(len(_extract_spec_tiers("甲牌清洁液 " + priced_single)), 2, priced_single)
        alt_same = "甲牌清洁液 600ml×2瓶 或 600ml 单瓶 9元起"
        self.assertEqual(len(_extract_spec_tiers(alt_same)), 2)
        self.assertEqual(detect_pre_model_price_conflict(alt_same, "", "9"), PRICE_SPEC_AMBIGUOUS)
        # Real pending-event transaction writes 95 and emits one private + one broadcast.
        for idx, summary in enumerate((
            "两瓶合计95元，单瓶600ml",
            "下单2瓶，合计实付95元，单瓶600ml，共1200ml",
        )):
            tmp = _tempdir(self)
            db = str(tmp / f"r2-{idx}.db")
            init_db(db)
            now = bj(2026, 6, 19, 10, 0) - 300
            prior = _analysis(final_cash_price=100, evidence_quotes=["两瓶合计100元"], how_to_buy="")
            await __import__("app.pipeline", fromlist=["evaluate_analysis"]).evaluate_analysis(
                db_path=db, deal=_deal(title, "两瓶合计100元", price_raw="100"),
                analysis=prior, now=now, dry_run=True, chat_id=None, persist=True, rules=rules,
            )
            class FakeDeepSeek:
                model = "fake"
                configured = True
                async def analyze(self, deal, quota_check=None, **kwargs):
                    quota_check and quota_check()
                    return _analysis(final_cash_price=95, evidence_quotes=[title, summary], how_to_buy="")
            settings = _settings(
                tmp, db_path=db, log_dir=str(tmp / "logs"), enable_photo_cards=False,
                enable_monthly_report=False, wecom_proxy_url="",
            )
            bg_snap = main._make_rules_snapshot(rules, rules_used="test", rules_warning=None,
                                                meta={}, warnings=[], source="rules")
            app = SimpleNamespace(state=SimpleNamespace(
                settings=settings, deepseek=FakeDeepSeek(), xianbao_client=None, xianbao_public=None,
                event_rules_snapshots={}, media_fetcher=None, dispatcher=None, bot=None,
                wecom_client=None, pending_cover_bytes=None, radar_manager=None, rules=rules,
                rules_snapshot=bg_snap, dairy_import_only=False,
            ))
            payload = {
                "title": title, "summary": summary, "content": f"{title}。{summary}",
                "category_raw": "合成线报-食品", "price_raw": "95",
                "url": f"https://www.smzdm.com/p/90056000{idx}/", "source": "xianbao_haodan",
            }
            deal = parse_xianbao_payload(payload, raw_text=json.dumps(payload, ensure_ascii=False))
            eid = insert_event(db, deal=deal, decision=DECISION_PENDING, reason="pending",
                               now=bj(2026, 6, 19, 10, 0), processing_status="pending")
            await main._process_pending_event(app, eid, rules_snapshot=bg_snap)
            with closing(connect(db)) as conn:
                ev = get_event_row(db, eid)
                kinds = [r["kind"] for r in conn.execute(
                    "SELECT kind FROM notify_queue WHERE event_id=? ORDER BY id", (eid,)
                ).fetchall()]
                mem = conn.execute(
                    "SELECT last_price_cents FROM product_price_memory ORDER BY updated_at DESC LIMIT 1"
                ).fetchone()[0]
                prices = [r[0] for r in conn.execute(
                    "SELECT effective_total_cents FROM price_history ORDER BY id"
                ).fetchall()]
            self.assertEqual(ev["decision"], DECISION_ANALYZED, (summary, ev["reason"]))
            self.assertIn(9500, prices)
            self.assertEqual(mem, 9500)
            self.assertEqual(kinds.count("price_drop"), 1, (summary, kinds))
            self.assertEqual(kinds.count("broadcast:price_drop"), 1, (summary, kinds))
            self.assertFalse(any(k.startswith("wecom:") for k in kinds))

    def test_r3_classic_repeat_body_positive_negative_and_watch(self):
        rules = _rules(global_cfg=_global_cfg())
        positives = [
            "禾伊 经典乐可 牛奶脆筒雪糕 70g×10支 29元",
            "经典乐可 雪糕 70g×10支 29元",
        ]
        for title in positives:
            for body in ("", title, "好价 " + title):
                self.assertIsNone(
                    global_product_exclusion_reason(title=title, summary=body, content=body, rules=rules),
                    (title, body),
                )
            # Real mixed/non-classic body still blocked.
            for bad_body in ("禾伊纯牛奶 250ml×24盒", "乐可抹茶雪糕 70g×10支", "甲牛纯牛奶"):
                self.assertEqual(
                    global_product_exclusion_reason(title=title, summary=bad_body, content=bad_body, rules=rules),
                    GLOBAL_EXCLUDED_REASON,
                    (title, bad_body),
                )
        # Title lacking classic evidence cannot borrow exemption from summary/body.
        self.assertEqual(
            global_product_exclusion_reason(
                title="禾伊 乐可 雪糕 70g×10支", summary="经典乐可 雪糕 70g×10支", rules=rules,
            ),
            GLOBAL_EXCLUDED_REASON,
        )
        # Watch flow with synthetic keyword/config and fake TG sender.
        async def run_watch():
            watch_rules = RuleSet.from_dict({
                "custom_categories": {
                    ICE: {
                        "unit_mode": "jin", "range": [1.0, 200.0],
                        "baseline": 22.0, "import_only": False,
                        "report_group": "合成冻品", "description": "x",
                        "series_bindings": {"乐可": {"parent": "禾伊", "required_title": "经典乐可"}},
                    },
                },
                "category_allowed_brands": {ICE: ["乐可", "禾伊"]},
                "category_blocked_terms": {ICE: ["甲牛", "坏牌"]},
                "brand_aliases": {"乐可": ["经典乐可", "禾伊 经典乐可", "KroTest"]},
                "global_product_exclusions": {
                    "terms": ["甲牛", "酥皮"],
                    "series_only": {"category": ICE, "brand": "乐可", "parent_aliases": ["HeYi"]},
                    "frozen_raw_pork": True,
                },
                "dairy_import_only": False,
            })
            from app.notifications import NotificationDispatcher

            class FakeSender:
                def __init__(self) -> None:
                    self.calls: list[str] = []

                async def send_message_result(self, text, **kwargs):
                    self.calls.append(text)
                    return {"ok": True, "status_code": 200, "message_id": 1}

                async def send_message(self, text, **kwargs):
                    self.calls.append(text)
                    return True

            positive_titles = (
                "禾伊 经典乐可 牛奶脆筒雪糕 70g×10支",
                "经典乐可 雪糕 70g×10支",
            )
            for idx, watch_title in enumerate(positive_titles):
                for body_idx, body_variant in enumerate(("", 1, 2)):
                    with self.subTest(title=watch_title, body=body_variant):
                        tmp = _tempdir(self)
                        db = str(tmp / f"w-{idx}-{body_idx}.db")
                        init_db(db)
                        body = "" if body_variant == 0 else (
                            watch_title if body_variant == 1 else "好价 " + watch_title
                        )
                        w = watches.add_watch(db, "乐可", 5000, bj(2026, 6, 19))["watch"]
                        watches.complete_watch_baseline(db, w["id"], [], bj(2026, 6, 19))
                        watches.handle_webhook_watch_alerts(
                            db, title=watch_title + " 29元", content=body,
                            price_raw="29", url="https://www.smzdm.com/p/900560300/",
                            source="xianbao_haodan", rules=watch_rules, dry_run=False,
                            owner_chat_id=OWNER, now=bj(2026, 6, 19, 1),
                        )
                        sender = FakeSender()
                        disp = NotificationDispatcher(
                            db, sender, owner_chat_id=OWNER, rules_getter=lambda: watch_rules,
                        )
                        await disp.process_due(now=bj(2026, 6, 19, 1) + 5)
                        self.assertEqual(len(sender.calls), 1, (watch_title, body))
            # Mixed classic + non-exempt milk still sends zero.
            tmp = _tempdir(self)
            db = str(tmp / "w-mixed.db")
            init_db(db)
            mixed_title = "禾伊 经典乐可 雪糕 + 甲牛纯牛奶 250ml×24盒"
            w = watches.add_watch(db, "乐可", 5000, bj(2026, 6, 19))["watch"]
            watches.complete_watch_baseline(db, w["id"], [], bj(2026, 6, 19))
            out = watches.handle_webhook_watch_alerts(
                db, title=mixed_title + " 29元", content="", price_raw="29",
                url="https://www.smzdm.com/p/900560301/", source="xianbao_haodan",
                rules=watch_rules, dry_run=False, owner_chat_id=OWNER, now=bj(2026, 6, 19, 1),
            )
            self.assertEqual(out.get("queued", 0), 0)
        asyncio.run(run_watch())


def ops_report_steps(source: str) -> tuple[list[str], bool]:
    how, steps, rejected = sanitize_purchase_fields(
        model_how_to_buy="拍2瓶", source_texts=[source],
        trusted_steps=["拍2瓶"],
    )
    return steps, rejected


if __name__ == "__main__":
    unittest.main()
