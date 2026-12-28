"""Phase 2.1 hardening tests (price scope, strict validation, benchmark, queue, webhook)."""
from __future__ import annotations

import asyncio
import json
import math
import re
import shutil
import sqlite3
import tempfile
import time
import unittest
from pathlib import Path

import httpx
from fastapi.testclient import TestClient

from app.adapters.xianbao import parse_xianbao_payload
from app.benchmark import (
    BenchmarkSnapshot,
    XianbaoPriceClient,
    beijing_day_bounds,
    build_benchmark_snapshot,
    check_deal_cooldown,
    classify_alert,
    deal_alert_key,
    normalize_xianbao_market,
    query_local_stats,
    record_deal_alert,
    reset_xianbao_stats,
    spec_warning_key,
    upsert_price_history,
)
from app.calculator import (
    CALC_VERSION,
    compute_price,
    normalize_tissue_size,
    validate_import_evidence,
)
from app.config import Settings, load_rules
from app.db import (
    DECISION_ANALYZED,
    DECISION_DROPPED_GATE,
    DECISION_DROPPED_NON_IMPORT,
    DECISION_DROPPED_UNPRICEABLE,
    DECISION_PENDING,
    DECISION_SAMPLED,
    alert_pending_count,
    commit_event_outcome,
    connect,
    enqueue_notification,
    get_event_row,
    ingest_webhook_deal,
    init_db,
    list_dynamic_blocklist,
)
from app.health import HeartbeatMonitor
from app.llm_parser import (
    SYSTEM_PROMPT,
    DeepSeekClient,
    LLMAnalysis,
    LLMConfigError,
    LLMParseError,
    build_parse_cache_key,
)
from app.main import create_app
from app.models import RawDeal
from app.notifications import (
    NotificationDispatcher,
    build_deal_card,
    build_partial_price_card,
    is_region_warning,
)
from app.pipeline import evaluate_analysis
from app.prefilter import evaluate_gates
from app.telegram_bot import (
    TelegramBot,
    format_block_messages,
    format_recent_messages,
    html_to_plain,
)

REPO_ROOT = Path(__file__).resolve().parent.parent
RULES_EXAMPLE = REPO_ROOT / "config" / "rules.example.yaml"
TOKEN = "phase21-test-token"


class TempDirMixin:
    def make_tempdir(self) -> Path:
        path = Path(tempfile.mkdtemp(prefix="deal-monitor-p21-"))
        self.addCleanup(shutil.rmtree, path, True)
        return path


def analysis_data(**overrides):
    data = {
        "is_target_deal": True,
        "category": "面点-常规猪肉水饺馄饨",
        "brand": "三全",
        "series_or_product": "猪肉水饺",
        "brand_tier": "head",
        "platform": "天猫超市",
        "price_scope": "order_total",
        "price_already_after_rebate": False,
        "final_cash_price": 29.9,
        "rebate_scope": "none",
        "rebate_cash_value": 0,
        "rebate_points_text": None,
        "rebate_desc": "",
        "unit_spec_value": 500,
        "unit_spec_unit": "g",
        "packs_per_item": 1,
        "buy_quantity": 1,
        "tissue_layers": None,
        "tissue_size": None,
        "is_genuine_import": False,
        "import_origin_evidence": None,
        "evidence_quotes": ["500g 29.9元"],
        "uncertainties": [],
        "parse_confidence": "high",
        "region_restriction": None,
        "how_to_buy": "下单1件",
        "risk_flags": [],
    }
    data.update(overrides)
    return data


def make_analysis(**overrides) -> LLMAnalysis:
    return LLMAnalysis.model_validate(analysis_data(**overrides))


def make_deal(**overrides) -> RawDeal:
    data = {
        "title": "三全 猪肉水饺 500g 29.9元",
        "summary": "京东自营好价",
        "content": "三全 猪肉水饺 500g 29.9元 https://u.jd.com/demo",
        "category_raw": "好单线报-食品饮料-冷冻预制菜",
        "price_raw": "29.9",
        "history_low": "",
        "url": "https://u.jd.com/demo",
        "source": "xianbao_haodan",
    }
    data.update(overrides)
    return parse_xianbao_payload(data, raw_text=json.dumps(data, ensure_ascii=False))


def wait_event_done(db_path: str, event_id: int, timeout: float = 8.0) -> sqlite3.Row:
    deadline = time.time() + timeout
    row = None
    while time.time() < deadline:
        conn = connect(db_path)
        try:
            row = conn.execute("SELECT * FROM event_log WHERE id = ?", (int(event_id),)).fetchone()
        finally:
            conn.close()
        if row is not None and row["processing_status"] == "done":
            return row
        time.sleep(0.02)
    assert row is not None
    return row


def tag_balanced(text: str) -> bool:
    allowed = {"b", "i", "a", "code"}
    stack: list[str] = []
    for match in re.finditer(r"<(/?)([a-zA-Z0-9]+)[^>]*>", text):
        closing, tag = match.group(1), match.group(2).lower()
        if tag not in allowed:
            return False
        if closing:
            if not stack or stack[-1] != tag:
                return False
            stack.pop()
        else:
            stack.append(tag)
    return not stack


# ---------------------------------------------------------------------------
# 1. Calculator: price/rebate/quantity
# ---------------------------------------------------------------------------
class Phase21CalculatorTests(unittest.TestCase):
    def test_per_item_order_rebate_example(self) -> None:
        a = make_analysis(
            price_scope="per_item", final_cash_price=9.90, buy_quantity=3, packs_per_item=1,
            rebate_scope="order_total", rebate_cash_value=5, price_already_after_rebate=False,
            evidence_quotes=["每袋500g 9.90元", "拍3袋", "整单返5元猫超卡"],
        )
        c = compute_price(a, title="三全 猪肉水饺 500g 拍3袋 每袋9.90元", summary="整单返5元猫超卡")
        self.assertTrue(c.ok, c.invalid_reason)
        self.assertAlmostEqual(c.cash_total, 29.70, places=2)
        self.assertAlmostEqual(c.effective_total, 24.70, places=2)
        self.assertAlmostEqual(c.total_standard_units, 3.0)
        self.assertAlmostEqual(c.effective_unit_price, 8.2333, places=4)
        self.assertEqual(round(c.effective_unit_price, 2), 8.23)
        self.assertEqual(c.cash_total_cents, 2970)
        self.assertEqual(c.effective_total_cents, 2470)
        self.assertEqual(c.rebate_cents, 500)
        self.assertTrue(c.order_total_known)
        self.assertTrue(c.ledger_eligible)
        self.assertEqual(c.spec_text, "500g × 3，共 3 斤")

    def test_scopes_already_after_and_points(self) -> None:
        # per_item price + per_item rebate
        a = make_analysis(
            price_scope="per_item", final_cash_price=10, buy_quantity=2, packs_per_item=1,
            rebate_scope="per_item", rebate_cash_value=2,
        )
        c = compute_price(a, title="t", summary="")
        self.assertTrue(c.ok, c.invalid_reason)
        self.assertAlmostEqual(c.cash_total, 20.0)
        self.assertAlmostEqual(c.rebate_value, 4.0)
        self.assertAlmostEqual(c.effective_total, 16.0)
        self.assertAlmostEqual(c.effective_unit_price, 8.0)
        # per_pack price: 5/pack * 3 packs * 2 items = 30, total 3kg = 6 jin
        p = make_analysis(
            price_scope="per_pack", final_cash_price=5, buy_quantity=2, packs_per_item=3,
            rebate_scope="none", rebate_cash_value=0,
        )
        c2 = compute_price(p, title="t", summary="")
        self.assertTrue(c2.ok, c2.invalid_reason)
        self.assertAlmostEqual(c2.cash_total, 30.0)
        self.assertAlmostEqual(c2.total_standard_units, 6.0)
        self.assertAlmostEqual(c2.effective_unit_price, 5.0)
        # price already after rebate: never double subtract
        aft = make_analysis(
            price_scope="order_total", final_cash_price=30, buy_quantity=1,
            rebate_scope="order_total", rebate_cash_value=5, price_already_after_rebate=True,
        )
        c3 = compute_price(aft, title="t", summary="")
        self.assertTrue(c3.ok, c3.invalid_reason)
        self.assertAlmostEqual(c3.cash_total, 30.0)
        self.assertAlmostEqual(c3.rebate_value, 0.0)
        self.assertAlmostEqual(c3.effective_total, 30.0)
        self.assertEqual(c3.declared_rebate_cash, 5.0)
        # points text only: never subtracted
        pts = make_analysis(
            price_scope="order_total", final_cash_price=30, rebate_scope="none",
            rebate_cash_value=0, rebate_points_text="返500京豆",
        )
        c4 = compute_price(pts, title="t", summary="")
        self.assertTrue(c4.ok, c4.invalid_reason)
        self.assertAlmostEqual(c4.effective_total, 30.0)
        self.assertEqual(c4.points_text, "返500京豆")

    def test_quantity_and_numeric_validation(self) -> None:
        title = "三全 猪肉水饺 500g 29.9元"
        for field, value in (
            ("packs_per_item", None), ("packs_per_item", 0), ("packs_per_item", -1),
            ("packs_per_item", 1.5), ("packs_per_item", float("nan")), ("packs_per_item", float("inf")),
        ):
            with self.subTest(field=field, value=value):
                a = make_analysis(**{field: value})
                c = compute_price(a, title=title, summary="")
                self.assertFalse(c.ok)
                self.assertEqual(c.invalid_reason, "invalid_quantity")
        for value in (0, -2, 1.5, float("nan"), float("inf")):
            with self.subTest(buy=value):
                a = make_analysis(buy_quantity=value, price_scope="order_total")
                c = compute_price(a, title=title, summary="")
                self.assertFalse(c.ok)
                self.assertEqual(c.invalid_reason, "invalid_quantity")
        # order_total with missing buy_quantity is NOT silently 1
        c_missing = compute_price(make_analysis(buy_quantity=None, price_scope="order_total"), title=title, summary="")
        self.assertFalse(c_missing.ok)
        self.assertEqual(c_missing.invalid_reason, "invalid_quantity")
        # NaN/Inf price or spec never crashes
        for field, value in (
            ("final_cash_price", float("nan")), ("final_cash_price", float("inf")),
            ("final_cash_price", 0), ("final_cash_price", -5),
            ("unit_spec_value", float("nan")), ("unit_spec_value", float("inf")),
            ("unit_spec_value", 0), ("rebate_cash_value", float("nan")),
        ):
            with self.subTest(field=field, value=value):
                c = compute_price(make_analysis(**{field: value}), title=title, summary="")
                self.assertFalse(c.ok)
                self.assertIn(c.invalid_reason, {"missing_price", "missing_spec"})

    def test_partial_display_only_unit_price(self) -> None:
        a = make_analysis(
            price_scope="per_item", final_cash_price=9.90, buy_quantity=None, packs_per_item=1,
            rebate_scope="order_total", rebate_cash_value=5,
        )
        c = compute_price(a, title="三全水饺 500g 每袋9.9元", summary="整单返5元猫超卡")
        self.assertTrue(c.ok, c.invalid_reason)
        self.assertFalse(c.order_total_known)
        self.assertFalse(c.ledger_eligible)
        self.assertTrue(c.display_only)
        self.assertAlmostEqual(c.effective_unit_price, 9.90)  # no order rebate allocation
        self.assertTrue(c.partial_rebate_excluded)
        self.assertEqual(c.invalid_reason, "missing_quantity")
        # display card contains no order total / savings / one-tap confirm amount
        analysis = make_analysis(
            price_scope="per_item", final_cash_price=9.9, buy_quantity=None,
            rebate_scope="order_total", rebate_cash_value=5,
        )
        deal = make_deal(title="三全水饺 500g 每袋9.9元", summary="整单返5元猫超卡", url="https://u.jd.com/x")
        html, _ = build_partial_price_card(calc=c, analysis=analysis, deal=deal)
        self.assertIn("单价参考", html)
        self.assertIn("¥9.90 / 斤", html)
        self.assertNotIn("少花", html)
        self.assertNotIn("折合实付", html)
        self.assertNotIn("整单总价 ¥", html)
        self.assertTrue(tag_balanced(html))

    def test_evidence_confidence_uncertainty_gates(self) -> None:
        title = "三全 猪肉水饺 500g 29.9元"
        for kwargs, reason in (
            ({"parse_confidence": "medium"}, "confidence_not_high"),
            ({"parse_confidence": "low"}, "confidence_not_high"),
            ({"evidence_quotes": []}, "missing_evidence"),
            ({"uncertainties": ["需凑单分摊不清"]}, "uncertain_parse"),
        ):
            with self.subTest(reason=reason, kwargs=kwargs):
                c = compute_price(make_analysis(**kwargs), title=title, summary="")
                self.assertFalse(c.ok)
                self.assertFalse(c.ledger_eligible)
                self.assertEqual(c.invalid_reason, reason)

    def test_import_evidence_strict(self) -> None:
        base = dict(
            category="进口-牙膏", brand="狮王", series_or_product="牙膏", unit_spec_value=120,
            unit_spec_unit="g", final_cash_price=19.9, price_scope="order_total", buy_quantity=1,
            packs_per_item=1, is_genuine_import=True,
        )
        # null price must NOT bypass import verification / trigger spec warning
        null_data = {**base, "final_cash_price": None, "import_origin_evidence": None}
        c_null = compute_price(make_analysis(**null_data), title="狮王 牙膏", summary="好价")
        self.assertFalse(c_null.ok)
        self.assertEqual(c_null.invalid_reason, "non_import")
        # weak-only evidence rejected
        for weak in ("进口原料", "日本技术", "日系品牌", "德系工艺", "海外同款"):
            title = f"狮王 牙膏 120g 19.9元 {weak}"
            c = compute_price(make_analysis(**base, import_origin_evidence=weak), title=title, summary="")
            self.assertFalse(c.ok, weak)
            self.assertEqual(c.invalid_reason, "non_import", weak)
            self.assertEqual(c.detail, "weak_origin_evidence", weak)
        # domestic / negated origin absolute veto (even if strong phrase present)
        for veto in ("国产", "原产地中国", "中国制造", "国内代工", "非进口"):
            title = "日本原装进口 狮王 牙膏 120g 19.9元"
            summary = f"注意：{veto}"
            c = compute_price(make_analysis(**base, import_origin_evidence="日本原装进口"), title=title, summary=summary)
            self.assertFalse(c.ok, veto)
            self.assertEqual(c.detail, "negated_or_domestic_origin", veto)
        # strong finished-product evidence passes
        for evidence, title in (
            ("日本原装进口", "狮王 日本原装进口 牙膏 120g 19.9元"),
            ("原产地：德国", "狮王 牙膏 120g 19.9元 原产地：德国"),
        ):
            c = compute_price(make_analysis(**base, import_origin_evidence=evidence), title=title, summary="")
            self.assertTrue(c.ok, f"{evidence}: {c.invalid_reason} {c.detail}")
        # evidence must appear in source text
        c_not = compute_price(make_analysis(**base, import_origin_evidence="日本原装进口"), title="狮王 牙膏 120g", summary="旗舰店")
        self.assertEqual(c_not.detail, "evidence_not_in_source")
        # "日本进口原料" cannot masquerade as "日本进口" finished-product evidence
        c_weak_src = compute_price(
            make_analysis(**base, import_origin_evidence="日本进口"),
            title="狮王 日本进口原料 牙膏 120g 19.9元", summary="",
        )
        self.assertFalse(c_weak_src.ok)
        self.assertEqual(c_weak_src.detail, "evidence_not_in_source")

    def test_tissue_size_normalization(self) -> None:
        for raw in ("133×195mm", "133*195 mm", "13.3cm×19.5cm", "195x133mm", "133X195MM"):
            self.assertEqual(normalize_tissue_size(raw), "133x195mm", raw)
        self.assertEqual(normalize_tissue_size("小码"), "S")
        self.assertEqual(normalize_tissue_size("中码"), "M")
        self.assertEqual(normalize_tissue_size("M码"), "M")
        self.assertEqual(normalize_tissue_size("大号"), "L")
        self.assertEqual(normalize_tissue_size("加大码"), "XL")
        for raw in (None, "", "未知", "无", "均码"):
            self.assertIsNone(normalize_tissue_size(raw), raw)


# ---------------------------------------------------------------------------
# 2. Benchmark / xianbao
# ---------------------------------------------------------------------------
class Phase21BenchmarkTests(TempDirMixin, unittest.IsolatedAsyncioTestCase):
    def _append(self, db: str, *, price: float, rebate: float, now: int, **paper):
        if paper:
            a = make_analysis(
                category="纸品-抽纸常规3层", brand="洁柔", series_or_product=paper.get("product", "粉Face抽纸"),
                price_scope="order_total", final_cash_price=price, rebate_scope="order_total" if rebate else "none",
                rebate_cash_value=rebate, unit_spec_value=100, unit_spec_unit="抽", packs_per_item=24,
                buy_quantity=1, tissue_layers=3, tissue_size=paper.get("size"),
            )
            title = f"洁柔 {paper.get('product', '粉Face抽纸')} 100抽×24包"
        else:
            a = make_analysis(
                price_scope="order_total", final_cash_price=price,
                rebate_scope="order_total" if rebate else "none", rebate_cash_value=rebate,
                unit_spec_value=5, unit_spec_unit="kg", packs_per_item=1, buy_quantity=1,
            )
            title = "三全 猪肉水饺 5kg"
        c = compute_price(a, title=title, summary="")
        assert c.ok, c.invalid_reason
        deal = make_deal(title=title)
        action = upsert_price_history(db, calc=c, analysis=a, deal=deal, now=now)
        assert action == "appended"
        return c, a, deal

    def test_completed_days_thresholds_and_append_only(self) -> None:
        db = str(self.make_tempdir() / "bench.db")
        init_db(db)
        day_start, _ = beijing_day_bounds(1_800_000_000)
        # Three completed days: daily mins (after 5元 order rebate): 1.0, 1.2, 1.4 元/斤
        # prices cash 15, 17, 19 => eff 10/10=1.0, 12/10=1.2, 14/10=1.4 (5kg x1 = 10 jin)
        for i, cash in enumerate((15.0, 17.0, 19.0), start=3):
            self._append(db, price=cash, rebate=5.0, now=day_start - i * 86400 + 3600)
        # Today: append two quotes; local stats must ignore today's rows.
        c_today, _, _ = self._append(db, price=15.0, rebate=5.0, now=day_start + 100)
        self._append(db, price=13.0, rebate=5.0, now=day_start + 200)
        stats = query_local_stats(db, calc=c_today, now=day_start + 1000)
        self.assertEqual(stats.days, 3)
        self.assertAlmostEqual(stats.median_unit, 1.2)
        self.assertAlmostEqual(stats.min_unit, 1.0)
        with connect(db) as conn:
            rows = conn.execute("SELECT id, effective_unit_price FROM price_history ORDER BY id").fetchall()
        self.assertEqual(len(rows), 5)  # append-only: today's two quotes each got a new immutable id
        self.assertEqual(len({r["id"] for r in rows}), 5)
        # thresholds: median 1.2, prior min 1.0; use real computed quotes at exact unit prices
        def cls_for(eff_cash: float):
            a = make_analysis(
                price_scope="order_total", final_cash_price=eff_cash, rebate_scope="none",
                rebate_cash_value=0, unit_spec_value=500, unit_spec_unit="g", packs_per_item=1, buy_quantity=1,
            )
            c = compute_price(a, title="三全 水饺 500g", summary="")
            assert c.ok
            snap = build_benchmark_snapshot(query_local_stats(db, calc=c, now=day_start + 1000), calc=c, xianbao=None)
            return classify_alert(calc=c, benchmark=snap, analysis=a, history_low="")
        # median 1.2 / min 1.0:
        r95 = cls_for(0.95)  # below median 20.8%, below min 5.0% -> hot/new low
        self.assertEqual(r95.tier, "hot")
        self.assertTrue(r95.new_low)
        r96 = cls_for(0.96)  # below median exactly 20%, below min 4% only -> normal, new low
        self.assertEqual(r96.tier, "normal")
        self.assertTrue(r96.new_low)
        r108 = cls_for(1.08)  # below median exactly 10%, above min -> normal
        self.assertEqual(r108.tier, "normal")
        self.assertFalse(r108.new_low)
        r109 = cls_for(1.09)  # below median 9.2% -> none
        self.assertIsNone(r109.tier)
        # 1 day of history (cold start): 10.00 -> 9.99 (one cent cheaper) must never be hot/pushed
        db2 = str(self.make_tempdir() / "cold.db")
        init_db(db2)
        self._append(db2, price=10.0, rebate=0.0, now=day_start - 86400 + 3600)
        a = make_analysis(price_scope="order_total", final_cash_price=9.99, rebate_scope="none", rebate_cash_value=0)
        c = compute_price(a, title="三全 水饺 500g", summary="")
        snap2 = build_benchmark_snapshot(query_local_stats(db2, calc=c, now=day_start + 1000), calc=c, xianbao=None)
        self.assertTrue(snap2.cold_start)
        cls2 = classify_alert(calc=c, benchmark=snap2, analysis=a, history_low="")
        self.assertIsNone(cls2.tier)

    async def test_xianbao_type_defence_brand_crosstalk_and_group_caliber(self) -> None:
        reset_xianbao_stats()
        # candidates is not a list -> safe None, anomaly recorded, no TypeError
        stats: dict[str, int] = {}
        self.assertIsNone(normalize_xianbao_market({"candidates": {"bad": 1}}, "title", stats=stats))
        self.assertEqual(stats.get("candidates_not_list"), 1)
        self.assertIsNone(normalize_xianbao_market({"candidates": "oops"}, "title", stats=stats))
        self.assertIsNone(normalize_xianbao_market({"candidates": [None, 3, "x"]}, "title", stats=stats))
        self.assertIsNone(normalize_xianbao_market(None, "id", stats=stats))
        self.assertIsNone(normalize_xianbao_market({"verdict": 123}, "id", stats=stats))
        # brand mismatch: must NOT fall back to unrelated candidate even with verdict best
        unrelated = {
            "candidates": [{
                "verdict": "best", "verdict_label": "历史低位", "decidable_hint": True,
                "title_sample": "甲牌 芝麻汤圆 500g 8.8元", "last_price": 8.8, "points_total": 9,
            }]
        }
        self.assertIsNone(normalize_xianbao_market(unrelated, "title", brand="三全", product="猪肉水饺"))
        # same brand but different product (汤圆 != 水饺) rejected
        same_brand_wrong_product = {
            "candidates": [{
                "verdict": "best", "verdict_label": "历史低位", "decidable_hint": True,
                "title_sample": "三全 喜羊羊 黑芝麻汤圆 160g 13.9元",
            }]
        }
        self.assertIsNone(
            normalize_xianbao_market(same_brand_wrong_product, "title", brand="三全", product="猪肉水饺")
        )
        # matching brand + product still never tier-eligible in title/group mode
        matching = {
            "caliber": "group",
            "note": "caliber=group 组口径",
            "candidates": [{
                "verdict": "best", "verdict_label": "历史低位", "decidable_hint": True,
                "title_sample": "三全 猪肉水饺 500g 9.9元",
            }],
        }
        market = normalize_xianbao_market(matching, "title", brand="三全", product="猪肉水饺")
        self.assertIsNotNone(market)
        self.assertFalse(market["tier_eligible"])
        self.assertEqual(market["caliber"], "group")
        # Exact article ID is the only path allowed to help cold-start tiering.
        id_market = normalize_xianbao_market(
            {"verdict": "best", "verdict_label": "历史低位", "price": {"sample_days": 8, "min_90d_unit": 2.5, "median_90d_unit": 3.0, "current_unit": 2.6}, "article": {"title": "三全 猪肉水饺"}},
            "id",
        )
        self.assertTrue(id_market["tier_eligible"])
        self.assertEqual(id_market["sample_days"], 8)
        # classify ignores title/group candidates even if a snapshot claims best
        a = make_analysis()
        c = compute_price(a, title="三全 猪肉水饺 500g 9.9元", summary="")
        snap = BenchmarkSnapshot(
            local_days=0, local_count=0, local_min_unit=None, local_avg_unit=None, cold_start=True,
            xianbao=market, xianbao_mode="title", xianbao_verdict="best", xianbao_label="历史低位",
        )
        self.assertIsNone(classify_alert(calc=c, benchmark=snap, analysis=a, history_low="").tier)
        snap_id = BenchmarkSnapshot(
            local_days=0, local_count=0, local_min_unit=None, local_avg_unit=None, cold_start=True,
            xianbao=id_market, xianbao_mode="id", xianbao_verdict="best", xianbao_label="历史低位",
        )
        self.assertEqual(classify_alert(calc=c, benchmark=snap_id, analysis=a, history_low="").tier, "normal")

    async def test_xianbao_client_still_caches_and_rate_limits(self) -> None:
        now = {"t": 1000.0}
        calls = {"n": 0}

        def handler(request: httpx.Request) -> httpx.Response:
            calls["n"] += 1
            return httpx.Response(200, json={"code": 0, "data": {"verdict": "best", "price": {"sample_days": 3}}})

        client = XianbaoPriceClient(
            transport=httpx.MockTransport(handler), clock=lambda: now["t"], rate_limit=2, cache_ttl=600
        )
        try:
            await client.fetch_by_article_id(1)
            await client.fetch_by_article_id(1)
            self.assertEqual(calls["n"], 1)
        finally:
            await client.aclose()

    def test_tissue_buckets_unknown_size_separate_and_roll_weight_not_size_dependent(self) -> None:
        db = str(self.make_tempdir() / "tissue.db")
        init_db(db)
        day_start, _ = beijing_day_bounds(1_800_000_000)
        # 3 completed days of S and L each; S cheap 10.0, L expensive 20.0
        for i in (1, 2, 3):
            self._append(db, price=10.0, rebate=0.0, now=day_start - i * 86400 + 3600, size="S")
            self._append(db, price=20.0, rebate=0.0, now=day_start - i * 86400 + 3700, size="L")
        a_s = make_analysis(
            category="纸品-抽纸常规3层", brand="洁柔", series_or_product="粉Face抽纸",
            price_scope="order_total", final_cash_price=10.0, rebate_scope="none", rebate_cash_value=0,
            unit_spec_value=100, unit_spec_unit="抽", packs_per_item=24, buy_quantity=1, tissue_layers=3,
            tissue_size="133*195 mm",
        )
        c_s = compute_price(a_s, title="洁柔 抽纸 133*195mm 100抽×24包", summary="")
        self.assertEqual(c_s.tissue_size, "133x195mm")
        stats_s = query_local_stats(db, calc=c_s, now=day_start + 3600)
        self.assertEqual(stats_s.days, 0)  # canonical mm bucket separate from legacy code buckets
        # legacy code bucket "S" with matching canonical dimension in calc
        a_s2 = make_analysis(**{**a_s.model_dump(), "tissue_size": "S"})
        c_s2 = compute_price(a_s2, title="洁柔 抽纸 S码 100抽×24包", summary="")
        stats_s2 = query_local_stats(db, calc=c_s2, now=day_start + 3600)
        self.assertEqual(stats_s2.days, 3)
        self.assertAlmostEqual(stats_s2.median_unit, 10.0 / 24.0)
        # missing-size quote: its own unknown bucket (0 days) and classification never pushes
        a_none = make_analysis(**{**a_s.model_dump(), "tissue_size": None})
        c_none = compute_price(a_none, title="洁柔 抽纸 100抽×24包", summary="")
        stats_none = query_local_stats(db, calc=c_none, now=day_start + 3600)
        self.assertEqual(stats_none.days, 0)
        snap_mixed = BenchmarkSnapshot(
            local_days=5, local_count=5, local_min_unit=10.0 / 24, local_avg_unit=15.0 / 24, cold_start=False,
        )
        cls_none = classify_alert(calc=c_none, benchmark=snap_mixed, analysis=a_none, history_low="🏷️历史新低")
        self.assertIsNone(cls_none.tier)
        self.assertTrue(cls_none.size_missing_no_new_low)
        # roll paper by weight ignores tissue size (uses g -> 元/斤 and no size filter)
        a_roll = make_analysis(
            category="纸品-卷纸", brand="洁柔", series_or_product="卷纸", price_scope="order_total",
            final_cash_price=30.0, rebate_scope="none", rebate_cash_value=0, unit_spec_value=200,
            unit_spec_unit="g", packs_per_item=10, buy_quantity=1, tissue_size=None,
        )
        c_roll = compute_price(a_roll, title="洁柔 卷纸 200g×10卷", summary="")
        self.assertEqual(c_roll.standard_unit_label, "元/斤")
        self.assertFalse(c_roll.display_only)
        a_roll_l = make_analysis(**{**a_roll.model_dump(), "tissue_size": "L"})
        c_roll_l = compute_price(a_roll_l, title="洁柔 卷纸 200g×10卷", summary="")
        self._append(db, price=40.0, rebate=0.0, now=day_start - 86400 + 3600)
        # just verify query ignores size for roll: insert via append and compare
        a_roll_deal = make_deal(title="洁柔 卷纸 200g×10卷")
        upsert_price_history(db, calc=c_roll, analysis=a_roll, deal=a_roll_deal, now=day_start - 2 * 86400 + 3600)
        stats_roll = query_local_stats(db, calc=c_roll_l, now=day_start + 3600)
        self.assertGreaterEqual(stats_roll.days, 1)

    def test_spec_warning_key_and_cooldown(self) -> None:
        db = str(self.make_tempdir() / "spec.db")
        init_db(db)
        a = make_analysis(price_scope="conditional_unclear")
        c = compute_price(a, title="三全 猪肉水饺 500g", summary="")
        deal = make_deal(title="三全 猪肉水饺 500g", url="https://u.jd.com/a")
        k = spec_warning_key(c, deal)
        self.assertTrue(k.startswith("spec:"))
        self.assertEqual(k, spec_warning_key(c, make_deal(title="三全 猪肉水饺 500g", url="https://u.jd.com/b")))
        # unknown brand/product -> source + article/title fingerprint
        a_bad = make_analysis(price_scope="conditional_unclear", brand="")
        c_bad = compute_price(a_bad, title="无名 500g", summary="")
        deal_article = make_deal(title="无名 500g", url="http://new.xianbao.fun/haodan/12345.html")
        k2 = spec_warning_key(c_bad, deal_article)
        self.assertEqual(k2, spec_warning_key(c_bad, make_deal(title="不同标题", url="http://new.xianbao.fun/haodan/12345.html")))
        # spec cooldown: fixed 12h, no price-drop bypass
        t0 = 1_800_000_000
        self.assertTrue(check_deal_cooldown(db, k, 0.0, t0))
        record_deal_alert(db, k, 0.0, t0)
        self.assertFalse(check_deal_cooldown(db, k, 0.0, t0 + 1500))  # 25 min later blocked
        self.assertFalse(check_deal_cooldown(db, k, 0.0001, t0 + 3600))
        self.assertTrue(check_deal_cooldown(db, k, 0.0, t0 + 12 * 3600))


# ---------------------------------------------------------------------------
# 3. Region / cards / HTML / dispatcher
# ---------------------------------------------------------------------------
class Phase21NotificationTests(TempDirMixin, unittest.IsolatedAsyncioTestCase):
    async def test_region_warning_exclusion_priority(self) -> None:
        true_cases = [
            "全国可拍，示例省除外", "示例市除外", "除示例省外", "不发示例省", "示例省不发货",
            "限江浙沪", "仅限广东", "其他省市", "示例省以外地区不发", "不含示例市",
        ]
        false_cases = [None, "", "全国", "全国包邮", "不限", "示例省示例市", "仅限示例省", "示例省有货", "示例省省内包邮"]
        # Configured region: explicit exclusion wins over "全国"; other-region exclusions stay quiet.
        self.assertFalse(is_region_warning("全国（新疆西藏除外）", "示例省", "示例市"))
        for text in true_cases:
            with self.subTest(configured_true=text):
                self.assertTrue(is_region_warning(text, "示例省", "示例市"), text)
        for text in false_cases:
            with self.subTest(configured_false=text):
                self.assertFalse(is_region_warning(text, "示例省", "示例市"), text)
        # No configured region: show extracted original hint for meaningful restrictions.
        for text in (None, "", "全国", "全国包邮", "不限", "无限制"):
            self.assertFalse(is_region_warning(text), text)
        for text in ("全国可拍，示例省除外", "仅限示例省", "示例省有货", "限江浙沪", "全国（新疆西藏除外）"):
            self.assertTrue(is_region_warning(text), text)

    def test_card_wording_strict_and_partial_no_savings(self) -> None:
        a = make_analysis(
            price_scope="per_item", final_cash_price=9.9, buy_quantity=3, packs_per_item=1,
            rebate_scope="order_total", rebate_cash_value=5, rebate_desc="猫超卡",
            evidence_quotes=["9.9元/袋", "返5元猫超卡"],
        )
        c = compute_price(a, title="三全 猪肉水饺 500g 拍3袋", summary="返5元猫超卡")
        deal = make_deal(title="三全 猪肉水饺 500g 拍3袋", summary="返5元猫超卡 ￥AbCd1234￥")
        bench = BenchmarkSnapshot(
            local_days=5, local_count=5, local_min_unit=8.0, local_avg_unit=10.0, cold_start=False,
            savings_vs_avg=5.3,
        )
        cls_normal = classify_alert(calc=c, benchmark=bench, analysis=a, history_low="")
        # eff 8.23 vs median 10 => 17.7% below; above prior min 8.0 -> normal, NOT a new low
        self.assertEqual(cls_normal.tier, "normal")
        self.assertFalse(cls_normal.new_low)
        html, _ = build_deal_card(
            tier="normal", calc=c, analysis=a, benchmark=bench, deal=deal, history_low="",
            classification=cls_normal,
        )
        self.assertIn("低于近期均价 17.7%", html)
        self.assertNotIn("创近90天新低", html)
        self.assertIn("折合实付 ¥24.70（500g × 3，共 3 斤）", html)
        self.assertIn("含返 ¥5.00 猫超卡", html)
        self.assertIn("少花 ¥5.30", html)
        # hot new-low card DOES say 创近90天新低
        bench_hot = BenchmarkSnapshot(
            local_days=5, local_count=5, local_min_unit=9.0, local_avg_unit=11.0, cold_start=False,
            savings_vs_avg=8.3,
        )
        cls_hot = classify_alert(calc=c, benchmark=bench_hot, analysis=a, history_low="")
        self.assertEqual(cls_hot.tier, "hot")
        self.assertTrue(cls_hot.new_low)
        html_hot, _ = build_deal_card(
            tier="hot", calc=c, analysis=a, benchmark=bench_hot, deal=deal, history_low="",
            classification=cls_hot,
        )
        self.assertIn("创近90天新低", html_hot)
        self.assertIn("低于近期均价 25.2%", html_hot)
        self.assertIn("破底漏价", html_hot)
        # cold-start card with explicit history_low is normal and never claims our 90d new low
        bench_cold = BenchmarkSnapshot(
            local_days=0, local_count=0, local_min_unit=None, local_avg_unit=None, cold_start=True,
        )
        cls_cold = classify_alert(calc=c, benchmark=bench_cold, analysis=a, history_low="🏷️历史新低")
        self.assertEqual(cls_cold.tier, "normal")
        self.assertFalse(cls_cold.new_low)
        html_cold, _ = build_deal_card(
            tier="normal", calc=c, analysis=a, benchmark=bench_cold, deal=deal,
            history_low="🏷️历史新低", classification=cls_cold,
        )
        self.assertNotIn("创近90天新低", html_cold)
        self.assertNotIn("低于近期均价", html_cold)
        self.assertIn("常规好价", html_cold)

    def test_html_builders_clip_raw_before_escape_and_chunks_balance_tags(self) -> None:
        long_title = "<script>" + "超长标题&<>" * 600
        a = make_analysis(
            brand="A&B<script>", series_or_product="<五常>大米" * 200,
            how_to_buy="<b>点击</b> " + "x" * 5000, region_restriction="全国可拍，示例省除外",
        )
        c = compute_price(a, title=long_title, summary="")
        deal = make_deal(title=long_title, summary="<img src=x onerror=alert(1)> ￥AbCd1234￥", url="https://u.jd.com/x")
        bench = BenchmarkSnapshot(local_days=0, local_count=0, local_min_unit=None, local_avg_unit=None, cold_start=True)
        html, _ = build_deal_card(tier="normal", calc=c, analysis=a, benchmark=bench, deal=deal)
        self.assertLessEqual(len(html), 4096)
        self.assertTrue(tag_balanced(html))
        self.assertNotIn("<script>", html)
        self.assertNotIn("<img", html)
        # Recent list: many long rows are chunked by complete entries, each <= 3500 plain chars
        rows = []
        for i in range(30):
            payload = json.dumps({
                "title": f"<b>商品{i}</b> " + "超长标题" * 80,
                "price_raw": f"{i}.99",
                "url": f"https://u.jd.com/{i}?a=1&b=2",
            }, ensure_ascii=False)
            rows.append({"raw_title": f"标题{i}&<x> " + "长" * 300, "raw_payload": payload, "source": "xianbao_zdm"})
        chunks = format_recent_messages(rows)
        self.assertGreater(len(chunks), 1)
        combined = "\n".join(chunks)
        for i in range(30):
            self.assertIn(f"标题{i}&amp;&lt;x&gt;", combined)
        for chunk in chunks:
            self.assertLessEqual(len(html_to_plain(chunk, limit=0)), 3500)
            self.assertLessEqual(len(chunk), 4000)
            self.assertTrue(tag_balanced(chunk), chunk[:200])
        # Dynamic blocklist chunking
        blocks = format_block_messages([f"关键词{i}" + "长" * 40 for i in range(200)])
        self.assertGreater(len(blocks), 1)
        for chunk in blocks:
            self.assertTrue(tag_balanced(chunk))
            self.assertLessEqual(len(html_to_plain(chunk, limit=0)), 3500)
        # partial price card has no order total/savings
        a_part = make_analysis(price_scope="per_item", final_cash_price=9.9, buy_quantity=None)
        c_part = compute_price(a_part, title="三全 水饺 500g 每袋9.9元", summary="")
        part_html, _ = build_partial_price_card(calc=c_part, analysis=a_part, deal=deal)
        self.assertTrue(tag_balanced(part_html))
        self.assertLessEqual(len(part_html), 4096)

    async def test_send_message_html_400_degrades_to_plain_once(self) -> None:
        calls: list[dict] = []

        def handler(request: httpx.Request) -> httpx.Response:
            body = json.loads(request.content.decode("utf-8"))
            calls.append(body)
            if len(calls) == 1:
                return httpx.Response(400, json={
                    "ok": False, "error_code": 400,
                    "description": "Bad Request: can't parse entities: Unsupported start tag \"<x\" at byte offset 10",
                })
            return httpx.Response(200, json={"ok": True, "result": {"message_id": 1}})

        bot = TelegramBot(token="t", allowed_chat_id=1, proxy="", db_path=":memory:", dry_run=True, started_at=0)
        bot._client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
        try:
            broken_html = "<b>标题</b> 价格 <5元 <a href=\"https://x\">链接</a>"
            ok = await bot.send_message(broken_html, parse_mode="HTML")
        finally:
            await bot._client.aclose()
        self.assertTrue(ok)
        self.assertEqual(len(calls), 2)
        self.assertEqual(calls[0].get("parse_mode"), "HTML")
        self.assertNotIn("parse_mode", calls[1])  # plain fallback once
        self.assertLessEqual(len(calls[1]["text"]), 3500)
        self.assertNotIn("<b>", calls[1]["text"])
        self.assertEqual(html_to_plain("<b>A</b> &amp; <i>B</i>"), "A & B")
        # Overlength assembled HTML is never sliced: it degrades to short plain text
        calls_long: list[dict] = []

        def handler_long(request: httpx.Request) -> httpx.Response:
            calls_long.append(json.loads(request.content.decode("utf-8")))
            return httpx.Response(200, json={"ok": True, "result": {"message_id": 1}})

        bot_long = TelegramBot(token="t", allowed_chat_id=1, proxy="", db_path=":memory:", dry_run=True, started_at=0)
        bot_long._client = httpx.AsyncClient(transport=httpx.MockTransport(handler_long))
        try:
            ok_long = await bot_long.send_message("<b>" + "长" * 5000 + "</b>", parse_mode="HTML")
        finally:
            await bot_long._client.aclose()
        self.assertTrue(ok_long)
        self.assertEqual(len(calls_long), 1)
        self.assertNotIn("parse_mode", calls_long[0])
        self.assertLessEqual(len(calls_long[0]["text"]), 3500)
        self.assertNotIn("<b>", calls_long[0]["text"])
        # non-format 400 does not trigger a misleading plain retry
        calls2: list[dict] = []

        def handler2(request: httpx.Request) -> httpx.Response:
            calls2.append(json.loads(request.content.decode("utf-8")))
            return httpx.Response(400, json={"ok": False, "description": "Bad Request: chat not found"})

        bot2 = TelegramBot(token="t", allowed_chat_id=1, proxy="", db_path=":memory:", dry_run=True, started_at=0)
        bot2._client = httpx.AsyncClient(transport=httpx.MockTransport(handler2))
        try:
            ok2 = await bot2.send_message("正常", parse_mode="HTML")
        finally:
            await bot2._client.aclose()
        self.assertFalse(ok2)
        self.assertEqual(len(calls2), 1)

    async def test_dispatcher_concurrent_claim_and_stale_recovery(self) -> None:
        db = str(self.make_tempdir() / "q.db")
        init_db(db)
        t0 = 1_800_000_000
        nid = enqueue_notification(
            db, event_id=1, chat_id=42, html_text="<b>卡片</b>", reply_markup_json=None,
            now=t0, kind="hot", dedup_key="deal:" + "a" * 40, unit_price=10.0,
        )
        entered = asyncio.Event()
        release = asyncio.Event()
        calls: list[dict] = []

        class SlowSender:
            async def send_message(self, text: str, **kwargs):
                calls.append({"text": text, **kwargs})
                entered.set()
                await release.wait()
                return True

        d1 = NotificationDispatcher(db, SlowSender())
        d2 = NotificationDispatcher(db, SlowSender())
        t1 = asyncio.create_task(d1.process_due(now=t0))
        await entered.wait()
        t2 = asyncio.create_task(d2.process_due(now=t0))
        await asyncio.sleep(0.05)
        release.set()
        res1, res2 = await asyncio.gather(t1, t2)
        self.assertEqual(len(calls), 1, (res1, res2))  # never sent twice
        self.assertIn(f"sent:{nid}", res1 + res2)
        with connect(db) as conn:
            row = conn.execute("SELECT status, sent_at FROM notify_queue WHERE id=?", (nid,)).fetchone()
            dedup = conn.execute("SELECT last_unit_price, last_pushed_at FROM alert_dedup WHERE dedup_key LIKE 'deal:%'").fetchone()
            pending = conn.execute("SELECT COUNT(*) FROM alert_pending").fetchone()[0]
        self.assertEqual(row["status"], "sent")
        self.assertEqual(row["sent_at"], t0)
        self.assertAlmostEqual(dedup["last_unit_price"], 10.0)  # cooldown written on delivery
        self.assertEqual(pending, 0)
        # stale 'sending' row (crashed dispatcher) is recovered after claim timeout
        nid2 = enqueue_notification(db, event_id=2, chat_id=42, html_text="<b>卡片2</b>", reply_markup_json=None, now=t0)
        with connect(db) as conn:
            conn.execute("UPDATE notify_queue SET status='sending', claimed_at=? WHERE id=?", (t0, nid2))
        sender2 = self._RecordingSender()
        d3 = NotificationDispatcher(db, sender2, claim_timeout_seconds=300)
        actions = await d3.process_due(now=t0 + 100)
        self.assertNotIn(f"sent:{nid2}", actions)
        actions = await d3.process_due(now=t0 + 301)
        self.assertIn("recovered:1", actions)
        self.assertIn(f"sent:{nid2}", actions)
        self.assertEqual(len(sender2.calls), 1)

    async def test_cooldown_only_after_delivery_placeholder_update_and_heartbeat(self) -> None:
        db = str(self.make_tempdir() / "c.db")
        init_db(db)
        t0 = 1_800_000_000
        deal_key = "deal:" + "b" * 40
        # enqueue via atomic commit helper
        res = commit_event_outcome(
            db, event_id=1, decision=DECISION_ANALYZED, reason="push_queued:hot", now=t0,
            notification={"chat_id": 42, "html_text": "<b>旧价 10.00</b>", "reply_markup_json": None,
                          "kind": "hot", "dedup_key": deal_key, "unit_price": 10.0},
        )
        self.assertEqual(res["queue_status"], "enqueued")
        nid = res["notification_id"]
        with connect(db) as conn:
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM alert_dedup WHERE dedup_key=?", (deal_key,)).fetchone()[0], 0)
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM alert_pending WHERE dedup_key=?", (deal_key,)).fetchone()[0], 1)
        self.assertTrue(alert_pending_count(db, deal_key))
        # pending same key with LOWER price updates the same queued message content
        res2 = commit_event_outcome(
            db, event_id=2, decision=DECISION_ANALYZED, reason="push_queued:hot", now=t0 + 60,
            notification={"chat_id": 42, "html_text": "<b>新低价 9.00</b>", "reply_markup_json": None,
                          "kind": "hot", "dedup_key": deal_key, "unit_price": 9.0},
        )
        self.assertEqual(res2["queue_status"], "updated_lower")
        self.assertEqual(res2["notification_id"], nid)
        with connect(db) as conn:
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM notify_queue").fetchone()[0], 1)
            row = conn.execute("SELECT html_text, unit_price, status FROM notify_queue WHERE id=?", (nid,)).fetchone()
        self.assertIn("9.00", row["html_text"])
        self.assertAlmostEqual(row["unit_price"], 9.0)
        # pending same key with HIGHER price is kept pending (no duplicate queue item)
        res3 = commit_event_outcome(
            db, event_id=3, decision=DECISION_ANALYZED, reason="push_queued:hot", now=t0 + 120,
            notification={"chat_id": 42, "html_text": "<b>更高 11.00</b>", "reply_markup_json": None,
                          "kind": "hot", "dedup_key": deal_key, "unit_price": 11.0},
        )
        self.assertEqual(res3["queue_status"], "pending_kept")
        # failed send keeps placeholder, does NOT write cooldown; then expires and releases placeholder
        fail_sender = self._RecordingSender([False])
        dispatcher = NotificationDispatcher(db, fail_sender, retry_delays=(60, 180, 300))
        actions = await dispatcher.process_due(now=t0 + 200)
        self.assertTrue(any(a.startswith("retry:") for a in actions), actions)
        with connect(db) as conn:
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM alert_dedup WHERE dedup_key=?", (deal_key,)).fetchone()[0], 0)
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM alert_pending WHERE dedup_key=?", (deal_key,)).fetchone()[0], 1)
        # after expiry (2h from last update at t0+120 => expires t0+120+7200), placeholder released, no stale send
        actions = await dispatcher.process_due(now=t0 + 120 + 7200)
        self.assertIn("expired:1", actions)
        self.assertEqual(len(fail_sender.calls), 1)
        self.assertFalse(alert_pending_count(db, deal_key))
        self.assertEqual(check_deal_cooldown(db, deal_key, 9.0, t0 + 120 + 7200), True)
        # can enqueue again after expiry, and confirmed delivery writes cooldown + heartbeat timestamps
        hb = HeartbeatMonitor(db, started_at=t0)
        good_sender = self._RecordingSender([True])
        res4 = commit_event_outcome(
            db, event_id=4, decision=DECISION_ANALYZED, reason="push_queued:hot", now=t0 + 7300,
            notification={"chat_id": 42, "html_text": "<b>重新 8.50</b>", "reply_markup_json": None,
                          "kind": "hot", "dedup_key": deal_key, "unit_price": 8.5},
        )
        self.assertEqual(res4["queue_status"], "enqueued")
        d2 = NotificationDispatcher(db, good_sender, heartbeat=hb)
        actions = await d2.process_due(now=t0 + 7300)
        self.assertIn(f"sent:{res4['notification_id']}", actions)
        self.assertEqual(hb.last_product_delivered_ts, t0 + 7300)
        self.assertEqual(hb.last_notify_success_ts, t0 + 7300)
        self.assertFalse(check_deal_cooldown(db, deal_key, 8.5, t0 + 7300 + 3600))
        self.assertTrue(check_deal_cooldown(db, deal_key, 8.0, t0 + 7300 + 3600))  # >=5% drop can repush
        self.assertTrue(check_deal_cooldown(db, deal_key, 8.5, t0 + 7300 + 12 * 3600))

    class _RecordingSender:
        def __init__(self, results: list | None = None) -> None:
            self.results = list(results or [])
            self.calls: list[dict] = []

        async def send_message(self, text: str, **kwargs):
            self.calls.append({"text": text, **kwargs})
            if self.results:
                r = self.results.pop(0)
                if isinstance(r, BaseException):
                    raise r
                return bool(r)
            return True


# ---------------------------------------------------------------------------
# 4. LLM client / webhook / gates / observability / migration
# ---------------------------------------------------------------------------
class Phase21WebhookTests(TempDirMixin, unittest.TestCase):
    def _settings(self, tmp: Path, **overrides) -> Settings:
        data = dict(
            dry_run=True,
            webhook_token=TOKEN,
            db_path=str(tmp / "deal.db"),
            log_dir=str(tmp / "logs"),
            rules_path=str(RULES_EXAMPLE),
            tg_bot_token="",
            tg_allowed_chat_id=None,
            tg_proxy="",
            deepseek_api_key="",
            deepseek_model="deepseek-chat",
            daily_llm_cap=600,
        )
        data.update(overrides)
        return Settings(**data)

    def _post(self, client: TestClient, payload: dict):
        return client.post("/webhook/xianbao", json=payload, headers={"X-Webhook-Token": TOKEN})

    async def test_deepseek_config_error_no_retry_and_retryable_policy(self) -> None:
        attempts = {"n": 0}
        quota = {"n": 0}

        def handler_400(request: httpx.Request) -> httpx.Response:
            attempts["n"] += 1
            return httpx.Response(400, text="bad request")

        def quota_check():
            quota["n"] += 1
            return True, quota["n"], 100, False

        client = DeepSeekClient(api_key="k", retry_delay=0, transport=httpx.MockTransport(handler_400))
        try:
            with self.assertRaises(LLMConfigError) as ctx:
                await client.analyze(make_deal(), quota_check=quota_check)
            self.assertEqual(ctx.exception.status_code, 400)
            self.assertEqual(attempts["n"], 1)  # no retry
            self.assertEqual(quota["n"], 1)  # only one quota unit
        finally:
            await client.aclose()

        # 429 then success IS retried, quota charged per HTTP attempt
        seq = {"n": 0}

        def handler_429_then_ok(request: httpx.Request) -> httpx.Response:
            seq["n"] += 1
            if seq["n"] == 1:
                return httpx.Response(429, text="rate limited")
            return httpx.Response(200, json={"choices": [{"message": {"content": json.dumps(analysis_data(), ensure_ascii=False)}}]})

        quota2 = {"n": 0}

        def quota_check2():
            quota2["n"] += 1
            return True, quota2["n"], 100, False

        client2 = DeepSeekClient(api_key="k", retry_delay=0, transport=httpx.MockTransport(handler_429_then_ok))
        try:
            res = await client2.analyze(make_deal(), quota_check=quota_check2)
            self.assertTrue(res.is_target_deal)
            self.assertEqual(seq["n"], 2)
            self.assertEqual(quota2["n"], 2)
        finally:
            await client2.aclose()

        # 500 twice -> retried once then raises (no config error)
        seq3 = {"n": 0}

        def handler_500(request: httpx.Request) -> httpx.Response:
            seq3["n"] += 1
            return httpx.Response(500, text="err")

        quota3 = {"n": 0}

        def quota_check3():
            quota3["n"] += 1
            return True, quota3["n"], 100, False

        client3 = DeepSeekClient(api_key="k", retry_delay=0, transport=httpx.MockTransport(handler_500))
        try:
            with self.assertRaises(LLMParseError) as ctx3:
                await client3.analyze(make_deal(), quota_check=quota_check3)
            self.assertNotIsInstance(ctx3.exception, LLMConfigError)
            self.assertEqual(seq3["n"], 2)
            self.assertEqual(quota3["n"], 2)
        finally:
            await client3.aclose()

        # HTTP 200 with malformed JSON is not retried (only timeout/network/429/5xx retry)
        seq4 = {"n": 0}

        def handler_bad_json(request: httpx.Request) -> httpx.Response:
            seq4["n"] += 1
            return httpx.Response(200, json={"choices": [{"message": {"content": "{not json"}}]})

        quota4 = {"n": 0}

        def quota_check4():
            quota4["n"] += 1
            return True, quota4["n"], 100, False

        client4 = DeepSeekClient(api_key="k", retry_delay=0, transport=httpx.MockTransport(handler_bad_json))
        try:
            with self.assertRaises(LLMParseError):
                await client4.analyze(make_deal(), quota_check=quota_check4)
            self.assertEqual(seq4["n"], 1)
            self.assertEqual(quota4["n"], 1)
        finally:
            await client4.aclose()

    def test_gate_scoping_complete_words_and_multiprice(self) -> None:
        rules = load_rules(RULES_EXAMPLE)
        # 迷你小馒头 food tub must PASS (small-spec words scoped to paper/wipes/wash only)
        self.assertIsNone(evaluate_gates(make_deal(title="迷你小馒头 1kg 9.9元", price_raw=""), rules))
        self.assertIsNone(evaluate_gates(make_deal(title="便携装小馒头 1kg 9.9元", price_raw=""), rules))
        # same words still blocked in paper / wipes / wash buckets
        self.assertIn("迷你", evaluate_gates(make_deal(title="得宝 迷你湿巾 6包 9.9元", price_raw=""), rules) or "")
        self.assertIn("便携", evaluate_gates(make_deal(title="维达 便携抽纸 6包 9.9元", price_raw=""), rules) or "")
        self.assertIn("旅行装", evaluate_gates(make_deal(title="某品牌 旅行装洗发水 10元", price_raw=""), rules) or "")
        # deterministic non-target complete words
        for word, title in {
            "面包机": "东菱 面包机 5.9元 好价", "面包糠": "某品牌 面包糠 500g 6.9元",
            "薯片": "乐事 薯片 70g 6元", "饼干碎": "某品牌 饼干碎 500g 9.9元",
            "猫抓板": "某品牌 猫抓板 9.9元", "洗衣机": "海尔 洗衣机 999元",
            "牙刷架": "某品牌 牙刷架 9.9元", "牙膏架": "某品牌 牙膏架 12元",
        }.items():
            reason = evaluate_gates(make_deal(title=title, price_raw=""), rules)
            self.assertIsNotNone(reason, word)
            self.assertIn(word, reason, word)
        # empty price_raw with explicit multi-item price expressions passes the no-price gate
        for title, summary in (
            ("三全 猪肉水饺 500g×3袋 3件29", ""),
            ("三全 猪肉水饺 500g×3袋", "拍3件29.9"),
            ("洁柔 抽纸 3件29.9", ""),
        ):
            self.assertIsNone(evaluate_gates(make_deal(title=title, summary=summary, price_raw=""), rules), (title, summary))
        # still no-price when no expression at all
        self.assertEqual(evaluate_gates(make_deal(title="三全 猪肉水饺 500g×3袋", summary="点击领券", price_raw=""), rules), "no_price")

    def test_webhook_pending_persist_background_and_observability(self) -> None:
        entered = asyncio.Event()
        release = asyncio.Event()
        calls = {"n": 0}

        class SlowDeepSeek:
            async def analyze(self, deal, quota_check=None):
                calls["n"] += 1
                if quota_check:
                    ok, used, cap, first = quota_check()
                    if not ok:
                        from app.llm_parser import LLMCapExceeded
                        raise LLMCapExceeded(used, cap, first)
                # Signal test that LLM work started, then wait for release.
                entered.set()
                await release.wait()
                return make_analysis()

            async def aclose(self):
                return None

        tmp = self.make_tempdir()
        settings = self._settings(tmp, dry_run=True)
        app = create_app(settings, deepseek_client=SlowDeepSeek(), xianbao_client=None)
        with TestClient(app) as client:
            r = self._post(client, {
                "title": "三全 猪肉水饺 500g 29.9元", "summary": "京东自营好价",
                "price_raw": "29.9", "category_raw": "好单线报-食品饮料-冷冻预制菜",
            })
            self.assertEqual(r.status_code, 200)
            event_id = r.json()["event_id"]
            # Raw payload is already durably persisted as pending before LLM finishes.
            row = get_event_row(settings.db_path, event_id)
            self.assertIsNotNone(row)
            self.assertEqual(row["decision"], DECISION_PENDING)
            self.assertIn(row["processing_status"], {"pending", "processing"})
            self.assertIn("三全 猪肉水饺", row["raw_payload"])
            self.assertIsNone(row["llm_json"])
            # Wait until background worker actually reached LLM; draft event still pending.
            deadline = time.time() + 3
            while not entered.is_set() and time.time() < deadline:
                time.sleep(0.01)
            self.assertTrue(entered.is_set())
            in_flight = get_event_row(settings.db_path, event_id)
            self.assertEqual(in_flight["decision"], DECISION_PENDING)
            self.assertIn(in_flight["processing_status"], {"processing", "pending"})
            # Release LLM and observe final analyzed state.
            release.set()
            row = wait_event_done(settings.db_path, event_id)
            self.assertEqual(row["decision"], DECISION_ANALYZED)
            self.assertEqual(row["processing_status"], "done")
            self.assertIsNotNone(row["processed_at"])
            # healthz observability metrics present and updated
            hz = client.get("/healthz").json()
            self.assertGreaterEqual(hz["parse_ok_1h"], 1)
            self.assertIsNotNone(hz["last_parse_ok_ts"])
            self.assertEqual(hz["budget_skips_today"], 0)
            self.assertIn("last_product_delivered_ts", hz)
            # status panel includes observability lines
            from app.telegram_bot import format_status_message
            from app.db import get_dashboard_stats, get_parse_observability, get_llm_usage
            now = int(time.time())
            text = format_status_message(
                stats=get_dashboard_stats(settings.db_path, window_start_ts=now - 86400, today_start_ts=now - 86400),
                uptime_seconds=10, dry_run=True, db_ok=True, journal_mode="wal",
                llm_configured=True, llm_calls=1, daily_llm_cap=600,
                observability=get_parse_observability(settings.db_path, now),
            )
            for phrase in ("近 1 小时解析", "成功", "失败", "预算跳过", "最近成功解析", "最近商品送达"):
                self.assertIn(phrase, text)

    def test_webhook_http_400_single_quota_no_retry_one_alert(self) -> None:
        requests_seen = {"n": 0}

        def handler(request: httpx.Request) -> httpx.Response:
            requests_seen["n"] += 1
            return httpx.Response(400, json={"error": {"message": "bad request"}})

        deepseek = DeepSeekClient(api_key="test-key", retry_delay=0, transport=httpx.MockTransport(handler))
        tmp = self.make_tempdir()
        settings = self._settings(tmp, deepseek_api_key="test-key", daily_llm_cap=50)
        app = create_app(settings, deepseek_client=deepseek, xianbao_client=None)

        class Bot:
            def __init__(self) -> None:
                self.messages: list[str] = []

            async def send_message(self, text: str, **kwargs):
                self.messages.append(text)
                return True

        bot = Bot()
        with TestClient(app) as client:
            app.state.bot = bot
            r1 = self._post(client, {"title": "三全 猪肉水饺 500g 29.9元", "summary": "好价", "price_raw": "29.9"})
            ev1 = wait_event_done(settings.db_path, r1.json()["event_id"])
            r2 = self._post(client, {"title": "三全 猪肉水饺 500g×3袋 59.9元", "summary": "好价", "price_raw": "59.9"})
            ev2 = wait_event_done(settings.db_path, r2.json()["event_id"])
            hz = client.get("/healthz").json()
        self.assertEqual(requests_seen["n"], 2)  # one request per item, zero retries
        self.assertEqual(ev1["decision"], DECISION_SAMPLED)
        self.assertTrue(ev1["reason"].startswith("llm_config_error:http_400"))
        self.assertTrue(ev2["reason"].startswith("llm_config_error:http_400"))
        self.assertEqual(hz["llm"]["calls_today"], 2)  # 1 quota unit per item, never 2
        self.assertEqual(len(bot.messages), 1)  # one Chinese alert, no spam
        self.assertIn("DeepSeek", bot.messages[0])
        self.assertIn("HTTP 400", bot.messages[0])
        self.assertGreaterEqual(hz["parse_fail_1h"], 2)
        self.assertEqual(hz["parse_ok_1h"], 0)

    @staticmethod
    def _rice_analysis(price: float, **overrides) -> LLMAnalysis:
        data = analysis_data(
            final_cash_price=price, price_scope="order_total", rebate_scope="none",
            rebate_cash_value=0, category="米-五常稻花香", brand="柴火大院",
            series_or_product="五常大米", unit_spec_value=5, unit_spec_unit="kg",
            evidence_quotes=["5kg", str(price)],
        )
        data.update(overrides)
        return LLMAnalysis.model_validate(data)

    @staticmethod
    def _fake_deepseek(outputs, calls: list[str]):
        class SeqDeepSeek:
            def __init__(self):
                self._idx = 0

            async def analyze(self, deal, quota_check=None):
                calls.append(deal.title)
                if quota_check:
                    ok, used, cap, first = quota_check()
                    if not ok:
                        from app.llm_parser import LLMCapExceeded
                        raise LLMCapExceeded(used, cap, first)
                idx = min(self._idx, len(outputs) - 1)
                self._idx += 1
                return outputs[idx]

            async def aclose(self):
                return None

        return SeqDeepSeek()

    def test_webhook_parse_cache_reuses_identical_full_inputs(self) -> None:
        calls: list[str] = []
        tmp = self.make_tempdir()
        settings = self._settings(tmp, dry_run=True)
        model = self._fake_deepseek([self._rice_analysis(45.96)], calls)
        app = create_app(settings, deepseek_client=model, xianbao_client=None)
        title = "柴火大院 五常大米 5kg"
        summary = "天猫超市下单1件"
        payload = {"title": title, "summary": summary, "price_raw": "45.96", "history_low": ""}
        with TestClient(app) as client:
            r1 = self._post(client, payload)
            ev1 = wait_event_done(settings.db_path, r1.json()["event_id"])
            self.assertEqual(ev1["decision"], DECISION_ANALYZED)
            # Allow the exact same raw payload through again to exercise the parse cache.
            with connect(settings.db_path) as conn:
                conn.execute("DELETE FROM alert_dedup WHERE dedup_key LIKE 'raw:%'")
            r2 = self._post(client, payload)
            self.assertFalse(r2.json()["deduped"])
            ev2 = wait_event_done(settings.db_path, r2.json()["event_id"])
            self.assertEqual(len(calls), 1)  # identical six inputs + versions reuse cache
            self.assertEqual(ev2["cache_hit"], 1)
            self.assertIn("cache=hit", ev2["reason"])
            with connect(settings.db_path) as conn:
                cents = [r[0] for r in conn.execute(
                    "SELECT cash_total_cents FROM price_history ORDER BY id"
                )]
                self.assertEqual(cents, [4596, 4596])
                self.assertEqual(conn.execute("SELECT hit_count FROM parse_cache").fetchone()[0], 1)
            key = build_parse_cache_key(
                title, summary, category_raw="", price_raw="45.96", history_low="", source="",
                llm_model="deepseek-chat", prompt_version="p", calc_version="c",
            )
            self.assertEqual(key, build_parse_cache_key(
                title, summary, category_raw="", price_raw="45.96", history_low="", source="",
                llm_model="deepseek-chat", prompt_version="p", calc_version="c",
            ))
            self.assertNotEqual(key, build_parse_cache_key(
                title, summary, category_raw="", price_raw="43.66", history_low="", source="",
                llm_model="deepseek-chat", prompt_version="p", calc_version="c",
            ))
            self.assertNotEqual(key, build_parse_cache_key(
                title, summary, category_raw="", price_raw="45.96", history_low="", source="",
                llm_model="other-model", prompt_version="p", calc_version="c",
            ))

    def test_webhook_parse_cache_price_raw_change_recomputes_new_price(self) -> None:
        calls: list[str] = []
        tmp = self.make_tempdir()
        settings = self._settings(tmp, dry_run=True)
        model = self._fake_deepseek(
            [self._rice_analysis(45.96), self._rice_analysis(39.90)], calls
        )
        app = create_app(settings, deepseek_client=model, xianbao_client=None)
        title = "柴火大院 五常大米 5kg"
        summary = "天猫超市下单1件"
        with TestClient(app) as client:
            r1 = self._post(client, {"title": title, "summary": summary, "price_raw": "45.96"})
            ev1 = wait_event_done(settings.db_path, r1.json()["event_id"])
            self.assertEqual(ev1["decision"], DECISION_ANALYZED)
            r2 = self._post(client, {"title": title, "summary": summary, "price_raw": "39.90"})
            self.assertFalse(r2.json()["deduped"])
            ev2 = wait_event_done(settings.db_path, r2.json()["event_id"])
            self.assertEqual(ev2["decision"], DECISION_ANALYZED)
            self.assertEqual(ev2["cache_hit"], 0)
            self.assertEqual(len(calls), 2)  # price_raw is part of the cache key
            with connect(settings.db_path) as conn:
                cents = [r[0] for r in conn.execute(
                    "SELECT cash_total_cents FROM price_history ORDER BY id"
                )]
            self.assertEqual(cents, [4596, 3990])

    def test_webhook_conflicting_body_and_price_raw_requires_manual_review(self) -> None:
        calls: list[str] = []
        tmp = self.make_tempdir()
        settings = self._settings(tmp, dry_run=True)
        old_price = self._rice_analysis(45.96)
        conflict = self._rice_analysis(
            39.90, parse_confidence="medium",
            uncertainties=["正文45.96元与标价39.90元冲突，需人工核对"],
        )
        model = self._fake_deepseek([old_price, conflict], calls)
        app = create_app(settings, deepseek_client=model, xianbao_client=None)
        title = "柴火大院 五常大米 5kg 45.96元"
        summary = "天猫超市下单1件实付45.96元"
        with TestClient(app) as client:
            r1 = self._post(client, {"title": title, "summary": summary, "price_raw": "45.96"})
            ev1 = wait_event_done(settings.db_path, r1.json()["event_id"])
            self.assertEqual(ev1["decision"], DECISION_ANALYZED)
            # Same body text now conflicts with price_raw: must NOT apply old cached price.
            r2 = self._post(client, {"title": title, "summary": summary, "price_raw": "39.90"})
            self.assertFalse(r2.json()["deduped"])
            ev2 = wait_event_done(settings.db_path, r2.json()["event_id"])
            self.assertEqual(len(calls), 2)
            self.assertEqual(ev2["cache_hit"], 0)
            self.assertNotIn("cache=hit", ev2["reason"])
            self.assertEqual(ev2["decision"], DECISION_DROPPED_UNPRICEABLE)
            self.assertIn("unpriceable", ev2["reason"])
            with connect(settings.db_path) as conn:
                rows = conn.execute("SELECT cash_total_cents FROM price_history ORDER BY id").fetchall()
            self.assertEqual([r[0] for r in rows], [4596])  # no stale/new price appended

    def test_observability_budget_skip_and_spec_warning_pipeline(self) -> None:
        # budget skip counter
        tmp = self.make_tempdir()
        settings = self._settings(tmp, daily_llm_cap=0)

        class CapFake:
            async def analyze(self, deal, quota_check=None):
                if quota_check:
                    ok, used, cap, first = quota_check()
                    if not ok:
                        from app.llm_parser import LLMCapExceeded
                        raise LLMCapExceeded(used, cap, first)
                return make_analysis()

            async def aclose(self):
                return None

        app2 = create_app(settings, deepseek_client=CapFake(), xianbao_client=None)
        with TestClient(app2) as client:
            r = self._post(client, {"title": "三全 猪肉水饺 500g 29.9元", "summary": "好价", "price_raw": "29.9"})
            ev = wait_event_done(settings.db_path, r.json()["event_id"])
            self.assertEqual(ev["reason"], "llm_cap_reached")
            hz = client.get("/healthz").json()
            self.assertGreaterEqual(hz["budget_skips_today"], 1)

    async def test_spec_warning_flow_cooldown_and_no_touch_for_non_import(self) -> None:
        db = str(self.make_tempdir() / "specflow.db")
        init_db(db)
        t0 = 1_800_000_000
        unclear = make_analysis(price_scope="conditional_unclear", brand_tier="head", category="米-五常稻花香", brand="柴火大院", series_or_product="五常大米", unit_spec_value=5, unit_spec_unit="kg")
        deal = make_deal(title="柴火大院 五常大米 5kg", summary="历史低价 史低", history_low="🏷️历史新低")
        out = await evaluate_analysis(db_path=db, deal=deal, analysis=unclear, now=t0, dry_run=False, chat_id=42)
        self.assertEqual(out.decision, DECISION_DROPPED_UNPRICEABLE)
        self.assertIsNotNone(out.notification)
        self.assertEqual(out.notification.kind, "spec_warning")
        key = out.notification.dedup_key
        self.assertTrue(key.startswith("spec:"))
        payload = {
            "chat_id": 42, "html_text": out.notification.html_text,
            "reply_markup_json": out.notification.reply_markup_json,
            "kind": "spec_warning", "dedup_key": key, "unit_price": None,
        }
        res = commit_event_outcome(db, event_id=1, decision=out.decision, reason=out.reason, now=t0,
                                   notification=payload, llm_json=out.llm_json)
        self.assertEqual(res["queue_status"], "enqueued")
        # 25 minutes later: pipeline sees pending placeholder? pipeline check only alert_dedup;
        # simulate a confirmed delivery first, then re-run pipeline 25 min later.
        nid = res["notification_id"]
        sender = self._Sender(True)
        d = NotificationDispatcher(db, sender)
        actions = await d.process_due(now=t0 + 5)
        self.assertIn(f"sent:{nid}", actions)
        out2 = await evaluate_analysis(db_path=db, deal=deal, analysis=unclear, now=t0 + 1500, dry_run=False, chat_id=42)
        self.assertIsNone(out2.notification)
        self.assertIn("spec_warning_cooldown", out2.reason)
        # Non-import toothpaste with missing price and strong history signal must NOT produce spec warning
        non_import = make_analysis(
            category="进口-牙膏", brand="狮王", series_or_product="牙膏", brand_tier="head",
            price_scope="conditional_unclear", is_genuine_import=True,
            import_origin_evidence="日本技术", final_cash_price=None,
        )
        d2 = make_deal(title="狮王 牙膏 120g", summary="历史低价", history_low="🏷️历史新低")
        out3 = await evaluate_analysis(db_path=db, deal=d2, analysis=non_import, now=t0, dry_run=False, chat_id=42)
        self.assertEqual(out3.decision, DECISION_DROPPED_NON_IMPORT)
        self.assertIsNone(out3.notification)

    class _Sender:
        def __init__(self, result: bool = True) -> None:
            self.result = result
            self.calls: list[dict] = []

        async def send_message(self, text: str, **kwargs):
            self.calls.append({"text": text, **kwargs})
            return self.result

    def test_old_database_migrates_losslessly_with_legacy_rows(self) -> None:
        tmp = self.make_tempdir()
        db = str(tmp / "old.db")
        conn = sqlite3.connect(db)
        conn.executescript(
            """
            CREATE TABLE event_log (
                id INTEGER PRIMARY KEY AUTOINCREMENT, source TEXT, raw_title TEXT,
                raw_payload TEXT NOT NULL, llm_json TEXT, decision TEXT NOT NULL,
                reason TEXT, created_at INTEGER NOT NULL
            );
            CREATE TABLE price_history (
                id INTEGER PRIMARY KEY AUTOINCREMENT, source TEXT NOT NULL, category TEXT NOT NULL,
                brand TEXT NOT NULL, product_key TEXT NOT NULL, brand_tier TEXT,
                cash_unit_price REAL NOT NULL, effective_unit_price REAL, standard_unit_label TEXT NOT NULL,
                total_standard_units REAL, total_amount_text TEXT, platform TEXT, raw_title TEXT,
                is_deleted INTEGER DEFAULT 0, created_at INTEGER NOT NULL
            );
            CREATE TABLE alert_dedup (dedup_key TEXT PRIMARY KEY, last_unit_price REAL, last_pushed_at INTEGER NOT NULL);
            INSERT INTO event_log (source, raw_title, raw_payload, decision, reason, created_at)
                VALUES ('xianbao', '老数据', '{}', 'sampled', 'prefilter:none', 1798437600);
            INSERT INTO price_history (source, category, brand, product_key, brand_tier, cash_unit_price,
                effective_unit_price, standard_unit_label, total_standard_units, created_at)
                VALUES ('xianbao_zdm', '纸品-抽纸常规3层', '洁柔', '粉face抽纸', 'head', 1.0, 1.0, '元/100抽', 24.0, 1798400000);
            INSERT INTO alert_dedup VALUES ('raw:abc', NULL, 1798437600);
            """
        )
        conn.commit()
        conn.close()
        from app.db import init_db
        init_db(db)
        init_db(db)  # idempotent
        conn = connect(db)
        try:
            ev = conn.execute("SELECT * FROM event_log WHERE id=1").fetchone()
            self.assertEqual(ev["raw_title"], "老数据")
            self.assertEqual(ev["processing_status"], "done")
            ph = conn.execute("SELECT * FROM price_history WHERE id=1").fetchone()
            self.assertAlmostEqual(ph["effective_unit_price"], 1.0)
            self.assertIsNone(ph["price_scope"])
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM alert_dedup").fetchone()[0], 1)
            tables = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
            self.assertTrue({"alert_pending", "parse_cache", "notify_queue", "llm_usage"}.issubset(tables))
        finally:
            conn.close()


if __name__ == "__main__":
    unittest.main()
