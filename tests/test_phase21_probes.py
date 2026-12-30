"""Phase 2.1 offline probe suite: 19 behavior groups aligned with audit checks 01-19.

Run: python -m unittest tests.test_phase21_probes -v
No network is used; every probe is deterministic and offline.
"""
from __future__ import annotations

import asyncio
import json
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
    beijing_day_bounds,
    build_benchmark_snapshot,
    check_deal_cooldown,
    classify_alert,
    deal_alert_key,
    normalize_xianbao_market,
    query_local_stats,
    record_deal_alert,
    spec_warning_key,
    upsert_price_history,
)
from app.calculator import compute_price, normalize_tissue_size
from app.config import Settings, load_rules
from app.db import (
    DECISION_ANALYZED,
    DECISION_DROPPED_GATE,
    DECISION_DROPPED_NON_IMPORT,
    DECISION_PENDING,
    DECISION_SAMPLED,
    DECISION_DROPPED_UNPRICEABLE,
    alert_pending_count,
    commit_event_outcome,
    connect,
    enqueue_notification,
    get_event_row,
    ingest_webhook_deal,
    init_db,
)
from app.llm_parser import DeepSeekClient, LLMAnalysis, LLMParseError, build_parse_cache_key, parse_analysis_json
from app.main import create_app
from app.notifications import (
    NotificationDispatcher,
    build_deal_card,
    is_region_warning,
)
from app.pipeline import evaluate_analysis
from app.prefilter import build_fingerprint_key, evaluate, evaluate_gates
from app.telegram_bot import TelegramBot, format_recent_messages, html_to_plain

REPO_ROOT = Path(__file__).resolve().parent.parent
RULES_EXAMPLE = REPO_ROOT / "config" / "rules.example.yaml"
TOKEN = "probe-token"
T0 = 1_800_000_000


class ProbeBase(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = Path(tempfile.mkdtemp(prefix="deal-monitor-probe-"))
        self.addCleanup(shutil.rmtree, self.tmp, True)
        self.rules = load_rules(RULES_EXAMPLE)

    def db(self, name: str = "probe.db") -> str:
        path = str(self.tmp / name)
        init_db(path)
        return path

    def analysis(self, **overrides) -> LLMAnalysis:
        data = {
            "is_target_deal": True, "category": "面点-常规猪肉水饺馄饨", "brand": "三全",
            "series_or_product": "猪肉水饺", "brand_tier": "head", "platform": "京东",
            "price_scope": "order_total", "price_already_after_rebate": False,
            "final_cash_price": 29.9, "rebate_scope": "none", "rebate_cash_value": 0,
            "rebate_points_text": None, "rebate_desc": "", "unit_spec_value": 500,
            "unit_spec_unit": "g", "packs_per_item": 1, "buy_quantity": 1,
            "tissue_layers": None, "tissue_size": None, "is_genuine_import": False,
            "import_origin_evidence": None, "evidence_quotes": ["500g 29.9元"],
            "uncertainties": [], "parse_confidence": "high", "region_restriction": None,
            "how_to_buy": "下单1件", "risk_flags": [],
        }
        data.update(overrides)
        return LLMAnalysis.model_validate(data)

    def deal(self, **overrides):
        data = {
            "title": "三全 猪肉水饺 500g 29.9元", "summary": "京东自营好价",
            "content": "三全 猪肉水饺 500g 29.9元 https://u.jd.com/probe",
            "category_raw": "好单线报-食品饮料-冷冻预制菜", "price_raw": "29.9",
            "history_low": "", "url": "https://u.jd.com/probe", "source": "xianbao_haodan",
        }
        data.update(overrides)
        return parse_xianbao_payload(data, raw_text=json.dumps(data, ensure_ascii=False))

    def wait_event(self, db: str, event_id: int, timeout: float = 8.0):
        deadline = time.time() + timeout
        row = None
        while time.time() < deadline:
            conn = connect(db)
            try:
                row = conn.execute("SELECT * FROM event_log WHERE id=?", (event_id,)).fetchone()
            finally:
                conn.close()
            if row is not None and row["processing_status"] == "done":
                return row
            time.sleep(0.02)
        assert row is not None
        return row

    def settings(self, db: str, **overrides) -> Settings:
        data = dict(
            dry_run=True, webhook_token=TOKEN, db_path=db, log_dir=str(self.tmp / "logs"),
            rules_path=str(RULES_EXAMPLE), tg_bot_token="", tg_allowed_chat_id=None,
            tg_proxy="", deepseek_api_key="", deepseek_model="deepseek-chat", daily_llm_cap=600,
        )
        data.update(overrides)
        return Settings(**data)


def balanced(text: str) -> bool:
    stack: list[str] = []
    for m in re.finditer(r"<(/?)([a-zA-Z0-9]+)[^>]*>", text):
        closing, tag = m.group(1), m.group(2).lower()
        if tag not in {"b", "i", "a", "code"}:
            return False
        if closing:
            if not stack or stack.pop() != tag:
                return False
        else:
            stack.append(tag)
    return not stack


class Probe01Baseline(ProbeBase):
    def test_probe_01_offline_boot_auth_and_healthz(self):
        app = create_app(self.settings(self.db()), deepseek_client=None, xianbao_client=None)
        with TestClient(app) as client:
            self.assertEqual(client.post("/webhook/xianbao", json={"title": "x"}).status_code, 401)
            self.assertEqual(
                client.post("/webhook/xianbao", content=b"", headers={"X-Webhook-Token": TOKEN}).status_code, 400
            )
            hz = client.get("/healthz").json()
            self.assertEqual(hz["status"], "ok")
            self.assertEqual(hz["phase"], "phase3.2")
            self.assertEqual(hz["version"], "1.1.22")
            self.assertIn("parse_ok_1h", hz)


class Probe02Gates(ProbeBase):
    def test_probe_02_local_gate_precision_and_multiprice(self):
        self.assertIsNone(evaluate_gates(self.deal(title="迷你小馒头 1kg 9.9元", price_raw=""), self.rules))
        self.assertIn("迷你", evaluate_gates(self.deal(title="得宝 迷你湿巾 6包 9.9元", price_raw=""), self.rules) or "")
        for word in ("面包机", "面包糠", "薯片", "饼干碎", "猫抓板", "洗衣机", "牙刷架", "牙膏架"):
            self.assertIn(word, evaluate_gates(self.deal(title=f"某品牌 {word} 9.9元", price_raw=""), self.rules) or "")
        self.assertIsNone(evaluate_gates(self.deal(title="三全 水饺 500g×3袋 3件29", price_raw=""), self.rules))
        self.assertIsNone(evaluate_gates(self.deal(title="三全 水饺 500g×3袋", summary="拍3件29.9", price_raw=""), self.rules))
        self.assertEqual(evaluate_gates(self.deal(title="三全 水饺 500g×3袋", summary="点链接", price_raw=""), self.rules), "no_price")


class Probe03RebateMath(ProbeBase):
    def test_probe_03_order_level_rebate_math(self):
        raw_llm = {
            "is_target_deal": True, "category": "面点-常规猪肉水饺馄饨", "brand": "三全",
            "series_or_product": "猪肉水饺", "brand_tier": "head", "platform": "天猫超市",
            "price_scope": "per_item", "price_already_after_rebate": False, "final_cash_price": 9.90,
            "rebate_scope": "order_total", "rebate_cash_value": 5, "rebate_points_text": None,
            "rebate_desc": "猫超卡", "unit_spec_value": 500, "unit_spec_unit": "g",
            "packs_per_item": 1, "buy_quantity": 3, "tissue_layers": None, "tissue_size": None,
            "is_genuine_import": False, "import_origin_evidence": None,
            "evidence_quotes": ["每袋500g 9.90元", "拍3袋", "整单返5元猫超卡"], "uncertainties": [],
            "parse_confidence": "high", "region_restriction": None, "how_to_buy": "拍3袋", "risk_flags": [],
        }
        a = parse_analysis_json(json.dumps(raw_llm, ensure_ascii=False))
        c = compute_price(a, title="三全 猪肉水饺 500g 拍3袋 每袋9.90元 整单返5元猫超卡", summary="")
        self.assertTrue(c.ok, c.invalid_reason)
        self.assertEqual((c.cash_total, c.effective_total), (29.70, 24.70))
        self.assertAlmostEqual(c.total_standard_units, 3.0)
        self.assertEqual(round(c.effective_unit_price, 2), 8.23)
        self.assertNotAlmostEqual(c.effective_unit_price, 4.90)
        # points never deducted, already-after never double-subtracted
        p = compute_price(self.analysis(rebate_cash_value=0, rebate_points_text="返500京豆"), title="t", summary="")
        self.assertAlmostEqual(p.effective_total, p.cash_total)
        aft = compute_price(self.analysis(rebate_scope="order_total", rebate_cash_value=5, price_already_after_rebate=True), title="t", summary="")
        self.assertAlmostEqual(aft.effective_total, aft.cash_total)
        self.assertAlmostEqual(aft.rebate_value, 0.0)


class Probe04Validation(ProbeBase):
    def test_probe_04_quantity_numeric_evidence_ledger_gate(self):
        db = self.db()
        bad_variants = [
            {"packs_per_item": None}, {"packs_per_item": 0}, {"packs_per_item": 1.5},
            {"packs_per_item": float("nan")}, {"packs_per_item": float("inf")},
            {"buy_quantity": 0}, {"buy_quantity": 1.5}, {"buy_quantity": float("nan")},
            {"buy_quantity": None}, {"final_cash_price": float("nan")}, {"unit_spec_value": float("inf")},
            {"evidence_quotes": []}, {"uncertainties": ["规格不确定"]}, {"parse_confidence": "medium"},
        ]
        for v in bad_variants:
            a = self.analysis(**v)
            c = compute_price(a, title="三全 猪肉水饺 500g 29.9元", summary="")
            self.assertFalse(c.ok, v)
            self.assertFalse(c.ledger_eligible, v)
        # valid per-item quote missing buy_quantity is display-only, never ledger
        c_partial = compute_price(self.analysis(price_scope="per_item", buy_quantity=None), title="t", summary="")
        self.assertTrue(c_partial.ok)
        self.assertFalse(c_partial.order_total_known)
        self.assertFalse(c_partial.ledger_eligible)
        # pipeline writes nothing to price_history for invalid / unverified parses
        for a in (self.analysis(evidence_quotes=[]), self.analysis(parse_confidence="low"), self.analysis(uncertainties=["x"])):
            out = asyncio.run(evaluate_analysis(db_path=db, deal=self.deal(), analysis=a, now=T0, dry_run=True, chat_id=None))
            self.assertEqual(out.decision, DECISION_DROPPED_UNPRICEABLE)
        with connect(db) as conn:
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM price_history").fetchone()[0], 0)


class Probe05Import(ProbeBase):
    def test_probe_05_import_gate_before_any_reminder(self):
        db = self.db()
        non_import = self.analysis(
            category="进口-牙膏", brand="狮王", series_or_product="牙膏", brand_tier="head",
            price_scope="conditional_unclear", final_cash_price=None, is_genuine_import=True,
            import_origin_evidence="日本技术", unit_spec_unit="g", unit_spec_value=120,
        )
        deal = self.deal(title="狮王 牙膏 120g", summary="历史低价 史低", history_low="🏷️历史新低")
        out = asyncio.run(evaluate_analysis(db_path=db, deal=deal, analysis=non_import, now=T0, dry_run=False, chat_id=42))
        self.assertEqual(out.decision, DECISION_DROPPED_NON_IMPORT)
        self.assertIsNone(out.notification)
        # weak-only & domestic veto all rejected
        for ev, title, summary in (
            ("日系品牌", "狮王 日系品牌 牙膏", ""),
            ("日本原装进口", "狮王 日本原装进口 牙膏", "原产地：中国"),
            ("原装进口", "狮王 牙膏", "国产 代工"),
        ):
            a = self.analysis(category="进口-牙膏", brand="狮王", series_or_product="牙膏",
                              is_genuine_import=True, import_origin_evidence=ev, unit_spec_value=120,
                              unit_spec_unit="g", final_cash_price=19.9)
            self.assertFalse(compute_price(a, title=title, summary=summary).ok)
        with connect(db) as conn:
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM price_history").fetchone()[0], 0)


class Probe06Region(ProbeBase):
    def test_probe_06_region_exclusion_priority(self):
        for text in ("全国可拍，示例省除外", "示例市除外", "除示例省", "不发示例省", "示例省不发货", "示例省、西藏不发货", "仅限江浙沪"):
            self.assertTrue(is_region_warning(text, "示例省", "示例市"), text)
        for text in ("全国", "全国包邮", "示例省有货", "仅限示例省", "全国（新疆西藏除外）"):
            self.assertFalse(is_region_warning(text, "示例省", "示例市"), text)
        # Unconfigured region: show extracted original hint, pure nationwide wording stays quiet.
        self.assertTrue(is_region_warning("全国可拍，示例省除外"))
        self.assertTrue(is_region_warning("仅限示例省"))
        self.assertFalse(is_region_warning("全国"))
        a = self.analysis(region_restriction="全国可拍，示例省除外")
        c = compute_price(a, title="三全 猪肉水饺 500g", summary="")
        html, _ = build_deal_card(
            tier="normal", calc=c, analysis=a, deal=self.deal(),
            benchmark=BenchmarkSnapshot(0, 0, None, None, True), history_low="",
        )
        self.assertIn("⚠️ 限区提醒", html)


class Probe07Tissue(ProbeBase):
    def test_probe_07_tissue_size_normalization_and_missing_no_push(self):
        vals = {normalize_tissue_size(x) for x in ("133×195mm", "133*195 mm", "13.3cm×19.5cm", "13.30cm x 19.50cm")}
        self.assertEqual(vals, {"133x195mm"})
        self.assertEqual(normalize_tissue_size("中码"), "M")
        db = self.db()
        day_start, _ = beijing_day_bounds(T0)
        paper = self.analysis(
            category="纸品-抽纸常规3层", brand="洁柔", series_or_product="粉Face抽纸",
            unit_spec_value=100, unit_spec_unit="抽", packs_per_item=24, final_cash_price=20.0,
            tissue_size="S", tissue_layers=3, rebate_scope="none", rebate_cash_value=0,
        )
        c_s = compute_price(paper, title="洁柔 抽纸 S码", summary="")
        for i in (1, 2, 3):
            upsert_price_history(db, calc=c_s, analysis=paper, deal=self.deal(), now=day_start - i * 86400 + 3600)
        missing = self.analysis(**{**paper.model_dump(), "tissue_size": None})
        c_missing = compute_price(missing, title="洁柔 抽纸 100抽×24包", summary="")
        stats = query_local_stats(db, calc=c_missing, now=day_start + 3600)
        self.assertEqual(stats.days, 0)  # unknown size bucket is independent, not mixed with S
        cls = classify_alert(calc=c_missing, benchmark=BenchmarkSnapshot(5, 5, 0.5, 0.8, False), analysis=missing, history_low="🏷️历史新低")
        self.assertIsNone(cls.tier)
        self.assertTrue(cls.size_missing_no_new_low)


class Probe08ColdStart(ProbeBase):
    def test_probe_08_one_day_one_cent_never_hot_and_title_candidate_ignored(self):
        db = self.db()
        day_start, _ = beijing_day_bounds(T0)
        a_old = self.analysis(final_cash_price=10.0, rebate_scope="none", rebate_cash_value=0)
        c_old = compute_price(a_old, title="三全 水饺 500g", summary="")
        upsert_price_history(db, calc=c_old, analysis=a_old, deal=self.deal(), now=day_start - 86400 + 3600)
        a_new = self.analysis(final_cash_price=9.99, rebate_scope="none", rebate_cash_value=0)
        c_new = compute_price(a_new, title="三全 水饺 500g", summary="")
        snap = build_benchmark_snapshot(query_local_stats(db, calc=c_new, now=day_start + 3600), calc=c_new, xianbao=None)
        self.assertTrue(snap.cold_start)
        self.assertEqual(snap.local_days, 1)
        self.assertIsNone(classify_alert(calc=c_new, benchmark=snap, analysis=a_new, history_low="").tier)
        # title/group xianbao candidate "best" never upgrades cold start to hot (or normal)
        snap_title = BenchmarkSnapshot(1, 1, None, None, True, xianbao_mode="title", xianbao_verdict="best", xianbao_label="历史低位")
        self.assertIsNone(classify_alert(calc=c_new, benchmark=snap_title, analysis=a_new, history_low="").tier)
        # exact article ID positive verdict -> normal (never hot)
        snap_id = BenchmarkSnapshot(1, 1, None, None, True, xianbao_mode="id", xianbao_verdict="best", xianbao_label="历史低位")
        self.assertEqual(classify_alert(calc=c_new, benchmark=snap_id, analysis=a_new, history_low="").tier, "normal")
        # explicit history_low -> normal (never hot)
        self.assertEqual(classify_alert(calc=c_new, benchmark=snap, analysis=a_new, history_low="🏷️历史新低").tier, "normal")


class Probe09XianbaoTypes(ProbeBase):
    def test_probe_09_xianbao_type_defence_and_group_caliber(self):
        stats: dict[str, int] = {}
        for bad in ({"candidates": {"x": 1}}, {"candidates": 3}, {"candidates": "abc"}, {"candidates": [None, 1]}):
            self.assertIsNone(normalize_xianbao_market(bad, "title", stats=stats))
        self.assertGreaterEqual(stats.get("candidates_not_list", 0) + stats.get("candidate_not_dict", 0), 3)
        payload = {
            "caliber": "group",
            "note": "caliber=group 组口径",
            "candidates": [{
                "verdict": "best", "verdict_label": "历史低位", "decidable_hint": True,
                "title_sample": "三全 猪肉水饺 500g 9.9元",
            }],
        }
        market = normalize_xianbao_market(payload, "title", brand="三全", product="猪肉水饺", stats=stats)
        self.assertIsNotNone(market)
        self.assertFalse(market["tier_eligible"])
        self.assertEqual(market["caliber"], "group")
        a = self.analysis()
        c = compute_price(a, title="三全 猪肉水饺 500g 9.9元", summary="")
        snap = BenchmarkSnapshot(
            0, 0, None, None, True, xianbao=market, xianbao_mode="title",
            xianbao_verdict="best", xianbao_label="历史低位",
        )
        self.assertIsNone(classify_alert(calc=c, benchmark=snap, analysis=a, history_low="").tier)


class Probe10Crosstalk(ProbeBase):
    def test_probe_10_xianbao_brand_mismatch_no_fallback_tangyuan(self):
        data = {
            "candidates": [
                {"verdict": "best", "verdict_label": "历史低位", "decidable_hint": True,
                 "title_sample": "甲牌 芝麻汤圆 500g 8.8元", "points_total": 9},
                {"verdict": "near", "verdict_label": "接近低位", "decidable_hint": False,
                 "title_sample": "三全 喜羊羊 黑芝麻汤圆 160g 13.9元", "points_total": 4},
            ]
        }
        self.assertIsNone(
            normalize_xianbao_market(data, "title", brand="三全", product="猪肉水饺")
        )
        self.assertIsNone(
            normalize_xianbao_market(data, "title", brand="", product="三全猪肉水饺")
        )


class Probe11SpecCooldown(ProbeBase):
    def test_probe_11_spec_warning_cooldown(self):
        db = self.db()
        unclear = self.analysis(price_scope="conditional_unclear", brand_tier="head")
        deal = self.deal(history_low="🏷️历史新低", summary="历史低价 史低")
        out = asyncio.run(evaluate_analysis(db_path=db, deal=deal, analysis=unclear, now=T0, dry_run=False, chat_id=42))
        self.assertEqual(out.decision, DECISION_DROPPED_UNPRICEABLE)
        self.assertIsNotNone(out.notification)
        key = out.notification.dedup_key
        payload = {"chat_id": 42, "html_text": out.notification.html_text, "reply_markup_json": None,
                   "kind": "spec_warning", "dedup_key": key, "unit_price": None}
        res = commit_event_outcome(db, event_id=1, decision=out.decision, reason=out.reason, now=T0, notification=payload)
        nid = res["notification_id"]

        class Sender:
            async def send_message(self, text, **kwargs):
                return True

        dispatcher = NotificationDispatcher(db, Sender())
        self.assertIn(f"sent:{nid}", asyncio.run(dispatcher.process_due(now=T0 + 5)))
        out2 = asyncio.run(evaluate_analysis(db_path=db, deal=deal, analysis=unclear, now=T0 + 1500, dry_run=False, chat_id=42))
        self.assertIsNone(out2.notification)  # 25 minutes later: no duplicate spec warning
        self.assertIn("spec_warning_cooldown", out2.reason)
        # fallback key: source + article id / title fingerprint when brand/model unclear
        bad = self.analysis(price_scope="conditional_unclear", brand="")
        c_bad = compute_price(bad, title="无名 500g", summary="")
        k1 = spec_warning_key(c_bad, self.deal(title="无名 500g", url="http://new.xianbao.fun/haodan/555.html"))
        k2 = spec_warning_key(c_bad, self.deal(title="另一标题", url="http://new.xianbao.fun/haodan/555.html"))
        self.assertEqual(k1, k2)


class Probe12HotThresholds(ProbeBase):
    def test_probe_12_hot_requires_both_thresholds_completed_days(self):
        snap = BenchmarkSnapshot(4, 4, 9.0, 10.0, False)  # median 10, prior min 9

        def cls(eff: float):
            a = self.analysis(final_cash_price=eff, rebate_scope="none", rebate_cash_value=0)
            c = compute_price(a, title="三全 水饺 500g", summary="")
            assert abs(c.effective_unit_price - eff) < 1e-9
            return classify_alert(calc=c, benchmark=snap, analysis=a, history_low="")

        hot = cls(8.0)  # exactly -20% median and -11.1% prior min
        self.assertEqual(hot.tier, "hot")
        self.assertTrue(hot.new_low)
        self.assertIn("below_median_20", hot.reasons)
        self.assertIn("below_prior_min_5", hot.reasons)
        # -20%+ median but NOT -5% prior min -> normal only
        t1 = cls(8.59)  # -14.1% median, -4.6% prior min, technically new low
        self.assertEqual(t1.tier, "normal")
        self.assertTrue(t1.new_low)
        # -5%+ prior min but NOT -20% median -> normal only
        t2 = cls(8.3)  # -17% median, -7.8% prior min
        self.assertEqual(t2.tier, "normal")
        self.assertEqual(cls(9.5).tier, None)


class Probe13CooldownPlaceholder(ProbeBase):
    def test_probe_13_cooldown_only_after_delivery_and_pending_lower_update(self):
        db = self.db()
        key = "deal:" + "c" * 40
        r1 = commit_event_outcome(
            db, event_id=1, decision=DECISION_ANALYZED, reason="push_queued:hot", now=T0,
            notification={"chat_id": 42, "html_text": "<b>10.00</b>", "reply_markup_json": None,
                          "kind": "hot", "dedup_key": key, "unit_price": 10.0},
        )
        self.assertEqual(r1["queue_status"], "enqueued")
        with connect(db) as conn:
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM alert_dedup WHERE dedup_key=?", (key,)).fetchone()[0], 0)
        self.assertTrue(alert_pending_count(db, key))
        r2 = commit_event_outcome(
            db, event_id=2, decision=DECISION_ANALYZED, reason="push_queued:hot", now=T0 + 60,
            notification={"chat_id": 42, "html_text": "<b>9.00</b>", "reply_markup_json": None,
                          "kind": "hot", "dedup_key": key, "unit_price": 9.0},
        )
        self.assertEqual(r2["queue_status"], "updated_lower")
        self.assertEqual(r2["notification_id"], r1["notification_id"])
        with connect(db) as conn:
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM notify_queue").fetchone()[0], 1)
            self.assertIn("9.00", conn.execute("SELECT html_text FROM notify_queue WHERE id=?", (r1["notification_id"],)).fetchone()[0])


class Probe14Expiry(ProbeBase):
    def test_probe_14_queue_expiry_releases_placeholder_never_stale(self):
        db = self.db()

        class Sender:
            def __init__(self):
                self.calls = 0

            async def send_message(self, text, **kwargs):
                self.calls += 1
                return False

        sender = Sender()
        nid = enqueue_notification(db, event_id=1, chat_id=42, html_text="<b>旧卡片</b>", reply_markup_json=None, now=T0)
        key = "deal:" + "d" * 40
        with connect(db) as conn:
            conn.execute("UPDATE notify_queue SET dedup_key=?, unit_price=5 WHERE id=?", (key, nid))
            conn.execute("INSERT INTO alert_pending (dedup_key, unit_price, queue_id, event_id, created_at, expires_at) VALUES (?,?,?,?,?,?)",
                         (key, 5.0, nid, 1, T0, T0 + 7200))
        dispatcher = NotificationDispatcher(db, sender, retry_delays=(60, 180, 300))
        self.assertEqual(asyncio.run(dispatcher.process_due(now=T0)), [f"retry:{nid}:60"])
        self.assertEqual(asyncio.run(dispatcher.process_due(now=T0 + 7200)), ["expired:1"])
        self.assertEqual(sender.calls, 1)  # never re-sent after expiry
        self.assertFalse(alert_pending_count(db, key))
        with connect(db) as conn:
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM alert_dedup WHERE dedup_key=?", (key,)).fetchone()[0], 0)
        self.assertTrue(check_deal_cooldown(db, key, 5.0, T0 + 7200))


class Probe15ConcurrentSend(ProbeBase):
    def test_probe_15_concurrent_dispatchers_send_once(self):
        db = self.db()
        nid = enqueue_notification(db, event_id=1, chat_id=42, html_text="<b>卡片</b>", reply_markup_json=None, now=T0)
        calls = {"n": 0}
        gate = asyncio.Event()

        class Slow:
            async def send_message(self, text, **kwargs):
                calls["n"] += 1
                gate.set()
                await asyncio.sleep(0.05)
                return True

        async def run():
            d1 = NotificationDispatcher(db, Slow())
            d2 = NotificationDispatcher(db, Slow())
            t1 = asyncio.create_task(d1.process_due(now=T0))
            await gate.wait()
            t2 = asyncio.create_task(d2.process_due(now=T0))
            return await asyncio.gather(t1, t2)

        actions = asyncio.run(run())
        self.assertEqual(calls["n"], 1)
        self.assertEqual(sum(1 for a in actions[0] + actions[1] if a == f"sent:{nid}"), 1)


class Probe16Html(ProbeBase):
    def test_probe_16_long_html_never_broken_and_plain_fallback(self):
        rows = []
        for i in range(25):
            payload = json.dumps({
                "title": f"<b>商品{i}</b> " + "很长" * 100,
                "price_raw": f"{i}.99", "url": f"https://u.jd.com/{i}?a=1&b=2",
            }, ensure_ascii=False)
            rows.append({"raw_title": f"标题{i}<a href=\"x\">&" + "长" * 300, "raw_payload": payload, "source": "xianbao_zdm"})
        chunks = format_recent_messages(rows)
        self.assertGreater(len(chunks), 1)
        for chunk in chunks:
            self.assertTrue(balanced(chunk), chunk[:100])
            self.assertLessEqual(len(html_to_plain(chunk, limit=0)), 3500)
            self.assertLessEqual(len(chunk), 4000)
        joined = "\n".join(chunks)
        for i in range(25):
            self.assertIn(f"标题{i}&lt;a href=&quot;x&quot;&gt;&amp;", joined)

        calls: list[dict] = []

        def handler(request: httpx.Request) -> httpx.Response:
            calls.append(json.loads(request.content.decode("utf-8")))
            if len(calls) == 1:
                return httpx.Response(400, json={"ok": False, "error_code": 400,
                                                 "description": "Bad Request: can't parse entities: unclosed tag"})
            return httpx.Response(200, json={"ok": True, "result": {"message_id": 1}})

        bot = TelegramBot(token="t", allowed_chat_id=1, proxy="", db_path=":memory:", dry_run=True, started_at=0)
        bot._client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
        try:
            ok = asyncio.run(bot.send_message("<b>坏标签 <未闭合</b>", parse_mode="HTML"))
            bot._client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
            ok_long = asyncio.run(bot.send_message("<b>" + "长" * 5000 + "</b>", parse_mode="HTML"))
        finally:
            asyncio.run(bot._client.aclose())
        self.assertTrue(ok)
        self.assertTrue(ok_long)
        self.assertEqual(calls[0].get("parse_mode"), "HTML")
        self.assertNotIn("parse_mode", calls[1])
        self.assertLessEqual(len(calls[1]["text"]), 3500)


class Probe17AppendLedger(ProbeBase):
    def test_probe_17_append_only_snapshot_and_daily_min_derived(self):
        db = self.db()
        day_start, _ = beijing_day_bounds(T0)
        a1 = self.analysis(final_cash_price=20.0, rebate_scope="none", rebate_cash_value=0)
        c1 = compute_price(a1, title="三全 水饺 500g", summary="")
        a2 = self.analysis(final_cash_price=12.0, rebate_scope="none", rebate_cash_value=0)
        c2 = compute_price(a2, title="三全 水饺 500g", summary="")
        deal = self.deal()
        self.assertEqual(upsert_price_history(db, calc=c1, analysis=a1, deal=deal, now=day_start - 86400 + 100), "appended")
        self.assertEqual(upsert_price_history(db, calc=c2, analysis=a2, deal=deal, now=day_start - 86400 + 200), "appended")
        with connect(db) as conn:
            rows = conn.execute("SELECT * FROM price_history ORDER BY id").fetchall()
        self.assertEqual(len(rows), 2)
        self.assertNotEqual(rows[0]["id"], rows[1]["id"])
        self.assertAlmostEqual(rows[0]["effective_unit_price"], 20.0)
        self.assertAlmostEqual(rows[1]["effective_unit_price"], 12.0)
        for col in ("price_scope", "rebate_scope", "buy_quantity", "effective_total_price",
                    "total_standard_units", "evidence_quotes", "calc_version"):
            self.assertIsNotNone(rows[0][col], col)
        stats = query_local_stats(db, calc=c1, now=day_start + 1000)
        self.assertEqual(stats.days, 1)
        self.assertAlmostEqual(stats.min_unit, 12.0)  # derived MIN per Beijing day
        self.assertAlmostEqual(stats.median_unit, 12.0)
        # old rows remain intact after a new-day append
        a3 = self.analysis(final_cash_price=18.0, rebate_scope="none", rebate_cash_value=0)
        c3 = compute_price(a3, title="三全 水饺 500g", summary="")
        upsert_price_history(db, calc=c3, analysis=a3, deal=deal, now=day_start + 2000)
        with connect(db) as conn:
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM price_history").fetchone()[0], 3)
            self.assertAlmostEqual(conn.execute("SELECT effective_unit_price FROM price_history WHERE id=1").fetchone()[0], 20.0)
        stats2 = query_local_stats(db, calc=c3, now=day_start + 86400 + 3000)
        self.assertEqual(stats2.days, 2)
        self.assertAlmostEqual(stats2.min_unit, 12.0)
        self.assertAlmostEqual(stats2.median_unit, 15.0)


class Probe18Http400(ProbeBase):
    def test_probe_18_http400_single_quota_no_retry_one_alert(self):
        attempts = {"n": 0}

        def handler(request: httpx.Request) -> httpx.Response:
            attempts["n"] += 1
            return httpx.Response(400, json={"error": {"message": "bad request"}})

        client = DeepSeekClient(api_key="k", retry_delay=0, transport=httpx.MockTransport(handler))
        quota = {"n": 0}

        def quota_check():
            quota["n"] += 1
            return True, quota["n"], 100, False

        try:
            with self.assertRaises(Exception):
                asyncio.run(client.analyze(self.deal(), quota_check=quota_check))
        finally:
            asyncio.run(client.aclose())
        self.assertEqual(attempts["n"], 1)
        self.assertEqual(quota["n"], 1)

        # Full webhook: two 400 events -> 2 HTTP attempts total, 2 quota units, ONE TG alert
        attempts["n"] = 0
        ds = DeepSeekClient(api_key="k", retry_delay=0, transport=httpx.MockTransport(handler))
        db = self.db("p18.db")
        app = create_app(self.settings(db, deepseek_api_key="k", daily_llm_cap=50), deepseek_client=ds, xianbao_client=None)

        class Bot:
            def __init__(self):
                self.messages = []

            async def send_message(self, text, **kwargs):
                self.messages.append(text)
                return True

        bot = Bot()
        with TestClient(app) as tc:
            app.state.bot = bot
            ids = []
            for title in ("三全 猪肉水饺 500g 29.9元", "三全 猪肉水饺 500g×3袋 59.9元"):
                r = tc.post("/webhook/xianbao", json={"title": title, "summary": "好价", "price_raw": "29.9"},
                            headers={"X-Webhook-Token": TOKEN})
                ids.append(r.json()["event_id"])
            for eid in ids:
                ev = self.wait_event(db, eid)
                self.assertEqual(ev["decision"], DECISION_SAMPLED)
                self.assertTrue(ev["reason"].startswith("llm_config_error:http_400"))
            hz = tc.get("/healthz").json()
        self.assertEqual(attempts["n"], 2)
        self.assertEqual(len(bot.messages), 1)
        self.assertEqual(hz["llm"]["calls_today"], 2)


class Probe19PendingRecovery(ProbeBase):
    def test_probe_19_webhook_persists_pending_then_background_and_recovery(self):
        # Part A: slow fake DeepSeek -> POST returns 200 while row is durably pending.
        entered = asyncio.Event()
        release = asyncio.Event()
        analysis_factory = self.analysis

        class SlowDS:
            async def analyze(self, deal, quota_check=None):
                if quota_check:
                    quota_check()
                entered.set()
                await release.wait()
                return analysis_factory()

            async def aclose(self):
                return None

        db = self.db("p19.db")
        app = create_app(self.settings(db), deepseek_client=SlowDS(), xianbao_client=None)
        with TestClient(tc := app) as client:
            r = client.post("/webhook/xianbao", json={"title": "三全 猪肉水饺 500g 29.9元", "summary": "好价", "price_raw": "29.9"},
                            headers={"X-Webhook-Token": TOKEN})
            self.assertEqual(r.status_code, 200)
            eid = r.json()["event_id"]
            row = get_event_row(db, eid)
            self.assertEqual(row["decision"], DECISION_PENDING)
            self.assertIn("三全 猪肉水饺", row["raw_payload"])
            deadline = time.time() + 3
            while not entered.is_set() and time.time() < deadline:
                time.sleep(0.01)
            self.assertTrue(entered.is_set())
            release.set()
            done = self.wait_event(db, eid)
            self.assertEqual(done["decision"], DECISION_ANALYZED)
            self.assertIsNotNone(done["processed_at"])

        # Part B: crash recovery — a pending raw event persisted before shutdown is picked up on next boot.
        db2 = self.db("p19-recovery.db")
        deal = self.deal(title="三全 猪肉水饺 500g 39.9元", price_raw="39.9")
        pf = evaluate(deal, self.rules)
        key = build_fingerprint_key(deal.title, deal.content, deal.summary, deal.price_raw, fallback_url=deal.url)
        outcome = ingest_webhook_deal(
            db2, deal=deal, prefilter=pf, gate_reason=None, dedup_key=key,
            window_seconds=1200, now=int(time.time()), llm_enabled=True,
        )
        self.assertTrue(outcome.pending)
        self.assertEqual(get_event_row(db2, outcome.event_id)["decision"], DECISION_PENDING)

        class FastDS:
            def __init__(self):
                self.calls = 0

            async def analyze(self, deal, quota_check=None):
                self.calls += 1
                if quota_check:
                    ok, used, cap, first = quota_check()
                    if not ok:
                        from app.llm_parser import LLMCapExceeded
                        raise LLMCapExceeded(used, cap, first)
                return analysis_factory()

            async def aclose(self):
                return None

        fast = FastDS()
        app2 = create_app(self.settings(db2), deepseek_client=fast, xianbao_client=None)
        with TestClient(app2) as client:
            done2 = self.wait_event(db2, outcome.event_id)
            hz = client.get("/healthz").json()
        self.assertEqual(done2["decision"], DECISION_ANALYZED)
        self.assertEqual(fast.calls, 1)
        self.assertGreaterEqual(hz["parse_ok_1h"], 1)


if __name__ == "__main__":
    unittest.main()
