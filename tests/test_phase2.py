"""Phase 2 tests: local gates, DeepSeek parser, deterministic calculator, benchmark,
expiring notification queue, HTML cards, dynamic blocklist and pipeline integration.
"""
from __future__ import annotations

import asyncio
import html as html_lib
import json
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
    beijing_day,
    beijing_day_bounds,
    build_benchmark_snapshot,
    check_deal_cooldown,
    classify_alert,
    deal_alert_key,
    extract_article_id,
    fetch_xianbao_market,
    normalize_xianbao_market,
    query_local_stats,
    record_deal_alert,
    upsert_price_history,
)
from app.calculator import (
    CALC_VERSION,
    CONTROLLED_CATEGORIES,
    compute_price,
)
from app.config import RuleSet, Settings, load_rules
from app.db import (
    DECISION_ANALYZED,
    DECISION_DROPPED_DYNAMIC_BLOCK,
    DECISION_DROPPED_GATE,
    DECISION_DROPPED_NON_IMPORT,
    DECISION_DROPPED_NON_TARGET,
    DECISION_DROPPED_UNPRICEABLE,
    DECISION_SAMPLED,
    add_dynamic_block,
    connect,
    enqueue_notification,
    get_dashboard_stats,
    get_llm_usage,
    init_db,
    list_dynamic_blocklist,
    remove_dynamic_block,
    reserve_llm_call,
)
from app.health import HeartbeatMonitor
from app.llm_parser import (
    PROMPT_VERSION,
    DeepSeekClient,
    LLMAnalysis,
    LLMCapExceeded,
    LLMParseError,
    SYSTEM_PROMPT,
    build_messages,
    build_user_payload,
    parse_analysis_json,
)
from app.main import create_app
from app.models import RawDeal
from app.notifications import (
    NotificationDispatcher,
    build_deal_card,
    build_spec_warning_card,
    extract_taokouling,
    is_region_warning,
    reply_markup_for_url,
)
from app.pipeline import evaluate_analysis
from app.prefilter import (
    build_fingerprint_key,
    evaluate,
    evaluate_gates,
    find_dynamic_block,
)
from app.telegram_bot import TelegramBot

REPO_ROOT = Path(__file__).resolve().parent.parent
RULES_EXAMPLE = REPO_ROOT / "config" / "rules.example.yaml"
TOKEN = "phase2-test-token"


class TempDirMixin:
    def make_tempdir(self) -> Path:
        path = Path(tempfile.mkdtemp(prefix="deal-monitor-p2-"))
        self.addCleanup(shutil.rmtree, path, True)
        return path


def make_analysis(**overrides) -> LLMAnalysis:
    data = {
        "is_target_deal": True,
        "category": "米-五常稻花香",
        "brand": "柴火大院",
        "series_or_product": "五常大米",
        "brand_tier": "head",
        "platform": "天猫超市",
        "price_scope": "order_total",
        "price_already_after_rebate": False,
        "final_cash_price": 45.96,
        "rebate_scope": "order_total",
        "rebate_cash_value": 5,
        "rebate_points_text": None,
        "rebate_desc": "猫超卡",
        "unit_spec_value": 5,
        "unit_spec_unit": "kg",
        "packs_per_item": 1,
        "buy_quantity": 1,
        "tissue_layers": None,
        "tissue_size": None,
        "is_genuine_import": False,
        "import_origin_evidence": None,
        "evidence_quotes": ["5kg 45.96元", "返5元猫超卡"],
        "uncertainties": [],
        "parse_confidence": "high",
        "region_restriction": None,
        "how_to_buy": "天猫超市领券下单1件，返5元猫超卡",
        "risk_flags": [],
    }
    overrides = dict(overrides)
    if "rebate_value" in overrides and "rebate_cash_value" not in overrides:
        overrides["rebate_cash_value"] = overrides.pop("rebate_value")
        if not overrides.get("rebate_cash_value"):
            overrides.setdefault("rebate_scope", "none")
    if "price_meaning" in overrides and "price_scope" not in overrides:
        overrides["price_scope"] = {
            "total_cash": "order_total",
            "unit_implied": "per_item",
            "conditional_unclear": "conditional_unclear",
        }.get(str(overrides.pop("price_meaning")), "conditional_unclear")
    data.update(overrides)
    return LLMAnalysis.model_validate(data)


def make_deal(payload: dict | None = None) -> RawDeal:
    data = {
        "title": "柴火大院 五常大米 5kg 45.96元",
        "summary": "天猫超市活动售价，下单1件实付45.96元，返5元猫超卡，历史低价。",
        "content": "柴火大院 五常大米 5kg 45.96元【值得买-食品饮料-京东】https://www.smzdm.com/p/1",
        "category_raw": "值得买-食品饮料-京东",
        "price_raw": "45.96",
        "history_low": "",
        "url": "https://www.smzdm.com/p/1",
        "source": "xianbao_zdm",
    }
    if payload:
        data.update(payload)
    return parse_xianbao_payload(data, raw_text=json.dumps(data, ensure_ascii=False))


def wait_event_done(db_path: str, event_id: int | None = None, timeout: float = 8.0) -> sqlite3.Row:
    """Poll until a background-processed event reaches a final (processing_status='done') state."""
    deadline = time.time() + timeout
    row = None
    while time.time() < deadline:
        conn = connect(db_path)
        try:
            if event_id is not None:
                row = conn.execute("SELECT * FROM event_log WHERE id = ?", (int(event_id),)).fetchone()
            else:
                row = conn.execute("SELECT * FROM event_log ORDER BY id DESC LIMIT 1").fetchone()
        finally:
            conn.close()
        if row is not None and row["processing_status"] == "done" and row["decision"] != "pending":
            return row
        time.sleep(0.02)
    return row


# ---------------------------------------------------------------------------
# Prefilter + gates
# ---------------------------------------------------------------------------
class Phase2PrefilterGateTests(unittest.TestCase):
    def setUp(self) -> None:
        self.rules = load_rules(RULES_EXAMPLE)

    def _deal(self, **kwargs) -> RawDeal:
        return make_deal(kwargs)

    def test_rules_config_phase2_fields(self) -> None:
        r = self.rules
        for term in ("首单", "需新客", "新客", "新人专享", "临期", "试吃", "调和油", "转基因"):
            self.assertIn(term, r.hard_blacklist)
        # Never blacklist accepted rebates / regional preferences
        joined = " ".join(r.hard_blacklist + r.gate_blocklist)
        for forbidden in ("返卡", "京豆", "猫超卡", "示例省", "示例市"):
            self.assertNotIn(forbidden, joined)
        self.assertIn("无需", r.negation_prefixes)
        for kw in ("纸巾架", "卫生巾", "纸尿裤", "压缩毛巾", "懒人抹布", "羽绒服湿巾", "手帕纸", "便携", "迷你", "漫花", "植护", "mikibobo", "丝飘", "福佑", "小植家"):
            self.assertIn(kw, r.gate_blocklist)
        for brand in ("维达", "洁柔", "清风", "心相印", "得宝", "Tempo", "德佑", "全棉时代", "斑布", "可心柔", "泉林本色", "舒洁", "妮飘"):
            self.assertIn(brand, r.paper_allowed_brands)
        for brand in ("奥妙", "冷酸灵", "好爸爸", "参半", "立白", "蓝月亮", "云南白药", "好来", "黑人"):
            self.assertIn(brand, r.wash_domestic_brands)
        for brand in ("Persil", "宝莹", "花王", "Attack", "狮王", "Elmex", "艾美适", "Marvis", "Regenerate", "Ora2", "Red Seal", "Frosch", "The Laundress"):
            self.assertIn(brand, r.wash_import_brands)
        for clue in ("进口", "原装", "日版", "德版", "美版", "澳洲", "国际", "跨境", "保税"):
            self.assertIn(clue, r.wash_import_clues)
        # ambiguous alias removed
        self.assertNotIn("金典", r.brand_aliases.get("伊利", []))
        self.assertEqual(len(CONTROLLED_CATEGORIES), 38)

    def test_positive_tags_title_only_no_pollution(self) -> None:
        deal = self._deal(
            title="柴火大院 内蒙古绿豆 500g 3.55元",
            summary="天猫超市|食品生鲜/粮油调味/米面杂粮|柴火大院 京东|纸品湿巾/抽纸",
            category_raw="值得买-食品饮料-京东",
        )
        res = evaluate(deal, self.rules)
        self.assertEqual(res.category_hint, "")
        self.assertEqual(res.whitelist_hits, [])
        self.assertIn("柴火大院", res.brand_hits)

        deal2 = self._deal(
            title="福临门金典东北长粒香米5kg 28.4元",
            summary="京东|食品生鲜",
            category_raw="值得买-食品饮料-京东",
        )
        res2 = evaluate(deal2, self.rules)
        self.assertIn("福临门", res2.brand_hits)
        self.assertNotIn("伊利", res2.brand_hits)

    def test_blacklist_title_summary_new_terms_and_content_ignored(self) -> None:
        # new terms 首单 / 需新客 / 新客
        r1 = evaluate(self._deal(title="洁柔 抽纸 100抽×24包 20元", summary="页面领券，首单礼金减5元"), self.rules)
        self.assertEqual(r1.blacklist_hits, ["首单"])
        r2 = evaluate(self._deal(title="贝亲 婴儿洗衣液 1.5L 50元", summary="此价需新客下单"), self.rules)
        self.assertEqual(r2.blacklist_hits, ["需新客"])
        r3 = evaluate(self._deal(title="某零食 10元", summary="新客专享价"), self.rules)
        self.assertEqual(r3.blacklist_hits, ["新客"])
        # content only is no longer scanned
        r4 = evaluate(
            self._deal(title="伊利纯牛奶 39.9元", summary="京东自营好价", content="新人专享 临期特卖"),
            self.rules,
        )
        self.assertEqual(r4.blacklist_hits, [])
        # title + summary negation still work per occurrence
        r5 = evaluate(self._deal(title="长寿花 非转基因玉米油 5L 40元", summary="非转基因，但临期清仓"), self.rules)
        self.assertEqual(r5.blacklist_hits, ["临期"])
        self.assertIn("转基因", r5.negated_hits)

    def test_no_price_gate(self) -> None:
        d1 = self._deal(title="洁柔 抽纸 100抽×24包", summary="点击链接领券", price_raw="")
        self.assertEqual(evaluate_gates(d1, self.rules), "no_price")
        d2 = self._deal(title="洁柔 抽纸 100抽×24包 到手9.9元", summary="点击链接领券", price_raw="")
        self.assertIsNone(evaluate_gates(d2, self.rules))
        d3 = self._deal(title="洁柔 抽纸 100抽×24包", summary="只需 ¥19.9", price_raw="")
        self.assertIsNone(evaluate_gates(d3, self.rules))

    def test_blocklist_gate_terms(self) -> None:
        titles = {
            "纸巾架": "快勤 厨房纸巾架 2只装 5.9元",
            "卫生巾": "全棉时代 卫生巾 72片 29.9元",
            "纸尿裤": "帮宝适 婴儿纸尿裤 L码 99元",
            "拉拉裤": "康日馨 成人拉拉裤 29.9元",
            "护理垫": "包大人 护理垫 15片 7.88元",
            "压缩毛巾": "德佑 压缩毛巾 13.9元",
            "压缩浴巾": "德佑 压缩浴巾 14.9元",
            "懒人抹布": "小植家 懒人抹布 180抽 35元",
            "羽绒服湿巾": "德佑 羽绒服湿巾 8片 48元",
            "去污湿巾": "金士达 厨房去污湿巾 80抽 16.9元",
            "鞋湿巾": "某品牌 擦鞋湿巾 10片 9.9元",
            "手帕纸": "洁柔 手帕纸 18包 3.9元",
            "便携": "维达 便携抽纸 6包 9.9元",
            "迷你": "得宝 迷你湿巾 6包 9.9元",
            "旅行装": "某品牌 旅行装洗发水 10元",
            "随身装": "维达 随身装纸巾 5元",
            "漫花": "漫花 原生浆抽纸 30包 19.9元",
            "植护": "植护 抽纸 24包 25元",
            "mikibobo": "mikibobo 洗衣凝珠 30颗 9.9元",
            "丝飘": "丝飘 悬挂抽纸 10提 26.9元",
            "福佑": "福佑 湿厕纸 4包 2.88元",
            "小植家": "小植家 厨房纸巾 5提 19.9元",
        }
        for keyword, title in titles.items():
            with self.subTest(keyword=keyword):
                reason = evaluate_gates(self._deal(title=title, summary="好价", price_raw="10"), self.rules)
                self.assertIsNotNone(reason)
                self.assertIn(keyword, reason)

    def test_paper_brand_gate(self) -> None:
        r = self.rules
        self.assertIsNone(evaluate_gates(self._deal(title="维达 抽纸 3层100抽×24包", summary="", price_raw="39.9"), r))
        self.assertIsNone(evaluate_gates(self._deal(title="Tempo 得宝 抽纸 4层80抽×18包", summary="", price_raw="69.9"), r))
        self.assertIsNone(evaluate_gates(self._deal(title="洁柔 卷纸 140g×27卷", summary="", price_raw="39.9"), r))
        bad = evaluate_gates(self._deal(title="悬挂式抽纸 1200张/包 5层 4.18元", summary="", price_raw="4.18"), r)
        self.assertIsNotNone(bad)
        self.assertTrue(bad.startswith("paper_untrusted_brand"))
        bad2 = evaluate_gates(self._deal(title="原生竹浆卷纸 27卷 29.9元", summary="", price_raw="29.9"), r)
        self.assertTrue((bad2 or "").startswith("paper_untrusted_brand"))

    def test_wash_import_only_gate(self) -> None:
        r = self.rules
        self.assertEqual(
            evaluate_gates(self._deal(title="奥妙 酵素洗衣液 3kg 30元", summary="", price_raw="30"), r),
            "wash_domestic_brand:奥妙",
        )
        self.assertEqual(
            evaluate_gates(self._deal(title="冷酸灵 美白牙膏 120g 9.9元", summary="", price_raw="9.9"), r),
            "wash_domestic_brand:冷酸灵",
        )
        self.assertEqual(
            evaluate_gates(self._deal(title="舒适达 抗敏感牙膏 120g 13元", summary="", price_raw="13"), r),
            "wash_import_required",
        )
        self.assertEqual(
            evaluate_gates(self._deal(title="佳洁士 牙膏 120g 10元", summary="", price_raw="10"), r),
            "wash_import_required",
        )
        # import brand passes to DeepSeek
        self.assertIsNone(evaluate_gates(self._deal(title="艾美适 儿童牙膏 50ml×2 57.9元", summary="", price_raw="57.9"), r))
        self.assertIsNone(evaluate_gates(self._deal(title="Frosch 洗衣液 1L 39元", summary="", price_raw="39"), r))
        self.assertIsNone(evaluate_gates(self._deal(title="花王 牙膏 120g 19.9元", summary="", price_raw="19.9"), r))
        # explicit import clue in title or summary passes
        self.assertIsNone(evaluate_gates(self._deal(title="宝洁 日本进口 4D 洗衣凝珠 29.9元", summary="", price_raw="29.9"), r))
        self.assertIsNone(evaluate_gates(self._deal(title="某品牌 洗衣凝珠 52颗 29.9元", summary="德国原装进口", price_raw="29.9"), r))
        # domestic brand wins even if summary says 进口
        self.assertEqual(
            evaluate_gates(self._deal(title="奥妙 进口洗衣液 3kg 30元", summary="进口", price_raw="30"), r),
            "wash_domestic_brand:奥妙",
        )

    def test_find_dynamic_block_matches_title_or_summary(self) -> None:
        self.assertEqual(find_dynamic_block("洁柔 抽纸", "无", ["漫花", "洁柔"]), "洁柔")
        self.assertEqual(find_dynamic_block("维达 抽纸", "含漫花同款", ["漫花"]), "漫花")
        self.assertEqual(find_dynamic_block("维达 抽纸", "好价", ["漫花"]), "")


# ---------------------------------------------------------------------------
# Deterministic calculator
# ---------------------------------------------------------------------------
class CalculatorTests(unittest.TestCase):
    def _calc(self, title: str = "", summary: str = "", **overrides):
        a = make_analysis(**overrides)
        return compute_price(a, title=title, summary=summary)

    def test_rice_jin_with_rebate(self) -> None:
        c = self._calc(title="柴火大院 五常大米 5kg 45.96元", summary="返5元猫超卡")
        self.assertTrue(c.ok, c.invalid_reason)
        self.assertEqual(c.standard_unit_label, "元/斤")
        self.assertAlmostEqual(c.total_standard_units, 10.0)
        self.assertAlmostEqual(c.cash_total, 45.96)
        self.assertAlmostEqual(c.effective_total, 40.96)
        self.assertAlmostEqual(c.cash_unit_price, 4.596)
        self.assertAlmostEqual(c.effective_unit_price, 4.096)
        self.assertEqual(c.spec_text, "5kg，共 10 斤")
        self.assertTrue(c.ledger_eligible)

    def test_oil_liter_and_condiment_500ml(self) -> None:
        oil = self._calc(
            title="鲁花 花生油 5.7L", summary="", category="油-压榨花生油", brand="鲁花",
            series_or_product="5S花生油", final_cash_price=169.8, rebate_value=0, rebate_desc="",
            unit_spec_value=5.7, unit_spec_unit="L",
        )
        self.assertTrue(oil.ok, oil.invalid_reason)
        self.assertEqual(oil.standard_unit_label, "元/L")
        self.assertAlmostEqual(oil.total_standard_units, 5.7)
        self.assertAlmostEqual(oil.effective_unit_price, 169.8 / 5.7)

        sauce = self._calc(
            title="海天 生抽 500ml×2瓶", summary="", category="调味-常规生抽老抽", brand="海天",
            series_or_product="金标生抽", final_cash_price=20, rebate_value=0, rebate_desc="",
            unit_spec_value=500, unit_spec_unit="ml", packs_per_item=2, buy_quantity=1,
        )
        self.assertTrue(sauce.ok, sauce.invalid_reason)
        self.assertEqual(sauce.standard_unit_label, "元/500ml")
        self.assertAlmostEqual(sauce.total_standard_units, 2.0)
        self.assertAlmostEqual(sauce.effective_unit_price, 10.0)

    def test_tissue_100chou_and_rolls(self) -> None:
        tissue = self._calc(
            title="洁柔 抽纸 100抽×24包", summary="", category="纸品-抽纸常规3层", brand="洁柔",
            series_or_product="粉Face抽纸", final_cash_price=27.91, rebate_value=0, rebate_desc="",
            unit_spec_value=100, unit_spec_unit="抽", packs_per_item=24, buy_quantity=1,
            tissue_layers=3, tissue_size="M",
        )
        self.assertTrue(tissue.ok, tissue.invalid_reason)
        self.assertEqual(tissue.standard_unit_label, "元/100抽")
        self.assertAlmostEqual(tissue.total_standard_units, 24.0)
        self.assertAlmostEqual(tissue.effective_unit_price, 27.91 / 24.0)
        self.assertEqual(tissue.tissue_layers, 3)
        self.assertEqual(tissue.tissue_size, "M")

        roll_weight = self._calc(
            title="幸福阳光 卷纸 130克×27卷", summary="", category="纸品-卷纸", brand="幸福阳光",
            series_or_product="卷筒卫生纸", final_cash_price=33.54, rebate_value=0, rebate_desc="",
            unit_spec_value=130, unit_spec_unit="g", packs_per_item=27, buy_quantity=1,
        )
        self.assertTrue(roll_weight.ok, roll_weight.invalid_reason)
        self.assertEqual(roll_weight.standard_unit_label, "元/斤")
        self.assertAlmostEqual(roll_weight.total_standard_units, 130 * 27 / 500)

        roll_only = self._calc(
            title="心相印 卷纸 50卷", summary="", category="纸品-卷纸", brand="心相印",
            series_or_product="卫生卷纸", final_cash_price=34, rebate_value=0, rebate_desc="",
            unit_spec_value=1, unit_spec_unit="卷", packs_per_item=50, buy_quantity=1,
        )
        self.assertTrue(roll_only.ok, roll_only.invalid_reason)
        self.assertEqual(roll_only.standard_unit_label, "元/卷")
        self.assertFalse(roll_only.ledger_eligible)
        self.assertTrue(roll_only.display_only)
        self.assertAlmostEqual(roll_only.effective_unit_price, 0.68)

    def test_import_capsule_toothpaste_laundry(self) -> None:
        capsule = self._calc(
            title="宝洁 日本进口 4D 洗衣凝珠 52颗 29.9元", summary="",
            category="进口-洗衣凝珠", brand="宝洁", series_or_product="4D洗衣凝珠",
            final_cash_price=29.9, rebate_value=0, rebate_desc="", unit_spec_value=52, unit_spec_unit="颗",
            is_genuine_import=True, import_origin_evidence="日本进口",
        )
        self.assertTrue(capsule.ok, capsule.invalid_reason)
        self.assertEqual(capsule.standard_unit_label, "元/颗")
        self.assertAlmostEqual(capsule.effective_unit_price, 29.9 / 52)

        toothpaste = self._calc(
            title="艾美适 儿童牙膏 120g 19.9元", summary="原装进口",
            category="进口-牙膏", brand="艾美适", series_or_product="儿童牙膏",
            final_cash_price=19.9, rebate_value=0, rebate_desc="", unit_spec_value=120, unit_spec_unit="g",
            is_genuine_import=True, import_origin_evidence="原装进口",
        )
        self.assertTrue(toothpaste.ok, toothpaste.invalid_reason)
        self.assertEqual(toothpaste.standard_unit_label, "元/100g")
        self.assertAlmostEqual(toothpaste.effective_unit_price, 19.9 / 120 * 100)

        laundry = self._calc(
            title="花王 进口洗衣液 1.5L 30元", summary="日本原装进口",
            category="进口-洗衣液", brand="花王", series_or_product="洗衣液",
            final_cash_price=30, rebate_value=0, rebate_desc="", unit_spec_value=1.5, unit_spec_unit="L",
            is_genuine_import=True, import_origin_evidence="日本原装进口",
        )
        self.assertTrue(laundry.ok, laundry.invalid_reason)
        self.assertEqual(laundry.standard_unit_label, "元/L")
        self.assertAlmostEqual(laundry.effective_unit_price, 20.0)

        laundry_weight = self._calc(
            title="花王 进口洗衣液 1.5kg 30元", summary="日本原装进口",
            category="进口-洗衣液", brand="花王", series_or_product="洗衣液",
            final_cash_price=30, rebate_value=0, rebate_desc="", unit_spec_value=1.5, unit_spec_unit="kg",
            is_genuine_import=True, import_origin_evidence="日本原装进口",
        )
        self.assertTrue(laundry_weight.ok, laundry_weight.invalid_reason)
        self.assertEqual(laundry_weight.standard_unit_label, "元/斤")
        self.assertAlmostEqual(laundry_weight.effective_unit_price, 10.0)

    def test_unit_implied_never_divides_by_buy_quantity_again(self) -> None:
        c = self._calc(
            title="三全 猪肉水饺 500g 拍3袋折合每袋9.9元", summary="",
            category="面点-常规猪肉水饺馄饨", brand="三全", series_or_product="猪肉水饺",
            price_meaning="unit_implied", final_cash_price=9.9, rebate_value=0, rebate_desc="",
            unit_spec_value=500, unit_spec_unit="g", packs_per_item=1, buy_quantity=3,
        )
        self.assertTrue(c.ok, c.invalid_reason)
        self.assertEqual(c.price_scope, "per_item")
        # per-item 9.9 x 3 bags -> order 29.70, 3 jin total, unit price still 9.9/jin
        self.assertAlmostEqual(c.cash_total, 29.7)
        self.assertAlmostEqual(c.effective_total, 29.7)
        self.assertAlmostEqual(c.total_standard_units, 3.0)
        self.assertAlmostEqual(c.effective_unit_price, 9.9)
        self.assertNotAlmostEqual(c.effective_unit_price, 3.3)
        self.assertEqual(c.spec_text, "500g × 3，共 3 斤")

    def test_rejections_conditional_spec_range_confidence(self) -> None:
        base = make_analysis()
        d = {"title": "柴火大院 五常大米 5kg", "summary": ""}
        c1 = compute_price(make_analysis(price_meaning="conditional_unclear"), **d)
        self.assertFalse(c1.ok)
        self.assertEqual(c1.invalid_reason, "price_meaning_conditional")
        c2 = compute_price(make_analysis(unit_spec_value=None), **d)
        self.assertEqual(c2.invalid_reason, "missing_spec")
        c3 = compute_price(make_analysis(unit_spec_unit="颗"), **d)
        self.assertEqual(c3.invalid_reason, "unit_incompatible")
        c4 = compute_price(make_analysis(parse_confidence="low"), **d)
        self.assertEqual(c4.invalid_reason, "confidence_not_high")
        c5 = compute_price(make_analysis(final_cash_price=999999), **d)
        self.assertEqual(c5.invalid_reason, "out_of_range")
        c6 = compute_price(make_analysis(rebate_value=60), **d)
        self.assertEqual(c6.invalid_reason, "missing_price")
        c7 = compute_price(make_analysis(category="乱写分类"), **d)
        self.assertEqual(c7.invalid_reason, "category_invalid")
        c8 = compute_price(make_analysis(brand=""), **d)
        self.assertEqual(c8.invalid_reason, "missing_brand")
        c9 = compute_price(make_analysis(series_or_product=""), **d)
        self.assertEqual(c9.invalid_reason, "missing_product")
        self.assertIsNotNone(base)

    def test_import_evidence_validation(self) -> None:
        title = "花王 牙膏 120g 19.9元"
        summary = "日本原装进口，好价"
        # not genuine
        c = self._calc(
            title=title, summary=summary, category="进口-牙膏", brand="花王", series_or_product="牙膏",
            final_cash_price=19.9, rebate_value=0, rebate_desc="", unit_spec_value=120, unit_spec_unit="g",
            is_genuine_import=False, import_origin_evidence="日本原装进口",
        )
        self.assertFalse(c.ok)
        self.assertEqual(c.invalid_reason, "non_import")
        self.assertEqual(c.detail, "not_genuine_import")
        # weak evidence
        c2 = self._calc(title=title, summary=summary, category="进口-牙膏", brand="花王", series_or_product="牙膏", final_cash_price=19.9, rebate_value=0, rebate_desc="", unit_spec_value=120, unit_spec_unit="g", is_genuine_import=True, import_origin_evidence="日本技术")
        self.assertFalse(c2.ok)
        self.assertEqual(c2.detail, "weak_origin_evidence")
        # evidence not in source
        c3 = self._calc(title="花王 牙膏 120g 19.9元", summary="旗舰店好价", category="进口-牙膏", brand="花王", series_or_product="牙膏", final_cash_price=19.9, rebate_value=0, rebate_desc="", unit_spec_value=120, unit_spec_unit="g", is_genuine_import=True, import_origin_evidence="日本原装进口")
        self.assertFalse(c3.ok)
        self.assertEqual(c3.detail, "evidence_not_in_source")
        # valid
        c4 = self._calc(title=title, summary=summary, category="进口-牙膏", brand="花王", series_or_product="牙膏", final_cash_price=19.9, rebate_value=0, rebate_desc="", unit_spec_value=120, unit_spec_unit="g", is_genuine_import=True, import_origin_evidence="日本原装进口")
        self.assertTrue(c4.ok, c4.invalid_reason)


# ---------------------------------------------------------------------------
# DeepSeek client + quota
# ---------------------------------------------------------------------------
def _valid_llm_json(**overrides) -> str:
    data = make_analysis().model_dump()
    data.update(overrides)
    return json.dumps(data, ensure_ascii=False)


class LLMParserClientTests(unittest.IsolatedAsyncioTestCase):
    def _deal(self) -> RawDeal:
        return make_deal()

    def test_messages_kv_cache_layout_and_no_content(self) -> None:
        deal = self._deal()
        payload = build_user_payload(deal)
        self.assertEqual(
            set(payload.keys()),
            {"title", "summary", "category_raw", "price_raw", "history_low", "source"},
        )
        self.assertNotIn("content", payload)
        self.assertNotIn("markdown", payload)
        self.assertNotIn("http", payload["summary"] + payload["title"])
        msgs = build_messages(deal)
        self.assertEqual([m["role"] for m in msgs], ["system", "user"])
        self.assertEqual(msgs[0]["content"], SYSTEM_PROMPT)
        for cat in CONTROLLED_CATEGORIES:
            self.assertIn(cat, msgs[0]["content"])
        for key in (
            "is_target_deal", "price_scope", "rebate_scope", "price_already_after_rebate",
            "rebate_cash_value", "rebate_points_text", "import_origin_evidence",
            "region_restriction", "parse_confidence",
        ):
            self.assertIn(key, msgs[0]["content"])
        user_json = json.loads(msgs[1]["content"])
        self.assertEqual(set(user_json.keys()), {"title", "summary", "category_raw", "price_raw", "history_low", "source"})
        self.assertNotIn(deal.content, msgs[1]["content"])

    async def test_request_shape_and_json_parse(self) -> None:
        captured: list[httpx.Request] = []

        def handler(request: httpx.Request) -> httpx.Response:
            captured.append(request)
            body = {"choices": [{"message": {"content": _valid_llm_json()}}]}
            return httpx.Response(200, json=body)

        client = DeepSeekClient(
            api_key="test-key", base_url="https://api.deepseek.com", model="deepseek-chat",
            retry_delay=0, transport=httpx.MockTransport(handler),
        )
        try:
            result = await client.analyze(self._deal())
        finally:
            await client.aclose()
        self.assertIsInstance(result, LLMAnalysis)
        self.assertEqual(result.category, "米-五常稻花香")
        self.assertEqual(result.rebate_value, 5.0)
        self.assertEqual(len(captured), 1)
        req = captured[0]
        self.assertEqual(str(req.url), "https://api.deepseek.com/chat/completions")
        self.assertEqual(req.headers["Authorization"], "Bearer test-key")
        body = json.loads(req.content.decode("utf-8"))
        self.assertEqual(body["model"], "deepseek-chat")
        self.assertEqual(body["temperature"], 0)
        self.assertEqual(body["response_format"], {"type": "json_object"})
        self.assertEqual(len(body["messages"]), 2)
        self.assertEqual(body["messages"][0]["role"], "system")
        self.assertEqual(body["messages"][1]["role"], "user")
        self.assertNotIn("content", json.loads(body["messages"][1]["content"]))
        self.assertFalse(client._client._trust_env)

    async def test_retry_once_then_success_and_failure(self) -> None:
        calls = {"n": 0}

        def handler(request: httpx.Request) -> httpx.Response:
            calls["n"] += 1
            if calls["n"] == 1:
                return httpx.Response(500, text="server error")
            return httpx.Response(200, json={"choices": [{"message": {"content": _valid_llm_json()}}]})

        client = DeepSeekClient(api_key="k", retry_delay=0, transport=httpx.MockTransport(handler))
        try:
            result = await client.analyze(self._deal())
            self.assertEqual(result.brand, "柴火大院")
            self.assertEqual(calls["n"], 2)
        finally:
            await client.aclose()

        def fail_handler(request: httpx.Request) -> httpx.Response:
            calls["n"] += 1
            return httpx.Response(502, text="bad gateway")

        calls["n"] = 0
        client2 = DeepSeekClient(api_key="k", retry_delay=0, transport=httpx.MockTransport(fail_handler))
        try:
            with self.assertRaises(LLMParseError):
                await client2.analyze(self._deal())
            self.assertEqual(calls["n"], 2)
        finally:
            await client2.aclose()

    async def test_quota_hook_called_per_attempt_and_raises_on_denied(self) -> None:
        attempts = {"n": 0}
        quota_calls = {"n": 0}

        def quota_check():
            quota_calls["n"] += 1
            if quota_calls["n"] <= 1:
                return True, quota_calls["n"], 1, False
            return False, 1, 1, True

        def handler(request: httpx.Request) -> httpx.Response:
            attempts["n"] += 1
            return httpx.Response(500, text="err")

        client = DeepSeekClient(api_key="k", retry_delay=0, transport=httpx.MockTransport(handler))
        try:
            with self.assertRaises(LLMCapExceeded) as ctx:
                await client.analyze(self._deal(), quota_check=quota_check)
            self.assertEqual(ctx.exception.used, 1)
            self.assertEqual(ctx.exception.cap, 1)
            self.assertTrue(ctx.exception.first_hit)
            self.assertEqual(quota_calls["n"], 2)
            self.assertEqual(attempts["n"], 1)
        finally:
            await client.aclose()

    async def test_unconfigured_and_parse_helpers(self) -> None:
        client = DeepSeekClient(api_key="", retry_delay=0)
        try:
            with self.assertRaises(LLMParseError):
                await client.analyze(self._deal())
        finally:
            await client.aclose()
        fenced = "```json\n" + _valid_llm_json() + "\n```"
        parsed = parse_analysis_json(fenced)
        self.assertEqual(parsed.category, "米-五常稻花香")
        with self.assertRaises(LLMParseError):
            parse_analysis_json("{not json")
        with self.assertRaises(LLMParseError):
            parse_analysis_json("[]")
        # tolerant coercion
        loose = parse_analysis_json(json.dumps({
            "is_target_deal": "true", "rebate_value": "", "packs_per_item": None,
            "buy_quantity": "2", "tissue_layers": "3", "uncertainties": "规格待核对",
            "parse_confidence": "HIGH",
        }))
        self.assertTrue(loose.is_target_deal)
        self.assertEqual(loose.rebate_cash_value, 0.0)
        # Phase 2.1: missing packs_per_item is NEVER silently defaulted to 1
        self.assertIsNone(loose.packs_per_item)
        self.assertEqual(loose.buy_quantity, 2.0)
        self.assertEqual(loose.tissue_layers, 3)
        self.assertEqual(loose.uncertainties, ["规格待核对"])
        self.assertEqual(loose.parse_confidence, "high")


class LLMQuotaTests(TempDirMixin, unittest.TestCase):
    def test_daily_cap_persisted_beijing_day_and_notified_once(self) -> None:
        db = str(self.make_tempdir() / "q.db")
        init_db(db)
        day = "2026-12-28"
        a1 = reserve_llm_call(db, day, 2, now=1000)
        self.assertEqual(a1, (True, 1, 2, False))
        a2 = reserve_llm_call(db, day, 2, now=1001)
        self.assertEqual(a2, (True, 2, 2, False))
        a3 = reserve_llm_call(db, day, 2, now=1002)
        self.assertEqual(a3, (False, 2, 2, True))
        a4 = reserve_llm_call(db, day, 2, now=1003)
        self.assertEqual(a4, (False, 2, 2, False))
        self.assertEqual(get_llm_usage(db, day), {"calls": 2, "notified": 1})
        # next day fresh
        self.assertEqual(reserve_llm_call(db, "2026-12-29", 2, now=2000), (True, 1, 2, False))
        # cap=0 triggers first_hit once
        self.assertEqual(reserve_llm_call(db, "2026-12-30", 0, now=3000), (False, 0, 0, True))
        self.assertEqual(reserve_llm_call(db, "2026-12-30", 0, now=3001), (False, 0, 0, False))


# ---------------------------------------------------------------------------
# Benchmark / ledger / cooldown / xianbao API
# ---------------------------------------------------------------------------
def _rice_calc(price: float = 45.96, rebate: float = 5.0, brand: str = "柴火大院", product: str = "五常大米"):
    a = make_analysis(final_cash_price=price, rebate_value=rebate, brand=brand, series_or_product=product)
    c = compute_price(a, title=f"{brand} {product} 5kg {price}元", summary="返5元猫超卡")
    assert c.ok, c.invalid_reason
    return c, a


def _paper_calc(price: float = 27.91, size: str | None = "M", product: str = "粉Face抽纸"):
    a = make_analysis(
        category="纸品-抽纸常规3层", brand="洁柔", series_or_product=product,
        brand_tier="head", final_cash_price=price, rebate_value=0, rebate_desc="",
        unit_spec_value=100, unit_spec_unit="抽", packs_per_item=24, tissue_layers=3, tissue_size=size,
    )
    c = compute_price(a, title=f"洁柔 {product} 100抽×24包 {price}元", summary="")
    assert c.ok, c.invalid_reason
    return c, a


class BenchmarkLedgerTests(TempDirMixin, unittest.IsolatedAsyncioTestCase):
    def test_local_stats_and_same_day_lowest_update(self) -> None:
        db = str(self.make_tempdir() / "b.db")
        init_db(db)
        deal = make_deal()
        day1 = 1_800_000_000
        day_start, _ = beijing_day_bounds(day1)
        t0 = day_start + 3600  # day 1 09:00 Beijing
        c1, a1 = _rice_calc(45.96, 5.0)  # eff 4.096
        stats0 = query_local_stats(db, calc=c1, now=t0)
        self.assertEqual(stats0.days, 0)
        # Append-only immutable snapshot: never overwrite same-day rows.
        self.assertEqual(upsert_price_history(db, calc=c1, analysis=a1, deal=deal, now=t0), "appended")
        # Today's own quote is excluded from completed-day stats.
        self.assertEqual(query_local_stats(db, calc=c1, now=t0).days, 0)

        # same day cheaper quote is APPENDED as a new row (old quote id/value preserved)
        t1 = t0 + 3600
        c2, a2 = _rice_calc(43.66, 5.0)  # eff 3.866
        self.assertEqual(upsert_price_history(db, calc=c2, analysis=a2, deal=deal, now=t1), "appended")
        # same day more expensive quote is also appended (full snapshot archive)
        t2 = t0 + 7200
        c3, a3 = _rice_calc(50.0, 5.0)
        self.assertEqual(upsert_price_history(db, calc=c3, analysis=a3, deal=deal, now=t2), "appended")

        with connect(db) as conn:
            rows = conn.execute("SELECT * FROM price_history ORDER BY id").fetchall()
        self.assertEqual(len(rows), 3)
        self.assertEqual(len({r["id"] for r in rows}), 3)
        self.assertAlmostEqual(rows[0]["effective_unit_price"], 4.096)
        self.assertAlmostEqual(rows[1]["effective_unit_price"], 3.866)
        self.assertAlmostEqual(rows[2]["effective_unit_price"], 4.5)
        self.assertEqual(rows[0]["price_scope"], "order_total")
        self.assertEqual(rows[0]["rebate_scope"], "order_total")
        self.assertEqual(rows[0]["buy_quantity"], 1)
        self.assertAlmostEqual(rows[0]["effective_total_price"], 40.96)
        self.assertEqual(rows[0]["calc_version"], CALC_VERSION)
        self.assertIn("5kg 45.96元", json.loads(rows[0]["evidence_quotes"]))
        self.assertEqual(rows[0]["brand"], "柴火大院")
        self.assertEqual(rows[0]["product_key"], "五常大米")
        self.assertEqual(rows[0]["standard_unit_label"], "元/斤")
        self.assertIn("返5.00元猫超卡", rows[0]["total_amount_text"])

        # Next Beijing day: day 1 is now a completed day; daily MIN is derived on read.
        day2 = day_start + 86400 + 3600
        c4, a4 = _rice_calc(47.0, 5.0)  # eff 4.2
        stats_before = query_local_stats(db, calc=c4, now=day2)
        self.assertEqual(stats_before.days, 1)
        self.assertAlmostEqual(stats_before.min_unit, 3.866)  # MIN of day 1 quotes, derived
        self.assertEqual(stats_before.count, 3)
        self.assertEqual(upsert_price_history(db, calc=c4, analysis=a4, deal=deal, now=day2), "appended")
        # Day 3 sees both completed days: median of daily lows [3.866, 4.2]
        day3 = day_start + 2 * 86400 + 3600
        stats_after = query_local_stats(db, calc=c4, now=day3)
        self.assertEqual(stats_after.days, 2)
        self.assertAlmostEqual(stats_after.min_unit, 3.866)
        self.assertAlmostEqual(stats_after.median_unit, (3.866 + 4.2) / 2)
        with connect(db) as conn:
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM price_history").fetchone()[0], 4)

    def test_tissue_size_filter_and_missing_size_never_hot(self) -> None:
        db = str(self.make_tempdir() / "p.db")
        init_db(db)
        deal = make_deal()
        day1 = 1_800_000_000
        day_start, _ = beijing_day_bounds(day1)
        cM, aM = _paper_calc(27.91, "M")
        # Three completed days of size M history (each appended on its own day).
        for offset in (1, 2, 3):
            upsert_price_history(db, calc=cM, analysis=aM, deal=deal, now=day_start - offset * 86400 + 3600)
        # Unknown-size quote is its own bucket: it must NOT see M/S/L history.
        cN, aN = _paper_calc(18.0, None)
        statsN = query_local_stats(db, calc=cN, now=day_start + 3600)
        self.assertEqual(statsN.days, 0)
        snapshot = BenchmarkSnapshot(
            local_days=5, local_count=5, local_min_unit=2.4, local_avg_unit=2.8, cold_start=False,
        )
        cls = classify_alert(calc=cN, benchmark=snapshot, analysis=aN, history_low="🏷️历史新低")
        self.assertIsNone(cls.tier)  # missing-size tissue is never pushed
        self.assertTrue(cls.size_missing_no_new_low)
        self.assertIn("size_missing_no_new_low", cls.reasons)
        # Current quote is size L: same-size history is empty (M history does not leak).
        cL, aL = _paper_calc(20.0, "L")
        statsL = query_local_stats(db, calc=cL, now=day_start + 3600)
        self.assertEqual(statsL.days, 0)
        # M bucket sees its own 3 completed days with MIN derived per day.
        statsM = query_local_stats(db, calc=cM, now=day_start + 3600)
        self.assertEqual(statsM.days, 3)
        self.assertAlmostEqual(statsM.min_unit, 27.91 / 24.0)
        # sized quote below median 20% and prior min 5% IS hot
        cls_sized = classify_alert(calc=cL, benchmark=snapshot, analysis=aL, history_low="")
        self.assertEqual(cls_sized.tier, "hot")
        self.assertIn("below_median_20", cls_sized.reasons)
        self.assertIn("below_prior_min_5", cls_sized.reasons)
        self.assertTrue(cls_sized.new_low)

    def test_classification_rules_and_savings(self) -> None:
        c, a = _rice_calc(45.96, 5.0)  # eff 4.096, total 10斤
        # >=20% below median AND >=5% below prior min -> hot
        stats = type("S", (), {"days": 5, "count": 5, "min_unit": 4.4, "avg_unit": 5.2})()
        snap = build_benchmark_snapshot(stats, calc=c, xianbao=None)
        self.assertAlmostEqual(snap.savings_vs_avg, (5.2 - 4.096) * 10)
        cls = classify_alert(calc=c, benchmark=snap, analysis=a, history_low="")
        self.assertEqual(cls.tier, "hot")
        self.assertIn("below_median_20", cls.reasons)
        self.assertIn("below_prior_min_5", cls.reasons)
        self.assertTrue(cls.new_low)
        # 20% below median but NOT 5% below prior min -> only normal (both conditions required)
        snap2 = BenchmarkSnapshot(local_days=5, local_count=5, local_min_unit=3.9, local_avg_unit=5.2, cold_start=False)
        cls2 = classify_alert(calc=c, benchmark=snap2, analysis=a, history_low="")
        self.assertEqual(cls2.tier, "normal")
        self.assertFalse(cls2.new_low)
        self.assertIn("below_median_10", cls2.reasons)
        # 10-19% below median -> normal
        snap3 = BenchmarkSnapshot(local_days=5, local_count=5, local_min_unit=4.0, local_avg_unit=4.6, cold_start=False)
        cls3 = classify_alert(calc=c, benchmark=snap3, analysis=a, history_low="")
        self.assertEqual(cls3.tier, "normal")
        self.assertIn("below_median_10", cls3.reasons)
        # no discount -> none
        snap4 = BenchmarkSnapshot(local_days=5, local_count=5, local_min_unit=4.0, local_avg_unit=4.2, cold_start=False)
        cls4 = classify_alert(calc=c, benchmark=snap4, analysis=a, history_low="")
        self.assertIsNone(cls4.tier)
        # cold start + explicit history_low -> NORMAL (never hot)
        snap5 = BenchmarkSnapshot(local_days=0, local_count=0, local_min_unit=None, local_avg_unit=None, cold_start=True)
        cls5 = classify_alert(calc=c, benchmark=snap5, analysis=a, history_low="🏷️历史新低")
        self.assertEqual(cls5.tier, "normal")
        self.assertIn("cold_history_low", cls5.reasons)
        self.assertFalse(cls5.new_low)
        # cold start + precise article-ID xianbao best -> NORMAL (not hot)
        snap6 = BenchmarkSnapshot(local_days=1, local_count=1, local_min_unit=None, local_avg_unit=None, cold_start=True,
                                  xianbao_mode="id", xianbao_verdict="best", xianbao_label="历史低位")
        self.assertEqual(classify_alert(calc=c, benchmark=snap6, analysis=a, history_low="").tier, "normal")
        # cold start + fuzzy title candidate "best" -> never triggers
        snap6b = BenchmarkSnapshot(local_days=1, local_count=1, local_min_unit=None, local_avg_unit=None, cold_start=True,
                                   xianbao_mode="title", xianbao_verdict="best", xianbao_label="历史低位")
        self.assertIsNone(classify_alert(calc=c, benchmark=snap6b, analysis=a, history_low="").tier)
        # cold start + near/good + head brand -> normal; no brand-tier requirement for ID verdicts
        snap7 = BenchmarkSnapshot(local_days=0, local_count=0, local_min_unit=None, local_avg_unit=None, cold_start=True,
                                  xianbao_mode="title", xianbao_verdict="near", xianbao_label="接近低位")
        self.assertIsNone(classify_alert(calc=c, benchmark=snap7, analysis=a, history_low="").tier)
        a_other = make_analysis(brand_tier="other")
        snap7b = BenchmarkSnapshot(local_days=0, local_count=0, local_min_unit=None, local_avg_unit=None, cold_start=True,
                                   xianbao_mode="id", xianbao_verdict="near", xianbao_label="接近低位")
        self.assertEqual(classify_alert(calc=c, benchmark=snap7b, analysis=a_other, history_low="").tier, "normal")
        # xianbao verdict ignored when NOT cold start
        snap8 = BenchmarkSnapshot(local_days=5, local_count=5, local_min_unit=3.0, local_avg_unit=4.2, cold_start=False,
                                  xianbao_mode="id", xianbao_verdict="best", xianbao_label="历史低位")
        self.assertIsNone(classify_alert(calc=c, benchmark=snap8, analysis=a, history_low="").tier)

    def test_deal_cooldown_12h_and_5_percent_drop(self) -> None:
        db = str(self.make_tempdir() / "c.db")
        init_db(db)
        c, _ = _rice_calc()
        key = deal_alert_key(c)
        self.assertTrue(key.startswith("deal:"))
        t0 = 1_800_000_000
        self.assertTrue(check_deal_cooldown(db, key, 100.0, t0))
        record_deal_alert(db, key, 100.0, t0)
        self.assertFalse(check_deal_cooldown(db, key, 100.0, t0 + 3600))
        self.assertFalse(check_deal_cooldown(db, key, 95.1, t0 + 3600))
        self.assertTrue(check_deal_cooldown(db, key, 95.0, t0 + 3600))
        self.assertTrue(check_deal_cooldown(db, key, 100.0, t0 + 12 * 3600))
        self.assertTrue(check_deal_cooldown(db, "deal:other", 100.0, t0 + 1))

    async def test_xianbao_client_cache_rate_limit_failure_and_normalize(self) -> None:
        now = {"t": 1000.0}
        calls = {"n": 0}
        payload = {
            "code": 0,
            "data": {
                "article": {"id": 900000001, "title": "测试商品"},
                "price": {"current": 11.05, "current_unit": 2.63, "min_90d_unit": 2.5, "median_90d_unit": 3.0, "sample_days": 8, "sample_points": 10, "basis": "unit_100g"},
                "verdict": "best",
                "verdict_label": "历史低位",
                "note": "",
            },
        }

        def handler(request: httpx.Request) -> httpx.Response:
            calls["n"] += 1
            return httpx.Response(200, json=payload)

        client = XianbaoPriceClient(transport=httpx.MockTransport(handler), clock=lambda: now["t"], rate_limit=2, rate_window=60, cache_ttl=600)
        try:
            d1 = await client.fetch_by_article_id(900000001)
            d2 = await client.fetch_by_article_id(900000001)
            self.assertEqual(calls["n"], 1)
            self.assertEqual(d1, d2)
            now["t"] += 599
            await client.fetch_by_article_id(900000001)
            self.assertEqual(calls["n"], 1)
            now["t"] += 2  # cache expired (601s)
            await client.fetch_by_article_id(900000001)
            self.assertEqual(calls["n"], 2)
            # one more unique request in the same 60s window is allowed (2/2)...
            d3 = await client.fetch_by_title("花王 牙膏", limit=3)
            self.assertIsNotNone(d3)
            self.assertEqual(calls["n"], 3)
            # ...the next one hits the local rate limit -> None, no HTTP call
            d4 = await client.fetch_by_title("狮王 牙膏", limit=3)
            self.assertIsNone(d4)
            self.assertEqual(calls["n"], 3)
            now["t"] += 61  # window slides
            d5 = await client.fetch_by_title("花王 牙膏 120g", limit=3)
            self.assertIsNotNone(d5)
            self.assertEqual(calls["n"], 4)
        finally:
            await client.aclose()

        def boom(request: httpx.Request) -> httpx.Response:
            raise httpx.ConnectError("network down", request=request)

        client2 = XianbaoPriceClient(transport=httpx.MockTransport(boom), clock=lambda: now["t"])
        try:
            self.assertIsNone(await client2.fetch_by_article_id(123))
        finally:
            await client2.aclose()

        market = normalize_xianbao_market(payload["data"], "id")
        self.assertEqual(market["verdict"], "best")
        self.assertEqual(market["verdict_label"], "历史低位")
        self.assertEqual(market["sample_days"], 8)
        candidate_data = {
            "candidates": [
                {"verdict": "insufficient", "verdict_label": "样本不足", "decidable_hint": False, "title_sample": "A", "last_price": 5, "points_total": 1},
                {"verdict": "near", "verdict_label": "接近低位", "decidable_hint": True, "title_sample": "B", "last_price": 9, "points_total": 6, "source": "smzdm"},
            ]
        }
        m2 = normalize_xianbao_market(candidate_data, "title")
        self.assertEqual(m2["verdict"], "near")
        self.assertEqual(m2["title_sample"], "B")
        brand_data = {
            "candidates": [
                {"verdict": "high", "verdict_label": "高于近期", "decidable_hint": True, "title_sample": "金龙鱼 五常大米"},
                {"verdict": "insufficient", "verdict_label": "样本不足", "decidable_hint": False, "title_sample": "柴火大院 五常大米"},
            ]
        }
        m3 = normalize_xianbao_market(brand_data, "title", brand="柴火大院")
        self.assertEqual(m3["title_sample"], "柴火大院 五常大米")
        self.assertEqual(m3["verdict"], "insufficient")
        self.assertIsNone(normalize_xianbao_market({"candidates": []}, "title"))
        self.assertEqual(extract_article_id("http://new.xianbao.fun/haodan/900000001.html"), 900000001)
        self.assertIsNone(extract_article_id("https://www.smzdm.com/p/1"))

    async def test_fetch_market_prefers_article_id_and_uses_title_fallback(self) -> None:
        class FakeClient:
            def __init__(self) -> None:
                self.id_calls: list[int] = []
                self.title_calls: list[str] = []

            async def fetch_by_article_id(self, article_id: int):
                self.id_calls.append(article_id)
                return {
                    "article": {"title": "示例烘焙吐司"},
                    "price": {"sample_days": 8, "sample_points": 9, "min_90d_unit": 2.5, "median_90d_unit": 3.0, "current_unit": 2.6, "basis": "unit_500g"},
                    "verdict": "best", "verdict_label": "历史低位", "note": "",
                }

            async def fetch_by_title(self, title: str, limit: int = 3):
                self.title_calls.append(title)
                return {"candidates": [{"verdict": "near", "verdict_label": "接近低位", "decidable_hint": True, "title_sample": title, "last_price": 10, "points_total": 6, "source": "smzdm"}]}

        fake = FakeClient()
        deal1 = make_deal({"url": "http://new.xianbao.fun/haodan/900000001.html"})
        m1 = await fetch_xianbao_market(fake, deal=deal1, analysis=make_analysis())
        self.assertEqual(fake.id_calls, [900000001])
        self.assertEqual(fake.title_calls, [])
        self.assertEqual(m1["verdict"], "best")
        deal2 = make_deal({"url": "https://www.smzdm.com/p/1"})
        m2 = await fetch_xianbao_market(fake, deal=deal2, analysis=make_analysis())
        self.assertEqual(len(fake.title_calls), 1)
        self.assertIn("柴火大院", fake.title_calls[0])
        self.assertEqual(m2["verdict"], "near")


# ---------------------------------------------------------------------------
# Notification cards + expiring queue
# ---------------------------------------------------------------------------
def _hot_context():
    """Return calc, analysis, deal, benchmark for a hot rice card."""
    analysis = make_analysis(
        final_cash_price=45.96, rebate_value=5, rebate_desc="猫超卡",
        region_restriction="仅限江浙沪", how_to_buy="天猫超市领券叠加88VIP，下单1件 https://evil.example/x",
    )
    calc = compute_price(analysis, title="柴火大院 五常大米 5kg 45.96元", summary="返5元猫超卡 ￥AbCd1234￥")
    deal = make_deal({
        "title": "柴火大院 五常大米 5kg 45.96元",
        "summary": "天猫超市活动，返5元猫超卡，淘口令 ￥AbCd1234￥，仅限江浙沪",
        "history_low": "⬇️较上次降 3.54 元",
        "url": "https://u.jd.com/abc?x=1&y=2",
    })
    benchmark = BenchmarkSnapshot(
        local_days=8, local_count=8, local_min_unit=4.20, local_avg_unit=4.85,
        cold_start=False, savings_vs_avg=7.5,
    )
    return calc, analysis, deal, benchmark


class NotificationCardTests(unittest.TestCase):
    def test_hot_card_layout_escape_rebate_region_token_and_button(self) -> None:
        calc, analysis, deal, benchmark = _hot_context()
        text, markup_json = build_deal_card(
            tier="hot", calc=calc, analysis=analysis, benchmark=benchmark,
            deal=deal, history_low=deal.history_low,
        )
        self.assertIn("🔥 <b>破底漏价｜柴火大院 五常大米</b>", text)
        self.assertIn("<b>¥4.10 / 斤</b>", text)
        self.assertIn("折合实付 ¥40.96（5kg，共 10 斤）", text)
        self.assertIn("含返 ¥5.00 猫超卡", text)
        self.assertIn("近90天有 8 天报价，均价 ¥4.85 / 斤｜最低 ¥4.20 / 斤（少花 ¥7.50）", text)
        self.assertIn("线报标注", text)
        self.assertIn("较上次降 3.54 元", text)
        self.assertNotIn("线报酷90天行情", text)
        self.assertIn("来源买法", text)
        self.assertIn("天猫超市", text)
        self.assertNotIn("https://evil.example", text)
        self.assertNotIn("https://u.jd.com", text)
        self.assertIn("⚠️ 限区提醒", text)
        self.assertIn("仅限江浙沪", text)
        self.assertIn("<code>￥AbCd1234￥</code>", text)
        self.assertIsNotNone(markup_json)
        markup = json.loads(markup_json)
        self.assertEqual(markup["inline_keyboard"][0][0]["text"], "🔗 直达链接")
        self.assertEqual(markup["inline_keyboard"][0][0]["url"], "https://u.jd.com/abc?x=1&y=2")
        for banned in ("sampled", "xianbao_zdm", "prefilter:", "dropped_", "category_raw"):
            self.assertNotIn(banned, text)

    def test_region_warning_uses_configured_region_not_hardcoded(self) -> None:
        # Unconfigured default: only show the extracted original restriction hint.
        for text in (None, "", "全国", "全国包邮", "不限", "无限制"):
            self.assertFalse(is_region_warning(text), text)
        for text in ("示例省示例市", "仅限示例省", "仅限江浙沪", "限广东地区", "除示例省外", "全国可拍，示例省除外"):
            self.assertTrue(is_region_warning(text), text)
        # Configured region: exclusions/locality are evaluated against that region only.
        for text in (None, "", "全国", "示例省示例市", "仅限示例省", "全国（新疆西藏除外）"):
            self.assertFalse(is_region_warning(text, "示例省", "示例市"), text)
        for text in ("仅限江浙沪", "限广东地区", "除示例省外", "全国可拍，示例省除外"):
            self.assertTrue(is_region_warning(text, "示例省", "示例市"), text)
        calc, analysis, deal, benchmark = _hot_context()
        analysis_ji = make_analysis(final_cash_price=45.96, rebate_value=5, rebate_desc="猫超卡", region_restriction="示例省示例市", how_to_buy="下单1件")
        calc_ji = compute_price(analysis_ji, title="柴火大院 五常大米 5kg", summary="")
        text, _ = build_deal_card(
            tier="normal", calc=calc_ji, analysis=analysis_ji, benchmark=benchmark, deal=deal,
            history_low="", region_province="示例省", region_city="示例市",
        )
        self.assertIn("🟢 <b>常规好价｜柴火大院 五常大米</b>", text)
        self.assertNotIn("限区提醒", text)
        # Without configured region the same extracted hint is still shown.
        text_default, _ = build_deal_card(
            tier="normal", calc=calc_ji, analysis=analysis_ji, benchmark=benchmark, deal=deal,
            history_low="",
        )
        self.assertIn("⚠️ 限区提醒", text_default)
        self.assertIn("示例省示例市", text_default)

    def test_escape_html_in_title_and_how_to_buy(self) -> None:
        analysis = make_analysis(brand="A&B", series_or_product="<五常>大米", how_to_buy="<script>alert(1)</script> 下单", region_restriction=None)
        calc = compute_price(analysis, title="A&B <五常>大米 5kg 45.96元", summary="")
        deal = make_deal({"title": "A&B <五常>大米 5kg 45.96元", "summary": "", "url": "javascript:alert(1)"})
        benchmark = BenchmarkSnapshot(local_days=0, local_count=0, local_min_unit=None, local_avg_unit=None, cold_start=False)
        text, markup_json = build_deal_card(tier="hot", calc=calc, analysis=analysis, benchmark=benchmark, deal=deal)
        self.assertIn("A&amp;B &lt;五常&gt;大米", text)
        self.assertNotIn("<script>", text)
        self.assertIn("&lt;script&gt;", text)
        self.assertIsNone(markup_json)  # unsafe URL gets no button

    def test_cold_start_card_shows_xianbao_label_and_no_savings(self) -> None:
        analysis = make_analysis(final_cash_price=45.96, rebate_value=5, rebate_desc="猫超卡", brand_tier="head")
        calc = compute_price(analysis, title="柴火大院 五常大米 5kg", summary="")
        deal = make_deal({"history_low": "", "summary": "好价"})
        benchmark = BenchmarkSnapshot(
            local_days=1, local_count=1, local_min_unit=None, local_avg_unit=None,
            cold_start=True, xianbao_verdict="near", xianbao_label="接近低位",
        )
        text, _ = build_deal_card(tier="normal", calc=calc, analysis=analysis, benchmark=benchmark, deal=deal, history_low="")
        self.assertIn("本地暂无历史报价", text)
        self.assertIn("线报酷90天行情：接近低位", text)
        self.assertNotIn("少花", text)

    def test_spec_warning_card_low_noise_no_new_low_claim(self) -> None:
        analysis = make_analysis()
        deal = make_deal()
        text, markup_json = build_spec_warning_card(analysis=analysis, deal=deal)
        self.assertIn("⚠️ <b>规格不全｜柴火大院 五常大米</b>", text)
        self.assertIn("不宣称新低", text)
        self.assertNotIn("历史新低", text)
        self.assertNotIn("破底漏价", text)
        self.assertIsNotNone(markup_json)
        self.assertEqual(extract_taokouling("口令：￥AbCd1234￥ 复制"), "￥AbCd1234￥")
        self.assertEqual(extract_taokouling("无口令"), "")
        self.assertIsNone(reply_markup_for_url("ftp://x"))
        self.assertIsNone(reply_markup_for_url("https://x y"))


class FakeQueueSender:
    def __init__(self, results: list) -> None:
        self.results = list(results)
        self.calls: list[dict] = []

    async def send_message(self, text: str, **kwargs):
        self.calls.append({"text": text, **kwargs})
        item = self.results.pop(0) if self.results else True
        if isinstance(item, BaseException):
            raise item
        return bool(item)


class NotificationQueueTests(TempDirMixin, unittest.IsolatedAsyncioTestCase):
    async def test_retry_backoff_1m_3m_5m_then_sent_with_ring(self) -> None:
        db = str(self.make_tempdir() / "n.db")
        init_db(db)
        t0 = 1_800_000_000
        nid = enqueue_notification(
            db, event_id=1, chat_id=42, html_text="<b>卡片</b>", reply_markup_json='{"inline_keyboard":[]}',
            now=t0,
        )
        with connect(db) as conn:
            row = conn.execute("SELECT * FROM notify_queue WHERE id=?", (nid,)).fetchone()
        self.assertEqual(row["expires_at"], t0 + 7200)
        self.assertEqual(row["status"], "pending")

        sender = FakeQueueSender([False, False, False, True])
        dispatcher = NotificationDispatcher(db, sender, retry_delays=(60, 180, 300))
        self.assertEqual(await dispatcher.process_due(now=t0), [f"retry:{nid}:60"])
        self.assertEqual(await dispatcher.process_due(now=t0 + 59), [])
        self.assertEqual(await dispatcher.process_due(now=t0 + 60), [f"retry:{nid}:180"])
        self.assertEqual(await dispatcher.process_due(now=t0 + 239), [])
        self.assertEqual(await dispatcher.process_due(now=t0 + 240), [f"retry:{nid}:300"])
        self.assertEqual(await dispatcher.process_due(now=t0 + 540), [f"sent:{nid}"])
        self.assertEqual(len(sender.calls), 4)
        call = sender.calls[-1]
        self.assertEqual(call["parse_mode"], "HTML")
        self.assertIs(call["disable_notification"], False)
        self.assertEqual(call["chat_id"], 42)
        self.assertEqual(call["reply_markup"], {"inline_keyboard": []})
        with connect(db) as conn:
            row = conn.execute("SELECT * FROM notify_queue WHERE id=?", (nid,)).fetchone()
        self.assertEqual(row["status"], "sent")
        self.assertEqual(row["retry_count"], 3)

    async def test_expired_notifications_are_dropped_never_sent(self) -> None:
        db = str(self.make_tempdir() / "e.db")
        init_db(db)
        t0 = 1_800_000_000
        nid = enqueue_notification(db, event_id=1, chat_id=42, html_text="旧卡片", reply_markup_json=None, now=t0)
        sender = FakeQueueSender([False, False, True])
        dispatcher = NotificationDispatcher(db, sender, retry_delays=(60, 180, 300))
        # one failed attempt early, then nothing until after expiry
        self.assertEqual(await dispatcher.process_due(now=t0), [f"retry:{nid}:60"])
        self.assertEqual(await dispatcher.process_due(now=t0 + 7200), ["expired:1"])
        self.assertEqual(len(sender.calls), 1)  # no stale send at expiry
        with connect(db) as conn:
            row = conn.execute("SELECT status FROM notify_queue WHERE id=?", (nid,)).fetchone()
        self.assertEqual(row["status"], "expired")

        # a notification that expires before its first retry is also never sent
        nid2 = enqueue_notification(db, event_id=2, chat_id=42, html_text="旧卡片2", reply_markup_json=None, now=t0 + 8000)
        self.assertEqual(await dispatcher.process_due(now=t0 + 8000 + 7200), ["expired:1"])
        self.assertEqual(len(sender.calls), 1)
        for row in connect(db).execute("SELECT id, status FROM notify_queue ORDER BY id"):
            if row["id"] == nid2:
                self.assertEqual(row["status"], "expired")

    async def test_sender_exception_is_retry_and_no_sender_expires(self) -> None:
        db = str(self.make_tempdir() / "x.db")
        init_db(db)
        t0 = 1_800_000_000
        nid = enqueue_notification(db, event_id=1, chat_id=42, html_text="卡片", reply_markup_json=None, now=t0)
        sender = FakeQueueSender([RuntimeError("network down"), True])
        dispatcher = NotificationDispatcher(db, sender, retry_delays=(60, 180, 300))
        self.assertEqual(await dispatcher.process_due(now=t0), [f"retry:{nid}:60"])
        self.assertEqual(await dispatcher.process_due(now=t0 + 60), [f"sent:{nid}"])

        nid2 = enqueue_notification(db, event_id=2, chat_id=42, html_text="卡片2", reply_markup_json=None, now=t0)
        dispatcher_none = NotificationDispatcher(db, None)
        self.assertEqual(await dispatcher_none.process_due(now=t0 + 7200), ["expired:1"])
        with connect(db) as conn:
            self.assertEqual(conn.execute("SELECT status FROM notify_queue WHERE id=?", (nid2,)).fetchone()["status"], "expired")


# ---------------------------------------------------------------------------
# Pipeline behavior (async)
# ---------------------------------------------------------------------------
class PipelineBehaviorTests(TempDirMixin, unittest.IsolatedAsyncioTestCase):
    async def test_dry_run_then_live_queue_cooldown_and_price_drop(self) -> None:
        db = str(self.make_tempdir() / "p.db")
        init_db(db)
        deal = make_deal({"history_low": "🏷️历史新低"})
        t0 = 1_800_000_000
        a1 = make_analysis(final_cash_price=45.96, rebate_value=5, rebate_desc="猫超卡")
        # DRY_RUN: full parse/price/ledger but NO notification and NO deal cooldown record
        out_dry = await evaluate_analysis(
            db_path=db, deal=deal, analysis=a1, now=t0, dry_run=True, chat_id=42, xianbao_client=None,
        )
        self.assertEqual(out_dry.decision, DECISION_ANALYZED)
        self.assertIn("dry_run", out_dry.reason)
        self.assertIn("tier=normal", out_dry.reason)  # cold start: explicit history_low -> normal, never hot
        self.assertIsNone(out_dry.notification)
        self.assertEqual(out_dry.ledger_action, "appended")
        with connect(db) as conn:
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM price_history").fetchone()[0], 1)
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM alert_dedup WHERE dedup_key LIKE 'deal:%'").fetchone()[0], 0)
            ev = conn.execute("SELECT * FROM price_history").fetchone()
        self.assertAlmostEqual(ev["effective_unit_price"], 4.096)
        self.assertEqual(ev["total_standard_units"], 10.0)

        # LIVE: queue notification + deal cooldown record
        db2 = str(self.make_tempdir() / "p2.db")
        init_db(db2)
        out_live = await evaluate_analysis(
            db_path=db2, deal=deal, analysis=a1, now=t0, dry_run=False, chat_id=42, xianbao_client=None,
        )
        self.assertEqual(out_live.decision, DECISION_ANALYZED)
        self.assertIn("push_queued:normal", out_live.reason)
        self.assertIsNotNone(out_live.notification)
        self.assertEqual(out_live.notification.kind, "normal")
        self.assertEqual(out_live.notification.chat_id, 42)
        self.assertIn("常规好价", out_live.notification.html_text)
        # Delivery cooldown must NOT be written at decision time (only after confirmed send).
        conn = connect(db2)
        try:
            deal_rows = conn.execute("SELECT COUNT(*) FROM alert_dedup WHERE dedup_key LIKE 'deal:%'").fetchone()[0]
        finally:
            conn.close()
        self.assertEqual(deal_rows, 0)
        # Simulate confirmed delivery writing the 12h delivery cooldown.
        record_deal_alert(db2, out_live.deal_key, 4.096, t0)

        # same price 1h later -> cooldown suppressed, no duplicate notification, ledger appended again
        out_same = await evaluate_analysis(
            db_path=db2, deal=deal, analysis=a1, now=t0 + 3600, dry_run=False, chat_id=42, xianbao_client=None,
        )
        self.assertIsNone(out_same.notification)
        self.assertIn("cooldown_suppressed", out_same.reason)
        self.assertEqual(out_same.ledger_action, "appended")

        # 5%+ price drop 2h later -> allowed again + immutable ledger appended lower quote
        a2 = make_analysis(final_cash_price=43.66, rebate_value=5, rebate_desc="猫超卡")  # eff 3.866 (drop 5.6%)
        out_drop = await evaluate_analysis(
            db_path=db2, deal=deal, analysis=a2, now=t0 + 7200, dry_run=False, chat_id=42, xianbao_client=None,
        )
        self.assertIsNotNone(out_drop.notification)
        self.assertEqual(out_drop.ledger_action, "appended")
        conn = connect(db2)
        try:
            rows = conn.execute("SELECT effective_unit_price FROM price_history ORDER BY id").fetchall()
        finally:
            conn.close()
        self.assertEqual(len(rows), 3)  # dry-run db separate; live db appended 3 distinct snapshots
        self.assertAlmostEqual(rows[0]["effective_unit_price"], 4.096)
        self.assertAlmostEqual(rows[1]["effective_unit_price"], 4.096)
        self.assertAlmostEqual(rows[2]["effective_unit_price"], 3.866)

    async def test_non_import_dropped_and_spec_warning_low_noise(self) -> None:
        db = str(self.make_tempdir() / "ni.db")
        init_db(db)
        t0 = 1_800_000_000
        # fake import claims but no real evidence -> dropped_non_import, never ledger
        fake_import = make_analysis(
            category="进口-牙膏", brand="花王", series_or_product="牙膏", brand_tier="head",
            final_cash_price=19.9, rebate_value=0, rebate_desc="", unit_spec_value=120, unit_spec_unit="g",
            is_genuine_import=False, import_origin_evidence=None,
        )
        deal = make_deal({"title": "花王 牙膏 120g 19.9元", "summary": "好价", "price_raw": "19.9"})
        out = await evaluate_analysis(db_path=db, deal=deal, analysis=fake_import, now=t0, dry_run=False, chat_id=42)
        self.assertEqual(out.decision, DECISION_DROPPED_NON_IMPORT)
        self.assertIsNone(out.notification)
        with connect(db) as conn:
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM price_history").fetchone()[0], 0)

        # conditional_unclear + head brand + 历史新低 -> no ledger, low-noise spec warning in live mode
        unclear = make_analysis(price_meaning="conditional_unclear", brand_tier="head")
        strong_deal = make_deal({"history_low": "🏷️历史新低"})
        out2 = await evaluate_analysis(
            db_path=db, deal=strong_deal, analysis=unclear, now=t0, dry_run=False, chat_id=42,
        )
        self.assertEqual(out2.decision, DECISION_DROPPED_UNPRICEABLE)
        self.assertIn("price_meaning_conditional", out2.reason)
        self.assertIsNotNone(out2.notification)
        self.assertEqual(out2.notification.kind, "spec_warning")
        self.assertIn("规格不全｜柴火大院 五常大米", out2.notification.html_text)
        self.assertIn("不宣称新低", out2.notification.html_text)
        self.assertNotIn("历史新低", out2.notification.html_text)
        with connect(db) as conn:
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM price_history").fetchone()[0], 0)

        # dry run -> no spec warning queue
        out3 = await evaluate_analysis(
            db_path=db, deal=strong_deal, analysis=unclear, now=t0, dry_run=True, chat_id=42,
        )
        self.assertIsNone(out3.notification)
        # non-head brand -> no spec warning even live
        weak = make_analysis(price_meaning="conditional_unclear", brand_tier="other")
        out4 = await evaluate_analysis(
            db_path=db, deal=strong_deal, analysis=weak, now=t0, dry_run=False, chat_id=42,
        )
        self.assertIsNone(out4.notification)

    async def test_cold_start_uses_xianbao_reference_without_writing_it_and_roll_price_display_only(self) -> None:
        db = str(self.make_tempdir() / "cold.db")
        init_db(db)
        t0 = 1_800_000_000

        class FakeXianbao:
            def __init__(self) -> None:
                self.title_calls: list[str] = []
                self.id_calls: list[int] = []

            async def fetch_by_article_id(self, article_id: int):
                self.id_calls.append(article_id)
                return {
                    "article": {"title": "柴火大院 五常大米"},
                    "price": {"sample_days": 8, "sample_points": 9, "min_90d_unit": 1.0, "median_90d_unit": 1.2, "current_unit": 1.1, "basis": "unit_500g"},
                    "verdict": "near", "verdict_label": "接近低位", "note": "",
                }

            async def fetch_by_title(self, title: str, limit: int = 3):
                self.title_calls.append(title)
                return {
                    "candidates": [{
                        "verdict": "near", "verdict_label": "接近低位", "decidable_hint": True,
                        "title_sample": title, "last_price": 10, "points_total": 6, "source": "smzdm",
                    }]
                }

        fake = FakeXianbao()
        analysis = make_analysis(final_cash_price=45.96, rebate_value=5, rebate_desc="猫超卡", brand_tier="head")
        # 1) Fuzzy TITLE candidates (even "best"/"near") can never trigger a cold-start tier.
        deal = make_deal({"url": "https://www.smzdm.com/p/1"})
        out = await evaluate_analysis(
            db_path=db, deal=deal, analysis=analysis, now=t0, dry_run=False, chat_id=42, xianbao_client=fake,
        )
        self.assertEqual(len(fake.title_calls), 1)
        self.assertIsNone(out.notification)
        self.assertIn("tier=none", out.reason)
        self.assertEqual(out.benchmark.xianbao_mode, "title")
        self.assertEqual(out.benchmark.xianbao_verdict, "near")
        with connect(db) as conn:
            rows = conn.execute("SELECT * FROM price_history").fetchall()
        self.assertEqual(len(rows), 1)  # current deal only; xianbao reference never persisted

        # 2) Exact article-ID verdict ("near") -> cold-start NORMAL, displayed on card
        db_id = str(self.make_tempdir() / "cold_id.db")
        init_db(db_id)
        id_deal = make_deal({"url": "http://new.xianbao.fun/haodan/900000001.html"})
        out_id = await evaluate_analysis(
            db_path=db_id, deal=id_deal, analysis=analysis, now=t0, dry_run=False, chat_id=42, xianbao_client=fake,
        )
        self.assertEqual(len(fake.id_calls), 1)
        self.assertIsNotNone(out_id.notification)
        self.assertEqual(out_id.notification.kind, "normal")
        self.assertIn("线报酷90天行情：接近低位", out_id.notification.html_text)
        with connect(db_id) as conn:
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM price_history").fetchone()[0], 1)
        self.assertEqual(out_id.benchmark.xianbao_verdict, "near")

        # rolls-only display price: analyzed but never ledger, never notification
        db2 = str(self.make_tempdir() / "roll.db")
        init_db(db2)
        roll = make_analysis(
            category="纸品-卷纸", brand="心相印", series_or_product="卫生卷纸", brand_tier="head",
            final_cash_price=34, rebate_value=0, rebate_desc="", unit_spec_value=1, unit_spec_unit="卷",
            packs_per_item=50, buy_quantity=1,
        )
        roll_deal = make_deal({"title": "心相印 卷纸 50卷 34元", "summary": "好价", "price_raw": "34"})
        out_roll = await evaluate_analysis(
            db_path=db2, deal=roll_deal, analysis=roll, now=t0, dry_run=False, chat_id=42,
        )
        self.assertEqual(out_roll.decision, DECISION_ANALYZED)
        self.assertIn("display_only_roll", out_roll.reason)
        self.assertIsNone(out_roll.notification)
        with connect(db2) as conn:
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM price_history").fetchone()[0], 0)


# ---------------------------------------------------------------------------
# Webhook Phase 2 integration with injected fake DeepSeek
# ---------------------------------------------------------------------------
class FakeDeepSeek:
    def __init__(self, analyses: list | None = None, error: Exception | None = None) -> None:
        self.analyses = list(analyses or [])
        self.error = error
        self.calls: list[RawDeal] = []

    async def analyze(self, deal, quota_check=None):
        self.calls.append(deal)
        if quota_check is not None:
            allowed, used, cap, first_hit = quota_check()
            if not allowed:
                raise LLMCapExceeded(used, cap, first_hit)
        if self.error is not None:
            raise self.error
        if not self.analyses:
            return make_analysis(is_target_deal=False)
        if len(self.analyses) == 1:
            return self.analyses[0]
        return self.analyses.pop(0)

    async def aclose(self) -> None:
        return None


class Phase2WebhookTests(TempDirMixin, unittest.TestCase):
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
            deepseek_api_key="test-key",
            deepseek_model="deepseek-chat",
            daily_llm_cap=600,
        )
        data.update(overrides)
        return Settings(**data)

    def _post(self, client: TestClient, payload: dict, token: str = TOKEN):
        return client.post("/webhook/xianbao", json=payload, headers={"X-Webhook-Token": token})

    def _last_event(self, db_path: str) -> sqlite3.Row:
        conn = connect(db_path)
        try:
            return conn.execute("SELECT * FROM event_log ORDER BY id DESC LIMIT 1").fetchone()
        finally:
            conn.close()

    def test_gates_dynamic_blocklist_and_no_llm_degrade(self) -> None:
        tmp = self.make_tempdir()
        settings = self._settings(tmp, deepseek_api_key="")
        app = create_app(settings, deepseek_client=None, xianbao_client=None)
        with TestClient(app) as client:
            # valid milk passes gates but LLM is not configured -> graceful sampled
            r = self._post(client, {
                "title": "伊利 纯牛奶 250ml×24盒 39.9元", "summary": "京东自营好价", "price_raw": "39.9",
                "category_raw": "好单线报-食品饮料-乳品乳饮",
            })
            self.assertEqual(r.status_code, 200)
            self.assertFalse(r.json()["deduped"])
            ev = self._last_event(settings.db_path)
            self.assertEqual(ev["decision"], DECISION_SAMPLED)
            self.assertTrue(ev["reason"].startswith("prefilter:"))
            self.assertEqual(ev["llm_json"], None)
            # gate: no price
            self._post(client, {"title": "洁柔 抽纸 100抽×24包", "summary": "点击领券", "price_raw": ""})
            ev = self._last_event(settings.db_path)
            self.assertEqual(ev["decision"], DECISION_DROPPED_GATE)
            self.assertEqual(ev["reason"], "gate:no_price")
            # gate: wash domestic
            self._post(client, {"title": "奥妙 酵素洗衣液 3kg 30元", "summary": "好价", "price_raw": "30"})
            ev = self._last_event(settings.db_path)
            self.assertEqual(ev["decision"], DECISION_DROPPED_GATE)
            self.assertEqual(ev["reason"], "gate:wash_domestic_brand:奥妙")
            # gate: paper without reliable brand
            self._post(client, {"title": "悬挂式抽纸 1200张/包 5层 4.18元", "summary": "好价", "price_raw": "4.18"})
            ev = self._last_event(settings.db_path)
            self.assertEqual(ev["reason"], "gate:paper_untrusted_brand:抽纸")
            # gate: wash import required
            self._post(client, {"title": "舒适达 抗敏感牙膏 120g 13元", "summary": "好价", "price_raw": "13"})
            ev = self._last_event(settings.db_path)
            self.assertEqual(ev["reason"], "gate:wash_import_required")
            # dynamic blocklist takes effect immediately on title+summary, before gates/LLM
            add_dynamic_block(settings.db_path, "纯牛奶")
            r = self._post(client, {
                "title": "伊利 纯牛奶 250ml×12盒 29.9元", "summary": "好价", "price_raw": "29.9",
            })
            self.assertEqual(r.status_code, 200)
            ev = self._last_event(settings.db_path)
            self.assertEqual(ev["decision"], DECISION_DROPPED_DYNAMIC_BLOCK)
            self.assertEqual(ev["reason"], "dynamic_block:纯牛奶")
            # remove -> next different item passes gates again (dry run sampled)
            self.assertTrue(remove_dynamic_block(settings.db_path, "纯牛奶"))
            self._post(client, {
                "title": "伊利 纯牛奶 250ml×16盒 35.9元", "summary": "好价", "price_raw": "35.9",
            })
            self.assertEqual(self._last_event(settings.db_path)["decision"], DECISION_SAMPLED)

    def test_full_llm_pipeline_records_metadata_and_ledger_in_dry_run(self) -> None:
        tmp = self.make_tempdir()
        analysis = make_analysis(
            final_cash_price=45.96, rebate_value=5, rebate_desc="猫超卡", unit_spec_value=5,
            unit_spec_unit="kg", brand_tier="head",
        )
        fake = FakeDeepSeek([analysis])
        settings = self._settings(tmp, dry_run=True)
        app = create_app(settings, deepseek_client=fake, xianbao_client=None)
        with TestClient(app) as client:
            r = self._post(client, {
                "title": "柴火大院 五常大米 5kg 45.96元",
                "summary": "天猫超市下单1件实付45.96元，返5元猫超卡",
                "price_raw": "45.96",
                "category_raw": "值得买-食品饮料-京东",
                "url": "https://www.smzdm.com/p/1",
                "history_low": "🏷️历史新低",
            })
            self.assertEqual(r.status_code, 200)
            self.assertFalse(r.json()["deduped"])
            ev = wait_event_done(settings.db_path, r.json()["event_id"])
            self.assertEqual(ev["decision"], DECISION_ANALYZED)
            self.assertIn("dry_run", ev["reason"])
            self.assertIn("tier=normal", ev["reason"])  # cold start: never hot
            self.assertIsNotNone(ev["llm_json"])
            payload = json.loads(ev["llm_json"])
            self.assertEqual(payload["category"], "米-五常稻花香")
            self.assertEqual(ev["llm_model"], "deepseek-chat")
            self.assertEqual(ev["prompt_version"], PROMPT_VERSION)
            self.assertEqual(ev["calc_version"], CALC_VERSION)
            self.assertEqual(len(fake.calls), 1)
            conn = connect(settings.db_path)
            try:
                ph = conn.execute("SELECT * FROM price_history").fetchall()
                nq = conn.execute("SELECT COUNT(*) FROM notify_queue").fetchone()[0]
                hb = conn.execute("SELECT COUNT(*) FROM alert_dedup WHERE dedup_key LIKE 'deal:%'").fetchone()[0]
            finally:
                conn.close()
            self.assertEqual(len(ph), 1)
            self.assertAlmostEqual(ph[0]["effective_unit_price"], 4.096)
            self.assertEqual(nq, 0)  # dry-run never queues product pushes
            self.assertEqual(hb, 0)
            # second identical message within 20min -> dropped_dedup (no second LLM call)
            r2 = self._post(client, {
                "title": "柴火大院 五常大米 5kg 45.96元",
                "summary": "天猫超市下单1件实付45.96元，返5元猫超卡",
                "price_raw": "45.96",
                "category_raw": "值得买-食品饮料-京东",
                "history_low": "🏷️历史新低",
            })
            self.assertEqual(r2.json()["deduped"], True)
            self.assertEqual(len(fake.calls), 1)

    def test_daily_cap_circuit_breaker_and_llm_failure_fallback(self) -> None:
        tmp = self.make_tempdir()
        fake = FakeDeepSeek([make_analysis(is_target_deal=False)])
        settings = self._settings(tmp, daily_llm_cap=1)
        app = create_app(settings, deepseek_client=fake, xianbao_client=None)
        with TestClient(app) as client:
            r1 = self._post(client, {"title": "伊利 纯牛奶 250ml×24盒 39.9元", "summary": "好价", "price_raw": "39.9"})
            self.assertEqual(r1.status_code, 200)
            ev1 = wait_event_done(settings.db_path, r1.json()["event_id"])
            self.assertEqual(ev1["decision"], DECISION_DROPPED_NON_TARGET)
            self.assertEqual(ev1["reason"], "non_target")
            self.assertEqual(len(fake.calls), 1)
            # second item hits the cap before the LLM returns -> sampled + llm_cap_reached
            r2 = self._post(client, {"title": "伊利 纯牛奶 250ml×16盒 35.9元", "summary": "好价", "price_raw": "35.9"})
            self.assertEqual(r2.status_code, 200)
            ev2 = wait_event_done(settings.db_path, r2.json()["event_id"])
            self.assertEqual(ev2["decision"], DECISION_SAMPLED)
            self.assertEqual(ev2["reason"], "llm_cap_reached")
            self.assertEqual(len(fake.calls), 2)
            self.assertEqual(get_llm_usage(settings.db_path, beijing_day(int(time.time()))), {"calls": 1, "notified": 1})
            # third item still degraded, no extra usage
            r3 = self._post(client, {"title": "伊利 纯牛奶 250ml×20盒 45.9元", "summary": "好价", "price_raw": "45.9"})
            ev3 = wait_event_done(settings.db_path, r3.json()["event_id"])
            self.assertEqual(ev3["reason"], "llm_cap_reached")
            self.assertEqual(get_llm_usage(settings.db_path, beijing_day(int(time.time())))["calls"], 1)

        tmp2 = self.make_tempdir()
        fake_err = FakeDeepSeek(error=LLMParseError("boom"))
        settings2 = self._settings(tmp2)
        app2 = create_app(settings2, deepseek_client=fake_err, xianbao_client=None)
        with TestClient(app2) as client:
            r = self._post(client, {"title": "伊利 纯牛奶 250ml×24盒 39.9元", "summary": "好价", "price_raw": "39.9"})
            self.assertEqual(r.status_code, 200)
            ev = wait_event_done(settings2.db_path, r.json()["event_id"])
            self.assertEqual(ev["decision"], DECISION_SAMPLED)
            self.assertTrue(ev["reason"].startswith("llm_error"))

    def test_import_and_unpriceable_decisions_via_webhook(self) -> None:
        tmp = self.make_tempdir()
        non_import = make_analysis(
            category="进口-牙膏", brand="花王", series_or_product="牙膏", brand_tier="head",
            final_cash_price=19.9, rebate_value=0, rebate_desc="", unit_spec_value=120, unit_spec_unit="g",
            is_genuine_import=False, import_origin_evidence=None,
        )
        unpriceable = make_analysis(price_meaning="conditional_unclear", brand_tier="other")
        fake = FakeDeepSeek([non_import, unpriceable, make_analysis(is_target_deal=False)])
        settings = self._settings(tmp, dry_run=True)
        app = create_app(settings, deepseek_client=fake, xianbao_client=None)
        with TestClient(app) as client:
            r1 = self._post(client, {"title": "花王 牙膏 120g 19.9元", "summary": "好价", "price_raw": "19.9"})
            ev = wait_event_done(settings.db_path, r1.json()["event_id"])
            self.assertEqual(ev["decision"], DECISION_DROPPED_NON_IMPORT)
            self.assertIn("non_import", ev["reason"])
            self.assertIsNotNone(ev["llm_json"])
            r2 = self._post(client, {"title": "柴火大院 五常大米 5kg 45.96元", "summary": "凑单后价格待算", "price_raw": "45.96"})
            ev2 = wait_event_done(settings.db_path, r2.json()["event_id"])
            self.assertEqual(ev2["decision"], DECISION_DROPPED_UNPRICEABLE)
            self.assertIn("price_meaning_conditional", ev2["reason"])
            # Non-target without a new gate word still reaches the LLM target judgment.
            r3 = self._post(client, {"title": "某品牌 苏打饼干 100g 8元", "summary": "零食好价", "price_raw": "8"})
            ev3 = wait_event_done(settings.db_path, r3.json()["event_id"])
            self.assertEqual(ev3["decision"], DECISION_DROPPED_NON_TARGET)
            conn = connect(settings.db_path)
            try:
                self.assertEqual(conn.execute("SELECT COUNT(*) FROM price_history").fetchone()[0], 0)
                self.assertEqual(conn.execute("SELECT COUNT(*) FROM notify_queue").fetchone()[0], 0)
            finally:
                conn.close()


# ---------------------------------------------------------------------------
# Migration from old Phase 1.1 schema preserves data
# ---------------------------------------------------------------------------
class MigrationTests(TempDirMixin, unittest.TestCase):
    def test_old_schema_migrates_without_data_loss(self) -> None:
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
            INSERT INTO alert_dedup VALUES ('raw:abc', NULL, 1798437600);
            """
        )
        conn.commit()
        conn.close()

        init_db(db)
        conn = connect(db)
        try:
            tables = {str(r[0]) for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
            self.assertTrue({"dynamic_blocklist", "notify_queue", "llm_usage", "event_log", "price_history"}.issubset(tables))
            ev = conn.execute("SELECT * FROM event_log").fetchone()
            self.assertEqual(ev["raw_title"], "老数据")
            self.assertEqual(ev["decision"], "sampled")
            ev_cols = {str(r[1]) for r in conn.execute("PRAGMA table_info(event_log)")}
            self.assertTrue({"llm_model", "prompt_version", "calc_version"}.issubset(ev_cols))
            ph_cols = {str(r[1]) for r in conn.execute("PRAGMA table_info(price_history)")}
            self.assertTrue({"tissue_size", "tissue_layers", "is_genuine_import"}.issubset(ph_cols))
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM alert_dedup").fetchone()[0], 1)
            self.assertEqual(conn.execute("PRAGMA journal_mode").fetchone()[0].lower(), "wal")
        finally:
            conn.close()


if __name__ == "__main__":
    unittest.main()
