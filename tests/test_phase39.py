"""v1.1.6 regression tests: 10 new categories, brand expansion, processed-meat guard, dairy gate & reports."""
from __future__ import annotations

import shutil
import tempfile
import unittest
from contextlib import closing
from pathlib import Path

from app.adapters.xianbao import parse_xianbao_payload
from app.benchmark import (
    BenchmarkSnapshot,
    append_price_history_quote,
    build_benchmark_snapshot,
    classify_alert,
    cold_start_baseline_for,
    query_cohort_local_stats,
    query_local_stats,
)
from app.calculator import (
    CALC_VERSION,
    CONTROLLED_CATEGORIES,
    PROCESSED_MEAT_MARKER,
    PROCESSED_MEAT_RISK_FLAG,
    compute_price,
)
from app.cards import build_card_snapshot_data, render_card_caption
from app.config import DEFAULT_RULES_EXAMPLE, load_rules
from app.db import connect, create_purchase_from_snapshot, init_db
from app.llm_parser import PROMPT_VERSION, SYSTEM_PROMPT, LLMAnalysis
from app.models import RawDeal
from app.notifications import build_deal_card
from app.prefilter import evaluate, evaluate_gates
from app.reports import build_monthly_report, category_group, default_month

T0 = 1_800_000_000
BENCH_COLD = BenchmarkSnapshot(
    local_days=0, local_count=0, local_min_unit=None, local_avg_unit=None, cold_start=True
)


def _tempdir(testcase: unittest.TestCase) -> Path:
    path = Path(tempfile.mkdtemp(prefix="deal-monitor-p39-"))
    testcase.addCleanup(lambda: shutil.rmtree(path, True))
    return path


def _analysis_data(**overrides):
    data = {
        "is_target_deal": True,
        "category": "冻肉-鸡翅中鸡爪",
        "brand": "圣农",
        "series_or_product": "鸡翅中",
        "brand_tier": "head",
        "platform": "京东",
        "price_scope": "order_total",
        "price_already_after_rebate": False,
        "final_cash_price": 31.5,
        "rebate_scope": "none",
        "rebate_cash_value": 0,
        "rebate_points_text": None,
        "rebate_desc": "",
        "unit_spec_value": 1,
        "unit_spec_unit": "kg",
        "packs_per_item": 1,
        "buy_quantity": 1,
        "tissue_layers": None,
        "tissue_size": None,
        "is_genuine_import": False,
        "import_origin_evidence": None,
        "evidence_quotes": ["31.5元"],
        "uncertainties": [],
        "parse_confidence": "high",
        "region_restriction": None,
        "how_to_buy": "下单1件",
        "risk_flags": [],
    }
    data.update(overrides)
    return data


def _analysis(**overrides) -> LLMAnalysis:
    return LLMAnalysis.model_validate(_analysis_data(**overrides))


def _deal(**overrides) -> RawDeal:
    data = {
        "source": "xianbao_haodan",
        "title": "圣农 鸡翅中 1kg 31.5元",
        "summary": "下单1件实付31.5元",
        "price_raw": "31.5",
        "url": "https://www.smzdm.com/p/900000601/",
    }
    data.update(overrides)
    return RawDeal(**data)


def _calc(analysis, deal=None):
    deal = deal or _deal()
    calc = compute_price(analysis, title=deal.title, summary=deal.summary)
    return calc, deal


class NewCategoryRulesTests(unittest.TestCase):
    def test_rules_categories_brands_baselines_and_prompt(self):
        rules = load_rules(DEFAULT_RULES_EXAMPLE)
        self.assertEqual(len(CONTROLLED_CATEGORIES), 38)
        self.assertEqual(set(rules.controlled_categories), set(CONTROLLED_CATEGORIES))
        new_categories = {
            "冻肉-鸡翅中鸡爪": 16.00,
            "冻肉-鸡腿鸡胸翅根": 9.00,
            "半成品-炸鸡翅鸡块鸡米花": 13.50,
            "半成品-烤肠培根肉制品": 16.00,
            "冻肉-牛肉卷肥牛牛腩": 26.00,
            "冻肉-牛腱子": 28.00,
            "冻肉-羊肉卷羊排": 28.00,
            "乳品-常规纯牛奶": 7.50,
            "乳品-高端纯奶低温奶": 10.00,
            "乳品-酸奶": 6.50,
        }
        for cat, baseline in new_categories.items():
            self.assertIn(cat, CONTROLLED_CATEGORIES)
            self.assertIn(cat, rules.controlled_categories)
            self.assertEqual(rules.cold_start_baselines.get(cat), baseline)
        self.assertEqual(len(rules.cold_start_baselines), 38)
        self.assertEqual(cold_start_baseline_for("乳品-常规纯牛奶", "元/L", rules.cold_start_baselines), 7.50)
        self.assertEqual(cold_start_baseline_for("冻肉-牛腱子", "元/斤", rules.cold_start_baselines), 28.0)
        self.assertEqual(cold_start_baseline_for("乳品-酸奶", "元/500ml", rules.cold_start_baselines), 6.5)
        self.assertIsNone(cold_start_baseline_for("乳品-常规纯牛奶", "元/斤", rules.cold_start_baselines))

        for brand in (
            "圣农", "泰森", "正大", "凤祥", "优形", "春雪", "上鲜", "大成", "大希地",
            "科尔沁", "恒都", "皓月", "小肥羊", "草原宏宝", "伊赛", "大庄园", "西贝",
            "双汇", "美好", "尊乐", "本味鲜物", "东方甄选", "麦当劳", "肯德基自在厨房",
            "特仑苏", "伊利", "蒙牛", "光明", "三元", "君乐宝", "简爱", "卡士", "安慕希",
            "莫斯利安", "卫岗", "新希望", "认养一头牛", "欧亚", "天润", "花园", "德亚",
            "纽仕兰", "兰雀", "艾恩摩尔", "每日鲜语", "悦鲜活",
            "安井", "船歌鱼", "皇家小虎", "粮全其美", "龙凤", "缸鸭狗", "稻香村",
            "避风塘", "点都德", "巴比", "桃李", "盼盼", "曼可顿", "宾堡",
            "五得利", "新良", "河套", "金沙河", "陈克明", "香满园", "乔府大院", "裕道府",
            "太粮", "北大荒", "华润五丰", "多力", "长寿花", "西王", "鹰唛", "道道全",
            "刀唛", "厨邦", "东古", "加加", "恒顺", "水塔", "保宁", "宁化府", "紫林",
            "太太乐", "味事达",
        ):
            self.assertIn(brand, rules.brand_aliases, brand)
        # Correction: 五粱红 is the canonical rice brand; 五梁红 is only an alias.
        self.assertEqual(rules.brand_aliases.get("五粱红"), ["五粱红", "五梁红"])
        self.assertNotIn("五梁红", rules.brand_aliases)
        self.assertNotIn("金典", rules.brand_aliases.get("伊利", []))
        self.assertNotIn("金典", rules.brand_aliases)

        for paper in ("泉林本色", "斑布", "可心柔", "舒洁", "妮飘", "洁云", "维达", "洁柔", "清风", "心相印", "得宝"):
            self.assertIn(paper, rules.paper_allowed_brands)
        for wash in ("当妮", "兰诺", "Attack", "Frosch", "小林制药", "舒酸定", "Curaprox", "Boka"):
            self.assertIn(wash, rules.wash_import_brands)
        for term in ("含乳饮料", "乳酸菌饮料", "调制乳", "婴幼儿配方奶粉", "奶酪棒", "奶茶粉", "吸管杯", "奶瓶"):
            self.assertIn(term, rules.gate_blocklist)
        for term in ("鸡翅", "鸡爪", "鸡腿", "鸡胸", "炸鸡", "鸡米花", "烤肠", "培根", "肥牛", "牛腩", "牛排", "牛腱子", "羊肉卷", "羊排", "鲜牛奶", "低温奶"):
            self.assertIn(term, rules.whitelist)

        self.assertNotEqual(PROMPT_VERSION, "p2.1-llm-20261229-1")
        self.assertTrue(PROMPT_VERSION.startswith("p2.1-llm-"))
        self.assertNotEqual(CALC_VERSION, "p2.1-calc-1")
        for cat in new_categories:
            self.assertIn(cat, SYSTEM_PROMPT)
        self.assertIn("调理拼接肉", SYSTEM_PROMPT)
        self.assertIn("五粱红", SYSTEM_PROMPT)
        for brand_hint in ("圣农", "泰森", "恒都", "君乐宝", "简爱", "德亚"):
            self.assertIn(brand_hint, SYSTEM_PROMPT)


class FrozenMeatCalculationTests(unittest.TestCase):
    def test_seven_frozen_and_semi_categories_calc_and_cold_baseline(self):
        rules = load_rules(DEFAULT_RULES_EXAMPLE)
        cases = [
            ("冻肉-鸡翅中鸡爪", "圣农", "鸡翅中", 31.5, 15.75, 16.00),
            ("冻肉-鸡腿鸡胸翅根", "泰森", "鸡腿", 16.0, 8.0, 9.00),
            ("半成品-炸鸡翅鸡块鸡米花", "正大", "鸡米花", 25.0, 12.5, 13.50),
            ("半成品-烤肠培根肉制品", "双汇", "烤肠", 30.0, 15.0, 16.00),
            ("冻肉-牛肉卷肥牛牛腩", "恒都", "原切肥牛卷", 50.0, 25.0, 26.00),
            ("冻肉-牛腱子", "恒都", "原切牛腱子", 55.0, 27.5, 28.00),
            ("冻肉-羊肉卷羊排", "小肥羊", "原切羊肉卷", 55.0, 27.5, 28.00),
        ]
        for cat, brand, series, price, expected, baseline in cases:
            with self.subTest(category=cat):
                analysis = _analysis(
                    category=cat, brand=brand, series_or_product=series,
                    final_cash_price=price, unit_spec_value=1, unit_spec_unit="kg",
                    packs_per_item=1, buy_quantity=1, evidence_quotes=[f"{price}元"],
                )
                deal = _deal(title=f"{brand} {series} 1kg {price}元", summary=f"实付{price}元", price_raw=str(price))
                calc, _ = _calc(analysis, deal)
                self.assertTrue(calc.ok, calc.invalid_reason)
                self.assertEqual(calc.standard_unit_label, "元/斤")
                self.assertAlmostEqual(calc.effective_unit_price, expected, places=4)
                self.assertEqual(calc.range_key, cat)
                self.assertNotIn(PROCESSED_MEAT_RISK_FLAG, calc.risk_flags)
                cls = classify_alert(
                    calc=calc, benchmark=BENCH_COLD, analysis=analysis, history_low="",
                    cold_start_baselines=rules.cold_start_baselines,
                )
                self.assertEqual(cls.tier, "normal")
                self.assertEqual(cls.reasons, ["cold_start_baseline"])
                self.assertFalse(cls.new_low)
                self.assertEqual(cls.cold_baseline_unit, baseline)
                card, _ = build_deal_card(
                    tier=cls.tier, calc=calc, analysis=analysis, benchmark=BENCH_COLD,
                    deal=deal, history_low="", classification=cls,
                )
                self.assertIn(f"冷启动参考：低于品类常识好价线 ¥{baseline:.2f}/斤", card)
                self.assertNotIn("破底漏价", card)
                self.assertNotIn("调理拼接肉", card)

    def test_frozen_ranges_and_grams_conversion(self):
        # 500g packs convert to 元/斤; 2kg = 4斤.
        analysis = _analysis(
            category="冻肉-鸡腿鸡胸翅根", brand="圣农", series_or_product="鸡胸肉",
            final_cash_price=24.0, unit_spec_value=500, unit_spec_unit="g",
            packs_per_item=4, buy_quantity=1, evidence_quotes=["24元"],
        )
        deal = _deal(title="圣农 鸡胸肉 500g×4 24元", summary="实付24元", price_raw="24")
        calc, _ = _calc(analysis, deal)
        self.assertTrue(calc.ok, calc.invalid_reason)
        self.assertEqual(calc.standard_unit_label, "元/斤")
        self.assertAlmostEqual(calc.total_standard_units, 4.0)
        self.assertAlmostEqual(calc.effective_unit_price, 6.0)
        # v1.1.13: lower bounds lowered to 0.5元/斤 -> 5元/1kg (2.5元/斤) now passes.
        low_ok = _analysis(
            category="冻肉-鸡腿鸡胸翅根", brand="圣农", series_or_product="鸡腿",
            final_cash_price=5.0, unit_spec_value=1, unit_spec_unit="kg",
            evidence_quotes=["5元"],
        )
        calc_low_ok, _ = _calc(low_ok, _deal(title="圣农 鸡腿 1kg 5元", price_raw="5"))
        self.assertTrue(calc_low_ok.ok, calc_low_ok.invalid_reason)
        self.assertAlmostEqual(calc_low_ok.effective_unit_price, 2.5, places=4)
        # New lower-bound negative: 0.60元/1kg -> 0.30元/斤 (< 0.5) still rejected.
        low = _analysis(
            category="冻肉-鸡腿鸡胸翅根", brand="圣农", series_or_product="鸡腿",
            final_cash_price=0.6, unit_spec_value=1, unit_spec_unit="kg",
            evidence_quotes=["0.6元"],
        )
        calc_low, _ = _calc(low, _deal(title="圣农 鸡腿 1kg 0.6元", price_raw="0.6"))
        self.assertFalse(calc_low.ok)
        self.assertEqual(calc_low.invalid_reason, "out_of_range")
        self.assertEqual(calc_low.out_of_range_side, "below_low")
        self.assertAlmostEqual(calc_low.computed_unit_price, 0.3, places=4)
        # Above upper sanity bound for wings (80元/斤) rejected.
        high = _analysis(
            category="冻肉-鸡翅中鸡爪", brand="圣农", series_or_product="鸡翅中",
            final_cash_price=170.0, unit_spec_value=1, unit_spec_unit="kg",
            evidence_quotes=["170元"],
        )
        calc_high, _ = _calc(high, _deal(title="圣农 鸡翅中 1kg 170元", price_raw="170"))
        self.assertFalse(calc_high.ok)
        self.assertEqual(calc_high.invalid_reason, "out_of_range")


class ProcessedMeatGuardTests(unittest.TestCase):
    def test_processed_meat_flag_warning_and_negative_checks(self):
        rules = load_rules(DEFAULT_RULES_EXAMPLE)
        cases = [
            ("冻肉-牛肉卷肥牛牛腩", "恒都", "调理牛排", 40.0, "恒都 调理牛排 1kg 40元"),
            ("冻肉-牛腱子", "恒都", "拼接牛腱子", 46.0, "恒都 拼接牛腱子 1kg 46元"),
            ("冻肉-羊肉卷羊排", "小肥羊", "合成羊肉卷", 40.0, "小肥羊 合成羊肉卷 1kg 40元"),
        ]
        for cat, brand, series, price, title in cases:
            with self.subTest(title=title):
                analysis = _analysis(
                    category=cat, brand=brand, series_or_product=series,
                    final_cash_price=price, unit_spec_value=1, unit_spec_unit="kg",
                    evidence_quotes=[f"{price}元"],
                )
                deal = _deal(title=title, summary=f"实付{price}元", price_raw=str(price))
                calc, _ = _calc(analysis, deal)
                self.assertTrue(calc.ok, calc.invalid_reason)
                self.assertIn(PROCESSED_MEAT_RISK_FLAG, calc.risk_flags)
                self.assertIn(PROCESSED_MEAT_RISK_FLAG, calc.warnings)
                self.assertTrue(calc.product_key.endswith(PROCESSED_MEAT_MARKER))
                cls = classify_alert(
                    calc=calc, benchmark=BENCH_COLD, analysis=analysis, history_low="",
                    cold_start_baselines=rules.cold_start_baselines,
                )
                # v1.1.8: processed meat without a dedicated `<cat>|调理拼接肉` baseline
                # must not fall back to the generic original-cut cold-start line.
                self.assertIsNone(cls.tier)
                card, _ = build_deal_card(
                    tier="normal", calc=calc, analysis=analysis, benchmark=BENCH_COLD,
                    deal=deal, history_low="", classification=cls,
                )
                self.assertIn("调理拼接肉", card)
                self.assertIn("非原切", card)
                snap = build_card_snapshot_data(
                    card_id="c1", event_id=1, chat_id=42, deal=deal, analysis=analysis,
                    calc=calc, benchmark=BENCH_COLD, classification=cls, tier="normal", now=T0,
                )
                self.assertIn(PROCESSED_MEAT_RISK_FLAG, snap["risk_flags_json"])
                caption = render_card_caption(snap)
                self.assertIn("调理拼接肉", caption)
                self.assertIn("非原切", caption)
        # Explicit risk_flags from LLM triggers even if title has no marker.
        llm_flagged = _analysis(
            category="冻肉-牛肉卷肥牛牛腩", brand="恒都", series_or_product="牛排",
            final_cash_price=50.0, unit_spec_value=1, unit_spec_unit="kg",
            evidence_quotes=["50元"], risk_flags=["调理拼接肉"],
        )
        calc_flagged, _ = _calc(llm_flagged, _deal(title="恒都 牛排 1kg 50元", price_raw="50"))
        self.assertIn(PROCESSED_MEAT_RISK_FLAG, calc_flagged.risk_flags)
        # Original cut and negated label stay clean.
        for title, series in [("恒都 原切肥牛卷 1kg 50元", "原切肥牛卷"), ("小肥羊 原切羊排 1kg 50元", "原切羊排"), ("恒都 非调理原切牛排 1kg 50元", "原切牛排")]:
            cat = "冻肉-牛肉卷肥牛牛腩" if "牛" in title else "冻肉-羊肉卷羊排"
            analysis = _analysis(
                category=cat, brand="恒都", series_or_product=series,
                final_cash_price=50.0, unit_spec_value=1, unit_spec_unit="kg",
                evidence_quotes=["50元"],
            )
            calc, _ = _calc(analysis, _deal(title=title, price_raw="50"))
            self.assertTrue(calc.ok, calc.invalid_reason)
            self.assertNotIn(PROCESSED_MEAT_RISK_FLAG, calc.risk_flags)
            self.assertNotIn(PROCESSED_MEAT_MARKER, calc.product_key)

    def test_processed_and_original_strict_baseline_are_isolated(self):
        db = str(_tempdir(self) / "meat.db")
        init_db(db)
        day_start = 1_800_000_000 - (1_800_000_000 % 86400)
        # Align to Beijing day start using benchmark helper.
        from app.benchmark import beijing_day_bounds
        day_start, _ = beijing_day_bounds(T0)
        orig = _analysis(
            category="冻肉-牛肉卷肥牛牛腩", brand="恒都", series_or_product="肥牛卷",
            final_cash_price=50.0, unit_spec_value=1, unit_spec_unit="kg", evidence_quotes=["50元"],
        )
        orig_deal = _deal(title="恒都 原切肥牛卷 1kg 50元", summary="实付50元", price_raw="50")
        orig_calc = compute_price(orig, title=orig_deal.title, summary=orig_deal.summary)
        for offset in (1, 2, 3):
            append_price_history_quote(
                db, calc=orig_calc, analysis=orig, deal=orig_deal,
                now=day_start - offset * 86400 + 3600,
            )
        proc = _analysis(
            category="冻肉-牛肉卷肥牛牛腩", brand="恒都", series_or_product="肥牛卷",
            final_cash_price=36.0, unit_spec_value=1, unit_spec_unit="kg",
            evidence_quotes=["36元"],
        )
        proc_deal = _deal(title="恒都 调理肥牛卷 1kg 36元", summary="实付36元", price_raw="36")
        proc_calc = compute_price(proc, title=proc_deal.title, summary=proc_deal.summary)
        self.assertIn(PROCESSED_MEAT_RISK_FLAG, proc_calc.risk_flags)
        append_price_history_quote(
            db, calc=proc_calc, analysis=proc, deal=proc_deal, now=day_start - 86400 + 3600
        )
        rows = []
        with closing(connect(db)) as conn:
            rows = [dict(r) for r in conn.execute("SELECT * FROM price_history ORDER BY id")]
        self.assertEqual(len(rows), 4)
        self.assertTrue(any(PROCESSED_MEAT_MARKER in str(r["product_key"]) for r in rows))
        # Original cut sees only its own 3 days at median 25, never the cheap processed quote.
        local_orig = query_local_stats(db, calc=orig_calc, now=T0 + 3600)
        self.assertEqual(local_orig.days, 3)
        self.assertAlmostEqual(local_orig.median_unit, 25.0)
        self.assertAlmostEqual(local_orig.min_unit, 25.0)
        # Processed sees only its own 1 day at 18.
        local_proc = query_local_stats(db, calc=proc_calc, now=T0 + 3600)
        self.assertEqual(local_proc.days, 1)
        self.assertAlmostEqual(local_proc.median_unit, 18.0)
        # Layer-2 cohort is also isolated by processed marker.
        cohort_orig = query_cohort_local_stats(db, calc=orig_calc, now=T0 + 3600)
        self.assertEqual(cohort_orig.days, 3)
        self.assertAlmostEqual(cohort_orig.median_unit, 25.0)
        cohort_proc = query_cohort_local_stats(db, calc=proc_calc, now=T0 + 3600)
        self.assertEqual(cohort_proc.days, 1)
        self.assertAlmostEqual(cohort_proc.median_unit, 18.0)
        # Snapshot risk flags persist and purchase reference product_key is isolated.
        snap = build_card_snapshot_data(
            card_id="p1", event_id=1, chat_id=42, deal=proc_deal, analysis=proc,
            calc=proc_calc, benchmark=BENCH_COLD, tier="normal", now=T0,
        )
        pid, created = create_purchase_from_snapshot(db, snap, chat_id=42, now=T0)
        self.assertTrue(created)
        with closing(connect(db)) as conn:
            purchase = dict(conn.execute("SELECT * FROM purchase_history WHERE id = ?", (pid,)).fetchone())
        self.assertIn(PROCESSED_MEAT_MARKER, purchase["product_key"])
        self.assertEqual(purchase["reference_sample_days"], 1)  # processed sees only its own 1 day, never original 3 days


class DairyCalculationAndGateTests(unittest.TestCase):
    def test_pure_milk_high_end_and_yogurt_units_cold_baseline_and_ranges(self):
        rules = load_rules(DEFAULT_RULES_EXAMPLE)
        cases = [
            ("乳品-常规纯牛奶", "伊利", "纯牛奶", 39.9, 250, "ml", 24, 1, "元/L", 6.0, 6.65, 7.50, "L"),
            ("乳品-高端纯奶低温奶", "蒙牛", "特仑苏", 28.5, 250, "ml", 12, 1, "元/L", 3.0, 9.5, 10.00, "L"),
            ("乳品-酸奶", "君乐宝", "酸奶", 12.0, 100, "g", 10, 1, "元/斤", 2.0, 6.0, 6.50, "斤"),
            ("乳品-酸奶", "简爱", "酸奶", 11.0, 500, "ml", 2, 1, "元/500ml", 2.0, 5.5, 6.50, "500ml"),
        ]
        for cat, brand, series, price, unitv, unit, packs, buy, label, total_units, eff, baseline, suffix in cases:
            with self.subTest(cat=cat, label=label):
                analysis = _analysis(
                    category=cat, brand=brand, series_or_product=series,
                    final_cash_price=price, unit_spec_value=unitv, unit_spec_unit=unit,
                    packs_per_item=packs, buy_quantity=buy, evidence_quotes=[f"{price}元"],
                )
                title = f"{brand} {series} {unitv}{unit}×{packs} {price}元"
                deal = _deal(title=title, summary=f"实付{price}元", price_raw=str(price))
                calc, _ = _calc(analysis, deal)
                self.assertTrue(calc.ok, calc.invalid_reason)
                self.assertEqual(calc.standard_unit_label, label)
                self.assertAlmostEqual(calc.total_standard_units, total_units, places=4)
                self.assertAlmostEqual(calc.effective_unit_price, eff, places=4)
                self.assertEqual(calc.range_key, cat)
                cls = classify_alert(
                    calc=calc, benchmark=BENCH_COLD, analysis=analysis, history_low="",
                    cold_start_baselines=rules.cold_start_baselines,
                )
                self.assertEqual(cls.tier, "normal")
                self.assertEqual(cls.reasons, ["cold_start_baseline"])
                self.assertFalse(cls.new_low)
                self.assertEqual(cls.cold_baseline_unit, baseline)
                card, _ = build_deal_card(
                    tier=cls.tier, calc=calc, analysis=analysis, benchmark=BENCH_COLD,
                    deal=deal, history_low="", classification=cls,
                )
                self.assertIn(f"冷启动参考：低于品类常识好价线 ¥{baseline:.2f}/{suffix}", card)

        # v1.1.13: lower bound 0.5元/L -> 9元/(250ml×24盒)=1.5元/L now passes.
        low_ok = _analysis(
            category="乳品-常规纯牛奶", brand="伊利", series_or_product="纯牛奶",
            final_cash_price=9.0, unit_spec_value=250, unit_spec_unit="ml",
            packs_per_item=24, buy_quantity=1, evidence_quotes=["9元"],
        )
        calc_low_ok, _ = _calc(low_ok, _deal(title="伊利 纯牛奶 250ml×24盒 9元", price_raw="9"))
        self.assertTrue(calc_low_ok.ok, calc_low_ok.invalid_reason)
        self.assertAlmostEqual(calc_low_ok.effective_unit_price, 1.5, places=4)
        # New lower-bound negative: 2.40元/6L -> 0.40元/L (< 0.5) rejected.
        low = _analysis(
            category="乳品-常规纯牛奶", brand="伊利", series_or_product="纯牛奶",
            final_cash_price=2.4, unit_spec_value=6, unit_spec_unit="L",
            packs_per_item=1, buy_quantity=1, evidence_quotes=["2.4元"],
        )
        calc_low, _ = _calc(low, _deal(title="伊利 纯牛奶 6L 2.4元", price_raw="2.4"))
        self.assertFalse(calc_low.ok)
        self.assertEqual(calc_low.invalid_reason, "out_of_range")
        self.assertEqual(calc_low.out_of_range_side, "below_low")
        self.assertAlmostEqual(calc_low.computed_unit_price, 0.4, places=4)
        high = _analysis(
            category="乳品-常规纯牛奶", brand="伊利", series_or_product="纯牛奶",
            final_cash_price=240.0, unit_spec_value=250, unit_spec_unit="ml",
            packs_per_item=24, buy_quantity=1, evidence_quotes=["240元"],
        )
        calc_high, _ = _calc(high, _deal(title="伊利 纯牛奶 250ml×24盒 240元", price_raw="240"))
        self.assertFalse(calc_high.ok)
        self.assertEqual(calc_high.invalid_reason, "out_of_range")

    def test_non_target_dairy_gate_and_negation(self):
        rules = load_rules(DEFAULT_RULES_EXAMPLE)
        blocked_titles = [
            "伊利 含乳饮料 250ml×24盒 29.9元",
            "某品牌 乳酸菌饮料 12瓶 39元",
            "伊利 调制乳 250ml 18元",
            "某 婴幼儿配方奶粉 800g 200元",
            "某 奶粉 800g 150元",
            "某 奶酪棒 500g 20元",
            "儿童 奶茶粉 500g 15元",
            "某 吸管杯 300ml 9.9元",
            "某 奶瓶 240ml 19元",
        ]
        for title in blocked_titles:
            gate = evaluate_gates(RawDeal(title=title, price_raw="20"), rules)
            self.assertIsNotNone(gate, title)
        for title in [
            "伊利 纯牛奶 250ml×24盒 39.9元",
            "光明 鲜牛奶 1L 15元",
            "君乐宝 低温酸奶 100g×10 25元",
            "伊利 非含乳饮料 250ml 29.9元",
            "非婴幼儿配方奶粉 800g 200元",
            "非配方奶粉 800g 200元",
        ]:
            self.assertIsNone(evaluate_gates(RawDeal(title=title, price_raw="20"), rules), title)
        # A negation-like word inside another descriptor must NOT bypass the dairy gate.
        for title in ["无糖 含乳饮料 250ml 29.9元", "0蔗糖 乳酸菌饮料 12瓶 39元"]:
            self.assertIsNotNone(evaluate_gates(RawDeal(title=title, price_raw="20"), rules), title)


class BrandGateTests(unittest.TestCase):
    def test_paper_new_domestic_and_import_brand_gates_and_five_liang_red(self):
        rules = load_rules(DEFAULT_RULES_EXAMPLE)
        for title in [
            "泉林本色 抽纸 3层100抽×24包 29.9元",
            "斑布 抽纸 3层100抽×18包 24.9元",
            "舒洁 抽纸 3层100抽×24包 32.9元",
        ]:
            self.assertIsNone(evaluate_gates(RawDeal(title=title, price_raw="29.9"), rules), title)
        for brand, title in [
            ("五粱红", "五粱红 东北大米 5kg 39.9元"),
            ("五粱红", "五梁红 东北大米 5kg 39.9元"),
            ("圣农", "圣农 鸡翅中 1kg 31.5元"),
            ("泰森", "泰森 鸡腿 1kg 19.9元"),
            ("安井", "安井 鸡米花 1kg 24.9元"),
        ]:
            deal = RawDeal(title=title, price_raw="29.9")
            self.assertIsNone(evaluate_gates(deal, rules), title)
            self.assertIn(brand, evaluate(deal, rules).brand_hits, title)
        # 福临门 金典 rice must not be tagged as 伊利 (and 金典 is not a global alias).
        rice = RawDeal(title="福临门金典东北长粒香米 5kg 28.4元", price_raw="28.4")
        hits = evaluate(rice, rules).brand_hits
        self.assertIn("福临门", hits)
        self.assertNotIn("伊利", hits)
        self.assertNotIn("金典", hits)

    def test_import_wash_gateway_accepts_new_whitelist_brands(self):
        rules = load_rules(DEFAULT_RULES_EXAMPLE)
        titles = [
            "当妮 洗衣液 1L 39元",
            "兰诺 洗衣液 1L 45元",
            "Attack 洗衣液 1L 35元",
            "Frosch 洗衣液 1L 39元",
            "小林制药 牙膏 100g 29元",
            "舒酸定 牙膏 100g 39元",
            "Curaprox 牙膏 100g 59元",
            "Boka 牙膏 100g 49元",
        ]
        for title in titles:
            self.assertIsNone(evaluate_gates(RawDeal(title=title, price_raw="39"), rules), title)
        self.assertIsNotNone(
            evaluate_gates(RawDeal(title="奥妙 洗衣液 1kg 29元", price_raw="29"), rules)
        )


class ReportGroupingTests(unittest.TestCase):
    def test_monthly_report_includes_fresh_frozen_and_dairy_groups(self):
        self.assertEqual(category_group("冻肉-鸡翅中鸡爪"), "生鲜冻肉")
        self.assertEqual(category_group("半成品-炸鸡翅鸡块鸡米花"), "生鲜冻肉")
        self.assertEqual(category_group("乳品-常规纯牛奶"), "乳品")
        self.assertEqual(category_group("乳品-酸奶"), "乳品")
        db = str(_tempdir(self) / "report.db")
        init_db(db)
        items = [
            ("冻肉-鸡翅中鸡爪", "圣农", "鸡翅中", 31.5, 1, "kg"),
            ("半成品-炸鸡翅鸡块鸡米花", "正大", "鸡米花", 24.0, 1, "kg"),
            ("乳品-常规纯牛奶", "伊利", "纯牛奶", 39.9, 250, "ml"),
        ]
        for idx, (cat, brand, series, price, unitv, unit) in enumerate(items, start=1):
            packs = 24 if cat == "乳品-常规纯牛奶" else 1
            analysis = _analysis(
                category=cat, brand=brand, series_or_product=series,
                final_cash_price=price, unit_spec_value=unitv, unit_spec_unit=unit,
                packs_per_item=packs, buy_quantity=1, evidence_quotes=[f"{price}元"],
            )
            deal = _deal(title=f"{brand} {series} {price}元", summary=f"实付{price}元", price_raw=str(price))
            calc, _ = _calc(analysis, deal)
            snap = build_card_snapshot_data(
                card_id=f"r{idx}", event_id=idx, chat_id=42, deal=deal, analysis=analysis,
                calc=calc, benchmark=BENCH_COLD, tier="normal", now=T0,
            )
            create_purchase_from_snapshot(db, snap, chat_id=42, now=T0 + idx)
        year, month = default_month(T0)
        report = build_monthly_report(db, year, month, now=T0 + 3600)
        groups = {g["name"]: g for g in report["groups"]}
        self.assertEqual(
            set(groups),
            {"早餐面点", "生鲜冻肉", "乳品", "柴米油盐", "日用纸品", "进口洗护", "其他"},
        )
        self.assertEqual(groups["生鲜冻肉"]["count"], 2)
        self.assertEqual(groups["生鲜冻肉"]["cash_cents"], 3150 + 2400)
        self.assertEqual(groups["乳品"]["count"], 1)
        self.assertEqual(groups["乳品"]["cash_cents"], 3990)
        self.assertEqual(groups["其他"]["count"], 0)


if __name__ == "__main__":
    unittest.main()
