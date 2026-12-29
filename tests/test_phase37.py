"""v1.1.4 regression tests: 3-layer price comparison, cold-start baselines and prompt confidence."""
from __future__ import annotations

import shutil
import tempfile
import unittest
from contextlib import closing
from pathlib import Path

from app.benchmark import (
    BenchmarkSnapshot,
    append_price_history_quote,
    beijing_day_bounds,
    build_benchmark_snapshot,
    classify_alert,
    cold_start_baseline_for,
    query_cohort_local_stats,
    query_local_stats,
)
from app.calculator import compute_price
from app.cards import build_card_snapshot_data, render_card_caption, render_card_plain
from app.config import DEFAULT_RULES_EXAMPLE, RuleSet, load_rules
from app.db import DECISION_ANALYZED, connect, init_db
from app.llm_parser import PROMPT_VERSION, SYSTEM_PROMPT, LLMAnalysis
from app.models import RawDeal
from app.notifications import build_deal_card
from app.pipeline import evaluate_analysis

T0 = 1_800_000_000
DAY_START, _ = beijing_day_bounds(T0)
NOW = DAY_START + 3600

EXPECTED_BASELINES = {
    "米-南方丝苗油粘米": 2.30,
    "米-常规东北米": 2.50,
    "米-五常稻花香": 4.20,
    "面粉-家用面粉": 2.20,
    "油-压榨花生油": 18.50,
    "油-玉米葵花籽油": 9.50,
    "油-大豆菜籽油": 7.50,
    "油-特级初榨橄榄油": 42.00,
    "调味-零添加特级酱油": 7.50,
    "调味-常规生抽老抽": 4.20,
    "调味-陈醋香醋": 4.50,
    "调味-蚝油": 4.80,
    "面点-常规猪肉水饺馄饨": 9.50,
    "面点-虾仁牛肉水饺馄饨": 16.00,
    "面点-广式茶点包点": 10.50,
    "面点-常规包子馒头花卷": 6.50,
    "面点-手抓饼葱油饼烧麦": 8.50,
    "面点-汤圆年糕": 7.00,
    "烘焙-短保吐司面包": 8.00,
    "纸品-卷纸": 5.20,
    "纸品-抽纸常规3层": 1.30,
    "纸品-抽纸加厚4层乳霜": 1.70,
    "纸品-湿厕纸": 7.50,
    "纸品-棉柔巾洗脸巾": 6.50,
    "纸品-厨房用纸": 2.50,
    "进口-洗衣液": 16.00,
    "进口-洗衣凝珠": 0.75,
    "进口-牙膏": 14.00,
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


def _tempdir(testcase: unittest.TestCase) -> Path:
    path = Path(tempfile.mkdtemp(prefix="deal-monitor-p37-"))
    testcase.addCleanup(lambda: shutil.rmtree(path, True))
    return path


def _analysis_data(**overrides):
    data = {
        "is_target_deal": True,
        "category": "面点-常规猪肉水饺馄饨",
        "brand": "三全",
        "series_or_product": "猪肉水饺",
        "brand_tier": "head",
        "platform": "京东",
        "price_scope": "order_total",
        "price_already_after_rebate": False,
        "final_cash_price": 10.0,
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
        "evidence_quotes": ["10元"],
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
        "title": "三全 猪肉水饺 500g 10元",
        "summary": "下单1件实付10元",
        "url": "https://example.com/deal/1",
        "history_low": "",
    }
    data.update(overrides)
    return RawDeal(**data)


def _calc(analysis, deal):
    calc = compute_price(analysis, title=deal.title, summary=deal.summary)
    assert calc.ok, (calc.invalid_reason, calc.detail)
    return calc


def _paper_analysis(*, brand="维达", category="纸品-抽纸常规3层", size=None, layers=3, price=25.0, unit=100, packs=1):
    return _analysis(
        category=category,
        brand=brand,
        series_or_product="抽纸",
        brand_tier="head",
        final_cash_price=price,
        unit_spec_value=unit,
        unit_spec_unit="抽",
        packs_per_item=packs,
        buy_quantity=1,
        tissue_layers=layers,
        tissue_size=size,
        evidence_quotes=[f"{price}元"],
    )


def _paper_deal(title="维达 抽纸 100抽 25元", summary="实付25元"):
    return _deal(title=title, summary=summary)


class ColdStartBaselineConfigTests(unittest.TestCase):
    def test_rules_example_has_all_28_baselines_and_clean_parse(self):
        rules = load_rules(DEFAULT_RULES_EXAMPLE)
        self.assertEqual(rules.cold_start_baselines, EXPECTED_BASELINES)
        self.assertEqual(len(rules.cold_start_baselines), 38)
        # Existing rules are preserved untouched.
        self.assertIn("新人专享", rules.hard_blacklist)
        self.assertIn("洗衣液", rules.wash_keywords)
        self.assertEqual(RuleSet().cold_start_baselines, {})

    def test_baseline_lookup_units_and_laundry_per_jin_mapping(self):
        self.assertEqual(cold_start_baseline_for("进口-洗衣液", "元/L", EXPECTED_BASELINES), 16.0)
        self.assertAlmostEqual(cold_start_baseline_for("进口-洗衣液", "元/斤", EXPECTED_BASELINES), 8.0)
        self.assertIsNone(cold_start_baseline_for("进口-洗衣液", "元/颗", EXPECTED_BASELINES))
        self.assertIsNone(cold_start_baseline_for("米-南方丝苗油粘米", "元/L", EXPECTED_BASELINES))
        self.assertEqual(cold_start_baseline_for("进口-牙膏", "元/100ml", EXPECTED_BASELINES), 14.0)
        # Explicit per-unit override wins.
        self.assertEqual(
            cold_start_baseline_for("进口-洗衣液", "元/斤", {"进口-洗衣液": 16.0, "进口-洗衣液|元/斤": 7.5}),
            7.5,
        )


class ThreeLayerComparisonTests(unittest.TestCase):
    def test_layer2_same_category_head_cohort_triggers_normal_not_new_low(self):
        db = str(_tempdir(self) / "cohort.db")
        init_db(db)
        hist_analysis = _analysis(brand="思念", final_cash_price=10.0, evidence_quotes=["10元"])
        hist_deal = _deal(title="思念 猪肉水饺 500g 10元", summary="实付10元")
        hist_calc = _calc(hist_analysis, hist_deal)
        self.assertAlmostEqual(hist_calc.effective_unit_price, 10.0)
        for offset in (1, 2, 3):
            append_price_history_quote(
                db, calc=hist_calc, analysis=hist_analysis, deal=hist_deal,
                now=DAY_START - offset * 86400 + 3600,
            )
        cur_analysis = _analysis(brand="三全", final_cash_price=8.0, evidence_quotes=["8元"])
        cur_deal = _deal(title="三全 猪肉水饺 500g 8元", summary="实付8元")
        cur_calc = _calc(cur_analysis, cur_deal)
        local = query_local_stats(db, calc=cur_calc, now=NOW)
        cohort = query_cohort_local_stats(db, calc=cur_calc, now=NOW)
        self.assertEqual(local.days, 0)
        self.assertEqual(cohort.days, 3)
        self.assertAlmostEqual(cohort.median_unit, 10.0)
        benchmark = build_benchmark_snapshot(local, calc=cur_calc, xianbao=None, cohort_stats=cohort)
        self.assertEqual(benchmark.cohort_days, 3)
        self.assertAlmostEqual(benchmark.cohort_median_unit, 10.0)
        self.assertFalse(benchmark.cold_start)
        cls = classify_alert(
            calc=cur_calc, benchmark=benchmark, analysis=cur_analysis, history_low="",
            cold_start_baselines=EXPECTED_BASELINES,
        )
        self.assertEqual(cls.tier, "normal")
        self.assertIn("below_cohort_median_15", cls.reasons)
        self.assertFalse(cls.new_low)
        self.assertEqual(cls.comparison_source, "local_cohort")
        self.assertEqual(cls.cohort_days, 3)
        self.assertAlmostEqual(cls.cohort_median_unit, 10.0)
        card, _ = build_deal_card(
            tier=cls.tier, calc=cur_calc, analysis=cur_analysis, benchmark=benchmark,
            deal=cur_deal, history_low="", classification=cls,
        )
        self.assertIn("🟢 <b>常规好价", card)
        self.assertIn("同类参考：同品类近90天有3天报价，中位数 ¥10.00", card)
        self.assertNotIn("破底漏价", card)
        self.assertNotIn("新低", card)

    def test_layer2_requires_head_brand_and_15_percent_drop(self):
        db = str(_tempdir(self) / "cohort2.db")
        init_db(db)
        hist_analysis = _analysis(brand="思念", final_cash_price=10.0, evidence_quotes=["10元"])
        hist_deal = _deal(title="思念 猪肉水饺 500g 10元", summary="实付10元")
        hist_calc = _calc(hist_analysis, hist_deal)
        for offset in (1, 2, 3):
            append_price_history_quote(
                db, calc=hist_calc, analysis=hist_analysis, deal=hist_deal,
                now=DAY_START - offset * 86400 + 3600,
            )
        cur_analysis = _analysis(brand="三全", final_cash_price=8.6, evidence_quotes=["8.6元"])
        cur_deal = _deal(title="三全 猪肉水饺 500g 8.6元", summary="实付8.6元")
        cur_calc = _calc(cur_analysis, cur_deal)
        local = query_local_stats(db, calc=cur_calc, now=NOW)
        cohort = query_cohort_local_stats(db, calc=cur_calc, now=NOW)
        benchmark = build_benchmark_snapshot(local, calc=cur_calc, xianbao=None, cohort_stats=cohort)
        # 8.6 is only 14% below 10.0 (<15%) -> no layer 2; layer 3 stays disabled because cohort has 3 days.
        cls = classify_alert(
            calc=cur_calc, benchmark=benchmark, analysis=cur_analysis, history_low="",
            cold_start_baselines={"面点-常规猪肉水饺馄饨": 20.0},
        )
        self.assertIsNone(cls.tier)
        self.assertIsNone(cls.cold_baseline_unit)
        # Non-head brand can never use layer 2 (nor layer 3 baseline).
        non_head = _analysis(brand="三全", brand_tier="other", final_cash_price=8.0, evidence_quotes=["8元"])
        non_head_deal = _deal(title="三全 猪肉水饺 500g 8元", summary="实付8元")
        non_head_calc = _calc(non_head, non_head_deal)
        local2 = query_local_stats(db, calc=non_head_calc, now=NOW)
        bench2 = build_benchmark_snapshot(local2, calc=non_head_calc, xianbao=None, cohort_stats=cohort)
        cls2 = classify_alert(
            calc=non_head_calc, benchmark=bench2, analysis=non_head, history_low="",
            cold_start_baselines=EXPECTED_BASELINES,
        )
        self.assertIsNone(cls2.tier)

    def test_exact_local_3_days_retires_both_layer2_and_layer3(self):
        db = str(_tempdir(self) / "exact.db")
        init_db(db)
        hist_analysis = _analysis(brand="三全", final_cash_price=10.0, evidence_quotes=["10元"])
        hist_deal = _deal(title="三全 猪肉水饺 500g 10元", summary="实付10元")
        hist_calc = _calc(hist_analysis, hist_deal)
        for offset in (1, 2, 3):
            append_price_history_quote(
                db, calc=hist_calc, analysis=hist_analysis, deal=hist_deal,
                now=DAY_START - offset * 86400 + 3600,
            )
        cur_analysis = _analysis(brand="三全", final_cash_price=9.8, evidence_quotes=["9.8元"])
        cur_deal = _deal(title="三全 猪肉水饺 500g 9.8元", summary="实付9.8元")
        cur_calc = _calc(cur_analysis, cur_deal)
        local = query_local_stats(db, calc=cur_calc, now=NOW)
        self.assertEqual(local.days, 3)
        cohort = query_cohort_local_stats(db, calc=cur_calc, now=NOW)
        benchmark = build_benchmark_snapshot(local, calc=cur_calc, xianbao=None, cohort_stats=cohort)
        # Layer 1 only: 9.8 is 2% below median 10.0 -> no tier even though baseline 20.0 would match.
        cls = classify_alert(
            calc=cur_calc, benchmark=benchmark, analysis=cur_analysis, history_low="",
            cold_start_baselines={"面点-常规猪肉水饺馄饨": 20.0},
        )
        self.assertIsNone(cls.tier)
        self.assertIsNone(cls.cold_baseline_unit)
        self.assertEqual(cls.cohort_days, 0)

    def test_layer2_tissue_size_and_layers_never_mix_and_missing_size_has_no_cohort(self):
        db = str(_tempdir(self) / "tissue.db")
        init_db(db)
        m_analysis = _paper_analysis(brand="维达", size="M", layers=3, price=25.0)
        m_deal = _paper_deal()
        m_calc = _calc(m_analysis, m_deal)
        for offset in (1, 2, 3):
            append_price_history_quote(
                db, calc=m_calc, analysis=m_analysis, deal=m_deal,
                now=DAY_START - offset * 86400 + 3600,
            )
        # Unknown-size current quote never mixes with M history.
        n_analysis = _paper_analysis(brand="洁柔", size=None, layers=3, price=20.0)
        n_calc = _calc(n_analysis, _paper_deal())
        self.assertEqual(query_cohort_local_stats(db, calc=n_calc, now=NOW).days, 0)
        # L-size also does not see M history.
        l_analysis = _paper_analysis(brand="洁柔", size="L", layers=3, price=20.0)
        l_calc = _calc(l_analysis, _paper_deal())
        self.assertEqual(query_cohort_local_stats(db, calc=l_calc, now=NOW).days, 0)
        # Layer-4 also does not mix with layer-3.
        l4_analysis = _paper_analysis(brand="洁柔", size="M", layers=4, price=20.0)
        l4_calc = _calc(l4_analysis, _paper_deal())
        self.assertEqual(query_cohort_local_stats(db, calc=l4_calc, now=NOW).days, 0)
        # Same M + layer 3 from another head brand DOES see the cohort.
        same_analysis = _paper_analysis(brand="洁柔", size="M", layers=3, price=20.0)
        same_calc = _calc(same_analysis, _paper_deal())
        self.assertEqual(query_cohort_local_stats(db, calc=same_calc, now=NOW).days, 3)


class ColdBaselineSampleTests(unittest.TestCase):
    def _snapshot(self):
        return BenchmarkSnapshot(
            local_days=0, local_count=0, local_min_unit=None, local_avg_unit=None, cold_start=True
        )

    def _classify(self, analysis, calc, deal, baselines=EXPECTED_BASELINES):
        benchmark = self._snapshot()
        cls = classify_alert(
            calc=calc, benchmark=benchmark, analysis=analysis, history_low=deal.history_low,
            cold_start_baselines=baselines,
        )
        return cls, benchmark

    def test_felimin_rice_179_per_jin_triggers_normal_not_new_low(self):
        analysis = _analysis(
            category="米-南方丝苗油粘米", brand="福临门", series_or_product="泰玉香尚品香米",
            brand_tier="head", final_cash_price=71.75, unit_spec_value=5, unit_spec_unit="kg",
            packs_per_item=4, buy_quantity=1, evidence_quotes=["71.75元"],
        )
        deal = _deal(title="福临门 泰玉香尚品香米 5kg×4 71.75元", summary="实付71.75元")
        calc = _calc(analysis, deal)
        self.assertAlmostEqual(calc.effective_unit_price, 1.79375, places=5)
        cls, benchmark = self._classify(analysis, calc, deal)
        self.assertEqual(cls.tier, "normal")
        self.assertEqual(cls.reasons, ["cold_start_baseline"])
        self.assertFalse(cls.new_low)
        self.assertAlmostEqual(cls.cold_baseline_unit, 2.30)
        card, _ = build_deal_card(
            tier=cls.tier, calc=calc, analysis=analysis, benchmark=benchmark, deal=deal,
            history_low="", classification=cls,
        )
        self.assertIn("🟢 <b>常规好价", card)
        self.assertIn("▸ 冷启动参考：低于品类常识好价线 ¥2.30/斤（本地账本积累中）", card)
        self.assertNotIn("破底漏价", card)
        self.assertNotIn("新低", card)

    def test_jierou_missing_size_097_per_100_triggers_with_warning_only_with_baseline(self):
        analysis = _paper_analysis(
            brand="洁柔", category="纸品-抽纸常规3层", size=None, layers=3, price=20.95, unit=120, packs=18
        )
        deal = _deal(title="洁柔 抽纸 3层120抽18包 20.95元", summary="实付20.95元", history_low="🏷️历史新低")
        calc = _calc(analysis, deal)
        self.assertAlmostEqual(calc.effective_unit_price, 20.95 / 21.6, places=5)
        self.assertLess(calc.effective_unit_price, 1.30)
        # Default None: legacy missing-size guard remains unchanged (no push, no new low).
        cls_none, _ = self._classify(analysis, calc, deal, baselines=None)
        self.assertIsNone(cls_none.tier)
        self.assertTrue(cls_none.size_missing_no_new_low)
        self.assertIn("size_missing_no_new_low", cls_none.reasons)
        # With explicit baselines: layer-3 pass + warning, still never new low.
        cls, benchmark = self._classify(analysis, calc, deal)
        self.assertEqual(cls.tier, "normal")
        self.assertEqual(cls.reasons, ["cold_start_baseline_missing_size"])
        self.assertFalse(cls.new_low)
        self.assertTrue(cls.size_missing_no_new_low)
        self.assertTrue(cls.size_missing_warning)
        card, _ = build_deal_card(
            tier=cls.tier, calc=calc, analysis=analysis, benchmark=benchmark, deal=deal,
            history_low=deal.history_low, classification=cls,
        )
        self.assertIn("🟢 <b>常规好价", card)
        self.assertIn("▸ 冷启动参考：低于品类常识好价线 ¥1.30/100抽（本地账本积累中）", card)
        self.assertIn("⚠️ 原文未标抽纸尺寸，请点开确认大小", card)
        self.assertNotIn("破底漏价", card)
        self.assertNotIn("新低", card)
        # Snapshot/photo caption carries the exact same honest reference + warning.
        snapshot = build_card_snapshot_data(
            card_id="c1", event_id=1, chat_id=42, deal=deal, analysis=analysis, calc=calc,
            benchmark=benchmark, classification=cls, tier=cls.tier, now=NOW,
        )
        caption = render_card_caption(snapshot)
        self.assertIn("▸ 冷启动参考：低于品类常识好价线 ¥1.30/100抽（本地账本积累中）", caption)
        self.assertIn("⚠️ 原文未标抽纸尺寸，请点开确认大小", caption)
        self.assertNotIn("破底漏价", caption)
        self.assertNotIn("新低", caption)

    def test_vinda_roll_389_and_412_trigger_normal(self):
        for price, expected in ((15.56, 3.89), (16.49, 4.1225)):
            analysis = _analysis(
                category="纸品-卷纸", brand="维达", series_or_product="蓝色经典卷纸",
                brand_tier="head", final_cash_price=price, unit_spec_value=200,
                unit_spec_unit="g", packs_per_item=10, buy_quantity=1,
                tissue_layers=4, tissue_size=None, evidence_quotes=[f"{price}元"],
            )
            deal = _deal(title=f"维达 卷纸 200g×10 {price}元", summary=f"实付{price}元")
            calc = _calc(analysis, deal)
            self.assertAlmostEqual(calc.effective_unit_price, expected, places=4)
            cls, benchmark = self._classify(analysis, calc, deal)
            self.assertEqual(cls.tier, "normal", price)
            self.assertFalse(cls.new_low)
            self.assertIn("cold_start_baseline", cls.reasons)
            card, _ = build_deal_card(
                tier=cls.tier, calc=calc, analysis=analysis, benchmark=benchmark, deal=deal,
                history_low="", classification=cls,
            )
            self.assertIn("▸ 冷启动参考：低于品类常识好价线 ¥5.20/斤（本地账本积累中）", card)
            self.assertNotIn("破底漏价", card)
            self.assertNotIn("新低", card)

    def test_vinda_wet_wipes_1042_and_shiyue_425_do_not_trigger(self):
        wipes = _paper_analysis(
            brand="维达", category="纸品-湿厕纸", size=None, layers=None, price=25.0, unit=80, packs=3
        )
        wipes_deal = _paper_deal(title="维达 湿厕纸 80抽×3 25元", summary="实付25元")
        wipes_calc = _calc(wipes, wipes_deal)
        self.assertAlmostEqual(wipes_calc.effective_unit_price, 10.4167, places=4)
        cls_w, _ = self._classify(wipes, wipes_calc, wipes_deal)
        self.assertIsNone(cls_w.tier)
        self.assertNotIn("cold_start_baseline", cls_w.reasons)

        rice = _analysis(
            category="米-常规东北米", brand="十月稻田", series_or_product="五优甄选香米",
            brand_tier="head", final_cash_price=85.0, unit_spec_value=5, unit_spec_unit="kg",
            packs_per_item=1, buy_quantity=2, evidence_quotes=["85元"],
        )
        rice_deal = _deal(title="十月稻田 香米 5kg 拍2件 85元", summary="实付85元")
        rice_calc = _calc(rice, rice_deal)
        self.assertAlmostEqual(rice_calc.effective_unit_price, 4.25)
        cls_r, _ = self._classify(rice, rice_calc, rice_deal)
        self.assertIsNone(cls_r.tier)
        self.assertNotIn("cold_start_baseline", cls_r.reasons)

    def test_strict_less_than_baseline_and_unknown_category_no_trigger(self):
        analysis = _analysis(
            category="米-南方丝苗油粘米", brand="福临门", series_or_product="香米",
            brand_tier="head", final_cash_price=23.0, unit_spec_value=5, unit_spec_unit="kg",
            packs_per_item=1, buy_quantity=1, evidence_quotes=["23元"],
        )
        # 23 / 10斤 = 2.30 exactly equals baseline: strictly lower required -> no trigger.
        deal = _deal(title="福临门 香米 5kg 23元", summary="实付23元")
        calc = _calc(analysis, deal)
        self.assertAlmostEqual(calc.effective_unit_price, 2.30)
        cls, _ = self._classify(analysis, calc, deal)
        self.assertIsNone(cls.tier)
        # Missing baseline section for this category -> no trigger.
        cls2, _ = self._classify(analysis, calc, deal, baselines={"米-五常稻花香": 4.20})
        self.assertIsNone(cls2.tier)

    def test_local_3_days_retires_cold_baseline_end_to_end(self):
        db = str(_tempdir(self) / "retire.db")
        init_db(db)
        hist = _analysis(
            category="米-南方丝苗油粘米", brand="福临门", series_or_product="泰玉香尚品香米",
            brand_tier="head", final_cash_price=23.0, unit_spec_value=5, unit_spec_unit="kg",
            packs_per_item=4, buy_quantity=1, evidence_quotes=["23元"],
        )
        hist_deal = _deal(title="福临门 泰玉香尚品香米 5kg×4 23元", summary="实付23元")
        hist_calc = _calc(hist, hist_deal)
        for offset in (1, 2, 3):
            append_price_history_quote(
                db, calc=hist_calc, analysis=hist, deal=hist_deal,
                now=DAY_START - offset * 86400 + 3600,
            )
        # Current 4.6 < baseline 4.20? no; choose category baseline 20.0 to prove retirement.
        cur = _analysis(
            category="米-南方丝苗油粘米", brand="福临门", series_or_product="泰玉香尚品香米",
            brand_tier="head", final_cash_price=45.0, unit_spec_value=5, unit_spec_unit="kg",
            packs_per_item=4, buy_quantity=1, evidence_quotes=["45元"],
        )
        cur_deal = _deal(title="福临门 泰玉香尚品香米 5kg×4 45元", summary="实付45元")
        cur_calc = _calc(cur, cur_deal)
        self.assertEqual(query_local_stats(db, calc=cur_calc, now=NOW).days, 3)
        bench = build_benchmark_snapshot(
            query_local_stats(db, calc=cur_calc, now=NOW), calc=cur_calc, xianbao=None
        )
        cls = classify_alert(
            calc=cur_calc, benchmark=bench, analysis=cur, history_low="",
            cold_start_baselines={"米-南方丝苗油粘米": 20.0},
        )
        # Local median = 2.30; 4.5 is above median -> no tier; layer-3 baseline ignored.
        self.assertIsNone(cls.tier)
        self.assertIsNone(cls.cold_baseline_unit)


class ColdBaselinePipelineTests(unittest.IsolatedAsyncioTestCase):
    async def test_pipeline_uses_baselines_only_when_passed_and_never_persists_baseline_value(self):
        db = str(_tempdir(self) / "pipe.db")
        init_db(db)
        analysis = _analysis(
            category="米-南方丝苗油粘米", brand="福临门", series_or_product="泰玉香尚品香米",
            brand_tier="head", final_cash_price=71.75, unit_spec_value=5, unit_spec_unit="kg",
            packs_per_item=4, buy_quantity=1, evidence_quotes=["71.75元"],
        )
        deal = _deal(
            title="福临门 泰玉香尚品香米 5kg×4 71.75元", summary="下单1件实付71.75元",
            content="福临门 泰玉香尚品香米 5kg×4 71.75元 https://example.com/deal/1",
        )
        # Without baselines: legacy cold-start behavior, no push.
        out_no = await evaluate_analysis(
            db_path=db, deal=deal, analysis=analysis, now=NOW, dry_run=False, chat_id=42,
        )
        self.assertEqual(out_no.decision, DECISION_ANALYZED)
        self.assertIsNone(out_no.notification)
        self.assertIn("tier=none", out_no.reason)
        self.assertIn("ledger=appended", out_no.reason)
        # With baselines (fresh DB): normal push + honest card line.
        db2 = str(_tempdir(self) / "pipe2.db")
        init_db(db2)
        out = await evaluate_analysis(
            db_path=db2, deal=deal, analysis=analysis, now=NOW, dry_run=False, chat_id=42,
            cold_start_baselines=EXPECTED_BASELINES,
        )
        self.assertEqual(out.decision, DECISION_ANALYZED)
        self.assertIsNotNone(out.notification)
        self.assertEqual(out.notification.kind, "normal")
        html = out.notification.html_text
        self.assertIn("常规好价", html)
        self.assertIn("▸ 冷启动参考：低于品类常识好价线 ¥2.30/斤（本地账本积累中）", html)
        self.assertNotIn("破底漏价", html)
        self.assertNotIn("新低", html)
        snap = out.notification.snapshot_data
        self.assertAlmostEqual(snap["cold_baseline_unit"], 2.30)
        self.assertIn("▸ 冷启动参考：低于品类常识好价线 ¥2.30/斤（本地账本积累中）", render_card_plain(snap))
        with closing(connect(db2)) as conn:
            rows = conn.execute(
                "SELECT effective_unit_price FROM price_history ORDER BY id"
            ).fetchall()
        # Only the genuine observed quote is persisted; the synthetic 2.30 baseline is never a row.
        self.assertEqual(len(rows), 1)
        self.assertAlmostEqual(float(rows[0]["effective_unit_price"]), 1.79375, places=5)

    async def test_pipeline_missing_size_tissue_requires_baselines_and_warns(self):
        db = str(_tempdir(self) / "tissuepipe.db")
        init_db(db)
        analysis = _paper_analysis(
            brand="洁柔", category="纸品-抽纸常规3层", size=None, layers=3, price=20.95, unit=120, packs=18
        )
        deal = _deal(
            title="洁柔 抽纸 3层120抽18包 20.95元", summary="下单1件实付20.95元",
            content="洁柔 抽纸 3层120抽18包 20.95元 https://example.com/deal/1",
        )
        out_no = await evaluate_analysis(
            db_path=db, deal=deal, analysis=analysis, now=NOW, dry_run=False, chat_id=42,
        )
        self.assertIsNone(out_no.notification)
        db2 = str(_tempdir(self) / "tissuepipe2.db")
        init_db(db2)
        out = await evaluate_analysis(
            db_path=db2, deal=deal, analysis=analysis, now=NOW, dry_run=False, chat_id=42,
            cold_start_baselines=EXPECTED_BASELINES,
        )
        self.assertIsNotNone(out.notification)
        self.assertEqual(out.notification.kind, "normal")
        html = out.notification.html_text
        self.assertIn("▸ 冷启动参考：低于品类常识好价线 ¥1.30/100抽（本地账本积累中）", html)
        self.assertIn("⚠️ 原文未标抽纸尺寸，请点开确认大小", html)
        self.assertNotIn("破底漏价", html)
        self.assertNotIn("新低", html)
        snap = out.notification.snapshot_data
        self.assertEqual(snap["size_missing_warning"], 1)
        caption = render_card_caption(snap)
        self.assertIn("⚠️ 原文未标抽纸尺寸，请点开确认大小", caption)
        self.assertIn("▸ 冷启动参考：低于品类常识好价线 ¥1.30/100抽（本地账本积累中）", caption)


class PromptConfidenceTests(unittest.TestCase):
    def test_prompt_version_bumped_and_title_only_high_confidence_rule_present(self):
        self.assertNotEqual(PROMPT_VERSION, "p2.1-llm-20261228-1")
        self.assertEqual(PROMPT_VERSION, "p2.1-llm-20261230-5")
        self.assertIn("仅含标题与类目摘要", SYSTEM_PROMPT)
        self.assertIn("不要仅因为缺少长正文", SYSTEM_PROMPT)
        self.assertIn("parse_confidence 为 high", SYSTEM_PROMPT)
        self.assertIn("uncertainties 中写明", SYSTEM_PROMPT)


if __name__ == "__main__":
    unittest.main()
