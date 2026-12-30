"""v1.1.21 regression tests: configured series bindings, target dairy exceptions and paper roll scope.

All brands/categories/rules here are synthetic test fixtures (no production data).
"""
from __future__ import annotations

import asyncio
import copy
import shutil
import tempfile
import unittest
from contextlib import closing
from pathlib import Path
from types import SimpleNamespace

import yaml

from app import main
from app.benchmark import (
    BenchmarkSnapshot,
    LocalStats,
    append_price_history_quote,
    classify_alert,
    is_verified_head_brand,
    verified_brand_tier,
)
from app.calculator import compute_price
from app.config import RuleSet, Settings, load_rules, parse_rules_text
from app.db import connect, init_db
from app.llm_parser import LLMAnalysis
from app.models import RawDeal
from app.pipeline import evaluate_analysis, persist_analysis_side_effects
from app.prefilter import (
    category_blocked_term_hit,
    evaluate_gates,
    evaluate_series_brand_access,
    split_main_product_title,
)

T0 = 1_800_000_000
OWNER = 42
RULES_EXAMPLE = Path(__file__).resolve().parent.parent / "config" / "rules.example.yaml"
YOGURT = "合成-低温酸奶"
ICE = "合成-冰淇淋"


def _raw_rules_data() -> dict:
    return {
        "custom_categories": {
            YOGURT: {
                "unit_mode": "jin_or_liter",
                "range": [0.5, 100.0],
                "baseline": 10.0,
                "import_only": False,
                "report_group": "合成乳品",
                "description": "低温酸奶/发酵乳合成测试",
                "series_bindings": {
                    "云朵": {"parent": "星晨"},
                    "初芽": {"parent": "新禾"},
                    "活泉": {"parent": "新禾"},
                    "碧湾": {"parent": "达岸"},
                },
            },
            ICE: {
                "unit_mode": "jin",
                "range": [1.0, 200.0],
                "baseline": 22.0,
                "import_only": False,
                "report_group": "合成冻品",
                "description": "冰淇淋合成测试",
                "series_bindings": {
                    "乐可": {"parent": "禾伊", "required_title": "经典乐可"},
                },
            },
            "合成-无绑定": {
                "unit_mode": "jin",
                "range": [1.0, 200.0],
                "baseline": 10.0,
                "import_only": False,
                "report_group": "其他合成",
                "description": "无绑定对照",
            },
        },
        "category_allowed_brands": {
            YOGURT: ["小禾", "云朵", "初芽", "活泉", "碧湾", "卡可", "田牧", "明可", "ZetaTest", "Zeta"],
            ICE: ["八可", "明可", "乐可", "达小"],
            "合成-无绑定": ["样牌"],
        },
        "category_blocked_terms": {
            YOGURT: [
                "坏牌", "大坏奶业", "坏优", "纯牛奶", "鲜牛奶", "鲜奶", "低温奶",
                "娟姗奶", "巴氏奶", "含乳饮料", "乳酸菌饮料", "乳酸菌饮品", "调制乳",
                "奶粉", "奶酪", "冰淇淋", "雪糕", "Bad",
            ],
            ICE: ["坏牌", "大坏奶业", "四个圈", "奶茶", "Bad"],
        },
        "brand_aliases": {
            "乐可": ["KroTest", "经典乐可", "禾伊 经典乐可", "禾伊经典乐可"],
            "云朵": ["星晨云朵", "星晨 云朵"],
            "初芽": ["新禾初芽", "新禾 初芽"],
            "活泉": ["新禾活泉", "新禾 活泉"],
            "碧湾": ["达岸碧湾", "达岸 碧湾"],
            "卡可": ["卡可", "CALY·MIST", "CALY MIST", "CalyMist"],
        },
        "dairy_import_only": True,
        "dairy_keywords": ["牛奶", "纯牛奶", "鲜牛奶", "鲜奶", "低温奶", "娟姗奶", "巴氏奶", "酸奶"],
        "dairy_domestic_brands": [
            "坏牌", "大坏奶业", "坏优", "小禾", "卡可", "田牧", "云朵", "星晨", "新禾", "禾伊",
        ],
        "dairy_import_brands": ["外牌甲", "外牌乙"],
        "dairy_import_clues": ["原装进口", "保税"],
        "paper_keywords": ["抽纸", "卷纸", "卫生纸", "厨房纸", "厨房用纸"],
        "paper_allowed_brands": ["好纸"],
        "strict_brand_whitelist": True,
        "cold_start_baselines": {
            f"{YOGURT}|元/斤": 10.0,
            f"{YOGURT}|元/L": 20.0,
            f"{ICE}|元/斤": 22.0,
        },
    }


def _rules(**overrides) -> RuleSet:
    data = _raw_rules_data()
    for key, value in overrides.items():
        data[key] = value
    return RuleSet.from_dict(data)


def _analysis_data(category: str, brand: str, **overrides) -> dict:
    data = {
        "is_target_deal": True,
        "category": category,
        "brand": brand,
        "series_or_product": "合成商品",
        "brand_tier": "other",
        "platform": "合成商城",
        "price_scope": "order_total",
        "price_already_after_rebate": False,
        "final_cash_price": 29.9,
        "rebate_scope": "none",
        "rebate_cash_value": 0,
        "rebate_points_text": None,
        "rebate_desc": "",
        "unit_spec_value": 70,
        "unit_spec_unit": "g",
        "packs_per_item": 10,
        "buy_quantity": 1,
        "tissue_layers": None,
        "tissue_size": None,
        "is_genuine_import": False,
        "import_origin_evidence": None,
        "evidence_quotes": ["29.9元"],
        "uncertainties": [],
        "parse_confidence": "high",
        "region_restriction": None,
        "how_to_buy": "下单1件",
        "risk_flags": [],
    }
    data.update(overrides)
    return data


def _analysis(category: str, brand: str, **overrides) -> LLMAnalysis:
    return LLMAnalysis.model_validate(_analysis_data(category, brand, **overrides))


def _deal(title: str, **overrides) -> RawDeal:
    data = {
        "source": "xianbao_haodan",
        "title": title,
        "summary": "合成测试摘要",
        "price_raw": "29.9",
        "url": "https://www.smzdm.com/p/900520001/",
    }
    data.update(overrides)
    return RawDeal(**data)


def _tempdir(case: unittest.TestCase) -> Path:
    path = Path(tempfile.mkdtemp(prefix="deal-monitor-p52-"))
    case.addCleanup(lambda: shutil.rmtree(path, True))
    return path


def _settings(tmp: Path, rules_path: Path) -> Settings:
    return Settings(
        dry_run=True,
        webhook_token="valid-test-token",
        tg_bot_token="",
        tg_allowed_chat_id=None,
        tg_proxy="",
        deepseek_api_key="",
        deepseek_model="deepseek-chat",
        daily_llm_cap=600,
        db_path=str(tmp / "p52.db"),
        log_dir=str(tmp / "logs"),
        rules_path=str(rules_path),
    )


def _init_rule_app(tmp: Path, rules_path: Path):
    settings = _settings(tmp, rules_path)
    rules, meta, used, warning = main._load_rules_for_startup(settings)
    snapshot = main._make_rules_snapshot(
        rules,
        rules_used=used,
        rules_warning=warning,
        meta=meta,
        warnings=main._collect_rule_warnings(rules),
        source=main._rules_source_label(used, warning),
    )
    app = SimpleNamespace(
        state=SimpleNamespace(
            settings=settings,
            rules_reload_lock=asyncio.Lock(),
            event_rules_snapshots={},
        )
    )
    target = main._resolve_reload_target(settings)
    main._publish_rules_snapshot(app, snapshot, meta=meta, target=target)
    return app


class SeriesBindingConfigTests(unittest.TestCase):
    def test_valid_config_parses_bindings_without_expanding_parent(self):
        rules = _rules()
        yogurt = rules.custom_categories[YOGURT]
        ice = rules.custom_categories[ICE]
        self.assertEqual(yogurt["series_bindings"]["云朵"], {"parent": "星晨"})
        self.assertEqual(
            ice["series_bindings"]["乐可"],
            {"parent": "禾伊", "required_title": "经典乐可"},
        )
        self.assertNotIn("series_bindings", rules.custom_categories["合成-无绑定"])
        self.assertNotIn("星晨", rules.category_allowed_brands[YOGURT])
        self.assertNotIn("禾伊", rules.category_allowed_brands[ICE])
        self.assertEqual(rules.custom_category_warnings, [])

    def test_invalid_binding_shapes_and_cross_field_are_rejected(self):
        cases = []
        for bad in (
            ["bad"],
            {},
            {"云朵": "bad"},
            {"云朵": {}},
            {"云朵": {"parent": ""}},
            {"云朵": {"parent": 123}},
            {"云朵": {"parent": "星晨", "required_title": ""}},
            {"云朵": {"parent": "星晨", "extra": "x"}},
            {"不存在": {"parent": "星晨"}},
            {"Zeta": {"parent": "星晨"}, "Ｚｅｔａ": {"parent": "新禾"}},
        ):
            data = _raw_rules_data()
            data["custom_categories"][YOGURT]["series_bindings"] = bad
            cases.append(("binding", data))
        data = _raw_rules_data()
        data["custom_categories"][YOGURT].pop("import_only")
        cases.append(("missing_import_only", data))
        data = _raw_rules_data()
        data["custom_categories"][YOGURT]["import_only"] = True
        cases.append(("import_only_true", data))
        data = _raw_rules_data()
        data["custom_categories"][YOGURT]["import_only"] = "false"
        cases.append(("import_only_string", data))
        data = _raw_rules_data()
        data["category_allowed_brands"].pop(YOGURT)
        cases.append(("missing_whitelist", data))
        for name, data in cases:
            rules = RuleSet.from_dict(data)
            self.assertNotIn(YOGURT, rules.custom_categories, name)
            self.assertTrue(
                any("series_bindings" in w or "白名单" in w for w in rules.custom_category_warnings),
                (name, rules.custom_category_warnings),
            )
            text = yaml.safe_dump(data, allow_unicode=True, sort_keys=False)
            with self.assertRaises(ValueError, msg=name):
                parse_rules_text(text, strict_types=True)

    def test_startup_skips_invalid_binding_category_and_falls_back_on_bad_yaml(self):
        tmp = _tempdir(self)
        good = _raw_rules_data()
        good["custom_categories"][YOGURT]["series_bindings"] = ["broken"]
        path = tmp / "rules.yaml"
        path.write_text(yaml.safe_dump(good, allow_unicode=True, sort_keys=False), encoding="utf-8")
        rules, _meta, used, warning = main._load_rules_for_startup(
            SimpleNamespace(rules_path=str(path))
        )
        self.assertEqual(warning, None)
        self.assertEqual(used, str(path))
        self.assertNotIn(YOGURT, rules.custom_categories)
        self.assertIn(ICE, rules.custom_categories)
        self.assertIn("合成-无绑定", rules.custom_categories)
        self.assertTrue(main._collect_rule_warnings(rules))
        bad = tmp / "bad.yaml"
        bad.write_text("bad: [unclosed\n", encoding="utf-8")
        ex_rules, _ex_meta, ex_used, ex_warning = main._load_rules_for_startup(
            SimpleNamespace(rules_path=str(bad))
        )
        self.assertIsNotNone(ex_warning)
        self.assertIn("回退", ex_warning)
        self.assertTrue(ex_used.endswith("rules.example.yaml"))
        self.assertEqual(ex_rules.custom_categories, {})


class SeriesBindingReloadTests(unittest.IsolatedAsyncioTestCase):
    async def test_reload_protects_bindings_and_required_title(self):
        tmp = _tempdir(self)
        path = tmp / "rules.yaml"
        base = _raw_rules_data()
        path.write_text(yaml.safe_dump(base, allow_unicode=True, sort_keys=False), encoding="utf-8")
        app = _init_rule_app(tmp, path)
        old_snapshot = app.state.rules_snapshot
        old_rules = app.state.rules

        async def attempt(data):
            path.write_text(yaml.safe_dump(data, allow_unicode=True, sort_keys=False), encoding="utf-8")
            return await main.reload_runtime_rules(app)

        # Removing a binding from an enabled original category is rejected.
        dropped = copy.deepcopy(base)
        dropped["custom_categories"][YOGURT]["series_bindings"].pop("云朵")
        result = await attempt(dropped)
        self.assertFalse(result["ok"])
        self.assertIs(app.state.rules_snapshot, old_snapshot)
        self.assertIs(app.state.rules, old_rules)

        # Removing required_title is rejected.
        no_req = copy.deepcopy(base)
        no_req["custom_categories"][ICE]["series_bindings"]["乐可"].pop("required_title")
        result = await attempt(no_req)
        self.assertFalse(result["ok"])
        self.assertIs(app.state.rules_snapshot, old_snapshot)

        # Widening / changing parent is rejected.
        changed_parent = copy.deepcopy(base)
        changed_parent["custom_categories"][ICE]["series_bindings"]["乐可"]["parent"] = "别的父牌"
        result = await attempt(changed_parent)
        self.assertFalse(result["ok"])
        self.assertIs(app.state.rules_snapshot, old_snapshot)

        # Unknown binding key on an existing category fails strict validation.
        unknown = copy.deepcopy(base)
        unknown["custom_categories"][YOGURT]["series_bindings"]["不存在"] = {"parent": "星晨"}
        result = await attempt(unknown)
        self.assertFalse(result["ok"])
        self.assertIs(app.state.rules_snapshot, old_snapshot)

        # Adding a valid new binding remains allowed and updates the snapshot.
        added = copy.deepcopy(base)
        added["custom_categories"][YOGURT]["series_bindings"]["小禾"] = {"parent": "禾父"}
        result = await attempt(added)
        self.assertTrue(result["ok"], result)
        self.assertIsNot(app.state.rules_snapshot, old_snapshot)
        self.assertIn("小禾", app.state.rules.custom_categories[YOGURT]["series_bindings"])


class Stage1GateTests(unittest.TestCase):
    def test_icecream_required_classic_and_model_independent_gate(self):
        rules = _rules()
        bad_titles = [
            "禾伊 乐可 抹茶雪糕 70g×10支 29.9元",
            "乐可 抹茶雪糕 70g×10支 29.9元",
            "禾伊 KroTest 抹茶雪糕 70g×10支 29.9元",
            "禾伊 非经典乐可 牛奶雪糕 70g×10支 29.9元",
            "禾伊 乐可 抹茶雪糕 70g×10支 29.9元 赠经典乐可",
            "大坏奶业 经典乐可 牛奶雪糕 70g×10支 29.9元",
            "大坏奶业 牛奶雪糕 70g×10支 29.9元",
            "禾伊 苦咖啡 牛奶雪糕 70g×10支 29.9元",
        ]
        for title in bad_titles:
            self.assertEqual(
                evaluate_gates(_deal(title), rules), "brand_not_in_whitelist", title
            )
        # model-side / summary-side classic cannot rescue the Stage-1 title proof.
        self.assertEqual(
            evaluate_gates(_deal("禾伊 乐可 抹茶雪糕 70g×10支 29.9元", summary="经典乐可"), rules),
            "brand_not_in_whitelist",
        )
        for title in (
            "禾伊 经典乐可 牛奶脆筒雪糕 70g×10支 29.9元",
            "禾伊 牛奶脆筒 经典乐可 雪糕 70g×10支 29.9元",
            "八可 牛奶冰淇淋 550g×2桶 49.9元",
            "八可 冷链配送牛奶冰淇淋 550g 29.9元",
            "八可 直送牛奶冰淇淋 550g 29.9元",
        ):
            self.assertIsNone(evaluate_gates(_deal(title), rules), title)

    def test_yogurt_exception_positives_and_mixed_dairy_negatives(self):
        rules = _rules()
        positives = [
            "小禾 0蔗糖酸奶 135g×12杯 49.9元",
            "小禾 生牛乳 裸酸奶 135g×12杯 49.9元",
            "星晨 云朵 纯净发酵乳 酸奶 135g×9杯 59.9元",
            "星晨 0蔗糖 云朵 酸奶 135g×9杯 39.9元",
            "新禾 初芽 零添加酸奶 100g×12杯 39.9元",
            "新禾 活泉 晶球酸奶 135g×8杯 29.9元",
            "卡可 鲜酪乳 100g×12杯 39.9元",
            "明可 保加利亚式 活性乳酸菌 低温酸奶 400g×3盒 39.9元",
            "达岸 碧湾 低温酸奶 100g×12杯 29.9元",
            "田牧 浓缩酸奶 180g×12袋 49.9元",
            "ZetaTest 0% 希腊酸奶 500g 39.9元",
            "云朵 酸奶 非坏牌 135g×9杯 39.9元",
            "新禾 0蔗糖 初芽 酸奶 135g×9杯 39.9元",
        ]
        for title in positives:
            self.assertIsNone(evaluate_gates(_deal(title), rules), title)
        expected = {
            "坏牌 酸奶 135g×12杯 39.9元": "dairy_domestic_brand:坏牌",
            "大坏奶业 酸奶 200g×24盒 49.9元": "dairy_domestic_brand:大坏奶业",
            "坏优 希腊风味酸奶 205g×16 45元": "dairy_domestic_brand:坏优",
            "大坏奶业 云朵 酸奶 135g×9 39.9元": "dairy_domestic_brand:大坏奶业",
            "小禾 纯牛奶 200ml×12盒 29.9元": "dairy_domestic_brand:小禾",
            "田牧 纯牛奶 250ml×24盒 39.9元": "dairy_domestic_brand:田牧",
            "田牧 纯牛奶 赠酸奶 250ml×24盒 39.9元": "dairy_domestic_brand:田牧",
            "田牧 纯牛奶 送雪糕 250ml×24盒 39.9元": "dairy_domestic_brand:田牧",
        }
        for title, reason in expected.items():
            self.assertEqual(evaluate_gates(_deal(title), rules), reason, title)
        for title in (
            "田牧 纯牛奶 250ml×24 赠2支雪糕",
            "田牧 纯牛奶 送八可牛奶冰淇淋",
            "小禾 牛奶酸奶 135g×9杯",
            "卡可 鲜奶酸奶 135g×9杯",
            "星晨 非云朵 酸奶 135g×9杯",
            "星晨 其他系列 赠云朵 酸奶 135g×9杯",
            "星晨 其他系列 + 云朵 酸奶 135g×9杯",
        ):
            self.assertIsNotNone(evaluate_gates(_deal(title), rules), title)

    def test_paper_priority_gifts_and_non_paper_roll_exemptions(self):
        rules = _rules()
        expected = {
            "某杂牌 10卷 9.9元": "paper_untrusted_brand:10卷",
            "某杂牌 10卷 赠送1卷保鲜膜 9.9元": "paper_untrusted_brand:10卷",
            "某杂牌 10卷 赠牛肉卷 9.9元": "paper_untrusted_brand:10卷",
            "某杂牌 10卷 送保鲜袋 9.9元": "paper_untrusted_brand:10卷",
            "某杂牌 赠保鲜膜 1卷 100抽 9.9元": "paper_untrusted_brand:100抽",
            "某杂牌 100抽 赠保鲜膜 1卷 9.9元": "paper_untrusted_brand:100抽",
            "某杂牌 卫生纸 10卷 赠保鲜膜 9.9元": "paper_untrusted_brand:卫生纸",
            "某厨房纸白牌 10卷 送保鲜袋 9.9元": "paper_untrusted_brand:厨房纸",
            "某杂牌 抽纸 10卷 9.9元": "paper_untrusted_brand:抽纸",
        }
        for title, reason in expected.items():
            self.assertEqual(evaluate_gates(_deal(title), rules), reason, title)
        # All configured non-paper roll words are exempt from the roll-only paper gate
        # when they belong to the main product (gift variants are covered above).
        for term in (
            "保鲜膜", "保鲜袋", "密封袋", "密实袋", "冷冻袋", "自封袋", "食品袋", "连卷袋",
            "垃圾袋", "胶带", "锡纸", "铝箔", "烘焙纸", "吸油纸", "硅油纸", "花卷", "春卷",
            "牛肉卷", "肥牛卷", "羊肉卷", "鸡肉卷", "肉卷", "蛋卷",
        ):
            title = f"好纸 {term} 2卷 9.9元"
            self.assertIsNone(evaluate_gates(_deal(title), rules), title)
        for title in (
            "好纸 保鲜膜 1卷 9.9元",
            "好纸 100只×3卷 保鲜袋 9.9元",
            "好纸 抽纸 100抽 9.9元",
            "好纸 卷纸 10卷 9.9元",
        ):
            self.assertIsNone(evaluate_gates(_deal(title), rules), title)

    def test_default_rules_keep_icecream_gate_blocked(self):
        rules = load_rules(RULES_EXAMPLE)
        reason = evaluate_gates(_deal("八可 牛奶冰淇淋 550g 29.9元"), rules)
        self.assertIn("blocklist:", reason or "")

    def test_gift_split_logistics_and_ambiguous_main(self):
        for marker in (
            "赠", "赠送", "附赠", "满赠", "加赠", "买赠", "再送", "还送",
            "加送", "满送", "买送", "白送", "拍送", "送",
        ):
            main, known = split_main_product_title(f"合成主品 500g {marker}合成赠品 1件")
            self.assertEqual(main.strip(), "合成主品 500g", marker)
            self.assertTrue(known, marker)
        for logistics in ("配送", "直送", "派送", "运送", "闪送", "速送", "急送"):
            title = f"合成牌 冷链{logistics}合成主品 1卷"
            main, known = split_main_product_title(title)
            self.assertEqual(main, title, logistics)
            self.assertTrue(known, logistics)
        self.assertEqual(split_main_product_title("赠送合成赠品"), ("", False))
        self.assertEqual(split_main_product_title(""), ("", False))
        # Gift wording with quantities/units/brands/punctuation/nested words cuts at the marker.
        main, known = split_main_product_title("合成牌 保鲜膜 2卷 满赠：合成牌 保鲜袋 1卷（10只装）")
        self.assertEqual(main.strip(), "合成牌 保鲜膜 2卷")
        self.assertTrue(known)
        # URL/shortlink cannot supply title evidence for target gates.
        rules = _rules()
        self.assertEqual(
            evaluate_gates(
                _deal("星晨 其他系列 酸奶 135g×9杯 39.9元 https://example.invalid/云朵"),
                rules,
            ),
            "dairy_domestic_brand:星晨",
        )
        self.assertEqual(
            evaluate_gates(
                _deal("星晨 其他系列 酸奶 135g×9杯 39.9元 https://example.invalid/云朵", summary="云朵"),
                rules,
            ),
            "dairy_domestic_brand:星晨",
        )

    def test_yogurt_import_clue_negation_fullwidth_and_frozen_variants(self):
        rules = _rules()
        # Import clue wording alone must not substitute for valid target evidence.
        self.assertEqual(
            evaluate_gates(_deal("星晨 进口菌种 酸奶 135g×9杯 39.9元"), rules),
            "dairy_domestic_brand:星晨",
        )
        self.assertEqual(
            evaluate_gates(_deal("陌生牌 活性乳酸菌 低温酸奶 400g×3盒 39.9元"), rules),
            "dairy_import_required",
        )
        # Negated blocked term does not kill a valid positive yogurt sample.
        self.assertIsNone(
            evaluate_gates(_deal("卡可 CALY MIST 酸奶 非坏牌 135g×9杯 39.9元"), rules)
        )
        # Fullwidth and nested negation must follow the shared blocked-term semantics.
        self.assertEqual(
            evaluate_gates(_deal("卡可 酸奶 坏牌 135g×9杯 39.9元"), rules),
            "dairy_domestic_brand:坏牌",
        )
        self.assertEqual(
            evaluate_gates(_deal("坏牌 酸奶 135g×9杯 39.9元"), rules),
            "dairy_domestic_brand:坏牌",
        )
        # All seven frozen terms, milk/fresh milk and logistics words pass a valid target.
        for term in ("冰淇淋", "冰激凌", "雪糕", "冰棍", "冰糕", "甜筒", "脆筒"):
            for title in (
                f"八可 牛奶{term} 500g 19.9元",
                f"八可 鲜牛奶{term} 500g 19.9元",
                f"八可 冷链配送{term} 500g 19.9元",
                f"八可 直送{term} 500g 19.9元",
            ):
                self.assertIsNone(evaluate_gates(_deal(title), rules), title)
        # Disabled / missing config / invalid import-only / missing whitelist do not expand.
        disabled = copy.deepcopy(rules)
        disabled.disabled_categories = tuple(list(disabled.disabled_categories) + [ICE])
        self.assertEqual(
            evaluate_gates(_deal("八可 牛奶雪糕 500g 19.9元"), disabled),
            "dairy_import_required",
        )
        raw = _raw_rules_data()
        raw["custom_categories"].pop(ICE)
        raw["category_allowed_brands"].pop(ICE)
        no_cfg = RuleSet.from_dict(raw)
        self.assertEqual(
            evaluate_gates(_deal("八可 牛奶雪糕 500g 19.9元"), no_cfg),
            "dairy_import_required",
        )
        raw = _raw_rules_data()
        raw["custom_categories"][ICE]["import_only"] = True
        bad_import = RuleSet.from_dict(raw)
        self.assertNotIn(ICE, bad_import.custom_categories)
        self.assertEqual(
            evaluate_gates(_deal("八可 牛奶雪糕 500g 19.9元"), bad_import),
            "dairy_import_required",
        )
        raw = _raw_rules_data()
        raw["category_allowed_brands"].pop(ICE)
        bad_white = RuleSet.from_dict(raw)
        self.assertNotIn(ICE, bad_white.custom_categories)
        self.assertEqual(
            evaluate_gates(_deal("八可 牛奶雪糕 500g 19.9元"), bad_white),
            "dairy_import_required",
        )
        # Turning off global strict whitelist must not let an unknown frozen brand through.
        raw = _raw_rules_data()
        raw["strict_brand_whitelist"] = False
        lax = RuleSet.from_dict(raw)
        self.assertFalse(lax.strict_brand_whitelist)
        self.assertEqual(
            evaluate_gates(_deal("陌生牌 牛奶雪糕 500g 19.9元"), lax),
            "brand_not_in_whitelist",
        )
        self.assertIsNone(evaluate_gates(_deal("八可 牛奶雪糕 500g 19.9元"), lax))
        # Old bread exemption remains unchanged: bread titles still skip the dairy gate
        # only through the existing bread terms, not through the new target exceptions.
        self.assertIsNone(evaluate_gates(_deal("卡可 牛奶面包 500g 19.9元"), rules))


class Stage2AndLedgerTests(unittest.IsolatedAsyncioTestCase):
    async def _eval(self, db: str, title: str, category: str, brand: str, **kw):
        rules = kw.pop("rules", None) or _rules()
        analysis = _analysis(category, brand, **kw.pop("analysis_overrides", {}))
        deal = _deal(title, **kw.pop("deal_overrides", {}))
        return await evaluate_analysis(
            db_path=db,
            deal=deal,
            analysis=analysis,
            now=kw.pop("now", T0),
            dry_run=kw.pop("dry_run", True),
            chat_id=kw.pop("chat_id", OWNER),
            persist=kw.pop("persist", False),
            event_id=kw.pop("event_id", 1),
            cold_start_baselines=rules.cold_start_baselines,
            dairy_import_only=bool(rules.dairy_import_only),
            rules=rules,
            custom_categories=rules.custom_categories,
            **kw,
        )

    async def test_stage2_classic_matcha_model_brand_matrix_rejects_all(self):
        tmp = _tempdir(self)
        db = str(tmp / "p52.db")
        init_db(db)
        bad_title = "禾伊 乐可 抹茶雪糕 70g×10支 29.9元"
        for brand in ("禾伊", "乐可", "KroTest", "未知", "", "经典乐可"):
            out = await self._eval(db, bad_title, ICE, brand, persist=True, dry_run=True)
            self.assertEqual(out.decision, "dropped_non_target", brand)
            self.assertTrue(
                out.reason.startswith(f"category_brand_not_allowed:{ICE}:"), (brand, out.reason)
            )
            self.assertIsNone(out.calc, brand)
            self.assertIsNone(out.price_history_id, brand)
            # summary / series_or_product / URL cannot substitute for title evidence
            for extra in (
                {"deal_overrides": {"summary": "经典乐可"}},
                {"analysis_overrides": {"series_or_product": "经典乐可"}},
                {"deal_overrides": {"url": "https://example.invalid/经典乐可"}},
            ):
                out2 = await self._eval(db, bad_title, ICE, brand, **copy.deepcopy(extra))
                self.assertEqual(out2.decision, "dropped_non_target", (brand, extra))
                self.assertTrue(out2.reason.startswith("category_brand_not_allowed:"), out2.reason)
        with closing(connect(db)) as conn:
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM price_history").fetchone()[0], 0)
        # blocked term priority over brand restriction
        out = await self._eval(db, "禾伊 乐可 四个圈 牛奶雪糕 70g×10支 29.9元", ICE, "未知")
        self.assertEqual(out.reason, f"category_blocked_term:{ICE}:四个圈")

    async def test_stage2_classic_and_yogurt_positives_and_cold_start_prices(self):
        tmp = _tempdir(self)
        db = str(tmp / "p52.db")
        init_db(db)
        # classic ice cream: 70g x 10 = 1.4 jin; 29.9 / 1.4 = 21.357...
        for brand in ("禾伊", "乐可", "KroTest", "经典乐可"):
            out = await self._eval(db, "禾伊 经典乐可 牛奶脆筒雪糕 70g×10支 29.9元", ICE, brand)
            self.assertIsNotNone(out.calc, brand)
            self.assertTrue(out.calc.ok, (brand, out.calc.invalid_reason))
            self.assertAlmostEqual(out.calc.effective_unit_price, 29.9 / 1.4, places=6)
            self.assertEqual(out.classification.tier, "normal", brand)
            self.assertIn("cold_start_baseline", out.classification.reasons, brand)
            self.assertEqual(
                verified_brand_tier(brand, ICE, "other", rules=_rules(), title="禾伊 经典乐可 牛奶脆筒雪糕 70g×10支 29.9元"),
                "head",
            )
        out = await self._eval(db, "禾伊 牛奶脆筒 经典乐可 雪糕 70g×10支 29.9元", ICE, "乐可")
        self.assertIsNotNone(out.calc)
        self.assertEqual(out.classification.tier, "normal")
        # exactly at 22 yuan/jin must not trigger
        out = await self._eval(
            db, "禾伊 经典乐可 牛奶脆筒雪糕 500g 22元", ICE, "乐可",
            analysis_overrides={
                "unit_spec_value": 500, "unit_spec_unit": "g", "packs_per_item": 1,
                "final_cash_price": 22.0, "evidence_quotes": ["22元"],
            },
        )
        self.assertIsNotNone(out.calc)
        self.assertIsNone(out.classification.tier)
        # yogurt: 135g x 9 = 2.43 jin; 59.9 / 2.43 = 24.650..., 23 / 2.43 = 9.465...
        for brand in ("云朵", "星晨", "星晨云朵"):
            high = await self._eval(
                db, "星晨 云朵 酸奶 135g×9杯 59.9元", YOGURT, brand,
                analysis_overrides={
                    "series_or_product": "酸奶", "unit_spec_value": 135,
                    "unit_spec_unit": "g", "packs_per_item": 9,
                    "final_cash_price": 59.9, "evidence_quotes": ["59.9元"],
                },
            )
            self.assertIsNotNone(high.calc, brand)
            self.assertAlmostEqual(high.calc.effective_unit_price, 59.9 / 2.43, places=6)
            self.assertIsNone(high.classification.tier, brand)
            low = await self._eval(
                db, "星晨 0蔗糖 云朵 酸奶 135g×9杯 23.0元", YOGURT, brand,
                analysis_overrides={
                    "series_or_product": "酸奶", "unit_spec_value": 135,
                    "unit_spec_unit": "g", "packs_per_item": 9,
                    "final_cash_price": 23.0, "evidence_quotes": ["23元"],
                },
            )
            self.assertIsNotNone(low.calc, brand)
            self.assertAlmostEqual(low.calc.effective_unit_price, 23.0 / 2.43, places=6)
            self.assertEqual(low.classification.tier, "normal", brand)
            self.assertIn("cold_start_baseline", low.classification.reasons, brand)
        # 1L x 2: 36/2 = 18/L triggers; 40/2 = 20/L exactly does not.
        trig = await self._eval(
            db, "新禾 初芽 酸奶 1L×2盒 36元", YOGURT, "初芽",
            analysis_overrides={
                "series_or_product": "酸奶", "unit_spec_value": 1,
                "unit_spec_unit": "L", "packs_per_item": 2,
                "final_cash_price": 36.0, "evidence_quotes": ["36元"],
            },
        )
        self.assertAlmostEqual(trig.calc.effective_unit_price, 18.0, places=6)
        self.assertEqual(trig.classification.tier, "normal")
        self.assertIn("cold_start_baseline", trig.classification.reasons)
        edge = await self._eval(
            db, "新禾 初芽 酸奶 1L×2盒 40元", YOGURT, "初芽",
            analysis_overrides={
                "series_or_product": "酸奶", "unit_spec_value": 1,
                "unit_spec_unit": "L", "packs_per_item": 2,
                "final_cash_price": 40.0, "evidence_quotes": ["40元"],
            },
        )
        self.assertIsNone(edge.classification.tier)

    async def test_stage2_combination_counterexamples_and_unknowns(self):
        tmp = _tempdir(self)
        db = str(tmp / "p52.db")
        init_db(db)
        # MIST is not enough; full spaced alias is valid.
        yogurt_overrides = {
            "series_or_product": "酸奶", "unit_spec_value": 135,
            "unit_spec_unit": "g", "packs_per_item": 9,
            "final_cash_price": 39.9, "evidence_quotes": ["39.9元"],
        }
        out = await self._eval(
            db, "卡可 CALY MIST 酸奶 135g×9杯 39.9元", YOGURT, "MIST",
            analysis_overrides=yogurt_overrides,
        )
        self.assertEqual(out.decision, "dropped_non_target")
        self.assertEqual(out.reason, f"category_brand_not_allowed:{YOGURT}:MIST")
        out = await self._eval(
            db, "卡可 CALY MIST 酸奶 135g×9杯 39.9元", YOGURT, "CALY MIST",
            analysis_overrides=yogurt_overrides,
        )
        self.assertIsNotNone(out.calc)
        self.assertEqual(out.calc.ok, True)
        # Parent gift, negation, cross-product '+', reversed, summary/URL-only child.
        for title in (
            "星晨 其他系列 赠云朵 酸奶 135g×9杯 39.9元",
            "星晨 非云朵 酸奶 135g×9杯 39.9元",
            "星晨 其他系列 + 云朵 酸奶 135g×9杯 39.9元",
            "云朵 酸奶 星晨 135g×9杯 39.9元",
            "星晨 其他系列 酸奶 135g×9杯 39.9元",
        ):
            out = await self._eval(
                db, title, YOGURT, "星晨",
                analysis_overrides={"series_or_product": "云朵", "unit_spec_value": 135,
                                    "unit_spec_unit": "g", "packs_per_item": 9,
                                    "final_cash_price": 39.9, "evidence_quotes": ["39.9元"]},
            )
            self.assertEqual(out.decision, "dropped_non_target", title)
            self.assertTrue(out.reason.startswith("category_brand_not_allowed:"), (title, out.reason))
        # Child with URL/summary-only parent or unknown/qualifier/suffix brand fails too.
        for brand, title in (
            ("未知", "星晨 0蔗糖 云朵 酸奶"),
            ("", "星晨 0蔗糖 云朵 酸奶"),
            ("平替星晨", "星晨 0蔗糖 云朵 酸奶"),
            ("星晨食品", "星晨 0蔗糖 云朵 酸奶"),
        ):
            out = await self._eval(
                db, title + " 135g×9杯 39.9元", YOGURT, brand,
                analysis_overrides={"series_or_product": "酸奶", "unit_spec_value": 135,
                                    "unit_spec_unit": "g", "packs_per_item": 9,
                                    "final_cash_price": 39.9, "evidence_quotes": ["39.9元"]},
            )
            self.assertEqual(out.decision, "dropped_non_target", (brand, title))
        # Direct helper matrix for title/parent/child combinations.
        rules = _rules()
        for brand, title, exp in (
            ("云朵", "星晨 0蔗糖 云朵 酸奶", True),
            ("星晨", "星晨 0蔗糖 云朵 酸奶", True),
            ("星晨", "星晨 非云朵 酸奶", False),
            ("星晨", "星晨 其他系列 + 云朵 酸奶", False),
            ("云朵", "星晨 其他系列 + 云朵 酸奶", False),
            ("乐可", "禾伊 小乐 抹茶雪糕", False),
            ("乐可", "禾伊 经典乐可 牛奶脆筒雪糕", True),
            ("禾伊", "禾伊 牛奶脆筒 经典乐可 雪糕", True),
            ("禾伊", "经典乐可 禾伊 雪糕", False),
            ("经典乐可", "禾伊 乐可 抹茶雪糕", False),
            ("乐可", "经典乐可 抹茶雪糕", True),
            ("禾伊", "经典乐可 抹茶雪糕", False),
            ("乐可", "禾伊 经典乐可 雪糕 赠经典乐可", True),
            ("未知", "禾伊 经典乐可 雪糕", False),
            ("", "禾伊 经典乐可 雪糕", False),
        ):
            cat = ICE if "乐可" in title else YOGURT
            got = evaluate_series_brand_access(
                category=cat, brand=brand, title=title,
                custom_categories=rules.custom_categories,
                category_allowed_brands=rules.category_allowed_brands,
                brand_aliases=rules.brand_aliases,
                category_blocked_terms=rules.category_blocked_terms,
                negation_prefixes=rules.negation_prefixes,
            )
            self.assertEqual(bool(got), exp, (brand, title, got))

    async def test_blocked_terms_normalization_nesting_and_field_separation(self):
        terms = ["Bad", "纯牛奶", "牛奶", "坏词"]
        self.assertEqual(category_blocked_term_hit("ｂａｄ 雪糕", None, terms), "Bad")
        self.assertEqual(category_blocked_term_hit("ＢＡＤ 雪糕", None, terms), "Bad")
        self.assertIsNone(category_blocked_term_hit("非纯牛奶 雪糕", None, terms))
        self.assertIsNone(category_blocked_term_hit("非（纯牛奶） 雪糕", None, terms))
        self.assertEqual(category_blocked_term_hit("纯牛奶 雪糕", None, terms), "纯牛奶")
        self.assertEqual(category_blocked_term_hit("正常标题", "坏词", terms), "坏词")
        self.assertEqual(category_blocked_term_hit("坏词", None, terms), "坏词")
        # separate fields: a negation token in one field must not hide the other field
        self.assertEqual(category_blocked_term_hit("非坏词 酸奶", "坏词", terms), "坏词")
        self.assertIsNone(category_blocked_term_hit("非坏词 酸奶", "非坏词", terms))
        tmp = _tempdir(self)
        db = str(tmp / "p52.db")
        init_db(db)
        rules = _rules(category_blocked_terms={
            YOGURT: ["坏词"],
            ICE: ["四个圈", "Bad"],
        })
        out = await self._eval(
            db, "星晨 云朵 酸奶 135g×9杯 39.9元", YOGURT, "坏牌",
            rules=rules,
            analysis_overrides={"series_or_product": "坏词"},
        )
        self.assertEqual(out.reason, f"category_blocked_term:{YOGURT}:坏词")
        out = await self._eval(
            db, "禾伊 经典乐可 牛奶脆筒雪糕 70g×10支 29.9元", ICE, "乐可",
            rules=rules,
            analysis_overrides={"series_or_product": "四个圈"},
        )
        self.assertEqual(out.reason, f"category_blocked_term:{ICE}:四个圈")
        out = await self._eval(db, "禾伊 经典乐可 ｂａｄ 雪糕 70g×10支 29.9元", ICE, "乐可", rules=rules)
        self.assertEqual(out.reason, f"category_blocked_term:{ICE}:Bad")

    async def test_verified_brand_tier_and_head_helpers_use_same_title_restrictions(self):
        rules = _rules()
        bad = "禾伊 乐可 抹茶雪糕 70g×10支 29.9元"
        good = "禾伊 经典乐可 牛奶脆筒雪糕 70g×10支 29.9元"
        for brand in ("禾伊", "乐可", "KroTest", "经典乐可", "未知", ""):
            self.assertEqual(
                verified_brand_tier(brand, ICE, "head", rules=rules, title=bad), "other", brand
            )
            self.assertEqual(
                verified_brand_tier(brand, ICE, "other", rules=rules, title=bad), "other", brand
            )
        for brand in ("禾伊", "乐可", "KroTest", "经典乐可"):
            self.assertEqual(
                verified_brand_tier(brand, ICE, "other", rules=rules, title=good), "head", brand
            )
            self.assertTrue(is_verified_head_brand(brand, ICE, rules, title=good), brand)
        self.assertFalse(is_verified_head_brand("乐可", ICE, rules))
        self.assertEqual(verified_brand_tier("乐可", ICE, "other", rules=rules), "other")
        self.assertEqual(
            verified_brand_tier("卡可", YOGURT, "other", rules=rules, title="卡可 CALY MIST 酸奶"),
            "head",
        )
        self.assertEqual(
            verified_brand_tier("MIST", YOGURT, "head", rules=rules, title="卡可 CALY MIST 酸奶"),
            "other",
        )
        self.assertEqual(
            verified_brand_tier("CALY MIST", YOGURT, "other", rules=rules,
                                title="卡可 CALY MIST 酸奶"),
            "head",
        )
        self.assertEqual(
            verified_brand_tier("星晨", YOGURT, "other", rules=rules,
                                title="星晨 0蔗糖 云朵 酸奶"),
            "head",
        )
        self.assertEqual(
            verified_brand_tier("星晨", YOGURT, "head", rules=rules,
                                title="星晨 其他系列 赠云朵 酸奶"),
            "other",
        )
        # Unbound categories retain existing strict whitelist promotion.
        self.assertEqual(
            verified_brand_tier("样牌", "合成-无绑定", "other", rules=rules, title="样牌 商品"),
            "head",
        )

    async def test_ledger_immediate_deferred_and_rejected_no_write(self):
        tmp = _tempdir(self)
        db = str(tmp / "p52.db")
        init_db(db)
        rules = _rules()
        good_title = "禾伊 经典乐可 牛奶脆筒雪糕 70g×10支 29.9元"
        bad_title = "禾伊 乐可 抹茶雪糕 70g×10支 29.9元"
        analysis = _analysis(ICE, "乐可")
        deal_good = _deal(good_title)
        deal_bad = _deal(bad_title)
        good = await evaluate_analysis(
            db_path=db, deal=deal_good, analysis=analysis, now=T0, dry_run=True,
            chat_id=OWNER, persist=True, event_id=101,
            cold_start_baselines=rules.cold_start_baselines, rules=rules,
            custom_categories=rules.custom_categories,
        )
        self.assertEqual(good.ledger_action, "appended")
        self.assertIsInstance(good.price_history_id, int)
        with closing(connect(db)) as conn:
            row = dict(conn.execute("SELECT * FROM price_history WHERE id = ?",
                                    (good.price_history_id,)).fetchone())
        self.assertEqual(row["brand_tier"], "head")
        self.assertEqual(analysis.brand_tier, "other")  # model field never mutated
        # rejected samples never write ledger/memory
        with closing(connect(db)) as conn:
            obs_before = conn.execute("SELECT COUNT(*) FROM price_memory_observations").fetchone()[0]
        rejected = await evaluate_analysis(
            db_path=db, deal=deal_bad, analysis=analysis, now=T0 + 1, dry_run=True,
            chat_id=OWNER, persist=True, event_id=102,
            cold_start_baselines=rules.cold_start_baselines, rules=rules,
            custom_categories=rules.custom_categories,
        )
        self.assertEqual(rejected.decision, "dropped_non_target")
        with closing(connect(db)) as conn:
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM price_history").fetchone()[0], 1)
            self.assertEqual(
                conn.execute("SELECT COUNT(*) FROM price_memory_observations").fetchone()[0],
                obs_before,
            )
        # deferred path: persist=False then persist_analysis_side_effects once
        deferred = await evaluate_analysis(
            db_path=db, deal=deal_good, analysis=_analysis(ICE, "禾伊"), now=T0 + 2,
            dry_run=True, chat_id=OWNER, persist=False, event_id=103,
            cold_start_baselines=rules.cold_start_baselines, rules=rules,
            custom_categories=rules.custom_categories,
        )
        self.assertEqual(deferred.ledger_action, "deferred")
        with closing(connect(db)) as conn:
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM price_history").fetchone()[0], 1)
        persist_analysis_side_effects(
            db, deal=deal_good, analysis=_analysis(ICE, "禾伊"), outcome=deferred,
            now=T0 + 2, event_id=103, rules=rules, custom_categories=rules.custom_categories,
        )
        self.assertEqual(deferred.ledger_action, "appended")
        with closing(connect(db)) as conn:
            row2 = dict(conn.execute("SELECT * FROM price_history WHERE id = ?",
                                     (deferred.price_history_id,)).fetchone())
        self.assertEqual(row2["brand_tier"], "head")
        # Direct quote append with bad title must not store head; analytics field untouched.
        calc_bad = compute_price(
            _analysis(ICE, "乐可"), title=bad_title, summary="",
            custom_categories=rules.custom_categories,
        )
        action, pid = append_price_history_quote(
            db, calc=calc_bad, analysis=_analysis(ICE, "乐可"), deal=deal_bad,
            now=T0 + 3, event_id=104, rules=rules,
            custom_categories=rules.custom_categories,
        )
        self.assertEqual(action, "appended")
        with closing(connect(db)) as conn:
            row3 = dict(conn.execute("SELECT * FROM price_history WHERE id = ?", (pid,)).fetchone())
        self.assertEqual(row3["brand_tier"], "other")
        self.assertEqual(
            verified_brand_tier("乐可", ICE, "head", rules=rules, title=bad_title), "other"
        )

    async def test_local_cohort_85_percent_threshold_and_ledger_eligibility(self):
        rules = _rules()
        title = "八可 牛奶冰淇淋 550g×2桶 49.9元"
        # 550g x 2 = 1100g = 2.2 jin; 49.9 / 2.2 = 22.6818 yuan/jin
        analysis = _analysis(
            ICE, "八可", series_or_product="牛奶冰淇淋", unit_spec_value=550,
            unit_spec_unit="g", packs_per_item=2, final_cash_price=49.9,
            evidence_quotes=["49.9元"], brand_tier="other",
        )
        calc = compute_price(analysis, title=title, summary="", custom_categories=rules.custom_categories)
        self.assertTrue(calc.ok, calc.invalid_reason)
        self.assertAlmostEqual(calc.effective_unit_price, 49.9 / 2.2, places=6)
        snap_hit = BenchmarkSnapshot(
            local_days=0, local_count=0, local_min_unit=None, local_avg_unit=None,
            cold_start=True, cohort_days=3, cohort_count=5, cohort_median_unit=30.0,
        )
        cls = classify_alert(
            calc=calc, benchmark=snap_hit, analysis=analysis, history_low="",
            cold_start_baselines=rules.cold_start_baselines, rules=rules, title=title,
        )
        self.assertEqual(cls.tier, "normal")
        self.assertEqual(cls.reasons, ["below_cohort_median_15"])
        self.assertEqual(cls.comparison_source, "local_cohort")
        snap_miss = BenchmarkSnapshot(
            local_days=0, local_count=0, local_min_unit=None, local_avg_unit=None,
            cold_start=True, cohort_days=3, cohort_count=5, cohort_median_unit=20.0,
        )
        cls2 = classify_alert(
            calc=calc, benchmark=snap_miss, analysis=analysis, history_low="",
            cold_start_baselines=rules.cold_start_baselines, rules=rules, title=title,
        )
        self.assertIsNone(cls2.tier)
        # Same low threshold with the restricted non-classic title must not promote head.
        bad_title = "禾伊 乐可 抹茶雪糕 70g×10支 29.9元"
        bad_analysis = _analysis(ICE, "乐可", series_or_product="抹茶雪糕")
        calc_bad = compute_price(
            bad_analysis, title=bad_title, summary="", custom_categories=rules.custom_categories
        )
        self.assertTrue(calc_bad.ok)
        cls_bad = classify_alert(
            calc=calc_bad, benchmark=BenchmarkSnapshot(
                local_days=0, local_count=0, local_min_unit=None, local_avg_unit=None,
                cold_start=True, cohort_days=3, cohort_count=5, cohort_median_unit=100.0,
            ), analysis=bad_analysis, history_low="",
            cold_start_baselines=rules.cold_start_baselines, rules=rules, title=bad_title,
        )
        self.assertIsNone(cls_bad.tier)


if __name__ == "__main__":
    unittest.main(verbosity=2)
