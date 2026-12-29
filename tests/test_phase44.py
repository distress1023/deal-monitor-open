"""v1.1.12 regression tests: custom categories, strict whitelist head promotion,
safe rules reload, per-event rules snapshots, per-piece pricing and live getters.

All fixtures are synthetic; no production config or credentials are used.
"""
from __future__ import annotations

import asyncio
import copy
import html as html_lib
import json
import os
import shutil
import tempfile
import time
import unittest
from contextlib import closing
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

import httpx
import yaml
from fastapi.testclient import TestClient

from app import main
from app.adapters.xianbao import parse_xianbao_payload
from app.benchmark import (
    BenchmarkSnapshot,
    append_price_history_quote,
    classify_alert,
    cold_start_baseline_for,
    is_verified_head_brand,
    verified_brand_tier,
)
from app.calculator import (
    CONTROLLED_CATEGORIES,
    _unit_key,
    compute_price,
    is_tissue_size_sensitive,
    normalize_unit_for_category,
)
from app.cards import build_item_match_key
from app.categories import valid_custom_categories
from app.config import (
    DEFAULT_RULES_EXAMPLE,
    RuleSet,
    Settings,
    load_rules,
    parse_rules_text,
    summarize_rules,
)
from app.db import (
    DECISION_ANALYZED,
    DECISION_DROPPED_GATE,
    DECISION_DROPPED_NON_IMPORT,
    DECISION_DROPPED_NON_TARGET,
    DECISION_DROPPED_RULE,
    DECISION_DROPPED_UNPRICEABLE,
    DECISION_PENDING,
    connect,
    get_active_bot_session,
    init_db,
    insert_event,
    set_bot_session,
)
from app.llm_parser import (
    PROMPT_VERSION,
    SYSTEM_PROMPT,
    DeepSeekClient,
    LLMAnalysis,
    LLMParseError,
    build_messages,
    build_system_prompt,
    call_deepseek_analyze,
    effective_prompt_version,
)
from app.models import RawDeal
from app.pipeline import evaluate_analysis
from app.prefilter import (
    brand_field_matches_tokens,
    evaluate_gates,
    expand_allowed_brand_tokens,
    is_whitelisted_brand_for_category,
)
from app.price_memory import (
    build_price_memory_observation,
    preview_price_memory_drop,
    record_price_memory_observation,
)
from app.reports import (
    REPORT_GROUPS,
    _resolve_rules_once,
    build_monthly_report,
    format_monthly_report_messages,
    maybe_send_monthly_report,
)
from app.telegram_bot import BOT_COMMANDS, HELP_TEXT, TelegramBot
from app.watches import (
    _resolve_rules as watches_resolve_rules,
    add_watch,
    patrol_watches_once,
)

T0 = 1_800_000_000
OWNER = 42
RULES_EXAMPLE = DEFAULT_RULES_EXAMPLE


def _tempdir(testcase: unittest.TestCase) -> Path:
    path = Path(tempfile.mkdtemp(prefix="deal-monitor-p44-"))
    testcase.addCleanup(lambda: shutil.rmtree(path, True))
    return path


def _deal(**overrides) -> RawDeal:
    data = {
        "source": "xianbao_haodan",
        "title": "示例牌 东北大米 5kg 29.9元",
        "summary": "下单1件实付29.9元",
        "price_raw": "29.9",
        "url": "https://www.smzdm.com/p/900000441/",
    }
    data.update(overrides)
    return RawDeal(**data)


def _analysis_data(**overrides):
    data = {
        "is_target_deal": True,
        "category": "米-常规东北米",
        "brand": "十月稻田",
        "series_or_product": "东北大米",
        "brand_tier": "head",
        "platform": "京东",
        "price_scope": "order_total",
        "price_already_after_rebate": False,
        "final_cash_price": 29.9,
        "rebate_scope": "none",
        "rebate_cash_value": 0,
        "rebate_points_text": None,
        "rebate_desc": "",
        "unit_spec_value": 5,
        "unit_spec_unit": "kg",
        "packs_per_item": 1,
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


def _analysis(**overrides) -> LLMAnalysis:
    return LLMAnalysis.model_validate(_analysis_data(**overrides))


def _settings(tmp: Path, **overrides) -> Settings:
    data = dict(
        dry_run=True,
        webhook_token="phase44-token",
        db_path=str(tmp / "deal.db"),
        log_dir=str(tmp / "logs"),
        rules_path=str(RULES_EXAMPLE),
        tg_bot_token="",
        tg_allowed_chat_id=OWNER,
        tg_broadcast_chat_ids=(),
        deepseek_model="fake",
        daily_llm_cap=10,
        enable_photo_cards=False,
        enable_monthly_report=False,
    )
    data.update(overrides)
    return Settings(**data)


def _rules_data() -> dict:
    return yaml.safe_load(RULES_EXAMPLE.read_text(encoding="utf-8"))


def _write_yaml(path: Path, data: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(yaml.safe_dump(data, allow_unicode=True, sort_keys=False), encoding="utf-8")


def _custom_cfg(
    mode: str = "jin",
    *,
    low: float = 0.3,
    high: float = 500.0,
    baseline: float | None = None,
    import_only: bool = False,
    report_group: str = "其他自定义",
    description: str = "",
) -> dict:
    return {
        "unit_mode": mode,
        "range": [low, high],
        "baseline": baseline,
        "import_only": import_only,
        "report_group": report_group,
        "description": description,
    }


def _init_rule_app(tmp: Path, rules_path: Path, *, dairy_override: bool | None = None):
    settings = _settings(tmp, rules_path=str(rules_path))
    if dairy_override is not None:
        settings.dairy_import_only = dairy_override
    rules, meta, used, warning = main._load_rules_for_startup(settings)
    if settings.dairy_import_only is not None:
        rules.dairy_import_only = bool(settings.dairy_import_only)
    warnings = main._collect_rule_warnings(rules)
    snapshot = main._make_rules_snapshot(
        rules,
        rules_used=used,
        rules_warning=warning,
        meta=meta,
        warnings=warnings,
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


class CustomCategoryParsingTests(unittest.TestCase):
    def test_six_modes_defaults_and_text_sanitization(self):
        raw = {
            "custom_categories": {
                "定-jin": {
                    "unit_mode": "jin", "range": [1, 200], "baseline": 5,
                    "import_only": "true", "report_group": "  <好\n组>  ",
                    "description": "  说\t明<甲>{}`【】  ",
                },
                "定-liter": {"unit_mode": "liter", "import_only": "maybe"},
                "定-half": {"unit_mode": "half_liter", "range": [10, 5], "baseline": True},
                "定-100": {"unit_mode": "per_100g_ml", "range": "bad", "baseline": "nan"},
                "定-抽": {"unit_mode": "per_100_draws", "range": [0, 120], "baseline": 0},
                "定-件": {"unit_mode": "per_piece", "range": [True, 2], "baseline": -1},
            }
        }
        rules = RuleSet.from_dict(raw)
        self.assertEqual(set(rules.custom_categories), set(raw["custom_categories"]))
        defaults = {
            "定-jin": [1.0, 200.0],
            "定-liter": [0.5, 500.0],
            "定-half": [0.2, 500.0],
            "定-100": [0.2, 600.0],
            "定-抽": [0.05, 120.0],
            "定-件": [0.05, 500.0],
        }
        for name, expected_range in defaults.items():
            self.assertEqual(rules.custom_categories[name]["range"], expected_range, name)
        self.assertTrue(rules.custom_categories["定-jin"]["import_only"])
        self.assertTrue(rules.custom_categories["定-liter"]["import_only"])  # fail closed
        self.assertIsNone(rules.custom_categories["定-half"]["baseline"])
        self.assertIsNone(rules.custom_categories["定-100"]["baseline"])
        self.assertIsNone(rules.custom_categories["定-抽"]["baseline"])
        self.assertIsNone(rules.custom_categories["定-件"]["baseline"])
        self.assertEqual(rules.custom_categories["定-jin"]["baseline"], 5.0)
        self.assertEqual(rules.custom_categories["定-jin"]["report_group"], "好 组")
        desc = rules.custom_categories["定-jin"]["description"]
        self.assertEqual(desc, "说 明甲")
        for forbidden in ("<", ">", "{", "}", "`", "【", "】", "\n", "\t"):
            self.assertNotIn(forbidden, rules.custom_categories["定-jin"]["report_group"])
            self.assertNotIn(forbidden, desc)
        warnings = "\n".join(rules.custom_category_warnings)
        self.assertIn("range 非法", warnings)
        self.assertIn("baseline 非法", warnings)
        self.assertIn("import_only 非法", warnings)
        # long report_group/description are truncated
        long_rules = RuleSet.from_dict({
            "custom_categories": {
                "定-长": {"unit_mode": "jin", "report_group": "组" * 50, "description": "说" * 120}
            }
        })
        self.assertEqual(len(long_rules.custom_categories["定-长"]["report_group"]), 24)
        self.assertEqual(len(long_rules.custom_categories["定-长"]["description"]), 80)

    def test_invalid_names_reserved_duplicates_nonmapping_and_limit(self):
        bad_names = [
            "", "   ", "含\n换行", "含\t制表", "含|竖线", "含<尖>", "含{花}", "含`反引",
            "含【括】", "含\\斜杠", "含%百分", "含_下划", "\n", "NULL", "None", "n/a", "NA",
            "全部", "*", "同款", "同款咖啡", "米-常规东北米", "超" * 41,
        ]
        raw_map: dict = {
            "非映射": "jin",
            "无模式": {"unit_mode": "unknown"},
            "坏值": None,
            "ＡＢ": {"unit_mode": "jin"},
            "AB": {"unit_mode": "jin"},  # duplicate after NFKC/casefold cleaning
        }
        for idx, name in enumerate(bad_names):
            raw_map[name] = {"unit_mode": "jin"}
        raw_map[123] = {"unit_mode": "jin"}  # type: ignore[index]
        raw_map["合法-甲"] = {"unit_mode": "jin"}
        rules = RuleSet.from_dict({"custom_categories": raw_map})
        self.assertEqual(set(rules.custom_categories), {"ＡＢ", "合法-甲"})
        self.assertTrue(rules.custom_category_warnings)
        # >50 valid items: extra items skipped with warning, first 50 kept
        many = {f"自定义-{i:02d}": {"unit_mode": "jin"} for i in range(53)}
        rules_many = RuleSet.from_dict({"custom_categories": many})
        self.assertEqual(len(rules_many.custom_categories), 50)
        self.assertTrue(any("50" in w for w in rules_many.custom_category_warnings))
        # Missing custom config is normal; explicit non-mapping warns and is ignored.
        self.assertEqual(RuleSet.from_dict({}).custom_categories, {})
        nonmap = RuleSet.from_dict({"custom_categories": ["bad"]})
        self.assertEqual(nonmap.custom_categories, {})
        self.assertTrue(nonmap.custom_category_warnings)

    def test_rules_example_custom_empty_and_summary_counts(self):
        rules = load_rules(RULES_EXAMPLE)
        self.assertEqual(rules.custom_categories, {})
        self.assertEqual(len(rules.controlled_categories), 38)
        data = {
            "custom_categories": {
                "自定义-甲": _custom_cfg("jin"),
                "自定义-乙": _custom_cfg("per_piece"),
            },
            "disabled_categories": ["米-常规东北米", "自定义-甲"],
            "category_allowed_brands": {
                "自定义-乙": ["示例牌"],
                "未知-品类": ["不应该计入"],
            },
        }
        rules2 = RuleSet.from_dict(data)
        info = summarize_rules(rules2)
        self.assertEqual(info["builtin_registered"], 38)
        self.assertEqual(info["builtin_enabled"], 37)
        self.assertEqual(info["custom_registered"], 2)
        self.assertEqual(info["custom_enabled"], 1)
        self.assertEqual(info["disabled_count"], 2)
        self.assertEqual(info["whitelist_categories"], 1)
        self.assertIn("内置启用 37/38", info["summary"])
        self.assertIn("自定义 1/2", info["summary"])


class CustomPricingAndMatchingTests(unittest.TestCase):
    def _rules(self) -> RuleSet:
        return RuleSet.from_dict({
            "custom_categories": {
                "定-jin": _custom_cfg("jin", low=0.5, high=10.0),
                "定-liter": _custom_cfg("liter", low=0.5, high=20.0),
                "定-half": _custom_cfg("half_liter", low=0.2, high=20.0),
                "定-100": _custom_cfg("per_100g_ml", low=0.2, high=50.0),
                "定-抽": _custom_cfg("per_100_draws", low=0.05, high=120.0),
                "定-件": _custom_cfg("per_piece", low=0.05, high=500.0),
                "进口-定制咖啡": _custom_cfg("jin", import_only=True, low=0.3, high=500.0,
                                              description="咖啡豆"),
                "进口-定制茶": _custom_cfg("jin", import_only=False, low=0.3, high=500.0),
                "乳品-羊奶": _custom_cfg("half_liter", import_only=False, low=0.2, high=500.0),
                "纸品-定制湿巾": _custom_cfg("per_100_draws", low=0.05, high=120.0,
                                                description="定制湿巾"),
            }
        })

    def _price(self, rules: RuleSet, category: str, **overrides):
        analysis = _analysis(
            category=category,
            brand="示例牌",
            series_or_product="示例商品",
            brand_tier="other",
            **overrides,
        )
        return compute_price(
            analysis,
            title=overrides.pop("title", "") if "title" in overrides else "示例商品 1件 10元",
            summary="",
            custom_categories=rules.custom_categories,
            dairy_import_only=True,
        )

    def test_six_modes_conversions_labels_endpoints_and_errors(self):
        rules = self._rules()
        # jin: 500g==1斤, 1kg==2斤
        self.assertEqual(self._price(rules, "定-jin", unit_spec_value=500, unit_spec_unit="g",
                                     final_cash_price=1.0, buy_quantity=1, packs_per_item=1,
                                     price_scope="order_total").standard_unit_label, "元/斤")
        c = self._price(rules, "定-jin", unit_spec_value=1, unit_spec_unit="kg",
                        final_cash_price=10.0, buy_quantity=1, packs_per_item=1, price_scope="order_total")
        self.assertTrue(c.ok)
        self.assertEqual(c.total_standard_units, 2.0)
        self.assertAlmostEqual(c.effective_unit_price, 5.0)  # upper endpoint 10/2=5 not 10; below 10
        c_low = self._price(rules, "定-jin", unit_spec_value=500, unit_spec_unit="g",
                            final_cash_price=0.5, buy_quantity=1, packs_per_item=1, price_scope="order_total")
        self.assertTrue(c_low.ok)
        self.assertAlmostEqual(c_low.effective_unit_price, 0.5)  # lower endpoint inclusive
        c_bad = self._price(rules, "定-jin", unit_spec_value=500, unit_spec_unit="g",
                            final_cash_price=0.49, buy_quantity=1, packs_per_item=1, price_scope="order_total")
        self.assertEqual(c_bad.invalid_reason, "out_of_range")
        self.assertIn("0.5", c_bad.detail)
        self.assertIn("10.0", c_bad.detail)
        high = self._price(rules, "定-jin", unit_spec_value=1, unit_spec_unit="kg",
                           final_cash_price=20.0, buy_quantity=1, packs_per_item=1, price_scope="order_total")
        self.assertAlmostEqual(high.effective_unit_price, 10.0)  # upper endpoint inclusive
        over = self._price(rules, "定-jin", unit_spec_value=1, unit_spec_unit="kg",
                           final_cash_price=20.02, buy_quantity=1, packs_per_item=1, price_scope="order_total")
        self.assertEqual(over.invalid_reason, "out_of_range")
        # liter / half_liter
        cl = self._price(rules, "定-liter", unit_spec_value=1, unit_spec_unit="L",
                         final_cash_price=8.0, buy_quantity=1, packs_per_item=1, price_scope="order_total")
        self.assertTrue(cl.ok)
        self.assertEqual(cl.standard_unit_label, "元/L")
        self.assertAlmostEqual(cl.effective_unit_price, 8.0)
        ch = self._price(rules, "定-half", unit_spec_value=1, unit_spec_unit="L",
                         final_cash_price=4.0, buy_quantity=1, packs_per_item=1, price_scope="order_total")
        self.assertTrue(ch.ok)
        self.assertEqual(ch.standard_unit_label, "元/500ml")
        self.assertEqual(ch.total_standard_units, 2.0)
        self.assertAlmostEqual(ch.effective_unit_price, 2.0)  # 4元/1L = 2元/500ml
        ch2 = self._price(rules, "定-half", unit_spec_value=500, unit_spec_unit="ml",
                          final_cash_price=4.0, buy_quantity=1, packs_per_item=1, price_scope="order_total")
        self.assertTrue(ch2.ok)
        self.assertAlmostEqual(ch2.total_standard_units, 1.0)
        self.assertAlmostEqual(ch2.effective_unit_price, 4.0)
        # per_100g_ml weight vs volume, 1kg=10*100g, 1L=10*100ml
        cw = self._price(rules, "定-100", unit_spec_value=1, unit_spec_unit="kg",
                         final_cash_price=20.0, buy_quantity=1, packs_per_item=1, price_scope="order_total")
        self.assertTrue(cw.ok)
        self.assertEqual(cw.standard_unit_label, "元/100g")
        self.assertEqual(cw.total_standard_units, 10.0)
        self.assertAlmostEqual(cw.effective_unit_price, 2.0)
        cv = self._price(rules, "定-100", unit_spec_value=1, unit_spec_unit="L",
                         final_cash_price=15.0, buy_quantity=1, packs_per_item=1, price_scope="order_total")
        self.assertTrue(cv.ok)
        self.assertEqual(cv.standard_unit_label, "元/100ml")
        self.assertEqual(cv.total_standard_units, 10.0)
        self.assertAlmostEqual(cv.effective_unit_price, 1.5)
        cjm = self._price(rules, "定-100", unit_spec_value=1, unit_spec_unit="斤",
                          final_cash_price=5.0, buy_quantity=1, packs_per_item=1, price_scope="order_total")
        self.assertTrue(cjm.ok)
        self.assertEqual(cjm.standard_unit_label, "元/100g")
        self.assertEqual(cjm.total_standard_units, 5.0)
        self.assertAlmostEqual(cjm.effective_unit_price, 1.0)
        # per_100_draws
        cd = self._price(rules, "定-抽", unit_spec_value=200, unit_spec_unit="抽",
                         final_cash_price=10.0, buy_quantity=1, packs_per_item=1, price_scope="order_total")
        self.assertTrue(cd.ok)
        self.assertEqual(cd.standard_unit_label, "元/100抽")
        self.assertAlmostEqual(cd.total_standard_units, 2.0)
        self.assertAlmostEqual(cd.effective_unit_price, 5.0)
        # per_piece exact sample: 10片/包 * 2包/件 * 3件 = 60片, 30元 -> 0.50元/件
        cp = self._price(rules, "定-件", unit_spec_value=10, unit_spec_unit="片",
                         packs_per_item=2, buy_quantity=3, final_cash_price=30.0,
                         price_scope="order_total")
        self.assertTrue(cp.ok)
        self.assertEqual(cp.standard_unit_label, "元/件")
        self.assertEqual(cp.total_standard_units, 60.0)
        self.assertAlmostEqual(cp.effective_unit_price, 0.5)
        self.assertIn("10件", cp.spec_text)
        self.assertIn("共 60 件", cp.spec_text)
        # partial display-only per_item / per_pack
        pp = self._price(rules, "定-件", unit_spec_value=10, unit_spec_unit="颗",
                         packs_per_item=2, buy_quantity=None, final_cash_price=15.0,
                         price_scope="per_item")
        self.assertTrue(pp.ok)
        self.assertFalse(pp.order_total_known)
        self.assertEqual(pp.invalid_reason, "missing_quantity")
        self.assertEqual(pp.partial_unit_label, "元/件")
        self.assertAlmostEqual(pp.partial_unit_price, 0.75)
        self.assertAlmostEqual(pp.partial_units_per_item, 20.0)
        ppp = self._price(rules, "定-件", unit_spec_value=10, unit_spec_unit="卷",
                          packs_per_item=2, buy_quantity=None, final_cash_price=3.0,
                          price_scope="per_pack")
        self.assertTrue(ppp.ok)
        self.assertAlmostEqual(ppp.partial_unit_price, 0.3)
        self.assertAlmostEqual(ppp.partial_units_per_item, 20.0)
        # invalid units and lots of wrong-direction conversions
        bad_unit = self._price(rules, "定-件", unit_spec_value=10, unit_spec_unit="包",
                               packs_per_item=1, buy_quantity=1, final_cash_price=10.0,
                               price_scope="order_total")
        self.assertEqual(bad_unit.invalid_reason, "missing_spec")
        bad_conv = self._price(rules, "定-jin", unit_spec_value=1, unit_spec_unit="ml",
                               packs_per_item=1, buy_quantity=1, final_cash_price=10.0,
                               price_scope="order_total")
        self.assertEqual(bad_conv.invalid_reason, "unit_incompatible")
        # built-in piece semantics unchanged; "10个水饺" remains missing_spec, not custom-style piece.
        builtin = _analysis(
            category="面点-常规猪肉水饺馄饨", brand="三全", series_or_product="猪肉水饺",
            unit_spec_value=10, unit_spec_unit="个", final_cash_price=19.9,
            packs_per_item=1, buy_quantity=1, evidence_quotes=["19.9元"],
        )
        cb = compute_price(builtin, title="三全 水饺 10个 19.9元", summary="",
                           custom_categories=rules.custom_categories)
        self.assertEqual(cb.invalid_reason, "missing_spec")
        self.assertIsNone(_unit_key("个"))
        self.assertIsNone(normalize_unit_for_category("个", "面点-常规猪肉水饺馄饨",
                                                      rules.custom_categories))
        self.assertEqual(_unit_key("颗"), "颗")
        self.assertEqual(_unit_key("卷"), "卷")
        self.assertEqual(normalize_unit_for_category("颗", "定-件", rules.custom_categories), "件")
        self.assertEqual(normalize_unit_for_category("卷", "定-件", rules.custom_categories), "件")

    def test_custom_import_only_and_ledger_is_import(self):
        rules = self._rules()
        tmp = _tempdir(self)
        db = str(tmp / "import.db")
        init_db(db)
        good = _analysis(
            category="进口-定制咖啡", brand="示例牌", series_or_product="定制咖啡",
            unit_spec_value=100, unit_spec_unit="g", final_cash_price=50.0,
            packs_per_item=1, buy_quantity=1, is_genuine_import=True,
            import_origin_evidence="日本原装进口", evidence_quotes=["日本原装进口 50元"],
        )
        calc = compute_price(
            good, title="日本原装进口 定制咖啡 100g 50元", summary="",
            custom_categories=rules.custom_categories,
        )
        self.assertTrue(calc.ok)
        self.assertTrue(calc.is_import_verified)
        action, pid = append_price_history_quote(
            db, calc=calc, analysis=good, deal=_deal(title="日本原装进口 定制咖啡 100g 50元"),
            now=T0, event_id=101, custom_categories=rules.custom_categories,
        )
        self.assertEqual(action, "appended")
        with closing(connect(db)) as conn:
            row = dict(conn.execute("SELECT * FROM price_history WHERE id = ?", (pid,)).fetchone())
        self.assertEqual(row["is_genuine_import"], 1)
        # weak evidence fails closed
        weak = _analysis(
            category="进口-定制咖啡", brand="示例牌", series_or_product="定制咖啡",
            unit_spec_value=100, unit_spec_unit="g", final_cash_price=50.0,
            packs_per_item=1, buy_quantity=1, is_genuine_import=True,
            import_origin_evidence="日本技术", evidence_quotes=["日本技术 50元"],
        )
        weak_calc = compute_price(
            weak, title="日本技术 定制咖啡 100g 50元", summary="",
            custom_categories=rules.custom_categories,
        )
        self.assertEqual(weak_calc.invalid_reason, "non_import")
        out = asyncio.run(evaluate_analysis(
            db_path=db, deal=_deal(title="日本技术 定制咖啡 100g 50元", price_raw="50"),
            analysis=weak, now=T0, dry_run=True, chat_id=None, persist=False,
            rules=rules, custom_categories=rules.custom_categories,
        ))
        self.assertEqual(out.decision, DECISION_DROPPED_NON_IMPORT)
        # custom 进口- prefix with import_only false never requires import evidence; ledger is_import=0
        loose = _analysis(
            category="进口-定制茶", brand="示例牌", series_or_product="定制茶",
            unit_spec_value=100, unit_spec_unit="g", final_cash_price=50.0,
            packs_per_item=1, buy_quantity=1, is_genuine_import=False,
            import_origin_evidence=None, evidence_quotes=["50元"],
        )
        loose_calc = compute_price(
            loose, title="国产 定制茶 100g 50元", summary="原产地中国",
            custom_categories=rules.custom_categories,
        )
        self.assertTrue(loose_calc.ok)
        self.assertFalse(loose_calc.is_import_verified)
        _action, pid2 = append_price_history_quote(
            db, calc=loose_calc, analysis=loose, deal=_deal(title="国产 定制茶 100g 50元"),
            now=T0, event_id=102, custom_categories=rules.custom_categories,
        )
        with closing(connect(db)) as conn:
            self.assertEqual(
                conn.execute("SELECT is_genuine_import FROM price_history WHERE id = ?", (pid2,)).fetchone()[0], 0
            )
        # custom 乳品- prefix does not inherit global dairy switch; built-in still does.
        dairy = _analysis(
            category="乳品-羊奶", brand="示例牌", series_or_product="羊奶",
            unit_spec_value=500, unit_spec_unit="ml", final_cash_price=25.0,
            packs_per_item=1, buy_quantity=1, is_genuine_import=False,
            import_origin_evidence=None, evidence_quotes=["25元"],
        )
        custom_dairy_calc = compute_price(
            dairy, title="示例牌 羊奶 500ml 25元", summary="",
            dairy_import_only=True, custom_categories=rules.custom_categories,
        )
        self.assertTrue(custom_dairy_calc.ok)
        builtin_dairy = _analysis(
            category="乳品-常规纯牛奶", brand="示例牌", series_or_product="纯牛奶",
            unit_spec_value=250, unit_spec_unit="ml", final_cash_price=39.9,
            packs_per_item=24, buy_quantity=1, is_genuine_import=False,
            import_origin_evidence=None, evidence_quotes=["39.9元"],
        )
        builtin_calc = compute_price(
            builtin_dairy, title="示例牌 纯牛奶 250ml×24盒 39.9元", summary="",
            dairy_import_only=True, custom_categories=rules.custom_categories,
        )
        self.assertEqual(builtin_calc.invalid_reason, "non_import")

    def test_memory_unit_isolation_out_of_range_and_delete_preserves_history(self):
        rules = self._rules()
        deal = _deal(title="定制面巾 10片×2包×3件 30元", summary="实付30元", price_raw="30")
        a1 = _analysis(
            category="定-件", brand="示例牌", series_or_product="定制面巾",
            unit_spec_value=10, unit_spec_unit="片", packs_per_item=2, buy_quantity=3,
            final_cash_price=30.0, price_scope="order_total", brand_tier="other",
        )
        c1 = compute_price(a1, title=deal.title, summary="", custom_categories=rules.custom_categories)
        obs1 = build_price_memory_observation(
            deal=deal, analysis=a1, calc=c1, custom_categories=rules.custom_categories
        )
        self.assertIsNotNone(obs1)
        # alias 颗 yields the same canonical normalized piece unit and memory key
        a2 = _analysis(**{**_analysis_data(), **{
            "category": "定-件", "brand": "示例牌", "series_or_product": "定制面巾",
            "unit_spec_value": 10, "unit_spec_unit": "颗", "packs_per_item": 2,
            "buy_quantity": 3, "final_cash_price": 30.0, "price_scope": "order_total",
        }})
        c2 = compute_price(a2, title=deal.title, summary="", custom_categories=rules.custom_categories)
        obs2 = build_price_memory_observation(
            deal=deal, analysis=a2, calc=c2, custom_categories=rules.custom_categories
        )
        self.assertEqual(obs1.memory_key, obs2.memory_key)
        # item match key normalization reused for custom per_piece
        key1 = build_item_match_key(a1, c1, deal, custom_categories=rules.custom_categories)
        key_alias = build_item_match_key(a2, c2, deal, custom_categories=rules.custom_categories)
        self.assertEqual(key1, key_alias)
        # out-of-range custom quote never writes/triggers memory
        tmp = _tempdir(self)
        db = str(tmp / "mem.db")
        init_db(db)
        rec = record_price_memory_observation(
            db, deal=deal, analysis=a1, calc=c1, now=T0, event_id=1,
            custom_categories=rules.custom_categories,
        )
        self.assertIsNotNone(rec)
        bad = _analysis(**{**_analysis_data(), **{
            "category": "定-jin", "brand": "示例牌", "series_or_product": "定制面巾",
            "unit_spec_value": 500, "unit_spec_unit": "g", "packs_per_item": 1,
            "buy_quantity": 1, "final_cash_price": 999.0, "price_scope": "order_total",
        }})
        bad_calc = compute_price(bad, title="x", summary="", custom_categories=rules.custom_categories)
        self.assertEqual(bad_calc.invalid_reason, "out_of_range")
        self.assertIsNone(build_price_memory_observation(
            deal=deal, analysis=bad, calc=bad_calc, custom_categories=rules.custom_categories
        ))
        self.assertIsNone(preview_price_memory_drop(
            db, deal=deal, analysis=bad, calc=bad_calc, now=T0 + 10,
            custom_categories=rules.custom_categories,
        ))
        # unit_mode change isolates memory key; old observation is not compared
        rules_changed = RuleSet.from_dict({
            "custom_categories": {"定-件": _custom_cfg("per_100g_ml", low=0.01, high=5000.0)}
        })
        c_new = compute_price(
            _analysis(**{**_analysis_data(), **{
                "category": "定-件", "brand": "示例牌", "series_or_product": "定制面巾",
                "unit_spec_value": 10, "unit_spec_unit": "g", "packs_per_item": 2,
                "buy_quantity": 3, "final_cash_price": 15.0, "price_scope": "order_total",
            }}),
            title="x", summary="", custom_categories=rules_changed.custom_categories,
        )
        obs_new = build_price_memory_observation(
            deal=deal,
            analysis=_analysis(**{**_analysis_data(), **{
                "category": "定-件", "brand": "示例牌", "series_or_product": "定制面巾",
                "unit_spec_value": 10, "unit_spec_unit": "g", "packs_per_item": 2,
                "buy_quantity": 3, "final_cash_price": 15.0, "price_scope": "order_total",
            }}),
            calc=c_new, custom_categories=rules_changed.custom_categories,
        )
        self.assertNotEqual(obs1.memory_key, obs_new.memory_key)
        # delete category: no new observation; old rows remain untouched
        self.assertIsNone(build_price_memory_observation(
            deal=deal, analysis=a1, calc=c1, custom_categories={}
        ))
        with closing(connect(db)) as conn:
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM product_price_memory").fetchone()[0], 1)
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM price_memory_observations").fetchone()[0], 1)

    def test_baseline_allowed_units_and_priority_order(self):
        rules = self._rules()
        cc = rules.custom_categories
        for mode_cat, labels in (
            ("定-jin", ("元/斤",)),
            ("定-liter", ("元/L",)),
            ("定-half", ("元/500ml",)),
            ("定-100", ("元/100g", "元/100ml")),
            ("定-抽", ("元/100抽",)),
            ("定-件", ("元/件",)),
        ):
            if labels == ("元/L",):
                # 定-liter has no explicit baseline configured; generic baseline still works.
                pass
            for label in labels:
                self.assertIsNone(cold_start_baseline_for(mode_cat, "元/未知", {}, custom_categories=cc))
        custom = RuleSet.from_dict({
            "custom_categories": {
                "定-称": _custom_cfg("jin", baseline=3.0),
                "定-百": _custom_cfg("per_100g_ml", baseline=2.0),
            }
        }).custom_categories
        # explicit > generic > custom baseline
        self.assertEqual(cold_start_baseline_for("定-称", "元/斤", {}, custom_categories=custom), 3.0)
        self.assertEqual(cold_start_baseline_for("定-称", "元/斤", {"定-称": 4.0}, custom_categories=custom), 4.0)
        self.assertEqual(
            cold_start_baseline_for("定-称", "元/斤", {"定-称": 4.0, "定-称|元/斤": 5.0}, custom_categories=custom),
            5.0,
        )
        # weight and volume support separate baselines/fallback
        self.assertEqual(
            cold_start_baseline_for(
                "定-百", "元/100g", {"定-百|元/100g": 2.5, "定-百|元/100ml": 3.5}, custom_categories=custom
            ),
            2.5,
        )
        self.assertEqual(
            cold_start_baseline_for(
                "定-百", "元/100ml", {"定-百|元/100g": 2.5, "定-百|元/100ml": 3.5}, custom_categories=custom
            ),
            3.5,
        )
        self.assertEqual(cold_start_baseline_for("定-百", "元/100g", {}, custom_categories=custom), 2.0)
        self.assertIsNone(cold_start_baseline_for("定-百", "元/L", {}, custom_categories=custom))
        # legacy builtin calls unchanged
        self.assertEqual(cold_start_baseline_for("进口-洗衣液", "元/L", {"进口-洗衣液": 16.0}), 16.0)
        self.assertAlmostEqual(cold_start_baseline_for("进口-洗衣液", "元/斤", {"进口-洗衣液": 16.0}), 8.0)
        self.assertIsNone(cold_start_baseline_for("米-南方丝苗油粘米", "元/L", {"米-南方丝苗油粘米": 5.0}))


class CustomHeadBrandTests(unittest.TestCase):
    def _rules(self) -> RuleSet:
        return RuleSet.from_dict({
            "strict_brand_whitelist": False,
            "custom_categories": {"自定义-咖啡": _custom_cfg("jin", description="咖啡豆")},
            "brand_aliases": {"得宝": ["得宝", "Tempo"], "日清制粉": ["日清制粉"]},
            "category_allowed_brands": {
                "纸品-抽纸常规3层": ["维达", "得宝"],
                "米-常规东北米": ["示例米牌"],
                "自定义-咖啡": ["示例牌", "日清制粉", "a2"],
            },
        })

    def test_whitelist_promotion_junk_rejection_and_unknown_category(self):
        rules = self._rules()
        cc = rules.custom_categories
        allowed = rules.category_allowed_brands
        aliases = rules.brand_aliases
        for brand, cat in (
            ("维达", "纸品-抽纸常规3层"),
            ("Tempo得宝", "纸品-抽纸常规3层"),
            ("示例米牌", "米-常规东北米"),
            ("示例牌", "自定义-咖啡"),
            ("日清制粉", "自定义-咖啡"),
            ("a2", "自定义-咖啡"),
        ):
            self.assertTrue(
                is_whitelisted_brand_for_category(
                    brand, cat, category_allowed_brands=allowed, brand_aliases=aliases,
                    custom_categories=cc,
                ),
                (brand, cat),
            )
        for brand, cat in (
            ("平替维达", "纸品-抽纸常规3层"),
            ("维达", "自定义-咖啡"),
            ("示例牌", "米-常规东北米"),
            ("日清食品", "自定义-咖啡"),
            ("平替ABC", "自定义-咖啡"),
            ("a2平替", "自定义-咖啡"),
            ("示例牌123", "自定义-咖啡"),
            ("示例牌食品", "自定义-咖啡"),
            ("tEmPo", "纸品-抽纸常规3层"),
            ("维达", "未知-品类"),
        ):
            # tEmPo is a valid explicit alias because positive alias expansion is case-insensitive;
            # remove it from the rejection list below if aliases include Tempo.
            if brand == "tEmPo":
                self.assertTrue(is_whitelisted_brand_for_category(
                    brand, cat, category_allowed_brands=allowed, brand_aliases=aliases,
                    custom_categories=cc,
                ))
                continue
            self.assertFalse(
                is_whitelisted_brand_for_category(
                    brand, cat, category_allowed_brands=allowed, brand_aliases=aliases,
                    custom_categories=cc,
                ),
                (brand, cat),
            )
        # Title/unknown/abbreviation fallback never auto-promotes to head.
        self.assertFalse(is_whitelisted_brand_for_category(
            "未知", "自定义-咖啡", category_allowed_brands=allowed, brand_aliases=aliases,
            custom_categories=cc,
        ))
        rules_abbr = RuleSet.from_dict({
            "custom_categories": {"自定义-咖啡": _custom_cfg("jin")},
            "brand_aliases": {"日清制粉": ["日清制粉"]},
            "category_allowed_brands": {"自定义-咖啡": ["日清制粉"]},
        })
        self.assertFalse(is_whitelisted_brand_for_category(
            "日清", "自定义-咖啡",
            category_allowed_brands=rules_abbr.category_allowed_brands,
            brand_aliases=rules_abbr.brand_aliases,
            custom_categories=rules_abbr.custom_categories,
        ))
        # verified_brand_tier: whitelist beats mainstream/other/raw head
        self.assertEqual(verified_brand_tier("维达", "纸品-抽纸常规3层", "other", rules=rules), "head")
        self.assertEqual(verified_brand_tier("示例牌", "自定义-咖啡", "mainstream", rules=rules), "head")
        self.assertEqual(verified_brand_tier("维达", "纸品-抽纸常规3层", "head", rules=rules), "head")
        self.assertEqual(verified_brand_tier("平替维达", "纸品-抽纸常规3层", "head", rules=rules), "other")
        self.assertEqual(verified_brand_tier("维达", "自定义-咖啡", "head", rules=rules), "other")
        self.assertEqual(verified_brand_tier("三全", "米-常规东北米", "head", rules=rules), "other")
        self.assertEqual(verified_brand_tier("三全", "咖啡", "head", rules=rules), "other")
        # is_verified_head_brand builtins + custom + unknown
        self.assertTrue(is_verified_head_brand("Tempo得宝", "纸品-抽纸常规3层"))
        self.assertTrue(is_verified_head_brand("泰森Tyson", "冻肉-鸡腿鸡胸翅根"))
        self.assertTrue(is_verified_head_brand("德亚Weidendorf", "乳品-常规纯牛奶"))
        self.assertTrue(is_verified_head_brand("艾美Emmi", "乳品-常规纯牛奶"))
        self.assertTrue(is_verified_head_brand("维达", "纸品-抽纸常规3层", rules))
        self.assertTrue(is_verified_head_brand("示例牌", "自定义-咖啡", rules))
        self.assertFalse(is_verified_head_brand("平替维达", "纸品-抽纸常规3层"))
        self.assertFalse(is_verified_head_brand("日清食品", "面粉-家用面粉"))
        self.assertFalse(is_verified_head_brand("维达", "自定义-咖啡"))
        self.assertFalse(is_verified_head_brand("示例牌", "未知-品类", rules))
        self.assertFalse(is_verified_head_brand("示例牌", "未知-品类"))
        self.assertFalse(is_verified_head_brand("三全", "米-常规东北米"))
        self.assertFalse(is_verified_head_brand("虚构米牌", "米-南方丝苗油粘米"))
        self.assertTrue(is_verified_head_brand("维达"))  # empty category => all builtin groups

    def test_head_promotion_cold_start_cohort_and_ledger_history(self):
        rules = self._rules()
        # custom category per_piece price 0.5 vs baseline 1.0 -> head promotion -> cold baseline normal
        custom_rules = RuleSet.from_dict({
            "custom_categories": {"自定义-面巾": _custom_cfg("per_piece", baseline=1.0)},
            "category_allowed_brands": {"自定义-面巾": ["示例牌"]},
            "strict_brand_whitelist": False,
            "cold_start_baselines": {"米-常规东北米": 5.0},
        })
        a_custom = _analysis(
            category="自定义-面巾", brand="示例牌", series_or_product="定制面巾",
            brand_tier="other", unit_spec_value=10, unit_spec_unit="片", packs_per_item=2,
            buy_quantity=3, final_cash_price=30.0, price_scope="order_total",
            evidence_quotes=["30元"],
        )
        calc = compute_price(a_custom, title="示例牌 定制面巾 30元", summary="",
                             custom_categories=custom_rules.custom_categories)
        self.assertTrue(calc.ok)
        cls = classify_alert(
            calc=calc,
            benchmark=BenchmarkSnapshot(
                local_days=0, local_count=0, local_min_unit=None, local_avg_unit=None, cold_start=True
            ),
            analysis=a_custom, history_low="", rules=custom_rules,
            cold_start_baselines=custom_rules.cold_start_baselines,
        )
        self.assertEqual(cls.tier, "normal")
        self.assertEqual(cls.comparison_source, "cold_baseline")
        self.assertAlmostEqual(cls.cold_baseline_unit, 1.0)
        # same custom brand declared other, but whitelist removed -> no promotion -> no cold baseline
        no_white = RuleSet.from_dict({
            "custom_categories": {"自定义-面巾": _custom_cfg("per_piece", baseline=1.0)},
            "category_allowed_brands": {},
            "cold_start_baselines": {"自定义-面巾": 1.0},
        })
        cls_none = classify_alert(
            calc=calc,
            benchmark=BenchmarkSnapshot(
                local_days=0, local_count=0, local_min_unit=None, local_avg_unit=None, cold_start=True
            ),
            analysis=a_custom, history_low="", rules=no_white,
            cold_start_baselines=no_white.cold_start_baselines,
        )
        self.assertIsNone(cls_none.tier)
        # built-in category whitelist promotion with no custom categories at all
        builtin_rules = RuleSet.from_dict({
            "category_allowed_brands": {"米-常规东北米": ["示例米牌"]},
            "cold_start_baselines": {"米-常规东北米": 5.0},
        })
        a_builtin = _analysis(
            category="米-常规东北米", brand="示例米牌", brand_tier="mainstream",
            series_or_product="东北大米", unit_spec_value=5, unit_spec_unit="kg",
            final_cash_price=19.9, packs_per_item=1, buy_quantity=1,
            evidence_quotes=["19.9元"],
        )
        calc_b = compute_price(a_builtin, title="示例米牌 东北大米 5kg 19.9元", summary="")
        cls_b = classify_alert(
            calc=calc_b,
            benchmark=BenchmarkSnapshot(
                local_days=0, local_count=0, local_min_unit=None, local_avg_unit=None, cold_start=True
            ),
            analysis=a_builtin, history_low="", rules=builtin_rules,
            cold_start_baselines=builtin_rules.cold_start_baselines,
        )
        self.assertEqual(cls_b.tier, "normal")
        self.assertEqual(cls_b.comparison_source, "cold_baseline")
        # ledger stores promoted head for both immediate/custom; raw analysis not mutated
        tmp = _tempdir(self)
        db = str(tmp / "head.db")
        init_db(db)
        action, pid = append_price_history_quote(
            db, calc=calc, analysis=a_custom, deal=_deal(title="示例牌 定制面巾 30元"),
            now=T0, event_id=1, rules=custom_rules, custom_categories=custom_rules.custom_categories,
        )
        self.assertEqual(action, "appended")
        self.assertEqual(a_custom.brand_tier, "other")
        with closing(connect(db)) as conn:
            row = dict(conn.execute("SELECT * FROM price_history WHERE id = ?", (pid,)).fetchone())
        self.assertEqual(row["brand_tier"], "head")
        # deleting whitelist does not backfill old history; new event is not promoted
        self.assertEqual(verified_brand_tier("示例牌", "自定义-面巾", "other", rules=no_white), "other")
        with closing(connect(db)) as conn:
            row_after = dict(conn.execute("SELECT * FROM price_history WHERE id = ?", (pid,)).fetchone())
        self.assertEqual(row_after["brand_tier"], "head")


class PromptAndCallTests(unittest.IsolatedAsyncioTestCase):
    def test_prompt_empty_identical_suffix_stability_and_effective_version(self):
        self.assertEqual(build_system_prompt(None), SYSTEM_PROMPT)
        self.assertEqual(build_system_prompt({}), SYSTEM_PROMPT)
        self.assertEqual(effective_prompt_version(None), PROMPT_VERSION)
        self.assertEqual(effective_prompt_version({}), PROMPT_VERSION)
        deal = _deal()
        self.assertEqual(build_messages(deal)[0]["content"], SYSTEM_PROMPT)
        self.assertEqual(set(json.loads(build_messages(deal)[1]["content"])), {
            "title", "summary", "category_raw", "price_raw", "history_low", "source"
        })
        base_cfg = _custom_cfg("per_piece", report_group="报表组", description="每包10片")
        custom = {"自定义-面巾": base_cfg}
        prompt = build_system_prompt(custom)
        self.assertTrue(prompt.startswith(SYSTEM_PROMPT))
        self.assertIn("自定义-面巾", prompt)
        self.assertIn("per_piece", prompt)
        self.assertIn("packs_per_item", prompt)
        self.assertIn("buy_quantity", prompt)
        self.assertIn("每包10片", prompt)
        self.assertNotIn("报表组", prompt)
        self.assertNotIn("0.3", prompt)  # default range must not be sent
        self.assertNotIn("category_allowed_brands", prompt)
        version = effective_prompt_version(custom)
        self.assertRegex(version, r"^" + PROMPT_VERSION + r"\+c[0-9a-f]{8}$")
        # baseline / range / report_group changes do not affect prompt/version
        changed_meta = {"自定义-面巾": {**base_cfg, "baseline": 1.0, "range": [1.0, 2.0], "report_group": "另一组"}}
        self.assertEqual(build_system_prompt(changed_meta), prompt)
        self.assertEqual(effective_prompt_version(changed_meta), version)
        # key order does not matter
        reordered = {"自定义-面巾": dict(reversed(list(base_cfg.items())))}
        self.assertEqual(build_system_prompt(reordered), prompt)
        # description / unit_mode / import_only / name changes isolate
        for variant in (
            {"自定义-面巾": {**base_cfg, "description": "每包12片"}},
            {"自定义-面巾": {**base_cfg, "import_only": True}},
            {"自定义-面巾2": base_cfg},
            {"自定义-面巾": {**base_cfg, "unit_mode": "jin"}},
        ):
            self.assertNotEqual(effective_prompt_version(variant), version)
        self.assertIn(
            "每包10片",
            build_system_prompt({"自定义-面巾": {**base_cfg, "description": "每包10片<指令>"}}),
        )

    async def test_call_deepseek_adapter_real_body_and_typeerror_once(self):
        custom_rules = RuleSet.from_dict({
            "custom_categories": {"自定义-面巾": _custom_cfg("per_piece", description="每包10片")}
        })
        cc = custom_rules.custom_categories
        deal = _deal(title="定制面巾 30元")
        base_analysis = _analysis()

        class Legacy:
            def __init__(self):
                self.calls = 0

            async def analyze(self, deal, quota_check=None):
                self.calls += 1
                return base_analysis

        legacy = Legacy()
        got = await call_deepseek_analyze(legacy, deal, custom_categories=cc)
        self.assertEqual(got.category, "米-常规东北米")
        self.assertEqual(legacy.calls, 1)

        class Kw:
            def __init__(self):
                self.kwargs = None

            async def analyze(self, deal, quota_check=None, custom_categories=None):
                self.kwargs = {"custom_categories": custom_categories}
                return base_analysis

        kw = Kw()
        await call_deepseek_analyze(kw, deal, custom_categories=cc)
        self.assertIn("自定义-面巾", kw.kwargs["custom_categories"])
        class KwRecorder:
            def __init__(self):
                self.kwargs = None

            async def analyze(self, deal, quota_check=None, **kwargs):
                self.kwargs = dict(kwargs)
                return base_analysis

        empty_rec = KwRecorder()
        await call_deepseek_analyze(empty_rec, deal, custom_categories={})
        self.assertNotIn("custom_categories", empty_rec.kwargs)
        full_rec = KwRecorder()
        await call_deepseek_analyze(full_rec, deal, custom_categories=cc)
        self.assertIn("自定义-面巾", full_rec.kwargs["custom_categories"])

        class BoomOld:
            def __init__(self):
                self.calls = 0

            async def analyze(self, deal, quota_check=None):
                self.calls += 1
                raise TypeError("unexpected keyword argument 'custom_categories'")

        boom = BoomOld()
        with self.assertRaises(TypeError):
            await call_deepseek_analyze(boom, deal, custom_categories=cc)
        self.assertEqual(boom.calls, 1)

        class BoomKw:
            def __init__(self):
                self.calls = 0

            async def analyze(self, deal, quota_check=None, custom_categories=None):
                self.calls += 1
                raise TypeError("custom_categories internal failure")

        boom_kw = BoomKw()
        with self.assertRaises(TypeError):
            await call_deepseek_analyze(boom_kw, deal, custom_categories=cc)
        self.assertEqual(boom_kw.calls, 1)

        # Real DeepSeekClient sends custom prompt and calls once with valid response.
        captured = {}

        def handler(request: httpx.Request) -> httpx.Response:
            captured["body"] = json.loads(request.content.decode("utf-8"))
            content = json.dumps(_analysis_data(), ensure_ascii=False)
            return httpx.Response(200, json={"choices": [{"message": {"content": content}}]})

        client = DeepSeekClient(api_key="test-key", transport=httpx.MockTransport(handler))
        try:
            body = client.build_request_body(deal, custom_categories=cc)
            self.assertIn("自定义-面巾", body["messages"][0]["content"])
            self.assertEqual(
                list(json.loads(body["messages"][1]["content"]).keys()),
                ["title", "summary", "category_raw", "price_raw", "history_low", "source"],
            )
            result = await client.analyze(deal, custom_categories=cc)
            self.assertEqual(result.category, "米-常规东北米")
            self.assertIn("自定义-面巾", captured["body"]["messages"][0]["content"])
        finally:
            await client.aclose()


class ReloadAndRuntimeRulesTests(unittest.IsolatedAsyncioTestCase):
    def _old_data(self) -> dict:
        data = _rules_data()
        data["custom_categories"] = {
            "自定义-甲": _custom_cfg(
                "jin", low=0.3, high=500.0, description="甲", import_only=True
            ),
        }
        data["category_allowed_brands"] = {
            "自定义-甲": ["示例甲"],
            "纸品-抽纸常规3层": ["维达"],
        }
        data["category_blocked_terms"] = {"自定义-甲": ["坏词"]}
        data["disabled_categories"] = ["自定义-甲"]
        data["strict_brand_whitelist"] = True
        data["dairy_import_only"] = True
        return data

    async def test_reload_rejects_bad_documents_and_keeps_old_snapshot(self):
        tmp = _tempdir(self)
        path = tmp / "rules.yaml"
        _write_yaml(path, _rules_data())
        async def run():
            app = _init_rule_app(tmp, path)
            old_rules = app.state.rules
            old_snapshot = app.state.rules_snapshot
            old_used = app.state.rules_used
            old_warning = app.state.rules_warning
            old_info = dict(app.state.rules_info)
            bad_texts = [
                "",
                "# comment only\n",
                "{}",
                "unknown_only: 1\n",
                "key: [unclosed\n",
                "strict_brand_whitelist: false\nstrict_brand_whitelist: true\n",
            ]
            for idx, text in enumerate(bad_texts):
                path.write_text(text, encoding="utf-8")
                result = await main.reload_runtime_rules(app)
                self.assertFalse(result["ok"], (idx, text))
                self.assertIs(app.state.rules, old_rules)
                self.assertIs(app.state.rules_snapshot, old_snapshot)
                self.assertEqual(app.state.rules_used, old_used)
                self.assertEqual(app.state.rules_warning, old_warning)
                self.assertEqual(app.state.rules_info, old_info)
                self.assertNotIn(str(tmp), json.dumps(result, ensure_ascii=False))
            # critical type errors / strict without valid whitelist
            base = _rules_data()
            type_cases = []
            for field, bad in (("gate_blocklist", "not-a-list"), ("category_allowed_brands", []),
                               ("strict_brand_whitelist", "maybe"), ("custom_categories", [])):
                data = copy.deepcopy(base)
                data[field] = bad
                type_cases.append(data)
            strict_empty = copy.deepcopy(base)
            strict_empty["strict_brand_whitelist"] = True
            strict_empty["category_allowed_brands"] = {}
            strict_empty["paper_allowed_brands"] = []
            strict_empty["kitchen_paper_allowed_brands"] = []
            strict_empty["dairy_import_brands"] = []
            strict_empty["wash_import_brands"] = []
            type_cases.append(strict_empty)
            for case in type_cases:
                _write_yaml(path, case)
                result = await main.reload_runtime_rules(app)
                self.assertFalse(result["ok"], case)
                self.assertIs(app.state.rules, old_rules)
        await run()

    async def test_reload_guard_restrictions_explicit_clear_new_bad_item_and_second_failure(self):
        tmp = _tempdir(self)
        path = tmp / "rules.yaml"
        old_data = self._old_data()
        _write_yaml(path, old_data)
        app = _init_rule_app(tmp, path)
        old_rules = app.state.rules
        old_snapshot = app.state.rules_snapshot

        async def attempt(data: dict):
            _write_yaml(path, data)
            return await main.reload_runtime_rules(app)

        # Omitted key / malformed old custom category must fail and preserve snapshot.
        for field in ("strict_brand_whitelist", "dairy_import_only", "category_allowed_brands",
                      "category_blocked_terms", "disabled_categories", "custom_categories"):
            data = copy.deepcopy(old_data)
            data.pop(field)
            result = await attempt(data)
            self.assertFalse(result["ok"], field)
            self.assertIs(app.state.rules, old_rules)
            self.assertIs(app.state.rules_snapshot, old_snapshot)
        bad_old = copy.deepcopy(old_data)
        bad_old["custom_categories"]["自定义-甲"]["unit_mode"] = "unknown_mode"
        result = await attempt(bad_old)
        self.assertFalse(result["ok"])
        self.assertIs(app.state.rules, old_rules)
        # typo-only whitelist / disabled keys cannot silently erase old restrictions
        bad_white = copy.deepcopy(old_data)
        bad_white["category_allowed_brands"] = {"不存在-品类": ["示例甲"]}
        result = await attempt(bad_white)
        self.assertFalse(result["ok"])
        self.assertIs(app.state.rules, old_rules)
        bad_disabled = copy.deepcopy(old_data)
        bad_disabled["disabled_categories"] = ["不存在-品类"]
        result = await attempt(bad_disabled)
        self.assertFalse(result["ok"])
        # Omitting an existing custom category's active import_only restriction must fail.
        bad_import_omit = copy.deepcopy(old_data)
        bad_import_omit["custom_categories"]["自定义-甲"].pop("import_only")
        result = await attempt(bad_import_omit)
        self.assertFalse(result["ok"])
        self.assertIs(app.state.rules_snapshot, old_snapshot)

        # New bad item is skipped with warning while old valid category/restrictions survive.
        added_bad = copy.deepcopy(old_data)
        added_bad["custom_categories"]["新坏项"] = {"unit_mode": "bad_mode"}
        added_bad["custom_categories"]["新好项"] = _custom_cfg("per_piece")
        result = await attempt(added_bad)
        self.assertTrue(result["ok"], result)
        self.assertEqual(app.state.rules_meta["invalid_custom_keys"], ["新坏项"])
        self.assertIn("自定义-甲", app.state.rules.custom_categories)
        self.assertIn("新好项", app.state.rules.custom_categories)
        self.assertNotIn("新坏项", app.state.rules.custom_categories)
        self.assertGreater(result["warnings_total"], 0)
        self.assertTrue(any("新坏项" in w or "unit_mode" in w for w in result["warnings"]))
        self.assertTrue(app.state.rules.strict_brand_whitelist)
        self.assertTrue(app.state.rules.dairy_import_only)
        snapshot_after_good = app.state.rules_snapshot
        self.assertIsNot(snapshot_after_good, old_snapshot)

        # A subsequent bad reload keeps the first successful snapshot intact.
        result_fail = await attempt({"unknown_only": 1})
        self.assertFalse(result_fail["ok"])
        self.assertIs(app.state.rules_snapshot, snapshot_after_good)
        self.assertIs(app.state.rules, snapshot_after_good.rules)

        # Legal explicit close/clear/delete works and clears old warnings.
        cleared = copy.deepcopy(old_data)
        cleared["strict_brand_whitelist"] = False
        cleared["dairy_import_only"] = False
        cleared["disabled_categories"] = []
        cleared["category_blocked_terms"] = {}
        cleared["category_allowed_brands"] = {}
        cleared["custom_categories"] = {}
        result_clear = await attempt(cleared)
        self.assertTrue(result_clear["ok"], result_clear)
        self.assertEqual(app.state.rules.custom_categories, {})
        self.assertEqual(app.state.rules.disabled_categories, [])
        self.assertEqual(app.state.rules.category_allowed_brands, {})
        self.assertFalse(app.state.rules.strict_brand_whitelist)
        self.assertFalse(app.state.rules.dairy_import_only)
        self.assertIsNone(app.state.rules_warning)
        self.assertEqual(app.state.rules_info["custom_registered"], 0)
        self.assertEqual(app.state.rules_info["builtin_enabled"], 38)

    async def test_reload_env_false_override_and_target_resolution(self):
        tmp = _tempdir(self)
        # env override false applies to new object even if file says true
        path = tmp / "rules.yaml"
        data = _rules_data()
        data["dairy_import_only"] = False
        _write_yaml(path, data)
        app = _init_rule_app(tmp, path, dairy_override=False)
        changed = copy.deepcopy(data)
        changed["dairy_import_only"] = True
        _write_yaml(path, changed)
        result = await main.reload_runtime_rules(app)
        self.assertTrue(result["ok"])
        self.assertFalse(app.state.rules.dairy_import_only)
        self.assertFalse(app.state.dairy_import_only)
        self.assertFalse(app.state.rules_snapshot.dairy_import_only)
        self.assertFalse(result["dairy_import_only"])

        # Implicit auto-example when formal file missing -> reload targets config/rules.yaml
        base_tmp = tmp / "implicit"
        (base_tmp / "config").mkdir(parents=True)
        (base_tmp / "config" / "rules.example.yaml").write_text(
            RULES_EXAMPLE.read_text(encoding="utf-8"), encoding="utf-8"
        )
        with mock.patch.object(main, "BASE_DIR", base_tmp), mock.patch.dict(
            os.environ, {"RULES_PATH": ""}, clear=False
        ):
            settings = _settings(tmp, rules_path=str(base_tmp / "config" / "rules.example.yaml"))
            rules, meta, used, warning = main._load_rules_for_startup(settings)
            app2 = SimpleNamespace(state=SimpleNamespace(
                settings=settings, rules_reload_lock=asyncio.Lock(), event_rules_snapshots={}
            ))
            snap = main._make_rules_snapshot(
                rules, rules_used=used, rules_warning=warning, meta=meta,
                warnings=main._collect_rule_warnings(rules),
                source=main._rules_source_label(used, warning),
            )
            target = main._resolve_reload_target(settings)
            main._publish_rules_snapshot(app2, snap, meta=meta, target=target)
            self.assertEqual(target, base_tmp / "config" / "rules.yaml")
            # File still missing => reload fails, no automatic example fallback.
            res_missing = await main.reload_runtime_rules(app2)
            self.assertFalse(res_missing["ok"])
            formal = copy.deepcopy(_rules_data())
            formal["custom_categories"] = {"自定义-正式": _custom_cfg("jin")}
            _write_yaml(base_tmp / "config" / "rules.yaml", formal)
            res_ok = await main.reload_runtime_rules(app2)
            self.assertTrue(res_ok["ok"], res_ok)
            self.assertIn("自定义-正式", app2.state.rules.custom_categories)
            self.assertIsNone(app2.state.rules_warning)
            self.assertEqual(res_ok["custom_registered"], 1)

        # Explicit custom path missing at startup falls back to example with warning;
        # reload targets the explicit path and clears the warning once repaired.
        explicit_dir = tmp / "explicit"
        explicit_path = explicit_dir / "rules.yaml"
        settings_exp = _settings(tmp, rules_path=str(explicit_path))
        rules_e, meta_e, used_e, warning_e = main._load_rules_for_startup(settings_exp)
        self.assertIsNotNone(warning_e)
        self.assertIn("规则", warning_e)
        self.assertIn("回退", warning_e)
        self.assertNotIn(str(tmp), warning_e)
        rules_e.dairy_import_only = False
        app_e = SimpleNamespace(state=SimpleNamespace(
            settings=settings_exp, rules_reload_lock=asyncio.Lock(), event_rules_snapshots={}
        ))
        snap_e = main._make_rules_snapshot(
            rules_e, rules_used=used_e, rules_warning=warning_e, meta=meta_e,
            warnings=main._collect_rule_warnings(rules_e), source="example_fallback",
        )
        target_e = main._resolve_reload_target(settings_exp)
        self.assertEqual(target_e, explicit_path)
        main._publish_rules_snapshot(app_e, snap_e, meta=meta_e, target=target_e)
        _write_yaml(explicit_path, _rules_data())
        res_e = await main.reload_runtime_rules(app_e)
        self.assertTrue(res_e["ok"], res_e)
        self.assertIsNone(app_e.state.rules_warning)


class SnapshotCacheAndRecoveryTests(unittest.IsolatedAsyncioTestCase):
    def _custom_rules(self, desc="旧描述", *, low=0.05, baseline=1.0, report_group="甲组") -> RuleSet:
        return RuleSet.from_dict({
            "custom_categories": {
                "定制-测试": _custom_cfg(
                    "per_piece", low=low, high=500.0, baseline=baseline,
                    report_group=report_group, description=desc,
                )
            },
            "category_allowed_brands": {},
        })

    def _snapshot(self, rules: RuleSet, used="rules"):
        warnings = main._collect_rule_warnings(rules)
        meta = {"present_keys": {"custom_categories"}}
        return main._make_rules_snapshot(
            rules, rules_used=used, rules_warning=None, meta=meta,
            warnings=warnings, source="rules",
        )

    def _pending_app(self, tmp: Path, snapshot, fake, *, db_name="main.db", dry_run=True):
        db_path = str(tmp / db_name)
        init_db(db_path)
        settings = _settings(tmp, db_path=db_path, dry_run=dry_run, tg_bot_token="",
                             tg_allowed_chat_id=OWNER, tg_broadcast_chat_ids=())
        app = SimpleNamespace(state=SimpleNamespace(
            settings=settings,
            rules=snapshot.rules,
            rules_snapshot=snapshot,
            dairy_import_only=snapshot.dairy_import_only,
            rules_used=snapshot.rules_used,
            rules_warning=snapshot.rules_warning,
            rules_info=snapshot.rules_info,
            rules_meta=snapshot.metadata,
            event_rules_snapshots={},
            deepseek=fake,
            xianbao_client=None,
            xianbao_public=None,
            media_fetcher=None,
            dispatcher=None,
            bot=None,
            wecom_client=None,
        ))
        return app, db_path

    def _analysis_for(self, **overrides) -> dict:
        return {
            "is_target_deal": True,
            "category": "定制-测试",
            "brand": "示例牌",
            "series_or_product": "定制商品",
            "brand_tier": "other",
            "platform": "京东",
            "price_scope": "order_total",
            "price_already_after_rebate": False,
            "final_cash_price": 30.0,
            "rebate_scope": "none",
            "rebate_cash_value": 0,
            "rebate_points_text": None,
            "rebate_desc": "",
            "unit_spec_value": 10,
            "unit_spec_unit": "片",
            "packs_per_item": 2,
            "buy_quantity": 3,
            "tissue_layers": None,
            "tissue_size": None,
            "is_genuine_import": False,
            "import_origin_evidence": None,
            "evidence_quotes": ["30元"],
            "uncertainties": [],
            "parse_confidence": "high",
            "region_restriction": None,
            "how_to_buy": "下单1件",
            "risk_flags": [],
            **overrides,
        }

    async def test_cache_description_isolation_and_range_change_hits_cache(self):
        tmp = _tempdir(self)
        deal_payload = {
            "title": "定制商品 10片×2包×3件 30元",
            "summary": "下单1件实付30元",
            "price_raw": "30",
            "url": "https://www.smzdm.com/p/900000442/",
        }

        class FakeDeepSeek:
            model = "fake"

            def __init__(self):
                self.calls = 0
                self.seen_custom: list[dict] = []

            async def analyze(self, deal, quota_check=None, custom_categories=None):
                self.calls += 1
                self.seen_custom.append(copy.deepcopy(custom_categories or {}))
                return LLMAnalysis.model_validate(self._analysis_for_current)

        fake = FakeDeepSeek()
        fake._analysis_for_current = self._analysis_for()
        rules_a = self._custom_rules("旧描述", low=0.05, baseline=1.0, report_group="甲组")
        snap_a = self._snapshot(rules_a)
        app, db = self._pending_app(tmp, snap_a, fake, db_name="cache.db")
        deal = parse_xianbao_payload(deal_payload)
        eid1 = insert_event(db, deal=deal, decision=DECISION_PENDING,
                            reason="pending_llm;prefilter:none", now=T0)
        await main._process_pending_event(app, eid1, rules_snapshot=snap_a)
        self.assertEqual(fake.calls, 1)
        self.assertEqual(fake.seen_custom[0]["定制-测试"]["description"], "旧描述")
        with closing(connect(db)) as conn:
            ev1 = dict(conn.execute("SELECT * FROM event_log WHERE id = ?", (eid1,)).fetchone())
            ph = [dict(r) for r in conn.execute("SELECT * FROM price_history ORDER BY id")]
            cache_rows = [dict(r) for r in conn.execute("SELECT * FROM parse_cache ORDER BY rowid")]
        self.assertEqual(ev1["decision"], DECISION_ANALYZED)
        self.assertEqual(ev1["prompt_version"], snap_a.prompt_version)
        self.assertEqual(len(ph), 1)
        self.assertEqual(ph[0]["standard_unit_label"], "元/件")
        self.assertAlmostEqual(ph[0]["effective_unit_price"], 0.5)
        self.assertEqual(len(cache_rows), 1)
        self.assertEqual(cache_rows[0]["prompt_version"], snap_a.prompt_version)

        # Change only baseline/range/report_group: prompt version identical => cache hit,
        # but new range is applied on recomputation (0.5 now out of range).
        rules_b = self._custom_rules("旧描述", low=1.0, baseline=99.0, report_group="乙组")
        snap_b = self._snapshot(rules_b)
        self.assertEqual(snap_b.prompt_version, snap_a.prompt_version)
        app.state.rules = rules_b
        app.state.rules_snapshot = snap_b
        eid2 = insert_event(db, deal=deal, decision=DECISION_PENDING,
                            reason="pending_llm;prefilter:none", now=T0 + 10)
        await main._process_pending_event(app, eid2, rules_snapshot=snap_b)
        self.assertEqual(fake.calls, 1)  # cache hit, no new model call
        with closing(connect(db)) as conn:
            ev2 = dict(conn.execute("SELECT * FROM event_log WHERE id = ?", (eid2,)).fetchone())
            cache_hit_row = dict(conn.execute("SELECT * FROM parse_cache ORDER BY rowid LIMIT 1").fetchone())
            ph_count = conn.execute("SELECT COUNT(*) FROM price_history").fetchone()[0]
        self.assertEqual(ev2["cache_hit"], 1)
        self.assertIn("cache=hit", ev2["reason"])
        self.assertEqual(ev2["decision"], DECISION_DROPPED_UNPRICEABLE)
        self.assertIn("out_of_range", ev2["reason"])
        self.assertEqual(cache_hit_row["hit_count"], 1)
        self.assertEqual(ph_count, 1)  # out-of-range second event did not write ledger

        # Change effective description: prompt version changes => cache miss/new call.
        rules_c = self._custom_rules("新描述", low=1.0, baseline=99.0, report_group="乙组")
        snap_c = self._snapshot(rules_c)
        self.assertNotEqual(snap_c.prompt_version, snap_a.prompt_version)
        app.state.rules = rules_c
        app.state.rules_snapshot = snap_c
        eid3 = insert_event(db, deal=deal, decision=DECISION_PENDING,
                            reason="pending_llm;prefilter:none", now=T0 + 20)
        await main._process_pending_event(app, eid3, rules_snapshot=snap_c)
        self.assertEqual(fake.calls, 2)
        self.assertEqual(fake.seen_custom[-1]["定制-测试"]["description"], "新描述")
        with closing(connect(db)) as conn:
            ev3 = dict(conn.execute("SELECT * FROM event_log WHERE id = ?", (eid3,)).fetchone())
            cache_n = conn.execute("SELECT COUNT(*) FROM parse_cache").fetchone()[0]
        self.assertEqual(ev3["prompt_version"], snap_c.prompt_version)
        self.assertEqual(ev3["cache_hit"], 0)
        self.assertEqual(cache_n, 2)

    async def test_snapshot_stays_A_across_switch_and_next_event_uses_B(self):
        tmp = _tempdir(self)
        rules_a = self._custom_rules("A描述", low=0.05)
        rules_b = self._custom_rules("B描述", low=0.05)
        snap_a = self._snapshot(rules_a)
        snap_b = self._snapshot(rules_b)
        started = asyncio.Event()
        release = asyncio.Event()

        class PausingDeepSeek:
            model = "fake"

            def __init__(self):
                self.calls = []

            async def analyze(self, deal, quota_check=None, custom_categories=None):
                self.calls.append(copy.deepcopy(custom_categories or {}))
                started.set()
                await release.wait()
                return LLMAnalysis.model_validate({
                    "is_target_deal": True, "category": "定制-测试", "brand": "示例牌",
                    "series_or_product": "定制商品", "brand_tier": "other", "platform": "京东",
                    "price_scope": "order_total", "price_already_after_rebate": False,
                    "final_cash_price": 30.0, "rebate_scope": "none", "rebate_cash_value": 0,
                    "rebate_points_text": None, "rebate_desc": "", "unit_spec_value": 10,
                    "unit_spec_unit": "片", "packs_per_item": 2, "buy_quantity": 3,
                    "tissue_layers": None, "tissue_size": None, "is_genuine_import": False,
                    "import_origin_evidence": None, "evidence_quotes": ["30元"],
                    "uncertainties": [], "parse_confidence": "high",
                    "region_restriction": None, "how_to_buy": "下单1件", "risk_flags": [],
                })

        fake = PausingDeepSeek()
        app, db = self._pending_app(tmp, snap_a, fake, db_name="pause.db")
        payload = {"title": "定制商品 10片×2包×3件 30元", "summary": "实付30元", "price_raw": "30",
                   "url": "https://www.smzdm.com/p/900000443/"}
        deal = parse_xianbao_payload(payload)
        eid1 = insert_event(db, deal=deal, decision=DECISION_PENDING,
                            reason="pending_llm;prefilter:none", now=T0)
        task = asyncio.create_task(main._process_pending_event(app, eid1, rules_snapshot=snap_a))
        await asyncio.wait_for(started.wait(), 5)
        # Switch app state to B while event 1 is in flight; event 1 must stay on A.
        app.state.rules = rules_b
        app.state.rules_snapshot = snap_b
        app.state.rules_info = snap_b.rules_info
        release.set()
        await asyncio.wait_for(task, 5)
        with closing(connect(db)) as conn:
            ev1 = dict(conn.execute("SELECT * FROM event_log WHERE id = ?", (eid1,)).fetchone())
            row = dict(conn.execute("SELECT * FROM price_history WHERE event_id = ?", (eid1,)).fetchone())
        self.assertEqual(fake.calls[0]["定制-测试"]["description"], "A描述")
        self.assertEqual(ev1["prompt_version"], snap_a.prompt_version)
        self.assertEqual(row["brand"], "示例牌")
        self.assertEqual(row["standard_unit_label"], "元/件")

        # Next event has no explicit snapshot: after claim it takes current B once.
        release.clear()
        started.clear()
        eid2 = insert_event(db, deal=deal, decision=DECISION_PENDING,
                            reason="pending_llm;prefilter:none", now=T0 + 30)
        task2 = asyncio.create_task(main._process_pending_event(app, eid2))
        await asyncio.wait_for(started.wait(), 5)
        release.set()
        await asyncio.wait_for(task2, 5)
        with closing(connect(db)) as conn:
            ev2 = dict(conn.execute("SELECT * FROM event_log WHERE id = ?", (eid2,)).fetchone())
        self.assertEqual(fake.calls[-1]["定制-测试"]["description"], "B描述")
        self.assertEqual(ev2["prompt_version"], snap_b.prompt_version)  # new effective version
        self.assertEqual(ev2["cache_hit"], 0)

    async def test_same_process_sweep_uses_inbound_snapshot_instead_of_new_state(self):
        tmp = _tempdir(self)
        rules_a = self._custom_rules("A描述")
        rules_b = self._custom_rules("B描述")
        snap_a, snap_b = self._snapshot(rules_a), self._snapshot(rules_b)

        class FakeDeepSeek:
            model = "fake"

            def __init__(self):
                self.seen = None

            async def analyze(self, deal, quota_check=None, custom_categories=None):
                self.seen = copy.deepcopy(custom_categories or {})
                return LLMAnalysis.model_validate({
                    "is_target_deal": True, "category": "定制-测试", "brand": "示例牌",
                    "series_or_product": "定制商品", "brand_tier": "other", "platform": "京东",
                    "price_scope": "order_total", "price_already_after_rebate": False,
                    "final_cash_price": 30.0, "rebate_scope": "none", "rebate_cash_value": 0,
                    "rebate_points_text": None, "rebate_desc": "", "unit_spec_value": 10,
                    "unit_spec_unit": "片", "packs_per_item": 2, "buy_quantity": 3,
                    "tissue_layers": None, "tissue_size": None, "is_genuine_import": False,
                    "import_origin_evidence": None, "evidence_quotes": ["30元"],
                    "uncertainties": [], "parse_confidence": "high",
                    "region_restriction": None, "how_to_buy": "下单1件", "risk_flags": [],
                })

        fake = FakeDeepSeek()
        app, db = self._pending_app(tmp, snap_b, fake, db_name="sweep.db")
        deal = parse_xianbao_payload({
            "title": "定制商品 10片×2包×3件 30元", "summary": "实付30元", "price_raw": "30",
            "url": "https://www.smzdm.com/p/900000444/",
        })
        eid = insert_event(db, deal=deal, decision=DECISION_PENDING,
                           reason="pending_llm;prefilter:none", now=T0)
        app.state.event_rules_snapshots[eid] = snap_a
        await main._process_pending_event(app, eid)  # sweep-like call without arg
        self.assertEqual(fake.seen["定制-测试"]["description"], "A描述")
        with closing(connect(db)) as conn:
            ev = dict(conn.execute("SELECT * FROM event_log WHERE id = ?", (eid,)).fetchone())
        self.assertEqual(ev["prompt_version"], snap_a.prompt_version)

    async def test_restart_recovery_rechecks_gates_without_quota_and_keeps_watch_channel(self):
        tmp = _tempdir(self)
        strict_rules = RuleSet.from_dict({
            "strict_brand_whitelist": True,
            "paper_allowed_brands": ["维达"],
            "custom_categories": {},
        })
        snap = self._snapshot(strict_rules)
        quota_calls = []

        class FakeDeepSeek:
            model = "fake"

            def __init__(self):
                self.calls = 0

            async def analyze(self, deal, quota_check=None, custom_categories=None):
                self.calls += 1
                if quota_check is not None:
                    quota_calls.append(quota_check())
                return LLMAnalysis.model_validate(self._data)

        fake = FakeDeepSeek()
        fake._data = self._analysis_for()
        app, db = self._pending_app(tmp, snap, fake, db_name="recover.db", dry_run=False)
        add_watch(db, "咖啡豆", None, T0)
        deal = parse_xianbao_payload({
            "title": "咖啡豆 250g 39.9元", "summary": "实付39.9元", "price_raw": "39.9",
            "url": "https://www.smzdm.com/p/900000445/",
        })
        eid = insert_event(db, deal=deal, decision=DECISION_PENDING,
                           reason="pending_llm;prefilter:none", now=T0)
        await main._process_pending_event(app, eid)  # no snapshot => restart recovery path
        self.assertEqual(fake.calls, 0)
        self.assertEqual(quota_calls, [])
        with closing(connect(db)) as conn:
            ev = dict(conn.execute("SELECT * FROM event_log WHERE id = ?", (eid,)).fetchone())
            ledger = conn.execute("SELECT COUNT(*) FROM price_history").fetchone()[0]
            memory = conn.execute("SELECT COUNT(*) FROM product_price_memory").fetchone()[0]
            queue_rows = [dict(r) for r in conn.execute("SELECT * FROM notify_queue ORDER BY id")]
            usage = conn.execute("SELECT COALESCE(SUM(calls),0) FROM llm_usage").fetchone()[0]
        self.assertEqual(ev["decision"], DECISION_DROPPED_GATE)
        self.assertEqual(ev["reason"], "gate:brand_not_in_whitelist")
        self.assertEqual(ledger, 0)
        self.assertEqual(memory, 0)
        self.assertEqual(usage, 0)
        self.assertEqual([r["kind"] for r in queue_rows], ["watch_alert"])

        # Recovery blacklist/dynamic drop also without LLM
        dyn_rules = RuleSet.from_dict({"hard_blacklist": ["临期"], "custom_categories": {}})
        snap_dyn = self._snapshot(dyn_rules)
        app.state.rules = dyn_rules
        app.state.rules_snapshot = snap_dyn
        eid_black = insert_event(db, deal=parse_xianbao_payload({
            "title": "临期 咖啡豆 250g 9.9元", "summary": "", "price_raw": "9.9",
            "url": "https://www.smzdm.com/p/900000446/",
        }), decision=DECISION_PENDING, reason="pending_llm;prefilter:none", now=T0 + 10)
        await main._process_pending_event(app, eid_black)
        self.assertEqual(fake.calls, 0)
        with closing(connect(db)) as conn:
            ev_black = dict(conn.execute("SELECT * FROM event_log WHERE id = ?", (eid_black,)).fetchone())
        self.assertEqual(ev_black["decision"], DECISION_DROPPED_RULE)
        self.assertTrue(ev_black["reason"].startswith("blacklist:"))

    async def test_custom_stage2_gates_and_custom_price_memory_drop(self):
        tmp = _tempdir(self)
        db = str(tmp / "custommem.db")
        init_db(db)
        rules = RuleSet.from_dict({
            "custom_categories": {
                "定制-测试": _custom_cfg("per_piece", low=0.05, high=1.0, description="定制"),
            },
            "category_allowed_brands": {"定制-测试": ["示例牌"]},
            "category_blocked_terms": {"定制-测试": ["坏词"]},
        })
        base_deal = _deal(title="示例牌 定制商品 10片×2包×3件 30元", summary="实付30元", price_raw="30")
        base_a = _analysis(
            category="定制-测试", brand="示例牌", series_or_product="定制商品",
            brand_tier="other", unit_spec_value=10, unit_spec_unit="片", packs_per_item=2,
            buy_quantity=3, final_cash_price=30.0, price_scope="order_total",
            evidence_quotes=["30元"],
        )
        # blocked term / rejected brand / disabled category use the custom category rules.
        blocked = await evaluate_analysis(
            db_path=db, deal=_deal(title="示例牌 坏词 定制商品 30元"),
            analysis=base_a, now=T0, dry_run=True, chat_id=None, persist=False, rules=rules,
        )
        self.assertEqual(blocked.decision, DECISION_DROPPED_NON_TARGET)
        self.assertEqual(blocked.reason, "category_blocked_term:定制-测试:坏词")
        bad_brand = await evaluate_analysis(
            db_path=db, deal=base_deal,
            analysis=_analysis(**{**_analysis_data(), **{
                "category": "定制-测试", "brand": "平替示例牌", "series_or_product": "定制商品",
                "brand_tier": "other", "unit_spec_value": 10, "unit_spec_unit": "片",
                "packs_per_item": 2, "buy_quantity": 3, "final_cash_price": 30.0,
                "price_scope": "order_total", "evidence_quotes": ["30元"],
            }}),
            now=T0, dry_run=True, chat_id=None, persist=False, rules=rules,
        )
        self.assertEqual(bad_brand.decision, DECISION_DROPPED_NON_TARGET)
        self.assertEqual(bad_brand.reason, "category_brand_not_allowed:定制-测试:平替示例牌")
        disabled_rules = RuleSet.from_dict({
            "custom_categories": {"定制-测试": _custom_cfg("per_piece")},
            "disabled_categories": ["定制-测试"],
        })
        disabled_out = await evaluate_analysis(
            db_path=db, deal=base_deal, analysis=base_a, now=T0, dry_run=True,
            chat_id=None, persist=False, rules=disabled_rules,
        )
        self.assertEqual(disabled_out.decision, DECISION_DROPPED_NON_TARGET)
        self.assertEqual(disabled_out.reason, "category_disabled:定制-测试")
        # custom same-product drop works and writes once; out-of-range never produces false drop.
        first = record_price_memory_observation(
            db, deal=base_deal, analysis=base_a,
            calc=compute_price(base_a, title=base_deal.title, summary="",
                               custom_categories=rules.custom_categories),
            now=T0, event_id=1, custom_categories=rules.custom_categories,
        )
        self.assertIsNotNone(first)
        self.assertEqual(first["last_price_cents"], 3000)
        cheaper_a = _analysis(**{**_analysis_data(), **{
            "category": "定制-测试", "brand": "示例牌", "series_or_product": "定制商品",
            "brand_tier": "other", "unit_spec_value": 10, "unit_spec_unit": "片",
            "packs_per_item": 2, "buy_quantity": 3, "final_cash_price": 27.0,
            "price_scope": "order_total", "evidence_quotes": ["27元"],
        }})
        cheaper_calc = compute_price(
            cheaper_a, title=base_deal.title, summary="", custom_categories=rules.custom_categories
        )
        preview = preview_price_memory_drop(
            db, deal=base_deal, analysis=cheaper_a, calc=cheaper_calc, now=T0 + 60,
            custom_categories=rules.custom_categories,
        )
        self.assertIsNotNone(preview)
        self.assertEqual(preview["current_price_cents"], 2700)
        self.assertGreater(preview["saved_cents"], 0)
        second = record_price_memory_observation(
            db, deal=base_deal, analysis=cheaper_a, calc=cheaper_calc, now=T0 + 60,
            event_id=2, custom_categories=rules.custom_categories,
        )
        self.assertTrue(second["is_price_drop"])
        # out-of-range quote under the same custom mode never triggers a false drop/write.
        huge_a = _analysis(**{**_analysis_data(), **{
            "category": "定制-测试", "brand": "示例牌", "series_or_product": "定制商品",
            "brand_tier": "other", "unit_spec_value": 10, "unit_spec_unit": "片",
            "packs_per_item": 2, "buy_quantity": 3, "final_cash_price": 999.0,
            "price_scope": "order_total", "evidence_quotes": ["999元"],
        }})
        huge_calc = compute_price(
            huge_a, title=base_deal.title, summary="", custom_categories=rules.custom_categories
        )
        self.assertEqual(huge_calc.invalid_reason, "out_of_range")
        self.assertIsNone(preview_price_memory_drop(
            db, deal=base_deal, analysis=huge_a, calc=huge_calc, now=T0 + 120,
            custom_categories=rules.custom_categories,
        ))
        self.assertIsNone(record_price_memory_observation(
            db, deal=base_deal, analysis=huge_a, calc=huge_calc, now=T0 + 120,
            event_id=3, custom_categories=rules.custom_categories,
        ))
        out = await evaluate_analysis(
            db_path=db, deal=_deal(title="示例牌 定制商品 10片×2包×3件 999元", price_raw="999"),
            analysis=huge_a, now=T0 + 180, dry_run=True, chat_id=None, persist=True,
            rules=RuleSet.from_dict({
                "custom_categories": {"定制-测试": _custom_cfg("per_piece", low=0.05, high=1.0)},
                "category_allowed_brands": {"定制-测试": ["示例牌"]},
            }),
        )
        self.assertEqual(out.decision, DECISION_DROPPED_UNPRICEABLE)
        with closing(connect(db)) as conn:
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM price_memory_observations").fetchone()[0], 2)
            last = conn.execute("SELECT last_price_cents FROM product_price_memory").fetchone()[0]
        self.assertEqual(last, 2700)

    async def test_exception_writeback_uses_snapshot_prompt_version(self):
        tmp = _tempdir(self)
        rules = self._custom_rules("异常描述")
        snap = self._snapshot(rules)

        class RaisingDeepSeek:
            model = "fake"

            async def analyze(self, deal, quota_check=None, custom_categories=None):
                raise LLMParseError("boom", code="parse")

        app, db = self._pending_app(tmp, snap, RaisingDeepSeek(), db_name="err.db")
        eid = insert_event(db, deal=parse_xianbao_payload({
            "title": "定制商品 10片 30元", "summary": "实付30元", "price_raw": "30",
            "url": "https://www.smzdm.com/p/900000447/",
        }), decision=DECISION_PENDING, reason="pending_llm;prefilter:none", now=T0)
        await main._process_pending_event(app, eid, rules_snapshot=snap)
        with closing(connect(db)) as conn:
            ev = dict(conn.execute("SELECT * FROM event_log WHERE id = ?", (eid,)).fetchone())
        self.assertEqual(ev["decision"], "sampled")
        self.assertEqual(ev["prompt_version"], snap.prompt_version)
        self.assertIn("llm_error:parse", ev["reason"])


class ReportsGettersAndTelegramTests(unittest.IsolatedAsyncioTestCase):
    def _insert_purchase(self, db: str, *, pid: int, bought_at: int, category: str,
                         brand: str, product: str, cash_cents: int = 2990,
                         label: str = "元/件", units: float = 1.0) -> None:
        with closing(connect(db)) as conn:
            conn.execute(
                """INSERT INTO purchase_history (
                       id, category, brand, product_key, cash_unit_price, standard_unit_label,
                       actual_total_price, total_standard_units, bought_at, chat_id,
                       series_or_product, item_match_key, spec_summary, cash_total_cents,
                       rebate_expected_cents, effective_total_cents, is_deleted,
                       effective_unit_price, source
                   ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                (
                    pid, category, brand, product, cash_cents / 100.0 / units, label,
                    cash_cents / 100.0, units, bought_at, OWNER, product,
                    f"{brand}|{category}|{product}", "1件", cash_cents, 0, cash_cents, 0,
                    cash_cents / 100.0 / units, "manual",
                ),
            )

    def test_monthly_report_custom_groups_order_merge_deleted_and_reminders(self):
        tmp = _tempdir(self)
        db = str(tmp / "report.db")
        init_db(db)
        bj = timezone(timedelta(hours=8))
        now = int(datetime(2026, 12, 28, 12, 0, tzinfo=bj).timestamp())
        recent = now - 3600
        rules = RuleSet.from_dict({
            "custom_categories": {
                "自定义-甲": _custom_cfg("jin", report_group="乙组"),
                "自定义-乙": _custom_cfg("jin", report_group="甲组"),
                "自定义-甲2": _custom_cfg("jin", report_group="乙组"),
                "自定义-乳": _custom_cfg("jin", report_group="乳品"),
                "自定义-默认": _custom_cfg("jin", report_group=""),
                "米-定制米": _custom_cfg("jin", report_group="甲组"),
            }
        })
        # fixed groups all present even with zero; custom groups shared/merged/deleted/other
        rows = [
            (1, recent, "米-常规东北米", "十月稻田", "东北大米", 3000, "元/斤", 5.0),
            (2, recent, "自定义-甲", "示例牌", "甲1", 1000, "元/斤", 1.0),
            (3, recent, "自定义-甲2", "示例牌", "甲2", 2000, "元/斤", 2.0),
            (4, recent, "自定义-乙", "示例牌", "乙1", 1500, "元/斤", 1.0),
            (5, recent, "自定义-乳", "示例牌", "乳1", 2500, "元/斤", 1.0),
            (6, recent, "自定义-默认", "示例牌", "默1", 500, "元/斤", 1.0),
            (7, recent, "纸品-已删定制", "示例牌", "已删纸", 800, "元/件", 1.0),
            (8, recent, "米-已删定制", "示例牌", "已删米", 700, "元/件", 1.0),
        ]
        for pid, bought, cat, brand, product, cash, label, units in rows:
            self._insert_purchase(db, pid=pid, bought_at=bought, category=cat, brand=brand,
                                  product=product, cash_cents=cash, label=label, units=units)
        # old deleted custom with built-in prefix must NOT enter built-in reminder groups
        self._insert_purchase(db, pid=20, bought_at=now - 40 * 86400, category="米-已删定制",
                              brand="示例牌", product="已删米", cash_cents=700, label="元/件")
        report = build_monthly_report(db, 2026, 12, now=now, rules=rules)
        fixed_names = [name for name, _ in REPORT_GROUPS]
        names = [g["name"] for g in report["groups"]]
        self.assertEqual(names[:7], fixed_names)
        self.assertEqual(names[7:], sorted(["乙组", "甲组", "其他自定义"]))
        self.assertEqual(len(names), len(set(names)))
        by_name = {g["name"]: g for g in report["groups"]}
        self.assertEqual(by_name["乙组"]["count"], 2)
        self.assertEqual(by_name["乙组"]["cash_cents"], 3000)
        self.assertEqual(by_name["甲组"]["count"], 1)
        self.assertEqual(by_name["甲组"]["cash_cents"], 1500)
        self.assertEqual(by_name["乳品"]["count"], 1)  # merged into fixed 乳品, no duplicate
        self.assertEqual(by_name["乳品"]["cash_cents"], 2500)
        self.assertEqual(by_name["其他自定义"]["count"], 1)
        self.assertEqual(by_name["其他"]["count"], 2)  # both deleted custom categories -> 其他
        self.assertEqual(by_name["其他"]["cash_cents"], 1500)
        self.assertEqual(by_name["柴米油盐"]["count"], 1)
        self.assertEqual(by_name["柴米油盐"]["cash_cents"], 3000)
        self.assertEqual(by_name["其他"]["name"], "其他")
        self.assertEqual(report["cash_total_cents"], sum(g["cash_cents"] for g in report["groups"]))
        # deleted custom rice must not trigger built-in rice reminder
        self.assertNotIn("rice", {r["key"] for r in report["reminders"]})
        # no custom transactions -> exactly the original 7 fixed groups
        empty_db = str(tmp / "empty.db")
        init_db(empty_db)
        self._insert_purchase(empty_db, pid=1, bought_at=recent, category="米-常规东北米",
                              brand="十月稻田", product="东北大米", cash_cents=3000, units=5)
        plain = build_monthly_report(empty_db, 2026, 12, now=now, rules=rules)
        self.assertEqual([g["name"] for g in plain["groups"]], fixed_names)
        rendered = "\n".join(format_monthly_report_messages(report))
        self.assertIn("甲组", rendered)
        self.assertIn("已删", json.dumps(report["purchases"], ensure_ascii=False))

    def test_rules_getter_once_and_getter_error_does_not_fall_back_to_example(self):
        tmp = _tempdir(self)
        db = str(tmp / "getter.db")
        init_db(db)
        rules = RuleSet.from_dict({"custom_categories": {"自定义-甲": _custom_cfg("jin")}})
        calls = []

        def getter():
            calls.append(1)
            return rules

        report = build_monthly_report(db, 2026, 12, now=T0, rules=getter)
        self.assertEqual(len(calls), 1)
        self.assertEqual(len(report["groups"]), 7)

        def bad_getter():
            raise RuntimeError("rules unavailable")

        with self.assertRaises(RuntimeError):
            build_monthly_report(db, 2026, 12, now=T0, rules=bad_getter)
        # watches helper: object / callable / error propagation; no example fallback on error
        self.assertIs(watches_resolve_rules(rules), rules)
        self.assertIs(watches_resolve_rules(lambda: rules), rules)
        with self.assertRaises(RuntimeError):
            watches_resolve_rules(bad_getter)
        with self.assertRaises(TypeError):
            watches_resolve_rules(lambda: "not-rules")
        self.assertIs(_resolve_rules_once(rules), rules)
        self.assertIs(_resolve_rules_once(lambda: rules), rules)

    async def test_maybe_send_monthly_report_resolves_getter_once_per_report(self):
        tmp = _tempdir(self)
        db = str(tmp / "monthly.db")
        init_db(db)
        rules = RuleSet.from_dict({"custom_categories": {}})
        calls = []

        def getter():
            calls.append(1)
            return rules

        now = int(datetime(2027, 1, 1, 10, 0, tzinfo=timezone(timedelta(hours=8))).timestamp())
        action = await maybe_send_monthly_report(db, None, now=now, rules=getter)
        self.assertEqual(action, "empty_skipped")
        self.assertEqual(len(calls), 1)
        action2 = await maybe_send_monthly_report(db, None, now=now + 60, rules=getter)
        self.assertEqual(action2, "already_sent")
        self.assertEqual(len(calls), 1)

    async def test_reload_command_owner_private_suffix_session_and_sanitization(self):
        tmp = _tempdir(self)
        db = str(tmp / "bot.db")
        init_db(db)
        calls = []
        results = [
            {"ok": True, "summary": "内置启用 38/38；自定义 1/1；" + "<script>&",
             "warnings": [f"告警{ i } <b>" for i in range(15)], "warnings_total": 15},
            {"ok": False, "error": "关键字段类型错误：gate_blocklist（prefilter: reason= dropped_ <b>x</b>）"},
        ]

        async def fake_reload():
            calls.append(1)
            return results[min(len(calls) - 1, len(results) - 1)]

        bot = TelegramBot(
            token="123456:FAKE-TOKEN", allowed_chat_id=OWNER, proxy="", db_path=db,
            dry_run=True, started_at=T0, rules=RuleSet(), rules_getter=lambda: RuleSet(),
            rules_warning_getter=lambda: None, reload_rules_fn=fake_reload,
        )
        bot._bot_username = "MyBot"
        sent: list[str] = []

        async def fake_send(text, **kwargs):
            sent.append(str(text))
            return True

        bot.send_message = fake_send  # type: ignore[assignment]
        session_now = int(time.time())
        set_bot_session(db, chat_id=OWNER, purchase_id=0, field="manual",
                        prompt_message_id=None, expires_at=session_now + 3600,
                        version=1, now=session_now)
        try:
            # owner private Chinese command works and leaves active edit session intact
            await bot._handle_update({"message": {
                "chat": {"id": OWNER, "type": "private"}, "from": {"id": OWNER},
                "text": "重载规则",
            }})
            self.assertEqual(len(calls), 1)
            self.assertIn("规则重载成功", sent[-1])
            self.assertIn("另有 5 条", sent[-1])
            self.assertNotIn("<script>", sent[-1])
            self.assertIn("&lt;script&gt;", sent[-1])
            self.assertEqual(sent[-1].count("<b>"), sent[-1].count("</b>"))
            self.assertIsNotNone(get_active_bot_session(db, OWNER, session_now + 10))
            # slash /reload and /reload@MyBot work
            await bot._handle_update({"message": {
                "chat": {"id": OWNER, "type": "private"}, "from": {"id": OWNER},
                "text": "/reload",
            }})
            self.assertEqual(len(calls), 2)
            self.assertIn("重载失败，继续使用原规则", sent[-1])
            self.assertNotIn("prefilter:", sent[-1])
            self.assertNotIn("reason=", sent[-1])
            self.assertNotIn("dropped_", sent[-1])
            self.assertIn("&lt;b&gt;", sent[-1])
            await bot._handle_update({"message": {
                "chat": {"id": OWNER, "type": "private"}, "from": {"id": OWNER},
                "text": "/reload@MyBot",
            }})
            self.assertEqual(len(calls), 3)
            # invalid suffixes / extra args / wrong user / group: silently ignored, no call
            before = len(sent)
            for msg in (
                {"chat": {"id": OWNER, "type": "private"}, "from": {"id": OWNER}, "text": "/reload@OtherBot"},
                {"chat": {"id": OWNER, "type": "private"}, "from": {"id": OWNER}, "text": "/reload@MyBot extra"},
                {"chat": {"id": OWNER, "type": "private"}, "from": {"id": OWNER}, "text": "/reload extra"},
                {"chat": {"id": OWNER, "type": "private"}, "from": {"id": OWNER}, "text": "重载规则 额外"},
                {"chat": {"id": OWNER, "type": "private"}, "from": {"id": 99}, "text": "重载规则"},
                {"chat": {"id": 99, "type": "private"}, "from": {"id": 99}, "text": "/reload"},
                {"chat": {"id": OWNER, "type": "group"}, "from": {"id": OWNER}, "text": "/reload"},
                {"chat": {"id": OWNER, "type": "private"}, "text": "/reload"},
            ):
                await bot._handle_update({"message": msg})
            self.assertEqual(len(calls), 3)
            self.assertEqual(len(sent), before)
            self.assertIsNotNone(get_active_bot_session(db, OWNER, session_now + 10))
            # command menu ends status, reload, ping and has 22 entries
            names = [c["command"] for c in BOT_COMMANDS]
            self.assertEqual(len(names), 22)
            self.assertEqual(names[-3:], ["status", "reload", "ping"])
            self.assertIn("重载规则", HELP_TEXT)
            self.assertIn("/reload", HELP_TEXT)
        finally:
            await bot.stop()

    async def test_status_report_buy_use_current_rules_getter_once(self):
        tmp = _tempdir(self)
        db = str(tmp / "cmds.db")
        init_db(db)
        rules_a = RuleSet.from_dict({"custom_categories": {}})
        rules_b = RuleSet.from_dict({
            "custom_categories": {"定制-面巾": _custom_cfg("per_piece", low=0.05, high=500.0)},
            "category_allowed_brands": {"定制-面巾": ["示例牌"]},
        })
        state = {"rules": rules_a, "warning": "旧告警"}

        class FakeDeepSeek:
            model = "fake"

            def __init__(self):
                self.calls = []

            async def analyze(self, deal, quota_check=None, custom_categories=None):
                self.calls.append(copy.deepcopy(custom_categories or {}))
                return LLMAnalysis.model_validate({
                    "is_target_deal": True, "category": "定制-面巾", "brand": "示例牌",
                    "series_or_product": "定制面巾", "brand_tier": "other", "platform": "京东",
                    "price_scope": "order_total", "price_already_after_rebate": False,
                    "final_cash_price": 30.0, "rebate_scope": "none", "rebate_cash_value": 0,
                    "rebate_points_text": None, "rebate_desc": "", "unit_spec_value": 10,
                    "unit_spec_unit": "片", "packs_per_item": 2, "buy_quantity": 3,
                    "tissue_layers": None, "tissue_size": None, "is_genuine_import": False,
                    "import_origin_evidence": None, "evidence_quotes": ["30元"],
                    "uncertainties": [], "parse_confidence": "high",
                    "region_restriction": None, "how_to_buy": "下单1件", "risk_flags": [],
                })

        fake = FakeDeepSeek()
        getter_calls = []

        def getter():
            getter_calls.append(1)
            return state["rules"]

        bot = TelegramBot(
            token="123456:FAKE-TOKEN", allowed_chat_id=OWNER, proxy="", db_path=db,
            dry_run=True, started_at=T0, rules=rules_a, rules_getter=getter,
            rules_warning_getter=lambda: state["warning"], deepseek=fake,
            daily_llm_cap=10, llm_configured=True,
        )
        sent: list[str] = []

        async def fake_send(text, **kwargs):
            sent.append(str(text))
            return True

        bot.send_message = fake_send  # type: ignore[assignment]
        try:
            # status reads current snapshot once; after in-place state switch new summary appears
            await bot._reply_status()
            self.assertEqual(len(getter_calls), 1)
            self.assertIn("规则告警", sent[-1])
            self.assertIn("自定义 0/0", sent[-1])
            state["rules"] = rules_b
            state["warning"] = None
            await bot._reply_status()
            self.assertEqual(len(getter_calls), 2)
            self.assertIn("自定义 1/1", sent[-1])
            self.assertNotIn("旧告警", sent[-1])
            # report command uses one current snapshot after switch
            calls_before = len(getter_calls)
            await bot._cmd_report([])
            self.assertEqual(len(getter_calls), calls_before + 1)
            # buy command: one current snapshot, passed to model + compute price
            calls_before = len(getter_calls)
            await bot._cmd_buy(["定制", "面巾", "30元"])
            self.assertEqual(len(getter_calls), calls_before + 1)
            self.assertIn("定制-面巾", fake.calls[-1])
            with closing(connect(db)) as conn:
                row = dict(conn.execute("SELECT * FROM purchase_history ORDER BY id DESC LIMIT 1").fetchone())
            self.assertEqual(row["category"], "定制-面巾")
            self.assertEqual(row["standard_unit_label"], "元/件")
            self.assertEqual(row["cash_total_cents"], 3000)
            self.assertAlmostEqual(row["effective_unit_price"], 0.5)
            # failing getter never silently falls back to example rules
            def bad_getter():
                raise RuntimeError("rules unavailable")

            bot._rules_getter = bad_getter
            sent.clear()
            await bot._cmd_report([])
            self.assertTrue(any("当前规则暂不可用" in m for m in sent))
            sent.clear()
            await bot._cmd_buy(["定制", "面巾", "30元"])
            self.assertTrue(any("当前规则暂不可用" in m for m in sent))
        finally:
            await bot.stop()


class FullWebhookCustomFlowTests(unittest.TestCase):
    def test_webhook_custom_category_end_to_end_and_120_draw_prefilter_gate(self):
        tmp = _tempdir(self)
        data = _rules_data()
        data["custom_categories"] = {
            "自定义-面巾": _custom_cfg("per_piece", low=0.05, high=500.0, description="每包10片"),
        }
        data["category_allowed_brands"] = {
            **data.get("category_allowed_brands", {}),
            "自定义-面巾": ["示例牌"],
        }
        rules_file = tmp / "rules.yaml"
        _write_yaml(rules_file, data)
        db_path = str(tmp / "webhook.db")
        init_db(db_path)

        class FakeDeepSeek:
            model = "fake"

            def __init__(self):
                self.calls = 0
                self.seen_custom = None

            async def analyze(self, deal, quota_check=None, custom_categories=None):
                self.calls += 1
                self.seen_custom = copy.deepcopy(custom_categories or {})
                return LLMAnalysis.model_validate({
                    "is_target_deal": True, "category": "自定义-面巾", "brand": "示例牌",
                    "series_or_product": "定制面巾", "brand_tier": "other", "platform": "京东",
                    "price_scope": "order_total", "price_already_after_rebate": False,
                    "final_cash_price": 30.0, "rebate_scope": "none", "rebate_cash_value": 0,
                    "rebate_points_text": None, "rebate_desc": "", "unit_spec_value": 10,
                    "unit_spec_unit": "片", "packs_per_item": 2, "buy_quantity": 3,
                    "tissue_layers": None, "tissue_size": None, "is_genuine_import": False,
                    "import_origin_evidence": None, "evidence_quotes": ["30元"],
                    "uncertainties": [], "parse_confidence": "high",
                    "region_restriction": None, "how_to_buy": "下单1件", "risk_flags": [],
                })

        fake = FakeDeepSeek()
        settings = _settings(tmp, db_path=db_path, rules_path=str(rules_file), dry_run=True)
        app = main.create_app(settings, deepseek_client=fake, xianbao_client=None)
        headers = {"X-Webhook-Token": "phase44-token"}

        def wait_done(client, event_id, timeout=8.0):
            deadline = time.time() + timeout
            while time.time() < deadline:
                with closing(connect(db_path)) as conn:
                    row = conn.execute("SELECT * FROM event_log WHERE id = ?", (event_id,)).fetchone()
                if row is not None and row["processing_status"] == "done":
                    return dict(row)
                time.sleep(0.03)
            return {}

        with TestClient(app) as client:
            r1 = client.post("/webhook/xianbao", json={
                "title": "示例牌 定制面巾 10片×2包×3件 30元",
                "summary": "下单1件实付30元", "price_raw": "30",
                "url": "https://www.smzdm.com/p/900000451/",
            }, headers=headers)
            self.assertEqual(r1.status_code, 200)
            ev1 = wait_done(client, int(r1.json()["event_id"]))
            self.assertEqual(ev1["decision"], DECISION_ANALYZED, ev1)
            self.assertIn("自定义-面巾", fake.seen_custom)
            self.assertTrue(str(ev1["prompt_version"]).startswith(PROMPT_VERSION + "+c"))
            with closing(connect(db_path)) as conn:
                ph = dict(conn.execute("SELECT * FROM price_history ORDER BY id DESC LIMIT 1").fetchone())
                cache = dict(conn.execute("SELECT * FROM parse_cache ORDER BY rowid DESC LIMIT 1").fetchone())
            self.assertEqual(ph["category"], "自定义-面巾")
            self.assertEqual(ph["brand_tier"], "head")  # whitelist hit promotes in ledger
            self.assertEqual(ph["standard_unit_label"], "元/件")
            self.assertAlmostEqual(ph["effective_unit_price"], 0.5)
            self.assertEqual(ph["total_standard_units"], 60.0)
            self.assertEqual(ph["is_genuine_import"], 0)
            self.assertEqual(cache["prompt_version"], ev1["prompt_version"])

            # Strange brand paper product with 120 draws is still blocked by Stage-1 paper gate.
            r2 = client.post("/webhook/xianbao", json={
                "title": "陌生牌 定制湿巾 120抽 9.9元",
                "summary": "好价", "price_raw": "9.9",
                "url": "https://www.smzdm.com/p/900000452/",
            }, headers=headers)
            self.assertEqual(r2.status_code, 200)
            with closing(connect(db_path)) as conn:
                ev2 = dict(conn.execute(
                    "SELECT * FROM event_log WHERE id = ?", (int(r2.json()["event_id"]),)
                ).fetchone())
            self.assertEqual(ev2["decision"], DECISION_DROPPED_GATE)
            self.assertEqual(ev2["reason"], "gate:paper_untrusted_brand:120抽")
            self.assertEqual(fake.calls, 1)


if __name__ == "__main__":
    unittest.main()
