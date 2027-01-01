"""v1.1.16 regression tests: condiment weight pricing, dual-unit custom mode,
disabled-category prompt/cache chain, and cold-start baseline semantics.
"""
from __future__ import annotations

import asyncio
import json
import math
import shutil
import tempfile
import unittest
from contextlib import closing
from pathlib import Path
from types import SimpleNamespace

import httpx

from app import main
from app.adapters.xianbao import parse_xianbao_payload
from app.benchmark import (
    BenchmarkSnapshot,
    append_price_history_quote,
    classify_alert,
    cold_start_baseline_for,
    query_cohort_local_stats,
    query_local_stats,
)
from app.calculator import CALC_VERSION, compute_price
from app.cards import build_item_match_key
from app.categories import (
    CUSTOM_UNIT_MODE_INFO,
    normalize_disabled_categories,
    valid_custom_categories,
)
from app.config import DEFAULT_RULES_EXAMPLE, RuleSet, Settings, parse_rules_text
from app.db import (
    DECISION_ANALYZED,
    DECISION_DROPPED_NON_TARGET,
    DECISION_DROPPED_UNPRICEABLE,
    DECISION_PENDING,
    check_brand_deal_cooldown,
    connect,
    init_db,
    insert_event,
)
from app.llm_parser import (
    PROMPT_VERSION,
    STEAL_SYSTEM_PROMPT,
    SYSTEM_PROMPT,
    DeepSeekClient,
    LLMAnalysis,
    _custom_prompt_suffix,
    _disabled_prompt_suffix,
    _dynamic_prompt_suffix,
    build_messages,
    build_parse_cache_key_for_deal,
    build_system_prompt,
    call_deepseek_analyze,
    effective_prompt_version,
    normalize_disabled_categories as parser_normalize_disabled_categories,
)
from app.models import RawDeal
from app.pipeline import evaluate_analysis
from app.price_memory import (
    build_price_memory_observation,
    preview_price_memory_drop,
    record_price_memory_observation,
)
from app.telegram_bot import TelegramBot

T0 = 1_800_000_000
OWNER = 42
CAT = "调味-蚝油"
CUSTOM_CAT = "测试-双单位"


def _tempdir(testcase: unittest.TestCase) -> Path:
    path = Path(tempfile.mkdtemp(prefix="deal-monitor-p47-"))
    testcase.addCleanup(lambda: shutil.rmtree(path, True))
    return path


def _analysis_data(**overrides) -> dict:
    data = {
        "is_target_deal": True,
        "category": CAT,
        "brand": "示例牌",
        "series_or_product": "蚝油",
        "brand_tier": "head",
        "platform": "京东",
        "price_scope": "order_total",
        "price_already_after_rebate": False,
        "final_cash_price": 7.14,
        "rebate_scope": "none",
        "rebate_cash_value": 0,
        "rebate_points_text": None,
        "rebate_desc": "",
        "unit_spec_value": 2.25,
        "unit_spec_unit": "kg",
        "packs_per_item": 1,
        "buy_quantity": 1,
        "tissue_layers": None,
        "tissue_size": None,
        "is_genuine_import": False,
        "import_origin_evidence": None,
        "evidence_quotes": ["7.14元"],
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
        "title": "示例牌 蚝油 2kg 22元",
        "summary": "实付22元",
        "price_raw": "22",
        "url": "https://www.smzdm.com/p/900400001/",
    }
    data.update(overrides)
    return RawDeal(**data)


def _calc(analysis=None, *, title: str = "", summary: str = "", custom_categories=None):
    return compute_price(
        analysis or _analysis(),
        title=title,
        summary=summary,
        custom_categories=custom_categories,
    )


def _custom_cfg(
    mode: str = "jin_or_liter",
    *,
    low: float = 0.1,
    high: float = 200.0,
    baseline: float = 5.0,
    import_only: bool = False,
    report_group: str = "测试组",
    description: str = "测试双单位",
) -> dict:
    return {
        "unit_mode": mode,
        "range": [low, high],
        "baseline": baseline,
        "import_only": import_only,
        "report_group": report_group,
        "description": description,
    }


def _rules(custom=None, **overrides) -> RuleSet:
    data = {"custom_categories": custom or {}}
    data.update(overrides)
    return RuleSet.from_dict(data)


def _insert_cooldown_history(
    db: str,
    card_id: str,
    *,
    brand: str = "示例牌",
    category: str = "调味-常规生抽老抽",
    unit: str = "元/斤",
    price: float = 5.0,
    sent_at: int = T0 - 60,
    dedup_key: str = "deal:old",
    item_match_key: str = "same-item",
) -> int:
    with closing(connect(db)) as conn:
        conn.execute(
            """
            INSERT OR REPLACE INTO card_snapshots (
                card_id, event_id, chat_id, brand, category, standard_unit_label,
                effective_unit_price, order_total_known, card_kind, tissue_size,
                item_match_key, created_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, 1, 'deal', NULL, ?, ?)
            """,
            (
                str(card_id), 900 + len(str(card_id)), OWNER, brand, category, unit,
                float(price), item_match_key, sent_at - 10,
            ),
        )
        cur = conn.execute(
            """
            INSERT INTO notify_queue (
                event_id, chat_id, html_text, reply_markup_json, status,
                retry_count, next_retry_at, expires_at, created_at,
                kind, dedup_key, unit_price, sent_at, card_id, version, parent_queue_id
            ) VALUES (?, ?, 'old', NULL, 'sent', 0, NULL, ?, ?, 'normal', ?, ?, ?, ?, 1, NULL)
            """,
            (
                900 + len(str(card_id)), OWNER, T0 + 3600, sent_at - 10,
                dedup_key, float(price), sent_at, str(card_id),
            ),
        )
        conn.commit()
        return int(cur.lastrowid)


class CondimentPricingTests(unittest.TestCase):
    def test_builtin_condiment_weight_and_volume_table(self) -> None:
        # 蚝油 2.25kg ¥7.14 -> 4.5 斤, ~1.59 元/斤; 1100g×2 ¥12.16 -> 4.4 斤, ~2.76 元/斤
        c1 = _calc(_analysis(category="调味-蚝油", series_or_product="蚝油"),
                   title="示例牌 蚝油 2.25kg 7.14元")
        self.assertTrue(c1.ok, c1.invalid_reason)
        self.assertEqual(c1.standard_unit_label, "元/斤")
        self.assertEqual(c1.standard_unit_suffix, "斤")
        self.assertAlmostEqual(c1.total_standard_units, 4.5, places=6)
        self.assertAlmostEqual(c1.effective_unit_price, 7.14 / 4.5, places=6)
        self.assertIn("共 4.5 斤", c1.spec_text)
        c2 = _calc(
            _analysis(category="调味-蚝油", series_or_product="蚝油", final_cash_price=12.16,
                      unit_spec_value=1100, unit_spec_unit="g", packs_per_item=2,
                      buy_quantity=1, evidence_quotes=["12.16元"]),
            title="示例牌 蚝油 1100g×2 12.16元",
        )
        self.assertTrue(c2.ok, c2.invalid_reason)
        self.assertAlmostEqual(c2.total_standard_units, 4.4, places=6)
        self.assertAlmostEqual(c2.effective_unit_price, 12.16 / 4.4, places=6)
        self.assertIn("共 4.4 斤", c2.spec_text)

        # 生抽 1.52kg ¥7.30 -> 3.04 斤, ~2.40; 零添加生抽 1.53kg×2 ¥25.75 -> 6.12 斤, ~4.21
        c3 = _calc(
            _analysis(category="调味-常规生抽老抽", series_or_product="生抽",
                      final_cash_price=7.30, unit_spec_value=1.52, unit_spec_unit="kg",
                      packs_per_item=1, buy_quantity=1, evidence_quotes=["7.30元"]),
            title="示例牌 生抽 1.52kg 7.30元",
        )
        self.assertTrue(c3.ok, c3.invalid_reason)
        self.assertAlmostEqual(c3.total_standard_units, 3.04, places=6)
        self.assertAlmostEqual(c3.effective_unit_price, 7.30 / 3.04, places=6)
        c4 = _calc(
            _analysis(category="调味-零添加特级酱油", series_or_product="零添加生抽",
                      final_cash_price=25.75, unit_spec_value=1.53, unit_spec_unit="kg",
                      packs_per_item=2, buy_quantity=1, evidence_quotes=["25.75元"]),
            title="示例牌甲 零添加生抽 1.53kg×2 25.75元",
        )
        self.assertTrue(c4.ok, c4.invalid_reason)
        self.assertAlmostEqual(c4.total_standard_units, 6.12, places=6)
        self.assertAlmostEqual(c4.effective_unit_price, 25.75 / 6.12, places=6)

        # 生抽 500ml×2 ¥10.90 and 1L ¥10.90 -> 1000ml, 5.45 元/500ml
        c5 = _calc(
            _analysis(category="调味-常规生抽老抽", series_or_product="生抽",
                      final_cash_price=10.90, unit_spec_value=500, unit_spec_unit="ml",
                      packs_per_item=2, buy_quantity=1, evidence_quotes=["10.90元"]),
            title="示例牌 生抽 500ml×2 10.90元",
        )
        c6 = _calc(
            _analysis(category="调味-常规生抽老抽", series_or_product="生抽",
                      final_cash_price=10.90, unit_spec_value=1, unit_spec_unit="L",
                      packs_per_item=1, buy_quantity=1, evidence_quotes=["10.90元"]),
            title="示例牌 生抽 1L 10.90元",
        )
        for c in (c5, c6):
            self.assertTrue(c.ok, c.invalid_reason)
            self.assertEqual(c.standard_unit_label, "元/500ml")
            self.assertAlmostEqual(c.total_standard_units, 2.0, places=6)
            self.assertAlmostEqual(c.effective_unit_price, 5.45, places=6)
            self.assertIn("1000 ml", c.spec_text)

        # 调味 1.5kg 单件 ¥7.50 缺购买件数 -> 仅展示 2.50 元/斤
        partial = _calc(
            _analysis(category="调味-常规生抽老抽", series_or_product="生抽",
                      price_scope="per_item", final_cash_price=7.50,
                      unit_spec_value=1.5, unit_spec_unit="kg", packs_per_item=1,
                      buy_quantity=None, evidence_quotes=["7.50元"]),
            title="示例牌 生抽 1.5kg 7.50元",
        )
        self.assertTrue(partial.ok, partial.invalid_reason)
        self.assertFalse(partial.order_total_known)
        self.assertTrue(partial.display_only)
        self.assertFalse(partial.ledger_eligible)
        self.assertEqual(partial.standard_unit_label, "元/斤")
        self.assertAlmostEqual(partial.effective_unit_price, 2.50, places=6)

        # 10kg ¥1 -> below_low, computed 0.05 元/斤
        low = _calc(
            _analysis(category="调味-蚝油", series_or_product="蚝油",
                      final_cash_price=1.0, unit_spec_value=10, unit_spec_unit="kg",
                      packs_per_item=1, buy_quantity=1, evidence_quotes=["1元"]),
            title="示例牌 蚝油 10kg 1元",
        )
        self.assertFalse(low.ok)
        self.assertEqual(low.invalid_reason, "out_of_range")
        self.assertEqual(low.out_of_range_side, "below_low")
        self.assertAlmostEqual(low.computed_unit_price, 0.05, places=6)
        self.assertEqual(low.standard_unit_label, "元/斤")

    def test_custom_jin_or_liter_table_boundaries_and_units(self) -> None:
        custom = {CUSTOM_CAT: _custom_cfg("jin_or_liter", low=0.1, high=200.0, baseline=5.0)}

        def dual(price, value, unit, *, packs=1, buy=1, scope="order_total"):
            a = _analysis(
                category=CUSTOM_CAT, brand="示例牌", series_or_product="洗衣液",
                brand_tier="other", final_cash_price=price, unit_spec_value=value,
                unit_spec_unit=unit, packs_per_item=packs, buy_quantity=buy,
                price_scope=scope, evidence_quotes=[f"{price}元"],
            )
            return _calc(a, custom_categories=custom)

        c = dual(45.67, 12, "斤")
        self.assertTrue(c.ok, c.invalid_reason)
        self.assertEqual(c.standard_unit_label, "元/斤")
        self.assertEqual(c.standard_unit_suffix, "斤")
        self.assertAlmostEqual(c.total_standard_units, 12.0, places=6)
        self.assertAlmostEqual(c.effective_unit_price, 45.67 / 12, places=6)
        self.assertIn("共 12 斤", c.spec_text)
        c = dual(9.90, 1, "L")
        self.assertTrue(c.ok, c.invalid_reason)
        self.assertEqual(c.standard_unit_label, "元/L")
        self.assertAlmostEqual(c.total_standard_units, 1.0, places=6)
        self.assertAlmostEqual(c.effective_unit_price, 9.90, places=6)
        c = dual(8.10, 300, "ml", packs=3, buy=1)
        self.assertTrue(c.ok, c.invalid_reason)
        self.assertEqual(c.standard_unit_label, "元/L")
        self.assertAlmostEqual(c.total_standard_units, 0.9, places=6)
        self.assertAlmostEqual(c.effective_unit_price, 9.0, places=6)
        self.assertIn("共 0.9 L", c.spec_text)
        c = dual(3.81, 2, "斤", packs=3, buy=1)
        self.assertAlmostEqual(c.total_standard_units, 6.0, places=6)
        self.assertAlmostEqual(c.effective_unit_price, 0.635, places=6)

        partial = dual(9.50, 1, "L", scope="per_item", buy=None)
        self.assertTrue(partial.ok, partial.invalid_reason)
        self.assertTrue(partial.display_only)
        self.assertFalse(partial.order_total_known)
        self.assertEqual(partial.standard_unit_label, "元/L")
        self.assertAlmostEqual(partial.effective_unit_price, 9.50, places=6)
        low = dual(0.50, 1, "L", packs=10, buy=1)
        self.assertFalse(low.ok)
        self.assertEqual(low.invalid_reason, "out_of_range")
        self.assertEqual(low.out_of_range_side, "below_low")
        self.assertAlmostEqual(low.computed_unit_price, 0.05, places=6)
        self.assertEqual(low.standard_unit_label, "元/L")
        low_weight = dual(0.50, 1, "kg", packs=1, buy=1)  # 0.5 元/斤? 0.5/2=0.25 < 0.1 no -> in range
        self.assertTrue(low_weight.ok, low_weight.invalid_reason)
        self.assertAlmostEqual(low_weight.effective_unit_price, 0.25, places=6)

        # Same-quantity unit aliases and boundary values.
        for unit in ("g", "克"):
            c = dual(10.0, 1000, unit)
            self.assertTrue(c.ok, (unit, c.invalid_reason))
            self.assertEqual(c.standard_unit_label, "元/斤")
            self.assertAlmostEqual(c.total_standard_units, 2.0, places=6)
            self.assertAlmostEqual(c.effective_unit_price, 5.0, places=6)
        for unit in ("kg", "千克", "公斤"):
            c = dual(10.0, 1, unit)
            self.assertTrue(c.ok, (unit, c.invalid_reason))
            self.assertAlmostEqual(c.total_standard_units, 2.0, places=6)
            self.assertAlmostEqual(c.effective_unit_price, 5.0, places=6)
        c = dual(10.0, 2, "斤")
        self.assertAlmostEqual(c.total_standard_units, 2.0, places=6)
        for unit in ("ml", "毫升"):
            c = dual(10.0, 1000, unit)
            self.assertTrue(c.ok, (unit, c.invalid_reason))
            self.assertEqual(c.standard_unit_label, "元/L")
            self.assertAlmostEqual(c.total_standard_units, 1.0, places=6)
            self.assertAlmostEqual(c.effective_unit_price, 10.0, places=6)
        for unit in ("L", "l", "升"):
            c = dual(10.0, 1, unit)
            self.assertTrue(c.ok, (unit, c.invalid_reason))
            self.assertAlmostEqual(c.total_standard_units, 1.0, places=6)
            self.assertAlmostEqual(c.effective_unit_price, 10.0, places=6)
        # Boundaries accepted, just outside rejected in the right side.
        c = dual(0.1, 1, "斤")
        self.assertTrue(c.ok, c.invalid_reason)
        self.assertAlmostEqual(c.effective_unit_price, 0.1, places=6)
        c = dual(200.0, 1, "斤")
        self.assertTrue(c.ok, c.invalid_reason)
        self.assertAlmostEqual(c.effective_unit_price, 200.0, places=6)
        c = dual(0.09, 1, "斤")
        self.assertFalse(c.ok)
        self.assertEqual(c.out_of_range_side, "below_low")
        c = dual(200.01, 1, "斤")
        self.assertFalse(c.ok)
        self.assertEqual(c.out_of_range_side, "above_high")

        # Incompatible and missing units never guess/cross-convert.
        for unit in ("抽", "颗", "卷"):
            c = dual(10.0, 1, unit)
            self.assertFalse(c.ok, unit)
            self.assertEqual(c.invalid_reason, "unit_incompatible", unit)
        for unit in ("件", "个", "片", "包"):
            c = dual(10.0, 1, unit)
            self.assertFalse(c.ok, unit)
            self.assertEqual(c.invalid_reason, "missing_spec", unit)
        old_jin = {CUSTOM_CAT: _custom_cfg("jin")}
        for unit in ("ml", "L"):
            a = _analysis(category=CUSTOM_CAT, brand="示例牌", series_or_product="洗衣液",
                          final_cash_price=10.0, unit_spec_value=500, unit_spec_unit=unit,
                          packs_per_item=1, buy_quantity=1, evidence_quotes=["10元"])
            c = _calc(a, custom_categories=old_jin)
            self.assertFalse(c.ok)
            self.assertEqual(c.invalid_reason, "unit_incompatible")

    def test_custom_mode_registration_and_config_parse(self) -> None:
        self.assertEqual(
            CUSTOM_UNIT_MODE_INFO["jin_or_liter"],
            {
                "units": ("g", "kg", "斤", "ml", "L"),
                "labels": ("元/斤", "元/L"),
                "label": "元/斤",
                "suffix": "斤",
                "default_range": (0.5, 500.0),
            },
        )
        yaml_text = """
version: 2
custom_categories:
  "测试-双单位":
    unit_mode: jin_or_liter
    range: [0.1, 200.0]
    baseline: 5.0
    import_only: false
    description: "合成说明"
"""
        rules, meta = parse_rules_text(yaml_text, strict_types=True)
        self.assertIn(CUSTOM_CAT, valid_custom_categories(rules.custom_categories))
        self.assertEqual(rules.custom_categories[CUSTOM_CAT]["unit_mode"], "jin_or_liter")
        self.assertIn("jin_or_liter", CUSTOM_UNIT_MODE_INFO)
        self.assertEqual(CALC_VERSION, "p2.1-calc-11")
        self.assertEqual(PROMPT_VERSION, "p2.1-llm-20270101-7")


class BaselineTests(unittest.TestCase):
    def test_cold_start_baseline_condiment_dual_matrix_and_guards(self) -> None:
        self.assertEqual(
            cold_start_baseline_for("调味-蚝油", "元/斤", {"调味-蚝油": 4.8}),
            4.8,
        )
        self.assertEqual(
            cold_start_baseline_for(
                "调味-蚝油", "元/斤",
                {"调味-蚝油": 4.8, "调味-蚝油|元/斤": 4.5},
            ),
            4.5,
        )
        self.assertEqual(
            cold_start_baseline_for("调味-蚝油", "元/500ml", {"调味-蚝油": 4.8}),
            4.8,
        )
        self.assertEqual(
            cold_start_baseline_for("调味-蚝油", "元/斤", {"调味-蚝油": 4.8}),
            4.8,
        )
        custom = {CUSTOM_CAT: _custom_cfg("jin_or_liter", baseline=5.0)}
        # Only default custom baseline -> (斤, 升) = (5, 10)
        self.assertEqual(
            cold_start_baseline_for(CUSTOM_CAT, "元/斤", {}, custom_categories=custom),
            5.0,
        )
        self.assertEqual(
            cold_start_baseline_for(CUSTOM_CAT, "元/L", {}, custom_categories=custom),
            10.0,
        )
        # Direct call with None/omitted baselines still falls back to custom baseline.
        self.assertEqual(
            cold_start_baseline_for(CUSTOM_CAT, "元/L", None, custom_categories=custom),
            10.0,
        )
        self.assertEqual(
            cold_start_baseline_for(CUSTOM_CAT, "元/斤", custom_categories=custom),
            5.0,
        )
        # Category single value 6 -> (6, 12)
        self.assertEqual(
            cold_start_baseline_for(CUSTOM_CAT, "元/斤", {CUSTOM_CAT: 6.0},
                                    custom_categories=custom),
            6.0,
        )
        self.assertEqual(
            cold_start_baseline_for(CUSTOM_CAT, "元/L", {CUSTOM_CAT: 6.0},
                                    custom_categories=custom),
            12.0,
        )
        # Category single value 5 + explicit L 9.5 -> (5, 9.5)
        self.assertEqual(
            cold_start_baseline_for(
                CUSTOM_CAT, "元/斤", {CUSTOM_CAT: 5.0, f"{CUSTOM_CAT}|元/L": 9.5},
                custom_categories=custom,
            ),
            5.0,
        )
        self.assertEqual(
            cold_start_baseline_for(
                CUSTOM_CAT, "元/L", {CUSTOM_CAT: 5.0, f"{CUSTOM_CAT}|元/L": 9.5},
                custom_categories=custom,
            ),
            9.5,
        )
        # Only explicit L 9.5 -> (custom 5, 9.5)
        self.assertEqual(
            cold_start_baseline_for(
                CUSTOM_CAT, "元/斤", {f"{CUSTOM_CAT}|元/L": 9.5},
                custom_categories=custom,
            ),
            5.0,
        )
        self.assertEqual(
            cold_start_baseline_for(
                CUSTOM_CAT, "元/L", {f"{CUSTOM_CAT}|元/L": 9.5},
                custom_categories=custom,
            ),
            9.5,
        )
        # Explicit weight differs from single; both explicit keys direct.
        self.assertEqual(
            cold_start_baseline_for(
                CUSTOM_CAT, "元/斤", {CUSTOM_CAT: 5.0, f"{CUSTOM_CAT}|元/斤": 8.0},
                custom_categories=custom,
            ),
            8.0,
        )
        self.assertEqual(
            cold_start_baseline_for(
                CUSTOM_CAT, "元/L", {CUSTOM_CAT: 5.0, f"{CUSTOM_CAT}|元/斤": 8.0},
                custom_categories=custom,
            ),
            10.0,
        )
        self.assertEqual(
            cold_start_baseline_for(
                CUSTOM_CAT, "元/斤",
                {f"{CUSTOM_CAT}|元/斤": 8.0, f"{CUSTOM_CAT}|元/L": 11.0},
                custom_categories=custom,
            ),
            8.0,
        )
        self.assertEqual(
            cold_start_baseline_for(
                CUSTOM_CAT, "元/L",
                {f"{CUSTOM_CAT}|元/斤": 8.0, f"{CUSTOM_CAT}|元/L": 11.0},
                custom_categories=custom,
            ),
            11.0,
        )
        # Old built-in imported laundry: 16 -> 8 for 元/斤, explicit 元/斤 direct.
        self.assertEqual(cold_start_baseline_for("进口-洗衣液", "元/L", {"进口-洗衣液": 16.0}), 16.0)
        self.assertEqual(cold_start_baseline_for("进口-洗衣液", "元/斤", {"进口-洗衣液": 16.0}), 8.0)
        self.assertEqual(
            cold_start_baseline_for(
                "进口-洗衣液", "元/斤", {"进口-洗衣液": 16.0, "进口-洗衣液|元/斤": 7.5}
            ),
            7.5,
        )
        # Invalid / overflow values rejected, including overflow after x2.
        for bad in (True, False, 0, -1, float("nan"), float("inf"), "bad", 1e308):
            self.assertIsNone(
                cold_start_baseline_for(
                    CUSTOM_CAT, "元/L", {CUSTOM_CAT: bad}, custom_categories=custom
                ),
                bad,
            )
        self.assertIsNone(
            cold_start_baseline_for(CUSTOM_CAT, "元/100g", {CUSTOM_CAT: 5.0}, custom_categories=custom)
        )
        self.assertEqual(
            cold_start_baseline_for("调味-蚝油", "元/L", {"调味-蚝油": 99.0}),
            None,
        )

    def _paper_calc(self, price: float):
        analysis = _analysis(
            category="纸品-抽纸常规3层", brand="示例牌乙", series_or_product="抽纸",
            final_cash_price=price, unit_spec_value=100, unit_spec_unit="抽",
            packs_per_item=1, buy_quantity=1, tissue_layers=3, tissue_size="L",
            evidence_quotes=[f"{price}元"],
        )
        calc = _calc(analysis, title="示例牌乙 抽纸 100抽 3层 L码")
        return analysis, calc

    def test_classify_alert_paper_095_normal_and_muted_semantics(self) -> None:
        cold = BenchmarkSnapshot(local_days=0, local_count=0, local_min_unit=None,
                                 local_avg_unit=None, cold_start=True)
        baselines = {"纸品-抽纸常规3层": 0.95}
        rules = RuleSet.from_dict({"category_allowed_brands": {"纸品-抽纸常规3层": ["示例牌乙"]}})
        for price, expect_baseline in ((0.81, True), (0.95, False), (1.06, False), (1.30, False)):
            analysis, calc = self._paper_calc(price)
            cls = classify_alert(
                calc=calc, benchmark=cold, analysis=analysis, history_low="",
                cold_start_baselines=baselines, rules=rules,
            )
            self.assertEqual("cold_start_baseline" in cls.reasons, expect_baseline, price)
            if expect_baseline:
                self.assertEqual(cls.tier, "normal")
                self.assertEqual(cls.comparison_source, "cold_baseline")
            else:
                self.assertIsNone(cls.tier, price)
                self.assertNotEqual(cls.comparison_source, "cold_baseline")
        # 1.06 with explicit history low still triggers via original cold signal, not baseline.
        analysis, calc = self._paper_calc(1.06)
        cls_hist = classify_alert(
            calc=calc, benchmark=cold, analysis=analysis, history_low="历史低价",
            cold_start_baselines=baselines, rules=rules,
        )
        self.assertEqual(cls_hist.tier, "normal")
        self.assertIn("cold_history_low", cls_hist.reasons)
        self.assertNotIn("cold_start_baseline", cls_hist.reasons)
        # Existing 3 completed local days uses exact local layer and ignores baseline.
        local = BenchmarkSnapshot(
            local_days=3, local_count=3, local_min_unit=1.06,
            local_median_unit=1.06, local_avg_unit=1.06, cold_start=False,
        )
        cls_local = classify_alert(
            calc=calc, benchmark=local, analysis=analysis, history_low="",
            cold_start_baselines=baselines, rules=rules,
        )
        self.assertIsNone(cls_local.tier)
        self.assertNotEqual(cls_local.comparison_source, "cold_baseline")
        # Muted state suppresses normal baseline tier but does not turn baseline into a price cap.
        analysis_low, calc_low = self._paper_calc(0.81)
        cls_muted = classify_alert(
            calc=calc_low, benchmark=cold, analysis=analysis_low, history_low="",
            category_mode="muted", cold_start_baselines=baselines, rules=rules,
        )
        self.assertIsNone(cls_muted.tier)
        self.assertIn("category_muted", cls_muted.reasons)
        # None disables layer 3 entirely; empty dict keeps semantics (custom fallback only).
        cls_none = classify_alert(
            calc=calc_low, benchmark=cold, analysis=analysis_low, history_low="",
            cold_start_baselines=None, rules=rules,
        )
        self.assertIsNone(cls_none.tier)
        analysis_high, calc_high = self._paper_calc(1.30)
        cls_130 = classify_alert(
            calc=calc_high, benchmark=cold, analysis=analysis_high, history_low="",
            cold_start_baselines=baselines, rules=rules,
        )
        self.assertIsNone(cls_130.tier)

    def test_classify_alert_custom_dual_none_vs_empty(self) -> None:
        custom = {CUSTOM_CAT: _custom_cfg("jin_or_liter", baseline=5.0)}
        rules = _rules(
            custom,
            category_allowed_brands={CUSTOM_CAT: ["示例牌"]},
        )
        cold = BenchmarkSnapshot(local_days=0, local_count=0, local_min_unit=None,
                                 local_avg_unit=None, cold_start=True)
        analysis = _analysis(
            category=CUSTOM_CAT, brand="示例牌", series_or_product="洗衣液",
            brand_tier="other", final_cash_price=8.0, unit_spec_value=1,
            unit_spec_unit="kg", packs_per_item=1, buy_quantity=1,
            evidence_quotes=["8元"],
        )
        calc = _calc(analysis, custom_categories=custom)
        self.assertAlmostEqual(calc.effective_unit_price, 4.0, places=6)  # < 5
        cls_none = classify_alert(
            calc=calc, benchmark=cold, analysis=analysis, history_low="",
            cold_start_baselines=None, rules=rules,
        )
        self.assertIsNone(cls_none.tier)
        cls_empty = classify_alert(
            calc=calc, benchmark=cold, analysis=analysis, history_low="",
            cold_start_baselines={}, rules=rules,
        )
        self.assertEqual(cls_empty.tier, "normal")
        self.assertIn("cold_start_baseline", cls_empty.reasons)
        # Volume uses explicit L baseline (9.5) only when provided; else custom baseline*2.
        analysis_v = _analysis(
            category=CUSTOM_CAT, brand="示例牌", series_or_product="洗衣液",
            brand_tier="other", final_cash_price=19.0, unit_spec_value=2,
            unit_spec_unit="L", packs_per_item=1, buy_quantity=1,
            evidence_quotes=["19元"],
        )
        calc_v = _calc(analysis_v, custom_categories=custom)
        self.assertAlmostEqual(calc_v.effective_unit_price, 9.5, places=6)
        cls_l_explicit = classify_alert(
            calc=calc_v, benchmark=cold, analysis=analysis_v, history_low="",
            cold_start_baselines={f"{CUSTOM_CAT}|元/L": 9.5}, rules=rules,
        )
        self.assertIsNone(cls_l_explicit.tier)  # strict <, equal does not trigger
        cls_l_custom = classify_alert(
            calc=calc_v, benchmark=cold, analysis=analysis_v, history_low="",
            cold_start_baselines={}, rules=rules,
        )
        self.assertEqual(cls_l_custom.tier, "normal")  # 9.5 < 10


class HistoryAndMemoryTests(unittest.TestCase):
    def test_local_cohort_and_brand_cooldown_unit_isolation(self) -> None:
        tmp = _tempdir(self)
        db = str(tmp / "hist.db")
        init_db(db)
        # Synthetic whitelist keeps the fictional brand's head tier verifiable.
        hist_rules = _rules(category_allowed_brands={"调味-常规生抽老抽": ["示例牌"]})
        # Insert 3 completed days for weight (元/斤) and volume (元/500ml).
        for idx, (price, day_ago) in enumerate(((5.0, 7), (6.0, 6), (7.0, 5))):
            a = _analysis(
                category="调味-常规生抽老抽", series_or_product="生抽",
                final_cash_price=price, unit_spec_value=500, unit_spec_unit="g",
                packs_per_item=1, buy_quantity=1, evidence_quotes=[f"{price}元"],
            )
            c = _calc(a, title=f"示例牌 生抽 500g {price}元")
            append_price_history_quote(
                db, calc=c, analysis=a, deal=_deal(title=f"示例牌 生抽 500g {price}元"),
                now=T0 - day_ago * 86400, event_id=100 + idx, rules=hist_rules,
            )
        for idx, (price, day_ago) in enumerate(((4.0, 7), (5.0, 6), (6.0, 5))):
            a = _analysis(
                category="调味-常规生抽老抽", series_or_product="生抽",
                final_cash_price=price, unit_spec_value=500, unit_spec_unit="ml",
                packs_per_item=1, buy_quantity=1, evidence_quotes=[f"{price}元"],
            )
            c = _calc(a, title=f"示例牌 生抽 500ml {price}元")
            append_price_history_quote(
                db, calc=c, analysis=a, deal=_deal(title=f"示例牌 生抽 500ml {price}元"),
                now=T0 - day_ago * 86400, event_id=200 + idx, rules=hist_rules,
            )
        weight_a = _analysis(
            category="调味-常规生抽老抽", series_or_product="生抽",
            final_cash_price=5.5, unit_spec_value=500, unit_spec_unit="g",
            packs_per_item=1, buy_quantity=1, evidence_quotes=["5.5元"],
        )
        weight_c = _calc(weight_a, title="示例牌 生抽 500g 5.5元")
        volume_a = _analysis(
            category="调味-常规生抽老抽", series_or_product="生抽",
            final_cash_price=4.5, unit_spec_value=500, unit_spec_unit="ml",
            packs_per_item=1, buy_quantity=1, evidence_quotes=["4.5元"],
        )
        volume_c = _calc(volume_a, title="示例牌 生抽 500ml 4.5元")
        lw = query_local_stats(db, calc=weight_c, now=T0)
        lv = query_local_stats(db, calc=volume_c, now=T0)
        self.assertEqual((lw.days, lw.median_unit), (3, 6.0))
        self.assertEqual((lv.days, lv.median_unit), (3, 5.0))
        cw = query_cohort_local_stats(db, calc=weight_c, now=T0)
        cv = query_cohort_local_stats(db, calc=volume_c, now=T0)
        self.assertEqual((cw.days, cw.median_unit), (3, 6.0))
        self.assertEqual((cv.days, cv.median_unit), (3, 5.0))
        self.assertNotEqual(
            build_item_match_key(weight_a, weight_c, _deal()),
            build_item_match_key(volume_a, volume_c, _deal()),
        )

        # Brand near-price cooldown must not mix weight/volume labels.
        db_w = str(tmp / "cool_w.db")
        db_v = str(tmp / "cool_v.db")
        init_db(db_w)
        init_db(db_v)
        _insert_cooldown_history(db_w, "w1", unit="元/斤", price=6.0, sent_at=T0 - 60)
        _insert_cooldown_history(db_v, "v1", unit="元/500ml", price=4.0, sent_at=T0 - 60)
        base_kw = dict(
            now=T0, minutes=120, owner_chat_id=OWNER, kind="normal",
            category="调味-常规生抽老抽", brand="示例牌", order_total_known=1,
            ledger_eligible=1, display_only=0, calc_ok=True, tissue_size=None,
            same_item_key="deal:new", item_match_key="new-item",
        )
        self.assertFalse(check_brand_deal_cooldown(
            db_w, standard_unit_label="元/斤", effective_unit_price=6.1, **base_kw
        ))
        self.assertTrue(check_brand_deal_cooldown(
            db_w, standard_unit_label="元/500ml", effective_unit_price=4.1, **base_kw
        ))
        self.assertFalse(check_brand_deal_cooldown(
            db_v, standard_unit_label="元/500ml", effective_unit_price=4.1, **base_kw
        ))
        self.assertTrue(check_brand_deal_cooldown(
            db_v, standard_unit_label="元/斤", effective_unit_price=6.1, **base_kw
        ))

        # Price memory keys isolate 500g vs 500ml and old custom jin vs new jin_or_liter.
        obs_w = build_price_memory_observation(
            deal=_deal(title="示例牌 生抽 500g 5.5元"), analysis=weight_a, calc=weight_c
        )
        obs_v = build_price_memory_observation(
            deal=_deal(title="示例牌 生抽 500ml 4.5元"), analysis=volume_a, calc=volume_c
        )
        self.assertIsNotNone(obs_w)
        self.assertIsNotNone(obs_v)
        self.assertNotEqual(obs_w.memory_key, obs_v.memory_key)
        old_rules = _rules({CUSTOM_CAT: _custom_cfg("jin")})
        new_rules = _rules({CUSTOM_CAT: _custom_cfg("jin_or_liter")})
        old_a = _analysis(category=CUSTOM_CAT, brand="示例牌", series_or_product="洗衣液",
                          final_cash_price=10.0, unit_spec_value=1, unit_spec_unit="kg",
                          packs_per_item=1, buy_quantity=1, evidence_quotes=["10元"])
        old_c = _calc(old_a, custom_categories=old_rules.custom_categories)
        new_c = _calc(old_a, custom_categories=new_rules.custom_categories)
        self.assertAlmostEqual(old_c.effective_unit_price, 5.0, places=6)
        self.assertAlmostEqual(new_c.effective_unit_price, 5.0, places=6)
        obs_old = build_price_memory_observation(
            deal=_deal(title="示例牌 洗衣液 1kg 10元"), analysis=old_a, calc=old_c,
            custom_categories=old_rules.custom_categories,
        )
        obs_new = build_price_memory_observation(
            deal=_deal(title="示例牌 洗衣液 1kg 10元"), analysis=old_a, calc=new_c,
            custom_categories=new_rules.custom_categories,
        )
        self.assertIn("custom_unit:jin|", obs_old.memory_key)
        self.assertIn("custom_unit:jin_or_liter|", obs_new.memory_key)
        self.assertNotEqual(obs_old.memory_key, obs_new.memory_key)
        # Historical 元/斤 ledger rows remain queryable under new jin_or_liter weight calc.
        db_c = str(tmp / "hist_custom.db")
        init_db(db_c)
        for idx in range(3):
            c_hist = _calc(old_a, custom_categories=old_rules.custom_categories)
            append_price_history_quote(
                db_c, calc=c_hist, analysis=old_a,
                deal=_deal(title="示例牌 洗衣液 1kg 10元"),
                now=T0 - (5 - idx) * 86400, event_id=300 + idx,
                custom_categories=old_rules.custom_categories,
            )
        new_stats = query_local_stats(db_c, calc=new_c, now=T0)
        self.assertEqual(new_stats.days, 3)
        self.assertAlmostEqual(new_stats.median_unit, 5.0, places=6)

    def test_old_condiment_memory_price_drop_still_works(self) -> None:
        tmp = _tempdir(self)
        db = str(tmp / "oldmem.db")
        init_db(db)
        old_a = _analysis(
            category="调味-蚝油", series_or_product="蚝油", final_cash_price=24.0,
            unit_spec_value=2, unit_spec_unit="kg", packs_per_item=1, buy_quantity=1,
            evidence_quotes=["24元"],
        )
        old_c = _calc(old_a, title="示例牌 蚝油 2kg 24元")
        self.assertTrue(old_c.ok, old_c.invalid_reason)
        old_obs = build_price_memory_observation(
            deal=_deal(title="示例牌 蚝油 2kg 24元"), analysis=old_a, calc=old_c
        )
        new_a = _analysis(
            category="调味-蚝油", series_or_product="蚝油", final_cash_price=22.0,
            unit_spec_value=2, unit_spec_unit="kg", packs_per_item=1, buy_quantity=1,
            evidence_quotes=["22元"],
        )
        new_c = _calc(new_a, title="示例牌 蚝油 2kg 22元")
        new_obs = build_price_memory_observation(
            deal=_deal(title="示例牌 蚝油 2kg 22元"), analysis=new_a, calc=new_c
        )
        self.assertEqual(old_obs.memory_key, new_obs.memory_key)
        recorded = record_price_memory_observation(
            db, deal=_deal(title="示例牌 蚝油 2kg 24元"), analysis=old_a, calc=old_c,
            now=T0 - 3600, event_id=1,
        )
        self.assertIsNotNone(recorded)
        preview = preview_price_memory_drop(
            db, deal=_deal(title="示例牌 蚝油 2kg 22元"), analysis=new_a,
            calc=new_c, now=T0,
        )
        self.assertIsNotNone(preview)
        self.assertEqual(preview["previous_price_cents"], 2400)
        self.assertEqual(preview["current_price_cents"], 2200)
        self.assertAlmostEqual(new_c.effective_unit_price, 5.5, places=6)
        cls = classify_alert(
            calc=new_c, benchmark=BenchmarkSnapshot(
                local_days=0, local_count=0, local_min_unit=None,
                local_avg_unit=None, cold_start=True,
            ),
            analysis=new_a, history_low="",
            cold_start_baselines={"调味-蚝油|元/斤": 4.5},
        )
        self.assertIsNone(cls.tier)
        self.assertNotIn("cold_start_baseline", cls.reasons)
        out = asyncio.run(evaluate_analysis(
            db_path=db, deal=_deal(title="示例牌 蚝油 2kg 22元", price_raw="22"),
            analysis=new_a, now=T0, dry_run=False, chat_id=OWNER, persist=True,
            cold_start_baselines={"调味-蚝油|元/斤": 4.5},
        ))
        self.assertEqual(out.decision, DECISION_ANALYZED)
        self.assertIsNotNone(out.notification)
        self.assertEqual(out.notification.kind, "price_drop")


class PromptAndAdapterTests(unittest.IsolatedAsyncioTestCase):
    def test_prompt_suffix_dynamic_disabled_import_override_and_versions(self) -> None:
        self.assertIs(normalize_disabled_categories, parser_normalize_disabled_categories)
        custom = {
            "测试-活跃": _custom_cfg(
                "jin_or_liter", description="活跃<说明>", import_only=False,
            ),
            "测试-停用": _custom_cfg(
                "per_piece", low=0.05, high=500.0, baseline=None,
                description="停用项", import_only=True,
            ),
            "测试-导入": _custom_cfg(
                "liter", description="需进口证明", import_only=True,
            ),
        }
        disabled = ["测试-停用", "油-大豆菜籽油", "不存在-品类", "测试-停用", " 油-大豆菜籽油 "]
        self.assertEqual(normalize_disabled_categories(None), ())
        self.assertEqual(normalize_disabled_categories(""), ())
        self.assertEqual(normalize_disabled_categories(123), ())
        self.assertEqual(
            normalize_disabled_categories("油-大豆菜籽油"), ("油-大豆菜籽油",)
        )
        self.assertEqual(
            normalize_disabled_categories(disabled, custom),
            tuple(sorted(["油-大豆菜籽油", "测试-停用"])),
        )
        # Generator consumed once.
        gen = (x for x in ("测试-停用", "测试-停用", "不存在"))
        self.assertEqual(normalize_disabled_categories(gen, custom), ("测试-停用",))
        # Base prompt unchanged when suffix empty and contains updated rule 6.
        self.assertEqual(build_system_prompt(), SYSTEM_PROMPT)
        self.assertEqual(build_system_prompt({}, ()), SYSTEM_PROMPT)
        self.assertEqual(effective_prompt_version(), PROMPT_VERSION)
        self.assertIn("酱油、生抽、老抽、蚝油、食醋按原文填 g/kg/斤 或 ml/L", SYSTEM_PROMPT)
        self.assertIn("不自行转换", SYSTEM_PROMPT)
        self.assertIn("食用油必须用 ml 或 L", SYSTEM_PROMPT)
        self.assertIn("整提/整箱总重", SYSTEM_PROMPT)
        base_prompt = build_system_prompt(custom, disabled)
        self.assertTrue(base_prompt.startswith(SYSTEM_PROMPT))
        self.assertIn("测试-活跃", base_prompt)
        self.assertIn("jin_or_liter", base_prompt)
        self.assertIn("元/斤", base_prompt)
        self.assertIn("元/L", base_prompt)
        self.assertIn("【补充：已停用品类（严禁归入）】", base_prompt)
        self.assertIn("- 测试-停用", base_prompt)
        self.assertIn("- 油-大豆菜籽油", base_prompt)
        self.assertNotIn('"category":"测试-停用"', base_prompt)
        self.assertNotIn("不存在-品类", base_prompt)
        self.assertNotIn("报表组", base_prompt)
        self.assertNotIn("category_allowed_brands", base_prompt)
        self.assertIn("活跃<说明>", base_prompt)
        self.assertIn("基础第2、8条", base_prompt)
        self.assertIn("is_genuine_import=false", base_prompt)
        self.assertIn("import_origin_evidence=null", base_prompt)
        self.assertIn("测试-活跃", base_prompt)
        # import_only=true category is not in the import-override target list.
        override_tail = base_prompt.split("产地限制覆盖", 1)[1].split("上述覆盖", 1)[0]
        self.assertIn("测试-活跃", override_tail)
        self.assertNotIn("测试-导入", override_tail)
        # All suffix pieces are unified and stable under order/duplicates/unknown.
        version = effective_prompt_version(custom, disabled)
        self.assertRegex(version, r"^" + PROMPT_VERSION + r"\+c[0-9a-f]{8}$")
        reordered_custom = dict(reversed(list(custom.items())))
        self.assertEqual(
            build_system_prompt(reordered_custom, list(reversed(disabled))),
            base_prompt,
        )
        self.assertEqual(
            effective_prompt_version(reordered_custom, list(reversed(disabled))), version
        )
        # Unknown/duplicate disabled terms do not enter suffix/hash.
        self.assertEqual(
            build_system_prompt(custom, ["测试-停用", "油-大豆菜籽油"]),
            base_prompt,
        )
        self.assertEqual(
            effective_prompt_version(custom, ["测试-停用", "油-大豆菜籽油"]), version
        )
        # Only built-in disabled (no custom at all) still produces disabled suffix.
        builtin_disabled_prompt = build_system_prompt(None, ["纸品-卷纸", "不存在"])
        self.assertIn("【补充：已停用品类（严禁归入）】", builtin_disabled_prompt)
        self.assertIn("- 纸品-卷纸", builtin_disabled_prompt)
        self.assertNotEqual(
            effective_prompt_version(None, ["纸品-卷纸"]), PROMPT_VERSION
        )
        # All custom disabled: _custom_prompt_suffix empty, disabled prompt remains.
        all_off = ["测试-活跃", "测试-停用", "测试-导入", "油-大豆菜籽油"]
        self.assertEqual(_custom_prompt_suffix(custom, all_off), "")
        all_off_prompt = build_system_prompt(custom, all_off)
        self.assertNotIn('"category":"测试-活跃"', all_off_prompt)
        self.assertIn("- 测试-活跃", all_off_prompt)
        # Baseline/range/report_group do not affect prompt/version; semantic fields do.
        meta_changed = {
            **custom,
            "测试-活跃": {**custom["测试-活跃"], "baseline": 9.0, "range": [1.0, 20.0],
                          "report_group": "另一组"},
        }
        self.assertEqual(build_system_prompt(meta_changed, disabled), base_prompt)
        self.assertEqual(effective_prompt_version(meta_changed, disabled), version)
        for variant in (
            {**custom, "测试-活跃": {**custom["测试-活跃"], "description": "活跃2"}},
            {**custom, "测试-活跃": {**custom["测试-活跃"], "import_only": True}},
            {**custom, "测试-活跃": {**custom["测试-活跃"], "unit_mode": "jin"}},
        ):
            self.assertNotEqual(build_system_prompt(variant, disabled), base_prompt)
            self.assertNotEqual(effective_prompt_version(variant, disabled), version)
        # Disabled category changes also change prompt/version and cache key.
        deal = _deal()
        self.assertNotEqual(
            build_parse_cache_key_for_deal(deal, prompt_version=version),
            build_parse_cache_key_for_deal(deal, prompt_version=PROMPT_VERSION),
        )
        changed_disabled = build_system_prompt(custom, ["油-大豆菜籽油"])
        self.assertNotEqual(changed_disabled, base_prompt)
        self.assertNotEqual(
            effective_prompt_version(custom, ["油-大豆菜籽油"]), version
        )
        # Message/request body use the same suffix.
        msgs = build_messages(deal, custom_categories=custom, disabled_categories=disabled)
        self.assertEqual(msgs[0]["content"], base_prompt)
        self.assertEqual(json.loads(msgs[1]["content"]).keys(), {
            "title", "summary", "category_raw", "price_raw", "history_low", "source"
        })
        # Disabled block standalone helper.
        self.assertIn("【补充：已停用品类（严禁归入）】", _disabled_prompt_suffix(["油-大豆菜籽油"]))
        self.assertEqual(_disabled_prompt_suffix(["不存在"]), "")
        self.assertEqual(_dynamic_prompt_suffix(custom, disabled), base_prompt[len(SYSTEM_PROMPT):])

    async def test_call_adapter_matrix_and_real_request_body(self) -> None:
        custom = {
            "测试-活跃": _custom_cfg("jin_or_liter", description="活跃说明"),
            "测试-停用": _custom_cfg("per_piece", low=0.05, high=500.0,
                                     baseline=None, description="停用说明"),
        }
        disabled = tuple(sorted(["油-大豆菜籽油", "测试-停用"]))
        deal = _deal(title="示例牌 蚝油 2kg 22元")
        base_analysis = _analysis()

        class OnlyQuota:
            def __init__(self):
                self.calls = 0
                self.kwargs = None

            async def analyze(self, deal, quota_check=None):
                self.calls += 1
                self.kwargs = {}
                return base_analysis

        class OnlyCustom:
            def __init__(self):
                self.calls = 0
                self.kwargs = None

            async def analyze(self, deal, quota_check=None, custom_categories=None):
                self.calls += 1
                self.kwargs = {"custom_categories": custom_categories}
                return base_analysis

        class OnlyDisabled:
            def __init__(self):
                self.calls = 0
                self.kwargs = None

            async def analyze(self, deal, quota_check=None, disabled_categories=None):
                self.calls += 1
                self.kwargs = {"disabled_categories": disabled_categories}
                return base_analysis

        class Both:
            def __init__(self):
                self.calls = 0
                self.kwargs = None

            async def analyze(self, deal, quota_check=None, custom_categories=None,
                              disabled_categories=None):
                self.calls += 1
                self.kwargs = {
                    "custom_categories": custom_categories,
                    "disabled_categories": disabled_categories,
                }
                return base_analysis

        class Recorder:
            def __init__(self):
                self.calls = 0
                self.kwargs = None

            async def analyze(self, deal, quota_check=None, **kwargs):
                self.calls += 1
                self.kwargs = dict(kwargs)
                return base_analysis

        qc = lambda: (True, 1, 10, False)

        only_q = OnlyQuota()
        out = await call_deepseek_analyze(
            only_q, deal, custom_categories=custom, disabled_categories=disabled, quota_check=qc
        )
        self.assertEqual(out.category, CAT)
        self.assertEqual(only_q.calls, 1)

        only_c = OnlyCustom()
        await call_deepseek_analyze(
            only_c, deal, custom_categories=custom, disabled_categories=disabled, quota_check=qc
        )
        self.assertEqual(only_c.calls, 1)
        self.assertIn("测试-活跃", only_c.kwargs["custom_categories"])

        only_d = OnlyDisabled()
        await call_deepseek_analyze(
            only_d, deal, custom_categories=custom, disabled_categories=disabled, quota_check=qc
        )
        self.assertEqual(only_d.calls, 1)
        self.assertEqual(only_d.kwargs["disabled_categories"], disabled)

        both = Both()
        await call_deepseek_analyze(
            both, deal, custom_categories=custom,
            disabled_categories=(x for x in disabled), quota_check=qc,
        )
        self.assertEqual(both.calls, 1)
        self.assertIn("测试-活跃", both.kwargs["custom_categories"])
        self.assertEqual(both.kwargs["disabled_categories"], disabled)

        rec = Recorder()
        await call_deepseek_analyze(
            rec, deal, custom_categories=custom, disabled_categories=disabled, quota_check=qc
        )
        self.assertEqual(rec.calls, 1)
        self.assertIn("custom_categories", rec.kwargs)
        self.assertEqual(rec.kwargs["disabled_categories"], disabled)
        rec_empty = Recorder()
        await call_deepseek_analyze(rec_empty, deal, custom_categories={}, disabled_categories=[])
        self.assertEqual(rec_empty.calls, 1)
        self.assertNotIn("custom_categories", rec_empty.kwargs)
        self.assertNotIn("disabled_categories", rec_empty.kwargs)
        rec_unknown = Recorder()
        await call_deepseek_analyze(
            rec_unknown, deal, custom_categories={}, disabled_categories=["不存在"]
        )
        self.assertNotIn("disabled_categories", rec_unknown.kwargs)

        class BoomBoth:
            def __init__(self):
                self.calls = 0
                self.quota_calls = 0

            async def analyze(self, deal, quota_check=None, custom_categories=None,
                              disabled_categories=None):
                self.calls += 1
                if quota_check is not None:
                    quota_check()
                    self.quota_calls += 1
                raise TypeError("internal boom")

        boom = BoomBoth()
        with self.assertRaises(TypeError):
            await call_deepseek_analyze(
                boom, deal, custom_categories=custom, disabled_categories=disabled,
                quota_check=qc,
            )
        self.assertEqual((boom.calls, boom.quota_calls), (1, 1))

        # Real DeepSeekClient request body/analyze carries exact same system content.
        captured: list[dict] = []
        quota_calls = 0

        def quota_check():
            nonlocal quota_calls
            quota_calls += 1
            return (True, quota_calls, 10, False)

        def handler(request: httpx.Request) -> httpx.Response:
            captured.append(json.loads(request.content.decode("utf-8")))
            content = json.dumps(_analysis_data(category="调味-蚝油"), ensure_ascii=False)
            return httpx.Response(200, json={"choices": [{"message": {"content": content}}]})

        client = DeepSeekClient(api_key="test-key", model="fake-model",
                                transport=httpx.MockTransport(handler))
        try:
            expected_system = build_system_prompt(custom, disabled)
            body = client.build_request_body(
                deal, custom_categories=custom, disabled_categories=disabled
            )
            self.assertEqual(body["messages"][0]["content"], expected_system)
            out = await call_deepseek_analyze(
                client, deal, custom_categories=custom,
                disabled_categories=disabled, quota_check=quota_check,
            )
            self.assertEqual(out.category, CAT)
            self.assertEqual(quota_calls, 1)
            self.assertEqual(len(captured), 1)
            self.assertEqual(captured[0]["messages"][0]["content"], expected_system)
            self.assertEqual(
                list(json.loads(captured[0]["messages"][1]["content"]).keys()),
                ["title", "summary", "category_raw", "price_raw", "history_low", "source"],
            )
        finally:
            await client.aclose()


class MainSnapshotAndBoundaryTests(unittest.IsolatedAsyncioTestCase):
    def test_snapshot_normalizes_disabled_and_publishes_prompt_version(self) -> None:
        custom = {
            "测试-B": _custom_cfg("jin_or_liter", description="B"),
            "测试-A": _custom_cfg("liter", description="A"),
        }
        rules = _rules(
            custom,
            disabled_categories=["测试-B", "油-大豆菜籽油", "未知", "测试-B", " 油-大豆菜籽油 "],
        )
        snap = main._make_rules_snapshot(
            rules, rules_used="test", rules_warning=None, meta={}, warnings=[],
            source="rules",
        )
        expected_disabled = tuple(sorted(["测试-B", "油-大豆菜籽油"]))
        self.assertEqual(snap.disabled_categories, expected_disabled)
        self.assertEqual(
            snap.prompt_version,
            effective_prompt_version(snap.custom_categories, snap.disabled_categories),
        )
        self.assertNotEqual(snap.prompt_version, PROMPT_VERSION)
        self.assertIn("测试-B", build_system_prompt(snap.custom_categories, snap.disabled_categories))
        # Publish syncs legacy and new state fields.
        app = SimpleNamespace(state=SimpleNamespace(
            settings=SimpleNamespace(db_path=None),
            rules=rules,
            rules_snapshot=snap,
            custom_categories=snap.custom_categories,
            rules_info=snap.rules_info,
            rules_used="test",
            rules_warning=None,
            dairy_import_only=False,
        ))
        main._publish_rules_snapshot(app, snap)
        self.assertEqual(app.state.disabled_categories, snap.disabled_categories)
        self.assertEqual(app.state.rules_snapshot.prompt_version, snap.prompt_version)

    async def test_inflight_snapshot_and_cache_prompt_version_with_real_client(self) -> None:
        tmp = _tempdir(self)
        db = str(tmp / "inflight.db")
        init_db(db)
        custom = {
            "测试-旧": _custom_cfg("jin", description="旧"),
            "测试-新": _custom_cfg("per_piece", low=0.05, high=500.0, baseline=None,
                                   description="新"),
        }
        rules_old = _rules(custom, disabled_categories=["测试-新"])
        rules_new = _rules(custom, disabled_categories=["测试-旧"])
        snap_old = main._make_rules_snapshot(
            rules_old, rules_used="old", rules_warning=None, meta={}, warnings=[],
            source="rules",
        )
        snap_new = main._make_rules_snapshot(
            rules_new, rules_used="new", rules_warning=None, meta={}, warnings=[],
            source="rules",
        )
        self.assertNotEqual(snap_old.prompt_version, snap_new.prompt_version)
        captured_systems: list[str] = []

        def handler(request: httpx.Request) -> httpx.Response:
            body = json.loads(request.content.decode("utf-8"))
            captured_systems.append(body["messages"][0]["content"])
            content = json.dumps(_analysis_data(
                category="调味-蚝油", brand="示例牌", series_or_product="蚝油",
                final_cash_price=22.0, unit_spec_value=2, unit_spec_unit="kg",
                packs_per_item=1, buy_quantity=1, evidence_quotes=["22元"],
            ), ensure_ascii=False)
            return httpx.Response(200, json={"choices": [{"message": {"content": content}}]})

        client = DeepSeekClient(api_key="test-key", model="fake-model",
                                transport=httpx.MockTransport(handler))
        settings = SimpleNamespace(
            db_path=db, dry_run=True, deepseek_model="fake-model",
            deepseek_api_key="test-key", tg_enabled=False, tg_allowed_chat_id=OWNER,
            daily_llm_cap=10, enable_photo_cards=False, user_region_province="",
            user_region_city="", region_hard_filter=False, tg_broadcast_chat_ids=(),
            watch_broadcast_enabled=False, wecom_configured=False, wecom_to_users=(),
            wecom_corp_id="", wecom_agent_id=None, wecom_secret="", wecom_proxy_url="",
        )
        app = SimpleNamespace(state=SimpleNamespace(
            settings=settings, deepseek=client, xianbao_client=None,
            xianbao_public=None, media_fetcher=None, dispatcher=None, bot=None,
            rules=rules_new, rules_snapshot=snap_new,
            custom_categories=snap_new.custom_categories,
            disabled_categories=snap_new.disabled_categories,
            wecom_client=None,
        ))
        try:
            payload = {
                "title": "示例牌 蚝油 2kg 22元", "summary": "实付22元",
                "price_raw": "22", "history_low": "",
                "url": "https://www.smzdm.com/p/900400011/",
            }
            deal = parse_xianbao_payload(payload)
            eid1 = insert_event(
                db, deal=deal, decision=DECISION_PENDING,
                reason="pending_llm;prefilter:none", now=T0,
            )
            # In-flight event uses old snapshot even though app.state has new snapshot.
            await main._process_pending_event(app, int(eid1), rules_snapshot=snap_old)
            self.assertEqual(len(captured_systems), 1)
            self.assertEqual(
                captured_systems[0],
                build_system_prompt(snap_old.custom_categories, snap_old.disabled_categories),
            )
            self.assertIn("- 测试-新", captured_systems[0])
            self.assertIn("测试-旧", captured_systems[0])
            with closing(connect(db)) as conn:
                ev1 = dict(conn.execute("SELECT * FROM event_log WHERE id=?", (eid1,)).fetchone())
                cache1 = [dict(r) for r in conn.execute("SELECT * FROM parse_cache ORDER BY rowid")]
            self.assertEqual(ev1["decision"], DECISION_ANALYZED)
            self.assertEqual(ev1["prompt_version"], snap_old.prompt_version)
            self.assertEqual(cache1[-1]["prompt_version"], snap_old.prompt_version)
            self.assertEqual(len(cache1), 1)
            # New event uses new snapshot; prompt version differs so cache misses and
            # request carries the new disabled list.
            payload2 = dict(payload, url="https://www.smzdm.com/p/900400012/")
            eid2 = insert_event(
                db, deal=parse_xianbao_payload(payload2), decision=DECISION_PENDING,
                reason="pending_llm;prefilter:none", now=T0 + 1,
            )
            await main._process_pending_event(app, int(eid2), rules_snapshot=snap_new)
            self.assertEqual(len(captured_systems), 2)
            self.assertEqual(
                captured_systems[1],
                build_system_prompt(snap_new.custom_categories, snap_new.disabled_categories),
            )
            self.assertIn("- 测试-旧", captured_systems[1])
            with closing(connect(db)) as conn:
                ev2 = dict(conn.execute("SELECT * FROM event_log WHERE id=?", (eid2,)).fetchone())
                caches = [dict(r) for r in conn.execute("SELECT * FROM parse_cache ORDER BY rowid")]
            self.assertEqual(ev2["prompt_version"], snap_new.prompt_version)
            self.assertEqual(len(caches), 2)
            self.assertEqual(
                {row["prompt_version"] for row in caches},
                {snap_old.prompt_version, snap_new.prompt_version},
            )
        finally:
            await client.aclose()

    async def test_steps_reprice_uses_inflight_snapshot_prompt_and_disabled(self) -> None:
        tmp = _tempdir(self)
        db = str(tmp / "reprice.db")
        init_db(db)
        custom = {
            "测试-旧": _custom_cfg("jin", description="旧"),
            "测试-新": _custom_cfg("per_piece", low=0.05, high=500.0, baseline=None,
                                   description="新"),
        }
        rules = _rules(custom, disabled_categories=["测试-新"])
        snap = main._make_rules_snapshot(
            rules, rules_used="test", rules_warning=None, meta={}, warnings=[],
            source="rules",
        )
        systems: list[str] = []
        request_users: list[dict] = []

        def handler(request: httpx.Request) -> httpx.Response:
            body = json.loads(request.content.decode("utf-8"))
            systems.append(body["messages"][0]["content"])
            request_users.append(json.loads(body["messages"][1]["content"]))
            if len(systems) == 1:
                data = _analysis_data(
                    category="面点-常规猪肉水饺馄饨", brand="示例牌丙",
                    series_or_product="猪肉水饺", final_cash_price=9.8,
                    unit_spec_value=None, unit_spec_unit=None,
                    packs_per_item=1, buy_quantity=1,
                    evidence_quotes=["9.8元"],
                )
            else:
                data = _analysis_data(
                    category="面点-常规猪肉水饺馄饨", brand="示例牌丙",
                    series_or_product="猪肉水饺", final_cash_price=9.8,
                    unit_spec_value=450, unit_spec_unit="g",
                    packs_per_item=1, buy_quantity=1,
                    evidence_quotes=["450g×1到手9.8元"],
                )
            return httpx.Response(200, json={
                "choices": [{"message": {"content": json.dumps(data, ensure_ascii=False)}}]
            })

        client = DeepSeekClient(api_key="test-key", model="fake-model",
                                transport=httpx.MockTransport(handler))
        media = SimpleNamespace(
            ref=SimpleNamespace(source="smzdm"),
            buy_steps=["450g×1到手9.8元"],
            detail_image=None, product_image=None,
            detail_image_url=None, main_image_url=None, buy_url=None,
        )

        class FakeMediaFetcher:
            async def fetch_for_card(self, url, budget=None):
                return media

        settings = Settings(
            dry_run=False,
            webhook_token="test-token",
            tg_bot_token="test-bot-token",
            tg_allowed_chat_id=OWNER,
            tg_broadcast_chat_ids=(),
            deepseek_api_key="test-key",
            deepseek_model="fake-model",
            daily_llm_cap=10,
            db_path=db,
            log_dir=str(tmp / "logs"),
            rules_path=str(DEFAULT_RULES_EXAMPLE),
            enable_photo_cards=True,
            enable_monthly_report=False,
        )
        app = SimpleNamespace(state=SimpleNamespace(
            settings=settings, deepseek=client, media_fetcher=FakeMediaFetcher(),
            xianbao_client=None, xianbao_public=None, dispatcher=None, bot=None,
            wecom_client=None, rules=rules, rules_snapshot=snap,
        ))
        payload = {
            "title": "示例牌丙 猪肉水饺 好价 9.8元", "summary": "好价速冲",
            "price_raw": "9.8", "url": "https://www.smzdm.com/p/900400021/",
            "history_low": "历史新低", "source": "xianbao_zdm",
        }
        deal = parse_xianbao_payload(payload)
        eid = insert_event(
            db, deal=deal, decision=DECISION_PENDING,
            reason="pending_llm;prefilter:none", now=T0,
        )
        try:
            await main._process_pending_event(app, int(eid), rules_snapshot=snap)
        finally:
            await client.aclose()
        expected = build_system_prompt(snap.custom_categories, snap.disabled_categories)
        self.assertEqual(len(systems), 2)
        self.assertEqual(systems[0], expected)
        self.assertEqual(systems[1], expected)
        self.assertIn("- 测试-新", systems[0])
        self.assertNotIn('"category":"测试-新"', systems[0])
        self.assertIn("原帖怎么买步骤", request_users[1]["summary"])
        self.assertIn("450g×1到手9.8元", request_users[1]["summary"])
        with closing(connect(db)) as conn:
            ev = dict(conn.execute("SELECT * FROM event_log WHERE id=?", (eid,)).fetchone())
            ph = conn.execute("SELECT * FROM price_history").fetchall()
            cache = [dict(r) for r in conn.execute("SELECT * FROM parse_cache ORDER BY rowid")]
        self.assertIn("reprice=steps_ok", ev["reason"])
        self.assertEqual(ev["prompt_version"], snap.prompt_version)
        self.assertEqual(len(ph), 1)
        self.assertEqual(ph[0]["category"], "面点-常规猪肉水饺馄饨")
        self.assertEqual(len(cache), 1)
        self.assertEqual(cache[0]["prompt_version"], snap.prompt_version)

    async def test_business_boundaries_import_override_uncertainty_and_manual_buy(self) -> None:
        tmp = _tempdir(self)
        db = str(tmp / "biz.db")
        init_db(db)
        custom = {
            "测试-精选洗衣液": _custom_cfg(
                "jin_or_liter", low=0.1, high=200.0, baseline=5.0,
                import_only=False, description="合成洗衣液说明",
            ),
        }
        rules = _rules(
            custom,
            disabled_categories=["油-特级初榨橄榄油", "测试-精选洗衣液"],
            category_allowed_brands={"测试-精选洗衣液": ["示例牌"]},
        )
        # Disabled built-in is rejected before calc/ledger/memory.
        oil_a = _analysis(
            category="油-特级初榨橄榄油", brand="示例牌丁", series_or_product="橄榄油",
            final_cash_price=50.0, unit_spec_value=1, unit_spec_unit="L",
            packs_per_item=1, buy_quantity=1, evidence_quotes=["50元"],
        )
        out_disabled = await evaluate_analysis(
            db_path=db, deal=_deal(title="示例牌丁 特级初榨橄榄油 1L 50元"),
            analysis=oil_a, now=T0, dry_run=False, chat_id=OWNER, persist=True,
            rules=rules,
        )
        self.assertEqual(out_disabled.decision, DECISION_DROPPED_NON_TARGET)
        self.assertTrue(out_disabled.reason.startswith("category_disabled:"))
        with closing(connect(db)) as conn:
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM price_history").fetchone()[0], 0)
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM price_memory_observations").fetchone()[0], 0)
        # import_only=false custom category passes without import evidence; model keeps false.
        active_rules = _rules(
            custom,
            disabled_categories=["油-特级初榨橄榄油"],
            category_allowed_brands={"测试-精选洗衣液": ["示例牌"]},
        )
        wash_a = _analysis(
            category="测试-精选洗衣液", brand="示例牌", series_or_product="洗衣液",
            brand_tier="other", final_cash_price=20.0, unit_spec_value=1,
            unit_spec_unit="kg", packs_per_item=1, buy_quantity=1,
            is_genuine_import=False, import_origin_evidence=None,
            evidence_quotes=["20元"], uncertainties=[], parse_confidence="high",
        )
        out_wash = await evaluate_analysis(
            db_path=db, deal=_deal(title="示例牌 洗衣液 1kg 20元", price_raw="20"),
            analysis=wash_a, now=T0, dry_run=False, chat_id=OWNER, persist=True,
            rules=active_rules,
        )
        self.assertEqual(out_wash.decision, DECISION_ANALYZED)
        self.assertEqual(out_wash.ledger_action, "appended")
        # Model origin/price doubts are not cleared automatically; low confidence stays conservative.
        doubt = _analysis(
            **{**_analysis_data(), **{
                "category": "测试-精选洗衣液", "brand": "示例牌", "series_or_product": "洗衣液",
                "brand_tier": "other", "final_cash_price": 20.0, "unit_spec_value": 1,
                "unit_spec_unit": "kg", "packs_per_item": 1, "buy_quantity": 1,
                "uncertainties": ["产地不明"], "parse_confidence": "high",
                "evidence_quotes": ["20元"],
            }}
        )
        out_doubt = await evaluate_analysis(
            db_path=db, deal=_deal(title="示例牌 洗衣液 1kg 20元"),
            analysis=doubt, now=T0 + 1, dry_run=False, chat_id=OWNER, persist=True,
            rules=active_rules,
        )
        self.assertEqual(out_doubt.decision, DECISION_DROPPED_UNPRICEABLE)
        self.assertTrue(out_doubt.reason.startswith("unpriceable:uncertain_parse"))
        low_conf = _analysis(
            category="测试-精选洗衣液", brand="示例牌", series_or_product="洗衣液",
            brand_tier="other", final_cash_price=20.0, unit_spec_value=1,
            unit_spec_unit="kg", packs_per_item=1, buy_quantity=1,
            parse_confidence="low", evidence_quotes=["20元"],
        )
        out_low = await evaluate_analysis(
            db_path=db, deal=_deal(title="示例牌 洗衣液 1kg 20元"),
            analysis=low_conf, now=T0 + 2, dry_run=False, chat_id=OWNER, persist=True,
            rules=active_rules,
        )
        self.assertEqual(out_low.decision, DECISION_DROPPED_UNPRICEABLE)
        self.assertTrue(out_low.reason.startswith("unpriceable:confidence_not_high"))
        # Old disabled category returned by model is dropped.
        old_a = _analysis(
            category="进口-洗衣液", brand="示例牌戊", series_or_product="洗衣液",
            final_cash_price=20.0, unit_spec_value=1, unit_spec_unit="kg",
            packs_per_item=1, buy_quantity=1, is_genuine_import=True,
            import_origin_evidence="原装进口", evidence_quotes=["20元"],
        )
        out_old = await evaluate_analysis(
            db_path=db, deal=_deal(title="示例牌戊 原装进口 洗衣液 1kg 20元"),
            analysis=old_a, now=T0 + 3, dry_run=False, chat_id=OWNER, persist=True,
            rules=_rules(custom, disabled_categories=["进口-洗衣液"]),
        )
        self.assertEqual(out_old.decision, DECISION_DROPPED_NON_TARGET)
        self.assertEqual(out_old.reason, "category_disabled:进口-洗衣液")
        # Manual ledger is allowed to record disabled builtin and disabled custom.
        manual_rules = _rules(custom, disabled_categories=["油-特级初榨橄榄油", "测试-精选洗衣液"])

        class FakeManualDeepSeek:
            def __init__(self):
                self.calls = []

            async def analyze(self, deal, quota_check=None, custom_categories=None):
                self.calls.append((deal.title, custom_categories))
                if "橄榄油" in deal.title:
                    return oil_a
                return wash_a

        fake = FakeManualDeepSeek()
        bot = TelegramBot(
            token="123456:FAKE-TOKEN", allowed_chat_id=OWNER, proxy="",
            db_path=db, dry_run=True, started_at=T0, rules=manual_rules,
            rules_getter=lambda: manual_rules, deepseek=fake,
            daily_llm_cap=10, llm_configured=True,
        )
        sent: list[str] = []

        async def fake_send(text, **kwargs):
            sent.append(str(text))
            return True

        bot.send_message = fake_send  # type: ignore[assignment]
        try:
            await bot._cmd_buy(["特级初榨橄榄油", "1L", "50元"])
            await bot._cmd_buy(["示例牌", "洗衣液", "1kg", "20元"])
            with closing(connect(db)) as conn:
                cats = [r[0] for r in conn.execute(
                    "SELECT category FROM purchase_history ORDER BY id"
                ).fetchall()]
        finally:
            await bot.stop()
        self.assertIn("油-特级初榨橄榄油", cats)
        self.assertIn("测试-精选洗衣液", cats)
        self.assertEqual(len(fake.calls), 2)
        for _title, seen_custom in fake.calls:
            self.assertIn("测试-精选洗衣液", seen_custom)
            self.assertNotIn("测试-停用", seen_custom)
        self.assertFalse(any("暂不可用" in m or "未记账" in m for m in sent))
        # Radar prompt remains separate from product disabled list.
        self.assertNotIn("测试-双单位", STEAL_SYSTEM_PROMPT)
        self.assertNotIn("油-特级初榨橄榄油", STEAL_SYSTEM_PROMPT)


if __name__ == "__main__":
    unittest.main()
