"""v1.1.30 A/B/C focused regressions with synthetic data and isolated transactions."""
from __future__ import annotations

import json
import tempfile
import time
import unittest
from contextlib import closing
from pathlib import Path
from types import SimpleNamespace

from app import db, main, watches
from app.calculator import (
    CALC_VERSION,
    _outer_pack_conflict,
    _outer_qty,
    _paper_main_text_only,
    _paper_norm_field,
    compute_price,
)
from app.config import RuleSet
from app.db import (
    DECISION_ANALYZED,
    DECISION_DROPPED_UNPRICEABLE,
    connect,
    init_db,
    insert_event,
)
from app.llm_parser import (
    PROMPT_VERSION,
    LLMAnalysis,
    build_parse_cache_key_for_deal,
)
from app.pipeline import evaluate_analysis, persist_analysis_side_effects
from app.price_memory import (
    build_price_memory_observation,
    preview_price_memory_drop,
    record_price_memory_observation,
)
from app.wecom import WECOM_FORMAT_VERSION
from test_phase53 import _settings
from test_phase58 import _calc, _counts, _paper_analysis, _paper_deal, _tempdir
from test_phase59 import _all_counts

T0 = 1_800_000_000
TITLE72 = "维达 抽纸巾 3层 100抽×72包 3箱装"
SUM72 = "下单1件实付69.90元"
PAPER_TITLE = "清风 抽纸 4层 320张×24包（80抽/包）"


def _quote(packs: int, buy: int, price: float = 69.90):
    return _paper_analysis(
        brand="维达", series_or_product="抽纸巾", tissue_layers=3,
        packs_per_item=packs, buy_quantity=buy, unit_spec_value=100,
        unit_spec_unit="抽", final_cash_price=price,
        evidence_quotes=[f"{price:.2f}元"],
        how_to_buy="下单1件" if buy == 1 else "拍3件",
    )


def _paper(value=None, unit="抽", **overrides):
    return _paper_analysis(
        unit_spec_value=value, unit_spec_unit=unit if value is not None else "",
        final_cash_price=23.9, evidence_quotes=["23.9元"], **overrides,
    )


def _paper_quote(packs: int = 24, buy: int = 1, price: float = 23.9, **overrides):
    return _paper_analysis(
        final_cash_price=price, evidence_quotes=[f"{price}元"],
        packs_per_item=packs, buy_quantity=buy, **overrides,
    )


class OuterPackFocusedTests(unittest.TestCase):
    def test_chinese_and_fullwidth_quantities(self):
        self.assertEqual(
            [_outer_qty(x) for x in (
                "一", "二", "两", "三", "四", "五", "六", "七", "八", "九", "十",
                "十一", "十二", "十九", "二十", "三十", "九十九", "99",
            )],
            [1, 2, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 19, 20, 30, 99, 99],
        )
        self.assertIsNone(_outer_qty("两箱"))
        for title in ("维达 抽纸 100抽 20包 两箱装", "维达 抽纸 100抽 ２０包 两箱装",
                      "维达 抽纸 100抽 二十包 二箱装"):
            packs = 20 if ("20" in title or "２０" in title or "二十" in title) else 24
            with self.subTest(title=title):
                bad = _calc(_quote(packs, 2), title, "实付69.90元")
                self.assertEqual(bad.invalid_reason, "quantity_conflict")
                self.assertIn("outer_pack_double_count", bad.detail)
                good = _calc(_quote(packs, 1), title + "，下单1件", "实付69.90元")
                self.assertTrue(good.ok, good.invalid_reason)

    def test_A_negative_matrix_cross_field_and_negated_orders(self):
        for title in (TITLE72, "维达 抽纸巾 3层 100抽×72包 三箱装"):
            for packs, buy in ((72, 3), (216, 1), (72, 2), (72, 4)):
                with self.subTest(title=title[-8:], packs=packs, buy=buy):
                    c = _calc(_quote(packs, buy), title, SUM72)
                    self.assertFalse(c.ok)
                    self.assertEqual(c.invalid_reason, "quantity_conflict")
                    self.assertIn("outer_pack_double_count", c.detail)
                    self.assertEqual(c.total_standard_units, 0.0)
        # Cross-field main evidence (both directions).
        for title, summary in (
            ("维达 抽纸巾 3层 100抽×72包", "3箱装，下单1件，实付69.90元"),
            ("3箱装，下单1件，实付69.90元", "维达 抽纸巾 3层 100抽×72包"),
        ):
            with self.subTest(title=title[:12]):
                c = _calc(_quote(72, 3), title, summary)
                self.assertFalse(c.ok)
                self.assertEqual(c.invalid_reason, "quantity_conflict")
                self.assertIn("outer_pack_double_count", c.detail)
        # Negated purchase instructions are not affirmative evidence.
        for phrase in ("无需拍3件", "不要拍3件", "不用下单3件", "不是拍3件"):
            with self.subTest(phrase=phrase):
                c = _calc(_quote(72, 3), "维达 抽纸 100抽 72包 3箱装，" + phrase, "实付69.90元")
                self.assertFalse(c.ok)
                self.assertEqual(c.invalid_reason, "quantity_conflict")
                self.assertIn("outer_pack_double_count", c.detail)
        # Contradictory main specifications and per-box mismatches must not be exempted.
        for title in (
            "维达 抽纸 100抽 72包 3箱装 共80包",
            "维达 抽纸 100抽 72包 3箱装 每箱72包",
            "维达 抽纸 100抽 72包 3箱装 每箱24盒",
        ):
            with self.subTest(title=title[-14:]):
                c = _calc(_quote(72, 3), title, "实付69.90元")
                self.assertFalse(c.ok)
                self.assertEqual(c.invalid_reason, "quantity_conflict")
                self.assertIn("outer_pack_double_count", c.detail)

    def test_A_positive_rows_and_explicit_multipliers(self):
        for title, packs, buy in (
            (TITLE72, 72, 1),
            ("维达 抽纸 100抽 共72包，每箱24包，3箱装", 72, 1),
            ("维达 抽纸 100抽 每箱24包×3箱", 24, 3),
            ("维达 抽纸 100抽 每箱24包拍3箱", 24, 3),
            ("维达 抽纸 100抽 每件24包拍3件", 24, 3),
            ("维达 抽纸 100抽 3箱装 拍3件", 24, 3),
        ):
            with self.subTest(title=title[-16:], packs=packs, buy=buy):
                c = _calc(_quote(packs, buy), title, "实付69.90元")
                self.assertTrue(c.ok, c.invalid_reason)
                self.assertAlmostEqual(c.total_standard_units, 72.0, places=9)
                self.assertEqual(c.cash_total_cents, 6990)
                self.assertAlmostEqual(c.effective_unit_price, 69.90 / 72, places=9)
        bad_total = _calc(_quote(72, 3), "维达 抽纸 100抽 共72包，每箱24包，3箱装", "实付69.90元")
        self.assertEqual(bad_total.invalid_reason, "quantity_conflict")
        self.assertIn("outer_pack_double_count", bad_total.detail)
        # Existing explicit-order compatibility from phase60.
        self.assertFalse(_outer_pack_conflict(TITLE72, "下单3件", 72, 3))
        self.assertTrue(_outer_pack_conflict(TITLE72, "拍3件，下单1件", 72, 3))
        self.assertTrue(_outer_pack_conflict("72包 共3箱", "拍3件", 72, 3))
        self.assertTrue(_outer_pack_conflict(TITLE72, "赠湿巾每箱72包", 72, 3))

    def test_C_gift_scope_and_normal_nonpaper_controls(self):
        # Main 24 packs + gift 8 packs x 3 sets == 24 must not trigger main conflict.
        c = _calc(_quote(24, 1), "维达 抽纸 100抽×24包", "赠湿巾8包3组装")
        self.assertTrue(c.ok, c.invalid_reason)
        self.assertAlmostEqual(c.total_standard_units, 24.0, places=9)
        # Main 72-pack multi-box with gift 24-pack x 3: main 72x1 must pass.
        c = _calc(_quote(72, 1), TITLE72, "实付69.90元，赠湿巾24包 3组装")
        self.assertTrue(c.ok, c.invalid_reason)
        self.assertAlmostEqual(c.total_standard_units, 72.0, places=9)
        # Gift-first explicit main and post-positive gift remain main-scoped.
        for title, summary in (
            ("赠湿巾24包 3组装；主品100抽×72包 3箱装", "实付69.90元"),
            ("主品100抽×72包 3箱装，湿巾24包 3组装（赠品）", "实付69.90元"),
        ):
            with self.subTest(title=title[:14]):
                good = _calc(_quote(72, 1), title, summary)
                self.assertTrue(good.ok, good.invalid_reason)
                self.assertAlmostEqual(good.total_standard_units, 72.0, places=9)
        # Gift per-box / order words cannot whitelist a bad main 72x3.
        for gift in ("赠品含每箱72包", "赠品拍3件", "赠品：每箱72包", "赠品 拍3件"):
            with self.subTest(gift=gift):
                bad = _calc(_quote(72, 3), TITLE72, "实付69.90元，" + gift)
                self.assertFalse(bad.ok)
                self.assertEqual(bad.invalid_reason, "quantity_conflict")
                self.assertIn("outer_pack_double_count", bad.detail)
        # Normal non-paper multi-box / gift / no-outer controls.
        milk = _paper_analysis(
            category="乳品-常规纯牛奶", brand="示例牌", series_or_product="纯牛奶",
            brand_tier="head", unit_spec_value=250, unit_spec_unit="ml",
            packs_per_item=24, buy_quantity=1, tissue_layers=None,
            final_cash_price=39.9, evidence_quotes=["39.9元"],
        )
        for title, packs, buy in (
            ("示例牌 纯牛奶 250ml×24盒×3箱", 24, 3),
            ("示例牌 纯牛奶 250ml×24盒 每箱24盒×3箱", 24, 3),
            ("示例牌 纯牛奶 250ml×24盒", 24, 1),
            ("示例牌 纯牛奶 250ml×24盒，赠湿巾8包3组装", 24, 1),
        ):
            with self.subTest(title=title):
                m = _paper_analysis(
                    category="乳品-常规纯牛奶", brand="示例牌", series_or_product="纯牛奶",
                    brand_tier="head", unit_spec_value=250, unit_spec_unit="ml",
                    packs_per_item=packs, buy_quantity=buy, tissue_layers=None,
                    final_cash_price=39.9, evidence_quotes=["39.9元"],
                )
                good = _calc(m, title, "实付39.9元")
                self.assertTrue(good.ok, good.invalid_reason)


class GiftAndPaperFocusedTests(unittest.TestCase):
    def test_B_postposed_and_cross_punctuation_gifts_never_prove_main(self):
        cases = [
            ("清风 抽纸 4层 320张×24包，正装湿巾80抽（赠品）", "实付23.9元"),
            ("清风 抽纸 4层 320张×24包，湿巾80抽【赠品】", "实付23.9元"),
            ("清风 抽纸 4层 320张×24包，赠正装湿巾；规格80抽", "实付23.9元"),
            ("清风 抽纸 4层 320张×24包", "正装湿巾80抽（赠品），实付23.9元"),
            ("清风 抽纸 4层 320张×24包 正装湿巾80抽（赠品）", "实付23.9元"),
            ("清风 抽纸 4层 320张×24包 湿巾80抽【赠品】", "实付23.9元"),
            ("清风 抽纸 4层 320张×24包 后接正装湿巾80抽（赠品）", "实付23.9元"),
            ("清风 抽纸 4层 320张×24包", "赠品为正装湿巾80抽，实付23.9元"),
        ]
        for title, summary in cases:
            with self.subTest(title=title[:18], summary=summary[:10]):
                c = _calc(_paper(80), title, summary)
                self.assertFalse(c.ok)
                self.assertEqual(c.invalid_reason, "zhang_needs_verify")
                self.assertEqual(c.total_standard_units, 0.0)
        main_only = _paper_main_text_only(
            _paper_norm_field("清风 抽纸 4层 320张×24包 正装湿巾80抽（赠品）")
        )
        self.assertIn("320张x24包", main_only)
        self.assertNotIn("湿巾", main_only)
        self.assertNotIn("80抽", main_only)
        zhang_only = _calc(_paper(320), "清风 抽纸 4层 320张装×24包", "实付23.9元")
        self.assertEqual(zhang_only.invalid_reason, "zhang_needs_verify")
        conflict = _calc(_paper(320), "清风 抽纸 4层 320张×24包（80抽/包）", "实付23.9元")
        self.assertEqual(conflict.invalid_reason, "zhang_vs_chou_conflict")

    def test_BC_positive_paper_with_gift_and_gift_first(self):
        for title, summary in (
            ("清风 抽纸 4层 320张×24包（80抽/包），赠湿巾8包3组装", "实付23.9元"),
            ("清风 抽纸 4层 320张×24包（80抽/包），湿巾100抽（赠品）", "实付23.9元"),
            ("赠湿巾8包3组装；主品4层320张×24包（80抽/包）", "实付23.9元"),
            ("赠湿巾8包3组装，主品4层320张×24包（80抽/包）", "实付23.9元"),
            ("主品320张×24包（80抽/包），湿巾8包3组装（赠品）", "实付23.9元"),
        ):
            with self.subTest(title=title[:20], summary=summary[:8]):
                c = _calc(_paper(80), title, summary)
                self.assertTrue(c.ok, c.invalid_reason)
                self.assertAlmostEqual(c.total_standard_units, 19.2, places=9)
                self.assertEqual(c.cash_total_cents, 2390)
                self.assertAlmostEqual(c.effective_unit_price, 23.90 / 19.2, places=9)
                self.assertAlmostEqual(c.effective_unit_price, 1.2447916667, places=9)

    def test_three_frozen_examples_unchanged(self):
        for title in (
            "清风 抽纸 4层 320张×24包（每包共80抽） 23.9元",
            "清风 抽纸 4层 320张×24包 80抽纸巾 23.9元",
            "清风 抽纸 4层 320张×24包（80抽/包） 买1箱 23.9元",
        ):
            with self.subTest(title=title[:24]):
                c = _calc(_paper(80), title, "实付23.9元")
                self.assertFalse(c.ok)
                self.assertEqual(c.invalid_reason, "zhang_needs_verify")
                self.assertEqual(c.total_standard_units, 0.0)

    def test_calc_version_cache_key_manual_message_and_normal_paths(self):
        self.assertEqual(CALC_VERSION, "p2.1-calc-11")
        self.assertEqual(PROMPT_VERSION, "p2.1-llm-20270101-7")
        self.assertEqual(WECOM_FORMAT_VERSION, "1")
        deal = _paper_deal(TITLE72, SUM72, price_raw="69.90")
        old_key = build_parse_cache_key_for_deal(
            deal, prompt_version=PROMPT_VERSION, calc_version="p2.1-calc-8",
        )
        new_key = build_parse_cache_key_for_deal(deal)
        self.assertNotEqual(old_key, new_key)
        self.assertEqual(new_key, build_parse_cache_key_for_deal(deal))
        # Old cached wrong JSON is still rejected by the current validator.
        old_json = _quote(72, 3).model_dump_json()
        cached = LLMAnalysis.model_validate_json(old_json)
        self.assertEqual(
            _calc(cached, TITLE72, SUM72).invalid_reason, "quantity_conflict",
        )
        # Manual accounting message remains a refusal (no write path bypass).
        from app.telegram_bot import TelegramBot
        analysis = _quote(72, 3)
        bad = _calc(analysis, TITLE72, SUM72)
        bot = TelegramBot.__new__(TelegramBot)
        msg = bot._manual_invalid_message(analysis, bad)
        self.assertIn("记账", msg)
        self.assertIn("未能", msg)
        self.assertFalse(bad.ok)
        # Earlier confidence gate still works on a valid but low-confidence result.
        low = _paper(80, parse_confidence="low")
        low_calc = _calc(low, PAPER_TITLE, "实付23.9元")
        self.assertEqual(low_calc.invalid_reason, "confidence_not_high")
        # Normal paths remain valid.
        for title, value, packs, layers, units in (
            ("清风 抽纸 100抽×24包 23.9元", 100, 24, 3, 24.0),
            ("清风 抽纸 90抽360张×24包 23.9元", 90, 24, 4, 21.6),
            ("清风 抽纸 100抽×24包 领2张券 23.9元", 100, 24, 3, 24.0),
        ):
            with self.subTest(title=title):
                c = _calc(_paper_analysis(
                    unit_spec_value=value, unit_spec_unit="抽",
                    packs_per_item=packs, tissue_layers=layers,
                    final_cash_price=23.9, evidence_quotes=["23.9元"],
                ), title, "实付23.9元")
                self.assertTrue(c.ok, c.invalid_reason)
                self.assertAlmostEqual(c.total_standard_units, units, places=9)


class FocusedTransactionTests(unittest.IsolatedAsyncioTestCase):
    def _seed_outer_memory(self, db_path: str):
        deal = _paper_deal(TITLE72, "下单1件实付99.90元", price_raw="99.90")
        analysis = _quote(72, 1, price=99.90)
        calc = _calc(analysis, deal.title, deal.summary)
        self.assertTrue(calc.ok, calc.invalid_reason)
        rec = record_price_memory_observation(db_path, deal=deal, analysis=analysis, calc=calc, now=T0)
        self.assertIsNotNone(rec)
        return rec["memory_key"]

    def _seed_paper_memory(self, db_path: str, now: int | None = None):
        deal = _paper_deal(PAPER_TITLE, "下单1件实付39.90元", price_raw="39.90")
        analysis = _paper_analysis(final_cash_price=39.9, evidence_quotes=["39.9元"])
        calc = _calc(analysis, deal.title, deal.summary)
        self.assertTrue(calc.ok, calc.invalid_reason)
        rec = record_price_memory_observation(
            db_path, deal=deal, analysis=analysis, calc=calc,
            now=int(time.time()) - 1000 if now is None else now,
        )
        self.assertIsNotNone(rec)
        return rec["memory_key"]

    async def test_negative_transactions_zero_side_effects_and_preset_memory(self):
        cases = [
            (
                "A", TITLE72, SUM72, _quote(72, 3), _calc(_quote(72, 3), TITLE72, SUM72),
                "quantity_conflict", "outer_pack_double_count",
            ),
            (
                "B", "清风 抽纸 4层 320张×24包，正装湿巾80抽（赠品）", "实付23.9元",
                _paper(80), _calc(_paper(80), "清风 抽纸 4层 320张×24包，正装湿巾80抽（赠品）", "实付23.9元"),
                "zhang_needs_verify", "zhang=",
            ),
            (
                "C", TITLE72, "实付69.90元，赠品每箱72包", _quote(72, 3),
                _calc(_quote(72, 3), TITLE72, "实付69.90元，赠品每箱72包"),
                "quantity_conflict", "outer_pack_double_count",
            ),
        ]
        for label, title, summary, analysis, calc, expect_reason, expect_detail in cases:
            with self.subTest(label=label):
                tmp = _tempdir(self)
                settings = _settings(tmp)
                db_path = settings.db_path
                init_db(db_path)
                seed_key = self._seed_outer_memory(db_path) if label in ("A", "C") else self._seed_paper_memory(db_path)
                with closing(connect(db_path)) as conn:
                    mem_before = [dict(r) for r in conn.execute(
                        "SELECT * FROM product_price_memory ORDER BY memory_key"
                    )]
                self.assertEqual(calc.invalid_reason, expect_reason)
                self.assertIn(expect_detail, calc.detail or "")
                self.assertEqual(calc.total_standard_units, 0.0)
                deal = _paper_deal(title, summary, price_raw="23.9" if label == "B" else "69.90")
                self.assertIsNone(build_price_memory_observation(deal=deal, analysis=analysis, calc=None))
                self.assertIsNone(build_price_memory_observation(deal=deal, analysis=analysis, calc=calc))
                self.assertIsNone(preview_price_memory_drop(db_path, deal=deal, analysis=analysis, calc=calc, now=T0 + 5))
                self.assertIsNone(record_price_memory_observation(db_path, deal=deal, analysis=analysis, calc=calc, now=T0 + 5))
                before = _all_counts(db_path)
                for persist in (True, False):
                    out = await evaluate_analysis(
                        db_path=db_path, deal=deal, analysis=analysis, now=T0 + 10,
                        dry_run=False, chat_id=42, persist=persist,
                        rules=RuleSet(cold_start_baselines={"纸品-抽纸常规3层": 0.85}),
                    )
                    self.assertEqual(out.decision, DECISION_DROPPED_UNPRICEABLE)
                    self.assertTrue(out.reason.startswith("unpriceable:" + expect_reason), out.reason)
                    self.assertIsNone(out.notification)
                    if not persist:
                        persist_analysis_side_effects(
                            db_path, deal=deal, analysis=analysis, outcome=out, now=T0 + 10, event_id=1,
                        )
                self.assertEqual(_all_counts(db_path), before)
                with closing(connect(db_path)) as conn:
                    mem_after = [dict(r) for r in conn.execute(
                        "SELECT * FROM product_price_memory ORDER BY memory_key"
                    )]
                self.assertEqual(mem_after, mem_before)
                self.assertEqual(len(mem_after), 1)
                self.assertEqual(mem_after[0]["memory_key"], seed_key)
                # Full event transaction via process_pending_event.
                watches.add_watch(db_path, "抽纸", 5000, T0)
                eid = insert_event(
                    db_path, deal=deal, decision=db.DECISION_PENDING,
                    reason="pending_llm;prefilter:none", now=T0 + 30, processing_status="pending",
                )
                rules = RuleSet(cold_start_baselines={"纸品-抽纸常规3层": 0.85})
                snap = main._make_rules_snapshot(
                    rules, rules_used="synthetic", rules_warning=None,
                    meta={}, warnings=[], source="synthetic",
                )
                class _FakeDS:
                    model = "deepseek-chat"
                    def __init__(self, a):
                        self.a = a
                    async def analyze(self, d, *, quota_check=None):
                        if quota_check:
                            quota_check()
                        return self.a
                app = SimpleNamespace(state=SimpleNamespace(
                    settings=settings, deepseek=_FakeDS(analysis), xianbao_client=None,
                    xianbao_public=None, media_fetcher=None, dispatcher=None,
                    bot=None, wecom_client=None,
                ))
                await main._process_pending_event(app, eid, rules_snapshot=snap)
                with closing(connect(db_path)) as conn:
                    ev = dict(conn.execute("SELECT * FROM event_log WHERE id=?", (eid,)).fetchone())
                self.assertEqual(ev["decision"], DECISION_DROPPED_UNPRICEABLE)
                self.assertTrue(ev["reason"].startswith("unpriceable:" + expect_reason), ev["reason"])
                self.assertEqual(ev["processing_status"], "done")
                counts = _all_counts(db_path)
                for table in (
                    "price_history", "price_memory_observations", "product_price_memory",
                    "card_snapshots", "notify_queue", "alert_dedup", "watch_seen", "purchase_history",
                ):
                    self.assertEqual(counts[table], before[table], (label, table))

    async def test_old_cached_wrong_json_negative_transaction_zero_side_effects(self):
        tmp = _tempdir(self)
        settings = _settings(tmp)
        db_path = settings.db_path
        init_db(db_path)
        seed_key = self._seed_outer_memory(db_path)
        with closing(connect(db_path)) as conn:
            mem_before = [dict(r) for r in conn.execute(
                "SELECT * FROM product_price_memory ORDER BY memory_key"
            )]
        before = _all_counts(db_path)
        cached = LLMAnalysis.model_validate_json(_quote(72, 3).model_dump_json())
        deal = _paper_deal(TITLE72, SUM72, price_raw="69.90")
        out = await evaluate_analysis(
            db_path=db_path, deal=deal, analysis=cached, now=T0 + 60,
            dry_run=False, chat_id=42, persist=True,
            rules=RuleSet(cold_start_baselines={"纸品-抽纸常规3层": 0.85}),
        )
        self.assertEqual(out.decision, DECISION_DROPPED_UNPRICEABLE)
        self.assertIn("quantity_conflict", out.reason)
        self.assertIsNone(out.notification)
        self.assertEqual(_all_counts(db_path), before)
        with closing(connect(db_path)) as conn:
            mem_after = [dict(r) for r in conn.execute(
                "SELECT * FROM product_price_memory ORDER BY memory_key"
            )]
        self.assertEqual(mem_after, mem_before)
        self.assertEqual(mem_after[0]["memory_key"], seed_key)

    async def test_positive_transactions_ledger_formula_and_normal_notification(self):
        # A positive 72x1 with independent empty history: ledger, no cold-start push.
        tmp = _tempdir(self)
        settings = _settings(tmp)
        db_path = settings.db_path
        init_db(db_path)
        deal = _paper_deal(TITLE72, SUM72, price_raw="69.90")
        eid = insert_event(
            db_path, deal=deal, decision=db.DECISION_PENDING,
            reason="pending_llm;prefilter:none", now=int(time.time()),
            processing_status="pending",
        )
        analysis = _quote(72, 1)
        rules = RuleSet(cold_start_baselines={"纸品-抽纸常规3层": 0.85})
        snap = main._make_rules_snapshot(
            rules, rules_used="synthetic", rules_warning=None,
            meta={}, warnings=[], source="synthetic",
        )
        class _FakeDS:
            model = "deepseek-chat"
            def __init__(self, a):
                self.a = a
            async def analyze(self, d, *, quota_check=None):
                if quota_check:
                    quota_check()
                return self.a
        app = SimpleNamespace(state=SimpleNamespace(
            settings=settings, deepseek=_FakeDS(analysis), xianbao_client=None,
            xianbao_public=None, media_fetcher=None, dispatcher=None,
            bot=None, wecom_client=None,
        ))
        await main._process_pending_event(app, eid, rules_snapshot=snap)
        with closing(connect(db_path)) as conn:
            ev = dict(conn.execute("SELECT * FROM event_log WHERE id=?", (eid,)).fetchone())
            ph = [dict(r) for r in conn.execute("SELECT * FROM price_history WHERE event_id=?", (eid,))]
            nq = [r[0] for r in conn.execute("SELECT kind FROM notify_queue WHERE event_id=? ORDER BY id", (eid,))]
        self.assertEqual(ev["decision"], DECISION_ANALYZED)
        self.assertIn("ledger=appended", ev["reason"])
        self.assertEqual(len(ph), 1)
        self.assertAlmostEqual(ph[0]["total_standard_units"], 72.0, places=9)
        self.assertEqual(ph[0]["cash_total_cents"], 6990)
        self.assertAlmostEqual(ph[0]["effective_unit_price"], 69.90 / 72, places=9)
        self.assertAlmostEqual(ph[0]["effective_unit_price"], 0.9708333333, places=9)
        self.assertEqual(nq, [])

        # B/C positive 80-draw paper with gift: ledger + normal notification path stays enabled.
        tmp2 = _tempdir(self)
        settings2 = _settings(tmp2)
        db2 = settings2.db_path
        init_db(db2)
        seed_key = self._seed_paper_memory(db2, now=int(time.time()) - 1000)
        gift_title = "清风 抽纸 4层 320张×24包（80抽/包），赠湿巾8包3组装"
        gift_deal = _paper_deal(gift_title, "实付23.9元", price_raw="23.9")
        eid2 = insert_event(
            db2, deal=gift_deal, decision=db.DECISION_PENDING,
            reason="pending_llm;prefilter:none", now=int(time.time()),
            processing_status="pending",
        )
        a2 = _paper_quote(price=23.9)
        app2 = SimpleNamespace(state=SimpleNamespace(
            settings=settings2, deepseek=_FakeDS(a2), xianbao_client=None,
            xianbao_public=None, media_fetcher=None, dispatcher=None,
            bot=None, wecom_client=None,
        ))
        rules2 = RuleSet(cold_start_baselines={"纸品-抽纸常规3层": 1.3})
        snap2 = main._make_rules_snapshot(
            rules2, rules_used="synthetic", rules_warning=None,
            meta={}, warnings=[], source="synthetic",
        )
        await main._process_pending_event(app2, eid2, rules_snapshot=snap2)
        with closing(connect(db2)) as conn:
            ev2 = dict(conn.execute("SELECT * FROM event_log WHERE id=?", (eid2,)).fetchone())
            ph2 = [dict(r) for r in conn.execute("SELECT * FROM price_history WHERE event_id=?", (eid2,))]
            nq2 = [dict(r) for r in conn.execute("SELECT kind,status FROM notify_queue WHERE event_id=? ORDER BY id", (eid2,))]
            mem = [dict(r) for r in conn.execute("SELECT * FROM product_price_memory ORDER BY memory_key")]
        self.assertEqual(ev2["decision"], DECISION_ANALYZED)
        self.assertIn("ledger=appended", ev2["reason"])
        self.assertEqual(len(ph2), 1)
        self.assertAlmostEqual(ph2[0]["total_standard_units"], 19.2, places=9)
        self.assertEqual(ph2[0]["cash_total_cents"], 2390)
        self.assertAlmostEqual(ph2[0]["effective_unit_price"], 1.2447916667, places=9)
        self.assertGreaterEqual(len(nq2), 1)
        self.assertIn("price_drop", [r["kind"] for r in nq2])
        self.assertTrue(any(r["memory_key"] == seed_key for r in mem))


if __name__ == "__main__":
    unittest.main()
