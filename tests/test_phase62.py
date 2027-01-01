"""v1.1.31 R1/R2/R3 focused regressions with synthetic data and isolated transactions."""
from __future__ import annotations

import time
import unittest
from contextlib import closing
from types import SimpleNamespace

from app import db, main, watches
from app.calculator import (
    CALC_VERSION,
    _outer_pack_conflict,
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
from test_phase58 import _calc, _paper_analysis, _paper_deal, _tempdir
from test_phase59 import _all_counts

T0 = 1_800_000_000
TITLE_R1 = "维达 抽纸巾 3层 100抽×72包 3箱装"
SUM_R1 = "每箱24包，下单1件实付69.90元"
TITLE_R2 = "维达 抽纸 100抽 每箱24包×3箱"
TITLE_PAPER = "清风 抽纸 4层 320张×24包（80抽/包） 23.9元"


def _outer_quote(packs: int, buy: int, price: float = 69.90):
    return _paper_analysis(
        brand="维达", series_or_product="抽纸巾", tissue_layers=3,
        packs_per_item=packs, buy_quantity=buy, unit_spec_value=100,
        unit_spec_unit="抽", final_cash_price=price,
        evidence_quotes=[f"{price:.2f}元"],
        how_to_buy="下单1件" if buy == 1 else f"拍{buy}件",
    )


def _gift_quote(value: int = 80, packs: int = 24, buy: int = 1):
    return _paper_analysis(
        unit_spec_value=value, unit_spec_unit="抽",
        packs_per_item=packs, buy_quantity=buy, tissue_layers=4,
        final_cash_price=23.9, evidence_quotes=["23.9元"],
    )


def _milk_quote(packs: int, buy: int):
    return _paper_analysis(
        category="乳品-常规纯牛奶", brand="示例牌", series_or_product="纯牛奶",
        brand_tier="head", unit_spec_value=250, unit_spec_unit="ml",
        packs_per_item=packs, buy_quantity=buy, tissue_layers=None,
        final_cash_price=39.9, evidence_quotes=["39.9元"],
    )


def _fake_ds_class():
    class _FakeDS:
        model = "deepseek-chat"
        def __init__(self, a):
            self.a = a
        async def analyze(self, d, *, quota_check=None):
            if quota_check:
                quota_check()
            return self.a
    return _FakeDS


def _fake_app(settings, analysis):
    return SimpleNamespace(state=SimpleNamespace(
        settings=settings, deepseek=_fake_ds_class()(analysis),
        xianbao_client=None, xianbao_public=None, media_fetcher=None,
        dispatcher=None, bot=None, wecom_client=None,
    ))


def _snapshot(rules):
    return main._make_rules_snapshot(
        rules, rules_used="synthetic", rules_warning=None,
        meta={}, warnings=[], source="synthetic",
    )


class R1R2R3MatrixTests(unittest.TestCase):
    def test_R1_single_item_contains_multiple_boxes_and_wrong_quantities(self):
        cases = (
            (TITLE_R1, SUM_R1),
            (TITLE_R1, "每箱24包，共72包，下单1件实付69.90元"),
            (TITLE_R1, "每箱24包，拍1件实付69.90元"),
            ("维达 抽纸巾 3层 100抽 共72包 3箱装", SUM_R1),
        )
        for title, summary in cases:
            with self.subTest(title=title[-18:], summary=summary[:16]):
                c = _calc(_outer_quote(72, 1), title, summary)
                self.assertTrue(c.ok, c.invalid_reason)
                self.assertAlmostEqual(c.total_standard_units, 72.0, places=9)
                self.assertEqual(c.cash_total_cents, 6990)
                self.assertAlmostEqual(c.effective_unit_price, 69.90 / 72, places=9)
                self.assertAlmostEqual(c.effective_unit_price, 0.9708333333, places=9)
        for packs, buy in ((24, 1), (24, 3), (72, 3), (216, 1)):
            with self.subTest(packs=packs, buy=buy):
                c = _calc(_outer_quote(packs, buy), TITLE_R1, SUM_R1)
                self.assertFalse(c.ok)
                self.assertEqual(c.invalid_reason, "quantity_conflict")
                self.assertIn("outer_pack_double_count", c.detail or "")
                self.assertEqual(c.total_standard_units, 0.0)
        # Existing explicit-order and no-order decompositions remain valid.
        for title, packs, buy in (
            ("维达 抽纸 100抽 每箱24包×3箱", 24, 3),
            ("维达 抽纸 100抽 每箱24包拍3箱", 24, 3),
            ("维达 抽纸 100抽 每件24包拍3件", 24, 3),
            ("维达 抽纸 100抽 共72包，每箱24包，3箱装", 72, 1),
            ("维达 抽纸 100抽 共72包，每箱24包，3箱装", 24, 3),
            ("维达 抽纸 100抽 每箱24包 3箱装", 24, 3),
        ):
            with self.subTest(pos=title, packs=packs, buy=buy):
                c = _calc(_outer_quote(packs, buy), title, "实付69.90元")
                self.assertTrue(c.ok, (title, c.invalid_reason))
                self.assertAlmostEqual(c.total_standard_units, 72.0, places=9)

    def test_R2_duplicate_and_complementary_per_box_evidence(self):
        for title, summary in (
            (TITLE_R2, "每箱24包，实付69.90元"),
            ("每箱24包，实付69.90元", TITLE_R2),
            ("维达 抽纸 100抽 每箱24包×3箱 每箱24包", "实付69.90元"),
            ("维达 抽纸 100抽 每箱24包×3箱 每箱24包×3箱", "实付69.90元"),
            ("维达 抽纸 100抽 每箱24包", "每箱24包×3箱，实付69.90元"),
            ("每箱24包×3箱，实付69.90元", "维达 抽纸 100抽 每箱24包"),
        ):
            with self.subTest(title=title[:24], summary=summary[:14]):
                c = _calc(_outer_quote(24, 3), title, summary)
                self.assertTrue(c.ok, c.invalid_reason)
                self.assertAlmostEqual(c.total_standard_units, 72.0, places=9)
                self.assertEqual(c.cash_total_cents, 6990)
        # Same evidence, duplicate or complementary: no exception, no repeated multiply.
        self.assertEqual(_outer_pack_conflict(TITLE_R2, "每箱24包", 24, 3), "")
        self.assertEqual(_outer_pack_conflict("每箱24包", TITLE_R2, 24, 3), "")
        self.assertEqual(
            _outer_pack_conflict("维达 抽纸 100抽 每箱24包", "每箱24包×3箱", 24, 3),
            "",
        )

    def test_R2_conflicting_per_box_evidence_rejects_stably(self):
        for bad in ("每箱12包", "每箱24包×2箱", "每箱24盒", "每提24包"):
            with self.subTest(bad=bad):
                forward = _calc(
                    _outer_quote(24, 3), TITLE_R2, bad + "，实付69.90元",
                )
                reverse = _calc(
                    _outer_quote(24, 3), bad + "，实付69.90元", TITLE_R2,
                )
                for c in (forward, reverse):
                    self.assertFalse(c.ok)
                    self.assertEqual(c.invalid_reason, "quantity_conflict")
                    self.assertIn("outer_pack_double_count", c.detail or "")
                    self.assertEqual(c.total_standard_units, 0.0)
                d1 = _outer_pack_conflict(TITLE_R2, bad, 24, 3)
                d2 = _outer_pack_conflict(bad, TITLE_R2, 24, 3)
                self.assertTrue(d1 and d2)
                self.assertEqual(d1, d2)

    def test_R1_R2_combined_repeated_per_box_with_explicit_item_order(self):
        title = TITLE_R1 + " 每箱24包"
        summary = "共72包，每箱24包，3箱装，下单1件实付69.90元"
        good = _calc(_outer_quote(72, 1), title, summary)
        self.assertTrue(good.ok, good.invalid_reason)
        self.assertAlmostEqual(good.total_standard_units, 72.0, places=9)
        self.assertEqual(good.cash_total_cents, 6990)
        bad = _calc(_outer_quote(24, 1), title, summary)
        self.assertFalse(bad.ok)
        self.assertEqual(bad.invalid_reason, "quantity_conflict")
        self.assertIn("outer_pack_double_count", bad.detail or "")
        self.assertEqual(bad.total_standard_units, 0.0)

    def test_R3_same_category_gift_never_proves_main(self):
        for summary in ("赠抽纸80抽×24包", "赠纸巾80抽×2包", "赠品：抽纸80抽×24包"):
            with self.subTest(summary=summary):
                kind = "抽纸" if "抽纸" in summary else "纸巾"
                title = f"清风 {kind} 4层 320张×24包 23.9元"
                c = _calc(_gift_quote(80), title, summary)
                self.assertFalse(c.ok)
                self.assertEqual(c.invalid_reason, "zhang_needs_verify")
                self.assertEqual(c.total_standard_units, 0.0)
                main_summary = _paper_main_text_only(_paper_norm_field(summary))
                self.assertNotIn("80抽", main_summary)
                self.assertNotIn("24包", main_summary)
                main_title = _paper_main_text_only(_paper_norm_field(title))
                self.assertIn("320张x24包", main_title)

    def test_R3_explicit_main_with_same_category_gift(self):
        for summary in ("赠抽纸100抽×2包", "赠纸巾100抽×2包"):
            with self.subTest(summary=summary):
                c = _calc(_gift_quote(80), TITLE_PAPER, summary)
                self.assertTrue(c.ok, c.invalid_reason)
                self.assertAlmostEqual(c.total_standard_units, 19.2, places=9)
                self.assertEqual(c.cash_total_cents, 2390)
                self.assertAlmostEqual(c.effective_unit_price, 1.2447916667, places=9)
                main_summary = _paper_main_text_only(_paper_norm_field(summary))
                self.assertNotIn("100抽", main_summary)
                self.assertNotIn("2包", main_summary)
        for title, summary in (
            ("赠抽纸100抽×2包；主品清风 抽纸 4层 320张×24包（80抽/包） 23.9元", "实付23.9元"),
            ("赠抽纸100抽×2包，清风 抽纸 4层 320张×24包（80抽/包） 23.9元", "实付23.9元"),
        ):
            with self.subTest(first=title[:18]):
                c = _calc(_gift_quote(80), title, summary)
                self.assertTrue(c.ok, c.invalid_reason)
                self.assertAlmostEqual(c.total_standard_units, 19.2, places=9)
                self.assertEqual(c.cash_total_cents, 2390)
                self.assertAlmostEqual(c.effective_unit_price, 1.2447916667, places=9)
        c72 = _calc(
            _outer_quote(72, 1), TITLE_R1,
            "每箱24包，下单1件，赠抽纸100抽×2包，实付69.90元",
        )
        self.assertTrue(c72.ok, c72.invalid_reason)
        self.assertAlmostEqual(c72.total_standard_units, 72.0, places=9)
        self.assertEqual(c72.cash_total_cents, 6990)
        # Explicit main 80 draws still rejects model 320 draws (张/抽 conflict).
        bad = _calc(
            _gift_quote(320), TITLE_PAPER, "赠抽纸100抽×2包，实付23.9元",
        )
        self.assertFalse(bad.ok)
        self.assertEqual(bad.invalid_reason, "zhang_vs_chou_conflict")
        self.assertEqual(bad.total_standard_units, 0.0)

    def test_three_frozen_examples_unchanged(self):
        for title in (
            "清风 抽纸 4层 320张×24包（每包共80抽） 23.9元",
            "清风 抽纸 4层 320张×24包 80抽纸巾 23.9元",
            "清风 抽纸 4层 320张×24包（80抽/包） 买1箱 23.9元",
        ):
            with self.subTest(title=title[-20:]):
                c = _calc(_gift_quote(80), title, "实付23.9元")
                self.assertFalse(c.ok)
                self.assertEqual(c.invalid_reason, "zhang_needs_verify")
                self.assertEqual(c.total_standard_units, 0.0)

    def test_v1130_regressions_and_nonpaper_controls(self):
        for title in (
            "维达 抽纸 100抽 20包 两箱装",
            "维达 抽纸 100抽 ２０包 两箱装",
            "维达 抽纸 100抽 二十包 二箱装",
        ):
            with self.subTest(title=title[-14:]):
                bad = _calc(_outer_quote(20, 2), title, "实付69.90元")
                self.assertEqual(bad.invalid_reason, "quantity_conflict")
                self.assertIn("outer_pack_double_count", bad.detail or "")
        for phrase in ("无需拍3件", "不要拍3件", "不用下单3件", "不是拍3件"):
            with self.subTest(phrase=phrase):
                c = _calc(
                    _outer_quote(72, 3),
                    "维达 抽纸 100抽 72包 3箱装，" + phrase,
                    "实付69.90元",
                )
                self.assertEqual(c.invalid_reason, "quantity_conflict")
        for title, summary in (
            ("维达 抽纸 100抽×72包", "3箱装，下单1件，实付69.90元"),
            ("3箱装，下单1件，实付69.90元", "维达 抽纸 100抽×72包"),
        ):
            with self.subTest(cross=title[:12]):
                c = _calc(_outer_quote(72, 3), title, summary)
                self.assertEqual(c.invalid_reason, "quantity_conflict")
                self.assertIn("outer_pack_double_count", c.detail or "")
        # Existing postpositive and segmented gift boundaries retain zhang risk.
        for title, summary in (
            ("清风 抽纸 4层 320张×24包，正装湿巾80抽（赠品）", "实付23.9元"),
            ("清风 抽纸 4层 320张×24包", "赠正装湿巾；规格80抽"),
            ("清风 抽纸 4层 320张×24包 湿巾80抽【赠品】", "实付23.9元"),
        ):
            with self.subTest(title=title[:20]):
                c = _calc(_gift_quote(80), title, summary)
                self.assertEqual(c.invalid_reason, "zhang_needs_verify")
                self.assertEqual(c.total_standard_units, 0.0)
        # Existing wet-wipe gift 8 packs x 3 sets does not affect main 24 packs.
        c24 = _calc(_outer_quote(24, 1), "维达 抽纸 100抽×24包", "赠湿巾8包3组装")
        self.assertTrue(c24.ok, c24.invalid_reason)
        self.assertAlmostEqual(c24.total_standard_units, 24.0, places=9)
        # Non-paper duplicate/complementary per-box descriptions and no-outer normal quote.
        for title, summary, packs, buy in (
            ("示例牌 纯牛奶 250ml×24盒 每箱24盒×3箱", "每箱24盒，实付39.9元", 24, 3),
            ("每箱24盒，实付39.9元", "示例牌 纯牛奶 250ml×24盒 每箱24盒×3箱", 24, 3),
            ("示例牌 纯牛奶 250ml×24盒", "实付39.9元", 24, 1),
        ):
            with self.subTest(milk=title[:18]):
                c = _calc(_milk_quote(packs, buy), title, summary)
                self.assertTrue(c.ok, c.invalid_reason)

    def test_calc_version_cache_key_and_earlier_gates(self):
        self.assertEqual(CALC_VERSION, "p2.1-calc-11")
        self.assertEqual(PROMPT_VERSION, "p2.1-llm-20270101-7")
        self.assertEqual(WECOM_FORMAT_VERSION, "1")
        deal = _paper_deal(TITLE_R1, SUM_R1, price_raw="69.90")
        old_key = build_parse_cache_key_for_deal(
            deal, prompt_version=PROMPT_VERSION, calc_version="p2.1-calc-9",
        )
        new_key = build_parse_cache_key_for_deal(deal)
        self.assertNotEqual(old_key, new_key)
        self.assertEqual(new_key, build_parse_cache_key_for_deal(deal))
        low = _paper_analysis(
            brand="维达", series_or_product="抽纸巾", tissue_layers=3,
            packs_per_item=72, buy_quantity=1, unit_spec_value=100,
            unit_spec_unit="抽", final_cash_price=69.9,
            evidence_quotes=["69.9元"], parse_confidence="low",
        )
        self.assertEqual(
            _calc(low, TITLE_R1, SUM_R1).invalid_reason, "confidence_not_high",
        )
        old_cached = LLMAnalysis.model_validate_json(
            _outer_quote(24, 1).model_dump_json()
        )
        c = _calc(old_cached, TITLE_R1, SUM_R1)
        self.assertEqual(c.invalid_reason, "quantity_conflict")
        self.assertIn("outer_pack_double_count", c.detail or "")


class R1R2R3TransactionTests(unittest.IsolatedAsyncioTestCase):
    def _seed_outer_memory(self, db_path: str, mode: str):
        if mode == "r1":
            title, summary = TITLE_R1, "每箱24包，下单1件实付99.90元"
            analysis, packs, buy = _outer_quote(72, 1, 99.90), 72, 1
        else:
            title, summary = TITLE_R2, "每箱24包，实付99.90元"
            analysis, packs, buy = _outer_quote(24, 3, 99.90), 24, 3
        deal = _paper_deal(title, summary, price_raw="99.90")
        calc = _calc(analysis, deal.title, deal.summary)
        self.assertTrue(calc.ok, calc.invalid_reason)
        rec = record_price_memory_observation(
            db_path, deal=deal, analysis=analysis, calc=calc, now=T0,
        )
        self.assertIsNotNone(rec)
        return rec["memory_key"]

    def _seed_paper_memory(self, db_path: str, now: int | None = None):
        deal = _paper_deal(TITLE_PAPER, "下单1件实付39.90元", price_raw="39.90")
        analysis = _paper_analysis(final_cash_price=39.9, evidence_quotes=["39.9元"])
        calc = _calc(analysis, deal.title, deal.summary)
        self.assertTrue(calc.ok, calc.invalid_reason)
        rec = record_price_memory_observation(
            db_path, deal=deal, analysis=analysis, calc=calc,
            now=int(time.time()) - 1000 if now is None else now,
        )
        self.assertIsNotNone(rec)
        return rec["memory_key"]

    def _negative_cases(self):
        return (
            ("R1", TITLE_R1, SUM_R1, _outer_quote(24, 1), 69.90,
             "quantity_conflict", "outer_pack_double_count", "outer"),
            ("R2", TITLE_R2, "每箱12包，实付69.90元", _outer_quote(24, 3), 69.90,
             "quantity_conflict", "outer_pack_double_count", "outer"),
            ("R3", "清风 抽纸 4层 320张×24包 23.9元", "赠抽纸80抽×24包",
             _gift_quote(80), 23.9, "zhang_needs_verify", "zhang=", "paper"),
        )

    async def test_negative_transactions_zero_side_effects_and_preset_memory(self):
        for label, title, summary, analysis, price, reason, detail, seed_mode in self._negative_cases():
            with self.subTest(label=label):
                tmp = _tempdir(self)
                settings = _settings(tmp)
                db_path = settings.db_path
                init_db(db_path)
                seed_key = (
                    self._seed_paper_memory(db_path)
                    if seed_mode == "paper"
                    else self._seed_outer_memory(db_path, seed_mode)
                )
                with closing(connect(db_path)) as conn:
                    mem_before = [dict(r) for r in conn.execute(
                        "SELECT * FROM product_price_memory ORDER BY memory_key"
                    )]
                deal = _paper_deal(title, summary, price_raw=f"{price:.2f}" if price != 23.9 else "23.9")
                calc = _calc(analysis, title, summary)
                self.assertFalse(calc.ok)
                self.assertEqual(calc.invalid_reason, reason)
                self.assertIn(detail, calc.detail or "")
                self.assertEqual(calc.total_standard_units, 0.0)
                self.assertIsNone(build_price_memory_observation(deal=deal, analysis=analysis, calc=None))
                self.assertIsNone(build_price_memory_observation(deal=deal, analysis=analysis, calc=calc))
                self.assertIsNone(preview_price_memory_drop(db_path, deal=deal, analysis=analysis, calc=calc, now=T0 + 5))
                self.assertIsNone(record_price_memory_observation(db_path, deal=deal, analysis=analysis, calc=calc, now=T0 + 5))
                before = _all_counts(db_path)
                rules = RuleSet(cold_start_baselines={"纸品-抽纸常规3层": 0.85})
                for persist in (True, False):
                    out = await evaluate_analysis(
                        db_path=db_path, deal=deal, analysis=analysis, now=T0 + 10,
                        dry_run=False, chat_id=42, persist=persist, rules=rules,
                    )
                    self.assertEqual(out.decision, DECISION_DROPPED_UNPRICEABLE)
                    self.assertTrue(out.reason.startswith("unpriceable:" + reason), out.reason)
                    self.assertIsNone(out.notification)
                    if not persist:
                        persist_analysis_side_effects(
                            db_path, deal=deal, analysis=analysis, outcome=out,
                            now=T0 + 10, event_id=1,
                        )
                self.assertEqual(_all_counts(db_path), before)
                # Full event transaction via process_pending_event.
                watches.add_watch(db_path, "抽纸", 5000, T0)
                eid = insert_event(
                    db_path, deal=deal, decision=db.DECISION_PENDING,
                    reason="pending_llm;prefilter:none", now=T0 + 30,
                    processing_status="pending",
                )
                app = _fake_app(settings, analysis)
                await main._process_pending_event(app, eid, rules_snapshot=_snapshot(rules))
                with closing(connect(db_path)) as conn:
                    ev = dict(conn.execute("SELECT * FROM event_log WHERE id=?", (eid,)).fetchone())
                    mem_after = [dict(r) for r in conn.execute(
                        "SELECT * FROM product_price_memory ORDER BY memory_key"
                    )]
                self.assertEqual(ev["decision"], DECISION_DROPPED_UNPRICEABLE)
                self.assertTrue(ev["reason"].startswith("unpriceable:" + reason), ev["reason"])
                self.assertEqual(ev["processing_status"], "done")
                self.assertEqual(_all_counts(db_path), before)
                self.assertEqual(mem_after, mem_before)
                self.assertEqual(len(mem_after), 1)
                self.assertEqual(mem_after[0]["memory_key"], seed_key)

    async def test_old_cached_wrong_json_negative_transactions(self):
        for label, title, summary, analysis, price, reason, detail, seed_mode in self._negative_cases():
            with self.subTest(label=label):
                tmp = _tempdir(self)
                settings = _settings(tmp)
                db_path = settings.db_path
                init_db(db_path)
                seed_key = (
                    self._seed_paper_memory(db_path)
                    if seed_mode == "paper"
                    else self._seed_outer_memory(db_path, seed_mode)
                )
                deal = _paper_deal(title, summary, price_raw=f"{price:.2f}" if price != 23.9 else "23.9")
                cached = LLMAnalysis.model_validate_json(analysis.model_dump_json())
                with closing(connect(db_path)) as conn:
                    mem_before = [dict(r) for r in conn.execute(
                        "SELECT * FROM product_price_memory ORDER BY memory_key"
                    )]
                before = _all_counts(db_path)
                out = await evaluate_analysis(
                    db_path=db_path, deal=deal, analysis=cached, now=T0 + 60,
                    dry_run=False, chat_id=42, persist=True,
                    rules=RuleSet(cold_start_baselines={"纸品-抽纸常规3层": 0.85}),
                )
                self.assertEqual(out.decision, DECISION_DROPPED_UNPRICEABLE)
                self.assertIn(reason, out.reason)
                self.assertIsNone(out.notification)
                self.assertEqual(_all_counts(db_path), before)
                with closing(connect(db_path)) as conn:
                    mem_after = [dict(r) for r in conn.execute(
                        "SELECT * FROM product_price_memory ORDER BY memory_key"
                    )]
                self.assertEqual(mem_after, mem_before)
                self.assertEqual(mem_after[0]["memory_key"], seed_key)

    async def test_positive_transactions_ledger_formula_and_notification(self):
        # R1 positive: explicit single item containing 3 boxes, 72 packs.
        for label, title, summary, analysis, packs, buy in (
            ("R1", TITLE_R1, SUM_R1, _outer_quote(72, 1), 72, 1),
            ("R2", TITLE_R2, "每箱24包，实付69.90元", _outer_quote(24, 3), 24, 3),
        ):
            with self.subTest(label=label):
                tmp = _tempdir(self)
                settings = _settings(tmp)
                db_path = settings.db_path
                init_db(db_path)
                deal = _paper_deal(title, summary, price_raw="69.90")
                eid = insert_event(
                    db_path, deal=deal, decision=db.DECISION_PENDING,
                    reason="pending_llm;prefilter:none", now=int(time.time()),
                    processing_status="pending",
                )
                rules = RuleSet(cold_start_baselines={"纸品-抽纸常规3层": 0.85})
                app = _fake_app(settings, analysis)
                await main._process_pending_event(app, eid, rules_snapshot=_snapshot(rules))
                with closing(connect(db_path)) as conn:
                    ev = dict(conn.execute("SELECT * FROM event_log WHERE id=?", (eid,)).fetchone())
                    ph = [dict(r) for r in conn.execute(
                        "SELECT * FROM price_history WHERE event_id=?", (eid,)
                    )]
                    nq = [r[0] for r in conn.execute(
                        "SELECT kind FROM notify_queue WHERE event_id=? ORDER BY id", (eid,)
                    )]
                    obs = [dict(r) for r in conn.execute(
                        "SELECT * FROM price_memory_observations WHERE event_id=?", (eid,)
                    )]
                self.assertEqual(ev["decision"], DECISION_ANALYZED)
                self.assertIn("ledger=appended", ev["reason"])
                self.assertEqual(len(ph), 1)
                self.assertAlmostEqual(ph[0]["total_standard_units"], 72.0, places=9)
                self.assertEqual(ph[0]["cash_total_cents"], 6990)
                self.assertAlmostEqual(ph[0]["effective_unit_price"], 0.9708333333, places=9)
                self.assertEqual(ph[0]["packs_per_item"], packs)
                self.assertEqual(ph[0]["buy_quantity"], buy)
                self.assertEqual(nq, [])
                self.assertEqual(len(obs), 1)

        # R3 positive: explicit main 80 draws with same-category gift 100 draws x 2.
        tmp = _tempdir(self)
        settings = _settings(tmp)
        db_path = settings.db_path
        init_db(db_path)
        seed_key = self._seed_paper_memory(db_path, now=int(time.time()) - 1000)
        gift_title = "清风 抽纸 4层 320张×24包（80抽/包），赠抽纸100抽×2包"
        deal = _paper_deal(gift_title, "实付23.9元", price_raw="23.9")
        eid = insert_event(
            db_path, deal=deal, decision=db.DECISION_PENDING,
            reason="pending_llm;prefilter:none", now=int(time.time()),
            processing_status="pending",
        )
        analysis = _gift_quote(80)
        rules = RuleSet(cold_start_baselines={"纸品-抽纸常规3层": 1.3})
        app = _fake_app(settings, analysis)
        await main._process_pending_event(app, eid, rules_snapshot=_snapshot(rules))
        with closing(connect(db_path)) as conn:
            ev = dict(conn.execute("SELECT * FROM event_log WHERE id=?", (eid,)).fetchone())
            ph = [dict(r) for r in conn.execute(
                "SELECT * FROM price_history WHERE event_id=?", (eid,)
            )]
            nq = [dict(r) for r in conn.execute(
                "SELECT kind,status FROM notify_queue WHERE event_id=? ORDER BY id", (eid,)
            )]
            obs = [dict(r) for r in conn.execute(
                "SELECT * FROM price_memory_observations WHERE event_id=?", (eid,)
            )]
            cards = [dict(r) for r in conn.execute(
                "SELECT * FROM card_snapshots WHERE event_id=?", (eid,)
            )]
            mem = [dict(r) for r in conn.execute(
                "SELECT * FROM product_price_memory ORDER BY memory_key"
            )]
        self.assertEqual(ev["decision"], DECISION_ANALYZED)
        self.assertIn("ledger=appended", ev["reason"])
        self.assertEqual(len(ph), 1)
        self.assertAlmostEqual(ph[0]["total_standard_units"], 19.2, places=9)
        self.assertEqual(ph[0]["cash_total_cents"], 2390)
        self.assertAlmostEqual(ph[0]["effective_unit_price"], 1.2447916667, places=9)
        self.assertEqual(ph[0]["packs_per_item"], 24)
        self.assertEqual(ph[0]["buy_quantity"], 1)
        self.assertEqual(ph[0]["unit_spec_value"], 80)
        self.assertEqual(ph[0]["unit_spec_unit"], "抽")
        self.assertEqual(len(obs), 1)
        self.assertIn("80抽×24", obs[0]["spec_hint"] or "")
        self.assertIn("1920", obs[0]["spec_text"] or "")
        self.assertEqual(len(cards), 1)
        self.assertEqual(cards[0]["unit_spec_value"], 80)
        self.assertEqual(cards[0]["packs_per_item"], 24)
        self.assertAlmostEqual(cards[0]["total_standard_units"], 19.2, places=9)
        self.assertIn("1920", cards[0]["spec_summary"] or "")
        self.assertTrue(any(r["memory_key"] == seed_key for r in mem))
        seed_row = next(r for r in mem if r["memory_key"] == seed_key)
        self.assertEqual(seed_row["last_price_cents"], 2390)
        self.assertIn("1920", seed_row["last_spec_text"] or "")
        self.assertGreaterEqual(len(nq), 1)
        self.assertIn("price_drop", [r["kind"] for r in nq])


if __name__ == "__main__":
    unittest.main()
