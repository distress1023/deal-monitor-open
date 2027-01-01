"""v1.1.32 A/B focused regressions: order totals and cross-clause paper gifts."""
from __future__ import annotations

import time
import unittest
from contextlib import closing
from types import SimpleNamespace

from app import db, main, watches
from app.calculator import (
    CALC_VERSION,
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
TITLE_MAIN72 = "维达 抽纸 100抽×72包 3箱装"
TITLE_PAPER = "清风 抽纸 4层 320张×24包（80抽/包） 23.9元"
TITLE_A1 = "维达 抽纸 100抽 每箱24包"
SUM_A1 = "拍3件，整单共72包，共3箱"


def _quote(packs: int, buy: int, price: float = 69.90):
    return _paper_analysis(
        brand="维达", series_or_product="抽纸巾", tissue_layers=3,
        packs_per_item=packs, buy_quantity=buy, unit_spec_value=100,
        unit_spec_unit="抽", final_cash_price=price,
        evidence_quotes=[f"{price:.2f}元"],
        how_to_buy="下单1件" if buy == 1 else f"拍{buy}件",
    )


def _gift(value: int = 80, packs: int = 24, buy: int = 1):
    return _paper_analysis(
        unit_spec_value=value, unit_spec_unit="抽",
        packs_per_item=packs, buy_quantity=buy, tissue_layers=4,
        final_cash_price=23.9, evidence_quotes=["23.9元"],
    )


def _milk(packs: int, buy: int):
    return _paper_analysis(
        category="乳品-常规纯牛奶", brand="示例牌", series_or_product="纯牛奶",
        brand_tier="head", unit_spec_value=250, unit_spec_unit="ml",
        packs_per_item=packs, buy_quantity=buy, tissue_layers=None,
        final_cash_price=39.9, evidence_quotes=["39.9元"],
    )


class _FakeDS:
    model = "deepseek-chat"
    def __init__(self, a):
        self.a = a
    async def analyze(self, d, *, quota_check=None):
        if quota_check:
            quota_check()
        return self.a


def _app(settings, analysis):
    return SimpleNamespace(state=SimpleNamespace(
        settings=settings, deepseek=_FakeDS(analysis),
        xianbao_client=None, xianbao_public=None, media_fetcher=None,
        dispatcher=None, bot=None, wecom_client=None,
    ))


def _snap(rules):
    return main._make_rules_snapshot(
        rules, rules_used="synthetic", rules_warning=None,
        meta={}, warnings=[], source="synthetic",
    )


class ABMatrixTests(unittest.TestCase):
    def test_A1_A2_order_total_multibox_and_swap(self):
        for packs, buy in ((72, 3), (216, 1), (72, 1)):
            with self.subTest(packs=packs, buy=buy):
                c = _calc(_quote(packs, buy), TITLE_A1, SUM_A1)
                self.assertFalse(c.ok)
                self.assertEqual(c.invalid_reason, "quantity_conflict")
                self.assertIn("outer_pack_double_count", c.detail or "")
                self.assertEqual(c.total_standard_units, 0.0)
        for title, summary in ((TITLE_A1, SUM_A1), (SUM_A1, TITLE_A1)):
            with self.subTest(swapped=title == SUM_A1):
                c = _calc(_quote(24, 3), title, summary)
                self.assertTrue(c.ok, c.invalid_reason)
                self.assertAlmostEqual(c.total_standard_units, 72.0, places=9)
                self.assertEqual(c.cash_total_cents, 6990)
                self.assertAlmostEqual(c.effective_unit_price, 0.9708333333, places=9)

    def test_A3_total_order_variants_and_total_conflicts(self):
        for summary in (
            "每箱24包，拍3件共72包",
            "每箱24包，拍3件，整单合计72包",
            "每箱24包，拍3件，总计72包",
            "每箱24包，拍3件整单共72包，合计72包",
        ):
            with self.subTest(summary=summary):
                good = _calc(_quote(24, 3), TITLE_MAIN72, summary)
                self.assertTrue(good.ok, good.invalid_reason)
                self.assertAlmostEqual(good.total_standard_units, 72.0, places=9)
                self.assertEqual(good.cash_total_cents, 6990)
                bad = _calc(_quote(72, 3), TITLE_MAIN72, summary)
                self.assertFalse(bad.ok)
                self.assertEqual(bad.invalid_reason, "quantity_conflict")
                self.assertIn("outer_pack_double_count", bad.detail or "")
                self.assertEqual(bad.total_standard_units, 0.0)
        for bad_summary in (
            "每箱24包，拍3件整单共72包，总计80包",
            "每箱24包，拍3件共72包，合计80包",
        ):
            with self.subTest(conflict=bad_summary):
                c = _calc(_quote(24, 3), TITLE_MAIN72, bad_summary)
                self.assertFalse(c.ok)
                self.assertEqual(c.invalid_reason, "quantity_conflict")
                self.assertEqual(c.total_standard_units, 0.0)

    def test_A4_single_item_multibox_preserved(self):
        good = _calc(_quote(72, 1), TITLE_MAIN72, "每箱24包，下单1件")
        self.assertTrue(good.ok, good.invalid_reason)
        self.assertAlmostEqual(good.total_standard_units, 72.0, places=9)
        self.assertEqual(good.cash_total_cents, 6990)
        self.assertAlmostEqual(good.effective_unit_price, 0.9708333333, places=9)
        for packs, buy in ((24, 1), (24, 3), (72, 3)):
            with self.subTest(packs=packs, buy=buy):
                c = _calc(_quote(packs, buy), TITLE_MAIN72, "每箱24包，下单1件")
                self.assertFalse(c.ok)
                self.assertEqual(c.invalid_reason, "quantity_conflict")
                self.assertIn("outer_pack_double_count", c.detail or "")
                self.assertEqual(c.total_standard_units, 0.0)

    def test_A5_per_item_multibox_and_explicit_totals(self):
        title = "维达 抽纸 100抽 每件共72包，每件3箱，每箱24包，拍3件，整单共216包"
        c = _calc(_quote(72, 3, 209.70), title, "实付209.70元")
        self.assertTrue(c.ok, c.invalid_reason)
        self.assertAlmostEqual(c.total_standard_units, 216.0, places=9)
        self.assertEqual(c.cash_total_cents, 20970)
        self.assertAlmostEqual(c.effective_unit_price, 0.9708333333, places=9)
        for title, packs, buy in (
            ("维达 抽纸 100抽 每箱24包，拍3箱", 24, 3),
            ("维达 抽纸 100抽 每件24包，拍3件", 24, 3),
        ):
            with self.subTest(title=title):
                c = _calc(_quote(packs, buy), title, "实付69.90元")
                self.assertTrue(c.ok, c.invalid_reason)
                self.assertAlmostEqual(c.total_standard_units, 72.0, places=9)

    def test_A6_conflicts_and_existing_regressions(self):
        for packs, buy in ((24, 3), (72, 1)):
            with self.subTest(packs=packs, buy=buy):
                c = _calc(
                    _quote(packs, buy),
                    "维达 抽纸 100抽 共72包，每箱24包，整单共2箱",
                    "实付69.90元",
                )
                self.assertFalse(c.ok)
                self.assertEqual(c.invalid_reason, "quantity_conflict")
                self.assertEqual(c.total_standard_units, 0.0)
        bad_buy = _calc(
            _quote(36, 2),
            "维达 抽纸 100抽 每箱24包",
            "拍3件，整单共72包",
        )
        self.assertFalse(bad_buy.ok)
        self.assertEqual(bad_buy.invalid_reason, "quantity_conflict")
        for packs, buy in ((72, 1), (24, 3)):
            with self.subTest(no_order="total", packs=packs, buy=buy):
                c = _calc(
                    _quote(packs, buy),
                    "维达 抽纸 100抽 共72包，每箱24包，3箱装",
                    "实付69.90元",
                )
                self.assertTrue(c.ok, c.invalid_reason)
                self.assertAlmostEqual(c.total_standard_units, 72.0, places=9)
        # Existing Chinese/fullwidth counts, cross-field, negated order and duplicate per-box.
        for title in (
            "维达 抽纸 100抽 20包 两箱装",
            "维达 抽纸 100抽 ２０包 两箱装",
        ):
            with self.subTest(title=title[-12:]):
                bad = _calc(_quote(20, 2), title, "实付69.90元")
                self.assertEqual(bad.invalid_reason, "quantity_conflict")
                self.assertIn("outer_pack_double_count", bad.detail or "")
                good = _calc(_quote(20, 1), title + "，下单1件", "实付69.90元")
                self.assertTrue(good.ok, good.invalid_reason)
        for title, summary in (
            ("维达 抽纸 100抽×72包", "3箱装，下单1件，实付69.90元"),
            ("3箱装，下单1件，实付69.90元", "维达 抽纸 100抽×72包"),
        ):
            with self.subTest(cross=title[:10]):
                c = _calc(_quote(72, 3), title, summary)
                self.assertEqual(c.invalid_reason, "quantity_conflict")
        for phrase in ("无需拍3件", "不要拍3件", "不用下单3件", "不是拍3件"):
            with self.subTest(phrase=phrase):
                c = _calc(
                    _quote(72, 3),
                    "维达 抽纸 100抽 72包 3箱装，" + phrase,
                    "实付69.90元",
                )
                self.assertEqual(c.invalid_reason, "quantity_conflict")
        for title, summary in (
            ("维达 抽纸 100抽 每箱24包×3箱", "每箱24包，实付69.90元"),
            ("每箱24包，实付69.90元", "维达 抽纸 100抽 每箱24包×3箱"),
        ):
            with self.subTest(dup=title[:12]):
                c = _calc(_quote(24, 3), title, summary)
                self.assertTrue(c.ok, c.invalid_reason)
                self.assertAlmostEqual(c.total_standard_units, 72.0, places=9)

    def test_B1_cross_clause_lead_in_gifts_never_prove_main(self):
        main_title = "清风 抽纸 4层 320张×24包 23.9元"
        cases = (
            (main_title, "赠品1份，抽纸80抽×24包"),
            (main_title, "赠品，抽纸80抽×24包"),
            (main_title, "另赠一份；抽纸80抽×24包"),
            (main_title, "赠品１份，抽纸８０抽×２４包"),
            (main_title, "赠品 1 份 ， 抽纸 80 抽 × 24 包"),
            (main_title, "赠品1份\n抽纸80抽×24包"),
            (main_title, "赠品：（抽纸80抽×24包）"),
            ("清风 抽纸 4层 320张×24包，赠品1份，抽纸80抽×24包 23.9元", "实付23.9元"),
        )
        for title, summary in cases:
            with self.subTest(title=title[-16:], summary=summary[:12]):
                c = _calc(_gift(80), title, summary)
                self.assertFalse(c.ok)
                self.assertEqual(c.invalid_reason, "zhang_needs_verify")
                self.assertEqual(c.total_standard_units, 0.0)
                if "80抽" in summary or "８０抽" in summary or "抽纸" in summary:
                    self.assertNotIn("80抽", _paper_main_text_only(_paper_norm_field(summary)))

    def test_B2_positive_main_with_cross_clause_gift(self):
        cases = (
            (TITLE_PAPER, "赠品1份，抽纸100抽×2包"),
            (TITLE_PAPER, "赠品，抽纸100抽×2包"),
            ("清风 抽纸 4层 320张×24包（80抽/包），赠品1份，抽纸100抽×2包 23.9元", "实付23.9元"),
        )
        for title, summary in cases:
            with self.subTest(title=title[-18:], summary=summary[:12]):
                c = _calc(_gift(80), title, summary)
                self.assertTrue(c.ok, c.invalid_reason)
                self.assertAlmostEqual(c.total_standard_units, 19.2, places=9)
                self.assertEqual(c.cash_total_cents, 2390)
                self.assertAlmostEqual(c.effective_unit_price, 1.2447916667, places=9)
                if "100抽" in summary:
                    self.assertNotIn("100抽", _paper_main_text_only(_paper_norm_field(summary)))
        bad = _calc(_gift(320), TITLE_PAPER, "赠品1份，抽纸100抽×2包")
        self.assertFalse(bad.ok)
        self.assertEqual(bad.invalid_reason, "zhang_vs_chou_conflict")
        self.assertEqual(bad.total_standard_units, 0.0)

    def test_B3_gift_first_explicit_main_and_existing_gift_regressions(self):
        for title, summary in (
            ("赠品1份，抽纸100抽×2包；主品4层320张×24包（80抽/包）", "实付23.9元"),
            ("赠湿巾100抽，抽纸4层320张×24包（80抽/包）", "实付23.9元"),
        ):
            with self.subTest(title=title[:16]):
                c = _calc(_gift(80), title, summary)
                self.assertTrue(c.ok, c.invalid_reason)
                self.assertAlmostEqual(c.total_standard_units, 19.2, places=9)
                self.assertEqual(c.cash_total_cents, 2390)
        for title, summary in (
            ("清风 抽纸 4层 320张×24包，正装湿巾80抽（赠品）", "实付23.9元"),
            ("清风 抽纸 4层 320张×24包", "赠正装湿巾；规格80抽"),
            ("清风 抽纸 4层 320张×24包", "赠抽纸80抽×24包"),
        ):
            with self.subTest(reg=title[:16]):
                c = _calc(_gift(80), title, summary)
                self.assertEqual(c.invalid_reason, "zhang_needs_verify")
                self.assertEqual(c.total_standard_units, 0.0)
        c24 = _calc(_quote(24, 1), "维达 抽纸 100抽×24包", "赠湿巾8包3组装")
        self.assertTrue(c24.ok, c24.invalid_reason)
        self.assertAlmostEqual(c24.total_standard_units, 24.0, places=9)

    def test_A_plus_B_gift_does_not_change_order_total(self):
        title = "维达 抽纸 100抽 每箱24包"
        summary = "拍3件，整单共72包，共3箱；赠品1份，抽纸100抽×2包"
        good = _calc(_quote(24, 3), title, summary)
        self.assertTrue(good.ok, good.invalid_reason)
        self.assertAlmostEqual(good.total_standard_units, 72.0, places=9)
        self.assertEqual(good.cash_total_cents, 6990)
        bad = _calc(_quote(72, 3), title, summary)
        self.assertFalse(bad.ok)
        self.assertEqual(bad.invalid_reason, "quantity_conflict")
        self.assertEqual(bad.total_standard_units, 0.0)

    def test_old_frozen_three_and_nonpaper_controls(self):
        for title in (
            "清风 抽纸 4层 320张×24包（每包共80抽） 23.9元",
            "清风 抽纸 4层 320张×24包 80抽纸巾 23.9元",
            "清风 抽纸 4层 320张×24包（80抽/包） 买1箱 23.9元",
        ):
            with self.subTest(frozen=title[-18:]):
                c = _calc(_gift(80), title, "实付23.9元")
                self.assertEqual(c.invalid_reason, "zhang_needs_verify")
                self.assertEqual(c.total_standard_units, 0.0)
        for title, summary, packs, buy in (
            ("示例牌 纯牛奶 250ml 每箱24盒", "拍3件，整单共72盒，共3箱，实付39.9元", 24, 3),
            ("示例牌 纯牛奶 250ml×24盒 每箱24盒×3箱", "每箱24盒，实付39.9元", 24, 3),
            ("示例牌 纯牛奶 250ml×24盒", "实付39.9元", 24, 1),
        ):
            with self.subTest(milk=title[:18]):
                c = _calc(_milk(packs, buy), title, summary)
                self.assertTrue(c.ok, c.invalid_reason)
        bad = _calc(
            _milk(72, 3), "示例牌 纯牛奶 250ml 每箱24盒",
            "拍3件，整单共72盒，共3箱，实付39.9元",
        )
        self.assertFalse(bad.ok)
        self.assertEqual(bad.invalid_reason, "quantity_conflict")
        self.assertIn("outer_pack_double_count", bad.detail or "")
        bad2 = _calc(
            _milk(24, 3), "示例牌 纯牛奶 250ml×24盒 每箱24盒×3箱",
            "每箱12盒，实付39.9元",
        )
        self.assertFalse(bad2.ok)
        self.assertEqual(bad2.invalid_reason, "quantity_conflict")
        self.assertIn("outer_pack_double_count", bad2.detail or "")

    def test_version_cache_manual_and_earlier_gates(self):
        self.assertEqual(CALC_VERSION, "p2.1-calc-11")
        self.assertEqual(PROMPT_VERSION, "p2.1-llm-20270101-7")
        self.assertEqual(WECOM_FORMAT_VERSION, "1")
        deal = _paper_deal(TITLE_A1, SUM_A1, price_raw="69.90")
        old_key = build_parse_cache_key_for_deal(
            deal, prompt_version=PROMPT_VERSION, calc_version="p2.1-calc-10",
        )
        new_key = build_parse_cache_key_for_deal(deal)
        self.assertNotEqual(old_key, new_key)
        self.assertEqual(new_key, build_parse_cache_key_for_deal(deal))
        low = _paper_analysis(
            brand="维达", series_or_product="抽纸巾", tissue_layers=3,
            packs_per_item=24, buy_quantity=3, unit_spec_value=100,
            unit_spec_unit="抽", final_cash_price=69.9,
            evidence_quotes=["69.9元"], parse_confidence="low",
        )
        self.assertEqual(
            _calc(low, TITLE_A1, SUM_A1).invalid_reason, "confidence_not_high",
        )
        cached = LLMAnalysis.model_validate_json(_quote(72, 3).model_dump_json())
        c = _calc(cached, TITLE_A1, SUM_A1)
        self.assertEqual(c.invalid_reason, "quantity_conflict")
        self.assertIn("outer_pack_double_count", c.detail or "")
        from app.telegram_bot import TelegramBot
        bot = TelegramBot.__new__(TelegramBot)
        for analysis, title, summary in (
            (_quote(72, 3), TITLE_A1, SUM_A1),
            (_gift(80), "清风 抽纸 4层 320张×24包 23.9元", "赠品1份，抽纸80抽×24包"),
        ):
            calc = _calc(analysis, title, summary)
            msg = bot._manual_invalid_message(analysis, calc)
            self.assertIn("记账", msg)
            self.assertTrue(("未能" in msg) or ("未记账" in msg))
            self.assertFalse(calc.ok)


class ABTransactionTests(unittest.IsolatedAsyncioTestCase):
    def _seed_outer_memory(self, db_path: str):
        deal = _paper_deal(TITLE_A1, "拍3件，整单共72包，共3箱，实付99.90元", price_raw="99.90")
        analysis = _quote(24, 3, 99.90)
        calc = _calc(analysis, deal.title, deal.summary)
        self.assertTrue(calc.ok, calc.invalid_reason)
        rec = record_price_memory_observation(db_path, deal=deal, analysis=analysis, calc=calc, now=T0)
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
            ("A", TITLE_A1, SUM_A1, _quote(72, 3), "69.90",
             "quantity_conflict", "outer_pack_double_count", "outer"),
            ("B", "清风 抽纸 4层 320张×24包 23.9元", "赠品1份，抽纸80抽×24包",
             _gift(80), "23.9", "zhang_needs_verify", "zhang=", "paper"),
        )

    async def test_negative_transactions_zero_side_effects_and_preset_memory(self):
        for label, title, summary, analysis, price_raw, reason, detail, seed_mode in self._negative_cases():
            with self.subTest(label=label):
                tmp = _tempdir(self)
                settings = _settings(tmp)
                db_path = settings.db_path
                init_db(db_path)
                seed_key = (
                    self._seed_paper_memory(db_path)
                    if seed_mode == "paper"
                    else self._seed_outer_memory(db_path)
                )
                with closing(connect(db_path)) as conn:
                    mem_before = [dict(r) for r in conn.execute(
                        "SELECT * FROM product_price_memory ORDER BY memory_key"
                    )]
                deal = _paper_deal(title, summary, price_raw=price_raw)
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
                watches.add_watch(db_path, "抽纸", 5000, T0)
                eid = insert_event(
                    db_path, deal=deal, decision=db.DECISION_PENDING,
                    reason="pending_llm;prefilter:none", now=T0 + 30,
                    processing_status="pending",
                )
                await main._process_pending_event(
                    _app(settings, analysis), eid, rules_snapshot=_snap(rules),
                )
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
        for label, title, summary, analysis, price_raw, reason, detail, seed_mode in self._negative_cases():
            with self.subTest(label=label):
                tmp = _tempdir(self)
                settings = _settings(tmp)
                db_path = settings.db_path
                init_db(db_path)
                seed_key = (
                    self._seed_paper_memory(db_path)
                    if seed_mode == "paper"
                    else self._seed_outer_memory(db_path)
                )
                deal = _paper_deal(title, summary, price_raw=price_raw)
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
        # A2: 3 items, whole order 72 packs, 24 packs per box/order unit.
        tmp = _tempdir(self)
        settings = _settings(tmp)
        db_path = settings.db_path
        init_db(db_path)
        deal = _paper_deal(TITLE_A1, SUM_A1, price_raw="69.90")
        eid = insert_event(
            db_path, deal=deal, decision=db.DECISION_PENDING,
            reason="pending_llm;prefilter:none", now=int(time.time()),
            processing_status="pending",
        )
        analysis = _quote(24, 3)
        rules = RuleSet(cold_start_baselines={"纸品-抽纸常规3层": 0.85})
        await main._process_pending_event(_app(settings, analysis), eid, rules_snapshot=_snap(rules))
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
        self.assertEqual(ph[0]["packs_per_item"], 24)
        self.assertEqual(ph[0]["buy_quantity"], 3)
        self.assertEqual(nq, [])
        self.assertEqual(len(obs), 1)

        # B2: main 80 draws x 24 with cross-clause gift 100 draws x 2.
        tmp2 = _tempdir(self)
        settings2 = _settings(tmp2)
        db2 = settings2.db_path
        init_db(db2)
        seed_key = self._seed_paper_memory(db2, now=int(time.time()) - 1000)
        gift_title = "清风 抽纸 4层 320张×24包（80抽/包）"
        gift_deal = _paper_deal(gift_title, "赠品1份，抽纸100抽×2包，实付23.9元", price_raw="23.9")
        eid2 = insert_event(
            db2, deal=gift_deal, decision=db.DECISION_PENDING,
            reason="pending_llm;prefilter:none", now=int(time.time()),
            processing_status="pending",
        )
        a2 = _gift(80)
        rules2 = RuleSet(cold_start_baselines={"纸品-抽纸常规3层": 1.3})
        await main._process_pending_event(_app(settings2, a2), eid2, rules_snapshot=_snap(rules2))
        with closing(connect(db2)) as conn:
            ev2 = dict(conn.execute("SELECT * FROM event_log WHERE id=?", (eid2,)).fetchone())
            ph2 = [dict(r) for r in conn.execute(
                "SELECT * FROM price_history WHERE event_id=?", (eid2,)
            )]
            nq2 = [dict(r) for r in conn.execute(
                "SELECT kind,status FROM notify_queue WHERE event_id=? ORDER BY id", (eid2,)
            )]
            obs2 = [dict(r) for r in conn.execute(
                "SELECT * FROM price_memory_observations WHERE event_id=?", (eid2,)
            )]
            cards2 = [dict(r) for r in conn.execute(
                "SELECT * FROM card_snapshots WHERE event_id=?", (eid2,)
            )]
            mem2 = [dict(r) for r in conn.execute(
                "SELECT * FROM product_price_memory ORDER BY memory_key"
            )]
        self.assertEqual(ev2["decision"], DECISION_ANALYZED)
        self.assertIn("ledger=appended", ev2["reason"])
        self.assertEqual(len(ph2), 1)
        self.assertAlmostEqual(ph2[0]["total_standard_units"], 19.2, places=9)
        self.assertEqual(ph2[0]["cash_total_cents"], 2390)
        self.assertAlmostEqual(ph2[0]["effective_unit_price"], 1.2447916667, places=9)
        self.assertEqual(ph2[0]["packs_per_item"], 24)
        self.assertEqual(ph2[0]["buy_quantity"], 1)
        self.assertEqual(ph2[0]["unit_spec_value"], 80)
        self.assertEqual(ph2[0]["unit_spec_unit"], "抽")
        self.assertEqual(len(obs2), 1)
        self.assertIn("80抽×24", obs2[0]["spec_hint"] or "")
        self.assertIn("1920", obs2[0]["spec_text"] or "")
        self.assertEqual(len(cards2), 1)
        self.assertEqual(cards2[0]["unit_spec_value"], 80)
        self.assertEqual(cards2[0]["packs_per_item"], 24)
        self.assertIn("1920", cards2[0]["spec_summary"] or "")
        self.assertTrue(any(r["memory_key"] == seed_key for r in mem2))
        seed_row = next(r for r in mem2 if r["memory_key"] == seed_key)
        self.assertEqual(seed_row["last_price_cents"], 2390)
        self.assertIn("1920", seed_row["last_spec_text"] or "")
        self.assertGreaterEqual(len(nq2), 1)
        self.assertIn("price_drop", [r["kind"] for r in nq2])


if __name__ == "__main__":
    unittest.main()
