"""Outer packaging, price memory and main-vs-gift evidence."""
import unittest

from test_phase58 import (
    _calc, _counts, _paper_analysis, _paper_deal, _tempdir, init_db,
    build_price_memory_observation, evaluate_analysis, persist_analysis_side_effects,
    DECISION_DROPPED_UNPRICEABLE, OWNER, RuleSet, T0,
)
from app.calculator import _outer_pack_conflict
from app.llm_parser import SYSTEM_PROMPT


TITLE = "维达 抽纸巾 3层 100抽×72包 3箱装"
SUMMARY = "下单1件实付69.90元"


def quote(packs, buy):
    return _paper_analysis(
        brand="维达", series_or_product="抽纸巾", tissue_layers=3,
        packs_per_item=packs, buy_quantity=buy, unit_spec_value=100,
        evidence_quotes=["69.90元"], how_to_buy="下单1件" if buy == 1 else "拍3件",
        final_cash_price=69.90,
    )


class OuterPackTests(unittest.IsolatedAsyncioTestCase):
    def test_total_and_explicit_multipliers(self):
        self.assertIn("72包 3箱装", SYSTEM_PROMPT)
        for text, packs, buy in [
            (TITLE + "，" + SUMMARY, 72, 1),
            ("维达 抽纸 100抽×24包 每箱24包 拍3箱", 24, 3),
            ("维达 抽纸 100抽×24包 拍3件", 24, 3),
            ("每箱24包 3箱装 100抽", 24, 3),
            ("100抽×24包 3箱装 拍3件", 24, 3),
        ]:
            with self.subTest(text=text):
                c = _calc(quote(packs, buy), text)
                self.assertTrue(c.ok, c.detail)
                self.assertEqual(c.total_standard_units, 72)
                self.assertAlmostEqual(c.effective_unit_price, 69.90 / 72)

    def test_aggregate_not_multiplied_again(self):
        for title in (TITLE, "100抽 72包 共3箱", "１００抽＊７２包（３箱装）",
                      "72包 3箱装 每箱24包", "72包 3箱装 拍2件"):
            for p, b in ((72, 3), (216, 1)):
                with self.subTest(title=title, packs=p, buy=b):
                    c = _calc(quote(p, b), title)
                    self.assertEqual(c.invalid_reason, "quantity_conflict")
                    self.assertIn("outer_pack_double_count", c.detail)
        self.assertTrue(_outer_pack_conflict("", TITLE, 72, 3))
        self.assertTrue(_outer_pack_conflict(TITLE, "拍3件，下单1件", 72, 3))
        self.assertTrue(_outer_pack_conflict(TITLE, "赠湿巾每箱72包", 72, 3))
        self.assertTrue(_outer_pack_conflict("72包 共3箱", "拍3件", 72, 3))
        self.assertFalse(_outer_pack_conflict(TITLE, "下单3件", 72, 3))
        for unit in "包袋盒瓶罐卷支":
            for box in "箱提组":
                self.assertTrue(_outer_pack_conflict(f"72{unit} 3{box}装", "", 72, 3))
                self.assertFalse(_outer_pack_conflict(f"每{box}72{unit}×3{box}", "", 72, 3))

    def test_paper_gift_and_suffix(self):
        for t, value in (("320张装×24包", 320), ("320张×24包，赠正装湿巾80抽", 80),
                         ("320张×24包，赠品为正装湿巾80抽", 80)):
            self.assertEqual(_calc(_paper_analysis(unit_spec_value=value), t).invalid_reason,
                             "zhang_needs_verify")
        self.assertTrue(_calc(_paper_analysis(), "320张装×24包（80抽/包）").ok)

    async def test_no_memory_or_notifications(self):
        path = str(_tempdir(self) / "test.db")
        init_db(path)
        deal = _paper_deal(TITLE, SUMMARY, price_raw="69.90")
        before = _counts(path)
        for a in (quote(72, 3), quote(216, 1)):
            self.assertIsNone(build_price_memory_observation(deal=deal, analysis=a, calc=None))
            for persist in (True, False):
                out = await evaluate_analysis(
                    db_path=path, deal=deal, analysis=a, now=T0, dry_run=False,
                    chat_id=OWNER, persist=persist,
                    rules=RuleSet(cold_start_baselines={"纸品-抽纸常规3层": 0.85}),
                )
                self.assertEqual(out.decision, DECISION_DROPPED_UNPRICEABLE)
                self.assertIn("quantity_conflict", out.reason)
                self.assertIsNone(out.notification)
                if not persist:
                    persist_analysis_side_effects(path, deal=deal, analysis=a, outcome=out,
                                                  now=T0, event_id=1)
                self.assertEqual(_counts(path), before)
