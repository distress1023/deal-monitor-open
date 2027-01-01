"""v1.1.28 minimal hotfix tests: paper 张 suffixes and gift specs never prove main spec."""
from __future__ import annotations

import json
import time
import unittest
from contextlib import closing
from pathlib import Path
from types import SimpleNamespace

from app import db, main, watches
from app.calculator import CALC_VERSION, compute_price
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

T0 = 1_800_000_000


def _paper_analysis_with(model_value, model_unit="抽", **overrides):
    return _paper_analysis(
        unit_spec_value=model_value,
        unit_spec_unit=model_unit,
        **overrides,
    )


def _all_counts(db_path: str) -> dict[str, int]:
    tables = (
        "price_history", "price_memory_observations", "product_price_memory",
        "card_snapshots", "notify_queue", "alert_dedup", "alert_pending",
        "watch_seen", "purchase_history",
    )
    with closing(connect(db_path)) as conn:
        return {t: int(conn.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0]) for t in tables}


class PaperSuffixAndGiftMatrixTests(unittest.TestCase):
    def test_zhang_suffix_variants_all_rejected_for_every_model_form(self):
        for suffix in ("装", "包装", "左右"):
            title = f"清风 抽纸 4层 320张{suffix}×24包 23.9元"
            for value, unit in ((320, "抽"), (80, "抽"), (None, None), (320, "张")):
                with self.subTest(suffix=suffix, value=value, unit=unit):
                    calc = _calc(
                        _paper_analysis_with(value, unit if unit else ""),
                        title, "下单1件实付23.9元",
                    )
                    self.assertFalse(calc.ok)
                    self.assertEqual(calc.invalid_reason, "zhang_needs_verify")
                    self.assertEqual(calc.total_standard_units, 0.0)

    def test_zhang_suffix_with_clear_k_conflict_and_pass(self):
        title = "清风 抽纸 4层 320张装×24包（80抽/包） 23.9元"
        bad = _calc(_paper_analysis_with(320), title, "实付23.9元")
        self.assertFalse(bad.ok)
        self.assertEqual(bad.invalid_reason, "zhang_vs_chou_conflict")
        self.assertEqual(bad.total_standard_units, 0.0)
        good = _calc(_paper_analysis_with(80), title, "实付23.9元")
        self.assertTrue(good.ok, good.invalid_reason)
        self.assertAlmostEqual(good.total_standard_units, 19.2, places=9)
        self.assertEqual(good.cash_total_cents, 2390)
        self.assertAlmostEqual(good.effective_unit_price, 23.90 / 19.2, places=9)

    def test_gift_table_rows_reject_or_pass_exactly(self):
        # Row: 320张×24包，赠湿巾80抽 -> model 80 must verify (gift cannot prove main).
        c1 = _calc(
            _paper_analysis_with(80),
            "清风 抽纸 4层 320张×24包 23.9元", "赠湿巾80抽",
        )
        self.assertFalse(c1.ok)
        self.assertEqual(c1.invalid_reason, "zhang_needs_verify")
        # Row: 320张装×24包，另送小包纸巾80抽 -> model 80/320 both reject.
        for model in (80, 320):
            with self.subTest(model=model):
                c = _calc(
                    _paper_analysis_with(model),
                    "清风 抽纸 4层 320张装×24包 23.9元", "另送小包纸巾80抽",
                )
                self.assertFalse(c.ok)
                self.assertEqual(c.invalid_reason, "zhang_needs_verify")
        # Row: title main 320张×24包, summary gift packed bracket spec -> needs verify.
        c2 = _calc(
            _paper_analysis_with(80),
            "清风 抽纸 4层 320张×24包 23.9元", "赠品：湿巾（80抽/包）×2包",
        )
        self.assertFalse(c2.ok)
        self.assertEqual(c2.invalid_reason, "zhang_needs_verify")
        # Row: main 80抽/包 + gift 100抽×2包 -> model 80 pass, model 100 reject.
        title = "清风 抽纸 4层 320张×24包（80抽/包） 23.9元"
        ok = _calc(_paper_analysis_with(80), title, "赠湿巾100抽×2包")
        self.assertTrue(ok.ok, ok.invalid_reason)
        self.assertAlmostEqual(ok.total_standard_units, 19.2, places=9)
        bad = _calc(_paper_analysis_with(100), title, "赠湿巾100抽×2包")
        self.assertFalse(bad.ok)
        self.assertEqual(bad.invalid_reason, "zhang_vs_chou_conflict")
        # Row: gift first; explicit main resumes -> model 80 passes.
        gift_first = "赠湿巾100抽；主品4层320张装×24包（80抽/包） 23.9元"
        good = _calc(_paper_analysis_with(80), gift_first, "实付23.9元")
        self.assertTrue(good.ok, good.invalid_reason)
        bad2 = _calc(_paper_analysis_with(100), gift_first, "实付23.9元")
        self.assertFalse(bad2.ok)
        self.assertEqual(bad2.invalid_reason, "zhang_vs_chou_conflict")

    def test_gift_phrases_fullwidth_spacing_parentheses_and_swaps(self):
        gifts = (
            "赠湿巾80抽", "赠送 湿巾 80 抽", "另送小包纸巾80抽", "加赠湿巾80抽",
            "附赠湿巾80抽", "下单送湿巾80抽", "赠品：湿巾80抽",
            "赠品（湿巾80抽×2包）", "赠品：湿巾（80抽/包）×2包", "赠 湿 巾 ８０ 抽",
        )
        for gift in gifts:
            with self.subTest(gift=gift):
                title = "清风 抽纸 4层 320张×24包（80抽/包） 23.9元"
                good = _calc(_paper_analysis_with(80), title, gift)
                self.assertTrue(good.ok, (gift, good.invalid_reason))
                c = _calc(
                    _paper_analysis_with(80),
                    "清风 抽纸 4层 320张×24包 23.9元", gift,
                )
                self.assertFalse(c.ok)
                self.assertEqual(c.invalid_reason, "zhang_needs_verify")
        # Fullwidth digits/space and main gift order swap; gift never participates.
        fw = _calc(
            _paper_analysis_with(80),
            "清风 抽纸 ４层 ３２０张装×２４包（８０抽/包） 23.9元",
            "赠　湿　巾　１００抽",
        )
        self.assertTrue(fw.ok, fw.invalid_reason)
        swapped = _calc(
            _paper_analysis_with(80),
            "赠湿巾100抽 23.9元",
            "清风 抽纸 4层 320张装×24包（80抽/包） 下单1件实付23.9元",
        )
        self.assertTrue(swapped.ok, swapped.invalid_reason)
        # No separator: 24包赠湿巾80抽 must not lose main 320张.
        no_sep = _calc(
            _paper_analysis_with(80),
            "清风 抽纸 4层 320张×24包赠湿巾80抽 23.9元", "实付23.9元",
        )
        self.assertFalse(no_sep.ok)
        self.assertEqual(no_sep.invalid_reason, "zhang_needs_verify")
        # Boundary ambiguity: gift contains colon/parentheses stays gift; main N张 remains.
        amb = _calc(
            _paper_analysis_with(80),
            "清风 抽纸 4层 320张×24包 23.9元", "赠品：湿巾（80抽/包）；2包",
        )
        self.assertFalse(amb.ok)
        self.assertEqual(amb.invalid_reason, "zhang_needs_verify")
        # Main after gift comma with no keyword must still be seen and rejected.
        after_comma = _calc(
            _paper_analysis_with(80),
            "赠湿巾80抽，清风 抽纸 4层 320张×24包 23.9元", "实付23.9元",
        )
        self.assertFalse(after_comma.ok)
        self.assertEqual(after_comma.invalid_reason, "zhang_needs_verify")

    def test_gift_zhang_layers_packs_and_multiplier_do_not_affect_main(self):
        title = "清风 抽纸 4层 320张×24包（80抽/包） 23.9元"
        for gift in (
            "赠品：湿巾10张×2包",
            "赠湿巾5层100抽×2包",
            "赠品：湿巾（80抽/包）×24包",
            "赠品：湿巾，80抽×2包",
            "下单送湿巾10张装×2包",
        ):
            with self.subTest(gift=gift):
                calc = _calc(_paper_analysis_with(80), title, gift)
                self.assertTrue(calc.ok, (gift, calc.invalid_reason))
                self.assertAlmostEqual(calc.total_standard_units, 19.2, places=9)
        normal = _calc(
            _paper_analysis_with(100, tissue_layers=3),
            "清风 抽纸 100抽×24包 23.9元",
            "赠品：湿巾（80抽/包）×24包",
        )
        self.assertTrue(normal.ok, normal.invalid_reason)
        self.assertAlmostEqual(normal.total_standard_units, 24.0, places=9)

    def test_ambiguous_gift_boundary_never_loses_main_zhang(self):
        for title in (
            "赠湿巾100抽，4层320张×24包（80抽/包） 23.9元",
            "赠湿巾100抽 4层320张×24包（80抽/包） 23.9元",
            "赠湿巾80抽 320张装×24包 23.9元",
        ):
            with self.subTest(title=title[:26]):
                calc = _calc(
                    _paper_analysis_with(80, tissue_layers=4), title, "实付23.9元",
                )
                self.assertFalse(calc.ok)
                self.assertEqual(calc.invalid_reason, "zhang_needs_verify")
                self.assertEqual(calc.total_standard_units, 0.0)
        explicit = _calc(
            _paper_analysis_with(80, tissue_layers=4),
            "赠湿巾100抽 主品4层320张装×24包（80抽/包） 23.9元", "实付23.9元",
        )
        self.assertTrue(explicit.ok, explicit.invalid_reason)
        self.assertAlmostEqual(explicit.total_standard_units, 19.2, places=9)

    def test_delivery_coupon_and_normal_paths_not_misdeleted(self):
        # 包邮配送 / 送达 / 领券 / 领2张券 must not be treated as gifts.
        for title in (
            "清风 抽纸 100抽×24包 包邮配送 23.9元",
            "清风 抽纸 100抽×24包 次日送达 23.9元",
            "清风 抽纸 100抽×24包 领券后 23.9元",
            "清风 抽纸 100抽×24包 领2张券 23.9元",
        ):
            with self.subTest(title=title):
                calc = _calc(_paper_analysis_with(100, tissue_layers=3), title, "实付23.9元")
                self.assertTrue(calc.ok, calc.invalid_reason)
                self.assertAlmostEqual(calc.total_standard_units, 24.0, places=9)
        # Existing normal 100抽 / 90抽360张 paths unchanged.
        c100 = _calc(_paper_analysis_with(100), "清风 抽纸 100抽×24包 23.9元", "")
        self.assertTrue(c100.ok, c100.invalid_reason)
        self.assertAlmostEqual(c100.total_standard_units, 24.0, places=9)
        c90 = _calc(_paper_analysis_with(90), "清风 抽纸 90抽360张×24包 23.9元", "")
        self.assertTrue(c90.ok, c90.invalid_reason)
        self.assertAlmostEqual(c90.total_standard_units, 21.6, places=9)
        # Non-paper path unaffected by gift stripping (roll paper and milk sample).
        c_milk = compute_price(
            _paper_analysis(
                category="乳品-常规纯牛奶", unit_spec_value=250, unit_spec_unit="ml",
                packs_per_item=24, tissue_layers=None, final_cash_price=39.9,
            ),
            title="示例牌 纯牛奶 250ml×24盒 赠品湿巾80抽 39.9元", summary="",
        )
        self.assertTrue(c_milk.ok, c_milk.invalid_reason)

    def test_calc_version_and_cache_key_changed_prompt_and_wecom_unchanged(self):
        self.assertEqual(CALC_VERSION, "p2.1-calc-11")
        self.assertEqual(PROMPT_VERSION, "p2.1-llm-20270101-7")
        self.assertEqual(WECOM_FORMAT_VERSION, "1")
        deal = _paper_deal()
        old_key = build_parse_cache_key_for_deal(
            deal, prompt_version=PROMPT_VERSION, calc_version="p2.1-calc-6",
        )
        new_key = build_parse_cache_key_for_deal(
            deal, prompt_version=PROMPT_VERSION, calc_version="p2.1-calc-11",
        )
        self.assertNotEqual(old_key, new_key)
        self.assertEqual(new_key, build_parse_cache_key_for_deal(deal))
        # Old cached wrong model JSON still rejects under the current validator.
        cached = LLMAnalysis.model_validate_json(
            _paper_analysis_with(320).model_dump_json()
        )
        calc = _calc(
            cached,
            "清风 抽纸 4层 320张装×24包 23.9元", "下单1件实付23.9元",
        )
        self.assertFalse(calc.ok)
        self.assertEqual(calc.invalid_reason, "zhang_needs_verify")


class PaperGiftSideEffectTests(unittest.IsolatedAsyncioTestCase):
    def _seed_memory(self, db_path: str, *, now: int | None = None):
        old_analysis = _paper_analysis(
            unit_spec_value=80, unit_spec_unit="抽", final_cash_price=40.0,
            evidence_quotes=["40元"],
        )
        old_deal = _paper_deal(
            "清风 抽纸 4层 320张×24包（80抽/包） 40元", "实付40元", price_raw="40",
        )
        old_calc = _calc(old_analysis, old_deal.title, old_deal.summary)
        self.assertTrue(old_calc.ok, old_calc.invalid_reason)
        rec = record_price_memory_observation(
            db_path, deal=old_deal, analysis=old_analysis, calc=old_calc,
            now=int(T0 if now is None else now),
        )
        self.assertIsNotNone(rec)
        return rec["memory_key"]

    def _bad_cases(self):
        return [
            (
                "suffix-zhang",
                _paper_deal("清风 抽纸 4层 320张装×24包 23.9元", "下单1件实付23.9元"),
                _paper_analysis_with(80),
                "zhang_needs_verify",
            ),
            (
                "gift-draw",
                _paper_deal("清风 抽纸 4层 320张×24包 23.9元", "赠湿巾80抽"),
                _paper_analysis_with(80),
                "zhang_needs_verify",
            ),
            (
                "gift-conflict",
                _paper_deal(
                    "清风 抽纸 4层 320张×24包（80抽/包） 23.9元", "赠湿巾100抽×2包",
                ),
                _paper_analysis_with(100),
                "zhang_vs_chou_conflict",
            ),
        ]

    async def test_rejected_variants_zero_side_effects_with_preset_memory(self):
        tmp = _tempdir(self)
        db_path = str(tmp / "p59.db")
        init_db(db_path)
        self._seed_memory(db_path)
        with closing(connect(db_path)) as conn:
            memory_before = [dict(r) for r in conn.execute(
                "SELECT * FROM product_price_memory ORDER BY memory_key"
            )]
        before = _all_counts(db_path)
        for label, deal, analysis, expected_reason in self._bad_cases():
            with self.subTest(label=label):
                bad_calc = _calc(analysis, deal.title, deal.summary)
                self.assertEqual(bad_calc.invalid_reason, expected_reason)
                self.assertIsNone(build_price_memory_observation(
                    deal=deal, analysis=analysis, calc=None,
                ))
                self.assertIsNone(build_price_memory_observation(
                    deal=deal, analysis=analysis, calc=bad_calc,
                ))
                self.assertIsNone(preview_price_memory_drop(
                    db_path, deal=deal, analysis=analysis, calc=bad_calc, now=T0 + 10,
                ))
                self.assertIsNone(record_price_memory_observation(
                    db_path, deal=deal, analysis=analysis, calc=bad_calc, now=T0 + 10,
                ))
                for persist in (True, False):
                    out = await evaluate_analysis(
                        db_path=db_path, deal=deal, analysis=analysis, now=T0 + 20,
                        dry_run=False, chat_id=42, persist=persist,
                        rules=RuleSet(cold_start_baselines={"纸品-抽纸常规3层": 1.3}),
                    )
                    self.assertEqual(out.decision, DECISION_DROPPED_UNPRICEABLE)
                    self.assertTrue(out.reason.startswith("unpriceable:" + expected_reason), out.reason)
                    self.assertIsNone(out.notification)
                    if not persist:
                        persist_analysis_side_effects(
                            db_path, deal=deal, analysis=analysis, outcome=out,
                            now=T0 + 20, event_id=1,
                        )
                        self.assertIsNone(out.calc)
                self.assertEqual(_all_counts(db_path), before)
                with closing(connect(db_path)) as conn:
                    memory_after = [dict(r) for r in conn.execute(
                        "SELECT * FROM product_price_memory ORDER BY memory_key"
                    )]
                self.assertEqual(memory_after, memory_before)

    async def test_full_event_transaction_rejects_suffix_and_gift_without_side_effects(self):
        for label, deal, analysis, expected_reason in self._bad_cases():
            with self.subTest(label=label):
                tmp = _tempdir(self)
                settings = _settings(tmp)
                db_path = settings.db_path
                init_db(db_path)
                watches.add_watch(db_path, "抽纸", 5000, T0)
                eid = insert_event(
                    db_path, deal=deal, decision=db.DECISION_PENDING,
                    reason="pending_llm;prefilter:none", now=T0 + 30,
                    processing_status="pending",
                )
                rules = RuleSet(cold_start_baselines={"纸品-抽纸常规3层": 1.3})
                snap = main._make_rules_snapshot(
                    rules, rules_used="synthetic", rules_warning=None,
                    meta={}, warnings=[], source="synthetic",
                )

                class _FakeDS:
                    model = "deepseek-chat"
                    def __init__(self, a):
                        self.a = a
                        self.calls = []
                    async def analyze(self, deal, *, quota_check=None):
                        self.calls.append(deal)
                        if quota_check is not None:
                            quota_check()
                        return self.a

                class _NoMedia:
                    async def fetch_for_card(self, url, *, budget=None):
                        raise AssertionError("rejected paper must not fetch/reprice media")

                fake_ds = _FakeDS(analysis)
                app = SimpleNamespace(state=SimpleNamespace(
                    settings=settings, deepseek=fake_ds, xianbao_client=None,
                    xianbao_public=None, media_fetcher=_NoMedia(), dispatcher=None,
                    bot=None, wecom_client=None,
                ))
                await main._process_pending_event(app, eid, rules_snapshot=snap)
                with closing(connect(db_path)) as conn:
                    ev = dict(conn.execute("SELECT * FROM event_log WHERE id=?", (eid,)).fetchone())
                self.assertEqual(ev["decision"], DECISION_DROPPED_UNPRICEABLE)
                self.assertTrue(ev["reason"].startswith("unpriceable:" + expected_reason), ev["reason"])
                self.assertEqual(ev["processing_status"], "done")
                self.assertEqual(len(fake_ds.calls), 1)
                counts = _all_counts(db_path)
                for table in (
                    "price_history", "price_memory_observations", "product_price_memory",
                    "card_snapshots", "notify_queue", "alert_dedup", "alert_pending",
                    "watch_seen", "purchase_history",
                ):
                    self.assertEqual(counts[table], 0, (label, table))

    async def test_positive_80_draw_full_transaction_formula_and_push(self):
        tmp = _tempdir(self)
        settings = _settings(tmp)
        db_path = settings.db_path
        init_db(db_path)
        self._seed_memory(db_path, now=int(time.time()) - 1000)
        deal = _paper_deal(
            "清风 抽纸 4层 320张×24包（80抽/包） 23.9元", "下单1件实付23.9元",
        )
        eid = insert_event(
            db_path, deal=deal, decision=db.DECISION_PENDING,
            reason="pending_llm;prefilter:none", now=int(time.time()),
            processing_status="pending",
        )
        analysis = _paper_analysis_with(80)
        rules = RuleSet(cold_start_baselines={"纸品-抽纸常规3层": 1.3})
        snap = main._make_rules_snapshot(
            rules, rules_used="synthetic", rules_warning=None,
            meta={}, warnings=[], source="synthetic",
        )

        class _FakeDS:
            model = "deepseek-chat"
            async def analyze(self, deal, *, quota_check=None):
                if quota_check is not None:
                    quota_check()
                return analysis

        app = SimpleNamespace(state=SimpleNamespace(
            settings=settings, deepseek=_FakeDS(), xianbao_client=None,
            xianbao_public=None, media_fetcher=None, dispatcher=None,
            bot=None, wecom_client=None,
        ))
        await main._process_pending_event(app, eid, rules_snapshot=snap)
        with closing(connect(db_path)) as conn:
            ev = dict(conn.execute("SELECT * FROM event_log WHERE id=?", (eid,)).fetchone())
            ph = [dict(r) for r in conn.execute("SELECT * FROM price_history WHERE event_id=?", (eid,))]
            kinds = [r[0] for r in conn.execute(
                "SELECT kind FROM notify_queue WHERE event_id=? ORDER BY id", (eid,)
            )]
        self.assertEqual(ev["decision"], DECISION_ANALYZED)
        self.assertIn("ledger=appended", ev["reason"])
        self.assertEqual(len(ph), 1)
        self.assertAlmostEqual(ph[0]["total_standard_units"], 19.2, places=9)
        self.assertEqual(ph[0]["cash_total_cents"], 2390)
        self.assertAlmostEqual(ph[0]["effective_unit_price"], 23.90 / 19.2, places=9)
        self.assertAlmostEqual(ph[0]["effective_unit_price"], 1.2447916667, places=9)
        self.assertIn("price_drop", kinds)
        self.assertIn("broadcast:price_drop", kinds)


if __name__ == "__main__":
    unittest.main()
