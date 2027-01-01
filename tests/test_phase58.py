"""v1.1.27 paper 张/抽 conservative validation and side-effect regressions (synthetic only)."""
from __future__ import annotations

import json
import shutil
import tempfile
import unittest
from contextlib import closing
from pathlib import Path
from types import SimpleNamespace

from app import db, main, watches
from app.calculator import (
    CALC_VERSION,
    PAPER_ZHANG_REJECT_REASONS,
    compute_price,
    validate_paper_zhang_chou,
)
from app.cards import build_card_snapshot_data
from app.config import DEFAULT_RULES_EXAMPLE, RuleSet, load_rules
from app.db import (
    DECISION_ANALYZED,
    DECISION_DROPPED_UNPRICEABLE,
    connect,
    init_db,
    insert_event,
)
from app.llm_parser import (
    PROMPT_VERSION,
    SYSTEM_PROMPT,
    LLMAnalysis,
    build_parse_cache_key_for_deal,
)
from app.models import RawDeal
from app.pipeline import evaluate_analysis, persist_analysis_side_effects
from app.price_memory import (
    build_price_memory_observation,
    preview_price_memory_drop,
    record_price_memory_observation,
)
from test_phase53 import GROUP, OWNER, _settings

T0 = 1_800_000_000


def _tempdir(case: unittest.TestCase) -> Path:
    path = Path(tempfile.mkdtemp(prefix="deal-monitor-p58-"))
    case.addCleanup(lambda: shutil.rmtree(path, True))
    return path


def _paper_analysis(**overrides) -> LLMAnalysis:
    data = {
        "is_target_deal": True,
        "category": "纸品-抽纸常规3层",
        "brand": "清风",
        "series_or_product": "云感抽纸",
        "brand_tier": "head",
        "platform": "京东",
        "price_scope": "order_total",
        "price_already_after_rebate": False,
        "final_cash_price": 23.9,
        "rebate_scope": "none",
        "rebate_cash_value": 0,
        "rebate_points_text": None,
        "rebate_desc": "",
        "unit_spec_value": 80,
        "unit_spec_unit": "抽",
        "packs_per_item": 24,
        "buy_quantity": 1,
        "tissue_layers": 4,
        "tissue_size": "M",
        "is_genuine_import": False,
        "import_origin_evidence": None,
        "evidence_quotes": ["23.9元"],
        "uncertainties": [],
        "parse_confidence": "high",
        "region_restriction": None,
        "how_to_buy": "下单1件",
        "risk_flags": [],
    }
    data.update(overrides)
    return LLMAnalysis.model_validate(data)


def _paper_deal(
    title: str = "清风 抽纸 4层 320张×24包（80抽/包） 23.9元",
    summary: str = "下单1件实付23.9元",
    **overrides,
) -> RawDeal:
    data = {
        "source": "xianbao_haodan",
        "title": title,
        "summary": summary,
        "content": f"{title}\n{summary}".strip(),
        "category_raw": "好单线报-日用",
        "price_raw": "23.9",
        "history_low": "",
        "url": "https://new.xianbao.fun/haodan/900580001.html",
    }
    data.update(overrides)
    if "raw_payload" not in data:
        data["raw_payload"] = json.dumps({
            k: data[k] for k in ("title", "summary", "content", "category_raw", "price_raw", "history_low", "url", "source")
        }, ensure_ascii=False)
    return RawDeal(**data)


def _calc(analysis: LLMAnalysis, title: str, summary: str = ""):
    return compute_price(analysis, title=title, summary=summary)


def _counts(db_path: str) -> dict[str, int]:
    tables = (
        "price_history",
        "price_memory_observations",
        "product_price_memory",
        "card_snapshots",
        "notify_queue",
        "alert_dedup",
        "watch_seen",
    )
    with closing(connect(db_path)) as conn:
        return {t: int(conn.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0]) for t in tables}


class PaperZhangChouMatrixTests(unittest.TestCase):
    def test_clear_80_positive_units_cents_and_display(self):
        deal = _paper_deal()
        analysis = _paper_analysis()
        calc = _calc(analysis, deal.title, deal.summary)
        self.assertTrue(calc.ok, calc.invalid_reason)
        self.assertEqual(calc.unit_spec_value, 80)
        self.assertEqual(calc.unit_spec_unit, "抽")
        self.assertEqual(calc.packs_per_item, 24)
        self.assertAlmostEqual(calc.total_standard_units, 19.2, places=9)
        self.assertEqual(calc.cash_total_cents, 2390)
        self.assertAlmostEqual(calc.effective_unit_price, 23.90 / 19.2, places=9)
        self.assertAlmostEqual(calc.effective_unit_price, 1.2447916667, places=9)
        self.assertEqual(calc.standard_unit_label, "元/100抽")
        # Card snapshot and memory observe the same 80-draw / 19.2-unit values.
        snap = build_card_snapshot_data(
            card_id="5801", event_id=5801, chat_id=OWNER, deal=deal,
            analysis=analysis, calc=calc, tier="normal", card_kind="deal", now=T0,
        )
        self.assertEqual(snap["unit_spec_value"], 80)
        self.assertEqual(snap["unit_spec_unit"], "抽")
        self.assertAlmostEqual(snap["total_standard_units"], 19.2, places=9)
        self.assertAlmostEqual(snap["effective_unit_price"], 23.90 / 19.2, places=9)
        obs = build_price_memory_observation(deal=deal, analysis=analysis, calc=calc)
        self.assertIsNotNone(obs)
        self.assertEqual(obs.price_cents, 2390)
        self.assertIn("80抽×24", obs.spec_hint)
        self.assertNotIn("320抽", obs.spec_hint)

    def test_clear_80_model_320_is_conflict_and_never_books(self):
        deal = _paper_deal()
        analysis = _paper_analysis(unit_spec_value=320, unit_spec_unit="抽")
        calc = _calc(analysis, deal.title, deal.summary)
        self.assertFalse(calc.ok)
        self.assertEqual(calc.invalid_reason, "zhang_vs_chou_conflict")
        self.assertEqual(calc.total_standard_units, 0.0)
        self.assertEqual(calc.effective_unit_price, 0.0)

    def test_3layer_300_zhang_with_summary_100_draw(self):
        title = "清风 抽纸 3层 300张×24包 23.9元"
        summary = "100抽/包"
        deal = _paper_deal(title, summary)
        ok = _calc(_paper_analysis(unit_spec_value=100, tissue_layers=3), title, summary)
        self.assertTrue(ok.ok, ok.invalid_reason)
        self.assertAlmostEqual(ok.total_standard_units, 24.0, places=9)
        self.assertEqual(ok.cash_total_cents, 2390)
        bad = _calc(_paper_analysis(unit_spec_value=300, tissue_layers=3), title, summary)
        self.assertFalse(bad.ok)
        self.assertEqual(bad.invalid_reason, "zhang_vs_chou_conflict")
        # Summary repeats the same per-pack draw count twice; same values dedupe safely.
        repeat = _calc(_paper_analysis(unit_spec_value=100, tissue_layers=3), title, "100抽/包；100抽/包")
        self.assertTrue(repeat.ok, repeat.invalid_reason)
        _ = deal

    def test_zhang_only_variants_and_model_guess_all_rejected(self):
        cases = [
            ("清风 抽纸 4层 320张×24包 23.9元", "下单1件实付23.9元", 4),
            ("清风 抽纸 4层 320张×24包 23.9元", "下单1件实付23.9元", 4),
            ("清风 抽纸 4层 320张×24包 23.9元", "下单1件实付23.9元", 4),
            ("清风 抽纸 纯 320张×24包 23.9元", "实付23.9元", 4),
            ("清风 抽纸 3层 301张 23.9元", "实付23.9元", 3),
            ("清风 抽纸 4层 320张×24包 23.9元", "实付23.9元", 4),
        ]
        for title, summary, layers in cases:
            for model_value, model_unit in ((80, "抽"), (320, "抽"), (None, None)):
                with self.subTest(title=title[:18], model=model_value, unit=model_unit):
                    calc = _calc(
                        _paper_analysis(
                            unit_spec_value=model_value, unit_spec_unit=model_unit,
                            tissue_layers=layers,
                        ),
                        title, summary,
                    )
                    self.assertFalse(calc.ok)
                    self.assertEqual(calc.invalid_reason, "zhang_needs_verify")
                    self.assertEqual(calc.total_standard_units, 0.0)

    def test_total_only_conflict_gift_coupon_and_unit_price_ignored(self):
        cases = [
            "清风 抽纸 4层 320张×24包 整箱共1920抽 23.9元",
            "清风 抽纸 320张×24包 80抽/包 100抽/包 23.9元",
            "清风 抽纸 320张×24包 赠80抽湿巾 23.9元",
            "清风 抽纸 320张×24包 赠品：80抽 23.9元",
        ]
        for title in cases:
            with self.subTest(title=title[:30]):
                calc = _calc(_paper_analysis(unit_spec_value=80), title, "实付23.9元")
                self.assertFalse(calc.ok)
                self.assertEqual(calc.invalid_reason, "zhang_needs_verify")
        # 元/100抽 is a unit price reference, not package draw count.
        calc = _calc(
            _paper_analysis(unit_spec_value=80),
            "清风 抽纸 4层 320张×24包 23.9元",
            "折合0.3112元/100抽",
        )
        self.assertFalse(calc.ok)
        self.assertEqual(calc.invalid_reason, "zhang_needs_verify")
        # Coupon 张数 is ignored; normal 100抽×24包 still passes.
        coupon = _calc(
            _paper_analysis(unit_spec_value=100, tissue_layers=3),
            "清风 抽纸 100抽×24包 领2张券 23.9元", "实付23.9元",
        )
        self.assertTrue(coupon.ok, coupon.invalid_reason)
        self.assertAlmostEqual(coupon.total_standard_units, 24.0, places=9)

    def test_normal_100_and_90_draw_360_zhang_and_hanging_320(self):
        cases = [
            ("清风 抽纸 100抽×24包 23.9元", "", 100, 24, 24.0),
            ("清风 抽纸 90抽360张×24包 23.9元", "", 90, 24, 21.6),
            ("维达 挂抽320抽 23.9元", "", 320, 1, 3.2),
        ]
        for title, summary, value, packs, units in cases:
            with self.subTest(title=title):
                calc = _calc(
                    _paper_analysis(
                        unit_spec_value=value, packs_per_item=packs,
                        tissue_layers=4 if value == 90 else None,
                    ),
                    title, summary,
                )
                self.assertTrue(calc.ok, calc.invalid_reason)
                self.assertAlmostEqual(calc.total_standard_units, units, places=9)
                self.assertNotIn(calc.invalid_reason, PAPER_ZHANG_REJECT_REASONS)

    def test_layer_conflicts_pack_mismatch_and_per_ti_no_double_count(self):
        # Layers / draws / 张 arithmetic must all agree; never derive K from layers.
        bad_cases = [
            ("清风 抽纸 4层 320张×24包（100抽/包） 23.9元", 4, 100, 24),
            ("清风 抽纸 4层 320张×24包（80抽/包） 23.9元", 3, 80, 24),
            ("清风 抽纸 4层 320张×24包（80抽/包） 23.9元", 4, 80, 12),
        ]
        for title, layers, value, packs in bad_cases:
            with self.subTest(title=title[:24], layers=layers, packs=packs):
                calc = _calc(
                    _paper_analysis(unit_spec_value=value, packs_per_item=packs, tissue_layers=layers),
                    title, "实付23.9元",
                )
                self.assertFalse(calc.ok)
                self.assertEqual(calc.invalid_reason, "zhang_needs_verify")
        # 每提 with matching 提 count and model pack count is allowed; 每提 mixed with ×包 is rejected.
        ok = _calc(
            _paper_analysis(unit_spec_value=80, packs_per_item=24, tissue_layers=4),
            "清风 抽纸 4层 320张×24提 每提80抽 23.9元", "实付23.9元",
        )
        self.assertTrue(ok.ok, ok.invalid_reason)
        self.assertAlmostEqual(ok.total_standard_units, 19.2, places=9)
        bad = _calc(
            _paper_analysis(unit_spec_value=80, packs_per_item=24, tissue_layers=4),
            "清风 抽纸 4层 320张×24包 每提80抽 23.9元", "实付23.9元",
        )
        self.assertFalse(bad.ok)
        self.assertEqual(bad.invalid_reason, "zhang_needs_verify")

    def test_fullwidth_duplicates_and_other_paper_categories(self):
        width = _calc(
            _paper_analysis(unit_spec_value=80),
            "清风 抽纸 ４层 ３２０张×２４包（８０抽/包） 23.9元", "实付23.9元",
        )
        self.assertTrue(width.ok, width.invalid_reason)
        self.assertAlmostEqual(width.total_standard_units, 19.2, places=9)
        for category in (
            "纸品-抽纸常规3层",
            "纸品-抽纸加厚4层乳霜",
            "纸品-湿厕纸",
            "纸品-棉柔巾洗脸巾",
            "纸品-厨房用纸",
        ):
            with self.subTest(category=category):
                good = _calc(
                    _paper_analysis(category=category),
                    "清风 纸品 4层 320张×24包（80抽/包） 23.9元", "实付23.9元",
                )
                self.assertTrue(good.ok, good.invalid_reason)
                bad = _calc(
                    _paper_analysis(category=category),
                    "清风 纸品 4层 320张×24包 23.9元", "实付23.9元",
                )
                self.assertFalse(bad.ok)
                self.assertEqual(bad.invalid_reason, "zhang_needs_verify")
        # Roll paper and unrelated categories keep their old behavior in the shared validator.
        roll = _paper_analysis(category="纸品-卷纸", unit_spec_value=140, unit_spec_unit="g", tissue_layers=None)
        self.assertEqual(validate_paper_zhang_chou(
            category="纸品-卷纸", title="清风 卷纸 4层 320张×27卷 23.9元",
            summary="", analysis=roll,
        ), ("", ""))
        milk = _paper_analysis(category="乳品-常规纯牛奶", unit_spec_value=250, unit_spec_unit="ml", tissue_layers=None)
        self.assertEqual(validate_paper_zhang_chou(
            category="乳品-常规纯牛奶", title="示例牌 纯牛奶 320张 23.9元",
            summary="", analysis=milk,
        ), ("", ""))

    def test_independent_qingfeng_regression_never_76_8_units(self):
        bad = _calc(
            _paper_analysis(unit_spec_value=320, unit_spec_unit="抽"),
            "清风 抽纸 4层 320张×24包 23.9元", "下单1件实付23.9元",
        )
        self.assertFalse(bad.ok)
        self.assertEqual(bad.invalid_reason, "zhang_needs_verify")
        self.assertNotEqual(bad.total_standard_units, 76.8)
        self.assertEqual(bad.total_standard_units, 0.0)
        good = _calc(
            _paper_analysis(unit_spec_value=80, unit_spec_unit="抽"),
            "清风 抽纸 4层 320张×24包（80抽/包） 23.9元", "下单1件实付23.9元",
        )
        self.assertTrue(good.ok, good.invalid_reason)
        self.assertEqual(good.cash_total_cents, 2390)
        self.assertAlmostEqual(good.effective_unit_price, 1.2447916667, places=9)


class PaperSideEffectTransactionTests(unittest.IsolatedAsyncioTestCase):
    def _seed_valid_memory(self, db_path: str, *, now: int | None = None) -> tuple[str, int]:
        old_analysis = _paper_analysis(final_cash_price=40.0, evidence_quotes=["40元"])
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
        return rec["memory_key"], int(rec["last_price_cents"])

    def _bad_deal_analysis(self):
        deal = _paper_deal("清风 抽纸 4层 320张×24包 23.9元", "下单1件实付23.9元")
        analysis = _paper_analysis(unit_spec_value=80, unit_spec_unit="抽")
        return deal, analysis

    async def test_rejected_evaluate_persist_and_delayed_commit_zero_increment_preset_memory(self):
        tmp = _tempdir(self)
        db_path = str(tmp / "paper.db")
        init_db(db_path)
        key, old_cents = self._seed_valid_memory(db_path)
        with closing(connect(db_path)) as conn:
            memory_before = [dict(r) for r in conn.execute(
                "SELECT * FROM product_price_memory ORDER BY memory_key"
            )]
        counts_before = _counts(db_path)
        deal, analysis = self._bad_deal_analysis()
        bad_calc = _calc(analysis, deal.title, deal.summary)
        self.assertEqual(bad_calc.invalid_reason, "zhang_needs_verify")
        self.assertIsNone(build_price_memory_observation(deal=deal, analysis=analysis, calc=None))
        self.assertIsNone(build_price_memory_observation(deal=deal, analysis=analysis, calc=bad_calc))
        self.assertIsNone(preview_price_memory_drop(
            db_path, deal=deal, analysis=analysis, calc=bad_calc, now=T0 + 10,
        ))
        self.assertIsNone(record_price_memory_observation(
            db_path, deal=deal, analysis=analysis, calc=bad_calc, now=T0 + 10,
        ))
        for persist in (True, False):
            out = await evaluate_analysis(
                db_path=db_path, deal=deal, analysis=analysis, now=T0 + 20,
                dry_run=False, chat_id=OWNER, persist=persist,
                rules=RuleSet(cold_start_baselines={"纸品-抽纸常规3层": 1.3}),
            )
            self.assertEqual(out.decision, DECISION_DROPPED_UNPRICEABLE)
            self.assertTrue(out.reason.startswith("unpriceable:zhang_needs_verify"), out.reason)
            self.assertIsNone(out.notification)
            self.assertEqual(out.calc.invalid_reason, "zhang_needs_verify")
            if not persist:
                # Delayed commit path: explicit side-effect helper must also reject.
                persist_analysis_side_effects(
                    db_path, deal=deal, analysis=analysis, outcome=out, now=T0 + 20,
                    event_id=1,
                )
                self.assertIsNone(out.calc)
        self.assertEqual(_counts(db_path), counts_before)
        with closing(connect(db_path)) as conn:
            memory_after = [dict(r) for r in conn.execute(
                "SELECT * FROM product_price_memory ORDER BY memory_key"
            )]
            obs = conn.execute(
                "SELECT price_cents FROM price_memory_observations WHERE memory_key=?", (key,)
            ).fetchall()
        self.assertEqual(memory_after, memory_before)
        self.assertEqual([int(r[0]) for r in obs], [old_cents])
        self.assertEqual(old_cents, 4000)

    async def test_old_cached_wrong_json_and_cache_key_versions(self):
        bad_title = "清风 抽纸 4层 320张×24包 23.9元"
        bad_json = _paper_analysis(unit_spec_value=320, unit_spec_unit="抽").model_dump_json()
        cached_analysis = LLMAnalysis.model_validate_json(bad_json)
        deal, _ = self._bad_deal_analysis()
        deal = _paper_deal(bad_title, "下单1件实付23.9元")
        calc = _calc(cached_analysis, deal.title, deal.summary)
        self.assertFalse(calc.ok)
        self.assertEqual(calc.invalid_reason, "zhang_needs_verify")
        old_prompt = "p2.1-llm-20261230-5"
        old_calc = "p2.1-calc-5"
        old_key = build_parse_cache_key_for_deal(
            deal, prompt_version=old_prompt, calc_version=old_calc,
        )
        new_key = build_parse_cache_key_for_deal(deal)
        self.assertNotEqual(old_key, new_key)
        self.assertEqual(PROMPT_VERSION, "p2.1-llm-20270101-7")
        self.assertEqual(CALC_VERSION, "p2.1-calc-11")

    async def test_full_event_rejection_has_no_queue_watch_ledger_card_or_memory(self):
        tmp = _tempdir(self)
        settings = _settings(tmp)
        db_path = settings.db_path
        init_db(db_path)
        watches.add_watch(db_path, "抽纸", 5000, T0)
        deal = _paper_deal("清风 抽纸 4层 320张×24包 23.9元", "下单1件实付23.9元")
        eid = insert_event(
            db_path, deal=deal, decision=db.DECISION_PENDING,
            reason="pending_llm;prefilter:none", now=T0 + 30, processing_status="pending",
        )
        analysis = _paper_analysis(unit_spec_value=320, unit_spec_unit="抽")
        rules = RuleSet(cold_start_baselines={"纸品-抽纸常规3层": 1.3})
        snap = main._make_rules_snapshot(
            rules, rules_used="synthetic", rules_warning=None, meta={}, warnings=[], source="synthetic",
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
        fake_ds = _FakeDS(analysis)
        media_calls = []
        class _NoMedia:
            async def fetch_for_card(self, url, *, budget=None):
                media_calls.append(url)
                raise AssertionError("rejected paper must not fetch/reprice media")
        app = SimpleNamespace(state=SimpleNamespace(
            settings=settings, deepseek=fake_ds, xianbao_client=None, xianbao_public=None,
            media_fetcher=_NoMedia(), dispatcher=None, bot=None, wecom_client=None,
        ))
        await main._process_pending_event(app, eid, rules_snapshot=snap)
        with closing(connect(db_path)) as conn:
            ev = dict(conn.execute("SELECT * FROM event_log WHERE id=?", (eid,)).fetchone())
        self.assertEqual(ev["decision"], DECISION_DROPPED_UNPRICEABLE)
        self.assertTrue(ev["reason"].startswith("unpriceable:zhang_needs_verify"), ev["reason"])
        self.assertEqual(ev["processing_status"], "done")
        self.assertEqual(ev["calc_version"], CALC_VERSION)
        self.assertEqual(ev["prompt_version"], PROMPT_VERSION)
        self.assertEqual(len(fake_ds.calls), 1)
        self.assertEqual(media_calls, [])
        counts = _counts(db_path)
        for table in (
            "price_history", "price_memory_observations", "product_price_memory",
            "card_snapshots", "notify_queue", "alert_dedup", "watch_seen",
        ):
            self.assertEqual(counts[table], 0, table)

    async def test_positive_80_draws_enters_ledger_memory_and_normal_queue(self):
        tmp = _tempdir(self)
        settings = _settings(tmp)
        db_path = settings.db_path
        init_db(db_path)
        import time as _time
        self._seed_valid_memory(db_path, now=int(_time.time()) - 1000)
        deal = _paper_deal("清风 抽纸 4层 320张×24包（80抽/包） 23.9元", "下单1件实付23.9元")
        eid = insert_event(
            db_path, deal=deal, decision=db.DECISION_PENDING,
            reason="pending_llm;prefilter:none", now=T0 + 40, processing_status="pending",
        )
        analysis = _paper_analysis(unit_spec_value=80, unit_spec_unit="抽")
        rules = RuleSet(cold_start_baselines={"纸品-抽纸常规3层": 1.3})
        snap = main._make_rules_snapshot(
            rules, rules_used="synthetic", rules_warning=None, meta={}, warnings=[], source="synthetic",
        )
        class _FakeDS:
            model = "deepseek-chat"
            def __init__(self, a):
                self.a = a
                self.calls = 0
            async def analyze(self, deal, *, quota_check=None):
                self.calls += 1
                if quota_check is not None:
                    quota_check()
                return self.a
        fake_ds = _FakeDS(analysis)
        app = SimpleNamespace(state=SimpleNamespace(
            settings=settings, deepseek=fake_ds, xianbao_client=None, xianbao_public=None,
            media_fetcher=None, dispatcher=None, bot=None, wecom_client=None,
        ))
        await main._process_pending_event(app, eid, rules_snapshot=snap)
        with closing(connect(db_path)) as conn:
            ev = dict(conn.execute("SELECT * FROM event_log WHERE id=?", (eid,)).fetchone())
            rows = [dict(r) for r in conn.execute("SELECT * FROM price_history WHERE event_id=?", (eid,))]
            kinds = [r[0] for r in conn.execute(
                "SELECT kind FROM notify_queue WHERE event_id=? ORDER BY id", (eid,)
            )]
        self.assertEqual(ev["decision"], DECISION_ANALYZED)
        self.assertIn("ledger=appended", ev["reason"])
        self.assertEqual(len(rows), 1)
        self.assertAlmostEqual(rows[0]["total_standard_units"], 19.2, places=9)
        self.assertAlmostEqual(rows[0]["effective_unit_price"], 23.90 / 19.2, places=9)
        self.assertEqual(rows[0]["standard_unit_label"], "元/100抽")
        # Normal 80抽 quote must still be able to push (private + broadcast; WeCom disabled in this fixture).
        self.assertIn("price_drop", kinds)
        self.assertIn("broadcast:price_drop", kinds)
        self.assertEqual(len(kinds), 2)
        with closing(connect(db_path)) as conn:
            mem = conn.execute(
                "SELECT last_price_cents FROM product_price_memory WHERE memory_key LIKE '%80抽×24%' ORDER BY updated_at DESC LIMIT 1"
            ).fetchone()
        self.assertIsNotNone(mem)
        self.assertEqual(int(mem[0]), 2390)

    async def test_unrelated_missing_weight_same_item_drop_still_pushes(self):
        tmp = _tempdir(self)
        db_path = str(tmp / "milk.db")
        init_db(db_path)
        rules = RuleSet()
        high = LLMAnalysis.model_validate({
            "is_target_deal": True, "category": "乳品-常规纯牛奶", "brand": "示例牌",
            "series_or_product": "纯牛奶", "brand_tier": "other", "platform": "京东",
            "price_scope": "order_total", "price_already_after_rebate": False,
            "final_cash_price": 12.0, "rebate_scope": "none", "rebate_cash_value": 0,
            "rebate_points_text": None, "rebate_desc": "", "unit_spec_value": None,
            "unit_spec_unit": None, "packs_per_item": 1, "buy_quantity": 1,
            "tissue_layers": None, "tissue_size": None, "is_genuine_import": False,
            "import_origin_evidence": None, "evidence_quotes": ["12元"], "uncertainties": [],
            "parse_confidence": "high", "region_restriction": None, "how_to_buy": "下单1件",
            "risk_flags": [],
        })
        low = high.model_copy(update={"final_cash_price": 9.8, "evidence_quotes": ["9.8元"]})
        def _milk_deal(title: str, summary: str, price_raw: str):
            return RawDeal(
                source="xianbao_haodan", title=title, summary=summary,
                content=title, category_raw="好单线报-食品", price_raw=price_raw,
                history_low="", url="https://new.xianbao.fun/haodan/900580002.html",
                raw_payload=json.dumps({
                    "title": title, "summary": summary, "content": title,
                    "category_raw": "好单线报-食品", "price_raw": price_raw,
                    "url": "https://new.xianbao.fun/haodan/900580002.html",
                    "source": "xianbao_haodan",
                }, ensure_ascii=False),
            )
        first = await evaluate_analysis(
            db_path=db_path, deal=_milk_deal("示例牌 纯牛奶 好价 12元", "下单1件实付12元", "12"),
            analysis=high, now=T0, dry_run=False, chat_id=OWNER, rules=rules,
        )
        self.assertIsNone(first.notification)
        self.assertIn("missing_spec", first.reason)
        second = await evaluate_analysis(
            db_path=db_path, deal=_milk_deal("示例牌 纯牛奶 好价 9.8元", "下单1件实付9.8元", "9.8"),
            analysis=low, now=T0 + 60, dry_run=False, chat_id=OWNER, rules=rules,
        )
        self.assertEqual(second.decision, DECISION_DROPPED_UNPRICEABLE)
        self.assertIsNotNone(second.notification)
        self.assertEqual(second.notification.kind, "price_drop")
        self.assertIn("memory_price_drop", second.reason)

    def test_manual_accounting_rejects_zhang_only_with_clear_message(self):
        from app.telegram_bot import TelegramBot
        analysis = _paper_analysis(unit_spec_value=320, unit_spec_unit="抽")
        calc = _calc(analysis, "清风 抽纸 4层 320张×24包 23.9元", "")
        self.assertEqual(calc.invalid_reason, "zhang_needs_verify")
        bot = TelegramBot.__new__(TelegramBot)
        msg = bot._manual_invalid_message(analysis, calc)
        self.assertIn("抽纸", msg)
        self.assertIn("每包明确抽数", msg)

    def test_prompt_contains_paper_zhang_chou_rules(self):
        self.assertEqual(PROMPT_VERSION, "p2.1-llm-20270101-7")
        self.assertIn("张/抽/层/包数", SYSTEM_PROMPT)
        self.assertIn("unit_spec_value 与 unit_spec_unit 必须留空", SYSTEM_PROMPT)
        self.assertIn("不得把整箱总抽数当每包抽数再乘包数", SYSTEM_PROMPT)
        self.assertIn("80抽/包", SYSTEM_PROMPT)
        self.assertIn("元/100抽", SYSTEM_PROMPT)


if __name__ == "__main__":
    unittest.main()
