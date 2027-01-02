"""v1.1.33 regression tests: mature median public gate for memory price drops.

All brands, products, settings, and rules in this file are synthetic fixtures.
"""
from __future__ import annotations

import json
import shutil
import tempfile
import time
import unittest
from contextlib import closing
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace as NS

from app import db, main
from app.benchmark import beijing_day_bounds
from app.calculator import CALC_VERSION, compute_price
from app.config import DEFAULT_RULES_EXAMPLE, RuleSet, Settings
from app.db import DECISION_ANALYZED, DECISION_PENDING, connect, init_db, insert_event
from app.llm_parser import LLMAnalysis, PROMPT_VERSION
from app.models import RawDeal
from app.pipeline import _positive_finite_float, cold_public_blocked
from app.price_memory import record_price_memory_observation
from app.wecom import WECOM_FORMAT_VERSION

T0 = 1_800_000_000
CAT = "面点-常规猪肉水饺馄饨"
UNIT = "元/斤"
BRAND = "示例牌"
SERIES = "合成水饺"
COHORT_BRAND = "合成牌"
COHORT_SERIES = "其他合成面点"
OWNER = 42
GROUP = -1001234567890
CORP = "ww1234567890abcdef"
AGENT = 1000002
SECRET = "test-wecom-value-123"


def _calc(price: float, *, brand: str = BRAND, product_key: str = SERIES):
    return NS(
        category=CAT, group="面点", standard_unit_label=UNIT,
        ok=True, effective_unit_price=price, brand=brand,
        product_key=product_key, tissue_size=None, tissue_layers=None,
        risk_flags=[],
    )


def _outcome(
    price: float, *, benchmark, kind: str = "price_drop",
    reasons=("memory_price_drop",), brand: str = BRAND, product_key: str = SERIES,
):
    return NS(
        calc=_calc(price, brand=brand, product_key=product_key),
        benchmark=benchmark,
        notification=NS(kind=kind),
        classification=NS(reasons=list(reasons)),
    )


def _blocked(outcome, *, db_path=None, now=T0, baselines=None, custom_categories=None) -> bool:
    if baselines is None:
        baselines = {CAT: 20.0}
    return cold_public_blocked(
        outcome, db_path=db_path, now=now, baselines=baselines,
        custom_categories={} if custom_categories is None else custom_categories,
    )


def _seed_history(db_path: str, rows: list[tuple[int, str, str, str, str, float]]) -> None:
    """Insert synthetic completed-day price_history rows."""
    with closing(connect(db_path)) as conn:
        for created_at, brand, product_key, brand_tier, unit, price in rows:
            conn.execute(
                """
                INSERT INTO price_history (
                    source, category, brand, product_key, brand_tier,
                    cash_unit_price, effective_unit_price, standard_unit_label,
                    created_at, is_deleted
                ) VALUES ('synthetic', ?, ?, ?, ?, ?, ?, ?, ?, 0)
                """,
                (CAT, brand, product_key, brand_tier, price, price, unit, created_at),
            )
        conn.commit()


def _settings(tmp: Path) -> Settings:
    return Settings(
        dry_run=False,
        webhook_token="test-token",
        db_path=str(tmp / "deal.db"),
        log_dir=str(tmp / "logs"),
        rules_path=str(DEFAULT_RULES_EXAMPLE),
        tg_bot_token="test-bot-token",
        tg_allowed_chat_id=OWNER,
        tg_broadcast_chat_ids=(GROUP,),
        deepseek_api_key="test-key",
        deepseek_model="fake",
        daily_llm_cap=100,
        enable_photo_cards=False,
        enable_monthly_report=False,
        wecom_corp_id=CORP,
        wecom_agent_id=AGENT,
        wecom_secret=SECRET,
        wecom_to_users=("user_a", "user_b"),
        wecom_proxy_url="",
    )


def _analysis_data(price: float) -> dict:
    return {
        "is_target_deal": True,
        "category": CAT,
        "brand": BRAND,
        "series_or_product": SERIES,
        "brand_tier": "head",
        "platform": "天猫超市",
        "price_scope": "order_total",
        "price_already_after_rebate": False,
        "final_cash_price": price,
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
        "evidence_quotes": [f"{price:.2f}元"],
        "uncertainties": [],
        "parse_confidence": "high",
        "region_restriction": None,
        "how_to_buy": "下单1件",
        "risk_flags": [],
    }


def _deal(price: float) -> RawDeal:
    data = {
        "source": "xianbao_haodan",
        "title": f"{BRAND} {SERIES} 500g {price:.2f}元",
        "summary": f"实付{price:.2f}元",
        "content": f"{BRAND} {SERIES} 500g {price:.2f}元 实付{price:.2f}元",
        "category_raw": "好单线报-食品",
        "price_raw": f"{price:.2f}",
        "history_low": "",
        "url": "https://new.xianbao.fun/haodan/900000999.html",
    }
    data["raw_payload"] = json.dumps({
        k: data[k] for k in (
            "title", "summary", "content", "category_raw", "price_raw",
            "history_low", "url", "source",
        )
    }, ensure_ascii=False)
    return RawDeal(**data)


class _FakeDeepSeek:
    def __init__(self, analysis: LLMAnalysis):
        self.analysis = analysis

    async def analyze(self, deal, quota_check=None, custom_categories=None):
        if quota_check:
            quota_check()
        return self.analysis


class MaturePublicGateTests(unittest.TestCase):
    def test_local_exact_mature_threshold_and_boundaries(self):
        bench = NS(local_days=3, cohort_days=0, median_unit=10.0, cohort_median_unit=None)
        for price, expected in ((9.00, False), (9.01, True), (12.00, True)):
            with self.subTest(price=price):
                self.assertIs(
                    _blocked(_outcome(price, benchmark=bench)), expected,
                )

    def test_local_cohort_mature_threshold_and_boundaries(self):
        bench = NS(local_days=0, cohort_days=3, median_unit=None, cohort_median_unit=10.0)
        for price, expected in ((8.50, False), (8.51, True), (15.00, True)):
            with self.subTest(price=price):
                self.assertIs(
                    _blocked(_outcome(price, benchmark=bench)), expected,
                )

    def test_mature_missing_or_invalid_median_falls_back_to_baseline(self):
        bad_values = (None, 0, -1, float("nan"), float("inf"), True)
        for bad in bad_values:
            for mode in ("local", "cohort"):
                with self.subTest(bad=bad, mode=mode):
                    if mode == "local":
                        bench = NS(
                            local_days=3, cohort_days=0,
                            median_unit=bad, cohort_median_unit=None,
                        )
                    else:
                        bench = NS(
                            local_days=0, cohort_days=3,
                            median_unit=None, cohort_median_unit=bad,
                        )
                    self.assertTrue(_blocked(_outcome(10.0, benchmark=bench), baselines={CAT: 10.0}))
                    self.assertFalse(_blocked(_outcome(9.99, benchmark=bench), baselines={CAT: 10.0}))
                    self.assertFalse(_blocked(_outcome(10.0, benchmark=bench), baselines={}))
                    self.assertFalse(_blocked(_outcome(9.99, benchmark=bench), baselines={}))

    def test_benchmark_none_queries_local_and_cohort_stats(self):
        # local_exact branch via real SQLite completed-day stats.
        with tempfile.TemporaryDirectory() as tmp:
            db_path = str(Path(tmp) / "local.db")
            init_db(db_path)
            today_start, _ = beijing_day_bounds(T0)
            _seed_history(db_path, [
                (today_start - 86400 * k - 3600, BRAND, SERIES, "other", UNIT, 10.0)
                for k in (1, 2, 3)
            ])
            bench = None
            self.assertFalse(_blocked(_outcome(9.00, benchmark=bench), db_path=db_path))
            self.assertTrue(_blocked(_outcome(9.01, benchmark=bench), db_path=db_path))
        # local_cohort branch via real SQLite completed-day stats.
        with tempfile.TemporaryDirectory() as tmp:
            db_path = str(Path(tmp) / "cohort.db")
            init_db(db_path)
            today_start, _ = beijing_day_bounds(T0)
            _seed_history(db_path, [
                (today_start - 86400 * k - 3600, COHORT_BRAND, COHORT_SERIES, "head", UNIT, 10.0)
                for k in (1, 2, 3)
            ])
            bench = None
            self.assertFalse(_blocked(_outcome(8.50, benchmark=bench), db_path=db_path))
            self.assertTrue(_blocked(_outcome(8.51, benchmark=bench), db_path=db_path))

    def test_cold_history_low_mature_unchanged(self):
        for bench in (
            NS(local_days=3, cohort_days=0, median_unit=10.0, cohort_median_unit=None),
            NS(local_days=0, cohort_days=3, median_unit=None, cohort_median_unit=10.0),
        ):
            with self.subTest(bench=bench):
                out = _outcome(
                    15.0, benchmark=bench, kind="normal",
                    reasons=("cold_history_low",),
                )
                self.assertFalse(_blocked(out))

    def test_normal_hot_never_blocked(self):
        for kind in ("normal", "hot"):
            for bench in (
                NS(local_days=3, cohort_days=0, median_unit=10.0, cohort_median_unit=None),
                NS(local_days=0, cohort_days=3, median_unit=None, cohort_median_unit=10.0),
            ):
                with self.subTest(kind=kind, bench=bench):
                    self.assertFalse(_blocked(_outcome(15.0, benchmark=bench, kind=kind, reasons=())))
                    self.assertFalse(_blocked(_outcome(
                        15.0, benchmark=bench, kind=kind, reasons=("cold_history_low",),
                    )))

    def test_positive_finite_float_safe(self):
        for good in (1, 2.5, Decimal("3.25"), "4.5"):
            self.assertEqual(_positive_finite_float(good), float(good))
        for bad in (None, True, False, 0, -1, float("nan"), float("inf"),
                    float("-inf"), "bad", [], object()):
            self.assertIsNone(_positive_finite_float(bad))
        self.assertEqual(CALC_VERSION, "p2.1-calc-11")
        self.assertEqual(PROMPT_VERSION, "p2.1-llm-20270101-7")
        self.assertEqual(WECOM_FORMAT_VERSION, "1")


class MatureMemoryDropEndToEndTests(unittest.IsolatedAsyncioTestCase):
    async def _run_case(self, current_price: float) -> dict:
        tmp = Path(tempfile.mkdtemp(prefix="deal-monitor-p64-"))
        self.addCleanup(lambda: shutil.rmtree(tmp, True))
        settings = _settings(tmp)
        db_path = settings.db_path
        init_db(db_path)
        now = int(time.time())
        today_start, _ = beijing_day_bounds(now)
        # Three completed cohort days (head-tier, same category/unit, another product key).
        _seed_history(db_path, [
            (today_start - 86400 * k - 3600, COHORT_BRAND, COHORT_SERIES, "head", UNIT, 10.0)
            for k in (1, 2, 3)
        ])
        # Prior observation for the same synthetic product at 10.00 yuan.
        prior_deal = _deal(10.0)
        prior_analysis = LLMAnalysis.model_validate(_analysis_data(10.0))
        prior_calc = compute_price(
            prior_analysis, title=prior_deal.title, summary=prior_deal.summary,
        )
        self.assertTrue(prior_calc.ok, prior_calc.invalid_reason)
        self.assertAlmostEqual(prior_calc.effective_unit_price, 10.0, places=9)
        rec = record_price_memory_observation(
            db_path, deal=prior_deal, analysis=prior_analysis, calc=prior_calc,
            now=now - 3600,
        )
        self.assertIsNotNone(rec)

        deal = _deal(current_price)
        analysis = LLMAnalysis.model_validate(_analysis_data(current_price))
        eid = insert_event(
            db_path, deal=deal, decision=DECISION_PENDING,
            reason="pending_llm;prefilter:none", now=now, processing_status="pending",
        )
        rules = RuleSet(cold_start_baselines={CAT: 20.0}, category_allowed_brands={CAT: [BRAND]})
        snap = main._make_rules_snapshot(
            rules, rules_used="test", rules_warning=None,
            meta={}, warnings=[], source="rules",
        )
        app = NS(state=NS(
            settings=settings, deepseek=_FakeDeepSeek(analysis),
            xianbao_client=None, xianbao_public=None, media_fetcher=None,
            dispatcher=None, bot=None, wecom_client=object(),
        ))
        await main._process_pending_event(app, eid, rules_snapshot=snap)
        with closing(connect(db_path)) as conn:
            ev = dict(conn.execute("SELECT * FROM event_log WHERE id=?", (eid,)).fetchone())
            ph = [dict(r) for r in conn.execute(
                "SELECT * FROM price_history WHERE event_id=?", (eid,)
            )]
            kinds = sorted(r[0] for r in conn.execute(
                "SELECT kind FROM notify_queue ORDER BY kind"
            ))
        return {"ev": ev, "ph": ph, "kinds": kinds, "price": current_price}

    async def test_mature_high_memory_drop_private_only_and_good_price_three_channels(self):
        # 9.50 is 5% below prior 10.00 but above cohort_median(10.00) * 0.85 = 8.50.
        high = await self._run_case(9.50)
        self.assertEqual(high["ev"]["decision"], DECISION_ANALYZED)
        self.assertIn("memory_price_drop", high["ev"]["reason"])
        self.assertIn("public_blocked=cold_baseline", high["ev"]["reason"])
        self.assertEqual(len(high["ph"]), 1)
        self.assertEqual(high["kinds"], ["price_drop"])
        # 8.40 reaches the cohort good-price line; all three copies enqueue.
        low = await self._run_case(8.40)
        self.assertEqual(low["ev"]["decision"], DECISION_ANALYZED)
        self.assertIn("memory_price_drop", low["ev"]["reason"])
        self.assertNotIn("public_blocked=cold_baseline", low["ev"]["reason"])
        self.assertEqual(len(low["ph"]), 1)
        self.assertEqual(
            low["kinds"],
            ["broadcast:price_drop", "price_drop", "wecom:price_drop"],
        )


if __name__ == "__main__":
    unittest.main()
