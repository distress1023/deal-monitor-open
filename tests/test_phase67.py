"""v1.1.36 synthetic regression tests: dynamic relative anomaly breaker,
scored time-bucket quota, score contradiction + warm history, WeCom timeout reasons.

All brands, products, rules, URLs and recipients in this file are synthetic fixtures.
"""
from __future__ import annotations

import asyncio
import copy
import json
import shutil
import tempfile
import time
import unittest
from contextlib import closing
from datetime import datetime
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

import httpx

import app
from app import main, steal_radar
from app.calculator import compute_price
from app.config import (
    DEFAULT_RULES_EXAMPLE,
    RuleSet,
    Settings,
    parse_rules_text,
    summarize_rules,
)
from app.db import (
    DECISION_ANALYZED,
    DECISION_DROPPED_UNPRICEABLE,
    DECISION_PENDING,
    connect,
    init_db,
    insert_event,
    list_recent_steal_scored_metas,
    set_category_state,
    write_steal_baseline,
)
from app.llm_parser import LLMAnalysis, LLMCapExceeded
from app.models import RawDeal
from app.pipeline import evaluate_analysis, persist_analysis_side_effects
from app.steal_radar import (
    BJ_TZ,
    StealRadarManager,
    _effective_eval_cap,
    beijing_day,
    build_steal_tg_html,
    validate_steal_model_output,
)
from app.wecom import WeComClient

try:
    from tests import test_phase48 as p48
except Exception:  # unittest discover puts tests/ on sys.path
    import test_phase48 as p48  # type: ignore

T0 = 1_800_000_000
OWNER = 42
SOURCE_URL = "https://new.xianbao.fun/haodan/900670001.html"
HINT = "⚠️ <i>模型评分与大漏标志矛盾，已降级仅私聊复核。</i>"


def _tempdir(case: unittest.TestCase) -> Path:
    path = Path(tempfile.mkdtemp(prefix="deal-monitor-p67-"))
    case.addCleanup(lambda: shutil.rmtree(path, True))
    return path


def _milk_analysis_data(
    price: float = 4.4,
    *,
    brand: str = "伊利",
    series: str = "纯牛奶",
    spec_missing: bool = False,
) -> dict:
    price_text = f"{price:g}"
    data = {
        "is_target_deal": True,
        "category": "乳品-常规纯牛奶",
        "brand": brand,
        "series_or_product": series,
        "brand_tier": "head",
        "platform": "京东",
        "price_scope": "order_total",
        "price_already_after_rebate": False,
        "final_cash_price": float(price),
        "rebate_scope": "none",
        "rebate_cash_value": 0,
        "rebate_points_text": None,
        "rebate_desc": "",
        "unit_spec_value": None if spec_missing else 1,
        "unit_spec_unit": None if spec_missing else "L",
        "packs_per_item": 1,
        "buy_quantity": 1,
        "tissue_layers": None,
        "tissue_size": None,
        "is_genuine_import": False,
        "import_origin_evidence": None,
        "evidence_quotes": [f"{price_text}元"],
        "uncertainties": [],
        "parse_confidence": "high",
        "region_restriction": None,
        "how_to_buy": "下单1件",
        "risk_flags": [],
    }
    return data


def _milk_analysis(price: float = 4.4, **overrides) -> LLMAnalysis:
    data = _milk_analysis_data(price)
    data.update(overrides)
    return LLMAnalysis.model_validate(data)


def _milk_deal(price: float = 4.4, *, brand: str = "伊利", spec_missing: bool = False) -> RawDeal:
    price_text = f"{price:g}"
    title = (
        f"{brand} 纯牛奶 好价 {price_text}元"
        if spec_missing
        else f"{brand} 纯牛奶 1L {price_text}元"
    )
    summary = f"实付{price_text}元 下单1件"
    payload = {
        "title": title,
        "summary": summary,
        "content": summary,
        "category_raw": "好单线报-食品",
        "price_raw": price_text,
        "url": SOURCE_URL,
        "source": "xianbao_haodan",
    }
    return RawDeal(
        source="xianbao_haodan",
        title=title,
        summary=summary,
        content=summary,
        category_raw="好单线报-食品",
        price_raw=price_text,
        history_low="",
        url=SOURCE_URL,
        raw_payload=json.dumps(payload, ensure_ascii=False),
    )


def _rules(
    ratio: float | None = 0.45,
    *,
    baseline: float | None = 10.0,
    **extra,
) -> RuleSet:
    data: dict = {}
    if ratio is not None:
        data["relative_anomaly_ratio"] = ratio
    if baseline is not None:
        data["cold_start_baselines"] = {"乳品-常规纯牛奶": baseline}
    data.update(extra)
    return RuleSet.from_dict(data)


def _counts(db: str) -> dict[str, int]:
    out: dict[str, int] = {}
    with closing(connect(db)) as conn:
        for table in (
            "price_history",
            "price_memory_observations",
            "product_price_memory",
            "notify_queue",
            "card_snapshots",
        ):
            out[table] = int(
                conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
            )
    return out


def _insert_history_rows(db: str, *, calc, brand: str, effective: float, days: int = 3) -> None:
    with closing(connect(db)) as conn:
        for i in range(days):
            conn.execute(
                """
                INSERT INTO price_history (
                    source, category, brand, product_key, brand_tier,
                    cash_unit_price, effective_unit_price, standard_unit_label,
                    is_deleted, created_at
                ) VALUES (?, ?, ?, ?, 'head', ?, ?, ?, 0, ?)
                """,
                (
                    "synthetic",
                    calc.category,
                    brand,
                    calc.product_key,
                    float(effective),
                    float(effective),
                    calc.standard_unit_label,
                    T0 - (i + 1) * 86400,
                ),
            )


def _settings(tmp: Path, db: str, **overrides) -> Settings:
    data = dict(
        dry_run=False,
        webhook_token="phase67-token",
        db_path=db,
        log_dir=str(tmp / "logs"),
        rules_path=str(DEFAULT_RULES_EXAMPLE),
        tg_bot_token="123456:FAKE-TOKEN",
        tg_allowed_chat_id=OWNER,
        tg_broadcast_chat_ids=(),
        deepseek_model="fake",
        daily_llm_cap=600,
        enable_photo_cards=False,
        enable_monthly_report=False,
        deepseek_api_key="fake-key",
        wecom_corp_id="",
        wecom_agent_id=None,
        wecom_secret="",
        wecom_to_users=(),
    )
    data.update(overrides)
    return Settings(**data)


class RelativeAnomalyEvaluationTests(unittest.TestCase):
    def test_default_zero_does_not_intercept(self):
        tmp = _tempdir(self)
        db = str(tmp / "default.db")
        init_db(db)
        rules = _rules(None, baseline=10.0)
        self.assertEqual(rules.relative_anomaly_ratio, 0.0)
        out = asyncio.run(evaluate_analysis(
            db_path=db,
            deal=_milk_deal(4.4),
            analysis=_milk_analysis(4.4),
            now=T0,
            dry_run=False,
            chat_id=OWNER,
            rules=rules,
            persist=True,
        ))
        self.assertEqual(out.decision, DECISION_ANALYZED)
        self.assertFalse(out.relative_anomaly)
        self.assertNotIn("relative_anomaly_below_ref", out.reason)
        counts = _counts(db)
        self.assertEqual(counts["price_history"], 1)
        self.assertEqual(counts["price_memory_observations"], 1)

    def test_mature_layer1_median_blocks_and_threshold_passes(self):
        tmp = _tempdir(self)
        db = str(tmp / "layer1.db")
        init_db(db)
        rules = _rules(0.45, baseline=10.0)
        analysis = _milk_analysis(4.4)
        deal = _milk_deal(4.4)
        calc = compute_price(analysis, title=deal.title, summary=deal.summary)
        _insert_history_rows(db, calc=calc, brand="伊利", effective=10.0, days=3)
        out = asyncio.run(evaluate_analysis(
            db_path=db,
            deal=deal,
            analysis=analysis,
            now=T0,
            dry_run=False,
            chat_id=OWNER,
            rules=rules,
            persist=True,
        ))
        self.assertEqual(out.decision, DECISION_DROPPED_UNPRICEABLE)
        self.assertTrue(out.relative_anomaly)
        self.assertIn(
            "relative_anomaly_below_ref:eff=4.4000<ref=10.0000*0.45", out.reason
        )
        self.assertIsNotNone(out.notification)
        self.assertTrue(out.notification.below_lower_bound)
        snap = out.notification.snapshot_data
        self.assertEqual(snap["card_kind"], "below_lower_bound")
        self.assertEqual(snap["tier"], "below_lower_bound")
        self.assertEqual(snap["can_oneclick_buy"], 0)
        self.assertIsNone(snap["buy_url"])
        self.assertIsNone(snap["price_history_id"])
        self.assertAlmostEqual(snap["partial_unit_price"], 4.4)
        for key in (
            "cash_total_cents", "rebate_cash_cents", "effective_total_cents",
            "cash_unit_price", "effective_unit_price", "total_standard_units",
        ):
            self.assertIsNone(snap[key], key)
        counts = _counts(db)
        self.assertEqual(counts["price_history"], 3)
        self.assertEqual(counts["price_memory_observations"], 0)
        self.assertEqual(counts["product_price_memory"], 0)

        ok = asyncio.run(evaluate_analysis(
            db_path=db,
            deal=_milk_deal(4.6),
            analysis=_milk_analysis(4.6),
            now=T0,
            dry_run=False,
            chat_id=OWNER,
            rules=rules,
            persist=True,
        ))
        self.assertEqual(ok.decision, DECISION_ANALYZED)
        self.assertFalse(ok.relative_anomaly)
        self.assertIsNotNone(ok.notification)
        counts = _counts(db)
        self.assertEqual(counts["price_history"], 4)
        self.assertEqual(counts["price_memory_observations"], 1)

    def test_mature_layer2_cohort_median_blocks_and_threshold_passes(self):
        tmp = _tempdir(self)
        db = str(tmp / "layer2.db")
        init_db(db)
        rules = _rules(0.45, baseline=10.0)
        analysis = _milk_analysis(4.4)
        deal = _milk_deal(4.4)
        calc = compute_price(analysis, title=deal.title, summary=deal.summary)
        _insert_history_rows(db, calc=calc, brand="蒙牛", effective=10.0, days=3)
        out = asyncio.run(evaluate_analysis(
            db_path=db,
            deal=deal,
            analysis=analysis,
            now=T0,
            dry_run=False,
            chat_id=OWNER,
            rules=rules,
            persist=True,
        ))
        self.assertTrue(out.relative_anomaly)
        self.assertEqual(out.benchmark.local_days, 0)
        self.assertGreaterEqual(out.benchmark.cohort_days, 3)
        self.assertEqual(out.decision, DECISION_DROPPED_UNPRICEABLE)
        counts = _counts(db)
        self.assertEqual(counts["price_history"], 3)
        self.assertEqual(counts["price_memory_observations"], 0)

        ok = asyncio.run(evaluate_analysis(
            db_path=db,
            deal=_milk_deal(4.6),
            analysis=_milk_analysis(4.6),
            now=T0,
            dry_run=False,
            chat_id=OWNER,
            rules=rules,
            persist=True,
        ))
        self.assertEqual(ok.decision, DECISION_ANALYZED)
        self.assertFalse(ok.relative_anomaly)
        counts = _counts(db)
        self.assertEqual(counts["price_history"], 4)
        self.assertEqual(counts["price_memory_observations"], 1)

    def test_cold_start_baseline_blocks_and_threshold_passes(self):
        tmp = _tempdir(self)
        db = str(tmp / "cold.db")
        init_db(db)
        rules = _rules(0.45, baseline=10.0)
        out = asyncio.run(evaluate_analysis(
            db_path=db,
            deal=_milk_deal(4.4),
            analysis=_milk_analysis(4.4),
            now=T0,
            dry_run=False,
            chat_id=OWNER,
            rules=rules,
            persist=True,
        ))
        self.assertTrue(out.relative_anomaly)
        self.assertTrue(out.benchmark.cold_start)
        self.assertEqual(out.decision, DECISION_DROPPED_UNPRICEABLE)
        self.assertEqual(_counts(db)["price_history"], 0)
        self.assertEqual(_counts(db)["price_memory_observations"], 0)

        ok = asyncio.run(evaluate_analysis(
            db_path=db,
            deal=_milk_deal(4.6),
            analysis=_milk_analysis(4.6),
            now=T0,
            dry_run=False,
            chat_id=OWNER,
            rules=rules,
            persist=True,
        ))
        self.assertEqual(ok.decision, DECISION_ANALYZED)
        counts = _counts(db)
        self.assertEqual(counts["price_history"], 1)
        self.assertEqual(counts["price_memory_observations"], 1)

    def test_dry_run_muted_and_deferred_paths_write_no_dirty_data(self):
        tmp = _tempdir(self)
        rules = _rules(0.45, baseline=10.0)
        analysis = _milk_analysis(4.4)
        deal = _milk_deal(4.4)

        # dry_run -> notification suppressed, still zero writes.
        db_dry = str(tmp / "dry.db")
        init_db(db_dry)
        out_dry = asyncio.run(evaluate_analysis(
            db_path=db_dry,
            deal=deal,
            analysis=analysis,
            now=T0,
            dry_run=True,
            chat_id=OWNER,
            rules=rules,
            persist=True,
        ))
        self.assertTrue(out_dry.relative_anomaly)
        self.assertIsNone(out_dry.notification)
        self.assertIn("below_lower_bound_not_queued:dry_run", out_dry.reason)
        self.assertEqual(_counts(db_dry)["price_history"], 0)
        self.assertEqual(_counts(db_dry)["price_memory_observations"], 0)
        persist_analysis_side_effects(
            db_dry, deal=deal, analysis=analysis, outcome=out_dry, now=T0,
            rules=rules, custom_categories={},
        )
        self.assertEqual(_counts(db_dry)["price_history"], 0)
        self.assertEqual(_counts(db_dry)["price_memory_observations"], 0)

        # muted category -> notification suppressed, still zero writes.
        db_muted = str(tmp / "muted.db")
        init_db(db_muted)
        set_category_state(
            db_muted, "乳品-常规纯牛奶", "muted", T0 + 86400, T0,
        )
        out_muted = asyncio.run(evaluate_analysis(
            db_path=db_muted,
            deal=deal,
            analysis=analysis,
            now=T0,
            dry_run=False,
            chat_id=OWNER,
            rules=rules,
            persist=True,
        ))
        self.assertTrue(out_muted.relative_anomaly)
        self.assertIsNone(out_muted.notification)
        self.assertIn("below_lower_bound_not_queued:category_muted", out_muted.reason)
        self.assertEqual(_counts(db_muted)["price_history"], 0)
        self.assertEqual(_counts(db_muted)["price_memory_observations"], 0)

        # Deferred path: evaluate(persist=False) + persist_analysis_side_effects.
        db_def = str(tmp / "deferred.db")
        init_db(db_def)
        out_def = asyncio.run(evaluate_analysis(
            db_path=db_def,
            deal=deal,
            analysis=analysis,
            now=T0,
            dry_run=False,
            chat_id=OWNER,
            rules=rules,
            persist=False,
        ))
        self.assertTrue(out_def.relative_anomaly)
        self.assertIsNotNone(out_def.notification)
        self.assertEqual(_counts(db_def)["price_history"], 0)
        self.assertEqual(_counts(db_def)["price_memory_observations"], 0)
        persist_analysis_side_effects(
            db_def, deal=deal, analysis=analysis, outcome=out_def, now=T0,
            rules=rules, custom_categories={},
        )
        self.assertEqual(_counts(db_def)["price_history"], 0)
        self.assertEqual(_counts(db_def)["price_memory_observations"], 0)

    def test_normal_missing_spec_price_memory_still_writes(self):
        tmp = _tempdir(self)
        db = str(tmp / "missing_spec.db")
        init_db(db)
        rules = _rules(0.45, baseline=10.0)
        analysis = _milk_analysis(12.0, unit_spec_value=None, unit_spec_unit=None)
        deal = _milk_deal(12.0, spec_missing=True)
        out = asyncio.run(evaluate_analysis(
            db_path=db,
            deal=deal,
            analysis=analysis,
            now=T0,
            dry_run=False,
            chat_id=OWNER,
            rules=rules,
            persist=False,
        ))
        calc = compute_price(analysis, title=deal.title, summary=deal.summary)
        self.assertEqual(calc.invalid_reason, "missing_spec")
        self.assertFalse(out.relative_anomaly)
        persist_analysis_side_effects(
            db, deal=deal, analysis=analysis, outcome=out, now=T0,
            rules=rules, custom_categories={},
        )
        counts = _counts(db)
        self.assertGreaterEqual(counts["price_memory_observations"], 1)
        self.assertEqual(counts["price_history"], 0)


class DeferredRelativeAnomalyFlowTests(unittest.IsolatedAsyncioTestCase):
    async def test_process_pending_event_blocks_public_broadcast_and_wecom(self):
        tmp = _tempdir(self)
        db = str(tmp / "flow.db")
        init_db(db)
        rules = _rules(
            0.45,
            baseline=10.0,
            below_lower_bound_broadcast=True,
            below_lower_bound_daily_public_cap=5,
        )
        meta = {"present_keys": {"relative_anomaly_ratio", "below_lower_bound_broadcast"}}
        snap = main._make_rules_snapshot(
            rules, rules_used="synthetic", rules_warning=None, meta=meta,
            warnings=[], source="synthetic",
        )
        settings = _settings(
            tmp,
            db,
            tg_broadcast_chat_ids=(-1001,),
            enable_photo_cards=True,
            wecom_corp_id="corp-synth-a1",
            wecom_agent_id=1,
            wecom_secret="secret-synth-a1",
            wecom_to_users=("user-synth",),
        )

        class FakeDeepSeek:
            configured = True
            model = "fake"

            async def analyze(self, deal, quota_check=None):
                if quota_check:
                    quota_check()
                return _milk_analysis(4.4)

        class FakeMediaFetcher:
            async def fetch_for_card(self, url, budget=None):
                return SimpleNamespace(
                    ref=SimpleNamespace(source="smzdm"),
                    buy_steps=[],
                    detail_image=None,
                    product_image=None,
                    detail_image_url=None,
                    main_image_url="https://img.synthetic.invalid/a.jpg",
                    buy_url="https://u.jd.com/synthetic-buy",
                )

        fake_wecom = SimpleNamespace(binding="v1:synthetic")
        app_obj = SimpleNamespace(state=SimpleNamespace(
            settings=settings,
            deepseek=FakeDeepSeek(),
            media_fetcher=FakeMediaFetcher(),
            xianbao_client=None,
            xianbao_public=None,
            dispatcher=None,
            bot=None,
            wecom_client=fake_wecom,
            rules=rules,
            rules_snapshot=snap,
            event_rules_snapshots={},
            radar_manager=None,
        ))
        real_now = int(time.time())
        eid = insert_event(
            db,
            deal=_milk_deal(4.4),
            decision=DECISION_PENDING,
            reason="pending_llm;prefilter:none",
            now=real_now,
        )
        await main._process_pending_event(app_obj, int(eid), rules_snapshot=snap)
        with closing(connect(db)) as conn:
            ev = dict(conn.execute("SELECT * FROM event_log WHERE id = ?", (eid,)).fetchone())
            rows = [dict(r) for r in conn.execute("SELECT * FROM notify_queue ORDER BY id")]
            snap_row = dict(conn.execute(
                "SELECT * FROM card_snapshots WHERE card_id = ?", (str(eid),)
            ).fetchone())
            ph_count = conn.execute("SELECT COUNT(*) FROM price_history").fetchone()[0]
            obs_count = conn.execute(
                "SELECT COUNT(*) FROM price_memory_observations"
            ).fetchone()[0]
            mem_count = conn.execute(
                "SELECT COUNT(*) FROM product_price_memory"
            ).fetchone()[0]
        self.assertEqual(ev["decision"], DECISION_DROPPED_UNPRICEABLE)
        self.assertIn("relative_anomaly_below_ref:", ev["reason"])
        self.assertEqual(ev["processing_status"], "done")
        self.assertEqual([(r["kind"], r["chat_id"]) for r in rows], [("spec_warning", OWNER)])
        self.assertFalse(any(str(r["kind"]).startswith("broadcast:") for r in rows))
        self.assertFalse(any(str(r["kind"]).startswith("wecom:") for r in rows))
        self.assertEqual(snap_row["card_kind"], "below_lower_bound")
        self.assertEqual(snap_row["can_oneclick_buy"], 0)
        self.assertIsNone(snap_row["buy_url"])
        self.assertIsNone(snap_row["effective_unit_price"])
        self.assertIsNone(snap_row["cash_total_cents"])
        self.assertEqual(ph_count, 0)
        self.assertEqual(obs_count, 0)
        self.assertEqual(mem_count, 0)


# ---------------------------------------------------------------------------
# Steal radar scored hardening
# ---------------------------------------------------------------------------
def _radar_candidate(
    index: int,
    *,
    brand: str = "合成牌",
    item: str = "合成清洁液",
    cat: str = "合成清洁",
    price: str = "27",
) -> dict:
    title = f"{brand} {item} 500ml 实付{price}元 下单1件"
    snippet = f"实付{price}元 下单1件"
    return {
        "identity": f"synth:{index}",
        "url": f"https://new.xianbao.fun/haodan/{900670000 + index}.html",
        "title": title,
        "original_title": title,
        "snippet": snippet,
        "original_snippet": snippet,
        "content": snippet,
        "summary": snippet,
        "source": "xianbao_haodan",
        "category_raw": "合成线报",
        "price_raw": price,
        "history_low": "",
        "published_text": "刚刚",
    }


def _radar_raw(
    *,
    brand: str = "合成牌",
    item: str = "合成清洁液",
    cat: str = "合成清洁",
    price: str = "27",
    score: int = 8,
    is_mega: bool = True,
) -> dict:
    return {
        "is_mega_deal": is_mega,
        "score": score,
        "deal_type": "brand_steal",
        "confidence": "high",
        "brand": brand,
        "item_name": item,
        "category_tag": cat,
        "price_highlight": f"{price}元",
        "why_worth": f"{price}元好价",
        "how_to_buy": "下单1件",
    }


class _FakeDeepSeek:
    configured = True
    model = "fake"

    def __init__(self) -> None:
        self.raw: dict = {}
        self.before_quota = None

    async def complete_json(self, messages, *, quota_check=None):
        if callable(self.before_quota):
            self.before_quota()
        if quota_check is not None:
            allowed, used, cap, first = quota_check()
            if not allowed:
                raise LLMCapExceeded(used, cap, first)
        return copy.deepcopy(self.raw)


class _FakeXB:
    async def status_summary_classified(self, ids, **kwargs):
        return {str(i): {"state": "alive"} for i in ids}


def _radar_settings(**overrides) -> SimpleNamespace:
    data = dict(
        dry_run=False,
        tg_enabled=True,
        tg_allowed_chat_id=OWNER,
        tg_broadcast_chat_ids=(),
        daily_llm_cap=600,
        wecom_configured=False,
        wecom_partially_configured=False,
        wecom_corp_id="",
        wecom_agent_id=None,
        wecom_secret="",
        wecom_to_users=(),
        wecom_proxy_url="",
        wecom_proxy_custom=False,
    )
    data.update(overrides)
    return SimpleNamespace(**data)


def _make_manager(
    case: unittest.TestCase,
    db: str,
    *,
    now_ts: int,
    radar_overrides: dict | None,
    deep: _FakeDeepSeek | None = None,
    settings: SimpleNamespace | None = None,
    wecom_client=None,
) -> tuple[StealRadarManager, _FakeDeepSeek, dict, object]:
    radar = {
        "enabled": True,
        "webhook_enabled": True,
        "mode": "scored",
        "poll_interval_seconds": 180,
        "rank_limit": 20,
        "daily_eval_cap": 1000,
        "daily_push_cap": 100,
        "broadcast_tg": False,
        "broadcast_wecom": False,
        "exclude_keywords": [],
        "score_min": 8,
        "score_hourly_cap": 10,
        "score8_interval_minutes": 15,
        "score8_category_hourly_cap": 2,
        "bypass_trigger_sources": ["xianbao_haodan"],
    }
    radar.update(radar_overrides or {})
    rules = RuleSet.from_dict({"steal_radar": radar})
    snap = main._make_rules_snapshot(
        rules, rules_used="synthetic", rules_warning=None, meta={},
        warnings=[], source="synthetic",
    )
    deep = deep or _FakeDeepSeek()
    now = {"t": int(now_ts)}
    mgr = StealRadarManager(
        db_path=db,
        settings=settings or _radar_settings(),
        snapshot_getter=lambda: snap,
        deepseek=deep,
        xianbao_public=_FakeXB(),
        wecom_client=wecom_client,
        dispatcher=None,
        enable_patrol=False,
        clock=lambda: now["t"],
    )
    mgr._accepting = True
    mgr._generation = 1
    return mgr, deep, now, snap


async def _eval_radar(
    mgr: StealRadarManager,
    deep: _FakeDeepSeek,
    now: dict,
    index: int,
    *,
    brand: str = "合成牌",
    item: str = "合成清洁液",
    cat: str = "合成清洁",
    price: str = "27",
    score: int = 8,
    is_mega: bool = True,
    signal_text: str = "",
) -> dict:
    deep.raw = _radar_raw(
        brand=brand, item=item, cat=cat, price=price, score=score, is_mega=is_mega
    )
    cand = _radar_candidate(index, brand=brand, item=item, cat=cat, price=price)
    if signal_text:
        for key in ("title", "original_title", "snippet", "original_snippet", "content", "summary"):
            cand[key] = f"{cand[key]} {signal_text}"
    cand["published_at"] = now["t"] - 60
    cand["received_at"] = now["t"]
    cand["deadline"] = now["t"] + 7200
    cand["origin"] = "poll"
    return await mgr._evaluate_candidate(
        cand, snapshot=mgr._snapshot(), generation=mgr._generation
    )


def _set_eval_count(db: str, now_ts: int, count: int) -> None:
    with closing(connect(db)) as conn:
        conn.execute(
            """
            INSERT INTO alert_dedup (dedup_key, last_unit_price, last_pushed_at)
            VALUES (?, ?, ?)
            ON CONFLICT(dedup_key) DO UPDATE SET
                last_unit_price = excluded.last_unit_price,
                last_pushed_at = excluded.last_pushed_at
            """,
            (f"steal_eval:{beijing_day(now_ts)}", float(count), now_ts - 10),
        )


def _beijing_ts(hour: int) -> int:
    return int(datetime(2027, 1, 15, hour, 0, tzinfo=BJ_TZ).timestamp())


class TimeBucketQuotaTests(unittest.IsolatedAsyncioTestCase):
    def test_effective_eval_cap_buckets_and_switches(self):
        base = {"mode": "scored", "daily_eval_cap": 100, "time_bucket_quota": True}
        for hour, expected in (
            (0, 15), (3, 15), (8, 15),
            (9, 50), (12, 50), (16, 50),
            (17, 100), (20, 100), (23, 100),
        ):
            with self.subTest(hour=hour):
                self.assertEqual(_effective_eval_cap(base, _beijing_ts(hour)), expected)
        off = dict(base, time_bucket_quota=False)
        strict = dict(base, mode="strict")
        for hour in (3, 12, 20):
            self.assertEqual(_effective_eval_cap(off, _beijing_ts(hour)), 100)
            self.assertEqual(_effective_eval_cap(strict, _beijing_ts(hour)), 100)
        self.assertEqual(
            _effective_eval_cap(dict(base, daily_eval_cap=0), _beijing_ts(3)), 0
        )

    async def test_morning_effective_cap_skips_with_time_bucket_reason(self):
        tmp = _tempdir(self)
        db = str(tmp / "bucket.db")
        init_db(db)
        now_ts = _beijing_ts(3)
        write_steal_baseline(
            db, act="yixiaoshi", now=now_ts - 60, cutoff_at=now_ts - 3600,
            rank_limit=20, update_cutoff=True,
        )
        _set_eval_count(db, now_ts, 15)
        mgr, deep, now, _snap = _make_manager(
            self, db, now_ts=now_ts,
            radar_overrides={
                "daily_eval_cap": 100, "time_bucket_quota": True,
                "score8_interval_minutes": 0, "score8_category_hourly_cap": 20,
            },
        )
        res = await _eval_radar(mgr, deep, now, 1)
        self.assertEqual(res, {"ok": False, "reason": "quota_time_bucket_cap"})
        self.assertEqual(mgr._skips["quota_time_bucket_cap"], 1)

    async def test_disabled_or_strict_keeps_daily_cap_and_reason(self):
        for label, overrides in (
            ("off", {"daily_eval_cap": 100, "time_bucket_quota": False}),
            ("strict", {"mode": "strict", "daily_eval_cap": 100, "time_bucket_quota": True}),
        ):
            with self.subTest(label=label):
                tmp = _tempdir(self)
                db = str(tmp / f"{label}.db")
                init_db(db)
                now_ts = _beijing_ts(3)
                write_steal_baseline(
                    db, act="yixiaoshi", now=now_ts - 60, cutoff_at=now_ts - 3600,
                    rank_limit=20, update_cutoff=True,
                )
                _set_eval_count(db, now_ts, 100)
                mgr, deep, now, _snap = _make_manager(
                    self, db, now_ts=now_ts, radar_overrides=overrides,
                )
                res = await _eval_radar(mgr, deep, now, 1, signal_text="大漏")
                self.assertEqual(res, {"ok": False, "reason": "quota_eval_cap"})

    async def test_quota_closure_threshold_race_maps_to_time_bucket_reason(self):
        tmp = _tempdir(self)
        db = str(tmp / "race.db")
        init_db(db)
        now_ts = _beijing_ts(3)
        write_steal_baseline(
            db, act="yixiaoshi", now=now_ts - 60, cutoff_at=now_ts - 3600,
            rank_limit=20, update_cutoff=True,
        )
        _set_eval_count(db, now_ts, 14)
        mgr, deep, now, _snap = _make_manager(
            self, db, now_ts=now_ts,
            radar_overrides={
                "daily_eval_cap": 100, "time_bucket_quota": True,
                "score8_interval_minutes": 0, "score8_category_hourly_cap": 20,
            },
        )
        deep.before_quota = lambda: _set_eval_count(db, now_ts, 15)
        res = await _eval_radar(mgr, deep, now, 1)
        self.assertEqual(res, {"ok": False, "reason": "quota_time_bucket_cap"})


class ScoreContradictionTests(unittest.IsolatedAsyncioTestCase):
    def test_validation_flag_and_tg_hint(self):
        cand = _radar_candidate(1)
        alert, why = validate_steal_model_output(
            _radar_raw(score=9, is_mega=False), cand, scored=True, score_min=8
        )
        self.assertEqual(why, "ok")
        self.assertTrue(alert.get("score_contradiction") is True)
        html = build_steal_tg_html(
            {**alert, "source_label": "合成来源", "published_text": "刚刚"},
            cand, source_url=cand["url"],
        )
        self.assertIn(HINT, html)

        for raw, label in (
            (_radar_raw(score=9, is_mega=True), "mega_true"),
            (_radar_raw(score=8, is_mega=True), "score_8"),
        ):
            with self.subTest(label=label):
                other, why2 = validate_steal_model_output(
                    raw, cand, scored=True, score_min=8
                )
                self.assertEqual(why2, "ok")
                self.assertFalse(other.get("score_contradiction", False))
        strict_alert, strict_why = validate_steal_model_output(
            _radar_raw(score=10, is_mega=True), cand
        )
        self.assertEqual(strict_why, "ok")
        self.assertNotIn("score_contradiction", strict_alert)
        self.assertNotIn(
            HINT,
            build_steal_tg_html(strict_alert, cand, source_url=cand["url"]),
        )

    async def test_contradiction_skips_broadcast_and_wecom_but_keeps_private(self):
        def _env(label: str):
            tmp = _tempdir(self)
            db = str(tmp / f"{label}.db")
            init_db(db)
            now_ts = T0
            write_steal_baseline(
                db, act="yixiaoshi", now=now_ts - 60, cutoff_at=now_ts - 3600,
                rank_limit=20, update_cutoff=True,
            )
            settings = _radar_settings(
                tg_broadcast_chat_ids=(-1001,),
                wecom_configured=True,
                wecom_corp_id="corp-synth-a1",
                wecom_agent_id=1,
                wecom_secret="secret-synth-a1",
                wecom_to_users=("user-synth",),
                wecom_proxy_url="https://qyapi.weixin.qq.com",
            )
            mgr, deep, now, snap = _make_manager(
                self, db, now_ts=now_ts,
                radar_overrides={
                    "broadcast_tg": True,
                    "broadcast_wecom": True,
                    "score8_interval_minutes": 0,
                    "score8_category_hourly_cap": 20,
                },
                settings=settings,
                wecom_client=SimpleNamespace(binding="v1:synthetic"),
            )
            return db, mgr, deep, now

        # Control: mega flag true allows public children (fixture really produces them).
        db_ctrl, mgr_ctrl, deep_ctrl, now_ctrl = _env("control")
        ok_ctrl = await _eval_radar(
            mgr_ctrl, deep_ctrl, now_ctrl, 1, score=9, is_mega=True
        )
        self.assertTrue(ok_ctrl["ok"], ok_ctrl)
        with closing(connect(db_ctrl)) as conn:
            ctrl_kinds = [r[0] for r in conn.execute(
                "SELECT kind FROM notify_queue ORDER BY id"
            ).fetchall()]
        self.assertIn("broadcast:steal_alert", ctrl_kinds)
        self.assertIn("wecom:steal_alert", ctrl_kinds)

        # Contradiction: only the private TG steal_alert is enqueued.
        db, mgr, deep, now = _env("contradiction")
        ok = await _eval_radar(mgr, deep, now, 1, score=9, is_mega=False)
        self.assertTrue(ok["ok"], ok)
        with closing(connect(db)) as conn:
            rows = [dict(r) for r in conn.execute(
                "SELECT kind, chat_id, html_text, source FROM notify_queue ORDER BY id"
            ).fetchall()]
        self.assertEqual([(r["kind"], r["chat_id"]) for r in rows], [("steal_alert", OWNER)])
        self.assertIn(HINT, rows[0]["html_text"])
        meta = json.loads(rows[0]["source"])
        self.assertEqual(meta["score"], 9)
        self.assertEqual(meta["category_tag"], "合成清洁")
        self.assertEqual(meta["scored_item_key"], "合成牌|合成清洁液")


class WarmScoredHistoryTests(unittest.IsolatedAsyncioTestCase):
    async def test_startup_warmup_restores_pending_meta_and_blocks_limits(self):
        tmp = _tempdir(self)
        db = str(tmp / "warm.db")
        init_db(db)
        write_steal_baseline(
            db, act="yixiaoshi", now=T0 - 60, cutoff_at=T0 - 3600,
            rank_limit=20, update_cutoff=True,
        )
        mgr1, deep1, now1, _snap1 = _make_manager(
            self, db, now_ts=T0,
            radar_overrides={
                "score8_interval_minutes": 0,
                "score8_category_hourly_cap": 20,
            },
        )
        first = await _eval_radar(
            mgr1, deep1, now1, 1, cat="3C数码", score=8, is_mega=True
        )
        self.assertTrue(first["ok"], first)
        with closing(connect(db)) as conn:
            row = dict(conn.execute(
                "SELECT status, source FROM notify_queue WHERE kind = 'steal_alert' ORDER BY id DESC LIMIT 1"
            ).fetchone())
        self.assertEqual(row["status"], "pending")
        meta = json.loads(row["source"])
        self.assertEqual(meta["score"], 8)
        self.assertEqual(meta["category_tag"], "3C数码")
        self.assertEqual(meta["scored_item_key"], "合成牌|合成清洁液")

        # Read-only helper returns the pending primary row meta.
        metas = list_recent_steal_scored_metas(db, since_ts=T0 - 7200)
        self.assertEqual(len(metas), 1)
        self.assertEqual(json.loads(metas[0][1])["scored_item_key"], "合成牌|合成清洁液")

        # Instance 2 start() warms from SQLite before any in-memory history exists.
        mgr2, deep2, now2, _snap2 = _make_manager(
            self, db, now_ts=T0 + 60,
            radar_overrides={
                "score8_interval_minutes": 0,
                "score8_category_hourly_cap": 1,
            },
        )
        mgr2._accepting = False
        mgr2._workers = []
        mgr2._loop_task = None
        await mgr2.start()
        self.addAsyncCleanup(mgr2.stop)
        self.assertTrue(mgr2._scored_history_warmed)
        self.assertEqual(
            list(mgr2._scored_history),
            [(T0, 8, "3c数码", "合成牌|合成清洁液")],
        )
        self.assertEqual(mgr2._warm_scored_history(T0 + 60), 0)
        self.assertEqual(len(mgr2._scored_history), 1)

        same_item = await _eval_radar(
            mgr2, deep2, now2, 2, cat="合成类B", item="合成清洁液", score=8
        )
        self.assertEqual(
            same_item, {"ok": False, "reason": "score_same_item_cooldown"}
        )
        same_cat = await _eval_radar(
            mgr2, deep2, now2, 3, cat="3C数码", item="合成清洁液B", price="28", score=8
        )
        self.assertEqual(
            same_cat, {"ok": False, "reason": "score8_category_hourly_cap"}
        )

        # Separate instance for the 15-minute score-8 interval limit.
        mgr3, deep3, now3, _snap3 = _make_manager(
            self, db, now_ts=T0 + 120,
            radar_overrides={
                "score8_interval_minutes": 15,
                "score8_category_hourly_cap": 20,
            },
        )
        mgr3._accepting = False
        mgr3._workers = []
        mgr3._loop_task = None
        await mgr3.start()
        self.addAsyncCleanup(mgr3.stop)
        interval = await _eval_radar(
            mgr3, deep3, now3, 4, cat="合成类C", item="合成清洁液C", price="29", score=8
        )
        self.assertEqual(interval, {"ok": False, "reason": "score8_interval"})


# ---------------------------------------------------------------------------
# Config validation, reload protection and version
# ---------------------------------------------------------------------------
class ConfigRelativeAnomalyAndReloadTests(unittest.TestCase):
    def test_strict_types_reject_invalid_ratio_values(self):
        for literal in ("true", "false", ".nan", ".inf", "-.inf", "-0.1", "0.9", '"0.5"'):
            with self.subTest(literal=literal):
                text = f'version: "2"\nrelative_anomaly_ratio: {literal}\n'
                with self.assertRaises(ValueError):
                    parse_rules_text(text, strict_types=True)
        for literal, expected in (("0.0", 0.0), ("0", 0.0), ("0.45", 0.45), ("0.8", 0.8)):
            with self.subTest(valid=literal):
                rules, meta = parse_rules_text(
                    f'version: "2"\nrelative_anomaly_ratio: {literal}\n',
                    strict_types=True,
                )
                self.assertAlmostEqual(rules.relative_anomaly_ratio, expected)
                self.assertEqual(rules.relative_anomaly_warnings, [])
                summary = summarize_rules(rules)
                self.assertAlmostEqual(summary["relative_anomaly_ratio"], expected)
                self.assertEqual(summary["warnings_total"], 0)

    def test_lenient_parse_clamps_and_warns_then_summary_exposes(self):
        cases = (
            ("true", 0.0, True),
            (".nan", 0.0, True),
            (".inf", 0.0, True),
            ('"bad"', 0.0, True),
            ("-0.1", 0.0, True),
            ("0.9", 0.8, True),
            ("0.45", 0.45, False),
            ("0.0", 0.0, False),
        )
        for literal, expected, expect_warn in cases:
            with self.subTest(literal=literal):
                rules, _meta = parse_rules_text(
                    f'version: "2"\nrelative_anomaly_ratio: {literal}\n'
                )
                self.assertAlmostEqual(rules.relative_anomaly_ratio, expected)
                self.assertEqual(bool(rules.relative_anomaly_warnings), expect_warn)
                summary = summarize_rules(rules)
                self.assertAlmostEqual(summary["relative_anomaly_ratio"], expected)
                self.assertEqual(
                    summary["warnings_total"], len(rules.relative_anomaly_warnings)
                )
        missing, _ = parse_rules_text('version: "2"\n')
        self.assertEqual(missing.relative_anomaly_ratio, 0.0)
        self.assertEqual(missing.relative_anomaly_warnings, [])
        self.assertAlmostEqual(summarize_rules(missing)["relative_anomaly_ratio"], 0.0)

    def test_steal_time_bucket_quota_default_and_parse(self):
        default = RuleSet.from_dict({})
        self.assertIs(default.steal_radar["time_bucket_quota"], False)
        enabled, _meta = parse_rules_text(
            'version: "2"\nsteal_radar:\n  enabled: true\n  time_bucket_quota: true\n',
            strict_types=True,
        )
        self.assertIs(enabled.steal_radar["time_bucket_quota"], True)
        self.assertEqual(enabled.steal_radar_warnings, [])

    def test_reload_transition_protects_non_default_ratio_and_publishes(self):
        settings = SimpleNamespace(dairy_import_only=None)
        old_rules = RuleSet.from_dict({"relative_anomaly_ratio": 0.45})
        old_meta = {"present_keys": {"relative_anomaly_ratio"}}
        old_snap = main._make_rules_snapshot(
            old_rules, rules_used="synthetic", rules_warning=None,
            meta=old_meta, warnings=[], source="synthetic",
        )
        self.assertEqual(old_snap.relative_anomaly_ratio, 0.45)
        missing_rules = RuleSet.from_dict({})
        missing_meta = {"present_keys": set()}
        with self.assertRaises(ValueError):
            main._validate_reload_transition(
                old_snap, old_meta, missing_rules, missing_meta, settings
            )
        explicit_zero_rules = RuleSet.from_dict({"relative_anomaly_ratio": 0.0})
        explicit_zero_meta = {"present_keys": {"relative_anomaly_ratio"}}
        main._validate_reload_transition(
            old_snap, old_meta, explicit_zero_rules, explicit_zero_meta, settings
        )

        # First-time 0.0 -> 0.45 enable is allowed and published to app.state.
        first_old_rules = RuleSet.from_dict({})
        first_old_meta = {"present_keys": set()}
        first_old_snap = main._make_rules_snapshot(
            first_old_rules, rules_used="synthetic", rules_warning=None,
            meta=first_old_meta, warnings=[], source="synthetic",
        )
        new_rules = RuleSet.from_dict({"relative_anomaly_ratio": 0.45})
        new_meta = {"present_keys": {"relative_anomaly_ratio"}}
        main._validate_reload_transition(
            first_old_snap, first_old_meta, new_rules, new_meta, settings
        )
        new_snap = main._make_rules_snapshot(
            new_rules, rules_used="synthetic", rules_warning=None,
            meta=new_meta, warnings=[], source="synthetic",
        )
        dummy_app = SimpleNamespace(state=SimpleNamespace())
        main._publish_rules_snapshot(dummy_app, new_snap)
        self.assertEqual(dummy_app.state.relative_anomaly_ratio, 0.45)


class WeComCoverTimeoutReasonTests(unittest.IsolatedAsyncioTestCase):
    async def test_upload_timeout_reasons_are_distinguished(self):
        jpeg = p48._jpeg()
        cases = (
            (httpx.ConnectTimeout, "wecom_cover_connect_timeout"),
            (httpx.ReadTimeout, "wecom_cover_read_timeout"),
            (httpx.TimeoutException, "wecom_cover_timeout"),
        )
        for exc_cls, expected in cases:
            with self.subTest(exc=exc_cls.__name__):
                def handler(request, _exc=exc_cls):
                    if request.url.path.endswith("/gettoken"):
                        return httpx.Response(200, json={
                            "errcode": 0,
                            "access_token": "synthetic-token",
                            "expires_in": 7200,
                        })
                    if request.url.path.endswith("/media/uploadimg"):
                        raise _exc("synthetic timeout")
                    return httpx.Response(404)

                client = WeComClient(
                    corp_id="corp-synth-a1",
                    agent_id=1,
                    secret="secret-synth-a1",
                    to_users=("user-synth",),
                    transport=httpx.MockTransport(handler),
                    resolver=lambda _host: ["93.184.216.34"],
                )
                self.addAsyncCleanup(client.aclose)
                out = await client.upload_image(jpeg, timeout=2.0)
                self.assertEqual(out["category"], "ambiguous")
                self.assertEqual(out["reason"], expected)


class VersionTests(unittest.TestCase):
    def test_version(self):
        self.assertEqual(app.__version__, "1.1.36")


if __name__ == "__main__":
    unittest.main()
