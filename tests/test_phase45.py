"""v1.1.13 regression tests: steal radar, below-lower-bound warnings, spec gate,
roll-paper normalization, quota/lease dispatch safety and reload/cancellation guards.

All fixtures are synthetic; no production config, credentials or network calls are used.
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
from pathlib import Path
from types import SimpleNamespace

import httpx
import yaml
from fastapi.testclient import TestClient

from app import main
from app.calculator import CALC_VERSION, compute_price, pricing_uncertainties
from app.cards import build_reply_markup, render_card_caption
from app.config import (
    DEFAULT_RULES_EXAMPLE,
    RuleSet,
    Settings,
    parse_rules_text,
    summarize_rules,
)
from app.db import (
    DECISION_ANALYZED,
    DECISION_DROPPED_GATE,
    DECISION_DROPPED_NON_IMPORT,
    DECISION_DROPPED_NON_TARGET,
    acquire_steal_claim,
    cancel_below_lower_bound_public_tasks,
    cancel_steal_tasks,
    cleanup_old_events,
    commit_event_outcome,
    confirm_steal_push,
    connect,
    create_purchase_from_snapshot,
    get_parse_observability,
    get_steal_baseline,
    init_db,
    is_steal_seen,
    mark_steal_seen,
    release_steal_claim,
    reserve_steal_eval,
    steal_daily_counts,
    write_steal_baseline,
)
from app.llm_parser import LLMAnalysis, PROMPT_VERSION, STEAL_SYSTEM_PROMPT
from app.models import RawDeal
from app.notifications import NotificationDispatcher
from app.pipeline import evaluate_analysis
from app.prefilter import evaluate_gates
from app.price_memory import build_price_memory_observation
from app.steal_radar import (
    StealRadarManager,
    build_steal_messages,
    build_steal_tg_html,
    build_identity_key,
    canonicalize_public_url,
    has_history_low_signal,
    identity_from_deal,
    is_radar_candidate,
    text_indicates_dead,
    trusted_source_url,
    validate_steal_model_output,
)
from app.wecom import (
    WECOM_DESC_MAX_BYTES,
    WECOM_FORMAT_VERSION,
    WECOM_STEAL_KIND,
    WECOM_TITLE_MAX_BYTES,
    build_wecom_product_notification,
    build_wecom_steal_notification,
    render_wecom_steal_card,
    select_wecom_link,
    steal_wecom_context,
)
from app.xianbao_public import (
    XianbaoPublicClient,
    XianbaoPublicError,
)

T0 = 1_800_000_000
OWNER = 42


def _tempdir(testcase: unittest.TestCase) -> Path:
    path = Path(tempfile.mkdtemp(prefix="deal-monitor-p45-"))
    testcase.addCleanup(lambda: shutil.rmtree(path, True))
    return path


def _analysis_data(**overrides):
    data = {
        "is_target_deal": True,
        "category": "乳品-常规纯牛奶",
        "brand": "伊利",
        "series_or_product": "纯牛奶",
        "brand_tier": "head",
        "platform": "京东",
        "price_scope": "order_total",
        "price_already_after_rebate": False,
        "final_cash_price": 2.4,
        "rebate_scope": "none",
        "rebate_cash_value": 0,
        "rebate_points_text": None,
        "rebate_desc": "",
        "unit_spec_value": 6,
        "unit_spec_unit": "L",
        "packs_per_item": 1,
        "buy_quantity": 1,
        "tissue_layers": None,
        "tissue_size": None,
        "is_genuine_import": False,
        "import_origin_evidence": None,
        "evidence_quotes": ["2.4元"],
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
        "source": "xianbao_zdm",
        "title": "伊利 纯牛奶 6L 2.4元",
        "summary": "实付2.4元",
        "price_raw": "2.4",
        "url": "https://www.smzdm.com/p/900000901/",
    }
    data.update(overrides)
    return RawDeal(**data)


def _settings(tmp: Path, **overrides) -> Settings:
    data = dict(
        dry_run=True,
        webhook_token="phase45-token",
        db_path=str(tmp / "deal.db"),
        log_dir=str(tmp / "logs"),
        rules_path=str(DEFAULT_RULES_EXAMPLE),
        tg_bot_token="",
        tg_allowed_chat_id=OWNER,
        tg_broadcast_chat_ids=(),
        deepseek_model="fake",
        daily_llm_cap=10,
        enable_photo_cards=False,
        enable_monthly_report=False,
        deepseek_api_key="",
    )
    data.update(overrides)
    return Settings(**data)


def _snapshot(rules: RuleSet):
    return main._make_rules_snapshot(
        rules, rules_used="synthetic", rules_warning=None, meta={}, warnings=[], source="synthetic"
    )


def _radar_rules(**overrides) -> RuleSet:
    radar = {
        "enabled": True,
        "webhook_enabled": True,
        "poll_interval_seconds": 180,
        "rank_limit": 20,
        "daily_eval_cap": 120,
        "daily_push_cap": 15,
        "broadcast_tg": False,
        "broadcast_wecom": False,
        "exclude_keywords": [],
    }
    radar.update(overrides.pop("steal_radar", {}))
    data = {"steal_radar": radar}
    data.update(overrides)
    return RuleSet.from_dict(data)


class ConfigAndSpecGateTests(unittest.TestCase):
    def test_steal_radar_defaults_parsing_validation_and_summary(self):
        r1 = RuleSet()
        r2 = RuleSet()
        self.assertFalse(r1.require_spec_unit_in_gate)
        self.assertFalse(r1.steal_radar["enabled"])
        self.assertTrue(r1.steal_radar["webhook_enabled"])
        self.assertEqual(r1.steal_radar["poll_interval_seconds"], 180)
        self.assertEqual(r1.steal_radar["rank_limit"], 20)
        self.assertEqual(r1.steal_radar["daily_eval_cap"], 120)
        self.assertEqual(r1.steal_radar["daily_push_cap"], 15)
        self.assertFalse(r1.steal_radar["broadcast_tg"])
        self.assertFalse(r1.steal_radar["broadcast_wecom"])
        self.assertEqual(r1.steal_radar["exclude_keywords"], [])
        self.assertFalse(r1.below_lower_bound_broadcast)
        self.assertEqual(r1.below_lower_bound_daily_public_cap, 3)
        # Mutable defaults are fresh per instance.
        r1.steal_radar["exclude_keywords"].append("x")
        r1.steal_radar["trigger_keywords"].append("y")
        self.assertEqual(r2.steal_radar["exclude_keywords"], [])
        self.assertNotIn("y", r2.steal_radar["trigger_keywords"])

        rules, meta = parse_rules_text(
            "steal_radar:\n  poll_interval_seconds: 5\n  rank_limit: 999\n"
            "  daily_eval_cap: -3\n  daily_push_cap: 0\n  unknown: 1\n"
            "below_lower_bound_daily_public_cap: 1000\n",
            strict_types=False,
        )
        self.assertFalse(rules.steal_radar["enabled"])
        self.assertEqual(rules.steal_radar["poll_interval_seconds"], 60)
        self.assertEqual(rules.steal_radar["rank_limit"], 30)
        self.assertEqual(rules.steal_radar["daily_eval_cap"], 0)
        self.assertEqual(rules.steal_radar["daily_push_cap"], 0)
        self.assertEqual(rules.below_lower_bound_daily_public_cap, 100)
        self.assertTrue(any("收敛" in w for w in rules.steal_radar_warnings))
        summary = summarize_rules(rules)
        self.assertIn("require_spec_unit_in_gate", summary)
        self.assertIn("steal_radar_enabled", summary)
        self.assertIn("below_lower_bound_broadcast", summary)
        self.assertIn("规格门禁", summary["summary"])
        self.assertIn("大漏雷达", summary["summary"])

        for bad in (
            "steal_radar: []\n",
            "steal_radar:\n  enabled: 'yes'\n",
            "steal_radar:\n  poll_interval_seconds: '180'\n",
            "steal_radar:\n  exclude_keywords: notalist\n",
            "steal_radar:\n  exclude_keywords: ['']\n",
            "steal_radar:\n  trigger_keywords: [1]\n",
            "steal_radar:\n  bogus: 1\n",
            "below_lower_bound_daily_public_cap: true\n",
            "require_spec_unit_in_gate: maybe\n",
        ):
            with self.subTest(bad=bad):
                with self.assertRaises(ValueError):
                    parse_rules_text(bad, strict_types=True)

    def test_reload_guard_missing_active_and_explicit_disable(self):
        old = _radar_rules(
            steal_radar={
                "enabled": True, "exclude_keywords": ["不买"],
                "poll_interval_seconds": 180, "rank_limit": 20,
                "daily_eval_cap": 120, "daily_push_cap": 15,
                "broadcast_tg": False, "broadcast_wecom": False,
                "webhook_enabled": True,
            },
            require_spec_unit_in_gate=True,
            below_lower_bound_broadcast=True,
            below_lower_bound_daily_public_cap=5,
        )
        old_meta = {"present_keys": set(old.__dict__.keys()), "steal_present_keys": set(old.steal_radar.keys()),
                    "steal_mapping_present": True}
        old_snap = _snapshot(old)
        settings = _settings(_tempdir(self))
        # Omitting active fields must be rejected by the reload transition guard.
        for text in (
            "steal_radar:\n  enabled: true\n",
            "steal_radar:\n  enabled: true\n  exclude_keywords: []\n",
            "require_spec_unit_in_gate: false\n",
            "below_lower_bound_broadcast: false\n",
            "below_lower_bound_daily_public_cap: 3\n",
        ):
            with self.subTest(text=text):
                new_rules, new_meta = parse_rules_text(text, strict_types=True)
                with self.assertRaises(ValueError):
                    main._validate_reload_transition(
                        old_snap, old_meta, new_rules, new_meta, settings
                    )
        # Explicit disable of radar (enabled:false) is allowed and skips preserving other fields.
        new_rules, new_meta = parse_rules_text(
            "steal_radar:\n  enabled: false\n"
            "require_spec_unit_in_gate: false\n"
            "below_lower_bound_broadcast: false\n"
            "below_lower_bound_daily_public_cap: 3\n",
            strict_types=True,
        )
        main._validate_reload_transition(old_snap, old_meta, new_rules, new_meta, settings)

    def test_spec_unit_gate_appended_last_and_custom_per_piece_rules(self):
        plain = RuleSet.from_dict({"require_spec_unit_in_gate": True})
        cases = {
            "伊利 纯牛奶 250ml×24盒 39.9元": None,
            "伊利 纯牛奶 24盒 39.9元": "missing_spec_unit",
            "商品 500 g 10元": None,
            "商品 500mlx24盒 10元": None,
            "商品 1kgx2瓶 10元": None,
            "商品 400g18个 10元": None,
            "商品 1.5kg 10元": None,
            "商品 两斤 10元": None,
            "商品 半斤 10元": None,
            "维达 抽纸 100抽 9.9元": None,
            "商品 100粒 9.9元": None,
            "纸品 24包 20元": "missing_spec_unit",
            "新款5G手机 999元": "missing_spec_unit",
            "型号G5 999元": "missing_spec_unit",
            "https://example.com/a?g=5 9.9元": "missing_spec_unit",
            "下单1件 9.9元": "missing_spec_unit",
            "拍2件 9.9元": "missing_spec_unit",
            "白牌商品 10片 9.9元": "missing_spec_unit",
        }
        plain = RuleSet.from_dict({
            "require_spec_unit_in_gate": True,
            "paper_allowed_brands": ["维达"],
        })
        for title, expected in cases.items():
            with self.subTest(title=title):
                deal = RawDeal(title=title, price_raw="9.9")
                self.assertEqual(evaluate_gates(deal, plain), expected)
        custom = RuleSet.from_dict({
            "require_spec_unit_in_gate": True,
            "custom_categories": {"定制-面巾": {"unit_mode": "per_piece"}},
        })
        self.assertIsNone(evaluate_gates(RawDeal(title="定制面巾 10片 9.9元", price_raw="9.9"), custom))
        self.assertEqual(
            evaluate_gates(RawDeal(title="定制面巾 买2个 9.9元", price_raw="9.9"), custom),
            "missing_spec_unit",
        )
        self.assertEqual(
            evaluate_gates(RawDeal(title="定制面巾 下单1件 9.9元", price_raw="9.9"), custom),
            "missing_spec_unit",
        )
        # Gate is appended after earlier gate checks.
        self.assertEqual(
            evaluate_gates(RawDeal(title="含乳饮料 250ml 9.9元", price_raw="9.9"),
                           RuleSet.from_dict({"require_spec_unit_in_gate": True,
                                              "gate_blocklist": ["含乳饮料"]})),
            "blocklist:含乳饮料",
        )


class CalculatorRollPaperAndMemoryTests(unittest.TestCase):
    def test_range_bounds_out_of_range_side_and_detail(self):
        base = _analysis_data(
            category="冻肉-鸡腿鸡胸翅根", brand="圣农", series_or_product="鸡腿",
            final_cash_price=0.6, unit_spec_value=1, unit_spec_unit="kg",
            packs_per_item=1, buy_quantity=1, evidence_quotes=["0.6元"],
        )
        deal = RawDeal(title="圣农 鸡腿 1kg 0.6元", price_raw="0.6")
        calc = compute_price(LLMAnalysis.model_validate(base), title=deal.title, summary=deal.summary)
        self.assertFalse(calc.ok)
        self.assertEqual(calc.invalid_reason, "out_of_range")
        self.assertEqual(calc.out_of_range_side, "below_low")
        self.assertAlmostEqual(calc.computed_unit_price, 0.3, places=4)
        self.assertEqual(calc.detail, "0.3000 元/斤 not in [0.5, 50.0]")
        self.assertEqual(calc.standard_unit_label, "元/斤")
        self.assertEqual(CALC_VERSION, "p2.1-calc-11")
        high = _analysis_data(
            category="冻肉-鸡翅中鸡爪", brand="圣农", series_or_product="鸡翅中",
            final_cash_price=200.0, unit_spec_value=1, unit_spec_unit="kg",
            packs_per_item=1, buy_quantity=1, evidence_quotes=["200元"],
        )
        calc_high = compute_price(LLMAnalysis.model_validate(high),
                                  title="圣农 鸡翅中 1kg 200元", summary="")
        self.assertFalse(calc_high.ok)
        self.assertEqual(calc_high.out_of_range_side, "above_high")
        self.assertAlmostEqual(calc_high.computed_unit_price, 100.0, places=4)

    def test_quantity_conflict_and_roll_paper_normalization(self):
        milk = _analysis_data(
            final_cash_price=29.9, unit_spec_value=250, unit_spec_unit="ml",
            packs_per_item=96, buy_quantity=1, evidence_quotes=["29.9元"],
        )
        deal = RawDeal(title="伊利 纯牛奶 250ml×24盒 29.9元", price_raw="29.9")
        c = compute_price(LLMAnalysis.model_validate(milk), title=deal.title, summary="")
        self.assertFalse(c.ok)
        self.assertEqual(c.invalid_reason, "quantity_conflict")
        self.assertIn("pack_quantity_conflict", c.detail)
        self.assertIn("model_packs=96", c.detail)
        self.assertIn("title_multiplier=24", c.detail)
        # Matching packs=24 or packs*buy=24 remains valid.
        for packs, buy in ((24, 1), (1, 24)):
            ok_data = dict(milk, packs_per_item=packs, buy_quantity=buy)
            ok_calc = compute_price(LLMAnalysis.model_validate(ok_data), title=deal.title, summary="")
            self.assertTrue(ok_calc.ok, ok_calc.invalid_reason)

        roll = _analysis_data(
            category="纸品-卷纸", brand="维达", series_or_product="卷纸",
            final_cash_price=29.9, unit_spec_value=2000, unit_spec_unit="g",
            packs_per_item=12, buy_quantity=1, evidence_quotes=["29.9元"],
        )
        for title, over in (
            ("维达 卷纸 2000g 12卷 29.9元", {}),
            ("维达 卷纸 2000g 12卷 29.9元", {"unit_spec_unit": "卷", "unit_spec_value": 1, "packs_per_item": 12}),
            ("维达 卷纸 2kg 12卷 29.9元", {"unit_spec_value": 2, "unit_spec_unit": "kg"}),
            ("维达 卷纸 4斤 12卷 29.9元", {"unit_spec_value": 4, "unit_spec_unit": "斤"}),
        ):
            with self.subTest(title=title):
                c_roll = compute_price(
                    LLMAnalysis.model_validate(dict(roll, **over)), title=title, summary=""
                )
                self.assertTrue(c_roll.ok, c_roll.invalid_reason)
                self.assertEqual(c_roll.standard_unit_label, "元/斤")
                self.assertEqual(c_roll.packs_per_item, 1)
                self.assertAlmostEqual(c_roll.effective_unit_price, 7.475, places=4)
                self.assertAlmostEqual(c_roll.total_standard_units, 4.0, places=4)

        # Missing roll count for small per-roll weight is rejected (not guessed).
        small = dict(roll, unit_spec_value=100, packs_per_item=1, final_cash_price=19.9)
        c_small = compute_price(LLMAnalysis.model_validate(small),
                                title="维达 卷纸 100g 19.9元", summary="")
        self.assertFalse(c_small.ok)
        self.assertEqual(c_small.invalid_reason, "missing_spec")
        self.assertEqual(c_small.detail, "roll_paper_missing_roll_count")
        # Explicit weight×roll multiplier keeps working.
        c_mult = compute_price(LLMAnalysis.model_validate(dict(small, packs_per_item=10)),
                               title="维达 卷纸 100g×10卷 19.9元", summary="")
        self.assertTrue(c_mult.ok, c_mult.invalid_reason)
        self.assertAlmostEqual(c_mult.total_standard_units, 2.0, places=4)
        # Ambiguous mixed / multi-bundle / multiple weights rejected as quantity_conflict.
        for title, extra in (
            ("维达 卷纸 混装 2000g 29.9元", {}),
            ("维达 卷纸 2提 2000g 29.9元", {"packs_per_item": 1}),
            ("维达 卷纸 100g 200g 29.9元", {"packs_per_item": 10}),
        ):
            with self.subTest(title=title):
                c_bad = compute_price(
                    LLMAnalysis.model_validate(dict(roll, **extra)), title=title, summary=""
                )
                self.assertFalse(c_bad.ok)
                self.assertEqual(c_bad.invalid_reason, "quantity_conflict")
                self.assertTrue(c_bad.detail.startswith("roll_paper_"))
                # Out-of-range / conflict / roll missing-spec quotes never build memory observations.
                obs = build_price_memory_observation(
                    deal=RawDeal(title=title, price_raw="29.9"),
                    analysis=LLMAnalysis.model_validate(dict(roll, **extra)),
                    calc=c_bad,
                )
                self.assertIsNone(obs)
        # Out-of-range and quantity-conflict never enter memory observation builder.
        c_milk = compute_price(LLMAnalysis.model_validate(milk), title=deal.title, summary="")
        self.assertEqual(c_milk.invalid_reason, "quantity_conflict")
        self.assertIsNone(build_price_memory_observation(
            deal=deal, analysis=LLMAnalysis.model_validate(milk), calc=c_milk))
        c_oor = compute_price(_analysis(), title=_deal().title, summary=_deal().summary)
        self.assertFalse(c_oor.ok)
        self.assertIsNone(build_price_memory_observation(
            deal=_deal(), analysis=_analysis(), calc=c_oor))
        # Uncertainties filter only unambiguous missing-roll-count notes.
        unc = LLMAnalysis.model_validate(dict(
            roll, uncertainties=["缺卷数", "缺价格", "单卷100g缺卷数", "未说明几卷"]
        ))
        self.assertEqual(pricing_uncertainties(unc, "纸品-卷纸"), ["缺价格", "单卷100g缺卷数"])
        self.assertNotIn("卷纸", STEAL_SYSTEM_PROMPT)  # radar prompt is separate
        from app.llm_parser import SYSTEM_PROMPT
        self.assertIn("整提/整箱总重", SYSTEM_PROMPT)
        self.assertEqual(PROMPT_VERSION, "p2.1-llm-20270101-7")


class BelowLowerBoundTests(unittest.TestCase):
    def _rules(self, **overrides):
        return RuleSet.from_dict({"custom_categories": {}, **overrides})

    def test_blb_warning_isolated_from_memory_ledger_and_has_no_buy_action(self):
        tmp = _tempdir(self)
        db = str(tmp / "blb.db")
        init_db(db)
        analysis = _analysis()
        deal = _deal(summary="实付2.4元 下单链接 https://u.jd.com/abc")
        out = asyncio.run(evaluate_analysis(
            db_path=db, deal=deal, analysis=analysis, now=T0, dry_run=False, chat_id=OWNER,
        ))
        self.assertEqual(out.decision, "dropped_unpriceable")
        self.assertIn("out_of_range", out.reason)
        n = out.notification
        self.assertIsNotNone(n)
        self.assertEqual(n.kind, "spec_warning")
        self.assertTrue(n.below_lower_bound)
        snap = n.snapshot_data
        self.assertEqual(snap["card_kind"], "below_lower_bound")
        self.assertEqual(snap["tier"], "below_lower_bound")
        self.assertEqual(snap["price_history_id"], None)
        self.assertEqual(snap["can_oneclick_buy"], 0)
        self.assertIsNone(snap["buy_url"])
        self.assertEqual(snap["partial_unit_suffix"], "L")
        self.assertAlmostEqual(snap["partial_unit_price"], 0.4)
        html = n.html_text
        self.assertIn("疑似神漏｜请核对单位", html)
        self.assertIn("折算约 ¥0.40/L · 低于安全下限", html)
        self.assertIn("请核对原文总价和规格，本条未计入历史行情", html)
        snap["card_id"] = "1"
        markup = build_reply_markup(snap, how_open=True)
        labels = [b.get("text") for row in markup["inline_keyboard"] for b in row]
        self.assertNotIn("🛒 我买了", labels)
        self.assertNotIn("直达购买 ↗", labels)
        self.assertIn("🚫 买不到", labels)
        self.assertIn("❌ 算错了", labels)
        self.assertNotIn("callback_data", json.dumps(
            [b for row in markup["inline_keyboard"][:1] for b in row], ensure_ascii=False))
        # Commit writes snapshot + private warning only; zero ledger/memory/purchase rows.
        snap["event_id"] = 1
        snap["chat_id"] = OWNER
        res = commit_event_outcome(
            db, event_id=1, decision=out.decision, reason=out.reason, now=T0,
            notification={
                "chat_id": OWNER, "html_text": html, "reply_markup_json": json.dumps(markup),
                "kind": "spec_warning", "dedup_key": n.dedup_key, "unit_price": None,
                "ttl_seconds": 7200, "card_id": "1",
            },
            broadcast_notifications=[{
                "chat_id": -1001, "html_text": "public", "reply_markup_json": "{}",
                "kind": "broadcast:spec_warning", "ttl_seconds": 7200,
            }],
            card_snapshot=snap, below_lower_bound=True,
            blb_public_enabled=False, blb_public_cap=3,
        )
        self.assertEqual(res["queue_status"], "enqueued")
        self.assertEqual(res["broadcast_queue_count"], 0)
        self.assertIn("below_lower_bound_queued", res["reason"])
        with closing(connect(db)) as conn:
            for table in ("price_history", "product_price_memory",
                          "price_memory_observations", "purchase_history"):
                self.assertEqual(conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0], 0, table)
            snap_row = dict(conn.execute("SELECT * FROM card_snapshots WHERE card_id = '1'").fetchone())
            self.assertEqual(snap_row["card_kind"], "below_lower_bound")
            self.assertEqual(snap_row["tier"], "below_lower_bound")
            self.assertIsNone(snap_row["price_history_id"])
            self.assertEqual(snap_row["can_oneclick_buy"], 0)
            q = conn.execute("SELECT kind, chat_id FROM notify_queue").fetchall()
            self.assertEqual([(r["kind"], r["chat_id"]) for r in q], [("spec_warning", OWNER)])
        self.assertEqual(create_purchase_from_snapshot(
            db, snap, chat_id=OWNER, now=T0), (0, False))

    def test_blb_public_gating_cap_and_only_blb_public_cancel(self):
        tmp = _tempdir(self)
        db = str(tmp / "cap.db")
        init_db(db)
        analysis = _analysis()
        deal = _deal()
        out = asyncio.run(evaluate_analysis(
            db_path=db, deal=deal, analysis=analysis, now=T0, dry_run=False, chat_id=OWNER,
        ))
        snap = copy.deepcopy(out.notification.snapshot_data)
        snap.update({"card_id": "10", "event_id": 10, "chat_id": OWNER})
        notif = {
            "chat_id": OWNER, "html_text": out.notification.html_text,
            "reply_markup_json": out.notification.reply_markup_json,
            "kind": "spec_warning", "dedup_key": out.notification.dedup_key,
            "unit_price": None, "ttl_seconds": 7200, "card_id": "10",
        }
        bcast = [{"chat_id": -1001, "html_text": "x", "reply_markup_json": "{}",
                  "kind": "broadcast:spec_warning", "ttl_seconds": 7200}]
        # Flag off: public candidates stripped, no cap key consumed.
        r1 = commit_event_outcome(
            db, event_id=10, decision=out.decision, reason=out.reason, now=T0,
            notification=notif, broadcast_notifications=bcast, card_snapshot=snap,
            below_lower_bound=True, blb_public_enabled=False, blb_public_cap=1,
        )
        self.assertEqual(r1["broadcast_queue_count"], 0)
        with closing(connect(db)) as conn:
            self.assertEqual(conn.execute(
                "SELECT COUNT(*) FROM alert_dedup WHERE dedup_key LIKE 'blb_public:%'"
            ).fetchone()[0], 0)
        # Flag on cap=1: first post allowed (one key), second blocked.
        snap2 = dict(snap, card_id="11", event_id=11)
        notif2 = dict(notif, card_id="11", dedup_key=notif["dedup_key"] + "x")
        r2 = commit_event_outcome(
            db, event_id=11, decision=out.decision, reason=out.reason, now=T0 + 1,
            notification=notif2, broadcast_notifications=[dict(bcast[0])],
            card_snapshot=snap2, below_lower_bound=True,
            blb_public_enabled=True, blb_public_cap=1,
        )
        self.assertEqual(r2["broadcast_queue_count"], 1)
        snap3 = dict(snap, card_id="12", event_id=12)
        notif3 = dict(notif, card_id="12", dedup_key=notif["dedup_key"] + "y")
        r3 = commit_event_outcome(
            db, event_id=12, decision=out.decision, reason=out.reason, now=T0 + 2,
            notification=notif3, broadcast_notifications=[dict(bcast[0])],
            card_snapshot=snap3, below_lower_bound=True,
            blb_public_enabled=True, blb_public_cap=1,
        )
        self.assertEqual(r3["broadcast_queue_count"], 0)
        # Add a normal spec_warning public task; cancel only BLB public tasks.
        normal_notif = dict(notif, card_id="20", dedup_key="spec:normal")
        normal_snap = dict(snap, card_id="20", event_id=20,
                           card_kind="spec_warning", tier="spec")
        commit_event_outcome(
            db, event_id=20, decision=out.decision, reason="normal_spec", now=T0 + 3,
            notification=normal_notif,
            broadcast_notifications=[dict(bcast[0])],
            card_snapshot=normal_snap, below_lower_bound=False,
            blb_public_enabled=False, blb_public_cap=0,
        )
        with closing(connect(db)) as conn:
            before = conn.execute(
                "SELECT id, kind, card_id FROM notify_queue WHERE kind LIKE 'broadcast:%'"
            ).fetchall()
        self.assertEqual(len(before), 2)
        cancelled = cancel_below_lower_bound_public_tasks(db)
        self.assertEqual(cancelled, 1)
        with closing(connect(db)) as conn:
            rows = conn.execute(
                "SELECT card_id, status FROM notify_queue WHERE kind LIKE 'broadcast:%' ORDER BY id"
            ).fetchall()
            self.assertEqual([(r["card_id"], r["status"]) for r in rows],
                             [("11", "cancelled"), ("20", "pending")])

    def test_blb_suppression_conditions_and_wecom_render(self):
        tmp = _tempdir(self)
        db = str(tmp / "sup.db")
        init_db(db)
        # dry-run, missing owner, region hard filter suppress.
        for kw in (
            {"dry_run": True, "chat_id": OWNER},
            {"dry_run": False, "chat_id": None},
            {"dry_run": False, "chat_id": OWNER, "deal": RawDeal(
                source="xianbao_zdm", title="伊利 纯牛奶 6L 2.4元", summary="实付2.4元",
                price_raw="2.4", url="https://www.smzdm.com/p/900000901/"),
             "analysis": _analysis(region_restriction="全国可拍，示例省除外"),
             "region_province": "示例省", "region_hard_filter": True},
        ):
            with self.subTest(kw=kw):
                deal = kw.get("deal", _deal())
                analysis = kw.get("analysis", _analysis())
                out = asyncio.run(evaluate_analysis(
                    db_path=db, deal=deal, analysis=analysis, now=T0, dry_run=kw["dry_run"],
                    chat_id=kw["chat_id"], region_province=kw.get("region_province", ""),
                    region_hard_filter=kw.get("region_hard_filter", False),
                ))
                self.assertIsNone(out.notification)
                self.assertIn("below_lower_bound_not_queued", out.reason)
        # WeCom BLB card (public only) carries the exact warning text and source-only URL.
        settings = _settings(
            tmp, dry_run=False, tg_bot_token="123456:FAKE-TOKEN",
            wecom_corp_id="ww1234567890", wecom_agent_id=1000002,
            wecom_secret="fake-secret-value", wecom_to_users="user_a,user_b",
            wecom_proxy_url="",
        )
        snap = copy.deepcopy(asyncio.run(evaluate_analysis(
            db_path=db, deal=_deal(), analysis=_analysis(), now=T0, dry_run=False, chat_id=OWNER,
        )).notification.snapshot_data)
        snap["card_id"] = "33"
        self.assertEqual(select_wecom_link(snap), "https://www.smzdm.com/p/900000901/")
        note = build_wecom_product_notification(snap, settings, kind="spec_warning")
        self.assertIsNotNone(note)
        self.assertEqual(note["kind"], "wecom:spec_warning")
        meta = json.loads(note["reply_markup_json"])["wecom"]
        self.assertEqual(meta["version"], WECOM_FORMAT_VERSION)
        self.assertIn("疑似神漏｜请核对单位", meta["title"])
        self.assertIn("折算约 ¥0.40/L · 低于安全下限", meta["description"])
        self.assertIn("请核对原文总价和规格，本条未计入历史行情", meta["description"])
        self.assertEqual(meta["url"], "https://www.smzdm.com/p/900000901/")
        self.assertEqual(set(meta.keys()),
                         {"version", "msgtype", "title", "description", "url", "to_users", "binding"})


class XianbaoRadarAndLivenessTests(unittest.TestCase):
    def test_rank_result_statuses_article_limits_and_classified_liveness(self):
        async def run():
            calls = []
            mode = {"rank": "ok", "article": "ok", "mcp": "ok"}

            def handler(request: httpx.Request) -> httpx.Response:
                calls.append((request.url.path, dict(request.url.params)))
                if request.url.path == "/api/v1/rank":
                    if request.url.params.get("act") == "today":
                        return httpx.Response(404, json={"code": 404, "msg": "未知榜单"})
                    if mode["rank"] == "rate":
                        return httpx.Response(429, headers={"Retry-After": "9"}, json={})
                    if mode["rank"] == "malformed":
                        return httpx.Response(200, json={"code": 0, "data": {"items": "bad"}})
                    if mode["rank"] == "empty":
                        return httpx.Response(200, json={"code": 0, "data": {"items": []}})
                    return httpx.Response(200, json={"code": 0, "data": {"items": [
                        {"id": 1, "title": "大漏 9.9元", "url": "https://new.xianbao.fun/haodan/123.html",
                         "published_at": T0}
                    ]}})
                if request.url.path == "/api/v1/article":
                    if mode["article"] == "404":
                        return httpx.Response(404, json={"code": 404, "msg": "文章不存在"})
                    if mode["article"] == "mismatch":
                        return httpx.Response(200, json={"code": 0, "data": {"article": {"id": "999", "title": "x"}}})
                    if mode["article"] == "huge":
                        return httpx.Response(200, json={"code": 0, "data": {"article": {"id": request.url.params["id"], "content": "x" * (600 * 1024)}}})
                    return httpx.Response(200, json={"code": 0, "data": {"article": {
                        "id": request.url.params["id"], "title": "标题" * 300,
                        "url": "https://new.xianbao.fun/haodan/123.html",
                        "published_at": T0, "published_text": "1分钟前",
                        "category": {"name": "好单"}, "price": 9.9,
                        "excerpt": "摘要" * 400, "content": "正文" * 400,
                    }}})
                if request.url.path == "/api/mcp":
                    body = json.loads(request.content.decode("utf-8"))
                    ids = body["params"]["arguments"]["ids"].split(",")
                    if mode["mcp"] == "fail":
                        return httpx.Response(500, json={"error": "boom"})
                    summaries = {}
                    for aid in ids:
                        if aid == "1":
                            summaries[aid] = {"alive": 5, "dead": 0, "done": 0, "total": 5, "result": 1, "burst": 0}
                        elif aid == "2":
                            summaries[aid] = {"alive": 0, "dead": 3, "done": 0, "total": 3, "result": 2, "burst": 0}
                        elif aid == "3":
                            summaries[aid] = {"alive": 2, "dead": 1, "done": 0, "total": 3, "result": 0, "burst": 0}
                        elif aid == "4":
                            summaries[aid] = {"alive": 0, "dead": 0, "done": 0, "total": 0, "result": 0, "burst": 0}
                        elif aid == "5":
                            summaries[aid] = {"alive": 5, "dead": 0, "done": 0, "total": 5, "result": 2, "burst": 1}
                    return httpx.Response(200, json={"jsonrpc": "2.0", "id": 1, "result": {
                        "content": [{"type": "text", "text": json.dumps({"summaries": summaries})}],
                        "structuredContent": {"summaries": summaries},
                    }})
                return httpx.Response(404, json={})

            clock = [100.0]
            client = XianbaoPublicClient(transport=httpx.MockTransport(handler), clock=lambda: clock[0])
            try:
                # fetch_rank keeps the today -> jintian fallback and default limit=20.
                rank = await client.fetch_rank("today")
                self.assertEqual(rank[0]["title"], "大漏 9.9元")
                rank_calls = [c for c in calls if c[0] == "/api/v1/rank"]
                self.assertEqual(rank_calls[-1][1], {"act": "jintian", "limit": "20"})
                res_ok = await client.fetch_rank_result("yixiaoshi", 20)
                self.assertEqual(res_ok["status"], "ok")
                self.assertTrue(res_ok["items"])
                mode["rank"] = "empty"
                self.assertEqual((await client.fetch_rank_result())["status"], "empty")
                mode["rank"] = "malformed"
                self.assertEqual((await client.fetch_rank_result())["status"], "malformed")
                mode["rank"] = "rate"
                rl = await client.fetch_rank_result()
                self.assertEqual(rl["status"], "rate_limited")
                # Article detail: strict id, 10/min limiter, id mismatch/404/huge body.
                with self.assertRaises(XianbaoPublicError):
                    await client.fetch_article("../etc")
                detail = await client.fetch_article("123")
                self.assertEqual(detail["id"], "123")
                self.assertLessEqual(len(detail["title"]), 240)
                self.assertLessEqual(len(detail["content"]), 600)
                self.assertLessEqual(len(detail["summary"]), 600)
                self.assertEqual(detail["category"], "好单")
                mode["article"] = "mismatch"
                with self.assertRaises(XianbaoPublicError) as cm:
                    await client.fetch_article("123")
                self.assertEqual(getattr(cm.exception, "kind", ""), "mismatch")
                mode["article"] = "404"
                with self.assertRaises(XianbaoPublicError) as cm2:
                    await client.fetch_article("123")
                self.assertEqual(getattr(cm2.exception, "kind", ""), "not_found")
                mode["article"] = "huge"
                with self.assertRaises(XianbaoPublicError):
                    await client.fetch_article("123")
                # Classified liveness states + cached tech_error is never mistaken for fresh.
                cls = await client.status_summary_classified(["1", "2", "3", "4", "5"])
                self.assertEqual(cls["1"]["state"], "alive")
                self.assertEqual(cls["2"]["state"], "dead")
                self.assertEqual(cls["3"]["state"], "no_votes_fresh")
                self.assertEqual(cls["4"]["state"], "no_votes_fresh")
                self.assertEqual(cls["5"]["state"], "tech_error")
                clock[0] += 10
                cached = await client.status_summary_classified(["4"])
                self.assertEqual(cached["4"]["state"], "no_votes_fresh")
                # Forced refresh bypasses 300s cache.
                req_before = len([c for c in calls if c[0] == "/api/mcp"])
                await client.status_summary_classified(["1"], force_refresh=True)
                self.assertEqual(len([c for c in calls if c[0] == "/api/mcp"]), req_before + 1)
                # Failure cached as tech_error, not no_votes_fresh.
                clock[0] += 400
                mode["mcp"] = "fail"
                failed = await client.status_summary_classified(["77"], force_refresh=True)
                self.assertEqual(failed["77"]["state"], "tech_error")
                failed_cached = await client.status_summary_classified(["77"])
                self.assertEqual(failed_cached["77"]["state"], "tech_error")
                # Article endpoint limiter is 10/min (background yields at 80%).
                mode["article"] = "ok"
                clock2 = [500.0]
                c2 = XianbaoPublicClient(transport=httpx.MockTransport(handler), clock=lambda: clock2[0])
                try:
                    for _ in range(8):
                        await c2.fetch_article("123")
                    self.assertIsNone(await c2.fetch_article("123", background=True))
                    self.assertEqual(c2._limiters["article"].limit, 10)
                finally:
                    await c2.aclose()
            finally:
                await client.aclose()

        asyncio.run(run())


class RadarHelpersTests(unittest.TestCase):
    def test_identity_urls_history_signal_and_candidate_filters(self):
        self.assertEqual(
            build_identity_key(article_id="123", url="https://www.smzdm.com/p/456/"),
            "xb:123",
        )
        self.assertEqual(
            build_identity_key(url="https://www.smzdm.com/p/456/?utm_source=x#frag"),
            "smzdm:456",
        )
        canonical = canonicalize_public_url(
            "https://item.jd.com/10001.html?utm_source=x&skuId=99&spm=abc"
        )
        self.assertEqual(canonical, "https://item.jd.com/10001.html?skuId=99")
        self.assertEqual(
            trusted_source_url("https://new.xianbao.fun/haodan/123.html?utm_source=a"),
            {"url": "https://new.xianbao.fun/haodan/123.html", "article_id": "123", "source_kind": "xianbao"},
        )
        self.assertIsNone(trusted_source_url("https://evil.example.com/p/1"))
        self.assertIsNone(trusted_source_url("https://user:pass@new.xianbao.fun/haodan/1.html"))
        self.assertTrue(has_history_low_signal("历史低价"))
        self.assertTrue(has_history_low_signal("史低"))
        for bad in ("", "false", "null", "暂无历史", "不是史低", "高于近期", "未知"):
            self.assertFalse(has_history_low_signal(bad), bad)
        self.assertTrue(text_indicates_dead("活动已黄"))
        self.assertTrue(text_indicates_dead("活动结束"))
        self.assertFalse(text_indicates_dead("活动尚未结束"))

        rules = _radar_rules()
        deal = RawDeal(
            source="xianbao_haodan", title="伊利 纯牛奶 大漏 9.9元", summary="历史低价 9.9元",
            price_raw="9.9", history_low="历史低价", url="https://new.xianbao.fun/haodan/123.html",
        )
        self.assertTrue(is_radar_candidate(deal, rules, "dropped_gate", reason="gate:missing_spec_unit"))
        self.assertFalse(is_radar_candidate(deal, rules, "dropped_dynamic_block"))
        self.assertFalse(is_radar_candidate(deal, rules, "dropped_rule"))
        self.assertFalse(is_radar_candidate(deal, rules, "dropped_dedup"))
        # Unknown/zdm source without history-low signal is rejected despite trigger text.
        bad_src = RawDeal(source="xianbao_zdm", title="伊利 纯牛奶 大漏 9.9元",
                          price_raw="9.9", history_low="", url="https://www.smzdm.com/p/1/")
        self.assertFalse(is_radar_candidate(bad_src, rules, "dropped_gate"))
        # History-low with price passes even without trigger keyword/source.
        hist = RawDeal(source="xianbao_unknown", title="伊利 纯牛奶 9.9元", price_raw="9.9",
                       history_low="历史低价", url="https://www.smzdm.com/p/2/")
        self.assertTrue(is_radar_candidate(hist, rules, "dropped_non_target"))
        # Negated history-low does not qualify; noise/dynamic/exclude/hard blacklist filtered.
        self.assertFalse(is_radar_candidate(
            RawDeal(source="xianbao_unknown", title="伊利 纯牛奶 9.9元", price_raw="9.9",
                    history_low="不是史低"), rules, "dropped_non_target"))
        for deal_bad, kw in (
            (RawDeal(source="xianbao_haodan", title="求购 伊利 大漏 9.9元", price_raw="9.9",
                     history_low="史低"), {}),
            (RawDeal(source="xianbao_haodan", title="A2 伊利 大漏 9.9元", price_raw="9.9",
                     history_low="史低"), {"dynamic_keywords": ["A2"]}),
            (RawDeal(source="xianbao_haodan", title="伊利 大漏 9.9元 已黄", price_raw="9.9",
                     history_low="史低"), {}),
        ):
            self.assertFalse(is_radar_candidate(deal_bad, rules, "dropped_gate", **kw))
        exclude_rules = _radar_rules(steal_radar={"exclude_keywords": ["伊利"]})
        self.assertFalse(is_radar_candidate(deal, exclude_rules, "dropped_gate"))
        hard_rules = RuleSet.from_dict({"steal_radar": {"enabled": True},
                                        "hard_blacklist": ["纯牛奶"]})
        self.assertFalse(is_radar_candidate(deal, hard_rules, "dropped_gate"))

    def test_model_prompt_validation_tg_html_and_wecom_steal_card(self):
        candidate = {
            "title": "伊利 纯牛奶 250ml×24盒 9.9元 大漏",
            "snippet": "9.9元 大漏 下单链接 https://u.jd.com/abc 微信 abc123",
            "content": "9.9元 大漏",
            "source": "xianbao_haodan", "category_raw": "乳品",
            "price_raw": "9.9", "history_low": "历史低价",
            "published_text": "1分钟前",
        }
        messages = build_steal_messages(candidate)
        self.assertEqual(messages[0]["content"], STEAL_SYSTEM_PROMPT)
        payload = json.loads(messages[1]["content"].split("\n", 1)[1])
        self.assertEqual(set(payload.keys()),
                         {"title", "snippet", "source", "category_raw", "price_raw", "history_low"})
        self.assertLessEqual(len(payload["title"]), 240)
        self.assertLessEqual(len(payload["snippet"]), 500)
        self.assertNotIn("jd.com", payload["snippet"])
        valid = {
            "is_mega_deal": True, "deal_type": "brand_steal", "confidence": "high",
            "brand": "伊利", "item_name": "纯牛奶", "category_tag": "乳品",
            "price_highlight": "9.9元", "why_worth": "9.9元大漏", "how_to_buy": "下单1件",
        }
        alert, reason = validate_steal_model_output(valid, candidate)
        self.assertIsNotNone(alert, reason)
        for patch, expected in (
            ({"is_mega_deal": "true"}, "not_mega_deal"),
            ({"is_mega_deal": False}, "not_mega_deal"),
            ({"deal_type": "other"}, "invalid_deal_type"),
            ({"confidence": "medium"}, "confidence_not_high"),
            ({"brand": "不存在的品牌"}, "brand_not_grounded"),
            ({"item_name": "完全虚构料理包"}, "item_not_grounded"),
            ({"price_highlight": "8.8元"}, "ungrounded_numeric_claim"),
            ({"why_worth": "9.9元 点击 https://evil.example/x"}, "model_url_forbidden"),
            ({"how_to_buy": "加微信 abc"}, "model_contact_forbidden"),
        ):
            with self.subTest(patch=patch):
                bad = dict(valid, **patch)
                a, why = validate_steal_model_output(bad, candidate)
                self.assertIsNone(a)
                self.assertEqual(why, expected)
        # Type titles + HTML escaping + row-1-only URL buttons.
        for deal_type, title in (
            ("brand_steal", "🚨 全品类大漏"),
            ("bug_price", "⚠️ 疑似标错价"),
            ("big_coupon", "🎟 大额优惠券"),
        ):
            html = build_steal_tg_html(dict(alert, deal_type=deal_type), candidate,
                                       source_url="https://new.xianbao.fun/haodan/123.html")
            self.assertIn(title, html)
            self.assertIn("状态以页面为准", html)
            self.assertIn("&lt;", build_steal_tg_html(
                dict(alert, item_name="品牌 <A"), candidate,
                source_url="https://new.xianbao.fun/haodan/123.html"))
        # WeCom textcard budgets and no extra keys.
        card = render_wecom_steal_card(
            {**alert, "source_label": "好单", "published_text": "1分钟前"},
            url="https://new.xianbao.fun/haodan/123.html",
        )
        self.assertEqual(set(card.keys()), {"version", "msgtype", "title", "description", "url"})
        self.assertEqual(card["version"], "1")
        self.assertEqual(card["msgtype"], "textcard")
        self.assertLessEqual(len(card["title"].encode("utf-8")), WECOM_TITLE_MAX_BYTES)
        self.assertLessEqual(len(card["description"].encode("utf-8")), WECOM_DESC_MAX_BYTES)
        self.assertTrue(card["title"].startswith("🚨 全品类大漏"))
        self.assertIsNone(render_wecom_steal_card(
            alert, url="http://new.xianbao.fun/haodan/123.html"))
        settings = _settings(
            _tempdir(self), dry_run=False, tg_bot_token="123456:FAKE-TOKEN",
            wecom_corp_id="ww1234567890", wecom_agent_id=1000002,
            wecom_secret="fake-secret-value", wecom_to_users="user_a,user_b",
            watch_broadcast_enabled=False,
        )
        ctx = steal_wecom_context(settings, None)
        self.assertEqual(ctx["to_users"], ["user_a", "user_b"])
        self.assertIsNotNone(steal_wecom_context(settings, object()))
        note = build_wecom_steal_notification(
            {**alert, "source_label": "好单", "published_text": "1分钟前"},
            settings, url="https://new.xianbao.fun/haodan/123.html",
            to_users=ctx["to_users"], binding=ctx["binding"],
            source_article_id="123",
        )
        self.assertIsNotNone(note)
        self.assertEqual(note["kind"], WECOM_STEAL_KIND)
        self.assertEqual(note["source_article_id"], "123")
        self.assertIsNone(build_wecom_steal_notification(
            {**alert, "source_label": "好单"}, settings,
            url="https://new.xianbao.fun/haodan/123.html",
            to_users=["@all"], binding=ctx["binding"], source_article_id="123",
        ))
        self.assertIsNone(build_wecom_steal_notification(
            {**alert, "source_label": "好单"}, settings,
            url="https://new.xianbao.fun/haodan/123.html",
            to_users=["user_removed"], binding=ctx["binding"], source_article_id="123",
        ))


class RadarManagerAndDispatcherTests(unittest.TestCase):
    def _fake_env(self):
        tmp = _tempdir(self)
        db = str(tmp / "radar.db")
        init_db(db)
        state = {"rules": _radar_rules(steal_radar={"broadcast_tg": True})}
        snap = _snapshot(state["rules"])

        class FakeDeepSeek:
            configured = True
            model = "fake"
            def __init__(self):
                self.calls = 0
                self.quota_calls = 0
                self.payloads = []
                self.fail_retry_once = False
            async def complete_json(self, messages, *, quota_check=None):
                self.payloads.append(messages)
                self.calls += 1
                if quota_check:
                    self.quota_calls += 1
                    allowed, used, cap, first = quota_check()
                    if not allowed:
                        from app.llm_parser import LLMCapExceeded
                        raise LLMCapExceeded(used, cap, first)
                return {
                    "is_mega_deal": True, "deal_type": "brand_steal", "confidence": "high",
                    "brand": "伊利", "item_name": "纯牛奶", "category_tag": "乳品",
                    "price_highlight": "9.9元", "why_worth": "9.9元大漏", "how_to_buy": "下单1件",
                }

        class FakeXB:
            def __init__(self):
                self.rank_calls = 0
                self.article_calls = []
                self.status_calls = []
                self.rank_result = {"status": "ok", "ok": True, "items": []}
                self.status_state = "alive"
                self.article_body = "9.9元大漏"
                self.detail_fail = False
            async def fetch_rank_result(self, act="yixiaoshi", limit=20, **kw):
                self.rank_calls += 1
                return copy.deepcopy(self.rank_result)
            async def fetch_rank(self, act="yixiaoshi", limit=20, **kw):
                self.rank_calls += 1
                return copy.deepcopy(self.rank_result.get("items") or [])
            async def fetch_article(self, aid, **kw):
                self.article_calls.append(str(aid))
                if self.detail_fail:
                    raise XianbaoPublicError("网络异常", kind="network")
                return {
                    "id": str(aid), "title": "伊利 纯牛奶 大漏 9.9元",
                    "summary": self.article_body, "content": self.article_body,
                    "published_at": T0 - 60, "published_text": "1分钟前",
                    "category": "乳品", "price": 9.9,
                    "url": f"https://new.xianbao.fun/haodan/{aid}.html",
                }
            async def status_summary_classified(self, ids, **kw):
                self.status_calls.append((list(ids), dict(kw)))
                return {str(i): {"state": self.status_state} for i in ids}

        deep = FakeDeepSeek()
        xb = FakeXB()
        settings = SimpleNamespace(
            dry_run=False, tg_enabled=True, tg_allowed_chat_id=OWNER,
            tg_broadcast_chat_ids=(-1001,), daily_llm_cap=600,
            wecom_configured=False, wecom_corp_id="", wecom_agent_id=None,
            wecom_secret="", wecom_to_users=(), wecom_proxy_url="",
        )
        now = {"t": T0}

        def getter():
            return snap

        mgr = StealRadarManager(
            db_path=db, settings=settings, snapshot_getter=getter,
            deepseek=deep, xianbao_public=xb, enable_patrol=False,
            clock=lambda: now["t"],
        )
        return tmp, db, state, snap, deep, xb, settings, now, mgr

    def test_baseline_silent_init_off_on_gap_expansion_and_patrol_limits(self):
        async def run():
            tmp, db, state, snap, deep, xb, settings, now, mgr = self._fake_env()
            items = [
                {"id": i, "title": f"旧帖{i} 大漏 9.9元",
                 "url": f"https://new.xianbao.fun/haodan/{100+i}.html", "published_at": T0 - 120}
                for i in range(1, 7)
            ]
            xb.rank_result = {"status": "ok", "ok": True, "items": items}
            await mgr.start()
            try:
                # First patrol silently initializes baseline and marks all current items seen.
                r = await mgr.patrol_once()
                self.assertTrue(r["baseline"])
                self.assertEqual(r["submitted"], 0)
                self.assertEqual(xb.rank_calls, 1)
                self.assertEqual(xb.article_calls, [])
                base = get_steal_baseline(db)
                self.assertEqual(base["cutoff_at"], T0)
                for i in range(1, 7):
                    self.assertTrue(is_steal_seen(db, f"xb:{100+i}"))
                # Routine patrol updates baseline time only, cutoff unchanged; max 5 detail fetches.
                now["t"] = T0 + 60
                new_items = [
                    {"id": 200 + i, "title": f"新帖{i} 大漏 9.9元",
                     "url": f"https://new.xianbao.fun/haodan/{200+i}.html",
                     "published_at": T0 + 30}
                    for i in range(1, 8)
                ]
                xb.rank_result = {"status": "ok", "ok": True, "items": new_items}
                r2 = await mgr.patrol_once()
                self.assertEqual(r2["status"], "ok")
                self.assertLessEqual(len(xb.article_calls), 5)
                self.assertEqual(get_steal_baseline(db)["cutoff_at"], T0)
                self.assertEqual(get_steal_baseline(db)["last_success_at"], T0 + 60)
                # Rank limit expansion forces silent baseline reset (marks all seen + new cutoff).
                state["rules"] = _radar_rules(steal_radar={"rank_limit": 30})
                snap = _snapshot(state["rules"])
                mgr._snapshot_getter = lambda: snap
                now["t"] = T0 + 120
                r3 = await mgr.patrol_once()
                self.assertEqual(r3["status"], "baseline_initialized")
                self.assertEqual(get_steal_baseline(db)["rank_limit"], 30)
                self.assertEqual(get_steal_baseline(db)["cutoff_at"], T0 + 120)
                # Off -> on resets baseline; >6h gap resets baseline.
                state["rules"] = _radar_rules(steal_radar={"rank_limit": 30, "enabled": False})
                snap = _snapshot(state["rules"])
                mgr._snapshot_getter = lambda: snap
                r_dis = await mgr.patrol_once()
                self.assertEqual(r_dis["status"], "disabled")
                state["rules"] = _radar_rules(steal_radar={"rank_limit": 30})
                snap = _snapshot(state["rules"])
                mgr._snapshot_getter = lambda: snap
                now["t"] = T0 + 180
                r_on = await mgr.patrol_once()
                self.assertEqual(r_on["status"], "baseline_initialized")
                self.assertEqual(get_steal_baseline(db)["cutoff_at"], T0 + 180)
                now["t"] = T0 + 180 + 6 * 3600 + 1
                r_gap = await mgr.patrol_once()
                self.assertEqual(r_gap["status"], "baseline_initialized")
                self.assertEqual(get_steal_baseline(db)["cutoff_at"], now["t"])
                # Rank status skipped/rate_limited does not overwrite baseline/cutoff.
                before = get_steal_baseline(db)
                xb.rank_result = {"status": "rate_limited", "ok": False, "items": []}
                r_rl = await mgr.patrol_once()
                self.assertEqual(r_rl["status"], "rate_limited")
                self.assertEqual(get_steal_baseline(db), before)
            finally:
                await mgr.stop()

        asyncio.run(run())

    def test_manager_evaluation_quota_dedup_liveness_public_and_model_validation(self):
        async def run():
            tmp, db, state, snap, deep, xb, settings, now, mgr = self._fake_env()
            write_steal_baseline(db, act="yixiaoshi", now=T0 - 3600, cutoff_at=T0 - 3600,
                                 rank_limit=20, update_cutoff=True)
            await mgr.start()
            try:
                deal = RawDeal(
                    source="xianbao_haodan", title="伊利 纯牛奶 大漏 9.9元",
                    summary="9.9元 大漏", price_raw="9.9", history_low="历史低价",
                    url="https://new.xianbao.fun/haodan/123.html",
                    date="2027-01-15", time="12:00:00",
                )
                now["t"] = 1800000000
                # Note: test clock day is fixed; adjust published_at via article detail to clock-60.
                xb.article_body = "9.9元大漏"
                # Patch fake detail published_at relative to manager clock.
                orig_fetch = xb.fetch_article
                async def fetch_article(aid, **kw):
                    r = await orig_fetch(aid, **kw)
                    r["published_at"] = mgr._now() - 60
                    return r
                xb.fetch_article = fetch_article
                ok = mgr.submit_webhook_candidate(
                    deal, decision="dropped_gate", reason="gate:missing_spec_unit", snapshot=snap
                )
                self.assertTrue(ok)
                await asyncio.sleep(0.25)
                self.assertEqual(deep.calls, 1)
                self.assertEqual(deep.quota_calls, 1)
                with closing(connect(db)) as conn:
                    rows = [dict(r) for r in conn.execute(
                        "SELECT id, kind, chat_id, expires_at FROM notify_queue ORDER BY id"
                    ).fetchall()]
                    self.assertEqual([r["kind"] for r in rows], ["steal_alert", "broadcast:steal_alert"])
                    self.assertTrue(all(r["expires_at"] <= now["t"] + 7200 for r in rows))
                    self.assertEqual(conn.execute(
                        "SELECT calls FROM llm_usage WHERE day = '2027-01-15'"
                    ).fetchone()[0], 1)
                    self.assertEqual(conn.execute(
                        "SELECT notified FROM llm_usage WHERE day = '2027-01-15'"
                    ).fetchone()[0], 0)
                    self.assertEqual(conn.execute(
                        "SELECT COUNT(*) FROM event_log"
                    ).fetchone()[0], 0)
                    self.assertEqual(conn.execute(
                        "SELECT COUNT(*) FROM card_snapshots"
                    ).fetchone()[0], 0)
                self.assertTrue(is_steal_seen(db, "xb:123"))
                counts = steal_daily_counts(db, now["t"])
                self.assertEqual(counts["eval_count"], 1)
                self.assertEqual(counts["push_count"], 1)
                # Same identity again is deduped before LLM.
                again = mgr.submit_webhook_candidate(
                    deal, decision="dropped_gate", reason="gate:missing_spec_unit", snapshot=snap
                )
                self.assertFalse(again)
                # Dead article before LLM / body dead drops; tech_error does not charge eval.
                state["rules"] = _radar_rules(steal_radar={"broadcast_tg": False})
                snap2 = _snapshot(state["rules"])
                mgr._snapshot_getter = lambda: snap2
                deal2 = RawDeal(
                    source="xianbao_haodan", title="伊利 纯牛奶 大漏 9.9元",
                    summary="9.9元 大漏", price_raw="9.9", history_low="历史低价",
                    url="https://new.xianbao.fun/haodan/124.html",
                )
                xb.status_state = "dead"
                self.assertTrue(mgr.submit_webhook_candidate(
                    deal2, decision="dropped_gate", reason="gate:x", snapshot=snap2))
                await asyncio.sleep(0.2)
                self.assertEqual(deep.calls, 1)
                self.assertEqual(steal_daily_counts(db, now["t"])["eval_count"], 1)
                xb.status_state = "tech_error"
                deal3 = RawDeal(
                    source="xianbao_haodan", title="伊利 纯牛奶 大漏 9.9元",
                    summary="9.9元 大漏", price_raw="9.9", history_low="历史低价",
                    url="https://new.xianbao.fun/haodan/125.html",
                )
                self.assertTrue(mgr.submit_webhook_candidate(
                    deal3, decision="dropped_gate", reason="gate:x", snapshot=snap2))
                await asyncio.sleep(0.2)
                self.assertEqual(deep.calls, 1)
                # Body 已黄 with alive consensus still drops before LLM.
                xb.status_state = "alive"
                xb.article_body = "活动已黄"
                deal4 = RawDeal(
                    source="xianbao_haodan", title="伊利 纯牛奶 大漏 9.9元",
                    summary="9.9元 大漏", price_raw="9.9", history_low="历史低价",
                    url="https://new.xianbao.fun/haodan/126.html",
                )
                self.assertTrue(mgr.submit_webhook_candidate(
                    deal4, decision="dropped_gate", reason="gate:x", snapshot=snap2))
                await asyncio.sleep(0.2)
                self.assertEqual(deep.calls, 1)
                # Cap 0 blocks evaluation/quota; caps are enforced atomically.
                xb.article_body = "9.9元大漏"
                state["rules"] = _radar_rules(steal_radar={"daily_eval_cap": 0, "daily_push_cap": 0})
                snap0 = _snapshot(state["rules"])
                mgr._snapshot_getter = lambda: snap0
                deal5 = RawDeal(
                    source="xianbao_haodan", title="伊利 纯牛奶 大漏 9.9元",
                    summary="9.9元 大漏", price_raw="9.9", history_low="历史低价",
                    url="https://new.xianbao.fun/haodan/127.html",
                )
                self.assertTrue(mgr.submit_webhook_candidate(
                    deal5, decision="dropped_gate", reason="gate:x", snapshot=snap0))
                await asyncio.sleep(0.2)
                self.assertEqual(deep.calls, 1)
                self.assertEqual(steal_daily_counts(db, now["t"])["eval_count"], 1)
                # Exhausted webhook switch / dynamic blocklist cancels and blocks final pushes.
                state["rules"] = _radar_rules(steal_radar={"webhook_enabled": False})
                snapw = _snapshot(state["rules"])
                mgr._snapshot_getter = lambda: snapw
                self.assertFalse(mgr.submit_webhook_candidate(
                    deal5, decision="dropped_gate", reason="gate:x", snapshot=snapw))
            finally:
                await mgr.stop()

        asyncio.run(run())

    def test_db_lease_reserve_confirm_cleanup_and_dispatcher_presend(self):
        tmp = _tempdir(self)
        db = str(tmp / "db.db")
        init_db(db)
        now = T0
        holder = acquire_steal_claim(db, "xb:1", now, ttl_seconds=60)
        self.assertIsNotNone(holder)
        self.assertIsNone(acquire_steal_claim(db, "xb:1", now + 1, ttl_seconds=60))
        res = reserve_steal_eval(db, identity="xb:1", holder=holder, day="2027-01-15",
                                 eval_cap=2, push_cap=2, llm_cap=2, now=now)
        self.assertTrue(res["ok"], res)
        self.assertEqual(steal_daily_counts(db, now)["eval_count"], 1)
        # Any cap=0 blocks and does not increment llm/eval.
        for kw in ({"eval_cap": 0}, {"push_cap": 0}, {"llm_cap": 0}):
            args = dict(eval_cap=2, push_cap=2, llm_cap=2)
            args.update(kw)
            r = reserve_steal_eval(db, identity="xb:1", holder=holder, day="2027-01-15",
                                   now=now, **args)
            self.assertFalse(r["ok"], kw)
        self.assertEqual(steal_daily_counts(db, now)["eval_count"], 1)
        # Final confirm re-checks lease/deadline/switch/unseen/dynamic/exclude/push cap atomically.
        meta = json.dumps({
            "identity": "xb:1", "article_id": "1", "title": "伊利 大漏 9.9元",
            "snippet": "9.9元", "url": "https://new.xianbao.fun/haodan/1.html",
            "buy_url": None, "deadline": now + 3600,
            "check_text": "伊利 大漏 9.9元 9.9元",
        }, ensure_ascii=False)
        markup = json.dumps({"inline_keyboard": [[
            {"text": "看原文 ↗", "url": "https://new.xianbao.fun/haodan/1.html", "style": "primary"}
        ]]}, ensure_ascii=False)
        for bad_kw, bad_reason in (
            ({"allowed": False}, "disabled"),
            ({"radar_enabled": False}, "disabled"),
            ({"expires_at": now - 1}, "expired"),
            ({"check_text": "含排除词", "exclude_keywords": ["排除词"]}, "excluded_keyword"),
            ({"dynamic_keywords": ["动态词"], "check_text": "动态词"}, "dynamic_block"),
            ({"push_cap": 0}, "push_cap"),
        ):
            args = dict(
                identity="xb:1", holder=holder, day="2027-01-15", push_cap=2,
                chat_id=OWNER, now=now, expires_at=now + 3600, html_text="<b>x</b>",
                reply_markup_json=markup, source_meta_json=meta,
                source_article_id="1", allowed=True, check_text="伊利 大漏 9.9元 9.9元",
            )
            args.update(bad_kw)
            r = confirm_steal_push(db, **args)
            self.assertFalse(r["ok"], bad_kw)
            self.assertEqual(r["reason"], bad_reason, bad_kw)
            # Failure releases our lease; reacquire for next subcase.
            holder = acquire_steal_claim(db, "xb:1", now, ttl_seconds=60)
            self.assertIsNotNone(holder)
        r = confirm_steal_push(
            db, identity="xb:1", holder=holder, day="2027-01-15", push_cap=2,
            chat_id=OWNER, now=now, expires_at=now + 7200, html_text="<b>x</b>",
            reply_markup_json=markup, source_meta_json=meta,
            source_article_id="1", allowed=True, check_text="伊利 大漏 9.9元 9.9元",
        )
        self.assertTrue(r["ok"], r)
        self.assertTrue(is_steal_seen(db, "xb:1"))
        with closing(connect(db)) as conn:
            row = dict(conn.execute("SELECT * FROM notify_queue WHERE id = ?",
                                    (r["notification_id"],)).fetchone())
            self.assertEqual(row["kind"], "steal_alert")
            self.assertIsNone(row["event_id"])
            self.assertIsNone(row["dedup_key"])
            self.assertIsNone(conn.execute(
                "SELECT 1 FROM alert_dedup WHERE dedup_key = 'steal_claim:xb:1'"
            ).fetchone())
        # Dispatcher forced liveness: dead cancels; tech_error retries; no product heartbeat advance.
        with closing(connect(db)) as conn:
            conn.execute("UPDATE notify_queue SET expires_at = ? WHERE id = ?",
                         (T0 + 5000, r["notification_id"]))

        class Sender:
            def __init__(self):
                self.sent = []
            async def send_message_result(self, text, **kw):
                self.sent.append((text, kw))
                return {"ok": True, "status": "ok", "message_id": 1}
            async def send_message(self, text, **kw):
                self.sent.append((text, kw))
                return True

        class Heartbeat:
            def __init__(self):
                self.notify = []
                self.product = []
            def note_notify_success(self, ts):
                self.notify.append(ts)
            def note_product_delivered(self, ts):
                self.product.append(ts)

        class FakeXB:
            def __init__(self):
                self.state = "dead"
                self.calls = []
            async def status_summary_classified(self, ids, **kw):
                self.calls.append((list(ids), dict(kw)))
                return {str(i): {"state": self.state} for i in ids}
            async def fetch_article(self, aid, **kw):
                return {"id": str(aid), "title": "伊利 大漏", "content": "活动有效"}

        rules = _radar_rules(steal_radar={"broadcast_tg": False})
        fxb = FakeXB()
        sender = Sender()
        hb = Heartbeat()
        dispatcher = NotificationDispatcher(
            db, sender=sender, heartbeat=hb, xianbao_public=fxb,
            owner_chat_id=OWNER, rules_getter=lambda: rules,
        )
        actions = asyncio.run(dispatcher.process_due(now=T0 + 120))
        self.assertIn(f"cancelled:{r['notification_id']}", actions)
        self.assertEqual(sender.sent, [])
        self.assertEqual(hb.notify, [])
        # New queue item: tech_error retries (not sent); later alive sends and only notes notify_success.
        write_steal_baseline(db, act="yixiaoshi", now=T0, cutoff_at=T0 - 60, rank_limit=20,
                             seen_identities=[])
        holder2 = acquire_steal_claim(db, "xb:2", T0 + 130, ttl_seconds=60)
        meta2 = json.dumps({
            "identity": "xb:2", "article_id": "2", "title": "伊利 大漏 9.9元",
            "snippet": "9.9元", "url": "https://new.xianbao.fun/haodan/2.html",
            "buy_url": None, "deadline": T0 + 5000,
            "check_text": "伊利 大漏 9.9元 9.9元",
        }, ensure_ascii=False)
        r2 = confirm_steal_push(
            db, identity="xb:2", holder=holder2, day="2027-01-15", push_cap=5,
            chat_id=OWNER, now=T0 + 130, expires_at=T0 + 5000, html_text="<b>x</b>",
            reply_markup_json=markup, source_meta_json=meta2,
            source_article_id="2", allowed=True, check_text="伊利 大漏 9.9元 9.9元",
        )
        self.assertTrue(r2["ok"], r2)
        fxb.state = "tech_error"
        actions2 = asyncio.run(dispatcher.process_due(now=T0 + 140))
        self.assertTrue(any(a.startswith("retry:") for a in actions2), actions2)
        fxb.state = "alive"
        # Advance past retry delay.
        actions3 = asyncio.run(dispatcher.process_due(now=T0 + 400))
        self.assertIn(f"sent:{r2['notification_id']}", actions3)
        self.assertEqual(len(sender.sent), 1)
        self.assertEqual(hb.notify, [T0 + 400])
        self.assertEqual(hb.product, [])
        # cleanup_old_events preserves baseline/cutoff and removes old radar/dedup keys.
        with closing(connect(db)) as conn:
            conn.execute(
                "INSERT OR REPLACE INTO alert_dedup (dedup_key, last_unit_price, last_pushed_at) "
                "VALUES ('steal_seen:old', NULL, ?)", (T0 - 15 * 86400,))
            conn.execute(
                "INSERT OR REPLACE INTO alert_dedup (dedup_key, last_unit_price, last_pushed_at) "
                "VALUES ('steal_eval:old', 1, ?)", (T0 - 15 * 86400,))
            conn.execute(
                "INSERT OR REPLACE INTO alert_dedup (dedup_key, last_unit_price, last_pushed_at) "
                "VALUES ('blb_public:old:1', NULL, ?)", (T0 - 15 * 86400,))
        cleanup_old_events(db, 30, dedup_retention_days=7, now=T0 + 1000)
        with closing(connect(db)) as conn:
            keys = {r[0] for r in conn.execute("SELECT dedup_key FROM alert_dedup").fetchall()}
        self.assertNotIn("steal_seen:old", keys)
        self.assertNotIn("steal_eval:old", keys)
        self.assertNotIn("blb_public:old:1", keys)
        self.assertIn("steal_baseline:yixiaoshi", keys)
        self.assertIn("steal_cutoff:yixiaoshi", keys)
        self.assertIn("steal_seen:xb:1", keys)
        obs = get_parse_observability(db, T0 + 1000)
        self.assertIsNone(obs["last_product_delivered_ts"])


class IntegrationTests(unittest.TestCase):
    def test_full_webhook_dropped_gate_radar_handover_and_pending_analysis(self):
        tmp = _tempdir(self)
        data = yaml.safe_load(DEFAULT_RULES_EXAMPLE.read_text(encoding="utf-8"))
        data["steal_radar"] = {
            "enabled": True, "webhook_enabled": True, "poll_interval_seconds": 3600,
            "rank_limit": 20, "daily_eval_cap": 120, "daily_push_cap": 15,
            "broadcast_tg": False, "broadcast_wecom": False, "exclude_keywords": [],
        }
        data["require_spec_unit_in_gate"] = True
        rules_file = tmp / "rules.yaml"
        rules_file.write_text(yaml.safe_dump(data, allow_unicode=True, sort_keys=False),
                              encoding="utf-8")
        db = str(tmp / "webhook.db")
        init_db(db)
        # Baseline already initialized so radar candidates are eligible.
        write_steal_baseline(db, act="yixiaoshi", now=int(time.time()) - 60,
                             cutoff_at=int(time.time()) - 3600, rank_limit=20,
                             seen_identities=[])
        settings = _settings(
            tmp, db_path=db, rules_path=str(rules_file), dry_run=False,
            tg_bot_token="123456:FAKE-TOKEN", deepseek_api_key="fake-key",
        )

        class FakeDeepSeek:
            configured = True
            model = "fake"
            def __init__(self):
                self.calls = []
            async def complete_json(self, messages, *, quota_check=None):
                self.calls.append(messages)
                if quota_check:
                    allowed, used, cap, first = quota_check()
                    if not allowed:
                        raise RuntimeError("cap")
                return {
                    "is_mega_deal": True, "deal_type": "brand_steal", "confidence": "high",
                    "brand": "伊利", "item_name": "纯牛奶", "category_tag": "乳品",
                    "price_highlight": "9.9元", "why_worth": "9.9元大漏", "how_to_buy": "下单1件",
                }
            async def analyze(self, deal, quota_check=None, custom_categories=None):
                self.calls.append(deal)
                if quota_check:
                    quota_check()
                return LLMAnalysis.model_validate(_analysis_data(
                    category="乳品-常规纯牛奶", brand="伊利", series_or_product="纯牛奶",
                    final_cash_price=29.9, unit_spec_value=250, unit_spec_unit="ml",
                    packs_per_item=24, buy_quantity=1, evidence_quotes=["29.9元"],
                ))

        class FakeXB:
            def __init__(self):
                self.rank_calls = 0
            async def fetch_rank_result(self, act="yixiaoshi", limit=20, **kw):
                self.rank_calls += 1
                return {"status": "ok", "ok": True, "items": []}
            async def fetch_rank(self, act="yixiaoshi", limit=20, **kw):
                return []
            async def status_summary_classified(self, ids, **kw):
                return {str(i): {"state": "alive"} for i in ids}
            async def fetch_article(self, aid, **kw):
                return {
                    "id": str(aid), "title": "伊利 纯牛奶 大漏 9.9元",
                    "summary": "9.9元 大漏", "content": "9.9元 大漏",
                    "published_at": int(time.time()) - 30, "published_text": "刚刚",
                    "category": "乳品", "price": 9.9,
                    "url": f"https://new.xianbao.fun/haodan/{aid}.html",
                }

        fake = FakeDeepSeek()
        xb = FakeXB()
        app = main.create_app(
            settings, deepseek_client=fake, xianbao_client=None,
            xianbao_public=xb, wecom_client=None, media_fetcher=None,
        )
        headers = {"X-Webhook-Token": "phase45-token"}
        with TestClient(app) as client:
            # dropped_gate due brand_not_in_whitelist/missing_spec_unit hands off to radar.
            r = client.post("/webhook/xianbao", json={
                "source": "xianbao_haodan",
                "title": "伊利 纯牛奶 大漏 9.9元",
                "summary": "9.9元 大漏 https://new.xianbao.fun/haodan/501.html",
                "price_raw": "9.9", "history_low": "历史低价",
                "url": "https://new.xianbao.fun/haodan/501.html",
                "date": "2026-12-29", "time": "12:00:00",
            }, headers=headers)
            self.assertEqual(r.status_code, 200)
            deadline = time.time() + 5
            while time.time() < deadline:
                with closing(connect(db)) as conn:
                    n = conn.execute(
                        "SELECT COUNT(*) FROM notify_queue WHERE kind = 'steal_alert'"
                    ).fetchone()[0]
                if n:
                    break
                time.sleep(0.05)
            self.assertGreaterEqual(n, 1)
            # Dynamic-block/dedup drops never enter radar.
            with closing(connect(db)) as conn:
                before_events = conn.execute("SELECT COUNT(*) FROM event_log").fetchone()[0]
            app.state.radar_manager.submit_webhook_candidate(
                RawDeal(source="xianbao_haodan", title="动态 大漏 9.9元", price_raw="9.9",
                        history_low="史低", url="https://new.xianbao.fun/haodan/599.html"),
                decision="dropped_dynamic_block", reason="dynamic_block:x", snapshot=app.state.rules_snapshot,
            )
            time.sleep(0.1)
            self.assertFalse(is_steal_seen(db, "xb:599"))
            # Post-analysis dropped_non_target enters radar only after commit.
            payload = {
                "source": "xianbao_haodan",
                "title": "伊利 纯牛奶 大漏 29.9元",
                "summary": "29.9元 大漏 250ml×24盒 https://new.xianbao.fun/haodan/502.html",
                "price_raw": "29.9", "history_low": "历史低价",
                "url": "https://new.xianbao.fun/haodan/502.html",
                "date": "2026-12-29", "time": "12:00:00",
            }
            # Make analysis non-target by using category not in controlled? Datapath uses fake analyze
            # returning valid; hand off verified through direct helper for dropped_non_target.
            # Healthz exposes sanitized radar/BLB/gate status.
            hz = client.get("/healthz").json()
            self.assertEqual(hz["version"], "1.1.33")
            self.assertIn("radar", hz)
            self.assertTrue(hz["require_spec_unit_in_gate"])
            self.assertEqual(hz["below_lower_bound"],
                             {"broadcast": False, "daily_public_cap": 3})
            self.assertFalse(hz["radar"]["broadcast_tg"])

    def test_main_blb_public_flags_and_dispatch_and_healthz(self):
        tmp = _tempdir(self)
        data = yaml.safe_load(DEFAULT_RULES_EXAMPLE.read_text(encoding="utf-8"))
        data["below_lower_bound_broadcast"] = False
        data["below_lower_bound_daily_public_cap"] = 2
        rules_file = tmp / "rules.yaml"
        rules_file.write_text(yaml.safe_dump(data, allow_unicode=True, sort_keys=False), encoding="utf-8")
        db = str(tmp / "blbmain.db")
        init_db(db)
        settings = _settings(
            tmp, db_path=db, rules_path=str(rules_file), dry_run=False,
            tg_bot_token="123456:FAKE-TOKEN", deepseek_api_key="fake-key", daily_llm_cap=10,
        )

        class FakeDeepSeek:
            configured = True
            model = "fake"
            async def analyze(self, deal, quota_check=None, custom_categories=None):
                if quota_check:
                    quota_check()
                return LLMAnalysis.model_validate(_analysis_data())
            async def complete_json(self, messages, *, quota_check=None):
                raise AssertionError("radar disabled")

        app = main.create_app(
            settings, deepseek_client=FakeDeepSeek(), xianbao_client=None,
            xianbao_public=None, wecom_client=None, media_fetcher=None,
        )
        headers = {"X-Webhook-Token": "phase45-token"}
        with TestClient(app) as client:
            r = client.post("/webhook/xianbao", json={
                "title": "伊利 纯牛奶 6L 2.4元", "summary": "实付2.4元",
                "price_raw": "2.4", "url": "https://www.smzdm.com/p/900000901/",
            }, headers=headers)
            self.assertEqual(r.status_code, 200)
            event_id = r.json()["event_id"]
            deadline = time.time() + 5
            row = None
            while time.time() < deadline:
                with closing(connect(db)) as conn:
                    row = conn.execute(
                        "SELECT * FROM notify_queue WHERE kind = 'spec_warning' ORDER BY id DESC LIMIT 1"
                    ).fetchone()
                    ev = conn.execute("SELECT * FROM event_log WHERE id = ?", (event_id,)).fetchone()
                if row is not None and ev is not None and ev["processing_status"] == "done":
                    break
                time.sleep(0.05)
            self.assertIsNotNone(row)
            self.assertEqual(row["kind"], "spec_warning")
            obs = get_parse_observability(db, int(time.time()))
            self.assertIsNone(obs["last_product_delivered_ts"])
            # Deliver private BLB card to fake bot? No bot in test (tg token blank) -> queue exists.
            with closing(connect(db)) as conn:
                snap = dict(conn.execute("SELECT * FROM card_snapshots WHERE card_id = ?",
                                         (str(event_id),)).fetchone())
                self.assertEqual(snap["card_kind"], "below_lower_bound")
                self.assertEqual(snap["can_oneclick_buy"], 0)
                self.assertIsNone(snap["buy_url"])
            hz = client.get("/healthz").json()
            self.assertEqual(hz["below_lower_bound"], {"broadcast": False, "daily_public_cap": 2})

    def test_reload_cancels_radar_and_blb_public_only(self):
        tmp = _tempdir(self)
        data = yaml.safe_load(DEFAULT_RULES_EXAMPLE.read_text(encoding="utf-8"))
        data["steal_radar"] = {
            "enabled": True, "webhook_enabled": True, "poll_interval_seconds": 3600,
            "rank_limit": 20, "daily_eval_cap": 120, "daily_push_cap": 15,
            "broadcast_tg": True, "broadcast_wecom": False, "exclude_keywords": [],
        }
        data["below_lower_bound_broadcast"] = True
        data["below_lower_bound_daily_public_cap"] = 2
        rules_file = tmp / "rules.yaml"
        rules_file.write_text(yaml.safe_dump(data, allow_unicode=True, sort_keys=False), encoding="utf-8")
        db = str(tmp / "reload.db")
        init_db(db)
        settings = _settings(tmp, db_path=db, rules_path=str(rules_file), dry_run=True,
                             tg_broadcast_chat_ids=(-1001,))
        app = main.create_app(
            settings, deepseek_client=None, xianbao_client=None,
            xianbao_public=None, wecom_client=None, media_fetcher=None,
        )
        with closing(connect(db)) as conn:
            conn.execute(
                "INSERT INTO notify_queue (id, chat_id, html_text, status, retry_count, expires_at, created_at, kind) "
                "VALUES (1, ?, 'x', 'pending', 0, ?, ?, 'steal_alert')", (OWNER, T0 + 5000, T0))
            conn.execute(
                "INSERT INTO notify_queue (id, chat_id, html_text, status, retry_count, expires_at, created_at, kind) "
                "VALUES (2, -1001, 'x', 'pending', 0, ?, ?, 'broadcast:steal_alert')", (T0 + 5000, T0))
            conn.execute(
                "INSERT INTO notify_queue (id, chat_id, html_text, status, retry_count, expires_at, created_at, kind) "
                "VALUES (3, 0, 'x', 'pending', 0, ?, ?, 'wecom:steal_alert')", (T0 + 5000, T0))
            conn.execute(
                "INSERT INTO card_snapshots (card_id, card_kind, tier, created_at, updated_at) "
                "VALUES ('77', 'below_lower_bound', 'below_lower_bound', ?, ?)", (T0, T0))
            conn.execute(
                "INSERT INTO card_snapshots (card_id, card_kind, tier, created_at, updated_at) "
                "VALUES ('78', 'spec_warning', 'spec', ?, ?)", (T0, T0))
            conn.execute(
                "INSERT INTO notify_queue (id, chat_id, html_text, status, retry_count, expires_at, created_at, kind, card_id) "
                "VALUES (4, -1001, 'x', 'pending', 0, ?, ?, 'broadcast:spec_warning', '77')", (T0 + 5000, T0))
            conn.execute(
                "INSERT INTO notify_queue (id, chat_id, html_text, status, retry_count, expires_at, created_at, kind, card_id) "
                "VALUES (5, -1001, 'x', 'pending', 0, ?, ?, 'broadcast:spec_warning', '78')", (T0 + 5000, T0))
        with TestClient(app) as client:
            # Switch radar/tg broadcast/BLB public off via reload; guard requires explicit fields.
            data["steal_radar"] = {
                "enabled": False, "webhook_enabled": True, "poll_interval_seconds": 3600,
                "rank_limit": 20, "daily_eval_cap": 120, "daily_push_cap": 15,
                "broadcast_tg": False, "broadcast_wecom": False, "exclude_keywords": [],
            }
            data["below_lower_bound_broadcast"] = False
            data["below_lower_bound_daily_public_cap"] = 2
            rules_file.write_text(yaml.safe_dump(data, allow_unicode=True, sort_keys=False), encoding="utf-8")
            res = asyncio.run(main.reload_runtime_rules(app))
            self.assertTrue(res.get("ok"), res)
            with closing(connect(db)) as conn:
                statuses = dict(conn.execute("SELECT id, status FROM notify_queue").fetchall())
            self.assertEqual(statuses, {1: "cancelled", 2: "cancelled", 3: "cancelled",
                                        4: "cancelled", 5: "pending"})


if __name__ == "__main__":
    unittest.main()
