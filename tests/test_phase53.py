"""v1.1.22 regression tests: price/spec conflicts, source grounding, global exclusions.

All brands, products and rules in this file are synthetic fixtures.
"""
from __future__ import annotations

import asyncio
import copy
import json
import shutil
import sqlite3
import tempfile
import unittest
from contextlib import closing
from pathlib import Path
from types import SimpleNamespace

import yaml

from app import cards, main, watches
from app.calculator import compute_price
from app.cards import build_card_snapshot_data, render_card_caption
from app.config import DEFAULT_RULES_EXAMPLE, RuleSet, Settings, parse_rules_text
from app.db import (
    DECISION_ANALYZED,
    DECISION_DROPPED_RULE,
    DECISION_DROPPED_UNPRICEABLE,
    commit_event_outcome,
    connect,
    ingest_webhook_deal,
    init_db,
    insert_event,
)
from app.deal_validation import (
    GLOBAL_EXCLUDED_REASON,
    PRICE_SCOPE_CONFLICT,
    PRICE_SPEC_AMBIGUOUS,
    PRICE_SPEC_CONFLICT,
    detect_pre_model_price_conflict,
    global_product_exclusion_reason,
    match_global_product_exclusion,
    sanitize_purchase_fields,
    validate_price_fields,
    validate_steal_text_grounding,
)
from app.llm_parser import LLMAnalysis
from app.models import RawDeal
from app.notifications import NotificationDispatcher
from app.pipeline import evaluate_analysis, persist_analysis_side_effects
from app.prefilter import evaluate_gates
from app.steal_radar import is_radar_candidate, validate_steal_model_output
from app.wecom import (
    WECOM_FORMAT_VERSION,
    build_wecom_product_notification,
    render_wecom_steal_card,
    wecom_binding_fingerprint,
)

T0 = 1_800_000_000
OWNER = 42
GROUP = -1001234567890
CORP = "ww1234567890abcdef"
AGENT = 1000002
SECRET = "test-wecom-value-123"
CLEAN = "合成-清洁液"
ICE = "合成-冰淇淋"


def _tempdir(case: unittest.TestCase) -> Path:
    path = Path(tempfile.mkdtemp(prefix="deal-monitor-p53-"))
    case.addCleanup(lambda: shutil.rmtree(path, True))
    return path


def _raw_rules_data(*, global_cfg: dict | None = None) -> dict:
    data = {
        "custom_categories": {
            CLEAN: {
                "unit_mode": "jin_or_liter",
                "range": [0.5, 300.0],
                "baseline": 50.0,
                "import_only": False,
                "report_group": "合成清洁",
                "description": "合成清洁液测试",
            },
            ICE: {
                "unit_mode": "jin",
                "range": [1.0, 200.0],
                "baseline": 22.0,
                "import_only": False,
                "report_group": "合成冻品",
                "description": "合成冰淇淋测试",
                "series_bindings": {
                    "乐可": {"parent": "禾伊", "required_title": "经典乐可"},
                },
            },
        },
        "category_allowed_brands": {
            CLEAN: ["甲牌", "样牌"],
            ICE: ["八可", "明可", "乐可", "达小"],
        },
        "category_blocked_terms": {
            CLEAN: ["坏词"],
            ICE: ["坏牌", "Bad"],
        },
        "brand_aliases": {
            "乐可": ["KroTest", "经典乐可", "禾伊 经典乐可"],
        },
        "dairy_import_only": False,
        "strict_brand_whitelist": False,
    }
    if global_cfg is not None:
        data["global_product_exclusions"] = global_cfg
    return data


def _global_cfg() -> dict:
    return {
        "terms": ["甲牛", "Acme", "乙麦", "酥皮"],
        "series_only": {
            "category": ICE,
            "brand": "乐可",
            "parent_aliases": ["HeYi"],
        },
        "frozen_raw_pork": True,
    }


def _rules(*, global_cfg: dict | None = None) -> RuleSet:
    return RuleSet.from_dict(_raw_rules_data(global_cfg=global_cfg))


def _settings(tmp: Path, **overrides) -> Settings:
    data = dict(
        dry_run=False,
        webhook_token="phase53-token",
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
        wecom_to_users=("Alice", "Bob"),
        wecom_proxy_url="",
    )
    data.update(overrides)
    return Settings(**data)


def _analysis_data(**overrides) -> dict:
    data = {
        "is_target_deal": True,
        "category": CLEAN,
        "brand": "甲牌",
        "series_or_product": "清洁液",
        "brand_tier": "other",
        "platform": "合成商城",
        "price_scope": "order_total",
        "price_already_after_rebate": False,
        "final_cash_price": 95.0,
        "rebate_scope": "none",
        "rebate_cash_value": 0,
        "rebate_points_text": None,
        "rebate_desc": "",
        "unit_spec_value": 600,
        "unit_spec_unit": "ml",
        "packs_per_item": 2,
        "buy_quantity": 1,
        "tissue_layers": None,
        "tissue_size": None,
        "is_genuine_import": False,
        "import_origin_evidence": None,
        "evidence_quotes": ["95元"],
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


def _deal(title: str, summary: str = "", **overrides) -> RawDeal:
    data = {
        "source": "xianbao_haodan",
        "title": title,
        "summary": summary,
        "content": f"{title}\n{summary}".strip(),
        "category_raw": "合成线报-食品",
        "price_raw": "95",
        "url": "https://www.smzdm.com/p/900530001/",
    }
    data.update(overrides)
    return RawDeal(**data)


def _counts(db_path: str) -> dict[str, int]:
    with closing(connect(db_path)) as conn:
        return {
            table: int(conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0])
            for table in (
                "price_history",
                "price_memory_observations",
                "product_price_memory",
                "notify_queue",
            )
        }


class QuoteConflictTests(unittest.IsolatedAsyncioTestCase):
    async def test_a1_a2_unit_price_total_and_no_side_effects(self):
        rules = _rules()
        title = "甲牌清洁液 600ml×2瓶"
        summary = "每瓶95元，两瓶实付190元"
        db_a1 = str(_tempdir(self) / "a1.db")
        init_db(db_a1)
        a1 = _analysis(price_scope="per_item", final_cash_price=95, buy_quantity=2, packs_per_item=1)
        out1 = await evaluate_analysis(
            db_path=db_a1, deal=_deal(title, summary), analysis=a1,
            now=T0, dry_run=False, chat_id=OWNER, persist=True, rules=rules,
        )
        self.assertEqual(out1.decision, DECISION_ANALYZED)
        self.assertIsNotNone(out1.calc)
        self.assertEqual(out1.calc.cash_total_cents, 19000)
        self.assertEqual(out1.calc.effective_total_cents, 19000)
        self.assertEqual(_counts(db_a1)["price_history"], 1)
        self.assertEqual(_counts(db_a1)["product_price_memory"], 1)

        db_a2 = str(_tempdir(self) / "a2.db")
        init_db(db_a2)
        a2 = _analysis(price_scope="order_total", final_cash_price=95, buy_quantity=1, packs_per_item=2)
        deal2 = _deal(title, summary)
        self.assertEqual(
            validate_price_fields(a2, title=title, summary=summary, price_raw="95", strict_single_spec=True),
            PRICE_SCOPE_CONFLICT,
        )
        out2 = await evaluate_analysis(
            db_path=db_a2, deal=deal2, analysis=a2, now=T0,
            dry_run=False, chat_id=OWNER, persist=True, rules=rules,
        )
        self.assertEqual(out2.decision, DECISION_DROPPED_UNPRICEABLE)
        self.assertEqual(out2.reason, PRICE_SCOPE_CONFLICT)
        self.assertIsNone(out2.calc)
        self.assertEqual(_counts(db_a2), {
            "price_history": 0, "price_memory_observations": 0,
            "product_price_memory": 0, "notify_queue": 0,
        })
        # Independent memory entry is also blocked.
        a2_wrong = _analysis(price_scope="order_total", final_cash_price=95, buy_quantity=1, packs_per_item=2)
        from app import price_memory
        obs = price_memory.build_price_memory_observation(
            deal=deal2, analysis=a2_wrong,
            calc=compute_price(a2_wrong, title=title, summary=summary, custom_categories=rules.custom_categories),
            custom_categories=rules.custom_categories, rules=rules,
        )
        self.assertIsNone(obs)

    async def test_a3_a4_multitier_ambiguity_and_tier_binding(self):
        rules = _rules()
        title_amb = "甲牌清洁液 600ml×2瓶或800ml×3瓶"
        self.assertEqual(
            detect_pre_model_price_conflict(title_amb, "9元起", "9"),
            PRICE_SPEC_AMBIGUOUS,
        )
        deal_amb = _deal(title_amb, "9元起", price_raw="9")
        self.assertEqual(evaluate_gates(deal_amb, rules), PRICE_SPEC_AMBIGUOUS)
        a_amb = _analysis(
            final_cash_price=9, unit_spec_value=600, packs_per_item=2, buy_quantity=1,
        )
        db = str(_tempdir(self) / "a3.db")
        init_db(db)
        out = await evaluate_analysis(
            db_path=db, deal=deal_amb, analysis=a_amb, now=T0,
            dry_run=False, chat_id=OWNER, persist=True, rules=rules,
        )
        self.assertEqual(out.decision, DECISION_DROPPED_UNPRICEABLE)
        self.assertEqual(out.reason, PRICE_SPEC_AMBIGUOUS)
        self.assertEqual(_counts(db), {
            "price_history": 0, "price_memory_observations": 0,
            "product_price_memory": 0, "notify_queue": 0,
        })

        title_tiers = "甲牌清洁液 600ml×2瓶 95元，800ml×3瓶 120元"
        self.assertIsNone(detect_pre_model_price_conflict(title_tiers, "", "95"))
        db4 = str(_tempdir(self) / "a4.db")
        init_db(db4)
        ok = await evaluate_analysis(
            db_path=db4,
            deal=_deal(title_tiers, "", price_raw="95"),
            analysis=_analysis(final_cash_price=95, unit_spec_value=600, packs_per_item=2, buy_quantity=1),
            now=T0, dry_run=False, chat_id=OWNER, persist=True, rules=rules,
        )
        self.assertEqual(ok.decision, DECISION_ANALYZED)
        self.assertEqual(ok.calc.cash_total_cents, 9500)
        db4b = str(_tempdir(self) / "a4bad.db")
        init_db(db4b)
        bad = await evaluate_analysis(
            db_path=db4b,
            deal=_deal(title_tiers, "", price_raw="95"),
            analysis=_analysis(final_cash_price=95, unit_spec_value=800, packs_per_item=3, buy_quantity=1),
            now=T0, dry_run=False, chat_id=OWNER, persist=True, rules=rules,
        )
        self.assertEqual(bad.decision, DECISION_DROPPED_UNPRICEABLE)
        self.assertEqual(bad.reason, PRICE_SPEC_CONFLICT)
        self.assertTrue(all(v == 0 for v in _counts(db4b).values()))

    async def test_a5_a6_a7_legal_conversions_rebates_and_conflicts(self):
        rules = _rules()
        title = "甲牌清洁液 600ml×2瓶"
        summary = "两瓶合计95元，每瓶47.50元买2瓶"
        for scope, price, buy, packs in (
            ("per_item", 47.5, 2, 1),
            ("per_pack", 47.5, 1, 2),
            ("order_total", 95.0, 1, 2),
        ):
            db = str(_tempdir(self) / f"a5-{scope}.db")
            init_db(db)
            out = await evaluate_analysis(
                db_path=db, deal=_deal(title, summary, price_raw="95"),
                analysis=_analysis(price_scope=scope, final_cash_price=price, buy_quantity=buy, packs_per_item=packs),
                now=T0, dry_run=False, chat_id=OWNER, persist=True, rules=rules,
            )
            self.assertEqual(out.decision, DECISION_ANALYZED, (scope, out.reason))
            self.assertEqual(out.calc.effective_total_cents, 9500)

        # A6: 27 with 3 rebate and explicit after-rebate 24 both net to 24; double-deduct rejected.
        db6 = str(_tempdir(self) / "a6.db")
        init_db(db6)
        out6 = await evaluate_analysis(
            db_path=db6,
            deal=_deal("甲牌清洁液 600ml×2瓶 售价27元另返3元", "", price_raw="27"),
            analysis=_analysis(
                final_cash_price=27, rebate_scope="order_total", rebate_cash_value=3,
                price_already_after_rebate=False,
            ),
            now=T0, dry_run=False, chat_id=OWNER, persist=True, rules=rules,
        )
        self.assertEqual(out6.decision, DECISION_ANALYZED)
        self.assertEqual(out6.calc.effective_total_cents, 2400)
        out6b = await evaluate_analysis(
            db_path=db6,
            deal=_deal("甲牌清洁液 600ml×2瓶 已返后24元", "", price_raw="24"),
            analysis=_analysis(
                final_cash_price=24, rebate_scope="order_total", rebate_cash_value=0,
                price_already_after_rebate=True,
            ),
            now=T0 + 60, dry_run=False, chat_id=OWNER, persist=True, rules=rules,
        )
        self.assertEqual(out6b.decision, DECISION_ANALYZED)
        self.assertEqual(out6b.calc.effective_total_cents, 2400)
        db6c = str(_tempdir(self) / "a6bad.db")
        init_db(db6c)
        bad6 = await evaluate_analysis(
            db_path=db6c,
            deal=_deal("甲牌清洁液 600ml×2瓶 已返后24元", "", price_raw="24"),
            analysis=_analysis(
                final_cash_price=27, price_already_after_rebate=True,
                rebate_scope="order_total", rebate_cash_value=3,
            ),
            now=T0, dry_run=False, chat_id=OWNER, persist=True, rules=rules,
        )
        self.assertEqual(bad6.decision, DECISION_DROPPED_UNPRICEABLE)
        self.assertEqual(bad6.reason, PRICE_SCOPE_CONFLICT)

        # A7: capacity mismatch is rejected; missing spec remains an ordinary old behavior.
        db7 = str(_tempdir(self) / "a7.db")
        init_db(db7)
        badcap = await evaluate_analysis(
            db_path=db7, deal=_deal("甲牌清洁液 600ml×2瓶 95元", "", price_raw="95"),
            analysis=_analysis(unit_spec_value=500, unit_spec_unit="ml"),
            now=T0, dry_run=False, chat_id=OWNER, persist=True, rules=rules,
        )
        self.assertEqual(badcap.decision, DECISION_DROPPED_UNPRICEABLE)
        self.assertEqual(badcap.reason, PRICE_SPEC_CONFLICT)
        self.assertTrue(all(v == 0 for v in _counts(db7).values()))

        # Coupon/historical/limit/gift numbers do not become current cash or purchase quantity.
        source = "甲牌清洁液 600ml×2瓶 原价199元，领10元券，券后27元，限购3件，买2送1"
        good = _analysis(
            final_cash_price=27, unit_spec_value=600, packs_per_item=2, buy_quantity=1,
        )
        self.assertIsNone(validate_price_fields(
            good, title="甲牌清洁液 600ml×2瓶", summary=source, strict_single_spec=True,
        ))
        for wrong in (
            _analysis(final_cash_price=199, unit_spec_value=600, packs_per_item=2),
            _analysis(final_cash_price=10, unit_spec_value=600, packs_per_item=2),
        ):
            self.assertEqual(
                validate_price_fields(
                    wrong, title="甲牌清洁液 600ml×2瓶", summary=source, strict_single_spec=True,
                ),
                PRICE_SCOPE_CONFLICT,
            )

    async def test_a8_persist_delayed_reprice_and_watch_radar_guards(self):
        from app import price_memory
        rules = _rules()
        title = "甲牌清洁液 600ml×2瓶"
        summary = "每瓶95元，两瓶实付190元"
        conflict_a = _analysis(price_scope="order_total", final_cash_price=95, buy_quantity=2, packs_per_item=1)
        deal = _deal(title, summary)
        db = str(_tempdir(self) / "a8.db")
        init_db(db)
        out = await evaluate_analysis(
            db_path=db, deal=deal, analysis=conflict_a, now=T0,
            dry_run=False, chat_id=OWNER, persist=False, rules=rules,
        )
        self.assertEqual(out.decision, DECISION_DROPPED_UNPRICEABLE)
        self.assertEqual(out.reason, PRICE_SCOPE_CONFLICT)
        self.assertEqual(_counts(db), {
            "price_history": 0, "price_memory_observations": 0,
            "product_price_memory": 0, "notify_queue": 0,
        })
        # Even a stale analyzed outcome with a valid-looking calc is blocked inside persist.
        calc = compute_price(conflict_a, title=title, summary=summary, custom_categories=rules.custom_categories)
        fake_outcome = SimpleNamespace(
            decision=DECISION_ANALYZED, reason="ok", calc=calc,
            ledger_action="", price_history_id=None,
        )
        persisted = persist_analysis_side_effects(
            db, deal=deal, analysis=conflict_a, outcome=fake_outcome, now=T0,
            rules=rules, custom_categories=rules.custom_categories,
        )
        self.assertIsNone(persisted.calc)
        self.assertEqual(_counts(db)["price_history"], 0)
        self.assertEqual(_counts(db)["product_price_memory"], 0)
        self.assertIsNone(price_memory.build_price_memory_observation(
            deal=deal, analysis=conflict_a, calc=calc,
            custom_categories=rules.custom_categories, rules=rules,
        ))
        # Reprice contradiction helper treats explicit conflict as counter-evidence.
        self.assertTrue(main._reprice_contradicts(out))

        # Pre-model conflict never enters watch or radar side channels.
        amb_deal = _deal("甲牌清洁液 600ml×2瓶或800ml×3瓶", "9元起", price_raw="9")
        watch_result = watches.handle_webhook_watch_alerts(
            db, title=amb_deal.title, summary=amb_deal.summary,
            content=amb_deal.content, price_raw=amb_deal.price_raw,
            rules=rules, dry_run=False, owner_chat_id=OWNER, now=T0,
        )
        self.assertEqual(watch_result.get("queued", 0), 0)
        self.assertEqual(watch_result.get("skipped"), PRICE_SPEC_AMBIGUOUS)
        radar_rules = _rules(global_cfg=_global_cfg())
        radar_rules.steal_radar = {"enabled": True, "webhook_enabled": True}
        banned = _deal("甲牛 冰淇淋 9.9元", price_raw="9.9")
        self.assertFalse(is_radar_candidate(banned, radar_rules, "dropped_gate"))
        self.assertFalse(is_radar_candidate(amb_deal, radar_rules, "dropped_gate"))

        # Ingest maps global exclusion to dropped_rule (never dropped_gate) and no queue.
        db2 = str(_tempdir(self) / "a8-ingest.db")
        init_db(db2)
        from app.prefilter import evaluate
        banned_deal = _deal("甲牛 冰淇淋 9.9元", price_raw="9.9")
        ing = ingest_webhook_deal(
            db2, deal=banned_deal, prefilter=evaluate(banned_deal, radar_rules),
            gate_reason=evaluate_gates(banned_deal, radar_rules),
            dedup_key="phase53-ingest-banned", window_seconds=3600, now=T0,
            llm_enabled=True, rules=radar_rules,
        )
        self.assertEqual(ing.decision, DECISION_DROPPED_RULE)
        self.assertEqual(ing.reason, GLOBAL_EXCLUDED_REASON)
        self.assertFalse(ing.pending)
        self.assertEqual(_counts(db2)["notify_queue"], 0)


class GroundingTests(unittest.TestCase):
    def _source(self) -> str:
        return "甲牌清洁液 600ml×2瓶，两瓶合计27元，限新客"

    def _raw(self, **overrides) -> dict:
        data = {
            "is_mega_deal": True,
            "deal_type": "brand_steal",
            "confidence": "high",
            "brand": "甲牌",
            "item_name": "清洁液",
            "category_tag": "清洁",
            "price_highlight": "27元",
            "why_worth": "27元好价",
            "how_to_buy": "",
        }
        data.update(overrides)
        return data

    def test_b1_b3_b5_amount_eligibility_and_safety_ordering(self):
        candidate = {
            "title": self._source(),
            "snippet": self._source(),
            "content": self._source(),
            "source": "xianbao_haodan",
            "category_raw": "合成",
            "price_raw": "27",
            "history_low": "历史低价",
        }
        valid, reason = validate_steal_model_output(self._raw(), candidate)
        self.assertEqual(reason, "ok")
        self.assertIsNotNone(valid)
        self.assertIn("限新客", valid["why_worth"])

        # B1: numbers copied from bottle count/history do not prove the current price.
        for price_highlight in ("两瓶共2元", "8元"):
            alert, why = validate_steal_model_output(
                self._raw(price_highlight=price_highlight), candidate
            )
            self.assertIsNone(alert)
            self.assertEqual(why, "ungrounded_numeric_claim")

        # B3: contradictory universal claims reject; omission is repaired with source restriction.
        for why_text in ("27元好价，所有人可买", "27元好价，老客也享"):
            alert, why = validate_steal_model_output(
                self._raw(why_worth=why_text), candidate
            )
            self.assertIsNone(alert)
            self.assertEqual(why, "eligibility_conflict")
        omitted, _ = validate_steal_model_output(
            self._raw(why_worth="27元大漏好价"), candidate
        )
        self.assertIsNotNone(omitted)
        self.assertTrue(omitted["why_worth"].startswith("限新客"))

        # B5: role swaps reject, legal coupon/full-reduction/discount semantics survive.
        alert, _ = validate_steal_model_output(
            self._raw(price_highlight="3元", why_worth="券27元", how_to_buy=""),
            {**candidate, "title": "甲牌清洁液 两瓶27元，券3元",
             "snippet": "甲牌清洁液 两瓶27元，券3元", "content": "两瓶27元，券3元"},
        )
        self.assertIsNone(alert)
        legal_src = "甲牌清洁液 600ml×2瓶 领10元券，满100减20，2件8折，两瓶实付27元，限新客"
        legal_cand = {**candidate, "title": legal_src, "snippet": legal_src, "content": legal_src}
        for highlight, why in (
            ("10元券", "券10元"),
            ("满100减20", "满减20元"),
            ("2件8折", "8折好价"),
        ):
            ok, why_reason = validate_steal_model_output(
                self._raw(price_highlight=highlight, why_worth=f"{why}；27元"), legal_cand,
            )
            self.assertEqual(why_reason, "ok", (highlight, why_reason))
            self.assertIsNotNone(ok)
        # Existing URL/contact checks stay ahead of semantic grounding.
        for patch, expected in (
            ({"why_worth": "9元 点击 https://evil.example/x"}, "model_url_forbidden"),
            ({"how_to_buy": "加微信 abc"}, "model_contact_forbidden"),
        ):
            bad = self._raw(**patch)
            alert, why = validate_steal_model_output(bad, candidate)
            self.assertIsNone(alert)
            self.assertEqual(why, expected)

    def test_b2_b4_b6_steps_restrictions_cards_and_wecom_consistency(self):
        candidate = {
            "title": self._source(),
            "snippet": self._source(),
            "content": self._source(),
            "source": "xianbao_haodan",
            "category_raw": "合成",
            "price_raw": "27",
            "url": "https://new.xianbao.fun/haodan/900530101.html",
        }
        # B2: unsupported coupon/amount steps are removed; no step is invented from source text.
        for step in ("先领取10元券再下单", "先领券"):
            alert, why = validate_steal_model_output(self._raw(how_to_buy=step), candidate)
            self.assertEqual(why, "ok")
            self.assertEqual(alert["how_to_buy"], "")
            card = render_wecom_steal_card({**alert, "source_label": "合成"}, url=candidate["url"])
            self.assertIsNotNone(card)
            self.assertNotIn(step, card["description"])
            self.assertNotIn("领券", card["description"])
            self.assertIn("限新客", card["description"])

        # B4: source explicitly shows steps; wrong model steps yield verified source steps.
        source4 = "甲牌清洁液 600ml×2瓶，先领10元券，拍2瓶，实付27元，限新客"
        cand4 = {**candidate, "title": source4, "snippet": source4, "content": source4}
        alert4, why4 = validate_steal_model_output(
            self._raw(
                price_highlight="27元", why_worth="27元好价",
                how_to_buy="先领20元券，拍3瓶",
            ),
            cand4,
        )
        self.assertEqual(why4, "ok")
        self.assertIn("10元券", alert4["how_to_buy"])
        self.assertIn("拍2瓶", alert4["how_to_buy"])
        self.assertNotIn("20元", alert4["how_to_buy"])
        self.assertNotIn("拍3瓶", alert4["how_to_buy"])

        # Ordinary card snapshot uses the same sanitized fields; WeCom prefers buy_steps_json.
        deal = _deal(self._source(), "", price_raw="27")
        deal_with_meta = deal.model_copy(update={"url": "https://www.smzdm.com/p/900530010/"})
        analysis = _analysis(
            category=CLEAN, brand="甲牌", series_or_product="清洁液",
            final_cash_price=27.0, unit_spec_value=600, packs_per_item=2,
            how_to_buy="先领取10元券再下单",
        )
        rules = _rules()
        calc = compute_price(
            analysis, title=deal_with_meta.title, summary=deal_with_meta.summary,
            custom_categories=rules.custom_categories,
        )
        snap = build_card_snapshot_data(
            card_id="5301", event_id=5301, chat_id=OWNER,
            deal=deal_with_meta, analysis=analysis, calc=calc, tier="normal",
            card_kind="deal", now=T0,
        )
        self.assertEqual(snap["how_to_buy"], "")
        self.assertEqual(json.loads(snap["buy_steps_json"]), [])
        caption = render_card_caption(snap)
        self.assertNotIn("先领取10元券", caption)
        self.assertNotIn("领券", caption)
        # Explicit source steps are trusted and synchronized in both snapshot fields.
        snap_steps = build_card_snapshot_data(
            card_id="5302", event_id=5302, chat_id=OWNER,
            deal=deal_with_meta, analysis=analysis, calc=calc, tier="normal",
            card_kind="deal", now=T0,
            source_media={"buy_steps": ["先领10元券", "拍2瓶"]},
        )
        self.assertEqual(snap_steps["how_to_buy"], "先领10元券；拍2瓶")
        self.assertEqual(json.loads(snap_steps["buy_steps_json"]), ["先领10元券", "拍2瓶"])
        settings = _settings(_tempdir(self))
        note = build_wecom_product_notification(snap_steps, settings, kind="normal")
        meta = json.loads(note["reply_markup_json"])["wecom"]
        self.assertIn("先领10元券；拍2瓶", meta["description"])
        self.assertNotIn("领取10元券", meta["description"])

        # Long critical restriction is not truncated into an opposite meaning.
        long_text = "先领一张需要反复确认的优惠券再下单" * 5 + "仅限新客，拍2瓶"
        safe, truncated = cards._safe_truncate_step(long_text, 44)
        self.assertTrue(truncated)
        self.assertIn("仅限新客", safe)

    def test_frozen_raw_pork_and_synthetic_exclusions(self):
        rules = _rules(global_cfg=_global_cfg())
        # C1-style direct terms / brand binding.
        for title in (
            "甲牛冰淇淋 500g 29.9元",
            "Acme纯奶 250ml×24盒 39.9元",
            "乙麦 莜面 500g",
            "酥皮 30张",
            "甲牛 经典乐可 雪糕",
            "禾伊 乐可 抹茶雪糕",
            "KroTest 雪糕",
            "禾伊 非经典乐可 雪糕",
        ):
            self.assertEqual(
                global_product_exclusion_reason(title=title, rules=rules),
                GLOBAL_EXCLUDED_REASON,
                title,
            )
        for title in (
            "冷冻猪五花肉 500g",
            "冷冻猪肉 500g",
            "冷冻猪排骨 500g",
            "猪里脊 冷冻 500g",
        ):
            self.assertEqual(
                global_product_exclusion_reason(title=title, rules=rules),
                GLOBAL_EXCLUDED_REASON,
                title,
            )
        # C3 classic exception + C4 negatives.
        for title in (
            "禾伊 经典乐可 牛奶脆筒雪糕 70g×10支 29.9元",
            "禾伊 牛奶脆筒 经典乐可 雪糕 70g×10支 29.9元",
            "经典乐可 雪糕 70g×10支 29.9元",
        ):
            self.assertIsNone(global_product_exclusion_reason(title=title, rules=rules), title)
        for title in (
            "样牌 酸奶 非甲牛",
            "成品酥点 30个",
            "冷鲜猪肉 500g",
            "冰鲜猪肉 500g",
            "冷链配送猪肉 500g",
            "冷冻猪肉水饺 500g",
            "猪肉包子 500g",
            "培根 500g",
            "冷冻牛羊肉 500g",
            "无关商品 保鲜膜 2卷 赠酥皮",
        ):
            self.assertIsNone(global_product_exclusion_reason(title=title, rules=rules), title)
        self.assertIsNone(global_product_exclusion_reason(title="甲牛冰淇淋", rules=_rules()))
        # C2 summary-only classic does not rescue an otherwise excluded series title.
        self.assertEqual(
            global_product_exclusion_reason(
                title="禾伊 乐可 雪糕", summary="经典乐可", rules=rules,
            ),
            GLOBAL_EXCLUDED_REASON,
        )
        self.assertIsNone(
            global_product_exclusion_reason(
                title="普通雪糕", summary="赠经典乐可", rules=rules,
            )
        )


class GlobalConfigAndChannelTests(unittest.IsolatedAsyncioTestCase):
    def test_c5_config_parse_validation_and_reload_transition(self):
        base = _raw_rules_data(global_cfg=_global_cfg())
        text = yaml.safe_dump(base, allow_unicode=True, sort_keys=False)
        rules, meta = parse_rules_text(text, strict_types=True)
        cfg = rules.global_product_exclusions
        self.assertEqual(cfg["series_only"]["parent"], "禾伊")
        self.assertEqual(cfg["series_only"]["required_title"], "经典乐可")
        self.assertEqual(cfg["series_only"]["brand"], "乐可")
        self.assertTrue(cfg["frozen_raw_pork"])
        self.assertEqual(meta["global_exclusion_errors"], [])
        self.assertEqual(getattr(rules, "global_product_exclusions_warnings", []), [])

        mutations = (
            ("unknown", lambda d: d["global_product_exclusions"].update({"extra": 1})),
            ("blank", lambda d: d["global_product_exclusions"].__setitem__("terms", ["甲牛", " "])),
            ("dup", lambda d: d["global_product_exclusions"].__setitem__("terms", ["甲牛", " 甲牛 "])),
            ("strbool", lambda d: d["global_product_exclusions"].__setitem__("frozen_raw_pork", "true")),
            ("badbrand", lambda d: d["global_product_exclusions"]["series_only"].__setitem__("brand", "不存在")),
            ("missing_req", lambda d: d["custom_categories"][ICE]["series_bindings"].__setitem__("乐可", {"parent": "禾伊"})),
            ("import_only", lambda d: d["custom_categories"][ICE].__setitem__("import_only", True)),
        )
        for name, mutate in mutations:
            data = copy.deepcopy(base)
            mutate(data)
            bad_text = yaml.safe_dump(data, allow_unicode=True, sort_keys=False)
            with self.assertRaises(ValueError, msg=name):
                parse_rules_text(bad_text, strict_types=True)
            lenient, lmeta = parse_rules_text(bad_text)
            self.assertEqual(lenient.global_product_exclusions, {}, name)
            self.assertTrue(lmeta.get("global_exclusion_errors"), name)
            self.assertTrue(getattr(lenient, "global_product_exclusions_warnings", []), name)

        # Reload transition protects enabled block, terms, frozen flag, series binding/aliases.
        old_rules, old_meta = parse_rules_text(text, strict_types=True)
        old_snap = main._make_rules_snapshot(
            old_rules, rules_used="rules", rules_warning=None, meta=old_meta,
            warnings=[], source="rules",
        )
        settings = _settings(_tempdir(self))
        for name, mutate in (
            ("omit_block", lambda d: d.pop("global_product_exclusions")),
            ("drop_term", lambda d: d["global_product_exclusions"]["terms"].remove("甲牛")),
            ("drop_pork", lambda d: d["global_product_exclusions"].__setitem__("frozen_raw_pork", False)),
            ("change_binding", lambda d: d["custom_categories"][ICE]["series_bindings"]["乐可"].update({"parent": "别家"})),
            ("drop_alias", lambda d: d["global_product_exclusions"]["series_only"].__setitem__("parent_aliases", [])),
        ):
            data = copy.deepcopy(base)
            mutate(data)
            new_text = yaml.safe_dump(data, allow_unicode=True, sort_keys=False)
            new_rules, new_meta = parse_rules_text(new_text, strict_types=True)
            with self.assertRaises(ValueError, msg=name):
                main._validate_reload_transition(old_snap, old_meta, new_rules, new_meta, settings)

    async def test_c6_presend_global_reload_tg_watch_wecom_and_lock_safe(self):
        old_cfg = {
            "terms": ["乙麦"],
            "series_only": _global_cfg()["series_only"],
            "frozen_raw_pork": True,
        }
        old_rules = _rules(global_cfg=old_cfg)
        new_cfg = {**old_cfg, "terms": ["乙麦", "甲牛"]}
        new_rules = _rules(global_cfg=new_cfg)
        tmp = _tempdir(self)
        db = str(tmp / "notify.db")
        init_db(db)
        settings = _settings(tmp)
        sender_calls: list[dict] = []

        class FakeSender:
            async def send_message(self, text, **kwargs):
                sender_calls.append({"text": text, **kwargs})
                return True

            async def send_message_result(self, text, **kwargs):
                sender_calls.append({"text": text, **kwargs})
                return {"ok": True, "status": "ok", "message_id": 1}

        # TG product row: banned by latest rules -> cancelled with no sender call.
        banned_payload = json.dumps({"title": "甲牛 冰淇淋 9.9元", "summary": "神价"}, ensure_ascii=False)
        e1 = insert_event(
            db, deal=RawDeal(source="xianbao_haodan", title="甲牛 冰淇淋 9.9元", raw_payload=banned_payload),
            decision=DECISION_ANALYZED, reason="queued", now=T0,
        )
        with closing(connect(db)) as conn:
            cur = conn.execute(
                "INSERT INTO notify_queue (event_id, chat_id, html_text, status, retry_count, "
                "expires_at, created_at, kind, version) VALUES (?, ?, '旧任务', 'pending', 0, ?, ?, 'normal', 1)",
                (e1, OWNER, T0 + 3600, T0),
            )
            qid_banned = int(cur.lastrowid)
        dispatcher = NotificationDispatcher(
            db, FakeSender(), owner_chat_id=OWNER, rules_getter=lambda: new_rules,
        )
        await dispatcher.process_due(now=T0)
        with closing(connect(db)) as conn:
            row = conn.execute("SELECT status, last_error FROM notify_queue WHERE id=?", (qid_banned,)).fetchone()
        self.assertEqual(row["status"], "cancelled")
        self.assertEqual(row["last_error"], GLOBAL_EXCLUDED_REASON)
        self.assertEqual(len(sender_calls), 0)

        # Control row with non-excluded title is sent.
        allowed_payload = json.dumps({"title": "样牌 合成清洁液 9.9元", "summary": "好价"}, ensure_ascii=False)
        e2 = insert_event(
            db, deal=RawDeal(source="xianbao_haodan", title="样牌 合成清洁液 9.9元", raw_payload=allowed_payload),
            decision=DECISION_ANALYZED, reason="queued", now=T0,
        )
        with closing(connect(db)) as conn:
            cur = conn.execute(
                "INSERT INTO notify_queue (event_id, chat_id, html_text, status, retry_count, "
                "expires_at, created_at, kind, version) VALUES (?, ?, '正常任务', 'pending', 0, ?, ?, 'normal', 1)",
                (e2, OWNER, T0 + 3600, T0),
            )
            qid_ok = int(cur.lastrowid)
        await dispatcher.process_due(now=T0)
        with closing(connect(db)) as conn:
            row_ok = conn.execute("SELECT status FROM notify_queue WHERE id=?", (qid_ok,)).fetchone()
        self.assertEqual(row_ok["status"], "sent")
        self.assertEqual(len(sender_calls), 1)

        # Watch rows without event_id: patrol metadata carries original title; latest rules cancels.
        w = watches.add_watch(db, "合成关键词", 5000, T0)["watch"]
        item = {
            "title": "甲牛 冰淇淋 250g 19.9元",
            "summary": "好价",
            "url": "https://new.xianbao.fun/haodan/900530201.html",
            "price": 19.9,
        }
        # Enqueue with old rules first (simulates task accepted before hot reload).
        res = watches.enqueue_watch_alert(
            db, w, item, owner_chat_id=OWNER, broadcast_chat_ids=(GROUP,),
            now=T0, seen_identity=watches.watch_item_identity(item), rules=old_rules,
        )
        self.assertGreaterEqual(res["enqueued"], 1)
        with closing(connect(db)) as conn:
            watch_qids = [int(r["id"]) for r in conn.execute(
                "SELECT id FROM notify_queue WHERE kind IN ('watch_alert','broadcast:watch_alert')"
            )]
        sender_calls.clear()
        await dispatcher.process_due(now=T0)
        with closing(connect(db)) as conn:
            statuses = [r["status"] for r in conn.execute(
                "SELECT status FROM notify_queue WHERE id IN (%s)" % ",".join("?" * len(watch_qids)),
                watch_qids,
            )]
            watch_errors = [r["last_error"] for r in conn.execute(
                "SELECT last_error FROM notify_queue WHERE id IN (%s)" % ",".join("?" * len(watch_qids)),
                watch_qids,
            )]
        self.assertEqual(statuses, ["cancelled"] * len(watch_qids))
        self.assertTrue(all(e == GLOBAL_EXCLUDED_REASON for e in watch_errors))
        self.assertEqual(len(sender_calls), 0)

        # WeCom product row cancelled before send (after latest rules check).
        wecom_sent: list[dict] = []

        class FakeWeCom:
            _to_users = ["Alice", "Bob"]

            async def send_card(self, meta, recipients=None, pre_post_check=None, **kwargs):
                if pre_post_check is not None:
                    reason = pre_post_check()
                    if asyncio.iscoroutine(reason):
                        reason = await reason
                    if reason and reason != "wecom_recipients_changed":
                        return {"category": "cancelled", "reason": reason,
                                "accepted_count": 0, "rejected_count": 0,
                                "retry_after": None, "unknown_code": None}
                wecom_sent.append(meta)
                return {"category": "ok", "reason": "",
                        "accepted_count": len(recipients or []), "rejected_count": 0,
                        "retry_after": None, "unknown_code": None}

        e3 = insert_event(
            db, deal=RawDeal(source="xianbao_haodan", title="甲牛 冰淇淋 9.9元", raw_payload=banned_payload),
            decision=DECISION_ANALYZED, reason="queued", now=T0,
        )
        meta = {
            "version": WECOM_FORMAT_VERSION, "msgtype": "textcard", "title": "合成任务",
            "description": "合成正文", "url": "https://www.smzdm.com/p/900530001/",
            "to_users": ["Alice", "Bob"], "binding": wecom_binding_fingerprint(CORP, AGENT),
        }
        with closing(connect(db)) as conn:
            cur = conn.execute(
                "INSERT INTO notify_queue (event_id, chat_id, html_text, reply_markup_json, status, "
                "retry_count, expires_at, created_at, kind, card_id, version) "
                "VALUES (?, 0, '合成', ?, 'pending', 0, ?, ?, 'wecom:normal', ?, 1)",
                (e3, json.dumps({"wecom": meta}, ensure_ascii=False), T0 + 3600, T0, str(e3)),
            )
            qid_wc = int(cur.lastrowid)
        dispatcher_wc = NotificationDispatcher(
            db, None, wecom_client=FakeWeCom(), wecom_settings=settings,
            owner_chat_id=OWNER, rules_getter=lambda: new_rules,
        )
        await dispatcher_wc.process_due(now=T0)
        with closing(connect(db)) as conn:
            wc_row = conn.execute("SELECT status, last_error FROM notify_queue WHERE id=?", (qid_wc,)).fetchone()
        self.assertEqual(wc_row["status"], "cancelled")
        self.assertEqual(wc_row["last_error"], GLOBAL_EXCLUDED_REASON)
        self.assertEqual(len(wecom_sent), 0)

        # Lock failure during global lookup defers instead of falsely cancelling.
        e4 = insert_event(
            db, deal=RawDeal(source="xianbao_haodan", title="甲牛 冰淇淋 9.9元", raw_payload=banned_payload),
            decision=DECISION_ANALYZED, reason="queued", now=T0,
        )
        with closing(connect(db)) as conn:
            cur = conn.execute(
                "INSERT INTO notify_queue (event_id, chat_id, html_text, status, retry_count, "
                "expires_at, created_at, kind, version) VALUES (?, ?, '锁测试', 'pending', 0, ?, ?, 'normal', 1)",
                (e4, OWNER, T0 + 3600, T0),
            )
            qid_lock = int(cur.lastrowid)
        lock_dispatcher = NotificationDispatcher(
            db, FakeSender(), owner_chat_id=OWNER, rules_getter=lambda: new_rules,
        )
        original = lock_dispatcher._queue_global_invalid_sync

        def _locked(*_a, **_kw):
            raise sqlite3.OperationalError("database is locked")

        lock_dispatcher._queue_global_invalid_sync = _locked  # type: ignore[method-assign]
        await lock_dispatcher.process_due(now=T0)
        with closing(connect(db)) as conn:
            lock_row = conn.execute("SELECT status, last_error FROM notify_queue WHERE id=?", (qid_lock,)).fetchone()
        self.assertEqual(lock_row["status"], "pending")
        self.assertNotEqual(lock_row["last_error"] or "", GLOBAL_EXCLUDED_REASON)
        lock_dispatcher._queue_global_invalid_sync = original  # type: ignore[method-assign]

        # Hot-reload keep-old-snapshot behavior on omitted/broken block.
        rules_dir = tmp / "reload"
        rules_dir.mkdir()
        path = rules_dir / "rules.yaml"
        base = _raw_rules_data(global_cfg=_global_cfg())
        path.write_text(yaml.safe_dump(base, allow_unicode=True, sort_keys=False), encoding="utf-8")
        old_r, old_m = parse_rules_text(path.read_text(encoding="utf-8"), strict_types=True)
        old_snap = main._make_rules_snapshot(
            old_r, rules_used=str(path), rules_warning=None, meta=old_m,
            warnings=main._collect_rule_warnings(old_r), source="rules",
        )
        broken = copy.deepcopy(base)
        broken.pop("global_product_exclusions")
        path.write_text(yaml.safe_dump(broken, allow_unicode=True, sort_keys=False), encoding="utf-8")
        settings_r = _settings(tmp, rules_path=str(path))
        with self.assertRaises(ValueError):
            main._read_reload_candidate(path, old_snap, old_m, settings_r)
        # Existing unparseable config error preserves old snapshot in the real reload helper.
        app = SimpleNamespace(state=SimpleNamespace(
            settings=settings_r,
            rules=old_r,
            rules_snapshot=old_snap,
            rules_reload_target=path,
            rules_reload_lock=asyncio.Lock(),
            rules_warning=None,
            rules_meta=old_m,
            rules_used=str(path),
            rules_info={},
            event_rules_snapshots={},
        ))
        res = await main.reload_runtime_rules(app)
        self.assertFalse(res["ok"])
        self.assertEqual(app.state.rules.global_product_exclusions["terms"], _global_cfg()["terms"])


if __name__ == "__main__":
    unittest.main()
