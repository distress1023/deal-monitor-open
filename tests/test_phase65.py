"""v1.1.34 synthetic regression tests: redacted cover warnings, empty buy-step
stub cleanup, and opt-in scored steal-radar mode.

All brands, products, rules and recipients in this file are synthetic fixtures.
"""
from __future__ import annotations

import asyncio
import copy
import json
import shutil
import tempfile
import unittest
from contextlib import closing
from pathlib import Path
from types import SimpleNamespace as NS
from unittest import mock

import app
from app import main, steal_radar
from app.cards import _load_buy_steps
from app.config import RuleSet, parse_rules_text
from app.db import init_db, write_steal_baseline
from app.deal_validation import strip_empty_buy_step_stubs
from app.llm_parser import STEAL_SCORED_SYSTEM_PROMPT, STEAL_SYSTEM_PROMPT
from app.models import RawDeal
from app.steal_radar import (
    StealRadarManager,
    build_steal_messages,
    build_steal_tg_html,
    is_radar_candidate,
    validate_steal_model_output,
)
from app.wecom import _desc_line5, render_wecom_steal_card
import test_phase48 as p48

T0 = 1_800_000_000
OWNER = 42
SECRET_URL = "https://evil.example/test-secret-token-123?token=test-secret-token-123"


def _tempdir(case: unittest.TestCase) -> Path:
    path = Path(tempfile.mkdtemp(prefix="deal-monitor-p65-"))
    case.addCleanup(lambda: shutil.rmtree(path, True))
    return path


def _candidate(
    index: int,
    *,
    brand: str = "合成牌",
    item: str = "合成清洁液",
    cat: str = "合成清洁",
    price: str = "27",
    title_suffix: str = "",
    summary: str | None = None,
    price_raw: str | None = None,
    source: str = "xianbao_haodan",
) -> dict:
    title = f"{brand} {item} 500ml 实付{price}元 下单1件 {title_suffix}".strip()
    snippet = summary if summary is not None else f"实付{price}元 下单1件"
    return {
        "identity": f"synth:{index}",
        "url": f"https://new.xianbao.fun/haodan/{900650000 + index}.html",
        "title": title,
        "original_title": title,
        "snippet": snippet,
        "original_snippet": snippet,
        "content": snippet,
        "summary": snippet,
        "source": source,
        "category_raw": "合成线报",
        "price_raw": price if price_raw is None else price_raw,
        "history_low": "",
        "published_text": "刚刚",
    }


def _raw(
    *,
    brand: str = "合成牌",
    item: str = "合成清洁液",
    cat: str = "合成清洁",
    price: str = "27",
    score=8,
    is_mega=True,
    **overrides,
) -> dict:
    data = {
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
    data.update(overrides)
    return data


class WeComCoverWarningTests(unittest.IsolatedAsyncioTestCase):
    async def test_cover_degrade_warning_is_present_and_redacted(self):
        cases = (
            ("rate_limit", {"category": "rate_limit", "reason": "wecom_cover_rate_limited:429", "retry_after": 10, "code": 429},
             "category=rate_limit", "reason=wecom_cover_rate_limited:429", "code=429"),
            ("permanent", {"category": "permanent", "reason": "wecom_cover_permanent:500", "code": 500},
             "category=permanent", "reason=wecom_cover_permanent:500", "code=500"),
            ("ambiguous-bool", {"category": "ambiguous", "reason": "wecom_cover_transport", "code": True},
             "category=ambiguous", "reason=wecom_cover_transport", "code=None"),
            ("retry-string", {"category": "retry", "reason": "wecom_cover_retry", "code": "503"},
             "category=retry", "reason=wecom_cover_retry", "code=None"),
            ("invalid-url", {"category": "ok", "url": SECRET_URL},
             "category=ok", "reason=invalid_hosted_url", "code=None"),
        )
        for label, upload_result, *needles in cases:
            with self.subTest(label=label):
                tmp = p48._tempdir(self)
                dbp = str(tmp / f"{label}.db")
                init_db(dbp)
                settings = p48._settings(tmp, db_path=dbp)
                clock = p48.FakeClock(100.0)
                runtime = p48.WeComCoverRuntime(clock=clock)
                self.addCleanup(runtime.shutdown)
                sent: list[dict] = []

                class FakeClient:
                    async def send_card(self, meta, recipients=None, pre_post_check=None):
                        sent.append(dict(meta))
                        return {"category": "ok", "accepted_count": 1, "rejected_count": 0}

                    async def upload_image(self, data, *, pre_post_check=None, deadline=None):
                        if pre_post_check is not None:
                            pre = await pre_post_check()
                            if pre:
                                return {"category": "cancelled", "reason": pre}
                        return dict(upload_result)

                markup = p48._cover_markup()
                qid = p48._insert_pending_wecom(
                    dbp, markup=markup, now=p48.T0, expires_at=p48.T0 + 7200
                )
                runtime.pending_store.put(
                    (qid, 1, 1, "1", p48.parse_wecom_queue_envelope(markup)["meta"]["picurl"]),
                    p48._jpeg(),
                )
                dispatcher = p48.NotificationDispatcher(
                    dbp, sender=None, wecom_client=FakeClient(), wecom_settings=settings,
                    rules_getter=lambda: p48._cover_rules("poster_v2", 10, 20),
                    cover_runtime=runtime, cover_wall_clock=lambda: p48.T0 + 5,
                    cover_clock=clock,
                )
                with self.assertLogs("deal_monitor.notify", level="WARNING") as captured:
                    actions = await dispatcher._process_wecom_due(p48.T0 + 5)
                self.assertEqual(actions, [f"wecom_sent:{qid}"])
                joined = "\n".join(captured.output)
                target = [line for line in captured.output if "WeCom 海报封面上传降级" in line]
                self.assertEqual(len(target), 1, captured.output)
                line = target[0]
                self.assertIn(f"qid={qid}", line)
                for needle in needles:
                    self.assertIn(needle, line)
                self.assertNotIn(SECRET_URL, joined)
                self.assertNotIn("test-secret-token-123", joined)
                self.assertNotIn(p48.SECRET, joined)
                self.assertIn("WeCom 海报封面上传降级", joined)
                if label == "invalid-url":
                    self.assertEqual(
                        sent[-1]["picurl"],
                        p48.parse_wecom_queue_envelope(markup)["meta"]["picurl"],
                    )


class BuyStepStubCleanupTests(unittest.TestCase):
    def test_strip_empty_stub_variants_and_boundaries(self):
        all_stubs = (
            "加购:; 去购买:；下单链接:；领券链接:；直达链接:；购买链接:；直达购买:；"
            "订单截图(点击放大):；订单截图（点击放大）：；订单截图:；"
        )
        self.assertEqual(strip_empty_buy_step_stubs(all_stubs), "")
        self.assertEqual(
            strip_empty_buy_step_stubs("加购:; 先领10元券；去购买:；拍2瓶；订单截图（点击放大）:；"),
            "先领10元券；拍2瓶",
        )
        self.assertEqual(
            strip_empty_buy_step_stubs("去购买: 领券:满10减5；订单截图(点击放大): 实付:30元"),
            "领券:满10减5；实付:30元",
        )
        for text in (
            "加购: 立即抢购",
            "去购买: 点击这里",
            "订单截图(点击放大): 查看图片",
            "加购",
            "去购买",
        ):
            with self.subTest(keep=text):
                self.assertEqual(strip_empty_buy_step_stubs(text), text)
        self.assertEqual(strip_empty_buy_step_stubs(";; ；； ; ； 拍2瓶 ;； "), "拍2瓶")
        self.assertEqual(strip_empty_buy_step_stubs("先领券；；再下单； ; "), "先领券；再下单")
        self.assertEqual(strip_empty_buy_step_stubs(None), "")

    def test_cards_and_wecom_apply_cleanup_and_fallback(self):
        snap = {
            "buy_steps_json": json.dumps(
                ["加购:;", "去购买:；先领10元券；", "订单截图(点击放大):;", "拍2瓶；；"],
                ensure_ascii=False,
            ),
            "how_to_buy": "加购:",
        }
        self.assertEqual(_load_buy_steps(snap), ["先领10元券", "拍2瓶"])
        snap_fallback = {
            "buy_steps_json": json.dumps(["加购:;", "去购买:；"], ensure_ascii=False),
            "how_to_buy": "订单截图(点击放大):；拍2瓶",
        }
        self.assertEqual(_load_buy_steps(snap_fallback), ["拍2瓶"])
        snap_negative = {
            "buy_steps_json": json.dumps(["加购: 立即抢购", "去购买: 点击这里"], ensure_ascii=False),
            "how_to_buy": "拍2瓶",
        }
        self.assertEqual(_load_buy_steps(snap_negative), ["加购: 立即抢购", "去购买: 点击这里"])
        snap_empty = {
            "buy_steps_json": json.dumps(["加购:;", "订单截图:；"], ensure_ascii=False),
            "how_to_buy": "去购买:",
            "purchase_restrictions": "",
        }
        self.assertEqual(_load_buy_steps(snap_empty), [])
        self.assertIsNone(_desc_line5(snap_empty))

        wx = _desc_line5({
            "buy_steps_json": json.dumps(
                ["加购:；", "先领10元券；；", "去购买:;", "拍2瓶"], ensure_ascii=False
            ),
            "how_to_buy": "加购:",
            "purchase_restrictions": "",
        })
        self.assertIsNotNone(wx)
        self.assertIn("先领10元券", wx)
        self.assertIn("拍2瓶", wx)
        self.assertNotIn("加购:", wx)
        self.assertNotIn("去购买:", wx)
        self.assertNotIn("；；", wx)

        wx_fallback = _desc_line5({
            "buy_steps_json": json.dumps(["加购:;", "订单截图:；"], ensure_ascii=False),
            "how_to_buy": "去购买:；拍2瓶",
            "purchase_restrictions": "",
        })
        self.assertIsNotNone(wx_fallback)
        self.assertIn("拍2瓶", wx_fallback)
        self.assertNotIn("去购买:", wx_fallback)
        wx_restriction = _desc_line5({
            "buy_steps_json": json.dumps(["加购:;"], ensure_ascii=False),
            "how_to_buy": "加购:",
            "purchase_restrictions": "限合成会员",
        })
        self.assertIn("限合成会员", wx_restriction or "")
        self.assertNotIn("怎么买", wx_restriction or "")


class ScoredConfigAndEligibilityTests(unittest.TestCase):
    def test_defaults_old_config_and_config_validation(self):
        r1 = RuleSet()
        r2 = RuleSet()
        self.assertEqual(r1.steal_radar["mode"], "strict")
        self.assertEqual(r1.steal_radar["score_min"], 8)
        self.assertEqual(r1.steal_radar["score_hourly_cap"], 10)
        self.assertEqual(r1.steal_radar["score8_interval_minutes"], 15)
        self.assertEqual(r1.steal_radar["score8_category_hourly_cap"], 2)
        self.assertEqual(r1.steal_radar["bypass_trigger_sources"], [])
        r1.steal_radar["bypass_trigger_sources"].append("xianbao_haodan")
        self.assertEqual(r2.steal_radar["bypass_trigger_sources"], [])

        old_rules = RuleSet.from_dict({"steal_radar": {
            "enabled": True, "webhook_enabled": True, "poll_interval_seconds": 180,
            "rank_limit": 20, "daily_eval_cap": 120, "daily_push_cap": 15,
            "broadcast_tg": False, "broadcast_wecom": False, "exclude_keywords": [],
        }})
        self.assertEqual(old_rules.steal_radar["mode"], "strict")
        self.assertEqual(old_rules.steal_radar["score_min"], 8)
        self.assertEqual(old_rules.steal_radar["bypass_trigger_sources"], [])

        valid_yaml = (
            "steal_radar:\n  mode: scored\n  score_min: 7\n  score_hourly_cap: 0\n"
            "  score8_interval_minutes: 120\n  score8_category_hourly_cap: 20\n"
            "  bypass_trigger_sources:\n  - xianbao_haodan\n"
        )
        rules, _meta = parse_rules_text(valid_yaml, strict_types=True)
        self.assertEqual(rules.steal_radar["mode"], "scored")
        self.assertEqual(rules.steal_radar["score_min"], 7)
        self.assertEqual(rules.steal_radar["score_hourly_cap"], 0)
        self.assertEqual(rules.steal_radar["score8_interval_minutes"], 120)
        self.assertEqual(rules.steal_radar["score8_category_hourly_cap"], 20)
        self.assertEqual(rules.steal_radar["bypass_trigger_sources"], ["xianbao_haodan"])
        self.assertEqual(rules.steal_radar_warnings, [])

        clamped, _ = parse_rules_text(
            "steal_radar:\n  mode: turbo\n  score_min: 6\n  score_hourly_cap: 61\n"
            "  score8_interval_minutes: -1\n  score8_category_hourly_cap: 21\n"
            "  bypass_trigger_sources: notalist\n"
        )
        cr = clamped.steal_radar
        self.assertEqual(cr["mode"], "strict")
        self.assertEqual(cr["score_min"], 7)
        self.assertEqual(cr["score_hourly_cap"], 60)
        self.assertEqual(cr["score8_interval_minutes"], 0)
        self.assertEqual(cr["score8_category_hourly_cap"], 20)
        self.assertEqual(cr["bypass_trigger_sources"], [])
        self.assertTrue(any("mode" in w for w in clamped.steal_radar_warnings))

        clamped2, _ = parse_rules_text(
            "steal_radar:\n  score_min: 11\n  score_hourly_cap: -1\n"
            "  score8_interval_minutes: 121\n  score8_category_hourly_cap: -1\n"
        )
        cr2 = clamped2.steal_radar
        self.assertEqual(cr2["score_min"], 10)
        self.assertEqual(cr2["score_hourly_cap"], 0)
        self.assertEqual(cr2["score8_interval_minutes"], 120)
        self.assertEqual(cr2["score8_category_hourly_cap"], 0)

        bad_yamls = (
            "steal_radar:\n  mode: turbo\n",
            "steal_radar:\n  mode: 123\n",
            "steal_radar:\n  score_min: '8'\n",
            "steal_radar:\n  score_min: true\n",
            "steal_radar:\n  score_hourly_cap: 8.0\n",
            "steal_radar:\n  score8_interval_minutes: []\n",
            "steal_radar:\n  score8_category_hourly_cap: false\n",
            "steal_radar:\n  bypass_trigger_sources: xianbao_haodan\n",
            "steal_radar:\n  bypass_trigger_sources:\n  - 123\n",
        )
        for text in bad_yamls:
            with self.subTest(bad=text):
                with self.assertRaises(ValueError):
                    parse_rules_text(text, strict_types=True)

    def test_scored_bypass_keeps_blacklists_exclusions_dead_and_price_requirements(self):
        rules = RuleSet.from_dict({
            "steal_radar": {
                "enabled": True, "mode": "scored",
                "bypass_trigger_sources": ["xianbao_haodan"],
            },
            "hard_blacklist": ["新客"],
            "global_product_exclusions": {"terms": ["屏蔽词"]},
        })
        strict_rules = RuleSet.from_dict({"steal_radar": {"enabled": True}})
        other_rules = RuleSet.from_dict({
            "steal_radar": {
                "enabled": True, "mode": "scored",
                "bypass_trigger_sources": ["xianbao_weibo"],
            },
        })
        base = dict(
            source="xianbao_haodan",
            title="合成牌 合成清洁液 500ml 27元",
            summary="实付27元 下单1件",
            content="实付27元 下单1件",
            price_raw="27",
            history_low="",
            url="https://new.xianbao.fun/haodan/900650101.html",
        )
        deal = RawDeal(**base)
        self.assertTrue(is_radar_candidate(deal, rules, "dropped_gate"))
        self.assertFalse(is_radar_candidate(deal, strict_rules, "dropped_gate"))
        self.assertFalse(is_radar_candidate(deal, other_rules, "dropped_gate"))
        self.assertFalse(is_radar_candidate(
            RawDeal(**{**base, "summary": "实付27元 限新客", "content": "限新客"}),
            rules, "dropped_gate",
        ))
        self.assertFalse(is_radar_candidate(
            RawDeal(**{**base, "title": "合成牌 屏蔽词 合成清洁液 500ml 27元"}),
            rules, "dropped_gate",
        ))
        self.assertFalse(is_radar_candidate(
            RawDeal(**{
                **base, "title": "合成牌 合成清洁液 500ml 好价",
                "summary": "很划算 下单1件", "content": "很划算 下单1件",
                "price_raw": "",
            }),
            rules, "dropped_gate",
        ))
        self.assertFalse(is_radar_candidate(
            RawDeal(**{**base, "title": "合成牌 合成清洁液 500ml 27元 已黄"}),
            rules, "dropped_gate",
        ))
        self.assertFalse(is_radar_candidate(
            RawDeal(**{**base, "title": "合成牌 合成动态词 清洁液 27元"}),
            rules, "dropped_gate", dynamic_keywords=["合成动态词"],
        ))


class ScoredValidationAndCardsTests(unittest.TestCase):
    def test_prompt_validation_and_score_gates(self):
        candidate = _candidate(1)
        strict_messages = build_steal_messages(candidate)
        scored_messages = build_steal_messages(candidate, scored=True)
        self.assertEqual(strict_messages[0]["content"], STEAL_SYSTEM_PROMPT)
        self.assertEqual(scored_messages[0]["content"], STEAL_SCORED_SYSTEM_PROMPT)
        self.assertNotEqual(STEAL_SYSTEM_PROMPT, STEAL_SCORED_SYSTEM_PROMPT)
        for token in ('"score": 1-10', "8：", "9：", "10：", "禁止编造 URL"):
            self.assertIn(token, STEAL_SCORED_SYSTEM_PROMPT)

        alert, why = validate_steal_model_output(_raw(score=8), candidate, scored=True, score_min=8)
        self.assertEqual(why, "ok")
        self.assertEqual(alert["score"], 8)
        for bad_score in ("9", 8.5, True, None, 0, 11):
            with self.subTest(bad_score=bad_score):
                bad, reason = validate_steal_model_output(
                    _raw(score=bad_score), candidate, scored=True, score_min=8
                )
                self.assertIsNone(bad)
                self.assertEqual(reason, "invalid_score")
        missing = _raw(score=8)
        missing.pop("score")
        self.assertEqual(
            validate_steal_model_output(missing, candidate, scored=True, score_min=8),
            (None, "invalid_score"),
        )
        self.assertEqual(
            validate_steal_model_output(_raw(score=7), candidate, scored=True, score_min=8),
            (None, "score_below_min"),
        )
        self.assertEqual(
            validate_steal_model_output(
                _raw(score=8, is_mega=False), candidate, scored=True, score_min=8
            ),
            (None, "not_mega_deal"),
        )
        for score in (9, 10):
            ok, why_ok = validate_steal_model_output(
                _raw(score=score, is_mega=False), candidate, scored=True, score_min=8
            )
            self.assertEqual(why_ok, "ok")
            self.assertEqual(ok["score"], score)
        self.assertEqual(
            validate_steal_model_output(
                _raw(score=9, confidence="medium"), candidate, scored=True, score_min=8
            ),
            (None, "confidence_not_high"),
        )
        self.assertEqual(
            validate_steal_model_output(
                _raw(score=9, why_worth="27元 点击 https://evil.example/x"),
                candidate, scored=True, score_min=8,
            ),
            (None, "model_url_forbidden"),
        )
        self.assertEqual(
            validate_steal_model_output(
                _raw(score=9, why_worth="99元好价"), candidate, scored=True, score_min=8
            ),
            (None, "ungrounded_numeric_claim"),
        )

        strict_alert, strict_why = validate_steal_model_output(_raw(score="bad"), candidate)
        self.assertEqual(strict_why, "ok")
        self.assertNotIn("score", strict_alert)
        self.assertEqual(
            validate_steal_model_output(_raw(is_mega=False), candidate),
            (None, "not_mega_deal"),
        )

    def test_tg_and_wecom_scored_titles_scores_and_strict_unchanged(self):
        candidate = _candidate(1)
        strict_alert, _ = validate_steal_model_output(_raw(), candidate)
        scored_alert, _ = validate_steal_model_output(
            _raw(score=8), candidate, scored=True, score_min=8
        )
        tg_strict = build_steal_tg_html(strict_alert, candidate, source_url=candidate["url"])
        tg_scored = build_steal_tg_html(scored_alert, candidate, source_url=candidate["url"])
        self.assertIn("🔥 囤货刚需", tg_strict)
        self.assertNotIn("好价评分", tg_strict)
        self.assertNotIn("【大漏】", tg_strict)
        self.assertIn("<b>🔥 囤货刚需｜合成牌 合成清洁液</b>", tg_scored)
        self.assertIn("▸ <b>好价评分</b>：8 分", tg_scored)
        self.assertLess(tg_scored.index("好价评分"), tg_scored.index("价格亮点"))

        wx_strict = render_wecom_steal_card(
            {**strict_alert, "source_label": "合成来源"}, url=candidate["url"]
        )
        wx_scored = render_wecom_steal_card(
            {**scored_alert, "source_label": "合成来源"}, url=candidate["url"]
        )
        self.assertTrue(wx_strict["title"].startswith("🔥 囤货刚需"))
        self.assertNotIn("好价评分", wx_strict["description"])
        self.assertTrue(wx_scored["title"].startswith("🔥 囤货刚需"))
        self.assertIn("好价评分：8 分", wx_scored["description"])


class _FakeDeepSeek:
    configured = True
    model = "fake"

    def __init__(self) -> None:
        self.raw: dict = {}
        self.payloads: list[list[dict]] = []

    async def complete_json(self, messages, *, quota_check=None):
        self.payloads.append(messages)
        if quota_check is not None:
            allowed, _used, _cap, _first = quota_check()
            if not allowed:
                raise RuntimeError("synthetic quota denied")
        return copy.deepcopy(self.raw)


class _FakeXB:
    async def status_summary_classified(self, ids, **kwargs):
        return {str(i): {"state": "alive"} for i in ids}


class ScoredRollingWindowTests(unittest.IsolatedAsyncioTestCase):
    def _env(self, **radar_overrides):
        tmp = _tempdir(self)
        dbp = str(tmp / "radar.db")
        init_db(dbp)
        write_steal_baseline(
            dbp, act="yixiaoshi", now=T0 - 60, cutoff_at=T0 - 3600,
            rank_limit=20, update_cutoff=True,
        )
        radar = {
            "enabled": True, "webhook_enabled": True, "mode": "scored",
            "poll_interval_seconds": 180, "rank_limit": 20,
            "daily_eval_cap": 1000, "daily_push_cap": 100,
            "broadcast_tg": False, "broadcast_wecom": False,
            "exclude_keywords": [], "score_min": 8,
            "score_hourly_cap": 10, "score8_interval_minutes": 15,
            "score8_category_hourly_cap": 2,
            "bypass_trigger_sources": ["xianbao_haodan"],
        }
        radar.update(radar_overrides)
        rules = RuleSet.from_dict({"steal_radar": radar})
        snap = main._make_rules_snapshot(
            rules, rules_used="synthetic", rules_warning=None, meta={},
            warnings=[], source="synthetic",
        )
        deep = _FakeDeepSeek()
        now = {"t": T0}
        settings = NS(
            dry_run=False, tg_enabled=True, tg_allowed_chat_id=OWNER,
            tg_broadcast_chat_ids=(), daily_llm_cap=600,
            wecom_configured=False, wecom_corp_id="", wecom_agent_id=None,
            wecom_secret="", wecom_to_users=(), wecom_proxy_url="",
        )
        mgr = StealRadarManager(
            db_path=dbp, settings=settings, snapshot_getter=lambda: snap,
            deepseek=deep, xianbao_public=_FakeXB(), enable_patrol=False,
            clock=lambda: now["t"],
        )
        mgr._accepting = True
        mgr._generation = 1
        return dbp, mgr, deep, now

    async def _eval(self, env, index, *, brand="合成牌", item="合成清洁液",
                    cat="合成清洁", score=8, is_mega=True):
        _dbp, mgr, deep, now = env
        deep.raw = _raw(
            brand=brand, item=item, cat=cat, score=score, is_mega=is_mega
        )
        cand = _candidate(index, brand=brand, item=item, cat=cat)
        cand["published_at"] = now["t"] - 60
        cand["received_at"] = now["t"]
        cand["deadline"] = now["t"] + 7200
        cand["origin"] = "poll"
        return await mgr._evaluate_candidate(
            cand, snapshot=mgr._snapshot(), generation=mgr._generation
        )

    async def test_same_item_120m_and_no_append_on_confirm_failure(self):
        env = self._env(
            score8_interval_minutes=0, score8_category_hourly_cap=20,
            score_hourly_cap=10,
        )
        _dbp, mgr, _deep, now = env
        first = await self._eval(env, 1, item="合成商品A", cat="合成类A", score=8)
        self.assertTrue(first["ok"], first)
        self.assertEqual(len(mgr._scored_history), 1)
        self.assertEqual(mgr._scored_history[0][:2], (T0, 8))
        self.assertEqual(mgr._scored_history[0][2], "合成类a")
        self.assertEqual(mgr._scored_history[0][3], "合成牌|合成商品a")

        now["t"] = T0 + 60
        same = await self._eval(env, 2, item="合成商品A", cat="合成类A", score=8)
        self.assertEqual(same, {"ok": False, "reason": "score_same_item_cooldown"})
        self.assertEqual(len(mgr._scored_history), 1)

        other = await self._eval(env, 3, item="合成商品B", cat="合成类A", score=8)
        self.assertTrue(other["ok"], other)
        self.assertEqual(len(mgr._scored_history), 2)

        fail_env = self._env()
        _dbp2, mgr2, _deep2, now2 = fail_env
        mgr2._scored_history.append((T0 - 7201, 8, "旧类", "旧牌|旧品"))
        with mock.patch.object(
            steal_radar, "confirm_steal_push", return_value={"ok": False, "reason": "mock_fail"}
        ):
            failed = await self._eval(fail_env, 9, item="合成商品F", cat="合成类F", score=8)
        self.assertEqual(failed, {"ok": False, "reason": "mock_fail"})
        self.assertEqual(len(mgr2._scored_history), 0)

    async def test_interval_category_total_caps_and_score9_10_bypass(self):
        env = self._env(
            score8_interval_minutes=15, score8_category_hourly_cap=20,
            score_hourly_cap=10,
        )
        _dbp, mgr, _deep, now = env
        self.assertTrue((await self._eval(env, 1, item="合成商品A", cat="合成类A", score=8))["ok"])
        now["t"] = T0 + 14 * 60
        self.assertEqual(
            await self._eval(env, 2, item="合成商品B", cat="合成类B", score=8),
            {"ok": False, "reason": "score8_interval"},
        )
        now["t"] = T0 + 15 * 60
        self.assertTrue((await self._eval(env, 3, item="合成商品C", cat="合成类C", score=8))["ok"])

        env_cat = self._env(
            score8_interval_minutes=0, score8_category_hourly_cap=2,
            score_hourly_cap=10,
        )
        _dbpc, mgrc, _deepc, nowc = env_cat
        self.assertTrue((await self._eval(env_cat, 1, item="合成商品A", cat="合成类A", score=8))["ok"])
        nowc["t"] = T0 + 60
        self.assertTrue((await self._eval(env_cat, 2, item="合成商品B", cat="合成类A", score=8))["ok"])
        nowc["t"] = T0 + 120
        self.assertEqual(
            await self._eval(env_cat, 3, item="合成商品C", cat="合成类A", score=8),
            {"ok": False, "reason": "score8_category_hourly_cap"},
        )
        self.assertTrue((await self._eval(env_cat, 4, item="合成商品D", cat="合成类B", score=8))["ok"])
        nowc["t"] = T0 + 180
        self.assertTrue((await self._eval(env_cat, 5, item="合成商品E", cat="合成类A", score=9))["ok"])

        env_cap = self._env(
            score8_interval_minutes=0, score8_category_hourly_cap=20,
            score_hourly_cap=3,
        )
        _dbpt, mgrt, _deept, nowt = env_cap
        self.assertTrue((await self._eval(env_cap, 1, item="合成商品A", cat="合成类A", score=8))["ok"])
        nowt["t"] = T0 + 60
        self.assertTrue((await self._eval(env_cap, 2, item="合成商品B", cat="合成类B", score=9, is_mega=False))["ok"])
        nowt["t"] = T0 + 120
        self.assertTrue((await self._eval(env_cap, 3, item="合成商品C", cat="合成类C", score=10, is_mega=False))["ok"])
        nowt["t"] = T0 + 180
        self.assertEqual(
            await self._eval(env_cap, 4, item="合成商品D", cat="合成类D", score=8),
            {"ok": False, "reason": "score_hourly_cap"},
        )
        nowt["t"] = T0 + 240
        self.assertTrue((await self._eval(env_cap, 5, item="合成商品E", cat="合成类E", score=9, is_mega=False))["ok"])
        self.assertEqual(len(mgrt._scored_history), 4)

        env_bypass = self._env(
            score8_interval_minutes=15, score8_category_hourly_cap=1,
            score_hourly_cap=1,
        )
        _dbpb, mgrb, _deepb, nowb = env_bypass
        self.assertTrue((await self._eval(env_bypass, 1, item="合成商品A", cat="合成类A", score=8))["ok"])
        nowb["t"] = T0 + 60
        self.assertTrue((await self._eval(env_bypass, 2, item="合成商品A", cat="合成类A", score=9, is_mega=False))["ok"])
        self.assertEqual(len(mgrb._scored_history), 2)


class VersionTests(unittest.TestCase):
    def test_version_and_unchanged_steal_prompt(self):
        self.assertEqual(app.__version__, "1.1.37")
        self.assertIn("全品类大漏鉴宝器", STEAL_SYSTEM_PROMPT)
        self.assertNotIn('"score"', STEAL_SYSTEM_PROMPT)


if __name__ == "__main__":
    unittest.main()
