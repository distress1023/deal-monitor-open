"""v1.1.37 synthetic regression tests: WeCom department recipients, unified
three-category public labels and full-audience steal broadcast hardening.

All brands, products, departments, rules and URLs in this file are synthetic.
"""
from __future__ import annotations

import asyncio
import copy
import json
import re
import shutil
import tempfile
import time
import unittest
from contextlib import closing
from pathlib import Path
from types import SimpleNamespace as NS

import httpx

import app
from app import cards, config, db, main, notifications, wecom, wecom_poster
from app.config import (
    DEFAULT_RULES_EXAMPLE,
    RuleSet,
    Settings,
    parse_wecom_to_parties,
)
from app.db import connect, init_db, write_steal_baseline
from app.llm_parser import LLMAnalysis
from app.notifications import NotificationDispatcher, _tier_title
from app.models import RawDeal
from app.steal_radar import (
    StealRadarManager,
    build_steal_tg_html,
    validate_steal_model_output,
)
from app.wecom import (
    WeComClient,
    _canonical_parties,
    _make_public_meta,
    build_wecom_steal_notification,
    build_wecom_watch_notification,
    intersect_parties,
    parse_wecom_queue_envelope,
    parse_wecom_queue_meta,
    render_wecom_steal_card,
    validate_wecom_meta,
    wecom_binding_fingerprint,
    wecom_status,
)
from app.wecom_poster import (
    POSTER_KIND_META,
    POSTER_LEGACY_BADGES,
    build_wecom_poster_spec,
    poster_cache_key,
    validate_wecom_poster_spec,
)

try:
    from tests import test_phase48 as p48
except Exception:  # unittest discover puts tests/ on sys.path
    import test_phase48 as p48  # type: ignore

T0 = 1_800_000_000
OWNER = 42
CORP = "corp-synth-a1"
AGENT = 1
SECRET = "secret-synth-a1"
BINDING = wecom_binding_fingerprint(CORP, AGENT)
SOURCE_URL = "https://new.xianbao.fun/haodan/900680001.html"
ITEM_URL = "https://www.smzdm.com/p/900680001/"


def _tempdir(case: unittest.TestCase) -> Path:
    path = Path(tempfile.mkdtemp(prefix="deal-monitor-p68-"))
    case.addCleanup(lambda: shutil.rmtree(path, True))
    return path


def _party_settings(tmp: Path | None = None, **overrides) -> Settings:
    base = dict(
        dry_run=False,
        webhook_token="phase68-token",
        db_path=str((tmp or Path(tempfile.gettempdir())) / "party.db"),
        log_dir=str((tmp or Path(tempfile.gettempdir())) / "logs"),
        rules_path=str(DEFAULT_RULES_EXAMPLE),
        tg_bot_token="123456:FAKE-TOKEN",
        tg_allowed_chat_id=OWNER,
        tg_broadcast_chat_ids=(),
        deepseek_api_key="synthetic-key",
        deepseek_model="fake",
        daily_llm_cap=600,
        enable_photo_cards=True,
        enable_monthly_report=False,
        wecom_corp_id=CORP,
        wecom_agent_id=AGENT,
        wecom_secret=SECRET,
        wecom_to_users="",
        wecom_to_parties="1",
        wecom_proxy_url="",
    )
    base.update(overrides)
    return Settings(**base)


def _card(snapshot: dict, kind: str = "normal") -> dict:
    meta = _make_public_meta(
        {
            "msgtype": "textcard",
            "title": "🟢 日常好价｜示例牌 东北大米",
            "description": "示例正文",
            "url": ITEM_URL,
        },
        to_users=[],
        to_parties=["1"],
        binding=BINDING,
    )
    return {"meta": meta, "kind": kind, "snapshot": snapshot}


class WeComPartiesConfigTests(unittest.TestCase):
    def test_parse_wecom_to_parties_valid_and_rejections(self):
        self.assertEqual(parse_wecom_to_parties(None), ((), None))
        self.assertEqual(parse_wecom_to_parties(""), ((), None))
        self.assertEqual(parse_wecom_to_parties("1"), (("1",), None))
        self.assertEqual(parse_wecom_to_parties("1,2,1"), (("1", "2"), None))
        self.assertEqual(parse_wecom_to_parties(["2", "1", "2"]), (("2", "1"), None))
        for bad in (
            "0", "-1", "01", "@all", "1, 2", " 1", "1 ", "abc",
            "١", "１２", "1,0", "1,01", "1,,2", ",1",
        ):
            with self.subTest(bad=bad):
                self.assertEqual(parse_wecom_to_parties(bad), ((), "to_parties_invalid"))
        for bad in (True, False, 1, 0, {"1": "1"}, object()):
            with self.subTest(bad=type(bad).__name__):
                self.assertEqual(parse_wecom_to_parties(bad), ((), "to_parties_invalid"))
        self.assertEqual(parse_wecom_to_parties(["1", 2]), ((), "to_parties_invalid"))
        self.assertEqual(parse_wecom_to_parties("2147483648"), ((), "to_parties_invalid"))
        self.assertEqual(parse_wecom_to_parties("2147483647"), (("2147483647",), None))
        too_many = ",".join(str(i) for i in range(1, 102))
        self.assertEqual(parse_wecom_to_parties(too_many), ((), "to_parties_too_many"))

    def test_settings_only_parties_configured_and_status_contract(self):
        settings = _party_settings(wecom_to_users="", wecom_to_parties="1")
        self.assertTrue(settings.wecom_configured)
        self.assertEqual(settings.wecom_to_parties, ("1",))
        self.assertEqual(settings.wecom_to_users, ())
        self.assertEqual(settings.wecom_config_error, "")
        status = wecom_status(settings, client_available=True)
        self.assertEqual(
            set(status),
            {"configured", "partially_configured", "ready", "allowed",
             "recipients", "custom_proxy", "reason"},
        )
        self.assertEqual(status["recipients"], 1)
        self.assertTrue(status["ready"] and status["allowed"])
        self.assertEqual(status["reason"], "ok")

        both_empty = _party_settings(wecom_to_users="", wecom_to_parties="")
        self.assertFalse(both_empty.wecom_configured)
        self.assertEqual(both_empty.wecom_config_error, "users_missing")
        empty_status = wecom_status(both_empty, client_available=True)
        self.assertEqual(len(empty_status), 7)
        self.assertFalse(empty_status["configured"])
        self.assertEqual(empty_status["reason"], "users_missing")

        invalid = _party_settings(wecom_to_users="", wecom_to_parties="01")
        self.assertFalse(invalid.wecom_configured)
        self.assertEqual(invalid.wecom_to_parties, ())
        self.assertEqual(wecom_status(invalid, client_available=True)["reason"], "to_parties_invalid")

        mixed = _party_settings(wecom_to_users="u1", wecom_to_parties="1,2")
        self.assertTrue(mixed.wecom_configured)
        self.assertEqual(wecom_status(mixed, client_available=True)["recipients"], 3)

        from app.config import parse_rules_text
        _ = parse_rules_text  # imported for parity with config test style

    def test_compose_and_env_example_passthrough_and_empty_default(self):
        root = Path(__file__).resolve().parent.parent
        compose_path = root / "docker-compose.yml"
        env_path = root / ".env.example"
        if not compose_path.is_file() or not env_path.is_file():
            # Container test sandbox mounts only app/tests/config; verify version there.
            self.assertEqual(app.__version__, "1.1.37")
            return
        compose = compose_path.read_text(encoding="utf-8")
        self.assertIn("WECOM_TO_PARTIES: ${WECOM_TO_PARTIES:-}", compose)
        self.assertIn("xianbao-pusher:1.1.11", compose)
        env_example = env_path.read_text(encoding="utf-8")
        self.assertTrue(re.search(r"(?m)^WECOM_TO_PARTIES=$", env_example))
        self.assertNotIn("WECOM_TO_PARTIES=1", env_example)


class WeComPartiesValidationAndClientTests(unittest.IsolatedAsyncioTestCase):
    def _base_meta(self, **overrides):
        meta = {
            "version": "1",
            "msgtype": "textcard",
            "title": "标题",
            "description": "正文",
            "url": ITEM_URL,
            "to_users": [],
            "to_parties": ["1"],
            "binding": BINDING,
        }
        meta.update(overrides)
        return meta

    def test_validate_meta_accepts_parties_and_rejects_bad_types(self):
        norm = validate_wecom_meta(self._base_meta())
        self.assertIsNotNone(norm)
        self.assertEqual(norm["to_users"], [])
        self.assertEqual(norm["to_parties"], ["1"])
        bad_users_cases = [
            self._base_meta(to_users="Alice"),
            self._base_meta(to_users=123),
            self._base_meta(to_users=None),
            self._base_meta(to_users=["@all"]),
        ]
        for meta in bad_users_cases:
            self.assertIsNone(validate_wecom_meta(meta), meta)
        for bad_party in ("1", 1, ["01"], ["0"], ["@all"], ["1", 2], [True], ["١"]):
            self.assertIsNone(
                validate_wecom_meta(self._base_meta(to_parties=bad_party)), bad_party
            )
        self.assertIsNone(
            validate_wecom_meta(self._base_meta(to_users=[], to_parties=[]))
        )
        pure_users = self._base_meta(to_users=["alice"])
        pure_users.pop("to_parties")
        norm_users = validate_wecom_meta(pure_users)
        self.assertEqual(norm_users["to_users"], ["alice"])
        self.assertNotIn("to_parties", norm_users)
        self.assertEqual(
            _make_public_meta(
                {"msgtype": "textcard", "title": "x", "description": "y", "url": ITEM_URL},
                to_users=["alice"], binding=BINDING, to_parties=[],
            ).keys(),
            {"version", "msgtype", "title", "description", "url", "to_users", "binding"},
        )
        self.assertNotIn(
            "to_parties",
            _make_public_meta(
                {"msgtype": "textcard", "title": "x", "description": "y", "url": ITEM_URL},
                to_users=[], binding=BINDING, to_parties="12",
            ),
        )

    async def test_client_pure_party_payload_receipts_token_retry_and_binding(self):
        calls = []
        mode = {"invalidparty": "", "expire_once": False, "posted": []}

        def handler(req):
            path = req.url.path
            calls.append(path)
            if path.endswith("/gettoken"):
                return httpx.Response(200, json={
                    "errcode": 0, "access_token": "tok", "expires_in": 7200,
                })
            if path.endswith("/message/send"):
                body = json.loads(req.content)
                mode["posted"].append(body)
                if mode["expire_once"] and len(mode["posted"]) == 1:
                    return httpx.Response(200, json={"errcode": 42001})
                payload = {"errcode": 0}
                if mode["invalidparty"]:
                    payload["invalidparty"] = mode["invalidparty"]
                return httpx.Response(200, json=payload)
            return httpx.Response(404)

        client = WeComClient(
            corp_id=CORP, agent_id=AGENT, secret=SECRET,
            to_users=(), to_parties=("1", "2"),
            transport=httpx.MockTransport(handler),
        )
        self.addAsyncCleanup(client.aclose)
        meta = validate_wecom_meta(self._base_meta(to_parties=["1", "2"]))
        self.assertIsNotNone(meta)
        result = await client.send_card(meta)
        self.assertEqual(result["category"], "ok")
        self.assertEqual(mode["posted"][-1]["toparty"], "1|2")
        self.assertNotIn("touser", mode["posted"][-1])

        # Pure user payload stays byte-structure compatible (no toparty).
        user_client = WeComClient(
            corp_id=CORP, agent_id=AGENT, secret=SECRET,
            to_users=("alice",), transport=httpx.MockTransport(handler),
        )
        self.addAsyncCleanup(user_client.aclose)
        user_meta = validate_wecom_meta(self._base_meta(to_users=["alice"], to_parties=[]))
        self.assertIsNotNone(user_meta)
        mode["posted"].clear()
        await user_client.send_card(user_meta)
        self.assertEqual(mode["posted"][-1]["touser"], "alice")
        self.assertNotIn("toparty", mode["posted"][-1])

        # invalidparty partial / rejected-all receipts.
        mode["posted"].clear()
        mode["invalidparty"] = "2"
        partial = await client.send_card(meta)
        self.assertEqual(partial["category"], "ok")
        self.assertEqual(partial["reason"], "wecom_partial:1/2")
        self.assertEqual((partial["accepted_count"], partial["rejected_count"]), (1, 1))
        mode["posted"].clear()
        mode["invalidparty"] = "1|2"
        rejected = await client.send_card(meta)
        self.assertEqual(rejected["category"], "permanent")
        self.assertEqual(rejected["reason"], "wecom_rejected_all:2/2")
        self.assertEqual((rejected["accepted_count"], rejected["rejected_count"]), (0, 2))
        single_meta = validate_wecom_meta(self._base_meta(to_parties=["1"]))
        self.assertIsNotNone(single_meta)
        single = await client.send_card(single_meta)
        self.assertEqual(single["category"], "permanent")
        self.assertEqual(single["reason"], "wecom_rejected_all:1/1")
        self.assertEqual((single["accepted_count"], single["rejected_count"]), (0, 1))

        # Token expired: one retry with the same authorized party set.
        mode["invalidparty"] = ""
        mode["posted"].clear()
        mode["expire_once"] = True
        retried = await client.send_card(meta)
        self.assertEqual(retried["category"], "ok")
        self.assertEqual(len(mode["posted"]), 2)
        self.assertEqual([p["toparty"] for p in mode["posted"]], ["1|2", "1|2"])

        # Binding change cancels before any POST.
        mode["expire_once"] = False
        mode["posted"].clear()
        bad_meta = dict(meta, binding=wecom_binding_fingerprint("corp-other", AGENT))
        cancelled = await client.send_card(bad_meta)
        self.assertEqual(cancelled["category"], "cancelled")
        self.assertEqual(cancelled["reason"], "wecom_binding_changed")
        self.assertEqual(mode["posted"], [])

    async def test_bare_string_and_authorize_fail_closed(self):
        self.assertEqual(_canonical_parties("12", ("1", "2", "12")), [])
        self.assertEqual(intersect_parties("12", ("1", "2", "12")), [])
        self.assertEqual(db._intersect_wecom_parties("12", ("1", "2")), [])
        self.assertEqual(db._intersect_wecom_parties(["1", "2"], "12"), [])
        self.assertEqual(intersect_parties(["1", "2", "1"], ["2", "1", "3"]), ["1", "2"])
        self.assertEqual(db._intersect_wecom_parties(["1", "2"], ["2", "3"]), ["2"])
        client = WeComClient(
            corp_id=CORP, agent_id=AGENT, secret=SECRET,
            to_parties="12",
        )
        self.addAsyncCleanup(client.aclose)
        self.assertEqual(client._to_parties, ())
        self.assertEqual(client._to_users, ())

        good_client = WeComClient(
            corp_id=CORP, agent_id=AGENT, secret=SECRET,
            to_users=("alice",), to_parties=("1", "2"),
        )
        self.addAsyncCleanup(good_client.aclose)
        users, parties, reason = await good_client._authorize_recipients(
            lambda *_a: None, ["alice"], ["1"]
        )
        self.assertEqual((users, parties, reason), ([], [], "wecom_recipients_removed"))
        for bad in (
            {"recipients": None},
            {"parties": None},
            {"recipients": ["alice"], "parties": None},
            "invalid",
            123,
            {"other": ["1"]},
        ):
            with self.subTest(bad=bad):
                users, parties, reason = await good_client._authorize_recipients(
                    lambda *_a, _bad=bad: _bad, ["alice"], ["1"]
                )
                self.assertEqual((users, parties), ([], []))
                self.assertEqual(reason, "wecom_recipients_removed")
        # Legacy one-arg resolver and new two-arg resolver both shrink safely.
        users, parties, reason = await good_client._authorize_recipients(
            lambda active: {"recipients": ["alice"]}, ["alice", "bob"], ["1"]
        )
        self.assertEqual((users, parties, reason), (["alice"], ["1"], None))
        users, parties, reason = await good_client._authorize_recipients(
            lambda active, active_parties: {
                "recipients": [], "parties": ["2"], "reason": None,
            },
            ["alice"], ["1", "2"],
        )
        self.assertEqual((users, parties, reason), ([], ["2"], None))

    def test_steal_notification_explicit_users_no_party_fallback_and_party_path(self):
        settings = _party_settings(wecom_to_users="", wecom_to_parties="1")
        alert = {
            "score": 8, "deal_type": "brand_steal", "brand": "示例牌",
            "item_name": "合成清洁液", "category_tag": "合成清洁",
            "price_highlight": "9.9元", "why_worth": "9.9元好价",
            "how_to_buy": "下单1件", "source_label": "合成来源",
            "published_text": "刚刚",
        }
        # Explicit to_users=["@all"] must NEVER fall back to configured parties.
        self.assertIsNone(
            build_wecom_steal_notification(
                alert, settings, url=SOURCE_URL, to_users=["@all"],
            )
        )
        # Explicit pure-party argument succeeds without falling back to settings users.
        payload = build_wecom_steal_notification(
            alert, settings, url=SOURCE_URL, to_parties=["1"],
        )
        self.assertIsNotNone(payload)
        meta = parse_wecom_queue_meta(payload["reply_markup_json"])
        self.assertEqual(meta["to_users"], [])
        self.assertEqual(meta["to_parties"], ["1"])
        self.assertIn("🔥 囤货刚需｜", payload["html_text"])
        self.assertIn("好价评分：8 分", payload["html_text"])
        # Distinct explicit values still intersect configured allowlists.
        none_payload = build_wecom_steal_notification(
            alert, settings, url=SOURCE_URL, to_users=[], to_parties=["2"],
        )
        self.assertIsNone(none_payload)


class UnifiedLabelsAndPosterTests(unittest.TestCase):
    def test_five_render_points_unified_labels(self):
        # 1) cards._header_prefix
        base_snap = p48._snapshot()
        for tier, expected in (
            ("normal", "🟢 日常好价"),
            ("price_drop", "🟢 降价提醒"),
            ("hot", "🔥 囤货刚需"),
        ):
            with self.subTest(point="header", tier=tier):
                emoji, label = cards._header_prefix({"tier": tier})
                self.assertEqual(f"{emoji} {label}", expected)
        # 2) notifications._tier_title
        self.assertEqual(_tier_title("hot"), "🔥 囤货刚需")
        self.assertEqual(_tier_title("normal"), "🟢 日常好价")
        self.assertEqual(_tier_title("price_drop"), "🟢 降价提醒")
        # 3) wecom product title badge
        for kind, expected in (
            ("hot", "🔥 囤货刚需"), ("normal", "🟢 日常好价"),
            ("price_drop", "🟢 降价提醒"), ("spec_warning", "⚠️ 规格不全"),
        ):
            snap = p48._snapshot(tier=kind, card_kind="spec_warning" if kind == "spec_warning" else "deal")
            card = wecom.render_wecom_product_card(snap, kind=kind, photo_enabled=False)
            self.assertTrue(card["title"].startswith(expected + "｜"), (kind, card["title"]))
        # 4) poster badges
        self.assertEqual(POSTER_KIND_META["hot"], ("囤货刚需", "#DC2626"))
        self.assertEqual(POSTER_KIND_META["normal"], ("日常好价", "#16A34A"))
        self.assertEqual(POSTER_KIND_META["price_drop"], ("降价提醒", "#EA580C"))
        self.assertEqual(POSTER_KIND_META["spec_warning"], ("规格不全", "#D97706"))
        # 5) steal radar TG + WeCom, strict/scored all unified
        cand = p48._candidate(1) if hasattr(p48, "_candidate") else {
            "source": "xianbao_haodan", "published_text": "刚刚", "url": SOURCE_URL,
            "title": "示例牌 合成清洁液 27元", "snippet": "实付27元", "content": "实付27元",
            "summary": "实付27元", "category_raw": "合成线报", "price_raw": "27", "history_low": "",
        }
        raw = {
            "is_mega_deal": True, "score": 8, "deal_type": "brand_steal",
            "confidence": "high", "brand": "示例牌", "item_name": "合成清洁液",
            "category_tag": "合成清洁", "price_highlight": "27元",
            "why_worth": "27元好价", "how_to_buy": "下单1件",
        }
        scored, why = validate_steal_model_output(raw, cand, scored=True, score_min=8)
        self.assertEqual(why, "ok")
        tg_scored = build_steal_tg_html(
            {**scored, "source_label": "合成来源", "published_text": "刚刚"},
            cand, source_url=SOURCE_URL,
        )
        self.assertIn("<b>🔥 囤货刚需｜示例牌 合成清洁液</b>", tg_scored)
        self.assertIn("好价评分", tg_scored)
        wx_scored = render_wecom_steal_card(
            {**scored, "source_label": "合成来源", "published_text": "刚刚"},
            url=SOURCE_URL,
        )
        self.assertTrue(wx_scored["title"].startswith("🔥 囤货刚需｜"))
        self.assertIn("好价评分：8 分", wx_scored["description"])
        strict = dict(raw)
        strict.pop("score")
        strict_alert, why2 = validate_steal_model_output(strict, cand)
        self.assertEqual(why2, "ok")
        tg_strict = build_steal_tg_html(
            {**strict_alert, "source_label": "合成来源", "published_text": "刚刚"},
            cand, source_url=SOURCE_URL,
        )
        self.assertIn("<b>🔥 囤货刚需｜合成清洁 · 示例牌 合成清洁液</b>", tg_strict)
        self.assertNotIn("好价评分", tg_strict)
        wx_strict = render_wecom_steal_card(
            {**strict_alert, "source_label": "合成来源", "published_text": "刚刚"},
            url=SOURCE_URL,
        )
        self.assertTrue(wx_strict["title"].startswith("🔥 囤货刚需｜合成清洁 · "))
        self.assertNotIn("好价评分", wx_strict["description"])
        for deal_type in ("brand_steal", "bug_price", "big_coupon"):
            wx_other = render_wecom_steal_card(
                {**strict_alert, "deal_type": deal_type, "source_label": "合成来源"},
                url=SOURCE_URL,
            )
            self.assertTrue(wx_other["title"].startswith("🔥 囤货刚需｜"))

    def test_poster_legacy_badges_and_cache_key_isolation(self):
        self.assertEqual(
            POSTER_LEGACY_BADGES["hot"],
            ("囤货刚需", "🔥 囤货刚需", "破底漏价", "🔥 破底漏价"),
        )
        self.assertEqual(
            POSTER_LEGACY_BADGES["normal"],
            ("日常好价", "🟢 日常好价", "常规好价", "🟢 常规好价"),
        )
        spec_hot = build_wecom_poster_spec(p48._snapshot(tier="hot"), "hot")
        spec_normal = build_wecom_poster_spec(p48._snapshot(tier="normal"), "normal")
        self.assertEqual(spec_hot["badge"], "囤货刚需")
        self.assertEqual(spec_normal["badge"], "日常好价")
        old_hot = dict(spec_hot, badge="破底漏价")
        old_hot_space = dict(spec_hot, badge="🔥 破底漏价")
        old_normal = dict(spec_normal, badge="常规好价")
        old_normal_space = dict(spec_normal, badge="🟢 常规好价")
        for old_spec in (old_hot, old_hot_space, old_normal, old_normal_space):
            self.assertIsNotNone(validate_wecom_poster_spec(old_spec))
        image = p48._jpeg()
        key_hot = poster_cache_key(binding=BINDING, provider="wecom_upload_image", image_bytes=image, spec=spec_hot)
        key_old_hot = poster_cache_key(binding=BINDING, provider="wecom_upload_image", image_bytes=image, spec=old_hot)
        key_normal = poster_cache_key(binding=BINDING, provider="wecom_upload_image", image_bytes=image, spec=spec_normal)
        key_old_normal = poster_cache_key(binding=BINDING, provider="wecom_upload_image", image_bytes=image, spec=old_normal)
        self.assertNotEqual(key_hot, key_old_hot)
        self.assertNotEqual(key_normal, key_old_normal)


class PartyCoverAndQueueIntegrationTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.root = _tempdir(self)
        self.db_path = str(self.root / "party.db")
        init_db(self.db_path)
        self.now = int(time.time())
        self.rules = p48._cover_rules("poster_v2", 10, 20)
        self.sends, self.uploads, self.tokens = [], [], 0
        self.cfg = _party_settings(self.root, db_path=self.db_path)
        self.rt = wecom_poster.WeComCoverRuntime()
        self.addCleanup(self.rt.shutdown)

        def api(req):
            path = req.url.path
            if path.endswith("/gettoken"):
                self.tokens += 1
                return httpx.Response(200, json={
                    "errcode": 0, "access_token": f"fake-{self.tokens}",
                    "expires_in": 7200,
                })
            if path.endswith("/media/uploadimg"):
                self.uploads.append(len(req.content))
                return httpx.Response(200, json={"errcode": 0, "url": p48.HOSTED if hasattr(p48, "HOSTED") else "https://wework.qpic.cn/wwpic3az/synth/0"})
            if path.endswith("/message/send"):
                self.sends.append(json.loads(req.content))
                return httpx.Response(200, json={"errcode": 0})
            return httpx.Response(404)

        self.api_handler = api
        self.client = WeComClient(
            corp_id=CORP, agent_id=AGENT, secret=SECRET,
            to_users=(), to_parties=("1",),
            transport=httpx.MockTransport(api),
        )
        self.addAsyncCleanup(self.client.aclose)
        self.d = NotificationDispatcher(
            self.db_path, sender=None, wecom_client=self.client,
            wecom_settings=self.cfg, rules_getter=lambda: self.rules,
            cover_runtime=self.rt,
        )

    def _markup(self, *, to_users, to_parties, title="示例标题", kind="normal", with_spec=True):
        snap = p48._snapshot(tier=kind)
        spec = build_wecom_poster_spec(snap, kind) if with_spec else None
        meta = {
            "version": "1", "msgtype": "news" if spec else "textcard",
            "title": title, "description": "示例正文", "url": ITEM_URL,
            "binding": BINDING,
        }
        if spec:
            meta["picurl"] = snap["main_image_url"]
        meta["to_users"] = list(to_users)
        if to_parties:
            meta["to_parties"] = list(to_parties)
        raw = wecom.build_wecom_queue_markup(meta, spec=spec)
        return raw, meta, spec

    async def test_pure_party_poster_v2_upload_and_delivery(self):
        raw, meta, spec = self._markup(to_users=[], to_parties=["1"], kind="normal")
        self.assertEqual(spec["badge"], "日常好价")
        self.assertEqual(parse_wecom_queue_meta(raw)["to_parties"], ["1"])
        q = p48._insert_pending_wecom(
            self.db_path, markup=raw, now=self.now, expires_at=self.now + 7200,
            kind="wecom:normal", card_id="1", event_id=1,
        )
        self.rt.pending_store.put((q, 1, 1, "1", meta["picurl"]), p48._jpeg())
        actions = await self.d._process_wecom_due(self.now + 1)
        self.assertIn(f"wecom_sent:{q}", actions)
        self.assertEqual(len(self.uploads), 1)
        self.assertEqual(len(self.sends), 1)
        sent = self.sends[0]
        self.assertEqual(sent.get("toparty"), "1")
        self.assertNotIn("touser", sent)
        self.assertEqual(sent["msgtype"], "news")
        with closing(connect(self.db_path)) as conn:
            row = dict(conn.execute("SELECT * FROM notify_queue WHERE id = ?", (q,)).fetchone())
        self.assertEqual(row["status"], "sent")
        self.assertEqual(row["last_error"], None)
        outer = parse_wecom_queue_envelope(row["reply_markup_json"])
        self.assertEqual(outer["meta"]["to_users"], [])
        self.assertEqual(outer["meta"]["to_parties"], ["1"])
        self.assertIn("picurl", outer["meta"])

    async def test_pure_party_poster_v2_upload_failure_falls_back_and_sends(self):
        sent_bodies = []
        uploads = []

        def handler(req):
            path = req.url.path
            if path.endswith("/gettoken"):
                return httpx.Response(200, json={
                    "errcode": 0, "access_token": "tok", "expires_in": 7200,
                })
            if path.endswith("/media/uploadimg"):
                uploads.append(1)
                return httpx.Response(200, json={"errcode": 40001, "errmsg": "invalid"})
            if path.endswith("/message/send"):
                sent_bodies.append(json.loads(req.content))
                return httpx.Response(200, json={"errcode": 0})
            return httpx.Response(404)

        client = WeComClient(
            corp_id=CORP, agent_id=AGENT, secret=SECRET,
            to_users=(), to_parties=("1",),
            transport=httpx.MockTransport(handler),
        )
        self.addAsyncCleanup(client.aclose)
        self.d.wecom_client = client
        raw, meta, spec = self._markup(to_users=[], to_parties=["1"], kind="hot")
        self.assertEqual(spec["badge"], "囤货刚需")
        q = p48._insert_pending_wecom(
            self.db_path, markup=raw, now=self.now, expires_at=self.now + 7200,
            kind="wecom:hot", card_id="9", event_id=9,
        )
        self.rt.pending_store.put((q, 1, 9, "9", meta["picurl"]), p48._jpeg())
        actions = await self.d._process_wecom_due(self.now + 1)
        self.assertIn(f"wecom_sent:{q}", actions)
        self.assertEqual(len(uploads), 1)
        self.assertEqual(len(sent_bodies), 1)
        self.assertEqual(sent_bodies[0].get("toparty"), "1")
        self.assertNotIn("touser", sent_bodies[0])
        self.assertEqual(sent_bodies[0]["msgtype"], "news")
        self.assertGreaterEqual(self.rt.counters()["upload_failures"], 1)
        with closing(connect(self.db_path)) as conn:
            row = dict(conn.execute("SELECT status, reply_markup_json FROM notify_queue WHERE id = ?", (q,)).fetchone())
        self.assertEqual(row["status"], "sent")
        outer = parse_wecom_queue_envelope(row["reply_markup_json"])
        self.assertEqual(outer["meta"]["to_users"], [])
        self.assertEqual(outer["meta"]["to_parties"], ["1"])
        self.assertEqual(outer["meta"]["title"], meta["title"])
        self.assertEqual(parse_wecom_queue_meta(row["reply_markup_json"])["title"], meta["title"])

    async def test_mixed_queue_without_departments_never_expands(self):
        # Client was constructed while department 1 was still active; dispatcher
        # config now has parties removed -> send must pass parties=[] explicitly.
        self.d.wecom_settings = _party_settings(
            self.root, db_path=self.db_path, wecom_to_users="u1",
            wecom_to_parties="",
        )
        inner_client = WeComClient(
            corp_id=CORP, agent_id=AGENT, secret=SECRET,
            to_users=("u1",), to_parties=("1",),
            transport=httpx.MockTransport(self.api_handler),
        )
        self.addAsyncCleanup(inner_client.aclose)
        self.d.wecom_client = inner_client
        self.sends.clear()
        raw, _meta, _spec = self._markup(
            to_users=["u1"], to_parties=["1"], with_spec=False,
        )
        q = p48._insert_pending_wecom(
            self.db_path, markup=raw, now=self.now, expires_at=self.now + 7200,
            kind="wecom:normal", card_id="2", event_id=2,
        )
        actions = await self.d._process_wecom_due(self.now + 1)
        self.assertIn(f"wecom_sent:{q}", actions)
        self.assertEqual(len(self.sends), 1)
        self.assertEqual(self.sends[0].get("touser"), "u1")
        self.assertNotIn("toparty", self.sends[0])

    async def test_legacy_send_card_and_authorization_mocks_compatible(self):
        self.d.wecom_settings = _party_settings(
            self.root, db_path=self.db_path, wecom_to_users="u1",
            wecom_to_parties="",
        )

        class LegacyClient:
            def __init__(self):
                self.records = []

            async def send_card(self, meta, *, recipients, pre_post_check):
                changed = pre_post_check()
                if asyncio.iscoroutine(changed):
                    changed = await changed
                if changed:
                    return {"category": "cancelled", "reason": str(changed)}
                self.records.append((list(recipients), meta.get("to_users")))
                return {"category": "ok", "accepted_count": len(recipients)}

        legacy = LegacyClient()
        self.d.wecom_client = legacy
        raw, _meta, _spec = self._markup(
            to_users=["u1"], to_parties=[], with_spec=False,
        )
        q = p48._insert_pending_wecom(
            self.db_path, markup=raw, now=self.now, expires_at=self.now + 7200,
            kind="wecom:normal", card_id="3", event_id=3,
        )
        actions = await self.d._process_wecom_due(self.now + 1)
        self.assertIn(f"wecom_sent:{q}", actions)
        self.assertEqual(legacy.records, [(["u1"], ["u1"])])
        # Old 2-arg monkeypatched _wecom_send_authorization remains compatible.
        calls = []

        def old_auth(meta, active):
            calls.append((meta, list(active)))
            return {"recipients": list(active), "reason": None}

        self.d._wecom_send_authorization = old_auth  # type: ignore[method-assign]
        q2 = p48._insert_pending_wecom(
            self.db_path, markup=raw, now=self.now, expires_at=self.now + 7200,
            kind="wecom:normal", card_id="4", event_id=4,
        )
        actions2 = await self.d._process_wecom_due(self.now + 1)
        self.assertIn(f"wecom_sent:{q2}", actions2)
        self.assertTrue(calls)
        self.assertEqual(len(legacy.records), 2)

    async def test_sync_wecom_row_party_and_mixed_price_merge(self):
        def payload(to_users, to_parties, price):
            meta = _make_public_meta(
                {"msgtype": "textcard", "title": "示例标题", "description": "示例正文", "url": ITEM_URL},
                to_users=to_users, to_parties=to_parties, binding=BINDING,
            )
            return {
                "kind": "wecom:normal",
                "html_text": "示例",
                "reply_markup_json": wecom.build_wecom_queue_markup(meta),
                "unit_price": price,
                "source_article_id": None,
            }

        with closing(connect(self.db_path)) as conn:
            qid, ver = db._sync_wecom_row_tx(
                conn, parent_queue_id=101, event_id=1, card_id="1",
                wecom_notification=payload([], ["1", "2"], 19.9),
                unit_price=19.9, source_article_id=None, now=T0,
            )
            self.assertIsNotNone(qid)
            self.assertEqual(ver, 1)
            row = dict(conn.execute("SELECT * FROM notify_queue WHERE id = ?", (qid,)).fetchone())
            meta = parse_wecom_queue_meta(row["reply_markup_json"])
            self.assertEqual((meta["to_users"], meta["to_parties"]), ([], ["1", "2"]))

            qid2, ver2 = db._sync_wecom_row_tx(
                conn, parent_queue_id=101, event_id=1, card_id="1",
                wecom_notification=payload([], ["2", "3"], 18.9),
                unit_price=18.9, source_article_id=None, now=T0 + 10,
            )
            self.assertEqual((qid2, ver2), (qid, 2))
            row2 = dict(conn.execute("SELECT * FROM notify_queue WHERE id = ?", (qid,)).fetchone())
            meta2 = parse_wecom_queue_meta(row2["reply_markup_json"])
            self.assertEqual(meta2["to_users"], [])
            self.assertEqual(meta2["to_parties"], ["2"])
            self.assertEqual(row2["unit_price"], 18.9)

            # Mixed mode merges both sets by intersection; no expansion.
            mqid, mver = db._sync_wecom_row_tx(
                conn, parent_queue_id=102, event_id=2, card_id="2",
                wecom_notification=payload(["u1", "u2"], ["1", "2"], 29.9),
                unit_price=29.9, source_article_id=None, now=T0,
            )
            self.assertIsNotNone(mqid)
            mqid2, mver2 = db._sync_wecom_row_tx(
                conn, parent_queue_id=102, event_id=2, card_id="2",
                wecom_notification=payload(["u1"], ["2", "3"], 28.9),
                unit_price=28.9, source_article_id=None, now=T0 + 10,
            )
            self.assertEqual((mqid2, mver2), (mqid, 2))
            mrow = dict(conn.execute("SELECT * FROM notify_queue WHERE id = ?", (mqid,)).fetchone())
            mmeta = parse_wecom_queue_meta(mrow["reply_markup_json"])
            self.assertEqual(mmeta["to_users"], ["u1"])
            self.assertEqual(mmeta["to_parties"], ["2"])

            # Pure-user update does not introduce a to_parties key.
            uqid, _ = db._sync_wecom_row_tx(
                conn, parent_queue_id=103, event_id=3, card_id="3",
                wecom_notification=payload(["u1"], [], 9.9),
                unit_price=9.9, source_article_id=None, now=T0,
            )
            uqid2, _ = db._sync_wecom_row_tx(
                conn, parent_queue_id=103, event_id=3, card_id="3",
                wecom_notification=payload(["u1"], [], 8.9),
                unit_price=8.9, source_article_id=None, now=T0 + 10,
            )
            self.assertEqual(uqid2, uqid)
            urow = dict(conn.execute("SELECT * FROM notify_queue WHERE id = ?", (uqid,)).fetchone())
            umeta = parse_wecom_queue_meta(urow["reply_markup_json"])
            self.assertEqual(umeta["to_users"], ["u1"])
            self.assertNotIn("to_parties", umeta)

            # Disjoint party sets cancel instead of expanding or sending stale.
            cqid, _ = db._sync_wecom_row_tx(
                conn, parent_queue_id=104, event_id=4, card_id="4",
                wecom_notification=payload([], ["1"], 9.9),
                unit_price=9.9, source_article_id=None, now=T0,
            )
            cqid2, cver2 = db._sync_wecom_row_tx(
                conn, parent_queue_id=104, event_id=4, card_id="4",
                wecom_notification=payload([], ["2"], 8.9),
                unit_price=8.9, source_article_id=None, now=T0 + 10,
            )
            self.assertEqual((cqid2, cver2), (None, None))
            crow = dict(conn.execute("SELECT status, last_error FROM notify_queue WHERE id = ?", (cqid,)).fetchone())
            self.assertEqual(crow, {"status": "cancelled", "last_error": "wecom_recipients_removed"})


class _FakeStealDeepSeek:
    configured = True
    model = "fake"

    def __init__(self, raw: dict):
        self.raw = raw

    async def complete_json(self, messages, *, quota_check=None):
        if quota_check is not None:
            allowed, used, cap, first = quota_check()
            if not allowed:
                from app.llm_parser import LLMCapExceeded
                raise LLMCapExceeded(used, cap, first)
        return copy.deepcopy(self.raw)


class _FakeStealXB:
    async def status_summary_classified(self, ids, **kwargs):
        return {str(i): {"state": "alive"} for i in ids}


class PartyStealBroadcastIntegrationTests(unittest.IsolatedAsyncioTestCase):
    def _candidate(self, index: int, **overrides) -> dict:
        brand = overrides.get("brand", "示例牌")
        item = overrides.get("item", "合成清洁液")
        cat = overrides.get("cat", "合成清洁")
        price = overrides.get("price", "27")
        title = f"{brand} {item} 500ml 大漏 实付{price}元 下单1件"
        snippet = f"大漏 实付{price}元 下单1件"
        return {
            "identity": f"synth68:{index}",
            "url": f"https://new.xianbao.fun/haodan/{900680000 + index}.html",
            "title": title, "original_title": title,
            "snippet": snippet, "original_snippet": snippet,
            "content": snippet, "summary": snippet,
            "source": "xianbao_haodan", "category_raw": "合成线报",
            "price_raw": price, "history_low": "", "published_text": "刚刚",
            "published_at": T0 - 60, "received_at": T0,
            "deadline": T0 + 7200, "origin": "poll",
        }

    def _raw(self, *, score=8, is_mega=True) -> dict:
        return {
            "is_mega_deal": is_mega, "score": score,
            "deal_type": "brand_steal", "confidence": "high",
            "brand": "示例牌", "item_name": "合成清洁液",
            "category_tag": "合成清洁", "price_highlight": "27元",
            "why_worth": "27元好价", "how_to_buy": "下单1件",
        }

    def _manager(self, tmp: Path, *, mode: str, raw: dict):
        db_path = str(tmp / "radar.db")
        init_db(db_path)
        write_steal_baseline(
            db_path, act="yixiaoshi", now=T0 - 120, cutoff_at=T0 - 3600,
            rank_limit=20, update_cutoff=True,
        )
        radar = {
            "enabled": True, "webhook_enabled": True, "mode": mode,
            "poll_interval_seconds": 180, "rank_limit": 20,
            "daily_eval_cap": 1000, "daily_push_cap": 100,
            "broadcast_tg": True, "broadcast_wecom": True,
            "exclude_keywords": [], "trigger_keywords": ["合成"], "score_min": 8,
            "score_hourly_cap": 10, "score8_interval_minutes": 0,
            "score8_category_hourly_cap": 20,
            "bypass_trigger_sources": ["xianbao_haodan"],
            "time_bucket_quota": False,
        }
        rules = RuleSet.from_dict({"steal_radar": radar})
        snap = main._make_rules_snapshot(
            rules, rules_used="synthetic", rules_warning=None,
            meta={}, warnings=[], source="synthetic",
        )
        settings = _party_settings(
            tmp, db_path=db_path, wecom_to_users="", wecom_to_parties="1",
            tg_broadcast_chat_ids=(-1001,), enable_photo_cards=False,
        )
        deep = _FakeStealDeepSeek(raw)
        mgr = StealRadarManager(
            db_path=db_path, settings=settings, snapshot_getter=lambda: snap,
            deepseek=deep, xianbao_public=_FakeStealXB(), wecom_client=NS(binding=BINDING),
            dispatcher=None, enable_patrol=False, clock=lambda: T0,
        )
        mgr._accepting = True
        mgr._generation = 1
        return mgr, db_path, snap, settings

    async def _send_meta_and_capture(self, meta: dict) -> dict:
        posted = []

        def handler(req):
            if req.url.path.endswith("/gettoken"):
                return httpx.Response(200, json={
                    "errcode": 0, "access_token": "tok", "expires_in": 7200,
                })
            if req.url.path.endswith("/message/send"):
                posted.append(json.loads(req.content))
                return httpx.Response(200, json={"errcode": 0})
            return httpx.Response(404)

        client = WeComClient(
            corp_id=CORP, agent_id=AGENT, secret=SECRET,
            to_users=(), to_parties=("1",),
            transport=httpx.MockTransport(handler),
        )
        self.addAsyncCleanup(client.aclose)
        result = await client.send_card(meta)
        self.assertEqual(result["category"], "ok")
        return posted[-1]

    async def test_scored_and_strict_steal_full_party_broadcasts_and_contradiction(self):
        for mode in ("scored", "strict"):
            with self.subTest(mode=mode):
                tmp = _tempdir(self)
                mgr, db_path, snap, settings = self._manager(
                    tmp, mode=mode, raw=self._raw(score=8, is_mega=True),
                )
                res = await mgr._evaluate_candidate(
                    self._candidate(1), snapshot=snap, generation=mgr._generation,
                )
                self.assertTrue(res["ok"], res)
                with closing(connect(db_path)) as conn:
                    rows = [dict(r) for r in conn.execute(
                        "SELECT id, kind, chat_id, html_text, reply_markup_json FROM notify_queue ORDER BY id"
                    ).fetchall()]
                kinds = [r["kind"] for r in rows]
                self.assertEqual(
                    kinds, ["steal_alert", "broadcast:steal_alert", "wecom:steal_alert"]
                )
                tg_private = rows[0]["html_text"]
                self.assertIn("<b>🔥 囤货刚需｜", tg_private)
                self.assertIn("示例牌 合成清洁液", tg_private)
                self.assertIn("<b>🔥 囤货刚需｜", rows[1]["html_text"])
                wecom_row = rows[2]
                self.assertEqual(wecom_row["chat_id"], 0)
                outer = parse_wecom_queue_envelope(wecom_row["reply_markup_json"])
                self.assertIsNotNone(outer)
                meta = outer["meta"]
                self.assertEqual(meta["to_users"], [])
                self.assertEqual(meta["to_parties"], ["1"])
                self.assertTrue(meta["title"].startswith("🔥 囤货刚需｜"))
                self.assertIn("🔥 囤货刚需｜", wecom_row["html_text"])
                if mode == "scored":
                    self.assertIn("好价评分", tg_private)
                    self.assertIn("<b>好价评分</b>：8 分", tg_private)
                    self.assertIn("好价评分：8 分", wecom_row["html_text"])
                else:
                    self.assertNotIn("好价评分", tg_private)
                    self.assertNotIn("好价评分", wecom_row["html_text"])
                sent = await self._send_meta_and_capture(meta)
                self.assertEqual(sent.get("toparty"), "1")
                self.assertNotIn("touser", sent)

        # 9-point contradiction: private only, no broadcast/wecom.
        tmp = _tempdir(self)
        contradiction_raw = self._raw(score=9, is_mega=False)
        mgr, db_path, snap, _settings = self._manager(
            tmp, mode="scored", raw=contradiction_raw,
        )
        res = await mgr._evaluate_candidate(
            self._candidate(2), snapshot=snap, generation=mgr._generation,
        )
        self.assertTrue(res["ok"], res)
        with closing(connect(db_path)) as conn:
            rows = [dict(r) for r in conn.execute(
                "SELECT kind, chat_id, html_text FROM notify_queue ORDER BY id"
            ).fetchall()]
        self.assertEqual([(r["kind"], r["chat_id"]) for r in rows], [("steal_alert", OWNER)])
        self.assertIn("🔥 囤货刚需｜", rows[0]["html_text"])
        self.assertIn("好价评分", rows[0]["html_text"])
        self.assertIn("模型评分与大漏标志矛盾", rows[0]["html_text"])

    async def test_watch_notification_pure_parties_and_context(self):
        settings = _party_settings(
            wecom_to_users="", wecom_to_parties="1",
            watch_broadcast_enabled=True,
        )
        ctx = wecom.watch_outlet_context(settings, object())
        self.assertEqual(ctx["to_users"], [])
        self.assertEqual(ctx["to_parties"], ["1"])
        payload = build_wecom_watch_notification(
            title="示例牌 东北大米 5kg",
            price_cents=3990,
            source_text="线报",
            url=ITEM_URL,
            to_users=ctx["to_users"],
            to_parties=ctx["to_parties"],
            binding=ctx["binding"],
        )
        self.assertIsNotNone(payload)
        meta = parse_wecom_queue_meta(payload["reply_markup_json"])
        self.assertEqual(meta["to_users"], [])
        self.assertEqual(meta["to_parties"], ["1"])
        sent = await self._send_meta_and_capture(meta)
        self.assertEqual(sent.get("toparty"), "1")
        self.assertNotIn("touser", sent)


class VersionTests(unittest.TestCase):
    def test_version(self):
        self.assertEqual(app.__version__, "1.1.37")


if __name__ == "__main__":
    unittest.main()
