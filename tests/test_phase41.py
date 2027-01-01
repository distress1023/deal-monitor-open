"""v1.1.8 regression tests: dairy import-only mode, webhook images fallback & SSRF guard,
safe gate expansion/brand de-dup, verified head brands, pending pagination and cache sweeps."""
from __future__ import annotations

import asyncio
import json
import os
import shutil
import struct
import tempfile
import unittest
from contextlib import closing
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

import httpx

from app import cards, db, main, media_fetcher, pipeline, prefilter
from app.benchmark import (
    BenchmarkSnapshot,
    XianbaoPriceClient,
    classify_alert,
    is_verified_head_brand,
    verified_brand_tier,
)
from app.calculator import PROCESSED_MEAT_RISK_FLAG, compute_price, validate_import_evidence
from app.config import DEFAULT_RULES_EXAMPLE, Settings, load_rules, load_settings
from app.db import DECISION_PENDING, fetch_pending_event_ids, init_db, insert_event
from app.llm_parser import LLMAnalysis, PROMPT_VERSION, SYSTEM_PROMPT
from app.media_fetcher import (
    DownloadedImage,
    MediaFetcher,
    validate_image_url,
    validate_webhook_image_url,
)
from app.models import RawDeal
from app.adapters.xianbao import parse_xianbao_payload
from app.prefilter import build_fingerprint_key, evaluate, evaluate_gates
from app.watches import parse_watch_args

T0 = 1_800_000_000
OWNER = 42


def _tempdir(testcase: unittest.TestCase) -> Path:
    path = Path(tempfile.mkdtemp(prefix="deal-monitor-p41-"))
    testcase.addCleanup(lambda: shutil.rmtree(path, True))
    return path


def _analysis_data(**overrides):
    data = {
        "is_target_deal": True,
        "category": "乳品-常规纯牛奶",
        "brand": "德亚",
        "series_or_product": "纯牛奶",
        "brand_tier": "head",
        "platform": "京东",
        "price_scope": "order_total",
        "price_already_after_rebate": False,
        "final_cash_price": 39.9,
        "rebate_scope": "none",
        "rebate_cash_value": 0,
        "rebate_points_text": None,
        "rebate_desc": "",
        "unit_spec_value": 250,
        "unit_spec_unit": "ml",
        "packs_per_item": 24,
        "buy_quantity": 1,
        "tissue_layers": None,
        "tissue_size": None,
        "is_genuine_import": True,
        "import_origin_evidence": "新西兰原装进口",
        "evidence_quotes": ["39.9元"],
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
        "source": "xianbao_haodan",
        "title": "德亚 纯牛奶 250ml×24盒 39.9元 新西兰原装进口",
        "summary": "下单1件实付39.9元，新西兰原装进口",
        "price_raw": "39.9",
        "url": "https://www.smzdm.com/p/900000901/",
    }
    data.update(overrides)
    return RawDeal(**data)


def _jpeg_bytes(width: int = 640, height: int = 640) -> bytes:
    return b"\xff\xd8\xff\xc0\x00\x0b\x08" + struct.pack(">HH", height, width) + b"\x01\x01\x11\x00\xff\xd9"


class DairyImportOnlyTests(unittest.IsolatedAsyncioTestCase):
    def test_rules_example_defaults_and_prompt(self):
        rules = load_rules(DEFAULT_RULES_EXAMPLE)
        self.assertFalse(rules.dairy_import_only)
        for field in ("dairy_keywords", "dairy_domestic_brands", "dairy_import_brands", "dairy_import_clues"):
            self.assertTrue(getattr(rules, field), field)
        self.assertIn("纯牛奶", rules.dairy_keywords)
        self.assertIn("伊利", rules.dairy_domestic_brands)
        self.assertIn("德亚", rules.dairy_import_brands)
        self.assertIn("原装进口", rules.dairy_import_clues)
        self.assertEqual(PROMPT_VERSION, "p2.1-llm-20270101-7")
        for needle in ("乳品-*", "进口奶源", "澳洲奶源", "进口菌种", "原装进口"):
            self.assertIn(needle, SYSTEM_PROMPT)

    def test_env_override_optional(self):
        with mock.patch.dict(os.environ, {"DAIRY_IMPORT_ONLY": ""}, clear=False):
            self.assertIsNone(load_settings(seed_dotenv=False).dairy_import_only)
        with mock.patch.dict(os.environ, {"DAIRY_IMPORT_ONLY": "true"}, clear=False):
            self.assertTrue(load_settings(seed_dotenv=False).dairy_import_only)
        with mock.patch.dict(os.environ, {"DAIRY_IMPORT_ONLY": "false"}, clear=False):
            self.assertFalse(load_settings(seed_dotenv=False).dairy_import_only)

    def test_prefilter_gate_domestic_import_weak_and_bread_exemption(self):
        rules = load_rules(DEFAULT_RULES_EXAMPLE)
        rules.dairy_import_only = True
        cases = [
            ("伊利 纯牛奶 250ml×24盒 39.9元", "dairy_domestic_brand:"),
            ("金典 纯牛奶 250ml×16盒 49.9元", "dairy_domestic_brand:"),
            ("蒙牛 特仑苏 纯牛奶 250ml×12盒 49.9元", "dairy_domestic_brand:"),
            ("君乐宝 悦鲜活 鲜牛奶 1L 19.9元", "dairy_domestic_brand:"),
            ("某品牌 纯牛奶 250ml×24盒 39.9元", "dairy_import_required"),
            ("澳洲奶源 纯牛奶 250ml×24盒 39.9元", "dairy_import_required"),
            ("进口菌种 酸奶 100g×10 29.9元", "dairy_import_required"),
        ]
        for title, prefix in cases:
            gate = evaluate_gates(_deal(title=title, summary="实付39.9元", price_raw="39.9"), rules)
            self.assertIsNotNone(gate, title)
            self.assertTrue(str(gate).startswith(prefix), (title, gate))
        passed = [
            "德亚 纯牛奶 250ml×24盒 39.9元",
            "Weidendorf 纯牛奶 1L×12盒 99元",
            "纽仕兰 纯牛奶 250ml×24盒 59元",
            "某品牌 新西兰原装进口 纯牛奶 250ml×24盒 49.9元",
            "某品牌 德国进口 酸奶 100g×10 29.9元",
            "桃李 牛奶吐司 400g 12元",
            "盼盼 鲜奶面包 400g 12元",
            "某品牌 酸奶吐司 400g 12元",
        ]
        for title in passed:
            gate = evaluate_gates(_deal(title=title, summary="实付39.9元", price_raw="39.9"), rules)
            self.assertIsNone(gate, (title, gate))

    def test_stage2_strict_import_check_and_manual_buy_unaffected(self):
        weak = _analysis(is_genuine_import=True, import_origin_evidence="新西兰奶源")
        self.assertEqual(validate_import_evidence(weak, "德亚 纯牛奶 新西兰奶源", "实付39.9元")[0], False)
        calc_weak = compute_price(
            weak, title="德亚 纯牛奶 250ml×24盒 新西兰奶源 39.9元", summary="实付39.9元",
            dairy_import_only=True,
        )
        self.assertFalse(calc_weak.ok)
        self.assertEqual(calc_weak.invalid_reason, "non_import")
        calc_not_import = compute_price(
            _analysis(is_genuine_import=False, import_origin_evidence=None),
            title="德亚 纯牛奶 250ml×24盒 39.9元", summary="实付39.9元", dairy_import_only=True,
        )
        self.assertEqual(calc_not_import.invalid_reason, "non_import")
        # Manual /buy style call keeps default dairy_import_only=False and still calculates.
        calc_manual = compute_price(
            _analysis(is_genuine_import=False, import_origin_evidence=None),
            title="蒙牛 纯牛奶 250ml×24盒 39.9元", summary="实付39.9元",
        )
        self.assertTrue(calc_manual.ok, calc_manual.invalid_reason)
        calc_good = compute_price(
            _analysis(), title="德亚 纯牛奶 250ml×24盒 39.9元 新西兰原装进口",
            summary="实付39.9元，新西兰原装进口", dairy_import_only=True,
        )
        self.assertTrue(calc_good.ok, calc_good.invalid_reason)
        self.assertEqual(calc_good.standard_unit_label, "元/L")

    async def test_evaluate_analysis_drops_non_import_milk_only_when_enabled(self):
        db_path = str(_tempdir(self) / "dairy.db")
        init_db(db_path)
        domestic = _analysis(
            brand="伊利", is_genuine_import=False, import_origin_evidence=None,
            series_or_product="纯牛奶",
        )
        from app.db import DECISION_DROPPED_NON_IMPORT
        out_off = await pipeline.evaluate_analysis(
            db_path=db_path, deal=_deal(title="伊利 纯牛奶 250ml×24盒 39.9元", summary="实付39.9元"),
            analysis=domestic, now=T0, dry_run=True, chat_id=None, persist=False,
        )
        self.assertNotEqual(out_off.decision, DECISION_DROPPED_NON_IMPORT)
        out_on = await pipeline.evaluate_analysis(
            db_path=db_path, deal=_deal(title="伊利 纯牛奶 250ml×24盒 39.9元", summary="实付39.9元"),
            analysis=domestic, now=T0, dry_run=True, chat_id=None, persist=False,
            dairy_import_only=True,
        )
        self.assertEqual(out_on.decision, DECISION_DROPPED_NON_IMPORT)
        self.assertIn("non_import", out_on.reason)


class WebhookImagesTests(unittest.IsolatedAsyncioTestCase):
    def test_parse_images_variants_limit_and_fingerprint_unchanged(self):
        payload = {
            "title": "三全 猪肉水饺 500g 8元",
            "summary": "实付8元",
            "price_raw": "8",
            "images": [
                " https://img.example.com/a.jpg ", "", {"url": "https://img.example.com/b.jpg"},
                {"src": "https://img.example.com/c.jpg"}, "https://img.example.com/a.jpg",
            ],
            "imgs": "https://img.example.com/d.jpg",
        }
        deal = parse_xianbao_payload(payload)
        self.assertEqual(
            deal.images,
            [
                "https://img.example.com/a.jpg", "https://img.example.com/b.jpg",
                "https://img.example.com/c.jpg", "https://img.example.com/d.jpg",
            ],
        )
        many = parse_xianbao_payload({"title": "x", "images": [f"https://img.example.com/{i}.jpg" for i in range(12)]})
        self.assertEqual(len(many.images), 8)
        for alias in ("image", "pic", "图片"):
            parsed = parse_xianbao_payload({"title": "x", alias: " https://img.example.com/x.jpg "})
            self.assertEqual(parsed.images, ["https://img.example.com/x.jpg"])
        base = parse_xianbao_payload({"title": "三全 水饺 500g 8元", "summary": "实付8元", "price_raw": "8"})
        with_img = parse_xianbao_payload({"title": "三全 水饺 500g 8元", "summary": "实付8元", "price_raw": "8", "images": ["https://img.example.com/a.jpg"]})
        self.assertEqual(
            build_fingerprint_key(base.title, base.content, base.summary, base.price_raw, fallback_url=base.url),
            build_fingerprint_key(with_img.title, with_img.content, with_img.summary, with_img.price_raw, fallback_url=with_img.url),
        )

    def test_webhook_image_validator_ssrf_and_zdm_unchanged(self):
        public = {"img.example.com": ["93.184.216.34"]}
        self.assertTrue(validate_webhook_image_url("https://img.example.com/a.jpg", resolver=public.get, check_dns=True))
        self.assertTrue(validate_webhook_image_url("https://img.example.com/a.jpg", check_dns=False))
        for bad in (
            "http://img.example.com/a.jpg",
            "https://user:pass@img.example.com/a.jpg",
            "https://img.example.com:8443/a.jpg",
            "https://127.0.0.1/a.jpg",
            "https://localhost/a.jpg",
            "https://intranet/a.jpg",
            "https://printer.local/a.jpg",
            "https://svc.internal/a.jpg",
            "https://box.lan/a.jpg",
            "https://host.home.arpa/a.jpg",
            "https://img.example.com/",
            "https://img.example.com/" + "a" * 2000,
        ):
            self.assertFalse(validate_webhook_image_url(bad, resolver=public.get, check_dns=True), bad)
        self.assertFalse(validate_webhook_image_url("https://img.example.com/a.jpg", resolver=lambda h: None, check_dns=True))
        self.assertFalse(validate_webhook_image_url("https://img.example.com/a.jpg", resolver=lambda h: ["127.0.0.1"], check_dns=True))
        self.assertFalse(validate_webhook_image_url("https://img.example.com/a.jpg", resolver=lambda h: ["10.0.0.5"], check_dns=True))
        self.assertFalse(validate_webhook_image_url("https://img.example.com/a.jpg", resolver=lambda h: ["169.254.169.254"], check_dns=True))
        self.assertFalse(validate_webhook_image_url("https://img.example.com/a.jpg", resolver=lambda h: ["93.184.216.34", "172.16.1.9"], check_dns=True))
        self.assertFalse(validate_webhook_image_url("https://[::1]/a.jpg", check_dns=False))
        # Original zdmimg-only validator remains unchanged (ssrf tests continue to pass).
        self.assertTrue(validate_image_url("https://q.zdmimg.com/a.png", check_dns=False))
        self.assertFalse(validate_image_url("https://img.example.com/a.jpg", check_dns=False))

    async def test_fetch_webhook_image_prefers_non_thumbnail_max_two_and_downloads(self):
        asked: list[str] = []

        def handler(req: httpx.Request) -> httpx.Response:
            asked.append(str(req.url))
            return httpx.Response(200, content=_jpeg_bytes(600, 600), headers={"content-type": "image/jpeg"})

        fetcher = MediaFetcher(
            transport=httpx.MockTransport(handler), resolver=lambda host: ["93.184.216.34"],
        )
        self.addAsyncCleanup(fetcher.aclose)
        thumb = "https://img.example.com/a_a200.jpg"
        okay = "https://img.example.com/main.jpg"
        third = "https://img.example.com/third.jpg"
        image = await fetcher.fetch_webhook_image([thumb, okay, third], budget=2.0)
        self.assertIsNotNone(image)
        self.assertEqual(asked, [okay])  # non-thumbnail attempted first; success stops retries
        # Cached URL needs no second HTTP request.
        asked.clear()
        bad = await fetcher.fetch_webhook_image(["https://img.example.com/main.jpg"], budget=1.0)
        self.assertIsNotNone(bad)
        self.assertEqual(asked, [])
        # At most two candidates attempted, non-thumbnails first; thumbnails are last resorts.
        failed: list[str] = []

        def failing(req: httpx.Request) -> httpx.Response:
            failed.append(str(req.url))
            return httpx.Response(503)

        fail_thumb = "https://img.example.com/fallback_a200.jpg"
        fail_a = "https://img.example.com/first.jpg"
        fail_b = "https://img.example.com/second.jpg"
        fail_c = "https://img.example.com/third_try.jpg"
        failing_fetcher = MediaFetcher(
            transport=httpx.MockTransport(failing), resolver=lambda host: ["93.184.216.34"],
        )
        self.addAsyncCleanup(failing_fetcher.aclose)
        self.assertIsNone(await failing_fetcher.fetch_webhook_image(
            [fail_thumb, fail_c, fail_b, fail_a], budget=2.0,
        ))
        self.assertEqual(failed, [fail_c, fail_b])
        # A private host is rejected (fail-closed DNS) before any request is made.
        private_asked: list[str] = []

        def private_handler(req: httpx.Request) -> httpx.Response:
            private_asked.append(str(req.url))
            return httpx.Response(200, content=_jpeg_bytes(600, 600), headers={"content-type": "image/jpeg"})

        priv = MediaFetcher(transport=httpx.MockTransport(private_handler), resolver=lambda host: ["10.1.2.3"])
        self.addAsyncCleanup(priv.aclose)
        self.assertIsNone(await priv.fetch_webhook_image(["https://img.example.com/main.jpg"], budget=1.0))
        self.assertEqual(private_asked, [])

    async def test_main_webhook_image_fallback_snapshot_wb_post_id(self):
        tmp = _tempdir(self)
        db_path = str(tmp / "fallback.db")
        init_db(db_path)

        class FakeDeepSeek:
            model = "fake"

            async def analyze(self, deal, quota_check=None):
                return _analysis(
                    category="面点-常规猪肉水饺馄饨", brand="三全", series_or_product="猪肉水饺",
                    final_cash_price=8.0, unit_spec_value=500, unit_spec_unit="g",
                    packs_per_item=1, buy_quantity=1, evidence_quotes=["8元"],
                    is_genuine_import=False, import_origin_evidence=None,
                )

        class FakeMedia:
            def __init__(self) -> None:
                self.webhook_calls = 0

            async def fetch_for_card(self, url, budget=None):
                return None

            async def fetch_webhook_image(self, urls, budget=None):
                self.webhook_calls += 1
                return DownloadedImage(
                    content=_jpeg_bytes(640, 640), mime="image/jpeg", width=640, height=640,
                    url="https://img.example.com/main.jpg",
                )

        fake_media = FakeMedia()
        settings = Settings(
            dry_run=False, webhook_token="tok", db_path=db_path, log_dir=str(tmp / "logs"),
            rules_path=str(DEFAULT_RULES_EXAMPLE), tg_bot_token="test-bot-token", tg_allowed_chat_id=OWNER,
            tg_broadcast_chat_ids=(), deepseek_api_key="key", deepseek_model="fake",
            daily_llm_cap=100, enable_photo_cards=True, enable_monthly_report=False,
        )
        app = SimpleNamespace(
            state=SimpleNamespace(
                settings=settings, deepseek=FakeDeepSeek(), xianbao_client=None,
                xianbao_public=None, rules=load_rules(DEFAULT_RULES_EXAMPLE), media_fetcher=fake_media,
                dispatcher=None, bot=None, dairy_import_only=False,
            )
        )
        deal = parse_xianbao_payload({
            "title": "三全 猪肉水饺 500g 8元", "summary": "实付8元", "price_raw": "8",
            "url": "https://news.example.com/deal/900000888",
            "images": ["https://img.example.com/main.jpg"],
        })
        self.assertEqual(deal.images, ["https://img.example.com/main.jpg"])
        eid = insert_event(db_path, deal=deal, decision=DECISION_PENDING, reason="pending_llm;prefilter:none", now=T0)
        await main._process_pending_event(app, eid)
        self.assertEqual(fake_media.webhook_calls, 1)
        with closing(db.connect(db_path)) as conn:
            row = dict(conn.execute("SELECT * FROM card_snapshots WHERE card_id = ?", (str(eid),)).fetchone())
        self.assertEqual(row["main_image_url"], "https://img.example.com/main.jpg")
        self.assertEqual(row["detail_image_url"], None)
        self.assertEqual(row["media_role"], "product")
        self.assertTrue(str(row["post_id"]).startswith("wb:"))
        self.assertEqual(cards.media_cache_source(row), "webhook")

    async def test_card_delivery_retry_download_webhook_fallback_compat_and_source(self):
        class Sender:
            def __init__(self) -> None:
                self.photo_calls: list[dict] = []

            async def send_photo_card(self, caption, **kwargs):
                self.photo_calls.append({"caption": caption, **kwargs})
                return {"ok": True, "status": "ok", "message_id": 1, "file_id": "NEWFILE"}

            async def send_message_result(self, text, **kwargs):
                return {"ok": True, "status": "ok", "message_id": 1}

        class OldDouble:
            def __init__(self) -> None:
                self.calls: list[str] = []

            def get_cached_image(self, url):
                return None

            async def download_image(self, url):  # no allow_webhook_host kwarg
                self.calls.append(url)
                return DownloadedImage(
                    content=_jpeg_bytes(640, 640), mime="image/jpeg", width=640, height=640, url=url,
                )

        class NewDouble(OldDouble):
            def __init__(self) -> None:
                super().__init__()
                self.flags: list[bool] = []

            async def download_image(self, url, allow_webhook_host=False):
                self.flags.append(bool(allow_webhook_host))
                return await super().download_image(url)

        async def _setup():
            db_path = str(_tempdir(self) / "deliver.db")
            init_db(db_path)
            tissue_analysis = _analysis(
                category="纸品-抽纸常规3层", brand="洁柔", series_or_product="抽纸",
                brand_tier="head", final_cash_price=20.95, unit_spec_value=120, unit_spec_unit="抽",
                packs_per_item=18, buy_quantity=1, tissue_layers=3, tissue_size=None,
                evidence_quotes=["20.95元"], is_genuine_import=False, import_origin_evidence=None,
            )
            tissue_deal = _deal(
                title="洁柔 抽纸 3层120抽18包 20.95元", summary="实付20.95元",
                price_raw="20.95", url="https://www.smzdm.com/p/900000889/",
            )
            calc = compute_price(tissue_analysis, title=tissue_deal.title, summary=tissue_deal.summary)
            snap = cards.build_card_snapshot_data(
                card_id="c-webhook", event_id=1, chat_id=OWNER, deal=tissue_deal,
                analysis=tissue_analysis, calc=calc, tier="normal", now=T0,
                source_media={"post_id": "wb:abc", "main_image_url": "https://img.example.com/retry.jpg"},
            )
            with closing(db.connect(db_path)) as conn:
                db._insert_card_snapshot_tx(conn, snap)
            return db_path

        item = {
            "id": 1, "event_id": 1, "chat_id": OWNER, "card_id": "c-webhook", "kind": "normal",
            "html_text": "fallback", "reply_markup_json": None, "unit_price": 1.0,
            "version": 1, "claimed_at": T0,
        }
        for fetcher, expect_flags in ((OldDouble(), None), (NewDouble(), [True])):
            db_path = await _setup()
            sender = Sender()
            service = cards.CardDeliveryService(
                db_path, sender, media_fetcher=fetcher, enable_photo_cards=True,
            )
            result = await service.deliver(item)
            self.assertTrue(result.ok, result)
            self.assertEqual(fetcher.calls, ["https://img.example.com/retry.jpg"])
            self.assertTrue(sender.photo_calls)
            if expect_flags is not None:
                self.assertEqual(fetcher.flags, expect_flags)
            with closing(db.connect(db_path)) as conn:
                cached = conn.execute(
                    "SELECT telegram_file_id FROM media_cache WHERE source='webhook' AND post_id='wb:abc' AND media_role='product'"
                ).fetchone()
            self.assertIsNotNone(cached)
            self.assertEqual(cached["telegram_file_id"], "NEWFILE")


class GateBrandAndMiscTests(unittest.IsolatedAsyncioTestCase):
    def test_gate_expansion_and_air_fryer_food_exemption(self):
        rules = load_rules(DEFAULT_RULES_EXAMPLE)
        for term in ("雪糕", "冰淇淋", "优酸乳", "火腿肠", "空气炸锅", "电饭煲", "猫粮", "代金券"):
            self.assertIn(term, rules.gate_blocklist)
        self.assertIsNotNone(evaluate_gates(_deal(title="空气炸锅 5L 家用 199元", summary="实付199元", price_raw="199"), rules))
        for title in ("空气炸锅 鸡块 1kg 39.9元", "空气炸锅 烤肠 500g 29.9元", "空气炸锅 半成品 食材 1kg 39.9元"):
            self.assertIsNone(evaluate_gates(_deal(title=title, summary="实付39.9元", price_raw="39.9"), rules), title)
        for title in ("巧乐兹 雪糕 10支 39.9元", "某 电饭煲 4L 499元", "某 猫粮 5kg 99元"):
            self.assertIsNotNone(evaluate_gates(_deal(title=title, summary="实付39.9元", price_raw="39.9"), rules), title)

    def test_seven_subbrands_removed_from_parent_aliases_and_no_double_hit(self):
        rules = load_rules(DEFAULT_RULES_EXAMPLE)
        self.assertNotIn("安慕希", rules.brand_aliases["伊利"])
        self.assertNotIn("优酸乳", rules.brand_aliases["伊利"])
        for name in ("特仑苏", "每日鲜语", "真果粒", "酸酸乳"):
            self.assertNotIn(name, rules.brand_aliases["蒙牛"])
        self.assertNotIn("莫斯利安", rules.brand_aliases["光明"])
        self.assertNotIn("优倍", rules.brand_aliases["光明"])
        self.assertNotIn("香满园", rules.brand_aliases["金龙鱼"])
        self.assertNotIn("悦鲜活", rules.brand_aliases["君乐宝"])
        for standalone in ("安慕希", "特仑苏", "每日鲜语", "莫斯利安", "优倍", "香满园", "悦鲜活"):
            self.assertIn(standalone, rules.brand_aliases)
        checks = [
            ("安慕希 酸奶 200g×10 59元", "安慕希", ("伊利",)),
            ("特仑苏 纯牛奶 250ml×12盒 49.9元", "特仑苏", ("蒙牛",)),
            ("每日鲜语 鲜奶 1L 19.9元", "每日鲜语", ("蒙牛",)),
            ("莫斯利安 酸奶 200g×10 49元", "莫斯利安", ("光明",)),
            ("优倍 鲜奶 1L 19.9元", "优倍", ("光明",)),
            ("香满园 面粉 5kg 29.9元", "香满园", ("金龙鱼",)),
            ("悦鲜活 鲜牛奶 1L 19.9元", "悦鲜活", ("君乐宝",)),
        ]
        for title, expected, absent in checks:
            hits = evaluate(_deal(title=title, summary="实付19.9元", price_raw="19.9"), rules).brand_hits
            self.assertIn(expected, hits, title)
            for parent in absent:
                self.assertNotIn(parent, hits, (title, hits))

    def test_verified_head_brand_and_unknown_layers(self):
        self.assertTrue(is_verified_head_brand("三全", "面点-常规猪肉水饺馄饨"))
        self.assertTrue(is_verified_head_brand("Tempo", "纸品-抽纸常规3层"))
        self.assertTrue(is_verified_head_brand("Tyson", "冻肉-鸡腿鸡胸翅根"))
        self.assertTrue(is_verified_head_brand("五梁红", "米-常规东北米"))
        self.assertFalse(is_verified_head_brand("虚构米牌", "米-南方丝苗油粘米"))
        self.assertFalse(is_verified_head_brand("三全", "米-常规东北米"))
        self.assertEqual(verified_brand_tier("虚构米牌", "米-南方丝苗油粘米"), "other")
        self.assertEqual(verified_brand_tier("三全", "面点-常规猪肉水饺馄饨"), "head")
        self.assertEqual(
            verified_brand_tier({"brand": "虚构米牌", "brand_tier": "head"}, "米-南方丝苗油粘米"),
            "other",
        )
        couple = _analysis(
            category="米-南方丝苗油粘米", brand="虚构米牌", series_or_product="香米",
            brand_tier="head", final_cash_price=71.75, unit_spec_value=5, unit_spec_unit="kg",
            packs_per_item=4, buy_quantity=1, evidence_quotes=["71.75元"],
            is_genuine_import=False, import_origin_evidence=None,
        )
        deal = _deal(title="虚构米牌 香米 5kg×4 71.75元", summary="实付71.75元", price_raw="71.75")
        calc = compute_price(couple, title=deal.title, summary=deal.summary)
        cls = classify_alert(
            calc=calc,
            benchmark=BenchmarkSnapshot(0, 0, None, None, cold_start=True),
            analysis=couple, history_low="", cold_start_baselines=load_rules(DEFAULT_RULES_EXAMPLE).cold_start_baselines,
        )
        self.assertIsNone(cls.tier)

    def test_watch_args_quotes_and_model_numbers(self):
        self.assertEqual(parse_watch_args(["iPhone", "16"]), ("iPhone 16", None, None))
        self.assertEqual(parse_watch_args(["iPhone", "16", "5000"]), ("iPhone 16", 500000, None))
        self.assertEqual(parse_watch_args(["Redmi", "Note", "13"]), ("Redmi Note 13", None, None))
        self.assertEqual(parse_watch_args(["Tempo", "50"]), ("Tempo", 5000, None))
        self.assertEqual(parse_watch_args(["Persil", "50"]), ("Persil", 5000, None))
        self.assertEqual(parse_watch_args(["咖啡豆", "50"]), ("咖啡豆", 5000, None))
        self.assertEqual(parse_watch_args(["牛奶", "35元"]), ("牛奶", 3500, None))
        self.assertEqual(parse_watch_args(['"iPhone 16"', "5000"]), ("iPhone 16", 500000, None))
        self.assertEqual(parse_watch_args(["“iPhone 16”"]), ("iPhone 16", None, None))
        self.assertEqual(parse_watch_args(["「咖啡豆」", "40元"]), ("咖啡豆", 4000, None))

    async def test_negated_processed_rejects_and_zero_edge_cases(self):
        base = dict(category="冻肉-牛肉卷肥牛牛腩", brand="恒都", series_or_product="肥牛卷",
                    final_cash_price=36.0, unit_spec_value=1, unit_spec_unit="kg", evidence_quotes=["36元"])
        for title, expected in (
            ("恒都 拒绝调理肥牛卷 1kg 36元", False),
            ("恒都 0调理肥牛卷 1kg 36元", False),
            ("恒都 500调理肥牛卷 1kg 36元", True),
            ("恒都 非拼接调理肉 1kg 36元", True),
            ("恒都 调理肥牛卷 1kg 36元", True),
        ):
            an = _analysis(**base)
            calc = compute_price(an, title=title, summary="实付36元")
            self.assertEqual(PROCESSED_MEAT_RISK_FLAG in calc.risk_flags, expected, title)

    async def test_pending_pagination_all_and_bounded_schedule(self):
        db_path = str(_tempdir(self) / "paging.db")
        init_db(db_path)
        with closing(db.connect(db_path)) as conn:
            conn.executemany(
                "INSERT INTO event_log(raw_payload,created_at,processing_status,decision) VALUES ('{}',?,'pending','pending')",
                [(T0,)] * 201,
            )
            conn.commit()
        self.assertEqual(len(fetch_pending_event_ids(db_path)), 201)
        self.assertEqual(len(fetch_pending_event_ids(db_path, 200)), 200)
        rest = fetch_pending_event_ids(db_path, 200, after_id=200)
        self.assertEqual(rest, [201])

        active = 0
        max_active = 0
        processed: list[int] = []

        async def fake_process(app, eid):
            nonlocal active, max_active
            active += 1
            max_active = max(max_active, active)
            await asyncio.sleep(0.005)
            processed.append(eid)
            active -= 1

        app = SimpleNamespace(
            state=SimpleNamespace(
                settings=SimpleNamespace(db_path=db_path), background_tasks=set(),
            )
        )
        with mock.patch.object(main, "_process_pending_event", side_effect=fake_process):
            scheduled = await main._schedule_pending_events(app, page_size=50, concurrency=4)
            self.assertEqual(scheduled, 201)
            tasks = list(app.state.background_tasks)
            self.assertTrue(tasks)
            await asyncio.gather(*tasks)
        self.assertEqual(len(processed), 201)
        self.assertLessEqual(max_active, 4)
        self.assertEqual(sorted(processed), list(range(1, 202)))

    async def test_cache_sweeps_bound_and_expire(self):
        from app.xianbao_public import XianbaoPublicClient
        clock = [0.0]

        async def sleep(_):
            return None

        public = XianbaoPublicClient(
            transport=httpx.MockTransport(lambda req: httpx.Response(200, json={"result": {}})),
            clock=lambda: clock[0], consensus_cache_ttl=300,
        )
        self.addAsyncCleanup(public.aclose)
        for i in range(3):
            await public.status_summary([str(900030000 + i * 60 + j) for j in range(60)])
            clock[0] += 301
        self.assertLessEqual(len(public._consensus_cache), 60)

        clock[0] = 0.0
        price = XianbaoPriceClient(
            transport=httpx.MockTransport(lambda req: httpx.Response(200, json={"code": 0, "data": {"x": 1}})),
            clock=lambda: clock[0], cache_ttl=10,
        )
        self.addAsyncCleanup(price.aclose)
        for i in range(5):
            await price.fetch_by_article_id(900040000 + i)
        self.assertEqual(len(price._cache), 5)
        clock[0] += 11
        await price.fetch_by_article_id(900040099)
        self.assertLessEqual(len(price._cache), 2)


if __name__ == "__main__":
    unittest.main()
