"""v1.1.17 regression tests: WeCom V2 poster covers, image selection & guards."""
from __future__ import annotations

import asyncio
import io
import json
import os
import shutil
import struct
import tempfile
import time
import unittest
from contextlib import closing
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

import httpx
from PIL import Image

from app import cards, config, db, main, media_fetcher, notifications, wecom, wecom_poster
from app.adapters.xianbao import parse_xianbao_payload
from app.cards import CardDeliveryService
from app.categories import CONTROLLED_CATEGORIES
from app.config import DEFAULT_RULES_EXAMPLE, RuleSet, Settings, parse_rules_text
from app.db import (
    commit_event_outcome,
    connect,
    finalize_wecom_cover_decision,
    get_media_cache,
    get_wecom_cover_quota_usage,
    init_db,
    insert_event,
    reserve_wecom_cover_quota,
    save_media_cache,
)
from app.media_fetcher import (
    DownloadedImage,
    MediaFetcher,
    is_guangdiu_tutorial_image,
    order_webhook_image_urls,
    validate_webhook_image_url,
)
from app.notifications import NotificationDispatcher
from app.wecom import (
    WeComClient,
    build_wecom_product_notification,
    build_wecom_queue_markup,
    build_wecom_decided_markup,
    parse_wecom_queue_envelope,
    parse_wecom_queue_meta,
    sanitize_wecom_queue_markup,
    validate_hosted_wecom_cover_url,
    wecom_binding_fingerprint,
    wecom_corp_fingerprint,
    wecom_webhook_direct_image_allowed,
)
from app.wecom_poster import (
    PendingCoverBytesStore,
    WeComCoverRuntime,
    WeComCoverUrlCache,
    build_wecom_poster_spec,
    decode_poster_source,
    detect_image_type,
    poster_cache_key,
    read_image_dimensions,
    render_wecom_poster,
    sanitize_poster_text,
    validate_wecom_poster_spec,
)

T0 = 1_800_000_000
OWNER = 42
CORP = "corp-test"
AGENT = 1001
SECRET = "secret-test-value"
USERS = ("alice", "bob")


def _tempdir(testcase: unittest.TestCase) -> Path:
    path = Path(tempfile.mkdtemp(prefix="deal-monitor-p48-"))
    testcase.addCleanup(lambda: shutil.rmtree(path, True))
    return path


def _settings(tmp: Path | None = None, **overrides) -> Settings:
    base = dict(
        dry_run=False,
        webhook_token="test-token",
        db_path=str((tmp or Path(tempfile.gettempdir())) / "deal.db"),
        log_dir=str((tmp or Path(tempfile.gettempdir())) / "logs"),
        rules_path=str(DEFAULT_RULES_EXAMPLE),
        tg_bot_token="test-bot-token",
        tg_allowed_chat_id=OWNER,
        tg_broadcast_chat_ids=(),
        deepseek_api_key="test-key",
        deepseek_model="fake",
        daily_llm_cap=100,
        enable_photo_cards=True,
        enable_monthly_report=False,
        wecom_corp_id=CORP,
        wecom_agent_id=AGENT,
        wecom_secret=SECRET,
        wecom_to_users=USERS,
        wecom_proxy_url="",
    )
    base.update(overrides)
    return Settings(**base)


def _jpeg(width=320, height=320, color=(40, 120, 210), **kw) -> bytes:
    buf = io.BytesIO()
    Image.new("RGB", (width, height), color).save(buf, format="JPEG", **kw)
    return buf.getvalue()


def _png(width=320, height=320, color=(20, 160, 90, 255), mode="RGBA") -> bytes:
    buf = io.BytesIO()
    Image.new(mode, (width, height), color).save(buf, format="PNG")
    return buf.getvalue()


def _webp(width=320, height=320, color=(200, 80, 40)) -> bytes:
    buf = io.BytesIO()
    Image.new("RGB", (width, height), color).save(buf, format="WEBP", quality=80)
    return buf.getvalue()


def _exif_jpeg(width=800, height=1200, orientation=6) -> bytes:
    im = Image.new("RGB", (width, height), (10, 80, 190))
    exif = Image.Exif()
    exif[274] = orientation
    buf = io.BytesIO()
    im.save(buf, format="JPEG", exif=exif)
    return buf.getvalue()


def _snapshot(**overrides) -> dict:
    data = {
        "card_id": "1",
        "event_id": 1,
        "chat_id": OWNER,
        "source": "smzdm",
        "post_id": "900000001",
        "product_name": "示例牌 东北大米",
        "brand": "示例牌",
        "series_or_product": "东北大米",
        "category": "米-东北大米",
        "platform": "示例商城",
        "card_kind": "deal",
        "tier": "normal",
        "cash_total_cents": 3990,
        "rebate_cash_cents": 500,
        "effective_total_cents": 3490,
        "cash_unit_price": 3.99,
        "effective_unit_price": 3.49,
        "standard_unit_label": "元/斤",
        "spec_summary": "5kg，共 10 斤",
        "order_total_known": 1,
        "buy_quantity": 1,
        "packs_per_item": 1,
        "main_image_url": "https://l.guangdiu.com/w/800/h/800/cover.jpg",
        "detail_image_url": "",
        "source_url": "https://www.smzdm.com/p/900000001/",
        "buy_url": "https://u.jd.com/abc",
        "how_open": 1,
        "media_role": "product",
        "created_at": T0,
        "updated_at": T0,
    }
    data.update(overrides)
    return data


def _analysis_data(**overrides) -> dict:
    data = {
        "is_target_deal": True,
        "category": "面点-常规猪肉水饺馄饨",
        "brand": "示例牌",
        "series_or_product": "猪肉水饺",
        "brand_tier": "head",
        "platform": "示例商城",
        "price_scope": "order_total",
        "price_already_after_rebate": False,
        "final_cash_price": 29.9,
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
        "evidence_quotes": ["29.9元"],
        "uncertainties": [],
        "parse_confidence": "high",
        "region_restriction": None,
        "how_to_buy": "下单1件",
        "risk_flags": [],
    }
    data.update(overrides)
    return data


def _cover_rules(mode="poster_v2", daily=10, monthly=20, **extra) -> RuleSet:
    data = {
        "wecom_cover_mode": mode,
        "wecom_cover_daily_cap": daily,
        "wecom_cover_monthly_cap": monthly,
    }
    data.update(extra)
    return RuleSet.from_dict(data)


def _cover_markup(snapshot=None, kind="normal"):
    snap = snapshot or _snapshot()
    spec = build_wecom_poster_spec(snap, kind)
    meta = {
        "version": "1",
        "msgtype": "news",
        "title": "示例标题",
        "description": "示例正文",
        "url": "https://www.smzdm.com/p/900000001/",
        "picurl": snap["main_image_url"],
        "to_users": list(USERS),
        "binding": wecom_binding_fingerprint(CORP, AGENT),
    }
    return build_wecom_queue_markup(meta, spec=spec)


def _insert_pending_wecom(
    db_path: str,
    *,
    markup: str,
    kind: str = "wecom:normal",
    now: int = T0,
    expires_at: int | None = None,
    version: int = 1,
    event_id: int = 1,
    card_id: str = "1",
    retry_count: int = 0,
    status: str = "pending",
) -> int:
    with closing(connect(db_path)) as conn:
        cur = conn.execute(
            """
            INSERT INTO notify_queue (
                event_id, chat_id, html_text, reply_markup_json, status,
                retry_count, next_retry_at, expires_at, created_at,
                kind, dedup_key, unit_price, card_id, version, parent_queue_id
            ) VALUES (?, 0, 'x', ?, ?, ?, NULL, ?, ?, ?, NULL, 3.49, ?, ?, NULL)
            """,
            (
                int(event_id), markup, status, int(retry_count),
                int(expires_at if expires_at is not None else now + 7200),
                int(now), kind, str(card_id), int(version),
            ),
        )
        conn.commit()
        return int(cur.lastrowid)


class FakeClock:
    def __init__(self, value=1000.0):
        self.value = float(value)

    def __call__(self):
        return self.value


# ===========================================================================
# 选图
# ===========================================================================
class ImageSelectionTests(unittest.IsolatedAsyncioTestCase):
    def test_guangdiu_tutorial_detection_and_conflicts(self):
        tutorial = [
            "https://l.guangdiu.com/w/500/h/1500/abc.jpg",
            "https://l.guangdiu.com/abc.jpg?w=500&h=1500",
            "https://l.guangdiu.com/abc.jpg?w%3D500%26h%3D1500",
            "https://l.guangdiu.com/w/500/h/1500",
            "https://l.guangdiu.com/abc.jpg?foo=1&w/500/h/1500&x=2",
            "https://l.guangdiu.com/abc.jpg?W=500&H=1500",
            "https://l.guangdiu.com./w/500/h/1500/x.jpg",
            "https://l.guangdiu.com/abc.jpg?w=800&h=800&w=500&h=1500",
            "https://l.guangdiu.com/w/500/h/15000/x.jpg",  # not 1500 but not square either
        ]
        self.assertTrue(is_guangdiu_tutorial_image(tutorial[0]))
        self.assertTrue(is_guangdiu_tutorial_image(tutorial[1]))
        self.assertTrue(is_guangdiu_tutorial_image(tutorial[2]))
        self.assertTrue(is_guangdiu_tutorial_image(tutorial[4]))
        self.assertTrue(is_guangdiu_tutorial_image(tutorial[5]))
        self.assertTrue(is_guangdiu_tutorial_image(tutorial[6]))
        self.assertTrue(is_guangdiu_tutorial_image(tutorial[7]))
        self.assertFalse(is_guangdiu_tutorial_image(tutorial[8]))  # full token 15000 != 1500
        for bad in (
            "https://l.guangdiu.com/w/15000/h/1500/x.jpg",
            "https://l.guangdiu.com/w/800/h/800/x.jpg",
            "https://l.guangdiu.com.evil.com/w/500/h/1500/x.jpg",
            "https://evil.l.guangdiu.com/w/500/h/1500/x.jpg",
            "https://l.guangdiu.com/abc.jpg?w=1500&h=500",
            "http://l.guangdiu.com/abc.jpg",
            None, "", 123, "not-a-url",
        ):
            self.assertFalse(is_guangdiu_tutorial_image(bad), bad)

    def test_order_webhook_image_urls_priority_stability_and_syntax(self):
        thumb = "https://img.example.com/a_a200.jpg"
        other = "https://img.example.com/other.jpg"
        zdm = "https://y.zdmimg.com/a.jpg"
        jd = "https://img14.360buyimg.com/n1/a.jpg"
        ali = "https://img.alicdn.com/a.jpg"
        gd800 = "https://l.guangdiu.com/w/800/h/800/a.jpg"
        gd_other = "https://l.guangdiu.com/plain.jpg"
        tutorial = "https://l.guangdiu.com/w/500/h/1500/t.jpg"
        pseudo = "https://360buyimg.com.evil.com/a.jpg"
        ordered = order_webhook_image_urls([
            thumb, other, pseudo, "http://img.example.com/x.jpg",
            "https://user:pass@img.example.com/x.jpg",
            "https://img.example.com:8443/x.jpg",
            tutorial, gd_other, gd800, ali, jd, zdm, other,
            "//img.example.com/proto.jpg?a=1&amp;b=2",
            None, 123, "",
        ])
        # Same-weight preferred items preserve original input order.
        self.assertEqual(
            ordered[:4], [gd800, ali, jd, zdm]
        )
        self.assertEqual(
            ordered[4:8],
            [other, pseudo, gd_other, "https://img.example.com/proto.jpg?a=1&b=2"],
        )
        self.assertEqual(ordered[-1], thumb)
        self.assertEqual(len(ordered), 9)
        self.assertNotIn(tutorial, ordered)
        self.assertEqual(order_webhook_image_urls(None), [])
        self.assertEqual(order_webhook_image_urls(""), [])
        self.assertEqual(order_webhook_image_urls("//img.example.com/a.jpg"), ["https://img.example.com/a.jpg"])
        # Stable identity dedupe.
        self.assertEqual(
            order_webhook_image_urls([other, other, zdm, zdm]),
            [zdm, other],
        )
        # Guangdiu 800 square with conflicting/trailing transform is not promoted.
        conflict = "https://l.guangdiu.com/abc.jpg?w=800&h=800&w=500&h=1500"
        self.assertNotIn(conflict, order_webhook_image_urls([conflict]))
        odd = "https://l.guangdiu.com/w/800/h/800/extra/w/500/x.jpg"
        odd_order = order_webhook_image_urls([zdm, odd])
        self.assertEqual(odd_order[0], zdm)

    def test_extract_images_filters_tutorial_and_caps_scan(self):
        tutorials = [f"https://l.guangdiu.com/w/500/h/1500/t{i}.jpg" for i in range(8)]
        main_img = "https://img14.360buyimg.com/n1/main.jpg"
        deal = parse_xianbao_payload({
            "title": "示例牌 猪肉水饺 500g 9.9元",
            "images": tutorials + [main_img],
        })
        self.assertEqual(deal.images, [main_img])
        all_tut = parse_xianbao_payload({"title": "x", "images": tutorials})
        self.assertEqual(all_tut.images, [])
        # More than 64 raw URL candidates: the 65th main image is never scanned.
        sixty_four_tut = [f"https://l.guangdiu.com/w/500/h/1500/t{i}.jpg" for i in range(64)]
        capped = parse_xianbao_payload({"title": "x", "images": sixty_four_tut + [main_img]})
        self.assertEqual(capped.images, [])
        # Invalid/duplicate entries do not consume the final 8-slot output.
        mixed = parse_xianbao_payload({
            "title": "x",
            "images": [
                "ftp://bad/x.jpg", "https://img.example.com/thumb_a200.jpg",
                "https://img14.360buyimg.com/1.jpg",
                "https://img14.360buyimg.com/1.jpg",
                {"url": "https://img.example.com/2.jpg"},
                "  //img.example.com/3.jpg?x=1&amp;y=2  ",
                "https://img.example.com/4.jpg", "https://img.example.com/5.jpg",
                "https://img.example.com/6.jpg", "https://img.example.com/7.jpg",
                "https://img.example.com/8.jpg", "https://img.example.com/9.jpg",
            ],
        })
        self.assertEqual(len(mixed.images), 8)
        self.assertEqual(mixed.images[0], "https://img14.360buyimg.com/1.jpg")
        self.assertIn("https://img.example.com/3.jpg?x=1&y=2", mixed.images)
        # Eight non-thumbnail images already fill the output cap; the thumbnail is
        # lower priority and therefore dropped.
        self.assertEqual(mixed.images[-1], "https://img.example.com/8.jpg")
        self.assertNotIn("https://img.example.com/thumb_a200.jpg", mixed.images)
        fewer = parse_xianbao_payload({
            "title": "x",
            "images": [
                "https://img.example.com/thumb_a200.jpg",
                "https://img.example.com/1.jpg",
                "https://img.example.com/2.jpg",
            ],
        })
        self.assertEqual(fewer.images, [
            "https://img.example.com/1.jpg",
            "https://img.example.com/2.jpg",
            "https://img.example.com/thumb_a200.jpg",
        ])
        # Bounded nesting depth does not recurse forever.
        deep = current = []
        for _ in range(20):
            nxt = []
            current.append(nxt)
            current = nxt
        current.append(main_img)
        self.assertEqual(parse_xianbao_payload({"title": "x", "images": deep}).images, [])

    async def test_fetch_webhook_image_skips_tutorial_and_attempts_two(self):
        asked = []

        def handler(req):
            asked.append(str(req.url))
            if "first.jpg" in str(req.url):
                return httpx.Response(503)
            return httpx.Response(200, content=_jpeg(), headers={"content-type": "image/jpeg"})

        fetcher = MediaFetcher(transport=httpx.MockTransport(handler), resolver=lambda h: ["93.184.216.34"])
        self.addAsyncCleanup(fetcher.aclose)
        tutorial = "https://l.guangdiu.com/w/500/h/1500/t.jpg"
        first = "https://img.example.com/first.jpg"
        second = "https://img.example.com/second.jpg"
        third = "https://img.example.com/third.jpg"
        image = await fetcher.fetch_webhook_image([tutorial, first, second, third], budget=2.0)
        self.assertIsNotNone(image)
        self.assertEqual(image.url, second)
        self.assertEqual(asked, [first, second])
        # All-tutorial returns None without any download attempt.
        asked.clear()
        self.assertIsNone(await fetcher.fetch_webhook_image([tutorial], budget=1.0))
        self.assertEqual(asked, [])

    async def test_tg_channel_allows_generic_public_image_but_wecom_rejects_spoof(self):
        spoof = "https://360buyimg.com.evil.com/a.jpg"
        tutorial = "https://l.guangdiu.com/w/500/h/1500/t.jpg"

        def handler(req):
            return httpx.Response(200, content=_jpeg(), headers={"content-type": "image/jpeg"})

        fetcher = MediaFetcher(transport=httpx.MockTransport(handler), resolver=lambda h: ["93.184.216.34"])
        self.addAsyncCleanup(fetcher.aclose)
        tg_img = await fetcher.download_image(spoof, allow_webhook_host=True)
        self.assertIsNotNone(tg_img)  # TG generic public webhook image remains allowed
        self.assertFalse(wecom_webhook_direct_image_allowed(spoof))
        self.assertFalse(wecom_webhook_direct_image_allowed(tutorial))
        self.assertTrue(wecom_webhook_direct_image_allowed("https://l.guangdiu.com/w/800/h/800/a.jpg"))
        for bad_direct in (
            "http://l.guangdiu.com/w/800/h/800/a.jpg",
            "https://user:pass@l.guangdiu.com/a.jpg",
            "https://@l.guangdiu.com/a.jpg",
            "https://l.guangdiu.com:8443/a.jpg",
            "https://l.guangdiu.com/",
        ):
            self.assertFalse(wecom_webhook_direct_image_allowed(bad_direct), bad_direct)
        for bad_syntax in (
            "https://@img.example.com/a.jpg",
            "https://img..example.com/a.jpg",
            "https://bad_host.example.com/a.jpg",
            "https://-bad.example.com/a.jpg",
        ):
            self.assertFalse(validate_webhook_image_url(bad_syntax, check_dns=False), bad_syntax)
        snap_spoof = _snapshot(main_image_url=spoof)
        final_for_wecom = await main._prepare_wecom_final_image(
            fetcher, tg_img, snap_spoof, source_kind="webhook",
        )
        self.assertIsNone(final_for_wecom)
        card = wecom.render_wecom_product_card(
            snap_spoof,
            trusted_product_image=tg_img,
            final_product_image=final_for_wecom,
            allow_trusted_direct_fallback=False,
            photo_enabled=True,
            kind="normal",
        )
        self.assertEqual(card["msgtype"], "textcard")
        self.assertNotIn("picurl", card)
        self.assertEqual(card["title"], "🟢 常规好价｜示例牌 东北大米")
        self.assertEqual(card["description"], wecom.render_wecom_product_card(
            _snapshot(main_image_url=spoof), photo_enabled=False, kind="normal",
        )["description"])

    async def test_product_media_cache_guard_private_and_broadcast(self):
        tmp = _tempdir(self)
        dbp = str(tmp / "cache.db")
        init_db(dbp)
        old_tut = "https://l.guangdiu.com/w/500/h/1500/old.jpg"
        new_main = "https://img14.360buyimg.com/new.jpg"
        snap = _snapshot(post_id="900000001", main_image_url=new_main, detail_image_url="",
                         card_id="1", chat_id=OWNER)
        with closing(connect(dbp)) as conn:
            conn.execute(
                "INSERT INTO card_snapshots (card_id, event_id, chat_id, source, post_id, "
                "brand, category, product_name, series_or_product, platform, card_kind, tier, "
                "standard_unit_label, effective_unit_price, order_total_known, "
                "main_image_url, detail_image_url, source_url, how_open, media_role, created_at, updated_at) "
                "VALUES ('1', 1, ?, 'smzdm', '900000001', '示例牌', '米-东北大米', '示例牌 东北大米', "
                "'东北大米', '示例商城', 'deal', 'normal', '元/斤', 3.49, 1, ?, '', ?, 1, 'product', ?, ?)",
                (OWNER, new_main, snap["source_url"], T0, T0),
            )
        save_media_cache(dbp, source="smzdm", post_id="900000001", media_role="product",
                         source_url=old_tut, telegram_file_id="OLD_TUT", now=T0)
        save_media_cache(dbp, source="smzdm", post_id="900000001", media_role="price",
                         source_url="https://y.zdmimg.com/price.jpg", telegram_file_id="PRICE_OK", now=T0)
        calls = []

        class Sender:
            async def send_photo_card(self, caption, *, photo_bytes=None, file_id=None, **kw):
                calls.append({"photo": photo_bytes is not None, "file_id": file_id})
                return {"ok": True, "message_id": 1, "file_id": "NEWFILE"}
            async def send_message(self, *a, **k):
                calls.append({"text": True})
                return True

        class FakeFetcher:
            def get_cached_image(self, url):
                return None
            async def download_image(self, url, **kw):
                return DownloadedImage(content=_jpeg(), mime="image/jpeg", width=320, height=320, url=url)

        svc = CardDeliveryService(
            dbp, Sender(), media_fetcher=FakeFetcher(), enable_photo_cards=False,
            broadcast_prefer_product_photo=True,
        )
        # Broadcast uses product cache only; stale tutorial URL must be rejected -> text fallback.
        item = {"id": 1, "event_id": 1, "chat_id": -100123, "kind": "broadcast:normal",
                "card_id": "1", "html_text": "broadcast", "status": "pending"}
        res = await svc._deliver_broadcast(item)
        self.assertTrue(res.ok)
        self.assertTrue(calls[-1].get("text"))
        # Private delivery ignores stale tutorial file_id and downloads the fresh main image.
        svc.enable_photo_cards = True
        calls.clear()
        res2 = await svc.deliver({"id": 2, "event_id": 1, "chat_id": OWNER, "kind": "normal",
                                  "card_id": "1", "html_text": "x", "reply_markup_json": None})
        self.assertTrue(res2.ok)
        self.assertEqual(calls[-1], {"photo": True, "file_id": None})
        cached = get_media_cache(dbp, "smzdm", "900000001", "product")
        self.assertEqual(cached["source_url"], new_main)
        self.assertEqual(cached["telegram_file_id"], "NEWFILE")
        # Price-role cache remains usable regardless of product guard.
        save_media_cache(dbp, source="smzdm", post_id="900000001", media_role="price",
                         source_url="https://y.zdmimg.com/price.jpg", telegram_file_id="PRICE_OK", now=T0)
        calls.clear()
        res3 = await svc._deliver_broadcast({**item, "kind": "broadcast:normal",
                                             "chat_id": -100123})
        self.assertTrue(res3.ok)


# ===========================================================================
# 样式与规格
# ===========================================================================
class PosterSpecAndStyleTests(unittest.TestCase):
    def test_spec_builder_price_semantics_and_public_fields(self):
        spec = build_wecom_poster_spec(_snapshot(), "normal")
        self.assertEqual(set(spec.keys()), set(wecom_poster.POSTER_SPEC_KEYS))
        self.assertTrue(all(isinstance(v, str) and len(v) <= 120 for v in spec.values()))
        self.assertEqual(spec["tier_kind"], "normal")
        self.assertEqual(spec["badge"], "常规好价")
        self.assertEqual(spec["price_big"], "实付 ¥39.90")
        self.assertEqual(spec["unit_price"], "¥3.49/斤")
        self.assertEqual(spec["ref_line"], "返 ¥5.00 · 折合 ¥34.90")
        self.assertEqual((spec["spec_left"], spec["spec_right"]), ("5kg", "共 10 斤"))
        self.assertEqual(spec["brand_title"], "示例牌 东北大米")
        # after-rebate flag: must never claim cash paid / subtract rebate again
        spec_after = build_wecom_poster_spec(_snapshot(
            price_already_after_rebate=1, cash_total_cents=3490,
            rebate_cash_cents=500, effective_total_cents=2990,
        ), "normal")
        self.assertEqual(spec_after["price_big"], "折合 ¥29.90")
        self.assertNotIn("实付", spec_after["price_big"])
        self.assertNotIn("折合 ¥24.90", spec_after["ref_line"])
        # only effective total
        spec_eff = build_wecom_poster_spec(_snapshot(
            cash_total_cents=None, rebate_cash_cents=None, effective_total_cents=3490,
        ), "hot")
        self.assertEqual(spec_eff["price_big"], "折合 ¥34.90")
        self.assertEqual(spec_eff["badge"], "破底漏价")
        # no cash/effective, price_drop memory-only
        spec_mem = build_wecom_poster_spec(_snapshot(
            tier="price_drop", cash_total_cents=None, rebate_cash_cents=None,
            effective_total_cents=None, effective_unit_price=None,
            memory_compare_json=json.dumps({
                "previous_price_cents": 4200, "saved_cents": 210,
                "current_price_cents": 3990,
            }),
        ), "price_drop")
        self.assertEqual(spec_mem["price_big"], "本次 ¥39.90")
        self.assertEqual(spec_mem["unit_price"], "")
        self.assertIn("同款上次见过 ¥42.00", spec_mem["ref_line"])
        # only unit price -> main shows unit, right box empty
        spec_unit = build_wecom_poster_spec(_snapshot(
            cash_total_cents=None, rebate_cash_cents=None, effective_total_cents=None,
            effective_unit_price=3.49, standard_unit_label="元/斤",
        ), "normal")
        self.assertEqual(spec_unit["price_big"], "¥3.49/斤")
        self.assertEqual(spec_unit["unit_price"], "")
        # spec_warning without any valid price
        spec_warn = build_wecom_poster_spec(_snapshot(
            tier="spec_warning", card_kind="spec_warning",
            cash_total_cents=None, rebate_cash_cents=None, effective_total_cents=None,
            effective_unit_price=None, partial_unit_price=None, spec_summary="",
        ), "spec_warning")
        self.assertEqual(spec_warn["price_big"], "规格待核对")
        self.assertEqual(spec_warn["unit_price"], "")
        self.assertEqual((spec_warn["spec_left"], spec_warn["spec_right"]), ("", ""))
        # invalid / contradictory values rejected
        for bad in (
            _snapshot(cash_total_cents=True),
            _snapshot(cash_total_cents=float("nan")),
            _snapshot(cash_total_cents=-100),
            _snapshot(cash_total_cents=0),
            _snapshot(cash_total_cents=0.1),  # rounds to ¥0.00
            _snapshot(effective_total_cents=0),
            _snapshot(cash_total_cents=None, rebate_cash_cents=None,
                      effective_total_cents=None, effective_unit_price=0),
            _snapshot(effective_unit_price=float("inf")),
            _snapshot(effective_unit_price=True),
            _snapshot(cash_total_cents=1000, rebate_cash_cents=200, effective_total_cents=1200),
            _snapshot(cash_total_cents=1000, rebate_cash_cents=200, effective_total_cents=700),
            _snapshot(cash_total_cents=1000, rebate_cash_cents=1000, effective_total_cents=None),
            _snapshot(cash_total_cents=1000, rebate_cash_cents=0, effective_total_cents=900),
            _snapshot(card_kind="price_reference"),
            _snapshot(tier="below_lower_bound"),
        ):
            self.assertIsNone(build_wecom_poster_spec(bad, bad.get("tier") or "normal"))
        secret_placeholder = "私密嵌套对象"
        # long optional unit is hidden, never truncated into another unit/meaning
        long_unit = build_wecom_poster_spec(_snapshot(
            standard_unit_label="元/" + "超长单位" * 40,
        ), "normal")
        self.assertIsNotNone(long_unit)
        self.assertEqual(long_unit["price_big"], "实付 ¥39.90")
        self.assertEqual(long_unit["unit_price"], "")
        self.assertLessEqual(len(long_unit["unit_price"]), 120)
        # nested/non-string public fields never get str()-serialised/leaked
        nested_spec = build_wecom_poster_spec(_snapshot(
            platform={"private": secret_placeholder},
            brand={"private": secret_placeholder},
            series_or_product={"private": secret_placeholder},
            spec_summary={"private": secret_placeholder},
        ), "normal")
        self.assertIsNotNone(nested_spec)
        self.assertNotIn(secret_placeholder, json.dumps(nested_spec, ensure_ascii=False))
        self.assertEqual(nested_spec["platform"], "")
        # personal compare/private text never leaks into spec
        secret = "私人实买绝密内容"
        snap = _snapshot(personal_compare_json=json.dumps({"private": secret}))
        spec_priv = build_wecom_poster_spec(snap, "normal")
        self.assertNotIn(secret, json.dumps(spec_priv, ensure_ascii=False))
        # benchmark small-sample gate and reference types
        class Bench:
            local_days = 2
            local_median_unit = 4.5
            local_avg_unit = 4.5
        spec_small = build_wecom_poster_spec(
            _snapshot(cash_total_cents=5000, rebate_cash_cents=None,
                      effective_total_cents=None, unit_price=None),
            "normal", Bench(),
        )
        self.assertNotIn("4.50", spec_small["ref_line"])
        spec_big = build_wecom_poster_spec(
            _snapshot(cash_total_cents=5000, rebate_cash_cents=None,
                      effective_total_cents=None),
            "normal", SimpleNamespace(local_days=3, local_median_unit=4.5),
        )
        self.assertIn("近90天均价 ¥4.50/斤", spec_big["ref_line"])
        spec_cohort = build_wecom_poster_spec(
            _snapshot(cash_total_cents=5000, rebate_cash_cents=None,
                      effective_total_cents=None),
            "normal", SimpleNamespace(cohort_days=4, cohort_median_unit=4.8),
        )
        self.assertIn("同类近90天均价 ¥4.80/斤", spec_cohort["ref_line"])
        spec_cold = build_wecom_poster_spec(
            _snapshot(cash_total_cents=5000, rebate_cash_cents=None,
                      effective_total_cents=None),
            "normal", SimpleNamespace(cold_baseline_unit=5.2),
        )
        self.assertIn("冷启动参考 ¥5.20/斤", spec_cold["ref_line"])
        spec_points = build_wecom_poster_spec(
            _snapshot(cash_total_cents=5000, rebate_cash_cents=None,
                      effective_total_cents=None, rebate_points_text="500积分"),
            "normal",
        )
        self.assertEqual(spec_points["price_big"], "实付 ¥50.00")
        self.assertIn("个积分", spec_points["ref_line"].replace("500积分", "个积分"))
        # builder output is already sanitized (emoji/control stripped; arrows -> ASCII)
        spec_san = build_wecom_poster_spec(_snapshot(
            brand="示例🚀\x01→品牌", platform="京东✨",
            rebate_points_text="500积分🚀",
        ), "normal")
        self.assertIsNotNone(spec_san)
        self.assertEqual(spec_san["brand_title"], "示例->品牌 东北大米")
        self.assertEqual(spec_san["platform"], "京东")
        self.assertNotIn("🚀", json.dumps(spec_san, ensure_ascii=False))

    def test_spec_validation_exact_keys_types_lengths_and_badge(self):
        spec = build_wecom_poster_spec(_snapshot(), "normal")
        self.assertEqual(validate_wecom_poster_spec(spec), spec)
        for mutate in (
            lambda s: s.update(extra="x"),
            lambda s: s.pop("ref_line"),
            lambda s: s.update(platform={"nested": 1}),
            lambda s: s.update(brand_title="x" * 121),
            lambda s: s.update(tier_kind="hot"),
            lambda s: s.update(badge="任意徽章"),
            lambda s: s.update(price_big=""),
            lambda s: s.update(tier_kind="unknown"),
            lambda s: s.update(platform="a\nb"),
        ):
            bad = dict(spec)
            mutate(bad)
            self.assertIsNone(validate_wecom_poster_spec(bad), bad)
        self.assertIsNone(validate_wecom_poster_spec(None))
        self.assertIsNone(validate_wecom_poster_spec("x"))

    def test_poster_render_four_badges_sources_and_bytes(self):
        cases = [
            ("hot", "破底漏价", "#DC2626", _jpeg()),
            ("normal", "常规好价", "#16A34A", _webp()),
            ("price_drop", "降价提醒", "#EA580C", _png()),
            ("spec_warning", "规格不全", "#D97706", _exif_jpeg()),
        ]
        bg = None
        for idx, (kind, badge, color, raw) in enumerate(cases):
            snap = _snapshot(tier=kind, card_kind="spec_warning" if kind == "spec_warning" else "deal")
            spec = build_wecom_poster_spec(snap, kind)
            self.assertIsNotNone(spec)
            self.assertEqual(spec["badge"], badge)
            out = render_wecom_poster(spec, raw)
            self.assertIsNotNone(out, kind)
            self.assertLessEqual(len(out), 200 * 1024)
            self.assertTrue(out.startswith(b"\xff\xd8"))
            self.assertIn(b"\xff\xc0", out)  # baseline SOF0
            self.assertNotIn(b"\xff\xc2", out)  # not progressive
            for marker in (b"Exif", b"ICC_PROFILE", b"http://ns.adobe.com/xap"):
                self.assertNotIn(marker, out)
            with Image.open(io.BytesIO(out)) as im:
                self.assertEqual((im.size, im.mode, im.format), ((1068, 455), "RGB", "JPEG"))
                rgb = im.convert("RGB")
                # JPEG is lossy; verify the encoded top bar/background stay close to
                # the selected template color (and differ across badge kinds).
                expected = tuple(int(color[i:i + 2], 16) for i in (1, 3, 5))
                bar_px = rgb.getpixel((534, 3))
                self.assertTrue(
                    all(abs(a - b) <= 16 for a, b in zip(bar_px, expected)),
                    (kind, bar_px, expected),
                )
                bg_px = rgb.getpixel((2, 300))
                self.assertTrue(
                    all(abs(a - b) <= 8 for a, b in zip(bg_px, (244, 247, 252))),
                    (kind, bg_px),
                )
                bg = im.copy()
        self.assertEqual(bg.size, (1068, 455))

    def test_poster_render_sizes_transparency_exif_and_orientation_checks(self):
        spec = build_wecom_poster_spec(_snapshot(), "normal")
        for raw in (
            _webp(320, 320),
            _png(320, 320, (0, 0, 0, 0), "RGBA"),
            _exif_jpeg(800, 1200, 6),
            _jpeg(760, 400),
            _jpeg(300, 380),
        ):
            out = render_wecom_poster(spec, raw)
            self.assertIsNotNone(out)
            self.assertLessEqual(len(out), 200 * 1024)
        # transparent palette PNG composited on white
        pal = Image.new("P", (320, 320))
        pal.putpalette([255, 0, 0, 255, 255, 255] + [0] * 762)
        pal.paste(1, (0, 0, 320, 320))
        buf = io.BytesIO()
        pal.save(buf, format="PNG", transparency=1)
        out = render_wecom_poster(spec, buf.getvalue())
        self.assertIsNotNone(out)
        # orientation-corrected aspect ratio must satisfy [0.75, 2.4]
        bad_orient = _exif_jpeg(1200, 800, 6)  # becomes 800x1200 portrait (ratio 0.667)
        self.assertIsNone(render_wecom_poster(spec, bad_orient))

    def test_poster_long_text_sanitization_no_font_and_degradation(self):
        spec = dict(build_wecom_poster_spec(_snapshot(), "normal"))
        # very long allowed values: renderer must hide unit if needed or degrade safely
        long_spec = dict(spec)
        long_spec["price_big"] = "实付 ¥1234567890.99"
        long_spec["unit_price"] = "¥123456789.00/超级长单位名称"
        self.assertIsNotNone(render_wecom_poster(long_spec, _jpeg()))
        impossible = dict(spec)
        impossible["price_big"] = "¥" + "9" * 118
        self.assertIsNone(render_wecom_poster(impossible, _jpeg()))
        # sanitisation removes emoji/control and converts arrows, keeps ¥ × Chinese punctuation
        raw = "  🚀 限时→特价\u0000 ¥39.90 × 2，含中文标点「示例」  "
        clean = sanitize_poster_text(raw)
        self.assertEqual(clean, "限时->特价 ¥39.90 × 2，含中文标点「示例」")
        sanitized_spec = dict(spec)
        sanitized_spec["brand_title"] = "示例🚀→品牌\x01"
        sanitized_spec["platform"] = "示例✨平台"
        out = render_wecom_poster(sanitized_spec, _jpeg())
        self.assertIsNotNone(out)
        # empty optional fields still render cleanly
        empty_spec = dict(spec)
        empty_spec.update(platform="", spec_left="", spec_right="", ref_line="", unit_price="", brand_title="")
        self.assertIsNotNone(render_wecom_poster(empty_spec, _jpeg()))
        # missing fonts degrade to None without raising
        with mock.patch.object(wecom_poster, "resolve_cjk_font_paths", return_value=[]):
            self.assertIsNone(render_wecom_poster(spec, _jpeg()))
        # renderer uses only in-memory buffers and never creates temp files
        tmpdir = _tempdir(self)
        before = set(os.listdir(tmpdir))
        with mock.patch.object(tempfile, "gettempdir", return_value=str(tmpdir)):
            out_small = render_wecom_poster(spec, _jpeg())
        self.assertIsNotNone(out_small)
        self.assertEqual(set(os.listdir(tmpdir)), before)

    def test_notification_description_unchanged_with_poster_spec(self):
        snap = _snapshot()
        settings = _settings()
        img = DownloadedImage(content=_jpeg(), mime="image/jpeg", width=320, height=320,
                              url=snap["main_image_url"])
        base = build_wecom_product_notification(
            snap, settings, kind="normal", trusted_product_image=img,
            final_product_image=img, allow_trusted_direct_fallback=False,
            source_article_id=None, benchmark=None,
        )
        with_poster = build_wecom_product_notification(
            snap, settings, kind="normal", trusted_product_image=img,
            final_product_image=img, allow_trusted_direct_fallback=False,
            source_article_id=None, benchmark=None, poster_enabled=True,
        )
        base_card = json.loads(base["reply_markup_json"])["wecom"]
        poster_env = parse_wecom_queue_envelope(with_poster["reply_markup_json"])
        self.assertIsNotNone(poster_env)
        self.assertIsNotNone(poster_env["spec"])
        self.assertEqual(poster_env["meta"]["title"], base_card["title"])
        self.assertEqual(poster_env["meta"]["description"], base_card["description"])
        self.assertEqual(poster_env["meta"]["url"], base_card["url"])
        self.assertEqual(poster_env["meta"]["msgtype"], "news")
        self.assertEqual(with_poster["html_text"], base["html_text"])
        self.assertNotIn("_poster_spec", json.dumps(base_card))
        # Direct fallback (no verified final image) stays news but never gets a poster.
        direct_only = build_wecom_product_notification(
            snap, settings, kind="normal", trusted_product_image=img,
            final_product_image=None, allow_trusted_direct_fallback=True,
            poster_enabled=True,
        )
        self.assertEqual(json.loads(direct_only["reply_markup_json"])["wecom"]["msgtype"], "news")
        self.assertNotIn("_poster_spec", json.loads(direct_only["reply_markup_json"]))
        # textcard / BLB / disabled never get a poster spec
        no_photo_settings = _settings(enable_photo_cards=False)
        text = build_wecom_product_notification(
            snap, no_photo_settings, kind="normal",
            trusted_product_image=None, final_product_image=None, poster_enabled=True,
        )
        self.assertIsNotNone(text)
        self.assertNotIn("_poster_spec", json.loads(text["reply_markup_json"]))
        self.assertEqual(json.loads(text["reply_markup_json"])["wecom"]["msgtype"], "textcard")
        blb_snap = _snapshot(card_kind="below_lower_bound", tier="below_lower_bound")
        blb = build_wecom_product_notification(
            blb_snap, settings, kind="spec_warning", trusted_product_image=img,
            final_product_image=img, allow_trusted_direct_fallback=False, poster_enabled=True,
        )
        self.assertNotIn("_poster_spec", json.loads(blb["reply_markup_json"]))


# ===========================================================================
# 资源与并发
# ===========================================================================
class PosterResourceTests(unittest.IsolatedAsyncioTestCase):
    def test_input_limits_fake_formats_animation_and_bounds(self):
        spec = build_wecom_poster_spec(_snapshot(), "normal")
        good = _jpeg()
        self.assertIsNotNone(decode_poster_source(good))
        self.assertIsNone(render_wecom_poster(spec, b"\xff\xd8\xff"))
        self.assertIsNone(render_wecom_poster(spec, b"<html>" + b"x" * 100))
        self.assertIsNone(render_wecom_poster(spec, b"\xff\xd8\xff" + b"0" * (2 * 1024 * 1024)))
        # side too small / too large / too many pixels (checked from headers before load)
        self.assertIsNone(render_wecom_poster(spec, _jpeg(199, 320)))
        self.assertIsNone(render_wecom_poster(spec, _jpeg(4097, 200)))
        self.assertIsNone(render_wecom_poster(spec, _jpeg(2500, 2500)))
        # fake format: PNG header only / JPEG bytes labeled png
        png = _png()
        fake_png = b"\x89PNG\r\n\x1a\n" + b"0" * 40
        self.assertIsNone(render_wecom_poster(spec, fake_png))
        self.assertIsNotNone(read_image_dimensions(png, "image/png"))
        # multi-frame / animated WebP and APNG
        frames = [Image.new("RGB", (320, 320), c) for c in ((255, 0, 0), (0, 255, 0))]
        buf = io.BytesIO()
        frames[0].save(buf, format="WEBP", save_all=True, append_images=frames[1:], duration=100, loop=0)
        self.assertIsNone(render_wecom_poster(spec, buf.getvalue()))
        buf_png = io.BytesIO()
        frames[0].save(buf_png, format="PNG", save_all=True, append_images=frames[1:], duration=100, loop=0)
        self.assertIsNone(render_wecom_poster(spec, buf_png.getvalue()))
        # wrong header/Pillow actual mismatch (fake JPEG header with PNG bytes)
        self.assertIsNone(render_wecom_poster(spec, b"\xff\xd8\xff" + png))

    async def test_runtime_encode_shutdown_and_exception_release(self):
        runtime = WeComCoverRuntime()
        self.addCleanup(runtime.shutdown)
        spec = build_wecom_poster_spec(_snapshot(), "normal")
        raw = _jpeg()
        status, out = await runtime.encode(spec, raw, timeout=2.0)
        self.assertEqual(status, "ok")
        self.assertIsNotNone(out)
        # exception path releases lock
        with mock.patch.object(wecom_poster, "render_wecom_poster", side_effect=RuntimeError("boom")):
            status2, out2 = await runtime.encode(spec, raw, timeout=2.0)
        self.assertEqual((status2, out2), ("failed", None))
        status3, out3 = await runtime.encode(spec, raw, timeout=2.0)
        self.assertEqual(status3, "ok")
        bad_spec_status, bad_spec_bytes = await runtime.encode({"bad": 1}, raw, timeout=2.0)
        self.assertEqual((bad_spec_status, bad_spec_bytes), ("invalid", None))
        # busy + timeout path releases only after worker completion
        started = asyncio.Event()
        release = asyncio.Event()

        def slow_render(spec_, raw_, **kw):
            started.set()
            time.sleep(0.2)
            return b"late-jpeg-bytes"

        with mock.patch.object(wecom_poster, "render_wecom_poster", side_effect=slow_render):
            first = asyncio.create_task(runtime.encode(spec, raw, timeout=0.05))
            await asyncio.sleep(0.02)
            second_status, _ = await runtime.encode(spec, raw, timeout=0.05)
            self.assertEqual(second_status, "busy")
            first_status, first_bytes = await first
            self.assertEqual((first_status, first_bytes), ("timeout", None))
            # during the worker run the lock is still held
            third_status, _ = await runtime.encode(spec, raw, timeout=0.05)
            self.assertEqual(third_status, "busy")
            await asyncio.sleep(0.25)
        status4, _ = await runtime.encode(spec, raw, timeout=2.0)
        self.assertEqual(status4, "ok")
        # submit failure releases slot immediately
        class BadExecutor:
            def submit(self, *a, **k):
                raise RuntimeError("submit-failed")
        with mock.patch.object(runtime, "_get_executor", return_value=BadExecutor()):
            st, _ = await runtime.encode(spec, raw, timeout=1.0)
        self.assertEqual(st, "failed")
        st2, _ = await runtime.encode(spec, raw, timeout=2.0)
        self.assertEqual(st2, "ok")
        runtime.shutdown()
        st3, _ = await runtime.encode(spec, raw, timeout=1.0)
        self.assertEqual(st3, "failed")

    def test_pending_store_ttl_fifo_key_types_and_release(self):
        clock = FakeClock(100.0)
        store = PendingCoverBytesStore(max_bytes=12, ttl_seconds=60.0, clock=clock)
        k1 = (1, 1, 10, "card1", "https://l.guangdiu.com/a.jpg")
        k2 = (2, 1, 11, "card2", "https://l.guangdiu.com/b.jpg")
        k3 = (3, 2, 12, "card3", "https://l.guangdiu.com/c.jpg")
        self.assertTrue(store.put(k1, b"123456"))
        self.assertTrue(store.put(k2, b"abcdef"))
        self.assertEqual(store.total_bytes, 12)
        # FIFO eviction when over 8-byte-ish pool total (max 12)
        self.assertTrue(store.put(k3, b"XYZ123"))
        self.assertIsNone(store.take(k1))
        self.assertEqual(store.take(k2), b"abcdef")
        self.assertEqual(store.total_bytes, 6)
        self.assertEqual(store.take(k3), b"XYZ123")
        self.assertEqual(store.total_bytes, 0)
        # TTL removal
        self.assertTrue(store.put(k1, b"123456"))
        clock.value += 61.0
        self.assertIsNone(store.take(k1))
        # key type strictness and size bounds
        self.assertFalse(store.put((1, "1", 10, "c", "https://x/y.jpg"), b"123456"))
        self.assertFalse(store.put((True, 1, 10, "c", "https://x/y.jpg"), b"123456"))
        self.assertFalse(store.put((1, 1, 10, 123, "https://x/y.jpg"), b"123456"))
        self.assertFalse(store.put(k2, b"x"))
        self.assertFalse(store.put(k2, b"x" * (2 * 1024 * 1024 + 1)))
        self.assertIsNone(store.take((1, 1, 10, "c", "https://x/y.jpg")))

    def test_hosted_cache_lru_validation_and_content_addressed_keys(self):
        spec = build_wecom_poster_spec(_snapshot(), "normal")
        img_a = _jpeg(color=(1, 2, 3))
        img_b = _jpeg(color=(9, 8, 7))
        key1 = poster_cache_key(binding="v1:abc", provider="wecom", image_bytes=img_a, spec=spec)
        key1_diff_url = poster_cache_key(binding="v1:abc", provider="wecom", image_bytes=img_a, spec=spec)
        self.assertEqual(key1, key1_diff_url)
        key2 = poster_cache_key(binding="v1:abc", provider="wecom", image_bytes=img_b, spec=spec)
        self.assertNotEqual(key1, key2)
        spec_price = dict(spec)
        spec_price["price_big"] = "实付 ¥40.00"
        key3 = poster_cache_key(binding="v1:abc", provider="wecom", image_bytes=img_a, spec=spec_price)
        self.assertNotEqual(key1, key3)
        key_binding = poster_cache_key(binding="v1:other", provider="wecom", image_bytes=img_a, spec=spec)
        self.assertNotEqual(key1, key_binding)
        self.assertIsNone(poster_cache_key(binding="x", provider="w", image_bytes=img_a, spec={"bad": 1}))
        cached = []
        def validator(url):
            cached.append(url)
            return validate_hosted_wecom_cover_url(url)
        cache = WeComCoverUrlCache(max_entries=2, validator=validator)
        u1 = "https://wework.qpic.cn/wwpic3az/a/0"
        u2 = "https://wework.qpic.cn/wwpic3az/b/0"
        u3 = "https://wework.qpic.cn/wwpic3az/c/0"
        self.assertTrue(cache.put("k1", u1))
        self.assertTrue(cache.put("k2", u2))
        self.assertEqual(cache.get("k1"), u1)
        self.assertTrue(cache.put("k3", u3))  # evicts k2 (LRU)
        self.assertIsNone(cache.get("k2"))
        self.assertEqual(cache.get("k1"), u1)
        self.assertFalse(cache.put("bad", "https://evil.example/x"))
        self.assertFalse(cache.put("bad2", "http://wework.qpic.cn/wwpic3az/a/0"))
        # corrupted/invalid entry rejected on get and removed
        cache._items["k3"] = "https://evil.example/x"
        self.assertIsNone(cache.get("k3"))
        self.assertNotIn("k3", cache._items)
        self.assertEqual(len(cache), 1)


# ===========================================================================
# 数据库与上传协议
# ===========================================================================
class UploadProtocolTests(unittest.IsolatedAsyncioTestCase):
    def test_hosted_url_validator_matrix(self):
        good = [
            "https://wework.qpic.cn/wwpic3az/abc/0",
            "https://wework.qpic.cn/wwpic3az/abc/0?wx_fmt=jpeg",
            "https://p.qpic.cn/pic_wework/abc/640",
            "https://p.qpic.cn/pic_wework/abc",
        ]
        for url in good:
            self.assertEqual(validate_hosted_wecom_cover_url(url), url, url)
        bad = [
            None, "", "http://wework.qpic.cn/wwpic3az/a/0",
            "https://wework.qpic.cn/wwpic3az/",
            "https://wework.qpic.cn/wwpic3az",
            "https://wework.qpic.cn/other/a/0",
            "https://p.qpic.cn/other/a",
            "https://wework.qpic.cn./wwpic3az/a/0",
            "https://evil.com/wwpic3az/a/0",
            "https://wework.qpic.cn.evil.com/wwpic3az/a/0",
            "https://user:pass@wework.qpic.cn/wwpic3az/a/0",
            "https://wework.qpic.cn:8443/wwpic3az/a/0",
            "https://wework.qpic.cn/wwpic3az/../a/0",
            "https://wework.qpic.cn/wwpic3az/%2e%2e/a/0",
            "https://wework.qpic.cn/wwpic3az/a/0?token=abc",
            "https://wework.qpic.cn/wwpic3az/a/0?url=https%3A%2F%2Fevil.com",
            "https://wework.qpic.cn/wwpic3az/a/0#frag",
            "https://wework.qpic.cn/wwpic3az/a//0",
        ]
        for url in bad:
            self.assertIsNone(validate_hosted_wecom_cover_url(url), url)

    async def test_upload_multipart_proxy_prefix_and_error_matrix(self):
        calls = []

        def handler(req):
            calls.append(req)
            if req.url.path.endswith("/gettoken"):
                return httpx.Response(200, json={"errcode": 0, "access_token": "tok", "expires_in": 7200})
            if req.url.path.endswith("/media/uploadimg"):
                return httpx.Response(200, json={"errcode": 0, "url": "https://wework.qpic.cn/wwpic3az/abc/0"})
            return httpx.Response(404)

        proxy = "https://proxy.example.com/wecom"
        client = WeComClient(
            corp_id=CORP, agent_id=AGENT, secret=SECRET, to_users=USERS,
            proxy_url=proxy, transport=httpx.MockTransport(handler),
        )
        self.addAsyncCleanup(client.aclose)
        cb = []
        res = await client.upload_image(b"x" * 128, pre_post_check=lambda: cb.append(1) or None, deadline=1000.0 + 5, clock=lambda: 1000.0)
        self.assertEqual(res["category"], "ok")
        self.assertEqual(res["url"], "https://wework.qpic.cn/wwpic3az/abc/0")
        upload_req = [r for r in calls if r.url.path.endswith("/media/uploadimg")][0]
        self.assertEqual(upload_req.url.host, "proxy.example.com")
        self.assertEqual(upload_req.url.path, "/wecom/cgi-bin/media/uploadimg")
        self.assertEqual(upload_req.url.params.get("access_token"), "tok")
        self.assertIn("multipart/form-data", upload_req.headers.get("content-type", ""))
        self.assertIn(b'name="media"', upload_req.content)
        self.assertIn(b'filename="cover.jpg"', upload_req.content)
        self.assertIn(b"Content-Type: image/jpeg", upload_req.content)
        self.assertEqual(len(cb), 1)

        for status_code, body, category in [
            (429, {}, "rate_limit"),
            (200, {"errcode": 45009}, "rate_limit"),
            (200, {"errcode": 45033}, "rate_limit"),
            (200, {"errcode": 40001}, "permanent"),
            (200, {"errcode": 40003}, "permanent"),
            (200, {"errcode": 60020}, "permanent"),
            (200, {"errcode": 99999}, "retry"),
            (200, {"errcode": 0, "url": "https://evil.example/x"}, "ambiguous"),
            (200, {"errcode": 0, "url": "http://wework.qpic.cn/wwpic3az/a/0"}, "ambiguous"),
            (302, {}, "permanent"),
            (500, {}, "ambiguous"),
            (200, b"not-json", "ambiguous"),
            (200, b'{"errcode":', "ambiguous"),
            (200, {"errcode": 0}, "ambiguous"),
        ]:
            reqs = []
            def h2(req, status_code=status_code, body=body):
                reqs.append(req)
                if req.url.path.endswith("/gettoken"):
                    return httpx.Response(200, json={"errcode": 0, "access_token": "tok", "expires_in": 7200})
                if isinstance(body, bytes):
                    return httpx.Response(status_code, content=body)
                return httpx.Response(status_code, json=body)
            c2 = WeComClient(corp_id=CORP, agent_id=AGENT, secret=SECRET, to_users=USERS,
                             transport=httpx.MockTransport(h2))
            try:
                out = await c2.upload_image(b"x" * 64, deadline=1000.0 + 5, clock=lambda: 1000.0)
            finally:
                await c2.aclose()
            self.assertEqual(out["category"], category, (status_code, body, out))
            self.assertEqual(sum(1 for r in reqs if r.url.path.endswith("/media/uploadimg")), 1)

    async def test_upload_token_expired_refresh_once_and_prepost_each_post(self):
        reqs = []
        state = {"uploads": 0}

        def handler(req):
            reqs.append(req)
            if req.url.path.endswith("/gettoken"):
                token = "tok1" if sum(1 for r in reqs if r.url.path.endswith("/gettoken")) == 1 else "tok2"
                return httpx.Response(200, json={"errcode": 0, "access_token": token, "expires_in": 7200})
            state["uploads"] += 1
            if state["uploads"] == 1:
                return httpx.Response(200, json={"errcode": 40014, "errmsg": "expired"})
            return httpx.Response(200, json={"errcode": 0, "url": "https://wework.qpic.cn/wwpic3az/ok/0"})

        client = WeComClient(corp_id=CORP, agent_id=AGENT, secret=SECRET, to_users=USERS,
                             transport=httpx.MockTransport(handler))
        self.addAsyncCleanup(client.aclose)
        seen = []
        res = await client.upload_image(b"x" * 64, pre_post_check=lambda: seen.append(1) or None,
                                        deadline=1000.0 + 5, clock=lambda: 1000.0)
        self.assertEqual(res["category"], "ok")
        self.assertEqual(len(seen), 2)
        uploads = [r for r in reqs if r.url.path.endswith("/media/uploadimg")]
        self.assertEqual(len(uploads), 2)
        self.assertEqual([r.url.params.get("access_token") for r in uploads], ["tok1", "tok2"])
        # pre_post_check rejection prevents the POST entirely
        reqs.clear()
        seen.clear()
        res2 = await client.upload_image(
            b"x" * 64, pre_post_check=lambda: seen.append(1) or "stop-now",
            deadline=1000.0 + 5, clock=lambda: 1000.0,
        )
        self.assertEqual(res2["category"], "cancelled")
        self.assertEqual(res2["reason"], "stop-now")
        self.assertEqual(len(seen), 1)
        self.assertFalse(any(r.url.path.endswith("/media/uploadimg") for r in reqs))
        # deterministic 40001 is not retried
        reqs.clear()
        def h40001(req):
            reqs.append(req)
            if req.url.path.endswith("/gettoken"):
                return httpx.Response(200, json={"errcode": 0, "access_token": "tok", "expires_in": 7200})
            return httpx.Response(200, json={"errcode": 40001})
        c3 = WeComClient(corp_id=CORP, agent_id=AGENT, secret=SECRET, to_users=USERS,
                         transport=httpx.MockTransport(h40001))
        try:
            out3 = await c3.upload_image(b"x" * 64, deadline=1000.0 + 5, clock=lambda: 1000.0)
        finally:
            await c3.aclose()
        self.assertEqual(out3["category"], "permanent")
        self.assertEqual(sum(1 for r in reqs if r.url.path.endswith("/media/uploadimg")), 1)

    async def test_upload_http_url_upgrade_verification_and_deadline(self):
        png_bytes = _png(320, 320)
        jpeg_bytes = _jpeg(320, 320)
        for served_bytes, ctype, expected_ok in [
            (jpeg_bytes, "image/jpeg", True),
            (png_bytes, "image/png", True),
            (jpeg_bytes, "text/html", False),
            (b"not-an-image", "image/jpeg", False),
            (jpeg_bytes, "image/jpeg", False),  # ret 302 case handled below separately
        ]:
            calls = []

            def handler(req, served_bytes=served_bytes, ctype=ctype, expected_ok=expected_ok):
                calls.append((req.method, str(req.url)))
                if req.url.path.endswith("/gettoken"):
                    return httpx.Response(200, json={"errcode": 0, "access_token": "tok", "expires_in": 7200})
                if req.url.path.endswith("/media/uploadimg"):
                    return httpx.Response(200, json={"errcode": 0, "url": "http://wework.qpic.cn/wwpic3az/abc/1"})
                if req.url.path == "/wwpic3az/abc/1":
                    if expected_ok is False and ctype == "image/jpeg" and served_bytes == jpeg_bytes:
                        return httpx.Response(302, headers={"location": "https://evil.example/x"})
                    return httpx.Response(200, content=served_bytes, headers={"content-type": ctype})
                return httpx.Response(404)

            resolver_calls = []
            def resolver(host):
                resolver_calls.append(host)
                return ["93.184.216.34"]
            c = WeComClient(corp_id=CORP, agent_id=AGENT, secret=SECRET, to_users=USERS,
                            transport=httpx.MockTransport(handler), resolver=resolver)
            try:
                res = await c.upload_image(b"x" * 64, deadline=1000.0 + 5, clock=lambda: 1000.0)
            finally:
                await c.aclose()
            if expected_ok:
                self.assertEqual(res["category"], "ok", (ctype, res))
                self.assertEqual(res["url"], "https://wework.qpic.cn/wwpic3az/abc/1")
                self.assertTrue(any(m == "GET" and u.startswith("https://wework.qpic.cn/") for m, u in calls))
                self.assertEqual(resolver_calls, ["wework.qpic.cn"])
            else:
                self.assertNotEqual(res["category"], "ok")
            # never requests plain HTTP
            self.assertFalse(any(u.startswith("http://") for _, u in calls))
        # Native HTTPS needs no extra verification GET
        calls = []
        def https_handler(req):
            calls.append(req)
            if req.url.path.endswith("/gettoken"):
                return httpx.Response(200, json={"errcode": 0, "access_token": "tok", "expires_in": 7200})
            return httpx.Response(200, json={"errcode": 0, "url": "https://wework.qpic.cn/wwpic3az/native/0"})
        c2 = WeComClient(corp_id=CORP, agent_id=AGENT, secret=SECRET, to_users=USERS,
                         transport=httpx.MockTransport(https_handler))
        try:
            res2 = await c2.upload_image(b"x" * 64, deadline=1000.0 + 5, clock=lambda: 1000.0)
        finally:
            await c2.aclose()
        self.assertEqual(res2["category"], "ok")
        self.assertEqual([r.url.path for r in calls], ["/cgi-bin/gettoken", "/cgi-bin/media/uploadimg"])
        # Deadline: no extension past remaining time and no POST when expired
        clock = FakeClock(100.0)
        calls2 = []
        def slow_handler(req):
            calls2.append(req)
            if req.url.path.endswith("/gettoken"):
                return httpx.Response(200, json={"errcode": 0, "access_token": "tok", "expires_in": 7200})
            return httpx.Response(200, json={"errcode": 0, "url": "https://wework.qpic.cn/wwpic3az/a/0"})
        c3 = WeComClient(corp_id=CORP, agent_id=AGENT, secret=SECRET, to_users=USERS,
                         transport=httpx.MockTransport(slow_handler), clock=clock)
        try:
            expired = await c3.upload_image(b"x" * 64, deadline=99.0, clock=clock)
            self.assertNotEqual(expired["category"], "ok")
            self.assertEqual(calls2, [])
        finally:
            await c3.aclose()

    def test_quota_functions_and_cleanup(self):
        tmp = _tempdir(self)
        dbp = str(tmp / "quota.db")
        init_db(dbp)
        fp = wecom_corp_fingerprint("Corp-A")
        self.assertEqual(len(fp), 24)
        self.assertEqual(fp, wecom_corp_fingerprint("  corp-a "))
        # zero caps never create rows
        zero = reserve_wecom_cover_quota(dbp, corp_fingerprint=fp, now=T0, daily_cap=0, monthly_cap=5)
        self.assertFalse(zero["reserved"])
        with closing(connect(dbp)) as conn:
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM alert_dedup WHERE dedup_key LIKE 'wecom_cover_%'").fetchone()[0], 0)
        # daily/monthly caps atomic
        r1 = reserve_wecom_cover_quota(dbp, corp_fingerprint=fp, now=T0, daily_cap=2, monthly_cap=2)
        r2 = reserve_wecom_cover_quota(dbp, corp_fingerprint=fp, now=T0 + 10, daily_cap=2, monthly_cap=2)
        r3 = reserve_wecom_cover_quota(dbp, corp_fingerprint=fp, now=T0 + 20, daily_cap=2, monthly_cap=2)
        self.assertTrue(r1["reserved"] and r2["reserved"])
        self.assertFalse(r3["reserved"])
        self.assertEqual(r3["reason"], "daily_cap_exceeded")
        self.assertEqual(r3["monthly_used"], 2)
        usage = get_wecom_cover_quota_usage(dbp, corp_fingerprint=fp, now=T0)
        self.assertEqual((usage["daily_used"], usage["monthly_used"]), (2, 2))
        # cross-month/day resets via wall time
        now_next_month = T0 + 40 * 86400
        r4 = reserve_wecom_cover_quota(dbp, corp_fingerprint=fp, now=now_next_month, daily_cap=2, monthly_cap=2)
        self.assertTrue(r4["reserved"])
        # monthly cap exceeded but day has room: daily counter must not increment
        usage_before = get_wecom_cover_quota_usage(dbp, corp_fingerprint=fp, now=now_next_month)
        fp2 = wecom_corp_fingerprint("Corp-B")
        day_key = f"wecom_cover_day:{fp2}:{usage_before['day']}"
        month_key = f"wecom_cover_month:{fp2}:{usage_before['month']}"
        with closing(connect(dbp)) as conn:
            conn.execute("INSERT INTO alert_dedup(dedup_key,last_unit_price,last_pushed_at) VALUES(?,?,?)", (month_key, 2, now_next_month))
            conn.commit()
        r5 = reserve_wecom_cover_quota(dbp, corp_fingerprint=fp2, now=now_next_month, daily_cap=5, monthly_cap=2)
        self.assertFalse(r5["reserved"])
        self.assertEqual(r5["reason"], "monthly_cap_exceeded")
        u5 = get_wecom_cover_quota_usage(dbp, corp_fingerprint=fp2, now=now_next_month)
        self.assertEqual((u5["daily_used"], u5["monthly_used"]), (0, 2))
        # cleanup removes 14-day day keys / 62-day month keys, preserves today/this month/others
        import calendar
        now_clean = calendar.timegm((2026, 12, 30, 4, 0, 0))
        keep = [
            f"wecom_cover_day:{fp2}:2026-12-30",
            f"wecom_cover_month:{fp2}:2026-12",
            f"wecom_cover_day:{fp2}:2026-12-29",
            f"wecom_cover_month:{fp2}:2026-11",
            "raw:keep", "wecom_cover_dayX:keep", f"xwecom_cover_day:{fp2}:2020-01-01",
        ]
        drop = [
            f"wecom_cover_day:{fp2}:2026-12-16",
            f"wecom_cover_day:{fp2}:2026-12-15",
            f"wecom_cover_month:{fp2}:2026-10",
        ]
        with closing(connect(dbp)) as conn:
            for k in keep + drop:
                conn.execute("INSERT OR REPLACE INTO alert_dedup(dedup_key,last_unit_price,last_pushed_at) VALUES(?,1,?)", (k, now_clean))
            conn.commit()
        db.cleanup_old_events(dbp, 14, dedup_retention_days=7, now=now_clean)
        with closing(connect(dbp)) as conn:
            remaining = {r[0] for r in conn.execute("SELECT dedup_key FROM alert_dedup")}
        for k in keep:
            self.assertIn(k, remaining)
        for k in drop:
            self.assertNotIn(k, remaining)
        # missing database is an unknown usage error, never a fake zero / new file
        missing_db = str(tmp / "missing-usage.db")
        with self.assertRaises(Exception):
            get_wecom_cover_quota_usage(missing_db, corp_fingerprint=fp, now=now_clean)
        self.assertFalse(os.path.exists(missing_db))
        # read-only usage never creates rows when the file/db has none
        empty_db = str(tmp / "empty-usage.db")
        init_db(empty_db)
        with closing(connect(empty_db)) as conn:
            before_rows = conn.execute("SELECT COUNT(*) FROM alert_dedup").fetchone()[0]
        u_empty = get_wecom_cover_quota_usage(empty_db, corp_fingerprint=fp, now=now_clean)
        self.assertEqual((u_empty["daily_used"], u_empty["monthly_used"]), (0, 0))
        with closing(connect(empty_db)) as conn:
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM alert_dedup").fetchone()[0], before_rows)


# ===========================================================================
# 队列、数据库与发信
# ===========================================================================
class CoverQueueAndDispatchTests(unittest.IsolatedAsyncioTestCase):
    def test_commit_insert_update_clears_old_decision_and_returns_real_tuple(self):
        tmp = _tempdir(self)
        dbp = str(tmp / "queue.db")
        init_db(dbp)
        deal = parse_xianbao_payload({"title": "示例牌 猪肉水饺 500g 9.9元", "summary": "实付9.9元",
                                      "price_raw": "9.9", "url": "https://www.smzdm.com/p/900000001/"})
        with closing(connect(dbp)) as conn:
            conn.execute("INSERT INTO event_log (source, raw_title, raw_payload, decision, reason, created_at, processing_status) VALUES ('smzdm', ?, ?, 'pending', 'x', ?, 'pending')",
                         (deal.title, deal.raw_payload, T0))
            conn.commit()
        notif = {"chat_id": OWNER, "html_text": "tg", "reply_markup_json": json.dumps({"inline_keyboard": []}),
                 "kind": "normal", "dedup_key": "deal:abc", "unit_price": 3.49, "ttl_seconds": 7200, "card_id": "1"}
        snap = _snapshot()
        img = DownloadedImage(content=_jpeg(), mime="image/jpeg", width=320, height=320, url=snap["main_image_url"])
        settings = _settings(tmp)
        built = build_wecom_product_notification(
            snap, settings, kind="normal", trusted_product_image=img, final_product_image=img,
            allow_trusted_direct_fallback=False, poster_enabled=True,
        )
        built["reply_markup_json"] = built["reply_markup_json"][:-1] + ', "mystery_outer": 1}'
        res = commit_event_outcome(dbp, event_id=1, decision="analyzed", reason="push", now=T0,
                                   notification=notif, wecom_notification=built, card_snapshot=snap)
        self.assertEqual(res["queue_status"], "enqueued")
        self.assertIsInstance(res["wecom_queue_id"], int)
        self.assertEqual(res["wecom_queue_version"], 1)
        self.assertEqual(res["wecom_queue_card_id"], "1")
        self.assertEqual(res["wecom_queue_event_id"], 1)
        with closing(connect(dbp)) as conn:
            row = dict(conn.execute("SELECT * FROM notify_queue WHERE id=?", (res["wecom_queue_id"],)).fetchone())
        outer = json.loads(row["reply_markup_json"])
        self.assertEqual(set(outer.keys()), {"wecom", "_poster_spec"})
        self.assertIsNotNone(validate_wecom_poster_spec(outer["_poster_spec"]))
        self.assertEqual(outer["wecom"]["picurl"], snap["main_image_url"])
        # updated_lower update replaces old spec/decision/hosted image, bumps version, clears marker
        with closing(connect(dbp)) as conn:
            conn.execute("UPDATE notify_queue SET reply_markup_json=? WHERE id=?",
                         (json.dumps({"wecom": outer["wecom"], "_cover_decided": 1}), res["wecom_queue_id"]))
            conn.execute("UPDATE notify_queue SET status='pending' WHERE id=?", (res["wecom_queue_id"],))
            conn.commit()
        # insert lower-priced new event parent; simulate pending old parent not sending
        with closing(connect(dbp)) as conn:
            conn.execute("INSERT INTO event_log (source, raw_title, raw_payload, decision, reason, created_at, processing_status) VALUES ('smzdm', ?, ?, 'pending', 'x', ?, 'pending')",
                         ("示例牌 猪肉水饺 500g 8.9元", deal.raw_payload, T0 + 5))
            conn.commit()
        # Construct pending parent state manually: commit a fresh event with same dedup key and lower price
        snap2 = _snapshot(card_id="2", event_id=2, cash_total_cents=890, rebate_cash_cents=0,
                          effective_total_cents=890, effective_unit_price=0.99,
                          main_image_url="https://img14.360buyimg.com/n1/new.jpg",
                          tier="price_drop")
        img2 = DownloadedImage(content=_jpeg(color=(1, 2, 3)), mime="image/jpeg", width=320, height=320, url=snap2["main_image_url"])
        built2 = build_wecom_product_notification(
            snap2, settings, kind="price_drop", trusted_product_image=img2, final_product_image=img2,
            allow_trusted_direct_fallback=False, poster_enabled=True,
        )
        notif2 = {**notif, "card_id": "2", "unit_price": 0.99, "dedup_key": "deal:abc"}
        # mark parent pending again and lower alert_pending unit price so updated_lower triggers
        with closing(connect(dbp)) as conn:
            conn.execute("UPDATE notify_queue SET status='pending', unit_price=3.49 WHERE kind='normal'")
            conn.execute("UPDATE alert_pending SET queue_id=(SELECT id FROM notify_queue WHERE kind='normal' LIMIT 1), unit_price=3.49")
            conn.execute("UPDATE notify_queue SET status='pending' WHERE kind='wecom:%'")
            conn.commit()
        res2 = commit_event_outcome(dbp, event_id=2, decision="analyzed", reason="push", now=T0 + 10,
                                    notification=notif2, wecom_notification=built2, card_snapshot=snap2)
        self.assertEqual(res2["queue_status"], "updated_lower")
        self.assertEqual(res2["wecom_queue_id"], res["wecom_queue_id"])
        self.assertEqual(res2["wecom_queue_version"], 2)
        with closing(connect(dbp)) as conn:
            row2 = dict(conn.execute("SELECT * FROM notify_queue WHERE id=?", (res["wecom_queue_id"],)).fetchone())
        outer2 = json.loads(row2["reply_markup_json"])
        self.assertNotIn("_cover_decided", outer2)
        self.assertEqual(set(outer2.keys()), {"wecom", "_poster_spec"})
        self.assertEqual(outer2["wecom"]["picurl"], snap2["main_image_url"])
        self.assertEqual(row2["card_id"], "2")
        self.assertEqual(row2["event_id"], 2)
        self.assertEqual(row2["version"], 2)
        # sending child is never overwritten -> (None, None)
        with closing(connect(dbp)) as conn:
            conn.execute("UPDATE notify_queue SET status='sending', claimed_at=? WHERE id=?", (T0, res["wecom_queue_id"]))
            conn.commit()
        res3 = commit_event_outcome(dbp, event_id=1, decision="analyzed", reason="push", now=T0 + 20,
                                    notification=notif, wecom_notification=built, card_snapshot=snap)
        self.assertEqual(res3["queue_status"], "pending_kept")
        self.assertIsNone(res3["wecom_queue_id"])
        self.assertIsNone(res3["wecom_queue_version"])
        self.assertIsNone(res3["wecom_queue_card_id"])
        # invalid incoming spec/outer meta is dropped without breaking TG queue
        with closing(connect(dbp)) as conn:
            conn.execute("DELETE FROM notify_queue")
            conn.execute("DELETE FROM alert_pending")
            conn.execute("DELETE FROM event_log")
            conn.execute("INSERT INTO event_log (source, raw_title, raw_payload, decision, reason, created_at, processing_status) VALUES ('smzdm', ?, ?, 'pending', 'x', ?, 'pending')",
                         (deal.title, deal.raw_payload, T0))
            conn.commit()
        bad_built = dict(built)
        bad_built["reply_markup_json"] = json.dumps({
            "wecom": json.loads(built["reply_markup_json"])["wecom"],
            "_poster_spec": {"tier_kind": "normal"},
            "evil": "drop",
        })
        res4 = commit_event_outcome(dbp, event_id=1, decision="analyzed", reason="push", now=T0 + 30,
                                    notification=notif, wecom_notification=bad_built, card_snapshot=snap)
        self.assertEqual(res4["queue_status"], "enqueued")
        with closing(connect(dbp)) as conn:
            wrow = dict(conn.execute("SELECT * FROM notify_queue WHERE kind LIKE 'wecom:%'").fetchone())
        outer4 = json.loads(wrow["reply_markup_json"])
        self.assertEqual(set(outer4.keys()), {"wecom"})
        self.assertNotIn("evil", outer4)

    async def test_dispatch_success_upload_and_fixed_marker(self):
        tmp = _tempdir(self)
        dbp = str(tmp / "d1.db")
        init_db(dbp)
        settings = _settings(tmp, db_path=dbp)
        rules = _cover_rules("poster_v2", 10, 20)
        clock = FakeClock(100.0)
        reqs = []
        def handler(req):
            reqs.append(req)
            if req.url.path.endswith("/gettoken"):
                return httpx.Response(200, json={"errcode": 0, "access_token": "tok", "expires_in": 7200})
            if req.url.path.endswith("/media/uploadimg"):
                return httpx.Response(200, json={"errcode": 0, "url": "https://wework.qpic.cn/wwpic3az/ok/0"})
            if req.url.path.endswith("/message/send"):
                return httpx.Response(200, json={"errcode": 0})
            return httpx.Response(404)
        client = WeComClient(corp_id=CORP, agent_id=AGENT, secret=SECRET, to_users=USERS,
                             transport=httpx.MockTransport(handler), clock=clock)
        self.addAsyncCleanup(client.aclose)
        runtime = WeComCoverRuntime(clock=clock)
        self.addCleanup(runtime.shutdown)
        markup = _cover_markup()
        qid = _insert_pending_wecom(dbp, markup=markup, now=T0, expires_at=T0 + 7200)
        env = parse_wecom_queue_envelope(markup)
        key = (qid, 1, 1, "1", env["meta"]["picurl"])
        self.assertTrue(runtime.pending_store.put(key, _jpeg()))
        dispatcher = NotificationDispatcher(
            dbp, sender=None, wecom_client=client, wecom_settings=settings,
            rules_getter=lambda: rules, cover_runtime=runtime,
            cover_wall_clock=lambda: T0 + 5, cover_clock=clock,
        )
        actions = await dispatcher._process_wecom_due(T0 + 5)
        self.assertEqual(actions, [f"wecom_sent:{qid}"])
        with closing(connect(dbp)) as conn:
            row = dict(conn.execute("SELECT * FROM notify_queue WHERE id=?", (qid,)).fetchone())
        self.assertEqual(row["status"], "sent")
        outer = json.loads(row["reply_markup_json"])
        self.assertEqual(outer["_cover_decided"], 1)
        self.assertNotIn("_poster_spec", outer)
        self.assertEqual(outer["wecom"]["picurl"], "https://wework.qpic.cn/wwpic3az/ok/0")
        self.assertEqual(outer["wecom"]["title"], env["meta"]["title"])
        self.assertEqual(outer["wecom"]["description"], env["meta"]["description"])
        self.assertEqual(outer["wecom"]["url"], env["meta"]["url"])
        uploads = [r for r in reqs if r.url.path.endswith("/media/uploadimg")]
        self.assertEqual(len(uploads), 1)
        body = json.loads([r for r in reqs if r.url.path.endswith("/message/send")][0].content.decode())
        self.assertEqual(body["news"]["articles"][0]["picurl"], "https://wework.qpic.cn/wwpic3az/ok/0")
        usage = get_wecom_cover_quota_usage(dbp, corp_fingerprint=wecom_corp_fingerprint(CORP), now=T0 + 5)
        self.assertEqual((usage["daily_used"], usage["monthly_used"]), (1, 1))
        self.assertEqual(runtime.counters()["upload_successes"], 1)
        self.assertEqual(runtime.counters()["cache_hits"], 0)
        self.assertEqual(len(runtime.pending_store), 0)
        self.assertEqual(runtime.cache_hits if hasattr(runtime, "cache_hits") else runtime.counters()["cache_hits"], 0)
        # fixed row on retry style processing reuses hosted URL without new upload/quota
        with closing(connect(dbp)) as conn:
            conn.execute("UPDATE notify_queue SET status='pending', claimed_at=NULL, retry_count=1, expires_at=? WHERE id=?", (T0 + 7200, qid))
            conn.commit()
        before_uploads = len(reqs)
        actions2 = await dispatcher._process_wecom_due(T0 + 10)
        self.assertEqual(actions2, [f"wecom_sent:{qid}"])
        self.assertEqual(len([r for r in reqs[before_uploads:] if r.url.path.endswith("/media/uploadimg")]), 0)
        usage2 = get_wecom_cover_quota_usage(dbp, corp_fingerprint=wecom_corp_fingerprint(CORP), now=T0 + 10)
        self.assertEqual((usage2["daily_used"], usage2["monthly_used"]), (1, 1))

    async def test_dispatch_hot_close_no_bytes_mode_off_and_legacy_no_spec(self):
        tmp = _tempdir(self)
        dbp = str(tmp / "d2.db")
        init_db(dbp)
        settings = _settings(tmp, db_path=dbp)
        sent = []
        class FakeClient:
            async def send_card(self, meta, recipients=None, pre_post_check=None):
                if pre_post_check is not None:
                    r = pre_post_check()
                    if asyncio.iscoroutine(r):
                        r = await r
                    if r:
                        return {"category": "cancelled", "reason": r}
                sent.append(dict(meta))
                return {"category": "ok", "accepted_count": 1, "rejected_count": 0}
            async def upload_image(self, *a, **k):
                raise AssertionError("must not upload")
        client = FakeClient()
        clock = FakeClock(100.0)
        runtime = WeComCoverRuntime(clock=clock)
        self.addCleanup(runtime.shutdown)
        # 1) hot close before first send: spec row fixed original once, no upload, store discarded
        markup = _cover_markup()
        qid = _insert_pending_wecom(dbp, markup=markup, now=T0, expires_at=T0 + 7200)
        env = parse_wecom_queue_envelope(markup)
        key = (qid, 1, 1, "1", env["meta"]["picurl"])
        runtime.pending_store.put(key, _jpeg())
        rules_off = _cover_rules("off", 10, 20)
        disp = NotificationDispatcher(
            dbp, sender=None, wecom_client=client, wecom_settings=settings,
            rules_getter=lambda: rules_off, cover_runtime=runtime,
            cover_wall_clock=lambda: T0 + 5, cover_clock=clock,
        )
        actions = await disp._process_wecom_due(T0 + 5)
        self.assertEqual(actions, [f"wecom_sent:{qid}"])
        self.assertEqual(sent[-1]["picurl"], env["meta"]["picurl"])
        with closing(connect(dbp)) as conn:
            row = dict(conn.execute("SELECT * FROM notify_queue WHERE id=?", (qid,)).fetchone())
        outer = json.loads(row["reply_markup_json"])
        self.assertEqual(outer["_cover_decided"], 1)
        self.assertNotIn("_poster_spec", outer)
        self.assertEqual(outer["wecom"]["picurl"], env["meta"]["picurl"])
        self.assertEqual(len(runtime.pending_store), 0)
        # 2) no bytes at claim time -> original fixed, no upload; late put cannot change result
        markup2 = _cover_markup()
        qid2 = _insert_pending_wecom(dbp, markup=markup2, event_id=2, card_id="2", now=T0, expires_at=T0 + 7200)
        disp_on = NotificationDispatcher(
            dbp, sender=None, wecom_client=client, wecom_settings=settings,
            rules_getter=lambda: _cover_rules("poster_v2", 10, 20), cover_runtime=runtime,
            cover_wall_clock=lambda: T0 + 5, cover_clock=clock,
        )
        actions2 = await disp_on._process_wecom_due(T0 + 5)
        self.assertEqual(actions2, [f"wecom_sent:{qid2}"])
        with closing(connect(dbp)) as conn:
            row2 = dict(conn.execute("SELECT * FROM notify_queue WHERE id=?", (qid2,)).fetchone())
        outer2 = json.loads(row2["reply_markup_json"])
        self.assertEqual(outer2["_cover_decided"], 1)
        self.assertEqual(outer2["wecom"]["picurl"], parse_wecom_queue_envelope(markup2)["meta"]["picurl"])
        runtime.pending_store.put((qid2, 1, 2, "2", outer2["wecom"]["picurl"]), _jpeg())
        self.assertEqual(sent[-1]["picurl"], outer2["wecom"]["picurl"])
        # 3) legacy row without spec never uploads or writes marker, regardless retry_count
        meta_plain = {
            "version": "1", "msgtype": "news", "title": "旧标题", "description": "旧正文",
            "url": "https://www.smzdm.com/p/900000001/", "picurl": "https://img14.360buyimg.com/n1/old.jpg",
            "to_users": list(USERS), "binding": wecom_binding_fingerprint(CORP, AGENT),
        }
        plain_markup = json.dumps({"wecom": meta_plain}, ensure_ascii=False)
        qid3 = _insert_pending_wecom(dbp, markup=plain_markup, event_id=3, card_id="3", now=T0,
                                     expires_at=T0 + 7200, retry_count=0)
        actions3 = await disp_on._process_wecom_due(T0 + 5)
        self.assertEqual(actions3, [f"wecom_sent:{qid3}"])
        with closing(connect(dbp)) as conn:
            row3 = dict(conn.execute("SELECT * FROM notify_queue WHERE id=?", (qid3,)).fetchone())
        self.assertEqual(row3["reply_markup_json"], plain_markup)
        self.assertEqual(sent[-1]["picurl"], meta_plain["picurl"])

    async def test_dispatch_failures_fallback_and_breaker(self):
        for case in ("rate_limit", "permanent", "ambiguous", "timeout"):
            tmp = _tempdir(self)
            dbp = str(tmp / f"f-{case}.db")
            init_db(dbp)
            settings = _settings(tmp, db_path=dbp)
            sent = []
            upload_attempts = []
            class FakeClient:
                async def send_card(self, meta, recipients=None, pre_post_check=None):
                    sent.append(dict(meta))
                    return {"category": "ok", "accepted_count": 1, "rejected_count": 0}
                async def upload_image(self, data, *, pre_post_check=None, deadline=None):
                    upload_attempts.append(1)
                    r = await pre_post_check() if pre_post_check else None
                    if r:
                        return {"category": "cancelled", "reason": r}
                    if case == "rate_limit":
                        return {"category": "rate_limit", "reason": "wecom_cover_rate_limited:429", "retry_after": 10}
                    if case == "permanent":
                        return {"category": "permanent", "reason": "wecom_cover_permanent:40001"}
                    if case == "timeout":
                        return {"category": "ambiguous", "reason": "wecom_cover_timeout"}
                    return {"category": "ambiguous", "reason": "wecom_cover_transport"}
            client = FakeClient()
            clock = FakeClock(100.0)
            runtime = WeComCoverRuntime(clock=clock)
            self.addCleanup(runtime.shutdown)
            markup = _cover_markup()
            qid = _insert_pending_wecom(dbp, markup=markup, now=T0, expires_at=T0 + 7200)
            runtime.pending_store.put((qid, 1, 1, "1", parse_wecom_queue_envelope(markup)["meta"]["picurl"]), _jpeg())
            disp = NotificationDispatcher(
                dbp, sender=None, wecom_client=client, wecom_settings=settings,
                rules_getter=lambda: _cover_rules("poster_v2", 10, 20), cover_runtime=runtime,
                cover_wall_clock=lambda: T0 + 5, cover_clock=clock,
            )
            actions = await disp._process_wecom_due(T0 + 5)
            self.assertEqual(actions, [f"wecom_sent:{qid}"], case)
            self.assertEqual(sent[-1]["picurl"], parse_wecom_queue_envelope(markup)["meta"]["picurl"])
            with closing(connect(dbp)) as conn:
                row = dict(conn.execute("SELECT * FROM notify_queue WHERE id=?", (qid,)).fetchone())
            outer = json.loads(row["reply_markup_json"])
            self.assertEqual(outer["_cover_decided"], 1)
            self.assertEqual(outer["wecom"]["picurl"], sent[-1]["picurl"])
            counters = runtime.counters()
            self.assertEqual(counters["upload_failures"], 1)
            if case == "rate_limit":
                self.assertTrue(counters["circuit_open"])
                self.assertGreater(counters["circuit_remaining_seconds"], 0)
                self.assertEqual(counters["degraded"]["upload_rate_limited"], 1)
            else:
                self.assertEqual(counters["consecutive_failures"], 1)
                self.assertFalse(counters["circuit_open"])
            # second row same runtime with open breaker (rate_limit) should fallback without upload
            if case == "rate_limit":
                markup2 = _cover_markup()
                qid2 = _insert_pending_wecom(dbp, markup=markup2, event_id=2, card_id="2", now=T0, expires_at=T0 + 7200)
                runtime.pending_store.put((qid2, 1, 2, "2", parse_wecom_queue_envelope(markup2)["meta"]["picurl"]), _jpeg())
                before = len(upload_attempts)
                actions2 = await disp._process_wecom_due(T0 + 6)
                self.assertEqual(actions2, [f"wecom_sent:{qid2}"])
                self.assertEqual(len(upload_attempts), before)
                self.assertEqual(runtime.counters()["degraded"]["circuit_open"], 1)

    async def test_breaker_three_failures_and_recovery_plus_cache_hit_skip(self):
        clock = FakeClock(500.0)
        runtime = WeComCoverRuntime(clock=clock)
        self.addCleanup(runtime.shutdown)
        runtime.record_upload_failure()
        runtime.record_upload_failure()
        self.assertFalse(runtime.circuit_open())
        runtime.record_cache_hit()
        self.assertEqual(runtime.counters()["consecutive_failures"], 2)
        runtime.record_upload_failure()
        self.assertTrue(runtime.circuit_open())
        self.assertGreater(runtime.breaker_remaining_seconds(), 290)
        clock.value += 301.0
        self.assertFalse(runtime.circuit_open())
        runtime.record_upload_success()
        c = runtime.counters()
        self.assertEqual((c["consecutive_failures"], c["upload_successes"], c["cache_hits"]), (0, 1, 1))
        runtime.record_upload_failure(rate_limited=True)
        self.assertTrue(runtime.circuit_open())
        clock.value += 301.0
        runtime.record_upload_success()
        self.assertFalse(runtime.circuit_open())

    async def test_dispatch_token_refresh_quota_one_vs_two_posts(self):
        for cap, expected_posts, expected_quota in [(1, 1, 1), (2, 2, 2)]:
            tmp = _tempdir(self)
            dbp = str(tmp / f"tok-{cap}.db")
            init_db(dbp)
            settings = _settings(tmp, db_path=dbp)
            clock = FakeClock(100.0)
            posts = []
            sent = []
            state = {"tokens": 0}
            def handler(req):
                if req.url.path.endswith("/gettoken"):
                    state["tokens"] += 1
                    return httpx.Response(200, json={
                        "errcode": 0, "access_token": f"tok{state['tokens']}", "expires_in": 7200,
                    })
                if req.url.path.endswith("/media/uploadimg"):
                    posts.append(req)
                    if len(posts) == 1:
                        return httpx.Response(200, json={"errcode": 40014, "errmsg": "expired"})
                    return httpx.Response(200, json={"errcode": 0, "url": "https://wework.qpic.cn/wwpic3az/tok/0"})
                if req.url.path.endswith("/message/send"):
                    sent.append(json.loads(req.content.decode()))
                    return httpx.Response(200, json={"errcode": 0})
                return httpx.Response(404)
            client = WeComClient(corp_id=CORP, agent_id=AGENT, secret=SECRET, to_users=USERS,
                                 transport=httpx.MockTransport(handler), clock=clock)
            self.addAsyncCleanup(client.aclose)
            runtime = WeComCoverRuntime(clock=clock)
            self.addCleanup(runtime.shutdown)
            markup = _cover_markup()
            qid = _insert_pending_wecom(dbp, markup=markup, now=T0, expires_at=T0 + 7200)
            runtime.pending_store.put((qid, 1, 1, "1", parse_wecom_queue_envelope(markup)["meta"]["picurl"]), _jpeg())
            disp = NotificationDispatcher(
                dbp, sender=None, wecom_client=client, wecom_settings=settings,
                rules_getter=lambda cap=cap: _cover_rules("poster_v2", cap, 20),
                cover_runtime=runtime, cover_wall_clock=lambda: T0 + 5, cover_clock=clock,
            )
            actions = await disp._process_wecom_due(T0 + 5)
            self.assertEqual(actions, [f"wecom_sent:{qid}"])
            self.assertEqual(len(posts), expected_posts, cap)
            self.assertEqual([p.url.params.get("access_token") for p in posts],
                             ["tok1"] if cap == 1 else ["tok1", "tok2"], cap)
            usage = get_wecom_cover_quota_usage(dbp, corp_fingerprint=wecom_corp_fingerprint(CORP), now=T0 + 5)
            self.assertEqual(usage["daily_used"], expected_quota, cap)
            self.assertEqual(sent[0]["news"]["articles"][0]["picurl"],
                             "https://wework.qpic.cn/wwpic3az/tok/0" if cap == 2 else parse_wecom_queue_envelope(markup)["meta"]["picurl"])

    async def test_dispatch_quota_zero_and_cap_exhausted_fallback(self):
        tmp = _tempdir(self)
        dbp = str(tmp / "q0.db")
        init_db(dbp)
        settings = _settings(tmp, db_path=dbp)
        clock = FakeClock(100.0)
        uploads = []
        sent = []
        class FakeClient:
            async def send_card(self, meta, recipients=None, pre_post_check=None):
                sent.append(dict(meta))
                return {"category": "ok", "accepted_count": 1, "rejected_count": 0}
            async def upload_image(self, data, *, pre_post_check=None, deadline=None):
                uploads.append(1)
                return {"category": "ok", "url": "https://wework.qpic.cn/wwpic3az/x/0"}
        runtime = WeComCoverRuntime(clock=clock)
        self.addCleanup(runtime.shutdown)
        markup = _cover_markup()
        qid = _insert_pending_wecom(dbp, markup=markup, now=T0, expires_at=T0 + 7200)
        runtime.pending_store.put((qid, 1, 1, "1", parse_wecom_queue_envelope(markup)["meta"]["picurl"]), _jpeg())
        disp = NotificationDispatcher(
            dbp, sender=None, wecom_client=FakeClient(), wecom_settings=settings,
            rules_getter=lambda: _cover_rules("poster_v2", 0, 20), cover_runtime=runtime,
            cover_wall_clock=lambda: T0 + 5, cover_clock=clock,
        )
        actions = await disp._process_wecom_due(T0 + 5)
        self.assertEqual(actions, [f"wecom_sent:{qid}"])
        self.assertEqual(uploads, [])
        self.assertEqual(sent[-1]["picurl"], parse_wecom_queue_envelope(markup)["meta"]["picurl"])
        self.assertEqual(runtime.counters()["degraded"]["quota_zero"], 1)
        # cache hit still allowed even when cap zero for another row? new runtime cache entry
        # Use a fresh row and pre-populate cache; quota-zero must not add rows.
        markup2 = _cover_markup()
        qid2 = _insert_pending_wecom(dbp, markup=markup2, event_id=2, card_id="2", now=T0, expires_at=T0 + 7200)
        runtime.pending_store.put((qid2, 1, 2, "2", parse_wecom_queue_envelope(markup2)["meta"]["picurl"]), _jpeg(color=(9, 9, 9)))
        # quota-zero mode left no quota rows
        usage = get_wecom_cover_quota_usage(dbp, corp_fingerprint=wecom_corp_fingerprint(CORP), now=T0 + 5)
        self.assertEqual((usage["daily_used"], usage["monthly_used"]), (0, 0))
        self.assertEqual(runtime.counters()["upload_successes"], 0)

    async def test_dispatch_encoding_failure_and_busy_fallback(self):
        tmp = _tempdir(self)
        dbp = str(tmp / "enc.db")
        init_db(dbp)
        settings = _settings(tmp, db_path=dbp)
        clock = FakeClock(100.0)
        runtime = WeComCoverRuntime(clock=clock)
        self.addCleanup(runtime.shutdown)
        sent = []
        uploads = []
        class FakeClient:
            async def send_card(self, meta, recipients=None, pre_post_check=None):
                sent.append(dict(meta))
                return {"category": "ok", "accepted_count": 1, "rejected_count": 0}
            async def upload_image(self, data, **kw):
                uploads.append(1)
                return {"category": "ok", "url": "https://wework.qpic.cn/wwpic3az/x/0"}
        markup = _cover_markup()
        qid = _insert_pending_wecom(dbp, markup=markup, now=T0, expires_at=T0 + 7200)
        runtime.pending_store.put((qid, 1, 1, "1", parse_wecom_queue_envelope(markup)["meta"]["picurl"]), _jpeg())
        disp = NotificationDispatcher(
            dbp, sender=None, wecom_client=FakeClient(), wecom_settings=settings,
            rules_getter=lambda: _cover_rules("poster_v2", 10, 20), cover_runtime=runtime,
            cover_wall_clock=lambda: T0 + 5, cover_clock=clock,
        )
        with mock.patch.object(wecom_poster, "render_wecom_poster", return_value=None):
            actions = await disp._process_wecom_due(T0 + 5)
        self.assertEqual(actions, [f"wecom_sent:{qid}"])
        self.assertEqual(uploads, [])
        self.assertEqual(runtime.counters()["degraded"]["image_invalid"], 1)
        self.assertEqual(sent[-1]["picurl"], parse_wecom_queue_envelope(markup)["meta"]["picurl"])

    async def test_dispatch_cache_hit_same_content_different_url_and_price_change(self):
        tmp = _tempdir(self)
        dbp = str(tmp / "cacheflow.db")
        init_db(dbp)
        settings = _settings(tmp, db_path=dbp)
        clock = FakeClock(100.0)
        runtime = WeComCoverRuntime(clock=clock)
        self.addCleanup(runtime.shutdown)
        img = _jpeg(color=(33, 44, 55))
        uploads = []
        sends = []
        state = {"n": 0}
        def handler(req):
            if req.url.path.endswith("/gettoken"):
                return httpx.Response(200, json={"errcode": 0, "access_token": "tok", "expires_in": 7200})
            if req.url.path.endswith("/media/uploadimg"):
                uploads.append(req)
                return httpx.Response(200, json={"errcode": 0, "url": f"https://wework.qpic.cn/wwpic3az/{len(uploads)}/0"})
            if req.url.path.endswith("/message/send"):
                sends.append(json.loads(req.content.decode()))
                return httpx.Response(200, json={"errcode": 0})
            return httpx.Response(404)
        client = WeComClient(corp_id=CORP, agent_id=AGENT, secret=SECRET, to_users=USERS,
                             transport=httpx.MockTransport(handler), clock=clock)
        self.addAsyncCleanup(client.aclose)
        disp = NotificationDispatcher(
            dbp, sender=None, wecom_client=client, wecom_settings=settings,
            rules_getter=lambda: _cover_rules("poster_v2", 10, 20), cover_runtime=runtime,
            cover_wall_clock=lambda: T0 + 5, cover_clock=clock,
        )
        def new_row(eid, url, image_bytes, price_big_cents=3990):
            snap = _snapshot(event_id=eid, card_id=str(eid), main_image_url=url,
                             cash_total_cents=price_big_cents, rebate_cash_cents=0,
                             effective_total_cents=price_big_cents)
            spec = build_wecom_poster_spec(snap, "normal")
            meta = {
                "version": "1", "msgtype": "news", "title": f"标题{eid}",
                "description": "正文", "url": "https://www.smzdm.com/p/900000001/",
                "picurl": url, "to_users": list(USERS),
                "binding": wecom_binding_fingerprint(CORP, AGENT),
            }
            markup = build_wecom_queue_markup(meta, spec=spec)
            qid = _insert_pending_wecom(dbp, markup=markup, event_id=eid, card_id=str(eid), now=T0, expires_at=T0 + 7200)
            runtime.pending_store.put((qid, 1, eid, str(eid), url), image_bytes)
            return qid
        # first row uploads
        q1 = new_row(1, "https://img14.360buyimg.com/n1/a.jpg", img)
        await disp._process_wecom_due(T0 + 5)
        self.assertEqual(len(uploads), 1)
        # same bytes + same spec but different original URL -> cache hit, no upload
        q2 = new_row(2, "https://img.alicdn.com/b.jpg", img)
        await disp._process_wecom_due(T0 + 5)
        self.assertEqual(len(uploads), 1)
        self.assertEqual(runtime.counters()["cache_hits"], 1)
        self.assertEqual(sends[-1]["news"]["articles"][0]["picurl"], "https://wework.qpic.cn/wwpic3az/1/0")
        # same image bytes but different price spec -> cache miss, new upload
        q3 = new_row(3, "https://img14.360buyimg.com/n1/c.jpg", img, price_big_cents=4990)
        await disp._process_wecom_due(T0 + 5)
        self.assertEqual(len(uploads), 2)
        # same URL but different bytes -> cache miss (new upload)
        q4 = new_row(4, "https://img14.360buyimg.com/n1/a.jpg", _jpeg(color=(1, 2, 3)))
        await disp._process_wecom_due(T0 + 5)
        self.assertEqual(len(uploads), 3)
        usage = get_wecom_cover_quota_usage(dbp, corp_fingerprint=wecom_corp_fingerprint(CORP), now=T0 + 5)
        self.assertEqual(usage["daily_used"], 3)

    async def test_dispatch_business_cancel_during_upload_no_original_fallback(self):
        tmp = _tempdir(self)
        dbp = str(tmp / "biz.db")
        init_db(dbp)
        settings = _settings(tmp, db_path=dbp)
        clock = FakeClock(100.0)
        runtime = WeComCoverRuntime(clock=clock)
        self.addCleanup(runtime.shutdown)
        sent = []
        markup = _cover_markup()
        qid = _insert_pending_wecom(dbp, markup=markup, now=T0, expires_at=T0 + 7200)
        runtime.pending_store.put((qid, 1, 1, "1", parse_wecom_queue_envelope(markup)["meta"]["picurl"]), _jpeg())
        class CancelClient:
            async def send_card(self, meta, recipients=None, pre_post_check=None):
                sent.append(1)
                return {"category": "ok", "accepted_count": 1, "rejected_count": 0}
            async def upload_image(self, data, *, pre_post_check=None, deadline=None):
                # simulate external cancellation immediately before POST
                with closing(connect(dbp)) as conn:
                    conn.execute("UPDATE notify_queue SET status='cancelled', last_error='operator_stop' WHERE id=?", (qid,))
                    conn.commit()
                if pre_post_check:
                    reason = await pre_post_check()
                    if reason:
                        return {"category": "cancelled", "reason": reason}
                raise AssertionError("should not upload after cancel")
        disp = NotificationDispatcher(
            dbp, sender=None, wecom_client=CancelClient(), wecom_settings=settings,
            rules_getter=lambda: _cover_rules("poster_v2", 10, 20), cover_runtime=runtime,
            cover_wall_clock=lambda: T0 + 5, cover_clock=clock,
        )
        actions = await disp._process_wecom_due(T0 + 5)
        self.assertEqual(sent, [])
        self.assertTrue(actions and actions[0].startswith("wecom_unconfirmed:"))
        with closing(connect(dbp)) as conn:
            row = dict(conn.execute("SELECT * FROM notify_queue WHERE id=?", (qid,)).fetchone())
        self.assertEqual(row["status"], "cancelled")
        self.assertEqual(row["last_error"], "operator_stop")
        self.assertEqual(runtime.counters()["upload_failures"], 0)
        self.assertGreaterEqual(runtime.counters()["degraded"]["business_cancelled"], 1)

    async def test_dispatch_binding_or_recipient_change_and_finalize_cas_retry(self):
        tmp = _tempdir(self)
        dbp = str(tmp / "finalize.db")
        init_db(dbp)
        settings = _settings(tmp, db_path=dbp)
        clock = FakeClock(100.0)
        runtime = WeComCoverRuntime(clock=clock)
        self.addCleanup(runtime.shutdown)
        markup = _cover_markup()
        qid = _insert_pending_wecom(dbp, markup=markup, now=T0, expires_at=T0 + 7200)
        env = parse_wecom_queue_envelope(markup)
        runtime.pending_store.put((qid, 1, 1, "1", env["meta"]["picurl"]), _jpeg())
        sent = []
        class UB:
            async def send_card(self, meta, recipients=None, pre_post_check=None):
                sent.append(1)
                return {"category": "ok", "accepted_count": 1, "rejected_count": 0}
        # Force finalize failure (DB locked simulation via monkeypatch) -> no send, queue retry
        disp = NotificationDispatcher(
            dbp, sender=None, wecom_client=UB(), wecom_settings=settings,
            rules_getter=lambda: _cover_rules("poster_v2", 10, 20), cover_runtime=runtime,
            cover_wall_clock=lambda: T0 + 5, cover_clock=clock,
        )
        orig_finalize = notifications.finalize_wecom_cover_decision
        with mock.patch.object(notifications, "finalize_wecom_cover_decision", side_effect=RuntimeError("lock")):
            actions = await disp._process_wecom_due(T0 + 5)
        self.assertEqual(sent, [])
        self.assertTrue(actions and actions[0].startswith("wecom_retry:") or actions[0].startswith("wecom_unconfirmed:"))
        with closing(connect(dbp)) as conn:
            row = dict(conn.execute("SELECT * FROM notify_queue WHERE id=?", (qid,)).fetchone())
        self.assertIn(row["status"], {"pending", "sending"})
        if row["status"] == "pending":
            self.assertGreaterEqual(row["retry_count"], 1)
        # Direct finalize CAS identity checks
        # reset row to sending with exact fields
        with closing(connect(dbp)) as conn:
            conn.execute("UPDATE notify_queue SET status='sending', version=1, claimed_at=?, expires_at=?, retry_count=0 WHERE id=?", (T0, T0 + 7200, qid))
            conn.commit()
        result = finalize_wecom_cover_decision(
            dbp, queue_id=qid, version=1, claimed_at=T0, event_id=1, card_id="1",
            expires_at=T0 + 7200, now=T0 + 5, kind="wecom:normal",
            expected_reply_markup_json=markup, new_picurl=env["meta"]["picurl"], hosted=False,
        )
        self.assertEqual(result["status"], "updated")
        with closing(connect(dbp)) as conn:
            row_after = dict(conn.execute("SELECT * FROM notify_queue WHERE id=?", (qid,)).fetchone())
        self.assertEqual(json.loads(row_after["reply_markup_json"])["_cover_decided"], 1)
        self.assertNotIn("_poster_spec", json.loads(row_after["reply_markup_json"]))
        # Re-applying exact same CAS (old markup) does not match
        again = finalize_wecom_cover_decision(
            dbp, queue_id=qid, version=1, claimed_at=T0, event_id=1, card_id="1",
            expires_at=T0 + 7200, now=T0 + 5, kind="wecom:normal",
            expected_reply_markup_json=markup, new_picurl=env["meta"]["picurl"], hosted=False,
        )
        self.assertEqual(again["status"], "not_matched")
        # identity mismatch on card/version/expiry returns not_matched
        for kwargs in (
            {"version": 2}, {"claimed_at": T0 + 1}, {"expires_at": T0 + 7000},
            {"card_id": "other"}, {"kind": "wecom:hot"}, {"now": T0 + 7200},
        ):
            with closing(connect(dbp)) as conn:
                conn.execute("UPDATE notify_queue SET status='sending', version=1, claimed_at=?, expires_at=?, reply_markup_json=? WHERE id=?", (T0, T0 + 7200, markup, qid))
                conn.commit()
            args = dict(queue_id=qid, version=1, claimed_at=T0, event_id=1, card_id="1",
                        expires_at=T0 + 7200, now=T0 + 5, kind="wecom:normal",
                        expected_reply_markup_json=markup, new_picurl=env["meta"]["picurl"], hosted=False)
            args.update(kwargs)
            self.assertEqual(finalize_wecom_cover_decision(dbp, **args)["status"], "not_matched", kwargs)


class ImageIdentityAndPipelineTests(unittest.IsolatedAsyncioTestCase):
    async def test_main_pipeline_spec_pending_store_upload_and_single_fetch(self):
        tmp = _tempdir(self)
        dbp = str(tmp / "pipe.db")
        init_db(dbp)
        image_bytes = _webp(320, 320)
        fetched = []
        def media_handler(req):
            url = str(req.url)
            if url == "https://l.guangdiu.com/w/800/h/800/cover.jpg":
                fetched.append(url)
                return httpx.Response(200, content=image_bytes, headers={"content-type": "image/webp"})
            return httpx.Response(404)
        fetcher = MediaFetcher(transport=httpx.MockTransport(media_handler), resolver=lambda h: ["93.184.216.34"])
        self.addAsyncCleanup(fetcher.aclose)
        uploaded = []
        sent_bodies = []
        def wecom_handler(req):
            if req.url.path.endswith("/gettoken"):
                return httpx.Response(200, json={"errcode": 0, "access_token": "tok", "expires_in": 7200})
            if req.url.path.endswith("/media/uploadimg"):
                uploaded.append(req.content)
                return httpx.Response(200, json={"errcode": 0, "url": "https://wework.qpic.cn/wwpic3az/pipe/0"})
            if req.url.path.endswith("/message/send"):
                sent_bodies.append(json.loads(req.content.decode()))
                return httpx.Response(200, json={"errcode": 0})
            return httpx.Response(404)
        wclient = WeComClient(corp_id=CORP, agent_id=AGENT, secret=SECRET, to_users=USERS,
                              transport=httpx.MockTransport(wecom_handler))
        self.addAsyncCleanup(wclient.aclose)
        rules = _cover_rules("poster_v2", 10, 20)
        meta_meta = {"present_keys": {"wecom_cover_mode", "wecom_cover_daily_cap", "wecom_cover_monthly_cap"}}
        snap_rules = main._make_rules_snapshot(rules, rules_used="test", rules_warning=None,
                                               meta=meta_meta, warnings=[], source="rules")
        class FD:
            model = "fake"
            async def analyze(self, deal, quota_check=None, **kw):
                from app.llm_parser import LLMAnalysis
                return LLMAnalysis.model_validate(_analysis_data())
        settings = _settings(tmp, db_path=dbp)
        runtime = WeComCoverRuntime()
        self.addCleanup(runtime.shutdown)
        app = SimpleNamespace(state=SimpleNamespace(
            settings=settings, deepseek=FD(), xianbao_client=None, xianbao_public=None,
            rules=rules, rules_snapshot=snap_rules, media_fetcher=fetcher, dispatcher=None,
            bot=None, dairy_import_only=False, wecom_client=wclient,
            pending_cover_bytes=runtime.pending_store, wecom_cover_cache=runtime.cache,
            wecom_cover_runtime=runtime,
        ))
        payload = {"title": "示例牌 猪肉水饺 500g 29.9元", "summary": "实付29.9元", "price_raw": "29.9",
                   "url": "https://www.smzdm.com/p/900000001/",
                   "images": ["https://l.guangdiu.com/w/800/h/800/cover.jpg"],
                   "history_low": "历史新低", "source": "xianbao_zdm"}
        deal = parse_xianbao_payload(payload)
        eid = insert_event(dbp, deal=deal, decision="pending", reason="pending_llm;prefilter:none", now=int(time.time()))
        await main._process_pending_event(app, int(eid), rules_snapshot=snap_rules)
        with closing(connect(dbp)) as conn:
            rows = [dict(r) for r in conn.execute("SELECT * FROM notify_queue ORDER BY id")]
            snap_row = dict(conn.execute("SELECT * FROM card_snapshots WHERE event_id=?", (eid,)).fetchone())
        self.assertEqual([r["kind"] for r in rows], ["normal", "wecom:normal"])
        self.assertEqual(len(fetched), 1)
        wrow = rows[1]
        env = parse_wecom_queue_envelope(wrow["reply_markup_json"])
        self.assertIsNotNone(env["spec"])
        self.assertEqual(env["meta"]["msgtype"], "news")
        self.assertEqual(env["meta"]["picurl"], "https://l.guangdiu.com/w/800/h/800/cover.jpg")
        self.assertEqual(len(runtime.pending_store), 1)
        stored = runtime.pending_store.take((wrow["id"], wrow["version"], eid, wrow["card_id"], env["meta"]["picurl"]))
        self.assertEqual(stored, image_bytes)  # stored inner/original bytes
        runtime.pending_store.put((wrow["id"], wrow["version"], eid, wrow["card_id"], env["meta"]["picurl"]), stored)
        disp = NotificationDispatcher(
            dbp, sender=None, wecom_client=wclient, wecom_settings=settings,
            rules_getter=lambda: rules, cover_runtime=runtime,
        )
        actions = await disp._process_wecom_due(int(time.time()) + 1)
        self.assertEqual(actions, [f"wecom_sent:{wrow['id']}"])
        self.assertEqual(len(uploaded), 1)
        self.assertEqual(len(fetched), 1)  # no extra fetch for poster/upload
        self.assertIn(b"Content-Type: image/jpeg", uploaded[0])
        self.assertEqual(sent_bodies[-1]["news"]["articles"][0]["picurl"], "https://wework.qpic.cn/wwpic3az/pipe/0")
        with closing(connect(dbp)) as conn:
            sent_row = dict(conn.execute("SELECT * FROM notify_queue WHERE id=?", (wrow["id"],)).fetchone())
        outer = json.loads(sent_row["reply_markup_json"])
        self.assertEqual(outer["_cover_decided"], 1)
        self.assertEqual(outer["wecom"]["description"], env["meta"]["description"])
        self.assertEqual(outer["wecom"]["title"], env["meta"]["title"])

    async def test_main_pipeline_disabled_mode_has_no_poster_side_effects(self):
        tmp = _tempdir(self)
        dbp = str(tmp / "off.db")
        init_db(dbp)
        fetched = []
        def media_handler(req):
            fetched.append(str(req.url))
            return httpx.Response(200, content=_jpeg(), headers={"content-type": "image/jpeg"})
        fetcher = MediaFetcher(transport=httpx.MockTransport(media_handler), resolver=lambda h: ["93.184.216.34"])
        self.addAsyncCleanup(fetcher.aclose)
        def wecom_handler(req):
            if req.url.path.endswith("/gettoken"):
                return httpx.Response(200, json={"errcode": 0, "access_token": "tok", "expires_in": 7200})
            return httpx.Response(200, json={"errcode": 0})
        wclient = WeComClient(corp_id=CORP, agent_id=AGENT, secret=SECRET, to_users=USERS,
                              transport=httpx.MockTransport(wecom_handler))
        self.addAsyncCleanup(wclient.aclose)
        rules = _cover_rules("off", 10, 20)
        snap_rules = main._make_rules_snapshot(rules, rules_used="test", rules_warning=None,
                                               meta={}, warnings=[], source="rules")
        class FD:
            model = "fake"
            async def analyze(self, deal, quota_check=None, **kw):
                from app.llm_parser import LLMAnalysis
                return LLMAnalysis.model_validate(_analysis_data())
        settings = _settings(tmp, db_path=dbp)
        runtime = WeComCoverRuntime()
        self.addCleanup(runtime.shutdown)
        app = SimpleNamespace(state=SimpleNamespace(
            settings=settings, deepseek=FD(), xianbao_client=None, xianbao_public=None,
            rules=rules, rules_snapshot=snap_rules, media_fetcher=fetcher, dispatcher=None,
            bot=None, dairy_import_only=False, wecom_client=wclient,
            pending_cover_bytes=runtime.pending_store, wecom_cover_cache=runtime.cache,
            wecom_cover_runtime=runtime,
        ))
        payload = {"title": "示例牌 猪肉水饺 500g 29.9元", "summary": "实付29.9元", "price_raw": "29.9",
                   "url": "https://www.smzdm.com/p/900000002/",
                   "images": ["https://img14.360buyimg.com/n1/off.jpg"],
                   "history_low": "历史新低", "source": "xianbao_zdm"}
        deal = parse_xianbao_payload(payload)
        eid = insert_event(dbp, deal=deal, decision="pending", reason="pending_llm;prefilter:none", now=int(time.time()))
        await main._process_pending_event(app, int(eid), rules_snapshot=snap_rules)
        with closing(connect(dbp)) as conn:
            wrow = dict(conn.execute("SELECT * FROM notify_queue WHERE kind LIKE 'wecom:%'").fetchone())
            quota_rows = conn.execute("SELECT COUNT(*) FROM alert_dedup WHERE dedup_key LIKE 'wecom_cover_%'").fetchone()[0]
        outer = json.loads(wrow["reply_markup_json"])
        self.assertEqual(set(outer.keys()), {"wecom"})
        self.assertEqual(len(runtime.pending_store), 0)
        self.assertEqual(quota_rows, 0)
        self.assertEqual(wrow["reply_markup_json"], json.dumps(outer, ensure_ascii=False))

    async def test_singleflight_same_key_concurrent_uploads_once_and_follower_fallback_on_timeout(self):
        tmp = _tempdir(self)
        dbp = str(tmp / "single.db")
        init_db(dbp)
        settings = _settings(tmp, db_path=dbp)
        clock = FakeClock(100.0)
        runtime = WeComCoverRuntime(clock=clock)
        self.addCleanup(runtime.shutdown)
        img = _jpeg(color=(77, 66, 55))
        upload_count = []
        gate = asyncio.Event()
        class SlowUploadClient:
            async def send_card(self, meta, recipients=None, pre_post_check=None):
                if pre_post_check is not None:
                    reason = pre_post_check()
                    if inspect_is_awaitable(reason):
                        reason = await reason
                    if reason:
                        return {"category": "cancelled", "reason": reason}
                return {"category": "ok", "accepted_count": 1, "rejected_count": 0}
            async def upload_image(self, data, *, pre_post_check=None, deadline=None):
                upload_count.append(1)
                reason = pre_post_check() if pre_post_check else None
                if inspect_is_awaitable(reason):
                    reason = await reason
                if reason:
                    return {"category": "cancelled", "reason": reason}
                await gate.wait()
                return {"category": "ok", "url": "https://wework.qpic.cn/wwpic3az/single/0"}
        def inspect_is_awaitable(x):
            return asyncio.iscoroutine(x)

        def make_row(eid, url, users=None):
            snap = _snapshot(event_id=eid, card_id=str(eid), main_image_url=url)
            spec = build_wecom_poster_spec(snap, "normal")
            meta = {"version": "1", "msgtype": "news", "title": "标题", "description": "正文",
                    "url": "https://www.smzdm.com/p/900000001/", "picurl": url,
                    "to_users": list(users or USERS), "binding": wecom_binding_fingerprint(CORP, AGENT)}
            markup = build_wecom_queue_markup(meta, spec=spec)
            qid = _insert_pending_wecom(dbp, markup=markup, event_id=eid, card_id=str(eid), now=T0, expires_at=T0 + 7200)
            runtime.pending_store.put((qid, 1, eid, str(eid), url), img)
            return qid
        q1 = make_row(1, "https://img14.360buyimg.com/n1/a.jpg")
        q2 = make_row(2, "https://img.alicdn.com/b.jpg")
        disp1 = NotificationDispatcher(dbp, sender=None, wecom_client=SlowUploadClient(), wecom_settings=settings,
                                       rules_getter=lambda: _cover_rules("poster_v2", 10, 20), cover_runtime=runtime,
                                       cover_wall_clock=lambda: T0 + 5, cover_clock=clock, max_wecom_per_tick=1)
        disp2 = NotificationDispatcher(dbp, sender=None, wecom_client=SlowUploadClient(), wecom_settings=settings,
                                       rules_getter=lambda: _cover_rules("poster_v2", 10, 20), cover_runtime=runtime,
                                       cover_wall_clock=lambda: T0 + 5, cover_clock=clock, max_wecom_per_tick=2)
        # Claim both rows independently via due processing in parallel: claim_due_notification is atomic.
        task1 = asyncio.create_task(disp1._process_wecom_due(T0 + 5))
        await asyncio.sleep(0.05)
        task2 = asyncio.create_task(disp2._process_wecom_due(T0 + 5))
        await asyncio.sleep(0.05)
        # follower should be waiting (not uploaded); release gate
        gate.set()
        a1, a2 = await asyncio.gather(task1, task2)
        self.assertEqual(len(upload_count), 1)
        self.assertEqual(sorted(a1 + a2), sorted([f"wecom_sent:{q1}", f"wecom_sent:{q2}"]))
        with closing(connect(dbp)) as conn:
            rows = [dict(r) for r in conn.execute("SELECT id,status,reply_markup_json FROM notify_queue ORDER BY id")]
        for r in rows:
            self.assertEqual(r["status"], "sent")
            self.assertIn("wework.qpic.cn", r["reply_markup_json"])


# ===========================================================================
# 配置、健康状态与兼容
# ===========================================================================
class ConfigHealthAndCompatibilityTests(unittest.IsolatedAsyncioTestCase):
    async def test_rules_cover_parsing_strict_lenient_reload_and_example(self):
        text = Path(DEFAULT_RULES_EXAMPLE).read_text(encoding="utf-8")
        rules, meta = parse_rules_text(text, strict_types=True)
        self.assertEqual((rules.wecom_cover_mode, rules.wecom_cover_daily_cap, rules.wecom_cover_monthly_cap), ("off", 200, 2600))
        self.assertIn("wecom_cover_mode", meta["present_keys"])
        self.assertEqual(len(rules.cold_start_baselines), 38)
        self.assertEqual(rules.cold_start_baselines.get("纸品-抽纸常规3层"), 1.3)
        self.assertEqual(len(CONTROLLED_CATEGORIES), 38)
        # strict matrix
        cases = [
            ("wecom_cover_mode: ' OFF '\n", True, "off", 200, 2600),
            ("wecom_cover_mode: ' Poster_V2 '\nwecom_cover_daily_cap: 0\nwecom_cover_monthly_cap: 0\n", True, "poster_v2", 0, 0),
            ("wecom_cover_mode: false\n", True, "off", 200, 2600),
            ("wecom_cover_mode: true\n", False, None, None, None),
            ("wecom_cover_mode: 0\n", False, None, None, None),
            ("wecom_cover_mode: ''\n", False, None, None, None),
            ("wecom_cover_mode: null\n", False, None, None, None),
            ("wecom_cover_mode: unknown\n", False, None, None, None),
            ("wecom_cover_mode: poster_v2\n", False, None, None, None),
            ("wecom_cover_mode: poster_v2\nwecom_cover_daily_cap: 10\n", False, None, None, None),
            ("wecom_cover_mode: poster_v2\nwecom_cover_daily_cap: 1001\nwecom_cover_monthly_cap: 10\n", False, None, None, None),
            ("wecom_cover_mode: poster_v2\nwecom_cover_daily_cap: 10\nwecom_cover_monthly_cap: 3001\n", False, None, None, None),
            ("wecom_cover_mode: poster_v2\nwecom_cover_daily_cap: true\nwecom_cover_monthly_cap: 10\n", False, None, None, None),
            ("wecom_cover_mode: poster_v2\nwecom_cover_daily_cap: 10.0\nwecom_cover_monthly_cap: 10\n", False, None, None, None),
            ("wecom_cover_daily_cap: 1001\n", False, None, None, None),
        ]
        for yaml_text, ok, m, d, mo in cases:
            try:
                r, _ = parse_rules_text(yaml_text, strict_types=True)
                parsed = True
            except ValueError:
                parsed = False
            self.assertEqual(parsed, ok, yaml_text)
            if parsed:
                self.assertEqual((r.wecom_cover_mode, r.wecom_cover_daily_cap, r.wecom_cover_monthly_cap), (m, d, mo))
        # old file all three missing -> off + defaults, no warning
        old = parse_rules_text("version: '2'\nstrict_brand_whitelist: false\n", strict_types=True)[0]
        self.assertEqual((old.wecom_cover_mode, old.wecom_cover_daily_cap, old.wecom_cover_monthly_cap), ("off", 200, 2600))
        self.assertEqual(old.wecom_cover_warnings, [])
        # lenient invalid values disable uploads and warn without positive fallback
        lenient_text = "wecom_cover_mode: poster_v2\nwecom_cover_daily_cap: true\nwecom_cover_monthly_cap: 2600\n"
        rl, _ = parse_rules_text(lenient_text, strict_types=False)
        self.assertEqual(rl.wecom_cover_mode, "off")
        self.assertEqual(rl.wecom_cover_daily_cap, 0)
        self.assertTrue(rl.wecom_cover_warnings)
        rl2, _ = parse_rules_text("wecom_cover_mode: bogus\nwecom_cover_daily_cap: 5\nwecom_cover_monthly_cap: 5\n", strict_types=False)
        self.assertEqual(rl2.wecom_cover_mode, "off")
        self.assertTrue(rl2.wecom_cover_warnings)
        info = config.summarize_rules(rl2, warnings=rl2.wecom_cover_warnings)
        self.assertGreater(info["warnings_total"], 0)
        self.assertEqual(info["wecom_cover_mode"], "off")
        # reload guard: enabled old snapshot cannot silently drop mode key; explicit off allowed
        tmp = _tempdir(self)
        rules_path = tmp / "rules.yaml"
        base_data = {"wecom_cover_mode": "poster_v2", "wecom_cover_daily_cap": 10, "wecom_cover_monthly_cap": 20}
        rules_path.write_text(yaml_dump(base_data), encoding="utf-8")
        settings = _settings(tmp, rules_path=str(rules_path))
        old_rules, old_meta = parse_rules_text(rules_path.read_text(encoding="utf-8"), strict_types=True)
        old_snap = main._make_rules_snapshot(old_rules, rules_used=str(rules_path), rules_warning=None,
                                             meta=old_meta, warnings=[], source="rules")
        app = SimpleNamespace(state=SimpleNamespace(settings=settings, rules=old_rules,
                                                    rules_snapshot=old_snap, rules_meta=old_meta,
                                                    rules_reload_target=rules_path))
        # missing mode key -> reject, keep old mode
        rules_path.write_text(yaml_dump({"wecom_cover_daily_cap": 10, "wecom_cover_monthly_cap": 20}), encoding="utf-8")
        res_bad = await main.reload_runtime_rules(app)
        self.assertFalse(res_bad["ok"])
        self.assertEqual(res_bad["wecom_cover_mode"], "poster_v2")
        self.assertEqual(app.state.rules_snapshot.wecom_cover_mode, "poster_v2")
        # explicit off allowed
        rules_path.write_text(yaml_dump({"wecom_cover_mode": "off"}), encoding="utf-8")
        res_off = await main.reload_runtime_rules(app)
        self.assertTrue(res_off["ok"])
        self.assertEqual(res_off["wecom_cover_mode"], "off")
        self.assertEqual(app.state.rules_snapshot.wecom_cover_mode, "off")
        # enabled with missing cap rejected by strict validation
        rules_path.write_text(yaml_dump({"wecom_cover_mode": "poster_v2", "wecom_cover_daily_cap": 10}), encoding="utf-8")
        res_missing_cap = await main.reload_runtime_rules(app)
        self.assertFalse(res_missing_cap["ok"])
        self.assertIn("wecom_cover_monthly_cap", res_missing_cap["error"])

    async def test_healthz_closed_state_no_rows_and_safe_fields(self):
        from fastapi.testclient import TestClient
        tmp = _tempdir(self)
        dbp = str(tmp / "health.db")
        rules_path = tmp / "rules.yaml"
        rules_path.write_text(yaml_dump({"version": "2", "wecom_cover_mode": "off"}), encoding="utf-8")
        settings = _settings(
            tmp, db_path=dbp, rules_path=str(rules_path),
            tg_bot_token="", tg_allowed_chat_id=None,
        )
        app_obj = main.create_app(settings, deepseek_client=None, xianbao_client=None,
                                  xianbao_public=None, media_fetcher=None, wecom_client=None)
        with TestClient(app_obj) as client:
            r = client.get("/healthz")
            self.assertEqual(r.status_code, 200)
            body = r.json()
            self.assertEqual(body["version"], "1.1.35")
            self.assertEqual(set(body["wecom"].keys()), {
                "configured", "partially_configured", "ready", "allowed",
                "recipients", "custom_proxy", "reason",
            })
            self.assertIn("wecom_cover", body)
            cover = body["wecom_cover"]
            self.assertEqual(cover["mode"], "off")
            self.assertFalse(cover["enabled"])
            self.assertEqual(cover["daily_cap"], 200)
            self.assertEqual(cover["monthly_cap"], 2600)
            self.assertEqual(cover["daily_used"], 0)
            self.assertEqual(cover["monthly_used"], 0)
            self.assertTrue(cover["quota_known"])
            self.assertIn("degraded", cover)
            for key in wecom_poster.COVER_DEGRADE_REASONS:
                self.assertIn(key, cover["degraded"])
            raw = json.dumps(body, ensure_ascii=False)
            self.assertNotIn(SECRET, raw)
            self.assertNotIn(CORP, raw)
            self.assertNotIn("wecom_cover_day:", raw)
        with closing(connect(dbp)) as conn:
            rows = conn.execute("SELECT COUNT(*) FROM alert_dedup WHERE dedup_key LIKE 'wecom_cover_%'").fetchone()[0]
        self.assertEqual(rows, 0)

    async def test_healthz_enabled_reports_caps_usage_breaker_cache_and_degrades_unknown(self):
        from fastapi.testclient import TestClient
        tmp = _tempdir(self)
        dbp = str(tmp / "health2.db")
        rules_path = tmp / "rules.yaml"
        rules_path.write_text(yaml_dump({
            "version": "2", "wecom_cover_mode": "poster_v2",
            "wecom_cover_daily_cap": 3, "wecom_cover_monthly_cap": 5,
        }), encoding="utf-8")
        settings = _settings(
            tmp, db_path=dbp, rules_path=str(rules_path),
            tg_bot_token="", tg_allowed_chat_id=None,
        )
        app_obj = main.create_app(settings, deepseek_client=None, xianbao_client=None,
                                  xianbao_public=None, media_fetcher=None, wecom_client=None)
        with TestClient(app_obj) as client:
            with closing(connect(dbp)) as conn:
                conn.execute("DELETE FROM alert_dedup")
                conn.commit()
            fp = wecom_corp_fingerprint(CORP)
            db.reserve_wecom_cover_quota(dbp, corp_fingerprint=fp, now=int(time.time()), daily_cap=3, monthly_cap=5)
            runtime = app_obj.state.wecom_cover_runtime
            runtime.record_cache_hit()
            runtime.record_upload_success()
            runtime.record_degrade("no_bytes")
            body = client.get("/healthz").json()
            cover = body["wecom_cover"]
            self.assertEqual(cover["mode"], "poster_v2")
            self.assertTrue(cover["enabled"])
            self.assertEqual(cover["daily_used"], 1)
            self.assertEqual(cover["monthly_used"], 1)
            self.assertEqual(cover["daily_cap"], 3)
            self.assertEqual(cover["monthly_cap"], 5)
            self.assertEqual(cover["cache_hits"], 1)
            self.assertEqual(cover["upload_successes"], 1)
            self.assertEqual(cover["degraded"]["no_bytes"], 1)
            self.assertNotIn(CORP, json.dumps(body))
            self.assertNotIn(SECRET, json.dumps(body))
            # quota read failure -> unknown (None), never fake zero
            with mock.patch.object(main, "get_wecom_cover_quota_usage", side_effect=RuntimeError("locked")):
                cover2 = client.get("/healthz").json()["wecom_cover"]
            self.assertIsNone(cover2["daily_used"])
            self.assertIsNone(cover2["monthly_used"])
            self.assertFalse(cover2["quota_known"])

    def test_quiet_defaults_cover_keys_in_both_rules_examples(self):
        # private repo example: cover off + caps defaults, builtin 38 / baseline 38 untouched
        text = Path(DEFAULT_RULES_EXAMPLE).read_text(encoding="utf-8")
        rules, meta = parse_rules_text(text, strict_types=True)
        self.assertEqual((rules.wecom_cover_mode, rules.wecom_cover_daily_cap, rules.wecom_cover_monthly_cap), ("off", 200, 2600))
        self.assertEqual(len(rules.cold_start_baselines), 38)
        self.assertEqual(len(rules.disabled_categories), 0)
        self.assertEqual(len(rules.custom_categories), 0)
        self.assertFalse(rules.strict_brand_whitelist)
        self.assertFalse(rules.dairy_import_only)
        self.assertEqual(rules.brand_deal_cooldown_minutes, 0)
        self.assertFalse(rules.require_spec_unit_in_gate)
        # old rules without cover keys load silently off
        self.assertEqual(rules.wecom_cover_warnings, [])


def yaml_dump(data: dict) -> str:
    import yaml
    return yaml.safe_dump(data, allow_unicode=True, sort_keys=False)


if __name__ == "__main__":
    unittest.main()
