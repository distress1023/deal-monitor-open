"""Phase 3.1 tests: native photo cards, media extraction/SSRF, card callbacks,
personal purchase ledger, edit sessions, mutes/category state and query commands.
"""
from __future__ import annotations

import asyncio
import html as html_lib
import json
import re
import shutil
import sqlite3
import struct
import tempfile
import time
import unittest
from pathlib import Path

import httpx
from fastapi.testclient import TestClient

from app.adapters.xianbao import parse_xianbao_payload
from app.benchmark import beijing_day_bounds, query_local_stats
from app.calculator import compute_price
from app.cards import (
    CardDeliveryService,
    build_card_snapshot_data,
    build_item_match_key,
    build_personal_compare,
    build_reply_markup,
    build_series_match_key,
    parse_callback_data,
    purchase_panel_markup,
    render_card_caption,
    render_card_plain,
)
from app.config import Settings, load_rules
from app.db import (
    DECISION_ANALYZED,
    add_dynamic_block,
    clear_bot_sessions,
    commit_event_outcome,
    connect,
    create_purchase_from_snapshot,
    enqueue_notification,
    get_active_bot_session,
    get_card_snapshot,
    get_media_cache,
    get_purchase,
    get_purchase_by_card_chat,
    init_db,
    is_item_muted,
    list_category_states,
    list_deal_feedback,
    list_item_mutes,
    list_purchases,
    query_price_history_keyword,
    record_unavailable,
    record_wrong_calc,
    save_media_cache,
    set_bot_session,
    set_category_state,
    set_item_mute,
    undo_purchase,
    update_card_snapshot,
)
from app.llm_parser import LLMAnalysis
from app.main import create_app
from app.media_fetcher import (
    CardMedia,
    DownloadedImage,
    MediaFetcher,
    detect_image_type,
    extract_buy_url_from_text,
    looks_like_thumbnail,
    normalize_image_url,
    parse_smzdm_article,
    read_image_dimensions,
    resolve_article_source,
    validate_article_url,
    validate_buy_url,
    validate_image_url,
)
from app.notifications import NotificationDispatcher
from app.pipeline import evaluate_analysis
from app.telegram_bot import TelegramBot, parse_user_command

REPO_ROOT = Path(__file__).resolve().parent.parent
RULES_EXAMPLE = REPO_ROOT / "config" / "rules.example.yaml"
T0 = 1_800_000_000


def make_jpeg_bytes(width: int = 640, height: int = 640) -> bytes:
    sof = b"\xff\xc0" + struct.pack(">H", 14) + b"\x08" + struct.pack(">HH", height, width) + b"\x03\x01\x22\x00\x02\x11\x01\x03\x11\x01"
    return b"\xff\xd8" + sof + b"\xff\xd9"


def make_png_bytes(width: int = 100, height: int = 80) -> bytes:
    return b"\x89PNG\r\n\x1a\n" + struct.pack(">I", 13) + b"IHDR" + struct.pack(">II", width, height) + b"\x08\x02\x00\x00\x00"


def sample_smzdm_html(
    *,
    article_id: int = 900000001,
    cover_url: str = "https://y.zdmimg.com/sample/cover.jpg_a640.jpg",
    og_image: str = "https://y.zdmimg.com/sample/cover.jpg_d480.jpg",
    thumb_url: str = "https://y.zdmimg.com/sample/detail.jpg_a200.jpg",
    original_url: str = "https://y.zdmimg.com/sample/detail.jpg_e600.jpg",
    include_cover: bool = True,
    include_order: bool = True,
    include_nuxt: bool = True,
    sidebar: bool = True,
    og_url_id: int | None = None,
    og_title: str = "【限时44.49元】福临门 苏软香 苏北粳米 5kg×4袋多少钱-什么值得买",
    h1_title: str = "福临门 苏软香 苏北粳米 5kg×4袋",
    extra_body: str = "",
    login_wall: bool = False,
    buy_href: str = "https://go.smzdm.com/0123456789abcdef/ca_aa_fx_95_900000001_0_2477_105_0",
) -> str:
    uid = article_id if og_url_id is None else og_url_id
    nuxt = ""
    if include_order and include_nuxt and original_url:
        arr = [{"x": 1}, {"thumb": 3, "original": 4}, "noop", thumb_url, original_url]
        nuxt = f'<script type="application/json" id="__NUXT_DATA__">{json.dumps(arr, ensure_ascii=False)}</script>'
    cover = f'<a class="detail-product-header__cover-frame" href="{buy_href}"><img class="detail-product-header__cover" src="{cover_url}" width="158" height="158"></a>' if include_cover else ""
    sidebar_html = '<div class="side-recommend"><img src="https://y.zdmimg.com/sample/side.jpg_a200.jpg" class="side-recommend__img"></div>' if sidebar else ""
    order = f'<div class="detail-order-images"><h3>订单截图</h3><img class="detail-order-images__img" src="{thumb_url}" width="70" height="70"></div>' if include_order else ""
    login = "请登录后查看" if login_wall else ""
    return f"""<!DOCTYPE html><html><head>
<meta charset="utf-8"><title>{og_title}</title>
<meta property="og:url" content="https://www.smzdm.com/p/{uid}/">
<meta property="og:title" content="{og_title}">
<meta property="og:image" content="{og_image}">
<link rel="canonical" href="https://www.smzdm.com/p/{uid}/">
</head><body>{login}
<h1>{h1_title}</h1>
{sidebar_html}
{cover}
{order}
<div class="baoliao-block"><p itemprop="description">天猫超市此款目前活动售价119.9元，立减20元，下单1件实付低至76.41元。<br>吃货喵直播间充值猫超卡，充值60送1，到手75.41元。</p></div>
{extra_body}
{nuxt}
</body></html>"""


class TempDirMixin:
    def make_tempdir(self) -> Path:
        path = Path(tempfile.mkdtemp(prefix="deal-monitor-p31-"))
        self.addCleanup(shutil.rmtree, path, True)
        return path


def wait_event_done(db_path: str, event_id: int, timeout: float = 8.0):
    deadline = time.time() + timeout
    row = None
    while time.time() < deadline:
        conn = connect(db_path)
        try:
            row = conn.execute("SELECT * FROM event_log WHERE id = ?", (int(event_id),)).fetchone()
        finally:
            conn.close()
        if row is not None and row["processing_status"] == "done":
            return row
        time.sleep(0.02)
    return row


def analysis_data(**overrides):
    data = {
        "is_target_deal": True, "category": "面点-常规猪肉水饺馄饨", "brand": "三全",
        "series_or_product": "猪肉水饺", "brand_tier": "head", "platform": "天猫超市",
        "price_scope": "per_item", "price_already_after_rebate": False, "final_cash_price": 9.9,
        "rebate_scope": "order_total", "rebate_cash_value": 5, "rebate_points_text": None,
        "rebate_desc": "猫超卡", "unit_spec_value": 500, "unit_spec_unit": "g",
        "packs_per_item": 1, "buy_quantity": 3, "tissue_layers": None, "tissue_size": None,
        "is_genuine_import": False, "import_origin_evidence": None,
        "evidence_quotes": ["每袋500g 9.9元", "拍3袋", "整单返5元猫超卡"], "uncertainties": [],
        "parse_confidence": "high", "region_restriction": None, "how_to_buy": "领券下单1件",
        "risk_flags": [],
    }
    data.update(overrides)
    return data


def make_analysis(**overrides) -> LLMAnalysis:
    return LLMAnalysis.model_validate(analysis_data(**overrides))


def make_deal(**overrides):
    data = {
        "title": "三全 猪肉水饺 500g 拍3袋 每袋9.90元",
        "summary": "整单返5元猫超卡",
        "content": "三全 猪肉水饺 500g 拍3袋 每袋9.90元 https://u.jd.com/probe",
        "category_raw": "好单线报-食品饮料-冷冻预制菜", "price_raw": "29.7",
        "history_low": "", "url": "https://u.jd.com/probe", "source": "xianbao_haodan",
    }
    data.update(overrides)
    return parse_xianbao_payload(data, raw_text=json.dumps(data, ensure_ascii=False))


def make_calc(**overrides):
    a = make_analysis(**overrides)
    d = make_deal()
    c = compute_price(a, title=d.title, summary=d.summary)
    assert c.ok, c.invalid_reason
    return a, c, d


def visible_text(html: str) -> str:
    return html_lib.unescape(re.sub(r"<[^>]+>", "", html))


def tags_balanced(body: str) -> bool:
    allowed = {"b", "i", "a", "code", "blockquote"}
    stack: list[str] = []
    for m in re.finditer(r"<(/?)([a-zA-Z0-9]+)[^>]*>", body):
        closing, tag = m.group(1), m.group(2).lower()
        if tag not in allowed:
            return False
        if closing:
            if not stack or stack.pop() != tag:
                return False
        else:
            stack.append(tag)
    return not stack


class RecordingTelegram:
    """TelegramBot with a MockTransport that records every API call payload."""

    def __init__(self, db_path: str, *, enable_photo_cards: bool = True, layout: str = "compact_3row", media_fetcher=None, message_id_start: int = 800):
        self.db_path = db_path
        self.calls: list[dict] = []
        self.responses: dict[str, list[httpx.Response]] = {}
        self._next_mid = message_id_start
        self.bot = TelegramBot(
            token="t", allowed_chat_id=42, proxy="", db_path=db_path, dry_run=False,
            started_at=0, enable_photo_cards=enable_photo_cards, card_layout=layout,
            media_fetcher=media_fetcher,
        )
        self.bot._client = httpx.AsyncClient(transport=httpx.MockTransport(self._handler), timeout=5.0)

    def _handler(self, request: httpx.Request) -> httpx.Response:
        method = str(request.url).rsplit("/", 1)[-1]
        if method == "answerCallbackQuery":
            try:
                payload = json.loads(request.content.decode("utf-8"))
            except Exception:
                payload = {}
            self.calls.append({"method": method, "json": payload, "multipart": False})
            return httpx.Response(200, json={"ok": True, "result": True})
        multipart = "multipart/form-data" in request.headers.get("content-type", "")
        payload = {}
        if not multipart:
            try:
                payload = json.loads(request.content.decode("utf-8"))
            except Exception:
                payload = {}
        self.calls.append({"method": method, "json": payload, "multipart": multipart, "raw": request.content})
        queued = self.responses.get(method)
        if queued:
            return queued.pop(0)
        if method == "sendMessage":
            self._next_mid += 1
            return httpx.Response(200, json={"ok": True, "result": {"message_id": self._next_mid}})
        if method == "sendPhoto":
            self._next_mid += 1
            return httpx.Response(200, json={"ok": True, "result": {"message_id": self._next_mid, "photo": [{"file_id": "file_product_1", "width": 640, "height": 640}]}})
        if method == "editMessageMedia":
            self._next_mid += 1
            return httpx.Response(200, json={"ok": True, "result": {"message_id": 500, "photo": [{"file_id": "file_uploaded", "width": 600, "height": 652}]}})
        if method in {"editMessageCaption", "editMessageText"}:
            return httpx.Response(200, json={"ok": True, "result": {"message_id": 500}})
        return httpx.Response(200, json={"ok": True, "result": True})

    def last(self, method: str) -> dict | None:
        for call in reversed(self.calls):
            if call["method"] == method:
                return call
        return None

    def calls_for(self, method: str) -> list[dict]:
        return [c for c in self.calls if c["method"] == method]

    async def close(self) -> None:
        await self.bot._client.aclose()


class MediaFetcherTests(unittest.TestCase):
    def test_parse_smzdm_article_identity_images_steps(self):
        html = sample_smzdm_html()
        parsed = parse_smzdm_article(html, article_id=900000001)
        self.assertIsNotNone(parsed)
        self.assertEqual(parsed.main_image_url, "https://y.zdmimg.com/sample/cover.jpg_a640.jpg")
        self.assertEqual(parsed.detail_image_url, "https://y.zdmimg.com/sample/detail.jpg_e600.jpg")
        self.assertNotIn("xiaozhandao", parsed.main_image_url)
        self.assertEqual(len(parsed.buy_steps), 2)
        self.assertIn("119.9", parsed.buy_steps[0])
        self.assertIn("75.41", parsed.buy_steps[1])
        # Synthetic fixture static buy-button link (no request to it).
        self.assertEqual(
            parsed.buy_url,
            "https://go.smzdm.com/0123456789abcdef/ca_aa_fx_95_900000001_0_2477_105_0",
        )
        # Non-HTTPS/unknown buy links are ignored statically; no error.
        self.assertIsNone(parse_smzdm_article(sample_smzdm_html(buy_href="http://go.smzdm.com/insecure"), article_id=900000001).buy_url)
        self.assertIsNone(parse_smzdm_article(sample_smzdm_html(buy_href="https://evil.example.com/buy"), article_id=900000001).buy_url)
        # identity mismatches
        self.assertIsNone(parse_smzdm_article(sample_smzdm_html(og_url_id=999), article_id=900000001))
        self.assertIsNone(parse_smzdm_article(sample_smzdm_html(h1_title="完全无关的另一个商品"), article_id=900000001))
        self.assertIsNone(parse_smzdm_article(sample_smzdm_html(login_wall=True), article_id=900000001))

    def test_missing_images_and_thumbnail_only(self):
        html = sample_smzdm_html(include_cover=False, og_image="")
        parsed = parse_smzdm_article(html, article_id=900000001)
        self.assertIsNotNone(parsed)
        self.assertIsNone(parsed.main_image_url)  # sidebar image must not be selected
        # og:image fallback used only when cover missing
        html2 = sample_smzdm_html(include_cover=False, og_image="https://y.zdmimg.com/fallback.jpg_d480.jpg")
        p2 = parse_smzdm_article(html2, article_id=900000001)
        self.assertEqual(p2.main_image_url, "https://y.zdmimg.com/fallback.jpg_d480.jpg")
        # order section has only low-res thumbnail and no explicit original mapping -> no detail image
        html3 = sample_smzdm_html(include_nuxt=False)
        p3 = parse_smzdm_article(html3, article_id=900000001)
        self.assertIsNone(p3.detail_image_url)
        # explicit data-original attribute works
        html4 = sample_smzdm_html(include_nuxt=False).replace(
            'class="detail-order-images__img" src="https://y.zdmimg.com/sample/detail.jpg_a200.jpg"',
            'class="detail-order-images__img" src="https://y.zdmimg.com/sample/detail.jpg_a200.jpg" data-original="https://y.zdmimg.com/sample/detail.jpg_e600.jpg"',
        )
        p4 = parse_smzdm_article(html4, article_id=900000001)
        self.assertEqual(p4.detail_image_url, "https://y.zdmimg.com/sample/detail.jpg_e600.jpg")
        self.assertTrue(looks_like_thumbnail("https://y.zdmimg.com/a.jpg_a200.jpg"))
        self.assertFalse(looks_like_thumbnail("https://y.zdmimg.com/a.jpg_e600.jpg"))

    def test_ssrf_url_validation_and_no_redirects(self):
        self.assertIsNotNone(validate_article_url("https://www.smzdm.com/p/900000001/"))
        self.assertIsNotNone(validate_article_url("https://www.smzdm.com/p/900000001"))
        for bad in (
            "http://www.smzdm.com/p/1/", "https://evil.com/p/1/", "https://www.smzdm.com/go/buy/1",
            "https://user@www.smzdm.com/p/1/", "https://www.smzdm.com:8443/p/1/", "javascript:alert(1)", "",
        ):
            self.assertIsNone(validate_article_url(bad), bad)
        self.assertTrue(validate_image_url("https://y.zdmimg.com/202512/a.jpg_a640.jpg", check_dns=False))
        self.assertTrue(validate_image_url("https://q.zdmimg.com/a.png", check_dns=False))
        for bad in (
            "http://y.zdmimg.com/a.jpg", "https://evil.com/a.jpg", "https://127.0.0.1/a.jpg",
            "https://y.zdmimg.com.evil.com/a.jpg", "https://user@y.zdmimg.com/a.jpg",
            "https://y.zdmimg.com:8443/a.jpg", "https://y.zdmimg.com/",
        ):
            self.assertFalse(validate_image_url(bad, check_dns=False), bad)
        # DNS resolving to a private/loopback IP is blocked
        self.assertFalse(validate_image_url("https://y.zdmimg.com/a.jpg", resolver=lambda host: ["10.0.0.8"]))
        self.assertFalse(validate_image_url("https://y.zdmimg.com/a.jpg", resolver=lambda host: ["127.0.0.1"]))
        self.assertTrue(validate_image_url("https://y.zdmimg.com/a.jpg", resolver=lambda host: ["93.184.216.34"]))

    def test_media_fetcher_budget_one_html_request_and_image_validation(self):
        html = sample_smzdm_html().encode("utf-8")
        img = make_jpeg_bytes(640, 640)
        detail = make_jpeg_bytes(600, 652)
        requests: list[str] = []

        def handler(request: httpx.Request) -> httpx.Response:
            requests.append(str(request.url))
            if "www.smzdm.com/p/" in str(request.url):
                return httpx.Response(200, content=html, headers={"content-type": "text/html; charset=utf-8"})
            if str(request.url).endswith("_a640.jpg"):
                return httpx.Response(200, content=img, headers={"content-type": "image/jpeg", "content-length": str(len(img))})
            if str(request.url).endswith("_e600.jpg"):
                return httpx.Response(200, content=detail, headers={"content-type": "image/jpeg"})
            return httpx.Response(404)

        async def run():
            f = MediaFetcher(transport=httpx.MockTransport(handler), resolver=lambda h: ["93.184.216.34"], min_interval=0)
            try:
                media = await f.fetch_for_card("https://www.smzdm.com/p/900000001/")
                self.assertIsNotNone(media)
                self.assertEqual(media.ref.post_id, "900000001")
                self.assertEqual(media.product_image.width, 640)
                self.assertEqual(media.product_image.height, 640)
                self.assertEqual(media.main_image_url, "https://y.zdmimg.com/sample/cover.jpg_a640.jpg")
                self.assertEqual(media.detail_image_url, "https://y.zdmimg.com/sample/detail.jpg_e600.jpg")
                self.assertIsNotNone(media.detail_image)
                self.assertEqual((media.detail_image.width, media.detail_image.height), (600, 652))
                self.assertEqual(len(media.buy_steps), 2)
                self.assertEqual(
                    media.buy_url,
                    "https://go.smzdm.com/0123456789abcdef/ca_aa_fx_95_900000001_0_2477_105_0",
                )
                # Static extraction only: NEVER request/follow go.smzdm.com or any e-commerce URL.
                self.assertEqual([u for u in requests if "go.smzdm.com" in u], [])
                self.assertTrue(all(("www.smzdm.com/p/" in u) or ("y.zdmimg.com/" in u) for u in requests))
                # Unified budget downloads price/detail image first, then main product image.
                self.assertEqual(sum(1 for u in requests if "www.smzdm.com/p/" in u), 1)
                self.assertEqual(sum(1 for u in requests if "_e600" in u), 1)
                self.assertEqual(sum(1 for u in requests if "_a640" in u), 1)
                detail_idx = next(i for i, u in enumerate(requests) if "_e600" in u)
                main_idx = next(i for i, u in enumerate(requests) if "_a640" in u)
                self.assertLess(detail_idx, main_idx)
                # Cached image is reused on demand without another HTTP request.
                det = await f.download_image(media.detail_image_url)
                self.assertIsNotNone(det)
                self.assertEqual((det.width, det.height), (600, 652))
                self.assertEqual(sum(1 for u in requests if "_e600" in u), 1)
            finally:
                await f.aclose()

        asyncio.run(run())

    def test_media_fetcher_non_200_login_and_private_dns_no_retry(self):
        requests = {"n": 0}

        def handler_500(request):
            requests["n"] += 1
            return httpx.Response(500, text="err")

        async def run(handler, resolver=None):
            f = MediaFetcher(transport=httpx.MockTransport(handler), resolver=resolver or (lambda h: ["93.184.216.34"]), min_interval=0)
            try:
                return await f.fetch_for_card("https://www.smzdm.com/p/900000001/")
            finally:
                await f.aclose()

        self.assertIsNone(asyncio.run(run(handler_500)))
        self.assertEqual(requests["n"], 1)  # one request, no retry

        def handler_redirect(request):
            requests["n"] += 1
            return httpx.Response(302, headers={"Location": "http://127.0.0.1/secret"})

        requests["n"] = 0
        self.assertIsNone(asyncio.run(run(handler_redirect)))
        self.assertEqual(requests["n"], 1)

        def handler_login(request):
            requests["n"] += 1
            return httpx.Response(200, content="<html><body>请登录后查看</body></html>".encode("utf-8"), headers={"content-type": "text/html"})

        requests["n"] = 0
        self.assertIsNone(asyncio.run(run(handler_login)))
        self.assertEqual(requests["n"], 1)

        # private DNS for article host blocks before any request
        requests["n"] = 0
        self.assertIsNone(asyncio.run(run(handler_login, resolver=lambda h: ["10.1.2.3"])))
        self.assertEqual(requests["n"], 0)

    def test_image_type_size_and_dimension_checks(self):
        html = sample_smzdm_html().encode("utf-8")
        big = make_jpeg_bytes(640, 640) + b"0" * (3 * 1024 * 1024 + 10)
        png = make_png_bytes(100, 80)
        responses = {
            "https://www.smzdm.com/p/900000001/": httpx.Response(200, content=html, headers={"content-type": "text/html; charset=utf-8"}),
            "https://y.zdmimg.com/sample/cover.jpg_a640.jpg": httpx.Response(200, content=png, headers={"content-type": "image/png"}),
        }

        def handler(request):
            return responses.get(str(request.url), httpx.Response(404))

        async def run():
            f = MediaFetcher(transport=httpx.MockTransport(handler), resolver=lambda h: ["93.184.216.34"], min_interval=0)
            try:
                media = await f.fetch_for_card("https://www.smzdm.com/p/900000001/")
                self.assertIsNotNone(media)
                self.assertEqual(media.product_image.mime, "image/png")
                self.assertEqual((media.product_image.width, media.product_image.height), (100, 80))
                # wrong content-type for actual bytes rejected
                self.assertIsNone(await f.download_image("https://y.zdmimg.com/bad-svg.svg"))
                # >3MB rejected
                f2 = MediaFetcher(transport=httpx.MockTransport(lambda req: httpx.Response(200, content=big, headers={"content-type": "image/jpeg"})), min_interval=0)
                try:
                    self.assertIsNone(await f2.download_image("https://y.zdmimg.com/big.jpg"))
                finally:
                    await f2.aclose()
                # not an image
                f3 = MediaFetcher(transport=httpx.MockTransport(lambda req: httpx.Response(200, content=b"<html>not image</html>", headers={"content-type": "image/jpeg"})), min_interval=0)
                try:
                    self.assertIsNone(await f3.download_image("https://y.zdmimg.com/fake.jpg"))
                finally:
                    await f3.aclose()
            finally:
                await f.aclose()

        asyncio.run(run())
        self.assertEqual(detect_image_type(make_jpeg_bytes()), "image/jpeg")
        self.assertEqual(read_image_dimensions(make_jpeg_bytes(640, 640), "image/jpeg"), (640, 640))
        self.assertEqual(read_image_dimensions(png, "image/png"), (100, 80))
        self.assertEqual(detect_image_type(b"GIF89a"), None)


class CardRenderTests(unittest.TestCase):
    def _snapshot(self, **overrides):
        a, c, d = make_calc()
        snap = build_card_snapshot_data(
            card_id="428", event_id=428, chat_id=42, deal=d, analysis=a, calc=c, tier="hot",
            card_kind="deal", price_history_id=1, personal_compare=None, now=T0,
            source_media={
                "post_id": "900000001",
                "main_image_url": "https://y.zdmimg.com/cover.jpg_a640.jpg",
                "detail_image_url": "https://y.zdmimg.com/detail.jpg_e600.jpg",
                "buy_steps": ["领券立减20元", "拍3袋整单返5元猫超卡"],
            },
        )
        snap["source_url"] = "https://www.smzdm.com/p/900000001/"
        snap.update(overrides)
        return a, c, d, snap

    def test_compact_caption_limits_no_fake_history_or_local_empty_noise(self):
        a, c, d, snap = self._snapshot(region_text="全国可拍，示例省除外", region_warning=1)
        snap["how_to_buy"] = "先领券再下单"
        cap = render_card_caption(snap, how_open=False)
        vis = visible_text(cap)
        self.assertLessEqual(len(vis), 400)
        self.assertLessEqual(len(cap), 1024)
        self.assertTrue(tags_balanced(cap))
        self.assertIn("三全 猪肉水饺", vis)
        self.assertIn("天猫超市 · 500g × 3，共 3 斤", vis)
        self.assertEqual(cap.count("<blockquote>"), 1)
        self.assertIn("券后实付 ¥29.70", vis)
        self.assertIn("返猫超卡 ¥5.00", vis)
        self.assertIn("折合 ¥24.70（¥8.23/斤）", vis)
        self.assertIn("限区提醒：全国可拍，示例省除外", vis)
        self.assertNotIn("本地暂无历史报价", vis)
        self.assertNotIn("创近90天新低", vis)
        # expand: adds original buy steps and stays <=950 visible & <=1024 raw
        cap2 = render_card_caption(snap, how_open=True)
        vis2 = visible_text(cap2)
        self.assertIn("怎么买", vis2)
        self.assertIn("1. 领券立减20元", vis2)
        self.assertIn("2. 拍3袋整单返5元猫超卡", vis2)
        self.assertLessEqual(len(vis2), 950)
        self.assertLessEqual(len(cap2), 1024)
        self.assertTrue(tags_balanced(cap2))

    def test_huge_fields_steps_safely_truncated_with_marker_and_closed_tags(self):
        a, c, d, snap = self._snapshot(
            product_name="超长品名<&>" * 200,
            spec_summary="非常长的规格说明" * 100,
            region_text="仅限其他地区" * 50, region_warning=1,
            how_to_buy="很长很长的买法" * 200,
        )
        snap["buy_steps_json"] = json.dumps([f"步骤{i}：" + "很长的原文买法" * 60 for i in range(8)], ensure_ascii=False)
        cap = render_card_caption(snap, how_open=False)
        self.assertLessEqual(len(visible_text(cap)), 400)
        self.assertLessEqual(len(cap), 1024)
        self.assertTrue(tags_balanced(cap))
        self.assertNotIn("<script>", cap)
        cap2 = render_card_caption(snap, how_open=True)
        vis2 = visible_text(cap2)
        self.assertLessEqual(len(vis2), 950)
        self.assertLessEqual(len(cap2), 1024)
        self.assertTrue(tags_balanced(cap2))
        self.assertIn("…（完整步骤请点原文）", vis2)

    def test_markup_layouts_buttons_and_callback_lengths_equal_url_text(self):
        a, c, d, snap = self._snapshot()
        # Clean 2-row keyboard: no image/how toggle row; source-only row 1 + ledger row 2.
        mk = build_reply_markup(snap, how_open=False, layout="compact_3row", is_photo=True)
        rows = mk["inline_keyboard"]
        self.assertEqual(len(rows), 2)
        self.assertEqual(rows[0][0]["text"], "去值得买看原文 ↗")
        self.assertEqual(rows[0][0]["url"], "https://www.smzdm.com/p/900000001/")
        self.assertEqual(rows[0][0]["style"], "primary")
        self.assertEqual([b["text"] for b in rows[1]], ["🛒 我买了", "🚫 买不到", "❌ 算错了"])
        self.assertEqual([b["callback_data"] for b in rows[1]], ["buy:428", "no:428", "bad:428"])
        for row in rows:
            for btn in row:
                if "callback_data" in btn:
                    self.assertLessEqual(len(btn["callback_data"].encode("utf-8")), 64)
        # Legacy layout/media/how arguments do not resurrect the removed middle row.
        mk2 = build_reply_markup({**snap, "media_role": "price", "how_open": 1}, layout="minimal_2row", is_photo=True)
        self.assertEqual(len(mk2["inline_keyboard"]), 2)
        self.assertEqual([b["text"] for b in mk2["inline_keyboard"][1]], ["🛒 我买了", "🚫 买不到", "❌ 算错了"])
        mk3 = build_reply_markup(snap, how_open=False, layout="minimal_2row", is_photo=True)
        self.assertEqual(len(mk3["inline_keyboard"]), 2)
        # With a static direct buy link: row1 side-by-side [直达购买 ↗ primary] + [看原文 ↗].
        mk_direct = build_reply_markup({
            **snap,
            "buy_url": "https://go.smzdm.com/0123456789abcdef/ca_aa_fx_95_900000001_0_2477_105_0",
        }, is_photo=True)
        rows_direct = mk_direct["inline_keyboard"]
        self.assertEqual(len(rows_direct), 2)
        self.assertEqual([b["text"] for b in rows_direct[0]], ["直达购买 ↗", "看原文 ↗"])
        self.assertEqual(rows_direct[0][0]["url"], "https://go.smzdm.com/0123456789abcdef/ca_aa_fx_95_900000001_0_2477_105_0")
        self.assertEqual(rows_direct[0][0]["style"], "primary")
        self.assertEqual(rows_direct[0][1]["url"], "https://www.smzdm.com/p/900000001/")
        self.assertNotIn("style", rows_direct[0][1])
        self.assertEqual([b["text"] for b in rows_direct[1]], ["🛒 我买了", "🚫 买不到", "❌ 算错了"])
        # No buy_url but a non-SMZDM source URL: truthful full-width source button, primary.
        mk5 = build_reply_markup({**snap, "source_url": "https://new.xianbao.fun/haodan/1.html", "buy_url": None}, is_photo=True)
        self.assertEqual(len(mk5["inline_keyboard"]), 2)
        self.assertEqual(mk5["inline_keyboard"][0][0]["text"], "去线报看原文 ↗")
        self.assertEqual(mk5["inline_keyboard"][0][0]["style"], "primary")
        # Invalid/unsafe buy_url is silently ignored and never appears on a button.
        mk_bad = build_reply_markup({**snap, "buy_url": "http://go.smzdm.com/insecure"}, is_photo=True)
        self.assertEqual(mk_bad["inline_keyboard"][0][0]["text"], "去值得买看原文 ↗")
        for row in rows_direct + mk5["inline_keyboard"]:
            for btn in row:
                self.assertNotIn("img:", str(btn.get("callback_data", "")))
                self.assertNotIn("how:", str(btn.get("callback_data", "")))

    def test_personal_compare_rules_and_item_match_keys(self):
        tmp = self.make_tempdir_custom()
        db = str(tmp / "c.db")
        init_db(db)
        a, c, d = make_calc()  # eff 8.2333, total 3.0斤
        key = build_item_match_key(a, c, d)
        series_key = build_series_match_key(a, c, d)
        # item match key separation rules
        a2 = make_analysis(category="纸品-抽纸常规3层", brand="洁柔", series_or_product="粉Face抽纸", tissue_layers=3, tissue_size="M", unit_spec_value=100, unit_spec_unit="抽", packs_per_item=24, buy_quantity=1, final_cash_price=20, rebate_cash_value=0, rebate_scope="none")
        a3 = make_analysis(**{**a2.model_dump(), "tissue_layers": 4})
        a4 = make_analysis(**{**a2.model_dump(), "tissue_size": "L"})
        a5 = make_analysis(**{**a2.model_dump(), "packs_per_item": 12})
        dd = make_deal()
        c2 = compute_price(a2, title="洁柔 抽纸 100抽×24包 M码 3层 20元", summary="")
        c3 = compute_price(a3, title="洁柔 抽纸 100抽×24包 M码 4层 20元", summary="")
        c4 = compute_price(a4, title="洁柔 抽纸 100抽×24包 L码 3层 20元", summary="")
        c5 = compute_price(a5, title="洁柔 抽纸 100抽×12包 M码 3层 20元", summary="")
        self.assertNotEqual(build_item_match_key(a2, c2, dd), build_item_match_key(a3, c3, dd))
        self.assertNotEqual(build_item_match_key(a3, c3, dd), build_item_match_key(a4, c4, dd))
        self.assertNotEqual(build_item_match_key(a2, c2, dd), build_item_match_key(a5, c5, dd))
        a_g = make_analysis(category="进口-牙膏", brand="Elmex", series_or_product="牙膏", unit_spec_value=120, unit_spec_unit="g", is_genuine_import=True, import_origin_evidence="德国原装进口", final_cash_price=20, rebate_cash_value=0, rebate_scope="none")
        a_ml = make_analysis(**{**a_g.model_dump(), "unit_spec_unit": "ml"})
        tg = make_deal(title="Elmex 德国原装进口 牙膏 120g 20元", summary="")
        cg = compute_price(a_g, title=tg.title, summary="")
        cml = compute_price(a_ml, title="Elmex 德国原装进口 牙膏 120ml 20元", summary="")
        self.assertNotEqual(build_item_match_key(a_g, cg, tg), build_item_match_key(a_ml, cml, tg))
        # pork vs shrimp flavor separation even with generic series
        ap = make_analysis(series_or_product="水饺", category="面点-常规猪肉水饺馄饨")
        cp = compute_price(ap, title="三全 水饺 500g 29.9元", summary="")
        ash = make_analysis(series_or_product="水饺", category="面点-虾仁牛肉水饺馄饨")
        csh = compute_price(ash, title="三全 虾仁水饺 500g 29.9元", summary="")
        self.assertNotEqual(build_item_match_key(ap, cp, make_deal(title="三全 猪肉水饺 500g")), build_item_match_key(ash, csh, make_deal(title="三全 虾仁水饺 500g")))
        # no history -> None
        self.assertIsNone(build_personal_compare(db, a, c, now=T0 + 50 * 86400, deal=d))
        snap = build_card_snapshot_data(card_id="1", event_id=1, chat_id=42, deal=d, analysis=a, calc=c, tier="normal", price_history_id=1, personal_compare=None, now=T0)
        create_purchase_from_snapshot(db, snap, chat_id=42, now=T0 - 42 * 86400, overrides={"cash_total_cents": 3600, "effective_total_cents": 3600, "rebate_expected_cents": 0, "total_standard_units": 3.0})
        comp12 = build_personal_compare(db, a, c, now=T0, deal=d)
        self.assertEqual(comp12["type"], "exact")
        self.assertEqual(comp12["days_ago"], 42)
        self.assertTrue(comp12["is_personal_low"])
        self.assertIn("上次实买", comp12["display_line"])
        self.assertIn("少花 ¥", comp12["display_line"])
        # second purchase at 8元/斤 (24 total); current 8.2333 vs latest 8 / min 8 -> NOT personal low
        create_purchase_from_snapshot(db, snap, chat_id=43, now=T0 - 1 * 86400, overrides={"cash_total_cents": 2400, "effective_total_cents": 2400, "rebate_expected_cents": 0, "total_standard_units": 3.0})
        comp8 = build_personal_compare(db, a, c, now=T0, deal=d)
        self.assertEqual(comp8["days_ago"], 1)
        self.assertFalse(comp8["is_personal_low"])
        self.assertIn("贵了 ¥", comp8["display_line"])
        # latest 12 (36 total) while older min is 8 (24 total), current 10 (30 total) -> not personal low
        db2 = str(tmp / "c2.db")
        init_db(db2)
        snap2 = dict(snap)
        create_purchase_from_snapshot(db2, snap2, chat_id=42, now=T0 - 10 * 86400, overrides={"cash_total_cents": 2400, "effective_total_cents": 2400, "rebate_expected_cents": 0, "total_standard_units": 3.0})
        create_purchase_from_snapshot(db2, snap2, chat_id=43, now=T0 - 2 * 86400, overrides={"cash_total_cents": 3600, "effective_total_cents": 3600, "rebate_expected_cents": 0, "total_standard_units": 3.0})
        a10, c10, d10 = make_calc(final_cash_price=30.0, price_scope="order_total", rebate_scope="none", rebate_cash_value=0)
        comp10 = build_personal_compare(db2, a10, c10, now=T0, deal=d10)
        self.assertEqual(comp10["latest_unit_price"], 12.0)
        self.assertFalse(comp10["is_personal_low"])
        self.assertIn("少花 ¥6.00", comp10["display_line"])
        snap10 = build_card_snapshot_data(card_id="2", event_id=2, chat_id=42, deal=d10, analysis=a10, calc=c10, tier="normal", price_history_id=2, personal_compare=comp10, now=T0)
        cap10 = render_card_caption(snap10, how_open=False)
        self.assertIn("上次实买", cap10)
        self.assertNotIn("破个人实买史低", cap10)
        # series fallback: same series different spec
        db3 = str(tmp / "c3.db")
        init_db(db3)
        a_big = make_analysis(buy_quantity=1, unit_spec_value=1000, final_cash_price=79.0, price_scope="order_total", rebate_scope="none", rebate_cash_value=0)
        c_big = compute_price(a_big, title="三全 猪肉水饺 1kg 79元", summary="")
        self.assertNotEqual(build_item_match_key(a_big, c_big, d), key)
        self.assertTrue(build_item_match_key(a_big, c_big, d).startswith(series_key))
        snap_big = build_card_snapshot_data(card_id="3", event_id=3, chat_id=42, deal=make_deal(title="三全 猪肉水饺 1kg 79元"), analysis=a_big, calc=c_big, price_history_id=3, now=T0 - 5 * 86400)
        create_purchase_from_snapshot(db3, snap_big, chat_id=42, now=T0 - 5 * 86400)
        comp_series = build_personal_compare(db3, a, c, now=T0, deal=d)
        self.assertIsNotNone(comp_series)
        self.assertEqual(comp_series["type"], "series")
        self.assertIn("同系列上次参考", comp_series["display_line"])
        self.assertFalse(comp_series["is_personal_low"])

    def make_tempdir_custom(self) -> Path:
        path = Path(tempfile.mkdtemp(prefix="deal-monitor-p31-compare-"))
        self.addCleanup(shutil.rmtree, path, True)
        return path


class CallbackAndDeliveryTests(TempDirMixin, unittest.IsolatedAsyncioTestCase):
    async def _seed_card(self, db: str, *, card_id: str = "428", message_id: int = 500, is_photo: int = 1, **snap_overrides):
        a, c, d = make_calc()
        snap = build_card_snapshot_data(
            card_id=card_id, event_id=int(card_id), chat_id=42, deal=d, analysis=a, calc=c, tier="hot",
            card_kind="deal", price_history_id=1, now=T0,
            source_media={
                "post_id": "900000001",
                "main_image_url": "https://y.zdmimg.com/cover.jpg_a640.jpg",
                "detail_image_url": "https://y.zdmimg.com/detail.jpg_e600.jpg",
                "buy_steps": ["领券立减20元", "拍3袋返5元猫超卡"],
            },
        )
        snap["source_url"] = "https://www.smzdm.com/p/900000001/"
        snap.update(snap_overrides)
        # seed a dummy price_history row for price_history_id=1
        with connect(db) as conn:
            conn.execute(
                "INSERT OR IGNORE INTO price_history (id, source, category, brand, product_key, cash_unit_price, effective_unit_price, standard_unit_label, created_at, calc_version) VALUES (1,'xianbao_zdm','面点-常规猪肉水饺馄饨','三全','猪肉水饺',9.9,8.2333,'元/斤',?, 'p2.1-calc-1')",
                (T0,),
            )
        commit_event_outcome(
            db, event_id=int(card_id), decision=DECISION_ANALYZED, reason="push_queued:hot", now=T0,
            card_snapshot=snap,
            notification={"chat_id": 42, "html_text": "legacy", "reply_markup_json": None, "kind": "hot", "dedup_key": f"deal:{card_id}", "unit_price": 8.23, "card_id": card_id},
        )
        if message_id is not None:
            update_card_snapshot(db, card_id, message_id=message_id, chat_id=42, is_photo=is_photo, media_role="product", updated_at=T0)
        return snap

    async def test_removed_image_how_toggle_callbacks_are_ignored_and_markup_stays_two_rows(self):
        db = str(self.make_tempdir() / "cb.db")
        init_db(db)
        await self._seed_card(db)
        tg = RecordingTelegram(db)
        try:
            await tg.bot._handle_update({"callback_query": {"id": "c1", "from": {"id": 42}, "message": {"chat": {"id": 42}, "message_id": 500}, "data": "how:428:o"}})
            await tg.bot._handle_update({"callback_query": {"id": "c2", "from": {"id": 42}, "message": {"chat": {"id": 42}, "message_id": 500}, "data": "img:428:d"}})
            answers = tg.calls_for("answerCallbackQuery")
            self.assertEqual(len(answers), 2)
            self.assertEqual({c["json"]["text"] for c in answers}, {"未知操作"})
            self.assertEqual(tg.calls_for("editMessageCaption"), [])
            self.assertEqual(tg.calls_for("editMessageMedia"), [])
            snap = get_card_snapshot(db, "428")
            self.assertEqual(snap["media_role"], "product")
            self.assertEqual(snap["message_id"], 500)
            markup = build_reply_markup(snap, is_photo=True)
            self.assertEqual(len(markup["inline_keyboard"]), 2)
            self.assertNotIn("img:", json.dumps(markup, ensure_ascii=False))
            self.assertNotIn("how:", json.dumps(markup, ensure_ascii=False))
        finally:
            await tg.close()

    async def test_delivery_falls_back_to_product_image_or_text_when_detail_unavailable(self):
        db = str(self.make_tempdir() / "cb2.db")
        init_db(db)
        await self._seed_card(db)

        class FallbackFetcher:
            def __init__(self):
                self.calls = []
            def get_cached_image(self, url):
                return None
            async def download_image(self, url, **kwargs):
                self.calls.append(url)
                if "detail" in url:
                    return None
                return DownloadedImage(content=make_jpeg_bytes(640, 640), mime="image/jpeg", width=640, height=640, url=url)

        class Sender:
            def __init__(self):
                self.photo_calls = []
                self.text_calls = []
                self.last_message_id = None
            async def send_photo_card(self, caption, **kwargs):
                self.photo_calls.append({"caption": caption, **kwargs})
                return {"status": "ok", "message_id": 900, "file_id": "file_fallback_product"}
            async def send_message_result(self, text, **kwargs):
                self.text_calls.append({"text": text, **kwargs})
                self.last_message_id = 901
                return True, 901

        fetcher = FallbackFetcher()
        sender = Sender()
        service = CardDeliveryService(db, sender, media_fetcher=fetcher, enable_photo_cards=True)
        self.assertTrue(await service.deliver({"card_id": "428", "chat_id": 42}))
        # Detail image tried first, then product fallback succeeds.
        self.assertEqual(fetcher.calls, ["https://y.zdmimg.com/detail.jpg_e600.jpg", "https://y.zdmimg.com/cover.jpg_a640.jpg"])
        self.assertEqual(len(sender.photo_calls), 1)
        self.assertEqual(sender.text_calls, [])
        row = get_card_snapshot(db, "428")
        self.assertEqual(row["is_photo"], 1)
        self.assertEqual(row["media_role"], "product")
        self.assertEqual(row["how_open"], 1)
        self.assertEqual(get_media_cache(db, "smzdm", "900000001", "product")["telegram_file_id"], "file_fallback_product")
        self.assertIn("1. 领券立减20元", visible_text(sender.photo_calls[0]["caption"]))

        # No image at all -> text card, still default-expanded steps + 2-row markup.
        db2 = str(self.make_tempdir() / "cb2b.db")
        init_db(db2)
        await self._seed_card(db2, message_id=None, is_photo=0, detail_image_url=None, main_image_url=None)
        sender2 = Sender()
        service2 = CardDeliveryService(db2, sender2, media_fetcher=None, enable_photo_cards=True)
        self.assertTrue(await service2.deliver({"card_id": "428", "chat_id": 42}))
        self.assertEqual(sender2.photo_calls, [])
        self.assertEqual(len(sender2.text_calls), 1)
        plain_text = sender2.text_calls[0]["text"]
        self.assertIn("怎么买", plain_text)
        self.assertIn("1. 领券立减20元", plain_text)
        self.assertNotIn("<b>", plain_text)
        self.assertEqual(len(sender2.text_calls[0]["reply_markup"]["inline_keyboard"]), 2)
        self.assertEqual(get_card_snapshot(db2, "428")["how_open"], 1)

    async def test_delivery_prefers_price_detail_image_and_caches_price_file_id(self):
        db = str(self.make_tempdir() / "cb3.db")
        init_db(db)
        await self._seed_card(db)

        class GoodFetcher:
            def __init__(self):
                self.calls = []
            def get_cached_image(self, url):
                return None
            async def download_image(self, url, **kwargs):
                self.calls.append(url)
                return DownloadedImage(content=make_jpeg_bytes(600, 652), mime="image/jpeg", width=600, height=652, url=url)

        class Sender:
            def __init__(self):
                self.photo_calls = []
                self.text_calls = []
                self.last_message_id = None
            async def send_photo_card(self, caption, **kwargs):
                self.photo_calls.append({"caption": caption, **kwargs})
                return {"status": "ok", "message_id": 900, "file_id": "file_price_uploaded"}
            async def send_message_result(self, text, **kwargs):
                self.text_calls.append({"text": text, **kwargs})
                self.last_message_id = 901
                return True, 901

        fetcher = GoodFetcher()
        sender = Sender()
        service = CardDeliveryService(db, sender, media_fetcher=fetcher, enable_photo_cards=True)
        self.assertTrue(await service.deliver({"card_id": "428", "chat_id": 42}))
        self.assertEqual(fetcher.calls, ["https://y.zdmimg.com/detail.jpg_e600.jpg"])
        self.assertEqual(len(sender.photo_calls), 1)
        self.assertEqual(sender.text_calls, [])
        self.assertEqual(sender.photo_calls[0]["mime"], "image/jpeg")
        caption = sender.photo_calls[0]["caption"]
        self.assertIn("怎么买", visible_text(caption))
        self.assertIn("1. 领券立减20元", visible_text(caption))
        self.assertLessEqual(len(visible_text(caption)), 950)
        self.assertLessEqual(len(caption), 1024)
        self.assertTrue(tags_balanced(caption))
        markup = sender.photo_calls[0]["reply_markup"]
        self.assertEqual(len(markup["inline_keyboard"]), 2)
        self.assertEqual([b["text"] for b in markup["inline_keyboard"][1]], ["🛒 我买了", "🚫 买不到", "❌ 算错了"])
        cache = get_media_cache(db, "smzdm", "900000001", "price")
        self.assertIsNotNone(cache)
        self.assertEqual(cache["telegram_file_id"], "file_price_uploaded")
        self.assertIsNone(get_media_cache(db, "smzdm", "900000001", "product"))
        row = get_card_snapshot(db, "428")
        self.assertEqual(row["media_role"], "price")
        self.assertEqual(row["how_open"], 1)
        self.assertEqual(row["is_photo"], 1)
        self.assertEqual(row["message_id"], 900)

    async def test_callback_auth_and_photo_delivery_fallback_behavior(self):
        db = str(self.make_tempdir() / "cb4.db")
        init_db(db)
        await self._seed_card(db)
        tg = RecordingTelegram(db)
        try:
            # unauthorized from.id or wrong chat -> ignored completely, no answer
            await tg.bot._handle_update({"callback_query": {"id": "x1", "from": {"id": 999}, "message": {"chat": {"id": 999}, "message_id": 500}, "data": "how:428:o"}})
            await tg.bot._handle_update({"callback_query": {"id": "x2", "from": {"id": 42}, "message": {"chat": {"id": 999}, "message_id": 500}, "data": "how:428:o"}})
            await tg.bot._handle_update({"callback_query": {"id": "x3", "from": {"id": 999}, "message": {"chat": {"id": 42}, "message_id": 500}, "data": "how:428:o"}})
            self.assertEqual(tg.calls, [])
            # invalid/expired card friendly toast (ledger callback path still active)
            await tg.bot._handle_update({"callback_query": {"id": "x4", "from": {"id": 42}, "message": {"chat": {"id": 42}, "message_id": 500}, "data": "buy:99999"}})
            self.assertIn("过期", tg.last("answerCallbackQuery")["json"]["text"])
        finally:
            await tg.close()
        # Delivery: photo success updates snapshot & caches file_id
        db2 = str(self.make_tempdir() / "deliver.db")
        init_db(db2)
        snap = await self._seed_card(db2, message_id=None, is_photo=0)
        # fake sender capable of photo/text
        class Sender:
            def __init__(self, photo_result=None):
                self.photo_calls = []
                self.text_calls = []
                self.last_message_id = None
                self.photo_result = photo_result
            async def send_photo_card(self, caption, **kwargs):
                self.photo_calls.append({"caption": caption, **kwargs})
                return self.photo_result or {"status": "ok", "message_id": 900, "file_id": "file_p1"}
            async def send_message_result(self, text, **kwargs):
                self.text_calls.append({"text": text, **kwargs})
                self.last_message_id = 901
                return True, 901
        class FakeFetcher:
            def get_cached_image(self, url):
                return DownloadedImage(content=make_jpeg_bytes(640, 640), mime="image/jpeg", width=640, height=640, url=url)
            async def download_image(self, url, **kw):
                return self.get_cached_image(url)
        sender = Sender()
        service = CardDeliveryService(db2, sender, media_fetcher=FakeFetcher(), enable_photo_cards=True, layout="compact_3row")
        item = {"card_id": "428", "chat_id": 42, "html_text": "legacy", "reply_markup_json": None}
        self.assertTrue(await service.deliver(item))
        self.assertEqual(len(sender.photo_calls), 1)
        self.assertEqual(sender.text_calls, [])
        self.assertEqual(sender.photo_calls[0]["mime"], "image/jpeg")
        row = get_card_snapshot(db2, "428")
        self.assertEqual(row["is_photo"], 1)
        self.assertEqual(row["message_id"], 900)
        self.assertEqual(row["media_role"], "price")
        self.assertEqual(row["how_open"], 1)
        cache = get_media_cache(db2, "smzdm", "900000001", "price")
        self.assertEqual(cache["telegram_file_id"], "file_p1")
        # explicit rejection -> one compact text fallback, no duplicate photo/text
        db3 = str(self.make_tempdir() / "deliver2.db")
        init_db(db3)
        await self._seed_card(db3, message_id=None, is_photo=0)
        rej_sender = Sender(photo_result={"status": "rejected", "status_code": 400, "description": "PHOTO_INVALID"})
        service2 = CardDeliveryService(db3, rej_sender, media_fetcher=FakeFetcher(), enable_photo_cards=True)
        self.assertTrue(await service2.deliver(item))
        self.assertEqual(len(rej_sender.photo_calls), 1)
        self.assertEqual(len(rej_sender.text_calls), 1)
        self.assertNotIn("<b>", rej_sender.text_calls[0]["text"])
        self.assertEqual(get_card_snapshot(db3, "428")["is_photo"], 0)
        # ambiguous error -> retry (False) and no fallback text
        db4 = str(self.make_tempdir() / "deliver3.db")
        init_db(db4)
        await self._seed_card(db4, message_id=None, is_photo=0)
        err_sender = Sender(photo_result={"status": "error", "status_code": 0})
        service3 = CardDeliveryService(db4, err_sender, media_fetcher=FakeFetcher(), enable_photo_cards=True)
        self.assertFalse(await service3.deliver(item))
        self.assertEqual(err_sender.text_calls, [])
        # ENABLE_PHOTO_CARDS=false -> text-only card, no send_photo_card attempt
        db5 = str(self.make_tempdir() / "deliver4.db")
        init_db(db5)
        await self._seed_card(db5, message_id=None, is_photo=0)
        text_sender = Sender()
        service4 = CardDeliveryService(db5, text_sender, media_fetcher=FakeFetcher(), enable_photo_cards=False)
        self.assertTrue(await service4.deliver(item))
        self.assertEqual(text_sender.photo_calls, [])
        self.assertEqual(len(text_sender.text_calls), 1)
        self.assertIn("三全 猪肉水饺", text_sender.text_calls[0]["text"])


class PurchaseFeedbackSessionTests(TempDirMixin, unittest.IsolatedAsyncioTestCase):
    async def _seed(self, db: str, *, card_id: str = "428", price_id: int = 1, price: float = 29.70, rebate: float = 5.0, **snap_over):
        a = make_analysis(price_scope="order_total", final_cash_price=price, rebate_cash_value=rebate, rebate_scope="order_total" if rebate else "none")
        d = make_deal()
        c = compute_price(a, title=d.title, summary=d.summary)
        with connect(db) as conn:
            conn.execute(
                "INSERT OR REPLACE INTO price_history (id, source, category, brand, product_key, cash_unit_price, effective_unit_price, standard_unit_label, total_standard_units, cash_total_price, effective_total_price, cash_total_cents, rebate_cents, effective_total_cents, created_at, calc_version) VALUES (?, 'xianbao_zdm', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'p2.1-calc-1')",
                (price_id, c.category, c.brand, c.product_key, c.cash_unit_price, c.effective_unit_price, c.standard_unit_label, c.total_standard_units, c.cash_total, c.effective_total, c.cash_total_cents, c.rebate_cents, c.effective_total_cents, T0),
            )
        snap = build_card_snapshot_data(card_id=card_id, event_id=int(card_id), chat_id=42, deal=d, analysis=a, calc=c, tier="hot", card_kind="deal", price_history_id=price_id, now=T0)
        snap.update(snap_over)
        commit_event_outcome(
            db, event_id=int(card_id), decision=DECISION_ANALYZED, reason="push_queued:hot", now=T0,
            card_snapshot=snap,
            notification={"chat_id": 42, "html_text": "legacy", "reply_markup_json": None, "kind": "hot", "dedup_key": f"deal:{card_id}", "unit_price": c.effective_unit_price, "card_id": card_id},
        )
        update_card_snapshot(db, card_id, message_id=500, chat_id=42, is_photo=1, updated_at=T0)
        return snap, a, c, d

    async def test_buy_idempotent_feedback_keeps_ledger_and_wrong_calc_soft_deletes_only_its_row(self):
        db = str(self.make_tempdir() / "p31.db")
        init_db(db)
        await self._seed(db, card_id="428", price_id=1, price=29.7, rebate=5)
        tg = RecordingTelegram(db)
        try:
            await tg.bot._handle_update({"callback_query": {"id": "b1", "from": {"id": 42}, "message": {"chat": {"id": 42}, "message_id": 500}, "data": "buy:428"}})
            purchases = list_purchases(db, include_deleted=True)
            self.assertEqual(len(purchases), 1)
            p = purchases[0]
            self.assertEqual(p["card_id"], "428")
            self.assertEqual(p["chat_id"], 42)
            self.assertEqual(p["cash_total_cents"], 2970)
            self.assertEqual(p["rebate_expected_cents"], 500)
            self.assertEqual(p["effective_total_cents"], 2470)
            self.assertAlmostEqual(p["total_standard_units"], 3.0)
            self.assertEqual(p["standard_unit_label"], "元/斤")
            self.assertAlmostEqual(p["cash_unit_price"], 9.9)
            self.assertIn("已记入个人实买账本", tg.last("sendMessage")["json"]["text"])
            confirm_markup = tg.last("sendMessage")["json"]["reply_markup"]
            self.assertEqual(len(confirm_markup["inline_keyboard"]), 2)
            self.assertEqual([b["text"] for b in confirm_markup["inline_keyboard"][0]], ["🔇 静音同款30天", "🔇 静音同款15天", "不静音"])
            self.assertEqual([b["text"] for b in confirm_markup["inline_keyboard"][1]], ["✏️ 改实付价", "✏️ 改数量", "↩️ 撤销"])
            self.assertEqual(len(tg.calls_for("answerCallbackQuery")), 1)
            # repeated click: no duplicate purchase, answer toast 这条已记过账 + panel with edit/undo
            await tg.bot._handle_update({"callback_query": {"id": "b2", "from": {"id": 42}, "message": {"chat": {"id": 42}, "message_id": 500}, "data": "buy:428"}})
            self.assertEqual(len(list_purchases(db, include_deleted=True)), 1)
            self.assertEqual(tg.last("answerCallbackQuery")["json"]["text"], "这条已记过账")
            self.assertIn("这条已记过账", tg.last("sendMessage")["json"]["text"])
            # ledger/cooldown untouched by repeat (no deal alert_dedup rows were created by buy clicks)
            with connect(db) as conn:
                # repeated buy clicks must not create/modify delivery cooldown rows or ledger stats
                self.assertEqual(conn.execute("SELECT COUNT(*) FROM alert_dedup WHERE dedup_key LIKE 'deal:%'").fetchone()[0], 0)
                self.assertEqual(conn.execute("SELECT is_deleted FROM price_history WHERE id=1").fetchone()[0], 0)
            await tg.bot._handle_update({"callback_query": {"id": "no1", "from": {"id": 42}, "message": {"chat": {"id": 42}, "message_id": 500}, "data": "no:428"}})
            await tg.bot._handle_update({"callback_query": {"id": "no2", "from": {"id": 42}, "message": {"chat": {"id": 42}, "message_id": 500}, "data": "no:428"}})
            with connect(db) as conn:
                self.assertEqual(conn.execute("SELECT is_deleted FROM price_history WHERE id=1").fetchone()[0], 0)
            fb = list_deal_feedback(db, "428")
            self.assertEqual(sum(1 for x in fb if x["feedback_type"] == "unavailable"), 1)
            # wrong_calc soft deletes ONLY this card's linked price_history row
            await tg.bot._handle_update({"callback_query": {"id": "bad1", "from": {"id": 42}, "message": {"chat": {"id": 42}, "message_id": 500}, "data": "bad:428"}})
            await tg.bot._handle_update({"callback_query": {"id": "bad2", "from": {"id": 42}, "message": {"chat": {"id": 42}, "message_id": 500}, "data": "bad:428"}})
            with connect(db) as conn:
                self.assertEqual(conn.execute("SELECT is_deleted FROM price_history WHERE id=1").fetchone()[0], 1)
            fb = list_deal_feedback(db, "428")
            self.assertEqual(sum(1 for x in fb if x["feedback_type"] == "wrong_calc"), 1)
            self.assertIn("算错", tg.last("answerCallbackQuery")["json"]["text"])
        finally:
            await tg.close()

    async def test_wrong_calc_falls_back_to_next_lowest_same_day(self):
        db = str(self.make_tempdir() / "fallback.db")
        init_db(db)
        await self._seed(db, card_id="501", price_id=1, price=29.7, rebate=5)  # eff 8.233
        # second lower-price quote same day linked to another card
        a2 = make_analysis(price_scope="order_total", final_cash_price=25.7, rebate_cash_value=5, rebate_scope="order_total")
        d = make_deal()
        c2 = compute_price(a2, title=d.title, summary=d.summary)  # eff 6.9
        with connect(db) as conn:
            conn.execute(
                "INSERT INTO price_history (id, source, category, brand, product_key, cash_unit_price, effective_unit_price, standard_unit_label, total_standard_units, created_at, calc_version) VALUES (2,'xianbao_zdm',?,?,?,?,?,?,?,?, 'p2.1-calc-1')",
                (c2.category, c2.brand, c2.product_key, c2.cash_unit_price, c2.effective_unit_price, c2.standard_unit_label, c2.total_standard_units, T0),
            )
        snap2 = build_card_snapshot_data(card_id="502", event_id=502, chat_id=42, deal=d, analysis=a2, calc=c2, tier="hot", price_history_id=2, now=T0)
        commit_event_outcome(db, event_id=502, decision=DECISION_ANALYZED, reason="push", now=T0, card_snapshot=snap2,
                             notification={"chat_id": 42, "html_text": "x", "reply_markup_json": None, "kind": "hot", "dedup_key": "deal:502", "unit_price": 6.9, "card_id": "502"})
        update_card_snapshot(db, "502", message_id=600, chat_id=42, is_photo=1, updated_at=T0)
        tg = RecordingTelegram(db)
        try:
            # before: next-day local stats sees daily min 6.9
            day_start, _ = beijing_day_bounds(T0)
            a_any, c_any, _ = make_calc()
            stats_before = query_local_stats(db, calc=c_any, now=day_start + 86400 + 100)
            self.assertEqual(stats_before.days, 1)
            self.assertAlmostEqual(stats_before.min_unit, 6.9)
            # wrong_calc on card 502 deletes only row 2; row 1 stays; daily min falls back to 8.2333
            await tg.bot._handle_update({"callback_query": {"id": "w1", "from": {"id": 42}, "message": {"chat": {"id": 42}, "message_id": 600}, "data": "bad:502"}})
            with connect(db) as conn:
                self.assertEqual(conn.execute("SELECT is_deleted FROM price_history WHERE id=1").fetchone()[0], 0)
                self.assertEqual(conn.execute("SELECT is_deleted FROM price_history WHERE id=2").fetchone()[0], 1)
            stats_after = query_local_stats(db, calc=c_any, now=day_start + 86400 + 100)
            self.assertEqual(stats_after.days, 1)
            self.assertAlmostEqual(stats_after.min_unit, 8.2333, places=3)
        finally:
            await tg.close()

    def test_purchase_persistence_edit_session_restart_expiry_and_commands_priority(self):
        db = str(self.make_tempdir() / "sessions.db")
        init_db(db)
        # seed via async helper pieces (sync copy)
        a = make_analysis(price_scope="order_total", final_cash_price=29.7, rebate_cash_value=5)
        d = make_deal()
        c = compute_price(a, title=d.title, summary=d.summary)
        with connect(db) as conn:
            conn.execute("INSERT INTO price_history (id, source, category, brand, product_key, cash_unit_price, effective_unit_price, standard_unit_label, created_at) VALUES (1,'xianbao_zdm',?,?,?,?,?,?,?)",
                         (c.category, c.brand, c.product_key, c.cash_unit_price, c.effective_unit_price, c.standard_unit_label, T0))
        snap = build_card_snapshot_data(card_id="428", event_id=428, chat_id=42, deal=d, analysis=a, calc=c, tier="hot", price_history_id=1, now=T0)
        commit_event_outcome(db, event_id=428, decision=DECISION_ANALYZED, reason="push", now=T0, card_snapshot=snap,
                             notification={"chat_id": 42, "html_text": "x", "reply_markup_json": None, "kind": "hot", "dedup_key": "deal:428", "unit_price": 8.23, "card_id": "428"})
        update_card_snapshot(db, "428", message_id=500, chat_id=42, is_photo=1, updated_at=T0)

        async def scenario():
            tg = RecordingTelegram(db, message_id_start=700)
            tg2 = None
            try:
                await tg.bot._handle_update({"callback_query": {"id": "b1", "from": {"id": 42}, "message": {"chat": {"id": 42}, "message_id": 500}, "data": "buy:428"}})
                pid = list_purchases(db)[0]["id"]
                # session prompt message id captured from sendMessage response (701)
                await tg.bot._handle_update({"callback_query": {"id": "e1", "from": {"id": 42}, "message": {"chat": {"id": 42}, "message_id": 500}, "data": f"pe:{pid}:p"}})
                prompt = tg.last("sendMessage")["json"]["text"]
                self.assertIn("新的实付总价数字", prompt)
                session = get_active_bot_session(db, 42, int(time.time()))
                self.assertIsNotNone(session)
                self.assertEqual(session["field"], "price")
                prompt_id = session["prompt_message_id"]
                self.assertIsInstance(prompt_id, int)
                # commands must NOT be swallowed while session active
                await tg.bot._handle_update({"message": {"chat": {"id": 42}, "from": {"id": 42}, "text": "状态"}})
                self.assertEqual(get_purchase(db, pid)["cash_total_cents"], 2970)
                self.assertIn("deal-monitor 运行状态", tg.last("sendMessage")["json"]["text"])
                # normal chat while session active ignored (no edit)
                await tg.bot._handle_update({"message": {"chat": {"id": 42}, "from": {"id": 42}, "text": "hello"}})
                self.assertEqual(get_purchase(db, pid)["cash_total_cents"], 2970)
                # invalid number reply keeps session, no edit
                await tg.bot._handle_update({"message": {"chat": {"id": 42}, "from": {"id": 42}, "text": "0", "reply_to_message": {"message_id": prompt_id}}})
                self.assertEqual(get_purchase(db, pid)["cash_total_cents"], 2970)
                self.assertIn("金额不合法", tg.last("sendMessage")["json"]["text"])
                # valid reply to prompt updates price & recomputes effective unit
                await tg.bot._handle_update({"message": {"chat": {"id": 42}, "from": {"id": 42}, "text": "72.5", "reply_to_message": {"message_id": prompt_id}}})
                p = get_purchase(db, pid)
                self.assertEqual(p["cash_total_cents"], 7250)
                self.assertAlmostEqual(p["effective_total_cents"], 6750)
                self.assertAlmostEqual(p["cash_unit_price"], 7250 / 100 / 3)
                self.assertAlmostEqual(p["effective_unit_price"], 6750 / 100 / 3)
                self.assertEqual(p["version"], 2)
                self.assertIsNone(get_active_bot_session(db, 42, int(time.time())))
                self.assertIn("已更新实付价", tg.last("sendMessage")["json"]["text"])
                # persists across a fresh bot instance ("container restart"): quantity edit pure number without reply
                tg2 = RecordingTelegram(db, message_id_start=900)
                await tg2.bot._handle_update({"callback_query": {"id": "e2", "from": {"id": 42}, "message": {"chat": {"id": 42}, "message_id": 500}, "data": f"pe:{pid}:q"}})
                self.assertIn("新的购买数量", tg2.last("sendMessage")["json"]["text"])
                # pure positive number within 5 min (no reply) triggers quantity edit
                await tg2.bot._handle_update({"message": {"chat": {"id": 42}, "from": {"id": 42}, "text": "2"}})
                p2 = get_purchase(db, pid)
                self.assertEqual(p2["buy_quantity"], 2)
                self.assertAlmostEqual(p2["total_standard_units"], 2.0)
                self.assertAlmostEqual(p2["effective_unit_price"], 6750 / 100 / 2)
                msg = tg2.last("sendMessage")["json"]["text"]
                self.assertIn("已更新数量", msg)
                self.assertIn("返利", msg)  # rebate warning when order had rebate
                self.assertIn("确认", msg)
                self.assertIsNone(get_active_bot_session(db, 42, int(time.time())))
                # expired session does not edit even with pure number
                await tg2.bot._handle_update({"callback_query": {"id": "e3", "from": {"id": 42}, "message": {"chat": {"id": 42}, "message_id": 500}, "data": f"pe:{pid}:p"}})
                with connect(db) as conn:
                    conn.execute("UPDATE bot_sessions SET expires_at = ?", (int(time.time()) - 10,))
                before_cash = get_purchase(db, pid)["cash_total_cents"]
                await tg2.bot._handle_update({"message": {"chat": {"id": 42}, "from": {"id": 42}, "text": "88.8"}})
                self.assertEqual(get_purchase(db, pid)["cash_total_cents"], before_cash)
                # undo soft deletes
                await tg2.bot._handle_update({"callback_query": {"id": "u1", "from": {"id": 42}, "message": {"chat": {"id": 42}, "message_id": 500}, "data": f"pu:{pid}"}})
                self.assertEqual(get_purchase(db, pid)["is_deleted"], 1)
                self.assertEqual(list_purchases(db, include_deleted=False), [])
                self.assertIn("已撤销", tg2.last("answerCallbackQuery")["json"]["text"])
                # editing an undone purchase rejected
                await tg2.bot._handle_update({"callback_query": {"id": "e4", "from": {"id": 42}, "message": {"chat": {"id": 42}, "message_id": 500}, "data": f"pe:{pid}:p"}})
                self.assertIn("不存在或已撤销", tg2.last("answerCallbackQuery")["json"]["text"])
            finally:
                await tg.close()
                if tg2 is not None:
                    await tg2.close()

        asyncio.run(scenario())

    def test_manual_entry_for_partial_card(self):
        db = str(self.make_tempdir() / "manual.db")
        init_db(db)
        a = make_analysis(price_scope="per_item", final_cash_price=9.9, buy_quantity=None, rebate_scope="none", rebate_cash_value=0)
        d = make_deal()
        c = compute_price(a, title=d.title, summary=d.summary)
        self.assertTrue(c.ok)
        self.assertFalse(c.order_total_known)
        self.assertFalse(c.ledger_eligible)
        snap = build_card_snapshot_data(card_id="700", event_id=700, chat_id=42, deal=d, analysis=a, calc=c, tier="normal", card_kind="price_reference", price_history_id=None, now=T0)
        commit_event_outcome(db, event_id=700, decision=DECISION_ANALYZED, reason="display_only", now=T0, card_snapshot=snap,
                             notification={"chat_id": 42, "html_text": "x", "reply_markup_json": None, "kind": "price_reference", "dedup_key": "ref:700", "unit_price": None, "card_id": "700"})
        update_card_snapshot(db, "700", message_id=500, chat_id=42, is_photo=0, updated_at=T0)

        async def scenario():
            tg = RecordingTelegram(db, message_id_start=710)
            try:
                # partial card: no one-click; prompts total price + qty
                await tg.bot._handle_update({"callback_query": {"id": "m1", "from": {"id": 42}, "message": {"chat": {"id": 42}, "message_id": 500}, "data": "buy:700"}})
                prompt = tg.last("sendMessage")["json"]["text"]
                self.assertIn("实付总价 数量", prompt)
                self.assertEqual(list_purchases(db, include_deleted=True), [])
                sid = get_active_bot_session(db, 42, int(time.time()))
                self.assertEqual(sid["field"], "manual")
                pid_msg = sid["prompt_message_id"]
                # bad format reply
                await tg.bot._handle_update({"message": {"chat": {"id": 42}, "from": {"id": 42}, "text": "abc", "reply_to_message": {"message_id": pid_msg}}})
                self.assertEqual(list_purchases(db, include_deleted=True), [])
                # valid total & qty reply
                await tg.bot._handle_update({"message": {"chat": {"id": 42}, "from": {"id": 42}, "text": "29.9 3", "reply_to_message": {"message_id": pid_msg}}})
                ps = list_purchases(db, include_deleted=True)
                self.assertEqual(len(ps), 1)
                p = ps[0]
                self.assertEqual(p["cash_total_cents"], 2990)
                self.assertEqual(p["buy_quantity"], 3)
                self.assertAlmostEqual(p["total_standard_units"], 3.0)
                self.assertAlmostEqual(p["cash_unit_price"], 29.9 / 3)
                self.assertEqual(p["card_id"], "700")
                self.assertIsNone(get_active_bot_session(db, 42, int(time.time())))
                self.assertIn("已记入个人实买账本", tg.last("sendMessage")["json"]["text"])
            finally:
                await tg.close()

        asyncio.run(scenario())


class CategoryMuteAndPipelineTests(TempDirMixin, unittest.IsolatedAsyncioTestCase):
    def _settings(self, tmp: Path, **overrides) -> Settings:
        data = dict(
            dry_run=False, webhook_token="tok", db_path=str(tmp / "p.db"), log_dir=str(tmp / "logs"),
            rules_path=str(RULES_EXAMPLE), tg_bot_token="", tg_allowed_chat_id=42, tg_proxy="",
            deepseek_api_key="", deepseek_model="deepseek-chat", daily_llm_cap=600,
            enable_photo_cards=True, card_action_layout="compact_3row",
        )
        data.update(overrides)
        return Settings(**data)

    async def _live_outcome(self, db: str, analysis: LLMAnalysis, deal, now: int = T0):
        return await evaluate_analysis(
            db_path=db, deal=deal, analysis=analysis, now=now, dry_run=False, chat_id=42, xianbao_client=None,
        )

    async def test_item_mute_suppresses_only_same_item_and_expires(self):
        db = str(self.make_tempdir() / "mute.db")
        init_db(db)
        # build a hot baseline history so normal notification would trigger
        day_start, _ = beijing_day_bounds(T0)
        a_base, c_base, d = make_calc(price_scope="order_total", final_cash_price=29.9, buy_quantity=1, rebate_scope="none", rebate_cash_value=0)  # eff 29.9/jin
        for i in range(1, 4):
            with connect(db) as conn:
                pass
            # append via benchmark helper
            from app.benchmark import append_price_history
            append_price_history(db, calc=c_base, analysis=a_base, deal=d, now=day_start - i * 86400 + 3600)
        # cheaper quote triggers hot/normal
        a_cur, c_cur, d_cur = make_calc(price_scope="order_total", final_cash_price=25.0, buy_quantity=1, rebate_scope="none", rebate_cash_value=0)  # eff 25 < prior 29.9
        out = await self._live_outcome(db, a_cur, d_cur, now=day_start + 3600)
        self.assertIsNotNone(out.notification)
        self.assertIsNotNone(out.item_match_key)
        self.assertIsNone(out.personal_compare)  # no personal history yet -> compare line omitted entirely
        self.assertGreater(out.price_history_id, 0)
        self.assertIsNotNone(out.notification.snapshot_data)
        self.assertEqual(out.notification.snapshot_data["can_oneclick_buy"], 1)
        self.assertNotIn("本地暂无历史报价", render_card_caption(out.notification.snapshot_data, how_open=False))
        # add exact item mute 30 days
        set_item_mute(db, out.item_match_key, "三全 猪肉水饺", day_start + 3600 + 30 * 86400, day_start + 3600)
        out2 = await self._live_outcome(db, a_cur, d_cur, now=day_start + 7200)
        self.assertIsNone(out2.notification)
        self.assertIn("item_muted", out2.reason)
        self.assertFalse(is_item_muted(db, out.item_match_key, day_start + 3600 + 30 * 86400 + 1))
        # different product in same category is NOT affected
        a_shrimp = make_analysis(final_cash_price=9.9, buy_quantity=3, rebate_scope="order_total", rebate_cash_value=5, category="面点-虾仁牛肉水饺馄饨", series_or_product="虾仁水饺")
        d_shrimp = make_deal(title="三全 虾仁水饺 500g 拍3袋 每袋9.9元", summary="整单返5元猫超卡")
        # use same-day history? local stats completed days none for shrimp -> cold no history_low -> no push; add history for shrimp
        out_sh = await evaluate_analysis(db_path=db, deal=d_shrimp, analysis=a_shrimp, now=day_start + 7200, dry_run=True, chat_id=42)
        self.assertNotEqual(out_sh.item_match_key, out.item_match_key)
        # expired item mute -> allow again
        out3 = await self._live_outcome(db, a_cur, d_cur, now=day_start + 3600 + 30 * 86400 + 10)
        # cooldown not triggered because prior muted event never delivered; ensure muted check passed
        self.assertNotIn("item_muted", out3.reason)

    async def test_category_muted_low_and_normal_commands_and_classification(self):
        db = str(self.make_tempdir() / "cat.db")
        init_db(db)
        day_start, _ = beijing_day_bounds(int(time.time()))
        # create 3 completed days history median ~10/jin (cash 30 no rebate, 500g? use packs 1 buy1 500g => 1 jin each)
        a_hist, c_hist, d_hist = make_calc(price_scope="order_total", final_cash_price=10.0, buy_quantity=1, rebate_scope="none", rebate_cash_value=0)
        from app.benchmark import append_price_history
        for i, p in enumerate((10.0, 10.0, 11.0)):
            ah = make_analysis(price_scope="order_total", final_cash_price=p, buy_quantity=1, rebate_scope="none", rebate_cash_value=0)
            ch = compute_price(ah, title=d_hist.title, summary=d_hist.summary)
            append_price_history(db, calc=ch, analysis=ah, deal=d_hist, now=day_start - (i + 1) * 86400 + 3600)
        # quote at 9.2: eff 9.2; median 10 -> 8% below -> normally None
        a_q, c_q, d_q = make_calc(price_scope="order_total", final_cash_price=9.2, buy_quantity=1, rebate_scope="none", rebate_cash_value=0)
        out_none = await self._live_outcome(db, a_q, d_q, now=day_start + 3600)
        self.assertIsNone(out_none.notification)
        self.assertEqual(out_none.category_mode, "normal")
        # quote at 8.8: 12% below median -> normal under default rules
        a_norm, c_norm, d_norm = make_calc(price_scope="order_total", final_cash_price=8.8, buy_quantity=1, rebate_scope="none", rebate_cash_value=0)
        # 缺货 水饺 -> low mode: near/at median qualifies normal
        await tg_cmd(db, "缺货 水饺")
        states = list_category_states(db, day_start + 3600)
        self.assertEqual(states[0]["stock_mode"], "low")
        out_low = await self._live_outcome(db, a_q, d_q, now=day_start + 3700)
        self.assertEqual(out_low.category_mode, "low")
        self.assertIsNotNone(out_low.notification)
        self.assertIn("category_low_relaxed", out_low.reason)
        # 静音 纸品 7 -> muted category; normal tier suppressed, hot still allowed
        await tg_cmd(db, "静音 水饺 7")
        states = list_category_states(db, day_start + 3800)
        self.assertEqual(states[0]["stock_mode"], "muted")
        # quote at 8.8 (would be normal) in muted -> window normal suppressed
        out_muted = await self._live_outcome(db, a_norm, d_norm, now=day_start + 3900)
        self.assertIsNone(out_muted.notification)
        self.assertIn("category_muted", out_muted.reason)
        # hot quote 7.0 (>=20% below median 10 and >=5% below prior min 10) still pushes in muted category
        a_hot, c_hot, d_hot = make_calc(price_scope="order_total", final_cash_price=7.0, buy_quantity=1, rebate_scope="none", rebate_cash_value=0)
        out_hot = await self._live_outcome(db, a_hot, d_hot, now=day_start + 4000)
        self.assertIsNotNone(out_hot.notification)
        # auto expiry muted -> normal
        with connect(db) as conn:
            conn.execute("UPDATE category_state SET until_ts = ? WHERE category = ?", (day_start + 4001, "水饺"))
        self.assertEqual(list_category_states(db, day_start + 5000), [])
        # restore
        await tg_cmd(db, "恢复 水饺")
        self.assertEqual(list_category_states(db, day_start + 6000), [])
        # cold classification muted suppress normal trigger history_low
        snap_cold = type("S", (), {"days": 0, "count": 0, "min_unit": None, "median_unit": None})()
        from app.benchmark import BenchmarkSnapshot, classify_alert
        bench_cold = BenchmarkSnapshot(0, 0, None, None, True)
        cls_muted = classify_alert(calc=c_q, benchmark=bench_cold, analysis=a_q, history_low="🏷️历史新低", category_mode="muted")
        self.assertIsNone(cls_muted.tier)
        # low mode classification at/above median tolerance
        bench = BenchmarkSnapshot(4, 4, 9.0, 10.0, False)
        a_near = make_analysis(price_scope="order_total", final_cash_price=10.1, buy_quantity=1, rebate_scope="none", rebate_cash_value=0)
        c_near = compute_price(a_near, title=d_hist.title, summary=d_hist.summary)  # eff 10.1, within +2%
        self.assertIsNone(classify_alert(calc=c_near, benchmark=bench, analysis=a_near, history_low="").tier)
        cls_low = classify_alert(calc=c_near, benchmark=bench, analysis=a_near, history_low="", category_mode="low")
        self.assertEqual(cls_low.tier, "normal")
        self.assertIn("category_low_relaxed", cls_low.reasons)

    async def test_item_mute_buttons_15_30_off_and_view_restore_commands(self):
        db = str(self.make_tempdir() / "mutebtn.db")
        init_db(db)
        a = make_analysis(price_scope="order_total", final_cash_price=29.7, rebate_cash_value=5)
        d = make_deal()
        c = compute_price(a, title=d.title, summary=d.summary)
        snap = build_card_snapshot_data(card_id="428", event_id=428, chat_id=42, deal=d, analysis=a, calc=c, tier="hot", now=T0)
        commit_event_outcome(db, event_id=428, decision=DECISION_ANALYZED, reason="push", now=T0, card_snapshot=snap,
                             notification={"chat_id": 42, "html_text": "x", "reply_markup_json": None, "kind": "hot", "dedup_key": "deal:428", "unit_price": 8.23, "card_id": "428"})
        update_card_snapshot(db, "428", message_id=500, chat_id=42, is_photo=1, updated_at=T0)
        tg = RecordingTelegram(db)
        try:
            await tg.bot._handle_update({"callback_query": {"id": "b1", "from": {"id": 42}, "message": {"chat": {"id": 42}, "message_id": 500}, "data": "buy:428"}})
            pid = list_purchases(db)[0]["id"]
            now = int(time.time())
            await tg.bot._handle_update({"callback_query": {"id": "m1", "from": {"id": 42}, "message": {"chat": {"id": 42}, "message_id": 500}, "data": f"pm:{pid}:30"}})
            mutes = list_item_mutes(db, now)
            self.assertEqual(len(mutes), 1)
            self.assertAlmostEqual(mutes[0]["muted_until"], now + 30 * 86400, delta=5)
            self.assertIn("三全", mutes[0]["label"])
            self.assertEqual(tg.last("answerCallbackQuery")["json"]["text"], "已静音同款 30 天")
            # reset to 15 days
            await tg.bot._handle_update({"callback_query": {"id": "m2", "from": {"id": 42}, "message": {"chat": {"id": 42}, "message_id": 500}, "data": f"pm:{pid}:15"}})
            self.assertAlmostEqual(list_item_mutes(db, now)[0]["muted_until"], now + 15 * 86400, delta=5)
            # 不静音 no change (still existing)
            await tg.bot._handle_update({"callback_query": {"id": "m3", "from": {"id": 42}, "message": {"chat": {"id": 42}, "message_id": 500}, "data": f"pm:{pid}:0"}})
            self.assertIn("不静音", tg.last("answerCallbackQuery")["json"]["text"])
            self.assertEqual(len(list_item_mutes(db, now)), 1)
            # 静音 command (no args) shows active mutes; 恢复 同款 三全 removes
            await tg.bot._handle_update({"message": {"chat": {"id": 42}, "from": {"id": 42}, "text": "静音"}})
            self.assertIn("同款静音", tg.last("sendMessage")["json"]["text"])
            self.assertIn("三全", tg.last("sendMessage")["json"]["text"])
            await tg.bot._handle_update({"message": {"chat": {"id": 42}, "from": {"id": 42}, "text": "恢复 同款 三全"}})
            self.assertEqual(list_item_mutes(db, now), [])
            self.assertIn("已解除同款静音", tg.last("sendMessage")["json"]["text"])
        finally:
            await tg.close()


async def tg_cmd(db: str, text: str) -> list[str]:
    tg = RecordingTelegram(db)
    sent: list[str] = []
    original = tg.bot.send_message

    async def capture(msg, **kwargs):
        sent.append(msg)
        return await original(msg, **kwargs)

    tg.bot.send_message = capture  # type: ignore[method-assign]
    try:
        await tg.bot._handle_update({"message": {"chat": {"id": 42}, "from": {"id": 42}, "text": text}})
    finally:
        await tg.close()
    return sent


class QueryCommandTests(TempDirMixin, unittest.IsolatedAsyncioTestCase):
    async def test_price_bought_today_commands_parse_and_render(self):
        db = str(self.make_tempdir() / "queries.db")
        init_db(db)
        now = int(time.time())
        day_start, day_end = beijing_day_bounds(now)
        # seed price_history: two days valid, one expired >90d, one deleted, one invalid xianbao_site
        rows = [
            (101, "xianbao_zdm", "米-五常稻花香", "柴火大院", "五常大米", 4.5, 4.5, "元/斤", "柴火大院 五常大米 好价", "实付45.00元", now - 2 * 86400, 0),
            (102, "xianbao_zdm", "米-五常稻花香", "柴火大院", "五常大米", 4.0, 4.0, "元/斤", "柴火大院 五常大米 好价", "实付40.00元", now - 1 * 86400, 0),
            (103, "xianbao_zdm", "米-五常稻花香", "柴火大院", "五常大米", 3.0, 3.0, "元/斤", "deleted row", "", now - 86400, 1),
            (104, "xianbao_zdm", "米-五常稻花香", "柴火大院", "五常大米", 2.0, 2.0, "元/斤", "old row", "", now - 120 * 86400, 0),
            (105, "xianbao_site", "米-五常稻花香", "福临门", "东北大米", 4.2, 4.2, "元/斤", "已失效 东北大米线报", "", now - 100, 0),
            (106, "xianbao_zdm", "米-五常稻花香", "十月稻田", "东北大米", 4.8, 4.8, "元/斤", "十月稻田 东北大米 今日好价", "", now - 50, 0),
        ]
        with connect(db) as conn:
            for rid, source, cat, brand, pk, cu, eu, label, title, amt, ts, deleted in rows:
                conn.execute(
                    "INSERT INTO price_history (id, source, category, brand, product_key, cash_unit_price, effective_unit_price, standard_unit_label, raw_title, total_amount_text, created_at, is_deleted) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
                    (rid, source, cat, brand, pk, cu, eu, label, title, amt, ts, deleted),
                )
            # purchase history: 2 active, 1 deleted
            conn.execute("INSERT INTO purchase_history (id, card_id, chat_id, category, brand, product_key, series_or_product, cash_unit_price, effective_unit_price, standard_unit_label, actual_total_price, total_standard_units, cash_total_cents, effective_total_cents, bought_at, is_deleted) VALUES (1,'c1',42,?,?,?,?,?,?,?,?,?,?,?,?,0)",
                         ("米-五常稻花香", "柴火大院", "五常大米", "五常大米", 4.2, 4.2, "元/斤", 42.0, 10.0, 4200, 4200, now - 5 * 86400))
            conn.execute("INSERT INTO purchase_history (id, card_id, chat_id, category, brand, product_key, series_or_product, cash_unit_price, effective_unit_price, standard_unit_label, actual_total_price, total_standard_units, cash_total_cents, effective_total_cents, bought_at, is_deleted) VALUES (2,'c2',42,?,?,?,?,?,?,?,?,?,?,?,?,0)",
                         ("米-五常稻花香", "柴火大院", "五常大米", "五常大米", 4.8, 4.8, "元/斤", 48.0, 10.0, 4800, 4800, now - 1 * 86400))
            conn.execute("INSERT INTO purchase_history (id, card_id, chat_id, category, brand, product_key, series_or_product, cash_unit_price, effective_unit_price, standard_unit_label, actual_total_price, total_standard_units, bought_at, is_deleted) VALUES (3,'c3',42,?,?,?,?,?,?,?,?,?,?,1)",
                         ("米-五常稻花香", "柴火大院", "五常大米", "五常大米", 3.0, 3.0, "元/斤", 30.0, 10.0, now - 2 * 86400))
        # parse command routing
        self.assertEqual(parse_user_command("查价 五常大米"), ("price", ["五常大米"]))
        self.assertEqual(parse_user_command("/price 五常大米"), ("price", ["五常大米"]))
        self.assertEqual(parse_user_command("已买"), ("bought", []))
        self.assertEqual(parse_user_command("已买 五常"), ("bought", ["五常"]))
        self.assertEqual(parse_user_command("/bought"), ("bought", []))
        self.assertEqual(parse_user_command("今天"), ("today", []))
        self.assertEqual(parse_user_command("/today"), ("today", []))
        self.assertEqual(parse_user_command("缺货 纸品"), ("low", ["纸品"]))
        self.assertEqual(parse_user_command("静音 纸品 7"), ("mute", ["纸品 7"]))
        self.assertEqual(parse_user_command("恢复 纸品"), ("normal", ["纸品"]))
        self.assertEqual(parse_user_command("/low 纸品"), ("low", ["纸品"]))
        self.assertEqual(parse_user_command("/mute 纸品 7"), ("mute", ["纸品", "7"]))
        self.assertEqual(parse_user_command("/normal 纸品"), ("normal", ["纸品"]))

        class FakeXB:
            def __init__(self, data):
                self.data = data
                self.calls = []
            async def fetch_by_title(self, title, limit=3):
                self.calls.append(title)
                return self.data

        # 查价 local + purchases
        tg = RecordingTelegram(db)
        tg.bot._xianbao_client = FakeXB({"candidates": []})
        try:
            await tg.bot._handle_update({"message": {"chat": {"id": 42}, "from": {"id": 42}, "text": "查价 五常大米"}})
            text = tg.last("sendMessage")["json"]["text"]
            self.assertIn("查价：五常大米", text)
            self.assertIn("报价天数：2 天", text)
            self.assertIn("有效报价 2 条", text)
            self.assertIn("¥4.25", text)  # avg of daily mins (4.5 + 4.0)/2
            self.assertIn("最低价：<b>¥4.00</b>", text)
            self.assertEqual(tg.bot._xianbao_client.calls, [])  # local has samples -> no external call
            self.assertIn("最近实买", text)
            self.assertIn("最低实买", text)
            self.assertIn("5天前", text)
            self.assertNotIn("deleted row", text)
            # 已买
            await tg.bot._handle_update({"message": {"chat": {"id": 42}, "from": {"id": 42}, "text": "已买"}})
            text = tg.last("sendMessage")["json"]["text"]
            self.assertIn("个人实买记录", text)
            self.assertIn("柴火大院 五常大米", text)
            self.assertIn("¥4.20/斤", text)
            self.assertIn("5天前", text)
            self.assertNotIn("¥3.00", text)  # deleted excluded
            await tg.bot._handle_update({"message": {"chat": {"id": 42}, "from": {"id": 42}, "text": "已买 五常"}})
            self.assertIn("筛选：五常", tg.last("sendMessage")["json"]["text"])
            await tg.bot._handle_update({"message": {"chat": {"id": 42}, "from": {"id": 42}, "text": "已买 不存在"}})
            self.assertIn("暂无匹配", tg.last("sendMessage")["json"]["text"])
            # 今天: today's valid rows only (106), hidden invalid xianbao_site 105, excludes yesterday 102
            await tg.bot._handle_update({"message": {"chat": {"id": 42}, "from": {"id": 42}, "text": "今天"}})
            text = tg.last("sendMessage")["json"]["text"]
            self.assertIn("今日好价", text)
            self.assertIn("十月稻田 东北大米", text)
            self.assertNotIn("已失效", text)
            self.assertNotIn("福临门", text)
            self.assertNotIn("柴火大院 五常大米 好价", text)  # yesterday's quote not today
            self.assertIn("来源：值得买", text)
            self.assertIn("状态以原文为准", text)
            # no local => external fallback with brand/product matching; unrelated candidate rejected
            tg.bot._xianbao_client = FakeXB({"caliber": "group", "candidates": [{
                "verdict": "near", "verdict_label": "接近低位", "decidable_hint": True,
                "title_sample": "甲牌 芝麻汤圆 500g 12元",
            }]})
            await tg.bot._handle_update({"message": {"chat": {"id": 42}, "from": {"id": 42}, "text": "查价 三全 猪肉水饺"}})
            self.assertEqual(tg.bot._xianbao_client.calls, ["三全 猪肉水饺"])
            text = tg.last("sendMessage")["json"]["text"]
            self.assertIn("暂无样本", text)
            self.assertIn("暂无同款匹配", text)
            self.assertNotIn("甲牌", text)
            tg.bot._xianbao_client = FakeXB({"caliber": "group", "candidates": [{
                "verdict": "best", "verdict_label": "历史低位", "decidable_hint": True,
                "title_sample": "三全 猪肉水饺 500g 9.9元",
            }]})
            await tg.bot._handle_update({"message": {"chat": {"id": 42}, "from": {"id": 42}, "text": "查价 三全 猪肉水饺"}})
            text = tg.last("sendMessage")["json"]["text"]
            self.assertIn("线报酷外部参考", text)
            self.assertIn("历史低位", text)
            self.assertIn("组口径，仅供参考", text)
        finally:
            await tg.close()

    async def test_today_hides_invalid_site_and_chunks_complete_entries(self):
        db = str(self.make_tempdir() / "today.db")
        init_db(db)
        now = int(time.time())
        with connect(db) as conn:
            for i in range(20):
                conn.execute(
                    "INSERT INTO price_history (id, source, category, brand, product_key, cash_unit_price, effective_unit_price, standard_unit_label, raw_title, created_at, is_deleted) VALUES (?,?,?,?,?,?,?,?,?,?,0)",
                    (1000 + i, "xianbao_zdm" if i % 2 == 0 else "xianbao_site", "米-五常稻花香", f"品牌{i}", f"商品{i}", 4.0, 4.0, "元/斤", (f"已失效 线报{i}" if i == 1 else f"标题{i}"), now - i),
                )
        tg = RecordingTelegram(db)
        sent = []
        async def fake_send(text, **kwargs):
            sent.append(text)
            return True
        tg.bot.send_message = fake_send  # type: ignore[method-assign]
        try:
            await tg.bot._handle_update({"message": {"chat": {"id": 42}, "from": {"id": 42}, "text": "今天"}})
        finally:
            await tg.close()
        joined = "\n".join(sent)
        self.assertNotIn("已失效", joined)  # xianbao_site invalid hidden
        self.assertNotIn("品牌1 ", joined)
        # max 15 entries: ids 19..5 mostly; ensure only 15 entries display
        self.assertEqual(joined.count("来源：值得买") + joined.count("来源：本站"), 15)
        for chunk in sent:
            self.assertLessEqual(len(html_to_plain_test(chunk)), 3500)
            self.assertTrue(tags_balanced_simple(chunk))


def html_to_plain_test(text: str) -> str:
    return html_lib.unescape(re.sub(r"<[^>]+>", "", text))


def tags_balanced_simple(text: str) -> bool:
    allowed = {"b", "i", "a", "code", "blockquote"}
    stack: list[str] = []
    for m in re.finditer(r"<(/?)([a-zA-Z0-9]+)[^>]*>", text):
        closing, tag = m.group(1), m.group(2).lower()
        if tag not in allowed:
            return False
        if closing:
            if not stack or stack.pop() != tag:
                return False
        else:
            stack.append(tag)
    return not stack


class Phase32CardRefinementTests(TempDirMixin, unittest.IsolatedAsyncioTestCase):
    def test_static_buy_url_allowlist_and_summary_text_extraction(self):
        allowed = [
            "https://go.smzdm.com/0123456789abcdef/ca_aa_fx_95_900000001_0_2477_105_0",
            "https://u.jd.com/abc123",
            "https://item.jd.com/1001.html",
            "https://m.tb.cn/h.abc",
            "https://s.click.taobao.com/xyz",
            "https://detail.tmall.com/item.htm?id=1",
            "https://mobile.yangkeduo.com/goods.html?goods_id=1",
        ]
        for url in allowed:
            self.assertEqual(validate_buy_url(url), url)
        for bad in (
            "http://u.jd.com/abc",
            "https://evil.example.com/abc",
            "https://u.jd.com.evil.com/abc",
            "https://user@u.jd.com/abc",
            "https://u.jd.com:8443/abc",
            "https://u.jd.com/",
            "javascript:alert(1)",
            "https://www.smzdm.com/p/900000001/",
            "",
            "https://u.jd.com/a b",
        ):
            self.assertIsNone(validate_buy_url(bad), bad)
        self.assertEqual(validate_buy_url("//go.smzdm.com/x"), "https://go.smzdm.com/x")
        # Summary text extraction: skips non-allowlisted article URLs, rejects http/evil, keeps first valid.
        self.assertEqual(
            extract_buy_url_from_text("先看 https://www.smzdm.com/p/900000001/ 再看 https://u.jd.com/abc123，手慢无"),
            "https://u.jd.com/abc123",
        )
        self.assertEqual(
            extract_buy_url_from_text("http://u.jd.com/bad https://evil.com/x https://m.tb.cn/h.1"),
            "https://m.tb.cn/h.1",
        )
        self.assertEqual(extract_buy_url_from_text("直达 s.click.taobao.com/xyz?x=1 速"), "https://s.click.taobao.com/xyz?x=1")
        self.assertEqual(extract_buy_url_from_text("好价 https://mobile.yangkeduo.com/goods.html?goods_id=1"), "https://mobile.yangkeduo.com/goods.html?goods_id=1")
        self.assertIsNone(extract_buy_url_from_text("没有链接 https://u.jd.com@evil.com/x"))
        self.assertIsNone(extract_buy_url_from_text(""))

    def test_snapshot_summary_buy_url_two_row_markup_and_taokouling_code(self):
        a, c, _ = make_calc()
        deal = make_deal(
            source="xianbao_haodan",
            title="三全 猪肉水饺 500g×3袋 拍3袋 每袋9.9元",
            summary="好单线报 ￥AbCdEf123456￥ 直达购买 https://u.jd.com/abc123 手慢无",
            url="https://new.xianbao.fun/haodan/2.html",
        )
        snap = build_card_snapshot_data(
            card_id="501", event_id=501, chat_id=42, deal=deal, analysis=a, calc=c, tier="hot",
            price_history_id=1, now=T0,
        )
        self.assertEqual(snap["buy_url"], "https://u.jd.com/abc123")
        self.assertEqual(snap["how_open"], 1)
        cap = render_card_caption(snap)
        vis = visible_text(cap)
        self.assertIn("怎么买", vis)
        self.assertIn("1. 拍3袋", vis)
        self.assertNotIn("领券下单1件", vis)
        self.assertNotIn("领券", vis)
        self.assertIn("<code>￥AbCdEf123456￥</code>", cap)
        self.assertLessEqual(len(vis), 950)
        self.assertLessEqual(len(cap), 1024)
        self.assertTrue(tags_balanced(cap))
        mk = build_reply_markup(snap, is_photo=True)
        rows = mk["inline_keyboard"]
        self.assertEqual(len(rows), 2)
        self.assertEqual([b["text"] for b in rows[0]], ["直达购买 ↗", "看原文 ↗"])
        self.assertEqual(rows[0][0]["url"], "https://u.jd.com/abc123")
        self.assertEqual(rows[0][0]["style"], "primary")
        self.assertEqual(rows[0][1]["url"], "https://new.xianbao.fun/haodan/2.html")
        self.assertNotIn("style", rows[0][1])
        self.assertEqual([b["text"] for b in rows[1]], ["🛒 我买了", "🚫 买不到", "❌ 算错了"])

        # Weibo summary with m.tb.cn also yields direct purchase link.
        deal_weibo = make_deal(
            source="xianbao_weibo", title="三全 猪肉水饺 500g×3袋 拍3袋 每袋9.9元",
            summary="微博线报 https://m.tb.cn/h.abc", url="https://new.xianbao.fun/weibo/3.html",
        )
        snap_w = build_card_snapshot_data(
            card_id="502", event_id=502, chat_id=42, deal=deal_weibo, analysis=a, calc=c, tier="normal",
            price_history_id=1, now=T0,
        )
        self.assertEqual(snap_w["buy_url"], "https://m.tb.cn/h.abc")
        mk_w = build_reply_markup(snap_w, is_photo=True)
        self.assertEqual([b["text"] for b in mk_w["inline_keyboard"][0]], ["直达购买 ↗", "看原文 ↗"])

        # No direct link in summary -> no direct button; full-width source button only.
        deal_plain = make_deal(
            source="xianbao_weibo", summary="只有文字没有直达链接",
            url="https://new.xianbao.fun/weibo/4.html",
        )
        snap_plain = build_card_snapshot_data(
            card_id="503", event_id=503, chat_id=42, deal=deal_plain, analysis=a, calc=c, tier="normal",
            price_history_id=1, now=T0,
        )
        self.assertIsNone(snap_plain["buy_url"])
        mk_plain = build_reply_markup(snap_plain, is_photo=True)
        self.assertEqual(len(mk_plain["inline_keyboard"]), 2)
        self.assertEqual(len(mk_plain["inline_keyboard"][0]), 1)
        self.assertEqual(mk_plain["inline_keyboard"][0][0]["text"], "去线报看原文 ↗")
        self.assertEqual(mk_plain["inline_keyboard"][0][0]["style"], "primary")

    def test_default_caption_expansion_limits_and_old_how_open_zero(self):
        a, c, d, snap = CardRenderTests()._snapshot(
            product_name="超长品名<&>" * 200,
            spec_summary="非常长的规格说明" * 100,
            region_text="仅限其他地区" * 50, region_warning=1,
        )
        snap["buy_steps_json"] = json.dumps([f"步骤{i}：" + "很长的原文买法" * 60 for i in range(8)], ensure_ascii=False)
        snap["how_open"] = 0  # legacy snapshot value must not hide steps by default
        cap = render_card_caption(snap)
        vis = visible_text(cap)
        self.assertIn("怎么买", vis)
        self.assertLessEqual(len(vis), 950)
        self.assertLessEqual(len(cap), 1024)
        self.assertTrue(tags_balanced(cap))
        self.assertIn("…（完整步骤请点原文）", vis)
        # Default text rendering also includes expanded steps.
        self.assertIn("怎么买", render_card_plain(snap))

    async def test_synthetic_article_static_extraction_priority_and_zero_ecommerce_requests(self):
        html = sample_smzdm_html()
        parsed = parse_smzdm_article(html, article_id=900000001)
        self.assertIsNotNone(parsed)
        self.assertEqual(
            parsed.buy_url,
            "https://go.smzdm.com/0123456789abcdef/ca_aa_fx_95_900000001_0_2477_105_0",
        )
        # Priority: a generic allowlisted anchor before the buy button does not win over buy-button class.
        html_priority = sample_smzdm_html(
            include_cover=False,
            extra_body=(
                '<a href="https://u.jd.com/nav">nav</a>'
                '<a class="detail-buy-steps__buy-btn" href="https://go.smzdm.com/real-buy">去购买</a>'
            ),
        )
        parsed_priority = parse_smzdm_article(html_priority, article_id=900000001)
        self.assertEqual(parsed_priority.buy_url, "https://go.smzdm.com/real-buy")

        # Real delivery flow with static extraction + detail-image-first; only article/zdmimg requests allowed.
        requests: list[str] = []

        def handler(request: httpx.Request) -> httpx.Response:
            url = str(request.url)
            requests.append(url)
            if "www.smzdm.com/p/900000001/" in url:
                return httpx.Response(200, content=html.encode("utf-8"), headers={"content-type": "text/html; charset=utf-8"})
            if url.endswith("_a640.jpg"):
                return httpx.Response(200, content=make_jpeg_bytes(640, 640), headers={"content-type": "image/jpeg"})
            if url.endswith("_e600.jpg"):
                return httpx.Response(200, content=make_jpeg_bytes(600, 652), headers={"content-type": "image/jpeg"})
            return httpx.Response(404)

        db = str(self.make_tempdir() / "synthetic_article.db")
        init_db(db)
        a, c, _ = make_calc()
        deal = make_deal(
            source="xianbao_zdm", title="福临门 苏软香 苏北粳米 5kg×4袋 75.41元",
            summary="", url="https://www.smzdm.com/p/900000001/",
        )
        fetcher = MediaFetcher(transport=httpx.MockTransport(handler), resolver=lambda h: ["93.184.216.34"], min_interval=0)
        media = await fetcher.fetch_for_card("https://www.smzdm.com/p/900000001/")
        self.assertIsNotNone(media)
        self.assertEqual(media.buy_url, parsed.buy_url)
        self.assertNotIn("go.smzdm.com", "\n".join(requests))

        snap = build_card_snapshot_data(
            card_id="600", event_id=600, chat_id=42, deal=deal, analysis=a, calc=c, tier="hot",
            price_history_id=1, now=T0,
        )
        snap["source_url"] = "https://www.smzdm.com/p/900000001/"
        snap["post_id"] = media.ref.post_id
        snap["main_image_url"] = media.main_image_url
        snap["detail_image_url"] = media.detail_image_url
        snap["buy_url"] = media.buy_url
        snap["buy_steps_json"] = json.dumps(media.buy_steps, ensure_ascii=False)
        with connect(db) as conn:
            conn.execute(
                "INSERT OR IGNORE INTO price_history (id, source, category, brand, product_key, cash_unit_price, effective_unit_price, standard_unit_label, created_at, calc_version) VALUES (1,'xianbao_zdm',?,?,?,?,?,?,?, 'p2.1-calc-1')",
                (c.category, c.brand, c.product_key, c.cash_unit_price, c.effective_unit_price, c.standard_unit_label, T0),
            )
        commit_event_outcome(
            db, event_id=600, decision=DECISION_ANALYZED, reason="push_queued:hot", now=T0,
            card_snapshot=snap,
            notification={"chat_id": 42, "html_text": "x", "reply_markup_json": None, "kind": "hot", "dedup_key": "deal:600", "unit_price": 8.23, "card_id": "600"},
        )

        class Sender:
            def __init__(self):
                self.photo_calls = []
                self.text_calls = []
                self.last_message_id = None
            async def send_photo_card(self, caption, **kwargs):
                self.photo_calls.append({"caption": caption, **kwargs})
                return {"status": "ok", "message_id": 901, "file_id": "file_fixture_price"}
            async def send_message_result(self, text, **kwargs):
                self.text_calls.append({"text": text, **kwargs})
                self.last_message_id = 902
                return True, 902

        sender = Sender()
        service = CardDeliveryService(db, sender, media_fetcher=fetcher, enable_photo_cards=True)
        self.assertTrue(await service.deliver({"card_id": "600", "chat_id": 42}))
        self.assertEqual(len(sender.photo_calls), 1)
        self.assertEqual(sender.text_calls, [])
        # Only the public article page and zdmimg images were requested; never go.smzdm/e-commerce.
        self.assertTrue(all(("www.smzdm.com/p/900000001/" in u) or ("y.zdmimg.com/" in u) for u in requests), requests)
        self.assertFalse(any("go.smzdm.com" in u or "u.jd.com" in u for u in requests))
        row = get_card_snapshot(db, "600")
        self.assertEqual(row["media_role"], "price")
        self.assertEqual(row["how_open"], 1)
        self.assertEqual(row["buy_url"], parsed.buy_url)
        self.assertEqual(get_media_cache(db, "smzdm", "900000001", "price")["telegram_file_id"], "file_fixture_price")
        caption = sender.photo_calls[0]["caption"]
        self.assertIn("怎么买", visible_text(caption))
        self.assertIn("1. 天猫超市此款目前活动售价119.9元", visible_text(caption))
        markup = sender.photo_calls[0]["reply_markup"]
        self.assertEqual(len(markup["inline_keyboard"]), 2)
        self.assertEqual([b["text"] for b in markup["inline_keyboard"][0]], ["直达购买 ↗", "看原文 ↗"])
        self.assertEqual(markup["inline_keyboard"][0][0]["url"], parsed.buy_url)
        self.assertEqual(markup["inline_keyboard"][0][0]["style"], "primary")
        await fetcher.aclose()


if __name__ == "__main__":
    unittest.main()
