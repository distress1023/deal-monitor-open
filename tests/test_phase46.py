"""v1.1.14 regression tests: official HTTPS upgrade, WeCom copy/cover verification,
and same-category/same-brand near-price cooldown.
"""
from __future__ import annotations

import asyncio
import copy
import json
import math
import os
import shutil
import sqlite3
import struct
import tempfile
import threading
import time
import unittest
import zlib
from contextlib import closing
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

import httpx

from app import __version__, main
from app.adapters.xianbao import parse_xianbao_payload
from app.calculator import compute_price
from app.cards import build_card_snapshot_data
from app.config import (
    DEFAULT_RULES_EXAMPLE,
    RuleSet,
    Settings,
    load_rules,
    parse_rules_text,
    summarize_rules,
)
from app.db import (
    DECISION_ANALYZED,
    DECISION_DROPPED_NON_TARGET,
    DECISION_PENDING,
    STEAL_SEEN_PREFIX,
    acquire_steal_claim,
    check_brand_deal_cooldown,
    commit_event_outcome,
    confirm_steal_push,
    connect,
    init_db,
    insert_event,
    is_steal_seen,
    mark_steal_seen,
    release_steal_claim,
    reserve_steal_eval,
    steal_daily_counts,
    write_steal_baseline,
)
from app.identity_compat import (
    lookup_identity_variants,
    radar_canonical_identity_for_url,
    watch_canonical_identity_for_url,
)
from app.llm_parser import LLMAnalysis
from app.media_fetcher import (
    DownloadedImage,
    MediaFetcher,
    detect_image_type,
    read_image_dimensions,
)
from app.models import RawDeal
from app.pipeline import evaluate_analysis
from app.prefilter import build_fingerprint_key
from app.steal_radar import (
    build_identity_key,
    identity_from_deal,
    trusted_source_url,
)
from app.telegram_bot import TelegramBot
from app.url_upgrade import upgrade_trusted_official_https
from app.watches import (
    WATCH_BASELINE_READY,
    add_watch,
    build_watch_broadcast_html,
    claim_watch_seen,
    extract_watch_urls,
    get_watch_seen,
    handle_webhook_watch_alerts,
    seed_watch_seen,
)
from app.wecom import (
    WECOM_IMAGE_PROXY_HOSTS,
    WeComClient,
    build_wecom_product_notification,
    build_wecom_watch_notification,
    image_dimensions_ok,
    render_wecom_product_card,
    render_wecom_steal_card,
    render_wecom_watch_card,
    select_wecom_link,
    unwrap_trusted_wecom_image_url,
    validate_wecom_meta,
    validate_wecom_url,
    wecom_webhook_direct_image_allowed,
)
from app.xianbao_public import (
    XianbaoPublicClient,
    normalize_rank_items,
    normalize_search_items,
)

T0 = 1_800_000_000
OWNER = 42
GROUP = -1001234567890
CORP = "ww1234567890abcdef"
AGENT = 1000002
SECRET = "test-wecom-value-123"
USERS = ("Alice", "Bob")
CAT = "面点-常规猪肉水饺馄饨"
UNIT = "元/斤"


def _tempdir(testcase: unittest.TestCase) -> Path:
    path = Path(tempfile.mkdtemp(prefix="deal-monitor-p46-"))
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


def _jpeg_bytes(width: int = 640, height: int = 640) -> bytes:
    sof = (
        b"\xff\xc0" + struct.pack(">H", 14) + b"\x08"
        + struct.pack(">HH", height, width)
        + b"\x03\x01\x22\x00\x02\x11\x01\x03\x11\x01"
    )
    return b"\xff\xd8" + sof + b"\xff\xd9"


def _png_bytes(width: int = 640, height: int = 640) -> bytes:
    def chunk(tag: bytes, data: bytes) -> bytes:
        return (
            struct.pack(">I", len(data)) + tag + data
            + struct.pack(">I", zlib.crc32(tag + data) & 0xFFFFFFFF)
        )

    row = b"\x00" + bytes((120, 160, 200)) * width
    raw = row * height
    return (
        b"\x89PNG\r\n\x1a\n"
        + chunk(b"IHDR", struct.pack(">IIBBBBB", width, height, 8, 2, 0, 0, 0))
        + chunk(b"IDAT", zlib.compress(raw, 1))
        + chunk(b"IEND", b"")
    )


def _webp_lossy_bytes(width: int = 640, height: int = 640) -> bytes:
    """Parseable VP8 (lossy) WebP header carrying exact dimensions."""
    frame = (
        b"\x10\x00\x00"
        + b"\x9d\x01\x2a"
        + struct.pack("<HH", width, height)
        + b"\x00\x00"
    )
    chunk = b"VP8 " + struct.pack("<I", len(frame)) + frame
    return b"RIFF" + struct.pack("<I", 4 + len(chunk)) + b"WEBP" + chunk


def _webp_lossless_bytes(width: int = 640, height: int = 640) -> bytes:
    """Parseable VP8L (lossless) WebP header carrying exact dimensions."""
    bits = (width - 1) | ((height - 1) << 14)
    data = b"\x2f" + struct.pack("<I", bits) + b"\x00" * 8
    pad = b"\x00" if len(data) % 2 else b""
    chunk = b"VP8L" + struct.pack("<I", len(data)) + data + pad
    return b"RIFF" + struct.pack("<I", 4 + len(chunk)) + b"WEBP" + chunk


def _analysis_data(**overrides) -> dict:
    data = {
        "is_target_deal": True,
        "category": CAT,
        "brand": "三全",
        "series_or_product": "猪肉水饺",
        "brand_tier": "head",
        "platform": "京东",
        "price_scope": "order_total",
        "price_already_after_rebate": False,
        "final_cash_price": 11.67,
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
        "evidence_quotes": ["11.67元"],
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
        "title": "三全 猪肉水饺 500g 11.67元",
        "summary": "实付11.67元",
        "content": "三全 猪肉水饺 500g 11.67元",
        "category_raw": "值得买-食品",
        "price_raw": "11.67",
        "history_low": "历史低价",
        "url": "https://www.smzdm.com/p/900000001/",
    }
    data.update(overrides)
    return RawDeal(**data)


def _snap(**overrides) -> dict:
    data = {
        "product_name": "示例牌 东北大米",
        "brand": "示例牌",
        "category": CAT,
        "series_or_product": "东北大米",
        "platform": "示例商城",
        "spec_summary": "5kg，共 10 斤",
        "cash_total_cents": 3990,
        "effective_total_cents": 3990,
        "rebate_cash_cents": 0,
        "buy_quantity": 1,
        "packs_per_item": 1,
        "effective_unit_price": 3.99,
        "standard_unit_label": UNIT,
        "partial_unit_price": None,
        "partial_unit_suffix": "",
        "rebate_desc": "",
        "rebate_points_text": "",
        "how_to_buy": "领券后下单 1 件",
        "buy_steps_json": json.dumps(["领券后下单 1 件"], ensure_ascii=False),
        "region_text": "",
        "region_warning": 0,
        "risk_flags_json": None,
        "size_missing_warning": 0,
        "tier": "normal",
        "card_kind": "deal",
        "buy_url": "https://u.jd.com/abc",
        "source_url": "https://www.smzdm.com/p/900000001/",
        "main_image_url": None,
        "detail_image_url": None,
        "personal_compare_json": None,
        "history_low": "",
        "memory_compare_json": None,
    }
    data.update(overrides)
    return data


def _snapshot(rules: RuleSet):
    return main._make_rules_snapshot(
        rules, rules_used="synthetic", rules_warning=None, meta={}, warnings=[], source="synthetic"
    )


def _insert_event_rows_for_commit(db: str, event_id: int) -> None:
    with closing(connect(db)) as conn:
        conn.execute(
            "INSERT OR IGNORE INTO event_log (id, source, raw_title, raw_payload, decision, reason, created_at, processing_status) "
            "VALUES (?, 'test', 't', '{}', 'pending', 'pending', ?, 'pending')",
            (int(event_id), T0),
        )
        conn.commit()


def _notification_for_event(
    event_id: int,
    *,
    kind: str = "normal",
    dedup_key: str = "deal:key",
    price: float = 11.67,
    chat_id: int = OWNER,
    ledger_eligible: bool = True,
    display_only: bool = False,
) -> tuple[dict, dict]:
    snapshot = {
        "card_id": str(event_id),
        "event_id": int(event_id),
        "chat_id": int(chat_id),
        "card_kind": "deal",
        "tier": kind,
        "brand": "三全",
        "category": CAT,
        "standard_unit_label": UNIT,
        "effective_unit_price": float(price),
        "order_total_known": 1,
        "tissue_size": None,
        "item_match_key": "same-item",
        "created_at": int(T0),
    }
    notification = {
        "chat_id": int(chat_id),
        "html_text": "test card",
        "reply_markup_json": None,
        "kind": kind,
        "dedup_key": dedup_key,
        "unit_price": float(price),
        "ttl_seconds": 7200,
        "card_id": str(event_id),
        "ledger_eligible": bool(ledger_eligible),
        "display_only": bool(display_only),
    }
    return notification, snapshot


def _insert_history(
    db: str,
    card_id: str,
    *,
    brand: str = "三全",
    category: str = CAT,
    unit: str = UNIT,
    price: float = 11.67,
    chat_id: int = OWNER,
    kind: str = "normal",
    status: str = "sent",
    created_at: int | None = None,
    sent_at: int | None = None,
    card_created_at: int | None = None,
    expires_at: int | None = None,
    order_known: int = 1,
    card_kind: str = "deal",
    tissue_size: str | None = None,
    item_match_key: str = "same-item",
    dedup_key: str = "deal:old",
    event_id: int | None = 900,
    parent_queue_id: int | None = None,
    feedback: str | None = None,
    card_price: float | None = None,
) -> int:
    q_created = T0 - 100 if created_at is None else int(created_at)
    q_sent = (T0 - 57 if sent_at is None else int(sent_at)) if status == "sent" else sent_at
    c_created = T0 - 100 if card_created_at is None else int(card_created_at)
    q_exp = T0 + 3600 if expires_at is None else int(expires_at)
    with closing(connect(db)) as conn:
        conn.execute(
            """
            INSERT OR REPLACE INTO card_snapshots (
                card_id, event_id, chat_id, brand, category, standard_unit_label,
                effective_unit_price, order_total_known, card_kind, tissue_size,
                item_match_key, created_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                str(card_id), event_id, int(chat_id), brand, category, unit,
                float(price if card_price is None else card_price), int(order_known),
                card_kind, tissue_size, item_match_key, c_created,
            ),
        )
        cur = conn.execute(
            """
            INSERT INTO notify_queue (
                event_id, chat_id, html_text, reply_markup_json, status,
                retry_count, next_retry_at, expires_at, created_at,
                kind, dedup_key, unit_price, sent_at, card_id, version, parent_queue_id
            ) VALUES (?, ?, 'old', NULL, ?, 0, NULL, ?, ?, ?, ?, ?, ?, ?, 1, ?)
            """,
            (
                event_id, int(chat_id), status, q_exp, q_created,
                kind, dedup_key, float(price), q_sent, str(card_id), parent_queue_id,
            ),
        )
        if feedback:
            conn.execute(
                "INSERT INTO deal_feedback (card_id, feedback_type, chat_id, created_at) VALUES (?, ?, ?, ?)",
                (str(card_id), feedback, int(chat_id), T0),
            )
        conn.commit()
        return int(cur.lastrowid)


class OfficialSourceTests(unittest.TestCase):
    def test_upgrade_pure_function_and_parse_fallbacks(self) -> None:
        valid = {
            "http://new.xianbao.fun/haodan/12345.html": "https://new.xianbao.fun/haodan/12345.html",
            "HTTP://NEW.XIANBAO.FUN/weibo/12345.html": "https://new.xianbao.fun/weibo/12345.html",
            "http://www.smzdm.com:80/p/12345/": "https://www.smzdm.com/p/12345/",
            "HTTP://WWW.SMZDM.COM/p/12345/?b=2&a=1&a=3%20":
                "https://www.smzdm.com/p/12345/?b=2&a=1&a=3%20",
        }
        for raw, expected in valid.items():
            self.assertEqual(upgrade_trusted_official_https(raw), expected)
        for raw in (None, 123, b"http://www.smzdm.com/p/1/", [], {"url": "x"}):
            self.assertIs(upgrade_trusted_official_https(raw), raw)
        invalid = [
            " https://www.smzdm.com/p/1/",
            "http://www.smzdm.com/p/1/ ",
            "http://user@www.smzdm.com/p/1/",
            "http://www.smzdm.com:81/p/1/",
            "http://www.smzdm.com:/p/1/",
            "http://www.smzdm.com./p/1/",
            "http://www.smzdm.com.evil.com/p/1/",
            "http://new.xianbao.fun/",
            "http://www.smzdm.com/p/../1/",
            "http://www.smzdm.com/p/%2e%2e/1/",
            "http://www.smzdm.com/p/%252e%252e/1/",
            "http://www.smzdm.com/p/1\\x",
            "http://www.smzdm.com/p/1/#frag",
            "http://www.smzdm.com/p/1/?token=x",
            "http://www.smzdm.com/p/1/?access_key=x",
            "http://www.smzdm.com/p/1/?%74oken=x",
            "http://www.smzdm.com/p/1/?url=https%3A%2F%2Fevil.example%2F",
            "http://www.smzdm.com/p/1/?next=/relative",
            "http://www.smzdm.com/p/1/?bad=%zz",
            "http://www.smzdm.com/p/1/?" + "a=1&" * 600,
            "http://www.smzdm.com/p/1/\x00",
            "https://www.smzdm.com/p/1/",
            "ftp://www.smzdm.com/p/1/",
        ]
        for raw in invalid:
            self.assertEqual(upgrade_trusted_official_https(raw), raw, raw)

        # Explicit field (raw check before strip), content, markdown, nested data.
        explicit = parse_xianbao_payload({"url": "http://www.smzdm.com/p/123/"})
        self.assertEqual(explicit.url, "https://www.smzdm.com/p/123/")
        bad_space = parse_xianbao_payload({"url": " http://www.smzdm.com/p/123/"})
        self.assertEqual(bad_space.url, " http://www.smzdm.com/p/123/")
        self.assertIsNone(validate_wecom_url(bad_space.url))
        content = parse_xianbao_payload({"content": "看 http://new.xianbao.fun/haodan/9.html 好价"})
        self.assertEqual(content.url, "https://new.xianbao.fun/haodan/9.html")
        markdown = parse_xianbao_payload({"markdown": "[买](http://www.smzdm.com/p/9/)"})
        self.assertEqual(markdown.url, "https://www.smzdm.com/p/9/")
        nested = parse_xianbao_payload({"data": {"url": "http://new.xianbao.fun/weibo/77.html"}})
        self.assertEqual(nested.url, "https://new.xianbao.fun/weibo/77.html")
        self.assertTrue(nested.source.startswith("xianbao_"))
        # Upgraded publishable links must still be valid source article paths.
        from app.adapters.xianbao import upgrade_trusted_official_https as xb_upgrade
        self.assertEqual(
            xb_upgrade("http://www.smzdm.com/p/123/"),
            "https://www.smzdm.com/p/123/",
        )
        for raw in (
            "http://www.smzdm.com/about/",
            "http://www.smzdm.com/p/0/",
            "http://new.xianbao.fun/about/",
        ):
            parsed = parse_xianbao_payload({"url": raw})
            self.assertEqual(parsed.url, raw)
            self.assertIsNone(
                select_wecom_link(_snap(buy_url=None, source_url=raw))
            )
            self.assertIsNone(extract_watch_urls({"url": raw})[0])
            self.assertEqual(
                normalize_rank_items([{"title": "x", "url": raw}])[0]["url"], ""
            )
            self.assertIsNone(
                render_wecom_watch_card(
                    title="t", price_cents=1, source_text="线报", url=raw
                )
            )

    def test_public_entries_watch_and_radar_upgrade(self) -> None:
        # Strict validators remain HTTPS-only.
        self.assertIsNone(validate_wecom_url("http://www.smzdm.com/p/1/"))
        from app.media_fetcher import validate_article_url
        self.assertIsNone(validate_article_url("http://www.smzdm.com/p/1/"))
        self.assertIsNone(
            render_wecom_steal_card(
                {"deal_type": "brand_steal", "brand": "x", "item_name": "y"},
                url="http://new.xianbao.fun/haodan/1.html",
            )
        )
        # xianbao_public normalize rank/search/fetch_article.
        rank = normalize_rank_items([
            {"id": 1, "title": "A", "url": "http://www.smzdm.com/p/123/"},
            {"id": 2, "title": "B", "url": "http://new.xianbao.fun/p/" + "a" * 2000},
        ])
        self.assertEqual(rank[0]["url"], "https://www.smzdm.com/p/123/")
        self.assertEqual(rank[1]["url"], "")
        self.assertEqual(rank[1]["title"], "B")
        search = normalize_search_items([
            {"id": 1, "title": "A", "url": "http://new.xianbao.fun/haodan/9.html"},
        ])
        self.assertEqual(search[0]["url"], "https://new.xianbao.fun/haodan/9.html")
        self.assertEqual(extract_watch_urls({"url": "http://new.xianbao.fun/haodan/9.html"})[0],
                         "https://new.xianbao.fun/haodan/9.html")
        self.assertIn("https://new.xianbao.fun/haodan/9.html",
                      build_watch_broadcast_html(
                          {"title": "t", "url": "http://new.xianbao.fun/haodan/9.html"}, now=T0
                      ))
        self.assertIsNone(extract_watch_urls({"url": "http://www.smzdm.com/p/9/#x"})[0])
        self.assertEqual(
            select_wecom_link(_snap(buy_url=None, source_url="http://www.smzdm.com/p/9/")),
            "https://www.smzdm.com/p/9/",
        )
        self.assertEqual(
            render_wecom_watch_card(title="t", price_cents=1, source_text="线报",
                                    url="http://new.xianbao.fun/haodan/9.html")["url"],
            "https://new.xianbao.fun/haodan/9.html",
        )
        # trusted_source_url & identities.
        self.assertEqual(
            trusted_source_url("http://www.smzdm.com/p/456/"),
            {"url": "https://www.smzdm.com/p/456/", "article_id": None, "smzdm_id": "456", "source_kind": "smzdm"},
        )
        self.assertEqual(
            trusted_source_url("http://new.xianbao.fun/haodan/123.html?utm_source=x"),
            {"url": "https://new.xianbao.fun/haodan/123.html", "article_id": "123", "source_kind": "xianbao"},
        )
        self.assertIsNone(trusted_source_url("http://new.xianbao.fun/haodan/1.html#frag"))
        self.assertEqual(build_identity_key(url="http://www.smzdm.com/p/456/"), "smzdm:456")
        self.assertEqual(identity_from_deal(_deal(url="http://www.smzdm.com/p/456/")), "smzdm:456")
        self.assertEqual(
            identity_from_deal(_deal(url="http://new.xianbao.fun/haodan/123.html")), "xb:123"
        )

        async def run_public_fetch() -> None:
            def handler(req: httpx.Request) -> httpx.Response:
                path = req.url.path
                if path == "/api/v1/article":
                    return httpx.Response(200, json={
                        "code": 0,
                        "data": {"article": {
                            "id": "123", "title": "T", "price": 1.0,
                            "url": "http://new.xianbao.fun/haodan/123.html",
                        }},
                    })
                return httpx.Response(404, json={"code": 1})

            client = XianbaoPublicClient(transport=httpx.MockTransport(handler))
            try:
                art = await client.fetch_article("123")
                self.assertEqual(art["url"], "https://new.xianbao.fun/haodan/123.html")
                # Over-limit URL is dropped whole, never truncated with ellipsis.
                def handler_long(req: httpx.Request) -> httpx.Response:
                    return httpx.Response(200, json={
                        "code": 0,
                        "data": {"article": {
                            "id": "124", "title": "保留标题",
                            "url": "http://new.xianbao.fun/haodan/" + "9" * 600,
                        }},
                    })
                c2 = XianbaoPublicClient(transport=httpx.MockTransport(handler_long))
                try:
                    art2 = await c2.fetch_article("124")
                    self.assertEqual(art2["url"], "")
                    self.assertEqual(art2["title"], "保留标题")
                finally:
                    await c2.aclose()
            finally:
                await client.aclose()

        asyncio.run(run_public_fetch())

    def test_row_and_webhook_radar_accept_http_official_after_upgrade(self) -> None:
        cand = main.StealRadarManager._rank_item_to_candidate(
            {"title": "伊利 纯牛奶 大漏 9.9元",
             "url": "http://new.xianbao.fun/haodan/123.html",
             "published_at": T0},
            now=T0,
        )
        self.assertIsNotNone(cand)
        self.assertEqual(cand["url"], "https://new.xianbao.fun/haodan/123.html")
        self.assertEqual(cand["identity"], "xb:123")
        cand_smzdm = main.StealRadarManager._rank_item_to_candidate(
            {"title": "伊利 纯牛奶 大漏 9.9元",
             "url": "http://www.smzdm.com/p/456/",
             "published_at": T0},
            now=T0,
        )
        self.assertEqual(cand_smzdm["url"], "https://www.smzdm.com/p/456/")
        self.assertEqual(cand_smzdm["identity"], "smzdm:456")


class OldIdentityAndBuyLinkTests(unittest.TestCase):
    def test_radar_and_watch_legacy_url_hash_compatibility(self) -> None:
        tmp = _tempdir(self)
        db = str(tmp / "dedup.db")
        init_db(db)
        legacy_seen = radar_canonical_identity_for_url("http://www.smzdm.com/p/456/")
        legacy_claim = radar_canonical_identity_for_url("http://www.smzdm.com/p/789/")
        legacy_old_base = watch_canonical_identity_for_url("http://www.smzdm.com/p/321/")
        with closing(connect(db)) as conn:
            conn.execute(
                "INSERT INTO alert_dedup(dedup_key,last_unit_price,last_pushed_at) VALUES (?,?,?)",
                (STEAL_SEEN_PREFIX + legacy_seen, None, T0),
            )
            conn.execute(
                "INSERT INTO alert_dedup(dedup_key,last_unit_price,last_pushed_at) VALUES (?,?,?)",
                ("steal_claim:" + legacy_claim, 123.0, T0 + 120),
            )
            conn.commit()
        self.assertTrue(is_steal_seen(db, "smzdm:456"))
        self.assertIsNone(acquire_steal_claim(db, "smzdm:789", T0, ttl_seconds=60))
        holder = acquire_steal_claim(db, "smzdm:555", T0, ttl_seconds=60)
        self.assertIsNotNone(holder)
        # A legacy seen row blocks reserve before any LLM/eval quota is spent.
        with closing(connect(db)) as conn:
            conn.execute(
                "INSERT INTO alert_dedup(dedup_key,last_unit_price,last_pushed_at) VALUES (?,?,?)",
                (STEAL_SEEN_PREFIX + radar_canonical_identity_for_url(
                    "http://www.smzdm.com/p/555/"), None, T0),
            )
            conn.commit()
        res = reserve_steal_eval(
            db, identity="smzdm:555", holder=holder, day="2027-01-15",
            eval_cap=2, push_cap=2, llm_cap=2, now=T0,
        )
        self.assertFalse(res["ok"])
        self.assertEqual(res["reason"], "seen")
        counts = steal_daily_counts(db, T0)
        self.assertEqual(counts["eval_count"], 0)
        self.assertEqual(counts["push_count"], 0)
        with closing(connect(db)) as conn:
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM llm_usage").fetchone()[0], 0)
        # Confirm also checks legacy seen and releases claim.
        holder2 = acquire_steal_claim(db, "smzdm:556", T0, ttl_seconds=60)
        with closing(connect(db)) as conn:
            conn.execute(
                "INSERT INTO alert_dedup(dedup_key,last_unit_price,last_pushed_at) VALUES (?,?,?)",
                (STEAL_SEEN_PREFIX + radar_canonical_identity_for_url(
                    "http://www.smzdm.com/p/556/"), None, T0),
            )
            conn.commit()
        rconf = confirm_steal_push(
            db, identity="smzdm:556", holder=holder2, day="2027-01-15",
            push_cap=2, chat_id=OWNER, now=T0, expires_at=T0 + 7200,
            html_text="x", reply_markup_json=None, allowed=True,
        )
        self.assertFalse(rconf["ok"])
        self.assertEqual(rconf["reason"], "seen")
        # Watch old url:<hash> identity resolves for new smzdm:<id> items.
        w = add_watch(db, "咖啡豆", 5000, T0)["watch"]
        with closing(connect(db)) as conn:
            conn.execute(
                "INSERT OR IGNORE INTO watch_seen(seen_key,watch_id,first_seen_at,last_seen_at,last_price_cents,notified_at) "
                "VALUES (?,?,?,NULL,NULL,?)",
                (f"watch:{w['id']}:{legacy_old_base}", w["id"], T0, T0),
            )
            conn.commit()
        row = get_watch_seen(db, w["id"], "smzdm:321")
        self.assertIsNotNone(row)
        self.assertFalse(claim_watch_seen(db, w["id"], "smzdm:321", T0 + 1))

    def test_http_https_parse_and_buy_chain_blb_rules(self) -> None:
        http_deal = parse_xianbao_payload({
            "title": "同帖 9.9元", "price_raw": "9.9",
            "url": "http://www.smzdm.com/p/12345/",
        })
        https_deal = parse_xianbao_payload({
            "title": "同帖 9.9元", "price_raw": "9.9",
            "url": "https://www.smzdm.com/p/12345/",
        })
        self.assertEqual(http_deal.url, https_deal.url)
        k1 = build_fingerprint_key("同帖", "", "", "9.9", fallback_url=http_deal.url)
        k2 = build_fingerprint_key("同帖", "", "", "9.9", fallback_url=https_deal.url)
        self.assertEqual(k1, k2)
        # Pre-seeded legacy raw fallback key with HTTP URL also matches the HTTPS parse.
        raw_legacy = build_fingerprint_key(
            "", "", "", "", fallback_url="http://www.smzdm.com/p/12345/"
        )
        raw_new = build_fingerprint_key(
            "", "", "", "", fallback_url=https_deal.url
        )
        self.assertEqual(raw_legacy, raw_new)
        # Credit to a different xianbao article ID is distinct; same ID HTTP/HTTPS is same.
        self.assertEqual(
            identity_from_deal(_deal(url="http://new.xianbao.fun/haodan/123.html")),
            identity_from_deal(_deal(url="https://new.xianbao.fun/haodan/123.html")),
        )
        self.assertNotEqual(
            identity_from_deal(_deal(url="https://new.xianbao.fun/haodan/123.html")),
            identity_from_deal(_deal(url="https://new.xianbao.fun/haodan/124.html")),
        )
        # Buy link priority, HTTP buy rejected/fallback to upgraded source, BLB source only.
        normal = _snap(
            buy_url="https://u.jd.com/abc",
            source_url="http://www.smzdm.com/p/900000001/",
        )
        self.assertEqual(select_wecom_link(normal), "https://u.jd.com/abc")
        self.assertEqual(
            render_wecom_product_card(normal, photo_enabled=False)["url"],
            "https://u.jd.com/abc",
        )
        http_buy = _snap(
            buy_url="http://u.jd.com/abc",
            source_url="http://www.smzdm.com/p/900000001/",
        )
        self.assertEqual(
            render_wecom_product_card(http_buy, photo_enabled=False)["url"],
            "https://www.smzdm.com/p/900000001/",
        )
        blb = _snap(
            tier="below_lower_bound", card_kind="below_lower_bound",
            buy_url="https://u.jd.com/abc",
            source_url="http://www.smzdm.com/p/900000001/",
        )
        self.assertEqual(
            render_wecom_product_card(blb, photo_enabled=False)["url"],
            "https://www.smzdm.com/p/900000001/",
        )
        # HTTP xianbao watch source upgrades in WeCom watch card, buy stays ignored.
        wcard = render_wecom_watch_card(
            title="咖啡豆", price_cents=100, source_text="线报",
            url="http://new.xianbao.fun/haodan/9.html",
        )
        self.assertEqual(wcard["url"], "https://new.xianbao.fun/haodan/9.html")


class WeComCopyTests(unittest.TestCase):
    def test_new_copy_and_budget_priority(self) -> None:
        snap = _snap(
            platform="", spec_summary="", how_to_buy="",
            cash_total_cents=None, effective_total_cents=None, effective_unit_price=None,
            standard_unit_label=UNIT, cohort_days=0, cohort_median_unit=None,
            cold_baseline_unit=4.9, risk_flags_json=json.dumps(["调理拼接肉"], ensure_ascii=False),
            size_missing_warning=1,
        )
        desc = render_wecom_product_card(snap, photo_enabled=False)["description"]
        self.assertIn(
            "▸ 冷启动参考：低于品类常识好价线 ¥4.90/斤（本地账本积累中）", desc
        )
        self.assertIn("⚠️ 原文未标抽纸尺寸，请点开确认大小", desc)
        self.assertIn("⚠️ 调理拼接肉", desc)
        self.assertLessEqual(len(desc.encode("utf-8")), 512)
        # Risk warnings preserved under tight budget; cold line omitted whole if it cannot fit.
        long_region = "限区" * 80
        tight = _snap(
            platform="平" * 40, spec_summary="规" * 100,
            cash_total_cents=3990, effective_total_cents=3990, effective_unit_price=3.99,
            standard_unit_label=UNIT, rebate_desc="说" * 80, rebate_points_text="积" * 80,
            rebate_cash_cents=0, region_text=long_region, region_warning=1,
            risk_flags_json=json.dumps(["调理拼接肉"], ensure_ascii=False),
            size_missing_warning=1, cohort_days=30, cohort_median_unit=4.2,
            cold_baseline_unit=4.5, how_to_buy="买" * 200, buy_steps_json=None,
        )
        tight_desc = render_wecom_product_card(
            tight, photo_enabled=False, benchmark={"local_days": 10, "median_unit": 4.1},
        )["description"]
        self.assertLessEqual(len(tight_desc.encode("utf-8")), 512)
        self.assertIn("⚠️ 调理拼接肉", tight_desc)
        self.assertIn("⚠️ 原文未标抽纸尺寸，请点开确认大小", tight_desc)
        self.assertIn("⚠️ 限区：", tight_desc)
        self.assertNotIn("▸ 冷启动参考", tight_desc)
        self.assertNotIn("本地账本", tight_desc)
        self.assertNotIn("▸ 怎么买：", tight_desc)
        self.assertIn("券后实付 ¥39.90", tight_desc)
        # No dangling/partial amount or parentheses, and display order 1..5.
        self.assertNotIn("（¥", tight_desc)
        self.assertNotIn("▸ 参考", tight_desc)


class WeComCoverValidTests(unittest.IsolatedAsyncioTestCase):
    def test_unwrap_four_proxy_hosts_and_dimension_boundaries(self) -> None:
        from urllib.parse import quote
        inner_paths = [
            "https://y.zdmimg.com/a.jpg",
            "https://q.zdmimg.com/b.JPEG",
            "https://zdmimg.com/c.PNG",
            "https://y.zdmimg.com/d.webp",
            "https://y.zdmimg.com/e.WeBp?x=1",
            "https://y.zdmimg.com/imgs/cover.jpg_wd320.jpg",
        ]
        for host in sorted(WECOM_IMAGE_PROXY_HOSTS):
            for inner in inner_paths:
                proxy = f"https://{host}/net/a/04/link?url={quote(inner, safe='')}"
                self.assertEqual(unwrap_trusted_wecom_image_url(proxy), inner)
        for direct in (
            "https://l.guangdiu.com/cover.jpg",
            "https://l.guangdiu.com/cover.webp",
            "https://l.guangdiu.com/cover",
            "https://y.zdmimg.com/a.WeBp?x=1",
            "https://img14.360buyimg.com/n1/cover.webp",
            "https://img.alicdn.com/cover.jpg",
        ):
            self.assertEqual(unwrap_trusted_wecom_image_url(direct), direct)
        for bad_inner in (
            "https://img14.360buyimg.com/a.jpg",
            "https://img.alicdn.com/a.jpg",
            "https://y.zdmimg.com/a.gif",
            "https://y.zdmimg.com/a",
        ):
            proxy = f"https://img01.sogoucdn.com/net/a/04/link?url={quote(bad_inner, safe='')}"
            self.assertIsNone(unwrap_trusted_wecom_image_url(proxy), bad_inner)
        for url in (
            "https://l.guangdiu.com/cover.jpg",
            "https://zdmimg.com/a.webp",
            "https://y.zdmimg.com/a.webp",
            "https://360buyimg.com/a.jpg",
            "https://img14.360buyimg.com/a.png",
            "https://alicdn.com/a.jpg",
            "https://img.alicdn.com/a.jpg",
            "https://gw.alicdn.com/a.webp",
            "https://IMG14.360BUYIMG.COM/a.jpg",
        ):
            self.assertTrue(wecom_webhook_direct_image_allowed(url), url)
        for url in (
            "https://360buyimg.com.evil.com/a.jpg",
            "https://alicdn.com.evil.com/a.jpg",
            "https://not360buyimg.com/a.jpg",
            "https://badalicdn.com/a.jpg",
            "https://img.example.com/a.jpg",
            "https://v.yuebuy.cn/a.jpg",
        ):
            self.assertFalse(wecom_webhook_direct_image_allowed(url), url)
        for mime in ("image/jpeg", "image/png", "image/webp"):
            for w, h in ((200, 200), (300, 400), (480, 200), (640, 640)):
                self.assertTrue(image_dimensions_ok(
                    SimpleNamespace(mime=mime, width=w, height=h)
                ), (mime, w, h))
        for kw in (
            dict(mime="image/webp", width=500, height=1200),
            dict(mime="image/webp", width=199, height=640),
            dict(mime="image/webp", width=640, height=199),
            dict(mime="image/jpeg", width=199, height=640),
            dict(mime="image/gif", width=640, height=640),
            dict(mime="image/svg+xml", width=640, height=640),
            dict(mime="image/x-icon", width=640, height=640),
            dict(mime="image/jpeg", width=True, height=640),
            dict(mime="image/jpeg", width=640.5, height=640),
            dict(mime="image/jpeg", width=float("nan"), height=640),
            dict(mime="image/jpeg", width=640, height=float("inf")),
            dict(mime="image/webp", width=640, height=640, extra="skip"),
        ):
            if "extra" in kw:
                kw.pop("extra")
                self.assertFalse(image_dimensions_ok(
                    SimpleNamespace(mime="image/png", width=1024, height=400)
                ))
                continue
            self.assertFalse(image_dimensions_ok(SimpleNamespace(**kw)), kw)
        self.assertFalse(image_dimensions_ok(
            SimpleNamespace(mime="image/webp", height=640)
        ))
        self.assertEqual(detect_image_type(_webp_lossy_bytes(320, 320)), "image/webp")
        self.assertEqual(read_image_dimensions(_webp_lossy_bytes(320, 320), "image/webp"), (320, 320))
        self.assertEqual(detect_image_type(_webp_lossless_bytes(300, 400)), "image/webp")
        self.assertEqual(read_image_dimensions(_webp_lossless_bytes(300, 400), "image/webp"), (300, 400))

    async def test_main_integration_valid_direct_and_proxy_with_real_bytes(self) -> None:
        tmp = _tempdir(self)
        db = str(tmp / "cover.db")
        init_db(db)
        requests: list[str] = []

        def handler(req: httpx.Request) -> httpx.Response:
            url = str(req.url)
            requests.append(url)
            if "www.smzdm.com/p/" in url:
                return httpx.Response(404, text="not found")
            if "l.guangdiu.com/cover.png" in url:
                return httpx.Response(200, content=_png_bytes(640, 640),
                                      headers={"content-type": "image/png"})
            if "img01.sogoucdn.com" in url:
                return httpx.Response(200, content=_jpeg_bytes(640, 640),
                                      headers={"content-type": "image/jpeg"})
            if "y.zdmimg.com/imgs/cover.png" in url:
                return httpx.Response(200, content=_png_bytes(300, 400),
                                      headers={"content-type": "image/png"})
            return httpx.Response(404, text="missing")

        fetcher = MediaFetcher(
            transport=httpx.MockTransport(handler),
            resolver=lambda host: ["93.184.216.34"],
        )
        self.addAsyncCleanup(fetcher.aclose)

        class FakeDeepSeek:
            model = "fake"
            current = _analysis()

            async def analyze(self, deal, quota_check=None):
                return self.current

        rules = load_rules(DEFAULT_RULES_EXAMPLE)
        # Use qualifying synthetic quotes so these tests reach the public image path.
        rules.cold_start_baselines[f"{CAT}|{UNIT}"] = 100.0
        snap_rules = _snapshot(rules)
        settings = _settings(tmp, db_path=db, enable_photo_cards=True)
        deepseek = FakeDeepSeek()
        app = SimpleNamespace(state=SimpleNamespace(
            settings=settings, deepseek=deepseek, xianbao_client=None,
            xianbao_public=None, rules=rules, media_fetcher=fetcher,
            dispatcher=None, bot=None, dairy_import_only=False,
            wecom_client=object(),
        ))

        async def run_event(url: str, images: list[str], event_id: int,
                            *, series: str = "猪肉水饺", price: float = 11.67) -> dict:
            deepseek.current = _analysis(
                series_or_product=series, final_cash_price=price,
                evidence_quotes=[f"{price}元"],
            )
            payload = {
                "title": f"三全 {series} 500g {price}元",
                "summary": f"实付{price}元",
                "price_raw": str(price), "history_low": "历史低价",
                "url": url, "images": images,
            }
            deal = parse_xianbao_payload(payload)
            insert_event(
                db, deal=deal, decision=DECISION_PENDING,
                reason="pending_llm;prefilter:none", now=T0,
            )
            await main._process_pending_event(app, event_id, rules_snapshot=snap_rules)
            with closing(connect(db)) as conn:
                row = dict(conn.execute(
                    "SELECT * FROM notify_queue WHERE event_id=? AND kind LIKE 'wecom:%' ORDER BY id DESC",
                    (event_id,),
                ).fetchone())
                primary = dict(conn.execute(
                    "SELECT * FROM notify_queue WHERE event_id=? AND kind='normal' ORDER BY id DESC",
                    (event_id,),
                ).fetchone())
                snap_row = dict(conn.execute(
                    "SELECT * FROM card_snapshots WHERE event_id=?", (event_id,),
                ).fetchone())
            meta = json.loads(row["reply_markup_json"])["wecom"]
            return {"wecom": meta, "primary": primary, "snapshot": snap_row}

        direct_url = "https://l.guangdiu.com/cover.png"
        res = await run_event("https://www.smzdm.com/p/900000001/", [direct_url], 1)
        self.assertEqual(res["wecom"]["msgtype"], "news")
        self.assertEqual(res["wecom"]["picurl"], direct_url)
        self.assertEqual(res["snapshot"]["main_image_url"], direct_url)
        direct_requests = [u for u in requests if "l.guangdiu.com/cover.png" in u]
        self.assertEqual(len(direct_requests), 1)

        proxy_inner = "https://y.zdmimg.com/imgs/cover.png"
        from urllib.parse import quote
        proxy_url = (
            "https://img01.sogoucdn.com/net/a/04/link?url="
            + quote(proxy_inner, safe="")
        )
        requests.clear()
        res_proxy = await run_event(
            "https://www.smzdm.com/p/900000002/", [proxy_url], 2,
            series="猪肉馄饨", price=12.34,
        )
        self.assertEqual(res_proxy["wecom"]["msgtype"], "news")
        self.assertEqual(res_proxy["wecom"]["picurl"], proxy_inner)
        self.assertEqual(res_proxy["snapshot"]["main_image_url"], proxy_url)
        self.assertEqual(res_proxy["primary"]["kind"], "normal")
        # TG cache keeps proxy object; verified inner cache is separate and reused.
        self.assertIsNotNone(fetcher.get_cached_image(proxy_url))
        self.assertEqual(len(fetcher._verified_wecom_image_cache), 1)
        self.assertEqual(fetcher.get_cached_image(proxy_url).url, proxy_url)
        direct_hits_before = len([u for u in requests if proxy_inner in u])
        proxy_hits_before = len([u for u in requests if "img01.sogoucdn.com" in u])
        res_proxy2 = await run_event(
            "https://www.smzdm.com/p/900000003/", [proxy_url], 3,
            series="猪肉煎饺", price=13.34,
        )
        self.assertEqual(res_proxy2["wecom"]["msgtype"], "news")
        self.assertEqual(
            len([u for u in requests if proxy_inner in u]), direct_hits_before
        )
        self.assertEqual(
            len([u for u in requests if "img01.sogoucdn.com" in u]), proxy_hits_before
        )

    async def test_webp_proxy_inner_real_download_and_final_request_body(self) -> None:
        from urllib.parse import quote

        tmp = _tempdir(self)
        db = str(tmp / "webp_proxy.db")
        init_db(db)
        requests: list[str] = []
        inner_zero = "https://y.zdmimg.com/legacy-zero.webp"
        inner_tall = "https://y.zdmimg.com/tall.webp"
        inner_short = "https://y.zdmimg.com/short.webp"

        def handler(req: httpx.Request) -> httpx.Response:
            url = str(req.url)
            requests.append(url)
            if "www.smzdm.com/p/" in url:
                return httpx.Response(404, text="not found")
            if "img01.sogoucdn.com" in url:
                return httpx.Response(
                    200, content=_jpeg_bytes(320, 320),
                    headers={"content-type": "image/jpeg"},
                )
            if url == "https://y.zdmimg.com/cover.jpg_wd320.jpg":
                return httpx.Response(
                    200, content=_webp_lossy_bytes(320, 320),
                    headers={"content-type": "image/webp"},
                )
            if url == "https://y.zdmimg.com/a.webp":
                return httpx.Response(
                    200, content=_webp_lossy_bytes(640, 640),
                    headers={"content-type": "image/webp"},
                )
            if url == "https://y.zdmimg.com/a.WeBp?x=1":
                return httpx.Response(
                    200, content=_webp_lossless_bytes(300, 400),
                    headers={"content-type": "image/webp"},
                )
            if url == inner_zero:
                # Legacy all-zero VP8X sample parses as 1x1 and must stay negative.
                return httpx.Response(
                    200,
                    content=b"RIFF\x00\x00\x00\x00WEBPVP8X" + b"\x00" * 30,
                    headers={"content-type": "image/webp"},
                )
            if url == inner_tall:
                return httpx.Response(
                    200, content=_webp_lossless_bytes(500, 1200),
                    headers={"content-type": "image/webp"},
                )
            if url == inner_short:
                return httpx.Response(
                    200, content=_webp_lossy_bytes(199, 640),
                    headers={"content-type": "image/webp"},
                )
            return httpx.Response(404, text="missing")

        fetcher = MediaFetcher(
            transport=httpx.MockTransport(handler),
            resolver=lambda host: ["93.184.216.34"],
        )
        self.addAsyncCleanup(fetcher.aclose)

        class FakeDeepSeek:
            model = "fake"
            current = _analysis()

            async def analyze(self, deal, quota_check=None):
                return self.current

        rules = load_rules(DEFAULT_RULES_EXAMPLE)
        # Use qualifying synthetic quotes so these tests reach the public image path.
        rules.cold_start_baselines[f"{CAT}|{UNIT}"] = 100.0
        snap_rules = _snapshot(rules)
        settings = _settings(tmp, db_path=db, enable_photo_cards=True)
        deepseek = FakeDeepSeek()
        app = SimpleNamespace(state=SimpleNamespace(
            settings=settings, deepseek=deepseek, xianbao_client=None,
            xianbao_public=None, rules=rules, media_fetcher=fetcher,
            dispatcher=None, bot=None, dairy_import_only=False,
            wecom_client=object(),
        ))

        async def run_event(image_url: str, series: str, price: float) -> tuple[dict, dict, dict]:
            deepseek.current = _analysis(
                series_or_product=series, final_cash_price=price,
                evidence_quotes=[f"{price}元"],
            )
            payload = {
                "title": f"三全 {series} 500g {price}元",
                "summary": f"实付{price}元",
                "price_raw": str(price), "history_low": "历史低价",
                "url": f"https://www.smzdm.com/p/{900100000 + len(requests)}/",
                "images": [image_url],
            }
            deal = parse_xianbao_payload(payload)
            eid = insert_event(
                db, deal=deal, decision=DECISION_PENDING,
                reason="pending_llm;prefilter:none", now=T0,
            )
            await main._process_pending_event(app, int(eid), rules_snapshot=snap_rules)
            with closing(connect(db)) as conn:
                row = dict(conn.execute(
                    "SELECT * FROM notify_queue WHERE event_id=? AND kind LIKE 'wecom:%' ORDER BY id DESC",
                    (eid,),
                ).fetchone())
                primary = dict(conn.execute(
                    "SELECT * FROM notify_queue WHERE event_id=? AND kind='normal' ORDER BY id DESC",
                    (eid,),
                ).fetchone())
                snap_row = dict(conn.execute(
                    "SELECT * FROM card_snapshots WHERE event_id=?", (eid,),
                ).fetchone())
            meta = json.loads(row["reply_markup_json"])["wecom"]
            return meta, primary, snap_row

        cases = [
            ("https://y.zdmimg.com/cover.jpg_wd320.jpg", "猪肉水饺", 11.67, (320, 320)),
            ("https://y.zdmimg.com/a.webp", "猪肉馄饨", 12.34, (640, 640)),
            ("https://y.zdmimg.com/a.WeBp?x=1", "猪肉煎饺", 13.34, (300, 400)),
        ]
        metas: list[dict] = []
        for inner, series, price, dims in cases:
            proxy_url = "https://img01.sogoucdn.com/net/a/04/link?url=" + quote(inner, safe="")
            before = len(requests)
            meta, primary, snap_row = await run_event(proxy_url, series, price)
            scene_requests = requests[before:]
            self.assertEqual(meta["msgtype"], "news", inner)
            self.assertEqual(meta["picurl"], inner)
            self.assertEqual(primary["kind"], "normal")
            self.assertEqual(snap_row["main_image_url"], proxy_url)
            self.assertEqual(
                sum(1 for u in scene_requests if u.startswith("https://img01.sogoucdn.com/")),
                1,
            )
            self.assertIn(inner, scene_requests)
            cached = fetcher.get_cached_image(proxy_url)
            self.assertIsNotNone(cached)
            self.assertEqual(cached.url, proxy_url)
            self.assertEqual(detect_image_type(cached.content), "image/jpeg")
            self.assertEqual((cached.width, cached.height), (320, 320))
            self.assertNotIn(proxy_url, fetcher._verified_wecom_image_cache)
            verified = fetcher._verified_wecom_image_cache.get(inner)
            self.assertIsNotNone(verified, inner)
            self.assertEqual(verified.mime, "image/webp")
            self.assertEqual((verified.width, verified.height), dims)
            metas.append(meta)

        sent_bodies: list[dict] = []

        def wecom_handler(req: httpx.Request) -> httpx.Response:
            if req.url.path.endswith("/cgi-bin/gettoken"):
                return httpx.Response(
                    200, json={"errcode": 0, "access_token": "tok", "expires_in": 7200}
                )
            sent_bodies.append(json.loads(req.content.decode("utf-8")))
            return httpx.Response(200, json={"errcode": 0})

        client = WeComClient(
            corp_id=CORP, agent_id=AGENT, secret=SECRET, to_users=USERS,
            transport=httpx.MockTransport(wecom_handler),
        )
        self.addAsyncCleanup(client.aclose)
        for meta in metas:
            outcome = await client.send_card(meta)
            self.assertEqual(outcome["category"], "ok")
        self.assertEqual(len(sent_bodies), len(cases))
        for body, (inner, _series, _price, _dims) in zip(sent_bodies, cases):
            self.assertEqual(body["msgtype"], "news")
            article = body["news"]["articles"][0]
            self.assertEqual(article["picurl"], inner)
            self.assertEqual(body["enable_duplicate_check"], 1)
            self.assertEqual(body["duplicate_check_interval"], 7200)

        # Invalid WebP dimensions / legacy all-zero VP8X still keep the text task,
        # keep TG proxy image and downgrade only the WeCom card to textcard.
        for bad_inner, series, price in (
            (inner_zero, "猪肉蒸饺", 14.34),
            (inner_tall, "猪肉锅贴", 15.34),
            (inner_short, "猪肉烧卖", 16.34),
        ):
            proxy_url = "https://img01.sogoucdn.com/net/a/04/link?url=" + quote(bad_inner, safe="")
            meta, primary, snap_row = await run_event(proxy_url, series, price)
            self.assertEqual(meta["msgtype"], "textcard", bad_inner)
            self.assertNotIn("picurl", meta)
            self.assertEqual(primary["kind"], "normal")
            self.assertEqual(snap_row["main_image_url"], proxy_url)
            cached = fetcher.get_cached_image(proxy_url)
            self.assertIsNotNone(cached)
            self.assertEqual(cached.url, proxy_url)

    async def test_webhook_direct_jd_ali_hosts_integration_and_rejections(self) -> None:
        from urllib.parse import quote

        tmp = _tempdir(self)
        db = str(tmp / "jd_ali.db")
        init_db(db)
        requests: list[str] = []
        assets = {
            "https://img14.360buyimg.com/n1/800.png": (_png_bytes(800, 800), "image/png"),
            "https://img.alicdn.com/img/640.jpg": (_jpeg_bytes(640, 640), "image/jpeg"),
            "https://gw.alicdn.com/img/300x400.png": (_png_bytes(300, 400), "image/png"),
            "https://360buyimg.com/img/640.jpg": (_jpeg_bytes(640, 640), "image/jpeg"),
            "https://alicdn.com/img/480x200.png": (_png_bytes(480, 200), "image/png"),
            "https://l.guangdiu.com/cover.jpg": (_jpeg_bytes(640, 640), "image/jpeg"),
            "https://y.zdmimg.com/direct.png": (_png_bytes(300, 400), "image/png"),
            "https://img30.360buyimg.com/img/cover.webp": (
                _webp_lossy_bytes(640, 640), "image/webp"
            ),
        }

        def handler(req: httpx.Request) -> httpx.Response:
            url = str(req.url)
            requests.append(url)
            if "www.smzdm.com/p/" in url:
                return httpx.Response(404, text="not found")
            if url in assets:
                content, mime = assets[url]
                return httpx.Response(200, content=content, headers={"content-type": mime})
            # Keep TG webhook download working for unknown/hostile hosts so the
            # WeCom rejection is exercised at the final allowlist layer.
            return httpx.Response(
                200, content=_jpeg_bytes(640, 640),
                headers={"content-type": "image/jpeg"},
            )

        fetcher = MediaFetcher(
            transport=httpx.MockTransport(handler),
            resolver=lambda host: ["93.184.216.34"],
        )
        self.addAsyncCleanup(fetcher.aclose)

        class FakeDeepSeek:
            model = "fake"
            current = _analysis()

            async def analyze(self, deal, quota_check=None):
                return self.current

        rules = load_rules(DEFAULT_RULES_EXAMPLE)
        # Use qualifying synthetic quotes so these tests reach the public image path.
        rules.cold_start_baselines[f"{CAT}|{UNIT}"] = 100.0
        snap_rules = _snapshot(rules)
        settings = _settings(tmp, db_path=db, enable_photo_cards=True)
        settings_off = _settings(tmp, db_path=db, enable_photo_cards=False)
        deepseek = FakeDeepSeek()
        app = SimpleNamespace(state=SimpleNamespace(
            settings=settings, deepseek=deepseek, xianbao_client=None,
            xianbao_public=None, rules=rules, media_fetcher=fetcher,
            dispatcher=None, bot=None, dairy_import_only=False,
            wecom_client=object(),
        ))
        app_off = SimpleNamespace(state=SimpleNamespace(
            settings=settings_off, deepseek=deepseek, xianbao_client=None,
            xianbao_public=None, rules=rules, media_fetcher=fetcher,
            dispatcher=None, bot=None, dairy_import_only=False,
            wecom_client=object(),
        ))
        event_seq = [0]

        async def run_event(
            image_url: str, series: str, price: float, *, app_obj=app
        ) -> tuple[dict, dict, dict]:
            event_seq[0] += 1
            deepseek.current = _analysis(
                series_or_product=series, final_cash_price=price,
                evidence_quotes=[f"{price}元"],
            )
            payload = {
                "title": f"三全 {series} 500g {price}元",
                "summary": f"实付{price}元",
                "price_raw": str(price), "history_low": "历史低价",
                "url": f"https://www.smzdm.com/p/{900300000 + event_seq[0]}/",
                "images": [image_url],
            }
            deal = parse_xianbao_payload(payload)
            eid = insert_event(
                db, deal=deal, decision=DECISION_PENDING,
                reason="pending_llm;prefilter:none", now=T0,
            )
            await main._process_pending_event(app_obj, int(eid), rules_snapshot=snap_rules)
            with closing(connect(db)) as conn:
                row = dict(conn.execute(
                    "SELECT * FROM notify_queue WHERE event_id=? AND kind LIKE 'wecom:%' ORDER BY id DESC",
                    (eid,),
                ).fetchone())
                primary = dict(conn.execute(
                    "SELECT * FROM notify_queue WHERE event_id=? AND kind='normal' ORDER BY id DESC",
                    (eid,),
                ).fetchone())
                snap_row = dict(conn.execute(
                    "SELECT * FROM card_snapshots WHERE event_id=?", (eid,),
                ).fetchone())
            meta = json.loads(row["reply_markup_json"])["wecom"]
            return meta, primary, snap_row

        metas: list[dict] = []
        for idx, url in enumerate(assets):
            before = len(requests)
            meta, primary, snap_row = await run_event(url, f"直链{idx}", 11.0 + idx)
            self.assertEqual(meta["msgtype"], "news", url)
            self.assertEqual(meta["picurl"], url)
            self.assertEqual(primary["kind"], "normal")
            self.assertEqual(snap_row["main_image_url"], url)
            self.assertEqual(
                sum(1 for u in requests[before:] if u == url), 1,
                f"direct image should be fetched once: {url}",
            )
            cached = fetcher.get_cached_image(url)
            self.assertIsNotNone(cached, url)
            self.assertEqual(cached.url, url)
            metas.append(meta)

        sent_bodies: list[dict] = []

        def wecom_handler(req: httpx.Request) -> httpx.Response:
            if req.url.path.endswith("/cgi-bin/gettoken"):
                return httpx.Response(
                    200, json={"errcode": 0, "access_token": "tok", "expires_in": 7200}
                )
            sent_bodies.append(json.loads(req.content.decode("utf-8")))
            return httpx.Response(200, json={"errcode": 0})

        client = WeComClient(
            corp_id=CORP, agent_id=AGENT, secret=SECRET, to_users=USERS,
            transport=httpx.MockTransport(wecom_handler),
        )
        self.addAsyncCleanup(client.aclose)
        for meta in metas:
            outcome = await client.send_card(meta)
            self.assertEqual(outcome["category"], "ok")
        self.assertEqual(
            [b["news"]["articles"][0]["picurl"] for b in sent_bodies],
            list(assets),
        )

        # Photo switch off keeps original behavior and performs no media request.
        off_url = "https://img14.360buyimg.com/n1/off.png"
        before = len(requests)
        meta_off, primary_off, _snap_off = await run_event(
            off_url, "关闭图片", 29.0, app_obj=app_off
        )
        self.assertEqual(meta_off["msgtype"], "textcard")
        self.assertNotIn("picurl", meta_off)
        self.assertEqual(primary_off["kind"], "normal")
        self.assertNotIn(off_url, requests[before:])

        # Unknown/subdomain-spoof hosts remain text-only; the normal TG task stays.
        for idx, url in enumerate((
            "https://360buyimg.com.evil.com/a.jpg",
            "https://alicdn.com.evil.com/a.jpg",
            "https://not360buyimg.com/a.jpg",
            "https://badalicdn.com/a.jpg",
            "https://img.example.com/a.jpg",
            "https://v.yuebuy.cn/a.jpg",
            "https://img14.360buyimg.com/n1/cover.gif",
        )):
            before = len(requests)
            meta, primary, snap_row = await run_event(url, f"拒绝{idx}", 31.0 + idx)
            self.assertEqual(meta["msgtype"], "textcard", url)
            self.assertNotIn("picurl", meta)
            self.assertEqual(primary["kind"], "normal", url)
            self.assertEqual(snap_row["main_image_url"], url)
            self.assertLessEqual(sum(1 for u in requests[before:] if u == url), 1)

        # Sogou inner pointing to JD/Ali is rejected before any inner GET.
        for idx, inner in enumerate((
            "https://img14.360buyimg.com/n1/800.png",
            "https://img.alicdn.com/img/640.jpg",
        )):
            proxy_url = "https://img01.sogoucdn.com/net/a/04/link?url=" + quote(inner, safe="")
            before = len(requests)
            meta, primary, snap_row = await run_event(
                proxy_url, f"代理拒绝{idx}", 41.0 + idx
            )
            self.assertEqual(meta["msgtype"], "textcard", inner)
            self.assertNotIn("picurl", meta)
            self.assertEqual(primary["kind"], "normal")
            self.assertEqual(snap_row["main_image_url"], proxy_url)
            scene = requests[before:]
            self.assertTrue(any("img01.sogoucdn.com" in u for u in scene))
            self.assertFalse(any(inner in u for u in scene), inner)


class WeComCoverInvalidTests(unittest.IsolatedAsyncioTestCase):
    def test_unwrap_invalid_matrix_and_metadata_errors(self) -> None:
        inner_good = "https://y.zdmimg.com/a.jpg"
        from urllib.parse import quote
        good_proxy = f"https://img01.sogoucdn.com/net/a/04/link?url={quote(inner_good, safe='')}"
        self.assertEqual(unwrap_trusted_wecom_image_url(good_proxy), inner_good)
        bad = [
            "",
            "http://y.zdmimg.com/a.jpg",
            "https://user:pass@y.zdmimg.com/a.jpg",
            "https://y.zdmimg.com:8443/a.jpg",
            "https://y.zdmimg.com/a.gif",
            "https://y.zdmimg.com/a.svg",
            "https://y.zdmimg.com/a.ico",
            "https://y.zdmimg.com/a.txt",
            "https://y.zdmimg.com/a%2egif",
            "https://y.zdmimg.com/a.gif?x=.jpg",
            "https://y.zdmimg.com/a.jpg?token=x",
            "https://y.zdmimg.com/a.jpg?url=https%3A%2F%2Fevil.example",
            "https://y.zdmimg.com/a.webp?next=https%3A%2F%2Fevil.example",
            "https://y.zdmimg.com/a.jpg#frag",
            "https://y.zdmimg.com/../a.jpg",
            "https://y.zdmimg.com/%2e%2e/a.jpg",
            "https://y.zdmimg.com/a.jpg ",
            "https://y.zdmimg.com/" + "a" * 2050 + ".jpg",
            "https://img05.sogoucdn.com/net/a/link?url=" + quote(inner_good, safe=""),
            "https://img01.sogoucdn.com/net/a/link",
            "https://img01.sogoucdn.com/net/a/link?url=",
            "https://img01.sogoucdn.com/net/a/link?url=" + quote(inner_good, safe="") + "&url=",
            "https://img01.sogoucdn.com/net/a/link?url=" + quote(inner_good, safe="") + "&u=x",
            "https://img01.sogoucdn.com/net/a/link?url=" + quote(inner_good, safe="") + "&next=/x",
            "https://img01.sogoucdn.com/net/a/link?url=" + quote(inner_good, safe="") + "&token=x",
            "https://img01.sogoucdn.com/net/a/link?%75rl=" + quote(inner_good, safe="") + "&url=",
            "https://img01.sogoucdn.com/net/a/link?url=" + quote("https://zdmimg.com.evil.com/a.jpg", safe=""),
            "https://img01.sogoucdn.com/net/a/link?url=" + quote("https://y.zdmimg.com/a.gif", safe=""),
            "https://img01.sogoucdn.com/net/a/link?url=" + quote("https://y.zdmimg.com/a.svg", safe=""),
            "https://img01.sogoucdn.com/net/a/link?url=" + quote("https://y.zdmimg.com/a.ico", safe=""),
            "https://img01.sogoucdn.com/net/a/link?url=" + quote("https://y.zdmimg.com/a.txt", safe=""),
            "https://img01.sogoucdn.com/net/a/link?url=" + quote("https://y.zdmimg.com/a", safe=""),
            "https://img01.sogoucdn.com/net/a/link?url=" + quote("https://img14.360buyimg.com/a.jpg", safe=""),
            "https://img01.sogoucdn.com/net/a/link?url=" + quote("https://img.alicdn.com/a.jpg", safe=""),
            "https://img01.sogoucdn.com/net/a/link?url=" + quote(
                "https://img01.sogoucdn.com/net/a/link?url=" + quote(inner_good, safe=""), safe=""
            ),
            "https://img01.sogoucdn.com/net/a/link?url=" + quote("https://y.zdmimg.com/a.jpg?x=%2520", safe=""),
        ]
        for url in bad:
            self.assertIsNone(unwrap_trusted_wecom_image_url(url), url)
        # Proxy dims vs final inner dims / final URL mismatch / detail collision.
        class Img:
            def __init__(self, url, mime="image/jpeg", width=640, height=640):
                self.url = url
                self.mime = mime
                self.width = width
                self.height = height

        snap_main_proxy = _snap(main_image_url=good_proxy, detail_image_url=None)
        snap_direct = _snap(main_image_url=inner_good, detail_image_url=None)
        proxy_img = Img(good_proxy, "image/jpeg", 640, 640)
        good_final = Img(inner_good, "image/png", 640, 640)
        self.assertEqual(
            render_wecom_product_card(
                snap_main_proxy, trusted_product_image=proxy_img,
                final_product_image=good_final, photo_enabled=True,
            )["msgtype"],
            "news",
        )
        for final_obj, snap_variant in (
            (Img(inner_good, "image/png", 500, 1200), snap_main_proxy),
            (Img(inner_good, "image/png", 1000, 300), snap_main_proxy),
            (Img("https://y.zdmimg.com/other.jpg", "image/png", 640, 640), snap_main_proxy),
            (None, snap_main_proxy),
            (proxy_img, snap_main_proxy),
            (good_final, _snap(main_image_url=good_proxy, detail_image_url=inner_good)),
        ):
            card = render_wecom_product_card(
                snap_variant, trusted_product_image=proxy_img,
                final_product_image=final_obj, photo_enabled=True,
            )
            self.assertEqual(card["msgtype"], "textcard")
            self.assertNotIn("picurl", card)
        # WebP final object is accepted at dimension boundaries, and rejects
        # extreme ratio / short-side samples while keeping text cards.
        webp_inner = "https://y.zdmimg.com/cover.webp"
        webp_proxy = "https://img01.sogoucdn.com/net/a/04/link?url=" + quote(webp_inner, safe="")
        snap_webp_proxy = _snap(main_image_url=webp_proxy, detail_image_url=None)
        webp_proxy_img = Img(webp_proxy, "image/jpeg", 320, 320)
        for width, height in ((200, 200), (300, 400), (480, 200)):
            card_webp = render_wecom_product_card(
                snap_webp_proxy, trusted_product_image=webp_proxy_img,
                final_product_image=Img(webp_inner, "image/webp", width, height),
                photo_enabled=True,
            )
            self.assertEqual(card_webp["msgtype"], "news")
            self.assertEqual(card_webp["picurl"], webp_inner)
        for width, height in ((500, 1200), (1000, 300), (199, 640), (640, 199)):
            card_webp_bad = render_wecom_product_card(
                snap_webp_proxy, trusted_product_image=webp_proxy_img,
                final_product_image=Img(webp_inner, "image/webp", width, height),
                photo_enabled=True,
            )
            self.assertEqual(card_webp_bad["msgtype"], "textcard")
            self.assertNotIn("picurl", card_webp_bad)
        # Proxy original metadata invalid too.
        for bad_proxy in (
            Img(good_proxy, "image/jpeg", 199, 640),
            Img(good_proxy, "image/gif", 640, 640),
            Img(good_proxy, "image/webp", 500, 1200),
            Img(good_proxy, "image/jpeg", 640, 640,),
        ):
            if bad_proxy.mime == "image/jpeg" and bad_proxy.width == 640:
                bad_proxy.width = True  # bool width rejected
            card = render_wecom_product_card(
                snap_main_proxy, trusted_product_image=bad_proxy,
                final_product_image=good_final, photo_enabled=True,
            )
            self.assertEqual(card["msgtype"], "textcard")
        # Direct fallback trusted remains compatible for existing trusted direct calls.
        direct_img = Img(inner_good, "image/png", 640, 640)
        self.assertEqual(
            render_wecom_product_card(
                snap_direct, trusted_product_image=direct_img, photo_enabled=True
            )["msgtype"],
            "news",
        )
        # BLB never gets picurl.
        blb = _snap(
            main_image_url=inner_good, detail_image_url=None,
            tier="below_lower_bound", card_kind="below_lower_bound",
        )
        blb_card = render_wecom_product_card(
            blb, trusted_product_image=direct_img, photo_enabled=True
        )
        self.assertEqual(blb_card["msgtype"], "textcard")
        self.assertNotIn("picurl", blb_card)

    async def test_strict_verification_failures_and_main_text_fallback(self) -> None:
        class SlowStream(httpx.AsyncByteStream):
            async def __aiter__(self):
                await asyncio.sleep(1.0)
                yield _jpeg_bytes(640, 640)

        def make_fetcher(handler, resolver=None, timeout=2.0, max_bytes=None):
            kwargs = dict(
                transport=httpx.MockTransport(handler),
                resolver=resolver or (lambda host: ["93.184.216.34"]),
                timeout=timeout,
                min_interval=0.0,
            )
            if max_bytes is not None:
                kwargs["max_image_bytes"] = max_bytes
            f = MediaFetcher(**kwargs)
            self.addAsyncCleanup(f.aclose)
            return f

        good_url = "https://y.zdmimg.com/a.jpg"
        # Non-zdmimg host / private DNS / DNS failure -> no request.
        asked: list[str] = []

        def handler(req):
            asked.append(str(req.url))
            return httpx.Response(200, content=_jpeg_bytes(640, 640),
                                  headers={"content-type": "image/jpeg"})

        f = make_fetcher(handler)
        self.assertIsNone(await f.verify_wecom_cover_image("https://evil.example/a.jpg"))
        self.assertIsNone(await f.verify_wecom_cover_image("https://y.zdmimg.com.evil.com/a.jpg"))
        self.assertEqual(asked, [])
        for resolver in (
            lambda host: ["127.0.0.1"],
            lambda host: ["10.0.0.5", "93.184.216.34"],
            lambda host: None,
            lambda host: [],
        ):
            fx = make_fetcher(handler, resolver=resolver)
            self.assertIsNone(await fx.verify_wecom_cover_image(good_url), resolver)
        self.assertEqual(asked, [])
        # 3xx / content type mismatch / unsupported types / unreadable / bad dimensions.
        for response in (
            httpx.Response(302, headers={"location": good_url}),
            httpx.Response(200, content=_jpeg_bytes(640, 640),
                           headers={"content-type": "image/png"}),
            # Declared JPEG but actual WebP must fail.
            httpx.Response(200, content=_webp_lossy_bytes(640, 640),
                           headers={"content-type": "image/jpeg"}),
            httpx.Response(200, content=_jpeg_bytes(640, 640),
                           headers={"content-type": "image/webp"}),
            httpx.Response(200, content=b"GIF89a" + b"\x00" * 30,
                           headers={"content-type": "image/gif"}),
            httpx.Response(200, content=b"<svg xmlns='http://www.w3.org/2000/svg'/>",
                           headers={"content-type": "image/svg+xml"}),
            httpx.Response(200, content=b"\x00\x00\x01\x00" + b"\x00" * 30,
                           headers={"content-type": "image/x-icon"}),
            # Truncated/unreadable WebP bytes.
            httpx.Response(200, content=b"RIFF\x10\x00\x00\x00WEBPVP8X" + b"\x00" * 8,
                           headers={"content-type": "image/webp"}),
            httpx.Response(200, content=b"\xff\xd8\xff\xd9",
                           headers={"content-type": "image/jpeg"}),
            httpx.Response(200, content=_jpeg_bytes(13000, 12000),
                           headers={"content-type": "image/jpeg"}),
        ):
            fx = make_fetcher(lambda req, r=response: r)
            self.assertIsNone(await fx.verify_wecom_cover_image(good_url))
        # Valid lossy/lossless WebP + JPEG-named wrapper serving WebP bytes succeed.
        for check_url, content in (
            ("https://y.zdmimg.com/a.webp", _webp_lossy_bytes(640, 640)),
            ("https://y.zdmimg.com/a.webp?x=1", _webp_lossless_bytes(300, 400)),
            ("https://y.zdmimg.com/cover.jpg_wd320.jpg", _webp_lossy_bytes(320, 320)),
        ):
            fx = make_fetcher(
                lambda req, c=content: httpx.Response(
                    200, content=c, headers={"content-type": "image/webp"}
                )
            )
            img = await fx.verify_wecom_cover_image(check_url)
            self.assertIsNotNone(img, check_url)
            self.assertEqual(img.mime, "image/webp")
            self.assertEqual(img.url, check_url)
        # Missing Content-Type relies on detected bytes (WebP accepted).
        fx = make_fetcher(
            lambda req: httpx.Response(200, content=_webp_lossy_bytes(640, 640))
        )
        img = await fx.verify_wecom_cover_image("https://y.zdmimg.com/no-header.webp")
        self.assertIsNotNone(img)
        self.assertEqual(img.mime, "image/webp")
        self.assertFalse(image_dimensions_ok(
            SimpleNamespace(mime="image/webp", width=1, height=1)
        ))
        # Oversize content-length and streamed oversize rejected.
        fx = make_fetcher(
            lambda req: httpx.Response(200, content=_jpeg_bytes(640, 640),
                                       headers={"content-type": "image/jpeg",
                                                "content-length": "999999"}),
            max_bytes=1000,
        )
        self.assertIsNone(await fx.verify_wecom_cover_image(good_url))
        fx2 = make_fetcher(
            lambda req: httpx.Response(200, content=b"x" * 1500,
                                       headers={"content-type": "image/jpeg"}),
            max_bytes=1000,
        )
        self.assertIsNone(await fx2.verify_wecom_cover_image(good_url))
        # Timeout.
        fx3 = make_fetcher(lambda req: httpx.Response(200, stream=SlowStream()), timeout=0.15)
        self.assertIsNone(await fx3.verify_wecom_cover_image(good_url))

        # Main integration: strict failure -> text task remains, WeCom downgraded to textcard.
        tmp = _tempdir(self)
        db = str(tmp / "bad.db")
        init_db(db)
        calls: list[str] = []

        def main_handler(req: httpx.Request) -> httpx.Response:
            url = str(req.url)
            calls.append(url)
            if "www.smzdm.com/p/" in url:
                return httpx.Response(404, text="not found")
            if "img01.sogoucdn.com" in url:
                return httpx.Response(200, content=_jpeg_bytes(640, 640),
                                      headers={"content-type": "image/jpeg"})
            if "y.zdmimg.com/imgs/cover.png" in url:
                return httpx.Response(302, headers={"location": "https://evil.example/x.jpg"})
            return httpx.Response(404, text="missing")

        fetcher = MediaFetcher(
            transport=httpx.MockTransport(main_handler),
            resolver=lambda host: ["93.184.216.34"],
        )
        self.addAsyncCleanup(fetcher.aclose)

        class FakeDeepSeek:
            model = "fake"

            async def analyze(self, deal, quota_check=None):
                return _analysis()

        rules = load_rules(DEFAULT_RULES_EXAMPLE)
        # Use qualifying synthetic quotes so these tests reach the public image path.
        rules.cold_start_baselines[f"{CAT}|{UNIT}"] = 100.0
        snap_rules = _snapshot(rules)
        settings = _settings(tmp, db_path=db, enable_photo_cards=True)
        app = SimpleNamespace(state=SimpleNamespace(
            settings=settings, deepseek=FakeDeepSeek(), xianbao_client=None,
            xianbao_public=None, rules=rules, media_fetcher=fetcher,
            dispatcher=None, bot=None, dairy_import_only=False,
            wecom_client=object(),
        ))
        from urllib.parse import quote
        proxy_inner = "https://y.zdmimg.com/imgs/cover.png"
        proxy_url = (
            "https://img01.sogoucdn.com/net/a/04/link?url="
            + quote(proxy_inner, safe="")
        )
        payload = {
            "title": "三全 猪肉水饺 500g 11.67元", "summary": "实付11.67元",
            "price_raw": "11.67", "history_low": "历史低价",
            "url": "https://www.smzdm.com/p/900000010/",
            "images": [proxy_url],
        }
        deal = parse_xianbao_payload(payload)
        insert_event(db, deal=deal, decision=DECISION_PENDING,
                     reason="pending_llm;prefilter:none", now=T0)
        await main._process_pending_event(app, 1, rules_snapshot=snap_rules)
        with closing(connect(db)) as conn:
            rows = [dict(r) for r in conn.execute(
                "SELECT kind, reply_markup_json FROM notify_queue ORDER BY id"
            )]
            snap_row = dict(conn.execute(
                "SELECT main_image_url FROM card_snapshots WHERE event_id=1"
            ).fetchone())
        self.assertEqual([r["kind"] for r in rows], ["normal", "wecom:normal"])
        meta = json.loads(rows[1]["reply_markup_json"])["wecom"]
        self.assertEqual(meta["msgtype"], "textcard")
        self.assertNotIn("picurl", meta)
        # TG original image/cover snapshot remains.
        self.assertEqual(snap_row["main_image_url"], proxy_url)

        # Disabled photo cards: zero media calls; below-lower-bound: no new strict inner fetch.
        class NoMedia:
            def __init__(self):
                self.calls = 0
            async def fetch_for_card(self, url, budget=None):
                self.calls += 1
                return None
            async def fetch_webhook_image(self, urls, budget=None):
                self.calls += 1
                return None

        tmp2 = _tempdir(self)
        db2 = str(tmp2 / "disabled.db")
        init_db(db2)
        nm = NoMedia()
        settings2 = _settings(tmp2, db_path=db2, enable_photo_cards=False)
        app2 = SimpleNamespace(state=SimpleNamespace(
            settings=settings2, deepseek=FakeDeepSeek(), xianbao_client=None,
            xianbao_public=None, rules=rules, media_fetcher=nm,
            dispatcher=None, bot=None, dairy_import_only=False,
            wecom_client=object(),
        ))
        deal2 = parse_xianbao_payload({
            "title": "三全 猪肉水饺 500g 11.67元", "summary": "实付11.67元",
            "price_raw": "11.67", "history_low": "历史低价",
            "url": "https://www.smzdm.com/p/900000011/",
            "images": ["https://l.guangdiu.com/cover.png"],
        })
        insert_event(db2, deal=deal2, decision=DECISION_PENDING,
                     reason="pending_llm;prefilter:none", now=T0)
        await main._process_pending_event(app2, 1, rules_snapshot=snap_rules)
        self.assertEqual(nm.calls, 0)

        # Below-lower-bound card: trusted image is never turned into WeCom picurl.
        analyzed_low = _analysis(final_cash_price=0.1, evidence_quotes=["0.1元"])
        out_blb = await evaluate_analysis(
            db_path=db2, deal=deal2, analysis=analyzed_low,
            now=T0, dry_run=False, chat_id=OWNER, persist=False,
            rules=rules,
        )
        self.assertTrue(out_blb.notification.below_lower_bound)
        card_blb = build_wecom_product_notification(
            out_blb.notification.snapshot_data, settings2,
            trusted_product_image=SimpleNamespace(
                mime="image/jpeg", width=640, height=640,
                url="https://l.guangdiu.com/cover.png",
            ),
        )
        meta_blb = json.loads(card_blb["reply_markup_json"])["wecom"]
        self.assertEqual(meta_blb["msgtype"], "textcard")
        self.assertNotIn("picurl", meta_blb)


def _brand_kw(**overrides):
    data = dict(
        now=T0,
        minutes=120,
        owner_chat_id=OWNER,
        kind="normal",
        category=CAT,
        brand="三全",
        standard_unit_label=UNIT,
        effective_unit_price=11.67,
        order_total_known=1,
        ledger_eligible=1,
        display_only=0,
        calc_ok=True,
        tissue_size=None,
        same_item_key="deal:new",
        item_match_key="new-item",
        exclude_event_id=None,
    )
    data.update(overrides)
    return data


class BrandNearPriceTests(unittest.TestCase):
    def test_near_price_matrix_brand_alias_tissue_boundaries(self) -> None:
        tmp = _tempdir(self)
        db = str(tmp / "brand.db")
        init_db(db)
        _insert_history(
            db, "h1", brand="三全", category=CAT, unit=UNIT, price=11.67,
            sent_at=T0 - 57, dedup_key="deal:old", item_match_key="old-item",
        )
        self.assertFalse(check_brand_deal_cooldown(db, **_brand_kw(
            effective_unit_price=11.67,
        )))
        self.assertTrue(check_brand_deal_cooldown(db, **_brand_kw(
            effective_unit_price=9.42,
        )))
        # Different brand / unit / category do not block.
        self.assertTrue(check_brand_deal_cooldown(db, **_brand_kw(
            brand="示例牌", effective_unit_price=11.67,
        )))
        self.assertTrue(check_brand_deal_cooldown(db, **_brand_kw(
            standard_unit_label="元/500ml", effective_unit_price=11.67,
        )))
        self.assertTrue(check_brand_deal_cooldown(db, **_brand_kw(
            category="米-五常稻花香", effective_unit_price=11.67,
        )))
        # Only a drop of at least 5% passes.
        _insert_history(
            db, "h2", brand="十元牌", category=CAT, unit=UNIT, price=10.0,
            sent_at=T0 - 30, dedup_key="deal:ten", item_match_key="ten-item",
        )
        self.assertTrue(check_brand_deal_cooldown(db, **_brand_kw(
            brand="十元牌", effective_unit_price=9.5,
        )))
        self.assertFalse(check_brand_deal_cooldown(db, **_brand_kw(
            brand="十元牌", effective_unit_price=10.5,
        )))
        self.assertFalse(check_brand_deal_cooldown(db, **_brand_kw(
            brand="十元牌", effective_unit_price=9.500001,
        )))
        self.assertFalse(check_brand_deal_cooldown(db, **_brand_kw(
            brand="十元牌", effective_unit_price=10.499999,
        )))
        # Exact cutoff allows; one second newer blocks.
        self.assertTrue(check_brand_deal_cooldown(db, **_brand_kw(
            brand="十元牌", effective_unit_price=10.0,
            now=(T0 - 30) + 7200,
        )))
        self.assertFalse(check_brand_deal_cooldown(db, **_brand_kw(
            brand="十元牌", effective_unit_price=10.0,
            now=(T0 - 30) + 7200 - 1,
        )))
        # Confirmed alias + fullwidth merge.
        _insert_history(
            db, "h3", brand="ＴＥＭＰＯ", category=CAT, unit=UNIT, price=8.0,
            sent_at=T0 - 20, dedup_key="deal:tempo", item_match_key="tempo-item",
        )
        self.assertFalse(check_brand_deal_cooldown(db, **_brand_kw(
            brand="得宝", effective_unit_price=8.1,
        )))
        # Tissue size both valid and different -> skip history row.
        _insert_history(
            db, "h4", brand="维达", category="纸品-抽纸常规3层", unit="元/100抽",
            price=5.0, sent_at=T0 - 20, dedup_key="deal:vinda",
            item_match_key="vinda-item", tissue_size="L",
        )
        self.assertTrue(check_brand_deal_cooldown(db, **_brand_kw(
            brand="维达", category="纸品-抽纸常规3层", standard_unit_label="元/100抽",
            effective_unit_price=5.1, tissue_size="S",
        )))
        self.assertFalse(check_brand_deal_cooldown(db, **_brand_kw(
            brand="维达", category="纸品-抽纸常规3层", standard_unit_label="元/100抽",
            effective_unit_price=5.1, tissue_size="L",
        )))
        # Unknown / empty brands do not participate.
        for bad_brand in ("", "未知", "unknown", "n/a", "无", "其他"):
            self.assertTrue(check_brand_deal_cooldown(db, **_brand_kw(
                brand=bad_brand, effective_unit_price=11.67,
            )))
        _insert_history(
            db, "h5", brand="未知", category=CAT, unit=UNIT, price=11.67,
            sent_at=T0 - 10, dedup_key="deal:unknown", item_match_key="unknown-item",
        )
        self.assertFalse(check_brand_deal_cooldown(db, **_brand_kw(
            effective_unit_price=11.67,
        )))
        # Closed / dry-run / incomplete / invalid current quote never queries or blocks.
        self.assertTrue(check_brand_deal_cooldown(
            str(tmp / "nonexistent.db"), **_brand_kw(minutes=0)
        ))
        for bad in (
            dict(order_total_known=0),
            dict(ledger_eligible=0),
            dict(display_only=1),
            dict(calc_ok=False),
            dict(effective_unit_price=0),
            dict(effective_unit_price=-1),
            dict(effective_unit_price=float("nan")),
            dict(effective_unit_price=float("inf")),
            dict(effective_unit_price=True),
            dict(category=""),
            dict(standard_unit_label=""),
            dict(owner_chat_id=None, chat_id=None, owner=None),
            dict(kind="spec_warning"),
        ):
            self.assertTrue(check_brand_deal_cooldown(db, **_brand_kw(**bad)), bad)
        # check helper never writes alert_dedup rows or a new index.
        with closing(connect(db)) as conn:
            before_dedup = conn.execute("SELECT COUNT(*) FROM alert_dedup").fetchone()[0]
            before_idx = conn.execute(
                "SELECT COUNT(*) FROM sqlite_master WHERE type='index' AND name LIKE 'idx_%'"
            ).fetchone()[0]
        check_brand_deal_cooldown(db, **_brand_kw(effective_unit_price=11.67))
        with closing(connect(db)) as conn:
            after_dedup = conn.execute("SELECT COUNT(*) FROM alert_dedup").fetchone()[0]
            after_idx = conn.execute(
                "SELECT COUNT(*) FROM sqlite_master WHERE type='index' AND name LIKE 'idx_%'"
            ).fetchone()[0]
        self.assertEqual(before_dedup, after_dedup)
        self.assertEqual(before_idx, after_idx)

    def test_historical_invalid_rows_excluded_and_no_limit(self) -> None:
        tmp = _tempdir(self)
        db = str(tmp / "invalid_hist.db")
        init_db(db)
        # Invalid historical rows that must never block.
        _insert_history(
            db, "i_unknown_order", price=11.67, order_known=0,
            dedup_key="deal:io", item_match_key="io",
        )
        _insert_history(
            db, "i_ref", price=11.67, card_kind="price_reference",
            dedup_key="deal:ir", item_match_key="ir",
        )
        _insert_history(
            db, "i_blb", price=11.67, card_kind="below_lower_bound",
            dedup_key="deal:ib", item_match_key="ib",
        )
        _insert_history(
            db, "i_zero", price=0.0,
            dedup_key="deal:iz", item_match_key="iz",
        )
        _insert_history(
            db, "i_wrong", price=11.67, feedback="wrong_calc",
            dedup_key="deal:iw", item_match_key="iw",
        )
        self.assertTrue(check_brand_deal_cooldown(db, **_brand_kw(
            effective_unit_price=11.67,
        )))
        # Display-only roll history (元/卷) excluded even if current flags claim comparable.
        db2 = str(tmp / "roll.db")
        init_db(db2)
        _insert_history(
            db2, "roll", brand="维达", category="纸品-卷纸", unit="元/卷",
            price=2.0, sent_at=T0 - 10, dedup_key="deal:roll", item_match_key="roll",
        )
        self.assertTrue(check_brand_deal_cooldown(db2, **_brand_kw(
            brand="维达", category="纸品-卷纸", standard_unit_label="元/卷",
            effective_unit_price=2.0, same_item_key="deal:newroll",
            item_match_key="newroll",
        )))
        # No arbitrary LIMIT: >100 non-matching rows before one matching row still blocks.
        db3 = str(tmp / "many.db")
        init_db(db3)
        for i in range(110):
            _insert_history(
                db3, f"far{i}", brand="三全", category=CAT, unit=UNIT,
                price=50.0, sent_at=T0 - 10, dedup_key=f"deal:far{i}",
                item_match_key=f"far{i}", event_id=1000 + i,
            )
        _insert_history(
            db3, "last_match", brand="三全", category=CAT, unit=UNIT,
            price=11.67, sent_at=T0 - 100, dedup_key="deal:match",
            item_match_key="match", event_id=2000,
        )
        self.assertFalse(check_brand_deal_cooldown(db3, **_brand_kw(
            effective_unit_price=11.67,
        )))

    def test_queue_timing_statuses_exclude_and_owner(self) -> None:
        tmp = _tempdir(self)
        db = str(tmp / "timing.db")
        init_db(db)
        # Pending with fresh card creation (updated_lower semantics).
        _insert_history(
            db, "p_fresh", status="pending", price=11.67,
            created_at=T0 - 8000, card_created_at=T0 - 10, expires_at=T0 + 1000,
            dedup_key="deal:p", item_match_key="p",
        )
        self.assertFalse(check_brand_deal_cooldown(db, **_brand_kw(
            effective_unit_price=11.67,
        )))
        # Expired pending does not block.
        db2 = str(tmp / "expired.db")
        init_db(db2)
        _insert_history(
            db2, "p_exp", status="pending", price=11.67,
            created_at=T0 - 60, card_created_at=T0 - 60, expires_at=T0,
            dedup_key="deal:pe", item_match_key="pe",
        )
        self.assertTrue(check_brand_deal_cooldown(db2, **_brand_kw(
            effective_unit_price=11.67,
        )))
        # Sending fresh blocks; cancelled/failed ignored; sent uses sent_at.
        for status, expected in (
            ("sending", False),
            ("pending", False),
            ("cancelled", True),
            ("failed", True),
            ("expired", True),
            ("invalid", True),
        ):
            dbx = str(tmp / f"s_{status}.db")
            init_db(dbx)
            _insert_history(
                dbx, "q", status=status, price=11.67,
                created_at=T0 - 60, card_created_at=T0 - 60, expires_at=T0 + 1000,
                sent_at=T0 - 10, dedup_key="deal:q", item_match_key="q",
            )
            self.assertEqual(bool(check_brand_deal_cooldown(dbx, **_brand_kw(
                effective_unit_price=11.67,
            ))), expected, status)
        db_sent = str(tmp / "sent_old.db")
        init_db(db_sent)
        _insert_history(
            db_sent, "s_old", status="sent", price=11.67,
            created_at=T0 - 10, sent_at=T0 - 8000,
            dedup_key="deal:s", item_match_key="s",
        )
        self.assertTrue(check_brand_deal_cooldown(db_sent, **_brand_kw(
            effective_unit_price=11.67,
        )))
        # parent_queue_id child, other owner, exclude_event_id and null event rows.
        db_scope = str(tmp / "scope.db")
        init_db(db_scope)
        _insert_history(
            db_scope, "child", price=11.67, parent_queue_id=7,
            dedup_key="deal:c", item_match_key="c",
        )
        _insert_history(
            db_scope, "other", chat_id=99, price=11.67,
            dedup_key="deal:o", item_match_key="o",
        )
        _insert_history(
            db_scope, "cur", event_id=555, price=11.67,
            dedup_key="deal:cur", item_match_key="cur",
        )
        self.assertTrue(check_brand_deal_cooldown(db_scope, **_brand_kw(
            effective_unit_price=11.67, exclude_event_id=555,
        )))
        self.assertFalse(check_brand_deal_cooldown(db_scope, **_brand_kw(
            effective_unit_price=11.67, exclude_event_id=556,
        )))
        self.assertFalse(check_brand_deal_cooldown(db_scope, **_brand_kw(
            effective_unit_price=11.67, exclude_event_id=None,
        )))

    def test_same_item_drop_priority_latest_wrong_calc_and_cross_branch(self) -> None:
        tmp = _tempdir(self)
        db = str(tmp / "same.db")
        init_db(db)
        _insert_history(
            db, "jia", price=10.0, sent_at=T0 - 200,
            dedup_key="deal:jia", item_match_key="item-jia", event_id=1,
        )
        _insert_history(
            db, "yi", price=9.2, sent_at=T0 - 100,
            dedup_key="deal:yi", item_match_key="item-yi", event_id=2,
        )
        # 甲 drops to 9.50 vs own last 10 but remains above 乙 at 9.2.
        self.assertFalse(check_brand_deal_cooldown(db, **_brand_kw(
            effective_unit_price=9.5, same_item_key="deal:jia",
            item_match_key="item-jia",
        )))
        # 乙 cannot use 甲's history; current 9.5 within 3.26% of own 9.2 -> blocked.
        self.assertFalse(check_brand_deal_cooldown(db, **_brand_kw(
            effective_unit_price=9.5, same_item_key="deal:yi",
            item_match_key="item-yi",
        )))
        # No own history: cannot borrow another product's high price as exemption.
        db2 = str(tmp / "no_borrow.db")
        init_db(db2)
        _insert_history(
            db2, "other", price=10.0, sent_at=T0 - 50,
            dedup_key="deal:other", item_match_key="other", event_id=3,
        )
        self.assertFalse(check_brand_deal_cooldown(db2, **_brand_kw(
            effective_unit_price=9.6, same_item_key="deal:mine",
            item_match_key="mine",
        )))
        # Multiple histories: only newest valid same-item row determines protection.
        db3 = str(tmp / "latest.db")
        init_db(db3)
        _insert_history(
            db3, "old", price=10.0, sent_at=T0 - 5000,
            dedup_key="deal:mine", item_match_key="mine", event_id=4,
        )
        _insert_history(
            db3, "new", price=9.2, sent_at=T0 - 100,
            dedup_key="deal:mine", item_match_key="mine", event_id=5,
        )
        self.assertFalse(check_brand_deal_cooldown(db3, **_brand_kw(
            effective_unit_price=9.5, same_item_key="deal:mine",
            item_match_key="mine",
        )))
        # Wrong-calc latest row excluded; older valid row protects.
        db4 = str(tmp / "wrong_latest.db")
        init_db(db4)
        _insert_history(
            db4, "old", price=10.0, sent_at=T0 - 5000,
            dedup_key="deal:mine", item_match_key="mine", event_id=6,
        )
        _insert_history(
            db4, "bad", price=9.2, sent_at=T0 - 100, feedback="wrong_calc",
            dedup_key="deal:mine", item_match_key="mine", event_id=7,
        )
        self.assertTrue(check_brand_deal_cooldown(db4, **_brand_kw(
            effective_unit_price=9.5, same_item_key="deal:mine",
            item_match_key="mine",
        )))
        # Cross ordinary/memory branch via reliable item_match_key uses standard unit price,
        # never q.unit_price or order total.
        db5 = str(tmp / "cross.db")
        init_db(db5)
        qid = _insert_history(
            db5, "memcard", price=10.0, sent_at=T0 - 50,
            dedup_key="mem:abc", item_match_key="cross-item", event_id=8,
        )
        with closing(connect(db5)) as conn:
            conn.execute("UPDATE notify_queue SET unit_price=999 WHERE id=?", (qid,))
            conn.commit()
        self.assertTrue(check_brand_deal_cooldown(db5, **_brand_kw(
            effective_unit_price=9.5, kind="normal",
            same_item_key="deal:x", item_match_key="cross-item",
        )))
        # Brand layer also ignores q.unit_price in the non-same-item near path.
        db6 = str(tmp / "qprice.db")
        init_db(db6)
        qid6 = _insert_history(
            db6, "card10", price=10.0, sent_at=T0 - 50,
            dedup_key="deal:other", item_match_key="other", event_id=9,
        )
        with closing(connect(db6)) as conn:
            conn.execute("UPDATE notify_queue SET unit_price=1 WHERE id=?", (qid6,))
            conn.commit()
        self.assertFalse(check_brand_deal_cooldown(db6, **_brand_kw(
            effective_unit_price=9.6, same_item_key="deal:mine",
            item_match_key="mine",
        )))
        # Pending same dedup_key is left to _enqueue_tx; sending same key is not exempt.
        db7 = str(tmp / "pending_same.db")
        init_db(db7)
        _insert_history(
            db7, "p_same", status="pending", price=11.67, created_at=T0 - 60,
            card_created_at=T0 - 60, expires_at=T0 + 1000,
            dedup_key="deal:same", item_match_key="same",
        )
        self.assertTrue(check_brand_deal_cooldown(db7, **_brand_kw(
            effective_unit_price=11.67, same_item_key="deal:same",
            item_match_key="same",
        )))
        with closing(connect(db7)) as conn:
            conn.execute("UPDATE notify_queue SET status='sending' WHERE card_id='p_same'")
            conn.commit()
        self.assertFalse(check_brand_deal_cooldown(db7, **_brand_kw(
            effective_unit_price=11.67, same_item_key="deal:same",
            item_match_key="same",
        )))


class QueueTimingCommitTests(unittest.TestCase):
    def test_updated_lower_keeps_queue_created_and_syncs_children(self) -> None:
        tmp = _tempdir(self)
        db = str(tmp / "queue.db")
        init_db(db)
        settings = _settings(tmp, db_path=db)
        rules = load_rules(DEFAULT_RULES_EXAMPLE)
        for eid in (1, 2):
            _insert_event_rows_for_commit(db, eid)

        def commit_price(eid: int, now: int, price: float):
            notif, snap = _notification_for_event(
                eid, dedup_key="deal:same-key", price=price,
            )
            notif["html_text"] = f"price={price}"
            snap.update({
                "brand": "三全", "category": CAT, "standard_unit_label": UNIT,
                "effective_unit_price": price, "order_total_known": 1,
                "item_match_key": "same-item",
                "source_url": "https://www.smzdm.com/p/900000001/",
                "created_at": now, "updated_at": now,
            })
            wecom = build_wecom_product_notification(snap, settings, kind="normal")
            return commit_event_outcome(
                db, event_id=eid, decision=DECISION_ANALYZED,
                reason="push_queued:normal", now=now,
                notification=notif,
                broadcast_notifications=[{
                    "chat_id": GROUP, "html_text": f"b={price}",
                    "reply_markup_json": "{}", "kind": "broadcast:normal",
                }],
                wecom_notification=wecom,
                card_snapshot=snap,
                brand_deal_cooldown_minutes=0,
                clock=lambda: now,
            )

        r1 = commit_price(1, T0 + 60, 11.80)
        self.assertEqual(r1["queue_status"], "enqueued")
        with closing(connect(db)) as conn:
            parent_id = r1["notification_id"]
            rows1 = [dict(r) for r in conn.execute(
                "SELECT id, created_at, version, parent_queue_id, kind, card_id FROM notify_queue ORDER BY id"
            )]
            child_id = [r for r in rows1 if r["parent_queue_id"] == parent_id][0]["id"]
        self.assertEqual(len(rows1), 3)  # private + broadcast + wecom child
        r2 = commit_price(2, T0 + 7100, 11.67)
        self.assertEqual(r2["queue_status"], "updated_lower")
        self.assertEqual(r2["notification_id"], parent_id)
        with closing(connect(db)) as conn:
            rows2 = [dict(r) for r in conn.execute(
                "SELECT id, created_at, version, parent_queue_id, kind, card_id, event_id FROM notify_queue ORDER BY id"
            )]
            snap2 = dict(conn.execute(
                "SELECT created_at, effective_unit_price FROM card_snapshots WHERE card_id=?",
                (str(2),),
            ).fetchone())
        self.assertEqual(len(rows2), 3)
        parent2 = [r for r in rows2 if r["id"] == parent_id][0]
        self.assertEqual(parent2["created_at"], T0 + 60)
        self.assertEqual(parent2["card_id"], "2")
        self.assertEqual(parent2["version"], 2)
        self.assertEqual(parent2["event_id"], 2)
        self.assertEqual(snap2["created_at"], T0 + 7100)
        # At t+7290 the new card creation time (t+7100) keeps pending row in window.
        self.assertFalse(check_brand_deal_cooldown(db, **_brand_kw(
            now=T0 + 7290, minutes=120, effective_unit_price=11.67,
            same_item_key="deal:other-word", item_match_key="other-item",
            exclude_event_id=3,
        )))
        # Same key pending is skipped for brand layer (updated_lower can proceed).
        self.assertTrue(check_brand_deal_cooldown(db, **_brand_kw(
            now=T0 + 7290, minutes=120, effective_unit_price=11.60,
            same_item_key="deal:same-key", item_match_key="same-item",
            exclude_event_id=3,
        )))
        # Child row was updated in place, not duplicated.
        child_rows = [r for r in rows2 if r["parent_queue_id"] == parent_id]
        self.assertEqual(len(child_rows), 2)
        self.assertEqual(sorted(r["kind"] for r in child_rows), ["broadcast:normal", "wecom:normal"])
        self.assertTrue(all(r["event_id"] == 2 for r in child_rows))
        self.assertTrue(all(r["version"] >= 2 for r in child_rows))


class BrandPipelineAndRaceTests(unittest.IsolatedAsyncioTestCase):
    def _seed_history(self, db: str, *, price: float = 11.67) -> None:
        _insert_history(
            db, "history", brand="三全", category=CAT, unit=UNIT, price=price,
            sent_at=T0 - 57, dedup_key="deal:old", item_match_key="history-item",
            event_id=900,
        )

    def _commit_candidate(self, event_id: int, *, price: float = 11.67,
                          dedup_key: str = "deal:new", item_key: str = "new-item"):
        notif, snap = _notification_for_event(
            event_id, kind="normal", dedup_key=dedup_key, price=price,
        )
        snap.update({
            "brand": "三全", "category": CAT, "standard_unit_label": UNIT,
            "effective_unit_price": price, "order_total_known": 1,
            "item_match_key": item_key, "created_at": T0,
        })
        return notif, snap

    async def test_pipeline_early_precheck_skip_media_and_commit_release(self) -> None:
        tmp = _tempdir(self)
        db = str(tmp / "release.db")
        init_db(db)
        self._seed_history(db)
        deal = _deal()
        analysis = _analysis()
        out = await evaluate_analysis(
            db_path=db, deal=deal, analysis=analysis, now=T0, dry_run=False,
            chat_id=OWNER, persist=False, event_id=1,
            brand_deal_cooldown_minutes=120,
        )
        self.assertTrue(out.brand_cooldown_suppressed)
        self.assertTrue(out.brand_cooldown_precheck)
        self.assertIsNotNone(out.notification)
        self.assertTrue(out.notification.brand_cooldown_suppressed)
        self.assertIn("brand_deal_cooldown_precheck", out.reason)
        # Withdraw the old card before commit -> transaction recheck releases normally.
        with closing(connect(db)) as conn:
            conn.execute("DELETE FROM notify_queue WHERE card_id='history'")
            conn.execute("DELETE FROM card_snapshots WHERE card_id='history'")
            conn.commit()
        eid = insert_event(db, deal=deal, decision=DECISION_PENDING,
                           reason="pending_llm;prefilter:none", now=T0)
        notif = {
            "chat_id": OWNER,
            "html_text": out.notification.html_text,
            "reply_markup_json": out.notification.reply_markup_json,
            "kind": out.notification.kind,
            "dedup_key": out.notification.dedup_key,
            "unit_price": out.notification.unit_price,
            "ttl_seconds": 7200,
            "card_id": str(eid),
            "ledger_eligible": True,
            "display_only": False,
        }
        snap = dict(out.notification.snapshot_data)
        snap.update({"card_id": str(eid), "event_id": eid, "chat_id": OWNER})
        res = commit_event_outcome(
            db, event_id=eid, decision=out.decision, reason=out.reason, now=T0,
            notification=notif, card_snapshot=snap,
            persist_side_effects={
                "deal": deal, "analysis": analysis, "outcome": out, "now": T0,
                "event_id": eid, "rules": load_rules(DEFAULT_RULES_EXAMPLE),
            },
            brand_deal_cooldown_minutes=120, clock=lambda: T0,
        )
        self.assertEqual(res["queue_status"], "enqueued")
        self.assertIsNotNone(res["notification_id"])
        self.assertNotIn("brand_deal_cooldown_precheck", res["reason"])
        with closing(connect(db)) as conn:
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM notify_queue").fetchone()[0], 1)
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM card_snapshots").fetchone()[0], 1)
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM price_history").fetchone()[0], 1)
            self.assertEqual(
                conn.execute("SELECT COUNT(*) FROM price_memory_observations").fetchone()[0], 1
            )

    async def test_commit_suppression_keeps_side_effects_and_rolls_back(self) -> None:
        tmp = _tempdir(self)
        db = str(tmp / "suppress.db")
        init_db(db)
        self._seed_history(db)
        deal = _deal()
        analysis = _analysis()
        out = await evaluate_analysis(
            db_path=db, deal=deal, analysis=analysis, now=T0, dry_run=False,
            chat_id=OWNER, persist=False, event_id=1,
            brand_deal_cooldown_minutes=120,
        )
        for eid in (1, 2):
            _insert_event_rows_for_commit(db, eid)

        def run_commit(eid: int):
            notif = {
                "chat_id": OWNER, "html_text": "candidate",
                "reply_markup_json": None, "kind": "normal",
                "dedup_key": out.notification.dedup_key,
                "unit_price": out.notification.unit_price,
                "ttl_seconds": 7200, "card_id": str(eid),
                "ledger_eligible": True, "display_only": False,
            }
            snap = dict(out.notification.snapshot_data)
            snap.update({"card_id": str(eid), "event_id": eid, "chat_id": OWNER})
            return commit_event_outcome(
                db, event_id=eid, decision=out.decision,
                reason=f"push_queued:normal;{out.reason}", now=T0,
                notification=notif, card_snapshot=snap,
                persist_side_effects={
                    "deal": deal, "analysis": analysis, "outcome": out,
                    "now": T0, "event_id": eid,
                    "rules": load_rules(DEFAULT_RULES_EXAMPLE),
                },
                brand_deal_cooldown_minutes=120, clock=lambda: T0,
            )

        res = run_commit(1)
        self.assertEqual(res["queue_status"], "brand_cooldown")
        self.assertIsNone(res["notification_id"])
        self.assertEqual(res["broadcast_queue_ids"], [])
        self.assertIsNone(res["wecom_queue_id"])
        self.assertIn("brand_deal_cooldown", res["reason"])
        self.assertNotIn("push_queued", res["reason"])
        with closing(connect(db)) as conn:
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM notify_queue").fetchone()[0], 1)
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM card_snapshots").fetchone()[0], 1)
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM price_history").fetchone()[0], 1)
            self.assertEqual(
                conn.execute("SELECT COUNT(*) FROM price_memory_observations").fetchone()[0], 1
            )
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM alert_pending").fetchone()[0], 0)
            reason = conn.execute(
                "SELECT reason, processing_status FROM event_log WHERE id=1"
            ).fetchone()
            self.assertEqual(reason["processing_status"], "done")
            self.assertIn("brand_deal_cooldown", reason["reason"])
        # Failure inside transaction rolls back all writes.
        with mock.patch(
            "app.pipeline.persist_analysis_side_effects",
            side_effect=RuntimeError("boom"),
        ):
            with self.assertRaises(RuntimeError):
                run_commit(2)
        with closing(connect(db)) as conn:
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM price_history").fetchone()[0], 1)
            self.assertEqual(
                conn.execute("SELECT COUNT(*) FROM price_memory_observations").fetchone()[0], 1
            )
            row2 = conn.execute("SELECT reason, processing_status FROM event_log WHERE id=2").fetchone()
            self.assertEqual(row2["processing_status"], "pending")
            self.assertEqual(row2["reason"], "pending")
        # Retry succeeds and persists side effects exactly once more.
        res2 = run_commit(2)
        self.assertEqual(res2["queue_status"], "brand_cooldown")
        with closing(connect(db)) as conn:
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM price_history").fetchone()[0], 2)
            self.assertEqual(
                conn.execute("SELECT COUNT(*) FROM price_memory_observations").fetchone()[0], 2
            )

    async def test_two_connection_race_and_early_suppressed_skip_media_watch(self) -> None:
        tmp = _tempdir(self)
        db = str(tmp / "race.db")
        init_db(db)
        for eid in (101, 102):
            _insert_event_rows_for_commit(db, eid)
        results: list[tuple[bool, dict]] = []
        lock = threading.Lock()
        barrier = threading.Barrier(2)

        def worker(eid: int, key: str, item_key: str) -> None:
            with closing(connect(db)) as conn:
                pre = check_brand_deal_cooldown(
                    conn=conn, now=T0, minutes=120, owner_chat_id=OWNER,
                    kind="normal", category=CAT, brand="三全",
                    standard_unit_label=UNIT, effective_unit_price=11.67,
                    order_total_known=1, ledger_eligible=1, display_only=0,
                    same_item_key=key, current_dedup_key=key,
                    item_match_key=item_key, exclude_event_id=eid,
                )
            barrier.wait(timeout=5)
            notif, snap = self._commit_candidate(
                eid, dedup_key=key, item_key=item_key,
            )
            res = commit_event_outcome(
                db, event_id=eid, decision=DECISION_ANALYZED,
                reason="push_queued:normal", now=T0,
                notification=notif, card_snapshot=snap,
                brand_deal_cooldown_minutes=120, clock=lambda: T0,
            )
            with lock:
                results.append((pre, res))

        threads = [
            threading.Thread(target=worker, args=(101, "deal:k1", "race-1")),
            threading.Thread(target=worker, args=(102, "deal:k2", "race-2")),
        ]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=10)
            self.assertFalse(t.is_alive())
        self.assertEqual(len(results), 2)
        self.assertTrue(all(pre for pre, _ in results), results)
        statuses = sorted(res["queue_status"] for _, res in results)
        self.assertEqual(statuses, ["brand_cooldown", "enqueued"], results)
        with closing(connect(db)) as conn:
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM notify_queue").fetchone()[0], 1)
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM card_snapshots").fetchone()[0], 1)
            for eid in (101, 102):
                self.assertEqual(
                    conn.execute("SELECT processing_status FROM event_log WHERE id=?", (eid,)).fetchone()[0],
                    "done",
                )

        # Main path: early suppressed quote skips photo fetching and produces zero watch tasks.
        tmp2 = _tempdir(self)
        db2 = str(tmp2 / "watchskip.db")
        init_db(db2)
        self._seed_history(db2)
        w = add_watch(db2, "猪肉水饺", 50000, T0)["watch"]
        media_calls: list[str] = []

        class CountingMedia:
            async def fetch_for_card(self, url, budget=None):
                media_calls.append("fetch_for_card")
                return None
            async def fetch_webhook_image(self, urls, budget=None):
                media_calls.append("fetch_webhook_image")
                return None

        class FakeDeepSeek:
            model = "fake"
            async def analyze(self, deal, quota_check=None):
                return _analysis()

        rules = load_rules(DEFAULT_RULES_EXAMPLE)
        rules.brand_deal_cooldown_minutes = 120
        snap_rules = _snapshot(rules)
        settings = _settings(
            tmp2, db_path=db2, enable_photo_cards=True,
            tg_broadcast_chat_ids=(GROUP,), watch_broadcast_enabled=True,
        )
        app = SimpleNamespace(state=SimpleNamespace(
            settings=settings, deepseek=FakeDeepSeek(), xianbao_client=None,
            xianbao_public=None, rules=rules, media_fetcher=CountingMedia(),
            dispatcher=None, bot=None, dairy_import_only=False,
            wecom_client=object(),
        ))
        deal = parse_xianbao_payload({
            "title": "三全 猪肉水饺 500g 11.67元", "summary": "实付11.67元",
            "price_raw": "11.67", "history_low": "历史低价",
            "url": "https://www.smzdm.com/p/900000020/",
        })
        eid = insert_event(db2, deal=deal, decision=DECISION_PENDING,
                           reason="pending_llm;prefilter:none", now=T0)
        await main._process_pending_event(app, eid, rules_snapshot=snap_rules)
        self.assertEqual(media_calls, [])
        with closing(connect(db2)) as conn:
            q_rows = conn.execute("SELECT kind, chat_id FROM notify_queue ORDER BY id").fetchall()
            self.assertEqual([dict(r) for r in q_rows], [{"kind": "normal", "chat_id": OWNER}])
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM watch_seen").fetchone()[0], 0)
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM card_snapshots").fetchone()[0], 1)
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM price_history").fetchone()[0], 1)
            self.assertEqual(
                conn.execute("SELECT COUNT(*) FROM price_memory_observations").fetchone()[0], 1
            )
            ev = conn.execute("SELECT reason FROM event_log WHERE id=?", (eid,)).fetchone()
            self.assertIn("brand_deal_cooldown", ev["reason"])
            self.assertNotIn("push_queued", ev["reason"])
            self.assertIsNone(conn.execute(
                "SELECT 1 FROM alert_dedup WHERE dedup_key LIKE 'steal_seen:%'"
            ).fetchone())
        # Ordinary non-target watch direct path remains available.
        eid2 = insert_event(db2, deal=deal, decision=DECISION_DROPPED_NON_TARGET,
                            reason="dropped_non_target", now=T0)
        res_w = commit_event_outcome(
            db2, event_id=eid2, decision=DECISION_DROPPED_NON_TARGET,
            reason="dropped_non_target", now=T0,
            watch_direct={
                "title": "三全 猪肉水饺 500g 11.67元",
                "url": "https://www.smzdm.com/p/900000021/",
                "price_raw": "11.67", "summary": "", "content": "",
                "source": "xianbao_zdm", "rules": rules, "dry_run": False,
                "owner_chat_id": OWNER, "broadcast_chat_ids": (),
                "watch_broadcast_enabled": False, "wecom_context": None,
            },
            brand_deal_cooldown_minutes=120, clock=lambda: T0,
        )
        self.assertEqual((res_w.get("watch_result") or {}).get("queued"), 1)
        with closing(connect(db2)) as conn:
            kinds = [r["kind"] for r in conn.execute("SELECT kind FROM notify_queue ORDER BY id")]
            self.assertIn("watch_alert", kinds)

    async def test_brand_minutes_argument_precedence_and_dryrun_no_query(self) -> None:
        tmp = _tempdir(self)
        db = str(tmp / "precedence.db")
        init_db(db)
        self._seed_history(db)
        rules_on = load_rules(DEFAULT_RULES_EXAMPLE)
        rules_on.brand_deal_cooldown_minutes = 120
        rules_off = load_rules(DEFAULT_RULES_EXAMPLE)
        # Explicit snapshot minutes override rules object both directions.
        out_off = await evaluate_analysis(
            db_path=db, deal=_deal(), analysis=_analysis(), now=T0,
            dry_run=False, chat_id=OWNER, persist=False, event_id=1,
            rules=rules_on, brand_deal_cooldown_minutes=0,
        )
        self.assertFalse(out_off.brand_cooldown_suppressed)
        self.assertIsNotNone(out_off.notification)
        out_on = await evaluate_analysis(
            db_path=db, deal=_deal(), analysis=_analysis(), now=T0,
            dry_run=False, chat_id=OWNER, persist=False, event_id=1,
            rules=rules_off, brand_deal_cooldown_minutes=120,
        )
        self.assertTrue(out_on.brand_cooldown_suppressed)
        # Dry run never invokes brand cooldown query / blocks.
        out_dry = await evaluate_analysis(
            db_path=db, deal=_deal(), analysis=_analysis(), now=T0,
            dry_run=True, chat_id=OWNER, persist=False, event_id=1,
            rules=rules_on, brand_deal_cooldown_minutes=120,
        )
        self.assertFalse(out_dry.brand_cooldown_suppressed)
        self.assertIsNone(out_dry.notification)


class ConfigReloadTests(unittest.IsolatedAsyncioTestCase):
    def test_config_parser_clamp_reject_summary_and_keys(self) -> None:
        self.assertEqual(RuleSet().brand_deal_cooldown_minutes, 0)
        self.assertEqual(RuleSet.from_dict({}).brand_deal_cooldown_minutes, 0)
        self.assertEqual(RuleSet.from_dict({"brand_deal_cooldown_minutes": 120}).brand_deal_cooldown_minutes, 120)
        self.assertEqual(RuleSet.from_dict({"brand_deal_cooldown_minutes": 1440}).brand_deal_cooldown_minutes, 1440)
        low = RuleSet.from_dict({"brand_deal_cooldown_minutes": -5})
        self.assertEqual(low.brand_deal_cooldown_minutes, 0)
        self.assertTrue(any("brand_deal_cooldown_minutes" in w for w in low.brand_deal_cooldown_warnings))
        high = RuleSet.from_dict({"brand_deal_cooldown_minutes": 9999})
        self.assertEqual(high.brand_deal_cooldown_minutes, 1440)
        self.assertTrue(any("1440" in w for w in high.brand_deal_cooldown_warnings))
        info = summarize_rules(high)
        self.assertEqual(info["brand_deal_cooldown_minutes"], 1440)
        self.assertIn("同品牌近价冷却=1440分钟", info["summary"])
        self.assertTrue(any("1440" in w for w in info["warnings"]))
        for bad in (True, False, 1.5, "120", None, "", [], {}):
            with self.assertRaises(ValueError, msg=repr(bad)):
                RuleSet.from_dict({"brand_deal_cooldown_minutes": bad})
            with self.assertRaises(ValueError, msg=repr(bad)):
                parse_rules_text(
                    f"version: 2\nbrand_deal_cooldown_minutes: {json.dumps(bad)}\n",
                    strict_types=True,
                )
            with self.assertRaises(ValueError, msg=repr(bad)):
                parse_rules_text(
                    f"version: 2\nbrand_deal_cooldown_minutes: {json.dumps(bad)}\n",
                    strict_types=False,
                )
        # Example file only added the default 0 key.
        example_rules = load_rules(DEFAULT_RULES_EXAMPLE)
        self.assertEqual(example_rules.brand_deal_cooldown_minutes, 0)
        self.assertEqual(len(example_rules.category_allowed_brands), 0)

    async def test_reload_guard_snapshot_healthz_and_tg_summary(self) -> None:
        tmp = _tempdir(self)
        settings = _settings(tmp)
        rules_on = RuleSet.from_dict({"brand_deal_cooldown_minutes": 120})
        old_snap = _snapshot(rules_on)
        old_meta = {"present_keys": {"brand_deal_cooldown_minutes"}}
        from app.main import _validate_reload_transition

        with self.assertRaises(ValueError):
            _validate_reload_transition(
                old_snap, old_meta, RuleSet.from_dict({}), {"present_keys": set()}, settings,
            )
        _validate_reload_transition(
            old_snap, old_meta, RuleSet.from_dict({"brand_deal_cooldown_minutes": 0}),
            {"present_keys": {"brand_deal_cooldown_minutes"}}, settings,
        )

        # Real reload cycle with temp rules file.
        db = str(tmp / "reload.db")
        init_db(db)
        text = DEFAULT_RULES_EXAMPLE.read_text(encoding="utf-8")
        text = text.replace(
            "brand_deal_cooldown_minutes: 0", "brand_deal_cooldown_minutes: 120"
        )
        rules_file = tmp / "rules.yaml"
        rules_file.write_text(text, encoding="utf-8")
        settings_reload = _settings(tmp, db_path=db, rules_path=str(rules_file))
        initial_rules, initial_meta = parse_rules_text(text, strict_types=True)
        snap_initial = _snapshot(initial_rules)
        app = SimpleNamespace(state=SimpleNamespace(
            settings=settings_reload,
            rules_snapshot=snap_initial,
            rules_meta=initial_meta,
            rules_reload_target=rules_file,
            rules_reload_lock=None,
            rules_warning=None,
            rules_used=str(rules_file),
            rules=initial_rules,
            rules_info=snap_initial.rules_info,
        ))
        # Reload same 120 succeeds and exposes exact minutes.
        res_ok = await main.reload_runtime_rules(app)
        self.assertTrue(res_ok["ok"])
        self.assertEqual(res_ok["brand_deal_cooldown_minutes"], 120)
        self.assertIn("同品牌近价冷却=120分钟", res_ok["summary"])
        # Delete key from enabled state -> reload rejected, old snapshot retained.
        deleted_text = text.replace("brand_deal_cooldown_minutes: 120\n", "")
        rules_file.write_text(deleted_text, encoding="utf-8")
        res_bad = await main.reload_runtime_rules(app)
        self.assertFalse(res_bad["ok"])
        self.assertEqual(app.state.rules_snapshot.rules.brand_deal_cooldown_minutes, 120)
        # Explicit 0 allows turning off.
        off_text = text.replace(
            "brand_deal_cooldown_minutes: 120", "brand_deal_cooldown_minutes: 0"
        )
        rules_file.write_text(off_text, encoding="utf-8")
        res_off = await main.reload_runtime_rules(app)
        self.assertTrue(res_off["ok"])
        self.assertEqual(res_off["brand_deal_cooldown_minutes"], 0)

        # Telegram reload result always shows actual minutes even with long summary.
        bot = object.__new__(TelegramBot)
        bot._token = ""
        sent: list[str] = []
        async def fake_send(text, **kwargs):
            sent.append(text)
            return True
        bot.send_message = fake_send
        await bot._send_reload_result({
            "ok": True, "summary": "长" * 400,
            "brand_deal_cooldown_minutes": 120, "warnings": [],
        })
        self.assertIn("同品牌近价冷却：120 分钟", sent[-1])
        self.assertIn("规则重载成功", sent[-1])

        # Healthz exposes brand minutes in rules_info through app startup.
        from fastapi.testclient import TestClient
        tmp_h = _tempdir(self)
        hdb = str(tmp_h / "health.db")
        init_db(hdb)
        hfile = tmp_h / "rules.yaml"
        hfile.write_text(text, encoding="utf-8")
        hsettings = _settings(tmp_h, db_path=hdb, rules_path=str(hfile), dry_run=True,
                              tg_bot_token="", tg_allowed_chat_id=None,
                              deepseek_api_key="")
        app_h = main.create_app(hsettings, wecom_client=None)
        try:
            with TestClient(app_h) as client:
                data = client.get("/healthz").json()
        finally:
            root = __import__("logging").getLogger()
            for h in list(root.handlers):
                root.removeHandler(h)
                try:
                    h.close()
                except Exception:
                    pass
            root.addHandler(__import__("logging").NullHandler())
        self.assertEqual(data["version"], "1.1.37")
        self.assertEqual(data["rules_info"]["brand_deal_cooldown_minutes"], 120)
        self.assertIn("同品牌近价冷却=120分钟", data["rules_info"]["summary"])
