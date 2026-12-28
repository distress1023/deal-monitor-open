"""Phase 3.2 tests: public xianbao commands, consensus, manual purchase ledger,
monthly family report, monthly auto push, and v1.0.0 Chinese command routing.
"""
from __future__ import annotations

import asyncio
import html as html_lib
import json
import os
import re
import shutil
import tempfile
import time
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest import mock

import httpx

from app.benchmark import beijing_day
from app.cards import build_item_match_key
from app.config import RuleSet, Settings, load_rules, load_settings
from app.db import (
    connect,
    create_purchase_from_snapshot,
    enqueue_notification,
    get_card_snapshot,
    get_llm_usage,
    get_purchase,
    init_db,
    list_purchases,
    reserve_llm_call,
    set_category_state,
    set_bot_session,
)
from app.llm_parser import DeepSeekClient, LLMAnalysis
from app.notifications import DELAYED_CONSENSUS_THRESHOLD_SECONDS, NotificationDispatcher
from app.reports import (
    DEFAULT_REPURCHASE_DAYS,
    build_monthly_report,
    format_monthly_report_messages,
    maybe_send_monthly_report,
    parse_month_argument,
    repurchase_thresholds,
)
from app.telegram_bot import (
    BOT_COMMANDS,
    HELP_TEXT,
    TelegramBot,
    format_manual_purchase_confirm,
    parse_user_command,
)
from app.xianbao_public import (
    SEARCH_NOTE,
    SlidingWindowLimiter,
    XianbaoPublicClient,
    XianbaoPublicError,
    XianbaoRateLimitError,
    article_id_from_record,
    extract_xianbao_article_id,
    format_coupon_messages,
    format_rank_messages,
    format_search_messages,
    is_invalid_consensus,
    normalize_shenghuo_items,
    normalize_status_summary,
    parse_hot_choice,
    parse_retry_after,
)

REPO_ROOT = Path(__file__).resolve().parent.parent
RULES_EXAMPLE = REPO_ROOT / "config" / "rules.example.yaml"
BJ_TZ = timezone(timedelta(hours=8), name="Asia/Shanghai")


def plain(html_text: str) -> str:
    return html_lib.unescape(re.sub(r"<[^>]+>", "", html_text))


def tags_balanced(html_text: str) -> bool:
    allowed = {"b", "i", "a", "code", "blockquote"}
    stack: list[str] = []
    for match in re.finditer(r"<(/?)([a-zA-Z0-9]+)[^>]*>", html_text):
        closing, tag = match.group(1), match.group(2).lower()
        if tag not in allowed:
            return False
        if closing:
            if not stack or stack.pop() != tag:
                return False
        else:
            stack.append(tag)
    return not stack


def analysis_payload(**overrides):
    data = {
        "is_target_deal": True,
        "category": "米-五常稻花香",
        "brand": "五常",
        "series_or_product": "五常大米",
        "brand_tier": "head",
        "platform": "其他",
        "price_scope": "order_total",
        "price_already_after_rebate": False,
        "final_cash_price": 39.9,
        "rebate_scope": "none",
        "rebate_cash_value": 0,
        "rebate_points_text": None,
        "rebate_desc": "",
        "unit_spec_value": 5,
        "unit_spec_unit": "kg",
        "packs_per_item": 1,
        "buy_quantity": 1,
        "tissue_layers": None,
        "tissue_size": None,
        "is_genuine_import": False,
        "import_origin_evidence": None,
        "evidence_quotes": ["五常大米 5kg 39.9元"],
        "uncertainties": [],
        "parse_confidence": "high",
        "region_restriction": None,
        "how_to_buy": "",
        "risk_flags": [],
    }
    data.update(overrides)
    return data


def llm_http_handler(payload: dict, calls: list | None = None):
    def handler(request: httpx.Request) -> httpx.Response:
        if calls is not None:
            calls.append(request)
        content = json.dumps(payload, ensure_ascii=False)
        return httpx.Response(
            200,
            json={"choices": [{"message": {"content": content}}]},
        )
    return handler


class RecordingTelegram:
    def __init__(self, db_path: str, *, deepseek=None, xianbao_public=None, rules=None):
        self.db_path = db_path
        self.calls: list[dict] = []
        self._next_mid = 900
        self.bot = TelegramBot(
            token="t",
            allowed_chat_id=42,
            proxy="",
            db_path=db_path,
            dry_run=False,
            started_at=0,
            deepseek=deepseek,
            xianbao_public=xianbao_public,
            rules=rules,
        )
        self.bot._client = httpx.AsyncClient(transport=httpx.MockTransport(self._handler), timeout=5.0)

    def _handler(self, request: httpx.Request) -> httpx.Response:
        method = str(request.url).rsplit("/", 1)[-1]
        payload = {}
        try:
            payload = json.loads(request.content.decode("utf-8"))
        except Exception:
            payload = {}
        self.calls.append({"method": method, "json": payload})
        if method == "sendMessage":
            self._next_mid += 1
            return httpx.Response(200, json={"ok": True, "result": {"message_id": self._next_mid}})
        return httpx.Response(200, json={"ok": True, "result": True})

    def sent_texts(self) -> list[str]:
        return [c["json"].get("text", "") for c in self.calls if c["method"] == "sendMessage"]

    def last_send(self) -> dict:
        for call in reversed(self.calls):
            if call["method"] == "sendMessage":
                return call["json"]
        return {}

    async def send_text(self, text: str, update_id: int = 1) -> None:
        await self.bot._handle_update(
            {"update_id": update_id, "message": {"chat": {"id": 42}, "from": {"id": 42}, "text": text}}
        )

    async def send_callback(self, data: str, update_id: int = 1) -> None:
        await self.bot._handle_update(
            {
                "update_id": update_id,
                "callback_query": {
                    "id": "cq1",
                    "from": {"id": 42},
                    "message": {"chat": {"id": 42}, "message_id": 1},
                    "data": data,
                },
            }
        )

    async def close(self) -> None:
        await self.bot._client.aclose()


class FakePublic:
    def __init__(self):
        self.rank_calls: list[tuple[str, int]] = []
        self.search_calls: list[tuple[str, int]] = []
        self.coupon_calls: list[int] = []
        self.invalid_calls: list[list[str]] = []
        self.invalid: set[str] = set()
        self.rank_items: list[dict] = []
        self.search_items: list[dict] = []
        self.coupon_items: list[dict] = []
        self.rank_error: Exception | None = None

    async def fetch_rank(self, act: str = "yixiaoshi", limit: int = 10):
        self.rank_calls.append((act, limit))
        if self.rank_error is not None:
            raise self.rank_error
        return list(self.rank_items)

    async def fetch_search(self, keyword: str, limit: int = 10):
        self.search_calls.append((keyword, limit))
        return list(self.search_items)[:limit]

    async def fetch_shenghuo(self, page_size: int = 12):
        self.coupon_calls.append(page_size)
        return list(self.coupon_items)

    async def invalid_ids(self, ids, background: bool = False):
        self.invalid_calls.append([str(x) for x in ids])
        return {str(x) for x in ids if str(x) in self.invalid}


class Phase32Base(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        self.tmp_dir = Path(tempfile.mkdtemp(prefix="deal-monitor-p32-"))
        self.addCleanup(shutil.rmtree, self.tmp_dir, True)
        self.db = str(self.tmp_dir / "phase32.db")
        init_db(self.db)


class XianbaoFormatAndEndpointTests(unittest.TestCase):
    def test_rank_format_missing_fields_links_and_chunking(self):
        items = []
        for i in range(1, 19):
            item = {
                "id": 7900000 + i,
                "title": f"线报标题{i} " + ("超长标题" * 8 if i % 5 == 0 else ""),
                "url": f"https://new.xianbao.fun/haodan/{7900000 + i}.html",
                "category": {"id": 30, "name": "好单线报-食品饮料"},
                "published_text": "2026-12-28 19:30",
            }
            if i % 2 == 0:
                item["price"] = 23.7
            if i % 3 == 0:
                item.pop("category")
            items.append(item)
        messages = format_rank_messages(items, act_label="1小时榜")
        self.assertGreaterEqual(len(messages), 1)
        joined = "\n".join(messages)
        for idx in range(1, 19):
            self.assertIn(f"<b>{idx}.</b>", joined)
        self.assertIn("https://new.xianbao.fun/haodan/7900001.html", joined)
        self.assertIn("¥23.7", joined)
        self.assertNotIn("¥None", joined)
        self.assertNotIn("¥0", joined)
        for message in messages:
            self.assertLessEqual(len(plain(message)), 3500)
            self.assertTrue(tags_balanced(message), message)
        # Missing price/body still formats one complete entry; no link => bold title fallback.
        one = format_rank_messages([{"title": "无链接标题", "url": ""}], act_label="1小时榜")[0]
        self.assertIn("无链接标题", one)
        self.assertNotIn("<a href", one)
        self.assertIn("暂时没有热榜数据", format_rank_messages([])[0])
        self.assertEqual(parse_hot_choice([]), ("yixiaoshi", "1小时榜"))
        self.assertEqual(parse_hot_choice(["今日"]), ("today", "今日榜"))
        self.assertEqual(parse_hot_choice(["3小时"]), ("sanxiaoshi", "3小时榜"))
        self.assertIsNone(parse_hot_choice(["6小时"]))

    def test_search_format_price_source_time_footer_and_empty(self):
        item = {
            "id": 900000001,
            "title": "示例拿铁咖啡饮料200ml*12瓶 23.7元",
            "url": "https://new.xianbao.fun/haodan/900000001.html",
            "price": 23.7,
            "published_text": "2026-12-28 17:45",
            "category": {"name": "好单线报-食品饮料|茶叶咖啡-淘宝|整点"},
        }
        no_price = {
            "title": "无价线报",
            "url": "https://new.xianbao.fun/weibo/900000002.html",
            "published_text": "2026-12-28 17:40",
        }
        text = "\n".join(format_search_messages([item, no_price], "咖啡豆"))
        self.assertIn("https://new.xianbao.fun/haodan/900000001.html", text)
        self.assertIn("<b>¥23.7</b>", text)
        self.assertIn("2026-12-28 17:45", text)
        self.assertIn("来源：好单线报", text)
        self.assertIn("来源：微博线报", text)
        self.assertIn("实际库存以原文为准", plain(text))
        self.assertIn(SEARCH_NOTE, plain(text))
        self.assertNotIn("¥None", text)
        empty = format_search_messages([], "不存在关键词")[0]
        self.assertIn("没有找到相关线报", empty)
        self.assertIn(SEARCH_NOTE, plain(empty))
        self.assertEqual(extract_xianbao_article_id("https://www.smzdm.com/p/900000001/"), None)
        self.assertEqual(extract_xianbao_article_id("https://new.xianbao.fun/haodan/900000001.html"), "900000001")
        # 10-item top limit
        many = [dict(item, id=i, url=f"https://new.xianbao.fun/haodan/{i}.html") for i in range(1, 16)]
        rendered = "\n".join(format_search_messages(many, "x"))
        self.assertEqual(rendered.count("<a href="), 10)
        self.assertNotIn("/15.html", rendered)
        self.assertIn("/10.html", rendered)

    def test_shenghuo_exact_fields_expired_filter_and_links(self):
        now_ts = datetime(2026, 12, 28, 12, 0, tzinfo=BJ_TZ).timestamp()
        raw = [
            {"act_id": 1, "act_name": "美团神券节", "cate_name": "美团", "desc": "每日领券",
             "h5": "https://example.com/mt", "start_date": "2026-08-26", "end_date": "2027-12-31"},
            {"act_id": 2, "act_name": "饿了么红包节", "h5": "https://example.com/ele",
             "start_date": "2020-12-10", "end_date": "2030-12-10"},
            {"act_id": 3, "act_name": "滴滴出行券", "h5": "https://example.com/didi",
             "start_date": "2026-01-01", "end_date": "2026-12-28"},
            {"act_id": 4, "act_name": "酒店优惠", "h5": "https://example.com/hotel",
             "start_date": "2026-01-01", "end_date": ""},
            {"act_id": 5, "act_name": "已过期活动", "h5": "https://example.com/old",
             "start_date": "2025-01-01", "end_date": "2026-12-27"},
            {"act_id": 6, "act_name": "无链接活动", "h5": "", "end_date": "2027-01-01"},
            {"act_id": 7, "act_name": "", "desc": "只有描述", "h5": "https://example.com/noname"},
        ]
        normalized = normalize_shenghuo_items(raw, now_ts=now_ts)
        names = [x["act_name"] for x in normalized]
        self.assertEqual(names, ["美团神券节", "饿了么红包节", "滴滴出行券", "酒店优惠"])
        self.assertNotIn("已过期活动", names)
        self.assertNotIn("无链接活动", names)
        self.assertNotIn("只有描述", names)
        messages = format_coupon_messages(raw, now_ts=now_ts)
        text = "\n".join(messages)
        self.assertIn('href="https://example.com/mt"', text)
        self.assertIn("美团神券节", text)
        self.assertIn("饿了么红包节", text)
        self.assertIn("滴滴出行券", text)
        self.assertIn("酒店优惠", text)
        self.assertIn("2026-08-26 ~ 2027-12-31", plain(text))
        self.assertNotIn("已过期活动", text)
        self.assertNotIn("无链接活动", text)
        for message in messages:
            self.assertLessEqual(len(plain(message)), 3500)
            self.assertTrue(tags_balanced(message))

    def test_public_client_rank_fallback_search_coupon_params_and_rate_limit(self):
        async def run():
            seen: list[tuple[str, str, dict]] = []

            def handler(request: httpx.Request) -> httpx.Response:
                seen.append((request.method, request.url.path, dict(request.url.params)))
                if request.url.path == "/api/v1/rank":
                    if request.url.params.get("act") == "today":
                        return httpx.Response(404, json={"code": 404, "msg": "未知榜单 act：today"})
                    return httpx.Response(200, json={"code": 0, "data": {"items": [
                        {"id": 1, "title": "标题", "url": "https://new.xianbao.fun/haodan/1.html"}
                    ]}})
                if request.url.path == "/api/v1/search":
                    return httpx.Response(200, json={"code": 0, "data": {"items": [
                        {"id": 2, "title": "咖啡", "url": "https://new.xianbao.fun/haodan/2.html", "price": 12.5}
                    ]}})
                if request.url.path == "/api/v1/shenghuo":
                    return httpx.Response(200, json={"code": 0, "data": {"items": [
                        {"act_id": 1, "act_name": "活动", "h5": "https://u.example.com/1", "end_date": "2030-01-01"}
                    ]}})
                return httpx.Response(404, json={"code": 404})

            client = XianbaoPublicClient(transport=httpx.MockTransport(handler))
            try:
                self.assertEqual(client._timeout, 6.0)
                self.assertEqual(client._mcp_timeout, 3.0)
                rank = await client.fetch_rank("yixiaoshi", 10)
                self.assertEqual(rank[0]["title"], "标题")
                self.assertEqual(rank[0]["price"], None)
                today = await client.fetch_rank("today", 10)
                self.assertEqual(today[0]["title"], "标题")
                search = await client.fetch_search("咖啡豆", 10)
                self.assertEqual(search[0]["price"], 12.5)
                coupons = await client.fetch_shenghuo(12)
                self.assertEqual(coupons[0]["act_name"], "活动")
                with self.assertRaises(XianbaoPublicError):
                    await client.fetch_search("   ", 10)
                self.assertEqual(seen[0][2].get("act"), "yixiaoshi")
                self.assertEqual(seen[0][2].get("limit"), "10")
                self.assertEqual(seen[1][2].get("act"), "today")
                self.assertEqual(seen[2][2].get("act"), "jintian")  # real API valid act fallback
                search_seen = [x for x in seen if x[1] == "/api/v1/search"][0]
                self.assertEqual(search_seen[2], {"q": "咖啡豆", "limit": "10"})
                coupon_seen = [x for x in seen if x[1] == "/api/v1/shenghuo"][0]
                self.assertEqual(coupon_seen[2], {"pageSize": "12"})
            finally:
                await client.aclose()

            # 429 honors Retry-After, friendly Chinese error, no retry storm.
            clock = [100.0]
            calls = []

            def limited(request: httpx.Request) -> httpx.Response:
                calls.append(request)
                return httpx.Response(429, headers={"Retry-After": "7"}, json={"code": 429, "msg": "slow down"})

            client2 = XianbaoPublicClient(transport=httpx.MockTransport(limited), clock=lambda: clock[0])
            try:
                with self.assertRaises(XianbaoRateLimitError) as ctx:
                    await client2.fetch_rank("yixiaoshi", 10)
                self.assertEqual(ctx.exception.retry_after, 7)
                self.assertIn("限流", str(ctx.exception))
                self.assertIn("7 秒", str(ctx.exception))
                self.assertEqual(len(calls), 1)
                with self.assertRaises(XianbaoRateLimitError) as ctx2:
                    await client2.fetch_rank("yixiaoshi", 10)
                self.assertEqual(len(calls), 1)
                self.assertLessEqual(ctx2.exception.retry_after, 7)
                clock[0] = 108.0
                with self.assertRaises(XianbaoRateLimitError):
                    # Still limited because handler returns 429 again; allowed through cooldown though.
                    await client2.fetch_rank("yixiaoshi", 10)
                self.assertEqual(len(calls), 2)
            finally:
                await client2.aclose()

            # Max 20 requests/min per endpoint (sliding window) + background priority skip.
            clock3 = [200.0]
            ok_calls = []

            def ok(request: httpx.Request) -> httpx.Response:
                ok_calls.append(request)
                return httpx.Response(200, json={"code": 0, "data": {"items": []}})

            client3 = XianbaoPublicClient(transport=httpx.MockTransport(ok), clock=lambda: clock3[0])
            try:
                for _ in range(20):
                    await client3.fetch_rank("yixiaoshi", 5)
                with self.assertRaises(XianbaoRateLimitError):
                    await client3.fetch_rank("yixiaoshi", 5)
                self.assertEqual(len(ok_calls), 20)
                # Another endpoint has its own bucket.
                await client3.fetch_search("咖啡", 5)
                # 80% used on rank => background skipped without HTTP.
                self.assertFalse(client3._acquire("rank", background=True))
                # After window slides, allowed again.
                clock3[0] = 261.0
                await client3.fetch_rank("yixiaoshi", 5)
                self.assertEqual(len(ok_calls), 22)
            finally:
                await client3.aclose()

            limiter = SlidingWindowLimiter(limit=2, window=60, clock=lambda: 0.0)
            self.assertEqual(limiter.try_acquire(now=10.0), (True, 0))
            self.assertEqual(limiter.try_acquire(now=20.0), (True, 0))
            allowed, retry = limiter.try_acquire(now=30.0)
            self.assertFalse(allowed)
            self.assertEqual(retry, 40)
            self.assertEqual(limiter.try_acquire(now=70.0), (True, 0))
            self.assertEqual(parse_retry_after("7"), 7)
            self.assertEqual(parse_retry_after(""), 60)
            self.assertEqual(parse_retry_after("garbage"), 60)

        asyncio.run(run())


class ConsensusAdapterTests(Phase32Base):
    def test_id_extraction_never_uses_smzdm_id(self):
        self.assertIsNone(article_id_from_record({"source_url": "https://www.smzdm.com/p/900000001/"}))
        self.assertIsNone(article_id_from_record({
            "source_url": "https://www.smzdm.com/p/900000001/", "xianbao_post_id": "900000001"
        }))
        self.assertIsNone(article_id_from_record({"xianbao_post_id": "900000001", "source_url": "https://www.smzdm.com/p/1/"}))
        self.assertEqual(article_id_from_record({"xianbao_post_id": "900000001"}), "900000001")
        self.assertEqual(
            article_id_from_record({"source_url": "https://new.xianbao.fun/haodan/900000001.html"}),
            "900000001",
        )
        self.assertEqual(
            article_id_from_record({
                "xianbao_post_id": "900000001", "source_url": "https://new.xianbao.fun/haodan/900000001.html"
            }),
            "900000001",
        )
        self.assertIsNone(extract_xianbao_article_id("https://www.smzdm.com/p/900000001/"))
        self.assertIsNone(extract_xianbao_article_id("https://new.xianbao.fun/haodan/abc.html"))
        self.assertIsNone(extract_xianbao_article_id("javascript:alert(1)"))

    def test_status_summary_schema_degrade_and_cache(self):
        async def run():
            clock = [1000.0]
            requests: list[dict] = []

            def handler(request: httpx.Request) -> httpx.Response:
                body = json.loads(request.content.decode("utf-8"))
                requests.append(body)
                ids = body["params"]["arguments"]["ids"]
                summaries = {}
                for article_id in ids.split(","):
                    if article_id == "101":
                        summaries[article_id] = {"alive": 1, "dead": 2, "done": 0, "total": 3, "result": 2, "burst": 0,
                                                 "url": f"https://new.xianbao.fun/haodan/{article_id}.html"}
                    elif article_id == "102":
                        summaries[article_id] = {"alive": 0, "dead": 0, "done": 4, "total": 4, "result": 3, "burst": 0}
                    elif article_id == "103":
                        summaries[article_id] = {"alive": 5, "dead": 0, "done": 0, "total": 5, "result": 1, "burst": 0}
                    elif article_id == "104":
                        summaries[article_id] = {"alive": 0, "dead": 5, "done": 0, "total": 5, "result": 2, "burst": 1}
                    elif article_id == "105":
                        summaries[article_id] = {"alive": 0, "dead": 0, "done": 0, "total": 0, "result": 2, "burst": 0}
                text_payload = json.dumps({"count": len(summaries), "summaries": summaries}, ensure_ascii=False)
                return httpx.Response(
                    200,
                    json={
                        "jsonrpc": "2.0",
                        "id": body.get("id"),
                        "result": {
                            "content": [{"type": "text", "text": text_payload}],
                            "structuredContent": {"count": len(summaries), "summaries": summaries},
                        },
                    },
                )

            client = XianbaoPublicClient(transport=httpx.MockTransport(handler), clock=lambda: clock[0])
            try:
                summaries = await client.status_summary(["101", "102", "103", "104", "105", "999", "smzdm"])
                self.assertEqual(requests[0]["method"], "tools/call")
                self.assertEqual(requests[0]["params"]["name"], "xianbao_status_summary")
                self.assertEqual(requests[0]["params"]["arguments"]["ids"], "101,102,103,104,105,999")
                self.assertEqual(summaries["101"]["state"], "expired")
                self.assertEqual(summaries["102"]["state"], "soldout")
                self.assertEqual(summaries["103"]["state"], "alive")
                self.assertEqual(summaries["104"]["state"], "unknown")  # burst=1 forces unknown
                self.assertEqual(summaries["105"]["state"], "unknown")  # total=0 => unknown
                self.assertEqual(summaries["999"]["state"], "unknown")  # missing from result
                self.assertEqual(summaries["101"]["url"], "https://new.xianbao.fun/haodan/101.html")
                self.assertTrue(is_invalid_consensus(summaries["101"]))
                self.assertTrue(is_invalid_consensus(summaries["102"]))
                self.assertFalse(is_invalid_consensus(summaries["103"]))
                self.assertFalse(is_invalid_consensus(summaries["104"]))
                self.assertFalse(is_invalid_consensus(summaries["105"]))
                invalid = await client.invalid_ids(["101", "102", "103"])
                self.assertEqual(invalid, {"101", "102"})
                # Cached for 5 minutes: only the initial batch call + the invalid_ids call hitting 103? 103 cached too.
                self.assertEqual(len(requests), 1)
                clock[0] += 301.0
                await client.status_summary(["101"])
                self.assertEqual(len(requests), 2)
            finally:
                await client.aclose()

            # Degrade on timeout / 401 / 429 / bad payload without raising.
            modes = iter([
                "timeout", "401", "429", "badjson", "rpc_error",
            ])
            fail_calls = []

            def failing(request: httpx.Request) -> httpx.Response:
                fail_calls.append(request)
                mode = next(modes)
                if mode == "timeout":
                    raise httpx.ReadTimeout("timeout", request=request)
                if mode == "401":
                    return httpx.Response(401, json={"error": "auth required"})
                if mode == "429":
                    return httpx.Response(429, headers={"Retry-After": "30"}, json={"error": "rate"})
                if mode == "badjson":
                    return httpx.Response(200, text="not-json")
                return httpx.Response(200, json={"jsonrpc": "2.0", "id": 1, "error": {"code": -32601, "message": "no"}})

            clock2 = [500.0]
            client2 = XianbaoPublicClient(transport=httpx.MockTransport(failing), clock=lambda: clock2[0])
            try:
                for idx in range(5):
                    result = await client2.status_summary([str(500 + idx)])
                    self.assertEqual(result[str(500 + idx)]["state"], "unknown")
                    clock2[0] += 301.0
                self.assertEqual(len(fail_calls), 5)
                self.assertEqual(client2._mcp_timeout, 3.0)
            finally:
                await client2.aclose()
            # total=0 normalized unknown even if result says expired; counts fallback still validates
            self.assertEqual(normalize_status_summary("1", {"result": 2, "total": 0})["state"], "unknown")
            self.assertEqual(normalize_status_summary("1", {"result": 2, "dead": 2})["state"], "expired")
            self.assertEqual(normalize_status_summary("1", None)["state"], "unknown")

        asyncio.run(run())

    def test_today_hides_consensus_invalid_and_never_sends_smzdm_ids(self):
        now = int(time.time())
        with connect(self.db) as conn:
            # xianbao site article, consensus invalid
            conn.execute(
                """INSERT INTO price_history (id, source, category, brand, product_key, cash_unit_price,
                   effective_unit_price, standard_unit_label, raw_title, created_at, is_deleted,
                   source_url, xianbao_post_id) VALUES (1,'xianbao_site','米-五常稻花香','品牌A','五常大米',
                   4.0,4.0,'元/斤','社区失效线报',?,0,'https://new.xianbao.fun/haodan/1001.html','1001')""",
                (now - 5,),
            )
            # xianbao site article, consensus alive/unknown
            conn.execute(
                """INSERT INTO price_history (id, source, category, brand, product_key, cash_unit_price,
                   effective_unit_price, standard_unit_label, raw_title, created_at, is_deleted,
                   source_url, xianbao_post_id) VALUES (2,'xianbao_site','米-五常稻花香','品牌B','五常大米',
                   4.5,4.5,'元/斤','仍有效线报',?,0,'https://new.xianbao.fun/haodan/1002.html','1002')""",
                (now - 4,),
            )
            # smzdm article should never be queried by numeric smzdm id
            conn.execute(
                """INSERT INTO price_history (id, source, category, brand, product_key, cash_unit_price,
                   effective_unit_price, standard_unit_label, raw_title, created_at, is_deleted,
                   source_url, xianbao_post_id) VALUES (3,'xianbao_zdm','米-五常稻花香','品牌C','五常大米',
                   4.8,4.8,'元/斤','值得买线报',?,0,'https://www.smzdm.com/p/900000001/','900000001')""",
                (now - 3,),
            )
        fake = FakePublic()
        fake.invalid = {"1001"}

        async def run():
            tg = RecordingTelegram(self.db, xianbao_public=fake)
            try:
                await tg.send_text("今天")
                return tg.sent_texts()
            finally:
                await tg.close()

        text = "\n".join(asyncio.run(run()))
        self.assertNotIn("品牌A", text)  # xianbao site row hidden by consensus
        self.assertIn("品牌B", text)  # xianbao site row kept (unknown/alive)
        self.assertIn("品牌C", text)  # smzdm row kept, never queried by smzdm numeric ID
        self.assertIn("已隐藏 1 条社区共识失效/售罄", text)
        queried = [x for call in fake.invalid_calls for x in call]
        self.assertEqual(sorted(queried), ["1001", "1002"])
        self.assertNotIn("900000001", queried)

    def test_search_filters_consensus_invalid(self):
        fake = FakePublic()
        fake.search_items = [
            {"id": 1, "title": "失效咖啡线报", "url": "https://new.xianbao.fun/haodan/2001.html",
             "price": 19.9, "published_text": "2026-12-28 10:00"},
            {"id": 2, "title": "有效咖啡线报", "url": "https://new.xianbao.fun/haodan/2002.html",
             "price": 23.7, "published_text": "2026-12-28 11:00"},
        ]
        fake.invalid = {"2001"}

        async def run():
            tg = RecordingTelegram(self.db, xianbao_public=fake)
            try:
                await tg.send_text("搜 咖啡豆")
                await tg.send_text("搜")
                await tg.send_text("/search 咖啡豆")
                return tg.sent_texts()
            finally:
                await tg.close()

        texts = asyncio.run(run())
        first = texts[0]
        self.assertNotIn("失效咖啡线报", first)
        self.assertIn("有效咖啡线报", first)
        self.assertIn("¥23.7", plain(first))
        self.assertIn(SEARCH_NOTE, plain(first))
        self.assertIn("请发送「搜 关键词」", texts[1])
        self.assertEqual(fake.search_calls, [("咖啡豆", 10), ("咖啡豆", 10)])

    def test_delayed_notify_consensus_abandons_as_expired_invalid(self):
        now = 1_800_000_000
        with connect(self.db) as conn:
            conn.execute(
                "INSERT INTO card_snapshots (card_id, source, source_url, created_at, updated_at) VALUES (?,?,?,?,?)",
                ("card-xb-1", "xianbao_site", "https://new.xianbao.fun/haodan/3001.html", now - 1000, now - 1000),
            )
            conn.execute(
                "INSERT INTO card_snapshots (card_id, source, source_url, created_at, updated_at) VALUES (?,?,?,?,?)",
                ("card-smzdm-1", "xianbao_zdm", "https://www.smzdm.com/p/3002/", now - 1000, now - 1000),
            )
        old_id = enqueue_notification(
            self.db, event_id=1, chat_id=42, html_text="<b>延迟线报</b>", reply_markup_json=None,
            now=now - 1000, expires_at=now + 3600, card_id="card-xb-1",
        )
        smzdm_id = enqueue_notification(
            self.db, event_id=2, chat_id=42, html_text="<b>值得买延迟线报</b>", reply_markup_json=None,
            now=now - 1000, expires_at=now + 3600, card_id="card-smzdm-1",
        )
        recent_id = enqueue_notification(
            self.db, event_id=3, chat_id=42, html_text="<b>刚入队线报</b>", reply_markup_json=None,
            now=now - 10, expires_at=now + 3600, card_id="card-xb-1",
        )
        fake = FakePublic()
        fake.invalid = {"3001"}

        class Sender:
            def __init__(self):
                self.sent: list[int] = []

            async def send_message(self, text, **kwargs):
                self.sent.append(int(kwargs.get("chat_id") or 0))
                return True

        # First process: old xianbao queued item is abandoned; smzdm and recent items still send.
        sender = Sender()
        dispatcher = NotificationDispatcher(self.db, sender, xianbao_public=fake)
        actions = asyncio.run(dispatcher.process_due(now=now))
        self.assertIn(f"expired_invalid:{old_id}", actions)
        self.assertNotIn("card-xb-1", actions)
        self.assertEqual(len(sender.sent), 2)
        with connect(self.db) as conn:
            statuses = {
                int(row["id"]): row["status"]
                for row in conn.execute("SELECT id, status FROM notify_queue").fetchall()
            }
        self.assertEqual(statuses[old_id], "expired_invalid")
        self.assertEqual(statuses[smzdm_id], "sent")
        self.assertEqual(statuses[recent_id], "sent")
        # smzdm numeric ID was never queried; only confirmed xianbao site ID 3001.
        self.assertEqual(fake.invalid_calls, [["3001"]])
        self.assertGreater(DELAYED_CONSENSUS_THRESHOLD_SECONDS, 0)


class ManualBuyTests(Phase32Base):
    async def _make_bot(self, payload: dict, *, handler_calls: list | None = None):
        ds = DeepSeekClient(
            api_key="test-key",
            retry_delay=0,
            transport=httpx.MockTransport(llm_http_handler(payload, handler_calls)),
        )
        tg = RecordingTelegram(self.db, deepseek=ds)
        return tg, ds

    async def test_manual_buy_full_flow_edit_quantity_and_undo(self):
        calls: list = []
        tg, ds = await self._make_bot(analysis_payload(), handler_calls=calls)
        try:
            await tg.send_text("记账 五常大米 5kg 39.9元")
            payload = tg.last_send()
            text = payload["text"]
            self.assertEqual(text, "✅ 已记入个人实买账本｜五常大米 5kg，实付 ¥39.90 → ¥3.99 / 斤")
            markup = payload["reply_markup"]["inline_keyboard"]
            callbacks = [b["callback_data"] for row in markup for b in row]
            self.assertEqual(callbacks, ["pe:1:p", "pe:1:q", "pu:1"])
            labels = [b["text"] for row in markup for b in row]
            self.assertTrue(any("改实付价" in t for t in labels))
            self.assertTrue(any("改数量" in t for t in labels))
            self.assertTrue(any("撤销" in t for t in labels))
            purchases = list_purchases(self.db)
            self.assertEqual(len(purchases), 1)
            p = purchases[0]
            self.assertEqual(p["source"], "manual")
            self.assertEqual(p["cash_total_cents"], 3990)
            self.assertAlmostEqual(p["effective_unit_price"], 3.99)
            self.assertAlmostEqual(p["total_standard_units"], 10.0)
            self.assertEqual(p["spec_summary"], "5kg，共 10 斤")
            self.assertEqual(p["category"], "米-五常稻花香")
            self.assertTrue(p["item_match_key"].startswith("五常|米-五常稻花香|五常大米|"))
            today = beijing_day(int(time.time()))
            self.assertEqual(get_llm_usage(self.db, today)["calls"], 1)
            self.assertEqual(len(calls), 1)
            request_body = json.loads(calls[0].content.decode("utf-8"))
            self.assertEqual(request_body["model"], "deepseek-flash")
            self.assertTrue(request_body["response_format"]["type"] == "json_object")

            # Edit price via Phase 3.1 callback/session.
            await tg.send_callback("pe:1:p")
            prompt_payload = tg.last_send()
            self.assertIn("新的实付总价", prompt_payload["text"])
            await tg.send_text("45", update_id=2)
            p = get_purchase(self.db, 1)
            self.assertEqual(p["cash_total_cents"], 4500)
            self.assertAlmostEqual(p["effective_unit_price"], 4.5)
            self.assertEqual(p["version"], 2)

            # Edit quantity via callback/session: 2 bags => 20 jin, effective total stays 45.00.
            await tg.send_callback("pe:1:q")
            await tg.send_text("2", update_id=3)
            p = get_purchase(self.db, 1)
            self.assertEqual(p["buy_quantity"], 2)
            self.assertAlmostEqual(p["total_standard_units"], 20.0)
            self.assertAlmostEqual(p["effective_unit_price"], 2.25)
            self.assertEqual(p["version"], 3)

            # Undo.
            await tg.send_callback("pu:1")
            p = get_purchase(self.db, 1)
            self.assertEqual(p["is_deleted"], 1)
            self.assertEqual(list_purchases(self.db), [])
        finally:
            await tg.close()
            await ds.aclose()

    async def test_manual_buy_missing_spec_or_amount_asks_complete_without_write(self):
        cases = [
            (analysis_payload(unit_spec_value=None, unit_spec_unit=None), "缺少商品规格"),
            (analysis_payload(final_cash_price=None, parse_confidence="low"), "缺少实付金额"),
            (analysis_payload(buy_quantity=None, price_scope="per_item"), "购买数量/件数未明确"),
            (analysis_payload(parse_confidence="low"), "信息不够完整明确"),
        ]
        for payload, expected in cases:
            tg, ds = await self._make_bot(payload)
            try:
                await tg.send_text("记账 山姆 五常大米 39.9元")
                text = tg.last_send()["text"]
                self.assertIn(expected, text)
                self.assertNotIn("已记入个人实买账本", text)
                self.assertEqual(list_purchases(self.db, include_deleted=True), [])
            finally:
                await tg.close()
                await ds.aclose()

    async def test_manual_buy_bypasses_prefilter_and_platform_blocks(self):
        # Seed dynamic blocklist + category mute; manual entry must still be recorded.
        with connect(self.db) as conn:
            conn.execute(
                "INSERT INTO dynamic_blocklist (keyword, created_at) VALUES (?, ?)", ("山姆", int(time.time()))
            )
            set_category_state(self.db, "米-五常稻花香", "muted", int(time.time()) + 86400, int(time.time()))
        tg, ds = await self._make_bot(analysis_payload(brand="柴火大院", series_or_product="五常大米"))
        try:
            await tg.send_text("记账 山姆 柴火大院 五常大米 5kg 39.9元")
            self.assertIn("已记入个人实买账本", tg.last_send()["text"])
            p = list_purchases(self.db)[0]
            self.assertEqual(p["source"], "manual")
            self.assertEqual(p["brand"], "柴火大院")
        finally:
            await tg.close()
            await ds.aclose()

    async def test_manual_buy_no_key_missing_content_and_daily_cap(self):
        tg = RecordingTelegram(self.db, deepseek=None)
        try:
            await tg.send_text("记账")
            self.assertIn("请发送「记账 商品 规格 实付金额」", tg.last_send()["text"])
            await tg.send_text("记账 五常大米 5kg 39.9元")
            self.assertIn("DeepSeek 未配置", tg.last_send()["text"])
            await tg.send_text("/buy")
            self.assertIn("请发送「记账 商品 规格 实付金额」", tg.last_send()["text"])
        finally:
            await tg.close()

        # Daily cap blocks before any HTTP call and gives a friendly Chinese notice.
        cap = 3
        now = int(time.time())
        day = beijing_day(now)
        for _ in range(cap):
            allowed, used, _cap, _first = reserve_llm_call(self.db, day, cap, now)
            self.assertTrue(allowed)
        calls: list = []
        ds = DeepSeekClient(
            api_key="test-key", retry_delay=0,
            transport=httpx.MockTransport(llm_http_handler(analysis_payload(), calls)),
        )
        tg = RecordingTelegram(self.db, deepseek=ds)
        tg.bot._daily_llm_cap = cap
        try:
            await tg.send_text("记账 五常大米 5kg 39.9元")
            text = tg.last_send()["text"]
            self.assertIn("今日智能记账额度已用完", text)
            self.assertIn("3/3", text)
            self.assertEqual(calls, [])
            self.assertEqual(list_purchases(self.db), [])
        finally:
            await tg.close()
            await ds.aclose()

    def test_manual_confirm_formatter_and_llm_usage_quota_check(self):
        confirm = format_manual_purchase_confirm({
            "brand": "五常", "series_or_product": "五常大米", "spec_summary": "5kg，共 10 斤",
            "cash_total_cents": 3990, "effective_unit_price": 3.99, "standard_unit_label": "元/斤",
        })
        self.assertEqual(confirm, "✅ 已记入个人实买账本｜五常大米 5kg，实付 ¥39.90 → ¥3.99 / 斤")
        with connect(self.db) as conn:
            cols = {r[1] for r in conn.execute("PRAGMA table_info(purchase_history)").fetchall()}
            self.assertIn("source", cols)
            ph_cols = {r[1] for r in conn.execute("PRAGMA table_info(price_history)").fetchall()}
            self.assertIn("xianbao_post_id", ph_cols)
            self.assertIn("source_url", ph_cols)


class MonthlyReportTests(Phase32Base):
    def _insert_purchase(self, *, pid: int, bought_at: int, category: str, brand: str, product_key: str,
                         units: float, cash_cents: int, rebate_cents: int = 0, deleted: int = 0,
                         series: str = "", label: str = "元/斤", eff_unit: float | None = None,
                         item_match_key: str = "", source: str = "manual") -> None:
        if eff_unit is None:
            eff_unit = max(0, cash_cents - rebate_cents) / 100.0 / units
        with connect(self.db) as conn:
            conn.execute(
                """INSERT INTO purchase_history (
                       id, category, brand, product_key, cash_unit_price, standard_unit_label,
                       actual_total_price, total_standard_units, bought_at, chat_id, series_or_product,
                       item_match_key, spec_summary, cash_total_cents, rebate_expected_cents,
                       effective_total_cents, is_deleted, effective_unit_price, source
                   ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                (
                    pid, category, brand, product_key, cash_cents / 100.0 / units, label,
                    cash_cents / 100.0, units, bought_at, 42, series or product_key,
                    item_match_key or f"{brand}|{category}|{series or product_key}", f"{units}斤",
                    cash_cents, rebate_cents, max(0, cash_cents - rebate_cents), deleted, eff_unit, source,
                ),
            )

    def _insert_price(self, *, category: str, brand: str, product_key: str, label: str, unit_price: float,
                      created_at: int, deleted: int = 0) -> None:
        with connect(self.db) as conn:
            conn.execute(
                """INSERT INTO price_history (source, category, brand, product_key, cash_unit_price,
                       effective_unit_price, standard_unit_label, is_deleted, created_at, calc_version)
                   VALUES ('xianbao_zdm',?,?,?,?,?,?,?,?, 'p2.1-calc-1')""",
                (category, brand, product_key, unit_price, unit_price, label, deleted, created_at),
            )

    def _seed_report_data(self, now: int) -> None:
        oct_ts = int(datetime(2026, 10, 15, 12, 0, tzinfo=BJ_TZ).timestamp())
        nov10 = int(datetime(2026, 11, 10, 12, 0, tzinfo=BJ_TZ).timestamp())
        nov11 = int(datetime(2026, 11, 11, 12, 0, tzinfo=BJ_TZ).timestamp())
        nov12 = int(datetime(2026, 11, 12, 12, 0, tzinfo=BJ_TZ).timestamp())
        nov13 = int(datetime(2026, 11, 13, 12, 0, tzinfo=BJ_TZ).timestamp())
        nov15 = int(datetime(2026, 11, 15, 12, 0, tzinfo=BJ_TZ).timestamp())
        nov16 = int(datetime(2026, 11, 16, 12, 0, tzinfo=BJ_TZ).timestamp())
        nov17 = int(datetime(2026, 11, 17, 12, 0, tzinfo=BJ_TZ).timestamp())
        nov20 = int(datetime(2026, 11, 20, 12, 0, tzinfo=BJ_TZ).timestamp())
        nov25 = int(datetime(2026, 11, 25, 12, 0, tzinfo=BJ_TZ).timestamp())
        # Active November purchases:
        # 1) rice 5kg => 10 jin, paid 39.90, comparable avg 5.00/jin => savings 10.10
        self._insert_purchase(pid=1, bought_at=nov15, category="米-五常稻花香", brand="柴火大院",
                              product_key="五常大米", series="五常大米", units=10.0, cash_cents=3990,
                              rebate_cents=0)
        # 2) oil 5L, paid 59.90, rebate expected 5.00, comparable avg 12.00/L => eff 10.98/L, savings 5.10
        self._insert_purchase(pid=2, bought_at=nov20, category="油-压榨花生油", brand="鲁花",
                              product_key="压榨花生油", series="压榨花生油", units=5.0, cash_cents=5990,
                              rebate_cents=500, label="元/L")
        # 3) paper 24 packs, no comparable price => counted not comparable, savings 0
        self._insert_purchase(pid=3, bought_at=nov25, category="纸品-抽纸常规3层", brand="维达",
                              product_key="抽纸", series="抽纸", units=24.0, cash_cents=2990,
                              rebate_cents=0, label="元/100抽")
        # 4) imported wash, deleted => excluded
        self._insert_purchase(pid=4, bought_at=nov20, category="进口-洗衣液", brand="狮王",
                              product_key="洗衣液", series="洗衣液", units=2.0, cash_cents=9900,
                              deleted=1, label="元/L")
        # 5) October purchase => excluded from November
        self._insert_purchase(pid=5, bought_at=oct_ts, category="米-五常稻花香", brand="柴火大院",
                              product_key="五常大米", series="五常大米", units=10.0, cash_cents=4500)
        # Comparators BEFORE each purchase (purchase-time fixed window), >=3 valid Beijing days:
        # rice 5.00/jin on Nov 10/11/12; oil 12.00/L on Nov 15/16/17; deleted/outside ignored.
        for ts in (nov10, nov11, nov12):
            self._insert_price(category="米-五常稻花香", brand="柴火大院", product_key="五常大米",
                               label="元/斤", unit_price=5.0, created_at=ts)
        self._insert_price(category="米-五常稻花香", brand="柴火大院", product_key="五常大米",
                           label="元/斤", unit_price=99.0, created_at=nov13, deleted=1)
        for ts in (nov15, nov16, nov17):
            self._insert_price(category="油-压榨花生油", brand="鲁花", product_key="压榨花生油",
                               label="元/L", unit_price=12.0, created_at=ts)
        # Old comparator outside 90 days should not affect the avg.
        old_ts = int((datetime(2026, 12, 1, 10, 0, tzinfo=BJ_TZ) - timedelta(days=200)).timestamp())
        self._insert_price(category="米-五常稻花香", brand="柴火大院", product_key="五常大米",
                           label="元/斤", unit_price=500.0, created_at=old_ts)

    def test_report_honest_cash_rebate_comparable_savings_and_groups(self):
        now = int(datetime(2026, 12, 1, 10, 0, tzinfo=BJ_TZ).timestamp())
        self._seed_report_data(now)
        report = build_monthly_report(self.db, 2026, 11, now=now)
        self.assertEqual(report["purchase_count"], 3)
        # Cash excludes deleted (99.00) and October (45.00); rebate expected is separate.
        self.assertEqual(report["cash_total_cents"], 3990 + 5990 + 2990)
        self.assertEqual(report["rebate_expected_cents"], 500)
        self.assertEqual(report["comparable_count"], 2)
        # (5.0 - 3.99) * 10 = 10.10 ; (12.0 - (59.90-5.00)/5) * 5 = (12-10.98)*5 = 5.10
        self.assertAlmostEqual(report["savings_total"], 15.20, places=2)
        groups = {g["name"]: g for g in report["groups"]}
        self.assertEqual(
            set(groups),
            {"早餐面点", "生鲜冻肉", "乳品", "柴米油盐", "日用纸品", "进口洗护", "其他"},
        )
        self.assertEqual(groups["生鲜冻肉"]["count"], 0)
        self.assertEqual(groups["乳品"]["count"], 0)
        self.assertEqual(groups["柴米油盐"]["count"], 2)
        self.assertEqual(groups["柴米油盐"]["cash_cents"], 3990 + 5990)
        self.assertEqual(groups["日用纸品"]["count"], 1)
        self.assertEqual(groups["日用纸品"]["cash_cents"], 2990)
        self.assertEqual(groups["进口洗护"]["count"], 0)
        self.assertEqual(groups["其他"]["count"], 0)
        messages = format_monthly_report_messages(report)
        text = "\n".join(messages)
        plain_text = plain(text)
        self.assertIn("家庭省钱月报（2026-11）", plain_text)
        self.assertIn("实付现金支出：¥129.70（3 笔）", plain_text)
        self.assertIn("另含预计返卡/返利 ¥5.00", plain_text)
        self.assertIn("单独列示，不计入实付现金", plain_text)
        self.assertIn("可比交易 2/3 笔，对比近期均价估算少花 ¥15.20", plain_text)
        self.assertIn("低于参考价合计：少花 ¥15.20", plain_text)
        self.assertIn("高于参考价合计：多花 ¥0.00", plain_text)
        self.assertEqual(report["above_reference_total"], 0.0)
        self.assertIn("早餐面点", plain_text)
        self.assertIn("柴米油盐", plain_text)
        self.assertIn("日用纸品", plain_text)
        self.assertIn("进口洗护", plain_text)
        self.assertIn("其他", plain_text)
        self.assertNotIn("¥134.70", plain_text)  # rebate must not be added to cash
        for message in messages:
            self.assertTrue(tags_balanced(message))
            self.assertLessEqual(len(plain(message)), 3500)

    def test_report_no_comparable_no_invented_savings_and_empty_month(self):
        now = int(datetime(2026, 12, 1, 10, 0, tzinfo=BJ_TZ).timestamp())
        nov15 = int(datetime(2026, 11, 15, 12, 0, tzinfo=BJ_TZ).timestamp())
        self._insert_purchase(pid=1, bought_at=nov15, category="纸品-抽纸常规3层", brand="维达",
                              product_key="抽纸", series="抽纸", units=24.0, cash_cents=2990, label="元/100抽")
        report = build_monthly_report(self.db, 2026, 11, now=now)
        self.assertEqual(report["purchase_count"], 1)
        self.assertEqual(report["comparable_count"], 0)
        self.assertEqual(report["savings_total"], 0.0)
        plain_text = plain("\n".join(format_monthly_report_messages(report)))
        self.assertIn("可比交易 0/1 笔，对比近期均价估算少花 ¥0.00", plain_text)
        # Empty month: honest message, no savings.
        empty = build_monthly_report(self.db, 2026, 10, now=now)
        self.assertEqual(empty["purchase_count"], 0)
        empty_text = plain("\n".join(format_monthly_report_messages(empty)))
        self.assertIn("本月暂无个人实买记录，不估算节省额", empty_text)
        self.assertNotIn("¥0.00", empty_text)
        # Date parsing.
        self.assertEqual(parse_month_argument([], now=now), (2026, 12))
        self.assertEqual(parse_month_argument(["2026-11"], now=now), (2026, 11))
        self.assertIsNone(parse_month_argument(["2026-13"], now=now))
        self.assertIsNone(parse_month_argument(["2026/11"], now=now))

    def test_report_replenishment_reminders_thresholds_config_and_mute(self):
        now = int(datetime(2026, 12, 28, 12, 0, tzinfo=BJ_TZ).timestamp())

        def days_ago(days: int) -> int:
            return now - days * 86400

        # A current-month purchase keeps the report non-empty while older purchases drive reminders.
        self._insert_purchase(pid=9, bought_at=now - 3600, category="调味-常规生抽老抽", brand="海天",
                              product_key="生抽", series="生抽", units=1.0, cash_cents=1290, label="元/500ml")
        # Oil 52d (over 45) - exact example text; rice 40d (over 30); paper 40d (over 35);
        # frozen 30d (over 25); imported 70d (over 60) => max 3 sorted by most overdue.
        self._insert_purchase(pid=1, bought_at=days_ago(52), category="油-压榨花生油", brand="鲁花",
                              product_key="压榨花生油", series="压榨花生油", units=5.0, cash_cents=5990, label="元/L")
        self._insert_purchase(pid=2, bought_at=days_ago(40), category="米-五常稻花香", brand="柴火大院",
                              product_key="五常大米", series="五常大米", units=10.0, cash_cents=3990)
        self._insert_purchase(pid=3, bought_at=days_ago(40), category="纸品-抽纸常规3层", brand="维达",
                              product_key="抽纸", series="抽纸", units=24.0, cash_cents=2990, label="元/100抽")
        self._insert_purchase(pid=4, bought_at=days_ago(30), category="面点-常规猪肉水饺馄饨", brand="三全",
                              product_key="猪肉水饺", series="猪肉水饺", units=3.0, cash_cents=2990)
        self._insert_purchase(pid=5, bought_at=days_ago(70), category="进口-洗衣液", brand="狮王",
                              product_key="洗衣液", series="洗衣液", units=2.0, cash_cents=9900, label="元/L")
        report = build_monthly_report(self.db, 2026, 12, now=now)
        reminders = report["reminders"]
        self.assertGreaterEqual(len(reminders), 1)
        self.assertLessEqual(len(reminders), 3)
        oil = next(r for r in reminders if r["key"] == "oil")
        self.assertEqual(oil["days"], 52)
        self.assertEqual(oil["command"], "缺货 油-压榨花生油")
        self.assertEqual(oil["text"], "上次买压榨花生油已过去 52 天，快见底可发 缺货 油-压榨花生油")
        self.assertIn("上次买压榨花生油已过去 52 天，快见底可发 缺货 油-压榨花生油",
                      plain("\n".join(format_monthly_report_messages(report))))
        # low/muted category is suppressed (use full category keyword as category_state).
        set_category_state(self.db, "油-压榨花生油", "low", None, now)
        set_category_state(self.db, "米-五常稻花香", "muted", now + 86400, now)
        report2 = build_monthly_report(self.db, 2026, 12, now=now)
        keys = {r["key"] for r in report2["reminders"]}
        self.assertNotIn("oil", keys)
        self.assertNotIn("rice", keys)
        # Thresholds configurable in rules.yaml / RuleSet; defaults in code.
        self.assertEqual(DEFAULT_REPURCHASE_DAYS, {"oil": 45, "rice": 30, "paper": 35, "frozen": 25, "imported": 60})
        self.assertEqual(repurchase_thresholds(RuleSet(repurchase_days={"oil": 60}))["oil"], 60)
        self.assertEqual(repurchase_thresholds({"repurchase_days": {"rice": 10}})["rice"], 10)
        example_rules = load_rules(RULES_EXAMPLE)
        self.assertEqual(example_rules.repurchase_days["oil"], 45)
        # With oil threshold 60, 52d is no longer due.
        report3 = build_monthly_report(self.db, 2026, 12, now=now, rules=RuleSet(repurchase_days={"oil": 60}))
        self.assertNotIn("oil", {r["key"] for r in report3["reminders"]})
        # Only future-dated purchase => no old reminders for it.
        self._insert_purchase(pid=99, bought_at=now - 3600, category="油-压榨花生油", brand="鲁花",
                              product_key="压榨花生油", series="压榨花生油", units=5.0, cash_cents=5990, label="元/L")
        report4 = build_monthly_report(self.db, 2026, 12, now=now)
        self.assertNotIn("oil", {r["key"] for r in report4["reminders"]})

    def test_monthly_auto_push_once_skip_empty_and_switch_default(self):
        sender_calls: list[str] = []

        class Sender:
            async def send_message(self, text, **kwargs):
                sender_calls.append(text)
                return True

        # Day 1 09:59 => not due; day 2 10:00 => not due; day 1 10:00 => sent once for previous month.
        now_due = int(datetime(2026, 12, 1, 10, 0, tzinfo=BJ_TZ).timestamp())
        nov15 = int(datetime(2026, 11, 15, 12, 0, tzinfo=BJ_TZ).timestamp())
        self._insert_purchase(pid=1, bought_at=nov15, category="米-五常稻花香", brand="柴火大院",
                              product_key="五常大米", series="五常大米", units=10.0, cash_cents=3990)
        sender = Sender()
        early = int(datetime(2026, 12, 1, 9, 59, tzinfo=BJ_TZ).timestamp())
        self.assertEqual(asyncio.run(maybe_send_monthly_report(self.db, sender, now=early)), "not_due")
        self.assertEqual(sender_calls, [])
        late = int(datetime(2026, 12, 2, 10, 0, tzinfo=BJ_TZ).timestamp())
        self.assertEqual(asyncio.run(maybe_send_monthly_report(self.db, sender, now=late)), "not_due")
        self.assertEqual(asyncio.run(maybe_send_monthly_report(self.db, sender, now=now_due)), "sent")
        self.assertEqual(len(sender_calls), 1)
        self.assertIn("家庭省钱月报（2026-11）", plain(sender_calls[0]))
        # Persisted marker prevents duplicate across restarts / repeated loop ticks.
        self.assertEqual(asyncio.run(maybe_send_monthly_report(self.db, sender, now=now_due)), "already_sent")
        self.assertEqual(asyncio.run(maybe_send_monthly_report(self.db, sender, now=now_due + 60)), "already_sent")
        self.assertEqual(len(sender_calls), 1)
        with connect(self.db) as conn:
            marker = conn.execute(
                "SELECT 1 FROM alert_dedup WHERE dedup_key = 'monthly_report:2026-11'"
            ).fetchone()
            self.assertIsNotNone(marker)

        # Empty previous month: silently skipped, sender not called, marker stored.
        db2 = str(self.tmp_dir / "empty.db")
        init_db(db2)
        jan1 = int(datetime(2027, 1, 1, 10, 0, tzinfo=BJ_TZ).timestamp())
        sender2_calls: list[str] = []

        class Sender2:
            async def send_message(self, text, **kwargs):
                sender2_calls.append(text)
                return True

        self.assertEqual(asyncio.run(maybe_send_monthly_report(db2, Sender2(), now=jan1)), "empty_skipped")
        self.assertEqual(sender2_calls, [])
        self.assertEqual(asyncio.run(maybe_send_monthly_report(db2, Sender2(), now=jan1)), "already_sent")
        with connect(db2) as conn:
            self.assertIsNotNone(conn.execute(
                "SELECT 1 FROM alert_dedup WHERE dedup_key = 'monthly_report:2026-12'"
            ).fetchone())
        # Open candidate safe default-off switch with env override.
        self.assertFalse(Settings().enable_monthly_report)
        with mock.patch.dict(os.environ, {"ENABLE_MONTHLY_REPORT": "false"}, clear=False):
            self.assertFalse(load_settings(seed_dotenv=False).enable_monthly_report)
        with mock.patch.dict(os.environ, {"ENABLE_MONTHLY_REPORT": "true"}, clear=False):
            self.assertTrue(load_settings(seed_dotenv=False).enable_monthly_report)

    async def test_bot_report_command_default_and_specified_month(self):
        now = int(time.time())
        self._insert_purchase(pid=1, bought_at=now - 3600, category="米-五常稻花香", brand="柴火大院",
                              product_key="五常大米", series="五常大米", units=10.0, cash_cents=3990)
        tg = RecordingTelegram(self.db)
        try:
            await tg.send_text("月报")
            current_month = datetime.fromtimestamp(now, BJ_TZ).strftime("%Y-%m")
            text = plain(tg.last_send()["text"])
            self.assertIn(f"家庭省钱月报（{current_month}）", text)
            self.assertIn("实付现金支出", text)
            await tg.send_text("月报 2026-11")
            self.assertIn("家庭省钱月报（2026-11）", plain(tg.last_send()["text"]))
            self.assertIn("本月暂无个人实买记录", plain(tg.last_send()["text"]))
            await tg.send_text("月报 2026-13")
            self.assertIn("月份格式不对", plain(tg.last_send()["text"]))
            await tg.send_text("/report 2026-11")
            self.assertIn("2026-11", plain(tg.last_send()["text"]))
        finally:
            await tg.close()


class CommandRoutingAndHelpTests(Phase32Base):
    def test_chinese_and_slash_routing_for_all_new_commands(self):
        self.assertEqual(parse_user_command("热榜"), ("hot", []))
        self.assertEqual(parse_user_command("热榜 今日"), ("hot", ["今日"]))
        self.assertEqual(parse_user_command("热榜 3小时"), ("hot", ["3小时"]))
        self.assertEqual(parse_user_command("/hot 今日"), ("hot", ["今日"]))
        self.assertEqual(parse_user_command("搜 咖啡豆"), ("search", ["咖啡豆"]))
        self.assertEqual(parse_user_command("搜"), ("search", []))
        self.assertEqual(parse_user_command("/search 咖啡豆"), ("search", ["咖啡豆"]))
        self.assertEqual(parse_user_command("红包"), ("coupon", []))
        self.assertEqual(parse_user_command("外卖券"), ("coupon", []))
        self.assertEqual(parse_user_command("/coupon"), ("coupon", []))
        self.assertEqual(parse_user_command("记账 五常大米 5kg 39.9元"), ("buy", ["五常大米 5kg 39.9元"]))
        self.assertEqual(parse_user_command("记账"), ("buy", []))
        self.assertEqual(parse_user_command("/buy 五常大米 5kg 39.9元"), ("buy", ["五常大米", "5kg", "39.9元"]))
        self.assertEqual(parse_user_command("月报"), ("report", []))
        self.assertEqual(parse_user_command("月报 2026-11"), ("report", ["2026-11"]))
        self.assertEqual(parse_user_command("/report 2026-11"), ("report", ["2026-11"]))
        # Legacy triggers remain intact.
        self.assertEqual(parse_user_command("今天"), ("today", []))
        self.assertEqual(parse_user_command("帮助"), ("help", []))
        self.assertEqual(parse_user_command("菜单"), ("help", []))
        self.assertEqual(parse_user_command("查价 五常大米"), ("price", ["五常大米"]))

    def test_help_and_bot_commands_cover_grouped_full_chinese_reference(self):
        names = [c["command"] for c in BOT_COMMANDS]
        for expected in ("help", "hot", "search", "coupon", "recent", "today", "price", "buy",
                         "bought", "report", "low", "mute", "normal", "block", "blocks",
                         "unblock", "status", "ping"):
            self.assertIn(expected, names)
        self.assertEqual(len(names), len(set(names)))
        for group in ("日常逛车", "个人账本", "总闸与静音", "系统状态"):
            self.assertIn(group, HELP_TEXT)
        for phrase in ("热榜", "搜 关键词", "红包 / 外卖券", "记账 内容", "月报 [YYYY-MM]",
                       "今天", "查价 关键词", "已买", "缺货 品类", "静音 品类", "恢复 品类",
                       "拉黑 关键词", "黑名单", "解封 关键词", "状态", "帮助 / 菜单", "ping"):
            self.assertIn(phrase, HELP_TEXT)

    async def test_hot_search_coupon_commands_render_and_friendly_rate_limit(self):
        fake = FakePublic()
        fake.rank_items = [{
            "id": 1, "title": "热榜商品", "url": "https://new.xianbao.fun/haodan/1.html",
            "category": {"name": "好单线报"}, "published_text": "2026-12-28 19:30", "price": 9.9,
        }]
        fake.search_items = [{
            "id": 2, "title": "咖啡线报", "url": "https://new.xianbao.fun/haodan/2.html",
            "price": 23.7, "published_text": "2026-12-28 17:45",
        }]
        fake.coupon_items = [{
            "act_id": 1, "act_name": "美团神券节", "h5": "https://example.com/mt",
            "cate_name": "美团", "start_date": "2026-08-26", "end_date": "2027-12-31",
        }]
        tg = RecordingTelegram(self.db, xianbao_public=fake)
        try:
            await tg.send_text("热榜")
            self.assertIn("热榜商品", plain(tg.last_send()["text"]))
            await tg.send_text("热榜 今日")
            self.assertIn("今日榜", plain(tg.last_send()["text"]))
            await tg.send_text("热榜 3小时")
            self.assertIn("3小时榜", plain(tg.last_send()["text"]))
            await tg.send_text("热榜 9小时")
            self.assertIn("请发送「热榜」", plain(tg.last_send()["text"]))
            await tg.send_text("红包")
            self.assertIn("美团神券节", plain(tg.last_send()["text"]))
            await tg.send_text("外卖券")
            self.assertIn("美团神券节", plain(tg.last_send()["text"]))
        finally:
            await tg.close()
        self.assertEqual(fake.rank_calls, [("yixiaoshi", 10), ("today", 10), ("sanxiaoshi", 10)])
        self.assertEqual(fake.coupon_calls, [12, 12])

        fake.rank_error = XianbaoRateLimitError(12)
        tg2 = RecordingTelegram(self.db, xianbao_public=fake)
        try:
            await tg2.send_text("热榜")
            text = plain(tg2.last_send()["text"])
            self.assertIn("限流", text)
            self.assertIn("12 秒", text)
        finally:
            await tg2.close()


if __name__ == "__main__":
    unittest.main()
