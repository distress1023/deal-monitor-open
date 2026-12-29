"""Phase 3.2/v1.1.5 hardening regression tests (ledger, cache, sessions, report basis, media, region)."""
from __future__ import annotations

import asyncio
import json
import os
import tempfile
import time
import unittest
from contextlib import closing
from pathlib import Path
from unittest import mock

import httpx
import yaml
from fastapi.testclient import TestClient

from app.calculator import compute_price
from app.config import Settings, load_settings
from app.db import (
    connect,
    create_purchase_from_snapshot,
    get_active_bot_session,
    get_card_snapshot,
    get_purchase,
    init_db,
    list_purchases,
    restore_purchase,
    undo_purchase,
    update_purchase_fields,
)
from app.llm_parser import CALC_VERSION, LLMAnalysis, PROMPT_VERSION, build_parse_cache_key
from app.main import create_app
from app.media_fetcher import MediaFetcher, parse_smzdm_article
from app.models import RawDeal
from app.notifications import is_region_warning
from app.pipeline import evaluate_analysis
from app.reports import (
    REFERENCE_ALGO_VERSION,
    REFERENCE_MIN_DAYS,
    build_monthly_report,
    compute_reference_baseline,
    format_monthly_report_messages,
    month_bounds,
)
from app.telegram_bot import TelegramBot, format_status_message

REPO_ROOT = Path(__file__).resolve().parent.parent
RULES_EXAMPLE = REPO_ROOT / "config" / "rules.example.yaml"
DAY = 86400


def _plain(html_text: str) -> str:
    import html as html_lib
    import re
    return html_lib.unescape(re.sub(r"<[^>]+>", "", str(html_text or "")))


def _tempdir(testcase: unittest.TestCase) -> Path:
    path = Path(tempfile.mkdtemp(prefix="deal-monitor-p33-"))
    testcase.addCleanup(lambda: __import__("shutil").rmtree(path, True))
    return path


def _analysis_data(**overrides):
    data = {
        "is_target_deal": True,
        "category": "面点-常规猪肉水饺馄饨",
        "brand": "三全",
        "series_or_product": "猪肉水饺",
        "brand_tier": "head",
        "platform": "天猫超市",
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
        "evidence_quotes": ["500g 29.9元"],
        "uncertainties": [],
        "parse_confidence": "high",
        "region_restriction": None,
        "how_to_buy": "下单1件",
        "risk_flags": [],
    }
    data.update(overrides)
    return data


class RecordingTelegram:
    def __init__(self, db_path: str, **kwargs):
        self.db_path = db_path
        self.calls: list[dict] = []
        self._next_mid = 700
        self.bot = TelegramBot(
            token="t", allowed_chat_id=42, proxy="", db_path=db_path, dry_run=False, started_at=0,
            **kwargs,
        )
        self.bot._client = httpx.AsyncClient(transport=httpx.MockTransport(self._handler), timeout=5.0)

    def _handler(self, request: httpx.Request) -> httpx.Response:
        method = str(request.url).rsplit("/", 1)[-1]
        payload = {}
        try:
            payload = json.loads(request.content.decode("utf-8"))
        except Exception:
            payload = {}
        if method == "answerCallbackQuery":
            self.calls.append({"method": method, "json": payload})
            return httpx.Response(200, json={"ok": True, "result": True})
        self.calls.append({"method": method, "json": payload})
        if method == "sendMessage":
            self._next_mid += 1
            return httpx.Response(200, json={"ok": True, "result": {"message_id": self._next_mid}})
        return httpx.Response(200, json={"ok": True, "result": True})

    def last(self, method: str) -> dict | None:
        for c in reversed(self.calls):
            if c["method"] == method:
                return c
        return None

    async def press(self, data: str, cq_id: str = "cq") -> None:
        await self.bot._handle_update({
            "callback_query": {
                "id": cq_id, "from": {"id": 42},
                "message": {"chat": {"id": 42}, "message_id": 500},
                "data": data,
            }
        })

    async def say(self, text: str, reply_to: int | None = None) -> None:
        msg = {"chat": {"id": 42}, "from": {"id": 42}, "text": text}
        if reply_to is not None:
            msg["reply_to_message"] = {"message_id": reply_to}
        await self.bot._handle_update({"message": msg})

    async def close(self) -> None:
        await self.bot._client.aclose()


class CacheKeyV11Tests(unittest.TestCase):
    def test_full_input_and_version_fields_change_key(self):
        base = dict(
            category_raw="好单线报-食品", price_raw="29.9", history_low="历史低价",
            source="xianbao_haodan", llm_model="deepseek-flash",
            prompt_version=PROMPT_VERSION, calc_version=CALC_VERSION,
        )
        key = build_parse_cache_key("三全 水饺", "好价", **base)
        self.assertNotEqual(key, build_parse_cache_key("三全 水饺", "好价", **{**base, "category_raw": "微博线报"}))
        self.assertNotEqual(key, build_parse_cache_key("三全 水饺", "好价", **{**base, "price_raw": "19.9"}))
        self.assertNotEqual(key, build_parse_cache_key("三全 水饺", "好价", **{**base, "history_low": ""}))
        self.assertNotEqual(key, build_parse_cache_key("三全 水饺", "好价", **{**base, "source": "xianbao_weibo"}))
        self.assertNotEqual(key, build_parse_cache_key("三全 水饺", "好价", **{**base, "llm_model": "deepseek-chat"}))
        self.assertNotEqual(key, build_parse_cache_key("三全 水饺", "好价", **{**base, "prompt_version": "other"}))
        self.assertNotEqual(key, build_parse_cache_key("三全 水饺", "好价", **{**base, "calc_version": "other"}))
        self.assertNotEqual(key, build_parse_cache_key("三全 水饺 2", "好价", **base))
        self.assertNotEqual(key, build_parse_cache_key("三全 水饺", "好价2", **base))
        # Legacy title+summary-only key can never collide with v1.1 full-input key.
        self.assertEqual(len(key), 64)


class SessionAndRestoreV11Tests(unittest.IsolatedAsyncioTestCase):
    def _make_db(self) -> str:
        tmp = _tempdir(self)
        db = str(tmp / "p33.db")
        init_db(db)
        with closing(connect(db)) as conn:
            for card_id, price in (("428", 2100), ("429", 2200)):
                conn.execute(
                    """INSERT INTO card_snapshots (
                           card_id, event_id, chat_id, tier, card_kind, product_name, brand, category,
                           series_or_product, platform, spec_summary, order_total_known, can_oneclick_buy,
                           cash_total_cents, rebate_cash_cents, effective_total_cents, cash_unit_price,
                           effective_unit_price, total_standard_units, standard_unit_label, buy_quantity,
                           units_per_order, source, source_url, created_at, updated_at
                       ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                    (
                        card_id, int(card_id), 42, "hot", "deal", "三全 猪肉水饺", "三全",
                        "面点-常规猪肉水饺馄饨", "猪肉水饺", "天猫超市", "500g × 3，共 3 斤", 1, 1,
                        price, 0, price, price / 100 / 3, price / 100 / 3, 3.0, "元/斤", 1, 3.0,
                        "xianbao_haodan", f"https://new.xianbao.fun/haodan/{card_id}.html", 1_800_000_000,
                        1_800_000_000,
                    ),
                )
        return db

    async def test_undo_restore_confirm_cancel_version_and_stale_undo(self):
        db = self._make_db()
        tg = RecordingTelegram(db)
        try:
            await tg.press("buy:428")
            pid = list_purchases(db)[0]["id"]
            await tg.press(f"pu:{pid}")
            self.assertEqual(list_purchases(db), [])
            p = get_purchase(db, pid)
            self.assertEqual(p["is_deleted"], 1)
            undo_version = p["version"]

            # Clicking buy again on the undone card shows restore confirmation with original facts.
            await tg.press("buy:428")
            restore_msg = tg.last("sendMessage")["json"]
            self.assertIn("原实付：¥21.00", restore_msg["text"])
            self.assertIn("数量：1 件", restore_msg["text"])
            self.assertIn("购买日期：", restore_msg["text"])
            markup = restore_msg["reply_markup"]["inline_keyboard"]
            self.assertEqual([b["text"] for b in markup[0]], ["✅ 确认恢复这笔", "取消"])
            self.assertEqual(markup[0][0]["callback_data"], f"pr:{pid}:{undo_version}")
            self.assertEqual(markup[0][1]["callback_data"], f"px:{pid}")
            # Cancel leaves it deleted.
            await tg.press(f"px:{pid}")
            self.assertEqual(get_purchase(db, pid)["is_deleted"], 1)
            # Confirm restores same row atomically with version +1.
            await tg.press(f"pr:{pid}:{undo_version}")
            restored = get_purchase(db, pid)
            self.assertEqual(restored["is_deleted"], 0)
            self.assertEqual(restored["version"], undo_version + 1)
            self.assertIsNotNone(restored["restored_at"])
            active = [r for r in list_purchases(db) if r["card_id"] == "428"]
            self.assertEqual(len(active), 1)
            # Repeated confirm cannot duplicate/activate anything else.
            await tg.press(f"pr:{pid}:{undo_version}")
            self.assertEqual(len([r for r in list_purchases(db) if r["card_id"] == "428"]), 1)
            # Old legacy/versioned undo buttons cannot touch the restored record.
            await tg.press(f"pu:{pid}")
            self.assertEqual(get_purchase(db, pid)["is_deleted"], 0)
            await tg.press(f"pu:{pid}:{undo_version}")
            self.assertEqual(get_purchase(db, pid)["is_deleted"], 0)
            # The fresh panel after restore carries a versioned undo that DOES work.
            panel = tg.last("sendMessage")["json"]
            btns = [b for row in panel["reply_markup"]["inline_keyboard"] for b in row]
            undo_btn = next(b for b in btns if b["text"].startswith("↩️"))
            self.assertEqual(undo_btn["callback_data"], f"pu:{pid}:{restored['version']}")
            await tg.press(undo_btn["callback_data"])
            self.assertEqual(get_purchase(db, pid)["is_deleted"], 1)
        finally:
            await tg.close()

    async def test_strict_reply_match_keeps_current_session_alive(self):
        db = self._make_db()
        tg = RecordingTelegram(db)
        try:
            await tg.press("buy:428")
            await tg.press("buy:429")
            rows = {r["card_id"]: r["id"] for r in list_purchases(db)}
            await tg.press(f"pe:{rows['428']}:p")
            old_prompt = get_active_bot_session(db, 42, int(time.time()))["prompt_message_id"]
            await tg.press(f"pe:{rows['429']}:p")
            new_session = get_active_bot_session(db, 42, int(time.time()))
            new_prompt = new_session["prompt_message_id"]
            self.assertNotEqual(old_prompt, new_prompt)
            await tg.say("12.34", old_prompt)
            self.assertIn("该修改提示已过期，未改动任何记录", tg.last("sendMessage")["json"]["text"])
            self.assertEqual(get_purchase(db, rows["428"])["cash_total_cents"], 2100)
            self.assertEqual(get_purchase(db, rows["429"])["cash_total_cents"], 2200)
            # Current effective session is not destroyed and still updates the right record.
            still = get_active_bot_session(db, 42, int(time.time()))
            self.assertEqual(still["prompt_message_id"], new_prompt)
            await tg.say("12.34", new_prompt)
            self.assertEqual(get_purchase(db, rows["428"])["cash_total_cents"], 2100)
            self.assertEqual(get_purchase(db, rows["429"])["cash_total_cents"], 1234)
        finally:
            await tg.close()

    async def test_prompt_send_failure_never_creates_orphan_session(self):
        db = self._make_db()
        tg = RecordingTelegram(db)
        try:
            await tg.press("buy:428")
            pid = list_purchases(db)[0]["id"]

            async def fail_send(*args, **kwargs):
                return False, None

            original = tg.bot.send_message_result
            tg.bot.send_message_result = fail_send  # type: ignore[method-assign]
            await tg.press(f"pe:{pid}:p")
            with closing(connect(db)) as conn:
                self.assertEqual(conn.execute("SELECT COUNT(*) FROM bot_sessions").fetchone()[0], 0)
            # Manual-entry prompt failure also creates no session.
            with closing(connect(db)) as conn:
                conn.execute(
                    "UPDATE card_snapshots SET can_oneclick_buy = 0 WHERE card_id = '429'"
                )
            await tg.press("buy:429")
            with closing(connect(db)) as conn:
                self.assertEqual(conn.execute("SELECT COUNT(*) FROM bot_sessions").fetchone()[0], 0)
            tg.bot.send_message_result = original  # type: ignore[method-assign]
        finally:
            await tg.close()


class ReportBasisV11Tests(unittest.TestCase):
    def setUp(self):
        self.tmp = _tempdir(self)
        self.db = str(self.tmp / "report.db")
        init_db(self.db)
        self.t0 = month_bounds(2026, 10)[0] + 14 * DAY

    def _quote(self, *, category, brand, product_key, label, unit_price, created_at, deleted=0):
        with closing(connect(self.db)) as conn:
            conn.execute(
                """INSERT INTO price_history (
                       source, category, brand, product_key, cash_unit_price, effective_unit_price,
                       standard_unit_label, is_deleted, created_at, calc_version
                   ) VALUES ('test',?,?,?,?,?,?,?,?, 'v')""",
                (category, brand, product_key, unit_price, unit_price, label, deleted, created_at),
            )

    def _purchase(self, *, pid, bought_at, category, brand, product_key, label, units, cash_cents,
                  rebate_cents=0):
        with closing(connect(self.db)) as conn:
            conn.execute(
                """INSERT INTO purchase_history (
                       id, category, brand, product_key, cash_unit_price, standard_unit_label,
                       actual_total_price, total_standard_units, bought_at, chat_id, series_or_product,
                       item_match_key, spec_summary, cash_total_cents, rebate_expected_cents,
                       effective_total_cents, is_deleted, effective_unit_price, source
                   ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,0,?, 'test')""",
                (
                    pid, category, brand, product_key, cash_cents / 100.0 / units, label,
                    cash_cents / 100.0, units, bought_at, 42, product_key, f"{brand}|{category}|{product_key}",
                    f"{units}", cash_cents, rebate_cents, max(0, cash_cents - rebate_cents),
                    max(0, cash_cents - rebate_cents) / 100.0 / units,
                ),
            )

    def test_reference_baseline_rules_and_freeze(self):
        item = dict(category="米-常规东北米", brand="示例甲", product_key="东北米", label="元/斤")
        # 2 days only -> insufficient; triggering quote at bought_at excluded; later quotes excluded.
        self._quote(**item, unit_price=3.0, created_at=self.t0 - 3 * DAY)
        self._quote(**item, unit_price=3.0, created_at=self.t0 - 2 * DAY)
        ref2 = compute_reference_baseline(
            self.db, bought_at=self.t0, category=item["category"], brand=item["brand"],
            product_key=item["product_key"], standard_unit_label=item["label"],
        )
        self.assertIsNone(ref2["unit_price"])
        self.assertEqual(ref2["sample_days"], 2)
        self.assertEqual(ref2["algo_version"], REFERENCE_ALGO_VERSION)
        self._quote(**item, unit_price=2.0, created_at=self.t0 - DAY)
        # Trigger quote in window must be excluded.
        with closing(connect(self.db)) as conn:
            conn.execute(
                "INSERT INTO price_history (id, source, category, brand, product_key, cash_unit_price, effective_unit_price, standard_unit_label, is_deleted, created_at) VALUES (99,'test',?,?,?,9.0,9.0,?,0,?)",
                (item["category"], item["brand"], item["product_key"], item["label"], self.t0 - 3600),
            )
        ref3 = compute_reference_baseline(
            self.db, bought_at=self.t0, category=item["category"], brand=item["brand"],
            product_key=item["product_key"], standard_unit_label=item["label"], exclude_price_history_id=99,
        )
        self.assertEqual(ref3["sample_days"], 3)
        self.assertEqual(ref3["unit_price"], 3.0)  # median of daily mins [3,3,2] = 3
        # Later (post-purchase) quote must not affect baseline.
        self._quote(**item, unit_price=0.5, created_at=self.t0 + DAY)
        ref_still = compute_reference_baseline(
            self.db, bought_at=self.t0, category=item["category"], brand=item["brand"],
            product_key=item["product_key"], standard_unit_label=item["label"],
        )
        self.assertEqual(ref_still["unit_price"], 3.0)
        # Missing/unknown identity never compares.
        self.assertIsNone(compute_reference_baseline(
            self.db, bought_at=self.t0, category=item["category"], brand="unknown",
            product_key=item["product_key"], standard_unit_label=item["label"],
        )["unit_price"])

    def test_purchase_write_freezes_reference_and_edit_reuses_it(self):
        item = dict(category="米-常规东北米", brand="示例甲", product_key="东北米", label="元/斤")
        for d in (-5, -4, -3):
            self._quote(**item, unit_price=3.0, created_at=self.t0 + d * DAY)
        snapshot = {
            "card_id": None,
            "category": item["category"], "brand": item["brand"], "product_key": item["product_key"],
            "series_or_product": "东北米", "standard_unit_label": item["label"],
            "spec_summary": "10 斤", "total_standard_units": 10.0, "cash_total_cents": 2000,
            "rebate_cash_cents": 0, "effective_total_cents": 2000, "buy_quantity": 1,
            "units_per_order": 10.0, "card_kind": "deal", "source": "test", "platform": "",
        }
        pid, created = create_purchase_from_snapshot(self.db, snapshot, chat_id=42, now=self.t0)
        self.assertTrue(created)
        row = get_purchase(self.db, pid)
        self.assertEqual(row["reference_unit_price"], 3.0)
        self.assertEqual(row["reference_sample_days"], 3)
        self.assertEqual(row["reference_algo_version"], REFERENCE_ALGO_VERSION)
        # Later market quotes cannot change the frozen baseline.
        self._quote(**item, unit_price=9.0, created_at=self.t0 + DAY)
        report = build_monthly_report(self.db, 2026, 10, now=self.t0 + 150 * DAY)
        self.assertEqual((report["comparable_count"], report["savings_total"]), (1, 10.0))
        # Edit price keeps the frozen reference, only money fields change.
        ok = update_purchase_fields(self.db, pid, 1, {
            "cash_total_cents": 2500, "actual_total_price": 25.0, "effective_total_cents": 2500,
            "cash_unit_price": 2.5, "effective_unit_price": 2.5,
            "total_amount_text": "实付25.00元",
        })
        self.assertTrue(ok)
        row2 = get_purchase(self.db, pid)
        self.assertEqual(row2["reference_unit_price"], 3.0)
        self.assertEqual(row2["reference_sample_days"], 3)
        report2 = build_monthly_report(self.db, 2026, 10, now=self.t0 + 200 * DAY)
        self.assertEqual(report2["comparable_count"], 1)
        self.assertEqual(report2["savings_total"], 5.0)

    def test_report_separates_below_and_above_reference(self):
        item = dict(category="米-常规东北米", brand="示例甲", product_key="东北米", label="元/斤")
        for d in (-5, -4, -3):
            self._quote(**item, unit_price=3.0, created_at=self.t0 + d * DAY)
        # cheap: eff 2.0 -> below 10; expensive: eff 5.0 -> above 20 (both comparable)
        self._purchase(pid=1, bought_at=self.t0, units=10, cash_cents=2000, **item)
        self._purchase(pid=2, bought_at=self.t0 - 100, units=10, cash_cents=5000, **item)
        report = build_monthly_report(self.db, 2026, 10, now=self.t0 + 20 * DAY)
        self.assertEqual(report["comparable_count"], 2)
        self.assertEqual(report["savings_total"], 10.0)
        self.assertEqual(report["below_reference_total"], 10.0)
        self.assertEqual(report["above_reference_total"], 20.0)
        text = _plain("\n".join(format_monthly_report_messages(report)))
        self.assertIn("低于参考价合计：少花 ¥10.00", text)
        self.assertIn("高于参考价合计：多花 ¥20.00", text)
        self.assertIn("可比交易 2/2 笔", text)
        # Reference columns were frozen lazily for legacy rows.
        with closing(connect(self.db)) as conn:
            rows = conn.execute(
                "SELECT reference_unit_price, reference_sample_days, reference_algo_version FROM purchase_history ORDER BY id"
            ).fetchall()
        self.assertEqual([(r[0], r[1], r[2]) for r in rows], [(3.0, 3, REFERENCE_ALGO_VERSION)] * 2)


class MediaBudgetAndBenchmarkV11Tests(unittest.TestCase):
    def test_fetch_for_card_keeps_steps_and_buy_url_when_main_image_slow(self):
        html = (
            '<html><head><meta property="og:url" content="https://www.smzdm.com/p/900000001/">'
            '<meta property="og:title" content="大米 5kg 好价">'
            '<meta property="og:image" content="https://y.zdmimg.com/cover.jpg_a640.jpg">'
            '<link rel="canonical" href="https://www.smzdm.com/p/900000001/"></head><body>'
            '<h1>大米 5kg 好价</h1>'
            '<a class="detail-product-header__cover-frame" href="https://go.smzdm.com/real-buy">cover</a>'
            '<div class="detail-order-images"><img class="detail-order-images__img" src="https://y.zdmimg.com/detail.jpg_e600.jpg"></div>'
            '<p itemprop="description">先领券。下单1件。</p></body></html>'
        )
        detail_bytes = b"\xff\xd8\xff\xc0\x00\x0b\x08\x02\x8c\x02\x58\x01\x01\x11\x00\xff\xd9"  # 600x652 jpeg stub
        main_bytes = b"\xff\xd8\xff\xc0\x00\x0b\x08\x02\x80\x02\x80\x01\x01\x11\x00\xff\xd9"
        seen: list[str] = []

        async def handler(request: httpx.Request) -> httpx.Response:
            url = str(request.url)
            seen.append(url)
            if "www.smzdm.com/p/" in url:
                return httpx.Response(200, content=html.encode(), headers={"content-type": "text/html"})
            if "_e600.jpg" in url:
                return httpx.Response(200, content=detail_bytes, headers={"content-type": "image/jpeg"})
            if "_a640.jpg" in url:
                await asyncio.sleep(1.0)
                return httpx.Response(200, content=main_bytes, headers={"content-type": "image/jpeg"})
            return httpx.Response(404)

        async def run():
            fetcher = MediaFetcher(
                transport=httpx.MockTransport(handler), resolver=lambda h: ["93.184.216.34"],
                timeout=0.6, min_interval=0,
            )
            try:
                t0 = time.monotonic()
                media = await fetcher.fetch_for_card("https://www.smzdm.com/p/900000001/", budget=0.5)
                elapsed = time.monotonic() - t0
                self.assertIsNotNone(media)
                self.assertEqual(media.buy_url, "https://go.smzdm.com/real-buy")
                self.assertEqual(len(media.buy_steps), 2)
                self.assertEqual(media.detail_image_url, "https://y.zdmimg.com/detail.jpg_e600.jpg")
                self.assertIsNone(media.main_image_url)  # slow main image timed out, metadata kept
                self.assertLess(elapsed, 1.0)
                self.assertEqual([u for u in seen if "go.smzdm.com" in u], [])
            finally:
                await fetcher.aclose()

        asyncio.run(run())

    def test_benchmark_price_client_429_cooldown_retry_after(self):
        now = {"t": 1000.0}
        calls: list[httpx.Request] = []

        def handler(request: httpx.Request) -> httpx.Response:
            calls.append(request)
            if len(calls) == 1:
                return httpx.Response(429, headers={"Retry-After": "7"}, json={"code": 429})
            return httpx.Response(200, json={"code": 0, "data": {"verdict": "best"}})

        async def run():
            from app.benchmark import XianbaoPriceClient
            client = XianbaoPriceClient(
                transport=httpx.MockTransport(handler), clock=lambda: now["t"]
            )
            try:
                self.assertIsNone(await client.fetch_by_title("示例"))
                self.assertEqual(len(calls), 1)
                now["t"] += 3
                self.assertIsNone(await client.fetch_by_title("示例2"))
                self.assertEqual(len(calls), 1)  # still in Retry-After cooldown
                now["t"] += 8
                data = await client.fetch_by_title("示例3")
                self.assertIsNotNone(data)
                self.assertEqual(len(calls), 2)
            finally:
                await client.aclose()

        asyncio.run(run())


class GeneralizationV11Tests(unittest.TestCase):
    def _settings(self, tmp: Path, **overrides) -> Settings:
        base = dict(
            dry_run=True, webhook_token="valid-test-token", tg_bot_token="", tg_allowed_chat_id=None,
            tg_proxy="", deepseek_api_key="", deepseek_model="deepseek-chat", daily_llm_cap=600,
            db_path=str(tmp / "deal.db"), log_dir=str(tmp / "logs"), rules_path=str(RULES_EXAMPLE),
        )
        base.update(overrides)
        return Settings(**base)

    def test_region_settings_defaults_and_env_parsing(self):
        s = Settings()
        self.assertEqual((s.user_region_province, s.user_region_city, s.region_hard_filter), ("", "", False))
        with mock.patch.dict(os.environ, {
            "USER_REGION_PROVINCE": "示例省", "USER_REGION_CITY": "示例市", "REGION_HARD_FILTER": "true",
        }, clear=False):
            s2 = load_settings(seed_dotenv=False)
            self.assertEqual((s2.user_region_province, s2.user_region_city, s2.region_hard_filter),
                             ("示例省", "示例市", True))
        # Exclusion beats "全国" for configured region; unconfigured only shows original hint.
        self.assertTrue(is_region_warning("全国可拍，示例省除外", "示例省", "示例市"))
        self.assertFalse(is_region_warning("全国（其他省除外）", "示例省", "示例市"))
        self.assertTrue(is_region_warning("仅限示例省", "示例省", "示例市") is False)
        self.assertTrue(is_region_warning("仅限其他地区", "示例省", "示例市"))
        self.assertTrue(is_region_warning("仅限示例省", "", ""))
        self.assertFalse(is_region_warning("全国", "", ""))

    def test_webhook_placeholder_or_empty_token_returns_503(self):
        for token in ("", "replace-with-random-secret"):
            tmp = _tempdir(self)
            app = create_app(self._settings(tmp, webhook_token=token), deepseek_client=None, xianbao_client=None,
                             xianbao_public=None, media_fetcher=None)
            with TestClient(app) as client:
                r = client.post("/webhook/xianbao", json={"title": "x"}, headers={"X-Webhook-Token": token})
                self.assertEqual(r.status_code, 503)
                hz = client.get("/healthz").json()
                self.assertFalse(hz["webhook_token_configured"])
        tmp = _tempdir(self)
        with TestClient(create_app(self._settings(tmp), deepseek_client=None, xianbao_client=None,
                                   xianbao_public=None, media_fetcher=None)) as client:
            r = client.post("/webhook/xianbao", json={"title": "x"}, headers={"X-Webhook-Token": "valid-test-token"})
            # valid token -> parsing proceeds (empty body? json body accepted -> 200 or local drop)
            self.assertNotEqual(r.status_code, 503)
            self.assertNotEqual(r.status_code, 401)

    def test_malformed_rules_fallback_warning_in_healthz_and_status(self):
        tmp = _tempdir(self)
        bad = tmp / "rules.yaml"
        bad.write_text("hard_blacklist: [unterminated\n", encoding="utf-8")
        app = create_app(
            self._settings(tmp, rules_path=str(bad)), deepseek_client=None, xianbao_client=None,
            xianbao_public=None, media_fetcher=None,
        )
        with TestClient(app) as client:
            hz = client.get("/healthz").json()
            self.assertEqual(hz["status"], "ok")
            self.assertTrue(hz.get("rules_warning"))
            self.assertIn("规则", hz["rules_warning"])
            self.assertIn("回退", hz["rules_warning"])
            status = format_status_message(
                stats={}, uptime_seconds=1, dry_run=True, db_ok=True, journal_mode="wal",
                rules_warning=hz["rules_warning"],
            )
            self.assertIn("规则告警", _plain(status))
            self.assertIn("回退", _plain(status))

    def test_compose_isolation_and_version_tag(self):
        compose_path = REPO_ROOT / "docker-compose.yml"
        if not compose_path.is_file():
            # Container test sandbox mounts only app/tests/config; verify version there.
            import app
            self.assertEqual(app.__version__, "1.1.14")
            return
        text = compose_path.read_text(encoding="utf-8")
        self.assertNotIn("phase1", text)
        self.assertNotIn("env_file", text)
        self.assertIn("deal-monitor:1.1.14", text)
        data = yaml.safe_load(text)
        core = data["services"]["deal-monitor"]
        self.assertNotIn("XB_CLIENTS", core["environment"])
        self.assertNotIn("env_file", core)
        self.assertIn("./data/core:/app/data", core["volumes"])
        self.assertIn("XB_CLIENTS", data["services"]["xianbao-pusher"]["environment"])
        self.assertIn("./data/xianbao:/app/data", data["services"]["xianbao-pusher"]["volumes"])
        self.assertEqual((REPO_ROOT / "LICENSE").is_file(), True)
        license_text = (REPO_ROOT / "LICENSE").read_text(encoding="utf-8")
        self.assertIn("MIT License", license_text)
        readme = (REPO_ROOT / "README.md").read_text(encoding="utf-8")
        self.assertIn("MIT", readme)

    def test_region_hard_filter_optional_blocks_excluded_push(self):
        tmp = _tempdir(self)
        db = str(tmp / "hard.db")
        init_db(db)
        analysis = LLMAnalysis.model_validate(_analysis_data(
            region_restriction="全国可拍，示例省除外", history_low="历史低价",
        ))
        deal = RawDeal(
            source="xianbao_haodan", title="三全 猪肉水饺 500g×3袋 29.9元",
            summary="历史低价", history_low="历史低价", url="https://new.xianbao.fun/haodan/1.html",
        )
        out_block = asyncio.run(evaluate_analysis(
            db_path=db, deal=deal, analysis=analysis, now=1_800_000_000, dry_run=False, chat_id=42,
            region_province="示例省", region_city="示例市", region_hard_filter=True,
        ))
        self.assertIsNone(out_block.notification)
        self.assertIn("region_hard_blocked", out_block.reason)
        out_hint = asyncio.run(evaluate_analysis(
            db_path=db, deal=deal, analysis=analysis, now=1_800_000_060, dry_run=False, chat_id=42,
            region_province="示例省", region_city="示例市", region_hard_filter=False,
        ))
        self.assertIsNotNone(out_hint.notification)
        text = out_hint.notification.html_text
        self.assertIn("限区提醒", text)


if __name__ == "__main__":
    unittest.main()
