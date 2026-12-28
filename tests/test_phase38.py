"""v1.1.5 regression tests: custom watches (关注 / 关注列表 / 取消关注) + private/group alerts."""
from __future__ import annotations

import asyncio
import json
import os
import shutil
import sqlite3
import tempfile
import time
import unittest
from contextlib import closing
from decimal import Decimal
from pathlib import Path
from unittest import mock

import httpx
from fastapi.testclient import TestClient

from app import main
from app.config import RuleSet, Settings, load_rules
from app.db import (
    DECISION_DROPPED_NON_TARGET,
    add_dynamic_block,
    cleanup_old_events,
    connect,
    enqueue_notification,
    init_db,
    list_dynamic_blocklist,
    remove_dynamic_block,
)
from app.llm_parser import LLMAnalysis
from app.reports import build_monthly_report
from app.telegram_bot import BOT_COMMANDS, HELP_TEXT, TelegramBot, parse_user_command
from app.watches import (
    MAX_CUSTOM_WATCHES,
    WATCH_POLL_INTERVAL_MIN,
    add_watch,
    build_watch_alert_html,
    build_watch_alert_markup,
    delete_watch,
    enqueue_watch_alert,
    find_watch_by_keyword,
    get_watch,
    handle_webhook_watch_alerts,
    list_watches,
    parse_watch_args,
    patrol_watches_once,
    record_watch_seen_for_deal,
    resolve_watch_for_unwatch,
    seed_watch_seen,
)
from app.xianbao_public import XianbaoRateLimitError, extract_xianbao_article_id

REPO_ROOT = Path(__file__).resolve().parent.parent
RULES_EXAMPLE = REPO_ROOT / "config" / "rules.example.yaml"
OWNER = 42
GROUP = -1001234567890
T0 = 1_800_000_000


def _tempdir(testcase: unittest.TestCase) -> Path:
    path = Path(tempfile.mkdtemp(prefix="deal-monitor-p38-"))
    testcase.addCleanup(lambda: shutil.rmtree(path, True))
    return path


def _rows(db: str, sql: str, params: tuple = ()) -> list[dict]:
    with closing(connect(db)) as conn:
        return [dict(r) for r in conn.execute(sql, params).fetchall()]


def _analysis_data(**overrides):
    data = {
        "is_target_deal": True,
        "category": "面点-常规猪肉水饺馄饨",
        "brand": "三全",
        "series_or_product": "猪肉水饺",
        "brand_tier": "head",
        "platform": "京东",
        "price_scope": "order_total",
        "price_already_after_rebate": False,
        "final_cash_price": 9.8,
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
        "evidence_quotes": ["9.8元"],
        "uncertainties": [],
        "parse_confidence": "high",
        "region_restriction": None,
        "how_to_buy": "下单1件",
        "risk_flags": [],
    }
    data.update(overrides)
    return data


class FakeWatchPublic:
    def __init__(self) -> None:
        self.search_calls: list[tuple[str, int, bool]] = []
        self.search_items: list[dict] = []
        self.invalid: set[str] = set()
        self.invalid_calls: list[list[str]] = []
        self.error: Exception | None = None
        self.item_invalid: set[str] = set()

    async def search(self, keyword: str, limit: int = 10, *, background: bool = False):
        self.search_calls.append((keyword, int(limit), bool(background)))
        if self.error is not None:
            raise self.error
        return list(self.search_items)[:limit]

    async def fetch_search(self, keyword: str, limit: int = 10):
        self.search_calls.append((keyword, int(limit), False))
        if self.error is not None:
            raise self.error
        return list(self.search_items)[:limit]

    async def invalid_ids(self, ids, background: bool = False):
        self.invalid_calls.append([str(x) for x in ids])
        return {str(x) for x in ids if str(x) in self.invalid}


class _FakeBot:
    def __init__(self, *args, **kwargs) -> None:
        self.sent: list[dict] = []
        self.last_message_id = 1

    async def start(self) -> None:
        return None

    async def stop(self) -> None:
        return None

    async def send_message(self, text: str, **kwargs) -> bool:
        self.sent.append({"method": "sendMessage", "text": text, **kwargs})
        return True

    async def send_message_result(self, text: str, **kwargs):
        self.sent.append({"method": "sendMessage", "text": text, **kwargs})
        return {"ok": True, "status": "ok", "message_id": 1}


class RecordingTelegram:
    def __init__(self, db_path: str, *, xianbao_public=None) -> None:
        self.db_path = db_path
        self.calls: list[dict] = []
        self.bot = TelegramBot(
            token="t", allowed_chat_id=OWNER, proxy="", db_path=db_path,
            dry_run=False, started_at=0, xianbao_public=xianbao_public,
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
            return httpx.Response(200, json={"ok": True, "result": {"message_id": 900}})
        return httpx.Response(200, json={"ok": True, "result": True})

    def sent_texts(self) -> list[str]:
        return [c["json"].get("text", "") for c in self.calls if c["method"] == "sendMessage"]

    async def send_text(self, text: str) -> None:
        await self.bot._handle_update({
            "update_id": 1,
            "message": {"chat": {"id": OWNER, "type": "private"}, "from": {"id": OWNER}, "text": text},
        })

    async def send_callback(self, data: str, *, from_id: int = OWNER, chat_id: int = OWNER) -> None:
        await self.bot._handle_update({
            "update_id": 2,
            "callback_query": {
                "id": "cq-watch",
                "from": {"id": from_id},
                "message": {"chat": {"id": chat_id, "type": "private" if chat_id == OWNER else "supergroup"}, "message_id": 5},
                "data": data,
            },
        })

    async def close(self) -> None:
        await self.bot._client.aclose()


class WatchSchemaAndCrudTests(unittest.TestCase):
    def test_tables_parse_args_cap_update_delete_and_seen_cleanup(self):
        db = str(_tempdir(self) / "watch.db")
        init_db(db)
        tables = {r["name"] for r in _rows(db, "SELECT name FROM sqlite_master WHERE type='table'")}
        self.assertIn("custom_watches", tables)
        self.assertIn("watch_seen", tables)
        self.assertEqual(
            [r["name"] for r in _rows(db, "PRAGMA table_info(custom_watches)")],
            [
                "id", "keyword", "max_price_cents", "hit_count", "created_at", "updated_at",
                "version", "baseline_status", "last_polled_at",
            ],
        )
        self.assertEqual(
            [r["name"] for r in _rows(db, "PRAGMA table_info(watch_seen)")],
            ["seen_key", "watch_id", "first_seen_at", "last_seen_at", "last_price_cents", "notified_at"],
        )
        self.assertEqual(parse_watch_args(["咖啡豆", "50"]), ("咖啡豆", 5000, None))
        self.assertEqual(parse_watch_args(["牛奶 35元"]), ("牛奶", 3500, None))
        self.assertEqual(parse_watch_args(["五梁红"]), ("五梁红", None, None))
        self.assertEqual(parse_watch_args(["咖啡豆 0"])[2], "invalid_price")
        self.assertEqual(parse_watch_args([""])[2], "empty")

        res = add_watch(db, "咖啡豆", 5000, T0)
        self.assertEqual(res["status"], "created")
        wid = int(res["watch"]["id"])
        self.assertEqual(res["watch"]["max_price_cents"], 5000)
        # Existing keyword (case-insensitive) updates max price, keeps hit_count/id.
        with closing(connect(db)) as conn:
            conn.execute("UPDATE custom_watches SET hit_count = 3 WHERE id = ?", (wid,))
        upd = add_watch(db, "咖啡豆", 4000, T0 + 10)
        self.assertEqual(upd["status"], "updated")
        self.assertEqual(upd["watch"]["id"], wid)
        self.assertEqual(upd["watch"]["max_price_cents"], 4000)
        self.assertEqual(upd["watch"]["hit_count"], 3)
        self.assertEqual(len(list_watches(db)), 1)
        self.assertIsNotNone(find_watch_by_keyword(db, "咖啡豆"))

        # Cap at 20: 21st creates are rejected; updating an existing one still works at cap.
        for i in range(2, MAX_CUSTOM_WATCHES + 1):
            self.assertEqual(add_watch(db, f"词{i}", None, T0 + i)["status"], "created")
        self.assertEqual(len(list_watches(db)), MAX_CUSTOM_WATCHES)
        blocked = add_watch(db, "第二十一个词", 1000, T0 + 50)
        self.assertEqual(blocked["status"], "limit")
        self.assertEqual(len(list_watches(db)), MAX_CUSTOM_WATCHES)
        again = add_watch(db, "咖啡豆", 3500, T0 + 51)
        self.assertEqual(again["status"], "updated")
        self.assertEqual(again["watch"]["max_price_cents"], 3500)

        # Seen rows + 14-day cleanup + delete cleans seen.
        seed_watch_seen(db, wid, [{"id": 1, "title": "a"}, {"id": 2, "title": "b"}], T0)
        self.assertEqual(len(_rows(db, "SELECT * FROM watch_seen")), 2)
        with closing(connect(db)) as conn:
            conn.execute("UPDATE watch_seen SET first_seen_at = ? WHERE seen_key LIKE ?", (T0 - 15 * 86400, f"watch:{wid}:%"))
        cleanup_old_events(db, 14, now=T0)
        self.assertEqual(len(_rows(db, "SELECT * FROM watch_seen")), 0)
        seed_watch_seen(db, wid, [{"id": 3, "title": "c"}], T0)
        removed = delete_watch(db, watch_id=wid)
        self.assertIsNotNone(removed)
        self.assertEqual(removed["keyword"], "咖啡豆")
        self.assertEqual(_rows(db, "SELECT * FROM watch_seen WHERE watch_id = ?", (wid,)), [])
        self.assertIsNone(resolve_watch_for_unwatch(db, "咖啡豆"))


class WatchCommandTests(unittest.IsolatedAsyncioTestCase):
    async def test_parse_routes_menu_help_and_usage(self):
        self.assertEqual(parse_user_command("关注 咖啡豆 50"), ("watch", ["咖啡豆 50"]))
        self.assertEqual(parse_user_command("关注 牛奶 35元"), ("watch", ["牛奶 35元"]))
        self.assertEqual(parse_user_command("关注列表"), ("watches", []))
        self.assertEqual(parse_user_command("取消关注 咖啡豆"), ("unwatch", ["咖啡豆"]))
        self.assertEqual(parse_user_command("取消关注 1"), ("unwatch", ["1"]))
        self.assertEqual(parse_user_command("/watch 咖啡豆 50"), ("watch", ["咖啡豆", "50"]))
        self.assertEqual(parse_user_command("/watches"), ("watches", []))
        self.assertEqual(parse_user_command("/unwatch 咖啡豆"), ("unwatch", ["咖啡豆"]))
        names = [c["command"] for c in BOT_COMMANDS]
        for cmd in ("watch", "watches", "unwatch"):
            self.assertIn(cmd, names)
        self.assertEqual(len(names), len(set(names)))
        for phrase in ("关注 关键词 [上限价]", "关注列表", "取消关注 关键词|编号"):
            self.assertIn(phrase, HELP_TEXT)
        db = str(_tempdir(self) / "usage.db")
        init_db(db)
        tg = RecordingTelegram(db, xianbao_public=FakeWatchPublic())
        try:
            await tg.send_text("关注")
            self.assertIn("请发送「关注 关键词 [上限价]」", tg.sent_texts()[-1])
            await tg.send_text("关注 咖啡豆 0")
            self.assertIn("上限价需为正数", tg.sent_texts()[-1])
            await tg.send_text("取消关注")
            self.assertIn("请发送「取消关注", tg.sent_texts()[-1])
        finally:
            await tg.close()

    async def test_new_watch_silent_baseline_shows_latest_ref_and_no_old_push(self):
        db = str(_tempdir(self) / "base.db")
        init_db(db)
        fake = FakeWatchPublic()
        fake.search_items = [
            {"id": 1001, "title": "咖啡豆 历史旧帖 39.9元", "url": "https://new.xianbao.fun/haodan/1001.html", "price": 39.9, "published_text": "2026-12-28 10:00", "source_label": "好单线报"},
            {"id": 1002, "title": "咖啡豆 更旧 29.9元", "url": "https://new.xianbao.fun/haodan/1002.html", "price": 29.9, "published_text": "2026-12-27 10:00", "source_label": "好单线报"},
        ]
        tg = RecordingTelegram(db, xianbao_public=fake)
        try:
            await tg.send_text("关注 咖啡豆 50")
            reply = tg.sent_texts()[-1]
            self.assertIn("已关注", reply)
            self.assertIn("咖啡豆", reply)
            self.assertIn("¥50.00", reply)
            self.assertIn("静默记录当前 2 条历史结果", reply)
            self.assertIn("最新参考", reply)
            self.assertIn("咖啡豆 历史旧帖 39.9元", reply)
            self.assertIn("此后有新好价立即实时提醒", reply)
            self.assertEqual(fake.search_calls, [("咖啡豆", 10, False)])
            watch = find_watch_by_keyword(db, "咖啡豆")
            self.assertIsNotNone(watch)
            self.assertEqual(watch["max_price_cents"], 5000)
            self.assertEqual(len(_rows(db, "SELECT * FROM watch_seen WHERE watch_id = ?", (watch["id"],))), 2)
            # Old posts are recorded as seen but never queued / broadcast.
            self.assertEqual(_rows(db, "SELECT * FROM notify_queue"), [])
            # Existing keyword update changes only max price, no second search / baseline wipe.
            await tg.send_text("关注 咖啡豆 40元")
            reply2 = tg.sent_texts()[-1]
            self.assertIn("已更新关注", reply2)
            self.assertIn("¥40.00", reply2)
            self.assertEqual(len(fake.search_calls), 1)
            watch2 = find_watch_by_keyword(db, "咖啡豆")
            self.assertEqual(watch2["id"], watch["id"])
            self.assertEqual(watch2["max_price_cents"], 4000)
            self.assertEqual(len(_rows(db, "SELECT * FROM watch_seen WHERE watch_id = ?", (watch["id"],))), 2)
            # 关注列表 renders limit / unlimited / count.
            add_watch(db, "五梁红", None, T0)
            with closing(connect(db)) as conn:
                conn.execute("UPDATE custom_watches SET hit_count = 2 WHERE id = ?", (watch["id"],))
            await tg.send_text("关注列表")
            listing = tg.sent_texts()[-1]
            self.assertIn("关注列表", listing)
            self.assertIn("咖啡豆", listing)
            self.assertIn("¥40.00", listing)
            self.assertIn("五梁红", listing)
            self.assertIn("不限价", listing)
            self.assertIn("累计提醒：2 次", listing)
            # 取消关注 by keyword + by list number.
            await tg.send_text("取消关注 咖啡豆")
            self.assertIn("已取消关注", tg.sent_texts()[-1])
            self.assertIsNone(find_watch_by_keyword(db, "咖啡豆"))
            await tg.send_text("取消关注 1")
            self.assertIn("五梁红", tg.sent_texts()[-1])
            self.assertEqual(list_watches(db), [])
        finally:
            await tg.close()

    async def test_watch_cap_and_usage_over_limit(self):
        db = str(_tempdir(self) / "cap.db")
        init_db(db)
        for i in range(MAX_CUSTOM_WATCHES):
            add_watch(db, f"词{i}", None, T0 + i)
        fake = FakeWatchPublic()
        tg = RecordingTelegram(db, xianbao_public=fake)
        try:
            await tg.send_text("关注 第21个词 30")
            reply = tg.sent_texts()[-1]
            self.assertIn("最多同时关注 20 个关键词", reply)
            self.assertEqual(len(list_watches(db)), MAX_CUSTOM_WATCHES)
            self.assertEqual(fake.search_calls, [])
            # Updating an existing watch at cap still works.
            await tg.send_text("关注 词0 25")
            self.assertEqual(find_watch_by_keyword(db, "词0")["max_price_cents"], 2500)
            self.assertEqual(fake.search_calls, [])
        finally:
            await tg.close()

    async def test_unwatch_callback_owner_only_and_cancel_effective(self):
        db = str(_tempdir(self) / "cb.db")
        init_db(db)
        watch = add_watch(db, "咖啡豆", 5000, T0)["watch"]
        tg = RecordingTelegram(db, xianbao_public=FakeWatchPublic())
        try:
            # Non-owner / group callback ignored (read-only group zero control).
            await tg.send_callback(f"uw:{watch['id']}", from_id=99, chat_id=OWNER)
            await tg.send_callback(f"uw:{watch['id']}", from_id=OWNER, chat_id=GROUP)
            self.assertEqual(tg.calls, [])
            self.assertIsNotNone(get_watch(db, watch["id"]))
            # Owner private click deletes watch and confirms via callback answer.
            await tg.send_callback(f"uw:{watch['id']}", from_id=OWNER, chat_id=OWNER)
            answers = [c["json"] for c in tg.calls if c["method"] == "answerCallbackQuery"]
            self.assertTrue(any("已取消关注：咖啡豆" in a.get("text", "") for a in answers), answers)
            self.assertIsNone(get_watch(db, watch["id"]))
            # Second click is idempotent and says already gone.
            tg.calls.clear()
            await tg.send_callback(f"uw:{watch['id']}")
            answers2 = [c["json"] for c in tg.calls if c["method"] == "answerCallbackQuery"]
            self.assertTrue(any("已取消或不存在" in a.get("text", "") for a in answers2), answers2)
        finally:
            await tg.close()

    async def test_watch_card_html_and_private_vs_broadcast_buttons(self):
        db = str(_tempdir(self) / "card.db")
        init_db(db)
        watch = add_watch(db, "咖啡豆", 5000, T0)["watch"]
        item = {
            "title": "咖啡豆 250g 39.9元",
            "url": "https://www.smzdm.com/p/900000001/",
            "summary": "直达 https://u.jd.com/abc",
            "price": 39.9,
            "source_label": "值得买",
            "published_text": "2026-12-29 07:00",
        }
        html_text = build_watch_alert_html(watch, item, now=T0)
        self.assertIn("🔔 <b>关注提醒｜咖啡豆</b>", html_text)
        self.assertIn("咖啡豆 250g 39.9元", html_text)
        self.assertIn("¥39.90", html_text)
        self.assertIn("来源/时间", html_text)
        self.assertIn("值得买", html_text)
        self.assertIn("2026-12-29 07:00", html_text)
        self.assertIn("上限价：¥50.00", html_text)
        private_markup = build_watch_alert_markup(watch["id"], item, broadcast=False)
        rows = private_markup["inline_keyboard"]
        self.assertEqual([b["text"] for b in rows[0]], ["直达购买 ↗", "看原文 ↗"])
        self.assertEqual(rows[0][0]["style"], "primary")
        self.assertEqual(rows[1][0]["text"], "🔕 取消关注")
        self.assertEqual(rows[1][0]["callback_data"], f"uw:{watch['id']}")
        self.assertLessEqual(len(rows[1][0]["callback_data"].encode("utf-8")), 64)
        broadcast_markup = build_watch_alert_markup(watch["id"], item, broadcast=True)
        b_rows = broadcast_markup["inline_keyboard"]
        self.assertEqual(len(b_rows), 1)
        self.assertEqual([b["text"] for b in b_rows[0]], ["直达购买 ↗", "看原文 ↗"])
        self.assertNotIn("取消关注", json.dumps(broadcast_markup, ensure_ascii=False))
        self.assertNotIn("uw:", json.dumps(broadcast_markup, ensure_ascii=False))
        # No direct-buy link => single full-width source button.
        src_only = build_watch_alert_markup(watch["id"], {"url": "https://new.xianbao.fun/haodan/99.html"}, broadcast=True)
        self.assertEqual(src_only["inline_keyboard"][0][0]["text"], "去原文看看 ↗")
        self.assertEqual(src_only["inline_keyboard"][0][0]["style"], "primary")


class WatchPatrolTests(unittest.IsolatedAsyncioTestCase):
    async def test_no_watches_means_zero_requests(self):
        db = str(_tempdir(self) / "empty.db")
        init_db(db)
        fake = FakeWatchPublic()
        result = await patrol_watches_once(
            db, fake, rules=RuleSet(), dry_run=False, owner_chat_id=OWNER,
            broadcast_chat_ids=(GROUP,), watch_broadcast_enabled=True, min_word_interval=0,
        )
        self.assertEqual(result["watches"], 0)
        self.assertEqual(result["searched"], 0)
        self.assertEqual(fake.search_calls, [])

    async def test_patrol_alert_cap_filter_blocklist_rate_limit_dedupe_and_dual_queue(self):
        db = str(_tempdir(self) / "patrol.db")
        init_db(db)
        rules = load_rules(RULES_EXAMPLE)
        watch = add_watch(db, "咖啡豆", 5000, T0)["watch"]
        fake = FakeWatchPublic()
        item_ok = {
            "id": 2001, "title": "咖啡豆 250g 39.9元",
            "url": "https://www.smzdm.com/p/900000101/",
            "summary": "直达 https://u.jd.com/ok1",
            "price": 39.9, "source_label": "值得买", "published_text": "2026-12-29 08:00",
        }
        fake.search_items = [item_ok]
        res = await patrol_watches_once(
            db, fake, rules=rules, now=T0, dry_run=False, owner_chat_id=OWNER,
            broadcast_chat_ids=(GROUP,), watch_broadcast_enabled=True, min_word_interval=0,
        )
        self.assertEqual(res["searched"], 1)
        self.assertEqual(res["queued"], 2)  # private + one broadcast
        self.assertEqual(fake.search_calls, [("咖啡豆", 10, True)])
        queues = _rows(db, "SELECT * FROM notify_queue ORDER BY id")
        self.assertEqual([q["kind"] for q in queues], ["watch_alert", "broadcast:watch_alert"])
        private_q, bcast_q = queues
        self.assertEqual(int(private_q["chat_id"]), OWNER)
        self.assertEqual(int(bcast_q["chat_id"]), GROUP)
        self.assertGreater(int(private_q["expires_at"]), T0)
        self.assertEqual(int(private_q["expires_at"]) - T0, 7200)
        self.assertEqual(int(bcast_q["parent_queue_id"]), int(private_q["id"]))
        self.assertIn("🔔 <b>关注提醒｜咖啡豆</b>", private_q["html_text"])
        self.assertIn("咖啡豆 250g 39.9元", private_q["html_text"])
        self.assertIn("¥39.90", private_q["html_text"])
        self.assertIn("上限价：¥50.00", private_q["html_text"])
        p_markup = json.loads(private_q["reply_markup_json"])
        self.assertEqual(p_markup["inline_keyboard"][1][0]["callback_data"], f"uw:{watch['id']}")
        b_markup_text = bcast_q["reply_markup_json"] or ""
        self.assertNotIn("取消关注", b_markup_text)
        self.assertNotIn("uw:", b_markup_text)
        self.assertEqual(len(json.loads(b_markup_text)["inline_keyboard"]), 1)
        self.assertEqual(get_watch(db, watch["id"])["hit_count"], 1)
        self.assertEqual(len(_rows(db, "SELECT * FROM watch_seen WHERE watch_id = ?", (watch["id"],))), 1)
        # No pollution of strict ledger / purchases / monthly report / card snapshots.
        self.assertEqual(_rows(db, "SELECT * FROM price_history"), [])
        self.assertEqual(_rows(db, "SELECT * FROM purchase_history"), [])
        self.assertEqual(_rows(db, "SELECT * FROM card_snapshots"), [])
        report = build_monthly_report(db, 2026, 12, now=T0)
        self.assertEqual(report["cash_total_cents"], 0)
        self.assertEqual(report["purchase_count"], 0)

        # Dedupe: same item again is seen already -> no new queue / no hit increment.
        res_dup = await patrol_watches_once(
            db, fake, rules=rules, now=T0 + 60, dry_run=False, owner_chat_id=OWNER,
            broadcast_chat_ids=(GROUP,), watch_broadcast_enabled=True, min_word_interval=0,
        )
        self.assertEqual(res_dup["new"], 0)
        self.assertEqual(len(_rows(db, "SELECT * FROM notify_queue")), 2)
        self.assertEqual(get_watch(db, watch["id"])["hit_count"], 1)

        # Above max price: seen recorded, no push.
        fake.search_items = [{
            "id": 2002, "title": "咖啡豆 250g 69.9元",
            "url": "https://www.smzdm.com/p/900000102/", "price": 69.9,
        }]
        res_price = await patrol_watches_once(
            db, fake, rules=rules, now=T0 + 120, dry_run=False, owner_chat_id=OWNER,
            broadcast_chat_ids=(GROUP,), watch_broadcast_enabled=True, min_word_interval=0,
        )
        self.assertEqual(res_price["new"], 1)
        self.assertEqual(res_price["queued"], 0)
        self.assertEqual(len(_rows(db, "SELECT * FROM notify_queue")), 2)
        self.assertEqual(len(_rows(db, "SELECT * FROM watch_seen WHERE watch_id = ?", (watch["id"],))), 2)

        # Missing price while max_price_cents is set: must not push.
        fake.search_items = [{
            "id": 2003, "title": "咖啡豆 250g 好价",
            "url": "https://www.smzdm.com/p/900000103/",
        }]
        res_noprice = await patrol_watches_once(
            db, fake, rules=rules, now=T0 + 180, dry_run=False, owner_chat_id=OWNER,
            broadcast_chat_ids=(GROUP,), watch_broadcast_enabled=True, min_word_interval=0,
        )
        self.assertEqual(res_noprice["new"], 1)
        self.assertEqual(res_noprice["queued"], 0)

        # Dynamic blocklist: seen recorded but filtered.
        add_dynamic_block(db, "屏蔽词")
        fake.search_items = [{
            "id": 2004, "title": "屏蔽词 咖啡豆 39.9元",
            "url": "https://www.smzdm.com/p/900000104/", "price": 39.9,
        }]
        res_dyn = await patrol_watches_once(
            db, fake, rules=rules, now=T0 + 240, dry_run=False, owner_chat_id=OWNER,
            broadcast_chat_ids=(GROUP,), watch_broadcast_enabled=True, min_word_interval=0,
        )
        self.assertEqual(res_dyn["new"], 1)
        self.assertEqual(res_dyn["queued"], 0)
        self.assertIn("屏蔽词", list_dynamic_blocklist(db))
        remove_dynamic_block(db, "屏蔽词")

        # Hard blacklist with negation prefix preserved: "临期" blocked, "非临期" passes.
        fake.search_items = [{
            "id": 2005, "title": "临期 咖啡豆 19.9元",
            "url": "https://www.smzdm.com/p/900000105/", "price": 19.9,
        }]
        res_black = await patrol_watches_once(
            db, fake, rules=rules, now=T0 + 300, dry_run=False, owner_chat_id=OWNER,
            broadcast_chat_ids=(GROUP,), watch_broadcast_enabled=True, min_word_interval=0,
        )
        self.assertEqual(res_black["queued"], 0)
        self.assertEqual(len(_rows(db, "SELECT * FROM notify_queue")), 2)
        fake.search_items = [{
            "id": 2006, "title": "非临期 咖啡豆 19.9元",
            "url": "https://www.smzdm.com/p/900000106/", "price": 19.9,
            "published_text": "2026-12-29 08:10",
        }]
        res_neg = await patrol_watches_once(
            db, fake, rules=rules, now=T0 + 360, dry_run=False, owner_chat_id=OWNER,
            broadcast_chat_ids=(GROUP,), watch_broadcast_enabled=True, min_word_interval=0,
        )
        self.assertEqual(res_neg["queued"], 2)
        self.assertEqual(len(_rows(db, "SELECT * FROM notify_queue")), 4)

        # Explicit invalid consensus: seen but filtered.
        fake.invalid = {"2007"}
        fake.search_items = [{
            "id": 2007, "title": "咖啡豆 250g 29.9元",
            "url": "https://new.xianbao.fun/haodan/2007.html", "price": 29.9,
        }]
        res_inv = await patrol_watches_once(
            db, fake, rules=rules, now=T0 + 420, dry_run=False, owner_chat_id=OWNER,
            broadcast_chat_ids=(GROUP,), watch_broadcast_enabled=True, min_word_interval=0,
        )
        self.assertEqual(res_inv["new"], 1)
        self.assertEqual(res_inv["queued"], 0)
        self.assertIn(["2007"], fake.invalid_calls)

        # 429 rate limit: stop remaining keywords this cycle, no storm.
        db2 = str(_tempdir(self) / "rate.db")
        init_db(db2)
        add_watch(db2, "咖啡豆", None, T0)
        add_watch(db2, "牛奶", None, T0)
        fake2 = FakeWatchPublic()
        fake2.error = XianbaoRateLimitError(120)
        res_rate = await patrol_watches_once(
            db2, fake2, rules=rules, now=T0, dry_run=False, owner_chat_id=OWNER,
            broadcast_chat_ids=(GROUP,), watch_broadcast_enabled=True, min_word_interval=0,
        )
        self.assertTrue(res_rate["rate_limited"])
        self.assertEqual(len(fake2.search_calls), 1)
        self.assertEqual(res_rate["queued"], 0)
        self.assertEqual(_rows(db2, "SELECT * FROM notify_queue"), [])

    async def test_patrol_interval_dry_run_and_owner_only_without_groups(self):
        db = str(_tempdir(self) / "interval.db")
        init_db(db)
        add_watch(db, "咖啡豆", None, T0)
        add_watch(db, "牛奶", None, T0)
        sleeps: list[float] = []

        async def fake_sleep(seconds: float) -> None:
            sleeps.append(seconds)

        fake = FakeWatchPublic()
        fake.search_items = [{
            "id": 3001, "title": "咖啡豆 39.9元",
            "url": "https://www.smzdm.com/p/900000201/", "price": 39.9,
        }]
        res_dry = await patrol_watches_once(
            db, fake, rules=RuleSet(), now=T0, dry_run=True, owner_chat_id=OWNER,
            broadcast_chat_ids=(), sleep_fn=fake_sleep,
        )
        self.assertEqual(sleeps, [1.5])
        self.assertEqual(len(fake.search_calls), 2)
        self.assertTrue(all(c[2] is True for c in fake.search_calls))
        self.assertEqual(res_dry["queued"], 0)
        self.assertEqual(_rows(db, "SELECT * FROM notify_queue"), [])
        # Patrol treats returned search results as hits per watch (2 watches -> 2 seen keys);
        # dry_run still records seen but never enqueues notifications.
        self.assertEqual(len(_rows(db, "SELECT * FROM watch_seen")), 2)

        # Live without broadcast targets => private row only, no broadcast rows.
        db2 = str(_tempdir(self) / "owneronly.db")
        init_db(db2)
        add_watch(db2, "咖啡豆", 5000, T0)
        fake2 = FakeWatchPublic()
        fake2.search_items = [{
            "id": 3002, "title": "咖啡豆 39.9元",
            "url": "https://www.smzdm.com/p/900000202/", "price": 39.9,
        }]
        res = await patrol_watches_once(
            db2, fake2, rules=RuleSet(), now=T0, dry_run=False, owner_chat_id=OWNER,
            broadcast_chat_ids=(), min_word_interval=0,
        )
        self.assertEqual(res["queued"], 1)
        rows = _rows(db2, "SELECT * FROM notify_queue")
        self.assertEqual([r["kind"] for r in rows], ["watch_alert"])
        self.assertEqual(int(rows[0]["chat_id"]), OWNER)

    async def test_webhook_channel_direct_helpers_and_no_duplicate_when_regular_card(self):
        db = str(_tempdir(self) / "direct.db")
        init_db(db)
        rules = load_rules(RULES_EXAMPLE)
        watch = add_watch(db, "咖啡豆", 5000, T0)["watch"]
        res = handle_webhook_watch_alerts(
            db,
            title="咖啡豆 250g 39.9元",
            url="https://www.smzdm.com/p/900000301/",
            price_raw="39.9",
            summary="直达 https://u.jd.com/direct",
            source="xianbao_zdm",
            event_id=7,
            rules=rules,
            dry_run=False,
            owner_chat_id=OWNER,
            broadcast_chat_ids=(GROUP,),
            watch_broadcast_enabled=True,
            now=T0,
        )
        self.assertEqual(res["matched"], 1)
        self.assertEqual(res["queued"], 2)
        rows = _rows(db, "SELECT * FROM notify_queue ORDER BY id")
        self.assertEqual([r["kind"] for r in rows], ["watch_alert", "broadcast:watch_alert"])
        self.assertEqual(int(rows[0]["event_id"]), 7)
        self.assertEqual(int(rows[1]["chat_id"]), GROUP)
        self.assertNotIn("取消关注", rows[1]["reply_markup_json"] or "")
        # Same outgoing event via duplicate poll/webhook is deduped.
        res_dup = handle_webhook_watch_alerts(
            db, title="咖啡豆 250g 39.9元", url="https://www.smzdm.com/p/900000301/",
            price_raw="39.9", event_id=8, rules=rules, dry_run=False,
            owner_chat_id=OWNER, broadcast_chat_ids=(GROUP,),
            watch_broadcast_enabled=True, now=T0 + 60,
        )
        self.assertEqual(res_dup["queued"], 0)
        self.assertEqual(len(_rows(db, "SELECT * FROM notify_queue")), 2)

        # Regular target product card path: record seen only, never double-send watch alert.
        watch2 = add_watch(db, "水饺", None, T0)["watch"]
        marked = record_watch_seen_for_deal(db, title="三全 猪肉水饺 500g 9.8元", url="https://www.smzdm.com/p/900000302/", now=T0)
        self.assertEqual(marked, 1)
        rows_after = _rows(db, "SELECT * FROM notify_queue")
        self.assertEqual(len(rows_after), 2)
        self.assertEqual(len(_rows(db, "SELECT * FROM watch_seen WHERE watch_id = ?", (watch2["id"],))), 1)
        self.assertEqual(get_watch(db, watch2["id"])["hit_count"], 0)


class _FakeWatchDeepSeek:
    model = "fake-watch"

    def __init__(self) -> None:
        self.calls: list[str] = []

    async def analyze(self, deal, quota_check=None):
        self.calls.append(deal.title)
        if "咖啡豆" in deal.title:
            data = _analysis_data(
                is_target_deal=False, category="米-五常稻花香", brand="示例",
                series_or_product="咖啡豆", evidence_quotes=["39.9元"], parse_confidence="medium",
            )
        else:
            data = _analysis_data(
                is_target_deal=True, evidence_quotes=["9.8元"],
            )
        return LLMAnalysis.model_validate(data)

    async def aclose(self) -> None:
        return None


class WatchWebhookIntegrationTests(unittest.TestCase):
    def _settings(self, tmp: Path, **overrides) -> Settings:
        data = dict(
            dry_run=False,
            webhook_token="watch-token",
            db_path=str(tmp / "watch.db"),
            log_dir=str(tmp / "logs"),
            rules_path=str(RULES_EXAMPLE),
            tg_bot_token="watch-bot-token",
            tg_allowed_chat_id=OWNER,
            tg_broadcast_chat_ids=(GROUP,),
            tg_proxy="",
            deepseek_api_key="test-key",
            deepseek_model="fake-watch",
            daily_llm_cap=100,
            enable_photo_cards=False,
            enable_monthly_report=False,
        )
        data.update(overrides)
        return Settings(**data)

    @staticmethod
    def _wait_event(db: str, event_id: int, timeout: float = 8.0) -> dict:
        deadline = time.time() + timeout
        row = None
        while time.time() < deadline:
            rows = _rows(db, "SELECT * FROM event_log WHERE id = ?", (event_id,))
            if rows:
                row = rows[0]
                if row["processing_status"] == "done":
                    return row
            time.sleep(0.03)
        return row or {}

    def test_webhook_non_target_coffee_direct_alert_and_target_card_no_double(self):
        tmp = _tempdir(self)
        db = str(tmp / "watch.db")
        init_db(db)
        coffee_watch = add_watch(db, "咖啡豆", 5000, T0)["watch"]
        dumpling_watch = add_watch(db, "水饺", None, T0)["watch"]
        fake_public = FakeWatchPublic()
        app = main.create_app(
            self._settings(tmp, watch_broadcast_enabled=True),
            deepseek_client=_FakeWatchDeepSeek(),
            xianbao_public=fake_public,
        )
        headers = {"X-Webhook-Token": "watch-token"}
        with mock.patch.object(main, "TelegramBot", _FakeBot):
            with TestClient(app) as client:
                # 1) non-target coffee => dropped_non_target => direct watch alert (private + group).
                r1 = client.post("/webhook/xianbao", json={
                    "title": "咖啡豆 250g 39.9元",
                    "content": "好价 39.9元 直达 https://u.jd.com/coffee",
                    "summary": "实付39.9元 直达 https://u.jd.com/coffee",
                    "price_raw": "39.9",
                    "url": "https://www.smzdm.com/p/900000401/",
                    "category_raw": "值得买-食品饮料-咖啡",
                }, headers=headers)
                self.assertEqual(r1.status_code, 200)
                ev1 = self._wait_event(db, int(r1.json()["event_id"]))
                self.assertEqual(ev1.get("decision"), DECISION_DROPPED_NON_TARGET)
                q1 = _rows(db, "SELECT * FROM notify_queue ORDER BY id")
                self.assertEqual([q["kind"] for q in q1], ["watch_alert", "broadcast:watch_alert"])
                self.assertEqual(int(q1[0]["chat_id"]), OWNER)
                self.assertEqual(int(q1[1]["chat_id"]), GROUP)
                self.assertIn("关注提醒｜咖啡豆", q1[0]["html_text"])
                self.assertIn("上限价：¥50.00", q1[0]["html_text"])
                self.assertIn(f"uw:{coffee_watch['id']}", q1[0]["reply_markup_json"] or "")
                # Group copy is an independent public body: no private keyword/limit/prefix/cancel.
                group_body = q1[1]["html_text"]
                for private_marker in ("关注提醒｜咖啡豆", "上限价", "50.00", "取消关注"):
                    self.assertNotIn(private_marker, group_body)
                self.assertIn("咖啡豆 250g 39.9元", group_body)
                self.assertIn("¥39.90", group_body)
                self.assertNotIn("uw:", q1[1]["reply_markup_json"] or "")
                self.assertNotIn("取消关注", q1[1]["reply_markup_json"] or "")
                # Watch alerts must not touch strict ledger/purchases/cards/monthly report.
                self.assertEqual(_rows(db, "SELECT * FROM price_history"), [])
                self.assertEqual(_rows(db, "SELECT * FROM purchase_history"), [])
                self.assertEqual(_rows(db, "SELECT * FROM card_snapshots"), [])
                report = build_monthly_report(db, 2026, 12, now=T0)
                self.assertEqual(report["cash_total_cents"], 0)
                self.assertEqual(get_watch(db, coffee_watch["id"])["hit_count"], 1)

                # 2) regular target product card => only watch_seen, no watch_alert duplicate.
                r2 = client.post("/webhook/xianbao", json={
                    "title": "三全 猪肉水饺 500g 9.8元",
                    "content": "实付9.8元 历史新低",
                    "summary": "实付9.8元，历史新低，下单1件",
                    "price_raw": "9.8",
                    "history_low": "历史新低",
                    "url": "https://www.smzdm.com/p/900000402/",
                    "category_raw": "值得买-食品饮料-冷冻",
                }, headers=headers)
                self.assertEqual(r2.status_code, 200)
                ev2 = self._wait_event(db, int(r2.json()["event_id"]))
                self.assertIn(ev2.get("decision"), {"analyzed", "dropped_unpriceable"})
                q2 = _rows(db, "SELECT * FROM notify_queue")
                watch_rows = [q for q in q2 if q["kind"] in ("watch_alert", "broadcast:watch_alert")]
                # Coffee had 2 rows; no additional watch_alert rows for 水饺.
                self.assertEqual(len(watch_rows), 2)
                self.assertTrue(any(q["kind"] == "normal" for q in q2), [q["kind"] for q in q2])
                self.assertTrue(
                    _rows(db, "SELECT * FROM watch_seen WHERE watch_id = ?", (dumpling_watch["id"],))
                )
                self.assertEqual(get_watch(db, dumpling_watch["id"])["hit_count"], 0)

    def test_webhook_gate_or_no_llm_path_direct_alert_without_background_worker(self):
        tmp = _tempdir(self)
        db = str(tmp / "gate.db")
        init_db(db)
        add_watch(db, "咖啡豆", None, T0)
        fake_public = FakeWatchPublic()
        app = main.create_app(
            self._settings(
                tmp, db_path=db, deepseek_api_key="", tg_bot_token="", tg_allowed_chat_id=OWNER,
                tg_broadcast_chat_ids=(GROUP,), deepseek_model="",
                watch_broadcast_enabled=True,
            ),
            deepseek_client=None,
            xianbao_public=fake_public,
        )
        with TestClient(app) as client:
            r = client.post("/webhook/xianbao", json={
                "title": "咖啡豆 250g 39.9元",
                "content": "好价 39.9元",
                "summary": "实付39.9元",
                "price_raw": "39.9",
                "url": "https://www.smzdm.com/p/900000403/",
            }, headers={"X-Webhook-Token": "watch-token"})
            self.assertEqual(r.status_code, 200)
            rows = _rows(db, "SELECT * FROM notify_queue ORDER BY id")
            self.assertEqual([q["kind"] for q in rows], ["watch_alert", "broadcast:watch_alert"])
            self.assertIn("关注提醒｜咖啡豆", rows[0]["html_text"])
            self.assertIn(GROUP, [int(q["chat_id"]) for q in rows])
            self.assertNotIn("关注提醒｜咖啡豆", rows[1]["html_text"])
            self.assertNotIn("上限价", rows[1]["html_text"])
            self.assertNotIn("取消关注", rows[1]["reply_markup_json"] or "")



    def test_watch_broadcast_disabled_by_default_enabled_uses_public_group_body(self):
        self.assertFalse(Settings().watch_broadcast_enabled)

        def _post(flag: bool) -> list[dict]:
            tmp = _tempdir(self)
            db = str(tmp / "switch.db")
            init_db(db)
            add_watch(db, "咖啡豆", 5000, T0)
            app = main.create_app(
                self._settings(
                    tmp, db_path=db, deepseek_api_key="", deepseek_model="",
                    tg_bot_token="", tg_allowed_chat_id=OWNER,
                    tg_broadcast_chat_ids=(GROUP,),
                    watch_broadcast_enabled=flag,
                ),
                deepseek_client=None,
                xianbao_public=FakeWatchPublic(),
            )
            with TestClient(app) as client:
                r = client.post(
                    "/webhook/xianbao",
                    json={
                        "title": "咖啡豆 250g 39.9元",
                        "content": "好价 39.9元",
                        "summary": "实付39.9元",
                        "price_raw": "39.9",
                        "url": "https://www.smzdm.com/p/900000488/",
                    },
                    headers={"X-Webhook-Token": "watch-token"},
                )
                self.assertEqual(r.status_code, 200)
            return _rows(db, "SELECT * FROM notify_queue ORDER BY id")

        disabled_rows = _post(False)
        self.assertEqual([q["kind"] for q in disabled_rows], ["watch_alert"])
        enabled_rows = _post(True)
        self.assertEqual(
            [q["kind"] for q in enabled_rows], ["watch_alert", "broadcast:watch_alert"]
        )
        group_body = enabled_rows[1]["html_text"]
        self.assertIn("咖啡豆 250g 39.9元", group_body)
        self.assertIn("¥39.90", group_body)
        for private_marker in ("关注提醒｜咖啡豆", "上限价", "50.00", "取消关注"):
            self.assertNotIn(private_marker, group_body)
        self.assertNotIn("uw:", enabled_rows[1]["reply_markup_json"] or "")


if __name__ == "__main__":
    unittest.main()
