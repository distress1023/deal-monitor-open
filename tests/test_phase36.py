"""v1.1.3 regression tests: delivery/version/error fixes, memory rebuild, persist separation."""
from __future__ import annotations

import asyncio
import json
import os
import shutil
import tempfile
import unittest
from contextlib import closing
from pathlib import Path
from unittest import mock

import httpx
import yaml

from app import cards, db, llm_parser, main, price_memory
from app.benchmark import record_deal_alert
from app.calculator import compute_price
from app.config import Settings, load_settings
from app.cards import build_card_snapshot_data, build_item_match_key
from app.db import cancel_removed_broadcasts, commit_event_outcome, connect, init_db, record_wrong_calc
from app.llm_parser import LLMAnalysis
from app.models import RawDeal
from app.notifications import NotificationDispatcher
from app.pipeline import evaluate_analysis, persist_analysis_side_effects
from app.telegram_bot import TelegramBot

REPO_ROOT = Path(__file__).resolve().parent.parent
T = 1_800_000_000


def _analysis_data(**overrides):
    data = {
        "is_target_deal": True, "category": "面点-常规猪肉水饺馄饨", "brand": "示例牌",
        "series_or_product": "猪肉水饺", "brand_tier": "other", "platform": "天猫超市",
        "price_scope": "order_total", "price_already_after_rebate": False, "final_cash_price": 9.8,
        "rebate_scope": "none", "rebate_cash_value": 0, "rebate_points_text": None, "rebate_desc": "",
        "unit_spec_value": 500, "unit_spec_unit": "g", "packs_per_item": 1, "buy_quantity": 1,
        "tissue_layers": None, "tissue_size": None, "is_genuine_import": False,
        "import_origin_evidence": None, "evidence_quotes": ["9.8元"], "uncertainties": [],
        "parse_confidence": "high", "region_restriction": None, "how_to_buy": "下单1件",
        "risk_flags": [],
    }
    data.update(overrides)
    return data


def _analysis(**overrides) -> LLMAnalysis:
    return LLMAnalysis.model_validate(_analysis_data(**overrides))


def _deal(**overrides) -> RawDeal:
    data = {
        "source": "xianbao_haodan", "title": "示例牌 猪肉水饺 500g 9.8元", "summary": "好价速冲",
        "content": "示例牌 猪肉水饺 500g 9.8元", "category_raw": "好单线报-食品", "price_raw": "9.8",
        "history_low": "", "url": "https://new.xianbao.fun/haodan/900000001.html",
    }
    data.update(overrides)
    return RawDeal(**data)


def _snapshot_with_personal(db_path: str, **overrides):
    deal = _deal(summary="好价", history_low="历史新低")
    analysis = _analysis()
    calc = compute_price(analysis, title=deal.title, summary=deal.summary)
    item_key = build_item_match_key(analysis, calc, deal)
    personal = {
        "type": "exact", "item_match_key": item_key, "latest_unit_price": 12.0,
        "latest_label": "元/斤", "latest_suffix": "斤", "days_ago": 3, "latest_spec": "500g",
        "current_unit_price": 9.8, "current_total_units": 1.0, "current_suffix": "斤",
        "diff_amount": 2.2, "min_purchase_unit_price": 12.0, "is_personal_low": True,
        "display_line": "▸ 上次实买：¥12.00/斤（3天前）→ 这次买 1 斤少花 ¥2.20",
    }
    snap = build_card_snapshot_data(
        card_id="35", event_id=35, chat_id=42, deal=deal, analysis=analysis, calc=calc,
        tier="normal", card_kind="deal", price_history_id=None, personal_compare=personal,
        now=T, source_media={
            "buy_url": "https://u.jd.com/abc123", "buy_steps": ["先领券", "下单1件"],
        },
    )
    snap.update(overrides)
    return snap


class _RecordTelegram:
    def __init__(self, db_path: str) -> None:
        self.calls: list[dict] = []
        self.bot = TelegramBot(
            token="test-token", allowed_chat_id=42, proxy="", db_path=db_path,
            dry_run=True, started_at=0,
        )
        self.bot._client = httpx.AsyncClient(transport=httpx.MockTransport(self._handler), timeout=5.0)

    def _handler(self, request: httpx.Request) -> httpx.Response:
        payload = {}
        try:
            payload = json.loads(request.content.decode("utf-8"))
        except Exception:
            pass
        self.calls.append({"method": str(request.url).rsplit("/", 1)[-1], "json": payload})
        return httpx.Response(200, json={"ok": True, "result": {"message_id": 500}})

    async def close(self) -> None:
        await self.bot._client.aclose()


def _tempdir(testcase: unittest.TestCase) -> Path:
    path = Path(tempfile.mkdtemp(prefix="deal-monitor-p36-"))
    testcase.addCleanup(lambda: shutil.rmtree(path, True))
    return path


def _rows(db_path: str, query: str):
    with closing(connect(db_path)) as conn:
        return [dict(r) for r in conn.execute(query)]


class BroadcastPreferProductPhotoTests(unittest.IsolatedAsyncioTestCase):
    async def test_prefer_product_photo_default_env_compose_and_broadcast_reuse(self):
        self.assertFalse(Settings().broadcast_prefer_product_photo)
        with mock.patch.dict(os.environ, {"BROADCAST_PREFER_PRODUCT_PHOTO": "true"}, clear=False):
            self.assertTrue(load_settings(seed_dotenv=False).broadcast_prefer_product_photo)
        compose_path = REPO_ROOT / "docker-compose.yml"
        if compose_path.is_file():
            data = yaml.safe_load(compose_path.read_text(encoding="utf-8"))
            self.assertIn("BROADCAST_PREFER_PRODUCT_PHOTO", data["services"]["deal-monitor"]["environment"])
            self.assertNotIn(
                "BROADCAST_PREFER_PRODUCT_PHOTO", data["services"]["xianbao-pusher"]["environment"]
            )

        tmp = _tempdir(self)
        db_path = str(tmp / "pref.db")
        init_db(db_path)
        snap = _snapshot_with_personal(
            db_path, card_id="51", event_id=51, source_url="https://www.smzdm.com/p/900000051/",
            post_id="900000051",
            detail_image_url="https://y.zdmimg.com/sample/detail.jpg_e600.jpg",
            main_image_url="https://y.zdmimg.com/sample/cover.jpg_a640.jpg",
        )
        with closing(connect(db_path)) as conn:
            db._insert_card_snapshot_tx(conn, snap)
        db.save_media_cache(
            db_path, source="smzdm", post_id="900000051", media_role="price",
            source_url=snap["detail_image_url"], telegram_file_id="PRICE_FILE", now=T,
        )
        db.save_media_cache(
            db_path, source="smzdm", post_id="900000051", media_role="product",
            source_url=snap["main_image_url"], telegram_file_id="PRODUCT_FILE", now=T,
        )

        class Sender:
            def __init__(self):
                self.photo_calls = []
                self.text_calls = []

            async def send_photo_card(self, caption, **kw):
                self.photo_calls.append({"caption": caption, **kw})
                return {"status": "ok", "message_id": 1, "file_id": kw.get("file_id")}

            async def send_message_result(self, text, **kw):
                self.text_calls.append({"text": text, **kw})
                return True, 2

        item = {
            "id": 1, "chat_id": -1000000000001, "card_id": "51", "kind": "broadcast:normal",
            "html_text": "fallback", "reply_markup_json": None,
        }
        sender = Sender()
        service = cards.CardDeliveryService(
            db_path, sender, media_fetcher=None, enable_photo_cards=True,
            broadcast_prefer_product_photo=True,
        )
        self.assertTrue(await service.deliver(item))
        self.assertEqual(sender.photo_calls[0]["file_id"], "PRODUCT_FILE")
        self.assertEqual(sender.text_calls, [])
        self.assertNotIn("上次实买", sender.photo_calls[0]["caption"])
        self.assertEqual(len(sender.photo_calls[0]["reply_markup"]["inline_keyboard"]), 1)

        # Prefer-product mode must never fall back to the order-detail price image.
        db2 = str(tmp / "pref2.db")
        init_db(db2)
        with closing(connect(db2)) as conn:
            db._insert_card_snapshot_tx(conn, snap)
        db.save_media_cache(
            db2, source="smzdm", post_id="900000051", media_role="price",
            source_url=snap["detail_image_url"], telegram_file_id="PRICE_FILE", now=T,
        )
        sender2 = Sender()
        service2 = cards.CardDeliveryService(
            db2, sender2, media_fetcher=None, enable_photo_cards=True,
            broadcast_prefer_product_photo=True,
        )
        self.assertTrue(await service2.deliver(item))
        self.assertEqual(sender2.photo_calls, [])
        self.assertEqual(len(sender2.text_calls), 1)
        self.assertNotIn("上次实买", sender2.text_calls[0]["text"])

        # Default false preserves existing detail-first reuse order.
        sender3 = Sender()
        service3 = cards.CardDeliveryService(
            db_path, sender3, media_fetcher=None, enable_photo_cards=True,
            broadcast_prefer_product_photo=False,
        )
        self.assertTrue(await service3.deliver(item))
        self.assertEqual(sender3.photo_calls[0]["file_id"], "PRICE_FILE")


class ChatIdBotUsernameTests(unittest.IsolatedAsyncioTestCase):
    async def test_known_bot_username_rejects_other_bot_suffix(self):
        tmp = _tempdir(self)
        db_path = str(tmp / "tg.db")
        init_db(db_path)
        rec = _RecordTelegram(db_path)
        rec.bot._bot_username = "MyDealBot"
        try:
            for text in ("/chatid@OtherBot", "/chatid@mydealbot", "/chatid"):
                await rec.bot._handle_update({
                    "message": {
                        "from": {"id": 42},
                        "chat": {"id": -1000000000001, "type": "supergroup", "title": "演示群"},
                        "text": text,
                    }
                })
            self.assertEqual([c["json"]["chat_id"] for c in rec.calls], [42, 42])
        finally:
            await rec.close()


class DeliveryErrorSemanticsTests(unittest.IsolatedAsyncioTestCase):
    async def test_real_bot_structured_error_fields(self):
        tmp = _tempdir(self)
        db_path = str(tmp / "err.db")
        init_db(db_path)

        def handler(request: httpx.Request) -> httpx.Response:
            method = request.url.path.rsplit("/", 1)[-1]
            payload = json.loads(request.content.decode("utf-8") or "{}")
            chat_id = int(payload.get("chat_id") or 0)
            if method == "sendMessage":
                return httpx.Response(429, json={
                    "ok": False, "error_code": 429, "description": "Too Many Requests: retry after 300",
                    "parameters": {"retry_after": 300},
                })
            if chat_id == -1000000000002:
                return httpx.Response(400, json={
                    "ok": False, "error_code": 400,
                    "description": "Bad Request: group chat was upgraded to a supergroup chat",
                    "parameters": {"migrate_to_chat_id": -1000000000003},
                })
            return httpx.Response(403, json={
                "ok": False, "error_code": 403,
                "description": "Forbidden: bot was kicked from the group chat",
            })

        bot = TelegramBot(
            token="test-token", allowed_chat_id=42, proxy="", db_path=db_path, dry_run=True, started_at=0
        )
        bot._client = httpx.AsyncClient(transport=httpx.MockTransport(handler), timeout=5.0)
        try:
            result = await bot.send_message_result("hello", chat_id=42)
            self.assertFalse(result.ok)
            ok, message_id = result  # legacy tuple unpacking stays compatible
            self.assertFalse(ok)
            self.assertIsNone(message_id)
            self.assertEqual(result.status_code, 429)
            self.assertEqual(result.retry_after, 300)
            kicked = await bot.send_photo_card("cap", file_id="F", chat_id=-1000000000001)
            self.assertEqual(kicked["status"], "rejected")
            self.assertEqual(kicked["status_code"], 403)
            self.assertIn("kicked", kicked["description"])
            migrated = await bot.send_photo_card("cap", file_id="F", chat_id=-1000000000002)
            self.assertEqual(migrated["migrate_to_chat_id"], -1000000000003)
            self.assertIn("upgraded to a supergroup", migrated["description"])
        finally:
            await bot._client.aclose()

    async def test_cancel_removed_broadcast_keeps_private_and_reason(self):
        tmp = _tempdir(self)
        db_path = str(tmp / "cancel.db")
        init_db(db_path)
        snap = _snapshot_with_personal(db_path, card_id="61", event_id=61)
        notification = {
            "chat_id": 42, "html_text": "private", "reply_markup_json": None, "kind": "normal",
            "dedup_key": "deal:x", "unit_price": 1.0, "card_id": "61",
        }
        broadcasts = [
            {"chat_id": -1000000000001, "html_text": "g1", "reply_markup_json": None, "kind": "broadcast:normal"},
            {"chat_id": -1000000000002, "html_text": "g2", "reply_markup_json": None, "kind": "broadcast:normal"},
        ]
        commit_event_outcome(
            db_path, event_id=61, decision="analyzed", reason="push", now=T,
            notification=notification, broadcast_notifications=broadcasts, card_snapshot=snap,
        )
        cancelled = cancel_removed_broadcasts(db_path, (-1000000000001,))
        self.assertEqual(cancelled, 1)
        rows = _rows(db_path, "SELECT chat_id, status, last_error FROM notify_queue ORDER BY id")
        self.assertEqual(rows[0]["status"], "pending")  # private untouched
        self.assertEqual(rows[1]["chat_id"], -1000000000001)
        self.assertEqual(rows[1]["status"], "pending")
        self.assertEqual(rows[2]["status"], "cancelled")
        self.assertEqual(rows[2]["last_error"], "broadcast_target_removed")

    async def test_temporary_retry_delay_and_rate_limit_are_distinct(self):
        tmp = _tempdir(self)
        db_path = str(tmp / "retry.db")
        init_db(db_path)
        snap = _snapshot_with_personal(db_path, card_id="62", event_id=62)
        notification = {
            "chat_id": 42, "html_text": "private", "reply_markup_json": None, "kind": "normal",
            "dedup_key": "deal:r", "unit_price": 1.0, "card_id": "62",
        }
        commit_event_outcome(
            db_path, event_id=62, decision="analyzed", reason="push", now=T,
            notification=notification, card_snapshot=snap,
        )

        class Sender:
            def __init__(self, result):
                self.result = result
                self.calls = []

            async def send_message_result(self, text, **kw):
                self.calls.append((kw["chat_id"], text))
                return self.result

        class Service:
            async def deliver(self, item):
                return cards.DeliveryResult(False, "rate_limited", status_code=429, description="retry", retry_after=300)

        sender = Sender((True, 1))
        dispatcher = NotificationDispatcher(db_path, sender, card_delivery=Service())
        actions = await dispatcher.process_due(now=T)
        row = _rows(db_path, "SELECT status, retry_count, next_retry_at FROM notify_queue")[0]
        self.assertEqual(row["status"], "pending")
        self.assertEqual(row["retry_count"], 1)
        self.assertEqual(row["next_retry_at"], T + 300)
        self.assertTrue(any(a.startswith("retry:") for a in actions))


class PriceMemoryV113Tests(unittest.TestCase):
    def setUp(self):
        self.tmp = _tempdir(self)
        self.db = str(self.tmp / "mem.db")
        init_db(self.db)

    def _record(self, price: float, when: int, **kw):
        a = _analysis(final_cash_price=price, evidence_quotes=[f"{price}元"], **kw)
        deal = _deal(title=f"示例牌 猪肉水饺 500g {price}元", price_raw=str(price))
        calc = compute_price(a, title=deal.title, summary=deal.summary)
        return price_memory.record_price_memory_observation(
            self.db, deal=deal, analysis=a, calc=calc, now=when
        )

    def _obs(self, price: float, **kw):
        a = _analysis(final_cash_price=price, **kw)
        deal = _deal()
        calc = compute_price(a, title=deal.title, summary=deal.summary)
        return price_memory.build_price_memory_observation(deal=deal, analysis=a, calc=calc)

    def test_observations_wrong_calc_rebuild_and_cooldown_revoke(self):
        self._record(10, T)
        res = self._record(0.99, T + 10)
        self.assertTrue(res["is_price_drop"])
        mem_key = res["compare"]["memory_key"]
        record_deal_alert(self.db, price_memory.memory_alert_key(mem_key), 0.99, T + 11)
        snap = _snapshot_with_personal(
            self.db, card_id="77", event_id=77, price_history_id=None,
            memory_compare_json=json.dumps(res["compare"], ensure_ascii=False),
        )
        record_wrong_calc(self.db, snap, 42, T + 12)
        active = price_memory.list_price_memory_observations(self.db, include_deleted=False)
        self.assertEqual([r["price_cents"] for r in active], [1000])
        last = price_memory.list_price_memory(self.db)[0]
        self.assertEqual((last["last_price_cents"], last["min_price_cents"]), (1000, 1000))
        with closing(connect(self.db)) as conn:
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM alert_dedup").fetchone()[0], 0)
        nxt = self._record(9, T + 30)
        self.assertEqual((nxt["is_price_drop"], nxt["min_price_cents"]), (True, 900))

    def test_unknown_quantity_and_paper_size_layers_separate(self):
        a = self._obs(29.7, buy_quantity=None, price_scope="order_total", unit_spec_value=450)
        b = self._obs(9.9, buy_quantity=1, unit_spec_value=450)
        self.assertIsNotNone(a)
        self.assertNotEqual(a.memory_key, b.memory_key)
        self.assertTrue(a.pack_count_unknown)
        self.assertNotIn("×1", a.spec_hint)
        paper_kwargs = dict(
            category="纸品-抽纸常规3层", brand="示例", series_or_product="原生抽纸",
            unit_spec_value=100, unit_spec_unit="抽", tissue_layers=3,
        )
        p1 = self._obs(15, tissue_size="120mm×180mm", **paper_kwargs)
        p2 = self._obs(13, tissue_size="180mm×180mm", **paper_kwargs)
        self.assertNotEqual(p1.memory_key, p2.memory_key)
        self.assertIn("120x180mm", p1.spec_hint)
        self.assertIn("L3", p1.spec_hint)

    def test_stale_observation_never_rolls_back_recent_price(self):
        self._record(9, T + 60)
        self._record(10, T)
        last = price_memory.list_price_memory(self.db)[0]
        self.assertEqual((last["last_price_cents"], last["last_seen_at"]), (900, T + 60))

    def test_v112_memory_aggregate_backfilled_into_observations(self):
        legacy = str(self.tmp / "legacy.db")
        init_db(legacy)
        with closing(connect(legacy)) as conn:
            conn.execute("DELETE FROM price_memory_observations")
            conn.execute(
                """
                INSERT INTO product_price_memory (
                    memory_key, brand, category, series_or_product, spec_hint,
                    last_price_cents, min_price_cents, last_seen_at, last_spec_text,
                    last_source, last_url, created_at, updated_at
                ) VALUES ('示例牌|面点-常规猪肉水饺馄饨|猪肉水饺|500g×1', '示例牌',
                          '面点-常规猪肉水饺馄饨', '猪肉水饺', '500g×1', 980, 880, ?, '500g', 'x', '', ?, ?)
                """,
                (T + 60, T, T + 60),
            )
        init_db(legacy)
        rows = price_memory.list_price_memory_observations(legacy)
        self.assertEqual(sorted(r["price_cents"] for r in rows), [880, 980])
        last = price_memory.list_price_memory(legacy)[0]
        self.assertEqual((last["last_price_cents"], last["min_price_cents"], last["last_seen_at"]), (980, 880, T + 60))


class PersistSeparationAndRepriceTests(unittest.IsolatedAsyncioTestCase):
    async def test_pure_evaluate_defers_writes_until_final_persist(self):
        tmp = _tempdir(self)
        db_path = str(tmp / "persist.db")
        init_db(db_path)
        a = _analysis(final_cash_price=9.8)
        deal = _deal(history_low="历史新低")
        out = await evaluate_analysis(
            db_path=db_path, deal=deal, analysis=a, now=T, dry_run=False, chat_id=42,
            persist=False, event_id=1,
        )
        self.assertIsNotNone(out.notification)
        self.assertEqual(_rows(db_path, "SELECT * FROM price_history"), [])
        self.assertEqual(_rows(db_path, "SELECT * FROM product_price_memory"), [])
        self.assertEqual(_rows(db_path, "SELECT * FROM price_memory_observations"), [])
        persist_analysis_side_effects(
            db_path, deal=deal, analysis=a, outcome=out, now=T, event_id=1, card_id="1"
        )
        self.assertEqual(len(_rows(db_path, "SELECT * FROM price_history")), 1)
        self.assertEqual(len(_rows(db_path, "SELECT * FROM product_price_memory")), 1)
        self.assertEqual(len(_rows(db_path, "SELECT * FROM price_memory_observations")), 1)
        self.assertGreater(out.price_history_id or 0, 0)
        self.assertEqual(out.notification.snapshot_data["price_history_id"], out.price_history_id)

    def test_steps_priority_in_long_summary_and_no_new_info_skip(self):
        deal = _deal(summary="字" * 1000)
        new = main._deal_with_post_steps(deal, ["450g×1 到手9.80元"])
        self.assertIn("450g", llm_parser.build_user_payload(new)["summary"][-60:])
        no_new = _deal(title="示例牌 猪肉水饺 450g×1 9.8元", summary="450g×1到手9.8元")
        self.assertFalse(main._steps_add_new_info(no_new, ["450g×1到手9.8元"]))
        self.assertTrue(main._steps_add_new_info(deal, ["450g×1到手9.8元"]))


if __name__ == "__main__":
    unittest.main()
