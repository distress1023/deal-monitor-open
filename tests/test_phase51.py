"""v1.1.20 regression tests: rate-limit retry deadline, card secondary write tolerance."""
from __future__ import annotations

import json
import sqlite3
import tempfile
import shutil
import unittest
from contextlib import closing
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

import httpx

try:
    from tests import test_phase48 as fx
except Exception:  # unittest discover puts tests/ on sys.path
    import test_phase48 as fx  # type: ignore

from app import cards, db, notifications as nt, wecom
from app.cards import CardDeliveryService

T0 = 1_800_000_000


class Phase51RegressionTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.root = Path(tempfile.mkdtemp(prefix="dm51-"))
        self.addCleanup(lambda: shutil.rmtree(self.root, True))
        self.db = str(self.root / "case.db")
        db.init_db(self.db)

    def seed_tg(self, *, card_id: str | None = None, dedup_key: str = "fixture:51") -> int:
        with closing(db.connect(self.db)) as c:
            cur = c.execute(
                "INSERT INTO notify_queue(card_id, chat_id, html_text, status, created_at, "
                "expires_at, kind, dedup_key, unit_price) "
                "VALUES (?, 123, 'fixture text', 'pending', ?, ?, 'normal', ?, 3.49)",
                (card_id, T0, T0 + 3600, dedup_key),
            )
            c.commit()
            return int(cur.lastrowid)

    def row(self, qid: int) -> dict:
        with closing(sqlite3.connect(self.db)) as c:
            c.row_factory = sqlite3.Row
            return dict(c.execute("SELECT * FROM notify_queue WHERE id=?", (qid,)).fetchone())

    async def test_tg_rate_limit_waits_until_exact_deadline_then_retries_once(self):
        qid = self.seed_tg()
        calls: list[dict] = []

        class Sender:
            async def send_message_result(self, text, **kwargs):
                calls.append(dict(kwargs))
                if len(calls) == 1:
                    return {"ok": False, "status": "rate_limited", "retry_after": 800}
                return {"ok": True, "status": "ok", "message_id": 101}

        d = nt.NotificationDispatcher(self.db, Sender(), rules_getter=lambda: None)
        try:
            actions = await d.process_due(now=T0)
            self.assertEqual(len(calls), 1)
            self.assertIn(f"retry:{qid}:800", actions)
            row = self.row(qid)
            self.assertEqual(row["status"], "pending")
            self.assertEqual(row["retry_count"], 1)
            self.assertEqual(row["next_retry_at"], T0 + 800)
            self.assertIsNone(row["claimed_at"])

            before = self.row(qid)
            await d.process_due(now=T0 + 799)
            self.assertEqual(len(calls), 1)
            self.assertEqual(self.row(qid), before)

            await d.process_due(now=T0 + 800)
            self.assertEqual(len(calls), 2)
            row = self.row(qid)
            self.assertEqual(row["status"], "sent")
            self.assertIsNone(row["claimed_at"])
            with closing(db.connect(self.db)) as c:
                cooldown = c.execute(
                    "SELECT last_unit_price FROM alert_dedup WHERE dedup_key='fixture:51'"
                ).fetchone()
            self.assertIsNotNone(cooldown)
            self.assertEqual(float(cooldown["last_unit_price"]), 3.49)
        finally:
            await d.aclose()

    async def test_wecom_rate_limit_waits_until_exact_deadline_then_retries_once(self):
        meta = json.loads(fx._cover_markup())["wecom"]
        meta.pop("picurl", None)
        meta["msgtype"] = "textcard"
        markup = json.dumps({"wecom": meta}, ensure_ascii=False)
        qid = fx._insert_pending_wecom(
            self.db, markup=markup, now=T0, expires_at=T0 + 3600,
        )
        send_calls: list[str] = []

        def handler(req: httpx.Request) -> httpx.Response:
            if req.url.path.endswith("/gettoken"):
                return httpx.Response(
                    200, json={"errcode": 0, "access_token": "tok", "expires_in": 7200}
                )
            if req.url.path.endswith("/message/send"):
                send_calls.append(req.url.path)
                if len(send_calls) == 1:
                    return httpx.Response(429, headers={"Retry-After": "800"})
                return httpx.Response(200, json={"errcode": 0})
            return httpx.Response(404)

        client = fx.WeComClient(
            corp_id=fx.CORP, agent_id=fx.AGENT, secret=fx.SECRET, to_users=fx.USERS,
            transport=httpx.MockTransport(handler),
        )
        self.addAsyncCleanup(client.aclose)
        settings = fx._settings(self.root, db_path=self.db)
        d = nt.NotificationDispatcher(
            self.db, sender=None, wecom_client=client, wecom_settings=settings,
            rules_getter=lambda: fx._cover_rules("off"),
        )
        try:
            await d.process_due(now=T0)
            self.assertEqual(len(send_calls), 1)
            row = self.row(qid)
            self.assertEqual(row["status"], "pending")
            self.assertEqual(row["retry_count"], 1)
            self.assertEqual(row["next_retry_at"], T0 + 800)
            self.assertIsNone(row["claimed_at"])

            before = self.row(qid)
            await d.process_due(now=T0 + 799)
            self.assertEqual(len(send_calls), 1)
            self.assertEqual(self.row(qid), before)

            await d.process_due(now=T0 + 800)
            self.assertEqual(len(send_calls), 2)
            row = self.row(qid)
            self.assertEqual(row["status"], "sent")
            self.assertIsNone(row["claimed_at"])
            with closing(db.connect(self.db)) as c:
                self.assertIsNone(c.execute("SELECT 1 FROM alert_dedup").fetchone())
        finally:
            await d.aclose()

    async def test_card_secondary_write_failure_keeps_success_and_never_resends(self):
        with closing(db.connect(self.db)) as c:
            db._insert_card_snapshot_tx(
                c,
                {
                    "card_id": "c51",
                    "chat_id": 123,
                    "event_id": 1,
                    "source": "smzdm",
                    "post_id": "900000051",
                    "product_name": "fixture",
                    "main_image_url": None,
                    "created_at": T0,
                    "updated_at": T0,
                },
            )
            c.commit()
        qid = self.seed_tg(card_id="c51", dedup_key="fixture:51:failure")
        sent: list[dict] = []

        class Sender:
            async def send_message_result(self, text, **kwargs):
                sent.append({"text": text, **kwargs})
                return {"ok": True, "status": "ok", "message_id": 98}

        sender = Sender()
        service = CardDeliveryService(
            self.db, sender, media_fetcher=None, enable_photo_cards=False,
        )
        d = nt.NotificationDispatcher(
            self.db, sender, card_delivery=service, rules_getter=lambda: None,
        )
        try:
            with mock.patch.object(
                cards, "_short_update_card_snapshot",
                side_effect=sqlite3.OperationalError("database is locked"),
            ):
                actions = await d.process_due(now=T0)
            self.assertEqual(len(sent), 1)
            self.assertIn(f"sent:{qid}", actions)
            row = self.row(qid)
            self.assertEqual(row["status"], "sent")
            self.assertIsNone(row["last_error"])
            with closing(db.connect(self.db)) as c:
                cooldown = c.execute(
                    "SELECT last_unit_price FROM alert_dedup WHERE dedup_key='fixture:51:failure'"
                ).fetchone()
            self.assertIsNotNone(cooldown)
            self.assertEqual(float(cooldown["last_unit_price"]), 3.49)

            await d.process_due(now=T0 + 65)
            self.assertEqual(len(sent), 1)
            self.assertEqual(self.row(qid)["status"], "sent")
        finally:
            await d.aclose()

    async def test_card_photo_cache_failure_preserves_file_id_and_snapshot(self):
        image_url = "https://y.zdmimg.com/sample/product.jpg_e600.jpg"
        with closing(db.connect(self.db)) as c:
            db._insert_card_snapshot_tx(
                c,
                {
                    "card_id": "c53",
                    "chat_id": 123,
                    "event_id": 3,
                    "source": "smzdm",
                    "post_id": "900000053",
                    "product_name": "fixture product",
                    "main_image_url": image_url,
                    "created_at": T0,
                    "updated_at": T0,
                },
            )
            c.commit()
        calls: list[dict] = []

        class Sender:
            async def send_photo_card(self, caption, **kwargs):
                calls.append({"caption": caption, **kwargs})
                return {"ok": True, "status": "ok", "message_id": 901, "file_id": "file_keep"}

        class Fetcher:
            def get_cached_image(self, url):
                return SimpleNamespace(content=b"offline", mime="image/jpeg")

        service = CardDeliveryService(
            self.db, Sender(), media_fetcher=Fetcher(), enable_photo_cards=True,
        )
        with mock.patch.object(
            cards, "_short_save_media_cache",
            side_effect=sqlite3.OperationalError("disk I/O error"),
        ):
            result = await service.deliver(
                {"id": 1, "event_id": 3, "chat_id": 123, "kind": "normal", "card_id": "c53",
                 "html_text": "fallback", "reply_markup_json": None}
            )
        self.assertTrue(result.ok)
        self.assertEqual((result.status, result.message_id, result.file_id),
                         ("ok", 901, "file_keep"))
        self.assertEqual(len(calls), 1)
        snap = db.get_card_snapshot(self.db, "c53")
        self.assertEqual(snap["message_id"], 901)
        self.assertEqual(snap["is_photo"], 1)
        self.assertIsNone(db.get_media_cache(self.db, "smzdm", "900000053", "product"))

    async def test_card_normal_save_updates_snapshot_cache_and_buttons(self):
        image_url = "https://y.zdmimg.com/sample/product.jpg_e600.jpg"
        with closing(db.connect(self.db)) as c:
            db._insert_card_snapshot_tx(
                c,
                {
                    "card_id": "c52",
                    "chat_id": 123,
                    "event_id": 2,
                    "source": "smzdm",
                    "post_id": "900000052",
                    "product_name": "示例牌 东北大米",
                    "brand": "示例牌",
                    "series_or_product": "东北大米",
                    "main_image_url": image_url,
                    "detail_image_url": "",
                    "source_url": "https://www.smzdm.com/p/900000052/",
                    "created_at": T0,
                    "updated_at": T0,
                },
            )
            c.commit()
        calls: list[dict] = []

        class Sender:
            async def send_photo_card(self, caption, **kwargs):
                calls.append({"caption": caption, **kwargs})
                return {"ok": True, "status": "ok", "message_id": 900, "file_id": "file_normal"}

        class Fetcher:
            def get_cached_image(self, url):
                return SimpleNamespace(content=b"offline", mime="image/jpeg")

        service = CardDeliveryService(
            self.db, Sender(), media_fetcher=Fetcher(), enable_photo_cards=True,
        )
        result = await service.deliver(
            {"id": 1, "event_id": 2, "chat_id": 123, "kind": "normal", "card_id": "c52",
             "html_text": "fallback", "reply_markup_json": None}
        )
        self.assertTrue(result.ok)
        self.assertEqual((result.message_id, result.file_id), (900, "file_normal"))
        self.assertEqual(len(calls), 1)
        self.assertTrue(calls[0]["reply_markup"].get("inline_keyboard"))
        snap = db.get_card_snapshot(self.db, "c52")
        self.assertEqual(snap["message_id"], 900)
        self.assertEqual(snap["chat_id"], 123)
        self.assertEqual(snap["is_photo"], 1)
        self.assertEqual(snap["media_role"], "product")
        cached = db.get_media_cache(self.db, "smzdm", "900000052", "product")
        self.assertEqual(cached["telegram_file_id"], "file_normal")
        self.assertEqual(cached["source_url"], image_url)


if __name__ == "__main__":
    unittest.main(verbosity=2)
