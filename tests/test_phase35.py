"""v1.1.2 regression tests: pure read-only group broadcasts + owner-only /chatid."""
from __future__ import annotations

import asyncio
import json
import os
import shutil
import tempfile
import time
import unittest
from contextlib import closing
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

import httpx
import yaml
from fastapi.testclient import TestClient

from app.benchmark import record_deal_alert
from app.cards import (
    CardDeliveryService,
    build_card_snapshot_data,
    build_reply_markup,
    render_card_caption,
    render_card_plain,
)
from app.config import Settings, load_settings, parse_broadcast_chat_ids
from app.db import (
    DECISION_PENDING,
    alert_pending_count,
    commit_event_outcome,
    connect,
    get_card_snapshot,
    get_event_row,
    init_db,
    insert_event,
    save_media_cache,
)
from app.llm_parser import LLMAnalysis
from app.main import BROADCAST_PRODUCT_KINDS, _process_pending_event
from app.notifications import NotificationDispatcher
from app.telegram_bot import TelegramBot

REPO_ROOT = Path(__file__).resolve().parent.parent
RULES_EXAMPLE = REPO_ROOT / "config" / "rules.example.yaml"


def _tempdir(testcase: unittest.TestCase) -> Path:
    path = Path(tempfile.mkdtemp(prefix="deal-monitor-p35-"))
    testcase.addCleanup(lambda: shutil.rmtree(path, True))
    return path


def _plain(html_text: str) -> str:
    import html as html_lib
    import re
    return html_lib.unescape(re.sub(r"<[^>]+>", "", str(html_text or "")))


def _analysis_data(**overrides):
    data = {
        "is_target_deal": True,
        "category": "面点-常规猪肉水饺馄饨",
        "brand": "示例牌",
        "series_or_product": "猪肉水饺",
        "brand_tier": "head",
        "platform": "天猫超市",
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


def _analysis(**overrides) -> LLMAnalysis:
    return LLMAnalysis.model_validate(_analysis_data(**overrides))


def _snapshot_with_personal(db: str, **overrides):
    from app.models import RawDeal

    deal = RawDeal(
        source="xianbao_haodan",
        title="示例牌 猪肉水饺 500g 9.8元",
        summary="好价",
        url="https://new.xianbao.fun/haodan/900000001.html",
        history_low="历史新低",
    )
    analysis = _analysis()
    from app.calculator import compute_price
    from app.cards import build_item_match_key, build_personal_compare

    calc = compute_price(analysis, title=deal.title, summary=deal.summary)
    item_key = build_item_match_key(analysis, calc, deal)
    personal = {
        "type": "exact",
        "item_match_key": item_key,
        "latest_unit_price": 12.0,
        "latest_label": "元/斤",
        "latest_suffix": "斤",
        "days_ago": 3,
        "latest_spec": "500g",
        "current_unit_price": 9.8,
        "current_total_units": 1.0,
        "current_suffix": "斤",
        "diff_amount": 2.2,
        "min_purchase_unit_price": 12.0,
        "is_personal_low": True,
        "display_line": "▸ 上次实买：¥12.00/斤（3天前）→ 这次买 1 斤少花 ¥2.20",
    }
    snap = build_card_snapshot_data(
        card_id="35", event_id=35, chat_id=42, deal=deal, analysis=analysis, calc=calc,
        tier="normal", card_kind="deal", price_history_id=None, personal_compare=personal,
        now=1_800_000_000, source_media={
            "buy_url": "https://u.jd.com/abc123",
            "buy_steps": ["先领券", "下单1件"],
        },
    )
    snap.update(overrides)
    return snap


class BroadcastConfigTests(unittest.TestCase):
    def test_parse_broadcast_chat_ids_negative_dedupe_and_warn(self):
        self.assertEqual(Settings().tg_broadcast_chat_ids, ())
        with self.assertLogs("deal_monitor.config", level="WARNING") as cm:
            parsed = parse_broadcast_chat_ids(
                "-1001234567890, -1009876543210, -1001234567890, bad, 0, , 12345"
            )
        self.assertEqual(parsed, (-1001234567890, -1009876543210, 12345))
        joined = "\n".join(cm.output)
        self.assertIn("TG_BROADCAST_CHAT_IDS", joined)
        self.assertIn("bad", joined)
        self.assertIn("0", joined)

    def test_load_settings_default_and_env_and_compose_env_exposure(self):
        with mock.patch.dict(os.environ, {}, clear=False):
            os.environ.pop("TG_BROADCAST_CHAT_IDS", None)
            self.assertEqual(load_settings(seed_dotenv=False).tg_broadcast_chat_ids, ())
        with mock.patch.dict(os.environ, {
            "TG_BROADCAST_CHAT_IDS": "-1001234567890, -100222",
        }, clear=False):
            s = load_settings(seed_dotenv=False)
            self.assertEqual(s.tg_broadcast_chat_ids, (-1001234567890, -100222))
        compose_path = REPO_ROOT / "docker-compose.yml"
        if compose_path.is_file():
            data = yaml.safe_load(compose_path.read_text(encoding="utf-8"))
            core = data["services"]["deal-monitor"]
            self.assertIn("TG_BROADCAST_CHAT_IDS", core["environment"])
            self.assertNotIn("TG_BROADCAST_CHAT_IDS", data["services"]["xianbao-pusher"]["environment"])
        env_example = REPO_ROOT / ".env.example"
        if env_example.is_file():
            self.assertIn("TG_BROADCAST_CHAT_IDS=", env_example.read_text(encoding="utf-8"))
        self.assertEqual(
            BROADCAST_PRODUCT_KINDS,
            frozenset({"hot", "normal", "price_drop", "spec_warning"}),
        )
        self.assertNotIn("price_reference", BROADCAST_PRODUCT_KINDS)


class BroadcastCardSanitizationTests(unittest.TestCase):
    def test_broadcast_caption_strips_personal_compare_and_private_low_tag(self):
        tmp = _tempdir(self)
        db = str(tmp / "b.db")
        init_db(db)
        snap = _snapshot_with_personal(db)
        private_caption = render_card_caption(snap, how_open=True, broadcast=False)
        self.assertIn("上次实买", private_caption)
        self.assertIn("破个人实买史低", private_caption)
        broadcast_caption = render_card_caption(snap, how_open=True, broadcast=True)
        visible = _plain(broadcast_caption)
        self.assertIn("🟢 常规好价｜示例牌 猪肉水饺", visible)
        self.assertIn("怎么买", visible)
        self.assertNotIn("上次实买", visible)
        self.assertNotIn("个人实买", visible)
        self.assertNotIn("破个人实买史低", visible)
        self.assertNotIn("少花 ¥2.20", visible)
        self.assertNotIn("上次实买", render_card_plain(snap, how_open=True, broadcast=True))

    def test_broadcast_keyboard_has_only_row1_no_callbacks(self):
        tmp = _tempdir(self)
        db = str(tmp / "btns.db")
        init_db(db)
        snap = _snapshot_with_personal(db)
        private_mk = build_reply_markup(snap, is_photo=True)
        self.assertEqual(len(private_mk["inline_keyboard"]), 2)
        bcast_mk = build_reply_markup(snap, is_photo=True, broadcast=True)
        rows = bcast_mk["inline_keyboard"]
        self.assertEqual(len(rows), 1)
        self.assertEqual([b["text"] for b in rows[0]], ["直达购买 ↗", "看原文 ↗"])
        self.assertEqual(rows[0][0]["style"], "primary")
        self.assertNotIn("callback_data", json.dumps(bcast_mk, ensure_ascii=False))
        # Without buy_url: row1 is the single source button; still no ledger callback row.
        snap["buy_url"] = None
        mk2 = build_reply_markup(snap, broadcast=True)
        self.assertEqual(len(mk2["inline_keyboard"]), 1)
        self.assertEqual(len(mk2["inline_keyboard"][0]), 1)
        self.assertEqual(mk2["inline_keyboard"][0][0]["text"], "去线报看原文 ↗")
        self.assertNotIn("callback_data", json.dumps(mk2, ensure_ascii=False))
        # Spec warning broadcast snapshot also only exposes row1.
        snap_spec = dict(snap)
        snap_spec["card_kind"] = "spec_warning"
        snap_spec["tier"] = "spec"
        mk_spec = build_reply_markup(snap_spec, broadcast=True)
        self.assertEqual(len(mk_spec["inline_keyboard"]), 1)
        self.assertNotIn("callback_data", json.dumps(mk_spec, ensure_ascii=False))


class _FakeDeepSeek:
    def __init__(self, analysis: LLMAnalysis) -> None:
        self.model = "deepseek-chat"
        self.analysis = analysis
        self.calls: list = []

    async def analyze(self, deal, *, quota_check=None):
        self.calls.append(deal)
        if quota_check is not None:
            allowed, used, cap, first = quota_check()
            if not allowed:
                from app.llm_parser import LLMCapExceeded
                raise LLMCapExceeded(used, cap, first)
        return self.analysis


class BroadcastQueueTests(unittest.IsolatedAsyncioTestCase):
    def _settings(self, tmp: Path, **overrides) -> Settings:
        data = dict(
            dry_run=False,
            webhook_token="valid-test-token",
            tg_bot_token="test-bot-token",
            tg_allowed_chat_id=42,
            tg_proxy="",
            tg_broadcast_chat_ids=(-1001234567890, -1009876543210),
            deepseek_api_key="test-key",
            deepseek_model="deepseek-chat",
            daily_llm_cap=10,
            db_path=str(tmp / "deal.db"),
            log_dir=str(tmp / "logs"),
            rules_path=str(RULES_EXAMPLE),
            enable_photo_cards=False,
            enable_monthly_report=False,
        )
        data.update(overrides)
        return Settings(**data)

    def _pending_event(self, db: str, *, history_low: str = "历史新低") -> int:
        from app.adapters.xianbao import parse_xianbao_payload

        payload = {
            "title": "示例牌 猪肉水饺 500g 9.8元",
            "summary": "好价",
            "price_raw": "9.8",
            "category_raw": "好单线报-食品",
            "url": "https://new.xianbao.fun/haodan/900000001.html",
            "history_low": history_low,
            "source": "xianbao_haodan",
        }
        raw = json.dumps(payload, ensure_ascii=False)
        deal = parse_xianbao_payload(payload, raw_text=raw)
        return insert_event(
            db, deal=deal, decision=DECISION_PENDING, reason="pending_llm;prefilter:none",
            now=int(time.time()), processing_status="pending",
        )

    async def _run(self, name: str, analysis: LLMAnalysis, **settings_overrides):
        tmp = _tempdir(self)
        settings = self._settings(tmp, **settings_overrides)
        init_db(settings.db_path)
        event_id = self._pending_event(settings.db_path)
        fake = _FakeDeepSeek(analysis)
        app = SimpleNamespace(state=SimpleNamespace(
            settings=settings, deepseek=fake, media_fetcher=None,
            xianbao_client=None, dispatcher=None, bot=None, xianbao_public=None,
        ))
        await _process_pending_event(app, event_id)
        return settings, event_id, fake

    async def test_product_card_creates_sanitized_broadcast_rows_in_shared_queue(self):
        analysis = _analysis(final_cash_price=9.8, brand_tier="head")
        settings, event_id, _fake = await self._run("normal", analysis)
        with closing(connect(settings.db_path)) as conn:
            rows = [dict(r) for r in conn.execute("SELECT * FROM notify_queue ORDER BY id").fetchall()]
        self.assertEqual(len(rows), 3)
        primary = rows[0]
        self.assertEqual(primary["chat_id"], 42)
        self.assertEqual(primary["kind"], "normal")
        self.assertEqual(primary["card_id"], str(event_id))
        self.assertIsNotNone(primary["dedup_key"])
        broadcasts = rows[1:]
        self.assertEqual([r["chat_id"] for r in broadcasts], [-1001234567890, -1009876543210])
        for b in broadcasts:
            self.assertEqual(b["kind"], "broadcast:normal")
            self.assertEqual(b["status"], "pending")
            self.assertEqual(b["card_id"], str(event_id))
            self.assertIsNone(b["dedup_key"])
            self.assertIsNone(b["unit_price"])
            self.assertEqual(b["expires_at"] - b["created_at"], 7200)
            self.assertNotIn("上次实买", b["html_text"])
            self.assertNotIn("个人实买", b["html_text"])
            markup = json.loads(b["reply_markup_json"])
            self.assertEqual(len(markup["inline_keyboard"]), 1)
            self.assertNotIn("callback_data", json.dumps(markup, ensure_ascii=False))
        self.assertEqual(alert_pending_count(settings.db_path), 1)  # only primary placeholder

    async def test_non_broadcast_kind_price_reference_never_enters_group_queue(self):
        analysis = _analysis(
            price_scope="per_item", buy_quantity=None, final_cash_price=9.9,
            unit_spec_value=500, unit_spec_unit="g", packs_per_item=1,
        )
        settings, _event_id, _fake = await self._run("partial", analysis)
        with closing(connect(settings.db_path)) as conn:
            rows = [dict(r) for r in conn.execute("SELECT * FROM notify_queue ORDER BY id").fetchall()]
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["chat_id"], 42)
        self.assertEqual(rows[0]["kind"], "price_reference")

    async def test_broadcast_failure_never_affects_private_delivery_or_cooldown(self):
        tmp = _tempdir(self)
        db = str(tmp / "fail.db")
        init_db(db)
        now = 1_800_000_000
        snap = _snapshot_with_personal(db)
        snap["detail_image_url"] = None
        snap["main_image_url"] = None
        notification = {
            "chat_id": 42,
            "html_text": "private",
            "reply_markup_json": json.dumps(build_reply_markup(snap)),
            "kind": "normal",
            "dedup_key": "deal:test-break",
            "unit_price": 1.23,
            "ttl_seconds": 7200,
            "card_id": "35",
        }
        broadcast = [{
            "chat_id": -1001234567890,
            "html_text": render_card_plain(snap, broadcast=True),
            "reply_markup_json": json.dumps(build_reply_markup(snap, broadcast=True)),
            "kind": "broadcast:normal",
            "ttl_seconds": 7200,
        }]
        res = commit_event_outcome(
            db, event_id=35, decision="analyzed", reason="push", now=now,
            notification=notification, broadcast_notifications=broadcast, card_snapshot=snap,
        )
        self.assertEqual(res["broadcast_queue_count"], 1)

        class Sender:
            def __init__(self) -> None:
                self.calls: list[dict] = []

            async def send_message_result(self, text, **kwargs):
                self.calls.append({"text": text, **kwargs})
                if int(kwargs.get("chat_id") or 0) == -1001234567890:
                    return False, None
                return True, 901

        class Heartbeat:
            def __init__(self) -> None:
                self.notes: list[int] = []

            def note_product_delivered(self, ts):
                self.notes.append(ts)

        sender = Sender()
        heartbeat = Heartbeat()
        service = CardDeliveryService(db, sender, media_fetcher=None, enable_photo_cards=False)
        dispatcher = NotificationDispatcher(db, sender, card_delivery=service, heartbeat=heartbeat)
        actions = await dispatcher.process_due(now=now)
        with closing(connect(db)) as conn:
            rows = [dict(r) for r in conn.execute("SELECT * FROM notify_queue ORDER BY id").fetchall()]
            dedup = {
                r["dedup_key"]: dict(r)
                for r in conn.execute("SELECT * FROM alert_dedup WHERE dedup_key IS NOT NULL").fetchall()
            }
            snapshot_row = dict(conn.execute("SELECT * FROM card_snapshots WHERE card_id='35'").fetchone())
        self.assertEqual(rows[0]["status"], "sent")
        self.assertEqual(rows[1]["status"], "pending")
        self.assertEqual(rows[1]["retry_count"], 1)
        self.assertIn("deal:test-break", dedup)
        self.assertAlmostEqual(float(dedup["deal:test-break"]["last_unit_price"]), 1.23)
        self.assertEqual(len(dedup), 1)  # broadcast never writes a cooldown key
        self.assertEqual(snapshot_row["message_id"], 901)
        self.assertEqual(snapshot_row["chat_id"], 42)
        self.assertEqual(heartbeat.notes, [now])
        self.assertTrue(any(a.startswith("sent:") for a in actions))
        self.assertTrue(any(a.startswith("retry:") for a in actions))

    async def test_broadcast_reuses_cached_file_id_without_downloading_or_mutating_private_state(self):
        tmp = _tempdir(self)
        db = str(tmp / "photo.db")
        init_db(db)
        snap = _snapshot_with_personal(db)
        snap["source_url"] = "https://www.smzdm.com/p/900000001/"
        snap["post_id"] = "900000001"
        snap["detail_image_url"] = "https://y.zdmimg.com/sample/detail.jpg_e600.jpg"
        snap["main_image_url"] = "https://y.zdmimg.com/sample/cover.jpg_a640.jpg"
        with closing(connect(db)) as conn:
            from app.db import _insert_card_snapshot_tx
            _insert_card_snapshot_tx(conn, snap)
        save_media_cache(
            db, source="smzdm", post_id="900000001", media_role="price",
            source_url=snap["detail_image_url"], telegram_file_id="cached_price_id", now=1_800_000_000,
        )

        class Sender:
            def __init__(self) -> None:
                self.photo_calls: list[dict] = []

            async def send_photo_card(self, caption, **kwargs):
                self.photo_calls.append({"caption": caption, **kwargs})
                return {"status": "ok", "message_id": 777, "file_id": "cached_price_id"}

        class Fetcher:
            def __init__(self) -> None:
                self.calls: list[str] = []

            def get_cached_image(self, url):
                self.calls.append("get:" + str(url))
                return None

            async def download_image(self, url, **kwargs):
                self.calls.append("download:" + str(url))
                raise AssertionError("broadcast must not download images when file_id is cached")

        sender = Sender()
        fetcher = Fetcher()
        service = CardDeliveryService(db, sender, media_fetcher=fetcher, enable_photo_cards=True)
        item = {
            "id": 9,
            "chat_id": -1001234567890,
            "card_id": "35",
            "kind": "broadcast:normal",
            "html_text": "fallback",
            "reply_markup_json": None,
        }
        ok = await service.deliver(item)
        self.assertTrue(ok)
        self.assertEqual(fetcher.calls, [])
        self.assertEqual(len(sender.photo_calls), 1)
        call = sender.photo_calls[0]
        self.assertEqual(call["chat_id"], -1001234567890)
        self.assertEqual(call["file_id"], "cached_price_id")
        self.assertIsNone(call["photo_bytes"])
        self.assertNotIn("上次实买", call["caption"])
        self.assertNotIn("个人实买", call["caption"])
        self.assertEqual(len(call["reply_markup"]["inline_keyboard"]), 1)
        self.assertNotIn("callback_data", json.dumps(call["reply_markup"], ensure_ascii=False))
        after = get_card_snapshot(db, "35")
        self.assertEqual(after["chat_id"], 42)
        self.assertIsNone(after["message_id"])

    async def test_queue_commit_skips_broadcast_when_primary_cooldown_suppressed(self):
        tmp = _tempdir(self)
        db = str(tmp / "cool.db")
        init_db(db)
        now = 1_800_000_000
        snap = _snapshot_with_personal(db)
        record_deal_alert(db, "deal:cool", 5.0, now - 60)
        notification = {
            "chat_id": 42, "html_text": "x", "reply_markup_json": None, "kind": "normal",
            "dedup_key": "deal:cool", "unit_price": 4.9, "card_id": "35",
        }
        broadcast = [{
            "chat_id": -1001234567890, "html_text": "b", "reply_markup_json": None,
            "kind": "broadcast:normal",
        }]
        res = commit_event_outcome(
            db, event_id=35, decision="analyzed", reason="push", now=now,
            notification=notification, broadcast_notifications=broadcast, card_snapshot=snap,
        )
        self.assertEqual(res["queue_status"], "cooldown")
        self.assertEqual(res["broadcast_queue_count"], 0)
        with closing(connect(db)) as conn:
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM notify_queue").fetchone()[0], 0)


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


class GroupChatIdTests(unittest.IsolatedAsyncioTestCase):
    async def test_owner_chatid_in_group_sends_private_dm_only(self):
        tmp = _tempdir(self)
        db = str(tmp / "tg.db")
        init_db(db)
        tg = _RecordTelegram(db)
        try:
            await tg.bot._handle_update({
                "message": {
                    "chat": {"id": -1001234567890, "type": "supergroup", "title": "测试好价群"},
                    "from": {"id": 42},
                    "text": "/chatid",
                }
            })
            self.assertEqual(len(tg.calls), 1)
            call = tg.calls[0]
            self.assertEqual(call["method"], "sendMessage")
            self.assertEqual(call["json"]["chat_id"], 42)
            text = call["json"]["text"]
            self.assertIn("测试好价群", text)
            self.assertIn("-1001234567890", text)
            self.assertIn("TG_BROADCAST_CHAT_IDS", text)
            self.assertIn(".env", text)

            tg.calls.clear()
            await tg.bot._handle_update({
                "message": {
                    "chat": {"id": -1009999999999, "type": "group", "title": "另一群"},
                    "from": {"id": 42},
                    "text": "/chatid@my_deal_bot",
                }
            })
            self.assertEqual(len(tg.calls), 1)
            self.assertEqual(tg.calls[0]["json"]["chat_id"], 42)
            self.assertIn("另一群", tg.calls[0]["json"]["text"])
            self.assertIn("-1009999999999", tg.calls[0]["json"]["text"])
        finally:
            await tg.close()

    async def test_other_users_and_other_group_messages_and_callbacks_are_silent(self):
        tmp = _tempdir(self)
        db = str(tmp / "tg2.db")
        init_db(db)
        tg = _RecordTelegram(db)
        try:
            cases = [
                {
                    "message": {
                        "chat": {"id": -1001234567890, "type": "supergroup", "title": "群"},
                        "from": {"id": 99},
                        "text": "/chatid",
                    }
                },
                {
                    "message": {
                        "chat": {"id": -1001234567890, "type": "supergroup", "title": "群"},
                        "from": {"id": 42},
                        "text": "ping",
                    }
                },
                {
                    "message": {
                        "chat": {"id": -1001234567890, "type": "supergroup", "title": "群"},
                        "from": {"id": 42},
                        "text": "帮助",
                    }
                },
                {
                    "callback_query": {
                        "id": "cq1",
                        "from": {"id": 42},
                        "message": {"chat": {"id": -1001234567890, "type": "supergroup"}, "message_id": 5},
                        "data": "buy:35",
                    }
                },
                {
                    "callback_query": {
                        "id": "cq2",
                        "from": {"id": 99},
                        "message": {"chat": {"id": -1001234567890, "type": "supergroup"}, "message_id": 5},
                        "data": "buy:35",
                    }
                },
            ]
            for update in cases:
                await tg.bot._handle_update(update)
            self.assertEqual(tg.calls, [])
            # Owner's normal private chat is still fully functional.
            await tg.bot._handle_update({
                "message": {
                    "chat": {"id": 42, "type": "private"},
                    "from": {"id": 42},
                    "text": "ping",
                }
            })
            self.assertEqual(len(tg.calls), 1)
            self.assertEqual(tg.calls[0]["json"]["chat_id"], 42)
            self.assertIn("pong", tg.calls[0]["json"]["text"])
        finally:
            await tg.close()


if __name__ == "__main__":
    unittest.main()
