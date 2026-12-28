"""v1.1.7 regression tests: watch privacy/state/correctness, shared Telegram errors,
single-transaction event persistence, snapshot reference fields and series isolation."""
from __future__ import annotations

import asyncio
import json
import shutil
import sqlite3
import tempfile
import unittest
from contextlib import closing
from pathlib import Path

from app import cards, db, notifications, pipeline, prefilter
from app.benchmark import (
    BenchmarkSnapshot,
    append_price_history_quote,
    beijing_day_bounds,
    build_benchmark_snapshot,
    classify_alert,
    query_cohort_local_stats,
)
from app.config import DEFAULT_RULES_EXAMPLE, Settings, load_rules
from app.db import (
    DECISION_ANALYZED,
    DECISION_PENDING,
    commit_event_outcome,
    connect,
    get_card_snapshot,
    init_db,
    insert_event,
    reset_processing_events,
)
from app.llm_parser import LLMAnalysis
from app.models import RawDeal
from app.notifications import NotificationDispatcher, classify_telegram_response
from app.telegram_bot import SendResult
from app.watches import (
    add_watch,
    build_watch_alert_html,
    build_watch_broadcast_html,
    complete_watch_baseline,
    delete_watch,
    enqueue_watch_alert,
    get_watch,
    handle_webhook_watch_alerts,
    parse_watch_args,
    patrol_watches_once,
    watch_item_identity,
    watch_item_price_ok,
)

T0 = 1_800_000_000
OWNER = 42
GROUP = -1001234567890
RULES = load_rules(DEFAULT_RULES_EXAMPLE)


def _tempdir(testcase: unittest.TestCase) -> Path:
    path = Path(tempfile.mkdtemp(prefix="deal-monitor-p40-"))
    testcase.addCleanup(lambda: shutil.rmtree(path, True))
    return path


def _rows(db_path: str, sql: str, params: tuple = ()) -> list[dict]:
    with closing(connect(db_path)) as conn:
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


def _analysis(**overrides) -> LLMAnalysis:
    return LLMAnalysis.model_validate(_analysis_data(**overrides))


def _deal(**overrides) -> RawDeal:
    data = {
        "source": "xianbao_haodan",
        "title": "三全 猪肉水饺 500g 9.8元",
        "summary": "下单1件实付9.8元",
        "price_raw": "9.8",
        "url": "https://www.smzdm.com/p/900000701/",
    }
    data.update(overrides)
    return RawDeal(**data)


class FakePublic:
    def __init__(self) -> None:
        self.search_items: list[dict] = []
        self.error: Exception | None = None
        self.invalid: set[str] = set()
        self.invalid_calls: list[list[str]] = []
        self.last_search_skipped = False
        self.searches: list[str] = []

    async def search(self, keyword: str, limit: int = 10, *, background: bool = False):
        self.searches.append(keyword)
        if self.error is not None:
            raise self.error
        return list(self.search_items)[:limit]

    async def invalid_ids(self, ids, background: bool = False):
        self.invalid_calls.append([str(x) for x in ids])
        return {str(x) for x in ids if str(x) in self.invalid}


class FakeSender:
    def __init__(self, results: dict[int, object] | None = None) -> None:
        self.results = results or {}
        self.sent: list[dict] = []
        self.photos: list[dict] = []
        self.last_message_id = 1

    async def send_message_result(self, text: str, **kwargs):
        self.sent.append({"text": text, **kwargs})
        chat_id = int(kwargs.get("chat_id") or 0)
        if chat_id in self.results:
            result = self.results[chat_id]
            return result() if callable(result) else result
        return {"ok": True, "status": "ok", "message_id": 900}

    async def send_message(self, text: str, **kwargs):
        self.sent.append({"text": text, **kwargs})
        return True

    async def send_photo_card(self, caption: str, **kwargs):
        self.photos.append({"caption": caption, **kwargs})
        return {"ok": True, "status": "ok", "message_id": 901}


class WatchPrivacyAndQueueTests(unittest.IsolatedAsyncioTestCase):
    def test_schema_and_default_switch(self):
        db_path = str(_tempdir(self) / "schema.db")
        init_db(db_path)
        notify_cols = [r["name"] for r in _rows(db_path, "PRAGMA table_info(notify_queue)")]
        for col in ("watch_id", "watch_version", "source", "source_article_id"):
            self.assertIn(col, notify_cols)
        watch_cols = [r["name"] for r in _rows(db_path, "PRAGMA table_info(custom_watches)")]
        for col in ("version", "baseline_status", "last_polled_at"):
            self.assertIn(col, watch_cols)
        self.assertFalse(Settings().watch_broadcast_enabled)

    async def test_group_public_body_has_no_private_fields(self):
        db_path = str(_tempdir(self) / "public.db")
        init_db(db_path)
        watch = add_watch(db_path, "咖啡豆", 5000, T0)["watch"]
        item = {
            "title": "咖啡豆 250g 39.9元",
            "url": "https://new.xianbao.fun/haodan/900000711.html",
            "price": 39.9,
            "summary": "直达 https://u.jd.com/abc",
            "source_label": "好单线报",
        }
        result = enqueue_watch_alert(
            db_path, watch, item, owner_chat_id=OWNER, broadcast_chat_ids=(GROUP,), now=T0,
            seen_identity=watch_item_identity(item),
        )
        self.assertEqual(result["enqueued"], 2)
        rows = _rows(db_path, "SELECT * FROM notify_queue ORDER BY id")
        private_row, group_row = rows
        self.assertEqual(private_row["kind"], "watch_alert")
        self.assertEqual(group_row["kind"], "broadcast:watch_alert")
        self.assertIn("关注提醒｜咖啡豆", private_row["html_text"])
        self.assertIn("上限价：¥50.00", private_row["html_text"])
        for marker in ("关注提醒｜咖啡豆", "上限价", "50.00", "取消关注", "uw:"):
            self.assertNotIn(marker, group_row["html_text"])
        self.assertIn("咖啡豆 250g 39.9元", group_row["html_text"])
        self.assertIn("¥39.90", group_row["html_text"])
        markup = json.loads(group_row["reply_markup_json"])
        self.assertEqual(len(markup["inline_keyboard"]), 1)
        self.assertNotIn("callback_data", json.dumps(markup, ensure_ascii=False))
        self.assertEqual(group_row["watch_id"], watch["id"])
        self.assertEqual(group_row["watch_version"], 1)
        self.assertEqual(group_row["source_article_id"], "900000711")
        self.assertEqual(private_row["source_article_id"], "900000711")
        # Same public body helper works standalone.
        self.assertNotIn("上限价", build_watch_broadcast_html(item, now=T0))

    async def test_delete_watch_cancels_pending_rows_and_dispatcher_not_send(self):
        db_path = str(_tempdir(self) / "cancel.db")
        init_db(db_path)
        watch = add_watch(db_path, "咖啡豆", 5000, T0)["watch"]
        enqueue_watch_alert(
            db_path, watch, {"title": "咖啡豆 250g 39.9元", "price": 39.9,
                             "url": "https://new.xianbao.fun/haodan/900000712.html"},
            owner_chat_id=OWNER, broadcast_chat_ids=(GROUP,), now=T0,
        )
        delete_watch(db_path, watch_id=watch["id"])
        rows = _rows(db_path, "SELECT status, last_error FROM notify_queue ORDER BY id")
        self.assertEqual([r["status"] for r in rows], ["cancelled", "cancelled"])
        self.assertTrue(all(r["last_error"] == "watch_removed" for r in rows))
        sender = FakeSender()
        dispatcher = NotificationDispatcher(
            db_path, sender=sender, broadcast_chat_ids=(GROUP,), owner_chat_id=OWNER,
            xianbao_public=FakePublic(),
        )
        await dispatcher.process_due(now=T0)
        self.assertEqual(sender.sent, [])
        self.assertEqual(sender.photos, [])

    async def test_runtime_limit_and_version_recheck_at_enqueue_and_send(self):
        db_path = str(_tempdir(self) / "limit.db")
        init_db(db_path)
        watch = add_watch(db_path, "咖啡豆", 5000, T0)["watch"]
        updated = add_watch(db_path, "咖啡豆", 1000, T0 + 1)["watch"]
        self.assertEqual(updated["version"], 2)
        res = enqueue_watch_alert(
            db_path, updated, {"title": "咖啡豆 39元", "price": 39,
                               "url": "https://new.xianbao.fun/haodan/900000713.html"},
            owner_chat_id=OWNER, now=T0 + 2,
        )
        self.assertEqual(res["enqueued"], 0)
        self.assertEqual(res["skipped"], "over_max_price")

        # Enqueued under old version/limit, then watch changed before actual send -> cancelled.
        db2 = str(_tempdir(self) / "limit2.db")
        init_db(db2)
        w = add_watch(db2, "咖啡豆", 5000, T0)["watch"]
        enqueue_watch_alert(
            db2, w, {"title": "咖啡豆 39元", "price": 39,
                     "url": "https://new.xianbao.fun/haodan/900000714.html"},
            owner_chat_id=OWNER, broadcast_chat_ids=(GROUP,), now=T0,
        )
        add_watch(db2, "咖啡豆", 1000, T0 + 1)
        sender = FakeSender()
        dispatcher = NotificationDispatcher(
            db2, sender=sender, broadcast_chat_ids=(GROUP,), owner_chat_id=OWNER,
            xianbao_public=FakePublic(),
        )
        await dispatcher.process_due(now=T0 + 2)
        self.assertEqual(sender.sent, [])
        rows = _rows(db2, "SELECT status, last_error FROM notify_queue ORDER BY id")
        self.assertEqual([r["status"] for r in rows], ["cancelled", "cancelled"])
        self.assertEqual(rows[0]["last_error"], "watch_changed")

    async def test_watch_broadcast_disabled_cancels_pending_group_row(self):
        db_path = str(_tempdir(self) / "gb.db")
        init_db(db_path)
        watch = add_watch(db_path, "咖啡豆", 5000, T0)["watch"]
        enqueue_watch_alert(
            db_path, watch, {"title": "咖啡豆 39元", "price": 39,
                             "url": "https://new.xianbao.fun/haodan/900000715.html"},
            owner_chat_id=OWNER, broadcast_chat_ids=(GROUP,), now=T0,
        )
        sender = FakeSender()
        dispatcher = NotificationDispatcher(
            db_path, sender=sender, broadcast_chat_ids=(GROUP,), owner_chat_id=OWNER,
            xianbao_public=FakePublic(), watch_broadcast_enabled=False,
        )
        await dispatcher.process_due(now=T0)
        self.assertEqual([(int(x["chat_id"]), x["text"]) for x in sender.sent][0][0], OWNER)
        rows = _rows(db_path, "SELECT kind, status, last_error FROM notify_queue ORDER BY id")
        self.assertEqual(rows[0]["status"], "sent")
        self.assertEqual(rows[1]["status"], "cancelled")
        self.assertEqual(rows[1]["last_error"], "watch_broadcast_disabled")

    async def test_send_time_watch_validation_and_consensus_elapsed_zero(self):
        db_path = str(_tempdir(self) / "consensus.db")
        init_db(db_path)
        watch = add_watch(db_path, "咖啡豆", 5000, T0)["watch"]
        pub = FakePublic()
        pub.invalid = {"900000716"}
        enqueue_watch_alert(
            db_path, watch, {"title": "咖啡豆 39元", "price": 39,
                             "url": "https://new.xianbao.fun/haodan/900000716.html"},
            owner_chat_id=OWNER, broadcast_chat_ids=(GROUP,), now=T0,
        )
        sender = FakeSender()
        dispatcher = NotificationDispatcher(
            db_path, sender=sender, broadcast_chat_ids=(GROUP,), owner_chat_id=OWNER,
            xianbao_public=pub,
        )
        await dispatcher.process_due(now=T0)
        self.assertEqual(sender.sent, [])
        self.assertTrue(pub.invalid_calls)
        rows = _rows(db_path, "SELECT status FROM notify_queue ORDER BY id")
        self.assertEqual([r["status"] for r in rows], ["expired_invalid", "expired_invalid"])


class BaselineAndPatrolTests(unittest.IsolatedAsyncioTestCase):
    async def test_baseline_state_machine_and_silent_patrol(self):
        db_path = str(_tempdir(self) / "base.db")
        init_db(db_path)
        pending = add_watch(db_path, "咖啡豆", 5000, T0, baseline_status="pending")["watch"]
        self.assertEqual(pending["baseline_status"], "pending")
        self.assertEqual(pending["version"], 1)
        pub = FakePublic()
        old_items = [
            {"id": 900000721 + i, "title": f"咖啡豆 旧帖{i} 39元",
             "url": f"https://new.xianbao.fun/haodan/{900000721 + i}.html", "price": 39}
            for i in range(3)
        ]
        pub.search_items = old_items
        res = await patrol_watches_once(
            db_path, pub, rules=RULES, dry_run=False, owner_chat_id=OWNER,
            broadcast_chat_ids=(GROUP,), min_word_interval=0, now=T0,
        )
        self.assertEqual(res["baseline_completed"], 1)
        self.assertEqual(res["queued"], 0)
        self.assertEqual(_rows(db_path, "SELECT * FROM notify_queue"), [])
        self.assertEqual(get_watch(db_path, pending["id"])["baseline_status"], "ready")
        self.assertEqual(len(_rows(db_path, "SELECT * FROM watch_seen")), 3)

        # Pending watch blocks webhook channel too; after ready a new post queues.
        pending2 = add_watch(db_path, "牛奶", 5000, T0, baseline_status="pending")["watch"]
        wres = handle_webhook_watch_alerts(
            db_path, title="牛奶 1L 9.9元", url="https://www.smzdm.com/p/900000730/",
            price_raw="9.9", rules=RULES, dry_run=False, owner_chat_id=OWNER,
            broadcast_chat_ids=(GROUP,), now=T0 + 1,
        )
        self.assertEqual(wres["queued"], 0)
        complete_watch_baseline(db_path, pending2["id"], [{"id": 1, "title": "牛奶 旧帖"}], T0 + 2)
        self.assertEqual(get_watch(db_path, pending2["id"])["baseline_status"], "ready")
        wres2 = handle_webhook_watch_alerts(
            db_path, title="牛奶 1L 9.9元", url="https://www.smzdm.com/p/900000730/",
            price_raw="9.9", rules=RULES, dry_run=False, owner_chat_id=OWNER,
            broadcast_chat_ids=(), now=T0 + 3,
        )
        self.assertEqual(wres2["queued"], 1)

        # Updating cap preserves baseline_status and increments version.
        upd = add_watch(db_path, "牛奶", 4000, T0 + 4)["watch"]
        self.assertEqual(upd["version"], 2)
        self.assertEqual(upd["baseline_status"], "ready")

    async def test_failed_and_skipped_baseline_never_flip_ready(self):
        db_path = str(_tempdir(self) / "failbase.db")
        init_db(db_path)
        w = add_watch(db_path, "咖啡豆", 5000, T0, baseline_status="pending")["watch"]
        pub = FakePublic()
        pub.error = TimeoutError()
        res = await patrol_watches_once(
            db_path, pub, rules=RULES, dry_run=False, owner_chat_id=OWNER,
            min_word_interval=0, now=T0,
        )
        self.assertEqual(res["queued"], 0)
        self.assertEqual(get_watch(db_path, w["id"])["baseline_status"], "pending")

        pub.error = None
        pub.last_search_skipped = True
        pub.search_items = [{"id": 1, "title": "咖啡豆 旧帖", "url": "https://new.xianbao.fun/haodan/1.html"}]
        res2 = await patrol_watches_once(
            db_path, pub, rules=RULES, dry_run=False, owner_chat_id=OWNER,
            min_word_interval=0, now=T0 + 60,
        )
        self.assertEqual(res2["searched"], 0)
        self.assertEqual(res2["queued"], 0)
        w2 = get_watch(db_path, w["id"])
        self.assertEqual(w2["baseline_status"], "pending")
        self.assertIsNone(w2["last_polled_at"])
        self.assertEqual(_rows(db_path, "SELECT * FROM notify_queue"), [])

    async def test_enqueue_recheck_then_retry_after_failure(self):
        db_path = str(_tempdir(self) / "retry.db")
        init_db(db_path)
        add_watch(db_path, "咖啡豆", 5000, T0)
        pub = FakePublic()
        pub.search_items = [{"id": 900000741, "title": "咖啡豆 39元", "price": 39,
                             "url": "https://www.xianbao.fun/haodan/900000741.html"}]
        # Simulate limit update during search: patrol must recheck at commit.
        orig_search = pub.search

        async def update_search(keyword, limit=10, *, background=False):
            add_watch(db_path, "咖啡豆", 1000, T0 + 1)
            return await orig_search(keyword, limit=limit, background=background)

        pub.search = update_search  # type: ignore[method-assign]
        await patrol_watches_once(
            db_path, pub, rules=RULES, dry_run=False, owner_chat_id=OWNER,
            min_word_interval=0, now=T0,
        )
        self.assertEqual(_rows(db_path, "SELECT * FROM notify_queue"), [])

    def test_watch_item_identity_and_source_article_id(self):
        x = {"id": 900000751, "url": "https://new.xianbao.fun/haodan/900000751.html?utm_source=x"}
        self.assertEqual(watch_item_identity(x), "xianbao:900000751")
        s = {"id": 900000751, "url": "https://www.smzdm.com/p/900000752/?from=singlemessage"}
        self.assertEqual(watch_item_identity(s), "smzdm:900000752")
        u1 = {"url": "https://shop.example.com/item?id=99&sku=ABC&utm_source=a&spm=x&from=y&share_id=z&ref=q"}
        u2 = {"url": "https://shop.example.com/item?sku=ABC&id=99"}
        self.assertEqual(watch_item_identity(u1), watch_item_identity(u2))
        u3 = {"url": "https://shop.example.com/item?id=99&sku=OTHER"}
        self.assertNotEqual(watch_item_identity(u1), watch_item_identity(u3))
        self.assertEqual(watch_item_identity({"id": 555}), "555")
        # URL takes priority over raw id.
        self.assertEqual(
            watch_item_identity({"id": 1, "url": "https://www.smzdm.com/p/900000752/"}),
            "smzdm:900000752",
        )

    def test_watch_price_extraction_and_args(self):
        self.assertEqual(watch_item_price_ok({"title": "领30元券 实付89元"}, 6000), (False, 8900))
        self.assertEqual(watch_item_price_ok({"title": "满200减50元 到手150元"}, 6000), (False, 15000))
        self.assertEqual(watch_item_price_ok({"title": "鸡块10块装 89元"}, 6000), (False, 8900))
        self.assertEqual(watch_item_price_ok({"title": "领30元券 实付89元", "price": 89}, 6000), (False, 8900))
        self.assertEqual(watch_item_price_ok({"title": "咖啡豆 250g 39.9元"}, 5000), (True, 3990))
        self.assertEqual(parse_watch_args(["咖啡豆", "-10"])[2], "invalid_price")
        self.assertEqual(parse_watch_args(["咖啡豆 0"])[2], "invalid_price")
        self.assertEqual(parse_watch_args(["！！！"])[2], "invalid_keyword")
        self.assertEqual(parse_watch_args(["咖啡豆", "50"]), ("咖啡豆", 5000, None))


class TelegramClassificationTests(unittest.IsolatedAsyncioTestCase):
    def test_shared_classifier_covers_objects_and_dicts(self):
        self.assertEqual(classify_telegram_response(SendResult(False, status_code=403, description="Forbidden: bot was kicked"))["status"], "permanent")
        self.assertEqual(classify_telegram_response(SendResult(False, status_code=400, error_code=400, description="Bad Request: chat not found"))["status"], "permanent")
        mig = classify_telegram_response(SendResult(False, status_code=400, description="Bad Request: group chat was upgraded", migrate_to_chat_id=-100999))
        self.assertEqual((mig["status"], mig["migrate_to_chat_id"]), ("migrated", -100999))
        rl = classify_telegram_response(SendResult(False, status_code=429, description="Too Many Requests: retry after 300", retry_after=300))
        self.assertEqual((rl["status"], rl["retry_after"]), ("rate_limited", 300))
        self.assertEqual(classify_telegram_response({"status": "error"})["status"], "transient")
        self.assertEqual(classify_telegram_response((False, 1))["status"], "transient")
        self.assertEqual(classify_telegram_response(False)["status"], "transient")
        self.assertEqual(classify_telegram_response(cards.DeliveryResult(False, "permanent"))["status"], "permanent")
        self.assertEqual(classify_telegram_response(cards.DeliveryResult(False, "rate_limited", retry_after=77))["status"], "rate_limited")
        self.assertEqual(classify_telegram_response({"status": "ok", "ok": True, "message_id": 5})["status"], "ok")

    async def test_watch_no_card_errors_429_migration_and_consensus(self):
        async def run_case(result, expected_status, expected_next_delay=None):
            db_path = str(_tempdir(self) / "err.db")
            init_db(db_path)
            w = add_watch(db_path, "咖啡豆", 5000, T0)["watch"]
            enqueue_watch_alert(
                db_path, w, {"title": "咖啡豆 39元", "price": 39,
                             "url": "https://new.xianbao.fun/haodan/900000761.html"},
                owner_chat_id=OWNER, broadcast_chat_ids=(GROUP,), now=T0,
            )
            sender = FakeSender({OWNER: result})
            dispatcher = NotificationDispatcher(
                db_path, sender=sender, broadcast_chat_ids=(GROUP,), owner_chat_id=OWNER,
                xianbao_public=FakePublic(),
            )
            await dispatcher.process_due(now=T0)
            rows = _rows(db_path, "SELECT kind, status, next_retry_at FROM notify_queue ORDER BY id")
            priv = [r for r in rows if r["kind"] == "watch_alert"][0]
            self.assertEqual(priv["status"], expected_status)
            if expected_next_delay is not None:
                self.assertEqual(priv["next_retry_at"], T0 + expected_next_delay)
            return rows

        await run_case(
            SendResult(False, status_code=403, description="Forbidden: bot was blocked by the user"),
            "failed_permanent",
        )
        await run_case(
            {"ok": False, "error_code": 400, "description": "Bad Request: chat not found"},
            "failed_permanent",
        )
        await run_case(
            {"ok": False, "error_code": 400, "description": "Bad Request: group chat was upgraded to a supergroup chat",
             "migrate_to_chat_id": -100999},
            "migrated",
        )
        await run_case(
            SendResult(False, status_code=429, description="Too Many Requests: retry after 300", retry_after=300),
            "pending", 300,
        )


class AtomicPersistenceAndSnapshotTests(unittest.IsolatedAsyncioTestCase):
    async def test_persist_side_effect_replay_is_idempotent(self):
        db_path = str(_tempdir(self) / "replay.db")
        init_db(db_path)
        a = _analysis()
        d = _deal()
        eid = insert_event(db_path, deal=d, decision=DECISION_PENDING, reason="test", now=T0)
        out = await pipeline.evaluate_analysis(
            db_path=db_path, deal=d, analysis=a, now=T0, dry_run=False, chat_id=OWNER,
            persist=False, event_id=eid, cold_start_baselines=RULES.cold_start_baselines,
        )
        self.assertIn("ledger=deferred", out.reason)
        pipeline.persist_analysis_side_effects(
            db_path, deal=d, analysis=a, outcome=out, now=T0, event_id=eid, card_id=str(eid)
        )
        pipeline.persist_analysis_side_effects(
            db_path, deal=d, analysis=a, outcome=out, now=T0 + 1, event_id=eid, card_id=str(eid)
        )
        self.assertEqual(len(_rows(db_path, "SELECT id FROM price_history")), 1)
        self.assertEqual(len(_rows(db_path, "SELECT id FROM price_memory_observations")), 1)
        ph = _rows(db_path, "SELECT event_id FROM price_history")[0]
        self.assertEqual(ph["event_id"], eid)

    async def test_commit_event_outcome_rolls_back_on_ledger_failure_then_recovers(self):
        db_path = str(_tempdir(self) / "atomic.db")
        init_db(db_path)
        a = _analysis(final_cash_price=8.0, evidence_quotes=["8元"])
        d = _deal(title="三全 猪肉水饺 500g 8元", summary="实付8元", price_raw="8")
        eid = insert_event(db_path, deal=d, decision=DECISION_PENDING, reason="test", now=T0)
        out = await pipeline.evaluate_analysis(
            db_path=db_path, deal=d, analysis=a, now=T0, dry_run=False, chat_id=OWNER,
            persist=False, event_id=eid, cold_start_baselines=RULES.cold_start_baselines,
        )
        self.assertIsNotNone(out.notification)
        snap = dict(out.notification.snapshot_data, card_id=str(eid), event_id=eid)
        side = {"deal": d, "analysis": a, "outcome": out, "now": T0, "event_id": eid, "card_id": str(eid)}
        original = pipeline.append_price_history_quote

        def boom(*args, **kwargs):
            raise sqlite3.OperationalError("mock quote failure")

        pipeline.append_price_history_quote = boom  # type: ignore[assignment]
        try:
            with self.assertRaises(sqlite3.OperationalError):
                commit_event_outcome(
                    db_path, event_id=eid, decision=DECISION_ANALYZED, reason=out.reason,
                    now=T0, card_snapshot=snap, notification={
                        "chat_id": OWNER, "html_text": out.notification.html_text,
                        "kind": out.notification.kind, "card_id": str(eid),
                    }, persist_side_effects=side,
                )
        finally:
            pipeline.append_price_history_quote = original  # type: ignore[assignment]
        self.assertEqual(len(_rows(db_path, "SELECT id FROM price_history")), 0)
        self.assertEqual(len(_rows(db_path, "SELECT id FROM price_memory_observations")), 0)
        self.assertEqual(len(_rows(db_path, "SELECT card_id FROM card_snapshots")), 0)
        self.assertEqual(len(_rows(db_path, "SELECT id FROM notify_queue")), 0)
        row = db.get_event_row(db_path, eid)
        self.assertNotEqual(row["processing_status"], "done")

        # Recovery reset + replay commits everything exactly once with ledger=appended.
        reset_processing_events(db_path)
        from app.db import claim_pending_event
        self.assertIsNotNone(claim_pending_event(db_path, eid))
        res = commit_event_outcome(
            db_path, event_id=eid, decision=DECISION_ANALYZED, reason=out.reason,
            now=T0 + 1, card_snapshot=snap, notification={
                "chat_id": OWNER, "html_text": out.notification.html_text,
                "kind": out.notification.kind, "card_id": str(eid),
            }, persist_side_effects=side,
        )
        self.assertIn("ledger=appended", res["reason"])
        self.assertEqual(len(_rows(db_path, "SELECT id FROM price_history")), 1)
        self.assertEqual(len(_rows(db_path, "SELECT id FROM price_memory_observations")), 1)
        self.assertEqual(len(_rows(db_path, "SELECT card_id FROM card_snapshots")), 1)
        self.assertEqual(db.get_event_row(db_path, eid)["processing_status"], "done")
        saved = get_card_snapshot(db_path, str(eid))
        self.assertEqual(saved["price_history_id"], _rows(db_path, "SELECT id FROM price_history")[0]["id"])

    async def test_snapshot_fields_roundtrip_photo_text_private_group_delivery(self):
        db_path = str(_tempdir(self) / "snapshot.db")
        init_db(db_path)
        # 1) Cold baseline + size-missing warning (tissue paper) -> photo delivery with cached file_id.
        tissue_analysis = _analysis(
            category="纸品-抽纸常规3层", brand="洁柔", series_or_product="抽纸",
            brand_tier="head", final_cash_price=20.95, unit_spec_value=120,
            unit_spec_unit="抽", packs_per_item=18, buy_quantity=1,
            tissue_layers=3, tissue_size=None, evidence_quotes=["20.95元"],
        )
        tissue_deal = _deal(
            title="洁柔 抽纸 3层120抽18包 20.95元", summary="下单1件实付20.95元",
            price_raw="20.95", url="https://www.smzdm.com/p/900000771/",
        )
        calc_t = pipeline.compute_price(tissue_analysis, title=tissue_deal.title, summary=tissue_deal.summary)
        bench_cold = BenchmarkSnapshot(0, 0, None, None, cold_start=True)
        cls_t = classify_alert(
            calc=calc_t, benchmark=bench_cold, analysis=tissue_analysis, history_low="",
            cold_start_baselines=RULES.cold_start_baselines,
        )
        self.assertEqual(cls_t.reasons, ["cold_start_baseline_missing_size"])
        snap_t = cards.build_card_snapshot_data(
            card_id="t1", event_id=1, chat_id=OWNER, deal=tissue_deal,
            analysis=tissue_analysis, calc=calc_t, benchmark=bench_cold,
            classification=cls_t, tier=cls_t.tier, now=T0,
            source_media={"post_id": "900000771", "detail_image_url": "https://y.zdmimg.com/price.jpg",
                          "main_image_url": "https://y.zdmimg.com/main.jpg"},
        )
        db.save_media_cache(db_path, source="smzdm", post_id="900000771", media_role="price",
                            source_url="https://y.zdmimg.com/price.jpg", telegram_file_id="FILE1", now=T0)
        db.commit_event_outcome(
            db_path, event_id=1, decision=DECISION_ANALYZED, reason="cold", now=T0,
            card_snapshot=snap_t,
            notification={"chat_id": OWNER, "html_text": cards.render_card_plain(snap_t),
                          "kind": "normal", "card_id": "t1"},
            broadcast_notifications=[{
                "chat_id": GROUP, "html_text": cards.render_card_plain(snap_t, broadcast=True),
                "kind": "broadcast:normal",
            }],
        )
        loaded_t = get_card_snapshot(db_path, "t1")
        for field in ("comparison_source", "cold_baseline_unit", "cohort_days",
                      "cohort_median_unit", "size_missing_warning"):
            self.assertEqual(loaded_t[field], snap_t[field], field)
        self.assertEqual(loaded_t["cold_baseline_unit"], 1.3)
        self.assertEqual(loaded_t["size_missing_warning"], 1)
        caption_t = cards.render_card_caption(loaded_t)
        self.assertIn("冷启动参考", caption_t)
        self.assertIn("原文未标抽纸尺寸", caption_t)

        # 2) Cohort reference snapshot (dumplings) -> text fallback delivery.
        eid2 = insert_event(db_path, deal=_deal(), decision=DECISION_PENDING, reason="test", now=T0)
        other = _analysis(brand="思念", final_cash_price=10.0, evidence_quotes=["10元"])
        other_deal = _deal(title="思念 猪肉水饺 500g 10元", summary="实付10元", price_raw="10")
        c_other = pipeline.compute_price(other, title=other_deal.title, summary=other_deal.summary)
        for i in (1, 2, 3):
            append_price_history_quote(
                db_path, calc=c_other, analysis=other, deal=other_deal, now=T0 - 86400 * i,
            )
        cur = _analysis(brand="三全", final_cash_price=8.0, evidence_quotes=["8元"])
        cur_deal = _deal(title="三全 猪肉水饺 500g 8元", summary="实付8元", price_raw="8")
        out2 = await pipeline.evaluate_analysis(
            db_path=db_path, deal=cur_deal, analysis=cur, now=T0, dry_run=False,
            chat_id=OWNER, persist=False, event_id=eid2,
            cold_start_baselines=RULES.cold_start_baselines,
        )
        self.assertIsNotNone(out2.notification)
        snap2 = dict(out2.notification.snapshot_data, card_id=str(eid2), event_id=eid2)
        self.assertEqual(
            (snap2["comparison_source"], snap2["cohort_days"], snap2["cohort_median_unit"]),
            ("local_cohort", 3, 10.0),
        )
        db.commit_event_outcome(
            db_path, event_id=eid2, decision=DECISION_ANALYZED, reason="cohort", now=T0,
            card_snapshot=snap2,
            notification={"chat_id": OWNER, "html_text": cards.render_card_plain(snap2),
                          "kind": "normal", "card_id": str(eid2)},
            broadcast_notifications=[{
                "chat_id": GROUP, "html_text": cards.render_card_plain(snap2, broadcast=True),
                "kind": "broadcast:normal",
            }],
        )
        loaded2 = get_card_snapshot(db_path, str(eid2))
        self.assertEqual(
            (loaded2["comparison_source"], loaded2["cohort_days"], loaded2["cohort_median_unit"]),
            ("local_cohort", 3, 10.0),
        )
        self.assertIn("同类参考", cards.render_card_caption(loaded2))
        self.assertIn("同类参考", cards.render_card_caption(dict(loaded2, chat_id=GROUP)))

        sender = FakeSender()
        delivery = cards.CardDeliveryService(db_path, sender, enable_photo_cards=True)
        dispatcher = NotificationDispatcher(
            db_path, sender=sender, card_delivery=delivery,
            broadcast_chat_ids=(GROUP,), owner_chat_id=OWNER, xianbao_public=FakePublic(),
        )
        await dispatcher.process_due(now=T0 + 5)
        # Tissue photo captions: private + group both keep cold baseline + size warning.
        photo_pairs = [(int(p["chat_id"]), p["caption"]) for p in sender.photos]
        self.assertEqual([c for c, _ in photo_pairs], [OWNER, GROUP])
        for _chat, caption in photo_pairs:
            self.assertIn("冷启动参考", caption)
            self.assertIn("原文未标抽纸尺寸", caption)
        # Dumpling text fallback: private + group both keep cohort reference.
        text_pairs = [(int(x["chat_id"]), x["text"]) for x in sender.sent]
        self.assertEqual(sorted(c for c, _ in text_pairs), sorted([OWNER, GROUP]))
        for _chat, text in text_pairs:
            self.assertIn("同类参考", text)


class PersonalCompareAndGateTests(unittest.TestCase):
    def test_personal_series_split_by_processed_state_and_unit(self):
        db_path = str(_tempdir(self) / "series.db")
        init_db(db_path)
        # Processed beef roll purchase vs original-cut quote.
        proc = _analysis(
            category="冻肉-牛肉卷肥牛牛腩", brand="恒都", series_or_product="肥牛卷",
            final_cash_price=36.0, unit_spec_value=1, unit_spec_unit="kg", evidence_quotes=["36元"],
        )
        proc_deal = _deal(title="恒都 调理肥牛卷 1kg 36元", summary="实付36元", price_raw="36")
        c_proc = pipeline.compute_price(proc, title=proc_deal.title, summary=proc_deal.summary)
        self.assertIn("调理拼接肉", c_proc.risk_flags)
        snap = cards.build_card_snapshot_data(
            card_id="p1", event_id=1, chat_id=OWNER, deal=proc_deal, analysis=proc, calc=c_proc,
            tier="normal", now=T0,
        )
        db.create_purchase_from_snapshot(db_path, snap, chat_id=OWNER, now=T0)
        orig = _analysis(
            category="冻肉-牛肉卷肥牛牛腩", brand="恒都", series_or_product="肥牛卷",
            final_cash_price=50.0, unit_spec_value=1, unit_spec_unit="kg", evidence_quotes=["50元"],
        )
        orig_deal = _deal(title="恒都 原切肥牛卷 1kg 50元", summary="实付50元", price_raw="50")
        c_orig = pipeline.compute_price(orig, title=orig_deal.title, summary=orig_deal.summary)
        self.assertIsNone(cards.build_personal_compare(db_path, orig, c_orig, now=T0 + 10, deal=orig_deal))

        # Yogurt sold by weight (元/斤) must not be referenced by volume (元/500ml).
        yg = _analysis(
            category="乳品-酸奶", brand="君乐宝", series_or_product="酸奶",
            final_cash_price=12.0, unit_spec_value=500, unit_spec_unit="g",
            packs_per_item=2, evidence_quotes=["12元"],
        )
        yg_deal = _deal(title="君乐宝 酸奶 500g×2 12元", summary="实付12元", price_raw="12")
        c_yg = pipeline.compute_price(yg, title=yg_deal.title, summary=yg_deal.summary)
        ysnap = cards.build_card_snapshot_data(
            card_id="y1", event_id=2, chat_id=OWNER, deal=yg_deal, analysis=yg, calc=c_yg,
            tier="normal", now=T0,
        )
        db.create_purchase_from_snapshot(db_path, ysnap, chat_id=OWNER, now=T0)
        yml = _analysis(
            category="乳品-酸奶", brand="君乐宝", series_or_product="酸奶",
            final_cash_price=11.0, unit_spec_value=500, unit_spec_unit="ml",
            packs_per_item=2, evidence_quotes=["11元"],
        )
        yml_deal = _deal(title="君乐宝 酸奶 500ml×2 11元", summary="实付11元", price_raw="11")
        c_yml = pipeline.compute_price(yml, title=yml_deal.title, summary=yml_deal.summary)
        self.assertIsNone(cards.build_personal_compare(db_path, yml, c_yml, now=T0 + 10, deal=yml_deal))

    def test_cheese_bread_exemption_keeps_cheese_stick_blocked(self):
        self.assertIsNone(
            prefilter.evaluate_gates(_deal(title="桃李奶酪面包 400g 12元", summary="实付12元", price_raw="12"), RULES)
        )
        self.assertIsNone(
            prefilter.evaluate_gates(_deal(title="盼盼奶酪吐司 400g 12元", summary="实付12元", price_raw="12"), RULES)
        )
        self.assertIsNotNone(
            prefilter.evaluate_gates(_deal(title="儿童奶酪棒 400g 12元", summary="实付12元", price_raw="12"), RULES)
        )


if __name__ == "__main__":
    unittest.main()
