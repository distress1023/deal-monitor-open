"""v1.1.19 formal SQLite lock-contention, confirmation and shutdown tests."""
from __future__ import annotations

import asyncio
import inspect
import json
import logging
import shutil
import sqlite3
import tempfile
import threading
import time
import unittest
from contextlib import closing
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

import httpx
from fastapi.testclient import TestClient

try:
    from tests import test_phase48 as fx
except Exception:  # unittest discover puts tests/ on sys.path
    import test_phase48 as fx  # type: ignore

from app import db, main, notifications as nt, wecom

HOSTED = "https://wework.qpic.cn/wwpic3az/demo/0"
STANDARD = "https://l.guangdiu.com/w/800/h/800/cover.jpg"


class LockWriter:
    """Real SQLite writer holding BEGIN IMMEDIATE in a disposable temp DB."""

    def __init__(self, path: str):
        self.path = path
        self.ready = threading.Event()
        self.release_event = threading.Event()
        self.thread: threading.Thread | None = None
        self.hold: float | None = None
        self.error: str | None = None
        self.started: float | None = None
        self.ended: float | None = None

    def _run(self) -> None:
        try:
            with closing(sqlite3.connect(self.path, timeout=1.0, isolation_level=None)) as c:
                c.execute("BEGIN IMMEDIATE")
                self.started = time.monotonic()
                self.ready.set()
                if self.hold is None:
                    self.release_event.wait(30.0)
                else:
                    time.sleep(self.hold)
                c.rollback()
                self.ended = time.monotonic()
        except BaseException as exc:  # pragma: no cover - diagnostic
            self.error = repr(exc)
            self.ready.set()

    async def start(self, hold: float | None = None) -> None:
        if self.thread is not None:
            raise AssertionError("writer already started")
        self.hold = hold
        self.thread = threading.Thread(target=self._run, name="test-db-writer", daemon=True)
        self.thread.start()
        ok = await asyncio.to_thread(self.ready.wait, 3.0)
        if not ok or self.error or self.started is None:
            raise RuntimeError(f"lock setup failed: {self.error}")
        if hold is not None:
            self.release_event.clear()

    async def finish(self) -> None:
        thread = self.thread
        if thread is None:
            return
        self.release_event.set()
        await asyncio.to_thread(thread.join, 5.0)
        if thread.is_alive() or self.error:
            raise AssertionError(f"writer did not finish cleanly: {self.error}")

    async def release(self) -> None:
        await self.finish()


class Captured(logging.Handler):
    def __init__(self):
        super().__init__()
        self.errors: list[str] = []
        self.warnings: list[str] = []

    def emit(self, record: logging.LogRecord) -> None:
        msg = record.getMessage()
        if record.exc_info or record.levelno >= logging.ERROR:
            self.errors.append(msg)
        elif record.levelno >= logging.WARNING:
            self.warnings.append(msg)


class Sender:
    def __init__(self):
        self.sent: list[str] = []
        self.on_send = None

    async def send_message_result(self, text, **kwargs):
        self.sent.append(str(text))
        if self.on_send is not None:
            result = self.on_send()
            if inspect.isawaitable(result):
                await result
        return {"ok": True, "status": "ok", "message_id": len(self.sent)}

    async def send_message(self, text, **kwargs):
        await self.send_message_result(text, **kwargs)
        return True


class SQLiteFormalBase(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.root = Path(tempfile.mkdtemp(prefix="dm50sql-"))
        self.addCleanup(lambda: shutil.rmtree(self.root, True))
        self.path = str(self.root / "queue.db")
        db.init_db(self.path)
        self.now = int(time.time())
        self.writer = LockWriter(self.path)
        self.addAsyncCleanup(self.writer.finish)
        self.log = Captured()
        nt.logger.addHandler(self.log)
        self.addCleanup(nt.logger.removeHandler, self.log)
        self.dispatchers: list[nt.NotificationDispatcher] = []
        self.clients: list[fx.WeComClient] = []
        self.sender = Sender()
        self.wecom_sends: list[dict] = []
        self.wecom_uploads: list[int] = []
        self.wecom_on_send = None

    async def asyncTearDown(self) -> None:
        for d in self.dispatchers:
            try:
                await d.aclose()
            except Exception:
                pass
        for c in self.clients:
            try:
                await c.aclose()
            except Exception:
                pass

    def seed_tg(
        self,
        *,
        db_path: str | None = None,
        now: int | None = None,
        expires_at: int | None = None,
        kind: str = "normal",
        dedup_key: str = "tg:normal:1",
        html: str = "tg",
        retry_count: int = 0,
        status: str = "pending",
        unit_price: float = 3.49,
        claimed_at: int | None = None,
        next_retry_at: int | None = None,
    ) -> int:
        t = int(self.now if now is None else now)
        path = self.path if db_path is None else db_path
        exp = t + 1800 if expires_at is None else int(expires_at)
        with closing(db.connect(path)) as c:
            cur = c.execute(
                "INSERT INTO notify_queue(chat_id, html_text, status, retry_count, "
                "next_retry_at, expires_at, created_at, kind, dedup_key, unit_price, claimed_at) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    42, html, status, int(retry_count), next_retry_at, exp, t - 10,
                    kind, dedup_key, unit_price, claimed_at,
                ),
            )
            c.commit()
            return int(cur.lastrowid)

    def seed_wecom(
        self,
        *,
        db_path: str | None = None,
        now: int | None = None,
        expires_at: int | None = None,
        status: str = "pending",
        event_id: int = 1,
        card_id: str = "1",
        retry_count: int = 0,
        version: int = 1,
    ) -> int:
        t = int(self.now if now is None else now)
        path = self.path if db_path is None else db_path
        raw = fx._cover_markup()
        meta = json.loads(raw)["wecom"]
        meta["picurl"] = HOSTED
        markup = json.dumps({"wecom": meta, "_cover_decided": 1}, ensure_ascii=False)
        return fx._insert_pending_wecom(
            path, markup=markup, now=t, expires_at=expires_at or (t + 3600),
            event_id=event_id, card_id=card_id, retry_count=retry_count,
            status=status, version=version,
        )

    def make_wecom_client(self):
        owner = self

        async def handler(req: httpx.Request) -> httpx.Response:
            if req.url.path.endswith("/gettoken"):
                return httpx.Response(
                    200, json={"errcode": 0, "access_token": "tok", "expires_in": 7200}
                )
            if req.url.path.endswith("/media/uploadimg"):
                owner.wecom_uploads.append(len(req.content))
                return httpx.Response(200, json={"errcode": 0, "url": HOSTED})
            if req.url.path.endswith("/message/send"):
                owner.wecom_sends.append(json.loads(req.content))
                if owner.wecom_on_send is not None:
                    result = owner.wecom_on_send()
                    if inspect.isawaitable(result):
                        await result
                return httpx.Response(200, json={"errcode": 0})
            return httpx.Response(404)

        client = fx.WeComClient(
            corp_id=fx.CORP, agent_id=fx.AGENT, secret=fx.SECRET, to_users=fx.USERS,
            transport=httpx.MockTransport(handler),
        )
        self.clients.append(client)
        return client

    def make_dispatcher(
        self,
        *,
        db_path: str | None = None,
        sender=None,
        wecom_client=None,
        wecom_settings=None,
        rules_getter=None,
        poll_interval: float = 0.1,
        cover_runtime=None,
    ):
        path = self.path if db_path is None else db_path
        settings = (
            wecom_settings
            if wecom_settings is not None
            else fx._settings(self.root, db_path=path)
        )
        disp = nt.NotificationDispatcher(
            path,
            sender if sender is not None else self.sender,
            poll_interval=poll_interval,
            wecom_client=wecom_client,
            wecom_settings=settings if wecom_client is not None else None,
            rules_getter=rules_getter if rules_getter is not None else (lambda: fx._cover_rules("off")),
            cover_runtime=cover_runtime,
        )
        self.dispatchers.append(disp)
        return disp

    def row(self, qid: int, db_path: str | None = None) -> dict:
        with closing(db.connect(self.path if db_path is None else db_path)) as c:
            return dict(c.execute("SELECT * FROM notify_queue WHERE id=?", (int(qid),)).fetchone())

    async def wait_until(self, predicate, timeout: float = 4.0, step: float = 0.03) -> None:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if predicate():
                return
            await asyncio.sleep(step)
        self.assertTrue(predicate(), "condition not reached before timeout")


class LongLockAndEventLoopTests(SQLiteFormalBase):
    async def test_long_lock_over_5s_keeps_loop_responsive_and_recovers(self):
        qid = self.seed_tg(expires_at=self.now + 1800)
        await self.writer.start(hold=5.2)
        d = self.make_dispatcher(poll_interval=0.1)
        run_task = asyncio.create_task(d.run())
        gaps: list[float] = []
        stop = False

        async def sampler():
            last = time.monotonic()
            while not stop:
                await asyncio.sleep(0.03)
                now_m = time.monotonic()
                gaps.append(now_m - last)
                last = now_m

        sampler_task = asyncio.create_task(sampler())
        try:
            await self.wait_until(lambda: self.row(qid)["status"] == "sent", timeout=7.0)
            await asyncio.sleep(0.1)
            self.assertEqual(len(self.sender.sent), 1)
            self.assertEqual(self.row(qid)["status"], "sent")
            self.assertEqual(self.row(qid)["retry_count"], 0)
            self.assertEqual(self.log.errors, [])
            self.assertTrue(gaps)
            self.assertLess(max(gaps), 0.25, max(gaps))
            diag = d.sqlite_diagnostics()
            self.assertGreater(diag["lock_busy"], 0, diag)
            self.assertGreater(diag["wait_ms"], 0.0, diag)
            self.assertTrue(diag["operations"])
            # Operation diagnostics aggregate without SQL/params/user data.
            self.assertTrue(all(isinstance(k, str) for k in diag["operations"]))
        finally:
            stop = True
            sampler_task.cancel()
            await asyncio.gather(sampler_task, return_exceptions=True)
            run_task.cancel()
            await asyncio.gather(run_task, return_exceptions=True)
            await d.aclose()
            await self.writer.finish()

    async def test_concurrent_wake_and_rule_reload_cleanup_once(self):
        # Concurrent wake + two process_due + cleanup under a held write lock.
        qid = self.seed_tg(expires_at=self.now + 1800)
        await self.writer.start(hold=0.85)
        d = self.make_dispatcher(poll_interval=0.05)
        run_task = asyncio.create_task(d.run())
        try:
            d.wake()
            await asyncio.gather(
                d.process_due(self.now + 1),
                d.process_due(self.now + 1),
                d.cleanup_rule_based_tasks_async(self.now + 1),
                d.cleanup_wecom_pending_async(self.now + 1),
            )
            await self.wait_until(lambda: self.row(qid)["status"] == "sent", timeout=4.0)
            await asyncio.sleep(0.15)
            self.assertEqual(len(self.sender.sent), 1)
            self.assertEqual(self.row(qid)["status"], "sent")
            self.assertEqual(self.log.errors, [])
        finally:
            run_task.cancel()
            await asyncio.gather(run_task, return_exceptions=True)
            await d.aclose()
            await self.writer.finish()

        # Rule reload cleanup concurrent callers cancel exactly once.
        path2 = str(self.root / "rules.db")
        db.init_db(path2)
        q2 = self.seed_tg(
            db_path=path2, now=self.now, expires_at=self.now + 1800,
            kind="steal_alert", dedup_key="steal:1", html="radar",
        )
        rules = SimpleNamespace(
            steal_radar={"enabled": False, "broadcast_tg": False, "broadcast_wecom": False},
            below_lower_bound_broadcast=False,
        )
        writer2 = LockWriter(path2)
        self.addAsyncCleanup(writer2.finish)
        sender2 = Sender()
        d2 = self.make_dispatcher(
            db_path=path2, sender=sender2, rules_getter=lambda: rules, poll_interval=0.05,
        )
        await writer2.start(hold=0.85)
        try:
            results = await asyncio.gather(
                d2.cleanup_rule_based_tasks_async(self.now + 1),
                d2.cleanup_rule_based_tasks_async(self.now + 1),
                d2.cleanup_rule_based_tasks_async(self.now + 1),
            )
            self.assertEqual(sum(results), 1, results)
            row = self.row(q2, path2)
            self.assertEqual(row["status"], "cancelled")
            self.assertEqual(row["last_error"], "steal_radar_disabled")
            self.assertEqual(sender2.sent, [])
            # Delayed background cleanup is not needed for final send validation.
            q3 = self.seed_tg(
                db_path=path2, now=self.now, expires_at=self.now + 1800,
                kind="steal_alert", dedup_key="steal:2", html="radar2",
            )
            await d2._process_tg_due(self.now + 1)
            self.assertEqual(self.row(q3, path2)["status"], "cancelled")
            self.assertEqual(sender2.sent, [])
        finally:
            await writer2.finish()

    async def test_late_claimer_cancel_price_drop_cannot_overwrite(self):
        # Old TG claim vs newer claim.
        qid = self.seed_tg(expires_at=self.now + 1800)
        old = db.claim_due_notification(self.path, qid, self.now, channel="tg")
        self.assertIsNotNone(old)
        with closing(db.connect(self.path)) as c:
            c.execute(
                "UPDATE notify_queue SET status='pending', claimed_at=NULL WHERE id=?", (qid,)
            )
            c.commit()
        new = db.claim_due_notification(self.path, qid, self.now + 100, channel="tg")
        self.assertIsNotNone(new)
        self.assertNotEqual(int(new["claimed_at"]), int(old["claimed_at"]))
        d = self.make_dispatcher()
        old_item = dict(old, version=int(old.get("version") or 1), claimed_at=int(old["claimed_at"]))
        self.assertFalse(db.mark_notification_sent(
            self.path, qid, self.now + 101,
            expected_version=int(old_item["version"]),
            expected_claimed_at=int(old_item["claimed_at"]),
            sent_unit_price=3.49,
        ))
        row = self.row(qid)
        self.assertEqual(row["status"], "sending")
        self.assertEqual(int(row["claimed_at"]), int(new["claimed_at"]))
        self.assertFalse(await d._defer_claimed_row(
            "tg", old_item, "tg_state_busy",
            int(old_item["version"]), int(old_item["claimed_at"]),
        ))
        row = self.row(qid)
        self.assertEqual(row["status"], "sending")
        self.assertEqual(int(row["claimed_at"]), int(new["claimed_at"]))
        self.assertEqual(self.sender.sent, [])

        # Price-drop version bump rejects old WeCom claim/ack/finalize.
        path2 = str(self.root / "price.db")
        db.init_db(path2)
        wq = self.seed_wecom(db_path=path2, now=self.now, expires_at=self.now + 3600)
        old_w = db.claim_due_notification(path2, wq, self.now, channel="wecom")
        self.assertIsNotNone(old_w)
        old_raw = old_w["reply_markup_json"]
        with closing(db.connect(path2)) as c:
            c.execute(
                "UPDATE notify_queue SET status='pending', claimed_at=NULL, version=2, "
                "reply_markup_json=? WHERE id=?",
                (old_raw.replace("示例标题", "降价标题"), wq),
            )
            c.commit()
        new_w = db.claim_due_notification(path2, wq, self.now + 100, channel="wecom")
        self.assertIsNotNone(new_w)
        self.assertEqual(int(new_w["version"]), 2)
        self.assertFalse(db.mark_wecom_notification_sent(
            path2, wq, self.now + 101,
            expected_version=1, expected_claimed_at=int(old_w["claimed_at"]),
        ))
        late_fin = db.finalize_wecom_cover_decision(
            path2, queue_id=wq, version=1, claimed_at=int(old_w["claimed_at"]),
            event_id=old_w["event_id"], card_id=old_w["card_id"],
            expires_at=int(old_w["expires_at"]), now=self.now + 101,
            kind=str(old_w["kind"]), expected_reply_markup_json=old_raw,
            new_picurl=STANDARD, hosted=False,
        )
        self.assertNotEqual(late_fin.get("status"), "updated")
        row2 = self.row(wq, path2)
        self.assertEqual(row2["status"], "sending")
        self.assertEqual(int(row2["version"]), 2)
        self.assertEqual(int(row2["claimed_at"]), int(new_w["claimed_at"]))
        self.assertEqual(row2["reply_markup_json"], new_w["reply_markup_json"])

    async def test_cancel_during_external_send_blocks_ack_side_effects(self):
        qid = self.seed_tg(
            expires_at=self.now + 1800, dedup_key="tg:cancel:1", unit_price=3.49,
        )

        async def cancel_on_send():
            with closing(db.connect(self.path)) as c:
                c.execute(
                    "UPDATE notify_queue SET status='cancelled', claimed_at=NULL, "
                    "last_error='operator_stop' WHERE id=?",
                    (qid,),
                )
                c.commit()

        self.sender.on_send = cancel_on_send
        d = self.make_dispatcher()
        actions = await d.process_due(self.now + 1)
        self.assertEqual(self.sender.sent, ["tg"])
        row = self.row(qid)
        self.assertEqual(row["status"], "cancelled")
        self.assertEqual(row["last_error"], "operator_stop")
        self.assertTrue(any(a.startswith("unconfirmed:") for a in actions), actions)
        with closing(db.connect(self.path)) as c:
            dedup = c.execute(
                "SELECT 1 FROM alert_dedup WHERE dedup_key=?", ("tg:cancel:1",)
            ).fetchone()
        self.assertIsNone(dedup)


class ConfirmationAndShutdownTests(SQLiteFormalBase):
    async def test_ack_short_lock_within_budget_both_channels_no_resend(self):
        # TG ack lock 0.85s < confirm budget 2.0s.
        qid = self.seed_tg(expires_at=self.now + 1800, dedup_key="tg:ack:short")
        writer = LockWriter(self.path)
        self.addAsyncCleanup(writer.finish)
        started = []

        async def lock_after_accepted():
            if not started:
                started.append(True)
                await writer.start(hold=0.85)

        self.sender.on_send = lock_after_accepted
        d = self.make_dispatcher()
        actions = await d.process_due(self.now + 1)
        self.assertEqual(self.sender.sent, ["tg"])
        self.assertIn(f"sent:{qid}", actions, actions)
        row = self.row(qid)
        self.assertEqual(row["status"], "sent")
        self.assertIsNone(row["claimed_at"])
        self.assertEqual(row["retry_count"], 0)
        self.assertTrue(started)
        await writer.finish()
        diag = d.sqlite_diagnostics()
        self.assertGreater(diag["lock_busy"], 0, diag)
        self.assertGreaterEqual(diag["recovered"], 1, diag)

        # WeCom ack lock 0.85s.
        path2 = str(self.root / "ackwecom.db")
        db.init_db(path2)
        wq = self.seed_wecom(db_path=path2, now=self.now, expires_at=self.now + 3600)
        writer2 = LockWriter(path2)
        self.addAsyncCleanup(writer2.finish)
        wstarted = []

        async def wecom_lock():
            if not wstarted:
                wstarted.append(True)
                await writer2.start(hold=0.85)

        self.wecom_on_send = wecom_lock
        client = self.make_wecom_client()
        d2 = self.make_dispatcher(db_path=path2, sender=None, wecom_client=client)
        actions2 = await d2.process_due(self.now + 1)
        self.assertEqual(len(self.wecom_sends), 1)
        self.assertIn(f"wecom_sent:{wq}", actions2, actions2)
        row2 = self.row(wq, path2)
        self.assertEqual(row2["status"], "sent")
        self.assertIsNone(row2["claimed_at"])
        self.assertEqual(len(self.wecom_uploads), 0)
        await writer2.finish()

    async def test_ack_beyond_budget_pending_confirmation_blocks_reclaim_and_expiry(self):
        qid = self.seed_tg(
            expires_at=self.now + 5, dedup_key="tg:ack:long", unit_price=3.49,
        )
        writer = LockWriter(self.path)
        self.addAsyncCleanup(writer.finish)
        locked = []

        async def lock_manual():
            if not locked:
                locked.append(True)
                await writer.start(hold=None)

        self.sender.on_send = lock_manual
        d = self.make_dispatcher()
        start = time.monotonic()
        actions = await d.process_due(self.now + 1)
        elapsed = time.monotonic() - start
        self.assertEqual(self.sender.sent, ["tg"])
        self.assertIn(f"ack_pending:{qid}", actions, actions)
        self.assertGreaterEqual(elapsed, 1.8)
        row = self.row(qid)
        self.assertEqual(row["status"], "sending")
        self.assertEqual(int(row["claimed_at"]), self.now + 1)
        self.assertEqual(d.sqlite_diagnostics()["pending_confirm"], 1)
        self.assertIn(qid, d._protected_ids())

        # Release lock, then immediately run stale-claim/expiry recovery at a far
        # future time while confirmation is still pending: protected row must not
        # be expired or re-claimed/sent again.
        await writer.release()
        await d.process_due(self.now + 400)
        await self.wait_until(lambda: d.sqlite_diagnostics()["pending_confirm"] == 0, timeout=3.0)
        row = self.row(qid)
        self.assertEqual(row["status"], "sent")
        self.assertEqual(len(self.sender.sent), 1)
        with closing(db.connect(self.path)) as c:
            dedup = c.execute(
                "SELECT last_unit_price FROM alert_dedup WHERE dedup_key=?", ("tg:ack:long",)
            ).fetchone()
        self.assertIsNotNone(dedup)
        self.assertEqual(float(dedup["last_unit_price"]), 3.49)
        self.assertEqual(self.log.errors, [])

    async def test_requeue_respects_protected_ids_pending_confirm(self):
        qid = self.seed_tg(
            now=self.now - 500, expires_at=self.now + 900,
            status="sending", claimed_at=self.now - 400,
        )
        self.assertEqual(
            db.requeue_stale_claims(self.path, self.now + 1, 300, protected_ids={qid}), 0
        )
        row = self.row(qid)
        self.assertEqual(row["status"], "sending")
        self.assertEqual(int(row["claimed_at"]), self.now - 400)
        self.assertEqual(
            db.requeue_stale_claims(self.path, self.now + 1, 300, protected_ids=set()), 1
        )
        row = self.row(qid)
        self.assertEqual(row["status"], "pending")
        self.assertIsNone(row["claimed_at"])

    async def test_task_cancel_inflight_sqlite_no_overlap_and_shutdown(self):
        d = self.make_dispatcher()
        started = threading.Event()
        release = threading.Event()
        active = [0]
        max_active = [0]
        second_started = threading.Event()

        def blocking():
            active[0] += 1
            max_active[0] = max(max_active[0], active[0])
            started.set()
            release.wait(3.0)
            active[0] -= 1
            return "first"

        task = asyncio.create_task(d._sqlite_call(blocking))
        await asyncio.to_thread(started.wait, 2.0)
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task
        # Worker thread is still running the original call; next DB call must
        # wait for it instead of overlapping a second transaction.
        self.assertEqual(active[0], 1)

        def second():
            second_started.set()
            active[0] += 1
            max_active[0] = max(max_active[0], active[0])
            active[0] -= 1
            return "second"

        task2 = asyncio.create_task(d._sqlite_call(second))
        await asyncio.sleep(0.12)
        self.assertFalse(second_started.is_set())
        release.set()
        self.assertEqual(await asyncio.wait_for(task2, timeout=2.0), "second")
        self.assertEqual(max_active[0], 1)

        # Shutdown with a pending accepted confirmation does not hang and cancels
        # its background task; no exception escapes.
        await d.aclose()
        await d.aclose()
        self.assertEqual(d._pending_confirm_tasks, {})
        self.assertEqual(d._deferred_claim_tasks, {})

        # Running task cancellation cleans up loops and tasks cleanly.
        d2 = self.make_dispatcher()
        run_task = asyncio.create_task(d2.run())
        await asyncio.sleep(0.08)
        run_task.cancel()
        try:
            await asyncio.wait_for(run_task, timeout=2.0)
        except asyncio.CancelledError:
            pass
        self.assertEqual(d2._pending_confirm_tasks, {})
        self.assertEqual(d2._deferred_claim_tasks, {})
        self.assertEqual(self.log.errors, [])

    async def test_shutdown_with_pending_confirmation_while_lock_held(self):
        qid = self.seed_tg(expires_at=self.now + 1800, dedup_key="tg:shutdown")
        writer = LockWriter(self.path)
        self.addAsyncCleanup(writer.finish)

        async def lock_manual():
            await writer.start(hold=None)

        self.sender.on_send = lock_manual
        d = self.make_dispatcher()
        actions = await d.process_due(self.now + 1)
        self.assertIn(f"ack_pending:{qid}", actions, actions)
        self.assertEqual(len(self.sender.sent), 1)
        await asyncio.wait_for(d.aclose(), timeout=2.5)
        self.assertEqual(d._pending_confirm_tasks, {})
        self.assertEqual(self.row(qid)["status"], "sending")
        self.assertEqual(len(self.sender.sent), 1)
        await writer.release()

    async def test_non_lock_errors_preserve_real_error_handling(self):
        self.assertTrue(db.is_sqlite_lock_error(sqlite3.OperationalError("database is locked")))
        self.assertTrue(db.is_sqlite_lock_error(sqlite3.OperationalError("database table is locked")))
        self.assertFalse(db.is_sqlite_lock_error(sqlite3.OperationalError("disk I/O error")))
        self.assertFalse(db.is_sqlite_lock_error(sqlite3.OperationalError("near \"SEL\": syntax error")))
        self.assertFalse(db.is_sqlite_lock_error(sqlite3.DatabaseError("database disk image is malformed")))
        self.assertFalse(db.is_sqlite_lock_error(RuntimeError("database is locked")))
        extended = sqlite3.OperationalError("locked")
        extended.sqlite_errorcode = 517
        extended.sqlite_errorname = "SQLITE_BUSY_SNAPSHOT"
        self.assertTrue(db.is_sqlite_lock_error(extended))
        non_lock_code = sqlite3.OperationalError("disk I/O error")
        non_lock_code.sqlite_errorcode = 10
        non_lock_code.sqlite_errorname = "SQLITE_IOERR"
        self.assertFalse(db.is_sqlite_lock_error(non_lock_code))

        d = self.make_dispatcher()
        calls = []

        def disk_error(**kwargs):
            calls.append(1)
            raise sqlite3.OperationalError("disk I/O error")

        with self.assertRaises(sqlite3.OperationalError):
            await d._sqlite_retry("disk_probe", disk_error, timeout=0.05, budget=0.3)
        self.assertEqual(len(calls), 1)
        diag = d.sqlite_diagnostics()
        self.assertEqual(diag["lock_busy"], 0)
        self.assertEqual(diag["non_lock_errors"], 1)

        with mock.patch.object(db, "connect", side_effect=sqlite3.OperationalError("disk I/O error")):
            res = db.reserve_wecom_cover_quota(
                self.path, corp_fingerprint="a" * 24, now=self.now,
                daily_cap=5, monthly_cap=5,
            )
        self.assertFalse(res["reserved"])
        self.assertEqual(res["reason"], "db_error")
        with mock.patch.object(db, "connect", side_effect=sqlite3.OperationalError("database is locked")):
            with self.assertRaises(sqlite3.OperationalError):
                db.reserve_wecom_cover_quota(
                    self.path, corp_fingerprint="a" * 24, now=self.now,
                    daily_cap=5, monthly_cap=5,
                )

    async def test_bounded_workers_and_retry_counts(self):
        self.assertEqual(nt._SQLITE_EXECUTOR._max_workers, 2)
        d = self.make_dispatcher()
        calls = []

        def always_busy(**kwargs):
            calls.append(1)
            raise sqlite3.OperationalError("database is locked")

        t0 = time.monotonic()
        with self.assertRaises(nt.SQLiteLockDeferred):
            await d._sqlite_retry("busy_probe", always_busy, timeout=0.05, budget=0.45)
        elapsed = time.monotonic() - t0
        self.assertGreaterEqual(elapsed, 0.40)
        self.assertLess(elapsed, 1.2)
        self.assertGreaterEqual(len(calls), 2)
        self.assertLess(len(calls), 30)
        diag = d.sqlite_diagnostics()
        self.assertGreater(diag["lock_busy"], 0)
        self.assertGreater(diag["deferred"], 0)
        op = diag["operations"]["busy_probe"]
        self.assertGreater(op["busy"], 0)
        self.assertGreater(op["deferred"], 0)
        self.assertTrue(any("SQLite 锁忙" in w for w in self.log.warnings))

        # Bounded executor: many concurrent calls share at most 2 workers.
        active = [0]
        max_active = [0]
        lock = threading.Lock()

        def work():
            with lock:
                active[0] += 1
                max_active[0] = max(max_active[0], active[0])
            time.sleep(0.05)
            with lock:
                active[0] -= 1
            return threading.current_thread().name

        names = await asyncio.gather(*[d._sqlite_call(work) for _ in range(8)])
        self.assertLessEqual(max_active[0], 2)
        self.assertGreaterEqual(max_active[0], 1)
        self.assertTrue(all(n.startswith("dm-sqlite") for n in names), names)
        self.assertEqual(self.log.errors, [])


class FinalChecksAndClockTests(SQLiteFormalBase):
    async def test_synthetic_process_due_clock_not_mixed_with_system_time(self):
        past = 1_700_000_000  # far from real wall clock (2023)
        d = self.make_dispatcher(wecom_client=self.make_wecom_client())
        # WeCom synthetic future-ish past timestamp that is still valid in its own clock.
        wq = self.seed_wecom(now=past, expires_at=past + 3600)
        actions = await d._process_wecom_due(past + 1)
        self.assertIn(f"wecom_sent:{wq}", actions, actions)
        self.assertEqual(len(self.wecom_sends), 1)
        self.assertEqual(self.row(wq)["status"], "sent")
        # Expired in synthetic clock -> no send.
        wq2 = self.seed_wecom(now=past, expires_at=past + 5)
        await d.process_due(past + 10)
        self.assertEqual(len(self.wecom_sends), 1)
        self.assertEqual(self.row(wq2)["status"], "expired")

        # TG synthetic past clock sends valid row and expires stale row.
        q1 = self.seed_tg(now=past, expires_at=past + 3600, dedup_key="tg:synthetic:1")
        d2 = self.make_dispatcher(rules_getter=lambda: None)
        await d2.process_due(past + 1)
        self.assertEqual(self.sender.sent, ["tg"])
        self.assertEqual(self.row(q1)["status"], "sent")
        q2 = self.seed_tg(now=past, expires_at=past + 5, dedup_key="tg:synthetic:2")
        await d2.process_due(past + 10)
        self.assertEqual(len(self.sender.sent), 1)
        self.assertEqual(self.row(q2)["status"], "expired")

    async def test_real_clock_presend_recheck_catches_expiry_after_async_wait(self):
        now = int(time.time())
        qid = self.seed_tg(
            now=now, expires_at=now + 2, dedup_key="tg:delay:1",
        )
        d = self.make_dispatcher(rules_getter=lambda: None)
        original = d._tg_row_state_reason_sync

        def slow_state(*args, **kwargs):
            time.sleep(2.1)
            return original(*args, **kwargs)

        with mock.patch.object(d, "_tg_row_state_reason_sync", side_effect=slow_state):
            await d.process_due(now)
        self.assertEqual(self.sender.sent, [])
        row = self.row(qid)
        self.assertEqual(row["status"], "expired")

    async def test_image_access_lock_defers_claimed_row_then_recovers(self):
        raw_payload = json.dumps(
            {"title": "示例 大米 500g 29.9元", "images": [STANDARD]}, ensure_ascii=False
        )
        with closing(db.connect(self.path)) as c:
            cur = c.execute(
                "INSERT INTO event_log (source, raw_title, raw_payload, decision, reason, "
                "created_at, processing_status) VALUES ('xianbao_zdm','示例',?, 'pending','x',?, 'pending')",
                (raw_payload, self.now),
            )
            eid = int(cur.lastrowid)
            c.commit()
        markup = fx._cover_markup()
        meta = json.loads(markup)["wecom"]
        meta["picurl"] = STANDARD
        markup = json.dumps(
            {"wecom": meta, "_poster_spec": json.loads(markup)["_poster_spec"]},
            ensure_ascii=False,
        )
        qid = fx._insert_pending_wecom(
            self.path, markup=markup, now=self.now, expires_at=self.now + 3600,
            event_id=eid, card_id=str(eid),
        )
        client = self.make_wecom_client()
        rt = fx.WeComCoverRuntime()
        self.addCleanup(rt.shutdown)
        rules_obj = fx._cover_rules("poster_v2")
        d = self.make_dispatcher(
            sender=None, wecom_client=client, rules_getter=lambda: rules_obj,
            cover_runtime=rt,
        )
        rt.pending_store.put((qid, 1, eid, str(eid), STANDARD), fx._jpeg())
        original_connect = nt.connect
        hit = []

        def transient_read_lock(*args, **kwargs):
            if not hit and kwargs.get("timeout") == 0.25:
                hit.append(True)
                raise sqlite3.OperationalError("database is locked")
            return original_connect(*args, **kwargs)

        with mock.patch.object(nt, "connect", side_effect=transient_read_lock):
            actions = await d.process_due(self.now + 1)
        self.assertEqual(hit, [True])
        self.assertIn(f"wecom_retry:{qid}:1", actions, actions)
        row = self.row(qid)
        self.assertEqual(row["status"], "pending")
        self.assertEqual(row["retry_count"], 0)
        self.assertNotEqual(row["last_error"], "wecom_image_policy_blocked")
        self.assertGreaterEqual(int(row["next_retry_at"]), self.now + 2)
        self.assertEqual(self.wecom_uploads, [])
        self.assertEqual(self.wecom_sends, [])
        # Lock released: next scheduled review uploads once and sends once.
        await d.process_due(int(row["next_retry_at"]) + 2)
        self.assertEqual(len(self.wecom_uploads), 1)
        self.assertEqual(len(self.wecom_sends), 1)
        row = self.row(qid)
        self.assertEqual(row["status"], "sent")
        self.assertEqual(row["retry_count"], 0)

    async def test_asgi_health_request_and_heartbeat_during_write_lock(self):
        rules_path = self.root / "rules_sqlite.yaml"
        rules_path.write_text(
            'version: "2"\nwecom_cover_mode: "poster_v2"\n'
            "wecom_cover_daily_cap: 5\nwecom_cover_monthly_cap: 5\n",
            encoding="utf-8",
        )
        settings = fx._settings(
            self.root, db_path=self.path, rules_path=str(rules_path),
            tg_bot_token="", tg_allowed_chat_id=None,
        )
        app_obj = main.create_app(
            settings, deepseek_client=None, xianbao_client=None,
            xianbao_public=None, media_fetcher=None, wecom_client=None,
        )
        async with app_obj.router.lifespan_context(app_obj):
            transport = httpx.ASGITransport(app=app_obj)
            async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
                first = await client.get("/healthz")
                self.assertEqual(first.status_code, 200)
                await self.writer.start(hold=0.9)
                gaps: list[float] = []
                stop = False

                async def sampler():
                    last = time.monotonic()
                    while not stop:
                        await asyncio.sleep(0.03)
                        now_m = time.monotonic()
                        gaps.append(now_m - last)
                        last = now_m

                task = asyncio.create_task(sampler())
                latencies = []
                try:
                    for _ in range(4):
                        t0 = time.monotonic()
                        resp = await asyncio.wait_for(client.get("/healthz"), timeout=1.0)
                        latencies.append(time.monotonic() - t0)
                        self.assertEqual(resp.status_code, 200)
                finally:
                    stop = True
                    task.cancel()
                    await asyncio.gather(task, return_exceptions=True)
                    await self.writer.finish()
                self.assertTrue(gaps)
                self.assertLess(max(gaps), 0.25, max(gaps))
                self.assertLess(max(latencies), 0.5, latencies)
                after = await client.get("/healthz")
                self.assertEqual(after.status_code, 200)
                self.assertEqual(after.json().get("status"), "ok")


if __name__ == "__main__":
    unittest.main(verbosity=2)
