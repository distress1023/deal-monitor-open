"""v1.1.18 regression tests: A-H audit fixes and boundary cases."""
from __future__ import annotations

import asyncio
import io
import json
import shutil
import sqlite3
import tempfile
import time
import unittest
from contextlib import closing
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

import httpx
from PIL import Image, ImageDraw

try:
    from tests import test_phase48 as fx
except Exception:  # unittest discover puts tests/ on sys.path
    import test_phase48 as fx  # type: ignore

from app import cards, db, main, media_fetcher, notifications, wecom, wecom_poster as wp
from app.adapters.xianbao import parse_xianbao_payload
from app.llm_parser import LLMAnalysis

HOSTED = "https://wework.qpic.cn/wwpic3az/demo/0"
GD = "https://l.guangdiu.com/"
TUTORIAL = GD + "w/500/h/1500/tutorial.jpg"
STANDARD = GD + "w/800/h/800/cover.jpg"
OTHER = GD + "unknown-role.jpg"
CONFLICT = GD + "w/800/h/800/w/420/h/420/other.jpg"


class Analyzer:
    model = "mock"

    async def analyze(self, *args, **kwargs):
        return LLMAnalysis.model_validate(fx._analysis_data())


class V1118Base(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.root = Path(tempfile.mkdtemp(prefix="dm49-"))
        self.addCleanup(lambda: shutil.rmtree(self.root, True))
        self.path = str(self.root / "tmp.db")
        db.init_db(self.path)
        self.now = int(time.time())
        self.rules = fx._cover_rules()
        self.cfg = fx._settings(self.root, db_path=self.path)
        self.sends, self.uploads, self.gets = [], [], []
        self.tokens = 0
        self.change = None
        self.rt = wp.WeComCoverRuntime()
        self.addCleanup(self.rt.shutdown)
        self.client = fx.WeComClient(
            corp_id=fx.CORP, agent_id=fx.AGENT, secret=fx.SECRET,
            to_users=fx.USERS, transport=httpx.MockTransport(self.api),
        )
        self.addAsyncCleanup(self.client.aclose)
        self.d = notifications.NotificationDispatcher(
            self.path, sender=None, wecom_client=self.client,
            wecom_settings=self.cfg, rules_getter=lambda: self.rules,
            cover_runtime=self.rt,
        )
        self.fetcher = fx.MediaFetcher(
            transport=httpx.MockTransport(self.media),
            resolver=lambda _: ["93.184.216.34"],
        )
        self.addAsyncCleanup(self.fetcher.aclose)

    def api(self, req):
        path = req.url.path
        if path.endswith("/gettoken"):
            self.tokens += 1
            if (
                (self.change == "shrink" and self.tokens == 1)
                or (self.change == "refresh-shrink" and self.tokens == 2)
                or (self.change == "clear" and self.tokens == 1)
                or (self.change == "expand" and self.tokens == 1)
            ):
                if self.change == "clear":
                    new = ()
                elif self.change == "expand":
                    new = fx.USERS + ("carol",)
                else:
                    new = fx.USERS[:1]
                self.d.wecom_settings = fx._settings(
                    self.root, db_path=self.path, wecom_to_users=new
                )
            elif self.change == "rebind" and self.tokens == 1:
                self.d.wecom_settings = fx._settings(
                    self.root, db_path=self.path, wecom_corp_id="corp-other"
                )
            elif self.change == "rebind-keep" and self.tokens == 1:
                self.d.wecom_settings = fx._settings(
                    self.root, db_path=self.path, wecom_corp_id="corp-other"
                )
            return httpx.Response(
                200, json={"errcode": 0, "access_token": f"fake-{self.tokens}", "expires_in": 7200}
            )
        if path.endswith("/media/uploadimg"):
            self.uploads.append(len(req.content))
            if self.change == "upload-token-expire-cancel":
                with closing(db.connect(self.path)) as c:
                    c.execute(
                        "UPDATE notify_queue SET status='cancelled', last_error='operator_cancelled' "
                        "WHERE kind LIKE 'wecom:%'"
                    )
                    c.commit()
                return httpx.Response(200, json={"errcode": 42001})
            return httpx.Response(200, json={"errcode": 0, "url": HOSTED})
        if path.endswith("/message/send"):
            self.sends.append(json.loads(req.content))
            if self.change == "refresh-shrink" and len(self.sends) == 1:
                return httpx.Response(200, json={"errcode": 42001})
            if self.change == "ambiguous" and len(self.sends) == 1:
                raise httpx.ReadTimeout("simulated timeout")
            return httpx.Response(200, json={"errcode": 0})
        return httpx.Response(404)

    def media(self, req):
        if req.url.host == "l.guangdiu.com":
            self.gets.append(str(req.url))
            return httpx.Response(200, content=fx._webp(), headers={"Content-Type": "image/webp"})
        return httpx.Response(404)

    def use_db(self, prefix: str = "case"):
        tmp = Path(tempfile.mkdtemp(prefix=f"dm49-{prefix}-"))
        self.addCleanup(lambda p=tmp: shutil.rmtree(p, True))
        self.path = str(tmp / "case.db")
        db.init_db(self.path)
        self.sends.clear(); self.uploads.clear(); self.gets.clear()
        self.tokens = 0
        self.change = None
        self.now = int(time.time())
        self.rules = fx._cover_rules()
        self.rt = wp.WeComCoverRuntime()
        self.addCleanup(self.rt.shutdown)
        self.cfg = fx._settings(tmp, db_path=self.path)
        self.client = fx.WeComClient(
            corp_id=fx.CORP, agent_id=fx.AGENT, secret=fx.SECRET,
            to_users=fx.USERS, transport=httpx.MockTransport(self.api),
        )
        self.addAsyncCleanup(self.client.aclose)
        self.d = notifications.NotificationDispatcher(
            self.path, sender=None, wecom_client=self.client,
            wecom_settings=self.cfg, rules_getter=lambda: self.rules,
            cover_runtime=self.rt,
        )
        return tmp

    def row(self):
        with closing(db.connect(self.path)) as c:
            return dict(c.execute(
                "SELECT * FROM notify_queue WHERE kind LIKE 'wecom:%' ORDER BY id DESC LIMIT 1"
            ).fetchone())

    def queue(self, fixed=False, spec=True):
        raw = fx._cover_markup()
        meta = json.loads(raw)["wecom"]
        if fixed:
            meta["picurl"] = HOSTED
            raw = json.dumps({"wecom": meta, "_cover_decided": 1}, ensure_ascii=False)
        q = fx._insert_pending_wecom(self.path, markup=raw, now=self.now)
        if not fixed and spec:
            self.rt.pending_store.put((q, 1, 1, "1", meta["picurl"]), fx._jpeg())
        return q

    async def send(self, current=None):
        return await self.d._process_wecom_due(self.now + 1 if current is None else current)

    def quota_usage(self):
        return db.get_wecom_cover_quota_usage(
            self.path, corp_fingerprint=wecom.wecom_corp_fingerprint(fx.CORP),
            now=self.now,
        )

    async def pipeline(self, urls, *, rules=None):
        rules = rules or self.rules
        snapshot = main._make_rules_snapshot(
            rules, rules_used="test", rules_warning=None,
            meta={"present_keys": {"wecom_cover_mode", "wecom_cover_daily_cap", "wecom_cover_monthly_cap"}},
            warnings=[], source="rules",
        )
        app = SimpleNamespace(state=SimpleNamespace(
            settings=self.cfg, deepseek=Analyzer(), xianbao_client=None,
            xianbao_public=None, rules=rules, rules_snapshot=snapshot,
            media_fetcher=self.fetcher, dispatcher=None, bot=None,
            dairy_import_only=False, wecom_client=self.client,
            pending_cover_bytes=self.rt.pending_store,
            wecom_cover_cache=self.rt.cache, wecom_cover_runtime=self.rt,
        ))
        payload = {
            "title": "示例牌 猪肉水饺 500g 29.9元", "summary": "实付29.9元",
            "price_raw": "29.9", "url": "https://www.smzdm.com/p/900000001/",
            "images": urls, "history_low": "历史新低", "source": "xianbao_zdm",
        }
        deal = parse_xianbao_payload(payload)
        eid = fx.insert_event(
            self.path, deal=deal, decision="pending",
            reason="pending_llm;prefilter:none", now=self.now,
        )
        await main._process_pending_event(app, int(eid), rules_snapshot=snapshot)
        row = self.row()
        outer = json.loads(row["reply_markup_json"])
        initial_meta = outer["wecom"]
        initial_spec = "_poster_spec" in outer
        await self.send()
        return {
            "deal": deal, "event_id": int(eid), "row": self.row(),
            "initial": outer, "initial_meta": initial_meta,
            "spec": initial_spec, "sends": list(self.sends),
            "uploads": list(self.uploads), "gets": list(self.gets),
            "pending_len": len(self.rt.pending_store),
        }

    def insert_raw_event(self, raw_payload: dict, *, main_url: str) -> int:
        with closing(db.connect(self.path)) as c:
            cur = c.execute(
                "INSERT INTO event_log (source, raw_title, raw_payload, decision, reason, created_at, processing_status) "
                "VALUES ('xianbao_zdm', ?, ?, 'done', 'test', ?, 'done')",
                ("test", json.dumps(raw_payload, ensure_ascii=False), self.now),
            )
            conn = c
            eid = int(cur.lastrowid)
            conn.execute(
                "INSERT INTO card_snapshots (card_id, event_id, chat_id, source, post_id, brand, category, "
                "product_name, series_or_product, platform, card_kind, tier, standard_unit_label, "
                "effective_unit_price, order_total_known, main_image_url, detail_image_url, source_url, "
                "how_open, media_role, created_at, updated_at) VALUES (?, ?, 1, 'xianbao_zdm', ?, '示例牌', "
                "'米-东北大米', '示例牌 东北大米', '东北大米', '示例商城', 'deal', 'normal', '元/斤', "
                "3.49, 1, ?, '', 'https://www.smzdm.com/p/900000001/', 1, 'product', ?, ?)",
                (str(eid), eid, f"wb:{eid}", main_url, self.now, self.now),
            )
            conn.commit()
        return eid

    def insert_news_row_for_event(self, eid: int, *, markup: str, pending=True):
        q = fx._insert_pending_wecom(
            self.path, markup=markup, event_id=eid, card_id=str(eid),
            now=self.now, expires_at=self.now + 3600,
        )
        outer = json.loads(markup)
        meta = outer.get("wecom") or {}
        if pending and "_poster_spec" in outer:
            self.rt.pending_store.put(
                (q, 1, eid, str(eid), str(meta.get("picurl") or "")), fx._jpeg()
            )
        # Keep event_id/card_id aligned with the queued fixture.
        with closing(db.connect(self.path)) as c:
            c.execute(
                "UPDATE notify_queue SET event_id=?, card_id=? WHERE id=?",
                (eid, str(eid), q),
            )
            c.commit()
        return q


class ImagePolicyAndQueueTests(V1118Base):
    async def test_a1_filtered_multi_is_textcard_without_side_effects(self):
        out = await self.pipeline([TUTORIAL, OTHER])
        self.assertFalse(out["spec"])
        self.assertEqual(out["uploads"], [])
        self.assertEqual(len(out["sends"]), 1)
        self.assertEqual(out["sends"][0]["msgtype"], "textcard")
        self.assertNotIn("picurl", out["initial_meta"])
        self.assertEqual(out["pending_len"], 0)
        self.assertEqual(out["row"]["status"], "sent")

    async def test_a2_two_unknown_and_conflict_and_sensitive_are_textcard(self):
        for urls in (
            [OTHER, GD + "another.jpg"],
            [TUTORIAL, CONFLICT],
            [CONFLICT],
            [GD + "order-123.jpg"],
            [GD + "qrcode.png"],
            ["https://img14.360buyimg.com/n1/screenshot.jpg"],
        ):
            # Fresh DB per case keeps queue processing deterministic.
            tmp = Path(tempfile.mkdtemp(prefix="dm49-a2-"))
            self.addCleanup(lambda p=tmp: __import__("shutil").rmtree(p, True))
            self.path = str(tmp / "a2.db")
            db.init_db(self.path)
            self.sends.clear(); self.uploads.clear(); self.gets.clear()
            self.rt = wp.WeComCoverRuntime()
            self.addCleanup(self.rt.shutdown)
            self.client = fx.WeComClient(
                corp_id=fx.CORP, agent_id=fx.AGENT, secret=fx.SECRET,
                to_users=fx.USERS, transport=httpx.MockTransport(self.api),
            )
            self.d = notifications.NotificationDispatcher(
                self.path, sender=None, wecom_client=self.client,
                wecom_settings=self.cfg, rules_getter=lambda: self.rules,
                cover_runtime=self.rt,
            )
            self.cfg = fx._settings(tmp, db_path=self.path)
            self.d.wecom_settings = self.cfg
            self.fetcher = fx.MediaFetcher(
                transport=httpx.MockTransport(self.media),
                resolver=lambda _: ["93.184.216.34"],
            )
            out = await self.pipeline(urls)
            self.assertFalse(out["spec"], urls)
            self.assertEqual(out["uploads"], [], urls)
            self.assertEqual(len(out["sends"]), 1, urls)
            self.assertEqual(out["sends"][0]["msgtype"], "textcard", urls)
            self.assertEqual(out["pending_len"], 0, urls)

    async def test_a3_valid_ninth_standard_downloads_and_uploads_once(self):
        urls = [TUTORIAL.replace("tutorial", str(i)) for i in range(8)] + [STANDARD]
        out = await self.pipeline(urls)
        self.assertTrue(out["spec"])
        self.assertEqual(out["gets"], [STANDARD])
        self.assertEqual(len(out["uploads"]), 1)
        self.assertEqual(len(out["sends"]), 1)
        self.assertEqual(out["sends"][0]["msgtype"], "news")
        self.assertEqual(out["sends"][0]["news"]["articles"][0]["picurl"], HOSTED)
        row = out["row"]
        self.assertEqual(row["status"], "sent")
        self.assertEqual(json.loads(row["reply_markup_json"])["_cover_decided"], 1)
        self.assertEqual((self.quota_usage()["daily_used"], self.quota_usage()["monthly_used"]), (1, 1))

    async def test_a4_single_plain_guangdiu_direct_no_spec_no_upload(self):
        out = await self.pipeline([OTHER])
        self.assertFalse(out["spec"])
        self.assertEqual(out["uploads"], [])
        self.assertEqual(len(out["sends"]), 1)
        self.assertEqual(out["sends"][0]["msgtype"], "news")
        self.assertEqual(out["sends"][0]["news"]["articles"][0]["picurl"], OTHER)
        self.assertEqual(out["pending_len"], 0)
        # Poster off keeps the same legal direct news card.
        self.sends.clear(); self.uploads.clear()
        snap = fx._snapshot(main_image_url=OTHER)
        img = fx.DownloadedImage(content=fx._jpeg(), mime="image/jpeg", width=320, height=320, url=OTHER)
        built = wecom.build_wecom_product_notification(
            snap, self.cfg, kind="normal", trusted_product_image=img,
            final_product_image=img, allow_trusted_direct_fallback=False,
            poster_enabled=True, image_access="direct",
        )
        outer = json.loads(built["reply_markup_json"])
        self.assertEqual(outer["wecom"]["msgtype"], "news")
        self.assertNotIn("_poster_spec", outer)
        blocked = wecom.build_wecom_product_notification(
            snap, self.cfg, kind="normal", trusted_product_image=img,
            final_product_image=img, allow_trusted_direct_fallback=False,
            poster_enabled=True, image_access="blocked",
        )
        self.assertEqual(json.loads(blocked["reply_markup_json"])["wecom"]["msgtype"], "textcard")
        self.assertNotIn("_poster_spec", json.loads(blocked["reply_markup_json"]))

    async def test_a5_provenance_not_public_and_truncated_is_blocked(self):
        deal = parse_xianbao_payload({"title": "x", "images": [TUTORIAL, OTHER]})
        self.assertNotIn("image_provenance", deal.model_dump())
        self.assertTrue(deal.image_provenance["suspicious"])
        # More than 64 raw candidates truncates provenance and blocks publication.
        many = [TUTORIAL.replace("tutorial", str(i)) for i in range(64)] + [STANDARD]
        deal2 = parse_xianbao_payload({"title": "x", "images": many})
        self.assertTrue(deal2.image_provenance["truncated"])
        self.assertTrue(deal2.image_provenance["suspicious"])
        out = await self.pipeline(many)
        self.assertFalse(out["spec"])
        self.assertEqual(out["uploads"], [])
        self.assertEqual(out["sends"][0]["msgtype"], "textcard")

    async def test_a6_actual_long_candidate_skipped_within_two_and_budget(self):
        first = GD + "w/800/h/800/unexpected-long.jpg"
        calls = []

        def serve(req):
            url = str(req.url)
            calls.append(url)
            content = fx._jpeg(500, 1500) if url == first else fx._jpeg(800, 800)
            return httpx.Response(200, content=content, headers={"content-type": "image/jpeg"})

        media = fx.MediaFetcher(
            transport=httpx.MockTransport(serve), resolver=lambda _: ["93.184.216.34"],
        )
        self.addAsyncCleanup(media.aclose)
        image = await media.fetch_webhook_image([first, STANDARD], budget=2.0)
        self.assertEqual(getattr(image, "url", None), STANDARD)
        self.assertEqual(calls, [first, STANDARD])
        calls.clear()
        media2 = fx.MediaFetcher(
            transport=httpx.MockTransport(serve), resolver=lambda _: ["93.184.216.34"],
        )
        self.addAsyncCleanup(media2.aclose)
        self.assertIsNone(await media2.fetch_webhook_image([first], budget=2.0))
        self.assertEqual(calls, [first])

    async def test_a7_backlog_event_policy_direct_blocked_and_fixed(self):
        # Direct-only old unfixed spec row: no upload, original direct news once.
        raw_payload = {"title": "示例牌 猪肉水饺 500g 29.9元", "images": [OTHER]}
        eid = self.insert_raw_event(raw_payload, main_url=OTHER)
        self.insert_news_row_for_event(eid, markup=fx._cover_markup())
        # Fix meta picurl to OTHER to model an old direct-link queue row.
        with closing(db.connect(self.path)) as c:
            row = c.execute("SELECT id,reply_markup_json FROM notify_queue WHERE kind LIKE 'wecom:%'").fetchone()
            outer = json.loads(row["reply_markup_json"])
            outer["wecom"]["picurl"] = OTHER
            c.execute("UPDATE notify_queue SET reply_markup_json=? WHERE id=?",
                      (json.dumps(outer, ensure_ascii=False), row["id"]))
            c.commit()
            qid = int(row["id"])
        # Re-key pending bytes for the new picurl and matching event/card.
        with closing(db.connect(self.path)) as c:
            c.execute("UPDATE notify_queue SET event_id=?, card_id=? WHERE id=?", (eid, str(eid), qid))
            c.commit()
        self.rt.pending_store.clear()
        self.rt.pending_store.put((qid, 1, eid, str(eid), OTHER), fx._jpeg())
        await self.send()
        self.assertEqual(self.uploads, [])
        self.assertEqual(len(self.sends), 1)
        self.assertEqual(self.sends[0]["msgtype"], "news")
        self.assertEqual(self.sends[0]["news"]["articles"][0]["picurl"], OTHER)
        row = self.row()
        outer = json.loads(row["reply_markup_json"])
        self.assertEqual(outer["_cover_decided"], 1)
        self.assertNotIn("_poster_spec", outer)
        self.assertEqual(row["status"], "sent")

        # Suspicious old row (direct/legacy) is cancelled without external send.
        tmp = Path(tempfile.mkdtemp(prefix="dm49-a7b-"))
        self.addCleanup(lambda p=tmp: __import__("shutil").rmtree(p, True))
        self.path = str(tmp / "a7b.db")
        db.init_db(self.path)
        self.cfg = fx._settings(tmp, db_path=self.path)
        self.sends.clear(); self.uploads.clear()
        self.d = notifications.NotificationDispatcher(
            self.path, sender=None, wecom_client=self.client, wecom_settings=self.cfg,
            rules_getter=lambda: self.rules, cover_runtime=self.rt,
        )
        eid2 = self.insert_raw_event(
            {"title": "示例牌 猪肉水饺 500g 29.9元", "images": [TUTORIAL, OTHER]},
            main_url=OTHER,
        )
        self.insert_news_row_for_event(eid2, markup=fx._cover_markup())
        await self.send()
        self.assertEqual(self.sends, [])
        self.assertEqual(self.uploads, [])
        self.assertEqual(self.row()["status"], "cancelled")
        self.assertEqual(self.row()["last_error"], "wecom_image_policy_blocked")

    async def test_a8_event_restore_uses_same_provenance(self):
        payload = {"title": "x", "images": [TUTORIAL, STANDARD]}
        deal = parse_xianbao_payload(payload)
        with closing(db.connect(self.path)) as c:
            c.execute(
                "INSERT INTO event_log (source, raw_title, raw_payload, decision, reason, created_at, processing_status) "
                "VALUES ('xianbao_zdm','x',?,'pending','x',?,'pending')",
                (json.dumps(payload), self.now),
            )
            c.commit()
            row = dict(c.execute("SELECT * FROM event_log ORDER BY id DESC LIMIT 1").fetchone())
        restored = main._deal_from_event_row(row)
        self.assertEqual(restored.images, deal.images)
        self.assertEqual(restored.image_provenance, deal.image_provenance)


class RecipientAndCoverDecisionTests(V1118Base):
    async def test_b1_b2_b3_b4_dynamic_recipient_intersection(self):
        # 2 -> 1 before POST.
        self.use_db("b1")
        self.queue(fixed=True)
        self.change = "shrink"
        await self.send()
        self.assertEqual(self.tokens, 1)
        self.assertEqual(self.sends[0]["touser"], "alice")
        self.assertEqual(self.row()["status"], "sent")

        # 2 -> 1 after first 42001 token-expiry, retry only remaining.
        self.use_db("b2")
        self.change = "refresh-shrink"
        self.queue(fixed=True)
        await self.send()
        self.assertEqual(self.tokens, 2)
        self.assertEqual(self.sends[0]["touser"], "alice|bob")
        self.assertEqual(self.sends[1]["touser"], "alice")
        self.assertEqual(self.row()["status"], "sent")

        # Clear all before POST: no send, terminal cancelled.
        self.use_db("b3")
        self.change = "clear"
        self.queue(fixed=True)
        await self.send()
        self.assertEqual(self.sends, [])
        self.assertEqual(self.row()["status"], "cancelled")

        # Old snapshot single user never expands even if config adds a member.
        self.use_db("b4")
        raw = json.loads(fx._cover_markup())
        raw["wecom"]["to_users"] = [fx.USERS[0]]
        raw.pop("_poster_spec", None)
        raw["_cover_decided"] = 1
        fx._insert_pending_wecom(self.path, markup=json.dumps(raw), now=self.now)
        await self.send()
        self.assertEqual([s["touser"] for s in self.sends], [fx.USERS[0]])

    async def test_b5_expand_or_rebind_never_adds_or_sends_after_token(self):
        self.use_db("b5a")
        self.queue(fixed=True)
        self.change = "expand"
        await self.send()
        self.assertEqual(self.tokens, 1)
        self.assertEqual(self.sends[0]["touser"], "alice|bob")
        self.assertNotIn("carol", self.sends[0]["touser"])

        self.use_db("b5b")
        self.change = "rebind"
        self.queue(fixed=True)
        await self.send()
        self.assertEqual(self.sends, [])
        self.assertEqual(self.row()["status"], "cancelled")
        self.assertEqual(self.row()["last_error"], "wecom_binding_changed")

    async def test_c1_exception_after_decision_rechecks_fixed_row(self):
        self.queue()
        normal = self.d._cover_apply_decision
        committed = []

        async def failure(*args, **kwargs):
            result = await normal(*args, **kwargs)
            if result.get("ok"):
                committed.append(result["meta"]["picurl"])
                raise RuntimeError("simulated interruption after cover commit")
            return result

        with mock.patch.object(self.d, "_cover_apply_decision", side_effect=failure):
            await self.send()
        self.assertEqual(committed, [HOSTED])
        self.assertEqual(len(self.sends), 1)
        self.assertEqual(self.sends[0]["news"]["articles"][0]["picurl"], HOSTED)
        row = self.row()
        self.assertEqual(json.loads(row["reply_markup_json"])["_cover_decided"], 1)
        self.assertEqual(row["status"], "sent")

    async def test_c2_exception_before_decision_schedules_retry_then_recovers(self):
        self.queue()
        with mock.patch.object(notifications, "poster_cache_key", side_effect=RuntimeError("boom")):
            await self.send()
        self.assertEqual(self.sends, [])
        self.assertEqual(self.uploads, [])
        row = self.row()
        self.assertEqual(row["status"], "pending")
        self.assertEqual(row["retry_count"], 1)
        self.assertNotIn("_cover_decided", json.loads(row["reply_markup_json"]))
        await self.send(int(row["next_retry_at"]) + 1)
        self.assertEqual(len(self.uploads), 1)
        self.assertEqual(len(self.sends), 1)
        self.assertEqual(self.sends[0]["news"]["articles"][0]["picurl"], HOSTED)
        row = self.row()
        self.assertEqual(row["status"], "sent")
        self.assertEqual(json.loads(row["reply_markup_json"])["_cover_decided"], 1)

    async def test_c3_ambiguous_send_then_mode_off_reuses_fixed_hosted(self):
        self.queue()
        self.change = "ambiguous"
        await self.send()
        row = self.row()
        self.assertEqual(row["status"], "pending")
        self.rules = fx._cover_rules("off")
        await self.d._process_wecom_due(int(row["next_retry_at"]) + 1)
        self.assertEqual([s["news"]["articles"][0]["picurl"] for s in self.sends], [HOSTED, HOSTED])
        self.assertEqual(len(self.uploads), 1)

    async def test_c4_finalize_returns_garbage_after_commit_reads_back_fixed(self):
        self.queue()
        original = notifications.finalize_wecom_cover_decision

        def commit_then_garbage(*args, **kwargs):
            original(*args, **kwargs)
            return None

        with mock.patch.object(notifications, "finalize_wecom_cover_decision", side_effect=commit_then_garbage):
            await self.send()
        self.assertEqual(len(self.sends), 1)
        self.assertEqual(self.sends[0]["news"]["articles"][0]["picurl"], HOSTED)
        self.assertEqual(json.loads(self.row()["reply_markup_json"])["_cover_decided"], 1)

    async def test_c5_late_worker_cannot_overwrite_reclaimed_row(self):
        self.queue()
        row = self.row()
        qid = int(row["id"])
        raw_before = row["reply_markup_json"]
        # Original worker claim, then the queue row is reclaimed by newer work.
        with closing(db.connect(self.path)) as c:
            c.execute(
                "UPDATE notify_queue SET status='sending', claimed_at=?, last_error=NULL WHERE id=?",
                (self.now - 100, qid),
            )
            c.commit()
        late_claim = self.now - 100
        with closing(db.connect(self.path)) as c:
            c.execute(
                "UPDATE notify_queue SET claimed_at=?, last_error='new-worker' WHERE id=?",
                (self.now - 10, qid),
            )
            c.commit()
        # The stale finalize CAS and exception recovery both refuse the old claim.
        late = db.finalize_wecom_cover_decision(
            self.path, queue_id=qid, version=1, claimed_at=late_claim,
            event_id=1, card_id="1", expires_at=int(row["expires_at"]),
            now=self.now, kind=str(row["kind"]),
            expected_reply_markup_json=raw_before, new_picurl=HOSTED, hosted=True,
        )
        self.assertNotEqual(late.get("status"), "updated")
        recovered = await self.d._recover_cover_after_exception(
            {**row, "status": "sending", "claimed_at": late_claim},
            original_meta=fx.parse_wecom_queue_meta(raw_before),
            original_raw=raw_before, expected_version=1,
            expected_claimed_at=late_claim,
        )
        self.assertEqual(recovered.get("mode"), "done")
        self.assertTrue(str(recovered.get("action") or "").startswith("wecom_unconfirmed"))
        after = self.row()
        self.assertEqual(after["status"], "sending")
        self.assertEqual(int(after["claimed_at"]), self.now - 10)
        self.assertEqual(after["last_error"], "new-worker")
        self.assertEqual(after["reply_markup_json"], raw_before)
        self.assertEqual(self.sends, [])
        self.assertEqual(self.uploads, [])

    async def test_c6_commit_update_clears_fixed_marker_and_spec(self):
        tmp = self.root / "c6.db"
        db.init_db(str(tmp))
        deal = parse_xianbao_payload({
            "title": "示例牌 猪肉水饺 500g 29.9元", "summary": "实付29.9元",
            "price_raw": "29.9", "url": "https://www.smzdm.com/p/900000001/",
            "history_low": "历史新低", "source": "xianbao_zdm",
        })
        T = fx.T0
        with closing(db.connect(str(tmp))) as c:
            c.execute(
                "INSERT INTO event_log (source, raw_title, raw_payload, decision, reason, created_at, processing_status) "
                "VALUES ('xianbao_zdm',?,?,'pending','x',?,'pending')",
                (deal.title, deal.raw_payload, T),
            )
            c.commit()
        snap = fx._snapshot(main_image_url="https://img14.360buyimg.com/n1/new.jpg")
        img = fx.DownloadedImage(content=fx._jpeg(), mime="image/jpeg", width=320, height=320, url=snap["main_image_url"])
        notif = {
            "chat_id": fx.OWNER, "html_text": "t", "reply_markup_json": "{}",
            "kind": "normal", "dedup_key": "deal:abc", "unit_price": 3.49,
            "ttl_seconds": 7200, "card_id": "1",
        }
        built = wecom.build_wecom_product_notification(
            snap, self.cfg, kind="normal", trusted_product_image=img,
            final_product_image=img, allow_trusted_direct_fallback=False, poster_enabled=True,
        )
        res = db.commit_event_outcome(
            str(tmp), event_id=1, decision="analyzed", reason="push", now=T,
            notification=notif, wecom_notification=built, card_snapshot=snap,
        )
        self.assertEqual(res["queue_status"], "enqueued")
        qid = int(res["wecom_queue_id"])
        with closing(db.connect(str(tmp))) as c:
            outer0 = json.loads(c.execute(
                "SELECT reply_markup_json FROM notify_queue WHERE id=?", (qid,)
            ).fetchone()[0])
            fixed_meta = dict(outer0["wecom"])
            fixed_meta["picurl"] = HOSTED
            c.execute(
                "UPDATE notify_queue SET reply_markup_json=?, status='pending', claimed_at=NULL, version=1 WHERE id=?",
                (json.dumps({"wecom": fixed_meta, "_cover_decided": 1}, ensure_ascii=False), qid),
            )
            c.execute(
                "UPDATE alert_pending SET unit_price=3.49 WHERE queue_id="
                "(SELECT id FROM notify_queue WHERE kind='normal' LIMIT 1)"
            )
            c.commit()
        # Lower-priced event update must clear consumed _cover_decided and rebuild spec.
        with closing(db.connect(str(tmp))) as c:
            c.execute(
                "INSERT INTO event_log (source, raw_title, raw_payload, decision, reason, created_at, processing_status) "
                "VALUES ('xianbao_zdm',?,?,'pending','x',?,'pending')",
                (deal.title, deal.raw_payload, T + 5),
            )
            c.commit()
        snap2 = fx._snapshot(
            card_id="2", event_id=2, cash_total_cents=890, rebate_cash_cents=0,
            effective_total_cents=890, effective_unit_price=0.99,
            main_image_url="https://img14.360buyimg.com/n1/new2.jpg", tier="price_drop",
        )
        img2 = fx.DownloadedImage(
            content=fx._jpeg(color=(1, 2, 3)), mime="image/jpeg",
            width=320, height=320, url=snap2["main_image_url"],
        )
        built2 = wecom.build_wecom_product_notification(
            snap2, self.cfg, kind="price_drop", trusted_product_image=img2,
            final_product_image=img2, allow_trusted_direct_fallback=False, poster_enabled=True,
        )
        res2 = db.commit_event_outcome(
            str(tmp), event_id=2, decision="analyzed", reason="push", now=T + 10,
            notification={**notif, "card_id": "2", "unit_price": 0.99},
            wecom_notification=built2, card_snapshot=snap2,
        )
        self.assertEqual(res2["queue_status"], "updated_lower")
        self.assertEqual(res2["wecom_queue_id"], qid)
        self.assertEqual(res2["wecom_queue_version"], 2)
        with closing(db.connect(str(tmp))) as c:
            row = dict(c.execute("SELECT * FROM notify_queue WHERE id=?", (qid,)).fetchone())
        outer = json.loads(row["reply_markup_json"])
        self.assertNotIn("_cover_decided", outer)
        self.assertIn("_poster_spec", outer)
        self.assertEqual(outer["wecom"]["picurl"], snap2["main_image_url"])
        self.assertEqual(row["version"], 2)

    async def test_c7_restart_recovers_shared_state_or_falls_back_safely(self):
        self.use_db("c7")
        self.queue()
        with mock.patch.object(notifications, "poster_cache_key", side_effect=RuntimeError("boom")):
            await self.send()
        row = self.row()
        self.assertEqual(row["status"], "pending")
        retry_at = int(row["next_retry_at"])
        # New dispatcher sharing the runtime retains staged bytes and uploads once.
        d2 = notifications.NotificationDispatcher(
            self.path, sender=None, wecom_client=self.client, wecom_settings=self.cfg,
            rules_getter=lambda: self.rules, cover_runtime=self.rt,
        )
        await d2._process_wecom_due(retry_at + 1)
        self.assertEqual(len(self.uploads), 1)
        self.assertEqual(len(self.sends), 1)
        self.assertEqual(self.sends[0]["news"]["articles"][0]["picurl"], HOSTED)
        self.assertEqual(self.row()["status"], "sent")

        # A fresh runtime (simulated restart losing in-memory bytes) never hangs:
        # the pending spec row degrades to its legal original link without upload.
        self.queue()
        rt_fresh = wp.WeComCoverRuntime()
        self.addCleanup(rt_fresh.shutdown)
        d3 = notifications.NotificationDispatcher(
            self.path, sender=None, wecom_client=self.client, wecom_settings=self.cfg,
            rules_getter=lambda: self.rules, cover_runtime=rt_fresh,
        )
        await d3._process_wecom_due(self.now + 10)
        self.assertEqual(len(self.uploads), 1)
        self.assertEqual(len(self.sends), 2)
        self.assertEqual(
            self.sends[1]["news"]["articles"][0]["picurl"],
            json.loads(fx._cover_markup())["wecom"]["picurl"],
        )
        self.assertEqual(self.row()["status"], "sent")


class DReservationRecheckTests(V1118Base):
    async def test_d1_hot_close_and_d2_cancel_after_reservation(self):
        self.queue()
        original = notifications.reserve_wecom_cover_quota
        changed = []

        def close_reserve(*args, **kwargs):
            result = original(*args, **kwargs)
            self.rules = fx._cover_rules("off")
            changed.append(True)
            return result

        with mock.patch.object(notifications, "reserve_wecom_cover_quota", side_effect=close_reserve):
            await self.send()
        self.assertTrue(changed)
        self.assertEqual(len(self.uploads), 0)
        self.assertEqual(len(self.sends), 1)
        self.assertEqual(self.sends[0]["msgtype"], "news")
        self.assertEqual(self.quota_usage()["daily_used"], 1)
        self.assertEqual(self.quota_usage()["monthly_used"], 1)

        # Cancel during reservation: no upload, no fallback send, row cancelled.
        tmp = Path(tempfile.mkdtemp(prefix="dm49-d2-"))
        self.addCleanup(lambda p=tmp: __import__("shutil").rmtree(p, True))
        self.path = str(tmp / "d2.db")
        db.init_db(self.path)
        self.sends.clear(); self.uploads.clear()
        self.rules = fx._cover_rules()
        self.cfg = fx._settings(tmp, db_path=self.path)
        self.d = notifications.NotificationDispatcher(
            self.path, sender=None, wecom_client=self.client, wecom_settings=self.cfg,
            rules_getter=lambda: self.rules, cover_runtime=self.rt,
        )
        q = self.queue()

        def cancel_reserve(*args, **kwargs):
            result = original(*args, **kwargs)
            with closing(db.connect(self.path)) as c:
                c.execute("UPDATE notify_queue SET status='cancelled', claimed_at=NULL WHERE id=?", (q,))
                c.commit()
            return result

        with mock.patch.object(notifications, "reserve_wecom_cover_quota", side_effect=cancel_reserve):
            await self.send()
        self.assertEqual(self.uploads, [])
        self.assertEqual(self.sends, [])
        self.assertEqual(self.row()["status"], "cancelled")
        self.assertEqual(self.quota_usage()["daily_used"], 1)

    async def test_d3_cross_month_or_lowered_cap_rejects_reserved_upload(self):
        from datetime import datetime, timedelta, timezone

        original = notifications.reserve_wecom_cover_quota
        bjt = timezone(timedelta(hours=8))
        # 23:59:50 on Dec 31 Beijing time: reservation lands in December, the
        # final pre-POST check crosses into January while the row is still valid.
        boundary = int(datetime(2026, 12, 31, 23, 59, 50, tzinfo=bjt).timestamp())
        self.use_db("d3a")
        self.now = boundary
        wall = {"now": float(boundary + 5)}

        def cross_month(*args, **kwargs):
            result = original(*args, **kwargs)
            wall["now"] += 10
            return result

        self.queue()
        self.d._cover_wall_clock = lambda: int(wall["now"])
        with mock.patch.object(notifications, "reserve_wecom_cover_quota", side_effect=cross_month):
            await self.send()
        self.assertEqual(self.uploads, [])
        self.assertEqual(len(self.sends), 1)
        self.assertEqual(self.sends[0]["msgtype"], "news")
        self.assertEqual(self.sends[0]["news"]["articles"][0]["picurl"],
                         json.loads(fx._cover_markup())["wecom"]["picurl"])
        self.assertEqual(self.row()["status"], "sent")
        # Reserved old-period quota remains conservatively in December.
        old_usage = db.get_wecom_cover_quota_usage(
            self.path, corp_fingerprint=wecom.wecom_corp_fingerprint(fx.CORP), now=boundary + 5,
        )
        self.assertEqual((old_usage["daily_used"], old_usage["monthly_used"]), (1, 1))
        new_usage = db.get_wecom_cover_quota_usage(
            self.path, corp_fingerprint=wecom.wecom_corp_fingerprint(fx.CORP), now=boundary + 20,
        )
        self.assertEqual((new_usage["daily_used"], new_usage["monthly_used"]), (0, 0))

        # Lower cap below already-used count -> reject upload, send original once.
        self.use_db("d3b")
        self.rules = fx._cover_rules("poster_v2", 10, 20)
        self.d.rules_getter = lambda: self.rules
        fp = wecom.wecom_corp_fingerprint(fx.CORP)
        self.assertTrue(db.reserve_wecom_cover_quota(
            self.path, corp_fingerprint=fp, now=self.now, daily_cap=10, monthly_cap=20,
        )["reserved"])
        self.queue()

        def lower_cap(*args, **kwargs):
            result = original(*args, **kwargs)
            self.rules = fx._cover_rules("poster_v2", 1, 20)
            return result

        with mock.patch.object(notifications, "reserve_wecom_cover_quota", side_effect=lower_cap):
            await self.send()
        self.assertEqual(self.uploads, [])
        self.assertEqual(len(self.sends), 1)
        self.assertEqual(self.sends[0]["msgtype"], "news")
        self.assertEqual(self.sends[0]["news"]["articles"][0]["picurl"],
                         json.loads(fx._cover_markup())["wecom"]["picurl"])
        self.assertEqual(self.quota_usage()["daily_used"], 2)

    async def test_d4_last_quota_usable_and_corrupt_after_reserve_rejected(self):
        self.rules = fx._cover_rules("poster_v2", 1, 1)
        self.queue()
        await self.send()
        self.assertEqual(len(self.uploads), 1)
        self.assertEqual(len(self.sends), 1)
        self.assertEqual(self.sends[0]["news"]["articles"][0]["picurl"], HOSTED)
        self.assertEqual((self.quota_usage()["daily_used"], self.quota_usage()["monthly_used"]), (1, 1))

        tmp = Path(tempfile.mkdtemp(prefix="dm49-d4-"))
        self.addCleanup(lambda p=tmp: __import__("shutil").rmtree(p, True))
        self.path = str(tmp / "d4.db")
        db.init_db(self.path)
        self.sends.clear(); self.uploads.clear()
        self.rules = fx._cover_rules("poster_v2", 5, 20)
        self.cfg = fx._settings(tmp, db_path=self.path)
        self.d = notifications.NotificationDispatcher(
            self.path, sender=None, wecom_client=self.client, wecom_settings=self.cfg,
            rules_getter=lambda: self.rules, cover_runtime=self.rt,
        )
        original = notifications.reserve_wecom_cover_quota

        def corrupt_after(*args, **kwargs):
            result = original(*args, **kwargs)
            with closing(db.connect(self.path)) as c:
                c.execute("UPDATE alert_dedup SET last_unit_price=NULL WHERE dedup_key LIKE 'wecom_cover_%'")
                c.commit()
            return result

        # Fresh runtime for this DB.
        self.rt = wp.WeComCoverRuntime()
        self.addCleanup(self.rt.shutdown)
        self.d = notifications.NotificationDispatcher(
            self.path, sender=None, wecom_client=self.client, wecom_settings=self.cfg,
            rules_getter=lambda: self.rules, cover_runtime=self.rt,
        )
        self.queue()
        with mock.patch.object(notifications, "reserve_wecom_cover_quota", side_effect=corrupt_after):
            await self.send()
        self.assertEqual(self.uploads, [])
        self.assertEqual(len(self.sends), 1)
        self.assertEqual(self.sends[0]["msgtype"], "news")
        self.assertEqual(self.sends[0]["news"]["articles"][0]["picurl"],
                         json.loads(fx._cover_markup())["wecom"]["picurl"])
        with closing(db.connect(self.path)) as c:
            val = c.execute("SELECT last_unit_price FROM alert_dedup WHERE dedup_key LIKE 'wecom_cover_day:%'").fetchone()[0]
        self.assertIsNone(val)

    async def test_d5_cancel_after_upload_in_flight_no_send(self):
        self.use_db("d5")
        self.queue()
        started = asyncio.Event()
        release = asyncio.Event()
        uploaded = []

        async def slow_upload(data, **kwargs):
            pre = kwargs.get("pre_post_check")
            if pre is not None:
                changed = pre()
                if asyncio.iscoroutine(changed):
                    changed = await changed
                if changed:
                    return {"category": "cancelled", "reason": changed}
            started.set()
            await release.wait()
            uploaded.append(len(data))
            return {"category": "ok", "reason": "", "url": HOSTED}

        self.client.upload_image = slow_upload
        task = asyncio.create_task(self.send())
        try:
            await asyncio.wait_for(started.wait(), timeout=2.0)
            with closing(db.connect(self.path)) as c:
                c.execute(
                    "UPDATE notify_queue SET status='cancelled', last_error='operator_cancelled' "
                    "WHERE kind LIKE 'wecom:%'"
                )
                c.commit()
            release.set()
            await asyncio.wait_for(task, timeout=2.0)
        finally:
            release.set()
            if not task.done():
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)
        self.assertEqual(len(uploaded), 1)
        self.assertEqual(self.sends, [])
        row = self.row()
        self.assertEqual(row["status"], "cancelled")
        self.assertEqual(row["last_error"], "operator_cancelled")
        # Reservation is conservative: the started upload consumes both counters.
        self.assertEqual(
            (self.quota_usage()["daily_used"], self.quota_usage()["monthly_used"]),
            (1, 1),
        )

    async def test_d6_cancel_before_upload_token_refresh_aborts_second_post(self):
        self.use_db("d6")
        self.queue()
        self.change = "upload-token-expire-cancel"
        await self.send()
        self.assertEqual(len(self.uploads), 1)
        self.assertEqual(self.sends, [])
        row = self.row()
        self.assertEqual(row["status"], "cancelled")
        self.assertEqual(row["last_error"], "operator_cancelled")
        self.assertEqual(
            (self.quota_usage()["daily_used"], self.quota_usage()["monthly_used"]),
            (1, 1),
        )


class PosterAndUploadBoundaryTests(V1118Base):
    def test_e1_unit_suffix_rules_and_symbol_preservation(self):
        missing = fx._snapshot(
            cash_total_cents=None, effective_total_cents=None, rebate_cash_cents=None,
            order_total_known=0, standard_unit_label="", partial_unit_suffix="",
            effective_unit_price=3.49,
        )
        self.assertIsNone(wp.build_wecom_poster_spec(missing, "normal"))
        for bad_label in ("", " ", "/", "元/", "元", "---"):
            missing_bad = fx._snapshot(
                cash_total_cents=None, effective_total_cents=None, rebate_cash_cents=None,
                order_total_known=0, standard_unit_label=bad_label, partial_unit_suffix="",
                effective_unit_price=3.49,
            )
            self.assertIsNone(wp.build_wecom_poster_spec(missing_bad, "normal"), bad_label)
        with_total = fx._snapshot(
            cash_total_cents=3990, effective_total_cents=3490, rebate_cash_cents=500,
            standard_unit_label="元", effective_unit_price=3.49,
        )
        spec_total = wp.build_wecom_poster_spec(with_total, "normal")
        self.assertIsNotNone(spec_total)
        self.assertEqual(spec_total["price_big"], "实付 ¥39.90")
        self.assertEqual(spec_total["unit_price"], "")
        self.assertNotIn("¥3.49", json.dumps(spec_total, ensure_ascii=False))
        valid = fx._snapshot()
        self.assertEqual(wp.build_wecom_poster_spec(valid, "normal")["unit_price"], "¥3.49/斤")

        cases = [
            ("组合5+1装", "5+1包，共6包", ("5+1包", "共6包")),
            ("组合2＋1件", "5kg×4", ("5kg×4", "")),
            ("组合2~3包", "≥2件", ("≥2件", "")),
        ]
        for brand, spec_summary, expected in cases:
            snap = fx._snapshot(series_or_product=brand, spec_summary=spec_summary)
            spec = wp.build_wecom_poster_spec(snap, "normal")
            self.assertIsNotNone(spec)
            self.assertNotIn("51", spec["brand_title"])
            self.assertEqual((spec["spec_left"], spec["spec_right"]), expected)
            raw = f" {spec['brand_title']} {spec['spec_left']} {spec['spec_right']} "
            self.assertEqual(wp.sanitize_poster_text(raw), wp.sanitize_poster_text(wp.sanitize_poster_text(raw)))
        self.assertNotIn("51", wp.sanitize_poster_text("5🚀1"))

    def test_e2_renderer_receives_preserved_symbol_text(self):
        snap = fx._snapshot(series_or_product="组合5+1装", spec_summary="5+1包，共6包")
        spec = wp.build_wecom_poster_spec(snap, "normal")
        drawn = []
        original = wp._draw_text_top_left

        def capture(draw, x, y, text, font, **kwargs):
            drawn.append(text)
            return original(draw, x, y, text, font, **kwargs)

        with mock.patch.object(wp, "_draw_text_top_left", side_effect=capture):
            out = wp.render_wecom_poster(spec, fx._jpeg())
        self.assertIsNotNone(out)
        joined = " | ".join(drawn)
        self.assertIn("组合5+1装", joined)
        self.assertIn("5+1包", joined)
        self.assertIn("共6包", joined)
        self.assertNotIn("51", joined.replace("5+1", ""))

    def test_e3_old_ambiguous_bare_price_spec_not_rendered_and_key_revised(self):
        spec = wp.build_wecom_poster_spec(fx._snapshot(), "normal")
        bare = dict(spec)
        bare["price_big"] = "¥3.49"
        bare["unit_price"] = ""
        self.assertIsNone(wp.render_wecom_poster(bare, fx._jpeg()))
        self.assertIsNotNone(wp.render_wecom_poster(spec, fx._jpeg()))
        k1 = wp.poster_cache_key(binding="b", provider="p", image_bytes=fx._jpeg(), spec=spec)
        spec2 = dict(spec); spec2["price_big"] = "实付 ¥40.00"
        k2 = wp.poster_cache_key(binding="b", provider="p", image_bytes=fx._jpeg(), spec=spec2)
        self.assertNotEqual(k1, k2)
        self.assertTrue(wp.POSTER_RENDER_REVISION)

    async def test_f_stream_prefix_verification_cases(self):
        class TrackingStream(httpx.AsyncByteStream):
            def __init__(self, chunks, on_yield=None):
                self.chunks = chunks
                self.on_yield = on_yield
                self.read = 0
                self.closed = False

            async def __aiter__(self):
                for chunk in self.chunks:
                    self.read += len(chunk)
                    if self.on_yield is not None:
                        self.on_yield()
                    yield chunk

            async def aclose(self):
                self.closed = True

        def build(stream, *, headers, token="tok", paths=None, seen_headers=None):
            paths = paths if paths is not None else []
            seen_headers = seen_headers if seen_headers is not None else []

            def handler(req):
                paths.append((req.method, str(req.url)))
                if req.method == "GET" and req.url.host == "wework.qpic.cn":
                    seen_headers.append(dict(req.headers))
                    return httpx.Response(200, headers=headers, stream=stream)
                if req.url.path.endswith("/gettoken"):
                    return httpx.Response(
                        200, json={"errcode": 0, "access_token": token, "expires_in": 7200}
                    )
                if req.url.path.endswith("/media/uploadimg"):
                    return httpx.Response(
                        200, json={"errcode": 0, "url": "http://wework.qpic.cn/wwpic3az/a/0"}
                    )
                return httpx.Response(404)

            client = fx.WeComClient(
                corp_id=fx.CORP, agent_id=fx.AGENT, secret=fx.SECRET, to_users=fx.USERS,
                transport=httpx.MockTransport(handler), resolver=lambda _: ["93.184.216.34"],
            )
            self.addAsyncCleanup(client.aclose)
            return client, paths, seen_headers

        # 1) Large Content-Length + missing length; fragmented magic stops early,
        # closes the response, and never uses plain HTTP / credentials.
        for extra_headers in (
            {"content-type": "image/jpeg", "content-length": "999999"},
            {"content-type": "image/jpeg"},
        ):
            stream = TrackingStream([b"\xff", b"\xd8\xff", b"x" * 10000])
            client, paths, seen_headers = build(stream, headers=extra_headers)
            res = await client.upload_image(fx._jpeg(), timeout=2.0)
            self.assertEqual(res["category"], "ok", extra_headers)
            self.assertEqual(res["url"], "https://wework.qpic.cn/wwpic3az/a/0")
            self.assertEqual(stream.read, 3)
            self.assertTrue(stream.closed)
            self.assertFalse(any(str(url).startswith("http://") for _m, url in paths))
            for hdrs in seen_headers:
                lower = {k.lower() for k in hdrs}
                self.assertNotIn("authorization", lower)
                self.assertNotIn("cookie", lower)
                self.assertNotIn("access_token", "".join(str(v) for v in hdrs.values()))

        # 2) Oversized single chunk with valid JPEG prefix is accepted.
        big = TrackingStream([b"\xff\xd8\xff" + b"0" * 70000])
        client, paths, _ = build(big, headers={"content-type": "image/jpeg"})
        res = await client.upload_image(fx._jpeg(), timeout=2.0)
        self.assertEqual(res["category"], "ok")
        self.assertEqual(big.read, 70003)
        self.assertTrue(big.closed)

        # 3) Fake MIME / truncated magic rejected.
        for stream_case, headers in (
            (TrackingStream([b"\xff\xd8\xff" + b"0" * 100]), {"content-type": "image/png"}),
            (TrackingStream([b"\xff\xd8"]), {"content-type": "image/jpeg"}),
        ):
            client, _paths, _ = build(stream_case, headers=headers)
            out = await client.upload_image(fx._jpeg(), timeout=2.0)
            self.assertNotEqual(out["category"], "ok")
            self.assertTrue(stream_case.closed)

        # Redirect is rejected without following the Location target.
        redirect_paths = []

        def h_redirect(req, paths=redirect_paths):
            paths.append((req.method, str(req.url)))
            if req.url.path.endswith("/gettoken"):
                return httpx.Response(200, json={"errcode": 0, "access_token": "tok", "expires_in": 7200})
            if req.url.path.endswith("/media/uploadimg"):
                return httpx.Response(200, json={"errcode": 0, "url": "http://wework.qpic.cn/wwpic3az/c/0"})
            if req.url.host == "wework.qpic.cn":
                return httpx.Response(302, headers={"location": "https://evil.example/x"})
            return httpx.Response(404)

        c3 = fx.WeComClient(
            corp_id=fx.CORP, agent_id=fx.AGENT, secret=fx.SECRET, to_users=fx.USERS,
            transport=httpx.MockTransport(h_redirect), resolver=lambda _: ["93.184.216.34"],
        )
        self.addAsyncCleanup(c3.aclose)
        out = await c3.upload_image(fx._jpeg(), timeout=2.0)
        self.assertEqual(out["category"], "ambiguous")
        self.assertEqual(out["reason"], "wecom_cover_https_verify_failed")
        self.assertFalse(any("evil.example" in str(u) for _m, u in redirect_paths))

        # 4) Deadline exceeded during streaming aborts/closes cleanly; already
        # expired helper deadline is rejected before any request.
        clock = fx.FakeClock(100.0)
        def tick():
            clock.value += 5.0
        timed = TrackingStream([b"\xff", b"\xd8", b"\xff", b"x" * 100], on_yield=tick)
        seen = []
        def h_timed(req):
            seen.append((req.method, str(req.url)))
            if req.url.path.endswith("/gettoken"):
                return httpx.Response(200, json={"errcode": 0, "access_token": "tok", "expires_in": 7200})
            if req.url.path.endswith("/media/uploadimg"):
                return httpx.Response(200, json={"errcode": 0, "url": "http://wework.qpic.cn/wwpic3az/d/0"})
            return httpx.Response(200, headers={"content-type": "image/jpeg"}, stream=timed)
        c4 = fx.WeComClient(
            corp_id=fx.CORP, agent_id=fx.AGENT, secret=fx.SECRET, to_users=fx.USERS,
            transport=httpx.MockTransport(h_timed), resolver=lambda _: ["93.184.216.34"],
            clock=clock,
        )
        self.addAsyncCleanup(c4.aclose)
        out = await c4.upload_image(fx._jpeg(), timeout=2.0)
        self.assertNotEqual(out["category"], "ok")
        self.assertEqual(out["reason"], "wecom_cover_https_verify_failed")
        self.assertTrue(timed.closed)
        seen.clear()
        self.assertFalse(await c4._verify_hosted_cover_https(
            "https://wework.qpic.cn/wwpic3az/a/0", deadline=clock.value - 1.0, clock=clock,
        ))
        self.assertEqual(seen, [])


class QuotaAndInjectionTests(V1118Base):
    def test_g1_g2_corrupt_quota_matrix_and_readonly(self):
        fp = wecom.wecom_corp_fingerprint(fx.CORP)
        day_key = f"wecom_cover_day:{fp}:{db._beijing_day_str(self.now)}"
        month_key = f"wecom_cover_month:{fp}:{db._beijing_day_str(self.now)[:7]}"
        # Missing keys -> known 0.
        usage0 = self.quota_usage()
        self.assertTrue(usage0["quota_known"])
        self.assertEqual((usage0["daily_used"], usage0["monthly_used"]), (0, 0))
        # Cell-level parser rejects every non-integer / negative / non-finite /
        # wrong-type input directly (SQLite REAL affinity would coerce "1").
        for bad_value in (None, True, False, -1, 1.5, "1", "abc", float("nan"),
                          float("inf"), float("-inf"), b"1", [], {}):
            with self.subTest(cell=bad_value):
                with self.assertRaises((TypeError, ValueError)):
                    db._cover_quota_count(bad_value)
        for side in ("day", "month"):
            for bad in (None, -1, 1.5, "1px", "abc"):
                with self.subTest(side=side, bad=bad):
                    with closing(db.connect(self.path)) as c:
                        c.execute("DELETE FROM alert_dedup WHERE dedup_key IN (?, ?)", (day_key, month_key))
                        target = day_key if side == "day" else month_key
                        other = month_key if side == "day" else day_key
                        c.execute(
                            "INSERT INTO alert_dedup (dedup_key,last_unit_price,last_pushed_at) VALUES (?,?,?)",
                            (other, 1, self.now),
                        )
                        c.execute(
                            "INSERT INTO alert_dedup (dedup_key,last_unit_price,last_pushed_at) VALUES (?,?,?)",
                            (target, bad, self.now),
                        )
                        c.commit()
                    usage = self.quota_usage()
                    self.assertFalse(usage["quota_known"], (side, bad))
                    self.assertIsNone(usage["daily_used"], (side, bad))
                    self.assertIsNone(usage["monthly_used"], (side, bad))
                    decision = db.reserve_wecom_cover_quota(
                        self.path, corp_fingerprint=fp, now=self.now,
                        daily_cap=5, monthly_cap=5,
                    )
                    self.assertFalse(decision["reserved"], (side, bad, decision))
                    self.assertEqual(decision["reason"], "quota_uncertain")
                    with closing(db.connect(self.path)) as c:
                        stored_target = c.execute(
                            "SELECT last_unit_price FROM alert_dedup WHERE dedup_key=?", (target,)
                        ).fetchone()[0]
                        stored_other = c.execute(
                            "SELECT last_unit_price FROM alert_dedup WHERE dedup_key=?", (other,)
                        ).fetchone()[0]
                    self.assertEqual(stored_target, bad)
                    self.assertEqual(stored_other, 1)
        # Both sides corrupt: still rejected and untouched.
        with closing(db.connect(self.path)) as c:
            c.execute("DELETE FROM alert_dedup WHERE dedup_key IN (?, ?)", (day_key, month_key))
            c.execute(
                "INSERT INTO alert_dedup (dedup_key,last_unit_price,last_pushed_at) VALUES (?,?,?)",
                (day_key, -2, self.now),
            )
            c.execute(
                "INSERT INTO alert_dedup (dedup_key,last_unit_price,last_pushed_at) VALUES (?,?,?)",
                (month_key, 2.5, self.now),
            )
            c.commit()
        self.assertFalse(self.quota_usage()["quota_known"])
        self.assertEqual(
            db.reserve_wecom_cover_quota(
                self.path, corp_fingerprint=fp, now=self.now,
                daily_cap=5, monthly_cap=5,
            )["reason"],
            "quota_uncertain",
        )
        with closing(db.connect(self.path)) as c:
            self.assertEqual(
                {
                    r["dedup_key"]: r["last_unit_price"]
                    for r in c.execute(
                        "SELECT dedup_key,last_unit_price FROM alert_dedup WHERE dedup_key IN (?,?)",
                        (day_key, month_key),
                    ).fetchall()
                },
                {day_key: -2.0, month_key: 2.5},
            )
        # SQLite REAL integer-valued 0.0 / 1.0 accepted; missing side defaults 0.
        with closing(db.connect(self.path)) as c:
            c.execute("DELETE FROM alert_dedup WHERE dedup_key IN (?, ?)", (day_key, month_key))
            c.execute(
                "INSERT INTO alert_dedup (dedup_key,last_unit_price,last_pushed_at) VALUES (?,?,?)",
                (day_key, 1.0, self.now),
            )
            c.commit()
        usage = self.quota_usage()
        self.assertTrue(usage["quota_known"])
        self.assertEqual((usage["daily_used"], usage["monthly_used"]), (1, 0))
        decision = db.reserve_wecom_cover_quota(
            self.path, corp_fingerprint=fp, now=self.now,
            daily_cap=2, monthly_cap=2,
        )
        self.assertTrue(decision["reserved"])
        self.assertEqual((decision["daily_used"], decision["monthly_used"]), (2, 1))

    async def test_g3_healthz_reports_unknown_quota_as_null(self):
        from fastapi.testclient import TestClient

        rules_path = self.root / "rules.yaml"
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
        with TestClient(app_obj) as client:
            with closing(db.connect(self.path)) as c:
                c.execute("DELETE FROM alert_dedup WHERE dedup_key LIKE 'wecom_cover_%'")
                fp = wecom.wecom_corp_fingerprint(fx.CORP)
                day = db._beijing_day_str(int(app_obj.state.started_at) if hasattr(app_obj.state, "started_at") else self.now)
                # Use server "now" via a corrupt row for a broad set of current keys:
                # seed both today's key for the configured corp and let endpoint read it.
                now_srv = int(time.time())
                day = db._beijing_day_str(now_srv)
                c.execute(
                    "INSERT INTO alert_dedup (dedup_key,last_unit_price,last_pushed_at) VALUES (?,?,?)",
                    (f"wecom_cover_day:{fp}:{day}", None, now_srv),
                )
                c.commit()
            body = client.get("/healthz").json()
            cover = body["wecom_cover"]
            self.assertEqual(cover["mode"], "poster_v2")
            self.assertFalse(cover["quota_known"])
            self.assertIsNone(cover["daily_used"])
            self.assertIsNone(cover["monthly_used"])
            self.assertIsNone(cover["daily"]["used"])
            self.assertIsNone(cover["monthly"]["used"])

    def test_g4_cap_one_contention_and_valid_new_period_zero(self):
        fp = "a" * 24

        def attempt():
            return db.reserve_wecom_cover_quota(
                self.path, corp_fingerprint=fp, now=self.now,
                daily_cap=1, monthly_cap=10,
            )

        import concurrent.futures

        with concurrent.futures.ThreadPoolExecutor(max_workers=10) as pool:
            results = list(pool.map(lambda _: attempt(), range(10)))
        self.assertEqual(sum(1 for r in results if r.get("reserved")), 1)
        usage = db.get_wecom_cover_quota_usage(self.path, corp_fingerprint=fp, now=self.now)
        self.assertEqual((usage["daily_used"], usage["monthly_used"]), (1, 1))
        next_month = self.now + 40 * 86400
        usage2 = db.get_wecom_cover_quota_usage(self.path, corp_fingerprint=fp, now=next_month)
        self.assertTrue(usage2["quota_known"])
        self.assertEqual((usage2["daily_used"], usage2["monthly_used"]), (0, 0))

    def test_h_identity_for_empty_injected_store_cache_and_runtime(self):
        store = wp.PendingCoverBytesStore()
        cache = wp.WeComCoverUrlCache()
        rt_both = wp.WeComCoverRuntime(store=store, cache=cache)
        self.addCleanup(rt_both.shutdown)
        self.assertIs(rt_both.pending_store, store)
        self.assertIs(rt_both.cache, cache)
        rt_store = wp.WeComCoverRuntime(store=store)
        self.addCleanup(rt_store.shutdown)
        self.assertIs(rt_store.pending_store, store)
        self.assertIsNot(rt_store.cache, cache)
        rt_cache = wp.WeComCoverRuntime(cache=cache)
        self.addCleanup(rt_cache.shutdown)
        self.assertIs(rt_cache.cache, cache)
        self.assertIsNot(rt_cache.pending_store, store)
        rt_default = wp.WeComCoverRuntime()
        self.addCleanup(rt_default.shutdown)
        self.assertIsInstance(rt_default.pending_store, wp.PendingCoverBytesStore)
        self.assertIsInstance(rt_default.cache, wp.WeComCoverUrlCache)
        # Empty injected objects survive dispatcher construction and shared use.
        d1 = notifications.NotificationDispatcher(
            self.path, sender=None, pending_cover_bytes=store, wecom_cover_cache=cache,
            wecom_client=self.client, wecom_settings=self.cfg,
        )
        self.addCleanup(d1._cover_runtime.shutdown)
        self.assertIs(d1.pending_cover_bytes, store)
        self.assertIs(d1.wecom_cover_cache, cache)
        self.assertIs(d1._cover_runtime.pending_store, store)
        self.assertIs(d1._cover_runtime.cache, cache)
        d2 = notifications.NotificationDispatcher(
            self.path, sender=None, cover_runtime=rt_both,
            wecom_client=self.client, wecom_settings=self.cfg,
        )
        self.assertIs(d2.pending_cover_bytes, store)
        self.assertIs(d2.wecom_cover_cache, cache)
        self.assertIs(d2._cover_runtime, rt_both)
        # Main production injection chain uses one runtime identity.
        self.assertIs(self.d.pending_cover_bytes, self.rt.pending_store)
        self.assertIs(self.d.wecom_cover_cache, self.rt.cache)

    def test_h2_production_wiring_identity_and_shared_shutdown(self):
        from fastapi.testclient import TestClient

        rules_path = self.root / "identity_rules.yaml"
        rules_path.write_text(
            'version: "2"\nwecom_cover_mode: "poster_v2"\n'
            "wecom_cover_daily_cap: 5\nwecom_cover_monthly_cap: 5\n",
            encoding="utf-8",
        )
        db2 = str(self.root / "identity.db")
        db.init_db(db2)
        settings = fx._settings(
            self.root, db_path=db2, rules_path=str(rules_path),
            tg_bot_token="", tg_allowed_chat_id=None,
        )
        app_obj = main.create_app(
            settings, deepseek_client=None, xianbao_client=None,
            xianbao_public=None, media_fetcher=None, wecom_client=None,
        )
        with TestClient(app_obj):
            runtime = app_obj.state.wecom_cover_runtime
            disp = app_obj.state.dispatcher
            self.assertIs(disp._cover_runtime, runtime)
            self.assertIs(app_obj.state.pending_cover_bytes, runtime.pending_store)
            self.assertIs(app_obj.state.wecom_cover_cache, runtime.cache)
            self.assertIs(disp.pending_cover_bytes, runtime.pending_store)
            self.assertIs(disp.wecom_cover_cache, runtime.cache)
            self.assertIs(disp._cover_inflight, runtime.cache.inflight)
        # Lifespan shutdown plus repeated shutdown stays safe/idempotent.
        runtime.shutdown()
        runtime.shutdown()
        self.assertIs(runtime.pending_store, app_obj.state.pending_cover_bytes)
        self.assertIs(runtime.cache, app_obj.state.wecom_cover_cache)


if __name__ == "__main__":
    unittest.main()
