"""v1.1.19 regression tests: image policy, recipients, cover decisions, poster text and HTTPS probe."""
from __future__ import annotations

import asyncio
import io
import json
import sqlite3
import time
import unittest
from contextlib import closing
from pathlib import Path
from unittest import mock
from urllib.parse import urlencode

import httpx
from PIL import Image, ImageDraw

try:
    from tests import test_phase48 as fx
except Exception:  # unittest discover puts tests/ on sys.path
    import test_phase48 as fx  # type: ignore

try:
    from tests import test_phase49 as p49
except Exception:
    import test_phase49 as p49  # type: ignore

from app import db, main, media_fetcher as media, notifications as nt, wecom, wecom_poster as wp
from app.adapters.xianbao import parse_xianbao_payload, resolve_image_access
from app.payload_parse import parse_webhook_payload
from app.wecom_poster import build_wecom_poster_spec, render_wecom_poster

HOSTED = p49.HOSTED
GD = p49.GD
TUTORIAL = p49.TUTORIAL
STANDARD = p49.STANDARD
OTHER = p49.OTHER
CONFLICT = p49.CONFLICT
ORDER_CN = GD + "w/800/h/800/订单截图.jpg"
ORDER_CN_ENC = GD + "w/800/h/800/%E8%AE%A2%E5%8D%95%E6%88%AA%E5%9B%BE.jpg"
RECEIPT_Q = GD + "w/800/h/800/cover.jpg?type=receipt"
QR_Q = GD + "w/800/h/800/cover.jpg?kind=qr"
PAYMENT_EN = GD + "w/800/h/800/payment-proof.jpg"
PRIVATE_EN = GD + "w/800/h/800/private-screenshot.png"
PROXY_QR = (
    "https://img01.sogoucdn.com/net/a/04/link?url="
    "https%3A%2F%2Fy.zdmimg.com%2Fdemo.jpg%3Fkind%3Dqr"
)


class ImagePolicyFormalTests(p49.V1118Base):
    async def test_a01_shared_parser_ingress_forms_and_queue_recovery(self):
        # JSON object / JSON string / nested object / repeated form fields / text.
        payload = {"title": "示例 大米 500g 29.9元", "images": [TUTORIAL, STANDARD]}
        as_json = parse_webhook_payload(json.dumps(payload, ensure_ascii=False), "application/json")
        as_json_str = parse_webhook_payload(json.dumps(json.dumps(payload, ensure_ascii=False)), "application/json")
        as_nested = parse_webhook_payload(
            json.dumps({"data": payload}, ensure_ascii=False), "application/json"
        )
        body = urlencode(
            {"title": payload["title"], "images": [TUTORIAL, STANDARD]}, doseq=True
        )
        as_form = parse_webhook_payload(body, "application/x-www-form-urlencoded")
        self.assertEqual(as_form["images"], [TUTORIAL, STANDARD])
        self.assertEqual(as_json_str, payload)
        self.assertEqual(as_nested, {"data": payload})
        for parsed in (as_json, as_json_str, as_nested):
            inner = parsed.get("data", parsed)
            deal = parse_xianbao_payload(inner)
            self.assertIn(STANDARD, deal.images)
            self.assertEqual(deal.image_provenance["policies"][STANDARD], "upload")
            self.assertEqual(deal.image_provenance["policies"][TUTORIAL], "blocked")
        form_deal = parse_xianbao_payload(as_form, raw_text=body)
        self.assertIn(STANDARD, form_deal.images)
        self.assertEqual(form_deal.image_provenance["policies"][STANDARD], "upload")
        self.assertEqual(form_deal.image_provenance["policies"][TUTORIAL], "blocked")
        text_parsed = parse_webhook_payload("plain title only " + STANDARD, "text/plain")
        self.assertIn("text", text_parsed)

        # Queue recovery parses raw form bodies with repeated fields intact.
        eid = self.insert_raw_event({}, main_url=STANDARD)
        with closing(db.connect(self.path)) as c:
            c.execute(
                "UPDATE event_log SET raw_payload=? WHERE id=?",
                (body, eid),
            )
            c.commit()
            row = dict(c.execute("SELECT * FROM event_log WHERE id=?", (eid,)).fetchone())
        restored = main._deal_from_event_row(row)
        self.assertIn(STANDARD, restored.images)
        self.assertEqual(restored.image_provenance["policies"][STANDARD], "upload")
        self.assertEqual(restored.image_provenance["policies"][TUTORIAL], "blocked")

        # End-to-end form positive: upload once, send once, status sent.
        normal_insert = fx.insert_event

        def save_form(*args, **kw):
            fields = json.loads(kw["deal"].raw_payload)
            form_body = urlencode(fields, doseq=True)
            kw["deal"] = parse_xianbao_payload(
                main._parse_payload(form_body, "application/x-www-form-urlencoded"),
                raw_text=form_body,
            )
            return normal_insert(*args, **kw)

        with mock.patch.object(fx, "insert_event", side_effect=save_form):
            out_form = await self.pipeline([STANDARD])
        self.assertEqual(
            (out_form["row"]["status"], len(out_form["uploads"]), len(out_form["sends"])),
            ("sent", 1, 1),
            out_form["row"]["last_error"],
        )
        self.assertEqual(out_form["sends"][0]["msgtype"], "news")
        self.assertEqual(out_form["sends"][0]["news"]["articles"][0]["picurl"], HOSTED)

        self.use_db("a01json")
        out_json = await self.pipeline([STANDARD])
        self.assertEqual(
            (out_json["row"]["status"], len(out_json["uploads"]), len(out_json["sends"])),
            ("sent", 1, 1),
        )

    async def test_a02_independent_article_image_not_vetoed_by_unrelated_webhook_image(self):
        url = "https://y.zdmimg.com/demo_product.jpg"
        img = media.DownloadedImage(fx._jpeg(), "image/jpeg", 320, 320, url)
        ref = media.ArticleRef("smzdm", "900000001", "https://www.smzdm.com/p/900000001/")
        source = media.CardMedia(ref, "示例", main_image_url=url, product_image=img)
        with mock.patch.object(self.fetcher, "fetch_for_card", return_value=source):
            out = await self.pipeline(["https://img.example.com/unrelated.jpg"])
        self.assertEqual(out["initial_meta"]["picurl"], url)
        self.assertEqual(
            (out["row"]["status"], len(out["uploads"]), len(out["sends"])),
            ("sent", 1, 1),
            out["row"]["last_error"],
        )
        self.assertEqual(out["sends"][0]["msgtype"], "news")
        sent_pic = out["sends"][0]["news"]["articles"][0]["picurl"]
        self.assertIn(sent_pic, {url, HOSTED})
        policies = out["deal"].image_provenance.get("policies") or {}
        self.assertEqual(policies.get("https://img.example.com/unrelated.jpg"), "blocked")

    async def test_a02b_sogou_snapshot_unwrap_matches_queued_official_image(self):
        from urllib.parse import quote

        inner = "https://y.zdmimg.com/202612/30/demo_product.jpg"
        other = "https://y.zdmimg.com/202612/30/other_product.jpg"
        proxy = "https://img01.sogoucdn.com/net/a/04/link?url=" + quote(inner, safe="")
        proxy_other = "https://img01.sogoucdn.com/net/a/04/link?url=" + quote(other, safe="")
        raw_payload = json.dumps({"title": "demo", "images": [proxy]}, ensure_ascii=False)
        with closing(db.connect(self.path)) as c:
            cur = c.execute(
                "INSERT INTO event_log (source, raw_title, raw_payload, decision, reason, "
                "created_at, processing_status) VALUES ('xianbao_zdm','demo',?,'done','x',?,'done')",
                (raw_payload, self.now),
            )
            eid = int(cur.lastrowid)
            c.execute(
                "INSERT INTO card_snapshots (card_id, event_id, chat_id, source, post_id, brand, category, "
                "product_name, series_or_product, platform, card_kind, tier, standard_unit_label, "
                "effective_unit_price, order_total_known, main_image_url, detail_image_url, source_url, "
                "how_open, media_role, created_at, updated_at) VALUES (?, ?, 1, 'xianbao_zdm', ?, '示例牌', "
                "'米-东北大米', '示例牌 东北大米', '东北大米', '示例商城', 'deal', 'normal', '元/斤', "
                "3.49, 1, ?, '', 'https://www.smzdm.com/p/900000001/', 1, 'product', ?, ?)",
                (str(eid), eid, f"wb:{eid}", proxy, self.now, self.now),
            )
            c.commit()
        item = {"id": 1, "event_id": eid, "card_id": str(eid)}
        meta = {"picurl": inner}
        self.assertEqual(self.d._event_image_access_sync(item, meta), "upload")
        # A different official image not matching the snapshot unwrap is blocked.
        self.assertEqual(self.d._event_image_access_sync(item, {"picurl": other}), "blocked")
        # Wrong card id cannot borrow the same event snapshot.
        self.assertEqual(
            self.d._event_image_access_sync({"event_id": eid, "card_id": "other"}, {"picurl": inner}),
            "blocked",
        )
        # Snapshot pointing at a direct non-official image is not trusted.
        with closing(db.connect(self.path)) as c:
            c.execute(
                "UPDATE card_snapshots SET main_image_url=? WHERE event_id=? AND card_id=?",
                (STANDARD, eid, str(eid)),
            )
            c.commit()
        self.assertEqual(
            self.d._event_image_access_sync(item, {"picurl": proxy_other}), "blocked"
        )

    async def test_a03_transient_image_access_lock_defers_then_recovers(self):
        eid = self.insert_raw_event({"title": "demo", "images": [STANDARD]}, main_url=STANDARD)
        self.insert_news_row_for_event(eid, markup=fx._cover_markup())
        original = nt.connect
        hit = []

        def unavailable(*a, **kw):
            if not hit and kw.get("timeout") == 0.25:
                hit.append(True)
                raise sqlite3.OperationalError("database is locked")
            return original(*a, **kw)

        with mock.patch.object(nt, "connect", side_effect=unavailable):
            await self.send()
        self.assertEqual(hit, [True])
        row = self.row()
        self.assertNotEqual(row["status"], "cancelled")
        self.assertNotEqual(row["last_error"], "wecom_image_policy_blocked")
        self.assertEqual((len(self.uploads), len(self.sends)), (0, 0))
        self.assertIn(row["status"], ("pending", "sending"), row)
        if row["status"] == "pending":
            await self.send(int(row["next_retry_at"]) + 1)
        else:
            await self.d.aclose()
            d2 = nt.NotificationDispatcher(
                self.path, sender=None, wecom_client=self.client, wecom_settings=self.cfg,
                rules_getter=lambda: self.rules, cover_runtime=self.rt,
            )
            await d2._process_wecom_due(self.now + 400)
        self.assertEqual(len(self.sends), 1)
        self.assertEqual(self.row()["status"], "sent")

    async def test_a03b_staged_bytes_expire_original_link_no_refetch(self):
        clock = [0.0]
        self.rt.pending_store._clock = lambda: clock[0]
        self.d._cover_wall_clock = lambda: self.now + int(clock[0])
        self.queue()
        with mock.patch.object(nt, "poster_cache_key", side_effect=RuntimeError("synthetic")):
            await self.send()
        row = self.row()
        self.assertEqual((row["status"], len(self.uploads), len(self.sends)), ("pending", 0, 0))
        self.assertEqual(row["retry_count"], 1)
        self.assertGreaterEqual(int(row["next_retry_at"]) - self.now, 60)
        elapsed = int(row["next_retry_at"]) - self.now + 1
        clock[0] = elapsed
        await self.send(self.now + elapsed)
        row = self.row()
        self.assertEqual((row["status"], len(self.sends), len(self.uploads)), ("sent", 1, 0))
        self.assertEqual(self.sends[0]["msgtype"], "news")
        self.assertEqual(self.sends[0]["news"]["articles"][0]["picurl"], STANDARD)
        self.assertEqual(json.loads(row["reply_markup_json"])["_cover_decided"], 1)
        self.assertEqual(self.gets, [])
        self.assertEqual(len(self.rt.pending_store), 0)

    async def test_a04_tutorial_original_cannot_borrow_qualified_snapshot(self):
        async def run_case(label: str, *, spec: bool, fixed: bool, wrong_card: bool, missing_event: bool):
            self.use_db(f"a04{label}")
            raw = fx._cover_markup()
            meta = json.loads(raw)["wecom"]
            meta["picurl"] = TUTORIAL
            if fixed:
                raw = json.dumps({"wecom": meta, "_cover_decided": 1}, ensure_ascii=False)
            elif not spec:
                outer = json.loads(raw)
                outer["wecom"]["picurl"] = TUTORIAL
                outer.pop("_poster_spec", None)
                raw = json.dumps(outer, ensure_ascii=False)
            else:
                outer = json.loads(raw)
                outer["wecom"]["picurl"] = TUTORIAL
                raw = json.dumps(outer, ensure_ascii=False)
            eid = self.insert_raw_event(
                {"title": "demo", "images": [TUTORIAL, STANDARD]}, main_url=STANDARD
            )
            # Same event has a perfectly qualified snapshot for a DIFFERENT card id.
            with closing(db.connect(self.path)) as c:
                c.execute(
                    "INSERT INTO card_snapshots (card_id, event_id, chat_id, source, post_id, brand, category, "
                    "product_name, series_or_product, platform, card_kind, tier, standard_unit_label, "
                    "effective_unit_price, order_total_known, main_image_url, detail_image_url, source_url, "
                    "how_open, media_role, created_at, updated_at) VALUES (?, ?, 1, 'xianbao_zdm', ?, '示例牌', "
                    "'米-东北大米', '示例牌 东北大米', '东北大米', '示例商城', 'deal', 'normal', '元/斤', "
                    "3.49, 1, ?, '', 'https://www.smzdm.com/p/900000001/', 1, 'product', ?, ?)",
                    ("other-card", eid, f"wb:{eid}", STANDARD, self.now, self.now),
                )
                c.commit()
            row_event = eid if not missing_event else 900999
            card = f"other-card-wrong" if wrong_card else str(eid)
            q = fx._insert_pending_wecom(
                self.path, markup=raw, event_id=eid if missing_event else row_event,
                card_id=str(eid) if wrong_card else card, now=self.now,
                expires_at=self.now + 3600,
                retry_count=2 if label == "retry" else 0,
            )
            if missing_event:
                with closing(db.connect(self.path)) as c:
                    c.execute("DELETE FROM event_log WHERE id=?", (eid,))
                    c.commit()
            if spec and not fixed:
                self.rt.pending_store.put((q, 1, eid, card, TUTORIAL), fx._jpeg())
            await self.send()
            row = self.row()
            self.assertEqual(self.sends, [], (label, row["status"], row["last_error"]))
            if label == "missing":
                # Missing event evidence with an explicitly risky URL is blocked.
                self.assertEqual(row["status"], "cancelled", label)
                self.assertEqual(row["last_error"], "wecom_image_policy_blocked", label)
            else:
                self.assertEqual(row["status"], "cancelled", (label, row["last_error"]))
                self.assertEqual(row["last_error"], "wecom_image_policy_blocked", label)
            self.assertEqual(self.uploads, [], label)
            # Never resent on retry.
            await self.send(self.now + 100)
            self.assertEqual(self.sends, [], label)

        await run_case("legacy", spec=False, fixed=False, wrong_card=False, missing_event=False)
        await run_case("spec", spec=True, fixed=False, wrong_card=False, missing_event=False)
        await run_case("fixed", spec=False, fixed=True, wrong_card=False, missing_event=False)
        await run_case("retry", spec=True, fixed=False, wrong_card=False, missing_event=False)
        await run_case("wrongcard", spec=False, fixed=False, wrong_card=True, missing_event=False)
        await run_case("missing", spec=False, fixed=False, wrong_card=False, missing_event=True)

    async def test_a05_sensitive_candidates_blocked_poster_on_and_off(self):
        cases = [
            ORDER_CN, ORDER_CN_ENC, RECEIPT_Q, QR_Q, PAYMENT_EN, PRIVATE_EN,
            TUTORIAL, PROXY_QR,
        ]
        for url in cases:
            deal = parse_xianbao_payload({"title": "x", "images": [url]})
            prov = deal.image_provenance
            self.assertEqual(resolve_image_access(prov, url), "blocked", url)
            if url != TUTORIAL:
                self.assertTrue(prov.get("suspicious"), url)
        for meta_img in (
            {"url": STANDARD, "type": "receipt"},
            {"url": STANDARD, "kind": "qr"},
            {"url": STANDARD, "role": "order_screenshot"},
            {"url": STANDARD, "name": "订单截图.jpg"},
        ):
            deal = parse_xianbao_payload({"title": "x", "images": [meta_img]})
            self.assertTrue(deal.image_provenance.get("suspicious"), meta_img)
            self.assertEqual(resolve_image_access(deal.image_provenance, STANDARD), "blocked")

        # End-to-end: only one textcard, no picurl/spec/pending/cache/upload.
        for label, url in (
            ("cn", ORDER_CN), ("encoded", ORDER_CN_ENC), ("query", RECEIPT_Q),
            ("en", PAYMENT_EN), ("proxy", PROXY_QR),
        ):
            for mode in ("poster_v2", "off"):
                self.use_db(f"a05{label}{mode}")
                self.rules = fx._cover_rules(mode)
                out = await self.pipeline([url])
                self.assertFalse(out["spec"], (label, mode))
                self.assertEqual(out["uploads"], [], (label, mode))
                self.assertEqual(self.rt.cache._entries if hasattr(self.rt.cache, "_entries") else {}, {})
                self.assertEqual(len(out["sends"]), 1, (label, mode))
                self.assertEqual(out["sends"][0]["msgtype"], "textcard", (label, mode))
                meta = self.sends[0].get("textcard") or {}
                self.assertNotIn("picurl", meta)
                self.assertNotIn("picurl", out["initial_meta"])
                self.assertEqual(len(self.rt.pending_store), 0)
                self.assertEqual(out["row"]["status"], "sent")

    async def test_a06_valid_main_with_unrelated_generic_and_text_fallbacks(self):
        out = await self.pipeline([STANDARD, "https://img.example.com/other.jpg"])
        self.assertEqual(out["gets"], [STANDARD])
        self.assertTrue(out["spec"])
        self.assertEqual((len(out["uploads"]), len(out["sends"])), (1, 1))
        self.assertEqual(out["sends"][0]["msgtype"], "news")
        self.assertEqual(out["sends"][0]["news"]["articles"][0]["picurl"], HOSTED)
        self.assertEqual(
            out["deal"].image_provenance["policies"]["https://img.example.com/other.jpg"],
            "blocked",
        )
        self.assertNotEqual(
            out["deal"].image_provenance["policies"][STANDARD], "blocked"
        )
        # Two unknown / tutorial+unknown / conflict / truncated -> textcard only.
        for label, urls, rules_override in (
            ("two_unknown", [OTHER, "https://img.example.com/other2.jpg"], None),
            ("tutorial_unknown", [TUTORIAL, "https://img.example.com/other3.jpg"], None),
            ("conflict", [CONFLICT], None),
            ("truncated", [TUTORIAL.replace("tutorial", str(i)) for i in range(64)] + [STANDARD], None),
        ):
            self.use_db(f"a06{label}")
            self.rules = fx._cover_rules()
            out = await self.pipeline(urls)
            self.assertFalse(out["spec"], label)
            self.assertEqual(out["uploads"], [], label)
            self.assertEqual(len(out["sends"]), 1, label)
            self.assertEqual(out["sends"][0]["msgtype"], "textcard", label)
            self.assertNotIn("picurl", out["initial_meta"], label)
            self.assertEqual(len(self.rt.pending_store), 0, label)

    async def test_a07_real_dimensions_ratio_second_image_and_tg_generic(self):
        first = GD + "w/800/h/800/vertical.jpg"
        tall = GD + "w/800/h/800/verytall.jpg"
        calls = []

        def serve(req):
            url = str(req.url)
            calls.append(url)
            if url == first:
                body = fx._jpeg(500, 900)
            elif url == tall:
                body = fx._jpeg(500, 1500)
            elif url == "https://l.guangdiu.com/wide.jpg":
                body = fx._jpeg(720, 300)  # ratio exactly 2.4 allowed
            elif url == "https://l.guangdiu.com/small.jpg":
                body = fx._jpeg(199, 300)  # side < 200 rejected
            else:
                body = fx._jpeg(800, 800)
            return httpx.Response(200, content=body, headers={"content-type": "image/jpeg"})

        fetcher = fx.MediaFetcher(
            transport=httpx.MockTransport(serve), resolver=lambda _: ["93.184.216.34"]
        )
        self.addAsyncCleanup(fetcher.aclose)
        img = await fetcher.fetch_webhook_image([first, STANDARD], budget=2.0)
        self.assertEqual((getattr(img, "url", None), len(calls)), (STANDARD, 2))
        calls.clear()
        img_wide = await fetcher.fetch_webhook_image(
            ["https://l.guangdiu.com/wide.jpg"], budget=2.0
        )
        self.assertIsNotNone(img_wide)
        calls.clear()
        self.assertIsNone(await fetcher.fetch_webhook_image(["https://l.guangdiu.com/small.jpg"], budget=2.0))
        calls.clear()
        # Original 500x1500 counterexample remains rejected.
        self.assertIsNone(await fetcher.fetch_webhook_image([tall], budget=2.0))
        calls.clear()
        # Generic TG webhook image is still downloadable (WeCom whitelist not applied).
        generic = await fetcher.fetch_webhook_image(["https://img.example.com/tg.jpg"], budget=2.0)
        self.assertIsNotNone(generic)
        self.assertEqual(str(generic.url), "https://img.example.com/tg.jpg")
        # But provenance does not grant WeCom permanent-upload qualification.
        deal = parse_xianbao_payload({"title": "x", "images": ["https://img.example.com/tg.jpg"]})
        self.assertEqual(
            resolve_image_access(deal.image_provenance, "https://img.example.com/tg.jpg"),
            "blocked",
        )

    async def test_a08_control_standard_ninth_and_plain_direct(self):
        out = await self.pipeline([STANDARD])
        self.assertEqual(out["gets"], [STANDARD])
        self.assertEqual((len(out["uploads"]), len(out["sends"])), (1, 1))
        self.assertEqual(out["sends"][0]["msgtype"], "news")
        self.assertEqual(out["sends"][0]["news"]["articles"][0]["picurl"], HOSTED)
        self.assertEqual(out["row"]["status"], "sent")
        self.assertEqual(json.loads(out["row"]["reply_markup_json"])["_cover_decided"], 1)
        self.assertEqual((self.quota_usage()["daily_used"], self.quota_usage()["monthly_used"]), (1, 1))

        self.use_db("a08ninth")
        self.fetcher = fx.MediaFetcher(
            transport=httpx.MockTransport(self.media),
            resolver=lambda _: ["93.184.216.34"],
        )
        self.addAsyncCleanup(self.fetcher.aclose)
        urls = [TUTORIAL.replace("tutorial", str(i)) for i in range(8)] + [STANDARD]
        out9 = await self.pipeline(urls)
        self.assertTrue(out9["spec"])
        self.assertEqual(out9["gets"], [STANDARD])
        self.assertEqual((len(out9["uploads"]), len(out9["sends"])), (1, 1))
        self.assertEqual(out9["sends"][0]["msgtype"], "news")

        self.use_db("a08plain")
        out_plain = await self.pipeline([OTHER])
        self.assertFalse(out_plain["spec"])
        self.assertEqual(out_plain["uploads"], [])
        self.assertEqual(len(out_plain["sends"]), 1)
        self.assertEqual(out_plain["sends"][0]["msgtype"], "news")
        self.assertEqual(out_plain["sends"][0]["news"]["articles"][0]["picurl"], OTHER)
        self.assertEqual(out_plain["row"]["status"], "sent")

        # Bounded extraction: 64-candidate cap and long-string cap stop with truncation.
        many = [STANDARD.replace("cover.jpg", f"cover{i}.jpg") for i in range(65)]
        prov = parse_xianbao_payload({"title": "x", "images": many}).image_provenance
        self.assertTrue(prov["truncated"])
        self.assertTrue(prov["suspicious"])
        self.assertLessEqual(prov["raw_candidates"], 64)
        long_prov = parse_xianbao_payload(
            {"title": "x", "images": ["https://l.guangdiu.com/" + "a" * 2100 + ".jpg"]}
        ).image_provenance
        self.assertTrue(long_prov["truncated"])
        deep = {"url": STANDARD}
        for _ in range(9):
            deep = {"url": deep}
        self.assertTrue(
            parse_xianbao_payload({"title": "x", "images": [deep]}).image_provenance["truncated"]
        )


class RecipientFormalTests(p49.V1118Base):
    async def test_b01_initial_subset_never_expands_to_restored_config(self):
        self.queue()
        self.d.wecom_settings = fx._settings(
            self.root, db_path=self.path, wecom_to_users=fx.USERS[:1]
        )
        orig = self.d._event_image_access_sync
        seen = []

        def restore(*a, **kw):
            seen.append(len(self.d.wecom_settings.wecom_to_users))
            self.d.wecom_settings = self.cfg
            return orig(*a, **kw)

        with mock.patch.object(self.d, "_event_image_access_sync", side_effect=restore):
            await self.send()
        self.assertEqual(seen, [1])
        self.assertEqual(len(self.sends), 1)
        self.assertEqual(self.sends[0]["touser"], fx.USERS[0])
        self.assertEqual(self.row()["status"], "sent")

    async def test_b02_stepwise_intersection_keeps_smaller_and_never_switches(self):
        self.queue()
        original = self.d._cover_check_state
        seen = []

        async def shrink_then_expand(*a, **kw):
            if not seen:
                self.d.wecom_settings = fx._settings(
                    self.root, db_path=self.path, wecom_to_users=fx.USERS[:1]
                )
            result = await original(*a, **kw)
            seen.append(list(result["active"]))
            self.d.wecom_settings = self.cfg
            return result

        with mock.patch.object(self.d, "_cover_check_state", side_effect=shrink_then_expand):
            await self.send()
        self.assertEqual(seen[0], ["alice"])
        self.assertEqual([s["touser"] for s in self.sends], ["alice"])
        self.assertEqual(self.row()["status"], "sent")

        # 2 -> 1 (alice) -> config switches to bob only: retained alice scope wins.
        self.use_db("b02switch")
        self.queue()
        original2 = self.d._cover_check_state
        done = []

        async def to_alice_then_bob(*a, **kw):
            if not done:
                self.d.wecom_settings = fx._settings(
                    self.root, db_path=self.path, wecom_to_users=fx.USERS[:1]
                )
                result = await original2(*a, **kw)
                done.append(True)
                self.d.wecom_settings = fx._settings(
                    self.root, db_path=self.path, wecom_to_users=("bob",)
                )
                return result
            self.d.wecom_settings = fx._settings(
                self.root, db_path=self.path, wecom_to_users=("bob",)
            )
            return await original2(*a, **kw)

        with mock.patch.object(self.d, "_cover_check_state", side_effect=to_alice_then_bob):
            await self.send()
        self.assertEqual(self.sends, [])
        self.assertEqual(self.row()["status"], "cancelled")
        self.assertIn(self.row()["last_error"], {"wecom_recipients_removed", "wecom_recipients_changed"})

    async def test_b03_b04_legacy_client_pre_post_shrink_then_delivers_remaining(self):
        self.queue(fixed=True)
        requests = []
        owner = self

        class OldClient:
            async def send_card(self, meta, *, recipients, pre_post_check):
                changed = pre_post_check()
                if asyncio.iscoroutine(changed):
                    changed = await changed
                if changed:
                    return {"category": "cancelled", "reason": str(changed)}
                owner.d.wecom_settings = fx._settings(
                    owner.root, db_path=owner.path, wecom_to_users=fx.USERS[:1]
                )
                changed2 = pre_post_check()
                if asyncio.iscoroutine(changed2):
                    changed2 = await changed2
                if changed2:
                    return {"category": "cancelled", "reason": str(changed2)}
                requests.append(tuple(recipients))
                return {"category": "ok", "accepted_count": len(recipients)}

        self.d.wecom_client = OldClient()
        # Shrink configuration during first pre_post check -> blocked before POST.
        orig_pre = self.d._wecom_send_authorization

        def shrink_now(meta, active):
            owner.d.wecom_settings = fx._settings(
                owner.root, db_path=owner.path, wecom_to_users=fx.USERS[:1]
            )
            return orig_pre(meta, active)

        with mock.patch.object(self.d, "_wecom_send_authorization", side_effect=shrink_now):
            await self.send()
        self.assertEqual(requests, [])
        row = self.row()
        self.assertEqual(row["status"], "pending")
        self.assertEqual(row["retry_count"], 0)
        self.assertEqual(len(self.sends), 0)
        # Next retry with single configured user delivers to that one only.
        self.d.wecom_client = OldClient()
        await self.send(int(row["next_retry_at"]) + 1)
        self.assertEqual(requests, [("alice",)])
        self.assertEqual(self.row()["status"], "sent")
        self.assertEqual(self.sends, [])

    async def test_b04_clear_readd_refresh_binding_and_per_claim_scope(self):
        # Clear before POST then re-add: cancelled, never revived.
        self.use_db("b04clear")
        self.queue(fixed=True)
        cleared = []

        orig_auth = self.d._wecom_send_authorization

        def clear_auth(meta, active):
            if not cleared:
                cleared.append(True)
                self.d.wecom_settings = fx._settings(
                    self.root, db_path=self.path, wecom_to_users=()
                )
            return orig_auth(meta, active)

        with mock.patch.object(self.d, "_wecom_send_authorization", side_effect=clear_auth):
            await self.send()
        self.assertEqual(self.sends, [])
        self.assertEqual(self.row()["status"], "cancelled")
        self.assertEqual(self.row()["last_error"], "wecom_recipients_removed")
        self.d.wecom_settings = self.cfg
        await self.send(self.now + 100)
        self.assertEqual(self.sends, [])

        # Token refresh re-checks recipients and only remaining user receives retry.
        self.use_db("b04refresh")
        self.change = "refresh-shrink"
        self.queue(fixed=True)
        await self.send()
        self.assertEqual(self.tokens, 2)
        self.assertEqual([s["touser"] for s in self.sends], ["alice|bob", "alice"])
        self.assertEqual(self.row()["status"], "sent")

        # Binding switch during token fetch cancels without POST.
        self.use_db("b04bind")
        self.change = "rebind"
        self.queue(fixed=True)
        await self.send()
        self.assertEqual(self.sends, [])
        self.assertEqual(self.row()["status"], "cancelled")
        self.assertEqual(self.row()["last_error"], "wecom_binding_changed")

        # Config expansion never adds recipients; intersection unit check.
        self.assertEqual(
            wecom.intersect_recipients(["bob", "alice", "alice"], ("alice", "bob", "carol")),
            ["bob", "alice"],
        )
        self.assertEqual(wecom.intersect_recipients(["bob"], ("alice", "carol")), [])
        self.d.wecom_settings = self.cfg
        self.assertEqual(
            self.d._wecom_send_authorization(
                {"binding": wecom.wecom_binding_fingerprint(fx.CORP, fx.AGENT), "to_users": ["alice", "bob"]},
                ["alice"],
            )["recipients"],
            ["alice"],
        )

    async def test_b04_two_concurrent_dispatchers_keep_private_active_scope(self):
        tmp1 = self.root / "conc1"
        tmp2 = self.root / "conc2"
        tmp1.mkdir(); tmp2.mkdir()
        db1, db2 = str(tmp1 / "a.db"), str(tmp2 / "b.db")
        for p in (db1, db2):
            db.init_db(p)
        now = int(time.time())
        markup1 = fx._cover_markup()
        meta1 = json.loads(markup1)["wecom"]
        meta1["picurl"] = HOSTED
        raw1 = json.dumps({"wecom": meta1, "_cover_decided": 1}, ensure_ascii=False)
        markup2 = fx._cover_markup()
        meta2 = json.loads(markup2)["wecom"]
        meta2["picurl"] = HOSTED
        meta2["to_users"] = ["bob"]
        raw2 = json.dumps({"wecom": meta2, "_cover_decided": 1}, ensure_ascii=False)
        fx._insert_pending_wecom(db1, markup=raw1, now=now)
        fx._insert_pending_wecom(db2, markup=raw2, now=now)
        reqs = {"a": [], "b": []}

        def make_api(tag):
            def handler(req):
                if req.url.path.endswith("/gettoken"):
                    return httpx.Response(200, json={"errcode": 0, "access_token": "tok", "expires_in": 7200})
                if req.url.path.endswith("/message/send"):
                    reqs[tag].append(json.loads(req.content)["touser"])
                    return httpx.Response(200, json={"errcode": 0})
                return httpx.Response(404)
            return handler

        def make_disp(dbp, cfg_dir, tag):
            cfg = fx._settings(cfg_dir, db_path=dbp, wecom_to_users=fx.USERS)
            client = fx.WeComClient(
                corp_id=fx.CORP, agent_id=fx.AGENT, secret=fx.SECRET,
                to_users=fx.USERS, transport=httpx.MockTransport(make_api(tag)),
            )
            disp = nt.NotificationDispatcher(
                dbp, sender=None, wecom_client=client, wecom_settings=cfg,
                rules_getter=lambda: fx._cover_rules("off"),
            )
            return disp, client, cfg

        d1, c1, cfg1 = make_disp(db1, tmp1, "a")
        d2, c2, cfg2 = make_disp(db2, tmp2, "b")
        self.addAsyncCleanup(c1.aclose)
        self.addAsyncCleanup(c2.aclose)
        self.addCleanup(d1._cover_runtime.shutdown)
        self.addCleanup(d2._cover_runtime.shutdown)
        await asyncio.gather(d1._process_wecom_due(now + 1), d2._process_wecom_due(now + 1))
        self.assertEqual(reqs["a"], ["alice|bob"])
        self.assertEqual(reqs["b"], ["bob"])


class CoverDecisionFormalTests(p49.V1118Base):
    async def test_c01_exception_after_commit_reuses_confirmed_image_and_strict_marker(self):
        self.queue()
        original = self.d._cover_apply_decision
        committed = []

        async def fail_after(*a, **kw):
            result = await original(*a, **kw)
            if result.get("ok"):
                committed.append(result["meta"]["picurl"])
                raise RuntimeError("simulated interruption")
            return result

        with mock.patch.object(self.d, "_cover_apply_decision", side_effect=fail_after):
            await self.send()
        self.assertEqual(committed, [HOSTED])
        self.assertEqual(len(self.uploads), 1)
        self.assertEqual(len(self.sends), 1)
        self.assertEqual(self.sends[0]["msgtype"], "news")
        self.assertEqual(self.sends[0]["news"]["articles"][0]["picurl"], HOSTED)
        row = self.row()
        outer = json.loads(row["reply_markup_json"])
        self.assertEqual(outer["_cover_decided"], 1)
        self.assertIs(type(outer["_cover_decided"]), int)
        self.assertEqual(row["status"], "sent")
        self.assertEqual((self.quota_usage()["daily_used"], self.quota_usage()["monthly_used"]), (1, 1))

        # Strict marker parsing: only integer 1 counts as decided.
        for bad in (True, "1", 2, 0, None, 1.0):
            outer_bad = dict(outer)
            outer_bad["_cover_decided"] = bad
            env = wecom.parse_wecom_queue_envelope(json.dumps(outer_bad, ensure_ascii=False))
            self.assertFalse(env and env.get("decided"), bad)
        # Claim mismatch must not write.
        before = row["reply_markup_json"]
        res = db.finalize_wecom_cover_decision(
            self.path, queue_id=int(row["id"]), version=1, claimed_at=int(row["claimed_at"] or 0) + 999,
            event_id=row["event_id"], card_id=row["card_id"], expires_at=int(row["expires_at"]),
            now=self.now, kind=str(row["kind"]), expected_reply_markup_json=before,
            new_picurl=HOSTED, hosted=True,
        )
        self.assertNotEqual(res.get("status"), "updated")
        self.assertEqual(self.row()["reply_markup_json"], before)

    async def test_c02_realistic_61s_retry_bytes_expire_delivers_original_once(self):
        clock = [0.0]
        self.rt.pending_store._clock = lambda: clock[0]
        self.d._cover_wall_clock = lambda: self.now + int(clock[0])
        self.queue()
        with mock.patch.object(nt, "poster_cache_key", side_effect=RuntimeError("synthetic")):
            await self.send()
        row = self.row()
        self.assertEqual((row["status"], row["retry_count"], len(self.uploads), len(self.sends)), ("pending", 1, 0, 0))
        elapsed = int(row["next_retry_at"]) - self.now + 1
        self.assertGreaterEqual(elapsed, 61)
        clock[0] = elapsed
        await self.send(self.now + elapsed)
        row = self.row()
        self.assertEqual((row["status"], len(self.uploads), len(self.sends)), ("sent", 0, 1))
        self.assertEqual(self.sends[0]["news"]["articles"][0]["picurl"], STANDARD)
        self.assertEqual(json.loads(row["reply_markup_json"])["_cover_decided"], 1)
        self.assertEqual(len(self.rt.pending_store), 0)
        # Already fixed row is never re-uploaded or re-charged after restart/hot close.
        await self.d.aclose()
        self.assertEqual(self.uploads, [])
        self.assertEqual(self.sends[0]["news"]["articles"][0]["picurl"], STANDARD)

    async def test_c03_fixed_hosted_reused_after_ambiguity_restart_no_reupload(self):
        self.queue(fixed=True)
        self.change = "ambiguous"
        await self.send()
        row1 = self.row()
        self.assertEqual(row1["status"], "pending")
        self.assertEqual(len(self.sends), 1)
        self.assertEqual(self.sends[0]["news"]["articles"][0]["picurl"], HOSTED)
        self.assertEqual(self.uploads, [])
        # Hot close + fresh dispatcher/runtime (simulated restart).
        await self.d.aclose()
        rt2 = wp.WeComCoverRuntime()
        self.addCleanup(rt2.shutdown)
        d2 = nt.NotificationDispatcher(
            self.path, sender=None, wecom_client=self.client, wecom_settings=self.cfg,
            rules_getter=lambda: self.rules, cover_runtime=rt2,
        )
        await d2._process_wecom_due(self.now + 400)
        row2 = self.row()
        self.assertEqual(row2["status"], "sent")
        self.assertEqual(len(self.sends), 2)
        self.assertEqual(self.sends[1]["news"]["articles"][0]["picurl"], HOSTED)
        self.assertEqual(self.uploads, [])
        self.assertEqual((self.quota_usage()["daily_used"], self.quota_usage()["monthly_used"]), (0, 0))
        self.assertEqual(json.loads(row2["reply_markup_json"])["_cover_decided"], 1)


class CoverReservationFormalTests(p49.V1118Base):
    async def test_d01_check_state_rereads_wall_clock_after_async_read(self):
        queue_id = self.queue()
        deadline = self.now + 2
        with closing(db.connect(self.path)) as c:
            c.execute("UPDATE notify_queue SET expires_at=? WHERE id=?", (deadline, queue_id))
            c.commit()
        wall = [deadline - 1]
        self.d._cover_wall_clock = lambda: wall[0]
        item = {
            "id": queue_id, "status": "sending", "version": 1, "claimed_at": 1,
            "expires_at": deadline, "event_id": 1, "card_id": "1", "kind": "wecom:normal",
            "reply_markup_json": self.row()["reply_markup_json"],
        }
        with closing(db.connect(self.path)) as c:
            c.execute(
                "UPDATE notify_queue SET status='sending', claimed_at=1 WHERE id=?", (queue_id,)
            )
            c.commit()
        original_fetch = self.d._cover_fetch_row_sync

        def advance_during_fetch(*a, **kw):
            result = original_fetch(*a, **kw)
            wall[0] = deadline
            return result

        meta = json.loads(item["reply_markup_json"])["wecom"]
        with mock.patch.object(self.d, "_cover_fetch_row_sync", side_effect=advance_during_fetch):
            state = await self.d._cover_check_state(
                item, expected_version=1, expected_claimed_at=1, meta=meta,
                expected_raw=item["reply_markup_json"],
            )
        self.assertEqual(state["reason"], "wecom_expired")
        self.assertEqual(state["now"], deadline)

    async def test_d01_pipeline_expires_while_quota_usage_waits_no_upload_no_send(self):
        q = self.queue()
        deadline = self.now + 2
        with closing(db.connect(self.path)) as c:
            c.execute("UPDATE notify_queue SET expires_at=? WHERE id=?", (deadline, q))
            c.commit()
        wall = [deadline - 1]
        self.d._cover_wall_clock = lambda: wall[0]
        original_usage = nt.get_wecom_cover_quota_usage
        original_fetch = self.d._cover_fetch_row_sync
        ready = []

        def after_reserve(*a, **kw):
            result = original_usage(*a, **kw)
            ready.append("usage")
            return result

        def last_read(*a, **kw):
            result = original_fetch(*a, **kw)
            if ready == ["usage"]:
                ready.append("expired")
                wall[0] = deadline
            return result

        with mock.patch.object(nt, "get_wecom_cover_quota_usage", side_effect=after_reserve), \
             mock.patch.object(self.d, "_cover_fetch_row_sync", side_effect=last_read):
            await self.send()
        self.assertEqual(ready, ["usage", "expired"])
        self.assertEqual((len(self.uploads), len(self.sends)), (0, 0))
        self.assertEqual(self.row()["status"], "expired")

    async def test_d02_reservation_recheck_missing_decreased_cap_lowered_and_concurrent_increase(self):
        # Missing reservation rows after reserve -> reject new upload, no refund.
        self.use_db("d02missing")
        self.queue()
        normal = nt.reserve_wecom_cover_quota
        seen = []

        def lose(*a, **kw):
            result = normal(*a, **kw)
            seen.append(result["daily_used"])
            with closing(db.connect(self.path)) as c:
                c.execute("DELETE FROM alert_dedup WHERE dedup_key LIKE 'wecom_cover_%'")
                c.commit()
            return result

        with mock.patch.object(nt, "reserve_wecom_cover_quota", side_effect=lose):
            await self.send()
        self.assertEqual(seen, [1])
        self.assertEqual((len(self.uploads), len(self.sends), self.sends[0]["msgtype"]), (0, 1, "news"))
        self.assertEqual(self.sends[0]["news"]["articles"][0]["picurl"], STANDARD)
        self.assertEqual(self.quota_usage()["daily_used"], 0)
        self.assertEqual(self.row()["status"], "sent")

        # Decreased monthly row after reserve -> reject, no refund.
        self.use_db("d02decreased")
        self.queue()

        def decrease(*a, **kw):
            result = normal(*a, **kw)
            with closing(db.connect(self.path)) as c:
                c.execute(
                    "UPDATE alert_dedup SET last_unit_price=0 WHERE dedup_key LIKE 'wecom_cover_month:%'"
                )
                c.commit()
            return result

        with mock.patch.object(nt, "reserve_wecom_cover_quota", side_effect=decrease):
            await self.send()
        self.assertEqual((len(self.uploads), len(self.sends)), (0, 1))
        self.assertEqual(self.sends[0]["news"]["articles"][0]["picurl"], STANDARD)
        self.assertEqual(self.quota_usage()["monthly_used"], 0)

        # Lowered cap below already-used count -> reject upload, fallback original once.
        self.use_db("d02lowered")
        self.rules = fx._cover_rules("poster_v2", 10, 20)
        fp = wecom.wecom_corp_fingerprint(fx.CORP)
        self.assertTrue(db.reserve_wecom_cover_quota(
            self.path, corp_fingerprint=fp, now=self.now, daily_cap=10, monthly_cap=20,
        )["reserved"])
        self.queue()

        def lower_cap(*a, **kw):
            result = normal(*a, **kw)
            self.rules = fx._cover_rules("poster_v2", 1, 20)
            return result

        with mock.patch.object(nt, "reserve_wecom_cover_quota", side_effect=lower_cap):
            await self.send()
        self.assertEqual((len(self.uploads), len(self.sends)), (0, 1))
        self.assertEqual(self.sends[0]["news"]["articles"][0]["picurl"], STANDARD)
        self.assertEqual(self.quota_usage()["daily_used"], 2)

        # Cross-period (reserved yesterday, re-read today) -> reject upload.
        self.use_db("d02cross")
        q_cross = self.queue()
        with closing(db.connect(self.path)) as c:
            c.execute(
                "UPDATE notify_queue SET expires_at=? WHERE id=?",
                (self.now + 2 * 86400, q_cross),
            )
            c.commit()
        day = 86400
        state = {"offset": 0}
        self.d._cover_wall_clock = lambda: self.now + state["offset"]

        def cross(*a, **kw):
            result = normal(*a, **kw)
            state["offset"] = day
            return result

        with mock.patch.object(nt, "reserve_wecom_cover_quota", side_effect=cross):
            await self.send()
        self.assertEqual((len(self.uploads), len(self.sends)), (0, 1))
        self.assertEqual(self.sends[0]["news"]["articles"][0]["picurl"], STANDARD)

        # Concurrent increase (2 >= reservation 1, <= cap) is allowed and uploads once.
        self.use_db("d02increase")
        self.rules = fx._cover_rules("poster_v2", 10, 20)
        fp = wecom.wecom_corp_fingerprint(fx.CORP)
        self.queue()

        def increase(*a, **kw):
            result = normal(*a, **kw)
            self.assertTrue(db.reserve_wecom_cover_quota(
                self.path, corp_fingerprint=fp, now=self.now, daily_cap=10, monthly_cap=20,
            )["reserved"])
            return result

        with mock.patch.object(nt, "reserve_wecom_cover_quota", side_effect=increase):
            await self.send()
        self.assertEqual((len(self.uploads), len(self.sends)), (1, 1))
        self.assertEqual(self.sends[0]["news"]["articles"][0]["picurl"], HOSTED)
        self.assertEqual(self.quota_usage()["daily_used"], 2)
        self.assertEqual(self.quota_usage()["monthly_used"], 2)
        self.assertEqual(self.row()["status"], "sent")

        # Equal-to-cap last quota unit is allowed.
        self.use_db("d02last")
        self.rules = fx._cover_rules("poster_v2", 1, 1)
        self.queue()
        await self.send()
        self.assertEqual((len(self.uploads), len(self.sends)), (1, 1))
        self.assertEqual((self.quota_usage()["daily_used"], self.quota_usage()["monthly_used"]), (1, 1))

    async def test_d02b_token_expired_upload_retry_reserves_independently(self):
        self.use_db("d02b")
        self.rules = fx._cover_rules("poster_v2", 5, 5)
        self.queue()
        original = nt.reserve_wecom_cover_quota
        results = []
        upload_calls = []
        api_orig = self.api

        def api_twice(req):
            if req.url.path.endswith("/media/uploadimg"):
                upload_calls.append(1)
                if len(upload_calls) == 1:
                    return httpx.Response(200, json={"errcode": 42001})
            return api_orig(req)

        self.client = fx.WeComClient(
            corp_id=fx.CORP, agent_id=fx.AGENT, secret=fx.SECRET, to_users=fx.USERS,
            transport=httpx.MockTransport(api_twice),
        )
        self.addAsyncCleanup(self.client.aclose)
        self.d = nt.NotificationDispatcher(
            self.path, sender=None, wecom_client=self.client, wecom_settings=self.cfg,
            rules_getter=lambda: self.rules, cover_runtime=self.rt,
        )

        def track(*a, **kw):
            result = original(*a, **kw)
            results.append(result)
            return result

        with mock.patch.object(nt, "reserve_wecom_cover_quota", side_effect=track):
            await self.send()
        self.assertEqual(len(upload_calls), 2)
        self.assertEqual([r["daily_used"] for r in results], [1, 2])
        self.assertEqual([r["monthly_used"] for r in results], [1, 2])
        usage = self.quota_usage()
        self.assertEqual((usage["daily_used"], usage["monthly_used"]), (2, 2))
        self.assertEqual(len(self.sends), 1)
        self.assertEqual(self.sends[0]["news"]["articles"][0]["picurl"], HOSTED)
        self.assertEqual(self.row()["status"], "sent")

    async def test_d03_corrupt_quota_concurrency_and_cap_one_atomic(self):
        self.use_db("d03")
        fp = "a" * 24
        day_key = f"wecom_cover_day:{fp}:{db._beijing_day_str(self.now)}"
        month_key = f"wecom_cover_month:{fp}:{db._beijing_day_str(self.now)[:7]}"
        self.assertTrue(db.reserve_wecom_cover_quota(
            self.path, corp_fingerprint=fp, now=self.now, daily_cap=10, monthly_cap=10,
        )["reserved"])
        with closing(db.connect(self.path)) as c:
            c.execute("UPDATE alert_dedup SET last_unit_price='1px' WHERE dedup_key=?", (day_key,))
            c.commit()
            before = [tuple(r) for r in c.execute("SELECT * FROM alert_dedup ORDER BY dedup_key")]
        decision = db.reserve_wecom_cover_quota(
            self.path, corp_fingerprint=fp, now=self.now, daily_cap=10, monthly_cap=10,
        )
        self.assertFalse(decision["reserved"])
        self.assertEqual(decision["reason"], "quota_uncertain")
        with closing(db.connect(self.path)) as c:
            after = [tuple(r) for r in c.execute("SELECT * FROM alert_dedup ORDER BY dedup_key")]
        self.assertEqual(before, after)
        self.assertEqual(db.get_wecom_cover_quota_usage(
            self.path, corp_fingerprint=fp, now=self.now
        )["quota_known"], False)

        # Cap 1 concurrency: exactly one reservation under contention.
        fp2 = "b" * 24
        import concurrent.futures

        def attempt():
            return db.reserve_wecom_cover_quota(
                self.path, corp_fingerprint=fp2, now=self.now, daily_cap=1, monthly_cap=5,
            )

        with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
            outcomes = list(pool.map(lambda _: attempt(), range(8)))
        self.assertEqual(sum(1 for r in outcomes if r.get("reserved")), 1)
        usage2 = db.get_wecom_cover_quota_usage(
            self.path, corp_fingerprint=fp2, now=self.now
        )
        self.assertEqual((usage2["daily_used"], usage2["monthly_used"]), (1, 1))
        later = db.get_wecom_cover_quota_usage(
            self.path, corp_fingerprint=fp2, now=self.now + 40 * 86400
        )
        self.assertTrue(later["quota_known"])
        self.assertEqual((later["daily_used"], later["monthly_used"]), (0, 0))


class PosterFormalTests(p49.V1118Base):
    def test_e01_strict_unit_suffix_placeholder_matrix_and_total_retained(self):
        for placeholder in ("未知", "待定", "无", "暂无", "N/A", "n/a", "unknown", "TBD", "?", "-", "--", "元", "¥", "  ", "单位"):
            snap = fx._snapshot(
                cash_total_cents=None, effective_total_cents=None, rebate_cash_cents=None,
                standard_unit_label=placeholder, partial_unit_suffix="", effective_unit_price=3.49,
            )
            spec = build_wecom_poster_spec(snap, "normal")
            self.assertTrue(spec is None or "3.49" not in json.dumps(spec, ensure_ascii=False), placeholder)
        with_total = fx._snapshot(
            standard_unit_label="未知", partial_unit_suffix="", effective_unit_price=3.49,
        )
        spec_total = build_wecom_poster_spec(with_total, "normal")
        self.assertIsNotNone(spec_total)
        self.assertEqual(spec_total["price_big"], "实付 ¥39.90")
        self.assertEqual(spec_total["unit_price"], "")
        self.assertNotIn("3.49", json.dumps(spec_total, ensure_ascii=False))
        for valid_suffix, expected_unit in (
            ("元/斤", "¥3.49/斤"), ("500g", "¥3.49/500g"), ("10抽", "¥3.49/10抽"), ("元/件", "¥3.49/件"),
        ):
            snap = fx._snapshot(standard_unit_label=valid_suffix)
            spec = build_wecom_poster_spec(snap, "normal")
            self.assertEqual(spec["unit_price"], expected_unit, valid_suffix)
        # Invalid numeric secondary price never lets the builder invent a total.
        invalid_unit = fx._snapshot(effective_unit_price=float("inf"))
        self.assertIsNone(build_wecom_poster_spec(invalid_unit, "normal"))

    def test_e02_invalid_secondary_price_hidden_in_default_and_spec_validated(self):
        base = build_wecom_poster_spec(fx._snapshot(), "normal")
        self.assertTrue(base["price_big"].startswith("实付"))
        self.assertEqual(base["unit_price"], "¥3.49/斤")
        for validated in (False, True):
            spec = dict(base)
            spec["unit_price"] = "¥3.49"
            calls = []
            original = ImageDraw.ImageDraw.text

            def observe(draw, xy, text, *a, **kw):
                calls.append(str(text))
                return original(draw, xy, text, *a, **kw)

            with mock.patch.object(ImageDraw.ImageDraw, "text", new=observe):
                data = render_wecom_poster(spec, fx._jpeg(), spec_validated=validated)
            self.assertIsNotNone(data, validated)
            self.assertNotIn("¥3.49", calls, validated)
            self.assertTrue(any("¥39.90" in t or "实付" in t for t in calls) or any("39.90" in t for t in calls))
            # Valid unit box still draws when spec is validated.
            spec_ok = dict(base)
            spec_ok["unit_price"] = "¥3.49/斤"
            calls.clear()
            with mock.patch.object(ImageDraw.ImageDraw, "text", new=observe):
                data_ok = render_wecom_poster(spec_ok, fx._jpeg(), spec_validated=validated)
            self.assertIsNotNone(data_ok, validated)
            self.assertTrue(any("¥3.49/斤" in t for t in calls), calls)
        # Revision isolates cached specs; public shape/canvas unchanged.
        self.assertTrue(wp.POSTER_RENDER_REVISION)
        self.assertEqual(wp.POSTER_WIDTH, 1068)
        self.assertEqual(wp.POSTER_HEIGHT, 455)
        self.assertEqual(len(base), 9)
        self.assertEqual(base["tier_kind"], "normal")
        self.assertEqual(base["badge"], wp.POSTER_KIND_META["normal"][0])
        # Legacy raw spec with bare unit price is rejected when not validated.
        bare = dict(base); bare["unit_price"] = "¥3.49"
        self.assertIsNotNone(render_wecom_poster(bare, fx._jpeg(), spec_validated=True))
        self.assertIsNone(render_wecom_poster({**base, "price_big": "¥3.49", "unit_price": ""}, fx._jpeg()))

    def test_e03_control_chars_never_fuse_digits_and_final_text_drawn(self):
        self.assertNotIn("51", wp.sanitize_poster_text("5\x011包"))
        self.assertNotIn("51", wp.sanitize_poster_text("5\u200b1包"))
        self.assertNotIn("51", wp.sanitize_poster_text("5\ufe0f1包"))
        for raw, expected in (
            ("5+1包", "5+1包"), ("2＋1件", "2+1件"), ("5kg×4", "5kg×4"),
            ("2~3包", "2~3包"), ("≥2件", "≥2件"),
        ):
            cleaned = wp.sanitize_poster_text(raw)
            self.assertEqual(cleaned, expected, raw)
            self.assertEqual(wp.sanitize_poster_text(cleaned), cleaned, raw)
        snap = fx._snapshot(series_or_product="品牌5+1装", spec_summary="5+1包 共6包")
        spec = build_wecom_poster_spec(snap, "normal")
        self.assertNotIn("51", json.dumps(spec, ensure_ascii=False))
        drawn = []
        original = ImageDraw.ImageDraw.text

        def observe(draw, xy, text, *a, **kw):
            drawn.append(str(text))
            return original(draw, xy, text, *a, **kw)

        with mock.patch.object(ImageDraw.ImageDraw, "text", new=observe):
            data = render_wecom_poster(spec, fx._jpeg())
        self.assertIsNotNone(data)
        joined = " | ".join(drawn)
        self.assertIn("5+1", joined)
        self.assertNotIn("51", joined.replace("5+1", ""))


class ProbeIsolationFormalTests(p49.V1118Base):
    async def test_f01_stateless_probe_cookie_isolation_and_transport_ownership(self):
        requests = []
        probe_response_calls = []

        class TrackingTransport(httpx.AsyncBaseTransport):
            def __init__(self):
                self.closed = 0

            async def handle_async_request(self, request):
                requests.append(request)
                if request.url.host == "wework.qpic.cn":
                    probe_response_calls.append(request)
                    return httpx.Response(
                        200, content=fx._jpeg(),
                        headers={"content-type": "image/jpeg", "set-cookie": "demo=synthetic; Path=/"},
                    )
                if request.url.path.endswith("/gettoken"):
                    return httpx.Response(200, json={"errcode": 0, "access_token": "tok", "expires_in": 7200})
                if request.url.path.endswith("/media/uploadimg"):
                    return httpx.Response(200, json={"errcode": 0, "url": HOSTED})
                if request.url.path.endswith("/message/send"):
                    return httpx.Response(200, json={"errcode": 0})
                return httpx.Response(404)

            async def aclose(self):
                self.closed += 1

        transport = TrackingTransport()
        client = fx.WeComClient(
            corp_id=fx.CORP, agent_id=fx.AGENT, secret=fx.SECRET, to_users=fx.USERS,
            transport=transport, resolver=lambda _: ["93.184.216.34"],
        )
        for _ in range(2):
            ok = await client._verify_hosted_cover_https(
                HOSTED, deadline=time.monotonic() + 1, clock=time.monotonic
            )
            self.assertTrue(ok)
        self.assertEqual(len(probe_response_calls), 2)
        for req in probe_response_calls:
            self.assertEqual(req.method, "GET")
            self.assertEqual(req.url.scheme, "https")
            self.assertNotIn("cookie", {k.lower() for k in req.headers})
            self.assertNotIn("authorization", {k.lower() for k in req.headers})
        # Probe client closing must not close the injected shared transport.
        self.assertEqual(transport.closed, 0)
        res = await client.upload_image(fx._jpeg(), timeout=2.0)
        self.assertEqual(res["category"], "ok")
        self.assertEqual(transport.closed, 0)
        await client.aclose()
        self.assertEqual(transport.closed, 1)

    async def test_f02_native_https_zero_probe_get_and_http_probe_https_only(self):
        calls = []

        def handler(req):
            calls.append((req.method, req.url.scheme, req.url.host, req.url.path))
            if req.url.path.endswith("/gettoken"):
                return httpx.Response(200, json={"errcode": 0, "access_token": "tok", "expires_in": 7200})
            if req.url.path.endswith("/media/uploadimg"):
                return httpx.Response(200, json={"errcode": 0, "url": HOSTED})
            if req.url.host == "wework.qpic.cn":
                return httpx.Response(
                    200, content=fx._jpeg(),
                    headers={"content-type": "image/jpeg", "set-cookie": "x=y; Path=/"},
                )
            return httpx.Response(404)

        # Native https upload URL -> zero GET probe.
        c1 = fx.WeComClient(
            corp_id=fx.CORP, agent_id=fx.AGENT, secret=fx.SECRET, to_users=fx.USERS,
            transport=httpx.MockTransport(handler), resolver=lambda _: ["93.184.216.34"],
        )
        self.addAsyncCleanup(c1.aclose)
        res1 = await c1.upload_image(fx._jpeg(), timeout=2.0)
        self.assertEqual(res1["category"], "ok")
        self.assertFalse(any(m == "GET" and host == "wework.qpic.cn" for m, _s, host, _p in calls))

        # http upload URL -> exactly one https GET probe, never plaintext http.
        calls.clear()

        def handler_http(req):
            calls.append((req.method, req.url.scheme, req.url.host, req.url.path))
            if req.url.path.endswith("/gettoken"):
                return httpx.Response(200, json={"errcode": 0, "access_token": "tok", "expires_in": 7200})
            if req.url.path.endswith("/media/uploadimg"):
                return httpx.Response(200, json={"errcode": 0, "url": "http://wework.qpic.cn/wwpic3az/a/0"})
            if req.url.host == "wework.qpic.cn":
                return httpx.Response(
                    200, content=fx._jpeg(), headers={"content-type": "image/jpeg"},
                )
            return httpx.Response(404)

        c2 = fx.WeComClient(
            corp_id=fx.CORP, agent_id=fx.AGENT, secret=fx.SECRET, to_users=fx.USERS,
            transport=httpx.MockTransport(handler_http), resolver=lambda _: ["93.184.216.34"],
        )
        self.addAsyncCleanup(c2.aclose)
        res2 = await c2.upload_image(fx._jpeg(), timeout=2.0)
        self.assertEqual(res2["category"], "ok")
        self.assertEqual(res2["url"], "https://wework.qpic.cn/wwpic3az/a/0")
        gets = [c for c in calls if c[0] == "GET" and c[2] == "wework.qpic.cn"]
        self.assertEqual(len(gets), 1)
        self.assertEqual(gets[0][1], "https")
        self.assertEqual(gets[0][2], "wework.qpic.cn")
        self.assertFalse(any(scheme == "http" for _m, scheme, *_ in calls))

    async def test_f03_prefix_cap_small_chunk_early_stop_and_expired_deadline(self):
        class CountingStream(httpx.AsyncByteStream):
            def __init__(self, chunks):
                self.chunks = chunks
                self.read = 0
                self.closed = False

            async def __aiter__(self):
                for chunk in self.chunks:
                    self.read += len(chunk)
                    yield chunk

            async def aclose(self):
                self.closed = True

        stream = CountingStream([b"\xff", b"\xd8\xff"] + [b"x" * 70000])
        client = fx.WeComClient(
            corp_id=fx.CORP, agent_id=fx.AGENT, secret=fx.SECRET, to_users=fx.USERS,
            transport=httpx.MockTransport(lambda req: httpx.Response(
                200, headers={"content-type": "image/jpeg", "content-length": "999999"}, stream=stream,
            ) if req.url.host == "wework.qpic.cn" else httpx.Response(404)),
            resolver=lambda _: ["93.184.216.34"],
        )
        self.addAsyncCleanup(client.aclose)
        ok = await client._verify_hosted_cover_https(
            HOSTED, deadline=time.monotonic() + 2, clock=time.monotonic
        )
        self.assertTrue(ok)
        self.assertEqual(stream.read, 3)
        self.assertTrue(stream.closed)
        # Expired deadline rejects before any request.
        seen = []

        def handler(req):
            seen.append(req)
            return httpx.Response(200, content=fx._jpeg(), headers={"content-type": "image/jpeg"})

        c2 = fx.WeComClient(
            corp_id=fx.CORP, agent_id=fx.AGENT, secret=fx.SECRET, to_users=fx.USERS,
            transport=httpx.MockTransport(handler), resolver=lambda _: ["93.184.216.34"],
        )
        self.addAsyncCleanup(c2.aclose)
        self.assertFalse(await c2._verify_hosted_cover_https(
            HOSTED, deadline=time.monotonic() - 1, clock=time.monotonic
        ))
        self.assertEqual(seen, [])


class IdentityAndRuntimeFormalTests(p49.V1118Base):
    async def test_h01_identity_empty_injected_and_worker_no_second_cache(self):
        store = wp.PendingCoverBytesStore()
        cache = wp.WeComCoverUrlCache()
        rt = wp.WeComCoverRuntime(store=store, cache=cache)
        self.addCleanup(rt.shutdown)
        self.assertIs(rt.pending_store, store)
        self.assertIs(rt.cache, cache)
        d = nt.NotificationDispatcher(
            self.path, sender=None, wecom_client=self.client, wecom_settings=self.cfg,
            rules_getter=lambda: self.rules, cover_runtime=rt,
        )
        self.assertIs(d._cover_runtime, rt)
        self.assertIs(d.pending_cover_bytes, store)
        self.assertIs(d.wecom_cover_cache, cache)
        result = await d._sqlite_call(lambda: 42)
        self.assertEqual(result, 42)
        self.assertIs(d._cover_runtime, rt)
        self.assertIs(d.pending_cover_bytes, store)
        self.assertIs(d.wecom_cover_cache, cache)
        self.assertIs(d._cover_inflight, cache.inflight)
        await d.aclose()
        await d.aclose()
        rt.shutdown()
        rt.shutdown()
        self.assertIs(rt.pending_store, store)
        self.assertIs(rt.cache, cache)


if __name__ == "__main__":
    unittest.main(verbosity=2)
