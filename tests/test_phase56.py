"""Regression tests for retiring spec-only warnings without retiring BLB."""
import json
import tempfile
import unittest
from contextlib import closing
from pathlib import Path

from unittest.mock import patch

from app.calculator import CalcResult, SPEC_WARNING_REASONS
from app.pipeline import evaluate_analysis
from app.db import connect, init_db
from app.notifications import NotificationDispatcher
from app.wecom import WECOM_FORMAT_VERSION, wecom_binding_fingerprint
from test_phase53 import OWNER, GROUP, CORP, AGENT, T0, _settings, _deal, _analysis, _rules


class SpecWarningRetirementTests(unittest.IsolatedAsyncioTestCase):
    async def test_all_invalid_warning_reasons_remain_auditable(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = str(Path(tmp) / "silent.db")
            init_db(db)
            deal = _deal("甲牌清洁液 600ml×2瓶", history_low="历史新低")
            analysis = _analysis(brand_tier="head")
            for reason in sorted(SPEC_WARNING_REASONS):
                calc = CalcResult(invalid_reason=reason, brand=analysis.brand,
                                  category=analysis.category, series_or_product="清洁液")
                with self.subTest(reason=reason), patch("app.pipeline.compute_price", return_value=calc):
                    out = await evaluate_analysis(
                        db_path=db, deal=deal, analysis=analysis, now=T0, dry_run=False,
                        chat_id=OWNER, persist=False, rules=_rules(),
                    )
                    self.assertEqual(out.decision, "dropped_unpriceable")
                    self.assertEqual(out.reason, "unpriceable:" + reason)
                    self.assertIsNone(out.notification)

    async def test_old_rows_cancel_before_send_but_private_blb_is_delivered(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = str(Path(tmp) / "data.db")
            init_db(db)
            tg, wc = [], []

            class Sender:
                async def send_message_result(self, text, **kwargs):
                    tg.append(text)
                    return {"ok": True, "status": "ok", "message_id": 42}

                async def send_message(self, text, **kwargs):
                    tg.append(text)
                    return True

            class WeCom:
                _to_users = ["Alice", "Bob"]

                async def send_card(self, meta, **kwargs):
                    wc.append(meta)
                    return {"category": "ok", "accepted_count": 2, "rejected_count": 0}

            meta = dict(version=WECOM_FORMAT_VERSION, msgtype="textcard", title="test",
                        description="body", url="https://www.smzdm.com/p/900530001/",
                        to_users=WeCom._to_users, binding=wecom_binding_fingerprint(CORP, AGENT))
            with closing(connect(db)) as c:
                for key, kind in (("1", "spec_warning"), ("2", "below_lower_bound")):
                    c.execute("INSERT INTO card_snapshots(card_id,card_kind,tier,created_at,updated_at) "
                              "VALUES (?,?,?,?,?)", (key, kind, kind, T0, T0))
                for kind, chat, card, text in (
                    ("spec_warning", OWNER, "1", "spec"),
                    ("broadcast:spec_warning", GROUP, "1", "copy"),
                    ("wecom:spec_warning", 0, "1", "wecom"),
                    ("spec_warning", OWNER, None, "legacy"),
                    ("spec_warning", OWNER, "2", "BLB"),
                ):
                    c.execute("INSERT INTO notify_queue(chat_id,html_text,reply_markup_json,status,"
                              "retry_count,expires_at,created_at,kind,card_id,version) "
                              "VALUES(?,?,?,'pending',1,?,?,?,?,1)",
                              (chat, text, json.dumps({"wecom": meta}) if not chat else None,
                               T0 + 3600, T0, kind, card))
            dispatcher = NotificationDispatcher(
                db, Sender(), owner_chat_id=OWNER, broadcast_chat_ids=(GROUP,),
                wecom_client=WeCom(), wecom_settings=_settings(Path(tmp), db_path=db),
            )
            await dispatcher.process_due(now=T0 + 1)
            await dispatcher.process_due(now=T0 + 2)
            with closing(connect(db)) as c:
                result = [tuple(r) for r in c.execute(
                    "SELECT status,last_error FROM notify_queue ORDER BY id")]
            self.assertEqual(result[:4], [
                ("cancelled", "spec_warning_disabled"),
                ("cancelled", "spec_warning_disabled"),
                ("cancelled", "wecom_spec_warning_disabled"),
                ("cancelled", "spec_warning_disabled"),
            ])
            self.assertEqual(result[4][0], "sent")
            self.assertEqual(tg, ["BLB"])
            self.assertEqual(wc, [])
