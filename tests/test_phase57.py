"""Public cold-start ceiling and minimum-price brand cooldown."""
import tempfile
import time
import unittest
from contextlib import closing
from pathlib import Path
from types import SimpleNamespace as NS

from app import db, main
from app.config import RuleSet
from app.pipeline import cold_public_blocked, evaluate_analysis
import test_phase34 as fixtures
from test_phase46 import _brand_kw, _insert_history, T0
from test_phase53 import _settings, _rules, CLEAN


class PublicPriceTests(unittest.IsolatedAsyncioTestCase):
    async def test_final_private_and_public_rows(self):
        for memory in (False, True):
            for baseline, blocked in ((8.0, True), (9.8, True), (10.0, False), (None, False)):
                with self.subTest(memory=memory, baseline=baseline), tempfile.TemporaryDirectory() as tmp:
                    settings = _settings(Path(tmp))
                    path = settings.db_path
                    db.init_db(path)
                    eid, deal = fixtures.SmzdmStepsRepriceTests()._pending_event(path)
                    a = fixtures._analysis(brand_tier="head")
                    rules = RuleSet(cold_start_baselines={a.category: baseline} if baseline else {})
                    snap = main._make_rules_snapshot(rules, rules_used="test", rules_warning=None,
                                                     meta={}, warnings=[], source="rules")
                    if memory:
                        await evaluate_analysis(
                            db_path=path, deal=deal, analysis=fixtures._analysis(
                                brand_tier="head", final_cash_price=12.8, evidence_quotes=["12.8元"]),
                            now=int(time.time())-7200, dry_run=True, chat_id=None, rules=rules)
                    app = NS(state=NS(settings=settings, deepseek=fixtures._FakeDeepSeek([a]),
                                      xianbao_client=None, xianbao_public=None, media_fetcher=None,
                                      dispatcher=None, bot=None, wecom_client=object()))
                    await main._process_pending_event(app, eid, rules_snapshot=snap)
                    with closing(db.connect(path)) as c:
                        kinds = sorted(r[0] for r in c.execute("SELECT kind FROM notify_queue"))
                        reason = c.execute("SELECT reason FROM event_log WHERE id=?", (eid,)).fetchone()[0]
                        self.assertGreater(c.execute("SELECT count(*) FROM price_history").fetchone()[0], 0)
                    kind = "price_drop" if memory else "normal"
                    want = [kind] if blocked else sorted([kind, "broadcast:"+kind, "wecom:"+kind])
                    self.assertEqual(kinds, want, reason)
                    self.assertEqual("public_blocked=cold_baseline" in reason, blocked)

    def test_units_categories_maturity_and_invalid_spec(self):
        for cat, unit, price, base in (
            ("纸品-抽纸常规3层", "元/100抽", 2.15625, 1.5),
            ("纸品-湿厕纸", "元/100抽", 8.725, 5.0),
            ("乳品-常规纯牛奶", "元/L", 8.0, 7.5),
            (CLEAN, "元/L", 100.0, None),
        ):
            with self.subTest(category=cat):
                calc = NS(category=cat, standard_unit_label=unit, ok=True, effective_unit_price=price)
                b = NS(local_days=0, cohort_days=0)
                out = NS(calc=calc, benchmark=b, notification=NS(kind="price_drop"), classification=None)
                def blocked():
                    return cold_public_blocked(out, db_path=None, now=T0, baselines={cat: base} if base else {},
                                               custom_categories=_rules().custom_categories)
                self.assertTrue(blocked())
                b.local_days = 3
                self.assertFalse(blocked())
                b.local_days, b.cohort_days = 0, 3
                self.assertFalse(blocked())
                b.cohort_days = 0
                calc.ok = False
                self.assertFalse(blocked())
                calc.ok = True
                out.notification.kind = "normal"
                out.classification = NS(reasons=["cold_xianbao_id_positive"])
                self.assertFalse(blocked())
                out.classification.reasons.append("cold_history_low")
                self.assertTrue(blocked())

    def test_window_minimum_precheck_and_transaction(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = str(Path(tmp) / "min.db")
            db.init_db(path)
            common = dict(category="洗护-精选牙线", brand="小鹿妈妈")
            for i, price in enumerate((0.04, 0.055)):
                _insert_history(path, str(i), **common, unit="元/件", price=price, event_id=i+1,
                                sent_at=T0-120+i, dedup_key="deal:old", item_match_key="same-item")
            with closing(db.connect(path)) as c:
                c.execute("BEGIN IMMEDIATE")
                for price, permit in ((0.108, False), (0.055, False), (0.04, False), (0.039, False),
                                      (0.038, True), (0.037, True)):
                    args = _brand_kw(**common, standard_unit_label="元/件", effective_unit_price=price,
                                     kind="price_drop", same_item_key="deal:old", item_match_key="same-item")
                    self.assertEqual(db.check_brand_deal_cooldown(path, **args), permit)
                    self.assertEqual(db.check_brand_deal_cooldown(conn=c, **args), permit)
                c.rollback()
