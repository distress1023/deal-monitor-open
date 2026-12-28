"""v1.1.1 regression tests: same-product price memory + SMZDM post steps reprice."""
from __future__ import annotations

import asyncio
import json
import shutil
import tempfile
import time
import unittest
from contextlib import closing
from pathlib import Path
from types import SimpleNamespace

from app.adapters.xianbao import parse_xianbao_payload
from app.benchmark import beijing_day, beijing_day_bounds, record_deal_alert
from app.calculator import compute_price
from app.cards import render_card_caption, render_card_plain
from app.config import Settings
from app.db import (
    DECISION_ANALYZED,
    DECISION_DROPPED_UNPRICEABLE,
    DECISION_PENDING,
    connect,
    get_event_row,
    get_llm_usage,
    init_db,
    insert_event,
    list_purchases,
)
from app.llm_parser import LLMAnalysis, LLMCapExceeded
from app.main import _process_pending_event
from app.media_fetcher import ArticleRef, CardMedia
from app.models import RawDeal
from app.pipeline import evaluate_analysis
from app.price_memory import list_price_memory
from app.reports import build_monthly_report

REPO_ROOT = Path(__file__).resolve().parent.parent
RULES_EXAMPLE = REPO_ROOT / "config" / "rules.example.yaml"
DAY = 86400


def _plain(html_text: str) -> str:
    import html as html_lib
    import re
    return html_lib.unescape(re.sub(r"<[^>]+>", "", str(html_text or "")))


def _tempdir(testcase: unittest.TestCase) -> Path:
    path = Path(tempfile.mkdtemp(prefix="deal-monitor-p34-"))
    testcase.addCleanup(lambda: shutil.rmtree(path, True))
    return path


def _analysis_data(**overrides):
    data = {
        "is_target_deal": True,
        "category": "面点-常规猪肉水饺馄饨",
        "brand": "示例牌",
        "series_or_product": "猪肉水饺",
        "brand_tier": "other",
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


def _deal(**overrides) -> RawDeal:
    data = {
        "source": "xianbao_haodan",
        "title": "示例牌 猪肉水饺 500g 9.8元",
        "summary": "好价速冲",
        "content": "示例牌 猪肉水饺 500g 9.8元",
        "category_raw": "好单线报-食品",
        "price_raw": "9.8",
        "history_low": "",
        "url": "https://new.xianbao.fun/haodan/900000001.html",
    }
    data.update(overrides)
    return RawDeal(**data)


def _price_history_count(db: str) -> int:
    with closing(connect(db)) as conn:
        return int(conn.execute("SELECT COUNT(*) FROM price_history").fetchone()[0])


class PriceMemoryTests(unittest.IsolatedAsyncioTestCase):
    def _db(self) -> tuple[str, int]:
        path = _tempdir(self) / "memory.db"
        db = str(path)
        init_db(db)
        day_start, _ = beijing_day_bounds(1_800_000_000)
        return db, day_start + 6 * 3600  # 06:00 Beijing, safe from day boundary

    async def test_missing_weight_memory_drop_pushes_and_never_enters_price_history(self):
        db, t0 = self._db()
        a_high = _analysis(unit_spec_value=None, unit_spec_unit=None, final_cash_price=9.8)
        a_low = _analysis(unit_spec_value=None, unit_spec_unit=None, final_cash_price=8.8)
        deal = _deal(title="示例牌 猪肉水饺 好价 9.8元", history_low="")

        out_high = await evaluate_analysis(
            db_path=db, deal=deal, analysis=a_high, now=t0, dry_run=True, chat_id=42,
        )
        self.assertIsNone(out_high.notification)
        self.assertEqual(out_high.decision, DECISION_DROPPED_UNPRICEABLE)
        self.assertEqual(_price_history_count(db), 0)
        rows = list_price_memory(db)
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["last_price_cents"], 980)
        self.assertEqual(rows[0]["min_price_cents"], 980)
        self.assertEqual(rows[0]["last_seen_at"], t0)

        t1 = t0 + 2 * 3600
        out_low = await evaluate_analysis(
            db_path=db, deal=deal, analysis=a_low, now=t1, dry_run=False, chat_id=42,
        )
        self.assertEqual(out_low.decision, DECISION_DROPPED_UNPRICEABLE)
        self.assertIsNone(out_low.ledger_action)
        self.assertEqual(_price_history_count(db), 0)
        self.assertIsNotNone(out_low.notification)
        self.assertEqual(out_low.notification.kind, "price_drop")
        html = out_low.notification.html_text
        self.assertIn("降价提醒", html)
        self.assertIn("📌 同款上次见过 ¥9.80（2小时前）→ 本次 ¥8.80（少花 ¥1.00）", html)
        self.assertIn("缺克重请确认同包装", html)
        self.assertNotIn("破底漏价", html)
        self.assertNotIn("破底新低", html)
        self.assertNotIn("创近90天新低", html)

        snap = out_low.notification.snapshot_data
        self.assertIsNotNone(snap)
        self.assertEqual(snap["tier"], "price_drop")
        self.assertIn("memory_compare_json", snap)
        caption = render_card_caption(snap, how_open=True)
        visible = _plain(caption)
        self.assertIn("🟢 降价提醒｜示例牌 猪肉水饺", visible)
        self.assertIn("📌 同款上次见过 ¥9.80（2小时前）→ 本次 ¥8.80（少花 ¥1.00）｜缺克重请确认同包装", visible)
        self.assertLessEqual(len(caption), 1024)
        self.assertLessEqual(len(visible), 950)

        rows = list_price_memory(db)
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["last_price_cents"], 880)
        self.assertEqual(rows[0]["min_price_cents"], 880)
        self.assertEqual(rows[0]["last_seen_at"], t1)
        self.assertEqual(rows[0]["spec_hint"], "unknown×1")
        self.assertEqual(list_purchases(db), [])
        report = build_monthly_report(db, 2027, 1, now=t1 + 60)
        self.assertEqual(report["comparable_count"], 0)
        self.assertEqual(report["savings_total"], 0.0)

    async def test_known_weight_memory_drop_triggers_in_cold_history_without_report_pollution(self):
        db, t0 = self._db()
        a_high = _analysis(final_cash_price=9.8)
        a_low = _analysis(final_cash_price=8.8)
        deal = _deal(title="示例牌 猪肉水饺 500g 9.8元")
        out_high = await evaluate_analysis(
            db_path=db, deal=deal, analysis=a_high, now=t0, dry_run=True, chat_id=42,
        )
        self.assertIsNone(out_high.notification)
        self.assertEqual(_price_history_count(db), 1)
        row = list_price_memory(db)[0]
        self.assertEqual(row["spec_hint"], "500g×1")
        self.assertEqual(row["last_price_cents"], 980)

        t1 = t0 + 2 * 3600
        out_low = await evaluate_analysis(
            db_path=db, deal=deal, analysis=a_low, now=t1, dry_run=False, chat_id=42,
        )
        self.assertIsNotNone(out_low.notification)
        self.assertEqual(out_low.notification.kind, "price_drop")
        self.assertEqual(out_low.ledger_action, "appended")
        self.assertIn("push_queued:price_drop", out_low.reason)
        self.assertIn("memory_price_drop", out_low.reason)
        html = out_low.notification.html_text
        self.assertIn("🟢 <b>降价提醒", html)
        self.assertIn("📌 同款上次见过 ¥9.80（2小时前）→ 本次 ¥8.80（少花 ¥1.00）", html)
        self.assertNotIn("缺克重请确认同包装", html)
        self.assertNotIn("破底漏价", html)
        self.assertEqual(_price_history_count(db), 2)  # strict ledger keeps its own two valid quotes
        row = list_price_memory(db)[0]
        self.assertEqual(row["last_price_cents"], 880)
        self.assertEqual(row["min_price_cents"], 880)
        self.assertEqual(list_purchases(db), [])
        report = build_monthly_report(db, 2027, 1, now=t1 + 60)
        self.assertEqual(report["comparable_count"], 0)
        self.assertEqual(report["savings_total"], 0.0)
        # Memory table is independent from price_history.
        with closing(connect(db)) as conn:
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM product_price_memory").fetchone()[0], 1)

    async def test_same_or_under_5pct_drop_does_not_spam(self):
        for spec_kwargs in ({"unit_spec_value": 500, "unit_spec_unit": "g"}, {"unit_spec_value": None, "unit_spec_unit": None}):
            with self.subTest(spec=spec_kwargs):
                db, t0 = self._db()
                a_high = _analysis(final_cash_price=9.8, **spec_kwargs)
                a_same = _analysis(final_cash_price=9.8, **spec_kwargs)
                a_small_drop = _analysis(final_cash_price=9.6, **spec_kwargs)  # 2.04% < 5%
                deal = _deal(title="示例牌 猪肉水饺 500g 9.8元")
                await evaluate_analysis(db_path=db, deal=deal, analysis=a_high, now=t0, dry_run=True, chat_id=42)
                out_same = await evaluate_analysis(
                    db_path=db, deal=deal, analysis=a_same, now=t0 + 1800, dry_run=False, chat_id=42,
                )
                self.assertIsNone(out_same.notification)
                self.assertEqual(list_price_memory(db)[0]["last_price_cents"], 980)
                out_small = await evaluate_analysis(
                    db_path=db, deal=deal, analysis=a_small_drop, now=t0 + 3600, dry_run=False, chat_id=42,
                )
                self.assertIsNone(out_small.notification)
                self.assertNotIn("price_drop_queued", out_small.reason)
                rows = list_price_memory(db)
                self.assertEqual(rows[0]["last_price_cents"], 960)
                self.assertEqual(rows[0]["min_price_cents"], 960)
                if spec_kwargs["unit_spec_value"] is None:
                    self.assertEqual(_price_history_count(db), 0)
                else:
                    self.assertEqual(_price_history_count(db), 3)
                report = build_monthly_report(db, 2027, 1, now=t0 + 3660)
                self.assertEqual(report["comparable_count"], 0)
                self.assertEqual(report["savings_total"], 0.0)

    async def test_memory_key_separates_brand_and_spec(self):
        db, t0 = self._db()
        a_a = _analysis(brand="示例牌甲", unit_spec_value=450, unit_spec_unit="g", final_cash_price=9.8)
        a_b = _analysis(brand="示例牌乙", unit_spec_value=450, unit_spec_unit="g", final_cash_price=8.8)
        a_spec2 = _analysis(brand="示例牌甲", unit_spec_value=450, unit_spec_unit="g", final_cash_price=8.8, packs_per_item=2)
        deal = _deal(title="示例牌甲 猪肉水饺 450g×1 9.8元")
        await evaluate_analysis(db_path=db, deal=deal, analysis=a_a, now=t0, dry_run=True, chat_id=42)
        out_b = await evaluate_analysis(
            db_path=db, deal=_deal(title="示例牌乙 猪肉水饺 450g×1 8.8元"),
            analysis=a_b, now=t0 + 3600, dry_run=False, chat_id=42,
        )
        self.assertIsNone(out_b.notification)
        out_spec2 = await evaluate_analysis(
            db_path=db, deal=deal, analysis=a_spec2, now=t0 + 7200, dry_run=False, chat_id=42,
        )
        self.assertIsNone(out_spec2.notification)
        rows = list_price_memory(db)
        self.assertEqual(len(rows), 3)
        self.assertEqual(sorted(r["brand"] for r in rows), ["示例牌乙", "示例牌甲", "示例牌甲"])
        self.assertIn("450g×2", {r["spec_hint"] for r in rows})

    async def test_memory_drop_bypasses_12h_deal_cooldown_with_price_drop_header(self):
        db, t0 = self._db()
        deal = _deal(title="示例牌 猪肉水饺 500g 9.8元", history_low="历史新低")
        a_high = _analysis(final_cash_price=9.8, brand_tier="head")
        a_low = _analysis(final_cash_price=8.8, brand_tier="head")
        out_high = await evaluate_analysis(
            db_path=db, deal=deal, analysis=a_high, now=t0, dry_run=False, chat_id=42,
        )
        self.assertIsNotNone(out_high.notification)
        self.assertEqual(out_high.notification.kind, "normal")
        record_deal_alert(db, out_high.deal_key, 1.0, t0)  # would suppress the strict path
        out_low = await evaluate_analysis(
            db_path=db, deal=deal, analysis=a_low, now=t0 + 1800, dry_run=False, chat_id=42,
        )
        self.assertIsNotNone(out_low.notification)
        self.assertEqual(out_low.notification.kind, "price_drop")
        self.assertIn("push_queued:price_drop", out_low.reason)
        self.assertIn("降价提醒", out_low.notification.html_text)
        self.assertNotIn("破底漏价", out_low.notification.html_text)
        self.assertNotIn("cooldown_suppressed", out_low.reason)


class _FakeDeepSeek:
    def __init__(self, analyses: list[LLMAnalysis], model: str = "deepseek-chat") -> None:
        self.model = model
        self.analyses = list(analyses)
        self.calls: list[RawDeal] = []
        self.quota_calls = 0

    async def analyze(self, deal: RawDeal, *, quota_check=None) -> LLMAnalysis:
        self.calls.append(deal)
        if quota_check is not None:
            self.quota_calls += 1
            allowed, used, cap, first_hit = quota_check()
            if not allowed:
                raise LLMCapExceeded(used, cap, first_hit)
        if not self.analyses:
            raise AssertionError("fake deepseek exhausted")
        return self.analyses.pop(0) if len(self.analyses) > 1 else self.analyses[0]


class _FakeMediaFetcher:
    def __init__(self, media: CardMedia) -> None:
        self.media = media
        self.calls: list[str] = []

    async def fetch_for_card(self, article_url: str, *, budget: float | None = None):
        self.calls.append(article_url)
        return self.media


class SmzdmStepsRepriceTests(unittest.IsolatedAsyncioTestCase):
    def _settings(self, tmp: Path, *, daily_llm_cap: int = 10) -> Settings:
        return Settings(
            dry_run=False,
            webhook_token="valid-test-token",
            tg_bot_token="test-bot-token",
            tg_allowed_chat_id=42,
            tg_proxy="",
            deepseek_api_key="test-key",
            deepseek_model="deepseek-chat",
            daily_llm_cap=daily_llm_cap,
            db_path=str(tmp / "deal.db"),
            log_dir=str(tmp / "logs"),
            rules_path=str(RULES_EXAMPLE),
            enable_photo_cards=True,
            card_action_layout="compact_3row",
            enable_monthly_report=False,
        )

    def _pending_event(self, db: str, *, history_low: str = "历史新低") -> tuple[int, RawDeal]:
        payload = {
            "title": "示例牌 猪肉水饺 好价 9.8元",
            "summary": "好价速冲",
            "price_raw": "9.8",
            "category_raw": "好单线报-食品",
            "url": "https://www.smzdm.com/p/900000001/",
            "history_low": history_low,
            "source": "xianbao_zdm",
        }
        raw_payload = json.dumps(payload, ensure_ascii=False)
        deal = parse_xianbao_payload(payload, raw_text=raw_payload)
        event_id = insert_event(
            db, deal=deal, decision=DECISION_PENDING, reason="pending_llm;prefilter:none",
            now=int(time.time()), processing_status="pending",
        )
        return event_id, deal

    def _steps_media(self) -> CardMedia:
        return CardMedia(
            ref=ArticleRef("smzdm", "900000001", "https://www.smzdm.com/p/900000001/"),
            title="示例牌 猪肉水饺 好价",
            buy_steps=["先领券再下单", "450g×1到手9.8元"],
            buy_url="https://go.smzdm.com/0123456789abcdef/ca_aa_fx_95_900000001_0_2477_105_0",
        )

    async def _run_event(self, app: SimpleNamespace, event_id: int) -> None:
        await _process_pending_event(app, event_id)

    async def test_smzdm_steps_reprice_fixes_spec_contradiction_and_books_ledger(self):
        tmp = _tempdir(self)
        settings = self._settings(tmp)
        db = settings.db_path
        init_db(db)
        event_id, deal = self._pending_event(db)
        missing_spec = _analysis(
            unit_spec_value=None, unit_spec_unit=None, final_cash_price=9.8,
            brand_tier="head", evidence_quotes=["9.8元"],
        )
        repriced = _analysis(
            unit_spec_value=450, unit_spec_unit="g", final_cash_price=9.8,
            brand_tier="head", evidence_quotes=["450g×1到手9.8元"],
        )
        fake_ds = _FakeDeepSeek([missing_spec, repriced])
        fake_media = _FakeMediaFetcher(self._steps_media())
        app = SimpleNamespace(state=SimpleNamespace(
            settings=settings, deepseek=fake_ds, media_fetcher=fake_media,
            xianbao_client=None, dispatcher=None, bot=None, xianbao_public=None,
        ))
        await self._run_event(app, event_id)

        self.assertEqual(len(fake_ds.calls), 2)
        self.assertIn("450g×1到手9.8元", fake_ds.calls[1].summary)
        self.assertIn("原帖怎么买步骤", fake_ds.calls[1].summary)
        self.assertEqual(fake_media.calls, [deal.url])
        self.assertEqual(fake_ds.quota_calls, 2)
        day = beijing_day(int(time.time()))
        self.assertEqual(get_llm_usage(db, day)["calls"], 2)

        ev = get_event_row(db, event_id)
        self.assertEqual(ev["decision"], DECISION_ANALYZED)
        self.assertIn("ledger=appended", ev["reason"])
        self.assertIn("reprice=steps_ok", ev["reason"])
        self.assertNotIn("unpriceable", ev["reason"])
        with closing(connect(db)) as conn:
            ph = conn.execute("SELECT * FROM price_history").fetchall()
            nq = conn.execute("SELECT * FROM notify_queue").fetchall()
            snap = conn.execute("SELECT * FROM card_snapshots WHERE card_id=?", (str(event_id),)).fetchone()
        self.assertEqual(len(ph), 1)
        self.assertEqual(ph[0]["unit_spec_value"], 450)
        self.assertEqual(ph[0]["unit_spec_unit"], "g")
        self.assertEqual(ph[0]["cash_total_cents"], 980)
        self.assertEqual(len(nq), 1)
        self.assertEqual(nq[0]["kind"], "normal")
        self.assertIn("怎么买", nq[0]["html_text"])
        self.assertIn("450g×1到手9.8元", nq[0]["html_text"])
        self.assertNotIn("规格不全", nq[0]["html_text"])
        self.assertIsNotNone(snap)
        self.assertIn("450g", snap["spec_summary"])
        self.assertIn("450g×1到手9.8元", snap["buy_steps_json"])

    async def test_smzdm_steps_reprice_respects_daily_llm_cap(self):
        tmp = _tempdir(self)
        settings = self._settings(tmp, daily_llm_cap=1)
        db = settings.db_path
        init_db(db)
        event_id, _ = self._pending_event(db)
        missing_spec = _analysis(
            unit_spec_value=None, unit_spec_unit=None, final_cash_price=9.8,
            brand_tier="head", evidence_quotes=["9.8元"],
        )
        repriced = _analysis(
            unit_spec_value=450, unit_spec_unit="g", final_cash_price=9.8,
            brand_tier="head", evidence_quotes=["450g×1到手9.8元"],
        )
        fake_ds = _FakeDeepSeek([missing_spec, repriced])
        fake_media = _FakeMediaFetcher(self._steps_media())
        app = SimpleNamespace(state=SimpleNamespace(
            settings=settings, deepseek=fake_ds, media_fetcher=fake_media,
            xianbao_client=None, dispatcher=None, bot=None, xianbao_public=None,
        ))
        await self._run_event(app, event_id)

        self.assertEqual(len(fake_ds.calls), 2)  # second call attempted but quota rejected before HTTP
        day = beijing_day(int(time.time()))
        self.assertEqual(get_llm_usage(db, day)["calls"], 1)
        ev = get_event_row(db, event_id)
        self.assertEqual(ev["decision"], DECISION_DROPPED_UNPRICEABLE)
        self.assertNotIn("reprice=steps_ok", ev["reason"])
        with closing(connect(db)) as conn:
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM price_history").fetchone()[0], 0)
            nq = conn.execute("SELECT * FROM notify_queue").fetchall()
        self.assertEqual(len(nq), 1)
        self.assertEqual(nq[0]["kind"], "spec_warning")


if __name__ == "__main__":
    unittest.main()
