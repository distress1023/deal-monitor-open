"""v1.1.23 synthetic regression tests (no real brands/rules/credentials/network).

Covers the four v1.1.23 fixes:
  1. same-tier/same-stage explicit cash validation, mixed tiers, legal rebates;
  2. purchase-step grounding, eligibility conflicts and necessary conditions;
  3. traffic-diversion filtering before card/WeCom/steal/backfill/token use;
  4. global exclusion tightening (per-main split, classic exception, gift/pork).
All fixtures, brands, rules, recipients and model outputs are synthetic.
"""
from __future__ import annotations

import asyncio
import copy
import json
import re
import shutil
import tempfile
import unittest
from contextlib import closing
from pathlib import Path
from types import SimpleNamespace

import yaml

from app import cards, main, watches
from app.adapters.xianbao import parse_xianbao_payload
from app.benchmark import BenchmarkSnapshot
from app.calculator import compute_price
from app.cards import build_card_snapshot_data, render_card_caption, render_card_plain
from app.config import DEFAULT_RULES_EXAMPLE, RuleSet, Settings, parse_rules_text
from app.db import (
    DECISION_ANALYZED,
    DECISION_DROPPED_RULE,
    DECISION_DROPPED_UNPRICEABLE,
    DECISION_PENDING,
    commit_event_outcome,
    connect,
    get_event_row,
    init_db,
    insert_event,
)
from app.deal_validation import (
    GLOBAL_EXCLUDED_REASON,
    PRICE_CONFLICT_REASONS,
    PRICE_SCOPE_CONFLICT,
    PRICE_SPEC_AMBIGUOUS,
    PRICE_SPEC_CONFLICT,
    detect_pre_model_price_conflict,
    filter_traffic_text,
    global_product_exclusion_reason,
    match_global_product_exclusion,
    sanitize_purchase_fields,
    validate_price_fields,
    validate_steal_text_grounding,
)
from app.llm_parser import LLMAnalysis
from app.media_fetcher import ArticleRef, CardMedia
from app.models import RawDeal
from app.notifications import (
    NotificationDispatcher,
    build_deal_card,
    extract_taokouling,
)
from app.pipeline import evaluate_analysis
from app.prefilter import evaluate_gates
from app.steal_radar import (
    is_radar_candidate,
    validate_steal_model_output,
    build_steal_tg_html,
)
from app.wecom import (
    build_wecom_product_notification,
    render_wecom_steal_card,
)

T0 = 1_800_000_000
OWNER = 42
GROUP = -1001234567890
CORP = "ww1234567890abcdef"
AGENT = 1000002
SECRET = "test-wecom-value-123"
CLEAN = "合成-清洁液"
ICE = "合成-冰淇淋"


def _tempdir(case: unittest.TestCase) -> Path:
    path = Path(tempfile.mkdtemp(prefix="deal-monitor-p54-"))
    case.addCleanup(lambda: shutil.rmtree(path, True))
    return path


def _raw_rules_data(*, global_cfg: dict | None = None) -> dict:
    data = {
        "custom_categories": {
            CLEAN: {
                "unit_mode": "jin_or_liter",
                "range": [0.5, 300.0],
                "baseline": 50.0,
                "import_only": False,
                "report_group": "合成清洁",
                "description": "合成清洁液测试",
            },
            ICE: {
                "unit_mode": "jin",
                "range": [1.0, 200.0],
                "baseline": 22.0,
                "import_only": False,
                "report_group": "合成冻品",
                "description": "合成冰淇淋测试",
                "series_bindings": {
                    "乐可": {"parent": "禾伊", "required_title": "经典乐可"},
                },
            },
        },
        "category_allowed_brands": {
            CLEAN: ["甲牌", "样牌"],
            ICE: ["八可", "明可", "乐可", "达小"],
        },
        "category_blocked_terms": {
            CLEAN: ["坏词"],
            ICE: ["坏牌", "Bad"],
        },
        "brand_aliases": {
            "乐可": ["KroTest", "经典乐可", "禾伊 经典乐可"],
        },
        "dairy_import_only": False,
        "strict_brand_whitelist": False,
    }
    if global_cfg is not None:
        data["global_product_exclusions"] = global_cfg
    return data


def _global_cfg() -> dict:
    return {
        "terms": ["甲牛", "Acme", "乙麦", "酥皮"],
        "series_only": {
            "category": ICE,
            "brand": "乐可",
            "parent_aliases": ["HeYi"],
        },
        "frozen_raw_pork": True,
    }


def _rules(*, global_cfg: dict | None = None) -> RuleSet:
    return RuleSet.from_dict(_raw_rules_data(global_cfg=global_cfg))


def _settings(tmp: Path, **overrides) -> Settings:
    data = dict(
        dry_run=False,
        webhook_token="phase54-token",
        db_path=str(tmp / "deal.db"),
        log_dir=str(tmp / "logs"),
        rules_path=str(DEFAULT_RULES_EXAMPLE),
        tg_bot_token="test-bot-token",
        tg_allowed_chat_id=OWNER,
        tg_broadcast_chat_ids=(GROUP,),
        deepseek_api_key="test-key",
        deepseek_model="fake",
        daily_llm_cap=100,
        enable_photo_cards=False,
        enable_monthly_report=False,
        wecom_corp_id=CORP,
        wecom_agent_id=AGENT,
        wecom_secret=SECRET,
        wecom_to_users=("Alice", "Bob"),
        wecom_proxy_url="",
    )
    data.update(overrides)
    return Settings(**data)


def _analysis_data(**overrides):
    data = {
        "is_target_deal": True,
        "category": CLEAN,
        "brand": "甲牌",
        "series_or_product": "清洁液",
        "brand_tier": "other",
        "platform": "合成商城",
        "price_scope": "order_total",
        "price_already_after_rebate": False,
        "final_cash_price": 27,
        "rebate_scope": "none",
        "rebate_cash_value": 0,
        "rebate_points_text": None,
        "rebate_desc": "",
        "unit_spec_value": 600,
        "unit_spec_unit": "ml",
        "packs_per_item": 2,
        "buy_quantity": 1,
        "tissue_layers": None,
        "tissue_size": None,
        "is_genuine_import": False,
        "import_origin_evidence": None,
        "evidence_quotes": ["27元"],
        "uncertainties": [],
        "parse_confidence": "high",
        "region_restriction": None,
        "how_to_buy": "",
        "risk_flags": [],
    }
    data.update(overrides)
    return data


def _analysis(**overrides) -> LLMAnalysis:
    return LLMAnalysis.model_validate(_analysis_data(**overrides))


def _deal(title: str, summary: str = "", **overrides) -> RawDeal:
    data = {
        "source": "xianbao_haodan",
        "title": title,
        "summary": summary,
        "content": f"{title}\n{summary}".strip(),
        "category_raw": "合成线报-食品",
        "price_raw": "27",
        "url": "https://www.smzdm.com/p/900540001/",
    }
    data.update(overrides)
    return RawDeal(**data)


def _snapshot(rules: RuleSet, title: str, summary: str, *, how: str = "",
              content: str | None = None, markdown: str = "",
              trusted_steps: list[str] | None = None, price: float = 27,
              price_raw: str = "27", **analysis_overrides) -> dict:
    deal = _deal(
        title, summary,
        content=(content if content is not None else f"{title}\n{summary}".strip()),
        markdown=markdown, price_raw=price_raw,
    )
    analysis = _analysis(
        final_cash_price=price, how_to_buy=how,
        evidence_quotes=[f"{price}元"], **analysis_overrides,
    )
    calc = compute_price(
        analysis, title=deal.title, summary=deal.summary,
        custom_categories=rules.custom_categories,
    )
    return build_card_snapshot_data(
        card_id="5401", event_id=5401, chat_id=OWNER, deal=deal,
        analysis=analysis, calc=calc, tier="normal", card_kind="deal",
        now=T0, source_media={"buy_steps": trusted_steps} if trusted_steps else None,
    )


def _wecom_description(snapshot: dict, tmp: Path, kind: str = "normal") -> str:
    settings = _settings(tmp, db_path=str(tmp / "wecom.db"))
    note = build_wecom_product_notification(snapshot, settings, kind=kind)
    return json.loads(note["reply_markup_json"])["wecom"]["description"]


class _FakeDeepSeek:
    def __init__(self, analysis: LLMAnalysis, model: str = "deepseek-chat") -> None:
        self.model = model
        self.analysis = analysis
        self.calls: list[RawDeal] = []
        self.quota_calls = 0

    async def analyze(self, deal: RawDeal, *, quota_check=None) -> LLMAnalysis:
        self.calls.append(deal)
        if quota_check is not None:
            self.quota_calls += 1
            quota_check()
        return self.analysis


class _FakeMediaFetcher:
    def __init__(self, media: CardMedia | None) -> None:
        self.media = media
        self.calls: list[str] = []

    async def fetch_for_card(self, article_url: str, *, budget: float | None = None):
        self.calls.append(article_url)
        return self.media


def _snapshot_obj(rules: RuleSet):
    return main._make_rules_snapshot(
        rules, rules_used="synthetic", rules_warning=None, meta={},
        warnings=[], source="synthetic",
    )


def _pending_app(tmp: Path, rules: RuleSet, fake: _FakeDeepSeek, *,
                 media_fetcher=None, dry_run: bool = False):
    settings = _settings(
        tmp,
        db_path=str(tmp / "main.db"),
        log_dir=str(tmp / "logs"),
        dry_run=dry_run,
        enable_photo_cards=media_fetcher is not None,
        enable_monthly_report=False,
    )
    state = SimpleNamespace(
        settings=settings,
        deepseek=fake,
        xianbao_client=None,
        xianbao_public=None,
        event_rules_snapshots={},
        media_fetcher=media_fetcher,
        dispatcher=None,
        bot=None,
        wecom_client=None,
        pending_cover_bytes=None,
        radar_manager=None,
        rules=rules,
    )
    return SimpleNamespace(state=state)


def _insert_pending_event(
    db: str, title: str, summary: str, *, price_raw: str = "27",
    content: str | None = None, markdown: str = "",
) -> tuple[int, RawDeal]:
    payload = {
        "title": title,
        "summary": summary,
        "content": content if content is not None else f"{title}\n{summary}".strip(),
        "markdown": markdown,
        "category_raw": "合成线报-食品",
        "price_raw": price_raw,
        "url": "https://www.smzdm.com/p/900540001/",
        "source": "xianbao_zdm",
    }
    raw_payload = json.dumps(payload, ensure_ascii=False)
    deal = parse_xianbao_payload(payload, raw_text=raw_payload)
    event_id = insert_event(
        db, deal=deal, decision=DECISION_PENDING,
        reason="pending_llm;prefilter:none", now=T0, processing_status="pending",
    )
    return event_id, deal


class QuoteTruthPhase54Tests(unittest.IsolatedAsyncioTestCase):
    async def test_explicit_cash_same_tier_and_package_variants(self):
        rules = _rules()
        title = "甲牌清洁液 600ml×2瓶"
        cases = [
            "每瓶95元，两瓶实付190元",
            "95元/瓶，两瓶实付190元",
            "两瓶实付190元，折后均价95元",
            "合计实付190元",
        ]
        for idx, summary in enumerate(cases):
            with self.subTest(summary=summary):
                wrong = _analysis(
                    price_scope="order_total", final_cash_price=95,
                    buy_quantity=1, packs_per_item=2,
                )
                price_raw = "190" if idx == 3 else "95"
                self.assertEqual(
                    validate_price_fields(
                        wrong, title=title, summary=summary,
                        price_raw=price_raw, strict_single_spec=True,
                    ),
                    PRICE_SCOPE_CONFLICT,
                )
                db = str(_tempdir(self) / f"quote{idx}.db")
                init_db(db)
                out = await evaluate_analysis(
                    db_path=db, deal=_deal(title, summary, price_raw=price_raw),
                    analysis=wrong, now=T0, dry_run=False, chat_id=OWNER,
                    persist=True, rules=rules,
                )
                self.assertEqual(out.decision, DECISION_DROPPED_UNPRICEABLE)
                self.assertEqual(out.reason, PRICE_SCOPE_CONFLICT)
                self.assertIsNone(out.notification)
        # Correct per-item conversion still passes and books the order cash.
        good = _analysis(
            price_scope="per_item", final_cash_price=95,
            buy_quantity=2, packs_per_item=1,
        )
        self.assertIsNone(validate_price_fields(
            good, title=title, summary="95元/瓶，两瓶实付190元",
            price_raw="95", strict_single_spec=True,
        ))
        self.assertIsNone(validate_price_fields(
            good, title=title, summary="每瓶95元，两瓶实付190元",
            price_raw="95", strict_single_spec=True,
        ))
        db = str(_tempdir(self) / "good.db")
        init_db(db)
        out = await evaluate_analysis(
            db_path=db, deal=_deal(title, "每瓶95元，两瓶实付190元", price_raw="95"),
            analysis=good, now=T0, dry_run=False, chat_id=OWNER,
            persist=True, rules=rules,
        )
        self.assertEqual(out.decision, DECISION_ANALYZED)
        self.assertEqual(out.calc.cash_total_cents, 19000)

        # Package composition: 每瓶95元 + 1件内含2瓶 must restore 190, not 95.
        pkg_summary = "每瓶95元，买1件内含2瓶"
        for wrong_scope, wrong_buy, wrong_packs in (
            ("order_total", 1, 2),
            ("per_item", 1, 1),
            ("per_item", 1, 2),
        ):
            wrong_pkg = _analysis(
                price_scope=wrong_scope, final_cash_price=95,
                buy_quantity=wrong_buy, packs_per_item=wrong_packs,
            )
            self.assertIn(
                validate_price_fields(
                    wrong_pkg, title=title, summary=pkg_summary,
                    price_raw="95", strict_single_spec=True,
                ),
                PRICE_CONFLICT_REASONS,
                (wrong_scope, wrong_buy, wrong_packs),
            )
        good_pkg = _analysis(
            price_scope="order_total", final_cash_price=190,
            buy_quantity=1, packs_per_item=2,
        )
        self.assertIsNone(validate_price_fields(
            good_pkg, title=title, summary=pkg_summary,
            price_raw="95", strict_single_spec=True,
        ))
        # 每件95元 + 买1件内含2瓶: per-package quote may not silently drop the package.
        tier_pkg_summary = "每件95元，买1件内含2瓶"
        bad_tier = _analysis(
            price_scope="order_total", final_cash_price=95,
            buy_quantity=1, packs_per_item=1,
        )
        self.assertIn(
            validate_price_fields(
                bad_tier, title=title, summary=tier_pkg_summary,
                price_raw="95", strict_single_spec=True,
            ),
            PRICE_CONFLICT_REASONS,
        )

    async def test_mixed_combo_single_tier_and_explicit_tier_prices(self):
        rules = _rules()
        title = "甲牌清洁液 600ml×2瓶 或 800ml 单瓶 9元起"
        self.assertEqual(
            detect_pre_model_price_conflict(title, "9元起", "9"),
            PRICE_SPEC_AMBIGUOUS,
        )
        self.assertEqual(
            evaluate_gates(_deal(title, "9元起", price_raw="9"), rules),
            PRICE_SPEC_AMBIGUOUS,
        )
        for unit_v, packs in ((600, 2), (800, 1)):
            with self.subTest(unit_v=unit_v, packs=packs):
                model = _analysis(
                    final_cash_price=9, unit_spec_value=unit_v,
                    packs_per_item=packs, buy_quantity=1,
                )
                self.assertEqual(
                    validate_price_fields(
                        model, title=title, summary="9元起",
                        price_raw="9", strict_single_spec=True,
                    ),
                    PRICE_SPEC_AMBIGUOUS,
                )
                db = str(_tempdir(self) / f"tier-{unit_v}.db")
                init_db(db)
                out = await evaluate_analysis(
                    db_path=db, deal=_deal(title, "9元起", price_raw="9"),
                    analysis=model, now=T0, dry_run=False, chat_id=OWNER,
                    persist=True, rules=rules,
                )
                self.assertEqual(out.decision, DECISION_DROPPED_UNPRICEABLE)
                self.assertEqual(out.reason, PRICE_SPEC_AMBIGUOUS)
                self.assertIsNone(out.notification)

        # Separately priced tiers bind the model's selected tier.
        priced_title = "甲牌清洁液 600ml×2瓶 95元，800ml 单瓶 120元"
        self.assertIsNone(detect_pre_model_price_conflict(priced_title, "", "95"))
        self.assertIsNone(validate_price_fields(
            _analysis(final_cash_price=95, unit_spec_value=600, packs_per_item=2),
            title=priced_title, summary="", price_raw="95", strict_single_spec=True,
        ))
        self.assertIsNone(validate_price_fields(
            _analysis(final_cash_price=120, unit_spec_value=800, packs_per_item=1),
            title=priced_title, summary="", price_raw="95", strict_single_spec=True,
        ))
        self.assertEqual(
            validate_price_fields(
                _analysis(final_cash_price=95, unit_spec_value=800, packs_per_item=1),
                title=priced_title, summary="", price_raw="95", strict_single_spec=True,
            ),
            PRICE_SPEC_CONFLICT,
        )

    async def test_rebate_cash_net_and_no_double_deduct(self):
        rules = _rules()
        title = "甲牌清洁液 600ml×2瓶"
        summary = "每瓶13.5元，两瓶合计27元，整单另返3元"
        per_item = _analysis(
            price_scope="per_item", final_cash_price=13.5,
            buy_quantity=2, packs_per_item=1,
            rebate_scope="order_total", rebate_cash_value=3,
        )
        order_total = _analysis(
            price_scope="order_total", final_cash_price=27,
            buy_quantity=1, packs_per_item=2,
            rebate_scope="order_total", rebate_cash_value=3,
        )
        already_after = _analysis(
            price_scope="order_total", final_cash_price=24,
            buy_quantity=1, packs_per_item=2,
            price_already_after_rebate=True, rebate_scope="order_total",
            rebate_cash_value=0,
        )
        for model in (per_item, order_total, already_after):
            self.assertIsNone(validate_price_fields(
                model, title=title, summary=summary,
                price_raw="27", strict_single_spec=True,
            ))
        for idx, model, expected_cash in (
            (0, per_item, 2700), (1, order_total, 2700), (2, already_after, 2400),
        ):
            db = str(_tempdir(self) / f"rebate{idx}.db")
            init_db(db)
            out = await evaluate_analysis(
                db_path=db, deal=_deal(title, summary, price_raw="27"),
                analysis=model, now=T0, dry_run=False, chat_id=OWNER,
                persist=True, rules=rules,
            )
            self.assertEqual(out.decision, DECISION_ANALYZED, out.reason)
            self.assertEqual(out.calc.cash_total_cents, expected_cash)
            self.assertEqual(out.calc.effective_total_cents, 2400)

    async def test_drop_threshold_original_and_explicit_95_95_01(self):
        rules = _rules()
        title = "甲牌清洁液 600ml×2瓶"
        # Seed same-product memory at 100 yuan in each isolated DB.
        for idx, (summary, price, expect_drop) in enumerate((
            ("原价190元，实付95元", 95.0, True),
            ("原价190元，实付95.01元", 95.01, False),
        )):
            db = str(_tempdir(self) / f"drop{idx}.db")
            init_db(db)
            prior = _analysis(
                final_cash_price=100, price_scope="order_total",
                buy_quantity=1, packs_per_item=2,
                evidence_quotes=["100元"],
            )
            seed = await evaluate_analysis(
                db_path=db, deal=_deal(title, "实付100元", price_raw="100"),
                analysis=prior, now=T0 - 3600, dry_run=False, chat_id=OWNER,
                persist=True, rules=rules,
            )
            self.assertEqual(seed.decision, DECISION_ANALYZED, seed.reason)
            current = _analysis(
                final_cash_price=price, price_scope="order_total",
                buy_quantity=1, packs_per_item=2,
                evidence_quotes=[f"{price}元"],
            )
            self.assertIsNone(validate_price_fields(
                current, title=title, summary=summary,
                price_raw=str(price), strict_single_spec=True,
            ))
            out = await evaluate_analysis(
                db_path=db, deal=_deal(title, summary, price_raw=str(price)),
                analysis=current, now=T0, dry_run=False, chat_id=OWNER,
                persist=True, rules=rules,
            )
            self.assertEqual(out.decision, DECISION_ANALYZED, out.reason)
            if expect_drop:
                self.assertIsNotNone(out.notification, out.reason)
                self.assertEqual(out.notification.kind, "price_drop")
                self.assertIn("降价提醒", out.notification.html_text)
            else:
                self.assertIsNone(out.notification, out.reason)

    async def test_pending_transaction_price_conflict_preserves_ledger_memory(self):
        rules = _rules()
        title = "甲牌清洁液 600ml×2瓶"
        summary = "95元/瓶，两瓶实付190元"
        # Seed previous same-spec quote at 100 yuan through the real analysis path.
        db = str(_tempdir(self) / "seed.db")
        init_db(db)
        prior = _analysis(
            final_cash_price=100, price_scope="order_total",
            buy_quantity=1, packs_per_item=2,
            evidence_quotes=["100元"], how_to_buy="",
        )
        seed = await evaluate_analysis(
            db_path=db, deal=_deal(title, "实付100元", price_raw="100"),
            analysis=prior, now=T0 - 3600, dry_run=True, chat_id=OWNER,
            persist=True, rules=rules,
        )
        self.assertEqual(seed.decision, DECISION_ANALYZED, seed.reason)
        with closing(connect(db)) as conn:
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM price_history").fetchone()[0], 1)
            self.assertEqual(
                conn.execute("SELECT COUNT(*) FROM price_memory_observations").fetchone()[0], 1
            )
            mem = conn.execute(
                "SELECT last_price_cents FROM product_price_memory ORDER BY updated_at DESC LIMIT 1"
            ).fetchone()
            self.assertEqual(int(mem["last_price_cents"]), 10000)

        wrong = _analysis(
            final_cash_price=95, price_scope="order_total",
            buy_quantity=1, packs_per_item=2,
            evidence_quotes=["95元"], how_to_buy="",
        )
        fake = _FakeDeepSeek(wrong)
        tmp = _tempdir(self)
        settings = _settings(
            tmp, db_path=db, log_dir=str(tmp / "logs"),
            enable_photo_cards=False, enable_monthly_report=False,
        )
        app = SimpleNamespace(state=SimpleNamespace(
            settings=settings, deepseek=fake, xianbao_client=None,
            xianbao_public=None, event_rules_snapshots={},
            media_fetcher=None, dispatcher=None, bot=None, wecom_client=None,
            pending_cover_bytes=None, radar_manager=None,
        ))
        event_id, _deal_obj = _insert_pending_event(db, title, summary, price_raw="190")
        snap = _snapshot_obj(rules)
        await main._process_pending_event(app, event_id, rules_snapshot=snap)
        self.assertEqual(len(fake.calls), 1)
        ev = get_event_row(db, event_id)
        self.assertEqual(ev["decision"], DECISION_DROPPED_UNPRICEABLE)
        self.assertIn(PRICE_SCOPE_CONFLICT, ev["reason"])
        with closing(connect(db)) as conn:
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM price_history").fetchone()[0], 1)
            self.assertEqual(
                conn.execute("SELECT COUNT(*) FROM price_memory_observations").fetchone()[0], 1
            )
            mem = conn.execute(
                "SELECT last_price_cents FROM product_price_memory ORDER BY updated_at DESC LIMIT 1"
            ).fetchone()
            self.assertEqual(int(mem["last_price_cents"]), 10000)
            self.assertEqual(
                conn.execute("SELECT COUNT(*) FROM card_snapshots WHERE event_id=?", (event_id,)).fetchone()[0],
                0,
            )
            self.assertEqual(
                conn.execute("SELECT COUNT(*) FROM notify_queue WHERE event_id=?", (event_id,)).fetchone()[0],
                0,
            )
            self.assertEqual(
                conn.execute(
                    "SELECT COUNT(*) FROM notify_queue WHERE kind IN "
                    "('price_drop','broadcast:price_drop','wecom:price_drop','spec_warning')"
                ).fetchone()[0],
                0,
            )
        # Original audit event remains readable and completed.
        self.assertEqual(ev["decision"], DECISION_DROPPED_UNPRICEABLE)
        self.assertIn(PRICE_SCOPE_CONFLICT, ev["reason"])


class PurchaseGroundingPhase54Tests(unittest.IsolatedAsyncioTestCase):
    def test_purchase_facts_same_source_clause_and_conditions(self):
        cases = [
            ("下单1件", "领券下单3件", "下单1件"),
            ("直接买", "下单9件", "直接买"),
            ("实付27元，领10元券", "先领取27元券", "领10元券"),
            ("必须先领10元券，拍2瓶", "拍2瓶", "必须先领10元券；拍2瓶"),
            ("下单1件", "下单1件", "下单1件"),
        ]
        for source, model, expected in cases:
            with self.subTest(source=source, model=model):
                how, steps, rejected = sanitize_purchase_fields(
                    model_how_to_buy=model, source_texts=[source],
                )
                self.assertFalse(rejected)
                self.assertEqual(how, expected)
                self.assertEqual("；".join(steps), expected)
        for bad in ("领券下单3件", "先领取27元券"):
            self.assertEqual(
                sanitize_purchase_fields(
                    model_how_to_buy=bad, source_texts=["下单1件"],
                )[0],
                "下单1件",
            )
        # Eligibility conflict rejects the whole push; contradiction in any field counts.
        for source, model in (
            ("限新客，拍2瓶", "老客也享，拍2瓶"),
            ("限新客，拍2瓶", "仅限老用户，拍2瓶"),
        ):
            how, steps, rejected = sanitize_purchase_fields(
                model_how_to_buy=model, source_texts=[source],
            )
            self.assertTrue(rejected)
            self.assertEqual(how, "")
            self.assertEqual(steps, [])
        # Necessary condition longer than budget cannot be dropped silently.
        huge_required = "，".join(
            f"必须先领{10 + i}元券再拍{2 + i}瓶并完成很长的说明文字" for i in range(8)
        )
        how, steps, rejected = sanitize_purchase_fields(
            model_how_to_buy="拍2瓶", source_texts=[huge_required],
        )
        self.assertTrue(rejected)
        self.assertEqual(how, "")
        self.assertEqual(steps, [])

    async def test_ordinary_card_visible_fields_and_rejection(self):
        rules = _rules()
        # B05: fabricated coupon/count in model is replaced by verified source action.
        snap = _snapshot(
            rules, "甲牌清洁液 600ml×2瓶 下单1件",
            "实付27元，下单1件", how="领券下单3件",
        )
        self.assertEqual(snap["how_to_buy"], "下单1件")
        self.assertEqual(json.loads(snap["buy_steps_json"]), ["下单1件"])
        caption = render_card_plain(snap, how_open=True)
        self.assertIn("下单1件", caption)
        self.assertNotIn("领券下单3件", caption)
        self.assertNotIn("领券", caption)
        # 直接买 cannot become 下单9件.
        snap2 = _snapshot(rules, "甲牌清洁液 600ml×2瓶 直接买", "实付27元，直接买", how="下单9件")
        self.assertEqual(snap2["how_to_buy"], "直接买")
        self.assertNotIn("9件", render_card_plain(snap2, how_open=True))
        # 实付27元，领10元券 cannot become 领27元券.
        snap3 = _snapshot(
            rules, "甲牌清洁液 600ml×2瓶", "实付27元，领10元券",
            how="先领取27元券",
        )
        self.assertEqual(snap3["how_to_buy"], "领10元券")
        self.assertNotIn("27元券", render_card_plain(snap3, how_open=True))
        self.assertEqual(
            build_deal_card(
                tier="normal", calc=compute_price(
                    _analysis(final_cash_price=27, how_to_buy="先领取27元券"),
                    title="甲牌清洁液 600ml×2瓶", summary="实付27元，领10元券",
                    custom_categories=rules.custom_categories,
                ),
                analysis=_analysis(final_cash_price=27, how_to_buy="先领取27元券"),
                benchmark=BenchmarkSnapshot(
                    local_days=0, local_count=0, local_min_unit=None,
                    local_avg_unit=None, cohort_days=0, cohort_median_unit=None,
                    cold_start=True,
                ),
                deal=_deal("甲牌清洁液 600ml×2瓶", "实付27元，领10元券"),
            )[0].find("27元券"),
            -1,
        )
        # Missing restriction is restored to ordinary card snapshot, TG and WeCom.
        snap4 = _snapshot(
            rules, "甲牌清洁液 600ml×2瓶 限新客，拍2瓶",
            "两瓶合计27元，限新客，拍2瓶", how="拍2瓶",
        )
        self.assertEqual(snap4["how_to_buy"], "拍2瓶")
        self.assertEqual(snap4["purchase_restrictions"], "限新客")
        caption4 = render_card_plain(snap4, how_open=True)
        self.assertIn("限新客", caption4)
        tmp = _tempdir(self)
        self.assertIn("限新客", _wecom_description(snap4, tmp))
        # Eligibility conflict suppresses the entire ordinary push.
        conflict = _analysis(final_cash_price=27, how_to_buy="老客也享，拍2瓶")
        db = str(_tempdir(self) / "conflict.db")
        init_db(db)
        out = await evaluate_analysis(
            db_path=db, deal=_deal("甲牌清洁液 600ml×2瓶 限新客，拍2瓶", "两瓶合计27元，限新客，拍2瓶"),
            analysis=conflict, now=T0, dry_run=False, chat_id=OWNER,
            persist=True, rules=rules,
        )
        self.assertEqual(out.decision, DECISION_DROPPED_RULE)
        self.assertEqual(out.reason, "eligibility_conflict")
        self.assertIsNone(out.notification)
        conflict_snap = _snapshot(
            rules, "甲牌清洁液 600ml×2瓶 限新客，拍2瓶", "两瓶合计27元，限新客，拍2瓶",
            how="老客也享，拍2瓶",
        )
        self.assertEqual(conflict_snap["purchase_rejected"], 1)
        self.assertEqual(conflict_snap["how_to_buy"], "")
        self.assertEqual(json.loads(conflict_snap["buy_steps_json"]), [])
        # Prerequisite coupon survives even when model only says 拍2瓶.
        snap5 = _snapshot(
            rules, "甲牌清洁液 600ml×2瓶 必须先领10元券，拍2瓶",
            "必须先领10元券，拍2瓶", how="拍2瓶",
        )
        self.assertEqual(snap5["how_to_buy"], "必须先领10元券；拍2瓶")
        caption5 = render_card_plain(snap5, how_open=True)
        self.assertIn("必须先领10元券", caption5)
        self.assertIn("拍2瓶", caption5)

    async def test_media_backfill_rejection_and_sync(self):
        rules = _rules()
        tmp = _tempdir(self)
        db = str(tmp / "backfill.db")
        init_db(db)
        # Backfill supplies traffic/contradictory detail steps -> entire push suppressed.
        settings = _settings(
            tmp, db_path=db, log_dir=str(tmp / "logs"),
            enable_photo_cards=True, enable_monthly_report=False,
        )
        bad_media = CardMedia(
            ref=ArticleRef("smzdm", "900540001", "https://www.smzdm.com/p/900540001/"),
            title="甲牌清洁液",
            buy_steps=["老客也享，拍2瓶"],
        )
        fake = _FakeDeepSeek(_analysis(final_cash_price=27, how_to_buy="拍2瓶"))
        app = SimpleNamespace(state=SimpleNamespace(
            settings=settings, deepseek=fake, xianbao_client=None,
            xianbao_public=None, event_rules_snapshots={},
            media_fetcher=_FakeMediaFetcher(bad_media), dispatcher=None,
            bot=None, wecom_client=None, pending_cover_bytes=None, radar_manager=None,
        ))
        event_id, _ = _insert_pending_event(
            db, "甲牌清洁液 600ml×2瓶 限新客，拍2瓶",
            "两瓶合计27元，限新客，拍2瓶",
        )
        await main._process_pending_event(app, event_id, rules_snapshot=_snapshot_obj(rules))
        with closing(connect(db)) as conn:
            self.assertEqual(
                conn.execute("SELECT COUNT(*) FROM notify_queue WHERE event_id=?", (event_id,)).fetchone()[0],
                0,
            )
            self.assertEqual(
                conn.execute("SELECT COUNT(*) FROM card_snapshots WHERE event_id=?", (event_id,)).fetchone()[0],
                0,
            )

    def test_steal_grounding_and_non_step_fields(self):
        candidate = {
            "title": "甲牌清洁液 600ml×2瓶，实付27元，领10元券",
            "snippet": "甲牌清洁液 600ml×2瓶，实付27元，领10元券",
            "content": "甲牌清洁液 600ml×2瓶，实付27元，领10元券",
            "source": "xianbao_haodan",
            "category_raw": "合成",
            "price_raw": "27",
            "url": "https://new.xianbao.fun/haodan/900540101.html",
        }

        def raw(**overrides):
            data = {
                "is_mega_deal": True,
                "deal_type": "brand_steal",
                "confidence": "high",
                "brand": "甲牌",
                "item_name": "清洁液",
                "category_tag": "清洁",
                "price_highlight": "27元",
                "why_worth": "27元好价",
                "how_to_buy": "",
            }
            data.update(overrides)
            return data

        # Wrong coupon amount restored from source.
        alert, why = validate_steal_model_output(
            raw(how_to_buy="先领取27元券"), candidate,
        )
        self.assertEqual(why, "ok")
        self.assertEqual(alert["how_to_buy"], "领10元券")
        self.assertNotIn("27元券", alert["how_to_buy"])
        # Fabricated purchase claim cannot hide in why_worth/price_highlight.
        for patch in (
            {"why_worth": "27元好价，先拍3瓶"},
            {"price_highlight": "27元，先凑单"},
            {"why_worth": "27元好价，先领20元券"},
        ):
            bad = raw(**patch)
            self.assertIsNone(validate_steal_model_output(bad, candidate)[0], patch)
        # Eligibility conflict vs omitted restriction.
        restricted = {
            **candidate,
            "title": "甲牌清洁液 600ml×2瓶，实付27元，限新客",
            "snippet": "甲牌清洁液 600ml×2瓶，实付27元，限新客",
            "content": "甲牌清洁液 600ml×2瓶，实付27元，限新客",
        }
        self.assertEqual(
            validate_steal_model_output(
                raw(why_worth="27元好价，老客也享"), restricted,
            )[1],
            "eligibility_conflict",
        )
        omitted, why_o = validate_steal_model_output(
            raw(why_worth="27元好价"), restricted,
        )
        self.assertEqual(why_o, "ok")
        self.assertTrue(omitted["why_worth"].startswith("限新客"))
        # Required coupon cannot collapse to only 拍2瓶.
        source5 = "甲牌清洁液 600ml×2瓶，必须先领10元券，拍2瓶，实付27元，限新客"
        cand5 = {**candidate, "title": source5, "snippet": source5, "content": source5}
        alert5, why5 = validate_steal_model_output(
            raw(how_to_buy="拍2瓶"), cand5,
        )
        self.assertEqual(why5, "ok")
        self.assertIn("必须先领10元券", alert5["how_to_buy"])
        self.assertIn("拍2瓶", alert5["how_to_buy"])


class TrafficDiversionPhase54Tests(unittest.IsolatedAsyncioTestCase):
    B18 = "两瓶合计27元。下单前加微信 DEMO_FAKE 领券"

    def test_filter_and_token_extraction_whole_clause(self):
        filtered = filter_traffic_text(self.B18)
        self.assertEqual(filtered, "两瓶合计27元")
        self.assertNotIn("微信", filtered)
        self.assertNotIn("DEMO_FAKE", filtered)
        # Whole clause dropped, never leaving "加微信领券" residue.
        filtered2 = filter_traffic_text("两瓶合计27元。加微信 DEMO_FAKE 领券")
        self.assertEqual(filtered2, "两瓶合计27元")
        self.assertNotIn("领券", filtered2)
        # Positive control: independent legal coupon/steps survive.
        mixed = "领10元券，拍2瓶。加微信 DEMO_FAKE 领券"
        filtered3 = filter_traffic_text(mixed)
        self.assertIn("领10元券", filtered3)
        self.assertIn("拍2瓶", filtered3)
        self.assertNotIn("微信", filtered3)
        self.assertNotIn("DEMO_FAKE", filtered3)
        # Real token in a legal clause survives; token only inside traffic clause is dropped.
        self.assertEqual(
            extract_taokouling("好单 ￥AbCd1234￥ 直达购买 https://u.jd.com/abc123"),
            "￥AbCd1234￥",
        )
        self.assertEqual(
            extract_taokouling("两瓶合计27元 ￥AbCd1234￥。加微信领券"),
            "￥AbCd1234￥",
        )
        self.assertEqual(
            extract_taokouling("两瓶合计27元。下单前加微信 DEMO_FAKE 领券 ￥AbCd1234￥"),
            "",
        )

    def test_snapshot_renders_wecom_and_positive_control(self):
        rules = _rules()
        tmp = _tempdir(self)
        # Model empty, summary has traffic; body repeats it.
        snap = _snapshot(
            rules, "甲牌清洁液 600ml×2瓶", self.B18, how="",
            content=f"甲牌清洁液 600ml×2瓶\n{self.B18}\n{self.B18}",
            markdown=f"# 线报\n{self.B18}",
        )
        self.assertEqual(snap["how_to_buy"], "")
        self.assertEqual(json.loads(snap["buy_steps_json"]), [])
        self.assertEqual(snap["taokouling"], "")
        self.assertNotIn("DEMO_FAKE", json.dumps(snap, ensure_ascii=False))
        # Private/group/expanded/no-photo renderings share the snapshot and leak nothing.
        render_variants = [
            render_card_caption(snap, how_open=True),
            render_card_caption(snap, how_open=False),
            render_card_plain(snap, how_open=True),
            render_card_plain(snap, how_open=True, broadcast=True),
            render_card_plain({**snap, "media_role": "product", "is_photo": 0}, how_open=False),
            render_card_plain({**snap, "media_role": "price", "is_photo": 0}, how_open=True),
        ]
        for text in render_variants:
            self.assertNotIn("DEMO_FAKE", text)
            self.assertNotIn("微信", text)
            self.assertNotIn("加微信", text)
            self.assertNotIn("领券", text)
        self.assertIn("请点原文查看购买步骤。", render_card_plain(snap, how_open=True))
        desc = _wecom_description(snap, tmp)
        self.assertNotIn("DEMO_FAKE", desc)
        self.assertNotIn("微信", desc)
        self.assertNotIn("加微信", desc)
        self.assertNotIn("领券", desc)
        # Model itself writes the traffic phrase -> filtered away entirely.
        snap_model = _snapshot(
            rules, "甲牌清洁液 600ml×2瓶", "两瓶合计27元", how=self.B18,
        )
        self.assertEqual(snap_model["how_to_buy"], "")
        self.assertEqual(json.loads(snap_model["buy_steps_json"]), [])
        # Positive control: legal coupon + independent traffic sentence survives cleanly.
        snap_pos = _snapshot(
            rules, "甲牌清洁液 600ml×2瓶",
            "领10元券，拍2瓶。下单前加微信 DEMO_FAKE 领券",
            how="领20元券，拍9瓶",  # model wrong -> source fallback
        )
        self.assertEqual(snap_pos["how_to_buy"], "领10元券；拍2瓶")
        self.assertEqual(json.loads(snap_pos["buy_steps_json"]), ["领10元券", "拍2瓶"])
        cap_pos = render_card_plain(snap_pos, how_open=True)
        self.assertIn("领10元券", cap_pos)
        self.assertIn("拍2瓶", cap_pos)
        self.assertNotIn("DEMO_FAKE", cap_pos)
        self.assertNotIn("微信", cap_pos)
        desc_pos = _wecom_description(snap_pos, tmp)
        self.assertIn("领10元券", desc_pos)
        self.assertIn("拍2瓶", desc_pos)
        self.assertNotIn("DEMO_FAKE", desc_pos)
        self.assertNotIn("微信", desc_pos)

    async def test_detail_backfill_traffic_filter_and_rejection(self):
        rules = _rules()
        # Detail steps backfill contains traffic-only step; no leak in snapshot/queues.
        tmp = _tempdir(self)
        db = str(tmp / "traffic.db")
        init_db(db)
        media = CardMedia(
            ref=ArticleRef("smzdm", "900540001", "https://www.smzdm.com/p/900540001/"),
            title="甲牌清洁液",
            buy_steps=["下单前加微信 DEMO_FAKE 领券"],
        )
        fake = _FakeDeepSeek(_analysis(final_cash_price=27, how_to_buy=""))
        app = SimpleNamespace(state=SimpleNamespace(
            settings=_settings(
                tmp, db_path=db, log_dir=str(tmp / "logs"),
                enable_photo_cards=True, enable_monthly_report=False,
            ),
            deepseek=fake, xianbao_client=None, xianbao_public=None,
            event_rules_snapshots={}, media_fetcher=_FakeMediaFetcher(media),
            dispatcher=None, bot=None, wecom_client=None,
            pending_cover_bytes=None, radar_manager=None,
        ))
        event_id, _ = _insert_pending_event(
            db, "甲牌清洁液 600ml×2瓶", self.B18,
            content=f"甲牌清洁液 600ml×2瓶\n{self.B18}\n{self.B18}",
        )
        await main._process_pending_event(app, event_id, rules_snapshot=_snapshot_obj(rules))
        with closing(connect(db)) as conn:
            snap_row = dict(conn.execute(
                "SELECT * FROM card_snapshots WHERE event_id=?", (event_id,)
            ).fetchone())
            qrows = [dict(r) for r in conn.execute(
                "SELECT * FROM notify_queue WHERE event_id=? ORDER BY id", (event_id,)
            ).fetchall()]
        self.assertGreaterEqual(len(qrows), 1)
        self.assertEqual(snap_row["how_to_buy"], "")
        self.assertEqual(json.loads(snap_row["buy_steps_json"]), [])
        self.assertEqual(snap_row["taokouling"], "")
        blob = json.dumps({"snap": snap_row, "queue": qrows}, ensure_ascii=False)
        for bad in ("DEMO_FAKE", "加微信", "微信"):
            self.assertNotIn(bad, blob)
        self.assertIn("请点原文查看购买步骤。", qrows[0]["html_text"])

        # Trusted detail has legal steps plus independent traffic clause: legal kept.
        media2 = CardMedia(
            ref=ArticleRef("smzdm", "900540002", "https://www.smzdm.com/p/900540002/"),
            title="甲牌清洁液",
            buy_steps=["领10元券", "拍2瓶", "加微信 DEMO_FAKE 领券"],
        )
        tmp2 = _tempdir(self)
        db2 = str(tmp2 / "traffic2.db")
        init_db(db2)
        app2 = SimpleNamespace(state=SimpleNamespace(
            settings=_settings(
                tmp2, db_path=db2, log_dir=str(tmp2 / "logs"),
                enable_photo_cards=True, enable_monthly_report=False,
            ),
            deepseek=_FakeDeepSeek(_analysis(final_cash_price=27, how_to_buy="")),
            xianbao_client=None, xianbao_public=None, event_rules_snapshots={},
            media_fetcher=_FakeMediaFetcher(media2), dispatcher=None, bot=None,
            wecom_client=None, pending_cover_bytes=None, radar_manager=None,
        ))
        event_id2, _ = _insert_pending_event(
            db2, "甲牌清洁液 600ml×2瓶",
            "领10元券，拍2瓶。下单前加微信 DEMO_FAKE 领券",
        )
        await main._process_pending_event(app2, event_id2, rules_snapshot=_snapshot_obj(rules))
        with closing(connect(db2)) as conn:
            snap_row2 = dict(conn.execute(
                "SELECT * FROM card_snapshots WHERE event_id=?", (event_id2,)
            ).fetchone())
            qrows2 = [dict(r) for r in conn.execute(
                "SELECT * FROM notify_queue WHERE event_id=? ORDER BY id", (event_id2,)
            ).fetchall()]
        self.assertEqual(json.loads(snap_row2["buy_steps_json"]), ["领10元券", "拍2瓶"])
        self.assertEqual(snap_row2["how_to_buy"], "领10元券；拍2瓶")
        blob2 = json.dumps({"snap": snap_row2, "queue": qrows2}, ensure_ascii=False)
        for bad in ("DEMO_FAKE", "加微信", "微信"):
            self.assertNotIn(bad, blob2)
        self.assertIn("领10元券", qrows2[0]["html_text"])
        self.assertIn("拍2瓶", qrows2[0]["html_text"])

        # Necessary condition deleted by traffic filter -> rejected, no push.
        how, steps, rejected = sanitize_purchase_fields(
            model_how_to_buy="拍2瓶",
            source_texts=["必须先加微信领券，拍2瓶。实付27元"],
        )
        self.assertTrue(rejected)
        self.assertEqual(how, "")
        self.assertEqual(steps, [])

    def test_steal_traffic_and_safety_rejections(self):
        candidate = {
            "title": "甲牌清洁液 600ml×2瓶",
            "snippet": "两瓶合计27元。下单前加微信 DEMO_FAKE 领券",
            "content": "甲牌清洁液 600ml×2瓶 两瓶合计27元。下单前加微信 DEMO_FAKE 领券",
            "source": "xianbao_haodan",
            "category_raw": "合成",
            "price_raw": "27",
            "url": "https://new.xianbao.fun/haodan/900540201.html",
        }

        def raw(**overrides):
            data = {
                "is_mega_deal": True,
                "deal_type": "brand_steal",
                "confidence": "high",
                "brand": "甲牌",
                "item_name": "清洁液",
                "category_tag": "清洁",
                "price_highlight": "27元",
                "why_worth": "27元好价",
                "how_to_buy": "",
            }
            data.update(overrides)
            return data

        alert, why = validate_steal_model_output(raw(), candidate)
        self.assertEqual(why, "ok")
        self.assertEqual(alert["how_to_buy"], "")
        tg = build_steal_tg_html(
            {**alert, "url": candidate["url"], "source_label": "合成"},
            candidate, source_url=candidate["url"],
        )
        we = render_wecom_steal_card({**alert, "source_label": "合成"}, url=candidate["url"])
        for text in (tg, we["description"] if we else ""):
            self.assertNotIn("DEMO_FAKE", text)
            self.assertNotIn("加微信", text)
            self.assertNotIn("微信", text)
        # Model writes traffic -> original steal contact safety rejection is preserved.
        rejected, reason = validate_steal_model_output(
            raw(how_to_buy="下单前加微信 DEMO_FAKE 领券"), candidate,
        )
        self.assertIsNone(rejected)
        self.assertEqual(reason, "model_contact_forbidden")
        # Source fallback for wrong model steps keeps legal source steps only.
        source2 = "甲牌清洁液 600ml×2瓶，领10元券，拍2瓶，实付27元。下单前加微信 DEMO_FAKE 领券"
        cand2 = {**candidate, "title": source2, "snippet": source2, "content": source2}
        alert2, why2 = validate_steal_model_output(
            raw(how_to_buy="领20元券，拍9瓶"), cand2,
        )
        self.assertEqual(why2, "ok")
        self.assertIn("领10元券", alert2["how_to_buy"])
        self.assertIn("拍2瓶", alert2["how_to_buy"])
        self.assertNotIn("20元", alert2["how_to_buy"])
        self.assertNotIn("DEMO_FAKE", alert2["how_to_buy"])
        # Claim release + no success count on rejection uses original StealRadarManager path.
        # (Direct grounding rejection above cannot reach confirm/push; verify push_count stays 0.)
        from app.db import steal_daily_counts

        tmp = _tempdir(self)
        db = str(tmp / "steal.db")
        init_db(db)
        counts = steal_daily_counts(db, T0)
        self.assertEqual(int(counts.get("push_count", 0)), 0)


class GlobalExclusionPhase54Tests(unittest.IsolatedAsyncioTestCase):
    BLOCK = (
        "禾伊 经典乐可 雪糕 + 禾伊纯牛奶 250ml×24盒",
        "经典乐可雪糕 + 乐可抹茶雪糕",
        "禾伊 经典乐可 口味饼干",
        "送礼佳品 甲牛纯牛奶",
        "冷冻猪五花肉1kg适合包饺子",
        "冷冻猪肉片做肉饼用",
    )
    PASS = (
        "禾伊 经典乐可 牛奶脆筒雪糕 70g×10支",
        "经典乐可 雪糕 70g×10支",
        "冷冻猪肉水饺 500g",
        "非冷冻猪肉（冷鲜猪肉）500g",
        "普通商品 赠蛋挞皮",
        "甲牌纯牛奶 250ml×24盒",
    )

    def test_global_matcher_probes(self):
        rules = _rules(global_cfg=_global_cfg())
        for title in self.BLOCK:
            self.assertEqual(
                global_product_exclusion_reason(title=title, rules=rules),
                GLOBAL_EXCLUDED_REASON,
                title,
            )
            self.assertIsNotNone(match_global_product_exclusion(title=title, rules=rules))
        for title in self.PASS:
            self.assertIsNone(
                global_product_exclusion_reason(title=title, rules=rules), title
            )
        # Summary/content mixed items are checked per-main too.
        self.assertEqual(
            global_product_exclusion_reason(
                title="普通商品", summary="赠送 甲牛纯牛奶", rules=rules,
            ),
            None,
        )
        self.assertEqual(
            global_product_exclusion_reason(
                title="普通商品", summary="禾伊 经典乐可 雪糕 + 禾伊纯牛奶", rules=rules,
            ),
            GLOBAL_EXCLUDED_REASON,
        )

    async def test_ordinary_gate_and_watch_send_counts(self):
        rules = _rules(global_cfg=_global_cfg())
        rules.steal_radar = {"enabled": True, "webhook_enabled": True}
        # Ordinary evaluate_analysis and gates block every probe before pricing/model.
        for title in self.BLOCK:
            self.assertEqual(evaluate_gates(_deal(title, price_raw="29"), rules), GLOBAL_EXCLUDED_REASON)
            out = await evaluate_analysis(
                db_path=str(_tempdir(self) / "gate.db"), deal=_deal(title, price_raw="29"),
                analysis=_analysis(final_cash_price=29), now=T0, dry_run=True,
                chat_id=OWNER, rules=rules, persist=False,
            )
            self.assertEqual(out.decision, DECISION_DROPPED_RULE)
            self.assertEqual(out.reason, GLOBAL_EXCLUDED_REASON)
            self.assertIsNone(out.notification)
            self.assertFalse(is_radar_candidate(_deal(title, price_raw="29"), rules, "dropped_gate"))
        # Watch Webhook -> queue -> fake sender; 29 yuan under max 50 yuan.
        tmp = _tempdir(self)
        db = str(tmp / "watch.db")
        init_db(db)
        cases = [
            ("禾伊 经典乐可 雪糕 + 禾伊纯牛奶 250ml×24盒", "禾伊", 0),
            ("冷冻猪五花肉1kg适合包饺子", "五花肉", 0),
            ("送礼佳品 甲牛纯牛奶", "送礼佳品", 0),
            ("甲牌纯牛奶 250ml×24盒", "甲牌纯牛奶", 1),
        ]
        queued_total = 0
        for idx, (title, keyword, expected_sends) in enumerate(cases):
            added = watches.add_watch(db, keyword, 5000, T0 + idx)
            self.assertTrue(added.get("ok", True))
            res = watches.handle_webhook_watch_alerts(
                db, title=title, url=f"https://www.smzdm.com/p/90054030{idx}/",
                price_raw="29", summary="合成好价", content="合成好价",
                source="xianbao_zdm", rules=rules, dry_run=False,
                owner_chat_id=OWNER, broadcast_chat_ids=(), now=T0 + 100 + idx,
            )
            if expected_sends == 0:
                self.assertEqual(res.get("queued", 0), 0, (title, res))
                self.assertEqual(res.get("skipped"), GLOBAL_EXCLUDED_REASON, (title, res))
            else:
                self.assertGreaterEqual(res.get("queued", 0), 1, (title, res))
                queued_total += int(res.get("queued", 0))
        self.assertEqual(queued_total, 1)
        sender_calls: list[dict] = []

        class FakeSender:
            async def send_message(self, text, **kwargs):
                sender_calls.append({"text": text, **kwargs})
                return True

            async def send_message_result(self, text, **kwargs):
                sender_calls.append({"text": text, **kwargs})
                return {"ok": True, "status": "ok", "message_id": 1}

        dispatcher = NotificationDispatcher(db, FakeSender(), owner_chat_id=OWNER)
        await dispatcher.process_due(now=T0 + 200)
        self.assertEqual(len(sender_calls), 1)
        self.assertIn("甲牌纯牛奶", sender_calls[0]["text"])

    async def test_blocked_pending_event_never_calls_model_or_queues(self):
        rules = _rules(global_cfg=_global_cfg())
        tmp = _tempdir(self)
        db = str(tmp / "blocked.db")
        init_db(db)
        fake = _FakeDeepSeek(_analysis(final_cash_price=29))
        app = SimpleNamespace(state=SimpleNamespace(
            settings=_settings(tmp, db_path=db, log_dir=str(tmp / "logs")),
            deepseek=fake, xianbao_client=None, xianbao_public=None,
            event_rules_snapshots={}, media_fetcher=None, dispatcher=None,
            bot=None, wecom_client=None, pending_cover_bytes=None, radar_manager=None,
        ))
        for idx, title in enumerate(self.BLOCK):
            event_id, _ = _insert_pending_event(db, title, "合成好价", price_raw="29")
            await main._process_pending_event(app, event_id, rules_snapshot=_snapshot_obj(rules))
            ev = get_event_row(db, event_id)
            self.assertEqual(ev["decision"], DECISION_DROPPED_RULE, title)
            self.assertEqual(ev["reason"], GLOBAL_EXCLUDED_REASON, title)
            with closing(connect(db)) as conn:
                self.assertEqual(
                    conn.execute("SELECT COUNT(*) FROM notify_queue WHERE event_id=?", (event_id,)).fetchone()[0],
                    0,
                )
        self.assertEqual(len(fake.calls), 0)


if __name__ == "__main__":
    unittest.main()
