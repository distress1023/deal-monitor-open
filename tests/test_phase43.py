"""v1.1.12 regression tests: config-driven category disabling, strict brand whitelist,
paper sub-buckets, flour exemption, verified head brands, parse-cache gates and reminders.

All brands/rules here are synthetic test fixtures; NAS production whitelist lives only
in the NAS config/rules.yaml (never in the open-source repository).
"""
from __future__ import annotations

import shutil
import tempfile
import unittest
from contextlib import closing
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

from app import main
from app.adapters.xianbao import parse_xianbao_payload
from app.benchmark import (
    BenchmarkSnapshot,
    classify_alert,
    is_verified_head_brand,
    verified_brand_tier,
)
from app.calculator import compute_price
from app.config import DEFAULT_RULES_EXAMPLE, RuleSet, Settings, load_rules
from app.db import (
    DECISION_ANALYZED,
    DECISION_DROPPED_GATE,
    DECISION_DROPPED_NON_TARGET,
    DECISION_PENDING,
    connect,
    ingest_webhook_deal,
    init_db,
    insert_event,
)
from app.llm_parser import LLMAnalysis
from app.models import RawDeal
from app.pipeline import evaluate_analysis
from app.prefilter import (
    any_brand_token_matches,
    brand_token_matches,
    build_fingerprint_key,
    evaluate,
    evaluate_gates,
    expand_allowed_brand_tokens,
)
from app.reports import build_monthly_report
from app.watches import add_watch, get_watch

T0 = 1_800_000_000
OWNER = 42
RULES_EXAMPLE = DEFAULT_RULES_EXAMPLE


def _tempdir(testcase: unittest.TestCase) -> Path:
    path = Path(tempfile.mkdtemp(prefix="deal-monitor-p43-"))
    testcase.addCleanup(lambda: shutil.rmtree(path, True))
    return path


def _deal(**overrides) -> RawDeal:
    data = {
        "source": "xianbao_haodan",
        "title": "示例牌 东北大米 5kg 29.9元",
        "summary": "下单1件实付29.9元",
        "price_raw": "29.9",
        "url": "https://www.smzdm.com/p/900000431/",
    }
    data.update(overrides)
    return RawDeal(**data)


def _analysis_data(**overrides):
    data = {
        "is_target_deal": True,
        "category": "米-常规东北米",
        "brand": "十月稻田",
        "series_or_product": "东北大米",
        "brand_tier": "head",
        "platform": "京东",
        "price_scope": "order_total",
        "price_already_after_rebate": False,
        "final_cash_price": 29.9,
        "rebate_scope": "none",
        "rebate_cash_value": 0,
        "rebate_points_text": None,
        "rebate_desc": "",
        "unit_spec_value": 5,
        "unit_spec_unit": "kg",
        "packs_per_item": 1,
        "buy_quantity": 1,
        "tissue_layers": None,
        "tissue_size": None,
        "is_genuine_import": False,
        "import_origin_evidence": None,
        "evidence_quotes": ["29.9元"],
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


def _stage1_rules() -> RuleSet:
    """Compact synthetic fixture mirroring v1.1.12 production mechanics."""
    return RuleSet(
        gate_blocklist=["面包机", "面包糠", "面包", "吐司"],
        paper_keywords=[
            "抽纸", "卷纸", "湿厕纸", "棉柔巾", "洗脸巾", "云柔巾", "乳霜纸", "厨房纸",
        ],
        paper_allowed_brands=["维达", "洁柔", "清风", "心相印", "得宝", "Tempo", "舒洁", "妮飘"],
        kitchen_paper_allowed_brands=[
            "维达", "洁柔", "清风", "心相印", "得宝", "Tempo", "德佑", "全棉时代",
            "斑布", "可心柔", "泉林本色", "泉林", "舒洁", "妮飘", "洁云", "幸福阳光",
        ],
        category_allowed_brands={
            "油-压榨花生油": ["鲁花", "胡姬花"],
            "油-玉米葵花籽油": ["多力", "长寿花", "西王", "福临门", "鲁花", "道道全"],
            "面粉-家用面粉": [
                "五得利", "新良", "金像", "日清制粉", "日本制粉", "鸟越制粉", "江别制粉",
                "维荣", "莫比", "巴黎大磨坊", "安东磨坊", "马克发", "艾利客", "雪兔", "皇冠",
            ],
            "纸品-抽纸常规3层": ["维达", "洁柔", "清风", "心相印", "得宝", "舒洁", "妮飘"],
            "纸品-湿厕纸": ["维达", "洁柔", "清风", "心相印", "得宝", "舒洁", "妮飘"],
            "纸品-棉柔巾洗脸巾": ["维达", "洁柔", "清风", "心相印", "得宝", "舒洁", "妮飘"],
            "纸品-抽纸加厚4层乳霜": ["维达", "洁柔", "清风", "心相印", "得宝", "舒洁", "妮飘"],
            "纸品-厨房用纸": [
                "维达", "洁柔", "清风", "心相印", "得宝", "德佑", "全棉时代", "斑布",
                "可心柔", "泉林本色", "舒洁", "妮飘", "洁云", "幸福阳光",
            ],
            "乳品-常规纯牛奶": ["德亚", "纽仕兰", "安佳", "德运", "a2", "艾美", "爱氏晨曦"],
            "进口-洗衣液": ["Persil", "花王", "狮王", "Frosch", "兰诺", "The Laundress", "当妮"],
            "调味-零添加特级酱油": ["千禾", "海天", "欣和", "六月鲜", "李锦记", "厨邦"],
            "调味-陈醋香醋": ["恒顺", "水塔"],
        },
        brand_aliases={
            "金龙鱼": ["金龙鱼", "胡姬花", "欧丽薇兰"],
            "胡姬花": ["胡姬花"],
            "得宝": ["得宝", "Tempo"],
            "泰森": ["泰森", "Tyson"],
            "德亚": ["德亚", "Weidendorf"],
            "a2": ["a2"],
            "艾美": ["艾美", "Emmi"],
            "舒洁": ["舒洁", "Kleenex"],
            "妮飘": ["妮飘", "Nepia"],
            "全棉时代": ["全棉时代", "Purcotton"],
            "Persil": ["Persil", "宝莹"],
            "花王": ["花王", "Attack", "Kao", "洁霸"],
            "金像": ["金像", "金像牌"],
            "日清制粉": ["日清制粉", "日清", "Nisshin", "山茶花", "紫罗兰"],
            "日本制粉": ["日本制粉", "NIPPN", "凯瑟琳"],
            "鸟越制粉": ["鸟越制粉", "鸟越", "Torigoe"],
            "巴黎大磨坊": ["巴黎大磨坊", "GMP", "Grands Moulins de Paris"],
            "马克发": ["马克发", "MAKFA"],
            "欣和": ["欣和", "六月鲜"],
            "六月鲜": ["六月鲜"],
        },
        wash_keywords=["洗衣液", "洗衣凝珠", "牙膏"],
        wash_domestic_brands=["奥妙", "蓝月亮", "立白", "冷酸灵", "云南白药"],
        wash_import_brands=[
            "Persil", "宝莹", "花王", "Attack", "狮王", "Elmex", "艾美适", "Marvis",
            "Regenerate", "Ora2", "Red Seal", "Frosch", "兰诺", "The Laundress", "当妮",
            "小林制药", "舒酸定", "Curaprox", "Boka",
        ],
        wash_import_clues=["原装进口", "进口"],
        dairy_import_brands=["德亚", "Weidendorf", "a2", "Emmi", "安佳", "Anchor"],
        strict_brand_whitelist=True,
    )


def _stage2_rules() -> RuleSet:
    return RuleSet(
        category_allowed_brands={
            "油-压榨花生油": ["鲁花", "胡姬花"],
            "油-玉米葵花籽油": ["多力", "长寿花", "西王", "福临门", "鲁花", "道道全"],
            "面粉-家用面粉": ["日清制粉", "金像", "新良", "鸟越制粉", "巴黎大磨坊", "马克发"],
            "纸品-抽纸常规3层": ["维达", "洁柔", "清风", "心相印", "得宝", "舒洁", "妮飘"],
            "乳品-常规纯牛奶": ["德亚", "a2", "艾美", "安佳"],
            "进口-洗衣液": ["Persil", "花王"],
        },
        brand_aliases={
            "金龙鱼": ["金龙鱼", "胡姬花", "欧丽薇兰"],
            "胡姬花": ["胡姬花"],
            "日清制粉": ["日清制粉", "日清", "Nisshin", "山茶花", "紫罗兰"],
            "得宝": ["得宝", "Tempo"],
            "德亚": ["德亚", "Weidendorf"],
            "艾美": ["艾美", "Emmi"],
            "Persil": ["Persil", "宝莹"],
            "a2": ["a2"],
        },
    )


class RulesAndBrandHelperTests(unittest.TestCase):
    def test_rules_example_new_fields_default_off_and_38_categories(self):
        rules = load_rules(RULES_EXAMPLE)
        self.assertEqual(len(rules.controlled_categories), 38)
        self.assertEqual(rules.disabled_categories, [])
        self.assertEqual(rules.category_allowed_brands, {})
        self.assertEqual(rules.category_blocked_terms, {})
        self.assertEqual(rules.kitchen_paper_allowed_brands, [])
        self.assertFalse(rules.strict_brand_whitelist)
        self.assertFalse(rules.dairy_import_only)
        self.assertEqual(RuleSet().strict_brand_whitelist, False)

    def test_rules_parse_new_fields_and_bool_variants(self):
        parsed = RuleSet.from_dict({
            "disabled_categories": ["油-大豆菜籽油", "", "油-大豆菜籽油"],
            "category_allowed_brands": {"米-常规东北米": ["十月稻田", "北大荒"]},
            "category_blocked_terms": {"调味-陈醋香醋": ["陈醋"]},
            "kitchen_paper_allowed_brands": ["德佑", "全棉时代"],
            "strict_brand_whitelist": "yes",
        })
        self.assertEqual(parsed.disabled_categories, ["油-大豆菜籽油"])
        self.assertEqual(parsed.category_allowed_brands["米-常规东北米"], ["十月稻田", "北大荒"])
        self.assertEqual(parsed.category_blocked_terms, {"调味-陈醋香醋": ["陈醋"]})
        self.assertEqual(parsed.kitchen_paper_allowed_brands, ["德佑", "全棉时代"])
        self.assertTrue(parsed.strict_brand_whitelist)
        for raw, expected in ((True, True), ("true", True), ("1", True), ("on", True),
                              (False, False), ("false", False), ("", False), (None, False)):
            self.assertEqual(
                RuleSet.from_dict({"strict_brand_whitelist": raw}).strict_brand_whitelist,
                expected,
                repr(raw),
            )

    def test_expand_allowed_brand_tokens_positive_only_and_case_insensitive(self):
        aliases = {
            "金龙鱼": ["金龙鱼", "胡姬花", "欧丽薇兰"],
            "胡姬花": ["胡姬花"],
            "Persil": ["Persil", "宝莹"],
        }
        self.assertEqual(expand_allowed_brand_tokens(["胡姬花"], aliases), ("胡姬花",))
        tokens = expand_allowed_brand_tokens(["persil", "Persil"], aliases)
        self.assertEqual(tokens, ("persil", "宝莹"))
        self.assertNotIn("金龙鱼", expand_allowed_brand_tokens(["胡姬花"], aliases))

    def test_brand_token_matching_composites_boundaries_and_whitespace(self):
        cases = [
            ("得宝", "Tempo得宝", True),
            ("Tempo", "得宝Tempo", True),
            ("Tempo", "Tempo 得宝 抽纸", True),
            ("泰森", "泰森Tyson 鸡翅", True),
            ("Tyson", "泰森Tyson 鸡翅", True),
            ("巴黎大磨坊", "巴黎大磨坊GMP 面粉", True),
            ("GMP", "巴黎大磨坊GMP 面粉", True),
            ("德亚", "德亚Weidendorf 纯牛奶", True),
            ("Weidendorf", "德亚Weidendorf 纯牛奶", True),
            ("艾美", "艾美Emmi 酸奶", True),
            ("a2", "澳洲a2纯牛奶", True),
            ("a2", "澳洲A2纯牛奶", True),
            ("Red Seal", "新西兰Red Seal红印", True),
            ("Red Seal", "新西兰Red  Seal红印", True),
            ("红印", "新西兰Red Seal红印", True),
            ("a2", "a200 纯牛奶", False),
            ("a2", "ga2 纯牛奶", False),
            ("Tempo", "contemporary 抽纸", False),
            ("Tempo", "Ｔｅｍｐｏ抽纸", True),  # NFKC full-width
        ]
        for token, text, expected in cases:
            self.assertEqual(brand_token_matches(token, text), expected, (token, text))
        tokens = ("得宝", "Tempo")
        self.assertTrue(any_brand_token_matches(tokens, "Tempo得宝抽纸"))
        self.assertFalse(any_brand_token_matches(tokens, "contemporary抽纸"))
        self.assertFalse(any_brand_token_matches((), "Tempo得宝"))
        self.assertFalse(brand_token_matches("", "Tempo得宝"))


class Stage1GateTests(unittest.TestCase):
    def test_bread_toast_flour_exemption_and_bakery_stays_blocked(self):
        rules = _stage1_rules()
        passed = [
            "金像高筋面包粉 2.5kg 19.9元",
            "新良日式吐司专用粉 1kg 9.9元",
            "鸟越法粉T55 1kg 19.9元",
            "巴黎大磨坊T55面包粉 1kg 25.9元",
            "金像T65吐司专用粉 1kg 15.9元",
        ]
        for title in passed:
            gate = evaluate_gates(
                _deal(title=title, summary="", price_raw="9.9"), rules
            )
            self.assertIsNone(gate, title)
        blocked = [
            ("桃李切片面包 400g 9.9元", "blocklist:面包"),
            ("盼盼吐司 400g 9.9元", "blocklist:吐司"),
            ("桃李全麦吐司 400g 9.9元", "blocklist:吐司"),
            ("面包机 9.9元", "blocklist:"),
            ("面包糠 200g 9.9元", "blocklist:"),
        ]
        for title, prefix in blocked:
            gate = evaluate_gates(
                _deal(title=title, summary="", price_raw="9.9"), rules
            )
            self.assertIsNotNone(gate, title)
            self.assertTrue(str(gate).startswith(prefix), (title, gate))

    def test_paper_sub_buckets_kitchen_wet_wipes_and_unknown_kitchen_paper(self):
        rules = _stage1_rules()
        allowed = [
            "德佑厨房用纸 4卷 9.9元",
            "全棉时代厨房纸 4卷 9.9元",
            "维达湿厕纸 80抽 9.9元",
            "维达棉柔巾 80抽 9.9元",
            "清风厨房纸巾 4卷 9.9元",
        ]
        for title in allowed:
            self.assertIsNone(
                evaluate_gates(_deal(title=title, summary="", price_raw="9.9"), rules), title
            )
        blocked = [
            ("德佑湿厕纸 80抽 9.9元", "paper_untrusted_brand:"),
            ("全棉时代洗脸巾 80抽 9.9元", "paper_untrusted_brand:"),
            ("某某厨房用纸 1提 9.9元", "paper_untrusted_brand:厨房用纸"),
            ("德佑抽纸 100抽 9.9元", "paper_untrusted_brand:"),
        ]
        for title, prefix in blocked:
            gate = evaluate_gates(
                _deal(title=title, summary="", price_raw="9.9"), rules
            )
            self.assertIsNotNone(gate, title)
            self.assertTrue(str(gate).startswith(prefix), (title, gate))

    def test_strict_brand_whitelist_stage1_composites_url_strip_and_watch_direct(self):
        rules = _stage1_rules()
        allowed = [
            "Tempo得宝 抽纸 4层80抽×18包 69.9元",
            "澳洲a2纯牛奶 250ml×24盒 39.9元",
            "宝莹 洗衣液 1L 29.9元",
            "德亚Weidendorf 纯牛奶 250ml×24盒 39.9元",
            "日清制粉 面包用粉 1kg 19.9元",
            "鲁花 胡姬花 花生油 5L 99元",
            "https://u.jd.com/a2demo 澳洲a2纯牛奶 250ml×24盒 39.9元",
        ]
        for title in allowed:
            self.assertIsNone(
                evaluate_gates(_deal(title=title, summary="", price_raw="39.9"), rules), title
            )
        blocked = [
            "某杂牌 抽纸 100抽 9.9元",
            "今日好物 超值推荐 9.9元",
            "金龙鱼 大豆油 5L 49.9元",
            "某牌 纯牛奶 250ml×24盒 39.9元",
        ]
        for title in blocked:
            gate = evaluate_gates(
                _deal(title=title, summary="", price_raw="9.9"), rules
            )
            self.assertIn(gate, {"brand_not_in_whitelist", "paper_untrusted_brand:抽纸"}, title)
        # URL / bare shortlink containing a2 must not satisfy the whitelist.
        for summary in (
            "链接 https://u.jd.com/a2demo 速抢",
            "链接 u.jd.com/a2demo 速抢",
        ):
            gate = evaluate_gates(
                _deal(title="今日好物 超值推荐", summary=summary, price_raw="9.9"), rules
            )
            self.assertEqual(gate, "brand_not_in_whitelist", summary)
        # Default off and empty whitelist (example rules) keep old behavior.
        disabled_rules = RuleSet(strict_brand_whitelist=False)
        self.assertIsNone(evaluate_gates(
            _deal(title="今日好物 超值推荐", summary="", price_raw="9.9"), disabled_rules
        ))
        empty_enabled = RuleSet(strict_brand_whitelist=True)
        # v1.1.12: empty valid whitelist must fail closed rather than silently opening strict gate.
        self.assertEqual(evaluate_gates(
            _deal(title="今日好物 超值推荐", summary="", price_raw="9.9"), empty_enabled
        ), "brand_not_in_whitelist")

    def test_stage1_chencu_gate_negation_and_non_target_off_table(self):
        rules = _stage1_rules()
        rules.gate_blocklist = [*rules.gate_blocklist, "陈醋"]
        self.assertEqual(
            evaluate_gates(
                _deal(title="恒顺陈醋 500ml 9.9元", summary="粮油调味/陈醋香醋", price_raw="9.9"), rules
            ),
            "blocklist:陈醋",
        )
        self.assertIsNone(
            evaluate_gates(
                _deal(title="恒顺镇江香醋 500ml 9.9元", summary="粮油调味/陈醋香醋", price_raw="9.9"), rules
            )
        )
        self.assertIsNone(
            evaluate_gates(
                _deal(title="恒顺 非陈醋 500ml 9.9元", summary="粮油调味/陈醋香醋", price_raw="9.9"), rules
            )
        )
        self.assertEqual(
            evaluate_gates(
                _deal(title="恒顺陈醋 500ml 9.9元", summary="粮油调味/陈醋香醋", price_raw="9.9"), rules
            ),
            "blocklist:陈醋",
        )


class Stage2PipelineTests(unittest.IsolatedAsyncioTestCase):
    async def test_disabled_categories_blocked_without_calc_ledger_or_memory(self):
        tmp = _tempdir(self)
        db = str(tmp / "disabled.db")
        init_db(db)
        disabled = [
            "油-大豆菜籽油",
            "油-特级初榨橄榄油",
            "面点-汤圆年糕",
            "烘焙-短保吐司面包",
        ]
        rules = RuleSet(disabled_categories=disabled)
        for category in disabled:
            deal = _deal(title=f"示例牌 {category} 商品 39.9元", summary="实付39.9元")
            analysis = _analysis(category=category, brand="示例牌", series_or_product="示例商品")
            outcome = await evaluate_analysis(
                db_path=db, deal=deal, analysis=analysis, now=T0,
                dry_run=False, chat_id=OWNER, persist=True, rules=rules,
            )
            self.assertEqual(outcome.decision, DECISION_DROPPED_NON_TARGET, category)
            self.assertEqual(outcome.reason, f"category_disabled:{category}")
            self.assertIsNone(outcome.calc)
            self.assertIsNone(outcome.benchmark)
            self.assertIsNone(outcome.notification)
        with closing(connect(db)) as conn:
            for table in (
                "price_history", "product_price_memory", "price_memory_observations",
                "card_snapshots", "notify_queue",
            ):
                self.assertEqual(
                    conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0], 0, table
                )

    async def test_blocked_terms_negation_and_summary_breadcrumb_ignored(self):
        tmp = _tempdir(self)
        db = str(tmp / "blocked.db")
        init_db(db)
        rules = RuleSet(category_blocked_terms={"调味-陈醋香醋": ["陈醋"]})
        base = dict(
            category="调味-陈醋香醋", brand="恒顺", brand_tier="head",
            unit_spec_value=500, unit_spec_unit="ml", final_cash_price=9.9,
            evidence_quotes=["9.9元"], series_or_product="陈醋",
        )
        # 1) affirmative 陈醋 in title -> blocked
        out = await evaluate_analysis(
            db_path=db,
            deal=_deal(title="恒顺陈醋 500ml 9.9元", summary="粮油调味/陈醋香醋", price_raw="9.9"),
            analysis=_analysis(**base), now=T0, dry_run=True, chat_id=None, persist=False,
            rules=rules,
        )
        self.assertEqual(out.decision, DECISION_DROPPED_NON_TARGET)
        self.assertEqual(out.reason, "category_blocked_term:调味-陈醋香醋:陈醋")
        self.assertIsNone(out.calc)
        # 2) 香醋 with summary breadcrumb containing 陈醋香醋 -> allowed (summary not scanned)
        out2 = await evaluate_analysis(
            db_path=db,
            deal=_deal(title="恒顺镇江香醋 500ml 9.9元", summary="粮油调味/陈醋香醋", price_raw="9.9"),
            analysis=_analysis(**{**base, "series_or_product": "镇江香醋"}),
            now=T0, dry_run=True, chat_id=None, persist=False, rules=rules,
        )
        self.assertNotEqual(out2.decision, DECISION_DROPPED_NON_TARGET)
        self.assertNotIn("category_blocked_term", out2.reason)
        self.assertIsNotNone(out2.calc)
        # 3) negated 非陈醋 -> allowed by _is_negated
        out3 = await evaluate_analysis(
            db_path=db,
            deal=_deal(title="非陈醋 500ml 9.9元", summary="粮油调味/陈醋香醋", price_raw="9.9"),
            analysis=_analysis(**{**base, "series_or_product": "非陈醋"}),
            now=T0, dry_run=True, chat_id=None, persist=False, rules=rules,
        )
        self.assertNotEqual(out3.decision, DECISION_DROPPED_NON_TARGET)
        self.assertIsNotNone(out3.calc)
        # 4) series contains affirmative 陈醋 even if title does not -> blocked
        out4 = await evaluate_analysis(
            db_path=db,
            deal=_deal(title="恒顺 500ml 9.9元", summary="粮油调味/陈醋香醋", price_raw="9.9"),
            analysis=_analysis(**base), now=T0, dry_run=True, chat_id=None, persist=False,
            rules=rules,
        )
        self.assertEqual(out4.decision, DECISION_DROPPED_NON_TARGET)
        self.assertEqual(out4.reason, "category_blocked_term:调味-陈醋香醋:陈醋")

    async def test_peanut_oil_whitelist_hujihua_independent_and_corn_oil_allowed(self):
        tmp = _tempdir(self)
        db = str(tmp / "oil.db")
        init_db(db)
        rules = _stage2_rules()
        self.assertEqual(
            expand_allowed_brand_tokens(["胡姬花"], rules.brand_aliases), ("胡姬花",)
        )

        async def run(category, brand, title, product="花生油", price=99.0):
            return await evaluate_analysis(
                db_path=db,
                deal=_deal(title=title, summary="", price_raw=str(price)),
                analysis=_analysis(
                    category=category, brand=brand, series_or_product=product,
                    final_cash_price=price, unit_spec_value=5, unit_spec_unit="l",
                    evidence_quotes=[f"{price}元"],
                ),
                now=T0, dry_run=True, chat_id=None, persist=False, rules=rules,
            )

        ok1 = await run("油-压榨花生油", "鲁花", "鲁花 压榨花生油 5L 99元")
        self.assertNotEqual(ok1.decision, DECISION_DROPPED_NON_TARGET)
        self.assertIsNotNone(ok1.calc)
        ok2 = await run("油-压榨花生油", "胡姬花", "胡姬花 古法花生油 5L 109元", price=109.0)
        self.assertNotEqual(ok2.decision, DECISION_DROPPED_NON_TARGET)
        ok3 = await run(
            "油-压榨花生油", "胡姬花", "金龙鱼胡姬花 花生油 5L 109元", price=109.0
        )
        self.assertNotEqual(ok3.decision, DECISION_DROPPED_NON_TARGET)
        bad = await run("油-压榨花生油", "福临门", "福临门 花生油 5L 79元", price=79.0)
        self.assertEqual(bad.decision, DECISION_DROPPED_NON_TARGET)
        self.assertEqual(bad.reason, "category_brand_not_allowed:油-压榨花生油:福临门")
        bad_jly = await run("油-压榨花生油", "金龙鱼", "金龙鱼 花生油 5L 79元", price=79.0)
        self.assertEqual(bad_jly.decision, DECISION_DROPPED_NON_TARGET)
        self.assertEqual(bad_jly.reason, "category_brand_not_allowed:油-压榨花生油:金龙鱼")
        ok4 = await run(
            "油-玉米葵花籽油", "福临门", "福临门 玉米油 5L 49元", product="玉米油", price=49.0
        )
        self.assertNotEqual(ok4.decision, DECISION_DROPPED_NON_TARGET)
        self.assertIsNotNone(ok4.calc)
        # Unknown brand falls back to title-only whitelist check.
        unknown_ok = await run(
            "油-压榨花生油", "未知", "胡姬花 花生油 5L 109元", price=109.0
        )
        self.assertNotEqual(unknown_ok.decision, DECISION_DROPPED_NON_TARGET)
        unknown_bad = await run(
            "油-压榨花生油", "未知", "某牌 花生油 5L 79元", price=79.0
        )
        self.assertEqual(unknown_bad.decision, DECISION_DROPPED_NON_TARGET)
        self.assertEqual(unknown_bad.reason, "category_brand_not_allowed:油-压榨花生油:未知")

    async def test_composite_brands_abbreviation_and_junk_rejection(self):
        tmp = _tempdir(self)
        db = str(tmp / "brands.db")
        init_db(db)
        rules = _stage2_rules()

        async def run(category, brand, title, product, unit_value, unit_unit, price):
            return await evaluate_analysis(
                db_path=db,
                deal=_deal(title=title, summary="", price_raw=str(price)),
                analysis=_analysis(
                    category=category, brand=brand, series_or_product=product,
                    final_cash_price=price, unit_spec_value=unit_value, unit_spec_unit=unit_unit,
                    evidence_quotes=[f"{price}元"],
                ),
                now=T0, dry_run=True, chat_id=None, persist=False, rules=rules,
            )

        ok_cases = [
            ("纸品-抽纸常规3层", "Tempo得宝", "Tempo得宝 抽纸 4层80抽×18包 69.9元", "抽纸", 1, "件", 69.9),
            ("乳品-常规纯牛奶", "澳洲a2纯牛奶", "澳洲a2纯牛奶 250ml×24盒 39.9元", "纯牛奶", 250, "ml", 39.9),
            ("进口-洗衣液", "宝莹", "宝莹 洗衣液 1L 29.9元", "洗衣液", 1, "l", 29.9),
            ("乳品-常规纯牛奶", "德亚Weidendorf", "德亚Weidendorf 纯牛奶 250ml×24盒 39.9元", "纯牛奶", 250, "ml", 39.9),
            ("面粉-家用面粉", "日清", "日清制粉 山茶花面包粉 1kg 19.9元", "面包粉", 1, "kg", 19.9),
        ]
        for category, brand, title, product, uv, uu, price in ok_cases:
            out = await run(category, brand, title, product, uv, uu, price)
            self.assertNotEqual(out.decision, DECISION_DROPPED_NON_TARGET, (brand, out.reason))
            self.assertIsNotNone(out.calc, brand)

        # Strict Stage-2 rejection of qualifier junk and shorter unrelated company suffix.
        bad_cases = [
            ("纸品-抽纸常规3层", "平替维达", "维达 抽纸 100抽 19.9元", "抽纸", 1, "件", 19.9,
             "category_brand_not_allowed:纸品-抽纸常规3层:平替维达"),
            ("面粉-家用面粉", "日清食品", "日清制粉 面包粉 1kg 19.9元", "面包粉", 1, "kg", 19.9,
             "category_brand_not_allowed:面粉-家用面粉:日清食品"),
            ("乳品-常规纯牛奶", "a200", "a2 纯牛奶 250ml×24盒 39.9元", "纯牛奶", 250, "ml", 39.9,
             "category_brand_not_allowed:乳品-常规纯牛奶:a200"),
        ]
        for category, brand, title, product, uv, uu, price, expected in bad_cases:
            out = await run(category, brand, title, product, uv, uu, price)
            self.assertEqual(out.decision, DECISION_DROPPED_NON_TARGET, brand)
            self.assertEqual(out.reason, expected)

        # Explicit abbreviation fallback: allowed token 日清制粉, no 日清 alias, title has 日清制粉.
        fallback_rules = RuleSet(
            category_allowed_brands={"面粉-家用面粉": ["日清制粉"]},
            brand_aliases={"日清制粉": ["日清制粉"]},
        )
        ok_abbrev = await evaluate_analysis(
            db_path=db,
            deal=_deal(title="日清制粉 山茶花面包粉 1kg 19.9元", summary="", price_raw="19.9"),
            analysis=_analysis(
                category="面粉-家用面粉", brand="日清", series_or_product="面包粉",
                final_cash_price=19.9, unit_spec_value=1, unit_spec_unit="kg",
                evidence_quotes=["19.9元"],
            ),
            now=T0, dry_run=True, chat_id=None, persist=False, rules=fallback_rules,
        )
        self.assertNotEqual(ok_abbrev.decision, DECISION_DROPPED_NON_TARGET)
        bad_abbrev = await evaluate_analysis(
            db_path=db,
            deal=_deal(title="日清制粉 山茶花面包粉 1kg 19.9元", summary="", price_raw="19.9"),
            analysis=_analysis(
                category="面粉-家用面粉", brand="日清食品", series_or_product="面包粉",
                final_cash_price=19.9, unit_spec_value=1, unit_spec_unit="kg",
                evidence_quotes=["19.9元"],
            ),
            now=T0, dry_run=True, chat_id=None, persist=False, rules=fallback_rules,
        )
        self.assertEqual(bad_abbrev.decision, DECISION_DROPPED_NON_TARGET)
        self.assertEqual(
            bad_abbrev.reason, "category_brand_not_allowed:面粉-家用面粉:日清食品"
        )

    async def test_parse_cache_hit_still_applies_stage2_gate_via_main(self):
        tmp = _tempdir(self)
        db_path = str(tmp / "cache.db")
        init_db(db_path)
        calls: list[str] = []

        class FakeDeepSeek:
            model = "fake"

            async def analyze(self, deal, quota_check=None):
                calls.append(deal.title)
                return _analysis(
                    category="油-大豆菜籽油", brand="金龙鱼", series_or_product="大豆油",
                    final_cash_price=49.9, unit_spec_value=5, unit_spec_unit="l",
                    evidence_quotes=["49.9元"],
                )

        rules = RuleSet(disabled_categories=["油-大豆菜籽油"])
        settings = Settings(
            dry_run=True, webhook_token="tok", db_path=db_path, log_dir=str(tmp / "logs"),
            rules_path=str(RULES_EXAMPLE), tg_bot_token="test-bot-token",
            tg_allowed_chat_id=OWNER, tg_broadcast_chat_ids=(), deepseek_model="fake",
            daily_llm_cap=100, enable_photo_cards=False, enable_monthly_report=False,
        )
        app = SimpleNamespace(
            state=SimpleNamespace(
                settings=settings, deepseek=FakeDeepSeek(), xianbao_client=None,
                xianbao_public=None, rules=rules, media_fetcher=None, dispatcher=None,
                bot=None, dairy_import_only=False, wecom_client=None,
            )
        )
        payload = {
            "title": "金龙鱼 大豆油 5L 49.9元", "summary": "实付49.9元", "price_raw": "49.9",
            "url": "https://www.smzdm.com/p/900000432/",
        }
        deal = parse_xianbao_payload(payload)
        eid1 = insert_event(
            db_path, deal=deal, decision=DECISION_PENDING,
            reason="pending_llm;prefilter:none", now=T0,
        )
        await main._process_pending_event(app, eid1)
        with closing(connect(db_path)) as conn:
            ev1 = dict(conn.execute("SELECT * FROM event_log WHERE id = ?", (eid1,)).fetchone())
            cache_n = conn.execute("SELECT COUNT(*) FROM parse_cache").fetchone()[0]
        self.assertEqual(calls, ["金龙鱼 大豆油 5L 49.9元"])
        self.assertEqual(ev1["decision"], DECISION_DROPPED_NON_TARGET)
        self.assertIn("category_disabled:油-大豆菜籽油", ev1["reason"])
        self.assertEqual(cache_n, 1)

        eid2 = insert_event(
            db_path, deal=deal, decision=DECISION_PENDING,
            reason="pending_llm;prefilter:none", now=T0 + 10,
        )
        await main._process_pending_event(app, eid2)
        with closing(connect(db_path)) as conn:
            ev2 = dict(conn.execute("SELECT * FROM event_log WHERE id = ?", (eid2,)).fetchone())
            hit_count = conn.execute("SELECT hit_count FROM parse_cache").fetchone()[0]
            ledger_n = conn.execute("SELECT COUNT(*) FROM price_history").fetchone()[0]
            memory_n = conn.execute("SELECT COUNT(*) FROM product_price_memory").fetchone()[0]
            obs_n = conn.execute("SELECT COUNT(*) FROM price_memory_observations").fetchone()[0]
        self.assertEqual(calls, ["金龙鱼 大豆油 5L 49.9元"])  # second event reused parse cache
        self.assertEqual(ev2["cache_hit"], 1)
        self.assertIn("cache=hit", ev2["reason"])
        self.assertIn("category_disabled:油-大豆菜籽油", ev2["reason"])
        self.assertEqual(ev2["decision"], DECISION_DROPPED_NON_TARGET)
        self.assertEqual(hit_count, 1)
        self.assertEqual((ledger_n, memory_n, obs_n), (0, 0, 0))


class WatchChannelBAndReportsTests(unittest.IsolatedAsyncioTestCase):
    def test_webhook_channel_b_direct_alert_survives_strict_dropped_gate(self):
        tmp = _tempdir(self)
        db = str(tmp / "gate-watch.db")
        init_db(db)
        watch = add_watch(db, "咖啡豆", None, T0)["watch"]
        rules = _stage1_rules()
        deal = _deal(
            title="咖啡豆 250g 39.9元", summary="实付39.9元 好价", price_raw="39.9",
            url="https://www.smzdm.com/p/900000433/",
        )
        prefilter = evaluate(deal, rules)
        gate = evaluate_gates(deal, rules)
        self.assertEqual(gate, "brand_not_in_whitelist")
        outcome = ingest_webhook_deal(
            db, deal=deal, prefilter=prefilter, gate_reason=gate,
            dedup_key=build_fingerprint_key(deal.title, deal.content, deal.summary, deal.price_raw),
            window_seconds=3600, now=T0, llm_enabled=True,
            watch_direct={
                "title": deal.title, "url": deal.url, "price_raw": deal.price_raw,
                "summary": deal.summary, "content": deal.content, "source": deal.source,
                "rules": rules, "dry_run": False, "owner_chat_id": OWNER,
                "broadcast_chat_ids": (), "watch_broadcast_enabled": False, "now": T0,
            },
        )
        self.assertEqual(outcome.decision, DECISION_DROPPED_GATE)
        self.assertEqual(outcome.reason, "gate:brand_not_in_whitelist")
        self.assertEqual((outcome.watch_result or {}).get("queued"), 1)
        with closing(connect(db)) as conn:
            ev = dict(conn.execute("SELECT * FROM event_log WHERE id = ?", (outcome.event_id,)).fetchone())
            rows = [dict(r) for r in conn.execute("SELECT * FROM notify_queue ORDER BY id")]
        self.assertEqual(ev["decision"], DECISION_DROPPED_GATE)
        self.assertEqual([r["kind"] for r in rows], ["watch_alert"])
        self.assertEqual(rows[0]["chat_id"], OWNER)
        self.assertEqual(get_watch(db, watch["id"])["hit_count"], 1)

    async def test_webhook_channel_b_direct_alert_survives_stage2_dropped_non_target(self):
        tmp = _tempdir(self)
        db = str(tmp / "nontarget-watch.db")
        init_db(db)
        watch = add_watch(db, "咖啡豆", None, T0)["watch"]

        class FakeDeepSeek:
            model = "fake"

            async def analyze(self, deal, quota_check=None):
                return _analysis(
                    is_target_deal=False, category="米-常规东北米", brand="示例牌",
                    series_or_product="咖啡豆", evidence_quotes=["39.9元"],
                )

        settings = Settings(
            dry_run=False, webhook_token="tok", db_path=db, log_dir=str(tmp / "logs"),
            rules_path=str(RULES_EXAMPLE), tg_bot_token="test-bot-token",
            tg_allowed_chat_id=OWNER, tg_broadcast_chat_ids=(), deepseek_model="fake",
            daily_llm_cap=100, enable_photo_cards=False, enable_monthly_report=False,
        )
        app = SimpleNamespace(
            state=SimpleNamespace(
                settings=settings, deepseek=FakeDeepSeek(), xianbao_client=None,
                xianbao_public=None, rules=RuleSet(), media_fetcher=None, dispatcher=None,
                bot=None, dairy_import_only=False, wecom_client=None,
            )
        )
        deal = parse_xianbao_payload({
            "title": "咖啡豆 250g 39.9元", "summary": "实付39.9元", "price_raw": "39.9",
            "url": "https://www.smzdm.com/p/900000434/",
        })
        eid = insert_event(
            db, deal=deal, decision=DECISION_PENDING,
            reason="pending_llm;prefilter:none", now=T0,
        )
        await main._process_pending_event(app, eid)
        with closing(connect(db)) as conn:
            ev = dict(conn.execute("SELECT * FROM event_log WHERE id = ?", (eid,)).fetchone())
            rows = [dict(r) for r in conn.execute("SELECT * FROM notify_queue ORDER BY id")]
        self.assertEqual(ev["decision"], DECISION_DROPPED_NON_TARGET)
        self.assertEqual([r["kind"] for r in rows], ["watch_alert"])
        self.assertEqual(rows[0]["chat_id"], OWNER)
        self.assertEqual(get_watch(db, watch["id"])["hit_count"], 1)

    def test_monthly_report_reminders_skip_disabled_categories(self):
        tmp = _tempdir(self)
        db = str(tmp / "report.db")
        init_db(db)
        bj = timezone(timedelta(hours=8))
        now = int(datetime(2026, 12, 28, 12, 0, tzinfo=bj).timestamp())
        old_oil = now - 52 * 86400
        old_rice = now - 40 * 86400
        with closing(connect(db)) as conn:
            for row in (
                (1, "油-压榨花生油", "鲁花", "压榨花生油", 52),
                (2, "米-五常稻花香", "柴火大院", "五常大米", 40),
            ):
                pid, category, brand, product, days = row
                bought_at = now - days * 86400
                conn.execute(
                    """INSERT INTO purchase_history (
                           id, category, brand, product_key, cash_unit_price, standard_unit_label,
                           actual_total_price, total_standard_units, bought_at, chat_id,
                           series_or_product, item_match_key, spec_summary, cash_total_cents,
                           rebate_expected_cents, effective_total_cents, is_deleted,
                           effective_unit_price, source
                       ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                    (
                        pid, category, brand, product, 59.9 / 5.0, "元/L", 59.9, 5.0,
                        bought_at, OWNER, product, f"{brand}|{category}|{product}", "5L",
                        5990, 0, 5990, 0, 11.98, "manual",
                    ),
                )
        all_report = build_monthly_report(db, 2026, 12, now=now)
        all_keys = {r["key"] for r in all_report["reminders"]}
        self.assertIn("oil", all_keys)
        self.assertIn("rice", all_keys)
        report = build_monthly_report(
            db, 2026, 12, now=now,
            rules=RuleSet(disabled_categories=["油-压榨花生油"]),
        )
        keys = {r["key"] for r in report["reminders"]}
        self.assertNotIn("oil", keys)
        self.assertIn("rice", keys)


class HeadBrandAndStartupTests(unittest.TestCase):
    def test_new_head_brands_verified_aliases_and_unknown_rejected(self):
        cases = [
            ("金像", "面粉-家用面粉"), ("金像牌", "面粉-家用面粉"),
            ("日清制粉", "面粉-家用面粉"), ("日清", "面粉-家用面粉"),
            ("nisshin", "面粉-家用面粉"), ("山茶花", "面粉-家用面粉"),
            ("紫罗兰", "面粉-家用面粉"), ("NIPPN", "面粉-家用面粉"),
            ("凯瑟琳", "面粉-家用面粉"), ("鸟越制粉", "面粉-家用面粉"),
            ("鸟越", "面粉-家用面粉"), ("Torigoe", "面粉-家用面粉"),
            ("江别制粉", "面粉-家用面粉"), ("江别", "面粉-家用面粉"),
            ("维荣", "面粉-家用面粉"), ("viron", "面粉-家用面粉"),
            ("莫比", "面粉-家用面粉"), ("Moulins Bourgeois", "面粉-家用面粉"),
            ("巴黎大磨坊", "面粉-家用面粉"), ("GMP", "面粉-家用面粉"),
            ("Grands Moulins de Paris", "面粉-家用面粉"),
            ("安东磨坊", "面粉-家用面粉"), ("Moulins d'Antoine", "面粉-家用面粉"),
            ("马克发", "面粉-家用面粉"), ("MAKFA", "面粉-家用面粉"),
            ("艾利客", "面粉-家用面粉"), ("Aleika", "面粉-家用面粉"),
            ("雪兔", "面粉-家用面粉"), ("皇冠", "面粉-家用面粉"),
            ("欣和", "调味-零添加特级酱油"), ("六月鲜", "调味-零添加特级酱油"),
            ("必品阁", "面点-常规猪肉水饺馄饨"), ("bibigo", "面点-常规猪肉水饺馄饨"),
            ("广州酒家", "面点-广式茶点包点"), ("利口福", "面点-广式茶点包点"),
            ("陶陶居", "面点-广式茶点包点"),
            # Composite head outputs
            ("Tempo得宝", "纸品-抽纸常规3层"), ("泰森Tyson", "冻肉-鸡腿鸡胸翅根"),
            ("德亚Weidendorf", "乳品-常规纯牛奶"), ("艾美Emmi", "乳品-常规纯牛奶"),
        ]
        for brand, category in cases:
            self.assertTrue(is_verified_head_brand(brand, category), (brand, category))
        self.assertTrue(verified_brand_tier("金像", "面粉-家用面粉") == "head")
        self.assertFalse(is_verified_head_brand("虚构米牌", "米-南方丝苗油粘米"))
        self.assertFalse(is_verified_head_brand("虚构米牌", "面粉-家用面粉"))
        self.assertEqual(verified_brand_tier("虚构米牌", "米-南方丝苗油粘米"), "other")
        self.assertFalse(is_verified_head_brand("三全", "米-常规东北米"))

    def test_new_head_brand_cold_start_baseline_path_and_unknown_rejected(self):
        rules = load_rules(RULES_EXAMPLE)
        # 金像 面粉 5kg at ¥19.9 => ¥1.99/斤 < 2.20 baseline, head -> cold_baseline normal.
        analysis = _analysis(
            category="面粉-家用面粉", brand="金像", series_or_product="高筋面粉",
            brand_tier="head", final_cash_price=19.9, unit_spec_value=5,
            unit_spec_unit="kg", evidence_quotes=["19.9元"],
        )
        calc = compute_price(
            analysis, title="金像 高筋面粉 5kg 19.9元", summary="", dairy_import_only=False
        )
        self.assertTrue(calc.ok)
        cls = classify_alert(
            calc=calc,
            benchmark=BenchmarkSnapshot(
                local_days=0, local_count=0, local_min_unit=None, local_avg_unit=None,
                cold_start=True,
            ),
            analysis=analysis,
            history_low="",
            cold_start_baselines=rules.cold_start_baselines,
        )
        self.assertEqual(cls.tier, "normal")
        self.assertEqual(cls.comparison_source, "cold_baseline")
        self.assertAlmostEqual(cls.cold_baseline_unit, 2.20)
        # Unknown brand never qualifies for the head-only cold-start baseline.
        unknown = _analysis(
            category="面粉-家用面粉", brand="虚构米牌", series_or_product="高筋面粉",
            brand_tier="head", final_cash_price=19.9, unit_spec_value=5,
            unit_spec_unit="kg", evidence_quotes=["19.9元"],
        )
        calc2 = compute_price(
            unknown, title="虚构米牌 高筋面粉 5kg 19.9元", summary="", dairy_import_only=False
        )
        self.assertTrue(calc2.ok)
        cls2 = classify_alert(
            calc=calc2,
            benchmark=BenchmarkSnapshot(
                local_days=0, local_count=0, local_min_unit=None, local_avg_unit=None,
                cold_start=True,
            ),
            analysis=unknown,
            history_low="",
            cold_start_baselines=rules.cold_start_baselines,
        )
        self.assertIsNone(cls2.tier)
        self.assertIsNone(cls2.cold_baseline_unit)

    def test_startup_unknown_rule_categories_logs_nonfatal_warning(self):
        rules = RuleSet(
            disabled_categories=["不存在品类", "油-大豆菜籽油"],
            category_allowed_brands={"错拼品类": ["示例牌"], "米-常规东北米": ["十月稻田"]},
            category_blocked_terms={"另一个错类": ["陈醋"], "调味-陈醋香醋": ["陈醋"]},
        )
        with self.assertLogs("deal_monitor", level="WARNING") as captured:
            unknown = main._warn_unknown_rule_categories(rules)
        message = "\n".join(captured.output)
        self.assertIn("不存在品类", message)
        self.assertIn("错拼品类", message)
        self.assertIn("另一个错类", message)
        self.assertEqual(
            set(unknown),
            {
                "disabled_categories:不存在品类",
                "category_allowed_brands:错拼品类",
                "category_blocked_terms:另一个错类",
            },
        )
        clean = RuleSet(disabled_categories=["油-大豆菜籽油"], category_allowed_brands={"米-常规东北米": ["十月稻田"]})
        self.assertEqual(main._warn_unknown_rule_categories(clean), [])


if __name__ == "__main__":
    unittest.main()
