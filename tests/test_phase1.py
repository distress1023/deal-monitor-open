"""Phase 1 unit/integration tests (stdlib unittest; no dev dependencies needed).

Run from the repo root:
    python -m unittest discover -s tests -v
"""
from __future__ import annotations

import asyncio
import json
import shutil
import sqlite3
import tempfile
import time
import unittest
from pathlib import Path

import httpx
from fastapi.testclient import TestClient

from app.adapters.xianbao import parse_xianbao_payload, resolve_source
from app.config import RuleSet, Settings, load_rules
from app.db import (
    EXPECTED_TABLES,
    cleanup_old_events,
    connect,
    get_last_event_ts,
    get_recent_events,
    get_status_counts,
    ingest_event,
    init_db,
    list_dynamic_blocklist,
)
from app.health import (
    HEARTBEAT_ALERT_COOLDOWN_SECONDS,
    HEARTBEAT_GAP_SECONDS,
    HeartbeatMonitor,
    evaluate_heartbeat,
    retry_delay_seconds,
)
from app.main import create_app, setup_logging
from app.prefilter import build_fingerprint_key, clean_text_for_fingerprint, evaluate
from app.telegram_bot import (
    TelegramBot,
    format_recent_message,
    format_status_message,
    format_uptime,
    parse_recent_arg,
    parse_user_command,
)

REPO_ROOT = Path(__file__).resolve().parent.parent
RULES_EXAMPLE = REPO_ROOT / "config" / "rules.example.yaml"
TOKEN = "unit-test-secret-token"

TEMPLATE = {
    "title": "伊利 纯牛奶 250ml*24盒 整箱装",
    "content": "伊利纯牛奶250ml*24盒，好价 39.9 元！ https://u.jd.com/abc123",
    "markdown": "**伊利纯牛奶** 250ml*24盒 [购买](https://u.jd.com/abc123)",
    "summary": "京东自营 伊利纯牛奶 整箱装 日期新鲜",
    "category_raw": "好单线报-食品饮料-乳品乳饮",
    "price_raw": "39.9",
    "author": "值友123",
    "url": "https://u.jd.com/abc123",
    "date": "2026-12-28",
    "time": "11:22:05",
}


class TempDirMixin:
    def make_tempdir(self) -> Path:
        path = Path(tempfile.mkdtemp(prefix="deal-monitor-test-"))
        self.addCleanup(shutil.rmtree, path, True)
        return path


# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------
class LoggingSetupTests(TempDirMixin, unittest.TestCase):
    def test_rotating_file_handler_10mb_x3_plus_stdout(self) -> None:
        import logging
        from logging.handlers import RotatingFileHandler

        tmp = self.make_tempdir()
        setup_logging(tmp)
        root = logging.getLogger()
        rotating = [h for h in root.handlers if isinstance(h, RotatingFileHandler)]
        self.assertEqual(len(rotating), 1)
        self.assertEqual(rotating[0].maxBytes, 10 * 1024 * 1024)
        self.assertEqual(rotating[0].backupCount, 3)
        self.assertEqual(Path(rotating[0].baseFilename), tmp / "app.log")
        self.assertTrue(any(type(h) is logging.StreamHandler for h in root.handlers))
        logging.getLogger("deal_monitor.test").info("rotation-config-check")
        self.assertTrue((tmp / "app.log").is_file())


# ---------------------------------------------------------------------------
# DB schema / pragmas
# ---------------------------------------------------------------------------
class DatabaseTests(TempDirMixin, unittest.TestCase):
    def test_schema_tables_indexes_and_pragmas(self) -> None:
        db_path = self.make_tempdir() / "test.db"
        init_db(db_path)
        conn = connect(db_path)
        try:
            self.assertEqual(str(conn.execute("PRAGMA journal_mode").fetchone()[0]).lower(), "wal")
            self.assertEqual(int(conn.execute("PRAGMA synchronous").fetchone()[0]), 1)
            self.assertEqual(int(conn.execute("PRAGMA busy_timeout").fetchone()[0]), 5000)

            tables = {
                str(row[0])
                for row in conn.execute(
                    "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'"
                ).fetchall()
            }
            self.assertEqual(tables, set(EXPECTED_TABLES))
            self.assertEqual(len(EXPECTED_TABLES), 20)
            self.assertTrue(
                {
                    "dynamic_blocklist", "notify_queue", "llm_usage", "alert_pending", "parse_cache",
                    "card_snapshots", "media_cache", "deal_feedback", "bot_sessions", "item_mutes",
                    "custom_watches", "watch_seen",
                }.issubset(set(EXPECTED_TABLES))
            )
            watch_cols = [str(r[1]) for r in conn.execute("PRAGMA table_info(custom_watches)").fetchall()]
            self.assertEqual(
                watch_cols,
                [
                    "id", "keyword", "max_price_cents", "hit_count", "created_at", "updated_at",
                    "version", "baseline_status", "last_polled_at",
                ],
            )
            seen_cols = [str(r[1]) for r in conn.execute("PRAGMA table_info(watch_seen)").fetchall()]
            self.assertEqual(
                seen_cols,
                ["seen_key", "watch_id", "first_seen_at", "last_seen_at", "last_price_cents", "notified_at"],
            )

            indexes = {
                str(row[0])
                for row in conn.execute(
                    "SELECT name FROM sqlite_master WHERE type='index' AND name LIKE 'idx_%'"
                ).fetchall()
            }
            self.assertEqual(
                indexes,
                {
                    "idx_ph_lookup",
                    "idx_ph_cat",
                    "idx_ph_tissue",
                    "idx_ph_quote",
                    "idx_purchase_lookup",
                    "idx_purchase_cat",
                    "idx_digest_unsent",
                    "idx_event_created",
                    "idx_event_decision",
                    "idx_event_status",
                    "idx_notify_due",
                    "idx_notify_dedup",
                    "idx_alert_pending_queue",
                    "idx_purchase_card_chat",
                    "idx_purchase_match",
                    "idx_card_snapshots_event",
                    "idx_card_snapshots_price",
                    "idx_feedback_card",
                    "idx_feedback_unique",
                    "idx_ppm_lookup",
                    "idx_pmo_key",
                    "idx_ph_event_id",
                    "idx_pmo_event_id",
                },
            )
            event_cols = [str(r[1]) for r in conn.execute("PRAGMA table_info(event_log)").fetchall()]
            self.assertEqual(
                event_cols,
                [
                    "id",
                    "source",
                    "raw_title",
                    "raw_payload",
                    "llm_json",
                    "decision",
                    "reason",
                    "created_at",
                    "llm_model",
                    "prompt_version",
                    "calc_version",
                    "processing_status",
                    "processed_at",
                    "cache_hit",
                ],
            )
            price_cols = [str(r[1]) for r in conn.execute("PRAGMA table_info(price_history)").fetchall()]
            for col in (
                "tissue_size", "tissue_layers", "is_genuine_import", "price_scope", "rebate_scope",
                "rebate_value", "price_already_after_rebate", "packs_per_item", "buy_quantity",
                "unit_spec_value", "unit_spec_unit", "cash_total_price", "effective_total_price",
                "evidence_quotes", "calc_version",
            ):
                self.assertIn(col, price_cols)
            notify_cols = [str(r[1]) for r in conn.execute("PRAGMA table_info(notify_queue)").fetchall()]
            self.assertEqual(
                notify_cols,
                [
                    "id",
                    "event_id",
                    "chat_id",
                    "html_text",
                    "reply_markup_json",
                    "status",
                    "retry_count",
                    "next_retry_at",
                    "expires_at",
                    "created_at",
                    "kind",
                    "dedup_key",
                    "unit_price",
                    "claimed_at",
                    "sent_at",
                    "card_id",
                    "version",
                    "parent_queue_id",
                    "last_error",
                    "watch_id",
                    "watch_version",
                    "source",
                    "source_article_id",
                ],
            )
            card_cols = [str(r[1]) for r in conn.execute("PRAGMA table_info(card_snapshots)").fetchall()]
            for col in (
                "risk_flags_json", "comparison_source", "cold_baseline_unit", "cohort_days",
                "cohort_median_unit", "size_missing_warning",
            ):
                self.assertIn(col, card_cols)
            dyn_cols = [str(r[1]) for r in conn.execute("PRAGMA table_info(dynamic_blocklist)").fetchall()]
            self.assertEqual(dyn_cols, ["keyword", "created_at"])
            alert_cols = [str(r[1]) for r in conn.execute("PRAGMA table_info(alert_dedup)").fetchall()]
            self.assertEqual(alert_cols, ["dedup_key", "last_unit_price", "last_pushed_at"])
        finally:
            conn.close()

    def test_init_db_is_idempotent(self) -> None:
        db_path = self.make_tempdir() / "test.db"
        init_db(db_path)
        init_db(db_path)
        conn = connect(db_path)
        try:
            tables = {str(r[0]) for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
            self.assertTrue(set(EXPECTED_TABLES).issubset(tables))
        finally:
            conn.close()


# ---------------------------------------------------------------------------
# Adapter / prefilter
# ---------------------------------------------------------------------------
class AdapterAndPrefilterTests(unittest.TestCase):
    def test_adapter_template_fields(self) -> None:
        raw = json.dumps(TEMPLATE, ensure_ascii=False)
        deal = parse_xianbao_payload(TEMPLATE, raw_text=raw)
        self.assertEqual(deal.source, "xianbao_haodan")
        self.assertEqual(deal.title, TEMPLATE["title"])
        self.assertEqual(deal.content, TEMPLATE["content"])
        self.assertEqual(deal.markdown, TEMPLATE["markdown"])
        self.assertEqual(deal.summary, TEMPLATE["summary"])
        self.assertEqual(deal.category_raw, TEMPLATE["category_raw"])
        self.assertEqual(deal.price_raw, "39.9")
        self.assertEqual(deal.author, "值友123")
        self.assertEqual(deal.url, TEMPLATE["url"])
        self.assertEqual(deal.raw_payload, raw)

    def test_adapter_tolerates_missing_extra_and_weird_types(self) -> None:
        deal = parse_xianbao_payload({}, raw_text="")
        self.assertEqual(deal.title, "")
        self.assertEqual(deal.content, "")

        weird = {
            "title": 123,
            "price_raw": 39.9,
            "content": {"nested": "值"},
            "category_raw": None,
            "extra_field": ["a", "b"],
            "author": 0,
        }
        deal2 = parse_xianbao_payload(weird, raw_text="raw-body")
        self.assertEqual(deal2.title, "123")
        self.assertEqual(deal2.price_raw, "39.9")
        self.assertIn("nested", deal2.content)
        self.assertEqual(deal2.category_raw, "")
        self.assertEqual(deal2.author, "0")
        self.assertIn("extra_field", deal2.extra)
        self.assertEqual(deal2.raw_payload, "raw-body")

        # Nested {"data": {...}} envelope + Chinese aliases
        deal3 = parse_xianbao_payload(
            {"data": {"标题": "中文键标题", "纯文字含链接": "正文内容", "分类名": "食品", "价格": "9.9"}},
            raw_text="{}",
        )
        self.assertEqual(deal3.title, "中文键标题")
        self.assertEqual(deal3.content, "正文内容")
        self.assertEqual(deal3.category_raw, "食品")
        self.assertEqual(deal3.price_raw, "9.9")
        self.assertEqual(deal3.source, "xianbao_unknown")

        # summary is parsed from either `summary` or the Chinese template key
        deal4 = parse_xianbao_payload({"title": "标题", "内容摘要": "摘要文本 新人专享"}, raw_text="{}")
        self.assertEqual(deal4.summary, "摘要文本 新人专享")
        self.assertEqual(deal4.source, "xianbao_unknown")

    def test_fingerprint_normalization(self) -> None:
        a = build_fingerprint_key(
            "伊利 纯牛奶 250ml*24盒",
            "好价 39.9 元！ https://u.jd.com/abc123",
        )
        b = build_fingerprint_key(
            "伊利纯牛奶250ml×24盒",
            "好价39.9元 https://m.tb.cn/zzz999",
        )
        self.assertTrue(a.startswith("raw:"))
        self.assertEqual(len(a), 4 + 64)
        self.assertEqual(a, b)
        c = build_fingerprint_key("伊利 纯牛奶 250ml*24盒", "好价 49.9 元")
        self.assertNotEqual(a, c)
        self.assertEqual(clean_text_for_fingerprint("A B，C！"), "abc")
        self.assertEqual(build_fingerprint_key("", "", fallback_url="https://x.cn/1"), build_fingerprint_key("", ""))

    def test_prefilter_tags_and_blacklist(self) -> None:
        rules = load_rules(RULES_EXAMPLE)
        self.assertIn("新人专享", rules.hard_blacklist)
        self.assertIn("临期", rules.hard_blacklist)
        self.assertIn("试吃", rules.hard_blacklist)
        self.assertIn("调和油", rules.hard_blacklist)
        self.assertGreater(len(rules.controlled_categories), 5)
        self.assertGreater(len(rules.brand_aliases), 5)

        deal = parse_xianbao_payload(TEMPLATE, raw_text="{}")
        result = evaluate(deal, rules)
        self.assertEqual(result.blacklist_hits, [])
        self.assertIn("伊利", result.brand_hits)
        self.assertEqual(result.category_hint, "乳品乳饮")
        self.assertIn("cat=乳品乳饮", result.tag_summary)
        self.assertIn("brand=伊利", result.tag_summary)
        self.assertTrue(result.whitelist_hits)

        bad = parse_xianbao_payload(
            {
                "title": "【临期清仓】调和油 试吃装",
                "content": "新人专享 临期特卖",
                "summary": "新人专享 临期特卖",
            },
            raw_text="{}",
        )
        bad_result = evaluate(bad, rules)
        self.assertEqual(bad_result.blacklist_hits, ["新人专享", "临期", "试吃", "调和油"])

        empty_rules = RuleSet()
        normal = evaluate(deal, empty_rules)
        self.assertEqual(normal.tag_summary, "none")
        self.assertFalse(normal.is_blacklisted)

    def test_fingerprint_precision_multiplication_and_price_field(self) -> None:
        k = build_fingerprint_key
        # decimals, quantities and units must never collapse
        self.assertNotEqual(k("花生油 1.8L", "", "", ""), k("花生油 18L", "", "", ""))
        self.assertNotEqual(k("今日好价", "花生油 9.9元", "", ""), k("今日好价", "花生油 99元", "", ""))
        self.assertNotEqual(k("水饺 500g×2", "", "", ""), k("水饺 500g×3", "", "", ""))
        # equivalent multiplication spellings normalize to the same exact repost
        self.assertEqual(k("水饺 500g×2", "", "", ""), k("水饺 500g*2", "", "", ""))
        self.assertEqual(k("水饺 500g×2", "", "", ""), k("水饺 500gx2", "", "", ""))
        self.assertEqual(k("水饺 500gX2", "", "", ""), k("水饺 500g×2", "", "", ""))
        # price_raw is a separate canonical field
        self.assertEqual(k("同标题", "", "", "29.9"), k("同标题", "", "", "29.90"))
        self.assertEqual(k("同标题", "", "", "￥29.9"), k("同标题", "", "", "29.9元"))
        self.assertNotEqual(k("同标题", "", "", "29.9"), k("同标题", "", "", "19.9"))
        self.assertNotEqual(k("同标题", "", "摘要A 500g", "", ""), k("同标题", "", "摘要A 500g×2", "", ""))
        # field boundaries cannot bleed (content='A', summary='B' != content='AB')
        self.assertNotEqual(k("T", "A", "B", ""), k("T", "AB", "", ""))

    def test_blacklist_negation_per_occurrence(self) -> None:
        rules = load_rules(RULES_EXAMPLE)
        self.assertIn("非", rules.negation_prefixes)
        self.assertIn("不是", rules.negation_prefixes)

        def check(payload: dict) -> object:
            return evaluate(parse_xianbao_payload(payload, raw_text="{}"), rules)

        r1 = check({"title": "非转基因玉米油 5L", "content": "金龙鱼 非转基因玉米油"})
        self.assertEqual(r1.blacklist_hits, [])
        self.assertIn("转基因", r1.negated_hits)
        self.assertIn("negated=转基因", r1.tag_summary)

        r2 = check({"title": "水饺 500g 非临期", "content": "非临期好价"})
        self.assertEqual(r2.blacklist_hits, [])
        self.assertIn("临期", r2.negated_hits)
        self.assertIn("negated=临期", r2.tag_summary)

        r3 = check({"title": "临期清仓 水饺", "content": "临期特卖"})
        self.assertEqual(r3.blacklist_hits, ["临期"])
        self.assertEqual(r3.negated_hits, [])

        r4 = check({"title": "非转基因，但临期清仓", "content": "非转基因玉米油"})
        self.assertEqual(r4.blacklist_hits, ["临期"])
        self.assertEqual(r4.negated_hits, ["转基因"])
        self.assertEqual(r4.deferred_hits, [])

        # a '非' elsewhere in the copy must NOT cancel a real '临期' hit
        r5 = check({"title": "非转基因玉米油；临期清仓", "content": "非转基因"})
        self.assertEqual(r5.blacklist_hits, ["临期"])
        self.assertEqual(r5.negated_hits, ["转基因"])

        # same term both negated and affirmative in one item -> conflict, defer to Phase 2
        r6 = check({"title": "非转基因玉米油，另含转基因大豆油", "content": "非转基因"})
        self.assertEqual(r6.blacklist_hits, [])
        self.assertEqual(r6.deferred_hits, ["转基因"])
        self.assertIn("defer=转基因", r6.tag_summary)
        self.assertFalse(r6.is_blacklisted)

        # '非常临期' is affirmative (非常 is not a negation prefix); '不是临期' is negated
        self.assertEqual(check({"title": "非常临期"}).blacklist_hits, ["临期"])
        r7 = check({"title": "不是临期 水饺"})
        self.assertEqual(r7.blacklist_hits, [])
        self.assertIn("临期", r7.negated_hits)

    def test_summary_in_prefilter_and_source_labels(self) -> None:
        rules = load_rules(RULES_EXAMPLE)
        deal = parse_xianbao_payload(
            {
                "title": "伊利纯牛奶 250ml*24盒",
                "content": "好价 39.9 元",
                "summary": "新人专享价，限首单",
                "category_raw": "值得买-食品饮料-京东",
                "price_raw": "39.9",
                "url": "https://www.smzdm.com/p/1",
            },
            raw_text="{}",
        )
        self.assertEqual(deal.summary, "新人专享价，限首单")
        self.assertEqual(deal.source, "xianbao_zdm")
        self.assertIn("新人专享", evaluate(deal, rules).blacklist_hits)

        # Phase 2: positive tags scan title ONLY; summary / category_raw no longer pollute them
        summary_only = parse_xianbao_payload(
            {"title": "今日好价", "content": "", "summary": "金龙鱼 菜籽油 5L 49.9元", "price_raw": "49.9"},
            raw_text="{}",
        )
        res = evaluate(summary_only, rules)
        self.assertEqual(res.category_hint, "")
        self.assertEqual(res.brand_hits, [])
        self.assertEqual(res.whitelist_hits, [])
        self.assertEqual(summary_only.source, "xianbao_unknown")

        # title-only tagging avoids category_raw '食品饮料' -> 酒水酒饮(饮料) false hint
        title_only = parse_xianbao_payload(
            {
                "title": "柴火大院 内蒙古绿豆 500g 3.55元",
                "summary": "天猫超市|食品生鲜/粮油调味/米面杂粮|柴火大院",
                "category_raw": "值得买-食品饮料-京东",
                "price_raw": "3.55",
            },
            raw_text="{}",
        )
        t_res = evaluate(title_only, rules)
        self.assertEqual(t_res.category_hint, "")
        self.assertNotIn("酒水酒饮", t_res.tag_summary)
        self.assertIn("柴火大院", t_res.brand_hits)

        # removed ambiguous alias: 福临门金典 must NOT be tagged as 伊利
        jin_dian = parse_xianbao_payload(
            {"title": "福临门金典东北长粒香米5kg 28.4元", "price_raw": "28.4"}, raw_text="{}"
        )
        j_res = evaluate(jin_dian, rules)
        self.assertIn("福临门", j_res.brand_hits)
        self.assertNotIn("伊利", j_res.brand_hits)

        # title-only tags still work when the keyword is really in the title
        title_ok = parse_xianbao_payload(
            {"title": "金龙鱼 菜籽油 5L 49.9元", "price_raw": "49.9"}, raw_text="{}"
        )
        ok_res = evaluate(title_ok, rules)
        self.assertEqual(ok_res.category_hint, "米面粮油")
        self.assertIn("金龙鱼", ok_res.brand_hits)
        self.assertIn("菜籽油", ok_res.whitelist_hits)

        cases = [
            ({"title": "A", "feed": "push_19"}, "xianbao_zdm"),
            ({"title": "A", "feed": "push_32"}, "xianbao_mmb"),
            ({"title": "A", "feed": "push"}, "xianbao_site"),
            ({"title": "A", "source": "值得买"}, "xianbao_zdm"),
            ({"title": "A", "category_raw": "值得买-食品饮料-京东"}, "xianbao_zdm"),
            ({"title": "A", "category_raw": "好单线报-家居日用-淘宝"}, "xianbao_haodan"),
            ({"title": "A", "category_raw": "微博线报-线报活动-微博"}, "xianbao_weibo"),
            ({"title": "A", "url": "https://www.smzdm.com/p/1"}, "xianbao_zdm"),
            ({"title": "A", "url": "http://new.xianbao.fun/haodan/1.html"}, "xianbao_site"),
            # empty content alone must NEVER be guessed as 值得买
            ({"title": "A", "content": "", "summary": "正文为空但没有来源字段", "price_raw": "29.9"}, "xianbao_unknown"),
            ({"title": "只有标题"}, "xianbao_unknown"),
        ]
        for payload, expected in cases:
            with self.subTest(payload=payload):
                self.assertEqual(parse_xianbao_payload(payload, raw_text="{}").source, expected)
        self.assertEqual(resolve_source({"title": "A"}, url="https://example.com/x"), "xianbao_unknown")


# ---------------------------------------------------------------------------
# Webhook flow (TestClient)
# ---------------------------------------------------------------------------
class WebhookFlowTests(TempDirMixin, unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = self.make_tempdir()
        self.settings = Settings(
            dry_run=True,
            webhook_token=TOKEN,
            db_path=str(self.tmp / "deal.db"),
            log_dir=str(self.tmp / "logs"),
            rules_path=str(RULES_EXAMPLE),
            tg_bot_token="",
            tg_allowed_chat_id=None,
            tg_proxy="",
        )
        self.app = create_app(self.settings)
        self.client_cm = TestClient(self.app)
        self.client = self.client_cm.__enter__()
        self.addCleanup(self.client_cm.__exit__, None, None, None)
        self.headers = {"X-Webhook-Token": TOKEN}

    def _rows(self) -> list[sqlite3.Row]:
        conn = connect(self.settings.db_path)
        try:
            return conn.execute("SELECT * FROM event_log ORDER BY id").fetchall()
        finally:
            conn.close()

    def test_auth_failures(self) -> None:
        r1 = self.client.post("/webhook/xianbao", json=TEMPLATE)
        self.assertEqual(r1.status_code, 401)
        r2 = self.client.post("/webhook/xianbao", json=TEMPLATE, headers={"X-Webhook-Token": "wrong"})
        self.assertEqual(r2.status_code, 401)
        r3 = self.client.post("/webhook/xianbao", json=TEMPLATE, headers={"X-Webhook-Token": TOKEN + "x"})
        self.assertEqual(r3.status_code, 401)
        self.assertEqual(len(self._rows()), 0)

    def test_empty_body_and_oversize(self) -> None:
        r1 = self.client.post("/webhook/xianbao", content=b"", headers={**self.headers, "Content-Type": "application/json"})
        self.assertEqual(r1.status_code, 400)
        r2 = self.client.post(
            "/webhook/xianbao",
            content=b"x" * (256 * 1024 + 1),
            headers={**self.headers, "Content-Type": "text/plain"},
        )
        self.assertEqual(r2.status_code, 413)
        self.assertEqual(len(self._rows()), 0)

    def test_sample_dedup_and_blacklist(self) -> None:
        r1 = self.client.post("/webhook/xianbao", json=TEMPLATE, headers=self.headers)
        self.assertEqual(r1.status_code, 200)
        body1 = r1.json()
        self.assertEqual(body1["ok"], True)
        self.assertEqual(body1["deduped"], False)
        self.assertIsInstance(body1["event_id"], int)
        self.assertEqual(set(body1.keys()), {"ok", "event_id", "deduped"})

        rows = self._rows()
        self.assertEqual(len(rows), 1)
        row = rows[0]
        self.assertEqual(row["source"], "xianbao_haodan")
        self.assertEqual(row["decision"], "sampled")
        self.assertEqual(row["raw_title"], TEMPLATE["title"])
        self.assertEqual(json.loads(row["raw_payload"]), TEMPLATE)
        self.assertIsNone(row["llm_json"])
        self.assertIn("brand=伊利", row["reason"])
        self.assertIn("cat=乳品乳饮", row["reason"])

        # Same deal, punctuation/whitespace/short-link changed -> short-window dedup
        second = dict(TEMPLATE)
        second["content"] = "伊利纯牛奶250ml×24盒 好价39.9元 https://u.jd.com/DIFFERENT"
        second["time"] = "11:23:00"
        r2 = self.client.post("/webhook/xianbao", json=second, headers=self.headers)
        self.assertEqual(r2.status_code, 200)
        self.assertEqual(r2.json()["deduped"], True)
        self.assertNotEqual(r2.json()["event_id"], body1["event_id"])
        rows = self._rows()
        self.assertEqual(len(rows), 2)
        self.assertEqual(rows[1]["decision"], "dropped_dedup")
        self.assertTrue(rows[1]["reason"].startswith("dedup_hit:raw:"))

        # Hard blacklist -> dropped_rule with matched terms recorded
        bad = {
            "title": "【临期清仓】三全水饺 试吃装",
            "content": "临期特卖，新人专享价",
            "summary": "临期特卖，新人专享价",
            "category_raw": "好单线报-食品饮料-冷冻预制菜",
        }
        r3 = self.client.post("/webhook/xianbao", json=bad, headers=self.headers)
        self.assertEqual(r3.status_code, 200)
        self.assertEqual(r3.json()["deduped"], False)
        rows = self._rows()
        self.assertEqual(rows[2]["decision"], "dropped_rule")
        self.assertEqual(rows[2]["reason"], "blacklist:新人专享,临期,试吃")

        # A repeat of a blacklisted item within the window is still logged, as dropped_dedup
        r4 = self.client.post("/webhook/xianbao", json=bad, headers=self.headers)
        self.assertEqual(r4.status_code, 200)
        self.assertEqual(r4.json()["deduped"], True)
        rows = self._rows()
        self.assertEqual(rows[3]["decision"], "dropped_dedup")

    def test_form_and_non_json_and_missing_fields(self) -> None:
        r1 = self.client.post(
            "/webhook/xianbao",
            data={
                "title": "海天味极鲜酱油 500ml",
                "content": "海天酱油好价 9.9 元",
                "category_raw": "好单线报-食品饮料-调味酱料",
                "price_raw": "9.9",
                "unexpected": "extra-value",
            },
            headers=self.headers,
        )
        self.assertEqual(r1.status_code, 200)
        self.assertEqual(r1.json()["deduped"], False)

        r2 = self.client.post(
            "/webhook/xianbao",
            content="早餐 包子 好价 9.9 元 https://example.com/a?b=1".encode("utf-8"),
            headers={**self.headers, "Content-Type": "text/plain; charset=utf-8"},
        )
        self.assertEqual(r2.status_code, 200)
        self.assertEqual(r2.json()["deduped"], False)

        r3 = self.client.post(
            "/webhook/xianbao",
            content="title=%E5%8F%AA%E6%9C%89%E6%A0%87%E9%A2%98".encode("ascii"),
            headers={**self.headers, "Content-Type": "application/x-www-form-urlencoded"},
        )
        self.assertEqual(r3.status_code, 200)

        r4 = self.client.post(
            "/webhook/xianbao",
            json={"title": 123, "price_raw": 39.9, "whatever": {"x": 1}, "url": None},
            headers=self.headers,
        )
        self.assertEqual(r4.status_code, 200)

        r5 = self.client.post("/webhook/xianbao", json={}, headers=self.headers)
        self.assertEqual(r5.status_code, 200)

        rows = self._rows()
        self.assertEqual(len(rows), 5)
        self.assertEqual(rows[0]["decision"], "sampled")
        self.assertIn("brand=海天", rows[0]["reason"])
        self.assertIn("unexpected=extra-value", rows[0]["raw_payload"])
        self.assertIn("title=%E5", rows[2]["raw_payload"])

    def test_dedup_window_expiry_and_dry_run_false(self) -> None:
        db_path = self.settings.db_path
        rules = load_rules(RULES_EXAMPLE)
        deal = parse_xianbao_payload(TEMPLATE, raw_text="{}")
        key = build_fingerprint_key(deal.title, deal.content, deal.summary, deal.price_raw, fallback_url=deal.url)
        pf = evaluate(deal, rules)
        now = 1_800_000_000

        first = ingest_event(db_path, deal=deal, prefilter=pf, dedup_key=key, window_seconds=1200, dry_run=True, now=now)
        self.assertEqual(first.decision, "sampled")
        self.assertFalse(first.deduped)

        dup = ingest_event(db_path, deal=deal, prefilter=pf, dedup_key=key, window_seconds=1200, dry_run=True, now=now + 1199)
        self.assertEqual(dup.decision, "dropped_dedup")
        self.assertTrue(dup.deduped)

        expired = ingest_event(db_path, deal=deal, prefilter=pf, dedup_key=key, window_seconds=1200, dry_run=True, now=now + 1200)
        self.assertEqual(expired.decision, "sampled")
        self.assertFalse(expired.deduped)

        accepted = ingest_event(db_path, deal=deal, prefilter=pf, dedup_key=key, window_seconds=1200, dry_run=False, now=now + 5000)
        self.assertEqual(accepted.decision, "accepted")
        self.assertIn("phase1_no_push", accepted.reason)

    def test_repricing_and_spec_changes_via_webhook(self) -> None:
        base = {
            "title": "维达抽纸 3层100抽*24包",
            "content": "",
            "summary": "京东自营 整箱装",
            "category_raw": "值得买-家居日用-京东",
            "price_raw": "29.9",
            "url": "https://www.smzdm.com/p/1",
        }
        r1 = self.client.post("/webhook/xianbao", json=base, headers=self.headers)
        self.assertEqual(r1.status_code, 200)
        self.assertFalse(r1.json()["deduped"])

        # identical title/content/summary, price drops 29.9 -> 19.9 => must NOT dedup
        cheaper = dict(base, price_raw="19.9", url="https://www.smzdm.com/p/2")
        r2 = self.client.post("/webhook/xianbao", json=cheaper, headers=self.headers)
        self.assertEqual(r2.status_code, 200)
        self.assertFalse(r2.json()["deduped"])

        # exact original repost is still deduped
        r3 = self.client.post("/webhook/xianbao", json=base, headers=self.headers)
        self.assertTrue(r3.json()["deduped"])

        rows = self._rows()
        self.assertEqual([row["decision"] for row in rows], ["sampled", "sampled", "dropped_dedup"])
        self.assertEqual(rows[0]["source"], "xianbao_zdm")

        # spec / price / quantity variants must not collide with each other
        pairs = [
            (
                {"title": "鲁花花生油 1.8L", "content": "", "price_raw": "39.9"},
                {"title": "鲁花花生油 18L", "content": "", "price_raw": "39.9"},
            ),
            (
                {"title": "某品牌零食", "content": "到手价 9.9元", "price_raw": "9.9"},
                {"title": "某品牌零食", "content": "到手价 99元", "price_raw": "99"},
            ),
            (
                {"title": "三全水饺 500g×2袋", "content": "", "price_raw": "29.9"},
                {"title": "三全水饺 500g×3袋", "content": "", "price_raw": "29.9"},
            ),
        ]
        for first, second in pairs:
            with self.subTest(first=first["title"], second=second["title"]):
                a = self.client.post("/webhook/xianbao", json=first, headers=self.headers)
                b = self.client.post("/webhook/xianbao", json=second, headers=self.headers)
                self.assertEqual(a.status_code, 200)
                self.assertEqual(b.status_code, 200)
                self.assertFalse(a.json()["deduped"])
                self.assertFalse(b.json()["deduped"])
        rows = self._rows()
        self.assertEqual(sum(1 for row in rows if row["decision"] == "dropped_dedup"), 1)

    def test_summary_blacklist_negation_and_source_via_webhook(self) -> None:
        cases = [
            (
                {
                    "title": "伊利纯牛奶 250ml*24盒",
                    "content": "好价 39.9 元",
                    "summary": "新人专享价，限首单",
                    "category_raw": "值得买-食品饮料-京东",
                    "price_raw": "39.9",
                    "url": "https://www.smzdm.com/p/10",
                },
                "dropped_rule",
                "xianbao_zdm",
                "blacklist:新人专享",
            ),
            (
                {
                    "title": "金龙鱼 非转基因玉米油 5L",
                    "content": "非转基因玉米油好价",
                    "summary": "非转基因",
                    "category_raw": "好单线报-食品饮料-米面粮油",
                    "price_raw": "59.9",
                },
                "sampled",
                "xianbao_haodan",
                "negated=转基因",
            ),
            (
                {"title": "三全水饺 500g 非临期", "content": "非临期好价", "summary": "非临期", "price_raw": "19.9"},
                "sampled",
                "xianbao_unknown",
                "negated=临期",
            ),
            (
                {"title": "临期清仓 水饺 500g", "content": "临期特价", "summary": "临期", "price_raw": "9.9"},
                "dropped_rule",
                "xianbao_unknown",
                "blacklist:临期",
            ),
            (
                {
                    "title": "非转基因，但临期清仓",
                    "content": "非转基因玉米油",
                    "summary": "临期清仓",
                    "price_raw": "19.9",
                },
                "dropped_rule",
                "xianbao_unknown",
                "blacklist:临期",
            ),
            (
                {
                    "title": "非转基因玉米油 5L，另含转基因大豆油",
                    "content": "非转基因",
                    "summary": "转基因",
                    "price_raw": "39.9",
                },
                "sampled",
                "xianbao_unknown",
                "defer=转基因",
            ),
        ]
        for payload, expected_decision, expected_source, expected_reason_part in cases:
            with self.subTest(title=payload["title"]):
                r = self.client.post("/webhook/xianbao", json=payload, headers=self.headers)
                self.assertEqual(r.status_code, 200)
                self.assertFalse(r.json()["deduped"])
                row = self._rows()[-1]
                self.assertEqual(row["decision"], expected_decision)
                self.assertEqual(row["source"], expected_source)
                self.assertIn(expected_reason_part, row["reason"])

    def test_healthz(self) -> None:
        r = self.client.get("/healthz")
        self.assertEqual(r.status_code, 200)
        data = r.json()
        self.assertEqual(data["status"], "ok")
        self.assertEqual(data["phase"], "phase3.2")
        self.assertEqual(data["version"], "1.1.33")
        self.assertEqual(data["db"], {"ok": True, "journal_mode": "wal"})
        self.assertTrue(data["dry_run"])
        self.assertFalse(data["telegram"]["configured"])
        self.assertIn("uptime_seconds", data)
        self.assertIn("llm", data)
        self.assertFalse(data["llm"]["configured"])
        self.assertEqual(data["llm"]["daily_cap"], 10)
        self.assertIn("heartbeat", data)
        for key in (
            "last_inbound_ts", "last_notify_success_ts", "last_product_delivered_ts",
            "failure_count", "next_retry_ts",
        ):
            self.assertIn(key, data["heartbeat"])
        for key in (
            "last_parse_ok_ts", "parse_ok_1h", "parse_fail_1h", "budget_skips_today",
            "last_product_delivered_ts",
        ):
            self.assertIn(key, data)

    def test_status_counts_and_cleanup(self) -> None:
        now = 1_800_000_000
        rules = load_rules(RULES_EXAMPLE)
        good = parse_xianbao_payload(TEMPLATE, raw_text="{}")
        bad = parse_xianbao_payload({"title": "临期牛奶 试吃", "content": "临期"}, raw_text="{}")
        old = parse_xianbao_payload({"title": "很久以前的样本", "content": "旧数据"}, raw_text="{}")

        def put(deal, ts):
            return ingest_event(
                self.settings.db_path,
                deal=deal,
                prefilter=evaluate(deal, rules),
                dedup_key=build_fingerprint_key(
                    deal.title, deal.content, deal.summary, deal.price_raw, fallback_url=deal.url
                ),
                window_seconds=1200,
                dry_run=True,
                now=ts,
            )

        put(good, now - 100)
        put(good, now - 50)  # dropped_dedup
        put(bad, now - 40)  # dropped_rule
        put(old, now - 15 * 86400)  # sampled, older than 14 days

        stats = get_status_counts(self.settings.db_path, now - 86400)
        self.assertEqual(stats["total"], 3)
        self.assertEqual(stats["deduped"], 1)
        self.assertEqual(stats["blocked"], 1)
        self.assertEqual(stats["sampled"], 1)
        self.assertEqual(stats["last_event_ts"], now - 40)
        self.assertEqual(get_last_event_ts(self.settings.db_path), now - 40)

        recent = get_recent_events(self.settings.db_path, 2)
        self.assertEqual(len(recent), 2)
        self.assertGreater(recent[0]["id"], recent[1]["id"])

        conn = connect(self.settings.db_path)
        try:
            conn.execute(
                "INSERT INTO alert_dedup(dedup_key, last_unit_price, last_pushed_at) VALUES('price:keepme', 1.0, ?)",
                (now - 30 * 86400,),
            )
        finally:
            conn.close()

        deleted_events, deleted_dedup = cleanup_old_events(
            self.settings.db_path, retention_days=14, dedup_retention_days=7, now=now
        )
        self.assertEqual(deleted_events, 1)
        self.assertEqual(deleted_dedup, 1)  # only the 15-day-old raw:* key
        conn = connect(self.settings.db_path)
        try:
            remaining_events = conn.execute("SELECT COUNT(*) FROM event_log").fetchone()[0]
            keys = {str(r[0]) for r in conn.execute("SELECT dedup_key FROM alert_dedup").fetchall()}
        finally:
            conn.close()
        self.assertEqual(remaining_events, 3)
        self.assertIn("price:keepme", keys)
        self.assertEqual(sum(1 for k in keys if k.startswith("raw:")), 2)


# ---------------------------------------------------------------------------
# Health / heartbeat
# ---------------------------------------------------------------------------
class HeartbeatTests(unittest.TestCase):
    def test_evaluate_heartbeat(self) -> None:
        started = 1_000_000
        gap = 86400
        d0 = evaluate_heartbeat(None, started, started + gap - 1, gap_seconds=gap)
        self.assertFalse(d0.should_alert)
        self.assertEqual(d0.reason, "ok")

        d1 = evaluate_heartbeat(None, started, started + gap, gap_seconds=gap)
        self.assertTrue(d1.should_alert)
        self.assertEqual(d1.silent_seconds, gap)

        alert_ts = started + gap
        d2 = evaluate_heartbeat(None, started, alert_ts + 3600, gap_seconds=gap, last_alert_ts=alert_ts)
        self.assertFalse(d2.should_alert)
        self.assertEqual(d2.reason, "cooldown")

        d3 = evaluate_heartbeat(None, started, alert_ts + 86400, gap_seconds=gap, last_alert_ts=alert_ts)
        self.assertTrue(d3.should_alert)

        recent = started + 2 * gap
        d4 = evaluate_heartbeat(recent, started, recent + 86399, gap_seconds=gap, last_alert_ts=alert_ts)
        self.assertFalse(d4.should_alert)
        d5 = evaluate_heartbeat(recent, started, recent + 86400, gap_seconds=gap, last_alert_ts=alert_ts)
        self.assertTrue(d5.should_alert)


# ---------------------------------------------------------------------------
# Phase 1.1 dedup timeline regression (controlled timestamps)
# ---------------------------------------------------------------------------
class DedupTimelineRegressionTests(TempDirMixin, unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = self.make_tempdir()
        self.db_path = str(self.tmp / "timeline.db")
        init_db(self.db_path)
        self.rules = load_rules(RULES_EXAMPLE)

    def _ingest(self, payload: dict, ts: int):
        deal = parse_xianbao_payload(payload, raw_text=json.dumps(payload, ensure_ascii=False))
        return ingest_event(
            self.db_path,
            deal=deal,
            prefilter=evaluate(deal, self.rules),
            dedup_key=build_fingerprint_key(
                deal.title, deal.content, deal.summary, deal.price_raw, fallback_url=deal.url
            ),
            window_seconds=1200,
            dry_run=True,
            now=ts,
        )

    def test_price_drop_after_5_minutes_not_deduped_but_original_repost_is(self) -> None:
        t0 = 1_800_000_000
        base = {
            "title": "维达抽纸 3层100抽*24包",
            "content": "",
            "summary": "京东自营 整箱装",
            "category_raw": "值得买-家居日用-京东",
            "price_raw": "29.9",
            "url": "https://www.smzdm.com/p/1",
        }
        first = self._ingest(base, t0)
        self.assertEqual(first.decision, "sampled")
        self.assertFalse(first.deduped)

        # 5 minutes later: same title, empty content, same summary, price 29.9 -> 19.9
        cheaper = self._ingest(dict(base, price_raw="19.9", url="https://www.smzdm.com/p/2"), t0 + 300)
        self.assertEqual(cheaper.decision, "sampled")
        self.assertFalse(cheaper.deduped)

        # original price repost is still an exact repost within the 20-min window
        original_again = self._ingest(base, t0 + 360)
        self.assertEqual(original_again.decision, "dropped_dedup")
        self.assertTrue(original_again.deduped)

        # repeated new price is also deduped (same title/content/summary/price)
        cheaper_again = self._ingest(dict(base, price_raw="19.9", url="https://www.smzdm.com/p/3"), t0 + 400)
        self.assertEqual(cheaper_again.decision, "dropped_dedup")
        self.assertTrue(cheaper_again.deduped)

        # dedup hits do not refresh the original window; after 20 minutes it samples again
        expired = self._ingest(base, t0 + 1200)
        self.assertEqual(expired.decision, "sampled")
        self.assertFalse(expired.deduped)

    def test_spec_variants_never_collide_in_pipeline(self) -> None:
        t0 = 1_800_000_000
        pairs = [
            ({"title": "花生油 1.8L", "content": "", "price_raw": ""},
             {"title": "花生油 18L", "content": "", "price_raw": ""}),
            ({"title": "今日好价", "content": "9.9元", "price_raw": "9.9"},
             {"title": "今日好价", "content": "99元", "price_raw": "99"}),
            ({"title": "水饺 500g×2", "content": "", "price_raw": ""},
             {"title": "水饺 500g×3", "content": "", "price_raw": ""}),
        ]
        for index, (first_payload, second_payload) in enumerate(pairs):
            with self.subTest(pair=index):
                base_ts = t0 + index * 5000
                first = self._ingest(first_payload, base_ts)
                second = self._ingest(second_payload, base_ts + 60)
                self.assertEqual(first.decision, "sampled")
                self.assertEqual(second.decision, "sampled")
                self.assertFalse(second.deduped)
                # same payload again still dedups
                again = self._ingest(second_payload, base_ts + 90)
                self.assertEqual(again.decision, "dropped_dedup")


# ---------------------------------------------------------------------------
# Phase 1.1 heartbeat retry regression
# ---------------------------------------------------------------------------
class FakeSender:
    def __init__(self, results: list) -> None:
        self.results = list(results)
        self.calls: list[str] = []

    async def send_message(self, text: str) -> bool:
        self.calls.append(text)
        item = self.results.pop(0) if self.results else True
        if isinstance(item, BaseException):
            raise item
        return bool(item)


class HeartbeatMonitorTests(unittest.IsolatedAsyncioTestCase):
    GAP = HEARTBEAT_GAP_SECONDS
    COOLDOWN = HEARTBEAT_ALERT_COOLDOWN_SECONDS

    def test_retry_delay_sequence(self) -> None:
        self.assertEqual(retry_delay_seconds(0), 0)
        self.assertEqual(retry_delay_seconds(1), 300)
        self.assertEqual(retry_delay_seconds(2), 900)
        self.assertEqual(retry_delay_seconds(3), 1800)
        self.assertEqual(retry_delay_seconds(4), 1800)

    async def test_failed_alert_retries_short_backoff_then_cooldown(self) -> None:
        started = 1_000_000
        sender = FakeSender([False, False, False, False, True, True])
        mon = HeartbeatMonitor(":memory:", started, sender=sender)
        t0 = started + self.GAP

        # first attempt fails: must NOT enter 24h cooldown
        r = await mon.tick(now=t0, last_inbound_ts=None)
        self.assertEqual(r.action, "alert_failed")
        self.assertEqual(r.retry_delay_seconds, 300)
        self.assertEqual(mon.state.failure_count, 1)
        self.assertIsNone(mon.state.last_notify_success_ts)
        self.assertEqual(mon.state.next_retry_ts, t0 + 300)
        self.assertEqual(len(sender.calls), 1)
        self.assertIn("断流告警", sender.calls[0])

        # 1 second before the 5-minute retry: no send
        r = await mon.tick(now=t0 + 299, last_inbound_ts=None)
        self.assertEqual(r.action, "retry_wait")
        self.assertEqual(len(sender.calls), 1)

        # retry #2 after 5m fails -> next retry after 15m
        t2 = t0 + 300
        r = await mon.tick(now=t2, last_inbound_ts=None)
        self.assertEqual(r.action, "alert_failed")
        self.assertEqual(r.retry_delay_seconds, 900)
        self.assertEqual(mon.state.failure_count, 2)
        self.assertEqual(mon.state.next_retry_ts, t2 + 900)
        self.assertEqual(len(sender.calls), 2)
        self.assertIsNone(mon.state.last_notify_success_ts)

        # retry #3 after 15m fails -> next retry after 30m
        t3 = t2 + 900
        r = await mon.tick(now=t3, last_inbound_ts=None)
        self.assertEqual(r.action, "alert_failed")
        self.assertEqual(r.retry_delay_seconds, 1800)
        self.assertEqual(mon.state.next_retry_ts, t3 + 1800)
        self.assertEqual(len(sender.calls), 3)

        # retry #4 after 30m fails -> stays capped at 30m
        t4 = t3 + 1800
        r = await mon.tick(now=t4, last_inbound_ts=None)
        self.assertEqual(r.action, "alert_failed")
        self.assertEqual(r.retry_delay_seconds, 1800)
        self.assertEqual(mon.state.next_retry_ts, t4 + 1800)
        self.assertEqual(len(sender.calls), 4)

        # retry #5 succeeds -> only now start the 24h cooldown
        t5 = t4 + 1800
        r = await mon.tick(now=t5, last_inbound_ts=None)
        self.assertEqual(r.action, "alert_sent")
        self.assertTrue(r.success)
        self.assertEqual(mon.state.failure_count, 0)
        self.assertIsNone(mon.state.next_retry_ts)
        self.assertEqual(mon.state.last_error, "")
        self.assertEqual(mon.state.last_notify_success_ts, t5)
        self.assertEqual(len(sender.calls), 5)

        # silent within cooldown: no send
        r = await mon.tick(now=t5 + 60, last_inbound_ts=None)
        self.assertEqual(r.action, "cooldown")
        r = await mon.tick(now=t5 + self.COOLDOWN - 1, last_inbound_ts=None)
        self.assertEqual(r.action, "cooldown")
        self.assertEqual(len(sender.calls), 5)

        # cooldown elapsed and still silent -> alert allowed again
        r = await mon.tick(now=t5 + self.COOLDOWN, last_inbound_ts=None)
        self.assertEqual(r.action, "alert_sent")
        self.assertEqual(len(sender.calls), 6)
        self.assertEqual(mon.state.last_notify_success_ts, t5 + self.COOLDOWN)

    async def test_recovery_cancels_pending_retry(self) -> None:
        started = 1_000_000
        sender = FakeSender([False, False, True])
        mon = HeartbeatMonitor(":memory:", started, sender=sender)
        t0 = started + self.GAP

        r = await mon.tick(now=t0, last_inbound_ts=None)
        self.assertEqual(r.action, "alert_failed")
        self.assertEqual(mon.state.next_retry_ts, t0 + 300)
        self.assertEqual(mon.state.failure_count, 1)

        # fresh inbound arrives before retry -> cancel pending stale alert
        inbound = t0 + 60
        r = await mon.tick(now=inbound, last_inbound_ts=inbound)
        self.assertEqual(r.action, "recovered")
        self.assertEqual(mon.state.failure_count, 0)
        self.assertIsNone(mon.state.next_retry_ts)
        self.assertFalse(mon.state.alert_active)
        self.assertEqual(mon.state.last_inbound_ts, inbound)
        self.assertEqual(len(sender.calls), 1)

        # old retry time passes: DB still reports inbound, no retry is sent
        r = await mon.tick(now=t0 + 300, last_inbound_ts=inbound)
        self.assertEqual(r.action, "ok")
        self.assertEqual(len(sender.calls), 1)

        # 24h after the new inbound, silence triggers again; fail once then recover again
        t_next = inbound + self.GAP
        r = await mon.tick(now=t_next, last_inbound_ts=inbound)
        self.assertEqual(r.action, "alert_failed")
        self.assertEqual(mon.state.next_retry_ts, t_next + 300)
        self.assertEqual(len(sender.calls), 2)

        inbound2 = t_next + 100
        r = await mon.tick(now=inbound2, last_inbound_ts=inbound2)
        self.assertEqual(r.action, "recovered")
        self.assertIsNone(mon.state.next_retry_ts)
        self.assertEqual(mon.state.last_inbound_ts, inbound2)
        r = await mon.tick(now=t_next + 300, last_inbound_ts=inbound2)
        self.assertEqual(r.action, "ok")
        self.assertEqual(len(sender.calls), 2)

    async def test_sender_exception_is_failure_and_success_starts_cooldown(self) -> None:
        started = 2_000_000
        sender = FakeSender([RuntimeError("network down"), True])
        mon = HeartbeatMonitor(":memory:", started, sender=sender)
        t0 = started + self.GAP

        r = await mon.tick(now=t0, last_inbound_ts=None)
        self.assertEqual(r.action, "alert_failed")
        self.assertIn("network down", mon.state.last_error)
        self.assertEqual(mon.state.next_retry_ts, t0 + 300)
        self.assertIsNone(mon.state.last_notify_success_ts)

        r = await mon.tick(now=t0 + 300, last_inbound_ts=None)
        self.assertEqual(r.action, "alert_sent")
        self.assertEqual(mon.state.last_notify_success_ts, t0 + 300)
        self.assertEqual(mon.state.last_error, "")

        r = await mon.tick(now=t0 + 360, last_inbound_ts=None)
        self.assertEqual(r.action, "cooldown")

    async def test_note_notify_success_and_snapshot(self) -> None:
        mon = HeartbeatMonitor(":memory:", 1000, clock=lambda: 5000)
        self.assertIsNone(mon.last_notify_success_ts)
        mon.note_notify_success()
        self.assertEqual(mon.last_notify_success_ts, 5000)
        snap = mon.snapshot()
        self.assertEqual(snap["last_notify_success_ts"], 5000)
        self.assertIn("last_inbound_ts", snap)


# ---------------------------------------------------------------------------
# Telegram helpers + command handling (no real network)
# ---------------------------------------------------------------------------
class TelegramHelperTests(TempDirMixin, unittest.IsolatedAsyncioTestCase):
    def test_parse_recent_arg(self) -> None:
        self.assertEqual(parse_recent_arg([]), 5)
        self.assertEqual(parse_recent_arg(["3"]), 3)
        self.assertEqual(parse_recent_arg(["10"]), 10)
        self.assertEqual(parse_recent_arg(["50"]), 10)
        self.assertEqual(parse_recent_arg(["0"]), 5)
        self.assertEqual(parse_recent_arg(["-2"]), 5)
        self.assertEqual(parse_recent_arg(["abc"]), 5)

    def test_parse_user_command(self) -> None:
        self.assertEqual(parse_user_command("状态"), ("status", []))
        self.assertEqual(parse_user_command("/status@my_bot"), ("status", []))
        self.assertEqual(parse_user_command("帮助"), ("help", []))
        self.assertEqual(parse_user_command("菜单"), ("help", []))
        self.assertEqual(parse_user_command("/help"), ("help", []))
        self.assertEqual(parse_user_command("最近 3"), ("recent", ["3"]))
        self.assertEqual(parse_user_command("最近"), ("recent", []))
        self.assertEqual(parse_user_command("/recent 10"), ("recent", ["10"]))
        self.assertEqual(parse_user_command("拉黑 漫花"), ("block", ["漫花"]))
        self.assertEqual(parse_user_command("拉黑 需 要 词"), ("block", ["需 要 词"]))
        self.assertEqual(parse_user_command("/block 漫花"), ("block", ["漫花"]))
        self.assertEqual(parse_user_command("黑名单"), ("blocks", []))
        self.assertEqual(parse_user_command("/blocks"), ("blocks", []))
        self.assertEqual(parse_user_command("解封 漫花"), ("unblock", ["漫花"]))
        self.assertEqual(parse_user_command("/unblock 漫花"), ("unblock", ["漫花"]))
        self.assertEqual(parse_user_command("/ping"), ("ping", []))
        self.assertEqual(parse_user_command("hello"), None)
        self.assertEqual(parse_user_command("/unknown"), ("unknown", []))

    def test_format_uptime_and_status(self) -> None:
        self.assertEqual(format_uptime(0), "00:00:00")
        self.assertEqual(format_uptime(3661), "01:01:01")
        self.assertEqual(format_uptime(86400 + 2 * 3600 + 3 * 60 + 4), "1 天 02:03:04")
        text = format_status_message(
            stats={
                "total_24h": 12,
                "gate_24h": 4,
                "other_local_24h": 2,
                "llm_drop_24h": 1,
                "ledger_today": 3,
                "ledger_total": 20,
                "sent_today": 2,
                "pending_queue": 1,
                "last_event_ts": 1_800_000_000,
            },
            uptime_seconds=3661,
            dry_run=True,
            db_ok=True,
            journal_mode="wal",
            last_notify_success_ts=1_800_000_100,
            llm_configured=True,
            llm_calls=25,
            daily_llm_cap=600,
        )
        for needle in (
            "deal-monitor 运行状态",
            "运行模式",
            "干跑采样",
            "运行时长：01:01:01",
            "DeepSeek：已配置",
            "25",
            "600",
            "收信：12 条",
            "本地门禁拦截：4 条",
            "今日已入账：3 笔",
            "账本总样本：20 笔",
            "今日已推送：2 条",
            "队列待发：1 条",
            "最近成功入站时间：",
            "最近通知成功时间：",
            "SQLite：正常",
        ):
            self.assertIn(needle, text)
        for banned in ("sampled", "dropped_", "prefilter:", "xianbao_zdm", "DRY_RUN"):
            self.assertNotIn(banned, text)
        notify_line = next(line for line in text.splitlines() if line.startswith("最近通知成功时间："))
        self.assertNotIn("暂无", notify_line)
        no_notify = format_status_message(
            stats={
                "total_24h": 0,
                "gate_24h": 0,
                "other_local_24h": 0,
                "llm_drop_24h": 0,
                "ledger_today": 0,
                "ledger_total": 0,
                "sent_today": 0,
                "pending_queue": 0,
                "last_event_ts": None,
            },
            uptime_seconds=1,
            dry_run=False,
            db_ok=True,
            journal_mode="wal",
            llm_configured=False,
            llm_calls=0,
            daily_llm_cap=600,
        )
        self.assertIn("实时响铃推送", no_notify)
        self.assertIn("DeepSeek：未配置", no_notify)
        self.assertIn("最近成功入站时间：暂无", no_notify)
        self.assertIn("最近通知成功时间：暂无", no_notify)

    def test_format_recent_pretty_chinese_html(self) -> None:
        rows = [
            {
                "source": "xianbao_zdm",
                "raw_title": "洁柔 抽纸 <3层>",
                "raw_payload": json.dumps(
                    {"title": "洁柔 抽纸 <3层>", "price_raw": "27.91", "url": "https://u.jd.com/x?a=1&b=2"},
                    ensure_ascii=False,
                ),
                "decision": "sampled",
                "reason": "prefilter:cat=纸品",
                "created_at": 1_800_000_000,
            },
            {
                "source": "xianbao_haodan",
                "raw_title": "维达抽纸",
                "raw_payload": json.dumps(
                    {"title": "维达抽纸", "price_raw": "7.37", "url": "http://new.xianbao.fun/haodan/1.html"},
                    ensure_ascii=False,
                ),
                "decision": "analyzed",
                "reason": "tier=hot",
                "created_at": 1_800_000_100,
            },
        ]
        text = format_recent_message(rows)
        self.assertIn("最近入站好价", text)
        self.assertIn('<a href="https://u.jd.com/x?a=1&amp;b=2">洁柔 抽纸 &lt;3层&gt;</a>', text)
        self.assertIn("<b>¥27.91</b>", text)
        self.assertIn("来源：值得买", text)
        self.assertIn("来源：好单", text)
        self.assertEqual(text.count("\n\n"), 2)
        for banned in ("sampled", "analyzed", "xianbao_zdm", "prefilter:", "分类：", "原因："):
            self.assertNotIn(banned, text)
        self.assertEqual(format_recent_message([]), "📭 暂无入站好价。")

    async def test_set_my_commands_registers_chinese_menu(self) -> None:
        tmp = self.make_tempdir()
        bot = TelegramBot(
            token="123456:FAKE-TOKEN",
            allowed_chat_id=42,
            proxy="",
            db_path=str(tmp / "menu.db"),
            dry_run=True,
            started_at=0,
        )
        await bot._client.aclose()
        captured: list[dict] = []

        def handler(request: httpx.Request) -> httpx.Response:
            captured.append({"url": str(request.url), "body": json.loads(request.content.decode("utf-8"))})
            return httpx.Response(200, json={"ok": True, "result": True})

        bot._client = httpx.AsyncClient(transport=httpx.MockTransport(handler), timeout=5.0)
        try:
            await bot._set_my_commands()
        finally:
            await bot.stop()
        self.assertEqual(len(captured), 1)
        self.assertTrue(captured[0]["url"].endswith("/setMyCommands"))
        commands = captured[0]["body"]["commands"]
        names = [c["command"] for c in commands]
        self.assertEqual(
            names,
            [
                "help", "hot", "search", "watch", "watches", "unwatch",
                "coupon", "recent", "today", "price",
                "buy", "bought", "report", "low", "mute", "normal", "block",
                "blocks", "unblock", "ops", "status", "reload", "ping",
            ],
        )
        joined = "".join(c["description"] for c in commands)
        for word in ("帮助", "运行状态", "拉黑", "黑名单", "解封", "北京时间", "关注"):
            self.assertIn(word, joined)

    async def test_send_message_returns_explicit_bool_with_mock_transport(self) -> None:
        tmp = self.make_tempdir()
        bot = TelegramBot(
            token="123456:FAKE-TOKEN",
            allowed_chat_id=42,
            proxy="",
            db_path=str(tmp / "send.db"),
            dry_run=True,
            started_at=0,
        )
        await bot._client.aclose()
        responses = [
            httpx.Response(200, json={"ok": True, "result": {"message_id": 1}}),
            httpx.Response(400, json={"ok": False, "description": "Bad Request"}),
            httpx.Response(200, json={"ok": False, "description": "blocked by user"}),
            httpx.Response(200, text="not-json"),
        ]
        captured: list[dict] = []

        def handler(request: httpx.Request) -> httpx.Response:
            captured.append(json.loads(request.content.decode("utf-8")))
            return responses.pop(0) if responses else httpx.Response(200, json={"ok": True})

        bot._client = httpx.AsyncClient(transport=httpx.MockTransport(handler), timeout=5.0)
        try:
            self.assertTrue(
                await bot.send_message(
                    "ok", reply_markup={"inline_keyboard": [[{"text": "🔗 直达链接", "url": "https://example.com"}]]}
                )
            )
            self.assertEqual(captured[0]["parse_mode"], "HTML")
            self.assertFalse(captured[0]["disable_notification"])
            self.assertIn("reply_markup", captured[0])
            self.assertIn("disable_web_page_preview", captured[0])
            self.assertFalse(await bot.send_message("http 400"))
            self.assertFalse(await bot.send_message("ok false"))
            self.assertFalse(await bot.send_message("bad json"))
        finally:
            await bot._client.aclose()

        def boom(request: httpx.Request) -> httpx.Response:
            raise httpx.ConnectError("network down", request=request)

        bot._client = httpx.AsyncClient(transport=httpx.MockTransport(boom), timeout=5.0)
        try:
            self.assertFalse(await bot.send_message("network error"))
        finally:
            await bot.stop()

    async def test_startup_self_check_updates_notify_success(self) -> None:
        tmp = self.make_tempdir()
        db_path = str(tmp / "startup.db")
        init_db(db_path)
        monitor = HeartbeatMonitor(db_path, 1000, clock=lambda: 123456)
        bot = TelegramBot(
            token="123456:FAKE-TOKEN",
            allowed_chat_id=42,
            proxy="",
            db_path=db_path,
            dry_run=True,
            started_at=1000,
            heartbeat=monitor,
        )
        sent: list[str] = []
        menu_calls = 0

        async def fake_send(text: str, **kwargs: object) -> bool:
            sent.append(text)
            return True

        async def fake_menu() -> None:
            nonlocal menu_calls
            menu_calls += 1

        async def fake_poll() -> None:
            return None

        bot.send_message = fake_send  # type: ignore[method-assign]
        bot._set_my_commands = fake_menu  # type: ignore[method-assign]
        bot._poll_loop = fake_poll  # type: ignore[method-assign]
        try:
            await bot._run()
            self.assertEqual(menu_calls, 1)
            self.assertEqual(sent, [bot.startup_text])
            self.assertIn("v1.1.33", bot.startup_text)
            self.assertEqual(monitor.last_notify_success_ts, 123456)
        finally:
            await bot.stop()

    async def test_bot_strict_auth_and_commands(self) -> None:
        tmp = self.make_tempdir()
        db_path = str(tmp / "bot.db")
        init_db(db_path)
        rules = load_rules(RULES_EXAMPLE)
        deal = parse_xianbao_payload(TEMPLATE, raw_text=json.dumps(TEMPLATE, ensure_ascii=False))
        ingest_event(
            db_path,
            deal=deal,
            prefilter=evaluate(deal, rules),
            dedup_key=build_fingerprint_key(
                deal.title, deal.content, deal.summary, deal.price_raw, fallback_url=deal.url
            ),
            window_seconds=1200,
            dry_run=True,
            now=int(time.time()) - 10,
        )

        started_at = int(time.time()) - 100
        monitor = HeartbeatMonitor(db_path, started_at, clock=lambda: 1_800_000_000)
        monitor.note_notify_success(1_800_000_000)
        bot = TelegramBot(
            token="123456:FAKE-TOKEN",
            allowed_chat_id=42,
            proxy="",
            db_path=db_path,
            dry_run=True,
            started_at=started_at,
            heartbeat=monitor,
            daily_llm_cap=600,
            llm_configured=False,
        )
        sent: list[str] = []

        async def fake_send(text: str, **kwargs: object) -> bool:
            sent.append(text)
            return True

        bot.send_message = fake_send  # type: ignore[method-assign]
        try:
            # Disallowed chat -> silently ignored (even block command)
            await bot._handle_update({"update_id": 1, "message": {"chat": {"id": 999}, "text": "拉黑 漫花"}})
            self.assertEqual(sent, [])
            self.assertEqual(list_dynamic_blocklist(db_path), [])
            await bot._handle_update({"message": {"chat": {"id": 42}, "text": "hello not a command"}})
            self.assertEqual(sent, [])

            await bot._handle_update({"update_id": 2, "message": {"chat": {"id": 42}, "text": "/ping"}})
            self.assertIn("pong", sent[-1])
            self.assertIn("北京时间", sent[-1])

            # Direct Chinese trigger
            await bot._handle_update(
                {"update_id": 3, "message": {"chat": {"id": 42}, "text": "状态"}}
            )
            self.assertIn("deal-monitor 运行状态", sent[-1])
            self.assertIn("收信：1 条", sent[-1])
            self.assertIn("今日已入账：0 笔", sent[-1])
            self.assertIn("DeepSeek：未配置", sent[-1])
            self.assertIn("0</b> / 600", sent[-1])
            self.assertIn("最近成功入站时间：", sent[-1])
            self.assertIn("最近通知成功时间：", sent[-1])
            notify_line = next(line for line in sent[-1].splitlines() if line.startswith("最近通知成功时间："))
            self.assertNotIn("暂无", notify_line)

            await bot._handle_update({"update_id": 4, "message": {"chat": {"id": 42}, "text": "最近 5"}})
            self.assertIn("最近入站好价", sent[-1])
            self.assertIn(TEMPLATE["title"], sent[-1])
            self.assertIn("来源：好单", sent[-1])
            self.assertIn("<b>¥39.9</b>", sent[-1])

            # Chinese global blocklist flow
            await bot._handle_update({"update_id": 5, "message": {"chat": {"id": 42}, "text": "拉黑 漫花"}})
            self.assertIn("已加入全局黑名单", sent[-1])
            self.assertIn("漫花", sent[-1])
            self.assertEqual(list_dynamic_blocklist(db_path), ["漫花"])
            await bot._handle_update({"update_id": 6, "message": {"chat": {"id": 42}, "text": "黑名单"}})
            self.assertIn("当前动态黑名单", sent[-1])
            self.assertIn("漫花", sent[-1])
            await bot._handle_update({"update_id": 7, "message": {"chat": {"id": 42}, "text": "解封 漫花"}})
            self.assertIn("已移出动态黑名单", sent[-1])
            self.assertEqual(list_dynamic_blocklist(db_path), [])

            # slash block/unblock + help
            await bot._handle_update({"update_id": 8, "message": {"chat": {"id": 42}, "text": "/block 丝飘"}})
            self.assertEqual(list_dynamic_blocklist(db_path), ["丝飘"])
            await bot._handle_update({"update_id": 9, "message": {"chat": {"id": 42}, "text": "/blocks"}})
            self.assertIn("丝飘", sent[-1])
            await bot._handle_update({"update_id": 10, "message": {"chat": {"id": 42}, "text": "/unblock 丝飘"}})
            self.assertEqual(list_dynamic_blocklist(db_path), [])
            await bot._handle_update({"update_id": 11, "message": {"chat": {"id": 42}, "text": "/help"}})
            self.assertIn("deal-monitor 使用帮助", sent[-1])
            self.assertIn("拉黑 关键词", sent[-1])
            await bot._handle_update({"update_id": 12, "message": {"chat": {"id": 42}, "text": "/unknown"}})
            self.assertIn("暂不支持该指令", sent[-1])
            self.assertEqual(bot.startup_text, "✅ deal-monitor v1.1.33 已启动（实时监控 · 干跑采样模式）")

            joined = "\n".join(sent)
            for banned in ("sampled", "xianbao_zdm", "xianbao_haodan", "prefilter:", "dropped_", "reason="):
                self.assertNotIn(banned, joined)
        finally:
            await bot.stop()

if __name__ == "__main__":
    unittest.main()
