"""v1.1.35 synthetic regression tests: scored bypass for xianbao_zdm,
steal title brand deduplication, and empty 下单: buy-step cleanup.

All brands, products, rules and URLs in this file are synthetic fixtures.
"""
from __future__ import annotations

import unittest

import app
from app.config import RuleSet
from app.deal_validation import strip_empty_buy_step_stubs
from app.models import RawDeal
from app.steal_radar import (
    _dedupe_brand_prefix,
    _has_trigger_or_signal,
    build_steal_tg_html,
    is_radar_candidate,
)
from app.wecom import render_wecom_steal_card

SOURCE_URL = "https://new.xianbao.fun/haodan/900660001.html"


def _candidate(
    *,
    source: str = "xianbao_zdm",
    title: str = "示例牌 合成耳机 199元",
    snippet: str = "实付199元 下单1件",
    price_raw: str = "199",
) -> dict:
    return {
        "title": title,
        "snippet": snippet,
        "content": snippet,
        "summary": snippet,
        "source": source,
        "category_raw": "合成线报",
        "price_raw": price_raw,
        "history_low": "",
    }


def _raw_deal(**overrides) -> RawDeal:
    data = {
        "source": "xianbao_zdm",
        "title": "示例牌 合成耳机 199元",
        "summary": "实付199元 下单1件",
        "content": "实付199元 下单1件",
        "category_raw": "合成线报",
        "price_raw": "199",
        "history_low": "",
        "url": "https://www.smzdm.com/p/990660001/",
    }
    data.update(overrides)
    return RawDeal(**data)


def _alert(**overrides) -> dict:
    data = {
        "score": 8,
        "deal_type": "brand_steal",
        "brand": "示例牌",
        "item_name": "示例牌牙刷家庭装",
        "category_tag": "合成类",
        "price_highlight": "5元",
        "why_worth": "5元好价",
        "how_to_buy": "拍5件;拍5件实付6元;下单:",
        "source_label": "合成来源",
        "published_text": "刚刚",
    }
    data.update(overrides)
    return data


def _tg(alert: dict) -> str:
    return build_steal_tg_html(
        alert,
        {"source": "xianbao_zdm", "published_text": "刚刚"},
        source_url=SOURCE_URL,
    )


def _wx(alert: dict) -> dict:
    return render_wecom_steal_card(alert, url=SOURCE_URL)


class ScoredBypassSourceTests(unittest.TestCase):
    def test_xianbao_zdm_bypass_requires_scored_price_and_configured_source(self):
        candidate = _candidate()
        self.assertTrue(_has_trigger_or_signal(
            candidate,
            {"mode": "scored", "bypass_trigger_sources": ["xianbao_zdm"]},
        ))
        no_price = _candidate(
            title="示例牌 合成耳机 好价",
            snippet="很划算 下单1件",
            price_raw="",
        )
        self.assertFalse(_has_trigger_or_signal(
            no_price,
            {"mode": "scored", "bypass_trigger_sources": ["xianbao_zdm"]},
        ))
        self.assertFalse(_has_trigger_or_signal(
            candidate,
            {"mode": "strict", "bypass_trigger_sources": ["xianbao_zdm"]},
        ))
        self.assertFalse(_has_trigger_or_signal(
            candidate,
            {"mode": "scored", "bypass_trigger_sources": ["xianbao_haodan"]},
        ))

    def test_xianbao_zdm_bypass_still_enforces_hard_blacklist_exclusions_and_dead(self):
        rules = RuleSet.from_dict({
            "steal_radar": {
                "enabled": True, "mode": "scored",
                "bypass_trigger_sources": ["xianbao_zdm"],
            },
            "hard_blacklist": ["新客"],
            "global_product_exclusions": {"terms": ["屏蔽合成词"]},
        })
        deal = _raw_deal()
        self.assertTrue(is_radar_candidate(deal, rules, "dropped_gate"))
        self.assertFalse(is_radar_candidate(
            _raw_deal(summary="实付199元 限新客", content="实付199元 限新客"),
            rules, "dropped_gate",
        ))
        self.assertFalse(is_radar_candidate(
            _raw_deal(title="示例牌 屏蔽合成词 合成耳机 199元"),
            rules, "dropped_gate",
        ))
        self.assertFalse(is_radar_candidate(
            _raw_deal(title="示例牌 合成耳机 199元 已黄"),
            rules, "dropped_gate",
        ))


class StealBrandDedupeTests(unittest.TestCase):
    def test_tg_and_wecom_dedupe_brand_prefix_with_ascii_boundaries(self):
        cases = (
            ("示例牌", "示例牌牙刷家庭装", "🔥 囤货刚需｜示例牌牙刷家庭装"),
            ("示例牌", "软毛牙刷", "🔥 囤货刚需｜示例牌 软毛牙刷"),
            ("Alpha", "alpha 无线耳机", "🔥 囤货刚需｜alpha 无线耳机"),
            ("Ａｌｐｈａ", "alpha 无线耳机", "🔥 囤货刚需｜alpha 无线耳机"),
            ("A", "Apple 耳机", "🔥 囤货刚需｜A Apple 耳机"),
            ("Mi", "Mini 音箱", "🔥 囤货刚需｜Mi Mini 音箱"),
        )
        for brand, item, expected_title in cases:
            with self.subTest(brand=brand, item=item):
                self.assertEqual(
                    _dedupe_brand_prefix(brand, item),
                    expected_title.removeprefix("🔥 囤货刚需｜"),
                )
                tg = _tg(_alert(brand=brand, item_name=item))
                self.assertIn(f"<b>{expected_title}</b>", tg)
                self.assertNotIn("示例牌 示例牌", tg)
                wx = _wx(_alert(brand=brand, item_name=item))
                self.assertIsNotNone(wx)
                self.assertTrue(wx["title"].startswith("🔥 囤货刚需｜"))
                self.assertIn(expected_title.removeprefix("🔥 囤货刚需｜"), wx["title"])
                self.assertNotIn("示例牌 示例牌", wx["title"])

    def test_tg_and_wecom_clean_empty_xia_dan_stub_but_keep_content(self):
        in_stub = "拍5件;拍5件实付6元;下单:"
        self.assertEqual(strip_empty_buy_step_stubs(in_stub), "拍5件;拍5件实付6元")
        in_mixed = "领券:满109元减65元 加购: 下单:实付44.5元 订单截图(点击放大): 去购买:"
        self.assertEqual(
            strip_empty_buy_step_stubs(in_mixed),
            "领券:满109元减65元 下单:实付44.5元",
        )
        tg_stub = _tg(_alert(how_to_buy=in_stub))
        self.assertIn("<b>怎么买</b>：拍5件;拍5件实付6元", tg_stub)
        self.assertNotIn("下单:", tg_stub)
        wx_stub = _wx(_alert(how_to_buy=in_stub))
        self.assertIn("买法：拍5件;拍5件实付6元", wx_stub["description"])
        self.assertNotIn("下单:", wx_stub["description"])
        tg_mixed = _tg(_alert(how_to_buy=in_mixed))
        self.assertIn("领券:满109元减65元 下单:实付44.5元", tg_mixed)
        self.assertNotIn("加购:", tg_mixed)
        self.assertNotIn("订单截图", tg_mixed)
        wx_mixed = _wx(_alert(how_to_buy=in_mixed))
        self.assertIn("买法：领券:满109元减65元 下单:实付44.5元", wx_mixed["description"])
        self.assertNotIn("加购:", wx_mixed["description"])
        self.assertNotIn("去购买:", wx_mixed["description"])
        tg_empty = _tg(_alert(how_to_buy="加购:; 下单:"))
        self.assertNotIn("怎么买", tg_empty)
        wx_empty = _wx(_alert(how_to_buy="加购:; 下单:"))
        self.assertNotIn("买法：", wx_empty["description"])


class VersionTests(unittest.TestCase):
    def test_version(self):
        self.assertEqual(app.__version__, "1.1.37")


if __name__ == "__main__":
    unittest.main()
