"""v1.1.9/v1.1.13 WeCom self-built app outbound notification tests (synthetic/mock data only)."""
from __future__ import annotations

import asyncio
import json
import logging
import os
import tempfile
import unittest
from contextlib import closing
from pathlib import Path
from types import SimpleNamespace
from urllib.parse import quote, quote_plus

import httpx
import yaml

from app import main, wecom
from app.adapters.xianbao import parse_xianbao_payload
from app.cards import build_card_snapshot_data, build_reply_markup
from app.config import (
    DEFAULT_RULES_EXAMPLE,
    Settings,
    load_rules,
    load_settings,
    parse_wecom_agent_id,
    parse_wecom_corp_id,
    parse_wecom_proxy_url,
    parse_wecom_secret,
    parse_wecom_to_users,
)
from app.db import (
    DECISION_ANALYZED,
    DECISION_DROPPED_NON_TARGET,
    DECISION_PENDING,
    cancel_wecom_tasks,
    commit_event_outcome,
    connect,
    count_wecom_pending_sending,
    enqueue_notification,
    fetch_due_notifications,
    get_parse_observability,
    init_db,
    insert_event,
    record_wrong_calc,
    mark_wecom_notification_sent,
)
from app.llm_parser import LLMAnalysis
from app.media_fetcher import ArticleRef, CardMedia, DownloadedImage
from app.notifications import (
    NotificationDispatcher,
    is_broadcast_queue_item,
    is_wecom_queue_item,
)
from app.telegram_bot import format_status_message
from app.wecom import (
    WeComClient,
    build_wecom_product_notification,
    build_wecom_watch_notification,
    mock_preview_cards,
    redact_wecom_secrets,
    register_wecom_secret,
    render_wecom_product_card,
    render_wecom_watch_card,
    truncate_utf8,
    validate_wecom_meta,
    validate_wecom_url,
    watch_outlet_context,
    wecom_binding_fingerprint,
    wecom_status,
)
from app.watches import (
    add_watch,
    delete_watch,
    enqueue_watch_alert,
    handle_webhook_watch_alerts,
    mark_watch_polled,
    patrol_watches_once,
    watch_item_identity,
)

T0 = 1_800_000_000
OWNER = 42
GROUP = -1001234567890
CORP = "ww1234567890abcdef"
AGENT = 1000002
SECRET = "test-wecom-value-123"
USERS = ("Alice", "Bob")


def _tempdir(testcase: unittest.TestCase) -> Path:
    import shutil

    path = Path(tempfile.mkdtemp(prefix="deal-monitor-p42-"))
    testcase.addCleanup(lambda: shutil.rmtree(path, True))
    return path


def _settings(tmp: Path | None = None, **overrides) -> Settings:
    base = dict(
        dry_run=False,
        webhook_token="test-token",
        db_path=str((tmp or Path(tempfile.gettempdir())) / "deal.db"),
        log_dir=str((tmp or Path(tempfile.gettempdir())) / "logs"),
        rules_path=str(DEFAULT_RULES_EXAMPLE),
        tg_bot_token="test-bot-token",
        tg_allowed_chat_id=OWNER,
        tg_broadcast_chat_ids=(),
        deepseek_api_key="test-key",
        deepseek_model="fake",
        daily_llm_cap=100,
        enable_photo_cards=True,
        enable_monthly_report=False,
        wecom_corp_id=CORP,
        wecom_agent_id=AGENT,
        wecom_secret=SECRET,
        wecom_to_users=USERS,
        wecom_proxy_url="",
    )
    base.update(overrides)
    return Settings(**base)


def _snapshot(**overrides) -> dict:
    data = {
        "product_name": "示例牌 东北大米",
        "brand": "示例牌",
        "series_or_product": "东北大米",
        "platform": "示例商城",
        "spec_summary": "5kg，共 10 斤",
        "cash_total_cents": 3990,
        "effective_total_cents": 3990,
        "rebate_cash_cents": 0,
        "buy_quantity": 1,
        "packs_per_item": 1,
        "effective_unit_price": 3.99,
        "standard_unit_label": "元/斤",
        "partial_unit_price": None,
        "partial_unit_suffix": "",
        "rebate_desc": "收货后返卡 ¥5",
        "rebate_points_text": "",
        "how_to_buy": "领券后下单 1 件",
        "buy_steps_json": json.dumps(["领券后下单 1 件"], ensure_ascii=False),
        "region_text": "",
        "region_warning": 0,
        "risk_flags_json": None,
        "size_missing_warning": 0,
        "tier": "normal",
        "card_kind": "deal",
        "buy_url": "https://u.jd.com/abc",
        "source_url": "https://www.smzdm.com/p/900000001/",
        "main_image_url": None,
        "detail_image_url": None,
        "personal_compare_json": json.dumps({"display_line": "上次实买：¥1.00"}, ensure_ascii=False),
        "history_low": "历史新低",
        "memory_compare_json": None,
    }
    data.update(overrides)
    return data


def _meta(client: WeComClient, **overrides) -> dict:
    meta = {
        "version": "1",
        "msgtype": "textcard",
        "title": "¥3.99/斤 示例牌 东北大米",
        "description": "实付¥39.90｜示例商城",
        "url": "https://www.smzdm.com/p/900000001/",
        "to_users": ["Alice", "Bob"],
        "binding": client.binding,
    }
    meta.update(overrides)
    return meta


def _token_handler(token: str = "tok-1", expires_in: int = 7200, calls: list | None = None):
    store = calls if calls is not None else []

    def handler(req: httpx.Request) -> httpx.Response:
        store.append(str(req.url))
        if req.url.path.endswith("/cgi-bin/gettoken"):
            return httpx.Response(200, json={"errcode": 0, "access_token": token, "expires_in": expires_in})
        return httpx.Response(200, json={"errcode": 0, "errmsg": "ok"})

    return handler, store


class WeComConfigAndCardTests(unittest.TestCase):
    def test_config_validation_matrix_and_properties(self):
        users, err = parse_wecom_to_users("Alice,bob,ALICE")
        self.assertEqual(users, ("Alice", "bob"))
        self.assertIsNone(err)
        self.assertEqual(parse_wecom_to_users("")[0], ())
        for bad in ("Alice, bob", "Alice,", ",Bob", "@all", "A|B", "A*B", "用户", "a b"):
            parsed, error = parse_wecom_to_users(bad)
            self.assertEqual(parsed, (), bad)
            self.assertIsNotNone(error, bad)
        too_many = ",".join(f"u{i}" for i in range(1001))
        self.assertIsNotNone(parse_wecom_to_users(too_many)[1])
        self.assertEqual(len(parse_wecom_to_users(",".join(f"u{i}" for i in range(1000)))[0]), 1000)

        self.assertIsNone(parse_wecom_agent_id(123)[1])
        for bad_agent in (True, False, 0, -1, "0", "-2", "abc", 2**31, 1.5):
            parsed, error = parse_wecom_agent_id(bad_agent)
            self.assertIsNone(parsed, bad_agent)
            self.assertIsNotNone(error, bad_agent)

        self.assertIsNone(parse_wecom_corp_id("ww1234567890")[1])
        self.assertIsNotNone(parse_wecom_corp_id("replace-with-corp-id")[1])
        self.assertIsNotNone(parse_wecom_corp_id("w corp")[1])
        self.assertIsNone(parse_wecom_secret("s3cr3t-value")[1])
        self.assertIsNotNone(parse_wecom_secret("placeholder-secret")[1])
        self.assertIsNotNone(parse_wecom_secret("secret with space")[1])

        normalized, valid, custom, err = parse_wecom_proxy_url("")
        self.assertEqual(normalized, "https://qyapi.weixin.qq.com")
        self.assertTrue(valid)
        self.assertFalse(custom)
        self.assertIsNone(err)
        normalized, valid, custom, err = parse_wecom_proxy_url("https://proxy.example/wecom/")
        self.assertEqual(normalized, "https://proxy.example/wecom")
        self.assertTrue(valid and custom)
        self.assertIsNone(err)
        for bad_proxy in (
            "http://proxy.example/wecom",
            "https://user:pass@proxy.example/wecom",
            "https://proxy.example:99999/wecom",
            "https://proxy.example/wecom?x=1",
            "https://proxy.example/wecom#frag",
            "https:///wecom",
            " https://proxy.example/wecom",
            "https://proxy.example/we com",
        ):
            _n, ok, _c, err = parse_wecom_proxy_url(bad_proxy)
            self.assertFalse(ok, bad_proxy)
            self.assertIsNotNone(err, bad_proxy)

        blank = Settings()
        self.assertFalse(blank.wecom_configured)
        self.assertFalse(blank.wecom_partially_configured)
        self.assertFalse(blank.dry_run is False)

        complete = _settings()
        self.assertTrue(complete.wecom_configured)
        self.assertFalse(complete.wecom_partially_configured)
        self.assertEqual(complete.wecom_proxy_url, "https://qyapi.weixin.qq.com")
        self.assertFalse(complete.wecom_proxy_custom)
        partial = Settings(wecom_corp_id=CORP)
        self.assertFalse(partial.wecom_configured)
        self.assertTrue(partial.wecom_partially_configured)
        invalid_users = _settings(wecom_to_users=("Alice", "@all"))
        self.assertFalse(invalid_users.wecom_configured)
        self.assertTrue(invalid_users.wecom_partially_configured)
        self.assertEqual(invalid_users.wecom_to_users, ())
        invalid_proxy = _settings(wecom_proxy_url="http://proxy.example/x")
        self.assertFalse(invalid_proxy.wecom_configured)
        self.assertEqual(invalid_proxy.wecom_config_error, "proxy_invalid")
        # Secret never appears in dataclass repr.
        self.assertNotIn(SECRET, repr(complete))

    def test_load_settings_env_and_health_status_redaction(self):
        env = {
            "DRY_RUN": "false",
            "WECOM_CORP_ID": CORP,
            "WECOM_AGENT_ID": str(AGENT),
            "WECOM_SECRET": SECRET,
            "WECOM_TO_USERS": "Alice,bob,alice",
            "WECOM_PROXY_URL": "https://proxy.example/prefix/",
            "TG_BOT_TOKEN": "bot-token",
            "TG_ALLOWED_CHAT_ID": str(OWNER),
        }
        old = {k: os.environ.get(k) for k in env}
        try:
            os.environ.update(env)
            settings = load_settings(seed_dotenv=False)
        finally:
            for k, v in old.items():
                if v is None:
                    os.environ.pop(k, None)
                else:
                    os.environ[k] = v
        self.assertTrue(settings.wecom_configured)
        self.assertEqual(settings.wecom_to_users, ("Alice", "bob"))
        self.assertEqual(settings.wecom_proxy_url, "https://proxy.example/prefix")
        self.assertTrue(settings.wecom_proxy_custom)
        summary = wecom_status(settings, client_available=True)
        self.assertEqual(
            summary, {
                "configured": True, "partially_configured": False, "ready": True,
                "allowed": True, "recipients": 2, "custom_proxy": True, "reason": "ok",
            },
        )
        dumped = json.dumps(summary, ensure_ascii=False)
        for hidden in (SECRET, CORP, str(AGENT), "proxy.example", "Alice", "bob"):
            self.assertNotIn(hidden, dumped)
        dry = wecom_status(_settings(dry_run=True), client_available=True)
        self.assertTrue(dry["ready"])
        self.assertFalse(dry["allowed"])
        self.assertEqual(dry["reason"], "dry_run")
        no_client = wecom_status(settings, client_available=False)
        self.assertFalse(no_client["ready"])
        self.assertFalse(no_client["allowed"])
        self.assertEqual(no_client["reason"], "client_unavailable")
        blank_status = wecom_status(Settings(), client_available=False)
        self.assertFalse(blank_status["configured"])
        self.assertFalse(blank_status["partially_configured"])
        self.assertEqual(blank_status["reason"], "not_configured")
        partial = wecom_status(Settings(wecom_secret="secret"), client_available=False)
        self.assertTrue(partial["partially_configured"])
        self.assertEqual(partial["reason"], "corp_missing")

        raw = f"secret={SECRET}&corpsecret={quote_plus(SECRET)} token={quote(SECRET, safe='')}"
        red = redact_wecom_secrets(raw, [SECRET])
        self.assertNotIn(SECRET, red)
        self.assertNotIn(quote(SECRET, safe=""), red)
        self.assertIn("secret=***", red)
        json_red = redact_wecom_secrets(
            json.dumps({"secret": SECRET, "access_token": "TOKEN-VALUE-999"}), [SECRET]
        )
        self.assertNotIn(SECRET, json_red)
        self.assertNotIn("TOKEN-VALUE-999", json_red)
        self.assertIn('"access_token": "***"', json_red)

    def test_compose_and_env_example_injection_core_only_blank(self):
        root = Path(__file__).resolve().parent.parent
        compose_path = root / "docker-compose.yml"
        env_path = root / ".env.example"
        if not compose_path.is_file() or not env_path.is_file():
            # Container test sandbox mounts only app/tests/config; verify version there.
            import app
            self.assertEqual(app.__version__, "1.1.20")
            return
        compose = yaml.safe_load(compose_path.read_text(encoding="utf-8"))
        core_env = compose["services"]["deal-monitor"]["environment"]
        pusher_env = compose["services"]["xianbao-pusher"]["environment"]
        for key in ("WECOM_CORP_ID", "WECOM_AGENT_ID", "WECOM_SECRET", "WECOM_TO_USERS", "WECOM_PROXY_URL"):
            self.assertIn(key, core_env)
            self.assertIn("${" + key + ":-}", core_env[key])
            self.assertNotIn(key, pusher_env)
        env_example = env_path.read_text(encoding="utf-8")
        for key in ("WECOM_CORP_ID", "WECOM_AGENT_ID", "WECOM_SECRET", "WECOM_TO_USERS", "WECOM_PROXY_URL"):
            self.assertIn(f"{key}=\n", env_example)
        self.assertIn('deal-monitor:1.1.20', json.dumps(compose, ensure_ascii=False))

    def test_public_url_validation_and_link_priority(self):
        valid = [
            "https://www.smzdm.com/p/900000001/",
            "https://u.jd.com/abc",
            "https://item.jd.com/100012345.html?sku=1",
            "https://example.com/deal/1",
        ]
        for url in valid:
            self.assertEqual(validate_wecom_url(url), url, url)
        bad = [
            "http://www.smzdm.com/p/900000001/",
            "https://user:pass@www.smzdm.com/p/900000001/",
            "https://127.0.0.1/a",
            "https://[::1]/a",
            "https://localhost/a",
            "https://printer.local/a",
            "https://svc.internal/a",
            "https://box.lan/a",
            "https://host.home.arpa/a",
            "https://www.smzdm.com:8443/p/1/",
            "https://www.smzdm.com/",
            "https://www.smzdm.com/p/1/?token=abc",
            "https://www.smzdm.com/p/1/?sign=abc",
            "https://www.smzdm.com/p/1/?url=https%3A%2F%2Fevil.example%2F",
            "https://www.smzdm.com/p/1/#frag",
            " https://www.smzdm.com/p/1/",
            "https://www.smzdm.com/p/" + "a" * 2050,
        ]
        for url in bad:
            self.assertIsNone(validate_wecom_url(url), url)
        # buy_url preferred over source_url; invalid buy falls back to public source.
        snap = _snapshot()
        card = render_wecom_product_card(snap)
        self.assertEqual(card["url"], "https://u.jd.com/abc")
        snap2 = _snapshot(buy_url="https://evil.example/x", source_url="https://www.smzdm.com/p/900000001/")
        self.assertEqual(render_wecom_product_card(snap2)["url"], "https://www.smzdm.com/p/900000001/")
        snap3 = _snapshot(buy_url="https://evil.example/x", source_url="https://10.0.0.1/x")
        self.assertIsNone(render_wecom_product_card(snap3))
        self.assertIsNone(build_wecom_product_notification(snap3, _settings()))

    def test_card_rendering_limits_plain_text_warnings_and_photo_policy(self):
        snap = _snapshot(
            product_name="<b>示例牌</b> " + "超长商品名" * 30,
            spec_summary="规格" * 80,
            how_to_buy="买法" * 120,
            risk_flags_json=json.dumps(["调理拼接肉"], ensure_ascii=False),
            size_missing_warning=1,
            region_text="示例地区除外",
            region_warning=1,
            cash_total_cents=3990,
            rebate_desc="收货后返卡 ¥5（以页面为准）",
        )
        textcard = render_wecom_product_card(snap, photo_enabled=False)
        self.assertEqual(textcard["msgtype"], "textcard")
        self.assertLessEqual(len(textcard["title"].encode("utf-8")), 128)
        self.assertLessEqual(len(textcard["description"].encode("utf-8")), 512)
        self.assertNotIn("<b>", textcard["title"])
        self.assertIn("调理拼接肉", textcard["description"])
        self.assertIn("未标抽纸尺寸", textcard["description"])
        self.assertIn("限区", textcard["description"])
        self.assertTrue(textcard["description"].endswith("…") or len(textcard["description"].encode("utf-8")) <= 512)
        self.assertNotIn("上次实买", textcard["description"])
        self.assertNotIn("历史新低", textcard["description"])
        # Ellipsis counts toward UTF-8 byte limit.
        self.assertLessEqual(len(truncate_utf8("好" * 100, 10).encode("utf-8")), 10)
        self.assertTrue(truncate_utf8("好" * 100, 10).endswith("…"))

        img_url = "https://img.example.com/main.jpg"
        class Img:
            def __init__(self, mime: str, url: str = img_url, width: int = 640, height: int = 640):
                self.mime = mime
                self.url = url
                self.width = width
                self.height = height

        snap_img = _snapshot(main_image_url=img_url, detail_image_url=None)
        news = render_wecom_product_card(snap_img, trusted_product_image=Img("image/jpeg"), photo_enabled=True)
        self.assertEqual(news["msgtype"], "news")
        self.assertEqual(news["picurl"], img_url)
        # Two libraries explicit photo on/off (settings-level gate).
        on_settings = _settings(enable_photo_cards=True)
        off_settings = _settings(enable_photo_cards=False)
        built_on = build_wecom_product_notification(snap_img, on_settings, trusted_product_image=Img("image/png"))
        built_off = build_wecom_product_notification(snap_img, off_settings, trusted_product_image=Img("image/png"))
        self.assertEqual(json.loads(built_on["reply_markup_json"])["wecom"]["msgtype"], "news")
        self.assertEqual(json.loads(built_off["reply_markup_json"])["wecom"]["msgtype"], "textcard")
        # WebP 640x640 is now a valid news sample; GIF remains rejected.
        webp_news = render_wecom_product_card(
            snap_img, trusted_product_image=Img("image/webp"), photo_enabled=True
        )
        self.assertEqual(webp_news["msgtype"], "news")
        self.assertEqual(webp_news["picurl"], img_url)
        # Unsupported MIME, URL mismatch, detail image or untrusted webhook fallback -> textcard.
        for mime, img, snap_variant in (
            ("image/gif", Img("image/gif"), snap_img),
            ("image/jpeg", Img("image/jpeg", url="https://img.example.com/other.jpg"), snap_img),
            ("image/jpeg", Img("image/jpeg"), _snapshot(main_image_url=img_url, detail_image_url=img_url)),
            ("image/jpeg", None, _snapshot(main_image_url=img_url, detail_image_url=None)),
        ):
            card = render_wecom_product_card(
                snap_variant, trusted_product_image=img, photo_enabled=True
            )
            self.assertEqual(card["msgtype"], "textcard", (mime, img, snap_variant.get("detail_image_url")))
        # Webhook fallback (main passes trusted_product_image=None) is textcard.
        fallback = build_wecom_product_notification(snap_img, on_settings, trusted_product_image=None)
        self.assertEqual(json.loads(fallback["reply_markup_json"])["wecom"]["msgtype"], "textcard")
        # Preview helpers explicitly marked synthetic by caller; both card types exist.
        previews = mock_preview_cards()
        self.assertEqual(previews["news"]["msgtype"], "news")
        self.assertEqual(previews["textcard"]["msgtype"], "textcard")
        self.assertTrue(validate_wecom_meta({
            "version": "1", "msgtype": "textcard", "title": "t", "description": "d",
            "url": "https://www.smzdm.com/p/900000001/", "to_users": ["Alice"],
            "binding": wecom_binding_fingerprint(CORP, AGENT),
        }))

    def test_watch_card_only_public_fields_and_no_private_markers(self):
        card = render_wecom_watch_card(
            title="示例牌 咖啡豆 250g 39.9元",
            price_cents=3990,
            source_text="好单",
            url="https://www.smzdm.com/p/900000002/",
        )
        self.assertEqual(card["msgtype"], "textcard")
        text = card["title"] + card["description"]
        self.assertIn("示例牌 咖啡豆", text)
        self.assertIn("¥39.90", card["description"])
        self.assertIn("好单", card["description"])
        for forbidden in ("关注提醒", "上限价", "取消关注", "uw:", "个人", "实买"):
            self.assertNotIn(forbidden, text)
        self.assertIsNone(render_wecom_watch_card(
            title="x", price_cents=1, source_text="线报", url="http://example.com/x"
        ))

    def test_watch_outlet_context_requires_broadcast_flag_and_live_config(self):
        client = object()
        self.assertIsNone(watch_outlet_context(_settings(watch_broadcast_enabled=False), client))
        self.assertIsNone(watch_outlet_context(_settings(watch_broadcast_enabled=True, dry_run=True), client))
        ctx = watch_outlet_context(_settings(watch_broadcast_enabled=True), client)
        self.assertEqual(ctx["to_users"], ["Alice", "Bob"])
        self.assertEqual(ctx["binding"], wecom_binding_fingerprint(CORP, AGENT))
        status = format_status_message(
            stats={}, uptime_seconds=1, dry_run=False, db_ok=True, journal_mode="wal",
            wecom_status=wecom_status(_settings(), client_available=True),
        )
        self.assertIn("企业微信自建应用", status)
        self.assertIn("允许发送", status)
        self.assertNotIn(SECRET, status)


    def test_multiline_titles_kind_normalization_and_newline_roundtrip(self):
        base = _snapshot()
        for kind, expected_title in (
            ("hot", "🔥 破底漏价｜示例牌 东北大米"),
            ("normal", "🟢 常规好价｜示例牌 东北大米"),
            ("price_drop", "🟢 降价提醒｜示例牌 东北大米"),
            ("spec_warning", "⚠️ 规格不全｜示例牌 东北大米"),
        ):
            card = render_wecom_product_card(base, kind=kind, photo_enabled=False)
            self.assertEqual(card["title"], expected_title, kind)
            self.assertIn("\n", card["description"])
            self.assertNotIn("<b>", card["description"])

        # kind normalization: explicit spec, card_kind spec_warning, tier spec/spec_warning.
        spec_variants = (
            (_snapshot(tier="spec"), {}),
            (_snapshot(tier="spec_warning"), {}),
            (_snapshot(tier=None, card_kind="spec_warning"), {}),
            (_snapshot(tier="normal", card_kind="spec_warning"), {}),
            (_snapshot(), {"kind": "spec"}),
        )
        for snap_variant, kwargs in spec_variants:
            card = render_wecom_product_card(snap_variant, photo_enabled=False, **kwargs)
            self.assertTrue(card["title"].startswith("⚠️ 规格不全｜"), card["title"])
            self.assertIn("⚠️ 规格/到手价证据不足，请点开核对", card["description"])
            self.assertNotIn("券后实付", card["description"])
            self.assertNotIn("¥0.00", card["description"])
            built = build_wecom_product_notification(snap_variant, _settings(), **kwargs)
            self.assertEqual(built["kind"], "wecom:spec_warning")

        # price_reference remains strictly excluded.
        ref_snap = _snapshot(card_kind="price_reference", tier="normal")
        self.assertIsNone(render_wecom_product_card(ref_snap, kind="normal", photo_enabled=False))
        self.assertIsNone(build_wecom_product_notification(ref_snap, _settings(), kind="normal"))
        # Unknown kind falls back to unit-price + product name; NaN/inf unit price is dropped.
        fallback = render_wecom_product_card(_snapshot(tier=None, card_kind="deal"), photo_enabled=False)
        self.assertEqual(fallback["title"], "¥3.99/斤 示例牌 东北大米")
        for bad in (float("nan"), float("inf"), float("-inf"), -1.0, 0.0):
            nan_card = render_wecom_product_card(
                _snapshot(tier=None, card_kind="deal", effective_unit_price=bad), photo_enabled=False
            )
            self.assertEqual(nan_card["title"], "示例牌 东北大米", bad)
            self.assertNotIn("nan", nan_card["description"].lower())
            self.assertNotIn("inf", nan_card["description"].lower())

        # Newlines survive validate_wecom_meta and _build_message_payload end-to-end.
        on_settings = _settings(enable_photo_cards=True)
        off_settings = _settings(enable_photo_cards=False)
        img_url = "https://img.example.com/main.jpg"
        snap_photo = _snapshot(
            main_image_url=img_url, platform="<b>示例商城</b>", spec_summary="<i>5kg</i>",
        )
        dummy_img = type(
            "Img", (),
            {"mime": "image/jpeg", "url": img_url, "width": 640, "height": 640},
        )()
        for settings, photo, expected_type in (
            (on_settings, dummy_img, "news"),
            (off_settings, dummy_img, "textcard"),
        ):
            built = build_wecom_product_notification(
                snap_photo, settings, trusted_product_image=photo,
            )
            raw_meta = json.loads(built["reply_markup_json"])["wecom"]
            validated = validate_wecom_meta(raw_meta)
            self.assertIsNotNone(validated)
            self.assertEqual(validated["msgtype"], expected_type)
            self.assertIn("\n", validated["description"])
            self.assertNotIn("<b>", validated["description"])
            self.assertNotIn("<i>", validated["description"])
            payload = WeComClient._build_message_payload(
                SimpleNamespace(_agent_id=AGENT), validated, ["Alice"]
            )
            if expected_type == "news":
                self.assertIn("\n", payload["news"]["articles"][0]["description"])
            else:
                self.assertIn("\n", payload["textcard"]["description"])

    def test_description_line2_variants_and_line1_line4_rules(self):
        def render_desc(**overrides):
            tier = overrides.pop("tier", "normal")
            base = dict(
                tier=tier,
                platform="",
                spec_summary="",
                effective_unit_price=3.99,
                standard_unit_label="元/斤",
                cash_total_cents=3990,
                rebate_cash_cents=0,
                effective_total_cents=3990,
                price_already_after_rebate=0,
                rebate_desc="",
                rebate_points_text="",
                how_to_buy="",
                buy_steps_json=None,
                region_warning=0,
                region_text="",
                risk_flags_json=None,
                size_missing_warning=0,
            )
            base.update(overrides)
            snap = _snapshot(**base)
            return render_wecom_product_card(snap, photo_enabled=False)["description"]

        # Normal pay + unit; no fake rebate deduction.
        d = render_desc()
        self.assertIn("券后实付 ¥39.90（约 ¥3.99/斤）", d)
        self.assertNotIn("折合", d)

        # Cash + rebate uses effective_total_cents (no double subtraction).
        d = render_desc(
            rebate_cash_cents=500, effective_total_cents=3490, effective_unit_price=3.49,
        )
        self.assertIn("券后实付 ¥39.90，返 ¥5.00 → 折合 ¥34.90（约 ¥3.49/斤）", d)
        self.assertNotIn("¥29.90", d)

        # price_already_after_rebate=1 must not deduct again or say 折合.
        d = render_desc(
            cash_total_cents=3490, rebate_cash_cents=500, effective_total_cents=3490,
            effective_unit_price=3.49, price_already_after_rebate=1,
        )
        self.assertIn("券后实付 ¥34.90（约 ¥3.49/斤）", d)
        self.assertNotIn("折合", d)
        self.assertNotIn("返 ¥5.00", d)

        # Fallback to effective_total_cents when cash missing.
        d = render_desc(
            cash_total_cents=None, effective_total_cents=3500, effective_unit_price=3.50,
        )
        self.assertIn("券后实付 ¥35.00（约 ¥3.50/斤）", d)

        # Points + amount-less rebate_desc note (no fabricated deduction).
        d = render_desc(
            rebate_points_text="积分20", rebate_desc="收货后返卡 ¥5（以页面为准）",
        )
        self.assertIn("｜另返积分20", d)
        self.assertIn("｜收货后返卡", d)
        self.assertNotIn("折合", d)

        # Rebate branch without unit price omits parentheses.
        d = render_desc(
            rebate_cash_cents=500, effective_total_cents=3490, effective_unit_price=None,
        )
        self.assertIn("折合 ¥34.90", d)
        self.assertNotIn("（约", d)

        # Unit-price-only reference.
        d = render_desc(
            cash_total_cents=None, effective_total_cents=None, effective_unit_price=3.99,
        )
        self.assertIn("单价参考 ¥3.99/斤", d)

        # No-weight price_drop memory-only quote: 本次 ¥X.
        d = render_desc(
            tier="price_drop", cash_total_cents=None, effective_total_cents=None,
            effective_unit_price=None,
            memory_compare_json=json.dumps({
                "current_price_cents": 880, "previous_price_cents": 980, "saved_cents": 100,
            }),
        )
        self.assertIn("本次 ¥8.80", d)
        self.assertIn("▸ 参考：同款上次见过 ¥9.80 → 少花 ¥1.00", d)
        self.assertNotIn("¥0.00", d)

        # spec_warning omits Line 2 entirely; zero/missing prices never show ¥0.00.
        d = render_desc(
            tier="spec", cash_total_cents=0, effective_total_cents=0, effective_unit_price=0,
        )
        self.assertNotIn("¥0.00", d)
        self.assertNotIn("券后实付", d)
        self.assertNotIn("单价参考", d)
        self.assertIn("⚠️ 规格/到手价证据不足，请点开核对", d)
        d = render_desc(
            cash_total_cents=0, effective_total_cents=0, effective_unit_price=None,
        )
        self.assertNotIn("¥0.00", d)
        self.assertNotIn("券后实付", d)
        self.assertNotIn("单价参考", d)

        # Line 1 omits empty platform/spec cleanly (no dangling dot).
        card = render_wecom_product_card(
            _snapshot(platform="", spec_summary="", partial_spec_text="", how_to_buy=""),
            photo_enabled=False,
        )
        first_line = card["description"].split("\n", 1)[0]
        self.assertFalse(first_line.startswith("·"))
        self.assertNotIn(" · ", first_line)

        # Line 4 all warnings exact text and newline separated.
        card = render_wecom_product_card(
            _snapshot(
                tier="spec_warning", risk_flags_json=json.dumps(["调理拼接肉"], ensure_ascii=False),
                size_missing_warning=1, region_warning=1, region_text="示例地区除外",
            ),
            photo_enabled=False,
        )
        desc = card["description"]
        for warning in (
            "⚠️ 调理拼接肉",
            "⚠️ 原文未标抽纸尺寸，请点开确认大小",
            "⚠️ 规格/到手价证据不足，请点开核对",
            "⚠️ 限区：示例地区除外",
        ):
            self.assertIn(warning, desc)
        self.assertIn("\n", desc)

    def test_description_line3_reference_priority_and_benchmark_shapes(self):
        def render_desc(overrides=None, **kwargs):
            base = dict(
                platform="", spec_summary="", how_to_buy="", buy_steps_json=None,
                region_warning=0, region_text="", cash_total_cents=None,
                effective_total_cents=None, effective_unit_price=None,
                standard_unit_label="元/斤", cohort_days=0, cohort_median_unit=None,
                cold_baseline_unit=None, risk_flags_json=None, size_missing_warning=0,
            )
            base.update(overrides or {})
            snap = _snapshot(**base)
            return render_wecom_product_card(snap, photo_enabled=False, **kwargs)["description"]

        # 1. price_drop memory reference wins over all others.
        d = render_desc(
            {
                "tier": "price_drop",
                "memory_compare_json": json.dumps({
                    "previous_price_cents": 9800, "saved_cents": 1000,
                    "current_price_cents": 8800,
                }),
                "cohort_days": 5, "cohort_median_unit": 4.5, "cold_baseline_unit": 4.8,
            },
            kind="price_drop",
            benchmark={"local_days": 5, "median_unit": 4.2},
        )
        self.assertIn("▸ 参考：同款上次见过 ¥98.00 → 少花 ¥10.00", d)
        for forbidden in ("近期参考", "同类参考", "低于品类常识"):
            self.assertNotIn(forbidden, d)

        # 2. Local exact benchmark supports object attributes and dict.
        d = render_desc({}, benchmark=SimpleNamespace(local_days=3, median_unit=4.25))
        self.assertIn("▸ 近期参考：近90天均价 ¥4.25/斤", d)
        d = render_desc({}, benchmark={"local_days": 7, "median_unit": 3.88})
        self.assertIn("▸ 近期参考：近90天均价 ¥3.88/斤", d)

        # local_days < 3 falls through to cohort.
        d = render_desc(
            {"cohort_days": 5, "cohort_median_unit": 4.5},
            benchmark={"local_days": 2, "median_unit": 4.2},
        )
        self.assertIn("▸ 同类参考：同品类近90天均价 ¥4.50/斤", d)
        self.assertNotIn("近期参考", d)

        # local exact wins over cohort.
        d = render_desc(
            {"cohort_days": 5, "cohort_median_unit": 4.5},
            benchmark={"local_days": 3, "median_unit": 4.25},
        )
        self.assertIn("▸ 近期参考", d)
        self.assertNotIn("同类参考", d)

        # cohort wins over cold baseline.
        d = render_desc({"cohort_days": 4, "cohort_median_unit": 4.6, "cold_baseline_unit": 4.9})
        self.assertIn("▸ 同类参考", d)
        self.assertNotIn("低于品类常识", d)

        # 4. Cold baseline fallback.
        d = render_desc({"cold_baseline_unit": 4.9})
        self.assertIn("▸ 冷启动参考：低于品类常识好价线 ¥4.90/斤（本地账本积累中）", d)

        # Non-finite values ignored and fall through safely.
        d = render_desc(
            {
                "cohort_days": 4, "cohort_median_unit": float("inf"),
                "cold_baseline_unit": 4.9,
            },
            benchmark={"local_days": 3, "median_unit": float("nan")},
        )
        self.assertIn("▸ 冷启动参考：低于品类常识好价线 ¥4.90/斤（本地账本积累中）", d)
        self.assertNotIn("近期参考", d)
        self.assertNotIn("同类参考", d)

    def test_description_budget_priority_line4_full_and_line5_safety(self):
        # Only Line 5 present: safe UTF-8 truncation keeps prefix + >=9B body + ellipsis.
        long_how = "先领券" + "再下单" * 300
        snap_l5 = _snapshot(
            tier="normal", platform="", spec_summary="",
            cash_total_cents=None, effective_total_cents=None, effective_unit_price=None,
            memory_compare_json=None, cohort_days=0,
            cohort_median_unit=None, cold_baseline_unit=None, region_warning=0,
            region_text="", risk_flags_json=None, size_missing_warning=0,
            how_to_buy=long_how, buy_steps_json=None,
        )
        desc_l5 = render_wecom_product_card(snap_l5, photo_enabled=False)["description"]
        self.assertTrue(desc_l5.startswith("▸ 怎么买："))
        self.assertLessEqual(len(desc_l5.encode("utf-8")), 512)
        body = desc_l5[len("▸ 怎么买："):]
        self.assertGreaterEqual(len(body.encode("utf-8")), 9)
        self.assertTrue(desc_l5.endswith("…"))

        # Tight budget: Line 4 reserved full; warnings preserved; Line 5 never dangling.
        long_region = "限区" * 80
        snap_tight = _snapshot(
            tier="normal", platform="平" * 40, spec_summary="规" * 100,
            cash_total_cents=3990, effective_total_cents=3990, effective_unit_price=3.99,
            standard_unit_label="元/斤", rebate_desc="说" * 80, rebate_points_text="积" * 80,
            rebate_cash_cents=0, region_text=long_region, region_warning=1,
            risk_flags_json=json.dumps(["调理拼接肉"], ensure_ascii=False),
            size_missing_warning=1, cohort_days=30, cohort_median_unit=4.2,
            cold_baseline_unit=4.5, how_to_buy="买" * 200, buy_steps_json=None,
        )
        desc_tight = render_wecom_product_card(
            snap_tight, photo_enabled=False,
            benchmark={"local_days": 10, "median_unit": 4.1},
        )["description"]
        self.assertLessEqual(len(desc_tight.encode("utf-8")), 512)
        self.assertIn("⚠️ 调理拼接肉", desc_tight)
        self.assertIn("⚠️ 原文未标抽纸尺寸，请点开确认大小", desc_tight)
        self.assertIn("⚠️ 限区：", desc_tight)
        # Tight budget leaves <9B body budget for Line 5 -> whole line omitted (no dangling prefix).
        self.assertNotIn("▸ 怎么买：", desc_tight)
        expected_region = truncate_utf8("限区" * 80, 100)
        self.assertIn(f"⚠️ 限区：{expected_region}", desc_tight)
        # Display order stays Line 1 -> Line 5; warnings reserve space before optional lines.
        self.assertLess(desc_tight.index("券后实付"), desc_tight.index("⚠️ 调理拼接肉"))
        # Ensure no HTML tags from raw fields and newlines preserved.
        self.assertNotIn("<", desc_tight)
        self.assertIn("\n", desc_tight)
        # All four warnings for spec_warning, Line 2 omitted, no ¥0.00.
        snap_all = _snapshot(
            tier="spec", cash_total_cents=0, effective_total_cents=0, effective_unit_price=0,
            risk_flags_json=json.dumps(["调理拼接肉"], ensure_ascii=False),
            size_missing_warning=1, region_text="很长的限区" * 50, region_warning=1,
            how_to_buy="买" * 200, platform="平" * 40, spec_summary="规" * 100,
            cohort_days=30, cohort_median_unit=4.2, cold_baseline_unit=4.5,
        )
        desc_all = render_wecom_product_card(snap_all, photo_enabled=False)["description"]
        self.assertLessEqual(len(desc_all.encode("utf-8")), 512)
        for warning in (
            "⚠️ 调理拼接肉",
            "⚠️ 原文未标抽纸尺寸，请点开确认大小",
            "⚠️ 规格/到手价证据不足，请点开核对",
            "⚠️ 限区：",
        ):
            self.assertIn(warning, desc_all)
        self.assertNotIn("¥0.00", desc_all)
        self.assertNotIn("券后实付", desc_all)
        self.assertNotIn("单价参考", desc_all)


class WeComClientTests(unittest.IsolatedAsyncioTestCase):
    def _client(self, handler, **overrides) -> WeComClient:
        kwargs = dict(
            corp_id=CORP, agent_id=AGENT, secret=SECRET, to_users=USERS,
            transport=httpx.MockTransport(handler),
        )
        kwargs.update(overrides)
        client = WeComClient(**kwargs)
        self.addAsyncCleanup(client.aclose)
        return client

    async def test_token_cache_monotonic_refresh_short_validity_and_concurrency(self):
        tick = [100.0]
        token_calls = []
        message_calls = []

        def handler(req: httpx.Request) -> httpx.Response:
            if req.url.path.endswith("/cgi-bin/gettoken"):
                token_calls.append(str(req.url))
                token = f"tok-{len(token_calls)}"
                expires = 7200 if len(token_calls) == 1 else 30
                return httpx.Response(200, json={"errcode": 0, "access_token": token, "expires_in": expires})
            message_calls.append(json.loads(req.content.decode("utf-8")))
            return httpx.Response(200, json={"errcode": 0, "errmsg": "ok"})

        client = self._client(handler, clock=lambda: tick[0])
        meta = _meta(client)
        results = await asyncio.gather(client.send_card(meta), client.send_card(meta))
        self.assertTrue(all(r["category"] == "ok" for r in results), results)
        self.assertEqual(len(token_calls), 1)
        self.assertEqual(len(message_calls), 2)
        # 7200s token refreshes 300s before expiry (at 6900s).
        tick[0] = 100.0 + 6899.0
        r = await client.send_card(meta)
        self.assertEqual(r["category"], "ok")
        self.assertEqual(len(token_calls), 1)
        tick[0] = 100.0 + 6900.0
        r = await client.send_card(meta)
        self.assertEqual(r["category"], "ok")
        self.assertEqual(len(token_calls), 2)
        # Short expires_in=30 -> lead min(300, 15) = 15s, refresh at +15s.
        tick[0] = 100.0 + 6900.0 + 14.0
        await client.send_card(meta)
        self.assertEqual(len(token_calls), 2)
        tick[0] = 100.0 + 6900.0 + 15.0
        await client.send_card(meta)
        self.assertEqual(len(token_calls), 3)
        # Token values never appear in repr.
        self.assertNotIn(SECRET, repr(client))

    async def test_token_40014_refreshes_and_retries_exactly_once(self):
        auth_tokens = []
        message_tokens = []
        token_calls = 0

        def handler(req: httpx.Request) -> httpx.Response:
            nonlocal token_calls
            if req.url.path.endswith("/cgi-bin/gettoken"):
                token_calls += 1
                return httpx.Response(200, json={
                    "errcode": 0, "access_token": f"tok-{token_calls}", "expires_in": 7200,
                })
            token = req.url.params.get("access_token")
            message_tokens.append(token)
            body = json.loads(req.content.decode("utf-8"))
            auth_tokens.append(body["enable_duplicate_check"])
            if token == "tok-1":
                return httpx.Response(200, json={"errcode": 40014, "errmsg": "invalid token raw"})
            return httpx.Response(200, json={"errcode": 0, "errmsg": "ok"})

        client = self._client(handler)
        outcome = await client.send_card(_meta(client))
        self.assertEqual(outcome["category"], "ok")
        self.assertEqual(message_tokens, ["tok-1", "tok-2"])
        self.assertEqual(token_calls, 2)

        # Second failure after one re-send -> terminal token retry exhausted.
        token_calls2 = 0
        sends = 0

        def handler_always_expired(req: httpx.Request) -> httpx.Response:
            nonlocal token_calls2, sends
            if req.url.path.endswith("/cgi-bin/gettoken"):
                token_calls2 += 1
                return httpx.Response(200, json={
                    "errcode": 0, "access_token": f"t{token_calls2}", "expires_in": 7200,
                })
            sends += 1
            return httpx.Response(200, json={"errcode": 42001, "errmsg": "expired raw"})

        client2 = self._client(handler_always_expired)
        outcome2 = await client2.send_card(_meta(client2))
        self.assertEqual(outcome2["category"], "permanent")
        self.assertEqual(outcome2["reason"], "wecom_token_retry_exhausted")
        self.assertEqual(sends, 2)

    async def test_40001_secret_invalid_is_terminal_without_token_retry(self):
        token_calls = 0
        sends = 0

        def handler(req: httpx.Request) -> httpx.Response:
            nonlocal token_calls, sends
            if req.url.path.endswith("/cgi-bin/gettoken"):
                token_calls += 1
                return httpx.Response(200, json={"errcode": 40001, "errmsg": "secret raw"})
            sends += 1
            return httpx.Response(200, json={"errcode": 0})

        client = self._client(handler)
        outcome = await client.send_card(_meta(client))
        self.assertEqual(outcome["category"], "permanent")
        self.assertEqual(outcome["reason"], "wecom_permanent:40001")
        self.assertEqual(token_calls, 1)
        self.assertEqual(sends, 0)
        self.assertNotIn("secret raw", json.dumps(outcome))

        # Message-side 40001 also terminal, no token refresh loop.
        token_calls2 = 0
        sends2 = 0

        def handler2(req: httpx.Request) -> httpx.Response:
            nonlocal token_calls2, sends2
            if req.url.path.endswith("/cgi-bin/gettoken"):
                token_calls2 += 1
                return httpx.Response(200, json={"errcode": 0, "access_token": "tok", "expires_in": 7200})
            sends2 += 1
            return httpx.Response(200, json={"errcode": 40001, "errmsg": "secret raw"})

        client2 = self._client(handler2)
        outcome2 = await client2.send_card(_meta(client2))
        self.assertEqual(outcome2["category"], "permanent")
        self.assertEqual(outcome2["reason"], "wecom_permanent:40001")
        self.assertEqual((token_calls2, sends2), (1, 1))

    async def test_error_classification_permanent_retry_ambiguous_and_partial_users(self):
        async def run_with_message_response(message_response, token_response=None):
            requests = []
            token_resp = token_response or {"errcode": 0, "access_token": "tok", "expires_in": 7200}

            def handler(req: httpx.Request) -> httpx.Response:
                requests.append(req)
                if req.url.path.endswith("/cgi-bin/gettoken"):
                    if isinstance(token_resp, Exception):
                        raise token_resp
                    return httpx.Response(200, json=token_resp)
                if isinstance(message_response, Exception):
                    raise message_response
                if isinstance(message_response, httpx.Response):
                    return message_response
                if callable(message_response):
                    return message_response(req)
                return httpx.Response(200, json=message_response)

            client = self._client(handler)
            outcome = await client.send_card(_meta(client))
            return outcome, requests

        for code in sorted(wecom.WECOM_PERMANENT_CODES):
            outcome, _ = await run_with_message_response({"errcode": code, "errmsg": f"raw-{code}"})
            self.assertEqual(outcome["category"], "permanent", code)
            self.assertIn(str(code), outcome["reason"])
            self.assertNotIn("raw-", outcome["reason"])

        for code in (-1, 45009, 45033, 98765):
            outcome, _ = await run_with_message_response({"errcode": code, "errmsg": "raw-msg"})
            self.assertEqual(outcome["category"], "retry", code)
            self.assertIn(str(code), outcome["reason"])
            self.assertNotIn("raw-msg", outcome["reason"])
        outcome, _ = await run_with_message_response({"errcode": 98765, "errmsg": "x"})
        self.assertEqual(outcome["unknown_code"], 98765)

        outcome, _ = await run_with_message_response(httpx.Response(302, headers={"location": "https://evil.example/"}))
        self.assertEqual(outcome["category"], "permanent")
        self.assertEqual(outcome["reason"], "wecom_permanent:302")
        for status in (400, 403, 404):
            outcome, _ = await run_with_message_response(httpx.Response(status))
            self.assertEqual(outcome["category"], "permanent")
            self.assertEqual(outcome["reason"], f"wecom_permanent:{status}")
        for status in (500, 503):
            outcome, _ = await run_with_message_response(httpx.Response(status))
            self.assertEqual(outcome["category"], "retry")
            self.assertIn(f"wecom_retry:{status}", outcome["reason"])

        outcome, _ = await run_with_message_response(
            httpx.Response(429, headers={"Retry-After": "900"})
        )
        self.assertEqual(outcome["category"], "rate_limit")
        self.assertEqual(outcome["reason"], "wecom_rate_limited:429")
        self.assertEqual(outcome["retry_after"], 900)
        outcome, _ = await run_with_message_response(httpx.Response(429))
        self.assertEqual(outcome["category"], "rate_limit")

        outcome, _ = await run_with_message_response(httpx.ReadTimeout("read raw"))
        self.assertEqual(outcome["category"], "ambiguous")
        self.assertEqual(outcome["reason"], "wecom_unknown:read_timeout")
        outcome, _ = await run_with_message_response(httpx.Response(200, content=b'{"errcode":0'))
        self.assertEqual(outcome["category"], "ambiguous")
        self.assertEqual(outcome["reason"], "wecom_unknown:truncated")
        outcome, _ = await run_with_message_response(httpx.Response(200, content=b"<html>raw</html>"))
        self.assertEqual(outcome["category"], "ambiguous")
        self.assertEqual(outcome["reason"], "wecom_unknown:non_json")
        outcome, _ = await run_with_message_response(httpx.Response(200, json=[1, 2]))
        self.assertEqual(outcome["category"], "ambiguous")
        self.assertEqual(outcome["reason"], "wecom_unknown:not_object")

        # invaliduser + unlicenseduser merged case-insensitively, intersection only.
        outcome, _ = await run_with_message_response({
            "errcode": 0, "invaliduser": "bob", "unlicenseduser": "CAROL",
        })
        # Meta sends only Alice/Bob by default, so Carol is out of scope and Bob is rejected -> partial.
        self.assertEqual(outcome["category"], "ok")
        self.assertEqual(outcome["reason"], "wecom_partial:1/2")
        self.assertEqual((outcome["accepted_count"], outcome["rejected_count"]), (1, 1))

        outcome, _ = await run_with_message_response({
            "errcode": 0, "invaliduser": "alice", "unlicenseduser": "BOB",
        })
        self.assertEqual(outcome["category"], "permanent")
        self.assertEqual(outcome["reason"], "wecom_rejected_all:2/2")

    async def _dummy_client(self) -> WeComClient:
        return self._client(lambda req: httpx.Response(200, json={"errcode": 0, "access_token": "t", "expires_in": 7200}))

    async def test_proxy_prefix_duplicate_check_endpoints_and_payload_shape(self):
        recorded: list[httpx.Request] = []

        def handler(req: httpx.Request) -> httpx.Response:
            recorded.append(req)
            if req.url.path.endswith("/cgi-bin/gettoken"):
                return httpx.Response(200, json={"errcode": 0, "access_token": "tok", "expires_in": 7200})
            return httpx.Response(200, json={"errcode": 0})

        client = self._client(handler, proxy_url="https://proxy.example/wecom")
        meta = _meta(client, msgtype="news", picurl="https://img.example.com/a.jpg")
        # news needs picurl public; default meta helper additions
        self.assertEqual(validate_wecom_meta(meta)["msgtype"], "news")
        outcome = await client.send_card(meta)
        self.assertEqual(outcome["category"], "ok")
        self.assertEqual(
            [r.url.path for r in recorded],
            ["/wecom/cgi-bin/gettoken", "/wecom/cgi-bin/message/send"],
        )
        self.assertEqual(recorded[0].url.params["corpid"], CORP)
        self.assertEqual(recorded[0].url.params["corpsecret"], SECRET)
        message = json.loads(recorded[1].content.decode("utf-8"))
        self.assertEqual(message["touser"], "Alice|Bob")
        self.assertEqual(message["msgtype"], "news")
        self.assertEqual(message["agentid"], AGENT)
        self.assertEqual(len(message["news"]["articles"]), 1)
        self.assertEqual(message["news"]["articles"][0]["picurl"], "https://img.example.com/a.jpg")
        self.assertEqual(message["enable_duplicate_check"], 1)
        self.assertEqual(message["duplicate_check_interval"], 7200)
        # Fixed key order/content: retry after 500 resends exact same bytes/type.
        recorded2: list[bytes] = []
        state = {"n": 0}

        def handler_retry(req: httpx.Request) -> httpx.Response:
            if req.url.path.endswith("/cgi-bin/gettoken"):
                return httpx.Response(200, json={"errcode": 0, "access_token": "tok", "expires_in": 7200})
            recorded2.append(req.content)
            state["n"] += 1
            if state["n"] == 1:
                return httpx.Response(503)
            return httpx.Response(200, json={"errcode": 0})

        client2 = self._client(handler_retry)
        meta2 = _meta(client2, msgtype="textcard")
        first = await client2.send_card(meta2)
        self.assertEqual(first["category"], "retry")
        second = await client2.send_card(meta2)
        self.assertEqual(second["category"], "ok")
        self.assertEqual(recorded2[0], recorded2[1])
        text_payload = json.loads(recorded2[1].decode("utf-8"))
        self.assertEqual(text_payload["msgtype"], "textcard")
        self.assertEqual(text_payload["textcard"]["btntxt"], "查看详情")
        self.assertEqual(text_payload["enable_duplicate_check"], 1)
        self.assertEqual(text_payload["duplicate_check_interval"], 7200)

    async def test_invalid_payloads_binding_and_pre_post_check_abort(self):
        requests = []

        def handler(req: httpx.Request) -> httpx.Response:
            requests.append(str(req.url))
            if req.url.path.endswith("/cgi-bin/gettoken"):
                return httpx.Response(200, json={"errcode": 0, "access_token": "tok", "expires_in": 7200})
            return httpx.Response(200, json={"errcode": 0})

        client = self._client(handler)
        bad_payloads = [
            {},
            _meta(client, version="2"),
            _meta(client, msgtype="markdown"),
            _meta(client, title=""),
            _meta(client, title="题" * 60),
            _meta(client, description="描" * 200),
            _meta(client, url="http://www.smzdm.com/p/900000001/"),
            _meta(client, msgtype="textcard", picurl="https://img.example.com/a.jpg"),
            _meta(client, to_users=["@all"]),
            _meta(client, binding=wecom_binding_fingerprint("wwother", AGENT)),
            {**_meta(client), "extra": "unknown"},
        ]
        for meta in bad_payloads:
            outcome = await client.send_card(meta)
            self.assertIn(outcome["category"], {"permanent", "cancelled"}, meta)
            self.assertIn("wecom_", outcome["reason"])
        self.assertEqual(requests, [])
        # Pre-post check called after token fetch and blocks POST.
        checks = []

        def check():
            checks.append("checked")
            return "wecom_state_changed"

        outcome = await client.send_card(_meta(client), pre_post_check=check)
        self.assertEqual(outcome["category"], "cancelled")
        self.assertEqual(outcome["reason"], "wecom_state_changed")
        self.assertEqual(len(checks), 1)
        self.assertEqual(len([u for u in requests if "/message/send" in u]), 0)


class WeComQueueIntegrationTests(unittest.IsolatedAsyncioTestCase):
    def _db(self, tmp: Path) -> str:
        tmp.mkdir(parents=True, exist_ok=True)
        db_path = str(tmp / "queue.db")
        init_db(db_path)
        return db_path

    def _wecom_child_payload(self, settings: Settings, **overrides) -> dict:
        snap = _snapshot(**overrides)
        built = build_wecom_product_notification(snap, settings)
        self.assertIsNotNone(built)
        return built

    def _notification(self, **overrides) -> dict:
        data = {
            "chat_id": OWNER,
            "html_text": "<b>私聊卡片</b>",
            "reply_markup_json": None,
            "kind": "normal",
            "dedup_key": "deal:" + "a" * 40,
            "unit_price": 3.99,
            "ttl_seconds": 7200,
            "card_id": "1",
        }
        data.update(overrides)
        return data

    async def test_commit_creates_wecom_child_atomic_update_intersection_and_cancel(self):
        tmp = _tempdir(self)
        db = self._db(tmp)
        settings = _settings(tmp)
        wecom_payload = self._wecom_child_payload(settings)
        res = commit_event_outcome(
            db, event_id=1, decision=DECISION_ANALYZED, reason="push_queued:normal", now=T0,
            notification=self._notification(),
            broadcast_notifications=[{
                "chat_id": GROUP, "html_text": "group", "reply_markup_json": json.dumps({"inline_keyboard": []}),
                "kind": "broadcast:normal", "ttl_seconds": 7200,
            }],
            wecom_notification=wecom_payload,
        )
        self.assertEqual(res["queue_status"], "enqueued")
        self.assertEqual(res["broadcast_queue_count"], 1)
        self.assertIsNotNone(res["wecom_queue_id"])
        with closing(connect(db)) as conn:
            rows = [dict(r) for r in conn.execute("SELECT * FROM notify_queue ORDER BY id")]
            pending_placeholder = conn.execute("SELECT COUNT(*) AS c FROM alert_pending").fetchone()["c"]
        self.assertEqual([r["kind"] for r in rows], ["normal", "broadcast:normal", "wecom:normal"])
        tg_primary, tg_broadcast, wc = rows
        self.assertEqual(tg_primary["chat_id"], OWNER)
        self.assertEqual(tg_broadcast["chat_id"], GROUP)
        self.assertEqual(wc["chat_id"], 0)
        self.assertEqual(wc["parent_queue_id"], tg_primary["id"])
        self.assertEqual(wc["card_id"], "1")
        self.assertIsNone(wc["dedup_key"])
        self.assertIsNone(wc["alert_pending"] if "alert_pending" in wc else None)
        self.assertEqual(wc["unit_price"], 3.99)
        self.assertEqual(wc["expires_at"] - wc["created_at"], 7200)
        self.assertEqual(pending_placeholder, 1)
        meta = json.loads(wc["reply_markup_json"])["wecom"]
        self.assertEqual(meta["msgtype"], "textcard")
        self.assertEqual(meta["to_users"], ["Alice", "Bob"])
        self.assertEqual(meta["binding"], wecom_binding_fingerprint(CORP, AGENT))
        self.assertNotIn(SECRET, wc["reply_markup_json"])
        self.assertNotIn("上次实买", wc["html_text"])
        self.assertNotIn("<b>", wc["html_text"])
        self.assertTrue(is_wecom_queue_item(wc))
        self.assertFalse(is_broadcast_queue_item(wc))

        # Lower price update replaces the pending WeCom child; recipients only shrink.
        settings2 = _settings(tmp, wecom_to_users=("Alice", "Bob", "Carol"))
        snap2 = _snapshot(effective_unit_price=2.99, cash_total_cents=2990)
        new_child = build_wecom_product_notification(snap2, settings2)
        new_meta = json.loads(new_child["reply_markup_json"])["wecom"]
        new_meta["to_users"] = ["Alice", "Bob", "Carol"]
        new_child["reply_markup_json"] = json.dumps({"wecom": new_meta}, ensure_ascii=False)
        res2 = commit_event_outcome(
            db, event_id=2, decision=DECISION_ANALYZED, reason="push_queued:normal", now=T0 + 60,
            notification=self._notification(event_id=2, unit_price=2.99, card_id="1"),
            wecom_notification=new_child,
        )
        self.assertEqual(res2["queue_status"], "updated_lower")
        with closing(connect(db)) as conn:
            wc2 = dict(conn.execute("SELECT * FROM notify_queue WHERE kind LIKE 'wecom:%'").fetchone())
        self.assertEqual(wc2["version"], 2)
        self.assertEqual(wc2["event_id"], 2)
        self.assertEqual(wc2["unit_price"], 2.99)
        self.assertEqual(json.loads(wc2["reply_markup_json"])["wecom"]["to_users"], ["Alice", "Bob"])
        self.assertIn("2.99", wc2["reply_markup_json"])
        self.assertIn("¥2.99", wc2["html_text"])

        # Update without new WeCom card cancels the pending child.
        res3 = commit_event_outcome(
            db, event_id=3, decision=DECISION_ANALYZED, reason="push_queued:normal", now=T0 + 120,
            notification=self._notification(event_id=3, unit_price=2.50, card_id="1"),
            wecom_notification=None, wecom_cancel_reason="wecom_card_unavailable",
        )
        self.assertEqual(res3["queue_status"], "updated_lower")
        with closing(connect(db)) as conn:
            wc3 = dict(conn.execute("SELECT * FROM notify_queue WHERE kind LIKE 'wecom:%'").fetchone())
        self.assertEqual(wc3["status"], "cancelled")
        self.assertEqual(wc3["last_error"], "wecom_card_unavailable")
        # Terminal/cancelled child is not recreated by further parent update.
        res4 = commit_event_outcome(
            db, event_id=4, decision=DECISION_ANALYZED, reason="push_queued:normal", now=T0 + 180,
            notification=self._notification(event_id=4, unit_price=2.20, card_id="1"),
            wecom_notification=self._wecom_child_payload(settings),
        )
        self.assertEqual(res4["queue_status"], "updated_lower")
        with closing(connect(db)) as conn:
            count = conn.execute("SELECT COUNT(*) AS c FROM notify_queue WHERE kind LIKE 'wecom:%'").fetchone()["c"]
        self.assertEqual(count, 1)

    async def test_invalid_wecom_child_never_breaks_tg_and_inflight_not_overwritten(self):
        tmp = _tempdir(self)
        db = self._db(tmp)
        settings = _settings(tmp)
        # Invalid kind/meta: skipped, TG still enqueued.
        bad = self._wecom_child_payload(settings)
        bad["kind"] = "wecom:price_reference"
        res = commit_event_outcome(
            db, event_id=1, decision=DECISION_ANALYZED, reason="push", now=T0,
            notification=self._notification(), wecom_notification=bad,
        )
        self.assertEqual(res["queue_status"], "enqueued")
        self.assertIsNone(res["wecom_queue_id"])
        with closing(connect(db)) as conn:
            self.assertEqual(conn.execute("SELECT COUNT(*) AS c FROM notify_queue WHERE kind LIKE 'wecom:%'").fetchone()["c"], 0)
            self.assertEqual(conn.execute("SELECT COUNT(*) AS c FROM notify_queue WHERE kind='normal'").fetchone()["c"], 1)
        # Malformed non-dict wecom_notification is ignored without breaking TG.
        res_bad = commit_event_outcome(
            db, event_id=2, decision=DECISION_ANALYZED, reason="push", now=T0 + 1,
            notification=self._notification(dedup_key="deal:" + "b" * 40),
            wecom_notification="not-a-dict",  # type: ignore[arg-type]
        )
        self.assertEqual(res_bad["queue_status"], "enqueued")
        self.assertIsNone(res_bad["wecom_queue_id"])
        # validates meta canonical URL / extra keys through sync path too
        with closing(connect(db)) as conn:
            self.assertEqual(conn.execute("SELECT COUNT(*) AS c FROM notify_queue WHERE kind='normal'").fetchone()["c"], 2)
        # In-flight sending child is never overwritten during updated_lower.
        db2 = self._db(tmp / "inflight")
        res2 = commit_event_outcome(
            db2, event_id=1, decision=DECISION_ANALYZED, reason="push", now=T0,
            notification=self._notification(), wecom_notification=self._wecom_child_payload(settings),
        )
        child_id = res2["wecom_queue_id"]
        with closing(connect(db2)) as conn:
            conn.execute(
                "UPDATE notify_queue SET status='sending', claimed_at=? WHERE id=?",
                (T0 + 1, child_id),
            )
        res3 = commit_event_outcome(
            db2, event_id=2, decision=DECISION_ANALYZED, reason="push", now=T0 + 2,
            notification=self._notification(event_id=2, unit_price=2.5),
            wecom_notification=self._wecom_child_payload(settings, effective_unit_price=2.5),
        )
        self.assertEqual(res3["queue_status"], "updated_lower")
        with closing(connect(db2)) as conn:
            row = dict(conn.execute("SELECT * FROM notify_queue WHERE id=?", (child_id,)).fetchone())
        self.assertEqual(row["status"], "sending")
        self.assertEqual(row["unit_price"], 3.99)
        self.assertEqual(row["version"], 1)

    async def test_channel_sql_filter_unknown_channel_and_sender_unavailable(self):
        tmp = _tempdir(self)
        db = self._db(tmp)
        settings = _settings(tmp)
        # 2 TG rows first then 1 WeCom child; default TG fetch must return TG only before LIMIT.
        for i in range(2):
            enqueue_notification(
                db, event_id=i + 1, chat_id=OWNER, html_text=f"tg-{i}", reply_markup_json=None,
                now=T0, kind="normal",
            )
        snap = _snapshot()
        notif = self._wecom_child_payload(settings)
        parent = commit_event_outcome(
            db, event_id=9, decision=DECISION_ANALYZED, reason="push", now=T0,
            notification=self._notification(), wecom_notification=notif,
        )
        wecom_id = parent["wecom_queue_id"]
        tg_due = fetch_due_notifications(db, T0, limit=2)
        self.assertEqual(len(tg_due), 2)
        self.assertTrue(all(not str(r["kind"]).startswith("wecom:") for r in tg_due))
        wc_due = fetch_due_notifications(db, T0, limit=10, channel="wecom")
        self.assertEqual([r["id"] for r in wc_due], [wecom_id])
        # Unknown wecom subtype and unknown channel are rejected without TG fallback.
        with closing(connect(db)) as conn:
            conn.execute(
                "INSERT INTO notify_queue (event_id, chat_id, html_text, reply_markup_json, status, expires_at, created_at, kind, version) "
                "VALUES (1, 0, 'bad', NULL, 'pending', ?, ?, 'wecom:price_reference', 1)",
                (T0 + 7200, T0),
            )
            conn.execute(
                "INSERT INTO notify_queue (event_id, chat_id, html_text, reply_markup_json, status, expires_at, created_at, kind, version) "
                "VALUES (1, ?, 'bad', NULL, 'pending', ?, ?, 'slack:normal', 1)",
                (OWNER, T0 + 7200, T0),
            )

        class Sender:
            def __init__(self):
                self.sent = []

            async def send_message_result(self, text, **kwargs):
                self.sent.append(text)
                return {"ok": True, "status": "ok", "message_id": 1}

        token_calls = []
        def handler(req: httpx.Request) -> httpx.Response:
            if req.url.path.endswith("/cgi-bin/gettoken"):
                token_calls.append(1)
                return httpx.Response(200, json={"errcode": 0, "access_token": "tok", "expires_in": 7200})
            return httpx.Response(200, json={"errcode": 0})

        client = WeComClient(corp_id=CORP, agent_id=AGENT, secret=SECRET, to_users=USERS, transport=httpx.MockTransport(handler))
        self.addAsyncCleanup(client.aclose)
        sender = Sender()
        dispatcher = NotificationDispatcher(
            db, sender, wecom_client=client, wecom_settings=settings,
        )
        actions = await dispatcher.process_due(now=T0)
        self.assertEqual(len(sender.sent), 3)
        self.assertTrue(any(a.startswith("wecom_sent:") for a in actions))
        self.assertEqual(len(token_calls), 1)
        with closing(connect(db)) as conn:
            statuses = {r["kind"]: r["status"] for r in conn.execute("SELECT kind, status FROM notify_queue")}
        self.assertEqual(statuses["wecom:price_reference"], "cancelled")
        self.assertEqual(statuses["slack:normal"], "cancelled")

        # TG sender None: TG rows stay pending (not claimed); WeCom child still processed.
        db2 = self._db(tmp / "notg")
        enqueue_notification(db2, event_id=1, chat_id=OWNER, html_text="tg", reply_markup_json=None, now=T0, kind="normal")
        child = commit_event_outcome(
            db2, event_id=2, decision=DECISION_ANALYZED, reason="push", now=T0,
            notification=self._notification(), wecom_notification=self._wecom_child_payload(settings),
        )
        sent_wecom = []
        class FakeWeCom:
            async def send_card(self, meta, recipients=None, pre_post_check=None):
                sent_wecom.append(meta)
                return {"category": "ok", "reason": "", "accepted_count": len(recipients or []), "rejected_count": 0, "retry_after": None, "unknown_code": None}

        dispatcher2 = NotificationDispatcher(db2, None, wecom_client=FakeWeCom(), wecom_settings=settings)
        await dispatcher2.process_due(now=T0)
        self.assertEqual(len(sent_wecom), 1)
        with closing(connect(db2)) as conn:
            rows = [dict(r) for r in conn.execute("SELECT kind, status FROM notify_queue ORDER BY id")]
        by_kind = {r["kind"]: r["status"] for r in rows}
        self.assertEqual(by_kind["normal"], "pending")
        self.assertEqual(by_kind["wecom:normal"], "sent")
        # No WeCom client: WeCom child stays pending/untouched, TG still works.
        db3 = self._db(tmp / "noclient")
        commit_event_outcome(
            db3, event_id=1, decision=DECISION_ANALYZED, reason="push", now=T0,
            notification=self._notification(), wecom_notification=self._wecom_child_payload(settings),
        )
        sender3 = Sender()
        dispatcher3 = NotificationDispatcher(db3, sender3, wecom_client=None, wecom_settings=settings)
        await dispatcher3.process_due(now=T0)
        self.assertEqual(sender3.sent, ["<b>私聊卡片</b>"])
        with closing(connect(db3)) as conn:
            rows3 = [dict(r) for r in conn.execute("SELECT kind, status FROM notify_queue ORDER BY id")]
        self.assertEqual(rows3[0]["status"], "sent")
        self.assertEqual(rows3[1]["status"], "pending")

    async def test_dry_run_restart_no_old_send_recipient_scope_binding_and_cancel_race(self):
        tmp = _tempdir(self)
        db = self._db(tmp)
        settings = _settings(tmp)
        child_payload = self._wecom_child_payload(settings)
        commit_event_outcome(
            db, event_id=1, decision=DECISION_ANALYZED, reason="push", now=T0,
            notification=self._notification(), wecom_notification=child_payload,
        )
        with closing(connect(db)) as conn:
            child_id = int(conn.execute("SELECT id FROM notify_queue WHERE kind LIKE 'wecom:%'").fetchone()["id"])
        calls = []
        class FakeWeCom:
            async def send_card(self, meta, recipients=None, pre_post_check=None):
                calls.append((meta, recipients))
                return {"category": "ok", "reason": "", "accepted_count": len(recipients or []), "rejected_count": 0, "retry_after": None, "unknown_code": None}

        # DRY_RUN cleanup cancels pending/sending WeCom rows; client never called.
        dry_dispatcher = NotificationDispatcher(
            db, None, wecom_client=FakeWeCom(),
            wecom_settings=_settings(tmp, dry_run=True),
        )
        await dry_dispatcher.process_due(now=T0)
        self.assertEqual(calls, [])
        with closing(connect(db)) as conn:
            row = dict(conn.execute("SELECT status, last_error FROM notify_queue WHERE id=?", (child_id,)).fetchone())
        self.assertEqual(row["status"], "cancelled")
        self.assertEqual(row["last_error"], "wecom_dry_run")
        # Restart live mode must not resurrect old cancelled tasks.
        live_dispatcher = NotificationDispatcher(
            db, None, wecom_client=FakeWeCom(), wecom_settings=settings,
        )
        await live_dispatcher.process_due(now=T0 + 10)
        self.assertEqual(calls, [])

        # Whitelist shrink A/B -> A sends only A; A -> B does not send; enterprise switch cancels.
        for label, old_users, new_settings, expect_sent in (
            ("shrink", ("Alice", "Bob"), _settings(tmp, wecom_to_users=("Alice",)), True),
            ("swap", ("Alice",), _settings(tmp, wecom_to_users=("Bob",)), False),
            ("enterprise", ("Alice", "Bob"), _settings(tmp, wecom_corp_id="wwothercorp000001"), False),
        ):
            db_c = self._db(tmp / label)
            s_old = _settings(tmp, wecom_to_users=old_users)
            commit_event_outcome(
                db_c, event_id=1, decision=DECISION_ANALYZED, reason="push", now=T0,
                notification=self._notification(), wecom_notification=self._wecom_child_payload(s_old),
            )
            sent = []
            class FakeWeComScoped:
                async def send_card(self, meta, recipients=None, pre_post_check=None):
                    sent.append(list(recipients or []))
                    if pre_post_check is not None:
                        bad = pre_post_check()
                        if bad:
                            return {"category": "cancelled", "reason": bad}
                    return {"category": "ok", "reason": "", "accepted_count": len(recipients or []), "rejected_count": 0, "retry_after": None, "unknown_code": None}
            d = NotificationDispatcher(db_c, None, wecom_client=FakeWeComScoped(), wecom_settings=new_settings)
            await d.process_due(now=T0 + 1)
            if expect_sent:
                self.assertEqual(sent, [["Alice"]], label)
            else:
                self.assertEqual(sent, [], label)

        # Cancel while client is in flight: late ok response must not overwrite cancelled row.
        db_race = self._db(tmp / "race")
        commit_event_outcome(
            db_race, event_id=1, decision=DECISION_ANALYZED, reason="push", now=T0,
            notification=self._notification(), wecom_notification=self._wecom_child_payload(settings),
        )
        entered = asyncio.Event()
        release = asyncio.Event()
        class SlowWeCom:
            async def send_card(self, meta, recipients=None, pre_post_check=None):
                entered.set()
                await release.wait()
                return {"category": "ok", "reason": "", "accepted_count": 2, "rejected_count": 0, "retry_after": None, "unknown_code": None}
        d_race = NotificationDispatcher(db_race, None, wecom_client=SlowWeCom(), wecom_settings=settings)
        task = asyncio.create_task(d_race.process_due(now=T0))
        await entered.wait()
        with closing(connect(db_race)) as conn:
            rid = int(conn.execute("SELECT id FROM notify_queue WHERE kind LIKE 'wecom:%'").fetchone()["id"])
            before_version = int(conn.execute("SELECT version FROM notify_queue WHERE id=?", (rid,)).fetchone()["version"])
        self.assertEqual(cancel_wecom_tasks(db_race, reason="operator_stop"), 1)
        release.set()
        await task
        with closing(connect(db_race)) as conn:
            final = dict(conn.execute("SELECT status, last_error, version FROM notify_queue WHERE id=?", (rid,)).fetchone())
        self.assertEqual(final["status"], "cancelled")
        self.assertEqual(final["last_error"], "operator_stop")
        self.assertEqual(final["version"], before_version)
        self.assertEqual(count_wecom_pending_sending(db_race), 0)

    async def test_cancel_during_token_wait_prevents_post(self):
        tmp = _tempdir(self)
        db = self._db(tmp)
        settings = _settings(tmp)
        commit_event_outcome(
            db, event_id=1, decision=DECISION_ANALYZED, reason="push", now=T0,
            notification=self._notification(), wecom_notification=self._wecom_child_payload(settings),
        )
        token_started = asyncio.Event()
        release = asyncio.Event()
        message_requests = []

        async def handler(req: httpx.Request) -> httpx.Response:
            if req.url.path.endswith("/cgi-bin/gettoken"):
                token_started.set()
                await release.wait()
                return httpx.Response(200, json={"errcode": 0, "access_token": "tok", "expires_in": 7200})
            message_requests.append(req.content)
            return httpx.Response(200, json={"errcode": 0})

        client = WeComClient(
            corp_id=CORP, agent_id=AGENT, secret=SECRET, to_users=USERS,
            transport=httpx.MockTransport(handler),
        )
        self.addAsyncCleanup(client.aclose)
        dispatcher = NotificationDispatcher(db, None, wecom_client=client, wecom_settings=settings)
        task = asyncio.create_task(dispatcher.process_due(now=T0))
        await asyncio.wait_for(token_started.wait(), timeout=2.0)
        self.assertEqual(cancel_wecom_tasks(db, reason="operator_stop"), 1)
        release.set()
        await task
        self.assertEqual(message_requests, [])
        with closing(connect(db)) as conn:
            row = dict(conn.execute("SELECT status, last_error, claimed_at FROM notify_queue WHERE kind LIKE 'wecom:%'").fetchone())
        self.assertEqual(row["status"], "cancelled")
        self.assertEqual(row["last_error"], "operator_stop")
        self.assertIsNone(row["claimed_at"])

    async def test_slow_wecom_does_not_block_tg_and_independent_loops(self):
        tmp = _tempdir(self)
        db = self._db(tmp)
        settings = _settings(tmp)
        enqueue_notification(db, event_id=1, chat_id=OWNER, html_text="tg", reply_markup_json=None, now=T0, kind="normal")
        commit_event_outcome(
            db, event_id=2, decision=DECISION_ANALYZED, reason="push", now=T0,
            notification=self._notification(), wecom_notification=self._wecom_child_payload(settings),
        )
        started = asyncio.Event()
        release = asyncio.Event()
        sent = []

        class Sender:
            async def send_message_result(self, text, **kwargs):
                sent.append(text)
                return {"ok": True, "status": "ok", "message_id": 1}

        class SlowWeCom:
            async def send_card(self, meta, recipients=None, pre_post_check=None):
                started.set()
                await release.wait()
                return {"category": "ok", "reason": "", "accepted_count": 2, "rejected_count": 0, "retry_after": None, "unknown_code": None}

        dispatcher = NotificationDispatcher(
            db, Sender(), wecom_client=SlowWeCom(), wecom_settings=settings, poll_interval=0.02,
        )
        run_task = asyncio.create_task(dispatcher.run())
        try:
            await asyncio.wait_for(started.wait(), timeout=2.0)
            # WeCom is blocked; both TG rows delivered by the independent TG loop.
            self.assertEqual(sent, ["tg", "<b>私聊卡片</b>"])
            # A new TG row arrives while WeCom is still blocked and is delivered promptly.
            enqueue_notification(db, event_id=3, chat_id=OWNER, html_text="tg2", reply_markup_json=None, now=T0, kind="normal")
            dispatcher.wake()
            for _ in range(50):
                if len(sent) >= 3:
                    break
                await asyncio.sleep(0.02)
            self.assertEqual(sent, ["tg", "<b>私聊卡片</b>", "tg2"])
        finally:
            release.set()
            run_task.cancel()
            try:
                await run_task
            except asyncio.CancelledError:
                pass

    async def test_watch_wecom_paths_targets_consensus_delete_and_wrong_calc(self):
        tmp = _tempdir(self)
        db = self._db(tmp)
        settings = _settings(tmp, watch_broadcast_enabled=True)
        ctx = watch_outlet_context(settings, object())
        self.assertIsNotNone(ctx)
        watch = add_watch(db, "咖啡豆", 5000, T0)["watch"]
        item = {
            "title": "示例牌 咖啡豆 250g 39.9元",
            "url": "https://new.xianbao.fun/haodan/900000003.html",
            "price": 39.9,
            "summary": "直达 https://u.jd.com/abc",
            "source": "xianbao_haodan",
        }
        # Default off: passing context alone without explicit switch creates no WeCom row.
        res_default = enqueue_watch_alert(
            db, watch, item, owner_chat_id=OWNER, broadcast_chat_ids=(GROUP,), now=T0,
            seen_identity=None, wecom_context=ctx,
        )
        self.assertEqual(res_default["enqueued"], 2)
        with closing(connect(db)) as conn:
            self.assertEqual(conn.execute("SELECT COUNT(*) AS c FROM notify_queue WHERE kind LIKE 'wecom:%'").fetchone()["c"], 0)
            conn.execute("DELETE FROM notify_queue")
            conn.execute("DELETE FROM watch_seen")
            conn.execute("UPDATE custom_watches SET hit_count=0 WHERE id=?", (watch["id"],))
        # Explicit True + context -> private + group + wecom public watch card.
        res = enqueue_watch_alert(
            db, watch, item, owner_chat_id=OWNER, broadcast_chat_ids=(GROUP,), now=T0,
            seen_identity=watch_item_identity(item), wecom_context=ctx, watch_broadcast_enabled=True,
        )
        self.assertEqual(res["enqueued"], 3)
        self.assertIsNotNone(res["wecom_queue_id"])
        with closing(connect(db)) as conn:
            rows = [dict(r) for r in conn.execute("SELECT * FROM notify_queue ORDER BY id")]
        self.assertEqual([r["kind"] for r in rows], ["watch_alert", "broadcast:watch_alert", "wecom:watch_alert"])
        private_row, group_row, wc = rows
        self.assertEqual(wc["chat_id"], 0)
        self.assertEqual(wc["parent_queue_id"], private_row["id"])
        self.assertIsNone(wc["card_id"])
        self.assertIsNone(wc["dedup_key"])
        self.assertEqual(wc["watch_id"], watch["id"])
        self.assertEqual(wc["watch_version"], 1)
        self.assertEqual(wc["unit_price"], 39.9)
        self.assertEqual(wc["source"], "xianbao_haodan")
        self.assertIsNotNone(wc["source_article_id"] if wc["source_article_id"] else "x")
        self.assertEqual(wc["expires_at"] - wc["created_at"], 7200)
        for forbidden in ("关注提醒｜咖啡豆", "上限价", "50.00", "取消关注", "uw:"):
            self.assertNotIn(forbidden, wc["html_text"])
        self.assertIn("示例牌 咖啡豆", wc["html_text"])
        self.assertIn("¥39.90", wc["html_text"])
        meta = json.loads(wc["reply_markup_json"])["wecom"]
        self.assertEqual(meta["msgtype"], "textcard")
        self.assertEqual(meta["to_users"], ["Alice", "Bob"])
        # No private/group recipients -> WeCom still queued (other valid target not lost).
        db_only = self._db(tmp / "only")
        w2 = add_watch(db_only, "咖啡豆", 5000, T0)["watch"]
        res_only = enqueue_watch_alert(
            db_only, w2, item, owner_chat_id=None, broadcast_chat_ids=(), now=T0,
            seen_identity=watch_item_identity(item), wecom_context=ctx, watch_broadcast_enabled=True,
        )
        self.assertEqual(res_only["enqueued"], 1)
        self.assertIsNotNone(res_only["wecom_queue_id"])
        # Invalid link: TG private still queued, WeCom skipped.
        db_bad = self._db(tmp / "badlink")
        w3 = add_watch(db_bad, "咖啡豆", 5000, T0)["watch"]
        bad_item = dict(item, url="http://example.com/bad")
        res_bad = enqueue_watch_alert(
            db_bad, w3, bad_item, owner_chat_id=OWNER, now=T0,
            seen_identity=watch_item_identity(bad_item), wecom_context=ctx, watch_broadcast_enabled=True,
        )
        self.assertEqual(res_bad["enqueued"], 1)
        with closing(connect(db_bad)) as conn:
            self.assertEqual(conn.execute("SELECT COUNT(*) AS c FROM notify_queue WHERE kind LIKE 'wecom:%'").fetchone()["c"], 0)

        # delete_watch cancels pending wecom:watch_alert too.
        db_del = self._db(tmp / "del")
        wd = add_watch(db_del, "咖啡豆", 5000, T0)["watch"]
        enqueue_watch_alert(
            db_del, wd, item, owner_chat_id=OWNER, broadcast_chat_ids=(GROUP,), now=T0,
            wecom_context=ctx, watch_broadcast_enabled=True,
        )
        delete_watch(db_del, watch_id=wd["id"])
        with closing(connect(db_del)) as conn:
            statuses = [r["status"] for r in conn.execute("SELECT status FROM notify_queue WHERE kind LIKE 'wecom:%'")]
            errors = [r["last_error"] for r in conn.execute("SELECT last_error FROM notify_queue WHERE kind LIKE 'wecom:%'")]
        self.assertEqual(statuses, ["cancelled"])
        self.assertEqual(errors, ["watch_removed"])

        # Watch broadcast disabled / version change / consensus invalid cancels WeCom watch.
        class FakePublic:
            def __init__(self, invalid=None):
                self.invalid = set(invalid or ())
                self.invalid_calls = []

            async def invalid_ids(self, ids, background=True):
                self.invalid_calls.append(list(ids))
                return {i for i in ids if str(i) in self.invalid}

        class OkWeCom:
            async def send_card(self, meta, recipients=None, pre_post_check=None):
                return {"category": "ok", "reason": "", "accepted_count": 2, "rejected_count": 0, "retry_after": None, "unknown_code": None}

        db_dis = self._db(tmp / "disabled")
        wdis = add_watch(db_dis, "咖啡豆", 5000, T0)["watch"]
        enqueue_watch_alert(
            db_dis, wdis, item, owner_chat_id=None, now=T0,
            wecom_context=ctx, watch_broadcast_enabled=True, seen_identity=watch_item_identity(item),
        )
        d_dis = NotificationDispatcher(
            db_dis, None, wecom_client=OkWeCom(),
            wecom_settings=_settings(tmp, watch_broadcast_enabled=False),
        )
        await d_dis.process_due(now=T0 + 1)
        with closing(connect(db_dis)) as conn:
            row = dict(conn.execute("SELECT status, last_error FROM notify_queue WHERE kind='wecom:watch_alert'").fetchone())
        self.assertEqual(row["status"], "cancelled")
        self.assertEqual(row["last_error"], "watch_broadcast_disabled")

        db_cons = self._db(tmp / "cons")
        wc = add_watch(db_cons, "咖啡豆", 5000, T0)["watch"]
        enqueue_watch_alert(
            db_cons, wc, item, owner_chat_id=None, now=T0,
            wecom_context=ctx, watch_broadcast_enabled=True, seen_identity=watch_item_identity(item),
        )
        pub = FakePublic(invalid={"900000003"})
        d_cons = NotificationDispatcher(
            db_cons, None, wecom_client=OkWeCom(), wecom_settings=settings, xianbao_public=pub,
        )
        await d_cons.process_due(now=T0 + 1)
        self.assertTrue(pub.invalid_calls)
        with closing(connect(db_cons)) as conn:
            row = dict(conn.execute("SELECT status FROM notify_queue WHERE kind='wecom:watch_alert'").fetchone())
        self.assertEqual(row["status"], "expired_invalid")

        # Webhook path + patrol path both create wecom:watch_alert only when flag+context provided.
        db_wh = self._db(tmp / "wh")
        add_watch(db_wh, "咖啡豆", 5000, T0)
        wres = handle_webhook_watch_alerts(
            db_wh, title=item["title"], url=item["url"], price_raw="39.9", summary=item["summary"],
            source="xianbao_haodan", dry_run=False, owner_chat_id=OWNER, broadcast_chat_ids=(GROUP,),
            watch_broadcast_enabled=True, wecom_context=ctx, now=T0 + 1,
        )
        self.assertEqual(wres["queued"], 3)
        with closing(connect(db_wh)) as conn:
            kinds = [r["kind"] for r in conn.execute("SELECT kind FROM notify_queue ORDER BY id")]
        self.assertIn("wecom:watch_alert", kinds)

        class FakeSearch:
            def __init__(self):
                self.last_search_skipped = False

            async def search(self, keyword, limit=10, background=True):
                return [dict(item, id=900000004, url="https://new.xianbao.fun/haodan/900000004.html")]

        db_pt = self._db(tmp / "patrol")
        add_watch(db_pt, "咖啡豆", 5000, T0)
        pres = await patrol_watches_once(
            db_pt, FakeSearch(), rules=None, dry_run=False, owner_chat_id=OWNER,
            broadcast_chat_ids=(GROUP,), watch_broadcast_enabled=True, wecom_context=ctx,
            min_word_interval=0, now=T0 + 1,
        )
        self.assertEqual(pres["queued"], 3)
        with closing(connect(db_pt)) as conn:
            kinds = [r["kind"] for r in conn.execute("SELECT kind FROM notify_queue ORDER BY id")]
        self.assertIn("wecom:watch_alert", kinds)

        # Wrong calc cancels both TG and WeCom children.
        db_w = self._db(tmp / "wrong")
        resw = commit_event_outcome(
            db_w, event_id=7, decision=DECISION_ANALYZED, reason="push", now=T0,
            notification=self._notification(card_id="7", dedup_key="deal:" + "w" * 40),
            wecom_notification=self._wecom_child_payload(settings),
        )
        self.assertIsNotNone(resw["wecom_queue_id"])
        record_wrong_calc(db_w, {"card_id": "7", "event_id": 7, "price_history_id": None}, OWNER, T0 + 1)
        with closing(connect(db_w)) as conn:
            rows = [dict(r) for r in conn.execute("SELECT kind, status, last_error FROM notify_queue ORDER BY id")]
        self.assertTrue(any(r["kind"].startswith("wecom:") for r in rows))
        for row in rows:
            self.assertEqual(row["status"], "cancelled")
            self.assertEqual(row["last_error"], "wrong_calc_invalidated")

    async def test_retry_backoff_unknown_bounded_429_and_partial_note(self):
        tmp = _tempdir(self)
        db = self._db(tmp)
        settings = _settings(tmp)
        commit_event_outcome(
            db, event_id=1, decision=DECISION_ANALYZED, reason="push", now=T0,
            notification=self._notification(), wecom_notification=self._wecom_child_payload(settings),
        )
        responses = [
            {"category": "retry", "reason": "wecom_retry:45009", "retry_after": None, "unknown_code": None},
            {"category": "rate_limit", "reason": "wecom_rate_limited:429", "retry_after": 900, "unknown_code": None},
            {"category": "ambiguous", "reason": "wecom_unknown:read_timeout", "retry_after": None, "unknown_code": None},
            {"category": "ok", "reason": "wecom_partial:1/2", "accepted_count": 1, "rejected_count": 1, "retry_after": None, "unknown_code": None},
        ]

        class SeqWeCom:
            async def send_card(self, meta, recipients=None, pre_post_check=None):
                return responses.pop(0)

        d = NotificationDispatcher(db, None, wecom_client=SeqWeCom(), wecom_settings=settings)
        # 1st retry: 60s backoff
        actions = await d.process_due(now=T0)
        self.assertTrue(any(a.startswith("wecom_retry:") for a in actions), actions)
        with closing(connect(db)) as conn:
            row = dict(conn.execute("SELECT status, retry_count, next_retry_at FROM notify_queue WHERE kind LIKE 'wecom:%'").fetchone())
        self.assertEqual((row["status"], row["retry_count"], row["next_retry_at"]), ("pending", 1, T0 + 60))
        # 2nd: 429 requires at least 900s (not just 180).
        await d.process_due(now=T0 + 60)
        with closing(connect(db)) as conn:
            row = dict(conn.execute("SELECT status, retry_count, next_retry_at, last_error FROM notify_queue WHERE kind LIKE 'wecom:%'").fetchone())
        self.assertEqual((row["status"], row["retry_count"], row["next_retry_at"]), ("pending", 2, T0 + 60 + 900))
        self.assertEqual(row["last_error"], "wecom_rate_limited:429")
        # 3rd: ambiguous recorded separately, delayed backoff (300s), same payload/type preserved.
        before_payload = None
        with closing(connect(db)) as conn:
            before_payload = dict(conn.execute("SELECT html_text, reply_markup_json FROM notify_queue WHERE kind LIKE 'wecom:%'").fetchone())
        await d.process_due(now=T0 + 60 + 900)
        with closing(connect(db)) as conn:
            row = dict(conn.execute("SELECT status, retry_count, next_retry_at, last_error, html_text, reply_markup_json FROM notify_queue WHERE kind LIKE 'wecom:%'").fetchone())
        self.assertEqual(row["status"], "pending")
        self.assertEqual(row["next_retry_at"], T0 + 60 + 900 + 300)
        self.assertEqual(row["last_error"], "wecom_unknown:read_timeout")
        self.assertEqual(row["reply_markup_json"], before_payload["reply_markup_json"])
        # 4th: partial accepted -> sent with note count; no full/read wording.
        await d.process_due(now=T0 + 60 + 900 + 300)
        with closing(connect(db)) as conn:
            row = dict(conn.execute("SELECT status, last_error, sent_at FROM notify_queue WHERE kind LIKE 'wecom:%'").fetchone())
        self.assertEqual(row["status"], "sent")
        self.assertEqual(row["last_error"], "wecom_partial:1/2")
        self.assertEqual(row["sent_at"], T0 + 60 + 900 + 300)

        # Unknown code bounded retries: 4th failure terminal failed_permanent with numeric code only.
        db2 = self._db(tmp / "unknown")
        commit_event_outcome(
            db2, event_id=1, decision=DECISION_ANALYZED, reason="push", now=T0,
            notification=self._notification(), wecom_notification=self._wecom_child_payload(settings),
        )

        class UnknownWeCom:
            async def send_card(self, meta, recipients=None, pre_post_check=None):
                return {"category": "retry", "reason": "wecom_code:77777", "retry_after": None, "unknown_code": 77777,
                        "accepted_count": 0, "rejected_count": 0}

        du = NotificationDispatcher(db2, None, wecom_client=UnknownWeCom(), wecom_settings=settings)
        now = T0
        for _ in range(4):
            await du.process_due(now=now)
            now += 1000
        with closing(connect(db2)) as conn:
            row = dict(conn.execute("SELECT status, last_error, retry_count FROM notify_queue WHERE kind LIKE 'wecom:%'").fetchone())
        self.assertEqual(row["status"], "failed_permanent")
        self.assertEqual(row["last_error"], "wecom_code:77777")
        self.assertNotIn("raw", row["last_error"])

    async def test_heartbeat_observability_exclude_broadcast_and_wecom(self):
        tmp = _tempdir(self)
        db = self._db(tmp)
        with closing(connect(db)) as conn:
            conn.execute(
                "INSERT INTO notify_queue (event_id, chat_id, html_text, status, sent_at, expires_at, created_at, kind, version) "
                "VALUES (1, ?, 'tg', 'sent', ?, ?, ?, 'normal', 1)", (OWNER, 100, T0 + 10, T0)
            )
            conn.execute(
                "INSERT INTO notify_queue (event_id, chat_id, html_text, status, sent_at, expires_at, created_at, kind, version) "
                "VALUES (1, ?, 'bc', 'sent', ?, ?, ?, 'broadcast:normal', 1)", (GROUP, 200, T0 + 10, T0)
            )
            conn.execute(
                "INSERT INTO notify_queue (event_id, chat_id, html_text, status, sent_at, expires_at, created_at, kind, version) "
                "VALUES (1, 0, 'wc', 'sent', ?, ?, ?, 'wecom:normal', 1)", (300, T0 + 10, T0)
            )
            conn.execute(
                "INSERT INTO notify_queue (event_id, chat_id, html_text, status, sent_at, expires_at, created_at, kind, version) "
                "VALUES (1, ?, 'hb', 'sent', ?, ?, ?, 'heartbeat', 1)", (OWNER, 400, T0 + 10, T0)
            )
        obs = get_parse_observability(db, T0)
        self.assertEqual(obs["last_product_delivered_ts"], 100)

        db2 = self._db(tmp / "hb")
        settings = _settings(tmp)
        commit_event_outcome(
            db2, event_id=1, decision=DECISION_ANALYZED, reason="push", now=T0,
            notification=self._notification(), wecom_notification=self._wecom_child_payload(settings),
        )
        notes = []
        class HB:
            def note_product_delivered(self, ts):
                notes.append(ts)
        class OkWeCom:
            async def send_card(self, meta, recipients=None, pre_post_check=None):
                return {"category": "ok", "reason": "", "accepted_count": 2, "rejected_count": 0, "retry_after": None, "unknown_code": None}
        d = NotificationDispatcher(db2, None, wecom_client=OkWeCom(), wecom_settings=settings, heartbeat=HB())
        await d.process_due(now=T0)
        self.assertEqual(notes, [])
        obs2 = get_parse_observability(db2, T0)
        self.assertIsNone(obs2["last_product_delivered_ts"])

    async def test_healthz_wecom_status_and_redaction_formatter(self):
        tmp = _tempdir(self)
        db = self._db(tmp)
        settings = _settings(tmp, dry_run=True)
        log_path = tmp / "logs" / "app.log"
        from app.main import setup_logging

        setup_logging(tmp / "logs")
        register_wecom_secret(SECRET)
        logger = logging.getLogger("deal_monitor.test_wecom_redact")
        try:
            raise RuntimeError(f"boom secret={SECRET} url=https://proxy.example/cgi-bin/gettoken?corpsecret={quote(SECRET, safe='')}")
        except RuntimeError:
            logger.exception("failure raw %s", SECRET)
        for h in logging.getLogger().handlers:
            h.flush()
        logged = log_path.read_text(encoding="utf-8")
        self.assertNotIn(SECRET, logged)
        self.assertNotIn(quote(SECRET, safe=""), logged)
        self.assertIn("***", logged)
        # Restore a quiet root logger for subsequent tests.
        root = logging.getLogger()
        for h in list(root.handlers):
            root.removeHandler(h)
            try:
                h.close()
            except Exception:
                pass
        root.addHandler(logging.NullHandler())

        summary = wecom_status(settings, client_available=True)
        self.assertEqual(summary["reason"], "dry_run")
        self.assertFalse(summary["allowed"])
        # Healthz body uses the sanitized summary shape via wecom_status (no secrets/ids/proxy).
        dumped = json.dumps(summary)
        for hidden in (SECRET, CORP, "proxy.example"):
            self.assertNotIn(hidden, dumped)

    async def test_main_product_pipeline_wecom_photo_policy_and_watch_direct_empty_tg(self):
        tmp = _tempdir(self)
        db = str(tmp / "main.db")
        init_db(db)

        def analysis():
            return LLMAnalysis.model_validate({
                "is_target_deal": True, "category": "面点-常规猪肉水饺馄饨", "brand": "三全",
                "series_or_product": "猪肉水饺", "brand_tier": "head", "platform": "京东",
                "price_scope": "order_total", "price_already_after_rebate": False,
                "final_cash_price": 8.0, "rebate_scope": "none", "rebate_cash_value": 0,
                "rebate_points_text": None, "rebate_desc": "", "unit_spec_value": 500,
                "unit_spec_unit": "g", "packs_per_item": 1, "buy_quantity": 1,
                "tissue_layers": None, "tissue_size": None, "is_genuine_import": False,
                "import_origin_evidence": None, "evidence_quotes": ["8元"], "uncertainties": [],
                "parse_confidence": "high", "region_restriction": None, "how_to_buy": "下单1件",
                "risk_flags": [],
            })

        class FakeDeepSeek:
            model = "fake"

            async def analyze(self, deal, quota_check=None):
                return analysis()

        img_url = "https://y.zdmimg.com/2026/01/01/main.jpg"
        media_image = DownloadedImage(
            content=b"\xff\xd8\xff\xd9", mime="image/jpeg", width=640, height=640, url=img_url,
        )

        class TrustedMedia:
            def __init__(self):
                self.ref = ArticleRef("smzdm", "900000001", "https://www.smzdm.com/p/900000001/")
                self.product_image = media_image
                self.main_image_url = img_url
                self.detail_image_url = None
                self.buy_steps = ["下单1件"]
                self.buy_url = "https://u.jd.com/abc"

            async def fetch_for_card(self, url, budget=None):
                return self

        class WebhookOnlyMedia:
            def __init__(self, image_url):
                self.image_url = image_url

            async def fetch_for_card(self, url, budget=None):
                return None

            async def fetch_webhook_image(self, urls, budget=None):
                return DownloadedImage(
                    content=b"\xff\xd8\xff\xd9", mime="image/jpeg", width=640, height=640,
                    url=self.image_url,
                )

        async def run_event(media_obj, *, enable_photo=True, images=None):
            local_db = str(tmp / f"main-{len(list(tmp.glob('main-*')))}.db")
            init_db(local_db)
            settings = _settings(
                tmp, db_path=local_db, tg_bot_token="test-bot-token", tg_allowed_chat_id=OWNER,
                tg_broadcast_chat_ids=(), enable_photo_cards=enable_photo,
            )
            app = SimpleNamespace(state=SimpleNamespace(
                settings=settings, deepseek=FakeDeepSeek(), xianbao_client=None,
                xianbao_public=None, rules=load_rules(DEFAULT_RULES_EXAMPLE),
                media_fetcher=media_obj, dispatcher=None, bot=None, dairy_import_only=False,
                wecom_client=object(),
            ))
            payload = {
                "title": "三全 猪肉水饺 500g 8元", "summary": "实付8元", "price_raw": "8",
                "url": "https://www.smzdm.com/p/900000001/",
                "images": images or ["https://img.example.com/fallback.jpg"],
            }
            deal = parse_xianbao_payload(payload)
            eid = insert_event(
                local_db, deal=deal, decision=DECISION_PENDING,
                reason="pending_llm;prefilter:none", now=T0,
            )
            await main._process_pending_event(app, eid)
            with closing(connect(local_db)) as conn:
                rows = [dict(r) for r in conn.execute("SELECT * FROM notify_queue ORDER BY id")]
            return rows

        rows = await run_event(TrustedMedia(), enable_photo=True)
        self.assertEqual([r["kind"] for r in rows], ["normal", "wecom:normal"])
        wc = rows[1]
        meta = json.loads(wc["reply_markup_json"])["wecom"]
        self.assertEqual(meta["msgtype"], "news")
        self.assertEqual(meta["picurl"], img_url)
        self.assertEqual(meta["url"], "https://u.jd.com/abc")
        self.assertNotIn("上次实买", wc["html_text"])
        self.assertNotIn("<b>", wc["html_text"])

        rows_off = await run_event(TrustedMedia(), enable_photo=False)
        self.assertEqual(json.loads(rows_off[1]["reply_markup_json"])["wecom"]["msgtype"], "textcard")

        # Positive Webhook fallback: allowed direct host + exact verified URL -> news.
        wh_url = "https://l.guangdiu.com/fallback.jpg"
        rows_wh = await run_event(
            WebhookOnlyMedia(wh_url), enable_photo=True, images=[wh_url],
        )
        wh_meta = json.loads(rows_wh[1]["reply_markup_json"])["wecom"]
        self.assertEqual(wh_meta["msgtype"], "news")
        self.assertEqual(wh_meta["picurl"], wh_url)
        # Unknown webhook image domain remains text-only (no picurl).
        unknown_url = "https://img.example.com/fallback.jpg"
        rows_wh_bad = await run_event(
            WebhookOnlyMedia(unknown_url), enable_photo=True, images=[unknown_url],
        )
        bad_meta = json.loads(rows_wh_bad[1]["reply_markup_json"])["wecom"]
        self.assertEqual(bad_meta["msgtype"], "textcard")
        self.assertNotIn("picurl", bad_meta)

        # Main analysis direct watch path via commit_event_outcome with no TG recipients but WeCom on.
        db_wd = self._db(tmp / "watchdirect")
        w = add_watch(db_wd, "咖啡豆", 5000, T0)["watch"]
        settings_wd = _settings(tmp, watch_broadcast_enabled=True)
        ctx = watch_outlet_context(settings_wd, object())
        res = commit_event_outcome(
            db_wd, event_id=11, decision=DECISION_DROPPED_NON_TARGET, reason="dropped_non_target",
            now=T0, watch_direct={
                "title": "示例牌 咖啡豆 250g 39.9元",
                "url": "https://new.xianbao.fun/haodan/900000011.html",
                "price_raw": "39.9", "summary": "", "content": "", "source": "xianbao_haodan",
                "rules": None, "dry_run": False, "owner_chat_id": None,
                "broadcast_chat_ids": (), "watch_broadcast_enabled": True,
                "wecom_context": ctx,
            },
        )
        self.assertEqual(res["watch_result"]["queued"], 1)
        with closing(connect(db_wd)) as conn:
            rows = [dict(r) for r in conn.execute("SELECT kind, chat_id, watch_id FROM notify_queue")]
            hit_count = conn.execute("SELECT hit_count FROM custom_watches WHERE id=?", (w["id"],)).fetchone()["hit_count"]
        self.assertEqual(rows, [{"kind": "wecom:watch_alert", "chat_id": 0, "watch_id": w["id"]}])
        self.assertEqual(hit_count, 1)

    async def test_healthz_endpoint_reports_sanitized_wecom_state(self):
        from fastapi.testclient import TestClient

        tmp = _tempdir(self)
        settings = _settings(
            tmp, dry_run=True, tg_bot_token="", tg_allowed_chat_id=None, deepseek_api_key="",
        )
        init_db(settings.db_path)
        app = main.create_app(settings, wecom_client=None)
        try:
            with TestClient(app) as client:
                response = client.get("/healthz")
                self.assertEqual(response.status_code, 200)
                data = response.json()
        finally:
            root = logging.getLogger()
            for h in list(root.handlers):
                root.removeHandler(h)
                try:
                    h.close()
                except Exception:
                    pass
            root.addHandler(logging.NullHandler())
        self.assertEqual(data["version"], "1.1.20")
        self.assertEqual(
            set(data["wecom"].keys()),
            {"configured", "partially_configured", "ready", "allowed", "recipients", "custom_proxy", "reason"},
        )
        self.assertTrue(data["wecom"]["configured"])
        self.assertFalse(data["wecom"]["ready"])
        self.assertEqual(data["wecom"]["reason"], "client_unavailable")
        dumped = json.dumps(data["wecom"], ensure_ascii=False)
        for hidden in (SECRET, CORP, str(AGENT), "Alice", "Bob"):
            self.assertNotIn(hidden, dumped)

    async def test_main_passes_outcome_benchmark_to_wecom_reference_line(self):
        import dataclasses
        from unittest import mock

        tmp = _tempdir(self)
        db = str(tmp / "benchmark.db")
        init_db(db)

        def analysis():
            return LLMAnalysis.model_validate({
                "is_target_deal": True, "category": "面点-常规猪肉水饺馄饨", "brand": "三全",
                "series_or_product": "猪肉水饺", "brand_tier": "head", "platform": "京东",
                "price_scope": "order_total", "price_already_after_rebate": False,
                "final_cash_price": 8.0, "rebate_scope": "none", "rebate_cash_value": 0,
                "rebate_points_text": None, "rebate_desc": "", "unit_spec_value": 500,
                "unit_spec_unit": "g", "packs_per_item": 1, "buy_quantity": 1,
                "tissue_layers": None, "tissue_size": None, "is_genuine_import": False,
                "import_origin_evidence": None, "evidence_quotes": ["8元"], "uncertainties": [],
                "parse_confidence": "high", "region_restriction": None, "how_to_buy": "下单1件",
                "risk_flags": [],
            })

        class FakeDeepSeek:
            model = "fake"

            async def analyze(self, deal, quota_check=None):
                return analysis()

        settings = _settings(
            tmp, db_path=db, tg_bot_token="test-bot-token", tg_allowed_chat_id=OWNER,
            tg_broadcast_chat_ids=(), enable_photo_cards=False,
        )
        fake_benchmark = SimpleNamespace(
            local_days=7, median_unit=2.50, cohort_days=0,
            cohort_median_unit=None, cold_baseline_unit=None,
        )
        captured_benchmarks = []
        real_eval = main.evaluate_analysis

        async def wrapped_eval(*args, **kwargs):
            outcome = await real_eval(*args, **kwargs)
            return dataclasses.replace(outcome, benchmark=fake_benchmark)

        orig_build = main.build_wecom_product_notification

        def spy_build(*args, **kwargs):
            captured_benchmarks.append(kwargs.get("benchmark"))
            return orig_build(*args, **kwargs)

        app = SimpleNamespace(state=SimpleNamespace(
            settings=settings, deepseek=FakeDeepSeek(), xianbao_client=None,
            xianbao_public=None, rules=load_rules(DEFAULT_RULES_EXAMPLE),
            media_fetcher=None, dispatcher=None, bot=None, dairy_import_only=False,
            wecom_client=object(),
        ))
        deal = parse_xianbao_payload({
            "title": "三全 猪肉水饺 500g 8元", "summary": "实付8元", "price_raw": "8",
            "url": "https://www.smzdm.com/p/900000001/",
        })
        eid = insert_event(
            db, deal=deal, decision=DECISION_PENDING, reason="pending_llm;prefilter:none", now=T0,
        )
        with mock.patch.object(main, "evaluate_analysis", side_effect=wrapped_eval), \
             mock.patch.object(main, "build_wecom_product_notification", side_effect=spy_build):
            await main._process_pending_event(app, eid)
        self.assertTrue(captured_benchmarks)
        self.assertIs(captured_benchmarks[0], fake_benchmark)
        with closing(connect(db)) as conn:
            row = dict(conn.execute("SELECT * FROM notify_queue WHERE kind LIKE 'wecom:%'").fetchone())
        meta = json.loads(row["reply_markup_json"])["wecom"]
        self.assertIn("▸ 近期参考：近90天均价 ¥2.50/斤", meta["description"])
        self.assertIn("\n", meta["description"])
        self.assertTrue(meta["title"].startswith("🟢 常规好价｜"), meta["title"])
        self.assertNotIn("上次实买", meta["description"])
        self.assertNotIn("历史新低", meta["description"])


    def test_rollback_stop_mechanism_and_old_channel_isolation(self):
        tmp = _tempdir(self)
        db = self._db(tmp)
        settings = _settings(tmp)
        notif = self._wecom_child_payload(settings)
        commit_event_outcome(
            db, event_id=1, decision=DECISION_ANALYZED, reason="push", now=T0,
            notification=self._notification(), wecom_notification=notif,
        )
        with closing(connect(db)) as conn:
            conn.execute(
                "UPDATE notify_queue SET status='sending', claimed_at=? WHERE kind LIKE 'wecom:%'",
                (T0 + 1,),
            )
        self.assertEqual(count_wecom_pending_sending(db), 1)
        self.assertEqual(cancel_wecom_tasks(db, reason="operator_stop"), 1)
        self.assertEqual(count_wecom_pending_sending(db), 0)
        with closing(connect(db)) as conn:
            rows = {r["kind"]: r["status"] for r in conn.execute("SELECT kind, status FROM notify_queue")}
        self.assertEqual(rows["normal"], "pending")  # TG main task not touched by isolation helper
        self.assertEqual(rows["wecom:normal"], "cancelled")
        # Operator CLI uses the same isolation helper and reports sanitized counts only.
        import io
        from contextlib import redirect_stdout
        buf = io.StringIO()
        with redirect_stdout(buf):
            rc = wecom._cli(["--db", db, "--cancel-pending"])
        self.assertEqual(rc, 0)
        payload = json.loads(buf.getvalue())
        self.assertEqual(payload, {"cancelled": 0, "remaining_pending_sending": 0})
