"""Single Telegram Bot for Phase 2.

* Long Polling via httpx.AsyncClient; ONLY this client uses TG_PROXY (empty => direct).
* Strict auth: only TG_ALLOWED_CHAT_ID is answered; every other chat_id is silently ignored.
* All user-facing messages use parse_mode="HTML" with html.escape and no debug token jargon.
* Native Chinese menu via setMyCommands + direct Chinese triggers:
    帮助/菜单, 状态, 最近 [条数], 拉黑 关键词, 黑名单, 解封 关键词 (and slash equivalents).
* Read-only except dynamic blocklist commands (拉黑/解封); real-time deal cards are sent by
  NotificationDispatcher via send_message(..., disable_notification=False).
"""
from __future__ import annotations

import asyncio
import html
import json
import logging
import re
import time
import urllib.parse
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
from typing import Any

import httpx

from app import __version__
from app.benchmark import (
    XianbaoPriceClient,
    beijing_day_bounds,
    normalize_xianbao_market,
)
from app.cards import (
    CardDeliveryService,
    build_card_snapshot_data,
    build_item_match_key,
    build_reply_markup,
    media_cache_source,
    parse_callback_data,
    purchase_panel_markup,
    render_card_caption,
    render_card_plain,
)
from app.calculator import compute_price
from app.categories import valid_custom_categories
from app.config import CARD_LAYOUT_COMPACT, _normalize_card_layout, summarize_rules
from app.watches import (
    add_watch,
    call_public_search,
    complete_watch_baseline,
    delete_watch,
    extract_watch_price_cents,
    find_watch_by_keyword,
    get_watch,
    list_watches,
    parse_watch_args,
    resolve_watch_for_unwatch,
    seed_watch_seen,
)
from app.db import (
    add_dynamic_block,
    check_db_health,
    clear_bot_sessions,
    clear_category_state,
    clear_expired_bot_sessions,
    create_purchase_from_snapshot,
    restore_purchase,
    get_active_bot_session,
    get_card_snapshot,
    get_dashboard_stats,
    get_llm_usage,
    get_media_cache,
    get_parse_observability,
    get_purchase,
    get_purchase_by_card_chat,
    get_recent_kept_events,
    list_category_states,
    list_dynamic_blocklist,
    list_item_mutes,
    list_purchases,
    query_price_history_keyword,
    query_purchases_keyword,
    query_today_price_rows,
    record_unavailable,
    record_wrong_calc,
    remove_dynamic_block,
    remove_item_mutes,
    reserve_llm_call,
    save_media_cache,
    set_bot_session,
    set_category_state,
    set_item_mute,
    undo_purchase,
    update_card_snapshot,
    update_purchase_fields,
)
from app.health import HeartbeatMonitor
from app.llm_parser import LLMCapExceeded, LLMConfigError, LLMParseError, call_deepseek_analyze, is_config_llm_error
from app.media_fetcher import MediaFetcher
from app.models import RawDeal
from app.reports import (
    build_monthly_report,
    format_monthly_report_messages,
    parse_month_argument,
)
from app.ops_report import (
    OpsReportTooLong,
    OpsStatsUnavailable,
    aggregate_ops_report,
    format_ops_report,
    validate_ops_report_text,
)
from app.xianbao_public import (
    XianbaoPublicClient,
    XianbaoPublicError,
    XianbaoRateLimitError,
    article_id_from_record,
    extract_xianbao_article_id,
    format_coupon_messages,
    format_rank_messages,
    format_search_messages,
    is_invalid_consensus,
    parse_hot_choice,
)

logger = logging.getLogger("deal_monitor.telegram")

BJ_TZ = timezone(timedelta(hours=8), name="Asia/Shanghai")
TG_API_ROOT = "https://api.telegram.org"


@dataclass
class SendResult:
    """Structured Telegram send result (keeps legacy (ok, message_id) unpacking)."""

    ok: bool
    message_id: int | None = None
    status_code: int = 0
    error_code: int | None = None
    description: str = ""
    retry_after: int | None = None
    migrate_to_chat_id: int | None = None

    def __iter__(self):
        yield self.ok
        yield self.message_id

    def __bool__(self) -> bool:
        return bool(self.ok)

    def as_dict(self) -> dict[str, Any]:
        return {
            "ok": self.ok,
            "message_id": self.message_id,
            "status_code": self.status_code,
            "error_code": self.error_code,
            "description": self.description,
            "retry_after": self.retry_after,
            "migrate_to_chat_id": self.migrate_to_chat_id,
        }


def _telegram_error_fields(data: Any, status_code: int) -> dict[str, Any]:
    payload = data if isinstance(data, dict) else {}
    params = payload.get("parameters") if isinstance(payload.get("parameters"), dict) else {}

    def _as_int(value: Any) -> int | None:
        if value is None or isinstance(value, bool):
            return None
        try:
            return int(value)
        except (TypeError, ValueError):
            return None

    return {
        "status_code": int(status_code or 0),
        "error_code": _as_int(payload.get("error_code")),
        "description": str(payload.get("description") or ""),
        "retry_after": _as_int(params.get("retry_after")),
        "migrate_to_chat_id": _as_int(params.get("migrate_to_chat_id")),
    }

BOT_COMMANDS: list[dict[str, str]] = [
    {"command": "help", "description": "帮助/菜单：中文指令速查（日常逛车/个人账本/总闸与静音/系统状态）"},
    {"command": "hot", "description": "热榜 [今日|3小时]：线报酷公开热榜随手看"},
    {"command": "search", "description": "搜 关键词：线报酷本站线报搜索（前10条）"},
    {"command": "watch", "description": "关注 关键词 [上限价]：新增/更新随手关注盯货（例：关注 咖啡豆 50）"},
    {"command": "watches", "description": "关注列表：查看关注词、上限价与累计提醒次数"},
    {"command": "unwatch", "description": "取消关注 关键词/编号：移除关注词"},
    {"command": "coupon", "description": "红包 / 外卖券：长期红包与外卖券直达"},
    {"command": "recent", "description": "最近 [条数]：查看最近入站好价（默认5条）"},
    {"command": "today", "description": "今天：查看今日本地有效好价"},
    {"command": "price", "description": "查价 关键词：本地行情+个人实买+外部参考"},
    {"command": "buy", "description": "记账 内容：自然语言补记个人实买（例：记账 五常大米 5kg 39.9元）"},
    {"command": "bought", "description": "已买 [关键词]：查看个人实买记录"},
    {"command": "report", "description": "月报 [YYYY-MM]：家庭省钱月报与复购提醒"},
    {"command": "low", "description": "缺货 品类：放宽该品类推送档位"},
    {"command": "mute", "description": "静音 品类 [天数]：整类静音常规好价（默认30天）"},
    {"command": "normal", "description": "恢复 品类：恢复默认档位/解除同款静音"},
    {"command": "block", "description": "拉黑 关键词：加入全局总闸（下一条生效）"},
    {"command": "blocks", "description": "黑名单：查看当前动态黑名单"},
    {"command": "unblock", "description": "解封 关键词：移出动态黑名单"},
    {"command": "ops", "description": "运行统计：管理员私聊查看今日或昨日日报与实时积压"},
    {"command": "status", "description": "状态：运行状态、24小时过滤与DeepSeek用量"},
    {"command": "reload", "description": "重载规则：主人私聊安全重载 config/rules.yaml（失败保留原规则）"},
    {"command": "ping", "description": "连通性检查并返回当前北京时间"},
]

HELP_TEXT = (
    "💡 <b>deal-monitor 使用帮助（v1.1.30）</b>\n\n"
    "<b>【日常逛车】</b>\n"
    "<b>最近 [条数]</b>（<code>/recent 5</code>）：查看最新入站好价，默认 5 条、最多 10 条。\n"
    "<b>热榜 [今日|3小时]</b>（<code>/hot</code>）：线报酷公开热榜，默认 1 小时榜，可切今日或 3 小时榜。\n"
    "<b>搜 关键词</b>（<code>/search 咖啡豆</code>）：搜索线报酷本站线报（前 10 条，不含独立值得买流）。\n"
    "<b>关注 关键词 [上限价]</b>（<code>/watch 咖啡豆 50</code>）：新增/更新随手关注；建词静默同步历史不刷旧帖，此后新好价实时提醒（默认仅私聊，可一键取消关注；仅在 <code>WATCH_BROADCAST_ENABLED=true</code> 时同步公开群正文与企业微信公开关注卡，不含关注词/上限价/取消按钮）。\n"
    "<b>关注列表</b>（<code>/watches</code>）：查看正在盯的关键词、上限价与累计提醒次数。\n"
    "<b>取消关注 关键词|编号</b>（<code>/unwatch 咖啡豆</code>）：移除指定关注词。\n"
    "<b>红包 / 外卖券</b>（<code>/coupon</code>）：美团/饿了么/滴滴/酒店等长期红包与外卖券直达。\n"
    "<b>今天</b>（<code>/today</code>）：当日北京时间本地有效好价（最多 15 条，社区已失效/售罄共识的自动隐藏）。\n"
    "<b>查价 关键词</b>（<code>/price 关键词</code>）：近 90 天本地有效报价（天数/均价/最低/日期范围）+ 个人实买；本地无样本才查线报酷参考。\n\n"
    "<b>【个人账本】</b>\n"
    "<b>我买了</b>：推送卡片上的 🛒 按钮一键记入实买账本，确认卡可静音同款 30/15 天、改实付价、改数量、撤销。\n"
    "<b>记账 内容</b>（<code>/buy 五常大米 5kg 39.9元</code>）：自然语言补记超市/线下自购，缺规格或金额会提示补全。\n"
    "<b>已买 [关键词]</b>（<code>/bought</code>）：查看最近个人实买记录（实付单价/总额/距今天数）。\n"
    "<b>月报 [YYYY-MM]</b>（<code>/report</code>）：家庭省钱月报（实付现金支出、预计返利单列、可比交易占比与估算少花、分大类汇总、温和复购提醒）；默认当月。\n\n"
    "<b>【总闸与静音】</b>\n"
    "<b>缺货 品类</b>（<code>/low 品类</code>）：把该品类切为缺货放宽，达到或接近近 90 天均价即推送常规好价。\n"
    "<b>静音 品类 [天数]</b>（<code>/mute 品类 30</code>）：整类静音常规好价，默认 30 天自动恢复；破底漏价仍会提醒；不带参数查看档位/同款静音。\n"
    "<b>恢复 品类</b>（<code>/normal 品类</code>）：恢复默认档位；也支持「恢复 同款 关键词」「恢复 全部同款」解除同款静音。\n"
    "<b>拉黑 关键词</b>（<code>/block 关键词</code>）：加入全局总闸，标题或正文摘要命中立即拦截，无需重启。\n"
    "<b>黑名单</b>（<code>/blocks</code>）：查看全部动态拉黑词。\n"
    "<b>解封 关键词</b>（<code>/unblock 关键词</code>）：把关键词移出动态黑名单。\n\n"
    "<b>【系统状态】</b>\n"
    "<b>状态</b>（<code>/status</code>）：运行模式、24 小时收信/本地拦截/DeepSeek 用量、账本与推送情况。\n"
    "<b>运行统计</b>（<code>/ops</code> 或 <code>/ops yesterday</code>）：仅管理员私聊查看今日截至当前或昨日运行日报、模型额度与实时队列积压；只读，不占自动日报标记。\n"
    "<b>重载规则</b>（<code>/reload</code> 或「重载规则」）：仅主人私聊可用；完整保存 config/rules.yaml 后安全重载，失败继续使用原规则。\n"
    "<b>帮助 / 菜单</b>（<code>/help</code>）：查看本帮助。\n"
    "<b>ping</b>（<code>/ping</code>）：检查连通性并返回当前北京时间。\n\n"
    "<i>中文指令可直接发送，无需斜杠；卡片默认首屏优先展示价格明细图（无则主图）、买法步骤直接展开；按钮精简为 2 排：直达购买↗+看原文↗（无直达链则通栏去原文↗）/ 🛒 我买了、🚫 买不到、❌ 算错了。</i>"
)

_SOURCE_CN = {
    "xianbao_zdm": "值得买",
    "xianbao_haodan": "好单",
    "xianbao_weibo": "微博",
    "xianbao_site": "本站",
    "xianbao_mmb": "慢慢买",
    "xianbao_unknown": "线报",
    "xianbao": "线报",
}
_SOURCE_URL_RE = re.compile(r"^https?://\S+$", re.IGNORECASE)
_TAG_RE = re.compile(r"<[^>]+>")
RECENT_CHUNK_PLAIN_LIMIT = 3500
RECENT_CHUNK_HTML_LIMIT = 4000
PLAIN_FALLBACK_LIMIT = 3500


def html_to_plain(text: str, limit: int = PLAIN_FALLBACK_LIMIT) -> str:
    """Convert built HTML to short plain text for graceful fallback (never slice HTML)."""
    plain = _TAG_RE.sub("", str(text or ""))
    plain = html.unescape(plain)
    plain = re.sub(r"[ \t]+\n", "\n", plain)
    plain = re.sub(r"\n{3,}", "\n\n", plain).strip()
    if limit and len(plain) > limit:
        plain = plain[: max(0, limit - 1)] + "…"
    return plain


def _plain_text_len(html_text: str) -> int:
    return len(html.unescape(_TAG_RE.sub("", html_text or "")))


def beijing_now() -> datetime:
    return datetime.now(BJ_TZ)


def format_beijing(ts: int | float | None, fmt: str = "%Y-%m-%d %H:%M:%S") -> str:
    if ts is None:
        return "暂无"
    return datetime.fromtimestamp(float(ts), tz=BJ_TZ).strftime(fmt)


def format_uptime(seconds: int | float) -> str:
    total = max(0, int(seconds))
    days, rem = divmod(total, 86400)
    hours, rem = divmod(rem, 3600)
    minutes, secs = divmod(rem, 60)
    if days:
        return f"{days} 天 {hours:02d}:{minutes:02d}:{secs:02d}"
    return f"{hours:02d}:{minutes:02d}:{secs:02d}"


def parse_recent_arg(args: list[str]) -> int:
    """n defaults to 5, clamped to 1..10; invalid args fall back to 5."""
    if not args:
        return 5
    try:
        n = int(str(args[0]).strip())
    except (TypeError, ValueError):
        return 5
    if n <= 0:
        return 5
    return min(n, 10)


def _escape(value: Any) -> str:
    return html.escape(str(value if value is not None else ""), quote=True)


def _loads_payload(raw_payload: Any) -> dict[str, Any]:
    if not isinstance(raw_payload, str) or not raw_payload.strip():
        return {}
    text = raw_payload.strip()
    try:
        data = json.loads(text)
    except (TypeError, ValueError):
        data = None
    if isinstance(data, dict):
        return data
    if data is None and "=" in text:
        try:
            pairs = urllib.parse.parse_qs(text, keep_blank_values=True)
        except Exception:
            pairs = {}
        if pairs:
            return {key: (values[0] if len(values) == 1 else values) for key, values in pairs.items()}
    return {}


def _chinese_source(row: dict[str, Any], payload: dict[str, Any]) -> str:
    source = str(row.get("source") or "").strip()
    if source in _SOURCE_CN:
        if source == "xianbao":
            category_raw = str(payload.get("category_raw") or "")
            if category_raw.startswith("值得买"):
                return "值得买"
            if category_raw.startswith("好单"):
                return "好单"
            if category_raw.startswith("微博"):
                return "微博"
        return _SOURCE_CN[source]
    return "线报"


def _recent_entry_html(row: dict[str, Any]) -> str:
    data = _loads_payload(row.get("raw_payload"))
    # Truncate RAW fields BEFORE html.escape; never slice assembled HTML.
    title = str(row.get("raw_title") or data.get("title") or "未命名商品").strip()
    title = re.sub(r"\s+", " ", title)
    if len(title) > 120:
        title = title[:119] + "…"
    url = str(data.get("url") or "").strip()
    if url and _SOURCE_URL_RE.match(url) and len(url) <= 1900:
        title_html = f'<a href="{_escape(url)}">{_escape(title)}</a>'
    else:
        title_html = f"<b>{_escape(title)}</b>"
    price = str(data.get("price_raw") or "").strip()[:24]
    price_html = f"<b>¥{_escape(price)}</b>" if price else "价格待确认"
    source_cn = _chinese_source(row, data)
    return f"{title_html}\n{price_html}｜来源：{_escape(source_cn)}"


def format_recent_messages(rows: list[dict[str, Any]]) -> list[str]:
    """Split the recent list into complete-entry HTML messages (plain text <= 3500 chars each)."""
    if not rows:
        return ["📭 暂无入站好价。"]
    entries = [_recent_entry_html(row) for row in rows]
    header = f"📰 <b>最近入站好价</b>（最新 {len(rows)} 条）"
    messages: list[str] = []
    current = header
    for entry in entries:
        candidate = current + "\n\n" + entry
        too_long = (
            _plain_text_len(candidate) > RECENT_CHUNK_PLAIN_LIMIT
            or len(candidate) > RECENT_CHUNK_HTML_LIMIT
        )
        if too_long and current != header:
            messages.append(current)
            # Continuation chunks stay within the safe plain/HTML limits without a repeat header.
            current = entry
        else:
            current = candidate
    messages.append(current)
    return messages


def format_recent_message(rows: list[dict[str, Any]]) -> str:
    """Pretty 2-line entries joined into one message (kept for compatibility/tests)."""
    return "\n\n".join(format_recent_messages(rows))


def _beijing_day_start(now: int) -> int:
    dt = datetime.fromtimestamp(int(now), BJ_TZ)
    return int(datetime(dt.year, dt.month, dt.day, tzinfo=BJ_TZ).timestamp())


def format_status_message(
    *,
    stats: dict[str, Any],
    uptime_seconds: int | float,
    dry_run: bool,
    db_ok: bool,
    journal_mode: str,
    last_notify_success_ts: int | float | None = None,
    llm_configured: bool = False,
    llm_calls: int = 0,
    daily_llm_cap: int = 600,
    observability: dict[str, Any] | None = None,
    rules_warning: str | None = None,
    wecom_status: dict[str, Any] | None = None,
    rules_info: dict[str, Any] | None = None,
) -> str:
    mode_text = "干跑采样（完成解析/算价/入账，不发商品推送）" if dry_run else "实时响铃推送"
    db_text = f"正常（{(journal_mode or 'wal').upper()}）" if db_ok else "异常"
    llm_mode = "已配置" if llm_configured else "未配置"
    obs = observability or {}
    last_in_text = (
        f"{format_beijing(stats.get('last_event_ts'))}（北京时间）"
        if stats.get("last_event_ts") is not None
        else "暂无"
    )
    notify_text = (
        f"{format_beijing(last_notify_success_ts)}（北京时间）"
        if last_notify_success_ts is not None
        else "暂无"
    )
    last_parse_text = (
        f"{format_beijing(obs.get('last_parse_ok_ts'))}（北京时间）"
        if obs.get("last_parse_ok_ts") is not None
        else "暂无"
    )
    last_product_ts = obs.get("last_product_delivered_ts")
    product_text = (
        f"{format_beijing(last_product_ts)}（北京时间）" if last_product_ts is not None else "暂无"
    )
    lines = [
            "📊 <b>deal-monitor 运行状态</b>",
            "",
    ]
    if rules_warning:
        lines.append(f"⚠️ <b>规则告警</b>：{_escape(str(rules_warning))}")
    if isinstance(rules_info, dict) and rules_info.get("summary"):
        lines.append(f"规则：{_escape(str(rules_info.get('summary')))}")
    lines.extend([
            f"运行模式：<b>{mode_text}</b>",
            f"运行时长：{format_uptime(uptime_seconds)}",
            f"DeepSeek：{llm_mode}｜今日调用：<b>{int(llm_calls)}</b> / {int(daily_llm_cap)}",
            f"近 1 小时解析：成功 <b>{int(obs.get('parse_ok_1h', 0))}</b> / 失败 <b>{int(obs.get('parse_fail_1h', 0))}</b>",
            f"今日预算跳过：{int(obs.get('budget_skips_today', 0))} 条｜最近成功解析：{last_parse_text}",
            "",
            "<b>近 24 小时</b>",
            f"· 收信：{int(stats.get('total_24h', 0))} 条",
            f"· 本地门禁拦截：{int(stats.get('gate_24h', 0))} 条（规则/去重另 {int(stats.get('other_local_24h', 0))} 条）",
            f"· 智能解析淘汰：{int(stats.get('llm_drop_24h', 0))} 条",
            "",
            "<b>行情账本与推送</b>",
            f"· 今日已入账：{int(stats.get('ledger_today', 0))} 笔｜账本总样本：{int(stats.get('ledger_total', 0))} 笔",
            f"· 今日已推送：{int(stats.get('sent_today', 0))} 条｜队列待发：{int(stats.get('pending_queue', 0))} 条",
            "",
            f"最近成功入站时间：{last_in_text}",
            f"最近通知成功时间：{notify_text}",
            f"最近商品送达时间：{product_text}",
            f"SQLite：{db_text}",
    ])
    if wecom_status is not None:
        st = wecom_status or {}
        if st.get("configured"):
            conf_text = "已配置"
        elif st.get("partially_configured"):
            conf_text = "半配置/配置无效"
        else:
            conf_text = "未配置"
        ready_text = "就绪" if st.get("ready") else "未就绪"
        allowed_text = "允许发送" if st.get("allowed") else "不发送"
        proxy_text = "自定义反代" if st.get("custom_proxy") else "官方直连"
        reason_text = _escape(str(st.get("reason") or ""))
        lines.append(
            f"企业微信自建应用：{conf_text}｜{ready_text}｜{allowed_text}｜"
            f"收件 <b>{int(st.get('recipients', 0) or 0)}</b> 人｜{proxy_text}｜原因 <code>{reason_text}</code>"
        )
    return "\n".join(lines)


def _format_block_list(keywords: list[str]) -> str:
    if not keywords:
        return "📭 当前没有动态拉黑词。\n发送「拉黑 关键词」即可加入全局总闸。"
    lines = [f"🚫 <b>当前动态黑名单</b>（共 {len(keywords)} 个）", ""]
    for index, keyword in enumerate(keywords, start=1):
        lines.append(f"{index}. <code>{_escape(keyword[:64])}</code>")
    lines.extend(["", "发送「解封 关键词」可移出。"])
    return "\n".join(lines)


def format_block_messages(keywords: list[str]) -> list[str]:
    """Split a long dynamic blocklist into complete-line HTML chunks (plain <= 3500)."""
    if not keywords:
        return ["📭 当前没有动态拉黑词。\n发送「拉黑 关键词」即可加入全局总闸。"]
    header = f"🚫 <b>当前动态黑名单</b>（共 {len(keywords)} 个）"
    footer = "发送「解封 关键词」可移出。"
    messages: list[str] = []
    current_lines = [header, ""]
    plain_len = _plain_text_len(header)
    for index, keyword in enumerate(keywords, start=1):
        line = f"{index}. <code>{_escape(str(keyword)[:64])}</code>"
        add = _plain_text_len(line) + 1
        if plain_len + add > RECENT_CHUNK_PLAIN_LIMIT and len(current_lines) > 2:
            messages.append("\n".join(current_lines).rstrip())
            current_lines = [f"🚫 <b>当前动态黑名单（续）</b>", ""]
            plain_len = _plain_text_len(current_lines[0])
        current_lines.append(line)
        plain_len += add
    current_lines.extend(["", footer])
    messages.append("\n".join(current_lines))
    return messages


def _source_cn_for_price(source: Any) -> str:
    src = str(source or "").strip()
    return _SOURCE_CN.get(src, "本站" if "site" in src else "线报")


def _unit_suffix(label: Any) -> str:
    text = str(label or "").strip()
    return text[2:] if text.startswith("元/") else (text or "份")


def format_price_lookup_messages(
    keyword: str,
    *,
    local: dict[str, Any],
    purchases: list[dict[str, Any]],
    external: dict[str, Any] | None = None,
    now: int,
) -> list[str]:
    kw = str(keyword or "").strip()
    lines = [f"🔎 <b>查价：{_escape(kw)}</b>", ""]
    if local.get("mixed") and local.get("groups"):
        lines.append("<b>近90天本地行情（按品类/单位/加工状态分组，避免混算均价）</b>")
        for group in local.get("groups") or []:
            if not isinstance(group, dict) or group.get("avg_unit") is None:
                continue
            category = str(group.get("category") or "未知品类")
            unit_label = str(group.get("standard_unit_label") or "")
            suffix = _unit_suffix(unit_label)
            state = "｜调理拼接肉" if group.get("processed") else ""
            lines.append(
                f"· {_escape(category)}{state}：{int(group.get('days', 0))} 天 / "
                f"{int(group.get('count', 0))} 条，均价 <b>¥{float(group['avg_unit']):.2f}/{_escape(suffix)}</b>，"
                f"最低 ¥{float(group['min_unit']):.2f}/{_escape(suffix)}"
            )
    elif local.get("days", 0) > 0 and local.get("avg_unit") is not None:
        first_ts = local.get("first_ts")
        last_ts = local.get("last_ts")
        def _day(ts):
            return datetime.fromtimestamp(int(ts), tz=BJ_TZ).strftime("%Y-%m-%d") if ts else "—"
        lines.extend([
            "<b>近90天本地行情</b>",
            f"· 报价天数：{int(local.get('days', 0))} 天（有效报价 {int(local.get('count', 0))} 条）",
            f"· 均价：<b>¥{float(local['avg_unit']):.2f}</b>（按每日最低价均值）",
            f"· 最低价：<b>¥{float(local['min_unit']):.2f}</b>",
            f"· 日期范围：{_day(first_ts)} ~ {_day(last_ts)}",
        ])
    else:
        lines.append("<b>近90天本地行情</b>：暂无样本")
    lines.append("")
    lines.append("<b>个人实买</b>")
    valid_purchases = [p for p in purchases if p.get("effective_unit_price") is not None]
    if valid_purchases:
        latest = valid_purchases[0]
        min_p = min(valid_purchases, key=lambda p: float(p.get("effective_unit_price") or 1e18))
        label = latest.get("standard_unit_label") or ""
        suffix = _unit_suffix(label)
        lines.append(
            f"· 最近实买：{_escape(str(latest.get('brand') or ''))} {_escape(str(latest.get('series_or_product') or latest.get('product_key') or ''))}"
            f"｜¥{float(latest['effective_unit_price']):.2f}/{_escape(suffix)}"
            f"｜实付 ¥{float(latest.get('actual_total_price') or 0):.2f}｜{_fmt_days_ago(now, latest.get('bought_at'))}天前"
        )
        lines.append(
            f"· 最低实买：¥{float(min_p['effective_unit_price']):.2f}/{_escape(_unit_suffix(min_p.get('standard_unit_label')))}"
            f"（{_escape(str(min_p.get('brand') or ''))} {_escape(str(min_p.get('series_or_product') or ''))}，{_fmt_days_ago(now, min_p.get('bought_at'))}天前）"
        )
    else:
        lines.append("· 暂无个人实买记录")
    if external:
        label = str(external.get("verdict_label") or external.get("verdict") or "参考")
        title = str(external.get("title_sample") or "")
        mode_note = "（组口径，仅供参考）" if external.get("mode") == "title" else ""
        lines.extend([
            "",
            f"<b>线报酷外部参考</b>：{_escape(label)}{mode_note}"
            + (f"｜{_escape(title[:60])}" if title else ""),
        ])
    elif local.get("days", 0) == 0:
        lines.extend(["", "<b>线报酷外部参考</b>：暂无同款匹配"])
    return ["\n".join(lines)]


def format_bought_messages(purchases: list[dict[str, Any]], *, keyword: str = "", now: int) -> list[str]:
    if not purchases:
        return ["📭 暂无个人实买记录。" if not keyword else f"📭 暂无匹配「{_escape(keyword)}」的个人实买记录。"]
    header = "🧾 <b>个人实买记录</b>" + (f"（筛选：{_escape(keyword)}）" if keyword else "")
    entries: list[str] = []
    for p in purchases:
        brand = str(p.get("brand") or "")
        series = str(p.get("series_or_product") or p.get("product_key") or "")
        label = str(p.get("standard_unit_label") or "")
        suffix = _unit_suffix(label)
        eff = p.get("effective_unit_price")
        eff_text = f"¥{float(eff):.2f}/{_escape(suffix)}" if eff is not None else "单价待算"
        cash_total = p.get("cash_total_cents")
        cash_val = (int(cash_total) / 100.0) if cash_total is not None else float(p.get("actual_total_price") or 0)
        spec = str(p.get("spec_summary") or "")
        line1 = f"<b>{_escape(brand)} {_escape(series)}</b>"
        line2 = f"实付单价 {eff_text}｜实付总额 ¥{cash_val:.2f}｜{_fmt_days_ago(now, p.get('bought_at'))}天前"
        if spec:
            line2 += f"\n规格：{_escape(spec[:50])}"
        entries.append(line1 + "\n" + line2)
    return _chunk_entries(header, entries)


_INVALID_DEAL_MARKERS = ("失效", "已失效", "过期", "已过期", "下架", "售罄", "无货", "活动结束", "已结束")


def format_today_messages(rows: list[dict[str, Any]], *, now: int, hidden_consensus: int = 0) -> list[str]:
    day_str = datetime.fromtimestamp(int(now), tz=BJ_TZ).strftime("%Y-%m-%d")
    header = f"📅 <b>今日好价（{day_str}）</b>"
    entries: list[str] = []
    for row in rows:
        source = str(row.get("source") or "")
        title = str(row.get("raw_title") or "")
        text = f"{title} {row.get('platform') or ''} {row.get('total_amount_text') or ''}"
        if source in {"xianbao_site", "xianbao"} and any(marker in text for marker in _INVALID_DEAL_MARKERS):
            continue
        brand = str(row.get("brand") or "")
        product = str(row.get("product_key") or "")
        label = str(row.get("standard_unit_label") or "")
        suffix = _unit_suffix(label)
        try:
            unit = float(row.get("effective_unit_price"))
        except (TypeError, ValueError):
            continue
        source_cn = _source_cn_for_price(source)
        line = (
            f"<b>{_escape(brand)} {_escape(product)}</b>\n"
            f"¥{unit:.2f}/{_escape(suffix)}｜来源：{_escape(source_cn)}"
        )
        if source_cn == "值得买":
            line += "（状态以原文为准）"
        entries.append(line)
        if len(entries) >= 15:
            break
    if not entries:
        return [header + "\n\n" + "📭 今日暂无有效好价记录。"]
    messages = _chunk_entries(header, entries, plain_limit=3300)
    footer = "\n\n<i>列表为本地已入账有效报价；状态与价格以原文为准，限区/失效以原帖为准。</i>"
    if hidden_consensus > 0:
        footer += f"\n<i>已隐藏 {int(hidden_consensus)} 条社区共识失效/售罄的线报</i>"
    messages[-1] += footer
    return messages


def _compact_spec_text(spec: Any) -> str:
    text = str(spec or "").strip()
    if not text:
        return ""
    first = text.split("，", 1)[0].strip()
    first = re.sub(r"\s*[×xX*]\s*1$", "", first).strip()
    return first


def format_manual_purchase_confirm(purchase: dict[str, Any]) -> str:
    """Concise manual-ledger confirmation line (HTML)."""
    brand = str(purchase.get("brand") or "").strip()
    series = str(purchase.get("series_or_product") or purchase.get("product_key") or "").strip()
    if series and brand and brand not in series:
        name = f"{brand} {series}"
    else:
        name = series or brand or "商品"
    spec = _compact_spec_text(purchase.get("spec_summary"))
    if spec and spec not in name:
        name = f"{name} {spec}"
    cash_cents = purchase.get("cash_total_cents")
    if cash_cents is not None:
        cash = int(cash_cents) / 100.0
    else:
        cash = float(purchase.get("actual_total_price") or 0)
    eff_unit = purchase.get("effective_unit_price")
    if eff_unit is None:
        units = float(purchase.get("total_standard_units") or 0)
        eff_unit = (cash / units) if units > 0 else 0.0
    suffix = _unit_suffix(purchase.get("standard_unit_label"))
    return (
        f"✅ 已记入个人实买账本｜{_escape(name)}，实付 ¥{cash:.2f} → "
        f"¥{float(eff_unit):.2f} / {_escape(suffix)}"
    )


def format_mute_status(category_states: list[dict[str, Any]], item_mutes: list[dict[str, Any]], *, now: int) -> str:
    lines = ["🔇 <b>静音与品类档位</b>", ""]
    lines.append("<b>品类档位</b>")
    if category_states:
        for state in category_states:
            mode = str(state.get("stock_mode") or "normal")
            mode_cn = "缺货放宽" if mode == "low" else ("静音常规" if mode == "muted" else mode)
            until = state.get("until_ts")
            until_text = ""
            if until:
                until_text = f"｜至 {datetime.fromtimestamp(int(until), tz=BJ_TZ).strftime('%m-%d %H:%M')}"
            lines.append(f"· {_escape(str(state.get('category') or ''))}：{mode_cn}{until_text}")
    else:
        lines.append("· 暂无（默认 normal）")
    lines.append("")
    lines.append("<b>同款静音</b>")
    active_mutes = [m for m in item_mutes if int(m.get("muted_until") or 0) > int(now)]
    if active_mutes:
        for mute in active_mutes[:20]:
            days = max(1, int((int(mute["muted_until"]) - int(now) + 86399) // 86400))
            lines.append(f"· {_escape(str(mute.get('label') or mute.get('item_match_key') or '同款'))}（剩约 {days} 天）")
        if len(active_mutes) > 20:
            lines.append(f"· …另有 {len(active_mutes) - 20} 项")
    else:
        lines.append("· 暂无")
    lines.extend([
        "",
        "用法：缺货 品类｜静音 品类 [天数]｜恢复 品类｜恢复 同款 关键词｜恢复 全部同款",
    ])
    return "\n".join(lines)


def parse_user_command(text: str) -> tuple[str, list[str]] | None:
    """Parse slash commands and direct Chinese triggers."""
    stripped = (text or "").strip()
    if not stripped:
        return None
    if stripped.startswith("/"):
        parts = stripped.split()
        if not parts:
            return None
        cmd = parts[0].split("@", 1)[0].lower().lstrip("/")
        if cmd == "start":
            cmd = "help"
        return cmd, parts[1:]
    if stripped in {"帮助", "菜单"}:
        return "help", []
    if stripped == "状态":
        return "status", []
    match = re.match(r"^最近(?:\s*(\d+))?$", stripped)
    if match:
        return "recent", ([match.group(1)] if match.group(1) else [])
    if stripped == "今天":
        return "today", []
    if stripped in {"红包", "外卖券"}:
        return "coupon", []
    if stripped == "黑名单":
        return "blocks", []
    if stripped == "关注列表":
        return "watches", []
    if stripped == "取消关注":
        return "unwatch", []
    if stripped.startswith("取消关注"):
        rest = stripped[len("取消关注"):].strip(" ：:，,\t")
        return "unwatch", ([rest] if rest else [])
    if stripped == "关注":
        return "watch", []
    if stripped.startswith("关注"):
        rest = stripped[len("关注"):].strip(" ：:，,\t")
        return "watch", ([rest] if rest else [])
    for prefix, cmd in (
        ("热榜", "hot"),
        ("搜", "search"),
        ("查价", "price"),
        ("记账", "buy"),
        ("已买", "bought"),
        ("月报", "report"),
        ("缺货", "low"),
        ("静音", "mute"),
        ("恢复", "normal"),
        ("拉黑", "block"),
        ("解封", "unblock"),
    ):
        if stripped == prefix:
            return cmd, []
        if stripped.startswith(prefix):
            rest = stripped[len(prefix) :].strip(" ：:，,\t")
            if rest:
                return cmd, [rest]
    if stripped.lower() == "ping":
        return "ping", []
    return None


_NUMBER_ONLY_RE = re.compile(r"^[+-]?\d+(?:\.\d+)?$")
_GROUP_CHATID_RE = re.compile(r"^/chatid(?:@[A-Za-z0-9_]+)?$", re.IGNORECASE)
_EDIT_NUMBER_RE = re.compile(r"^[¥￥]?\s*(\d+(?:\.\d+)?)\s*元?$")
_MANUAL_PAIR_RE = re.compile(
    r"^\s*[¥￥]?\s*(\d+(?:\.\d+)?)\s*元?\s*(?:[,，、;；/\s]+|x|X|×)\s*(\d+)\s*(?:件|组|份|单)?\s*$"
)


def _pos_int(value: Any) -> int | None:
    try:
        dec = Decimal(str(value).strip())
    except (InvalidOperation, ValueError):
        return None
    if not dec.is_finite() or dec <= 0 or dec != dec.to_integral_value():
        return None
    try:
        return int(dec)
    except (OverflowError, ValueError):
        return None


def _money_to_cents(value: Any) -> int | None:
    try:
        dec = Decimal(str(value).strip())
    except (InvalidOperation, ValueError):
        return None
    if not dec.is_finite() or dec <= 0:
        return None
    try:
        cents = int((dec * 100).quantize(Decimal("1"), rounding=ROUND_HALF_UP))
    except (InvalidOperation, ValueError, OverflowError):
        return None
    return cents if cents > 0 else None


def _fmt_days_ago(now: int, ts: int | None) -> int:
    if not ts:
        return 0
    return max(0, int((int(now) - int(ts)) // 86400))


def _cny(cents: Any) -> str:
    try:
        return f"{int(cents) / 100.0:.2f}"
    except (TypeError, ValueError):
        return "0.00"


def _chunk_entries(header: str, entries: list[str], *, plain_limit: int = RECENT_CHUNK_PLAIN_LIMIT) -> list[str]:
    if not entries:
        return [header]
    messages: list[str] = []
    current = header
    for entry in entries:
        candidate = current + "\n\n" + entry
        if _plain_text_len(candidate) > plain_limit and current != header:
            messages.append(current)
            current = entry
        else:
            current = candidate
    messages.append(current)
    return messages


class TelegramBot:
    """Long-polling bot bound to a single allowed chat id."""

    def __init__(
        self,
        *,
        token: str,
        allowed_chat_id: int,
        proxy: str,
        db_path: str,
        dry_run: bool,
        started_at: int,
        poll_timeout: int = 25,
        heartbeat: HeartbeatMonitor | None = None,
        daily_llm_cap: int = 600,
        llm_configured: bool = False,
        enable_photo_cards: bool = True,
        card_layout: str = CARD_LAYOUT_COMPACT,
        media_fetcher: MediaFetcher | None = None,
        xianbao_client: Any = None,
        xianbao_public: Any = None,
        xianbao_public_client: Any = None,
        deepseek: Any = None,
        deepseek_client: Any = None,
        rules: Any = None,
        rules_warning: str | None = None,
        wecom_status: dict[str, Any] | None = None,
        rules_getter: Any = None,
        rules_warning_getter: Any = None,
        reload_rules_fn: Any = None,
    ) -> None:
        self._token = token
        self._allowed_chat_id = int(allowed_chat_id)
        self._db_path = db_path
        self._dry_run = dry_run
        self._started_at = int(started_at)
        self._poll_timeout = int(poll_timeout)
        self._heartbeat = heartbeat
        self._daily_llm_cap = int(daily_llm_cap)
        deepseek_obj = deepseek if deepseek is not None else deepseek_client
        self._deepseek = deepseek_obj
        self._deepseek_client = deepseek_obj
        self._llm_configured = bool(
            llm_configured or (deepseek_obj is not None and bool(getattr(deepseek_obj, "configured", True)))
        )
        self._enable_photo_cards = bool(enable_photo_cards)
        self._card_layout = _normalize_card_layout(card_layout)
        self._media_fetcher = media_fetcher
        self._xianbao_client = xianbao_client
        public_obj = xianbao_public if xianbao_public is not None else xianbao_public_client
        self._xianbao_public = public_obj
        self._xianbao_public_client = public_obj
        self._owns_xianbao_public = False
        self._rules = rules
        self._rules_warning = rules_warning
        self._rules_getter = rules_getter if callable(rules_getter) else None
        self._rules_warning_getter = (
            rules_warning_getter if callable(rules_warning_getter) else None
        )
        self._reload_rules_fn = reload_rules_fn if callable(reload_rules_fn) else None
        self._wecom_status = dict(wecom_status) if isinstance(wecom_status, dict) else wecom_status
        self.last_message_id: int | None = None
        self._bot_username: str | None = None
        self._bot_username_checked = False
        self._api_base = f"{TG_API_ROOT}/bot{token}"
        # ONLY Telegram traffic uses TG_PROXY; empty string/None => direct connection.
        self._client = httpx.AsyncClient(
            proxy=(proxy.strip() or None) if proxy else None,
            timeout=httpx.Timeout(10.0, read=float(self._poll_timeout) + 15.0),
        )
        self._task: asyncio.Task[None] | None = None

    # ------------------------------------------------------------------ helpers
    def _current_rules(self) -> Any:
        """Read the current rules snapshot once for one status/report/buy action."""
        if self._rules_getter is not None:
            rules = self._rules_getter()
            self._rules = rules
            return rules
        return self._rules

    def _current_rules_warning(self) -> str | None:
        if self._rules_warning_getter is not None:
            warning = self._rules_warning_getter()
            self._rules_warning = warning
            return warning
        return self._rules_warning

    def _redact(self, text: Any) -> str:
        value = str(text)
        if self._token:
            value = value.replace(self._token, "***")
        return value

    @property
    def startup_text(self) -> str:
        if self._dry_run:
            return "✅ deal-monitor v1.1.30 已启动（实时监控 · 干跑采样模式）"
        return "✅ deal-monitor v1.1.30 已启动（实时响铃推送模式）"

    # ------------------------------------------------------------------ public
    async def start(self) -> None:
        if self._task is None or self._task.done():
            self._task = asyncio.create_task(self._run(), name="telegram-bot")

    async def stop(self) -> None:
        if self._task is not None:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
            except Exception:  # pragma: no cover - defensive
                logger.debug("Telegram 任务退出时异常", exc_info=True)
            self._task = None
        try:
            await self._client.aclose()
        except Exception:  # pragma: no cover - defensive
            pass
        if self._owns_xianbao_public and self._xianbao_public is not None:
            close = getattr(self._xianbao_public, "aclose", None)
            if callable(close):
                try:
                    await close()
                except Exception:  # pragma: no cover - defensive
                    pass

    def _get_xianbao_public(self) -> Any:
        if self._xianbao_public is None:
            alias = getattr(self, "_xianbao_public_client", None)
            if alias is not None:
                self._xianbao_public = alias
            else:
                self._xianbao_public = XianbaoPublicClient()
                self._owns_xianbao_public = True
        return self._xianbao_public

    async def _public_invalid_ids(self, ids: list[str]) -> set[str]:
        """Community consensus helper; never raises, unknown on any failure."""
        clean = [str(x) for x in ids if str(x or "").strip()]
        if not clean:
            return set()
        client = self._get_xianbao_public()
        try:
            invalid_fn = getattr(client, "invalid_ids", None)
            if callable(invalid_fn):
                invalid = await invalid_fn(clean)
                return {str(x) for x in (invalid or set())}
            summary_fn = getattr(client, "status_summary", None)
            if callable(summary_fn):
                summaries = await summary_fn(clean)
                return {
                    str(article_id)
                    for article_id, summary in (summaries or {}).items()
                    if is_invalid_consensus(summary)
                }
        except asyncio.CancelledError:
            raise
        except Exception:
            return set()
        return set()

    async def _api_json(self, method: str, payload: dict[str, Any]) -> tuple[bool, int, dict[str, Any]]:
        try:
            response = await self._client.post(f"{self._api_base}/{method}", json=payload)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.warning("Telegram %s 失败：%s", method, self._redact(exc))
            return False, 0, {}
        data: dict[str, Any] = {}
        try:
            parsed = response.json()
            if isinstance(parsed, dict):
                data = parsed
        except ValueError:
            data = {}
        if response.status_code != 200:
            logger.warning(
                "Telegram %s HTTP %s：%s", method, response.status_code, self._redact(response.text[:200])
            )
            return False, response.status_code, data
        if not data.get("ok"):
            logger.warning("Telegram %s 被拒绝：%s", method, self._redact(data.get("description")))
            return False, response.status_code, data
        return True, response.status_code, data

    async def _api_multipart(
        self, method: str, data: dict[str, Any], files: dict[str, Any]
    ) -> tuple[bool, int, dict[str, Any]]:
        form = {str(k): ("" if v is None else str(v)) for k, v in data.items() if v is not None}
        try:
            response = await self._client.post(f"{self._api_base}/{method}", data=form, files=files)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.warning("Telegram %s(multipart) 失败：%s", method, self._redact(exc))
            return False, 0, {}
        parsed_data: dict[str, Any] = {}
        try:
            parsed = response.json()
            if isinstance(parsed, dict):
                parsed_data = parsed
        except ValueError:
            parsed_data = {}
        if response.status_code != 200:
            logger.warning(
                "Telegram %s(multipart) HTTP %s：%s",
                method, response.status_code, self._redact(response.text[:200]),
            )
            return False, response.status_code, parsed_data
        if not parsed_data.get("ok"):
            logger.warning("Telegram %s(multipart) 被拒绝：%s", method, self._redact(parsed_data.get("description")))
            return False, response.status_code, parsed_data
        return True, response.status_code, parsed_data

    @staticmethod
    def _extract_message_id(data: dict[str, Any]) -> int | None:
        result = data.get("result")
        if isinstance(result, dict) and isinstance(result.get("message_id"), int):
            return int(result["message_id"])
        return None

    @staticmethod
    def _extract_file_id(data: dict[str, Any]) -> str | None:
        result = data.get("result")
        if not isinstance(result, dict):
            return None
        photo = result.get("photo")
        if isinstance(photo, list) and photo:
            last = photo[-1]
            if isinstance(last, dict) and isinstance(last.get("file_id"), str):
                return last["file_id"]
        return None

    async def _post_send(self, payload: dict[str, Any]) -> tuple[bool, int, dict[str, Any]]:
        return await self._api_json("sendMessage", payload)

    async def send_message_result(
        self,
        text: str,
        *,
        parse_mode: str | None = "HTML",
        reply_markup: dict[str, Any] | None = None,
        disable_notification: bool = False,
        chat_id: int | None = None,
    ) -> SendResult:
        text_value = str(text or "")
        payload: dict[str, Any] = {
            "chat_id": self._allowed_chat_id if chat_id is None else int(chat_id),
            "disable_web_page_preview": True,
            "disable_notification": bool(disable_notification),
        }
        used_html = bool(parse_mode)
        if parse_mode:
            # NEVER slice assembled HTML: overlength messages degrade to short plain text.
            if len(text_value) > 4096:
                payload["text"] = html_to_plain(text_value, PLAIN_FALLBACK_LIMIT)
                used_html = False
            else:
                payload["text"] = text_value
                payload["parse_mode"] = parse_mode
        else:
            payload["text"] = text_value[:4096]
        if reply_markup:
            payload["reply_markup"] = reply_markup

        ok, status, data = await self._api_json("sendMessage", payload)
        if ok:
            message_id = self._extract_message_id(data)
            self.last_message_id = message_id
            return SendResult(True, message_id, status_code=status)
        if not used_html:
            err = _telegram_error_fields(data, status)
            return SendResult(False, None, **err)
        # Telegram rejected HTML (usually HTTP 400 "can't parse entities"): degrade gracefully
        # to short plain text once; never loop or resend broken HTML.
        description = str(data.get("description") or "").lower()
        is_format_error = (status == 400 or data.get("error_code") == 400) and any(
            token in description
            for token in ("parse", "entity", "entities", "tag", "html", "unsupported start", "unclosed")
        )
        if not is_format_error:
            err = _telegram_error_fields(data, status)
            return SendResult(False, None, **err)
        plain_payload = dict(payload)
        plain_payload.pop("parse_mode", None)
        plain_payload["text"] = html_to_plain(text_value, PLAIN_FALLBACK_LIMIT)
        ok2, status2, data2 = await self._api_json("sendMessage", plain_payload)
        if ok2:
            message_id = self._extract_message_id(data2)
            self.last_message_id = message_id
            return SendResult(True, message_id, status_code=status2)
        err2 = _telegram_error_fields(data2, status2)
        return SendResult(False, None, **err2)

    async def send_message(
        self,
        text: str,
        *,
        parse_mode: str | None = "HTML",
        reply_markup: dict[str, Any] | None = None,
        disable_notification: bool = False,
        chat_id: int | None = None,
    ) -> bool:
        result = await self.send_message_result(
            text,
            parse_mode=parse_mode,
            reply_markup=reply_markup,
            disable_notification=disable_notification,
            chat_id=chat_id,
        )
        return bool(result.ok)

    async def send_photo_card(
        self,
        caption: str,
        *,
        photo_bytes: bytes | None = None,
        mime: str = "image/jpeg",
        file_id: str | None = None,
        reply_markup: dict[str, Any] | None = None,
        chat_id: int | None = None,
        disable_notification: bool = False,
    ) -> dict[str, Any]:
        """Send native photo + HTML caption. Returns structured status/error fields."""
        target_chat = self._allowed_chat_id if chat_id is None else int(chat_id)
        base_fields = {
            "chat_id": target_chat,
            "caption": caption,
            "parse_mode": "HTML",
            "disable_notification": bool(disable_notification),
        }
        if file_id and not photo_bytes:
            payload = dict(base_fields)
            payload["photo"] = file_id
            if reply_markup:
                payload["reply_markup"] = reply_markup
            ok, status, data = await self._api_json("sendPhoto", payload)
        elif photo_bytes:
            if reply_markup:
                base_fields["reply_markup"] = json.dumps(reply_markup, ensure_ascii=False)
            files = {"photo": (f"card.{'png' if mime == 'image/png' else ('webp' if mime == 'image/webp' else 'jpg')}", photo_bytes, mime)}
            ok, status, data = await self._api_multipart("sendPhoto", base_fields, files)
        else:
            return {
                "status": "rejected", "status_code": 400, "error_code": 400,
                "description": "no_photo", "retry_after": None, "migrate_to_chat_id": None,
            }
        if ok:
            mid = self._extract_message_id(data)
            self.last_message_id = mid
            return {
                "status": "ok", "message_id": mid, "file_id": self._extract_file_id(data),
                "status_code": status, "error_code": None, "description": "",
                "retry_after": None, "migrate_to_chat_id": None,
            }
        err = _telegram_error_fields(data, status)
        if 400 <= status < 500:
            return {"status": "rejected", **err}
        return {"status": "error", **err}

    async def edit_message_media_card(
        self,
        chat_id: int,
        message_id: int,
        *,
        caption: str,
        reply_markup: dict[str, Any] | None = None,
        file_id: str | None = None,
        photo_bytes: bytes | None = None,
        mime: str = "image/jpeg",
    ) -> tuple[bool, int, str, str | None]:
        """editMessageMedia with attach://photo multipart upload OR cached file_id (instant switch)."""
        if file_id and not photo_bytes:
            media = {"type": "photo", "media": file_id}
            payload: dict[str, Any] = {
                "chat_id": int(chat_id),
                "message_id": int(message_id),
                "media": json.dumps(media, ensure_ascii=False),
                "caption": caption,
                "parse_mode": "HTML",
            }
            if reply_markup:
                payload["reply_markup"] = reply_markup
            ok, status, data = await self._api_json("editMessageMedia", payload)
        elif photo_bytes:
            media = {"type": "photo", "media": "attach://photo"}
            form = {
                "chat_id": int(chat_id),
                "message_id": int(message_id),
                "media": json.dumps(media),
                "caption": caption,
                "parse_mode": "HTML",
            }
            if reply_markup:
                form["reply_markup"] = json.dumps(reply_markup, ensure_ascii=False)
            files = {"photo": (f"card.{'png' if mime == 'image/png' else ('webp' if mime == 'image/webp' else 'jpg')}", photo_bytes, mime)}
            ok, status, data = await self._api_multipart("editMessageMedia", form, files)
        else:
            return False, 0, "no_media", None
        return ok, status, str(data.get("description") or ""), self._extract_file_id(data) if ok else None

    async def edit_message_caption(
        self, chat_id: int, message_id: int, caption: str, reply_markup: dict[str, Any] | None = None
    ) -> bool:
        payload: dict[str, Any] = {
            "chat_id": int(chat_id),
            "message_id": int(message_id),
            "caption": caption,
            "parse_mode": "HTML",
        }
        if reply_markup:
            payload["reply_markup"] = reply_markup
        ok, status, data = await self._api_json("editMessageCaption", payload)
        if not ok and "message is not modified" in str(data.get("description") or "").lower():
            return True
        return ok

    async def edit_message_text(
        self,
        chat_id: int,
        message_id: int,
        text: str,
        reply_markup: dict[str, Any] | None = None,
        *,
        parse_mode: str | None = None,
    ) -> bool:
        payload: dict[str, Any] = {
            "chat_id": int(chat_id),
            "message_id": int(message_id),
            "text": text,
            "disable_web_page_preview": True,
        }
        if parse_mode:
            payload["parse_mode"] = parse_mode
        if reply_markup:
            payload["reply_markup"] = reply_markup
        ok, status, data = await self._api_json("editMessageText", payload)
        if not ok and "message is not modified" in str(data.get("description") or "").lower():
            return True
        return ok

    async def answer_callback_query(
        self, callback_query_id: str, text: str = "", show_alert: bool = False
    ) -> bool:
        payload: dict[str, Any] = {"callback_query_id": str(callback_query_id)}
        if text:
            payload["text"] = str(text)[:200]
            if show_alert:
                payload["show_alert"] = True
        ok, _status, _data = await self._api_json("answerCallbackQuery", payload)
        return ok

    async def _set_my_commands(self) -> None:
        try:
            response = await self._client.post(
                f"{self._api_base}/setMyCommands", json={"commands": BOT_COMMANDS}
            )
            if response.status_code != 200:
                logger.warning(
                    "Telegram setMyCommands HTTP %s：%s",
                    response.status_code,
                    self._redact(response.text[:160]),
                )
                return
            data = response.json()
            if not data.get("ok"):
                logger.warning("Telegram setMyCommands 被拒绝：%s", self._redact(data.get("description")))
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.warning("Telegram setMyCommands 失败（不影响收消息）：%s", self._redact(exc))

    # ------------------------------------------------------------------ polling
    async def _fetch_updates(self, offset: int) -> list[dict[str, Any]]:
        response = await self._client.post(
            f"{self._api_base}/getUpdates",
            json={"offset": offset, "timeout": self._poll_timeout, "allowed_updates": ["message", "callback_query"]},
        )
        if response.status_code != 200:
            raise RuntimeError(f"getUpdates HTTP {response.status_code}: {response.text[:200]}")
        data = response.json()
        if not data.get("ok"):
            raise RuntimeError(f"getUpdates error: {data.get('description')}")
        result = data.get("result")
        return result if isinstance(result, list) else []

    async def _ensure_bot_username(self) -> str | None:
        """Fetch and cache this bot's own username once via getMe (best effort)."""
        if self._bot_username:
            return self._bot_username
        if self._bot_username_checked:
            return None
        self._bot_username_checked = True
        try:
            ok, _status, data = await self._api_json("getMe", {})
        except asyncio.CancelledError:
            raise
        except Exception:
            return None
        result = data.get("result") if isinstance(data, dict) else None
        if ok and isinstance(result, dict):
            username = str(result.get("username") or "").strip()
            if username:
                self._bot_username = username
                return username
        return None

    async def _run(self) -> None:
        try:
            await self._ensure_bot_username()
            await self._set_my_commands()
            ok = await self.send_message(self.startup_text)
            if ok:
                if self._heartbeat is not None:
                    self._heartbeat.note_notify_success()
            else:
                logger.warning("Telegram 启动自检通知发送失败（继续 Long Polling，Webhook 服务不受影响）")
            await self._poll_loop()
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("Telegram Bot 任务异常退出")

    async def _poll_loop(self) -> None:
        offset = 0
        backoff = 1.0
        while True:
            try:
                updates = await self._fetch_updates(offset)
                backoff = 1.0
                for update in updates:
                    if not isinstance(update, dict):
                        continue
                    update_id = update.get("update_id")
                    if isinstance(update_id, int):
                        offset = max(offset, update_id + 1)
                    try:
                        await self._handle_update(update)
                    except asyncio.CancelledError:
                        raise
                    except Exception:
                        logger.exception("处理 Telegram update 异常（已忽略，不影响后续）")
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                message = self._redact(exc)
                logger.warning("Telegram getUpdates 失败：%s（%.0f 秒后重试）", message, backoff)
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2.0, 60.0)

    # ------------------------------------------------------------------ commands
    def _is_allowed(self, update: dict[str, Any]) -> tuple[bool, dict[str, Any]]:
        message = update.get("message")
        if not isinstance(message, dict):
            return False, {}
        chat = message.get("chat")
        if not isinstance(chat, dict):
            return False, {}
        if chat.get("id") != self._allowed_chat_id:
            return False, {}
        return True, message

    async def _reply_status(self) -> None:
        now = int(time.time())
        stats = await asyncio.to_thread(
            get_dashboard_stats,
            self._db_path,
            window_start_ts=now - 86400,
            today_start_ts=_beijing_day_start(now),
        )
        day_str = datetime.fromtimestamp(now, BJ_TZ).strftime("%Y-%m-%d")
        usage = await asyncio.to_thread(get_llm_usage, self._db_path, day_str)
        db_ok, journal_mode, _ = await asyncio.to_thread(check_db_health, self._db_path)
        observability = await asyncio.to_thread(get_parse_observability, self._db_path, now)
        last_notify = self._heartbeat.last_notify_success_ts if self._heartbeat is not None else None
        if observability.get("last_product_delivered_ts") is not None:
            last_notify = max(
                int(last_notify or 0), int(observability["last_product_delivered_ts"])
            )
        rules_warning: str | None = None
        rules_info: dict[str, Any] | None = None
        try:
            current_rules = self._current_rules()
            rules_warning = self._current_rules_warning()
            if current_rules is not None:
                rules_info = summarize_rules(current_rules, warnings=[])
        except Exception:
            # Never fall back to example rules; keep status honest without raw errors.
            rules_warning = "当前规则暂不可用"
        text = format_status_message(
            stats=stats,
            uptime_seconds=now - self._started_at,
            dry_run=self._dry_run,
            db_ok=db_ok,
            journal_mode=journal_mode,
            last_notify_success_ts=last_notify,
            llm_configured=self._llm_configured,
            llm_calls=int(usage.get("calls", 0)),
            daily_llm_cap=self._daily_llm_cap,
            observability=observability,
            rules_warning=rules_warning,
            wecom_status=self._wecom_status,
            rules_info=rules_info,
        )
        await self.send_message(text)

    # ------------------------------------------------------------------ callbacks
    def _is_callback_allowed(self, cq: dict[str, Any]) -> bool:
        from_user = cq.get("from")
        if not isinstance(from_user, dict) or from_user.get("id") != self._allowed_chat_id:
            return False
        message = cq.get("message")
        if not isinstance(message, dict):
            return False
        chat = message.get("chat")
        if not isinstance(chat, dict) or chat.get("id") != self._allowed_chat_id:
            return False
        return True

    async def _cb_answer(self, cq_id: str, text: str = "", show_alert: bool = False) -> None:
        try:
            await self.answer_callback_query(cq_id, text=text, show_alert=show_alert)
        except Exception as exc:  # pragma: no cover - defensive
            logger.warning("answerCallbackQuery 失败：%s", self._redact(exc))

    async def _handle_callback_query(self, cq: dict[str, Any]) -> None:
        if not self._is_callback_allowed(cq):
            return
        cq_id = str(cq.get("id") or "")
        parsed = parse_callback_data(cq.get("data"))
        if parsed is None:
            await self._cb_answer(cq_id, "卡片操作已失效")
            return
        action, params = parsed
        try:
            if action == "buy" and len(params) == 1:
                await self._cb_buy(cq_id, params[0])
            elif action == "no" and len(params) == 1:
                await self._cb_unavailable(cq_id, params[0])
            elif action == "bad" and len(params) == 1:
                await self._cb_wrong_calc(cq_id, params[0])
            elif action == "pm" and len(params) == 2:
                await self._cb_purchase_mute(cq_id, params[0], params[1])
            elif action == "pe" and len(params) == 2:
                await self._cb_purchase_edit(cq_id, params[0], params[1])
            elif action == "pu" and len(params) in (1, 2):
                await self._cb_purchase_undo(cq_id, params[0], params[1] if len(params) == 2 else None)
            elif action == "pr" and len(params) == 2:
                await self._cb_purchase_restore(cq_id, params[0], params[1])
            elif action == "px" and len(params) == 1:
                await self._cb_purchase_restore_cancel(cq_id, params[0])
            elif action == "uw" and len(params) == 1:
                await self._cb_unwatch(cq_id, params[0])
            else:
                await self._cb_answer(cq_id, "未知操作")
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("处理 callback_query 异常（已忽略）")
            try:
                await self._cb_answer(cq_id, "操作失败，请稍后重试")
            except Exception:
                pass

    async def _send_purchase_panel(self, purchase_id: int, *, existing: bool = False) -> None:
        purchase = await asyncio.to_thread(get_purchase, self._db_path, purchase_id)
        if not purchase:
            return
        if purchase.get("is_deleted"):
            await self.send_message("↩️ 该笔实买记录已撤销。")
            return
        brand = str(purchase.get("brand") or "")
        series = str(purchase.get("series_or_product") or purchase.get("product_key") or "")
        label = _unit_suffix(purchase.get("standard_unit_label"))
        eff_unit = purchase.get("effective_unit_price")
        eff_text = f"¥{float(eff_unit):.2f}/{_escape(label)}" if eff_unit is not None else "—"
        cash_cents = purchase.get("cash_total_cents")
        cash = (int(cash_cents) / 100.0) if cash_cents is not None else float(purchase.get("actual_total_price") or 0)
        if existing:
            intro = "🧾 这条已记过账"
        else:
            intro = "✅ 已记入个人实买账本"
        lines = [
            f"<b>{intro}</b>",
            f"{_escape(brand)} {_escape(series)}",
        ]
        spec = str(purchase.get("spec_summary") or "")
        if spec:
            lines.append(_escape(spec[:60]))
        lines.append(f"实付 ¥{cash:.2f}｜折合 {eff_text}")
        markup_version = int(purchase.get("version") or 1) if purchase.get("restored_at") else None
        markup = purchase_panel_markup(int(purchase_id), allow_mute=not existing, version=markup_version)
        await self.send_message("\n".join(lines), reply_markup=markup)

    async def _send_restore_purchase_panel(self, purchase: dict[str, Any]) -> None:
        pid = int(purchase.get("id") or 0)
        if pid <= 0:
            return
        cash_cents = purchase.get("cash_total_cents")
        if cash_cents is not None:
            cash = int(cash_cents) / 100.0
        else:
            cash = float(purchase.get("actual_total_price") or 0)
        qty = purchase.get("buy_quantity")
        if qty is None:
            units = purchase.get("total_standard_units")
            qty_text = f"{float(units):g} 份" if units not in (None, "") else "未知"
        else:
            qty_text = f"{int(qty)} 件"
        try:
            bought_text = datetime.fromtimestamp(int(purchase.get("bought_at") or 0), tz=BJ_TZ).strftime("%Y-%m-%d")
        except (TypeError, ValueError, OSError, OverflowError):
            bought_text = "未知"
        version = int(purchase.get("version") or 1)
        text = (
            "↩️ <b>这笔实买已撤销</b>\n"
            f"原实付：¥{cash:.2f}｜数量：{_escape(qty_text)}｜购买日期：{_escape(bought_text)}\n"
            "确认恢复后将重新计入实买账本（同一张卡最多保留 1 笔有效记录）。"
        )
        markup = {
            "inline_keyboard": [[
                {"text": "✅ 确认恢复这笔", "callback_data": f"pr:{pid}:{version}"},
                {"text": "取消", "callback_data": f"px:{pid}"},
            ]]
        }
        await self.send_message(text, reply_markup=markup)

    async def _cb_buy(self, cq_id: str, card_id: str) -> None:
        snapshot = await asyncio.to_thread(get_card_snapshot, self._db_path, card_id)
        if not snapshot:
            await self._cb_answer(cq_id, "卡片已过期或无效")
            return
        if (
            str(snapshot.get("card_kind") or "") == "below_lower_bound"
            or str(snapshot.get("tier") or "") == "below_lower_bound"
        ):
            await self._cb_answer(cq_id, "低于安全下限仅作警示，未入账；请使用「记账」手动补记")
            return
        now = int(time.time())
        if snapshot.get("can_oneclick_buy"):
            existing = await asyncio.to_thread(
                get_purchase_by_card_chat, self._db_path, card_id, self._allowed_chat_id
            )
            if existing is not None:
                if existing.get("is_deleted"):
                    await self._cb_answer(cq_id, "该笔已撤销，可确认恢复")
                    await self._send_restore_purchase_panel(existing)
                    return
                await self._cb_answer(cq_id, "这条已记过账")
                await self._send_purchase_panel(int(existing["id"]), existing=True)
                return
            purchase_id, created = await asyncio.to_thread(
                create_purchase_from_snapshot, self._db_path, snapshot,
                chat_id=self._allowed_chat_id, now=now,
            )
            await self._cb_answer(cq_id, "已记入实买账本" if created else "这条已记过账")
            await self._send_purchase_panel(int(purchase_id), existing=not created)
            return
        # Order quantity/price unclear (partial price reference / spec warning): guide manual entry.
        existing = await asyncio.to_thread(
            get_purchase_by_card_chat, self._db_path, card_id, self._allowed_chat_id
        )
        if existing is not None:
            if existing.get("is_deleted"):
                await self._cb_answer(cq_id, "该笔已撤销，可确认恢复")
                await self._send_restore_purchase_panel(existing)
                return
            await self._cb_answer(cq_id, "这条已记过账")
            await self._send_purchase_panel(int(existing["id"]), existing=True)
            return
        await self._cb_answer(cq_id, "请回复实付总价与数量")
        prompt = "请直接回复这条消息：实付总价 数量（例：29.9 3）；5分钟内有效"
        ok, prompt_id = await self.send_message_result(prompt)
        if not ok or not isinstance(prompt_id, int):
            logger.warning("手动补录提示消息发送失败，未创建会话")
            return
        await asyncio.to_thread(
            set_bot_session, self._db_path, chat_id=self._allowed_chat_id, purchase_id=0, field="manual",
            prompt_message_id=prompt_id, expires_at=now + 300, version=1, now=now, card_id=card_id,
        )

    async def _cb_unavailable(self, cq_id: str, card_id: str) -> None:
        snapshot = await asyncio.to_thread(get_card_snapshot, self._db_path, card_id)
        if not snapshot:
            await self._cb_answer(cq_id, "卡片已过期或无效")
            return
        await asyncio.to_thread(record_unavailable, self._db_path, snapshot, self._allowed_chat_id, int(time.time()))
        await self._cb_answer(cq_id, "已记录买不到，行情保留")

    async def _cb_wrong_calc(self, cq_id: str, card_id: str) -> None:
        snapshot = await asyncio.to_thread(get_card_snapshot, self._db_path, card_id)
        if not snapshot:
            await self._cb_answer(cq_id, "卡片已过期或无效")
            return
        _created, price_id = await asyncio.to_thread(
            record_wrong_calc, self._db_path, snapshot, self._allowed_chat_id, int(time.time())
        )
        if price_id is not None:
            await self._cb_answer(cq_id, "已标记算错并剔除该条报价（不影响同日其他报价）")
        else:
            await self._cb_answer(cq_id, "已记录算错反馈")

    async def _cb_purchase_mute(self, cq_id: str, purchase_id_raw: str, days_raw: str) -> None:
        purchase_id = _pos_int(purchase_id_raw)
        days = int(days_raw) if re.fullmatch(r"\d{1,4}", str(days_raw or "")) else None
        if purchase_id is None or days is None:
            await self._cb_answer(cq_id, "参数无效")
            return
        purchase = await asyncio.to_thread(get_purchase, self._db_path, purchase_id)
        if not purchase or purchase.get("is_deleted"):
            await self._cb_answer(cq_id, "记录不存在或已撤销")
            return
        if days <= 0:
            await self._cb_answer(cq_id, "已保持不静音")
            return
        now = int(time.time())
        key = str(purchase.get("item_match_key") or f"purchase|{purchase_id}")
        label = f"{purchase.get('brand') or ''} {purchase.get('series_or_product') or purchase.get('product_key') or ''}".strip()
        await asyncio.to_thread(set_item_mute, self._db_path, key, label, now + days * 86400, now)
        await self._cb_answer(cq_id, f"已静音同款 {days} 天")

    async def _cb_purchase_edit(self, cq_id: str, purchase_id_raw: str, field_code: str) -> None:
        purchase_id = _pos_int(purchase_id_raw)
        if purchase_id is None:
            await self._cb_answer(cq_id, "参数无效")
            return
        purchase = await asyncio.to_thread(get_purchase, self._db_path, purchase_id)
        if not purchase or purchase.get("is_deleted"):
            await self._cb_answer(cq_id, "记录不存在或已撤销")
            return
        field = "price" if field_code == "p" else "quantity"
        if field == "price":
            prompt = "请直接回复这条消息一个新的实付总价数字，例：72.5；5分钟内有效"
        else:
            prompt = "请直接回复这条消息新的购买数量（正整数），例：2；5分钟内有效"
        await self._cb_answer(cq_id, "请回复新数值")
        ok, prompt_id = await self.send_message_result(prompt)
        if not ok or not isinstance(prompt_id, int):
            logger.warning("修改提示消息发送失败，未创建会话")
            return
        now = int(time.time())
        await asyncio.to_thread(
            set_bot_session, self._db_path, chat_id=self._allowed_chat_id, purchase_id=int(purchase_id),
            field=field, prompt_message_id=prompt_id, expires_at=now + 300,
            version=int(purchase.get("version") or 1), now=now,
        )

    async def _cb_purchase_undo(
        self, cq_id: str, purchase_id_raw: str, version_raw: str | None = None
    ) -> None:
        purchase_id = _pos_int(purchase_id_raw)
        if purchase_id is None:
            await self._cb_answer(cq_id, "参数无效")
            return
        expected_version: int | None = None
        if version_raw is not None:
            expected_version = _pos_int(version_raw)
            if expected_version is None:
                await self._cb_answer(cq_id, "参数无效")
                return
        changed = await asyncio.to_thread(
            undo_purchase, self._db_path, purchase_id, expected_version=expected_version
        )
        if changed:
            await asyncio.to_thread(clear_bot_sessions, self._db_path, self._allowed_chat_id, purchase_id)
            await self._cb_answer(cq_id, "已撤销该笔实买记录")
        else:
            purchase = await asyncio.to_thread(get_purchase, self._db_path, purchase_id)
            if purchase and purchase.get("is_deleted"):
                await self._cb_answer(cq_id, "记录已撤销或不存在")
            elif expected_version is not None or (purchase and purchase.get("restored_at")):
                await self._cb_answer(cq_id, "该撤销按钮已过期，未改动记录")
            else:
                await self._cb_answer(cq_id, "记录已撤销或不存在")

    async def _cb_purchase_restore(self, cq_id: str, purchase_id_raw: str, version_raw: str) -> None:
        purchase_id = _pos_int(purchase_id_raw)
        expected_version = _pos_int(version_raw)
        if purchase_id is None or expected_version is None:
            await self._cb_answer(cq_id, "参数无效")
            return
        purchase = await asyncio.to_thread(get_purchase, self._db_path, purchase_id)
        if not purchase or int(purchase.get("chat_id") or 0) != self._allowed_chat_id:
            await self._cb_answer(cq_id, "记录不存在")
            return
        if not purchase.get("is_deleted"):
            await self._cb_answer(cq_id, "这笔记录已是有效状态，无需恢复")
            return
        restored = await asyncio.to_thread(
            restore_purchase, self._db_path, purchase_id, expected_version,
            chat_id=self._allowed_chat_id, now=int(time.time()),
        )
        if not restored:
            await self._cb_answer(cq_id, "恢复确认已过期或状态已变化，未改动记录")
            return
        await self._cb_answer(cq_id, "已恢复记账")
        await self._send_purchase_panel(purchase_id, existing=False)

    async def _cb_purchase_restore_cancel(self, cq_id: str, purchase_id_raw: str) -> None:
        purchase_id = _pos_int(purchase_id_raw)
        if purchase_id is None:
            await self._cb_answer(cq_id, "参数无效")
            return
        await self._cb_answer(cq_id, "已取消恢复，该笔记录保持已撤销状态")

    async def _cb_unwatch(self, cq_id: str, watch_id_raw: str) -> None:
        watch_id = _pos_int(watch_id_raw)
        if watch_id is None:
            await self._cb_answer(cq_id, "参数无效")
            return
        existing = await asyncio.to_thread(get_watch, self._db_path, watch_id)
        if existing is None:
            await self._cb_answer(cq_id, "该关注词已取消或不存在")
            return
        removed = await asyncio.to_thread(delete_watch, self._db_path, watch_id=watch_id)
        if removed:
            keyword = str(removed.get("keyword") or "")
            await self._cb_answer(cq_id, f"已取消关注：{keyword}")
            try:
                await self.send_message(
                    f"✅ 已取消关注：<b>{_escape(keyword)}</b>\n将不再推送该关键词的提醒。"
                )
            except Exception:  # pragma: no cover - defensive
                logger.debug("取消关注回调确认消息发送失败（已忽略）", exc_info=True)
        else:
            await self._cb_answer(cq_id, "该关注词已取消或不存在")

    # ------------------------------------------------------------------ session input
    async def _try_handle_session_input(self, text: str, reply_to: int | None) -> bool:
        now = int(time.time())
        stripped = text.strip()
        pure_number = bool(_NUMBER_ONLY_RE.match(stripped))
        session = None
        reply_matches = False
        if reply_to is not None:
            # Strict reply matching: an explicit reply may ONLY match that prompt.
            session = await asyncio.to_thread(
                get_active_bot_session, self._db_path, self._allowed_chat_id, now,
                reply_to_message_id=reply_to,
            )
            if session is None:
                active = await asyncio.to_thread(
                    get_active_bot_session, self._db_path, self._allowed_chat_id, now
                )
                if pure_number or active is not None:
                    await self.send_message("该修改提示已过期，未改动任何记录")
                    return True
                return False
            reply_matches = True
        elif pure_number:
            # Pure number without an explicit reply may match the latest active session.
            session = await asyncio.to_thread(
                get_active_bot_session, self._db_path, self._allowed_chat_id, now
            )
        if session is None:
            return False
        if not pure_number and not reply_matches:
            return False
        field = str(session.get("field") or "")
        purchase_id = int(session.get("purchase_id") or 0)
        if field == "manual":
            match = _MANUAL_PAIR_RE.match(stripped)
            if not match:
                if reply_matches:
                    await self.send_message("格式不对，请回复：实付总价 数量（例：29.9 3）；5分钟内有效")
                    return True
                return False
            cents = _money_to_cents(match.group(1))
            qty = _pos_int(match.group(2))
            if cents is None or qty is None:
                await self.send_message("请输入合法的正数：实付总价 数量（例：29.9 3）")
                return True
            card_id = str(session.get("card_id") or "")
            snapshot = await asyncio.to_thread(get_card_snapshot, self._db_path, card_id)
            if not snapshot:
                await asyncio.to_thread(clear_bot_sessions, self._db_path, self._allowed_chat_id, 0)
                await self.send_message("卡片已过期或无效，请重新点击「我买了」。")
                return True
            if (
                str(snapshot.get("card_kind") or "") == "below_lower_bound"
                or str(snapshot.get("tier") or "") == "below_lower_bound"
            ):
                await asyncio.to_thread(clear_bot_sessions, self._db_path, self._allowed_chat_id, 0)
                await self.send_message("该卡为低于安全下限警示，仅作线索提醒未入账；请使用「记账」手动补记。")
                return True
            existing = await asyncio.to_thread(
                get_purchase_by_card_chat, self._db_path, card_id, self._allowed_chat_id
            )
            if existing is not None:
                await asyncio.to_thread(clear_bot_sessions, self._db_path, self._allowed_chat_id, 0)
                if existing.get("is_deleted"):
                    await self._send_restore_purchase_panel(existing)
                else:
                    await self._send_purchase_panel(int(existing["id"]), existing=True)
                return True
            units_per_order = float(snapshot.get("units_per_order") or 0)
            units = units_per_order * qty if units_per_order > 0 else None
            rebate_cents = int(snapshot.get("rebate_cash_cents") or 0)
            effective_cents = max(0, cents - rebate_cents)
            new_id, created = await asyncio.to_thread(
                create_purchase_from_snapshot, self._db_path, snapshot,
                chat_id=self._allowed_chat_id, now=now,
                overrides={
                    "cash_total_cents": cents, "effective_total_cents": effective_cents,
                    "rebate_expected_cents": rebate_cents, "total_standard_units": units,
                    "buy_quantity": qty, "units_per_order": units_per_order if units_per_order > 0 else None,
                    "spec_summary": snapshot.get("spec_summary") or "", "note": "手动补录实付总价与数量",
                    "series_or_product": snapshot.get("series_or_product") or "",
                    "brand": snapshot.get("brand") or "", "category": snapshot.get("category") or "",
                    "standard_unit_label": snapshot.get("standard_unit_label") or "元/件",
                },
            )
            await asyncio.to_thread(clear_bot_sessions, self._db_path, self._allowed_chat_id, 0)
            await self._send_purchase_panel(int(new_id), existing=not created)
            return True

        purchase = await asyncio.to_thread(get_purchase, self._db_path, purchase_id)
        if not purchase or purchase.get("is_deleted"):
            await asyncio.to_thread(clear_bot_sessions, self._db_path, self._allowed_chat_id, purchase_id)
            await self.send_message("记录不存在或已撤销，请重新点击按钮。")
            return True
        if int(purchase.get("version") or 1) != int(session.get("version") or 1):
            await asyncio.to_thread(clear_bot_sessions, self._db_path, self._allowed_chat_id, purchase_id)
            await self.send_message("记录已更新，请重新点击修改按钮。")
            return True
        if field == "price":
            match = _EDIT_NUMBER_RE.match(stripped)
            cents = _money_to_cents(match.group(1)) if match else None
            if cents is None:
                if reply_matches or pure_number:
                    await self.send_message("金额不合法，请输入正的实付总价数字，例：72.5；5分钟内有效")
                    return True
                return False
            units = float(purchase.get("total_standard_units") or 0)
            rebate_exp = int(purchase.get("rebate_expected_cents") or 0)
            effective_cents = max(0, cents - rebate_exp)
            fields: dict[str, Any] = {
                "cash_total_cents": cents,
                "actual_total_price": cents / 100.0,
                "effective_total_cents": effective_cents,
                "total_amount_text": f"实付{cents / 100.0:.2f}元" + (f"，预计返{rebate_exp / 100.0:.2f}元" if rebate_exp else ""),
            }
            if units > 0:
                fields["cash_unit_price"] = (cents / 100.0) / units
                fields["effective_unit_price"] = (effective_cents / 100.0) / units
            ok = await asyncio.to_thread(
                update_purchase_fields, self._db_path, purchase_id, int(session["version"]), fields
            )
            if not ok:
                await self.send_message("记录已更新，请重新点击修改按钮。")
                return True
            await asyncio.to_thread(clear_bot_sessions, self._db_path, self._allowed_chat_id, purchase_id)
            label = _unit_suffix(purchase.get("standard_unit_label"))
            line = f"✅ 已更新实付价：¥{cents / 100.0:.2f}｜折合 ¥{(effective_cents / 100.0 / units) if units > 0 else 0:.2f}/{_escape(label)}"
            if rebate_exp > 0:
                line += f"\n原单预计返利 ¥{rebate_exp / 100.0:.2f} 保持不变，如有变化可继续手动调整。"
            await self.send_message(line)
            return True
        if field == "quantity":
            qty_match = re.match(r"^\s*(\d+)\s*(?:件|组|份|单)?\s*$", stripped)
            if not qty_match:
                if reply_matches or pure_number:
                    await self.send_message("数量不合法，请输入正整数（件/组），例：2；5分钟内有效")
                    return True
                return False
            qty = _pos_int(qty_match.group(1))
            if qty is None:
                await self.send_message("数量不合法，请输入正整数（件/组），例：2；5分钟内有效")
                return True
            units_per_order = float(purchase.get("units_per_order") or 0)
            if units_per_order <= 0 and purchase.get("total_standard_units") and purchase.get("buy_quantity"):
                try:
                    units_per_order = float(purchase["total_standard_units"]) / int(purchase["buy_quantity"])
                except (TypeError, ValueError, ZeroDivisionError):
                    units_per_order = 0.0
            if units_per_order <= 0:
                await self.send_message("缺少单件规格信息，无法按数量重算单价；可改用「✏️ 改实付价」。")
                return True
            new_units = units_per_order * qty
            cash_cents = int(purchase.get("cash_total_cents") or round(float(purchase.get("actual_total_price") or 0) * 100))
            rebate_exp = int(purchase.get("rebate_expected_cents") or 0)
            eff_cents = int(purchase.get("effective_total_cents") if purchase.get("effective_total_cents") is not None else max(0, cash_cents - rebate_exp))
            fields = {
                "buy_quantity": qty,
                "total_standard_units": new_units,
                "units_per_order": units_per_order,
                "cash_unit_price": (cash_cents / 100.0) / new_units,
                "effective_unit_price": (eff_cents / 100.0) / new_units,
            }
            ok = await asyncio.to_thread(
                update_purchase_fields, self._db_path, purchase_id, int(session["version"]), fields
            )
            if not ok:
                await self.send_message("记录已更新，请重新点击修改按钮。")
                return True
            await asyncio.to_thread(clear_bot_sessions, self._db_path, self._allowed_chat_id, purchase_id)
            label = _unit_suffix(purchase.get("standard_unit_label"))
            line = (
                f"✅ 已更新数量：{qty} 件｜折合 ¥{(eff_cents / 100.0 / new_units):.2f}/{_escape(label)}"
                f"（实付 ¥{cash_cents / 100.0:.2f} 不变）"
            )
            if rebate_exp > 0:
                scope = str(purchase.get("rebate_scope") or "")
                scope_cn = "整单返" if scope == "order_total" else ("每件返" if scope == "per_item" else "返利")
                line += f"\n原单含预计返利 ¥{rebate_exp / 100.0:.2f}（{scope_cn}），请顺手确认返利是否变化。"
            await self.send_message(line)
            return True
        await asyncio.to_thread(clear_bot_sessions, self._db_path, self._allowed_chat_id, purchase_id)
        return True

    # ------------------------------------------------------------------ commands
    async def _cmd_watch(self, args: list[str]) -> None:
        keyword, max_price_cents, error = parse_watch_args(args)
        example = "例如：关注 咖啡豆 50 或 关注 牛奶 35元"
        if error == "empty":
            await self.send_message(f"请发送「关注 关键词 [上限价]」，{example}")
            return
        if error == "invalid_price":
            await self.send_message(f"上限价需为正数（单位元），{example}")
            return
        if error == "invalid_keyword":
            await self.send_message(f"关键词需包含文字或数字，不能只有标点符号，{example}")
            return
        if error == "keyword_too_long":
            await self.send_message("关键词过长（最多 64 个字符），未加入关注。")
            return
        now = int(time.time())
        existing = await asyncio.to_thread(find_watch_by_keyword, self._db_path, keyword)
        result = await asyncio.to_thread(
            add_watch, self._db_path, keyword, max_price_cents, now, baseline_status="pending"
        )
        status = str(result.get("status") or "")
        if status == "limit":
            await self.send_message(
                "最多同时关注 20 个关键词，请先取消旧词：\n"
                "发送「关注列表」查看，或「取消关注 关键词 / 列表编号」移除。"
            )
            return
        if status not in {"created", "updated"} or not result.get("watch"):
            await self.send_message(f"未能添加关注，请稍后重试。{example}")
            return
        watch = result["watch"]
        limit_line = (
            f"🎯 上限价：¥{max_price_cents / 100:.2f}（仅在不高于上限时提醒）"
            if max_price_cents is not None else "🎯 上限价：不限价"
        )
        if status == "updated" or existing is not None:
            await self.send_message(
                f"✅ 已更新关注：<b>{_escape(watch.get('keyword'))}</b>\n"
                f"{limit_line}\n"
                "此后有新好价立即实时提醒；发送「取消关注 "
                f"{_escape(watch.get('keyword'))}」可取消。"
            )
            return
        # Newly created watch is 'pending': silently baseline current search results and only
        # flip to 'ready' after a complete, trustworthy search response (never timeout/429/skip).
        items: list[dict[str, Any]] = []
        baseline_ok = False
        baseline_count = 0
        try:
            client = self._get_xianbao_public()
            items = await call_public_search(
                client, str(watch.get("keyword") or keyword), limit=10, background=False
            )
            if bool(getattr(client, "last_search_skipped", False)):
                baseline_ok = False
            else:
                completed = await asyncio.to_thread(
                    complete_watch_baseline, self._db_path, int(watch["id"]), items, now
                )
                if completed.get("status") in {"ready", "not_pending"}:
                    baseline_ok = True
                    baseline_count = int(completed.get("seeded") or 0)
        except XianbaoRateLimitError as exc:
            logger.info("关注建词基线同步被限流：retry_after=%s", getattr(exc, "retry_after", 0))
        except XianbaoPublicError:
            pass
        except asyncio.CancelledError:
            raise
        except Exception:
            pass
        lines = [f"✅ 已关注：<b>{_escape(watch.get('keyword'))}</b>", limit_line]
        if baseline_ok:
            lines.append(f"📥 已静默记录当前 {len(items)} 条历史结果（不推送旧帖）")
            if items:
                latest = items[0] if isinstance(items[0], dict) else {}
                ref_title = str(latest.get("title") or "").strip() or "（无标题）"
                ref_price = extract_watch_price_cents(latest)
                ref_line = ref_title[:60] + ("…" if len(ref_title) > 60 else "")
                if ref_price is not None:
                    ref_line += f"（¥{ref_price / 100:.2f}）"
                lines.append(f"👀 最新参考：{_escape(ref_line)}")
        else:
            lines.append("⚠️ 建词基线同步暂时失败，后续后台巡逻会静默补做基线（不会推送旧帖）")
        lines.append("此后有新好价立即实时提醒；发送「取消关注 "
                     f"{_escape(watch.get('keyword'))}」可取消。")
        await self.send_message("\n".join(lines))

    async def _cmd_watches(self) -> None:
        watches = await asyncio.to_thread(list_watches, self._db_path)
        if not watches:
            await self.send_message(
                "👀 <b>关注列表</b>\n暂无关注词。发送「关注 关键词 [上限价]」新增，"
                "例如：关注 咖啡豆 50"
            )
            return
        lines = ["👀 <b>关注列表</b>", ""]
        for idx, watch in enumerate(watches, start=1):
            max_cents = watch.get("max_price_cents")
            limit_text = f"¥{int(max_cents) / 100:.2f}" if max_cents is not None else "不限价"
            hits = int(watch.get("hit_count") or 0)
            lines.append(
                f"{idx}. <b>{_escape(watch.get('keyword'))}</b>｜上限价：{limit_text}"
                f"｜累计提醒：{hits} 次"
            )
        lines.extend(["", "发送「取消关注 关键词」或「取消关注 列表编号」可移除。"])
        await self.send_message("\n".join(lines))

    async def _cmd_unwatch(self, args: list[str]) -> None:
        raw = " ".join(args).strip()
        if not raw:
            await self.send_message(
                "请发送「取消关注 关键词」或「取消关注 列表编号」，例如：取消关注 咖啡豆 或 取消关注 1"
            )
            return
        target = await asyncio.to_thread(resolve_watch_for_unwatch, self._db_path, raw)
        if target is None:
            await self.send_message(
                f"未找到关注词：{_escape(raw)}\n发送「关注列表」可查看当前关注词与编号。"
            )
            return
        removed = await asyncio.to_thread(
            delete_watch, self._db_path, watch_id=int(target["id"])
        )
        if removed is None:
            await self.send_message(f"未找到关注词：{_escape(raw)}")
            return
        await self.send_message(
            f"✅ 已取消关注：<b>{_escape(removed.get('keyword'))}</b>\n将不再推送该关键词的提醒。"
        )

    async def _cmd_price(self, args: list[str]) -> None:
        keyword = " ".join(args).strip()
        if not keyword:
            await self.send_message("请发送「查价 关键词」，例如：查价 柴火大院 或 查价 五常大米")
            return
        now = int(time.time())
        local = await asyncio.to_thread(query_price_history_keyword, self._db_path, keyword, now, 90)
        purchases = await asyncio.to_thread(query_purchases_keyword, self._db_path, keyword, 100)
        external = None
        if int(local.get("days", 0)) == 0 and self._xianbao_client is not None:
            parts = keyword.split()
            brand_hint = parts[0] if len(parts) >= 2 else ""
            try:
                data = await self._xianbao_client.fetch_by_title(keyword, limit=3)
                external = normalize_xianbao_market(
                    data, "title", brand=brand_hint, product=keyword
                )
            except Exception:
                external = None
        for message in format_price_lookup_messages(
            keyword, local=local, purchases=purchases, external=external, now=now
        ):
            await self.send_message(message)

    async def _cmd_bought(self, args: list[str]) -> None:
        keyword = " ".join(args).strip()
        now = int(time.time())
        purchases = await asyncio.to_thread(
            list_purchases, self._db_path, keyword=keyword, limit=20, include_deleted=False
        )
        for message in format_bought_messages(purchases, keyword=keyword, now=now):
            await self.send_message(message)

    async def _cmd_today(self) -> None:
        now = int(time.time())
        day_start, day_end = beijing_day_bounds(now)
        rows = await asyncio.to_thread(query_today_price_rows, self._db_path, day_start, day_end, 80)
        hidden = 0
        ids = []
        for row in rows:
            article_id = article_id_from_record(row)
            if article_id:
                ids.append(article_id)
        if ids:
            invalid = await self._public_invalid_ids(ids)
            if invalid:
                kept = []
                for row in rows:
                    article_id = article_id_from_record(row)
                    if article_id and article_id in invalid:
                        hidden += 1
                        continue
                    kept.append(row)
                rows = kept
        for message in format_today_messages(rows, now=now, hidden_consensus=hidden):
            await self.send_message(message)

    async def _cmd_hot(self, args: list[str]) -> None:
        choice = parse_hot_choice(args) if args else ("yixiaoshi", "1小时榜")
        if choice is None:
            await self.send_message("请发送「热榜」「热榜 今日」或「热榜 3小时」。")
            return
        act, label = choice
        client = self._get_xianbao_public()
        try:
            items = await client.fetch_rank(act=act, limit=10)
        except XianbaoRateLimitError as exc:
            await self.send_message(f"⏳ {_escape(str(exc))}")
            return
        except XianbaoPublicError as exc:
            await self.send_message(f"⚠️ 热榜暂时不可用：{_escape(str(exc))}")
            return
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("热榜命令异常")
            await self.send_message("⚠️ 热榜暂时不可用，请稍后再试。")
            return
        for message in format_rank_messages(items, act_label=label):
            await self.send_message(message)

    async def _cmd_search(self, args: list[str]) -> None:
        keyword = " ".join(args).strip()
        if not keyword:
            await self.send_message("请发送「搜 关键词」，例如：搜 咖啡豆 或 /search 咖啡豆")
            return
        client = self._get_xianbao_public()
        try:
            items = await client.fetch_search(keyword, limit=10)
        except XianbaoRateLimitError as exc:
            await self.send_message(f"⏳ {_escape(str(exc))}")
            return
        except XianbaoPublicError as exc:
            await self.send_message(f"⚠️ 搜索暂时不可用：{_escape(str(exc))}")
            return
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("搜命令异常")
            await self.send_message("⚠️ 搜索暂时不可用，请稍后再试。")
            return
        ids = []
        for item in items:
            article_id = extract_xianbao_article_id(item.get("url"))
            if article_id:
                ids.append(article_id)
        if ids:
            invalid = await self._public_invalid_ids(ids)
            if invalid:
                items = [
                    item for item in items
                    if extract_xianbao_article_id(item.get("url")) not in invalid
                ]
        for message in format_search_messages(items[:10], keyword):
            await self.send_message(message)

    async def _cmd_coupon(self) -> None:
        client = self._get_xianbao_public()
        try:
            items = await client.fetch_shenghuo(page_size=12)
        except XianbaoRateLimitError as exc:
            await self.send_message(f"⏳ {_escape(str(exc))}")
            return
        except XianbaoPublicError as exc:
            await self.send_message(f"⚠️ 红包/外卖券暂时不可用：{_escape(str(exc))}")
            return
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("红包/外卖券命令异常")
            await self.send_message("⚠️ 红包/外卖券暂时不可用，请稍后再试。")
            return
        for message in format_coupon_messages(items, now_ts=int(time.time())):
            await self.send_message(message)

    def _ops_identity_ok(self, update: dict[str, Any], message: dict[str, Any]) -> bool:
        """Strict /ops identity: admin positive private chat + matching from.id, no forwarding."""
        if not isinstance(update, dict) or not isinstance(message, dict):
            return False
        allowed = int(self._allowed_chat_id or 0)
        if allowed <= 0:
            return False
        chat = message.get("chat")
        from_user = message.get("from")
        if not isinstance(chat, dict) or not isinstance(from_user, dict):
            return False
        if str(chat.get("type") or "").strip().lower() != "private":
            return False
        chat_id = chat.get("id")
        from_id = from_user.get("id")
        if isinstance(chat_id, bool) or not isinstance(chat_id, int) or chat_id != allowed:
            return False
        if isinstance(from_id, bool) or not isinstance(from_id, int) or from_id != allowed:
            return False
        if bool(from_user.get("is_bot")):
            return False
        if bool(message.get("is_automatic_forward")):
            return False
        for key in (
            "forward_origin", "forward_from", "forward_from_chat",
            "forward_from_message_id", "forward_sender_name", "forward_date",
            "forward_signature", "sender_chat",
        ):
            if message.get(key) is not None:
                return False
        return True

    async def _cmd_ops(self, args: list[str]) -> None:
        if args == []:
            mode = "today"
        elif len(args) == 1 and str(args[0]).strip().lower() == "yesterday":
            mode = "yesterday"
        else:
            await self._send_plain("用法：/ops 查看今日实时统计；/ops yesterday 查看昨日日报。")
            return
        now = int(time.time())
        try:
            report = await asyncio.to_thread(
                aggregate_ops_report,
                self._db_path,
                now=now,
                day=mode,
                daily_llm_cap=self._daily_llm_cap,
                admin_chat_id=self._allowed_chat_id,
            )
            text = format_ops_report(report)
            validate_ops_report_text(text)
        except (OpsStatsUnavailable, OpsReportTooLong):
            await self._send_plain("⚠️ 运行统计暂不可用（数据库忙或读取失败），未生成报告。")
            return
        except Exception:
            await self._send_plain("⚠️ 运行统计暂不可用，未生成报告。")
            return
        await self._send_plain(text)

    async def _send_plain(self, text: str) -> None:
        try:
            await self.send_message(text, parse_mode=None)
        except TypeError:
            await self.send_message(text)

    async def _cmd_report(self, args: list[str]) -> None:
        now = int(time.time())
        parsed_month = parse_month_argument(args, now=now)
        if parsed_month is None:
            await self.send_message("月份格式不对，请发送「月报」或「月报 2026-11」（YYYY-MM）。")
            return
        year, month = parsed_month
        try:
            current_rules = self._current_rules()
        except Exception:
            await self.send_message("⚠️ 当前规则暂不可用，未生成月报（继续保留原规则）。")
            return
        report = await asyncio.to_thread(
            build_monthly_report, self._db_path, year, month, now=now, rules=current_rules
        )
        for message in format_monthly_report_messages(report):
            await self.send_message(message)

    @staticmethod
    def _analysis_value(analysis: Any, key: str, default: Any = None) -> Any:
        if isinstance(analysis, dict):
            return analysis.get(key, default)
        return getattr(analysis, key, default)

    def _manual_invalid_message(self, analysis: Any, calc: Any) -> str:
        def missing_positive(value: Any) -> bool:
            if value is None or isinstance(value, bool):
                return True
            try:
                return float(value) <= 0
            except (TypeError, ValueError):
                return True

        price = self._analysis_value(analysis, "final_cash_price")
        unit_value = self._analysis_value(analysis, "unit_spec_value")
        unit_raw = self._analysis_value(analysis, "unit_spec_unit")
        if missing_positive(price):
            return (
                "⚠️ 缺少实付金额，未记账。请补充后重发，例如："
                "记账 五常大米 5kg 39.9元"
            )
        if missing_positive(unit_value) or not str(unit_raw or "").strip():
            return (
                "⚠️ 缺少商品规格（净含量/抽数/克重/单位），未记账。请补充后重发，例如："
                "记账 五常大米 5kg 39.9元"
            )
        reason = str(getattr(calc, "invalid_reason", "") or "")
        if reason == "missing_price":
            return "⚠️ 实付金额缺失或不合法，未记账。请补充正确金额后重发。"
        if reason == "missing_spec":
            return "⚠️ 缺少商品规格或单位，未记账。请补充规格（如 5kg、500g×3袋、24包）后重发。"
        if reason in {"zhang_needs_verify", "zhang_vs_chou_conflict"}:
            return (
                "⚠️ 抽纸规格的“张/抽/层/包数”不完整或互相冲突，未记账。"
                "请补充每包明确抽数（如 80抽/包，而不是只写 320张）后重发。"
            )
        if reason == "missing_quantity" or getattr(calc, "display_only", False):
            return (
                "⚠️ 购买数量/件数未明确，未记账。请补充件数后重发，例如："
                "记账 五常大米 5kg×1袋 39.9元"
            )
        if reason == "invalid_quantity":
            return "⚠️ 数量不明确，未记账。请补充正整数购买件数与包装数后重发。"
        if reason in {"missing_brand", "missing_product", "category_invalid"}:
            return (
                "⚠️ 未能识别品牌、商品或可换算品类，未记账。请补充品牌、商品名和规格后重发，"
                "例如：记账 柴火大院 五常大米 5kg 39.9元"
            )
        if reason in {"unit_incompatible", "out_of_range"}:
            return "⚠️ 规格单位不匹配或折算单价异常，未记账。请核对规格与金额后重发。"
        if reason in {"confidence_not_high", "uncertain_parse", "missing_evidence"}:
            return (
                "⚠️ 信息不够完整明确，未记账。请补充品牌、商品、规格、数量与实付金额后重发，"
                "例如：记账 柴火大院 五常大米 5kg 39.9元"
            )
        return (
            "⚠️ 未能完成记账。请按「记账 商品 规格 数量 实付金额」补充完整后重发，"
            "例如：记账 五常大米 5kg 39.9元"
        )

    async def _cmd_buy(self, args: list[str]) -> None:
        content = " ".join(args).strip()
        if not content:
            await self.send_message(
                "请发送「记账 商品 规格 实付金额」，例如：\n"
                "记账 五常大米 5kg 39.9元（也可用 /buy 五常大米 5kg 39.9元）"
            )
            return
        deepseek = self._deepseek or getattr(self, "_deepseek_client", None)
        if deepseek is None or getattr(deepseek, "configured", True) is False:
            await self.send_message(
                "⚠️ 智能记账暂不可用：DeepSeek 未配置。请配置 DEEPSEEK_API_KEY 后重试；"
                "也可用推送卡片上的「🛒 我买了」记录。"
            )
            return
        now = int(time.time())
        day_str = datetime.fromtimestamp(now, tz=BJ_TZ).strftime("%Y-%m-%d")
        cap = int(self._daily_llm_cap)
        db_path = self._db_path
        try:
            current_rules = self._current_rules()
        except Exception:
            await self.send_message("⚠️ 当前规则暂不可用，未记账（继续保留原规则）。")
            return
        custom_categories = valid_custom_categories(
            getattr(current_rules, "custom_categories", {}) or {}
        )

        def quota_check() -> tuple[bool, int, int, bool]:
            return reserve_llm_call(db_path, day_str, cap, now)

        deal = RawDeal(source="manual", title=content[:300], summary=content[:1000])
        try:
            analysis = await call_deepseek_analyze(
                deepseek,
                deal,
                custom_categories=custom_categories,
                quota_check=quota_check,
            )
        except LLMCapExceeded as exc:
            await self.send_message(
                f"⚠️ 今日智能记账额度已用完（{int(exc.used)}/{int(exc.cap)}），明日自动恢复；"
                "也可用推送卡片上的「🛒 我买了」记录。"
            )
            return
        except LLMConfigError:
            await self.send_message(
                "⚠️ 智能记账暂不可用：DeepSeek 未配置或密钥无效，请检查 DEEPSEEK_API_KEY；"
                "也可用推送卡片上的「🛒 我买了」记录。"
            )
            return
        except LLMParseError as exc:
            logger.warning("记账 DeepSeek 抽取失败（code=%s）", getattr(exc, "code", "error"))
            await self.send_message(
                "⚠️ 智能记账这次没解析成功，未写入账本。请稍后重试，或补充更完整的商品/规格/金额后重发。"
            )
            return
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.warning("记账调用异常：%s", type(exc).__name__)
            await self.send_message("⚠️ 智能记账暂时不可用，未写入账本。请稍后重试。")
            return
        calc = compute_price(
            analysis, title=content, summary="", custom_categories=custom_categories
        )
        if not (
            getattr(calc, "ok", False)
            and getattr(calc, "order_total_known", False)
            and not getattr(calc, "display_only", False)
            and float(getattr(calc, "total_standard_units", 0) or 0) > 0
            and int(getattr(calc, "cash_total_cents", 0) or 0) > 0
        ):
            await self.send_message(self._manual_invalid_message(analysis, calc))
            return
        item_key = build_item_match_key(
            analysis, calc, deal, custom_categories=custom_categories
        )
        snapshot = build_card_snapshot_data(
            card_id=None,
            event_id=None,
            chat_id=None,
            deal=deal,
            analysis=analysis,
            calc=calc,
            now=now,
            card_kind="deal",
        )
        purchase_id, created = await asyncio.to_thread(
            create_purchase_from_snapshot,
            db_path,
            snapshot,
            chat_id=self._allowed_chat_id,
            now=now,
            overrides={
                "source": "manual",
                "note": "自然语言记账",
                "item_match_key": item_key,
            },
        )
        if not purchase_id:
            await self.send_message("⚠️ 记账写入失败，请稍后重试。")
            return
        purchase = await asyncio.to_thread(get_purchase, db_path, int(purchase_id))
        if not purchase:
            await self.send_message("✅ 已记入个人实买账本。")
            return
        markup = purchase_panel_markup(int(purchase_id), allow_mute=False)
        await self.send_message(
            format_manual_purchase_confirm(purchase) + ("" if created else "\n（该记录已存在）"),
            reply_markup=markup,
        )

    async def _reply_mute_status(self) -> None:
        now = int(time.time())
        states = await asyncio.to_thread(list_category_states, self._db_path, now)
        mutes = await asyncio.to_thread(list_item_mutes, self._db_path, now)
        await self.send_message(format_mute_status(states, mutes, now=now))

    async def _cmd_low(self, args: list[str]) -> None:
        category = " ".join(args).strip()
        if not category:
            await self.send_message("请发送「缺货 品类」，例如：缺货 纸品 或 缺货 水饺")
            return
        now = int(time.time())
        await asyncio.to_thread(set_category_state, self._db_path, category, "low", None, now)
        await self.send_message(
            f"✅ 已将「{_escape(category)}」切为<b>缺货放宽档</b>：价格达到或接近近 90 天均价即推送常规好价。\n"
            f"发送「恢复 {_escape(category)}」可恢复默认档位。"
        )

    async def _cmd_mute(self, args: list[str]) -> None:
        joined = " ".join(args).strip()
        if not joined:
            await self._reply_mute_status()
            return
        match = re.match(r"^(.*\S)\s+(\d{1,3})\s*天?$", joined)
        if match:
            category = match.group(1).strip()
            days = int(match.group(2))
        else:
            category = joined
            days = 30
        days = max(1, min(365, days))
        if category in {"同款", "全部同款"}:
            await self.send_message("同款静音请在实买确认卡片上点「🔇 静音同款30天 / 15天」；回复「静音」可查看，回复「恢复 同款 关键词」可解除。")
            return
        now = int(time.time())
        until_ts = now + days * 86400
        await asyncio.to_thread(set_category_state, self._db_path, category, "muted", until_ts, now)
        await self.send_message(
            f"🔇 已静音「{_escape(category)}」常规好价 <b>{days} 天</b>（到期自动恢复 normal；破底漏价仍会提醒）。\n"
            f"发送「恢复 {_escape(category)}」可提前恢复。"
        )

    async def _cmd_normal(self, args: list[str]) -> None:
        joined = " ".join(args).strip()
        if not joined:
            await self._reply_mute_status()
            return
        if joined.startswith("同款"):
            keyword = joined[2:].strip()
            removed = await asyncio.to_thread(remove_item_mutes, self._db_path, keyword or None)
            await self.send_message(f"✅ 已解除同款静音 {removed} 项。" + ("" if keyword else "（全部同款）"))
            return
        states_removed = await asyncio.to_thread(clear_category_state, self._db_path, joined)
        mutes_removed = await asyncio.to_thread(remove_item_mutes, self._db_path, joined)
        if states_removed == 0 and mutes_removed == 0:
            await self.send_message(f"未找到匹配的品类档位或同款静音：{_escape(joined)}\n发送「静音」可查看当前列表。")
            return
        await self.send_message(
            f"✅ 已恢复「{_escape(joined)}」：恢复品类档位 {states_removed} 项，解除同款静音 {mutes_removed} 项。"
        )

    async def _maybe_handle_group_chatid(self, message: dict[str, Any]) -> bool:
        """Owner-only /chatid in groups: privately DM group title+chat_id; otherwise silent."""
        chat = message.get("chat")
        from_user = message.get("from")
        if not isinstance(chat, dict) or not isinstance(from_user, dict):
            return False
        if str(chat.get("type") or "").lower() not in {"group", "supergroup"}:
            return False
        try:
            from_id = int(from_user.get("id"))
            group_id = int(chat.get("id"))
        except (TypeError, ValueError):
            return False
        if from_id != self._allowed_chat_id:
            return False
        text = message.get("text")
        if not isinstance(text, str):
            return False
        stripped = text.strip()
        if not _GROUP_CHATID_RE.match(stripped):
            return False
        if "@" in stripped and self._bot_username:
            mention = stripped.split("@", 1)[1].strip().lower()
            if mention != self._bot_username.lower():
                return False
        title = str(chat.get("title") or "").strip() or "未命名群组"
        hint = (
            "🆔 <b>群组信息</b>\n"
            f"群标题：{_escape(title)}\n"
            f"chat_id：<code>{group_id}</code>\n\n"
            "如需加入纯净好价群广播，请在 .env 中添加或修改：\n"
            f"<code>TG_BROADCAST_CHAT_IDS={group_id}</code>\n"
            "多个群用英文逗号分隔；修改后重新创建 deal-monitor 容器生效。"
        )
        await self.send_message(hint, chat_id=self._allowed_chat_id)
        return True

    @staticmethod
    def _clean_reload_text(value: Any, limit: int = 200) -> str:
        text = str(value or "")
        text = re.sub(r"[\x00-\x1f\x7f]+", " ", text)
        for token in ("prefilter:", "reason=", "dropped_"):
            text = re.sub(re.escape(token), "", text, flags=re.IGNORECASE)
        text = re.sub(r"\s+", " ", text).strip()
        return text[:limit]

    @staticmethod
    def _escape_clipped(value: Any, limit: int, max_encoded: int) -> str:
        plain = TelegramBot._clean_reload_text(value, limit)
        if not plain:
            return ""
        escaped = _escape(plain)
        if len(escaped) <= max_encoded:
            return escaped
        lo, hi = 0, len(plain)
        while lo < hi:
            mid = (lo + hi + 1) // 2
            if len(_escape(plain[:mid])) + 1 <= max_encoded:
                lo = mid
            else:
                hi = mid - 1
        return _escape(plain[:lo]) + "…"

    async def _send_reload_result(self, result: Any) -> None:
        data = result if isinstance(result, dict) else {"ok": False}
        if data.get("ok"):
            lines = ["✅ <b>规则重载成功</b>"]
            summary_esc = self._escape_clipped(data.get("summary") or "", 200, 300)
            if summary_esc:
                lines.append(summary_esc)
            if "brand_deal_cooldown_minutes" in data:
                try:
                    cooldown_minutes = int(data.get("brand_deal_cooldown_minutes", 0))
                except (TypeError, ValueError):
                    cooldown_minutes = 0
                lines.append(f"同品牌近价冷却：{max(0, cooldown_minutes)} 分钟")
            if "wecom_cover_mode" in data:
                mode_text = str(data.get("wecom_cover_mode") or "off")
                try:
                    dc = int(data.get("wecom_cover_daily_cap", 0) or 0)
                    mc = int(data.get("wecom_cover_monthly_cap", 0) or 0)
                except (TypeError, ValueError):
                    dc, mc = 0, 0
                lines.append(
                    f"WeCom 封面：{_escape(mode_text)}（日限 {dc} / 月限 {mc}）"
                )
            warnings = data.get("warnings") or []
            if isinstance(warnings, list) and warnings:
                lines.append("⚠️ 告警：")
                shown = 0
                for item in warnings[:10]:
                    lines.append("· " + self._escape_clipped(item, 120, 260))
                    shown += 1
                try:
                    total = int(data.get("warnings_total") or len(warnings))
                except (TypeError, ValueError):
                    total = len(warnings)
                remaining = max(0, total - shown)
                if remaining > 0:
                    lines.append(f"· …另有 {remaining} 条告警未显示")
            text = "\n".join(lines)
        else:
            reason_esc = self._escape_clipped(
                data.get("error") or data.get("reason") or "未知原因", 160, 300
            )
            lines = ["❌ <b>重载失败，继续使用原规则</b>"]
            if reason_esc:
                lines.append("原因：" + reason_esc)
            if "wecom_cover_mode" in data:
                actual_mode = str(data.get("wecom_cover_mode") or "off")
                lines.append(f"当前生效 WeCom 封面：{_escape(actual_mode)}")
            text = "\n".join(lines)
        await self.send_message(text)

    async def _try_handle_reload_command(
        self, message: dict[str, Any], text: str
    ) -> bool:
        stripped = (text or "").strip()
        is_cn_attempt = stripped.startswith("重载规则")
        is_slash_attempt = stripped.lower().startswith("/reload")
        if not (is_cn_attempt or is_slash_attempt):
            return False
        # Any reload-like message is consumed here (never falls through to help/edit
        # session); unauthorized/ambiguous attempts are silently ignored.
        chat = message.get("chat")
        from_user = message.get("from")
        if not isinstance(chat, dict) or not isinstance(from_user, dict):
            return True
        if str(chat.get("type") or "").lower() != "private":
            return True
        try:
            chat_id = int(chat.get("id"))
            from_id = int(from_user.get("id"))
        except (TypeError, ValueError):
            return True
        if (
            chat_id != self._allowed_chat_id
            or from_id != self._allowed_chat_id
            or chat_id != from_id
        ):
            return True
        valid = False
        if is_cn_attempt:
            valid = stripped == "重载规则"
        elif stripped.lower() == "/reload":
            valid = True
        else:
            match = re.fullmatch(r"/reload@([A-Za-z0-9_]+)", stripped, re.IGNORECASE)
            if match:
                target = match.group(1).lower()
                try:
                    username = await self._ensure_bot_username()
                except asyncio.CancelledError:
                    raise
                except Exception:
                    username = None
                valid = bool(username and target == str(username).lower())
        if not valid:
            return True
        if self._reload_rules_fn is None:
            result: dict[str, Any] = {"ok": False, "error": "未配置重载能力"}
        else:
            try:
                result = await self._reload_rules_fn()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                result = {"ok": False, "error": f"重载异常（{type(exc).__name__}）"}
        await self._send_reload_result(result)
        return True

    async def _handle_update(self, update: dict[str, Any]) -> None:
        if isinstance(update, dict) and isinstance(update.get("callback_query"), dict):
            await self._handle_callback_query(update["callback_query"])
            return
        if isinstance(update, dict) and isinstance(update.get("message"), dict):
            group_message = update["message"]
            group_chat = group_message.get("chat")
            if isinstance(group_chat, dict) and str(group_chat.get("type") or "").lower() in {
                "group", "supergroup"
            }:
                # Groups are read-only broadcast targets; the ONLY accepted group input is
                # the owner's /chatid, answered privately to TG_ALLOWED_CHAT_ID.
                await self._maybe_handle_group_chatid(group_message)
                return
        allowed, message = self._is_allowed(update)
        if not allowed:
            # Strict auth: silently ignore every other chat_id.
            return
        text = message.get("text")
        if not isinstance(text, str):
            return
        if await self._try_handle_reload_command(message, text):
            return
        reply_to = None
        reply_msg = message.get("reply_to_message")
        if isinstance(reply_msg, dict) and isinstance(reply_msg.get("message_id"), int):
            reply_to = int(reply_msg["message_id"])
        parsed = parse_user_command(text)
        if parsed is None:
            stripped = text.strip()
            if bool(_NUMBER_ONLY_RE.match(stripped)) or reply_to is not None:
                if await self._try_handle_session_input(text, reply_to):
                    return
            if stripped.startswith("/"):
                await self.send_message("暂不支持该指令。\n\n" + HELP_TEXT)
            return
        command, args = parsed

        if command == "ops":
            if not self._ops_identity_ok(update, message):
                return
            await self._cmd_ops(args)
            return

        if command == "ping":
            await self.send_message(f"pong · 北京时间 {beijing_now().strftime('%Y-%m-%d %H:%M:%S')}")
        elif command in {"help", "start", "menu"}:
            await self.send_message(HELP_TEXT)
        elif command == "status":
            await self._reply_status()
        elif command == "recent":
            n = parse_recent_arg(args)
            rows = await asyncio.to_thread(get_recent_kept_events, self._db_path, n)
            for chunk in format_recent_messages(rows):
                await self.send_message(chunk)
        elif command == "hot":
            await self._cmd_hot(args)
        elif command == "search":
            await self._cmd_search(args)
        elif command == "watch":
            await self._cmd_watch(args)
        elif command == "watches":
            await self._cmd_watches()
        elif command == "unwatch":
            await self._cmd_unwatch(args)
        elif command == "coupon":
            await self._cmd_coupon()
        elif command == "price":
            await self._cmd_price(args)
        elif command == "buy":
            await self._cmd_buy(args)
        elif command == "bought":
            await self._cmd_bought(args)
        elif command == "report":
            await self._cmd_report(args)
        elif command == "today":
            await self._cmd_today()
        elif command == "low":
            await self._cmd_low(args)
        elif command == "mute":
            await self._cmd_mute(args)
        elif command == "normal":
            await self._cmd_normal(args)
        elif command == "block":
            keyword = " ".join(args).strip()
            if not keyword:
                await self.send_message("请发送「拉黑 关键词」，例如：拉黑 漫花")
            elif len(keyword) > 64:
                await self.send_message("关键词过长（最多 64 个字符），未加入黑名单。")
            else:
                added = await asyncio.to_thread(add_dynamic_block, self._db_path, keyword)
                if added:
                    await self.send_message(
                        f"✅ 已加入全局黑名单：<b>{_escape(keyword)}</b>\n下一條线报起立即生效，无需重启。"
                    )
                else:
                    await self.send_message(f"ℹ️ 该词已在黑名单中：<b>{_escape(keyword)}</b>")
        elif command == "blocks":
            keywords = await asyncio.to_thread(list_dynamic_blocklist, self._db_path)
            for chunk in format_block_messages(keywords):
                await self.send_message(chunk)
        elif command == "unblock":
            keyword = " ".join(args).strip()
            if not keyword:
                await self.send_message("请发送「解封 关键词」，例如：解封 漫花")
            else:
                removed = await asyncio.to_thread(remove_dynamic_block, self._db_path, keyword)
                if removed:
                    await self.send_message(f"✅ 已移出动态黑名单：<b>{_escape(keyword)}</b>")
                else:
                    await self.send_message(f"未找到该黑名单词：<b>{_escape(keyword)}</b>")
        else:
            await self.send_message("暂不支持该指令。\n\n" + HELP_TEXT)
