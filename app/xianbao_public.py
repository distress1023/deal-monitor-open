"""线报酷公开 REST API + 公开免登 MCP 客户端（Phase 3.2）。

Endpoints (public, no login, direct domestic connection, trust_env=False):
  * GET  https://new.xianbao.fun/api/v1/rank?act=...&limit=...
  * GET  https://new.xianbao.fun/api/v1/search?q=...&limit=...
  * GET  https://new.xianbao.fun/api/v1/shenghuo?pageSize=...
  * POST https://new.xianbao.fun/api/mcp  JSON-RPC tools/call xianbao_status_summary

Safety / robustness:
  * shared conservative limiter: <=20 requests/min per endpoint (official public cap is
    60/min/IP), HTTP 429 sets a cooldown from Retry-After and returns a friendly error
    without retrying or crashing;
  * interactive commands have priority over background consensus checks (background
    checks skip when an endpoint is already >=80% used);
  * per-request timeout 6s (MCP 3s), 5-minute consensus cache;
  * every response is parsed defensively (missing fields are tolerated);
  * article IDs are only extracted from new.xianbao.fun/<slug>/<digits>.html URLs;
    www.smzdm.com/p/<id>/ IDs are NEVER used as 线报酷 article IDs.
"""
from __future__ import annotations

import collections
import asyncio
import html as html_lib
import json
import logging
import re
import time
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
from typing import Any
from urllib.parse import urlsplit

import httpx

from app.url_upgrade import (
    is_trusted_official_article_upgrade,
    upgrade_trusted_official_https,
)

logger = logging.getLogger("deal_monitor.xianbao_public")

XIANBAO_BASE = "https://new.xianbao.fun"
XIANBAO_HOSTS = frozenset({"new.xianbao.fun", "www.xianbao.fun", "xianbao.fun"})
RANK_ENDPOINT = "/api/v1/rank"
SEARCH_ENDPOINT = "/api/v1/search"
SHENGHUO_ENDPOINT = "/api/v1/shenghuo"
ARTICLE_ENDPOINT = "/api/v1/article"
MCP_ENDPOINT = "/api/mcp"
MCP_TOOL_STATUS = "xianbao_status_summary"

DEFAULT_RATE_LIMIT = 20
DEFAULT_RATE_WINDOW = 60.0
DEFAULT_TIMEOUT = 6.0
MCP_TIMEOUT = 3.0
CONSENSUS_CACHE_TTL = 300.0
SEARCH_NOTE = "注：来自线报酷本站搜索（不含独立值得买流），实际库存以原文为准"
_XB_ARTICLE_PATH_RE = re.compile(r"^/([a-zA-Z0-9_-]+)/(\d+)\.html$")
_XB_EXTRA_PATH_RE = re.compile(r"^/(\d+)\.html$")
_BJ_TZ = timezone(timedelta(hours=8), name="Asia/Shanghai")
_SEARCH_SOURCE_MAP = {
    "haodan": "好单线报",
    "weibo": "微博线报",
    "douban-pinzu": "豆瓣拼组",
    "zdm": "值得买",
    "smzdm": "值得买",
    "zuanzhu": "本站",
    "site": "本站",
}


class XianbaoPublicError(RuntimeError):
    def __init__(self, message: str, *, kind: str = "error", status: int | None = None) -> None:
        super().__init__(message)
        self.kind = kind
        self.status = status


class XianbaoRateLimitError(XianbaoPublicError):
    def __init__(self, retry_after: int = 60, message: str = "") -> None:
        self.retry_after = max(0, int(retry_after or 0))
        if not message:
            message = f"线报酷公开接口限流中，请约 {self.retry_after} 秒后再试。"
        super().__init__(message, kind="rate_limit", status=429)


@dataclass
class _CacheEntry:
    expires_at: float
    value: Any


class SlidingWindowLimiter:
    """Conservative sliding-window limiter with explicit Retry-After cooldown."""

    def __init__(self, limit: int = DEFAULT_RATE_LIMIT, window: float = DEFAULT_RATE_WINDOW, clock: Any = time.monotonic) -> None:
        self.limit = max(1, int(limit))
        self.window = float(window)
        self.clock = clock
        self._hits: collections.deque[float] = collections.deque()
        self._blocked_until: float = 0.0

    def _prune(self, now: float) -> None:
        while self._hits and now - self._hits[0] >= self.window:
            self._hits.popleft()

    def used(self, now: float | None = None) -> int:
        current = float(self.clock() if now is None else now)
        self._prune(current)
        return len(self._hits)

    def retry_after(self, now: float | None = None) -> int:
        current = float(self.clock() if now is None else now)
        if current < self._blocked_until:
            return max(1, int(self._blocked_until - current + 0.999))
        self._prune(current)
        if len(self._hits) >= self.limit and self._hits:
            return max(1, int(self._hits[0] + self.window - current + 0.999))
        return 1

    def block(self, seconds: int, now: float | None = None) -> None:
        current = float(self.clock() if now is None else now)
        self._blocked_until = max(self._blocked_until, current + max(1, int(seconds)))

    def try_acquire(self, *, now: float | None = None) -> tuple[bool, int]:
        current = float(self.clock() if now is None else now)
        if current < self._blocked_until:
            return False, max(1, int(self._blocked_until - current + 0.999))
        self._prune(current)
        if len(self._hits) >= self.limit:
            return False, max(1, int(self._hits[0] + self.window - current + 0.999))
        self._hits.append(current)
        return True, 0


def parse_retry_after(value: Any, *, default: int = 60) -> int:
    text = str(value or "").strip()
    if not text:
        return default
    if text.isdigit():
        return max(1, int(text))
    try:
        dt = parsedate_to_datetime(text)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        seconds = int((dt - datetime.now(timezone.utc)).total_seconds())
        return max(1, seconds)
    except Exception:
        return default


# ---------------------------------------------------------------------------
# Article-ID helpers (strictly xianbao site URLs only; never smzdm IDs)
# ---------------------------------------------------------------------------
def extract_xianbao_article_id(value: Any) -> str | None:
    """Return xianbao site article ID from a public xianbao.fun article URL, else None.

    Explicitly rejects www.smzdm.com/p/<id>/ and every non-xianbao host.
    """
    text = str(value or "").strip()
    if not text or len(text) > 600:
        return None
    if text.startswith("//"):
        text = "https:" + text
    try:
        parts = urlsplit(text)
    except ValueError:
        return None
    if parts.scheme.lower() not in {"http", "https"}:
        return None
    host = (parts.hostname or "").rstrip(".").lower()
    if host not in XIANBAO_HOSTS:
        return None
    path = parts.path or ""
    match = _XB_ARTICLE_PATH_RE.match(path) or _XB_EXTRA_PATH_RE.match(path)
    return match.group(match.lastindex or 1) if match else None


def article_id_from_record(record: Any) -> str | None:
    """Extract confirmed xianbao article ID from a record/row (never from smzdm URLs).

    A stored ``xianbao_post_id`` is accepted only when there is no contradicting
    non-xianbao ``source_url``; if a ``source_url`` exists, the ID must also be
    derivable from that xianbao.fun URL. This prevents any accidental lookup of
    a www.smzdm.com/p/<id>/ numeric ID against the xianbao MCP endpoint.
    """
    if not isinstance(record, dict):
        return None
    raw_url = None
    for key in ("source_url", "url", "link", "post_url"):
        candidate = record.get(key)
        if candidate is not None and str(candidate).strip():
            raw_url = str(candidate).strip()
            break
    stored: str | None = None
    raw = record.get("xianbao_post_id")
    if raw is not None and str(raw).strip().isdigit():
        stored = str(raw).strip()
    if raw_url is not None:
        from_url = extract_xianbao_article_id(raw_url)
        if from_url is None:
            return None
        if stored is not None and stored != from_url:
            return None
        return from_url
    return stored


def parse_hot_choice(args: Any) -> tuple[str, str] | None:
    """Map 热榜 argument to (act, label); unknown arguments return None."""
    if isinstance(args, str):
        raw = args
    elif isinstance(args, (list, tuple)):
        raw = " ".join(str(x) for x in args)
    else:
        raw = ""
    text = re.sub(r"\s+", "", str(raw or "")).strip().lower()
    if text in {"", "1小时", "一小时", "1h", "默认"}:
        return "yixiaoshi", "1小时榜"
    if text in {"今日", "今天", "今日榜"}:
        return "today", "今日榜"
    if text in {"3小时", "三小时", "3h", "3小时榜"}:
        return "sanxiaoshi", "3小时榜"
    return None


def is_invalid_consensus(summary: Any) -> bool:
    """True only for explicit community consensus '已失效'(2) / '已抢完'(3).

    Requires actual votes (total > 0) and not a burst-suspect sample; no data
    (total=0) or unknown result 0/1 is never treated as invalid.
    """
    if not isinstance(summary, dict):
        return False
    try:
        result = int(summary.get("result") or 0)
        burst = int(summary.get("burst") or 0)
        total = int(summary.get("total") or 0)
        if total <= 0:
            total = sum(int(summary.get(k) or 0) for k in ("alive", "dead", "done"))
    except (TypeError, ValueError):
        return False
    return total > 0 and result in (2, 3) and burst != 1


# ---------------------------------------------------------------------------
# Defensive normalization
# ---------------------------------------------------------------------------
def _safe_text(value: Any) -> str:
    if value is None:
        return ""
    if isinstance(value, (dict, list)):
        return ""
    return str(value).strip()


def _safe_float(value: Any) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        f = float(value)
    except (TypeError, ValueError):
        return None
    return f if f == f and f not in (float("inf"), float("-inf")) else None


def _normalize_public_url_field(value: Any, *, max_chars: int) -> str:
    """Upgrade a public URL raw value, drop-over-limit whole, never truncate."""
    if isinstance(value, str):
        upgraded = upgrade_trusted_official_https(value)
        if not isinstance(upgraded, str) or not upgraded:
            return ""
        if not is_trusted_official_article_upgrade(value, upgraded):
            return ""
        # Malformed framing (e.g. surrounding whitespace) must not be washed by trim.
        if upgraded != upgraded.strip():
            return ""
        if any(ord(ch) < 32 or ord(ch) == 127 or ch.isspace() for ch in upgraded):
            return ""
        text = upgraded
    else:
        text = _safe_text(value)
        if not text:
            return ""
    if len(text) > max_chars:
        return ""
    return text


def normalize_rank_items(items: Any) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    if not isinstance(items, list):
        return out
    for raw in items:
        if not isinstance(raw, dict):
            continue
        title = _safe_text(raw.get("title"))
        url = _normalize_public_url_field(raw.get("url"), max_chars=1900)
        if not title and not url:
            continue
        cat = raw.get("category")
        category = _safe_text(cat.get("name")) if isinstance(cat, dict) else _safe_text(cat)
        out.append({
            "id": raw.get("id") if isinstance(raw.get("id"), int) else None,
            "title": title or "（无标题）",
            "url": url,
            "category": category,
            "published_text": _safe_text(raw.get("published_text")),
            "published_at": raw.get("published_at") if isinstance(raw.get("published_at"), (int, float)) else None,
            "price": _safe_float(raw.get("price")),
            "author": _safe_text(raw.get("author")),
        })
    return out


def _search_source_label(item: dict[str, Any]) -> str:
    url = _safe_text(item.get("url"))
    try:
        parts = urlsplit(url)
        segments = [seg for seg in parts.path.split("/") if seg]
        if segments:
            slug = segments[0].lower()
            if slug in _SEARCH_SOURCE_MAP:
                return _SEARCH_SOURCE_MAP[slug]
    except ValueError:
        pass
    category = item.get("category")
    cat_name = _safe_text(category.get("name")) if isinstance(category, dict) else _safe_text(category)
    if cat_name:
        return cat_name.split("-", 1)[0].strip() or "线报酷"
    return "线报酷"


def normalize_search_items(items: Any) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    if not isinstance(items, list):
        return out
    for raw in items:
        if not isinstance(raw, dict):
            continue
        title = _safe_text(raw.get("title"))
        url = _normalize_public_url_field(raw.get("url"), max_chars=1900)
        if not title and not url:
            continue
        cat = raw.get("category")
        category = _safe_text(cat.get("name")) if isinstance(cat, dict) else _safe_text(cat)
        out.append({
            "id": raw.get("id") if isinstance(raw.get("id"), int) else None,
            "title": title or "（无标题）",
            "url": url,
            "category": category,
            "price": _safe_float(raw.get("price")),
            "published_text": _safe_text(raw.get("published_text")),
            "published_at": raw.get("published_at") if isinstance(raw.get("published_at"), (int, float)) else None,
            "author": _safe_text(raw.get("author")),
            "source_label": _search_source_label(raw),
        })
    return out


def _beijing_today(now_ts: float | int | None = None) -> datetime:
    ts = time.time() if now_ts is None else float(now_ts)
    return datetime.fromtimestamp(ts, _BJ_TZ)


def _parse_date(value: Any) -> datetime | None:
    text = _safe_text(value)
    if not text:
        return None
    for fmt in ("%Y-%m-%d", "%Y/%m/%d", "%Y-%m-%d %H:%M:%S"):
        try:
            return datetime.strptime(text[: len("2026-12-28") if fmt == "%Y-%m-%d" else len(text)], fmt).replace(tzinfo=_BJ_TZ)
        except ValueError:
            continue
    match = re.match(r"^(\d{4})-(\d{2})-(\d{2})", text)
    if match:
        try:
            return datetime(int(match.group(1)), int(match.group(2)), int(match.group(3)), tzinfo=_BJ_TZ)
        except ValueError:
            return None
    return None


def normalize_shenghuo_items(items: Any, *, now_ts: float | int | None = None) -> list[dict[str, Any]]:
    """Normalize 生活优惠 items; keeps act_name/h5/start_date/end_date and filters expired/no-h5."""
    out: list[dict[str, Any]] = []
    if not isinstance(items, list):
        return out
    today = _beijing_today(now_ts).date()
    for raw in items:
        if not isinstance(raw, dict):
            continue
        act_name = _safe_text(raw.get("act_name"))
        h5 = _safe_text(raw.get("h5"))
        if not h5.lower().startswith(("http://", "https://")):
            continue
        if not act_name:
            continue
        end_date_raw = _safe_text(raw.get("end_date"))
        end_dt = _parse_date(end_date_raw)
        if end_dt is not None and end_dt.date() < today:
            continue
        out.append({
            "act_id": raw.get("act_id") if isinstance(raw.get("act_id"), int) else None,
            "act_name": act_name,
            "cate_name": _safe_text(raw.get("cate_name")),
            "desc": _safe_text(raw.get("desc")),
            "h5": h5,
            "start_date": _safe_text(raw.get("start_date")),
            "end_date": end_date_raw,
            "img": _safe_text(raw.get("img")),
            "icon": _safe_text(raw.get("icon")),
        })
    return out


def normalize_status_summary(article_id: str, data: Any) -> dict[str, Any]:
    base = {"alive": 0, "dead": 0, "done": 0, "total": 0, "result": 0, "burst": 0, "url": ""}
    if isinstance(data, dict):
        for key in ("alive", "dead", "done", "total", "result", "burst"):
            try:
                base[key] = int(data.get(key) or 0)
            except (TypeError, ValueError):
                base[key] = 0
        base["url"] = _safe_text(data.get("url"))
    base["raw_total"] = base["total"]
    if base["total"] <= 0:
        base["total"] = base["alive"] + base["dead"] + base["done"]
    result = base["result"]
    if base["total"] <= 0:
        # No votes / no community consensus => unknown regardless of result field.
        state = "unknown"
    elif result == 1:
        state = "alive"
    elif result == 2:
        state = "expired"
    elif result == 3:
        state = "soldout"
    else:
        state = "unknown"
    if base["burst"] == 1 and state in {"expired", "soldout"}:
        # Server note: burst=1 forces the conclusion to 0 (unknown).
        state = "unknown"
    base["state"] = state
    base["id"] = str(article_id)
    return base


# ---------------------------------------------------------------------------
# HTML formatting (complete entries, chunked by plain-text length <=3500)
# ---------------------------------------------------------------------------
_TAG_RE = re.compile(r"<[^>]+>")


def _esc(value: Any) -> str:
    return html_lib.escape(str(value if value is not None else ""), quote=True)


def _plain_len(text: str) -> int:
    return len(html_lib.unescape(_TAG_RE.sub("", str(text or ""))))


def _clip(text: Any, limit: int) -> str:
    value = re.sub(r"\s+", " ", str(text or "")).strip()
    if len(value) > limit:
        return value[: max(0, limit - 1)] + "…"
    return value


def _chunk_entries(header: str, entries: list[str], footer: str = "", *, plain_limit: int = 3500) -> list[str]:
    if not entries:
        return [header]
    messages: list[str] = []
    current = header
    effective_limit = plain_limit - (_plain_len(footer) + 2 if footer else 0)
    for entry in entries:
        candidate = current + "\n\n" + entry
        if _plain_len(candidate) > effective_limit and current != header:
            messages.append(current)
            current = entry
        else:
            current = candidate
    messages.append(current)
    if footer:
        messages[-1] = messages[-1] + "\n\n" + footer
    return messages


def _valid_http_url(value: Any) -> str | None:
    text = _safe_text(value)
    if not text or len(text) > 1900 or any(ch.isspace() for ch in text):
        return None
    if not text.lower().startswith(("http://", "https://")):
        return None
    return text


def _title_link(title: str, url: str | None) -> str:
    safe_title = _esc(_clip(title, 120) or "（无标题）")
    if url:
        return f'<a href="{_esc(url)}">{safe_title}</a>'
    return f"<b>{safe_title}</b>"


def format_rank_messages(items: Any, *, act_label: str = "1小时榜") -> list[str]:
    normalized = normalize_rank_items(items)
    header = f"🔥 <b>线报酷热榜（{_esc(act_label)}）</b>"
    if not normalized:
        return [header + "\n\n暂时没有热榜数据。"]
    entries: list[str] = []
    for idx, item in enumerate(normalized, start=1):
        url = _valid_http_url(item.get("url"))
        title_html = _title_link(item.get("title") or "", url)
        meta: list[str] = []
        if item.get("price") is not None:
            meta.append(f"¥{float(item['price']):g}")
        if item.get("category"):
            meta.append(_esc(_clip(item["category"], 28)))
        if item.get("published_text"):
            meta.append(_esc(_clip(item["published_text"], 20)))
        line = f"<b>{idx}.</b> {title_html}"
        if meta:
            line += "\n" + "｜".join(meta)
        entries.append(line)
    return _chunk_entries(header, entries, footer="<i>来源：线报酷公开热榜；仅用户主动查询，不作为推送依据。</i>")


def format_search_messages(items: Any, keyword: str) -> list[str]:
    normalized = normalize_search_items(items)[:10]
    header = f"🔍 <b>搜「{_esc(_clip(keyword, 40))}」</b>"
    if not normalized:
        return [header + "\n\n没有找到相关线报。\n\n<i>" + _esc(SEARCH_NOTE) + "</i>"]
    entries: list[str] = []
    for item in normalized:
        url = _valid_http_url(item.get("url"))
        title_html = _title_link(item.get("title") or "", url)
        meta: list[str] = []
        if item.get("price") is not None:
            meta.append(f"<b>¥{float(item['price']):g}</b>")
        if item.get("published_text"):
            meta.append(_esc(_clip(item["published_text"], 20)))
        if item.get("source_label"):
            meta.append("来源：" + _esc(_clip(item["source_label"], 16)))
        line = title_html + ("\n" + "｜".join(meta) if meta else "")
        entries.append(line)
    footer = f"<i>{_esc(SEARCH_NOTE)}</i>"
    return _chunk_entries(header, entries, footer=footer, plain_limit=3500)


def format_coupon_messages(items: Any, *, now_ts: float | int | None = None) -> list[str]:
    normalized = normalize_shenghuo_items(items, now_ts=now_ts)[:12]
    header = "🎁 <b>红包 · 外卖券（长期活动）</b>"
    if not normalized:
        return [header + "\n\n暂时没有可领取的长期红包/外卖券活动。"]
    entries: list[str] = []
    for item in normalized:
        url = _valid_http_url(item.get("h5"))
        if not url:
            continue
        name = _esc(_clip(item.get("act_name") or "生活优惠", 80))
        line = f'<a href="{_esc(url)}">{name}</a>'
        meta: list[str] = []
        if item.get("cate_name"):
            meta.append(_esc(_clip(item["cate_name"], 20)))
        if item.get("desc") and item.get("desc") != item.get("act_name"):
            meta.append(_esc(_clip(item["desc"], 40)))
        start_date = _safe_text(item.get("start_date"))
        end_date = _safe_text(item.get("end_date"))
        if start_date and end_date:
            meta.append("有效期 " + _esc(_clip(start_date, 10)) + " ~ " + _esc(_clip(end_date, 10)))
        elif end_date:
            meta.append("截止 " + _esc(_clip(end_date, 10)))
        elif start_date:
            meta.append("开始 " + _esc(_clip(start_date, 10)))
        if meta:
            line += "\n" + "｜".join(meta)
        entries.append(line)
    if not entries:
        return [header + "\n\n暂时没有可领取的长期红包/外卖券活动。"]
    return _chunk_entries(header, entries, footer="<i>点击标题直达领取页；活动规则与库存以页面展示为准。</i>")


# ---------------------------------------------------------------------------
# Client
# ---------------------------------------------------------------------------
class XianbaoPublicClient:
    """Conservative direct client for xianbao public REST + public MCP."""

    def __init__(
        self,
        *,
        base_url: str = XIANBAO_BASE,
        transport: httpx.AsyncBaseTransport | None = None,
        timeout: float = DEFAULT_TIMEOUT,
        mcp_timeout: float = MCP_TIMEOUT,
        rate_limit: int = DEFAULT_RATE_LIMIT,
        rate_window: float = DEFAULT_RATE_WINDOW,
        consensus_cache_ttl: float = CONSENSUS_CACHE_TTL,
        clock: Any = time.monotonic,
    ) -> None:
        self._client = httpx.AsyncClient(
            base_url=base_url.rstrip("/"),
            timeout=httpx.Timeout(float(timeout)),
            trust_env=False,  # direct domestic connection; never TG_PROXY
            follow_redirects=False,
            transport=transport,
            headers={"User-Agent": "deal-monitor/1.0", "Accept": "application/json"},
        )
        self._timeout = float(timeout)
        self._mcp_timeout = float(mcp_timeout)
        self._clock = clock
        self._cache_ttl = float(consensus_cache_ttl)
        endpoints = ("rank", "search", "shenghuo", "mcp")
        self._limiters: dict[str, SlidingWindowLimiter] = {
            name: SlidingWindowLimiter(rate_limit, rate_window, clock) for name in endpoints
        }
        # Dedicated article-detail limiter: 10 requests/min (background yields at 80%).
        self._limiters["article"] = SlidingWindowLimiter(10, rate_window, clock)
        self._consensus_cache: dict[str, _CacheEntry] = {}
        self._consensus_tech: dict[str, bool] = {}
        self._rpc_id = 0
        self.requests_made: collections.Counter[str] = collections.Counter()
        # v1.1.7: distinguishes "background request skipped by limiter" from a real empty result.
        self.last_search_skipped: bool = False

    async def aclose(self) -> None:
        try:
            await self._client.aclose()
        except Exception:  # pragma: no cover
            pass

    def _prune_consensus_cache(self, now: float) -> None:
        if not self._consensus_cache:
            return
        expired = [k for k, entry in self._consensus_cache.items() if now >= entry.expires_at]
        for k in expired:
            self._consensus_cache.pop(k, None)
            self._consensus_tech.pop(k, None)
        while len(self._consensus_cache) > 1000:
            oldest = min(self._consensus_cache, key=lambda k: self._consensus_cache[k].expires_at)
            self._consensus_cache.pop(oldest, None)
            self._consensus_tech.pop(oldest, None)

    def _acquire(self, endpoint: str, *, background: bool = False) -> bool:
        limiter = self._limiters[endpoint]
        now = float(self._clock())
        if background:
            # Interactive commands have priority: skip background checks when >=80% used or cooling down.
            if limiter.used(now) >= max(1, int(limiter.limit * 0.8)) or now < limiter._blocked_until:
                return False
        ok, retry_after = limiter.try_acquire(now=now)
        if not ok:
            raise XianbaoRateLimitError(retry_after)
        self.requests_made[endpoint] += 1
        return True

    async def _request_json(
        self,
        method: str,
        path: str,
        *,
        endpoint: str,
        params: dict[str, Any] | None = None,
        json_body: dict[str, Any] | None = None,
        timeout: float | None = None,
        background: bool = False,
        max_bytes: int | None = None,
    ) -> dict[str, Any] | None:
        """Returns decoded JSON dict (or None if background skipped). Raises on HTTP/API errors."""
        acquired = self._acquire(endpoint, background=background)
        if not acquired:
            return None
        limit = self._limiters[endpoint]
        t = float(timeout if timeout is not None else self._timeout)
        try:
            response = await self._client.request(
                method, path, params=params, json=json_body, timeout=httpx.Timeout(t)
            )
        except asyncio.CancelledError:
            raise
        except httpx.TimeoutException as exc:
            raise XianbaoPublicError("线报酷公开接口请求超时，请稍后再试。", kind="timeout") from exc
        except httpx.HTTPError as exc:
            raise XianbaoPublicError("线报酷公开接口网络异常，请稍后再试。", kind="network") from exc
        except Exception as exc:
            raise XianbaoPublicError("线报酷公开接口调用失败，请稍后再试。", kind="error") from exc

        if max_bytes is not None:
            try:
                body_bytes = len(response.content or b"")
            except Exception:
                body_bytes = 0
            if body_bytes > int(max_bytes):
                raise XianbaoPublicError(
                    "线报酷公开接口响应体过大", kind="too_large", status=response.status_code
                )
        if response.status_code == 429:
            retry_after = parse_retry_after(response.headers.get("retry-after"), default=60)
            limit.block(retry_after)
            raise XianbaoRateLimitError(retry_after)

        try:
            payload = response.json()
        except ValueError:
            payload = None

        if response.status_code != 200:
            msg = ""
            if isinstance(payload, dict):
                msg = _safe_text(payload.get("msg") or payload.get("error") or payload.get("message"))
            raise XianbaoPublicError(
                f"线报酷公开接口返回异常（HTTP {response.status_code}）" + (f"：{msg}" if msg else ""),
                kind="http",
                status=response.status_code,
            )
        if not isinstance(payload, dict):
            raise XianbaoPublicError("线报酷公开接口返回格式异常，请稍后再试。", kind="parse", status=response.status_code)
        code = payload.get("code")
        if code not in (None, 0):
            msg = _safe_text(payload.get("msg") or payload.get("error") or "接口返回错误")
            raise XianbaoPublicError(msg, kind="api", status=response.status_code)
        return payload

    # ------------------------------------------------------------------ REST
    async def fetch_rank(
        self, act: str = "yixiaoshi", limit: int = 20, *, background: bool = False
    ) -> list[dict[str, Any]]:
        act_value = str(act or "yixiaoshi").strip() or "yixiaoshi"
        lim = max(1, min(30, int(limit)))
        try:
            payload = await self._request_json(
                "GET", RANK_ENDPOINT, endpoint="rank",
                params={"act": act_value, "limit": lim}, background=background,
            )
        except XianbaoPublicError as exc:
            # Public API actual valid act for "today" is "jintian" (meta), while
            # UX/prompt uses today. One graceful fallback only; never a retry storm.
            if act_value == "today" and exc.kind in {"http", "api"}:
                payload = await self._request_json(
                    "GET", RANK_ENDPOINT, endpoint="rank",
                    params={"act": "jintian", "limit": lim}, background=background,
                )
            else:
                raise
        if payload is None:
            return []
        data = payload.get("data") if isinstance(payload, dict) else None
        items = data.get("items") if isinstance(data, dict) else None
        return normalize_rank_items(items)

    async def fetch_rank_result(
        self, act: str = "yixiaoshi", limit: int = 20, *, background: bool = False
    ) -> dict[str, Any]:
        """Independent per-request rank result (no shared mutable flag).

        status: ok | empty | skipped | rate_limited | malformed | error
        """
        act_value = str(act or "yixiaoshi").strip() or "yixiaoshi"
        lim = max(1, min(30, int(limit)))
        try:
            try:
                payload = await self._request_json(
                    "GET", RANK_ENDPOINT, endpoint="rank",
                    params={"act": act_value, "limit": lim}, background=background,
                )
            except XianbaoPublicError as exc:
                if act_value == "today" and exc.kind in {"http", "api"}:
                    payload = await self._request_json(
                        "GET", RANK_ENDPOINT, endpoint="rank",
                        params={"act": "jintian", "limit": lim}, background=background,
                    )
                else:
                    raise
        except XianbaoRateLimitError as exc:
            return {
                "status": "rate_limited", "ok": False, "items": [],
                "retry_after": int(exc.retry_after), "error_kind": "rate_limit",
            }
        except XianbaoPublicError as exc:
            kind = "malformed" if exc.kind == "parse" else "error"
            return {
                "status": kind, "ok": False, "items": [],
                "error_kind": str(exc.kind or "error"), "status_code": exc.status,
            }
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            return {
                "status": "error", "ok": False, "items": [],
                "error_kind": type(exc).__name__,
            }
        if payload is None:
            return {"status": "skipped", "ok": False, "items": [], "error_kind": "background_skip"}
        data = payload.get("data") if isinstance(payload, dict) else None
        raw_items = data.get("items") if isinstance(data, dict) else None
        if not isinstance(data, dict) or not isinstance(raw_items, list):
            return {"status": "malformed", "ok": False, "items": [], "error_kind": "missing_items"}
        normalized = normalize_rank_items(raw_items)
        if raw_items and not normalized:
            return {"status": "malformed", "ok": False, "items": [], "error_kind": "truncated_items"}
        if not normalized:
            return {"status": "empty", "ok": True, "items": [], "error_kind": ""}
        return {"status": "ok", "ok": True, "items": normalized, "error_kind": ""}

    async def fetch_article(
        self, article_id: Any, *, background: bool = False
    ) -> dict[str, Any] | None:
        """Fetch one xianbao article detail by strict ASCII numeric ID."""
        raw_id = str(article_id or "").strip()
        if not raw_id or not raw_id.isascii() or not raw_id.isdigit():
            raise XianbaoPublicError("文章 ID 非法", kind="input")
        try:
            payload = await self._request_json(
                "GET", ARTICLE_ENDPOINT, endpoint="article",
                params={"id": raw_id}, background=background,
                timeout=self._timeout, max_bytes=512 * 1024,
            )
        except XianbaoRateLimitError:
            raise
        except XianbaoPublicError as exc:
            msg = str(exc)
            if exc.status == 404 or any(tok in msg for tok in ("不存在", "已失效", "已删除", "失效")):
                raise XianbaoPublicError("文章不存在或已失效", kind="not_found", status=exc.status or 404) from exc
            raise
        if payload is None:
            return None
        data = payload.get("data") if isinstance(payload, dict) else None
        article = data.get("article") if isinstance(data, dict) else None
        if not isinstance(article, dict):
            raise XianbaoPublicError("文章响应格式异常", kind="parse")
        resp_id = str(article.get("id") or "").strip()
        if resp_id != raw_id:
            raise XianbaoPublicError("文章 ID 与请求不一致", kind="mismatch")
        def _clamp(value: Any, limit: int = 600) -> str:
            text = _safe_text(value)
            if len(text) > limit:
                return text[: max(0, limit - 1)].rstrip() + "…"
            return text

        cat = article.get("category")
        category = _clamp(cat.get("name") if isinstance(cat, dict) else cat, 60)
        return {
            "id": resp_id,
            "title": _clamp(article.get("title"), 240),
            "url": _normalize_public_url_field(article.get("url"), max_chars=500),
            "published_at": article.get("published_at")
            if isinstance(article.get("published_at"), (int, float)) else None,
            "published_text": _clamp(article.get("published_text"), 60),
            "category": category,
            "price": _safe_float(article.get("price")),
            "summary": _clamp(article.get("excerpt") or article.get("summary"), 600),
            "content": _clamp(article.get("content"), 600),
        }

    async def fetch_search(
        self, keyword: str, limit: int = 10, *, background: bool = False
    ) -> list[dict[str, Any]]:
        kw = str(keyword or "").strip()
        if not kw:
            raise XianbaoPublicError("请提供搜索关键词，例如：搜 咖啡豆", kind="input")
        self.last_search_skipped = False
        payload = await self._request_json(
            "GET", SEARCH_ENDPOINT, endpoint="search",
            params={"q": kw[:60], "limit": max(1, min(10, int(limit)))},
            background=background,
        )
        if payload is None:
            # Background poll skipped due to interactive-priority limiter.
            self.last_search_skipped = True
            return []
        data = payload.get("data") if isinstance(payload, dict) else None
        items = data.get("items") if isinstance(data, dict) else None
        return normalize_search_items(items)[: max(1, min(10, int(limit)))]

    async def search(
        self, keyword: str, limit: int = 10, *, background: bool = False
    ) -> list[dict[str, Any]]:
        """Alias used by custom watch polling / baseline sync."""
        return await self.fetch_search(keyword, limit=limit, background=background)

    async def fetch_shenghuo(self, page_size: int = 12) -> list[dict[str, Any]]:
        safe_size = max(1, min(30, int(page_size)))
        payload = await self._request_json(
            "GET", SHENGHUO_ENDPOINT, endpoint="shenghuo", params={"pageSize": safe_size}
        )
        data = payload.get("data") if isinstance(payload, dict) else None
        items = data.get("items") if isinstance(data, dict) else None
        return normalize_shenghuo_items(items, now_ts=time.time())[:safe_size]

    # ------------------------------------------------------------------ MCP consensus
    async def status_summary(
        self,
        ids: Any,
        *,
        background: bool = False,
        force_refresh: bool = False,
    ) -> dict[str, dict[str, Any]]:
        """Batch query community expiry/sold-out consensus; degrades to unknown on any failure.

        Only numeric xianbao site article IDs are accepted. Never raises. ``force_refresh``
        bypasses the 300s cache for pre-send verification.
        """
        result, _tech = await self._status_summary_core(
            ids, background=background, force_refresh=force_refresh
        )
        return result

    async def status_summary_classified(
        self,
        ids: Any,
        *,
        background: bool = False,
        force_refresh: bool = False,
    ) -> dict[str, dict[str, Any]]:
        """Three-state liveness for steal radar: dead / alive / no_votes_fresh / tech_error."""
        result, tech = await self._status_summary_core(
            ids, background=background, force_refresh=force_refresh
        )
        classified: dict[str, dict[str, Any]] = {}
        for article_id, summary in result.items():
            if tech.get(article_id):
                classified[article_id] = {
                    "state": "tech_error", "summary": summary, "tech_error": True,
                }
                continue
            try:
                total = int(summary.get("total") or 0)
                raw_total = int(summary.get("raw_total", total) or 0)
                result_v = int(summary.get("result") or 0)
                burst = int(summary.get("burst") or 0)
                dead = int(summary.get("dead") or 0)
                alive = int(summary.get("alive") or 0)
            except (TypeError, ValueError):
                classified[article_id] = {
                    "state": "tech_error", "summary": summary, "tech_error": True,
                }
                continue
            is_dead = (
                (total > 0 and result_v in (2, 3) and burst != 1)
                or (dead >= 2 and dead > alive)
            )
            if is_dead:
                state = "dead"
            elif result_v == 1:
                state = "alive"
            elif (total == 0 and raw_total == 0) or result_v == 0:
                state = "no_votes_fresh"
            else:
                state = "tech_error"
            classified[article_id] = {
                "state": state,
                "summary": summary,
                "tech_error": state == "tech_error",
            }
        return classified

    async def _status_summary_core(
        self,
        ids: Any,
        *,
        background: bool = False,
        force_refresh: bool = False,
    ) -> tuple[dict[str, dict[str, Any]], dict[str, bool]]:
        if isinstance(ids, str):
            raw_ids = re.split(r"[,\s，]+", ids)
        elif isinstance(ids, (list, tuple, set)):
            raw_ids = [str(x) for x in ids]
        else:
            raw_ids = []
        clean: list[str] = []
        for raw in raw_ids:
            text = str(raw or "").strip()
            if text.isdigit() and text not in clean:
                clean.append(text)
        result: dict[str, dict[str, Any]] = {}
        tech: dict[str, bool] = {article_id: False for article_id in clean}
        now = float(self._clock())
        self._prune_consensus_cache(now)
        missing: list[str] = []
        for article_id in clean:
            cached = self._consensus_cache.get(article_id)
            if not force_refresh and cached is not None and now < cached.expires_at:
                result[article_id] = cached.value
                tech[article_id] = bool(self._consensus_tech.get(article_id, False))
            else:
                missing.append(article_id)
        if not missing:
            return result, tech
        unknown_all = {
            article_id: normalize_status_summary(article_id, None) for article_id in missing
        }
        for start in range(0, len(missing), 60):
            batch = missing[start : start + 60]
            try:
                self._rpc_id += 1
                body = {
                    "jsonrpc": "2.0",
                    "id": self._rpc_id,
                    "method": "tools/call",
                    "params": {"name": MCP_TOOL_STATUS, "arguments": {"ids": ",".join(batch)}},
                }
                payload = await self._request_json(
                    "POST", MCP_ENDPOINT, endpoint="mcp", json_body=body,
                    timeout=self._mcp_timeout, background=background,
                )
                if payload is None:
                    expires = float(self._clock()) + self._cache_ttl
                    for article_id in batch:
                        result[article_id] = unknown_all[article_id]
                        tech[article_id] = True
                        self._consensus_cache[article_id] = _CacheEntry(
                            expires_at=expires, value=unknown_all[article_id]
                        )
                        self._consensus_tech[article_id] = True
                    continue
                parsed = self._parse_mcp_summaries(payload)
                for article_id in batch:
                    raw_summary = parsed.get(article_id)
                    if isinstance(raw_summary, dict):
                        summary = normalize_status_summary(article_id, raw_summary)
                        tech[article_id] = False
                    else:
                        summary = unknown_all[article_id]
                        tech[article_id] = True
                    result[article_id] = summary
                    expires = float(self._clock()) + self._cache_ttl
                    self._consensus_cache[article_id] = _CacheEntry(expires_at=expires, value=summary)
                    self._consensus_tech[article_id] = tech[article_id]
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.info("线报酷 MCP 共识查询降级为 unknown：%s", type(exc).__name__)
                expires = float(self._clock()) + self._cache_ttl
                for article_id in batch:
                    unknown = unknown_all[article_id]
                    result[article_id] = unknown
                    tech[article_id] = True
                    self._consensus_cache[article_id] = _CacheEntry(expires_at=expires, value=unknown)
                    self._consensus_tech[article_id] = True
        self._prune_consensus_cache(float(self._clock()))
        for article_id in clean:
            result.setdefault(article_id, unknown_all.get(article_id) or normalize_status_summary(article_id, None))
        return result, tech

    @staticmethod
    def _parse_mcp_summaries(payload: dict[str, Any]) -> dict[str, Any]:
        result = payload.get("result") if isinstance(payload, dict) else None
        if not isinstance(result, dict):
            return {}
        if result.get("isError") is True:
            return {}
        summaries: Any = None
        structured = result.get("structuredContent")
        if isinstance(structured, dict) and isinstance(structured.get("summaries"), dict):
            summaries = structured.get("summaries")
        if not isinstance(summaries, dict):
            content = result.get("content")
            if isinstance(content, list):
                for entry in content:
                    if isinstance(entry, dict) and isinstance(entry.get("text"), str):
                        try:
                            parsed = json.loads(entry["text"])
                        except (ValueError, TypeError):
                            continue
                        if isinstance(parsed, dict) and isinstance(parsed.get("summaries"), dict):
                            summaries = parsed["summaries"]
                            break
        return summaries if isinstance(summaries, dict) else {}

    async def check_status(self, ids: Any, *, background: bool = False) -> dict[str, dict[str, Any]]:
        return await self.status_summary(ids, background=background)

    async def invalid_ids(self, ids: Any, *, background: bool = False) -> set[str]:
        """Return subset of xianbao article IDs with explicit expired/sold-out consensus."""
        summaries = await self.status_summary(ids, background=background)
        return {str(article_id) for article_id, summary in summaries.items() if is_invalid_consensus(summary)}
