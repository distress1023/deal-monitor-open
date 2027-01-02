"""v1.1.5 custom watch ("关注") persistence, alerts and background polling.

Two independent hit channels feed one dedup table (``watch_seen``):
  * Channel A: background search poll per watch keyword (300s default, >=60s,
    zero requests when no watches exist, >=1.5s between keywords, shared
    XianbaoPublicClient limiter with interactive priority / 429 backoff).
  * Channel B: webhook direct path for non-target / pre-gate inbound messages
    whose title matches a watch keyword.

Alerts are persisted to the normal ``notify_queue`` as private ``watch_alert``
rows plus independent ``broadcast:watch_alert`` group rows (private row carries
the one-tap cancel button; broadcast rows only keep row-1 URL buttons). They
never touch price_history / purchase_history / card_snapshots / monthly reports.
"""
from __future__ import annotations

import asyncio
import hashlib
import html as html_lib
import json
import logging
import math
import re
import sqlite3
import time
import unicodedata
from contextlib import closing
from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
from typing import Any
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

from app.config import RuleSet
from app.deal_validation import (
    GLOBAL_EXCLUDED_REASON,
    detect_pre_model_price_conflict,
    global_product_exclusion_reason,
)
from app.db import connect, list_dynamic_blocklist
from app.media_fetcher import extract_buy_url_from_text, validate_buy_url
from app.wecom import build_wecom_watch_notification
from app.prefilter import evaluate_blacklist, find_dynamic_block
from app.identity_compat import lookup_identity_variants
from app.url_upgrade import (
    OFFICIAL_UPGRADE_HOSTS,
    is_trusted_official_article_upgrade,
    upgrade_trusted_official_https,
)
from app.xianbao_public import (
    XianbaoPublicError,
    XianbaoRateLimitError,
    extract_xianbao_article_id,
    is_invalid_consensus,
)

logger = logging.getLogger("deal_monitor.watches")

MAX_CUSTOM_WATCHES = 20
WATCH_SEEN_RETENTION_DAYS = 14
WATCH_POLL_INTERVAL_DEFAULT = 300
WATCH_POLL_INTERVAL_MIN = 60
WATCH_MIN_WORD_INTERVAL_SECONDS = 1.5
WATCH_ALERT_KIND = "watch_alert"
WATCH_BROADCAST_KIND = "broadcast:watch_alert"
WECOM_WATCH_KIND = "wecom:watch_alert"
WATCH_ALERT_KINDS = frozenset({WATCH_ALERT_KIND, WATCH_BROADCAST_KIND, WECOM_WATCH_KIND})
WATCH_ALERT_TTL_SECONDS = 7200
WATCH_BASELINE_PENDING = "pending"
WATCH_BASELINE_READY = "ready"
_TRACKING_QUERY_KEYS = frozenset({"spm", "from", "ref"})

_BJ_TZ = timezone(timedelta(hours=8), name="Asia/Shanghai")
_PRICE_CURRENCY_RE = re.compile(
    r"(?:[¥￥]\s*(\d+(?:\.\d+)?))|(?<![\d.])(\d+(?:\.\d+)?)\s*(?:元|块钱)"
)
_EXPLICIT_DEAL_PRICE_RE = re.compile(
    r"(?:实付|到手价?|券后价?|折后价?|预估到手价?|最终价?|活动价?|秒杀价?|抢购价?)"
    r"\s*[：:¥￥]?\s*(\d+(?:\.\d+)?)\s*(?:元|块钱)?"
)
_PROMO_STRIP_RES = (
    re.compile(r"满\s*\d+(?:\.\d+)?\s*(?:元|块钱|块)?\s*(?:减|立减|省)\s*\d+(?:\.\d+)?\s*(?:元|块钱|块)?"),
    re.compile(r"(?:立减|直减|直降|减|省|返利|返现|返|领|送|用|券)\s*[¥￥]?\s*\d+(?:\.\d+)?\s*(?:元|块钱|块)?\s*(?:券|红包|优惠券)?"),
    re.compile(r"[¥￥]?\s*\d+(?:\.\d+)?\s*(?:元|块钱)?\s*(?:券|优惠券|红包|返利|返现)"),
    re.compile(r"\d+(?:\.\d+)?\s*块(?!钱)\s*装?"),
)
_PRICE_SUFFIX_NUM_RE = re.compile(
    r"^(?P<kw>.+?)\s+(?P<price>[¥￥]?\s*\d+(?:\.\d+)?)\s*(?:元|块钱|块)?$"
)
_PRICE_SUFFIX_YUAN_RE = re.compile(
    r"^(?P<kw>.+?)\s*(?P<price>[¥￥]?\s*\d+(?:\.\d+)?)\s*(?:元|块钱|块)$"
)
_NEG_PRICE_SPACE_RE = re.compile(
    r"^(?P<kw>.*?)\s+[-−]\s*[¥￥]?\s*\d+(?:\.\d+)?\s*(?:元|块钱|块)?$"
)
_NEG_PRICE_ATTACHED_RE = re.compile(
    r"^(?P<kw>.+?)[-−]\s*[¥￥]?\s*\d+(?:\.\d+)?\s*(?:元|块钱|块)?$"
)
_NEG_PRICE_ONLY_RE = re.compile(r"^[-−]\s*[¥￥]?\s*\d+(?:\.\d+)?\s*(?:元|块钱|块)?$")
_SOURCE_CN = {
    "xianbao_zdm": "值得买",
    "xianbao_haodan": "好单",
    "xianbao_weibo": "微博",
    "xianbao_site": "本站",
    "xianbao_mmb": "慢慢买",
    "xianbao_unknown": "线报",
    "xianbao": "线报",
}


# ---------------------------------------------------------------------------
# Small helpers
# ---------------------------------------------------------------------------
def _get(item: Any, key: str, default: Any = None) -> Any:
    if isinstance(item, dict):
        return item.get(key, default)
    return getattr(item, key, default)


def _yuan_to_cents(raw: Any) -> int | None:
    if raw is None or isinstance(raw, bool):
        return None
    text = str(raw).strip()
    if not text:
        return None
    text = text.replace("￥", "").replace("¥", "").strip()
    text = re.sub(r"\s*(?:元|块钱|块)\s*$", "", text)
    text = text.replace(",", "")
    try:
        dec = Decimal(text)
    except (InvalidOperation, ValueError):
        return None
    if not dec.is_finite() or dec <= 0:
        return None
    try:
        cents = int((dec * 100).quantize(Decimal("1"), rounding=ROUND_HALF_UP))
    except (InvalidOperation, ValueError, OverflowError):
        return None
    return cents if cents > 0 else None


def normalize_watch_keyword(raw: Any) -> str:
    return re.sub(r"\s+", " ", str(raw or "")).strip()


_WATCH_QUOTE_PAIRS = {'"': '"', "'": "'", "「": "」", "“": "”"}
_TECH_MODEL_PREFIXES = frozenset(
    {
        "iphone", "ipad", "macbook", "airpods", "watch", "galaxy", "pixel", "mate", "pura",
        "nova", "redmi", "mi", "find", "reno", "iqoo", "oneplus", "thinkpad", "surface",
        "switch", "ps", "xbox", "rtx", "gtx", "rx", "ryzen", "eos", "pro", "mini", "ultra",
        "note", "fold", "flip", "series", "gen", "mk", "mark",
    }
)
_PRICE_ONLY_TOKEN_RE = re.compile(r"^[¥￥]?\s*(\d+(?:\.\d+)?)\s*(?:元|块钱|块)?$")
_PRICE_SUFFIX_UNIT_RE = re.compile(r"^(?P<kw>.+?)\s*(?P<price>[¥￥]?\s*\d+(?:\.\d+)?)\s*(?P<unit>元|块钱|块)$")
_PRICE_SUFFIX_SPACE_RE = re.compile(
    r"^(?P<kw>.+?)\s+(?P<price>[¥￥]?\s*\d+(?:\.\d+)?)\s*(?P<unit>元|块钱|块)?$"
)


def parse_watch_args(args: Any) -> tuple[str, int | None, str | None]:
    """Parse ``<keyword> [max_price]`` with ``50`` / ``50元`` / ``¥50`` suffix.

    Supports quoted keywords (``"..."``/``'...'``/``「...」``/``“...”``) and protects
    trailing tech model numbers (``iPhone 16``) from being mistaken for a price cap.
    Returns (keyword, max_price_cents, error_code). Error is one of
    ``empty`` / ``invalid_price`` / ``invalid_keyword`` / ``keyword_too_long`` or None.
    """
    if isinstance(args, (list, tuple)):
        text = " ".join(str(a) for a in args)
    else:
        text = str(args or "")
    text = normalize_watch_keyword(text)
    if not text:
        return "", None, "empty"
    keyword = text
    max_price_cents: int | None = None
    if text[0] in _WATCH_QUOTE_PAIRS:
        close = _WATCH_QUOTE_PAIRS[text[0]]
        end = text.find(close, 1)
        if end <= 1:
            return "", None, "empty"
        quoted_kw = normalize_watch_keyword(text[1:end])
        rest = normalize_watch_keyword(text[end + 1:])
        if not quoted_kw:
            return "", None, "empty"
        keyword = quoted_kw
        if rest:
            m = _PRICE_ONLY_TOKEN_RE.match(rest)
            if not m:
                return keyword, None, "invalid_price"
            cents = _yuan_to_cents(m.group(1))
            if cents is None:
                return keyword, None, "invalid_price"
            max_price_cents = cents
    else:
        if _NEG_PRICE_ONLY_RE.match(text):
            return "", None, "invalid_price"
        neg = _NEG_PRICE_SPACE_RE.match(text) or _NEG_PRICE_ATTACHED_RE.match(text)
        if neg:
            kw = normalize_watch_keyword(neg.group("kw"))
            if not kw:
                return "", None, "invalid_price"
            return kw, None, "invalid_price"
        m_unit = _PRICE_SUFFIX_UNIT_RE.match(text)
        m_space = _PRICE_SUFFIX_SPACE_RE.match(text)
        m = m_unit or m_space
        if m:
            price_token = str(m.group("price") or "").strip()
            unit = m.groupdict().get("unit")
            has_currency = price_token.startswith(("¥", "￥"))
            prev_tokens = normalize_watch_keyword(m.group("kw")).split()
            prev = prev_tokens[-1].strip("，,。.、；;：:！!？?()（）[]【】").casefold() if prev_tokens else ""
            tech_model_guard = (
                m_space is not None
                and m_unit is None
                and not unit
                and not has_currency
                and price_token.isdigit()
                and prev in _TECH_MODEL_PREFIXES
            )
            if not tech_model_guard:
                keyword = normalize_watch_keyword(m.group("kw"))
                cents = _yuan_to_cents(price_token)
                if cents is None:
                    return keyword, None, "invalid_price"
                max_price_cents = cents
    if not keyword:
        return "", None, "empty"
    if not any(ch.isalnum() for ch in keyword):
        return keyword, max_price_cents, "invalid_keyword"
    if len(keyword) > 64:
        return keyword, max_price_cents, "keyword_too_long"
    return keyword, max_price_cents, None


def _structured_watch_price_cents(item: Any) -> int | None:
    for key in ("price", "price_raw"):
        raw = _get(item, key)
        if raw is None or raw == "":
            continue
        if isinstance(raw, (int, float)) and not isinstance(raw, bool):
            try:
                value = float(raw)
            except (TypeError, ValueError):
                continue
            if math.isfinite(value) and value > 0:
                cents = int((Decimal(str(value)) * 100).quantize(Decimal("1"), rounding=ROUND_HALF_UP))
                if cents > 0:
                    return cents
            continue
        cents = _yuan_to_cents(raw)
        if cents is not None:
            return cents
    return None


def _extract_title_price_info(text: Any) -> tuple[int | None, bool]:
    """Return (price_cents, conflicting) from a title, ignoring coupon/discount/count noise."""
    raw = str(text or "")
    if not raw.strip():
        return None, False
    cleaned = raw
    for rx in _PROMO_STRIP_RES:
        cleaned = rx.sub(" ", cleaned)
    explicit: list[int] = []
    for match in _EXPLICIT_DEAL_PRICE_RE.finditer(cleaned):
        cents = _yuan_to_cents(match.group(1))
        if cents is not None:
            explicit.append(cents)
    candidates = explicit
    if not candidates:
        for match in _PRICE_CURRENCY_RE.finditer(cleaned):
            raw_num = match.group(1) or match.group(2)
            cents = _yuan_to_cents(raw_num)
            if cents is not None:
                candidates.append(cents)
    if not candidates:
        return None, False
    unique = sorted(set(candidates))
    return unique[0], len(unique) > 1


def _extract_watch_price_info(item: Any, *, title: str | None = None) -> tuple[int | None, bool]:
    structured = _structured_watch_price_cents(item)
    if structured is not None:
        return structured, False
    text = str(title if title is not None else (_get(item, "title") or _get(item, "raw_title") or ""))
    return _extract_title_price_info(text)


def extract_watch_price_cents(item: Any, *, title: str | None = None) -> int | None:
    """Extract a trusted price (yuan -> cents): structured field first, then explicit deal title price."""
    cents, _conflict = _extract_watch_price_info(item, title=title)
    return cents


def watch_item_price_ok(item: Any, max_price_cents: int | None) -> tuple[bool, int | None]:
    price_cents, conflict = _extract_watch_price_info(item)
    if max_price_cents is None:
        return True, price_cents
    try:
        limit = int(max_price_cents)
    except (TypeError, ValueError):
        return True, price_cents
    if limit <= 0:
        return True, price_cents
    if conflict:
        # Conflicting title prices with a configured cap must never be allowed through.
        return False, price_cents
    if price_cents is None:
        # A configured cap must never let an unpriced item through.
        return False, None
    return price_cents <= limit, price_cents


def _smzdm_article_id(url: str) -> str | None:
    try:
        parts = urlsplit(str(url or "").strip())
    except ValueError:
        return None
    host = (parts.hostname or "").lower()
    if host != "smzdm.com" and not host.endswith(".smzdm.com"):
        return None
    match = re.match(r"^/p/(\d+)(?:/|$)", parts.path or "")
    if not match:
        return None
    return match.group(1)


def normalize_watch_url(url: Any) -> str | None:
    """Canonicalize a generic URL: strip known tracking params, keep SKU/activity params."""
    text = str(url or "").strip()
    if not text:
        return None
    try:
        parts = urlsplit(text)
    except ValueError:
        return None
    scheme = (parts.scheme or "").lower()
    host = (parts.hostname or "").lower()
    if scheme not in {"http", "https"} or not host:
        return None
    port = parts.port
    netloc = host
    if port and not ((scheme == "http" and port == 80) or (scheme == "https" and port == 443)):
        netloc = f"{host}:{port}"
    path = parts.path or "/"
    if len(path) > 1:
        path = path.rstrip("/")
    kept: list[tuple[str, str]] = []
    for key, value in parse_qsl(parts.query, keep_blank_values=True):
        low = key.lower()
        if low in _TRACKING_QUERY_KEYS or low.startswith("utm_") or low.startswith("share_"):
            continue
        kept.append((key, value))
    kept.sort(key=lambda kv: (kv[0], kv[1]))
    query = urlencode(kept)
    return urlunsplit((scheme, netloc, path, query, ""))


def watch_item_identity(item: Any) -> str:
    """Stable post identity: URL first (xianbao/smzdm/clean URL), then raw post ID/title."""
    url = str(_get(item, "url") or _get(item, "source_url") or "").strip()
    if url:
        article_id = extract_xianbao_article_id(url)
        if article_id:
            return f"xianbao:{article_id}"
        smzdm_id = _smzdm_article_id(url)
        if smzdm_id:
            return f"smzdm:{smzdm_id}"
        cleaned = normalize_watch_url(url)
        basis = cleaned if cleaned else url
        return "url:" + hashlib.sha256(basis.encode("utf-8")).hexdigest()[:24]
    raw_id = _get(item, "id")
    if raw_id is None:
        raw_id = _get(item, "post_id")
    if raw_id not in (None, "", 0, "0") and not isinstance(raw_id, bool):
        return str(raw_id)
    title = normalize_watch_keyword(_get(item, "title") or _get(item, "raw_title") or "")
    if title:
        return hashlib.sha256(title.casefold().encode("utf-8")).hexdigest()[:16]
    return ""


def watch_source_article_id(item: Any) -> str | None:
    """Only a trusted xianbao site article ID (never a smzdm or generic numeric ID)."""
    url = str(_get(item, "url") or _get(item, "source_url") or "").strip()
    if not url:
        return None
    return extract_xianbao_article_id(url)


def watch_item_source(item: Any) -> str:
    raw = str(_get(item, "source") or _get(item, "source_label") or "").strip()
    if raw:
        return raw
    url = str(_get(item, "url") or _get(item, "source_url") or "").lower()
    if "smzdm.com" in url:
        return "xianbao_zdm"
    if "xianbao.fun" in url:
        return "xianbao_site"
    return ""


def build_watch_seen_key(watch_id: int, identity: str) -> str:
    return f"watch:{int(watch_id)}:{identity}"


def _watch_seen_keys(watch_id: int, identity: str) -> list[str]:
    return [
        build_watch_seen_key(watch_id, variant)
        for variant in lookup_identity_variants(identity)
    ]


def _find_watch_seen_row_conn(
    cx: sqlite3.Connection, watch_id: int, identity: str
) -> sqlite3.Row | None:
    keys = _watch_seen_keys(watch_id, identity)
    if not keys:
        return None
    placeholders = ",".join("?" for _ in keys)
    rows = cx.execute(
        f"SELECT * FROM watch_seen WHERE seen_key IN ({placeholders})",
        tuple(keys),
    ).fetchall()
    if not rows:
        return None
    order = {key: idx for idx, key in enumerate(keys)}
    return min(rows, key=lambda r: order.get(str(r["seen_key"]), 10_000))


def _watch_norm_text(value: Any) -> str:
    text = unicodedata.normalize("NFKC", str(value or "")).casefold()
    return re.sub(r"\s+", " ", text).strip()


def watch_keyword_matches(keyword: Any, title: Any, *, rules: Any = None) -> bool:
    """Match a watch keyword against a title (casefold/NFKC, multi-word, brand-alias group)."""
    kw = _watch_norm_text(keyword)
    title_norm = _watch_norm_text(title)
    if not kw or not title_norm:
        return False
    if kw in title_norm:
        return True
    tokens = [tok for tok in kw.split(" ") if tok]
    if len(tokens) > 1 and all(tok in title_norm for tok in tokens):
        return True
    aliases = getattr(rules, "brand_aliases", None) if rules is not None else None
    if isinstance(aliases, dict):
        compact_kw = kw.replace(" ", "")
        for _canonical, group in aliases.items():
            if not isinstance(group, (list, tuple)):
                continue
            norms = [_watch_norm_text(alias) for alias in group if str(alias or "").strip()]
            if not norms:
                continue
            related = any(
                alias == kw or alias.replace(" ", "") == compact_kw or alias in kw or kw in alias
                for alias in norms
            )
            if related and any(alias in title_norm for alias in norms):
                return True
    return False


def matching_watches(db_path: str, title: Any) -> list[dict[str, Any]]:
    return [w for w in list_watches(db_path) if watch_keyword_matches(w.get("keyword"), title)]


# ---------------------------------------------------------------------------
# CRUD
# ---------------------------------------------------------------------------
def list_watches(db_path: str) -> list[dict[str, Any]]:
    with closing(connect(db_path)) as conn:
        rows = conn.execute(
            """
            SELECT id, keyword, max_price_cents, hit_count, created_at, updated_at,
                   version, baseline_status, last_polled_at
            FROM custom_watches ORDER BY id ASC
            """
        ).fetchall()
    return [dict(r) for r in rows]


def get_watch(db_path: str, watch_id: int) -> dict[str, Any] | None:
    try:
        wid = int(watch_id)
    except (TypeError, ValueError):
        return None
    with closing(connect(db_path)) as conn:
        row = conn.execute(
            """
            SELECT id, keyword, max_price_cents, hit_count, created_at, updated_at,
                   version, baseline_status, last_polled_at
            FROM custom_watches WHERE id = ?
            """,
            (wid,),
        ).fetchone()
    return dict(row) if row is not None else None


def find_watch_by_keyword(db_path: str, keyword: Any) -> dict[str, Any] | None:
    kw = normalize_watch_keyword(keyword)
    if not kw:
        return None
    with closing(connect(db_path)) as conn:
        row = conn.execute(
            """
            SELECT id, keyword, max_price_cents, hit_count, created_at, updated_at,
                   version, baseline_status, last_polled_at
            FROM custom_watches WHERE lower(keyword) = lower(?) ORDER BY id ASC LIMIT 1
            """,
            (kw,),
        ).fetchone()
    return dict(row) if row is not None else None


_WATCH_SELECT = (
    "id, keyword, max_price_cents, hit_count, created_at, updated_at, "
    "version, baseline_status, last_polled_at"
)


def add_watch(
    db_path: str,
    keyword: Any,
    max_price_cents: int | None = None,
    now: int | None = None,
    *,
    baseline_status: str = WATCH_BASELINE_READY,
) -> dict[str, Any]:
    """Create a watch or update an existing keyword's max price (cap 20 total)."""
    kw = normalize_watch_keyword(keyword)
    if not kw or len(kw) > 64:
        return {"status": "invalid", "watch": None, "count": len(list_watches(db_path))}
    timestamp = int(time.time() if now is None else now)
    limit = int(max_price_cents) if max_price_cents is not None else None
    if limit is not None and limit <= 0:
        limit = None
    status_value = (
        WATCH_BASELINE_PENDING if str(baseline_status or "").strip() == WATCH_BASELINE_PENDING
        else WATCH_BASELINE_READY
    )
    with closing(connect(db_path)) as conn:
        try:
            conn.execute("BEGIN IMMEDIATE")
            existing = conn.execute(
                f"SELECT {_WATCH_SELECT} FROM custom_watches WHERE lower(keyword) = lower(?) LIMIT 1",
                (kw,),
            ).fetchone()
            if existing is not None:
                # Updating an existing keyword only changes the cap/version; baseline_status
                # is preserved so a pending/settled baseline is never reset by an edit.
                conn.execute(
                    "UPDATE custom_watches SET max_price_cents = ?, updated_at = ?, "
                    "version = COALESCE(version, 1) + 1 WHERE id = ?",
                    (limit, timestamp, int(existing["id"])),
                )
                row = conn.execute(
                    f"SELECT {_WATCH_SELECT} FROM custom_watches WHERE id = ?",
                    (int(existing["id"]),),
                ).fetchone()
                conn.execute("COMMIT")
                return {"status": "updated", "watch": dict(row), "count": None}
            count = int(conn.execute("SELECT COUNT(*) AS c FROM custom_watches").fetchone()["c"] or 0)
            if count >= MAX_CUSTOM_WATCHES:
                conn.execute("ROLLBACK")
                return {"status": "limit", "watch": None, "count": count}
            cur = conn.execute(
                """
                INSERT INTO custom_watches (
                    keyword, max_price_cents, hit_count, created_at, updated_at,
                    version, baseline_status, last_polled_at
                ) VALUES (?, ?, 0, ?, ?, 1, ?, NULL)
                """,
                (kw, limit, timestamp, timestamp, status_value),
            )
            row = conn.execute(
                f"SELECT {_WATCH_SELECT} FROM custom_watches WHERE id = ?",
                (int(cur.lastrowid),),
            ).fetchone()
            conn.execute("COMMIT")
            return {"status": "created", "watch": dict(row), "count": count + 1}
        except Exception:
            try:
                conn.execute("ROLLBACK")
            except Exception:
                pass
            raise


def delete_watch(
    db_path: str,
    *,
    watch_id: int | None = None,
    keyword: str | None = None,
) -> dict[str, Any] | None:
    """Delete a watch + seen rows + cancel its unsent private/group alert rows (one txn)."""
    target: dict[str, Any] | None = None
    if watch_id is not None:
        target = get_watch(db_path, watch_id)
    elif keyword is not None:
        target = find_watch_by_keyword(db_path, keyword)
    if target is None:
        return None
    with closing(connect(db_path)) as conn:
        try:
            conn.execute("BEGIN IMMEDIATE")
            wid = int(target["id"])
            conn.execute("DELETE FROM watch_seen WHERE watch_id = ?", (wid,))
            cur = conn.execute("DELETE FROM custom_watches WHERE id = ?", (wid,))
            rows = conn.execute(
                """
                SELECT id FROM notify_queue
                WHERE watch_id = ? AND kind IN ('watch_alert', 'broadcast:watch_alert', 'wecom:watch_alert')
                  AND status IN ('pending', 'sending')
                """,
                (wid,),
            ).fetchall()
            for row in rows:
                qid = int(row["id"])
                conn.execute(
                    """
                    UPDATE notify_queue
                    SET status = 'cancelled', claimed_at = NULL, next_retry_at = NULL,
                        last_error = 'watch_removed'
                    WHERE id = ? AND status IN ('pending', 'sending')
                    """,
                    (qid,),
                )
                conn.execute("DELETE FROM alert_pending WHERE queue_id = ?", (qid,))
            conn.execute("COMMIT")
        except Exception:
            try:
                conn.execute("ROLLBACK")
            except Exception:
                pass
            raise
    return target if cur.rowcount else None


def resolve_watch_for_unwatch(db_path: str, raw: Any) -> dict[str, Any] | None:
    text = normalize_watch_keyword(raw)
    if not text:
        return None
    watches = list_watches(db_path)
    if text.isdigit():
        index = int(text)
        if 1 <= index <= len(watches):
            return watches[index - 1]
    return find_watch_by_keyword(db_path, text)


def get_watch_seen(
    db_path: str, watch_id: int, identity: str, *, conn: sqlite3.Connection | None = None
) -> dict[str, Any] | None:
    identity = str(identity or "").strip()
    if not identity:
        return None
    if conn is not None:
        row = _find_watch_seen_row_conn(conn, watch_id, identity)
        return dict(row) if row is not None else None
    with closing(connect(db_path)) as cx:
        row = _find_watch_seen_row_conn(cx, watch_id, identity)
    return dict(row) if row is not None else None


def is_watch_seen(db_path: str, watch_id: int, identity: str, *, conn: sqlite3.Connection | None = None) -> bool:
    return get_watch_seen(db_path, watch_id, identity, conn=conn) is not None


def refresh_watch_seen_last_seen(
    db_path: str, watch_id: int, identity: str, now: int, *, conn: sqlite3.Connection | None = None
) -> None:
    keys = _watch_seen_keys(watch_id, str(identity or "").strip())
    if not keys:
        return
    placeholders = ",".join("?" for _ in keys)
    sql = f"UPDATE watch_seen SET last_seen_at = ? WHERE seen_key IN ({placeholders})"
    params = (int(now), *keys)
    if conn is not None:
        conn.execute(sql, params)
        return
    with closing(connect(db_path)) as cx:
        cx.execute(sql, params)


def _mark_watch_seen_notified_conn(
    cx: sqlite3.Connection, watch_id: int, identity: str, now: int
) -> None:
    keys = _watch_seen_keys(watch_id, identity)
    if not keys:
        return
    placeholders = ",".join("?" for _ in keys)
    cx.execute(
        f"UPDATE watch_seen SET notified_at = COALESCE(notified_at, ?), last_seen_at = ? "
        f"WHERE seen_key IN ({placeholders})",
        (int(now), int(now), *keys),
    )


def claim_watch_seen(
    db_path: str,
    watch_id: int,
    identity: str,
    now: int,
    *,
    conn: sqlite3.Connection | None = None,
) -> bool:
    """Atomically claim one (watch, item) pair (closed: notified_at=now, last_seen_at=NULL)."""
    identity = str(identity or "").strip()
    if not identity:
        return False
    key = build_watch_seen_key(watch_id, identity)
    sql = (
        "INSERT OR IGNORE INTO watch_seen "
        "(seen_key, watch_id, first_seen_at, last_seen_at, last_price_cents, notified_at) "
        "VALUES (?, ?, ?, NULL, NULL, ?)"
    )
    params = (key, int(watch_id), int(now), int(now))

    def _run(cx: sqlite3.Connection) -> bool:
        if _find_watch_seen_row_conn(cx, watch_id, identity) is not None:
            return False
        cur = cx.execute(sql, params)
        return bool(cur.rowcount)

    if conn is not None:
        return _run(conn)
    with closing(connect(db_path)) as cx:
        try:
            cx.execute("BEGIN IMMEDIATE")
            claimed = _run(cx)
            cx.execute("COMMIT")
            return claimed
        except Exception:
            try:
                cx.execute("ROLLBACK")
            except Exception:
                pass
            raise


def record_watch_over_price(
    db_path: str,
    watch_id: int,
    identity: str,
    price_cents: int | None,
    now: int,
    *,
    conn: sqlite3.Connection | None = None,
) -> bool:
    """Record an over-cap sighting as unresolved (notified_at NULL) for one-time cross-limit alert."""
    identity = str(identity or "").strip()
    if not identity:
        return False
    key = build_watch_seen_key(watch_id, identity)
    price_value = int(price_cents) if price_cents is not None else None

    def _run(cx: sqlite3.Connection) -> bool:
        existing = _find_watch_seen_row_conn(cx, watch_id, identity)
        if existing is not None:
            cx.execute(
                "UPDATE watch_seen SET last_seen_at = ?, last_price_cents = COALESCE(?, last_price_cents) "
                "WHERE seen_key = ? AND notified_at IS NULL",
                (int(now), price_value, existing["seen_key"]),
            )
            return False
        cur = cx.execute(
            "INSERT OR IGNORE INTO watch_seen "
            "(seen_key, watch_id, first_seen_at, last_seen_at, last_price_cents, notified_at) "
            "VALUES (?, ?, ?, NULL, ?, NULL)",
            (key, int(watch_id), int(now), price_value),
        )
        return bool(cur.rowcount)

    if conn is not None:
        return _run(conn)
    with closing(connect(db_path)) as cx:
        try:
            cx.execute("BEGIN IMMEDIATE")
            inserted = _run(cx)
            cx.execute("COMMIT")
            return inserted
        except Exception:
            try:
                cx.execute("ROLLBACK")
            except Exception:
                pass
            raise


def _seed_watch_seen_conn(
    conn: sqlite3.Connection, watch_id: int, items: list[dict[str, Any]] | None, now: int
) -> int:
    inserted = 0
    for item in items or []:
        if not isinstance(item, dict):
            continue
        identity = watch_item_identity(item)
        if not identity:
            continue
        key = build_watch_seen_key(watch_id, identity)
        # Baseline items are closed (notified_at=now) and have last_seen_at NULL.
        cur = conn.execute(
            "INSERT OR IGNORE INTO watch_seen "
            "(seen_key, watch_id, first_seen_at, last_seen_at, last_price_cents, notified_at) "
            "VALUES (?, ?, ?, NULL, NULL, ?)",
            (key, int(watch_id), int(now), int(now)),
        )
        if cur.rowcount:
            inserted += 1
    return inserted


def seed_watch_seen(
    db_path: str, watch_id: int, items: list[dict[str, Any]] | None, now: int
) -> int:
    """Silently record existing search results as seen (baseline; no alerts)."""
    with closing(connect(db_path)) as conn:
        try:
            conn.execute("BEGIN IMMEDIATE")
            inserted = _seed_watch_seen_conn(conn, watch_id, items, now)
            conn.execute("COMMIT")
        except Exception:
            try:
                conn.execute("ROLLBACK")
            except Exception:
                pass
            raise
    return inserted


def complete_watch_baseline(
    db_path: str,
    watch_id: int,
    items: list[dict[str, Any]] | None,
    now: int,
    *,
    conn: sqlite3.Connection | None = None,
) -> dict[str, Any]:
    """One short transaction: seed baseline items and atomically flip pending -> ready."""
    wid = int(watch_id)
    timestamp = int(now)

    def _run(cx: sqlite3.Connection) -> dict[str, Any]:
        row = cx.execute(
            "SELECT id, baseline_status FROM custom_watches WHERE id = ?", (wid,)
        ).fetchone()
        # baseline seeding keeps standard identities; legacy lookups cover old rows
        if row is None:
            return {"status": "missing", "seeded": 0}
        if str(row["baseline_status"] or WATCH_BASELINE_READY) != WATCH_BASELINE_PENDING:
            return {"status": "not_pending", "seeded": 0, "seeded_rows": 0}
        inserted = _seed_watch_seen_conn(cx, wid, items, timestamp)
        cx.execute(
            "UPDATE custom_watches SET baseline_status = ?, last_polled_at = ? WHERE id = ?",
            (WATCH_BASELINE_READY, timestamp, wid),
        )
        return {"status": "ready", "seeded": inserted, "seeded_rows": inserted}

    if conn is not None:
        return _run(conn)
    with closing(connect(db_path)) as cx:
        try:
            cx.execute("BEGIN IMMEDIATE")
            result = _run(cx)
            cx.execute("COMMIT")
        except Exception:
            try:
                cx.execute("ROLLBACK")
            except Exception:
                pass
            raise
    return result


def mark_watch_polled(db_path: str, watch_id: int, now: int) -> None:
    with closing(connect(db_path)) as conn:
        conn.execute(
            "UPDATE custom_watches SET last_polled_at = ? WHERE id = ?",
            (int(now), int(watch_id)),
        )


# ---------------------------------------------------------------------------
# Alert card rendering / enqueue
# ---------------------------------------------------------------------------
def _valid_http_url(raw: Any) -> str | None:
    if isinstance(raw, str):
        original = raw
        if not original or original != original.strip():
            return None
        upgraded = upgrade_trusted_official_https(original)
        if not isinstance(upgraded, str) or not upgraded:
            return None
        if not is_trusted_official_article_upgrade(original, upgraded):
            return None
        text = upgraded
    else:
        text = str(raw or "").strip()
        if not text:
            return None
    if len(text) > 1900 or any(ch.isspace() or ord(ch) < 32 for ch in text):
        return None
    if not text.lower().startswith(("http://", "https://")):
        return None
    try:
        from urllib.parse import urlsplit
        parts = urlsplit(text)
    except ValueError:
        return None
    if parts.scheme.lower() not in ("http", "https") or not parts.hostname:
        return None
    if parts.username or parts.password:
        return None
    if parts.scheme.lower() == "http":
        host_norm = str(parts.hostname or "").rstrip(".").lower()
        # A failed upgrade for an official HTTP link must not be accepted as a
        # generic HTTP URL via another cleaning path.
        if host_norm in OFFICIAL_UPGRADE_HOSTS:
            return None
    return text


def extract_watch_urls(item: Any) -> tuple[str | None, str | None]:
    """Return (source_url, buy_url) using static validation only (no network)."""
    source_url = _valid_http_url(_get(item, "url") or _get(item, "source_url"))
    buy_raw = _get(item, "buy_url")
    buy_url = validate_buy_url(buy_raw) if buy_raw else None
    if not buy_url:
        for key in ("summary", "content", "title"):
            text = str(_get(item, key) or "")
            if not text:
                continue
            found = extract_buy_url_from_text(text)
            if found:
                buy_url = validate_buy_url(found)
                if buy_url:
                    break
    if not buy_url and source_url:
        buy_url = validate_buy_url(source_url)
    return source_url, buy_url


def build_watch_alert_markup(
    watch_id: int | None,
    item: Any,
    *,
    broadcast: bool = False,
) -> dict[str, Any] | None:
    source_url, buy_url = extract_watch_urls(item)
    rows: list[list[dict[str, Any]]] = []
    if buy_url:
        row1: list[dict[str, Any]] = [
            {"text": "直达购买 ↗", "url": buy_url, "style": "primary"}
        ]
        if source_url:
            row1.append({"text": "看原文 ↗", "url": source_url})
        rows.append(row1)
    elif source_url:
        rows.append([{"text": "去原文看看 ↗", "url": source_url, "style": "primary"}])
    if not broadcast and watch_id is not None:
        try:
            wid = int(watch_id)
        except (TypeError, ValueError):
            wid = 0
        if wid > 0:
            rows.append([
                {"text": "🔕 取消关注", "callback_data": f"uw:{wid}"}
            ])
    return {"inline_keyboard": rows} if rows else None


def _watch_time_text(item: Any, now: int | None) -> str:
    text = str(_get(item, "published_text") or "").strip()
    if text:
        return text
    published_at = _get(item, "published_at")
    ts: float | None = None
    if isinstance(published_at, (int, float)) and not isinstance(published_at, bool) and published_at > 0:
        ts = float(published_at)
    elif now is not None:
        ts = float(now)
    if ts is None:
        ts = time.time()
    return datetime.fromtimestamp(ts, _BJ_TZ).strftime("%Y-%m-%d %H:%M")


def _watch_source_text(item: Any) -> str:
    raw = str(
        _get(item, "source_label")
        or _get(item, "source")
        or ""
    ).strip()
    if not raw:
        return "线报"
    return _SOURCE_CN.get(raw, raw)


def build_watch_alert_html(watch: dict[str, Any], item: Any, *, now: int | None = None) -> str:
    keyword = html_lib.escape(normalize_watch_keyword(watch.get("keyword")) or "关注")
    title_raw = str(_get(item, "title") or _get(item, "raw_title") or "（无标题）").strip()
    title = html_lib.escape(title_raw[:160] + ("…" if len(title_raw) > 160 else ""))
    lines = [
        f"🔔 <b>关注提醒｜{keyword}</b>",
        "",
        f"📌 {title}",
    ]
    price_cents = extract_watch_price_cents(item, title=title_raw)
    if price_cents is not None:
        lines.append(f"💰 价格：¥{price_cents / 100:.2f}")
    source = html_lib.escape(_watch_source_text(item))
    time_text = html_lib.escape(_watch_time_text(item, now))
    lines.append(f"▸ 来源/时间：{source}｜{time_text}")
    max_cents = watch.get("max_price_cents")
    if max_cents is not None:
        try:
            max_value = int(max_cents)
        except (TypeError, ValueError):
            max_value = 0
        if max_value > 0:
            lines.append(f"🎯 上限价：¥{max_value / 100:.2f}（仅在不高于上限时提醒）")
    return "\n".join(lines)


def build_watch_broadcast_html(item: Any, *, now: int | None = None) -> str:
    """Independent public group text: never includes keyword/limit/private comparison/cancel."""
    title_raw = str(_get(item, "title") or _get(item, "raw_title") or "（无标题）").strip()
    title = html_lib.escape(title_raw[:160] + ("…" if len(title_raw) > 160 else ""))
    lines = ["🛒 <b>好价线报</b>", "", f"📌 {title}"]
    price_cents = extract_watch_price_cents(item, title=title_raw)
    if price_cents is not None:
        lines.append(f"💰 价格：¥{price_cents / 100:.2f}")
    source = html_lib.escape(_watch_source_text(item))
    time_text = html_lib.escape(_watch_time_text(item, now))
    lines.append(f"▸ 来源/时间：{source}｜{time_text}")
    link = _valid_http_url(_get(item, "url") or _get(item, "source_url"))
    if link:
        lines.append(f"🔗 {html_lib.escape(link)}")
    return "\n".join(lines)


def _watch_recipients(owner_chat_id: int | None, broadcast_chat_ids: Any) -> tuple[int | None, list[int]]:
    private_chat: int | None = None
    if owner_chat_id is not None:
        try:
            candidate = int(owner_chat_id)
        except (TypeError, ValueError):
            candidate = 0
        if candidate:
            private_chat = candidate
    target_groups: list[int] = []
    try:
        raw_groups = list(broadcast_chat_ids or ())
    except TypeError:
        raw_groups = []
    for raw in raw_groups:
        try:
            chat_id = int(raw)
        except (TypeError, ValueError):
            continue
        if not chat_id or chat_id == private_chat or chat_id in target_groups:
            continue
        target_groups.append(chat_id)
    return private_chat, target_groups


def _enqueue_watch_alert_conn(
    conn: sqlite3.Connection,
    watch: dict[str, Any],
    item: Any,
    *,
    owner_chat_id: int | None,
    broadcast_chat_ids: Any,
    timestamp: int,
    event_id: int | None,
    seen_identity: str | None,
    wecom_context: dict[str, Any] | None = None,
    watch_broadcast_enabled: bool = False,
    rules: Any = None,
) -> dict[str, Any]:
    try:
        watch_id = int(watch.get("id"))
    except (TypeError, ValueError):
        return {
            "enqueued": 0, "private_queue_id": None, "broadcast_queue_ids": [],
            "wecom_queue_id": None,
        }
    private_chat, target_groups = _watch_recipients(owner_chat_id, broadcast_chat_ids)
    fresh = conn.execute(
        "SELECT id, keyword, max_price_cents, hit_count, version, baseline_status "
        "FROM custom_watches WHERE id = ?",
        (watch_id,),
    ).fetchone()
    if fresh is None:
        return {
            "enqueued": 0, "private_queue_id": None, "broadcast_queue_ids": [],
            "wecom_queue_id": None, "watch_id": watch_id,
            "skipped": "watch_removed", "claimed_new": False,
        }
    if str(fresh["baseline_status"] or WATCH_BASELINE_READY) != WATCH_BASELINE_READY:
        return {
            "enqueued": 0, "private_queue_id": None, "broadcast_queue_ids": [],
            "wecom_queue_id": None, "watch_id": watch_id,
            "skipped": "baseline_pending", "claimed_new": False,
        }
    fresh_version = int(fresh["version"] or 1)
    expected_version = watch.get("version")
    if expected_version is not None:
        try:
            if int(expected_version) != fresh_version:
                return {
                    "enqueued": 0, "private_queue_id": None, "broadcast_queue_ids": [],
                    "wecom_queue_id": None, "watch_id": watch_id,
                    "skipped": "watch_changed", "claimed_new": False,
                }
        except (TypeError, ValueError):
            pass
    if rules is not None:
        rules_obj = _resolve_rules(rules)
        block_reason = _watch_item_block_reason(item, rules_obj, None)
        if block_reason:
            return {
                "enqueued": 0, "private_queue_id": None, "broadcast_queue_ids": [],
                "wecom_queue_id": None, "watch_id": watch_id,
                "skipped": block_reason, "claimed_new": False,
            }
    price_ok, price_cents = watch_item_price_ok(item, fresh["max_price_cents"])
    if not price_ok:
        return {
            "enqueued": 0, "private_queue_id": None, "broadcast_queue_ids": [],
            "wecom_queue_id": None, "watch_id": watch_id,
            "skipped": "over_max_price", "claimed_new": False,
        }
    effective_wecom_ctx = (
        wecom_context
        if watch_broadcast_enabled and isinstance(wecom_context, dict)
        else None
    )
    wecom_payload: dict[str, Any] | None = None
    if effective_wecom_ctx:
        try:
            item_source = watch_item_source(item)
            raw_source_url = _get(item, "url") or _get(item, "source_url") or ""
            wecom_source_url = _valid_http_url(raw_source_url) or ""
            wecom_payload = build_wecom_watch_notification(
                title=_get(item, "title"),
                price_cents=price_cents,
                source_text=_SOURCE_CN.get(item_source, "线报"),
                url=wecom_source_url,
                to_users=effective_wecom_ctx.get("to_users") or (),
                to_parties=effective_wecom_ctx.get("to_parties") or (),
                binding=str(effective_wecom_ctx.get("binding") or ""),
                source_article_id=watch_source_article_id(item),
            )
        except Exception:
            logger.warning("企业微信关注公开卡构建失败（已跳过，不影响 TG）")
            wecom_payload = None
    if private_chat is None and not target_groups and wecom_payload is None:
        return {
            "enqueued": 0, "private_queue_id": None, "broadcast_queue_ids": [],
            "wecom_queue_id": None, "watch_id": watch_id,
            "skipped": "no_recipient", "claimed_new": False,
        }
    claimed_new = False
    identity = str(seen_identity or "").strip()
    if identity:
        seen_key = build_watch_seen_key(watch_id, identity)
        existing = _find_watch_seen_row_conn(conn, watch_id, identity)
        if existing is None:
            cur = conn.execute(
                "INSERT OR IGNORE INTO watch_seen "
                "(seen_key, watch_id, first_seen_at, last_seen_at, last_price_cents, notified_at) "
                "VALUES (?, ?, ?, NULL, ?, ?)",
                (seen_key, watch_id, int(timestamp), price_cents, int(timestamp)),
            )
            if cur.rowcount:
                claimed_new = True
            else:
                existing = _find_watch_seen_row_conn(conn, watch_id, identity)
        if existing is not None:
            # One-time cross-limit alert: previously over-cap (notified_at IS NULL), now
            # priced within current max_price_cents and strictly below last_price_cents.
            cross_ok = False
            if (
                existing["notified_at"] is None
                and existing["last_price_cents"] is not None
                and price_cents is not None
            ):
                try:
                    last_price = int(existing["last_price_cents"])
                except (TypeError, ValueError):
                    last_price = None
                max_raw = fresh["max_price_cents"]
                try:
                    limit = int(max_raw) if max_raw is not None else None
                except (TypeError, ValueError):
                    limit = None
                within_limit = limit is None or limit <= 0 or price_cents <= limit
                if last_price is not None and within_limit and price_cents < last_price:
                    cross_ok = True
            if not cross_ok:
                return {
                    "enqueued": 0, "private_queue_id": None, "broadcast_queue_ids": [],
                    "watch_id": watch_id, "skipped": "already_seen", "claimed_new": False,
                }
            upd = conn.execute(
                "UPDATE watch_seen SET notified_at = ?, last_seen_at = ?, last_price_cents = ? "
                "WHERE seen_key = ? AND notified_at IS NULL",
                (
                    int(timestamp), int(timestamp), price_cents,
                    existing["seen_key"],
                ),
            )
            if not upd.rowcount:
                return {
                    "enqueued": 0, "private_queue_id": None, "broadcast_queue_ids": [],
                    "watch_id": watch_id, "skipped": "already_seen", "claimed_new": False,
                }
            claimed_new = True
    fresh_watch = dict(fresh)
    unit_price = (price_cents / 100.0) if price_cents is not None else None
    private_html = build_watch_alert_html(fresh_watch, item, now=timestamp)
    public_html = build_watch_broadcast_html(item, now=timestamp)
    private_markup = build_watch_alert_markup(watch_id, item, broadcast=False)
    private_markup_json = json.dumps(private_markup, ensure_ascii=False) if private_markup else None
    broadcast_markup = build_watch_alert_markup(watch_id, item, broadcast=True)
    broadcast_markup_json = json.dumps(broadcast_markup, ensure_ascii=False) if broadcast_markup else None
    expiry = timestamp + WATCH_ALERT_TTL_SECONDS
    event_value = int(event_id) if event_id is not None else None
    source_value = watch_item_source(item)
    source_article_id = watch_source_article_id(item)
    watch_meta_json = json.dumps(
        {
            "title": str(_get(item, "title") or _get(item, "raw_title") or ""),
            "summary": str(_get(item, "summary") or ""),
            "content": str(_get(item, "content") or _get(item, "desc") or ""),
            "price_raw": str(_get(item, "price_raw") or _get(item, "price") or ""),
            "url": str(_get(item, "url") or _get(item, "source_url") or ""),
            "source": source_value,
        },
        ensure_ascii=False,
    )
    primary_id: int | None = None
    broadcast_ids: list[int] = []
    wecom_queue_id: int | None = None
    if private_chat is not None:
        cur = conn.execute(
            """
            INSERT INTO notify_queue (
                event_id, chat_id, html_text, reply_markup_json, status,
                retry_count, next_retry_at, expires_at, created_at,
                kind, dedup_key, unit_price, card_id, version, parent_queue_id,
                watch_id, watch_version, source, source_article_id
            ) VALUES (?, ?, ?, ?, 'pending', 0, NULL, ?, ?, ?, NULL, ?, NULL, 1, NULL, ?, ?, ?, ?)
            """,
            (
                event_value, private_chat, private_html, private_markup_json,
                expiry, timestamp, WATCH_ALERT_KIND, unit_price,
                watch_id, fresh_version, watch_meta_json, source_article_id,
            ),
        )
        primary_id = int(cur.lastrowid)
    for group_chat in target_groups:
        cur = conn.execute(
            """
            INSERT INTO notify_queue (
                event_id, chat_id, html_text, reply_markup_json, status,
                retry_count, next_retry_at, expires_at, created_at,
                kind, dedup_key, unit_price, card_id, version, parent_queue_id,
                watch_id, watch_version, source, source_article_id
            ) VALUES (?, ?, ?, ?, 'pending', 0, NULL, ?, ?, ?, NULL, ?, NULL, 1, ?, ?, ?, ?, ?)
            """,
            (
                event_value, group_chat, public_html, broadcast_markup_json,
                expiry, timestamp, WATCH_BROADCAST_KIND, unit_price, primary_id,
                watch_id, fresh_version, watch_meta_json, source_article_id,
            ),
        )
        broadcast_ids.append(int(cur.lastrowid))
    if wecom_payload is not None:
        cur = conn.execute(
            """
            INSERT INTO notify_queue (
                event_id, chat_id, html_text, reply_markup_json, status,
                retry_count, next_retry_at, expires_at, created_at,
                kind, dedup_key, unit_price, card_id, version, parent_queue_id,
                watch_id, watch_version, source, source_article_id
            ) VALUES (?, 0, ?, ?, 'pending', 0, NULL, ?, ?, ?, NULL, ?, NULL, 1, ?, ?, ?, ?, ?)
            """,
            (
                event_value,
                str(wecom_payload.get("html_text") or ""),
                str(wecom_payload.get("reply_markup_json") or ""),
                expiry,
                timestamp,
                WECOM_WATCH_KIND,
                wecom_payload.get("unit_price", unit_price),
                primary_id,
                watch_id,
                fresh_version,
                source_value if primary_id is not None else watch_meta_json,
                wecom_payload.get("source_article_id") or source_article_id,
            ),
        )
        wecom_queue_id = int(cur.lastrowid)
    conn.execute(
        "UPDATE custom_watches SET hit_count = hit_count + 1, updated_at = ? WHERE id = ?",
        (timestamp, watch_id),
    )
    return {
        "enqueued": (
            (1 if primary_id is not None else 0) + len(broadcast_ids)
            + (1 if wecom_queue_id is not None else 0)
        ),
        "private_queue_id": primary_id,
        "broadcast_queue_ids": broadcast_ids,
        "wecom_queue_id": wecom_queue_id,
        "watch_id": watch_id,
        "watch_version": fresh_version,
        "claimed_new": claimed_new,
    }


def enqueue_watch_alert(
    db_path: str,
    watch: dict[str, Any],
    item: Any,
    *,
    owner_chat_id: int | None,
    broadcast_chat_ids: Any = None,
    now: int | None = None,
    event_id: int | None = None,
    seen_identity: str | None = None,
    conn: sqlite3.Connection | None = None,
    wecom_context: dict[str, Any] | None = None,
    watch_broadcast_enabled: bool = False,
    rules: Any = None,
) -> dict[str, Any]:
    """Queue private watch_alert + independent public broadcast/WeCom rows (2h TTL).

    When ``seen_identity`` is supplied, the watch/version/limit recheck, dedup claim,
    queue inserts and hit_count increment happen in one transaction. Never touches
    price_history / purchase_history / card_snapshots / monthly data.
    """
    timestamp = int(time.time() if now is None else now)
    kwargs = dict(
        owner_chat_id=owner_chat_id,
        broadcast_chat_ids=broadcast_chat_ids,
        timestamp=timestamp,
        event_id=event_id,
        seen_identity=seen_identity,
        wecom_context=wecom_context,
        watch_broadcast_enabled=watch_broadcast_enabled,
        rules=rules,
    )
    if conn is not None:
        return _enqueue_watch_alert_conn(conn, watch, item, **kwargs)
    with closing(connect(db_path)) as cx:
        try:
            cx.execute("BEGIN IMMEDIATE")
            result = _enqueue_watch_alert_conn(cx, watch, item, **kwargs)
            cx.execute("COMMIT")
            return result
        except Exception:
            try:
                cx.execute("ROLLBACK")
            except Exception:
                pass
            raise


# ---------------------------------------------------------------------------
# Webhook direct path
# ---------------------------------------------------------------------------
def _webhook_item(
    *,
    title: Any,
    url: Any = "",
    price_raw: Any = "",
    summary: Any = "",
    content: Any = "",
    source: Any = "",
) -> dict[str, Any]:
    return {
        "title": str(title or "").strip(),
        "url": str(url or ""),
        "price_raw": price_raw,
        "summary": str(summary or ""),
        "content": str(content or ""),
        "source": str(source or ""),
    }


def _resolve_rules(rules: Any) -> RuleSet:
    if isinstance(rules, RuleSet):
        return rules
    if callable(rules):
        # Zero-arg live getter (main injects one); errors propagate rather than
        # silently falling back to the example rules.
        resolved = rules()
        if isinstance(resolved, RuleSet):
            return resolved
        raise TypeError("rules getter did not return RuleSet")
    if rules is None:
        try:
            from app.config import DEFAULT_RULES_EXAMPLE, load_rules
            return load_rules(DEFAULT_RULES_EXAMPLE)
        except Exception:
            return RuleSet()
    # Duck-typed rule object (tests may provide a compatible stub).
    return rules


def _is_blocked_local(
    db_path: str,
    title: str,
    summary: str,
    rules: Any,
    *,
    content: str = "",
    price_raw: Any = "",
) -> str:
    keywords = list_dynamic_blocklist(db_path)
    if keywords and find_dynamic_block(title, summary, keywords):
        return "dynamic_block"
    rules_obj = _resolve_rules(rules)
    if global_product_exclusion_reason(
        title=title, summary=summary, content=content, rules=rules_obj
    ):
        return GLOBAL_EXCLUDED_REASON
    price_conflict = detect_pre_model_price_conflict(title, summary, price_raw)
    if price_conflict:
        return price_conflict
    haystack = "\n".join(part for part in (title, summary) if part).casefold()
    if haystack:
        hits, _negated, _deferred = evaluate_blacklist(haystack, rules_obj)
        if hits:
            return "hard_blacklist"
    return ""


def _watch_item_block_reason(
    item: Any, rules_obj: Any, dynamic_keywords: Any
) -> str:
    """Shared pure pre-model rejection for watch patrol/direct enqueue paths."""
    title = str(_get(item, "title") or _get(item, "raw_title") or "")
    summary = str(_get(item, "summary") or "")
    content = str(_get(item, "content") or _get(item, "desc") or "")
    if dynamic_keywords and find_dynamic_block(title, summary, dynamic_keywords):
        return "dynamic_block"
    if global_product_exclusion_reason(
        title=title, summary=summary, content=content, rules=rules_obj
    ):
        return GLOBAL_EXCLUDED_REASON
    price_conflict = detect_pre_model_price_conflict(
        title, summary, _get(item, "price_raw") or _get(item, "price") or ""
    )
    if price_conflict:
        return price_conflict
    haystack = "\n".join(part for part in (title, summary) if part).casefold()
    if haystack:
        hits, _negated, _deferred = evaluate_blacklist(haystack, rules_obj)
        if hits:
            return "hard_blacklist"
    return ""


def handle_webhook_watch_alerts(
    db_path: str,
    *,
    title: Any,
    url: Any = "",
    price_raw: Any = "",
    summary: Any = "",
    content: Any = "",
    source: Any = "",
    event_id: int | None = None,
    rules: Any = None,
    dry_run: bool = True,
    owner_chat_id: int | None = None,
    broadcast_chat_ids: Any = None,
    watch_broadcast_enabled: bool = False,
    wecom_context: dict[str, Any] | None = None,
    now: int | None = None,
    conn: sqlite3.Connection | None = None,
) -> dict[str, Any]:
    """Channel B: match inbound title against ready watches and queue watch_alert."""
    timestamp = int(time.time() if now is None else now)
    title_text = str(title or "").strip()
    summary_text = str(summary or "")
    if not title_text:
        return {"matched": 0, "new": 0, "queued": 0, "alerts": []}
    blocked = _is_blocked_local(
        db_path, title_text, summary_text, rules,
        content=str(content or ""), price_raw=price_raw,
    )
    if blocked:
        return {"matched": 0, "new": 0, "queued": 0, "alerts": [], "skipped": blocked}
    watches = matching_watches(db_path, title_text)
    if not watches:
        return {"matched": 0, "new": 0, "queued": 0, "alerts": []}
    item = _webhook_item(
        title=title_text, url=url, price_raw=price_raw, summary=summary_text,
        content=content, source=source or _infer_source(url),
    )
    identity = watch_item_identity(item)
    if not identity:
        return {"matched": len(watches), "new": 0, "queued": 0, "alerts": []}
    effective_groups = broadcast_chat_ids if watch_broadcast_enabled else ()
    rules_obj = _resolve_rules(rules)
    new_count = 0
    queued = 0
    alerts: list[dict[str, Any]] = []
    for watch in watches:
        wid = int(watch["id"])
        if str(watch.get("baseline_status") or WATCH_BASELINE_READY) != WATCH_BASELINE_READY:
            # A pending baseline must never treat unknown history as new posts.
            continue
        price_ok, price_cents = watch_item_price_ok(item, watch.get("max_price_cents"))
        seen_row = get_watch_seen(db_path, wid, identity, conn=conn)
        if seen_row is not None:
            refresh_watch_seen_last_seen(db_path, wid, identity, timestamp, conn=conn)
            if seen_row.get("notified_at") is None and seen_row.get("last_price_cents") is not None:
                if dry_run:
                    if conn is not None:
                        _mark_watch_seen_notified_conn(conn, wid, identity, timestamp)
                    else:
                        with closing(connect(db_path)) as cx:
                            _mark_watch_seen_notified_conn(cx, wid, identity, timestamp)
                    continue
                if price_ok and price_cents is not None:
                    result = enqueue_watch_alert(
                        db_path, watch, item, owner_chat_id=owner_chat_id,
                        broadcast_chat_ids=effective_groups, now=timestamp, event_id=event_id,
                        seen_identity=identity, conn=conn,
                        wecom_context=wecom_context if watch_broadcast_enabled else None,
                        watch_broadcast_enabled=watch_broadcast_enabled,
                        rules=rules_obj,
                    )
                    if result.get("claimed_new"):
                        new_count += 1
                    enqueued = int(result.get("enqueued") or 0)
                    queued += enqueued
                    if enqueued:
                        alerts.append({
                            "watch_id": wid, "keyword": watch["keyword"], "status": "queued",
                            **result,
                        })
            continue
        if not price_ok:
            if price_cents is not None:
                if record_watch_over_price(db_path, wid, identity, price_cents, timestamp, conn=conn):
                    new_count += 1
            elif claim_watch_seen(db_path, wid, identity, timestamp, conn=conn):
                new_count += 1
            continue
        if dry_run:
            if claim_watch_seen(db_path, wid, identity, timestamp, conn=conn):
                new_count += 1
                alerts.append({"watch_id": wid, "keyword": watch["keyword"], "status": "dry_run"})
            continue
        result = enqueue_watch_alert(
            db_path, watch, item, owner_chat_id=owner_chat_id,
            broadcast_chat_ids=effective_groups, now=timestamp, event_id=event_id,
            seen_identity=identity, conn=conn,
            wecom_context=wecom_context if watch_broadcast_enabled else None,
            watch_broadcast_enabled=watch_broadcast_enabled,
        )
        if result.get("claimed_new"):
            new_count += 1
        enqueued = int(result.get("enqueued") or 0)
        queued += enqueued
        alerts.append({
            "watch_id": wid, "keyword": watch["keyword"],
            "status": "queued" if enqueued else str(result.get("skipped") or "no_recipient"),
            **result,
        })
    return {"matched": len(watches), "new": new_count, "queued": queued, "alerts": alerts}


def _infer_source(url: Any) -> str:
    text = str(url or "").lower()
    if "smzdm.com" in text:
        return "xianbao_zdm"
    if "xianbao.fun" in text:
        return "xianbao_site"
    return "xianbao_unknown"


def record_watch_seen_for_deal(
    db_path: str,
    *,
    title: Any,
    url: Any = "",
    now: int | None = None,
    conn: sqlite3.Connection | None = None,
) -> int:
    """When the main flow pushes a regular product card, only mark matching ready watches seen."""
    timestamp = int(time.time() if now is None else now)
    title_text = str(title or "").strip()
    if not title_text:
        return 0
    watches = matching_watches(db_path, title_text)
    if not watches:
        return 0
    item = _webhook_item(title=title_text, url=url)
    identity = watch_item_identity(item)
    if not identity:
        return 0

    def _mark(cx: sqlite3.Connection) -> int:
        marked = 0
        for watch in watches:
            if str(watch.get("baseline_status") or WATCH_BASELINE_READY) != WATCH_BASELINE_READY:
                continue
            wid = int(watch["id"])
            if claim_watch_seen(db_path, wid, identity, timestamp, conn=cx):
                marked += 1
            else:
                keys = _watch_seen_keys(wid, identity)
                if keys:
                    placeholders = ",".join("?" for _ in keys)
                    cx.execute(
                        f"UPDATE watch_seen SET notified_at = ?, last_seen_at = ? "
                        f"WHERE seen_key IN ({placeholders})",
                        (timestamp, timestamp, *keys),
                    )
        return marked

    if conn is not None:
        return _mark(conn)
    with closing(connect(db_path)) as cx:
        try:
            cx.execute("BEGIN IMMEDIATE")
            marked = _mark(cx)
            cx.execute("COMMIT")
            return marked
        except Exception:
            try:
                cx.execute("ROLLBACK")
            except Exception:
                pass
            raise


# ---------------------------------------------------------------------------
# Channel A: background search patrol
# ---------------------------------------------------------------------------
async def call_public_search(
    client: Any,
    keyword: str,
    *,
    limit: int = 10,
    background: bool = False,
) -> list[dict[str, Any]]:
    """Call XianbaoPublicClient.search (or legacy fetch_search) compatibly."""
    if client is None:
        return []
    for name in ("search", "fetch_search"):
        fn = getattr(client, name, None)
        if not callable(fn):
            continue
        if background:
            try:
                return list(await fn(keyword, limit=limit, background=True) or [])
            except TypeError as exc:
                if "background" not in str(exc) and "unexpected keyword" not in str(exc):
                    raise
        return list(await fn(keyword, limit=limit) or [])
    return []


async def _item_invalid_consensus(client: Any, item: Any, *, background: bool = True) -> bool:
    url = str(_get(item, "url") or _get(item, "source_url") or "").strip()
    article_id = extract_xianbao_article_id(url) if url else None
    if not url and not article_id:
        # No URL at all: legacy xianbao search records may only carry a numeric article id.
        # When a URL exists (especially 值得买), never feed its numeric ID to xianbao consensus.
        raw_id = _get(item, "id")
        if raw_id not in (None, "", 0, "0") and not isinstance(raw_id, bool):
            candidate = str(raw_id).strip()
            if candidate.isdigit():
                article_id = candidate
    if not article_id or client is None:
        return False
    try:
        fn = getattr(client, "invalid_ids", None)
        if callable(fn):
            try:
                invalid = await fn([article_id], background=background)
            except TypeError as exc:
                if "background" not in str(exc) and "unexpected keyword" not in str(exc):
                    raise
                invalid = await fn([article_id])
            return str(article_id) in {str(x) for x in (invalid or set())}
        summary_fn = getattr(client, "status_summary", None)
        if callable(summary_fn):
            try:
                summaries = await summary_fn([article_id], background=background)
            except TypeError as exc:
                if "background" not in str(exc) and "unexpected keyword" not in str(exc):
                    raise
                summaries = await summary_fn([article_id])
            return is_invalid_consensus((summaries or {}).get(article_id))
    except asyncio.CancelledError:
        raise
    except Exception:
        return False
    return False


async def patrol_watches_once(
    db_path: str,
    xianbao_public: Any,
    *,
    rules: Any = None,
    now: int | None = None,
    dry_run: bool = True,
    owner_chat_id: int | None = None,
    broadcast_chat_ids: Any = None,
    watch_broadcast_enabled: bool = False,
    wecom_context: dict[str, Any] | None = None,
    min_word_interval: float = WATCH_MIN_WORD_INTERVAL_SECONDS,
    sleep_fn: Any = None,
) -> dict[str, Any]:
    """One patrol cycle across all watches. No watches => zero client requests.

    Watches are visited oldest-polled first (``last_polled_at`` ASC) so 20 words share
    the background search budget fairly. A limiter skip aborts the cycle without
    counting/advancing the skipped word. Pending baselines only seed silently.
    """
    timestamp = int(time.time() if now is None else now)
    watches = list_watches(db_path)
    watches.sort(key=lambda w: (int(w.get("last_polled_at") or 0), int(w.get("id") or 0)))
    result: dict[str, Any] = {
        "watches": len(watches),
        "searched": 0,
        "new": 0,
        "queued": 0,
        "alerts": [],
        "rate_limited": False,
        "skipped": 0,
        "baseline_completed": 0,
    }
    if not watches or xianbao_public is None:
        return result
    rules_obj = _resolve_rules(rules)
    dynamic_keywords = list_dynamic_blocklist(db_path)
    effective_groups = broadcast_chat_ids if watch_broadcast_enabled else ()
    sleep_callable = sleep_fn or asyncio.sleep

    async def _pause_between(idx: int) -> None:
        if idx < len(watches) - 1 and min_word_interval and min_word_interval > 0:
            await sleep_callable(min_word_interval)

    for idx, watch in enumerate(watches):
        # Re-check existence in case the user removed this watch mid-cycle.
        fresh = get_watch(db_path, int(watch["id"]))
        if fresh is None:
            continue
        watch = fresh
        wid = int(watch["id"])
        keyword = str(watch.get("keyword") or "")
        pending_baseline = (
            str(watch.get("baseline_status") or WATCH_BASELINE_READY) != WATCH_BASELINE_READY
        )
        try:
            items = await call_public_search(
                xianbao_public, keyword, limit=10, background=True
            )
        except XianbaoRateLimitError as exc:
            logger.info(
                "关注巡逻触发线报酷限流/退避（关键词=%s，retry_after=%ss），本轮停止剩余词",
                keyword, getattr(exc, "retry_after", 0),
            )
            result["rate_limited"] = True
            result["retry_after"] = int(getattr(exc, "retry_after", 0) or 0)
            break
        except asyncio.CancelledError:
            raise
        except XianbaoPublicError as exc:
            logger.info("关注巡逻搜索失败（关键词=%s）：%s", keyword, type(exc).__name__)
            continue
        except Exception as exc:
            logger.info("关注巡逻搜索异常（关键词=%s）：%s", keyword, type(exc).__name__)
            continue
        if bool(getattr(xianbao_public, "last_search_skipped", False)):
            # Limiter skipped this background request: abort cycle, do not advance word/baseline.
            result["skipped"] = int(result.get("skipped") or 0) + 1
            break
        result["searched"] += 1
        if pending_baseline:
            completed = complete_watch_baseline(db_path, wid, list(items or []), timestamp)
            if completed.get("status") == "ready":
                result["baseline_completed"] = int(result.get("baseline_completed") or 0) + 1
            elif completed.get("status") == "missing":
                continue
            await _pause_between(idx)
            continue
        mark_watch_polled(db_path, wid, timestamp)
        for item in items or []:
            if not isinstance(item, dict):
                continue
            title = str(item.get("title") or "").strip()
            summary = str(item.get("summary") or "")
            identity = watch_item_identity(item)
            if not identity:
                continue
            if _watch_item_block_reason(item, rules_obj, dynamic_keywords):
                if claim_watch_seen(db_path, wid, identity, timestamp):
                    result["new"] += 1
                continue

            def _claim_filtered() -> None:
                if claim_watch_seen(db_path, wid, identity, timestamp):
                    result["new"] += 1

            def _refresh_closed_on_dry_run() -> None:
                with closing(connect(db_path)) as cx:
                    _mark_watch_seen_notified_conn(cx, wid, identity, timestamp)

            if not watch_keyword_matches(keyword, title, rules=rules_obj):
                _claim_filtered()
                continue
            seen_row = get_watch_seen(db_path, wid, identity)
            if seen_row is not None:
                refresh_watch_seen_last_seen(db_path, wid, identity, timestamp)
                if seen_row.get("notified_at") is None and seen_row.get("last_price_cents") is not None:
                    price_ok, price_cents = watch_item_price_ok(item, watch.get("max_price_cents"))
                    if dry_run:
                        _refresh_closed_on_dry_run()
                        continue
                    if price_ok and price_cents is not None:
                        blocked = bool(dynamic_keywords and find_dynamic_block(title, summary, dynamic_keywords))
                        if not blocked:
                            haystack = "\n".join(part for part in (title, summary) if part).casefold()
                            if haystack:
                                hits, _negated, _deferred = evaluate_blacklist(haystack, rules_obj)
                                blocked = bool(hits)
                        if not blocked and await _item_invalid_consensus(xianbao_public, item, background=True):
                            blocked = True
                        if not blocked:
                            enqueued = enqueue_watch_alert(
                                db_path, watch, item, owner_chat_id=owner_chat_id,
                                broadcast_chat_ids=effective_groups, now=timestamp,
                                seen_identity=identity,
                                wecom_context=wecom_context if watch_broadcast_enabled else None,
                                watch_broadcast_enabled=watch_broadcast_enabled,
                                rules=rules_obj,
                            )
                            if enqueued.get("claimed_new"):
                                result["new"] += 1
                            result["queued"] += int(enqueued.get("enqueued") or 0)
                            if enqueued.get("enqueued"):
                                result["alerts"].append({
                                    "watch_id": wid, "keyword": keyword,
                                    "title": title, "status": "queued", **enqueued,
                                })
                continue

            if dynamic_keywords and find_dynamic_block(title, summary, dynamic_keywords):
                _claim_filtered()
                continue
            haystack = "\n".join(part for part in (title, summary) if part).casefold()
            if haystack:
                hits, _negated, _deferred = evaluate_blacklist(haystack, rules_obj)
                if hits:
                    _claim_filtered()
                    continue
            price_ok, price_cents = watch_item_price_ok(item, watch.get("max_price_cents"))
            if not price_ok:
                if price_cents is not None:
                    if record_watch_over_price(db_path, wid, identity, price_cents, timestamp):
                        result["new"] += 1
                else:
                    _claim_filtered()
                continue
            if await _item_invalid_consensus(xianbao_public, item, background=True):
                _claim_filtered()
                continue
            if dry_run:
                _claim_filtered()
                result["alerts"].append({
                    "watch_id": wid, "keyword": keyword,
                    "title": title, "status": "dry_run",
                })
                continue
            enqueued = enqueue_watch_alert(
                db_path, watch, item, owner_chat_id=owner_chat_id,
                broadcast_chat_ids=effective_groups, now=timestamp,
                seen_identity=identity,
                wecom_context=wecom_context if watch_broadcast_enabled else None,
                watch_broadcast_enabled=watch_broadcast_enabled,
                rules=rules_obj,
            )
            if enqueued.get("claimed_new"):
                result["new"] += 1
            result["queued"] += int(enqueued.get("enqueued") or 0)
            result["alerts"].append({
                "watch_id": wid, "keyword": keyword,
                "title": title,
                "status": "queued" if enqueued.get("enqueued") else str(enqueued.get("skipped") or "no_recipient"),
                **enqueued,
            })
        await _pause_between(idx)
    return result


async def watch_poll_loop(
    db_path: str,
    xianbao_public: Any,
    *,
    rules: Any = None,
    dry_run: bool = True,
    owner_chat_id: int | None = None,
    broadcast_chat_ids: Any = None,
    watch_broadcast_enabled: bool = False,
    wecom_context: dict[str, Any] | None = None,
    interval_seconds: int = WATCH_POLL_INTERVAL_DEFAULT,
    dispatcher: Any = None,
) -> None:
    """Lifespan background loop: poll watches every >=60s; idle when no watches."""
    interval = max(WATCH_POLL_INTERVAL_MIN, int(interval_seconds or WATCH_POLL_INTERVAL_DEFAULT))
    while True:
        try:
            result = await patrol_watches_once(
                db_path, xianbao_public, rules=rules, dry_run=dry_run,
                owner_chat_id=owner_chat_id, broadcast_chat_ids=broadcast_chat_ids,
                watch_broadcast_enabled=watch_broadcast_enabled,
                wecom_context=wecom_context,
            )
            if result.get("queued") and dispatcher is not None:
                try:
                    dispatcher.wake()
                except Exception:
                    pass
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("关注巡逻任务异常（不影响 Webhook 服务）")
        await asyncio.sleep(interval)
