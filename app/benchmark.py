"""Market benchmark ledger + cold-start reference + real-time alert classification (Phase 2.1).

Rules:
  * price_history is an append-only immutable quote snapshot ledger: every trustworthy
    quote gets its own row/id (never in-place same-day overwrite).
  * Local stats are derived on read from COMPLETED Beijing days only
    (DATE(created_at,'unixepoch','+8 hours') < today), using MIN(effective_unit_price)
    per day; today's quotes never pollute the historical baseline.
  * 0-2 comparable days = cold start: only explicit history_low text, an exact article-ID
    Xianbao verdict, or future personal purchase basis may qualify as 常规好价; fuzzy
    title candidates / group-caliber verdicts / cold-start "best" can NEVER become 破底漏价.
  * >=3 days: 普通好价 = >=10% below the median of daily lows;
    破底漏价 = >=20% below that median AND >=5% below the prior historical minimum
    (with complete price/quantity evidence).
  * Tissue paper uses canonical mm / S-M-L size buckets; unknown size is its own bucket
    and missing-size tissue quotes are never pushed / never claim a new low.
  * Xianbao /api/v1/price: strict type defence, no brand-mismatch fallback, group-caliber
    title candidates never used for tiering, 10-min cache, <=30 req/min, 5s timeout.
"""
from __future__ import annotations

import asyncio
import collections
import hashlib
import json
import logging
import math
import re
import statistics
import time
import unicodedata
from contextlib import closing
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Any

import httpx

from app.calculator import (
    CALC_VERSION,
    CalcResult,
    PROCESSED_MEAT_CATEGORIES,
    PROCESSED_MEAT_MARKER,
    PROCESSED_MEAT_RISK_FLAG,
    normalize_tissue_size,
    validate_import_evidence,
)
from app.categories import (
    BUILTIN_CATEGORY_SET,
    CONTROLLED_CATEGORIES,
    CUSTOM_UNIT_MODE_INFO,
    custom_category_config,
    valid_custom_categories,
)
from app.db import connect
from app.prefilter import (
    brand_field_matches_tokens,
    evaluate_series_brand_access,
    is_whitelisted_brand_for_category,
    normalize_field_text,
)
from app.xianbao_public import (
    SlidingWindowLimiter,
    extract_xianbao_article_id,
    parse_retry_after,
)

logger = logging.getLogger("deal_monitor.benchmark")

BJ_TZ = timezone(timedelta(hours=8), name="Asia/Shanghai")
HISTORY_WINDOW_DAYS = 90
COLD_START_MIN_DAYS = 3
COHORT_DROP_RATIO = 0.85  # layer 2: current <= 85% of same-category head-tier daily-low median
DEAL_ALERT_COOLDOWN_SECONDS = 12 * 3600
DEAL_ALERT_DROP_RATIO = 0.95  # within cooldown, require >=5% price drop to push again
XIANBAO_PRICE_BASE = "https://new.xianbao.fun"
XIANBAO_PRICE_PATH = "/api/v1/price"
XIANBAO_CACHE_TTL_SECONDS = 600.0
XIANBAO_RATE_LIMIT = 30
XIANBAO_RATE_WINDOW_SECONDS = 60.0
XIANBAO_TIMEOUT_SECONDS = 5.0

_VERDICT_LABELS = {
    "best": "历史低位",
    "near": "接近低位",
    "good": "近期偏便宜",
    "flat": "价格平稳",
    "high": "高于近期",
    "insufficient": "样本不足",
    "no_price": "无当前价",
    "unparseable": "无法解析",
}
_ARTICLE_ID_RE = re.compile(r"/(?:haodan|weibo)/(\d+)(?:\.html)?", re.IGNORECASE)
_EXPLICIT_LOW_RE = re.compile(r"历史新低|历史最低|历史低价|史低|新低|较上次降", re.IGNORECASE)

# Anomaly/type-defence counters for /api/v1/price normalization.
XIANBAO_NORMALIZE_STATS: dict[str, int] = collections.Counter()


def _bump_stats(stats: dict[str, int] | None, key: str) -> None:
    target = stats if stats is not None else XIANBAO_NORMALIZE_STATS
    target[key] = int(target.get(key, 0)) + 1


def get_xianbao_stats() -> dict[str, int]:
    return dict(XIANBAO_NORMALIZE_STATS)


def reset_xianbao_stats() -> None:
    XIANBAO_NORMALIZE_STATS.clear()


def _finite_num(value: Any) -> float | None:
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, (int, float)):
        try:
            f = float(value)
        except (TypeError, ValueError, OverflowError):
            return None
        return f if math.isfinite(f) else None
    return None


def beijing_day(ts: int | float) -> str:
    return datetime.fromtimestamp(float(ts), BJ_TZ).strftime("%Y-%m-%d")


def beijing_day_bounds(ts: int | float) -> tuple[int, int]:
    dt = datetime.fromtimestamp(float(ts), BJ_TZ)
    start = datetime(dt.year, dt.month, dt.day, tzinfo=BJ_TZ)
    return int(start.timestamp()), int((start + timedelta(days=1)).timestamp())


def extract_article_id(url: str) -> int | None:
    match = _ARTICLE_ID_RE.search(url or "")
    if not match:
        return None
    try:
        value = int(match.group(1))
    except ValueError:
        return None
    return value if value > 0 else None


def build_title_query(analysis: Any, deal: Any) -> str:
    brand = str(getattr(analysis, "brand", "") or "").strip()
    series = str(getattr(analysis, "series_or_product", "") or "").strip()
    query = f"{brand} {series}".strip()
    if not query:
        query = str(getattr(deal, "title", "") or "").strip()
    query = re.sub(r"[¥￥]\s*\d+(?:\.\d+)?|\d+(?:\.\d+)?\s*元", " ", query)
    query = re.sub(r"\s+", " ", query).strip()
    return query[:60]


# ---------------------------------------------------------------------------
# 线报酷公开 /api/v1/price (cold-start reference only; never hits local ledger)
# ---------------------------------------------------------------------------
class XianbaoPriceClient:
    """Direct (no proxy) client with 10-min memory cache and <=30 req/min limiter."""

    def __init__(
        self,
        *,
        base_url: str = XIANBAO_PRICE_BASE,
        transport: httpx.AsyncBaseTransport | None = None,
        timeout: float = XIANBAO_TIMEOUT_SECONDS,
        cache_ttl: float = XIANBAO_CACHE_TTL_SECONDS,
        rate_limit: int = XIANBAO_RATE_LIMIT,
        rate_window: float = XIANBAO_RATE_WINDOW_SECONDS,
        clock: Any = time.monotonic,
    ) -> None:
        self._client = httpx.AsyncClient(
            base_url=base_url.rstrip("/"),
            timeout=httpx.Timeout(float(timeout)),
            trust_env=False,  # direct domestic connection; never TG_PROXY
            transport=transport,
        )
        self._cache_ttl = float(cache_ttl)
        self._rate_limit = int(rate_limit)
        self._rate_window = float(rate_window)
        self._clock = clock
        self._cache: dict[str, tuple[float, dict[str, Any] | None]] = {}
        self._limiter = SlidingWindowLimiter(self._rate_limit, self._rate_window, clock=clock)
        self.stats: dict[str, int] = collections.Counter()

    async def aclose(self) -> None:
        try:
            await self._client.aclose()
        except Exception:  # pragma: no cover
            pass

    def _rate_allow(self) -> bool:
        allowed, _retry = self._limiter.try_acquire()
        return allowed

    def _prune_cache(self, now: float) -> None:
        if not self._cache:
            return
        expired = [k for k, (expires_at, _val) in self._cache.items() if expires_at <= now]
        for k in expired:
            self._cache.pop(k, None)
        while len(self._cache) > 1000:
            oldest = min(self._cache, key=lambda k: self._cache[k][0])
            self._cache.pop(oldest, None)

    async def _get(self, params: dict[str, Any]) -> dict[str, Any] | None:
        key = json.dumps(params, ensure_ascii=False, sort_keys=True)
        now = float(self._clock())
        self._prune_cache(now)
        cached = self._cache.get(key)
        if cached is not None and now < cached[0]:
            return cached[1]
        allowed, retry_after = self._limiter.try_acquire(now=now)
        if not allowed:
            logger.info(
                "线报酷行情接口本地限流/冷却中（%d 次/%ds，约 %ss 后恢复），本次跳过",
                self._rate_limit, int(self._rate_window), retry_after,
            )
            _bump_stats(self.stats, "rate_limited")
            return None
        try:
            response = await self._client.get(XIANBAO_PRICE_PATH, params=params)
            if response.status_code == 429:
                cooldown = parse_retry_after(response.headers.get("retry-after"), default=60)
                self._limiter.block(cooldown, now=float(self._clock()))
                _bump_stats(self.stats, "http_429")
                logger.info("线报酷行情接口 HTTP 429，冷却 %ss（遵循 Retry-After）", cooldown)
                return None
            if response.status_code != 200:
                return None
            payload = response.json()
            if not isinstance(payload, dict) or payload.get("code") != 0:
                _bump_stats(self.stats, "payload_not_ok")
                return None
            data = payload.get("data")
            result = data if isinstance(data, dict) else None
            if result is None:
                _bump_stats(self.stats, "data_not_dict")
            self._prune_cache(float(self._clock()))
            self._cache[key] = (now + self._cache_ttl, result)
            while len(self._cache) > 1000:
                oldest = min(self._cache, key=lambda k: self._cache[k][0])
                self._cache.pop(oldest, None)
            return result
        except Exception as exc:
            # 静默降级：cold-start reference is optional, never break the pipeline.
            logger.debug("线报酷行情接口调用失败（已忽略）：%s", type(exc).__name__)
            _bump_stats(self.stats, "fetch_error")
            return None

    async def fetch_by_article_id(self, article_id: int) -> dict[str, Any] | None:
        return await self._get({"id": int(article_id)})

    async def fetch_by_title(self, title: str, limit: int = 3) -> dict[str, Any] | None:
        query = (title or "").strip()[:60]
        if not query:
            return None
        return await self._get({"title": query, "limit": max(1, min(10, int(limit)))})


def _product_units(text: str) -> list[str]:
    """Product keywords/bigrams for strict same-product candidate matching."""
    norm = normalize_field_text(text)
    if not norm:
        return []
    units: list[str] = []
    if len(norm) >= 2:
        units.append(norm)
    tokens = re.findall(r"[a-z0-9]+|[\u4e00-\u9fff]+", norm)
    for token in tokens:
        if len(token) >= 2:
            units.append(token)
            if re.search(r"[\u4e00-\u9fff]", token):
                for i in range(len(token) - 1):
                    units.append(token[i : i + 2])
    # Preserve order, drop duplicates.
    seen: set[str] = set()
    out: list[str] = []
    for unit in units:
        if unit and unit not in seen:
            seen.add(unit)
            out.append(unit)
    return out


def _product_matches(title: str, product: str) -> bool:
    title_norm = normalize_field_text(title)
    product_norm = normalize_field_text(product)
    if not title_norm or not product_norm:
        return False
    if product_norm in title_norm:
        return True
    # Long product name (e.g. 五常大米 vs 五常稻花香大米): require meaningful overlap.
    product_grams = {u for u in _product_units(product) if len(u) == 2 and re.search(r"[\u4e00-\u9fff]", u)}
    if not product_grams:
        return False
    title_norm_text = title_norm
    hits = sum(1 for gram in product_grams if gram in title_norm_text)
    if len(product_grams) == 1:
        return hits >= 1
    return hits >= min(2, len(product_grams))


def normalize_xianbao_market(
    data: Any,
    mode: str,
    *,
    brand: str = "",
    product: str = "",
    stats: dict[str, int] | None = None,
) -> dict[str, Any] | None:
    """Strictly validate Xianbao /api/v1/price payload. Never raises TypeError."""
    target_stats = stats if stats is not None else XIANBAO_NORMALIZE_STATS
    if not isinstance(data, dict):
        _bump_stats(target_stats, "data_not_dict")
        return None
    if mode == "id":
        verdict_raw = data.get("verdict")
        if not isinstance(verdict_raw, str) or not verdict_raw.strip():
            if verdict_raw is not None:
                _bump_stats(target_stats, "verdict_not_str")
            return None
        verdict = verdict_raw.strip()
        price = data.get("price")
        stats_dict = price if isinstance(price, dict) else {}
        article = data.get("article") if isinstance(data.get("article"), dict) else {}
        hint = data.get("verdict_label")
        return {
            "mode": "id",
            "caliber": "article",
            "tier_eligible": True,
            "verdict": verdict,
            "verdict_label": hint if isinstance(hint, str) and hint.strip() else _VERDICT_LABELS.get(verdict, verdict),
            "sample_days": _finite_num(stats_dict.get("sample_days")),
            "sample_points": _finite_num(stats_dict.get("sample_points")),
            "min_90d_unit": _finite_num(stats_dict.get("min_90d_unit")),
            "median_90d_unit": _finite_num(stats_dict.get("median_90d_unit")),
            "current_unit": _finite_num(stats_dict.get("current_unit")),
            "basis": stats_dict.get("basis") or stats_dict.get("basis_label") or "",
            "note": data.get("note") if isinstance(data.get("note"), str) else "",
            "title_sample": article.get("title") if isinstance(article.get("title"), str) else "",
        }

    # Title mode (fuzzy candidate groups): never used for tiering.
    raw_candidates = data.get("candidates")
    if not isinstance(raw_candidates, list):
        _bump_stats(target_stats, "candidates_not_list")
        return None
    candidates: list[dict[str, Any]] = []
    for item in raw_candidates:
        if not isinstance(item, dict):
            _bump_stats(target_stats, "candidate_not_dict")
            continue
        verdict_raw = item.get("verdict")
        if not isinstance(verdict_raw, str) or not verdict_raw.strip():
            _bump_stats(target_stats, "candidate_verdict_not_str")
            continue
        candidates.append(item)
    if not candidates:
        return None

    note = data.get("note") if isinstance(data.get("note"), str) else ""
    caliber_raw = str(data.get("caliber") or "").strip().lower()
    group_caliber = (
        caliber_raw == "group"
        or "caliber=group" in note.lower()
        or any(str(c.get("caliber") or "").strip().lower() == "group" for c in candidates)
    )
    if group_caliber:
        _bump_stats(target_stats, "group_caliber_seen")

    brand_cf = str(brand or "").strip().casefold()
    brand_norm = normalize_field_text(brand)
    if brand_cf:
        brand_matches: list[dict[str, Any]] = []
        for cand in candidates:
            title_sample = cand.get("title_sample")
            if isinstance(title_sample, str) and (
                brand_cf in title_sample.casefold() or (brand_norm and brand_norm in normalize_field_text(title_sample))
            ):
                brand_matches.append(cand)
        if not brand_matches:
            # NEVER fall back to unrelated candidates when brand matching is empty.
            _bump_stats(target_stats, "brand_mismatch")
            return None
        candidates = brand_matches

    product_text = str(product or "").strip()
    if product_text:
        product_matches = [
            cand
            for cand in candidates
            if isinstance(cand.get("title_sample"), str)
            and _product_matches(cand["title_sample"], product_text)
        ]
        if not product_matches:
            _bump_stats(target_stats, "product_mismatch")
            return None
        candidates = product_matches

    candidate = next((c for c in candidates if c.get("decidable_hint")), None)
    if candidate is None:
        candidate = candidates[0]
    verdict = str(candidate.get("verdict") or "").strip()
    if not verdict:
        return None
    title_sample = candidate.get("title_sample")
    hint = candidate.get("verdict_label")
    return {
        "mode": "title",
        "caliber": "group" if group_caliber else "title",
        "tier_eligible": False,  # fuzzy title/group candidates can NEVER set the alert tier
        "verdict": verdict,
        "verdict_label": hint if isinstance(hint, str) and hint.strip() else _VERDICT_LABELS.get(verdict, verdict),
        "sample_days": None,
        "sample_points": _finite_num(candidate.get("points_total")),
        "min_90d_unit": None,
        "median_90d_unit": None,
        "current_unit": _finite_num(candidate.get("last_price")),
        "basis": None,
        "note": note,
        "title_sample": title_sample if isinstance(title_sample, str) else "",
        "candidate_source": candidate.get("source") if isinstance(candidate.get("source"), str) else "",
        "aid": candidate.get("aid") if isinstance(candidate.get("aid"), int) else None,
    }


async def fetch_xianbao_market(
    client: XianbaoPriceClient | None, *, deal: Any, analysis: Any
) -> dict[str, Any] | None:
    if client is None:
        return None
    stats = getattr(client, "stats", None)
    if not isinstance(stats, dict):
        stats = None
    article_id = extract_article_id(str(getattr(deal, "url", "") or ""))
    if article_id is not None:
        data = await client.fetch_by_article_id(article_id)
        market = normalize_xianbao_market(data, "id", stats=stats)
        if market:
            return market
    query = build_title_query(analysis, deal)
    if not query:
        return None
    data = await client.fetch_by_title(query, limit=3)
    return normalize_xianbao_market(
        data,
        "title",
        brand=str(getattr(analysis, "brand", "") or ""),
        product=str(getattr(analysis, "series_or_product", "") or ""),
        stats=stats,
    )


# ---------------------------------------------------------------------------
# Local ledger benchmark (completed Beijing days only; daily MIN derived on read)
# ---------------------------------------------------------------------------
@dataclass
class LocalStats:
    days: int = 0
    count: int = 0
    min_unit: float | None = None
    median_unit: float | None = None
    avg_unit: float | None = None  # backward-compatible alias = median of daily lows
    daily_mins: list[float] = field(default_factory=list)


@dataclass
class BenchmarkSnapshot:
    local_days: int
    local_count: int
    local_min_unit: float | None
    local_avg_unit: float | None  # median of historical daily lows (近期均价口径)
    cold_start: bool
    local_median_unit: float | None = None
    xianbao: dict[str, Any] | None = None
    xianbao_mode: str | None = None
    xianbao_verdict: str | None = None
    xianbao_label: str | None = None
    savings_vs_avg: float = 0.0
    # v1.1.4 layer 2: same category + head brand tier + same standard unit (/ size+layers)
    cohort_days: int = 0
    cohort_count: int = 0
    cohort_median_unit: float | None = None

    @property
    def median_unit(self) -> float | None:
        return self.local_median_unit if self.local_median_unit is not None else self.local_avg_unit

    @property
    def has_local(self) -> bool:
        return self.local_days > 0 and self.median_unit is not None


def _is_size_sensitive(calc: CalcResult) -> bool:
    """Only built-in 抽纸-like paper priced per 100抽 uses tissue size + layers buckets."""
    from app.calculator import is_tissue_size_sensitive

    return bool(
        calc.category in BUILTIN_CATEGORY_SET
        and calc.group == "抽纸"
        and calc.standard_unit_label == "元/100抽"
        and is_tissue_size_sensitive(calc.category, calc.standard_unit_label)
    )


def _baseline_allowed_units(
    category: str, custom_categories: Any = None
) -> set[str]:
    """Standard unit labels a category's cold-start baseline is valid for."""
    cat = str(category or "").strip()
    if cat not in CONTROLLED_CATEGORIES:
        cfg = custom_category_config(cat, custom_categories)
        if cfg is None:
            return set()
        info = CUSTOM_UNIT_MODE_INFO.get(str(cfg.get("unit_mode") or "").strip())
        return set(info["labels"]) if info else set()
    if cat == "进口-洗衣液":
        return {"元/L", "元/斤"}
    if cat == "进口-洗衣凝珠":
        return {"元/颗"}
    if cat == "进口-牙膏":
        return {"元/100g", "元/100ml"}
    if cat.startswith(("米-", "面粉-", "面点-", "烘焙-")):
        return {"元/斤"}
    if cat.startswith("油-"):
        return {"元/L"}
    if cat.startswith("调味-"):
        return {"元/500ml", "元/斤"}
    if cat == "纸品-卷纸":
        return {"元/斤"}
    if cat.startswith("纸品-"):
        return {"元/100抽"}
    if cat in {"冻肉-鸡翅中鸡爪", "冻肉-鸡腿鸡胸翅根", "半成品-炸鸡翅鸡块鸡米花",
               "半成品-烤肠培根肉制品", "冻肉-牛肉卷肥牛牛腩", "冻肉-牛腱子", "冻肉-羊肉卷羊排"}:
        return {"元/斤"}
    if cat in {"乳品-常规纯牛奶", "乳品-高端纯奶低温奶"}:
        return {"元/L"}
    if cat == "乳品-酸奶":
        return {"元/斤", "元/500ml"}
    return set()


def cold_start_baseline_for(
    category: Any,
    standard_unit_label: Any,
    baselines: Any = None,
    *,
    processed: bool = False,
    custom_categories: Any = None,
) -> float | None:
    """Return the category/unit cold-start baseline threshold, or None.

    Order: explicit ``"<category>|<unit>"`` > ``cold_start_baselines[category]`` >
    custom category ``baseline``. Built-in semantics (including 进口-洗衣液 元/斤
    halving and processed-meat dedicated keys) stay unchanged.
    """
    cat = str(category or "").strip()
    label = str(standard_unit_label or "").strip()
    if not cat or not label or label not in _baseline_allowed_units(cat, custom_categories):
        return None
    custom_cfg = (
        custom_category_config(cat, custom_categories)
        if cat not in CONTROLLED_CATEGORIES
        else None
    )
    explicit_key = f"{cat}|{label}"
    has_baselines = isinstance(baselines, dict) and bool(baselines)
    if processed:
        if not has_baselines:
            return None
        raw = baselines.get(f"{cat}|{PROCESSED_MEAT_RISK_FLAG}")
        if raw is None or isinstance(raw, bool):
            return None
        try:
            value = float(raw)
        except (TypeError, ValueError, OverflowError):
            return None
        if not math.isfinite(value) or value <= 0:
            return None
        return value
    raw = None
    is_explicit = False
    if has_baselines:
        raw = baselines.get(explicit_key)
        is_explicit = raw is not None
        if raw is None:
            raw = baselines.get(cat)
    if raw is None and custom_cfg is not None:
        raw = custom_cfg.get("baseline")
    if raw is None or isinstance(raw, bool):
        return None
    try:
        value = float(raw)
    except (TypeError, ValueError, OverflowError):
        return None
    if not math.isfinite(value) or value <= 0:
        return None
    if not is_explicit:
        if cat == "进口-洗衣液" and label == "元/斤":
            value = value / 2.0
        elif (
            custom_cfg is not None
            and str(custom_cfg.get("unit_mode") or "").strip() == "jin_or_liter"
            and label == "元/L"
        ):
            value = value * 2.0
        if not math.isfinite(value) or value <= 0:
            return None
    return value


def query_local_stats(
    db_path: str,
    *,
    calc: CalcResult,
    now: int,
) -> LocalStats:
    """Aggregate completed-day minimums strictly before the current Beijing day."""
    today_start, _today_end = beijing_day_bounds(now)
    since = today_start - HISTORY_WINDOW_DAYS * 86400
    clauses = [
        "brand = ?",
        "category = ?",
        "product_key = ?",
        "standard_unit_label = ?",
        "is_deleted = 0",
        "created_at >= ?",
        "created_at < ?",
    ]
    params: list[Any] = [
        calc.brand,
        calc.category,
        calc.product_key,
        calc.standard_unit_label,
        since,
        today_start,
    ]
    if _is_size_sensitive(calc):
        # Known sizes/calibers compare only with the same canonical size + tissue layers;
        # unknown size/layers are their own independent buckets and never mix histories.
        clauses.append("COALESCE(tissue_size, '') = ?")
        params.append(calc.tissue_size or "")
        clauses.append("COALESCE(tissue_layers, 0) = ?")
        params.append(int(calc.tissue_layers) if calc.tissue_layers else 0)
    sql = f"""
        SELECT DATE(created_at, 'unixepoch', '+8 hours') AS day,
               MIN(effective_unit_price) AS day_min,
               COUNT(*) AS n
        FROM price_history
        WHERE {' AND '.join(clauses)}
          AND effective_unit_price IS NOT NULL
        GROUP BY day
        ORDER BY day
    """
    with closing(connect(db_path)) as conn:
        rows = conn.execute(sql, params).fetchall()
    daily: list[float] = []
    total_count = 0
    for row in rows:
        val = row["day_min"]
        if val is None:
            continue
        try:
            f = float(val)
        except (TypeError, ValueError):
            continue
        if math.isfinite(f):
            daily.append(f)
            total_count += int(row["n"] or 0)
    if not daily:
        return LocalStats()
    median = float(statistics.median(daily))
    return LocalStats(
        days=len(daily),
        count=total_count,
        min_unit=float(min(daily)),
        median_unit=median,
        avg_unit=median,
        daily_mins=daily,
    )


def query_cohort_local_stats(
    db_path: str,
    *,
    calc: CalcResult,
    now: int,
) -> LocalStats:
    """Layer 2: completed-day lows of same category + head tier + same standard unit.

    Size-sensitive paper (元/100抽) only compares when the current quote has a known
    canonical tissue size, and then strictly within the same size + layers bucket.
    Unknown-size paper never mixes with sized history.
    """
    if _is_size_sensitive(calc) and not calc.tissue_size:
        return LocalStats()
    today_start, _today_end = beijing_day_bounds(now)
    since = today_start - HISTORY_WINDOW_DAYS * 86400
    clauses = [
        "category = ?",
        "LOWER(COALESCE(brand_tier, '')) = 'head'",
        "standard_unit_label = ?",
        "is_deleted = 0",
        "created_at >= ?",
        "created_at < ?",
    ]
    params: list[Any] = [calc.category, calc.standard_unit_label, since, today_start]
    if _is_size_sensitive(calc):
        clauses.append("COALESCE(tissue_size, '') = ?")
        params.append(calc.tissue_size or "")
        clauses.append("COALESCE(tissue_layers, 0) = ?")
        params.append(int(calc.tissue_layers) if calc.tissue_layers else 0)
    if calc.category in PROCESSED_MEAT_CATEGORIES:
        try:
            is_processed = PROCESSED_MEAT_RISK_FLAG in list(getattr(calc, "risk_flags", []) or [])
        except TypeError:
            is_processed = False
        if is_processed:
            clauses.append("product_key LIKE ?")
            params.append(f"%{PROCESSED_MEAT_MARKER}")
        else:
            clauses.append("(product_key IS NULL OR product_key NOT LIKE ?)")
            params.append(f"%{PROCESSED_MEAT_MARKER}")
    sql = f"""
        SELECT DATE(created_at, 'unixepoch', '+8 hours') AS day,
               MIN(effective_unit_price) AS day_min,
               COUNT(*) AS n
        FROM price_history
        WHERE {' AND '.join(clauses)}
          AND effective_unit_price IS NOT NULL
        GROUP BY day
        ORDER BY day
    """
    with closing(connect(db_path)) as conn:
        rows = conn.execute(sql, params).fetchall()
    daily: list[float] = []
    total_count = 0
    for row in rows:
        val = row["day_min"]
        if val is None:
            continue
        try:
            f = float(val)
        except (TypeError, ValueError):
            continue
        if math.isfinite(f):
            daily.append(f)
            total_count += int(row["n"] or 0)
    if not daily:
        return LocalStats()
    median = float(statistics.median(daily))
    return LocalStats(
        days=len(daily),
        count=total_count,
        min_unit=float(min(daily)),
        median_unit=median,
        avg_unit=median,
        daily_mins=daily,
    )


# Friendly alias for external/diagnostic callers.
query_cohort_stats = query_cohort_local_stats


def build_benchmark_snapshot(
    stats: LocalStats,
    *,
    calc: CalcResult,
    xianbao: dict[str, Any] | None,
    cohort_stats: LocalStats | None = None,
) -> BenchmarkSnapshot:
    cohort = cohort_stats if cohort_stats is not None else LocalStats()
    local_ready = stats.days >= COLD_START_MIN_DAYS
    cohort_days = int(getattr(cohort, "days", 0) or 0) if not local_ready else 0
    cohort_count = int(getattr(cohort, "count", 0) or 0) if not local_ready else 0
    cohort_median = getattr(cohort, "median_unit", None) if not local_ready else None
    if cohort_days < COLD_START_MIN_DAYS:
        cohort_median = None
    cohort_active = (
        not local_ready
        and cohort_days >= COLD_START_MIN_DAYS
        and cohort_median is not None
        and float(cohort_median) > 0
    )
    cold = (not local_ready) and not cohort_active
    median = getattr(stats, "median_unit", None)
    if median is None:
        median = getattr(stats, "avg_unit", None)
    savings = 0.0
    if (
        local_ready
        and median is not None
        and calc.order_total_known
        and calc.ledger_eligible
        and not calc.display_only
        and median > calc.effective_unit_price
    ):
        savings = (median - calc.effective_unit_price) * calc.total_standard_units
    market = xianbao if cold else None
    return BenchmarkSnapshot(
        local_days=stats.days,
        local_count=stats.count,
        local_min_unit=stats.min_unit,
        local_avg_unit=median,
        cold_start=cold,
        local_median_unit=median,
        xianbao=market,
        xianbao_mode=(market or {}).get("mode") if market else None,
        xianbao_verdict=(market or {}).get("verdict") if market else None,
        xianbao_label=(market or {}).get("verdict_label") if market else None,
        savings_vs_avg=round(max(0.0, savings), 2),
        cohort_days=cohort_days,
        cohort_count=cohort_count,
        cohort_median_unit=float(cohort_median) if cohort_median is not None else None,
    )


@dataclass
class AlertClassification:
    tier: str | None  # "hot" | "normal" | None
    reasons: list[str] = field(default_factory=list)
    size_missing_no_new_low: bool = False
    below_avg_pct: float | None = None
    new_low: bool = False
    prior_min_unit: float | None = None
    median_unit: float | None = None
    below_min_pct: float | None = None
    # v1.1.4 layered comparison metadata (never hot / never claims new low for layers 2-3)
    comparison_source: str | None = None  # local_exact | local_cohort | cold_baseline | None
    cold_baseline_unit: float | None = None
    cohort_days: int = 0
    cohort_median_unit: float | None = None
    size_missing_warning: bool = False


_HEAD_BRAND_SETS: dict[str, frozenset[str]] = {
    "grain": frozenset(
        {
            "五粱红", "五得利", "金龙鱼", "胡姬花", "欧丽薇兰", "福临门", "鲁花", "十月稻田",
            "柴火大院", "北大荒", "海天", "李锦记", "千禾", "恒顺", "太太乐", "厨邦", "安琪",
            "百钻", "中盐", "新良", "河套", "金沙河", "陈克明", "香满园", "乔府大院", "裕道府",
            "太粮", "华润五丰", "多力", "长寿花", "西王", "鹰唛", "道道全", "刀唛", "东古",
            "加加", "水塔", "保宁", "宁化府", "紫林", "味事达",
            # v1.1.11 verified baking-flour and seasoning head brands
            "金像", "日清制粉", "日本制粉", "鸟越制粉", "江别制粉", "维荣", "莫比",
            "巴黎大磨坊", "安东磨坊", "马克发", "艾利客", "雪兔", "皇冠", "欣和", "六月鲜",
        }
    ),
    "breakfast": frozenset(
        {
            "三全", "思念", "湾仔码头", "安井", "冻品先生", "海霸王", "千味央厨", "船歌鱼",
            "皇家小虎", "粮全其美", "龙凤", "缸鸭狗", "稻香村", "避风塘", "点都德", "巴比",
            "桃李", "盼盼", "曼可顿", "宾堡",
            # v1.1.11 verified dim-sum / breakfast head brands
            "必品阁", "广州酒家", "陶陶居",
        }
    ),
    "paper": frozenset(
        {
            "维达", "洁柔", "清风", "心相印", "得宝", "德佑", "全棉时代", "斑布", "可心柔",
            "泉林本色", "泉林", "舒洁", "妮飘", "洁云", "幸福阳光",
        }
    ),
    "import": frozenset(
        {
            "persil", "宝莹", "花王", "attack", "狮王", "elmex", "艾美适", "marvis", "玛尔斯",
            "regenerate", "ora2", "皓乐齿", "ajona", "red seal", "红印", "frosch", "兰诺",
            "the laundress", "当妮", "小林制药", "舒酸定", "curaprox", "boka",
        }
    ),
    "meat": frozenset(
        {
            "圣农", "泰森", "正大", "凤祥", "优形", "春雪", "上鲜", "大成", "大希地", "科尔沁",
            "恒都", "皓月", "小肥羊", "草原宏宝", "伊赛", "大庄园", "西贝", "双汇", "美好",
            "尊乐", "本味鲜物", "东方甄选", "麦当劳", "肯德基自在厨房", "东来顺", "龙大", "金锣",
            "雨润", "温氏", "得利斯",
        }
    ),
    "dairy": frozenset(
        {
            "伊利", "蒙牛", "光明", "三元", "认养一头牛", "简爱", "卡士", "君乐宝", "悦鲜活",
            "卫岗", "新希望", "欧亚", "天润", "花园", "德亚", "纽仕兰", "兰雀", "艾恩摩尔",
            "特仑苏", "每日鲜语", "安慕希", "莫斯利安", "优倍", "纯甄", "畅轻", "冠益乳",
            "现代牧业", "圣牧", "致优", "如实", "畅优", "简醇", "纯享", "完达山", "辉山",
            "燕塘", "晨光", "风行", "香满楼", "银桥", "夏进", "长富", "菊乐", "海河", "佳宝",
            "得益", "皇氏", "北海牧场", "乐纯", "和润", "吾岛", "味全", "维记", "西域春",
            "麦趣尔", "雪兰", "蝶泉", "华西", "琴牌", "优酸乳", "真果粒", "酸酸乳", "舒化",
            "植选", "a2", "weidendorf", "theland", "laciate", "avonmore", "arla", "oldenburger",
            "muh", "devondale", "anchor", "lactel", "president", "vecozuivel", "pauls", "valio",
            "mlekovita", "emmi", "pascual", "甘蒂牧场", "延世", "爱氏晨曦", "欧德堡", "牧牌",
            "德运", "安佳", "兰特", "总统", "乐荷", "保利", "蔚优", "艾美", "帕斯卡", "纽麦福",
        }
    ),
}
_VERIFIED_BRAND_ALIASES: dict[str, str] = {
    "五梁红": "五粱红",
    "tempo": "得宝",
    "tyson": "泰森",
    "weidendorf": "德亚",
    "theland": "纽仕兰",
    "laciate": "兰雀",
    "avonmore": "艾恩摩尔",
    "arla": "爱氏晨曦",
    "oldenburger": "欧德堡",
    "muh": "牧牌",
    "devondale": "德运",
    "anchor": "安佳",
    "lactel": "兰特",
    "president": "总统",
    "pauls": "保利",
    "valio": "蔚优",
    "emmi": "艾美",
    "pascual": "帕斯卡",
    # v1.1.11 grain / baking-flour aliases
    "金像牌": "金像",
    "日清": "日清制粉",
    "nisshin": "日清制粉",
    "山茶花": "日清制粉",
    "紫罗兰": "日清制粉",
    "nippn": "日本制粉",
    "凯瑟琳": "日本制粉",
    "鸟越": "鸟越制粉",
    "torigoe": "鸟越制粉",
    "江别": "江别制粉",
    "viron": "维荣",
    "moulins bourgeois": "莫比",
    "bourgeois": "莫比",
    "gmp": "巴黎大磨坊",
    "grands moulins de paris": "巴黎大磨坊",
    "moulins d'antoine": "安东磨坊",
    "antoine": "安东磨坊",
    "makfa": "马克发",
    "aleika": "艾利客",
    # v1.1.11 breakfast aliases
    "bibigo": "必品阁",
    "利口福": "广州酒家",
}
_CATEGORY_HEAD_GROUP = (
    ("米-", "grain"), ("面粉-", "grain"), ("油-", "grain"), ("调味-", "grain"),
    ("面点-", "breakfast"), ("烘焙-", "breakfast"),
    ("纸品-", "paper"),
    ("进口-", "import"),
    ("冻肉-", "meat"), ("半成品-", "meat"),
    ("乳品-", "dairy"),
)


def _norm_brand_key(value: Any) -> str:
    text = unicodedata.normalize("NFKC", str(value or "")).casefold().strip()
    text = re.sub(r"\s+", " ", text)
    return _VERIFIED_BRAND_ALIASES.get(text, text)


def _resolve_brand_context(
    rules: Any = None,
    custom_categories: Any = None,
    category_allowed_brands: Any = None,
    brand_aliases: Any = None,
) -> tuple[dict[str, dict[str, Any]], dict[str, list[str]], dict[str, list[str]]]:
    if rules is not None:
        if custom_categories is None:
            custom_categories = getattr(rules, "custom_categories", {}) or {}
        if category_allowed_brands is None:
            category_allowed_brands = getattr(rules, "category_allowed_brands", {}) or {}
        if brand_aliases is None:
            brand_aliases = getattr(rules, "brand_aliases", {}) or {}
    return (
        valid_custom_categories(custom_categories),
        category_allowed_brands if isinstance(category_allowed_brands, dict) else {},
        brand_aliases if isinstance(brand_aliases, dict) else {},
    )


def _brand_matches_set(brand: Any, brands: frozenset[str]) -> bool:
    key = _norm_brand_key(brand)
    if not key:
        return False
    if key in brands:
        return True
    tokens: list[str] = list(brands)
    for alias, canonical in _VERIFIED_BRAND_ALIASES.items():
        if canonical in brands:
            tokens.append(alias)
    return brand_field_matches_tokens(tuple(tokens), key)


def is_verified_head_brand(
    brand: Any,
    category: Any = "",
    rules: Any = None,
    *,
    custom_categories: Any = None,
    category_allowed_brands: Any = None,
    brand_aliases: Any = None,
    title: str | None = None,
) -> bool:
    """Per-category head-brand verification; custom categories use their own whitelist only."""
    key = _norm_brand_key(brand)
    if not key:
        return False
    rules_obj = rules if (rules is not None and not isinstance(rules, dict)) else None
    if isinstance(rules, dict) and not hasattr(rules, "category_allowed_brands"):
        if custom_categories is None and rules and all(
            isinstance(v, dict) for v in rules.values()
        ):
            custom_categories = rules
        elif category_allowed_brands is None:
            category_allowed_brands = rules
        rules = None
    custom_map, allowed_map, aliases = _resolve_brand_context(
        rules, custom_categories, category_allowed_brands, brand_aliases
    )
    cat = str(category or "").strip()
    if cat:
        if cat in custom_map:
            bound = evaluate_series_brand_access(
                category=cat,
                brand=brand,
                title=title,
                custom_categories=custom_map,
                category_allowed_brands=allowed_map,
                brand_aliases=aliases,
                category_blocked_terms=(
                    getattr(rules_obj, "category_blocked_terms", None)
                    if rules_obj is not None
                    else None
                ),
                negation_prefixes=(
                    getattr(rules_obj, "negation_prefixes", None)
                    if rules_obj is not None
                    else None
                ),
            )
            if bound is not None:
                return bool(bound)
        if cat in BUILTIN_CATEGORY_SET or cat in custom_map:
            # Strict per-category whitelist hit is authoritative for BOTH builtins
            # and registered custom categories (no custom required).
            if is_whitelisted_brand_for_category(
                brand,
                cat,
                category_allowed_brands=allowed_map,
                brand_aliases=aliases,
                custom_categories=custom_map,
            ):
                return True
        if cat in BUILTIN_CATEGORY_SET:
            group = ""
            for prefix, name in _CATEGORY_HEAD_GROUP:
                if cat.startswith(prefix):
                    group = name
                    break
            if not group:
                return False
            return _brand_matches_set(brand, _HEAD_BRAND_SETS.get(group, frozenset()))
        if cat in custom_map:
            return False
        return False
    # Only an empty category may search all built-in groups (never custom whitelists).
    return any(_brand_matches_set(brand, brands) for brands in _HEAD_BRAND_SETS.values())


def verified_brand_tier(
    analysis_or_brand: Any,
    category: Any = "",
    declared_tier: Any = None,
    rules: Any = None,
    *,
    custom_categories: Any = None,
    category_allowed_brands: Any = None,
    brand_aliases: Any = None,
    title: str | None = None,
) -> str:
    """Return safe brand tier: strict per-category whitelist hit promotes to 'head'."""
    rules_obj = rules if (rules is not None and not isinstance(rules, dict)) else None
    if isinstance(rules, dict) and not hasattr(rules, "category_allowed_brands"):
        if custom_categories is None and rules and all(
            isinstance(v, dict) for v in rules.values()
        ):
            custom_categories = rules
        elif category_allowed_brands is None:
            category_allowed_brands = rules
        rules = None
    if not isinstance(analysis_or_brand, str) and (
        isinstance(analysis_or_brand, dict) or hasattr(analysis_or_brand, "brand") or hasattr(analysis_or_brand, "brand_tier")
    ):
        brand = (
            analysis_or_brand.get("brand", "") if isinstance(analysis_or_brand, dict)
            else getattr(analysis_or_brand, "brand", "")
        )
        if declared_tier is None:
            declared = (
                analysis_or_brand.get("brand_tier", "unknown") if isinstance(analysis_or_brand, dict)
                else getattr(analysis_or_brand, "brand_tier", "unknown")
            )
        else:
            declared = declared_tier
    else:
        brand = str(analysis_or_brand or "")
        declared = declared_tier
    custom_map, allowed_map, aliases = _resolve_brand_context(
        rules, custom_categories, category_allowed_brands, brand_aliases
    )
    cat = str(category or "").strip()
    if cat in custom_map:
        bound = evaluate_series_brand_access(
            category=cat,
            brand=brand,
            title=title,
            custom_categories=custom_map,
            category_allowed_brands=allowed_map,
            brand_aliases=aliases,
            category_blocked_terms=(
                getattr(rules_obj, "category_blocked_terms", None)
                if rules_obj is not None
                else None
            ),
            negation_prefixes=(
                getattr(rules_obj, "negation_prefixes", None)
                if rules_obj is not None
                else None
            ),
        )
        if bound is not None:
            return "head" if bound else "other"
    # Whitelist promotion is checked before any raw declared tier can block it.
    if cat and is_whitelisted_brand_for_category(
        brand,
        cat,
        category_allowed_brands=allowed_map,
        brand_aliases=aliases,
        custom_categories=custom_map,
    ):
        return "head"
    tier = str(declared or "").strip().lower() if declared is not None else ""
    verified_builtin = is_verified_head_brand(
        brand,
        cat,
        custom_categories=custom_map,
        category_allowed_brands=allowed_map,
        brand_aliases=aliases,
        title=title,
    )
    if not tier:
        return "head" if verified_builtin else "other"
    if tier == "head" and not verified_builtin:
        return "other"
    return tier


def has_explicit_history_low(history_low: Any) -> bool:
    return bool(_EXPLICIT_LOW_RE.search(str(history_low or "")))


def quote_baseline(calc: CalcResult, cold_start_baselines, custom_map) -> float | None:
    """Resolve the same unit and processing rules for scoring and public delivery."""
    calc_flags = list(getattr(calc, "risk_flags", []) or [])
    processed_quote = (
        PROCESSED_MEAT_RISK_FLAG in calc_flags
        or PROCESSED_MEAT_MARKER in str(getattr(calc, "product_key", "") or "")
    )
    return (
        cold_start_baseline_for(
            calc.category, calc.standard_unit_label, cold_start_baselines,
            processed=processed_quote, custom_categories=custom_map,
        )
        if cold_start_baselines is not None
        else None
    )


def classify_alert(
    *,
    calc: CalcResult,
    benchmark: BenchmarkSnapshot,
    analysis: Any,
    history_low: str,
    has_personal_purchase: bool = False,
    category_mode: str = "normal",
    cold_start_baselines: dict[str, float] | None = None,
    rules: Any = None,
    custom_categories: Any = None,
    category_allowed_brands: Any = None,
    brand_aliases: Any = None,
    title: str | None = None,
) -> AlertClassification:
    """Tier the quote via 3 layers + Phase 3.1 category mode (low/muted/normal).

    1) exact same-product local ledger with >=3 completed days (unchanged strict logic);
    2) same category + head brand tier local cohort (>=3 completed days, <=85% median);
    3) one-time cold-start baseline fallback only when both local layers have <3 days
       and the caller explicitly passed ``cold_start_baselines`` (default None keeps all
       legacy no-baseline cold-start behavior/assertions untouched). Layers 2/3 can only
       yield normal (never hot) and never claim a new low.
    """
    category_mode = str(category_mode or "normal").strip().lower()
    if not calc.ok or not calc.ledger_eligible or calc.display_only or not calc.order_total_known:
        return AlertClassification(tier=None)

    eff = float(calc.effective_unit_price)
    size_sensitive = _is_size_sensitive(calc)
    size_missing = bool(size_sensitive and not calc.tissue_size)
    brand_name = str(getattr(analysis, "brand", "") or "")
    category_name = str(getattr(calc, "category", "") or getattr(analysis, "category", "") or "")
    custom_map, allowed_map, alias_map = _resolve_brand_context(
        rules, custom_categories, category_allowed_brands, brand_aliases
    )
    is_head = (
        verified_brand_tier(
            brand_name,
            category_name,
            declared_tier=str(getattr(analysis, "brand_tier", "unknown") or "unknown"),
            rules=rules,
            custom_categories=custom_map,
            category_allowed_brands=allowed_map,
            brand_aliases=alias_map,
            title=title,
        )
        == "head"
    )
    days = int(benchmark.local_days or 0)
    prior_min = benchmark.local_min_unit
    median = benchmark.median_unit
    cohort_days = int(getattr(benchmark, "cohort_days", 0) or 0)
    cohort_median = getattr(benchmark, "cohort_median_unit", None)
    if cohort_median is not None:
        try:
            cohort_median = float(cohort_median)
        except (TypeError, ValueError):
            cohort_median = None
    if cohort_median is not None and (not math.isfinite(cohort_median) or cohort_median <= 0):
        cohort_median = None
    baseline_unit = quote_baseline(calc, cold_start_baselines, custom_map)
    exact_ready = days >= COLD_START_MIN_DAYS
    layer3_allowed = (not exact_ready) and cohort_days < COLD_START_MIN_DAYS
    baseline_triggers = bool(
        layer3_allowed
        and is_head
        and baseline_unit is not None
        and eff < float(baseline_unit)
    )

    # Size-sensitive tissue paper: unknown size is its own bucket and never mixes with
    # S/M/L history; existing guard stays intact. The ONLY exception is the v1.1.4 layer-3
    # head-brand cold baseline (strictly below threshold), still never claims a new low
    # and adds an explicit "size missing, verify" warning on the card.
    if size_missing:
        if baseline_triggers:
            reasons = ["cold_start_baseline_missing_size"]
            tier = "normal"
            if category_mode == "muted":
                tier = None
                reasons.append("category_muted")
            return AlertClassification(
                tier=tier,
                reasons=reasons,
                size_missing_no_new_low=True,
                below_avg_pct=None,
                new_low=False,
                prior_min_unit=prior_min,
                median_unit=None,
                comparison_source="cold_baseline",
                cold_baseline_unit=float(baseline_unit) if baseline_unit is not None else None,
                cohort_days=cohort_days,
                cohort_median_unit=cohort_median if cohort_days >= COLD_START_MIN_DAYS else None,
                size_missing_warning=True,
            )
        return AlertClassification(
            tier=None,
            reasons=["size_missing_no_new_low"],
            size_missing_no_new_low=True,
        )

    if not exact_ready:
        # Layer 2: same category + head brand tier local cohort (completed days only).
        if cohort_days >= COLD_START_MIN_DAYS and cohort_median is not None:
            if is_head and eff <= cohort_median * COHORT_DROP_RATIO + 1e-9:
                reasons = ["below_cohort_median_15"]
                tier = "normal"
                if category_mode == "muted":
                    tier = None
                    reasons.append("category_muted")
                return AlertClassification(
                    tier=tier,
                    reasons=reasons,
                    size_missing_no_new_low=False,
                    below_avg_pct=None,
                    new_low=False,
                    prior_min_unit=None,
                    median_unit=cohort_median,
                    comparison_source="local_cohort",
                    cohort_days=cohort_days,
                    cohort_median_unit=cohort_median,
                )
            # Layer 2 cohort exists but did not reach the 15% threshold: legacy cold signals
            # (history_low / external ID verdict) must not fire; only truly cold quotes
            # (local_days < 3 AND cohort_days < 3) keep those signals.
            return AlertClassification(
                tier=None,
                reasons=[],
                size_missing_no_new_low=False,
                below_avg_pct=None,
                new_low=False,
                prior_min_unit=prior_min,
                median_unit=cohort_median,
                comparison_source="local_cohort",
                cohort_days=cohort_days,
                cohort_median_unit=cohort_median,
            )
        # Layer 3 (cold-start common-sense baseline) + legacy cold signals (truly cold only).
        if baseline_triggers:
            reasons = ["cold_start_baseline"]
        else:
            reasons = []
            xmode = benchmark.xianbao_mode
            if not xmode and isinstance(benchmark.xianbao, dict):
                xmode = benchmark.xianbao.get("mode")
            verdict = benchmark.xianbao_verdict
            if not verdict and isinstance(benchmark.xianbao, dict) and xmode == "id":
                verdict = benchmark.xianbao.get("verdict")
            # 1) Explicit history_low annotation in the source text
            if has_explicit_history_low(history_low):
                reasons.append("cold_history_low")
            # 2) Precise article-ID external verdict only (title fuzzy/group candidates forbidden)
            if xmode == "id" and verdict in {"best", "near", "good"}:
                reasons.append("cold_xianbao_id_positive")
            # 3) Future personal purchase basis hook (Phase 3.1)
            if has_personal_purchase:
                reasons.append("cold_personal_purchase")
        tier = "normal" if reasons else None
        if tier == "normal" and category_mode == "muted":
            tier = None
            reasons = [*reasons, "category_muted"]
        return AlertClassification(
            tier=tier,
            reasons=reasons,
            below_avg_pct=None,
            new_low=False,
            prior_min_unit=prior_min,
            median_unit=median,
            comparison_source="cold_baseline" if baseline_triggers else None,
            cold_baseline_unit=float(baseline_unit) if baseline_triggers and baseline_unit is not None else None,
            cohort_days=cohort_days,
            cohort_median_unit=cohort_median if cohort_days >= COLD_START_MIN_DAYS else None,
        )

    # >= 3 completed comparable days
    if median is None or median <= 0:
        return AlertClassification(tier=None, prior_min_unit=prior_min, median_unit=median)

    below_ratio = (median - eff) / median
    below_pct = round(below_ratio * 100.0, 1)
    new_low = prior_min is not None and eff < float(prior_min) - 1e-9
    below_min_pct = None
    if prior_min is not None and float(prior_min) > 0:
        below_min_pct = round((float(prior_min) - eff) / float(prior_min) * 100.0, 1)

    below_median_20 = eff <= median * 0.80 + 1e-9
    below_prior_min_5 = (
        prior_min is not None
        and float(prior_min) > 0
        and eff <= float(prior_min) * 0.95 + 1e-9
    )
    complete = bool(calc.ok and calc.ledger_eligible and calc.order_total_known and not calc.display_only)

    if below_median_20 and below_prior_min_5 and complete:
        reasons = ["below_median_20", "below_prior_min_5"]
        if new_low:
            reasons.append("new_low")
        tier = "hot"
    elif eff <= median * 0.90 + 1e-9:
        reasons = ["below_median_10"]
        if new_low:
            reasons.append("new_low")
        tier = "normal"
    else:
        tier = None
        reasons = []

    if category_mode == "muted" and tier == "normal":
        # 整类静音常规好价；真正的破底漏价（hot）仍然保留。
        tier = None
        reasons = [*reasons, "category_muted"]
    elif category_mode == "low" and tier is None and eff <= median * 1.02 + 1e-9:
        # 缺货档：达到或接近近90天均价即放宽推送（常规好价）。
        tier = "normal"
        reasons = ["category_low_relaxed"]

    return AlertClassification(
        tier=tier,
        reasons=reasons,
        size_missing_no_new_low=False,
        below_avg_pct=below_pct,
        new_low=new_low,
        prior_min_unit=prior_min,
        median_unit=median,
        below_min_pct=below_min_pct,
        comparison_source="local_exact",
    )


def append_price_history_quote(
    db_path: str,
    *,
    calc: CalcResult,
    analysis: Any,
    deal: Any,
    now: int,
    event_id: int | None = None,
    conn: Any = None,
    rules: Any = None,
    custom_categories: Any = None,
    category_allowed_brands: Any = None,
    brand_aliases: Any = None,
) -> tuple[str, int | None]:
    """Append one immutable quote snapshot. Returns (action, inserted_price_history_id).

    ``event_id`` provides idempotent replay protection via the partial unique index
    ``idx_ph_event_id``; legacy/manual rows keep NULL. When ``conn`` is supplied the
    caller owns the surrounding transaction and any exception propagates upward.
    """
    if not calc.ok or not calc.order_total_known or not calc.ledger_eligible or calc.display_only:
        return "skipped_not_eligible", None
    custom_map, allowed_map, alias_map = _resolve_brand_context(
        rules, custom_categories, category_allowed_brands, brand_aliases
    )
    deal_title = str(getattr(deal, "title", "") or "")
    brand_tier = verified_brand_tier(
        analysis,
        calc.category or str(getattr(analysis, "category", "") or ""),
        str(getattr(analysis, "brand_tier", "unknown") or "unknown"),
        rules=rules,
        custom_categories=custom_map,
        category_allowed_brands=allowed_map,
        brand_aliases=alias_map,
        title=deal_title,
    )
    platform = str(getattr(analysis, "platform", "") or "")
    rebate_desc = str(getattr(analysis, "rebate_desc", "") or "")
    rebate = float(calc.rebate_value or 0.0)
    total_amount_text = f"实付{calc.cash_total:.2f}元"
    if rebate > 0:
        total_amount_text += f"，返{rebate:.2f}元{rebate_desc or '返利'}"
        total_amount_text += f"，返后{calc.effective_total:.2f}元"
    elif calc.points_text:
        total_amount_text += f"，另返{calc.points_text}(未折现)"
    custom_cfg = (
        custom_category_config(calc.category, custom_map)
        if calc.category not in CONTROLLED_CATEGORIES
        else None
    )
    if custom_cfg is not None:
        if bool(custom_cfg.get("import_only", False)):
            if getattr(calc, "is_import_verified", False):
                is_import = 1
            else:
                ok_import, _why = validate_import_evidence(
                    analysis,
                    str(getattr(deal, "title", "") or ""),
                    str(getattr(deal, "summary", "") or ""),
                )
                is_import = 1 if ok_import else 0
        else:
            is_import = 0
    else:
        is_import = (
            1
            if calc.category.startswith("进口-")
            and getattr(analysis, "is_genuine_import", False) is True
            else 0
        )
    evidence_json = json.dumps(calc.evidence_quotes, ensure_ascii=False)
    source_url = str(getattr(deal, "url", "") or "")
    xianbao_post_id = extract_xianbao_article_id(source_url)
    event_value = int(event_id) if event_id is not None else None

    def _insert(cx: Any) -> tuple[str, int | None]:
        if event_value is not None:
            existing = cx.execute(
                "SELECT id FROM price_history WHERE event_id = ? LIMIT 1", (event_value,)
            ).fetchone()
            if existing is not None:
                return "duplicate", int(existing[0] if not hasattr(existing, "keys") else existing["id"])
        cur = cx.execute(
            """
            INSERT INTO price_history (
                source, category, brand, product_key, brand_tier,
                cash_unit_price, effective_unit_price, standard_unit_label,
                total_standard_units, total_amount_text, platform, raw_title,
                is_deleted, created_at, tissue_size, tissue_layers, is_genuine_import,
                price_scope, rebate_scope, rebate_value, price_already_after_rebate,
                packs_per_item, buy_quantity, unit_spec_value, unit_spec_unit,
                cash_total_price, effective_total_price,
                cash_total_cents, rebate_cents, effective_total_cents,
                rebate_points_text, evidence_quotes, calc_version, source_url, xianbao_post_id,
                event_id
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                getattr(deal, "source", "") or "",
                calc.category,
                calc.brand,
                calc.product_key,
                brand_tier,
                calc.cash_unit_price,
                calc.effective_unit_price,
                calc.standard_unit_label,
                calc.total_standard_units,
                total_amount_text,
                platform,
                getattr(deal, "title", "") or "",
                int(now),
                calc.tissue_size,
                calc.tissue_layers,
                is_import,
                calc.price_scope,
                calc.rebate_scope,
                rebate,
                1 if calc.price_already_after_rebate else 0,
                calc.packs_per_item,
                calc.buy_quantity,
                calc.unit_spec_value,
                calc.unit_spec_unit,
                calc.cash_total,
                calc.effective_total,
                calc.cash_total_cents,
                calc.rebate_cents,
                calc.effective_total_cents,
                calc.points_text,
                evidence_json,
                CALC_VERSION,
                source_url,
                xianbao_post_id,
                event_value,
            ),
        )
        return "appended", int(cur.lastrowid)

    if conn is not None:
        return _insert(conn)
    with closing(connect(db_path)) as cx:
        try:
            cx.execute("BEGIN IMMEDIATE")
            action, price_id = _insert(cx)
            cx.execute("COMMIT")
            return action, price_id
        except Exception:
            try:
                cx.execute("ROLLBACK")
            except Exception:
                pass
            raise


def append_price_history(
    db_path: str,
    *,
    calc: CalcResult,
    analysis: Any,
    deal: Any,
    now: int,
) -> str:
    """Backward-compatible wrapper returning only the ledger action string."""
    action, _quote_id = append_price_history_quote(db_path, calc=calc, analysis=analysis, deal=deal, now=now)
    return action


def upsert_price_history(
    db_path: str,
    *,
    calc: CalcResult,
    analysis: Any,
    deal: Any,
    now: int,
) -> str:
    """Backward-compatible name; Phase 2.1 semantics are append-only (returns 'appended')."""
    return append_price_history(db_path, calc=calc, analysis=analysis, deal=deal, now=now)


# ---------------------------------------------------------------------------
# Business cooldown (alert_dedup prefix deal: / spec:)
# ---------------------------------------------------------------------------
def deal_alert_key(calc: CalcResult) -> str:
    raw = "|".join(
        [
            calc.category,
            calc.brand.casefold(),
            calc.product_key,
            calc.standard_unit_label,
            calc.tissue_size or "",
        ]
    )
    return "deal:" + hashlib.sha256(raw.encode("utf-8")).hexdigest()[:40]


def spec_warning_key(calc: CalcResult, deal: Any) -> str:
    """Same-product key preferred; fall back to source + article/title fingerprint."""
    if calc.brand and calc.product_key and calc.category:
        return "spec:" + deal_alert_key(calc)[5:]
    source = str(getattr(deal, "source", "") or "")
    url = str(getattr(deal, "url", "") or "")
    match = _ARTICLE_ID_RE.search(url)
    if match:
        identity = f"article:{match.group(1)}"
    else:
        identity = normalize_field_text(getattr(deal, "title", "") or "") or normalize_field_text(
            getattr(deal, "summary", "") or ""
        )
    raw = f"{source}|{identity}"
    return "spec:" + hashlib.sha256(raw.encode("utf-8")).hexdigest()[:40]


def check_deal_cooldown(db_path: str, deal_key: str, effective_unit_price: float, now: int) -> bool:
    """Return True if push is allowed under the 12h delivery cooldown / >=5% deal drop rule."""
    with closing(connect(db_path)) as conn:
        row = conn.execute(
            "SELECT last_unit_price, last_pushed_at FROM alert_dedup WHERE dedup_key = ?",
            (deal_key,),
        ).fetchone()
    if row is None:
        return True
    elapsed = int(now) - int(row["last_pushed_at"])
    if elapsed >= DEAL_ALERT_COOLDOWN_SECONDS:
        return True
    if str(deal_key).startswith(("spec:", "ref:")):
        # Spec-incomplete / reference-only alerts never allow a price-drop bypass.
        return False
    last_price = row["last_unit_price"]
    if last_price is None or float(last_price) <= 0:
        return False
    return float(effective_unit_price) <= float(last_price) * DEAL_ALERT_DROP_RATIO + 1e-9


def record_deal_alert(db_path: str, deal_key: str, effective_unit_price: float, now: int) -> None:
    """Only called on confirmed delivery (or tests) — never at enqueue time."""
    with closing(connect(db_path)) as conn:
        conn.execute(
            """
            INSERT INTO alert_dedup (dedup_key, last_unit_price, last_pushed_at)
            VALUES (?, ?, ?)
            ON CONFLICT(dedup_key) DO UPDATE SET
                last_unit_price = excluded.last_unit_price,
                last_pushed_at = excluded.last_pushed_at
            """,
            (deal_key, float(effective_unit_price), int(now)),
        )
