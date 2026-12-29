"""Local prefilter + precision gates for Phase 2.

Design (validated against 470 real samples):
  * Fingerprint: exact-repost SHA-256 over per-field normalized
    title / content / summary / price_raw (preserves decimals, multiplication, units).
  * Whitelist / category hint / brand alias: scan **title only** (no more false
    tags from category_raw like 食品饮料 -> 酒水酒饮 or summary paths like 纸品湿巾 -> 湿巾).
  * Hard blacklist: scan **title + summary** with per-occurrence negation prefixes.
  * Dynamic global blocklist (SQLite dynamic_blocklist): checked before everything
    else on title + summary, takes effect immediately without restart.
  * Precision gates before DeepSeek: no-price chat posts, non-target/small-spec
    blocklist, paper reliable-brand gate, wash/toothpaste import-only gate.
"""
from __future__ import annotations

import functools
import hashlib
import json
import re
import unicodedata
from collections.abc import Iterable
from dataclasses import dataclass, field
from decimal import Decimal, InvalidOperation

from app.categories import CONTROLLED_CATEGORIES, valid_custom_categories
from app.config import RuleSet
from app.models import RawDeal

DEDUP_PREFIX = "raw:"

# http(s) URLs (including short links such as https://u.jd.com/xxxx, https://m.tb.cn/xxxx)
_URL_RE = re.compile(r"https?://[^\s<>\"'，。；：！？、）】]+", re.IGNORECASE)
# Bare short-link tokens that occasionally appear without a scheme.
_BARE_SHORTLINK_RE = re.compile(
    r"(?<![A-Za-z0-9])(?:[A-Za-z0-9-]+\.)*(?:tb\.cn|t\.cn|jd\.com|u\.jd\.com|pinduoduo\.com|yangkeduo\.com)"
    r"/[A-Za-z0-9._~:/?#\[\]@!$&'()*+,;=%-]+",
    re.IGNORECASE,
)
# Quantity multiplication: 500gx2 / 500g x 2 / 500克×2 / 250ml*24 / 2x500g -> '<prefix>*<digits>'
_MULT_X_RE = re.compile(r"(\d(?:\s*[a-z]{0,6}|[\u4e00-\u9fff]{0,4})?)\s*[x*]\s*(?=\d)")
_MULT_SYMBOL_TRANSLATION = str.maketrans({"×": "*", "✕": "*", "✖": "*", "╳": "*"})

# Characters that carry numeric meaning and must survive fingerprint normalization.
_FINGERPRINT_KEEP_SYMBOLS = frozenset(".*/+-%~")
# Punctuation/whitespace stripped from the immediate prefix before a blacklist hit.
_PREFIX_TRAILING_JUNK = " \t\r\n\u3000，,。.、；;：:！!？?\"'“”‘’（）()[]【】《》<>"
_DAIRY_WEAK_ORIGINS = (
    "进口奶源", "澳洲奶源", "新西兰奶源", "欧洲奶源", "荷兰奶源", "国外奶源", "海外奶源", "进口菌种",
)
_DAIRY_BREAD_TERMS = (
    "面包", "吐司", "餐包", "欧包", "可颂", "牛角包", "手撕包", "贝果",
    "馒头", "花卷", "包子", "手抓饼", "汤圆",
)
_AIR_FRYER_FOOD_WORDS = (
    "鸡", "肉", "肠", "排", "块", "米花", "翅", "爪", "腿", "胸", "牛", "羊", "虾",
    "饺", "包", "饼", "半成品", "食材", "速冻", "冷冻",
)
# v1.1.11: baking-flour exemption for gate_blocklist bread/toast keywords.
# Deliberately excludes bare '高筋'/'全麦' so 面包机/面包糠/高筋面粉零食 cannot slip through.
_FLOUR_CLUE_TERMS = (
    "面粉", "面包粉", "吐司粉", "面包专用粉", "吐司专用粉", "面包用粉", "吐司用粉",
    "高筋粉", "低筋粉", "中筋粉", "烘焙粉", "烘焙用粉", "全麦粉", "小麦粉", "黑麦粉",
    "法粉", "蛋糕粉", "饺子粉", "馒头粉", "制粉", "磨坊",
)
_FLOUR_GRADE_RE = re.compile(r"(?<![a-z0-9])t(?:45|55|65|80|110|150)(?![a-z0-9])")

# Explicit price signal when price_raw is empty (e.g. "9.9元", "3块", "¥19.9").
_PRICE_SIGNAL_RE = re.compile(r"[¥￥]\s*\d+(?:\.\d+)?|\d+(?:\.\d+)?\s*(?:元|块钱|块)")
# Multi-item price expressions with empty price_raw: "3件29", "拍3件29.9", "任选3袋29", "29.9/3件".
# The trailing lookahead avoids reading unit/spec numbers (e.g. 3件5折 / 3包100抽) as money.
_MULTI_PRICE_RE = re.compile(
    r"(?:拍|任选|任挑|任买|买|选|挑)?\s*\d{1,3}\s*(?:件|包|袋|盒|瓶|罐|提|箱|组|个|支|桶)"
    r"\s*(?:只要|仅需|仅|共|到手|折合|一起|打包)?\s*[¥￥]?\s*\d+(?:\.\d+)?"
    r"(?!\s*(?:折|层|抽|克|g\b|ml\b|kg\b|斤|升|L\b|%|片|卷|颗|粒|厘米|cm\b|mm\b|包(?!邮)|袋|盒|瓶|罐|提|箱|件))"
    r"|(?<![\d.])\d+(?:\.\d+)?\s*/\s*\d{1,3}\s*(?:件|包|袋|盒|瓶|罐|提|箱|组|个)"
)
# Paper-bucket fingerprint in titles even when the word 抽纸/卷纸 is absent (e.g. "100抽×16包").
_PAPER_SPEC_RE = re.compile(r"\d+\s*(?:抽|卷)")
# Small-spec words only apply inside paper/wipes/wash buckets (never to food tubs like 迷你小馒头).
_SCOPED_SMALL_SPEC_WORDS = frozenset({"便携", "迷你", "旅行装", "随身装"})
_SMALL_SPEC_BUCKET_EXTRA: tuple[str, ...] = (
    "湿巾",
    "棉柔巾",
    "洗脸巾",
    "湿厕纸",
    "厨房纸",
    "纸巾",
    "卷纸",
    "抽纸",
    "卫生纸",
    "乳霜纸",
    "云柔巾",
    "洗衣",
    "洗发",
    "沐浴",
    "护发",
    "洗手液",
    "洗洁精",
    "柔顺剂",
    "香皂",
    "牙膏",
    "凝珠",
)


def normalize_field_text(text: object) -> str:
    """Normalize one text field while preserving decimals, multiplication and units."""
    if not text:
        return ""
    normalized = unicodedata.normalize("NFKC", str(text)).lower()
    normalized = _URL_RE.sub(" ", normalized)
    normalized = _BARE_SHORTLINK_RE.sub(" ", normalized)
    normalized = normalized.translate(_MULT_SYMBOL_TRANSLATION)
    normalized = _MULT_X_RE.sub(r"\1*", normalized)
    return "".join(
        ch for ch in normalized if ch.isalnum() or ch in _FINGERPRINT_KEEP_SYMBOLS
    )


def normalize_price_raw(price_raw: object) -> str:
    """Canonicalize a plain numeric price (29.90 / ￥29.9 / 29.9元 -> '29.9')."""
    raw = unicodedata.normalize("NFKC", str(price_raw or "")).strip().lower()
    if not raw:
        return ""
    candidate = raw.replace("￥", "").replace("¥", "")
    candidate = re.sub(r"[\s元块钱]+$", "", candidate)
    candidate = candidate.replace(",", "")
    try:
        dec = Decimal(candidate)
        if dec.is_finite():
            text = format(dec.normalize(), "f")
            return "0" if text == "-0" else text
    except (InvalidOperation, ValueError):
        pass
    return normalize_field_text(raw)


def clean_text_for_fingerprint(text: str) -> str:
    """Backward-compatible alias for normalize_field_text()."""
    return normalize_field_text(text)


def build_fingerprint_key(
    title: str,
    content: str,
    summary: str = "",
    price_raw: str = "",
    fallback_url: str = "",
) -> str:
    """Return exact-repost dedup key ``raw:<sha256>`` over four separate fields."""
    fields = {
        "title": normalize_field_text(title),
        "content": normalize_field_text(content),
        "summary": normalize_field_text(summary),
        "price": normalize_price_raw(price_raw),
    }
    if not any(fields.values()):
        fields["fallback_url"] = normalize_field_text(fallback_url) or "empty"
    material = json.dumps(fields, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return f"{DEDUP_PREFIX}{hashlib.sha256(material.encode('utf-8')).hexdigest()}"


@dataclass
class PrefilterResult:
    blacklist_hits: list[str] = field(default_factory=list)
    negated_hits: list[str] = field(default_factory=list)
    deferred_hits: list[str] = field(default_factory=list)
    whitelist_hits: list[str] = field(default_factory=list)
    brand_hits: list[str] = field(default_factory=list)
    category_hint: str = ""
    category_keyword: str = ""
    tag_summary: str = "none"

    @property
    def is_blacklisted(self) -> bool:
        return bool(self.blacklist_hits)


def _dedupe_keep_order(items: list[str]) -> list[str]:
    out: list[str] = []
    seen: set[str] = set()
    for item in items:
        if item and item not in seen:
            seen.add(item)
            out.append(item)
    return out


def _drop_subsumed(terms: list[str]) -> list[str]:
    """If both '新客' and '需新客' hit, keep only the longer specific term."""
    out: list[str] = []
    for term in terms:
        low = term.casefold()
        if any(term != other and low in other.casefold() for other in terms):
            continue
        out.append(term)
    return out


def _is_negated(text: str, start: int, negation_prefixes: list[str]) -> bool:
    """Check the immediate prefix of a single match (same field/line only)."""
    prefix = text[max(0, start - 8) : start]
    if "\n" in prefix:
        prefix = prefix.rsplit("\n", 1)[-1]
    prefix = prefix.rstrip(_PREFIX_TRAILING_JUNK)
    if not prefix:
        return False
    return any(prefix.endswith(token) for token in negation_prefixes if token)


def evaluate_blacklist(
    haystack: str, rules: RuleSet
) -> tuple[list[str], list[str], list[str]]:
    """Return (affirmative_hits, negated_hits, deferred_hits) per occurrence."""
    negation_prefixes = [p.casefold() for p in rules.negation_prefixes if p]
    affirmative_hits: list[str] = []
    negated_hits: list[str] = []
    deferred_hits: list[str] = []
    for term in rules.hard_blacklist:
        needle = term.casefold()
        if not needle:
            continue
        has_affirmative = False
        has_negated = False
        for match in re.finditer(re.escape(needle), haystack):
            if _is_negated(haystack, match.start(), negation_prefixes):
                has_negated = True
            else:
                has_affirmative = True
            if has_affirmative and has_negated:
                break
        if has_affirmative and has_negated:
            deferred_hits.append(term)
        elif has_affirmative:
            affirmative_hits.append(term)
        elif has_negated:
            negated_hits.append(term)
    # '新客' inside '需新客' should not produce duplicate hits
    affirmative_hits = _drop_subsumed(_dedupe_keep_order(affirmative_hits))
    negated_hits = _drop_subsumed(_dedupe_keep_order(negated_hits))
    deferred_hits = _dedupe_keep_order(deferred_hits)
    return affirmative_hits, negated_hits, deferred_hits


def _format_tag_summary(result: PrefilterResult) -> str:
    parts: list[str] = []
    if result.category_hint:
        cat = result.category_hint
        if result.category_keyword:
            cat = f"{cat}({result.category_keyword})"
        parts.append(f"cat={cat}")
    if result.brand_hits:
        parts.append("brand=" + ",".join(result.brand_hits[:4]))
    if result.whitelist_hits:
        parts.append("white=" + ",".join(result.whitelist_hits[:6]))
    if result.negated_hits:
        parts.append("negated=" + ",".join(result.negated_hits[:4]))
    if result.deferred_hits:
        parts.append("defer=" + ",".join(result.deferred_hits[:4]))
    return ";".join(parts) if parts else "none"


def evaluate(deal: RawDeal, rules: RuleSet) -> PrefilterResult:
    """Lightweight tagging: title-only for positive tags; title+summary for blacklist."""
    title_hay = (deal.title or "").casefold()
    blacklist_hay = "\n".join(part for part in (deal.title, deal.summary) if part).casefold()

    blacklist_hits: list[str] = []
    negated_hits: list[str] = []
    deferred_hits: list[str] = []
    if blacklist_hay:
        blacklist_hits, negated_hits, deferred_hits = evaluate_blacklist(blacklist_hay, rules)

    if not title_hay:
        result = PrefilterResult(
            blacklist_hits=blacklist_hits,
            negated_hits=negated_hits,
            deferred_hits=deferred_hits,
        )
        result.tag_summary = "none"
        return result

    whitelist_hits = _dedupe_keep_order(
        [term for term in rules.whitelist if term.casefold() in title_hay]
    )

    brand_hits: list[str] = []
    for canonical, aliases in rules.brand_aliases.items():
        candidates = [canonical, *aliases]
        if any(alias.casefold() in title_hay for alias in candidates if alias):
            brand_hits.append(canonical)
    brand_hits = _dedupe_keep_order(brand_hits)

    category_hint = ""
    category_keyword = ""
    for category, keywords in rules.category_hints.items():
        matched = next((kw for kw in keywords if kw and kw.casefold() in title_hay), "")
        if matched:
            category_hint = category
            category_keyword = matched
            break

    result = PrefilterResult(
        blacklist_hits=blacklist_hits,
        negated_hits=negated_hits,
        deferred_hits=deferred_hits,
        whitelist_hits=whitelist_hits,
        brand_hits=brand_hits,
        category_hint=category_hint,
        category_keyword=category_keyword,
    )
    result.tag_summary = _format_tag_summary(result)
    return result


# ---------------------------------------------------------------------------
# Local precision gates (run before DeepSeek; results recorded as dropped_gate)
# ---------------------------------------------------------------------------
def find_dynamic_block(title: str, summary: str, keywords: list[str]) -> str:
    """Return the first dynamic blocklist keyword found in title+summary."""
    hay = f"{title or ''}\n{summary or ''}".casefold()
    if not hay.strip():
        return ""
    for keyword in keywords:
        needle = (keyword or "").strip().casefold()
        if needle and needle in hay:
            return keyword.strip()
    return ""


def has_explicit_price(deal: RawDeal) -> bool:
    if str(deal.price_raw or "").strip():
        return True
    text = f"{deal.title or ''}\n{deal.summary or ''}"
    if _PRICE_SIGNAL_RE.search(text):
        return True
    # Empty price_raw but explicit multi-item price expression: 3件29 / 拍3件29.9 ...
    return bool(_MULTI_PRICE_RE.search(text))


def _is_small_spec_bucket(title_cf: str, rules: RuleSet) -> bool:
    """Paper / wet-wipes / wash buckets for scoped small-spec gate words."""
    buckets = [
        *rules.paper_keywords,
        *rules.wash_keywords,
        *_SMALL_SPEC_BUCKET_EXTRA,
    ]
    return any(kw and kw.casefold() in title_cf for kw in buckets)


# ---------------------------------------------------------------------------
# v1.1.11 unified brand-token matching (Stage 1 + Stage 2)
# ---------------------------------------------------------------------------
def normalize_brand_text(text: object) -> str:
    """NFKC + casefold + collapsed whitespace for brand-token matching."""
    if text is None:
        return ""
    normalized = unicodedata.normalize("NFKC", str(text)).casefold()
    return re.sub(r"\s+", " ", normalized).strip()


@functools.lru_cache(maxsize=1024)
def _compile_brand_patterns(normalized_tokens: tuple[str, ...]) -> tuple[re.Pattern[str], ...]:
    """Compile boundary-safe token regexes once per immutable normalized token tuple."""
    patterns: list[re.Pattern[str]] = []
    for token in normalized_tokens:
        parts = [part for part in token.split(" ") if part]
        if not parts:
            continue
        body = r"\s+".join(re.escape(part) for part in parts)
        first = token[0]
        last = token[-1]
        # Never use Python Unicode \b (it breaks around CJK). Only guard ASCII
        # alphanumeric edges so a2 rejects a200/ga2 while 得宝 still matches Tempo得宝.
        prefix = r"(?<![a-z0-9])" if (first.isascii() and first.isalnum()) else ""
        suffix = r"(?![a-z0-9])" if (last.isascii() and last.isalnum()) else ""
        patterns.append(re.compile(prefix + body + suffix))
    return tuple(patterns)


def brand_token_matches(token: str, text_cf: str) -> bool:
    """Return True if one brand token occurs in text with ASCII-safe boundaries."""
    normalized_token = normalize_brand_text(token)
    normalized_text = normalize_brand_text(text_cf)
    if not normalized_token or not normalized_text:
        return False
    patterns = _compile_brand_patterns((normalized_token,))
    return bool(patterns and patterns[0].search(normalized_text))


def any_brand_token_matches(tokens: tuple[str, ...], text_cf: str) -> bool:
    """Return True if any token matches text. Regex cache is keyed by token tuple."""
    if isinstance(tokens, str):
        tokens = (tokens,)
    normalized_text = normalize_brand_text(text_cf)
    if not normalized_text:
        return False
    normalized_tokens = tuple(
        dict.fromkeys(
            tok for tok in (normalize_brand_text(item) for item in (tokens or ())) if tok
        )
    )
    if not normalized_tokens:
        return False
    patterns = _compile_brand_patterns(normalized_tokens)
    return any(pattern.search(normalized_text) for pattern in patterns)


def expand_allowed_brand_tokens(
    brands: Iterable[str], brand_aliases: dict[str, list[str]]
) -> tuple[str, ...]:
    """Expand whitelist brands with aliases in the positive direction only.

    Aliases are looked up by case-insensitive key for each listed brand; we never
    reverse-scan alias values, so listing 胡姬花 can never pull in 金龙鱼.
    """
    if isinstance(brands, str):
        brand_values: list[object] = [brands]
    else:
        brand_values = list(brands or [])
    alias_map: dict[str, list[str]] = {}
    if isinstance(brand_aliases, dict):
        for canonical, aliases in brand_aliases.items():
            key = normalize_brand_text(canonical)
            if not key:
                continue
            if isinstance(aliases, str):
                aliases = [aliases]
            cleaned = [
                str(alias).strip()
                for alias in (aliases or [])
                if alias is not None and str(alias).strip()
            ]
            if cleaned:
                alias_map.setdefault(key, []).extend(cleaned)
    expanded: list[str] = []
    seen: set[str] = set()
    for raw in brand_values:
        if raw is None:
            continue
        brand = str(raw).strip()
        if not brand:
            continue
        candidates = [brand, *alias_map.get(normalize_brand_text(brand), [])]
        for candidate in candidates:
            text = str(candidate).strip()
            if not text:
                continue
            key = normalize_brand_text(text)
            if key and key not in seen:
                seen.add(key)
                expanded.append(text)
    return tuple(expanded)


def _has_flour_clue(title_cf: str) -> bool:
    normalized = unicodedata.normalize("NFKC", title_cf or "").casefold()
    if any(term in normalized for term in _FLOUR_CLUE_TERMS):
        return True
    return bool(_FLOUR_GRADE_RE.search(normalized))


# ---------------------------------------------------------------------------
# v1.1.12 strict brand-field matching / category whitelist head lookup
# ---------------------------------------------------------------------------
UNKNOWN_BRAND_VALUES = frozenset(
    {"", "unknown", "none", "null", "n/a", "na", "无", "未知", "其他"}
)
_BRAND_QUALIFIER_REJECT = (
    "平替", "高仿", "仿品", "仿冒", "山寨", "假冒", "假货", "同款", "替代", "副牌", "贴牌",
)
_BRAND_COMPANY_SUFFIX_RE = re.compile(
    r"(?:食品|公司|集团|实业|贸易|商贸|有限(?:公司)?|企业|工厂|国际)$"
)
_BRAND_FIELD_SEPARATORS_RE = re.compile(r"[\s·•/|+,_-]+")


def _tokens_cover_brand_field(normalized_tokens: tuple[str, ...], field: str) -> bool:
    """True when the brand field is fully composed of allowed tokens (plus separators)."""
    text = _BRAND_FIELD_SEPARATORS_RE.sub(" ", field).strip()
    if not text:
        return False
    n = len(text)
    reachable = [False] * (n + 1)
    reachable[0] = True
    for index in range(n):
        if not reachable[index]:
            continue
        if text[index] == " ":
            reachable[index + 1] = True
            continue
        for token in normalized_tokens:
            if token and text.startswith(token, index):
                reachable[index + len(token)] = True
    return reachable[n]


def brand_field_matches_tokens(expanded_tokens: tuple[str, ...], brand_value: Any) -> bool:
    """Strict actual-brand-field match with qualifier/company-suffix/number protections.

    Used for Stage-2 brand gating and head-brand verification. Title fallback, unknown
    brands, abbreviation fallback and cross-category lists are intentionally NOT handled
    here.
    """
    field = normalize_brand_text(brand_value)
    if not field:
        return False
    if any(bad in field for bad in _BRAND_QUALIFIER_REJECT):
        return False
    normalized_tokens = tuple(
        dict.fromkeys(t for t in (normalize_brand_text(x) for x in expanded_tokens) if t)
    )
    if not normalized_tokens:
        return False
    if field in normalized_tokens:
        return True
    if _BRAND_COMPANY_SUFFIX_RE.search(field):
        return False
    ascii_tokens = tuple(
        token for token in normalized_tokens if any(ch.isascii() and ch.isalnum() for ch in token)
    )
    if ascii_tokens and any_brand_token_matches(ascii_tokens, field):
        return True
    return _tokens_cover_brand_field(normalized_tokens, field)


def strict_whitelist_brand_tokens(rules: Any) -> tuple[str, ...]:
    """Aggregate Stage-1 strict whitelist tokens for valid categories only."""
    category_allowed = getattr(rules, "category_allowed_brands", {}) or {}
    valid_categories = set(CONTROLLED_CATEGORIES) | set(
        valid_custom_categories(getattr(rules, "custom_categories", {})).keys()
    )
    whitelist_brands: list[str] = []
    if isinstance(category_allowed, dict):
        for cat, brands in category_allowed.items():
            if str(cat or "").strip() not in valid_categories:
                continue
            if isinstance(brands, (list, tuple)):
                whitelist_brands.extend(
                    str(item) for item in brands if item is not None and str(item).strip()
                )
    for field_name in (
        "paper_allowed_brands",
        "kitchen_paper_allowed_brands",
        "dairy_import_brands",
        "wash_import_brands",
    ):
        values = getattr(rules, field_name, []) or []
        if isinstance(values, (list, tuple)):
            whitelist_brands.extend(
                str(item) for item in values if item is not None and str(item).strip()
            )
    return expand_allowed_brand_tokens(
        whitelist_brands, getattr(rules, "brand_aliases", {}) or {}
    )


def is_whitelisted_brand_for_category(
    brand: Any,
    category: Any = "",
    category_allowed_brands: dict[str, list[str]] | None = None,
    brand_aliases: dict[str, list[str]] | None = None,
    custom_categories: Any = None,
    rules: Any = None,
) -> bool:
    """Strict per-category brand whitelist check used for head-brand promotion.

    Only the current valid category's own ``category_allowed_brands`` plus positive
    aliases are accepted. Unknown brands, title-only/abbreviation fallbacks, other
    categories and paper/wash/dairy broad lists never promote a brand.
    """
    if (
        rules is None
        and category_allowed_brands is not None
        and not isinstance(category_allowed_brands, dict)
        and (
            hasattr(category_allowed_brands, "category_allowed_brands")
            or hasattr(category_allowed_brands, "brand_aliases")
        )
    ):
        rules = category_allowed_brands
        category_allowed_brands = None
    if rules is not None:
        if category_allowed_brands is None:
            category_allowed_brands = getattr(rules, "category_allowed_brands", {}) or {}
        if brand_aliases is None:
            brand_aliases = getattr(rules, "brand_aliases", {}) or {}
        if custom_categories is None:
            custom_categories = getattr(rules, "custom_categories", {}) or {}
    # Tolerate callers passing (category, brand, ...) positionally.
    if (
        isinstance(brand, str)
        and isinstance(category, str)
        and category_allowed_brands is not None
        and isinstance(category_allowed_brands, dict)
    ):
        custom_keys = set(valid_custom_categories(custom_categories).keys())
        known_cats = set(CONTROLLED_CATEGORIES) | custom_keys | {
            str(k).strip() for k in category_allowed_brands.keys()
        }
        if brand.strip() in known_cats and category.strip() not in known_cats:
            brand, category = category, brand
    cat = str(category or "").strip()
    custom_keys = set(valid_custom_categories(custom_categories).keys())
    if cat not in set(CONTROLLED_CATEGORIES) and cat not in custom_keys:
        return False
    if not isinstance(category_allowed_brands, dict):
        return False
    allowed = category_allowed_brands.get(cat)
    if not isinstance(allowed, (list, tuple)) or not allowed:
        return False
    brand_norm = normalize_brand_text(brand)
    if not brand_norm or brand_norm in UNKNOWN_BRAND_VALUES:
        return False
    tokens = expand_allowed_brand_tokens(allowed, brand_aliases or {})
    if not tokens:
        return False
    return brand_field_matches_tokens(tokens, brand_norm)


# v1.1.13: optional final spec-unit gate (hot-reloadable, default off).
_SPEC_UNIT_NUMERIC_RE = re.compile(
    r"(?<![A-Za-z0-9.])\d+(?:\.\d+)?\s*(?:kg|Kg|KG|kG|ml|mL|Ml|ML|g|L|l|"
    r"克|千克|公斤|斤|毫升|升|抽|颗|粒|卷)(?![A-Za-z])"
)
_SPEC_UNIT_CN_QTY_RE = re.compile(
    r"(?<![A-Za-z0-9])[一二两三四五六七八九十半]+\s*(?:斤|公斤|千克|升|克|毫升)"
)
_SPEC_UNIT_CUSTOM_PIECE_RE = re.compile(
    r"(?<![A-Za-z0-9.])\d+(?:\.\d+)?\s*(?:片|只|支|枚|把|条|根|颗|卷)(?![A-Za-z])"
)
_SPEC_UNIT_ORDER_PREFIX_RE = re.compile(r"(?:下单|拍|买|购|来|要|加购|抢)\s*$")


def _has_enabled_per_piece_custom(rules: RuleSet) -> bool:
    disabled = {
        str(c).strip() for c in (getattr(rules, "disabled_categories", []) or [])
    }
    custom = valid_custom_categories(getattr(rules, "custom_categories", {}) or {})
    for name, cfg in custom.items():
        if str(cfg.get("unit_mode") or "").strip() != "per_piece":
            continue
        if name and name not in disabled:
            return True
    return False


def _has_spec_unit_signal(deal: RawDeal, rules: RuleSet) -> bool:
    raw = f"{deal.title or ''}\n{deal.summary or ''}"
    text = unicodedata.normalize("NFKC", raw)
    text = _URL_RE.sub(" ", text)
    text = _BARE_SHORTLINK_RE.sub(" ", text)
    # Treat 500mlx24 / 1kg*2 as quantity multiplication, not a model suffix.
    text = re.sub(r"(?<=[0-9A-Za-z\u4e00-\u9fff])\s*[xX*]\s*(?=\d)", "×", text)
    if _SPEC_UNIT_NUMERIC_RE.search(text):
        return True
    if _SPEC_UNIT_CN_QTY_RE.search(text):
        return True
    if _has_enabled_per_piece_custom(rules):
        for match in _SPEC_UNIT_CUSTOM_PIECE_RE.finditer(text):
            prefix = text[max(0, match.start() - 8):match.start()]
            if _SPEC_UNIT_ORDER_PREFIX_RE.search(prefix):
                continue
            return True
    return False


def evaluate_gates(deal: RawDeal, rules: RuleSet) -> str | None:
    """Return a gate-failure reason (without ``gate:`` prefix) or None to pass.

    Title-only checks keep the gates precise and reproducible.
    """
    if not has_explicit_price(deal):
        return "no_price"

    title_cf = (deal.title or "").casefold()
    negation_prefixes = [p.casefold() for p in rules.negation_prefixes if p]

    gate_matches: list[tuple[str, int, int, bool]] = []
    for keyword in rules.gate_blocklist:
        needle = (keyword or "").strip().casefold()
        if not needle or needle not in title_cf:
            continue
        for match in re.finditer(re.escape(needle), title_cf):
            negated = _is_negated(title_cf, match.start(), negation_prefixes)
            gate_matches.append((keyword.strip(), match.start(), match.end(), negated))
    if gate_matches:
        for keyword, start, end, negated in gate_matches:
            if negated:
                continue
            # A short term (e.g. 配方奶粉/奶粉) inside an explicitly negated longer term
            # (e.g. 非婴幼儿配方奶粉) is also part of the negation.
            if any(
                other_negated
                and (o_end - o_start) > (end - start)
                and o_start <= start
                and end <= o_end
                for _k, o_start, o_end, other_negated in gate_matches
            ):
                continue
            if keyword == "奶酪" and "奶酪棒" not in title_cf and any(
                bread in title_cf
                for bread in ("面包", "吐司", "餐包", "欧包", "可颂", "牛角包", "手撕包", "贝果")
            ):
                # 奶酪面包/奶酪吐司等烘焙主商品不是非目标奶酪零食；奶酪棒仍由专属词拦截。
                continue
            if keyword == "空气炸锅" and any(word in title_cf for word in _AIR_FRYER_FOOD_WORDS):
                # 只拦空气炸锅家电；空气炸锅鸡块/烤肠等食材标题放行。
                continue
            if keyword in _SCOPED_SMALL_SPEC_WORDS and not _is_small_spec_bucket(title_cf, rules):
                # 迷你/便携/旅行装/随身装 only restrict paper/wipes/wash buckets;
                # food items like「迷你小馒头 1kg 9.9元」must pass.
                continue
            if keyword in {"面包", "吐司"} and _has_flour_clue(title_cf):
                # v1.1.11: baking flour (面包粉/吐司粉/T45-T150/磨坊 etc.) is not bakery food;
                # 面包机/面包糠 contain no flour clue and stay blocked.
                continue
            return f"blocklist:{keyword}"

    # v1.1.8 pure milk / yogurt strict original-import gate (only when rules enable it).
    if bool(getattr(rules, "dairy_import_only", False)):
        dairy_keywords = [k for k in (getattr(rules, "dairy_keywords", []) or []) if k]
        if any(str(k).strip().casefold() in title_cf for k in dairy_keywords):
            if not any(term in title_cf for term in _DAIRY_BREAD_TERMS):
                domestic = next(
                    (
                        b for b in (getattr(rules, "dairy_domestic_brands", []) or [])
                        if b and str(b).strip().casefold() in title_cf
                    ),
                    None,
                )
                if domestic:
                    return f"dairy_domestic_brand:{domestic}"
                cleaned = title_cf
                for weak in _DAIRY_WEAK_ORIGINS:
                    cleaned = cleaned.replace(weak.casefold(), " ")
                import_brand = next(
                    (
                        b for b in (getattr(rules, "dairy_import_brands", []) or [])
                        if b and str(b).strip().casefold() in cleaned
                    ),
                    None,
                )
                import_clue = next(
                    (
                        c for c in (getattr(rules, "dairy_import_clues", []) or [])
                        if c and str(c).strip().casefold() in cleaned
                    ),
                    None,
                )
                if not (import_brand or import_clue):
                    return "dairy_import_required"

    # Paper gate: reliable brand required for paper buckets (v1.1.11 sub-buckets).
    paper_hit = next(
        (kw for kw in rules.paper_keywords if kw and kw.casefold() in title_cf), None
    )
    if paper_hit is None and "厨房用纸" in title_cf:
        paper_hit = "厨房用纸"
    if paper_hit is None:
        spec_match = _PAPER_SPEC_RE.search(title_cf)
        if spec_match:
            paper_hit = spec_match.group(0).replace(" ", "")
    if paper_hit:
        category_allowed = getattr(rules, "category_allowed_brands", {}) or {}
        if not isinstance(category_allowed, dict):
            category_allowed = {}
        paper_brands = list(getattr(rules, "paper_allowed_brands", []) or [])
        if "厨房纸" in title_cf or "厨房用纸" in title_cf:
            bucket_brands = [
                *paper_brands,
                *(getattr(rules, "kitchen_paper_allowed_brands", []) or []),
                *(category_allowed.get("纸品-厨房用纸", []) or []),
            ]
        elif "湿厕纸" in title_cf:
            bucket_brands = [
                *paper_brands,
                *(category_allowed.get("纸品-湿厕纸", []) or []),
            ]
        elif "棉柔巾" in title_cf or "洗脸巾" in title_cf:
            bucket_brands = [
                *paper_brands,
                *(category_allowed.get("纸品-棉柔巾洗脸巾", []) or []),
            ]
        elif "云柔巾" in title_cf or "乳霜纸" in title_cf:
            bucket_brands = [
                *paper_brands,
                *(category_allowed.get("纸品-抽纸加厚4层乳霜", []) or []),
            ]
        else:
            bucket_brands = paper_brands
        allowed_tokens = expand_allowed_brand_tokens(
            bucket_brands, getattr(rules, "brand_aliases", {}) or {}
        )
        if not any_brand_token_matches(allowed_tokens, title_cf):
            return f"paper_untrusted_brand:{paper_hit}"

    # Import-only gate for laundry detergent / capsules / toothpaste.
    wash_hit = next(
        (kw for kw in rules.wash_keywords if kw and kw.casefold() in title_cf), None
    )
    if wash_hit:
        domestic = next(
            (b for b in rules.wash_domestic_brands if b and b.casefold() in title_cf), None
        )
        if domestic:
            return f"wash_domestic_brand:{domestic}"
        full_cf = f"{deal.title or ''}\n{deal.summary or ''}".casefold()
        import_brand = next(
            (b for b in rules.wash_import_brands if b and b.casefold() in full_cf), None
        )
        import_clue = next(
            (c for c in rules.wash_import_clues if c and c.casefold() in full_cf), None
        )
        if not (import_brand or import_clue):
            return "wash_import_required"

    # v1.1.11/v1.1.12 Stage 1 unified strict brand whitelist (only when explicitly enabled).
    if bool(getattr(rules, "strict_brand_whitelist", False)):
        whitelist_tokens = strict_whitelist_brand_tokens(rules)
        # Never silently open a strict gate because valid tokens became empty.
        if not whitelist_tokens:
            return "brand_not_in_whitelist"
        haystack = f"{deal.title or ''}\n{deal.summary or ''}"
        # Strip URLs / bare shortlinks first so tokens like a2/gmp in links never match.
        haystack = _URL_RE.sub(" ", haystack)
        haystack = _BARE_SHORTLINK_RE.sub(" ", haystack)
        if not any_brand_token_matches(whitelist_tokens, haystack):
            return "brand_not_in_whitelist"

    if bool(getattr(rules, "require_spec_unit_in_gate", False)):
        if not _has_spec_unit_signal(deal, rules):
            return "missing_spec_unit"

    return None
