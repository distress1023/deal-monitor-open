"""Deterministic Python price calculator for Phase 2.1.

Guarantees:
  * LLM only extracts atomic facts + original evidence; ALL math is Decimal here.
  * Normalize cash price / rebate / quantity to ORDER level first, then subtract
    rebate (unless the quote is already after rebate), then divide by standard units.
  * Strict quantity validation: packs_per_item & buy_quantity are finite positive
    integers (None / 0 / negative / 1.5 / NaN / Inf rejected; never silently default to 1).
  * Observable evidence, high confidence and no uncertainties are required for
    ledger eligibility/display-only pricing.
  * Missing order quantity (buy_quantity) may still yield a display-only per-unit price
    (no order total, no savings, no ledger, no one-tap purchase amount).
  * Imported laundry/capsules/toothpaste: finished-product import verification runs
    BEFORE every other branch (including spec-incomplete reminders).
"""
from __future__ import annotations

import math
import re
import unicodedata
from dataclasses import dataclass, field
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
from typing import Any

from app.categories import (
    CONTROLLED_CATEGORIES,
    CUSTOM_UNIT_MODE_INFO,
    LEGACY_UNIT_ALIASES,
    LEGACY_UNIT_DISPLAY,
    custom_category_config,
    normalize_custom_unit,
)
from app.prefilter import normalize_field_text

CALC_VERSION = "p2.1-calc-11"
IMPORT_CATEGORY_PREFIX = "进口-"
MAX_PLAUSIBLE_QTY = 1_000_000
PAPER_ZHANG_REJECT_REASONS = frozenset({"zhang_needs_verify", "zhang_vs_chou_conflict"})

_GROUP_BY_PREFIX: tuple[tuple[str, str], ...] = (
    ("面点-", "面点"),
    ("烘焙-", "面点"),
    ("米-", "米"),
    ("面粉-", "面粉"),
    ("油-", "油"),
    ("调味-", "调味"),
    ("冻肉-", "冻肉"),
    ("半成品-", "半成品"),
    ("乳品-酸奶", "乳品酸奶"),
    ("乳品-", "乳品纯奶"),
    ("纸品-抽纸常规3层", "抽纸"),
    ("纸品-抽纸加厚4层乳霜", "抽纸"),
    ("纸品-湿厕纸", "抽纸"),
    ("纸品-棉柔巾洗脸巾", "抽纸"),
    ("纸品-厨房用纸", "抽纸"),
    ("纸品-卷纸", "卷纸"),
    ("进口-洗衣液", "进口洗衣液"),
    ("进口-洗衣凝珠", "进口凝珠"),
    ("进口-牙膏", "进口牙膏"),
)

# Sanity bounds for effective unit price (catches decimal/unit conversion blunders).
# v1.1.13: all lower bounds above 0.5 are unified to 0.5; upper bounds unchanged.
_UNIT_PRICE_RANGES: dict[str, tuple[float, float]] = {
    "面点": (0.3, 300.0),
    "米": (0.3, 100.0),
    "面粉": (0.3, 100.0),
    "油": (0.5, 500.0),
    "调味": (0.2, 300.0),
    "抽纸": (0.05, 120.0),
    "卷纸_斤": (0.3, 100.0),
    "卷纸_卷": (0.05, 30.0),
    "进口洗衣液_L": (0.5, 800.0),
    "进口洗衣液_斤": (0.5, 500.0),
    "进口凝珠": (0.05, 30.0),
    "进口牙膏": (0.2, 600.0),
    "冻肉": (0.5, 160.0),
    "半成品": (0.5, 100.0),
    "乳品纯奶": (0.5, 45.0),
    "乳品酸奶": (0.5, 35.0),
    # v1.1.6 category-specific physical sanity bounds
    "冻肉-鸡翅中鸡爪": (0.5, 80.0),
    "冻肉-鸡腿鸡胸翅根": (0.5, 50.0),
    "半成品-炸鸡翅鸡块鸡米花": (0.5, 80.0),
    "半成品-烤肠培根肉制品": (0.5, 100.0),
    "冻肉-牛肉卷肥牛牛腩": (0.5, 150.0),
    "冻肉-牛腱子": (0.5, 150.0),
    "冻肉-羊肉卷羊排": (0.5, 160.0),
    "乳品-常规纯牛奶": (0.5, 30.0),
    "乳品-高端纯奶低温奶": (0.5, 45.0),
    "乳品-酸奶": (0.5, 35.0),
}

PROCESSED_MEAT_RISK_FLAG = "调理拼接肉"
PROCESSED_MEAT_MARKER = "|调理拼接肉"
PROCESSED_MEAT_CATEGORIES = frozenset(
    {"冻肉-牛肉卷肥牛牛腩", "冻肉-牛腱子", "冻肉-羊肉卷羊排"}
)
_PROCESSED_MEAT_TEXT_MARKERS = ("调理", "拼接", "合成", "重组")
_PROCESSED_MEAT_NEG_PREFIXES = (
    "不是", "并非", "没有", "不含", "非", "无", "不", "未", "拒绝", "杜绝", "绝非", "绝不", "零",
)
_PROCESSED_MEAT_PREFIX_JUNK = " \t\r\n\u3000，,。.、；;：:！!？?\"'“”‘’（）()[]【】《》<>"
_ZERO_NEG_RE = re.compile(r"(?<![\d.])0$")


def _positive_meat_marker(text: Any, marker: str) -> bool:
    hay = str(text or "").casefold()
    needle = marker.casefold()
    if not hay or not needle:
        return False
    neg = [p.casefold() for p in _PROCESSED_MEAT_NEG_PREFIXES]
    for match in re.finditer(re.escape(needle), hay):
        prefix = hay[max(0, match.start() - 8):match.start()]
        if "\n" in prefix:
            prefix = prefix.rsplit("\n", 1)[-1]
        prefix = prefix.rstrip(_PROCESSED_MEAT_PREFIX_JUNK)
        if any(prefix.endswith(token) for token in neg if token):
            continue
        if _ZERO_NEG_RE.search(prefix):
            continue
        return True
    return False


def detect_processed_meat_risk(
    category: Any, analysis: Any, *, title: str = "", summary: str = ""
) -> bool:
    """True when a red-meat cut is explicitly labelled 调理/拼接/合成/重组."""
    cat = str(category or "").strip()
    if cat not in PROCESSED_MEAT_CATEGORIES:
        return False
    flags_raw = _get(analysis, "risk_flags", []) or []
    if isinstance(flags_raw, str):
        flags_raw = [flags_raw]
    if isinstance(flags_raw, (list, tuple)):
        for flag in flags_raw:
            text = str(flag or "").strip()
            if not text:
                continue
            if PROCESSED_MEAT_RISK_FLAG in text:
                return True
            if any(_positive_meat_marker(text, marker) for marker in _PROCESSED_MEAT_TEXT_MARKERS):
                return True
    combined = "\n".join(
        part for part in (
            title,
            summary,
            str(_get(analysis, "series_or_product", "") or ""),
        ) if str(part or "").strip()
    )
    return any(_positive_meat_marker(combined, marker) for marker in _PROCESSED_MEAT_TEXT_MARKERS)

_UNIT_ALIASES: dict[str, str] = dict(LEGACY_UNIT_ALIASES)

_UNIT_DISPLAY = dict(LEGACY_UNIT_DISPLAY)

# Finished-product origin phrases only. Weak marketing terms are stripped first.
_STRONG_ORIGIN_PHRASES: tuple[str, ...] = (
    "原装进口",
    "原瓶进口",
    "原罐进口",
    "原盒进口",
    "原袋进口",
    "整箱进口",
    "官方进口",
    "一般贸易进口",
    "跨境直邮",
    "海外直邮",
    "保税直发",
    "保税仓直发",
    "原装原产",
)
_COUNTRY_NAMES = (
    r"日本|德国|美国|韩国|法国|英国|意大利|澳大利亚|澳洲|新西兰|荷兰|瑞士|"
    r"泰国|马来西亚|越南|西班牙|加拿大|瑞典|丹麦|挪威|芬兰|比利时|奥地利|"
    r"爱尔兰|新加坡|印尼|印度|土耳其|希腊|葡萄牙|波兰|捷克|匈牙利|墨西哥|巴西|阿根廷|以色列|阿联酋|沙特"
)
# country + finished-product origin word (e.g. 日本原装进口 / 德国进口 / 日本制造 / 澳洲版)
_COUNTRY_ORIGIN_RE = re.compile(
    rf"(?:{_COUNTRY_NAMES})(?:原装|原产|原瓶|原罐|原盒|生产|制造|进口|直邮|直发|版)"
)
# 原产地/原产国 (with optional punctuation) + country
_ORIGIN_LABEL_RE = re.compile(
    rf"原产(?:地|国)(?:为|是|:|：|\s)*(?:{_COUNTRY_NAMES})"
)
_WEAK_ORIGIN_PATTERNS: tuple[str, ...] = (
    "进口原料",
    "进口原材料",
    "进口配方",
    "日本技术",
    "德国技术",
    "韩国技术",
    "日本工艺",
    "德系工艺",
    "日系工艺",
    "日系品牌",
    "德国品牌",
    "日本品牌",
    "美系品牌",
    "海外同款",
    "同款配方",
    "技术合作",
    "原料进口",
    "配方进口",
    "进口设备",
    "进口生产线",
    "进口奶源",
    "澳洲奶源",
    "新西兰奶源",
    "欧洲奶源",
    "荷兰奶源",
    "国外奶源",
    "海外奶源",
    "进口菌种",
)
_NEGATED_IMPORT_PHRASES: tuple[str, ...] = (
    "非进口",
    "不是进口",
    "并非进口",
    "非原装进口",
    "不是原装进口",
    "并非原装进口",
    "非官方进口",
    "非跨境",
    "非海外版",
    "非日版",
    "非德版",
    "非美版",
)
_DOMESTIC_ORIGIN_PHRASES: tuple[str, ...] = (
    "原产地中国",
    "原产国中国",
    "原产地为中国",
    "原产中国",
    "原产国为中国",
    "中国制造",
    "中国生产",
    "中国产",
    "国内代工",
    "国内生产",
    "国内分装",
    "madeinchina",
    "made in china",
    "国产",
)
_NEGATED_DOMESTIC_PHRASES: tuple[str, ...] = (
    "非国产",
    "不是国产",
    "并非国产",
    "非中国制造",
    "不是中国制造",
    "非国内生产",
    "非国内代工",
    "非中国产",
)

SPEC_WARNING_REASONS = frozenset(
    {
        "missing_spec",
        "unit_incompatible",
        "price_meaning_conditional",
        "missing_price",
        "missing_brand",
        "missing_product",
        "invalid_quantity",
        "missing_quantity",
        "missing_evidence",
        "uncertain_parse",
        "confidence_not_high",
        "low_confidence",
    }
)

_TWO_PLACES = Decimal("0.01")
_CENT = Decimal("1")
_HUNDRED = Decimal("100")


@dataclass
class CalcResult:
    ok: bool = False
    invalid_reason: str = ""
    detail: str = ""
    category: str = ""
    group: str = ""
    price_scope: str = ""
    rebate_scope: str = "none"
    price_already_after_rebate: bool = False
    standard_unit_label: str = ""
    standard_unit_suffix: str = ""
    total_standard_units: float = 0.0
    cash_unit_price: float = 0.0
    effective_unit_price: float = 0.0
    # Order-level money (quantized to cents; cents ints stored alongside floats).
    cash_total: float = 0.0
    rebate_value: float = 0.0          # applied order-level rebate (0 if already after / none)
    declared_rebate_cash: float = 0.0  # declared cash rebate before scope/already-after handling
    effective_total: float = 0.0
    cash_total_cents: int = 0
    rebate_cents: int = 0
    effective_total_cents: int = 0
    points_text: str = ""
    spec_text: str = ""
    order_total_known: bool = True
    ledger_eligible: bool = False
    display_only: bool = False
    tissue_size: str | None = None
    tissue_layers: int | None = None
    range_key: str = ""
    brand: str = ""
    series_or_product: str = ""
    product_key: str = ""
    buy_quantity: int | None = None
    packs_per_item: int | None = None
    unit_spec_value: float | None = None
    unit_spec_unit: str | None = None
    evidence_quotes: list[str] = field(default_factory=list)
    warnings: list[str] = field(default_factory=list)
    risk_flags: list[str] = field(default_factory=list)
    # Display-only fields for missing buy_quantity / missing-size / roll-only display.
    partial_unit_price: float | None = None
    partial_unit_label: str = ""
    partial_unit_suffix: str = ""
    partial_rebate_excluded: bool = False
    partial_spec_text: str = ""
    partial_units_per_item: float = 0.0
    # v1.1.12: actual finished-product import verification result (custom import_only / builtin import)
    is_import_verified: bool = False
    # v1.1.13: explicit range side / computed reference price for below-low alerts
    out_of_range_side: str = ""
    computed_unit_price: float | None = None


def _get(analysis: Any, key: str, default: Any = None) -> Any:
    if isinstance(analysis, dict):
        return analysis.get(key, default)
    return getattr(analysis, key, default)


def _dec(value: Any) -> Decimal | None:
    """Parse a finite Decimal; reject bool/None/NaN/Inf/garbage."""
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, Decimal):
        d = value
    else:
        if isinstance(value, float) and not math.isfinite(value):
            return None
        if isinstance(value, (int, float)):
            try:
                d = Decimal(str(value))
            except (InvalidOperation, ValueError):
                return None
        else:
            text = str(value).strip().replace(",", "")
            if not text:
                return None
            try:
                d = Decimal(text)
            except (InvalidOperation, ValueError):
                return None
    if not d.is_finite():
        return None
    return d


def _safe_q2(value: Decimal) -> Decimal | None:
    try:
        quantized = value.quantize(_TWO_PLACES, rounding=ROUND_HALF_UP)
    except (InvalidOperation, ValueError, OverflowError):
        return None
    if not quantized.is_finite():
        return None
    return quantized


def _cents(value: Decimal) -> int | None:
    try:
        return int((value * _HUNDRED).to_integral_value(rounding=ROUND_HALF_UP))
    except (InvalidOperation, ValueError, OverflowError):
        return None


def _positive_int(value: Any) -> int | None:
    d = _dec(value)
    if d is None or d <= 0 or d != d.to_integral_value():
        return None
    if d > Decimal(MAX_PLAUSIBLE_QTY):
        return None
    try:
        return int(d)
    except (OverflowError, ValueError):
        return None


def _fmt_num(value: float | Decimal) -> str:
    f = float(value)
    if abs(f - round(f)) < 1e-9:
        return str(int(round(f)))
    return f"{f:.4f}".rstrip("0").rstrip(".")


def _fmt_money(value: float | Decimal) -> str:
    try:
        return f"{float(value):.2f}"
    except (TypeError, ValueError):
        return "0.00"


def normalize_tissue_size(value: Any) -> str | None:
    """Canonicalize tissue sizes to millimetres or standard size codes.

    * Dimensions -> millimetres: ``133×195mm`` / ``133*195 mm`` / ``13.3cm×19.5cm``
      / ``133x195`` all become ``133x195mm`` (ascending, lowercase x).
    * Standard codes: 小码/小号/S -> ``S``; 中码/中号/M -> ``M``; 大码/大号/L -> ``L``;
      加大码/XL -> ``XL``; 特大码/XXL/2XL -> ``XXL``.
    * Unknown/empty -> None (independent "unknown size" bucket, never merged with S/L).
    """
    if value is None:
        return None
    text = unicodedata.normalize("NFKC", str(value)).strip()
    if not text:
        return None
    lower = text.lower()
    if lower in {"null", "none", "n/a", "na", "无", "未知", "unknown", "空"}:
        return None
    m = re.search(
        r"(\d+(?:\.\d+)?)\s*(mm|cm|毫米|厘米)?\s*[×xX*✕]\s*(\d+(?:\.\d+)?)\s*(mm|cm|毫米|厘米)?",
        lower,
    )
    if m:
        unit_a = m.group(2) or m.group(4) or "mm"
        unit_b = m.group(4) or m.group(2) or "mm"
        try:
            a = float(m.group(1)) * (10.0 if unit_a in {"cm", "厘米"} else 1.0)
            b = float(m.group(3)) * (10.0 if unit_b in {"cm", "厘米"} else 1.0)
        except ValueError:
            return None
        if not (math.isfinite(a) and math.isfinite(b)) or a <= 0 or b <= 0:
            return None
        lo, hi = sorted((a, b))
        return f"{int(round(lo))}x{int(round(hi))}mm"

    compact = re.sub(r"[\s码号（）()]", "", lower)
    size_map = {
        "s": "S",
        "小": "S",
        "小号": "S",
        "m": "M",
        "中": "M",
        "中号": "M",
        "l": "L",
        "大": "L",
        "大号": "L",
        "xl": "XL",
        "加大": "XL",
        "加大号": "XL",
        "加长": "XL",
        "xxl": "XXL",
        "2xl": "XXL",
        "特大": "XXL",
        "特大号": "XXL",
    }
    return size_map.get(compact) or size_map.get(re.sub(r"^(?:规格|尺寸|尺码)[:：]?", "", compact))


def normalize_product_key(series_or_product: Any) -> str:
    return normalize_field_text(series_or_product)


# Backward-compatible alias (Phase 2 used this name).
normalize_product = normalize_product_key


def _norm_loose(text: Any) -> str:
    s = unicodedata.normalize("NFKC", str(text or "")).casefold()
    s = re.sub(r"https?://\S+", " ", s)
    return re.sub(r"[\s，,。.、；;：:！!？?\"'“”‘’（）()【】\[\]《》<>~\-_/|]+", "", s)


def _compact_origin_text(text: str) -> str:
    """Casefold + NFKC + drop whitespace/punctuation so 原产地：中国 matches 原产地中国."""
    cf = unicodedata.normalize("NFKC", text or "").casefold()
    return re.sub(r"[\s:：,，、;；·\-—()（）\[\]【】]+", "", cf)


def _text_has_domestic_or_negated(text_raw: str) -> bool:
    cf = unicodedata.normalize("NFKC", text_raw or "").casefold()
    compact = _compact_origin_text(text_raw)
    for phrase in _NEGATED_IMPORT_PHRASES:
        p = phrase.casefold()
        if p in cf or p.replace(" ", "") in compact:
            return True
    # Remove explicit "not domestic" phrases before checking affirmative domestic tokens.
    cleaned = cf
    for phrase in _NEGATED_DOMESTIC_PHRASES:
        cleaned = cleaned.replace(phrase.casefold(), " ")
    cleaned_compact = _compact_origin_text(cleaned)
    for phrase in _DOMESTIC_ORIGIN_PHRASES:
        p = phrase.casefold()
        if p in cleaned or p.replace(" ", "") in cleaned_compact:
            return True
    # 原产地/原产国 label followed by 中国/中国制造 etc. with arbitrary punctuation
    if re.search(r"原产(?:地|国)(?:为|是)?中国", compact):
        return True
    return False


def _strip_weak_origin_terms(text: str) -> str:
    cleaned = unicodedata.normalize("NFKC", text or "").casefold()
    for weak in _WEAK_ORIGIN_PATTERNS:
        cleaned = cleaned.replace(weak.casefold(), " ")
    return cleaned


def _has_strong_origin(evidence_cf: str) -> bool:
    cleaned = _strip_weak_origin_terms(evidence_cf)
    if any(term.casefold() in cleaned for term in _STRONG_ORIGIN_PHRASES):
        return True
    if _COUNTRY_ORIGIN_RE.search(cleaned):
        return True
    return bool(_ORIGIN_LABEL_RE.search(cleaned))


def validate_import_evidence(analysis: Any, title: str, summary: str) -> tuple[bool, str]:
    """Strict finished-product import verification.

    Domestic origin or negated-import evidence anywhere is an absolute veto.
    Weak-only terms (进口原料/日本技术/日系品牌/德系工艺/...) never pass.
    """
    genuine = _get(analysis, "is_genuine_import", False)
    if genuine is not True:
        return False, "not_genuine_import"
    evidence = str(_get(analysis, "import_origin_evidence", "") or "").strip()
    if not evidence:
        return False, "missing_origin_evidence"
    source_text = f"{title or ''}\n{summary or ''}"
    # Absolute veto: domestic proof or explicit negation of import anywhere in source/evidence.
    if _text_has_domestic_or_negated(source_text) or _text_has_domestic_or_negated(evidence):
        return False, "negated_or_domestic_origin"
    if not _has_strong_origin(evidence):
        return False, "weak_origin_evidence"
    # Verify the quoted evidence against source with weak marketing terms stripped, so
    # "日本进口原料" cannot masquerade as evidence "日本进口".
    evidence_clean = _strip_weak_origin_terms(evidence)
    source_clean = _strip_weak_origin_terms(source_text)
    if _norm_loose(evidence_clean) not in _norm_loose(source_clean):
        return False, "evidence_not_in_source"
    return True, ""


# Backward-compatible alias.
validate_import = validate_import_evidence


def _category_group(category: str) -> str:
    for prefix, group in _GROUP_BY_PREFIX:
        if category == prefix or (prefix.endswith("-") and category.startswith(prefix)):
            return group
    if category.startswith("纸品-抽纸"):
        return "抽纸"
    return ""


def is_tissue_size_sensitive(category: Any, standard_unit_label: Any) -> bool:
    """Whether built-in paper comparisons must be isolated by canonical tissue_size + layers."""
    cat = str(category or "").strip()
    label = str(standard_unit_label or "").strip()
    return bool(
        cat in CONTROLLED_CATEGORIES
        and cat.startswith("纸品-")
        and _category_group(cat) == "抽纸"
        and label == "元/100抽"
    )


_PAPER_ZHANG_TOKEN_RE = re.compile(r"(?<![\d.])(\d+)\s*张")
_PAPER_DRAW_TOKEN_RE = re.compile(r"(?<![\d.])(\d+)\s*抽")
_PAPER_LAYER_TOKEN_RE = re.compile(r"(?<![\d.])(\d+)\s*层")
_PAPER_PACK_COUNT_RE = re.compile(
    r"(?<![\d.])(?:[xX]\s*)?(\d+)\s*(包|盒|提|箱)(?!\s*(?:邮|运费))"
)
_PAPER_MULTIPLIER_AFTER_RE = re.compile(r"^\s*[xX]\s*(\d+)\s*(包|盒|提|箱)")
_PAPER_ZHANG_AFTER_DRAW_RE = re.compile(r"^\s*(\d+)\s*张")
_PAPER_COUPON_SUFFIX_RE = re.compile(r"^\s*(?:券|卡|红包|抵扣|代金)")
_PAPER_DRAW_BAD_SUFFIX_RE = re.compile(r"^\s*(?:奖|取|查|检|样|签|烟|屉|纸)")
_PAPER_GIFT_PREFIX_RE = re.compile(
    r"(?:^|[，,。;；:：!！?？\s])(?:领|送|赠送|赠|赠品|附赠|加赠|礼品|免费送|下单送|买送)\s*[:：]?\s*$"
)
# Explicit gift phrases in paper fields. Clause punctuation and explicit main-product
# markers bound the gift span; colons and parentheses inside a gift do not release it.
_PAPER_GIFT_TRIGGER_RE = re.compile(
    r"(?:赠品|赠送|另送|另赠|加赠|附赠|下单送|随单送|赠|(?<![配派递运传发输迎欢])送(?![达货出往到上门配递]))"
)
_PAPER_MAIN_RESUME_RE = re.compile(r"(?:主商品规格|主商品|主品|本品|主规格|商品主体)")
_PAPER_MAIN_PRODUCT_RE = re.compile(r"(?:抽纸|纸巾|湿厕纸|棉柔巾|洗脸巾|厨房用纸|卷纸|纸品)")
_PAPER_POST_GIFT_RE = re.compile(r"[\(\[【]\s*(?:赠品|赠)\s*[\)\]】]")
_PAPER_GIFT_LEAD_QTY_RE = re.compile(
    r"^(?:共|约|大约)?\s*(?:[一二两三四五六七八九十百千万]+|\d+(?:\.\d+)?)"
    r"\s*(?:份|件|个|包|盒|袋|箱|提|组|瓶|罐|支|卷|张|抽|层)?$"
)
_PAPER_GIFT_LEAD_WORD_RE = re.compile(r"^(?:如下|见下|详见|稍后|福利|礼品)$")
_PAPER_MAIN_DESC_RE = re.compile(
    r"(?:(?:每\s*(?:箱|提|组|件)\s*)?(?:\d+\s*层\s*)?)"
    r"(?<![\d.])\d+(?:\.\d+)?\s*(?:ml|g|kg|L|毫升|升|克|千克|斤|抽|张|包|盒|袋|瓶|罐|卷|支|提|箱|组|件)?\s*装?\s*"
    r"[xX]\s*\d+(?:\.\d+)?\s*(?:包|盒|袋|瓶|罐|卷|支|提|箱|组|件)",
    re.IGNORECASE,
)
_PAPER_POST_ANCHOR_RE = re.compile(
    r"(?:(?:每\s*(?:箱|提|组|件)\s*)?(?:\d+\s*层\s*)?)"
    r"(?<![\d.])\d+(?:\.\d+)?\s*(?:ml|g|kg|L|毫升|升|克|千克|斤|抽|张|包|盒|袋|瓶|罐|卷|支|提|箱|组|件)?\s*装?\s*"
    r"[xX]\s*\d+(?:\.\d+)?\s*(?:包|盒|袋|瓶|罐|卷|支|提|箱|组|件)"
    r"(?:\s*\([^()]{0,40}\))?"
    r"|(?<![\d.])(?:[一二两三四五六七八九十]+|\d+)\s*(?:包|袋|盒|瓶|罐|卷|支)\s*(?:共)?\s*"
    r"(?:[一二两三四五六七八九十]+|\d+)\s*(?:箱|提|组)\s*装?",
    re.IGNORECASE,
)
_PAPER_TOTAL_PREFIX_RE = re.compile(
    r"(?:整箱|整提|整袋|整包|合计|总计|一共|总共|总抽数|总数量|共)\s*[:：]?\s*$"
)
_PAPER_PER_UNIT_PREFIX_RE = re.compile(r"每(?:小)?(包|盒|提)\s*(?:约|共)?\s*$")
_PAPER_SUFFIX_UNIT_RE = re.compile(r"^\s*(?:/\s*|每\s*)(包|盒|提|箱|件)")
_PAPER_TOTAL_SUFFIX_RE = re.compile(r"^\s*(?:/\s*箱|每箱|一箱|整箱)")

def _paper_norm_field(value: Any) -> str:
    """Normalize one original field independently (never concatenate across fields)."""
    text = unicodedata.normalize("NFKC", str(value or ""))
    for ch in ("×", "✕", "✖", "╳", "＊", "*"):
        text = text.replace(ch, "x")
    text = re.sub(r"\s+", " ", text)
    return text.strip()


def _paper_token_ignored(field: str, start: int, end: int, unit: str) -> bool:
    prefix = field[:start]
    suffix = field[end:]
    before_trim = prefix.rstrip()
    after_trim = suffix.lstrip()
    if unit == "张":
        if _PAPER_COUPON_SUFFIX_RE.match(suffix):
            return True
        if before_trim.endswith(("券", "卡")):
            return True
        if _PAPER_GIFT_PREFIX_RE.search(prefix[-24:]):
            return True
        return False
    # Draw unit.
    if _PAPER_DRAW_BAD_SUFFIX_RE.match(suffix):
        return True
    if _PAPER_GIFT_PREFIX_RE.search(prefix[-24:]):
        return True
    # Unit-price references such as 0.3112元/100抽 or 每100抽均价, not package spec.
    if before_trim.endswith(("/", "／", "÷", "每")):
        return True
    return False


def _paper_draw_entry(field: str, start: int, end: int, value: int) -> dict[str, Any]:
    prefix = field[:start]
    suffix = field[end:]
    before_trim = prefix.rstrip()
    after_trim = suffix.lstrip()
    # Total markers win over per-unit contexts.
    if (
        _PAPER_TOTAL_PREFIX_RE.search(prefix[-20:])
        or _PAPER_TOTAL_SUFFIX_RE.match(suffix)
    ):
        return {"value": value, "kind": "total", "container": ""}
    m_prefix = _PAPER_PER_UNIT_PREFIX_RE.search(prefix[-12:])
    if m_prefix:
        return {"value": value, "kind": "unit", "container": m_prefix.group(1)}
    m_suffix = _PAPER_SUFFIX_UNIT_RE.match(suffix)
    if m_suffix:
        unit = m_suffix.group(1)
        if unit == "箱":
            return {"value": value, "kind": "total", "container": "箱"}
        if unit == "件":
            return {"value": value, "kind": "total", "container": "件"}
        return {"value": value, "kind": "unit", "container": unit}
    m_mult = _PAPER_MULTIPLIER_AFTER_RE.match(suffix)
    if m_mult:
        return {"value": value, "kind": "unit", "container": ""}
    if _PAPER_ZHANG_AFTER_DRAW_RE.match(suffix):
        return {"value": value, "kind": "unit", "container": ""}
    # Standalone N抽 in a paper title/summary is treated as per-package draw count.
    return {"value": value, "kind": "unit", "container": ""}


def _paper_split_clauses(text: str) -> list[tuple[str, str]]:
    """Split on top-level punctuation, returning (clause, delimiter)."""
    clauses: list[tuple[str, str]] = []
    buf: list[str] = []
    depth = 0
    for ch in text:
        if ch in "([（【":
            depth += 1
        elif ch in ")]）】":
            depth = max(0, depth - 1)
        if depth == 0 and ch in "；;。\n，,":
            clauses.append(("".join(buf), ch))
            buf = []
        else:
            buf.append(ch)
    clauses.append(("".join(buf), ""))
    return clauses


def _paper_main_resume_start(text: str, *, allow_product_desc: bool = True) -> int | None:
    """Return the earliest explicit main marker or independently verifiable main description.

    A bare paper product name immediately after a gift trigger can be the gift's own
    name (e.g. 赠抽纸80抽×24包), so callers parsing the same gift phrase must only
    resume on an explicit main marker. Cross-clause/field main descriptions remain
    eligible when the caller has a clear separator.
    """
    starts: list[int] = []
    marker = _PAPER_MAIN_RESUME_RE.search(text)
    if marker is not None:
        starts.append(marker.start())
    if allow_product_desc and _PAPER_MAIN_PRODUCT_RE.search(text):
        desc = _PAPER_MAIN_DESC_RE.search(text)
        if desc is not None:
            starts.append(desc.start())
    return min(starts) if starts else None


def _paper_post_gift_cut(prefix: str) -> int:
    """Find where a trailing ``(赠品)``/``【赠品】`` phrase starts in the clause prefix."""
    text = prefix
    if not text.strip():
        return 0
    anchors = list(_PAPER_POST_ANCHOR_RE.finditer(text))
    chosen = None
    for anchor in anchors:
        if text[anchor.end():].strip():
            chosen = anchor
            break
    if chosen is not None:
        cut = chosen.end()
        # Keep immediately following pure main-packaging descriptors, e.g. 3箱装 / (80抽/包).
        while True:
            rest = text[cut:]
            lead = re.match(r"\s*", rest)
            nxt = cut + (lead.end() if lead else 0)
            if nxt >= len(text):
                break
            tail = text[nxt:]
            pure = None
            m = re.match(r"\((?:[^()]{0,40})\)", tail)
            if m and re.search(r"\d", m.group(0)):
                pure = m
            if pure is None:
                m = re.match(r"(?:共\s*)?(?:[一二两三四五六七八九十]+|\d+)\s*(?:箱|提|组)\s*装?", tail)
                if m:
                    pure = m
            if pure is None:
                m = re.match(
                    r"每\s*(?:箱|提|组|件)\s*(?:装|含|有|:)?\s*"
                    r"(?:[一二两三四五六七八九十]+|\d+)\s*(?:包|盒|袋|瓶|罐|卷|支)",
                    tail,
                )
                if m:
                    pure = m
            if pure is None:
                break
            cut = nxt + pure.end()
        return cut
    marker = _PAPER_MAIN_RESUME_RE.search(text)
    if marker is not None:
        spec = list(re.finditer(
            r"(?<![\d.])\d+(?:\.\d+)?\s*(?:ml|g|kg|L|毫升|升|克|千克|斤|抽|张|包|盒|袋|瓶|罐|卷|支|提|箱|组|件)",
            text[marker.start():], re.IGNORECASE,
        ))
        if spec:
            return marker.start() + spec[-1].end()
        return marker.start()
    return 0


def _paper_gift_has_content(text: str) -> bool:
    """Return True when a gift phrase contains an actual item/spec, not just a lead-in quantity."""
    t = re.sub(r"^[\s:：,，;；。.!！?？(（\[【]+", "", str(text or ""))
    t = re.sub(r"[\s:：,，;；。.!！?？)）\]】]+$", "", t)
    if not t:
        return False
    if _PAPER_GIFT_LEAD_QTY_RE.match(t) or _PAPER_GIFT_LEAD_WORD_RE.match(t):
        return False
    return True


def _paper_strip_gift_segment(segment: str) -> tuple[str, list[str], bool, bool]:
    """Strip gift spans in one clause; return (main, unresolved_tails, open_gift, waiting_content)."""
    if not segment:
        return segment, [], False, False
    pos = 0
    out: list[str] = []
    ambiguous_tails: list[str] = []
    while pos < len(segment):
        pre = _PAPER_GIFT_TRIGGER_RE.search(segment, pos)
        post = _PAPER_POST_GIFT_RE.search(segment, pos)
        if pre is None and post is None:
            out.append(segment[pos:])
            return "".join(out), ambiguous_tails, False, False
        if pre is not None and (post is None or pre.start() < post.start()):
            out.append(segment[pos:pre.start()])
            rest = segment[pre.end():]
            # Inside one gift phrase, a paper product name belongs to the gift
            # (e.g. 赠抽纸80抽×24包); only an explicit main marker resumes here.
            resume_pos = _paper_main_resume_start(rest, allow_product_desc=False)
            if resume_pos is None:
                # Gift owns the rest of this clause (including its colon/parentheses).
                # Its tail is kept only to detect ambiguous main-like 张 evidence.
                ambiguous_tails.append(rest)
                waiting = not _paper_gift_has_content(rest)
                return "".join(out), ambiguous_tails, True, waiting
            # Explicit main marker or independently verifiable main description resumes.
            pos = pre.end() + resume_pos
            continue
        # Post-positive gift mark (e.g. 正装湿巾80抽（赠品）): strip only its phrase.
        prefix = segment[pos:post.start()]
        cut = _paper_post_gift_cut(prefix)
        out.append(prefix[:cut])
        pos = post.end()
    return "".join(out), ambiguous_tails, False, False


def _paper_main_text_and_gift_tails(text: str) -> tuple[str, list[str]]:
    kept: list[str] = []
    ambiguous_tails: list[str] = []
    gift_carry = False
    gift_waiting = False
    for clause, delimiter in _paper_split_clauses(text):
        if not clause.strip():
            continue
        if gift_carry:
            resume_pos = _paper_main_resume_start(
                clause, allow_product_desc=not gift_waiting,
            )
            if resume_pos is None:
                ambiguous_tails.append(clause)
                if _paper_gift_has_content(clause):
                    gift_waiting = False
                continue
            clause = clause[resume_pos:]
            gift_carry = False
            gift_waiting = False
        main, tails, open_gift, waiting = _paper_strip_gift_segment(clause)
        if main.strip():
            kept.append(main.strip())
        ambiguous_tails.extend(tails)
        gift_carry = bool(open_gift)
        gift_waiting = bool(waiting) if open_gift else False
    return " ".join(kept), ambiguous_tails


def _paper_main_text_only(text: str) -> str:
    return _paper_main_text_and_gift_tails(text)[0]


def _paper_ambiguous_gift_zhang(tails: list[str]) -> list[dict[str, Any]]:
    """Summarize 张 tokens inside unresolved gift tails for conservative checks."""
    signals: list[dict[str, Any]] = []
    for tail in tails:
        if not tail:
            continue
        packs: list[int] = []
        for m in _PAPER_PACK_COUNT_RE.finditer(tail):
            try:
                value = int(m.group(1))
            except ValueError:
                continue
            if value > 0:
                packs.append(value)
        has_layer = bool(_PAPER_LAYER_TOKEN_RE.search(tail))
        has_per_pack_draw = bool(
            re.search(r"\d+\s*抽\s*(?:/\s*(?:包|盒|提|箱)|每\s*(?:包|盒|提))", tail)
            or re.search(r"每(?:小)?(?:包|盒|提)\s*(?:约|共)?\s*\d+\s*抽", tail)
        )
        for m in _PAPER_ZHANG_TOKEN_RE.finditer(tail):
            try:
                value = int(m.group(1))
            except ValueError:
                continue
            if value <= 0:
                continue
            before = tail[:m.start()].rstrip()
            suffix = tail[m.end():]
            if _PAPER_COUPON_SUFFIX_RE.match(suffix) or before.endswith(("券", "卡")):
                continue
            signals.append({
                "value": value,
                "packs": tuple(packs),
                "suffix_main": bool(re.match(r"^\s*(?:装|包装|左右)", suffix)),
                "hint": has_layer or has_per_pack_draw,
            })
    return signals


def _paper_field_facts(field: str) -> dict[str, Any]:
    original_text = _paper_norm_field(field)
    text, ambiguous_tails = _paper_main_text_and_gift_tails(original_text)
    zhang: list[int] = []
    draws: list[dict[str, Any]] = []
    layers: list[int] = []
    packs: list[tuple[int, str]] = []
    for m in _PAPER_ZHANG_TOKEN_RE.finditer(text):
        if _paper_token_ignored(text, m.start(), m.end(), "张"):
            continue
        try:
            value = int(m.group(1))
        except ValueError:
            continue
        if value > 0:
            zhang.append(value)
    for m in _PAPER_DRAW_TOKEN_RE.finditer(text):
        if _paper_token_ignored(text, m.start(), m.end(), "抽"):
            continue
        try:
            value = int(m.group(1))
        except ValueError:
            continue
        if value > 0:
            draws.append(_paper_draw_entry(text, m.start(), m.end(), value))
    for m in _PAPER_LAYER_TOKEN_RE.finditer(text):
        try:
            value = int(m.group(1))
        except ValueError:
            continue
        if value > 0:
            # Ignore "100层" style impossible layers only when no digits? Keep any
            # explicit reasonable layer count; model/text conflicts are rejected later.
            if value <= 100:
                layers.append(value)
    for m in _PAPER_PACK_COUNT_RE.finditer(text):
        # Do not treat a coupon/gift pack quantity as main product package count.
        if _PAPER_GIFT_PREFIX_RE.search(text[max(0, m.start() - 24):m.start()]):
            continue
        try:
            value = int(m.group(1))
        except ValueError:
            continue
        if value > 0:
            packs.append((value, m.group(2)))
    return {
        "text": text,
        "original_text": original_text,
        "zhang": zhang,
        "draws": draws,
        "layers": layers,
        "packs": packs,
        "ambiguous_gift_zhang": _paper_ambiguous_gift_zhang(ambiguous_tails),
    }


def _paper_model_layers(analysis: Any) -> int | None:
    raw = _get(analysis, "tissue_layers")
    dec = _dec(raw)
    if dec is None or dec <= 0 or dec != dec.to_integral_value():
        return None
    try:
        value = int(dec)
    except (OverflowError, ValueError):
        return None
    return value if value <= 100 else None


def _paper_model_pack_consistency(
    *,
    pack_entries: list[tuple[int, str]],
    k_container: str,
    model_packs: int | None,
    model_buy: int | None,
) -> tuple[bool, str]:
    if not pack_entries:
        return True, ""
    values = {n for n, _ in pack_entries}
    if len(values) != 1:
        return False, "pack_count_conflict"
    units = {u for _, u in pack_entries}
    if len(units) != 1:
        return False, "pack_unit_conflict"
    m = next(iter(values))
    u = next(iter(units))
    if k_container and parent_container_mismatch(k_container, u):
        return False, "pack_unit_conflict"
    if model_packs is None or model_packs <= 0:
        return False, "model_pack_missing"
    if model_packs == m:
        return True, ""
    if model_buy is not None and model_buy > 0 and model_packs * model_buy == m:
        return True, ""
    return False, "pack_count_mismatch"


def parent_container_mismatch(k_container: str, pack_unit: str) -> bool:
    if not k_container or not pack_unit:
        return False
    if k_container == pack_unit:
        return False
    # 包/盒 are both minimal-pack containers; 提 is a bundle container and cannot
    # be multiplied by an independent 包/盒 count without double-counting.
    if k_container in {"包", "盒"} and pack_unit in {"包", "盒"}:
        return False
    return True


def validate_paper_zhang_chou(
    *,
    category: Any,
    title: Any,
    summary: Any,
    analysis: Any,
) -> tuple[str, str]:
    """Conservative shared validator for built-in tissue-paper 张/抽 specs.

    Returns ("", "") when there is no explicit main-product 张 count or when the
    evidence is consistent; otherwise returns a dedicated rejection reason/detail.
    """
    cat = str(category or "").strip()
    if cat not in CONTROLLED_CATEGORIES or _category_group(cat) != "抽纸":
        return "", ""
    title_facts = _paper_field_facts(str(title or ""))
    summary_facts = _paper_field_facts(str(summary or ""))

    model_value = _dec(_get(analysis, "unit_spec_value"))
    model_unit = _unit_key(_get(analysis, "unit_spec_unit"))
    model_packs = _positive_int(_get(analysis, "packs_per_item"))
    model_buy = _positive_int(_get(analysis, "buy_quantity")) if _get(analysis, "buy_quantity") not in (None, "") else None
    model_layers = _paper_model_layers(analysis)

    zhang_all: list[int] = title_facts["zhang"] + summary_facts["zhang"]
    if not zhang_all:
        # Do not pass by deleting an ambiguous post-gift segment that still looks
        # like main-product 张 evidence (e.g. 赠... 320张装×24包（80抽/包）).
        allowed_packs: set[int] = set()
        if model_packs and model_packs > 0:
            allowed_packs.add(model_packs)
            if model_buy and model_buy > 0:
                allowed_packs.add(model_packs * model_buy)
        for sig in (
            title_facts.get("ambiguous_gift_zhang", [])
            + summary_facts.get("ambiguous_gift_zhang", [])
        ):
            sig_packs = set(sig.get("packs") or ())
            if sig_packs:
                if allowed_packs and sig_packs & allowed_packs:
                    return "zhang_needs_verify", f"zhang_boundary_ambiguous={sig['value']}"
                if not allowed_packs and (sig.get("suffix_main") or sig.get("hint")):
                    return "zhang_needs_verify", f"zhang_boundary_ambiguous={sig['value']}"
                continue
            if sig.get("hint"):
                return "zhang_needs_verify", f"zhang_boundary_ambiguous={sig['value']}"
        return "", ""
    zhang_values = sorted(set(zhang_all))
    if len(zhang_values) != 1:
        return "zhang_needs_verify", f"zhang_values={zhang_values[:4]}"
    n_zhang = zhang_values[0]

    draw_entries: list[dict[str, Any]] = title_facts["draws"] + summary_facts["draws"]
    unit_draws = [e for e in draw_entries if e["kind"] == "unit"]
    total_draws = [e for e in draw_entries if e["kind"] == "total"]
    unit_values = sorted({int(e["value"]) for e in unit_draws})
    total_values = sorted({int(e["value"]) for e in total_draws})
    pack_entries: list[tuple[int, str]] = title_facts["packs"] + summary_facts["packs"]
    layer_all: list[int] = title_facts["layers"] + summary_facts["layers"]
    layer_values = sorted(set(layer_all))

    # No reliable per-package draw count: never derive K from N/layers or model guess.
    if not unit_values:
        detail = f"zhang={n_zhang},draw=none"
        if total_values:
            detail += f",total_only={total_values[:3]}"
        return "zhang_needs_verify", detail
    if len(unit_values) != 1 or total_values and len(total_values) > 1:
        return "zhang_needs_verify", f"zhang={n_zhang},draw_values={unit_values[:4]},total_values={total_values[:4]}"
    k_draws = unit_values[0]
    if k_draws <= 0:
        return "zhang_needs_verify", f"zhang={n_zhang},draw={k_draws}"

    # Explicit model-conflict signal: model wrote N 张 as N 抽 while N != K.
    if (
        model_unit == "抽"
        and model_value is not None
        and model_value == Decimal(n_zhang)
        and n_zhang != k_draws
    ):
        return "zhang_vs_chou_conflict", f"zhang={n_zhang},draw={k_draws},model={int(model_value)}抽"

    # Model must actually fill the clear K draw count with unit 抽.
    if model_unit != "抽" or model_value is None:
        return "zhang_needs_verify", f"zhang={n_zhang},draw={k_draws},model=missing_or_not_draw"
    if model_value != Decimal(k_draws):
        return "zhang_vs_chou_conflict", f"zhang={n_zhang},draw={k_draws},model={model_value}抽"

    # Package quantity must match the explicit ×N包/盒 text (per item or total order).
    unit_containers = sorted({e.get("container") or "" for e in unit_draws})
    k_container = next((c for c in unit_containers if c), "")
    pack_ok, pack_detail = _paper_model_pack_consistency(
        pack_entries=pack_entries,
        k_container=k_container,
        model_packs=model_packs,
        model_buy=model_buy,
    )
    if not pack_ok:
        return "zhang_needs_verify", f"zhang={n_zhang},draw={k_draws},{pack_detail}"

    # Layer / arithmetic consistency (only reject; never derive K from layers).
    if len(layer_values) > 1:
        return "zhang_needs_verify", f"zhang={n_zhang},layers_conflict={layer_values[:4]}"
    text_layers = layer_values[0] if layer_values else None
    if text_layers is not None and model_layers is not None and text_layers != model_layers:
        return "zhang_needs_verify", f"zhang={n_zhang},draw={k_draws},text_layers={text_layers},model_layers={model_layers}"
    if n_zhang % k_draws != 0:
        return "zhang_needs_verify", f"zhang={n_zhang},draw={k_draws},divisibility=invalid"
    implied_layers = n_zhang // k_draws
    effective_layers = text_layers if text_layers is not None else model_layers
    if effective_layers is not None and effective_layers != implied_layers:
        return "zhang_needs_verify", f"zhang={n_zhang},draw={k_draws},layers={effective_layers},implied={implied_layers}"

    # Equivalent total draws are accepted only when arithmetic and pack count verify.
    if total_values:
        total = total_values[0]
        if len(total_values) > 1:
            return "zhang_needs_verify", f"zhang={n_zhang},draw={k_draws},total_conflict={total_values[:3]}"
        explicit_counts = {n for n, _ in pack_entries}
        if explicit_counts:
            if len(explicit_counts) != 1:
                return "zhang_needs_verify", f"zhang={n_zhang},draw={k_draws},pack_count_conflict"
            expected_packs = next(iter(explicit_counts))
            if total != k_draws * expected_packs:
                return "zhang_needs_verify", f"zhang={n_zhang},draw={k_draws},total={total},packs={expected_packs}"
        else:
            if model_packs is None or total % k_draws != 0:
                return "zhang_needs_verify", f"zhang={n_zhang},draw={k_draws},total={total},packs=missing"
            inferred = total // k_draws
            allowed = {model_packs}
            if model_buy is not None:
                allowed.add(model_packs * model_buy)
            if inferred not in allowed:
                return "zhang_needs_verify", f"zhang={n_zhang},draw={k_draws},total={total},packs_mismatch"
    return "", ""


def _unit_key(raw: Any) -> str | None:
    if raw is None:
        return None
    text = str(raw).strip()
    if not text:
        return None
    return _UNIT_ALIASES.get(text) or _UNIT_ALIASES.get(text.casefold())


def normalize_unit_for_category(
    raw: Any, category: Any, custom_categories: Any = None
) -> str | None:
    """Shared unit normalization for calculator / price memory / purchase matching.

    Built-in categories keep the exact historical mapping; only registered custom
    categories dispatch by their own unit_mode (per_piece enables piece aliases).
    """
    cat = str(category or "").strip()
    if cat in CONTROLLED_CATEGORIES:
        return _unit_key(raw)
    cfg = custom_category_config(cat, custom_categories)
    if cfg is not None:
        return normalize_custom_unit(raw, cfg.get("unit_mode"))
    return _unit_key(raw)


def _custom_standard_conversion(
    unit_mode: str, unit: str, base_qty: Decimal
) -> tuple[str, str, Decimal, str, str, bool] | None:
    """Convert a custom-category base quantity with explicit 100/500/1000 scaling."""
    if unit_mode == "jin":
        if unit == "g":
            std = base_qty / Decimal("500")
        elif unit == "kg":
            std = base_qty * Decimal("2")
        elif unit == "斤":
            std = base_qty
        else:
            return None
        return "元/斤", "斤", std, "custom_jin", f"共 {_fmt_num(std)} 斤", False
    if unit_mode == "liter":
        if unit == "ml":
            std = base_qty / Decimal("1000")
        elif unit == "L":
            std = base_qty
        else:
            return None
        return "元/L", "L", std, "custom_liter", f"共 {_fmt_num(std)} L", False
    if unit_mode == "jin_or_liter":
        if unit in {"g", "kg", "斤"}:
            if unit == "g":
                std = base_qty / Decimal("500")
            elif unit == "kg":
                std = base_qty * Decimal("2")
            else:
                std = base_qty
            return "元/斤", "斤", std, "custom_jin", f"共 {_fmt_num(std)} 斤", False
        if unit in {"ml", "L"}:
            std = base_qty / Decimal("1000") if unit == "ml" else base_qty
            return "元/L", "L", std, "custom_liter", f"共 {_fmt_num(std)} L", False
        return None
    if unit_mode == "half_liter":
        if unit == "ml":
            ml = base_qty
            std = base_qty / Decimal("500")
        elif unit == "L":
            ml = base_qty * Decimal("1000")
            std = base_qty * Decimal("2")
        else:
            return None
        return "元/500ml", "500ml", std, "custom_half_liter", f"共 {_fmt_num(ml)} ml", False
    if unit_mode == "per_100g_ml":
        if unit == "g":
            grams = base_qty
        elif unit == "kg":
            grams = base_qty * Decimal("1000")
        elif unit == "斤":
            grams = base_qty * Decimal("500")
        else:
            grams = None
        if grams is not None:
            std = grams / Decimal("100")
            return "元/100g", "100g", std, "custom_100g", f"共 {_fmt_num(grams)} g", False
        if unit == "ml":
            mls = base_qty
        elif unit == "L":
            mls = base_qty * Decimal("1000")
        else:
            return None
        std = mls / Decimal("100")
        return "元/100ml", "100ml", std, "custom_100ml", f"共 {_fmt_num(mls)} ml", False
    if unit_mode == "per_100_draws":
        if unit != "抽":
            return None
        std = base_qty / Decimal("100")
        return "元/100抽", "100抽", std, "custom_100_draws", f"共 {_fmt_num(base_qty)} 抽", False
    if unit_mode == "per_piece":
        if unit != "件":
            return None
        return "元/件", "件", base_qty, "custom_piece", f"共 {_fmt_num(base_qty)} 件", False
    return None


def _custom_range(cfg: dict[str, Any]) -> tuple[float, float]:
    info = CUSTOM_UNIT_MODE_INFO.get(str(cfg.get("unit_mode") or "").strip())
    default = info["default_range"] if info else (0.0, 0.0)
    raw = cfg.get("range")
    if (
        isinstance(raw, (list, tuple))
        and len(raw) == 2
        and not any(isinstance(item, bool) for item in raw)
    ):
        try:
            low, high = float(raw[0]), float(raw[1])
        except (TypeError, ValueError, OverflowError):
            low, high = default
        if math.isfinite(low) and math.isfinite(high) and low > 0 and high > low:
            return low, high
    return float(default[0]), float(default[1])


def _standard_conversion(
    group: str, unit: str, base_qty: Decimal
) -> tuple[str, str, Decimal, str, str, bool] | None:
    """Return (label, suffix, std_units, range_key, total_display, display_only) or None."""
    if group in {"面点", "米", "面粉", "冻肉", "半成品"}:
        if unit == "g":
            std = base_qty / Decimal("500")
        elif unit == "kg":
            std = base_qty * Decimal("2")
        elif unit == "斤":
            std = base_qty
        else:
            return None
        return "元/斤", "斤", std, group, f"共 {_fmt_num(std)} 斤", False
    if group == "乳品纯奶":
        if unit == "L":
            std = base_qty
            ml = base_qty * Decimal("1000")
        elif unit == "ml":
            std = base_qty / Decimal("1000")
            ml = base_qty
        else:
            return None
        return "元/L", "L", std, "乳品纯奶", f"共 {_fmt_num(ml)} ml", False
    if group == "乳品酸奶":
        if unit in {"g", "kg", "斤"}:
            if unit == "g":
                std = base_qty / Decimal("500")
            elif unit == "kg":
                std = base_qty * Decimal("2")
            else:
                std = base_qty
            return "元/斤", "斤", std, "乳品酸奶", f"共 {_fmt_num(std)} 斤", False
        if unit in {"ml", "L"}:
            if unit == "ml":
                std = base_qty / Decimal("500")
                ml = base_qty
            else:
                std = base_qty * Decimal("2")
                ml = base_qty * Decimal("1000")
            return "元/500ml", "500ml", std, "乳品酸奶", f"共 {_fmt_num(ml)} ml", False
        return None
    if group == "油":
        if unit == "L":
            std = base_qty
        elif unit == "ml":
            std = base_qty / Decimal("1000")
        else:
            return None
        return "元/L", "L", std, "油", f"共 {_fmt_num(std)} L", False
    if group == "调味":
        if unit in {"g", "kg", "斤"}:
            if unit == "g":
                std = base_qty / Decimal("500")
            elif unit == "kg":
                std = base_qty * Decimal("2")
            else:
                std = base_qty
            return "元/斤", "斤", std, "调味", f"共 {_fmt_num(std)} 斤", False
        if unit == "ml":
            std = base_qty / Decimal("500")
            ml = base_qty
        elif unit == "L":
            std = base_qty * Decimal("2")
            ml = base_qty * Decimal("1000")
        else:
            return None
        return "元/500ml", "500ml", std, "调味", f"共 {_fmt_num(ml)} ml", False
    if group == "抽纸":
        if unit != "抽":
            return None
        std = base_qty / Decimal("100")
        return "元/100抽", "100抽", std, "抽纸", f"共 {_fmt_num(base_qty)} 抽", False
    if group == "卷纸":
        if unit in {"g", "kg", "斤"}:
            if unit == "g":
                std = base_qty / Decimal("500")
            elif unit == "kg":
                std = base_qty * Decimal("2")
            else:
                std = base_qty
            return "元/斤", "斤", std, "卷纸_斤", f"共 {_fmt_num(std)} 斤", False
        if unit == "卷":
            return "元/卷", "卷", base_qty, "卷纸_卷", f"共 {_fmt_num(base_qty)} 卷", True
        return None
    if group == "进口洗衣液":
        if unit in {"g", "kg", "斤"}:
            if unit == "g":
                std = base_qty / Decimal("500")
            elif unit == "kg":
                std = base_qty * Decimal("2")
            else:
                std = base_qty
            return "元/斤", "斤", std, "进口洗衣液_斤", f"共 {_fmt_num(std)} 斤", False
        if unit in {"L", "ml"}:
            std = base_qty if unit == "L" else base_qty / Decimal("1000")
            return "元/L", "L", std, "进口洗衣液_L", f"共 {_fmt_num(std)} L", False
        return None
    if group == "进口凝珠":
        if unit != "颗":
            return None
        return "元/颗", "颗", base_qty, "进口凝珠", f"共 {_fmt_num(base_qty)} 颗", False
    if group == "进口牙膏":
        if unit == "g":
            std = base_qty / Decimal("100")
            return "元/100g", "100g", std, "进口牙膏", f"共 {_fmt_num(base_qty)} g", False
        if unit == "ml":
            std = base_qty / Decimal("100")
            return "元/100ml", "100ml", std, "进口牙膏", f"共 {_fmt_num(base_qty)} ml", False
        return None
    return None


def _in_range(value: float, range_key: str) -> bool:
    low, high = _UNIT_PRICE_RANGES[range_key]
    return math.isfinite(value) and low <= value <= high


def _out_of_range_side(value: Any, low: float, high: float) -> str:
    """Return explicit side only for a finite positive computed unit price."""
    try:
        number = float(value)
    except (TypeError, ValueError, OverflowError):
        return ""
    if not math.isfinite(number) or number <= 0:
        return ""
    if number < float(low):
        return "below_low"
    if number > float(high):
        return "above_high"
    return ""


_ROLL_WEIGHT_TOKEN_RE = re.compile(
    r"(?<![a-z0-9.])(\d+(?:\.\d+)?)\s*(kg|千克|公斤|g|克|斤)(?![a-z0-9])",
    re.IGNORECASE,
)
_ROLL_PER_ROLL_CONTEXT_RE = re.compile(r"(?:每卷|单卷|一卷|卷重|/\s*卷)")
_ROLL_TOTAL_CONTEXT_RE = re.compile(r"(?:整提|整箱|整袋|整包|总重|净重|一提|一箱|共\s*\d)")
_ROLL_MULTI_BUNDLE_RE = re.compile(r"(\d+|[一二两三四五六七八九十])\s*(提|箱)")
_ROLL_MIXED_RE = re.compile(r"(?:混装|组合装|混搭)",
                            re.IGNORECASE)
_ROLL_COUNT_RE = re.compile(r"(\d+)\s*卷")


def _roll_weight_grams(value: str, unit: str) -> Decimal:
    amount = Decimal(value)
    low = unit.casefold()
    if low in {"kg", "千克", "公斤"}:
        return amount * Decimal("1000")
    if low == "斤":
        return amount * Decimal("500")
    return amount


def _roll_paper_tokens(text: str) -> list[dict[str, Any]]:
    tokens: list[dict[str, Any]] = []
    for match in _ROLL_WEIGHT_TOKEN_RE.finditer(text or ""):
        start, end = match.span()
        before = text[max(0, start - 16):start]
        after = text[end:min(len(text), end + 24)]
        grams = _roll_weight_grams(match.group(1), match.group(2))
        multiplier = None
        is_bundle_mult = False
        mult_match = re.match(
            r"\s*[×xX*]\s*(\d+)\s*(卷|提|箱|件|组|包|袋|瓶|罐)?", after
        )
        if mult_match:
            multiplier = int(mult_match.group(1))
            munit = (mult_match.group(2) or "").strip()
            is_bundle_mult = munit in {"提", "箱", "件", "组"}
            is_roll_mult = munit in {"卷", ""}
        else:
            is_roll_mult = False
        per_roll = bool(
            _ROLL_PER_ROLL_CONTEXT_RE.search(before)
            or _ROLL_PER_ROLL_CONTEXT_RE.search(after[:12])
            or is_roll_mult
        )
        explicit_total = bool(_ROLL_TOTAL_CONTEXT_RE.search(before))
        tokens.append({
            "grams": grams,
            "text": match.group(0),
            "per_roll": per_roll,
            "bundle_mult": is_bundle_mult,
            "multiplier": multiplier,
            "explicit_total": explicit_total,
        })
    return tokens


def _resolve_roll_paper_spec(
    *,
    category: str,
    title: str,
    summary: str,
    unit: str | None,
    unit_value: Decimal | None,
    packs: int,
    buy: int | None,
    price_scope: str,
) -> tuple[str | None, Decimal | None, int, str]:
    """Return (unit, unit_value, packs, error_detail) for 纸品-卷纸.

    Whole-bundle total weight is treated as one weight package; explicit per-roll
    weight×N and roll-count-only paths stay compatible. Ambiguous single-roll weight
    is rejected rather than treated as a full bundle.
    """
    if category != "纸品-卷纸":
        return unit, unit_value, packs, ""
    _ = price_scope
    combined = f"{title or ''}\n{summary or ''}"
    tokens = _roll_paper_tokens(combined)
    if _ROLL_MIXED_RE.search(combined) and tokens:
        return unit, unit_value, packs, "roll_paper_mixed_pack_unclear"
    if not tokens:
        return unit, unit_value, packs, ""
    _cn_counts = {
        "一": 1, "二": 2, "两": 2, "三": 3, "四": 4, "五": 5,
        "六": 6, "七": 7, "八": 8, "九": 9, "十": 10,
    }

    def _multi_bundle_ambiguous(explicit_total: bool) -> bool:
        if explicit_total:
            return False
        if re.search(r"(?:每提|每箱|总重|净重|共\s*\d|一[提箱])", combined):
            return False
        for num, _bunit in _ROLL_MULTI_BUNDLE_RE.findall(combined):
            raw = str(num)
            try:
                count = int(raw) if raw.isdigit() else _cn_counts.get(raw, 1)
            except Exception:
                count = 1
            if count > 1:
                return True
        return False

    if len({t["grams"] for t in tokens}) > 1:
        return unit, unit_value, packs, "roll_paper_multiple_weights"
    # A bundle multiplier next to a single weight token (e.g. 2kg×2提) only passes
    # if the model captured the matching bundle count (otherwise ambiguous).
    for tok in tokens:
        if tok.get("bundle_mult"):
            n = int(tok.get("multiplier") or 0)
            if n > 0 and packs != n and (packs * int(buy or 1) != n):
                return unit, unit_value, packs, "roll_paper_multi_bundle_unclear"
    # Whole-bundle total weight: explicit total context or a non-per-roll weight >= 500g.
    total_candidates = [
        t for t in tokens
        if t["explicit_total"]
        or ((not t["per_roll"]) and t["grams"] >= Decimal("500"))
    ]
    if total_candidates:
        token = total_candidates[0]
        if _multi_bundle_ambiguous(bool(token["explicit_total"])):
            return unit, unit_value, packs, "roll_paper_multi_bundle_unclear"
        # Explicit/unique whole-bundle total weight: one weight package, never
        # multiply by roll count (fixes 2000g + 12 rolls double multiplication).
        return "g", token["grams"], 1, ""
    if unit not in {"g", "kg", "斤", "卷"}:
        return unit, unit_value, packs, ""
    # Small/per-roll weight: only explicit weight×roll multiplier or an explicit roll
    # count can establish a package; otherwise reject rather than guessing roll count.
    has_roll_count = bool(_ROLL_COUNT_RE.search(combined))
    has_per_roll_mult = any(t["per_roll"] and t.get("multiplier") for t in tokens)
    if not (has_roll_count or has_per_roll_mult):
        return unit, unit_value, packs, "roll_paper_missing_roll_count"
    return unit, unit_value, packs, ""


_QTY_MULT_RE = re.compile(
    r"(?<![\d.])(\d+(?:\.\d+)?)\s*"
    r"(?:g|kg|ml|l|斤|克|千克|公斤|毫升|升|抽|颗|粒|片|卷|个|只|支|枚|把|条|根)"
    r"\s*[×xX*]\s*(\d+(?:\.\d+)?)\s*"
    r"(?:盒|包|袋|瓶|罐|提|箱|件|组|个|支|桶|卷|颗|片)?",
    re.IGNORECASE,
)


# Inner count followed by a description of the outer packaging, not a multiplier.
# Quantities accept Arabic/full-width (normalized to ASCII by _paper_norm_field)
# and common Chinese numerals adjacent to the packaging unit.
_OUTER_NUM = r"(?:\d{1,7}|[一二两三四五六七八九]?十[一二三四五六七八九]?|[一二两三四五六七八九])"
_OUTER_INNER_TOKEN_RE = re.compile(
    rf"(?<![\d.一二两三四五六七八九十百千万])(?P<qty>{_OUTER_NUM})\s*(?P<unit>[包袋盒瓶罐卷支])(?!\s*(?:券|卡|邮|运费))"
)
_OUTER_OUTER_SUFFIX_RE = re.compile(
    rf"(?<![\d.一二两三四五六七八九十百千万])(?P<qty>{_OUTER_NUM})\s*(?P<box>[箱提组])\s*装"
)
_OUTER_OUTER_PREFIX_RE = re.compile(
    rf"(?:整单\s*(?:共|总共|一共|合计|总计)?|共|总共|一共|合计|总计)\s*"
    rf"(?P<qty>{_OUTER_NUM})\s*(?P<box>[箱提组])(?:\s*装)?"
)
_OUTER_PER_BOX_RE = re.compile(
    rf"每\s*(?P<box>[箱提组])\s*(?:装|含|有|共|总共|合计|总计|:|：)?\s*"
    rf"(?P<qty>{_OUTER_NUM})\s*(?P<unit>[包袋盒瓶罐卷支])"
    rf"(?:\s*[xX*]\s*(?P<factor>{_OUTER_NUM})\s*(?P=box))?"
)
_OUTER_PER_ITEM_RE = re.compile(
    rf"每\s*件\s*(?:装|含|有|共|总共|合计|总计|:|：)?\s*(?P<qty>{_OUTER_NUM})\s*(?P<unit>[包袋盒瓶罐卷支])"
)
_OUTER_PER_ITEM_BOX_RE = re.compile(
    rf"每\s*件\s*(?:装|含|有|共|总共|合计|总计|:|：)?\s*(?P<qty>{_OUTER_NUM})\s*(?P<box>[箱提组])"
)
_OUTER_ORDER_RE = re.compile(
    rf"(?P<verb>拍下?|下单)\s*(?P<qty>{_OUTER_NUM})\s*(?P<unit>件|箱|提|组)"
)
_OUTER_ORDER_NEG_RE = re.compile(r"(?:无需|不需要|不用|不要|不是|并非|不可|不能|勿|莫|别|非|不)\s*$")
_OUTER_TOTAL_INNER_PREFIX_RE = re.compile(r"(?:共|总共|一共|合计|总计)\s*$")
_CN_DIGITS = {"一": 1, "二": 2, "两": 2, "三": 3, "四": 4, "五": 5, "六": 6, "七": 7, "八": 8, "九": 9}
_OUTER_PACK_RE = _OUTER_OUTER_SUFFIX_RE
_ORDER_ITEMS_RE = _OUTER_ORDER_RE


def _outer_qty(raw: str) -> int | None:
    text = str(raw or "").strip()
    if not text:
        return None
    if text.isdigit():
        value = int(text)
        return value if value > 0 else None
    text = text.replace("两", "二")
    if "十" in text:
        parts = text.split("十")
        if len(parts) != 2:
            return None
        tens_s, ones_s = parts
        if not tens_s:
            tens = 1
        elif tens_s in _CN_DIGITS and _CN_DIGITS[tens_s] > 0:
            tens = _CN_DIGITS[tens_s]
        else:
            return None
        if not ones_s:
            ones = 0
        elif ones_s in _CN_DIGITS and _CN_DIGITS[ones_s] > 0:
            ones = _CN_DIGITS[ones_s]
        else:
            return None
        value = tens * 10 + ones
        return value if value > 0 else None
    if len(text) == 1 and text in _CN_DIGITS:
        return _CN_DIGITS[text]
    return None


def _outer_inner_total_mark(text: str, start: int) -> bool:
    """Mark an inner count as whole-order total only when not per-item/per-box."""
    prefix = text[max(0, start - 16):start].rstrip()
    if re.search(r"每\s*(?:件|箱|提|组|包)\s*(?:共|总共|合计|总计)?\s*$", prefix):
        return False
    if re.search(r"整单\s*(?:共|总共|合计|总计)?\s*$", prefix):
        return True
    return bool(_OUTER_TOTAL_INNER_PREFIX_RE.search(prefix))


def _outer_parse_field(text: str) -> dict[str, list[dict[str, Any]]]:
    parsed: dict[str, list[dict[str, Any]]] = {
        "inner": [], "outer": [], "per_box": [], "per_item": [],
        "per_item_boxes": [], "orders": [],
    }
    skip_spans: list[tuple[int, int]] = []
    for m in _OUTER_PER_BOX_RE.finditer(text):
        qty = _outer_qty(m["qty"])
        if qty is None:
            continue
        factor = _outer_qty(m["factor"]) if m["factor"] else None
        skip_spans.append((m.start(), m.end()))
        parsed["per_box"].append({
            "qty": qty, "unit": m["unit"], "box": m["box"], "factor": factor,
            "pos": m.start(),
        })
    for m in _OUTER_PER_ITEM_RE.finditer(text):
        qty = _outer_qty(m["qty"])
        if qty is None:
            continue
        skip_spans.append((m.start(), m.end()))
        parsed["per_item"].append({
            "qty": qty, "unit": m["unit"], "pos": m.start(),
        })
    for m in _OUTER_PER_ITEM_BOX_RE.finditer(text):
        qty = _outer_qty(m["qty"])
        if qty is None:
            continue
        skip_spans.append((m.start(), m.end()))
        parsed["per_item_boxes"].append({
            "qty": qty, "box": m["box"], "pos": m.start(),
        })

    def _in_skip(pos: int) -> bool:
        return any(a <= pos < b for a, b in skip_spans)

    for m in _OUTER_INNER_TOKEN_RE.finditer(text):
        if _in_skip(m.start()):
            continue
        qty = _outer_qty(m["qty"])
        if qty is None:
            continue
        parsed["inner"].append({
            "qty": qty, "unit": m["unit"], "pos": m.start(),
            "total_mark": _outer_inner_total_mark(text, m.start()),
        })

    prefix_spans: list[tuple[int, int]] = []
    for m in _OUTER_OUTER_PREFIX_RE.finditer(text):
        if _in_skip(m.start()):
            continue
        if re.search(r"每\s*(?:件|箱|提|组)\s*$", text[max(0, m.start() - 8):m.start()]):
            continue
        qty = _outer_qty(m["qty"])
        if qty is None:
            continue
        prefix_spans.append((m.start(), m.end()))
        parsed["outer"].append({
            "qty": qty, "box": m["box"], "pos": m.start(),
            "total_mark": True, "suffix": False,
        })
    for m in _OUTER_OUTER_SUFFIX_RE.finditer(text):
        if any(a <= m.start() < b for a, b in prefix_spans) or _in_skip(m.start()):
            continue
        qty = _outer_qty(m["qty"])
        if qty is None:
            continue
        parsed["outer"].append({
            "qty": qty, "box": m["box"], "pos": m.start(),
            "total_mark": False, "suffix": True,
        })

    for m in _OUTER_ORDER_RE.finditer(text):
        qty = _outer_qty(m["qty"])
        if qty is None:
            continue
        before = text[max(0, m.start() - 10):m.start()].rstrip()
        positive = not bool(_OUTER_ORDER_NEG_RE.search(before))
        parsed["orders"].append({
            "qty": qty, "unit": m["unit"], "pos": m.start(), "positive": positive,
        })
    return parsed


def _outer_detail(inner: Any, outer: Any) -> str:
    inner_s = ",".join(str(x) for x in inner) if isinstance(inner, (list, tuple, set)) else str(inner)
    outer_s = ",".join(str(x) for x in outer) if isinstance(outer, (list, tuple, set)) else str(outer)
    return f"outer_pack_double_count:inner={inner_s or '?'},outer={outer_s or '?'}"


def _outer_pb_detail(per_boxes: list[dict[str, Any]]) -> str:
    """Build a stable detail string from homogeneous, separately sorted fields."""
    qtys = sorted({int(p["qty"]) for p in per_boxes})
    boxes = sorted({str(p["box"]) for p in per_boxes})
    units = sorted({str(p["unit"]) for p in per_boxes})
    factors = sorted({
        int(p["factor"]) for p in per_boxes if p.get("factor") is not None
    })
    parts = ["box=" + "/".join(boxes)] if boxes else []
    if units:
        parts.append("unit=" + "/".join(units))
    parts.append(
        "factor=" + ",".join(str(v) for v in factors) if factors else "factor=missing"
    )
    return _outer_detail(qtys or "?", parts)


def _outer_pack_conflict(title: str, summary: str, packs: int, buy: int | None) -> str:
    """Reject a second multiplication of a stated total by its outer carton count."""
    fields = tuple(_paper_norm_field(v) for v in (title, summary))
    main_fields = tuple(_paper_main_text_only(field) for field in fields)
    parsed_fields = [_outer_parse_field(field) for field in main_fields]
    inner_tokens = [t for p in parsed_fields for t in p["inner"]]
    outer_tokens = [t for p in parsed_fields for t in p["outer"]]
    per_boxes = [t for p in parsed_fields for t in p["per_box"]]
    per_items = [t for p in parsed_fields for t in p["per_item"]]
    per_item_boxes = [t for p in parsed_fields for t in p["per_item_boxes"]]
    orders = [o for p in parsed_fields for o in p["orders"] if o["positive"]]
    order_vals = sorted({o["qty"] for o in orders})
    box_orders = [o for o in orders if o["unit"] in ("箱", "提", "组")]
    item_orders = [o for o in orders if o["unit"] == "件"]

    if not (inner_tokens or outer_tokens or per_boxes or per_items or per_item_boxes):
        return ""
    has_outer_context = bool(
        outer_tokens or per_boxes or box_orders or (per_items and item_orders)
    )
    explicit_inner_total = any(t.get("total_mark") for t in inner_tokens)
    if not has_outer_context and not explicit_inner_total:
        return ""

    inner_vals = sorted({t["qty"] for t in inner_tokens})
    inner_units = sorted({t["unit"] for t in inner_tokens})
    outer_vals = sorted({t["qty"] for t in outer_tokens})
    outer_units = sorted({t["box"] for t in outer_tokens})

    # Conflicting main-product evidence must not pick the first convenient match.
    if len(order_vals) > 1 or len({o["unit"] for o in orders}) > 1:
        return _outer_detail(inner_vals or "?", outer_vals or "?")
    if len(inner_vals) > 1 or len(inner_units) > 1:
        return _outer_detail(inner_vals or "?", outer_vals or "?")
    if len(outer_vals) > 1 or len(outer_units) > 1:
        return _outer_detail(inner_vals or "?", outer_vals or "?")
    # Group repeated/complementary per-box evidence by (box, inner unit, qty).
    # A missing multiplier means "not provided", never 0/1 or a conflicting value.
    pb_groups: dict[tuple[str, str, int], set[int]] = {}
    for p in per_boxes:
        key = (str(p["box"]), str(p["unit"]), int(p["qty"]))
        group = pb_groups.setdefault(key, set())
        if p.get("factor") is not None:
            group.add(int(p["factor"]))
    if len(pb_groups) > 1:
        return _outer_pb_detail(per_boxes)
    pb: dict[str, Any] | None = None
    if pb_groups:
        (pb_box, pb_unit, pb_qty), factor_set = next(iter(pb_groups.items()))
        factors = sorted(factor_set)
        if len(factors) > 1:
            return _outer_pb_detail(per_boxes)
        pb = {
            "qty": pb_qty,
            "unit": pb_unit,
            "box": pb_box,
            "factor": factors[0] if factors else None,
        }
    pi_specs = sorted({(p["qty"], p["unit"]) for p in per_items})
    if len(pi_specs) > 1:
        return _outer_detail(sorted({p["qty"] for p in per_items}), order_vals or "?")
    pib: dict[str, Any] | None = None
    if per_item_boxes:
        pib_specs = sorted({
            (str(p["box"]), int(p["qty"])) for p in per_item_boxes
        })
        if len(pib_specs) > 1:
            return _outer_detail(
                sorted({int(p["qty"]) for p in per_item_boxes}),
                sorted({str(p["box"]) for p in per_item_boxes}),
            )
        pib_box, pib_qty = pib_specs[0]
        pib = {"box": pib_box, "qty": pib_qty}
    if len(order_vals) == 1 and order_vals[0] <= 0:
        return _outer_detail(inner_vals or "?", outer_vals or "?")

    X = inner_vals[0] if len(inner_vals) == 1 else None
    E = order_vals[0] if len(order_vals) == 1 else None
    buy_eff = buy or 1

    # Affirmative order quantity must match buy_quantity even without outer packaging context.
    if orders and (E is None or buy_eff != E):
        return _outer_detail(
            X if X is not None else (pb["qty"] if pb is not None else "?"),
            E if E is not None else "?",
        )

    # Explicit whole-order total T (packs) must match packs_per_item * buy_quantity.
    total_vals: list[int] = []
    if X is not None and any(t.get("total_mark") for t in inner_tokens):
        total_vals.append(int(X))
    if (
        pb is not None
        and outer_tokens
        and outer_vals
        and any(t.get("total_mark") for t in outer_tokens)
        and (not outer_units or set(outer_units) == {pb["box"]})
    ):
        total_vals.append(int(pb["qty"]) * int(outer_vals[0]))
    T: int | None = None
    if total_vals:
        totals = sorted(set(total_vals))
        if len(totals) > 1:
            return _outer_detail(totals, "conflicting_total")
        T = totals[0]
        if int(packs) * buy_eff != T:
            return _outer_detail(T, f"packs={packs},buy={buy_eff}")

    if not has_outer_context:
        return ""

    # Per-item declaration + affirmative items order: check item count and inner packs separately.
    if per_items and item_orders:
        q = per_items[0]["qty"]
        if E is None or buy_eff != E or packs != q:
            return _outer_detail(q, E or "?")
        if not (per_boxes or outer_tokens or box_orders):
            return ""

    # Per-container declaration (每箱/每提/每组 X包) with a stated outer count.
    if pb is not None:
        q, inner_unit, box_unit = pb["qty"], pb["unit"], pb["box"]
        if inner_units and set(inner_units) != {inner_unit}:
            return _outer_detail(inner_vals or "?", outer_vals or box_unit)
        if outer_units and set(outer_units) != {box_unit}:
            return _outer_detail(X if X is not None else q, outer_vals or "?")
        # A box-container order must use the same declared box unit.
        if box_orders and any(o["unit"] != box_unit for o in box_orders):
            return _outer_detail(q, box_unit)
        if pib is not None and pib["box"] != box_unit:
            return _outer_detail(q, pib["box"])
        counts: list[int] = []
        if pb.get("factor") is not None:
            counts.append(int(pb["factor"]))
        for t in outer_tokens:
            if t["box"] == box_unit:
                counts.append(int(t["qty"]))
        for o in box_orders:
            if o["unit"] == box_unit:
                counts.append(int(o["qty"]))
        count_set = sorted(set(counts))
        if len(count_set) > 1:
            return _outer_detail(q, count_set)
        N = count_set[0] if count_set else None
        physical = q * N if N is not None else None
        if X is not None and N is not None and physical is not None:
            if X == physical:
                pass
            elif X == q:
                # A bare 每箱/每提 statement cannot by itself exempt X×N;
                # require an explicit same-unit multiplier/affirmative order.
                if not (
                    pb.get("factor") is not None
                    or (
                        orders
                        and E is not None
                        and E == N
                        and any(o["unit"] == box_unit for o in orders)
                    )
                ):
                    return _outer_detail(X, N)
            else:
                return _outer_detail(X, N)
        expected_from_pib: int | None = None
        if pib is not None:
            expected_from_pib = q * int(pib["qty"])
            if per_items:
                pi_q, pi_u = per_items[0]["qty"], per_items[0]["unit"]
                if pi_u != inner_unit or pi_q != expected_from_pib:
                    return _outer_detail(q, expected_from_pib)
        if T is not None:
            if N is not None and physical is not None and physical != T:
                return _outer_detail(q, f"total={T},boxes={N}")
            if (
                pib is not None
                and item_orders
                and E is not None
                and expected_from_pib is not None
                and expected_from_pib * E != T
            ):
                return _outer_detail(q, f"total={T},item_boxes={pib['qty']},orders={E}")
            if per_items and item_orders and E is not None:
                if int(per_items[0]["qty"]) * E != T:
                    return _outer_detail(q, f"total={T},per_item={per_items[0]['qty']},orders={E}")
        if orders:
            if box_orders:
                # Ordering by box/提/组: packs is per box and buy is boxes ordered.
                if N is None or E != N or packs != q:
                    return _outer_detail(q, N if N is not None else E)
                return ""
            if item_orders:
                if pib is not None:
                    expected_packs = expected_from_pib
                    if packs != expected_packs:
                        return _outer_detail(q, expected_packs)
                    return ""
                if per_items:
                    pi_q, pi_u = per_items[0]["qty"], per_items[0]["unit"]
                    if pi_u != inner_unit:
                        return _outer_detail(q, N if N is not None else pi_q)
                    if N is not None and physical is not None and pi_q != physical:
                        return _outer_detail(q, physical)
                    if packs != pi_q:
                        return _outer_detail(q, pi_q)
                    return ""
                if T is not None:
                    # Global total/order checks already verified packs*buy==T and buy==E;
                    # physical box count (when present) was cross-checked against T above.
                    return ""
                expected_packs = physical if physical is not None else q
                if packs != expected_packs:
                    return _outer_detail(q, expected_packs)
                return ""
            return _outer_detail(q, N if N is not None else q)
        if T is not None:
            return ""
        if N is None:
            if pib is not None:
                item_total = q * int(pib["qty"])
                if (packs == item_total and buy_eff == 1) or (
                    packs == q and buy_eff == int(pib["qty"])
                ):
                    return ""
                return _outer_detail(q, pib["qty"])
            return ""
        if physical is None:
            return ""
        if (packs == q and buy_eff == N) or (packs == physical and buy_eff == 1):
            return ""
        return _outer_detail(q, N)

    if X is None:
        return ""
    if not outer_tokens and box_orders:
        # e.g. affirmative outer-box order without a 每箱 declaration
        N = box_orders[0]["qty"] if len(box_orders) == 1 else None
        if N:
            # handled by explicit order below when packs matches X
            pass
    if not outer_tokens:
        if not orders:
            return ""
        if E is None or buy_eff != E:
            return _outer_detail(X, E or "?")
        if T is not None:
            return ""
        if packs != X:
            return _outer_detail(X, E or "?")
        return ""

    N = outer_vals[0]
    if N <= 1:
        return ""
    strong_total = any(t.get("total_mark") for t in inner_tokens) or any(
        t.get("total_mark") for t in outer_tokens
    )
    if T is not None:
        return ""
    if strong_total:
        if packs != X or buy_eff != 1:
            return _outer_detail(X, N)
        return ""
    if orders:
        if E is None or buy_eff != E or packs != X:
            return _outer_detail(X, N)
        return ""
    if packs != X or buy_eff != 1:
        return _outer_detail(X, N)
    return ""


def _quantity_multiplier_conflict(
    title: str, summary: str, packs: int, buy: int | None, *, category: str = ""
) -> str:
    """Detect explicit `spec×N` title conflicts with model packs/buy quantities."""
    cat = str(category or "").strip()
    if cat in CONTROLLED_CATEGORIES and _category_group(cat) == "抽纸":
        # Gift package counts never participate in main-product quantity validation.
        combined = (
            f"{_paper_main_text_only(_paper_norm_field(title))}\n"
            f"{_paper_main_text_only(_paper_norm_field(summary))}"
        )
    else:
        combined = f"{title or ''}\n{summary or ''}"
    for match in _QTY_MULT_RE.finditer(combined):
        raw_n = match.group(2)
        try:
            dec = Decimal(raw_n)
        except (InvalidOperation, ValueError):
            continue
        if dec <= 0 or dec != dec.to_integral_value() or dec > Decimal(MAX_PLAUSIBLE_QTY):
            continue
        n = int(dec)
        if n <= 1:
            continue
        if packs == n:
            continue
        model_total = packs * int(buy or 1)
        if model_total == n:
            continue
        # Under-counting a title multiplier computes a higher (less risky) unit price and
        # has historically been tolerated; only over-counting (e.g. 250ml×24盒 extracted
        # as 96 boxes) can manufacture an artificially low unit price.
        if model_total < n:
            continue
        return f"pack_quantity_conflict:model_packs={packs},title_multiplier={n}"
    return ""


def pricing_uncertainties(analysis: Any, category: Any) -> list[str]:
    """Parse analysis uncertainties and drop only unambiguous missing-roll-count notes."""
    raw = _get(analysis, "uncertainties", []) or []
    if isinstance(raw, str):
        raw = [raw]
    try:
        items = (
            [str(x).strip() for x in raw if str(x).strip()]
            if isinstance(raw, (list, tuple))
            else (["uncertainties_invalid"] if raw else [])
        )
    except Exception:
        items = ["uncertainties_invalid"]
    if str(category or "").strip() != "纸品-卷纸":
        return items
    protected = re.compile(
        r"(?:价|元|金额|重量|克|kg|g|斤|总重|套数|套|凑单|满减|返|券|优惠|数量|件数|提数|包装|规格|"
        r"单卷|每卷|卷重|\d+(?:\.\d+)?\s*(?:g|kg|ml|l|斤|克|千克|公斤|毫升|升))",
        re.IGNORECASE,
    )
    roll_only = re.compile(
        r"(?:缺|未|无|没|不详|未标|未注|未说明|不清楚|未知|不明).{0,8}卷数"
        r"|卷数.{0,8}(?:缺|未|无|没|不详|未知|不明)"
        r"|几卷|多少卷"
    )
    filtered: list[str] = []
    for item in items:
        if roll_only.search(item) and not protected.search(item):
            continue
        filtered.append(item)
    return filtered


def _normalize_price_scope(analysis: Any) -> str:
    raw = str(_get(analysis, "price_scope", "") or "").strip().lower()
    if raw:
        if raw in {"total_cash", "order", "order_level"}:
            return "order_total"
        if raw in {"unit", "per_unit", "unit_implied"}:
            return "per_item"
        return raw
    legacy = str(_get(analysis, "price_meaning", "") or "").strip().lower()
    if legacy == "total_cash":
        return "order_total"
    if legacy == "unit_implied":
        return "per_item"
    if legacy == "conditional_unclear":
        return "conditional_unclear"
    return ""


def _normalize_rebate_scope(analysis: Any, *, has_cash: bool) -> str:
    raw = _get(analysis, "rebate_scope", None)
    if raw is not None and str(raw).strip():
        return str(raw).strip().lower()
    if has_cash:
        return "order_total"
    legacy = _get(analysis, "rebate_value", None)
    if legacy is not None:
        try:
            if float(legacy) > 0:
                return "order_total"
        except (TypeError, ValueError):
            pass
    return "none"


def _raw_rebate_cash(analysis: Any) -> Any:
    value = _get(analysis, "rebate_cash_value", None)
    if value is not None:
        return value
    return _get(analysis, "rebate_value", 0)


def compute_price(
    analysis: Any,
    *,
    title: str,
    summary: str,
    dairy_import_only: bool = False,
    custom_categories: dict[str, Any] | None = None,
) -> CalcResult:
    """Deterministically convert LLM atomic extraction into order-level + standard unit prices."""
    category = str(_get(analysis, "category", "") or "").strip()
    custom_cfg: dict[str, Any] | None = None
    if category in CONTROLLED_CATEGORIES:
        group = _category_group(category)
        if not group:
            return CalcResult(False, "category_invalid", category=category)
    else:
        custom_cfg = custom_category_config(category, custom_categories)
        if custom_cfg is None:
            return CalcResult(False, "category_invalid", category=category)
        group = f"custom:{custom_cfg.get('unit_mode')}"

    # (1) Import verification MUST run before every other branch (confidence/price/quantity).
    # Custom categories are isolated: only their own import_only switch applies (never
    # builtin 乳品/进口 prefixes or the global dairy_import_only switch).
    import_verified = False
    if custom_cfg is not None:
        if bool(custom_cfg.get("import_only", False)):
            ok_import, why = validate_import_evidence(analysis, title, summary)
            if not ok_import:
                return CalcResult(False, "non_import", detail=why, category=category, group=group)
            import_verified = True
    elif category.startswith(IMPORT_CATEGORY_PREFIX) or (
        dairy_import_only and category.startswith("乳品-")
    ):
        ok_import, why = validate_import_evidence(analysis, title, summary)
        if not ok_import:
            return CalcResult(False, "non_import", detail=why, category=category, group=group)
        import_verified = True

    paper_reason, paper_detail = validate_paper_zhang_chou(
        category=category, title=title, summary=summary, analysis=analysis
    )
    if paper_reason:
        brand_e = str(_get(analysis, "brand", "") or "").strip()
        series_e = str(_get(analysis, "series_or_product", "") or "").strip()
        return CalcResult(
            False,
            paper_reason,
            detail=paper_detail,
            category=category,
            group=group,
            price_scope=_normalize_price_scope(analysis),
            brand=brand_e,
            series_or_product=series_e,
            product_key=normalize_product_key(series_e),
        )

    brand = str(_get(analysis, "brand", "") or "").strip()
    series = str(_get(analysis, "series_or_product", "") or "").strip()
    product_key = normalize_product_key(series)
    raw_risk_flags = _get(analysis, "risk_flags", []) or []
    if isinstance(raw_risk_flags, str):
        raw_risk_flags = [raw_risk_flags]
    risk_flags: list[str] = []
    if isinstance(raw_risk_flags, (list, tuple)):
        for flag in raw_risk_flags:
            text = str(flag or "").strip()
            if text and text not in risk_flags:
                risk_flags.append(text)
    processed_meat = detect_processed_meat_risk(category, analysis, title=title, summary=summary)
    if processed_meat:
        if PROCESSED_MEAT_RISK_FLAG not in risk_flags:
            risk_flags.append(PROCESSED_MEAT_RISK_FLAG)
        if product_key:
            product_key = f"{product_key}{PROCESSED_MEAT_MARKER}"
    tissue_size = normalize_tissue_size(_get(analysis, "tissue_size"))
    layers_raw = _get(analysis, "tissue_layers")
    tissue_layers: int | None = None
    if layers_raw not in (None, ""):
        layer_dec = _dec(layers_raw)
        if layer_dec is not None and layer_dec == layer_dec.to_integral_value() and layer_dec > 0:
            tissue_layers = int(layer_dec)
    if custom_cfg is not None:
        # Custom categories never inherit built-in paper layer/size bucketing.
        tissue_size = None
        tissue_layers = None
    price_scope = _normalize_price_scope(analysis)
    declared_rebate_raw = _raw_rebate_cash(analysis)
    declared_rebate = _dec(declared_rebate_raw)
    has_cash_rebate = declared_rebate is not None and declared_rebate > 0
    rebate_scope = _normalize_rebate_scope(analysis, has_cash=has_cash_rebate)
    already_after = bool(_get(analysis, "price_already_after_rebate", False))
    points_text = str(_get(analysis, "rebate_points_text", "") or "").strip()

    evidence_raw = _get(analysis, "evidence_quotes", []) or []
    if isinstance(evidence_raw, str):
        evidence_raw = [evidence_raw]
    evidence_list = (
        [str(x).strip() for x in evidence_raw if str(x).strip()]
        if isinstance(evidence_raw, (list, tuple))
        else []
    )
    uncertainty_list = pricing_uncertainties(analysis, category)

    base = CalcResult(
        False,
        category=category,
        group=group,
        price_scope=price_scope,
        rebate_scope=rebate_scope,
        price_already_after_rebate=already_after,
        brand=brand,
        series_or_product=series,
        product_key=product_key,
        tissue_size=tissue_size,
        tissue_layers=tissue_layers,
        evidence_quotes=evidence_list,
        points_text=points_text,
        warnings=[PROCESSED_MEAT_RISK_FLAG] if processed_meat else [],
        risk_flags=risk_flags,
        is_import_verified=import_verified,
    )

    # Reject inflated quantities before a partial quote can reach price memory.
    model_packs = _positive_int(_get(analysis, "packs_per_item"))
    if model_packs:
        conflict = _outer_pack_conflict(
            title, summary, model_packs, _positive_int(_get(analysis, "buy_quantity"))
        )
        if conflict:
            base.invalid_reason = "quantity_conflict"
            base.detail = conflict
            return base

    # (2) Evidence / confidence gates (ledger + display both require trustworthy parse).
    confidence = str(_get(analysis, "parse_confidence", "") or "").strip().lower()
    if confidence != "high":
        base.invalid_reason = "confidence_not_high"
        base.detail = f"parse_confidence={confidence or 'missing'}"
        return base
    if not evidence_list:
        base.invalid_reason = "missing_evidence"
        return base
    if uncertainty_list:
        base.invalid_reason = "uncertain_parse"
        base.detail = "|".join(uncertainty_list)[:200]
        return base

    if price_scope not in {"order_total", "per_item", "per_pack"}:
        base.invalid_reason = "price_meaning_conditional"
        base.detail = f"price_scope={price_scope or 'missing'}"
        return base
    if rebate_scope not in {"order_total", "per_item", "none"}:
        base.invalid_reason = "price_meaning_conditional"
        base.detail = f"rebate_scope={rebate_scope}"
        return base
    if not brand:
        base.invalid_reason = "missing_brand"
        return base
    if not series or not product_key:
        base.invalid_reason = "missing_product"
        return base

    # (3) Strict numeric validation (no silent defaults to 1; reject NaN/Inf/non-integers).
    packs = _positive_int(_get(analysis, "packs_per_item"))
    if packs is None:
        base.invalid_reason = "invalid_quantity"
        base.detail = f"packs_per_item={_get(analysis, 'packs_per_item')!r}"
        return base
    base.packs_per_item = packs
    raw_buy = _get(analysis, "buy_quantity", None)
    buy: int | None
    if raw_buy is None:
        buy = None
    else:
        buy = _positive_int(raw_buy)
        if buy is None:
            base.invalid_reason = "invalid_quantity"
            base.detail = f"buy_quantity={raw_buy!r}"
            return base
    base.buy_quantity = buy
    if buy is None and price_scope == "order_total":
        base.invalid_reason = "invalid_quantity"
        base.detail = "buy_quantity missing for order_total"
        return base

    price = _dec(_get(analysis, "final_cash_price"))
    if price is None or price <= 0:
        base.invalid_reason = "missing_price"
        base.detail = f"final_cash_price={_get(analysis, 'final_cash_price')!r}"
        return base

    if declared_rebate is None or declared_rebate < 0:
        base.invalid_reason = "missing_price"
        base.detail = f"rebate_cash_value={declared_rebate_raw!r}"
        return base
    raw_already = _get(analysis, "price_already_after_rebate", False)
    if not isinstance(raw_already, bool):
        base.invalid_reason = "price_meaning_conditional"
        base.detail = "price_already_after_rebate_not_bool"
        return base
    base.declared_rebate_cash = float(declared_rebate)

    unit_value = _dec(_get(analysis, "unit_spec_value"))
    unit_raw = _get(analysis, "unit_spec_unit", "")
    if custom_cfg is not None:
        unit = normalize_custom_unit(unit_raw, custom_cfg.get("unit_mode"))
        if not unit and _unit_key(unit_raw) is not None:
            base.invalid_reason = "unit_incompatible"
            base.detail = f"group={group}, unit={_unit_key(unit_raw)}"
            return base
    else:
        unit = _unit_key(unit_raw)
    if unit_value is None or unit_value <= 0 or not unit:
        base.invalid_reason = "missing_spec"
        base.detail = f"unit_spec_value={_get(analysis, 'unit_spec_value')!r}, unit={unit_raw!r}"
        return base
    base.unit_spec_value = float(unit_value)
    base.unit_spec_unit = unit

    # v1.1.13: explicit title spec×N vs model quantity conflict (e.g. 250ml×24盒
    # mistakenly extracted as 96 boxes) must go to manual-review branch, never ledger/memory.
    qty_conflict = _quantity_multiplier_conflict(title, summary, packs, buy, category=category)
    if qty_conflict:
        base.invalid_reason = "quantity_conflict"
        base.detail = qty_conflict
        return base
    if category == "纸品-卷纸":
        resolved_unit, resolved_value, resolved_packs, roll_err = _resolve_roll_paper_spec(
            category=category,
            title=title,
            summary=summary,
            unit=unit,
            unit_value=unit_value,
            packs=packs,
            buy=buy,
            price_scope=price_scope,
        )
        if roll_err:
            base.invalid_reason = (
                "missing_spec" if roll_err == "roll_paper_missing_roll_count"
                else "quantity_conflict"
            )
            base.detail = roll_err
            return base
        if (
            resolved_unit != unit
            or resolved_value != unit_value
            or resolved_packs != packs
        ):
            unit = resolved_unit
            unit_value = resolved_value
            packs = resolved_packs
            base.packs_per_item = packs
            base.unit_spec_value = float(unit_value) if unit_value is not None else None
            base.unit_spec_unit = unit

    # (4) Partial display-only unit price when buy_quantity is unknown (per_item / per_pack only).
    if buy is None:
        if price_scope == "per_item":
            base_qty = unit_value * Decimal(packs)
            label_unit_basis = f"{_fmt_num(unit_value)}{_UNIT_DISPLAY[unit]} × {packs}"
        else:  # per_pack
            base_qty = unit_value
            label_unit_basis = f"{_fmt_num(unit_value)}{_UNIT_DISPLAY[unit]}"
        if custom_cfg is not None:
            conv = _custom_standard_conversion(
                str(custom_cfg.get("unit_mode")), unit, base_qty
            )
        else:
            conv = _standard_conversion(group, unit, base_qty)
        if conv is None:
            base.invalid_reason = "unit_incompatible"
            base.detail = f"group={group}, unit={unit}"
            return base
        label, suffix, std_units, range_key, _total, display_only_unit = conv
        if custom_cfg is not None:
            range_key = f"custom:{category}"
        elif category in _UNIT_PRICE_RANGES:
            range_key = category
        if std_units <= 0:
            base.invalid_reason = "invalid_quantity"
            return base
        if display_only_unit:
            # e.g. rolls-only: still only display, never ledger.
            pass
        # Rebate allocation without order quantity:
        partial_rebate_excluded = False
        applied_unit_rebate = Decimal("0")
        if already_after or rebate_scope == "none":
            applied_unit_rebate = Decimal("0")
            if rebate_scope == "order_total" and declared_rebate > 0:
                partial_rebate_excluded = True
        elif rebate_scope == "order_total":
            # Cannot allocate an order-level rebate to a single item without order quantity.
            partial_rebate_excluded = True
        elif rebate_scope == "per_item":
            if price_scope == "per_item":
                applied_unit_rebate = declared_rebate
            else:  # price is per small pack; one item = packs packs
                applied_unit_rebate = declared_rebate / Decimal(packs)
        partial_net = price - applied_unit_rebate
        if partial_net <= 0:
            base.invalid_reason = "missing_price"
            base.detail = "rebate_exceeds_item_price"
            return base
        partial_unit = float(partial_net / std_units)
        if custom_cfg is not None:
            low, high = _custom_range(custom_cfg)
            in_range = math.isfinite(partial_unit) and low <= partial_unit <= high
        else:
            low, high = _UNIT_PRICE_RANGES[range_key]
            in_range = _in_range(partial_unit, range_key)
        if not in_range:
            base.invalid_reason = "out_of_range"
            base.detail = (
                f"partial {partial_unit:.4f} {label} not in range "
                f"[{low}, {high}]"
            )
            side = _out_of_range_side(partial_unit, low, high)
            base.out_of_range_side = side
            if math.isfinite(partial_unit):
                base.computed_unit_price = partial_unit
            if side == "below_low":
                base.order_total_known = False
                base.ledger_eligible = False
                base.standard_unit_label = label
                base.standard_unit_suffix = suffix
                base.partial_unit_price = partial_unit
                base.partial_unit_label = label
                base.partial_unit_suffix = suffix
                base.partial_spec_text = label_unit_basis
            return base
        base.computed_unit_price = partial_unit
        base.ok = True
        base.invalid_reason = "missing_quantity"
        base.detail = "buy_quantity missing; display-only unit price"
        base.partial_unit_price = partial_unit
        base.partial_unit_label = label
        base.partial_unit_suffix = suffix
        base.partial_rebate_excluded = partial_rebate_excluded
        base.partial_spec_text = label_unit_basis
        try:
            units_per_item = float(std_units) if price_scope == "per_item" else float(std_units) * float(packs)
            base.partial_units_per_item = units_per_item
        except (TypeError, ValueError, OverflowError):
            base.partial_units_per_item = 0.0
        base.standard_unit_label = label
        base.standard_unit_suffix = suffix
        base.range_key = range_key
        base.effective_unit_price = partial_unit
        base.cash_unit_price = float(price / std_units)
        base.order_total_known = False
        base.ledger_eligible = False
        base.display_only = True
        return base

    # (5) Order-level normalization: cash × scope -> order cash; rebate × scope -> order rebate.
    assert buy is not None
    pairs = packs * buy
    if price_scope == "order_total":
        order_cash_raw = price
    elif price_scope == "per_item":
        order_cash_raw = price * Decimal(buy)
    else:  # per_pack
        order_cash_raw = price * Decimal(pairs)
    order_cash = _safe_q2(order_cash_raw)
    if order_cash is None or order_cash <= 0:
        base.invalid_reason = "missing_price"
        base.detail = "order_cash_invalid"
        return base

    if already_after or rebate_scope == "none":
        order_rebate_raw = Decimal("0")
    elif rebate_scope == "order_total":
        order_rebate_raw = declared_rebate
    else:  # per_item
        order_rebate_raw = declared_rebate * Decimal(buy)
    order_rebate = _safe_q2(order_rebate_raw)
    if order_rebate is None or order_rebate < 0:
        base.invalid_reason = "missing_price"
        base.detail = "order_rebate_invalid"
        return base
    order_effective = _safe_q2(order_cash - order_rebate)
    if order_effective is None or order_effective <= 0:
        base.invalid_reason = "missing_price"
        base.detail = "rebate_exceeds_order_cash"
        return base

    total_base_qty = unit_value * Decimal(pairs)
    if custom_cfg is not None:
        conv = _custom_standard_conversion(
            str(custom_cfg.get("unit_mode")), unit, total_base_qty
        )
    else:
        conv = _standard_conversion(group, unit, total_base_qty)
    if conv is None:
        base.invalid_reason = "unit_incompatible"
        base.detail = f"group={group}, unit={unit}"
        return base
    label, suffix, std_units, range_key, total_display, display_only_unit = conv
    if custom_cfg is not None:
        range_key = f"custom:{category}"
    elif category in _UNIT_PRICE_RANGES:
        range_key = category
    if std_units <= 0:
        base.invalid_reason = "invalid_quantity"
        return base
    eff_unit = order_effective / std_units
    cash_unit = order_cash / std_units
    eff_float = float(eff_unit)
    spec_text = f"{_fmt_num(unit_value)}{_UNIT_DISPLAY[unit]}"
    if pairs != 1:
        spec_text += f" × {pairs}"
    spec_text += f"，{total_display}"
    if custom_cfg is not None:
        low, high = _custom_range(custom_cfg)
        in_range = math.isfinite(eff_float) and low <= eff_float <= high
    else:
        low, high = _UNIT_PRICE_RANGES[range_key]
        in_range = _in_range(eff_float, range_key)
    if not in_range:
        base.invalid_reason = "out_of_range"
        base.detail = f"{eff_float:.4f} {label} not in [{low}, {high}]"
        side = _out_of_range_side(eff_float, low, high)
        base.out_of_range_side = side
        if math.isfinite(eff_float):
            base.computed_unit_price = eff_float
        if side == "below_low":
            base.order_total_known = False
            base.ledger_eligible = False
            base.standard_unit_label = label
            base.standard_unit_suffix = suffix
            base.total_standard_units = float(std_units)
            base.spec_text = spec_text
        return base
    cash_cents = _cents(order_cash)
    rebate_cents = _cents(order_rebate)
    eff_cents = _cents(order_effective)
    if cash_cents is None or rebate_cents is None or eff_cents is None:
        base.invalid_reason = "out_of_range"
        base.detail = "cents_overflow"
        base.out_of_range_side = ""
        return base
    base.computed_unit_price = eff_float
    base.ok = True
    base.standard_unit_label = label
    base.standard_unit_suffix = suffix
    base.total_standard_units = float(std_units)
    base.cash_unit_price = float(cash_unit)
    base.effective_unit_price = eff_float
    base.cash_total = float(order_cash)
    base.rebate_value = float(order_rebate)
    base.effective_total = float(order_effective)
    base.cash_total_cents = cash_cents
    base.rebate_cents = rebate_cents
    base.effective_total_cents = eff_cents
    base.spec_text = spec_text
    base.order_total_known = True
    base.ledger_eligible = not display_only_unit
    base.display_only = display_only_unit
    base.range_key = range_key
    return base
