"""Pure deterministic guards for v1.1.24 (no DB/network/model/client dependencies).

Covers:
  * price/spec/scope consistency checks against original title/summary;
  * source grounding for steal/card purchase steps, amounts and restrictions;
  * configured global product exclusions (with the single configured series exception);
  * pre-model multi-tier starting-price ambiguity detection.
"""
from __future__ import annotations

import re
import unicodedata
from dataclasses import dataclass, field
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
from typing import Any, Iterable

PRICE_SCOPE_CONFLICT = "price_scope_conflict"
PRICE_SPEC_AMBIGUOUS = "price_spec_ambiguous"
PRICE_SPEC_CONFLICT = "price_spec_conflict"
PRICE_CONFLICT_REASONS = frozenset(
    {PRICE_SCOPE_CONFLICT, PRICE_SPEC_AMBIGUOUS, PRICE_SPEC_CONFLICT}
)
GLOBAL_EXCLUDED_REASON = "global_product_excluded"

_URL_RE = re.compile(r"https?://[^\s<>\"'，。；：！？、）】]+", re.IGNORECASE)
_BARE_LINK_RE = re.compile(
    r"(?<![\w.-])(?:[a-z0-9-]+\.)+(?:com|cn|net|org|top|fun|xyz|cc|me|io)(?:/[^\s]*)?",
    re.IGNORECASE,
)
_WS_RE = re.compile(r"\s+")
_CTRL_RE = re.compile(r"[\x00-\x1f\x7f]+")
_HUNDRED = Decimal("100")
_CENT = Decimal("1")
_MONEY_RE = re.compile(
    r"(?:[¥￥]\s*(?P<a>\d+(?:\.\d+)?))|(?<![\d.])(?P<b>\d+(?:\.\d+)?)\s*(?:元|块钱|块)"
)
_NUMBER_RE = re.compile(r"\d+(?:\.\d+)?")
_FULLWIDTH_YUAN = "￥"

_EMPTY_BUY_STUB_LABELS: tuple[str, ...] = (
    "加购", "去购买", "下单链接", "领券链接", "直达链接", "购买链接", "直达购买",
)
_EMPTY_BUY_STUB_BOUNDARY_LABELS: tuple[str, ...] = (
    *_EMPTY_BUY_STUB_LABELS,
    "订单截图", "领券", "下单", "券后", "凑单", "实付",
)
_BUY_STUB_SPACE = r"[ \t\u3000]*"


def _buy_stub_label_pattern(labels: tuple[str, ...]) -> str:
    parts = [re.escape(label) for label in labels if label != "订单截图"]
    parts.append(
        r"订单截图"
        + _BUY_STUB_SPACE
        + r"(?:[\(（]"
        + _BUY_STUB_SPACE
        + r"点击放大"
        + _BUY_STUB_SPACE
        + r"[\)）])?"
    )
    return "|".join(sorted(parts, key=len, reverse=True))


_EMPTY_BUY_STUB_LABEL_PATTERN = _buy_stub_label_pattern(_EMPTY_BUY_STUB_LABELS)
_EMPTY_BUY_STUB_BOUNDARY_PATTERN = _buy_stub_label_pattern(_EMPTY_BUY_STUB_BOUNDARY_LABELS)
_EMPTY_BUY_STUB_RE = re.compile(
    rf"(?:{_EMPTY_BUY_STUB_LABEL_PATTERN}){_BUY_STUB_SPACE}[:：]{_BUY_STUB_SPACE}"
    rf"(?=(?:[;；]|\r?$|(?:{_EMPTY_BUY_STUB_BOUNDARY_PATTERN}){_BUY_STUB_SPACE}[:：]))",
    re.MULTILINE,
)
_BUY_STUB_SEP_RUN_RE = re.compile(rf"{_BUY_STUB_SPACE}([;；])(?:{_BUY_STUB_SPACE}[;；])+{_BUY_STUB_SPACE}")
_BUY_STUB_SEP_PAD_RE = re.compile(rf"{_BUY_STUB_SPACE}([;；]){_BUY_STUB_SPACE}")
_BUY_STUB_EXTRA_SPACE_RE = re.compile(r"[ \t\u3000]{2,}")


def strip_empty_buy_step_stubs(text: Any) -> str:
    """Remove empty buy-step labels left after URLs/short links are stripped."""
    if text is None:
        return ""
    value = text if isinstance(text, str) else str(text)
    value = _EMPTY_BUY_STUB_RE.sub("", value)
    value = _BUY_STUB_SEP_RUN_RE.sub(r"\1", value)
    value = _BUY_STUB_SEP_PAD_RE.sub(r"\1", value)
    value = _BUY_STUB_EXTRA_SPACE_RE.sub(" ", value)
    return value.strip(" \t\r\n\u3000;；")

_GIFT_MARKERS: tuple[str, ...] = (
    "赠送", "附赠", "满赠", "加赠", "买赠", "再送", "还送", "加送", "满送", "买送",
    "白送", "拍送", "赠",
)
_LOGISTICS_TERMS: tuple[str, ...] = (
    "配送", "直送", "派送", "运送", "闪送", "速送", "急送",
)
_NEGATION_DEFAULT: tuple[str, ...] = (
    "不是", "并非", "非", "无", "没有", "不含", "不", "未", "没", "勿", "别",
    "排除", "除外", "除了",
)
_PREFIX_JUNK = " \t\r\n\u3000，,、；;：:。.!！?？\"'“”‘’（(）)[]【】《》<>"

_CN_QTY = {
    "零": 0, "一": 1, "二": 2, "两": 2, "三": 3, "四": 4, "五": 5,
    "六": 6, "七": 7, "八": 8, "九": 9, "十": 10,
}
_QTY_TOKEN_RE = r"(?:\d+(?:\.\d+)?|[零一二两三四五六七八九十]+)"
_UNIT_QTY = r"(?:瓶|盒|包|件|袋|支|罐|桶|听|提|箱|卷|个|只|条|根|把|颗|粒|片|枚)"
_SPEC_UNIT_RE = r"(?:ml|毫升|l|升|g|克|kg|千克|公斤|斤)"
_SPEC_PATTERNS = (
    re.compile(
        rf"(?P<val>\d+(?:\.\d+)?)\s*(?P<unit>{_SPEC_UNIT_RE})\s*[×xX*✕✖]\s*"
        rf"(?P<cnt>{_QTY_TOKEN_RE})\s*(?P<cunit>{_UNIT_QTY})?",
        re.IGNORECASE,
    ),
    re.compile(
        rf"(?P<cnt>{_QTY_TOKEN_RE})\s*(?P<cunit>{_UNIT_QTY})\s*[×xX*✕✖]?\s*"
        rf"(?P<val>\d+(?:\.\d+)?)\s*(?P<unit>{_SPEC_UNIT_RE})",
        re.IGNORECASE,
    ),
)
_SPEC_SINGLE_RE = re.compile(
    rf"(?<![\d.])(?P<val>\d+(?:\.\d+)?)\s*(?P<unit>{_SPEC_UNIT_RE})(?![\d.])",
    re.IGNORECASE,
)
_START_PRICE_RE = re.compile(r"(?:起售价?|起拍|低至|最低|起价|起)\s*$|^\s*起")
_MONEY_MARKERS_CURRENT = (
    "实付", "到手", "售价", "现价", "活动价", "价格", "合计", "总计", "一共",
    "总价", "只要", "仅需", "低至", "券后", "返后", "已返后", "优惠后", "折扣后",
    "立减后", "团购价", "拼团价", "起售价", "秒杀价",
)
_MONEY_MARKERS_AFTER = ("券后", "返后", "已返后", "优惠后", "折扣后", "立减后")
_MONEY_MARKERS_TOTAL = ("实付", "到手", "合计", "总计", "一共", "总价", "只要", "仅需", "售价", "现价", "活动价", "价格")
_PER_UNIT_PREFIX_RE = re.compile(
    rf"(?:每\s*(?P<u1>{_UNIT_QTY})|每\s*(?P<u2>{_SPEC_UNIT_RE})|单价|折合\s*每?)\s*$",
    re.IGNORECASE,
)
_PER_UNIT_SUFFIX_RE = re.compile(
    rf"^\s*/\s*(?P<u>{_UNIT_QTY}|{_SPEC_UNIT_RE})(?![A-Za-z])",
    re.IGNORECASE,
)
_PACKAGE_INFO_RE = re.compile(
    rf"(?:每|一|1)?\s*(?P<outer>{_UNIT_QTY})\s*(?:内含|含|包含|内有|内装|装有|装|有)?\s*"
    rf"(?P<count>{_QTY_TOKEN_RE})\s*(?P<inner>{_UNIT_QTY})",
    re.IGNORECASE,
)
_STRONG_TOTAL_BEFORE_RE = re.compile(
    r"(?:实付|合计|总计|一共|总价|整单|到手|需付|付款|小计|共\s*[¥￥]?\s*$)"
)
_AVERAGE_BEFORE_RE = re.compile(r"(?:折后)?均价\s*$")
_AGGREGATE_CAPACITY_BEFORE_RE = re.compile(
    r"(?:总容量|总净含量|总净重|总重量|总重|净含量|合计|总计|一共|总共|共约|约共|共)\s*[:：]?\s*$"
)
_HISTORY_RE = re.compile(
    r"(?:原价|日常价|活动前价?|划线价|吊牌价|市场价|参考价|专柜价|历史(?:低价|价格|价|最低价?)?|"
    r"此前|上月|上次|之前|以往)\s*[:：]?\s*[¥￥]?\s*\d+(?:\.\d+)?\s*(?:元|块钱|块)?",
    re.IGNORECASE,
)
_THRESHOLD_RE = re.compile(r"满\s*(\d+(?:\.\d+)?)\s*减\s*(\d+(?:\.\d+)?)")
_PERCENT_DISCOUNT_RE = re.compile(r"(\d+(?:\.\d+)?)\s*折")
_COUPON_PATTERNS = (
    re.compile(r"(?:优惠券|券额|券面|红包)\s*(?:面额|金额)?\s*[:：]?\s*[¥￥]?\s*(\d+(?:\.\d+)?)\s*(?:元)?"),
    re.compile(r"(?<![\d.])(\d+(?:\.\d+)?)\s*元\s*(?:优惠券|券|红包)"),
    re.compile(r"(?:领|领取|可领|抢|用)\s*(?:一张|张)?\s*[¥￥]?\s*(\d+(?:\.\d+)?)\s*元\s*(?:优惠券|券|红包)"),
    re.compile(r"(?:优惠券|券)(?!后)\s*[¥￥]?\s*(\d+(?:\.\d+)?)\s*元"),
)
_DISCOUNT_AMOUNT_RE = re.compile(r"(?:立减|直降|省|优惠|直减|减)\s*[¥￥]?\s*(\d+(?:\.\d+)?)\s*元")
_REBATE_RE = re.compile(r"返(?:现金|现|卡|红包|利)?\s*[¥￥]?\s*(\d+(?:\.\d+)?)\s*元")
_AFTER_REBATE_RE = re.compile(r"(?:已返后|返后|券后|优惠后|折扣后|立减后)\s*[¥￥]?\s*(\d+(?:\.\d+)?)\s*元")
_AFTER_RE = re.compile(r"(?:已返后|返后|券后|优惠后|折扣后|立减后)")
_REBATE_CONTEXT_RE = re.compile(r"返(?:现金|现|卡|红包|利)?\s*$")
_ORIGINAL_CONTEXT_RE = re.compile(r"(?:原价|日常价|活动前|划线|吊牌|市场价|参考价|专柜|历史|此前|上月|上次|之前|以往)")
_IN_PURCHASE_QTY_RE = re.compile(
    rf"(?:买|拍|下单|购|任选|入手|囤)\s*(?P<q>{_QTY_TOKEN_RE})\s*(?P<u>{_UNIT_QTY})?"
)
_ORDER_QTY_RE = re.compile(
    rf"(?P<q>{_QTY_TOKEN_RE})\s*(?P<u>{_UNIT_QTY})\s*(?:合计|共|实付|到手|只需|仅需|售价|一共|总价|一共只要)"
)
_LIMIT_RE = re.compile(rf"(?:每人)?限购\s*{_QTY_TOKEN_RE}\s*{_UNIT_QTY}?")
_CN_UNIT_QTY_RE = re.compile(rf"(?P<q>{_QTY_TOKEN_RE})\s*(?P<u>{_UNIT_QTY})")


def _get(obj: Any, key: str, default: Any = None) -> Any:
    if isinstance(obj, dict):
        return obj.get(key, default)
    return getattr(obj, key, default)


def _strip_links(text: Any) -> str:
    raw = str(text or "")
    raw = _URL_RE.sub(" ", raw)
    raw = _BARE_LINK_RE.sub(" ", raw)
    return raw


def _norm_text(text: Any) -> str:
    raw = unicodedata.normalize("NFKC", str(text or ""))
    raw = raw.replace(_FULLWIDTH_YUAN, "¥").replace("￥", "¥")
    raw = _CTRL_RE.sub(" ", raw)
    raw = _strip_links(raw)
    raw = re.sub(r"(?<=\d)\s*[xX×✕✖*]\s*(?=\d)", "×", raw)
    raw = raw.replace("，", "，").replace("。", "。")
    raw = _WS_RE.sub(" ", raw).strip()
    return raw


def _compact(text: Any) -> str:
    return _WS_RE.sub("", _norm_text(text))


def _dec(value: Any) -> Decimal | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        if isinstance(value, float):
            d = Decimal(str(value))
        else:
            d = Decimal(str(value).strip())
    except (InvalidOperation, ValueError, TypeError):
        return None
    return d if d.is_finite() else None


def _q2(value: Decimal) -> Decimal | None:
    try:
        q = value.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
    except (InvalidOperation, ValueError, OverflowError):
        return None
    return q if q.is_finite() else None


def _cents(value: Decimal) -> int | None:
    q = _q2(value)
    if q is None:
        return None
    try:
        return int((q * _HUNDRED).to_integral_value(rounding=ROUND_HALF_UP))
    except (InvalidOperation, ValueError, OverflowError):
        return None


def _num_norm(value: Any) -> str:
    d = _dec(value)
    if d is None:
        return str(value or "").strip()
    return format(d.normalize(), "f")


def _fmt_num(value: Decimal | float | int) -> str:
    try:
        d = Decimal(str(value))
        if d == d.to_integral_value():
            return str(int(d))
        return format(d.normalize(), "f")
    except Exception:
        return str(value)


def _parse_qty_token(token: str) -> int | None:
    token = str(token or "").strip()
    if not token:
        return None
    if token.isdigit():
        try:
            n = int(token)
            return n if n > 0 else None
        except ValueError:
            return None
    if all(ch in _CN_QTY for ch in token):
        if token == "十":
            return 10
        if token.startswith("十") and len(token) == 2:
            v = _CN_QTY.get(token[1])
            return 10 + v if v else None
        if len(token) == 2 and token.endswith("十"):
            v = _CN_QTY.get(token[0])
            return v * 10 if v else None
        if len(token) == 3 and token[1] == "十":
            a = _CN_QTY.get(token[0]); b = _CN_QTY.get(token[2])
            return a * 10 + b if a and b else None
        if len(token) == 1:
            return _CN_QTY.get(token)
    return None


def _norm_unit_token(unit: Any) -> str:
    raw = unicodedata.normalize("NFKC", str(unit or "")).strip().lower()
    return raw


def _canonical_unit(unit: Any) -> tuple[str, str] | None:
    u = _norm_unit_token(unit)
    if u in {"ml", "毫升"}:
        return ("volume", "ml")
    if u in {"l", "升"}:
        return ("volume", "l")
    if u in {"g", "克"}:
        return ("mass", "g")
    if u in {"kg", "千克", "公斤"}:
        return ("mass", "kg")
    if u in {"斤"}:
        return ("mass", "斤")
    return None


def _canonical_spec_value(value: Any, unit: Any) -> tuple[str, Decimal] | None:
    d = _dec(value)
    if d is None or d <= 0:
        return None
    canon = _canonical_unit(unit)
    if canon is None:
        return None
    dim, base_u = canon
    if dim == "volume":
        return ("volume", d * Decimal(1000) if base_u == "l" else d)
    if base_u == "kg":
        return ("mass", d * Decimal(1000))
    if base_u == "斤":
        return ("mass", d * Decimal(500))
    return ("mass", d)


def _split_main_and_gift(text: Any) -> tuple[str, bool]:
    raw = unicodedata.normalize("NFKC", str(text or ""))
    raw = _strip_links(raw)
    raw = _CTRL_RE.sub(" ", raw)
    if not raw.strip():
        return "", False
    cut_positions: list[int] = []
    for marker in _GIFT_MARKERS:
        idx = raw.find(marker)
        if idx >= 0:
            cut_positions.append(idx)
    for match in re.finditer("送", raw):
        idx = match.start()
        # "送礼佳品/送礼推荐" is marketing copy, not a free-gift boundary.
        if raw.startswith("送礼", idx):
            continue
        protected = False
        for phrase in _LOGISTICS_TERMS:
            phrase_start = raw.rfind(phrase, max(0, idx - len(phrase) + 1), idx + 1)
            if phrase_start >= 0 and phrase_start <= idx < phrase_start + len(phrase):
                protected = True
                break
        if not protected:
            cut_positions.append(idx)
    if not cut_positions:
        main = raw
    else:
        main = raw[: min(cut_positions)]
    return main.strip(), bool(re.search(r"[0-9A-Za-z\u4e00-\u9fff]", main))


def _remove_gift_clauses(text: str) -> str:
    """Remove gift portions clause-by-clause while preserving logistics words."""
    parts: list[str] = []
    for clause in re.split(r"([,，。；;\n])", _norm_text(text)):
        if not clause or clause in ",，。；;\n":
            parts.append(clause)
            continue
        main, _known = _split_main_and_gift(clause)
        parts.append(main)
    return "".join(parts).strip()


def _is_negated(text: str, start: int, prefixes: list[str]) -> bool:
    prefix = text[max(0, start - 8):start]
    if "\n" in prefix:
        prefix = prefix.rsplit("\n", 1)[-1]
    prefix = prefix.rstrip(_PREFIX_JUNK)
    if not prefix:
        return False
    return any(prefix.endswith(token) for token in prefixes if token)


def _normalize_prefixes(prefixes: Iterable[str] | None) -> list[str]:
    source = _NEGATION_DEFAULT if prefixes is None else prefixes
    out: list[str] = []
    for p in source or ():
        if isinstance(p, str) and p.strip():
            out.append(unicodedata.normalize("NFKC", p).casefold().strip())
    return out


def _token_matches(text: str, token: str, prefixes: list[str]) -> bool:
    if not token:
        return False
    norm_token = unicodedata.normalize("NFKC", token).casefold().strip()
    if not norm_token:
        return False
    text_cf = unicodedata.normalize("NFKC", text).casefold()
    parts = [p for p in norm_token.split() if p]
    if not parts:
        return False
    body = r"\s+".join(re.escape(p) for p in parts)
    first, last = norm_token[0], norm_token[-1]
    pre = r"(?<![a-z0-9])" if (first.isascii() and first.isalnum()) else ""
    suf = r"(?![a-z0-9])" if (last.isascii() and last.isalnum()) else ""
    for m in re.finditer(pre + body + suf, text_cf):
        if not _is_negated(text_cf, m.start(), prefixes):
            return True
    return False


# ---------------------------------------------------------------------------
# Price / spec / scope validation
# ---------------------------------------------------------------------------
@dataclass
class _PriceRoles:
    current_prices: set[int] = field(default_factory=set)
    cash_totals: set[int] = field(default_factory=set)
    after_totals: set[int] = field(default_factory=set)
    per_unit: list[tuple[str, int]] = field(default_factory=list)
    coupon_amounts: set[int] = field(default_factory=set)
    discount_amounts: set[int] = field(default_factory=set)
    discount_exprs: set[tuple[str, ...]] = field(default_factory=set)
    rebate_amounts: list[int] = field(default_factory=list)
    historical_amounts: set[int] = field(default_factory=set)
    purchase_quantities: list[tuple[int, str]] = field(default_factory=list)
    start_price_seen: bool = False
    # Explicit order-level cash totals stated before rebate (strong markers only).
    pre_cash_totals: set[int] = field(default_factory=set)
    # Explicit package composition such as 买1件内含2瓶: (outer_unit, count, inner_unit).
    package_sizes: list[tuple[str, int, str]] = field(default_factory=list)


@dataclass(frozen=True)
class _SpecTier:
    dim: str
    base: Decimal
    count: int | None
    count_unit: str
    start: int
    end: int


def _overlaps(span: tuple[int, int], spans: list[tuple[int, int]]) -> bool:
    s, e = span
    return any(s < se and ss < e for ss, se in spans)


def _extract_price_roles(text: str) -> _PriceRoles:
    roles = _PriceRoles()
    body = _remove_gift_text(_norm_text(text))
    masks: list[tuple[int, int]] = []

    def mask(m: re.Match[str]) -> None:
        masks.append((m.start(), m.end()))

    for m in _THRESHOLD_RE.finditer(body):
        mask(m)
        roles.discount_exprs.add(("满减", _num_norm(m.group(1)), _num_norm(m.group(2))))
    for m in _PERCENT_DISCOUNT_RE.finditer(body):
        mask(m)
        roles.discount_exprs.add(("折", _num_norm(m.group(1))))
    for rx in _COUPON_PATTERNS:
        for m in rx.finditer(body):
            d = _dec(m.group(1))
            c = _cents(d) if d is not None and d > 0 else None
            if c:
                roles.coupon_amounts.add(c)
            mask(m)
    for m in _DISCOUNT_AMOUNT_RE.finditer(body):
        # Do not classify "优惠后 24 元" as a discount amount.
        after = body[m.end(): m.end() + 2]
        if "后" in after:
            continue
        d = _dec(m.group(1))
        c = _cents(d) if d is not None and d > 0 else None
        if c:
            roles.discount_amounts.add(c)
        mask(m)
    for m in _HISTORY_RE.finditer(body):
        nums = _NUMBER_RE.findall(m.group(0))
        if nums:
            c = _cents(_dec(nums[-1]) or Decimal(0))
            if c:
                roles.historical_amounts.add(c)
        mask(m)
    for m in _REBATE_RE.finditer(body):
        d = _dec(m.group(1))
        c = _cents(d) if d is not None and d > 0 else None
        if c:
            roles.rebate_amounts.append(c)
        mask(m)
    for m in _AFTER_REBATE_RE.finditer(body):
        d = _dec(m.group(1))
        c = _cents(d) if d is not None and d > 0 else None
        if c:
            roles.current_prices.add(c)
            roles.after_totals.add(c)
            roles.cash_totals.add(c)
        mask(m)
    for m in _LIMIT_RE.finditer(body):
        mask(m)
    # Explicit purchase quantities (excluding limited-purchase phrases).
    for m in _IN_PURCHASE_QTY_RE.finditer(body):
        if _overlaps((m.start(), m.end()), masks):
            continue
        qty = _parse_qty_token(m.group("q"))
        if qty:
            roles.purchase_quantities.append((qty, str(m.group("u") or "")))
    for m in _ORDER_QTY_RE.finditer(body):
        if _overlaps((m.start(), m.end()), masks):
            continue
        qty = _parse_qty_token(m.group("q"))
        if qty:
            roles.purchase_quantities.append((qty, str(m.group("u") or "")))
    for m in _PACKAGE_INFO_RE.finditer(body):
        if _overlaps((m.start(), m.end()), masks):
            continue
        outer = str(m.group("outer") or "").strip()
        inner = str(m.group("inner") or "").strip()
        cnt = _parse_qty_token(m.group("count"))
        if outer and inner and outer != inner and cnt and cnt > 1:
            item = (outer, cnt, inner)
            if item not in roles.package_sizes:
                roles.package_sizes.append(item)

    for m in _MONEY_RE.finditer(body):
        if _overlaps((m.start(), m.end()), masks):
            continue
        num_raw = m.group("a") or m.group("b")
        d = _dec(num_raw)
        if d is None or d <= 0:
            continue
        c = _cents(d)
        if not c:
            continue
        before = body[max(0, m.start() - 20): m.start()]
        after = body[m.end(): m.end() + 8]
        before_short = before[-8:]
        if _ORIGINAL_CONTEXT_RE.search(before[-14:]):
            roles.historical_amounts.add(c)
            continue
        if _REBATE_CONTEXT_RE.search(before[-10:]):
            roles.rebate_amounts.append(c)
            continue
        if "券" in after[:2] or "红包" in after[:2]:
            roles.coupon_amounts.add(c)
            continue
        if _AFTER_RE.search(before[-14:]):
            roles.current_prices.add(c)
            roles.after_totals.add(c)
            roles.cash_totals.add(c)
            continue
        if _AVERAGE_BEFORE_RE.search(before[-10:]):
            roles.per_unit.append(("", c))
            roles.current_prices.add(c)
            continue
        per_unit_match = _PER_UNIT_PREFIX_RE.search(before[-10:])
        suffix_match = _PER_UNIT_SUFFIX_RE.match(after)
        if per_unit_match or suffix_match:
            unit_label = ""
            if per_unit_match:
                for key in ("u1", "u2"):
                    if per_unit_match.groupdict().get(key):
                        unit_label = str(per_unit_match.group(key) or "")
                        break
            elif suffix_match:
                unit_label = str(suffix_match.group("u") or "")
            roles.per_unit.append((unit_label, c))
            roles.current_prices.add(c)
            continue
        is_start = bool(
            re.match(r"^\s*起", after) or "起售" in before[-6:] or "低至" in before[-6:] or "起价" in before[-6:]
        )
        if is_start:
            roles.start_price_seen = True
        has_marker = any(k in before for k in _MONEY_MARKERS_CURRENT)
        has_strong_total = bool(_STRONG_TOTAL_BEFORE_RE.search(before[-14:]))
        # A bare amount next to a product/spec clause is the current price.
        if has_marker or not any(
            bad in before_short for bad in ("省", "减", "返", "送", "赠", "值", "免", "券", "折")
        ):
            roles.current_prices.add(c)
            if any(k in before for k in _MONEY_MARKERS_AFTER):
                roles.after_totals.add(c)
                roles.cash_totals.add(c)
            elif any(k in before for k in _MONEY_MARKERS_TOTAL) or has_strong_total or not any(
                k in before for k in ("每", "单价", "折合")
            ):
                roles.cash_totals.add(c)
                if has_strong_total and not is_start:
                    roles.pre_cash_totals.add(c)
    if re.search(r"(?:起售价?|起拍|低至|最低|起价)", body) and re.search(r"\d", body):
        if any(word in body for word in ("起售价", "低至", "最低", "起价")):
            roles.start_price_seen = True
    if not roles.cash_totals:
        # Derive an order total from explicit per-unit price × explicit purchase qty.
        if len(roles.per_unit) == 1 and roles.purchase_quantities:
            unit_label, unit_cents = roles.per_unit[0]
            qty = roles.purchase_quantities[0][0]
            expected = unit_cents * qty
            roles.cash_totals.add(expected)
        elif len(roles.current_prices) == 1:
            roles.cash_totals.update(roles.current_prices)
    return roles


def _remove_gift_text(text: str) -> str:
    return _remove_gift_clauses(text)


_SEPARATE_OFFER_RE = re.compile(
    r"(?:或|或者|单卖|单售|另卖|另售|另标价|另拍|另购|单独买|单独卖|单独拍|"
    r"单买|可单买|单拍|分开卖|分开买|分别|任选|可选|另有|换购|加购)"
)


def _standalone_spec_is_explanatory(
    body: str,
    start: int,
    end: int,
    canon: tuple[str, Decimal],
    composites: list[_SpecTier],
) -> bool:
    """True when a standalone single-unit spec only explains the same composite tier.

    Keep a standalone spec as a real second tier when it has an explicit alternative/
    separate-sale marker or its own immediately attached price.
    """
    dim, base = canon
    same = [
        t for t in composites
        if t.dim == dim and t.base == base and t.count is not None and t.count > 1
    ]
    if not same:
        return False
    boundaries = "。；;\n，,"
    clause_start = max([0] + [body.rfind(ch, 0, start) for ch in boundaries]) + 1
    ends = [i for i in (body.find(ch, end) for ch in boundaries) if i >= 0]
    clause_end = min(ends) if ends else len(body)
    clause = body[clause_start:clause_end]
    if _SEPARATE_OFFER_RE.search(clause):
        return False
    after = body[end: min(len(body), end + 28)]
    if re.match(
        r"\s*(?:(?:单瓶|单件|单卖|单买|单售|装|规格|售价|标价|价|仅|只要)\s*)*"
        r"[:：]?\s*(?:[¥￥]\s*\d+(?:\.\d+)?|"
        r"\d+(?:\.\d+)?\s*(?:元|块|块钱)|"
        r"\d+(?:\.\d+)?(?!\s*(?:瓶|件|盒|包|袋|支|罐|桶|箱|ml|毫升|升|g|kg|斤)))",
        after,
    ):
        return False
    return True


def _extract_spec_tiers(text: str) -> list[_SpecTier]:
    body = _remove_gift_text(_norm_text(text))
    tiers: list[_SpecTier] = []
    used_spans: list[tuple[int, int]] = []
    for rx in _SPEC_PATTERNS:
        for m in rx.finditer(body):
            span = (m.start(), m.end())
            if _overlaps(span, used_spans):
                continue
            canon = _canonical_spec_value(m.group("val"), m.group("unit"))
            if canon is None:
                continue
            dim, base = canon
            cnt = _parse_qty_token(m.group("cnt"))
            cunit = str(m.groupdict().get("cunit") or "").strip()
            tiers.append(_SpecTier(dim, base, cnt, cunit, span[0], span[1]))
            used_spans.append(span)
    composite_tiers = list(tiers)
    # Also detect standalone single-unit specs alongside composite tiers (e.g.
    # "600ml×2瓶 或 800ml 单瓶"). Skip spans already consumed by composite
    # patterns, gifts, duplicate descriptions, aggregate-capacity summaries, and
    # same-composite unit explanations such as "单瓶600ml".
    for m in _SPEC_SINGLE_RE.finditer(body):
        span = (m.start(), m.end())
        if _overlaps(span, used_spans):
            continue
        before = body[max(0, m.start() - 14): m.start()]
        if _AGGREGATE_CAPACITY_BEFORE_RE.search(before):
            continue
        if re.search(r"[×xX✕✖*]\s*$", before):
            continue
        canon = _canonical_spec_value(m.group("val"), m.group("unit"))
        if canon is None:
            continue
        dim, base = canon
        # A single spec immediately after an explicit multiplier is part of that composite.
        if re.match(r"^\s*[×xX✕✖*]\s*\d", body[m.end(): m.end() + 8]):
            continue
        if _standalone_spec_is_explanatory(body, span[0], span[1], canon, composite_tiers):
            continue
        tiers.append(_SpecTier(dim, base, None, "", span[0], span[1]))
        used_spans.append(span)
    # De-duplicate identical spec tiers (same dimension/value/count).
    out: list[_SpecTier] = []
    seen: set[tuple[str, str, int | None]] = set()
    for t in sorted(tiers, key=lambda x: x.start):
        key = (t.dim, str(t.base.normalize()), t.count)
        if key in seen:
            continue
        seen.add(key)
        out.append(t)
    return out

def _tier_price_map(text: str, tiers: list[_SpecTier]) -> tuple[dict[int, int], bool]:
    """Map tier index -> price cents when each tier has an explicit nearby price."""
    body = _remove_gift_text(_norm_text(text))
    money_spans: list[tuple[int, int, int]] = []
    for m in _MONEY_RE.finditer(body):
        d = _dec(m.group("a") or m.group("b"))
        c = _cents(d) if d is not None and d > 0 else None
        if c:
            money_spans.append((m.start(), m.end(), c))
    mapping: dict[int, int] = {}
    used_money: set[int] = set()
    for idx, tier in enumerate(tiers):
        best: tuple[int, int, int] | None = None
        for mi, (ms, me, cents) in enumerate(money_spans):
            if mi in used_money:
                continue
            # Money must follow the tier in the same clause, within a short distance.
            if ms < tier.end:
                continue
            gap = body[tier.end:ms]
            if len(gap) > 24 or any(ch in gap for ch in "\n;；。"):
                continue
            if any(
                other.start > tier.start and other.end <= ms
                for j, other in enumerate(tiers) if j != idx
            ):
                continue
            if best is None or ms < best[0]:
                best = (ms, mi, cents)
        if best is not None:
            mapping[idx] = best[2]
            used_money.add(best[1])
    return mapping, bool(money_spans)


def _model_price_summary(analysis: Any) -> dict[str, Any] | None:
    price = _dec(_get(analysis, "final_cash_price"))
    if price is None or price <= 0:
        return None
    scope_raw = str(_get(analysis, "price_scope", "") or "").strip().lower()
    if not scope_raw:
        legacy = str(_get(analysis, "price_meaning", "") or "").strip().lower()
        if legacy == "total_cash":
            scope_raw = "order_total"
        elif legacy == "unit_implied":
            scope_raw = "per_item"
        elif legacy == "conditional_unclear":
            scope_raw = "conditional_unclear"
    if scope_raw in {"total_cash", "order", "order_level"}:
        scope = "order_total"
    elif scope_raw in {"unit", "per_unit", "unit_implied"}:
        scope = "per_item"
    elif scope_raw in {"order_total", "per_item", "per_pack"}:
        scope = scope_raw
    else:
        return None

    def _pos_int(raw: Any) -> int | None:
        d = _dec(raw)
        if d is None or d <= 0 or d != d.to_integral_value():
            return None
        try:
            return int(d)
        except Exception:
            return None

    packs = _pos_int(_get(analysis, "packs_per_item"))
    raw_buy = _get(analysis, "buy_quantity")
    buy = _pos_int(raw_buy) if raw_buy not in (None, "") else None
    already_after = bool(_get(analysis, "price_already_after_rebate", False))
    rebate_raw = _get(analysis, "rebate_cash_value")
    if rebate_raw is None:
        rebate_raw = _get(analysis, "rebate_value", 0)
    rebate = _dec(rebate_raw if rebate_raw is not None else 0)
    if rebate is None or rebate < 0:
        return None
    rebate_scope_raw = _get(analysis, "rebate_scope", None)
    if rebate_scope_raw is not None and str(rebate_scope_raw).strip():
        rebate_scope = str(rebate_scope_raw).strip().lower()
    elif rebate > 0:
        rebate_scope = "order_total"
    else:
        rebate_scope = "none"
    if packs is None:
        return None
    if scope == "order_total" and buy is None:
        return None
    if scope == "per_item" and buy is None:
        return None
    if scope == "per_pack" and (buy is None or packs is None):
        return None
    if scope == "order_total":
        multiplier = Decimal(1)
    elif scope == "per_item":
        multiplier = Decimal(buy or 1)
    else:
        multiplier = Decimal(packs) * Decimal(buy or 1)
    order_cash_raw = price * multiplier
    order_cash = _q2(order_cash_raw)
    if order_cash is None or order_cash <= 0:
        return None
    if already_after or rebate_scope in {"none", ""}:
        order_rebate = Decimal("0.00")
    elif rebate_scope == "order_total":
        order_rebate = _q2(rebate) or Decimal("0.00")
    elif rebate_scope == "per_item":
        order_rebate = _q2(rebate * Decimal(buy or 1)) or Decimal("0.00")
    else:
        return None
    order_effective = _q2(order_cash - order_rebate)
    if order_effective is None or order_effective <= 0:
        return None
    return {
        "price": price,
        "scope": scope,
        "packs": packs,
        "buy": buy,
        "multiplier": multiplier,
        "already_after": already_after,
        "rebate_scope": rebate_scope,
        "declared_rebate": rebate,
        "order_cash": order_cash,
        "order_rebate": order_rebate,
        "order_effective": order_effective,
        "unit_spec_value": _dec(_get(analysis, "unit_spec_value")),
        "unit_spec_unit": str(_get(analysis, "unit_spec_unit", "") or "").strip(),
    }


def _close(a: Decimal, b: Decimal, multiplier: Decimal) -> bool:
    tol = Decimal("0.005") * multiplier + Decimal("0.005")
    return abs(a - b) <= tol


def _explicit_effective_totals(roles: _PriceRoles) -> set[int]:
    if roles.after_totals:
        return {x for x in roles.after_totals if x > 0}
    if roles.cash_totals:
        if roles.rebate_amounts:
            rebate_total = sum(roles.rebate_amounts)
            return {c - rebate_total for c in roles.cash_totals if c - rebate_total > 0}
        return {c for c in roles.cash_totals if c > 0}
    return set()


def _model_spec_matches_tiers(model: dict[str, Any], tiers: list[_SpecTier]) -> _SpecTier | None:
    mu = _dec(model.get("unit_spec_value"))
    munit = model.get("unit_spec_unit")
    canon = _canonical_spec_value(mu, munit) if mu is not None else None
    if canon is None:
        return None
    mdim, mbase = canon
    total_packs = None
    try:
        total_packs = int(model["packs"]) * int(model["buy"] or 1)
    except Exception:
        total_packs = None
    matches = []
    for t in tiers:
        if t.dim != mdim or t.base != mbase:
            continue
        if t.count is None:
            matches.append(t)
            continue
        if model.get("packs") == t.count or total_packs == t.count:
            matches.append(t)
    if len(matches) == 1:
        return matches[0]
    if matches:
        return matches[0]
    # If unit matches but count not, return None (caller distinguishes mismatch).
    return None


def validate_price_fields(
    analysis: Any,
    *,
    title: Any,
    summary: Any = "",
    price_raw: Any = "",
    custom_categories: dict[str, Any] | None = None,
    strict_single_spec: bool = False,
    check_explicit_cash: bool = True,
) -> str | None:
    """Return stable price conflict reason or None. Pure; never mutates inputs.

    The check is deliberately evidence-driven: it verifies explicit price roles
    present in the source text (unit price/total arithmetic, coupon/threshold,
    historical price, explicit after-rebate totals, tier prices and capacity)
    without rejecting ordinary model extraction merely because a bare title
    price differs from a later quote (which existing workflows use for price
    drops). Explicit conflicts, role confusion and spec misbinding are rejected.
    """
    category = str(_get(analysis, "category", "") or "").strip()
    raw_text = f"{title or ''}\n{summary or ''}"
    roles = _extract_price_roles(raw_text)
    tiers = _extract_spec_tiers(raw_text)
    model = _model_price_summary(analysis)
    is_paper = category.startswith("纸品-")

    # Multi-tier / spec checks (skip paper special unit handling).
    if not is_paper and tiers:
        if len(tiers) >= 2:
            tier_prices, any_money = _tier_price_map(raw_text, tiers)
            all_mapped = len(tier_prices) == len(tiers)
            if not all_mapped:
                # Shared starting price / single shared amount with multiple
                # specs and no unique per-tier mapping is ambiguous.
                shared_price = len(roles.current_prices) <= 1 and bool(roles.current_prices)
                if roles.start_price_seen or shared_price:
                    return PRICE_SPEC_AMBIGUOUS
            if model is not None:
                target = _model_spec_matches_tiers(model, tiers)
                if target is None:
                    mu = _dec(model.get("unit_spec_value"))
                    if mu is not None:
                        return PRICE_SPEC_CONFLICT
                else:
                    target_idx = next(i for i, t in enumerate(tiers) if t is target)
                    if target_idx in tier_prices:
                        expected = Decimal(tier_prices[target_idx]) / _HUNDRED
                        if not _close(model["order_effective"], expected, model["multiplier"]):
                            return PRICE_SPEC_CONFLICT
                        if (
                            not model["already_after"]
                            and model["order_rebate"] > 0
                            and not _close(model["order_cash"], expected, model["multiplier"])
                        ):
                            return PRICE_SPEC_CONFLICT
                    elif any_money and roles.current_prices:
                        if not any(
                            _close(model["order_effective"], Decimal(c) / _HUNDRED, model["multiplier"])
                            for c in roles.current_prices
                        ):
                            return PRICE_SPEC_CONFLICT
            return None
        tier = tiers[0]
        if model is not None and strict_single_spec:
            mu = _dec(model.get("unit_spec_value"))
            munit = model.get("unit_spec_unit")
            if mu is not None and munit:
                canon = _canonical_spec_value(mu, munit)
                if canon is not None:
                    mdim, mbase = canon
                    if mdim != tier.dim or mbase != tier.base:
                        return PRICE_SPEC_CONFLICT
    if model is None:
        return None

    # Independent explicit pre-rebate order-cash verification (same tier/stage).
    # This does not depend on recognizing a per-unit price first: any explicit
    # order-level cash total ("两瓶实付190元", "合计实付190元", ...) binds the
    # model's restored pre-rebate order cash. After-rebate net is compared only
    # with explicit after-rebate prices or, when absent, the declared rebate math.
    pre_cash = set(roles.pre_cash_totals) if check_explicit_cash else set()
    if pre_cash:
        if model["already_after"]:
            if roles.after_totals:
                if not any(
                    _close(model["order_effective"], Decimal(c) / _HUNDRED, model["multiplier"])
                    for c in roles.after_totals
                ):
                    return PRICE_SCOPE_CONFLICT
            elif roles.rebate_amounts:
                rebate_total = sum(roles.rebate_amounts)
                expected_net = sorted(
                    c - rebate_total for c in pre_cash if c - rebate_total > 0
                )
                if expected_net and not any(
                    _close(model["order_effective"], Decimal(c) / _HUNDRED, model["multiplier"])
                    for c in expected_net
                ):
                    return PRICE_SCOPE_CONFLICT
            else:
                if not any(
                    _close(model["order_effective"], Decimal(c) / _HUNDRED, model["multiplier"])
                    for c in pre_cash
                ):
                    return PRICE_SCOPE_CONFLICT
        else:
            matches_pre = any(
                _close(model["order_cash"], Decimal(c) / _HUNDRED, model["multiplier"])
                for c in pre_cash
            )
            # Multiple explicit current totals (e.g. title and summary disagree) are
            # ambiguous but not fabricated; accept a model matching any stated total.
            matches_other_total = any(
                _close(model["order_cash"], Decimal(c) / _HUNDRED, model["multiplier"])
                for c in roles.cash_totals
            )
            if not (matches_pre or matches_other_total):
                return PRICE_SCOPE_CONFLICT

    # Explicit package composition (e.g. 每瓶95元, 买1件内含2瓶): restore the
    # source order total from the package size rather than only the unit price.
    if check_explicit_cash and roles.package_sizes and roles.per_unit:
        for outer, count, inner in roles.package_sizes:
            inner_vals = sorted({c for label, c in roles.per_unit if label in {inner, ""}})
            outer_vals = sorted({c for label, c in roles.per_unit if label == outer})
            if inner_vals:
                outer_qty = 1
                for pq, pu in roles.purchase_quantities:
                    if pu == outer:
                        outer_qty = pq
                        break
                expected_cash = inner_vals[0] * count * outer_qty
                if not model["already_after"]:
                    if not _close(
                        model["order_cash"], Decimal(expected_cash) / _HUNDRED,
                        model["multiplier"],
                    ):
                        return PRICE_SCOPE_CONFLICT
            elif outer_vals:
                # Price is stated per outer package; the model must still account
                # for the declared number of inner units per package.
                try:
                    packs_i = int(model.get("packs") or 0)
                except (TypeError, ValueError):
                    packs_i = 0
                if packs_i and packs_i != count:
                    return PRICE_SPEC_CONFLICT
                if model["scope"] == "per_pack":
                    outer_qty = 1
                    for pq, pu in roles.purchase_quantities:
                        if pu == outer:
                            outer_qty = pq
                            break
                    expected_cash = outer_vals[0] * outer_qty
                    if not _close(
                        model["order_cash"], Decimal(expected_cash) / _HUNDRED,
                        model["multiplier"],
                    ):
                        return PRICE_SCOPE_CONFLICT

    # Source explicit after-rebate/after-coupon price is binding for model's
    # final effective outlay. (Only when the source explicitly declares it.)
    if roles.after_totals:
        if not any(
            _close(model["order_effective"], Decimal(c) / _HUNDRED, model["multiplier"])
            for c in roles.after_totals
        ):
            # Correct pre-rebate cash + rebate model is also acceptable.
            cash_minus_rebate = None
            if roles.cash_totals and roles.rebate_amounts and not model["already_after"]:
                rebate_total = sum(roles.rebate_amounts)
                cash_minus_rebate = {
                    c - rebate_total for c in roles.cash_totals if c - rebate_total > 0
                }
            if not (
                cash_minus_rebate
                and model["order_rebate"] > 0
                and any(
                    _close(model["order_effective"], Decimal(c) / _HUNDRED, model["multiplier"])
                    for c in cash_minus_rebate
                )
            ):
                return PRICE_SCOPE_CONFLICT

    # Per-unit / total role checks. A model may legitimately quote a later
    # price different from a bare old title price, but it must not mistake a
    # source per-unit amount for a whole-order total (or the reverse).
    if roles.per_unit:
        per_values = {c for _, c in roles.per_unit}
        pre_totals = set(roles.pre_cash_totals)
        model_cash_cents = _cents(model["order_cash"]) or 0
        model_price_cents = _cents(model["price"]) or 0
        if model["scope"] == "order_total":
            if pre_totals and model_cash_cents in per_values:
                if not any(
                    _close(model["order_cash"], Decimal(c) / _HUNDRED, model["multiplier"])
                    for c in pre_totals
                ):
                    return PRICE_SCOPE_CONFLICT
        elif model["scope"] in {"per_item", "per_pack"}:
            # Using an explicit whole-order total as a per-item/per-pack unit.
            if pre_totals and model_price_cents in pre_totals and model_price_cents not in per_values:
                return PRICE_SCOPE_CONFLICT

    # Rebate handling: explicit pre-rebate cash + rebate must not be silently
    # treated as already-after-rebate, and rebate amount must agree when given.
    if roles.rebate_amounts and roles.cash_totals:
        rebate_total = sum(roles.rebate_amounts)
        model_rebate_cents = _cents(model["order_rebate"]) or 0
        cash_matches = any(
            _close(model["order_cash"], Decimal(c) / _HUNDRED, model["multiplier"])
            for c in roles.cash_totals
        )
        if model_rebate_cents > 0 and not model["already_after"]:
            # If model declared an order rebate, its total should equal source's
            # explicit rebate when the source has one (unless already_after).
            if model_rebate_cents != rebate_total and cash_matches:
                return PRICE_SCOPE_CONFLICT
        if cash_matches and model["already_after"] and not roles.after_totals:
            # Source only gave pre-rebate cash+rebate; model cannot call same cash
            # already-after without subtracting the rebate.
            return PRICE_SCOPE_CONFLICT
        if cash_matches and not model["already_after"] and model_rebate_cents == 0:
            # Model ignored an explicit source rebate while keeping cash price.
            return PRICE_SCOPE_CONFLICT
        if (
            not model["already_after"]
            and model_rebate_cents > 0
            and any(
                model_rebate_cents == rebate_total
                and _cents(model["order_cash"]) == (c - rebate_total)
                for c in roles.cash_totals
                if c - rebate_total > 0
            )
        ):
            # Used an already-net amount as the cash starting point and then
            # subtracted the same rebate again (double deduction).
            return PRICE_SCOPE_CONFLICT
        if cash_matches and not model["already_after"] and model_rebate_cents > 0:
            expected_net = [c - rebate_total for c in roles.cash_totals if c - rebate_total > 0]
            if expected_net and not any(
                _close(model["order_effective"], Decimal(c) / _HUNDRED, model["multiplier"])
                for c in expected_net
            ):
                return PRICE_SCOPE_CONFLICT
    # Coupon / discount / threshold / historical original price must not be
    # reported as the current cash price when source separately states current.
    source_current = set(roles.after_totals) | set(roles.cash_totals)
    source_current |= {c for _, c in roles.per_unit}
    non_current: set[int] = set(roles.coupon_amounts) | set(roles.discount_amounts)
    non_current |= set(roles.historical_amounts) | set(roles.rebate_amounts)
    for expr in roles.discount_exprs:
        for token in expr:
            if token.replace(".", "", 1).isdigit():
                d = _dec(token)
                c = _cents(d) if d and d > 0 else None
                if c:
                    non_current.add(c)
    if source_current and non_current:
        model_cash_cents = _cents(model["order_cash"]) or 0
        model_eff_cents = _cents(model["order_effective"]) or 0
        model_candidates = {model_cash_cents, model_eff_cents}
        distinct_current = {c for c in source_current if c > 0}
        if model_candidates & non_current and not (model_candidates & distinct_current):
            return PRICE_SCOPE_CONFLICT
    return None

def detect_pre_model_price_conflict(
    title: Any, summary: Any = "", price_raw: Any = ""
) -> str | None:
    """Detect multi-spec shared starting-price ambiguity before any model/LLM call."""
    raw_text = f"{title or ''}\n{summary or ''}"
    tiers = _extract_spec_tiers(raw_text)
    if len(tiers) < 2:
        return None
    roles = _extract_price_roles(raw_text)
    tier_prices, any_money = _tier_price_map(raw_text, tiers)
    if len(tier_prices) == len(tiers):
        # Every tier explicitly priced; still ambiguous if a starting price exists
        # that could refer to multiple specs and model may bind it to any tier.
        if roles.start_price_seen and len(set(tier_prices.values())) > 1:
            # If every tier has its own explicit price, selected spec + price is unique.
            return None
        return None
    if roles.start_price_seen or any_money or (roles.current_prices and len(roles.current_prices) == 1):
        return PRICE_SPEC_AMBIGUOUS
    return None


# ---------------------------------------------------------------------------
# Text grounding for steal cards / purchase steps / restrictions
# ---------------------------------------------------------------------------
_RESTRICTION_PATTERNS: tuple[tuple[str, re.Pattern[str], str], ...] = (
    ("new_customer", re.compile(r"(?:仅限|只限|限|需|专享|仅)?\s*(?:新客|新人|新用户|首单|首次购买)(?:专享|可用|可享|立减|优惠)?"), "限新客"),
    ("member", re.compile(r"(?:仅限|只限|限|需|专享|仅)?\s*(?:会员|88VIP|PLUS会员|plus会员|付费会员)(?:专享|可用|可享)?"), "限会员"),
    ("region", re.compile(r"(?:仅限|只限|限|不发|不发货|除外|不含)\s*[\u4e00-\u9fff]{1,8}(?:地区|省|市|江浙沪|广东|全国)?"), ""),
)
_UNIVERSAL_CONFLICT_RE = re.compile(
    r"(?:所有人|人人|全民|所有用户|全部用户|新老客|新老用户|不限新客|无需会员|不用会员|无门槛|全国可买|不限地区|任何地区|都能买|均可购买|谁都能买)",
)
_NEW_CUSTOMER_SOURCE_RE = re.compile(r"(?:新客|新人|新用户|首单|首次购买)")
_MEMBER_SOURCE_RE = re.compile(r"(?:会员|88VIP|PLUS会员|plus会员|付费会员)")
_REGION_SOURCE_RE = re.compile(r"(?:仅限|只限|限|不发|不发货|除外|不含)\s*(?:江浙沪|广东|全国|[\u4e00-\u9fff]{2,6}(?:省|市|地区)?)")
_HISTORY_LABEL_RE = re.compile(r"(?:历史|原价|日常价|参考价|划线价|此前|上月|上次|之前)")

# ---------------------------------------------------------------------------
# Traffic-diversion / contact filtering (shared by cards, source steps, steal)
# ---------------------------------------------------------------------------
_TRAFFIC_CONTACT_RE = re.compile(
    r"(?:微信|weixin|wechat|vx|v信|加群|进群|群聊|私聊|私信|扣扣|qq群|q群|"
    r"加qq|qq号|qq[:：]|电报|telegram|t\.me|联系方式|联系电话|手机号码|手机号|"
    r"电话\s*[:：]?\s*\d|公众号|二维码|扫码加)",
    re.IGNORECASE,
)
_TRAFFIC_URL_RE = re.compile(
    r"(?:https?://[^\s，。；;]+|www\.[^\s，。；;]+|t\.me/[A-Za-z0-9_]+|"
    r"[a-z0-9-]+\.(?:com|cn|net|fun|top|org|cc|me|io|ly|xyz|vip|shop|link|info|biz|co)"
    r"(?:/[^\s，。；;]*)?)",
    re.IGNORECASE,
)


def _approved_text_url(url: str) -> bool:
    token = str(url or "").strip().rstrip(".,;:!?)]}，。；;")
    if not token:
        return False
    try:
        from app.media_fetcher import validate_article_url, validate_buy_url  # lazy; avoids cycle
        if validate_buy_url(token) is not None:
            return True
        if validate_article_url(token) is not None:
            return True
    except Exception:
        pass
    return False


def is_traffic_diversion_text(text: Any, approved_urls: Iterable[Any] | None = None) -> bool:
    """True when a clause contains contact/private-chat or unapproved external link."""
    raw = unicodedata.normalize("NFKC", str(text or ""))
    if not raw.strip():
        return False
    if _TRAFFIC_CONTACT_RE.search(raw):
        return True
    approved = [
        str(u or "").strip().rstrip("/")
        for u in (approved_urls or ())
        if str(u or "").strip()
    ]
    for match in _TRAFFIC_URL_RE.finditer(raw):
        token = match.group(0).strip().rstrip(".,;:!?)]}，。；;")
        token_norm = token.rstrip("/")
        if approved and any(
            token_norm == a or token_norm.startswith(a + "/") or a in token_norm
            for a in approved
        ):
            continue
        if _approved_text_url(token):
            continue
        return True
    return False


def _clauses_with_delims(raw: str) -> list[tuple[str, str]]:
    out: list[tuple[str, str]] = []
    start = 0
    for m in re.finditer(r"[。！？!?；;\n，,]", raw):
        out.append((raw[start:m.start()], m.group(0)))
        start = m.end()
    if start < len(raw):
        out.append((raw[start:], ""))
    return out


def filter_traffic_text(text: Any, approved_urls: Iterable[Any] | None = None) -> str:
    """Drop every sentence/clause containing traffic diversion; keep independent clauses."""
    raw = str(text or "")
    if not raw.strip():
        return ""
    kept: list[str] = []
    for content, delim in _clauses_with_delims(raw):
        if not content.strip():
            continue
        if is_traffic_diversion_text(content, approved_urls=approved_urls):
            continue
        kept.append(content + delim)
    out = "".join(kept)
    out = re.sub(r"[ \t]+", " ", out)
    return out.strip().rstrip(" ，,；;。\n")


def filter_traffic_clauses(text: Any, approved_urls: Iterable[Any] | None = None) -> list[str]:
    filtered = filter_traffic_text(text, approved_urls=approved_urls)
    return [
        c.strip(" ，,；;。\n\t")
        for c in re.split(r"[。！？!?；;\n，,]+", filtered)
        if c.strip(" ，,；;。\n\t")
    ]


def _clause_is_required_condition(clause: str) -> bool:
    c = _normalize_digits_for_match(clause)
    if re.search(
        r"(?:必须|务必|需要|需先|需|先)[^。；;\n]{0,14}"
        r"(?:领券|领[^。；;\n]{0,6}券|拍|下单|购买|购|凑单|开通会员|加入会员|会员)",
        c,
    ):
        return True
    return bool(
        re.search(r"(?:领券后|拍\s*\d|下单\s*\d|限会员|会员专享|满\s*\d+\s*减\s*\d+)", c)
    )


def _source_required_deleted_by_traffic(source_text: str) -> bool:
    raw = str(source_text or "")
    if not raw.strip():
        return False
    orig = _remove_gift_text(_norm_text(raw))
    safe = _remove_gift_text(_norm_text(filter_traffic_text(raw)))
    if orig == safe:
        return False
    for clause in re.split(r"[。！？!?；;\n，,]+", raw):
        clause = clause.strip()
        if not clause:
            continue
        if is_traffic_diversion_text(clause) and _clause_is_required_condition(clause):
            return True
    return False


def purchase_eligibility_conflict(source_text: Any, model_texts: Iterable[Any]) -> str | None:
    """Return eligibility_conflict when a model field contradicts explicit source eligibility."""
    source_clean = _remove_gift_text(
        _norm_text(filter_traffic_text(str(source_text or "")))
    )
    restrictions = _source_restrictions(source_clean)
    combined = " ".join(
        _norm_text(filter_traffic_text(str(t or "")))
        for t in model_texts
        if str(t or "").strip()
    )
    if not combined:
        return None
    if restrictions:
        for bad in (
            "所有人", "人人", "全民", "所有用户", "全部用户", "新老客", "新老用户",
            "老客也享", "老客同享", "老顾客也享", "仅限老用户", "只限老用户",
            "老用户专享", "老用户可享", "不限新客", "无需会员", "不用会员",
            "不需要会员", "无门槛", "全国可买", "不限地区", "任何地区",
            "无地区限制", "谁都能买", "都能买",
        ):
            if bad in combined:
                return "eligibility_conflict"
        if "限新客" in restrictions and re.search(
            r"(?:老客|老用户|老顾客)[^，。；;\n]{0,6}(?:也享|同享|可享|专享|也能|均可|可买)|"
            r"(?:仅限|只限)老(?:客|用户|顾客)|老(?:客|用户|顾客)专享",
            combined,
        ):
            return "eligibility_conflict"
        if "限会员" in restrictions and re.search(
            r"(?:无需|不用|不需要|不限|无)会员|非会员(?:也|可|同)", combined
        ):
            return "eligibility_conflict"
        if any("仅限" in r or "不发货" in r or "除外" in r or "不发" in r for r in restrictions):
            if re.search(r"全国可买|不限地区|任何地区|无地区限制", combined):
                return "eligibility_conflict"
    else:
        for bad in ("所有人可买", "人人可买", "无门槛", "全国可买", "不限新客"):
            if bad in combined:
                return "eligibility_conflict"
    return None


def source_purchase_restrictions(source_text: Any) -> list[str]:
    return _source_restrictions(str(source_text or ""))


def _source_restrictions(source_text: str) -> list[str]:
    text = _remove_gift_text(_norm_text(source_text))
    out: list[str] = []

    def _negated(phrase: str) -> bool:
        compact = re.sub(r"\s+", "", text)
        return any(
            bad in compact
            for bad in (
                f"不限{phrase}", f"无需{phrase}", f"不用{phrase}",
                f"不需要{phrase}", f"无{phrase}门槛", f"新老{phrase}",
            )
        )

    new_customer_ctx = bool(
        re.search(r"(?:仅限|只限|限|需|专享|仅|必须)", text) or text.strip().startswith(("新客", "新人", "新用户"))
    )
    if _NEW_CUSTOMER_SOURCE_RE.search(text) and new_customer_ctx:
        if not any(bad in re.sub(r"\s+", "", text) for bad in ("不限新客", "新老客", "新老用户", "无需新客")):
            out.append("限新客")
    if _MEMBER_SOURCE_RE.search(text) and re.search(r"(?:仅限|只限|限|需|专享|仅|必须)", text):
        if not any(bad in re.sub(r"\s+", "", text) for bad in ("无需会员", "不用会员", "不需会员", "无会员限制")):
            out.append("限会员")
    # Region eligibility restrictions: preserve the explicit source restriction text.
    compact = re.sub(r"\s+", "", text)
    if not any(bad in compact for bad in ("不限地区", "全国可买", "任何地区", "无地区限制")):
        region_patterns = (
            r"(?:仅限|只限|限)\s*(?:发货)?(?:至|到)?\s*((?:广东|江浙沪|华东|华北|华南|新疆|西藏|内蒙古|青海|宁夏|甘肃|海南|港澳台|[\u4e00-\u9fff]{2,8}(?:省|市|地区|区|县)))",
            r"(?:不发货|不配送|不包邮|不发|除外|不含)\s*(?:地区)?[:：]?\s*([\u4e00-\u9fff、，,]{2,24})",
        )
        added_regions: set[str] = set()
        for pattern in region_patterns:
            for match in re.finditer(pattern, text):
                phrase = match.group(0).strip(" ，,、;；。")
                if not phrase or phrase in added_regions:
                    continue
                # Don't turn generic gift/prohibition words into a region label.
                if re.search(r"(?:不含|除外).*(?:赠|券|邮费|运费)", phrase):
                    continue
                added_regions.add(phrase)
                out.append(phrase)
    return out


def _extract_discount_expressions(text: str) -> set[tuple[str, ...]]:
    t = _norm_text(text)
    out: set[tuple[str, ...]] = set()
    for m in _THRESHOLD_RE.finditer(t):
        out.add(("满减", _num_norm(m.group(1)), _num_norm(m.group(2))))
    for m in _PERCENT_DISCOUNT_RE.finditer(t):
        out.add(("折", _num_norm(m.group(1))))
    return out


def _extract_money_amounts(text: str) -> tuple[set[int], set[int], set[int], set[tuple[str, ...]]]:
    t = _norm_text(text)
    current: set[int] = set()
    coupon_or_discount: set[int] = set()
    historical: set[int] = set()
    masks: list[tuple[int, int]] = []
    for m in _THRESHOLD_RE.finditer(t):
        masks.append((m.start(), m.end()))
        disc = _cents(_dec(m.group(2)) or Decimal(0))
        if disc:
            coupon_or_discount.add(disc)
    for m in _PERCENT_DISCOUNT_RE.finditer(t):
        masks.append((m.start(), m.end()))
    for rx in _COUPON_PATTERNS:
        for m in rx.finditer(t):
            c = _cents(_dec(m.group(1)) or Decimal(0))
            if c:
                coupon_or_discount.add(c)
            masks.append((m.start(), m.end()))
    for m in _DISCOUNT_AMOUNT_RE.finditer(t):
        if "后" in t[m.end(): m.end() + 2]:
            continue
        c = _cents(_dec(m.group(1)) or Decimal(0))
        if c:
            coupon_or_discount.add(c)
        masks.append((m.start(), m.end()))
    for m in _HISTORY_RE.finditer(t):
        nums = _NUMBER_RE.findall(m.group(0))
        if nums:
            c = _cents(_dec(nums[-1]) or Decimal(0))
            if c:
                historical.add(c)
        masks.append((m.start(), m.end()))
    for m in _REBATE_RE.finditer(t):
        c = _cents(_dec(m.group(1)) or Decimal(0))
        if c:
            coupon_or_discount.add(c)
        masks.append((m.start(), m.end()))
    if _HISTORY_LABEL_RE.search(t):
        for m in _HISTORY_RE.finditer(t):
            pass
    for m in _MONEY_RE.finditer(t):
        if _overlaps((m.start(), m.end()), masks):
            continue
        c = _cents(_dec(m.group("a") or m.group("b")) or Decimal(0))
        if not c:
            continue
        before = t[max(0, m.start() - 18): m.start()]
        after = t[m.end(): m.end() + 8]
        if _ORIGINAL_CONTEXT_RE.search(before[-12:]) or "历史" in before[-8:] or "原价" in before[-8:]:
            historical.add(c)
            continue
        if _REBATE_CONTEXT_RE.search(before[-10:]):
            coupon_or_discount.add(c)
            continue
        if "券" in after[:2] or "红包" in after[:2]:
            coupon_or_discount.add(c)
            continue
        if _AFTER_RE.search(before[-12:]):
            current.add(c)
            continue
        current.add(c)
    # Explicit coupon/discount patterns may have been double-counted as current if
    # their span did not cover the currency token due to punctuation; remove any
    # non-current role from current only when no independent current context exists.
    return current, coupon_or_discount, historical, _extract_discount_expressions(t)


def validate_steal_amount_claims(
    cleaned: dict[str, str], source_text: str
) -> str | None:
    """Semantic role verification for model price_highlight/why_worth/how_to_buy amounts."""
    src_current, src_coupon, src_hist, src_discounts = _extract_money_amounts(source_text)
    src_discounts |= _extract_discount_expressions(source_text)
    for key in ("price_highlight", "why_worth"):
        text = str(cleaned.get(key) or "")
        if not text:
            continue
        t = _norm_text(text)
        # Threshold/percent discount expressions must exist verbatim in source.
        for expr in _extract_discount_expressions(t):
            if expr not in src_discounts:
                return "ungrounded_numeric_claim"
        # Split clauses to distinguish context roles per amount.
        for clause in re.split(r"[,，。；;\n]", t):
            if not clause.strip():
                continue
            # Mask threshold/percent expressions for money scanning.
            clause_masked = clause
            for rx in (_THRESHOLD_RE, _PERCENT_DISCOUNT_RE):
                clause_masked = rx.sub(" ", clause_masked)
            for m in _MONEY_RE.finditer(clause_masked):
                c = _cents(_dec(m.group("a") or m.group("b")) or Decimal(0))
                if not c:
                    continue
                before = clause_masked[max(0, m.start() - 14): m.start()]
                after = clause_masked[m.end(): m.end() + 6]
                if _ORIGINAL_CONTEXT_RE.search(before[-12:]) or "历史" in before[-6:] or "原价" in before[-6:]:
                    if c not in src_hist and c not in src_current:
                        return "ungrounded_numeric_claim"
                    continue
                is_after_stage = bool(
                    re.search(r"(?:已返后|返后|券后|优惠后|折扣后|立减后)", before[-12:])
                )
                is_coupon = not is_after_stage and (
                    "券" in after[:4]
                    or "红包" in after[:4]
                    or "券" in before[-10:]
                    or "立减" in before[-10:]
                    or "满减" in before[-10:]
                    or "优惠" in before[-10:]
                    or "直降" in before[-10:]
                    or "直减" in before[-10:]
                    or "折扣" in before[-10:]
                    or "省" in before[-10:]
                    or bool(re.search(r"返(?:现金|现|卡|红包|利)?\s*$", before[-10:]))
                )
                if is_coupon:
                    if c not in src_coupon and c not in src_discounts:
                        # Also allow "券" where source record coupon amount in current? no.
                        return "ungrounded_numeric_claim"
                else:
                    if c not in src_current:
                        return "ungrounded_numeric_claim"
    return None


def _extract_source_steps(source_text: str, max_steps: int = 8) -> list[str]:
    safe_text = filter_traffic_text(str(source_text or ""))
    raw_clauses = [
        c.strip() for c in re.split(r"[。！？!?；;\n，,]+", safe_text) if c.strip()
    ]
    clauses = [
        _remove_gift_text(_norm_text(c)).strip(" ；;，,")
        for c in raw_clauses
    ]
    clauses = [c for c in clauses if c]
    steps: list[str] = []
    seen: set[str] = set()
    action_re = re.compile(
        r"(?:先?领(?:取)?\s*(?:\d+(?:\.\d+)?\s*元)?\s*(?:优惠)?券|领券|"
        r"(?:直接买|拍|买|下单|购买|购)\s*\d*\s*(?:件|瓶|盒|包|袋|支|罐|桶|箱)?|"
        r"凑单|凑满|加购|预约|开通会员|加入会员|会员|返卡|返现|"
        r"满\s*\d+(?:\.\d+)?\s*减\s*\d+(?:\.\d+)?|需\s*领券|需\s*拍)"
    )
    for clause in clauses:
        if not clause or is_traffic_diversion_text(clause):
            continue
        action = action_re.search(clause)
        if not action:
            continue
        step = clause
        has_condition = bool(
            re.search(r"(?:必须|务必|需|先|仅限|限购|限会员|会员|领券|领[^，。；;\n]{0,6}券|"
                      r"满\s*\d|凑单|返卡|返现|返利)", clause)
        )
        if len(clause) > 12:
            matched = action.group(0).strip()
            if has_condition:
                marker = re.search(
                    r"(?:必须|务必|需|先领|先拍|先买|先下单|领券|领[^，。；;\n]{0,6}券|"
                    r"满\s*\d|拍\s*\d|下单\s*\d|买\s*\d|凑单|会员|返卡|返现|返利)",
                    clause,
                )
                if marker and marker.start() > 0:
                    step = clause[marker.start():].strip()
                elif marker and marker.start() == 0:
                    step = clause
                elif len(matched) >= 2 and re.search(r"\d|券|件|瓶|盒|包|袋|支|罐|桶", matched):
                    step = matched
            else:
                if len(matched) < 2 or not re.search(r"\d|券|件|瓶|盒|包|袋|支|罐|桶", matched):
                    continue
                step = matched
        if step and step not in seen:
            seen.add(step)
            steps.append(step)
        if len(steps) >= max_steps:
            break
    return steps


def _source_requires_step(source_text: str) -> bool:
    t = _remove_gift_text(_norm_text(filter_traffic_text(str(source_text or ""))))
    return bool(
        re.search(
            r"(?:需|先|必须|要)\s*(?:领|拍|买|下单|凑单|开通会员|加入会员)|"
            r"领券后|拍\s*\d+\s*(?:件|瓶|盒|包|袋|支|罐|桶)|"
            r"满\s*\d+(?:\.\d+)?\s*减\s*\d+(?:\.\d+)?|限会员|会员专享",
            t,
        )
    )


def _normalize_digits_for_match(text: str) -> str:
    t = _norm_text(text)
    def repl(m: re.Match[str]) -> str:
        n = _parse_qty_token(m.group(0))
        return str(n) if n else m.group(0)
    t = re.sub(r"[零一二两三四五六七八九十](?=\s*(?:件|瓶|盒|包|袋|支|罐|桶|折|元|%|％|元)|元)", repl, t)
    t = re.sub(r"(?<=\d)\s+(?=\d)", "", t)
    t = re.sub(r"\s+", "", t)
    return t


def _split_step_subclauses(text: str) -> list[str]:
    t = str(text or "")
    # Split common chained conjunctions only when followed by another action.
    parts = re.split(
        r"(?:然后|并且|再(?=(?:领|拍|买|下|购|凑|加|预|开|返))|"
        r"并(?=(?:领|拍|买|下|购|凑|加|预|开|返)))",
        t,
    )
    return [p.strip() for p in parts if p.strip()]


_COUPON_ACTION_RE = re.compile(
    r"(?:领|领取|抢|用|使用)\s*取?[^，。；;\n]{0,8}?券|领券|需\s*领券"
)
_PURCHASE_ACTION_RE = re.compile(
    r"(?:直接买|购买|下单|入手|拍|买|购|囤)\s*"
    r"(?P<q>\d+(?:\.\d+)?)?\s*"
    r"(?P<u>件|瓶|盒|包|袋|支|罐|桶|箱|套|组|个|只|份)?"
)
_THRESHOLD_FACT_RE = re.compile(r"满\s*(\d+(?:\.\d+)?)\s*减\s*(\d+(?:\.\d+)?)")


def _has_coupon_action(text: str) -> bool:
    return bool(_COUPON_ACTION_RE.search(text or ""))


def _coupon_facts(text: str) -> set[int]:
    t = _normalize_digits_for_match(text)
    amounts: set[int] = set()
    for rx in _COUPON_PATTERNS:
        for m in rx.finditer(t):
            c = _cents(_dec(m.group(1)) or Decimal(0))
            if c:
                amounts.add(c)
    return amounts


def _purchase_facts(text: str) -> list[tuple[str, str]]:
    t = _normalize_digits_for_match(text)
    out: list[tuple[str, str]] = []
    for m in _PURCHASE_ACTION_RE.finditer(t):
        q = m.group("q") or ""
        u = m.group("u") or ""
        if q:
            try:
                q = format(Decimal(q).normalize(), "f")
            except Exception:
                q = q
        out.append((q, u))
    return out


def _source_clauses_norm(text: str) -> list[str]:
    return [
        _normalize_digits_for_match(c)
        for c in re.split(r"[。！？!?；;\n，,]+", str(text or ""))
        if c.strip()
    ]


def _clause_supported(clause: str, source_text: str) -> bool:
    raw_clause = str(clause or "").strip()
    if not raw_clause:
        return True
    if is_traffic_diversion_text(raw_clause):
        return False
    subclauses = _split_step_subclauses(raw_clause)
    if len(subclauses) > 1:
        return all(_clause_supported(sub, source_text) for sub in subclauses)
    c_norm = _normalize_digits_for_match(raw_clause)
    if not c_norm:
        return True
    s_clauses = _source_clauses_norm(source_text)
    if not s_clauses:
        return False
    c_low = c_norm.casefold()
    model_coupon_action = _has_coupon_action(c_low)
    model_coupon_amounts = _coupon_facts(c_low)
    model_purchases = _purchase_facts(c_low)
    model_thresholds = {
        (_num_norm(_dec(a) or Decimal(0)), _num_norm(_dec(b) or Decimal(0)))
        for a, b in _THRESHOLD_FACT_RE.findall(c_low)
    }
    has_member = bool(re.search(r"(?:会员|88vip|plus)", c_low))
    has_cart = "凑" in c_low
    has_rebate = bool(re.search(r"(?:返卡|返现|返红包|返利)", c_low))
    has_cart_action = bool(re.search(r"(?:加购|加入购物车|预约)", c_low))
    has_discount = bool(re.search(r"\d+(?:\.\d+)?\s*折", c_low))
    num_tokens = re.findall(
        r"\d+(?:\.\d+)?(?:元|块钱|折|%|％|件|瓶|盒|包|袋|支|罐|桶|箱|套|组|个|只|张|片|粒|克|g|kg|ml|毫升|升|l|斤)",
        c_low,
    )
    has_any_fact = bool(
        model_coupon_action or model_coupon_amounts or model_purchases
        or model_thresholds or has_member or has_cart or has_rebate
        or has_cart_action or has_discount
    )
    if not has_any_fact:
        return False
    for sc in s_clauses:
        sc_low = sc.casefold()
        if model_coupon_action or model_coupon_amounts:
            src_amounts = _coupon_facts(sc_low)
            if model_coupon_action and not _has_coupon_action(sc_low):
                continue
            if model_coupon_amounts:
                if not src_amounts or not model_coupon_amounts.issubset(src_amounts):
                    continue
            elif not src_amounts and "券" not in sc_low:
                continue
        if model_purchases:
            src_purchases = _purchase_facts(sc_low)
            if not src_purchases:
                continue
            ok_purchase = True
            for q, u in model_purchases:
                if q:
                    if not any(sq == q and (not u or su == u) for sq, su in src_purchases):
                        ok_purchase = False
                        break
                elif u:
                    if not any(su == u for sq, su in src_purchases):
                        ok_purchase = False
                        break
            if not ok_purchase:
                continue
        if model_thresholds:
            src_thresholds = {
                (_num_norm(_dec(a) or Decimal(0)), _num_norm(_dec(b) or Decimal(0)))
                for a, b in _THRESHOLD_FACT_RE.findall(sc_low)
            }
            if not model_thresholds.issubset(src_thresholds):
                continue
        if has_member and not re.search(r"(?:会员|88vip|plus)", sc_low):
            continue
        if has_cart and "凑" not in sc_low:
            continue
        if has_rebate and not re.search(r"(?:返卡|返现|返红包|返利)", sc_low):
            continue
        if has_cart_action and not re.search(r"(?:加购|加入购物车|预约)", sc_low):
            continue
        if any(tok.replace(" ", "") not in sc_low for tok in num_tokens):
            continue
        return True
    return False


def _step_truncation_critical(step: str) -> bool:
    s = _normalize_digits_for_match(step)
    return bool(
        re.search(
            r"(?:仅限|不含|需拍|需领|必须先?|务必|先领|领券|领[^，。；;\n]{0,8}券|"
            r"限新客|限会员|限购|不发货|不发|除外|不包邮|满\s*\d+\s*减\s*\d+|"
            r"拍\s*\d+|下单\s*\d+)",
            s,
        )
    )


def _select_steps_with_cap(steps: list[str], max_len: int) -> tuple[list[str], bool]:
    """Keep complete steps within max_len; preserve critical conditions or reject."""
    clean = [str(s).strip() for s in steps if str(s or "").strip()]
    if not clean:
        return [], False
    joined = "；".join(clean)
    if len(joined) <= max_len:
        return clean, False
    critical = [s for s in clean if _step_truncation_critical(s)]
    optional = [s for s in clean if not _step_truncation_critical(s)]
    critical_joined = "；".join(critical)
    if critical_joined and len(critical_joined) > max_len:
        return [], True
    kept: list[str] = []
    # Include critical steps first (in original order), then fill optional steps.
    kept_ids = {id(s) for s in critical}
    for s in clean:
        if s in critical:
            cand = "；".join([*kept, s])
            if len(cand) <= max_len:
                kept.append(s)
    for s in clean:
        if s in critical:
            continue
        cand = "；".join([*kept, s])
        if len(cand) <= max_len:
            kept.append(s)
    if critical and any(s not in kept for s in critical):
        return [], True
    # Preserve original order among selected steps where possible (already mostly).
    return kept, False


def _clean_model_purchase_steps(
    model_text: Any,
    *,
    source_text: str,
    trusted_steps: list[str] | None = None,
    max_len: int = 180,
) -> tuple[list[str], bool]:
    source_raw = str(source_text or "")
    trusted_raw_text = "\n".join(str(s or "") for s in (trusted_steps or []))
    if trusted_raw_text and _source_required_deleted_by_traffic(trusted_raw_text):
        return [], True
    # Clean trusted source steps: drop traffic clauses only; keep independent legal steps.
    cleaned_trusted: list[str] = []
    for raw_step in trusted_steps or []:
        step = str(raw_step or "").strip()
        if not step:
            continue
        safe = filter_traffic_text(step)
        if not safe:
            continue
        for piece in filter_traffic_clauses(safe):
            if piece and piece not in cleaned_trusted:
                cleaned_trusted.append(piece)
    if _source_required_deleted_by_traffic(source_raw):
        return [], True
    source_steps = _extract_source_steps(source_raw)
    if cleaned_trusted:
        if source_steps:
            trusted_joined = "；".join(cleaned_trusted)
            missing_source = [
                s for s in source_steps if not _clause_supported(s, trusted_joined)
            ]
            if missing_source:
                merged = list(source_steps)
                for step in cleaned_trusted:
                    if step in merged:
                        continue
                    if any(
                        _clause_supported(step, existing)
                        and _clause_supported(existing, step)
                        for existing in merged
                    ):
                        continue
                    merged.append(step)
                cleaned_trusted = merged
        kept, cap_rejected = _select_steps_with_cap(cleaned_trusted, max_len)
        if cap_rejected:
            return [], True
        return kept, False

    # Model path: drop traffic clauses before checking/selection.
    filtered_model = filter_traffic_text(_norm_text(model_text))
    clauses = [
        c.strip(" ；;，,")
        for c in re.split(r"[。！？!?；;，,]", filtered_model)
        if c.strip(" ；;，,,")
    ]
    clauses = [c for c in clauses if not is_traffic_diversion_text(c)]

    def _fallback() -> tuple[list[str], bool]:
        if source_steps:
            kept, cap_rejected = _select_steps_with_cap(source_steps, max_len)
            if cap_rejected:
                return [], True
            return kept, False
        if _source_required_deleted_by_traffic(source_raw) or _source_requires_step(source_raw):
            return [], True
        return [], False

    if not clauses:
        return _fallback()
    if not all(_clause_supported(c, source_raw) for c in clauses):
        return _fallback()
    # Verified model clauses must not omit any verifiable source step/condition.
    if source_steps:
        model_joined = "；".join(clauses)
        if not all(_clause_supported(s, model_joined) for s in source_steps):
            return _fallback()
    kept, cap_rejected = _select_steps_with_cap(clauses, max_len)
    if cap_rejected:
        return [], True
    if not kept and (_source_requires_step(source_raw) or _source_required_deleted_by_traffic(source_raw)):
        return [], True
    return kept, False


def _clean_model_purchase_text(
    model_text: Any,
    *,
    source_text: str,
    trusted_steps: list[str] | None = None,
    max_len: int = 180,
) -> tuple[str, bool]:
    steps, rejected = _clean_model_purchase_steps(
        model_text, source_text=source_text, trusted_steps=trusted_steps, max_len=max_len
    )
    return "；".join(steps), rejected


def sanitize_purchase_fields(
    *,
    model_how_to_buy: Any,
    source_texts: Iterable[Any],
    trusted_steps: list[str] | None = None,
) -> tuple[str, list[str], bool]:
    source_text = "\n".join(str(x or "") for x in source_texts if str(x or "").strip())
    model_t = str(model_how_to_buy or "").strip()
    trusted_t = [str(s).strip() for s in (trusted_steps or []) if str(s or "").strip()]
    conflict = purchase_eligibility_conflict(source_text, [model_t, *trusted_t])
    if conflict:
        return "", [], True
    steps, rejected = _clean_model_purchase_steps(
        model_how_to_buy, source_text=source_text, trusted_steps=trusted_t or None, max_len=180
    )
    if rejected:
        return "", [], True
    how = "；".join(steps)
    if len(how) > 180:
        # _select_steps_with_cap already enforces <=180; defensive fallback.
        return "", [], True
    return how, steps, rejected


def _purchase_claim_ungrounded(text: str, source_text: str) -> bool:
    """Check purchase/coupon action clauses in non-step fields (亮点/推荐理由)."""
    raw = filter_traffic_text(str(text or ""))
    if not raw:
        return False
    for clause in re.split(r"[。！？!?；;\n，,]+", raw):
        clause = clause.strip()
        if not clause:
            continue
        if not re.search(
            r"(?:先?领(?:取)?[^，。；;\n]{0,8}?券|领券|拍\s*\d|下单|拍下|"
            r"加购|加入购物车|凑单|预约|开通会员|加入会员|直接买)",
            clause,
        ):
            continue
        if not _clause_supported(clause, source_text):
            return True
    return False


def validate_purchase_claims(
    source_text: Any, model_texts: Iterable[Any]
) -> str | None:
    """Shared ordinary-card/steal eligibility + non-dropdown purchase action check."""
    texts = [str(t or "") for t in model_texts if str(t or "").strip()]
    conflict = purchase_eligibility_conflict(source_text, texts)
    if conflict:
        return conflict
    safe_source = filter_traffic_text(str(source_text or ""))
    for text in texts:
        if _purchase_claim_ungrounded(text, safe_source):
            return "purchase_step_missing"
    return None


def validate_steal_text_grounding(
    cleaned: dict[str, str], source_text: str
) -> tuple[dict[str, str] | None, str]:
    """Validate semantic amounts, eligibility, steps/restrictions for steal alert."""
    # Amounts / discounts / thresholds.
    amount_err = validate_steal_amount_claims(cleaned, source_text)
    if amount_err:
        return None, amount_err
    # Steal keeps its existing strict safety rejection for model contact/URL diversion.
    for _k in ("price_highlight", "why_worth", "how_to_buy"):
        if is_traffic_diversion_text(cleaned.get(_k)):
            return None, "model_contact_forbidden"
    source_safe = filter_traffic_text(str(source_text or ""))
    all_text = " ".join(str(cleaned.get(k) or "") for k in ("price_highlight", "why_worth", "how_to_buy"))
    restrictions = _source_restrictions(source_safe)
    conflict = purchase_eligibility_conflict(source_safe, [all_text])
    if conflict:
        return None, conflict
    # Non-step fields must not smuggle ungrounded purchase/coupon action claims.
    for _k in ("price_highlight", "why_worth"):
        if _purchase_claim_ungrounded(str(cleaned.get(_k) or ""), source_safe):
            return None, "purchase_step_missing"
    # Required textual restriction if source had it.
    why = str(cleaned.get("why_worth") or "")
    missing_restrictions = [r for r in restrictions if r not in why and r not in cleaned.get("price_highlight", "")]
    if missing_restrictions:
        prefix = "；".join(missing_restrictions)
        why = f"{prefix}；{why}" if why else prefix
        # Ensure critical restriction survives truncation (max 180 chars for field).
        if len(why) > 180:
            why = why[:179].rstrip() + "…"
            if any(r not in why for r in restrictions):
                budget = max(0, 180 - len(prefix) - 1)
                rest = str(cleaned.get("why_worth") or "")
                why = f"{prefix}；{rest[:budget].rstrip()}" if budget > 0 else prefix[:180]
        cleaned["why_worth"] = why
    # Purchase steps: prefer verified source steps; clear unprovable optional steps.
    how, rejected = _clean_model_purchase_text(
        cleaned.get("how_to_buy"), source_text=source_safe, trusted_steps=None, max_len=180
    )
    if rejected:
        return None, "purchase_step_missing"
    cleaned["how_to_buy"] = how
    if not how and _source_requires_step(source_safe):
        return None, "purchase_step_missing"
    return cleaned, "ok"


# ---------------------------------------------------------------------------
# Global product exclusions (configured block; default absent = disabled)
# ---------------------------------------------------------------------------
def _active_global_config(rules: Any) -> dict[str, Any] | None:
    if rules is None:
        return None
    cfg = getattr(rules, "global_product_exclusions", None)
    if not isinstance(cfg, dict) or not cfg:
        # Allow dict-compatible test stubs.
        if isinstance(rules, dict):
            cfg = rules.get("global_product_exclusions")
    if not isinstance(cfg, dict) or not cfg:
        return None
    if not (
        cfg.get("terms")
        or cfg.get("series_only")
        or bool(cfg.get("frozen_raw_pork"))
    ):
        return None
    return cfg


def _split_title_segments(title: Any) -> list[str]:
    raw = _norm_text(title)
    if not raw:
        return []
    # Mixed/main product bundles separated by plus/comma-like list markers:
    # check each main product independently (classic exception never spans items).
    parts = re.split(r"\s*[+＆&]\s*|[、；;，,]\s*", raw)
    out: list[str] = []
    for part in parts:
        main, known = _split_main_and_gift(part)
        if known and main and main.strip():
            out.append(main.strip())
    return out


def _main_segments(title: Any, summary: Any = "", content: Any = "") -> list[str]:
    segments: list[str] = []
    for part in _split_title_segments(title):
        segments.append(part)
    for extra in (summary, content):
        raw_extra = _norm_text(extra)
        if not raw_extra:
            continue
        for clause in re.split(r"[,，。；;\n]", raw_extra):
            clause = clause.strip()
            if not clause:
                continue
            if re.match(r"^(?:广告|推广|推荐位|赞助|对比|比较|相比|PK|VS\b)", clause, re.IGNORECASE):
                continue
            for piece in re.split(r"\s*[+＆&]\s*", clause):
                main, known = _split_main_and_gift(piece)
                if known and main:
                    # Drop pure comparison clauses when they mention a term.
                    if re.search(r"(?:对比|比较|相比|\bPK\b|\bVS\b)", main, re.IGNORECASE):
                        continue
                    segments.append(main)
    return segments


def _frozen_raw_pork_hit(segments: list[str]) -> bool:
    text = _compact(" ".join(segments))
    if not text:
        return False
    # Remove ingredient list fragments: ingredients mentioning pork don't count.
    text = re.sub(r"(?:配料表?|成分表?|原料表?)[:：]?[^。；;]*", " ", text)
    # Usage suggestions ("适合包饺子", "做肉饼用", "可做丸子") are not product names.
    text = re.sub(
        r"(?:适合|可用于?|用来?|用作?|拿来|可以?做|可做|能做|做|包|烹[饪调]?|食用)?\s*"
        r"(?:包饺子|包馄饨|包包子|做饺子|做馄饨|做肉饼|做肉丸|做丸子|做馅|做汤|煮汤|炖汤|烧烤|煎炸|油炸|煎|炸|炒|炖|食用|吃)"
        r"(?:用)?",
        " ",
        text,
    )
    if re.search(r"(?:水饺|饺子|馄饨|云吞|包子|馒头|花卷|面包|香肠|火腿肠?|培根|腊肉|腊肠|午餐肉|肉丸|丸子|肉饼|肉串|熟食|卤味|酱肉|调理|拼接|合成|重组|预制菜|半成品|罐头|肉松|肉干|猪肉脯|红烧肉|扣肉|酥肉|烤肠|贡丸|鱼丸)", text):
        return False
    # Frozen cue must be positive (not 非冷冻/不冷冻/未冷冻/无冷冻).
    freeze_prefixes = ["非", "不", "未", "无", "没有", "并非", "不是", "勿", "别"]
    has_freeze = False
    for m in re.finditer(r"(?:冷冻|速冻|冰冻|冻品|冻(?:猪|肉|五|排|里|梅|品))", text):
        if not _is_negated(text, m.start(), freeze_prefixes):
            has_freeze = True
            break
    if not has_freeze:
        return False
    pork = re.search(
        r"(?:猪(?:肉|五花肉?|里脊|排骨|排|蹄|肘|颈肉|腿肉|前腿肉|后腿肉|梅花肉|腩|肋排|龙骨|扇骨|脊骨|大骨|筒骨|肉馅|肉末|绞肉|肉片|肉丝|肉块|肉丁|脚|手)|"
        r"五花肉|梅花肉|猪排|猪肋排|猪里脊|猪排骨|猪蹄|猪肘)",
        text,
    )
    if not pork:
        return False
    return True



def _global_config_series(rules: Any, cfg: dict[str, Any]) -> tuple[dict[str, Any] | None, list[str], list[str]]:
    series = cfg.get("series_only")
    if not isinstance(series, dict):
        return None, [], []
    category = str(series.get("category") or "").strip()
    brand = str(series.get("brand") or "").strip()
    parent = str(series.get("parent") or "").strip()
    required = str(series.get("required_title") or "").strip()
    parent_aliases = [str(x).strip() for x in (series.get("parent_aliases") or []) if str(x).strip()]
    aliases_map = getattr(rules, "brand_aliases", {}) if not isinstance(rules, dict) else rules.get("brand_aliases", {})
    aliases_map = aliases_map if isinstance(aliases_map, dict) else {}
    def expand(name: str) -> list[str]:
        out = [name]
        for key, vals in aliases_map.items():
            if unicodedata.normalize("NFKC", str(key)).casefold() == unicodedata.normalize("NFKC", name).casefold():
                if isinstance(vals, (list, tuple)):
                    out.extend(str(v).strip() for v in vals if str(v).strip())
                elif isinstance(vals, str) and vals.strip():
                    out.append(vals.strip())
        return out
    tokens: list[str] = []
    for tok in (*expand(brand), *expand(parent), *parent_aliases):
        if tok and tok not in tokens:
            tokens.append(tok)
    return series, tokens, parent_aliases


def _classic_exception_ok(title: Any, rules: Any, series: dict[str, Any]) -> bool:
    if not title:
        return False
    category = str(series.get("category") or "").strip()
    brand = str(series.get("brand") or "").strip()
    parent = str(series.get("parent") or "").strip()
    required = str(series.get("required_title") or "").strip()
    if not (category and brand and parent and required):
        return False
    # Category must be active valid custom category (v1.1.21 rules).
    disabled = {
        unicodedata.normalize("NFKC", str(x)).strip()
        for x in (getattr(rules, "disabled_categories", ()) or ())
        if str(x or "").strip()
    }
    if category in disabled:
        return False
    custom = getattr(rules, "custom_categories", {}) or {}
    if not isinstance(custom, dict) or category not in custom:
        return False
    cfg = custom.get(category)
    if not isinstance(cfg, dict) or cfg.get("import_only") is not False:
        return False
    allowed_map = getattr(rules, "category_allowed_brands", {}) or {}
    if not isinstance(allowed_map, dict):
        return False
    allowed = allowed_map.get(category)
    if not isinstance(allowed, (list, tuple)) or not any(isinstance(x, str) and x.strip() for x in allowed):
        return False
    # Only the specific main-title item can prove classic frozen evidence.
    raw_title = _norm_text(title)
    main_raw, known = _split_main_and_gift(raw_title)
    if not known or not main_raw.strip():
        return False
    main_text = main_raw.strip()
    main_norm = unicodedata.normalize("NFKC", main_text).casefold()
    # Must have explicit frozen/ice-cream evidence on this very item; baked/finished
    # products using the flavour name are not eligible for this narrow exception.
    if re.search(r"(?:饼干|蛋糕|面包|曲奇|月饼|威化|蛋卷|糖果|饮料|奶茶)", main_norm):
        return False
    if not re.search(r"(?:冰淇淋|冰激凌|雪糕|冰棍|冰糕|甜筒|脆筒|冷冻|速冻|冻品)", main_norm):
        return False
    prefixes = _normalize_prefixes(getattr(rules, "negation_prefixes", None))
    # Required title must be positive in main title.
    if not _token_matches(main_text, required, prefixes):
        return False
    # Reuse v1.1.21 title/binding/blocked-term validation lazily (pure helpers).
    try:
        from app.prefilter import _normalize_negation_prefixes, _target_title_valid  # type: ignore
        aliases = getattr(rules, "brand_aliases", {}) or {}
        p2 = _normalize_negation_prefixes(prefixes)
        if not _target_title_valid(
            category, cfg, main_text, main_norm, True, rules, aliases, p2
        ):
            return False
    except Exception:
        # Conservative fallback: required title positive + no category blocked term.
        blocked_map = getattr(rules, "category_blocked_terms", {}) or {}
        terms = blocked_map.get(category) if isinstance(blocked_map, dict) else None
        for term in terms or []:
            if _token_matches(main_text, str(term), prefixes):
                return False
    # Parent if present must precede child/required evidence (reject reversed order).
    if _token_matches(main_text, parent, prefixes) and required:
        pidx = main_norm.find(unicodedata.normalize("NFKC", parent).casefold())
        ridx = main_norm.find(unicodedata.normalize("NFKC", required).casefold())
        if pidx >= 0 and ridx >= 0 and ridx < pidx:
            return False
    return True


_CLASSIC_MARKETING_RE = re.compile(
    r"(?:好价|优惠|推荐|值得买|值友|爆料|速冲|手慢无|历史低价|白菜价|绝对值|"
    r"抓紧|快冲|好单|线报|超值|特价|热卖|包邮|自营|官方|旗舰店|限时|活动价?)"
)
_CLASSIC_PRICE_RE = re.compile(r"[¥￥]?\d+(?:\.\d+)?\s*(?:元|块钱|块)")
_CLASSIC_PUNCT_RE = re.compile(r"[\s,，。；;:：!！?？、|·\-—–_/\\()（）\[\]【】]+")
_CLASSIC_RESIDUAL_RE = re.compile(
    r"(?:[0-9a-z×x*.]|ml|g|kg|l|支|瓶|盒|包|袋|件|罐|桶|片|抽|卷|个|只|条|根|把|颗|粒|枚|斤|克|千克|公斤|毫升|升)+"
)


def _classic_duplicate_core(text: Any) -> str:
    raw = unicodedata.normalize("NFKC", str(text or "")).casefold()
    raw = _CLASSIC_PRICE_RE.sub("", raw)
    raw = _CLASSIC_MARKETING_RE.sub("", raw)
    raw = _CLASSIC_PUNCT_RE.sub("", raw)
    return raw


def _is_duplicate_classic_description(extra: str, approved_title: str) -> bool:
    extra_core = _classic_duplicate_core(extra)
    title_core = _classic_duplicate_core(approved_title)
    if not extra_core or not title_core:
        return False
    if extra_core == title_core:
        return True
    if title_core in extra_core:
        residual = extra_core.replace(title_core, "", 1)
        return not residual or bool(_CLASSIC_RESIDUAL_RE.fullmatch(residual))
    if extra_core in title_core:
        residual = title_core.replace(extra_core, "", 1)
        return not residual or bool(_CLASSIC_RESIDUAL_RE.fullmatch(residual))
    return False


def match_global_product_exclusion(
    *, title: Any, summary: Any = "", content: Any = "", rules: Any = None
) -> str | None:
    """Return matched category/term label (internal diagnostics) or None.

    The public rejection reason is always GLOBAL_EXCLUDED_REASON.
    """
    cfg = _active_global_config(rules)
    if not cfg:
        return None
    title_segments = _split_title_segments(title)
    extra_segments: list[str] = []
    for extra in (summary, content):
        raw_extra = _norm_text(extra)
        if not raw_extra:
            continue
        for clause in re.split(r"[,，。；;\n]", raw_extra):
            clause = clause.strip()
            if not clause:
                continue
            if re.match(r"^(?:广告|推广|推荐位|赞助|对比|比较|相比|PK|VS\b)", clause, re.IGNORECASE):
                continue
            for piece in re.split(r"\s*[+＆&]\s*", clause):
                main, known = _split_main_and_gift(piece)
                if known and main:
                    if re.search(r"(?:对比|比较|相比|\bPK\b|\bVS\b)", main, re.IGNORECASE):
                        continue
                    extra_segments.append(main)
    if not title_segments and not extra_segments:
        return None
    segments = [(seg, True) for seg in title_segments] + [(seg, False) for seg in extra_segments]
    prefixes = _normalize_prefixes(getattr(rules, "negation_prefixes", None))
    terms = cfg.get("terms") or []
    for seg, _is_title in segments:
        for term in terms:
            if isinstance(term, str) and term.strip() and _token_matches(seg, term.strip(), prefixes):
                return term.strip()
    if bool(cfg.get("frozen_raw_pork")):
        for seg, _is_title in segments:
            if _frozen_raw_pork_hit([seg]):
                return "frozen_raw_pork"
    series, series_tokens, _parent_aliases = _global_config_series(rules, cfg)
    if series and series_tokens:
        approved_title_segments: list[str] = []
        for seg, is_title in segments:
            if not is_title:
                continue
            if not any(_token_matches(seg, token, prefixes) for token in series_tokens):
                continue
            if _classic_exception_ok(seg, rules, series):
                approved_title_segments.append(seg)
        for seg, is_title in segments:
            if any(_token_matches(seg, token, prefixes) for token in series_tokens):
                if is_title and _classic_exception_ok(seg, rules, series):
                    continue
                if not is_title and any(
                    _is_duplicate_classic_description(seg, approved)
                    for approved in approved_title_segments
                ):
                    continue
                return "series_only"
    return None


def global_product_exclusion_reason(
    *, title: Any, summary: Any = "", content: Any = "", rules: Any = None
) -> str | None:
    hit = match_global_product_exclusion(title=title, summary=summary, content=content, rules=rules)
    return GLOBAL_EXCLUDED_REASON if hit else None
