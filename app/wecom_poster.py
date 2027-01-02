"""WeCom V2 cover poster: pure spec building, offline JPEG synthesis, bounded caches.

No database, network or temporary-file access lives in this module.  All image
work happens in memory with ``io.BytesIO`` and a single dedicated worker thread
owned by :class:`WeComCoverRuntime`.
"""
from __future__ import annotations

import asyncio
import hashlib
import io
import json
import logging
import math
import os
import re
import threading
import time
import unicodedata
from collections import OrderedDict
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any, Callable, Iterable

logger = logging.getLogger("deal_monitor.wecom_poster")

try:  # Pillow is a hard runtime requirement in the image, but never crash startup.
    from PIL import Image, ImageDraw, ImageFont, ImageOps
except Exception:  # pragma: no cover - exercised only when dependency is absent
    Image = None  # type: ignore[assignment]
    ImageDraw = None  # type: ignore[assignment]
    ImageFont = None  # type: ignore[assignment]
    ImageOps = None  # type: ignore[assignment]

POSTER_TEMPLATE_VERSION = "v2"
# Internal cache-key revision: changes rendering semantics without changing the
# public template name (`v2`) or queue format.
POSTER_RENDER_REVISION = "v2-render-20261230-r2"
POSTER_WIDTH = 1068
POSTER_HEIGHT = 455
POSTER_LEFT_BOX = (44, 32, 396, 396)
POSTER_RIGHT_BOX = (466, 32, 558, 396)
POSTER_RIGHT_PADDING = 28
POSTER_CONTENT_WIDTH = 502
POSTER_TOP_BAR_HEIGHT = 6
POSTER_JPEG_QUALITIES = (85, 78)
POSTER_MAX_INPUT_BYTES = 2 * 1024 * 1024
POSTER_MIN_INPUT_BYTES = 5
POSTER_MAX_OUTPUT_BYTES = 200 * 1024
POSTER_MIN_SHORT_SIDE = 200
POSTER_MAX_LONG_SIDE = 4096
POSTER_MAX_PIXELS = 4_000_000
POSTER_MIN_ASPECT = 0.75
POSTER_MAX_ASPECT = 2.4
POSTER_SPEC_FIELD_LIMIT = 120
POSTER_ENCODING_SIGNATURE = (
    "jpeg", 85, 78, 200 * 1024, True, False
)

POSTER_SPEC_KEYS: tuple[str, ...] = (
    "tier_kind",
    "badge",
    "platform",
    "price_big",
    "unit_price",
    "spec_left",
    "spec_right",
    "brand_title",
    "ref_line",
)
POSTER_KIND_META: dict[str, tuple[str, str]] = {
    "hot": ("囤货刚需", "#DC2626"),
    "normal": ("日常好价", "#16A34A"),
    "price_drop": ("降价提醒", "#EA580C"),
    "spec_warning": ("规格不全", "#D97706"),
}
POSTER_LEGACY_BADGES: dict[str, tuple[str, ...]] = {
    "hot": ("囤货刚需", "🔥 囤货刚需", "破底漏价", "🔥 破底漏价"),
    "normal": ("日常好价", "🟢 日常好价", "常规好价", "🟢 常规好价"),
    "price_drop": ("降价提醒", "🟢 降价提醒"),
    "spec_warning": ("规格不全", "⚠️ 规格不全"),
}
POSTER_BG = "#F4F7FC"
POSTER_CARD_BG = "#FFFFFF"
POSTER_CARD_BORDER = "#DAE2EE"
POSTER_TEXT_DARK = "#0F172A"
POSTER_TEXT_MUTED = "#64748B"
POSTER_UNIT_RED = "#DC2626"
POSTER_SPEC_BG = "#F1F5F9"

COVER_DEGRADE_REASONS: tuple[str, ...] = (
    "mode_off",
    "spec_invalid",
    "no_bytes",
    "rules_unavailable",
    "circuit_open",
    "busy",
    "budget",
    "encode_failed",
    "image_invalid",
    "quota_zero",
    "quota_exhausted",
    "upload_failed",
    "upload_rate_limited",
    "upload_ambiguous",
    "cache_invalid",
    "db_error",
    "business_cancelled",
    "state_changed",
    "other",
)

_IMAGE_FORMAT_BY_MIME = {"image/jpeg": "JPEG", "image/png": "PNG", "image/webp": "WEBP"}
_ALLOWED_FORMATS = frozenset(_IMAGE_FORMAT_BY_MIME.values())

_FONT_CANDIDATE_ENV_KEYS = ("WECOM_POSTER_FONT_PATHS", "WECOM_POSTER_FONT_PATH")
_FONT_CANDIDATES = (
    "/usr/share/fonts/truetype/wqy/wqy-zenhei.ttc",
    "/usr/share/fonts/truetype/wqy/wqy-microhei.ttc",
    "/usr/share/fonts/opentype/noto/NotoSansCJK-Regular.ttc",
    "/usr/share/fonts/truetype/noto/NotoSansCJK-Regular.ttc",
    "/usr/share/fonts/truetype/noto/NotoSansCJKsc-Regular.otf",
    "/usr/share/fonts/truetype/arphic/uming.ttc",
    "/usr/share/fonts/truetype/droid/DroidSansFallbackFull.ttf",
    "C:/Windows/Fonts/msyh.ttc",
    "C:/Windows/Fonts/msyhbd.ttc",
    "C:/Windows/Fonts/simhei.ttf",
    "C:/Windows/Fonts/simsun.ttc",
    "C:/Windows/Fonts/Deng.ttf",
)
_FONT_CACHE: "OrderedDict[tuple[str, int], Any]" = OrderedDict()
_FONT_CACHE_LOCK = threading.RLock()
_FONT_CACHE_MAX = 64


# ---------------------------------------------------------------------------
# Text / price helpers
# ---------------------------------------------------------------------------
def _get(obj: Any, key: str, default: Any = None) -> Any:
    if isinstance(obj, dict):
        return obj.get(key, default)
    try:
        return getattr(obj, key, default)
    except Exception:
        return default


def _finite_positive(value: Any) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, str):
        return None
    try:
        number = float(value)
    except (TypeError, ValueError, OverflowError):
        return None
    if not math.isfinite(number) or number <= 0:
        return None
    return number


def _plain_snapshot_text(value: Any, *, limit: int = POSTER_SPEC_FIELD_LIMIT) -> str:
    # Only scalar string fields are public display text; never stringify nested
    # objects/containers (which could accidentally serialise private data).
    if not isinstance(value, str):
        return ""
    text = sanitize_poster_text(value)
    if len(text) > limit:
        text = text[:limit].rstrip()
    return text


def _json_dict(value: Any) -> dict[str, Any] | None:
    if isinstance(value, dict):
        return value
    if isinstance(value, str) and value.strip():
        try:
            parsed = json.loads(value)
        except (TypeError, ValueError):
            return None
        return parsed if isinstance(parsed, dict) else None
    return None


def _read_cents(value: Any, *, allow_zero: bool = False) -> tuple[str, float | None]:
    """Return (status, yuan) where status is absent / valid / invalid.

    Non-positive monetary amounts are rejected; ``allow_zero`` is only for
    fields like cashback where 0 explicitly means "no cashback".
    """
    if value is None:
        return "absent", None
    if isinstance(value, bool):
        return "invalid", None
    if not isinstance(value, (int, float)):
        return "invalid", None
    try:
        cents = float(value)
    except (TypeError, ValueError, OverflowError):
        return "invalid", None
    if not math.isfinite(cents):
        return "invalid", None
    if cents == 0:
        return ("absent", None) if allow_zero else ("invalid", None)
    if cents < 0:
        return "invalid", None
    yuan = cents / 100.0
    if round(yuan + 0.0, 2) <= 0:
        return "invalid", None
    return "valid", yuan


def _read_positive_number(value: Any) -> float | None:
    number = _finite_positive(value)
    if number is None:
        return None
    if round(number, 2) <= 0:
        return None
    return number


_UNIT_TOKEN_RE = re.compile(
    r"^(?:\d+(?:\.\d+)?)?(?:"
    r"kg|g|mg|ml|l|m|cm|mm|oz|lb|"
    r"斤|两|克|千克|公斤|毫升|升|米|厘米|毫米|"
    r"抽|卷|片|粒|颗|包|袋|盒|瓶|罐|听|桶|箱|件|支|只|条|张|个|枚|组|套|提|板|排|杯|碗|份|对|双|副|台|部|本|册|壶|坛|筒|把|串|盖|层"
    r")$",
    re.IGNORECASE,
)
_PLACEHOLDER_UNITS = frozenset({
    "元", "块", "块元", "未知", "待定", "无", "暂无", "不详", "待确认", "待核对",
    "默认", "其他", "其它", "单位", "unit", "none", "null", "na", "n/a",
    "unknown", "tbd", "placeholder", "?", "-", "--", "—", "货币",
})


def _clean_unit_suffix(raw: Any) -> str:
    if not isinstance(raw, str):
        return ""
    try:
        suffix = unicodedata.normalize("NFKC", raw).strip()
    except Exception:
        suffix = raw.strip()
    if suffix.startswith("元/"):
        suffix = suffix[2:]
    suffix = suffix.lstrip("/").strip()
    suffix = _plain_snapshot_text(suffix, limit=10_000)
    if not suffix:
        return ""
    low = suffix.casefold()
    if low in _PLACEHOLDER_UNITS:
        return ""
    compact = re.sub(r"\s+", "", suffix)
    if not compact or compact.casefold() in _PLACEHOLDER_UNITS:
        return ""
    # Only recognized measurement/count units (optionally prefixed by a quantity)
    # count as trustworthy.  Arbitrary letter/CJK strings such as "未知" are rejected.
    if not _UNIT_TOKEN_RE.fullmatch(compact):
        return ""
    return suffix


def _unit_suffix(snapshot: Any) -> str:
    label = _get(snapshot, "standard_unit_label")
    if not isinstance(label, str) or not label:
        label = _get(snapshot, "partial_unit_suffix")
    if not isinstance(label, str):
        label = ""
    cleaned = _clean_unit_suffix(label)
    return cleaned[:32] if cleaned else ""


def _read_unit_price_text(snapshot: Any) -> tuple[str, str]:
    """Return (status, formatted unit text) with strict numeric and unit checks."""
    raw = _get(snapshot, "effective_unit_price")
    suffix_raw = _get(snapshot, "standard_unit_label")
    if raw is None:
        raw = _get(snapshot, "partial_unit_price")
        alt_suffix = _get(snapshot, "partial_unit_suffix")
        if isinstance(alt_suffix, str) and alt_suffix.strip():
            suffix_raw = alt_suffix
    if raw is None:
        return "absent", ""
    price = _read_positive_number(raw)
    if price is None:
        return "invalid", ""
    suffix = _clean_unit_suffix(suffix_raw)
    if not suffix:
        # Never render a lone "¥3.49" when the unit is missing/untrusted.  A
        # reliable total elsewhere in the snapshot is kept by the builder.
        return "absent", ""
    return "valid", f"¥{price:.2f}/{suffix}"


def _unit_price_text(snapshot: Any) -> str:
    return _read_unit_price_text(snapshot)[1]


def _format_unit_price_with_suffix(price: float, suffix: str) -> str:
    suffix_text = f"/{suffix}" if suffix else ""
    return f"¥{price:.2f}{suffix_text}"


def _is_below_lower_bound(snapshot: Any) -> bool:
    return (
        str(_get(snapshot, "card_kind") or "").strip().lower() == "below_lower_bound"
        or str(_get(snapshot, "tier") or "").strip().lower() == "below_lower_bound"
    )


def _resolve_kind(snapshot: Any, kind: str | None) -> str | None:
    card_kind = str(_get(snapshot, "card_kind") or "").strip().lower()
    if card_kind == "price_reference" or _is_below_lower_bound(snapshot):
        return None
    tier = str(_get(snapshot, "tier") or "").strip().lower()
    explicit = str(kind or "").strip().lower()
    if (
        explicit in {"spec", "spec_warning"}
        or card_kind == "spec_warning"
        or tier in {"spec", "spec_warning"}
    ):
        return "spec_warning"
    if explicit in POSTER_KIND_META:
        return explicit
    if tier in POSTER_KIND_META:
        return tier
    if card_kind in POSTER_KIND_META:
        return card_kind
    return None


def _reference_line(
    snapshot: Any,
    *,
    kind: str,
    suffix: str,
    benchmark: Any,
) -> str:
    suffix_text = f"/{suffix}" if suffix else ""
    memory = _json_dict(_get(snapshot, "memory_compare_json"))
    if kind == "price_drop" and memory:
        status_prev, prev = _read_cents(memory.get("previous_price_cents"))
        status_saved, saved = _read_cents(memory.get("saved_cents"))
        if status_prev == "valid" and status_saved == "valid" and prev is not None and saved is not None:
            return f"同款上次见过 ¥{prev:.2f} → 少花 ¥{saved:.2f}"
        if status_prev == "valid" and prev is not None:
            return f"同款上次见过 ¥{prev:.2f}"

    if benchmark is not None:
        local_days = _finite_positive(_get(benchmark, "local_days"))
        median = _get(benchmark, "median_unit", None)
        if median is None:
            median = _get(benchmark, "local_median_unit", None)
        if median is None:
            median = _get(benchmark, "local_avg_unit", None)
        median_f = _read_positive_number(median)
        if suffix and local_days is not None and local_days >= 3 and median_f is not None:
            return f"近90天均价 {_format_unit_price_with_suffix(median_f, suffix)}"

    cohort_days_raw = _get(snapshot, "cohort_days")
    cohort_median_raw = _get(snapshot, "cohort_median_unit")
    if cohort_days_raw is None and benchmark is not None:
        cohort_days_raw = _get(benchmark, "cohort_days")
    if cohort_median_raw is None and benchmark is not None:
        cohort_median_raw = _get(benchmark, "cohort_median_unit")
    cohort_days = _finite_positive(cohort_days_raw)
    cohort_median = _read_positive_number(cohort_median_raw)
    if suffix and cohort_days is not None and cohort_days >= 3 and cohort_median is not None:
        return f"同类近90天均价 {_format_unit_price_with_suffix(cohort_median, suffix)}"

    cold_raw = _get(snapshot, "cold_baseline_unit")
    if cold_raw is None and benchmark is not None:
        cold_raw = _get(benchmark, "cold_baseline_unit")
    cold = _read_positive_number(cold_raw)
    if suffix and cold is not None:
        return f"冷启动参考 {_format_unit_price_with_suffix(cold, suffix)}"

    points = _plain_snapshot_text(_get(snapshot, "rebate_points_text") or "", limit=48)
    if points and points.lower() not in {"无", "none", "0"}:
        return f"另返{points}"
    return ""


def _split_spec_text(snapshot: Any) -> tuple[str, str]:
    raw_value = _get(snapshot, "spec_summary") or _get(snapshot, "partial_spec_text") or ""
    if not isinstance(raw_value, str):
        return "", ""
    raw = raw_value.strip()
    if not raw:
        return "", ""
    text = _plain_snapshot_text(raw, limit=120)
    for sep in ("，共", ", 共"):
        if sep in text:
            left, right = text.split(sep, 1)
            left = left.strip()
            right = ("共" + right).strip()
            return (
                _plain_snapshot_text(left, limit=80),
                _plain_snapshot_text(right, limit=80),
            )
    return _plain_snapshot_text(text, limit=80), ""


def _brand_title(snapshot: Any) -> str:
    brand = _plain_snapshot_text(_get(snapshot, "brand") or "", limit=60)
    product = _plain_snapshot_text(_get(snapshot, "series_or_product") or "", limit=80)
    if brand and product:
        title = f"{brand} {product}"
    elif product:
        title = product
    elif brand:
        title = brand
    else:
        title = _plain_snapshot_text(_get(snapshot, "product_name") or "", limit=120)
    return _plain_snapshot_text(title, limit=POSTER_SPEC_FIELD_LIMIT)


def build_wecom_poster_spec(
    snapshot: Any, kind: str | None, benchmark: Any = None
) -> dict[str, str] | None:
    """Build the exactly-nine-field display spec from public snapshot fields only."""
    try:
        if snapshot is None:
            return None
        tier_kind = _resolve_kind(snapshot, kind)
        if tier_kind is None:
            return None

        cash_status, cash = _read_cents(_get(snapshot, "cash_total_cents"))
        rebate_status, rebate = _read_cents(
            _get(snapshot, "rebate_cash_cents"), allow_zero=True
        )
        eff_status, eff_total = _read_cents(_get(snapshot, "effective_total_cents"))
        if "invalid" in {cash_status, rebate_status, eff_status}:
            return None
        after_raw = _get(snapshot, "price_already_after_rebate")
        if isinstance(after_raw, bool):
            after_rebate = after_raw
        elif type(after_raw) is int:
            after_rebate = after_raw != 0
        elif isinstance(after_raw, str):
            after_rebate = after_raw.strip().lower() in {"1", "true"}
        else:
            after_rebate = False

        suffix = _unit_suffix(snapshot)
        unit_status, unit_text = _read_unit_price_text(snapshot)
        if unit_status == "invalid":
            return None
        memory = _json_dict(_get(snapshot, "memory_compare_json"))
        mem_status, mem_current = ("absent", None)
        if memory:
            mem_status, mem_current = _read_cents(memory.get("current_price_cents"))
            if mem_status == "invalid":
                mem_status, mem_current = "absent", None

        price_big = ""
        unit_box = ""
        ref_line = ""

        if after_rebate:
            if eff_total is not None:
                price_big = f"折合 ¥{eff_total:.2f}"
            elif cash is not None:
                price_big = f"折合 ¥{cash:.2f}"
            elif unit_text:
                price_big = unit_text
            elif tier_kind == "price_drop" and mem_current is not None:
                price_big = f"本次 ¥{mem_current:.2f}"
            elif tier_kind == "spec_warning":
                price_big = "规格待核对"
            else:
                return None
            if price_big and not price_big.startswith("本次"):
                unit_box = "" if price_big == unit_text else unit_text
                ref_line = _reference_line(
                    snapshot, kind=tier_kind, suffix=suffix, benchmark=benchmark
                )
        elif cash is not None:
            price_big = f"实付 ¥{cash:.2f}"
            if rebate is not None and rebate > 0:
                expected_eff = cash - rebate
                if expected_eff <= 0:
                    return None
                if eff_total is not None and abs(eff_total - expected_eff) > 0.006:
                    # Contradictory public fields: never invent or mislabel a price.
                    return None
                eff = eff_total if eff_total is not None else expected_eff
                ref_line = f"返 ¥{rebate:.2f} · 折合 ¥{eff:.2f}"
            else:
                if eff_total is not None and abs(eff_total - cash) > 0.006:
                    return None
                ref_line = _reference_line(
                    snapshot, kind=tier_kind, suffix=suffix, benchmark=benchmark
                )
            unit_box = unit_text
        elif eff_total is not None:
            price_big = f"折合 ¥{eff_total:.2f}"
            unit_box = unit_text
            ref_line = _reference_line(
                snapshot, kind=tier_kind, suffix=suffix, benchmark=benchmark
            )
        elif tier_kind == "price_drop" and mem_current is not None:
            price_big = f"本次 ¥{mem_current:.2f}"
            unit_box = ""
            ref_line = _reference_line(
                snapshot, kind=tier_kind, suffix=suffix, benchmark=benchmark
            )
        elif unit_text:
            price_big = unit_text
            unit_box = ""
            ref_line = _reference_line(
                snapshot, kind=tier_kind, suffix=suffix, benchmark=benchmark
            )
        elif tier_kind == "spec_warning":
            price_big = "规格待核对"
            unit_box = ""
            ref_line = _reference_line(
                snapshot, kind=tier_kind, suffix=suffix, benchmark=benchmark
            )
        else:
            return None

        badge = POSTER_KIND_META[tier_kind][0]
        spec_left, spec_right = _split_spec_text(snapshot)
        price_out = _plain_snapshot_text(price_big, limit=10_000)
        if not price_out or len(price_out) > POSTER_SPEC_FIELD_LIMIT:
            # Never truncate a monetary amount into a different number.
            return None
        unit_out = _plain_snapshot_text(unit_box, limit=10_000)
        if len(unit_out) > POSTER_SPEC_FIELD_LIMIT:
            # Unit is optional; hide an overlong unit instead of truncating it.
            unit_out = ""
        spec = {
            "tier_kind": tier_kind,
            "badge": badge,
            "platform": _plain_snapshot_text(_get(snapshot, "platform") or "", limit=80),
            "price_big": price_out,
            "unit_price": unit_out,
            "spec_left": spec_left[:POSTER_SPEC_FIELD_LIMIT],
            "spec_right": spec_right[:POSTER_SPEC_FIELD_LIMIT],
            "brand_title": _brand_title(snapshot),
            "ref_line": _plain_snapshot_text(ref_line, limit=POSTER_SPEC_FIELD_LIMIT),
        }
        return validate_wecom_poster_spec(spec)
    except Exception:
        logger.debug("海报规格构建失败（已降级原图）", exc_info=True)
        return None


_BARE_CURRENCY_RE = re.compile(r"^[¥￥]?\s*\d+(?:\.\d+)?$")
_CURRENCY_WITH_UNIT_RE = re.compile(r"^[¥￥]\s*\d+(?:\.\d+)?\s*[/／]\s*(.*)$")
_CURRENCY_UNIT_SCAN_RE = re.compile(r"[¥￥]\s*\d+(?:\.\d+)?\s*[/／]\s*([^\s·,，;；]+)")


def _price_big_display_safe(value: Any) -> bool:
    """Reject ambiguous bare currency or unknown-unit amounts."""
    if not isinstance(value, str):
        return False
    text = value.strip()
    if not text:
        return False
    if text == "规格待核对":
        return True
    if _BARE_CURRENCY_RE.fullmatch(text):
        return False
    for match in _CURRENCY_UNIT_SCAN_RE.finditer(text):
        if not _clean_unit_suffix(match.group(1)):
            return False
    return True


def _unit_price_display_safe(value: Any) -> str:
    """Return validated unit-price text, or empty when unit/amount is untrusted."""
    if not isinstance(value, str):
        return ""
    text = sanitize_poster_text(value)
    if not text:
        return ""
    match = re.fullmatch(r"[¥￥]\s*\d+(?:\.\d+)?\s*[/／]\s*(.+)", text)
    if not match:
        return ""
    unit = match.group(1).strip()
    if not _clean_unit_suffix(unit):
        return ""
    return text


def _reference_line_display_safe(value: Any) -> bool:
    if not isinstance(value, str):
        return True
    text = value.strip()
    if not text:
        return True
    for match in _CURRENCY_UNIT_SCAN_RE.finditer(text):
        if not _clean_unit_suffix(match.group(1)):
            return False
    return True


def validate_wecom_poster_spec(raw: Any) -> dict[str, str] | None:
    """Validate exactly 9 string fields (<=120 chars) and kind/badge pairing."""
    if not isinstance(raw, dict):
        return None
    if set(raw.keys()) != set(POSTER_SPEC_KEYS):
        return None
    out: dict[str, str] = {}
    for key in POSTER_SPEC_KEYS:
        value = raw.get(key)
        if not isinstance(value, str):
            return None
        if len(value) > POSTER_SPEC_FIELD_LIMIT:
            return None
        if any(ord(ch) < 32 or ord(ch) == 127 for ch in value):
            return None
        out[key] = value
    tier_kind = out["tier_kind"]
    if tier_kind not in POSTER_KIND_META:
        return None
    if out["badge"] not in POSTER_LEGACY_BADGES[tier_kind]:
        return None
    if not out["price_big"].strip():
        return None
    return out


# ---------------------------------------------------------------------------
# Source image decoding (header check + Pillow re-verification)
# ---------------------------------------------------------------------------
def detect_image_type(data: Any) -> str | None:
    if not isinstance(data, (bytes, bytearray, memoryview)):
        return None
    raw = bytes(data)
    if len(raw) >= 3 and raw[:3] == b"\xff\xd8\xff":
        return "image/jpeg"
    if len(raw) >= 8 and raw[:8] == b"\x89PNG\r\n\x1a\n":
        return "image/png"
    if len(raw) >= 12 and raw[:4] == b"RIFF" and raw[8:12] == b"WEBP":
        return "image/webp"
    return None


def read_image_dimensions(data: Any, mime: str) -> tuple[int, int] | None:
    if not isinstance(data, (bytes, bytearray, memoryview)):
        return None
    raw = bytes(data)
    try:
        if mime == "image/png":
            if len(raw) < 24 or raw[12:16] != b"IHDR":
                return None
            width = int.from_bytes(raw[16:20], "big")
            height = int.from_bytes(raw[20:24], "big")
            return (width, height) if width > 0 and height > 0 else None
        if mime == "image/jpeg":
            i = 2
            n = len(raw)
            steps = 0
            while i < n and steps < 512:
                steps += 1
                if raw[i] != 0xFF:
                    i += 1
                    continue
                while i < n and raw[i] == 0xFF:
                    i += 1
                if i >= n:
                    return None
                marker = raw[i]
                i += 1
                if marker in (0xD8, 0xD9) or 0xD0 <= marker <= 0xD7:
                    continue
                if marker == 0x01 or 0xD0 <= marker <= 0xD8:
                    continue
                if i + 2 > n:
                    return None
                seg_len = int.from_bytes(raw[i : i + 2], "big")
                if seg_len < 2 or i + seg_len > n:
                    return None
                if 0xC0 <= marker <= 0xCF and marker not in (0xC4, 0xC8, 0xCC):
                    if seg_len < 7:
                        return None
                    height = int.from_bytes(raw[i + 3 : i + 5], "big")
                    width = int.from_bytes(raw[i + 5 : i + 7], "big")
                    return (width, height) if width > 0 and height > 0 else None
                i += seg_len
            return None
        if mime == "image/webp":
            if len(raw) < 30:
                return None
            chunk = raw[12:16]
            if chunk == b"VP8X":
                width = 1 + int.from_bytes(raw[24:27], "little")
                height = 1 + int.from_bytes(raw[27:30], "little")
                return width, height
            if chunk == b"VP8 ":
                if raw[23:26] != b"\x9d\x01\x2a":
                    return None
                w = int.from_bytes(raw[26:28], "little") & 0x3FFF
                h = int.from_bytes(raw[28:30], "little") & 0x3FFF
                return (w, h) if w > 0 and h > 0 else None
            if chunk == b"VP8L":
                if raw[20] != 0x2F:
                    return None
                bits = int.from_bytes(raw[21:25], "little")
                w = (bits & 0x3FFF) + 1
                h = ((bits >> 14) & 0x3FFF) + 1
                return w, h
            return None
    except Exception:
        return None
    return None


def _dimension_gate(width: int, height: int, *, check_aspect: bool) -> bool:
    if width <= 0 or height <= 0:
        return False
    if min(width, height) < POSTER_MIN_SHORT_SIDE:
        return False
    if max(width, height) > POSTER_MAX_LONG_SIDE:
        return False
    if width * height > POSTER_MAX_PIXELS:
        return False
    if check_aspect:
        ratio = width / height
        if ratio < POSTER_MIN_ASPECT or ratio > POSTER_MAX_ASPECT:
            return False
    return True


def decode_poster_source(data: Any) -> "Image.Image | None":
    """Validate and decode source bytes to a fresh EXIF-corrected RGB image."""
    if Image is None:
        return None
    if not isinstance(data, (bytes, bytearray, memoryview)):
        return None
    raw = bytes(data)
    if len(raw) < POSTER_MIN_INPUT_BYTES or len(raw) > POSTER_MAX_INPUT_BYTES:
        return None
    mime = detect_image_type(raw)
    if mime is None:
        return None
    fmt = _IMAGE_FORMAT_BY_MIME.get(mime)
    if fmt is None:
        return None
    header_dims = read_image_dimensions(raw, mime)
    if header_dims is None:
        return None
    hw, hh = header_dims
    if not _dimension_gate(hw, hh, check_aspect=False):
        return None
    try:
        with Image.open(io.BytesIO(raw), formats=[fmt]) as im:
            if im.format != fmt:
                return None
            if bool(getattr(im, "is_animated", False)):
                return None
            if int(getattr(im, "n_frames", 1) or 1) != 1:
                return None
            if tuple(im.size) != (hw, hh):
                return None
            if not _dimension_gate(hw, hh, check_aspect=False):
                return None
            im.load()
            try:
                transposed = ImageOps.exif_transpose(im)
            except Exception:
                return None
            if transposed is None:
                return None
            tw, th = int(transposed.size[0]), int(transposed.size[1])
            if not _dimension_gate(tw, th, check_aspect=True):
                return None
            has_alpha = transposed.mode in ("RGBA", "LA", "PA") or (
                transposed.mode == "P" and "transparency" in getattr(transposed, "info", {})
            )
            if has_alpha:
                rgba = transposed.convert("RGBA")
                white = Image.new("RGBA", (tw, th), (255, 255, 255, 255))
                white.alpha_composite(rgba)
                rgb = white.convert("RGB")
            else:
                rgb = transposed.convert("RGB")
            clean = Image.new("RGB", (tw, th), (255, 255, 255))
            clean.paste(rgb, (0, 0))
            # Drop any lingering metadata by returning only pixel data.
            clean.info.clear()
            return clean
    except Exception:
        return None


# ---------------------------------------------------------------------------
# Fonts and text sanitisation (thread-safe, cached by path + size, max 64)
# ---------------------------------------------------------------------------
def _trusted_env_font_paths() -> list[str]:
    paths: list[str] = []
    for key in _FONT_CANDIDATE_ENV_KEYS:
        raw = os.environ.get(key, "")
        if not raw:
            continue
        for part in raw.split(os.pathsep):
            text = part.strip().strip('"')
            if text:
                paths.append(text)
    return paths


def resolve_cjk_font_paths() -> list[str]:
    seen: set[str] = set()
    out: list[str] = []
    for candidate in (*_trusted_env_font_paths(), *_FONT_CANDIDATES):
        if candidate in seen:
            continue
        seen.add(candidate)
        try:
            if Path(candidate).is_file():
                out.append(candidate)
        except OSError:
            continue
    return out


def _load_font(size: int) -> Any:
    if ImageFont is None or size <= 0:
        return None
    paths = resolve_cjk_font_paths()
    if not paths:
        return None
    for path in paths:
        key = (path, int(size))
        with _FONT_CACHE_LOCK:
            cached = _FONT_CACHE.get(key)
            if cached is not None:
                _FONT_CACHE.move_to_end(key)
                return cached
        try:
            font = ImageFont.truetype(path, size=int(size))
        except Exception:
            continue
        with _FONT_CACHE_LOCK:
            _FONT_CACHE[key] = font
            _FONT_CACHE.move_to_end(key)
            while len(_FONT_CACHE) > _FONT_CACHE_MAX:
                _FONT_CACHE.popitem(last=False)
        return font
    return None


def sanitize_poster_text(value: Any) -> str:
    text = str(value or "")
    replacements = {
        "→": "->",
        "➜": "->",
        "➔": "->",
        "⇒": "->",
        "←": "<-",
        "▸": "-",
        "▶": "-",
        "•": "·",
        "｜": "|",
        "＋": "+",
        "～": "~",
        "−": "-",
        "﹣": "-",
        "－": "-",
        "＜": "<",
        "＞": ">",
        "≦": "≤",
        "≧": "≥",
    }
    # Meaning-bearing arithmetic/range symbols must survive sanitisation and be
    # idempotent across repeated builder/renderer cleaning passes.
    _ALLOWED_SYMBOLS = frozenset("¥￥×<>+~≤≥=-")
    out: list[str] = []
    chars = list(text)

    def _needs_digit_separator(idx: int) -> bool:
        if not out or out[-1] == " " or not out[-1].isdigit():
            return False
        for c in chars[idx + 1:]:
            if c.isspace():
                continue
            return c.isdigit()
        return False

    def _drop(part_idx: int) -> None:
        if _needs_digit_separator(part_idx):
            out.append(" ")

    for idx, ch in enumerate(chars):
        if ch in replacements:
            out.append(replacements[ch])
            continue
        for part in ch:
            code = ord(part)
            if part in "\r\n\t":
                out.append(" ")
                continue
            cat = unicodedata.category(part)
            supported = part in _ALLOWED_SYMBOLS or cat[0] in {"L", "N", "P"}
            if code < 32 or code == 127:
                _drop(idx)
                continue
            if supported:
                out.append(part)
            elif cat == "Zs":
                out.append(" ")
            else:
                # Drop emoji / unsupported symbols / format chars.  Never let a
                # dropped symbol fuse neighbouring digits into a new number.
                _drop(idx)
                continue
    sanitized = re.sub(r"\s+", " ", "".join(out)).strip()
    return sanitized


def _measure_text(draw: Any, text: str, font: Any, stroke_width: int = 0) -> tuple[int, int, int, int]:
    if not text:
        return 0, 0, 0, 0
    bbox = draw.textbbox((0, 0), text, font=font, stroke_width=stroke_width)
    return (
        int(bbox[2] - bbox[0]),
        int(bbox[3] - bbox[1]),
        int(bbox[0]),
        int(bbox[1]),
    )


def _fit_text_pixels(draw: Any, text: str, font: Any, max_width: int, *, stroke_width: int = 0) -> str:
    if not text or max_width <= 0:
        return ""
    width, _h, _bx, _by = _measure_text(draw, text, font, stroke_width)
    if width <= max_width:
        return text
    ellipsis = "…"
    ell_w, _eh, _ebx, _eby = _measure_text(draw, ellipsis, font, stroke_width)
    if ell_w > max_width:
        return ""
    budget = max_width - ell_w
    out: list[str] = []
    for ch in text:
        candidate = "".join(out) + ch
        w, _h, _bx, _by = _measure_text(draw, candidate, font, stroke_width)
        if w > budget:
            break
        out.append(ch)
    result = ("".join(out).rstrip() + ellipsis).strip()
    return result or ellipsis


def _draw_text_top_left(
    draw: Any,
    x: int,
    y: int,
    text: str,
    font: Any,
    *,
    fill: str,
    stroke_width: int = 0,
    stroke_fill: str | None = None,
) -> tuple[int, int, int, int]:
    bbox = draw.textbbox((0, 0), text, font=font, stroke_width=stroke_width)
    bx, by = int(bbox[0]), int(bbox[1])
    draw.text(
        (int(x) - bx, int(y) - by),
        text,
        font=font,
        fill=fill,
        stroke_width=stroke_width,
        stroke_fill=stroke_fill if stroke_fill is not None else fill,
    )
    width = int(bbox[2] - bbox[0])
    height = int(bbox[3] - bbox[1])
    return (int(x), int(y), int(x) + width, int(y) + height)


def _draw_text_centered_in_box(
    draw: Any,
    box: tuple[int, int, int, int],
    text: str,
    font: Any,
    *,
    fill: str,
    stroke_width: int = 0,
    stroke_fill: str | None = None,
) -> tuple[int, int, int, int]:
    x0, y0, x1, y1 = box
    w, h, _bx, _by = _measure_text(draw, text, font, stroke_width)
    x = x0 + max(0, (x1 - x0 - w) // 2)
    y = y0 + max(0, (y1 - y0 - h) // 2)
    return _draw_text_top_left(
        draw, x, y, text, font, fill=fill, stroke_width=stroke_width, stroke_fill=stroke_fill
    )


# ---------------------------------------------------------------------------
# Poster rendering
# ---------------------------------------------------------------------------
def render_wecom_poster(
    spec: Any,
    image_bytes: Any,
    *,
    spec_validated: bool = False,
) -> bytes | None:
    """Render a 1068x455 V2 poster as metadata-free baseline JPEG (<=200 KiB)."""
    if Image is None or ImageDraw is None:
        return None
    if spec_validated:
        if not isinstance(spec, dict):
            return None
        clean_spec = spec
    else:
        # Structural validation stays strict (exact keys/types/lengths), while
        # display text is defensively sanitised before badge/price checks so a
        # legacy/raw spec carrying controls/emoji degrades by filtering, not by
        # losing the whole poster.
        if not isinstance(spec, dict) or set(spec.keys()) != set(POSTER_SPEC_KEYS):
            return None
        prepared: dict[str, str] = {}
        for key in POSTER_SPEC_KEYS:
            value = spec.get(key)
            if not isinstance(value, str) or len(value) > POSTER_SPEC_FIELD_LIMIT:
                return None
            prepared[key] = sanitize_poster_text(value)
        clean_spec = validate_wecom_poster_spec(prepared)
        if clean_spec is None:
            return None
    price_big = sanitize_poster_text(clean_spec.get("price_big"))
    if not _price_big_display_safe(price_big):
        # Legacy specs that lost their unit/currency meaning are not re-rendered.
        return None
    unit_price = _unit_price_display_safe(clean_spec.get("unit_price"))
    ref_line = sanitize_poster_text(clean_spec.get("ref_line"))
    if not _reference_line_display_safe(ref_line):
        ref_line = ""
    source = decode_poster_source(image_bytes)
    if source is None:
        return None
    try:
        tier_kind = clean_spec["tier_kind"]
        badge, accent = POSTER_KIND_META[tier_kind]
        text_badge = sanitize_poster_text(clean_spec["badge"]) or badge
        platform = sanitize_poster_text(clean_spec["platform"])
        spec_left = sanitize_poster_text(clean_spec["spec_left"])
        spec_right = sanitize_poster_text(clean_spec["spec_right"])
        brand_title = sanitize_poster_text(clean_spec["brand_title"])
        if not price_big:
            return None

        img = Image.new("RGB", (POSTER_WIDTH, POSTER_HEIGHT), POSTER_BG)
        draw = ImageDraw.Draw(img)
        # Top 6 px accent bar.
        draw.rectangle((0, 0, POSTER_WIDTH, POSTER_TOP_BAR_HEIGHT - 1), fill=accent)

        # Left image card (rounded decoration only; product image stays uncropped).
        lx, ly, lw, lh = POSTER_LEFT_BOX
        draw.rounded_rectangle(
            (lx + 2, ly + 3, lx + lw + 2, ly + lh + 3), radius=16, fill="#E7EDF6"
        )
        draw.rounded_rectangle(
            (lx, ly, lx + lw, ly + lh), radius=16, fill=POSTER_CARD_BG,
            outline=POSTER_CARD_BORDER, width=2,
        )
        pad = 8
        inner_w, inner_h = lw - 2 * pad, lh - 2 * pad
        iw, ih = source.size
        scale = min(inner_w / iw, inner_h / ih)
        tw = max(1, int(round(iw * scale)))
        th = max(1, int(round(ih * scale)))
        resized = source if (tw, th) == (iw, ih) else source.resize((tw, th), Image.Resampling.LANCZOS)
        px = lx + pad + (inner_w - tw) // 2
        py = ly + pad + (inner_h - th) // 2
        img.paste(resized, (px, py))

        # Right content card.
        rx, ry, rw, rh = POSTER_RIGHT_BOX
        draw.rounded_rectangle(
            (rx, ry, rx + rw, ry + rh), radius=16, fill=POSTER_CARD_BG,
            outline="#E5EAF2", width=1,
        )
        content_left = rx + POSTER_RIGHT_PADDING
        content_right = content_left + POSTER_CONTENT_WIDTH
        content_top = ry + POSTER_RIGHT_PADDING
        content_bottom = ry + rh - POSTER_RIGHT_PADDING
        if content_right - content_left != POSTER_CONTENT_WIDTH:
            return None
        bounds: list[tuple[int, int, int, int]] = []

        # Row 1: badge pill + optional platform capsule.
        badge_font = _load_font(22)
        if badge_font is None:
            return None
        bw, bh, _bbx, _bby = _measure_text(draw, text_badge, badge_font, 0)
        badge_h = max(30, bh + 12)
        badge_w = min(POSTER_CONTENT_WIDTH, bw + 28)
        badge_box = (content_left, content_top, content_left + badge_w, content_top + badge_h)
        draw.rounded_rectangle(badge_box, radius=badge_h // 2, fill=accent)
        tb = _draw_text_centered_in_box(
            draw, badge_box, text_badge, badge_font, fill="#FFFFFF"
        )
        bounds.append(tb)
        row1_bottom = content_top + badge_h
        if platform:
            platform_font = _load_font(19)
            if platform_font is not None:
                available = content_right - (badge_box[2] + 12)
                if available >= 40:
                    p_text = _fit_text_pixels(draw, platform, platform_font, available - 20)
                    if p_text:
                        pw, ph, _pbx, _pby = _measure_text(draw, p_text, platform_font, 0)
                        pill_h = max(28, ph + 12)
                        pill_x = badge_box[2] + 12
                        pill_box = (
                            pill_x, content_top + (badge_h - pill_h) // 2,
                            pill_x + pw + 20, content_top + (badge_h - pill_h) // 2 + pill_h,
                        )
                        if pill_box[2] <= content_right:
                            draw.rounded_rectangle(pill_box, radius=pill_h // 2, fill="#E2E8F0")
                            pb = _draw_text_centered_in_box(
                                draw, pill_box, p_text, platform_font, fill="#334155"
                            )
                            bounds.append(pb)
                            row1_bottom = max(row1_bottom, pill_box[3])

        # Row 2: main price (with optional red unit box).
        price_area_top = max(row1_bottom + 10, content_top + 44)
        price_area_bottom = content_top + 144  # 104..204 in standard offsets
        price_area_h = price_area_bottom - price_area_top
        if price_area_h < 40:
            price_area_top = row1_bottom + 6
            price_area_h = price_area_bottom - price_area_top
        if price_area_h < 30:
            return None
        main_sizes = (90, 78, 68, 58, 50, 44)
        unit_sizes = (32, 28, 25, 22, 19)
        chosen: dict[str, Any] | None = None
        if unit_price:
            for ms in main_sizes:
                mf = _load_font(ms)
                if mf is None:
                    return None
                mw, mh, _mbx, _mby = _measure_text(draw, price_big, mf, 2)
                if mw > POSTER_CONTENT_WIDTH or mh > price_area_h:
                    continue
                for us in unit_sizes:
                    uf = _load_font(us)
                    if uf is None:
                        return None
                    uw, uh, _ubx, _uby = _measure_text(draw, unit_price, uf, 1)
                    box_w = uw + 24
                    box_h = uh + 20
                    if mw + 20 + box_w <= POSTER_CONTENT_WIDTH and box_h <= price_area_h:
                        chosen = {
                            "main_font": mf, "main_w": mw, "main_h": mh,
                            "unit_font": uf, "unit_w": uw, "unit_h": uh,
                            "box_w": box_w, "box_h": box_h,
                        }
                        break
                if chosen:
                    break
        if chosen is None:
            for ms in main_sizes:
                mf = _load_font(ms)
                if mf is None:
                    return None
                mw, mh, _mbx, _mby = _measure_text(draw, price_big, mf, 2)
                if mw <= POSTER_CONTENT_WIDTH and mh <= price_area_h:
                    chosen = {"main_font": mf, "main_w": mw, "main_h": mh, "box_w": 0, "box_h": 0}
                    break
        if chosen is None:
            return None
        row_h = max(int(chosen["main_h"]), int(chosen.get("box_h") or 0))
        row_y = price_area_top + max(0, (price_area_h - row_h) // 2)
        main_box = _draw_text_top_left(
            draw, content_left, row_y + max(0, (row_h - int(chosen["main_h"])) // 2),
            price_big, chosen["main_font"], fill=POSTER_TEXT_DARK, stroke_width=2,
        )
        bounds.append(main_box)
        if chosen.get("box_w"):
            bx0 = content_left + int(chosen["main_w"]) + 20
            by0 = row_y + max(0, (row_h - int(chosen["box_h"])) // 2)
            unit_box = (bx0, by0, bx0 + int(chosen["box_w"]), by0 + int(chosen["box_h"]))
            draw.rounded_rectangle(
                unit_box, radius=10, fill="#FFF5F5", outline=POSTER_UNIT_RED, width=2
            )
            ub = _draw_text_centered_in_box(
                draw, unit_box, unit_price, chosen["unit_font"],
                fill=POSTER_UNIT_RED, stroke_width=1, stroke_fill=POSTER_UNIT_RED,
            )
            bounds.append(ub)

        # Row 3: 58 px spec bar (omitted entirely when both segments empty).
        if spec_left or spec_right:
            spec_top = content_top + 148  # 208
            spec_bottom = spec_top + 58  # 266
            draw.rounded_rectangle(
                (content_left, spec_top, content_right, spec_bottom),
                radius=10, fill=POSTER_SPEC_BG,
            )
            spec_font = _load_font(24)
            if spec_font is None:
                return None
            inner_left = content_left + 14
            inner_right = content_right - 14
            inner_w = inner_right - inner_left
            if spec_left and spec_right:
                max_left = (inner_w - 16) // 2
                max_right = inner_w - 16 - max_left
                left_text = _fit_text_pixels(draw, spec_left, spec_font, max_left)
                right_text = _fit_text_pixels(draw, spec_right, spec_font, max_right)
                lw, lh, _lbx, _lby = _measure_text(draw, left_text, spec_font, 0)
                rw, rh, _rbx, _rby = _measure_text(draw, right_text, spec_font, 0)
                ly = spec_top + (58 - lh) // 2
                ry = spec_top + (58 - rh) // 2
                if left_text:
                    bounds.append(_draw_text_top_left(
                        draw, inner_left, ly, left_text, spec_font, fill="#334155"
                    ))
                if right_text:
                    bounds.append(_draw_text_top_left(
                        draw, inner_right - rw, ry, right_text, spec_font, fill="#334155"
                    ))
            else:
                single = spec_left or spec_right
                text = _fit_text_pixels(draw, single, spec_font, inner_w)
                if text:
                    tw, th, _bx, _by = _measure_text(draw, text, spec_font, 0)
                    bounds.append(_draw_text_top_left(
                        draw, inner_left, spec_top + (58 - th) // 2, text, spec_font,
                        fill="#334155",
                    ))

        # Row 4: brand + product title (dark bold).
        brand_top = content_top + 220  # 280
        brand_bottom = content_top + 262  # 322
        if brand_title:
            brand_font = _load_font(30)
            if brand_font is None:
                return None
            shown_brand = _fit_text_pixels(draw, brand_title, brand_font, POSTER_CONTENT_WIDTH, stroke_width=1)
            if shown_brand:
                bw2, bh2, _bbx2, _bby2 = _measure_text(draw, shown_brand, brand_font, 1)
                if bh2 > brand_bottom - brand_top + 6:
                    return None
                bounds.append(_draw_text_top_left(
                    draw, content_left,
                    brand_top + max(0, (brand_bottom - brand_top - bh2) // 2),
                    shown_brand, brand_font, fill=POSTER_TEXT_DARK, stroke_width=1,
                ))

        # Row 5: muted public reference line.
        ref_top = content_top + 274  # 334
        ref_bottom = content_bottom  # 400
        if ref_line:
            ref_font = _load_font(22)
            if ref_font is None:
                return None
            shown_ref = _fit_text_pixels(draw, ref_line, ref_font, POSTER_CONTENT_WIDTH)
            if shown_ref:
                rw2, rh2, _rbx2, _rby2 = _measure_text(draw, shown_ref, ref_font, 0)
                bounds.append(_draw_text_top_left(
                    draw, content_left,
                    ref_top + max(0, min(12, (ref_bottom - ref_top - rh2) // 2)),
                    shown_ref, ref_font, fill=POSTER_TEXT_MUTED,
                ))

        # Verify every drawn text box remains inside the right content area.
        for x0, y0, x1, y1 in bounds:
            if x0 < content_left or x1 > content_right:
                return None
            if y0 < content_top or y1 > content_bottom:
                return None

        out = io.BytesIO()
        for quality in POSTER_JPEG_QUALITIES:
            out.seek(0)
            out.truncate(0)
            img.save(
                out,
                format="JPEG",
                quality=quality,
                optimize=True,
                progressive=False,
            )
            data = out.getvalue()
            if len(data) <= POSTER_MAX_OUTPUT_BYTES:
                return data
        return None
    except Exception:
        logger.debug("海报合成失败（已降级原图）", exc_info=True)
        return None
    finally:
        try:
            source.close()
        except Exception:
            pass


# Friendly aliases for callers/tests.
render_poster = render_wecom_poster
synthesize_wecom_poster = render_wecom_poster


# ---------------------------------------------------------------------------
# Pending bytes pool + hosted-URL LRU cache + runtime (breaker/stats/encoder)
# ---------------------------------------------------------------------------
class PendingCoverBytesStore:
    """Thread-safe bounded in-memory byte pool keyed by exact 5-tuple."""

    def __init__(
        self,
        *,
        max_bytes: int = 8 * 1024 * 1024,
        ttl_seconds: float = 60.0,
        clock: Callable[[], float] = time.monotonic,
        max_item_bytes: int = POSTER_MAX_INPUT_BYTES,
        min_item_bytes: int = POSTER_MIN_INPUT_BYTES,
    ) -> None:
        self.max_bytes = int(max_bytes)
        self.ttl_seconds = float(ttl_seconds)
        self._clock = clock
        self.max_item_bytes = int(max_item_bytes)
        self.min_item_bytes = int(min_item_bytes)
        self._lock = threading.Lock()
        self._items: "OrderedDict[tuple, tuple[bytes, float]]" = OrderedDict()
        self._total = 0

    @staticmethod
    def _valid_key(key: Any) -> bool:
        if not isinstance(key, tuple) or len(key) != 5:
            return False
        qid, version, event_id, card_id, picurl = key
        if type(qid) is not int or type(version) is not int or type(event_id) is not int:
            return False
        if not isinstance(card_id, str) or not card_id:
            return False
        if not isinstance(picurl, str) or not picurl:
            return False
        return True

    def _purge_locked(self, now: float) -> None:
        while self._items:
            key, (data, expires_at) = next(iter(self._items.items()))
            if expires_at <= now:
                self._items.pop(key, None)
                self._total -= len(data)
            else:
                break

    def put(self, key: Any, data: Any) -> bool:
        if not self._valid_key(key):
            return False
        if not isinstance(data, (bytes, bytearray, memoryview)):
            return False
        raw = bytes(data)
        if len(raw) < self.min_item_bytes or len(raw) > self.max_item_bytes:
            return False
        if len(raw) > self.max_bytes:
            return False
        now = float(self._clock())
        with self._lock:
            self._purge_locked(now)
            old = self._items.pop(key, None)
            if old is not None:
                self._total -= len(old[0])
            while self._items and self._total + len(raw) > self.max_bytes:
                _old_key, (old_data, _exp) = self._items.popitem(last=False)
                self._total -= len(old_data)
            if self._total + len(raw) > self.max_bytes:
                return False
            self._items[key] = (raw, now + self.ttl_seconds)
            self._total += len(raw)
            return True

    def take(self, key: Any) -> bytes | None:
        if not self._valid_key(key):
            return None
        now = float(self._clock())
        with self._lock:
            self._purge_locked(now)
            item = self._items.pop(key, None)
            if item is None:
                return None
            data, expires_at = item
            self._total -= len(data)
            if expires_at <= now:
                return None
            return data

    def discard(self, key: Any) -> bool:
        return self.take(key) is not None

    def clear(self) -> None:
        with self._lock:
            self._items.clear()
            self._total = 0

    @property
    def total_bytes(self) -> int:
        now = float(self._clock())
        with self._lock:
            self._purge_locked(now)
            return int(self._total)

    @property
    def total_size(self) -> int:
        return self.total_bytes

    def size(self) -> int:
        return self.total_bytes

    def __len__(self) -> int:
        now = float(self._clock())
        with self._lock:
            self._purge_locked(now)
            return len(self._items)


class WeComCoverUrlCache:
    """Thread-safe LRU (max 256) mapping a content/spec key to a hosted URL."""

    def __init__(
        self,
        *,
        max_entries: int = 256,
        validator: Callable[[Any], str | None] | None = None,
    ) -> None:
        self.max_entries = max(1, int(max_entries))
        self._validator = validator
        self._lock = threading.Lock()
        self._items: "OrderedDict[Any, str]" = OrderedDict()
        # Shared single-flight registry (event-loop futures) keyed by cache key.
        self.inflight: dict[str, tuple[Any, Any]] = {}

    def _validate(self, url: Any) -> str | None:
        validator = self._validator
        if validator is None:
            try:
                from app.wecom import validate_hosted_wecom_cover_url
            except Exception:
                return None
            validator = validate_hosted_wecom_cover_url
        try:
            validated = validator(url)
        except Exception:
            return None
        return validated if isinstance(validated, str) and validated else None

    def get(self, key: Any) -> str | None:
        with self._lock:
            cached = self._items.get(key)
            if cached is None:
                return None
            self._items.move_to_end(key)
        validated = self._validate(cached)
        if not validated:
            with self._lock:
                if self._items.get(key) == cached:
                    self._items.pop(key, None)
            return None
        return validated

    def put(self, key: Any, url: str) -> bool:
        validated = self._validate(url)
        if not validated:
            return False
        with self._lock:
            if key in self._items:
                del self._items[key]
            while len(self._items) >= self.max_entries:
                self._items.popitem(last=False)
            self._items[key] = validated
        return True

    set = put

    def discard(self, key: Any) -> None:
        with self._lock:
            self._items.pop(key, None)

    def clear(self) -> None:
        with self._lock:
            self._items.clear()

    def __len__(self) -> int:
        with self._lock:
            return len(self._items)


def poster_cache_key(
    *,
    binding: str,
    provider: str,
    image_bytes: bytes,
    spec: dict[str, Any],
    template: str = POSTER_TEMPLATE_VERSION,
    width: int = POSTER_WIDTH,
    height: int = POSTER_HEIGHT,
    encoding: tuple[Any, ...] | list[Any] = POSTER_ENCODING_SIGNATURE,
) -> str | None:
    clean_spec = validate_wecom_poster_spec(spec)
    if clean_spec is None:
        return None
    if not isinstance(image_bytes, (bytes, bytearray, memoryview)):
        return None
    raw = bytes(image_bytes)
    if len(raw) < POSTER_MIN_INPUT_BYTES or len(raw) > POSTER_MAX_INPUT_BYTES:
        return None
    payload = {
        "binding": str(binding or ""),
        "provider": str(provider or ""),
        "image_sha256": hashlib.sha256(raw).hexdigest(),
        "spec": {key: clean_spec[key] for key in POSTER_SPEC_KEYS},
        "template": str(template),
        "render_revision": POSTER_RENDER_REVISION,
        "canvas": [int(width), int(height)],
        "encoding": list(encoding),
    }
    canonical = json.dumps(
        payload, ensure_ascii=False, sort_keys=True, separators=(",", ":")
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


class WeComCoverRuntime:
    """Shared breaker, metrics, encoder executor and in-memory stores."""

    def __init__(
        self,
        *,
        store: PendingCoverBytesStore | None = None,
        cache: WeComCoverUrlCache | None = None,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self.clock = clock
        self.pending_store = (
            store if store is not None else PendingCoverBytesStore(clock=clock)
        )
        self.cache = cache if cache is not None else WeComCoverUrlCache()
        self._lock = threading.Lock()
        self._breaker_until = 0.0
        self._failures = 0
        self.cache_hits = 0
        self.upload_successes = 0
        self.upload_failures = 0
        self.degraded: dict[str, int] = {key: 0 for key in COVER_DEGRADE_REASONS}
        self._encode_lock = threading.Lock()
        self._executor: ThreadPoolExecutor | None = None
        self._executor_lock = threading.Lock()
        self._closed = False

    # breaker / stats -----------------------------------------------------
    def breaker_remaining_seconds(self) -> int:
        remaining = float(self._breaker_until) - float(self.clock())
        if remaining <= 0:
            return 0
        return int(math.ceil(remaining))

    def circuit_open(self) -> bool:
        return self.breaker_remaining_seconds() > 0

    def record_cache_hit(self) -> None:
        with self._lock:
            self.cache_hits += 1

    def record_upload_success(self) -> None:
        with self._lock:
            self.upload_successes += 1
            self.upload_failures = 0
            self._failures = 0
            self._breaker_until = 0.0

    def record_upload_failure(self, *, rate_limited: bool = False) -> None:
        with self._lock:
            self.upload_failures += 1
            self._failures += 1
            if rate_limited or self._failures >= 3:
                self._breaker_until = float(self.clock()) + 300.0

    def record_degrade(self, reason: str) -> None:
        key = str(reason or "other")
        if key not in self.degraded:
            key = "other"
        with self._lock:
            self.degraded[key] = int(self.degraded.get(key, 0)) + 1

    def counters(self) -> dict[str, Any]:
        with self._lock:
            return {
                "cache_hits": int(self.cache_hits),
                "upload_successes": int(self.upload_successes),
                "upload_failures": int(self.upload_failures),
                "consecutive_failures": int(self._failures),
                "circuit_open": self.breaker_remaining_seconds() > 0,
                "circuit_remaining_seconds": self.breaker_remaining_seconds(),
                "degraded": dict(self.degraded),
            }

    # single-thread bounded encoder --------------------------------------
    def _get_executor(self) -> ThreadPoolExecutor | None:
        with self._executor_lock:
            if self._closed:
                return None
            if self._executor is None:
                self._executor = ThreadPoolExecutor(
                    max_workers=1, thread_name_prefix="wecom-poster"
                )
            return self._executor

    async def encode(
        self, spec: dict[str, Any], image_bytes: bytes, *, timeout: float
    ) -> tuple[str, bytes | None]:
        """Non-blocking slot acquire + dedicated thread encoding with hard timeout."""
        if timeout <= 0:
            return "timeout", None
        if not self._encode_lock.acquire(blocking=False):
            return "busy", None
        executor = self._get_executor()
        if executor is None:
            self._encode_lock.release()
            return "failed", None
        try:
            fut = executor.submit(render_wecom_poster, spec, image_bytes)
        except Exception:
            self._encode_lock.release()
            return "failed", None

        def _release(_f: Any) -> None:
            try:
                self._encode_lock.release()
            except RuntimeError:
                pass

        fut.add_done_callback(_release)
        wrapped = asyncio.wrap_future(fut)
        try:
            data = await asyncio.wait_for(wrapped, timeout=timeout)
        except asyncio.TimeoutError:
            return "timeout", None
        except asyncio.CancelledError:
            raise
        except Exception:
            return "failed", None
        if not isinstance(data, (bytes, bytearray)) or not data:
            return "invalid", None
        return "ok", bytes(data)

    def shutdown(self) -> None:
        with self._executor_lock:
            self._closed = True
            executor = self._executor
            self._executor = None
        if executor is not None:
            try:
                executor.shutdown(wait=False, cancel_futures=True)
            except Exception:
                pass
