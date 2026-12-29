"""Controlled built-in categories + v1.1.12 custom-category unit definitions.

Kept dependency-free so config, prefilter, calculator, benchmark and reports can all
import the same constants without circular imports.
"""
from __future__ import annotations

from typing import Any

# Keep exactly the historical 38 built-in categories (order is stable for prompts/tests).
CONTROLLED_CATEGORIES: tuple[str, ...] = (
    "面点-虾仁牛肉水饺馄饨",
    "面点-常规猪肉水饺馄饨",
    "面点-广式茶点包点",
    "面点-常规包子馒头花卷",
    "面点-手抓饼葱油饼烧麦",
    "面点-汤圆年糕",
    "烘焙-短保吐司面包",
    "米-五常稻花香",
    "米-常规东北米",
    "米-南方丝苗油粘米",
    "面粉-家用面粉",
    "油-压榨花生油",
    "油-玉米葵花籽油",
    "油-大豆菜籽油",
    "油-特级初榨橄榄油",
    "调味-零添加特级酱油",
    "调味-常规生抽老抽",
    "调味-陈醋香醋",
    "调味-蚝油",
    "纸品-抽纸常规3层",
    "纸品-抽纸加厚4层乳霜",
    "纸品-卷纸",
    "纸品-湿厕纸",
    "纸品-棉柔巾洗脸巾",
    "纸品-厨房用纸",
    "进口-洗衣液",
    "进口-洗衣凝珠",
    "进口-牙膏",
    "冻肉-鸡翅中鸡爪",
    "冻肉-鸡腿鸡胸翅根",
    "半成品-炸鸡翅鸡块鸡米花",
    "半成品-烤肠培根肉制品",
    "冻肉-牛肉卷肥牛牛腩",
    "冻肉-牛腱子",
    "冻肉-羊肉卷羊排",
    "乳品-常规纯牛奶",
    "乳品-高端纯奶低温奶",
    "乳品-酸奶",
)
BUILTIN_CATEGORY_SET = frozenset(CONTROLLED_CATEGORIES)

CUSTOM_UNIT_MODES: tuple[str, ...] = (
    "jin",
    "liter",
    "half_liter",
    "per_100g_ml",
    "per_100_draws",
    "per_piece",
    "jin_or_liter",
)

CUSTOM_UNIT_MODE_INFO: dict[str, dict[str, Any]] = {
    "jin": {
        "units": ("g", "kg", "斤"),
        "labels": ("元/斤",),
        "label": "元/斤",
        "suffix": "斤",
        "default_range": (0.3, 500.0),
    },
    "liter": {
        "units": ("ml", "L"),
        "labels": ("元/L",),
        "label": "元/L",
        "suffix": "L",
        "default_range": (0.5, 500.0),
    },
    "half_liter": {
        "units": ("ml", "L"),
        "labels": ("元/500ml",),
        "label": "元/500ml",
        "suffix": "500ml",
        "default_range": (0.2, 500.0),
    },
    "per_100g_ml": {
        "units": ("g", "kg", "斤", "ml", "L"),
        "labels": ("元/100g", "元/100ml"),
        "label": "元/100g",
        "suffix": "100g",
        "default_range": (0.2, 600.0),
    },
    "per_100_draws": {
        "units": ("抽",),
        "labels": ("元/100抽",),
        "label": "元/100抽",
        "suffix": "100抽",
        "default_range": (0.05, 120.0),
    },
    "per_piece": {
        "units": ("件", "个", "片", "只", "支", "枚", "把", "条", "根", "颗", "卷"),
        "labels": ("元/件",),
        "label": "元/件",
        "suffix": "件",
        "default_range": (0.05, 500.0),
    },
    "jin_or_liter": {
        "units": ("g", "kg", "斤", "ml", "L"),
        "labels": ("元/斤", "元/L"),
        "label": "元/斤",
        "suffix": "斤",
        "default_range": (0.5, 500.0),
    },
}

# Legacy normalization only (never globally changed for built-in categories).
LEGACY_UNIT_ALIASES: dict[str, str] = {
    "g": "g",
    "克": "g",
    "kg": "kg",
    "千克": "kg",
    "公斤": "kg",
    "ml": "ml",
    "毫升": "ml",
    "l": "L",
    "升": "L",
    "斤": "斤",
    "抽": "抽",
    "颗": "颗",
    "粒": "颗",
    "卷": "卷",
}
LEGACY_UNIT_DISPLAY: dict[str, str] = {
    "g": "g",
    "kg": "kg",
    "ml": "ml",
    "L": "L",
    "斤": "斤",
    "抽": "抽",
    "颗": "颗",
    "卷": "卷",
    "件": "件",
}

# Only used for registered custom categories with unit_mode == "per_piece".
_PIECE_UNIT_ALIASES = {
    "件": "件",
    "个": "件",
    "片": "件",
    "只": "件",
    "支": "件",
    "枚": "件",
    "把": "件",
    "条": "件",
    "根": "件",
    "颗": "件",
    "卷": "件",
}


def legacy_unit_key(raw: Any) -> str | None:
    if raw is None:
        return None
    text = str(raw).strip()
    if not text:
        return None
    return LEGACY_UNIT_ALIASES.get(text) or LEGACY_UNIT_ALIASES.get(text.casefold())


def normalize_custom_unit(raw: Any, unit_mode: Any) -> str | None:
    """Normalize one input unit for a custom category; built-in semantics untouched."""
    mode = str(unit_mode or "").strip()
    info = CUSTOM_UNIT_MODE_INFO.get(mode)
    if info is None or raw is None:
        return None
    text = str(raw).strip()
    if not text:
        return None
    if mode == "per_piece":
        return _PIECE_UNIT_ALIASES.get(text) or _PIECE_UNIT_ALIASES.get(text.casefold())
    canonical = legacy_unit_key(text)
    if canonical in info["units"]:
        return canonical
    return None


def valid_custom_categories(custom_categories: Any) -> dict[str, dict[str, Any]]:
    """Return only structurally usable custom category entries (already sanitized or test stubs)."""
    if not isinstance(custom_categories, dict):
        return {}
    out: dict[str, dict[str, Any]] = {}
    for raw_name, raw_cfg in custom_categories.items():
        if not isinstance(raw_name, str) or not isinstance(raw_cfg, dict):
            continue
        name = raw_name.strip()
        if not name or name in BUILTIN_CATEGORY_SET:
            continue
        if str(raw_cfg.get("unit_mode") or "").strip() not in CUSTOM_UNIT_MODE_INFO:
            continue
        out[name] = raw_cfg
    return out


def valid_category_set(custom_categories: Any = None) -> set[str]:
    return set(BUILTIN_CATEGORY_SET) | set(valid_custom_categories(custom_categories).keys())


def normalize_disabled_categories(
    disabled_categories: Any, custom_categories: Any = None
) -> tuple[str, ...]:
    """Normalize legal disabled category names to a stable sorted tuple.

    None/empty/non-iterable values are empty; a single string is one item and is
    never split into characters. Unknown/non-string entries are excluded from the
    prompt hash/suffix without suppressing existing config warnings.
    """
    if disabled_categories is None:
        return ()
    if isinstance(disabled_categories, str):
        raw_items: list[Any] = [disabled_categories]
    else:
        try:
            raw_items = list(disabled_categories)
        except TypeError:
            return ()
    valid = valid_category_set(custom_categories)
    names = {
        name
        for item in raw_items
        if isinstance(item, str)
        for name in (item.strip(),)
        if name and name in valid
    }
    return tuple(sorted(names))


def is_builtin_category(category: Any) -> bool:
    return str(category or "").strip() in BUILTIN_CATEGORY_SET


def is_valid_custom_category(category: Any, custom_categories: Any = None) -> bool:
    cat = str(category or "").strip()
    return bool(cat and cat in valid_custom_categories(custom_categories))


def category_kind(category: Any, custom_categories: Any = None) -> str:
    cat = str(category or "").strip()
    if cat in BUILTIN_CATEGORY_SET:
        return "builtin"
    if cat and cat in valid_custom_categories(custom_categories):
        return "custom"
    return "unknown"


def custom_category_config(category: Any, custom_categories: Any = None) -> dict[str, Any] | None:
    cat = str(category or "").strip()
    return valid_custom_categories(custom_categories).get(cat)
