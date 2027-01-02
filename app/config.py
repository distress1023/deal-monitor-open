"""Configuration loading for deal-monitor.

Reads environment variables (optionally seeded from a local .env file) and the
YAML rules file. Keeps everything stdlib + PyYAML so the runtime stays tiny.
"""
from __future__ import annotations

import logging
import math
import os
import re
import unicodedata
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

import yaml

from app.categories import (
    BUILTIN_CATEGORY_SET,
    CONTROLLED_CATEGORIES,
    CUSTOM_UNIT_MODE_INFO,
    CUSTOM_UNIT_MODES,
    valid_custom_categories,
)

logger = logging.getLogger("deal_monitor.config")

BASE_DIR = Path(__file__).resolve().parent.parent
DEFAULT_RULES_EXAMPLE = BASE_DIR / "config" / "rules.example.yaml"
PLACEHOLDER_WEBHOOK_TOKEN = "replace-with-random-secret"

DEFAULT_WECOM_PROXY_URL = "https://qyapi.weixin.qq.com"
WECOM_MAX_USERS = 1000
WECOM_MAX_PARTIES = 100
WECOM_USER_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9._@-]{0,63}")
WECOM_PARTY_RE = re.compile(r"[1-9][0-9]*", re.ASCII)
_WECOM_PLACEHOLDER_MARKERS = (
    "replace", "placeholder", "changeme", "change-me", "change_me",
    "your-", "your_", "yourcorp", "example", "dummy", "xxx", "todo",
    "<", ">",
)


def _looks_like_wecom_placeholder(text: str) -> bool:
    low = str(text or "").strip().lower()
    if not low:
        return True
    return any(marker in low for marker in _WECOM_PLACEHOLDER_MARKERS)


def parse_wecom_corp_id(value: Any) -> tuple[str, str | None]:
    """Validate WECOM_CORP_ID (required, non-placeholder, no whitespace)."""
    if value is None:
        return "", None
    if not isinstance(value, str):
        return "", "corp_invalid"
    if value == "":
        return "", None
    if value.strip() != value or not re.fullmatch(r"[A-Za-z0-9_-]{1,128}", value):
        return "", "corp_invalid"
    if _looks_like_wecom_placeholder(value):
        return "", "corp_invalid"
    return value, None


def parse_wecom_agent_id(value: Any) -> tuple[int | None, str | None]:
    """Validate WECOM_AGENT_ID: positive int; rejects bool/zero/negative/illegal."""
    if value is None or value == "":
        return None, None
    if isinstance(value, bool):
        return None, "agent_invalid"
    if isinstance(value, int):
        number = value
    elif isinstance(value, str):
        if not re.fullmatch(r"[0-9]+", value):
            return None, "agent_invalid"
        try:
            number = int(value)
        except (TypeError, ValueError):
            return None, "agent_invalid"
    else:
        return None, "agent_invalid"
    if number <= 0 or number > 2147483647:
        return None, "agent_invalid"
    return number, None


def parse_wecom_secret(value: Any) -> tuple[str, str | None]:
    """Validate WECOM_SECRET without ever logging or displaying its value."""
    if value is None:
        return "", None
    if not isinstance(value, str):
        return "", "secret_invalid"
    if value == "":
        return "", None
    if (
        value.strip() != value
        or len(value) > 512
        or any(ch.isspace() or ord(ch) < 32 or ord(ch) == 127 for ch in value)
        or _looks_like_wecom_placeholder(value)
    ):
        return "", "secret_invalid"
    return value, None


def parse_wecom_to_users(value: Any) -> tuple[tuple[str, ...], str | None]:
    """Parse WECOM_TO_USERS: comma-separated strict UserIDs, case-insensitive dedupe."""
    if value is None:
        return (), None
    if isinstance(value, str):
        if value == "":
            return (), None
        raw_items: list[Any] = value.split(",")
    elif isinstance(value, (list, tuple)):
        raw_items = list(value)
    else:
        return (), "to_users_invalid"
    out: list[str] = []
    seen: set[str] = set()
    for raw in raw_items:
        if not isinstance(raw, str) or not raw or raw.strip() != raw:
            return (), "to_users_invalid"
        if raw.casefold() == "@all" or not WECOM_USER_RE.fullmatch(raw):
            return (), "to_users_invalid"
        key = raw.casefold()
        if key in seen:
            continue
        seen.add(key)
        out.append(raw)
        if len(out) > WECOM_MAX_USERS:
            return (), "to_users_too_many"
    return tuple(out), None


def parse_wecom_to_parties(value: Any) -> tuple[tuple[str, ...], str | None]:
    """Parse WECOM_TO_PARTIES: comma-separated strict ASCII positive department IDs."""
    if value is None:
        return (), None
    if isinstance(value, str):
        if value == "":
            return (), None
        raw_items: list[Any] = value.split(",")
    elif isinstance(value, (list, tuple)):
        raw_items = list(value)
    else:
        return (), "to_parties_invalid"
    out: list[str] = []
    seen: set[str] = set()
    for raw in raw_items:
        if not isinstance(raw, str) or not raw or raw.strip() != raw:
            return (), "to_parties_invalid"
        if not WECOM_PARTY_RE.fullmatch(raw):
            return (), "to_parties_invalid"
        try:
            number = int(raw)
        except (TypeError, ValueError, OverflowError):
            return (), "to_parties_invalid"
        if number > 2147483647:
            return (), "to_parties_invalid"
        if raw in seen:
            continue
        seen.add(raw)
        out.append(raw)
        if len(out) > WECOM_MAX_PARTIES:
            return (), "to_parties_too_many"
    return tuple(out), None


def parse_wecom_proxy_url(value: Any) -> tuple[str, bool, bool, str | None]:
    """Validate WECOM_PROXY_URL; return (normalized, valid, custom, error_code)."""
    if value is None:
        return DEFAULT_WECOM_PROXY_URL, True, False, None
    if not isinstance(value, str):
        return "", False, False, "proxy_invalid"
    if value == "":
        return DEFAULT_WECOM_PROXY_URL, True, False, None
    if any(ch.isspace() or ord(ch) < 32 or ord(ch) == 127 for ch in value):
        return "", False, False, "proxy_invalid"
    if "?" in value or "#" in value or "\\" in value:
        return "", False, False, "proxy_invalid"
    try:
        parts = urlsplit(value)
    except ValueError:
        return "", False, False, "proxy_invalid"
    if parts.scheme.lower() != "https" or not parts.netloc:
        return "", False, False, "proxy_invalid"
    if parts.username is not None or parts.password is not None or "@" in parts.netloc:
        return "", False, False, "proxy_invalid"
    if parts.query or parts.fragment:
        return "", False, False, "proxy_invalid"
    try:
        port = parts.port
    except ValueError:
        return "", False, False, "proxy_invalid"
    if port is not None and not (1 <= port <= 65535):
        return "", False, False, "proxy_invalid"
    host = parts.hostname
    if not host or any(ch.isspace() for ch in host):
        return "", False, False, "proxy_invalid"
    if not (re.fullmatch(r"[A-Za-z0-9._-]+", host) or (":" in host and re.fullmatch(r"[0-9A-Fa-f:.]+", host))):
        return "", False, False, "proxy_invalid"
    path = parts.path or ""
    if path and not path.startswith("/"):
        return "", False, False, "proxy_invalid"
    if "//" in path:
        return "", False, False, "proxy_invalid"
    path = path.rstrip("/")
    normalized = f"https://{parts.netloc}{path}"
    return normalized, True, normalized != DEFAULT_WECOM_PROXY_URL, None


def _load_dotenv_file(path: Path) -> None:
    """Minimal .env loader (KEY=VALUE). Existing environment variables win."""
    if not path.is_file():
        return
    try:
        lines = path.read_text(encoding="utf-8").splitlines()
    except OSError:
        return
    for raw in lines:
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        if line.startswith("export "):
            line = line[len("export ") :].lstrip()
        key, _, value = line.partition("=")
        key = key.strip()
        if not key or key in os.environ:
            continue
        value = value.strip()
        if len(value) >= 2 and value[0] == value[-1] and value[0] in ("'", '"'):
            value = value[1:-1]
        os.environ[key] = value


def _env_bool(name: str, default: bool) -> bool:
    value = os.environ.get(name)
    if value is None or value.strip() == "":
        return default
    return value.strip().lower() in {"1", "true", "yes", "on", "y"}


def _env_bool_or_none(name: str) -> bool | None:
    """Optional boolean env override: unset/empty -> None (defer to rules.yaml)."""
    value = os.environ.get(name)
    if value is None or value.strip() == "":
        return None
    low = value.strip().lower()
    if low in {"1", "true", "yes", "on", "y"}:
        return True
    if low in {"0", "false", "no", "off", "n"}:
        return False
    logger.warning("%s 不是合法布尔值（true/false），已忽略并沿用 rules.yaml", name)
    return None


def _env_int(name: str, default: int) -> int:
    value = os.environ.get(name)
    if value is None or value.strip() == "":
        return default
    try:
        return int(value.strip())
    except (TypeError, ValueError):
        return default


def _env_int_or_none(name: str) -> int | None:
    value = os.environ.get(name)
    if value is None or value.strip() == "":
        return None
    try:
        return int(value.strip())
    except (TypeError, ValueError):
        logger.warning("%s 不是合法整数，已忽略", name)
        return None


def parse_broadcast_chat_ids(value: Any) -> tuple[int, ...]:
    """Parse TG_BROADCAST_CHAT_IDS (comma-separated numeric chat IDs).

    Negative IDs are supported (e.g. ``-1001234567890``). Invalid items are
    ignored with a warning log; duplicates are removed preserving order.
    """
    if value is None:
        return ()
    if isinstance(value, str):
        raw_items: list[Any] = value.split(",")
    elif isinstance(value, (list, tuple, set)):
        raw_items = list(value)
    else:
        raw_items = [value]
    out: list[int] = []
    seen: set[int] = set()
    for raw in raw_items:
        if isinstance(raw, bool):
            logger.warning("TG_BROADCAST_CHAT_IDS 忽略无效项：%r", raw)
            continue
        text = str(raw).strip()
        if not text:
            continue
        try:
            number = int(text)
        except (TypeError, ValueError):
            logger.warning("TG_BROADCAST_CHAT_IDS 忽略无效项：%r", text)
            continue
        if number == 0:
            logger.warning("TG_BROADCAST_CHAT_IDS 忽略无效项：%r", text)
            continue
        if number not in seen:
            seen.add(number)
            out.append(number)
    return tuple(out)


def _resolve_path(env_name: str, default: Path) -> str:
    value = (os.environ.get(env_name) or "").strip()
    return value or str(default)


def _resolve_rules_path() -> str:
    explicit = (os.environ.get("RULES_PATH") or "").strip()
    if explicit:
        return explicit
    runtime = BASE_DIR / "config" / "rules.yaml"
    if runtime.is_file():
        return str(runtime)
    return str(BASE_DIR / "config" / "rules.example.yaml")


@dataclass
class Settings:
    """Runtime settings. Defaults are safe for Phase 2 dry-run."""

    tz: str = "Asia/Shanghai"
    dry_run: bool = True
    webhook_token: str = ""
    tg_bot_token: str = ""
    tg_allowed_chat_id: int | None = None
    tg_proxy: str = ""
    tg_broadcast_chat_ids: tuple[int, ...] = ()
    broadcast_prefer_product_photo: bool = False
    watch_broadcast_enabled: bool = False
    dairy_import_only: bool | None = None
    # v1.1.9 WeCom app notification (all five env vars blank by default; core only)
    wecom_corp_id: Any = ""
    wecom_agent_id: Any = None
    wecom_secret: str = field(default="", repr=False)
    wecom_to_users: Any = ()
    wecom_to_parties: Any = ()
    wecom_proxy_url: Any = ""
    xb_host: str = "new.xianbao.fun"
    xb_interval: int = 5
    xb_clients: str = ""
    deepseek_api_key: str = ""
    deepseek_base_url: str = "https://api.deepseek.com"
    deepseek_model: str = "deepseek-flash"
    daily_llm_cap: int = 10
    enable_photo_cards: bool = False
    card_action_layout: str = "compact_3row"
    enable_monthly_report: bool = False
    enable_admin_daily_report: bool = False
    user_region_province: str = ""
    user_region_city: str = ""
    region_hard_filter: bool = False
    db_path: str = field(default_factory=lambda: _resolve_path("DB_PATH", BASE_DIR / "data" / "deal_monitor.db"))
    log_dir: str = field(default_factory=lambda: _resolve_path("LOG_DIR", BASE_DIR / "logs"))
    rules_path: str = field(default_factory=_resolve_rules_path)
    dedup_window_minutes: int = field(default_factory=lambda: max(1, _env_int("DEDUP_WINDOW_MINUTES", 20)))
    event_retention_days: int = field(default_factory=lambda: max(1, _env_int("EVENT_RETENTION_DAYS", 14)))
    dedup_retention_days: int = field(default_factory=lambda: max(1, _env_int("DEDUP_RETENTION_DAYS", 7)))
    watch_poll_interval_seconds: int = field(
        default_factory=lambda: max(60, _env_int("WATCH_POLL_INTERVAL_SECONDS", 300))
    )

    def __post_init__(self) -> None:
        value = self.tg_broadcast_chat_ids
        if not isinstance(value, tuple) or any(
            (not isinstance(x, int)) or isinstance(x, bool) or x == 0 for x in value
        ):
            self.tg_broadcast_chat_ids = parse_broadcast_chat_ids(value)
        raw_corp = self.wecom_corp_id
        raw_agent = self.wecom_agent_id
        raw_secret = self.wecom_secret
        raw_users = self.wecom_to_users
        raw_parties = self.wecom_to_parties
        raw_proxy = self.wecom_proxy_url
        errors: list[str] = []
        corp, err = parse_wecom_corp_id(raw_corp)
        if err:
            errors.append(err)
        agent, err = parse_wecom_agent_id(raw_agent)
        if err:
            errors.append(err)
        secret, err = parse_wecom_secret(raw_secret)
        if err:
            errors.append(err)
        users, err = parse_wecom_to_users(raw_users)
        if err:
            errors.append(err)
        parties, err = parse_wecom_to_parties(raw_parties)
        if err:
            errors.append(err)
        proxy, proxy_valid, proxy_custom, err = parse_wecom_proxy_url(raw_proxy)
        if err:
            errors.append(err)
        if not proxy_valid:
            proxy = ""
        if err:
            proxy_custom = False
        self.wecom_corp_id = corp
        self.wecom_agent_id = agent
        self.wecom_secret = secret
        self.wecom_to_users = users
        self.wecom_to_parties = parties
        self.wecom_proxy_url = proxy
        self._wecom_errors = tuple(errors)
        self._wecom_proxy_custom = bool(proxy_custom)
        self._wecom_any_input = bool(
            (isinstance(raw_corp, str) and raw_corp != "")
            or (raw_agent not in (None, ""))
            or (isinstance(raw_secret, str) and raw_secret != "")
            or (isinstance(raw_users, str) and raw_users != "")
            or (isinstance(raw_users, (list, tuple)) and len(raw_users) > 0)
            or (isinstance(raw_parties, str) and raw_parties != "")
            or (isinstance(raw_parties, (list, tuple)) and len(raw_parties) > 0)
            or (isinstance(raw_proxy, str) and raw_proxy != "")
        )

    @property
    def wecom_configured(self) -> bool:
        return bool(
            self.wecom_corp_id
            and self.wecom_agent_id is not None
            and self.wecom_secret
            and (self.wecom_to_users or self.wecom_to_parties)
            and not self._wecom_errors
            and self.wecom_proxy_url
        )

    @property
    def wecom_partially_configured(self) -> bool:
        return (not self.wecom_configured) and bool(self._wecom_any_input or self._wecom_errors)

    @property
    def wecom_config_error(self) -> str:
        if self._wecom_errors:
            return self._wecom_errors[0]
        if self.wecom_configured:
            return ""
        missing = []
        if not self.wecom_corp_id:
            missing.append("corp_missing")
        if self.wecom_agent_id is None:
            missing.append("agent_missing")
        if not self.wecom_secret:
            missing.append("secret_missing")
        if not self.wecom_to_users and not self.wecom_to_parties:
            missing.append("users_missing")
        return missing[0] if missing else "config_incomplete"

    @property
    def wecom_proxy_custom(self) -> bool:
        return bool(self._wecom_proxy_custom)

    @property
    def webhook_token_configured(self) -> bool:
        return bool(self.webhook_token.strip())

    @property
    def webhook_token_is_placeholder(self) -> bool:
        return self.webhook_token.strip() == PLACEHOLDER_WEBHOOK_TOKEN

    @property
    def tg_enabled(self) -> bool:
        return bool(self.tg_bot_token.strip()) and self.tg_allowed_chat_id is not None

    @property
    def tg_partially_configured(self) -> bool:
        return bool(self.tg_bot_token.strip()) != (self.tg_allowed_chat_id is not None)

    @property
    def dedup_window_seconds(self) -> int:
        return self.dedup_window_minutes * 60

    @property
    def effective_layout(self) -> str:
        return _normalize_card_layout(self.card_action_layout)


def load_settings(env_file: str | os.PathLike[str] | None = None, *, seed_dotenv: bool = True) -> Settings:
    """Build Settings from the process environment.

    In Docker, compose injects env vars and this is a pure env read. For local
    runs, a repo-root .env (or ENV_FILE) is loaded first without overriding
    variables already present in the environment.
    """
    if seed_dotenv:
        dotenv_path = Path(env_file) if env_file else Path(os.environ.get("ENV_FILE") or (BASE_DIR / ".env"))
        _load_dotenv_file(dotenv_path)

    return Settings(
        tz=os.environ.get("TZ", "Asia/Shanghai").strip() or "Asia/Shanghai",
        dry_run=_env_bool("DRY_RUN", True),
        webhook_token=os.environ.get("WEBHOOK_TOKEN", "").strip(),
        tg_bot_token=os.environ.get("TG_BOT_TOKEN", "").strip(),
        tg_allowed_chat_id=_env_int_or_none("TG_ALLOWED_CHAT_ID"),
        tg_proxy=os.environ.get("TG_PROXY", "").strip(),
        tg_broadcast_chat_ids=parse_broadcast_chat_ids(os.environ.get("TG_BROADCAST_CHAT_IDS", "")),
        broadcast_prefer_product_photo=_env_bool("BROADCAST_PREFER_PRODUCT_PHOTO", False),
        watch_broadcast_enabled=_env_bool("WATCH_BROADCAST_ENABLED", False),
        dairy_import_only=_env_bool_or_none("DAIRY_IMPORT_ONLY"),
        wecom_corp_id=os.environ.get("WECOM_CORP_ID", ""),
        wecom_agent_id=os.environ.get("WECOM_AGENT_ID", ""),
        wecom_secret=os.environ.get("WECOM_SECRET", ""),
        wecom_to_users=os.environ.get("WECOM_TO_USERS", ""),
        wecom_to_parties=os.environ.get("WECOM_TO_PARTIES", ""),
        wecom_proxy_url=os.environ.get("WECOM_PROXY_URL", ""),
        xb_host=os.environ.get("XB_HOST", "new.xianbao.fun").strip() or "new.xianbao.fun",
        xb_interval=max(5, _env_int("XB_INTERVAL", 5)),
        xb_clients=os.environ.get("XB_CLIENTS", "").strip(),
        deepseek_api_key=os.environ.get("DEEPSEEK_API_KEY", "").strip(),
        deepseek_base_url=os.environ.get("DEEPSEEK_BASE_URL", "https://api.deepseek.com").strip()
        or "https://api.deepseek.com",
        deepseek_model=os.environ.get("DEEPSEEK_MODEL", "deepseek-flash").strip() or "deepseek-flash",
        daily_llm_cap=max(0, _env_int("DAILY_LLM_CAP", 10)),
        enable_photo_cards=_env_bool("ENABLE_PHOTO_CARDS", False),
        card_action_layout=_normalize_card_layout(os.environ.get("CARD_ACTION_LAYOUT", "compact_3row")),
        enable_monthly_report=_env_bool("ENABLE_MONTHLY_REPORT", False),
        enable_admin_daily_report=_env_bool("ENABLE_ADMIN_DAILY_REPORT", False),
        user_region_province=os.environ.get("USER_REGION_PROVINCE", "").strip(),
        user_region_city=os.environ.get("USER_REGION_CITY", "").strip(),
        region_hard_filter=_env_bool("REGION_HARD_FILTER", False),
        watch_poll_interval_seconds=max(60, _env_int("WATCH_POLL_INTERVAL_SECONDS", 300)),
    )


CARD_LAYOUT_COMPACT = "compact_3row"
CARD_LAYOUT_MINIMAL = "minimal_2row"
VALID_CARD_LAYOUTS = (CARD_LAYOUT_COMPACT, CARD_LAYOUT_MINIMAL)


def _normalize_card_layout(value: Any) -> str:
    text = str(value or "").strip().lower()
    return text if text in VALID_CARD_LAYOUTS else CARD_LAYOUT_COMPACT


# ---------------------------------------------------------------------------
# Rules
# ---------------------------------------------------------------------------
_TRUE_STRINGS = frozenset({"1", "true", "yes", "on", "y"})
_FALSE_STRINGS = frozenset({"0", "false", "no", "off", "n", ""})
_CUSTOM_NAME_CONTROL_RE = re.compile(r"[\x00-\x1f\x7f-\x9f]")
_CUSTOM_NAME_FORBIDDEN = frozenset("|<>{}\\`【】%_")
_CUSTOM_RESERVED_NAMES = frozenset({"全部", "*", "同款", "全部同款"})
_CUSTOM_NULL_NAMES = frozenset({"null", "none", "n/a", "na"})
_CUSTOM_MAX_ITEMS = 50
_CUSTOM_TEXT_STRIP_RE = re.compile(r"[<>{}`【】]")
_WS_RE = re.compile(r"\s+")

# v1.1.13: steal radar defaults (fresh copies per RuleSet instance).
DEFAULT_STEAL_TRIGGER_KEYWORDS: tuple[str, ...] = (
    "bug", "漏洞", "神价", "大漏", "骨折", "手慢无", "速撸", "速冲",
    "反薅", "大毛", "拍错", "标错", "破价", "神车",
)
DEFAULT_STEAL_NOISE_BLOCKLIST: tuple[str, ...] = (
    "求购", "求车", "求带", "求问", "问下", "请问", "出个", "收个", "收一张",
    "有没有", "拼单吗", "开车吗", "互助", "助力", "砍价", "签到", "1分钱",
    "0.01元", "已黄", "黄了", "结束", "过期", "广告", "抽奖", "开奖",
)
_STEAL_BOOL_KEYS = frozenset({
    "enabled", "webhook_enabled", "broadcast_tg", "broadcast_wecom",
    "time_bucket_quota",
})
STEAL_RADAR_MODES = frozenset({"strict", "scored"})
_STEAL_INT_BOUNDS: dict[str, tuple[int, int, int]] = {
    "poll_interval_seconds": (60, 3600, 180),
    "rank_limit": (1, 30, 20),
    "daily_eval_cap": (0, 1000, 120),
    "daily_push_cap": (0, 100, 15),
    "score_min": (7, 10, 8),
    "score_hourly_cap": (0, 60, 10),
    "score8_interval_minutes": (0, 120, 15),
    "score8_category_hourly_cap": (0, 20, 2),
}
_STEAL_LIST_KEYS = frozenset({
    "exclude_keywords", "trigger_keywords", "noise_blocklist",
    "bypass_trigger_sources",
})
_STEAL_WORD_LIST_MAX_ITEMS = 200
_STEAL_WORD_LIST_MAX_LEN = 80
KNOWN_STEAL_KEYS = frozenset(
    _STEAL_BOOL_KEYS | set(_STEAL_INT_BOUNDS) | _STEAL_LIST_KEYS | {"mode"}
)


def _default_steal_radar() -> dict[str, Any]:
    return {
        "mode": "strict",
        "enabled": False,
        "webhook_enabled": True,
        "poll_interval_seconds": 180,
        "rank_limit": 20,
        "daily_eval_cap": 120,
        "daily_push_cap": 15,
        "broadcast_tg": False,
        "broadcast_wecom": False,
        "time_bucket_quota": False,
        "exclude_keywords": [],
        "trigger_keywords": list(DEFAULT_STEAL_TRIGGER_KEYWORDS),
        "noise_blocklist": list(DEFAULT_STEAL_NOISE_BLOCKLIST),
        "score_min": 8,
        "score_hourly_cap": 10,
        "score8_interval_minutes": 15,
        "score8_category_hourly_cap": 2,
        "bypass_trigger_sources": [],
    }


def _clean_steal_word_list(value: Any) -> list[str]:
    if not isinstance(value, (list, tuple)):
        return []
    out: list[str] = []
    seen: set[str] = set()
    for item in value:
        if not isinstance(item, str):
            continue
        text = _WS_RE.sub(" ", _CUSTOM_NAME_CONTROL_RE.sub(" ", item)).strip()
        if not text:
            continue
        if len(text) > _STEAL_WORD_LIST_MAX_LEN:
            text = text[:_STEAL_WORD_LIST_MAX_LEN]
        key = text.casefold()
        if key not in seen:
            seen.add(key)
            out.append(text)
        if len(out) >= _STEAL_WORD_LIST_MAX_ITEMS:
            break
    return out


def _parse_steal_radar(raw: Any) -> tuple[dict[str, Any], list[str], dict[str, Any]]:
    """Sanitize steal_radar mapping; never raises in ordinary mode."""
    radar = _default_steal_radar()
    warnings: list[str] = []
    meta: dict[str, Any] = {
        "mapping_present": False,
        "non_mapping": False,
        "present_keys": set(),
        "unknown_keys": set(),
    }
    if raw is None and not isinstance(raw, dict):
        warnings.append("steal_radar 必须为映射，已使用默认关闭配置")
        meta["non_mapping"] = True
        return radar, warnings, meta
    if not isinstance(raw, dict):
        warnings.append("steal_radar 必须为映射，已使用默认关闭配置")
        meta["non_mapping"] = True
        return radar, warnings, meta
    meta["mapping_present"] = True
    for raw_key, value in raw.items():
        key = str(raw_key).strip()
        if not isinstance(raw_key, str) or not key:
            warnings.append("steal_radar 含非法键，已忽略")
            continue
        meta["present_keys"].add(key)
        if key not in KNOWN_STEAL_KEYS:
            meta["unknown_keys"].add(key)
            warnings.append(f"steal_radar.{key}: 未知字段，已忽略")
            continue
        if key == "mode":
            if isinstance(value, str) and value.strip().lower() in STEAL_RADAR_MODES:
                radar["mode"] = value.strip().lower()
            else:
                warnings.append("steal_radar.mode: 需为 strict/scored，已保留默认")
            continue
        if key in _STEAL_BOOL_KEYS:
            if isinstance(value, bool):
                radar[key] = value
            else:
                warnings.append(f"steal_radar.{key}: 需为布尔值，已保留默认")
            continue
        if key in _STEAL_INT_BOUNDS:
            low, high, default = _STEAL_INT_BOUNDS[key]
            if isinstance(value, bool) or not isinstance(value, int):
                warnings.append(f"steal_radar.{key}: 需为整数，已保留默认")
                continue
            if value < low or value > high:
                clamped = max(low, min(high, value))
                warnings.append(f"steal_radar.{key}: 超出范围 [{low}, {high}]，已收敛为 {clamped}")
                radar[key] = clamped
            else:
                radar[key] = value
            continue
        if key in _STEAL_LIST_KEYS:
            if not isinstance(value, (list, tuple)):
                warnings.append(f"steal_radar.{key}: 需为字符串列表，已保留默认")
                continue
            if len(value) > _STEAL_WORD_LIST_MAX_ITEMS:
                warnings.append(
                    f"steal_radar.{key}: 超过 {_STEAL_WORD_LIST_MAX_ITEMS} 项，已截断"
                )
            kept_raw = value[:_STEAL_WORD_LIST_MAX_ITEMS]
            if any(
                not isinstance(entry, str) or not entry.strip()
                for entry in kept_raw
            ):
                warnings.append(f"steal_radar.{key}: 含非法列表项，已忽略")
            cleaned = _clean_steal_word_list(kept_raw)
            radar[key] = cleaned
    return radar, warnings, meta


def _validate_steal_radar_types(value: Any) -> None:
    if not isinstance(value, dict):
        raise ValueError("关键字段类型错误：steal_radar 需为映射")
    for raw_key, item in value.items():
        if not isinstance(raw_key, str) or not raw_key.strip():
            raise ValueError("名单类型错误：steal_radar 的键需为非空字符串")
        key = raw_key.strip()
        if key not in KNOWN_STEAL_KEYS:
            raise ValueError(f"关键字段错误：steal_radar.{key} 为未知字段")
        if key == "mode":
            if not isinstance(item, str) or item.strip().lower() not in STEAL_RADAR_MODES:
                raise ValueError("关键字段类型错误：steal_radar.mode 需为 strict/scored")
        elif key in _STEAL_BOOL_KEYS:
            if not isinstance(item, bool):
                raise ValueError(f"关键字段类型错误：steal_radar.{key} 需为布尔值")
        elif key in _STEAL_INT_BOUNDS:
            if isinstance(item, bool) or not isinstance(item, int):
                raise ValueError(f"关键字段类型错误：steal_radar.{key} 需为整数")
        elif key in _STEAL_LIST_KEYS:
            if not isinstance(item, list):
                raise ValueError(f"关键字段类型错误：steal_radar.{key} 需为列表")
            for idx, entry in enumerate(item):
                if not isinstance(entry, str) or not entry.strip():
                    raise ValueError(
                        f"名单类型错误：steal_radar.{key}[{idx}] 需为非空字符串"
                    )


def _clean_str_list(value: Any) -> list[str]:
    if not isinstance(value, (list, tuple)):
        return []
    out: list[str] = []
    seen: set[str] = set()
    for item in value:
        if item is None:
            continue
        text = str(item).strip()
        if text and text not in seen:
            seen.add(text)
            out.append(text)
    return out


def _clean_str_list_map(value: Any) -> dict[str, list[str]]:
    if not isinstance(value, dict):
        return {}
    out: dict[str, list[str]] = {}
    for key, aliases in value.items():
        name = str(key).strip()
        if not name:
            continue
        cleaned = _clean_str_list(aliases if isinstance(aliases, (list, tuple)) else [aliases])
        if cleaned:
            out[name] = cleaned
    return out


def _clean_int_map(value: Any) -> dict[str, int]:
    if not isinstance(value, dict):
        return {}
    out: dict[str, int] = {}
    for key, raw in value.items():
        name = str(key).strip()
        if not name:
            continue
        try:
            number = int(raw)
        except (TypeError, ValueError):
            continue
        if number > 0:
            out[name] = number
    return out


def _clean_float_map(value: Any) -> dict[str, float]:
    """Parse positive finite float thresholds (e.g. cold_start_baselines)."""
    if not isinstance(value, dict):
        return {}
    out: dict[str, float] = {}
    for key, raw in value.items():
        name = str(key).strip()
        if not name or isinstance(raw, bool):
            continue
        try:
            number = float(raw)
        except (TypeError, ValueError):
            continue
        if math.isfinite(number) and number > 0:
            out[name] = number
    return out


DEFAULT_NEGATION_PREFIXES: tuple[str, ...] = (
    "不是",
    "并非",
    "没有",
    "无需",
    "不含",
    "非",
    "无",
    "不",
    "未",
)


def _safe_custom_label(value: Any, limit: int = 32) -> str:
    text = _CUSTOM_NAME_CONTROL_RE.sub(" ", str(value or ""))
    text = _CUSTOM_TEXT_STRIP_RE.sub("", text)
    text = _WS_RE.sub(" ", text).strip()
    return text[:limit]


def _sanitize_custom_text(value: Any, limit: int, default: str) -> str:
    if value is None:
        return default
    text = str(value)
    text = _CUSTOM_NAME_CONTROL_RE.sub(" ", text)
    text = _CUSTOM_TEXT_STRIP_RE.sub("", text)
    text = _WS_RE.sub(" ", text).strip()
    if not text:
        return default
    return text[:limit]


def _parse_custom_bool(value: Any) -> tuple[bool, bool]:
    """Return (value, valid). Explicit false spellings never become true; invalid fails closed."""
    if isinstance(value, bool):
        return value, True
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        text = str(value).strip().lower()
        if text == "1":
            return True, True
        if text == "0":
            return False, True
        return True, False
    if isinstance(value, str):
        text = value.strip().lower()
        if text in _TRUE_STRINGS:
            return True, True
        if text in _FALSE_STRINGS:
            return False, True
    return True, False


def _normalize_series_key(value: Any) -> str:
    return _WS_RE.sub(" ", unicodedata.normalize("NFKC", str(value or "")).casefold()).strip()


def _parse_series_bindings(
    raw_bindings: Any, label: str, warnings: list[str]
) -> dict[str, dict[str, str]] | None:
    """Validate one custom category's optional series_bindings mapping."""
    if not isinstance(raw_bindings, dict) or not raw_bindings:
        warnings.append(f"custom_categories[{label}]: series_bindings 必须为非空映射，已跳过该品类")
        return None
    result: dict[str, dict[str, str]] = {}
    seen_norm: set[str] = set()
    for raw_child, raw_entry in raw_bindings.items():
        if not isinstance(raw_child, str) or not raw_child.strip():
            warnings.append(f"custom_categories[{label}]: series_bindings 子品牌名非法，已跳过该品类")
            return None
        if not isinstance(raw_entry, dict) or not raw_entry:
            warnings.append(f"custom_categories[{label}]: series_bindings 条目必须为非空映射，已跳过该品类")
            return None
        if any(str(k) not in {"parent", "required_title"} for k in raw_entry.keys()):
            warnings.append(f"custom_categories[{label}]: series_bindings 含未知字段，已跳过该品类")
            return None
        parent = raw_entry.get("parent")
        if not isinstance(parent, str) or not parent.strip():
            warnings.append(f"custom_categories[{label}]: series_bindings.parent 必须为非空字符串，已跳过该品类")
            return None
        parent_text = _WS_RE.sub(" ", parent).strip()
        child_text = raw_child.strip()
        norm_child = _normalize_series_key(child_text)
        if not norm_child or norm_child in seen_norm:
            warnings.append(f"custom_categories[{label}]: series_bindings 规范化后子品牌重复，已跳过该品类")
            return None
        seen_norm.add(norm_child)
        entry: dict[str, str] = {"parent": parent_text}
        if "required_title" in raw_entry:
            req = raw_entry.get("required_title")
            if not isinstance(req, str) or not req.strip():
                warnings.append(f"custom_categories[{label}]: series_bindings.required_title 必须为非空字符串，已跳过该品类")
                return None
            entry["required_title"] = _WS_RE.sub(" ", req).strip()
        result[child_text] = entry
    return result


def _parse_custom_categories(
    raw: Any,
    *,
    raw_category_allowed_brands: Any = None,
) -> tuple[dict[str, dict[str, Any]], list[str], dict[str, Any]]:
    """Validate/sanitize custom_categories with safe warnings. Never raises."""
    warnings: list[str] = []
    sanitized: dict[str, dict[str, Any]] = {}
    pending_bindings: list[tuple[Any, str, dict[str, Any], dict[str, dict[str, str]]]] = []
    meta: dict[str, Any] = {
        "non_mapping": False,
        "invalid_keys": set(),
        "raw_keys": set(),
        "warning_codes": {},
        "field_presence": {},
        "series_binding_errors": [],
    }
    if raw is None and not isinstance(raw, dict):
        warnings.append("custom_categories 必须为映射，已忽略")
        meta["non_mapping"] = True
        return sanitized, warnings, meta
    if not isinstance(raw, dict):
        warnings.append("custom_categories 必须为映射，已忽略")
        meta["non_mapping"] = True
        return sanitized, warnings, meta

    seen_normalized: set[str] = set()
    builtin_cf = {
        _WS_RE.sub(" ", unicodedata.normalize("NFKC", name).casefold()).strip()
        for name in CONTROLLED_CATEGORIES
    }
    over_limit_warned = False
    for index, (raw_name, raw_cfg) in enumerate(raw.items(), start=1):
        if not isinstance(raw_name, str):
            warnings.append(f"custom_categories 第 {index} 项品类名非法，已跳过")
            continue
        raw_name_text = raw_name
        stripped = raw_name_text.strip()
        if isinstance(raw_name, str):
            meta["raw_keys"].add(raw_name)
        if not stripped:
            warnings.append(f"custom_categories 第 {index} 项品类名为空，已跳过")
            if isinstance(raw_name, str) and raw_name:
                meta["invalid_keys"].add(raw_name)
            continue
        if len(stripped) > 40:
            warnings.append(f"custom_categories[{_safe_custom_label(stripped)}]: 品类名超过 40 字符，已跳过")
            meta["invalid_keys"].add(raw_name)
            continue
        normalized = _WS_RE.sub(" ", unicodedata.normalize("NFKC", stripped).casefold()).strip()
        if _CUSTOM_NAME_CONTROL_RE.search(raw_name_text) or any(
            ch in raw_name_text or ch in normalized for ch in _CUSTOM_NAME_FORBIDDEN
        ):
            warnings.append(f"custom_categories[{_safe_custom_label(stripped)}]: 品类名含非法字符，已跳过")
            meta["invalid_keys"].add(raw_name)
            continue
        if normalized in _CUSTOM_NULL_NAMES:
            warnings.append(f"custom_categories[{_safe_custom_label(stripped)}]: 保留空值名称，已跳过")
            meta["invalid_keys"].add(raw_name)
            continue
        if (
            normalized in _CUSTOM_RESERVED_NAMES
            or normalized.startswith("同款")
            or stripped in _CUSTOM_RESERVED_NAMES
        ):
            warnings.append(f"custom_categories[{_safe_custom_label(stripped)}]: 保留命令名称，已跳过")
            meta["invalid_keys"].add(raw_name)
            continue
        if stripped in BUILTIN_CATEGORY_SET or normalized in builtin_cf:
            warnings.append(f"custom_categories[{_safe_custom_label(stripped)}]: 与内置品类重名，已跳过")
            meta["invalid_keys"].add(raw_name)
            continue
        if normalized in seen_normalized:
            warnings.append(f"custom_categories[{_safe_custom_label(stripped)}]: 清洗后重复品类名，已跳过")
            meta["invalid_keys"].add(raw_name)
            continue
        if not isinstance(raw_cfg, dict):
            warnings.append(f"custom_categories[{_safe_custom_label(stripped)}]: 配置必须为映射，已跳过")
            meta["invalid_keys"].add(raw_name)
            continue
        unit_raw = raw_cfg.get("unit_mode")
        unit_mode = str(unit_raw).strip() if isinstance(unit_raw, str) else ""
        if unit_mode not in CUSTOM_UNIT_MODE_INFO:
            warnings.append(f"custom_categories[{_safe_custom_label(stripped)}]: unit_mode 非法，已跳过")
            meta["invalid_keys"].add(raw_name)
            continue
        if len(sanitized) >= _CUSTOM_MAX_ITEMS:
            if not over_limit_warned:
                warnings.append(f"custom_categories: 有效品类超过 {_CUSTOM_MAX_ITEMS} 个，超出项已跳过")
                over_limit_warned = True
            meta["invalid_keys"].add(raw_name)
            continue
        meta["warning_codes"].setdefault(stripped, set())
        meta["field_presence"][stripped] = set(raw_cfg.keys())
        info = CUSTOM_UNIT_MODE_INFO[unit_mode]
        default_low, default_high = float(info["default_range"][0]), float(info["default_range"][1])
        range_value = [default_low, default_high]
        if "range" in raw_cfg:
            raw_range = raw_cfg.get("range")
            range_ok = False
            if isinstance(raw_range, (list, tuple)) and len(raw_range) == 2:
                try:
                    if any(isinstance(item, bool) or not isinstance(item, (int, float)) for item in raw_range):
                        raise ValueError
                    low, high = float(raw_range[0]), float(raw_range[1])
                    if (
                        math.isfinite(low)
                        and math.isfinite(high)
                        and low > 0
                        and high > 0
                        and low < high
                    ):
                        range_value = [low, high]
                        range_ok = True
                except (TypeError, ValueError, OverflowError):
                    range_ok = False
            if not range_ok:
                warnings.append(
                    f"custom_categories[{_safe_custom_label(stripped)}]: range 非法，已使用默认范围"
                )
                meta["warning_codes"].setdefault(stripped, set()).add("range")
        baseline: float | None = None
        if "baseline" in raw_cfg:
            raw_baseline = raw_cfg.get("baseline")
            try:
                if isinstance(raw_baseline, bool) or not isinstance(raw_baseline, (int, float)):
                    raise ValueError
                candidate = float(raw_baseline)
                if math.isfinite(candidate) and candidate > 0:
                    baseline = candidate
                else:
                    raise ValueError
            except (TypeError, ValueError, OverflowError):
                baseline = None
                warnings.append(
                    f"custom_categories[{_safe_custom_label(stripped)}]: baseline 非法，已忽略"
                )
                meta["warning_codes"].setdefault(stripped, set()).add("baseline")
        import_only = False
        if "import_only" in raw_cfg:
            import_only, valid_bool = _parse_custom_bool(raw_cfg.get("import_only"))
            if not valid_bool:
                import_only = True
                warnings.append(
                    f"custom_categories[{_safe_custom_label(stripped)}]: import_only 非法，已按仅进口处理"
                )
                meta["warning_codes"].setdefault(stripped, set()).add("import_only")
        report_group = _sanitize_custom_text(
            raw_cfg.get("report_group"), 24, "其他自定义"
        )
        description = _sanitize_custom_text(raw_cfg.get("description"), 80, "")
        entry_out: dict[str, Any] = {
            "unit_mode": unit_mode,
            "range": range_value,
            "baseline": baseline,
            "import_only": bool(import_only),
            "report_group": report_group,
            "description": description,
        }
        if "series_bindings" in raw_cfg:
            bindings = _parse_series_bindings(
                raw_cfg.get("series_bindings"), _safe_custom_label(stripped), warnings
            )
            if bindings is None:
                meta["invalid_keys"].add(raw_name)
                meta["series_binding_errors"].append("shape")
                if meta["warning_codes"].get(stripped) is not None:
                    meta["warning_codes"].pop(stripped, None)
                if stripped in meta["field_presence"]:
                    meta["field_presence"].pop(stripped, None)
                continue
            entry_out["series_bindings"] = bindings
            pending_bindings.append((raw_name, stripped, raw_cfg, bindings))
        sanitized[stripped] = entry_out
        seen_normalized.add(normalized)

    if pending_bindings:
        raw_allowed_map: dict[str, list[str]] = {}
        if isinstance(raw_category_allowed_brands, dict):
            for raw_cat, raw_vals in raw_category_allowed_brands.items():
                if not isinstance(raw_cat, str) or not isinstance(raw_vals, (list, tuple)):
                    continue
                cat_name = raw_cat.strip()
                if not cat_name:
                    continue
                cleaned_vals = [
                    item.strip()
                    for item in raw_vals
                    if isinstance(item, str) and item.strip()
                ]
                if cleaned_vals:
                    raw_allowed_map[cat_name] = cleaned_vals
        for raw_name, stripped, raw_cfg, bindings in pending_bindings:
            label = _safe_custom_label(stripped)
            errors: list[str] = []
            if raw_cfg.get("import_only") is not False:
                warnings.append(
                    f"custom_categories[{label}]: 带 series_bindings 的品类须在原始配置显式写 import_only: false，已跳过该品类"
                )
                errors.append("import_only")
            allowed_vals = raw_allowed_map.get(stripped, [])
            if not allowed_vals:
                warnings.append(
                    f"custom_categories[{label}]: 带 series_bindings 的品类缺少非空 category_allowed_brands，已跳过该品类"
                )
                errors.append("whitelist")
            allowed_norm = {_normalize_series_key(v): v for v in allowed_vals}
            canonical_bindings: dict[str, dict[str, str]] = {}
            for child_key, entry in bindings.items():
                norm_child = _normalize_series_key(child_key)
                if norm_child not in allowed_norm:
                    warnings.append(
                        f"custom_categories[{label}]: series_bindings 子品牌未在本品类白名单正名中，已跳过该品类"
                    )
                    errors.append("unknown_key")
                    break
                canonical_bindings[allowed_norm[norm_child]] = entry
            if errors:
                sanitized.pop(stripped, None)
                meta["invalid_keys"].add(raw_name)
                meta["series_binding_errors"].extend(errors)
                meta["warning_codes"].pop(stripped, None)
                meta["field_presence"].pop(stripped, None)
                continue
            sanitized[stripped]["series_bindings"] = canonical_bindings
    return sanitized, warnings, meta


KNOWN_RULE_KEYS: frozenset[str] = frozenset(
    {
        "version", "hard_blacklist", "whitelist", "controlled_categories",
        "category_hints", "brand_aliases", "negation_prefixes", "gate_blocklist",
        "paper_keywords", "paper_allowed_brands", "kitchen_paper_allowed_brands",
        "wash_keywords", "wash_domestic_brands", "wash_import_brands", "wash_import_clues",
        "repurchase_days", "cold_start_baselines", "dairy_import_only", "dairy_keywords",
        "dairy_domestic_brands", "dairy_import_brands", "dairy_import_clues",
        "disabled_categories", "category_allowed_brands", "category_blocked_terms",
        "strict_brand_whitelist", "custom_categories",
        "require_spec_unit_in_gate", "steal_radar", "below_lower_bound_broadcast",
        "below_lower_bound_daily_public_cap", "brand_deal_cooldown_minutes",
        "wecom_cover_mode", "wecom_cover_daily_cap", "wecom_cover_monthly_cap",
        "global_product_exclusions", "relative_anomaly_ratio",
    }
)
_LIST_RULE_FIELDS = frozenset(
    {
        "hard_blacklist", "whitelist", "controlled_categories", "negation_prefixes",
        "gate_blocklist", "paper_keywords", "paper_allowed_brands",
        "kitchen_paper_allowed_brands", "wash_keywords", "wash_domestic_brands",
        "wash_import_brands", "wash_import_clues", "disabled_categories",
        "dairy_keywords", "dairy_domestic_brands", "dairy_import_brands",
        "dairy_import_clues",
    }
)
_STR_LIST_MAP_FIELDS = frozenset(
    {"category_hints", "brand_aliases", "category_allowed_brands", "category_blocked_terms"}
)
_JSON_MAP_FIELDS = frozenset({"repurchase_days", "cold_start_baselines"})
_BOOL_RULE_FIELDS = frozenset({
    "dairy_import_only", "strict_brand_whitelist",
    "require_spec_unit_in_gate", "below_lower_bound_broadcast",
})
_CRITICAL_KEYS = (
    _LIST_RULE_FIELDS | _STR_LIST_MAP_FIELDS | _JSON_MAP_FIELDS
    | _BOOL_RULE_FIELDS
    | {
        "custom_categories", "steal_radar", "below_lower_bound_daily_public_cap",
        "brand_deal_cooldown_minutes",
        "wecom_cover_mode", "wecom_cover_daily_cap", "wecom_cover_monthly_cap",
        "global_product_exclusions", "relative_anomaly_ratio",
    }
)


class _UniqueKeyLoader(yaml.SafeLoader):
    """SafeLoader wrapper that rejects duplicate mapping keys anywhere."""


def _construct_unique_mapping(loader: _UniqueKeyLoader, node: Any, deep: bool = False) -> dict:
    loader.flatten_mapping(node)
    mapping: dict[Any, Any] = {}
    for key_node, value_node in node.value:
        key = loader.construct_object(key_node, deep=deep)
        try:
            hash(key)
        except TypeError as exc:
            raise yaml.constructor.ConstructorError(
                None, None, "unhashable mapping key", key_node.start_mark
            ) from exc
        if key in mapping:
            raise yaml.constructor.ConstructorError(
                None, None, "duplicate key", key_node.start_mark
            )
        mapping[key] = loader.construct_object(value_node, deep=deep)
    return mapping


_UniqueKeyLoader.add_constructor(
    yaml.resolver.BaseResolver.DEFAULT_MAPPING_TAG, _construct_unique_mapping
)


def _safe_yaml_error(exc: BaseException) -> str:
    mark = getattr(exc, "problem_mark", None) or getattr(exc, "context_mark", None)
    line = ""
    if mark is not None and getattr(mark, "line", None) is not None:
        line = f"第 {int(mark.line) + 1} 行，"
    problem = str(getattr(exc, "problem", "") or "")
    if "duplicate key" in problem:
        kind = "DuplicateKey"
    elif isinstance(exc, yaml.scanner.ScannerError):
        kind = "ScannerError"
    elif isinstance(exc, yaml.parser.ParserError):
        kind = "ParserError"
    elif isinstance(exc, yaml.constructor.ConstructorError):
        kind = "ConstructorError"
    else:
        kind = type(exc).__name__
    return f"YAML 解析失败（{line}{kind}）"


def _safe_rule_error(exc: BaseException) -> str:
    if isinstance(exc, ValueError):
        text = str(exc)
        if text and len(text) <= 160 and not re.search(r"[A-Za-z]:\\|/[\w.-]+/", text):
            return text
    return f"规则读取失败（{type(exc).__name__}）"


def _is_bool_like(value: Any) -> bool:
    if isinstance(value, bool):
        return True
    if isinstance(value, str):
        text = value.strip().lower()
        return bool(text) and text in (_TRUE_STRINGS | _FALSE_STRINGS)
    return False


WECOM_COVER_MODES = frozenset({"off", "poster_v2"})
WECOM_COVER_DAILY_CAP_MAX = 1000
WECOM_COVER_MONTHLY_CAP_MAX = 3000


def _strict_wecom_cover_mode(value: Any) -> str:
    if value is False:
        return "off"
    if isinstance(value, str):
        normalized = value.strip().lower()
        if normalized in WECOM_COVER_MODES:
            return normalized
    raise ValueError("关键字段类型错误：wecom_cover_mode 需为 off/poster_v2（或布尔 false）")


def _strict_wecom_cover_cap(field_name: str, value: Any, maximum: int) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError(f"关键字段类型错误：{field_name} 需为整数")
    if value < 0 or value > maximum:
        raise ValueError(f"关键字段类型错误：{field_name} 超出范围 [0, {maximum}]")
    return int(value)


def _validate_critical_types(data: dict[str, Any]) -> None:
    cover_mode: str | None = None
    if "wecom_cover_mode" in data:
        cover_mode = _strict_wecom_cover_mode(data.get("wecom_cover_mode"))
    if "wecom_cover_daily_cap" in data:
        _strict_wecom_cover_cap(
            "wecom_cover_daily_cap", data.get("wecom_cover_daily_cap"), WECOM_COVER_DAILY_CAP_MAX
        )
    if "wecom_cover_monthly_cap" in data:
        _strict_wecom_cover_cap(
            "wecom_cover_monthly_cap", data.get("wecom_cover_monthly_cap"), WECOM_COVER_MONTHLY_CAP_MAX
        )
    if cover_mode == "poster_v2":
        for cap_key in ("wecom_cover_daily_cap", "wecom_cover_monthly_cap"):
            if cap_key not in data:
                raise ValueError(f"关键字段缺失：{cap_key}（启用 WeCom 海报封面时需同时配置日/月限额）")
    for field_name, value in data.items():
        if field_name not in KNOWN_RULE_KEYS:
            continue
        if field_name in _LIST_RULE_FIELDS:
            if not isinstance(value, list):
                raise ValueError(f"关键字段类型错误：{field_name} 需为列表")
            for idx, item in enumerate(value):
                if not isinstance(item, str) or not item.strip():
                    raise ValueError(f"名单类型错误：{field_name}[{idx}] 需为非空字符串")
        elif field_name in _STR_LIST_MAP_FIELDS:
            if not isinstance(value, dict):
                raise ValueError(f"关键字段类型错误：{field_name} 需为映射")
            for key, vals in value.items():
                if not isinstance(key, str) or not key.strip():
                    raise ValueError(f"名单类型错误：{field_name} 的键需为非空字符串")
                if not isinstance(vals, list) or any(
                    not isinstance(item, str) or not item.strip() for item in vals
                ):
                    raise ValueError(f"名单类型错误：{field_name}[{key}] 需为非空字符串列表")
        elif field_name in _JSON_MAP_FIELDS:
            if not isinstance(value, dict):
                raise ValueError(f"关键字段类型错误：{field_name} 需为映射")
            for key, raw in value.items():
                if not isinstance(key, str) or not key.strip():
                    raise ValueError(f"名单类型错误：{field_name} 的键需为非空字符串")
                if isinstance(raw, bool) or raw is None:
                    raise ValueError(f"名单类型错误：{field_name}[{key}] 需为正数")
                try:
                    number = float(raw)
                except (TypeError, ValueError, OverflowError):
                    raise ValueError(f"名单类型错误：{field_name}[{key}] 需为正数") from None
                if not math.isfinite(number) or number <= 0:
                    raise ValueError(f"名单类型错误：{field_name}[{key}] 需为正数")
        elif field_name in _BOOL_RULE_FIELDS:
            if not _is_bool_like(value):
                raise ValueError(f"关键字段类型错误：{field_name} 需为布尔值")
        elif field_name == "custom_categories":
            if not isinstance(value, dict):
                raise ValueError("关键字段类型错误：custom_categories 需为映射")
        elif field_name == "steal_radar":
            _validate_steal_radar_types(value)
        elif field_name == "global_product_exclusions":
            _partial, g_errors = _inspect_global_product_exclusions(value)
            if g_errors:
                raise ValueError(g_errors[0])
        elif field_name == "below_lower_bound_daily_public_cap":
            if isinstance(value, bool) or not isinstance(value, int):
                raise ValueError("关键字段类型错误：below_lower_bound_daily_public_cap 需为整数")
        elif field_name == "brand_deal_cooldown_minutes":
            if isinstance(value, bool) or not isinstance(value, int):
                raise ValueError("关键字段类型错误：brand_deal_cooldown_minutes 需为整数")
        elif field_name == "relative_anomaly_ratio":
            if isinstance(value, bool) or not isinstance(value, (int, float)):
                raise ValueError("关键字段类型错误：relative_anomaly_ratio 需为 [0.0, 0.8] 内有限数值")
            try:
                rel_num = float(value)
            except (TypeError, ValueError, OverflowError):
                raise ValueError(
                    "关键字段类型错误：relative_anomaly_ratio 需为 [0.0, 0.8] 内有限数值"
                ) from None
            if not math.isfinite(rel_num) or rel_num < 0.0 or rel_num > 0.8:
                raise ValueError("关键字段类型错误：relative_anomaly_ratio 需为 [0.0, 0.8] 内有限数值")
        elif field_name in {
            "wecom_cover_mode", "wecom_cover_daily_cap", "wecom_cover_monthly_cap"
        }:
            continue
        elif field_name == "version":
            if not isinstance(value, (str, int, float)):
                raise ValueError("关键字段类型错误：version")


def _coerce_rule_bool(value: Any) -> bool:
    if isinstance(value, bool):
        return value
    return str(value or "").strip().lower() in _TRUE_STRINGS


@dataclass
class RuleSet:
    version: str = "2"
    hard_blacklist: list[str] = field(default_factory=list)
    whitelist: list[str] = field(default_factory=list)
    controlled_categories: list[str] = field(default_factory=list)
    category_hints: dict[str, list[str]] = field(default_factory=dict)
    brand_aliases: dict[str, list[str]] = field(default_factory=dict)
    negation_prefixes: list[str] = field(default_factory=lambda: list(DEFAULT_NEGATION_PREFIXES))
    # Phase 2 local precision gates (all hot-maintainable via rules.yaml)
    gate_blocklist: list[str] = field(default_factory=list)
    paper_keywords: list[str] = field(default_factory=list)
    paper_allowed_brands: list[str] = field(default_factory=list)
    wash_keywords: list[str] = field(default_factory=list)
    wash_domestic_brands: list[str] = field(default_factory=list)
    wash_import_brands: list[str] = field(default_factory=list)
    wash_import_clues: list[str] = field(default_factory=list)
    repurchase_days: dict[str, int] = field(default_factory=dict)
    # v1.1.4: one-time per-category cold-start common-sense baselines (auto retire at local 3 days)
    cold_start_baselines: dict[str, float] = field(default_factory=dict)
    # v1.1.8: pure milk / yogurt strict original-import-only mode (default off; NAS rules enable true)
    dairy_import_only: bool = False
    dairy_keywords: list[str] = field(default_factory=list)
    dairy_domestic_brands: list[str] = field(default_factory=list)
    dairy_import_brands: list[str] = field(default_factory=list)
    dairy_import_clues: list[str] = field(default_factory=list)
    # v1.1.11: config-driven category disabling, strict brand whitelist and paper sub-buckets
    disabled_categories: list[str] = field(default_factory=list)
    category_allowed_brands: dict[str, list[str]] = field(default_factory=dict)
    category_blocked_terms: dict[str, list[str]] = field(default_factory=dict)
    kitchen_paper_allowed_brands: list[str] = field(default_factory=list)
    strict_brand_whitelist: bool = False
    # v1.1.12: registered custom categories (sanitized mapping) + safe parse warnings
    custom_categories: dict[str, dict[str, Any]] = field(default_factory=dict)
    custom_category_warnings: list[str] = field(default_factory=list)
    # v1.1.13: spec-unit gate, steal radar and below-lower-bound public switch
    require_spec_unit_in_gate: bool = False
    steal_radar: dict[str, Any] = field(default_factory=_default_steal_radar)
    steal_radar_warnings: list[str] = field(default_factory=list)
    below_lower_bound_broadcast: bool = False
    below_lower_bound_daily_public_cap: int = 3
    # v1.1.14: same-category/same-brand near-price cooldown (0 = disabled, max 1440)
    brand_deal_cooldown_minutes: int = 0
    brand_deal_cooldown_warnings: list[str] = field(default_factory=list)
    # v1.1.36: dynamic relative anomaly breaker ratio (0.0 = disabled, max 0.8)
    relative_anomaly_ratio: float = 0.0
    relative_anomaly_warnings: list[str] = field(default_factory=list)
    # v1.1.17: WeCom news V2 poster cover mode + conservative local upload budgets
    wecom_cover_mode: str = "off"
    wecom_cover_daily_cap: int = 200
    wecom_cover_monthly_cap: int = 2600
    wecom_cover_warnings: list[str] = field(default_factory=list)
    # v1.1.22: optional configured global product exclusions (default disabled)
    global_product_exclusions: dict[str, Any] = field(default_factory=dict)
    global_product_exclusions_warnings: list[str] = field(default_factory=list)

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "RuleSet":
        rules, _meta = _rules_from_dict_with_meta(data)
        return rules


def _parse_brand_deal_cooldown_minutes(
    data: dict[str, Any], warnings: list[str]
) -> int:
    if "brand_deal_cooldown_minutes" not in data:
        return 0
    raw = data.get("brand_deal_cooldown_minutes")
    if isinstance(raw, bool) or not isinstance(raw, int):
        raise ValueError("关键字段类型错误：brand_deal_cooldown_minutes 需为整数")
    value = int(raw)
    if value < 0:
        warnings.append("brand_deal_cooldown_minutes 低于范围 [0, 1440]，已收敛为 0")
        return 0
    if value > 1440:
        warnings.append("brand_deal_cooldown_minutes 超出范围 [0, 1440]，已收敛为 1440")
        return 1440
    return value


def _parse_wecom_cover_config(
    data: dict[str, Any], warnings: list[str]
) -> tuple[str, int, int]:
    """Lenient startup parse: invalid enabled config stops uploads (never auto-enables)."""
    mode = "off"
    mode_invalid = False
    if "wecom_cover_mode" in data:
        try:
            mode = _strict_wecom_cover_mode(data.get("wecom_cover_mode"))
        except ValueError:
            mode = "off"
            mode_invalid = True
            warnings.append("wecom_cover_mode 非法，已关闭 WeCom 海报封面")

    def _cap(field_name: str, maximum: int, default: int) -> tuple[int, bool, bool]:
        if field_name not in data:
            return default, False, False
        raw = data.get(field_name)
        if isinstance(raw, bool) or not isinstance(raw, int) or raw < 0 or raw > maximum:
            warnings.append(f"{field_name} 非法，已置 0 并禁止新上传")
            return 0, True, True
        return int(raw), True, False

    daily_default = 0 if mode == "poster_v2" else 200
    monthly_default = 0 if mode == "poster_v2" else 2600
    daily, daily_present, daily_invalid = _cap(
        "wecom_cover_daily_cap", WECOM_COVER_DAILY_CAP_MAX, daily_default
    )
    monthly, monthly_present, monthly_invalid = _cap(
        "wecom_cover_monthly_cap", WECOM_COVER_MONTHLY_CAP_MAX, monthly_default
    )
    if mode == "poster_v2":
        missing = []
        if not daily_present:
            missing.append("wecom_cover_daily_cap")
        if not monthly_present:
            missing.append("wecom_cover_monthly_cap")
        for name in missing:
            warnings.append(f"{name} 缺失，已关闭 WeCom 海报封面")
        if missing or daily_invalid or monthly_invalid or mode_invalid:
            mode = "off"
        # Invalid/missing caps never fall back to positive defaults while enabling.
        if "wecom_cover_daily_cap" not in data:
            daily = 0
        if "wecom_cover_monthly_cap" not in data:
            monthly = 0
    return mode, int(daily), int(monthly)


_GLOBAL_EXCLUSION_FIELDS = frozenset({"terms", "series_only", "frozen_raw_pork"})
_GLOBAL_SERIES_FIELDS = frozenset({"category", "brand", "parent_aliases"})


def _inspect_global_product_exclusions(raw: Any) -> tuple[dict[str, Any], list[str]]:
    """Validate raw shape/types/terms/unknown keys. Returns (partial, errors)."""
    errors: list[str] = []
    if not isinstance(raw, dict) or not raw:
        return {}, ["global_product_exclusions 必须为非空映射"]
    unknown = [str(k) for k in raw.keys() if not isinstance(k, str) or k not in _GLOBAL_EXCLUSION_FIELDS]
    if unknown:
        return {}, ["global_product_exclusions 含未知字段"]
    partial: dict[str, Any] = {}
    if "terms" in raw:
        raw_terms = raw.get("terms")
        if not isinstance(raw_terms, list):
            return {}, ["global_product_exclusions.terms 需为非空字符串列表"]
        terms: list[str] = []
        seen: set[str] = set()
        for item in raw_terms:
            if not isinstance(item, str) or not item.strip():
                return {}, ["global_product_exclusions.terms 含空词或非字符串"]
            text = _CUSTOM_NAME_CONTROL_RE.sub(" ", item).strip()
            text = _WS_RE.sub(" ", text)
            key = _normalize_series_key(text)
            if not key:
                return {}, ["global_product_exclusions.terms 含空词"]
            if key in seen:
                return {}, ["global_product_exclusions.terms 含规范化重复词"]
            seen.add(key)
            terms.append(text)
        partial["terms"] = terms
    if "series_only" in raw:
        rs = raw.get("series_only")
        if not isinstance(rs, dict) or not rs:
            return {}, ["global_product_exclusions.series_only 必须为非空映射"]
        if any(not isinstance(k, str) or k not in _GLOBAL_SERIES_FIELDS for k in rs.keys()):
            return {}, ["global_product_exclusions.series_only 含未知字段"]
        for key in ("category", "brand"):
            val = rs.get(key)
            if not isinstance(val, str) or not val.strip():
                return {}, [f"global_product_exclusions.series_only.{key} 需为非空字符串"]
        raw_aliases = rs.get("parent_aliases", [])
        if not isinstance(raw_aliases, list):
            return {}, ["global_product_exclusions.series_only.parent_aliases 需为非空字符串列表"]
        aliases: list[str] = []
        seen_a: set[str] = set()
        for item in raw_aliases:
            if not isinstance(item, str) or not item.strip():
                return {}, ["global_product_exclusions.series_only.parent_aliases 含空词"]
            text = _WS_RE.sub(" ", item).strip()
            key = _normalize_series_key(text)
            if key in seen_a:
                return {}, ["global_product_exclusions.series_only.parent_aliases 含规范化重复词"]
            seen_a.add(key)
            aliases.append(text)
        partial["series_only"] = {
            "category": rs.get("category").strip(),
            "brand": rs.get("brand").strip(),
            "parent_aliases": aliases,
        }
    if "frozen_raw_pork" in raw:
        val = raw.get("frozen_raw_pork")
        if not isinstance(val, bool):
            return {}, ["global_product_exclusions.frozen_raw_pork 需为布尔值"]
        partial["frozen_raw_pork"] = val
    return partial, errors


def _parse_global_product_exclusions(
    raw: Any,
    *,
    custom_categories: dict[str, dict[str, Any]],
    category_allowed_brands: dict[str, list[str]],
) -> tuple[dict[str, Any], list[str], list[str]]:
    partial, errors = _inspect_global_product_exclusions(raw)
    warnings: list[str] = []
    if errors:
        warnings.extend(errors)
        return {}, warnings, errors
    parsed: dict[str, Any] = {}
    if "terms" in partial:
        parsed["terms"] = list(partial["terms"])
    if "frozen_raw_pork" in partial:
        parsed["frozen_raw_pork"] = bool(partial["frozen_raw_pork"])
    if "series_only" in partial:
        rs = partial["series_only"]
        category = str(rs["category"]).strip()
        brand = str(rs["brand"]).strip()
        cfg = custom_categories.get(category) if isinstance(custom_categories, dict) else None
        if not isinstance(cfg, dict):
            errors.append("global_product_exclusions.series_only 引用的自定义品类无效")
        elif cfg.get("import_only") is not False:
            errors.append("global_product_exclusions.series_only 目标品类未显式关闭进口限制")
        else:
            allowed_vals = category_allowed_brands.get(category) if isinstance(category_allowed_brands, dict) else None
            canonical_brand = None
            bnorm = _normalize_series_key(brand)
            if isinstance(allowed_vals, (list, tuple)):
                for item in allowed_vals:
                    if isinstance(item, str) and _normalize_series_key(item) == bnorm:
                        canonical_brand = item.strip()
                        break
            if not canonical_brand:
                errors.append("global_product_exclusions.series_only.brand 非本品类白名单正名")
            else:
                bindings = cfg.get("series_bindings")
                binding = None
                if isinstance(bindings, dict):
                    for child, entry in bindings.items():
                        if _normalize_series_key(child) == bnorm and isinstance(entry, dict):
                            binding = entry
                            break
                parent = str(binding.get("parent") or "").strip() if isinstance(binding, dict) else ""
                required = str(binding.get("required_title") or "").strip() if isinstance(binding, dict) else ""
                if not parent or not required:
                    errors.append("global_product_exclusions.series_only 引用的系列绑定无效或缺少必需标题")
                else:
                    parsed["series_only"] = {
                        "category": category,
                        "brand": canonical_brand,
                        "parent": parent,
                        "required_title": required,
                        "parent_aliases": list(rs.get("parent_aliases") or []),
                    }
    if errors:
        warnings.extend(errors)
        return {}, warnings, errors
    return parsed, warnings, errors


def _rules_from_dict_with_meta(data: dict[str, Any]) -> tuple[RuleSet, dict[str, Any]]:
    if not isinstance(data, dict):
        raise ValueError("rules.yaml 顶层必须是映射（mapping）")
    negation = _clean_str_list(data.get("negation_prefixes"))
    raw_dairy = data.get("dairy_import_only", False)
    if isinstance(raw_dairy, bool):
        dairy_only = raw_dairy
    else:
        dairy_only = str(raw_dairy or "").strip().lower() in _TRUE_STRINGS
    raw_strict = data.get("strict_brand_whitelist", False)
    if isinstance(raw_strict, bool):
        strict_whitelist = raw_strict
    else:
        strict_whitelist = str(raw_strict or "").strip().lower() in _TRUE_STRINGS
    if "custom_categories" in data:
        custom_categories, custom_warnings, custom_meta = _parse_custom_categories(
            data.get("custom_categories"),
            raw_category_allowed_brands=data.get("category_allowed_brands"),
        )
    else:
        custom_categories, custom_warnings, custom_meta = {}, [], {
            "non_mapping": False, "invalid_keys": set(), "raw_keys": set(),
            "series_binding_errors": [],
        }
    custom_kwargs = {
        "custom_categories": custom_categories,
        "custom_category_warnings": custom_warnings,
    }
    category_allowed_map = _clean_str_list_map(data.get("category_allowed_brands"))
    if "global_product_exclusions" in data:
        global_exclusions, global_exclusion_warnings, global_exclusion_errors = (
            _parse_global_product_exclusions(
                data.get("global_product_exclusions"),
                custom_categories=custom_categories,
                category_allowed_brands=category_allowed_map,
            )
        )
    else:
        global_exclusions, global_exclusion_warnings, global_exclusion_errors = {}, [], []
    if "steal_radar" in data:
        steal_radar, steal_warnings, steal_meta = _parse_steal_radar(data.get("steal_radar"))
    else:
        steal_radar, steal_warnings, steal_meta = _default_steal_radar(), [], {
            "mapping_present": False, "non_mapping": False,
            "present_keys": set(), "unknown_keys": set(),
        }
    raw_spec_gate = data.get("require_spec_unit_in_gate", False)
    spec_gate = (
        raw_spec_gate if isinstance(raw_spec_gate, bool)
        else str(raw_spec_gate or "").strip().lower() in _TRUE_STRINGS
    )
    raw_blb_broadcast = data.get("below_lower_bound_broadcast", False)
    blb_broadcast = (
        raw_blb_broadcast if isinstance(raw_blb_broadcast, bool)
        else str(raw_blb_broadcast or "").strip().lower() in _TRUE_STRINGS
    )
    raw_blb_cap = data.get("below_lower_bound_daily_public_cap", 3)
    blb_cap = 3
    blb_warnings: list[str] = []
    if "below_lower_bound_daily_public_cap" in data:
        if isinstance(raw_blb_cap, bool) or not isinstance(raw_blb_cap, int):
            blb_warnings.append("below_lower_bound_daily_public_cap 非法，已使用默认值 3")
        else:
            clamped = max(0, min(100, raw_blb_cap))
            if clamped != raw_blb_cap:
                blb_warnings.append(
                    f"below_lower_bound_daily_public_cap 超出范围 [0, 100]，已收敛为 {clamped}"
                )
            blb_cap = clamped
    brand_cooldown_warnings: list[str] = []
    brand_cooldown_minutes = _parse_brand_deal_cooldown_minutes(
        data, brand_cooldown_warnings
    )
    wecom_cover_warnings: list[str] = []
    wecom_cover_mode, wecom_cover_daily_cap, wecom_cover_monthly_cap = (
        _parse_wecom_cover_config(data, wecom_cover_warnings)
    )
    relative_anomaly_warnings: list[str] = []
    relative_anomaly_ratio = 0.0
    if "relative_anomaly_ratio" in data:
        raw_rel = data.get("relative_anomaly_ratio")
        rel_value: float | None = None
        if not isinstance(raw_rel, bool) and isinstance(raw_rel, (int, float)):
            try:
                rel_value = float(raw_rel)
            except (TypeError, ValueError, OverflowError):
                rel_value = None
        if rel_value is None or not math.isfinite(rel_value):
            relative_anomaly_ratio = 0.0
            relative_anomaly_warnings.append(
                "relative_anomaly_ratio 非法，已收敛为默认值 0.0"
            )
        else:
            if rel_value < 0.0:
                relative_anomaly_ratio = 0.0
                relative_anomaly_warnings.append(
                    "relative_anomaly_ratio 低于范围 [0.0, 0.8]，已收敛为 0.0"
                )
            elif rel_value > 0.8:
                relative_anomaly_ratio = 0.8
                relative_anomaly_warnings.append(
                    "relative_anomaly_ratio 超出范围 [0.0, 0.8]，已收敛为 0.8"
                )
            else:
                relative_anomaly_ratio = rel_value
    rules = RuleSet(
        version=str(data.get("version", "2")),
        hard_blacklist=_clean_str_list(data.get("hard_blacklist")),
        whitelist=_clean_str_list(data.get("whitelist")),
        controlled_categories=_clean_str_list(data.get("controlled_categories")),
        category_hints=_clean_str_list_map(data.get("category_hints")),
        brand_aliases=_clean_str_list_map(data.get("brand_aliases")),
        negation_prefixes=negation or list(DEFAULT_NEGATION_PREFIXES),
        gate_blocklist=_clean_str_list(data.get("gate_blocklist")),
        paper_keywords=_clean_str_list(data.get("paper_keywords")),
        paper_allowed_brands=_clean_str_list(data.get("paper_allowed_brands")),
        wash_keywords=_clean_str_list(data.get("wash_keywords")),
        wash_domestic_brands=_clean_str_list(data.get("wash_domestic_brands")),
        wash_import_brands=_clean_str_list(data.get("wash_import_brands")),
        wash_import_clues=_clean_str_list(data.get("wash_import_clues")),
        repurchase_days=_clean_int_map(data.get("repurchase_days")),
        cold_start_baselines=_clean_float_map(data.get("cold_start_baselines")),
        dairy_import_only=dairy_only,
        dairy_keywords=_clean_str_list(data.get("dairy_keywords")),
        dairy_domestic_brands=_clean_str_list(data.get("dairy_domestic_brands")),
        dairy_import_brands=_clean_str_list(data.get("dairy_import_brands")),
        dairy_import_clues=_clean_str_list(data.get("dairy_import_clues")),
        disabled_categories=_clean_str_list(data.get("disabled_categories")),
        category_allowed_brands=category_allowed_map,
        category_blocked_terms=_clean_str_list_map(data.get("category_blocked_terms")),
        kitchen_paper_allowed_brands=_clean_str_list(data.get("kitchen_paper_allowed_brands")),
        strict_brand_whitelist=strict_whitelist,
        custom_categories=custom_categories,
        custom_category_warnings=custom_warnings,
        require_spec_unit_in_gate=spec_gate,
        steal_radar=steal_radar,
        steal_radar_warnings=[*steal_warnings, *blb_warnings],
        below_lower_bound_broadcast=blb_broadcast,
        below_lower_bound_daily_public_cap=blb_cap,
        brand_deal_cooldown_minutes=brand_cooldown_minutes,
        brand_deal_cooldown_warnings=brand_cooldown_warnings,
        relative_anomaly_ratio=relative_anomaly_ratio,
        relative_anomaly_warnings=relative_anomaly_warnings,
        wecom_cover_mode=wecom_cover_mode,
        wecom_cover_daily_cap=wecom_cover_daily_cap,
        wecom_cover_monthly_cap=wecom_cover_monthly_cap,
        wecom_cover_warnings=wecom_cover_warnings,
        global_product_exclusions=global_exclusions,
        global_product_exclusions_warnings=global_exclusion_warnings,
    )
    meta = {
        "present_keys": {str(k) for k in data.keys() if isinstance(k, str)},
        "unknown_top_keys": sorted(
            str(k) for k in data.keys() if not isinstance(k, str) or k not in KNOWN_RULE_KEYS
        ),
        "custom_present": "custom_categories" in data,
        "custom_non_mapping": bool(custom_meta.get("non_mapping")),
        "custom_raw_keys": sorted(str(k) for k in (custom_meta.get("raw_keys") or set())),
        "invalid_custom_keys": sorted(str(k) for k in (custom_meta.get("invalid_keys") or set())),
        "custom_warning_codes": {
            str(k): sorted(str(c) for c in (codes or set()))
            for k, codes in (custom_meta.get("warning_codes") or {}).items()
        },
        "custom_field_presence": {
            str(k): sorted(str(f) for f in (fields or set()))
            for k, fields in (custom_meta.get("field_presence") or {}).items()
        },
        "series_binding_errors": list(custom_meta.get("series_binding_errors") or []),
        "raw_dairy_import_only_present": "dairy_import_only" in data,
        "steal_mapping_present": bool(steal_meta.get("mapping_present")),
        "steal_non_mapping": bool(steal_meta.get("non_mapping")),
        "steal_present_keys": sorted(str(k) for k in (steal_meta.get("present_keys") or set())),
        "steal_unknown_keys": sorted(str(k) for k in (steal_meta.get("unknown_keys") or set())),
        "global_exclusions_present": "global_product_exclusions" in data,
        "global_exclusion_errors": list(global_exclusion_errors),
    }
    return rules, meta


def parse_rules_text(
    text: str, *, strict_types: bool = False
) -> tuple[RuleSet, dict[str, Any]]:
    """Parse one YAML text safely (duplicate-key aware) into RuleSet + metadata."""
    if not isinstance(text, str) or not text.strip():
        raise ValueError("规则文件为空（EmptyRules）")
    try:
        data = yaml.load(text, Loader=_UniqueKeyLoader)
    except yaml.YAMLError as exc:
        raise ValueError(_safe_yaml_error(exc)) from None
    if data is None:
        raise ValueError("规则文件为空或仅包含注释（EmptyRules）")
    if not isinstance(data, dict):
        raise ValueError("规则顶层必须是映射（mapping）")
    if not data:
        raise ValueError("规则文件为空映射（EmptyRules）")
    if not any(isinstance(k, str) and k in KNOWN_RULE_KEYS for k in data):
        raise ValueError("规则文件仅包含未知字段（UnknownFields）")
    if strict_types:
        _validate_critical_types(data)
    rules, meta = _rules_from_dict_with_meta(data)
    if strict_types and meta.get("series_binding_errors"):
        raise ValueError(
            "自定义品类 series_bindings 配置错误（类型/空值/重复键/未知键/缺少显式 import_only false 或白名单）"
        )
    if strict_types and meta.get("global_exclusion_errors"):
        raise ValueError(
            "全局商品排除配置错误（类型/空词/规范化重复/未知字段/无效绑定）"
        )
    return rules, meta


def load_rules_with_meta(path: str | os.PathLike[str]) -> tuple[RuleSet, dict[str, Any]]:
    rules_path = Path(path)
    try:
        text = rules_path.read_text(encoding="utf-8")
    except OSError as exc:
        raise ValueError(f"规则文件读取失败（{type(exc).__name__}）") from None
    return parse_rules_text(text)


def load_rules(path: str | os.PathLike[str]) -> RuleSet:
    """Load and validate rules YAML. Raises ValueError on malformed input."""
    rules, _meta = load_rules_with_meta(path)
    return rules


def summarize_rules(
    rules: RuleSet, *, warnings: list[str] | None = None, source: str = ""
) -> dict[str, Any]:
    """Sanitized structured summary (safe for logs/TG/healthz)."""
    custom_rules = valid_custom_categories(getattr(rules, "custom_categories", {}))
    builtin_set = set(CONTROLLED_CATEGORIES)
    custom_set = set(custom_rules.keys())
    valid = builtin_set | custom_set
    disabled = {
        str(item).strip()
        for item in (getattr(rules, "disabled_categories", []) or [])
        if str(item).strip() in valid
    }
    builtin_enabled = len(builtin_set - disabled)
    custom_enabled = len(custom_set - disabled)
    whitelist_map = getattr(rules, "category_allowed_brands", {}) or {}
    whitelist_categories = sum(
        1
        for cat in valid
        if isinstance(whitelist_map.get(cat), (list, tuple)) and whitelist_map.get(cat)
        and any(str(x).strip() for x in whitelist_map.get(cat) or [])
    )
    radar = getattr(rules, "steal_radar", {}) or {}
    if not isinstance(radar, dict):
        radar = _default_steal_radar()
    warning_list = [str(w) for w in (warnings or []) if str(w).strip()]
    for key in (
        "brand_deal_cooldown_warnings", "wecom_cover_warnings",
        "relative_anomaly_warnings",
    ):
        for internal_warning in getattr(rules, key, []) or []:
            text = str(internal_warning or "").strip()
            if text and text not in warning_list:
                warning_list.append(text)
    cover_mode = str(getattr(rules, "wecom_cover_mode", "off") or "off")
    if cover_mode not in WECOM_COVER_MODES:
        cover_mode = "off"
    cover_daily = int(getattr(rules, "wecom_cover_daily_cap", 200) or 0)
    cover_monthly = int(getattr(rules, "wecom_cover_monthly_cap", 2600) or 0)
    summary_text = (
        f"内置启用 {builtin_enabled}/{len(builtin_set)}，"
        f"自定义 {custom_enabled}/{len(custom_set)}，停用 {len(disabled)}；"
        f"严格白名单={'开' if rules.strict_brand_whitelist else '关'}，"
        f"乳品仅进口={'开' if rules.dairy_import_only else '关'}；"
        f"白名单品类 {whitelist_categories}；门禁词 {len(rules.gate_blocklist)}；"
        f"别名键 {len(rules.brand_aliases)}；"
        f"规格门禁={'开' if getattr(rules, 'require_spec_unit_in_gate', False) else '关'}；"
        f"同品牌近价冷却={int(getattr(rules, 'brand_deal_cooldown_minutes', 0) or 0)}分钟；"
        f"WeCom封面={cover_mode}(日{cover_daily}/月{cover_monthly})；"
        f"大漏雷达={'开' if radar.get('enabled') else '关'}；"
        f"警告 {len(warning_list)}"
    )
    out: dict[str, Any] = {
        "ok": True,
        "source": source,
        "builtin_registered": len(builtin_set),
        "builtin_enabled": builtin_enabled,
        "custom_registered": len(custom_set),
        "custom_enabled": custom_enabled,
        "disabled_count": len(disabled),
        "strict_brand_whitelist": bool(rules.strict_brand_whitelist),
        "dairy_import_only": bool(rules.dairy_import_only),
        "whitelist_categories": whitelist_categories,
        "gate_words": len(rules.gate_blocklist),
        "alias_keys": len(rules.brand_aliases),
        "require_spec_unit_in_gate": bool(getattr(rules, "require_spec_unit_in_gate", False)),
        "require_spec_unit": bool(getattr(rules, "require_spec_unit_in_gate", False)),
        "steal_radar_enabled": bool(radar.get("enabled", False)),
        "steal_radar_webhook_enabled": bool(radar.get("webhook_enabled", True)),
        "steal_radar_broadcast_tg": bool(radar.get("broadcast_tg", False)),
        "steal_radar_broadcast_wecom": bool(radar.get("broadcast_wecom", False)),
        "below_lower_bound_broadcast": bool(getattr(rules, "below_lower_bound_broadcast", False)),
        "below_lower_bound_daily_public_cap": int(
            getattr(rules, "below_lower_bound_daily_public_cap", 3) or 0
        ),
        "brand_deal_cooldown_minutes": int(
            getattr(rules, "brand_deal_cooldown_minutes", 0) or 0
        ),
        "relative_anomaly_ratio": float(
            getattr(rules, "relative_anomaly_ratio", 0.0) or 0.0
        ),
        "wecom_cover_mode": cover_mode,
        "wecom_cover_daily_cap": cover_daily,
        "wecom_cover_monthly_cap": cover_monthly,
        "wecom_cover_warnings_total": len(getattr(rules, "wecom_cover_warnings", []) or []),
        "steal_radar_warnings_total": len(getattr(rules, "steal_radar_warnings", []) or []),
        "warnings_total": len(warning_list),
        "warnings": warning_list,
        "summary": summary_text,
    }
    return out
