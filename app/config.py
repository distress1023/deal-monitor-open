"""Configuration loading for deal-monitor.

Reads environment variables (optionally seeded from a local .env file) and the
YAML rules file. Keeps everything stdlib + PyYAML so the runtime stays tiny.
"""
from __future__ import annotations

import logging
import math
import os
import re
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

import yaml

logger = logging.getLogger("deal_monitor.config")

BASE_DIR = Path(__file__).resolve().parent.parent
DEFAULT_RULES_EXAMPLE = BASE_DIR / "config" / "rules.example.yaml"
PLACEHOLDER_WEBHOOK_TOKEN = "replace-with-random-secret"

DEFAULT_WECOM_PROXY_URL = "https://qyapi.weixin.qq.com"
WECOM_MAX_USERS = 1000
WECOM_USER_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9._@-]{0,63}")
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
        self.wecom_proxy_url = proxy
        self._wecom_errors = tuple(errors)
        self._wecom_proxy_custom = bool(proxy_custom)
        self._wecom_any_input = bool(
            (isinstance(raw_corp, str) and raw_corp != "")
            or (raw_agent not in (None, ""))
            or (isinstance(raw_secret, str) and raw_secret != "")
            or (isinstance(raw_users, str) and raw_users != "")
            or (isinstance(raw_users, (list, tuple)) and len(raw_users) > 0)
            or (isinstance(raw_proxy, str) and raw_proxy != "")
        )

    @property
    def wecom_configured(self) -> bool:
        return bool(
            self.wecom_corp_id
            and self.wecom_agent_id is not None
            and self.wecom_secret
            and self.wecom_to_users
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
        if not self.wecom_to_users:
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
    # v1.1.8: pure milk / yogurt strict original-import-only mode (default off; production rules may enable true)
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

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "RuleSet":
        if not isinstance(data, dict):
            raise ValueError("rules.yaml 顶层必须是映射（mapping）")
        negation = _clean_str_list(data.get("negation_prefixes"))
        raw_dairy = data.get("dairy_import_only", False)
        if isinstance(raw_dairy, bool):
            dairy_only = raw_dairy
        else:
            dairy_only = str(raw_dairy or "").strip().lower() in {"1", "true", "yes", "on", "y"}
        raw_strict = data.get("strict_brand_whitelist", False)
        if isinstance(raw_strict, bool):
            strict_whitelist = raw_strict
        else:
            strict_whitelist = str(raw_strict or "").strip().lower() in {"1", "true", "yes", "on", "y"}
        return cls(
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
            category_allowed_brands=_clean_str_list_map(data.get("category_allowed_brands")),
            category_blocked_terms=_clean_str_list_map(data.get("category_blocked_terms")),
            kitchen_paper_allowed_brands=_clean_str_list(data.get("kitchen_paper_allowed_brands")),
            strict_brand_whitelist=strict_whitelist,
        )


def load_rules(path: str | os.PathLike[str]) -> RuleSet:
    """Load and validate rules YAML. Raises ValueError on malformed input."""
    rules_path = Path(path)
    try:
        text = rules_path.read_text(encoding="utf-8")
    except OSError as exc:
        raise ValueError(f"无法读取规则文件 {rules_path}: {exc}") from exc
    try:
        data = yaml.safe_load(text)
    except yaml.YAMLError as exc:
        raise ValueError(f"规则文件 {rules_path} YAML 解析失败: {exc}") from exc
    if data is None:
        data = {}
    return RuleSet.from_dict(data)
