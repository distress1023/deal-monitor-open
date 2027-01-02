"""v1.1.10 Enterprise WeChat (WeCom) self-built app outbound notifications.

This module is intentionally independent from Telegram rendering:
  * Public cards are rebuilt from public snapshot fields only (never TG HTML,
    keyboards, personal comparisons, history-low labels, callbacks or hints).
  * Only HTTPS public links/images, 128/512 UTF-8 byte limits, plain text only.
  * Outbound only: GET /cgi-bin/gettoken + POST /cgi-bin/message/send.
  * Secrets/tokens are never logged, rendered in repr, or written to queue rows.
  * Error strings contain only fixed reasons, numeric codes, counts and task ids.
"""
from __future__ import annotations

import asyncio
import hashlib
import html as html_lib
import inspect
import ipaddress
import json
import logging
import math
import re
import time
import unicodedata
from dataclasses import dataclass, field
from datetime import timezone
from email.utils import parsedate_to_datetime
from typing import Any, Awaitable, Callable, Iterable
from urllib.parse import parse_qsl, quote, quote_plus, unquote, urlsplit, urlunsplit

import httpx

from app.config import (
    DEFAULT_WECOM_PROXY_URL,
    Settings,
    WECOM_MAX_USERS,
    WECOM_PARTY_RE,
    WECOM_USER_RE,
    parse_wecom_to_parties,
    parse_wecom_to_users,
)
from app.deal_validation import strip_empty_buy_step_stubs
from app.media_fetcher import (
    ALLOWED_IMAGE_TYPES as _WECOM_IMAGE_TYPES,
    _all_public_ips,
    _resolve_host_ips,
    detect_image_type as _detect_image_type,
    is_guangdiu_tutorial_image,
    validate_buy_url,
)
from app.url_upgrade import (
    is_trusted_official_article_upgrade,
    upgrade_trusted_official_https,
)
from app.wecom_poster import (
    PendingCoverBytesStore,
    WeComCoverRuntime,
    WeComCoverUrlCache,
    build_wecom_poster_spec,
    validate_wecom_poster_spec,
    render_wecom_poster,
)

logger = logging.getLogger("deal_monitor.wecom")

WECOM_FORMAT_VERSION = "1"
WECOM_PRODUCT_KINDS = frozenset({"hot", "normal", "price_drop", "spec_warning"})
WECOM_PRODUCT_QUEUE_KINDS = frozenset(f"wecom:{k}" for k in WECOM_PRODUCT_KINDS)
WECOM_WATCH_KIND = "wecom:watch_alert"
WECOM_STEAL_KIND = "wecom:steal_alert"
WECOM_QUEUE_KINDS = frozenset(
    WECOM_PRODUCT_QUEUE_KINDS | {WECOM_WATCH_KIND, WECOM_STEAL_KIND}
)
WECOM_TITLE_MAX_BYTES = 128
WECOM_DESC_MAX_BYTES = 512
WECOM_URL_MAX_BYTES = 2048
WECOM_IMAGE_PROXY_HOSTS = frozenset(
    {"img01.sogoucdn.com", "img02.sogoucdn.com", "img03.sogoucdn.com", "img04.sogoucdn.com"}
)
WECOM_WEBHOOK_DIRECT_IMAGE_HOSTS = frozenset({"l.guangdiu.com"})
WECOM_UPLOAD_IMAGE_PATH = "/cgi-bin/media/uploadimg"
WECOM_COVER_CORP_FINGERPRINT_LEN = 24
WECOM_COVER_MAX_UPLOAD_BYTES = 2 * 1024 * 1024
WECOM_COVER_MIN_UPLOAD_BYTES = 5
WECOM_COVER_VERIFY_MAX_BYTES = 64 * 1024
WECOM_HOSTED_COVER_HOSTS = ("wework.qpic.cn", "p.qpic.cn")
WECOM_IMAGE_VERIFY_TIMEOUT_SECONDS = 2.0
WECOM_RETRY_DELAYS: tuple[int, ...] = (60, 180, 300)
WECOM_MAX_QUEUE_TTL = 7200
WECOM_DUPLICATE_CHECK_INTERVAL = 7200
WECOM_MAX_UNKNOWN_RETRIES = 3
WECOM_TOKEN_REFRESH_LEAD_MAX = 300.0
WECOM_PERMANENT_CODES = frozenset(
    {
        40001, 40003, 40013, 40031, 40035, 40056, 40058, 45002, 45008,
        48001, 48002, 60011, 60020, 60021, 60111, 81013, 82001, 82004,
        301002,
    }
)
WECOM_RETRY_CODES = frozenset({-1, 45009, 45033})
WECOM_TOKEN_EXPIRED_CODES = frozenset({40014, 42001})
WECOM_SECRET_INVALID_CODE = 40001
WECOM_INVALID_USER_SPLIT_RE = re.compile(r"[|,;]+")
WECOM_BAD_QUERY_KEY_RE = re.compile(
    r"(?:^|[_-])(?:token|secret|signature|sign|sig|auth|authorization|credential|"
    r"credentials|password|passwd|pwd|session|sessionid|ticket|apikey|api_key|"
    r"accesskey|access_key|key|openid|unionid|userid|user_id)(?:$|[_-])",
    re.IGNORECASE,
)
WECOM_REDIRECT_KEYS = frozenset(
    {
        "url", "u", "to", "target", "redirect", "redirect_uri", "redirect_url",
        "next", "return", "returnurl", "return_url", "goto", "jump", "link",
        "href", "continue", "callback",
    }
)
_WECOM_PRIVATE_SUFFIXES = (
    "localhost", "local", "internal", "lan", "home", "home.arpa",
    "localdomain", "intranet", "corp", "private",
)
_HOST_LABEL_RE = re.compile(
    r"^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?"
    r"(?:\.[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?)+$"
)
_REGISTERED_SECRETS: set[str] = set()
_SENSITIVE_QUERY_RE = re.compile(
    r"(?i)\b(secret|corpsecret|access_token|token|password|passwd)=([^&\s\"'<>]+)"
)
_SENSITIVE_JSON_RE = re.compile(
    r'(?i)("(?:secret|corpsecret|access_token|token|password|passwd)"\s*:\s*")([^"]*)(")'
)
_SENSITIVE_JSON_SINGLE_RE = re.compile(
    r"(?i)('(?:secret|corpsecret|access_token|token|password|passwd)'\s*:\s*')([^']*)(')"
)


# ---------------------------------------------------------------------------
# Secret registration + log redaction (formatter fallback for tracebacks)
# ---------------------------------------------------------------------------
def register_wecom_secret(value: Any) -> None:
    """Register a secret/token value for redaction in formatted logs."""
    if isinstance(value, str) and value and len(value) >= 4:
        _REGISTERED_SECRETS.add(value)


def _iter_secret_values(secrets: Any) -> list[str]:
    values: list[str] = []
    if secrets is None:
        return values
    if isinstance(secrets, str):
        secrets = [secrets]
    elif isinstance(secrets, dict):
        secrets = list(secrets.values())
    try:
        for item in secrets:
            if isinstance(item, str) and item:
                values.append(item)
    except TypeError:
        pass
    return values


def redact_wecom_secrets(text: Any, secrets: Any = None, *, secret: Any = None) -> str:
    """Redact raw/encoded secret variants and credential query params from a string."""
    result = str(text)
    candidates = set(_iter_secret_values(secrets))
    if secret is not None:
        candidates.update(_iter_secret_values(secret))
    candidates.update(_REGISTERED_SECRETS)
    variants: set[str] = set()
    for item in candidates:
        if not item:
            continue
        variants.add(item)
        try:
            quoted = quote(item, safe="")
            variants.add(quoted)
            variants.add(re.sub(r"%[0-9A-F]{2}", lambda m: m.group(0).lower(), quoted))
            variants.add(quote_plus(item))
            variants.add(json.dumps(item, ensure_ascii=False)[1:-1])
        except Exception:
            pass
    for variant in sorted((v for v in variants if v), key=len, reverse=True):
        result = result.replace(variant, "***")
    result = _SENSITIVE_QUERY_RE.sub(lambda m: f"{m.group(1)}=***", result)
    result = _SENSITIVE_JSON_RE.sub(lambda m: f"{m.group(1)}***{m.group(3)}", result)
    result = _SENSITIVE_JSON_SINGLE_RE.sub(lambda m: f"{m.group(1)}***{m.group(3)}", result)
    return result


class RedactingFormatter(logging.Formatter):
    """Formatter that redacts WeCom secrets from message + traceback output."""

    def format(self, record: logging.LogRecord) -> str:  # pragma: no cover - trivial
        return redact_wecom_secrets(super().format(record))


# ---------------------------------------------------------------------------
# Config summary / binding / outlet gates
# ---------------------------------------------------------------------------
def wecom_binding_fingerprint(corp_id: Any, agent_id: Any) -> str:
    """Non-sensitive binding fingerprint from normalized CorpID + AgentID."""
    corp = str(corp_id or "").strip().casefold()
    try:
        agent = int(agent_id)
    except (TypeError, ValueError):
        agent = 0
    digest = hashlib.sha256(f"{corp}|{agent}".encode("utf-8")).hexdigest()[:32]
    return f"v1:{digest}"


def wecom_corp_fingerprint(corp_id: Any) -> str:
    """Enterprise-only fingerprint (normalized corp id, sha256 first 24 hex, no agent)."""
    corp = str(corp_id or "").strip().casefold()
    return hashlib.sha256(corp.encode("utf-8")).hexdigest()[:WECOM_COVER_CORP_FINGERPRINT_LEN]


def wecom_status(settings: Any, *, client_available: bool | None = None) -> dict[str, Any]:
    """Sanitized health/status summary (no corp id, agent id, proxy URL, secret)."""
    configured = bool(getattr(settings, "wecom_configured", False))
    partially = bool(getattr(settings, "wecom_partially_configured", False))
    dry_run = bool(getattr(settings, "dry_run", True))
    ready = bool(configured and client_available)
    allowed = bool(ready and not dry_run)
    users = getattr(settings, "wecom_to_users", ()) or ()
    parties = getattr(settings, "wecom_to_parties", ()) or ()
    recipients = 0
    try:
        if isinstance(users, (tuple, list)):
            recipients += len(users)
        if isinstance(parties, (tuple, list)):
            recipients += len(parties)
    except TypeError:
        recipients = 0
    custom_proxy = bool(getattr(settings, "wecom_proxy_custom", False))
    if not configured:
        reason = (
            str(getattr(settings, "wecom_config_error", "") or "config_incomplete")
            if partially
            else "not_configured"
        )
    elif not ready:
        reason = "client_unavailable"
    elif dry_run:
        reason = "dry_run"
    else:
        reason = "ok"
    return {
        "configured": configured,
        "partially_configured": partially,
        "ready": ready,
        "allowed": allowed,
        "recipients": int(recipients),
        "custom_proxy": custom_proxy,
        "reason": reason,
    }


def wecom_allowed_to_send(settings: Any, client: Any = None) -> bool:
    return bool(wecom_status(settings, client_available=client is not None)["allowed"])


def watch_outlet_context(settings: Any, client: Any = None) -> dict[str, Any] | None:
    """Return frozen outlet context only when WB flag + complete live config are on."""
    if not bool(getattr(settings, "watch_broadcast_enabled", False)):
        return None
    if not bool(getattr(settings, "tg_enabled", False)):
        return None
    if not wecom_allowed_to_send(settings, client):
        return None
    return {
        "to_users": list(getattr(settings, "wecom_to_users", ()) or ()),
        "to_parties": list(getattr(settings, "wecom_to_parties", ()) or ()),
        "binding": wecom_binding_fingerprint(
            getattr(settings, "wecom_corp_id", ""), getattr(settings, "wecom_agent_id", None)
        ),
    }


def steal_wecom_context(
    settings: Any, client: Any = None, enabled: bool = True
) -> dict[str, Any] | None:
    """Independent steal-radar WeCom context (NOT tied to WATCH_BROADCAST_ENABLED)."""
    if not bool(enabled):
        return None
    if not bool(getattr(settings, "tg_enabled", False)):
        return None
    if client is not None:
        if not wecom_allowed_to_send(settings, client):
            return None
    else:
        # Independent context helper may be called without a live client (e.g. tests
        # or startup preview); require complete configured + non-dry-run settings.
        if not bool(getattr(settings, "wecom_configured", False)):
            return None
        if bool(getattr(settings, "dry_run", True)):
            return None
    return {
        "to_users": list(getattr(settings, "wecom_to_users", ()) or ()),
        "to_parties": list(getattr(settings, "wecom_to_parties", ()) or ()),
        "binding": wecom_binding_fingerprint(
            getattr(settings, "wecom_corp_id", ""), getattr(settings, "wecom_agent_id", None)
        ),
    }


# ---------------------------------------------------------------------------
# Public URL validation + plain text layout
# ---------------------------------------------------------------------------
def validate_wecom_url(url: Any) -> str | None:
    """Validate a public HTTPS link for WeCom cards (no fetch, no truncation)."""
    if not isinstance(url, str) or not url:
        return None
    if len(url.encode("utf-8")) > WECOM_URL_MAX_BYTES:
        return None
    if any(ord(ch) <= 32 or ch.isspace() or ord(ch) == 127 for ch in url):
        return None
    if "\\" in url or "#" in url:
        return None
    try:
        parts = urlsplit(url)
    except ValueError:
        return None
    if parts.scheme.lower() != "https":
        return None
    if not parts.netloc or "@" in parts.netloc:
        return None
    if parts.username is not None or parts.password is not None:
        return None
    try:
        port = parts.port
    except ValueError:
        return None
    if port not in (None, 443):
        return None
    host = (parts.hostname or "").rstrip(".").lower()
    if not host or "%" in host:
        return None
    try:
        ipaddress.ip_address(host)
        return None
    except ValueError:
        pass
    if ":" in host:
        return None
    if not _HOST_LABEL_RE.fullmatch(host):
        return None
    for suffix in _WECOM_PRIVATE_SUFFIXES:
        if host == suffix or host.endswith("." + suffix):
            return None
    path = parts.path or ""
    if not path or path == "/":
        return None
    if ".." in path.split("/"):
        return None
    for key, value in parse_qsl(parts.query, keep_blank_values=True):
        low_key = str(key).strip().lower()
        if WECOM_BAD_QUERY_KEY_RE.search(low_key):
            return None
        if low_key in WECOM_REDIRECT_KEYS:
            decoded = unquote(str(value or "")).strip().lower()
            if decoded.startswith(("http://", "https://", "//")) or "://" in decoded:
                return None
    netloc = host if port in (None, 443) else f"{host}:{port}"
    return urlunsplit(("https", netloc, path, parts.query, ""))


_IMAGE_BAD_PERCENT_RE = re.compile(r"%(?![0-9A-Fa-f]{2})")
_IMAGE_EXT_RE = re.compile(r"\.(?:jpg|jpeg|png|webp)$", re.IGNORECASE)
_IMAGE_ANY_EXT_RE = re.compile(r"\.[a-z0-9]{2,5}$", re.IGNORECASE)


def _image_base_parts(url: Any) -> tuple[Any, str] | None:
    """Strict HTTPS framing shared by image URL validation (no network)."""
    if not isinstance(url, str) or not url:
        return None
    try:
        encoded = url.encode("utf-8")
    except UnicodeEncodeError:
        return None
    if len(encoded) > WECOM_URL_MAX_BYTES:
        return None
    if url != url.strip():
        return None
    if "\\" in url or "#" in url:
        return None
    for ch in url:
        code = ord(ch)
        if code <= 32 or code == 127 or ch.isspace():
            return None
        if unicodedata.category(ch) in {"Cc", "Cf", "Cs"}:
            return None
    try:
        parts = urlsplit(url)
    except ValueError:
        return None
    if parts.scheme.lower() != "https":
        return None
    if not parts.netloc or "@" in parts.netloc:
        return None
    if parts.username is not None or parts.password is not None:
        return None
    try:
        port = parts.port
    except ValueError:
        return None
    if port not in (None, 443):
        return None
    host = parts.hostname or ""
    if not host or host.endswith(".") or "%" in host:
        return None
    try:
        ipaddress.ip_address(host)
        return None
    except ValueError:
        pass
    if not _HOST_LABEL_RE.fullmatch(host):
        return None
    for suffix in _WECOM_PRIVATE_SUFFIXES:
        if host == suffix or host.endswith("." + suffix):
            return None
    return parts, host


def _image_path_is_safe(raw_path: str) -> bool:
    if not raw_path or raw_path in {"/", "//"} or not raw_path.startswith("/"):
        return False
    if _IMAGE_BAD_PERCENT_RE.search(raw_path):
        return False
    for segment in raw_path.split("/"):
        decoded = segment
        for _ in range(2):
            nxt = unquote(decoded)
            if nxt == decoded:
                break
            decoded = nxt
        if "/" in decoded or "\\" in decoded:
            return False
        if decoded.strip() in {".", ".."}:
            return False
    return True


def _image_path_extension_state(raw_path: str) -> str:
    """Classify the final path extension (query excluded, up to two decodes)."""
    first = str(raw_path or "")
    candidates = [first]
    current = first
    for _ in range(2):
        decoded = unquote(current)
        if decoded == current:
            break
        candidates.append(decoded)
        current = decoded
    has_allowed = False
    has_unsupported = False
    for candidate in candidates:
        leaf = candidate.rstrip("/").rsplit("/", 1)[-1]
        if _IMAGE_EXT_RE.search(leaf):
            has_allowed = True
        elif _IMAGE_ANY_EXT_RE.search(leaf):
            has_unsupported = True
    if has_unsupported:
        return "unsupported"
    if has_allowed:
        return "allowed"
    return "none"


def _image_path_has_unsupported_extension(raw_path: str) -> bool:
    return _image_path_extension_state(raw_path) == "unsupported"


def _image_key_variants(raw_key: str) -> list[str]:
    base = unicodedata.normalize("NFKC", str(raw_key)).strip().lower()
    variants = [base]
    cur = base
    for _ in range(2):
        if "%" not in cur:
            break
        nxt = unquote(cur)
        if nxt == cur:
            break
        variants.append(nxt)
        cur = nxt
    return variants


def _image_query_reject_keys(raw_query: str, *, allow_single_url: bool = False) -> bool:
    """Return True when query is malformed or has sensitive/redirect keys."""
    if not raw_query:
        return False
    if _IMAGE_BAD_PERCENT_RE.search(raw_query):
        return True
    try:
        pairs = parse_qsl(raw_query, keep_blank_values=True)
    except Exception:
        return True
    url_values: list[str] = []
    for raw_key, raw_value in pairs:
        key_variants = _image_key_variants(str(raw_key))
        key = key_variants[0]
        compact = re.sub(r"\s+", "", key)
        # parse_qsl already decoded one layer; any leftover % means double encoding.
        if "%" in key:
            return True
        looks_like_url_key = (
            key == "url"
            or compact == "url"
            or any(variant == "url" for variant in key_variants[1:])
        )
        if looks_like_url_key:
            if not allow_single_url or key != "url":
                return True
            value = str(raw_value or "")
            if not value.strip():
                return True
            url_values.append(value)
            continue
        for variant in key_variants:
            variant_compact = re.sub(r"\s+", "", variant)
            if variant in WECOM_REDIRECT_KEYS or variant_compact in WECOM_REDIRECT_KEYS:
                return True
            if WECOM_BAD_QUERY_KEY_RE.search(variant) or WECOM_BAD_QUERY_KEY_RE.search(variant_compact):
                return True
    if allow_single_url and len(url_values) != 1:
        return True
    return False


def _is_zdm_image_host(host: str) -> bool:
    return host == "zdmimg.com" or host.endswith(".zdmimg.com")


def unwrap_trusted_wecom_image_url(url: Any) -> str | None:
    """Validate an image URL and unwrap one allowed Sogou proxy layer (no network).

    Returns the final trusted direct URL (zdmimg.com for proxy input, or a validated
    direct URL). Never returns a Sogou proxy URL. Any malformed/unsafe/nested input
    returns None.
    """
    base = _image_base_parts(url)
    if base is None:
        return None
    parts, host = base
    raw = str(url)
    if _image_query_reject_keys(parts.query, allow_single_url=(host in WECOM_IMAGE_PROXY_HOSTS)):
        return None

    if host in WECOM_IMAGE_PROXY_HOSTS:
        if not _image_path_is_safe(parts.path or ""):
            return None
        pairs = parse_qsl(parts.query, keep_blank_values=True)
        url_values = [
            str(raw_value or "")
            for raw_key, raw_value in pairs
            if unicodedata.normalize("NFKC", str(raw_key)).strip().lower() == "url"
        ]
        if len(url_values) != 1 or not url_values[0].strip():
            return None
        inner = url_values[0]
        if "%25" in inner:
            # Reject double-encoded nested/chained inner values.
            return None
        inner_base = _image_base_parts(inner)
        if inner_base is None:
            return None
        inner_parts, inner_host = inner_base
        if not _is_zdm_image_host(inner_host):
            return None
        inner_path = inner_parts.path or ""
        if not _image_path_is_safe(inner_path):
            return None
        if _image_path_extension_state(inner_path) != "allowed":
            return None
        if _image_query_reject_keys(inner_parts.query, allow_single_url=False):
            return None
        validated = validate_wecom_url(inner)
        if not validated:
            return None
        # validate_wecom_url preserves host lower-case; ensure still trusted direct.
        try:
            vhost = (urlsplit(validated).hostname or "").lower()
        except ValueError:
            return None
        if not _is_zdm_image_host(vhost):
            return None
        if vhost == "sogoucdn.com" or vhost.endswith(".sogoucdn.com"):
            return None
        return validated

    if host == "sogoucdn.com" or host.endswith(".sogoucdn.com"):
        return None
    if not _image_path_is_safe(parts.path or ""):
        return None
    if _image_path_has_unsupported_extension(parts.path or ""):
        return None
    validated = validate_wecom_url(raw)
    return validated if validated else None


def wecom_webhook_direct_image_allowed(url: Any) -> bool:
    """Direct source allowlist for the new Webhook cover image path."""
    if not isinstance(url, str) or not url:
        return False
    try:
        parts = urlsplit(url)
    except ValueError:
        return False
    if parts.scheme.lower() != "https":
        return False
    if not parts.netloc or "@" in parts.netloc:
        return False
    if parts.username is not None or parts.password is not None:
        return False
    try:
        port = parts.port
    except ValueError:
        return False
    if port not in (None, 443):
        return False
    host = (parts.hostname or "").lower()
    if not host or host.endswith(".") or not _HOST_LABEL_RE.fullmatch(host):
        return False
    if not (parts.path or "").strip("/"):
        return False
    if is_guangdiu_tutorial_image(url):
        return False
    return (
        host in WECOM_WEBHOOK_DIRECT_IMAGE_HOSTS
        or _is_zdm_image_host(host)
        or host in {"360buyimg.com", "alicdn.com"}
        or host.endswith((".360buyimg.com", ".alicdn.com"))
    )


def validate_hosted_wecom_cover_url(url: Any) -> str | None:
    """Strict validator for WeCom uploaded-image hosted URLs (https only, pure)."""
    if not isinstance(url, str) or not url:
        return None
    if url != url.strip():
        return None
    if len(url.encode("utf-8", errors="ignore")) > WECOM_URL_MAX_BYTES:
        return None
    if "\\" in url or "#" in url:
        return None
    try:
        raw_parts = urlsplit(url)
    except ValueError:
        return None
    raw_host = raw_parts.hostname or ""
    if not raw_host or raw_host.endswith(".") or raw_host != raw_host.lower():
        # Hosts are normalized by validate_wecom_url, but a literal trailing dot is rejected.
        if raw_host.endswith(".") or not raw_host:
            return None
    if raw_parts.scheme.lower() != "https":
        return None
    if raw_parts.username is not None or raw_parts.password is not None or "@" in raw_parts.netloc:
        return None
    try:
        port = raw_parts.port
    except ValueError:
        return None
    if port not in (None, 443):
        return None
    validated = validate_wecom_url(url)
    if not validated:
        return None
    parts = urlsplit(validated)
    host = (parts.hostname or "").lower()
    if raw_host.rstrip(".").lower() != host:
        return None
    path = parts.path or ""
    if host == "wework.qpic.cn":
        prefix = "/wwpic3az/"
    elif host == "p.qpic.cn":
        prefix = "/pic_wework/"
    else:
        return None
    if not path.startswith(prefix):
        return None
    remainder = path[len(prefix):]
    if not remainder or not remainder.strip("/"):
        return None
    if "//" in path or not _image_path_is_safe(path):
        return None
    if _IMAGE_BAD_PERCENT_RE.search(path):
        return None
    for segment in path.split("/"):
        decoded = segment
        for _ in range(2):
            nxt = unquote(decoded)
            if nxt == decoded:
                break
            decoded = nxt
        if decoded.strip() in {".", ".."} or "/" in decoded or "\\" in decoded:
            return None
    if _image_query_reject_keys(parts.query, allow_single_url=False):
        return None
    for key, value in parse_qsl(parts.query, keep_blank_values=True):
        low_key = str(key or "").strip().lower()
        if WECOM_BAD_QUERY_KEY_RE.search(low_key):
            return None
        if low_key in WECOM_REDIRECT_KEYS:
            decoded = unquote(str(value or "")).strip().lower()
            if decoded.startswith(("http://", "https://", "//")) or "://" in decoded:
                return None
    return validated


def is_wecom_detail_image_collision(
    snapshot: Any, *urls: Any
) -> bool:
    """True when any candidate URL safely matches the snapshot detail image."""
    detail = _snapshot_get(snapshot, "detail_image_url")
    if not isinstance(detail, str) or not detail.strip():
        return False
    detail_variants = _image_url_variants(detail)
    if not detail_variants:
        return False
    for url in urls:
        if not isinstance(url, str) or not url.strip():
            continue
        if _image_url_variants(url) & detail_variants:
            return True
    return False


def image_dimensions_ok(image: Any) -> bool:
    """True when mime/width/height meet WeCom news cover pixel gates."""
    if image is None:
        return False
    mime = str(getattr(image, "mime", "") or "").strip().lower()
    if mime not in {"image/jpeg", "image/png", "image/webp"}:
        return False

    def _dim(value: Any) -> float | None:
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            return None
        try:
            number = float(value)
        except (TypeError, ValueError, OverflowError):
            return None
        if not math.isfinite(number) or number <= 0 or not number.is_integer():
            return None
        if number < 200:
            return None
        return number

    width = _dim(getattr(image, "width", None))
    height = _dim(getattr(image, "height", None))
    if width is None or height is None:
        return False
    ratio = width / height
    return 0.75 <= ratio <= 2.4


def _image_url_variants(value: Any) -> set[str]:
    if not isinstance(value, str) or not value.strip():
        return set()
    variants = {value}
    try:
        validated = validate_wecom_url(value)
        if validated:
            variants.add(validated)
    except Exception:
        pass
    try:
        unwrapped = unwrap_trusted_wecom_image_url(value)
        if unwrapped:
            variants.add(unwrapped)
    except Exception:
        pass
    return variants


def select_wecom_link(snapshot: Any) -> str | None:
    """Prefer validated buy_url, then verified public source_url."""
    get = (lambda k, d=None: snapshot.get(k, d)) if isinstance(snapshot, dict) else (
        lambda k, d=None: getattr(snapshot, k, d)
    )
    def _raw_clean(value: Any) -> bool:
        if not isinstance(value, str) or not value:
            return False
        if value.strip() != value or "\\" in value:
            return False
        return not any(ord(ch) <= 32 or ch.isspace() or ord(ch) == 127 for ch in value)

    # Below-lower-bound warning cards must link to the source page only, never buy.
    if (
        str(get("card_kind") or "").strip().lower() == "below_lower_bound"
        or str(get("tier") or "").strip().lower() == "below_lower_bound"
    ):
        buy_raw = None
    else:
        buy_raw = get("buy_url")
    if buy_raw:
        if not _raw_clean(buy_raw):
            buy = None
        else:
            buy = validate_buy_url(buy_raw)
        if buy:
            public = validate_wecom_url(buy)
            if public:
                return public
    source_raw = get("source_url")
    if source_raw:
        if not _raw_clean(source_raw):
            return None
        upgraded = upgrade_trusted_official_https(source_raw)
        if not isinstance(upgraded, str):
            return None
        if not is_trusted_official_article_upgrade(source_raw, upgraded):
            return None
        return validate_wecom_url(upgraded)
    return None


def _wecom_plain(value: Any) -> str:
    """Sanitize a single raw field (never an assembled multi-line description)."""
    text = html_lib.unescape(str(value or ""))
    text = re.sub(r"<[^>]{0,400}>", "", text)
    text = text.replace("<", "").replace(">", "")
    text = "".join(
        ch if (ord(ch) >= 32 and not ch.isspace()) else " "
        for ch in text
    )
    return re.sub(r"\s+", " ", text).strip()


def truncate_utf8(text: Any, max_bytes: int, *, ellipsis: str = "…") -> str:
    """Truncate plain text to <= max_bytes UTF-8 bytes (ellipsis counted)."""
    value = str(text or "")
    limit = max(0, int(max_bytes))
    if len(value.encode("utf-8")) <= limit:
        return value
    ell = ellipsis if len(ellipsis.encode("utf-8")) <= limit else ""
    budget = limit - len(ell.encode("utf-8"))
    if budget <= 0:
        return ell[:limit]
    out: list[str] = []
    used = 0
    for ch in value:
        size = len(ch.encode("utf-8"))
        if used + size > budget:
            break
        out.append(ch)
        used += size
    result = "".join(out).rstrip() + ell
    # Ensure byte cap even for unusual ellipsis/input.
    while len(result.encode("utf-8")) > limit and result:
        result = result[:-1]
    return result


def _obj_get(obj: Any, key: str, default: Any = None) -> Any:
    if isinstance(obj, dict):
        return obj.get(key, default)
    try:
        return getattr(obj, key, default)
    except Exception:
        return default


def _finite_float(value: Any) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return number if math.isfinite(number) else None


def _positive_finite(value: Any) -> float | None:
    number = _finite_float(value)
    if number is None or number <= 0:
        return None
    return number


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


def _unit_suffix(snapshot: Any) -> str:
    label = str(_snapshot_get(snapshot, "standard_unit_label") or "")
    if not label:
        label = str(_snapshot_get(snapshot, "partial_unit_suffix") or "")
    if label.startswith("元/"):
        label = label[2:]
    label = label.lstrip("/")
    return _wecom_plain(label)


def _format_unit_price(snapshot: Any) -> str:
    price_raw = _snapshot_get(snapshot, "effective_unit_price")
    label = str(_snapshot_get(snapshot, "standard_unit_label") or "")
    if price_raw is None:
        price_raw = _snapshot_get(snapshot, "partial_unit_price")
        label = str(_snapshot_get(snapshot, "partial_unit_suffix") or label)
    numeric = _positive_finite(price_raw)
    if numeric is None:
        return ""
    suffix = label.strip()
    if suffix.startswith("元/"):
        suffix = suffix[2:]
    suffix = _wecom_plain(suffix.lstrip("/"))
    price_text = f"¥{numeric:.2f}"
    return f"{price_text}/{suffix}" if suffix else price_text


def _snapshot_get(snapshot: Any, key: str, default: Any = None) -> Any:
    if isinstance(snapshot, dict):
        return snapshot.get(key, default)
    return getattr(snapshot, key, default)


def _risk_flags(snapshot: Any) -> list[str]:
    raw = _snapshot_get(snapshot, "risk_flags_json")
    if isinstance(raw, str) and raw.strip():
        try:
            parsed = json.loads(raw)
            if isinstance(parsed, list):
                return [str(x) for x in parsed]
        except (TypeError, ValueError):
            pass
    elif isinstance(raw, (list, tuple)):
        return [str(x) for x in raw]
    return []


_WECOM_TITLE_BADGES = {
    "hot": "🔥 囤货刚需",
    "normal": "🟢 日常好价",
    "price_drop": "🟢 降价提醒",
    "spec_warning": "⚠️ 规格不全",
}
_WECOM_PLATFORM_MAX_BYTES = 36
_WECOM_SPEC_MAX_BYTES = 96
_WECOM_REBATE_TEXT_MAX_BYTES = 48
_WECOM_REGION_MAX_BYTES = 100
_WECOM_BUY_PREFIX = "▸ 怎么买："
_WECOM_BUY_PREFIX_BYTES = len(_WECOM_BUY_PREFIX.encode("utf-8"))
_WECOM_LINE5_MIN_BODY_BYTES = 9


def _is_below_lower_bound(snapshot: Any) -> bool:
    return (
        str(_snapshot_get(snapshot, "card_kind") or "").strip().lower() == "below_lower_bound"
        or str(_snapshot_get(snapshot, "tier") or "").strip().lower() == "below_lower_bound"
    )


def _normalize_product_kind(snapshot: Any, kind: str | None = None) -> str | None:
    """Normalize product WeCom kind; price_reference is always strictly excluded."""
    card_kind = str(_snapshot_get(snapshot, "card_kind") or "").strip().lower()
    if card_kind == "price_reference":
        return None
    tier = str(_snapshot_get(snapshot, "tier") or "").strip().lower()
    explicit = str(kind or "").strip().lower()
    if _is_below_lower_bound(snapshot):
        return "spec_warning"
    if explicit == "spec" or card_kind == "spec_warning" or tier in {"spec", "spec_warning"}:
        return "spec_warning"
    if explicit in WECOM_PRODUCT_KINDS:
        return explicit
    if tier in WECOM_PRODUCT_KINDS:
        return tier
    if card_kind in WECOM_PRODUCT_KINDS:
        return card_kind
    return None


def _product_title(snapshot: Any, kind: str | None, name: str, price_text: str) -> str:
    if _is_below_lower_bound(snapshot):
        raw = f"⚠️ 疑似神漏｜请核对单位｜{name or '好价商品'}"
    else:
        badge = _WECOM_TITLE_BADGES.get(str(kind or ""))
        if badge:
            raw = f"{badge}｜{name or '好价商品'}"
        else:
            raw = " ".join(p for p in (price_text, name) if p) or name or "好价商品"
    return truncate_utf8(raw, WECOM_TITLE_MAX_BYTES)


def _desc_line1(snapshot: Any) -> str | None:
    platform = truncate_utf8(
        _wecom_plain(_snapshot_get(snapshot, "platform") or ""),
        _WECOM_PLATFORM_MAX_BYTES,
    )
    spec = truncate_utf8(
        _wecom_plain(
            _snapshot_get(snapshot, "spec_summary")
            or _snapshot_get(snapshot, "partial_spec_text")
            or ""
        ),
        _WECOM_SPEC_MAX_BYTES,
    )
    parts = [p for p in (platform, spec) if p]
    return " · ".join(parts) if parts else None


def _desc_line2(snapshot: Any, kind: str | None) -> str | None:
    if _is_below_lower_bound(snapshot):
        price = _positive_finite(_snapshot_get(snapshot, "partial_unit_price"))
        suffix = _unit_suffix(snapshot)
        if price is not None:
            return f"折算约 ¥{price:.2f}/{suffix} · 低于安全下限"
        return "价格待核对 · 低于安全下限"
    if kind == "spec_warning":
        return None
    cash = _finite_float(_snapshot_get(snapshot, "cash_total_cents"))
    rebate = _finite_float(_snapshot_get(snapshot, "rebate_cash_cents"))
    eff_total = _finite_float(_snapshot_get(snapshot, "effective_total_cents"))
    eff_unit = _finite_float(_snapshot_get(snapshot, "effective_unit_price"))
    has_cash = cash is not None and cash > 0
    has_rebate = rebate is not None and rebate > 0
    has_eff_total = eff_total is not None and eff_total > 0
    has_eff_unit = eff_unit is not None and eff_unit > 0
    unit_price = _format_unit_price(snapshot)
    memory = _json_dict(_snapshot_get(snapshot, "memory_compare_json"))

    # No-weight price_drop memory-only quote: no total / effective unit fields.
    if kind == "price_drop" and not (has_cash or has_eff_total or has_eff_unit):
        current = _positive_finite((memory or {}).get("current_price_cents"))
        if current is not None:
            return f"本次 ¥{current / 100:.2f}"

    price_already_after = bool(_snapshot_get(snapshot, "price_already_after_rebate"))
    if has_cash and has_rebate and not price_already_after:
        eff = eff_total if has_eff_total else (cash - rebate if cash > rebate else None)
        if eff is not None and eff > 0:
            line = (
                f"券后实付 ¥{cash / 100:.2f}，返 ¥{rebate / 100:.2f} "
                f"→ 折合 ¥{eff / 100:.2f}"
            )
            if unit_price:
                line += f"（约 {unit_price}）"
            return line

    pay = cash if has_cash else (eff_total if has_eff_total else None)
    if pay is not None and pay > 0:
        line = f"券后实付 ¥{pay / 100:.2f}"
        if unit_price:
            line += f"（约 {unit_price}）"
        points = truncate_utf8(
            _wecom_plain(_snapshot_get(snapshot, "rebate_points_text") or ""),
            _WECOM_REBATE_TEXT_MAX_BYTES,
        )
        if points and points.lower() not in {"无", "none", "0"}:
            line += f"｜另返{points}"
        desc = truncate_utf8(
            _wecom_plain(_snapshot_get(snapshot, "rebate_desc") or ""),
            _WECOM_REBATE_TEXT_MAX_BYTES,
        )
        if desc and desc.lower() not in {"无", "none", "0"} and desc not in line:
            line += f"｜{desc}"
        return line

    if unit_price:
        return f"单价参考 {unit_price}"
    return None


def _desc_line3(snapshot: Any, kind: str | None, benchmark: Any = None) -> str | None:
    if _is_below_lower_bound(snapshot):
        return None
    suffix = _unit_suffix(snapshot)
    suffix_text = f"/{suffix}" if suffix else ""

    memory = _json_dict(_snapshot_get(snapshot, "memory_compare_json"))
    if kind == "price_drop" and memory:
        prev = _positive_finite(memory.get("previous_price_cents"))
        saved = _positive_finite(memory.get("saved_cents"))
        if prev is not None and saved is not None:
            return (
                f"▸ 参考：同款上次见过 ¥{prev / 100:.2f} "
                f"→ 少花 ¥{saved / 100:.2f}"
            )

    if benchmark is not None:
        local_days = _finite_float(_obj_get(benchmark, "local_days"))
        median = _obj_get(benchmark, "median_unit", None)
        if median is None:
            median = _obj_get(benchmark, "local_median_unit", None)
        if median is None:
            median = _obj_get(benchmark, "local_avg_unit", None)
        median_f = _positive_finite(median)
        if local_days is not None and local_days >= 3 and median_f is not None:
            return f"▸ 近期参考：近90天均价 ¥{median_f:.2f}{suffix_text}"

    cohort_days = _snapshot_get(snapshot, "cohort_days")
    cohort_median = _snapshot_get(snapshot, "cohort_median_unit")
    if cohort_days is None and benchmark is not None:
        cohort_days = _obj_get(benchmark, "cohort_days")
    if cohort_median is None and benchmark is not None:
        cohort_median = _obj_get(benchmark, "cohort_median_unit")
    cohort_days_f = _finite_float(cohort_days)
    cohort_med_f = _positive_finite(cohort_median)
    if cohort_days_f is not None and cohort_days_f >= 3 and cohort_med_f is not None:
        return f"▸ 同类参考：同品类近90天均价 ¥{cohort_med_f:.2f}{suffix_text}"

    cold = _snapshot_get(snapshot, "cold_baseline_unit")
    if cold is None and benchmark is not None:
        cold = _obj_get(benchmark, "cold_baseline_unit")
    cold_f = _positive_finite(cold)
    if cold_f is not None:
        return f"▸ 冷启动参考：低于品类常识好价线 ¥{cold_f:.2f}{suffix_text}（本地账本积累中）"
    return None


def _desc_line4(snapshot: Any, kind: str | None) -> str | None:
    warnings: list[str] = []
    risk = _risk_flags(snapshot)
    if any("调理" in flag or "拼接" in flag for flag in risk):
        warnings.append("⚠️ 调理拼接肉")
    if _snapshot_get(snapshot, "size_missing_warning"):
        warnings.append("⚠️ 原文未标抽纸尺寸，请点开确认大小")
    if _is_below_lower_bound(snapshot):
        warnings.append("请核对原文总价和规格，本条未计入历史行情")
    elif kind == "spec_warning":
        warnings.append("⚠️ 规格/到手价证据不足，请点开核对")
    region_text = truncate_utf8(
        _wecom_plain(_snapshot_get(snapshot, "region_text") or ""),
        _WECOM_REGION_MAX_BYTES,
    )
    if _snapshot_get(snapshot, "region_warning") and region_text:
        warnings.append(f"⚠️ 限区：{region_text}")
    return "\n".join(warnings) if warnings else None


def _desc_line5(snapshot: Any) -> str | None:
    # v1.1.22: finalized buy_steps_json is authoritative when present; keep
    # how_to_buy only as a fallback for legacy snapshots without step arrays.
    steps_raw = _snapshot_get(snapshot, "buy_steps_json")
    steps: list[str] = []
    parsed_steps: Any = None
    if isinstance(steps_raw, str) and steps_raw.strip():
        try:
            parsed_steps = json.loads(steps_raw)
        except (TypeError, ValueError):
            parsed_steps = None
    elif isinstance(steps_raw, (list, tuple)):
        parsed_steps = steps_raw
    if isinstance(parsed_steps, (list, tuple)):
        for step in parsed_steps:
            cleaned = strip_empty_buy_step_stubs(_wecom_plain(step))
            if cleaned:
                steps.append(cleaned)
    how = "；".join(steps) if steps else strip_empty_buy_step_stubs(
        _wecom_plain(_snapshot_get(snapshot, "how_to_buy") or "")
    )
    restrictions = _wecom_plain(_snapshot_get(snapshot, "purchase_restrictions") or "")
    parts: list[str] = []
    if restrictions:
        parts.append("参与条件：" + restrictions)
    if how:
        parts.append(_WECOM_BUY_PREFIX + how)
    if not parts:
        return None
    return "；".join(parts)


def _describe_product(
    snapshot: Any,
    *,
    kind: str | None = None,
    benchmark: Any = None,
) -> str:
    """Structured 5-line plain-text description with strict 512 UTF-8 byte budget.

    Warnings (Line 4) are reserved in full first; then budget priority is
    Line 2 -> Line 1 -> Line 3 -> Line 5 (newline separators count 1 byte each).
    Display order stays Line 1 -> Line 5. No _wecom_plain call on assembled lines.
    """
    candidates: dict[int, str | None] = {
        1: _desc_line1(snapshot),
        2: _desc_line2(snapshot, kind),
        3: _desc_line3(snapshot, kind, benchmark),
        4: _desc_line4(snapshot, kind),
        5: _desc_line5(snapshot),
    }
    entries: dict[int, str] = {}
    remaining = WECOM_DESC_MAX_BYTES

    line4 = candidates.get(4)
    if line4:
        line4_bytes = len(line4.encode("utf-8"))
        if line4_bytes <= WECOM_DESC_MAX_BYTES:
            entries[4] = line4
            remaining -= line4_bytes
        else:  # defensive; pre-truncated fields keep Line 4 far below the cap
            entries[4] = truncate_utf8(line4, WECOM_DESC_MAX_BYTES)
            remaining = 0

    def _add_plain_line(key: int, *, atomic: bool = False) -> None:
        nonlocal remaining
        text = candidates.get(key)
        if not text:
            return
        sep = 1 if entries else 0
        available = remaining - sep
        if available <= 0:
            return
        if atomic:
            # Cold-start reference must never be cut mid-amount/unit/parenthesis;
            # omit the whole optional line when the full text does not fit.
            if len(text.encode("utf-8")) > available:
                return
            line = text
        else:
            line = truncate_utf8(text, available)
        if not line:
            return
        entries[key] = line
        remaining -= sep + len(line.encode("utf-8"))

    for key in (2, 1, 3):
        line3_text = candidates.get(key) or ""
        _add_plain_line(
            key,
            atomic=(key == 3 and line3_text.startswith("▸ 冷启动参考：")),
        )

    line5 = candidates.get(5)
    if line5:
        sep = 1 if entries else 0
        available = remaining - sep
        body_budget = available - _WECOM_BUY_PREFIX_BYTES
        if body_budget >= _WECOM_LINE5_MIN_BODY_BYTES:
            body = (
                line5[len(_WECOM_BUY_PREFIX):]
                if line5.startswith(_WECOM_BUY_PREFIX)
                else line5
            )
            body_text = truncate_utf8(body, body_budget)
            if body_text and body_text != "…":
                line = _WECOM_BUY_PREFIX + body_text
                entries[5] = line
                remaining -= sep + len(line.encode("utf-8"))

    ordered = "\n".join(str(entries[k]) for k in (1, 2, 3, 4, 5) if k in entries)
    return ordered or "查看商品详情"


def _select_verified_wecom_picurl(
    snapshot: Any,
    *,
    trusted_product_image: Any,
    final_product_image: Any,
    allow_direct_fallback: bool,
    photo_enabled: bool,
) -> str | None:
    if not photo_enabled or trusted_product_image is None:
        return None
    if _is_below_lower_bound(snapshot):
        return None
    orig_url = getattr(trusted_product_image, "url", None)
    if not isinstance(orig_url, str) or not orig_url:
        return None
    snap_main = _snapshot_get(snapshot, "main_image_url") or ""
    snap_detail = _snapshot_get(snapshot, "detail_image_url") or ""
    if not isinstance(snap_main, str) or orig_url != snap_main:
        return None
    if not image_dimensions_ok(trusted_product_image):
        return None
    unwrapped_orig = unwrap_trusted_wecom_image_url(orig_url)
    if not unwrapped_orig:
        return None
    try:
        orig_host = (urlsplit(orig_url).hostname or "").lower()
    except ValueError:
        return None
    is_proxy = orig_host in WECOM_IMAGE_PROXY_HOSTS
    if final_product_image is None:
        if is_proxy or not allow_direct_fallback:
            return None
        final_obj = trusted_product_image
    else:
        final_obj = final_product_image
    if not image_dimensions_ok(final_obj):
        return None
    final_raw_url = getattr(final_obj, "url", None)
    if not isinstance(final_raw_url, str) or not final_raw_url:
        return None
    if is_proxy:
        # Proxy response metadata is never trusted; the final object must be
        # fetched/verified from the unwrapped direct URL and match it exactly.
        if final_obj is trusted_product_image:
            return None
        if final_raw_url != unwrapped_orig:
            return None
        final_validated = unwrap_trusted_wecom_image_url(final_raw_url)
        if not final_validated or final_validated != unwrapped_orig:
            return None
        picurl = final_validated
    else:
        if final_raw_url != orig_url:
            return None
        final_validated = unwrap_trusted_wecom_image_url(final_raw_url)
        if not final_validated or final_validated != unwrapped_orig:
            return None
        picurl = final_validated
    try:
        picurl = validate_wecom_url(picurl)
    except Exception:
        return None
    if not picurl:
        return None
    detail_variants = _image_url_variants(snap_detail) if snap_detail else set()
    if detail_variants:
        orig_variants = _image_url_variants(orig_url) | {unwrapped_orig}
        final_variants = _image_url_variants(final_raw_url) | {picurl}
        if (orig_variants & detail_variants) or (final_variants & detail_variants):
            return None
    return picurl


def render_wecom_product_card(
    snapshot: Any,
    *,
    url: str | None = None,
    trusted_product_image: Any = None,
    final_product_image: Any = None,
    verified_product_image: Any = None,
    allow_trusted_direct_fallback: bool = True,
    photo_enabled: bool = True,
    kind: str | None = None,
    benchmark: Any = None,
) -> dict[str, Any] | None:
    """Build a public product card (news or textcard) from snapshot fields only."""
    if str(_snapshot_get(snapshot, "card_kind") or "").strip().lower() == "price_reference":
        return None
    link = url if url is not None else select_wecom_link(snapshot)
    if link is None:
        return None
    link = validate_wecom_url(link)
    if not link:
        return None
    normalized_kind = _normalize_product_kind(snapshot, kind)
    price_text = _format_unit_price(snapshot)
    name = _wecom_plain(
        _snapshot_get(snapshot, "product_name")
        or " ".join(
            p for p in (
                _snapshot_get(snapshot, "brand"), _snapshot_get(snapshot, "series_or_product")
            ) if p
        )
    )
    title = _product_title(snapshot, normalized_kind, name, price_text)
    description = _describe_product(snapshot, kind=normalized_kind, benchmark=benchmark)

    final_obj = (
        final_product_image if final_product_image is not None else verified_product_image
    )
    picurl = _select_verified_wecom_picurl(
        snapshot,
        trusted_product_image=trusted_product_image,
        final_product_image=final_obj,
        allow_direct_fallback=bool(allow_trusted_direct_fallback),
        photo_enabled=photo_enabled,
    )

    msgtype = "news" if picurl else "textcard"
    card: dict[str, Any] = {
        "version": WECOM_FORMAT_VERSION,
        "msgtype": msgtype,
        "title": title,
        "description": description,
        "url": link,
    }
    if picurl:
        card["picurl"] = picurl
    return card


def render_wecom_watch_card(
    *,
    title: Any,
    price_cents: int | None,
    source_text: Any,
    url: Any,
) -> dict[str, Any] | None:
    """Public watch card: only product title, trusted price, public source and link."""
    upgraded = upgrade_trusted_official_https(url) if isinstance(url, str) else ""
    if isinstance(url, str) and isinstance(upgraded, str) and not is_trusted_official_article_upgrade(url, upgraded):
        upgraded = ""
    link = validate_wecom_url(upgraded if isinstance(upgraded, str) else "")
    if not link:
        return None
    title_plain = _wecom_plain(title)
    if not title_plain:
        return None
    title_text = truncate_utf8(title_plain, WECOM_TITLE_MAX_BYTES)
    parts: list[str] = []
    if price_cents is not None:
        try:
            cents = int(price_cents)
            if cents > 0:
                parts.append(f"可信价 ¥{cents / 100:.2f}")
        except (TypeError, ValueError):
            pass
    source_plain = _wecom_plain(source_text)
    if source_plain:
        parts.append(f"来源：{source_plain}")
    description = truncate_utf8("｜".join(parts) or "查看商品详情", WECOM_DESC_MAX_BYTES)
    return {
        "version": WECOM_FORMAT_VERSION,
        "msgtype": "textcard",
        "title": title_text,
        "description": description,
        "url": link,
    }


def _make_public_meta(
    card: dict[str, Any],
    *,
    to_users: Iterable[str],
    binding: str,
    to_parties: Iterable[str] = (),
) -> dict[str, Any]:
    meta: dict[str, Any] = {
        "version": WECOM_FORMAT_VERSION,
        "msgtype": card["msgtype"],
        "title": card["title"],
        "description": card["description"],
        "url": card["url"],
    }
    if card.get("picurl"):
        meta["picurl"] = card["picurl"]
    meta["to_users"] = list(to_users)
    party_values: list[str] = []
    if not isinstance(to_parties, (str, bytes)):
        try:
            raw_parties = list(to_parties or ())
        except TypeError:
            raw_parties = []
        parsed_parties, _party_err = parse_wecom_to_parties(raw_parties)
        if parsed_parties:
            party_values = list(parsed_parties)
    if party_values:
        meta["to_parties"] = party_values
    meta["binding"] = str(binding)
    return meta


def _plain_preview(card: dict[str, Any]) -> str:
    return f"{card['title']}\n{card['description']}\n{card['url']}"


def build_wecom_product_notification(
    snapshot: Any,
    settings: Any,
    *,
    kind: str | None = None,
    trusted_product_image: Any = None,
    final_product_image: Any = None,
    verified_product_image: Any = None,
    allow_trusted_direct_fallback: bool = True,
    source_article_id: str | None = None,
    benchmark: Any = None,
    poster_enabled: bool = False,
    image_access: str | None = None,
) -> dict[str, Any] | None:
    """Build the queue payload for a product WeCom child task (None when skipped)."""
    if not bool(getattr(settings, "wecom_configured", False)):
        return None
    if bool(getattr(settings, "dry_run", True)):
        return None
    normalized_kind = _normalize_product_kind(snapshot, kind)
    # Below-floor alerts use the same legacy wire kind as spec warnings.
    if normalized_kind == "spec_warning" and not _is_below_lower_bound(snapshot):
        return None
    if normalized_kind not in WECOM_PRODUCT_KINDS:
        return None
    access = str(image_access or "").strip().lower() if image_access is not None else None
    if access == "blocked":
        # Suspicious/ambiguous source: public textcard only. Never expose a picurl,
        # poster spec or staging/upload path even when poster mode is off.
        trusted_product_image = None
        final_product_image = None
        verified_product_image = None
        allow_trusted_direct_fallback = False
    allowed_photo = bool(getattr(settings, "enable_photo_cards", False))
    if access == "blocked":
        allowed_photo = False
    card = render_wecom_product_card(
        snapshot,
        kind=normalized_kind,
        benchmark=benchmark,
        trusted_product_image=trusted_product_image,
        final_product_image=final_product_image,
        verified_product_image=verified_product_image,
        allow_trusted_direct_fallback=allow_trusted_direct_fallback,
        photo_enabled=allowed_photo,
    )
    if card is None:
        return None
    binding = wecom_binding_fingerprint(
        getattr(settings, "wecom_corp_id", ""), getattr(settings, "wecom_agent_id", None)
    )
    meta = _make_public_meta(
        card,
        to_users=getattr(settings, "wecom_to_users", ()) or (),
        to_parties=getattr(settings, "wecom_to_parties", ()) or (),
        binding=binding,
    )
    poster_spec = None
    if (
        poster_enabled
        and access not in {"direct", "blocked"}
        and final_product_image is not None
        and card.get("msgtype") == "news"
        and not _is_below_lower_bound(snapshot)
        and allowed_photo
    ):
        try:
            poster_spec = build_wecom_poster_spec(snapshot, normalized_kind, benchmark)
        except Exception:
            poster_spec = None
    price = _positive_finite(_snapshot_get(snapshot, "effective_unit_price"))
    return {
        "kind": f"wecom:{normalized_kind}",
        "html_text": _plain_preview(card),
        "reply_markup_json": build_wecom_queue_markup(meta, spec=poster_spec),
        "unit_price": price,
        "source_article_id": source_article_id,
    }


def build_wecom_watch_notification(
    *,
    title: Any,
    price_cents: int | None,
    source_text: Any,
    url: Any,
    to_users: Iterable[str] = (),
    to_parties: Iterable[str] = (),
    binding: str,
    source_article_id: str | None = None,
) -> dict[str, Any] | None:
    card = render_wecom_watch_card(
        title=title, price_cents=price_cents, source_text=source_text, url=url
    )
    if card is None:
        return None
    meta = _make_public_meta(
        card, to_users=to_users, to_parties=to_parties, binding=binding
    )
    validated = validate_wecom_meta(meta)
    if validated is None:
        return None
    unit_price = round(int(price_cents) / 100.0, 2) if price_cents else None
    return {
        "kind": WECOM_WATCH_KIND,
        "html_text": _plain_preview(card),
        "reply_markup_json": json.dumps({"wecom": validated}, ensure_ascii=False),
        "unit_price": unit_price,
        "source_article_id": source_article_id,
    }


# ---------------------------------------------------------------------------
# Queue payload validation (missing/invalid/unknown format -> stop sending)
# ---------------------------------------------------------------------------
def parse_wecom_queue_meta(reply_markup_json: Any) -> dict[str, Any] | None:
    raw = reply_markup_json
    if isinstance(raw, str):
        try:
            raw = json.loads(raw)
        except (TypeError, ValueError):
            return None
    if not isinstance(raw, dict):
        return None
    wecom = raw.get("wecom")
    if not isinstance(wecom, dict):
        return None
    return validate_wecom_meta(wecom)


def validate_wecom_meta(meta: Any) -> dict[str, Any] | None:
    """Validate queue/API public metadata; returns a normalized copy or None."""
    if not isinstance(meta, dict):
        return None
    if str(meta.get("version") or "") != WECOM_FORMAT_VERSION:
        return None
    msgtype = meta.get("msgtype")
    if msgtype not in ("news", "textcard"):
        return None
    allowed_keys = {"version", "msgtype", "title", "description", "url", "to_users", "to_parties", "binding"}
    if msgtype == "news":
        allowed_keys.add("picurl")
    if set(meta.keys()) - allowed_keys:
        return None
    title = meta.get("title")
    description = meta.get("description")
    url = meta.get("url")
    if not isinstance(title, str) or not title.strip():
        return None
    if not isinstance(description, str):
        return None
    if not isinstance(url, str):
        return None
    if len(title.encode("utf-8")) > WECOM_TITLE_MAX_BYTES:
        return None
    if len(description.encode("utf-8")) > WECOM_DESC_MAX_BYTES:
        return None
    valid_url = validate_wecom_url(url)
    if not valid_url:
        return None
    picurl = meta.get("picurl")
    valid_pic = None
    if msgtype == "news":
        if not isinstance(picurl, str) or not picurl:
            return None
        valid_pic = validate_wecom_url(picurl)
        if not valid_pic:
            return None
        if len(picurl.encode("utf-8")) > WECOM_URL_MAX_BYTES:
            return None
    elif picurl not in (None, ""):
        return None
    parsed_users: tuple[str, ...] = ()
    if "to_users" in meta:
        to_users = meta.get("to_users")
        if not isinstance(to_users, (list, tuple)):
            return None
        parsed_users, err = parse_wecom_to_users(list(to_users))
        if err:
            return None
    parsed_parties: tuple[str, ...] = ()
    if "to_parties" in meta:
        to_parties = meta.get("to_parties")
        if not isinstance(to_parties, (list, tuple)):
            return None
        parsed_parties, err = parse_wecom_to_parties(list(to_parties))
        if err:
            return None
    if not parsed_users and not parsed_parties:
        return None
    binding = meta.get("binding")
    if not isinstance(binding, str) or not binding.startswith("v1:"):
        return None
    normalized: dict[str, Any] = {
        "version": WECOM_FORMAT_VERSION,
        "msgtype": msgtype,
        "title": title,
        "description": description,
        "url": valid_url,
        "to_users": list(parsed_users),
        "binding": binding,
    }
    if parsed_parties:
        normalized["to_parties"] = list(parsed_parties)
    if msgtype == "news":
        normalized["picurl"] = valid_pic
    return normalized


def _is_strict_decision_marker(value: Any) -> bool:
    return type(value) is int and value == 1


def build_wecom_queue_markup(
    meta: dict[str, Any],
    *,
    spec: dict[str, Any] | None = None,
    decided: bool = False,
) -> str:
    payload: dict[str, Any] = {"wecom": meta}
    if decided:
        payload["_cover_decided"] = 1
    elif spec is not None:
        clean_spec = validate_wecom_poster_spec(spec)
        if clean_spec is not None:
            payload["_poster_spec"] = clean_spec
    return json.dumps(payload, ensure_ascii=False)


def parse_wecom_queue_envelope(reply_markup_json: Any) -> dict[str, Any] | None:
    """Parse outer queue JSON while validating the inner WeCom meta strictly."""
    raw_markup: str | None = reply_markup_json if isinstance(reply_markup_json, str) else None
    raw: Any = reply_markup_json
    if isinstance(raw, str):
        try:
            raw = json.loads(raw)
        except (TypeError, ValueError):
            return None
    if not isinstance(raw, dict):
        return None
    meta = validate_wecom_meta(raw.get("wecom"))
    if meta is None:
        return None
    spec_present = "_poster_spec" in raw
    spec = validate_wecom_poster_spec(raw.get("_poster_spec")) if spec_present else None
    decided = _is_strict_decision_marker(raw.get("_cover_decided"))
    return {
        "meta": meta,
        "spec": spec,
        "spec_present": spec_present,
        "decided": decided,
        "raw": raw,
        "raw_markup": raw_markup if raw_markup is not None else json.dumps(raw, ensure_ascii=False),
    }


def sanitize_wecom_queue_markup(reply_markup_json: Any) -> str | None:
    """Validate incoming markup; keep only wecom + valid _poster_spec, drop other outer keys."""
    raw: Any = reply_markup_json
    if isinstance(raw, str):
        try:
            raw = json.loads(raw)
        except (TypeError, ValueError):
            return None
    if not isinstance(raw, dict):
        return None
    meta = validate_wecom_meta(raw.get("wecom"))
    if meta is None:
        return None
    spec = None
    if "_poster_spec" in raw:
        spec = validate_wecom_poster_spec(raw.get("_poster_spec"))
    return build_wecom_queue_markup(meta, spec=spec, decided=False)


def build_wecom_decided_markup(
    reply_markup_json: Any,
    new_picurl: Any,
    *,
    hosted: bool,
) -> tuple[str, dict[str, Any]] | None:
    """Build fixed-decision markup: picurl updated, spec removed, marker=1."""
    envelope = parse_wecom_queue_envelope(reply_markup_json)
    if envelope is None:
        return None
    meta = dict(envelope["meta"])
    if not isinstance(new_picurl, str) or not new_picurl:
        return None
    if hosted:
        validated = validate_hosted_wecom_cover_url(new_picurl)
    else:
        validated = validate_wecom_url(new_picurl)
        if validated and validated != meta.get("picurl"):
            return None
    if not validated:
        return None
    meta["picurl"] = validated
    return build_wecom_queue_markup(meta, decided=True), meta


def _canonical_recipients(recipients: Any, configured_users: Iterable[str]) -> list[str]:
    configured: dict[str, str] = {}
    for user in configured_users or ():
        if isinstance(user, str) and user:
            configured.setdefault(user.casefold(), user)
    out: list[str] = []
    seen: set[str] = set()
    try:
        values = list(recipients or [])
    except TypeError:
        values = []
    for raw in values:
        if not isinstance(raw, str) or not raw or raw.strip() != raw:
            continue
        if not WECOM_USER_RE.fullmatch(raw) or raw.casefold() == "@all":
            continue
        key = raw.casefold()
        if key in seen or key not in configured:
            continue
        seen.add(key)
        out.append(configured[key])
    return out


def _iter_party_values(value: Any) -> list[Any]:
    """Materialize party iterable while explicitly rejecting bare str/bytes."""
    if isinstance(value, (str, bytes)):
        return []
    try:
        return list(value or ())
    except TypeError:
        return []


def _canonical_parties(requested: Any, configured_parties: Any) -> list[str]:
    requested_list = _iter_party_values(requested)
    configured_list = _iter_party_values(configured_parties)
    parsed_requested, err = parse_wecom_to_parties(requested_list)
    if err or not parsed_requested:
        return []
    parsed_configured, err2 = parse_wecom_to_parties(configured_list)
    if err2 or not parsed_configured:
        return []
    configured_set = set(parsed_configured)
    return [p for p in parsed_requested if p in configured_set]


def intersect_parties(stored: Any, current: Any) -> list[str]:
    """Strict ASCII positive department-ID intersection, preserving stored order."""
    stored_list = _iter_party_values(stored)
    current_list = _iter_party_values(current)
    parsed_stored, err = parse_wecom_to_parties(stored_list)
    if err or not parsed_stored:
        return []
    parsed_current, err2 = parse_wecom_to_parties(current_list)
    if err2 or not parsed_current:
        return []
    current_set = set(parsed_current)
    return [p for p in parsed_stored if p in current_set]


def intersect_recipients(stored: Any, current: Any) -> list[str]:
    """Case-insensitive intersection, preserving stored order (only shrinks)."""
    current_keys = {
        str(u).casefold() for u in (current or ()) if isinstance(u, str) and u
    }
    out: list[str] = []
    seen: set[str] = set()
    try:
        values = list(stored or [])
    except TypeError:
        values = []
    for raw in values:
        if not isinstance(raw, str) or not raw:
            continue
        key = raw.casefold()
        if key in current_keys and key not in seen:
            seen.add(key)
            out.append(raw)
    return out


# ---------------------------------------------------------------------------
# HTTP client (token cache + fixed endpoints + deterministic results)
# ---------------------------------------------------------------------------
def _result(category: str, reason: str = "", **extra: Any) -> dict[str, Any]:
    out: dict[str, Any] = {
        "category": category,
        "reason": reason,
        "accepted_count": 0,
        "rejected_count": 0,
        "retry_after": None,
        "unknown_code": None,
        "code": None,
    }
    out.update(extra)
    return out


def _upload_result(
    category: str,
    reason: str = "",
    *,
    url: str | None = None,
    code: int | None = None,
    retry_after: int | None = None,
) -> dict[str, Any]:
    return {
        "category": category,
        "reason": reason,
        "url": url,
        "code": code,
        "retry_after": retry_after,
        "accepted": category == "ok",
    }


def _parse_retry_after(value: Any) -> int | None:
    if value is None:
        return None
    text = str(value).strip()
    if not text:
        return None
    if text.isdigit():
        return max(0, int(text))
    try:
        dt = parsedate_to_datetime(text)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        seconds = int(dt.timestamp() - time.time())
        return max(0, seconds)
    except Exception:
        return None


def _numeric_code(value: Any) -> int | None:
    if isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value
    if isinstance(value, str) and re.fullmatch(r"-?[0-9]+", value.strip()):
        try:
            return int(value.strip())
        except ValueError:
            return None
    return None


def _parse_rejected_users(value: Any) -> set[str]:
    out: set[str] = set()
    if value is None:
        return out
    items: list[Any]
    if isinstance(value, str):
        items = WECOM_INVALID_USER_SPLIT_RE.split(value)
    elif isinstance(value, (list, tuple, set)):
        items = list(value)
    else:
        return out
    for item in items:
        if isinstance(item, str):
            text = item.strip()
            if text:
                out.add(text.casefold())
    return out


def _parse_rejected_parties(value: Any) -> set[str]:
    out: set[str] = set()
    if value is None or isinstance(value, bool):
        return out
    items: list[Any]
    if isinstance(value, str):
        items = WECOM_INVALID_USER_SPLIT_RE.split(value)
    elif isinstance(value, (list, tuple, set)):
        items = list(value)
    elif isinstance(value, int):
        items = [value]
    else:
        return out
    for item in items:
        if isinstance(item, bool):
            continue
        if isinstance(item, int):
            item = str(item)
        if isinstance(item, str):
            text = item.strip()
            if text and WECOM_PARTY_RE.fullmatch(text):
                try:
                    if int(text) <= 2147483647:
                        out.add(text)
                except ValueError:
                    continue
    return out


class _NonClosingAsyncTransport(httpx.AsyncBaseTransport):
    """Forward an injected transport without transferring close ownership.

    The stateless HTTPS probe creates its own short-lived AsyncClient.  Closing
    that probe client must not close the shared transport owned by the API client.
    """

    def __init__(self, inner: Any) -> None:
        self._inner = inner

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        return await self._inner.handle_async_request(request)

    async def aclose(self) -> None:
        return None


class WeComClient:
    """Outbound-only WeCom self-built app client (independent httpx AsyncClient)."""

    def __init__(
        self,
        *,
        corp_id: str,
        agent_id: int,
        secret: str,
        to_users: Iterable[str] = (),
        to_parties: Iterable[str] = (),
        proxy_url: str = "",
        transport: Any = None,
        timeout: float = 10.0,
        clock: Callable[[], float] | None = None,
        resolver: Any = None,
    ) -> None:
        self._corp_id = str(corp_id or "")
        self._agent_id = int(agent_id)
        self._secret = str(secret or "")
        self._to_users = tuple(str(u) for u in (to_users or ()) if isinstance(u, str) and u)
        parsed_parties, _party_err = parse_wecom_to_parties(_iter_party_values(to_parties))
        self._to_parties = tuple(parsed_parties)
        base = str(proxy_url or DEFAULT_WECOM_PROXY_URL).rstrip("/")
        self._base_url = base
        self._binding = wecom_binding_fingerprint(self._corp_id, self._agent_id)
        self._clock = clock or time.monotonic
        self._timeout = float(timeout)
        self._resolver = resolver
        self._transport = transport
        self._client = httpx.AsyncClient(
            trust_env=False,
            follow_redirects=False,
            timeout=float(timeout),
            transport=transport,
        )
        self._token: str | None = None
        self._token_refresh_at: float = 0.0
        self._token_lock: asyncio.Lock = asyncio.Lock()
        self._token_fatal: dict[str, Any] | None = None
        register_wecom_secret(self._secret)

    def __repr__(self) -> str:
        return "WeComClient(configured)"

    @classmethod
    def from_settings(
        cls,
        settings: Settings,
        *,
        transport: Any = None,
        timeout: float = 10.0,
        clock: Callable[[], float] | None = None,
    ) -> "WeComClient | None":
        if not bool(getattr(settings, "wecom_configured", False)):
            return None
        return cls(
            corp_id=str(settings.wecom_corp_id),
            agent_id=int(settings.wecom_agent_id),
            secret=str(settings.wecom_secret),
            to_users=tuple(settings.wecom_to_users),
            to_parties=tuple(getattr(settings, "wecom_to_parties", ()) or ()),
            proxy_url=str(settings.wecom_proxy_url or DEFAULT_WECOM_PROXY_URL),
            transport=transport,
            timeout=timeout,
            clock=clock,
        )

    @property
    def binding(self) -> str:
        return self._binding

    def _endpoint(self, path: str) -> str:
        return f"{self._base_url}{path}"

    async def aclose(self) -> None:
        try:
            await self._client.aclose()
        except Exception:
            pass

    def _token_valid(self, now: float) -> bool:
        return bool(self._token) and now < self._token_refresh_at

    async def _fetch_token_with_expiry(
        self, timeout: float | None = None
    ) -> tuple[str | None, float, dict[str, Any] | None]:
        # Wrapper preserves the expiry without exposing it on the public client state.
        url = self._endpoint("/cgi-bin/gettoken")
        request_kwargs: dict[str, Any] = {}
        if timeout is not None:
            remaining = float(timeout)
            if remaining <= 0:
                return None, 0.0, _result("retry", "wecom_token_retry:timeout")
            request_kwargs["timeout"] = httpx.Timeout(remaining)
        try:
            resp = await self._client.get(
                url,
                params={"corpid": self._corp_id, "corpsecret": self._secret},
                **request_kwargs,
            )
        except asyncio.CancelledError:
            raise
        except (httpx.ConnectError, httpx.ConnectTimeout):
            return None, 0.0, _result("retry", "wecom_token_retry:connect")
        except httpx.TimeoutException:
            return None, 0.0, _result("retry", "wecom_token_retry:timeout")
        except httpx.HTTPError:
            return None, 0.0, _result("retry", "wecom_token_retry:transport")
        except Exception:
            return None, 0.0, _result("retry", "wecom_token_retry:transport")
        status = int(getattr(resp, "status_code", 0) or 0)
        if status == 429:
            return None, 0.0, _result(
                "rate_limit", "wecom_token_rate_limited:429",
                retry_after=_parse_retry_after(resp.headers.get("retry-after")),
            )
        if 300 <= status < 400:
            return None, 0.0, _result("permanent", f"wecom_token_permanent:{status}")
        if 400 <= status < 500:
            return None, 0.0, _result("permanent", f"wecom_token_permanent:{status}")
        if status >= 500:
            return None, 0.0, _result("retry", f"wecom_token_retry:{status}")
        if status != 200:
            return None, 0.0, _result("retry", f"wecom_token_retry:{status}")
        try:
            data = resp.json()
        except Exception:
            return None, 0.0, _result("retry", "wecom_token_retry:invalid_json")
        if not isinstance(data, dict):
            return None, 0.0, _result("retry", "wecom_token_retry:invalid_json")
        code = _numeric_code(data.get("errcode"))
        if code is None:
            return None, 0.0, _result("retry", "wecom_token_retry:invalid_response")
        if code == 0:
            token = data.get("access_token")
            expires_raw = data.get("expires_in")
            try:
                expires = float(expires_raw)
            except (TypeError, ValueError):
                expires = 0.0
            if not isinstance(token, str) or not token or expires <= 0:
                return None, 0.0, _result("retry", "wecom_token_retry:invalid_response")
            return token, expires, None
        if code == WECOM_SECRET_INVALID_CODE:
            fatal = _result("permanent", f"wecom_permanent:{code}", code=code)
            self._token_fatal = dict(fatal)
            return None, 0.0, fatal
        if code in WECOM_PERMANENT_CODES:
            return None, 0.0, _result("permanent", f"wecom_permanent:{code}", code=code)
        if code in WECOM_RETRY_CODES:
            return None, 0.0, _result("retry", f"wecom_retry:{code}", code=code)
        return None, 0.0, _result("retry", f"wecom_code:{code}", code=code, unknown_code=code)

    async def _get_token(
        self, timeout: float | None = None
    ) -> tuple[str | None, dict[str, Any] | None]:
        if self._token_fatal is not None:
            return None, dict(self._token_fatal)
        deadline = (float(self._clock()) + float(timeout)) if timeout is not None else None
        if deadline is not None and deadline - float(self._clock()) <= 0:
            return None, _result("retry", "wecom_token_retry:timeout")
        now = float(self._clock())
        if self._token_valid(now):
            return self._token, None
        if deadline is None:
            await self._token_lock.acquire()
        else:
            remaining = deadline - float(self._clock())
            if remaining <= 0:
                return None, _result("retry", "wecom_token_retry:timeout")
            try:
                await asyncio.wait_for(self._token_lock.acquire(), timeout=remaining)
            except asyncio.TimeoutError:
                return None, _result("retry", "wecom_token_retry:timeout")
        try:
            now = float(self._clock())
            if self._token_valid(now):
                return self._token, None
            if deadline is None:
                token, expires, error = await self._fetch_token_with_expiry()
            else:
                remaining = deadline - float(self._clock())
                if remaining <= 0:
                    return None, _result("retry", "wecom_token_retry:timeout")
                token, expires, error = await self._fetch_token_with_expiry(timeout=remaining)
            if error is not None or not token:
                return None, error or _result("retry", "wecom_token_retry:invalid_response")
            now = float(self._clock())
            lead = min(WECOM_TOKEN_REFRESH_LEAD_MAX, max(0.0, expires / 2.0))
            self._token = token
            self._token_refresh_at = now + max(0.0, expires - lead)
            register_wecom_secret(token)
            return token, None
        finally:
            self._token_lock.release()

    async def _invalidate_token_if_same(self, stale: str | None) -> None:
        async with self._token_lock:
            if stale and self._token and self._token == stale:
                self._token = None
                self._token_refresh_at = 0.0

    def _build_message_payload(
        self,
        meta: dict[str, Any],
        recipients: list[str],
        parties: Iterable[str] = (),
    ) -> dict[str, Any]:
        # Fixed key order + content for duplicate-check stability across retries.
        payload: dict[str, Any] = {}
        if recipients:
            payload["touser"] = "|".join(recipients)
        party_list = [
            str(p) for p in _iter_party_values(parties) if isinstance(p, str) and p
        ]
        if party_list:
            payload["toparty"] = "|".join(party_list)
        payload["msgtype"] = meta["msgtype"]
        payload["agentid"] = self._agent_id
        if meta["msgtype"] == "news":
            payload["news"] = {
                "articles": [
                    {
                        "title": meta["title"],
                        "description": meta["description"],
                        "url": meta["url"],
                        "picurl": meta["picurl"],
                    }
                ]
            }
        else:
            payload["textcard"] = {
                "title": meta["title"],
                "description": meta["description"],
                "url": meta["url"],
                "btntxt": "查看详情",
            }
        payload["enable_duplicate_check"] = 1
        payload["duplicate_check_interval"] = WECOM_DUPLICATE_CHECK_INTERVAL
        return payload

    async def _call_pre_post(
        self, callback: Callable[[], Any] | None
    ) -> str | None:
        if callback is None:
            return None
        try:
            value = callback()
            if isinstance(value, Awaitable):
                value = await value
        except asyncio.CancelledError:
            raise
        except Exception:
            return "wecom_state_invalid"
        if value:
            return str(value)
        return None

    async def _post_message(
        self, token: str, payload: dict[str, Any]
    ) -> tuple[dict[str, Any] | None, dict[str, Any] | None]:
        """POST one message; returns (response_dict, error_result) without logging details."""
        url = self._endpoint("/cgi-bin/message/send")
        try:
            resp = await self._client.post(
                url, params={"access_token": token}, json=payload
            )
        except asyncio.CancelledError:
            raise
        except (httpx.ConnectError, httpx.ConnectTimeout):
            return None, _result("retry", "wecom_retry:connect")
        except httpx.ReadTimeout:
            return None, _result("ambiguous", "wecom_unknown:read_timeout")
        except httpx.WriteTimeout:
            return None, _result("ambiguous", "wecom_unknown:write_timeout")
        except httpx.RemoteProtocolError:
            return None, _result("ambiguous", "wecom_unknown:truncated")
        except httpx.HTTPError:
            return None, _result("ambiguous", "wecom_unknown:transport")
        except Exception:
            return None, _result("ambiguous", "wecom_unknown:transport")
        status = int(getattr(resp, "status_code", 0) or 0)
        if status == 429:
            return None, _result(
                "rate_limit", "wecom_rate_limited:429",
                retry_after=_parse_retry_after(resp.headers.get("retry-after")),
            )
        if 300 <= status < 400:
            return None, _result("permanent", f"wecom_permanent:{status}")
        if 400 <= status < 500:
            if status == 408:
                return None, _result("retry", "wecom_retry:408")
            return None, _result("permanent", f"wecom_permanent:{status}")
        if status >= 500:
            return None, _result("retry", f"wecom_retry:{status}")
        if status != 200:
            return None, _result("ambiguous", f"wecom_unknown:http_{status}")
        body = bytes(getattr(resp, "content", b"") or b"")
        if not body.strip():
            return None, _result("ambiguous", "wecom_unknown:truncated")
        try:
            data = json.loads(body.decode("utf-8"))
        except (UnicodeDecodeError, ValueError):
            stripped = body.strip()
            if stripped[:1] in (b"{", b"[") and stripped[-1:] not in (b"}", b"]"):
                return None, _result("ambiguous", "wecom_unknown:truncated")
            return None, _result("ambiguous", "wecom_unknown:non_json")
        if not isinstance(data, dict):
            return None, _result("ambiguous", "wecom_unknown:not_object")
        return data, None

    async def _verify_hosted_cover_https(
        self,
        url: str,
        *,
        deadline: float,
        clock: Callable[[], float],
    ) -> bool:
        """Independent HTTPS verification for historical http:// upload URLs (no credentials)."""
        if not isinstance(url, str) or validate_hosted_wecom_cover_url(url) != url:
            return False
        try:
            host = (urlsplit(url).hostname or "").lower()
        except ValueError:
            return False
        if not host:
            return False
        remaining = float(deadline) - float(clock())
        if remaining <= 0:
            return False
        try:
            ips = await asyncio.wait_for(
                asyncio.to_thread(_resolve_host_ips, host, self._resolver),
                timeout=remaining,
            )
        except asyncio.CancelledError:
            raise
        except Exception:
            return False
        if not ips or not _all_public_ips(ips):
            return False
        remaining = float(deadline) - float(clock())
        if remaining <= 0:
            return False
        timeout = min(float(self._timeout), remaining)
        if timeout <= 0:
            return False
        # Independent, stateless request client: fresh cookie jar per probe and no
        # proxy/env/auth state from the API client.  It owns and closes its own pool.
        probe_client: httpx.AsyncClient | None = None
        try:
            probe_transport = (
                _NonClosingAsyncTransport(self._transport)
                if self._transport is not None else None
            )
            probe_client = httpx.AsyncClient(
                trust_env=False,
                follow_redirects=False,
                timeout=httpx.Timeout(timeout),
                transport=probe_transport,
            )
            async with probe_client.stream(
                "GET", url, timeout=httpx.Timeout(timeout)
            ) as resp:
                if resp.status_code != 200:
                    return False
                ctype = (resp.headers.get("content-type") or "").split(";")[0].strip().lower()
                if ctype not in _WECOM_IMAGE_TYPES:
                    return False
                # Streaming prefix probe: inspect at most 64 KiB and stop as soon
                # as the file magic identifies the image.  A large Content-Length
                # or a single oversized chunk is not by itself a rejection.
                prefix = bytearray()
                detected: str | None = None
                async for chunk in resp.aiter_bytes():
                    if not chunk:
                        continue
                    if float(deadline) - float(clock()) <= 0:
                        return False
                    remaining_cap = WECOM_COVER_VERIFY_MAX_BYTES - len(prefix)
                    if remaining_cap <= 0:
                        break
                    prefix.extend(chunk[:remaining_cap])
                    detected = _detect_image_type(bytes(prefix))
                    if detected is not None:
                        break
                    if len(prefix) >= WECOM_COVER_VERIFY_MAX_BYTES:
                        break
                if detected is None or detected not in _WECOM_IMAGE_TYPES or detected != ctype:
                    return False
                return True
        except asyncio.CancelledError:
            raise
        except Exception:
            return False
        finally:
            if probe_client is not None:
                try:
                    await probe_client.aclose()
                except Exception:
                    pass

    async def upload_image(
        self,
        image_bytes: Any,
        *,
        pre_post_check: Callable[[], Any] | None = None,
        deadline: float | None = None,
        timeout: float | None = None,
        clock: Callable[[], float] | None = None,
    ) -> dict[str, Any]:
        """Upload one JPEG cover via /cgi-bin/media/uploadimg with per-POST hook.

        The pre_post_check callback runs BEFORE EVERY upload POST attempt and is
        the caller's chance to re-validate state and reserve quota atomically.
        """
        clock_fn = clock or self._clock
        if not isinstance(image_bytes, (bytes, bytearray, memoryview)):
            return _upload_result("permanent", "wecom_cover_invalid_input")
        raw = bytes(image_bytes)
        if len(raw) < WECOM_COVER_MIN_UPLOAD_BYTES or len(raw) > WECOM_COVER_MAX_UPLOAD_BYTES:
            return _upload_result("permanent", "wecom_cover_invalid_input")
        started = float(clock_fn())
        if deadline is None:
            span = float(timeout) if timeout is not None else float(self._timeout)
            deadline_ts = started + max(0.0, span)
        else:
            deadline_ts = float(deadline)
        endpoint = self._endpoint(WECOM_UPLOAD_IMAGE_PATH)
        retried_token = False
        while True:
            remaining = deadline_ts - float(clock_fn())
            if remaining <= 0:
                return _upload_result("ambiguous", "wecom_cover_timeout")
            token, token_err = await self._get_token(timeout=remaining)
            if token_err is not None or not token:
                err = token_err or _result("retry", "wecom_token_retry:invalid_response")
                return _upload_result(
                    str(err.get("category") or "retry"),
                    str(err.get("reason") or "wecom_token_retry:retry"),
                    code=err.get("code"),
                    retry_after=err.get("retry_after"),
                )
            if deadline_ts - float(clock_fn()) <= 0:
                return _upload_result("ambiguous", "wecom_cover_timeout")
            changed = await self._call_pre_post(pre_post_check)
            if changed:
                return _upload_result("cancelled", str(changed))
            remaining = deadline_ts - float(clock_fn())
            if remaining <= 0:
                return _upload_result("ambiguous", "wecom_cover_timeout")
            try:
                resp = await self._client.post(
                    endpoint,
                    params={"access_token": token},
                    files={"media": ("cover.jpg", raw, "image/jpeg")},
                    timeout=httpx.Timeout(remaining),
                )
            except asyncio.CancelledError:
                raise
            except httpx.ConnectTimeout:
                return _upload_result("ambiguous", "wecom_cover_connect_timeout")
            except httpx.ReadTimeout:
                return _upload_result("ambiguous", "wecom_cover_read_timeout")
            except httpx.TimeoutException:
                return _upload_result("ambiguous", "wecom_cover_timeout")
            except httpx.HTTPError:
                return _upload_result("ambiguous", "wecom_cover_transport")
            except Exception:
                return _upload_result("ambiguous", "wecom_cover_transport")
            status = int(getattr(resp, "status_code", 0) or 0)
            if status == 429:
                return _upload_result(
                    "rate_limit", "wecom_cover_rate_limited:429",
                    retry_after=_parse_retry_after(resp.headers.get("retry-after")),
                )
            if 300 <= status < 400:
                return _upload_result("permanent", f"wecom_cover_permanent:{status}")
            if status == 408:
                return _upload_result("ambiguous", "wecom_cover_timeout")
            if 400 <= status < 500:
                return _upload_result("permanent", f"wecom_cover_permanent:{status}")
            if status >= 500:
                return _upload_result("ambiguous", f"wecom_cover_http:{status}")
            if status != 200:
                return _upload_result("ambiguous", f"wecom_cover_unknown_http:{status}")
            body = bytes(getattr(resp, "content", b"") or b"")
            if not body.strip():
                return _upload_result("ambiguous", "wecom_cover_truncated")
            try:
                data = json.loads(body.decode("utf-8"))
            except (UnicodeDecodeError, ValueError):
                stripped = body.strip()
                if stripped[:1] in (b"{", b"[") and stripped[-1:] not in (b"}", b"]"):
                    return _upload_result("ambiguous", "wecom_cover_truncated")
                return _upload_result("ambiguous", "wecom_cover_non_json")
            if not isinstance(data, dict):
                return _upload_result("ambiguous", "wecom_cover_not_object")
            code = _numeric_code(data.get("errcode"))
            if code is None:
                return _upload_result("ambiguous", "wecom_cover_invalid_response")
            if code == 0:
                url_value = data.get("url")
                if not isinstance(url_value, str) or not url_value:
                    return _upload_result("ambiguous", "wecom_cover_invalid_url")
                if url_value.startswith("https://"):
                    validated = validate_hosted_wecom_cover_url(url_value)
                    if not validated:
                        return _upload_result("ambiguous", "wecom_cover_invalid_url")
                    return _upload_result("ok", "", url=validated, code=0)
                if url_value.startswith("http://"):
                    try:
                        parts = urlsplit(url_value)
                    except ValueError:
                        return _upload_result("ambiguous", "wecom_cover_invalid_url")
                    candidate = urlunsplit(("https", parts.netloc, parts.path, parts.query, ""))
                    validated = validate_hosted_wecom_cover_url(candidate)
                    if not validated or validated != candidate:
                        return _upload_result("ambiguous", "wecom_cover_invalid_url")
                    if not await self._verify_hosted_cover_https(
                        validated, deadline=deadline_ts, clock=clock_fn
                    ):
                        return _upload_result("ambiguous", "wecom_cover_https_verify_failed")
                    return _upload_result("ok", "", url=validated, code=0)
                return _upload_result("ambiguous", "wecom_cover_invalid_url")
            if code in WECOM_TOKEN_EXPIRED_CODES:
                if not retried_token and deadline_ts - float(clock_fn()) > 0.05:
                    await self._invalidate_token_if_same(token)
                    retried_token = True
                    continue
                return _upload_result(
                    "permanent", f"wecom_cover_token_expired:{code}", code=code
                )
            if code in {45009, 45033}:
                return _upload_result(
                    "rate_limit", f"wecom_cover_rate_limited:{code}", code=code
                )
            if code in WECOM_PERMANENT_CODES:
                return _upload_result(
                    "permanent", f"wecom_cover_permanent:{code}", code=code
                )
            return _upload_result("retry", f"wecom_cover_code:{code}", code=code)

    def _classify_message_response(
        self,
        data: dict[str, Any],
        active: list[str],
        active_parties: Iterable[str] = (),
    ) -> dict[str, Any]:
        code = _numeric_code(data.get("errcode"))
        if code is None:
            return _result("ambiguous", "wecom_unknown:invalid_response")
        if code == 0:
            invalid = _parse_rejected_users(data.get("invaliduser"))
            unlicensed = _parse_rejected_users(data.get("unlicenseduser"))
            rejected_lower = invalid | unlicensed
            rejected_users = [u for u in active if u.casefold() in rejected_lower]
            accepted_users = [u for u in active if u.casefold() not in rejected_lower]
            active_party_list = [str(p) for p in (active_parties or ())]
            rejected_party_ids = _parse_rejected_parties(data.get("invalidparty"))
            rejected_parties = [p for p in active_party_list if p in rejected_party_ids]
            accepted_parties = [p for p in active_party_list if p not in rejected_party_ids]
            rejected_count = len(rejected_users) + len(rejected_parties)
            accepted_count = len(accepted_users) + len(accepted_parties)
            total = len(active) + len(active_party_list)
            if total and accepted_count == 0:
                return _result(
                    "permanent", f"wecom_rejected_all:{rejected_count}/{total}",
                    accepted_count=0, rejected_count=rejected_count, code=code,
                )
            if rejected_count:
                return _result(
                    "ok", f"wecom_partial:{accepted_count}/{total}",
                    accepted_count=accepted_count, rejected_count=rejected_count, code=code,
                )
            return _result(
                "ok", "", accepted_count=accepted_count, rejected_count=0, code=code
            )
        if code == WECOM_SECRET_INVALID_CODE:
            return _result("permanent", f"wecom_permanent:{code}", code=code)
        if code in WECOM_TOKEN_EXPIRED_CODES:
            return _result("token_expired", f"wecom_token_expired:{code}", code=code)
        if code in WECOM_PERMANENT_CODES:
            if code == 60020:
                logger.warning("WeCom 返回 60020：请核对应用可信出口 IP 配置")
            return _result("permanent", f"wecom_permanent:{code}", code=code)
        if code in WECOM_RETRY_CODES:
            return _result("retry", f"wecom_retry:{code}", code=code)
        return _result(
            "retry", f"wecom_code:{code}", code=code, unknown_code=code
        )

    async def _authorize_recipients(
        self,
        resolver: Callable[..., Any] | None,
        active_so_far: list[str],
        active_parties: Iterable[str] = (),
    ) -> tuple[list[str], list[str], str | None]:
        """Re-evaluate dynamic authorization; both user and party sets can only shrink."""
        active_party_list = [str(p) for p in (active_parties or ())]
        if resolver is None:
            return list(active_so_far), list(active_party_list), None
        supports_two = False
        try:
            params = inspect.signature(resolver).parameters
            positional = sum(
                1 for p in params.values()
                if p.kind in (
                    inspect.Parameter.POSITIONAL_ONLY,
                    inspect.Parameter.POSITIONAL_OR_KEYWORD,
                )
            )
            has_varargs = any(
                p.kind == inspect.Parameter.VAR_POSITIONAL for p in params.values()
            )
            supports_two = positional >= 2 or has_varargs
        except (TypeError, ValueError):
            supports_two = False
        try:
            if supports_two:
                value = resolver(list(active_so_far), list(active_party_list))
            else:
                value = resolver(list(active_so_far))
            if isinstance(value, Awaitable):
                value = await value
        except asyncio.CancelledError:
            raise
        except Exception:
            return [], [], "wecom_state_invalid"
        if value is None:
            return [], [], "wecom_recipients_removed"
        if isinstance(value, dict):
            reason = value.get("reason")
            if reason:
                return [], [], str(reason)
            if "recipients" not in value and "parties" not in value:
                return [], [], "wecom_recipients_removed"
            if ("parties" not in value and value.get("recipients") is None) or (
                "parties" in value and value.get("parties") is None
            ):
                return [], [], "wecom_recipients_removed"
            if "recipients" in value:
                shrunk_users = _canonical_recipients(value.get("recipients"), active_so_far)
            else:
                shrunk_users = []
            if "parties" in value:
                shrunk_parties = _canonical_parties(
                    value.get("parties"), active_party_list
                )
            else:
                shrunk_parties = list(active_party_list)
        elif isinstance(value, (list, tuple)):
            shrunk_users = _canonical_recipients(value, active_so_far)
            shrunk_parties = list(active_party_list)
        else:
            return [], [], "wecom_recipients_removed"
        if not shrunk_users and not shrunk_parties:
            return [], [], "wecom_recipients_removed"
        return shrunk_users, shrunk_parties, None

    async def send_card(
        self,
        meta_raw: Any,
        *,
        recipients: Iterable[str] | None = None,
        parties: Iterable[str] | None = None,
        pre_post_check: Callable[[], Any] | None = None,
        recipient_resolver: Callable[..., Any] | None = None,
    ) -> dict[str, Any]:
        """Validate + send one public WeCom card; returns fixed structured outcome."""
        meta = validate_wecom_meta(meta_raw)
        if meta is None:
            return _result("permanent", "wecom_invalid_payload")
        if meta.get("binding") != self._binding:
            return _result("cancelled", "wecom_binding_changed")
        requested = meta.get("to_users") if recipients is None else recipients
        requested_parties = meta.get("to_parties", ()) if parties is None else parties
        active = _canonical_recipients(requested, self._to_users)
        active_parties = _canonical_parties(requested_parties, self._to_parties)
        if not active and not active_parties:
            return _result("permanent", "wecom_no_recipients")
        token, token_err = await self._get_token()
        if token_err is not None or not token:
            return token_err or _result("retry", "wecom_token_retry:invalid_response")
        changed = await self._call_pre_post(pre_post_check)
        if changed:
            return _result("cancelled", changed)
        active, active_parties, auth_reason = await self._authorize_recipients(
            recipient_resolver, active, active_parties
        )
        if auth_reason:
            return _result("cancelled", auth_reason)
        payload = self._build_message_payload(meta, active, active_parties)
        data, post_err = await self._post_message(token, payload)
        if post_err is not None:
            return post_err
        outcome = self._classify_message_response(data or {}, active, active_parties)
        if outcome["category"] != "token_expired":
            return outcome
        # Only send-side 40014/42001 invalidates the token used by this request.
        await self._invalidate_token_if_same(token)
        token2, token_err2 = await self._get_token()
        if token_err2 is not None or not token2:
            return token_err2 or _result("permanent", "wecom_token_retry_exhausted")
        changed = await self._call_pre_post(pre_post_check)
        if changed:
            return _result("cancelled", changed)
        active, active_parties, auth_reason = await self._authorize_recipients(
            recipient_resolver, active, active_parties
        )
        if auth_reason:
            return _result("cancelled", auth_reason)
        # Re-send the exact same public content once with the new token and the
        # latest authorized recipient subset.
        payload = self._build_message_payload(meta, active, active_parties)
        data2, post_err2 = await self._post_message(token2, payload)
        if post_err2 is not None:
            return _result("permanent", "wecom_token_retry_exhausted")
        outcome2 = self._classify_message_response(data2 or {}, active, active_parties)
        if outcome2["category"] == "ok":
            return outcome2
        return _result("permanent", "wecom_token_retry_exhausted")


# ---------------------------------------------------------------------------
# Synthetic sanitized previews (explicitly marked mock data; not sent)
# ---------------------------------------------------------------------------
def _steal_title_brand_item(brand_text: str, item_text: str) -> str:
    """Deduplicate a brand prefix in WeCom steal titles using the same rules as TG."""
    brand_value = str(brand_text or "").strip()
    item_value = str(item_text or "").strip()
    if brand_value and item_value:
        brand_cf = unicodedata.normalize("NFKC", brand_value).casefold()
        item_cf = unicodedata.normalize("NFKC", item_value).casefold()
        if item_cf.startswith(brand_cf):
            idx = len(brand_cf)
            ascii_alnum = "abcdefghijklmnopqrstuvwxyz0123456789"
            has_ascii_boundary_conflict = (
                idx < len(item_cf)
                and brand_cf[-1] in ascii_alnum
                and item_cf[idx] in ascii_alnum
            )
            if not has_ascii_boundary_conflict:
                return item_value
    return " ".join(part for part in (brand_value, item_value) if part)


def render_wecom_steal_card(
    alert: dict[str, Any], *, url: str | None = None
) -> dict[str, Any] | None:
    """Build fixed textcard for steal_alert: title <=128B, plain description <=512B."""
    if not isinstance(alert, dict):
        return None
    link = validate_wecom_url(url if url is not None else alert.get("url"))
    if not link:
        return None
    deal_type = str(alert.get("deal_type") or "brand_steal")
    score = alert.get("score")
    has_score = isinstance(score, int) and not isinstance(score, bool)
    _ = deal_type
    badge = "🔥 囤货刚需"
    brand_text = _wecom_plain(alert.get("brand") or "")
    item_text = _wecom_plain(alert.get("item_name") or alert.get("title") or "")
    name = _steal_title_brand_item(brand_text, item_text) or "好价线索"
    category_tag = _wecom_plain(alert.get("category_tag") or "")
    title_plain = badge + "｜" + (f"{category_tag} · " if category_tag else "") + name
    title = truncate_utf8(title_plain, WECOM_TITLE_MAX_BYTES)
    lines: list[str] = []
    if has_score:
        lines.append(f"好价评分：{score} 分")
    price_text = _wecom_plain(alert.get("price_highlight") or "")
    if price_text:
        lines.append("价格亮点：" + price_text)
    why_text = _wecom_plain(alert.get("why_worth") or "")
    if why_text:
        lines.append("值得看：" + why_text)
    buy_text = _wecom_plain(strip_empty_buy_step_stubs(alert.get("how_to_buy") or ""))
    if buy_text:
        lines.append("买法：" + buy_text)
    source_parts = [
        _wecom_plain(alert.get("source_label") or ""),
        _wecom_plain(alert.get("published_text") or ""),
    ]
    source_text = "｜".join(p for p in source_parts if p)
    if source_text:
        lines.append("来源：" + source_text)
    lines.append("状态以页面为准")
    description = truncate_utf8("\n".join(lines), WECOM_DESC_MAX_BYTES)
    return {
        "version": WECOM_FORMAT_VERSION,
        "msgtype": "textcard",
        "title": title,
        "description": description,
        "url": link,
    }


def build_wecom_steal_notification(
    alert: dict[str, Any],
    settings: Any,
    *,
    url: str | None = None,
    to_users: Iterable[str] | None = None,
    to_parties: Iterable[str] | None = None,
    binding: str | None = None,
    source_article_id: str | None = None,
) -> dict[str, Any] | None:
    if not bool(getattr(settings, "wecom_configured", False)):
        return None
    if bool(getattr(settings, "dry_run", True)):
        return None
    configured_users = list(getattr(settings, "wecom_to_users", ()) or ())
    configured_parties = list(getattr(settings, "wecom_to_parties", ()) or ())
    if to_users is None and to_parties is None:
        requested_users: Any = configured_users
        requested_parties: Any = configured_parties
    else:
        requested_users = to_users if to_users is not None else ()
        requested_parties = to_parties if to_parties is not None else ()
    # Recipients only shrink against the current configured allowlist; @all never passes.
    users = intersect_recipients(requested_users, configured_users)
    parties = intersect_parties(requested_parties, configured_parties)
    if not users and not parties:
        return None
    bind = binding or wecom_binding_fingerprint(
        getattr(settings, "wecom_corp_id", ""), getattr(settings, "wecom_agent_id", None)
    )
    card = render_wecom_steal_card(alert, url=url)
    if card is None:
        return None
    meta = _make_public_meta(card, to_users=users, to_parties=parties, binding=bind)
    if validate_wecom_meta(meta) is None:
        return None
    return {
        "kind": WECOM_STEAL_KIND,
        "html_text": _plain_preview(card),
        "reply_markup_json": json.dumps({"wecom": meta}, ensure_ascii=False),
        "source_article_id": source_article_id,
    }


def mock_preview_cards() -> dict[str, dict[str, Any]]:
    """Return both card types built from synthetic data, marked as mock previews."""
    summary = {
        "tier": "normal",
        "card_kind": "deal",
        "effective_unit_price": 3.49,
        "standard_unit_label": "元/斤",
        "product_name": "示例牌 东北大米",
        "cash_total_cents": 3990,
        "rebate_cash_cents": 500,
        "effective_total_cents": 3490,
        "price_already_after_rebate": 0,
        "buy_quantity": 1,
        "packs_per_item": 1,
        "spec_summary": "5kg，共 10 斤",
        "rebate_desc": "",
        "rebate_points_text": "",
        "platform": "示例商城",
        "cohort_days": 12,
        "cohort_median_unit": 4.29,
        "how_to_buy": "领券后下单 1 件",
        "region_text": "示例地区除外",
        "region_warning": 1,
        "risk_flags_json": None,
        "size_missing_warning": 0,
        "buy_url": "",
        "source_url": "https://www.smzdm.com/p/900000001/",
        "main_image_url": "https://img.example.com/mock-main.jpg",
        "detail_image_url": None,
    }
    textcard = render_wecom_product_card(summary, photo_enabled=False)
    mock_image = type(
        "MockImage", (),
        {
            "mime": "image/jpeg",
            "url": "https://img.example.com/mock-main.jpg",
            "width": 640,
            "height": 640,
        },
    )()
    news = render_wecom_product_card(
        summary, trusted_product_image=mock_image, photo_enabled=True
    )
    return {"news": news or {}, "textcard": textcard or {}}


# ---------------------------------------------------------------------------
# Operator stop/rollback helper CLI (isolates/cancels pending+sending wecom:% rows)
# ---------------------------------------------------------------------------
def _cli(argv: list[str] | None = None) -> int:
    import argparse
    from app.db import cancel_wecom_tasks, count_wecom_pending_sending

    parser = argparse.ArgumentParser(description="deal-monitor WeCom queue safety tool")
    parser.add_argument("--db", required=True, help="path to core SQLite DB")
    parser.add_argument(
        "--cancel-pending", action="store_true",
        help="cancel all pending/sending wecom:% rows (rollback isolation)",
    )
    args = parser.parse_args(argv)
    if args.cancel_pending:
        cancelled = cancel_wecom_tasks(args.db, reason="operator_stop")
    else:
        cancelled = 0
    remaining = count_wecom_pending_sending(args.db)
    print(json.dumps({"cancelled": int(cancelled), "remaining_pending_sending": int(remaining)}))
    return 0 if remaining == 0 else 1


if __name__ == "__main__":  # pragma: no cover - operator CLI
    raise SystemExit(_cli())
