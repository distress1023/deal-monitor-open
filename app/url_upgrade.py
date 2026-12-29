"""Pure, dependency-light URL helpers for official source links.

`upgrade_trusted_official_https` only upgrades a very narrow class of official
article URLs from HTTP to HTTPS. It never performs network I/O and never tries
to sanitize malformed input: invalid values are returned unchanged so callers
can reject the original value instead of accidentally accepting a cleaned URL.
"""
from __future__ import annotations

import re
import unicodedata
from typing import Any
from urllib.parse import parse_qsl, unquote, urlsplit

OFFICIAL_UPGRADE_HOSTS = frozenset({"new.xianbao.fun", "www.smzdm.com"})
MAX_UPGRADE_URL_BYTES = 2048

# Mirrors app.wecom query-key policy without importing wecom (avoids cycles).
_SENSITIVE_QUERY_KEY_RE = re.compile(
    r"(?:^|[_-])(?:token|secret|signature|sign|sig|auth|authorization|credential|"
    r"credentials|password|passwd|pwd|session|sessionid|ticket|apikey|api_key|"
    r"accesskey|access_key|key|openid|unionid|userid|user_id)(?:$|[_-])",
    re.IGNORECASE,
)
_REDIRECT_QUERY_KEYS = frozenset(
    {
        "url", "u", "to", "target", "redirect", "redirect_uri", "redirect_url",
        "next", "return", "returnurl", "return_url", "goto", "jump", "link",
        "href", "continue", "callback",
    }
)
_NETLOC_RE = re.compile(r"^(?P<host>[^:/?#@]+)(?::(?P<port>[0-9]*))?$")
_BAD_PERCENT_RE = re.compile(r"%(?![0-9A-Fa-f]{2})")
_SMZDM_ARTICLE_PATH_RE = re.compile(r"^/p/[1-9][0-9]*/?$")
_XIANBAO_ARTICLE_PATH_RE = re.compile(r"^/(?:[A-Za-z0-9_-]+/)?[0-9]+\.html$")


def is_trusted_official_article_upgrade(original: Any, upgraded: Any) -> bool:
    """True when an upgrade result still targets a valid official article path.

    Unchanged inputs are not an upgrade and return True; callers apply their own
    strict validation for already-HTTPS links. Changed official links must match
    the existing xianbao / weibo article shape or SMZDM /p/<id>/ article shape.
    """
    if not isinstance(original, str) or not isinstance(upgraded, str):
        return False
    if original == upgraded:
        return True
    try:
        parts = urlsplit(upgraded)
    except ValueError:
        return False
    host = (parts.hostname or "").lower()
    path = parts.path or ""
    if host == "www.smzdm.com":
        return bool(_SMZDM_ARTICLE_PATH_RE.fullmatch(path))
    if host == "new.xianbao.fun":
        return bool(_XIANBAO_ARTICLE_PATH_RE.fullmatch(path))
    return False


def _decode_key_variants(raw_key: str) -> list[str]:
    variants = [str(raw_key or "")]
    current = str(raw_key or "")
    for _ in range(2):
        decoded = unquote(current)
        if decoded == current:
            break
        variants.append(decoded)
        current = decoded
    return variants


def _query_has_blocked_key(raw_query: str) -> bool:
    if not raw_query:
        return False
    if _BAD_PERCENT_RE.search(raw_query):
        return True
    try:
        pairs = parse_qsl(raw_query, keep_blank_values=True)
    except Exception:
        return True
    for raw_key, _raw_value in pairs:
        for variant in _decode_key_variants(raw_key):
            normalized = unicodedata.normalize("NFKC", variant).strip().lower()
            if not normalized:
                continue
            # Also check keys after stripping whitespace inside the decoded name.
            compact = re.sub(r"\s+", "", normalized)
            for candidate in (normalized, compact):
                if candidate in _REDIRECT_QUERY_KEYS:
                    return True
                if _SENSITIVE_QUERY_KEY_RE.search(candidate):
                    return True
    return False


def _path_has_unsafe_segments(raw_path: str) -> bool:
    if not raw_path or not raw_path.startswith("/") or raw_path in {"/", "//"}:
        return True
    if _BAD_PERCENT_RE.search(raw_path):
        return True
    for segment in raw_path.split("/"):
        decoded = segment
        for _ in range(2):
            nxt = unquote(decoded)
            if nxt == decoded:
                break
            decoded = nxt
        if "/" in decoded or "\\" in decoded:
            return True
        if decoded.strip() in {".", ".."}:
            return True
    if not raw_path.strip("/"):
        return True
    return False


def upgrade_trusted_official_https(value: Any) -> Any:
    """Upgrade a trusted official HTTP article URL to HTTPS, else return input unchanged.

    Only exact hosts ``new.xianbao.fun`` and ``www.smzdm.com`` are eligible.
    The original raw string is validated before any stripping or truncation;
    malformed inputs are returned as-is and callers must not sanitize them into
    an externally usable URL afterwards.
    """
    if not isinstance(value, str):
        return value
    raw = value
    if not raw:
        return raw
    # Reject raw framing/encoding problems BEFORE urlsplit (which silently strips
    # leading/trailing whitespace/control characters on some Python versions).
    try:
        encoded = raw.encode("utf-8")
    except UnicodeEncodeError:
        return raw
    if not encoded or len(encoded) > MAX_UPGRADE_URL_BYTES:
        return raw
    if raw != raw.strip():
        return raw
    if "#" in raw or "\\" in raw:
        return raw
    for ch in raw:
        code = ord(ch)
        if code <= 32 or code == 127 or ch.isspace():
            return raw
        if unicodedata.category(ch) in {"Cc", "Cf", "Cs"}:
            return raw

    scheme_marker = raw.find("://")
    if scheme_marker <= 0:
        return raw
    scheme = raw[:scheme_marker]
    if scheme.lower() != "http":
        return raw
    authority_start = scheme_marker + 3
    slash = raw.find("/", authority_start)
    if slash < 0:
        # Pathless / root-like forms are rejected for this upgrade path.
        return raw
    netloc = raw[authority_start:slash]
    if not netloc or "@" in netloc:
        return raw
    if any(ch in netloc for ch in ("#", "?", "\\")):
        return raw
    match = _NETLOC_RE.fullmatch(netloc)
    if not match:
        return raw
    host_raw = match.group("host")
    port_raw = match.group("port")
    if host_raw.endswith("."):
        return raw
    host = host_raw.lower()
    if host not in OFFICIAL_UPGRADE_HOSTS:
        return raw
    if port_raw is not None:
        # Explicit :80 is accepted and removed; empty or any other port is rejected.
        if port_raw != "80":
            return raw

    rest = raw[slash:]
    if "#" in rest:
        return raw
    path_part, sep, query_part = rest.partition("?")
    if _path_has_unsafe_segments(path_part):
        return raw
    if _query_has_blocked_key(query_part):
        return raw

    # Rebuild using the original raw path/query bytes (preserves order, duplicates
    # and percent-encoding); only scheme, host case and default :80 change.
    return f"https://{host}{path_part}" + (f"?{query_part}" if sep else "")
