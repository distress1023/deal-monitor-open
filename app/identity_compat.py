"""Compatibility identities for pre-v1.1.14 HTTP SMZDM posts.

v1.1.13 ``identity_from_deal`` fell back to ``url:<sha256(canonical)>>`` for
HTTP ``www.smzdm.com/p/<id>/`` links because the strict article validator only
accepted HTTPS. v1.1.14 upgrades those official HTTP links before derivation,
so new rows use the standard ``smzdm:<id>`` identity.

During the old row retention window, read paths must still recognize the
legacy ``url:<hash>`` identities that can be safely derived from an article ID
or an equivalent URL. We never mutate old rows and never guess IDs from
arbitrary URLs.
"""
from __future__ import annotations

import hashlib
import html
import re
import unicodedata
from typing import Any, Iterable
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

# Mirrors app.steal_radar._TRACKING_QUERY_KEYS / canonicalize_public_url.
_RADAR_TRACKING_KEYS = frozenset(
    {
        "utm_source", "utm_medium", "utm_campaign", "utm_term", "utm_content",
        "spm", "scm", "from", "source", "share", "share_from", "share_token",
        "ref", "referrer", "clickid", "gclid", "fbclid", "t", "timestamp",
        "scene", "channel", "track", "tracking", "aff", "affiliate",
    }
)
# Mirrors app.watches._TRACKING_QUERY_KEYS / normalize_watch_url.
_WATCH_TRACKING_KEYS = frozenset({"spm", "from", "ref"})
_SPACE_CTRL_RE = re.compile(r"[\x00-\x20\x7f]")


def _smzdm_id_from_identity(identity: str) -> str | None:
    text = str(identity or "").strip()
    if not text.startswith("smzdm:"):
        return None
    sid = text.split(":", 1)[1]
    if sid.isascii() and sid.isdigit():
        return sid
    return None


def radar_canonical_identity_for_url(url: Any) -> str | None:
    """Legacy v1.1.13 identity_from_deal fallback for an URL (safe derivation only)."""
    if not isinstance(url, str):
        return None
    text = html.unescape(url).strip()
    if not text or len(text) > 1900 or _SPACE_CTRL_RE.search(text):
        return None
    try:
        parts = urlsplit(text)
    except ValueError:
        return None
    if parts.scheme.lower() not in {"http", "https"}:
        return None
    host = (parts.hostname or "").rstrip(".").lower()
    if not host or parts.username or parts.password:
        return None
    query_pairs = []
    for key, value in parse_qsl(parts.query, keep_blank_values=False):
        kl = key.casefold()
        if kl in _RADAR_TRACKING_KEYS or kl.startswith("utm_"):
            continue
        query_pairs.append((key, value))
    query = urlencode(sorted(query_pairs), doseq=True)
    scheme = "https" if parts.scheme.lower() == "http" else parts.scheme.lower()
    path = parts.path or "/"
    canonical = urlunsplit((scheme, host, path, query, ""))
    digest = hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:32]
    return f"url:{digest}"


def watch_canonical_identity_for_url(url: Any) -> str | None:
    """Legacy watch_item_identity URL fallback shape (24-hex url:<hash>)."""
    if not isinstance(url, str):
        return None
    text = url.strip()
    if not text:
        return None
    try:
        parts = urlsplit(text)
    except ValueError:
        return None
    scheme = (parts.scheme or "").lower()
    host = (parts.hostname or "").lower()
    if scheme not in {"http", "https"} or not host:
        return None
    try:
        port = parts.port
    except ValueError:
        return None
    netloc = host
    if port and not ((scheme == "http" and port == 80) or (scheme == "https" and port == 443)):
        netloc = f"{host}:{port}"
    path = parts.path or "/"
    if len(path) > 1:
        path = path.rstrip("/")
    kept: list[tuple[str, str]] = []
    for key, value in parse_qsl(parts.query, keep_blank_values=True):
        low = key.lower()
        if low in _WATCH_TRACKING_KEYS or low.startswith("utm_") or low.startswith("share_"):
            continue
        kept.append((key, value))
    kept.sort(key=lambda kv: (kv[0], kv[1]))
    query = urlencode(kept)
    normalized = urlunsplit((scheme, netloc, path, query, ""))
    digest = hashlib.sha256(normalized.encode("utf-8")).hexdigest()[:24]
    return f"url:{digest}"


def _smzdm_legacy_variants(sid: str) -> list[str]:
    variants: list[str] = []
    # Radar legacy identity from canonical HTTPS/HTTP article URLs (with/without slash).
    for url in (
        f"https://www.smzdm.com/p/{sid}/",
        f"https://www.smzdm.com/p/{sid}",
        f"https://smzdm.com/p/{sid}/",
        f"https://smzdm.com/p/{sid}",
    ):
        ident = radar_canonical_identity_for_url(url)
        if ident:
            variants.append(ident)
    # Watch legacy url hash forms (old watch_item_identity before strict ID path).
    for url in (
        f"http://www.smzdm.com/p/{sid}/",
        f"https://www.smzdm.com/p/{sid}/",
        f"http://www.smzdm.com/p/{sid}",
        f"https://www.smzdm.com/p/{sid}",
    ):
        ident = watch_canonical_identity_for_url(url)
        if ident:
            variants.append(ident)
    return variants


def lookup_identity_variants(
    identity: Any, *, legacy_urls: Iterable[Any] = ()
) -> tuple[str, ...]:
    """Return the primary identity followed by safely derivable legacy identities."""
    primary = str(identity or "").strip()
    out: list[str] = []
    if primary:
        out.append(primary)
    sid = _smzdm_id_from_identity(primary)
    if sid:
        out.extend(_smzdm_legacy_variants(sid))
    for url in legacy_urls or ():
        if not isinstance(url, str) or not url.strip():
            continue
        radar_ident = radar_canonical_identity_for_url(url)
        if radar_ident:
            out.append(radar_ident)
        watch_ident = watch_canonical_identity_for_url(url)
        if watch_ident:
            out.append(watch_ident)
    # Stable dedupe preserving primary first.
    return tuple(dict.fromkeys(item for item in out if item))
