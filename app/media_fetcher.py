"""On-demand public media extraction for native Telegram photo cards.

Zero-ecommerce-direct rule:
  * Only the public SMZDM article page (https://www.smzdm.com/p/<digits>/) may be fetched.
  * Never opens "去购买" redirect links, never touches Taobao/JD/PDD product pages,
    never logs in, never fetches details for every inbound deal.
  * Article HTML and images are fetched directly (trust_env=False), never via TG_PROXY.
  * No retries; one HTML request per confirmed push card; total media budget <= 2.5s.
  * SSRF guard: strict HTTPS host whitelist (www.smzdm.com / *.zdmimg.com), no redirects,
    public-IP DNS validation; images must be JPEG/PNG/WEBP, <= 3 MB, with readable dimensions.
  * Source parsers are pluggable; non-SMZDM sources return None and keep text-only cards.
"""
from __future__ import annotations

import asyncio
import html as html_lib
import ipaddress
import json
import logging
import re
import socket
import struct
import time
from dataclasses import dataclass, field
from html.parser import HTMLParser
from typing import Any, Awaitable, Callable
from urllib.parse import parse_qsl, unquote, urljoin, urlsplit, urlunsplit

import httpx

logger = logging.getLogger("deal_monitor.media")

SOURCE_SMZDM = "smzdm"
SMZDM_ARTICLE_HOST = "www.smzdm.com"
IMAGE_HOST_SUFFIX = ".zdmimg.com"
IMAGE_HOST_EXACT = "zdmimg.com"

# Static direct-purchase link allowlist. These URLs are ONLY placed on Telegram
# inline buttons for the user's phone to open; the NAS never requests or follows them.
BUY_URL_ALLOWED_HOSTS = frozenset(
    {
        "go.smzdm.com",
        "u.jd.com",
        "item.jd.com",
        "item.m.jd.com",
        "m.jd.com",
        "3.cn",
        "pro.jd.com",
        "shop.jd.com",
        "mall.jd.com",
        "m.tb.cn",
        "s.click.taobao.com",
        "uland.taobao.com",
        "item.taobao.com",
        "detail.tmall.com",
        "chaoshi.tmall.com",
        "m.tmall.com",
        "h5.m.taobao.com",
        "market.m.taobao.com",
        "mobile.yangkeduo.com",
        "u.pinduoduo.com",
        "p.pinduoduo.com",
        "haohuo.jinritemai.com",
        "m.suning.com",
        "m.vip.com",
        "m.dangdang.com",
    }
)
_BUY_PRIORITY_CLASSES = frozenset(
    {
        "detail-product-header__cover-frame",
        "detail-buy-steps__link",
        "detail-buy-steps__buy-btn",
    }
)
_BUY_URL_CANDIDATE_RE = re.compile(
    r"(?i)(?:(?:https?:)?//)?(?:[a-z0-9-]+\.)+(?:com|cn|net)(?::\d+)?/[^\s<>\"'）)】\]，。；;]+"
)
ALLOWED_IMAGE_TYPES = ("image/jpeg", "image/png", "image/webp")
MAX_IMAGE_BYTES = 3 * 1024 * 1024
DEFAULT_BUDGET_SECONDS = 2.5
DEFAULT_MIN_INTERVAL_SECONDS = 1.0
MAX_IMAGE_DIMENSION = 12000
VERIFIED_WECOM_IMAGE_TIMEOUT_SECONDS = 2.0
VERIFIED_IMAGE_URL_MAX_CHARS = 2000
_IMAGE_HOST_LABEL_RE = re.compile(
    r"^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?(?:\.[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?)+$"
)
_BAD_PERCENT_RE = re.compile(r"%(?![0-9A-Fa-f]{2})")
DEFAULT_UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/120.0 Safari/537.36"
)
_SMZDM_PATH_RE = re.compile(r"^/p/(\d+)/?$")
_LOGIN_WALL_MARKERS = (
    "请登录",
    "登录后查看",
    "登录后可见",
    "安全验证",
    "人机验证",
    "滑动验证",
    "验证码",
    "captcha",
    "访问过于频繁",
    "请求过于频繁",
)
_THUMBNAIL_RE = re.compile(
    r"(?:_a(?:50|70|100|150|200|300|320)|_d(?:200|300)|_thumbnail|_thumb|_small|_s)\.(?:jpe?g|png|webp)(?:$|\?)",
    re.IGNORECASE,
)


@dataclass
class ArticleRef:
    source: str
    post_id: str
    canonical_url: str


@dataclass
class DownloadedImage:
    content: bytes
    mime: str
    width: int
    height: int
    url: str


@dataclass
class ParsedArticle:
    source: str
    post_id: str
    title: str
    main_image_url: str | None = None
    detail_image_url: str | None = None
    buy_steps: list[str] = field(default_factory=list)
    description_text: str = ""
    og_url: str = ""
    og_title: str = ""
    buy_url: str | None = None


@dataclass
class CardMedia:
    ref: ArticleRef
    title: str
    main_image_url: str | None = None
    product_image: DownloadedImage | None = None
    detail_image_url: str | None = None
    buy_steps: list[str] = field(default_factory=list)
    description_text: str = ""
    buy_url: str | None = None
    detail_image: DownloadedImage | None = None


# Alias for callers/tests.
ArticleMedia = ParsedArticle


# ---------------------------------------------------------------------------
# URL / SSRF validation
# ---------------------------------------------------------------------------
def _resolve_host_ips(host: str, resolver: Callable[[str], Any] | None = None) -> list[str] | None:
    """Resolve a hostname to IP strings. Returns None when resolution is unavailable."""
    try:
        if resolver is not None:
            result = resolver(host)
            if result is None:
                return None
            if isinstance(result, str):
                return [result]
            ips: list[str] = []
            for item in result:
                if isinstance(item, str):
                    ips.append(item)
                elif isinstance(item, (tuple, list)) and item:
                    # socket.getaddrinfo-like tuples or (ip, port)
                    ips.append(str(item[0]))
                else:
                    ips.append(str(item))
            return ips
        infos = socket.getaddrinfo(host, 443, type=socket.SOCK_STREAM)
        return [str(info[4][0]) for info in infos if info and len(info) >= 5]
    except Exception:
        return None


def _all_public_ips(ips: list[str]) -> bool:
    for raw in ips:
        try:
            ip = ipaddress.ip_address(str(raw).split("%", 1)[0])
        except ValueError:
            return False
        if not ip.is_global or ip.is_private or ip.is_loopback or ip.is_link_local or ip.is_reserved or ip.is_multicast or ip.is_unspecified:
            return False
    return True


def _host_has_public_dns(host: str, resolver: Callable[[str], Any] | None = None) -> bool:
    """DNS failure is tolerated (the actual request will fail); resolved private IPs are blocked."""
    ips = _resolve_host_ips(host, resolver)
    if ips is None:
        return True
    if not ips:
        return False
    return _all_public_ips(ips)


def validate_article_url(url: Any) -> ArticleRef | None:
    """Only https://www.smzdm.com/p/<digits>/ (no credentials, no weird port)."""
    text = str(url or "").strip()
    if not text or len(text) > 500:
        return None
    try:
        parts = urlsplit(html_lib.unescape(text))
    except ValueError:
        return None
    if parts.scheme.lower() != "https":
        return None
    if parts.username or parts.password:
        return None
    try:
        port = parts.port
    except ValueError:
        return None
    if port not in (None, 443):
        return None
    host = (parts.hostname or "").rstrip(".").lower()
    if host != SMZDM_ARTICLE_HOST:
        return None
    match = _SMZDM_PATH_RE.match(parts.path or "")
    if not match:
        return None
    post_id = match.group(1)
    if not post_id or post_id.startswith("0"):
        return None
    canonical = f"https://{SMZDM_ARTICLE_HOST}/p/{post_id}/"
    return ArticleRef(source=SOURCE_SMZDM, post_id=post_id, canonical_url=canonical)


def validate_buy_url(url: Any) -> str | None:
    """Validate a static direct-purchase URL for inline-button use only (no fetch).

    Only allowlisted HTTPS hosts, default port 443, no credentials, no whitespace/control
    characters; non-empty path. Anything else returns None.
    """
    text = html_lib.unescape(str(url or "")).strip()
    if not text or len(text) > 1900:
        return None
    text = text.replace("\\u002F", "/").replace("\\/", "/")
    if text.startswith("//"):
        text = "https:" + text
    if any(ord(ch) < 32 or ch.isspace() for ch in text):
        return None
    try:
        parts = urlsplit(text)
    except ValueError:
        return None
    if parts.scheme.lower() != "https":
        return None
    if parts.username or parts.password:
        return None
    try:
        port = parts.port
    except ValueError:
        return None
    if port not in (None, 443):
        return None
    host = (parts.hostname or "").rstrip(".").lower()
    if not host or host not in BUY_URL_ALLOWED_HOSTS:
        return None
    if not parts.path or parts.path == "/":
        return None
    return urlunsplit(("https", host, parts.path, parts.query, parts.fragment))


def extract_buy_url_from_text(text: Any) -> str | None:
    """Static extraction of the first validated HTTPS e-commerce URL from text (no requests)."""
    raw = str(text or "")
    if not raw.strip():
        return None
    raw = html_lib.unescape(raw).replace("\\u002F", "/").replace("\\/", "/")
    for match in _BUY_URL_CANDIDATE_RE.finditer(raw):
        candidate = match.group(0).rstrip(".,;!?)）】]}>\"'")
        if candidate.lower().startswith("http://"):
            continue
        if candidate.startswith("//"):
            candidate = "https:" + candidate
        elif not candidate.lower().startswith("https://"):
            # Protocol omitted in summary text: final URL is still HTTPS + allowlisted.
            candidate = "https://" + candidate
        valid = validate_buy_url(candidate)
        if valid:
            return valid
    return None


def validate_image_url(
    url: Any,
    *,
    resolver: Callable[[str], Any] | None = None,
    check_dns: bool = True,
) -> bool:
    """Allow only HTTPS images on zdmimg.com hosts; private/loopback targets are blocked."""
    text = str(url or "").strip()
    if not text or len(text) > 2000:
        return False
    if text.startswith("//"):
        text = "https:" + text
    try:
        parts = urlsplit(html_lib.unescape(text))
    except ValueError:
        return False
    if parts.scheme.lower() != "https":
        return False
    if parts.username or parts.password:
        return False
    try:
        port = parts.port
    except ValueError:
        return False
    if port not in (None, 443):
        return False
    host = (parts.hostname or "").rstrip(".").lower()
    if not host or not (host == IMAGE_HOST_EXACT or host.endswith(IMAGE_HOST_SUFFIX)):
        return False
    # Reject literal IPs / localhost even if someone crafts a weird host string.
    try:
        ipaddress.ip_address(host)
        return False
    except ValueError:
        pass
    if host in {"localhost"}:
        return False
    if not parts.path or parts.path == "/":
        return False
    if check_dns and not _host_has_public_dns(host, resolver):
        return False
    return True


def _validate_strict_zdm_image_url(url: Any) -> bool:
    """Strict framing/host/path validation for the WeCom final inner image."""
    if not isinstance(url, str) or not url:
        return False
    if url != url.strip() or len(url) > VERIFIED_IMAGE_URL_MAX_CHARS:
        return False
    if "\\" in url or "#" in url:
        return False
    if any(ord(ch) <= 32 or ch.isspace() or ord(ch) == 127 for ch in url):
        return False
    if _BAD_PERCENT_RE.search(url):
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
    if not host or host.endswith(".") or "%" in host:
        return False
    if host != IMAGE_HOST_EXACT and not host.endswith(IMAGE_HOST_SUFFIX):
        return False
    if not _IMAGE_HOST_LABEL_RE.fullmatch(host):
        return False
    try:
        ipaddress.ip_address(host)
        return False
    except ValueError:
        pass
    path = parts.path or ""
    if not path or path in {"/", "//"} or not path.startswith("/"):
        return False
    for segment in path.split("/"):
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
    if not re.search(r"\.(?:jpg|jpeg|png|webp)$", path, re.IGNORECASE):
        return False
    try:
        pairs = parse_qsl(parts.query, keep_blank_values=True)
    except Exception:
        return False
    for key, _value in pairs:
        low = str(key or "").strip().lower()
        if low in {
            "url", "u", "to", "target", "redirect", "redirect_uri", "redirect_url",
            "next", "return", "returnurl", "return_url", "goto", "jump", "link",
            "href", "continue", "callback",
        }:
            return False
        if any(tok in low for tok in ("token", "secret", "sign", "auth", "password", "session", "key")):
            return False
    return True


def validate_webhook_image_url(
    url: Any,
    *,
    resolver: Callable[[str], Any] | None = None,
    check_dns: bool = True,
) -> bool:
    """SSRF-safe validator for webhook-provided images (independent of zdmimg allowlist).

    Requires HTTPS, port None/443, no userinfo, length <=2000, non-empty non-root path,
    rejects literal IPs / localhost / single-label / .local/.internal/.lan/.home.arpa, and
    with check_dns=True is fail-closed: resolution failure or ANY non-public IP is rejected.
    """
    text = str(url or "").strip()
    if not text or len(text) > 2000:
        return False
    if any(ord(ch) < 32 or ch.isspace() for ch in text):
        return False
    if text.startswith("//"):
        text = "https:" + text
    try:
        parts = urlsplit(html_lib.unescape(text))
    except ValueError:
        return False
    if parts.scheme.lower() != "https":
        return False
    if "@" in parts.netloc or parts.username is not None or parts.password is not None:
        return False
    try:
        port = parts.port
    except ValueError:
        return False
    if port not in (None, 443):
        return False
    host = (parts.hostname or "").rstrip(".").lower()
    if not host or "." not in host:
        return False
    if not _IMAGE_HOST_LABEL_RE.fullmatch(host):
        return False
    if host == "localhost" or host.endswith((".localhost", ".local", ".internal", ".lan", ".home.arpa")):
        return False
    try:
        ipaddress.ip_address(host)
        return False
    except ValueError:
        pass
    if not parts.path or parts.path == "/":
        return False
    if check_dns:
        ips = _resolve_host_ips(host, resolver)
        if not ips or not _all_public_ips(ips):
            return False
    return True


def normalize_image_url(url: Any, *, base: str = "https://www.smzdm.com/") -> str | None:
    text = str(url or "").strip()
    if not text:
        return None
    text = html_lib.unescape(text)
    if text.startswith("//"):
        text = "https:" + text
    elif text.startswith("/"):
        text = urljoin(base, text)
    if not text.lower().startswith("https://"):
        return None
    return text


def looks_like_thumbnail(url: Any) -> bool:
    text = str(url or "")
    return bool(_THUMBNAIL_RE.search(text))


# ---------------------------------------------------------------------------
# v1.1.17: Webhook multi-image pure ordering + Guangdiu tutorial detection
# ---------------------------------------------------------------------------
GUANGDIU_IMAGE_HOST = "l.guangdiu.com"
_GUANGDIU_TOKEN_SPLIT_RE = re.compile(r"[/?&=,;|]+")
_GUANGDIU_DIGITS_RE = re.compile(r"^\d{1,6}$")


def _guangdiu_decoded_variants(text: str, max_rounds: int = 3) -> list[str]:
    variants = [text]
    current = text
    for _ in range(max_rounds):
        if "%" not in current:
            break
        nxt = unquote(current)
        if nxt == current:
            break
        variants.append(nxt)
        current = nxt
    return variants


def _guangdiu_dimension_scan(url: Any) -> tuple[bool, set[tuple[int, int]], bool]:
    """Return (exact_host, {(w,h)...}, ambiguous) for pure l.guangdiu.com URLs."""
    if not isinstance(url, str) or not url.strip():
        return False, set(), False
    text = html_lib.unescape(url.strip())
    try:
        parts = urlsplit(text)
    except ValueError:
        return False, set(), False
    host = (parts.hostname or "").rstrip(".").lower()
    if host != GUANGDIU_IMAGE_HOST:
        return False, set(), False
    raw_segments = [parts.path or "", parts.query or "", parts.fragment or ""]
    pairs: set[tuple[int, int]] = set()
    ambiguous = False
    seen_tokens: set[str] = set()
    for segment in raw_segments:
        if not segment:
            continue
        for variant in _guangdiu_decoded_variants(segment):
            if variant in seen_tokens:
                continue
            seen_tokens.add(variant)
            tokens = [
                tok.strip().lower()
                for tok in _GUANGDIU_TOKEN_SPLIT_RE.split(variant)
                if tok and tok.strip()
            ]
            i = 0
            while i < len(tokens):
                tok = tokens[i]
                if tok in {"w", "h"}:
                    if (
                        i + 3 < len(tokens)
                        and tokens[i + 1].isdigit()
                        and tokens[i + 2] in {"w", "h"}
                        and tokens[i + 2] != tok
                        and tokens[i + 3].isdigit()
                    ):
                        first_key = tok
                        first_val = int(tokens[i + 1])
                        second_val = int(tokens[i + 3])
                        width, height = (
                            (first_val, second_val)
                            if first_key == "w"
                            else (second_val, first_val)
                        )
                        pairs.add((width, height))
                        i += 4
                        continue
                    ambiguous = True
                    i += 1
                    continue
                i += 1
    return True, pairs, ambiguous


def is_guangdiu_tutorial_image(url: Any) -> bool:
    """Pure detector for Guangdiu tutorial/long-cover dimension directives (500x1500)."""
    host_ok, pairs, _ambiguous = _guangdiu_dimension_scan(url)
    if not host_ok:
        return False
    return (500, 1500) in pairs


def _is_guangdiu_standard_square(url: Any) -> bool:
    host_ok, pairs, ambiguous = _guangdiu_dimension_scan(url)
    if not host_ok or ambiguous:
        return False
    return pairs == {(800, 800)}


def is_guangdiu_standard_square_image(url: Any) -> bool:
    """True only for an unambiguous Guangdiu 800x800 transform URL."""
    return _is_guangdiu_standard_square(url)


def _is_guangdiu_unsuitable_for_main(url: Any) -> bool:
    if is_guangdiu_tutorial_image(url):
        return True
    host_ok, pairs, _ambiguous = _guangdiu_dimension_scan(url)
    if not host_ok:
        return False
    for width, height in pairs:
        if width > 0 and height > width * 2:
            return True
    return False


def _is_official_preferred_image_host(host: str) -> bool:
    return bool(
        host == "zdmimg.com"
        or host.endswith(".zdmimg.com")
        or host == "360buyimg.com"
        or host.endswith(".360buyimg.com")
        or host == "alicdn.com"
        or host.endswith(".alicdn.com")
    )


def _clean_webhook_image_candidate(raw: Any) -> str | None:
    if not isinstance(raw, str):
        return None
    text = html_lib.unescape(raw).strip()
    if not text:
        return None
    if text.startswith("//"):
        text = "https:" + text
    if not validate_webhook_image_url(text, check_dns=False):
        return None
    return text


def order_webhook_image_urls(image_urls: Any) -> list[str]:
    """Pure, network-free syntax filter/dedupe/ordering for Webhook images.

    Priority (stable within equal priority):
      0. non-thumbnail official hosts (zdmimg/360buyimg/alicdn) or Guangdiu 800x800
      1. other syntactic-valid non-thumbnail URLs
      2. thumbnails
    Known Guangdiu tutorial images (w/500/h/1500) are excluded.
    """
    if isinstance(image_urls, str):
        raw_items: list[Any] = [image_urls]
    elif image_urls is None or isinstance(image_urls, (bytes, bytearray)):
        raw_items = []
    else:
        try:
            raw_items = list(image_urls)
        except TypeError:
            raw_items = []
    cleaned: list[str] = []
    seen: set[str] = set()
    capped = 0
    stack: list[Any] = list(reversed(raw_items))
    while stack and capped < 512:
        item = stack.pop()
        capped += 1
        if isinstance(item, (list, tuple)):
            for sub in reversed(item):
                stack.append(sub)
            continue
        if isinstance(item, str) and item.startswith("//"):
            normalized = _clean_webhook_image_candidate(item)
        else:
            normalized = _clean_webhook_image_candidate(item)
        if not normalized:
            continue
        if is_guangdiu_tutorial_image(normalized):
            continue
        if normalized in seen:
            continue
        seen.add(normalized)
        cleaned.append(normalized)
    indexed: list[tuple[tuple[int, int], str]] = []
    for idx, url in enumerate(cleaned):
        try:
            host = (urlsplit(url).hostname or "").rstrip(".").lower()
        except ValueError:
            continue
        thumb = looks_like_thumbnail(url)
        preferred = _is_official_preferred_image_host(host) or _is_guangdiu_standard_square(url)
        if thumb:
            group = 2
        elif preferred:
            group = 0
        else:
            group = 1
        indexed.append(((group, idx), url))
    indexed.sort(key=lambda pair: pair[0])
    return [url for _key, url in indexed]


def _image_stem(url: str) -> str:
    name = urlsplit(str(url or "")).path.rsplit("/", 1)[-1].lower()
    match = re.match(r"([a-z0-9]+)\.(?:jpe?g|png|webp)", name)
    return match.group(1) if match else ""


# ---------------------------------------------------------------------------
# Pluggable source registry (future 好单/微博/etc. parsers can register here)
# ---------------------------------------------------------------------------
ArticleUrlResolver = Callable[[str], ArticleRef | None]
ArticleParser = Callable[..., ParsedArticle | None]

SOURCE_URL_RESOLVERS: dict[str, ArticleUrlResolver] = {SOURCE_SMZDM: validate_article_url}
SOURCE_PARSERS: dict[str, ArticleParser] = {}


def register_source_parser(source: str, resolver: ArticleUrlResolver, parser: ArticleParser) -> None:
    SOURCE_URL_RESOLVERS[source] = resolver
    SOURCE_PARSERS[source] = parser


def resolve_article_source(url: Any) -> ArticleRef | None:
    for source, resolver in SOURCE_URL_RESOLVERS.items():
        try:
            ref = resolver(url)
        except Exception:
            ref = None
        if ref is not None:
            return ref
    return None


# ---------------------------------------------------------------------------
# HTML parsing
# ---------------------------------------------------------------------------
class _SmzdmHTMLCollector(HTMLParser):
    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.metas: dict[str, str] = {}
        self.links: list[dict[str, str]] = []
        self.images: list[dict[str, str]] = []
        self.anchors: list[dict[str, str]] = []
        self.title_parts: list[str] = []
        self.h1_parts: list[str] = []
        self.description_parts: list[str] = []
        self.nuxt_scripts: list[str] = []
        self._in_title = False
        self._in_h1 = False
        self._in_desc = 0
        self._in_nuxt = False
        self._nuxt_buf: list[str] = []
        self._nuxt_id = ""

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        tag = tag.lower()
        attrs_dict = {str(k).lower(): (v if v is not None else "") for k, v in attrs}
        if tag == "meta":
            key = (attrs_dict.get("property") or attrs_dict.get("name") or "").strip().lower()
            if key and key not in self.metas and "content" in attrs_dict:
                self.metas[key] = attrs_dict.get("content", "").strip()
        elif tag == "link":
            self.links.append(attrs_dict)
        elif tag == "img":
            self.images.append(attrs_dict)
        elif tag == "a":
            self.anchors.append(attrs_dict)
        elif tag == "title":
            self._in_title = True
        elif tag == "h1":
            self._in_h1 = True
        elif tag == "br" and self._in_desc:
            self.description_parts.append("\n")
        elif tag == "p":
            prop = (attrs_dict.get("itemprop") or "").strip().lower()
            if prop == "description" and not self.description_parts:
                self._in_desc = 1
        elif tag == "script":
            self._nuxt_id = (attrs_dict.get("id") or "").strip()
            if self._nuxt_id == "__NUXT_DATA__":
                self._in_nuxt = True
                self._nuxt_buf = []

    def handle_startendtag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        if tag.lower() == "br" and self._in_desc:
            self.description_parts.append("\n")
        else:
            self.handle_starttag(tag, attrs)

    def handle_endtag(self, tag: str) -> None:
        tag = tag.lower()
        if tag == "title":
            self._in_title = False
        elif tag == "h1":
            self._in_h1 = False
        elif tag == "p" and self._in_desc:
            self._in_desc = 0
        elif tag == "script" and self._in_nuxt:
            self._in_nuxt = False
            self.nuxt_scripts.append("".join(self._nuxt_buf))

    def handle_data(self, data: str) -> None:
        if self._in_title:
            self.title_parts.append(data)
        if self._in_h1:
            self.h1_parts.append(data)
        if self._in_desc:
            self.description_parts.append(data)
        if self._in_nuxt:
            self._nuxt_buf.append(data)


def _norm_title(text: str) -> str:
    value = html_lib.unescape(str(text or "")).lower()
    value = re.sub(r"-\s*什么值得买\s*$", "", value)
    value = re.sub(r"[\s\-_|｜:：,，。.!！?？()（）\[\]【】<>《》\"'“”‘’]+", "", value)
    return value


def _titles_match(og_title: str, other_title: str) -> bool:
    a = _norm_title(og_title)
    b = _norm_title(other_title)
    if not a or not b:
        return True
    if a in b or b in a:
        return True
    # Allow short suffix/prefix decorations while still rejecting unrelated articles.
    shorter, longer = (a, b) if len(a) <= len(b) else (b, a)
    if len(shorter) >= 6:
        overlap = sum(1 for ch in set(shorter) if ch in longer)
        return overlap / max(1, len(set(shorter))) >= 0.72
    return False


def _clean_steps(description_text: str) -> list[str]:
    from app.deal_validation import filter_traffic_text
    text = html_lib.unescape(description_text or "").replace("\xa0", " ").replace("\r", "\n")
    # Drop traffic-diversion clauses/sentences before extracting display steps.
    text = filter_traffic_text(text)
    steps: list[str] = []
    for raw_line in text.splitlines():
        line = re.sub(r"[ \t]+", " ", raw_line).strip()
        if not line:
            continue
        # Split Chinese full-stop sentences but keep original wording/amounts untouched.
        parts = re.split(r"(?<=。)", line)
        for part in parts:
            part = part.strip()
            if part:
                steps.append(part[:220])
    # De-duplicate consecutive empty/identical fragments while preserving original order.
    out: list[str] = []
    for step in steps:
        if step and (not out or out[-1] != step):
            out.append(step)
    if len(out) > 8:
        out = out[:8]
    # Bound total storage while preserving leading original steps.
    total = 0
    bounded: list[str] = []
    for step in out:
        if total + len(step) > 620 and bounded:
            break
        bounded.append(step)
        total += len(step)
    return bounded


def _extract_nuxt_original_pairs(nuxt_text: str) -> list[tuple[str, str]]:
    """Parse Nuxt devalue JSON (no script execution) and collect thumb -> original URL pairs."""
    pairs: list[tuple[str, str]] = []
    if not nuxt_text:
        return pairs
    try:
        data = json.loads(nuxt_text)
    except (ValueError, TypeError):
        return pairs
    if not isinstance(data, list):
        return pairs

    def resolve_value(value: Any) -> Any:
        if isinstance(value, int) and 0 <= value < len(data):
            node = data[value]
            if isinstance(node, str):
                return node
            if isinstance(node, list):
                # e.g. ["ShallowReactive", 3] or redirect refs
                for item in node[1:]:
                    resolved = resolve_value(item)
                    if isinstance(resolved, str):
                        return resolved
        return value

    for node in data:
        if not isinstance(node, dict):
            continue
        original_keys = [k for k in node if str(k).lower() in {"original", "origin", "large", "originurl", "originalurl"}]
        if not original_keys:
            continue
        original_val = resolve_value(node.get(original_keys[0]))
        if not isinstance(original_val, str):
            continue
        thumb_val = None
        for key in ("thumb", "src", "url", "thumbnail", "thumburl"):
            if key in node:
                resolved = resolve_value(node.get(key))
                if isinstance(resolved, str):
                    thumb_val = resolved
                    break
        original_url = normalize_image_url(original_val)
        thumb_url = normalize_image_url(thumb_val) if thumb_val else None
        if original_url and not looks_like_thumbnail(original_url):
            pairs.append((thumb_url or "", original_url))
    return pairs


def _extract_description(collector: _SmzdmHTMLCollector) -> str:
    raw = "".join(collector.description_parts)
    raw = html_lib.unescape(raw).replace("\xa0", " ")
    lines = [re.sub(r"[ \t]+", " ", line).strip() for line in raw.splitlines()]
    return "\n".join(line for line in lines if line).strip()


def _extract_buy_url_from_html(html_text: str, collector: _SmzdmHTMLCollector) -> str | None:
    """Extract a purchase URL statically from anchors (buy-button priority) or HTML text."""
    prioritized: list[str] = []
    regular: list[str] = []
    for attrs in collector.anchors:
        classes = set((attrs.get("class") or "").split())
        rel = (attrs.get("rel") or "").lower()
        is_priority = bool(classes & _BUY_PRIORITY_CLASSES) or "sponsored" in rel
        for key in ("href", "data-href", "data-url", "data-link"):
            valid = validate_buy_url(attrs.get(key))
            if valid:
                (prioritized if is_priority else regular).append(valid)
                break
    if prioritized:
        return prioritized[0]
    if regular:
        return regular[0]
    decoded = html_lib.unescape(str(html_text or "")).replace("\\u002F", "/").replace("\\/", "/")
    return extract_buy_url_from_text(decoded)


def parse_smzdm_article(
    html_text: str,
    *,
    article_id: int | str | None = None,
    url: str | None = None,
    resolver: Callable[[str], Any] | None = None,
) -> ParsedArticle | None:
    """Parse a public SMZDM article page; validates identity (og:url/og:title)."""
    if not isinstance(html_text, str) or not html_text.strip():
        return None
    lower_html = html_text.lower()
    if any(marker.lower() in lower_html for marker in _LOGIN_WALL_MARKERS):
        return None
    collector = _SmzdmHTMLCollector()
    try:
        collector.feed(html_text)
        collector.close()
    except Exception:
        return None

    og_url = collector.metas.get("og:url", "")
    og_title = html_lib.unescape(collector.metas.get("og:title", "")).strip()
    ref = validate_article_url(og_url)
    if ref is None:
        return None
    if article_id is not None and str(ref.post_id) != str(article_id):
        return None
    if url:
        requested_ref = validate_article_url(url)
        if requested_ref is not None and requested_ref.post_id != ref.post_id:
            return None
    if not og_title:
        return None

    h1_text = re.sub(r"\s+", " ", "".join(collector.h1_parts)).strip()
    page_title = re.sub(r"\s+", " ", "".join(collector.title_parts)).strip()
    if h1_text and not _titles_match(og_title, h1_text):
        return None
    if not h1_text and page_title and not _titles_match(og_title, page_title):
        return None
    # Canonical link (if present) must point at the same article.
    for link in collector.links:
        rel = (link.get("rel") or "").lower()
        if "canonical" in rel and link.get("href"):
            canonical_abs = urljoin(ref.canonical_url, link.get("href"))
            canonical_ref = validate_article_url(canonical_abs)
            if canonical_ref is None or canonical_ref.post_id != ref.post_id:
                return None

    # Main product image: explicit product-header cover, fallback to og:image.
    main_image_url: str | None = None
    for attrs in collector.images:
        classes = (attrs.get("class") or "").split()
        if "detail-product-header__cover" in classes:
            candidate = None
            for key in ("src", "data-src", "data-original"):
                candidate = normalize_image_url(attrs.get(key))
                if candidate and validate_image_url(candidate, resolver=resolver, check_dns=False):
                    break
                candidate = None
            if candidate:
                main_image_url = candidate
                break
    if main_image_url is None:
        og_image = normalize_image_url(collector.metas.get("og:image", ""))
        if og_image and validate_image_url(og_image, resolver=resolver, check_dns=False):
            main_image_url = og_image

    # Price/order detail screenshot: only explicit order-screenshot region, never guessed suffix.
    detail_image_url: str | None = None
    nuxt_text = "\n".join(collector.nuxt_scripts)
    original_pairs: list[tuple[str, str]] = []
    for attrs in collector.images:
        classes = (attrs.get("class") or "").split()
        if "detail-order-images__img" not in classes:
            continue
        explicit = None
        for key in ("data-original", "data-origin-src", "data-origin", "data-large", "data-src"):
            cand = normalize_image_url(attrs.get(key))
            if cand and validate_image_url(cand, resolver=resolver, check_dns=False) and not looks_like_thumbnail(cand):
                explicit = cand
                break
        if explicit:
            detail_image_url = explicit
            break
        src = normalize_image_url(attrs.get("src"))
        if not src or not validate_image_url(src, resolver=resolver, check_dns=False):
            continue
        if not looks_like_thumbnail(src):
            detail_image_url = src
            break
        # Thumbnail only: use explicitly declared original URL from page data (if any).
        if nuxt_text and not original_pairs:
            original_pairs = _extract_nuxt_original_pairs(nuxt_text)
        if not original_pairs:
            # An explicit thumb/original pair may also be embedded in another inline JSON script.
            for raw_script in re.findall(r'<script[^>]*type="application/json"[^>]*>(.*?)</script>', html_text, flags=re.S | re.I):
                if raw_script.strip() and raw_script.strip() != nuxt_text.strip():
                    original_pairs = _extract_nuxt_original_pairs(raw_script)
                    if original_pairs:
                        break
        src_stem = _image_stem(src)
        chosen = None
        for thumb_url, original_url in original_pairs:
            if thumb_url and (thumb_url == src or _image_stem(thumb_url) == src_stem):
                chosen = original_url
                break
            if not thumb_url and src_stem and _image_stem(original_url) == src_stem:
                chosen = original_url
                break
        if chosen and validate_image_url(chosen, resolver=resolver, check_dns=False) and not looks_like_thumbnail(chosen):
            detail_image_url = chosen
        break

    description_text = _extract_description(collector)
    buy_steps = _clean_steps(description_text)
    buy_url = _extract_buy_url_from_html(html_text, collector)
    return ParsedArticle(
        source=SOURCE_SMZDM,
        post_id=ref.post_id,
        title=og_title,
        main_image_url=main_image_url,
        detail_image_url=detail_image_url,
        buy_steps=buy_steps,
        description_text=description_text,
        og_url=ref.canonical_url,
        og_title=og_title,
        buy_url=buy_url,
    )


# Backward/alias names for tests and callers.
parse_article_media = parse_smzdm_article
parse_smzdm_html = parse_smzdm_article
SOURCE_PARSERS[SOURCE_SMZDM] = parse_smzdm_article


# ---------------------------------------------------------------------------
# Image type / dimension validation (no external imaging library)
# ---------------------------------------------------------------------------
def detect_image_type(data: bytes) -> str | None:
    if len(data) >= 3 and data[:3] == b"\xff\xd8\xff":
        return "image/jpeg"
    if len(data) >= 8 and data[:8] == b"\x89PNG\r\n\x1a\n":
        return "image/png"
    if len(data) >= 12 and data[:4] == b"RIFF" and data[8:12] == b"WEBP":
        return "image/webp"
    return None


def read_image_dimensions(data: bytes, mime: str) -> tuple[int, int] | None:
    try:
        if mime == "image/png":
            if len(data) < 24 or data[12:16] != b"IHDR":
                return None
            width, height = struct.unpack(">II", data[16:24])
            return (int(width), int(height)) if width and height else None
        if mime == "image/jpeg":
            i = 2
            n = len(data)
            while i < n:
                if data[i] != 0xFF:
                    i += 1
                    continue
                while i < n and data[i] == 0xFF:
                    i += 1
                if i >= n:
                    return None
                marker = data[i]
                i += 1
                if marker in (0xD8, 0xD9) or 0xD0 <= marker <= 0xD7:
                    continue
                if i + 2 > n:
                    return None
                seg_len = struct.unpack(">H", data[i : i + 2])[0]
                if seg_len < 2 or i + seg_len > n:
                    return None
                if 0xC0 <= marker <= 0xCF and marker not in (0xC4, 0xC8, 0xCC):
                    if seg_len < 7:
                        return None
                    height, width = struct.unpack(">HH", data[i + 3 : i + 7])
                    return (int(width), int(height)) if width and height else None
                i += seg_len
            return None
        if mime == "image/webp":
            if len(data) < 30:
                return None
            chunk = data[12:16]
            if chunk == b"VP8X":
                width = 1 + int.from_bytes(data[24:27], "little")
                height = 1 + int.from_bytes(data[27:30], "little")
                return width, height
            if chunk == b"VP8 ":
                # Key frame header: bytes 26..30 are 14-bit width/height (little endian).
                if len(data) < 30:
                    return None
                w = struct.unpack("<H", data[26:28])[0] & 0x3FFF
                h = struct.unpack("<H", data[28:30])[0] & 0x3FFF
                return (w, h) if w and h else None
            if chunk == b"VP8L":
                if len(data) < 25 or data[20] != 0x2F:
                    return None
                bits = int.from_bytes(data[21:25], "little")
                w = (bits & 0x3FFF) + 1
                h = ((bits >> 14) & 0x3FFF) + 1
                return w, h
            return None
    except Exception:
        return None
    return None


# ---------------------------------------------------------------------------
# Fetcher
# ---------------------------------------------------------------------------
class MediaFetcher:
    """Direct (trust_env=False), no-retry, budgeted media fetcher with light rate limiting."""

    def __init__(
        self,
        *,
        transport: httpx.AsyncBaseTransport | None = None,
        resolver: Callable[[str], Any] | None = None,
        timeout: float = DEFAULT_BUDGET_SECONDS,
        min_interval: float = DEFAULT_MIN_INTERVAL_SECONDS,
        max_image_bytes: int = MAX_IMAGE_BYTES,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._client = httpx.AsyncClient(
            timeout=httpx.Timeout(float(timeout)),
            trust_env=False,
            follow_redirects=False,
            transport=transport,
            headers={"User-Agent": DEFAULT_UA, "Accept-Language": "zh-CN,zh;q=0.9"},
        )
        self._resolver = resolver
        self._timeout = float(timeout)
        self._min_interval = max(0.0, float(min_interval))
        self._max_image_bytes = int(max_image_bytes)
        self._clock = clock
        self._article_lock = asyncio.Lock()
        self._last_article_request = -1e9
        self._image_cache: dict[str, DownloadedImage] = {}
        self._image_cache_order: list[str] = []
        # Separate verified cache for WeCom-inner images; never touches TG image cache.
        self._verified_wecom_image_cache: dict[str, DownloadedImage] = {}
        self._verified_wecom_image_order: list[str] = []

    async def aclose(self) -> None:
        try:
            await self._client.aclose()
        except Exception:  # pragma: no cover
            pass

    def get_cached_image(self, url: str) -> DownloadedImage | None:
        return self._image_cache.get(str(url or ""))

    def _cache_image(self, image: DownloadedImage) -> None:
        self._image_cache[image.url] = image
        self._image_cache_order.append(image.url)
        while len(self._image_cache_order) > 24:
            old = self._image_cache_order.pop(0)
            if old != image.url:
                self._image_cache.pop(old, None)

    async def _throttle_article(self, deadline: float | None = None) -> None:
        if self._min_interval <= 0:
            return
        now = self._clock()
        wait = self._min_interval - (now - self._last_article_request)
        if wait > 0:
            if deadline is not None:
                wait = min(wait, max(0.0, float(deadline) - now))
            if wait > 0:
                await asyncio.sleep(min(wait, self._min_interval))

    @staticmethod
    def _decode_html(content: bytes, content_type: str = "") -> str:
        charset = "utf-8"
        match = re.search(r"charset=([\w\-]+)", content_type or "", re.I)
        if match:
            charset = match.group(1)
        for enc in (charset, "utf-8", "gb18030"):
            try:
                return content.decode(enc)
            except (UnicodeDecodeError, LookupError):
                continue
        return content.decode("utf-8", errors="replace")

    async def fetch_html(
        self,
        ref: ArticleRef,
        *,
        budget: float | None = None,
        deadline: float | None = None,
    ) -> str | None:
        """Fetch one public article page HTML (no redirects, no retries, non-200 aborts)."""
        canonical = validate_article_url(ref.canonical_url)
        if ref.source != SOURCE_SMZDM or canonical is None or canonical.canonical_url != ref.canonical_url:
            return None
        if not _host_has_public_dns(SMZDM_ARTICLE_HOST, self._resolver):
            return None
        async with self._article_lock:
            await self._throttle_article(deadline)
            if deadline is not None:
                remaining = float(deadline) - float(self._clock())
                if remaining <= 0.05:
                    return None
                timeout = min(float(self._timeout if budget is None else budget), remaining)
            else:
                timeout = float(self._timeout if budget is None else budget)
            timeout = max(0.1, timeout)
            self._last_article_request = self._clock()
            try:
                response = await asyncio.wait_for(
                    self._client.get(ref.canonical_url, timeout=httpx.Timeout(timeout)),
                    timeout=timeout,
                )
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.info("值得买原帖取图停止（%s）：%s", ref.canonical_url, type(exc).__name__)
                return None
        if response.status_code != 200:
            logger.info("值得买原帖返回 HTTP %s，停止且不重试", response.status_code)
            return None
        content_type = response.headers.get("content-type", "")
        if "html" not in content_type.lower() and content_type:
            return None
        text = self._decode_html(response.content, content_type)
        lower = text.lower()
        if any(marker.lower() in lower for marker in _LOGIN_WALL_MARKERS):
            logger.info("值得买原帖命中登录/验证页，降级纯文字")
            return None
        return text

    async def parse_url_once(self, article_url: str, *, budget: float | None = None) -> tuple[ArticleRef, ParsedArticle] | None:
        ref = resolve_article_source(article_url)
        if ref is None:
            return None
        html_text = await self.fetch_html(ref, budget=budget)
        if html_text is None:
            return None
        parser = SOURCE_PARSERS.get(ref.source)
        if parser is None:
            return None
        parsed = parser(html_text, article_id=ref.post_id, url=ref.canonical_url, resolver=self._resolver)
        if parsed is None:
            return None
        return ref, parsed

    async def download_image(
        self,
        url: str,
        *,
        deadline: float | None = None,
        use_cache: bool = True,
        allow_webhook_host: bool = False,
    ) -> DownloadedImage | None:
        if allow_webhook_host:
            valid_url = validate_webhook_image_url(url, resolver=self._resolver, check_dns=True)
        else:
            valid_url = validate_image_url(url, resolver=self._resolver, check_dns=True)
        if not valid_url:
            return None
        if use_cache and url in self._image_cache:
            return self._image_cache[url]
        timeout = self._timeout
        if deadline is not None:
            remaining = deadline - self._clock()
            if remaining <= 0.05:
                return None
            timeout = min(timeout, remaining)
        try:
            response = await asyncio.wait_for(
                self._client.get(url, timeout=httpx.Timeout(timeout)),
                timeout=timeout,
            )
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.info("图片下载停止（%s）：%s", url, type(exc).__name__)
            return None
        if response.status_code != 200:
            return None
        # Redirects are never followed; any Location / 3xx handled by != 200.
        content = response.content
        if not content or len(content) > self._max_image_bytes:
            return None
        declared = response.headers.get("content-length")
        if declared and declared.isdigit() and int(declared) > self._max_image_bytes:
            return None
        content_type = (response.headers.get("content-type") or "").split(";")[0].strip().lower()
        detected = detect_image_type(content)
        if detected not in ALLOWED_IMAGE_TYPES:
            return None
        if content_type and content_type not in ALLOWED_IMAGE_TYPES:
            return None
        if content_type and detected != content_type:
            return None
        dims = read_image_dimensions(content, detected)
        if not dims:
            return None
        width, height = dims
        if width <= 0 or height <= 0 or width > MAX_IMAGE_DIMENSION or height > MAX_IMAGE_DIMENSION:
            return None
        image = DownloadedImage(
            content=content, mime=detected, width=int(width), height=int(height), url=url
        )
        self._cache_image(image)
        return image

    async def fetch_webhook_image(
        self, image_urls: Any, *, budget: float | None = None
    ) -> DownloadedImage | None:
        """Compliant fallback image from webhook-provided images (non-thumb first, max 2 tries).

        Pure syntax/order filtering happens before any download; at most two download
        attempts are made under the shared budget. Known Guangdiu tutorial or long
        non-main images are skipped and the next candidate is attempted (still budgeted).
        """
        ordered = order_webhook_image_urls(image_urls)
        if not ordered:
            return None
        total_budget = float(self._timeout if budget is None else budget)
        deadline = self._clock() + max(0.01, total_budget)
        attempts = 0
        for url in ordered:
            if attempts >= 2:
                break
            if deadline - self._clock() <= 0.05:
                break
            if _is_guangdiu_unsuitable_for_main(url):
                continue
            attempts += 1
            try:
                image = await self.download_image(
                    url, deadline=deadline, use_cache=True, allow_webhook_host=True
                )
            except asyncio.CancelledError:
                raise
            except Exception:
                image = None
            if image is not None:
                # URL dimension hints are not proof of actual pixels: a Guangdiu
                # "square" URL may return an unusable tall image.  Treat that as
                # a failed candidate and continue within the same budget/limit.
                try:
                    host = (urlsplit(str(image.url or url)).hostname or "").rstrip(".").lower()
                except ValueError:
                    host = ""
                if host == GUANGDIU_IMAGE_HOST:
                    try:
                        width = int(getattr(image, "width", 0) or 0)
                        height = int(getattr(image, "height", 0) or 0)
                    except (TypeError, ValueError):
                        width = height = 0
                    ratio = (width / height) if height > 0 else 0.0
                    if (
                        width < 200
                        or height < 200
                        or ratio < 0.75
                        or ratio > 2.4
                    ):
                        # URL square hints are not pixel proof; a mislabeled
                        # Guangdiu candidate outside the usable ratio is skipped
                        # and counts against the same two-candidate budget.
                        continue
                return image
        return None

    def _cache_verified_wecom_image(self, image: DownloadedImage) -> None:
        self._verified_wecom_image_cache[image.url] = image
        self._verified_wecom_image_order.append(image.url)
        while len(self._verified_wecom_image_order) > 24:
            old = self._verified_wecom_image_order.pop(0)
            if old != image.url:
                self._verified_wecom_image_cache.pop(old, None)

    async def verify_wecom_cover_image(
        self,
        url: str,
        *,
        deadline: float | None = None,
        budget: float | None = None,
    ) -> DownloadedImage | None:
        """Strictly fetch/verify one final WeCom direct image (zdmimg only).

        Independent short timeout, shared deadline budget, strict fail-closed
        public DNS off the event loop, no redirects, streamed byte cap and
        separate cache. Never logs the URL/query.
        """
        if not _validate_strict_zdm_image_url(url):
            return None
        cached = self._verified_wecom_image_cache.get(url)
        if cached is not None:
            return cached
        try:
            host = (urlsplit(url).hostname or "").lower()
        except ValueError:
            return None
        try:
            ips = await asyncio.to_thread(_resolve_host_ips, host, self._resolver)
        except asyncio.CancelledError:
            raise
        except Exception:
            return None
        if not ips or not _all_public_ips(ips):
            return None
        now = float(self._clock())
        if deadline is None:
            total_budget = float(self._timeout if budget is None else budget)
            deadline = now + max(0.01, total_budget)
        remaining = float(deadline) - now
        if remaining <= 0.05:
            return None
        timeout = min(
            float(self._timeout),
            VERIFIED_WECOM_IMAGE_TIMEOUT_SECONDS,
            remaining,
        )
        if timeout <= 0.05:
            return None
        max_bytes = int(self._max_image_bytes)

        async def _stream_once() -> DownloadedImage | None:
            async with self._client.stream(
                "GET", url, timeout=httpx.Timeout(timeout)
            ) as response:
                if response.status_code != 200:
                    return None
                declared = response.headers.get("content-length")
                if declared is not None and declared.strip().isdigit():
                    if int(declared.strip()) > max_bytes:
                        return None
                content_type = (
                    (response.headers.get("content-type") or "").split(";")[0].strip().lower()
                )
                if content_type and content_type not in ALLOWED_IMAGE_TYPES:
                    return None
                chunks: list[bytes] = []
                total = 0
                async for chunk in response.aiter_bytes():
                    if not chunk:
                        continue
                    total += len(chunk)
                    if total > max_bytes:
                        return None
                    chunks.append(chunk)
                content = b"".join(chunks)
                if not content or len(content) > max_bytes:
                    return None
                detected = detect_image_type(content)
                if detected not in ALLOWED_IMAGE_TYPES:
                    return None
                if content_type and content_type != detected:
                    return None
                dims = read_image_dimensions(content, detected)
                if not dims:
                    return None
                width, height = dims
                if (
                    width <= 0
                    or height <= 0
                    or width > MAX_IMAGE_DIMENSION
                    or height > MAX_IMAGE_DIMENSION
                ):
                    return None
                return DownloadedImage(
                    content=content,
                    mime=detected,
                    width=int(width),
                    height=int(height),
                    url=url,
                )

        try:
            image = await asyncio.wait_for(_stream_once(), timeout=timeout)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.info("企微封面核验停止：%s", type(exc).__name__)
            return None
        if image is None:
            return None
        self._cache_verified_wecom_image(image)
        return image

    async def fetch_for_card(
        self, article_url: str, *, budget: float | None = None
    ) -> CardMedia | None:
        """One-shot article HTML + detail/main images within a unified remaining budget.

        Order: parse HTML -> keep steps/static buy_url -> download/validate price detail
        image first, then product main image, all inside the same total budget (default
        2.5s). Image timeout/failure never discards already parsed steps or buy_url.
        """
        total_budget = float(self._timeout if budget is None else budget)
        deadline = self._clock() + max(0.01, total_budget)
        try:
            result = await self._fetch_for_card_inner(article_url, deadline)
        except asyncio.CancelledError:
            raise
        except Exception:
            return None
        return result

    async def _fetch_for_card_inner(self, article_url: str, deadline: float) -> CardMedia | None:
        ref = resolve_article_source(article_url)
        if ref is None:
            return None
        if deadline - self._clock() <= 0.05:
            return None
        html_text = await self.fetch_html(ref, deadline=deadline)
        if html_text is None:
            return None
        parser = SOURCE_PARSERS.get(ref.source)
        if parser is None:
            return None
        parsed = parser(html_text, article_id=ref.post_id, url=ref.canonical_url, resolver=self._resolver)
        if parsed is None:
            return None
        # Parsed metadata is preserved immediately even if both image downloads time out.
        media = CardMedia(
            ref=ref,
            title=parsed.title,
            buy_steps=list(parsed.buy_steps),
            description_text=parsed.description_text,
            buy_url=parsed.buy_url,
        )
        # Unified remaining budget, priority: price/detail image -> product main image.
        detail_url = parsed.detail_image_url
        if detail_url and deadline - self._clock() > 0.05:
            detail_image = await self.download_image(detail_url, deadline=deadline, use_cache=True)
            if detail_image is not None:
                media.detail_image = detail_image
                media.detail_image_url = detail_url
        main_url = parsed.main_image_url
        if main_url and deadline - self._clock() > 0.05:
            product_image = await self.download_image(main_url, deadline=deadline, use_cache=True)
            if product_image is not None:
                media.product_image = product_image
                media.main_image_url = main_url
        return media


# Backward/alias name.
MediaFetch = MediaFetcher
