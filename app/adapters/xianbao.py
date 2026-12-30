"""线报酷 (xianbao.fun) custom Webhook adapter.

Template documented by 线报酷 (推送设置 -> 推送中心 -> 自定义 Webhook, 设备托管):

    {
      "title": "{标题}",
      "content": "{纯文字含链接}",
      "markdown": "{Markdown内容}",
      "summary": "{内容摘要}",
      "category_raw": "{分类名}",
      "price_raw": "{价格}",
      "author": "{楼主}",
      "url": "{链接}",
      "date": "{日期}",
      "time": "{时间}"
    }

The adapter is deliberately tolerant: Chinese variable names, alternate keys,
missing fields, numeric values and nested payloads are all accepted without
raising, because unknown template changes must not turn into 422/500 errors.

Source/channel labels are resolved from explicit payload fields (source/feed/
channel/...), then category_raw prefix, then URL host. An empty `content` is
never used to guess a source: when nothing stable matches we return
``xianbao_unknown``.
"""
from __future__ import annotations

import html
import json
import re
import unicodedata
import urllib.parse
from collections.abc import Mapping
from typing import Any

from app.models import RawDeal
from app.url_upgrade import (
    is_trusted_official_article_upgrade,
    upgrade_trusted_official_https,
)

SOURCE_UNKNOWN = "xianbao_unknown"
SOURCE_ZDM = "xianbao_zdm"
SOURCE_HAODAN = "xianbao_haodan"
SOURCE_WEIBO = "xianbao_weibo"
SOURCE_SITE = "xianbao_site"
SOURCE_MMB = "xianbao_mmb"

KNOWN_SOURCE_LABELS = frozenset(
    {SOURCE_UNKNOWN, SOURCE_ZDM, SOURCE_HAODAN, SOURCE_WEIBO, SOURCE_SITE, SOURCE_MMB}
)

# 官方 xianbao_push.py 的 feed 名 -> 来源 key 映射（push_19 / push_32 / 榜单流 / 本站 push_<分类>）。
_FEED_SOURCE_MAP: dict[str, str] = {
    "push": SOURCE_SITE,
    "push_19": SOURCE_ZDM,
    "push_32": SOURCE_MMB,
    "push_rank1h": SOURCE_SITE,
    "push_reping1h": SOURCE_SITE,
    "push_zdm1h": SOURCE_ZDM,
    "push_zdmrp": SOURCE_ZDM,
    "push_mmb1h": SOURCE_MMB,
    "push_mmbrp": SOURCE_MMB,
}

_EXPLICIT_SOURCE_KEYS: tuple[str, ...] = (
    "source",
    "feed",
    "channel",
    "from",
    "src",
    "origin",
    "provider",
    "site",
)

_KEY_ALIASES: dict[str, tuple[str, ...]] = {
    "title": ("title", "标题", "raw_title"),
    "content": ("content", "纯文字含链接", "纯文字内容", "text", "message", "msg", "body", "value"),
    "markdown": ("markdown", "Markdown内容", "md"),
    "summary": ("summary", "内容摘要"),
    "history_low": ("history_low", "历史低价", "历史低"),
    "category_raw": ("category_raw", "category", "分类名", "cate", "catename"),
    "price_raw": ("price_raw", "price", "价格"),
    "author": ("author", "楼主"),
    "url": ("url", "link", "链接"),
    "date": ("date", "日期"),
    "time": ("time", "时间"),
    "images": ("images", "image", "imgs", "pic", "图片"),
}

_ALL_KNOWN_KEYS = {key for aliases in _KEY_ALIASES.values() for key in aliases}

_URL_RE = re.compile(r"https?://[^\s<>\"'）)】\]]+", re.IGNORECASE)


def _to_text(value: Any) -> str:
    if value is None:
        return ""
    if isinstance(value, str):
        return value.strip()
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, (int, float)):
        return str(value)
    if isinstance(value, (dict, list, tuple)):
        try:
            return json.dumps(value, ensure_ascii=False)
        except (TypeError, ValueError):
            return str(value)
    return str(value).strip()


def _first_text(mapping: Mapping[str, Any], keys: tuple[str, ...]) -> str:
    for key in keys:
        if key in mapping:
            text = _to_text(mapping.get(key))
            if text:
                return text
    return ""


def _first_url(text: str) -> str:
    match = _URL_RE.search(text or "")
    return match.group(0).rstrip(".,;") if match else ""


def _first_url_field(mapping: Mapping[str, Any], keys: tuple[str, ...]) -> str:
    """Read an explicit URL field at its raw value before any trimming.

    The HTTP->HTTPS upgrade is attempted only on an actual string value and
    only before any strip/truncation. Invalid/unchanged values are returned
    as-is so downstream strict validators reject them instead of a cleaned
    URL being re-qualified.
    """
    for key in keys:
        if key not in mapping:
            continue
        raw = mapping.get(key)
        if isinstance(raw, str):
            if not raw.strip():
                continue
            upgraded = upgrade_trusted_official_https(raw)
            if not isinstance(upgraded, str):
                return raw
            if not is_trusted_official_article_upgrade(raw, upgraded):
                return raw
            return upgraded
        text = _to_text(raw)
        if text:
            return text
    return ""


def _fallback_title(content: str, markdown: str, summary: str = "") -> str:
    source = content or markdown or summary
    for line in source.splitlines():
        cleaned = line.strip().lstrip("#").strip()
        if cleaned:
            return cleaned[:60]
    return ""


def _classify_source_token(value: Any) -> str:
    """Map an explicit source/feed label or category prefix to a source tag."""
    token = _to_text(value).casefold()
    if not token:
        return ""
    if token in KNOWN_SOURCE_LABELS:
        return token
    if token in _FEED_SOURCE_MAP:
        return _FEED_SOURCE_MAP[token]
    if token.startswith("push_"):
        # Official feed_src_of(): only push_19 / push_32 / rank feeds are special;
        # every other push / push_<category> feed is site content.
        return SOURCE_SITE
    if "值得买" in token or "smzdm" in token:
        return SOURCE_ZDM
    if "好单" in token or "haodan" in token:
        return SOURCE_HAODAN
    if "微博" in token or "weibo" in token:
        return SOURCE_WEIBO
    if "慢慢买" in token or "manmanbuy" in token:
        return SOURCE_MMB
    if "本站" in token or "线报酷" in token or token in {"site", "xianbao", "xianbao.fun", "new.xianbao.fun"}:
        return SOURCE_SITE
    return ""


def resolve_source(data: Mapping[str, Any], url: str = "") -> str:
    """Resolve a distinguishable channel tag without guessing from empty content.

    Priority:
      1. explicit payload fields (source / feed / channel / from / ...)
      2. category_raw prefix (e.g. 值得买-… / 好单线报-… / 微博线报-… / 本站-…)
      3. URL host feature (smzdm.com -> zdm, xianbao.fun -> site)
      4. xianbao_unknown
    """
    for key in _EXPLICIT_SOURCE_KEYS:
        if key in data:
            label = _classify_source_token(data.get(key))
            if label:
                return label

    category_raw = _first_text(data, _KEY_ALIASES["category_raw"])
    if category_raw:
        head = re.split(r"[-_|/]", category_raw, maxsplit=1)[0].strip()
        label = _classify_source_token(head) or _classify_source_token(category_raw)
        if label:
            return label

    effective_url = url or _first_text(data, _KEY_ALIASES["url"])
    if not effective_url:
        body_text = _first_text(data, _KEY_ALIASES["content"]) or _first_text(data, _KEY_ALIASES["markdown"])
        effective_url = _first_url(body_text)
    if effective_url:
        try:
            host = (urllib.parse.urlparse(effective_url).hostname or "").casefold()
        except ValueError:
            host = ""
        if host:
            if host == "smzdm.com" or host.endswith(".smzdm.com"):
                return SOURCE_ZDM
            if host == "xianbao.fun" or host.endswith(".xianbao.fun"):
                return SOURCE_SITE

    return SOURCE_UNKNOWN


_SENSITIVE_IMAGE_TOKEN_RE = re.compile(
    r"(?:^|[/_.\-])(?:order|orders|screenshot|screenshots|screen[_-]?shot|"
    r"invoice|receipt|qrcode|qr[_-]?code|qr|private|payment|pay|proof|transfer|"
    r"transaction|alipay|wxpay|refund|tutorial|tutorials|dingdan|erweima|ewm)"
    r"(?:[/_.\-]|$)",
    re.IGNORECASE,
)
_SENSITIVE_CN_TERMS = (
    "订单", "截图", "截屏", "付款", "支付凭证", "支付截图", "凭证", "收据", "发票",
    "二维码", "收款码", "私人", "私密", "隐私", "教程", "聊天记录", "转账", "账单",
    "验证码", "余额截图",
)
_SENSITIVE_EN_TOKENS = frozenset({
    "order", "orders", "screenshot", "screenshots", "screen", "shot", "invoice",
    "receipt", "receipts", "qrcode", "qr", "private", "payment", "pay", "proof",
    "transfer", "transaction", "alipay", "wxpay", "refund", "tutorial", "tutorials",
    "dingdan", "erweima", "ewm",
})
_SENSITIVE_TOKEN_SPLIT_RE = re.compile(r"[^a-z0-9]+")
_CONTEXT_KEYS = (
    "role", "type", "kind", "usage", "purpose", "name", "filename", "file_name",
    "caption", "alt", "label", "tag", "tags", "category", "description",
)


def _normalize_probe_text(text: str) -> str:
    try:
        return unicodedata.normalize("NFKC", html.unescape(str(text or ""))).lower()
    except Exception:
        return str(text or "").lower()


def _probe_has_sensitive_tokens(text: str) -> bool:
    low = _normalize_probe_text(text)
    if not low:
        return False
    if any(term in low for term in _SENSITIVE_CN_TERMS):
        return True
    for token in _SENSITIVE_TOKEN_SPLIT_RE.split(low):
        if not token:
            continue
        if token in _SENSITIVE_EN_TOKENS:
            return True
        # order123 / receipt_2026 etc.  Keep ordinary words such as "border" safe.
        if re.fullmatch(r"(?:order|orders|receipt|receipts|invoice|screenshot|screenshots|qrcode|qr|payment|private|tutorial)s?\d*", token):
            return True
    return False


def _sensitive_probe_variants(url: str) -> list[str]:
    """Finite decoded/normalized views of a URL, query params and proxy inner URLs."""
    out: list[str] = []
    seen: set[str] = set()
    queue: list[tuple[str, int]] = [(str(url or ""), 0)]
    while queue and len(out) < 48:
        raw, depth = queue.pop(0)
        if not raw or len(raw) > 4096:
            continue
        current = raw
        for _ in range(3):
            normalized = _normalize_probe_text(current)
            if normalized and normalized not in seen:
                seen.add(normalized)
                out.append(normalized)
            if "%" not in current:
                break
            try:
                decoded = urllib.parse.unquote(current)
            except Exception:
                break
            if decoded == current:
                break
            current = decoded
        try:
            parts = urllib.parse.urlsplit(current)
        except ValueError:
            continue
        for segment in (parts.path, parts.query, parts.fragment):
            if not segment:
                continue
            for value in (segment, urllib.parse.unquote(segment)):
                normalized = _normalize_probe_text(value)
                if normalized and normalized not in seen:
                    seen.add(normalized)
                    out.append(normalized)
        if depth < 2 and parts.query:
            try:
                pairs = urllib.parse.parse_qsl(parts.query, keep_blank_values=True)
            except Exception:
                pairs = []
            for key, value in pairs[:24]:
                for item in (key, value):
                    if not isinstance(item, str) or not item:
                        continue
                    norm = _normalize_probe_text(item)
                    if norm and norm not in seen:
                        seen.add(norm)
                        out.append(norm)
                    # Nested proxy URL/query payloads (e.g. ?url=https%3A... or ?img=...)
                    if depth < 2 and (
                        "http" in item.lower() or "%3a" in item.lower() or "/" in item
                    ):
                        queue.append((item, depth + 1))
    return out


def _image_url_has_sensitive_hint(url: str, contexts: Any = None) -> bool:
    for probe in _sensitive_probe_variants(str(url or "")):
        if _probe_has_sensitive_tokens(probe):
            return True
    if isinstance(contexts, str):
        contexts = (contexts,)
    if contexts:
        try:
            for ctx in contexts:
                if isinstance(ctx, str) and _probe_has_sensitive_tokens(ctx):
                    return True
        except TypeError:
            pass
    return False


def resolve_image_access(provenance: Any, url: Any) -> str | None:
    """Resolve per-URL WeCom access from raw-candidate provenance.

    Return values: ``upload`` (direct + permanent poster eligible), ``direct``
    (legacy direct news only), ``blocked``, or ``None`` when the URL is not part
    of a non-empty webhook provenance policy map.
    """
    if not isinstance(provenance, dict) or not provenance:
        return "upload"
    if not isinstance(url, str) or not url:
        return "blocked"
    policies = provenance.get("policies") or {}
    if isinstance(policies, dict) and url in policies:
        value = str(policies.get(url) or "blocked")
        return value if value in {"upload", "direct", "blocked"} else "blocked"
    if bool(provenance.get("suspicious")):
        return "blocked"
    return None


def _extract_image_urls_with_evidence(
    data: Mapping[str, Any],
) -> tuple[list[str], dict[str, Any]]:
    """Bounded tolerant image extraction with raw per-candidate provenance."""
    from app.media_fetcher import (
        _guangdiu_dimension_scan,
        _is_official_preferred_image_host,
        looks_like_thumbnail,
        order_webhook_image_urls,
        validate_webhook_image_url,
    )

    max_raw_candidates = 64
    max_depth = 6
    max_nodes = 512
    max_text_len = 2048
    raw_candidates: list[str] = []
    raw_contexts: dict[str, list[str]] = {}
    scanned_urls = 0
    nodes = 0
    truncated = False

    def _visit(value: Any, depth: int, contexts: tuple[str, ...] = ()) -> None:
        nonlocal nodes, scanned_urls, truncated
        if depth > max_depth:
            if value not in (None, "", [], (), {}):
                truncated = True
            return
        if len(raw_candidates) >= max_raw_candidates:
            if value not in (None, "", [], (), {}):
                truncated = True
            return
        nodes += 1
        if nodes > max_nodes:
            if value not in (None, "", [], (), {}):
                truncated = True
            return
        if isinstance(value, str):
            if scanned_urls >= max_raw_candidates:
                truncated = True
                return
            text = value.strip()
            if not text:
                return
            scanned_urls += 1
            if len(text) > max_text_len:
                truncated = True
                return
            raw_candidates.append(text)
            if contexts:
                bucket = raw_contexts.setdefault(text, [])
                for ctx in contexts:
                    if ctx and ctx not in bucket:
                        bucket.append(ctx)
            return
        if isinstance(value, Mapping):
            local_contexts = list(contexts)
            for ctx_key in _CONTEXT_KEYS:
                if ctx_key not in value:
                    continue
                ctx_val = value.get(ctx_key)
                if isinstance(ctx_val, str) and ctx_val.strip():
                    local_contexts.append(ctx_val.strip()[:120])
                elif isinstance(ctx_val, (list, tuple)):
                    for sub in ctx_val[:8]:
                        if isinstance(sub, str) and sub.strip():
                            local_contexts.append(sub.strip()[:120])
            ctx_tuple = tuple(local_contexts)
            for key in ("url", "src", "image", "link"):
                if key in value:
                    if len(raw_candidates) >= max_raw_candidates:
                        if value.get(key) not in (None, "", [], (), {}):
                            truncated = True
                        break
                    _visit(value.get(key), depth + 1, ctx_tuple)
            return
        if isinstance(value, (list, tuple)):
            for item in value:
                if len(raw_candidates) >= max_raw_candidates:
                    if item not in (None, "", [], (), {}):
                        truncated = True
                    continue
                _visit(item, depth + 1, contexts)

    for key in _KEY_ALIASES["images"]:
        if key not in data:
            continue
        if len(raw_candidates) >= max_raw_candidates:
            if data.get(key) not in (None, "", [], (), {}):
                truncated = True
            break
        _visit(data.get(key), 0)

    distinct_valid: list[str] = []
    seen: set[str] = set()
    invalid_count = 0
    for raw in raw_candidates:
        text = raw
        try:
            import html as _html

            text = _html.unescape(text).strip()
        except Exception:
            text = raw.strip()
        if not text:
            continue
        if text.startswith("//"):
            text = "https:" + text
        if not validate_webhook_image_url(text, check_dns=False):
            invalid_count += 1
            continue
        if text in seen:
            continue
        seen.add(text)
        distinct_valid.append(text)

    tutorial_count = 0
    conflict_count = 0
    sensitive_count = 0
    ambiguous_count = 0
    distinct_n = len(distinct_valid)
    classifications: dict[str, str] = {}
    tutorial_urls: set[str] = set()
    for url in distinct_valid:
        try:
            parts = urllib.parse.urlsplit(url)
            host = (parts.hostname or "").rstrip(".").lower()
        except ValueError:
            host = ""
        sensitive = _image_url_has_sensitive_hint(url, raw_contexts.get(url))
        if host == "l.guangdiu.com":
            host_ok, pairs, ambiguous = _guangdiu_dimension_scan(url)
            is_tutorial = host_ok and (500, 1500) in pairs
            conflict = host_ok and (len(pairs) > 1 or ambiguous)
            standard_square = (
                host_ok and not ambiguous and pairs == {(800, 800)}
            )
            if is_tutorial:
                tutorial_count += 1
                tutorial_urls.add(url)
                classifications[url] = "tutorial"
                continue
            if conflict:
                conflict_count += 1
                classifications[url] = "conflict"
                continue
            if sensitive:
                sensitive_count += 1
                classifications[url] = "sensitive"
                continue
            if standard_square:
                classifications[url] = "guangdiu_standard"
                continue
            # Plain Guangdiu URL: only a single distinct non-tutorial candidate
            # can keep legacy direct-link eligibility; multi-image role unknown.
            if distinct_n > 1:
                ambiguous_count += 1
                classifications[url] = "guangdiu_plain_ambiguous"
            else:
                classifications[url] = "guangdiu_plain_single"
            continue
        if _is_official_preferred_image_host(host) or host in {
            "img01.sogoucdn.com", "img02.sogoucdn.com",
            "img03.sogoucdn.com", "img04.sogoucdn.com",
        }:
            if sensitive:
                sensitive_count += 1
                classifications[url] = "sensitive"
            elif looks_like_thumbnail(url):
                classifications[url] = "official_thumbnail"
            else:
                classifications[url] = "official"
            continue
        # Generic public Webhook images are TG-only; they are never trusted as a
        # WeCom direct/upload source and do not veto an independent trusted candidate.
        if sensitive:
            sensitive_count += 1
        ambiguous_count += 1
        classifications[url] = "generic"

    # Global blocking is reserved for explicit safety doubts/truncation and for a
    # post with no upload-capable main but a tutorial/ambiguous mix.  A generic
    # unrelated TG image is blocked per candidate and cannot poison a qualified main.
    has_uploadable_main = any(
        classifications.get(url) in {"official", "guangdiu_standard"}
        for url in distinct_valid
    )
    suspicious = bool(
        truncated
        or conflict_count
        or sensitive_count
        or (
            not has_uploadable_main
            and tutorial_count > 0
            and ambiguous_count > 0
        )
    )
    policies: dict[str, str] = {}
    for url in distinct_valid:
        kind = classifications.get(url, "generic")
        if suspicious:
            policies[url] = "blocked"
        elif kind in {"guangdiu_standard", "official"}:
            policies[url] = "upload"
        elif kind in {"guangdiu_plain_single", "official_thumbnail"}:
            policies[url] = "direct"
        else:
            policies[url] = "blocked"

    valid = [url for url in distinct_valid if url not in tutorial_urls]
    ordered = order_webhook_image_urls(valid)
    images = ordered[:8]
    evidence = {
        "version": 1,
        "raw_candidates": len(raw_candidates),
        "invalid_count": invalid_count,
        "distinct_count": distinct_n,
        "tutorial_count": tutorial_count,
        "conflict_count": conflict_count,
        "sensitive_count": sensitive_count,
        "ambiguous_count": ambiguous_count,
        "truncated": bool(truncated),
        "suspicious": suspicious,
        "policies": policies,
        "selected": list(images),
    }
    return images, evidence


def _extract_image_urls(data: Mapping[str, Any]) -> list[str]:
    """Bounded tolerant parse: filter tutorial/invalid, then priority-order up to 8."""
    images, _evidence = _extract_image_urls_with_evidence(data)
    return images


def parse_xianbao_payload(payload: Mapping[str, Any] | Any, raw_text: str = "") -> RawDeal:
    """Convert a decoded 线报酷 webhook payload into the standard RawDeal."""
    if isinstance(payload, Mapping):
        data: dict[str, Any] = dict(payload)
    else:
        data = {"value": payload}

    # Tolerate a nested {"data": {...}} envelope when no known key is at top level.
    if not (_ALL_KNOWN_KEYS & set(data.keys())) and isinstance(data.get("data"), Mapping):
        data = dict(data["data"])

    title = _first_text(data, _KEY_ALIASES["title"])
    content = _first_text(data, _KEY_ALIASES["content"])
    markdown = _first_text(data, _KEY_ALIASES["markdown"])
    summary = _first_text(data, _KEY_ALIASES["summary"])
    history_low = _first_text(data, _KEY_ALIASES["history_low"])
    category_raw = _first_text(data, _KEY_ALIASES["category_raw"])
    price_raw = _first_text(data, _KEY_ALIASES["price_raw"])
    author = _first_text(data, _KEY_ALIASES["author"])
    url = _first_url_field(data, _KEY_ALIASES["url"])
    date = _first_text(data, _KEY_ALIASES["date"])
    time_text = _first_text(data, _KEY_ALIASES["time"])
    images, image_provenance = _extract_image_urls_with_evidence(data)

    if not content and markdown:
        content = markdown
    if not title:
        title = _fallback_title(content, markdown, summary)
    if not url:
        fallback_url = _first_url(content) or _first_url(markdown)
        if fallback_url:
            upgraded = upgrade_trusted_official_https(fallback_url)
            if isinstance(upgraded, str) and is_trusted_official_article_upgrade(
                fallback_url, upgraded
            ):
                url = upgraded
            else:
                url = fallback_url
    source = resolve_source(data, url=url)

    extra = {str(k): v for k, v in data.items() if str(k) not in _ALL_KNOWN_KEYS}
    if not raw_text:
        try:
            raw_text = json.dumps(data, ensure_ascii=False)
        except (TypeError, ValueError):
            raw_text = str(data)

    return RawDeal(
        source=source,
        title=title,
        content=content,
        markdown=markdown,
        summary=summary,
        history_low=history_low,
        category_raw=category_raw,
        price_raw=price_raw,
        author=author,
        url=url,
        date=date,
        time=time_text,
        images=images,
        image_provenance=image_provenance,
        raw_payload=raw_text,
        extra=extra,
    )
