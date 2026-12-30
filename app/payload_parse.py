"""Shared webhook payload parsing for ingress and durable event recovery.

Pure functions, no network and no app-state dependency.  The same raw body must
produce the same mapping at ingest time and when re-parsed from ``event_log``.
"""
from __future__ import annotations

import json
import urllib.parse
from typing import Any

_UNPARSEABLE = object()


def _try_json(text: str) -> Any:
    try:
        return json.loads(text)
    except (TypeError, ValueError):
        return _UNPARSEABLE


def _json_string_to_mapping(text: str) -> dict[str, Any] | None:
    current: Any = text
    for _ in range(3):
        if not isinstance(current, str):
            return current if isinstance(current, dict) else None
        stripped = current.strip()
        if not stripped or stripped[0] not in "[{\"":
            return None
        parsed = _try_json(stripped)
        if parsed is _UNPARSEABLE:
            return None
        current = parsed
    return current if isinstance(current, dict) else None


def _flatten_form(raw_text: str) -> dict[str, Any]:
    pairs = urllib.parse.parse_qsl(raw_text, keep_blank_values=True)
    if not pairs:
        return {}
    out: dict[str, Any] = {}
    for key, value in pairs:
        if key in out:
            existing = out[key]
            if isinstance(existing, list):
                existing.append(value)
            else:
                out[key] = [existing, value]
        else:
            out[key] = value
    return out


def parse_webhook_payload(
    raw_text: Any, content_type: str | None = None
) -> dict[str, Any]:
    """Parse JSON/JSON-string/form-urlencoded/plain text predictably.

    JSON-object bodies win whenever valid JSON is present (same precedence as the
    historical ingress route).  URL-encoded form bodies preserve repeated fields as
    ordered lists instead of flattening them to only the first value.
    """
    text = str(raw_text or "")
    stripped = text.strip()
    content_lower = str(content_type or "").lower()
    if stripped:
        parsed = _try_json(stripped)
        if parsed is not _UNPARSEABLE:
            if isinstance(parsed, dict):
                return parsed
            if isinstance(parsed, str):
                nested = _json_string_to_mapping(parsed)
                if nested is not None:
                    return nested
                return {"text": parsed}
            return {"value": parsed}

    looks_like_form = "application/x-www-form-urlencoded" in content_lower or (
        "=" in stripped and not stripped.startswith(("{", "["))
    )
    if looks_like_form and stripped:
        try:
            flattened = _flatten_form(stripped)
        except Exception:
            flattened = {}
        if flattened:
            return flattened

    if stripped:
        return {"text": stripped}
    return {}
