"""Payload adapters: provider-specific webhook JSON -> RawDeal."""
from app.adapters.xianbao import (
    KNOWN_SOURCE_LABELS,
    SOURCE_UNKNOWN,
    parse_xianbao_payload,
    resolve_source,
)

__all__ = ["KNOWN_SOURCE_LABELS", "SOURCE_UNKNOWN", "parse_xianbao_payload", "resolve_source"]
