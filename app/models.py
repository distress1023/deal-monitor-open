"""Internal event model and tolerant webhook payload/response models."""
from __future__ import annotations

import json
from typing import Any, Optional

from pydantic import BaseModel, ConfigDict, Field, field_validator


def _coerce_text(value: Any) -> Any:
    """Coerce anything to text-friendly form; never reject a payload field."""
    if value is None:
        return None
    if isinstance(value, str):
        return value
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, (int, float)):
        return str(value)
    if isinstance(value, (dict, list, tuple)):
        try:
            return json.dumps(value, ensure_ascii=False)
        except (TypeError, ValueError):
            return str(value)
    return str(value)


class RawDeal(BaseModel):
    """Provider-agnostic normalized event passed from adapters into the pipeline."""

    model_config = ConfigDict(extra="ignore")

    source: str = "xianbao_unknown"
    title: str = ""
    content: str = ""
    markdown: str = ""
    summary: str = ""
    history_low: str = ""
    category_raw: str = ""
    price_raw: str = ""
    author: str = ""
    url: str = ""
    date: str = ""
    time: str = ""
    images: list[str] = Field(default_factory=list)
    # Internal raw-candidate provenance; never serialized into public cards.
    image_provenance: dict[str, Any] = Field(default_factory=dict, exclude=True, repr=False)
    raw_payload: str = ""
    extra: dict[str, Any] = Field(default_factory=dict)


class XianbaoWebhookPayload(BaseModel):
    """Tolerant schema for 线报酷 custom Webhook template.

    Every field is optional and coerced; unknown/extra fields are allowed so a
    template change or an unusual Content-Type never results in HTTP 422.
    """

    model_config = ConfigDict(extra="allow", populate_by_name=True)

    title: Optional[str] = None
    content: Optional[str] = None
    markdown: Optional[str] = None
    summary: Optional[str] = None
    history_low: Optional[str] = None
    category_raw: Optional[str] = None
    price_raw: Optional[str] = None
    author: Optional[str] = None
    url: Optional[str] = None
    date: Optional[str] = None
    time: Optional[str] = None

    @field_validator(
        "title",
        "content",
        "markdown",
        "summary",
        "history_low",
        "category_raw",
        "price_raw",
        "author",
        "url",
        "date",
        "time",
        mode="before",
    )
    @classmethod
    def _coerce_fields(cls, value: Any) -> Any:
        return _coerce_text(value)


class WebhookResponse(BaseModel):
    ok: bool = True
    event_id: int
    deduped: bool = False
