"""Independent lightweight product price memory.

This module intentionally lives OUTSIDE ``price_history`` and monthly reports:
it remembers the last/min price seen for a normalized product identity
(brand + category + series_or_product + spec_hint, including paper size/layers),
including spec-incomplete quotes that never enter the strict unit-price ledger.

Observations are stored in ``price_memory_observations`` and the aggregate
``product_price_memory`` row is derived from active (is_deleted=0) observations,
so ``[❌ 算错了]`` can soft-delete one bad observation and rebuild recent/min prices.
"""
from __future__ import annotations

import hashlib
from contextlib import closing
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
from typing import Any

from app.calculator import (
    CONTROLLED_CATEGORIES,
    PAPER_ZHANG_REJECT_REASONS,
    PROCESSED_MEAT_RISK_FLAG,
    _dec,
    _normalize_price_scope,
    _unit_key,
    compute_price,
    normalize_tissue_size,
    normalize_unit_for_category,
    pricing_uncertainties,
    validate_import_evidence,
    validate_paper_zhang_chou,
)
from app.categories import custom_category_config, valid_custom_categories
from app.db import connect
from app.deal_validation import (
    PRICE_CONFLICT_REASONS,
    global_product_exclusion_reason,
    validate_price_fields,
)
from app.prefilter import normalize_field_text

PRICE_MEMORY_DROP_PERCENT = 5
_CENT = Decimal("1")
_HUNDRED = Decimal("100")


@dataclass(frozen=True)
class PriceMemoryObservation:
    memory_key: str
    brand: str
    category: str
    series_or_product: str
    spec_hint: str
    spec_text: str
    price_cents: int
    missing_weight: bool
    pack_count_unknown: bool = False
    tissue_size: str = ""
    tissue_layers: int | None = None


def _get(obj: Any, key: str, default: Any = None) -> Any:
    if isinstance(obj, dict):
        return obj.get(key, default)
    return getattr(obj, key, default)


def _fmt_num(value: Any) -> str:
    try:
        f = float(value)
    except (TypeError, ValueError):
        return "0"
    if abs(f - round(f)) < 1e-9:
        return str(int(round(f)))
    return f"{f:.4f}".rstrip("0").rstrip(".")


def _positive_int(value: Any) -> int | None:
    if value is None or isinstance(value, bool):
        return None
    d = _dec(value)
    if d is None or d <= 0 or d != d.to_integral_value():
        return None
    try:
        n = int(d)
    except (OverflowError, ValueError):
        return None
    return n if n <= 1_000_000 else None


def _cents(value: Decimal) -> int | None:
    try:
        q = (value * _HUNDRED).quantize(_CENT, rounding=ROUND_HALF_UP)
    except (InvalidOperation, ValueError, OverflowError):
        return None
    if not q.is_finite():
        return None
    try:
        return int(q)
    except (OverflowError, ValueError):
        return None


def _canonical_unit_part(value: Decimal, unit: str) -> str:
    if unit == "g":
        return f"{_fmt_num(value)}g"
    if unit == "kg":
        return f"{_fmt_num(value * Decimal('1000'))}g"
    if unit == "斤":
        return f"{_fmt_num(value * Decimal('500'))}g"
    if unit == "ml":
        return f"{_fmt_num(value)}ml"
    if unit == "L":
        return f"{_fmt_num(value * Decimal('1000'))}ml"
    return f"{_fmt_num(value)}{unit}"


def _has_gate_evidence(analysis: Any, category: str = "") -> bool:
    """Same trust gates that guard the strict calculator ledger."""
    if _get(analysis, "is_target_deal", False) is not True:
        return False
    confidence = str(_get(analysis, "parse_confidence", "") or "").strip().lower()
    if confidence != "high":
        return False
    evidence_raw = _get(analysis, "evidence_quotes", []) or []
    if isinstance(evidence_raw, str):
        evidence_raw = [evidence_raw]
    if not isinstance(evidence_raw, (list, tuple)) or not any(str(x).strip() for x in evidence_raw):
        return False
    if pricing_uncertainties(analysis, category):
        return False
    return True


def _explicit_price_cents(analysis: Any, calc: Any, buy: int | None) -> int | None:
    """Return the clear cash/asked price in cents even if spec/quantity is incomplete."""
    if calc is not None and getattr(calc, "ok", False) and getattr(calc, "order_total_known", False):
        cash_cents = int(getattr(calc, "cash_total_cents", 0) or 0)
        if cash_cents > 0:
            return cash_cents
    scope = _normalize_price_scope(analysis)
    if scope not in {"order_total", "per_item", "per_pack"}:
        return None
    price = _dec(_get(analysis, "final_cash_price"))
    if price is None or price <= 0:
        return None
    raw_packs = _get(analysis, "packs_per_item")
    packs = _positive_int(raw_packs) if raw_packs not in (None, "") else None
    raw_buy = _get(analysis, "buy_quantity")
    if raw_buy not in (None, "") and buy is None and scope in {"per_item", "per_pack"}:
        return None
    if scope == "order_total":
        total = price
    elif scope == "per_item":
        total = price * Decimal(buy or 1)
    else:
        total = price * Decimal(packs or 1) * Decimal(buy or 1)
    cents = _cents(total)
    return cents if cents and cents > 0 else None


def build_price_memory_observation(
    *,
    deal: Any,
    analysis: Any,
    calc: Any,
    custom_categories: dict[str, Any] | None = None,
    rules: Any = None,
) -> PriceMemoryObservation | None:
    """Create a normalized observation from a gated target quote with a clear price."""
    category = str(_get(analysis, "category", "") or "").strip()
    if rules is not None and global_product_exclusion_reason(
        title=str(getattr(deal, "title", "") or ""),
        summary=str(getattr(deal, "summary", "") or ""),
        content=str(getattr(deal, "content", "") or ""),
        rules=rules,
    ):
        return None
    title_text = str(getattr(deal, "title", "") or "")
    summary_text = str(getattr(deal, "summary", "") or "")
    if calc is None:
        # Direct calc=None callers must still use the same paper 张/抽 validation
        # before any raw model fields can be read into memory.
        computed = compute_price(
            analysis,
            title=title_text,
            summary=summary_text,
            custom_categories=custom_categories,
        )
        if (
            computed.invalid_reason == "quantity_conflict"
            or computed.invalid_reason in PAPER_ZHANG_REJECT_REASONS
            or validate_paper_zhang_chou(
                category=category, title=title_text, summary=summary_text, analysis=analysis
            )[0]
        ):
            return None
    elif str(getattr(calc, "invalid_reason", "") or "") in PAPER_ZHANG_REJECT_REASONS:
        return None
    if validate_price_fields(
        analysis,
        title=str(getattr(deal, "title", "") or ""),
        summary=str(getattr(deal, "summary", "") or ""),
        price_raw=str(getattr(deal, "price_raw", "") or ""),
        custom_categories=custom_categories,
        check_explicit_cash=bool(rules is not None),
    ) in PRICE_CONFLICT_REASONS:
        return None
    if not _has_gate_evidence(analysis, category):
        return None
    custom_cfg = (
        custom_category_config(category, custom_categories)
        if category not in CONTROLLED_CATEGORIES
        else None
    )
    if category not in CONTROLLED_CATEGORIES and custom_cfg is None:
        return None
    if custom_cfg is not None and calc is None:
        calc = compute_price(
            analysis,
            title=str(getattr(deal, "title", "") or ""),
            summary=str(getattr(deal, "summary", "") or ""),
            custom_categories=custom_categories,
        )
    invalid_reason = str(getattr(calc, "invalid_reason", "") or "") if calc is not None else ""
    if invalid_reason in {
        "non_import", "out_of_range", "quantity_conflict",
        *PRICE_CONFLICT_REASONS, *PAPER_ZHANG_REJECT_REASONS,
    }:
        return None
    if calc is not None and validate_paper_zhang_chou(
        category=category, title=title_text, summary=summary_text, analysis=analysis
    )[0]:
        return None
    if invalid_reason == "missing_spec" and str(getattr(calc, "detail", "") or "").startswith(
        "roll_paper_"
    ):
        return None
    if custom_cfg is not None:
        # Custom memory only accepts fully valid/display-partial quotes after unit,
        # range and import validation (never unit conflicts / out-of-range / failed import).
        if calc is None or not getattr(calc, "ok", False):
            return None
        if bool(custom_cfg.get("import_only", False)):
            title = str(getattr(deal, "title", "") or "")
            summary = str(getattr(deal, "summary", "") or "")
            if getattr(calc, "is_import_verified", False):
                pass
            else:
                ok_import, _why = validate_import_evidence(analysis, title, summary)
                if not ok_import:
                    return None
    brand_raw = str(_get(analysis, "brand", "") or getattr(calc, "brand", "") or "").strip()
    series_raw = str(
        _get(analysis, "series_or_product", "") or getattr(calc, "series_or_product", "") or ""
    ).strip()
    brand_norm = normalize_field_text(brand_raw)
    series_norm = normalize_field_text(series_raw)
    if not brand_norm or not series_norm:
        return None
    raw_buy = _get(analysis, "buy_quantity", None)
    buy_present = raw_buy not in (None, "") and str(raw_buy).strip() != ""
    buy = _positive_int(raw_buy) if buy_present else None
    # buy_quantity=None (or invalid) means unknown total pieces: NEVER merge with qty=1.
    pack_count_unknown = buy is None
    price_cents = _explicit_price_cents(analysis, calc, buy)
    if not price_cents:
        return None

    unit_value = _dec(getattr(calc, "unit_spec_value", None)) if calc is not None else None
    if unit_value is None or unit_value <= 0:
        unit_value = _dec(_get(analysis, "unit_spec_value"))
    unit_raw = getattr(calc, "unit_spec_unit", None) if calc is not None else None
    if not unit_raw:
        unit_raw = _get(analysis, "unit_spec_unit", "")
    if custom_cfg is not None:
        unit_norm = normalize_unit_for_category(unit_raw, category, custom_categories)
    else:
        unit_norm = _unit_key(unit_raw)
    packs = _positive_int(getattr(calc, "packs_per_item", None)) if calc is not None else None
    if packs is None:
        packs = _positive_int(_get(analysis, "packs_per_item"))

    existing_spec = ""
    if calc is not None:
        existing_spec = str(getattr(calc, "spec_text", "") or getattr(calc, "partial_spec_text", "") or "").strip()
    if unit_value is not None and unit_value > 0 and unit_norm:
        unit_part = _canonical_unit_part(unit_value, unit_norm)
        missing_weight = False
        if pack_count_unknown:
            spec_hint = f"{unit_part}×qty_unknown"
        else:
            try:
                total_packs = max(1, int(packs or 1) * int(buy or 1))
            except (TypeError, ValueError, OverflowError):
                total_packs = 1
            spec_hint = f"{unit_part}×{total_packs}"
        spec_text = existing_spec or spec_hint
    else:
        missing_weight = True
        if pack_count_unknown:
            spec_hint = "unknown×qty_unknown"
        else:
            spec_hint = f"unknown×{max(1, int(packs or 1) * int(buy or 1))}"
        fallback_title = str(getattr(deal, "title", "") or "").strip()[:80] if deal is not None else ""
        spec_text = existing_spec or fallback_title or "规格未明确"

    tissue_size = ""
    tissue_layers: int | None = None
    if category in CONTROLLED_CATEGORIES and category.startswith("纸品-"):
        raw_size = getattr(calc, "tissue_size", None) if calc is not None else None
        if not raw_size:
            raw_size = _get(analysis, "tissue_size")
        tissue_size = normalize_tissue_size(raw_size) or ""
        raw_layers = getattr(calc, "tissue_layers", None) if calc is not None else None
        if raw_layers in (None, ""):
            raw_layers = _get(analysis, "tissue_layers")
        tissue_layers = _positive_int(raw_layers)
        if tissue_layers is not None and tissue_layers > 100:
            tissue_layers = None
        spec_hint += f"|L{tissue_layers or 'unknown'}|{tissue_size or 'size_unknown'}"
    if custom_cfg is not None:
        # Isolate custom memory buckets across unit_mode / standard-label changes without
        # rewriting or deleting historical observations/ledger rows.
        spec_hint += f"|custom_unit:{custom_cfg.get('unit_mode')}|{getattr(calc, 'standard_unit_label', '') or ''}"
    risk_flags = []
    for source_flags in (
        _get(analysis, "risk_flags", []) or [],
        getattr(calc, "risk_flags", []) or [],
    ):
        if isinstance(source_flags, str):
            source_flags = [source_flags]
        if isinstance(source_flags, (list, tuple)):
            risk_flags.extend(str(f or "") for f in source_flags)
    if any(PROCESSED_MEAT_RISK_FLAG in flag for flag in risk_flags):
        spec_hint += "|processed_meat"

    memory_key = f"{brand_norm}|{category}|{series_norm}|{spec_hint}"
    return PriceMemoryObservation(
        memory_key=memory_key,
        brand=brand_norm,
        category=category,
        series_or_product=series_norm,
        spec_hint=spec_hint,
        spec_text=spec_text,
        price_cents=int(price_cents),
        missing_weight=missing_weight,
        pack_count_unknown=pack_count_unknown,
        tissue_size=tissue_size,
        tissue_layers=tissue_layers,
    )


def _relative_time(delta_seconds: int) -> str:
    delta = max(0, int(delta_seconds))
    if delta >= 86400:
        return f"{delta // 86400}天前"
    if delta >= 3600:
        return f"{delta // 3600}小时前"
    return "不到1小时前"


def build_memory_compare(previous: dict[str, Any], obs: PriceMemoryObservation, now: int) -> dict[str, Any]:
    prev_cents = int(previous.get("last_price_cents") or 0)
    cur_cents = int(obs.price_cents)
    saved_cents = max(0, prev_cents - cur_cents)
    prev_seen_at = int(previous.get("last_seen_at") or now)
    elapsed = max(0, int(now) - prev_seen_at)
    when = _relative_time(elapsed)
    line = (
        f"📌 同款上次见过 ¥{prev_cents / 100:.2f}（{when}）→ "
        f"本次 ¥{cur_cents / 100:.2f}（少花 ¥{saved_cents / 100:.2f}）"
    )
    if obs.missing_weight:
        line += "｜缺克重请确认同包装"
    if obs.pack_count_unknown:
        line += "｜件数未知请确认包装"
    return {
        "type": "price_memory_drop",
        "memory_key": obs.memory_key,
        "previous_price_cents": prev_cents,
        "current_price_cents": cur_cents,
        "saved_cents": saved_cents,
        "drop_pct": round((saved_cents / prev_cents * 100.0) if prev_cents > 0 else 0.0, 1),
        "previous_seen_at": prev_seen_at,
        "elapsed_seconds": elapsed,
        "elapsed_text": when,
        "previous_spec_text": str(previous.get("last_spec_text") or ""),
        "current_spec_text": obs.spec_text,
        "missing_weight": bool(obs.missing_weight),
        "pack_count_unknown": bool(obs.pack_count_unknown),
        "display_line": line,
    }


def memory_alert_key(memory_key: str) -> str:
    return "mem:" + hashlib.sha256(str(memory_key).encode("utf-8")).hexdigest()[:40]


def _latest_active_observation(conn: Any, memory_key: str) -> Any:
    return conn.execute(
        """
        SELECT * FROM price_memory_observations
        WHERE memory_key = ? AND is_deleted = 0
        ORDER BY observed_at DESC, COALESCE(event_id, 0) DESC, id DESC
        LIMIT 1
        """,
        (str(memory_key),),
    ).fetchone()


def _recompute_product_memory_tx(conn: Any, memory_key: str) -> dict[str, Any] | None:
    key = str(memory_key)
    latest = _latest_active_observation(conn, key)
    if latest is None:
        conn.execute("DELETE FROM product_price_memory WHERE memory_key = ?", (key,))
        return None
    min_row = conn.execute(
        "SELECT MIN(price_cents) AS m FROM price_memory_observations WHERE memory_key = ? AND is_deleted = 0",
        (key,),
    ).fetchone()
    min_cents = int(min_row["m"]) if min_row is not None and min_row["m"] is not None else int(latest["price_cents"])
    existing = conn.execute(
        "SELECT created_at FROM product_price_memory WHERE memory_key = ?", (key,)
    ).fetchone()
    created_at = int(existing["created_at"]) if existing is not None else int(latest["created_at"])
    updated_at = max(int(latest["observed_at"]), int(latest["created_at"]))
    conn.execute(
        """
        INSERT INTO product_price_memory (
            memory_key, brand, category, series_or_product, spec_hint,
            last_price_cents, min_price_cents, last_seen_at, last_spec_text,
            last_source, last_url, created_at, updated_at
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(memory_key) DO UPDATE SET
            brand = excluded.brand,
            category = excluded.category,
            series_or_product = excluded.series_or_product,
            spec_hint = excluded.spec_hint,
            last_price_cents = excluded.last_price_cents,
            min_price_cents = excluded.min_price_cents,
            last_seen_at = excluded.last_seen_at,
            last_spec_text = excluded.last_spec_text,
            last_source = excluded.last_source,
            last_url = excluded.last_url,
            updated_at = excluded.updated_at
        """,
        (
            key,
            str(latest["brand"] or ""),
            str(latest["category"] or ""),
            str(latest["series_or_product"] or ""),
            str(latest["spec_hint"] or ""),
            int(latest["price_cents"]),
            int(min_cents),
            int(latest["observed_at"]),
            str(latest["spec_text"] or ""),
            str(latest["source"] or ""),
            str(latest["url"] or ""),
            created_at,
            updated_at,
        ),
    )
    return {
        "memory_key": key,
        "last_price_cents": int(latest["price_cents"]),
        "min_price_cents": int(min_cents),
        "last_seen_at": int(latest["observed_at"]),
        "last_spec_text": str(latest["spec_text"] or ""),
    }


def recompute_price_memory_conn(conn: Any, memory_key: str) -> dict[str, Any] | None:
    """Public helper for db.record_wrong_calc inside its own transaction."""
    return _recompute_product_memory_tx(conn, memory_key)


def _compare_against_previous(
    previous: dict[str, Any] | None, obs: PriceMemoryObservation, timestamp: int
) -> tuple[bool, dict[str, Any] | None]:
    if previous is None or obs.pack_count_unknown:
        return False, None
    prev_cents = int(previous.get("last_price_cents") or 0)
    prev_seen = int(previous.get("last_seen_at") or 0)
    if prev_cents <= 0 or timestamp < prev_seen:
        return False, None
    if (
        obs.price_cents < prev_cents
        and obs.price_cents * 100 <= prev_cents * (100 - PRICE_MEMORY_DROP_PERCENT)
    ):
        return True, build_memory_compare(previous, obs, timestamp)
    return False, None


def preview_price_memory_drop(
    db_path: str,
    *,
    deal: Any,
    analysis: Any,
    calc: Any,
    now: int,
    custom_categories: dict[str, Any] | None = None,
    rules: Any = None,
) -> dict[str, Any] | None:
    """Read-only preview used by evaluate_analysis(persist=False); never writes."""
    obs = build_price_memory_observation(
        deal=deal, analysis=analysis, calc=calc, custom_categories=custom_categories,
        rules=rules,
    )
    if obs is None:
        return None
    with closing(connect(db_path)) as conn:
        row = conn.execute(
            "SELECT * FROM product_price_memory WHERE memory_key = ?", (obs.memory_key,)
        ).fetchone()
    previous = dict(row) if row is not None else None
    is_drop, compare = _compare_against_previous(previous, obs, int(now))
    return compare if is_drop else None


def record_price_memory_observation(
    db_path: str,
    *,
    deal: Any,
    analysis: Any,
    calc: Any,
    now: int,
    event_id: int | None = None,
    card_id: str | None = None,
    conn: Any = None,
    custom_categories: dict[str, Any] | None = None,
    rules: Any = None,
) -> dict[str, Any] | None:
    """Record one observation; derive aggregate recent/min values from active observations.

    When ``event_id`` is supplied, a single active observation already linked to that
    event is reused (idempotent replay guard inside the caller's transaction). The
    lookup uses the non-unique ``idx_pmo_event_id`` index so old DBs with duplicate
    historical event ids never fail migration.
    """
    obs = build_price_memory_observation(
        deal=deal, analysis=analysis, calc=calc, custom_categories=custom_categories,
        rules=rules,
    )
    if obs is None:
        return None
    timestamp = int(now)
    event_value = int(event_id) if event_id is not None else None

    def _run(cx: Any) -> dict[str, Any]:
        if event_value is not None:
            existing = cx.execute(
                """
                SELECT id FROM price_memory_observations
                WHERE event_id = ? AND is_deleted = 0
                ORDER BY id ASC LIMIT 1
                """,
                (event_value,),
            ).fetchone()
            if existing is not None:
                observation_id = int(existing[0] if not hasattr(existing, "keys") else existing["id"])
                aggregate = cx.execute(
                    "SELECT last_price_cents, min_price_cents, last_seen_at "
                    "FROM product_price_memory WHERE memory_key = ?",
                    (obs.memory_key,),
                ).fetchone()
                return {
                    "memory_key": obs.memory_key,
                    "observation": obs,
                    "observation_id": observation_id,
                    "previous": None,
                    "is_price_drop": False,
                    "compare": None,
                    "duplicate": True,
                    "last_price_cents": int(aggregate["last_price_cents"]) if aggregate else obs.price_cents,
                    "min_price_cents": int(aggregate["min_price_cents"]) if aggregate else obs.price_cents,
                    "last_seen_at": int(aggregate["last_seen_at"]) if aggregate else timestamp,
                }
        prev_row = cx.execute(
            "SELECT * FROM product_price_memory WHERE memory_key = ?", (obs.memory_key,)
        ).fetchone()
        previous = dict(prev_row) if prev_row is not None else None
        is_drop, compare = _compare_against_previous(previous, obs, timestamp)
        cur = cx.execute(
            """
            INSERT INTO price_memory_observations (
                memory_key, brand, category, series_or_product, spec_hint,
                event_id, card_id, price_cents, observed_at, is_deleted,
                spec_text, source, url, created_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 0, ?, ?, ?, ?)
            """,
            (
                obs.memory_key,
                obs.brand,
                obs.category,
                obs.series_or_product,
                obs.spec_hint,
                event_value,
                str(card_id) if card_id is not None else None,
                obs.price_cents,
                timestamp,
                obs.spec_text,
                str(getattr(deal, "source", "") or ""),
                str(getattr(deal, "url", "") or ""),
                timestamp,
            ),
        )
        observation_id = int(cur.lastrowid)
        derived = _recompute_product_memory_tx(cx, obs.memory_key)
        return {
            "memory_key": obs.memory_key,
            "observation": obs,
            "observation_id": observation_id,
            "previous": previous,
            "is_price_drop": is_drop,
            "compare": compare,
            "last_price_cents": int(derived["last_price_cents"]) if derived else obs.price_cents,
            "min_price_cents": int(derived["min_price_cents"]) if derived else obs.price_cents,
            "last_seen_at": int(derived["last_seen_at"]) if derived else timestamp,
        }

    if conn is not None:
        return _run(conn)
    with closing(connect(db_path)) as cx:
        try:
            cx.execute("BEGIN IMMEDIATE")
            result = _run(cx)
            cx.execute("COMMIT")
            return result
        except Exception:
            try:
                cx.execute("ROLLBACK")
            except Exception:
                pass
            raise


def list_price_memory(db_path: str) -> list[dict[str, Any]]:
    """Test/debug helper: all remembered product prices ordered by memory key."""
    with closing(connect(db_path)) as conn:
        rows = conn.execute("SELECT * FROM product_price_memory ORDER BY memory_key").fetchall()
    return [dict(r) for r in rows]


def list_price_memory_observations(
    db_path: str, memory_key: str | None = None, *, include_deleted: bool = False
) -> list[dict[str, Any]]:
    """Test/debug helper for the observation history."""
    clauses: list[str] = []
    params: list[Any] = []
    if memory_key is not None:
        clauses.append("memory_key = ?")
        params.append(str(memory_key))
    if not include_deleted:
        clauses.append("is_deleted = 0")
    sql = "SELECT * FROM price_memory_observations"
    if clauses:
        sql += " WHERE " + " AND ".join(clauses)
    sql += " ORDER BY id ASC"
    with closing(connect(db_path)) as conn:
        rows = conn.execute(sql, tuple(params)).fetchall()
    return [dict(r) for r in rows]
